//! The plan cache (D44): plans kept across statements and sessions. A SELECT sent as text keeps
//! its optimized plan under its shape, the statement with its literals taken out; a statement the
//! extended protocol parses keeps what Parse made of it, for any connection that sends the same
//! text. Prepared statements keep their plans within a session already (D41).

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::{BooleanArray, StringArray, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::scalar::ScalarValue;
use datafusion::sql::sqlparser::ast::{
    BinaryOperator, Expr, Query, SetExpr, Statement, UnaryOperator, Value, visit_expressions,
    visit_expressions_mut,
};
use pgwire::api::Type;

use crate::server::{CachedPlan, Prepared};

/// Entries in each map. Past this the map starts over: a workload with more shapes than this does
/// not repeat them often enough to gain from keeping any.
const ENTRIES: usize = 4096;

#[derive(Default)]
pub struct PlanCache {
    shapes: Mutex<HashMap<String, Shape>>,
    parsed: Mutex<HashMap<ParseKey, Parsed>>,
}

/// The SQL text a Parse sent, the types it declared, and the session's zone (D61).
type ParseKey = (String, Vec<Option<Type>>, Option<String>);

struct Shape {
    /// `State::catalog_version` when the shape was planned.
    version: u64,
    /// None: the plan cannot take the values afterwards (CachedPlan::new), or a literal's kind
    /// cannot go into its placeholder's type (`Parameterized::fits`).
    plan: Option<Arc<CachedPlan>>,
    query: String,
    hits: u64,
}

struct Parsed {
    version: u64,
    prepared: Prepared,
    hits: u64,
}

impl PlanCache {
    /// The plan kept for `shape`: None when there is none for this catalog version, Some(None)
    /// when the shape was found not to keep one.
    pub fn plan(&self, shape: &Parameterized, version: u64) -> Option<Option<Arc<CachedPlan>>> {
        let shapes = self.shapes.lock().unwrap();
        let kept = shapes.get(&shape.key)?;
        (kept.version == version).then(|| kept.plan.clone())
    }

    pub fn keep_plan(&self, shape: &Parameterized, version: u64, plan: Option<Arc<CachedPlan>>) {
        let mut shapes = self.shapes.lock().unwrap();
        if shapes.len() >= ENTRIES {
            shapes.clear();
        }
        shapes.insert(
            shape.key.clone(),
            Shape {
                version,
                plan,
                query: shape.statement.to_string(),
                hits: 0,
            },
        );
    }

    /// Counts a statement that ran with the plan kept for `shape`.
    pub fn used(&self, shape: &Parameterized) {
        if let Some(kept) = self.shapes.lock().unwrap().get_mut(&shape.key) {
            kept.hits += 1;
        }
    }

    /// What Parse made of `sql` with these declared types, while the catalog is at `version`.
    pub fn parsed(
        &self,
        sql: &str,
        declared: &[Option<Type>],
        zone: Option<String>,
        version: u64,
    ) -> Option<Prepared> {
        let mut parsed = self.parsed.lock().unwrap();
        let kept = parsed.get_mut(&(sql.to_owned(), declared.to_vec(), zone))?;
        if kept.version != version {
            return None;
        }
        kept.hits += 1;
        Some(kept.prepared.clone())
    }

    pub fn keep_parsed(
        &self,
        sql: &str,
        declared: &[Option<Type>],
        zone: Option<String>,
        version: u64,
        prepared: &Prepared,
    ) {
        let mut parsed = self.parsed.lock().unwrap();
        if parsed.len() >= ENTRIES {
            parsed.clear();
        }
        parsed.insert(
            (sql.to_owned(), declared.to_vec(), zone),
            Parsed {
                version,
                prepared: prepared.clone(),
                hits: 0,
            },
        );
    }

    /// SHOW PLANCACHE: each kept statement, the protocol it came by, whether it kept a plan, and
    /// how many statements used it; and each compiled expression shape (`jit`, D45), with the
    /// batches its code answered.
    pub fn list(&self) -> datafusion::error::Result<RecordBatch> {
        let mut rows: Vec<(String, &str, bool, u64)> = Vec::new();
        for shape in self.shapes.lock().unwrap().values() {
            let plan = shape.plan.is_some();
            rows.push((shape.query.clone(), "simple", plan, shape.hits));
        }
        for ((sql, _, _), parsed) in self.parsed.lock().unwrap().iter() {
            let plan = parsed.prepared.has_plan();
            rows.push((sql.clone(), "extended", plan, parsed.hits));
        }
        for (shape, hits) in crate::jit::list() {
            rows.push((shape, "jit", true, hits));
        }
        rows.sort();
        Ok(RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| &r.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.2)))),
                Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.3))),
            ],
        )?)
    }
}

pub fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("query", DataType::Utf8, false),
        Field::new("protocol", DataType::Utf8, false),
        Field::new("plan", DataType::Boolean, false),
        Field::new("hits", DataType::UInt64, false),
    ]))
}

/// `SHOW PLANCACHE`, which sqlparser reads as SHOW of a variable.
pub fn is_show(variable: &[datafusion::sql::sqlparser::ast::Ident]) -> bool {
    matches!(variable, [name] if name.value.eq_ignore_ascii_case("plancache"))
}

/// A SELECT with the literals it is compared with taken out, `$1`, `$2`, ... in their place.
pub struct Parameterized {
    pub statement: Statement,
    /// The statement's text and the kind of each literal: `x = 5` and `x = '5'` plan differently.
    key: String,
    literals: Vec<Literal>,
}

struct Literal {
    kind: Kind,
    text: String,
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    /// Digits, within i64.
    Int,
    /// Digits with a fraction, within numeric's 28 digits, which the session reads as a decimal.
    Decimal,
    Text,
}

/// `statement` as its shape, when it is a SELECT. Only the literals a WHERE or HAVING compares with
/// something else are taken out (`=`, `<>`, `<`, `<=`, `>`, `>=`, IN, BETWEEN): there the
/// placeholder takes the type of the other side, and a value that type holds exactly compares as
/// the literal would. Elsewhere a literal's type decides the result's (`a + 1`) or the name of an
/// output column, so it stays and is part of the shape.
pub fn parameterize(statement: &Statement) -> Option<Parameterized> {
    let Statement::Query(query) = statement else {
        return None;
    };
    let placeholders = visit_expressions(statement, |e| match e {
        Expr::Value(v) if matches!(v.value, Value::Placeholder(_)) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    });
    if placeholders.is_break() {
        return None;
    }
    let mut query = query.clone();
    let mut literals = Vec::new();
    take_query(&mut query, &mut literals);
    let statement = Statement::Query(query);
    let kinds: String = literals
        .iter()
        .map(|l| match l.kind {
            Kind::Int => 'i',
            Kind::Decimal => 'd',
            Kind::Text => 't',
        })
        .collect();
    Some(Parameterized {
        key: format!("{statement}\0{kinds}"),
        statement,
        literals,
    })
}

impl Parameterized {
    /// The shape as a session in `zone` plans it: a plan casts local times through the zone
    /// (D61).
    pub fn in_zone(mut self, zone: Option<&str>) -> Self {
        if let Some(zone) = zone {
            self.key.push('\0');
            self.key.push_str(zone);
        }
        self
    }

    pub fn parameters(&self) -> usize {
        self.literals.len()
    }

    /// Whether each literal's kind can go into its placeholder's type at all.
    pub fn fits(&self, types: &[DataType]) -> bool {
        self.literals.len() == types.len()
            && self
                .literals
                .iter()
                .zip(types)
                .all(|(l, ty)| fits(l.kind, ty))
    }

    /// The literals as values of their placeholders' types; None when one is not held exactly,
    /// which a fresh plan compares in a wider type.
    pub fn values(
        &self,
        types: &[DataType],
        cx: &crate::datetime::Context,
    ) -> Option<Vec<ScalarValue>> {
        self.literals
            .iter()
            .zip(types)
            .map(|(l, ty)| value(l, ty, cx))
            .collect()
    }
}

fn fits(kind: Kind, ty: &DataType) -> bool {
    use DataType::*;
    match kind {
        Kind::Int => matches!(ty, Int8 | Int16 | Int32 | Int64 | Float64),
        Kind::Decimal => matches!(ty, Float64),
        Kind::Text => matches!(ty, Utf8 | LargeUtf8 | Utf8View | Date32),
    }
}

/// As a fresh plan has the literal: an integer cast to the other side's type (and narrowed back by
/// the optimizer when it fits), a decimal compared with a float as the double its text reads as
/// (types::pg_numeric_coercion), a string cast to a date as date_in reads it in the session's
/// DateStyle (`cx`). Not float4: DataFusion compares a float4 column with an int literal as float8.
fn value(literal: &Literal, ty: &DataType, cx: &crate::datetime::Context) -> Option<ScalarValue> {
    let text = literal.text.as_str();
    Some(match (literal.kind, ty) {
        (Kind::Int, DataType::Int8) => ScalarValue::Int8(Some(text.parse().ok()?)),
        (Kind::Int, DataType::Int16) => ScalarValue::Int16(Some(text.parse().ok()?)),
        (Kind::Int, DataType::Int32) => ScalarValue::Int32(Some(text.parse().ok()?)),
        (Kind::Int, DataType::Int64) => ScalarValue::Int64(Some(text.parse().ok()?)),
        (Kind::Int | Kind::Decimal, DataType::Float64) => {
            ScalarValue::Float64(Some(text.parse().ok()?))
        }
        (Kind::Text, DataType::Utf8) => ScalarValue::Utf8(Some(literal.text.clone())),
        (Kind::Text, DataType::LargeUtf8) => ScalarValue::LargeUtf8(Some(literal.text.clone())),
        (Kind::Text, DataType::Utf8View) => ScalarValue::Utf8View(Some(literal.text.clone())),
        (Kind::Text, DataType::Date32) => {
            ScalarValue::Date32(Some(crate::datetime::date_in(text, cx).ok()?))
        }
        _ => return None,
    })
}

fn take_query(query: &mut Query, literals: &mut Vec<Literal>) {
    if let Some(with) = &mut query.with {
        for cte in &mut with.cte_tables {
            take_query(&mut cte.query, literals);
        }
    }
    take_set(&mut query.body, literals);
}

fn take_set(set: &mut SetExpr, literals: &mut Vec<Literal>) {
    match set {
        SetExpr::Select(select) => {
            for e in [&mut select.selection, &mut select.having]
                .into_iter()
                .flatten()
            {
                take(e, literals);
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            take_set(left, literals);
            take_set(right, literals);
        }
        SetExpr::Query(query) => take_query(query, literals),
        _ => {}
    }
}

/// Takes the compared literals out of `expr`, subqueries included, numbering them in the order the
/// visitor meets their comparisons.
fn take(expr: &mut Expr, literals: &mut Vec<Literal>) {
    let mut put = |e: &mut Expr| {
        if let Some(l) = literal(e) {
            literals.push(l);
            *e = Expr::value(Value::Placeholder(format!("${}", literals.len())));
        }
    };
    let _ = visit_expressions_mut(expr, |e| {
        match e {
            Expr::BinaryOp { left, op, right } if comparison(op) => {
                match (literal(left).is_some(), literal(right).is_some()) {
                    (true, false) => put(left),
                    (false, true) => put(right),
                    _ => {}
                }
            }
            Expr::InList { expr, list, .. } if literal(expr).is_none() => {
                list.iter_mut().for_each(&mut put);
            }
            Expr::Between {
                expr, low, high, ..
            } if literal(expr).is_none() => {
                put(low);
                put(high);
            }
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
}

fn comparison(op: &BinaryOperator) -> bool {
    use BinaryOperator::*;
    matches!(op, Eq | NotEq | Lt | LtEq | Gt | GtEq)
}

fn literal(e: &Expr) -> Option<Literal> {
    let (sign, e) = match e {
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => ("-", expr.as_ref()),
        e => ("", e),
    };
    let Expr::Value(v) = e else {
        return None;
    };
    match &v.value {
        Value::Number(text, false) => {
            let text = format!("{sign}{text}");
            let kind = if text.parse::<i64>().is_ok() {
                Kind::Int
            } else if decimal(&text) {
                Kind::Decimal
            } else {
                return None;
            };
            Some(Literal { kind, text })
        }
        Value::SingleQuotedString(s) if sign.is_empty() => Some(Literal {
            kind: Kind::Text,
            text: s.clone(),
        }),
        _ => None,
    }
}

/// `[-]digits.digits` within numeric's 28 digits; others the session rewrites (exact_number_literals).
fn decimal(text: &str) -> bool {
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    let Some((whole, fraction)) = unsigned.split_once('.') else {
        return false;
    };
    let digits = |s: &str| s.chars().all(|c| c.is_ascii_digit());
    digits(whole)
        && digits(fraction)
        && !(whole.is_empty() && fraction.is_empty())
        && whole.len() + fraction.len() <= 28
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    fn shape(sql: &str) -> Parameterized {
        let statement = Parser::parse_sql(&PostgreSqlDialect {}, sql)
            .unwrap()
            .remove(0);
        parameterize(&statement).unwrap()
    }

    #[test]
    fn takes_compared_literals_only() {
        let s = shape(
            "SELECT a + 1, 'x' FROM t WHERE a = 5 AND b IN ('p', 'q') AND c BETWEEN -1.5 AND 2 \
             AND d + 1 > 3 AND 4 = 4 GROUP BY a HAVING count(*) > 10 LIMIT 7",
        );
        assert_eq!(
            s.statement.to_string(),
            "SELECT a + 1, 'x' FROM t WHERE a = $1 AND b IN ($2, $3) AND c BETWEEN $4 AND $5 \
             AND d + 1 > $6 AND 4 = 4 GROUP BY a HAVING count(*) > $7 LIMIT 7"
        );
        let texts: Vec<&str> = s.literals.iter().map(|l| l.text.as_str()).collect();
        assert_eq!(texts, ["5", "p", "q", "-1.5", "2", "3", "10"]);
    }

    #[test]
    fn the_kind_of_a_literal_is_part_of_the_shape() {
        assert_ne!(
            shape("SELECT * FROM t WHERE a = 5").key,
            shape("SELECT * FROM t WHERE a = '5'").key
        );
        assert_eq!(
            shape("SELECT * FROM t WHERE a = 5").key,
            shape("SELECT * FROM t WHERE a = 6").key
        );
    }

    #[test]
    fn values_fit_exactly_or_not_at_all() {
        let s = shape("SELECT * FROM t WHERE a = 40000 AND b = 1.5 AND c = '2024-02-30'");
        assert_eq!(
            s.values(
                &[DataType::Int16, DataType::Float64, DataType::Utf8],
                &Default::default()
            ),
            None
        );
        assert!(
            s.values(
                &[DataType::Int32, DataType::Float64, DataType::Utf8],
                &Default::default()
            )
            .is_some()
        );
        // Not a date: a fresh plan fails on it, so the cached one is not used.
        assert_eq!(
            s.values(
                &[DataType::Int32, DataType::Float64, DataType::Date32],
                &Default::default()
            ),
            None
        );
        assert!(!s.fits(&[DataType::Int32, DataType::Int64, DataType::Utf8]));
    }

    #[test]
    fn statements_with_placeholders_or_other_kinds_have_no_shape() {
        let statement = Parser::parse_sql(&PostgreSqlDialect {}, "SELECT * FROM t WHERE a = $1")
            .unwrap()
            .remove(0);
        assert!(parameterize(&statement).is_none());
        let s = shape("SELECT * FROM t WHERE a = 1e3 AND b = 99999999999999999999");
        assert_eq!(s.parameters(), 0);
    }
}
