//! SQL's PREPARE, EXECUTE and DEALLOCATE (design.md D110): a connection's statements by name,
//! each run by EXECUTE as the statement with its arguments, cast to its parameters' types, in
//! place of $1, $2, ... Postgres keeps them with the protocol's named statements, which its
//! DEALLOCATE ALL drops too: psycopg 3 sends it after DDL, to forget the statements it prepared.

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use anyhow::{Result, bail, ensure};
use datafusion::arrow::array::{
    ArrayRef, BooleanArray, Int64Array, ListBuilder, StringArray, StringBuilder,
    TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::Result as DfResult;
use datafusion::sql::sqlparser::ast::{
    ArrayElemTypeDef, CastKind, DataType, ExactNumberInfo, Expr, Ident, ObjectName, Statement,
    Value, visit_expressions_mut,
};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;
use pgwire::api::Type;
use tokio_postgres::types::Kind;

use crate::server::Refusal;
use crate::table::normalized;

/// A connection's prepared statements.
#[derive(Debug, Default)]
pub struct Prepares {
    statements: HashMap<String, Prepared>,
    /// DEALLOCATE ALL or DISCARD ALL ran: the protocol's named statements go too, which the
    /// connection's portal store holds.
    all: bool,
}

#[derive(Debug)]
struct Prepared {
    statement: Statement,
    /// $1's type first.
    types: Vec<DataType>,
    description: Description,
}

/// A prepared statement as pg_prepared_statements describes it.
#[derive(Debug, Clone)]
pub struct Description {
    /// The query string it was prepared by, whole, as Postgres keeps it.
    pub text: String,
    pub time: SystemTime,
    /// $1's type first.
    pub parameters: Vec<Type>,
    /// The types of its columns; None where it returns no rows.
    pub results: Option<Vec<Type>>,
}

impl Prepares {
    /// PREPARE `name` AS `statement`, whose parameters have `types`.
    pub fn add(
        &mut self,
        name: &Ident,
        statement: Statement,
        types: Vec<DataType>,
        description: Description,
    ) -> Result<()> {
        let name = normalized(name);
        ensure!(
            !self.statements.contains_key(&name),
            Refusal::new(
                "42P05",
                format!("prepared statement \"{name}\" already exists")
            )
        );
        self.statements.insert(
            name,
            Prepared {
                statement,
                types,
                description,
            },
        );
        Ok(())
    }

    /// The statement EXECUTE `name` (`arguments`) runs.
    pub fn execute(&self, name: &ObjectName, arguments: &[Expr]) -> Result<Statement> {
        let name = match name.0.as_slice() {
            [part] => part.as_ident().map(normalized),
            _ => None,
        }
        .unwrap_or_else(|| name.to_string());
        let Some(prepared) = self.statements.get(&name) else {
            bail!(missing(&name));
        };
        let (wanted, given) = (prepared.types.len(), arguments.len());
        ensure!(
            wanted == given,
            Refusal::new(
                "42601",
                format!("wrong number of parameters for prepared statement \"{name}\"")
            )
            .detail(format!("Expected {wanted} parameters but got {given}."))
        );
        let mut statement = prepared.statement.clone();
        let arguments: Vec<Expr> = (arguments.iter().zip(&prepared.types))
            .map(|(argument, ty)| Expr::Cast {
                kind: CastKind::Cast,
                expr: Box::new(Expr::Nested(Box::new(argument.clone()))),
                data_type: ty.clone(),
                array: false,
                format: None,
            })
            .collect();
        put(&mut statement, &arguments);
        crate::names::keep_names(&prepared.statement, &mut statement);
        Ok(statement)
    }

    /// DEALLOCATE `name`, or ALL.
    pub fn deallocate(&mut self, name: &Ident) -> Result<&'static str> {
        if name.quote_style.is_none() && name.value.eq_ignore_ascii_case("all") {
            self.deallocate_all();
            return Ok("DEALLOCATE ALL");
        }
        let name = normalized(name);
        ensure!(self.statements.remove(&name).is_some(), missing(&name));
        Ok("DEALLOCATE")
    }

    pub fn deallocate_all(&mut self) {
        self.statements.clear();
        self.all = true;
    }

    /// Each statement by name.
    fn described(&self) -> impl Iterator<Item = (&String, &Description)> {
        (self.statements.iter()).map(|(name, prepared)| (name, &prepared.description))
    }

    /// Whether the protocol's named statements are to go, once.
    pub fn take_all(&mut self) -> bool {
        std::mem::take(&mut self.all)
    }
}

tokio::task_local! {
    /// The prepared statements of the running statement's connection: its PREPAREs, which the
    /// statement's own string may add to, and the protocol's named statements.
    static LISTED: (Arc<Mutex<Prepares>>, Arc<Vec<(String, Description)>>);
}

/// Runs `f` with the connection's `prepares` and `protocol` statements listed.
pub async fn scoped<F: std::future::Future>(
    prepares: Arc<Mutex<Prepares>>,
    protocol: Vec<(String, Description)>,
    f: F,
) -> F::Output {
    LISTED.scope((prepares, Arc::new(protocol)), f).await
}

/// pg_prepared_statements of the running statement's connection, in no order, as Postgres's.
/// Outside a statement (a Parse describing one) none, as only its columns are read. parameter_types and result_types
/// are text[] of the types' names, where Postgres's are regtype[]; strata keeps no plan counts.
pub fn catalog_table() -> DfResult<RecordBatch> {
    let rows: Vec<(String, Description, bool)> = LISTED
        .try_with(|(prepares, protocol)| {
            let prepares = prepares.lock().expect("prepares are never poisoned");
            let sql = (prepares.described()).map(|(n, d)| (n.clone(), d.clone(), true));
            let protocol = (protocol.iter()).map(|(n, d)| (n.clone(), d.clone(), false));
            sql.chain(protocol).collect()
        })
        .unwrap_or_default();
    let names = |types: &[Type]| {
        (types.iter())
            .map(|ty| Some(crate::pgcatalog::type_display(ty)))
            .collect::<Vec<_>>()
    };
    let mut parameters = ListBuilder::new(StringBuilder::new());
    let mut results = ListBuilder::new(StringBuilder::new());
    for (_, description, _) in &rows {
        parameters.append_value(names(&description.parameters));
        results.append_option(description.results.as_deref().map(names));
    }
    let micros = |time: SystemTime| {
        let since = time
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default();
        i64::try_from(since.as_micros()).unwrap_or(i64::MAX)
    };
    let list = |name: &str, nullable: bool| {
        Field::new_list(
            name,
            Field::new_list_field(datafusion::arrow::datatypes::DataType::Utf8, true),
            nullable,
        )
    };
    use datafusion::arrow::datatypes::{DataType as ArrowType, TimeUnit};
    let schema = Arc::new(Schema::new(vec![
        Field::new("name", ArrowType::Utf8, false),
        Field::new("statement", ArrowType::Utf8, false),
        Field::new(
            "prepare_time",
            ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        list("parameter_types", false),
        list("result_types", true),
        Field::new("from_sql", ArrowType::Boolean, false),
        Field::new("generic_plans", ArrowType::Int64, false),
        Field::new("custom_plans", ArrowType::Int64, false),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| &r.0))),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| &r.1.text),
        )),
        Arc::new(
            TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| micros(r.1.time)))
                .with_timezone("UTC"),
        ),
        Arc::new(parameters.finish()),
        Arc::new(results.finish()),
        Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.2)))),
        Arc::new(Int64Array::from(vec![0; rows.len()])),
        Arc::new(Int64Array::from(vec![0; rows.len()])),
    ];
    Ok(RecordBatch::try_new(schema, columns)?)
}

/// The type clients are told a column of `field` has.
pub fn type_of(field: &Field) -> Type {
    crate::server::pg_type(field)
        .or_else(|| arrow_pg::datatypes::field_into_pg_type(&Arc::new(field.clone())).ok())
        .unwrap_or(Type::UNKNOWN)
}

fn missing(name: &str) -> Refusal {
    Refusal::new(
        "26000",
        format!("prepared statement \"{name}\" does not exist"),
    )
}

/// `statement` with `values[i]` in place of each `$i+1`.
pub fn put(statement: &mut Statement, values: &[Expr]) {
    let _ = visit_expressions_mut(statement, |e| {
        if let Expr::Value(v) = e
            && let Value::Placeholder(p) = &v.value
            && let Some(i) = p.strip_prefix('$').and_then(|i| i.parse::<usize>().ok())
            && let Some(value) = i.checked_sub(1).and_then(|i| values.get(i))
        {
            *e = value.clone();
        }
        ControlFlow::<()>::Continue(())
    });
}

/// `ty` without its modifier, as Postgres keeps a parameter's type: EXECUTE's argument is not
/// padded to char(3), cut to varchar(2) or rounded to numeric(4,1) or timestamp(0).
pub fn without_typmod(ty: &DataType) -> DataType {
    match ty {
        DataType::Char(_) | DataType::Character(_) => {
            DataType::Custom(ObjectName::from(vec![Ident::new("bpchar")]), vec![])
        }
        DataType::Varchar(_) | DataType::CharVarying(_) | DataType::CharacterVarying(_) => {
            DataType::Varchar(None)
        }
        DataType::Numeric(_) | DataType::Decimal(_) | DataType::Dec(_) => {
            DataType::Numeric(ExactNumberInfo::None)
        }
        DataType::Timestamp(_, tz) => DataType::Timestamp(None, *tz),
        DataType::Time(_, tz) => DataType::Time(None, *tz),
        DataType::Interval { .. } => DataType::Interval {
            fields: None,
            precision: None,
        },
        DataType::Array(ArrayElemTypeDef::SquareBracket(element, size)) => DataType::Array(
            ArrayElemTypeDef::SquareBracket(Box::new(without_typmod(element)), *size),
        ),
        ty => ty.clone(),
    }
}

/// The SQL type a parameter of type `ty` is cast to.
pub fn sql_type(ty: &Type) -> Result<DataType> {
    let name = match ty.kind() {
        Kind::Array(element) => format!("{}[]", element.name()),
        _ => ty.name().to_owned(),
    };
    Ok(Parser::new(&PostgreSqlDialect {})
        .try_with_sql(&name)?
        .parse_data_type()?)
}

/// Whether PREPARE takes `statement`: Postgres's PreparableStmt.
pub fn preparable(statement: &Statement) -> bool {
    matches!(
        statement,
        Statement::Query(_)
            | Statement::Insert(_)
            | Statement::Update(_)
            | Statement::Delete(_)
            | Statement::Merge(_)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn description() -> Description {
        Description {
            text: String::new(),
            time: SystemTime::now(),
            parameters: vec![],
            results: None,
        }
    }

    fn parse(sql: &str) -> Statement {
        Parser::parse_sql(&PostgreSqlDialect {}, sql)
            .unwrap()
            .remove(0)
    }

    // EXECUTE runs the statement with each argument cast to its parameter's type, wherever the
    // parameter is, a subquery's included; names fold as identifiers do.
    #[test]
    fn executes_the_statement_with_its_arguments() {
        let mut prepares = Prepares::default();
        let Statement::Prepare {
            name,
            data_types,
            statement,
        } = parse("PREPARE Q (int, text) AS SELECT $1 + 1, (SELECT $2), $1")
        else {
            panic!("PREPARE");
        };
        prepares
            .add(&name, *statement, data_types, description())
            .unwrap();
        let Statement::Execute {
            name, parameters, ..
        } = parse("EXECUTE q (2 * 3, 'x')")
        else {
            panic!("EXECUTE");
        };
        let name = name.unwrap();
        assert_eq!(
            prepares.execute(&name, &parameters).unwrap().to_string(),
            "SELECT CAST((2 * 3) AS INT) + 1, (SELECT CAST(('x') AS TEXT)) AS \"?column?\", \
             CAST((2 * 3) AS INT) AS \"?column?\""
        );
        let e = prepares.execute(&name, &parameters[..1]).unwrap_err();
        let refusal = e.downcast_ref::<Refusal>().unwrap();
        assert_eq!(
            (refusal.code, refusal.detail.as_deref()),
            ("42601", Some("Expected 2 parameters but got 1."))
        );
        let again = prepares.add(&Ident::new("q"), parse("SELECT 1"), vec![], description());
        assert_eq!(
            again.unwrap_err().downcast_ref::<Refusal>().unwrap().code,
            "42P05"
        );
        assert_eq!(prepares.deallocate(&Ident::new("Q")).unwrap(), "DEALLOCATE");
        let gone = prepares.execute(&name, &parameters).unwrap_err();
        assert_eq!(gone.downcast_ref::<Refusal>().unwrap().code, "26000");
        assert!(!prepares.take_all());
        assert_eq!(
            prepares.deallocate(&Ident::new("ALL")).unwrap(),
            "DEALLOCATE ALL"
        );
        assert!(prepares.take_all() && !prepares.take_all());
        assert_eq!(sql_type(&Type::INT4_ARRAY).unwrap().to_string(), "INT4[]");
    }

    // A parameter's type has no modifier in Postgres: EXECUTE's 'a' for a char(3) stays 'a',
    // 'xyz' for a varchar(2) stays whole.
    #[test]
    fn a_parameter_type_has_no_modifier() {
        let Statement::Prepare { data_types, .. } = parse(
            "PREPARE q (char(3), character, varchar(2), numeric(4,1)[], \
             timestamp(0) with time zone, interval minute, int) AS SELECT 1",
        ) else {
            panic!("PREPARE");
        };
        let types: Vec<String> = (data_types.iter())
            .map(|t| without_typmod(t).to_string())
            .collect();
        assert_eq!(
            types,
            [
                "bpchar",
                "bpchar",
                "VARCHAR",
                "NUMERIC[]",
                "TIMESTAMP WITH TIME ZONE",
                "INTERVAL",
                "INT"
            ]
        );
    }
}
