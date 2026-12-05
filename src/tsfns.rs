//! tsvector and tsquery in plans (6h-6h): compared as Postgres compares them. strata keeps both as
//! their output text (tsearch.rs); a tsvector's text order is not silly_cmp_tsvector's (`'b'` is
//! less than `'a b'`, the shorter value first), and tsquery_eq leaves weights and prefixes out
//! (`'a:A'::tsquery = 'a'`). Comparisons, BETWEEN, IN, ORDER BY, joins, GROUP BY, DISTINCT and
//! windows' PARTITION BY and ORDER BY read either through its key (tsearch.rs Tsvector::key,
//! Tsquery::key), bytes in Postgres's order; a group shows one of its values.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanBuilder, StringArray, StringBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{
    DFSchema, DataFusionError, Result as DfResult, ScalarValue, internal_err,
};
use datafusion::logical_expr::expr::{Between, Cast, InList, Placeholder, ScalarFunction, TryCast};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    Aggregate, BinaryExpr, ColumnarValue, Distinct, Expr, ExprSchemable, LogicalPlan, Operator,
    ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::optimizer::AnalyzerRule;
use datafusion::sql::sqlparser::ast::BinaryOperator;

use crate::server::Refusal;
use crate::tsearch::{Op, Syntax, Tsquery, Tsvector, matches, parse_weight};
use crate::tsparser::{Config, Dictionary, to_tsquery, to_tsvector};
use crate::types::PgType;

pub const TSVECTOR_KEY: &str = "strata_tsvector_key";
pub const TSQUERY_KEY: &str = "strata_tsquery_key";

/// `strata_tsvector_key(v)`, `strata_tsquery_key(q)`: the value's key, its bytes in hex, which
/// order as the bytes do and which a window's RANGE frame can order (not Binary). The leaves
/// have no such function (table::leaf_sql): a key folded from a literal is text they could not
/// compare.
#[derive(Debug, PartialEq, Eq, Hash)]
struct TsKey {
    vector: bool,
    signature: Signature,
}

fn ts_key(vector: bool) -> Arc<ScalarUDF> {
    static KEYS: std::sync::OnceLock<[Arc<ScalarUDF>; 2]> = std::sync::OnceLock::new();
    let keys = KEYS.get_or_init(|| {
        [false, true].map(|vector| {
            Arc::new(ScalarUDF::new_from_impl(TsKey {
                vector,
                signature: Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
            }))
        })
    });
    keys[usize::from(vector)].clone()
}

impl ScalarUDFImpl for TsKey {
    fn name(&self) -> &str {
        match self.vector {
            true => TSVECTOR_KEY,
            false => TSQUERY_KEY,
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = args.args[0].to_array(if scalar { 1 } else { args.number_rows })?;
        let keys = (input.as_string::<i32>().iter())
            .map(|text| {
                text.map(|text| match self.vector {
                    true => Tsvector::parse(text).map(|v| hex(&v.key())),
                    false => Tsquery::parse(text).map(|q| hex(&q.key())),
                })
                .transpose()
            })
            .collect::<Result<StringArray, _>>()
            .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;
        let keys: ArrayRef = Arc::new(keys);
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&keys, 0)?),
            false => ColumnarValue::Array(keys),
        })
    }
}

/// GREATEST, LEAST and NULLIF of tsvectors or of tsqueries, which compare by key: what
/// ExecEvalMinMax and NULLIF's `=` pick, the first of equal values (`'a:A'` of `'a'`).
#[derive(Debug, PartialEq, Eq, Hash)]
struct TsPick {
    pick: Pick,
    signature: Signature,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Pick {
    Greatest,
    Least,
    Nullif,
}

const PICKS: [&str; 3] = ["strata_ts_greatest", "strata_ts_least", "strata_ts_nullif"];

fn ts_pick(pick: Pick) -> ScalarUDF {
    ScalarUDF::new_from_impl(TsPick {
        pick,
        signature: Signature::variadic_any(Volatility::Immutable),
    })
}

impl ScalarUDFImpl for TsPick {
    fn name(&self) -> &str {
        PICKS[self.pick as usize]
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let ty = match args.arg_fields.first().and_then(|f| keyed(f)) {
            Some(Keyed::Ts(true)) => PgType::Tsvector,
            Some(Keyed::Range(sub)) => PgType::Range(sub),
            _ => PgType::Tsquery,
        };
        Ok(Arc::new(ty.field(self.name(), true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let arrays = (args.args.iter())
            .map(|a| Ok(cast(&a.to_array(rows)?, &DataType::Utf8)?))
            .collect::<DfResult<Vec<_>>>()?;
        let kind = args.arg_fields.first().and_then(|f| keyed(f));
        let key = |text: &str| match kind {
            Some(Keyed::Ts(true)) => Tsvector::parse(text).map(|v| v.key()),
            Some(Keyed::Range(sub)) => crate::range::key_of(sub, text),
            _ => Tsquery::parse(text).map(|q| q.key()),
        };
        let mut out = StringBuilder::with_capacity(rows, rows * 16);
        for row in 0..rows {
            let values = arrays.iter().map(|a| {
                let a = a.as_string::<i32>();
                a.is_valid(row).then(|| a.value(row))
            });
            let picked = match self.pick {
                Pick::Nullif => {
                    let mut values = values;
                    match (values.next().flatten(), values.next().flatten()) {
                        (Some(a), Some(b))
                            if key(a).map_err(refusal)? == key(b).map_err(refusal)? =>
                        {
                            None
                        }
                        (a, _) => a,
                    }
                }
                _ => {
                    let mut picked: Option<(&str, Vec<u8>)> = None;
                    for value in values.flatten() {
                        let k = key(value).map_err(refusal)?;
                        let replace = match &picked {
                            None => true,
                            Some((_, p)) if self.pick == Pick::Greatest => k > *p,
                            Some((_, p)) => k < *p,
                        };
                        if replace {
                            picked = Some((value, k));
                        }
                    }
                    picked.map(|(value, _)| value)
                }
            };
            out.append_option(picked);
        }
        let out: ArrayRef = Arc::new(out.finish());
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?),
            false => ColumnarValue::Array(out),
        })
    }
}

/// unnest(tsvector), as strata_tsvector_unnest: each value's rows, a struct of the lexeme, its
/// positions and their weights (NULLs where it has none), the list unnest spreads.
#[derive(Debug, PartialEq, Eq, Hash)]
struct TsUnnest {
    signature: Signature,
}

pub const TSVECTOR_UNNEST: &str = "strata_tsvector_unnest";

fn unnest_row() -> DataType {
    use datafusion::arrow::datatypes::Fields;
    DataType::Struct(Fields::from(vec![
        Field::new("lexeme", DataType::Utf8, true),
        Field::new("positions", DataType::new_list(DataType::Int16, true), true),
        Field::new("weights", DataType::new_list(DataType::Utf8, true), true),
    ]))
}

impl ScalarUDFImpl for TsUnnest {
    fn name(&self) -> &str {
        TSVECTOR_UNNEST
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::new_list(unnest_row(), true))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        use datafusion::arrow::array::{Int16Builder, ListBuilder, StructBuilder};
        use datafusion::arrow::datatypes::Fields;
        let DataType::Struct(fields) = unnest_row() else {
            unreachable!("a struct")
        };
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = cast(&args.args[0].to_array(1)?, &DataType::Utf8)?;
        let input = input.as_string::<i32>();
        let row = StructBuilder::new(
            Fields::clone(&fields),
            vec![
                Box::new(StringBuilder::new()),
                Box::new(ListBuilder::new(Int16Builder::new())),
                Box::new(ListBuilder::new(StringBuilder::new())),
            ],
        );
        let mut out =
            ListBuilder::new(row).with_field(Arc::new(Field::new_list_field(unnest_row(), true)));
        for value in input {
            let Some(value) = value else {
                out.append_null();
                continue;
            };
            let vector = Tsvector::parse(value).map_err(refusal)?;
            let rows = out.values();
            for lexeme in &vector.0 {
                rows.field_builder::<StringBuilder>(0)
                    .expect("lexeme")
                    .append_value(&lexeme.word);
                let positions = rows
                    .field_builder::<ListBuilder<Int16Builder>>(1)
                    .expect("positions");
                match lexeme.pos.is_empty() {
                    true => positions.append_null(),
                    false => {
                        for &p in &lexeme.pos {
                            positions
                                .values()
                                .append_value(crate::tsearch::wep_pos(p) as i16);
                        }
                        positions.append(true);
                    }
                }
                let weights = rows
                    .field_builder::<ListBuilder<StringBuilder>>(2)
                    .expect("weights");
                match lexeme.pos.is_empty() {
                    true => weights.append_null(),
                    false => {
                        for &p in &lexeme.pos {
                            let w = ["D", "C", "B", "A"][crate::tsearch::wep_weight(p) as usize];
                            weights.values().append_value(w);
                        }
                        weights.append(true);
                    }
                }
                rows.append(true);
            }
            out.append(true);
        }
        let out: ArrayRef = Arc::new(out.finish());
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?),
            false => ColumnarValue::Array(out),
        })
    }
}

/// ts_rewrite(query, select) as `strata_ts_rewrite_rows(query, rows)`: names.rs makes the
/// select's text a list of structs of its two columns, which tsquery_rewrite_query reads through
/// SPI (tsrewrite.rs rewrite_rows).
#[derive(Debug, PartialEq, Eq, Hash)]
struct TsRewriteRows {
    signature: Signature,
}

pub const TS_REWRITE_ROWS: &str = "strata_ts_rewrite_rows";

impl ScalarUDFImpl for TsRewriteRows {
    fn name(&self) -> &str {
        TS_REWRITE_ROWS
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let pairs = match args.arg_fields[1].data_type() {
            DataType::List(item) => match item.data_type() {
                DataType::Struct(fields) => {
                    fields.len() == 2 && fields.iter().all(|f| crate::pgtypes::may_be_tsquery(f))
                }
                _ => false,
            },
            _ => false,
        };
        if !pairs || !crate::pgtypes::may_be_tsquery(&args.arg_fields[0]) {
            return Err(refusal(Refusal::new(
                "22023",
                "ts_rewrite query must return two tsquery columns",
            )));
        }
        Ok(Arc::new(PgType::Tsquery.field(self.name(), true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let queries = cast(&args.args[0].to_array(rows)?, &DataType::Utf8)?;
        let queries = queries.as_string::<i32>();
        let lists = args.args[1].to_array(rows)?;
        let lists = lists.as_list::<i32>();
        let parse = |a: &StringArray, i: usize| {
            (a.is_valid(i))
                .then(|| Tsquery::parse(a.value(i)))
                .transpose()
                .map_err(refusal)
        };
        let mut out = StringBuilder::with_capacity(rows, rows * 16);
        for row in 0..rows {
            let Some(q) = parse(queries, row)? else {
                out.append_null();
                continue;
            };
            let mut pairs = Vec::new();
            if lists.is_valid(row) {
                let list = lists.value(row);
                let list = list.as_struct();
                let (t, s) = (
                    cast(list.column(0), &DataType::Utf8)?,
                    cast(list.column(1), &DataType::Utf8)?,
                );
                let (t, s) = (t.as_string::<i32>(), s.as_string::<i32>());
                for i in 0..list.len() {
                    pairs.push((parse(t, i)?, parse(s, i)?));
                }
            }
            out.append_value(crate::tsrewrite::rewrite_rows(&q, &pairs).stored());
        }
        let out: ArrayRef = Arc::new(out.finish());
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?),
            false => ColumnarValue::Array(out),
        })
    }
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

/// A type compared by key: a tsvector (true) or a tsquery (false), or a range (range.rs), whose
/// text order is not range_cmp's either.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Keyed {
    Ts(bool),
    Range(crate::range::Sub),
}

fn keyed(field: &Field) -> Option<Keyed> {
    match () {
        _ if crate::pgtypes::is_tsvector(field) => Some(Keyed::Ts(true)),
        _ if crate::pgtypes::is_tsquery(field) => Some(Keyed::Ts(false)),
        _ => crate::pgtypes::range(field).map(Keyed::Range),
    }
}

/// The keyed type `e` is.
fn ts_type(e: &Expr, schema: &DFSchema) -> Option<Keyed> {
    let field = e.unnamed_field(schema).ok()?;
    keyed(&field)
}

fn is_keyed_field(field: &Field) -> bool {
    keyed(field).is_some()
}

/// `e`, of the type `ts_type` found, read through its key.
fn key(e: Expr, schema: &DFSchema) -> Expr {
    match ts_type(&e, schema) {
        Some(Keyed::Ts(vector)) => ts_key(vector).call(vec![e]),
        Some(Keyed::Range(sub)) => crate::range::key_call(sub, e),
        None => e,
    }
}

/// The rule, after strata_pg_type_casts, which reads a literal compared with a tsvector or a
/// tsquery as one (pgtypes.rs): both operands are then of the type. For the aggregator's session
/// only, as json's (main.rs).
#[derive(Debug)]
struct Rule;

impl AnalyzerRule for Rule {
    fn name(&self) -> &str {
        "strata_tsearch_comparisons"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> DfResult<LogicalPlan> {
        pg_ts_comparisons(plan)
    }
}

pub fn install_rule(ctx: &datafusion::prelude::SessionContext) {
    ctx.add_analyzer_rule(Arc::new(Rule));
}

/// Postgres's comparisons of tsvectors and tsqueries where `plan` and its subqueries compare them.
fn pg_ts_comparisons(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    let mut changed = false;
    let plan = plan.transform_up_with_subqueries(|plan| {
        if plan.inputs().is_empty() {
            return Ok(Transformed::no(plan));
        }
        let schema = merge_schema(&plan.inputs());
        let grouped = |e: &Expr, input: &DFSchema| ts_type(e, input).map(|_| key(e.clone(), input));
        let plan = match plan {
            LogicalPlan::Distinct(Distinct::All(input))
                if (input.schema().fields().iter()).any(|f| is_keyed_field(f)) =>
            {
                let columns = input.schema().columns().into_iter().map(Expr::Column);
                let aggregate = Aggregate::try_new(input, columns.collect(), vec![])?;
                Transformed::yes(crate::numeric::group_by_key(aggregate, grouped, grouped)?)
            }
            LogicalPlan::Aggregate(mut aggregate) => {
                aggregate.aggr_expr = (aggregate.aggr_expr.into_iter())
                    .map(crate::range::without_distinct)
                    .collect();
                let aggregate = rewrite_expressions(LogicalPlan::Aggregate(aggregate), &schema)?;
                let LogicalPlan::Aggregate(a) = aggregate.data else {
                    unreachable!("an Aggregate stays one");
                };
                let regrouped = crate::numeric::group_by_key(a, grouped, grouped)?;
                let regroup = !matches!(regrouped, LogicalPlan::Aggregate(_));
                Transformed::new_transformed(regrouped, aggregate.transformed || regroup)
            }
            LogicalPlan::Sort(mut sort) => {
                let mut sorted = false;
                for s in &mut sort.expr {
                    if ts_type(&s.expr, &schema).is_some() {
                        s.expr = key(s.expr.clone(), &schema);
                        sorted = true;
                    }
                }
                let plan = rewrite_expressions(LogicalPlan::Sort(sort), &schema)?;
                Transformed::new_transformed(plan.data, plan.transformed || sorted)
            }
            LogicalPlan::Join(mut join) => {
                let (left, right) = (join.left.schema().clone(), join.right.schema().clone());
                let mut keyed = false;
                for (l, r) in &mut join.on {
                    let lt = ts_type(l, &left);
                    if lt.is_some() && lt == ts_type(r, &right) {
                        *l = key(l.clone(), &left);
                        *r = key(r.clone(), &right);
                        keyed = true;
                    }
                }
                let plan = rewrite_expressions(LogicalPlan::Join(join), &schema)?;
                Transformed::new_transformed(plan.data, plan.transformed || keyed)
            }
            plan => rewrite_expressions(plan, &schema)?,
        };
        changed |= plan.transformed;
        match changed {
            true => plan.data.recompute_schema().map(Transformed::yes),
            false => Ok(plan),
        }
    })?;
    Ok(plan.data)
}

/// `plan`'s expressions with tsvectors and tsqueries compared by key, under their own names.
fn rewrite_expressions(plan: LogicalPlan, schema: &DFSchema) -> DfResult<Transformed<LogicalPlan>> {
    let names = NamePreserver::new(&plan);
    plan.map_expressions(|expr| {
        let name = names.save(&expr);
        let rewritten = expr.transform_up(|e| compare(e, schema))?;
        Ok(rewritten.update_data(|e| name.restore(e)))
    })
}

/// Comparisons of two of one type.
fn compare(e: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    let ty = |e: &Expr| ts_type(e, schema);
    let key = |e: Expr| key(e, schema);
    Ok(match e {
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if crate::types::comparison(op) && ty(&left).is_some() && ty(&left) == ty(&right) =>
        {
            Transformed::yes(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(key(*left)),
                op,
                right: Box::new(key(*right)),
            }))
        }
        Expr::Between(b)
            if ty(&b.expr).is_some() && ty(&b.expr) == ty(&b.low) && ty(&b.expr) == ty(&b.high) =>
        {
            Transformed::yes(Expr::Between(Between {
                expr: Box::new(key(*b.expr)),
                negated: b.negated,
                low: Box::new(key(*b.low)),
                high: Box::new(key(*b.high)),
            }))
        }
        Expr::InList(l) if ty(&l.expr).is_some() && l.list.iter().all(|e| ty(e) == ty(&l.expr)) => {
            Transformed::yes(Expr::InList(InList {
                expr: Box::new(key(*l.expr)),
                list: l.list.into_iter().map(key).collect(),
                negated: l.negated,
            }))
        }
        Expr::ScalarFunction(f)
            if let Some(pick) = match f.name() {
                "greatest" => Some(Pick::Greatest),
                "least" => Some(Pick::Least),
                "nullif" => Some(Pick::Nullif),
                _ => None,
            } && let Some(vector) = f.args.iter().find_map(|a| ty(a))
                && (f.args.iter()).all(|a| {
                    let a = match a {
                        Expr::Cast(c) => c.expr.as_ref(),
                        a => a,
                    };
                    ty(a) == Some(vector) || matches!(a, Expr::Literal(v, _) if v.is_null())
                }) =>
        {
            Transformed::yes(Arc::new(ts_pick(pick)).call(f.args))
        }
        Expr::WindowFunction(mut w) => {
            let params = &mut w.params;
            let mut keyed = false;
            for p in &mut params.partition_by {
                if ty(p).is_some() {
                    *p = key(p.clone());
                    keyed = true;
                }
            }
            for s in &mut params.order_by {
                if ty(&s.expr).is_some() {
                    s.expr = key(s.expr.clone());
                    keyed = true;
                }
            }
            Transformed::new_transformed(Expr::WindowFunction(w), keyed)
        }
        e => Transformed::no(e),
    })
}

/// Whether `expr` reads a key, which the leaves cannot compute (table::leaf_sql).
pub fn reads_key(expr: &Expr) -> bool {
    expr.exists(|e| {
        Ok(matches!(e, Expr::ScalarFunction(f)
            if matches!(f.func.name(), TSVECTOR_KEY | TSQUERY_KEY)
                || crate::range::is_key(f.func.name())
                || PICKS.contains(&f.func.name())))
    })
    .unwrap_or(false)
}

/// Registers the keys, by which a plan's text names them, the functions and `@@`.
pub fn install(ctx: &datafusion::prelude::SessionContext) -> anyhow::Result<()> {
    use datafusion::execution::FunctionRegistry;
    for vector in [true, false] {
        ctx.register_udf(ts_key(vector).as_ref().clone());
    }
    for pick in [Pick::Greatest, Pick::Least, Pick::Nullif] {
        ctx.register_udf(ts_pick(pick));
    }
    ctx.register_udf(ScalarUDF::new_from_impl(TsRewriteRows {
        signature: Signature::any(2, Volatility::Stable),
    }));
    ctx.register_udf(ScalarUDF::new_from_impl(TsUnnest {
        signature: Signature::any(1, Volatility::Immutable),
    }));
    for function in Function::ALL {
        let inner = match function {
            Function::Length => Some(FunctionRegistry::udf(ctx, "length")?),
            _ => None,
        };
        let signature = match &inner {
            Some(inner) => inner.signature().clone(),
            // A user-defined signature takes no call of no arguments.
            None if function == Function::CurrentConfig => Signature::nullary(Volatility::Stable),
            None => Signature::user_defined(Volatility::Immutable),
        };
        ctx.register_udf(ScalarUDF::new_from_impl(TsFn {
            function,
            inner,
            signature,
        }));
    }
    ctx.state_ref()
        .write()
        .register_expr_planner(Arc::new(Operators))?;
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Functions and `@@` (to_tsany.c, tsvector_op.c)

/// The functions, by their catalog names: to_tsvector and the four of a query, each of a
/// configuration or of the session's (default_text_search_config), and those of `@@`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Function {
    ToTsvector,
    ToTsquery,
    PlaintoTsquery,
    PhrasetoTsquery,
    WebsearchToTsquery,
    MatchVq,
    MatchQv,
    MatchTt,
    MatchTq,
    Setweight,
    Strip,
    Length,
    Numnode,
    Querytree,
    Concat,
    And,
    Or,
    Not,
    Phrase,
    Rank,
    RankCd,
    Headline,
    Delete,
    Filter,
    ToArray,
    FromArray,
    Contains,
    Contained,
    Rewrite,
    Lexize,
    CurrentConfig,
    JsonToTsvector,
    JsonbToTsvector,
    TokenType,
    Parse,
    Debug,
}

impl Function {
    const ALL: [Function; 36] = [
        Function::ToTsvector,
        Function::ToTsquery,
        Function::PlaintoTsquery,
        Function::PhrasetoTsquery,
        Function::WebsearchToTsquery,
        Function::MatchVq,
        Function::MatchQv,
        Function::MatchTt,
        Function::MatchTq,
        Function::Setweight,
        Function::Strip,
        Function::Length,
        Function::Numnode,
        Function::Querytree,
        Function::Concat,
        Function::And,
        Function::Or,
        Function::Not,
        Function::Phrase,
        Function::Rank,
        Function::RankCd,
        Function::Headline,
        Function::Delete,
        Function::Filter,
        Function::ToArray,
        Function::FromArray,
        Function::Contains,
        Function::Contained,
        Function::Rewrite,
        Function::Lexize,
        Function::CurrentConfig,
        Function::JsonToTsvector,
        Function::JsonbToTsvector,
        Function::TokenType,
        Function::Parse,
        Function::Debug,
    ];

    fn name(self) -> &'static str {
        match self {
            Function::ToTsvector => "to_tsvector",
            Function::ToTsquery => "to_tsquery",
            Function::PlaintoTsquery => "plainto_tsquery",
            Function::PhrasetoTsquery => "phraseto_tsquery",
            Function::WebsearchToTsquery => "websearch_to_tsquery",
            Function::MatchVq => "ts_match_vq",
            Function::MatchQv => "ts_match_qv",
            Function::MatchTt => "ts_match_tt",
            Function::MatchTq => "ts_match_tq",
            Function::Setweight => "setweight",
            Function::Strip => "strip",
            Function::Length => "length",
            Function::Numnode => "numnode",
            Function::Querytree => "querytree",
            Function::Concat => "tsvector_concat",
            Function::And => "tsquery_and",
            Function::Or => "tsquery_or",
            Function::Not => "tsquery_not",
            Function::Phrase => "tsquery_phrase",
            Function::Rank => "ts_rank",
            Function::RankCd => "ts_rank_cd",
            Function::Headline => "ts_headline",
            Function::Delete => "ts_delete",
            Function::Filter => "ts_filter",
            Function::ToArray => "tsvector_to_array",
            Function::FromArray => "array_to_tsvector",
            Function::Contains => "tsq_mcontains",
            Function::Contained => "tsq_mcontained",
            Function::Rewrite => "ts_rewrite",
            Function::Lexize => "ts_lexize",
            Function::CurrentConfig => "get_current_ts_config",
            Function::JsonToTsvector => "json_to_tsvector",
            Function::JsonbToTsvector => "jsonb_to_tsvector",
            Function::TokenType => "ts_token_type",
            Function::Parse => "ts_parse",
            Function::Debug => "ts_debug",
        }
    }

    /// A query function's tokenizer and the operator between the lexemes of one value
    /// (to_tsquery_byid and the others' data.qoperator).
    fn query(self) -> Option<(Syntax, Op)> {
        match self {
            Function::ToTsquery => Some((Syntax::Standard, Op::Phrase)),
            Function::PlaintoTsquery => Some((Syntax::Plain, Op::And)),
            Function::PhrasetoTsquery => Some((Syntax::Plain, Op::Phrase)),
            Function::WebsearchToTsquery => Some((Syntax::Web, Op::Phrase)),
            _ => None,
        }
    }

    fn udf(self) -> Arc<ScalarUDF> {
        Arc::new(ScalarUDF::new_from_impl(TsFn {
            function: self,
            inner: None,
            signature: Signature::user_defined(Volatility::Immutable),
        }))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TsFn {
    function: Function,
    /// length's function of the other types.
    inner: Option<Arc<ScalarUDF>>,
    signature: Signature,
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// The configuration of a row: a regconfig's name, as regconfigin reads an unknown literal, or
/// its oid; None for NULL.
fn config_at(array: &ArrayRef, row: usize) -> Result<Option<Config>, Refusal> {
    if array.is_null(row) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Utf8 => {
            let text = array.as_string::<i32>().value(row);
            Config::of_name(text).map(Some).map_err(|e| e.literal(text))
        }
        _ => {
            let oids =
                cast(array, &DataType::Int64).map_err(|e| Refusal::new("XX000", e.to_string()))?;
            Config::of_oid(oids.as_primitive::<Int64Type>().value(row)).map(Some)
        }
    }
}

/// The dictionary of a row: a regdictionary's name, as regdictionaryin reads an unknown literal,
/// or its oid; None for NULL.
fn dictionary_at(array: &ArrayRef, row: usize) -> Result<Option<Dictionary>, Refusal> {
    if null_at(array, row) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Utf8 => {
            let text = array.as_string::<i32>().value(row);
            Dictionary::of_name(text)
                .map(Some)
                .map_err(|e| e.literal(text))
        }
        _ => {
            let oids =
                cast(array, &DataType::Int64).map_err(|e| Refusal::new("XX000", e.to_string()))?;
            Dictionary::of_oid(oids.as_primitive::<Int64Type>().value(row)).map(Some)
        }
    }
}

/// A row's weights of ts_rank and ts_rank_cd: a real[]'s text, or a real[] as array_out writes
/// it, as float4in reads its elements.
fn weights_at(array: &ArrayRef, row: usize) -> Result<[f32; 4], Refusal> {
    let text =
        crate::types::scalar_texts(array).map_err(|e| Refusal::new("XX000", e.to_string()))?;
    let text = text.as_string::<i32>().value(row);
    let (elements, dims) = crate::pgtypes::parse_array_dims(text)?;
    let given = (elements.iter())
        .map(|e| match e {
            Some(e) => (e.trim().parse::<f32>()).map(Some).map_err(|_| {
                Refusal::new(
                    "22P02",
                    format!("invalid input syntax for type real: \"{e}\""),
                )
            }),
            None => Ok(None),
        })
        .collect::<Result<Vec<_>, _>>()?;
    crate::tsearch::weights(&given, dims.len())
}

/// The query of `text` by `function`, its NOTICEs raised for each call.
fn query_of(function: Function, config: Config, text: &str) -> Result<Tsquery, Refusal> {
    let (syntax, operator) = function.query().expect("a query's function");
    let (query, notices) = to_tsquery(config, syntax, operator, text)?;
    for notice in notices {
        crate::server::raise_notice(notice, None);
    }
    Ok(query)
}

impl ScalarUDFImpl for TsFn {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// As they are: function resolution (procs.rs) cast them to the catalog's types, a
    /// regconfig's unknown literal left as its text.
    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        match &self.inner {
            Some(inner) => inner.coerce_types(types),
            None => Ok(types.to_vec()),
        }
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        internal_err!("return_field_from_args is used instead")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let vector = args
            .arg_fields
            .first()
            .is_some_and(|f| crate::pgtypes::is_tsvector(f));
        if self.function == Function::Length && !vector {
            return (self.inner.as_ref())
                .expect("length wraps the others'")
                .return_field_from_args(args);
        }
        // ts_rewrite(query, select): the pairs of a query's rows, which a function strata
        // computes does not run.
        if self.function == Function::Rewrite && args.arg_fields.len() == 2 {
            return Err(refusal(Refusal::new(
                "0A000",
                "strata's ts_rewrite takes the target and substitute as tsquery values, not a query's text",
            )));
        }
        if self.function == Function::Not
            && let Some(first) = args.arg_fields.first()
            && !crate::pgtypes::is_tsquery(first)
        {
            let value = args.scalar_arguments.first().copied().flatten();
            return Err(crate::resolution::no_tsquery_not(first, value));
        }
        let name = self.name();
        if self.function == Function::CurrentConfig {
            let field =
                datafusion_pg_catalog::pg_catalog::oid_field::oid_field(name, "regconfig", true);
            let mut metadata = field.metadata().clone();
            metadata.insert(
                datafusion_pg_catalog::pg_catalog::oid_field::REG_TYPE_KEY.to_owned(),
                "regconfig".to_owned(),
            );
            return Ok(Arc::new(field.with_metadata(metadata)));
        }
        if let Some(fields) = set_fields(self.function) {
            let row = Field::new_list_field(DataType::Struct(fields), true);
            return Ok(Arc::new(Field::new_list(name, row, true)));
        }
        if self.function == Function::Headline {
            // Of the document's type: text, json or jsonb.
            let doc = &args.arg_fields[usize::from(headline_configured(args.arg_fields))];
            return Ok(Arc::new(match () {
                _ if crate::json::is_jsonb(doc) => PgType::Jsonb.field(name, true),
                _ if crate::pgtypes::is_json(doc) => PgType::Json.field(name, true),
                _ => Field::new(name, DataType::Utf8, true),
            }));
        }
        Ok(Arc::new(match self.function {
            Function::ToTsvector
            | Function::Setweight
            | Function::Strip
            | Function::Concat
            | Function::Delete
            | Function::Filter
            | Function::FromArray
            | Function::JsonToTsvector
            | Function::JsonbToTsvector => PgType::Tsvector.field(name, true),
            Function::ToArray | Function::Lexize => {
                Field::new_list(name, Field::new_list_field(DataType::Utf8, true), true)
            }
            Function::Rewrite => PgType::Tsquery.field(name, true),
            Function::And | Function::Or | Function::Not | Function::Phrase => {
                PgType::Tsquery.field(name, true)
            }
            f if f.query().is_some() => PgType::Tsquery.field(name, true),
            Function::Length | Function::Numnode => Field::new(name, DataType::Int32, true),
            Function::Querytree => Field::new(name, DataType::Utf8, true),
            Function::Rank | Function::RankCd => Field::new(name, DataType::Float32, true),
            _ => Field::new(name, DataType::Boolean, true),
        }))
    }

    /// The session's configuration written into the calls that take it: a leaf worker computes
    /// a columnstore filter without the session's settings (worker.rs), and the plan cache keys
    /// plans by it (plan_settings). text@@text and text@@tsquery as ts_match_tt and ts_match_tq
    /// compute them.
    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> DfResult<ExprSimplifyResult> {
        let session = || {
            let config =
                Config::of_name(&crate::settings::text_search_config(info.config_options()))
                    .map_err(refusal)?;
            Ok::<_, DataFusionError>(Expr::Literal(
                ScalarValue::Utf8(Some(config.name().to_owned())),
                None,
            ))
        };
        let call = |function: Function, args: Vec<Expr>| {
            Expr::ScalarFunction(ScalarFunction::new_udf(function.udf(), args))
        };
        Ok(ExprSimplifyResult::Simplified(
            match (self.function, args.as_slice()) {
                (f, [text]) if f == Function::ToTsvector || f.query().is_some() => {
                    call(f, vec![session()?, text.clone()])
                }
                (f @ (Function::JsonToTsvector | Function::JsonbToTsvector), [_, _]) => {
                    call(f, [vec![session()?], args.clone()].concat())
                }
                (Function::Debug, [_]) => {
                    call(Function::Debug, [vec![session()?], args.clone()].concat())
                }
                (Function::Headline, [_, _]) => call(
                    Function::Headline,
                    [vec![session()?], args.clone()].concat(),
                ),
                // By its field: a tsquery constant is a literal by now, marked as one, which
                // is_tsquery reads as an unknown literal.
                (Function::Headline, [_, query, _])
                    if (query.unnamed_field(info.schema()))
                        .is_ok_and(|f| crate::pgtypes::is_tsquery(&f)) =>
                {
                    call(
                        Function::Headline,
                        [vec![session()?], args.clone()].concat(),
                    )
                }
                (Function::MatchTt, [a, b]) => call(
                    Function::MatchVq,
                    vec![
                        call(Function::ToTsvector, vec![session()?, a.clone()]),
                        call(Function::PlaintoTsquery, vec![session()?, b.clone()]),
                    ],
                ),
                (Function::MatchTq, [a, q]) => call(
                    Function::MatchVq,
                    vec![
                        call(Function::ToTsvector, vec![session()?, a.clone()]),
                        q.clone(),
                    ],
                ),
                _ => return Ok(ExprSimplifyResult::Original(args)),
            },
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        if self.function == Function::CurrentConfig {
            let config =
                Config::of_name(&crate::settings::text_search_config(&args.config_options))
                    .map_err(refusal)?;
            return Ok(ColumnarValue::Scalar(ScalarValue::Int32(Some(
                config.oid() as i32,
            ))));
        }
        let vector = crate::pgtypes::is_tsvector(&args.arg_fields[0]);
        if self.function == Function::Length && !vector {
            return (self.inner.as_ref())
                .expect("length wraps the others'")
                .invoke_with_args(args);
        }
        if self.function == Function::Headline {
            return headline(args);
        }
        if set_fields(self.function).is_some() {
            return sets(self.function, args);
        }
        if matches!(
            self.function,
            Function::JsonToTsvector | Function::JsonbToTsvector
        ) {
            return json_vectors(self.function == Function::JsonbToTsvector, args);
        }
        if !matches!(
            self.function,
            Function::ToTsvector
                | Function::ToTsquery
                | Function::PlaintoTsquery
                | Function::PhrasetoTsquery
                | Function::WebsearchToTsquery
                | Function::MatchVq
                | Function::MatchQv
                | Function::MatchTt
                | Function::MatchTq
        ) {
            return self.compute(args);
        }
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let arrays = (args.args.iter())
            .map(|a| a.to_array(rows))
            .collect::<DfResult<Vec<_>>>()?;
        let session = || {
            Config::of_name(&crate::settings::text_search_config(&args.config_options))
                .map_err(refusal)
        };
        // The function's configuration argument, the first of two; the others are of text,
        // tsvector or tsquery.
        let configured = arrays.len() == 2 && self.function.query().is_some()
            || arrays.len() == 2 && self.function == Function::ToTsvector;
        let texts = (arrays.iter().skip(usize::from(configured)))
            .map(|a| cast(a, &DataType::Utf8))
            .collect::<Result<Vec<_>, _>>()?;
        let text = |i: usize, row: usize| {
            let a = texts[i].as_string::<i32>();
            a.is_valid(row).then(|| a.value(row))
        };
        let default = match configured {
            true => None,
            false => Some(session()?),
        };
        // to_tsvector of a json's or jsonb's strings.
        let doc = args.arg_fields.last();
        let json = match () {
            _ if doc.is_some_and(|d| crate::json::is_jsonb(d)) => Some(true),
            _ if doc.is_some_and(|d| crate::pgtypes::is_json(d)) => Some(false),
            _ => None,
        };
        let output: ArrayRef = match self.function {
            Function::MatchVq | Function::MatchQv | Function::MatchTt | Function::MatchTq => {
                let mut out = BooleanBuilder::with_capacity(rows);
                let config = default.expect("@@'s configuration is the session's");
                for row in 0..rows {
                    let (Some(a), Some(b)) = (text(0, row), text(1, row)) else {
                        out.append_null();
                        continue;
                    };
                    let (vector, query) = match self.function {
                        Function::MatchVq => (Tsvector::parse(a), Tsquery::parse(b)),
                        Function::MatchQv => (Tsvector::parse(b), Tsquery::parse(a)),
                        Function::MatchTt => (
                            to_tsvector(config, a),
                            query_of(Function::PlaintoTsquery, config, b),
                        ),
                        _ => (to_tsvector(config, a), Tsquery::parse(b)),
                    };
                    out.append_value(matches(&vector.map_err(refusal)?, &query.map_err(refusal)?));
                }
                Arc::new(out.finish())
            }
            function => {
                let mut out = StringBuilder::with_capacity(rows, rows * 16);
                for row in 0..rows {
                    let config = match default {
                        Some(config) => Some(config),
                        None => config_at(&arrays[0], row).map_err(refusal)?,
                    };
                    let (Some(config), Some(text)) = (config, text(0, row)) else {
                        out.append_null();
                        continue;
                    };
                    let value = match function {
                        Function::ToTsvector => match json {
                            Some(jsonb) => json_vector(config, text, jsonb, JSON_STRING),
                            None => to_tsvector(config, text),
                        }
                        .map(|v| v.text()),
                        _ => query_of(function, config, text).map(|q| q.stored()),
                    };
                    out.append_value(value.map_err(refusal)?);
                }
                Arc::new(out.finish())
            }
        };
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

impl TsFn {
    /// The functions of tsvector_op.c, tsquery_op.c and tsrank.c, row by row.
    fn compute(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let arrays = (args.args.iter())
            .map(|a| a.to_array(rows))
            .collect::<DfResult<Vec<_>>>()?;
        // ts_rank's and ts_rank_cd's weights come first where given.
        let weighted = matches!(self.function, Function::Rank | Function::RankCd)
            && !crate::pgtypes::is_tsvector(&args.arg_fields[0]);
        let from = usize::from(weighted);
        let text = |i: usize| -> DfResult<ArrayRef> { Ok(cast(&arrays[i], &DataType::Utf8)?) };
        let vector = |a: &ArrayRef, row: usize| {
            let a = a.as_string::<i32>();
            a.is_valid(row)
                .then(|| Tsvector::parse(a.value(row)))
                .transpose()
                .map_err(refusal)
        };
        let query = |a: &ArrayRef, row: usize| {
            let a = a.as_string::<i32>();
            a.is_valid(row)
                .then(|| Tsquery::parse(a.value(row)))
                .transpose()
                .map_err(refusal)
        };
        let int = |i: usize| -> DfResult<Option<ArrayRef>> {
            arrays
                .get(i)
                .map(|a| cast(a, &DataType::Int32))
                .transpose()
                .map_err(Into::into)
        };
        let ints = |a: &Option<ArrayRef>, row: usize, default: i32| match a {
            Some(a) => {
                let a = a.as_primitive::<datafusion::arrow::datatypes::Int32Type>();
                a.is_valid(row).then(|| a.value(row))
            }
            None => Some(default),
        };
        let output: ArrayRef = match self.function {
            Function::Setweight | Function::Strip | Function::Concat => {
                let first = text(0)?;
                let second = arrays.get(1).map(|_| text(1)).transpose()?;
                let only = arrays.get(2);
                let mut out = StringBuilder::with_capacity(rows, rows * 16);
                for row in 0..rows {
                    let Some(v) = vector(&first, row)? else {
                        out.append_null();
                        continue;
                    };
                    let v = match self.function {
                        Function::Strip => v.strip(),
                        Function::Concat => {
                            let Some(w) = vector(second.as_ref().expect("two"), row)? else {
                                out.append_null();
                                continue;
                            };
                            v.concat(&w).map_err(refusal)?
                        }
                        _ => {
                            let weights = second.as_ref().expect("a weight");
                            let weights = weights.as_string::<i32>();
                            if weights.is_null(row) || only.is_some_and(|a| a.is_null(row)) {
                                out.append_null();
                                continue;
                            }
                            let weight =
                                parse_weight(weights.value(row).bytes().next()).map_err(refusal)?;
                            match only {
                                Some(only) => {
                                    let list = only.as_list::<i32>().value(row);
                                    let list = cast(&list, &DataType::Utf8)?;
                                    let words: Vec<&str> =
                                        list.as_string::<i32>().iter().flatten().collect();
                                    v.set_weight(weight, Some(&words))
                                }
                                None => v.set_weight(weight, None),
                            }
                        }
                    };
                    out.append_value(v.text());
                }
                Arc::new(out.finish())
            }
            Function::And | Function::Or | Function::Not | Function::Phrase => {
                let first = text(0)?;
                let second = arrays.get(1).map(|_| text(1)).transpose()?;
                let distance = int(2)?;
                let mut out = StringBuilder::with_capacity(rows, rows * 16);
                for row in 0..rows {
                    let a = query(&first, row)?;
                    let b = match &second {
                        Some(second) => query(second, row)?.map(Some),
                        None => Some(None),
                    };
                    let (Some(a), Some(b), Some(distance)) = (a, b, ints(&distance, row, 1)) else {
                        out.append_null();
                        continue;
                    };
                    let joined = match (self.function, b) {
                        (Function::Not, _) => a.not(),
                        (Function::And, Some(b)) => a.join(b, Op::And, 0).map_err(refusal)?,
                        (Function::Or, Some(b)) => a.join(b, Op::Or, 0).map_err(refusal)?,
                        (_, Some(b)) => a.join(b, Op::Phrase, distance).map_err(refusal)?,
                        (_, None) => return internal_err!("{} takes two", self.name()),
                    };
                    out.append_value(joined.stored());
                }
                Arc::new(out.finish())
            }
            Function::Length | Function::Numnode => {
                let first = text(0)?;
                let mut out = datafusion::arrow::array::Int32Builder::with_capacity(rows);
                for row in 0..rows {
                    let n = match self.function {
                        Function::Length => vector(&first, row)?.map(|v| v.0.len() as i32),
                        _ => query(&first, row)?.map(|q| q.numnode()),
                    };
                    out.append_option(n);
                }
                Arc::new(out.finish())
            }
            Function::Delete | Function::Filter => {
                let first = text(0)?;
                let mut out = StringBuilder::with_capacity(rows, rows * 16);
                for row in 0..rows {
                    let (Some(v), false) = (vector(&first, row)?, null_at(&arrays[1], row)) else {
                        out.append_null();
                        continue;
                    };
                    let v = match (self.function, arrays[1].data_type()) {
                        (Function::Delete, DataType::Utf8) => {
                            v.delete(&[arrays[1].as_string::<i32>().value(row)])
                        }
                        (Function::Delete, _) => {
                            let words = list_texts(&arrays[1].as_list::<i32>().value(row))?;
                            let words: Vec<&str> = words.iter().flatten().map(|w| &**w).collect();
                            v.delete(&words)
                        }
                        _ => v.filter(weight_mask(&arrays[1], row).map_err(refusal)?),
                    };
                    out.append_value(v.text());
                }
                Arc::new(out.finish())
            }
            Function::ToArray => {
                let first = text(0)?;
                let mut out = datafusion::arrow::array::ListBuilder::new(StringBuilder::new());
                for row in 0..rows {
                    match vector(&first, row)? {
                        Some(v) => out.append_value(v.0.into_iter().map(|l| Some(l.word))),
                        None => out.append_null(),
                    }
                }
                Arc::new(out.finish())
            }
            Function::FromArray => {
                let mut out = StringBuilder::with_capacity(rows, rows * 16);
                for row in 0..rows {
                    if null_at(&arrays[0], row) {
                        out.append_null();
                        continue;
                    }
                    let words = match arrays[0].data_type() {
                        DataType::Utf8 => {
                            let text = arrays[0].as_string::<i32>().value(row);
                            crate::pgtypes::parse_array_dims(text).map_err(refusal)?.0
                        }
                        _ => list_texts(&arrays[0].as_list::<i32>().value(row))?,
                    };
                    let lexemes = (words.into_iter())
                        .map(|w| match w {
                            None => {
                                Err(Refusal::new("22004", "lexeme array may not contain nulls"))
                            }
                            Some(w) if w.is_empty() => Err(Refusal::new(
                                "2200F",
                                "lexeme array may not contain empty strings",
                            )),
                            Some(word) => Ok(crate::tsearch::Lexeme {
                                word,
                                pos: Vec::new(),
                            }),
                        })
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(refusal)?;
                    out.append_value(Tsvector::unique(lexemes).text());
                }
                Arc::new(out.finish())
            }
            Function::Lexize => {
                let token = text(1)?;
                let token = token.as_string::<i32>();
                let mut out = datafusion::arrow::array::ListBuilder::new(StringBuilder::new());
                for row in 0..rows {
                    let dictionary = dictionary_at(&arrays[0], row).map_err(refusal)?;
                    match (dictionary, token.is_valid(row)) {
                        (Some(d), true) => {
                            out.append_value(d.lexize(token.value(row)).into_iter().map(Some))
                        }
                        _ => out.append_null(),
                    }
                }
                Arc::new(out.finish())
            }
            Function::Rewrite => {
                let (first, second, third) = (text(0)?, text(1)?, text(2)?);
                let mut out = StringBuilder::with_capacity(rows, rows * 16);
                for row in 0..rows {
                    let (Some(q), Some(t), Some(s)) = (
                        query(&first, row)?,
                        query(&second, row)?,
                        query(&third, row)?,
                    ) else {
                        out.append_null();
                        continue;
                    };
                    out.append_value(crate::tsrewrite::rewrite(&q, &t, &s).stored());
                }
                Arc::new(out.finish())
            }
            Function::Contains | Function::Contained => {
                let (first, second) = (text(0)?, text(1)?);
                let mut out = BooleanBuilder::with_capacity(rows);
                for row in 0..rows {
                    let (Some(a), Some(b)) = (query(&first, row)?, query(&second, row)?) else {
                        out.append_null();
                        continue;
                    };
                    out.append_value(match self.function {
                        Function::Contains => a.contains(&b),
                        _ => b.contains(&a),
                    });
                }
                Arc::new(out.finish())
            }
            Function::Querytree => {
                let first = text(0)?;
                let mut out = StringBuilder::with_capacity(rows, rows * 16);
                for row in 0..rows {
                    out.append_option(query(&first, row)?.map(|q| q.querytree()));
                }
                Arc::new(out.finish())
            }
            Function::Rank | Function::RankCd => {
                let (v, q) = (text(from)?, text(from + 1)?);
                let method = int(from + 2)?;
                let mut out = datafusion::arrow::array::Float32Builder::with_capacity(rows);
                for row in 0..rows {
                    let weights = match weighted {
                        true if arrays[0].is_null(row) => None,
                        true => Some(weights_at(&arrays[0], row).map_err(refusal)?),
                        false => Some(crate::tsearch::WEIGHTS),
                    };
                    let (Some(w), Some(t), Some(q), Some(method)) = (
                        weights,
                        vector(&v, row)?,
                        query(&q, row)?,
                        ints(&method, row, 0),
                    ) else {
                        out.append_null();
                        continue;
                    };
                    out.append_value(match self.function {
                        Function::Rank => crate::tsearch::rank(&w, &t, &q, method),
                        _ => crate::tsearch::rank_cd(&w, &t, &q, method),
                    });
                }
                Arc::new(out.finish())
            }
            f => return internal_err!("{} is computed elsewhere", f.name()),
        };
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

/// Whether a row's value is NULL, an untyped NULL's (a NullArray, whose nulls() is None) too.
fn null_at(array: &ArrayRef, row: usize) -> bool {
    array.logical_nulls().is_some_and(|n| n.is_null(row))
}

/// The elements of a text[] (of any dimensions), in order.
fn list_texts(values: &ArrayRef) -> DfResult<Vec<Option<String>>> {
    if let DataType::List(_) = values.data_type() {
        let lists = values.as_list::<i32>();
        let mut out = Vec::new();
        for i in 0..lists.len() {
            out.extend(list_texts(&lists.value(i))?);
        }
        return Ok(out);
    }
    let texts = cast(values, &DataType::Utf8)?;
    Ok((texts.as_string::<i32>().iter())
        .map(|t| t.map(str::to_owned))
        .collect())
}

/// ts_filter's weights of a row, a "char"[] (an unknown literal's text, which array_in reads by
/// charin): the mask of tsvector_filter, A's bit 3, each element checked in order.
fn weight_mask(array: &ArrayRef, row: usize) -> Result<u8, Refusal> {
    let chars = match array.data_type() {
        DataType::Utf8 => {
            let text = array.as_string::<i32>().value(row);
            (crate::pgtypes::parse_array_dims(text)?.0.into_iter())
                .map(|c| c.map(|c| crate::pgtypes::char_in(&c)))
                .collect()
        }
        _ => list_texts(&array.as_list::<i32>().value(row))
            .map_err(|e| Refusal::new("XX000", e.to_string()))?,
    };
    let mut mask = 0;
    for c in chars {
        let Some(c) = c else {
            return Err(Refusal::new("22004", "weight array may not contain nulls"));
        };
        mask |= match c.chars().next().unwrap_or('\0') {
            'a' | 'A' => 1 << 3,
            'b' | 'B' => 1 << 2,
            'c' | 'C' => 1 << 1,
            'd' | 'D' => 1,
            c => {
                return Err(Refusal::new(
                    "22023",
                    format!("unrecognized weight: \"{c}\""),
                ));
            }
        };
    }
    Ok(mask)
}

/// The columns of the rows of ts_token_type, ts_parse and ts_debug, which names.rs makes a
/// relation of (SETS).
fn set_fields(function: Function) -> Option<datafusion::arrow::datatypes::Fields> {
    let text = |name: &str| Field::new(name, DataType::Utf8, true);
    let texts =
        |name: &str| Field::new_list(name, Field::new_list_field(DataType::Utf8, true), true);
    let tokid = Field::new("tokid", DataType::Int32, true);
    Some(match function {
        Function::TokenType => vec![tokid, text("alias"), text("description")].into(),
        Function::Parse => vec![tokid, text("token")].into(),
        Function::Debug => vec![
            text("alias"),
            text("description"),
            text("token"),
            texts("dictionaries"),
            text("dictionary"),
            texts("lexemes"),
        ]
        .into(),
        _ => return None,
    })
}

/// The parser of a row's ts_token_type or ts_parse: the default parser, by name or oid.
fn parser_at(array: &ArrayRef, row: usize) -> Result<Option<()>, Refusal> {
    if null_at(array, row) {
        return Ok(None);
    }
    match array.data_type() {
        DataType::Utf8 => Config::parser_of_name(array.as_string::<i32>().value(row)).map(Some),
        _ => {
            let oids =
                cast(array, &DataType::Int64).map_err(|e| Refusal::new("XX000", e.to_string()))?;
            match oids.as_primitive::<Int64Type>().value(row) {
                3722 => Ok(Some(())),
                oid => Err(Refusal::new(
                    "XX000",
                    format!("cache lookup failed for text search parser {oid}"),
                )),
            }
        }
    }
}

/// ts_token_type, ts_parse and ts_debug (a SQL function of the two and pg_ts_config_map): each
/// row's list of its rows.
fn sets(function: Function, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
    use datafusion::arrow::array::{Int32Builder, ListArray, ListBuilder, StructArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    let fields = set_fields(function).expect("a set's function");
    let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
    let rows = if scalar { 1 } else { args.number_rows };
    let arrays = (args.args.iter())
        .map(|a| a.to_array(rows))
        .collect::<DfResult<Vec<_>>>()?;
    let text = match arrays.get(1) {
        Some(a) => Some(cast(a, &DataType::Utf8)?),
        None => None,
    };
    let (mut tokids, mut aliases, mut descriptions) = (
        Int32Builder::new(),
        StringBuilder::new(),
        StringBuilder::new(),
    );
    let (mut tokens, mut dictionary) = (StringBuilder::new(), StringBuilder::new());
    let (mut dictionaries, mut lexemes) = (
        ListBuilder::new(StringBuilder::new()),
        ListBuilder::new(StringBuilder::new()),
    );
    let mut lengths = Vec::with_capacity(rows);
    let mut nulls = Vec::with_capacity(rows);
    for row in 0..rows {
        let text = text.as_ref().map(|t| t.as_string::<i32>());
        let config = match function {
            Function::Debug => config_at(&arrays[0], row).map_err(refusal)?,
            _ => parser_at(&arrays[0], row)
                .map_err(refusal)?
                .map(|()| Config::Simple),
        };
        let text = match text {
            Some(t) if t.is_valid(row) => Some(t.value(row)),
            Some(_) => None,
            None => Some(""),
        };
        let (Some(config), Some(text)) = (config, text) else {
            lengths.push(0);
            nulls.push(false);
            continue;
        };
        nulls.push(true);
        if function == Function::TokenType {
            for (i, (alias, description)) in crate::tsparser::TOKEN_TYPES.iter().enumerate() {
                tokids.append_value(i as i32 + 1);
                aliases.append_value(alias);
                descriptions.append_value(description);
            }
            lengths.push(crate::tsparser::TOKEN_TYPES.len());
            continue;
        }
        let mut parser = crate::tsparser::Parser::new(text);
        let mut n = 0;
        while let Some((ty, token)) = parser.next_token() {
            n += 1;
            if function == Function::Parse {
                tokids.append_value(i32::from(ty));
                tokens.append_value(token);
                continue;
            }
            let (alias, description) = crate::tsparser::TOKEN_TYPES[usize::from(ty) - 1];
            aliases.append_value(alias);
            descriptions.append_value(description);
            tokens.append_value(token);
            match config.dictionary(ty) {
                Some(d) => {
                    dictionaries.append_value([Some(d.name())]);
                    dictionary.append_value(d.name());
                    lexemes.append_value(d.lexize(token).into_iter().map(Some));
                }
                None => {
                    dictionaries.append_value(std::iter::empty::<Option<String>>());
                    dictionary.append_null();
                    lexemes.append_null();
                }
            }
        }
        lengths.push(n);
    }
    let columns: Vec<ArrayRef> = match function {
        Function::TokenType => vec![
            Arc::new(tokids.finish()),
            Arc::new(aliases.finish()),
            Arc::new(descriptions.finish()),
        ],
        Function::Parse => vec![Arc::new(tokids.finish()), Arc::new(tokens.finish())],
        _ => vec![
            Arc::new(aliases.finish()),
            Arc::new(descriptions.finish()),
            Arc::new(tokens.finish()),
            Arc::new(dictionaries.finish()),
            Arc::new(dictionary.finish()),
            Arc::new(lexemes.finish()),
        ],
    };
    let values = StructArray::try_new(fields.clone(), columns, None)?;
    let output: ArrayRef = Arc::new(ListArray::try_new(
        Arc::new(Field::new_list_field(DataType::Struct(fields), true)),
        OffsetBuffer::from_lengths(lengths),
        Arc::new(values),
        Some(nulls.into()),
    )?);
    Ok(match scalar {
        true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
        false => ColumnarValue::Array(output),
    })
}

/// The jsonb_index_flags of json_to_tsvector's flags (jtiString and the others).
const JSON_STRING: u8 = 1;
const JSON_NUMERIC: u8 = 2;
const JSON_BOOL: u8 = 4;
const JSON_KEY: u8 = 8;

/// parse_jsonb_index_flags: a jsonb string or array of strings, each a flag's name, its case
/// aside.
fn json_flags(flags: &str) -> Result<u8, Refusal> {
    const HINT: &str =
        "Possible values are: \"string\", \"numeric\", \"boolean\", \"key\", and \"all\".";
    let flags = crate::jsonb::Jsonb::parse(flags)?;
    let elements = match &flags {
        crate::jsonb::Jsonb::Array(elements) => elements.as_slice(),
        crate::jsonb::Jsonb::Object(_) => {
            return Err(Refusal::new(
                "22023",
                "wrong flag type, only arrays and scalars are allowed",
            ));
        }
        scalar => std::slice::from_ref(scalar),
    };
    let mut mask = 0;
    for e in elements {
        let crate::jsonb::Jsonb::String(name) = e else {
            return Err(Refusal::new("22023", "flag array element is not a string").hint(HINT));
        };
        mask |= match name.to_ascii_lowercase().as_str() {
            "all" => JSON_STRING | JSON_NUMERIC | JSON_BOOL | JSON_KEY,
            "key" => JSON_KEY,
            "string" => JSON_STRING,
            "numeric" => JSON_NUMERIC,
            "boolean" => JSON_BOOL,
            _ => {
                return Err(
                    Refusal::new("22023", format!("wrong flag in flag array: \"{name}\""))
                        .hint(HINT),
                );
            }
        };
    }
    Ok(mask)
}

/// json_to_tsvector_byid and jsonb_to_tsvector_byid (to_tsvector of a json's or jsonb's strings
/// too): the words of each scalar `flags` takes, one position left between two scalars that
/// gave words (add_to_tsvector), as a phrase does not run across them.
fn json_vector(config: Config, doc: &str, jsonb: bool, flags: u8) -> Result<Tsvector, Refusal> {
    use crate::jsonb::Scalar;
    let (mut words, mut pos) = (Vec::new(), 0);
    let mut add = |scalar: Scalar, text: &str| {
        let bit = match scalar {
            Scalar::Key => JSON_KEY,
            Scalar::String => JSON_STRING,
            Scalar::Number => JSON_NUMERIC,
            Scalar::Bool => JSON_BOOL,
        };
        if flags & bit == 0 {
            return;
        }
        let before = words.len();
        crate::tsparser::parse_text(config, text, &mut pos, &mut words);
        if words.len() > before {
            pos += 1;
        }
    };
    match jsonb {
        true => crate::jsonb::Jsonb::parse(doc)?.scalars(&mut add),
        false => crate::jsonb::json_scalars(doc, &mut add)?,
    }
    crate::tsparser::make_tsvector(words)
}

/// json_to_tsvector and jsonb_to_tsvector, of a configuration or the session's, row by row.
fn json_vectors(jsonb: bool, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
    let configured = args.args.len() == 3;
    let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
    let rows = if scalar { 1 } else { args.number_rows };
    let arrays = (args.args.iter())
        .map(|a| a.to_array(rows))
        .collect::<DfResult<Vec<_>>>()?;
    let from = usize::from(configured);
    let texts = (arrays[from..].iter())
        .map(|a| cast(a, &DataType::Utf8))
        .collect::<Result<Vec<_>, _>>()?;
    let session = match configured {
        true => None,
        false => Some(
            Config::of_name(&crate::settings::text_search_config(&args.config_options))
                .map_err(refusal)?,
        ),
    };
    let mut out = StringBuilder::with_capacity(rows, rows * 16);
    for row in 0..rows {
        let config = match session {
            Some(config) => Some(config),
            None => config_at(&arrays[0], row).map_err(refusal)?,
        };
        let (doc, flags) = (texts[0].as_string::<i32>(), texts[1].as_string::<i32>());
        let (Some(config), true, true) = (config, doc.is_valid(row), flags.is_valid(row)) else {
            out.append_null();
            continue;
        };
        let flags = json_flags(flags.value(row)).map_err(refusal)?;
        let vector = json_vector(config, doc.value(row), jsonb, flags).map_err(refusal)?;
        out.append_value(vector.text());
    }
    let output: ArrayRef = Arc::new(out.finish());
    Ok(match scalar {
        true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
        false => ColumnarValue::Array(output),
    })
}

/// Whether a ts_headline call's first argument is its configuration: of four, or of three the
/// second not the query (the others are document, query and options).
fn headline_configured(fields: &[FieldRef]) -> bool {
    fields.len() == 4 || fields.len() == 3 && !crate::pgtypes::is_tsquery(&fields[1])
}

/// ts_headline of text, json or jsonb, row by row (tsheadline.rs).
fn headline(args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
    let configured = headline_configured(&args.arg_fields);
    let from = usize::from(configured);
    let doc = &args.arg_fields[from];
    let (jsonb, json) = (crate::json::is_jsonb(doc), crate::pgtypes::is_json(doc));
    let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
    let rows = if scalar { 1 } else { args.number_rows };
    let arrays = (args.args.iter())
        .map(|a| a.to_array(rows))
        .collect::<DfResult<Vec<_>>>()?;
    let texts = (arrays[from..].iter())
        .map(|a| cast(a, &DataType::Utf8))
        .collect::<Result<Vec<_>, _>>()?;
    let text = |i: usize, row: usize| {
        let a = texts[i].as_string::<i32>();
        a.is_valid(row).then(|| a.value(row))
    };
    let session = match configured {
        true => None,
        false => Some(
            Config::of_name(&crate::settings::text_search_config(&args.config_options))
                .map_err(refusal)?,
        ),
    };
    let mut out = StringBuilder::with_capacity(rows, rows * 32);
    for row in 0..rows {
        let config = match session {
            Some(config) => Some(config),
            None => config_at(&arrays[0], row).map_err(refusal)?,
        };
        let options = match texts.len() {
            3 => text(2, row).map(Some),
            _ => Some(None),
        };
        let (Some(config), Some(doc), Some(query), Some(options)) =
            (config, text(0, row), text(1, row), options)
        else {
            out.append_null();
            continue;
        };
        let query = Tsquery::parse(query).map_err(refusal)?;
        let mut headline =
            crate::tsheadline::Headline::new(config, &query, options).map_err(refusal)?;
        let value = match () {
            _ if jsonb => crate::jsonb::Jsonb::parse(doc)
                .and_then(|v| headline.jsonb(v))
                .map(|v| v.to_text()),
            _ if json => headline.json(doc),
            _ => headline.of(doc),
        };
        out.append_value(value.map_err(refusal)?);
    }
    let output: ArrayRef = Arc::new(out.finish());
    Ok(match scalar {
        true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
        false => ColumnarValue::Array(output),
    })
}

/// What the leaves are sent for `@@`'s functions: the operator, which a GIN index answers where
/// a call of ts_match_vq it would not.
pub fn leaf_operator_symbol(name: &str) -> Option<&'static str> {
    Function::ALL
        .iter()
        .any(|f| {
            f.name() == name
                && matches!(
                    f,
                    Function::MatchVq | Function::MatchQv | Function::MatchTt | Function::MatchTq
                )
        })
        .then_some("@@")
}

/// Postgres's `@@` of tsvector and tsquery, either way, and of text: text with text is to_tsvector
/// of one matched by plainto_tsquery of the other, text with a tsquery to_tsvector of it. An
/// unknown literal is read as Postgres resolves the operator: as the other's tsquery or tsvector,
/// as text where the other is text or a tsquery written on the right, or with another unknown.
/// jsonb's `@@` (json.rs) is planned before.
#[derive(Debug)]
struct Operators;

/// What an operand of `@@` is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Operand {
    Vector,
    Query,
    Text,
    Unknown,
    Other,
}

fn operand(e: &Expr, schema: &DFSchema) -> Operand {
    let field = match e {
        Expr::Literal(ScalarValue::Utf8(_), _)
        | Expr::Placeholder(Placeholder { field: None, .. }) => {
            return Operand::Unknown;
        }
        // A cast's field is its operand's, without the mark of its type (cast_output_field).
        Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => field.clone(),
        e => match e.unnamed_field(schema) {
            Ok(field) => field,
            Err(_) => return Operand::Other,
        },
    };
    match () {
        _ if crate::pgtypes::is_tsvector(&field) => Operand::Vector,
        _ if crate::pgtypes::is_tsquery(&field) => Operand::Query,
        _ if crate::resolution::is_string(e, schema) => Operand::Text,
        _ => Operand::Other,
    }
}

/// Whether `e` is a tsquery, whose `<->` is tsquery_phrase's (vector.rs leaves it).
pub fn is_tsquery(e: &Expr, schema: &DFSchema) -> bool {
    operand(e, schema) == Operand::Query
}

/// An unknown literal read as a tsvector or tsquery.
fn read_as(e: Expr, kind: Operand, as_: Operand) -> Expr {
    match (kind, as_) {
        (Operand::Unknown, Operand::Vector) => Expr::Cast(Cast {
            expr: Box::new(e),
            field: Arc::new(PgType::Tsvector.field("", true)),
        }),
        (Operand::Unknown, Operand::Query) => Expr::Cast(Cast {
            expr: Box::new(e),
            field: Arc::new(PgType::Tsquery.field("", true)),
        }),
        _ => e,
    }
}

impl ExprPlanner for Operators {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> DfResult<PlannerResult<RawBinaryExpr>> {
        use Operand::*;
        let (l, r) = (operand(&expr.left, schema), operand(&expr.right, schema));
        let name = |symbol: &str| {
            format!(
                "{} {symbol} {}",
                crate::json::repr(&expr.left),
                crate::json::repr(&expr.right)
            )
        };
        // tsvector || tsvector, tsquery || tsquery, &&, <->, @> and <@: an unknown literal is of
        // the other's type (the operators with text's take a tsvector or tsquery as anynonarray only).
        let (function, ty, symbol) = match (&expr.op, l, r) {
            (BinaryOperator::StringConcat, Vector, Vector | Unknown)
            | (BinaryOperator::StringConcat, Unknown, Vector) => (Function::Concat, Vector, "||"),
            (BinaryOperator::StringConcat, Query, Query | Unknown)
            | (BinaryOperator::StringConcat, Unknown, Query) => (Function::Or, Query, "||"),
            (BinaryOperator::PGOverlap, Query, Query | Unknown)
            | (BinaryOperator::PGOverlap, Unknown, Query) => (Function::And, Query, "&&"),
            (BinaryOperator::LtDashGt, Query, Query | Unknown)
            | (BinaryOperator::LtDashGt, Unknown, Query) => (Function::Phrase, Query, "<->"),
            (BinaryOperator::AtArrow, Query, Query | Unknown)
            | (BinaryOperator::AtArrow, Unknown, Query) => (Function::Contains, Query, "@>"),
            (BinaryOperator::ArrowAt, Query, Query | Unknown)
            | (BinaryOperator::ArrowAt, Unknown, Query) => (Function::Contained, Query, "<@"),
            // No other @> or <@ takes a tsquery.
            (BinaryOperator::AtArrow | BinaryOperator::ArrowAt, Query, _)
            | (BinaryOperator::AtArrow | BinaryOperator::ArrowAt, _, Query) => {
                let symbol = match expr.op {
                    BinaryOperator::AtArrow => "@>",
                    _ => "<@",
                };
                return Err(crate::resolution::no_such_operator_named(
                    &expr.left,
                    symbol,
                    &expr.right,
                    schema,
                ));
            }
            (BinaryOperator::AtAt, ..) => (Function::MatchVq, Other, "@@"),
            _ => return Ok(PlannerResult::Original(expr)),
        };
        if function != Function::MatchVq {
            let name = name(symbol);
            let args = vec![read_as(expr.left, l, ty), read_as(expr.right, r, ty)];
            return Ok(PlannerResult::Planned(
                function.udf().call(args).alias(name),
            ));
        }
        let (function, left, right) = match (l, r) {
            (Vector, Query | Unknown) => (Function::MatchVq, Vector, Query),
            (Query, Vector | Unknown) => (Function::MatchQv, Query, Vector),
            (Unknown, Vector) => (Function::MatchQv, Query, Vector),
            (Text | Unknown, Query) => (Function::MatchTq, Text, Query),
            (Text | Unknown, Text | Unknown) => (Function::MatchTt, Text, Text),
            (Other, Other) => return Ok(PlannerResult::Original(expr)),
            _ => {
                return Err(crate::resolution::no_such_operator(
                    &expr.left,
                    Operator::AtAt,
                    &expr.right,
                    schema,
                ));
            }
        };
        let name = name("@@");
        let args = vec![read_as(expr.left, l, left), read_as(expr.right, r, right)];
        Ok(PlannerResult::Planned(
            function.udf().call(args).alias(name),
        ))
    }
}
