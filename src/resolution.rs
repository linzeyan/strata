//! Postgres's refusal of a call no function or operator takes: 42883 `function f(integer,
//! unknown) does not exist` or `operator does not exist: integer + text`, its HINT, and the call's
//! position. DataFusion words these its own way, in Arrow's types, when it words them at all, and
//! gives no position. The types the client's arguments have are found by planning the statement
//! again with the call replaced by strata_argtypes, which takes any arguments, and reading them
//! from that plan once Postgres's semantics typed it (int4 literals, unknown literals): the
//! arguments plan in the call's own place, columns, subqueries and nested calls included.

use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{
    DFSchema, DataFusionError, Result as DfResult, ScalarValue, not_impl_err,
};
use datafusion::dataframe::DataFrame;
use datafusion::execution::SessionState;
use datafusion::logical_expr::expr::{InList, InSubquery, Placeholder};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Between, BinaryExpr, Cast, ColumnarValue, Expr,
    ExprSchemable, LogicalPlan, LogicalPlanBuilder, Operator, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, TryCast, Volatility,
};
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::sqlparser;
use datafusion::sql::sqlparser::ast::{
    Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments, Spanned, Statement,
    UnaryOperator, visit_expressions, visit_expressions_mut,
};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;
use tokio_postgres::types::{Kind, Type};

use crate::server::{Point, Refusal};

/// The functions that stand in for the call: a scalar one, and an aggregate one for an aggregate's
/// call (a scalar one would read ungrouped columns).
pub(crate) const ARGTYPES: &str = "strata_argtypes";
pub(crate) const ARGTYPES_AGG: &str = "strata_argtypes_agg";

/// DataFusion's functions Postgres has none of (`nvl`, `array_has`, `ends_with`, `median`…),
/// which a call names as Postgres finds no function of it: 42883 at the name. They stay registered:
/// leaves and workers plan by name, and strata's rewrites build some of them as expressions
/// (`= ANY` is array_has). datafusion-functions-json's, strata's own and pgvector's are not here.
const DATAFUSION_ONLY: &[&str] = &[
    "approx_distinct",
    "approx_median",
    "approx_percentile_cont",
    "approx_percentile_cont_with_weight",
    "array_any_value",
    "array_compact",
    "array_concat",
    "array_contains",
    "array_distance",
    "array_distinct",
    "array_element",
    "array_empty",
    "array_except",
    "array_extract",
    "array_has",
    "array_has_all",
    "array_has_any",
    "array_intersect",
    "array_max",
    "array_min",
    "array_normalize",
    "array_pop_back",
    "array_pop_front",
    "array_remove_all",
    "array_remove_n",
    "array_repeat",
    "array_replace_all",
    "array_replace_n",
    "array_resize",
    "array_reverse",
    "array_slice",
    "array_sort",
    "array_union",
    "arrays_overlap",
    "arrays_zip",
    "arrow_cast",
    "arrow_field",
    "arrow_metadata",
    "arrow_try_cast",
    "arrow_typeof",
    "cast_to_type",
    "contains",
    "covar",
    "datepart",
    "datetrunc",
    "digest",
    "element_at",
    "empty",
    "ends_with",
    "find_in_set",
    "flatten",
    "from_unixtime",
    "ifnull",
    "instr",
    "isnan",
    "iszero",
    "levenshtein",
    "list_any_value",
    "list_cat",
    "list_compact",
    "list_concat",
    "list_contains",
    "list_distance",
    "list_distinct",
    "list_element",
    "list_empty",
    "list_except",
    "list_extract",
    "list_has",
    "list_has_all",
    "list_has_any",
    "list_intersect",
    "list_max",
    "list_normalize",
    "list_pop_back",
    "list_pop_front",
    "list_remove_all",
    "list_remove_n",
    "list_repeat",
    "list_replace_all",
    "list_replace_n",
    "list_resize",
    "list_reverse",
    "list_slice",
    "list_sort",
    "list_union",
    "list_zip",
    "log2",
    "make_list",
    "map",
    "map_entries",
    "map_extract",
    "map_keys",
    "map_values",
    "mean",
    "median",
    "nanvl",
    "nvl",
    "nvl2",
    "quantile_cont",
    "rand",
    "range",
    "signum",
    "string_to_list",
    "struct",
    "substr_index",
    "substring_index",
    "to_local_time",
    "to_time",
    "to_timestamp_micros",
    "to_timestamp_millis",
    "to_timestamp_nanos",
    "to_timestamp_seconds",
    "to_unixtime",
    "today",
    "try_cast_to_type",
    "union_extract",
    "union_tag",
    "var",
    "var_population",
    "var_sample",
    "with_metadata",
];

const FUNCTION_HINT: &str = "No function matches the given name and argument types. You might need to add explicit type \
     casts.";
const OPERATOR_HINT: &str = "No operator matches the given name and argument types. You might need to add explicit type \
     casts.";
const UNARY_HINT: &str = "No operator matches the given name and argument type. You might need to add an explicit type \
     cast.";
const NOT_UNIQUE_HINT: &str =
    "Could not choose a best candidate function. You might need to add explicit type casts.";
const NOT_UNIQUE_OPERATOR_HINT: &str =
    "Could not choose a best candidate operator. You might need to add explicit type casts.";

/// The call an error is about.
#[derive(Debug, Clone, PartialEq)]
enum Call {
    /// A function, by the name DataFusion reports (unqualified).
    Function(String),
    /// A binary operator, as sqlparser writes it (`+`, `<>`, `||`), or LIKE.
    Binary(String),
    /// Unary minus.
    Minus,
    /// `~`, whose refusals are strata's (macaddr.rs).
    BitwiseNot,
    /// NOT of what is not a boolean, which DataFusion plans as `IS DISTINCT FROM true`.
    Not,
}

/// The call `m`, a DataFusion message, says no function or operator takes.
fn call_of(m: &str) -> Option<Call> {
    let after = |start: &str, end: char| -> Option<String> {
        let (_, rest) = m.split_once(start)?;
        let name = rest.split(end).next()?.trim();
        (!name.is_empty()).then(|| name.to_owned())
    };
    if m.contains("comparison operation ") && m.contains(" IS DISTINCT FROM Boolean") {
        return Some(Call::Not);
    }
    for operation in [
        "Cannot coerce arithmetic expression ",
        "Cannot infer common argument type for comparison operation ",
        "Cannot get result type for temporal operation ",
        "Cannot infer common type for bitwise operation ",
        "Cannot infer common string type for string concat operation ",
    ] {
        if let Some((_, types)) = m.split_once(operation) {
            return operator(types).map(Call::Binary);
        }
    }
    if m.contains(" in LIKE expression") {
        return Some(Call::Binary("LIKE".to_owned()));
    }
    if m.contains("operator does not exist: ~ ") || m.contains("operator is not unique: ~ ") {
        return Some(Call::BitwiseNot);
    }
    // Or of a parameter no context typed, which the planner refuses (vendor's unary_op.rs).
    if m.contains("Negation only supports ") || m.contains("operator is not unique: - unknown") {
        return Some(Call::Minus);
    }
    after("Invalid function '", '\'')
        .or_else(|| {
            after(
                "No function matches the given name and argument types '",
                '(',
            )
        })
        .or_else(|| after("Function '", '\''))
        .or_else(|| after("call to '", '\''))
        .or_else(|| after("argument type to '", '\''))
        .or_else(|| {
            // Postgres's words, from a function of strata's: `function f(…) does not exist`,
            // `function f(…) is not unique`, `function f takes two arguments`.
            let (_, rest) = m.split_once("function ")?;
            [" does not exist", " is not unique", " takes "]
                .iter()
                .any(|words| rest.contains(words))
                .then_some(())?;
            let name: String = rest
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_' || *c == '.')
                .collect();
            (!name.is_empty()).then_some(name)
        })
        .map(|name| Call::Function(name.rsplit('.').next().unwrap_or(&name).to_lowercase()))
}

/// The operator between the two types of `types` (`Int64 + Utf8View to valid types`), as
/// sqlparser writes it. Arrow's type names hold no operator between spaces.
fn operator(types: &str) -> Option<String> {
    const OPERATORS: [&str; 16] = [
        " + ", " - ", " * ", " / ", " % ", " || ", " = ", " != ", " <= ", " >= ", " < ", " > ",
        " & ", " | ", " << ", " >> ",
    ];
    let (_, op) = OPERATORS
        .iter()
        .filter_map(|op| types.find(op).map(|at| (at, op.trim())))
        .min()?;
    Some(if op == "!=" { "<>" } else { op }.to_owned())
}

/// Whether `e` is a call of `call`.
fn is_call(call: &Call, e: &SqlExpr) -> bool {
    match (call, e) {
        (Call::Function(name), SqlExpr::Function(f)) => (f.name.0.last())
            .and_then(|part| part.as_ident())
            .is_some_and(|ident| ident.value.to_lowercase() == *name),
        (Call::Function(name), SqlExpr::Extract { .. }) => {
            matches!(name.as_str(), "extract" | "strata_extract")
        }
        (Call::Function(name), SqlExpr::Substring { .. }) => {
            matches!(name.as_str(), "substr" | "substring")
        }
        (Call::Binary(op), SqlExpr::BinaryOp { op: written, .. }) => written.to_string() == *op,
        (Call::Binary(op), SqlExpr::Like { .. } | SqlExpr::ILike { .. }) => op == "LIKE",
        // `x SIMILAR TO p`, Postgres's `x ~ similar_to_escape(p)` (pgregex.rs).
        (Call::Binary(op), SqlExpr::SimilarTo { negated, .. }) => {
            op == if *negated { "!~" } else { "~" }
        }
        (
            Call::Minus,
            SqlExpr::UnaryOp {
                op: UnaryOperator::Minus,
                ..
            },
        ) => true,
        (
            Call::Not,
            SqlExpr::UnaryOp {
                op: UnaryOperator::Not,
                ..
            },
        ) => true,
        (
            Call::BitwiseNot,
            SqlExpr::UnaryOp {
                op: UnaryOperator::BitwiseNot,
                ..
            },
        ) => true,
        _ => false,
    }
}

/// The first call of `call` in `statement`.
fn find(statement: &Statement, call: &Call) -> Option<SqlExpr> {
    let mut found = None;
    let _ = visit_expressions(statement, |e| {
        if is_call(call, e) {
            found = Some(e.clone());
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    });
    found
}

/// The name Postgres reports `e`'s function by: as written, unquoted parts folded to lowercase.
fn written_name(e: &SqlExpr) -> String {
    match e {
        SqlExpr::Function(f) => (f.name.0.iter())
            .filter_map(|part| part.as_ident())
            .map(|ident| match ident.quote_style {
                Some(_) => ident.value.clone(),
                None => ident.value.to_lowercase(),
            })
            .collect::<Vec<_>>()
            .join("."),
        SqlExpr::Substring {
            shorthand: true, ..
        } => "substr".to_owned(),
        SqlExpr::Substring { special: true, .. } => "substring".to_owned(),
        // Postgres's grammar turns SUBSTRING(… FROM …) into its catalog's function.
        SqlExpr::Substring { .. } => "pg_catalog.substring".to_owned(),
        _ => "pg_catalog.extract".to_owned(),
    }
}

/// `types`, those of `e`'s arguments, each named argument's after its name, as Postgres's
/// funcname_signature_string writes them: `int4(x => unknown)`.
fn named_types(e: &SqlExpr, types: &[String]) -> Vec<String> {
    let SqlExpr::Function(f) = e else {
        return types.to_vec();
    };
    let FunctionArguments::List(list) = &f.args else {
        return types.to_vec();
    };
    (types.iter().enumerate())
        .map(|(i, ty)| {
            let name = match list.args.get(i) {
                Some(FunctionArg::Named { name, .. }) => name,
                Some(FunctionArg::ExprNamed {
                    name: SqlExpr::Identifier(name),
                    ..
                }) => name,
                _ => return ty.clone(),
            };
            let name = match name.quote_style {
                Some(_) => name.value.clone(),
                None => name.value.to_lowercase(),
            };
            format!("{name} => {ty}")
        })
        .collect()
}

/// The schema `e`'s function is qualified by, unless one strata has.
fn missing_schema(e: &SqlExpr) -> Option<String> {
    let SqlExpr::Function(f) = e else {
        return None;
    };
    let parts: Vec<_> = f.name.0.iter().filter_map(|p| p.as_ident()).collect();
    let [.., schema, _] = parts.as_slice() else {
        return None;
    };
    let schema = match schema.quote_style {
        Some(_) => schema.value.clone(),
        None => schema.value.to_lowercase(),
    };
    (!matches!(
        schema.as_str(),
        "pg_catalog" | "public" | "information_schema"
    ))
    .then_some(schema)
}

/// Where Postgres points for `e`: its function's name, its operator. sqlparser's spans start an
/// EXTRACT at its operand, and keep no operator's place: the word is looked for around them.
fn location(e: &SqlExpr) -> Option<((u64, u64), Point)> {
    let after = |operand: &SqlExpr, word: &str| (operand.span().end, Point::After(word.to_owned()));
    let (place, point) = match e {
        SqlExpr::BinaryOp { left, op, .. } => after(left, &op.to_string()),
        SqlExpr::Like { expr, negated, .. } => after(expr, if *negated { "NOT" } else { "LIKE" }),
        SqlExpr::ILike { expr, negated, .. } => after(expr, if *negated { "NOT" } else { "ILIKE" }),
        SqlExpr::SimilarTo { expr, negated, .. } => {
            after(expr, if *negated { "NOT" } else { "SIMILAR" })
        }
        SqlExpr::Extract { expr, .. } => (expr.span().start, Point::Before("extract".to_owned())),
        SqlExpr::Substring { expr, .. } => (expr.span().start, Point::Before("substr".to_owned())),
        SqlExpr::UnaryOp {
            op:
                op @ (UnaryOperator::Minus
                | UnaryOperator::BitwiseNot
                | UnaryOperator::PGPrefixFactorial),
            expr,
        } => (expr.span().start, Point::Before(op.to_string())),
        // Postgres points at NOT's operand.
        SqlExpr::UnaryOp { expr, .. } => (expr.span().start, Point::At),
        // A call the statement's rewriting rebuilt has no span: its name, first in the text.
        SqlExpr::Function(f) if e.span().start.line == 0 => {
            let name = f.name.0.last()?.as_ident()?.value.clone();
            (
                sqlparser::tokenizer::Location::new(1, 1),
                Point::After(name),
            )
        }
        e => (e.span().start, Point::At),
    };
    (place.line > 0).then_some(((place.line, place.column), point))
}

/// strata_argtypes(…) of `e`'s arguments, in its place.
fn stand_in(e: &SqlExpr, aggregate: bool) -> Option<SqlExpr> {
    let argument = |a: &FunctionArg| match a {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(x))
        | FunctionArg::Named {
            arg: FunctionArgExpr::Expr(x),
            ..
        }
        | FunctionArg::ExprNamed {
            arg: FunctionArgExpr::Expr(x),
            ..
        } => Some(x.to_string()),
        _ => None,
    };
    let args: Vec<String> = match e {
        SqlExpr::Function(f) => match &f.args {
            FunctionArguments::None => Vec::new(),
            FunctionArguments::List(list) => {
                list.args.iter().map(argument).collect::<Option<_>>()?
            }
            FunctionArguments::Subquery(_) => return None,
        },
        SqlExpr::Extract { field, expr, .. } => vec![format!("'{field}'"), expr.to_string()],
        SqlExpr::BinaryOp { left, right, .. } => vec![left.to_string(), right.to_string()],
        // Of an ESCAPE but the backslash, the pattern is like_escape's, as the planner makes it
        // (vendor's sql_like_to_expr): `1 LIKE '1' ESCAPE '!' || ''` is integer ~~ text.
        SqlExpr::Like {
            expr,
            pattern,
            escape_char,
            ..
        }
        | SqlExpr::ILike {
            expr,
            pattern,
            escape_char,
            ..
        } => match escape_char.as_deref() {
            Some(escape) if escape.to_string() != "'\\'" => vec![
                expr.to_string(),
                format!("pg_catalog.like_escape({pattern}, {escape})"),
            ],
            _ => vec![expr.to_string(), pattern.to_string()],
        },
        SqlExpr::UnaryOp { expr, .. } => vec![expr.to_string()],
        SqlExpr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => std::iter::once(expr)
            .chain(substring_from)
            .chain(substring_for)
            .map(|x| x.to_string())
            .collect(),
        _ => return None,
    };
    let name = if aggregate { ARGTYPES_AGG } else { ARGTYPES };
    Parser::new(&PostgreSqlDialect {})
        .try_with_sql(&format!("{name}({})", args.join(", ")))
        .ok()?
        .parse_expr()
        .ok()
}

/// Postgres's name for the type of `e`, an argument over `schema`: `unknown` for a string literal
/// or NULL, as Postgres has them before resolution.
fn type_name(e: &Expr, schema: &DFSchema) -> Option<String> {
    if let Expr::Literal(value, _) = e
        && (value.is_null()
            || matches!(
                value,
                ScalarValue::Utf8(_) | ScalarValue::Utf8View(_) | ScalarValue::LargeUtf8(_)
            ))
    {
        return Some("unknown".to_owned());
    }
    // A cast's own field: to_field gives the type without strata's marks (json).
    if let Expr::Cast(cast) = e
        && let Some(ty) = crate::server::pg_type(&cast.field)
    {
        return Some(message_name(&cast.field, &ty));
    }
    let field = e.unnamed_field(schema).ok()?;
    let ty = match crate::server::pg_type(&field) {
        Some(ty) => ty,
        None => arrow_pg::datatypes::field_into_pg_type(&field).ok()?,
    };
    Some(message_name(&field, &ty))
}

/// The name Postgres gives the type of a value of `field` in its messages, `ty` as strata holds
/// it: an oid alias type's value (`::regclass`, pg_typeof's), which strata holds as an oid, is of
/// that type.
fn message_name(field: &Field, ty: &Type) -> String {
    use datafusion_pg_catalog::pg_catalog::oid_field::REG_TYPE_KEY;
    let item = match field.data_type() {
        DataType::List(item) => item.as_ref(),
        _ => field,
    };
    match (item.data_type(), item.metadata().get(REG_TYPE_KEY)) {
        (DataType::Int32, Some(kind)) if std::ptr::eq(item, field) => kind.clone(),
        (DataType::Int32, Some(kind)) => format!("{kind}[]"),
        _ => crate::pgcatalog::type_display(ty),
    }
}

/// The types of strata_argtypes's arguments in `plan`.
fn argument_types(plan: &LogicalPlan) -> Option<Vec<String>> {
    let mut found = None;
    let _ = plan.apply_with_subqueries(|node| {
        let inputs = node.inputs();
        let schema = match inputs.is_empty() {
            true => node.schema().as_ref().clone(),
            false => merge_schema(&inputs),
        };
        for e in node.expressions() {
            let _ = e.apply(|x| {
                let args = match x {
                    Expr::ScalarFunction(f) if f.name() == ARGTYPES => &f.args,
                    Expr::AggregateFunction(f) if f.func.name() == ARGTYPES_AGG => &f.params.args,
                    _ => return Ok(TreeNodeRecursion::Continue),
                };
                found = args.iter().map(|a| type_name(a, &schema)).collect();
                Ok(TreeNodeRecursion::Stop)
            });
            if found.is_some() {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

/// The types of the arguments of the `nth` call of `call` in `statement`, `found`, planned with
/// strata_argtypes (an aggregate's stand-in with `aggregate`) in its place.
async fn probe(
    session: &SessionState,
    statement: &Statement,
    call: &Call,
    found: &SqlExpr,
    nth: usize,
    aggregate: bool,
) -> Option<Vec<String>> {
    let replacement = stand_in(found, aggregate)?;
    let mut probe = statement.clone();
    let mut seen = 0;
    let _ = visit_expressions_mut(&mut probe, |x| {
        if is_call(call, x) {
            if seen == nth {
                *x = replacement.clone();
                return ControlFlow::Break(());
            }
            seen += 1;
        }
        ControlFlow::Continue(())
    });
    session
        .statement_to_plan(DfStatement::Statement(Box::new(probe)))
        .await
        .ok()
        .and_then(|plan| crate::server::postgres_semantics(plan).ok())
        .as_ref()
        .and_then(argument_types)
}

/// Every expression of `statement` that `wanted`, in the order the visitor meets them (the
/// order probe counts calls in).
fn every(statement: &Statement, wanted: impl Fn(&SqlExpr) -> bool) -> Vec<SqlExpr> {
    let mut found = Vec::new();
    let _ = visit_expressions(statement, |e| {
        if wanted(e) {
            found.push(e.clone());
        }
        ControlFlow::<()>::Continue(())
    });
    found
}

/// The call of `call` among `candidates` whose arguments are of the types `fits` takes, found by
/// planning each with strata_argtypes; the first one if none is, or only one is a candidate.
async fn pick(
    session: &SessionState,
    statement: &Statement,
    call: &Call,
    candidates: Vec<SqlExpr>,
    fits: impl Fn(&[String]) -> bool,
) -> Option<SqlExpr> {
    if candidates.len() > 1 {
        for (nth, candidate) in candidates.iter().enumerate() {
            let types = probe(session, statement, call, candidate, nth, false).await;
            if types.is_some_and(|types| fits(&types)) {
                return Some(candidate.clone());
            }
        }
    }
    candidates.into_iter().next()
}

/// The start of `e` in the statement.
fn start(e: &SqlExpr) -> Option<(Location, Point)> {
    let at = e.span().start;
    (at.line > 0).then_some(((at.line, at.column), Point::At))
}

type Location = (u64, u64);

/// Where Postgres points for `site` in `statement`.
async fn locate(
    site: &Site,
    session: &SessionState,
    statement: &Statement,
) -> Option<(Location, Point)> {
    let first = |wanted: &dyn Fn(&SqlExpr) -> bool| every(statement, wanted).into_iter().next();
    let function_named = |e: &SqlExpr, name: &str| {
        matches!(e, SqlExpr::Function(f)
            if f.name.0.last().and_then(|p| p.as_ident())
                .is_some_and(|i| i.value.eq_ignore_ascii_case(name)))
    };
    match site {
        Site::Binary { op, types } => {
            let call = Call::Binary(op.clone());
            let candidates = every(statement, |e| is_call(&call, e));
            let found = pick(session, statement, &call, candidates, |t| t == types).await?;
            location(&found)
        }
        Site::WhenValue(k) => {
            let found = first(&|e| {
                matches!(e, SqlExpr::Case { operand, conditions, .. }
                    if operand.is_some() && conditions.len() > *k)
            })?;
            let SqlExpr::Case { conditions, .. } = found else {
                return None;
            };
            let (place, _) = start(&conditions[*k].condition)?;
            Some((place, Point::Before("when".to_owned())))
        }
        Site::In { negated } => {
            let found =
                first(&|e| matches!(e, SqlExpr::InList { negated: n, .. } if n == negated))?;
            let SqlExpr::InList { expr, .. } = found else {
                return None;
            };
            let word = if *negated { "not" } else { "in" };
            let end = expr.span().end;
            (end.line > 0).then(|| ((end.line, end.column), Point::After(word.to_owned())))
        }
        Site::InSubquery { negated } => {
            let found =
                first(&|e| matches!(e, SqlExpr::InSubquery { negated: n, .. } if n == negated))?;
            let SqlExpr::InSubquery { expr, .. } = found else {
                return None;
            };
            let word = if *negated { "not" } else { "in" };
            let end = expr.span().end;
            (end.line > 0).then(|| ((end.line, end.column), Point::After(word.to_owned())))
        }
        Site::Between { negated } => {
            let found =
                first(&|e| matches!(e, SqlExpr::Between { negated: n, .. } if n == negated))?;
            let SqlExpr::Between { expr, .. } = found else {
                return None;
            };
            let word = if *negated { "not" } else { "between" };
            let end = expr.span().end;
            (end.line > 0).then(|| ((end.line, end.column), Point::After(word.to_owned())))
        }
        Site::Nullif => start(&first(&|e| function_named(e, "nullif"))?),
        Site::Prefix(op) => location(&first(
            &|e| matches!(e, SqlExpr::UnaryOp { op: o, .. } if o == op),
        )?),
        Site::At(place) => Some((*place, Point::At)),
        Site::After(place, word) => Some((*place, Point::After(word.clone()))),
        Site::Before(place, word) => Some((*place, Point::Before(word.clone()))),
        Site::Word(place, point) => Some((*place, point.clone())),
    }
}

/// `e`, the error planning `statement` in `session` failed with, as Postgres reports it where it
/// is about a call no function or operator takes; `e` itself otherwise.
pub(crate) async fn explained(
    e: anyhow::Error,
    session: &SessionState,
    statement: &Statement,
) -> anyhow::Error {
    // Its functions in FROM as series::Relations planned them: calls in a select list.
    let statement = &crate::series::rows_of_functions(statement);
    let unresolved = (e.chain())
        .find_map(|c| c.downcast_ref::<Unresolved>())
        .map(|u| (u.refusal.copy(), u.site.clone()));
    if let Some((refusal, site)) = unresolved {
        return match locate(&site, session, statement).await {
            Some((place, point)) => refusal.at(place, point).into(),
            None => refusal.into(),
        };
    }
    let Some(call) = e.chain().find_map(|c| call_of(&c.to_string())) else {
        return e;
    };
    // DataFusion's names for what the statement wrote as an operator: `||` of arrays.
    let operators: &[&str] = match &call {
        Call::Function(name) if name.starts_with("array_") => &["||"],
        _ => &[],
    };
    let Some((call, found)) = std::iter::once(call.clone())
        .chain(operators.iter().map(|op| Call::Binary((*op).to_owned())))
        .find_map(|call| Some((call.clone(), find(statement, &call)?)))
    else {
        return e;
    };
    let at = location(&found);
    let located = |refusal: Refusal| -> anyhow::Error {
        match at.clone() {
            Some((place, point)) => refusal.at(place, point).into(),
            None => refusal.into(),
        }
    };
    // String literals are of no type to Postgres: no operator of two, or of one negated, is the
    // one. Known from the statement, without planning it again, which another such call in it
    // would fail.
    // So are parameters no context typed (`-$1`).
    let unknown = |e: &SqlExpr| {
        matches!(e, SqlExpr::Value(v) if matches!(
            v.value,
            sqlparser::ast::Value::SingleQuotedString(_) | sqlparser::ast::Value::Placeholder(_)
        ))
    };
    match &found {
        SqlExpr::BinaryOp { left, op, right }
            if unknown(left)
                && unknown(right)
                && matches!(
                    op.to_string().as_str(),
                    "+" | "-" | "*" | "/" | "%" | "&" | "|" | "#" | "<<" | ">>"
                ) =>
        {
            return located(
                Refusal::new(
                    "42725",
                    format!("operator is not unique: unknown {op} unknown"),
                )
                .hint(NOT_UNIQUE_OPERATOR_HINT),
            );
        }
        SqlExpr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } if unknown(expr) => {
            return located(
                Refusal::new("42725", "operator is not unique: - unknown")
                    .hint(NOT_UNIQUE_OPERATOR_HINT),
            );
        }
        _ => {}
    }
    if let Some(schema) = missing_schema(&found) {
        return located(Refusal::new(
            "3F000",
            format!("schema \"{schema}\" does not exist"),
        ));
    }
    // Already in Postgres's words: a refusal of strata's, or one DataFusion kept as text only.
    if let Some(refusal) = e.chain().find_map(|c| c.downcast_ref::<Refusal>())
        && matches!(refusal.code, "42883" | "42725")
    {
        return located(refusal.copy());
    }
    if let Some(words) = e
        .chain()
        .find_map(|c| crate::server::coercion_words(&c.to_string()))
        .filter(|words| words.ends_with(" is not unique"))
    {
        return located(Refusal::new("42725", words).hint(NOT_UNIQUE_HINT));
    }
    // An aggregate's arguments are typed by an aggregate, which may read ungrouped columns; a
    // call with ungrouped arguments where an aggregate cannot be (GROUP BY g, f(k)) too, as
    // Postgres resolves functions before it checks grouping.
    let aggregate = matches!(&call, Call::Function(name)
        if session.aggregate_functions().contains_key(name));
    let mut types = None;
    for aggregate in [aggregate, !aggregate] {
        if stand_in(&found, aggregate).is_none() {
            return e;
        }
        types = probe(session, statement, &call, &found, 0, aggregate).await;
        if types.is_some() {
            break;
        }
    }
    let Some(types) = types else {
        return e;
    };
    let refusal = match (&call, types.as_slice()) {
        (Call::Function(_), types) => Refusal::new(
            "42883",
            format!(
                "function {}({}) does not exist",
                written_name(&found),
                named_types(&found, types).join(", ")
            ),
        )
        .hint(FUNCTION_HINT),
        (Call::Binary(_), [left, right]) => {
            let op = match &found {
                SqlExpr::Like { negated: false, .. } => "~~".to_owned(),
                SqlExpr::Like { negated: true, .. } => "!~~".to_owned(),
                SqlExpr::ILike { negated: false, .. } => "~~*".to_owned(),
                SqlExpr::ILike { negated: true, .. } => "!~~*".to_owned(),
                SqlExpr::BinaryOp { op, .. } => op.to_string(),
                _ => return e,
            };
            Refusal::new(
                "42883",
                format!("operator does not exist: {left} {op} {right}"),
            )
            .hint(OPERATOR_HINT)
        }
        (Call::Not, [operand]) => Refusal::new(
            "42804",
            format!("argument of NOT must be type boolean, not type {operand}"),
        ),
        (Call::Minus, [operand]) => {
            Refusal::new("42883", format!("operator does not exist: - {operand}")).hint(UNARY_HINT)
        }
        _ => return e,
    };
    located(refusal)
}

// ---------------------------------------------------------------------------------------------
// Operators, conditions and common types, as Postgres resolves them

/// A refusal of Postgres's resolution of a plan's expression, and what in the statement it is
/// about: explained finds that place in the statement as written, which the plan no longer has.
#[derive(Debug)]
pub(crate) struct Unresolved {
    refusal: Refusal,
    site: Site,
}

impl std::fmt::Display for Unresolved {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.refusal.fmt(f)
    }
}

impl std::error::Error for Unresolved {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.refusal)
    }
}

/// Where in the statement Postgres points for an Unresolved.
#[derive(Debug, Clone, PartialEq)]
enum Site {
    /// A binary operator as sqlparser writes it, and its operands' types: the call of it with
    /// those types, should the statement have more than one.
    Binary { op: String, types: Vec<String> },
    /// A simple CASE's k-th WHEN value, compared with its operand.
    WhenValue(usize),
    /// x [NOT] IN (…): Postgres points at IN (NOT).
    In { negated: bool },
    /// x [NOT] IN (subquery): at IN (NOT).
    InSubquery { negated: bool },
    /// x [NOT] BETWEEN …: at BETWEEN (NOT).
    Between { negated: bool },
    /// NULLIF's comparison: at NULLIF.
    Nullif,
    /// The first call of a prefix operator: at the operator.
    Prefix(UnaryOperator),
    /// A place the planner gives: a condition's (strata_condition), or an item's of a common
    /// type (strata_common_type).
    At(Location),
    /// The word after a place the planner gives: a comparison's operator after its left operand
    /// (strata_comparison).
    After(Location, String),
    /// The word before a place the planner gives: the keyword of a call SQL writes as syntax,
    /// before its first operand (`position(1 in s)`, strata_function).
    Before(Location, String),
    /// A word around a place the planner gives, as `point` finds it: a cast's (strata_cast).
    Word(Location, Point),
}

fn unresolved(refusal: Refusal, site: Site) -> DataFusionError {
    DataFusionError::External(Box::new(Unresolved { refusal, site }))
}

/// What an argument is to Postgres's resolution.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Arg {
    /// A string literal, of no type until resolution gives it one.
    Unknown,
    Typed(Type),
    /// NULL, a parameter, or what has no type here: left to DataFusion.
    Untyped,
}

fn arg(e: &Expr, schema: &DFSchema) -> Arg {
    match e {
        Expr::Literal(value, _) if value.is_null() => return Arg::Untyped,
        // A literal with metadata is typed by it (numeric's text past 28 digits).
        Expr::Literal(
            ScalarValue::Utf8(_) | ScalarValue::Utf8View(_) | ScalarValue::LargeUtf8(_),
            metadata,
        ) if metadata.as_ref().is_none_or(|m| m.is_empty()) => return Arg::Unknown,
        Expr::Placeholder(_) => return Arg::Untyped,
        // A cast's type, marks included: DataFusion's Cast::to_field keeps its operand's metadata,
        // which would make `'1'::json` a text.
        Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. })
            if *field.data_type() != DataType::Null =>
        {
            return crate::server::pg_type(field)
                .or_else(|| arrow_pg::datatypes::field_into_pg_type(field).ok())
                .map_or(Arg::Untyped, Arg::Typed);
        }
        // An integer literal is an int4 where it fits (types::pg_int_literals runs later).
        Expr::Literal(ScalarValue::Int64(Some(n)), _) if i32::try_from(*n).is_ok() => {
            return Arg::Typed(Type::INT4);
        }
        _ => {}
    }
    let Ok(field) = e.unnamed_field(schema) else {
        return Arg::Untyped;
    };
    if *field.data_type() == DataType::Null {
        return Arg::Untyped;
    }
    crate::server::pg_type(&field)
        .or_else(|| arrow_pg::datatypes::field_into_pg_type(&field).ok())
        .map_or(Arg::Untyped, Arg::Typed)
}

/// Postgres's type categories, as far as resolution here tells them apart.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Category {
    Number,
    String,
    Bool,
    Datetime,
    Interval,
    /// uuid, bytea, json, jsonb: each only itself.
    User,
    /// point, lseg, line, box, path, polygon and circle, of Postgres's geometric category: each
    /// only itself, and to and from the strings by I/O.
    Geometric,
    /// `"char"`, of Postgres's internal category: cast to text implicitly, from the strings on
    /// assignment, to and from integer explicitly, and to nothing else.
    Char,
    /// A user's enum (udt.rs): compared with itself only, cast explicitly from and to the strings
    /// by I/O, assigned to a string; nothing else (measured on Postgres 17).
    Enum,
    /// Arrays, vectors and the rest: left to DataFusion and strata's own rules.
    Other,
}

fn category(ty: &Type) -> Category {
    match *ty {
        _ if matches!(ty.kind(), Kind::Enum(_)) => Category::Enum,
        // The ranges, of Postgres's range category: each only itself.
        _ if crate::range::Sub::of_wire(ty).is_some() => Category::User,
        Type::INT2
        | Type::INT4
        | Type::INT8
        | Type::NUMERIC
        | Type::FLOAT4
        | Type::FLOAT8
        | Type::OID => Category::Number,
        Type::CHAR => Category::Char,
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME => Category::String,
        Type::BOOL => Category::Bool,
        Type::DATE | Type::TIME | Type::TIMETZ | Type::TIMESTAMP | Type::TIMESTAMPTZ => {
            Category::Datetime
        }
        Type::INTERVAL => Category::Interval,
        Type::UUID
        | Type::MACADDR
        | Type::MACADDR8
        | Type::INET
        | Type::CIDR
        | Type::BIT
        | Type::VARBIT
        | Type::BYTEA
        | Type::JSON
        | Type::JSONB
        | Type::JSONPATH
        | Type::XML
        | Type::TS_VECTOR
        | Type::TSQUERY
        | Type::MONEY => Category::User,
        Type::POINT
        | Type::LSEG
        | Type::LINE
        | Type::BOX
        | Type::PATH
        | Type::POLYGON
        | Type::CIRCLE => Category::Geometric,
        _ => Category::Other,
    }
}

/// The types an unknown literal next to one is read as here, by the input functions of
/// values_from_text; the others DataFusion's coercion and strata's rules read.
fn reads_unknown(ty: &Type) -> bool {
    matches!(
        *ty,
        Type::INT2 | Type::INT4 | Type::INT8 | Type::FLOAT4 | Type::FLOAT8 | Type::BOOL
    )
}

/// Whether `ty` is one of the integers, which Postgres casts to oid implicitly.
fn integer(ty: &Type) -> bool {
    matches!(*ty, Type::INT2 | Type::INT4 | Type::INT8)
}

/// Whether Postgres has an operator or a common type of `l` and `r`, one of them oid, a number
/// of no operator but its comparisons: only with oid and the integers, which it casts to oid.
fn oid_pair(l: &Type, r: &Type) -> Option<bool> {
    let oid = |t: &Type| *t == Type::OID;
    (oid(l) || oid(r)).then(|| (oid(l) || integer(l)) && (oid(r) || integer(r)))
}

/// Whether Postgres has a comparison of `l` with `r`, directly or by an implicit cast.
fn comparable(l: &Type, r: &Type) -> bool {
    use Category::*;
    let stamp = |t: &Type| matches!(*t, Type::DATE | Type::TIMESTAMP | Type::TIMESTAMPTZ);
    let clock = |t: &Type| matches!(*t, Type::TIME | Type::TIMETZ | Type::INTERVAL);
    match (category(l), category(r)) {
        _ if l == r => true,
        // record_eq and record_cmp take any two records (composite::compared checks columns).
        _ if [l, r]
            .iter()
            .all(|t| *t == &Type::RECORD || matches!(t.kind(), Kind::Composite(_))) =>
        {
            true
        }
        // money's comparisons take money only, and nothing casts to it implicitly.
        _ if [l, r].contains(&&Type::MONEY) => false,
        // bit casts to bit varying implicitly, and varbit's comparisons take both.
        _ if bits(l) && bits(r) => true,
        // cidr casts to inet implicitly (binary-coercible), whose comparisons take both.
        _ if network(l) && network(r) => true,
        // Postgres compares arrays of one element type only (anyarray).
        _ if matches!((l.kind(), r.kind()), (Kind::Array(_), Kind::Array(_))) => false,
        (Enum, _) | (_, Enum) => false,
        (Other, _) | (_, Other) => true,
        (Number, Number) => oid_pair(l, r).unwrap_or(true),
        // "char" as the text it casts to implicitly.
        (String, String) | (Char, String) | (String, Char) => true,
        _ => (stamp(l) && stamp(r)) || (clock(l) && clock(r)),
    }
}

/// Whether `ty` is bit or bit varying, each of which casts to the other implicitly.
fn bits(ty: &Type) -> bool {
    matches!(*ty, Type::BIT | Type::VARBIT)
}

/// Whether `ty` is inet or cidr: a cidr casts to inet implicitly, an inet to cidr by assignment.
fn network(ty: &Type) -> bool {
    matches!(*ty, Type::INET | Type::CIDR)
}

/// Whether `l` and `r` are a macaddr and a macaddr8, each of which casts to the other implicitly:
/// Postgres finds macaddr's comparison and macaddr8's both, and refuses either.
fn macaddr_pair(l: &Type, r: &Type) -> bool {
    [l, r] == [&Type::MACADDR, &Type::MACADDR8] || [l, r] == [&Type::MACADDR8, &Type::MACADDR]
}

/// Whether Postgres has `l op r` of an arithmetic operator. The datetime ones datemath.rs has
/// planned already; what is left of them here has none.
fn arithmetic(op: Operator, l: &Type, r: &Type) -> bool {
    use Category::*;
    let float = |t: &Type| matches!(*t, Type::FLOAT4 | Type::FLOAT8);
    match (category(l), category(r)) {
        (Other, _) | (_, Other) => true,
        (Number, Number) if oid_pair(l, r).is_some() => false,
        (Number, Number) => !(op == Operator::Modulo && (float(l) || float(r))),
        (Datetime | Interval, Datetime | Interval) => true,
        _ => false,
    }
}

/// The rank of a number type in Postgres's implicit casts, each to those above it.
fn number_rank(ty: &Type) -> u8 {
    match *ty {
        Type::INT2 => 0,
        Type::INT4 => 1,
        Type::INT8 => 2,
        Type::NUMERIC => 3,
        Type::FLOAT4 => 4,
        _ => 5,
    }
}

fn name(ty: &Type) -> String {
    crate::pgcatalog::type_display(ty)
}

fn words(op: Operator) -> &'static str {
    match op {
        Operator::Eq | Operator::IsDistinctFrom | Operator::IsNotDistinctFrom => "=",
        Operator::NotEq => "<>",
        Operator::Lt => "<",
        Operator::LtEq => "<=",
        Operator::Gt => ">",
        Operator::GtEq => ">=",
        Operator::Plus => "+",
        Operator::Minus => "-",
        Operator::Multiply => "*",
        Operator::Divide => "/",
        Operator::Modulo => "%",
        Operator::BitwiseAnd => "&",
        Operator::BitwiseOr => "|",
        Operator::BitwiseXor => "#",
        Operator::BitwiseShiftLeft => "<<",
        Operator::BitwiseShiftRight => ">>",
        Operator::StringConcat => "||",
        Operator::And => "AND",
        Operator::Or => "OR",
        Operator::RegexMatch => "~",
        Operator::RegexIMatch => "~*",
        Operator::RegexNotMatch => "!~",
        Operator::RegexNotIMatch => "!~*",
        Operator::AtAt => "@@",
        _ => "",
    }
}

/// Whether Postgres's string operators take `e` (pgregex.rs's `~`): a string, a `"char"`, which
/// casts to text implicitly, or a literal or parameter of no type yet.
pub(crate) fn is_string(e: &Expr, schema: &DFSchema) -> bool {
    match declared_arg(e, schema) {
        Arg::Typed(ty) => matches!(category(&ty), Category::String | Category::Char),
        Arg::Unknown | Arg::Untyped => true,
    }
}

/// `arg`, where a parameter the client declared is of that type, as Postgres plans it
/// (`$1 ~ 'a'` of a bytea is `bytea ~ unknown`). Function calls see it as DataFusion coerces
/// their arguments; an operator a planner plans needs it here.
pub(crate) fn declared_arg(e: &Expr, schema: &DFSchema) -> Arg {
    match e {
        Expr::Placeholder(Placeholder {
            field: Some(field), ..
        }) => crate::server::pg_type(field)
            .or_else(|| arrow_pg::datatypes::field_into_pg_type(field).ok())
            .map_or(Arg::Untyped, Arg::Typed),
        _ => arg(e, schema),
    }
}

fn cast_to(e: &mut Expr, to: DataType) {
    *e = Expr::Cast(Cast::new(Box::new(e.clone()), to));
}

/// `e` cast to `ty`, money or timetz, its field marked so for pgtypes::Casts to read the text as
/// cash_in or timetz_in does, a time as time_timetz converts it.
fn typed_literal(e: &mut Expr, ty: crate::types::PgType) {
    let field = Arc::new(ty.field("", true));
    *e = Expr::Cast(Cast::new_from_field(Box::new(e.clone()), field));
}

/// `e` as a condition: an unknown literal read as a boolean (`WHERE 'true'`), any other type
/// than boolean refused as `argument of {what} must be type boolean`.
fn condition(
    e: &mut Expr,
    schema: &DFSchema,
    what: &str,
    site: impl FnOnce(String) -> Site,
) -> DfResult<bool> {
    match arg(e, schema) {
        Arg::Unknown => {
            cast_to(e, DataType::Boolean);
            Ok(true)
        }
        Arg::Typed(ty) if ty != Type::BOOL => Err(unresolved(
            Refusal::new(
                "42804",
                format!(
                    "argument of {what} must be type boolean, not type {}",
                    name(&ty)
                ),
            ),
            site(name(&ty)),
        )),
        _ => Ok(false),
    }
}

/// `operator does not exist: {left} {op} {right}`, for datemath.rs, which plans the datetime
/// operators as the statement is planned.
pub(crate) fn no_such_operator(
    left: &Expr,
    op: Operator,
    right: &Expr,
    schema: &DFSchema,
) -> DataFusionError {
    no_such_operator_named(left, words(op), right, schema)
}

/// no_such_operator of an operator DataFusion has none of (inet's `<<=`, `&&`).
pub(crate) fn no_such_operator_named(
    left: &Expr,
    op: &str,
    right: &Expr,
    schema: &DFSchema,
) -> DataFusionError {
    let typed = |e: &Expr| match declared_arg(e, schema) {
        Arg::Typed(ty) => name(&ty),
        _ => "unknown".to_owned(),
    };
    let (l, r) = (typed(left), typed(right));
    let site = Site::Binary {
        op: op.to_owned(),
        types: vec![l.clone(), r.clone()],
    };
    no_operator(&l, op, &r, site)
}

/// `~` of what is neither an integer nor a macaddr or macaddr8: of an unknown literal or
/// parameter, which could be any of them, not unique.
pub(crate) fn no_bitwise_not(field: &Field, value: Option<&ScalarValue>) -> DataFusionError {
    let refusal = match field_arg(field, value) {
        Arg::Typed(ty) => {
            Refusal::new("42883", format!("operator does not exist: ~ {}", name(&ty)))
                .hint(UNARY_HINT)
        }
        Arg::Unknown | Arg::Untyped => Refusal::new("42725", "operator is not unique: ~ unknown")
            .hint(NOT_UNIQUE_OPERATOR_HINT),
    };
    DataFusionError::External(Box::new(refusal))
}

/// `operator does not exist: {l} {op} {r}`, of the types as Postgres names them, at the operator
/// (geo_ops.rs, whose operators DataFusion has no Operator of).
pub(crate) fn no_binary_operator(l: &str, op: &str, r: &str) -> DataFusionError {
    let site = Site::Binary {
        op: op.to_owned(),
        types: vec![l.to_owned(), r.to_owned()],
    };
    no_operator(l, op, r, site)
}

/// Of a prefix operator (geo_ops.rs, `# path`) Postgres finds none of for its operand's type
/// `ty`, `code` 42883, or more than one, 42725: at the operator, the word before the operand's
/// place in `args` at `at`.
pub(crate) fn no_prefix_operator(
    code: &'static str,
    op: &str,
    ty: &str,
    args: &ReturnFieldArgs,
    at: usize,
) -> DataFusionError {
    let refusal = match code {
        "42883" => {
            Refusal::new(code, format!("operator does not exist: {op} {ty}")).hint(UNARY_HINT)
        }
        _ => Refusal::new(code, format!("operator is not unique: {op} {ty}"))
            .hint(NOT_UNIQUE_OPERATOR_HINT),
    };
    placed(
        refusal,
        place(args, at).map(|place| Site::Before(place, op.to_owned())),
    )
}

/// `!!` of what is not a tsquery (tsfns.rs), an unknown literal read as one.
pub(crate) fn no_tsquery_not(field: &Field, value: Option<&ScalarValue>) -> DataFusionError {
    let ty = match field_arg(field, value) {
        Arg::Typed(ty) => name(&ty),
        Arg::Unknown | Arg::Untyped => "unknown".to_owned(),
    };
    unresolved(
        Refusal::new("42883", format!("operator does not exist: !! {ty}")).hint(UNARY_HINT),
        Site::Prefix(UnaryOperator::PGPrefixFactorial),
    )
}

/// `operator is not unique: {l} {op} {r}`, of an unknown literal Postgres finds more than one
/// operator for (datemath.rs: `date + '1'`).
pub(crate) fn not_unique_operator(l: &str, op: &str, r: &str) -> DataFusionError {
    unresolved(
        Refusal::new("42725", format!("operator is not unique: {l} {op} {r}"))
            .hint(NOT_UNIQUE_OPERATOR_HINT),
        Site::Binary {
            op: op.to_owned(),
            types: vec![l.to_owned(), r.to_owned()],
        },
    )
}

/// Whether Postgres has json's or jsonb's operator `op`, as sqlparser writes it, of `left` and
/// `right`: `operator does not exist` at the operator where it has not, `operator is not unique`
/// of an unknown literal before the operators json and jsonb both have. `op`'s operators of other
/// types (an array's `@>`, text's `||`, a tsvector's `@@`) are left to their planning.
pub(crate) fn json_operator(
    op: &str,
    left: &Expr,
    right: &Expr,
    schema: &DFSchema,
) -> DfResult<()> {
    // Those json has as well as jsonb, and those no other type has.
    let both = matches!(op, "->" | "->>" | "#>" | "#>>");
    let only = both || matches!(op, "?" | "?|" | "?&" | "#-");
    if !only && !matches!(op, "-" | "@>" | "<@" | "@?" | "@@" | "||") {
        return Ok(());
    }
    let (l, r) = (arg(left, schema), arg(right, schema));
    let typed = |a: &Arg| match a {
        Arg::Typed(ty) => name(ty),
        _ => "unknown".to_owned(),
    };
    let refuse = || {
        let (l, r) = (typed(&l), typed(&r));
        let site = Site::Binary {
            op: op.to_owned(),
            types: vec![l.clone(), r.clone()],
        };
        Err(no_operator(&l, op, &r, site))
    };
    let json = match &l {
        Arg::Typed(ty) if matches!(*ty, Type::JSON | Type::JSONB) => ty.clone(),
        // Not a text: a jsonb some functions return loses its mark (`unnest(jsonb[]) -> 'a'`).
        Arg::Typed(ty) if only && *ty != Type::TEXT => return refuse(),
        Arg::Unknown if both => return Err(not_unique_operator("unknown", op, &typed(&r))),
        _ => return Ok(()),
    };
    let string = |ty: &Type| category(ty) == Category::String;
    let strings = |ty: &Type| matches!(ty.kind(), Kind::Array(element) if string(element));
    let fits = match &r {
        // json has the four, and text's `||` (anynonarray || text).
        _ if json == Type::JSON && !(both || op == "||") => false,
        Arg::Unknown | Arg::Untyped => true,
        Arg::Typed(ty) => match op {
            "->" | "->>" => string(ty) || matches!(*ty, Type::INT2 | Type::INT4),
            "-" => string(ty) || strings(ty) || matches!(*ty, Type::INT2 | Type::INT4),
            "?" => string(ty),
            "#>" | "#>>" | "#-" | "?|" | "?&" => strings(ty),
            "@>" | "<@" => *ty == Type::JSONB,
            "@?" | "@@" => *ty == Type::JSONPATH,
            // jsonb's, or text's. An array never gets here: DataFusion's array planner, ahead of
            // strata's, plans `||` of one as array_prepend or refuses it.
            _ => string(ty) || (*ty == json && json == Type::JSONB),
        },
    };
    if fits { Ok(()) } else { refuse() }
}

fn no_operator(l: &str, op: &str, r: &str, site: Site) -> DataFusionError {
    unresolved(
        Refusal::new("42883", format!("operator does not exist: {l} {op} {r}")).hint(OPERATOR_HINT),
        site,
    )
}

/// Whether `arg` is of a type Postgres has no comparison operators for.
fn no_comparison(arg: &Arg) -> bool {
    matches!(arg, Arg::Typed(ty)
        if matches!(*ty, Type::JSON | Type::JSONPATH | Type::XML)
            || category(ty) == Category::Geometric)
}

/// `left op right` of a comparison: an unknown literal read as the other operand's type, a
/// comparison Postgres has no operator for refused. `site` places the refusal.
fn compare(
    left: &mut Expr,
    op: Operator,
    right: &mut Expr,
    schema: &DFSchema,
    site: impl FnOnce(Vec<String>) -> Site,
) -> DfResult<bool> {
    let (l, r) = (arg(left, schema), arg(right, schema));
    // json and jsonpath have no comparison at all in Postgres, not even with a literal read as one.
    if [&l, &r].iter().any(|a| no_comparison(a)) {
        let typed = |a: &Arg| match a {
            Arg::Typed(ty) => name(ty),
            _ => "unknown".to_owned(),
        };
        let (l, r) = (typed(&l), typed(&r));
        return Err(no_operator(
            &l,
            words(op),
            &r,
            site(vec![l.clone(), r.clone()]),
        ));
    }
    match (l, r) {
        (Arg::Unknown, Arg::Typed(ty)) if reads_unknown(&ty) => {
            cast_to(left, right.get_type(schema)?);
            Ok(true)
        }
        (Arg::Typed(ty), Arg::Unknown) if reads_unknown(&ty) => {
            cast_to(right, left.get_type(schema)?);
            Ok(true)
        }
        (Arg::Typed(Type::CHAR), Arg::Unknown) => Ok(char_literal(right)),
        // A record's comparisons take two records (record_eq …): an unknown is read as an
        // anonymous record, whose input Postgres has none of.
        (Arg::Typed(ty), Arg::Unknown) | (Arg::Unknown, Arg::Typed(ty))
            if ty == Type::RECORD || matches!(ty.kind(), Kind::Composite(_)) =>
        {
            let unknown = match arg(left, schema) {
                Arg::Unknown => &*left,
                _ => &*right,
            };
            let refusal = Refusal::new(
                "0A000",
                "input of anonymous composite types is not implemented",
            );
            Err(DataFusionError::External(Box::new(match unknown {
                Expr::Literal(ScalarValue::Utf8(Some(text)), _) => refusal.literal(text),
                _ => refusal,
            })))
        }
        (Arg::Typed(Type::OID), Arg::Unknown) | (Arg::Unknown, Arg::Typed(Type::OID)) => {
            oid_operands(left, right, schema)
        }
        // cash_in's reading (pgtypes::Casts), where DataFusion would compare it as an Int64. An
        // unknown on the left is compare_item's.
        (Arg::Typed(Type::MONEY), Arg::Unknown) => {
            typed_literal(right, crate::types::PgType::Money);
            Ok(true)
        }
        // timetz_in's reading, as money's; a time cast to timetz implicitly (time_timetz), where
        // DataFusion would compare the Int64 with it.
        (Arg::Typed(Type::TIMETZ), Arg::Unknown | Arg::Typed(Type::TIME)) => {
            typed_literal(right, crate::types::PgType::Timetz);
            Ok(true)
        }
        (Arg::Unknown | Arg::Typed(Type::TIME), Arg::Typed(Type::TIMETZ)) => {
            typed_literal(left, crate::types::PgType::Timetz);
            Ok(true)
        }
        (Arg::Typed(l), Arg::Typed(r)) if macaddr_pair(&l, &r) => {
            let (l, r) = (name(&l), name(&r));
            Err(unresolved(
                Refusal::new(
                    "42725",
                    format!("operator is not unique: {l} {} {r}", words(op)),
                )
                .hint(NOT_UNIQUE_OPERATOR_HINT),
                site(vec![l.clone(), r.clone()]),
            ))
        }
        (Arg::Typed(l), Arg::Typed(r)) if !comparable(&l, &r) => {
            let (l, r) = (name(&l), name(&r));
            Err(no_operator(
                &l,
                words(op),
                &r,
                site(vec![l.clone(), r.clone()]),
            ))
        }
        _ => Ok(false),
    }
}

/// Postgres's refusal of a geometric operator `op` (geo_ops.rs) at `site`.
fn geometric_refusal(op: &str, no: crate::geo_ops::NoOperator, site: Site) -> DataFusionError {
    match no.code {
        "42883" => no_operator(&no.left, op, &no.right, site),
        code => unresolved(
            Refusal::new(
                code,
                format!("operator is not unique: {} {op} {}", no.left, no.right),
            )
            .hint(NOT_UNIQUE_OPERATOR_HINT),
            site,
        ),
    }
}

/// `items` joined by `op`, a tree of them: a long IN list's comparisons would otherwise nest as
/// deep as it is long.
fn balanced(mut items: Vec<Expr>, op: Operator) -> Expr {
    if items.len() == 1 {
        return items.pop().expect("one item");
    }
    let right = items.split_off(items.len() / 2);
    Expr::BinaryExpr(BinaryExpr::new(
        Box::new(balanced(items, op)),
        op,
        Box::new(balanced(right, op)),
    ))
}

/// The comparisons SQL writes as syntax whose operators Postgres resolves, where an operand is
/// geometric: IN's `=` (NOT IN's `<>`), BETWEEN's `>=` and `<=` (NOT's `<` and `>`), NULLIF's and
/// a simple CASE's `=`, IS [NOT] DISTINCT FROM's `=`, as calls of the geometric operators' procs
/// (geo_ops.rs), where DataFusion would compare the texts; refused where Postgres finds no such
/// operator (a point's `=`, a box's `<>`). A comparison of neither operand geometric is
/// DataFusion's (`'a' <= 'b'` of BETWEEN's unknown bounds is text's in Postgres too). None of
/// the others.
fn geometric_comparisons(e: &Expr, schema: &DFSchema) -> DfResult<Option<Expr>> {
    use crate::geo_ops::{comparison, geometric};
    use Operator::*;
    let geo = |e: &Expr| geometric(e, schema).is_some();
    let compared = |op: Operator, l: &Expr, r: &Expr, site: Site| match comparison(
        words(op),
        l.clone(),
        r.clone(),
        schema,
    ) {
        None => Ok(Expr::BinaryExpr(BinaryExpr::new(
            Box::new(l.clone()),
            op,
            Box::new(r.clone()),
        ))),
        Some(Ok(call)) => Ok(call),
        Some(Err(no)) => Err(geometric_refusal(words(op), no, site)),
    };
    Ok(Some(match e {
        Expr::InList(InList {
            expr,
            list,
            negated,
        }) if geo(expr) || list.iter().any(geo) => {
            let (op, join) = match *negated {
                true => (NotEq, And),
                false => (Eq, Or),
            };
            let site = Site::In { negated: *negated };
            // Two items or more without columns Postgres compares as `x op ANY` of their array
            // (transformAExprIn), of their common type with x where they have one: refused as
            // x's type against that type (`point = point` of `point IN ('(1,1)', '(2,2)')`).
            let constant = |e: &Expr| e.column_refs().is_empty();
            let constants: Vec<&Expr> = list.iter().filter(|e| constant(e)).collect();
            let mut types = std::iter::once(expr.as_ref())
                .chain(constants.iter().copied())
                .filter(|e| !matches!(arg(e, schema), Arg::Unknown | Arg::Untyped))
                .map(|e| geometric(e, schema));
            let first = types.next().flatten();
            let common = first
                .filter(|_| constants.len() > 1)
                .filter(|&g| types.all(|t| t == Some(g)));
            let mut calls = Vec::with_capacity(list.len());
            for item in list {
                let call = match comparison(words(op), expr.as_ref().clone(), item.clone(), schema)
                {
                    None => {
                        Expr::BinaryExpr(BinaryExpr::new(expr.clone(), op, Box::new(item.clone())))
                    }
                    Some(Ok(call)) => call,
                    Some(Err(mut no)) => {
                        if let Some(g) = common.filter(|_| constant(item)) {
                            no.right = g.name().to_owned();
                        }
                        return Err(geometric_refusal(words(op), no, site));
                    }
                };
                calls.push(call);
            }
            balanced(calls, join)
        }
        Expr::Between(Between {
            expr,
            negated,
            low,
            high,
        }) if geo(expr) || geo(low) || geo(high) => {
            let site = Site::Between { negated: *negated };
            let (above, below, join) = match *negated {
                true => (Lt, Gt, Or),
                false => (GtEq, LtEq, And),
            };
            let above = compared(above, expr, low, site.clone())?;
            let below = compared(below, expr, high, site)?;
            Expr::BinaryExpr(BinaryExpr::new(Box::new(above), join, Box::new(below)))
        }
        // The first argument as the operator reads it, NULL where the two are equal, of that
        // type: `nullif('(1,1),(0,0)', box '…')` a box.
        Expr::ScalarFunction(f)
            if f.name() == "nullif" && f.args.len() == 2 && f.args.iter().any(geo) =>
        {
            let call = compared(Eq, &f.args[0], &f.args[1], Site::Nullif)?;
            let Expr::ScalarFunction(eq) = &call else {
                unreachable!("an operand is geometric")
            };
            let first = eq.args[0].clone();
            let Some(g) = geometric(&first, schema) else {
                unreachable!("a geometric operator's operands are geometric")
            };
            let nulled =
                datafusion::logical_expr::when(call, Expr::Literal(ScalarValue::Utf8(None), None))
                    .otherwise(first)?;
            crate::pgtypes::typed(nulled, g.name())
        }
        Expr::Case(datafusion::logical_expr::Case {
            expr: Some(operand),
            when_then_expr,
            else_expr,
        }) if geo(operand) || when_then_expr.iter().any(|(w, _)| geo(w)) => {
            // An unknown operand is a text (transformCaseExpr), which the planner has refused
            // beside a geometric WHEN (strata_comparison: `text = box`).
            let when_then_expr = (when_then_expr.iter().enumerate())
                .map(|(k, (when, then))| {
                    let when = compared(Eq, operand, when, Site::WhenValue(k))?;
                    Ok((Box::new(when), then.clone()))
                })
                .collect::<DfResult<_>>()?;
            Expr::Case(datafusion::logical_expr::Case {
                expr: None,
                when_then_expr,
                else_expr: else_expr.clone(),
            })
        }
        // The planner has refused what Postgres finds no `=` of (strata_comparison).
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: op @ (IsDistinctFrom | IsNotDistinctFrom),
            right,
        }) if geo(left) || geo(right) => {
            let site = Site::Binary {
                op: "=".to_owned(),
                types: Vec::new(),
            };
            let eq = compared(Eq, left, right, site)?;
            let (l, r) = (left.as_ref().clone(), right.as_ref().clone());
            let nulls = l.clone().is_null().or(r.clone().is_null());
            let one_null = Expr::BinaryExpr(BinaryExpr::new(
                Box::new(l.is_null()),
                NotEq,
                Box::new(r.is_null()),
            ));
            let distinct = datafusion::logical_expr::when(nulls, one_null)
                .otherwise(Expr::Not(Box::new(eq)))?;
            match op {
                IsDistinctFrom => distinct,
                _ => Expr::Not(Box::new(distinct)),
            }
        }
        _ => return Ok(None),
    }))
}

/// `e` with Postgres's resolution of its operators and conditions, its operands resolved already
/// (bottom up). The planner has resolved what DataFusion would refuse before this: unknown
/// literals next to numbers and booleans, conditions (strata_condition), common types
/// (strata_common_type).
fn resolve(e: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    use Operator::*;
    if let Expr::ScalarFunction(f) = &e
        && f.name() == CONDITION
    {
        return clause_condition(e, schema).map(Transformed::yes);
    }
    if let Expr::ScalarFunction(f) = &e
        && f.name() == "pg_typeof"
        && let [a] = f.args.as_slice()
        && (arg(a, schema) == Arg::Unknown || matches!(a, Expr::Literal(v, _) if v.is_null()))
    {
        return Ok(Transformed::yes(crate::pgcatalog::type_of_unknown()));
    }
    if let Some(folded) = unknown_read(&e)? {
        return Ok(Transformed::yes(folded));
    }
    if let Some(planned) = geometric_comparisons(&e, schema)? {
        return Ok(Transformed::yes(planned));
    }
    let mut e = e;
    let changed = match &mut e {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            let op = *op;
            match op {
                Plus | Minus | Multiply | Divide | Modulo | BitwiseAnd | BitwiseOr | BitwiseXor
                | BitwiseShiftLeft | BitwiseShiftRight => {
                    arithmetic_operands(left, op, right, schema)?
                }
                Eq | NotEq | Lt | LtEq | Gt | GtEq | IsDistinctFrom | IsNotDistinctFrom => {
                    oid_operands(left, right, schema)?
                }
                _ => false,
            }
        }
        Expr::Not(operand) => match arg(operand, schema) {
            Arg::Unknown => {
                cast_to(operand, DataType::Boolean);
                true
            }
            _ => false,
        },
        Expr::Case(case) => {
            let mut changed = false;
            if let Some(operand) = case.expr.as_deref_mut() {
                for (k, (when, _)) in case.when_then_expr.iter_mut().enumerate() {
                    changed |= compare_value(operand, when, schema, Site::WhenValue(k))?;
                }
            }
            changed
        }
        Expr::InList(InList {
            expr,
            list,
            negated,
        }) => {
            let (op, negated) = match *negated {
                true => (NotEq, true),
                false => (Eq, false),
            };
            // Two items or more without columns Postgres reads as an array of the common type
            // (transformAExprIn): an unknown is the operand's type, `json = json`.
            if list.iter().filter(|e| e.column_refs().is_empty()).count() > 1
                && let a = arg(expr, schema)
                && no_comparison(&a)
                && let Arg::Typed(ty) = a
            {
                let ty = name(&ty);
                return Err(no_operator(&ty, words(op), &ty, Site::In { negated }));
            }
            // Of an oid alias type, the unknowns are read by its input (`pg_typeof(1) IN
            // ('integer', 'text')`); one item is `=`'s, whose oid reads it by oidin.
            let alias = (list.iter().filter(|e| e.column_refs().is_empty()).count() > 1)
                .then(|| expr.to_field(schema).ok())
                .flatten()
                .and_then(|(_, field)| {
                    (field.metadata())
                        .get(datafusion_pg_catalog::pg_catalog::oid_field::REG_TYPE_KEY)
                        .cloned()
                });
            let mut changed = false;
            for item in list.iter_mut() {
                if let Some(kind) = &alias
                    && let Expr::Literal(ScalarValue::Utf8(Some(text)), _) = item
                    && let Some(read) = crate::pgcatalog::element_oid(kind, text)
                {
                    let oid = read.map_err(|r| DataFusionError::External(Box::new(r)))?;
                    *item = Expr::Literal(ScalarValue::Int32(Some(oid as i32)), None);
                    changed = true;
                    continue;
                }
                changed |= compare_item(expr, op, item, schema, Site::In { negated })?;
            }
            changed
        }
        // Of json, which has no `=` (no_comparison): the operator Postgres finds none of, `=`
        // for NOT IN too, which is NOT (x = ANY (…)).
        Expr::InSubquery(InSubquery {
            expr,
            subquery,
            negated,
        }) => {
            let l = arg(expr, schema);
            let r = (subquery.subquery.schema().fields().first())
                .map_or(Arg::Untyped, |f| field_arg(f, None));
            if [&l, &r].iter().any(|a| no_comparison(a)) {
                let typed = |a: &Arg| match a {
                    Arg::Typed(ty) => name(ty),
                    _ => "unknown".to_owned(),
                };
                let site = Site::InSubquery { negated: *negated };
                return Err(no_operator(&typed(&l), words(Eq), &typed(&r), site));
            }
            false
        }
        Expr::Between(Between {
            expr,
            negated,
            low,
            high,
        }) => {
            let site = Site::Between { negated: *negated };
            let (above, below) = match *negated {
                true => (Lt, Gt),
                false => (GtEq, LtEq),
            };
            compare_item(expr, above, low, schema, site.clone())?
                | compare_item(expr, below, high, schema, site)?
        }
        Expr::ScalarFunction(f) if f.name() == "nullif" && f.args.len() == 2 => {
            let (a, b) = f.args.split_at_mut(1);
            compare_item(&mut a[0], Eq, &mut b[0], schema, Site::Nullif)?
        }
        // json, jsonb, xml, inet and cidr have no `~~` and no implicit cast to a type that has
        // (Postgres's LIKE is textlike, bpcharlike, namelike and bytealike): DataFusion would
        // read them as their text.
        Expr::Like(like) => {
            let (l, r) = (arg(&like.expr, schema), arg(&like.pattern, schema));
            // Nor an enum, which casts to text explicitly only.
            let unlike = |a: &Arg| {
                matches!(a, Arg::Typed(ty)
                    if matches!(
                        *ty,
                        Type::JSON | Type::JSONB | Type::JSONPATH | Type::XML | Type::INET | Type::CIDR
                    ) || category(ty) == Category::Geometric
                        || matches!(ty.kind(), Kind::Enum(_)))
            };
            if [&l, &r].iter().any(|a| unlike(a)) {
                let typed = |a: &Arg| match a {
                    Arg::Typed(ty) => name(ty),
                    _ => "unknown".to_owned(),
                };
                let (l, r) = (typed(&l), typed(&r));
                let op = match (like.negated, like.case_insensitive) {
                    (false, false) => "~~",
                    (true, false) => "!~~",
                    (false, true) => "~~*",
                    (true, true) => "!~~*",
                };
                let site = Site::Binary {
                    op: "LIKE".to_owned(),
                    types: vec![l.clone(), r.clone()],
                };
                return Err(no_operator(&l, op, &r, site));
            }
            false
        }
        _ => false,
    };
    Ok(Transformed::new_transformed(e, changed))
}

/// `strata_condition(expr, clause, line, column)`, which the planner wraps a WHERE, HAVING or
/// JOIN/ON condition that is not a boolean in: `expr` as a condition of `clause`.
fn clause_condition(e: Expr, schema: &DFSchema) -> DfResult<Expr> {
    let Expr::ScalarFunction(f) = e else {
        unreachable!("a call of {CONDITION}");
    };
    let number = |a: Option<&Expr>| match a {
        Some(Expr::Literal(ScalarValue::Int32(Some(n)), _)) => u64::try_from(*n).ok(),
        Some(Expr::Literal(ScalarValue::Int64(Some(n)), _)) => u64::try_from(*n).ok(),
        _ => None,
    };
    let (Some(clause), Some(line), Some(column)) = (
        f.args.get(1).and_then(|a| match a {
            Expr::Literal(ScalarValue::Utf8(Some(clause)), _) => Some(clause.clone()),
            _ => None,
        }),
        number(f.args.get(2)),
        number(f.args.get(3)),
    ) else {
        return datafusion::common::plan_err!("{CONDITION} takes a condition and its place");
    };
    let mut condition_expr = f.args.into_iter().next().expect("checked above");
    condition(&mut condition_expr, schema, &clause, |_| {
        Site::At((line, column))
    })?;
    Ok(condition_expr)
}

/// A simple CASE's WHEN value, compared with its operand: read as the operand's type.
fn compare_value(
    operand: &Expr,
    value: &mut Expr,
    schema: &DFSchema,
    site: Site,
) -> DfResult<bool> {
    let mut operand = operand.clone();
    compare_item(&mut operand, Operator::Eq, value, schema, site)
}

/// `x op item`, only `item` read as `x`'s type (IN's list, BETWEEN's bounds, NULLIF's second).
fn compare_item(
    x: &mut Expr,
    op: Operator,
    item: &mut Expr,
    schema: &DFSchema,
    site: Site,
) -> DfResult<bool> {
    if arg(x, schema) == Arg::Unknown {
        // Next to a money, a money too (IN's common type, BETWEEN's and NULLIF's operators):
        // cash_in's reading, where DataFusion would read `'$5'` as an Int64.
        if arg(item, schema) == Arg::Typed(Type::MONEY) {
            typed_literal(x, crate::types::PgType::Money);
            return Ok(true);
        }
        if arg(item, schema) == Arg::Typed(Type::TIMETZ) {
            typed_literal(x, crate::types::PgType::Timetz);
            return Ok(true);
        }
        // Next to a "char", Postgres resolves the unknown as one (IN's common type, BETWEEN's and
        // NULLIF's operators): charin's reading, `'ab' IN ('a'::"char")` true. Marked, it is a
        // "char" for the next item, which would read the first byte of its UTF-8 again.
        if arg(item, schema) != Arg::Typed(Type::CHAR) || !char_literal(x) {
            return Ok(false);
        }
        if let Expr::Literal(_, metadata) = x {
            let field = crate::types::PgType::Char.field("", true);
            *metadata = Some(datafusion::common::metadata::FieldMetadata::new_from_field(
                &field,
            ));
        }
        return Ok(true);
    }
    compare(x, op, item, schema, |_| site)
}

/// `e`, an unknown literal next to a `"char"`, read as charin reads it, its first byte:
/// `'ab' = 'a'::"char"`. A parameter the client sends is read so (types.rs Cell::Char).
/// An unknown literal compared with a catalog oid (the crate's Int32 marked as one), read as
/// oidin reads it (oid_literal); the planner leaves it unknown there.
fn oid_operands(left: &mut Expr, right: &mut Expr, schema: &DFSchema) -> DfResult<bool> {
    let int32 = |e: &Expr| e.get_type(schema).is_ok_and(|t| t == DataType::Int32);
    match (arg(left, schema), arg(right, schema)) {
        (Arg::Typed(Type::OID), Arg::Unknown) if int32(left) => oid_literal(right),
        (Arg::Unknown, Arg::Typed(Type::OID)) if int32(right) => oid_literal(left),
        _ => Ok(false),
    }
}

/// A literal compared with a catalog oid, the crate's Int32 marked as one: read by oidin, as
/// Postgres reads it (`invalid input syntax for type oid`, a number past int4's wrapping), its
/// bits as the column's.
fn oid_literal(e: &mut Expr) -> DfResult<bool> {
    let Expr::Literal(ScalarValue::Utf8(Some(text)), _) = e else {
        return Ok(false);
    };
    let oid = crate::types::oid_in(text).map_err(|r| DataFusionError::External(Box::new(r)))?;
    *e = Expr::Literal(ScalarValue::Int32(Some(oid as i32)), None);
    Ok(true)
}

fn char_literal(e: &mut Expr) -> bool {
    match e {
        Expr::Literal(ScalarValue::Utf8(Some(text)), _) => {
            *text = crate::pgtypes::char_in(text);
            true
        }
        _ => false,
    }
}

/// `left || right` of a `"char"` and a string, another `"char"` or a literal of no type: Postgres
/// finds text's `||` and both of anynonarray's with text (textanycat, anytextcat), none the best.
pub(crate) fn char_concat(left: &Expr, right: &Expr, schema: &DFSchema) -> DfResult<()> {
    let (l, r) = (declared_arg(left, schema), declared_arg(right, schema));
    let is_char = |a: &Arg| matches!(a, Arg::Typed(Type::CHAR));
    let texts = |a: &Arg| match a {
        Arg::Typed(ty) => matches!(category(ty), Category::String | Category::Char),
        Arg::Unknown | Arg::Untyped => true,
    };
    if !((is_char(&l) && texts(&r)) || (texts(&l) && is_char(&r))) {
        return Ok(());
    }
    let typed = |a: &Arg| match a {
        Arg::Typed(ty) => name(ty),
        _ => "unknown".to_owned(),
    };
    Err(not_unique_operator(&typed(&l), "||", &typed(&r)))
}

/// The operands of an arithmetic or bitwise operator, refused where Postgres has no such operator
/// of their types. The planner read an unknown literal next to a number as one (vendor's
/// compared), and DataFusion refuses two (explained).
fn arithmetic_operands(
    left: &Expr,
    op: Operator,
    right: &Expr,
    schema: &DFSchema,
) -> DfResult<bool> {
    let named = |e: &Expr, ty: &Type| match e.to_field(schema) {
        Ok((_, field)) => message_name(&field, ty),
        Err(_) => name(ty),
    };
    match (arg(left, schema), arg(right, schema)) {
        (Arg::Typed(l), Arg::Typed(r)) if !arithmetic(op, &l, &r) => {
            let (l, r) = (named(left, &l), named(right, &r));
            let site = Site::Binary {
                op: words(op).to_owned(),
                types: vec![l.clone(), r.clone()],
            };
            Err(no_operator(&l, words(op), &r, site))
        }
        _ => Ok(false),
    }
}

/// `e`, a cast of an unknown literal to a number or a boolean, as its value: Postgres reads the
/// literal as the statement is analyzed, so that `coalesce(i, 'a')` is refused though `'a'` is
/// never evaluated (values_from_text, its input functions).
fn unknown_read(e: &Expr) -> DfResult<Option<Expr>> {
    let Expr::Cast(Cast { expr, field }) = e else {
        return Ok(None);
    };
    let (Expr::Literal(value @ ScalarValue::Utf8(Some(_)), metadata), true) = (
        expr.as_ref(),
        matches!(
            field.data_type(),
            DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::Boolean
        ),
    ) else {
        return Ok(None);
    };
    // A money's text is cash_in's, which pgtypes::Casts reads; an oid alias type's its input
    // function's (relations.rs RegText).
    if metadata.as_ref().is_some_and(|m| !m.is_empty())
        || crate::pgtypes::is_money(field)
        || crate::pgtypes::is_timetz(field)
        || crate::pgcatalog::reg_of(field).is_some()
    {
        return Ok(None);
    }
    let text = value.to_array()?;
    let options = datafusion::arrow::compute::CastOptions {
        safe: false,
        ..Default::default()
    };
    // The refusal itself, Postgres's words, not Arrow's wrapping of it.
    let read =
        crate::types::values_from_text(&text, field.data_type(), &options, &Default::default())
            .map_err(|e| match e {
                datafusion::arrow::error::ArrowError::ExternalError(refusal) => {
                    DataFusionError::External(refusal)
                }
                e => e.into(),
            })?;
    Ok(Some(Expr::Literal(
        ScalarValue::try_from_array(&read, 0)?,
        None,
    )))
}

/// Postgres's resolution of the plan's operators, conditions and common types where DataFusion's
/// coercion has other rules: it compares text with numbers, reads an unknown literal as the other
/// operand's type only for some, takes any type as a condition, and finds a common type of any
/// two. Before type coercion, with the other rules of postgres_semantics.
pub fn pg_operands(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    let mut changed = false;
    let plan = plan.transform_up_with_subqueries(|node| {
        let mut schema = merge_schema(&node.inputs());
        if let LogicalPlan::TableScan(scan) = &node {
            schema.merge(&DFSchema::try_from_qualified_schema(
                scan.table_name.clone(),
                &scan.source.schema(),
            )?);
        }
        let names = NamePreserver::new(&node);
        let node = node.map_expressions(|expr| {
            let name = names.save(&expr);
            let rewritten = expr.transform_up(|e| resolve(e, &schema))?;
            Ok(rewritten.update_data(|e| name.restore(e)))
        })?;
        changed |= node.transformed;
        match changed {
            true => node.data.recompute_schema().map(Transformed::yes),
            false => Ok(node),
        }
    })?;
    Ok(plan.data)
}

const CONDITION: &str = "strata_condition";

/// strata_condition(expr, clause, line, column): a condition that is not a boolean, as the planner
/// leaves it for pg_operands, which takes it apart. Never runs.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ConditionUdf {
    signature: Signature,
}

impl ScalarUDFImpl for ConditionUdf {
    fn name(&self) -> &str {
        CONDITION
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok(arg_types.to_vec())
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Boolean)
    }

    /// The condition refused as soon as the planner types it, as Postgres refuses it as it
    /// analyzes the clause: before the clauses after it (`JOIN … ON 1` before the select list).
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let (Some(field), Some(Some(ScalarValue::Utf8(Some(clause))))) =
            (args.arg_fields.first(), args.scalar_arguments.get(1))
        else {
            return datafusion::common::plan_err!("{CONDITION} takes a condition and its place");
        };
        let value = args.scalar_arguments.first().copied().flatten();
        if let Arg::Typed(ty) = field_arg(field, value)
            && ty != Type::BOOL
        {
            return Err(placed(
                Refusal::new(
                    "42804",
                    format!(
                        "argument of {clause} must be type boolean, not type {}",
                        name(&ty)
                    ),
                ),
                place(&args, 2).map(Site::At),
            ));
        }
        Ok(Arc::new(Field::new(CONDITION, DataType::Boolean, true)))
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        not_impl_err!("{CONDITION} only plans")
    }
}

/// The place at `args[at]` and `args[at + 1]`, a line and a column the planner gave: None where
/// it had none.
fn place(args: &ReturnFieldArgs, at: usize) -> Option<Location> {
    let number = |k: usize| match args.scalar_arguments.get(k) {
        Some(Some(ScalarValue::Int64(Some(n)))) => u64::try_from(*n).ok(),
        _ => None,
    };
    Some((number(at)?, number(at + 1)?)).filter(|(line, _)| *line > 0)
}

/// Where Postgres points at strata_common_type's item at `k`: its place, or of a sub-array the
/// first of the `[`s before it, or its ARRAY, or an empty ARRAY's past it (vendor's
/// Item::bracketed), or of a set operation's CAST(...) the CAST and of its subquery the `(`
/// before it, the first of them where it is in more parentheses (vendor's place_of).
fn item_site(args: &ReturnFieldArgs, k: usize) -> Option<Site> {
    let place = place(args, k + 1)?;
    Some(match args.scalar_arguments.get(k + 3) {
        Some(Some(ScalarValue::Int64(Some(n)))) if *n > 0 => Site::Word(
            place,
            Point::Nth {
                word: "[".to_owned(),
                skip: *n as usize - 1,
                back: true,
            },
        ),
        Some(Some(ScalarValue::Int64(Some(-1)))) => {
            Site::Word(place, Point::Before("array".to_owned()))
        }
        Some(Some(ScalarValue::Int64(Some(-2)))) => {
            Site::Word(place, Point::After("array".to_owned()))
        }
        Some(Some(ScalarValue::Int64(Some(-3)))) => {
            Site::Word(place, Point::Before("cast".to_owned()))
        }
        Some(Some(ScalarValue::Int64(Some(n)))) if *n <= -4 => Site::Word(
            place,
            Point::Nth {
                word: "(".to_owned(),
                skip: (-4 - *n) as usize,
                back: true,
            },
        ),
        _ => Site::At(place),
    })
}

/// `refusal` at the place `args[at]` and `args[at + 1]` give, a line and a column.
pub(crate) fn refused_at(refusal: Refusal, args: &ReturnFieldArgs, at: usize) -> DataFusionError {
    placed(refusal, place(args, at).map(Site::At))
}

/// The type of an argument a UDF is given, by its field and, where it is a literal, its value;
/// None for an unknown literal, a NULL or a parameter, which take the type the call wants.
pub(crate) fn typed_arg(field: &Field, value: Option<&ScalarValue>) -> Option<Type> {
    match field_arg(field, value) {
        Arg::Typed(ty) => Some(ty),
        _ => None,
    }
}

fn placed(refusal: Refusal, site: Option<Site>) -> DataFusionError {
    match site {
        Some(site) => unresolved(refusal, site),
        None => DataFusionError::External(Box::new(refusal)),
    }
}

/// What an argument is to Postgres's resolution, by its field and, where it is a literal, its
/// value: arg's, for what the planner gives a UDF.
fn field_arg(field: &Field, value: Option<&ScalarValue>) -> Arg {
    match value {
        Some(value) if value.is_null() => return Arg::Untyped,
        Some(ScalarValue::Utf8(_) | ScalarValue::Utf8View(_) | ScalarValue::LargeUtf8(_))
            if field.metadata().is_empty() =>
        {
            return Arg::Unknown;
        }
        // An integer literal is an int4 where it fits (types::pg_int_literals).
        Some(ScalarValue::Int64(Some(n))) if i32::try_from(*n).is_ok() => {
            return Arg::Typed(Type::INT4);
        }
        _ => {}
    }
    // An empty make_array's list has no element type yet (names.rs array_of's coalesce default).
    if matches!(crate::multidim::flat_type(field.data_type()),
        DataType::List(item) if item.data_type().is_null())
        || *field.data_type() == DataType::Null
    {
        return Arg::Untyped;
    }
    crate::server::pg_type(field)
        .or_else(|| arrow_pg::datatypes::field_into_pg_type(&Arc::new(field.clone())).ok())
        .map_or(Arg::Untyped, Arg::Typed)
}

const COMMON_TYPE: &str = "strata_common_type";

/// strata_common_type(context, item, line, column, brackets, …): Postgres's select_common_type of
/// the items of a CASE, COALESCE, GREATEST, LEAST, ARRAY, VALUES column or set operation's column,
/// which the planner asks for (vendor's common_type_of) with each item's place. Never called.
#[derive(Debug, PartialEq, Eq, Hash)]
struct CommonTypeUdf {
    signature: Signature,
}

impl ScalarUDFImpl for CommonTypeUdf {
    fn name(&self) -> &str {
        COMMON_TYPE
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Null)
    }

    /// The type the items' unknown literals are read as, Null to leave them to DataFusion: the
    /// first typed item's, or a number's of a higher rank, a datetime's that the others cast to
    /// (date to timestamp); refused, `{context} types … cannot be matched`, at the first of
    /// another category, where Postgres has no common type.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let Some(Some(ScalarValue::Utf8(Some(context)))) = args.scalar_arguments.first() else {
            return datafusion::common::plan_err!("{COMMON_TYPE} takes a context and its items");
        };
        // A set operation compares its rows, but for `UNION ALL` (vendor's
        // unknown_literals_in_sets), which Postgres words as UNION too.
        let (context, compares) = match context.strip_suffix(" ALL") {
            Some(context) => (context, false),
            None => (
                context.as_str(),
                matches!(context.as_str(), "UNION" | "INTERSECT" | "EXCEPT"),
            ),
        };
        // Arrays as their elements: int4[] casts to numeric[] as int4 to numeric
        // (find_coercion_pathway's array_coerce).
        let element = |ty: &Type| match ty.kind() {
            Kind::Array(element) => element.clone(),
            _ => ty.clone(),
        };
        let rank = |ty: &Type| match element(ty) {
            Type::DATE | Type::TIME => 0,
            Type::TIMESTAMP | Type::TIMETZ => 1,
            Type::TIMESTAMPTZ => 2,
            ref ty => number_rank(ty),
        };
        // The clock's and the calendar's types cast to those above them of their own only.
        let arrays = |a: &Type, b: &Type| {
            let array = |t: &Type| matches!(t.kind(), Kind::Array(_));
            (array(a), array(b))
        };
        let ranked = |a: &Type, b: &Type| match (category(&element(a)), category(&element(b))) {
            (Category::Number, Category::Number) => oid_pair(&element(a), &element(b)).is_none(),
            (Category::Datetime, Category::Datetime) => {
                let clock = |t: &Type| matches!(element(t), Type::TIME | Type::TIMETZ);
                clock(a) == clock(b)
            }
            _ => false,
        };
        let typed = (1..args.arg_fields.len()).step_by(4).filter_map(|k| {
            let field = &args.arg_fields[k];
            let value = args.scalar_arguments.get(k).copied().flatten();
            match field_arg(field, value) {
                Arg::Typed(ty) => Some((k, ty, field)),
                _ => None,
            }
        });
        let mut chosen: Option<(Type, &FieldRef)> = None;
        for (k, ty, field) in typed.clone() {
            let Some((first, _)) = &chosen else {
                chosen = Some((ty, field));
                continue;
            };
            // money is a number in Postgres's categories: with an integer it is not matched but
            // fails to convert (below).
            let group = |t: &Type| match *t {
                Type::MONEY => Category::Number,
                ref t => category(t),
            };
            let (a, b) = (group(first), group(&ty));
            if a != b && a != Category::Other && b != Category::Other {
                return Err(placed(
                    Refusal::new(
                        "42804",
                        format!(
                            "{context} types {} and {} cannot be matched",
                            name(first),
                            name(&ty)
                        ),
                    ),
                    item_site(&args, k),
                ));
            }
            // An integer casts to oid implicitly, which casts to no number implicitly.
            let to_oid = element(&ty) == Type::OID && integer(&element(first));
            // inet is its category's preferred type, which a cidr casts to implicitly.
            let to_inet = element(&ty) == Type::INET && element(first) == Type::CIDR;
            if (ranked(first, &ty) && rank(&ty) > rank(first)) || to_oid || to_inet {
                chosen = Some((ty, field));
            }
        }
        // Each is then cast to the chosen type, which a datetime of the other kind is not:
        // `coalesce(ts, tm)` (coerce_to_common_type); nor uuid, bytea, json or jsonb, of one
        // category, to another of them.
        // Nor an array to json[], jsonb[], uuid[] or jsonpath[], or one of them to another array:
        // their elements have no implicit casts (find_coercion_pathway's array_coerce).
        let user_array = |t: &Type| {
            matches!(
                *t,
                Type::JSON_ARRAY
                    | Type::JSONB_ARRAY
                    | Type::UUID_ARRAY
                    | Type::JSONPATH_ARRAY
                    | Type::MACADDR_ARRAY
                    | Type::MACADDR8_ARRAY
                    | Type::INET_ARRAY
                    | Type::CIDR_ARRAY
            )
        };
        // Of two arrays, their elements' categories are the arrays' (text[] to int4[] refused).
        let convertible = |to: &Type, ty: &Type| match category(&element(to)) {
            // macaddr's and macaddr8's elements cast to each other implicitly, a cidr's to inet.
            _ if user_array(to) || user_array(ty) => {
                ty == to
                    || macaddr_pair(&element(to), &element(ty))
                    || (element(to) == Type::INET && element(ty) == Type::CIDR)
            }
            // Nothing casts to or from money implicitly.
            _ if [to, ty].iter().any(|t| element(t) == Type::MONEY) => ty == to,
            _ if arrays(to, ty) == (true, true)
                && !(category(&element(to)) == category(&element(ty))
                    || [to, ty]
                        .iter()
                        .any(|t| category(&element(t)) == Category::Other)) =>
            {
                false
            }
            _ if oid_pair(&element(to), &element(ty)).is_some() => {
                oid_pair(&element(to), &element(ty)) == Some(true)
                    && (element(to) == Type::OID || element(ty) == element(to))
            }
            Category::Datetime => ranked(to, ty),
            // bit and bit varying cast to each other implicitly, and macaddr and macaddr8: the
            // first is kept (select_common_type), a macaddr8 out of macaddr's range refused when
            // cast (22003).
            Category::Geometric => ty == to,
            Category::User => {
                ty == to
                    || (bits(&element(to)) && bits(&element(ty)))
                    || macaddr_pair(&element(to), &element(ty))
                    || (element(to) == Type::INET && element(ty) == Type::CIDR)
            }
            // An enum has no implicit cast to another.
            Category::Enum => ty == to,
            _ => true,
        };
        if let Some((to, _)) = &chosen
            && let Some((k, ty, _)) = typed.clone().find(|(_, ty, _)| !convertible(to, ty))
        {
            // A CASE's ELSE comes first: typed, it is the type chosen (or one ranked above it,
            // which it converts to), so what does not convert is a WHEN's result.
            let context = match context {
                "CASE" => "CASE/WHEN",
                context => context,
            };
            return Err(placed(
                Refusal::new(
                    "42846",
                    format!(
                        "{context} could not convert type {} to {}",
                        name(&ty),
                        name(to)
                    ),
                ),
                item_site(&args, k),
            ));
        }
        // A set operation's column then needs its type's equality, which json, xml and jsonpath
        // lack, their arrays with them: refused at the item the type is chosen from, where
        // Postgres points (transformSetOperationTree's bestlocation). Nothing ranks above these,
        // so that item is the first with a type.
        if compares
            && let Some((ty, _)) = &chosen
            && (matches!(element(ty), Type::JSON | Type::XML | Type::JSONPATH)
                || category(&element(ty)) == Category::Geometric)
            && let Some((k, _, _)) = typed.clone().next()
        {
            return Err(placed(
                Refusal::new(
                    "42883",
                    format!(
                        "could not identify an equality operator for type {}",
                        name(ty)
                    ),
                ),
                item_site(&args, k),
            ));
        }
        let to = match chosen {
            Some((Type::INT2, _)) => DataType::Int16,
            Some((Type::INT4, _)) => DataType::Int32,
            Some((Type::INT8, _)) => DataType::Int64,
            Some((Type::FLOAT4, _)) => DataType::Float32,
            Some((Type::FLOAT8, _)) => DataType::Float64,
            Some((Type::BOOL, _)) => DataType::Boolean,
            // oid is UInt32 marked as oid, "char" text marked as one, money Int64 marked as one:
            // the items are cast to it, mark and all (a literal read by charin, by cash_in).
            Some((Type::OID | Type::CHAR | Type::MONEY | Type::TIMETZ, field)) => {
                return Ok(Arc::new(
                    Field::new(COMMON_TYPE, field.data_type().clone(), true)
                        .with_metadata(field.metadata().clone()),
                ));
            }
            // numeric and the string types strata keeps as text: their own rules read the
            // unknown literals (numeric.rs).
            Some((ty, _)) if matches!(category(&ty), Category::Number | Category::String) => {
                DataType::Null
            }
            // json, jsonb, uuid and jsonpath are text marked as theirs: the literals are read as
            // the type, marks and all, and the planner marks the result (strata_typed), which
            // DataFusion's CASE and coalesce give as text.
            Some((ty, field))
                if matches!(
                    category(&ty),
                    Category::User | Category::Geometric | Category::Enum
                ) && *field.data_type() == DataType::Utf8 =>
            {
                return Ok(Arc::new(
                    Field::new(COMMON_TYPE, DataType::Utf8, true)
                        .with_metadata(field.metadata().clone()),
                ));
            }
            // And their arrays, marked on the list.
            Some((_, field)) if crate::pgtypes::typed_list(field).is_some() => {
                return Ok(Arc::new(
                    Field::new(COMMON_TYPE, field.data_type().clone(), true)
                        .with_metadata(field.metadata().clone()),
                ));
            }
            Some((_, field)) if !matches!(field.data_type(), DataType::Utf8) => {
                field.data_type().clone()
            }
            _ => DataType::Null,
        };
        Ok(Arc::new(Field::new(COMMON_TYPE, to, true)))
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        not_impl_err!("{COMMON_TYPE} only plans")
    }
}

pub fn common_type_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CommonTypeUdf {
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

const COMPARISON: &str = "strata_comparison";

/// strata_comparison(op, word, left, right, line, column): a comparison of two operands, or `||`
/// of two arrays, which the planner asks about (vendor's compared_types) with the place its
/// operator, `word` as written, follows. Never called.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ComparisonUdf {
    signature: Signature,
}

impl ScalarUDFImpl for ComparisonUdf {
    fn name(&self) -> &str {
        COMPARISON
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Null)
    }

    /// The comparison refused where Postgres has no operator of the operands' types, json's
    /// with anything; an unknown literal the planner reads as the other's type already.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let text = |k: usize| match args.scalar_arguments.get(k) {
            Some(Some(ScalarValue::Utf8(Some(text)))) => Some(text.clone()),
            _ => None,
        };
        let (Some(op), Some(word), Some(left), Some(right)) = (
            text(0),
            text(1),
            args.arg_fields.get(2),
            args.arg_fields.get(3),
        ) else {
            return datafusion::common::plan_err!("{COMPARISON} takes an operator and operands");
        };
        let value = |k: usize| args.scalar_arguments.get(k).copied().flatten();
        let (l, r) = (field_arg(left, value(2)), field_arg(right, value(3)));
        let typed_as = |a: &Arg| match a {
            Arg::Typed(ty) => Some(ty.clone()),
            _ => None,
        };
        // Of a geometric operand, the geometric operators (geo_ops.rs): IS [NOT] DISTINCT FROM's
        // `=` (`is`), which pg_operands plans as one, and ANY's or ALL's of an array, which the
        // planner makes strata_geo_array_op of, as of IN and ANY or ALL of a subquery (vendor's
        // geometric_subquery).
        let geometric = (op != "||")
            .then(|| crate::geo_ops::operator_of(&op, typed_as(&l).as_ref(), typed_as(&r).as_ref()))
            .flatten();
        let refused = match (&l, &r) {
            _ if let Some(found) = geometric => found.is_err(),
            // Of ANY or ALL (`1 ~= ANY (…)`): no other type has them.
            _ if crate::geo_ops::GEOMETRIC_ONLY.contains(&op.as_str()) => true,
            // `||` of two arrays: of elements of one category, which have a common type
            // (anycompatiblearray).
            (Arg::Typed(l), Arg::Typed(r)) if op == "||" => {
                let element = |t: &Type| match t.kind() {
                    Kind::Array(element) => element.clone(),
                    _ => t.clone(),
                };
                !comparable(&element(l), &element(r))
            }
            _ if [&l, &r].iter().any(|a| no_comparison(a)) => true,
            (Arg::Typed(l), Arg::Typed(r)) => !comparable(l, r),
            _ => false,
        };
        let typed = |a: &Arg, field: &Field| match a {
            Arg::Typed(ty) => message_name(field, ty),
            _ => "unknown".to_owned(),
        };
        let site = || place(&args, 4).map(|place| Site::After(place, word.clone()));
        // A record's comparisons take two records: the unknown is an anonymous record (compare).
        if let (Arg::Typed(ty), Arg::Unknown, k) | (Arg::Unknown, Arg::Typed(ty), k) =
            (&l, &r, if matches!(l, Arg::Unknown) { 2 } else { 3 })
            && op != "||"
            && (*ty == Type::RECORD || matches!(ty.kind(), Kind::Composite(_)))
        {
            let refusal = Refusal::new(
                "0A000",
                "input of anonymous composite types is not implemented",
            );
            return Err(DataFusionError::External(Box::new(match text(k) {
                Some(literal) => refusal.literal(&literal),
                None => refusal,
            })));
        }
        if let (Arg::Typed(l), Arg::Typed(r)) = (&l, &r)
            && op != "||"
            && macaddr_pair(l, r)
        {
            return Err(placed(
                Refusal::new(
                    "42725",
                    format!("operator is not unique: {} {op} {}", name(l), name(r)),
                )
                .hint(NOT_UNIQUE_OPERATOR_HINT),
                site(),
            ));
        }
        if refused {
            return Err(placed(
                Refusal::new(
                    "42883",
                    format!(
                        "operator does not exist: {} {op} {}",
                        typed(&l, left),
                        typed(&r, right)
                    ),
                )
                .hint(OPERATOR_HINT),
                site(),
            ));
        }
        Ok(Arc::new(Field::new(COMPARISON, DataType::Null, true)))
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        not_impl_err!("{COMPARISON} only plans")
    }
}

pub fn comparison_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(ComparisonUdf {
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

const CAST: &str = "strata_cast";

/// strata_cast(item, type, line, column, word, nth): an expression cast to a type, which the
/// planner asks about (vendor's cast_types) with the place of the cast's word, `::` or CAST, the
/// nth after or before it. Never called.
#[derive(Debug, PartialEq, Eq, Hash)]
struct CastUdf {
    signature: Signature,
}

/// pg_cast's cast of one geometric type to another, and whether it is an assignment cast
/// (geo_ops.rs); None where there is none.
fn geo_cast(from: &Type, to: &Type) -> Option<bool> {
    let (Some((from, false)), Some((to, false))) =
        (crate::geo::Geo::of_wire(from), crate::geo::Geo::of_wire(to))
    else {
        return None;
    };
    crate::geo_ops::cast_of(from, to)
}

/// Whether Postgres casts `from` to `to` explicitly (pg_cast, or by I/O to and from the
/// strings), as far as strata asks: of uuid, bytea, json, jsonb, jsonpath, xml, macaddr and
/// macaddr8,
/// and of their arrays, only to themselves, json to jsonb, jsonb to json, boolean and the
/// numbers, macaddr to macaddr8 and back, bit to bit varying and back and bit to and from integer
/// and bigint; nor numbers
/// to datetimes or back; oid only from the integers and to integer and bigint, `"char"` only to and
/// from integer; the geometric types to the others pg_cast has. An array casts to an array as
/// its elements do (array_coerce). The rest DataFusion's and strata's rules cast or refuse.
fn castable(from: &Type, to: &Type) -> bool {
    use Category::*;
    let element = |t: &Type| match t.kind() {
        Kind::Array(element) => Some(element.clone()),
        _ => None,
    };
    if let (Some(from), Some(to)) = (element(from), element(to)) {
        return castable(&from, &to);
    }
    let user = |t: &Type| {
        matches!(
            category(&element(t).unwrap_or_else(|| t.clone())),
            User | Geometric
        )
    };
    match (category(from), category(to)) {
        _ if from == to => true,
        (String, _) | (_, String) => true,
        _ if *from == Type::JSONB => matches!(
            *to,
            Type::JSON
                | Type::BOOL
                | Type::INT2
                | Type::INT4
                | Type::INT8
                | Type::FLOAT4
                | Type::FLOAT8
                | Type::NUMERIC
        ),
        _ if *from == Type::JSON => *to == Type::JSONB,
        _ if [from, to] == [&Type::MACADDR, &Type::MACADDR8] => true,
        _ if [from, to] == [&Type::MACADDR8, &Type::MACADDR] => true,
        _ if bits(from) && bits(to) => true,
        _ if network(from) && network(to) => true,
        // A range's to its multirange (the multirange type's constructor).
        _ if crate::range::Sub::of_wire(from).is_some_and(|f| {
            !f.multi
                && crate::range::Sub::of_wire(to) == Some(crate::range::Sub::multirange(f.base))
        }) =>
        {
            true
        }
        // int4_cash, int8_cash, numeric_cash and cash_numeric; no int2's, float's or int8's.
        _ if *to == Type::MONEY => matches!(*from, Type::INT4 | Type::INT8 | Type::NUMERIC),
        _ if *from == Type::MONEY => *to == Type::NUMERIC,
        // time_timetz, timestamptz_timetz, timetz_time; no timestamp's or date's.
        _ if *to == Type::TIMETZ => matches!(*from, Type::TIME | Type::TIMESTAMPTZ),
        _ if *from == Type::TIMETZ => *to == Type::TIME,
        _ if [from, to].contains(&&Type::BIT)
            && [from, to]
                .iter()
                .any(|t| matches!(**t, Type::INT4 | Type::INT8)) =>
        {
            true
        }
        _ if geo_cast(from, to).is_some() => true,
        _ if user(from) || user(to) => false,
        (Enum, _) | (_, Enum) => false,
        (Char, _) | (_, Char) => *from == Type::INT4 || *to == Type::INT4,
        (Other, _) | (_, Other) => true,
        _ if *from == Type::OID || *to == Type::OID => {
            integer(from) || matches!(*to, Type::INT4 | Type::INT8)
        }
        (Number, Datetime) | (Datetime, Number) => false,
        _ => true,
    }
}

impl ScalarUDFImpl for CastUdf {
    fn name(&self) -> &str {
        CAST
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Null)
    }

    /// The cast refused where Postgres has none of the item's type to the type; an unknown
    /// literal is read as the type.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let (Some(item), Some(to), Some(Some(ScalarValue::Utf8(Some(word))))) = (
            args.arg_fields.first(),
            args.arg_fields.get(1),
            args.scalar_arguments.get(4),
        ) else {
            return datafusion::common::plan_err!("{CAST} takes an item, a type and a word");
        };
        let value = args.scalar_arguments.first().copied().flatten();
        if let (Arg::Typed(from), Arg::Typed(to)) = (field_arg(item, value), field_arg(to, None))
            && !castable(&from, &to)
        {
            let skip = match args.scalar_arguments.get(5) {
                Some(Some(ScalarValue::Int64(Some(n)))) => usize::try_from(*n).unwrap_or(0),
                _ => 0,
            };
            let point = Point::Nth {
                word: word.clone(),
                skip,
                back: word != "::",
            };
            return Err(placed(
                Refusal::new(
                    "42846",
                    format!("cannot cast type {} to {}", name(&from), name(&to)),
                ),
                place(&args, 2).map(|place| Site::Word(place, point)),
            ));
        }
        Ok(Arc::new(Field::new(CAST, DataType::Null, true)))
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        not_impl_err!("{CAST} only plans")
    }
}

pub fn cast_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CastUdf {
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

const ASSIGNMENT: &str = "strata_assignment";

/// strata_assignment(column, item, line, column, brackets): an INSERT's or UPDATE's item assigned
/// to a column, which the planner asks about (vendor's assigned) with the item's place (and
/// where it is back from it, as item_site's). Never called.
#[derive(Debug, PartialEq, Eq, Hash)]
struct AssignmentUdf {
    signature: Signature,
}

/// Whether Postgres casts `from` to `to` in an assignment: within the numbers, to a string from
/// any type, among the dates and timestamps, from them to a time, between time and interval;
/// to `"char"` from a string. Text to anything else, numbers to booleans or dates, booleans to
/// numbers, oid to numbers but integer and bigint, other numbers to oid are refused.
fn assignable(from: &Type, to: &Type) -> bool {
    use Category::*;
    let stamp = |t: &Type| matches!(*t, Type::DATE | Type::TIMESTAMP | Type::TIMESTAMPTZ);
    let clock = |t: &Type| matches!(*t, Type::TIME | Type::TIMETZ);
    let json = |t: &Type| matches!(*t, Type::JSON | Type::JSONB);
    let reg = |t: &Type| crate::types::Reg::ALL.iter().any(|r| r.pg_type() == *t);
    match (category(from), category(to)) {
        _ if from == to => true,
        // pg_cast's of the oid alias types: from the integers and oid, and text's and varchar's
        // to regclass only (text_regclass); to oid, int4 and int8, and a string by its output.
        _ if reg(to) => {
            matches!(*from, Type::INT2 | Type::INT4 | Type::INT8 | Type::OID)
                || (*to == Type::REGCLASS && matches!(*from, Type::TEXT | Type::VARCHAR))
        }
        _ if reg(from) => {
            matches!(*to, Type::OID | Type::INT4 | Type::INT8) || category(to) == String
        }
        // Its casts are all assignment casts (castable's).
        _ if *to == Type::MONEY => matches!(*from, Type::INT4 | Type::INT8 | Type::NUMERIC),
        _ if *from == Type::MONEY => *to == Type::NUMERIC || category(to) == String,
        _ if geo_cast(from, to) == Some(true) => true,
        (Enum, String) => true,
        (Enum, _) | (_, Enum) => false,
        // An enum[]'s, array_coerce's of its elements' assignment cast.
        _ if let (Kind::Array(f), Kind::Array(t)) = (from.kind(), to.kind())
            && (category(f) == Enum || category(t) == Enum) =>
        {
            assignable(f, t)
        }
        // An array and a type not an array: only an array to a string, by its output (`int`
        // to `int[]` 42804). Other types of no category stay strata's (pgvector's real[] to
        // vector).
        _ if matches!(from.kind(), Kind::Array(_)) != matches!(to.kind(), Kind::Array(_)) => {
            match from.kind() {
                Kind::Array(_) => matches!(category(to), String | Other),
                _ => category(from) == Other,
            }
        }
        (Other, _) | (_, Other) => true,
        (_, String) | (String, Char) => true,
        _ if *to == Type::TIMETZ => matches!(*from, Type::TIME | Type::TIMESTAMPTZ),
        _ if *from == Type::TIMETZ => *to == Type::TIME,
        (Number, Number) if *from == Type::OID => matches!(*to, Type::INT4 | Type::INT8),
        (Number, Number) => *to != Type::OID || integer(from),
        _ => {
            (stamp(from) && stamp(to))
                || (clock(from) && clock(to))
                || (matches!(*from, Type::TIMESTAMP | Type::TIMESTAMPTZ) && clock(to))
                || (*from == Type::INTERVAL && *to == Type::TIME)
                || (*from == Type::TIME && *to == Type::INTERVAL)
                || (json(from) && json(to))
                || (bits(from) && bits(to))
                || (network(from) && network(to))
        }
    }
}

impl ScalarUDFImpl for AssignmentUdf {
    fn name(&self) -> &str {
        ASSIGNMENT
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Null)
    }

    /// The item refused where its type has no assignment cast to the column's.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let (Some(column), Some(item)) = (args.arg_fields.first(), args.arg_fields.get(1)) else {
            return datafusion::common::plan_err!("{ASSIGNMENT} takes a column and an item");
        };
        let value = args.scalar_arguments.get(1).copied().flatten();
        // Of a subscripted assignment, its column's name: the element is assigned.
        let subscripted = match args.scalar_arguments.get(5).copied().flatten() {
            Some(ScalarValue::Utf8(Some(column))) => Some(column),
            _ => None,
        };
        // An oid alias type's column or value, which strata holds as an oid's.
        let arg = |field: &Field, value| match crate::pgcatalog::reg_of(field) {
            Some(reg) => Arg::Typed(reg.pg_type()),
            None => field_arg(field, value),
        };
        if let (Arg::Typed(from), Arg::Typed(to)) = (arg(item, value), arg(column, None))
            && !assignable(&from, &to)
        {
            let message = match subscripted {
                Some(subscripted) => format!(
                    "subscripted assignment to \"{subscripted}\" requires type {} but expression is of type {}",
                    name(&to),
                    name(&from)
                ),
                None => format!(
                    "column \"{}\" is of type {} but expression is of type {}",
                    column.name(),
                    name(&to),
                    name(&from)
                ),
            };
            return Err(placed(
                Refusal::new("42804", message)
                    .hint("You will need to rewrite or cast the expression."),
                item_site(&args, 1),
            ));
        }
        Ok(Arc::new(Field::new(ASSIGNMENT, DataType::Null, true)))
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        not_impl_err!("{ASSIGNMENT} only plans")
    }
}

pub fn assignment_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(AssignmentUdf {
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

const SUBSCRIPT: &str = "strata_subscript";

/// strata_subscript(item, line, column, brackets): a subscript of an array or a geometric value,
/// which the planner asks about (vendor's subscript) with its place: transformContainerSubscripts
/// casts it to integer as an assignment does, and refuses a type of no such cast. With a fifth
/// argument true the item is a subscripted assignment's column of a type without subscripts
/// (vendor's subscript_assignment), refused by its type's name. Never called.
#[derive(Debug, PartialEq, Eq, Hash)]
struct SubscriptUdf {
    signature: Signature,
}

impl ScalarUDFImpl for SubscriptUdf {
    fn name(&self) -> &str {
        SUBSCRIPT
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Null)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let Some(item) = args.arg_fields.first() else {
            return datafusion::common::plan_err!("{SUBSCRIPT} takes a subscript");
        };
        let value = args.scalar_arguments.first().copied().flatten();
        // A subscripted assignment's container that has no subscripts, refused at its column.
        if let Some(Some(ScalarValue::Boolean(Some(true)))) = args.scalar_arguments.get(4) {
            let ty = match field_arg(item, None) {
                Arg::Typed(ty) => name(&ty),
                _ => "unknown".to_owned(),
            };
            return Err(placed(
                Refusal::new(
                    "42804",
                    format!("cannot subscript type {ty} because it does not support subscripting"),
                ),
                item_site(&args, 0),
            ));
        }
        if let Arg::Typed(from) = field_arg(item, value)
            && !assignable(&from, &Type::INT4)
        {
            return Err(placed(
                Refusal::new("42804", "array subscript must have type integer"),
                item_site(&args, 0),
            ));
        }
        Ok(Arc::new(Field::new(SUBSCRIPT, DataType::Null, true)))
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        not_impl_err!("{SUBSCRIPT} only plans")
    }
}

pub fn subscript_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(SubscriptUdf {
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

const SORT_GROUP: &str = "strata_sort_group";

/// strata_sort_group(kind, clause, number, line, column, before): what the planner refuses of a
/// GROUP BY or ORDER BY item (vendor's sort_group_position, no_calls, set_order_by), or of a
/// call where its clause allows none, placed at the item or call, or back at the `before` token
/// (a sign or parenthesis) where one is given. Never called.
#[derive(Debug, PartialEq, Eq, Hash)]
struct SortGroupUdf {
    signature: Signature,
}

impl ScalarUDFImpl for SortGroupUdf {
    fn name(&self) -> &str {
        SORT_GROUP
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Null)
    }

    /// In findTargetlistEntrySQL92's and checkTargetlistEntrySQL92's words.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let text = |k: usize| match args.scalar_arguments.get(k) {
            Some(Some(ScalarValue::Utf8(Some(s)))) => Some(s.as_str()),
            _ => None,
        };
        let (Some(kind), Some(clause), Some(Some(ScalarValue::Int64(Some(number))))) =
            (text(0), text(1), args.scalar_arguments.get(2))
        else {
            return datafusion::common::plan_err!("{SORT_GROUP} takes a kind and a clause");
        };
        let refusal = match kind {
            "constant" => Refusal::new("42601", format!("non-integer constant in {clause}")),
            "distinct on" => Refusal::new(
                "42P10",
                "SELECT DISTINCT ON expressions must match initial ORDER BY expressions",
            ),
            // `clause` with the name: `DISTINCT ON "a"`.
            "ambiguous" => Refusal::new("42702", format!("{clause} is ambiguous")),
            "position" => Refusal::new(
                "42P10",
                format!("{clause} position {number} is not in select list"),
            ),
            "aggregate" => Refusal::new(
                "42803",
                format!("aggregate functions are not allowed in {clause}"),
            ),
            "distinct" => Refusal::new(
                "42P10",
                "for SELECT DISTINCT, ORDER BY expressions must appear in select list",
            ),
            "aggregate distinct" => Refusal::new(
                "42P10",
                "in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list",
            ),
            "window order" => Refusal::new(
                "0A000",
                "aggregate ORDER BY is not implemented for window functions",
            ),
            // A set operation's ORDER BY reads only its result columns (Postgres's
            // transformSetOperationStatement): a name of none 42703, the column (`clause`) a
            // leaf SELECT has named in the DETAIL as errorMissingColumn does (`number`, its
            // `*SELECT* n`), a table 42P01, anything but a column 0A000.
            "set column" => {
                let refusal = Refusal::new("42703", format!("column \"{clause}\" does not exist"));
                match number {
                    0 => refusal,
                    n => refusal.detail(format!(
                        "There is a column named \"{clause}\" in table \"*SELECT* {n}\", but it \
                         cannot be referenced from this part of the query."
                    )),
                }
            }
            "set table" => Refusal::new(
                "42P01",
                format!("missing FROM-clause entry for table \"{clause}\""),
            ),
            "set expression" => Refusal::new("0A000", "invalid UNION/INTERSECT/EXCEPT ORDER BY clause")
                .detail("Only result column names can be used, not expressions or functions.")
                .hint("Add the expression/function to every SELECT, or move the UNION into a FROM clause."),
            _ => Refusal::new(
                "42P20",
                format!("window functions are not allowed in {clause}"),
            ),
        };
        // `before` is one token, repeated to go back past that many: `((` is the second `(`;
        // or a keyword (`exists`), the first back.
        let site = place(&args, 3).map(|at| match text(5).and_then(|b| b.chars().next()) {
            Some(token) if text(5).is_some_and(|b| b.chars().all(|c| c == token)) => Site::Word(
                at,
                Point::Nth {
                    word: token.to_string(),
                    skip: text(5).map_or(0, |b| b.chars().count() - 1),
                    back: true,
                },
            ),
            Some(_) => Site::Word(
                at,
                Point::Nth {
                    word: text(5).unwrap_or_default().to_owned(),
                    skip: 0,
                    back: true,
                },
            ),
            None => Site::At(at),
        });
        Err(placed(refusal, site))
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        not_impl_err!("{SORT_GROUP} only plans")
    }
}

pub fn sort_group_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(SortGroupUdf {
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

const COLLATE: &str = "strata_collate";

/// The collations that order text as strata does, bytewise, as the leaves' pg_c_utf8 does
/// (ddl.rs collate): COLLATE of any of them leaves an expression as it is.
pub(crate) const COLLATIONS: [&str; 5] = ["default", "C", "POSIX", "ucs_basic", "pg_c_utf8"];

/// The types of a collation (Postgres's typcollation): text, varchar, bpchar, name, and their
/// arrays.
const COLLATABLE: [Type; 8] = [
    Type::TEXT,
    Type::VARCHAR,
    Type::BPCHAR,
    Type::NAME,
    Type::TEXT_ARRAY,
    Type::VARCHAR_ARRAY,
    Type::BPCHAR_ARRAY,
    Type::NAME_ARRAY,
];

/// strata_collate(item, collation, line, column, other, written): an expression's COLLATE, which
/// the planner asks about (vendor's collated) with the collation's name as looked up and as
/// written, and its place; with other, the left one of two explicit collations an operator meets
/// that differ. Never called.
#[derive(Debug, PartialEq, Eq, Hash)]
struct CollateUdf {
    signature: Signature,
}

impl ScalarUDFImpl for CollateUdf {
    fn name(&self) -> &str {
        COLLATE
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Null)
    }

    /// Refused as transformCollateClause and merge_collation_state refuse it, at the
    /// collation's name: a collation strata does not have (42704; one that orders otherwise
    /// it could not compute), then a type of none (42804); two that differ, 42P21.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let (
            Some(item),
            Some(Some(ScalarValue::Utf8(Some(collation)))),
            Some(Some(ScalarValue::Utf8(Some(written)))),
        ) = (
            args.arg_fields.first(),
            args.scalar_arguments.get(1),
            args.scalar_arguments.get(5),
        )
        else {
            return datafusion::common::plan_err!("{COLLATE} takes an expression and a name");
        };
        // Postgres points at the COLLATE before the name.
        let site = place(&args, 2).map(|at| Site::Word(at, Point::Before("collate".to_owned())));
        if let Some(Some(ScalarValue::Utf8(Some(other)))) = args.scalar_arguments.get(4) {
            return Err(placed(
                Refusal::new(
                    "42P21",
                    format!(
                        "collation mismatch between explicit collations \"{other}\" and \"{collation}\""
                    ),
                ),
                site,
            ));
        }
        if !COLLATIONS.contains(&collation.as_str()) {
            return Err(placed(
                Refusal::new(
                    "42704",
                    format!("collation \"{written}\" for encoding \"UTF8\" does not exist"),
                ),
                site,
            ));
        }
        let value = args.scalar_arguments.first().copied().flatten();
        if let Arg::Typed(ty) = field_arg(item, value)
            && !COLLATABLE.contains(&ty)
        {
            return Err(placed(
                Refusal::new(
                    "42804",
                    format!("collations are not supported by type {}", name(&ty)),
                ),
                site,
            ));
        }
        Ok(Arc::new(Field::new(COLLATE, DataType::Null, true)))
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        not_impl_err!("{COLLATE} only plans")
    }
}

pub fn collate_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CollateUdf {
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

pub(crate) const COLLATION_FOR: &str = "strata_collation_for";

/// strata_collation_for(item): the collation of item's type, which the planner asks for
/// pg_collation_for (vendor's collation_for) where item has no explicit one. A type of none is
/// refused only where Postgres evaluates the call, a row at a time (pg_collation_for is
/// stable, never folded): strata_collation_for(item, type), volatile so that it is not folded
/// either, refuses as soon as it has a row.
#[derive(Debug, PartialEq, Eq, Hash)]
struct CollationForUdf {
    signature: Signature,
}

impl ScalarUDFImpl for CollationForUdf {
    fn name(&self) -> &str {
        COLLATION_FOR
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Null)
    }

    /// The collation as a Utf8 field's name, or a Null field of none: name's is C, the other
    /// collatable types' the database's default; an unknown literal and NULL have none. A type
    /// of no collation as a Boolean field's name, for the call that refuses it.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        if args.arg_fields.len() == 2 {
            return Ok(Arc::new(Field::new(COLLATION_FOR, DataType::Utf8, true)));
        }
        let Some(item) = args.arg_fields.first() else {
            return datafusion::common::plan_err!("{COLLATION_FOR} takes an expression");
        };
        let value = args.scalar_arguments.first().copied().flatten();
        let collation = match field_arg(item, value) {
            Arg::Typed(ty) if ty == Type::NAME || ty == Type::NAME_ARRAY => "C",
            Arg::Typed(ty) if COLLATABLE.contains(&ty) => "default",
            Arg::Typed(ty) => {
                return Ok(Arc::new(Field::new(name(&ty), DataType::Boolean, true)));
            }
            Arg::Unknown | Arg::Untyped => {
                return Ok(Arc::new(Field::new(COLLATION_FOR, DataType::Null, true)));
            }
        };
        Ok(Arc::new(Field::new(collation, DataType::Utf8, true)))
    }

    /// The item as it is: only its type matters, which coercion would change.
    fn coerce_types(&self, arg_types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok(arg_types.to_vec())
    }

    /// pg_collation_for's 42804 of the type, which Postgres places nowhere, raised for a row as
    /// Postgres's is: DataFusion calls no function for no rows (an empty table, a filtered batch,
    /// a CASE branch none of whose rows take it).
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let Some(ColumnarValue::Scalar(ScalarValue::Utf8(Some(ty)))) = args.args.get(1) else {
            return not_impl_err!("{COLLATION_FOR} refuses a type");
        };
        Err(placed(
            Refusal::new(
                "42804",
                format!("collations are not supported by type {ty}"),
            ),
            None,
        ))
    }
}

pub fn collation_for_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CollationForUdf {
        signature: Signature::user_defined(Volatility::Volatile),
    })
}

const FETCH_TIES: &str = "strata_fetch_ties";

/// strata_fetch_ties(count): FETCH FIRST count ROWS WITH TIES's count (vendor's ties), refused
/// as ExecLimit's recompute_limits refuses it: NULL, which LIMIT takes as none, and negative.
#[derive(Debug, PartialEq, Eq, Hash)]
struct FetchTiesUdf {
    signature: Signature,
}

impl ScalarUDFImpl for FetchTiesUdf {
    fn name(&self) -> &str {
        FETCH_TIES
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let [count] = &args.args[..] else {
            return datafusion::common::plan_err!("{FETCH_TIES} takes the count");
        };
        let counts = count.to_array(args.number_rows)?;
        let counts = datafusion::common::cast::as_int64_array(&counts)?;
        for count in counts.iter() {
            match count {
                None => {
                    return Err(DataFusionError::External(Box::new(Refusal::new(
                        "2201W",
                        "row count cannot be null in FETCH FIRST ... WITH TIES clause",
                    ))));
                }
                Some(n) if n < 0 => {
                    return Err(DataFusionError::External(Box::new(Refusal::new(
                        "2201W",
                        "LIMIT must not be negative",
                    ))));
                }
                Some(_) => {}
            }
        }
        Ok(count.clone())
    }
}

pub fn fetch_ties_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(FetchTiesUdf {
        signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
    })
}

const LIMIT: &str = "strata_limit";

/// strata_limit(item, clause, line, column, variable's line, variable's column): LIMIT's or
/// OFFSET's expression, which the planner asks about (vendor's limit_expr) with its place and its
/// first variable's. Never called.
#[derive(Debug, PartialEq, Eq, Hash)]
struct LimitUdf {
    signature: Signature,
}

impl ScalarUDFImpl for LimitUdf {
    fn name(&self) -> &str {
        LIMIT
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Int64)
    }

    /// Refused as transformLimitClause refuses it: of no assignment cast to bigint (42804, at
    /// the expression), then with a variable (42P10, at the variable).
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let (Some(item), Some(Some(ScalarValue::Utf8(Some(clause))))) =
            (args.arg_fields.first(), args.scalar_arguments.get(1))
        else {
            return datafusion::common::plan_err!("{LIMIT} takes an expression and its clause");
        };
        let value = args.scalar_arguments.first().copied().flatten();
        if let Arg::Typed(from) = field_arg(item, value)
            && !assignable(&from, &Type::INT8)
        {
            return Err(placed(
                Refusal::new(
                    "42804",
                    format!(
                        "argument of {clause} must be type bigint, not type {}",
                        name(&from)
                    ),
                ),
                place(&args, 2).map(Site::At),
            ));
        }
        if let Some(variable) = place(&args, 4) {
            return Err(placed(
                Refusal::new(
                    "42P10",
                    format!("argument of {clause} must not contain variables"),
                ),
                Some(Site::At(variable)),
            ));
        }
        Ok(Arc::new(Field::new(LIMIT, DataType::Int64, true)))
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        not_impl_err!("{LIMIT} only plans")
    }
}

pub fn limit_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(LimitUdf {
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

/// `plan` with each LIMIT and OFFSET that is not a constant computed, None where all are: a
/// subquery's value, or a number past bigint's whose cast fails. Postgres computes them once as
/// the query starts (recompute_limits); DataFusion's Limit takes constants only, and refuses the
/// others as unsupported. strata_limit made sure they read no column of the query.
pub async fn evaluated_limits(
    plan: &LogicalPlan,
    state: &SessionState,
) -> DfResult<Option<LogicalPlan>> {
    let mut exprs: Vec<Expr> = Vec::new();
    plan.apply_with_subqueries(|p| {
        if let LogicalPlan::Limit(limit) = p {
            let open = [&limit.skip, &limit.fetch].into_iter().flatten();
            exprs.extend(
                open.filter(|e| !matches!(e.as_ref(), Expr::Literal(..)))
                    .map(|e| e.as_ref().clone()),
            );
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if exprs.is_empty() {
        return Ok(None);
    }
    let mut values = Vec::with_capacity(exprs.len());
    for e in exprs {
        let one = LogicalPlanBuilder::empty(true)
            .project([e.clone()])?
            .build()?;
        let batches = DataFrame::new(state.clone(), one).collect().await?;
        let value = match batches.iter().find(|b| b.num_rows() > 0) {
            Some(batch) => ScalarValue::try_from_array(batch.column(0), 0)?,
            None => return Err(DataFusionError::Internal(format!("{e} gave no row"))),
        };
        values.push((e, Expr::Literal(value, None)));
    }
    let computed = |e: Option<Box<Expr>>| {
        e.map(|e| match values.iter().find(|(open, _)| *open == *e) {
            Some((_, value)) => Box::new(value.clone()),
            None => e,
        })
    };
    let plan = plan.clone().transform_up_with_subqueries(|p| match p {
        LogicalPlan::Limit(mut limit) => {
            limit.skip = computed(limit.skip);
            limit.fetch = computed(limit.fetch);
            Ok(Transformed::yes(LogicalPlan::Limit(limit)))
        }
        p => Ok(Transformed::no(p)),
    })?;
    Ok(Some(plan.data))
}

pub fn condition_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(ConditionUdf {
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

const UNKNOWN_ITEM: &str = "strata_unknown_item";

/// strata_unknown_item(parameter, id, line, column): an item of a SELECT that is a parameter no
/// context had typed (`SELECT $1`), of the type a later one gave it, which the planner asks about
/// as Postgres types the item text (vendor's unknown_items_typed). Never called.
#[derive(Debug, PartialEq, Eq, Hash)]
struct UnknownItemUdf {
    signature: Signature,
}

impl ScalarUDFImpl for UnknownItemUdf {
    fn name(&self) -> &str {
        UNKNOWN_ITEM
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Null)
    }

    /// Refused where the type is not text, as variable_coerce_param_hook refuses a parameter's
    /// second type, at the item: `inconsistent types deduced for parameter $1`.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let (Some(field), Some(Some(ScalarValue::Utf8(Some(id))))) =
            (args.arg_fields.first(), args.scalar_arguments.get(1))
        else {
            return datafusion::common::plan_err!("{UNKNOWN_ITEM} takes a parameter and its place");
        };
        if let Arg::Typed(ty) = field_arg(field, None)
            && ty != Type::TEXT
        {
            return Err(placed(
                Refusal::new(
                    "42P08",
                    format!("inconsistent types deduced for parameter {id}"),
                )
                .detail(format!("{} versus text", name(&ty))),
                place(&args, 2).map(Site::At),
            ));
        }
        Ok(Arc::new(Field::new(UNKNOWN_ITEM, DataType::Null, true)))
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        not_impl_err!("{UNKNOWN_ITEM} only plans")
    }
}

pub fn unknown_item_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(UnknownItemUdf {
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

const FUNCTION: &str = "strata_function";

/// The functions of "any" or anyelement whose result holds the text of an argument
/// (concat_internal's and datum_to_json's output function calls).
const LABELED: [&str; 9] = [
    "concat",
    "concat_ws",
    "format",
    "to_json",
    "to_jsonb",
    "json_build_object",
    "json_build_array",
    "jsonb_build_object",
    "jsonb_build_array",
];

/// strata_function(name, line, column, word, argument, …): a call of `name` as written, which the
/// planner asks about (vendor's resolved_call) with its arguments and the place of the name, or
/// of its first operand where `word`, its keyword, comes before it. Never called.
#[derive(Debug, PartialEq, Eq, Hash)]
struct FunctionUdf {
    signature: Signature,
}

impl ScalarUDFImpl for FunctionUdf {
    fn name(&self) -> &str {
        FUNCTION
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Null)
    }

    /// The types the call's arguments are cast to, as Postgres's function resolution finds them
    /// (procs.rs): a struct of one field for each argument, named by the type, empty to leave
    /// it, with the result's type in its metadata. Unknown literals are read as their
    /// parameter's type, others coerced to it (`ceil(real)` takes a double precision). Refused where Postgres finds no function, 42883, or no best one, 42725, at
    /// the name. Null leaves the call to DataFusion: a name Postgres has no function of but strata has
    /// (DATAFUSION_ONLY's are refused), or an
    /// argument of a type it has not (vector) or that is not known yet (a parameter).
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let Some(Some(ScalarValue::Utf8(Some(written)))) = args.scalar_arguments.first() else {
            return datafusion::common::plan_err!("{FUNCTION} takes a name and its arguments");
        };
        let leave = Ok(Arc::new(Field::new(FUNCTION, DataType::Null, true)));
        let unqualified = match written.strip_prefix("pg_catalog.") {
            Some(name) => name,
            None if written.contains('.') => return leave,
            None => written,
        };
        let denied = DATAFUSION_ONLY.contains(&unqualified);
        let mut inputs = Vec::new();
        let mut types = Vec::new();
        for k in 4..args.arg_fields.len() {
            let value = args.scalar_arguments.get(k).copied().flatten();
            match field_arg(&args.arg_fields[k], value) {
                Arg::Unknown => inputs.push(None),
                // NULL is of type unknown too.
                Arg::Untyped if value.is_some_and(ScalarValue::is_null) => inputs.push(None),
                Arg::Typed(ty) if crate::procs::known(ty.oid()) => {
                    inputs.push(Some(ty.oid()));
                    types.push(name(&ty));
                    continue;
                }
                Arg::Typed(ty) if denied => {
                    types.push(name(&ty));
                    continue;
                }
                // What has no type here but is not a literal is a subquery's NULL column, which
                // Postgres made text (resolveTargetListUnknowns).
                _ if denied => {
                    types.push("text".to_owned());
                    continue;
                }
                _ => return leave,
            }
            types.push("unknown".to_owned());
        }
        let mut resolution = crate::procs::resolve(unqualified, &inputs);
        // A call of a type's name of one argument that Postgres makes a cast to the type
        // (func_get_detail's FUNCDETAIL_COERCION, procs.rs): `text(1)`, `int4('1')`,
        // `timetz('12:00')`, `point('(1,2)')`: the argument cast to the type, which strata's
        // function of the name, where it has one (geo_ops.rs), returns as it is.
        let coercion = match inputs[..] {
            [input] => crate::procs::coercion(unqualified, input),
            _ => None,
        };
        if let Some(to) = coercion {
            resolution = crate::procs::Resolution::Found {
                params: vec![to],
                returns: to,
            };
        }
        let mut modified = None;
        if let Some(to) = date_time_function(unqualified) {
            use crate::procs::Resolution::Found;
            // The second argument is the type modifier, which strata's casts take of the type
            // only: a constant.
            if let Found { params, .. } = &resolution
                && params.len() == 2
            {
                let value = (args.scalar_arguments.get(5).copied().flatten())
                    .and_then(|v| v.cast_to(&DataType::Int64).ok());
                let Some(ScalarValue::Int64(Some(typmod))) = value else {
                    return Err(DataFusionError::External(Box::new(Refusal::new(
                        "0A000",
                        format!("strata: the type modifier of {written}() must be a constant"),
                    ))));
                };
                modified = date_time_typmod(&to, typmod)
                    .map_err(|r| DataFusionError::External(Box::new(r)))?;
            }
        }
        let (code, words, hint) = match resolution {
            crate::procs::Resolution::NoName if !denied => return leave,
            crate::procs::Resolution::Found { params, .. }
                if params
                    .iter()
                    .any(|&p| crate::procs::unresolved_polymorphic(p)) =>
            {
                return Err(placed(
                    Refusal::new(
                        "42804",
                        "could not determine polymorphic type because input has type unknown",
                    ),
                    None,
                ));
            }
            crate::procs::Resolution::Found { params, returns } => {
                // With a numeric[], a numeric or numeric[] of decimals is cast to numeric's text:
                // the array function's elements are of one Arrow type, and Postgres's result of a
                // numeric(p,s)[] is a numeric[] (`array_append` keeps 1.005).
                let arguments = &args.arg_fields[4..];
                let numeric_list = |f: &FieldRef| match f.data_type() {
                    DataType::List(item) => {
                        crate::pgtypes::is_numeric(item)
                            || matches!(item.data_type(), DataType::Decimal128(..))
                    }
                    _ => false,
                };
                let decimal = |f: &FieldRef| match f.data_type() {
                    DataType::List(item) => !crate::pgtypes::is_numeric(item),
                    _ => !crate::pgtypes::is_numeric(f),
                };
                let numeric_text = arguments.iter().any(numeric_list);
                let fields: Vec<Field> = (params.iter().zip(&inputs).zip(arguments))
                    .map(|((&param, &input), field)| {
                        let decimal = numeric_text
                            && [Type::NUMERIC.oid(), Type::NUMERIC_ARRAY.oid()].contains(&param)
                            && decimal(field);
                        // A bpchar passed as text or varchar is without its trailing spaces
                        // (`upper(c)`), as Postgres's implicit cast makes it; and to its own
                        // length (bpcharlen), which DataFusion's counts the spaces of.
                        let length =
                            matches!(unqualified, "length" | "char_length" | "character_length");
                        let bpchar_text = input == Some(Type::BPCHAR.oid())
                            && (length || [Type::TEXT.oid(), Type::VARCHAR.oid()].contains(&param));
                        // A "char" passed as text is its output (charout), `\300` past 127.
                        let char_text =
                            input == Some(Type::CHAR.oid()) && param == Type::TEXT.oid();
                        // An enum to a function that writes its argument's output (concat's
                        // and to_json's of "any" and anyelement): its label (enums.rs).
                        let enum_text = LABELED.contains(&unqualified)
                            && crate::enums::of_field(field).is_some();
                        // quote_literal(anyelement) and quote_nullable's are SQL functions of
                        // the argument cast to text (`quote_literal($1::text)`).
                        // Named so, the planner casts it as `x::text` is (vendor's
                        // resolved_call): `inet`'s text with its netmask.
                        // Resolved, its anyelement is the argument's type: not the text form's.
                        let cast_text = matches!(unqualified, "quote_literal" | "quote_nullable")
                            && param != Type::TEXT.oid();
                        // An enum[]'s, its labels (to_json's array of them).
                        let enum_list = LABELED.contains(&unqualified)
                            && matches!(
                                crate::pgtypes::typed_list(field),
                                Some(crate::types::Element::Enum { .. })
                            );
                        let to =
                            match bpchar_text || char_text || enum_text || cast_text || enum_list {
                                true if cast_text => Some("pg_catalog.text".to_owned()),
                                true if enum_list => Some("text[]".to_owned()),
                                true => Some("text".to_owned()),
                                false => (input != Some(param) || decimal)
                                    .then(|| cast_as(param))
                                    .flatten(),
                            };
                        let field = Field::new(to.unwrap_or_default(), DataType::Utf8, true);
                        // Postgres's "any", which gives an unknown Param no type (vendor's
                        // resolved_call refuses one there, 42P18).
                        match param == Type::ANY.oid() && !enum_text && !enum_list {
                            true => field.with_metadata([("any".to_owned(), String::new())].into()),
                            false => field,
                        }
                    })
                    .collect();
                // An unknown literal for a text[] of its own dimensions, which Postgres's array
                // holds any of and strata's type declares (`json_object('{{a,1},{b,2}}')`).
                let fields: Vec<Field> = (fields.into_iter().enumerate())
                    .map(|(n, field)| {
                        let literal = match args.scalar_arguments.get(4 + n) {
                            Some(Some(ScalarValue::Utf8(Some(text)))) if inputs[n].is_none() => {
                                text
                            }
                            _ => return field,
                        };
                        let ndims = literal
                            .trim_start()
                            .chars()
                            .take_while(|&c| c == '{')
                            .count();
                        match (field.name().as_str(), ndims) {
                            ("text[]", 2..) => Field::new(
                                format!("text{}", "[]".repeat(ndims)),
                                DataType::Utf8,
                                true,
                            ),
                            _ => field,
                        }
                    })
                    .collect();
                // Postgres's cast: the coercion, or the function of the type's name of one
                // argument returning it, which is the type's cast of the argument's (`text(inet)`,
                // `int4(numeric)`). Planned as the cast to the type of the name, quoted as
                // Postgres's own (`"bit"` of any length), where strata has no function of the
                // name (vendor's cast_call).
                let cast = (coercion.is_some()
                    || (inputs.len() == 1 && crate::procs::type_oid(unqualified) == Some(returns)))
                .then(|| ("cast".to_owned(), format!("\"{unqualified}\"")));
                // The coercion is the cast even where strata has a function of the name, which
                // need not take the argument (DataFusion's uuid()).
                let coerced = coercion.map(|_| ("coercion".to_owned(), String::new()));
                let returns =
                    (modified.or_else(|| cast_as(returns))).map(|ty| ("returns".to_owned(), ty));
                return Ok(Arc::new(
                    Field::new(FUNCTION, DataType::Struct(fields.into()), true)
                        .with_metadata(returns.into_iter().chain(cast).chain(coerced).collect()),
                ));
            }
            crate::procs::Resolution::NoName | crate::procs::Resolution::NoFunction => {
                ("42883", "does not exist", FUNCTION_HINT)
            }
            crate::procs::Resolution::NotUnique => ("42725", "is not unique", NOT_UNIQUE_HINT),
        };
        let site = place(&args, 1).map(|place| match args.scalar_arguments.get(3) {
            Some(Some(ScalarValue::Utf8(Some(word)))) if !word.is_empty() => {
                Site::Before(place, word.clone())
            }
            _ => Site::At(place),
        });
        Err(placed(
            Refusal::new(
                code,
                format!("function {written}({}) {words}", types.join(", ")),
            )
            .hint(hint),
            site,
        ))
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        not_impl_err!("{FUNCTION} only plans")
    }
}

/// The type Postgres's function of `name` is named for, of those strata plans as casts (vendor
/// function.rs): timetz(time), "time"(timestamp), "interval"(interval, int4) ….
fn date_time_function(name: &str) -> Option<Type> {
    Some(match name {
        "time" => Type::TIME,
        "timetz" => Type::TIMETZ,
        "timestamp" => Type::TIMESTAMP,
        "timestamptz" => Type::TIMESTAMPTZ,
        "interval" => Type::INTERVAL,
        _ => return None,
    })
}

/// `to` of the type modifier `typmod` as SQL writes it, which the function of (`to`, int4) casts
/// its argument to: None where it leaves the value as it is (a time's outside 0 to 6, -1);
/// refused as AdjustTimestampForTypmod and AdjustIntervalForTypmod refuse it.
fn date_time_typmod(to: &Type, typmod: i64) -> Result<Option<String>, Refusal> {
    let zone = match [Type::TIMETZ, Type::TIMESTAMPTZ].contains(to) {
        true => " with time zone",
        false => "",
    };
    let Ok(typmod) = i32::try_from(typmod) else {
        return Err(Refusal::new("22003", "integer out of range"));
    };
    match *to {
        Type::TIME | Type::TIMETZ => Ok((0..=6)
            .contains(&typmod)
            .then(|| format!("time({typmod}){zone}"))),
        Type::TIMESTAMP | Type::TIMESTAMPTZ => match typmod {
            -1 => Ok(None),
            0..=6 => Ok(Some(format!("timestamp({typmod}){zone}"))),
            _ => Err(Refusal::new(
                "22023",
                format!("timestamp({typmod}) precision must be between 0 and 6"),
            )),
        },
        _ if typmod < 0 => Ok(None),
        _ => {
            let typmod = i64::from(typmod);
            let fields = crate::pgcatalog::interval_fields(typmod);
            if fields.is_none() && typmod >> 16 != crate::datetime::field::ALL {
                return Err(Refusal::new(
                    "XX000",
                    format!("unrecognized interval typmod: {typmod}"),
                ));
            }
            let fields = fields.map_or(String::new(), |f| format!(" {}", f.to_lowercase()));
            match typmod & 0xffff {
                0xffff => Ok(Some(format!("interval{fields}"))),
                precision @ 0..=6 => Ok(Some(format!("interval{fields}({precision})"))),
                precision => Err(Refusal::new(
                    "22023",
                    format!("interval({precision}) precision must be between 0 and 6"),
                )),
            }
        }
    }
}

/// The type, as SQL writes it, an argument is cast to for a parameter of the type `param`. None
/// leaves it as it is: for a string parameter, which an unknown literal is already and which
/// strata's functions read the value of (to_char's pattern, date_trunc's field), and for a type
/// strata keeps otherwise (the reg types resolved before planning). A text[] is cast: an unknown
/// literal is its text (`json_object('{a,1}')`). An oid is, as oidin reads an unknown
/// (`array_append(oid[], '3')`, whose element DataFusion's function would not take as text).
fn cast_as(param: u32) -> Option<String> {
    if let Some(name) = crate::enums::cast_name(param) {
        return Some(name);
    }
    let ty = Type::from_oid(param)?;
    if let Some(sub) = crate::range::Sub::of_wire(&ty) {
        return Some(sub.name().to_owned());
    }
    if ty == Type::TEXT_ARRAY {
        return Some(name(&ty));
    }
    // ts_rank's and ts_rank_cd's weights, the catalog's only real[] parameters, read an unknown
    // literal's text themselves (tsfns.rs): a cast would refuse a multidimensional one as not
    // supported, where Postgres's getWeights refuses it as 2202E.
    if ty == Type::FLOAT4_ARRAY {
        return None;
    }
    let element = match ty.kind() {
        Kind::Array(element) => element.clone(),
        _ => ty.clone(),
    };
    matches!(
        element,
        Type::INT2
            | Type::INT4
            | Type::INT8
            | Type::FLOAT4
            | Type::FLOAT8
            | Type::NUMERIC
            | Type::BOOL
            | Type::DATE
            | Type::TIME
            | Type::TIMETZ
            | Type::TIMESTAMP
            | Type::TIMESTAMPTZ
            | Type::INTERVAL
            | Type::JSON
            | Type::JSONB
            | Type::XML
            | Type::BYTEA
            | Type::UUID
            | Type::MACADDR
            | Type::MACADDR8
            | Type::INET
            | Type::CIDR
            | Type::BIT
            | Type::VARBIT
            | Type::MONEY
            | Type::OID
            | Type::POINT
            | Type::LSEG
            | Type::LINE
            | Type::BOX
            | Type::PATH
            | Type::POLYGON
            | Type::CIRCLE
            | Type::TS_VECTOR
            | Type::TSQUERY
    )
    .then(|| match ty {
        // `bit` alone is bit(1), which would cut a bit varying passed to a bit's function
        // (`position(v in w)`); `"bit"` is of any length.
        Type::BIT => "\"bit\"".to_owned(),
        _ => name(&ty),
    })
}

pub fn function_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(FunctionUdf {
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

/// strata_argtypes: takes any arguments, of any types, so that a statement whose call no
/// function takes plans with it in the call's place. Never runs: explained only plans.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ArgTypes {
    signature: Signature,
}

impl ScalarUDFImpl for ArgTypes {
    fn name(&self) -> &str {
        ARGTYPES
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok(arg_types.to_vec())
    }

    /// Of no type, as the call it stands in for has none yet: the planner's checks of what it
    /// is an operand of (`nosuch(k) > 0`) leave it be.
    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Null)
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        not_impl_err!("{ARGTYPES} only plans")
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ArgTypesAgg {
    signature: Signature,
}

impl AggregateUDFImpl for ArgTypesAgg {
    fn name(&self) -> &str {
        ARGTYPES_AGG
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok(arg_types.to_vec())
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn state_fields(&self, _: StateFieldsArgs) -> DfResult<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            ARGTYPES_AGG,
            DataType::Utf8,
            true,
        ))])
    }

    fn accumulator(&self, _: AccumulatorArgs) -> DfResult<Box<dyn Accumulator>> {
        not_impl_err!("{ARGTYPES_AGG} only plans")
    }
}

pub fn argtypes() -> ScalarUDF {
    ScalarUDF::new_from_impl(ArgTypes {
        signature: Signature::user_defined(Volatility::Volatile),
    })
}

pub fn argtypes_agg() -> AggregateUDF {
    AggregateUDF::new_from_impl(ArgTypesAgg {
        signature: Signature::user_defined(Volatility::Volatile),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // Each of DataFusion's ways of saying a call has no function, and the call it names.
    #[test]
    fn reads_the_call_from_datafusions_words() {
        let function = |name: &str| Some(Call::Function(name.to_owned()));
        let binary = |op: &str| Some(Call::Binary(op.to_owned()));
        for (m, want) in [
            (
                "Invalid function 'nosuchfn'.\nDid you mean 'nosuch'?",
                function("nosuchfn"),
            ),
            (
                "Error during planning: Function 'lower' requires String, but received Int64 \
                 (DataType: Int64).. No function matches the given name and argument types \
                 'lower(Int64)'.",
                function("lower"),
            ),
            (
                "Error during planning: Failed to coerce arguments to satisfy a call to \
                 'array_length' function",
                function("array_length"),
            ),
            (
                "function date_trunc(Utf8, Int64) does not exist",
                function("date_trunc"),
            ),
            ("function to_char takes two arguments", function("to_char")),
            (
                "Cannot coerce arithmetic expression Timestamp(ns, \"UTC\") * Int64 to valid types",
                binary("*"),
            ),
            (
                "Cannot infer common argument type for comparison operation Int64 != Boolean",
                binary("<>"),
            ),
            (
                "Cannot infer common string type for string concat operation Int64 || Int64",
                binary("||"),
            ),
            (
                "There isn't a common type to coerce Utf8View and Int32 in LIKE expression",
                binary("LIKE"),
            ),
            (
                "Negation only supports numeric, interval and timestamp types",
                Some(Call::Minus),
            ),
            (
                "Cannot infer common argument type for comparison operation Int64 IS DISTINCT \
                 FROM Boolean",
                Some(Call::Not),
            ),
            (
                "Unexpected argument type to 'json_get_json' at position 2, expected string or \
                 int, got Decimal128(2, 1).",
                function("json_get_json"),
            ),
            ("division by zero", None),
        ] {
            assert_eq!(call_of(m), want, "{m}");
        }
    }
}
