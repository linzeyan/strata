//! jsonb's operators and functions (D35, D70). `->` and `->>`, and the json functions, are
//! datafusion-functions-json's; the rest of Postgres's operators are jsonb.rs's, as are equality
//! and grouping. Values are the text the leaves give them; the functions parse it where they run,
//! in the aggregator. The leaves never evaluate the crate's functions (table::leaf_sql), but run
//! the operators GIN indexes serve, `@>`, `<@`, `?`, `?|` and `?&`, as their own.

use std::borrow::Cow;
use std::sync::Arc;

use anyhow::Result;
use datafusion::arrow::array::{
    Array, ArrayBuilder, ArrayRef, AsArray, BooleanArray, Int32Array, Int64Array, ListArray,
    ListBuilder, StringArray, StringBuilder, StructArray,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, DataFusionError, Result as DfResult, ScalarValue};
use datafusion::execution::FunctionRegistry;
use datafusion::functions_aggregate::expr_fn::first_value;
use datafusion::logical_expr::expr::{
    Between, BinaryExpr, Cast, InList, ScalarFunction, WindowFunction,
};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    Accumulator, Aggregate, AggregateUDF, AggregateUDFImpl, ColumnarValue, Distinct, ExprSchemable,
    LogicalPlan, Operator, Projection, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl,
    Signature, SortExpr, TypeSignature, Volatility, WindowFunctionDefinition, lit, when,
};
use datafusion::logical_expr::{Expr, ScalarUDF};
use datafusion::optimizer::AnalyzerRule;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::BinaryOperator;
use datafusion_functions_json::udfs;

use crate::jsonb::{Jsonb, PathOp, Step};
use crate::server::Refusal;

/// Registers the json functions, and Postgres's operators ahead of the crate's own.
pub fn install(ctx: &SessionContext) -> Result<()> {
    let state = ctx.state_ref();
    let mut state = state.write();
    state.register_expr_planner(Arc::new(Operators))?;
    datafusion_functions_json::register_all(&mut *state)?;
    // Postgres's, of one argument, refusing what is not an object; the crate's takes a path and
    // gives NULL.
    state.deregister_udf("json_object_keys")?;
    for op in (JsonbOp::ALL.into_iter())
        .chain(JsonbOp::SETS)
        .chain(JsonbOp::OTHERS)
        .chain(JsonbOp::PATHS)
    {
        state.register_udf(Arc::new(op.udf()))?;
    }
    Ok(())
}

/// The rule that makes equality and grouping jsonb's, for the aggregator's session only. A worker
/// gets plans the rule has rewritten, and then optimized: there `CAST(j AS text) = '[]'` is
/// `j = '[]'`, which the rule would compare as jsonb.
pub fn install_rule(ctx: &SessionContext) {
    ctx.add_analyzer_rule(Arc::new(Rule));
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// A jsonb value: a jsonb column, what `->` and the operators return, a `::jsonb` cast. All are
/// Utf8 marked as Arrow's JSON extension type. DataFusion carries a field's metadata through
/// casts, so `j::text` is marked too; it is Utf8View (SQL's text types are,
/// map_string_types_to_utf8view), and `(j -> 'a')::int` Int32: only Utf8 is still jsonb.
pub fn is_jsonb(field: &Field) -> bool {
    field.extension_type_name() == Some("arrow.json") && *field.data_type() == DataType::Utf8
}

/// A function of datafusion-functions-json, or one of jsonb.rs's: all of them, and only them,
/// start so.
pub fn is_json_function(name: &str) -> bool {
    name.starts_with("json")
}

/// Those the leaves run as Postgres's own operators (vector::LeafDialect), which a GIN index on
/// the column serves: they compute there what they compute here.
const LEAF_OPERATORS: [&str; 5] = [
    "jsonb_contains",
    "jsonb_contained",
    "jsonb_exists",
    "jsonb_exists_any",
    "jsonb_exists_all",
];

/// Of the json functions, those the leaves may run: the operators, and jsonb_in as `::jsonb`.
pub fn runs_on_leaves(name: &str) -> bool {
    LEAF_OPERATORS.contains(&name) || name == "jsonb_in"
}

/// The operator a leaf runs for one of LEAF_OPERATORS.
pub fn leaf_operator_symbol(name: &str) -> Option<&'static str> {
    Some(match name {
        "jsonb_contains" => "@>",
        "jsonb_contained" => "<@",
        "jsonb_exists" => "?",
        "jsonb_exists_any" => "?|",
        "jsonb_exists_all" => "?&",
        _ => return None,
    })
}

/// The columns `expr` reads, but for a column one of LEAF_OPERATORS tests against values that
/// read no column: the leaves have the column's jsonb, and test it as here, so a jsonb column
/// (PgType::aggregator_only) read only so lets the expression run on the leaves. So too an enum
/// column compared with an enum value (enums::compares_keys).
pub fn columns_off_leaf_operators(expr: &Expr) -> Vec<&Column> {
    let mut columns = Vec::new();
    expr.apply(|e| {
        if let Expr::ScalarFunction(f) = e
            && LEAF_OPERATORS.contains(&f.func.name())
            && f.args
                .iter()
                .filter(|a| matches!(a, Expr::Column(_)))
                .count()
                == 1
            && f.args
                .iter()
                .all(|a| matches!(a, Expr::Column(_)) || a.column_refs().is_empty())
        {
            return Ok(TreeNodeRecursion::Jump);
        }
        if crate::enums::compares_keys(e) {
            return Ok(TreeNodeRecursion::Jump);
        }
        if let Expr::Column(c) = e {
            columns.push(c);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("the visitor does not fail");
    columns
}

/// Postgres's operators the crate plans otherwise or not at all. `->` would be json_get, whose
/// union result no client can be sent; Postgres's `->` returns jsonb, json_get_json's text of the
/// value. A text literal next to a jsonb value is one, as Postgres reads an unknown literal.
#[derive(Debug)]
struct Operators;

impl ExprPlanner for Operators {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> datafusion::error::Result<PlannerResult<RawBinaryExpr>> {
        crate::resolution::json_operator(&expr.op.to_string(), &expr.left, &expr.right, schema)?;
        let jsonb = |e: &Expr| jsonb(e, schema);
        let unknown = |e: &Expr| {
            matches!(
                e,
                Expr::Literal(ScalarValue::Utf8(_), _) | Expr::Placeholder(_)
            )
        };
        let (l, r) = (&expr.left, &expr.right);
        // A jsonpath, or an unknown literal read as one.
        let path = unknown(r) || is_jsonpath(r, schema);
        // jsonb with jsonb, either written as an unknown literal.
        let both = (jsonb(l) && (jsonb(r) || unknown(r))) || (unknown(l) && jsonb(r));
        // Of the types with these, only jsonb: Postgres reads an unknown literal as one.
        let left = jsonb(l) || unknown(l);
        let (op, symbol) = match &expr.op {
            BinaryOperator::Arrow => return Ok(PlannerResult::Planned(arrow(expr, "->", schema))),
            BinaryOperator::LongArrow => {
                return Ok(PlannerResult::Planned(arrow(expr, "->>", schema)));
            }
            BinaryOperator::Question if left => (JsonbOp::Exists, "?"),
            BinaryOperator::QuestionPipe if left => (JsonbOp::ExistsAny, "?|"),
            BinaryOperator::QuestionAnd if left => (JsonbOp::ExistsAll, "?&"),
            BinaryOperator::AtArrow if both => (JsonbOp::Contains, "@>"),
            BinaryOperator::ArrowAt if both => (JsonbOp::Contained, "<@"),
            BinaryOperator::HashArrow if jsonb(l) => (JsonbOp::Path, "#>"),
            BinaryOperator::HashLongArrow if jsonb(l) => (JsonbOp::PathText, "#>>"),
            BinaryOperator::HashArrow | BinaryOperator::HashLongArrow if is_json(l, schema) => {
                let (text, symbol) = match expr.op {
                    BinaryOperator::HashArrow => (false, "#>"),
                    _ => (true, "#>>"),
                };
                let name = format!("{} {symbol} {}", repr(&expr.left), repr(&expr.right));
                let document = JsonbOp::JsonRead.call(vec![expr.left]);
                return Ok(PlannerResult::Planned(
                    JsonbOp::JsonPath { text }
                        .call(vec![document, expr.right])
                        .alias(name),
                ));
            }
            BinaryOperator::HashMinus if jsonb(l) => (JsonbOp::DeletePath, "#-"),
            BinaryOperator::AtQuestion if left && path => (
                JsonbOp::Jsonpath {
                    func: PathFn::Exists,
                    op: true,
                    tz: false,
                },
                "@?",
            ),
            // An unknown literal with another is text's `@@` (tsfns.rs), whose string category
            // Postgres prefers.
            BinaryOperator::AtAt
                if (jsonb(l) && path) || (unknown(l) && is_jsonpath(r, schema)) =>
            {
                (
                    JsonbOp::Jsonpath {
                        func: PathFn::Match,
                        op: true,
                        tz: false,
                    },
                    "@@",
                )
            }
            // With text that is not a literal, `||` is text's (anynonarray || text).
            BinaryOperator::StringConcat if both => (JsonbOp::Concat, "||"),
            BinaryOperator::Minus if jsonb(l) => (JsonbOp::Delete, "-"),
            _ => return Ok(PlannerResult::Original(expr)),
        };
        // Named as written, `j @> '{}'`, as the crate names `->`: two operators in one SELECT then
        // have names of their own.
        let name = format!("{} {symbol} {}", repr(&expr.left), repr(&expr.right));
        Ok(PlannerResult::Planned(
            op.call(vec![expr.left, expr.right]).alias(name),
        ))
    }
}

/// Whether `e` is json: a json column, a cast to json, what json's operators return.
fn is_json(e: &Expr, schema: &DFSchema) -> bool {
    match e {
        Expr::Cast(Cast { field, .. }) => crate::pgtypes::is_json(field),
        e => e
            .unnamed_field(schema)
            .is_ok_and(|f| crate::pgtypes::is_json(&f)),
    }
}

/// Whether `e` is jsonpath: a jsonpath column, a cast to jsonpath.
fn is_jsonpath(e: &Expr, schema: &DFSchema) -> bool {
    match e {
        Expr::Cast(Cast { field, .. }) => crate::pgtypes::is_jsonpath(field),
        e => e
            .unnamed_field(schema)
            .is_ok_and(|f| crate::pgtypes::is_jsonpath(&f)),
    }
}

/// `->` and `->>`: json's as JsonGet, its value as written and json; jsonb's as the crate's
/// json_get_json and json_as_text.
fn arrow(expr: RawBinaryExpr, op: &str, schema: &DFSchema) -> Expr {
    let name = format!("{} {op} {}", repr(&expr.left), repr(&expr.right));
    // Postgres's operators read json's escapes, all of them.
    if is_json(&expr.left, schema) {
        let document = JsonbOp::JsonRead.call(vec![expr.left]);
        return JsonbOp::JsonGet { text: op == "->>" }
            .call(vec![document, expr.right])
            .alias(name);
    }
    // Postgres counts a negative index from the end of the array; the crate finds nothing.
    if let Expr::Literal(ScalarValue::Int64(Some(..0)), _) = &expr.right {
        return JsonbOp::FromEnd { text: op == "->>" }
            .call(vec![expr.left, expr.right])
            .alias(name);
    }
    let func = match op {
        "->" => udfs::json_get_json_udf(),
        _ => udfs::json_as_text_udf(),
    };
    // Postgres reads a scalar as an array of itself, `'"s"' -> 0` being `"s"`; the crate finds
    // nothing. A key finds nothing in the array either.
    let value = JsonbOp::Container.call(vec![expr.left]);
    let key = match expr.right {
        // Postgres's `jsonb -> int4`, a smallint cast to it; the crate takes Int64 only.
        right
            if matches!(
                right.get_type(schema),
                Ok(DataType::Int16 | DataType::Int32)
            ) =>
        {
            datafusion::logical_expr::cast(right, DataType::Int64)
        }
        // NULL, an unknown Postgres reads as text; the crate takes no Null.
        right if matches!(right.get_type(schema), Ok(DataType::Null)) => {
            datafusion::logical_expr::cast(right, DataType::Utf8)
        }
        right => right,
    };
    Expr::ScalarFunction(ScalarFunction {
        func,
        args: vec![value, key],
    })
    .alias(name)
}

pub(crate) fn repr(expr: &Expr) -> String {
    match expr {
        Expr::Column(column) => column.name.clone(),
        Expr::Alias(alias) => alias.name.clone(),
        Expr::Literal(ScalarValue::Utf8(Some(v)), _) => format!("'{v}'"),
        Expr::Literal(value, _) => value.to_string(),
        expr => expr.to_string(),
    }
}

/// jsonb.rs's functions, each as Postgres names the function behind its operator.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum JsonbOp {
    Contains,
    Contained,
    Exists,
    ExistsAny,
    ExistsAll,
    Path,
    PathText,
    Concat,
    Delete,
    /// jsonb_in, which `::jsonb` calls: checks and normalizes the text.
    In,
    /// The text equal jsonb values have alike (Jsonb::key), which equality and grouping compare.
    Key,
    /// Text in jsonb's order (Jsonb::order_key), or of a jsonb[] in array_cmp's (order_keys),
    /// which ORDER BY, `<` and GREATEST compare.
    Order,
    /// A jsonb[]'s list of its elements' Order, of which ANY and ALL take the least or greatest.
    ElementOrders,
    /// The text of a jsonb boolean or number, which a cast of jsonb to boolean or a number reads,
    /// of the type named by the second argument (Jsonb::cast_text).
    CastText,
    /// json_object_keys and jsonb_object_keys: a list of the keys, which names.rs unnests, as
    /// these set-returning functions return a row each.
    JsonKeys,
    JsonbKeys,
    /// A json value as the json functions read it, whose escapes Postgres reads, refusing a
    /// `\u0000` or a lone surrogate anywhere in it: the value unchanged.
    JsonRead,
    /// json_array_elements, json_each (`each`), their jsonb forms and the _text forms of all four
    /// (`text`): a list of their rows, which names.rs unnests, each a struct of the key (each's)
    /// and the value, json, jsonb or text: unnesting a list gives its elements' type without its
    /// marks, a struct's fields keep theirs.
    Set {
        json: bool,
        each: bool,
        text: bool,
    },
    /// jsonb's `->` and `->>` (`text`) of a negative index.
    FromEnd {
        text: bool,
    },
    /// A jsonb array or object unchanged, a scalar as the array of it.
    Container,
    /// json's `->` and `->>` (`text`): the value at a key or an index, as it is written.
    JsonGet {
        text: bool,
    },
    /// json's `#>` and `#>>` (`text`), the same along a text[] path.
    JsonPath {
        text: bool,
    },
    /// json_extract_path, jsonb_extract_path and their _text forms: `#>` and `#>>` along the
    /// path their VARIADIC arguments make.
    ExtractPath {
        json: bool,
        text: bool,
    },
    /// jsonb's `#-`, jsonb_delete_path.
    DeletePath,
    /// json_array_length and jsonb_array_length.
    ArrayLength {
        json: bool,
    },
    /// json_typeof and jsonb_typeof.
    Typeof {
        json: bool,
    },
    /// jsonb_set and jsonb_set_lax, of a create_missing and (lax's) a null_value_treatment
    /// argument or their defaults.
    JsonbSet {
        lax: bool,
    },
    /// jsonb_insert, of an insert_after argument or its default.
    JsonbInsert,
    /// json_strip_nulls and jsonb_strip_nulls.
    StripNulls {
        json: bool,
    },
    /// jsonb_pretty.
    Pretty,
    /// jsonb_path_query (a list of its rows, structs of the one field `value`, which names.rs
    /// unnests), jsonb_path_query_array, _first, _exists and _match, of a vars and a silent
    /// argument or their defaults; `@?` and `@@` (`op`), which have neither and are silent. The
    /// _tz forms (`tz`) convert datetimes between types with a zone and without.
    Jsonpath {
        func: PathFn,
        op: bool,
        tz: bool,
    },
}

/// What a jsonpath function makes of the items its path finds (jsonpath.rs).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum PathFn {
    Query,
    Array,
    First,
    Exists,
    Match,
}

impl JsonbOp {
    const ALL: [JsonbOp; 17] = [
        JsonbOp::Contains,
        JsonbOp::Contained,
        JsonbOp::Exists,
        JsonbOp::ExistsAny,
        JsonbOp::ExistsAll,
        JsonbOp::Path,
        JsonbOp::PathText,
        JsonbOp::Concat,
        JsonbOp::Delete,
        JsonbOp::In,
        JsonbOp::Key,
        JsonbOp::Order,
        JsonbOp::ElementOrders,
        JsonbOp::CastText,
        JsonbOp::JsonKeys,
        JsonbOp::JsonbKeys,
        JsonbOp::JsonRead,
    ];

    const OTHERS: [JsonbOp; 22] = [
        JsonbOp::FromEnd { text: false },
        JsonbOp::FromEnd { text: true },
        JsonbOp::Container,
        JsonbOp::JsonGet { text: false },
        JsonbOp::JsonGet { text: true },
        JsonbOp::JsonPath { text: false },
        JsonbOp::JsonPath { text: true },
        JsonbOp::ExtractPath {
            json: false,
            text: false,
        },
        JsonbOp::ExtractPath {
            json: false,
            text: true,
        },
        JsonbOp::ExtractPath {
            json: true,
            text: false,
        },
        JsonbOp::ExtractPath {
            json: true,
            text: true,
        },
        JsonbOp::DeletePath,
        JsonbOp::ArrayLength { json: false },
        JsonbOp::ArrayLength { json: true },
        JsonbOp::Typeof { json: false },
        JsonbOp::Typeof { json: true },
        JsonbOp::JsonbSet { lax: false },
        JsonbOp::JsonbSet { lax: true },
        JsonbOp::JsonbInsert,
        JsonbOp::StripNulls { json: false },
        JsonbOp::StripNulls { json: true },
        JsonbOp::Pretty,
    ];

    const SETS: [JsonbOp; 8] = [
        JsonbOp::Set {
            json: false,
            each: false,
            text: false,
        },
        JsonbOp::Set {
            json: false,
            each: false,
            text: true,
        },
        JsonbOp::Set {
            json: false,
            each: true,
            text: false,
        },
        JsonbOp::Set {
            json: false,
            each: true,
            text: true,
        },
        JsonbOp::Set {
            json: true,
            each: false,
            text: false,
        },
        JsonbOp::Set {
            json: true,
            each: false,
            text: true,
        },
        JsonbOp::Set {
            json: true,
            each: true,
            text: false,
        },
        JsonbOp::Set {
            json: true,
            each: true,
            text: true,
        },
    ];

    const PATHS: [JsonbOp; 12] = {
        const fn path(func: PathFn, op: bool, tz: bool) -> JsonbOp {
            JsonbOp::Jsonpath { func, op, tz }
        }
        use PathFn::*;
        [
            path(Query, false, false),
            path(Array, false, false),
            path(First, false, false),
            path(Exists, false, false),
            path(Match, false, false),
            path(Query, false, true),
            path(Array, false, true),
            path(First, false, true),
            path(Exists, false, true),
            path(Match, false, true),
            path(Exists, true, false),
            path(Match, true, false),
        ]
    };

    fn udf(self) -> ScalarUDF {
        let args = match self {
            JsonbOp::In
            | JsonbOp::Key
            | JsonbOp::Order
            | JsonbOp::ElementOrders
            | JsonbOp::JsonKeys
            | JsonbOp::JsonbKeys
            | JsonbOp::JsonRead
            | JsonbOp::Container
            | JsonbOp::Set { .. }
            | JsonbOp::ArrayLength { .. }
            | JsonbOp::Typeof { .. }
            | JsonbOp::StripNulls { .. }
            | JsonbOp::Pretty => 1,
            _ => 2,
        };
        // Postgres's defaults of the trailing arguments, which resolution does not fill in.
        let optional = |counts: &[usize]| {
            Signature::one_of(
                counts.iter().map(|&n| TypeSignature::Any(n)).collect(),
                Volatility::Immutable,
            )
        };
        let signature = match self {
            JsonbOp::ExtractPath { .. } => Signature::variadic_any(Volatility::Immutable),
            JsonbOp::JsonbSet { lax: false } | JsonbOp::JsonbInsert => optional(&[3, 4]),
            JsonbOp::JsonbSet { lax: true } => optional(&[3, 4, 5]),
            // Volatile, though Postgres's are not: Postgres evaluates a set-returning function
            // only as it reads its rows, never while it plans, so a statement that reads none
            // (WHERE false, LIMIT 0) raises none of its WARNINGs. DataFusion folds any other call
            // of constants.
            JsonbOp::Jsonpath {
                func: PathFn::Query,
                op: false,
                ..
            } => Signature::one_of(
                (2..=4).map(TypeSignature::Any).collect(),
                Volatility::Volatile,
            ),
            // Stable, as Postgres's: they read the session's zone.
            JsonbOp::Jsonpath {
                op: false,
                tz: true,
                ..
            } => Signature::one_of(
                (2..=4).map(TypeSignature::Any).collect(),
                Volatility::Stable,
            ),
            JsonbOp::Jsonpath { op: false, .. } => optional(&[2, 3, 4]),
            _ => Signature::any(args, Volatility::Immutable),
        };
        ScalarUDF::new_from_impl(JsonbFn {
            op: self,
            signature,
        })
    }

    fn call(self, args: Vec<Expr>) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(self.udf()), args))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct JsonbFn {
    op: JsonbOp,
    signature: Signature,
}

/// json's `->` key: a key, or an index.
enum Key {
    Key(String),
    Index(i64),
}

/// What json's `->`, `#>` and json_extract_path find, as `->>` gives it where `text`.
fn json_found(document: &str, steps: &[Step], text: bool) -> DfResult<Option<String>> {
    let found = crate::jsonb::json_at(document, steps).map_err(refusal)?;
    match (found, text) {
        (Some(found), true) => crate::jsonb::json_text(found).map_err(refusal),
        (found, _) => Ok(found),
    }
}

/// The rows of an argument; one row for a scalar, which every row takes.
struct Rows<T>(Vec<Option<T>>);

impl<T> Rows<T> {
    fn get(&self, row: usize) -> Option<&T> {
        self.0[if self.0.len() == 1 { 0 } else { row }].as_ref()
    }
}

fn texts(array: &ArrayRef) -> DfResult<Vec<Option<String>>> {
    let text = cast(array, &DataType::Utf8)?;
    Ok(text
        .as_string::<i32>()
        .iter()
        .map(|t| t.map(str::to_owned))
        .collect())
}

/// A jsonb[]'s keys: a list of the same shape, each element's Jsonb::key, as array_eq compares
/// the elements with jsonb_eq, or its Order (`order`).
fn list_keys(array: &ArrayRef, order: bool) -> DfResult<ArrayRef> {
    let DataType::List(_) = array.data_type() else {
        return Ok(Arc::new(
            (values(array)?.0.into_iter())
                .map(|v| {
                    v.map(|v| match order {
                        true => order_text(&v.order_key()),
                        false => v.key(),
                    })
                })
                .collect::<StringArray>(),
        ));
    };
    let lists = array.as_list::<i32>();
    let keys = list_keys(lists.values(), order)?;
    Ok(Arc::new(ListArray::try_new(
        Arc::new(Field::new_list_field(keys.data_type().clone(), true)),
        lists.offsets().clone(),
        keys,
        lists.nulls().cloned(),
    )?))
}

/// jsonb_strata_order: each jsonb's order key, or each jsonb[]'s (array_order_keys).
fn order_keys(array: &ArrayRef) -> DfResult<ArrayRef> {
    let keys: Vec<Option<Vec<u8>>> = match array.data_type() {
        DataType::List(_) => array_order_keys(array.as_list::<i32>())?,
        _ => (values(array)?.0.into_iter())
            .map(|v| v.map(|v| v.order_key()))
            .collect(),
    };
    Ok(Arc::new(
        (keys.into_iter())
            .map(|k| k.map(|k| order_text(&k)))
            .collect::<StringArray>(),
    ))
}

/// Bytes as text that sorts as they do, each byte the character of its code point, whose UTF-8
/// sorts by code point: a window's RANGE frame sorts by text, not by bytes (Binary).
fn order_text(bytes: &[u8]) -> String {
    bytes.iter().map(|&b| char::from(b)).collect()
}

fn values(array: &ArrayRef) -> DfResult<Rows<Jsonb>> {
    Ok(Rows(
        texts(array)?
            .into_iter()
            .map(|t| t.map(|t| Jsonb::parse(&t)).transpose().map_err(refusal))
            .collect::<DfResult<_>>()?,
    ))
}

/// A text[]: an array, or an unknown literal's text as array_in reads it.
fn text_arrays(array: &ArrayRef) -> DfResult<Rows<Vec<Option<String>>>> {
    Ok(Rows(match array.data_type() {
        DataType::List(_) => {
            let lists = array.as_list::<i32>();
            (0..lists.len())
                .map(|i| {
                    lists
                        .is_valid(i)
                        .then(|| texts(&lists.value(i)))
                        .transpose()
                })
                .collect::<DfResult<_>>()?
        }
        _ => texts(array)?
            .into_iter()
            .map(|t| {
                t.map(|t| crate::pgtypes::parse_array(&t))
                    .transpose()
                    .map_err(refusal)
            })
            .collect::<DfResult<_>>()?,
    }))
}

/// A jsonpath argument: a jsonpath's text, or an unknown literal's, which jsonpath_in reads.
fn paths(array: &ArrayRef) -> DfResult<Rows<crate::jsonpath::JsonPath>> {
    Ok(Rows(
        texts(array)?
            .into_iter()
            .map(|t| {
                t.map(|t| crate::jsonpath::JsonPath::parse(&t).map_err(|e| e.literal(&t)))
                    .transpose()
                    .map_err(refusal)
            })
            .collect::<DfResult<_>>()?,
    ))
}

/// `-`'s right side: a key, keys, or an index.
enum Doomed {
    Keys(Vec<Option<String>>),
    Index(i64),
}

fn doomed(array: &ArrayRef) -> DfResult<Rows<Doomed>> {
    Ok(match array.data_type() {
        ty if ty.is_integer() => {
            let ints = cast(array, &DataType::Int64)?;
            let ints: &Int64Array = ints.as_primitive();
            Rows(ints.iter().map(|i| i.map(Doomed::Index)).collect())
        }
        DataType::List(_) => Rows(
            text_arrays(array)?
                .0
                .into_iter()
                .map(|k| k.map(Doomed::Keys))
                .collect(),
        ),
        _ => Rows(
            texts(array)?
                .into_iter()
                .map(|k| k.map(|k| Doomed::Keys(vec![Some(k)])))
                .collect(),
        ),
    })
}

impl ScalarUDFImpl for JsonbFn {
    fn name(&self) -> &str {
        match self.op {
            JsonbOp::Contains => "jsonb_contains",
            JsonbOp::Contained => "jsonb_contained",
            JsonbOp::Exists => "jsonb_exists",
            JsonbOp::ExistsAny => "jsonb_exists_any",
            JsonbOp::ExistsAll => "jsonb_exists_all",
            JsonbOp::Path => "jsonb_extract_path_op",
            JsonbOp::PathText => "jsonb_extract_path_text_op",
            JsonbOp::Concat => "jsonb_concat",
            JsonbOp::Delete => "jsonb_delete",
            JsonbOp::In => "jsonb_in",
            JsonbOp::Key => "jsonb_strata_key",
            JsonbOp::Order => "jsonb_strata_order",
            JsonbOp::ElementOrders => "jsonb_strata_element_orders",
            JsonbOp::CastText => "jsonb_strata_cast_text",
            JsonbOp::JsonKeys => "json_object_keys",
            JsonbOp::JsonbKeys => "jsonb_object_keys",
            JsonbOp::JsonRead => "json_strata_read",
            JsonbOp::Container => "jsonb_strata_container",
            JsonbOp::FromEnd { text: false } => "jsonb_strata_from_end",
            JsonbOp::FromEnd { text: true } => "jsonb_strata_from_end_text",
            JsonbOp::Set { json, each, text } => match (json, each, text) {
                (false, false, false) => "jsonb_array_elements",
                (false, false, true) => "jsonb_array_elements_text",
                (false, true, false) => "jsonb_each",
                (false, true, true) => "jsonb_each_text",
                (true, false, false) => "json_array_elements",
                (true, false, true) => "json_array_elements_text",
                (true, true, false) => "json_each",
                (true, true, true) => "json_each_text",
            },
            JsonbOp::JsonGet { text: false } => "json_strata_get",
            JsonbOp::JsonGet { text: true } => "json_strata_get_text",
            JsonbOp::JsonPath { text: false } => "json_extract_path_op",
            JsonbOp::JsonPath { text: true } => "json_extract_path_text_op",
            JsonbOp::ExtractPath { json, text } => match (json, text) {
                (false, false) => "jsonb_extract_path",
                (false, true) => "jsonb_extract_path_text",
                (true, false) => "json_extract_path",
                (true, true) => "json_extract_path_text",
            },
            JsonbOp::DeletePath => "jsonb_delete_path",
            JsonbOp::ArrayLength { json: false } => "jsonb_array_length",
            JsonbOp::ArrayLength { json: true } => "json_array_length",
            JsonbOp::Typeof { json: false } => "jsonb_typeof",
            JsonbOp::Typeof { json: true } => "json_typeof",
            JsonbOp::JsonbSet { lax: false } => "jsonb_set",
            JsonbOp::JsonbSet { lax: true } => "jsonb_set_lax",
            JsonbOp::JsonbInsert => "jsonb_insert",
            JsonbOp::StripNulls { json: false } => "jsonb_strip_nulls",
            JsonbOp::StripNulls { json: true } => "json_strip_nulls",
            JsonbOp::Pretty => "jsonb_pretty",
            JsonbOp::Jsonpath {
                func,
                op: false,
                tz: false,
            } => match func {
                PathFn::Query => "jsonb_path_query",
                PathFn::Array => "jsonb_path_query_array",
                PathFn::First => "jsonb_path_query_first",
                PathFn::Exists => "jsonb_path_exists",
                PathFn::Match => "jsonb_path_match",
            },
            JsonbOp::Jsonpath {
                func,
                op: false,
                tz: true,
            } => match func {
                PathFn::Query => "jsonb_path_query_tz",
                PathFn::Array => "jsonb_path_query_array_tz",
                PathFn::First => "jsonb_path_query_first_tz",
                PathFn::Exists => "jsonb_path_exists_tz",
                PathFn::Match => "jsonb_path_match_tz",
            },
            JsonbOp::Jsonpath { func, op: true, .. } => match func {
                PathFn::Exists => "jsonb_path_exists_opr",
                _ => "jsonb_path_match_opr",
            },
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        datafusion::common::internal_err!("return_field_from_args is used instead")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        if matches!(
            self.op,
            JsonbOp::Key | JsonbOp::ElementOrders | JsonbOp::CastText
        ) && let Some(list) = args.arg_fields.first()
            && let DataType::List(_) = list.data_type()
        {
            return Ok(Arc::new(Field::new(
                self.name(),
                list.data_type().clone(),
                true,
            )));
        }
        let field = Field::new(self.name(), self.data_type(), true);
        Ok(Arc::new(match self.op {
            JsonbOp::Path
            | JsonbOp::Concat
            | JsonbOp::Delete
            | JsonbOp::In
            | JsonbOp::DeletePath
            | JsonbOp::JsonbSet { .. }
            | JsonbOp::JsonbInsert
            | JsonbOp::Container
            | JsonbOp::FromEnd { text: false }
            | JsonbOp::StripNulls { json: false }
            | JsonbOp::Jsonpath {
                func: PathFn::Array | PathFn::First,
                ..
            }
            | JsonbOp::ExtractPath {
                json: false,
                text: false,
            } => field.with_metadata(datafusion_functions_json::json_field_metadata()),
            JsonbOp::JsonGet { text: false }
            | JsonbOp::StripNulls { json: true }
            | JsonbOp::JsonPath { text: false }
            | JsonbOp::ExtractPath {
                json: true,
                text: false,
            } => crate::pgtypes::mark(field, crate::types::PgType::Json),
            _ => field,
        }))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        // A set-returning call of constants still runs once per row, as Postgres's does, each
        // raising its WARNINGs.
        let set_returning = matches!(
            self.op,
            JsonbOp::Jsonpath {
                func: PathFn::Query,
                op: false,
                ..
            }
        );
        let scalar = !set_returning
            && args
                .args
                .iter()
                .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let arrays = args
            .args
            .iter()
            .map(|a| match a {
                ColumnarValue::Scalar(s) => s.to_array_of_size(1),
                ColumnarValue::Array(a) => Ok(a.clone()),
            })
            .collect::<DfResult<Vec<_>>>()?;
        let output: ArrayRef = match self.op {
            JsonbOp::Contains | JsonbOp::Contained => {
                let (a, b) = (values(&arrays[0])?, values(&arrays[1])?);
                let (a, b) = match self.op {
                    JsonbOp::Contains => (a, b),
                    _ => (b, a),
                };
                Arc::new(
                    (0..rows)
                        .map(|i| Some(a.get(i)?.contains(b.get(i)?)))
                        .collect::<BooleanArray>(),
                )
            }
            JsonbOp::Exists => {
                let (a, keys) = (values(&arrays[0])?, Rows(texts(&arrays[1])?));
                Arc::new(
                    (0..rows)
                        .map(|i| Some(a.get(i)?.exists(keys.get(i)?)))
                        .collect::<BooleanArray>(),
                )
            }
            JsonbOp::ExistsAny | JsonbOp::ExistsAll => {
                let (a, keys) = (values(&arrays[0])?, text_arrays(&arrays[1])?);
                let all = self.op == JsonbOp::ExistsAll;
                Arc::new(
                    (0..rows)
                        .map(|i| {
                            let (a, keys) = (a.get(i)?, keys.get(i)?);
                            // NULL keys are skipped: `?&` of none is true, `?|` of none false.
                            let mut found = keys.iter().flatten().map(|k| a.exists(k));
                            Some(if all {
                                found.all(|f| f)
                            } else {
                                found.any(|f| f)
                            })
                        })
                        .collect::<BooleanArray>(),
                )
            }
            JsonbOp::Path | JsonbOp::PathText => {
                let (a, paths) = (values(&arrays[0])?, text_arrays(&arrays[1])?);
                let text = self.op == JsonbOp::PathText;
                Arc::new(
                    (0..rows)
                        .map(|i| {
                            let found = a.get(i)?.path(paths.get(i)?)?;
                            if text {
                                found.as_text()
                            } else {
                                Some(found.to_text())
                            }
                        })
                        .collect::<StringArray>(),
                )
            }
            JsonbOp::Concat => {
                let (a, b) = (values(&arrays[0])?, values(&arrays[1])?);
                Arc::new(
                    (0..rows)
                        .map(|i| Some(a.get(i)?.clone().concat(b.get(i)?.clone()).to_text()))
                        .collect::<StringArray>(),
                )
            }
            JsonbOp::Delete => {
                let (a, doomed) = (values(&arrays[0])?, doomed(&arrays[1])?);
                let mut out = StringBuilder::with_capacity(rows, rows * 16);
                for i in 0..rows {
                    let (Some(a), Some(d)) = (a.get(i), doomed.get(i)) else {
                        out.append_null();
                        continue;
                    };
                    let left = match d {
                        Doomed::Keys(keys) => a.clone().delete_keys(keys),
                        Doomed::Index(index) => a.clone().delete_index(*index),
                    };
                    out.append_value(left.map_err(refusal)?.to_text());
                }
                Arc::new(out.finish())
            }
            JsonbOp::Key if matches!(arrays[0].data_type(), DataType::List(_)) => {
                list_keys(&arrays[0], false)?
            }
            JsonbOp::Order => order_keys(&arrays[0])?,
            JsonbOp::ElementOrders => list_keys(&arrays[0], true)?,
            // A jsonb[]'s elements each, of any dimensions, as Postgres's array_map casts them.
            JsonbOp::CastText if matches!(arrays[0].data_type(), DataType::List(_)) => {
                let ty = Rows(texts(&arrays[1])?).get(0).cloned();
                crate::multidim::map_elements(&arrays[0], &|elements| {
                    let a = values(elements)?;
                    let mut out = StringBuilder::with_capacity(elements.len(), elements.len() * 8);
                    for i in 0..elements.len() {
                        match (a.get(i), &ty) {
                            (Some(a), Some(ty)) => {
                                out.append_value(a.cast_text(ty.as_str()).map_err(refusal)?)
                            }
                            _ => out.append_null(),
                        }
                    }
                    Ok(cast(&out.finish(), elements.data_type())?)
                })?
            }
            JsonbOp::CastText => {
                let (a, types) = (values(&arrays[0])?, Rows(texts(&arrays[1])?));
                let mut out = StringBuilder::with_capacity(rows, rows * 8);
                for i in 0..rows {
                    match (a.get(i), types.get(i)) {
                        (Some(a), Some(ty)) => out.append_value(a.cast_text(ty).map_err(refusal)?),
                        _ => out.append_null(),
                    }
                }
                Arc::new(out.finish())
            }
            JsonbOp::In | JsonbOp::Key => {
                let a = values(&arrays[0])?;
                let key = self.op == JsonbOp::Key;
                Arc::new(
                    (0..rows)
                        .map(|i| {
                            let a = a.get(i)?;
                            Some(if key { a.key() } else { a.to_text() })
                        })
                        .collect::<StringArray>(),
                )
            }
            JsonbOp::Container => {
                let values = cast(&arrays[0], &DataType::Utf8)?;
                let values = values.as_string::<i32>();
                let scalar = |v: &str| !v.starts_with(['[', '{']);
                match values.iter().flatten().any(scalar) {
                    false => Arc::new(values.clone()),
                    true => Arc::new(
                        (values.iter())
                            .map(|v| {
                                v.map(|v| match scalar(v) {
                                    true => Cow::Owned(format!("[{v}]")),
                                    false => Cow::Borrowed(v),
                                })
                            })
                            .collect::<StringArray>(),
                    ),
                }
            }
            JsonbOp::FromEnd { text } => {
                let documents = values(&arrays[0])?;
                let indexes = cast(&arrays[1], &DataType::Int64)?;
                let indexes: &Int64Array = indexes.as_primitive();
                let indexes = Rows(indexes.iter().collect());
                Arc::new(
                    (0..rows)
                        .map(|i| {
                            let found = documents.get(i)?.nth_from_end(*indexes.get(i)?)?;
                            match text {
                                true => found.as_text(),
                                false => Some(found.to_text()),
                            }
                        })
                        .collect::<StringArray>(),
                )
            }
            JsonbOp::JsonRead => {
                for text in texts(&arrays[0])?.into_iter().flatten() {
                    Jsonb::parse_json(&text).map_err(refusal)?;
                }
                cast(&arrays[0], &DataType::Utf8)?
            }
            JsonbOp::JsonKeys | JsonbOp::JsonbKeys => {
                let mut out = ListBuilder::new(StringBuilder::new());
                for text in texts(&arrays[0])? {
                    let Some(text) = text else {
                        out.append_null();
                        continue;
                    };
                    let value = match self.op {
                        JsonbOp::JsonKeys => Jsonb::parse_json(&text),
                        _ => Jsonb::parse(&text),
                    };
                    let keys = value.and_then(|v| v.object_keys(self.name()));
                    for key in keys.map_err(refusal)? {
                        out.values().append_value(key);
                    }
                    out.append(true);
                }
                Arc::new(out.finish())
            }
            JsonbOp::Set { json, each, text } => {
                let mut offsets = vec![0i32];
                let (mut keys, mut values) = (StringBuilder::new(), StringBuilder::new());
                // A NULL argument's rows are none, an empty list: unnest gives no rows for a
                // NULL list either.
                for value in texts(&arrays[0])? {
                    if let Some(value) = value {
                        let set_rows = match json {
                            true => Jsonb::json_set_rows(&value, self.name(), each, text),
                            false => Jsonb::parse(&value)
                                .and_then(|v| v.set_rows(self.name(), each, text)),
                        };
                        for (key, value) in set_rows.map_err(refusal)? {
                            keys.append_value(key);
                            values.append_option(value);
                        }
                    }
                    offsets.push(
                        i32::try_from(keys.len())
                            .map_err(|e| DataFusionError::External(Box::new(e)))?,
                    );
                }
                let DataType::List(item) = self.data_type() else {
                    unreachable!("a set-returning function's type is a list");
                };
                let DataType::Struct(fields) = item.data_type() else {
                    unreachable!("a set-returning function's rows are structs");
                };
                let mut columns: Vec<ArrayRef> = vec![Arc::new(values.finish())];
                if each {
                    columns.insert(0, Arc::new(keys.finish()));
                }
                let structs = StructArray::try_new(fields.clone(), columns, None)?;
                Arc::new(ListArray::try_new(
                    item,
                    OffsetBuffer::new(offsets.into()),
                    Arc::new(structs),
                    None,
                )?)
            }
            JsonbOp::JsonGet { text } => {
                let documents = Rows(texts(&arrays[0])?);
                let keys = match arrays[1].data_type().is_integer() {
                    true => {
                        let ints = cast(&arrays[1], &DataType::Int64)?;
                        let ints: &Int64Array = ints.as_primitive();
                        Rows(ints.iter().map(|i| i.map(Key::Index)).collect())
                    }
                    false => Rows(
                        texts(&arrays[1])?
                            .into_iter()
                            .map(|k| k.map(Key::Key))
                            .collect(),
                    ),
                };
                let mut out = StringBuilder::new();
                for i in 0..rows {
                    let (Some(document), Some(key)) = (documents.get(i), keys.get(i)) else {
                        out.append_null();
                        continue;
                    };
                    let step = match key {
                        Key::Key(key) => Step::Key(key),
                        Key::Index(index) => Step::Index(*index),
                    };
                    out.append_option(json_found(document, &[step], text)?);
                }
                Arc::new(out.finish())
            }
            JsonbOp::JsonPath { .. } | JsonbOp::ExtractPath { .. } => {
                let (json, text) = match self.op {
                    JsonbOp::JsonPath { text } => (true, text),
                    JsonbOp::ExtractPath { json, text } => (json, text),
                    _ => unreachable!("matched above"),
                };
                let documents = Rows(texts(&arrays[0])?);
                let paths = match self.op {
                    JsonbOp::JsonPath { .. } => text_arrays(&arrays[1])?,
                    // The VARIADIC arguments, each row's path.
                    _ => {
                        let steps = (arrays[1..].iter())
                            .map(|a| Ok(Rows(texts(a)?)))
                            .collect::<DfResult<Vec<_>>>()?;
                        Rows(
                            (0..rows)
                                .map(|i| Some(steps.iter().map(|s| s.get(i).cloned()).collect()))
                                .collect(),
                        )
                    }
                };
                let mut out = StringBuilder::new();
                for i in 0..rows {
                    let (Some(document), Some(path)) = (documents.get(i), paths.get(i)) else {
                        out.append_null();
                        continue;
                    };
                    if !json {
                        let value = Jsonb::parse(document).map_err(refusal)?;
                        out.append_option(value.path(path).and_then(|found| match text {
                            true => found.as_text(),
                            false => Some(found.to_text()),
                        }));
                        continue;
                    }
                    // A NULL step finds nothing.
                    let Some(steps) = (path.iter())
                        .map(|s| s.as_deref().map(Step::Either))
                        .collect::<Option<Vec<_>>>()
                    else {
                        out.append_null();
                        continue;
                    };
                    out.append_option(json_found(document, &steps, text)?);
                }
                Arc::new(out.finish())
            }
            JsonbOp::DeletePath => {
                let (a, paths) = (values(&arrays[0])?, text_arrays(&arrays[1])?);
                let mut out = StringBuilder::new();
                for i in 0..rows {
                    let (Some(a), Some(path)) = (a.get(i), paths.get(i)) else {
                        out.append_null();
                        continue;
                    };
                    let deleted = a.clone().set_path(path, PathOp::Delete);
                    out.append_value(deleted.map_err(refusal)?.to_text());
                }
                Arc::new(out.finish())
            }
            JsonbOp::JsonbSet { .. } | JsonbOp::JsonbInsert => {
                let (a, paths) = (values(&arrays[0])?, text_arrays(&arrays[1])?);
                let new = values(&arrays[2])?;
                // create_missing's and insert_after's defaults.
                let flags = match arrays.get(3) {
                    Some(flags) => Rows(
                        cast(flags, &DataType::Boolean)?
                            .as_boolean()
                            .iter()
                            .collect(),
                    ),
                    None => Rows(vec![Some(self.op != JsonbOp::JsonbInsert)]),
                };
                let treatments = match arrays.get(4) {
                    Some(treatments) => Rows(texts(treatments)?),
                    None => Rows(vec![Some("use_json_null".to_owned())]),
                };
                let mut out = StringBuilder::new();
                for i in 0..rows {
                    let (Some(a), Some(path), Some(&flag)) = (a.get(i), paths.get(i), flags.get(i))
                    else {
                        out.append_null();
                        continue;
                    };
                    let op = match (self.op, new.get(i)) {
                        (JsonbOp::JsonbInsert, Some(value)) => {
                            PathOp::Insert { value, after: flag }
                        }
                        (JsonbOp::JsonbSet { lax: true }, value) => {
                            match lax_op(value, treatments.get(i), flag)? {
                                Lax::Op(op) => op,
                                Lax::Target => {
                                    out.append_value(a.to_text());
                                    continue;
                                }
                            }
                        }
                        (_, Some(value)) => PathOp::Set {
                            value,
                            create: flag,
                        },
                        (_, None) => {
                            out.append_null();
                            continue;
                        }
                    };
                    out.append_value(a.clone().set_path(path, op).map_err(refusal)?.to_text());
                }
                Arc::new(out.finish())
            }
            JsonbOp::StripNulls { json } => Arc::new(
                (texts(&arrays[0])?.into_iter())
                    .map(|t| {
                        t.map(|t| match json {
                            true => crate::jsonb::json_strip_nulls(&t),
                            false => Jsonb::parse(&t).map(|v| v.strip_nulls().to_text()),
                        })
                        .transpose()
                        .map_err(refusal)
                    })
                    .collect::<DfResult<StringArray>>()?,
            ),
            JsonbOp::Pretty => Arc::new(
                (texts(&arrays[0])?.into_iter())
                    .map(|t| t.map(|t| Jsonb::parse(&t).map(|v| v.pretty())).transpose())
                    .collect::<Result<StringArray, _>>()
                    .map_err(refusal)?,
            ),
            JsonbOp::ArrayLength { json } => Arc::new(
                (texts(&arrays[0])?.into_iter())
                    .map(|t| {
                        t.map(|t| match json {
                            true => crate::jsonb::json_array_length(&t),
                            false => Jsonb::parse(&t).and_then(|v| v.array_length()),
                        })
                        .transpose()
                        .map(|n| n.map(|n| n as i32))
                        .map_err(refusal)
                    })
                    .collect::<DfResult<Int32Array>>()?,
            ),
            JsonbOp::Jsonpath { func, op, tz } => {
                let (targets, paths) = (values(&arrays[0])?, paths(&arrays[1])?);
                let zone = crate::jsonpath::Zone {
                    zone: crate::datetime::Context::of(&args.config_options).zone,
                    use_tz: tz,
                };
                // `@?` and `@@` pass no vars, which keyvalue's ids count (jsonpath::execute); the
                // functions' default is `'{}'`.
                let vars = match arrays.get(2) {
                    Some(vars) => values(vars)?,
                    None => Rows(vec![(!op).then(|| Jsonb::Object(Vec::new()))]),
                };
                let silent = match arrays.get(3) {
                    Some(silent) => Rows(
                        cast(silent, &DataType::Boolean)?
                            .as_boolean()
                            .iter()
                            .collect(),
                    ),
                    None => Rows(vec![Some(op)]),
                };
                // Each row's arguments; None where one is NULL, of which the result is NULL, or
                // no rows.
                let row = |i: usize| {
                    let (target, path, &silent) = (targets.get(i)?, paths.get(i)?, silent.get(i)?);
                    let vars = match vars.get(i) {
                        None if !op => return None,
                        vars => vars,
                    };
                    Some((target, path, vars, silent))
                };
                match func {
                    PathFn::Query => {
                        let mut offsets = vec![0i32];
                        let mut found = StringBuilder::new();
                        for i in 0..rows {
                            if let Some((target, path, vars, silent)) = row(i) {
                                let items =
                                    crate::jsonpath::query(path, target, vars, silent, zone);
                                for item in items.map_err(refusal)? {
                                    found.append_value(item.to_text());
                                }
                            }
                            offsets.push(
                                i32::try_from(found.len())
                                    .map_err(|e| DataFusionError::External(Box::new(e)))?,
                            );
                        }
                        let DataType::List(item) = self.data_type() else {
                            unreachable!("a set-returning function's type is a list");
                        };
                        let DataType::Struct(fields) = item.data_type() else {
                            unreachable!("a set-returning function's rows are structs");
                        };
                        let structs = StructArray::try_new(
                            fields.clone(),
                            vec![Arc::new(found.finish())],
                            None,
                        )?;
                        Arc::new(ListArray::try_new(
                            item,
                            OffsetBuffer::new(offsets.into()),
                            Arc::new(structs),
                            None,
                        )?)
                    }
                    PathFn::Array | PathFn::First => {
                        let mut out = StringBuilder::new();
                        for i in 0..rows {
                            let Some((target, path, vars, silent)) = row(i) else {
                                out.append_null();
                                continue;
                            };
                            let items = crate::jsonpath::query(path, target, vars, silent, zone)
                                .map_err(refusal)?;
                            match func {
                                PathFn::Array => out.append_value(Jsonb::Array(items).to_text()),
                                _ => out.append_option(items.first().map(Jsonb::to_text)),
                            }
                        }
                        Arc::new(out.finish())
                    }
                    PathFn::Exists | PathFn::Match => Arc::new(
                        (0..rows)
                            .map(|i| {
                                let Some((target, path, vars, silent)) = row(i) else {
                                    return Ok(None);
                                };
                                match func {
                                    PathFn::Exists => {
                                        crate::jsonpath::exists(path, target, vars, silent, zone)
                                    }
                                    _ => crate::jsonpath::path_match(
                                        path, target, vars, silent, zone,
                                    ),
                                }
                                .map_err(refusal)
                            })
                            .collect::<DfResult<BooleanArray>>()?,
                    ),
                }
            }
            JsonbOp::Typeof { json } => Arc::new(
                (texts(&arrays[0])?.into_iter())
                    .map(|t| {
                        t.map(|t| match json {
                            true => Ok(crate::jsonb::json_type_name(&t)),
                            false => Jsonb::parse(&t).map(|v| v.type_name()),
                        })
                        .transpose()
                        .map_err(refusal)
                    })
                    .collect::<DfResult<StringArray>>()?,
            ),
        };
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

/// What jsonb_set_lax does of a row.
enum Lax<'a> {
    Op(PathOp<'a>),
    /// return_target: the value unchanged.
    Target,
}

/// jsonb_set_lax of a new value (NULL as None) and a null_value_treatment: jsonb_set where the
/// value is not NULL; otherwise the treatment, which must be one of Postgres's four, given even
/// then.
fn lax_op<'a>(
    value: Option<&'a Jsonb>,
    treatment: Option<&String>,
    create: bool,
) -> DfResult<Lax<'a>> {
    let refused = || {
        refusal(Refusal::new(
            "22023",
            "null_value_treatment must be \"delete_key\", \"return_target\", \"use_json_null\", or \"raise_exception\"",
        ))
    };
    let Some(treatment) = treatment else {
        return Err(refused());
    };
    if let Some(value) = value {
        return Ok(Lax::Op(PathOp::Set { value, create }));
    }
    Ok(match treatment.as_str() {
        "raise_exception" => {
            return Err(refusal(
                Refusal::new("22004", "JSON value must not be null")
                    .detail("Exception was raised because null_value_treatment is \"raise_exception\".")
                    .hint("To avoid, either change the null_value_treatment argument or ensure that an SQL NULL is not passed."),
            ));
        }
        "use_json_null" => Lax::Op(PathOp::Set {
            value: &Jsonb::Null,
            create,
        }),
        "delete_key" => Lax::Op(PathOp::Delete),
        "return_target" => Lax::Target,
        _ => return Err(refused()),
    })
}

impl JsonbFn {
    fn data_type(&self) -> DataType {
        match self.op {
            JsonbOp::Contains
            | JsonbOp::Contained
            | JsonbOp::Exists
            | JsonbOp::ExistsAny
            | JsonbOp::ExistsAll => DataType::Boolean,
            JsonbOp::JsonKeys | JsonbOp::JsonbKeys => {
                DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)))
            }
            JsonbOp::ArrayLength { .. } => DataType::Int32,
            JsonbOp::Jsonpath {
                func: PathFn::Exists | PathFn::Match,
                ..
            } => DataType::Boolean,
            JsonbOp::Jsonpath {
                func: PathFn::Query,
                ..
            } => {
                let value = Field::new("value", DataType::Utf8, true)
                    .with_metadata(datafusion_functions_json::json_field_metadata());
                let row = DataType::Struct(vec![value].into());
                DataType::List(Arc::new(Field::new_list_field(row, true)))
            }
            JsonbOp::Set { json, each, text } => {
                let value = Field::new("value", DataType::Utf8, true);
                let value = match (text, json) {
                    (true, _) => value,
                    (false, true) => crate::pgtypes::mark(value, crate::types::PgType::Json),
                    (false, false) => {
                        value.with_metadata(datafusion_functions_json::json_field_metadata())
                    }
                };
                let mut fields = vec![value];
                if each {
                    fields.insert(0, Field::new("key", DataType::Utf8, true));
                }
                let row = DataType::Struct(fields.into());
                DataType::List(Arc::new(Field::new_list_field(row, true)))
            }
            _ => DataType::Utf8,
        }
    }
}

/// jsonb's equality where DataFusion would compare text, and its input function where DataFusion
/// would take any text: `=`, `<>`, IS DISTINCT FROM, IN, GROUP BY, DISTINCT, PARTITION BY, joins
/// and count(DISTINCT) compare Jsonb::key, which `1.0` and `1` have alike; ORDER BY, `<`,
/// GREATEST and LEAST compare Jsonb::order_key, and max and min of jsonb[]s keep the value of the
/// greatest or least (JsonbExtreme).
#[derive(Debug)]
struct Rule;

impl AnalyzerRule for Rule {
    fn name(&self) -> &str {
        "strata_jsonb"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> DfResult<LogicalPlan> {
        // From the first node rewritten on, every node above it takes its schema again: a
        // Projection keeps the one SQL planning gave it, where `'{}'::jsonb` was a cast, whose
        // field is not marked as jsonb (cast_output_field), and is jsonb_in's now.
        let mut changed = false;
        let plan = plan.transform_up_with_subqueries(|plan| {
            let schema = merge_schema(&plan.inputs());
            let plan = match plan {
                LogicalPlan::Sort(mut sort) => {
                    ordered(&mut sort.expr, &schema);
                    LogicalPlan::Sort(sort)
                }
                plan => plan,
            };
            let names = NamePreserver::new(&plan);
            let plan = plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let rewritten = expr.transform_up(|e| rewrite(e, &schema))?;
                Ok(rewritten.update_data(|e| name.restore(e)))
            })?;
            let plan = plan.transform_data(group)?;
            changed |= plan.transformed;
            match changed {
                true => plan.data.recompute_schema().map(Transformed::yes),
                false => Ok(plan),
            }
        })?;
        Ok(plan.data)
    }
}

/// Whether `e` is a jsonb value. A cast's field is the one it casts from with the type it casts
/// to (cast_output_field), without the metadata of the type planned for `::jsonb`.
/// The rule on the plan SQL gives, so that the columns described to the client are the ones the
/// statement returns (as numeric::rewrite_plan): `'{}'::jsonb` is jsonb_in's jsonb. Before type
/// coercion, as Postgres resolves operators: `j = 'x'::text` has no operator yet, not a cast.
pub fn rewrite_plan(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    Rule.analyze(plan, &ConfigOptions::default())
}

/// Casts of jsonb to boolean and the numbers by the value, as Postgres's jsonb_bool, jsonb_numeric
/// and jsonb_int4 and the rest cast it: a boolean's or a number's only, and the integers and
/// floats by numeric's cast (`'2.5'::jsonb::int` is 3), which numeric::rewrite_plan plans: this
/// runs before it. DataFusion would read the value's text as the type's.
pub fn pg_jsonb_casts(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    let numeric = || {
        let field = Field::new("", DataType::Utf8, true);
        crate::pgtypes::mark(field, crate::types::PgType::NumericText { typmod: None })
    };
    plan.transform_up_with_subqueries(|plan| {
        let schema = merge_schema(&plan.inputs());
        let names = NamePreserver::new(&plan);
        plan.map_expressions(|expr| {
            let name = names.save(&expr);
            let cast = expr.transform_up(|e| {
                let Expr::Cast(Cast { expr, field }) = &e else {
                    return Ok(Transformed::no(e));
                };
                // A jsonb[]'s cast to an array of them, element by element.
                if let DataType::List(_) = field.data_type()
                    && jsonb_list(expr, &schema)
                {
                    let element = crate::multidim::flat_field(field);
                    let DataType::List(element) = element.data_type() else {
                        unreachable!("flat_field of a list");
                    };
                    let Some(ty) = cast_type_name(element) else {
                        return Ok(Transformed::no(e));
                    };
                    let text = JsonbOp::CastText.call(vec![expr.as_ref().clone(), lit(ty)]);
                    let read = match ty {
                        "boolean" => text,
                        _ => Expr::Cast(Cast::new(
                            Box::new(text),
                            with_element(field.data_type(), numeric()),
                        )),
                    };
                    return Ok(Transformed::yes(Expr::Cast(Cast::new_from_field(
                        Box::new(read),
                        Arc::clone(field),
                    ))));
                }
                let ty = match field.data_type() {
                    _ if crate::pgtypes::is_numeric(field) => "numeric",
                    DataType::Boolean => "boolean",
                    DataType::Int16 => "smallint",
                    DataType::Int32 => "integer",
                    DataType::Int64 => "bigint",
                    DataType::Float32 => "real",
                    DataType::Float64 => "double precision",
                    _ => return Ok(Transformed::no(e)),
                };
                if !jsonb(expr, &schema) {
                    return Ok(Transformed::no(e));
                }
                let text = JsonbOp::CastText.call(vec![expr.as_ref().clone(), lit(ty)]);
                let read = match ty {
                    "boolean" => text,
                    _ => Expr::Cast(Cast::new_from_field(Box::new(text), Arc::new(numeric()))),
                };
                Ok(Transformed::yes(Expr::Cast(Cast::new_from_field(
                    Box::new(read),
                    Arc::clone(field),
                ))))
            })?;
            Ok(cast.update_data(|e| name.restore(e)))
        })
    })
    .map(|t| t.data)
}

/// The name of the type a jsonb casts to by its value (pg_jsonb_casts), None for the others.
fn cast_type_name(field: &Field) -> Option<&'static str> {
    Some(match field.data_type() {
        _ if crate::pgtypes::is_numeric(field) => "numeric",
        DataType::Boolean => "boolean",
        DataType::Int16 => "smallint",
        DataType::Int32 => "integer",
        DataType::Int64 => "bigint",
        DataType::Float32 => "real",
        DataType::Float64 => "double precision",
        _ => return None,
    })
}

/// `ty`, a list of any dimensions, with `element` for its innermost elements.
fn with_element(ty: &DataType, element: Field) -> DataType {
    match ty {
        DataType::List(item) => DataType::List(Arc::new(
            item.as_ref()
                .clone()
                .with_data_type(with_element(item.data_type(), element.clone()))
                .with_metadata(match item.data_type() {
                    DataType::List(_) => item.metadata().clone(),
                    _ => element.metadata().clone(),
                }),
        )),
        _ => element.data_type().clone(),
    }
}

fn jsonb(e: &Expr, schema: &DFSchema) -> bool {
    matches!(e, Expr::Cast(Cast { field, .. }) if is_jsonb(field))
        || matches!(e.get_type(schema), Ok(DataType::Utf8))
            && e.unnamed_field(schema).is_ok_and(|f| is_jsonb(&f))
}

/// Whether `e` is a jsonb[], whose elements compare as jsonb's: array_eq, array_cmp and hashing
/// call jsonb's own for each element.
fn jsonb_list(e: &Expr, schema: &DFSchema) -> bool {
    matches!(e.get_type(schema), Ok(DataType::List(_)))
        && e.unnamed_field(schema).is_ok_and(|f| is_jsonb_list(&f))
}

fn is_jsonb_list(field: &Field) -> bool {
    crate::pgtypes::typed_list(field) == Some(crate::types::Element::Jsonb)
}

/// A jsonb or a jsonb[]: compared and grouped by key, and not ordered. Not for the operators,
/// which are jsonb's only: a jsonb[]'s `@>` is the arrays'.
fn keyed(e: &Expr, schema: &DFSchema) -> bool {
    jsonb(e, schema) || jsonb_list(e, schema)
}

/// The jsonb and jsonb[] keys of `sort` sorted by their order keys; whether any was.
fn ordered(sort: &mut [SortExpr], schema: &DFSchema) -> bool {
    let mut any = false;
    for s in sort.iter_mut().filter(|s| keyed(&s.expr, schema)) {
        s.expr = order(s.expr.clone());
        any = true;
    }
    any
}

fn key(e: Expr) -> Expr {
    JsonbOp::Key.call(vec![e.unalias()])
}

fn order(e: Expr) -> Expr {
    JsonbOp::Order.call(vec![e.unalias()])
}

fn rewrite(e: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    let cast_to_jsonb = |e: &Expr| jsonb(e, schema);
    let jsonb = |e: &Expr| keyed(e, schema);
    // A text literal or a parameter, which Postgres reads as jsonb next to one; or NULL.
    let as_jsonb = |e: &Expr| {
        jsonb(e)
            || matches!(
                e,
                Expr::Literal(ScalarValue::Utf8(_) | ScalarValue::Null, _) | Expr::Placeholder(_)
            )
    };
    let no_operator = |l: &Expr, op: &dyn std::fmt::Display, r: &Expr| {
        let name = |e: &Expr| match e.get_type(schema) {
            _ if jsonb_list(e, schema) => "jsonb[]".to_owned(),
            _ if jsonb(e) => "jsonb".to_owned(),
            Ok(ty) => crate::types::PgType::of_field(&Field::new("", ty, true))
                .map_or_else(|| "unknown".to_owned(), crate::types::PgType::name),
            Err(_) => "unknown".to_owned(),
        };
        refusal(Refusal::new(
            "42883",
            format!("operator does not exist: {} {op} {}", name(l), name(r)),
        ))
    };
    Ok(match e {
        Expr::Cast(Cast { expr, field }) if is_jsonb(&field) && !cast_to_jsonb(&expr) => {
            let text = match expr.get_type(schema) {
                Ok(DataType::Utf8) | Err(_) => *expr,
                _ => Expr::Cast(Cast::new(expr, DataType::Utf8)),
            };
            Transformed::yes(JsonbOp::In.call(vec![text]))
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if comparison(op) && (keyed_extreme(&left).or(keyed_extreme(&right))).is_some() =>
        {
            if !matches!(op, Operator::Eq | Operator::NotEq) {
                // `< ALL` and `> ANY`: the least or the greatest element, both by order.
                let ordered = |e: Expr| match keyed_extreme(&e).cloned() {
                    Some(list) => {
                        let Expr::ScalarFunction(f) = e else {
                            unreachable!("keyed_extreme is a function's");
                        };
                        let elements = JsonbOp::ElementOrders.call(vec![list.unalias()]);
                        Expr::ScalarFunction(ScalarFunction::new_udf(f.func, vec![elements]))
                    }
                    None => order(e),
                };
                return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(ordered(*left)),
                    op,
                    Box::new(ordered(*right)),
                ))));
            }
            // A key already, the rule's second run.
            let keyed = |e: Expr| match keyed_extreme(&e).is_some() || is_key(&e) {
                true => e,
                false => key(e),
            };
            Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(keyed(*left)),
                op,
                Box::new(keyed(*right)),
            )))
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if comparison(op) && (jsonb(&left) || jsonb(&right)) =>
        {
            if !(as_jsonb(&left) && as_jsonb(&right)) {
                return Err(no_operator(&left, &op, &right));
            }
            let by = match op {
                Operator::Eq
                | Operator::NotEq
                | Operator::IsDistinctFrom
                | Operator::IsNotDistinctFrom => key,
                _ => order,
            };
            Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(by(*left)),
                op,
                Box::new(by(*right)),
            )))
        }
        Expr::Between(Between {
            expr,
            negated,
            low,
            high,
        }) if [&expr, &low, &high].iter().any(|e| jsonb(e))
            && [&expr, &low, &high].iter().all(|e| as_jsonb(e)) =>
        {
            Transformed::yes(Expr::Between(Between::new(
                Box::new(order(*expr)),
                negated,
                Box::new(order(*low)),
                Box::new(order(*high)),
            )))
        }
        Expr::InList(InList {
            expr,
            list,
            negated,
        }) if jsonb(&expr) => {
            if let Some(other) = list.iter().find(|e| !as_jsonb(e)) {
                return Err(no_operator(&expr, &"=", other));
            }
            Transformed::yes(Expr::InList(InList::new(
                Box::new(key(*expr)),
                list.into_iter().map(key).collect(),
                negated,
            )))
        }
        // Of a jsonb's values: planning refused others (compared_with_subquery).
        Expr::InSubquery(s) if jsonb(&s.expr) => {
            Transformed::yes(crate::subquery::keyed_in(s, key, key)?)
        }
        Expr::AggregateFunction(mut f) if f.params.distinct && f.params.args.iter().any(jsonb) => {
            if f.func.name() != "count" {
                return Err(refusal(Refusal::unsupported(format!(
                    "{}(DISTINCT jsonb) is not supported; count(DISTINCT) is",
                    f.func.name()
                ))));
            }
            f.params.args = f.params.args.into_iter().map(key).collect();
            Transformed::yes(Expr::AggregateFunction(f))
        }
        // max and min of jsonb[]s by array_cmp's order (Postgres has none of jsonb's).
        Expr::AggregateFunction(mut f) => {
            let mut changed = ordered(&mut f.params.order_by, schema);
            if matches!(f.func.name(), "max" | "min")
                && f.params.args.first().is_some_and(|e| jsonb_list(e, schema))
            {
                f.func = JsonbExtreme::udaf(f.func.name());
                changed = true;
            }
            Transformed::new_transformed(Expr::AggregateFunction(f), changed)
        }
        // GREATEST and LEAST by order: the first of the greatest, NULLs left out. An unknown
        // among them is typed already, by the common type's cast.
        Expr::ScalarFunction(f)
            if matches!(f.name(), "greatest" | "least") && f.args.iter().any(jsonb) =>
        {
            let greatest = f.name() == "greatest";
            let mut args = f.args.into_iter();
            let mut kept = args.next().expect("GREATEST and LEAST take an argument");
            for next in args {
                let better = match greatest {
                    true => order(next.clone()).gt(order(kept.clone())),
                    false => order(next.clone()).lt(order(kept.clone())),
                };
                // A NULL next leaves `better` NULL, so `kept` stays.
                kept = when(kept.clone().is_null(), next.clone())
                    .when(better, next)
                    .otherwise(kept)?;
            }
            Transformed::yes(kept)
        }
        Expr::WindowFunction(mut w) => {
            let mut changed = ordered(&mut w.params.order_by, schema);
            if let WindowFunctionDefinition::AggregateUDF(f) = &w.fun
                && matches!(f.name(), "max" | "min")
                && w.params.args.first().is_some_and(|e| jsonb_list(e, schema))
            {
                w.fun = WindowFunctionDefinition::AggregateUDF(JsonbExtreme::udaf(f.name()));
                changed = true;
            }
            if w.params.partition_by.iter().any(jsonb) {
                let WindowFunction { params, .. } = w.as_mut();
                params.partition_by = std::mem::take(&mut params.partition_by)
                    .into_iter()
                    .map(|e| if jsonb(&e) { key(e) } else { e })
                    .collect();
                changed = true;
            }
            Transformed::new_transformed(Expr::WindowFunction(w), changed)
        }
        // The array functions that compare a jsonb[]'s elements (ANY and ALL are planned as
        // array_has, array_position, array_min and array_max; `@>`, `<@` and `&&` as
        // array_has_all and array_has_any): by key, the element too.
        Expr::ScalarFunction(f)
            if matches!(
                f.name(),
                "array_has"
                    | "array_has_all"
                    | "array_has_any"
                    | "array_position"
                    | "array_positions"
            ) && f.args.first().is_some_and(|e| jsonb_list(e, schema)) =>
        {
            let args = (f.args.into_iter().enumerate())
                .map(|(i, e)| match i < 2 && as_jsonb(&e) {
                    true => key(e),
                    false => e,
                })
                .collect();
            Transformed::yes(Expr::ScalarFunction(ScalarFunction::new_udf(f.func, args)))
        }
        // `= ALL` and `<> ANY` compare the least and the greatest element with `=`: of the keys,
        // which the comparison above takes (keyed_extreme), or of the orders for `<`.
        Expr::ScalarFunction(f)
            if matches!(f.name(), "array_min" | "array_max")
                && f.args.first().is_some_and(|e| jsonb_list(e, schema)) =>
        {
            let args = f.args.into_iter().map(key).collect();
            Transformed::yes(Expr::ScalarFunction(ScalarFunction::new_udf(f.func, args)))
        }
        // NULLIF by key: NULL where the two are equal, the first otherwise.
        Expr::ScalarFunction(f) if f.name() == "nullif" && f.args.iter().any(jsonb) => {
            let [a, b] = <[Expr; 2]>::try_from(f.args).expect("NULLIF takes two arguments");
            if !(as_jsonb(&a) && as_jsonb(&b)) {
                return Err(no_operator(&a, &"=", &b));
            }
            let null = Expr::Literal(ScalarValue::try_new_null(&a.get_type(schema)?)?, None);
            Transformed::yes(when(key(a.clone()).eq(key(b)), null).otherwise(a)?)
        }
        // array_remove and array_replace: the elements equal by key removed or replaced, the
        // others kept as they are.
        Expr::ScalarFunction(f)
            if matches!(f.name(), "array_remove" | "array_replace")
                && f.args.first().is_some_and(|e| jsonb_list(e, schema)) =>
        {
            let replace = f.name() == "array_replace";
            Transformed::yes(crate::bpchar::array_edit(replace, true).call(f.args))
        }
        e => Transformed::no(e),
    })
}

/// `strata_jsonb_array_max(x)` and `_min`: max and min of jsonb[]s, by array_cmp's order of
/// their elements by jsonb's (array_order_key). Of equal ones the later, as array_larger and
/// array_smaller keep the new value.
#[derive(Debug, PartialEq, Eq, Hash)]
struct JsonbExtreme {
    greatest: bool,
    signature: Signature,
}

impl JsonbExtreme {
    /// The one of `max` or `min`.
    fn udaf(name: &str) -> Arc<AggregateUDF> {
        Arc::new(AggregateUDF::new_from_impl(JsonbExtreme {
            greatest: name == "max",
            signature: Signature::any(1, Volatility::Immutable),
        }))
    }
}

impl AggregateUDFImpl for JsonbExtreme {
    fn name(&self) -> &str {
        match self.greatest {
            true => "strata_jsonb_array_max",
            false => "strata_jsonb_array_min",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(arg_types[0].clone())
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> DfResult<FieldRef> {
        Ok(Arc::new(arg_fields[0].as_ref().clone().with_nullable(true)))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DfResult<Vec<FieldRef>> {
        Ok(vec![Arc::new(
            args.return_field.as_ref().clone().with_name(args.name),
        )])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> DfResult<Box<dyn Accumulator>> {
        Ok(Box::new(Extreme {
            greatest: self.greatest,
            ty: args.return_field.data_type().clone(),
            values: std::collections::VecDeque::new(),
            best: None,
        }))
    }
}

/// The values of the group or the window's frame with their keys, oldest first, and where the
/// best of them is: a sliding frame drops its oldest (retract_batch), and only dropping the best
/// makes it look again.
#[derive(Debug)]
struct Extreme {
    greatest: bool,
    ty: DataType,
    values: std::collections::VecDeque<(Vec<u8>, ScalarValue)>,
    best: Option<usize>,
}

impl Extreme {
    fn better(&self, key: &[u8], than: usize) -> bool {
        let best = self.values[than].0.as_slice();
        match self.greatest {
            true => key >= best,
            false => key <= best,
        }
    }

    fn add(&mut self, values: &ArrayRef) -> DfResult<()> {
        for row in (0..values.len()).filter(|&row| values.is_valid(row)) {
            let value = ScalarValue::try_from_array(values, row)?;
            let key = array_order_keys(value.to_array()?.as_list::<i32>())?
                .remove(0)
                .expect("a valid row");
            let better = self.best.is_none_or(|best| self.better(&key, best));
            self.values.push_back((key, value));
            if better {
                self.best = Some(self.values.len() - 1);
            }
        }
        Ok(())
    }

    fn value(&mut self) -> DfResult<ScalarValue> {
        if self.best.is_none() && !self.values.is_empty() {
            let mut best = 0;
            for i in 1..self.values.len() {
                if self.better(&self.values[i].0, best) {
                    best = i;
                }
            }
            self.best = Some(best);
        }
        match self.best {
            Some(best) => Ok(self.values[best].1.clone()),
            None => ScalarValue::try_from(&self.ty),
        }
    }
}

impl Accumulator for Extreme {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        self.add(&values[0])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        self.add(&states[0])
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        for _ in (0..values[0].len()).filter(|&row| values[0].is_valid(row)) {
            self.values.pop_front();
            self.best = self.best.and_then(|best| best.checked_sub(1));
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        self.value()
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        Ok(vec![self.value()?])
    }

    fn size(&self) -> usize {
        (self.values.iter())
            .map(|(key, value)| key.len() + value.size())
            .sum::<usize>()
            + size_of::<Self>()
    }
}

/// array_cmp's order of each jsonb[] as bytes: its elements in row-major order, each's order key
/// after a 1, a NULL element a 2 (after every value), then a 0, so that an array comes before a
/// longer one it begins, then its dimensions' lengths. Not their number, which array_cmp weighs
/// first: the arrays of one expression share it, and arrays of different dimensions compare by
/// strata_array_cmp.
fn array_order_keys(lists: &ListArray) -> DfResult<Vec<Option<Vec<u8>>>> {
    let (flat, dims) = crate::multidim::flatten(lists)?;
    let mut keys = Vec::with_capacity(lists.len());
    for (row, dims) in dims.iter().enumerate() {
        if lists.is_null(row) {
            keys.push(None);
            continue;
        }
        let mut out = Vec::new();
        for text in texts(&flat.value(row))? {
            match text {
                Some(text) => {
                    out.push(1);
                    out.extend(Jsonb::parse(&text).map_err(refusal)?.order_key());
                }
                None => out.push(2),
            }
        }
        out.push(0);
        for d in dims {
            out.extend((*d as u32).to_be_bytes());
        }
        keys.push(Some(out));
    }
    Ok(keys)
}

fn is_key(e: &Expr) -> bool {
    matches!(e, Expr::ScalarFunction(f) if f.name() == "jsonb_strata_key")
}

/// The jsonb[] of `array_min(jsonb_strata_key(b))` or array_max's, which ANY and ALL compare.
fn keyed_extreme(e: &Expr) -> Option<&Expr> {
    let Expr::ScalarFunction(f) = e else {
        return None;
    };
    match (f.name(), f.args.first()) {
        ("array_min" | "array_max", Some(k @ Expr::ScalarFunction(key))) if is_key(k) => {
            key.args.first()
        }
        _ => None,
    }
}

fn comparison(op: Operator) -> bool {
    matches!(
        op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
    )
}

/// Grouping by jsonb values, and joining on them, by their keys. A group shows the first of its
/// values, as Postgres shows one of them: `1.0` and `1` are one group.
fn group(plan: LogicalPlan) -> DfResult<Transformed<LogicalPlan>> {
    Ok(match plan {
        LogicalPlan::Distinct(Distinct::All(input))
            if (input.schema().fields().iter()).any(|f| is_jsonb(f) || is_jsonb_list(f)) =>
        {
            let columns = input.schema().columns().into_iter().map(Expr::Column);
            let aggregate = Aggregate::try_new(input, columns.collect(), vec![])?;
            Transformed::yes(group_by_keys(aggregate)?)
        }
        LogicalPlan::Distinct(Distinct::On(mut on))
            if on.on_expr.iter().any(|e| keyed(e, on.input.schema())) =>
        {
            let schema = on.input.schema().clone();
            on.on_expr = std::mem::take(&mut on.on_expr)
                .into_iter()
                .map(|e| if keyed(&e, &schema) { key(e) } else { e })
                .collect();
            Transformed::yes(LogicalPlan::Distinct(Distinct::On(on)))
        }
        LogicalPlan::Aggregate(aggregate)
            if aggregate
                .group_expr
                .iter()
                .any(|e| keyed(e, aggregate.input.schema())) =>
        {
            Transformed::yes(group_by_keys(aggregate)?)
        }
        LogicalPlan::Aggregate(aggregate)
            if aggregate.group_expr.iter().any(|e| {
                matches!(e, Expr::GroupingSet(set)
                    if set.distinct_expr().iter().any(|e| keyed(e, aggregate.input.schema())))
            }) =>
        {
            return Err(refusal(Refusal::unsupported(
                "grouping sets of jsonb values are not supported; group by the jsonb as ::text",
            )));
        }
        LogicalPlan::Join(mut join) => {
            let schema = merge_schema(&[join.left.as_ref(), join.right.as_ref()]);
            if !join
                .on
                .iter()
                .any(|(l, r)| keyed(l, &schema) || keyed(r, &schema))
            {
                return Ok(Transformed::no(LogicalPlan::Join(join)));
            }
            join.on = std::mem::take(&mut join.on)
                .into_iter()
                .map(|(l, r)| match keyed(&l, &schema) || keyed(&r, &schema) {
                    true => (key(l), key(r)),
                    false => (l, r),
                })
                .collect();
            Transformed::yes(LogicalPlan::Join(join))
        }
        plan => Transformed::no(plan),
    })
}

/// `aggregate` grouping by the keys of its jsonb values, each shown as its group's first value: a
/// Projection over it gives back the aggregate's own columns.
fn group_by_keys(aggregate: Aggregate) -> DfResult<LogicalPlan> {
    let input = aggregate.input.schema().clone();
    let grouped = |i: usize| {
        aggregate
            .group_expr
            .get(i)
            .is_some_and(|e| keyed(e, &input))
    };
    let mut group = Vec::with_capacity(aggregate.group_expr.len());
    let mut aggr = aggregate.aggr_expr.clone();
    for (i, e) in aggregate.group_expr.iter().enumerate() {
        if grouped(i) {
            group.push(key(e.clone()).alias(format!("__strata_jsonb_key_{i}")));
            aggr.push(
                first_value(e.clone().unalias(), vec![]).alias(format!("__strata_jsonb_{i}")),
            );
        } else {
            group.push(e.clone());
        }
    }
    let keyed = Aggregate::try_new(aggregate.input.clone(), group, aggr)?;
    let columns = aggregate
        .schema
        .iter()
        .enumerate()
        .map(|(i, (qualifier, field))| {
            let column = match grouped(i) {
                true => Column::from_name(format!("__strata_jsonb_{i}")),
                false => Column::from((qualifier, field)),
            };
            Expr::Column(column).alias_qualified(qualifier.cloned(), field.name())
        })
        .collect();
    Ok(LogicalPlan::Projection(Projection::try_new(
        columns,
        Arc::new(LogicalPlan::Aggregate(keyed)),
    )?))
}

#[cfg(test)]
mod tests {
    use super::*;

    // The rule runs on the plan SQL gives and again in the analyzer: a second run that rewrote
    // anything would group by the key of a key, or show a group's first value of its first value.
    #[tokio::test]
    async fn the_rule_changes_nothing_twice() {
        use datafusion::arrow::datatypes::Schema;
        use datafusion::datasource::MemTable;
        let ctx = SessionContext::new_with_state(
            datafusion::execution::SessionStateBuilder::new()
                .with_default_features()
                .with_type_planner(Arc::new(crate::types::PgTypePlanner))
                .build(),
        );
        install(&ctx).unwrap();
        let schema = Arc::new(Schema::new(vec![
            crate::types::PgType::Jsonb.field("j", true),
            crate::types::PgType::Jsonb.field("j2", true),
            Field::new("g", DataType::Int32, true),
            crate::types::PgType::Array(crate::types::Element::Jsonb, 1).field("b", true),
        ]));
        let table = MemTable::try_new(schema, vec![vec![]]).unwrap();
        ctx.register_table("t", Arc::new(table)).unwrap();
        for sql in [
            "SELECT j, count(*), count(DISTINCT j2) FROM t WHERE j = '{}' GROUP BY j",
            "SELECT DISTINCT j, g FROM t",
            "SELECT DISTINCT ON (j) g FROM t",
            "SELECT j FROM t UNION SELECT j2 FROM t",
            "SELECT j FROM t INTERSECT SELECT j2 FROM t",
            "SELECT a.g FROM t a JOIN t b ON a.j = b.j2 AND a.j IN ('1', '[]')",
            "SELECT count(*) OVER (PARTITION BY j) FROM t",
            "SELECT '{}'::jsonb, j @> '{}', j - 'a', j || '[]' FROM t",
            "SELECT b, count(*) FROM t WHERE b = b AND j = ALL(b) AND j <> ANY(b) GROUP BY b",
            "SELECT array_remove(b, j), NULLIF(b, b), count(*) OVER (PARTITION BY b) FROM t",
        ] {
            let plan = ctx.state().create_logical_plan(sql).await.unwrap();
            let once = rewrite_plan(plan).unwrap();
            let twice = rewrite_plan(once.clone()).unwrap();
            assert_eq!(
                once.display_indent_schema().to_string(),
                twice.display_indent_schema().to_string(),
                "{sql}"
            );
            assert!(
                once.display_indent().to_string().contains("jsonb_"),
                "{sql}"
            );
        }
    }
}
