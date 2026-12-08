//! A user's enum's values (6h-6c): `key label` as Utf8 marked `strata.pg_type = "enum <oid>"`,
//! the label's order key (udt::midpoint) first. Keys are base-62 digits, none ending in `0`, so
//! `key label` compares bytewise as the keys do, which is the labels' enumsortorder: ORDER BY,
//! min and max, GROUP BY, DISTINCT and joins need nothing of their own. The label rides along so
//! that a value is written without looking it up (enum_out), wherever and whenever that is.
//!
//! Below a scan only the key is kept: the leaves' column is a domain over text (udt::leaf_create)
//! and segment files hold the text the leaves gave a flush, so RENAME VALUE and ADD VALUE change
//! nothing stored. A scan gives each key its label by the type as the statement sees it, taken
//! when the scan is planned (`labeled`): its batches are read in tasks of their own, which the
//! block's roles (roles::current) do not reach. enum_in's casts take the labels when they are
//! planned for the same reason.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{
    DFSchema, DataFusionError, Result as DfResult, ScalarValue, internal_err,
};
use datafusion::logical_expr::expr::{Cast, ScalarFunction};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ExprSchemable, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};

use tokio_postgres::types::{Kind, Type};

use crate::server::Refusal;
use crate::types::PgType;
use crate::udt::{Types, UserType};

/// The leaves' name of the type `oid`, `enum <oid>`, quoted as format_type quotes it or not: the
/// oid it names.
pub fn leaf_oid(name: &str) -> Option<u32> {
    let name = name
        .strip_prefix('"')
        .and_then(|n| n.strip_suffix('"'))
        .unwrap_or(name);
    let oid = name.strip_prefix("enum ")?;
    // The digits alone: `enum 012` is no name strata gives.
    (oid.bytes().all(|b| b.is_ascii_digit()) && !oid.starts_with('0'))
        .then(|| oid.parse().ok())
        .flatten()
}

/// The type `oid` as the statement sees it.
pub fn current(oid: u32) -> Result<UserType, Refusal> {
    crate::roles::current()
        .types
        .by_oid(i64::from(oid))
        .cloned()
        .ok_or_else(|| Refusal::new("42704", format!("type with OID {oid} does not exist")))
}

/// format_type's name of the type `oid`, as Postgres's messages give it.
pub fn type_name(oid: u32) -> String {
    match crate::roles::current().types.by_oid(i64::from(oid)) {
        Some(t) => t.display(),
        None => crate::udt::leaf_name(i64::from(oid)),
    }
}

/// The type clients are told a column of the enum `oid` has: its own oid, as Postgres's
/// RowDescription gives it.
pub fn wire_type(oid: u32) -> Type {
    let types = crate::roles::current();
    match types.types.by_oid(i64::from(oid)) {
        Some(t) => Type::new(
            t.name.clone(),
            oid,
            Kind::Enum(t.labels().iter().map(|l| l.label.clone()).collect()),
            "public".to_owned(),
        ),
        None => Type::new(
            crate::udt::leaf_name(i64::from(oid)),
            oid,
            Kind::Enum(Vec::new()),
            "public".to_owned(),
        ),
    }
}

/// The type of an array of the enum `oid`, its array type's oid.
pub fn wire_array_type(oid: u32) -> Type {
    let element = wire_type(oid);
    let types = crate::roles::current();
    let (name, array) = match types.types.by_oid(i64::from(oid)) {
        Some(t) => (t.array_name.clone(), t.array_oid as u32),
        None => (format!("_{}", element.name()), 0),
    };
    Type::new(name, array, Kind::Array(element), "public".to_owned())
}

/// The type, as a cast names it, of the user's enum `oid` or of its array: the leaves' name, which
/// udt::planned_type reads whatever the search path. A polymorphic function's unknown argument of
/// one is read by its enum_in (`array_position(enum_range(…), 'ok')`).
pub fn cast_name(oid: u32) -> Option<String> {
    let auth = crate::roles::current();
    if auth.types.by_oid(i64::from(oid)).is_some() {
        return Some(PgType::Enum { oid }.name());
    }
    let t = auth.types.by_array_oid(i64::from(oid))?;
    let element = crate::types::Element::Enum { oid: t.oid as u32 };
    Some(PgType::Array(element, 1).name())
}

/// A value of the label of `key`.
pub fn value(key: &str, label: &str) -> String {
    format!("{key} {label}")
}

/// The type of what the leaves and segments hold of a column of `ty`: an enum's keys are text.
pub fn held(ty: PgType) -> PgType {
    match ty {
        PgType::Enum { .. } => PgType::Text,
        PgType::Array(crate::types::Element::Enum { .. }, ndims) => {
            PgType::Array(crate::types::Element::Text, ndims)
        }
        ty => ty,
    }
}

/// The order key of a value: what the leaves and segments hold.
pub fn key_of(value: &str) -> &str {
    value.split_once(' ').map_or(value, |(key, _)| key)
}

/// The label of a value: enum_out's text.
pub fn label_of(value: &str) -> &str {
    value.split_once(' ').map_or("", |(_, label)| label)
}

/// enum_in: the value of the label `text`, which must be one of the type's, and a committed one
/// (check_safe_enum_use) unless the type was made in the same transaction.
pub fn input(ty: &UserType, text: &str) -> Result<String, Refusal> {
    match ty.labels().iter().find(|l| l.label == text) {
        None => Err(Refusal::new(
            "22P02",
            format!("invalid input value for enum {}: \"{text}\"", ty.display()),
        )
        .literal(text)),
        Some(l) if l.uncommitted => Err(unsafe_use(&l.label, &ty.display()).literal(text)),
        Some(l) => Ok(value(&l.key, &l.label)),
    }
}

/// check_safe_enum_use's refusal of `label`, added to `type_name` by the transaction using it.
pub fn unsafe_use(label: &str, type_name: &str) -> Refusal {
    Refusal::new(
        "55P04",
        format!("unsafe use of new value \"{label}\" of enum type {type_name}"),
    )
    .hint("New enum values must be committed before they can be used.")
}

/// Each value of `array` through `f`; NULLs stay NULL.
fn map_values(array: &ArrayRef, f: impl Fn(&str) -> String) -> StringArray {
    let text = cast(array, &DataType::Utf8).expect("an enum is Utf8");
    text.as_string::<i32>().iter().map(|v| v.map(&f)).collect()
}

/// `value`, an enum or an enum[], as the leaves and segments hold it: its keys.
pub fn keys_value(value: &ScalarValue) -> DfResult<ScalarValue> {
    let keys =
        crate::multidim::map_elements(&value.to_array()?, &|a| Ok(Arc::new(keys(a)) as ArrayRef))?;
    ScalarValue::try_from_array(&keys, 0)
}

/// Whether `expr` is an enum value: a literal of its type.
fn is_value(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(ScalarValue::Utf8(_), Some(metadata))
        if of_field(&metadata.add_to_field(Field::new("", DataType::Utf8, true))).is_some())
}

/// Whether `expr` compares a column with an enum value, `=` `<>` `<` `<=` `>` `>=` or IS [NOT]
/// DISTINCT FROM: the column is an enum, whose leaves and segments hold keys, which order as the
/// labels do (byte order, the leaf domain's collation C); with the value's key (`keyed`,
/// pgtypes::for_leaves) the comparison means there what it means here.
pub fn compares_keys(expr: &Expr) -> bool {
    use datafusion::logical_expr::Operator::*;
    let Expr::BinaryExpr(b) = expr else {
        return false;
    };
    matches!(
        b.op,
        Eq | NotEq | Lt | LtEq | Gt | GtEq | IsDistinctFrom | IsNotDistinctFrom
    ) && match (b.left.as_ref(), b.right.as_ref()) {
        (Expr::Column(_), value) | (value, Expr::Column(_)) => is_value(value),
        _ => false,
    }
}

/// `expr` with each enum value its key, as segment rows and their bounds hold it.
pub fn keyed(expr: Expr) -> DfResult<Expr> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    Ok(expr
        .transform(|e| {
            Ok(match e {
                Expr::Literal(ScalarValue::Utf8(value), metadata)
                    if is_value(&Expr::Literal(ScalarValue::Utf8(None), metadata.clone())) =>
                {
                    let key = value.map(|v| key_of(&v).to_owned());
                    Transformed::yes(Expr::Literal(ScalarValue::Utf8(key), None))
                }
                e => Transformed::no(e),
            })
        })?
        .data)
}

/// The keys of the values of `array`, as the leaves are given them.
pub fn keys(array: &ArrayRef) -> StringArray {
    map_values(array, |v| key_of(v).to_owned())
}

/// enum_out of each value of `array`: its label.
pub fn labels(array: &ArrayRef) -> StringArray {
    map_values(array, |v| label_of(v).to_owned())
}

/// enum_out of each element of `lists`, enum[]s of any dimensions: lists of their labels.
pub fn list_labels(lists: &ArrayRef) -> DfResult<ArrayRef> {
    crate::multidim::map_elements(lists, &|a| Ok(Arc::new(labels(a)) as ArrayRef))
}

/// The labels of the type `oid` by their keys, as `types` has them.
fn by_key(types: &Types, oid: u32) -> anyhow::Result<HashMap<&str, &str>> {
    let ty = types.by_oid(i64::from(oid)).ok_or_else(|| {
        anyhow::anyhow!(Refusal::new(
            "42704",
            format!("type with OID {oid} does not exist")
        ))
    })?;
    Ok((ty.labels().iter())
        .map(|l| (l.key.as_str(), l.label.as_str()))
        .collect())
}

/// `keys`, an enum's as the leaves and segments hold them, as values: each with its label.
fn labeled_keys(keys: &ArrayRef, labels: &HashMap<&str, &str>) -> anyhow::Result<ArrayRef> {
    let text = cast(keys, &DataType::Utf8)?;
    let values = (text.as_string::<i32>().iter())
        .map(|key| {
            key.map(|key| match labels.get(key) {
                Some(label) => Ok(value(key, label)),
                // A label another transaction added and used after this statement's types were
                // read: the statement ran against a type it did not see.
                None => Err(anyhow::anyhow!(Refusal::new(
                    "40001",
                    "could not serialize access due to a concurrent ALTER TYPE"
                ))),
            })
            .transpose()
        })
        .collect::<anyhow::Result<StringArray>>()?;
    Ok(Arc::new(values))
}

/// `batch`, a scan's rows as the leaves and segments give them, with each enum's keys given
/// their labels by `types`.
pub fn labeled(batch: RecordBatch, types: &Types) -> anyhow::Result<RecordBatch> {
    let schema = batch.schema();
    if !schema.fields().iter().any(|f| of_column(f).is_some()) {
        return Ok(batch);
    }
    let columns = (schema.fields().iter().zip(batch.columns()))
        .map(|(field, column)| match of_column(field) {
            Some(oid) => {
                let labels = by_key(types, oid)?;
                Ok(crate::multidim::map_elements(column, &|keys| {
                    labeled_keys(keys, &labels).map_err(|e| DataFusionError::External(e.into()))
                })?)
            }
            None => Ok(column.clone()),
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new_with_options(
        schema,
        columns,
        &datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )?)
}

/// The enum `field` holds, by its oid.
pub fn of_field(field: &Field) -> Option<u32> {
    crate::pgtypes::enum_oid(field)
}

/// The enum of a column of `field`, an enum or an enum[].
pub(crate) fn of_column(field: &Field) -> Option<u32> {
    match crate::pgtypes::typed_list(field) {
        Some(crate::types::Element::Enum { oid }) => Some(oid),
        _ => of_field(field),
    }
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

// --- enum_in and enum_out --------------------------------------------------------------------

pub(crate) const ENUM_IN: &str = "strata_enum_in";
const ENUM_OUT: &str = "strata_enum_out";

/// strata_enum_in(text) of the type `oid`, its labels as the statement sees them now.
pub fn input_call(oid: u32, text: Expr) -> DfResult<Expr> {
    let ty = current(oid).map_err(refusal)?;
    let udf = EnumIn {
        oid,
        name: ty.display(),
        labels: (ty.labels().iter())
            .map(|l| (l.label.clone(), l.key.clone(), l.uncommitted))
            .collect(),
        signature: Signature::any(1, Volatility::Immutable),
    };
    Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::new_from_impl(udf)),
        vec![text],
    )))
}

/// strata_enum_out(value): its label; of an enum[], each element's (array_map's enum_out).
pub fn output_call(value: Expr) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(output_udf()), vec![value]))
}

/// Whether `expr` calls enum_in or enum_out, which run on the aggregator only.
pub fn calls_io(expr: &Expr) -> bool {
    use datafusion::common::tree_node::TreeNode;
    expr.exists(|e| {
        Ok(matches!(e, Expr::ScalarFunction(f) if [ENUM_IN, ENUM_OUT].contains(&f.name())))
    })
    .unwrap_or(false)
}

pub fn output_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(EnumOut {
        signature: Signature::any(1, Volatility::Immutable),
    })
}

/// enum_in of one type, the labels it had when the call was planned: (label, key, uncommitted).
#[derive(Debug, PartialEq, Eq, Hash)]
struct EnumIn {
    oid: u32,
    name: String,
    labels: Vec<(String, String, bool)>,
    signature: Signature,
}

impl EnumIn {
    fn read(&self, text: &str) -> Result<String, Refusal> {
        match self.labels.iter().find(|(label, ..)| label == text) {
            None => Err(Refusal::new(
                "22P02",
                format!("invalid input value for enum {}: \"{text}\"", self.name),
            )
            .literal(text)),
            Some((label, _, true)) => Err(unsafe_use(label, &self.name).literal(text)),
            Some((label, key, false)) => Ok(value(key, label)),
        }
    }
}

impl ScalarUDFImpl for EnumIn {
    fn name(&self) -> &str {
        ENUM_IN
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(Arc::new(
            PgType::Enum { oid: self.oid }.field(ENUM_IN, true),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        match &args.args[0] {
            ColumnarValue::Scalar(value) => {
                let text = value.cast_to(&DataType::Utf8)?;
                let ScalarValue::Utf8(text) = text else {
                    unreachable!("cast to Utf8");
                };
                let value = text.map(|t| self.read(&t)).transpose().map_err(refusal)?;
                Ok(ColumnarValue::Scalar(ScalarValue::Utf8(value)))
            }
            ColumnarValue::Array(array) => {
                let text = cast(array, &DataType::Utf8)?;
                let values = (text.as_string::<i32>().iter())
                    .map(|v| v.map(|t| self.read(t)).transpose())
                    .collect::<Result<StringArray, _>>()
                    .map_err(refusal)?;
                Ok(ColumnarValue::Array(Arc::new(values)))
            }
        }
    }
}

/// enum_out: a value's label, as text.
#[derive(Debug, PartialEq, Eq, Hash)]
struct EnumOut {
    signature: Signature,
}

impl ScalarUDFImpl for EnumOut {
    fn name(&self) -> &str {
        ENUM_OUT
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// An enum[]'s is the list of the labels, whose elements are unmarked text already.
    fn return_type(&self, types: &[DataType]) -> DfResult<DataType> {
        Ok(match &types[0] {
            ty @ DataType::List(_) => ty.clone(),
            _ => DataType::Utf8,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        match &args.args[0] {
            ColumnarValue::Scalar(value) if matches!(value.data_type(), DataType::List(_)) => {
                let lists = list_labels(&value.to_array()?)?;
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &lists, 0,
                )?))
            }
            ColumnarValue::Array(array) if matches!(array.data_type(), DataType::List(_)) => {
                Ok(ColumnarValue::Array(list_labels(array)?))
            }
            ColumnarValue::Scalar(value) => {
                let text = value.cast_to(&DataType::Utf8)?;
                let ScalarValue::Utf8(text) = text else {
                    unreachable!("cast to Utf8");
                };
                Ok(ColumnarValue::Scalar(ScalarValue::Utf8(
                    text.map(|t| label_of(&t).to_owned()),
                )))
            }
            ColumnarValue::Array(array) => Ok(ColumnarValue::Array(Arc::new(labels(array)))),
        }
    }
}

// --- enum_first, enum_last and enum_range ----------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Function {
    First,
    Last,
    Range,
}

impl Function {
    const ALL: [Function; 3] = [Function::First, Function::Last, Function::Range];

    fn name(self) -> &'static str {
        match self {
            Function::First => "enum_first",
            Function::Last => "enum_last",
            Function::Range => "enum_range",
        }
    }
}

/// Whether `name` is one of the functions of an enum's labels, which read the aggregator's types.
pub fn is_function(name: &str) -> bool {
    Function::ALL.iter().any(|f| f.name() == name)
}

/// The functions as function resolution (procs.rs, anyenum) finds them; each call is given its
/// type's labels when planned (`planned`).
pub fn install(ctx: &datafusion::prelude::SessionContext) {
    for function in Function::ALL {
        ctx.register_udf(ScalarUDF::new_from_impl(EnumFn {
            function,
            labels: None,
            signature: Signature::user_defined(Volatility::Stable),
        }));
    }
}

/// `call` of one of the functions with its type's labels as the statement sees them now: its
/// batches are evaluated in tasks the block's roles do not reach, as enum_in's are.
pub fn planned(call: &ScalarFunction, schema: &DFSchema) -> DfResult<Option<Expr>> {
    let Some(f) = call.func.inner().downcast_ref::<EnumFn>() else {
        return Ok(None);
    };
    if f.labels.is_some() {
        return Ok(None);
    }
    let oids = (call.args.iter())
        .map(|a| Ok(of_field(a.unnamed_field(schema)?.as_ref())))
        .collect::<DfResult<Vec<_>>>()?;
    let Some(oid) = oids.iter().copied().flatten().next() else {
        return internal_err!("{} of no enum", f.function.name());
    };
    // An unknown bound is read by the type's enum_in (`enum_range(m, 'happy')`), which procs.rs
    // resolved anyenum to.
    let args = (call.args.iter().zip(oids))
        .map(|(a, o)| match o {
            Some(_) => Ok(a.clone()),
            None => input_call(
                oid,
                Expr::Cast(Cast::new(Box::new(a.clone()), DataType::Utf8)),
            ),
        })
        .collect::<DfResult<Vec<_>>>()?;
    let ty = current(oid).map_err(refusal)?;
    let udf = EnumFn {
        function: f.function,
        labels: Some(Labels {
            name: ty.display(),
            labels: (ty.labels().iter())
                .map(|l| (l.label.clone(), l.key.clone(), l.uncommitted))
                .collect(),
        }),
        signature: f.signature.clone(),
    };
    Ok(Some(Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::new_from_impl(udf)),
        args,
    ))))
}

/// An enum's labels in their order when a call was planned: (label, key, uncommitted).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Labels {
    name: String,
    labels: Vec<(String, String, bool)>,
}

impl Labels {
    /// The value of a label, which must be committed (check_safe_enum_use).
    fn value(&self, (label, key, uncommitted): &(String, String, bool)) -> DfResult<String> {
        match uncommitted {
            true => Err(refusal(unsafe_use(label, &self.name))),
            false => Ok(value(key, label)),
        }
    }

    /// enum_first's or enum_last's value.
    fn end(&self, last: bool) -> DfResult<String> {
        let end = match last {
            true => self.labels.last(),
            false => self.labels.first(),
        };
        match end {
            Some(end) => self.value(end),
            None => Err(refusal(Refusal::new(
                "55000",
                format!("enum {} contains no values", self.name),
            ))),
        }
    }

    /// enum_range_internal's values from `lower` to `upper` (values, None for no bound); none
    /// where `lower` is past `upper`. Only the values in the range must be committed.
    fn range(&self, lower: Option<&str>, upper: Option<&str>) -> DfResult<Vec<String>> {
        // Keys compare as their values do (`values_order_as_their_keys`).
        let (lower, upper) = (lower.map(key_of), upper.map(key_of));
        (self.labels.iter())
            .filter(|(_, key, _)| {
                lower.is_none_or(|l| key.as_str() >= l) && upper.is_none_or(|u| key.as_str() <= u)
            })
            .map(|l| self.value(l))
            .collect()
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct EnumFn {
    function: Function,
    labels: Option<Labels>,
    signature: Signature,
}

impl ScalarUDFImpl for EnumFn {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// As they are: function resolution (procs.rs) has found them an enum's.
    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok(types.to_vec())
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        internal_err!("return_field_from_args is used instead")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let Some(oid) = args.arg_fields.iter().find_map(|f| of_field(f)) else {
            return internal_err!("{} of no enum", self.name());
        };
        let ty = match self.function {
            Function::Range => PgType::Array(crate::types::Element::Enum { oid }, 1),
            _ => PgType::Enum { oid },
        };
        Ok(Arc::new(ty.field(self.name(), true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let Some(labels) = &self.labels else {
            return internal_err!("{} not planned", self.name());
        };
        let DataType::List(item) = args.return_field.data_type().clone() else {
            if self.function == Function::Range {
                return internal_err!("enum_range's is a list");
            }
            let end = labels.end(self.function == Function::Last)?;
            return Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(end))));
        };
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let values = match args.args.as_slice() {
            [_] => vec![labels.range(None, None)?; rows],
            [lower, upper] => {
                let bounds = [lower, upper].map(|a| {
                    a.to_array(rows)
                        .and_then(|a| Ok(cast(&a, &DataType::Utf8)?))
                });
                let [lower, upper] = bounds;
                let (lower, upper) = (lower?, upper?);
                let (lower, upper) = (lower.as_string::<i32>(), upper.as_string::<i32>());
                let bound =
                    |a: &StringArray, row| (!a.is_null(row)).then(|| a.value(row).to_owned());
                (0..rows)
                    .map(|row| {
                        let (l, u) = (bound(lower, row), bound(upper, row));
                        labels.range(l.as_deref(), u.as_deref())
                    })
                    .collect::<DfResult<Vec<_>>>()?
            }
            _ => return internal_err!("enum_range takes one or two"),
        };
        let mut list = datafusion::arrow::array::ListBuilder::new(
            datafusion::arrow::array::StringBuilder::new(),
        )
        .with_field(item);
        for v in values {
            list.append_value(v.into_iter().map(Some));
        }
        let output: ArrayRef = Arc::new(list.finish());
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_order_as_their_keys() {
        // A key that is another's prefix orders first, whatever the labels: the space is below
        // every digit.
        let keys = ["0V", "V", "VV", "W", "k"];
        let values: Vec<String> = (keys.iter())
            .zip(["zz", "a b", "", "a", "A"])
            .map(|(k, l)| value(k, l))
            .collect();
        let mut sorted = values.clone();
        sorted.sort();
        assert_eq!(values, sorted);
        assert_eq!(key_of("VV a b"), "VV");
        assert_eq!(label_of("VV a b"), "a b");
        assert_eq!(label_of("V "), "");
    }

    #[test]
    fn leaf_names_are_read_back() {
        assert_eq!(leaf_oid("enum 16390"), Some(16390));
        assert_eq!(leaf_oid("\"enum 16390\""), Some(16390));
        assert_eq!(leaf_oid("enum"), None);
        assert_eq!(leaf_oid("enum 012"), None);
        assert_eq!(leaf_oid("enum x"), None);
    }
}
