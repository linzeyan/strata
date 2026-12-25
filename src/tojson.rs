//! to_json and the functions built on it, as Postgres's json.c and jsonb.c: to_json, to_jsonb,
//! array_to_json, row_to_json, json(b)_build_object, json(b)_build_array, json(b)_object, and
//! the aggregates json(b)_agg and json(b)_object_agg.
//!
//! A value's json is datum_to_json's, by the category of its type: numbers and booleans as
//! their output text (NaN and the infinities quoted), json as written, jsonb as its text, arrays
//! and records as json arrays and objects, dates and timestamps in ISO 8601 (`T` between date
//! and time, the offset with its minutes), the rest their output text quoted. jsonb's are the
//! json read as jsonb: its keys sorted, a repeated key's last value kept, numbers as numeric
//! writes them (`1e+20` is `100000000000000000000`).

use std::sync::Arc;

use anyhow::Result;
use datafusion::arrow::array::UInt32Array;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, ListArray, StringArray, StringBuilder, StructArray,
};
use datafusion::arrow::compute::{SortOptions, cast, take};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue};
use datafusion::functions_aggregate::array_agg::array_agg_udaf;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility,
};
use datafusion::prelude::SessionContext;
use pgwire::types::format::FormatOptions;

use crate::jsonb::{Jsonb, escape_json};
use crate::server::Refusal;
use crate::types::{Element, PgType};

/// The functions and aggregates here, whose timestamptz arguments the session's zone is applied
/// to before they write them (timezone.rs): Postgres writes their local time and offset.
pub const ZONED: [&str; 12] = [
    "to_json",
    "to_jsonb",
    "array_to_json",
    "row_to_json",
    "json_build_object",
    "jsonb_build_object",
    "json_build_array",
    "jsonb_build_array",
    "json_agg",
    "jsonb_agg",
    "json_object_agg",
    "jsonb_object_agg",
];

/// Registers the functions and the aggregates.
pub fn install(ctx: &SessionContext) -> Result<()> {
    for function in Function::ALL {
        ctx.register_udf(ScalarUDF::new_from_impl(JsonFn {
            function,
            signature: function.signature(),
        }));
    }
    for aggregate in Aggregate::ALL {
        ctx.register_udaf(AggregateUDF::new_from_impl(JsonAgg {
            aggregate,
            inner: Arc::new(array_agg_udaf().as_ref().clone()),
            signature: Signature::any(aggregate.args(), Volatility::Immutable),
        }));
    }
    Ok(())
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// datum_to_json's categories of types.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Category {
    /// Numbers and booleans, written as they are (but NaN and the infinities).
    Scalar,
    /// Written as a json string.
    Text,
    /// json and jsonb, written as they are.
    Json,
    Array,
    Composite,
}

/// The values of a column, each its text (None where NULL): a Scalar's, Json's, Array's or
/// Composite's its json, a Text's the string's content.
struct Values {
    category: Category,
    texts: Vec<Option<String>>,
}

impl Values {
    /// Row `i`'s json, `null` where NULL.
    fn json(&self, i: usize) -> String {
        match (&self.texts[i], self.category) {
            (None, _) => "null".to_owned(),
            (Some(text), Category::Text) => escape_json(text),
            (Some(text), Category::Scalar)
                if matches!(&**text, "NaN" | "Infinity" | "-Infinity") =>
            {
                escape_json(text)
            }
            (Some(text), _) => text.clone(),
        }
    }

    /// Row `i`'s json, None where NULL.
    fn json_or_null(&self, i: usize) -> Option<String> {
        self.texts[i].is_some().then(|| self.json(i))
    }

    /// Row `i` as an object's key: a scalar's or a string's text (json's key_scalar). None where
    /// NULL, which each caller refuses in its words.
    fn key(&self, i: usize) -> Result<Option<&str>, Refusal> {
        match self.category {
            Category::Scalar | Category::Text => Ok(self.texts[i].as_deref()),
            _ => Err(Refusal::new(
                "22023",
                "key value must be scalar, not array, composite, or json",
            )),
        }
    }
}

/// A timestamp's ISO text as JSON writes it (JsonEncodeDateTime): `T` between the date and the
/// time, an offset of hours with its minutes, before the era.
fn xsd(text: &str, zoned: bool) -> String {
    let (text, era) = match text.strip_suffix(" BC") {
        Some(text) => (text, " BC"),
        None => (text, ""),
    };
    let mut out = text.replacen(' ', "T", 1);
    if zoned
        && let Some(sign) = out.rfind(['+', '-'])
        && out.len() - sign == 3
    {
        out.push_str(":00");
    }
    out.push_str(era);
    out
}

/// The json of each of `array`'s values, `field` its type.
fn values(array: &ArrayRef, field: &Field, options: &FormatOptions) -> DfResult<Values> {
    let strings = |array: &ArrayRef| -> DfResult<Vec<Option<String>>> {
        let texts = cast(array, &DataType::Utf8)?;
        Ok(texts
            .as_string::<i32>()
            .iter()
            .map(|t| t.map(str::to_owned))
            .collect())
    };
    let written = |texts: StringArray| -> Vec<Option<String>> {
        texts.iter().map(|t| t.map(str::to_owned)).collect()
    };
    // Dates and timestamps in ISO whatever the DateStyle; intervals in the IntervalStyle.
    let mut iso = options.clone();
    iso.date_style = "ISO, YMD".to_owned();
    let (category, texts) = match array.data_type() {
        DataType::Null => (Category::Scalar, vec![None; array.len()]),
        DataType::Boolean => (
            Category::Scalar,
            (array.as_boolean().iter())
                .map(|b| b.map(|b| b.to_string()))
                .collect(),
        ),
        ty if ty.is_integer() || matches!(ty, DataType::Decimal128(..)) => {
            (Category::Scalar, strings(array)?)
        }
        DataType::Float32 | DataType::Float64 => (
            Category::Scalar,
            written(crate::timezone::texts(array, options.clone())?),
        ),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let category = match PgType::of_field(field) {
                Some(PgType::Json | PgType::Jsonb) => Category::Json,
                Some(PgType::NumericText { .. }) => Category::Scalar,
                // tsqueryout's text, not strata's stored form (tsearch.rs Tsquery::stored).
                Some(PgType::Tsquery) => {
                    return Ok(Values {
                        category: Category::Text,
                        texts: strings(&crate::tsearch::query_texts(array)?)?,
                    });
                }
                _ => Category::Text,
            };
            (category, strings(array)?)
        }
        DataType::Date32 | DataType::Date64 | DataType::Time64(_) | DataType::Interval(_) => {
            (Category::Text, written(crate::timezone::texts(array, iso)?))
        }
        DataType::Timestamp(_, zone) => {
            let texts = crate::timezone::texts(array, iso)?;
            let zoned = zone.is_some();
            (
                Category::Text,
                texts.iter().map(|t| t.map(|t| xsd(t, zoned))).collect(),
            )
        }
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            let bytes = cast(array, &DataType::Binary)?;
            let hex = |b: &[u8]| b.iter().map(|b| format!("{b:02x}")).collect::<String>();
            (
                Category::Text,
                (bytes.as_binary::<i32>().iter())
                    .map(|b| b.map(|b| format!("\\x{}", hex(b))))
                    .collect(),
            )
        }
        // pgvector has no json of its own: its output text, a string.
        DataType::List(item) if crate::vector::is_vector(array.data_type()) => {
            let list = array.as_list::<i32>();
            let elements = values(list.values(), item, options)?;
            (Category::Text, joined(list, &elements, "[", ",", "]"))
        }
        DataType::List(item) => {
            let list = array.as_list::<i32>();
            let elements = values(list.values(), &element_field(field, item), options)?;
            (Category::Array, joined(list, &elements, "[", ",", "]"))
        }
        DataType::Struct(fields) => {
            let record = array.as_struct();
            (Category::Composite, objects(record, fields, options, ",")?)
        }
        _ => (Category::Text, strings(array)?),
    };
    Ok(Values { category, texts })
}

/// The field of the elements of `field`, a list of `item`s: a json[]'s or jsonb[]'s marked as
/// json, which the list's field carries, not its item.
fn element_field(field: &Field, item: &FieldRef) -> FieldRef {
    match PgType::of_field(field) {
        Some(PgType::Array(Element::Tsquery, _)) if *item.data_type() == DataType::Utf8 => {
            Arc::new(crate::pgtypes::mark(item.as_ref().clone(), PgType::Tsquery))
        }
        Some(array @ PgType::Array(Element::Json | Element::Jsonb, _)) => {
            let ty = match item.data_type() {
                DataType::List(_) => array,
                _ => PgType::Json,
            };
            Arc::new(crate::pgtypes::mark(item.as_ref().clone(), ty))
        }
        _ => Arc::clone(item),
    }
}

/// Each of `list`'s arrays as its elements' json between `open` and `close`.
fn joined(
    list: &ListArray,
    elements: &Values,
    open: &str,
    separator: &str,
    close: &str,
) -> Vec<Option<String>> {
    let offsets = list.value_offsets();
    (0..list.len())
        .map(|i| {
            list.is_valid(i).then(|| {
                let (start, end) = (offsets[i] as usize, offsets[i + 1] as usize);
                let items: Vec<String> = (start..end).map(|e| elements.json(e)).collect();
                format!("{open}{}{close}", items.join(separator))
            })
        })
        .collect()
}

/// Each record as composite_to_json writes it: `{"name":value,...}`.
fn objects(
    record: &StructArray,
    fields: &Fields,
    options: &FormatOptions,
    separator: &str,
) -> DfResult<Vec<Option<String>>> {
    let columns = (fields.iter().zip(record.columns()))
        .map(|(f, c)| values(c, f, options))
        .collect::<DfResult<Vec<_>>>()?;
    Ok((0..record.len())
        .map(|i| {
            record.is_valid(i).then(|| {
                let pairs: Vec<String> = (fields.iter().zip(&columns))
                    .map(|(f, c)| format!("{}:{}", escape_json(f.name()), c.json(i)))
                    .collect();
                format!("{{{}}}", pairs.join(separator))
            })
        })
        .collect())
}

/// `values` in their type's order, NULLs last: a numeric's by its value (numeric::keys), others by
/// Arrow's row order, which lists and records have too.
fn sorted(values: &ArrayRef, field: &Field) -> DfResult<ArrayRef> {
    let by = match crate::pgtypes::is_numeric(field)
        && !matches!(values.data_type(), DataType::Decimal128(..))
    {
        true => crate::numeric::keys(values)?,
        false => values.clone(),
    };
    let nulls_last = SortOptions {
        descending: false,
        nulls_first: false,
    };
    let converter = RowConverter::new(vec![SortField::new_with_options(
        by.data_type().clone(),
        nulls_last,
    )])?;
    let rows = converter.convert_columns(&[by])?;
    let mut order: Vec<u32> = (0..rows.num_rows() as u32).collect();
    order.sort_by(|&a, &b| rows.row(a as usize).cmp(&rows.row(b as usize)));
    Ok(take(values, &UInt32Array::from(order), None)?)
}

/// jsonb's text of a json value.
fn jsonb(json: &str) -> DfResult<String> {
    Ok(Jsonb::parse(json).map_err(refusal)?.to_text())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Function {
    ToJson { jsonb: bool },
    ArrayToJson,
    RowToJson,
    BuildObject { jsonb: bool },
    BuildArray { jsonb: bool },
    Object { jsonb: bool },
}

impl Function {
    const ALL: [Function; 10] = [
        Function::ToJson { jsonb: false },
        Function::ToJson { jsonb: true },
        Function::ArrayToJson,
        Function::RowToJson,
        Function::BuildObject { jsonb: false },
        Function::BuildObject { jsonb: true },
        Function::BuildArray { jsonb: false },
        Function::BuildArray { jsonb: true },
        Function::Object { jsonb: false },
        Function::Object { jsonb: true },
    ];

    fn signature(self) -> Signature {
        // Stable: floats and intervals are written in the session's styles.
        let volatility = Volatility::Stable;
        match self {
            Function::ToJson { .. } => Signature::any(1, volatility),
            Function::ArrayToJson | Function::RowToJson | Function::Object { .. } => {
                Signature::one_of(
                    vec![TypeSignature::Any(1), TypeSignature::Any(2)],
                    volatility,
                )
            }
            Function::BuildObject { .. } | Function::BuildArray { .. } => Signature::one_of(
                vec![TypeSignature::VariadicAny, TypeSignature::Nullary],
                volatility,
            ),
        }
    }

    fn jsonb(self) -> bool {
        match self {
            Function::ToJson { jsonb }
            | Function::BuildObject { jsonb }
            | Function::BuildArray { jsonb }
            | Function::Object { jsonb } => jsonb,
            Function::ArrayToJson | Function::RowToJson => false,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct JsonFn {
    function: Function,
    signature: Signature,
}

/// The field of a json or jsonb result, marked as its type.
fn json_field(name: &str, jsonb: bool) -> FieldRef {
    let field = Field::new(name, DataType::Utf8, true);
    Arc::new(match jsonb {
        true => field.with_metadata(datafusion_functions_json::json_field_metadata()),
        false => crate::pgtypes::mark(field, PgType::Json),
    })
}

impl ScalarUDFImpl for JsonFn {
    fn name(&self) -> &str {
        match self.function {
            Function::ToJson { jsonb: false } => "to_json",
            Function::ToJson { jsonb: true } => "to_jsonb",
            Function::ArrayToJson => "array_to_json",
            Function::RowToJson => "row_to_json",
            Function::BuildObject { jsonb: false } => "json_build_object",
            Function::BuildObject { jsonb: true } => "jsonb_build_object",
            Function::BuildArray { jsonb: false } => "json_build_array",
            Function::BuildArray { jsonb: true } => "jsonb_build_array",
            Function::Object { jsonb: false } => "json_object",
            Function::Object { jsonb: true } => "jsonb_object",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(json_field(self.name(), self.function.jsonb()))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let options = crate::settings::styles(&args.config_options);
        let arrays = (args.args.iter())
            .map(|a| a.to_array(rows))
            .collect::<DfResult<Vec<_>>>()?;
        let columns = (arrays.iter().zip(&args.arg_fields))
            .map(|(a, f)| values(a, f, &options))
            .collect::<DfResult<Vec<_>>>()?;
        let jsonb = self.function.jsonb();
        let pretty = match (self.function, arrays.get(1)) {
            (Function::ArrayToJson | Function::RowToJson, Some(pretty)) => {
                let pretty = cast(pretty, &DataType::Boolean)?.as_boolean().clone();
                let texts = match pretty.true_count() {
                    0 => Vec::new(),
                    _ => pretty_json(&arrays[0], &args.arg_fields[0], &options)?,
                };
                Some((pretty, texts))
            }
            _ => None,
        };
        let mut out = StringBuilder::with_capacity(rows, rows * 16);
        for i in 0..rows {
            let json = match self.function {
                Function::ToJson { .. } => columns[0].json_or_null(i),
                Function::ArrayToJson | Function::RowToJson => match &pretty {
                    Some((pretty, _)) if pretty.is_null(i) => None,
                    Some((pretty, texts)) if pretty.value(i) => texts[i].clone(),
                    _ => columns[0].json_or_null(i),
                },
                Function::BuildObject { .. } => Some(build_object(&columns, i, jsonb)?),
                Function::BuildArray { .. } => {
                    let items: Vec<String> = columns.iter().map(|c| c.json(i)).collect();
                    Some(format!("[{}]", items.join(", ")))
                }
                Function::Object { .. } => object(&arrays, i)?,
            };
            match (json, jsonb) {
                (Some(json), true) => out.append_value(self::jsonb(&json)?),
                (json, _) => out.append_option(json),
            }
        }
        let output: ArrayRef = Arc::new(out.finish());
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

/// array_to_json's and row_to_json's pretty form: the outer array's elements or the record's
/// fields separated by `,` and a line break with a space.
fn pretty_json(
    array: &ArrayRef,
    field: &Field,
    options: &FormatOptions,
) -> DfResult<Vec<Option<String>>> {
    Ok(match array.data_type() {
        DataType::List(item) if !crate::vector::is_vector(array.data_type()) => {
            let list = array.as_list::<i32>();
            let elements = values(list.values(), &element_field(field, item), options)?;
            joined(list, &elements, "[", ",\n ", "]")
        }
        DataType::Struct(fields) => objects(array.as_struct(), fields, options, ",\n ")?,
        _ => {
            let values = values(array, field, options)?;
            (0..array.len()).map(|i| values.json_or_null(i)).collect()
        }
    })
}

/// json_build_object's object of row `i`: its arguments in pairs of a key and a value.
fn build_object(columns: &[Values], i: usize, jsonb: bool) -> DfResult<String> {
    if columns.len() % 2 == 1 {
        let name = if jsonb {
            "jsonb_build_object"
        } else {
            "json_build_object"
        };
        return Err(refusal(
            Refusal::new("22023", "argument list must have even number of elements").hint(format!(
                "The arguments of {name}() must consist of alternating keys and values."
            )),
        ));
    }
    let mut pairs = Vec::with_capacity(columns.len() / 2);
    for (n, pair) in columns.chunks(2).enumerate() {
        let Some(key) = pair[0].key(i).map_err(refusal)? else {
            return Err(refusal(match jsonb {
                true => Refusal::new(
                    "22023",
                    format!("argument {}: key must not be null", 2 * n + 1),
                ),
                false => Refusal::new("22004", "null value not allowed for object key"),
            }));
        };
        pairs.push(format!("{} : {}", escape_json(key), pair[1].json(i)));
    }
    Ok(format!("{{{}}}", pairs.join(", ")))
}

/// json_object's object of row `i`: of one text[], its elements in pairs of a key and a value
/// (or a two-dimensional array of such pairs); of two, the keys and the values. NULL where an
/// argument is.
fn object(arrays: &[ArrayRef], i: usize) -> DfResult<Option<String>> {
    let refuse = |message: &str| Err(refusal(Refusal::new("2202E", message.to_owned())));
    if arrays.iter().any(|a| a.is_null(i)) {
        return Ok(None);
    }
    // Row `i`'s elements in row-major order, and its dimensions (none where it has none).
    let texts = |array: &ArrayRef| -> DfResult<(Vec<Option<String>>, Vec<i32>)> {
        let row = array.slice(i, 1);
        let Some(row) = row.as_list_opt::<i32>() else {
            return datafusion::common::internal_err!("json_object takes text[]");
        };
        let (flat, mut dims) = crate::multidim::flatten(row)?;
        let texts = cast(&flat.value(0), &DataType::Utf8)?;
        let texts = texts
            .as_string::<i32>()
            .iter()
            .map(|t| t.map(str::to_owned));
        Ok((texts.collect(), dims.remove(0)))
    };
    let pairs: Vec<(Option<String>, Option<String>)> = match arrays {
        [both] => {
            let (texts, dims) = texts(both)?;
            match dims[..] {
                [n] if n % 2 == 1 => return refuse("array must have even number of elements"),
                [_] | [] | [_, 2] => texts
                    .chunks(2)
                    .map(|p| (p[0].clone(), p[1].clone()))
                    .collect(),
                [_, _] => return refuse("array must have two columns"),
                _ => return refuse("wrong number of array subscripts"),
            }
        }
        [keys, values] => {
            let ((keys, key_dims), (values, value_dims)) = (texts(keys)?, texts(values)?);
            if key_dims.len() > 1 || value_dims.len() > 1 {
                return refuse("wrong number of array subscripts");
            }
            if keys.len() != values.len() {
                return refuse("mismatched array dimensions");
            }
            keys.into_iter().zip(values).collect()
        }
        _ => unreachable!("json_object takes one or two arguments"),
    };
    let mut items = Vec::with_capacity(pairs.len());
    for (key, value) in pairs {
        let Some(key) = key else {
            return Err(refusal(Refusal::new(
                "22004",
                "null value not allowed for object key",
            )));
        };
        let value = value.map_or_else(|| "null".to_owned(), |v| escape_json(&v));
        items.push(format!("{} : {value}", escape_json(&key)));
    }
    Ok(Some(format!("{{{}}}", items.join(", "))))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Aggregate {
    Agg { jsonb: bool },
    ObjectAgg { jsonb: bool },
}

impl Aggregate {
    const ALL: [Aggregate; 4] = [
        Aggregate::Agg { jsonb: false },
        Aggregate::Agg { jsonb: true },
        Aggregate::ObjectAgg { jsonb: false },
        Aggregate::ObjectAgg { jsonb: true },
    ];

    fn args(self) -> usize {
        match self {
            Aggregate::Agg { .. } => 1,
            Aggregate::ObjectAgg { .. } => 2,
        }
    }

    fn jsonb(self) -> bool {
        match self {
            Aggregate::Agg { jsonb } | Aggregate::ObjectAgg { jsonb } => jsonb,
        }
    }
}

/// json_agg and json_object_agg as DataFusion's array_agg of the values (of a key and a value,
/// paired in a struct), written as json when it is evaluated: array_agg's ORDER BY, DISTINCT,
/// FILTER, NULLs and partial aggregation are Postgres's. The values are written in the default
/// styles, an accumulator having no session (a float's extra_float_digits, an interval's
/// IntervalStyle).
#[derive(Debug, PartialEq, Eq, Hash)]
struct JsonAgg {
    aggregate: Aggregate,
    inner: Arc<AggregateUDF>,
    signature: Signature,
}

impl JsonAgg {
    /// What array_agg aggregates: the value, or the key and the value paired.
    fn aggregated(&self, fields: &[FieldRef]) -> FieldRef {
        match self.aggregate {
            Aggregate::Agg { .. } => fields[0].clone(),
            Aggregate::ObjectAgg { .. } => Arc::new(Field::new(
                "pair",
                DataType::Struct(Fields::from(fields.to_vec())),
                true,
            )),
        }
    }
}

impl AggregateUDFImpl for JsonAgg {
    fn name(&self) -> &str {
        match self.aggregate {
            Aggregate::Agg { jsonb: false } => "json_agg",
            Aggregate::Agg { jsonb: true } => "jsonb_agg",
            Aggregate::ObjectAgg { jsonb: false } => "json_object_agg",
            Aggregate::ObjectAgg { jsonb: true } => "jsonb_object_agg",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field(&self, _: &[FieldRef]) -> DfResult<FieldRef> {
        Ok(json_field(self.name(), self.aggregate.jsonb()))
    }

    fn accumulator(&self, args: AccumulatorArgs) -> DfResult<Box<dyn Accumulator>> {
        let aggregated = [self.aggregated(args.expr_fields)];
        let inner = self.inner.accumulator(AccumulatorArgs {
            expr_fields: &aggregated,
            ..args
        })?;
        Ok(Box::new(JsonAccumulator {
            inner,
            aggregate: self.aggregate,
            fields: args.expr_fields.to_vec(),
            sorted: args.is_distinct && args.order_bys.is_empty(),
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DfResult<Vec<FieldRef>> {
        let aggregated = [self.aggregated(args.input_fields)];
        self.inner.state_fields(StateFieldsArgs {
            input_fields: &aggregated,
            ..args
        })
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.inner.order_sensitivity()
    }

    fn with_beneficial_ordering(
        self: Arc<Self>,
        beneficial: bool,
    ) -> DfResult<Option<Arc<dyn AggregateUDFImpl>>> {
        Ok(AggregateUDF::clone(&self.inner)
            .with_beneficial_ordering(beneficial)?
            .map(|inner| {
                Arc::new(JsonAgg {
                    aggregate: self.aggregate,
                    inner: Arc::new(inner),
                    signature: self.signature.clone(),
                }) as Arc<dyn AggregateUDFImpl>
            }))
    }
}

#[derive(Debug)]
struct JsonAccumulator {
    inner: Box<dyn Accumulator>,
    aggregate: Aggregate,
    /// The arguments' fields, whose types the json is written by.
    fields: Vec<FieldRef>,
    /// DISTINCT without an ORDER BY: the values in their type's order, as Postgres sorts them to
    /// find them, where array_agg's hash gives none.
    sorted: bool,
}

impl JsonAccumulator {
    /// The arguments as array_agg takes them: a key and a value paired, the ORDER BY's after.
    fn aggregated(&self, values: &[ArrayRef]) -> DfResult<Vec<ArrayRef>> {
        Ok(match self.aggregate {
            Aggregate::Agg { .. } => values.to_vec(),
            Aggregate::ObjectAgg { .. } => {
                let pair = StructArray::try_new(
                    Fields::from(self.fields.clone()),
                    values[..2].to_vec(),
                    None,
                )?;
                let mut aggregated: Vec<ArrayRef> = vec![Arc::new(pair)];
                aggregated.extend_from_slice(&values[2..]);
                aggregated
            }
        })
    }
}

impl Accumulator for JsonAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        let values = self.aggregated(values)?;
        self.inner.update_batch(&values)
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        let values = self.aggregated(values)?;
        self.inner.retract_batch(&values)
    }

    fn supports_retract_batch(&self) -> bool {
        self.inner.supports_retract_batch()
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        self.inner.merge_batch(states)
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        self.inner.state()
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        let jsonb = self.aggregate.jsonb();
        let ScalarValue::List(list) = self.inner.evaluate()? else {
            return datafusion::common::internal_err!("array_agg evaluated to no list");
        };
        if list.is_null(0) {
            return Ok(ScalarValue::Utf8(None));
        }
        let mut aggregated = list.value(0);
        if self.sorted {
            aggregated = sorted(&aggregated, &self.fields[0])?;
        }
        let options = FormatOptions::default();
        let json = match self.aggregate {
            // json_agg_transfn: `, ` between values, and a line break with a space before an
            // array or a record but the first.
            Aggregate::Agg { .. } => {
                let values = values(&aggregated, &self.fields[0], &options)?;
                let structured = matches!(values.category, Category::Array | Category::Composite);
                let mut out = String::from("[");
                for i in 0..aggregated.len() {
                    if i > 0 {
                        out.push_str(", ");
                        if structured && values.texts[i].is_some() {
                            out.push_str("\n ");
                        }
                    }
                    out.push_str(&values.json(i));
                }
                out.push(']');
                out
            }
            Aggregate::ObjectAgg { .. } => {
                let pairs = aggregated.as_struct();
                let keys = values(pairs.column(0), &self.fields[0], &options)?;
                let items = values(pairs.column(1), &self.fields[1], &options)?;
                let mut out = Vec::with_capacity(pairs.len());
                for i in 0..pairs.len() {
                    let Some(key) = keys.key(i).map_err(refusal)? else {
                        return Err(refusal(match jsonb {
                            true => Refusal::new("22023", "field name must not be null"),
                            false => Refusal::new("22004", "null value not allowed for object key"),
                        }));
                    };
                    out.push(format!("{} : {}", escape_json(key), items.json(i)));
                }
                format!("{{ {} }}", out.join(", "))
            }
        };
        Ok(ScalarValue::Utf8(Some(match jsonb {
            true => self::jsonb(&json)?,
            false => json,
        })))
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.inner.size()
    }
}
