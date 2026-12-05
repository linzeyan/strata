//! pgvector's `vector` (D47). The leaves store `vector(n)` columns with pgvector; DataFusion holds
//! the values as List<Float32>, which the distance functions and operators here read; clients get
//! pgvector's text (`[1,2,3]`) and binary forms under a type named vector. Every List<Float32> is a
//! vector: strata stores no arrays, so the only other ones are what array functions return.

use std::sync::{Arc, LazyLock};

use bytes::{Buf, BufMut, BytesMut};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, Float32Array, Float64Array, Int32Array, ListArray,
    RecordBatch, StringArray, StringBuilder,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float32Type, Schema, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::internal_err;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, DataFusionError, Result as DfResult, ScalarValue};
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::expr::{Alias, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    Cast, ColumnarValue, Expr, ExprSchemable, LogicalPlan, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, TryCast, Volatility,
};
use datafusion::optimizer::AnalyzerRule;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{self, BinaryOperator, Ident, ObjectName};
use datafusion::sql::unparser::Unparser;
use datafusion::sql::unparser::dialect::{Dialect, IntervalStyle, PostgreSqlDialect};
use pgwire::api::portal::Portal;
use pgwire::api::results::{FieldFormat, FieldInfo};
use pgwire::api::stmt::StoredStatement;
use pgwire::error::PgWireResult;
use pgwire::types::format::float_digits::ExtraFloatDigits;
use tokio_postgres::types::{FromSql, IsNull, Kind, ToSql, Type};

use crate::server::Refusal;

/// The oid clients know strata's vector by. pgvector's own differs on every server it is
/// installed on, so clients look it up by name in pg_type (pgcatalog.rs), which lists this one.
/// Above the oids datafusion-pg-catalog counts out to tables from 16384.
pub const OID: u32 = 70_000;

/// pgvector's VECTOR_MAX_DIM.
pub const MAX_DIM: usize = 16_000;

/// The field metadata a `vector(n)` cast carries its dimensions in, for the cast to check them.
const DIMS: &str = "strata.vector.dims";

/// The Postgres type of vectors: strata's to clients; to a leaf, binary COPY sends no oid, and
/// its rows are read by name (`is_vector`).
pub static PG_TYPE: LazyLock<Type> =
    LazyLock::new(|| Type::new("vector".into(), OID, Kind::Simple, "public".into()));

pub fn is_pg_vector(ty: &Type) -> bool {
    ty.name() == "vector"
}

pub fn data_type() -> DataType {
    DataType::List(Arc::new(Field::new_list_field(DataType::Float32, true)))
}

/// A real[]'s list is marked on its item (datafusion::sql::utils::float4_item).
pub fn is_vector(ty: &DataType) -> bool {
    matches!(ty, DataType::List(item) if *item.data_type() == DataType::Float32
        && !datafusion::sql::utils::is_float4_item(item))
}

/// The type `vector` and `vector(n)` are planned as.
pub fn sql_field(dims: Option<u16>) -> FieldRef {
    let field = Field::new("", data_type(), true);
    let field = match dims {
        Some(dims) => field.with_metadata([(DIMS.to_owned(), dims.to_string())].into()),
        None => field,
    };
    Arc::new(field)
}

fn is_text(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

fn check_element(x: f32) -> Result<f32, Refusal> {
    if x.is_nan() {
        return Err(Refusal::new("22000", "NaN not allowed in vector"));
    }
    if x.is_infinite() {
        return Err(Refusal::new(
            "22000",
            "infinite value not allowed in vector",
        ));
    }
    Ok(x)
}

fn check_dims(dims: usize) -> Result<(), Refusal> {
    if dims < 1 {
        return Err(Refusal::new(
            "22000",
            "vector must have at least 1 dimension",
        ));
    }
    if dims > MAX_DIM {
        return Err(Refusal::new(
            "54000",
            format!("vector cannot have more than {MAX_DIM} dimensions"),
        ));
    }
    Ok(())
}

pub fn check_expected(expected: Option<u16>, dims: usize) -> Result<(), Refusal> {
    match expected {
        Some(expected) if usize::from(expected) != dims => Err(Refusal::new(
            "22000",
            format!("expected {expected} dimensions, not {dims}"),
        )),
        _ => Ok(()),
    }
}

/// pgvector's vector_in: `[1, 2.5, -3e2]`, with whitespace around the brackets and elements.
/// Appends the elements to `out`; returns how many.
pub fn parse_into(text: &str, out: &mut Vec<f32>) -> Result<usize, Refusal> {
    let invalid = || {
        Refusal::new(
            "22P02",
            format!("invalid input syntax for type vector: \"{text}\""),
        )
    };
    let bytes = text.as_bytes();
    let space = |c: u8| matches!(c, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c);
    let skip = |at: &mut usize| {
        while *at < bytes.len() && space(bytes[*at]) {
            *at += 1;
        }
    };
    let mut at = 0;
    skip(&mut at);
    if bytes.get(at) != Some(&b'[') {
        return Err(invalid());
    }
    at += 1;
    skip(&mut at);
    if bytes.get(at) == Some(&b']') {
        return Err(Refusal::new(
            "22000",
            "vector must have at least 1 dimension",
        ));
    }
    let start = out.len();
    loop {
        if out.len() - start == MAX_DIM {
            check_dims(MAX_DIM + 1)?;
        }
        skip(&mut at);
        let end = at + float_len(&bytes[at..]);
        if end == at {
            return Err(invalid());
        }
        let token = &text[at..end];
        let x: f32 = token.parse().map_err(|_| invalid())?;
        // strtof's ERANGE: a finite number too large for a float.
        if x.is_infinite() && !token.to_ascii_lowercase().contains("inf") {
            return Err(Refusal::new(
                "22003",
                format!("\"{token}\" is out of range for type vector"),
            ));
        }
        out.push(check_element(x)?);
        at = end;
        skip(&mut at);
        match bytes.get(at) {
            Some(b',') => at += 1,
            Some(b']') => {
                at += 1;
                break;
            }
            _ => return Err(invalid()),
        }
    }
    skip(&mut at);
    if at != bytes.len() {
        return Err(invalid());
    }
    Ok(out.len() - start)
}

/// The length of the number strtof reads at the start of `s`: a sign, digits with a decimal point
/// and an exponent, or inf, infinity and nan in any case.
fn float_len(s: &[u8]) -> usize {
    let mut at = usize::from(matches!(s.first(), Some(b'+' | b'-')));
    let rest = s[at..].to_ascii_lowercase();
    for word in ["infinity", "inf", "nan"] {
        if rest.starts_with(word.as_bytes()) {
            return at + word.len();
        }
    }
    let digits = |at: &mut usize| {
        let from = *at;
        while s.get(*at).is_some_and(u8::is_ascii_digit) {
            *at += 1;
        }
        *at - from
    };
    let mut count = digits(&mut at);
    if s.get(at) == Some(&b'.') {
        let mut after = at + 1;
        let fraction = digits(&mut after);
        if count + fraction > 0 {
            count += fraction;
            at = after;
        }
    }
    if count == 0 {
        return 0;
    }
    if matches!(s.get(at), Some(b'e' | b'E')) {
        let mut after = at + 1 + usize::from(matches!(s.get(at + 1), Some(b'+' | b'-')));
        if digits(&mut after) > 0 {
            at = after;
        }
    }
    at
}

/// pgvector's vector_out: each element as Postgres prints a real, the shortest text that reads
/// back as it.
pub fn write_text(values: &[f32], out: &mut String) {
    static FLOAT4: ExtraFloatDigits = ExtraFloatDigits(1);
    out.push('[');
    for (i, v) in values.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&FLOAT4.format_f32(*v));
    }
    out.push(']');
}

/// pgvector's binary format, vector_send: the dimensions as an int2, an unused int2 (0), then
/// each element as a big-endian float4.
pub fn write_binary(values: &[f32], out: &mut BytesMut) {
    out.put_i16(values.len() as i16);
    out.put_i16(0);
    for v in values {
        out.put_f32(*v);
    }
}

/// pgvector's vector_recv. Appends the elements to `out`; returns how many.
pub fn decode_into(mut raw: &[u8], out: &mut Vec<f32>) -> Result<usize, Refusal> {
    let bad = || Refusal::new("22P03", "incorrect binary data format for type vector");
    if raw.len() < 4 {
        return Err(bad());
    }
    let dims = raw.get_i16();
    let unused = raw.get_i16();
    check_dims(dims.max(0) as usize)?;
    if unused != 0 {
        return Err(Refusal::new(
            "22000",
            format!("expected unused to be 0, not {unused}"),
        ));
    }
    let dims = dims as usize;
    if raw.len() != dims * 4 {
        return Err(bad());
    }
    out.reserve(dims);
    for _ in 0..dims {
        out.push(check_element(raw.get_f32())?);
    }
    Ok(dims)
}

/// A vector in pgvector's binary format, as a leaf sends it; read into a column by `Builder`.
#[derive(Debug)]
pub struct Raw<'a>(pub &'a [u8]);

impl<'a> FromSql<'a> for Raw<'a> {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw))
    }

    fn accepts(ty: &Type) -> bool {
        is_pg_vector(ty)
    }
}

/// A vector's elements, written in pgvector's binary format (binary COPY to a leaf).
#[derive(Debug)]
pub struct Elements<'a>(pub &'a [f32]);

impl ToSql for Elements<'_> {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        write_binary(self.0, out);
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        is_pg_vector(ty)
    }

    tokio_postgres::types::to_sql_checked!();
}

/// Builds a vector column a row at a time.
pub struct Builder {
    offsets: Vec<i32>,
    values: Vec<f32>,
    valid: Vec<bool>,
}

impl Builder {
    pub fn with_capacity(rows: usize) -> Self {
        let mut offsets = Vec::with_capacity(rows + 1);
        offsets.push(0);
        Self {
            offsets,
            values: Vec::new(),
            valid: Vec::with_capacity(rows),
        }
    }

    /// Appends the row `fill` writes the elements of.
    pub fn append(
        &mut self,
        fill: impl FnOnce(&mut Vec<f32>) -> Result<usize, Refusal>,
    ) -> Result<(), Refusal> {
        let start = self.values.len();
        if let Err(e) = fill(&mut self.values) {
            self.values.truncate(start);
            return Err(e);
        }
        self.offsets.push(self.values.len() as i32);
        self.valid.push(true);
        Ok(())
    }

    pub fn append_null(&mut self) {
        self.offsets.push(self.values.len() as i32);
        self.valid.push(false);
    }

    pub fn finish(self) -> ListArray {
        let nulls = self
            .valid
            .contains(&false)
            .then(|| NullBuffer::from(self.valid));
        ListArray::new(
            Arc::new(Field::new_list_field(DataType::Float32, true)),
            OffsetBuffer::new(ScalarBuffer::from(self.offsets)),
            Arc::new(Float32Array::from(self.values)),
            nulls,
        )
    }
}

/// A vector column of the leaves' rows.
pub fn from_raw(values: Vec<Option<Raw<'_>>>) -> Result<ArrayRef, Refusal> {
    let mut builder = Builder::with_capacity(values.len());
    for value in values {
        match value {
            Some(Raw(raw)) => builder.append(|out| decode_into(raw, out))?,
            None => builder.append_null(),
        }
    }
    Ok(Arc::new(builder.finish()))
}

/// Text values as a vector column, of `dims` dimensions if given.
pub fn from_text(text: &dyn Array, dims: Option<u16>) -> Result<ArrayRef, Refusal> {
    let text = cast(text, &DataType::Utf8).map_err(|e| Refusal::new("22P02", e.to_string()))?;
    let text = text.as_string::<i32>();
    let mut builder = Builder::with_capacity(text.len());
    for value in text.iter() {
        match value {
            Some(value) => builder.append(|out| {
                let n = parse_into(value, out)?;
                check_expected(dims, n)?;
                Ok(n)
            })?,
            None => builder.append_null(),
        }
    }
    Ok(Arc::new(builder.finish()))
}

/// The rows of a vector column; also of a vector scalar, the same in every row.
pub struct Rows<'a> {
    list: &'a ListArray,
    values: &'a [f32],
    scalar: bool,
}

impl<'a> Rows<'a> {
    /// `None` for an array of NULL type, whose rows are all NULL.
    pub fn new(array: &'a ArrayRef, scalar: bool) -> DfResult<Option<Self>> {
        if *array.data_type() == DataType::Null {
            return Ok(None);
        }
        let Some(list) = array.as_list_opt::<i32>() else {
            return Err(DataFusionError::Internal(format!(
                "a vector of type {}",
                array.data_type()
            )));
        };
        let values = list
            .values()
            .as_primitive_opt::<Float32Type>()
            .ok_or_else(|| DataFusionError::Internal("a vector of other than real".into()))?
            .values();
        Ok(Some(Self {
            list,
            values,
            scalar,
        }))
    }

    pub fn get(&self, row: usize) -> Option<&'a [f32]> {
        let row = if self.scalar { 0 } else { row };
        if self.list.is_null(row) {
            return None;
        }
        let offsets = self.list.value_offsets();
        Some(&self.values[offsets[row] as usize..offsets[row + 1] as usize])
    }
}

/// The elements of a vector literal; `None` for NULL.
pub fn literal(value: &ScalarValue) -> Option<Vec<f32>> {
    let array = value.to_array().ok()?;
    let rows = Rows::new(&array, true).ok()??;
    rows.get(0).map(<[f32]>::to_vec)
}

/// The text of each vector of a column.
pub fn text_array(array: &ArrayRef) -> DfResult<StringArray> {
    let mut out = StringBuilder::with_capacity(array.len(), array.len() * 16);
    let mut line = String::new();
    let rows = Rows::new(array, false)?;
    for row in 0..array.len() {
        match rows.as_ref().and_then(|r| r.get(row)) {
            Some(v) => {
                line.clear();
                write_text(v, &mut line);
                out.append_value(&line);
            }
            None => out.append_null(),
        }
    }
    Ok(out.finish())
}

/// The vector columns of `batch` as clients read them: text, or pgvector's binary format for the
/// columns `binary` names. arrow-pg sends text and bytes as they are, under the vector type
/// `fields` give these columns.
pub fn for_client(batch: RecordBatch, binary: impl Fn(usize) -> bool) -> DfResult<RecordBatch> {
    let schema = batch.schema();
    if !schema.fields().iter().any(|f| is_vector(f.data_type())) {
        return Ok(batch);
    }
    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut columns = Vec::with_capacity(schema.fields().len());
    for (i, (field, column)) in schema.fields().iter().zip(batch.columns()).enumerate() {
        if !is_vector(field.data_type()) {
            fields.push(field.clone());
            columns.push(column.clone());
            continue;
        }
        let column: ArrayRef = if binary(i) {
            let rows = Rows::new(column, false)?;
            let mut out = BinaryBuilder::with_capacity(column.len(), 0);
            let mut bytes = BytesMut::new();
            for row in 0..column.len() {
                match rows.as_ref().and_then(|r| r.get(row)) {
                    Some(v) => {
                        bytes.clear();
                        write_binary(v, &mut bytes);
                        out.append_value(&bytes);
                    }
                    None => out.append_null(),
                }
            }
            Arc::new(out.finish())
        } else {
            Arc::new(text_array(column)?)
        };
        fields.push(Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(column.data_type().clone()),
        ));
        columns.push(column);
    }
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
        columns,
    )?)
}

/// `for_client` for the extended protocol's columns, each in the format the client asked for.
pub fn for_fields(batch: RecordBatch, fields: &[FieldInfo]) -> DfResult<RecordBatch> {
    for_client(batch, |i| {
        fields.get(i).map(|f| f.format()) == Some(FieldFormat::Binary)
    })
}

/// The type a parameter of `ty` is described as, and the field type of a result column.
pub fn pg_type(ty: &DataType) -> PgWireResult<Type> {
    if is_vector(ty) {
        return Ok(PG_TYPE.clone());
    }
    // A multidimensional array is its elements' array type, as one dimension's (multidim.rs).
    arrow_pg::datatypes::into_pg_type(&crate::multidim::flat_type(ty))
}

/// The values `portal` binds, as arrow-pg's deserialize_parameters decodes them, except vectors
/// and dates, times and intervals. A parameter the client declared a vector, or left undeclared
/// where the plan wants one, is read here from pgvector's text or binary form: arrow-pg would read
/// it as a real[]. A date, timestamp, timestamptz, time or interval in text is read as Postgres's
/// input functions read it, in the session's DateStyle and zone (`cx`, datetime.rs): arrow-pg
/// reads ISO 8601 only, and a timestamptz without an offset as UTC. In binary, ±infinity (the
/// ends of i64 and i32, an interval's every field's) is those ends (types Micros, Days; datetime
/// INTERVAL_INFINITY), which arrow-pg refuses, decodes as NULL or overflows.
pub fn bound_values<S: Clone + Default>(
    portal: &Portal<S>,
    types: &[Option<&DataType>],
    cx: &crate::datetime::Context,
) -> anyhow::Result<datafusion::common::ParamValues> {
    use arrow_pg::datatypes::df::deserialize_parameters;
    use datafusion::common::ParamValues;

    enum Datetime<'a> {
        End(bool),
        Text(&'a str),
        // A time's microseconds, which arrow-pg reads through NaiveTime: 24:00:00 wraps to 0.
        Time(i64),
    }
    let declared = |i: usize| portal.statement.parameter_types.get(i).cloned().flatten();
    let vectors: Vec<usize> = (0..portal.parameter_len())
        .filter(|&i| match declared(i) {
            Some(ty) if is_pg_vector(&ty) => true,
            None => types.get(i).copied().flatten().is_some_and(is_vector),
            Some(ty) => {
                ty == Type::UNKNOWN && types.get(i).copied().flatten().is_some_and(is_vector)
            }
        })
        .collect();
    let datetimes: Vec<(usize, Datetime)> = (0..portal.parameter_len())
        .filter_map(|i| {
            let raw = portal.parameters.get(i)?.as_deref()?;
            let ty = match declared(i) {
                Some(ty) if ty != Type::UNKNOWN => ty,
                _ => arrow_pg::datatypes::into_pg_type(types.get(i).copied().flatten()?).ok()?,
            };
            let datetime = [
                Type::TIMESTAMP,
                Type::TIMESTAMPTZ,
                Type::DATE,
                Type::TIME,
                Type::INTERVAL,
            ]
            .contains(&ty);
            fn end(raw: &[u8]) -> Option<bool> {
                match raw.len() {
                    8 => match i64::from_be_bytes(raw.try_into().ok()?) {
                        i64::MAX => Some(true),
                        i64::MIN => Some(false),
                        _ => None,
                    },
                    4 => match i32::from_be_bytes(raw.try_into().ok()?) {
                        i32::MAX => Some(true),
                        i32::MIN => Some(false),
                        _ => None,
                    },
                    // An interval's microseconds, days and months.
                    16 => match (end(&raw[..8])?, end(&raw[8..12])?, end(&raw[12..])?) {
                        (true, true, true) => Some(true),
                        (false, false, false) => Some(false),
                        _ => None,
                    },
                    _ => None,
                }
            }
            match portal.parameter_format.is_binary(i) {
                _ if !datetime => None,
                true if ty == Type::TIME => {
                    Some((i, Datetime::Time(i64::from_be_bytes(raw.try_into().ok()?))))
                }
                true => end(raw).map(|positive| (i, Datetime::End(positive))),
                false => Some((i, Datetime::Text(std::str::from_utf8(raw).ok()?))),
            }
        })
        .collect();
    if vectors.is_empty() && datetimes.is_empty() {
        return Ok(deserialize_parameters(portal, types)?);
    }
    // arrow-pg reads the others; in place of each vector, a text NULL.
    let mut rest: Portal<S> = Portal::default();
    let mut hints = portal.statement.parameter_types.clone();
    hints.resize(portal.parameter_len(), None);
    let mut types = types.to_vec();
    types.resize(portal.parameter_len(), None);
    rest.parameters = portal.parameters.clone();
    for &i in &vectors {
        hints[i] = Some(Type::TEXT);
        types[i] = Some(&DataType::Utf8);
        rest.parameters[i] = None;
    }
    // A NULL of the parameter's type, which the value read below replaces.
    for &(i, _) in &datetimes {
        rest.parameters[i] = None;
    }
    rest.statement = Arc::new(StoredStatement::new(
        portal.statement.id.clone(),
        portal.statement.statement.clone(),
        hints,
    ));
    rest.parameter_format = portal.parameter_format.clone();
    let ParamValues::List(mut values) = deserialize_parameters(&rest, &types)? else {
        unreachable!("deserialize_parameters returns a list");
    };
    for i in vectors {
        let mut builder = Builder::with_capacity(1);
        match &portal.parameters[i] {
            None => builder.append_null(),
            Some(raw) if portal.parameter_format.is_binary(i) => builder
                .append(|out| decode_into(raw, out))
                .map_err(|e| pgwire::error::PgWireError::ApiError(Box::new(e)))?,
            Some(raw) => {
                let text = std::str::from_utf8(raw)
                    .map_err(|e| pgwire::error::PgWireError::ApiError(Box::new(e)))?;
                builder
                    .append(|out| parse_into(text, out))
                    .map_err(|e| pgwire::error::PgWireError::ApiError(Box::new(e)))?
            }
        }
        values[i].value = ScalarValue::List(Arc::new(builder.finish()));
    }
    for (i, datetime) in datetimes {
        let ty = values[i].value.data_type();
        values[i].value =
            match datetime {
                Datetime::End(positive) => crate::pgtypes::end_of(&ty, positive)?,
                Datetime::Time(micros) => {
                    if !(0..=crate::datetime::USECS_PER_DAY).contains(&micros) {
                        anyhow::bail!("time out of range");
                    }
                    ScalarValue::Time64Microsecond(Some(micros)).cast_to(&ty)?
                }
                Datetime::Text(text) => {
                    // Read in Postgres's units, a timestamptz in the session's zone, then held as
                    // arrow-pg holds the type.
                    let read_as = match &ty {
                        DataType::Timestamp(_, zone) => DataType::Timestamp(
                            TimeUnit::Microsecond,
                            zone.as_ref().map(|zone| match &cx.zone {
                                Some(session) => session.to_string().into(),
                                None => zone.clone(),
                            }),
                        ),
                        DataType::Time64(_) => DataType::Time64(TimeUnit::Microsecond),
                        other => other.clone(),
                    };
                    let text: ArrayRef = Arc::new(StringArray::from(vec![text]));
                    let options = datafusion::arrow::compute::CastOptions {
                        safe: false,
                        ..Default::default()
                    };
                    let read = crate::types::values_from_text(&text, &read_as, &options, cx)
                        .map_err(|e| match e {
                            datafusion::arrow::error::ArrowError::ExternalError(e) => {
                                match e.downcast::<crate::server::Refusal>() {
                                    Ok(refusal) => anyhow::Error::new(*refusal),
                                    Err(e) => anyhow::anyhow!(e),
                                }
                            }
                            e => e.into(),
                        })?;
                    let read = match read_as == ty {
                        true => read,
                        false => datafusion::arrow::compute::cast(&read, &ty)?,
                    };
                    ScalarValue::try_from_array(&read, 0)?
                }
            };
    }
    Ok(ParamValues::List(values))
}

/// Registers the functions, the operators and the casts.
pub fn install(ctx: &SessionContext) -> anyhow::Result<()> {
    let state = ctx.state_ref();
    let mut state = state.write();
    state.register_expr_planner(Arc::new(Operators))?;
    // DataFusion's inner_product of arrays, with its alias dot_product, which pgvector lacks and a
    // rebuilt state would otherwise register DataFusion's under, and inner_product again.
    state.deregister_udf("inner_product")?;
    for metric in Metric::ALL {
        state.register_udf(Arc::new(ScalarUDF::new_from_impl(Distance::new(metric))))?;
    }
    for udf in [
        VectorFn::new("vector_dims"),
        VectorFn::new("vector_norm"),
        VectorFn::new("l2_normalize"),
    ] {
        state.register_udf(Arc::new(ScalarUDF::new_from_impl(udf)))?;
    }
    drop(state);
    ctx.add_analyzer_rule(Arc::new(Casts));
    Ok(())
}

/// Whether a function is one of the distances.
pub fn is_distance(name: &str) -> bool {
    Metric::ALL.iter().any(|m| m.name() == name)
}

/// Whether a function is one of these.
fn is_vector_function(name: &str) -> bool {
    Metric::ALL.iter().any(|m| m.name() == name)
        || matches!(
            name,
            "vector_dims" | "vector_norm" | "l2_normalize" | "vector_in" | "vector_out"
        )
}

/// `expr` for the leaves' pgvector (table::leaf_sql): each vector value as its text cast to vector,
/// which `LeafDialect` writes as `'[1,2]'::vector`. The unparser would write an array.
pub fn for_leaves(expr: Expr) -> DfResult<Expr> {
    Ok(expr
        .transform(|e| {
            Ok(match e {
                Expr::Literal(value, _) if is_vector(&value.data_type()) => {
                    let text = match &value {
                        ScalarValue::List(list) if !list.is_null(0) => {
                            let mut text = String::new();
                            write_text(
                                list.value(0).as_primitive::<Float32Type>().values(),
                                &mut text,
                            );
                            Some(text)
                        }
                        _ => None,
                    };
                    Transformed::yes(Expr::ScalarFunction(ScalarFunction::new_udf(
                        Arc::new(VectorCast::udf(None, false)),
                        vec![Expr::Literal(ScalarValue::Utf8(text), None)],
                    )))
                }
                e => Transformed::no(e),
            })
        })?
        .data)
}

/// The unparser's Postgres dialect, which writes the distances as pgvector's operators, the ones
/// its indexes answer (`ORDER BY v <-> '[1,2]'::vector`), and `vector_in` / `vector_out` as casts.
pub struct LeafDialect;

impl Dialect for LeafDialect {
    fn scalar_function_to_sql_overrides(
        &self,
        unparser: &Unparser,
        name: &str,
        args: &[Expr],
    ) -> DfResult<Option<ast::Expr>> {
        let nested = |e: &Expr| {
            Ok::<_, DataFusionError>(ast::Expr::Nested(Box::new(unparser.expr_to_sql(e)?)))
        };
        let cast = |to: &str| match args {
            [arg] => Ok(Some(ast::Expr::Cast {
                kind: ast::CastKind::DoubleColon,
                expr: Box::new(nested(arg)?),
                data_type: ast::DataType::Custom(ObjectName::from(vec![Ident::new(to)]), vec![]),
                array: false,
                format: None,
            })),
            _ => internal_err!("{name} takes one argument"),
        };
        let op = match name {
            "vector_in" => return cast("vector"),
            "vector_out" => return cast("text"),
            // The session's zone is the leaf's (D61): its casts give what these do.
            "strata_text" => return cast("text"),
            "to_local_time" => return cast("timestamp"),
            "jsonb_in" => return cast("jsonb"),
            // The leaves compare floats by value already.
            crate::types::FLOAT_KEY => return Ok(Some(nested(&args[0])?)),
            // And intervals by their span.
            crate::intervals::INTERVAL_KEY => return Ok(Some(nested(&args[0])?)),
            // And bpchars without their trailing spaces.
            crate::bpchar::BPCHAR_KEY => return Ok(Some(nested(&args[0])?)),
            // Postgres's own EXTRACT, a numeric (extract.rs).
            crate::extract::EXTRACT => {
                let [field, source] = args else {
                    return internal_err!("{name} takes two arguments");
                };
                let Expr::Literal(ScalarValue::Utf8(Some(field)), _) = field else {
                    return internal_err!("{name}'s field is a text literal");
                };
                return Ok(Some(ast::Expr::Extract {
                    field: ast::DateTimeField::Custom(Ident::new(field)),
                    syntax: ast::ExtractSyntax::From,
                    expr: Box::new(nested(source)?),
                }));
            }
            // Postgres computes ±infinity so itself (pgtypes keep_ends).
            "strata_finite" | "strata_date_in_timestamp" => return Ok(Some(nested(&args[0])?)),
            "strata_ends" | "strata_refuse_ends" => return Ok(Some(nested(&args[1])?)),
            // pgtypes.rs's input and output functions, the casts they stand for.
            name if let Some(to) = crate::pgtypes::leaf_cast(name, args) => {
                return Ok(Some(ast::Expr::Cast {
                    kind: ast::CastKind::DoubleColon,
                    expr: Box::new(nested(&args[0])?),
                    data_type: ast::DataType::Custom(
                        ObjectName::from(vec![Ident::new(to)]),
                        vec![],
                    ),
                    array: false,
                    format: None,
                }));
            }
            name if let Some(op) = crate::json::leaf_operator_symbol(name) => op,
            name if let Some(op) = crate::macaddr::leaf_operator_symbol(name) => op,
            name if let Some(op) = crate::inet::leaf_operator_symbol(name) => op,
            name if let Some(op) = crate::range::leaf_operator_symbol(name) => op,
            name if let Some(op) = crate::tsfns::leaf_operator_symbol(name) => op,
            crate::macaddr::BITWISE_NOT => {
                return Ok(Some(ast::Expr::UnaryOp {
                    op: ast::UnaryOperator::BitwiseNot,
                    expr: Box::new(nested(&args[0])?),
                }));
            }
            name if let Some(op) = crate::datemath::leaf_operator_symbol(name) => op,
            // substring's pattern forms, whose functions Postgres has by no names of their own.
            "textregexsubstr" | crate::pgregex::SIMILAR_SUBSTRING => {
                let [source, pattern, escape @ ..] = args else {
                    return internal_err!("{name} takes two or three arguments");
                };
                return Ok(Some(ast::Expr::Substring {
                    expr: Box::new(nested(source)?),
                    substring_from: Some(Box::new(nested(pattern)?)),
                    substring_for: match escape {
                        [escape] => Some(Box::new(nested(escape)?)),
                        _ => None,
                    },
                    special: false,
                    shorthand: false,
                }));
            }
            // Postgres's substr and strpos take text only; substring and position, a bit string
            // too (bits.rs). position has only its `IN` form in Postgres's grammar.
            "substr" => return Ok(Some(unparser.scalar_function_to_sql("substring", args)?)),
            "strpos" => {
                let [string, substring] = args else {
                    return internal_err!("strpos takes two arguments");
                };
                return Ok(Some(ast::Expr::Position {
                    expr: Box::new(nested(substring)?),
                    r#in: Box::new(nested(string)?),
                }));
            }
            "l2_distance" => "<->",
            "cosine_distance" => "<=>",
            "vector_negative_inner_product" => "<#>",
            "l1_distance" => "<+>",
            // Postgres's round(float8) is rint, as the cast to an integer (`round(f)` in the
            // plan) is; PostgreSqlDialect's cast to numeric would round halves away from zero.
            "round" if args.len() == 1 => return Ok(None),
            _ => {
                return PostgreSqlDialect {}.scalar_function_to_sql_overrides(unparser, name, args);
            }
        };
        let [a, b] = args else {
            return internal_err!("{name} takes two arguments");
        };
        Ok(Some(ast::Expr::Nested(Box::new(ast::Expr::BinaryOp {
            left: Box::new(nested(a)?),
            op: BinaryOperator::Custom(op.to_owned()),
            right: Box::new(nested(b)?),
        }))))
    }

    // The rest as PostgreSqlDialect has them.
    fn use_array_keyword_for_array_literals(&self) -> bool {
        PostgreSqlDialect {}.use_array_keyword_for_array_literals()
    }

    fn supports_qualify(&self) -> bool {
        PostgreSqlDialect {}.supports_qualify()
    }

    fn requires_derived_table_alias(&self) -> bool {
        PostgreSqlDialect {}.requires_derived_table_alias()
    }

    fn supports_empty_select_list(&self) -> bool {
        PostgreSqlDialect {}.supports_empty_select_list()
    }

    fn identifier_quote_style(&self, identifier: &str) -> Option<char> {
        PostgreSqlDialect {}.identifier_quote_style(identifier)
    }

    fn interval_style(&self) -> IntervalStyle {
        PostgreSqlDialect {}.interval_style()
    }

    fn float64_ast_dtype(&self) -> ast::DataType {
        PostgreSqlDialect {}.float64_ast_dtype()
    }

    fn int8_cast_dtype(&self) -> ast::DataType {
        PostgreSqlDialect {}.int8_cast_dtype()
    }
}

/// Whether a function's arguments are vectors, so that a placeholder in one is bound as a vector.
pub fn takes_vectors(name: &str) -> bool {
    is_vector_function(name) && !matches!(name, "vector_in" | "vector_out")
}

/// The distances, under pgvector's function names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Metric {
    L2,
    Cosine,
    InnerProduct,
    NegativeInnerProduct,
    L1,
}

impl Metric {
    const ALL: [Metric; 5] = [
        Self::L2,
        Self::Cosine,
        Self::InnerProduct,
        Self::NegativeInnerProduct,
        Self::L1,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::L2 => "l2_distance",
            Self::Cosine => "cosine_distance",
            Self::InnerProduct => "inner_product",
            Self::NegativeInnerProduct => "vector_negative_inner_product",
            Self::L1 => "l1_distance",
        }
    }

    /// The distance function `name`, if it is one.
    pub(crate) fn of_function(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|m| m.name() == name)
    }

    /// The operator class of pgvector's indexes that orders by this distance, if any: none
    /// orders by the inner product itself, only by its negative (`<#>`).
    pub(crate) fn opclass(self) -> Option<&'static str> {
        match self {
            Self::L2 => Some("vector_l2_ops"),
            Self::Cosine => Some("vector_cosine_ops"),
            Self::NegativeInnerProduct => Some("vector_ip_ops"),
            Self::L1 => Some("vector_l1_ops"),
            Self::InnerProduct => None,
        }
    }

    pub(crate) fn of_opclass(opclass: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|m| m.opclass() == Some(opclass))
    }

    /// As pgvector computes it: sums in float, the result in double.
    pub(crate) fn distance(self, a: &[f32], b: &[f32]) -> f64 {
        let dot = |a: &[f32], b: &[f32]| f64::from(sum(a, b, Term::Dot));
        match self {
            Self::L2 => f64::from(sum(a, b, Term::L2)).sqrt(),
            Self::InnerProduct => dot(a, b),
            Self::NegativeInnerProduct => -dot(a, b),
            Self::L1 => f64::from(sum(a, b, Term::L1)),
            Self::Cosine => {
                let similarity = dot(a, b) / (dot(a, a) * dot(b, b)).sqrt();
                if similarity.is_nan() {
                    return f64::NAN;
                }
                1.0 - similarity.clamp(-1.0, 1.0)
            }
        }
    }
}

/// What a distance sums for each pair of elements.
#[derive(Clone, Copy)]
enum Term {
    Dot,
    L2,
    L1,
}

impl Term {
    /// `acc` plus this pair's term, the multiply-add `fused` or not.
    #[inline(always)]
    fn add(self, acc: f32, x: f32, y: f32, fused: bool) -> f32 {
        match self {
            Self::Dot if fused => x.mul_add(y, acc),
            Self::Dot => acc + x * y,
            Self::L2 => {
                let d = x - y;
                if fused {
                    d.mul_add(d, acc)
                } else {
                    acc + d * d
                }
            }
            Self::L1 => acc + (x - y).abs(),
        }
    }
}

/// pgvector's sums as GCC compiles its loops for the CPU this runs on (with -fassociative-math, so
/// not in order): the same lanes, reduced the same way, the multiply-adds fused where pgvector's
/// are. Bit for bit pgvector 0.8.1's for 800 random pairs of 1 to 40 dimensions, on aarch64 and on
/// x86-64 with FMA (emulated).
fn sum(a: &[f32], b: &[f32], term: Term) -> f32 {
    #[cfg(target_arch = "x86_64")]
    {
        // pgvector's distances are target_clones("default", "fma").
        if std::arch::is_x86_feature_detected!("fma") {
            // SAFETY: the CPU has FMA, and the AVX it implies.
            return unsafe { sum_fma(a, b, term) };
        }
        // GCC's baseline, SSE: four lanes, their halves added, nothing fused. Not compared with
        // pgvector: no CPU here lacks FMA.
        let (mut lanes, at) = run::<4>(a, b, term, false);
        lanes = [lanes[0] + lanes[2], lanes[1] + lanes[3], 0.0, 0.0];
        tail(lanes[0] + lanes[1], &a[at..], &b[at..], term, false)
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        // NEON's four lanes, added pairwise (faddp); GCC fuses multiply-adds by default
        // (-ffp-contract=fast).
        let (lanes, at) = run::<4>(a, b, term, true);
        let total = (lanes[0] + lanes[1]) + (lanes[2] + lanes[3]);
        tail(total, &a[at..], &b[at..], term, true)
    }
}

/// The FMA clone: AVX's eight lanes; their halves carried into four lanes for the next four
/// elements, if there are four; those lanes' halves added; multiply-adds fused.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx,fma")]
unsafe fn sum_fma(a: &[f32], b: &[f32], term: Term) -> f32 {
    let (wide, mut at) = run::<8>(a, b, term, true);
    let mut lanes: [f32; 4] = std::array::from_fn(|k| wide[k] + wide[k + 4]);
    if a.len() - at >= 4 {
        for (k, lane) in lanes.iter_mut().enumerate() {
            *lane = term.add(*lane, a[at + k], b[at + k], true);
        }
        at += 4;
    }
    let total = (lanes[0] + lanes[2]) + (lanes[1] + lanes[3]);
    tail(total, &a[at..], &b[at..], term, true)
}

/// `W` lanes over the elements in whole runs of `W`; the lanes, and where the runs end.
#[inline(always)]
fn run<const W: usize>(a: &[f32], b: &[f32], term: Term, fused: bool) -> ([f32; W], usize) {
    let mut lanes = [0f32; W];
    let (chunks_a, chunks_b) = (a.chunks_exact(W), b.chunks_exact(W));
    let end = chunks_a.len() * W;
    for (x, y) in chunks_a.zip(chunks_b) {
        for k in 0..W {
            lanes[k] = term.add(lanes[k], x[k], y[k], fused);
        }
    }
    (lanes, end)
}

/// The elements past the lanes, added in order.
#[inline(always)]
fn tail(mut total: f32, a: &[f32], b: &[f32], term: Term, fused: bool) -> f32 {
    for (x, y) in a.iter().zip(b) {
        total = term.add(total, *x, *y, fused);
    }
    total
}

fn different(a: &[f32], b: &[f32]) -> DataFusionError {
    refusal(Refusal::new(
        "22000",
        format!("different vector dimensions {} and {}", a.len(), b.len()),
    ))
}

/// The arguments' types the functions take: a vector, or what casts to one (text, a numeric
/// array); Postgres has no function for the others.
fn vector_args(name: &str, types: &[DataType]) -> DfResult<Vec<DataType>> {
    let castable = |ty: &DataType| match ty {
        DataType::Null => true,
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            item.data_type().is_numeric() || *item.data_type() == DataType::Null
        }
        ty => is_text(ty),
    };
    if !types.iter().all(castable) {
        let types: Vec<String> = types.iter().map(ToString::to_string).collect();
        return Err(refusal(Refusal::new(
            "42883",
            format!("function {name}({}) does not exist", types.join(", ")),
        )));
    }
    Ok(vec![data_type(); types.len()])
}

/// The rows of each argument, and the row count.
fn arg_rows(args: &ScalarFunctionArgs) -> DfResult<(Vec<(ArrayRef, bool)>, usize)> {
    let scalar = args
        .args
        .iter()
        .all(|a| matches!(a, ColumnarValue::Scalar(_)));
    let rows = if scalar { 1 } else { args.number_rows };
    let arrays = args
        .args
        .iter()
        .map(|a| {
            Ok(match a {
                ColumnarValue::Array(array) => (array.clone(), false),
                ColumnarValue::Scalar(value) => (value.to_array_of_size(1)?, true),
            })
        })
        .collect::<DfResult<Vec<_>>>()?;
    Ok((arrays, rows))
}

/// One row's value as the function's result: a scalar when every argument was one.
fn result(array: ArrayRef, args: &ScalarFunctionArgs) -> DfResult<ColumnarValue> {
    if args
        .args
        .iter()
        .all(|a| matches!(a, ColumnarValue::Scalar(_)))
    {
        return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &array, 0,
        )?));
    }
    Ok(ColumnarValue::Array(array))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Distance {
    metric: Metric,
    signature: Signature,
}

impl Distance {
    fn new(metric: Metric) -> Self {
        Self {
            metric,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for Distance {
    fn name(&self) -> &str {
        self.metric.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        if types.len() != 2 {
            return Err(refusal(Refusal::new(
                "42883",
                format!("function {} takes two vectors", self.name()),
            )));
        }
        vector_args(self.name(), types)
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Float64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let (arrays, rows) = arg_rows(&args)?;
        let a = Rows::new(&arrays[0].0, arrays[0].1)?;
        let b = Rows::new(&arrays[1].0, arrays[1].1)?;
        let mut out = Vec::with_capacity(rows);
        for row in 0..rows {
            let (Some(x), Some(y)) = (
                a.as_ref().and_then(|a| a.get(row)),
                b.as_ref().and_then(|b| b.get(row)),
            ) else {
                out.push(None);
                continue;
            };
            if x.len() != y.len() {
                return Err(different(x, y));
            }
            out.push(Some(self.metric.distance(x, y)));
        }
        result(Arc::new(Float64Array::from(out)), &args)
    }
}

/// vector_dims, vector_norm and l2_normalize, of one vector.
#[derive(Debug, PartialEq, Eq, Hash)]
struct VectorFn {
    name: &'static str,
    signature: Signature,
}

impl VectorFn {
    fn new(name: &'static str) -> Self {
        Self {
            name,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for VectorFn {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        if types.len() != 1 {
            return Err(refusal(Refusal::new(
                "42883",
                format!("function {} takes one vector", self.name),
            )));
        }
        vector_args(self.name, types)
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(match self.name {
            "vector_dims" => DataType::Int32,
            "vector_norm" => DataType::Float64,
            _ => data_type(),
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let (arrays, rows) = arg_rows(&args)?;
        let input = Rows::new(&arrays[0].0, arrays[0].1)?;
        let get = |row| input.as_ref().and_then(|r| r.get(row));
        let array: ArrayRef = match self.name {
            "vector_dims" => Arc::new(Int32Array::from_iter(
                (0..rows).map(|r| get(r).map(|v| v.len() as i32)),
            )),
            "vector_norm" => Arc::new(Float64Array::from_iter((0..rows).map(|r| get(r).map(norm)))),
            _ => {
                let mut builder = Builder::with_capacity(rows);
                for row in 0..rows {
                    match get(row) {
                        Some(v) => builder.append(|out| normalize(v, out)).map_err(refusal)?,
                        None => builder.append_null(),
                    }
                }
                Arc::new(builder.finish())
            }
        };
        result(array, &args)
    }
}

/// pgvector's vector_norm, summed in double.
fn norm(v: &[f32]) -> f64 {
    v.iter()
        .map(|x| f64::from(*x) * f64::from(*x))
        .sum::<f64>()
        .sqrt()
}

/// pgvector's l2_normalize: the vector over its norm; a zero vector stays as it is.
fn normalize(v: &[f32], out: &mut Vec<f32>) -> Result<usize, Refusal> {
    let norm = norm(v);
    for x in v {
        let y = if norm > 0.0 {
            (f64::from(*x) / norm) as f32
        } else {
            *x
        };
        if y.is_infinite() {
            return Err(Refusal::new("22003", "value out of range: overflow"));
        }
        out.push(y);
    }
    Ok(v.len())
}

/// Text to a vector, of `dims` dimensions if the cast names them (`'[1,2]'::vector(2)`); and a
/// vector to its text. Made by `Casts` only: Arrow casts text to a list of one element, and a
/// list to `[1.0, 2.0]`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct VectorCast {
    dims: Option<u16>,
    to_text: bool,
    signature: Signature,
}

impl VectorCast {
    fn udf(dims: Option<u16>, to_text: bool) -> ScalarUDF {
        ScalarUDF::new_from_impl(Self {
            dims,
            to_text,
            signature: Signature::any(1, Volatility::Immutable),
        })
    }
}

impl ScalarUDFImpl for VectorCast {
    fn name(&self) -> &str {
        if self.to_text {
            "vector_out"
        } else {
            "vector_in"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(if self.to_text {
            DataType::Utf8
        } else {
            data_type()
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let (arrays, _) = arg_rows(&args)?;
        let input = &arrays[0].0;
        let array: ArrayRef = if self.to_text {
            Arc::new(text_array(input)?)
        } else {
            from_text(input.as_ref(), self.dims).map_err(refusal)?
        };
        result(array, &args)
    }
}

/// pgvector's operators, as its functions: `<->` l2_distance, `<=>` cosine_distance, `<#>`
/// vector_negative_inner_product and `<+>` l1_distance (ddl::parse makes one operator of the
/// three tokens sqlparser reads `<+>` as). DataFusion would read `<=>` as IS NOT DISTINCT FROM,
/// MySQL's meaning; Postgres has only pgvector's.
#[derive(Debug)]
struct Operators;

impl ExprPlanner for Operators {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> DfResult<PlannerResult<RawBinaryExpr>> {
        let (metric, op) = match &expr.op {
            // A tsquery's is tsquery_phrase (tsfns.rs).
            BinaryOperator::LtDashGt
                if crate::tsfns::is_tsquery(&expr.left, schema)
                    || crate::tsfns::is_tsquery(&expr.right, schema) =>
            {
                return Ok(PlannerResult::Original(expr));
            }
            BinaryOperator::LtDashGt => (Metric::L2, "<->"),
            BinaryOperator::Spaceship => (Metric::Cosine, "<=>"),
            BinaryOperator::Custom(op) if op == "<#>" => (Metric::NegativeInnerProduct, "<#>"),
            BinaryOperator::Custom(op) if op == "<+>" => (Metric::L1, "<+>"),
            _ => return Ok(PlannerResult::Original(expr)),
        };
        // Named as written, as json.rs names `->`.
        let name = format!(
            "{} {op} {}",
            crate::json::repr(&expr.left),
            crate::json::repr(&expr.right)
        );
        let call = Expr::ScalarFunction(ScalarFunction {
            func: Arc::new(ScalarUDF::new_from_impl(Distance::new(metric))),
            args: vec![expr.left, expr.right],
        });
        Ok(PlannerResult::Planned(Expr::Alias(Alias::new(
            call,
            None::<&str>,
            name,
        ))))
    }
}

/// Casts between text and vectors as pgvector's input and output functions (`VectorCast`). An
/// analyzer rule: after type coercion, which adds the casts of INSERT and UPDATE values and of
/// the functions' text arguments, and before the optimizer folds constant casts.
#[derive(Debug)]
struct Casts;

impl AnalyzerRule for Casts {
    fn name(&self) -> &str {
        "strata_vector_casts"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> DfResult<LogicalPlan> {
        let plan = plan.transform_up_with_subqueries(|plan| {
            let mut schema = merge_schema(&plan.inputs());
            if let LogicalPlan::TableScan(scan) = &plan {
                schema.merge(&DFSchema::try_from_qualified_schema(
                    scan.table_name.clone(),
                    &scan.source.schema(),
                )?);
            }
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let rewritten = expr.transform_up(|e| {
                    let (inner, field) = match &e {
                        Expr::Cast(Cast { expr, field })
                        | Expr::TryCast(TryCast { expr, field }) => (expr, field),
                        _ => return Ok(Transformed::no(e)),
                    };
                    let from = inner.get_type(&schema)?;
                    let to = field.data_type();
                    if is_vector(to) && is_text(&from) {
                        let dims = field.metadata().get(DIMS).and_then(|d| d.parse().ok());
                        let call = VectorCast::udf(dims, false).call(vec![*inner.clone()]);
                        return Ok(Transformed::yes(call));
                    }
                    if is_text(to) && is_vector(&from) {
                        let call = VectorCast::udf(None, true).call(vec![*inner.clone()]);
                        let call = match to {
                            DataType::Utf8 => call,
                            to => Expr::Cast(Cast::new(Box::new(call), to.clone())),
                        };
                        return Ok(Transformed::yes(call));
                    }
                    Ok(Transformed::no(e))
                })?;
                Ok(rewritten.update_data(|e| name.restore(e)))
            })
        })?;
        Ok(plan.data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(values: &[f32]) -> String {
        let mut out = String::new();
        write_text(values, &mut out);
        out
    }

    fn parse(text: &str) -> Result<Vec<f32>, String> {
        let mut out = Vec::new();
        parse_into(text, &mut out)
            .map(|_| out)
            .map_err(|e| e.to_string())
    }

    // A real[] is a List<Float32> too: were it taken for a vector, its values would print as
    // `[1.5]`, take vector casts and be sent as pgvector's type.
    #[test]
    fn real_arrays_are_not_vectors() {
        use crate::types::{Element, PgType};
        let real = PgType::Array(Element::Float4, 1);
        assert!(is_vector(&data_type()));
        assert!(is_vector(&PgType::Vector { dims: 3 }.arrow()));
        assert!(!is_vector(&real.arrow()));
        assert_eq!(
            PgType::of_field(&Field::new("a", real.arrow(), true)),
            Some(real)
        );
        assert_eq!(PgType::of_field(&Field::new("v", data_type(), true)), None);
    }

    // pgvector's vector_in: what it reads, and the errors clients see for what it does not.
    #[test]
    fn text_reads_as_pgvector_reads_it() {
        assert_eq!(parse("[1,2,3]").unwrap(), [1.0, 2.0, 3.0]);
        assert_eq!(parse(" [ 1.5 , -2e1,+.5 ] ").unwrap(), [1.5, -20.0, 0.5]);
        assert_eq!(parse("[1.]").unwrap(), [1.0]);
        assert_eq!(parse("[1e-50]").unwrap(), [0.0]);
        for bad in [
            "1,2", "[1,2", "[1,,2]", "[1 2]", "[1]x", "[a]", "[1e]", "[-]", "",
        ] {
            let e = parse(bad).unwrap_err();
            assert!(
                e.contains("invalid input syntax for type vector"),
                "{bad}: {e}"
            );
        }
        assert!(parse("[]").unwrap_err().contains("at least 1 dimension"));
        assert!(parse("[1,NaN]").unwrap_err().contains("NaN not allowed"));
        assert!(parse("[inf]").unwrap_err().contains("infinite value"));
        assert!(parse("[-Infinity]").unwrap_err().contains("infinite value"));
        assert!(parse("[1e39]").unwrap_err().contains("out of range"));
        let long = format!("[{}]", vec!["1"; MAX_DIM + 1].join(","));
        assert!(parse(&long).unwrap_err().contains("more than 16000"));
    }

    // vector_out prints each element as float4out does; psql and every client show these.
    #[test]
    fn text_prints_as_pgvector_prints_it() {
        assert_eq!(text(&[1.0, 2.0, 3.0]), "[1,2,3]");
        assert_eq!(text(&[0.1, -1.5, 1e-7, 1e20]), "[0.1,-1.5,1e-07,1e+20]");
        assert_eq!(text(&[1.0 / 3.0]), "[0.33333334]");
        let v = [0.1f32, f32::MAX, -f32::MIN_POSITIVE];
        assert_eq!(
            parse(&text(&v)).unwrap(),
            v,
            "text reads back as the same floats"
        );
    }

    #[test]
    fn binary_round_trips_and_checks() {
        let mut bytes = BytesMut::new();
        write_binary(&[1.0, -2.5], &mut bytes);
        assert_eq!(bytes.as_ref(), [0, 2, 0, 0, 63, 128, 0, 0, 192, 32, 0, 0]);
        let mut out = Vec::new();
        assert_eq!(decode_into(&bytes, &mut out).unwrap(), 2);
        assert_eq!(out, [1.0, -2.5]);
        assert!(decode_into(&bytes[..10], &mut Vec::new()).is_err());
        assert!(decode_into(&[0, 0, 0, 0], &mut Vec::new()).is_err());
        assert!(decode_into(&[0, 1, 0, 1, 0, 0, 0, 0], &mut Vec::new()).is_err());
    }

    // The distances pgvector defines, on vectors long enough to use every lane and the remainder.
    #[test]
    fn distances_match_their_definitions() {
        let a: Vec<f32> = (0..19).map(|i| i as f32 * 0.5 - 3.0).collect();
        let b: Vec<f32> = (0..19).map(|i| (i * i) as f32 * 0.1 - 1.0).collect();
        let (a64, b64): (Vec<f64>, Vec<f64>) = (
            a.iter().map(|x| f64::from(*x)).collect(),
            b.iter().map(|x| f64::from(*x)).collect(),
        );
        let dot: f64 = a64.iter().zip(&b64).map(|(x, y)| x * y).sum();
        let na: f64 = a64.iter().map(|x| x * x).sum::<f64>().sqrt();
        let nb: f64 = b64.iter().map(|x| x * x).sum::<f64>().sqrt();
        let l2: f64 = a64
            .iter()
            .zip(&b64)
            .map(|(x, y)| (x - y).powi(2))
            .sum::<f64>()
            .sqrt();
        let l1: f64 = a64.iter().zip(&b64).map(|(x, y)| (x - y).abs()).sum();
        let close = |got: f64, want: f64| (got - want).abs() <= 1e-5 * want.abs().max(1.0);
        assert!(close(Metric::L2.distance(&a, &b), l2));
        assert!(close(Metric::L1.distance(&a, &b), l1));
        assert!(close(Metric::InnerProduct.distance(&a, &b), dot));
        assert!(close(Metric::NegativeInnerProduct.distance(&a, &b), -dot));
        assert!(close(
            Metric::Cosine.distance(&a, &b),
            1.0 - dot / (na * nb)
        ));
        assert_eq!(
            Metric::Cosine.distance(&a, &a),
            0.0,
            "clamped at similarity 1"
        );
        assert!(Metric::Cosine.distance(&[0.0, 0.0], &[1.0, 1.0]).is_nan());
        assert!((norm(&[3.0, 4.0]) - 5.0).abs() < 1e-12);
        let mut unit = Vec::new();
        normalize(&[3.0, 4.0], &mut unit).unwrap();
        assert_eq!(unit, [0.6, 0.8]);
    }
}
