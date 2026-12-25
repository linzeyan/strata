//! Postgres types DataFusion has no type for, or reads and writes as text otherwise: uuid and json,
//! held as Utf8 marked with their type; bytea, as Binary; one-dimensional arrays, as List. Their
//! input and output functions, the casts that call them, and the binary forms the leaves send and
//! take.
//!
//! uuid is its canonical text, lowercase with hyphens: in byte order as Postgres orders uuids, and
//! hashed as text when it is a shard key. Every value strata stores went through `canonical_inputs`
//! (ShardedSink) or the leaves' uuid_out.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, Int32Array, ListArray, RecordBatch,
    StringArray, StringBuilder, UInt32Array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::{SortOptions, cast};
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Field, FieldRef, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit, Schema,
    Time64MicrosecondType, TimeUnit, TimestampMicrosecondType, UInt32Type,
};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::ParamValues;
use datafusion::common::config::ConfigOptions;
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, DataFusionError, Result as DfResult, ScalarValue, plan_err};
use datafusion::execution::FunctionRegistry;
use datafusion::functions_aggregate::first_last::first_value_udaf;
use datafusion::functions_nested::array_has::{array_has_all_udf, array_has_any_udf};
use datafusion::functions_nested::expr_fn::array_dims;
use datafusion::logical_expr::expr::{AggregateFunction, InList, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Between, BinaryExpr, Cast, ColumnarValue, Expr,
    ExprSchemable, LogicalPlan, Operator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, SortExpr, TryCast, Volatility, lit,
};
use datafusion::optimizer::AnalyzerRule;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::BinaryOperator as SqlOperator;
use pgwire::api::portal::Portal;
use pgwire::api::results::{FieldFormat, FieldInfo};
use pgwire::api::stmt::StoredStatement;
use pgwire::types::ToSqlText;
use pgwire::types::format::FormatOptions;
use rust_decimal::Decimal;
use tokio_postgres::types::{FromSql, IsNull, Kind, ToSql, Type};

use crate::jsonb::check_json;
use crate::server::Refusal;
use crate::types::{CellColumn, Element, PgType, TableDef};
use datafusion_pg_catalog::pg_catalog::oid_field::{OID_ALIAS_KEY, REG_TYPE_KEY};

type BoxError = Box<dyn std::error::Error + Sync + Send>;

/// The field metadata that marks a Utf8 column as uuid, json, numeric, varchar or bpchar.
const PG_TYPE: &str = "strata.pg_type";

/// The field metadata of a cast's type modifier, which Arrow's types do not hold: varchar(n)'s n,
/// timestamp(p)'s p. The Casts rule applies it (`Modifier`).
const TYPMOD: &str = "strata.typmod";

/// `field` with the type modifier `typmod`.
pub fn with_typmod(field: Field, typmod: u64) -> FieldRef {
    let mut metadata = field.metadata().clone();
    metadata.insert(TYPMOD.to_owned(), typmod.to_string());
    Arc::new(field.with_metadata(metadata))
}

/// `field` marked as a column of `ty`, uuid, json, jsonpath, numeric, varchar, bpchar or their
/// arrays (jsonb's too); other types as they are.
pub fn mark(field: Field, ty: PgType) -> Field {
    let name = match ty {
        PgType::Uuid
        | PgType::Json
        | PgType::Jsonpath
        | PgType::NumericText { .. }
        | PgType::Varchar { .. }
        | PgType::Bpchar { .. }
        | PgType::Name
        | PgType::Oid
        | PgType::Macaddr
        | PgType::Macaddr8
        | PgType::Bit { .. }
        | PgType::Varbit { .. }
        | PgType::Money
        | PgType::Timetz
        | PgType::Xml
        | PgType::Geo(_)
        | PgType::Inet
        | PgType::Cidr
        | PgType::Tsvector
        | PgType::Tsquery
        | PgType::Range(_)
        | PgType::Enum { .. }
        | PgType::Composite { .. }
        | PgType::Array(
            Element::Varchar { .. }
            | Element::Bpchar { .. }
            | Element::Name
            | Element::Json
            | Element::Jsonb
            | Element::Uuid
            | Element::Jsonpath
            | Element::Oid
            | Element::Char
            | Element::Macaddr
            | Element::Macaddr8
            | Element::Bit { .. }
            | Element::Varbit { .. }
            | Element::Money
            | Element::Timetz
            | Element::Xml
            | Element::Geo(_)
            | Element::Inet
            | Element::Cidr
            | Element::Enum { .. }
            | Element::Tsvector
            | Element::Tsquery
            | Element::Range(_),
            _,
        ) => ty.name(),
        _ => return field,
    };
    let mut metadata = field.metadata().clone();
    metadata.insert(PG_TYPE.to_owned(), name);
    field.with_metadata(metadata)
}

/// Whether `field` holds uuids: Utf8 marked so. DataFusion carries the mark through casts, but a
/// cast to text is Utf8View (map_string_types_to_utf8view), which is text again.
pub fn is_uuid(field: &Field) -> bool {
    marked(field) == Some("uuid")
}

pub fn is_json(field: &Field) -> bool {
    marked(field) == Some("json")
}

pub fn is_xml(field: &Field) -> bool {
    marked(field) == Some("xml")
}

/// The user's enum `field` holds (enums.rs), by its oid.
pub fn enum_oid(field: &Field) -> Option<u32> {
    crate::enums::leaf_oid(marked(field)?)
}

pub fn is_macaddr(field: &Field) -> bool {
    marked(field) == Some("macaddr")
}

/// The geometric type `field` holds (geo.rs), text marked so.
pub fn geo(field: &Field) -> Option<crate::geo::Geo> {
    marked(field).and_then(crate::geo::Geo::of)
}

pub fn is_macaddr8(field: &Field) -> bool {
    marked(field) == Some("macaddr8")
}

/// Whether `field` holds inet's or cidr's keys (inet.rs).
pub fn is_inet(field: &Field) -> bool {
    marked(field) == Some("inet")
}

pub fn is_cidr(field: &Field) -> bool {
    marked(field) == Some("cidr")
}

/// Whether `field` is an inet or a cidr: one key, which either reads as the other.
pub fn is_network(field: &Field) -> bool {
    is_inet(field) || is_cidr(field)
}

pub fn is_tsvector(field: &Field) -> bool {
    marked(field) == Some("tsvector")
}

pub fn is_tsquery(field: &Field) -> bool {
    marked(field) == Some("tsquery")
}

/// The range type `field` holds (range.rs), text marked so.
pub fn range(field: &Field) -> Option<crate::range::Sub> {
    marked(field).and_then(crate::range::Sub::of)
}

/// Whether `field` is bit or bit varying (bits.rs): its length, and whether it varies.
pub fn bit_len(field: &Field) -> Option<(Option<u32>, bool)> {
    match PgType::from_typname(marked(field)?)? {
        PgType::Bit { len } => Some((len, false)),
        PgType::Varbit { len } => Some((len, true)),
        _ => None,
    }
}

pub fn is_bit(field: &Field) -> bool {
    bit_len(field).is_some()
}

/// Whether `field` is bit's or bit varying's array, and whether it varies.
fn bit_list(field: &Field) -> Option<bool> {
    match marked_element(field)? {
        Element::Bit { .. } => Some(false),
        Element::Varbit { .. } => Some(true),
        _ => None,
    }
}

pub fn is_jsonpath(field: &Field) -> bool {
    marked(field) == Some("jsonpath")
}

/// Whether `field` holds numeric as its text (numeric.rs), and its numeric(precision, scale).
pub fn numeric_typmod(field: &Field) -> Option<Option<(u16, u16)>> {
    match PgType::from_typname(marked(field)?)? {
        PgType::NumericText { typmod } => Some(typmod),
        _ => None,
    }
}

pub fn is_numeric(field: &Field) -> bool {
    numeric_typmod(field).is_some()
}

/// Whether `field` is varchar, and its length.
pub fn varchar_len(field: &Field) -> Option<Option<u32>> {
    match PgType::from_typname(marked(field)?)? {
        PgType::Varchar { len } => Some(len),
        _ => None,
    }
}

pub fn is_varchar(field: &Field) -> bool {
    varchar_len(field).is_some()
}

/// Whether `field` is char(n) or bpchar, and its length.
pub fn bpchar_len(field: &Field) -> Option<Option<u32>> {
    match PgType::from_typname(marked(field)?)? {
        PgType::Bpchar { len } => Some(len),
        _ => None,
    }
}

pub fn is_bpchar(field: &Field) -> bool {
    bpchar_len(field).is_some()
}

pub fn is_name(field: &Field) -> bool {
    marked(field) == Some("name")
}

/// Whether `field` holds oids: UInt32 marked so, which a UInt32 DataFusion computes is not.
pub fn is_oid(field: &Field) -> bool {
    *field.data_type() == DataType::UInt32
        && field.metadata().get(PG_TYPE).is_some_and(|t| t == "oid")
}

/// Whether `field` holds money: Int64 of cents marked so (money.rs), which an Int64 DataFusion
/// computes is not.
pub fn is_money(field: &Field) -> bool {
    *field.data_type() == DataType::Int64
        && field.metadata().get(PG_TYPE).is_some_and(|t| t == "money")
}

/// Whether `field` holds timetz: Int64 of a time and zone marked so (timetz.rs), which an Int64
/// DataFusion computes is not.
pub fn is_timetz(field: &Field) -> bool {
    *field.data_type() == DataType::Int64
        && field.metadata().get(PG_TYPE).is_some_and(|t| t == "timetz")
}

/// Whether a value is cast to `field` by the field, not its type: an oid, a `"char"`, a money
/// and their arrays, which strata's casts read off the marks (an int4's bits, a text's first
/// byte, cash_in's cents) where the type alone is a UInt32's, a text's or an Int64's. An xml and
/// an xml[], which xml_in reads by the session's xmloption, the leaves' always content. A
/// geometric type and its arrays, text whose input geo.rs reads where the type alone is a text's.
/// An inet, a cidr and their arrays, whose keys inet_in and cidr_in make of the text. A user's
/// enum, which its enum_in reads (COPY's text), and its array, which a cast to text[] would
/// write as labels.
pub fn cast_by_field(field: &Field) -> bool {
    is_oid(field)
        || is_money(field)
        || is_timetz(field)
        || is_xml(field)
        || is_network(field)
        || is_tsquery(field)
        || enum_oid(field).is_some()
        || crate::pgcatalog::is_char(field)
        || geo(field).is_some()
        || matches!(
            typed_list(field),
            Some(
                Element::Oid
                    | Element::Char
                    | Element::Money
                    | Element::Timetz
                    | Element::Xml
                    | Element::Geo(_)
                    | Element::Inet
                    | Element::Cidr
                    | Element::Enum { .. }
            )
        )
}

/// The element of `field` where it is a varchar(n)[], a char(n)[], a json[], a jsonb[], a uuid[]
/// or a jsonpath[]: a list of text whose field is marked so (mark).
pub fn string_list(field: &Field) -> Option<Element> {
    let DataType::List(item) = field.data_type() else {
        return None;
    };
    if *item.data_type() != DataType::Utf8 {
        return None;
    }
    match PgType::from_typname(field.metadata().get(PG_TYPE)?)? {
        PgType::Array(
            element @ (Element::Varchar { .. }
            | Element::Bpchar { .. }
            | Element::Name
            | Element::Json
            | Element::Jsonb
            | Element::Uuid
            | Element::Jsonpath
            | Element::Macaddr
            | Element::Macaddr8
            | Element::Bit { .. }
            | Element::Varbit { .. }
            | Element::Xml
            | Element::Geo(_)
            | Element::Inet
            | Element::Cidr
            | Element::Enum { .. }
            | Element::Tsvector
            | Element::Tsquery
            | Element::Range(_)),
            _,
        ) => Some(element),
        _ => None,
    }
}

/// Whether `ty` is an array of numeric's text, a numeric[]: `ARRAY[1, 2.5]`, `'{1,2.5}'::numeric[]`.
/// The mark is the element field's, which the list type carries where schemas drop a field's own.
pub fn is_numeric_list(ty: &DataType) -> bool {
    matches!(ty, DataType::List(item) if is_numeric(item))
}

/// Whether `field` is a tsquery or text that lost its mark on the way (named_struct's fields, a
/// folded literal's).
pub fn may_be_tsquery(field: &Field) -> bool {
    *field.data_type() == DataType::Utf8 && matches!(marked(field), None | Some("tsquery"))
}

fn marked(field: &Field) -> Option<&str> {
    (*field.data_type() == DataType::Utf8)
        .then(|| field.metadata().get(PG_TYPE).map(String::as_str))
        .flatten()
}

/// The type clients are told a column has, where arrow-pg would tell text.
pub fn wire_type(field: &Field) -> Option<Type> {
    if is_uuid(field) {
        Some(Type::UUID)
    } else if is_macaddr(field) {
        Some(Type::MACADDR)
    } else if is_macaddr8(field) {
        Some(Type::MACADDR8)
    } else if is_inet(field) {
        Some(Type::INET)
    } else if is_cidr(field) {
        Some(Type::CIDR)
    } else if is_tsvector(field) {
        Some(Type::TS_VECTOR)
    } else if is_tsquery(field) {
        Some(Type::TSQUERY)
    } else if let Some(sub) = range(field) {
        Some(sub.wire())
    } else if let Some((_, varying)) = bit_len(field) {
        Some(match varying {
            true => Type::VARBIT,
            false => Type::BIT,
        })
    } else if is_json(field) {
        Some(Type::JSON)
    } else if is_xml(field) {
        Some(Type::XML)
    } else if let Some(g) = geo(field) {
        Some(g.wire())
    } else if let Some(oid) = enum_oid(field) {
        Some(crate::enums::wire_type(oid))
    } else if let Some(oid) = crate::composite::of_field(field) {
        Some(crate::composite::wire_type(oid))
    } else if is_jsonpath(field) {
        Some(Type::JSONPATH)
    } else if is_numeric(field) {
        Some(Type::NUMERIC)
    } else if is_numeric_list(field.data_type()) {
        Some(Type::NUMERIC_ARRAY)
    } else if is_varchar(field) {
        Some(Type::VARCHAR)
    } else if is_bpchar(field) {
        Some(Type::BPCHAR)
    } else if is_name(field) {
        Some(Type::NAME)
    } else if is_oid(field) {
        Some(Type::OID)
    } else if is_money(field) {
        Some(Type::MONEY)
    } else if is_timetz(field) {
        Some(Type::TIMETZ)
    } else if let Some(
        element @ (Element::Oid | Element::Char | Element::Money | Element::Timetz),
    ) = typed_list(field)
    {
        Some(PgType::Array(element, 1).wire())
    } else if let Some(Element::Enum { oid }) = string_list(field) {
        Some(crate::enums::wire_array_type(oid))
    } else {
        string_list(field).map(|element| PgType::Array(element, 1).wire())
    }
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// `expr` with each inet or cidr literal (a bound parameter's key) as its input's text, for a
/// worker: datafusion-proto drops a literal's metadata, and inet_in reads an unmarked key as text,
/// which a key is not. A key already under its input becomes that input's text; one alone, the
/// input of its text.
pub fn network_literals_as_inputs(expr: Expr) -> DfResult<Expr> {
    let key = |e: &Expr| match e {
        Expr::Literal(ScalarValue::Utf8(Some(key)), Some(metadata)) => {
            match metadata.inner().get(PG_TYPE).map(String::as_str) {
                Some("inet") => Some((key.clone(), false)),
                Some("cidr") => Some((key.clone(), true)),
                _ => None,
            }
        }
        _ => None,
    };
    Ok(expr
        .transform_down(|e| {
            if let Expr::ScalarFunction(f) = &e
                && let Some(kind) = match f.name() {
                    "strata_inet_in" => Some(InOut::InetIn),
                    "strata_cidr_in" => Some(InOut::CidrIn),
                    _ => None,
                }
                && let [arg] = f.args.as_slice()
                && let Some((key, cidr)) = key(arg)
            {
                // cidr_in of an inet's key is inet_to_cidr's (invoke), which masks it.
                let text = match kind == InOut::CidrIn && !cidr {
                    true => crate::inet::to_cidr(&key).and_then(|k| crate::inet::text(&k, true)),
                    false => crate::inet::text(&key, cidr),
                };
                let call = kind.call(vec![lit(text.map_err(refusal)?)]);
                return Ok(Transformed::new(call, true, TreeNodeRecursion::Jump));
            }
            Ok(match key(&e) {
                Some((key, cidr)) => {
                    let text = crate::inet::text(&key, cidr).map_err(refusal)?;
                    let kind = if cidr { InOut::CidrIn } else { InOut::InetIn };
                    Transformed::yes(kind.call(vec![lit(text)]))
                }
                None => Transformed::no(e),
            })
        })?
        .data)
}

// ---------------------------------------------------------------------------------------------
// "char"

/// `array`, lists of any dimensions of `"char"`s, with each element as charout writes it: text,
/// `\300` past 127, as array_out writes them.
pub fn char_items(array: &ArrayRef) -> DfResult<ArrayRef> {
    let DataType::List(_) = array.data_type() else {
        return map_text(array, |t| Ok(Some(char_out(t)))).map_err(refusal);
    };
    let list = array.as_list::<i32>();
    let values = char_items(list.values())?;
    Ok(Arc::new(ListArray::try_new(
        Arc::new(Field::new_list_field(values.data_type().clone(), true)),
        list.offsets().clone(),
        values,
        list.nulls().cloned(),
    )?))
}

/// `"char"` bytes, as the leaves and binary input give them, each as the char of its value
/// (PgType::Char); the zero byte is empty text, as charout writes it.
pub fn chars(bytes: Vec<Option<i8>>) -> ArrayRef {
    Arc::new(
        (bytes.into_iter())
            .map(|b| b.map(|b| char_text(b as u8)))
            .collect::<StringArray>(),
    )
}

fn char_text(byte: u8) -> String {
    match byte {
        0 => String::new(),
        byte => char::from(byte).to_string(),
    }
}

/// The byte of a `"char"` as strata holds it (chars), 0 for empty text.
pub fn char_byte(text: &str) -> Result<i8, Refusal> {
    let mut chars = text.chars();
    match (chars.next(), chars.next()) {
        (None, _) => Ok(0),
        (Some(c), None) if u32::from(c) <= 0xFF => Ok(u32::from(c) as u8 as i8),
        _ => Err(Refusal::new(
            "XX000",
            format!("\"char\" holds one byte, not \"{text}\""),
        )),
    }
}

/// charin: `\ooo` is the byte of that octal number (wrapped, as Postgres's char cast does), any
/// other text its first byte, which a character past ASCII has more of; empty text the zero byte.
pub fn char_in(text: &str) -> String {
    let octal = |b: u8| (b'0'..=b'7').contains(&b);
    let byte = match text.as_bytes() {
        [b'\\', a, b, c] if octal(*a) && octal(*b) && octal(*c) => {
            ((u32::from(a - b'0') << 6) + (u32::from(b - b'0') << 3) + u32::from(c - b'0')) as u8
        }
        bytes => bytes.first().copied().unwrap_or(0),
    };
    char_text(byte)
}

/// charout: the byte itself, `\ooo` where its high bit is set, empty for the zero byte.
pub fn char_out(text: &str) -> String {
    match text.chars().next().map(u32::from) {
        Some(byte @ 0x80..=0xFF) => format!("\\{:03o}", byte),
        _ => text.to_owned(),
    }
}

// ---------------------------------------------------------------------------------------------
// uuid

/// uuid_in: 32 hex digits, a hyphen allowed after any group of four but the last, the whole in
/// braces or not.
pub fn parse_uuid(text: &str) -> Result<[u8; 16], Refusal> {
    let invalid = || {
        Refusal::new(
            "22P02",
            format!("invalid input syntax for type uuid: \"{text}\""),
        )
        .literal(text)
    };
    let mut src = text.as_bytes();
    let braces = src.first() == Some(&b'{');
    if braces {
        src = &src[1..];
    }
    let mut out = [0; 16];
    for (i, byte) in out.iter_mut().enumerate() {
        let (Some(high), Some(low)) = (
            src.first().and_then(|&c| (c as char).to_digit(16)),
            src.get(1).and_then(|&c| (c as char).to_digit(16)),
        ) else {
            return Err(invalid());
        };
        *byte = (high << 4 | low) as u8;
        src = &src[2..];
        if src.first() == Some(&b'-') && i % 2 == 1 && i < 15 {
            src = &src[1..];
        }
    }
    if braces {
        if src.first() != Some(&b'}') {
            return Err(invalid());
        }
        src = &src[1..];
    }
    if !src.is_empty() {
        return Err(invalid());
    }
    Ok(out)
}

/// uuid_out: lowercase, hyphenated 8-4-4-4-12.
pub fn uuid_text(bytes: &[u8; 16]) -> String {
    let mut out = String::with_capacity(36);
    for (i, b) in bytes.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            out.push('-');
        }
        out.push_str(&format!("{b:02x}"));
    }
    out
}

/// Text as the uuid it spells, in canonical form.
pub fn canonical_uuid(text: &str) -> Result<String, Refusal> {
    parse_uuid(text).map(|bytes| uuid_text(&bytes))
}

/// A uuid as its canonical text, for the leaves' rows and binary COPY.
#[derive(Debug)]
pub struct UuidText(pub String);

impl<'a> FromSql<'a> for UuidText {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
        let bytes: &[u8; 16] = raw.try_into().map_err(|_| "a uuid is 16 bytes")?;
        Ok(Self(uuid_text(bytes)))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::UUID
    }
}

/// A uuid's text as its 16 bytes, as Postgres's uuid_recv reads them.
#[derive(Debug)]
pub struct UuidCell<'a>(pub &'a str);

impl ToSql for UuidCell<'_> {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        out.put_slice(&parse_uuid(self.0)?);
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::UUID
    }

    tokio_postgres::types::to_sql_checked!();
}

/// json's text, which is also its binary form.
#[derive(Debug)]
pub struct JsonText<'a>(pub &'a str);

impl<'a> FromSql<'a> for JsonText<'a> {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
        Ok(Self(std::str::from_utf8(raw)?))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::JSON
    }
}

impl ToSql for JsonText<'_> {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        out.put_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::JSON
    }

    tokio_postgres::types::to_sql_checked!();
}

/// jsonpath's text, whose binary form is a version byte of 1 and the text (jsonpath_send).
#[derive(Debug)]
pub struct JsonpathText<'a>(pub &'a str);

impl<'a> FromSql<'a> for JsonpathText<'a> {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
        match raw.split_first() {
            Some((1, text)) => Ok(Self(std::str::from_utf8(text)?)),
            Some((version, _)) => {
                Err(format!("unsupported jsonpath version number: {version}").into())
            }
            None => Err("insufficient data left in message".into()),
        }
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::JSONPATH
    }
}

impl ToSql for JsonpathText<'_> {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        out.put_u8(1);
        out.put_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::JSONPATH
    }

    tokio_postgres::types::to_sql_checked!();
}

/// The uuid and jsonpath columns of `batch`, a table's rows, in canonical form, as the leaves
/// store them: before they are routed, since a uuid shard key is hashed as its text. Its json and jsonb
/// columns' texts checked as json_in and jsonb_in check them: the leaves' refusal of a value
/// sent as a parameter has no place in the statement, which Postgres's has.
pub fn canonical_inputs(def: &TableDef, batch: RecordBatch) -> anyhow::Result<RecordBatch> {
    let checked = |ty| {
        matches!(
            ty,
            PgType::Uuid
                | PgType::Macaddr
                | PgType::Macaddr8
                | PgType::Bit { .. }
                | PgType::Varbit { .. }
                | PgType::Json
                | PgType::Jsonb
                | PgType::Jsonpath
                | PgType::Tsvector
                | PgType::Tsquery
                | PgType::Range(_)
        )
    };
    if !def.columns.iter().any(|c| checked(c.ty)) {
        return Ok(batch);
    }
    let mut arrays = batch.columns().to_vec();
    for (array, column) in arrays.iter_mut().zip(&def.columns) {
        match column.ty {
            PgType::Uuid => *array = map_text(array, |text| canonical_uuid(text).map(Some))?,
            PgType::Macaddr => {
                *array = map_text(array, |text| crate::macaddr::canonical(text).map(Some))?;
            }
            PgType::Macaddr8 => {
                *array = map_text(array, |text| crate::macaddr::canonical8(text).map(Some))?;
            }
            PgType::Bit { .. } | PgType::Varbit { .. } => {
                *array = map_text(array, |text| crate::bits::parse(text).map(Some))?;
            }
            PgType::Jsonpath => {
                *array = map_text(array, |text| crate::jsonpath::canonical(text).map(Some))?;
            }
            PgType::Tsvector => {
                *array = map_text(array, |text| {
                    crate::tsearch::canonical_vector(text).map(Some)
                })?;
            }
            PgType::Tsquery => {
                *array = map_text(array, |text| {
                    crate::tsearch::canonical_written_query(text).map(Some)
                })?;
            }
            // Kept text already, which reads back as itself in ISO and UTC.
            PgType::Range(sub) => {
                *array = map_text(array, |text| {
                    crate::range::canonical(sub, text, &Default::default()).map(Some)
                })?;
            }
            PgType::Json | PgType::Jsonb => {
                let text = cast(array, &DataType::Utf8)?;
                for value in text.as_string::<i32>().iter().flatten() {
                    match column.ty {
                        PgType::Json => crate::jsonb::check_json(value)?,
                        _ => drop(crate::jsonb::Jsonb::parse(value)?),
                    }
                }
            }
            _ => {}
        }
    }
    Ok(RecordBatch::try_new(batch.schema(), arrays)?)
}

/// xml_out of each xml of `array`: its declaration as clients read it (xml.rs).
pub fn xml_outputs(array: &ArrayRef) -> DfResult<ArrayRef> {
    map_text(array, |t| Ok(Some(crate::xml::output(t).into_owned()))).map_err(refusal)
}

/// Each text of `array` through `f`; NULLs stay NULL.
fn map_text(
    array: &ArrayRef,
    f: impl Fn(&str) -> Result<Option<String>, Refusal>,
) -> Result<ArrayRef, Refusal> {
    let text = cast(array, &DataType::Utf8).map_err(|e| Refusal::new("22P02", e.to_string()))?;
    let mut out = StringBuilder::with_capacity(text.len(), text.len() * 36);
    for value in text.as_string::<i32>() {
        match value.map(&f).transpose()?.flatten() {
            Some(value) => out.append_value(value),
            None => out.append_null(),
        }
    }
    Ok(Arc::new(out.finish()))
}

// ---------------------------------------------------------------------------------------------
// bytea

/// byteain: `\x` and hex digits in pairs, blanks between pairs allowed; otherwise the escape
/// format, a byte for each character but `\\` and `\ooo`.
pub fn parse_bytea(text: &str) -> Result<Vec<u8>, Refusal> {
    bytea_in(text).map_err(|e| e.literal(text))
}

fn bytea_in(text: &str) -> Result<Vec<u8>, Refusal> {
    if let Some(hex) = text.strip_prefix("\\x") {
        let digits = hex.as_bytes();
        let digit = |at: usize| {
            let c = digits[at];
            (c as char).to_digit(16).map(|d| d as u8).ok_or_else(|| {
                let shown = hex[at..].chars().next().unwrap_or_default();
                Refusal::new("22023", format!("invalid hexadecimal digit: \"{shown}\""))
            })
        };
        let mut out = Vec::with_capacity(digits.len() / 2);
        let mut at = 0;
        while at < digits.len() {
            if matches!(digits[at], b' ' | b'\n' | b'\t' | b'\r') {
                at += 1;
                continue;
            }
            let high = digit(at)?;
            if at + 1 >= digits.len() {
                return Err(Refusal::new(
                    "22023",
                    "invalid hexadecimal data: odd number of digits",
                ));
            }
            out.push(high << 4 | digit(at + 1)?);
            at += 2;
        }
        return Ok(out);
    }
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] != b'\\' {
            out.push(bytes[at]);
            at += 1;
            continue;
        }
        let octal = |i: usize, max: u8| bytes.get(at + i).filter(|&&c| (b'0'..=max).contains(&c));
        if let (Some(a), Some(b), Some(c)) = (octal(1, b'3'), octal(2, b'7'), octal(3, b'7')) {
            out.push((a - b'0') << 6 | (b - b'0') << 3 | (c - b'0'));
            at += 4;
        } else if bytes.get(at + 1) == Some(&b'\\') {
            out.push(b'\\');
            at += 2;
        } else {
            return Err(Refusal::new("22P02", "invalid input syntax for type bytea"));
        }
    }
    Ok(out)
}

/// byteaout in the default bytea_output, hex.
pub fn bytea_text(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(2 + bytes.len() * 2);
    out.push_str("\\x");
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

// ---------------------------------------------------------------------------------------------
// arrays

/// array_in for a one-dimensional array: the elements' texts, `None` for NULL. More dimensions are
/// refused, where the caller has no type for them.
pub fn parse_array(text: &str) -> Result<Vec<Option<String>>, Refusal> {
    let (elements, dims) = parse_array_dims(text)?;
    if dims.len() > 1 {
        return Err(Refusal::unsupported(
            "multidimensional arrays are not supported here",
        ));
    }
    Ok(elements)
}

/// array_in: the elements' texts in row-major order, `None` for NULL, and the dimensions' lengths,
/// none for an empty array (`{}`, `{{},{}}`). Explicit bounds (`[1:2]={1,2}`) are read as
/// ReadArrayDimensions reads them; lower bounds other than 1 (`[0:1]={1,2}`) strata does not store.
pub fn parse_array_dims(text: &str) -> Result<(Vec<Option<String>>, Vec<usize>), Refusal> {
    parse_delimited(text, ',')
}

/// parse_array_dims of an element type whose typdelim is `delimiter`: a box[]'s `;`.
fn parse_delimited(
    text: &str,
    delimiter: char,
) -> Result<(Vec<Option<String>>, Vec<usize>), Refusal> {
    let malformed = |detail: &str| {
        Refusal::new("22P02", format!("malformed array literal: \"{text}\"")).detail(detail)
    };
    let mut chars = text.chars().skip_while(|&c| is_array_space(c)).peekable();
    let explicit = array_dimensions(&mut chars, &malformed)?;
    if explicit.is_empty() {
        if chars.next() != Some('{') {
            return Err(malformed(
                "Array value must start with \"{\" or dimension information.",
            ));
        }
    } else {
        if chars.next() != Some('=') {
            return Err(malformed("Missing \"=\" after array dimensions."));
        }
        while chars.peek().is_some_and(|&c| is_array_space(c)) {
            chars.next();
        }
        if chars.next() != Some('{') {
            return Err(malformed("Array contents must start with \"{\"."));
        }
    }
    let items = array_items(&mut chars, 1, delimiter, &malformed)?;
    if chars.any(|c| !is_array_space(c)) {
        return Err(malformed("Junk after closing right brace."));
    }
    let mismatch =
        || malformed("Multidimensional arrays must have sub-arrays with matching dimensions.");
    let dims = match explicit.is_empty() {
        true => array_shape(&items)
            .ok_or_else(mismatch)?
            .unwrap_or_default(),
        false => {
            let lengths: Vec<usize> = explicit.iter().map(|&(_, length)| length).collect();
            if array_shape(&items).flatten().as_ref() != Some(&lengths) {
                return Err(malformed(
                    "Specified array dimensions do not match array contents.",
                ));
            }
            // Lower bounds of 1 are the array's without them; others strata does not store.
            if explicit.iter().any(|&(lower, _)| lower != 1) {
                return Err(Refusal::unsupported(
                    "arrays with explicit bounds are not supported",
                ));
            }
            lengths
        }
    };
    let mut elements = Vec::new();
    flatten_items(items, &mut elements);
    Ok((elements, dims))
}

/// ReadArrayDimensions: the `[lower:upper]` or `[upper]` before an array's `=`, each dimension's
/// lower bound and length, none where the text has none.
fn array_dimensions(
    chars: &mut std::iter::Peekable<impl Iterator<Item = char>>,
    malformed: &impl Fn(&str) -> Refusal,
) -> Result<Vec<(i32, usize)>, Refusal> {
    // ReadDimensionInt's strtol: a sign and digits, None of no digits.
    fn bound(
        chars: &mut std::iter::Peekable<impl Iterator<Item = char>>,
    ) -> Result<Option<i32>, Refusal> {
        let mut digits = String::new();
        if let Some(&sign @ ('+' | '-')) = chars.peek() {
            chars.next();
            digits.push(sign);
        }
        while let Some(&c) = chars.peek().filter(|c| c.is_ascii_digit()) {
            chars.next();
            digits.push(c);
        }
        if !digits.ends_with(|c: char| c.is_ascii_digit()) {
            return Ok(None);
        }
        let out_of_range = || Refusal::new("54000", "array bound is out of integer range");
        let n: i64 = digits.parse().map_err(|_| out_of_range())?;
        i32::try_from(n).map(Some).map_err(|_| out_of_range())
    }
    let mut dims = Vec::new();
    loop {
        while chars.peek().is_some_and(|&c| is_array_space(c)) {
            chars.next();
        }
        if chars.peek() != Some(&'[') {
            return Ok(dims);
        }
        chars.next();
        if dims.len() >= usize::from(MAX_DIMS) {
            return Err(Refusal::new(
                "54000",
                format!("number of array dimensions exceeds the maximum allowed ({MAX_DIMS})"),
            ));
        }
        let Some(first) = bound(chars)? else {
            return Err(malformed(
                "\"[\" must introduce explicitly-specified array dimensions.",
            ));
        };
        let (lower, upper) = match chars.peek() {
            Some(':') => {
                chars.next();
                match bound(chars)? {
                    Some(upper) => (first, upper),
                    None => return Err(malformed("Missing array dimension value.")),
                }
            }
            _ => (1, first),
        };
        if chars.next() != Some(']') {
            return Err(malformed("Missing \"]\" after array dimensions."));
        }
        if upper < lower {
            return Err(Refusal::new(
                "2202E",
                "upper bound cannot be less than lower bound",
            ));
        }
        if upper == i32::MAX {
            return Err(Refusal::new(
                "54000",
                format!("array upper bound is too large: {upper}"),
            ));
        }
        let length = (upper.checked_sub(lower))
            .and_then(|n| n.checked_add(1))
            .ok_or_else(|| {
                Refusal::new(
                    "54000",
                    "array size exceeds the maximum allowed (134217727)",
                )
            })?;
        dims.push((lower, length as usize));
    }
}

/// One brace's contents in array_in's text: elements, or arrays one dimension deeper.
enum ArrayItem {
    Element(Option<String>),
    Array(Vec<ArrayItem>),
}

/// Postgres's limit on an array's dimensions, MAXDIM.
pub const MAX_DIMS: u8 = 6;

/// The items of the array whose `{` was the last character read, `depth` deep, through its `}`.
fn array_items(
    chars: &mut std::iter::Peekable<impl Iterator<Item = char>>,
    depth: usize,
    delimiter: char,
    malformed: &impl Fn(&str) -> Refusal,
) -> Result<Vec<ArrayItem>, Refusal> {
    let mut items = Vec::new();
    loop {
        while chars.peek().is_some_and(|&c| is_array_space(c)) {
            chars.next();
        }
        if items.is_empty() && chars.peek() == Some(&'}') {
            chars.next();
            return Ok(items);
        }
        if chars.peek() == Some(&'{') {
            chars.next();
            if depth == usize::from(MAX_DIMS) {
                return Err(Refusal::new(
                    "54000",
                    format!("number of array dimensions exceeds the maximum allowed ({MAX_DIMS})"),
                ));
            }
            items.push(ArrayItem::Array(array_items(
                chars,
                depth + 1,
                delimiter,
                malformed,
            )?));
            while chars.peek().is_some_and(|&c| is_array_space(c)) {
                chars.next();
            }
            match chars.next() {
                Some(c) if c == delimiter => continue,
                Some('}') => return Ok(items),
                Some('{') => return Err(malformed("Unexpected \"{\" character.")),
                Some(_) => return Err(malformed("Unexpected array element.")),
                None => return Err(malformed("Unexpected end of input.")),
            }
        }
        let (element, closed) = array_element_text(chars, delimiter, malformed)?;
        items.push(ArrayItem::Element(element));
        if closed {
            return Ok(items);
        }
    }
}

/// One element's text through the `,` or `}` after it, `None` for NULL, and whether that was `}`.
fn array_element_text(
    chars: &mut impl Iterator<Item = char>,
    delimiter: char,
    malformed: &impl Fn(&str) -> Refusal,
) -> Result<(Option<String>, bool), Refusal> {
    let mut value = String::new();
    // Quoted (a quote opened it), escaped (a backslash in it), and the length without the
    // blanks after an unquoted element, which are not part of it.
    let (mut quoted, mut escaped, mut kept) = (false, false, 0);
    let mut in_quotes = false;
    let closed = loop {
        let Some(c) = chars.next() else {
            return Err(malformed("Unexpected end of input."));
        };
        if in_quotes {
            match c {
                '\\' => {
                    let Some(c) = chars.next() else {
                        return Err(malformed("Unexpected end of input."));
                    };
                    value.push(c);
                }
                '"' => {
                    in_quotes = false;
                    kept = value.len();
                }
                c => value.push(c),
            }
            continue;
        }
        match c {
            c if c == delimiter || c == '}' => {
                if value.is_empty() && !quoted {
                    return Err(malformed(&format!("Unexpected \"{c}\" character.")));
                }
                break c == '}';
            }
            '{' => return Err(malformed("Unexpected \"{\" character.")),
            c if is_array_space(c) => {
                if !value.is_empty() && !quoted {
                    value.push(c);
                }
            }
            _ if quoted => return Err(malformed("Incorrectly quoted array element.")),
            '"' if value.is_empty() => {
                quoted = true;
                in_quotes = true;
            }
            '"' => return Err(malformed("Incorrectly quoted array element.")),
            '\\' => {
                let Some(c) = chars.next() else {
                    return Err(malformed("Unexpected end of input."));
                };
                value.push(c);
                escaped = true;
                kept = value.len();
            }
            c => {
                value.push(c);
                kept = value.len();
            }
        }
    };
    value.truncate(kept);
    let null = !quoted && !escaped && value.eq_ignore_ascii_case("NULL");
    Ok(((!null).then_some(value), closed))
}

/// The lengths of `items`' dimensions, `Some(None)` when it has no elements at any depth, or
/// `None` when its sub-arrays' shapes differ, or elements stand beside sub-arrays.
fn array_shape(items: &[ArrayItem]) -> Option<Option<Vec<usize>>> {
    if items.iter().all(|i| matches!(i, ArrayItem::Element(_))) {
        return Some((!items.is_empty()).then(|| vec![items.len()]));
    }
    let mut shapes = items.iter().map(|item| match item {
        ArrayItem::Array(inner) => array_shape(inner),
        ArrayItem::Element(_) => None,
    });
    let first = shapes.next()??;
    if !shapes.all(|s| s.as_ref() == Some(&first)) {
        return None;
    }
    Some(first.map(|inner| [vec![items.len()], inner].concat()))
}

fn flatten_items(items: Vec<ArrayItem>, out: &mut Vec<Option<String>>) {
    for item in items {
        match item {
            ArrayItem::Element(element) => out.push(element),
            ArrayItem::Array(inner) => flatten_items(inner, out),
        }
    }
}

/// array_isspace.
fn is_array_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r' | '\u{b}' | '\u{c}')
}

/// A json[], jsonb[], jsonpath[] or xml[] element through its type's input function, as array_in
/// and array_recv call it: refused in its words (json's DETAIL and CONTEXT), a jsonb and a
/// jsonpath kept as they print, an xml as xmloption `xml` takes it.
fn element_input(element: Element, text: &str, xml: crate::xml::Mode) -> Result<String, Refusal> {
    match element {
        Element::Json => check_json(text).map(|()| text.to_owned()),
        Element::Xml => crate::xml::check(text, xml).map(|()| text.to_owned()),
        Element::Jsonb => crate::jsonb::Jsonb::parse(text).map(|j| j.to_text()),
        _ => crate::jsonpath::canonical(text),
    }
}

/// Text values as a column of `ndims`-dimensional arrays of `element`; a value that is not an
/// array, an array of other dimensions, or an element its type does not read, fails, or with
/// `safe` becomes NULL.
pub fn arrays_from_text(
    text: &ArrayRef,
    element: Element,
    safe: bool,
    ndims: usize,
    cx: &crate::datetime::Context,
) -> anyhow::Result<ArrayRef> {
    let text = cast(text, &DataType::Utf8)?;
    let text = text.as_string::<i32>();
    // A refusal points at the array's literal, as Postgres's, not at an element's text.
    let literal = |row: usize| text.value(row).to_owned();
    let mut offsets = vec![0_i32];
    let mut valid = Vec::with_capacity(text.len());
    let mut items: Vec<Option<String>> = Vec::new();
    let mut dims = Vec::with_capacity(text.len());
    let delimiter = match element {
        Element::Geo(g) => g.delimiter(),
        _ => ',',
    };
    for value in text {
        let parsed = (value.map(|v| parse_delimited(v, delimiter)))
            .transpose()
            .and_then(|parsed| {
                // A column's arrays have the plan's dimensions (multidim.rs); Postgres's each its own.
                match parsed {
                    Some((_, dims)) if !dims.is_empty() && dims.len() != ndims => {
                        Err(Refusal::unsupported(format!(
                            "an array of {} dimensions where {ndims} are expected is not supported",
                            dims.len()
                        )))
                    }
                    parsed => Ok(parsed),
                }
            });
        let parsed = match parsed {
            Ok(parsed) => parsed,
            Err(_) if safe => None,
            Err(e) => return Err(e.literal(value.unwrap_or_default()).into()),
        };
        valid.push(parsed.is_some());
        let (parsed, row_dims) = parsed.unwrap_or_default();
        items.extend(parsed);
        dims.push(row_dims);
        offsets.push(i32::try_from(items.len())?);
    }
    // A uuid's and a "char"'s cast_text reads below, as uuid_in and charin do.
    if matches!(
        element,
        Element::Json | Element::Jsonb | Element::Jsonpath | Element::Xml | Element::Tsquery
    ) {
        for (row, window) in offsets.windows(2).enumerate() {
            let row_items = &mut items[window[0] as usize..window[1] as usize];
            for (nth, item) in row_items.iter_mut().enumerate() {
                let Some(text) = item.as_deref() else {
                    continue;
                };
                let input = match element {
                    Element::Tsquery => {
                        crate::tsearch::canonical_element_query(text, &literal(row), nth)
                    }
                    _ => element_input(element, text, cx.xml()),
                };
                match input {
                    Ok(value) => *item = Some(value),
                    Err(_) if safe => {
                        valid[row] = false;
                        *item = None;
                    }
                    Err(e) => return Err(e.literal(&literal(row)).into()),
                }
            }
        }
    }
    let strings: ArrayRef = Arc::new(StringArray::from(items));
    // A tsquery's stored form, read above with its NOTICE at the array's literal.
    let ty = match element {
        Element::Tsquery => PgType::Text,
        element => element.ty(),
    };
    let values = crate::types::cast_text(&strings, ty, true, cx)?;
    // An element its type does not read: Postgres's message for it, or a NULL array with `safe`.
    for (row, window) in offsets.windows(2).enumerate() {
        let (start, end) = (window[0] as usize, window[1] as usize);
        if let Some(bad) = (start..end).find(|&i| strings.is_valid(i) && values.is_null(i)) {
            let text = strings.as_string::<i32>().value(bad);
            // A number too wide for numeric(p,s) is out of range, as the leaves say of a scalar.
            if let (false, Element::Numeric { precision, scale }) = (safe, element)
                && crate::types::numeric_text(text)
                    .trim()
                    .parse::<Decimal>()
                    .is_ok()
            {
                return Err(crate::numeric::field_overflow(precision.into(), scale.into()).into());
            }
            if !safe {
                // The element's input function's own refusal where it words one, as array_in
                // reports it (time's `{25:00}` is out of range), else Postgres's for bad syntax.
                let one: ArrayRef = Arc::new(StringArray::from(vec![text]));
                let refusal = crate::types::cast_text(&one, element.ty(), false, cx)
                    .err()
                    .and_then(into_refusal)
                    .unwrap_or_else(|| {
                        Refusal::new(
                            "22P02",
                            format!(
                                "invalid input syntax for type {}: \"{}\"",
                                element.display(),
                                text
                            ),
                        )
                    });
                return Err(refusal.literal(&literal(row)).into());
            }
            valid[row] = false;
        }
    }
    Ok(crate::multidim::nest(
        list(element, offsets, values, valid)?,
        &dims,
        ndims,
    )?)
}

/// The refusal `e` carries, itself or inside Arrow's error (types::values_from_text).
fn into_refusal(e: anyhow::Error) -> Option<Refusal> {
    match e.downcast::<Refusal>() {
        Ok(refusal) => Some(refusal),
        Err(e) => match e.downcast::<datafusion::arrow::error::ArrowError>().ok()? {
            datafusion::arrow::error::ArrowError::ExternalError(e) => {
                e.downcast::<Refusal>().ok().map(|refusal| *refusal)
            }
            _ => None,
        },
    }
}

/// The arrays whose elements are `values` split at `offsets`. Their floats are stored as scalar
/// floats are, without -0 (types::normalize_f64): DataFusion's `fa[1] < 0` and the leaves' must
/// agree.
fn list(
    element: Element,
    offsets: Vec<i32>,
    values: ArrayRef,
    valid: Vec<bool>,
) -> anyhow::Result<ArrayRef> {
    let values: ArrayRef = match values.data_type() {
        DataType::Float64 => Arc::new(
            values
                .as_primitive::<Float64Type>()
                .unary::<_, Float64Type>(crate::types::normalize_f64),
        ),
        DataType::Float32 => Arc::new(
            values
                .as_primitive::<Float32Type>()
                .unary::<_, Float32Type>(crate::types::normalize_f32),
        ),
        _ => values,
    };
    let DataType::List(field) = PgType::Array(element, 1).arrow() else {
        unreachable!("an array is a list");
    };
    Ok(Arc::new(ListArray::try_new(
        field,
        OffsetBuffer::new(offsets.into()),
        values,
        Some(NullBuffer::from(valid)),
    )?))
}

/// array_out of each array of `list`, as pgwire writes arrays to clients.
pub fn arrays_to_text(list: &ArrayRef) -> DfResult<StringArray> {
    arrays_in_style(list, &FormatOptions::default())
}

/// arrays_to_text in `options`' DateStyle and IntervalStyle, as a client's session reads them.
pub fn arrays_in_style(list: &ArrayRef, options: &FormatOptions) -> DfResult<StringArray> {
    let list = list.as_list::<i32>();
    let mut out = StringBuilder::with_capacity(list.len(), list.len() * 16);
    let mut text = BytesMut::new();
    for row in 0..list.len() {
        if list.is_null(row) {
            out.append_null();
            continue;
        }
        text.clear();
        write_array(&list.value(row), &mut text, options)?;
        out.append_value(String::from_utf8_lossy(&text));
    }
    Ok(out.finish())
}

/// `array` with its timestamptz values, of any array, in the session's zone of `config`.
fn in_session_zone(array: ArrayRef, config: &ConfigOptions) -> DfResult<ArrayRef> {
    let zoned = crate::timezone::session_zone(config)
        .and_then(|zone| crate::timezone::in_session(array.data_type(), &zone));
    Ok(match zoned {
        Some(ty) if ty != *array.data_type() => cast(&array, &ty)?,
        _ => array,
    })
}

/// Each of `values` as its type's output writes it, unquoted, as array_to_string joins them: a
/// boolean's `t`, a float's `1e+20`, a bytea's hex, dates, timestamps and intervals in `options`'
/// styles. Arrow's text of the others is Postgres's. With `cast`, as a cast to text writes them:
/// the same but a boolean's `true` (booltext, where boolout writes `t`).
fn element_texts(values: &ArrayRef, options: &FormatOptions, cast: bool) -> DfResult<ArrayRef> {
    Ok(match values.data_type() {
        DataType::Boolean if !cast => Arc::new(
            (values.as_boolean().iter())
                .map(|b| b.map(|b| if b { "t" } else { "f" }))
                .collect::<StringArray>(),
        ),
        DataType::Binary => Arc::new(
            (values.as_binary::<i32>().iter())
                .map(|b| b.map(bytea_text))
                .collect::<StringArray>(),
        ),
        DataType::Date32
        | DataType::Timestamp(..)
        | DataType::Interval(IntervalUnit::MonthDayNano)
        | DataType::Time64(_)
        | DataType::Float32
        | DataType::Float64 => Arc::new(crate::timezone::texts(values, options.clone())?),
        _ => datafusion::arrow::compute::cast(values, &DataType::Utf8)?,
    })
}

/// `array`'s lists, of any dimensions, with element_texts of their innermost values.
fn lists_of_texts(array: &ArrayRef, options: &FormatOptions, cast: bool) -> DfResult<ArrayRef> {
    let DataType::List(_) = array.data_type() else {
        return element_texts(array, options, cast);
    };
    let list = array.as_list::<i32>();
    let values = lists_of_texts(list.values(), options, cast)?;
    Ok(Arc::new(ListArray::try_new(
        Arc::new(Field::new_list_field(values.data_type().clone(), true)),
        list.offsets().clone(),
        values,
        list.nulls().cloned(),
    )?))
}

/// `array`, of `field`'s type, as the same lists of its elements' texts in the session of
/// `config`: a timestamptz in its zone, a "char"'s, a money's and a timetz's by the field's mark (a
/// constant's list type may have lost it), the others' element_texts (`cast`: as cast to text).
fn array_texts(
    array: &ArrayRef,
    field: &Field,
    config: &ConfigOptions,
    cast: bool,
) -> DfResult<ArrayRef> {
    let array = in_session_zone(array.clone(), config)?;
    match typed_list(field) {
        Some(Element::Char) => char_items(&array),
        Some(Element::Money) => money_lists(&array, crate::money::format),
        Some(Element::Timetz) => money_lists(&array, crate::timetz::format),
        Some(Element::Geo(g)) => crate::geo::outputs(&array, g, crate::geo::digits(config)),
        // A cast to text is network_show's, `/32` too; output inet_out's.
        Some(Element::Inet | Element::Cidr) if cast => crate::inet::shows(&array),
        Some(element @ (Element::Inet | Element::Cidr)) => {
            crate::inet::texts(&array, element == Element::Cidr)
        }
        Some(Element::Tsquery) => crate::tsearch::query_texts(&array),
        Some(Element::Range(sub)) => {
            crate::range::outputs(&array, sub, &crate::range::style_of(config))
        }
        Some(Element::Enum { .. }) => crate::enums::list_labels(&array),
        _ => lists_of_texts(&array, &crate::settings::styles(config), cast),
    }
}

/// array_to_string as Postgres's: each element as its type's output writes it in the session
/// (element_texts), where DataFusion's writes Arrow's text (`true`, `100000000000000000000`,
/// `2021-07-01T03:04:05.500`, an error for an infinite date), then DataFusion's join.
pub fn array_to_string(inner: Arc<ScalarUDF>) -> ScalarUDF {
    ScalarUDF::new_from_impl(ArrayToString {
        signature: inner.signature().clone(),
        inner,
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ArrayToString {
    inner: Arc<ScalarUDF>,
    signature: Signature,
}

impl ScalarUDFImpl for ArrayToString {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        self.inner.coerce_types(types)
    }

    fn return_type(&self, types: &[DataType]) -> DfResult<DataType> {
        self.inner.return_type(types)
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let array = args.args[0].to_array(1)?;
        let texts = array_texts(&array, &args.arg_fields[0], &args.config_options, false)?;
        args.arg_fields[0] = Arc::new(Field::new("", texts.data_type().clone(), true));
        args.args[0] = match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&texts, 0)?),
            false => ColumnarValue::Array(texts),
        };
        self.inner.invoke_with_args(args)
    }
}

/// One array's text, its elements as pgwire's array encoder writes them.
fn write_array(values: &ArrayRef, out: &mut BytesMut, options: &FormatOptions) -> DfResult<()> {
    fn write<T: ToSqlText>(
        values: Vec<Option<T>>,
        ty: &Type,
        out: &mut BytesMut,
        options: &FormatOptions,
    ) -> DfResult<()> {
        values
            .to_sql_text(ty, out, options)
            .map(drop)
            .map_err(DataFusionError::External)
    }
    match values.data_type() {
        DataType::Int16 => write(
            values.as_primitive::<Int16Type>().iter().collect(),
            &Type::INT2_ARRAY,
            out,
            options,
        ),
        DataType::Int32 => write(
            values.as_primitive::<Int32Type>().iter().collect(),
            &Type::INT4_ARRAY,
            out,
            options,
        ),
        DataType::Int64 => write(
            values.as_primitive::<Int64Type>().iter().collect(),
            &Type::INT8_ARRAY,
            out,
            options,
        ),
        DataType::Float64 => write(
            values.as_primitive::<Float64Type>().iter().collect(),
            &Type::FLOAT8_ARRAY,
            out,
            options,
        ),
        // oid's, written as an int8's.
        DataType::UInt32 => write_array(&cast(values, &DataType::Int64)?, out, options),
        DataType::Boolean => write(
            values.as_boolean().iter().collect(),
            &Type::BOOL_ARRAY,
            out,
            options,
        ),
        DataType::Utf8 => write(
            values.as_string::<i32>().iter().collect(),
            &Type::TEXT_ARRAY,
            out,
            options,
        ),
        // A text[] cast's elements (`'{{a}}'::text[]`).
        DataType::Utf8View | DataType::LargeUtf8 => {
            write_array(&cast(values, &DataType::Utf8)?, out, options)
        }
        DataType::Float32 => write(
            values.as_primitive::<Float32Type>().iter().collect(),
            &Type::FLOAT4_ARRAY,
            out,
            options,
        ),
        DataType::Decimal128(_, scale) => write(
            values
                .as_primitive::<Decimal128Type>()
                .iter()
                .map(|v| v.map(|v| Decimal::from_i128_with_scale(v, *scale as u32)))
                .collect(),
            &Type::NUMERIC_ARRAY,
            out,
            options,
        ),
        // Each element's text as a date's, timestamp's (in its zone), interval's or time's,
        // ±infinity included, quoted as text elements are: array_out quotes
        // `"2024-01-02 03:04:05"` and `"1 day"` for their blanks, as text's.
        DataType::Date32
        | DataType::Timestamp(..)
        | DataType::Interval(IntervalUnit::MonthDayNano)
        | DataType::Time64(_) => {
            let texts = crate::timezone::texts(values, options.clone())?;
            write(texts.iter().collect(), &Type::TEXT_ARRAY, out, options)
        }
        // byteaout's hex, its backslash escaped as a text element's (`{{"\\x01"}}`).
        DataType::Binary => {
            let texts: Vec<Option<String>> = (values.as_binary::<i32>().iter())
                .map(|v| v.map(bytea_text))
                .collect();
            write(texts, &Type::TEXT_ARRAY, out, options)
        }
        // A dimension of a multidimensional array (multidim.rs): its sub-arrays' texts in braces.
        DataType::List(_) => {
            let lists = values.as_list::<i32>();
            out.extend_from_slice(b"{");
            for i in 0..lists.len() {
                if i > 0 {
                    out.extend_from_slice(b",");
                }
                write_array(&lists.value(i), out, options)?;
            }
            out.extend_from_slice(b"}");
            Ok(())
        }
        other => Err(DataFusionError::NotImplemented(format!(
            "arrays of {other} as text"
        ))),
    }
}

/// An array as the leaves send it in binary (array_send): a header, then each element in its
/// type's binary form, in row-major order; and its dimensions, none for an empty array.
#[derive(Debug)]
pub struct RawArray(pub Vec<Option<Bytes>>, pub Vec<usize>);

impl<'a> FromSql<'a> for RawArray {
    fn from_sql(_: &Type, mut raw: &'a [u8]) -> Result<Self, BoxError> {
        let all = Bytes::copy_from_slice(raw);
        let dimensions = raw.get_i32();
        let _has_nulls = raw.get_i32();
        let _element = raw.get_u32();
        if !(0..=i32::from(MAX_DIMS)).contains(&dimensions) {
            return Err(format!("invalid number of dimensions: {dimensions}").into());
        }
        let mut dims = Vec::with_capacity(dimensions as usize);
        for _ in 0..dimensions {
            let count = raw.get_i32();
            let lower = raw.get_i32();
            if lower != 1 {
                return Err("arrays with explicit bounds are not supported".into());
            }
            dims.push(usize::try_from(count)?);
        }
        let count = match dims.is_empty() {
            true => 0,
            false => dims.iter().product(),
        };
        let mut at = all.len() - raw.len();
        let mut elements = Vec::with_capacity(count);
        for _ in 0..count {
            let length = (&all[at..at + 4]).get_i32();
            at += 4;
            elements.push(match usize::try_from(length) {
                Ok(length) => {
                    at += length;
                    Some(all.slice(at - length..at))
                }
                Err(_) => None,
            });
        }
        Ok(Self(elements, dims))
    }

    fn accepts(ty: &Type) -> bool {
        matches!(ty.kind(), Kind::Array(_))
    }
}

/// Arrays of `element` and `ndims` dimensions from their elements in binary form, the rows'
/// arrays in order; xml elements read as `xml` takes them.
pub fn arrays_from_raw(
    element: Element,
    ndims: u8,
    rows: Vec<Option<RawArray>>,
    xml: crate::xml::Mode,
) -> anyhow::Result<ArrayRef> {
    let mut offsets = vec![0_i32];
    let mut valid = Vec::with_capacity(rows.len());
    let mut items = Vec::new();
    let mut dims = Vec::with_capacity(rows.len());
    for row in rows {
        valid.push(row.is_some());
        let RawArray(elements, row_dims) = row.unwrap_or(RawArray(Vec::new(), Vec::new()));
        if !row_dims.is_empty() && row_dims.len() != usize::from(ndims) {
            return Err(Refusal::unsupported(format!(
                "an array of {} dimensions where {ndims} are expected is not supported",
                row_dims.len()
            ))
            .into());
        }
        items.extend(elements);
        offsets.push(i32::try_from(items.len())?);
        dims.push(row_dims);
    }
    // xml_recv checks the elements as column_from_binary does.
    let mut values = crate::types::column_from_binary(element.ty(), &items, xml)?;
    // Their receive functions read the text as the input functions do: a parameter's or a binary
    // COPY's jsonb `{"a":  1}` is `{"a": 1}` in RETURNING too, not only once the leaves store it.
    if matches!(element, Element::Json | Element::Jsonb | Element::Jsonpath) {
        let read = (values.as_string::<i32>().iter())
            .map(|v| v.map(|text| element_input(element, text, xml)).transpose())
            .collect::<Result<StringArray, Refusal>>()?;
        values = Arc::new(read);
    }
    let flat = list(element, offsets, values, valid)?;
    Ok(crate::multidim::nest(flat, &dims, usize::from(ndims))?)
}

/// One array of a `CellColumn::Array`, written as array_recv reads it: the values of rows
/// `start..end` of the list's values, each as its element type's binary form, in `dims`.
pub struct ArrayCell<'a> {
    pub values: &'a CellColumn,
    pub start: usize,
    pub end: usize,
    pub element: Type,
    pub dims: &'a [i32],
}

impl std::fmt::Debug for ArrayCell<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "array of {} {}", self.end - self.start, self.element)
    }
}

impl ToSql for ArrayCell<'_> {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        let cells = (self.start..self.end)
            .map(|i| self.values.get(i))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let has_nulls = cells.iter().any(crate::types::Cell::is_null);
        out.put_i32(i32::try_from(self.dims.len())?);
        out.put_i32(i32::from(has_nulls));
        out.put_u32(self.element.oid());
        for &dim in self.dims {
            out.put_i32(dim);
            out.put_i32(1);
        }
        for cell in &cells {
            let at = out.len();
            out.put_i32(-1);
            if let IsNull::No = cell.to_sql(&self.element, out)? {
                let length = i32::try_from(out.len() - at - 4)?;
                out[at..at + 4].copy_from_slice(&length.to_be_bytes());
            }
        }
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(ty.kind(), Kind::Array(_))
    }

    tokio_postgres::types::to_sql_checked!();
}

// ---------------------------------------------------------------------------------------------
// functions and casts

/// Registers the input and output functions, gen_random_uuid, length, octet_length,
/// character_length and array_length, and the planner of array operators.
pub fn install(ctx: &SessionContext) -> DfResult<()> {
    for udf in [
        InOut::Uuid,
        InOut::Json,
        InOut::XmlIn,
        InOut::Jsonpath,
        InOut::ByteaIn,
        InOut::ByteaOut,
        InOut::ArrayIn,
        InOut::ArrayOut,
        InOut::ArrayTexts,
        InOut::RecordOut,
        InOut::GenRandomUuid,
        InOut::CharIn,
        InOut::CharOut,
        InOut::CharInt,
        InOut::IntChar,
        InOut::OidInt,
        InOut::IntOid,
        InOut::Macaddr,
        InOut::Macaddr8,
        InOut::Mac8Mac,
        InOut::TsvectorIn,
        InOut::TsqueryIn,
        InOut::TsqueryOut,
        InOut::BitIn,
        InOut::VarbitIn,
        InOut::IntBit,
        InOut::BitInt4,
        InOut::BitInt8,
        InOut::MoneyIn,
        InOut::MoneyOut,
        InOut::IntMoney,
        InOut::NumericMoney,
        InOut::MoneyNumeric,
        InOut::TimetzIn,
        InOut::TimetzOut,
        InOut::TimeTimetz,
        InOut::TimestamptzTimetz,
        InOut::TimetzTime,
        InOut::InetIn,
        InOut::CidrIn,
        InOut::InetCidr,
        InOut::InetText,
        InOut::InetOut,
    ] {
        ctx.register_udf(udf.udf());
    }
    for name in ["length", "octet_length", "character_length"] {
        ctx.register_udf(ScalarUDF::new_from_impl(ByteLength::new(name)));
    }
    // With its alias list_length, which Postgres lacks and a rebuilt state would otherwise
    // register DataFusion's under, and its name again.
    ctx.deregister_udf("array_length");
    ctx.register_udf(ScalarUDF::new_from_impl(ArrayLength::new()));
    // Called only by the Casts rule's rewrite; registered for a worker to find by name.
    ctx.register_udf(ScalarUDF::new_from_impl(ArrayCmp::new()));
    for modifier in Modifier::ALL {
        ctx.register_udf(modifier.udf());
    }
    ctx.register_udf(text_in());
    ctx.register_udf(ScalarUDF::new_from_impl(Typed {
        signature: Signature::any(2, Volatility::Immutable),
    }));
    ctx.register_udf(Ends::Finite.udf());
    ctx.register_udf(Ends::Kept.udf());
    ctx.register_udf(Ends::Refused.udf());
    ctx.register_udf(Ends::InTimestamp.udf());
    ctx.register_udf(ScalarUDF::new_from_impl(IsFinite {
        signature: Signature::any(1, Volatility::Immutable),
    }));
    ctx.state_ref()
        .write()
        .register_expr_planner(Arc::new(ArrayLiterals))?;
    Ok(())
}

/// The rule that makes casts and comparisons call them, for the aggregator's session only. A worker
/// gets expressions the rule has rewritten and checked already, and then optimized: there
/// `CAST(j AS text) = '[]'` is `j = '[]'`, which the rule would refuse as a json comparison.
pub fn install_rule(ctx: &SessionContext) {
    ctx.add_analyzer_rule(Arc::new(Casts));
}

/// A text literal next to an array is that array, as Postgres reads an unknown literal:
/// `ia = '{1,2}'`, `ia @> '{1}'`. Type coercion would refuse a List next to a Utf8. `@>`, `<@`
/// and `&&` of two arrays are DataFusion's array_has_all and array_has_any.
#[derive(Debug)]
struct ArrayLiterals;

impl ExprPlanner for ArrayLiterals {
    fn plan_binary_op(
        &self,
        mut expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> DfResult<PlannerResult<RawBinaryExpr>> {
        if expr.op == SqlOperator::StringConcat {
            crate::resolution::char_concat(&expr.left, &expr.right, schema)?;
        }
        // A varchar(n)[]'s or char(n)[]'s element is its mark's: `cs = '{a}'` is a character[];
        // a jsonb[][]'s a jsonb, its mark on the list of any dimensions.
        let element = |e: &Expr| {
            // A cast's own field: to_field keeps its operand's marks, so `ma::text[]` of a
            // money[] would read `'{$1.25}'` as money[].
            let field = match e {
                Expr::Cast(cast) => Arc::clone(&cast.field),
                e => e.unnamed_field(schema).ok()?,
            };
            let flat = crate::multidim::flat_type(field.data_type());
            let flat_field = field.as_ref().clone().with_data_type(flat.clone());
            string_list(&flat_field)
                // A money[]'s Int64s are cents, which its mark tells from a bigint[]'s.
                .or_else(|| {
                    marked_element(&flat_field)
                        .filter(|e| matches!(e, Element::Money | Element::Timetz))
                })
                .or_else(|| array_element(&flat))
        };
        let unknown = |e: &Expr| {
            matches!(
                e,
                Expr::Literal(ScalarValue::Utf8(_) | ScalarValue::Utf8View(_), _)
            )
        };
        // A literal is of its text's dimensions; `{}`, of none, compares as Postgres's (ArrayCmp).
        let as_array = |e: &mut Expr, element: Element| {
            *e = InOut::ArrayIn.call(vec![e.clone(), lit(PgType::Array(element, 1).name())]);
        };
        // A NULL is of the array's type (`ia && NULL`, anyarray), which DataFusion's
        // array_has_any and array_has_all want a list of.
        let null = |e: &Expr| {
            matches!(
                expr.op,
                SqlOperator::PGOverlap | SqlOperator::AtArrow | SqlOperator::ArrowAt
            ) && matches!(e, Expr::Literal(ScalarValue::Null, _))
        };
        let as_null = |e: &mut Expr, other: &Expr| -> DfResult<()> {
            *e = Expr::Literal(ScalarValue::try_from(other.get_type(schema)?)?, None);
            Ok(())
        };
        match (element(&expr.left), element(&expr.right)) {
            (Some(e), None) if unknown(&expr.right) => as_array(&mut expr.right, e),
            (None, Some(e)) if unknown(&expr.left) => as_array(&mut expr.left, e),
            (Some(_), None) if null(&expr.right) => as_null(&mut expr.right, &expr.left)?,
            (None, Some(_)) if null(&expr.left) => as_null(&mut expr.left, &expr.right)?,
            _ => {}
        }
        if element(&expr.left).is_none() || element(&expr.right).is_none() {
            return Ok(PlannerResult::Original(expr));
        }
        let ndims = |e: &Expr| e.get_type(schema).map_or(0, |t| crate::multidim::ndims(&t));
        // Arrays of other dimensions, which DataFusion finds no common type of: Postgres's
        // order of them (ArrayCmp).
        let compared = match expr.op {
            SqlOperator::Eq => Some(Operator::Eq),
            SqlOperator::NotEq => Some(Operator::NotEq),
            SqlOperator::Lt => Some(Operator::Lt),
            SqlOperator::LtEq => Some(Operator::LtEq),
            SqlOperator::Gt => Some(Operator::Gt),
            SqlOperator::GtEq => Some(Operator::GtEq),
            _ => None,
        };
        if let Some(op) = compared
            && ndims(&expr.left) != ndims(&expr.right)
        {
            let cmp = Expr::ScalarFunction(ScalarFunction::new_udf(
                Arc::new(ScalarUDF::new_from_impl(ArrayCmp::new())),
                vec![expr.left, expr.right],
            ));
            return Ok(PlannerResult::Planned(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(cmp),
                op,
                Box::new(lit(0)),
            ))));
        }
        let (func, args) = match expr.op {
            SqlOperator::AtArrow => (array_has_all_udf(), vec![expr.left, expr.right]),
            SqlOperator::ArrowAt => (array_has_all_udf(), vec![expr.right, expr.left]),
            SqlOperator::PGOverlap => (array_has_any_udf(), vec![expr.left, expr.right]),
            _ => return Ok(PlannerResult::Original(expr)),
        };
        Ok(PlannerResult::Planned(Expr::ScalarFunction(
            ScalarFunction::new_udf(func, args),
        )))
    }
}

/// Postgres's length and octet_length, which also take a bytea, its count of bytes; DataFusion's,
/// which take text only, for the rest. And character_length, char_length, of text only: DataFusion's
/// under its own names, since it is length's too (an alias), and a state rebuilt from this one
/// registers every function again under each of its names, in hash order.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ByteLength {
    name: &'static str,
    aliases: Vec<String>,
    inner: Arc<ScalarUDF>,
    signature: Signature,
}

impl ByteLength {
    fn new(name: &'static str) -> Self {
        let inner = match name {
            "octet_length" => datafusion::functions::string::octet_length(),
            _ => datafusion::functions::unicode::character_length(),
        };
        let types = [
            DataType::Utf8,
            DataType::Utf8View,
            DataType::LargeUtf8,
            DataType::Binary,
        ];
        let (aliases, signature) = match name {
            // A uniform signature would take a bytea as its text (`\x0102`, six characters).
            "character_length" => (
                vec!["char_length".to_owned()],
                Signature::user_defined(Volatility::Immutable),
            ),
            _ => (
                Vec::new(),
                Signature::uniform(1, types.to_vec(), Volatility::Immutable),
            ),
        };
        Self {
            name,
            aliases,
            inner,
            signature,
        }
    }
}

impl ScalarUDFImpl for ByteLength {
    fn name(&self) -> &str {
        self.name
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// character_length's, of text only.
    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        match types {
            [DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8] => Ok(types.to_vec()),
            [DataType::Null] => Ok(vec![DataType::Utf8]),
            _ => {
                let types: Vec<String> = types.iter().map(ToString::to_string).collect();
                plan_err!(
                    "function {}({}) does not exist",
                    self.name,
                    types.join(", ")
                )
            }
        }
    }

    fn return_type(&self, args: &[DataType]) -> DfResult<DataType> {
        match args {
            [ty] if is_binary(ty) => Ok(DataType::Int32),
            _ => self.inner.return_type(args),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let binary = args.args.first().is_some_and(|a| is_binary(&a.data_type()));
        if !binary {
            return self.inner.invoke_with_args(args);
        }
        let lengths = |bytes: &ArrayRef| -> DfResult<ArrayRef> {
            let bytes = cast(bytes, &DataType::Binary)?;
            let lengths: Int32Array = bytes
                .as_binary::<i32>()
                .iter()
                .map(|b| b.map(|b| b.len() as i32))
                .collect();
            Ok(Arc::new(lengths))
        };
        Ok(match &args.args[0] {
            ColumnarValue::Array(bytes) => ColumnarValue::Array(lengths(bytes)?),
            ColumnarValue::Scalar(value) => ColumnarValue::Scalar(ScalarValue::try_from_array(
                &lengths(&value.to_array()?)?,
                0,
            )?),
        })
    }
}

/// Postgres's array_length: an integer, and NULL for an empty array or a dimension it lacks, where
/// DataFusion's counts 0. Arrays never reach the leaves (PgType::aggregator_only), so only the
/// aggregator's needs to agree.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ArrayLength {
    inner: Arc<ScalarUDF>,
}

impl ArrayLength {
    fn new() -> Self {
        Self {
            inner: datafusion::functions_nested::length::array_length_udf(),
        }
    }
}

impl ScalarUDFImpl for ArrayLength {
    fn name(&self) -> &str {
        "array_length"
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, _args: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Int32)
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        // DataFusion checks a function's result against the type it promised.
        args.return_field = Arc::new(Field::new(self.name(), DataType::UInt64, true));
        let lengths = self.inner.invoke_with_args(args)?.into_array(1)?;
        let lengths: Int32Array = lengths
            .as_primitive::<datafusion::arrow::datatypes::UInt64Type>()
            .iter()
            .map(|n| n.filter(|&n| n > 0).map(|n| n as i32))
            .collect();
        Ok(if scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&lengths, 0)?)
        } else {
            ColumnarValue::Array(Arc::new(lengths))
        })
    }
}

/// The functions this module adds. On the leaves each is the cast it stands for, or Postgres's
/// own function of the same name (vector::LeafDialect).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum InOut {
    Uuid,
    Json,
    Jsonpath,
    ByteaIn,
    ByteaOut,
    /// `strata_array_in(text, 'int4')`: the element type as its second argument, a literal, so
    /// that the function has one name for a worker to find (D50).
    ArrayIn,
    ArrayOut,
    /// An array of any dimensions to text[] of the same, each element cast to text: its type's
    /// output (array_texts), where Arrow writes a money's cents, `inf`, `1 days`, a bytea's bytes.
    ArrayTexts,
    /// A record to text (record_out): each field in its type's output, quoted as record_out
    /// quotes it.
    RecordOut,
    GenRandomUuid,
    /// text to `"char"` (charin), and back (charout).
    CharIn,
    CharOut,
    /// `"char"` to int4, its byte signed (chartoi4); int4 to `"char"`, -128 to 127 (i4tochar).
    CharInt,
    IntChar,
    /// oid to int4, its bits (a binary-coercible cast); an integer to oid, int2's and int4's bits,
    /// an int8 of 0 to 2^32 - 1 (i8tooid).
    OidInt,
    IntOid,
    /// text to macaddr and macaddr8 (macaddr_in, macaddr8_in, which reads a macaddr's text as
    /// macaddrtomacaddr8 converts it), and macaddr8 to macaddr (macaddr8tomacaddr).
    Macaddr,
    Macaddr8,
    Mac8Mac,
    /// text to tsvector and tsquery (tsvectorin, tsqueryin); a tsvector to text is its text
    /// itself, a tsquery's is tsqueryout's of the text strata keeps (tsearch.rs Tsquery::stored).
    TsvectorIn,
    TsqueryIn,
    TsqueryOut,
    /// text to bit and bit varying (bit_in, varbit_in, of no modifier: Modifier::Bit and
    /// Modifier::Varbit apply the cast's); an integer to bit(n), its low n bits sign-extended
    /// (bitfromint4, bitfromint8: the modifier its second argument); bit to int4 and int8
    /// (bittoint4, bittoint8).
    BitIn,
    VarbitIn,
    IntBit,
    BitInt4,
    BitInt8,
    /// text to money and back (cash_in, cash_out); int4 and int8 to money (int4_cash, int8_cash),
    /// numeric to money (numeric_cash), money to numeric (cash_numeric: the numeric type its
    /// second argument, a literal, which a numeric(p,s)'s modifier rounds to).
    MoneyIn,
    MoneyOut,
    IntMoney,
    NumericMoney,
    MoneyNumeric,
    /// text to timetz and back (timetz_in, timetz_out); time and timestamptz to timetz in the
    /// session's zone (time_timetz, timestamptz_timetz), timetz to time (timetz_time).
    TimetzIn,
    TimetzOut,
    TimeTimetz,
    TimestamptzTimetz,
    TimetzTime,
    /// text to xml (xml_in, as the session's xmloption takes it); xml to text is the text itself
    /// (xmltotext).
    XmlIn,
    /// text to inet and cidr (inet_in, cidr_in), inet to cidr (inet_to_cidr: the bits past the
    /// length zeroed, an array's elements each), either to text (network_show, `/n` always).
    /// cidr to inet is its key as it is, a binary-coercible cast. InetOut is inet_out's and
    /// cidr_out's text, which the casts by I/O (to name) and concat and format write.
    InetIn,
    CidrIn,
    InetCidr,
    InetText,
    InetOut,
}

impl InOut {
    fn udf(self) -> ScalarUDF {
        let signature = match self {
            Self::GenRandomUuid => Signature::nullary(Volatility::Volatile),
            Self::ArrayIn | Self::IntBit | Self::MoneyNumeric => {
                Signature::any(2, Volatility::Immutable)
            }
            _ => Signature::any(1, Volatility::Immutable),
        };
        ScalarUDF::new_from_impl(InOutUdf {
            kind: self,
            signature,
        })
    }

    fn call(self, args: Vec<Expr>) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(self.udf()), args))
    }
}

/// Whether `expr` reads text as an array. The leaves' array_in would take a multidimensional array
/// and keep an element -0, which strata refuses and stores as 0.
pub fn reads_array_text(expr: &Expr) -> bool {
    expr.exists(|e| Ok(matches!(e, Expr::ScalarFunction(f) if f.name() == "strata_array_in")))
        .unwrap_or(true)
}

/// The parameters of `plan` Postgres describes as uuid, json, jsonb or numeric: a placeholder typed by such
/// a column, or the argument of a cast to one (`$1::uuid`, which Casts made a function call), or
/// an operand of numeric's (numeric.rs).
pub fn placeholder_types(plan: &LogicalPlan) -> DfResult<HashMap<String, Type>> {
    // A jsonb column's too, which wire_type leaves to server.rs's pg_type for result columns, and
    // a "char"'s (pgcatalog::wire_type's): drivers bind an i8 there.
    let wire_type = |field: &Field| match () {
        _ if crate::json::is_jsonb(field) => Some(Type::JSONB),
        _ if crate::pgcatalog::is_char(field) => Some(Type::CHAR),
        _ => wire_type(field),
    };
    let mut types: HashMap<String, Type> = plan
        .get_parameter_fields()?
        .into_iter()
        .filter_map(|(id, field)| Some((id, wire_type(field.as_ref()?)?)))
        .collect();
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|e| {
                // `$1::uuid` as Describe sees it, before Casts makes it the call below.
                if let Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) = e
                    && let Expr::Placeholder(p) = expr.as_ref()
                    && let Some(ty) = wire_type(field)
                {
                    types.entry(p.id.clone()).or_insert(ty);
                }
                // `$1::varchar(3)`, the modifier's call of the placeholder's text (vendor's
                // string_cast), of the cast's array type for `$1::varchar(3)[]`.
                if let Expr::ScalarFunction(f) = e
                    && let Some(Expr::Cast(Cast { expr, field })) = f.args.first()
                    && let Expr::Placeholder(p) = expr.as_ref()
                {
                    let array = matches!(field.data_type(), DataType::List(_));
                    let ty = match (f.name(), array) {
                        ("strata_varchar", false) => Some(Type::VARCHAR),
                        ("strata_varchar", true) => Some(Type::VARCHAR_ARRAY),
                        ("strata_bpchar", false) => Some(Type::BPCHAR),
                        ("strata_bpchar", true) => Some(Type::BPCHAR_ARRAY),
                        ("strata_name", false) => Some(Type::NAME),
                        ("strata_name", true) => Some(Type::NAME_ARRAY),
                        _ => None,
                    };
                    if let Some(ty) = ty {
                        types.entry(p.id.clone()).or_insert(ty);
                    }
                }
                // Of the placeholder or its text (`$1::jsonb`, jsonb_in of `$1::text` as json.rs's
                // rewrite planned it).
                let placeholder = |e: &Expr| match e {
                    Expr::Placeholder(p) => Some(p.clone()),
                    Expr::Cast(Cast { expr, .. }) => match expr.as_ref() {
                        Expr::Placeholder(p) => Some(p.clone()),
                        _ => None,
                    },
                    _ => None,
                };
                if let Expr::ScalarFunction(f) = e
                    && let Some(p) = f.args.first().and_then(placeholder)
                {
                    let ty = match f.name() {
                        "strata_uuid_in" => Some(Type::UUID),
                        "strata_macaddr_in" => Some(Type::MACADDR),
                        "strata_macaddr8_in" => Some(Type::MACADDR8),
                        "strata_inet_in" => Some(Type::INET),
                        "strata_cidr_in" => Some(Type::CIDR),
                        "strata_tsvector_in" => Some(Type::TS_VECTOR),
                        "strata_tsquery_in" => Some(Type::TSQUERY),
                        "strata_json_in" => Some(Type::JSON),
                        "strata_xml_in" => Some(Type::XML),
                        "strata_numeric_in" => Some(Type::NUMERIC),
                        "jsonb_in" => Some(Type::JSONB),
                        name if let Some(sub) = crate::range::of_input(name) => Some(sub.wire()),
                        name => crate::geo::Geo::of_input(name).map(|g| g.wire()),
                    };
                    if let Some(ty) = ty {
                        types.entry(p.id.clone()).or_insert(ty);
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })?;
    Ok(types)
}

/// The values bound to a statement's parameters, `wire` the types the client binds them as. uuid,
/// json, numeric's text and arrays are read here as this module reads them: arrow-pg reads uuid and json in text
/// only, has no arrays of date, timestamp or numeric(p,s), and would keep a multidimensional array
/// or an element -0. The rest, vectors included, vector::bound_values reads. A name's text, and
/// each of a name[]'s, cut as namein cuts it.
pub fn bound_values<S: Clone + Default>(
    portal: &Portal<S>,
    wire: &[Type],
    types: &[Option<&DataType>],
    cx: &crate::datetime::Context,
) -> anyhow::Result<ParamValues> {
    let mut values = read_bound(portal, wire, types, cx)?;
    if let ParamValues::List(values) = &mut values {
        for (value, ty) in values.iter_mut().zip(wire) {
            if [Type::NAME, Type::NAME_ARRAY].contains(ty) {
                let input = value.value.to_array()?;
                let output = match input.data_type() {
                    DataType::List(_) => crate::multidim::map_elements(&input, &names)?,
                    _ => names(&input)?,
                };
                value.value = ScalarValue::try_from_array(&output, 0)?;
            }
        }
    }
    Ok(values)
}

fn read_bound<S: Clone + Default>(
    portal: &Portal<S>,
    wire: &[Type],
    types: &[Option<&DataType>],
    cx: &crate::datetime::Context,
) -> anyhow::Result<ParamValues> {
    enum Own {
        Uuid,
        Json,
        Jsonb,
        Jsonpath,
        Numeric,
        /// strata's oid, a UInt32 (the catalog's Int32 ones are arrow-pg's), and `"char"`.
        Oid,
        Char,
        /// macaddr, macaddr8: its bytes in binary, macaddr_recv's and macaddr8_recv's.
        Mac(Type),
        /// bit, bit varying: bit_recv's length and bits in binary.
        Bits,
        /// money: cash_recv's int8 in binary, cash_in's text, as its cents. A parameter the
        /// client declared money is planned as one (strata_declared), `$1::text` too.
        Money,
        /// timetz: timetz_recv's int8 and int4 in binary, timetz_in's text in the session's zone.
        Timetz,
        /// xml: its text in either format, xml_in's and xml_recv's, as xmloption takes it.
        Xml,
        /// The geometric types: their receive functions' floats in binary, their input
        /// functions' text.
        Geo(crate::geo::Geo),
        /// inet, cidr (true): network_recv's bytes in binary, inet_in's and cidr_in's text, as
        /// strata's key.
        Inet(bool),
        /// tsvector, tsquery: their send functions' bytes in binary, their text otherwise.
        Ts(bool),
        /// A range: range_recv's bytes in binary, range_in's text in the session's style.
        Range(crate::range::Sub),
        Array(Element, u8),
        /// A user's composite: record_recv's columns in binary, record_in's text.
        Composite(u32),
    }
    let own: Vec<(usize, Own)> = (0..portal.parameter_len())
        .filter_map(|i| {
            let ty = wire.get(i)?;
            let own = if *ty == Type::UUID {
                Own::Uuid
            } else if *ty == Type::JSON {
                Own::Json
            } else if *ty == Type::JSONB {
                Own::Jsonb
            } else if *ty == Type::JSONPATH {
                Own::Jsonpath
            } else if *ty == Type::NUMERIC
                && !matches!(
                    types.get(i).copied().flatten(),
                    Some(DataType::Decimal128(..))
                )
            {
                // numeric's text (numeric.rs): arrow-pg would read it as a decimal of 28 digits.
                Own::Numeric
            } else if *ty == Type::OID && types.get(i).copied().flatten() == Some(&DataType::UInt32)
            {
                Own::Oid
            } else if *ty == Type::CHAR {
                Own::Char
            } else if [Type::MACADDR, Type::MACADDR8].contains(ty) {
                Own::Mac(ty.clone())
            } else if [Type::BIT, Type::VARBIT].contains(ty) {
                Own::Bits
            } else if *ty == Type::MONEY {
                Own::Money
            } else if *ty == Type::TIMETZ {
                Own::Timetz
            } else if *ty == Type::XML {
                Own::Xml
            } else if let Some((g, false)) = crate::geo::Geo::of_wire(ty) {
                Own::Geo(g)
            } else if [Type::INET, Type::CIDR].contains(ty) {
                Own::Inet(*ty == Type::CIDR)
            } else if [Type::TS_VECTOR, Type::TSQUERY].contains(ty) {
                Own::Ts(*ty == Type::TS_VECTOR)
            } else if let Kind::Composite(_) = ty.kind()
                && !crate::composite::fields(ty.oid()).is_empty()
            {
                Own::Composite(ty.oid())
            } else if let Some(sub) = crate::range::Sub::of_wire(ty) {
                Own::Range(sub)
            } else if matches!(ty.kind(), Kind::Array(_)) {
                // The dimensions of the column or cast the parameter is planned as.
                let planned = types.get(i).copied().flatten()?;
                let ndims = u8::try_from(crate::multidim::ndims(planned)).ok()?;
                // A json[], jsonb[], uuid[], jsonpath[], oid[] or "char"[] by its elements' type,
                // which the planned List(Utf8) or List(UInt32) has lost: a binary uuid is 16
                // bytes, not text, and each element is read by its type's input.
                let typed = [
                    Element::Json,
                    Element::Jsonb,
                    Element::Uuid,
                    Element::Jsonpath,
                    Element::Oid,
                    Element::Char,
                    Element::Macaddr,
                    Element::Macaddr8,
                    Element::Bit { len: None },
                    Element::Varbit { len: None },
                    // timetz_recv's twelve bytes, where the planned List(Int64) is an int8's.
                    Element::Timetz,
                    Element::Xml,
                    Element::Inet,
                    Element::Cidr,
                ]
                .into_iter()
                .chain(crate::geo::Geo::ALL.map(Element::Geo))
                .chain(crate::range::Sub::ALL.map(Element::Range))
                .find(|e| PgType::Array(*e, 1).wire() == *ty)
                // A user's enum[], the type's own array type (enums::wire_array_type): each
                // label read by enum_in, in text and binary.
                .or_else(|| match ty.kind() {
                    Kind::Array(e) if matches!(e.kind(), Kind::Enum(_)) => {
                        Some(Element::Enum { oid: e.oid() })
                    }
                    _ => None,
                });
                let element = match typed {
                    Some(element) => element,
                    None => array_element(&crate::multidim::flat_type(planned))?,
                };
                Own::Array(element, ndims)
            } else {
                return None;
            };
            Some((i, own))
        })
        .collect();
    if own.is_empty() {
        return crate::vector::bound_values(portal, types, cx)
            .map_err(|e| in_parameter(e, portal, wire, cx));
    }
    // vector::bound_values reads the others; in place of each of these, a text NULL.
    let mut rest: Portal<S> = Portal::default();
    let mut hints = portal.statement.parameter_types.clone();
    hints.resize(portal.parameter_len(), None);
    let mut rest_types = types.to_vec();
    rest_types.resize(portal.parameter_len(), None);
    rest.parameters = portal.parameters.clone();
    for (i, _) in &own {
        hints[*i] = Some(Type::TEXT);
        rest_types[*i] = Some(&DataType::Utf8);
        rest.parameters[*i] = None;
    }
    rest.statement = Arc::new(StoredStatement::new(
        portal.statement.id.clone(),
        portal.statement.statement.clone(),
        hints,
    ));
    rest.parameter_format = portal.parameter_format.clone();
    let rest = crate::vector::bound_values(&rest, &rest_types, cx);
    let ParamValues::List(mut values) = rest.map_err(|e| in_parameter(e, portal, wire, cx))? else {
        unreachable!("bound_values returns a list");
    };
    for (i, own) in own {
        // A json[], jsonb[], uuid[] or jsonpath[] value marked as its type, as the column or cast
        // the placeholder stands for is: unmarked, an UPDATE's assignment takes it for a text[].
        if let Own::Array(element, ndims) = &own {
            let field = PgType::Array(*element, *ndims).field("", true);
            if typed_list(&field).is_some() {
                values[i].metadata = Some(FieldMetadata::new_from_field(&field));
            }
        }
        // An oid and a "char" marked as theirs too: a plan that has its values before the casts
        // are planned (EXPLAIN, the plan cache's) would read the "char"'s by charin again.
        let marked = match own {
            Own::Oid => Some(PgType::Oid),
            Own::Char => Some(PgType::Char),
            Own::Money => Some(PgType::Money),
            Own::Timetz => Some(PgType::Timetz),
            // A key, which inet_in would refuse to read again.
            Own::Inet(false) => Some(PgType::Inet),
            Own::Inet(true) => Some(PgType::Cidr),
            Own::Composite(oid) => Some(PgType::Composite { oid }),
            Own::Range(sub) => Some(PgType::Range(sub)),
            _ => None,
        };
        if let Some(ty) = marked {
            values[i].metadata = Some(FieldMetadata::new_from_field(&ty.field("", true)));
        }
        let Some(raw) = &portal.parameters[i] else {
            values[i].value = match own {
                Own::Array(element, ndims) => {
                    ScalarValue::try_from(&PgType::Array(element, ndims).arrow())?
                }
                Own::Oid => ScalarValue::UInt32(None),
                Own::Composite(oid) => ScalarValue::try_from(&crate::composite::data_type(oid))?,
                Own::Money | Own::Timetz => ScalarValue::Int64(None),
                _ => ScalarValue::Utf8(None),
            };
            continue;
        };
        let binary = portal.parameter_format.is_binary(i);
        let text = || std::str::from_utf8(raw).map(str::to_owned);
        let read = || -> anyhow::Result<ScalarValue> {
            Ok(match own {
                // uuid_recv reads 16 bytes (pq_getmsgbytes): too few are its refusal, bytes left
                // over exec_bind_message's, of the parameter.
                Own::Uuid if binary => match <&[u8; 16]>::try_from(raw.as_ref()) {
                    Ok(bytes) => ScalarValue::Utf8(Some(uuid_text(bytes))),
                    Err(_) if raw.len() < 16 => {
                        Err(Refusal::new("08P01", "insufficient data left in message"))?
                    }
                    Err(_) => Err(Refusal::new(
                        "22P03",
                        format!("incorrect binary data format in bind parameter {}", i + 1),
                    ))?,
                },
                Own::Uuid => ScalarValue::Utf8(Some(canonical_uuid(&text()?)?)),
                // Bytes left over are exec_bind_message's refusal, of the parameter.
                Own::Mac(ty) if binary => match crate::macaddr::recv(ty == Type::MACADDR8, raw) {
                    Err(e) if e.code == "22P03" => Err(Refusal::new(
                        "22P03",
                        format!("incorrect binary data format in bind parameter {}", i + 1),
                    ))?,
                    text => ScalarValue::Utf8(Some(text?)),
                },
                Own::Mac(ty) => ScalarValue::Utf8(Some(match ty == Type::MACADDR {
                    true => crate::macaddr::canonical(&text()?)?,
                    false => crate::macaddr::canonical8(&text()?)?,
                })),
                Own::Bits if binary => match crate::bits::recv(raw) {
                    Err(e)
                        if e.code == "22P03" && e.to_string() == "incorrect binary data format" =>
                    {
                        Err(Refusal::new(
                            "22P03",
                            format!("incorrect binary data format in bind parameter {}", i + 1),
                        ))?
                    }
                    text => ScalarValue::Utf8(Some(text?)),
                },
                Own::Bits => ScalarValue::Utf8(Some(crate::bits::parse(&text()?)?)),
                // Bytes left over are exec_bind_message's refusal, of the parameter.
                Own::Inet(cidr) if binary => match crate::inet::recv(raw, cidr) {
                    Err(e) if e.to_string() == "incorrect binary data format" => {
                        Err(Refusal::new(
                            "22P03",
                            format!("incorrect binary data format in bind parameter {}", i + 1),
                        ))?
                    }
                    key => ScalarValue::Utf8(Some(key?)),
                },
                Own::Inet(cidr) => ScalarValue::Utf8(Some(crate::inet::canonical(&text()?, cidr)?)),
                Own::Money => ScalarValue::Int64(Some(match binary {
                    true => {
                        (crate::money::Cents::from_sql(&Type::MONEY, raw))
                            .map_err(|e| Refusal::new("22P03", e.to_string()))?
                            .0
                    }
                    false => crate::money::parse(&text()?)?,
                })),
                // Bytes left over are exec_bind_message's refusal, of the parameter.
                Own::Timetz if binary => match crate::timetz::recv(raw) {
                    Err(e) if e.code == "22P03" => Err(Refusal::new(
                        "22P03",
                        format!("incorrect binary data format in bind parameter {}", i + 1),
                    ))?,
                    key => ScalarValue::Int64(Some(key?)),
                },
                Own::Timetz => ScalarValue::Int64(Some(crate::timetz::parse(&text()?, cx)?)),
                Own::Json => {
                    let text = text()?;
                    check_json(&text)?;
                    ScalarValue::Utf8(Some(text))
                }
                Own::Xml => {
                    let text = text()?;
                    crate::xml::check(&text, cx.xml())?;
                    ScalarValue::Utf8(Some(text))
                }
                // Bytes left over are exec_bind_message's refusal, of the parameter.
                Own::Geo(g) if binary => match crate::geo::recv(g, raw) {
                    Err(e)
                        if e.code == "22P03" && e.to_string() == "incorrect binary data format" =>
                    {
                        Err(Refusal::new(
                            "22P03",
                            format!("incorrect binary data format in bind parameter {}", i + 1),
                        ))?
                    }
                    value => ScalarValue::Utf8(Some(value?.text())),
                },
                Own::Geo(g) => ScalarValue::Utf8(Some(crate::geo::canonical(g, &text()?)?)),
                // Bytes left over are exec_bind_message's refusal, of the parameter.
                Own::Ts(vector) if binary => match crate::tsearch::recv(vector, raw) {
                    Err(e)
                        if e.code == "22P03" && e.to_string() == "incorrect binary data format" =>
                    {
                        Err(Refusal::new(
                            "22P03",
                            format!("incorrect binary data format in bind parameter {}", i + 1),
                        ))?
                    }
                    text => ScalarValue::Utf8(Some(text?)),
                },
                Own::Ts(true) => {
                    ScalarValue::Utf8(Some(crate::tsearch::canonical_vector(&text()?)?))
                }
                Own::Ts(false) => {
                    ScalarValue::Utf8(Some(crate::tsearch::canonical_query(&text()?)?))
                }
                // Bytes left over are exec_bind_message's refusal, of the parameter.
                Own::Range(sub) if binary => match crate::range::recv(sub, raw) {
                    Err(e)
                        if e.code == "22P03" && e.to_string() == "incorrect binary data format" =>
                    {
                        Err(Refusal::new(
                            "22P03",
                            format!("incorrect binary data format in bind parameter {}", i + 1),
                        ))?
                    }
                    range => ScalarValue::Utf8(Some(range?)),
                },
                Own::Range(sub) => {
                    ScalarValue::Utf8(Some(crate::range::canonical(sub, &text()?, cx)?))
                }
                // Its text, which `::jsonb` (jsonb_in) reads; in binary after its version byte,
                // another refused as jsonb_recv refuses it.
                Own::Jsonb => {
                    let text = match binary {
                        true => crate::types::JsonbText::from_sql(&Type::JSONB, raw)
                            .map_err(|e| Refusal::new("XX000", e.to_string()))?
                            .0
                            .to_owned(),
                        // Read now, as jsonb_in reads it at Bind: its refusal names the parameter.
                        false => {
                            let text = text()?;
                            crate::jsonb::Jsonb::parse(&text)?;
                            text
                        }
                    };
                    ScalarValue::Utf8(Some(text))
                }
                Own::Jsonpath => {
                    let text = match binary {
                        // jsonpath_recv's elog, which has no SQLSTATE of its own, or the protocol's
                        // refusal to read its version byte.
                        true => JsonpathText::from_sql(&Type::JSONPATH, raw)
                            .map_err(|e| match raw.is_empty() {
                                true => Refusal::new("08P01", e.to_string()),
                                false => Refusal::new("XX000", e.to_string()),
                            })?
                            .0
                            .to_owned(),
                        // Read now, as jsonpath_in reads it at Bind: its refusal names the parameter.
                        false => {
                            let text = text()?;
                            crate::jsonpath::canonical(&text)?;
                            text
                        }
                    };
                    ScalarValue::Utf8(Some(text))
                }
                Own::Numeric if binary => {
                    ScalarValue::Utf8(Some(crate::numeric::Num::from_binary(raw)?.to_text()))
                }
                Own::Numeric => ScalarValue::Utf8(Some(crate::numeric::canonical(&text()?, None)?)),
                // oid_recv's four bytes, charrecv's one; in text oidin and charin.
                Own::Oid if binary => ScalarValue::UInt32(Some(
                    u32::from_sql(&Type::OID, raw)
                        .map_err(|e| Refusal::new("22P03", e.to_string()))?,
                )),
                Own::Oid => ScalarValue::UInt32(Some(crate::types::oid_in(&text()?)?)),
                Own::Char if binary => ScalarValue::Utf8(Some(char_text(
                    i8::from_sql(&Type::CHAR, raw)
                        .map_err(|e| Refusal::new("22P03", e.to_string()))?
                        as u8,
                ))),
                Own::Char => ScalarValue::Utf8(Some(char_in(&text()?))),
                Own::Composite(oid) => {
                    let record = match binary {
                        // Bytes left over are exec_bind_message's refusal, of the parameter.
                        true => crate::composite::from_binary(oid, &[Some(raw.clone())], cx.xml())
                            .map_err(|e| match e.downcast_ref::<Refusal>() {
                                Some(r)
                                    if r.code == "22P03"
                                        && r.to_string() == "incorrect binary data format" =>
                                {
                                    Refusal::new(
                                        "22P03",
                                        format!(
                                            "incorrect binary data format in bind parameter {}",
                                            i + 1
                                        ),
                                    )
                                    .into()
                                }
                                _ => e,
                            })?,
                        false => {
                            let text: ArrayRef = Arc::new(StringArray::from(vec![text()?]));
                            crate::composite::from_text(&text, oid, false, cx)?
                        }
                    };
                    ScalarValue::try_from_array(&record, 0)?
                }
                Own::Array(element, ndims) => {
                    let list = if binary {
                        let raw = RawArray::from_sql(&wire[i], raw)
                            .map_err(|e| Refusal::new("22P03", e.to_string()))?;
                        arrays_from_raw(element, ndims, vec![Some(raw)], cx.xml())?
                    } else {
                        let text: ArrayRef = Arc::new(StringArray::from(vec![text()?]));
                        arrays_from_text(&text, element, false, usize::from(ndims), cx)?
                    };
                    ScalarValue::List(Arc::new(list.as_list::<i32>().clone()))
                }
            })
        };
        values[i].value = read().map_err(|e| at_parameter(e, portal, i))?;
    }
    Ok(ParamValues::List(values))
}

/// An error of arrow-pg's reading the parameters, which names none, as Postgres reports it at
/// Bind: the input function's refusal of the first parameter its type does not read.
fn in_parameter<S: Clone + Default>(
    e: anyhow::Error,
    portal: &Portal<S>,
    wire: &[Type],
    cx: &crate::datetime::Context,
) -> anyhow::Error {
    let refused = (0..portal.parameter_len()).find_map(|i| {
        let raw = portal.parameters.get(i)?.as_deref()?;
        let ty = PgType::from_typname(wire.get(i)?.name())?;
        let text = std::str::from_utf8(raw).ok()?;
        let text: ArrayRef = Arc::new(StringArray::from(vec![text]));
        // A date or time in the session's DateStyle and zone, as vector::bound_values reads it.
        let read = match ty {
            PgType::Date
            | PgType::Timestamp
            | PgType::TimestampTz
            | PgType::Time
            | PgType::Interval => {
                let options = datafusion::arrow::compute::CastOptions {
                    safe: false,
                    ..Default::default()
                };
                let read = crate::types::values_from_text(&text, &ty.arrow(), &options, cx);
                read.map_err(|e| match e {
                    datafusion::arrow::error::ArrowError::ExternalError(e) => {
                        match e.downcast::<Refusal>() {
                            Ok(refusal) => anyhow::Error::new(*refusal),
                            Err(e) => anyhow::anyhow!(e),
                        }
                    }
                    e => e.into(),
                })
            }
            _ => crate::types::cast_text(&text, ty, false, cx),
        };
        let binary = portal.parameter_format.is_binary(i);
        Some((i, read.err().filter(|_| !binary)?))
    });
    match refused {
        Some((i, refused)) => at_parameter(refused, portal, i),
        None => e,
    }
}

/// A binary value of a fixed-size type that is not its size: the receive function reads past its
/// end (pq_getmsgint's 08P01) or leaves bytes unread (exec_bind_message's 22P03).
fn sized<S: Clone + Default>(portal: &Portal<S>, wire: &[Type]) -> Option<(usize, Refusal)> {
    (0..portal.parameter_len()).find_map(|i| {
        let raw = portal.parameters.get(i)?.as_deref()?;
        let size = match *wire.get(i)? {
            Type::BOOL | Type::CHAR => 1,
            Type::INT2 => 2,
            Type::INT4 | Type::FLOAT4 | Type::DATE | Type::OID => 4,
            Type::INT8
            | Type::FLOAT8
            | Type::TIME
            | Type::TIMESTAMP
            | Type::TIMESTAMPTZ
            | Type::MONEY => 8,
            Type::UUID | Type::INTERVAL => 16,
            _ => return None,
        };
        let refusal = match raw.len().cmp(&size) {
            std::cmp::Ordering::Less => Refusal::new("08P01", "insufficient data left in message"),
            std::cmp::Ordering::Greater => Refusal::new(
                "22P03",
                format!("incorrect binary data format in bind parameter {}", i + 1),
            ),
            std::cmp::Ordering::Equal => return None,
        };
        portal.parameter_format.is_binary(i).then_some((i, refusal))
    })
}

/// What exec_bind_message refuses of the values bound in `portal` before any plan reads them,
/// with the parameter in the CONTEXT: a fixed-size binary value of another size, a binary inet or
/// cidr network_recv refuses, an enum's label enum_in or enum_recv does not know. Read at Bind,
/// as Postgres reads them, so a named portal is refused at its Bind.
pub(crate) fn bind_refusal<S: Clone + Default>(
    portal: &Portal<S>,
    wire: &[Type],
) -> Option<anyhow::Error> {
    if let Some((i, refusal)) = sized(portal, wire) {
        return Some(at_parameter(refusal.into(), portal, i));
    }
    (0..portal.parameter_len()).find_map(|i| {
        let raw = portal.parameters.get(i)?.as_deref()?;
        let ty = wire.get(i)?;
        let binary = portal.parameter_format.is_binary(i);
        let refusal = if binary && [Type::INET, Type::CIDR].contains(ty) {
            match crate::inet::recv(raw, *ty == Type::CIDR).err()? {
                // Bytes left over are exec_bind_message's refusal, of the parameter.
                e if e.to_string() == "incorrect binary data format" => Refusal::new(
                    "22P03",
                    format!("incorrect binary data format in bind parameter {}", i + 1),
                ),
                e => e,
            }
        } else if let Kind::Enum(_) = ty.kind() {
            let ty = crate::enums::current(ty.oid()).ok()?;
            let label = std::str::from_utf8(raw).ok()?;
            crate::enums::input(&ty, label).err()?
        } else {
            return None;
        };
        Some(at_parameter(refusal.into(), portal, i))
    })
}

/// An error reading parameter `i`, its input function's refusal, with the parameter in the
/// CONTEXT as Postgres has it.
pub(crate) fn at_parameter<S>(e: anyhow::Error, portal: &Portal<S>, i: usize) -> anyhow::Error {
    let Some(refused) = e.chain().find_map(|c| c.downcast_ref::<Refusal>()) else {
        return e;
    };
    let name = match portal.name.as_str() {
        pgwire::api::DEFAULT_NAME => "unnamed portal".to_owned(),
        name => format!("portal \"{name}\""),
    };
    // Postgres's log_parameter_max_length_on_error, 0 by default, prints no value; of a binary
    // one not even that (bind_param_error_callback has no text of it).
    let context = match portal.parameter_format.is_binary(i) {
        true => format!("{name} parameter ${}", i + 1),
        false => format!("{name} parameter ${} = '...'", i + 1),
    };
    anyhow::anyhow!(refused.copy().within(context))
}

/// A type's name as the leaves read it: bit of no length quoted, as `bit` alone is bit(1).
fn leaf_type_name(name: &str) -> String {
    match name.strip_prefix("bit") {
        Some(rest) if rest.is_empty() || rest.starts_with('[') => format!("\"bit\"{rest}"),
        _ => name.to_owned(),
    }
}

/// The cast a function of this module is on the leaves: its name and the type cast to.
pub fn leaf_cast(name: &str, args: &[Expr]) -> Option<String> {
    Some(match name {
        "strata_uuid_in" => "uuid".to_owned(),
        "strata_json_in" => "json".to_owned(),
        "strata_xml_in" => "xml".to_owned(),
        name if let Some(g) = crate::geo::Geo::of_input(name) => g.name().to_owned(),
        "strata_bytea_in" => "bytea".to_owned(),
        "strata_bytea_out" | "strata_array_out" | "strata_char_out" => "text".to_owned(),
        "strata_char_in" | "strata_int_char" => "\"char\"".to_owned(),
        "strata_char_int" | "strata_oid_int" => "integer".to_owned(),
        "strata_int_oid" => "oid".to_owned(),
        "strata_macaddr_in" | "strata_macaddr8_macaddr" => "macaddr".to_owned(),
        "strata_macaddr8_in" => "macaddr8".to_owned(),
        "strata_inet_in" => "inet".to_owned(),
        "strata_cidr_in" | "strata_inet_cidr" => "cidr".to_owned(),
        "strata_inet_text" => "text".to_owned(),
        // inet_out and cidr_out are a cast to name's (I/O conversion), and no IPv6 text reaches
        // name's 63 bytes.
        "strata_inet_out" => "name".to_owned(),
        "strata_tsvector_in" => "tsvector".to_owned(),
        "strata_tsquery_in" => "tsquery".to_owned(),
        "strata_tsquery_out" => "text".to_owned(),
        name if let Some(sub) = crate::range::of_input(name) => sub.name().to_owned(),
        name if crate::range::of_output(name).is_some() => "text".to_owned(),
        // Quoted: `bit` alone is bit(1), which would cut the value.
        "strata_bit_in" => "\"bit\"".to_owned(),
        "strata_varbit_in" => "varbit".to_owned(),
        "strata_bit_int4" => "integer".to_owned(),
        "strata_bit_int8" => "bigint".to_owned(),
        "strata_money_in" | "strata_int_money" | "strata_numeric_money" => "money".to_owned(),
        "strata_money_out" | "strata_timetz_out" => "text".to_owned(),
        "strata_timetz_in" | "strata_time_timetz" | "strata_timestamptz_timetz" => {
            "timetz".to_owned()
        }
        "strata_timetz_time" => "time".to_owned(),
        // strata_money_numeric stays on the aggregator (table::leaf_sql).
        "strata_int_bit" => match args.get(1) {
            Some(Expr::Literal(n, _)) => format!("bit({})", typmod_of(n)?),
            _ => return None,
        },
        name if let Some(ty) = crate::datemath::Conversion::leaf_type(name) => ty.to_owned(),
        name if let Some(modifier) = Modifier::named(name) => match args.get(1) {
            Some(Expr::Literal(n, _)) => modifier.type_name(typmod_of(n)?),
            _ => return None,
        },
        TEXT_IN => match args.get(1) {
            Some(Expr::Literal(ScalarValue::TimestampMicrosecond(_, None), _)) => {
                "timestamp".to_owned()
            }
            Some(Expr::Literal(ScalarValue::TimestampMicrosecond(_, Some(_)), _)) => {
                "timestamptz".to_owned()
            }
            Some(Expr::Literal(ScalarValue::Date32(_), _)) => "date".to_owned(),
            Some(Expr::Literal(ScalarValue::Int16(_), _)) => "smallint".to_owned(),
            Some(Expr::Literal(ScalarValue::Int32(_), _)) => "integer".to_owned(),
            Some(Expr::Literal(ScalarValue::Int64(_), _)) => "bigint".to_owned(),
            Some(Expr::Literal(ScalarValue::Float32(_), _)) => "real".to_owned(),
            Some(Expr::Literal(ScalarValue::Float64(_), _)) => "double precision".to_owned(),
            Some(Expr::Literal(ScalarValue::Boolean(_), _)) => "boolean".to_owned(),
            Some(Expr::Literal(ScalarValue::UInt32(_), _)) => "oid".to_owned(),
            Some(Expr::Literal(
                ScalarValue::Time64Microsecond(_) | ScalarValue::Time64Nanosecond(_),
                _,
            )) => "time".to_owned(),
            Some(Expr::Literal(ScalarValue::IntervalMonthDayNano(_), _)) => match args.get(2) {
                Some(Expr::Literal(ScalarValue::Int64(Some(typmod)), _)) => {
                    Modifier::Interval.type_name(*typmod)
                }
                _ => "interval".to_owned(),
            },
            _ => return None,
        },
        "strata_array_in" | TYPED => match (name, args.get(1)) {
            ("strata_array_in", Some(Expr::Literal(ScalarValue::Utf8(Some(element)), _))) => {
                leaf_type_name(&format!("{element}[]"))
            }
            (_, Some(Expr::Literal(ScalarValue::Utf8(Some(ty)), _))) => leaf_type_name(ty),
            _ => return None,
        },
        _ => return None,
    })
}

const TYPED: &str = "strata_typed";

/// strata_typed(value, 'json').
pub(crate) fn typed(value: Expr, ty: &str) -> Expr {
    let udf = ScalarUDF::new_from_impl(Typed {
        signature: Signature::any(2, Volatility::Immutable),
    });
    Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(udf), vec![value, lit(ty)]))
}

/// strata_typed(value, 'json'): `value`, text, as the type named, one strata marks text as (json,
/// jsonb, uuid, jsonpath): a CASE's or coalesce's result of that common type (vendor's
/// values.rs as_typed), which DataFusion's give as text. A cast on the leaves.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Typed {
    signature: Signature,
}

impl ScalarUDFImpl for Typed {
    fn name(&self) -> &str {
        TYPED
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> DfResult<DataType> {
        Ok(args[0].clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let field = &args.arg_fields[0];
        let ty = match args.scalar_arguments.get(1) {
            Some(Some(ScalarValue::Utf8(Some(name)))) => PgType::from_typname(name),
            _ => None,
        };
        // A list's item field as the value has it: DataFusion's make_array and array_agg name
        // and mark it their own ways. An array's mark is its type's of any dimensions.
        let flat = crate::multidim::flat_type(field.data_type());
        match ty {
            Some(ty) if crate::multidim::flat_type(&ty.arrow()).equals_datatype(&flat) => {
                let typed = ty.field(field.name(), field.is_nullable());
                Ok(Arc::new(typed.with_data_type(field.data_type().clone())))
            }
            _ => Err(DataFusionError::Internal(format!(
                "{TYPED} of {} as {:?}",
                field.data_type(),
                args.scalar_arguments.get(1)
            ))),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        Ok(args.args[0].clone())
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct InOutUdf {
    kind: InOut,
    signature: Signature,
}

impl InOutUdf {
    /// strata_array_in's array type, its second argument: the element and the dimensions.
    fn array(args: &[Option<&ScalarValue>]) -> DfResult<(Element, u8)> {
        let name = match args.get(1) {
            Some(Some(ScalarValue::Utf8(Some(name)))) => name,
            _ => {
                return datafusion::common::plan_err!(
                    "strata_array_in takes the array type as a literal"
                );
            }
        };
        match PgType::from_typname(name) {
            Some(PgType::Array(element, ndims)) => Ok((element, ndims)),
            _ => datafusion::common::plan_err!("arrays of {name} are not supported"),
        }
    }

    /// strata_money_numeric's numeric type, its second argument.
    fn numeric(args: &[Option<&ScalarValue>]) -> DfResult<PgType> {
        match args.get(1) {
            Some(Some(ScalarValue::Utf8(Some(name)))) => match PgType::from_typname(name) {
                Some(ty @ (PgType::Numeric { .. } | PgType::NumericText { .. })) => Ok(ty),
                _ => datafusion::common::plan_err!("{name} is not a numeric type"),
            },
            _ => datafusion::common::plan_err!(
                "strata_money_numeric takes the numeric type as a literal"
            ),
        }
    }
}

/// The numerics of `values`, a Decimal128's or numeric's text (numeric.rs).
pub(crate) fn numbers(values: &ArrayRef) -> Result<Vec<Option<crate::numeric::Num>>, Refusal> {
    use crate::numeric::Num;
    match values.data_type() {
        &DataType::Decimal128(_, scale) => Ok((values.as_primitive::<Decimal128Type>().iter())
            .map(|v| v.map(|v| Num::from_decimal(v, scale)))
            .collect()),
        _ => {
            let text =
                cast(values, &DataType::Utf8).map_err(|e| Refusal::new("XX000", e.to_string()))?;
            (text.as_string::<i32>().iter())
                .map(|v| v.map(Num::parse).transpose())
                .collect()
        }
    }
}

/// `values` as a column of `ty`, numeric(p,s) (a Decimal128's) or numeric's text, each rounded to
/// the type's scale and refused past its precision, as apply_typmod does.
fn numeric_column(
    values: impl Iterator<Item = Option<crate::numeric::Num>>,
    ty: PgType,
) -> Result<ArrayRef, Refusal> {
    Ok(match ty {
        PgType::Numeric { precision, scale } => {
            let mantissas = values
                .map(|v| v.map(|n| n.to_decimal(precision, scale as i8)).transpose())
                .collect::<Result<Vec<_>, _>>()?;
            Arc::new(
                datafusion::arrow::array::Decimal128Array::from(mantissas)
                    .with_precision_and_scale(precision, scale as i8)
                    .map_err(|e| Refusal::new("XX000", e.to_string()))?,
            )
        }
        PgType::NumericText { typmod } => {
            let texts = values
                .map(|v| {
                    v.map(|n| match typmod {
                        Some((precision, scale)) => {
                            n.typmod(u32::from(precision), u32::from(scale))
                        }
                        None => Ok(n),
                    })
                    .transpose()
                    .map(|n| n.map(|n| n.to_text()))
                })
                .collect::<Result<StringArray, _>>()?;
            Arc::new(texts)
        }
        ty => Err(Refusal::new(
            "XX000",
            format!("{} is not a numeric type", ty.name()),
        ))?,
    })
}

/// Whether `text` is an array literal without elements. Each planner that asks an input call's
/// type asks it, so a literal of many elements ends at its first.
fn of_no_elements(text: &str) -> bool {
    let bare = |c: char| matches!(c, '{' | '}' | ',') || c.is_whitespace();
    (text.trim_start().starts_with('[') || text.chars().all(bare))
        && parse_array_dims(text).is_ok_and(|(_, dims)| dims.is_empty())
}

impl ScalarUDFImpl for InOutUdf {
    fn name(&self) -> &str {
        match self.kind {
            InOut::Uuid => "strata_uuid_in",
            InOut::Json => "strata_json_in",
            InOut::Jsonpath => "strata_jsonpath_in",
            InOut::ByteaIn => "strata_bytea_in",
            InOut::ByteaOut => "strata_bytea_out",
            InOut::ArrayIn => "strata_array_in",
            InOut::ArrayOut => "strata_array_out",
            InOut::ArrayTexts => "strata_array_texts",
            InOut::RecordOut => "strata_record_out",
            InOut::GenRandomUuid => "gen_random_uuid",
            InOut::CharIn => "strata_char_in",
            InOut::CharOut => "strata_char_out",
            InOut::CharInt => "strata_char_int",
            InOut::IntChar => "strata_int_char",
            InOut::OidInt => "strata_oid_int",
            InOut::IntOid => "strata_int_oid",
            InOut::Macaddr => "strata_macaddr_in",
            InOut::Macaddr8 => "strata_macaddr8_in",
            InOut::Mac8Mac => "strata_macaddr8_macaddr",
            InOut::TsvectorIn => "strata_tsvector_in",
            InOut::TsqueryIn => "strata_tsquery_in",
            InOut::TsqueryOut => "strata_tsquery_out",
            InOut::BitIn => "strata_bit_in",
            InOut::VarbitIn => "strata_varbit_in",
            InOut::IntBit => "strata_int_bit",
            InOut::BitInt4 => "strata_bit_int4",
            InOut::BitInt8 => "strata_bit_int8",
            InOut::MoneyIn => "strata_money_in",
            InOut::MoneyOut => "strata_money_out",
            InOut::IntMoney => "strata_int_money",
            InOut::NumericMoney => "strata_numeric_money",
            InOut::MoneyNumeric => "strata_money_numeric",
            InOut::TimetzIn => "strata_timetz_in",
            InOut::TimetzOut => "strata_timetz_out",
            InOut::TimeTimetz => "strata_time_timetz",
            InOut::TimestamptzTimetz => "strata_timestamptz_timetz",
            InOut::TimetzTime => "strata_timetz_time",
            InOut::XmlIn => "strata_xml_in",
            InOut::InetIn => "strata_inet_in",
            InOut::CidrIn => "strata_cidr_in",
            InOut::InetCidr => "strata_inet_cidr",
            InOut::InetText => "strata_inet_text",
            InOut::InetOut => "strata_inet_out",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        datafusion::common::internal_err!("return_field_from_args is used instead")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let field = |ty: PgType| Arc::new(mark(Field::new(self.name(), ty.arrow(), true), ty));
        Ok(match self.kind {
            InOut::Uuid | InOut::GenRandomUuid => field(PgType::Uuid),
            InOut::Json => field(PgType::Json),
            InOut::Jsonpath => field(PgType::Jsonpath),
            InOut::ByteaIn => field(PgType::Bytea),
            InOut::ByteaOut | InOut::ArrayOut | InOut::CharOut | InOut::RecordOut => {
                field(PgType::Text)
            }
            InOut::CharIn | InOut::IntChar => Arc::new(PgType::Char.field(self.name(), true)),
            InOut::CharInt | InOut::OidInt => field(PgType::Int4),
            InOut::IntOid => field(PgType::Oid),
            InOut::Macaddr => field(PgType::Macaddr),
            // A macaddr8[]'s elements each (array_coerce), of its dimensions.
            InOut::Mac8Mac => match crate::multidim::ndims(args.arg_fields[0].data_type()) {
                0 => field(PgType::Macaddr),
                ndims => {
                    crate::multidim::nested_field(&field(PgType::Array(Element::Macaddr, 1)), ndims)
                }
            },
            InOut::Macaddr8 => field(PgType::Macaddr8),
            InOut::TsvectorIn => field(PgType::Tsvector),
            InOut::TsqueryIn => field(PgType::Tsquery),
            InOut::TsqueryOut => field(PgType::Text),
            // IntBit's length is its argument's (invoke): views, CTAS and Describe read the cast
            // as planned, bit(n), before Casts makes it this call.
            InOut::BitIn | InOut::IntBit => field(PgType::Bit { len: None }),
            InOut::VarbitIn => field(PgType::Varbit { len: None }),
            InOut::BitInt4 => field(PgType::Int4),
            InOut::BitInt8 => field(PgType::Int8),
            InOut::MoneyIn | InOut::IntMoney | InOut::NumericMoney => field(PgType::Money),
            InOut::MoneyOut => field(PgType::Text),
            InOut::MoneyNumeric => field(Self::numeric(args.scalar_arguments)?),
            InOut::TimetzIn | InOut::TimeTimetz | InOut::TimestamptzTimetz => field(PgType::Timetz),
            InOut::TimetzOut => field(PgType::Text),
            InOut::TimetzTime => field(PgType::Time),
            InOut::XmlIn => field(PgType::Xml),
            InOut::InetIn => field(PgType::Inet),
            InOut::CidrIn => field(PgType::Cidr),
            // An inet[]'s elements each (array_coerce), of its dimensions.
            InOut::InetCidr => match crate::multidim::ndims(args.arg_fields[0].data_type()) {
                0 => field(PgType::Cidr),
                ndims => {
                    crate::multidim::nested_field(&field(PgType::Array(Element::Cidr, 1)), ndims)
                }
            },
            // An inet[]'s or cidr[]'s elements each, of its dimensions (`ia::text[]`).
            InOut::InetText => match crate::multidim::ndims(args.arg_fields[0].data_type()) {
                0 => field(PgType::Text),
                ndims => {
                    crate::multidim::nested_field(&field(PgType::Array(Element::Text, 1)), ndims)
                }
            },
            InOut::InetOut => field(PgType::Text),
            InOut::ArrayTexts => crate::multidim::nested_field(
                &field(PgType::Array(Element::Text, 1)),
                crate::multidim::ndims(args.arg_fields[0].data_type()),
            ),
            InOut::ArrayIn => {
                let (element, declared) = Self::array(args.scalar_arguments)?;
                let array = field(PgType::Array(element, 1));
                // A literal's dimensions are its text's, as the SQL planner types its cast; an
                // empty array, of none, and other text are the type's.
                let ndims = match args.scalar_arguments.first() {
                    Some(Some(
                        ScalarValue::Utf8(Some(text))
                        | ScalarValue::Utf8View(Some(text))
                        | ScalarValue::LargeUtf8(Some(text)),
                    )) if !of_no_elements(text) => datafusion::sql::utils::array_text_ndims(text),
                    _ => usize::from(declared),
                };
                crate::multidim::nested_field(&array, ndims)
            }
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        if self.kind == InOut::GenRandomUuid {
            // DataFusion's uuid() is version 4, as gen_random_uuid, in uuid_out's text.
            return datafusion::functions::string::uuid().invoke_with_args(args);
        }
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let input = args.args[0].to_array(if scalar { 1 } else { args.number_rows })?;
        let output: ArrayRef = match self.kind {
            InOut::Uuid => map_text(&input, |t| canonical_uuid(t).map(Some)).map_err(refusal)?,
            InOut::Json => {
                map_text(&input, |t| check_json(t).map(|()| Some(t.to_owned()))).map_err(refusal)?
            }
            InOut::Jsonpath => {
                map_text(&input, |t| crate::jsonpath::canonical(t).map(Some)).map_err(refusal)?
            }
            InOut::XmlIn => {
                let mode = crate::datetime::Context::of(&args.config_options).xml();
                map_text(&input, |t| {
                    (crate::xml::check(t, mode).map_err(|e| e.literal(t)))
                        .map(|()| Some(t.to_owned()))
                })
                .map_err(refusal)?
            }
            InOut::ByteaIn => {
                let text = cast(&input, &DataType::Utf8)?;
                let mut out = BinaryBuilder::with_capacity(text.len(), text.len() * 8);
                for value in text.as_string::<i32>() {
                    match value {
                        Some(value) => out.append_value(parse_bytea(value).map_err(refusal)?),
                        None => out.append_null(),
                    }
                }
                Arc::new(out.finish())
            }
            InOut::ByteaOut => {
                let bytes = cast(&input, &DataType::Binary)?;
                let bytes: &BinaryArray = bytes.as_binary();
                let text: StringArray = bytes.iter().map(|b| b.map(bytea_text)).collect();
                Arc::new(text)
            }
            InOut::ArrayIn => {
                let element = match &args.args[1] {
                    ColumnarValue::Scalar(value) => Self::array(&[None, Some(value)])?.0,
                    ColumnarValue::Array(_) => {
                        return datafusion::common::plan_err!(
                            "strata_array_in takes the array type as a literal"
                        );
                    }
                };
                let ndims = crate::multidim::ndims(args.return_field.data_type());
                let cx = crate::datetime::Context::of(&args.config_options);
                arrays_from_text(&input, element, false, ndims, &cx).map_err(|e| {
                    match e.downcast::<Refusal>() {
                        Ok(refused) => refusal(refused),
                        Err(e) => DataFusionError::Execution(format!("{e:#}")),
                    }
                })?
            }
            // array_out writes each element as its type's output does in the session: a
            // timestamptz in its zone, dates, timestamps and intervals in its styles.
            // Joined at a box[]'s `;`, in the session's extra_float_digits.
            InOut::ArrayOut if let Some(Element::Geo(g)) = typed_list(&args.arg_fields[0]) => {
                let digits = crate::geo::digits(&args.config_options);
                Arc::new(crate::geo::array_texts(&input, g, digits)?)
            }
            InOut::ArrayOut => {
                let input = in_session_zone(input, &args.config_options)?;
                // A "char"[]'s elements by the argument's field, as ArrayToString's.
                // And a money[]'s, its cents, as cash_out writes them.
                let input = match typed_list(&args.arg_fields[0]) {
                    Some(Element::Char) => char_items(&input)?,
                    Some(Element::Money) => money_lists(&input, crate::money::format)?,
                    Some(Element::Timetz) => money_lists(&input, crate::timetz::format)?,
                    // xml_out of each, its declaration rewritten.
                    Some(Element::Xml) => crate::multidim::map_elements(&input, &xml_outputs)?,
                    Some(Element::Tsquery) => crate::tsearch::query_texts(&input)?,
                    // inet_out's and cidr_out's text of each key.
                    Some(element @ (Element::Inet | Element::Cidr)) => {
                        crate::inet::texts(&input, element == Element::Cidr)?
                    }
                    Some(Element::Enum { .. }) => crate::enums::list_labels(&input)?,
                    _ => input,
                };
                let options = crate::settings::styles(&args.config_options);
                Arc::new(arrays_in_style(&input, &options)?)
            }
            InOut::ArrayTexts => {
                array_texts(&input, &args.arg_fields[0], &args.config_options, true)?
            }
            InOut::RecordOut => crate::server::record_values(
                input.as_struct(),
                false,
                Arc::new(crate::settings::styles(&args.config_options)),
            )?,
            InOut::CharIn => map_text(&input, |t| Ok(Some(char_in(t)))).map_err(refusal)?,
            InOut::CharOut => map_text(&input, |t| Ok(Some(char_out(t)))).map_err(refusal)?,
            InOut::CharInt => {
                let text = cast(&input, &DataType::Utf8)?;
                let ints: Int32Array = (text.as_string::<i32>().iter())
                    .map(|v| v.map(|v| char_byte(v).map(i32::from)).transpose())
                    .collect::<Result<_, _>>()
                    .map_err(refusal)?;
                Arc::new(ints)
            }
            InOut::IntChar => {
                let ints = cast(&input, &DataType::Int64)?;
                let chars: StringArray = (ints.as_primitive::<Int64Type>().iter())
                    .map(|v| {
                        v.map(|v| match i8::try_from(v) {
                            Ok(byte) => Ok(char_text(byte as u8)),
                            Err(_) => Err(Refusal::new("22003", "\"char\" out of range")),
                        })
                        .transpose()
                    })
                    .collect::<Result<_, _>>()
                    .map_err(refusal)?;
                Arc::new(chars)
            }
            InOut::OidInt => {
                let oids = cast(&input, &DataType::UInt32)?;
                let ints: Int32Array = oids.as_primitive::<UInt32Type>().unary(|v| v as i32);
                Arc::new(ints)
            }
            InOut::IntOid => {
                let wide = matches!(input.data_type(), DataType::Int64 | DataType::UInt64);
                let ints = cast(&input, &DataType::Int64)?;
                let oids: UInt32Array = (ints.as_primitive::<Int64Type>().iter())
                    .map(|v| {
                        v.map(|v| match (wide, u32::try_from(v)) {
                            (_, Ok(oid)) => Ok(oid),
                            // int2's and int4's bits: -1 is 4294967295.
                            (false, Err(_)) => Ok(v as i32 as u32),
                            (true, Err(_)) => Err(Refusal::new("22003", "OID out of range")),
                        })
                        .transpose()
                    })
                    .collect::<Result<_, _>>()
                    .map_err(refusal)?;
                Arc::new(oids)
            }
            InOut::Macaddr => {
                map_text(&input, |t| crate::macaddr::canonical(t).map(Some)).map_err(refusal)?
            }
            InOut::Macaddr8 => {
                map_text(&input, |t| crate::macaddr::canonical8(t).map(Some)).map_err(refusal)?
            }
            InOut::TsvectorIn => {
                map_text(&input, |t| crate::tsearch::canonical_vector(t).map(Some))
                    .map_err(refusal)?
            }
            // A constant's NOTICE is its literal's; a row's, each row's.
            InOut::TsqueryIn => map_text(&input, |t| match scalar {
                true => crate::tsearch::canonical_query(t).map(Some),
                false => crate::tsearch::canonical_query_row(t).map(Some),
            })
            .map_err(refusal)?,
            InOut::TsqueryOut => crate::tsearch::query_texts(&input)?,
            InOut::Mac8Mac => crate::multidim::map_elements(&input, &|values| {
                map_text(values, |t| crate::macaddr::to_macaddr(t).map(Some)).map_err(refusal)
            })?,
            InOut::BitIn | InOut::VarbitIn => {
                map_text(&input, |t| crate::bits::parse(t).map(Some)).map_err(refusal)?
            }
            InOut::IntBit => {
                let len = match &args.args[1] {
                    ColumnarValue::Scalar(n) => typmod_of(n).and_then(|n| usize::try_from(n).ok()),
                    ColumnarValue::Array(_) => None,
                };
                let ints = cast(&input, &DataType::Int64)?;
                let bits: StringArray = (ints.as_primitive::<Int64Type>().iter())
                    .map(|v| v.map(|v| crate::bits::from_int(v, len)))
                    .collect();
                Arc::new(bits)
            }
            InOut::BitInt4 | InOut::BitInt8 => {
                let width = match self.kind {
                    InOut::BitInt4 => 32,
                    _ => 64,
                };
                let text = cast(&input, &DataType::Utf8)?;
                let ints = (text.as_string::<i32>().iter())
                    .map(|v| v.map(|v| crate::bits::to_int(v, width)).transpose())
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(refusal)?;
                match self.kind {
                    InOut::BitInt4 => Arc::new(Int32Array::from_iter(
                        ints.into_iter().map(|v| v.map(|v| v as i32)),
                    )),
                    _ => Arc::new(datafusion::arrow::array::Int64Array::from(ints)),
                }
            }
            InOut::MoneyIn => {
                let text = cast(&input, &DataType::Utf8)?;
                let cents = (text.as_string::<i32>().iter())
                    .map(|v| v.map(crate::money::parse).transpose())
                    .collect::<Result<datafusion::arrow::array::Int64Array, _>>()
                    .map_err(refusal)?;
                Arc::new(cents)
            }
            InOut::MoneyOut => {
                let cents = cast(&input, &DataType::Int64)?;
                let text: StringArray = (cents.as_primitive::<Int64Type>().iter())
                    .map(|v| v.map(crate::money::format))
                    .collect();
                Arc::new(text)
            }
            InOut::IntMoney => {
                let ints = cast(&input, &DataType::Int64)?;
                let cents = (ints.as_primitive::<Int64Type>().iter())
                    .map(|v| v.map(crate::money::from_int).transpose())
                    .collect::<Result<datafusion::arrow::array::Int64Array, _>>()
                    .map_err(refusal)?;
                Arc::new(cents)
            }
            InOut::NumericMoney => {
                let amounts = numbers(&input).map_err(refusal)?;
                let cents = (amounts.iter())
                    .map(|v| v.as_ref().map(crate::money::from_numeric).transpose())
                    .collect::<Result<datafusion::arrow::array::Int64Array, _>>()
                    .map_err(refusal)?;
                Arc::new(cents)
            }
            InOut::MoneyNumeric => {
                let ty = match &args.args[1] {
                    ColumnarValue::Scalar(value) => Self::numeric(&[None, Some(value)])?,
                    ColumnarValue::Array(_) => {
                        return datafusion::common::plan_err!(
                            "strata_money_numeric takes the numeric type as a literal"
                        );
                    }
                };
                let cents = cast(&input, &DataType::Int64)?;
                let amounts = (cents.as_primitive::<Int64Type>().iter())
                    .map(|v| v.map(crate::money::to_numeric));
                numeric_column(amounts, ty).map_err(refusal)?
            }
            InOut::TimetzIn => {
                let cx = crate::datetime::Context::of(&args.config_options);
                let text = cast(&input, &DataType::Utf8)?;
                let keys = (text.as_string::<i32>().iter())
                    .map(|v| v.map(|v| crate::timetz::parse(v, &cx)).transpose())
                    .collect::<Result<datafusion::arrow::array::Int64Array, _>>()
                    .map_err(refusal)?;
                Arc::new(keys)
            }
            InOut::TimetzOut => {
                let keys = cast(&input, &DataType::Int64)?;
                let text: StringArray = (keys.as_primitive::<Int64Type>().iter())
                    .map(|v| v.map(crate::timetz::format))
                    .collect();
                Arc::new(text)
            }
            InOut::TimeTimetz => {
                let cx = crate::datetime::Context::of(&args.config_options);
                let times = cast(&input, &DataType::Time64(TimeUnit::Microsecond))?;
                let keys: datafusion::arrow::array::Int64Array =
                    (times.as_primitive::<Time64MicrosecondType>()).unary(|v| {
                        let (time, zone) = crate::datetime::time_timetz(v, &cx);
                        crate::timetz::pack(time, zone)
                    });
                Arc::new(keys)
            }
            InOut::TimestamptzTimetz => {
                let cx = crate::datetime::Context::of(&args.config_options);
                let stamps = cast(&input, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
                let keys: datafusion::arrow::array::Int64Array =
                    (stamps.as_primitive::<TimestampMicrosecondType>().iter())
                        .map(|v| {
                            let (time, zone) = crate::datetime::timestamptz_timetz(v?, &cx)?;
                            Some(crate::timetz::pack(time, zone))
                        })
                        .collect();
                Arc::new(keys)
            }
            InOut::TimetzTime => {
                let keys = cast(&input, &DataType::Int64)?;
                let times: datafusion::arrow::array::Time64MicrosecondArray =
                    (keys.as_primitive::<Int64Type>()).unary(|v| crate::timetz::unpack(v).0);
                Arc::new(times)
            }
            // A bound parameter is a key already (read_bound), marked so; an inet's made a cidr
            // as inet_to_cidr makes it, where the planner saw no mark on it.
            InOut::CidrIn if is_inet(&args.arg_fields[0]) => {
                crate::inet::map_keys(&input, crate::inet::to_cidr)?
            }
            InOut::InetIn | InOut::CidrIn if is_network(&args.arg_fields[0]) => input,
            InOut::InetIn | InOut::CidrIn => {
                let cidr = self.kind == InOut::CidrIn;
                map_text(&input, |t| crate::inet::canonical(t, cidr).map(Some)).map_err(refusal)?
            }
            InOut::InetCidr => crate::inet::map_keys(&input, crate::inet::to_cidr)?,
            InOut::InetText => crate::inet::shows(&input)?,
            InOut::InetOut => crate::inet::texts(&input, is_cidr(&args.arg_fields[0]))?,
            InOut::GenRandomUuid => unreachable!("returned above"),
        };
        if scalar {
            return Ok(ColumnarValue::Scalar(match output.data_type() {
                // The list as it is: try_from_array makes its element field anew, without the
                // mark numeric's text has (is_numeric_list).
                DataType::List(_) => ScalarValue::List(Arc::new(output.as_list::<i32>().clone())),
                _ => ScalarValue::try_from_array(&output, 0)?,
            }));
        }
        Ok(ColumnarValue::Array(output))
    }
}

/// Casts to and from these types as Postgres makes them, through the types' input and output
/// functions: Arrow would take a string's bytes as a bytea and refuse text for an array. A text
/// compared with a uuid is read as one, as Postgres reads the literal. An analyzer rule, as
/// vector.rs's: after type coercion, which adds the casts of INSERT and UPDATE values, and before
/// the optimizer folds constant casts.
#[derive(Debug)]
struct Casts;

impl AnalyzerRule for Casts {
    fn name(&self) -> &str {
        "strata_pg_type_casts"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> DfResult<LogicalPlan> {
        no_json_equality(&plan)?;
        let plan = plan.transform_up_with_subqueries(|plan| {
            let mut schema = merge_schema(&plan.inputs());
            if let LogicalPlan::TableScan(scan) = &plan {
                schema.merge(&DFSchema::try_from_qualified_schema(
                    scan.table_name.clone(),
                    &scan.source.schema(),
                )?);
            }
            let plan = match plan {
                LogicalPlan::Sort(mut sort) => {
                    sort.expr = array_order(sort.expr, &schema)?;
                    LogicalPlan::Sort(sort)
                }
                plan => plan,
            };
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let rewritten = expr.transform_up(|e| {
                    element_lookups(e, &schema)?
                        .transform_data(|e| rewrite(e, &schema))?
                        .transform_data(|e| keep_ends(e, &schema))?
                        .transform_data(|e| multidim_calls(e, &schema))
                })?;
                Ok(rewritten.update_data(|e| name.restore(e)))
            })
        })?;
        Ok(plan.data)
    }
}

/// The rule that reads literals as it plans, for the aggregator's session only, after the rules
/// that make casts the input functions (Casts, json.rs's).
pub fn install_inputs_rule(ctx: &SessionContext) {
    ctx.add_analyzer_rule(Arc::new(LiteralInputs));
}

/// The input functions the casts of a literal are made (Casts, json.rs, numeric.rs).
const INPUTS: [&str; 16] = [
    "strata_uuid_in",
    "strata_tsvector_in",
    "strata_tsquery_in",
    crate::enums::ENUM_IN,
    "strata_macaddr_in",
    "strata_macaddr8_in",
    "strata_bit_in",
    "strata_varbit_in",
    "strata_json_in",
    "strata_xml_in",
    "strata_jsonpath_in",
    "strata_bytea_in",
    "strata_array_in",
    "jsonb_in",
    "strata_numeric_in",
    TEXT_IN,
];

/// Each literal an input function reads, read as the statement is planned, as Postgres reads a
/// literal of a type as it parses (coerce_type of an unknown Const): text it refuses is refused
/// where it would never be evaluated (`CASE WHEN false THEN '{'::json END`), and before a row is
/// sent, at the literal. DataFusion's constant folding leaves a call that fails as it is, for
/// execution; only a cast's it raises.
#[derive(Debug)]
struct LiteralInputs;

impl AnalyzerRule for LiteralInputs {
    fn name(&self) -> &str {
        "strata_literal_inputs"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> DfResult<LogicalPlan> {
        let mut options = None;
        plan.apply_with_subqueries(|plan| {
            plan.apply_expressions(|e| {
                e.apply(|e| {
                    if let Expr::ScalarFunction(f) = e
                        && (INPUTS.contains(&f.name())
                            || crate::geo::Geo::of_input(f.name()).is_some()
                            || crate::range::of_input(f.name()).is_some())
                        && f.args.iter().all(|a| matches!(a, Expr::Literal(..)))
                    {
                        let options = options.get_or_insert_with(|| Arc::new(config.clone()));
                        read_literal(f, options)?;
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
            })
        })?;
        Ok(plan)
    }
}

/// Runs `f`, an input function of literals, for its refusal.
fn read_literal(f: &ScalarFunction, options: &Arc<ConfigOptions>) -> DfResult<()> {
    let empty = DFSchema::empty();
    let arg_fields = (f.args.iter())
        .map(|a| Ok(a.to_field(&empty)?.1))
        .collect::<DfResult<Vec<_>>>()?;
    let args = (f.args.iter())
        .filter_map(|a| match a {
            Expr::Literal(v, _) => Some(ColumnarValue::Scalar(v.clone())),
            _ => None,
        })
        .collect();
    f.func.invoke_with_args(ScalarFunctionArgs {
        args,
        arg_fields,
        number_rows: 1,
        return_field: Expr::ScalarFunction(f.clone()).to_field(&empty)?.1,
        config_options: Arc::clone(options),
    })?;
    Ok(())
}

/// A type modifier a cast applies, as Postgres's casts to varchar(n) and timestamp(p) do: the
/// first n characters (an explicit cast truncates; storing a longer value is the leaves' error),
/// the time rounded to p fractional digits, halves away from zero (AdjustTimestampForTypmod,
/// AdjustTimeForTypmod); an interval cut to its fields and rounded (AdjustIntervalForTypmod).
/// char(n) pads to n characters as well. varchar and bpchar of -1, and Text, give the type only:
/// a cast to varchar and the common type of strings (vendor's values.rs common_string), which a
/// cast cannot give, its logical field keeping the operand's marks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Modifier {
    Varchar,
    Bpchar,
    /// name: its text cut to 63 bytes (namein); no modifier.
    Name,
    Text,
    Timestamp,
    TimestampTz,
    Time,
    Timetz,
    Interval,
    /// bit(n) padded with zeros or cut to n, varbit(n) cut to n: an explicit cast's (bits::sized).
    Bit,
    Varbit,
}

impl Modifier {
    fn name(self) -> &'static str {
        match self {
            Self::Varchar => "strata_varchar",
            Self::Bpchar => "strata_bpchar",
            Self::Name => "strata_name",
            Self::Text => "strata_as_text",
            Self::Timestamp => "strata_timestamp",
            Self::TimestampTz => "strata_timestamptz",
            Self::Time => "strata_time",
            Self::Timetz => "strata_timetz",
            Self::Interval => "strata_interval",
            Self::Bit => "strata_bit",
            Self::Varbit => "strata_varbit",
        }
    }

    fn named(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|m| m.name() == name)
    }

    const ALL: [Self; 11] = [
        Self::Varchar,
        Self::Bpchar,
        Self::Name,
        Self::Text,
        Self::Timestamp,
        Self::TimestampTz,
        Self::Time,
        Self::Timetz,
        Self::Interval,
        Self::Bit,
        Self::Varbit,
    ];

    /// The type the leaves are sent a cast to, of the modifier `typmod`.
    fn type_name(self, typmod: i64) -> String {
        let name = match self {
            Self::Varchar if typmod < 0 => return "varchar".to_owned(),
            Self::Bpchar if typmod < 0 => return "bpchar".to_owned(),
            Self::Name => return "name".to_owned(),
            Self::Text => return "text".to_owned(),
            Self::Varchar => "varchar",
            Self::Bpchar => "char",
            Self::Timestamp => "timestamp",
            Self::TimestampTz => "timestamptz",
            Self::Time => "time",
            Self::Timetz => "timetz",
            Self::Bit => "bit",
            Self::Varbit => "varbit",
            Self::Interval => {
                let fields = crate::pgcatalog::interval_fields(typmod)
                    .map_or(String::new(), |f| format!(" {f}"));
                return match typmod & 0xffff {
                    0xffff => format!("interval{fields}"),
                    p => format!("interval{fields}({p})"),
                };
            }
        };
        format!("{name}({typmod})")
    }

    fn udf(self) -> ScalarUDF {
        ScalarUDF::new_from_impl(ModifierUdf {
            modifier: self,
            signature: Signature::any(2, Volatility::Immutable),
        })
    }

    fn call(self, value: Expr, typmod: i64) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::new(self.udf()),
            vec![value, lit(typmod)],
        ))
    }
}

/// `field` without the type modifier of its type or, an array type's, of its elements (the
/// planner's `timestamp(0)[]`), and the modifier; None for a field without one.
fn without_typmod(field: &Field) -> DfResult<Option<(Field, i64)>> {
    if let Some(typmod) = field.metadata().get(TYPMOD) {
        let typmod = typmod
            .parse()
            .map_err(|_| DataFusionError::Internal(format!("type modifier {typmod}")))?;
        let mut plain = field.clone();
        plain.metadata_mut().remove(TYPMOD);
        return Ok(Some((plain, typmod)));
    }
    let DataType::List(item) = field.data_type() else {
        return Ok(None);
    };
    Ok(without_typmod(item)?.map(|(item, typmod)| {
        let list = DataType::List(Arc::new(item));
        (field.clone().with_data_type(list), typmod)
    }))
}

/// The atttypmod of a cast to `field`, a type with a modifier (types.rs PgTypePlanner): a
/// timestamp's, time's or interval's, as it is; an array's is its elements' (Postgres's
/// `timestamp(3)[]`), which the planner marks (without_typmod). A cast to varchar(n) or char(n)
/// is a modifier's function (modifier_typmod).
pub(crate) fn cast_typmod(field: &Field) -> Option<i32> {
    match (field.metadata().get(TYPMOD), field.data_type()) {
        (Some(typmod), _) => typmod.parse().ok(),
        (None, DataType::List(item)) => cast_typmod(item),
        (None, _) => None,
    }
}

/// The type and atttypmod Postgres gives an expression that applies a modifier, which a view's
/// column keeps: varchar(n)'s n + 4 (VARHDRSZ), and the others' as they are.
pub(crate) fn modifier_typmod(e: &Expr) -> Option<(Option<Type>, i32)> {
    let Expr::ScalarFunction(f) = e else {
        return None;
    };
    let modifier = Modifier::named(f.name())?;
    let Some(Expr::Literal(typmod, _)) = f.args.get(1) else {
        return None;
    };
    let typmod = i32::try_from(typmod_of(typmod)?).ok()?;
    Some(match modifier {
        Modifier::Varchar if typmod < 0 => (Some(Type::VARCHAR), -1),
        Modifier::Varchar => (Some(Type::VARCHAR), typmod + 4),
        _ => (None, typmod),
    })
}

/// A modifier's argument: an int8, or the int4 types::pg_int_literals makes of one the planner
/// wrote (vendor's set_expr).
fn typmod_of(value: &ScalarValue) -> Option<i64> {
    match value {
        ScalarValue::Int64(Some(n)) => Some(*n),
        ScalarValue::Int32(Some(n)) => Some(i64::from(*n)),
        _ => None,
    }
}

/// The first `n` characters of `v`.
/// The elements an Unnest takes out of varchar(n)[]s and char(n)[]s: varchar(n)s and char(n)s,
/// marked on its schema (datafusion::sql::utils::mark_unnested) and, as its physical plan makes
/// its fields anew, by their modifier in the Projection that reads them (pg_typeof, the client's
/// type). Before bpchar.rs, which compares the char(n)s by key.
pub fn pg_string_elements(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    // Bottom up, as transform_up_with_subqueries, but a node over one marked here has its
    // schema made again: else it keeps the unmarked fields it was planned with (`SELECT u FROM
    // unnest(ARRAY['a'::varchar(3)]) u`, through its alias and projections), which DataFusion's
    // merge of projections keeps too.
    fn walk(plan: LogicalPlan) -> DfResult<Transformed<LogicalPlan>> {
        let below = (plan.map_children(walk)?).transform_data(|p| p.map_subqueries(walk))?;
        let (plan, changed) = (below.data, below.transformed);
        let plan = match changed {
            true => plan.recompute_schema()?,
            false => plan,
        };
        let own = elements(plan)?;
        let transformed = own.transformed || changed;
        Ok(Transformed::new_transformed(own.data, transformed))
    }
    fn elements(plan: LogicalPlan) -> DfResult<Transformed<LogicalPlan>> {
        let mut projection = match plan {
            LogicalPlan::Unnest(mut unnest) => {
                let marked = datafusion::sql::utils::mark_unnested(&mut unnest)?;
                return Ok(Transformed::new_transformed(
                    LogicalPlan::Unnest(unnest),
                    marked,
                ));
            }
            LogicalPlan::Projection(p) if matches!(p.input.as_ref(), LogicalPlan::Unnest(_)) => p,
            plan => return Ok(Transformed::no(plan)),
        };
        let LogicalPlan::Unnest(unnest) = projection.input.as_ref() else {
            unreachable!("matched above");
        };
        // json's, jsonb's, uuid's, jsonpath's, macaddr's and macaddr8's elements are so too,
        // strata_typed's, and oid's, money's and "char"'s.
        let elements: Vec<(String, Expr)> = (unnest.list_type_columns.iter())
            .filter_map(|(_, c)| {
                let name = &c.output_column.name;
                let field = unnest.schema.field_with_unqualified_name(name).ok()?;
                let column = Expr::Column(datafusion::common::Column::from_name(name));
                let marked = match (varchar_len(field), bpchar_len(field), marked(field)) {
                    (Some(len), ..) => Modifier::Varchar.call(column, len.map_or(-1, i64::from)),
                    (_, Some(len), _) => Modifier::Bpchar.call(column, len.map_or(-1, i64::from)),
                    (.., Some("name")) => Modifier::Name.call(column, -1),
                    // An oid alias type's (`unnest('{23}'::regtype[])`), a cast to it.
                    _ if *field.data_type() == DataType::Int32
                        && field.metadata().contains_key(REG_TYPE_KEY) =>
                    {
                        let marks = field
                            .metadata()
                            .iter()
                            .filter(|(k, _)| [OID_ALIAS_KEY, REG_TYPE_KEY].contains(&k.as_str()));
                        let to = Field::new("", DataType::Int32, true)
                            .with_metadata(marks.map(|(k, v)| (k.clone(), v.clone())).collect());
                        Expr::Cast(Cast::new_from_field(Box::new(column), Arc::new(to)))
                    }
                    _ => typed(column, typed_type(field)?),
                };
                Some((name.clone(), marked))
            })
            .collect();
        if elements.is_empty() {
            return Ok(Transformed::no(LogicalPlan::Projection(projection)));
        }
        let names = NamePreserver::new_for_projection();
        let mut changed = false;
        for expr in &mut projection.expr {
            let name = names.save(expr);
            let marked = std::mem::replace(expr, lit(0)).transform_down(|e| match &e {
                Expr::ScalarFunction(f)
                    if Modifier::named(f.name()).is_some() || f.name() == TYPED =>
                {
                    Ok(Transformed::new(e, false, TreeNodeRecursion::Jump))
                }
                Expr::Column(c) => match elements.iter().find(|(name, _)| *name == c.name) {
                    Some((_, marked)) => {
                        let mut marked = marked.clone();
                        // The column as the projection reads it, qualified or not.
                        if let Expr::ScalarFunction(f) = &mut marked {
                            f.args[0] = e.clone();
                        }
                        Ok(Transformed::new(marked, true, TreeNodeRecursion::Jump))
                    }
                    None => Ok(Transformed::no(e)),
                },
                _ => Ok(Transformed::no(e)),
            })?;
            changed |= marked.transformed;
            *expr = name.restore(marked.data);
        }
        let input = Arc::clone(&projection.input);
        let plan = datafusion::logical_expr::Projection::try_new(projection.expr, input)?;
        Ok(Transformed::new_transformed(
            LogicalPlan::Projection(plan),
            changed,
        ))
    }
    Ok(walk(plan)?.data)
}

/// The type strata_typed gives a value of `field` back by, where a physical plan makes the field
/// anew from its Arrow type: json's, jsonb's, uuid's, jsonpath's, macaddr's, macaddr8's, xml's, a
/// bit string's, oid's, money's and "char"'s.
pub(crate) fn typed_type(field: &Field) -> Option<&str> {
    match marked(field) {
        Some(
            ty @ ("json" | "jsonb" | "uuid" | "jsonpath" | "macaddr" | "macaddr8" | "xml" | "inet"
            | "cidr" | "tsvector" | "tsquery"),
        ) => Some(ty),
        Some(ty)
            if bit_len(field).is_some()
                || geo(field).is_some()
                || enum_oid(field).is_some()
                || range(field).is_some() =>
        {
            Some(ty)
        }
        // A jsonb's mark is Arrow's JSON extension, not strata.pg_type: an unnested jsonb[]'s
        // elements keep it on the logical schema only.
        _ if crate::json::is_jsonb(field) => Some("jsonb"),
        _ if is_oid(field) => Some("oid"),
        _ if is_money(field) => Some("money"),
        _ if is_timetz(field) => Some("timetz"),
        _ if crate::pgcatalog::is_char(field) => Some("\"char\""),
        _ => None,
    }
}

/// A scalar subquery's value as its type's, marks and all: DataFusion's physical subquery gives
/// it its Arrow type alone, so `(SELECT m FROM t)` would be a bigint (pg_typeof, and an UPDATE's
/// SET, which would read a money's cents as dollars: table::money_value), an oid an integer.
pub fn typed_subqueries(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    // The plan's schema stays: the logical subquery's field already has the type's marks.
    let plan = plan.transform_up_with_subqueries(|plan| {
        let names = NamePreserver::new(&plan);
        plan.map_expressions(|e| {
            let name = names.save(&e);
            let typed_e = e.transform_up(|e| {
                let ty = match &e {
                    Expr::ScalarSubquery(subquery) => {
                        typed_type(subquery.subquery.schema().field(0)).map(str::to_owned)
                    }
                    _ => None,
                };
                Ok(match ty {
                    Some(ty) => Transformed::yes(typed(e, &ty)),
                    None => Transformed::no(e),
                })
            })?;
            Ok(typed_e.update_data(|e| name.restore(e)))
        })
    })?;
    Ok(plan.data)
}

const MARKED: &str = "strata_marked";

/// strata_marked(value): `value` with the marks its field has in the logical plan, a scalar
/// subquery's (marked_subqueries). On the aggregator only: an expression with a subquery is not
/// a leaf's (table::leaf_sql).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Marked {
    signature: Signature,
    marks: BTreeMap<String, String>,
}

impl ScalarUDFImpl for Marked {
    fn name(&self) -> &str {
        MARKED
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> DfResult<DataType> {
        Ok(args[0].clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let marks = self.marks.clone().into_iter().collect();
        let field = args.arg_fields[0].as_ref().clone();
        Ok(Arc::new(field.with_metadata(marks)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        Ok(args.args[0].clone())
    }
}

/// `e` with `marks`, which its own field lacks (strata_marked), where there are any.
pub(crate) fn with_marks(e: Expr, marks: &HashMap<String, String>) -> Expr {
    if marks.is_empty() {
        return e;
    }
    let udf = ScalarUDF::new_from_impl(Marked {
        signature: Signature::any(1, Volatility::Immutable),
        marks: marks.clone().into_iter().collect(),
    });
    Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(udf), vec![e]))
}

/// The marks of the field of `e`, a scalar subquery, where it has any.
fn subquery_marks(e: &Expr) -> Option<BTreeMap<String, String>> {
    let Expr::ScalarSubquery(subquery) = e else {
        return None;
    };
    let marks = subquery.subquery.schema().field(0).metadata();
    (!marks.is_empty()).then(|| marks.clone().into_iter().collect())
}

/// `plan`, the logical plan a physical one is about to be made of, with each scalar subquery's
/// value given the marks its field has there (strata_marked). typed_subqueries gives a type's
/// as the statement is planned, of the types it lists; these are whatever the final plan has:
/// a varchar(5)'s, a char(3)'s, a name's and their arrays', a type's that a cast inside the
/// subquery is of only since the analyzer's rules made it (`(SELECT i::money FROM t)`), and
/// those a cast to text keeps of its operand (`(SELECT j::text FROM t)`, vendor's
/// cast_output_field), which say nothing of a text. DataFusion's physical subquery has none, and
/// it refuses to plan an aggregate whose input's fields are not its logical plan's: DISTINCT,
/// GROUP BY and an aggregate's argument of such a subquery were internal errors. None where
/// there is nothing to mark.
pub fn marked_subqueries(plan: &LogicalPlan) -> DfResult<Option<LogicalPlan>> {
    let mut any = false;
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|e| {
            e.apply(|e| {
                any |= subquery_marks(e).is_some();
                Ok(match any {
                    true => TreeNodeRecursion::Stop,
                    false => TreeNodeRecursion::Continue,
                })
            })
        })
    })?;
    if !any {
        return Ok(None);
    }
    // The plan's schema stays, as typed_subqueries leaves it: the marks are those it has. So do
    // the expressions' names: a window's column is named by its expression, and DataFusion
    // asserts that name where a projection reads the column.
    let plan = plan.clone().transform_up_with_subqueries(|node| {
        let names = NamePreserver::new(&node);
        node.map_expressions(|e| {
            let name = names.save(&e);
            let marked = e.transform_up(|e| {
                let Some(marks) = subquery_marks(&e) else {
                    return Ok(Transformed::no(e));
                };
                let udf = ScalarUDF::new_from_impl(Marked {
                    signature: Signature::any(1, Volatility::Immutable),
                    marks,
                });
                let call = ScalarFunction::new_udf(Arc::new(udf), vec![e]);
                Ok(Transformed::yes(Expr::ScalarFunction(call)))
            })?;
            Ok(marked.update_data(|e| name.restore(e)))
        })
    })?;
    Ok(Some(plan.data))
}

/// Postgres's names: the text's first 63 bytes, cut before a character that does not fit
/// (namein's pg_mbcliplen).
pub(crate) fn names(input: &ArrayRef) -> DfResult<ArrayRef> {
    const NAMEDATALEN: usize = 64;
    let text = cast(input, &DataType::Utf8)?;
    let cut: StringArray = (text.as_string::<i32>().iter())
        .map(|v| {
            v.map(|v| {
                match v
                    .char_indices()
                    .find(|(i, c)| i + c.len_utf8() >= NAMEDATALEN)
                {
                    Some((end, _)) => &v[..end],
                    None => v,
                }
            })
        })
        .collect();
    Ok(cast(&cut, input.data_type())?)
}

/// varchar(n)'s strings cut to n characters, char(n)'s also padded with spaces to n (bpchar()).
fn sized_strings(modifier: Modifier, input: &ArrayRef, typmod: i64) -> DfResult<ArrayRef> {
    let text = cast(input, &DataType::Utf8)?;
    let length = usize::try_from(typmod).unwrap_or(0);
    let sized: StringArray = (text.as_string::<i32>().iter())
        .map(|v| {
            v.map(|v| {
                let v = first_chars(v, length);
                match modifier {
                    Modifier::Bpchar => format!("{v:<length$}"),
                    _ => v.to_owned(),
                }
            })
        })
        .collect();
    Ok(cast(&sized, input.data_type())?)
}

fn first_chars(v: &str, n: usize) -> &str {
    match v.char_indices().nth(n) {
        Some((end, _)) => &v[..end],
        None => v,
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ModifierUdf {
    modifier: Modifier,
    signature: Signature,
}

/// timestamp(p)'s rounding of `micros` (since 1970) to `digits` fractional digits: halves away
/// from Postgres's epoch, which its timestamps count from (`'1999-12-31 23:59:59.95'::timestamp(1)`
/// is `.9`).
fn round_micros(micros: i64, digits: i64) -> i64 {
    use crate::types::PG_EPOCH_MICROS;
    if matches!(micros, i64::MAX | i64::MIN) {
        return micros;
    }
    let scale = 10_i64.pow(6 - digits.clamp(0, 6) as u32);
    let half = scale / 2;
    let since = micros - PG_EPOCH_MICROS;
    let rounded = match since >= 0 {
        true => (since + half) / scale * scale,
        false => -((-since + half) / scale * scale),
    };
    rounded + PG_EPOCH_MICROS
}

/// time(p)'s rounding of `micros` to `digits` fractional digits, halves up (AdjustTimeForTypmod):
/// `'23:59:59.6'::time(0)` is 24:00:00.
fn round_time(micros: i64, digits: i64) -> i64 {
    let scale = 10_i64.pow(6 - digits.clamp(0, 6) as u32);
    (micros + scale / 2) / scale * scale
}

/// Postgres's interval typmod of `fields` and `precision` (intervaltypmodin): the fields' mask
/// over the precision, 0xffff for none.
pub fn interval_typmod(
    fields: Option<&datafusion::sql::sqlparser::ast::IntervalFields>,
    precision: Option<u64>,
) -> u64 {
    use crate::datetime::field::*;
    use datafusion::sql::sqlparser::ast::IntervalFields as F;
    let range = match fields {
        None => ALL,
        Some(F::Year) => YEAR,
        Some(F::Month) => MONTH,
        Some(F::Day) => DAY,
        Some(F::Hour) => HOUR,
        Some(F::Minute) => MINUTE,
        Some(F::Second) => SECOND,
        Some(F::YearToMonth) => YEAR | MONTH,
        Some(F::DayToHour) => DAY | HOUR,
        Some(F::DayToMinute) => DAY | HOUR | MINUTE,
        Some(F::DayToSecond) => DAY | HOUR | MINUTE | SECOND,
        Some(F::HourToMinute) => HOUR | MINUTE,
        Some(F::HourToSecond) => HOUR | MINUTE | SECOND,
        Some(F::MinuteToSecond) => MINUTE | SECOND,
    };
    ((range as u64) << 16) | precision.map_or(0xffff, |p| p.min(6))
}

/// An interval cut to its typmod's fields, its seconds rounded to the typmod's precision, halves
/// away from zero (AdjustIntervalForTypmod). ±infinity as they are.
fn adjust_interval(v: IntervalMonthDayNano, typmod: i64) -> DfResult<IntervalMonthDayNano> {
    use crate::datetime::{INTERVAL_INFINITY, INTERVAL_MINUS_INFINITY};
    if v == INTERVAL_INFINITY || v == INTERVAL_MINUS_INFINITY || typmod < 0 {
        return Ok(v);
    }
    const NANOS_PER_HOUR: i64 = 3_600_000_000_000;
    const NANOS_PER_MINUTE: i64 = 60_000_000_000;
    let (mut months, mut days, mut nanos) = (v.months, v.days, v.nanoseconds);
    match crate::pgcatalog::interval_fields(typmod) {
        Some("YEAR") => {
            months = months / 12 * 12;
            (days, nanos) = (0, 0);
        }
        Some("MONTH" | "YEAR TO MONTH") => (days, nanos) = (0, 0),
        Some("DAY") => nanos = 0,
        Some("HOUR" | "DAY TO HOUR") => nanos = nanos / NANOS_PER_HOUR * NANOS_PER_HOUR,
        Some("MINUTE" | "DAY TO MINUTE" | "HOUR TO MINUTE") => {
            nanos = nanos / NANOS_PER_MINUTE * NANOS_PER_MINUTE
        }
        _ => {}
    }
    let precision = typmod & 0xffff;
    if precision != 0xffff {
        let scale = 1_000 * 10_i64.pow(6 - precision.clamp(0, 6) as u32);
        let rounded = match nanos >= 0 {
            true => nanos.checked_add(scale / 2),
            false => nanos.checked_sub(scale / 2),
        };
        let rounded = rounded.ok_or_else(|| {
            DataFusionError::External(Box::new(Refusal::new("22008", "interval out of range")))
        })?;
        nanos = rounded - rounded % scale;
    }
    Ok(IntervalMonthDayNano::new(months, days, nanos))
}

/// What a step computes from a date or timestamp `x` that Arrow cannot compute for ±infinity
/// (types Micros, Days: i64's and i32's ends), as Postgres computes it: a cast that changes the
/// value (to a date, from a date, from a timestamp to a timestamptz), `x ± interval`,
/// `date ± integer`, date_bin and to_local_time keep the infinity. The step is `strata_ends(x, step(strata_finite(x)))`: it computes the finite values only,
/// and the infinite ones are put back. On the leaves, which compute them so, it is the step.
/// extract and date_part are not among them: extract.rs computes theirs, nor date_trunc,
/// datefns.rs's, nor to_char, tochar.rs's, nor differences of timestamps and timestamps with intervals, datemath.rs's. Postgres refuses the rest: a
/// difference of dates with an infinity and date_bin's infinite origin.
fn keep_ends(e: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    let datetime = |e: &Expr| {
        matches!(
            e.get_type(schema),
            Ok(DataType::Timestamp(..) | DataType::Date32)
        )
    };
    // The step computes on what replaces x, never on the ends: Arrow would overflow or panic.
    let replace = |step: Expr, x: &Expr, by: Expr| -> DfResult<Expr> {
        let step = step.transform_up(|e| {
            Ok(match &e == x {
                true => Transformed::new(by.clone(), true, TreeNodeRecursion::Jump),
                false => Transformed::no(e),
            })
        })?;
        Ok(step.data)
    };
    let wrap = |x: &Expr, step: Expr| -> DfResult<Transformed<Expr>> {
        let finite = replace(step, x, Ends::Finite.udf().call(vec![x.clone()]))?;
        Ok(Transformed::yes(
            Ends::Kept.udf().call(vec![x.clone(), finite]),
        ))
    };
    let refuse = |message: &str, step: Expr, xs: &[&Expr], unless: Option<&Expr>| {
        let step = xs.iter().try_fold(step, |step, x| {
            let mut args = vec![lit(message), (*x).clone()];
            args.extend(unless.cloned());
            replace(step, x, Ends::Refused.udf().call(args))
        })?;
        DfResult::Ok(Transformed::yes(step))
    };
    match &e {
        Expr::Cast(Cast { expr, field }) => {
            let from = expr.get_type(schema)?;
            let changes = match (&from, field.data_type()) {
                (DataType::Timestamp(_, None), DataType::Timestamp(_, Some(_))) => true,
                (DataType::Timestamp(a, _), DataType::Timestamp(b, _)) => a != b,
                (DataType::Timestamp(..), DataType::Date32 | DataType::Date64) => true,
                (DataType::Date32, DataType::Timestamp(..)) => true,
                _ => false,
            };
            match (changes, &from, field.data_type()) {
                // Arrow's cast overflows past timestamp's year 294276: Postgres's 22008 first.
                (true, DataType::Date32, DataType::Timestamp(..)) => {
                    let checked = Ends::InTimestamp.udf().call(vec![(**expr).clone()]);
                    wrap(
                        expr,
                        Expr::Cast(Cast::new(Box::new(checked), field.data_type().clone())),
                    )
                }
                (true, ..) => wrap(expr, e.clone()),
                (false, ..) => Ok(Transformed::no(e)),
            }
        }
        Expr::ScalarFunction(f) => {
            let x = match (f.name(), f.args.as_slice()) {
                ("to_local_time", [x]) => x,
                ("date_bin", [_, x, ..]) => x,
                _ => return Ok(Transformed::no(e)),
            };
            let step = match datetime(x) {
                true => wrap(x, e.clone())?,
                false => Transformed::no(e.clone()),
            };
            Ok(match (f.name(), f.args.as_slice()) {
                ("date_bin", [_, _, origin]) if datetime(origin) => {
                    // Postgres returns an infinite source as it is before it looks at the origin.
                    refuse("origin out of range", step.data, &[origin], Some(x))?
                }
                _ => step,
            })
        }
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Minus,
            right,
        }) if matches!(left.get_type(schema)?, DataType::Date32) && datetime(right) => refuse(
            "cannot subtract infinite dates",
            e.clone(),
            &[left, right],
            None,
        ),
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if matches!(op, Operator::Plus | Operator::Minus)
                && datetime(left) != datetime(right) =>
        {
            let x = if datetime(left) { left } else { right };
            wrap(x, e.clone())
        }
        _ => Ok(Transformed::no(e)),
    }
}

/// keep_ends' functions: `strata_finite(x)`, x with ±infinity as NULL; `strata_ends(x, y)`, y
/// but where x is ±infinity: the same infinity of y's type, a date's or a timestamp's, or NULL for
/// another type; `strata_refuse_ends(message, x [, unless])`, x, or Postgres's
/// 22008 with the message where x is ±infinity, except in rows where `unless` is NULL or
/// ±infinity: there x's infinity is never used, and a zero stands for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Ends {
    Finite,
    Kept,
    Refused,
    /// `strata_date_in_timestamp(x)`: the finite date x, or 22008 past timestamp's range.
    InTimestamp,
}

impl Ends {
    fn udf(self) -> ScalarUDF {
        ScalarUDF::new_from_impl(EndsUdf {
            ends: self,
            signature: match self {
                Self::Finite | Self::InTimestamp => Signature::any(1, Volatility::Immutable),
                Self::Kept => Signature::any(2, Volatility::Immutable),
                Self::Refused => Signature::one_of(
                    vec![
                        datafusion::logical_expr::TypeSignature::Any(2),
                        datafusion::logical_expr::TypeSignature::Any(3),
                    ],
                    Volatility::Immutable,
                ),
            },
        })
    }
}

/// Which end of its type `array`'s `row` is: Some(true) for infinity, Some(false) for -infinity.
fn end_at(array: &ArrayRef, row: usize) -> Option<bool> {
    if array.is_null(row) {
        return None;
    }
    match array.data_type() {
        DataType::Timestamp(..) => match cast(array, &DataType::Int64)
            .ok()?
            .as_primitive::<Int64Type>()
            .value(row)
        {
            i64::MAX => Some(true),
            i64::MIN => Some(false),
            _ => None,
        },
        DataType::Date32 => match array
            .as_primitive::<datafusion::arrow::datatypes::Date32Type>()
            .value(row)
        {
            i32::MAX => Some(true),
            i32::MIN => Some(false),
            _ => None,
        },
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            match array.as_primitive::<IntervalMonthDayNanoType>().value(row) {
                v if v == crate::datetime::INTERVAL_INFINITY => Some(true),
                v if v == crate::datetime::INTERVAL_MINUS_INFINITY => Some(false),
                _ => None,
            }
        }
        _ => None,
    }
}

/// The value of `ty` that stands for +infinity (`positive`) or -infinity: a date's or timestamp's
/// end, an interval's INTERVAL_INFINITY; NULL for a type without one.
pub(crate) fn end_of(ty: &DataType, positive: bool) -> DfResult<ScalarValue> {
    Ok(match ty {
        DataType::Date32 => ScalarValue::Date32(Some(match positive {
            true => i32::MAX,
            false => i32::MIN,
        })),
        DataType::Timestamp(..) => ScalarValue::Int64(Some(match positive {
            true => i64::MAX,
            false => i64::MIN,
        }))
        .cast_to(ty)?,
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            ScalarValue::IntervalMonthDayNano(Some(match positive {
                true => crate::datetime::INTERVAL_INFINITY,
                false => crate::datetime::INTERVAL_MINUS_INFINITY,
            }))
        }
        other => ScalarValue::try_from(other)?,
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct EndsUdf {
    ends: Ends,
    signature: Signature,
}

impl ScalarUDFImpl for EndsUdf {
    fn name(&self) -> &str {
        match self.ends {
            Ends::Finite => "strata_finite",
            Ends::Kept => "strata_ends",
            Ends::Refused => "strata_refuse_ends",
            Ends::InTimestamp => "strata_date_in_timestamp",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> DfResult<DataType> {
        Ok(args.last().cloned().unwrap_or(DataType::Null))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        if self.ends == Ends::InTimestamp {
            let x = args.args[0].to_array(args.number_rows)?;
            for day in x
                .as_primitive::<datafusion::arrow::datatypes::Date32Type>()
                .iter()
                .flatten()
            {
                crate::datetime::date_timestamp(day)
                    .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;
            }
            return Ok(args.args[0].clone());
        }
        if self.ends == Ends::Refused {
            let [ColumnarValue::Scalar(message), x, unless @ ..] = args.args.as_slice() else {
                return datafusion::common::internal_err!("strata_refuse_ends' arguments");
            };
            let rows = args.number_rows;
            let array = x.to_array(rows)?;
            let unless = unless.first().map(|u| u.to_array(rows)).transpose()?;
            let used = |row: usize| {
                unless
                    .as_ref()
                    .is_none_or(|u| !u.is_null(row) && end_at(u, row).is_none())
            };
            let end = |row: usize| end_at(&array, row.min(array.len() - 1)).is_some();
            if (0..rows).any(|row| end(row) && used(row)) {
                return Err(datafusion::error::DataFusionError::External(Box::new(
                    crate::server::Refusal::new(
                        "22008",
                        message.try_as_str().flatten().unwrap_or_default(),
                    ),
                )));
            }
            let zero = ScalarValue::new_zero(array.data_type())?;
            return Ok(match x {
                ColumnarValue::Scalar(_) if end(0) => ColumnarValue::Scalar(zero),
                ColumnarValue::Array(_) if (0..rows).any(end) => {
                    let values = (0..rows)
                        .map(|row| match end(row) {
                            true => Ok(zero.clone()),
                            false => ScalarValue::try_from_array(&array, row),
                        })
                        .collect::<DfResult<Vec<_>>>()?;
                    ColumnarValue::Array(ScalarValue::iter_to_array(values)?)
                }
                _ => x.clone(),
            });
        }
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let x = args.args[0].to_array(rows)?;
        let ends: Vec<Option<bool>> = (0..x.len()).map(|row| end_at(&x, row)).collect();
        let output: ArrayRef = if ends.iter().all(Option::is_none) {
            args.args
                .last()
                .expect("one argument at least")
                .to_array(rows)?
        } else {
            match self.ends {
                // Not a null mask over the old values: Arrow computes under the nulls too, and
                // i32::MAX days in microseconds overflows.
                Ends::Finite => {
                    let null = ScalarValue::try_from(x.data_type())?;
                    let values = (0..x.len())
                        .map(|row| match ends[row] {
                            Some(_) => Ok(null.clone()),
                            None => ScalarValue::try_from_array(&x, row),
                        })
                        .collect::<DfResult<Vec<_>>>()?;
                    ScalarValue::iter_to_array(values)?
                }
                Ends::Refused | Ends::InTimestamp => {
                    unreachable!("{} returns above", self.name())
                }
                Ends::Kept => {
                    let y = args.args[1].to_array(rows)?;
                    let values = (0..y.len())
                        .map(|row| match ends[row] {
                            Some(positive) => end_of(y.data_type(), positive),
                            None => ScalarValue::try_from_array(&y, row),
                        })
                        .collect::<DfResult<Vec<_>>>()?;
                    ScalarValue::iter_to_array(values)?
                }
            }
        };
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

const TEXT_IN: &str = "strata_text_in";

/// `strata_text_in(text, NULL::type[, typmod])`: a cast of text to a date, timestamp,
/// timestamptz, time, interval, integer, float or boolean, the second argument's type, as
/// Postgres's input functions read it, in the session's DateStyle and zone
/// (types::values_from_text), an interval in the fields of its typmod. On the leaves it is the
/// cast itself.
fn text_in() -> ScalarUDF {
    ScalarUDF::new_from_impl(TextIn {
        signature: Signature::one_of(
            vec![
                datafusion::logical_expr::TypeSignature::Any(2),
                datafusion::logical_expr::TypeSignature::Any(3),
            ],
            Volatility::Immutable,
        ),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TextIn {
    signature: Signature,
}

impl ScalarUDFImpl for TextIn {
    fn name(&self) -> &str {
        TEXT_IN
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> DfResult<DataType> {
        Ok(args[1].clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let to = args.args[1].data_type();
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = args.args[0].to_array(if scalar { 1 } else { args.number_rows })?;
        // As a cast fails on text it does not read, where Arrow's default would give NULL.
        let options = datafusion::arrow::compute::CastOptions {
            safe: false,
            ..Default::default()
        };
        let cx = crate::datetime::Context::of(&args.config_options);
        if let Some(ColumnarValue::Scalar(ScalarValue::Int64(Some(typmod)))) = args.args.get(2) {
            let range = (typmod >> 16) & crate::datetime::field::ALL;
            let text = cast(&input, &DataType::Utf8)?;
            let intervals: datafusion::arrow::array::IntervalMonthDayNanoArray =
                (text.as_string::<i32>().iter())
                    .map(|v| {
                        v.map(|v| crate::datetime::interval_in(v, cx.sql_standard, range))
                            .transpose()
                            .map_err(|e| DataFusionError::External(Box::new(e)))
                    })
                    .collect::<DfResult<_>>()?;
            let output: ArrayRef = Arc::new(intervals);
            return Ok(match scalar {
                true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
                false => ColumnarValue::Array(output),
            });
        }
        // The refusal itself, as DataFusion's wrapper of strata's errors, not Arrow's.
        let output =
            crate::types::values_from_text(&input, &to, &options, &cx).map_err(|e| match e {
                datafusion::arrow::error::ArrowError::ExternalError(e) => {
                    DataFusionError::External(e)
                }
                e => e.into(),
            })?;
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

/// Postgres's isfinite(date | timestamp | timestamptz | interval): whether the value is not
/// ±infinity, i64's or i32's ends (types Micros, Days) or an interval's (datetime.rs
/// INTERVAL_INFINITY). The leaves have the function by the same name.
#[derive(Debug, PartialEq, Eq, Hash)]
struct IsFinite {
    signature: Signature,
}

impl ScalarUDFImpl for IsFinite {
    fn name(&self) -> &str {
        "isfinite"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> DfResult<DataType> {
        match &args[0] {
            DataType::Timestamp(..)
            | DataType::Date32
            | DataType::Interval(_)
            | DataType::Duration(_)
            | DataType::Null => Ok(DataType::Boolean),
            other => Err(DataFusionError::Plan(format!(
                "function isfinite({other}) does not exist"
            ))),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = args.args[0].to_array(if scalar { 1 } else { args.number_rows })?;
        let finite: datafusion::arrow::array::BooleanArray = (0..input.len())
            .map(|row| input.is_valid(row).then(|| end_at(&input, row).is_none()))
            .collect();
        let output: ArrayRef = Arc::new(finite);
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

impl ScalarUDFImpl for ModifierUdf {
    fn name(&self) -> &str {
        self.modifier.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> DfResult<DataType> {
        Ok(args[0].clone())
    }

    /// varchar's and bpchar's marked as theirs, of the length (none for -1), and a list of text
    /// as their array: the type a cast or a common type gives it, which `::varchar(n)` and
    /// `coalesce(v, t)` keep through constant folding and plan rewrites as a cast's field would
    /// not.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let field = &args.arg_fields[0];
        // Of any dimensions (multidim.rs).
        let flat = crate::multidim::flat_type(field.data_type());
        let list = matches!(flat, DataType::List(item) if *item.data_type() == DataType::Utf8);
        match (self.modifier, args.scalar_arguments.get(1)) {
            (Modifier::Varchar | Modifier::Bpchar, Some(Some(typmod)))
                if (*field.data_type() == DataType::Utf8 || list)
                    && typmod_of(typmod).is_some() =>
            {
                let len = typmod_of(typmod).and_then(|n| u32::try_from(n).ok());
                let mut plain = field.as_ref().clone();
                plain.metadata_mut().remove(PG_TYPE);
                let ty = match self.modifier {
                    Modifier::Varchar => PgType::Varchar { len },
                    _ => PgType::Bpchar { len },
                };
                let ty = match list {
                    true => PgType::Array(Element::of(ty).expect("a string element"), 1),
                    false => ty,
                };
                Ok(Arc::new(mark(plain, ty)))
            }
            (Modifier::Bit | Modifier::Varbit, Some(Some(typmod)))
                if (*field.data_type() == DataType::Utf8 || list) =>
            {
                let len = typmod_of(typmod).and_then(|n| u32::try_from(n).ok());
                let mut plain = field.as_ref().clone();
                plain.metadata_mut().remove(PG_TYPE);
                let ty = match self.modifier {
                    Modifier::Bit => PgType::Bit { len },
                    _ => PgType::Varbit { len },
                };
                let ty = match list {
                    true => PgType::Array(Element::of(ty).expect("a bit element"), 1),
                    false => ty,
                };
                Ok(Arc::new(mark(plain, ty)))
            }
            (Modifier::Name, _) if *field.data_type() == DataType::Utf8 || list => {
                let mut plain = field.as_ref().clone();
                plain.metadata_mut().remove(PG_TYPE);
                Ok(Arc::new(mark(
                    plain,
                    match list {
                        true => PgType::Array(Element::Name, 1),
                        false => PgType::Name,
                    },
                )))
            }
            (Modifier::Text, _) => {
                let mut plain = field.as_ref().clone();
                plain.metadata_mut().remove(PG_TYPE);
                Ok(Arc::new(plain))
            }
            _ => Ok(Arc::clone(field)),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let typmod = match &args.args[1] {
            ColumnarValue::Scalar(n) if let Some(n) = typmod_of(n) => n,
            _ => {
                return Err(DataFusionError::Internal(format!(
                    "{} takes a constant modifier",
                    self.modifier.name()
                )));
            }
        };
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = args.args[0].to_array(args.number_rows)?;
        let output: ArrayRef = match self.modifier {
            // varchar and bpchar without a length: the type only.
            Modifier::Varchar | Modifier::Bpchar if typmod < 0 => input,
            Modifier::Text => input,
            // An array's elements each, as array_in applies its element's modifier.
            Modifier::Varchar | Modifier::Bpchar if let DataType::List(_) = input.data_type() => {
                crate::multidim::map_elements(&input, &|values| {
                    sized_strings(self.modifier, values, typmod)
                })?
            }
            Modifier::Varchar | Modifier::Bpchar => sized_strings(self.modifier, &input, typmod)?,
            Modifier::Name if let DataType::List(_) = input.data_type() => {
                crate::multidim::map_elements(&input, &names)?
            }
            Modifier::Name => names(&input)?,
            Modifier::Bit | Modifier::Varbit => {
                let len = usize::try_from(typmod).unwrap_or(0);
                let varying = self.modifier == Modifier::Varbit;
                let sized = |values: &ArrayRef| {
                    map_text(values, |t| Ok(Some(crate::bits::sized(t, len, varying))))
                        .map_err(refusal)
                };
                match input.data_type() {
                    DataType::List(_) => crate::multidim::map_elements(&input, &sized)?,
                    _ => sized(&input)?,
                }
            }
            // An array's elements each, as array_in and array coercion apply the element's.
            _ if let DataType::List(_) = input.data_type() => {
                crate::multidim::map_elements(&input, &|values| {
                    datetime_modified(self.modifier, values, typmod)
                })?
            }
            _ => datetime_modified(self.modifier, &input, typmod)?,
        };
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

/// Dates and times of `input` rounded, or intervals cut to the fields, by `modifier` of `typmod`.
fn datetime_modified(modifier: Modifier, input: &ArrayRef, typmod: i64) -> DfResult<ArrayRef> {
    Ok(match modifier {
        Modifier::Timestamp | Modifier::TimestampTz => {
            let micros = cast(input, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
            let rounded: datafusion::arrow::array::PrimitiveArray<TimestampMicrosecondType> =
                (micros.as_primitive::<TimestampMicrosecondType>())
                    .unary(|v| round_micros(v, typmod));
            cast(&rounded, input.data_type())?
        }
        Modifier::Time => {
            let micros = cast(input, &DataType::Time64(TimeUnit::Microsecond))?;
            let rounded: datafusion::arrow::array::PrimitiveArray<Time64MicrosecondType> =
                (micros.as_primitive::<Time64MicrosecondType>()).unary(|v| round_time(v, typmod));
            cast(&rounded, input.data_type())?
        }
        Modifier::Timetz => {
            let precision = u32::try_from(typmod).unwrap_or(6);
            let rounded: datafusion::arrow::array::Int64Array =
                (input.as_primitive::<Int64Type>()).unary(|v| crate::timetz::rounded(v, precision));
            Arc::new(rounded)
        }
        Modifier::Interval => {
            let adjusted: datafusion::arrow::array::IntervalMonthDayNanoArray =
                (input.as_primitive::<IntervalMonthDayNanoType>().iter())
                    .map(|v| v.map(|v| adjust_interval(v, typmod)).transpose())
                    .collect::<DfResult<_>>()?;
            Arc::new(adjusted)
        }
        modifier => {
            return Err(DataFusionError::Internal(format!(
                "{} is no date or time modifier",
                modifier.name()
            )));
        }
    })
}

/// Postgres's order of arrays, which puts a NULL element after every value, either way: Arrow's
/// sort puts an array's NULL elements where its NULLS clause puts NULL arrays. They agree for
/// `ASC NULLS LAST` and `DESC NULLS FIRST`, the defaults; for the others a first key places the
/// NULL arrays.
fn array_order(exprs: Vec<SortExpr>, schema: &DFSchema) -> DfResult<Vec<SortExpr>> {
    let mut ordered = Vec::with_capacity(exprs.len());
    for s in multidim_order(exprs, schema)? {
        if s.nulls_first == s.asc && s.expr.get_type(schema)?.is_nested() {
            ordered.push(SortExpr::new(
                s.expr.clone().is_null(),
                !s.nulls_first,
                false,
            ));
            ordered.push(SortExpr::new(s.expr, s.asc, !s.asc));
        } else {
            ordered.push(s);
        }
    }
    Ok(ordered)
}

/// Keys of arrays of more dimensions than one as Postgres orders them (multidim::compare): the
/// elements in row-major order, then the dimensions' lengths. Arrow orders nested lists sub-array
/// by sub-array, and DataFusion cannot compare scalars of them of other shapes at all (an
/// aggregate's ORDER BY panics merging its partitions).
fn multidim_order(exprs: Vec<SortExpr>, schema: &DFSchema) -> DfResult<Vec<SortExpr>> {
    let mut ordered = Vec::with_capacity(exprs.len());
    for s in exprs {
        match multidim_keys(&s.expr, schema)? {
            Some(keys) => ordered.extend(keys.map(|k| SortExpr::new(k, s.asc, s.nulls_first))),
            None => ordered.push(s),
        }
    }
    Ok(ordered)
}

/// `e`'s keys of multidim_order, None for an array of one dimension or none.
fn multidim_keys(e: &Expr, schema: &DFSchema) -> DfResult<Option<[Expr; 2]>> {
    if crate::multidim::ndims(&e.get_type(schema)?) < 2 {
        return Ok(None);
    }
    let flat = Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(crate::multidim::flatten_udf()),
        vec![e.clone()],
    ));
    Ok(Some([flat, array_dims(e.clone())]))
}

/// An aggregate's or a window's ORDER BY by an array of more dimensions than one by
/// multidim_order's keys; max and min of one the first value in that order, as Postgres's
/// array_larger and array_smaller pick it, where DataFusion's cannot compare them.
fn multidim_calls(e: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    let multidim = |s: &SortExpr| multidim_keys(&s.expr, schema).is_ok_and(|k| k.is_some());
    match e {
        Expr::AggregateFunction(f)
            if matches!(f.func.name(), "max" | "min")
                && !f.params.distinct
                && f.params.args.len() == 1 =>
        {
            let arg = f.params.args[0].clone();
            let Some(keys) = multidim_keys(&arg, schema)? else {
                return Ok(Transformed::no(Expr::AggregateFunction(f)));
            };
            let asc = f.func.name() == "min";
            let filter = match f.params.filter {
                Some(filter) => filter.and(arg.clone().is_not_null()),
                None => arg.clone().is_not_null(),
            };
            Ok(Transformed::yes(Expr::AggregateFunction(
                AggregateFunction::new_udf(
                    first_value_udaf(),
                    vec![arg],
                    false,
                    Some(Box::new(filter)),
                    // Where NULLs go is moot: the filter drops NULL arrays, a NULL key is only an
                    // empty array's dims, after its flat key has put it first, and first_value
                    // puts NULL elements after every value either way (a mutant proved it).
                    keys.map(|k| SortExpr::new(k, asc, !asc)).to_vec(),
                    None,
                ),
            )))
        }
        Expr::AggregateFunction(mut f) if f.params.order_by.iter().any(multidim) => {
            f.params.order_by = multidim_order(std::mem::take(&mut f.params.order_by), schema)?;
            Ok(Transformed::yes(Expr::AggregateFunction(f)))
        }
        Expr::WindowFunction(mut f) if f.params.order_by.iter().any(multidim) => {
            f.params.order_by = multidim_order(std::mem::take(&mut f.params.order_by), schema)?;
            Ok(Transformed::yes(Expr::WindowFunction(f)))
        }
        e => Ok(Transformed::no(e)),
    }
}

/// Postgres's comparison of two arrays, as -1, 0 or 1: element by element, a NULL element after
/// every value, an array before a longer one it begins, then by dimensions (multidim::compare).
/// DataFusion's puts NULL elements first.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ArrayCmp {
    signature: Signature,
}

impl ArrayCmp {
    fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ArrayCmp {
    fn name(&self) -> &str {
        "strata_array_cmp"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Int32)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let one_dimension = |left: &ArrayRef, right: &ArrayRef| -> DfResult<Int32Array> {
            let right = cast(right, left.data_type())?;
            let options = SortOptions {
                descending: false,
                nulls_first: false,
            };
            let converter = RowConverter::new(vec![SortField::new_with_options(
                left.data_type().clone(),
                options,
            )])?;
            let l = converter.convert_columns(std::slice::from_ref(left))?;
            let r = converter.convert_columns(std::slice::from_ref(&right))?;
            Ok((0..left.len())
                .map(|i| {
                    (left.is_valid(i) && right.is_valid(i)).then(|| l.row(i).cmp(&r.row(i)) as i32)
                })
                .collect())
        };
        // Multidimensional arrays element by element in row-major order, as Postgres's, where
        // nested lists would compare sub-array by sub-array.
        let nested = arrays
            .iter()
            .any(|a| crate::multidim::ndims(a.data_type()) > 1);
        let order = match nested {
            true => crate::multidim::compare(&arrays[0], &arrays[1], &one_dimension)?,
            false => one_dimension(&arrays[0], &arrays[1])?,
        };
        Ok(if scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&order, 0)?)
        } else {
            ColumnarValue::Array(Arc::new(order))
        })
    }
}

/// json and jsonpath have no equality and no order in Postgres, nor have their arrays: grouping,
/// DISTINCT, PARTITION BY, DISTINCT ON and an aggregate's DISTINCT fail (42883), as sorting by
/// them does, where DataFusion would use the text; comparing them, resolution::pg_operands
/// refuses, and a set operation of them but UNION ALL, resolution's strata_common_type as the
/// operation is planned. Top down, as Postgres's parse analysis meets them: ORDER BY before GROUP
/// BY. Not a LATERAL's or a subquery's domain (lateral::is_domain), which is grouped by its text.
fn no_json_equality(plan: &LogicalPlan) -> DfResult<()> {
    plan.apply_with_subqueries(|plan| {
        no_json_equality_at(plan)?;
        Ok(TreeNodeRecursion::Continue)
    })
    .map(|_| ())
}

/// The type Postgres names when `field` has no equality: json, jsonpath and xml, and their arrays
/// of any dimensions, which it names `json[]`.
fn no_equality(field: &Field) -> Option<String> {
    if is_json(field) || is_jsonpath(field) || is_xml(field) || geo(field).is_some() {
        return marked(field).map(str::to_owned);
    }
    match typed_list(field)? {
        e @ (Element::Json | Element::Jsonpath | Element::Xml | Element::Geo(_)) => {
            Some(format!("{}[]", e.ty().name()))
        }
        _ => None,
    }
}

/// no_equality of `e` over `inputs`, whose merged schema is `schema`. A cast's type is its
/// target's, which its own field does not say before `rewrite` (vendor's cast_output_field keeps
/// the operand's marks), and so neither does a column defined by one: `e` is followed to what
/// defines it.
fn unequal(e: &Expr, inputs: &[&LogicalPlan], schema: &DFSchema) -> Option<String> {
    match e {
        Expr::Alias(a) => unequal(&a.expr, inputs, schema),
        Expr::Cast(Cast { field, .. }) => no_equality(field),
        Expr::Column(c)
            if let Some((input, i)) = (inputs.iter())
                .find_map(|input| Some((input, input.schema().maybe_index_of_column(c)?))) =>
        {
            unequal_column(input, i)
        }
        e => no_equality(e.unnamed_field(schema).ok()?.as_ref()),
    }
}

/// `unequal` of `plan`'s i-th column, through the nodes that hand their inputs' columns on: an
/// alias under its own names, a WHERE, an ORDER BY, a LIMIT and a join under the inputs'; and
/// through the aggregates subquery.rs carries a correlated scalar subquery's value up by.
fn unequal_column(plan: &LogicalPlan, i: usize) -> Option<String> {
    match plan {
        LogicalPlan::Projection(p) => unequal(&p.expr[i], &[p.input.as_ref()], p.input.schema()),
        LogicalPlan::SubqueryAlias(alias) => unequal_column(&alias.input, i),
        LogicalPlan::Aggregate(a)
            if let Some(carried) = (plan.schema().fields().len())
                .checked_sub(a.aggr_expr.len())
                .and_then(|keys| a.aggr_expr.get(i.checked_sub(keys)?))
                .and_then(crate::subquery::carried) =>
        {
            unequal(carried, &[a.input.as_ref()], a.input.schema())
        }
        LogicalPlan::Filter(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Join(_) => {
            let column = datafusion::common::Column::from(plan.schema().qualified_field(i));
            unequal(&Expr::Column(column), &plan.inputs(), plan.schema())
        }
        _ => no_equality(plan.schema().field(i)),
    }
}

fn no_json_equality_at(plan: &LogicalPlan) -> DfResult<()> {
    use datafusion::logical_expr::Distinct;
    use datafusion::logical_expr::expr::{AggregateFunction, WindowFunction};
    let inputs = plan.inputs();
    let schema = merge_schema(&inputs);
    let json = |e: &Expr| unequal(e, &inputs, &schema);
    let domain = crate::lateral::is_domain;
    // Postgres points at the item: a column where the planner placed it, its qualifier first (or
    // a GROUP BY's or ORDER BY's position), or its name after its clause's keywords.
    let at = |refused: Refusal, e: &Expr, clause: &str| match e {
        Expr::Column(c) => match c.spans().first() {
            Some(span) => refused.at(
                (span.start.line, span.start.column),
                crate::server::Point::At,
            ),
            None => refused.at(
                (1, 1),
                crate::server::Point::Past(clause.into(), crate::names::display(&c.name).into()),
            ),
        },
        // A subquery's key of its outer query's column, which lateral.rs binds to its domain's
        // under a name of its own, keeping where the reference is written.
        Expr::Alias(a) => match a.expr.as_ref() {
            Expr::Column(c) if let Some(span) = c.spans().first() => refused.at(
                (span.start.line, span.start.column),
                crate::server::Point::At,
            ),
            _ => refused,
        },
        _ => refused,
    };
    let equality = |e: &Expr, ty: String, clause: &str| {
        let refused = Refusal::new(
            "42883",
            format!("could not identify an equality operator for type {ty}"),
        );
        Err(refusal(at(refused, e, clause)))
    };
    let ordering = |sort: &[SortExpr]| {
        let Some((s, ty)) = sort.iter().find_map(|s| Some((s, json(&s.expr)?))) else {
            return Ok(());
        };
        let refused = Refusal::new(
            "42883",
            format!("could not identify an ordering operator for type {ty}"),
        )
        .hint("Use an explicit ordering operator or modify the query.");
        Err(refusal(at(refused, &s.expr, "order by")))
    };
    // A DISTINCT's i-th item as its SELECT wrote it.
    let item = |plan: &LogicalPlan, i: usize| match plan {
        LogicalPlan::Projection(p) => p.expr[i].clone().unalias(),
        _ => Expr::Column(datafusion::common::Column::from(
            plan.schema().qualified_field(i),
        )),
    };
    match plan {
        LogicalPlan::Sort(sort) => ordering(&sort.expr)?,
        LogicalPlan::Aggregate(aggregate) => {
            if let Some((e, ty)) = (aggregate.group_expr.iter())
                .filter(|e| !domain(e))
                .find_map(|e| Some((e, json(e)?)))
            {
                return equality(e, ty, "group by");
            }
        }
        LogicalPlan::Distinct(Distinct::All(input)) => {
            let fields = plan.schema().fields().iter().enumerate();
            if let Some((i, ty)) = fields
                .filter(|(_, f)| !domain(&Expr::Column(f.name().as_str().into())))
                .find_map(|(i, _)| Some((i, unequal_column(input, i)?)))
            {
                return equality(&item(input, i), ty, "distinct");
            }
        }
        LogicalPlan::Distinct(Distinct::On(on)) => {
            if let Some((e, ty)) = on.on_expr.iter().find_map(|e| Some((e, json(e)?))) {
                return equality(e, ty, "distinct on");
            }
        }
        _ => {}
    }
    // An aggregate's DISTINCT and ORDER BY, GREATEST and LEAST, a window's PARTITION BY and
    // ORDER BY.
    for e in plan.expressions() {
        let mut refused = Ok(());
        e.apply(|e| {
            refused = match e {
                Expr::AggregateFunction(AggregateFunction { params, .. }) => {
                    match (params.args.iter())
                        .filter(|_| params.distinct)
                        .find_map(|a| Some((a, json(a)?)))
                    {
                        Some((a, ty)) => equality(a, ty, "distinct"),
                        None => ordering(&params.order_by),
                    }
                }
                // Postgres finds no comparison function as it prepares the call, rows or none.
                Expr::ScalarFunction(f) if matches!(f.name(), "greatest" | "least") => {
                    match f.args.iter().find_map(json) {
                        Some(ty) => Err(refusal(Refusal::new(
                            "42883",
                            format!("could not identify a comparison function for type {ty}"),
                        ))),
                        None => Ok(()),
                    }
                }
                Expr::WindowFunction(w) => {
                    let WindowFunction { params, .. } = w.as_ref();
                    match (params.partition_by.iter()).find_map(|p| Some((p, json(p)?))) {
                        Some((p, ty)) => equality(p, ty, "partition by"),
                        None => ordering(&params.order_by),
                    }
                }
                _ => Ok(()),
            };
            Ok(match refused {
                Ok(()) => TreeNodeRecursion::Continue,
                Err(_) => TreeNodeRecursion::Stop,
            })
        })?;
        refused?;
    }
    Ok(())
}

/// The element of `e`, a json[], jsonpath[] or xml[]: an array Postgres compares with its
/// elements' operators, which json, jsonpath and xml lack.
fn no_element_operator(e: &Expr, schema: &DFSchema) -> Option<Element> {
    let field = e.unnamed_field(schema).ok()?;
    typed_list(&field).filter(|e| {
        matches!(
            e,
            Element::Json | Element::Jsonpath | Element::Xml | Element::Geo(_)
        )
    })
}

/// When Postgres looks up the elements' operator of a json[] or jsonpath[], to fail (42883) where
/// it finds none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Lookup {
    /// array_eq's (`=`, `<>`, IS DISTINCT, IN, NULLIF): arrays of one shape only, `{1}` and
    /// `{1,2}` unequal without it.
    Shape,
    /// array_contain_compare's (`@>`, `<@`, `&&`): any two arrays.
    Both,
    /// array_cmp's (`<`, `<=`, `>`, `>=`): any two arrays, its comparison function.
    Order,
    /// array_position(s)': a non-empty one-dimensional array and an element or NULLs among its
    /// elements, a NULL start refused first (22004); a multidimensional one is refused for its
    /// dimensions first (multidim::ArrayFn).
    Search,
    /// array_remove's: a non-empty one-dimensional array, as Search.
    Remove,
    /// array_replace's: a non-empty array.
    Replace,
}

const ELEMENT_CHECK: &str = "strata_json_array_check";

/// `strata_json_array_check(x, y, …)`: x, where Postgres would find the operator of x's elements
/// against each y (Lookup), refused, as it refuses at that moment and not before: what it answers
/// without the operator strata answers too, by DataFusion's comparison of the texts.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ElementCheck {
    lookup: Lookup,
    element: String,
    signature: Signature,
}

impl ElementCheck {
    fn call(lookup: Lookup, element: Element, args: Vec<Expr>) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::new(ScalarUDF::new_from_impl(ElementCheck {
                lookup,
                element: element.ty().name(),
                signature: Signature::variadic_any(Volatility::Immutable),
            })),
            args,
        ))
    }
}

/// An array's dimensions as Postgres's: none for an empty one.
fn shape(values: ArrayRef) -> Vec<usize> {
    let mut dims = Vec::new();
    let mut values = values;
    while !values.is_empty() {
        dims.push(values.len());
        match values.as_list_opt::<i32>() {
            Some(inner) if inner.is_valid(0) => values = inner.value(0),
            _ => break,
        }
    }
    dims
}

impl ScalarUDFImpl for ElementCheck {
    fn name(&self) -> &str {
        ELEMENT_CHECK
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(arg_types[0].clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(Arc::clone(&args.arg_fields[0]))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let Some(x) = arrays[0].as_list_opt::<i32>() else {
            return plan_err!("{ELEMENT_CHECK} of {}", arrays[0].data_type());
        };
        let others = &arrays[1..];
        for row in (0..x.len()).filter(|&row| x.is_valid(row)) {
            let flat = !matches!(x.value(row).data_type(), DataType::List(_));
            let found = match self.lookup {
                Lookup::Shape => others.iter().any(|y| {
                    y.is_valid(row)
                        && y.as_list_opt::<i32>()
                            .is_some_and(|y| shape(y.value(row)) == shape(x.value(row)))
                }),
                Lookup::Both | Lookup::Order => others.iter().any(|y| y.is_valid(row)),
                Lookup::Search => {
                    let x = x.value(row);
                    flat && !x.is_empty() && (others[0].is_valid(row) || x.null_count() > 0)
                }
                Lookup::Remove => flat && !x.value(row).is_empty(),
                Lookup::Replace => !x.value(row).is_empty(),
            };
            if found
                && self.lookup == Lookup::Search
                && others.get(1).is_some_and(|s| s.is_null(row))
            {
                return Err(refusal(Refusal::new(
                    "22004",
                    "initial position must not be null",
                )));
            }
            if found {
                let what = match self.lookup {
                    Lookup::Order => "a comparison function",
                    _ => "an equality operator",
                };
                return Err(refusal(Refusal::new(
                    "42883",
                    format!("could not identify {what} for type {}", self.element),
                )));
            }
        }
        Ok(args.args[0].clone())
    }
}

/// `strata_json_array_max(x)` and `_min`: max and min of json[]s or jsonpath[]s, which Postgres
/// compares (array_larger) from the second value on, refusing it then: one value is its own max.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ElementExtreme {
    name: &'static str,
    element: String,
    signature: Signature,
}

impl ElementExtreme {
    /// The one of `max` or `min`.
    fn udaf(name: &str, element: Element) -> Arc<AggregateUDF> {
        Arc::new(AggregateUDF::new_from_impl(ElementExtreme {
            name: match name {
                "max" => "strata_json_array_max",
                _ => "strata_json_array_min",
            },
            element: element.ty().name(),
            signature: Signature::any(1, Volatility::Immutable),
        }))
    }
}

impl AggregateUDFImpl for ElementExtreme {
    fn name(&self) -> &str {
        self.name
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
            values: std::collections::VecDeque::new(),
            ty: args.return_field.data_type().clone(),
            element: self.element.clone(),
        }))
    }
}

/// The values of the frame or group, refused when two meet: a window's sliding frame adds its
/// next row before it drops its first (retract_batch), so the refusal waits for the result.
#[derive(Debug)]
struct Extreme {
    values: std::collections::VecDeque<ScalarValue>,
    ty: DataType,
    element: String,
}

impl Extreme {
    fn add(&mut self, values: &ArrayRef) -> DfResult<()> {
        for row in (0..values.len()).filter(|&row| values.is_valid(row)) {
            self.values
                .push_back(ScalarValue::try_from_array(values, row)?);
        }
        Ok(())
    }

    fn value(&self) -> DfResult<ScalarValue> {
        match self.values.len() {
            0 => ScalarValue::try_from(&self.ty),
            1 => Ok(self.values[0].clone()),
            _ => Err(refusal(Refusal::new(
                "42883",
                format!(
                    "could not identify a comparison function for type {}",
                    self.element
                ),
            ))),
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
        self.values.iter().map(ScalarValue::size).sum::<usize>() + size_of::<Self>()
    }
}

/// concat's and concat_ws's booleans as boolout writes them, `t` and `f`, which those functions
/// write each argument with; the cast to text DataFusion's coercion gives them writes `true`, as
/// Postgres's cast does. Before type coercion, so that a boolean cast to text by the query itself
/// (`concat_ws('|', b::text)`) stays `true`: after it, the two casts look alike.
#[derive(Debug)]
pub struct BooleanOutputs;

impl AnalyzerRule for BooleanOutputs {
    fn name(&self) -> &str {
        "strata_boolean_outputs"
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
                let rewritten = expr.transform_up(|e| boolean_outputs(e, &schema))?;
                Ok(rewritten.update_data(|e| name.restore(e)))
            })
        })?;
        Ok(plan.data)
    }
}

fn boolean_outputs(e: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    let Expr::ScalarFunction(mut f) = e else {
        return Ok(Transformed::no(e));
    };
    if !matches!(f.name(), "concat" | "concat_ws") {
        return Ok(Transformed::no(Expr::ScalarFunction(f)));
    }
    let mut changed = false;
    for arg in &mut f.args {
        // A parameter not typed yet is none.
        if !matches!(arg.get_type(schema), Ok(DataType::Boolean)) {
            continue;
        }
        let boolean = arg.clone();
        *arg = datafusion::logical_expr::when(boolean.clone(), lit("t"))
            .when(datafusion::logical_expr::not(boolean), lit("f"))
            .end()?;
        changed = true;
    }
    Ok(Transformed::new_transformed(
        Expr::ScalarFunction(f),
        changed,
    ))
}

/// The comparisons of json[]s and jsonpath[]s checked (ElementCheck, ElementExtreme).
fn element_lookups(e: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    use datafusion::logical_expr::expr::AggregateFunction;
    let element = |e: &Expr| no_element_operator(e, schema);
    Ok(match e {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if comparison(op) => {
            let Some(element) = element(&left).or_else(|| element(&right)) else {
                return Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr {
                    left,
                    op,
                    right,
                })));
            };
            let lookup = match op {
                Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => Lookup::Order,
                _ => Lookup::Shape,
            };
            let left = ElementCheck::call(lookup, element, vec![*left, (*right).clone()]);
            Transformed::yes(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(left),
                op,
                right,
            }))
        }
        Expr::InList(InList {
            expr,
            list,
            negated,
        }) if let Some(element) = element(&expr) => {
            let args = std::iter::once((*expr).clone())
                .chain(list.iter().cloned())
                .collect();
            Transformed::yes(Expr::InList(InList {
                expr: Box::new(ElementCheck::call(Lookup::Shape, element, args)),
                list,
                negated,
            }))
        }
        Expr::ScalarFunction(mut f)
            if let Some(lookup) = match f.name() {
                "nullif" => Some(Lookup::Shape),
                "array_has_all" | "array_has_any" => Some(Lookup::Both),
                "array_position" | "array_positions" => Some(Lookup::Search),
                "array_remove" => Some(Lookup::Remove),
                "array_replace" => Some(Lookup::Replace),
                _ => None,
            } && let Some(element) = f.args.first().and_then(element) =>
        {
            f.args[0] = ElementCheck::call(lookup, element, f.args.clone());
            Transformed::yes(Expr::ScalarFunction(f))
        }
        // Postgres has no max or min of a record (resolution's explained names its type).
        Expr::AggregateFunction(AggregateFunction { func, params })
            if matches!(func.name(), "max" | "min")
                && params.args.first().is_some_and(|a| {
                    a.get_type(schema)
                        .is_ok_and(|t| matches!(t, DataType::Struct(_)))
                }) =>
        {
            return Err(DataFusionError::Plan(format!(
                "function {}(record) does not exist",
                func.name()
            )));
        }
        Expr::AggregateFunction(AggregateFunction { func, params })
            if matches!(func.name(), "max" | "min")
                && let Some(element) = params.args.first().and_then(element) =>
        {
            Transformed::yes(Expr::AggregateFunction(AggregateFunction {
                func: ElementExtreme::udaf(func.name(), element),
                params,
            }))
        }
        Expr::WindowFunction(mut w)
            if matches!(
                &w.fun,
                datafusion::logical_expr::WindowFunctionDefinition::AggregateUDF(f)
                    if matches!(f.name(), "max" | "min")
            ) && let Some(element) = w.params.args.first().and_then(element) =>
        {
            w.fun = datafusion::logical_expr::WindowFunctionDefinition::AggregateUDF(
                ElementExtreme::udaf(w.fun.name(), element),
            );
            Transformed::yes(Expr::WindowFunction(w))
        }
        e => Transformed::no(e),
    })
}

fn is_text(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_binary(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView
    )
}

/// The element of `field` where it is a list marked as an array of any dimensions (mark):
/// varchar(n)[][], json[].
fn marked_element(field: &Field) -> Option<Element> {
    let DataType::List(_) = field.data_type() else {
        return None;
    };
    match PgType::from_typname(field.metadata().get(PG_TYPE)?)? {
        PgType::Array(element, _) => Some(element),
        _ => None,
    }
}

/// The element of `field` where it is a json[], jsonb[], uuid[], jsonpath[] or `"char"[]`, text's
/// list, or an oid[], UInt32's: marked as one.
pub fn typed_list(field: &Field) -> Option<Element> {
    marked_element(field).filter(|e| {
        matches!(
            e,
            Element::Json
                | Element::Jsonb
                | Element::Uuid
                | Element::Jsonpath
                | Element::Oid
                | Element::Char
                | Element::Macaddr
                | Element::Macaddr8
                | Element::Bit { .. }
                | Element::Varbit { .. }
                | Element::Money
                | Element::Timetz
                | Element::Xml
                | Element::Geo(_)
                | Element::Inet
                | Element::Cidr
                | Element::Enum { .. }
                | Element::Tsvector
                | Element::Tsquery
                | Element::Range(_)
        )
    })
}

/// The element of an array type strata reads text into; None for vectors and other lists.
fn array_element(ty: &DataType) -> Option<Element> {
    match ty {
        // The element field's marks too: numeric's text (is_numeric_list).
        DataType::List(item) if !crate::vector::is_vector(ty) => {
            PgType::of_field(item).and_then(Element::of)
        }
        _ => None,
    }
}

/// What an operand compared with one of these is read as: the type's input function.
#[derive(Clone, Copy, PartialEq)]
enum Own {
    Fn(InOut),
    Enum(u32),
    Range(crate::range::Sub),
}

impl Own {
    fn call(self, e: Expr) -> DfResult<Expr> {
        match self {
            Own::Fn(kind) => Ok(kind.call(vec![e])),
            Own::Enum(oid) => crate::enums::input_call(oid, e),
            Own::Range(sub) => Ok(crate::range::input_call(sub, e)),
        }
    }
}

/// `e` without a cast of a record to another struct type.
fn uncast_record<'a>(e: &'a Expr, schema: &DFSchema) -> &'a Expr {
    match e {
        Expr::Cast(Cast { expr, field })
            if matches!(field.data_type(), DataType::Struct(_))
                && matches!(expr.get_type(schema), Ok(DataType::Struct(_))) =>
        {
            expr
        }
        e => e,
    }
}

pub(crate) fn comparison(op: Operator) -> bool {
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

fn rewrite(e: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    // A parameter takes the type of what it is compared with, uuid too; its value, bound later
    // (the plan cache's literals are parameters, D44), is text the client wrote. uuid, macaddr
    // and macaddr8 are canonical text: the other operand is read as one by its input.
    let own = |e: &Expr| {
        let field = match e {
            Expr::Placeholder(_) => return None,
            e => e.unnamed_field(schema).ok()?,
        };
        match () {
            _ if is_uuid(&field) => Some(Own::Fn(InOut::Uuid)),
            _ if is_macaddr(&field) => Some(Own::Fn(InOut::Macaddr)),
            _ if is_macaddr8(&field) => Some(Own::Fn(InOut::Macaddr8)),
            _ if is_tsvector(&field) => Some(Own::Fn(InOut::TsvectorIn)),
            _ if is_tsquery(&field) => Some(Own::Fn(InOut::TsqueryIn)),
            // bit and bit varying compare as one (varbit's operators, which bit casts to).
            _ if is_bit(&field) => Some(Own::Fn(InOut::VarbitIn)),
            // An inet's and a cidr's keys, which compare as inet's (cidr casts to it as it is).
            _ if is_inet(&field) => Some(Own::Fn(InOut::InetIn)),
            _ if is_cidr(&field) => Some(Own::Fn(InOut::CidrIn)),
            // A user's enum: an unknown beside it is read by its enum_in.
            _ if let Some(oid) = enum_oid(&field) => Some(Own::Enum(oid)),
            _ if let Some(sub) = range(&field) => Some(Own::Range(sub)),
            _ => None,
        }
    };
    let network = |kind: Option<Own>| matches!(kind, Some(Own::Fn(InOut::InetIn | InOut::CidrIn)));
    // The other operand is of `kind` or none of these: Postgres finds macaddr's and macaddr8's
    // operators both of one of each (resolution's compare refuses it).
    let as_own = |kind: Own, e: Expr| {
        let other = own(&e);
        match other == Some(kind) || (network(Some(kind)) && network(other)) {
            true => Ok(e),
            false => kind.call(e),
        }
    };
    let (inner, field) = match &e {
        Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. })
            if let Some((plain, typmod)) = without_typmod(field)? =>
        {
            // The cast to the type, then its modifier applied, to an array's elements each.
            let mut element = plain.data_type();
            while let DataType::List(item) = element {
                element = item.data_type();
            }
            let modifier = match element {
                DataType::Timestamp(_, None) => Modifier::Timestamp,
                DataType::Timestamp(_, Some(_)) => Modifier::TimestampTz,
                DataType::Time64(_) => Modifier::Time,
                DataType::Int64
                    if is_timetz(&plain) || marked_element(&plain) == Some(Element::Timetz) =>
                {
                    Modifier::Timetz
                }
                DataType::Interval(_) => Modifier::Interval,
                DataType::Utf8
                    if let Some(varying) =
                        bit_len(&plain).map(|(_, v)| v).or_else(|| bit_list(&plain)) =>
                {
                    // An integer's low bits, as many as the modifier (bitfromint4).
                    if !varying
                        && let Expr::Cast(Cast { expr, .. }) | Expr::TryCast(TryCast { expr, .. }) =
                            &e
                        && expr.get_type(schema)?.is_integer()
                    {
                        let int = InOut::IntBit.call(vec![expr.as_ref().clone(), lit(typmod)]);
                        return Ok(Transformed::yes(int));
                    }
                    match varying {
                        true => Modifier::Varbit,
                        false => Modifier::Bit,
                    }
                }
                // varchar(n) is planned as its modifier's call (the planner's varchar_cast).
                ty => {
                    return Err(DataFusionError::Internal(format!(
                        "a type modifier on a cast to {ty}"
                    )));
                }
            };
            let cast = match &e {
                Expr::Cast(Cast { expr, .. }) => Expr::Cast(Cast {
                    expr: expr.clone(),
                    field: Arc::new(plain),
                }),
                Expr::TryCast(TryCast { expr, .. }) => Expr::TryCast(TryCast {
                    expr: expr.clone(),
                    field: Arc::new(plain),
                }),
                _ => unreachable!("matched above"),
            };
            let cast = match rewrite(cast, schema)?.data {
                // An interval's text read in its fields: `'5'::interval minute` is 5 minutes.
                Expr::ScalarFunction(mut f)
                    if modifier == Modifier::Interval && f.name() == TEXT_IN =>
                {
                    f.args.push(lit(typmod));
                    Expr::ScalarFunction(f)
                }
                cast => cast,
            };
            return Ok(Transformed::yes(modifier.call(cast, typmod)));
        }
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) => {
            (expr.as_ref(), field)
        }
        // A composite compared with a record of other field names: the record as the composite,
        // where record_eq would compare them (composite::compared). Type coercion's casts of
        // either to the other's struct, which Arrow cannot do by name, left out.
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if comparison(*op)
                && let (left, right) =
                    (uncast_record(left, schema), uncast_record(right, schema))
                && let (Ok((_, l)), Ok((_, r))) =
                    (left.to_field(schema), right.to_field(schema))
                && let Some((oid, composite_left)) = match (
                    crate::composite::of_field(&l),
                    crate::composite::of_field(&r),
                ) {
                    (Some(oid), None) if matches!(r.data_type(), DataType::Struct(_)) => {
                        Some((oid, true))
                    }
                    (Some(oid), Some(other)) if oid != other => Some((oid, true)),
                    (None, Some(oid)) if matches!(l.data_type(), DataType::Struct(_)) => {
                        Some((oid, false))
                    }
                    _ => None,
                } =>
        {
            let (left, right) = match composite_left {
                true => {
                    let right = crate::composite::compared(oid, right, true, schema)?;
                    (left.clone(), right)
                }
                false => {
                    let left = crate::composite::compared(oid, left, false, schema)?;
                    (left, right.clone())
                }
            };
            let compared = Expr::BinaryExpr(BinaryExpr::new(Box::new(left), *op, Box::new(right)));
            return Ok(Transformed::yes(rewrite(compared, schema)?.data));
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if matches!(
                op,
                Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
            ) && [left, right]
                .iter()
                .all(|e| e.get_type(schema).is_ok_and(|t| t.is_nested())) =>
        {
            let cmp = Expr::ScalarFunction(ScalarFunction::new_udf(
                Arc::new(ScalarUDF::new_from_impl(ArrayCmp::new())),
                vec![left.as_ref().clone(), right.as_ref().clone()],
            ));
            return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(cmp),
                op: *op,
                right: Box::new(lit(0)),
            })));
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if comparison(*op) => {
            let (l, r) = (own(left), own(right));
            if l == r || (network(l) && network(r)) {
                return Ok(Transformed::no(e));
            }
            // A cidr's comparisons are inet's, which read an unknown by inet_in.
            let kind = match l.or(r).expect("one operand is of its own") {
                Own::Fn(InOut::CidrIn) => Own::Fn(InOut::InetIn),
                kind => kind,
            };
            return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(as_own(kind, left.as_ref().clone())?),
                op: *op,
                right: Box::new(as_own(kind, right.as_ref().clone())?),
            })));
        }
        Expr::InList(InList {
            expr,
            list,
            negated,
        }) if let Some(kind) = own(expr)
            && !list.iter().all(|e| own(e) == Some(kind)) =>
        {
            // A list of more than one is of the common type, a cidr unless an inet is among them;
            // of one it is `=`'s, an inet's (transformAExprIn).
            let kind = match kind {
                Own::Fn(InOut::CidrIn)
                    if list.len() == 1
                        || list.iter().any(|e| own(e) == Some(Own::Fn(InOut::InetIn))) =>
                {
                    Own::Fn(InOut::InetIn)
                }
                kind => kind,
            };
            return Ok(Transformed::yes(Expr::InList(InList {
                expr: Box::new(as_own(kind, expr.as_ref().clone())?),
                list: (list.iter().cloned())
                    .map(|e| as_own(kind, e))
                    .collect::<DfResult<_>>()?,
                negated: *negated,
            })));
        }
        // name has no cast from them in pg_cast: its I/O conversion's, inet_out's text, where the
        // planner casts to text first (strata_name of the text).
        Expr::ScalarFunction(f)
            if f.name() == "strata_name"
                && let Some(Expr::ScalarFunction(text)) = f.args.first()
                && text.name() == "strata_inet_text" =>
        {
            let mut f = f.clone();
            f.args[0] = InOut::InetOut.call(text.args.clone());
            return Ok(Transformed::yes(Expr::ScalarFunction(f)));
        }
        // NULLIF, GREATEST and LEAST of a tsvector or a tsquery: an unknown literal beside it
        // read as one, as their comparisons read it (tsfns.rs, which compares them by key).
        Expr::ScalarFunction(f)
            if matches!(f.name(), "nullif" | "greatest" | "least")
                && let Some(kind) = (f.args.iter()).find_map(|a| {
                    own(a).filter(|k| {
                        matches!(
                            k,
                            Own::Fn(InOut::TsvectorIn | InOut::TsqueryIn) | Own::Range(_)
                        )
                    })
                })
                && (f.args.iter())
                    .any(|a| own(a) != Some(kind) && matches!(a, Expr::Literal(..))) =>
        {
            let mut f = f.clone();
            for arg in &mut f.args {
                if matches!(arg, Expr::Literal(..)) {
                    *arg = as_own(kind, arg.clone())?;
                }
            }
            return Ok(Transformed::yes(Expr::ScalarFunction(f)));
        }
        // BETWEEN's bounds as its comparisons read them: an unknown by the operand's input.
        Expr::Between(Between {
            expr,
            negated,
            low,
            high,
        }) if let Some(kind) = own(expr)
            && [low, high]
                .iter()
                .any(|e| own(e) != Some(kind) && !(network(Some(kind)) && network(own(e)))) =>
        {
            let kind = match kind {
                Own::Fn(InOut::CidrIn) => Own::Fn(InOut::InetIn),
                kind => kind,
            };
            return Ok(Transformed::yes(Expr::Between(Between {
                expr: expr.clone(),
                negated: *negated,
                low: Box::new(as_own(kind, low.as_ref().clone())?),
                high: Box::new(as_own(kind, high.as_ref().clone())?),
            })));
        }
        // concat and format write each argument by its output function, inet_out's or
        // cidr_out's; `||` with a text casts it to text, network_show's (anytextcat). `||` of an
        // enum is textanycat's: its label, enum_out's.
        Expr::ScalarFunction(f)
            if matches!(f.name(), "concat" | "concat_ws" | "format")
                && f.args.iter().any(|a| {
                    own(a).is_some_and(|k| {
                        network(Some(k))
                            || k == Own::Fn(InOut::TsqueryIn)
                            || matches!(k, Own::Range(s) if s.dated())
                    })
                }) =>
        {
            let mut f = f.clone();
            for arg in &mut f.args {
                if network(own(arg)) {
                    *arg = InOut::InetOut.call(vec![arg.clone()]);
                } else if own(arg) == Some(Own::Fn(InOut::TsqueryIn)) {
                    *arg = InOut::TsqueryOut.call(vec![arg.clone()]);
                } else if let Some(Own::Range(sub)) = own(arg) {
                    *arg = crate::range::output_call(sub, arg.clone());
                }
            }
            return Ok(Transformed::yes(Expr::ScalarFunction(f)));
        }
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::StringConcat,
            right,
        }) if network(own(left)) != network(own(right))
            || [left, right].iter().any(|e| {
                matches!(
                    own(e),
                    Some(Own::Enum(_) | Own::Fn(InOut::TsqueryIn) | Own::Range(_))
                )
            }) =>
        {
            let text = |e: &Expr| match own(e) {
                Some(Own::Enum(_)) => crate::enums::output_call(e.clone()),
                Some(Own::Fn(InOut::TsqueryIn)) => InOut::TsqueryOut.call(vec![e.clone()]),
                Some(Own::Range(sub)) => crate::range::output_call(sub, e.clone()),
                kind if network(kind) => InOut::InetText.call(vec![e.clone()]),
                _ => e.clone(),
            };
            return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(text(left)),
                op: Operator::StringConcat,
                right: Box::new(text(right)),
            })));
        }
        // A parameter of an enum (an INSERT's VALUES typed by its column) is the label the
        // client sent, in text or binary (enum_recv's): read by enum_in.
        Expr::Placeholder(p) if let Some(oid) = p.field.as_ref().and_then(|f| enum_oid(f)) => {
            let text = Expr::Placeholder(datafusion::logical_expr::expr::Placeholder {
                id: p.id.clone(),
                field: Some(Arc::new(Field::new("", DataType::Utf8, true))),
            });
            return Ok(Transformed::yes(crate::enums::input_call(oid, text)?));
        }
        // A record IS NULL when all its fields are, IS NOT NULL when none is (ExecEvalRowNull).
        Expr::IsNull(inner) | Expr::IsNotNull(inner)
            if matches!(inner.get_type(schema), Ok(DataType::Struct(_))) =>
        {
            let not = matches!(e, Expr::IsNotNull(_));
            return Ok(Transformed::yes(crate::composite::null_call(
                inner.as_ref().clone(),
                not,
            )));
        }
        // enum_first, enum_last and enum_range of the labels as planned.
        Expr::ScalarFunction(call) if crate::enums::is_function(call.name()) => {
            return Ok(match crate::enums::planned(call, schema)? {
                Some(planned) => Transformed::yes(planned),
                None => Transformed::no(e),
            });
        }
        _ => return Ok(Transformed::no(e)),
    };
    // A parameter's type is the cast's; its value is the client's text. One the client declared
    // is of that type (server.rs's strata_declared): `$1::text` of an int4[] is array_out's.
    let from_field = match inner {
        Expr::Placeholder(p) if p.field.is_none() => Arc::new(Field::new("", DataType::Utf8, true)),
        inner => inner.to_field(schema)?.1,
    };
    let from = from_field.data_type();
    let to = field.data_type();
    // A timetz to timetz (vendor's as_common casts every item of a timetz's to it) is the value
    // itself: left, the optimizer would move the cast onto a bound value, a new literal without
    // the mark, which the leaves would be sent as a bigint.
    if is_timetz(field) && is_timetz(&from_field) {
        return Ok(Transformed::yes(inner.clone()));
    }
    // The same of an inet's or a cidr's key cast to its own type, and of a tsquery's text, whose
    // tree's shape a cast to text would lose (tsearch.rs Tsquery::stored).
    // Of an inet[]'s and cidr[]'s too: array_out of the keys would be no inet_in's text.
    let network_list =
        |f: &Field| typed_list(f).filter(|e| matches!(e, Element::Inet | Element::Cidr));
    if (is_inet(field) && is_inet(&from_field))
        || (is_cidr(field) && is_cidr(&from_field))
        || (is_tsquery(field) && is_tsquery(&from_field))
        || range(field).is_some_and(|s| range(&from_field) == Some(s))
        || typed_list(field)
            .is_some_and(|e| matches!(e, Element::Range(_)) && typed_list(&from_field) == Some(e))
        || network_list(field).is_some_and(|e| network_list(&from_field) == Some(e))
    {
        return Ok(Transformed::yes(inner.clone()));
    }
    let text = |e: Expr| match is_text(from) {
        true => e,
        false => Expr::Cast(Cast::new(Box::new(e), DataType::Utf8)),
    };
    // A user's composite: record_in of a text, a record's fields each cast to its attribute's.
    if let Some(oid) = crate::composite::of_field(field) {
        if crate::composite::of_field(&from_field) == Some(oid) {
            return Ok(Transformed::yes(inner.clone()));
        }
        let call = match from {
            DataType::Struct(_) => crate::composite::convert(oid, inner, from, |value, target| {
                // A float's or a numeric's integer rounded, as types.rs RoundIntCasts does the
                // casts it sees, which ran before this one was made.
                let value = match value.get_type(schema)? {
                    DataType::Float32 | DataType::Float64 | DataType::Decimal128(..)
                        if target.data_type().is_integer() =>
                    {
                        crate::types::pg_round().call(vec![value])
                    }
                    _ => value,
                };
                let cast = Expr::Cast(Cast::new_from_field(Box::new(value), target.clone()));
                Ok(rewrite(cast, schema)?.data)
            })?,
            _ => crate::composite::input_call(oid, text(inner.clone())),
        };
        return Ok(Transformed::yes(call));
    }
    let call = if let Some(oid) = enum_oid(field) {
        match enum_oid(&from_field) {
            // resolution's castable has refused another enum.
            Some(_) => return Ok(Transformed::yes(inner.clone())),
            None => crate::enums::input_call(oid, text(inner.clone()))?,
        }
    } else if enum_oid(&from_field).is_some() && is_text(to) {
        // enum_out, then the text type's cast (a varchar's, a name's).
        let label = crate::enums::output_call(inner.clone());
        let plain = *to == DataType::Utf8 && matches!(PgType::of_field(field), Some(PgType::Text));
        return Ok(Transformed::yes(match plain {
            true => label,
            // `::text` is Utf8View, which what reads it takes it as.
            false => Expr::Cast(Cast::new_from_field(Box::new(label), field.clone())),
        }));
    } else if matches!(typed_list(&from_field), Some(Element::Enum { .. }))
        && typed_list(field).is_none()
        && matches!(crate::multidim::flat_type(to), DataType::List(item) if is_text(item.data_type()))
    {
        // Each element's enum_out, then the string array type's cast, as array_map does.
        let labels = crate::enums::output_call(inner.clone());
        let plain = matches!(
            PgType::of_field(field),
            Some(PgType::Array(Element::Text, _))
        );
        return Ok(Transformed::yes(match plain {
            true => Expr::Cast(Cast::new(Box::new(labels), to.clone())),
            false => Expr::Cast(Cast::new_from_field(Box::new(labels), field.clone())),
        }));
    } else if is_uuid(field) && !is_uuid(&from_field) {
        InOut::Uuid.call(vec![text(inner.clone())])
    } else if is_macaddr(field) && is_macaddr8(&from_field) {
        InOut::Mac8Mac.call(vec![inner.clone()])
    } else if is_macaddr(field) && !is_macaddr(&from_field) {
        InOut::Macaddr.call(vec![text(inner.clone())])
    } else if is_tsvector(field) && !is_tsvector(&from_field) {
        InOut::TsvectorIn.call(vec![text(inner.clone())])
    } else if is_tsquery(field) && !is_tsquery(&from_field) {
        InOut::TsqueryIn.call(vec![text(inner.clone())])
    } else if let (Some(to), Some(from)) = (range(field), range(&from_field))
        && to.multi
        && !from.multi
        && to.base == from.base
    {
        // The range's multirange of it (the multirange type's constructor, its cast).
        crate::range::multirange_call(inner.clone())
    } else if let Some(sub) = range(field) {
        // resolution's castable has refused the types other than the strings.
        crate::range::input_call(sub, text(inner.clone()))
    } else if let Some(sub) = range(&from_field)
        && is_text(to)
    {
        crate::range::output_call(sub, inner.clone())
    } else if is_macaddr8(field) && !is_macaddr8(&from_field) {
        // A macaddr's text too, which macaddr8_in reads as macaddrtomacaddr8 converts it.
        InOut::Macaddr8.call(vec![text(inner.clone())])
    } else if typed_list(field) == Some(Element::Macaddr)
        && typed_list(&from_field) == Some(Element::Macaddr8)
    {
        // Each element as macaddr8_to_macaddr converts it (22003 out of macaddr's range), where
        // macaddr_in would refuse a macaddr8's text.
        InOut::Mac8Mac.call(vec![inner.clone()])
    } else if is_cidr(field) && is_inet(&from_field) {
        InOut::InetCidr.call(vec![inner.clone()])
    } else if is_inet(field) && is_cidr(&from_field) {
        // Binary-coercible: the key as it is, marked as an inet.
        typed(inner.clone(), "inet")
    } else if is_network(field) {
        // resolution's castable has refused the types other than the strings.
        match is_cidr(field) {
            true => InOut::CidrIn.call(vec![text(inner.clone())]),
            false => InOut::InetIn.call(vec![text(inner.clone())]),
        }
    } else if is_network(&from_field) && is_text(to) {
        InOut::InetText.call(vec![inner.clone()])
    } else if is_tsquery(&from_field) && is_text(to) {
        InOut::TsqueryOut.call(vec![inner.clone()])
    } else if matches!(typed_list(&from_field), Some(Element::Inet | Element::Cidr))
        && typed_list(field).is_none()
        && string_list(field) != Some(Element::Name)
        && matches!(crate::multidim::flat_type(to), DataType::List(item) if is_text(item.data_type()))
    {
        // To text[], varchar[] and char[], each element's network_show; name[]'s is by I/O.
        InOut::InetText.call(vec![inner.clone()])
    } else if typed_list(field) == Some(Element::Cidr)
        && typed_list(&from_field) == Some(Element::Inet)
    {
        InOut::InetCidr.call(vec![inner.clone()])
    } else if typed_list(field) == Some(Element::Inet)
        && typed_list(&from_field) == Some(Element::Cidr)
    {
        let ndims = u8::try_from(crate::multidim::ndims(to)).unwrap_or(1);
        typed(inner.clone(), &PgType::Array(Element::Inet, ndims).name())
    } else if let Some((_, varying)) = bit_len(field) {
        match bit_len(&from_field) {
            // bit and bit varying cast to each other as they are (binary-coercible).
            Some(_) => typed(
                inner.clone(),
                &PgType::of_field(field).expect("a bit").name(),
            ),
            None if from.is_integer() => InOut::IntBit.call(vec![inner.clone(), lit(-1i64)]),
            None if varying => InOut::VarbitIn.call(vec![text(inner.clone())]),
            None => InOut::BitIn.call(vec![text(inner.clone())]),
        }
    } else if is_bit(&from_field) && matches!(to, DataType::Int32 | DataType::Int64) {
        match to {
            DataType::Int32 => InOut::BitInt4.call(vec![inner.clone()]),
            _ => InOut::BitInt8.call(vec![inner.clone()]),
        }
    } else if is_money(field) && !is_money(&from_field) {
        // resolution's castable has refused the other types (a float, an int2).
        if from.is_integer() {
            InOut::IntMoney.call(vec![inner.clone()])
        } else if is_numeric(&from_field) || matches!(from, DataType::Decimal128(..)) {
            InOut::NumericMoney.call(vec![inner.clone()])
        } else {
            InOut::MoneyIn.call(vec![text(inner.clone())])
        }
    } else if is_money(&from_field)
        && let Some(ty @ (PgType::Numeric { .. } | PgType::NumericText { .. })) =
            PgType::of_field(field)
    {
        // Before the text's: numeric's is text too.
        InOut::MoneyNumeric.call(vec![inner.clone(), lit(ty.name())])
    } else if is_money(&from_field) && !is_money(field) && is_text(to) {
        InOut::MoneyOut.call(vec![inner.clone()])
    } else if is_timetz(field) && !is_timetz(&from_field) {
        // resolution's castable has refused the other types (a timestamp, an interval).
        match from {
            DataType::Time64(_) => InOut::TimeTimetz.call(vec![inner.clone()]),
            DataType::Timestamp(_, Some(_)) => InOut::TimestamptzTimetz.call(vec![inner.clone()]),
            _ => InOut::TimetzIn.call(vec![text(inner.clone())]),
        }
    } else if is_timetz(&from_field) && !is_timetz(field) && matches!(to, DataType::Time64(_)) {
        InOut::TimetzTime.call(vec![inner.clone()])
    } else if is_timetz(&from_field) && !is_timetz(field) && is_text(to) {
        InOut::TimetzOut.call(vec![inner.clone()])
    } else if is_json(field) && !is_json(&from_field) {
        InOut::Json.call(vec![text(inner.clone())])
    } else if is_xml(field) && !is_xml(&from_field) {
        InOut::XmlIn.call(vec![text(inner.clone())])
    } else if let (Some(to), Some(of)) = (geo(field), geo(&from_field))
        && to != of
    {
        // pg_cast's function, of the casts resolution's castable has not refused.
        crate::geo_ops::cast_to(inner.clone(), to)
    } else if let Some(g) = geo(field)
        && geo(&from_field).is_none()
    {
        // resolution's castable has refused the types but text's.
        crate::geo::input(g, text(inner.clone()))
    } else if let Some(g) = geo(&from_field)
        && geo(field).is_none()
        && is_text(to)
    {
        crate::geo::output_of(g, inner.clone())
    } else if is_jsonpath(field) && !is_jsonpath(&from_field) {
        InOut::Jsonpath.call(vec![text(inner.clone())])
    } else if crate::pgcatalog::is_char(field) && !crate::pgcatalog::is_char(&from_field) {
        match from.is_integer() {
            true => InOut::IntChar.call(vec![inner.clone()]),
            false => InOut::CharIn.call(vec![text(inner.clone())]),
        }
    } else if crate::pgcatalog::is_char(&from_field)
        && !crate::pgcatalog::is_char(field)
        && (to.is_integer() || is_text(to))
    {
        match to.is_integer() {
            true => InOut::CharInt.call(vec![inner.clone()]),
            false => InOut::CharOut.call(vec![inner.clone()]),
        }
    } else if (is_oid(field)
        || (crate::pgcatalog::reg_of(field).is_some()
            && matches!(from, DataType::Int64 | DataType::UInt64)))
        && from.is_integer()
        && !is_oid(&from_field)
    {
        // An integer literal that fits is an int4 (pg_int_literals, which runs after), whose
        // bits an oid takes: `VALUES (5::oid), (-1)`. An oid alias keeps the oid's bits in an
        // Int32, 4294967295 as -1, which Arrow's cast of an int8 would refuse; an int2's and an
        // int4's are its own.
        let int4 = match inner {
            Expr::Literal(ScalarValue::Int64(Some(n)), _) => i32::try_from(*n).ok().map(lit),
            _ => None,
        };
        let oid = InOut::IntOid.call(vec![int4.unwrap_or_else(|| inner.clone())]);
        if !is_oid(field) {
            let bits = InOut::OidInt.call(vec![oid]);
            return Ok(Transformed::yes(Expr::Cast(Cast::new_from_field(
                Box::new(bits),
                Arc::clone(field),
            ))));
        }
        oid
    } else if is_oid(&from_field) && matches!(to, DataType::Int32) {
        InOut::OidInt.call(vec![inner.clone()])
    } else if is_binary(to) && is_text(from) {
        InOut::ByteaIn.call(vec![inner.clone()])
    } else if is_text(to) && is_binary(from) {
        InOut::ByteaOut.call(vec![inner.clone()])
    } else if let Some(element) =
        (marked_element(field)).or_else(|| array_element(&crate::multidim::flat_type(to)))
        && is_text(from)
    {
        // Past MAX_DIMS, the literal's text refuses itself (54000), as array_in does.
        let ndims = u8::try_from(crate::multidim::ndims(to)).map_or(MAX_DIMS, |n| n.min(MAX_DIMS));
        InOut::ArrayIn.call(vec![
            inner.clone(),
            lit(PgType::Array(element, ndims).name()),
        ])
    } else if let Some(element) = typed_list(field)
        && typed_list(&from_field) != Some(element)
        && matches!(crate::multidim::flat_type(from), DataType::List(item) if is_text(item.data_type()))
    {
        // An array of text of another type read as one of these, each element through the
        // type's input, as array_in does: `'{"{\"a\":1}"}'::text[]::jsonb[]`.
        let ndims = u8::try_from(crate::multidim::ndims(to)).map_or(MAX_DIMS, |n| n.min(MAX_DIMS));
        InOut::ArrayIn.call(vec![
            InOut::ArrayOut.call(vec![inner.clone()]),
            lit(PgType::Array(element, ndims).name()),
        ])
    } else if matches!(crate::multidim::flat_type(to), DataType::List(item) if is_text(item.data_type()))
        && matches!(crate::multidim::flat_type(from), DataType::List(item) if !is_text(item.data_type()))
    {
        // An array of another type to text[], each element as its cast to text writes it.
        InOut::ArrayTexts.call(vec![inner.clone()])
    } else if is_text(to) && matches!(from, DataType::Struct(_)) {
        InOut::RecordOut.call(vec![inner.clone()])
    } else if is_text(to)
        && (typed_list(&from_field).is_some()
            || array_element(&crate::multidim::flat_type(from)).is_some())
    {
        InOut::ArrayOut.call(vec![inner.clone()])
    } else if matches!(from, DataType::Time64(_)) && matches!(to, DataType::Interval(_)) {
        crate::datemath::Conversion::TimeInterval.call(inner.clone())
    } else if matches!(from, DataType::Interval(_)) && matches!(to, DataType::Time64(_)) {
        crate::datemath::Conversion::IntervalTime.call(inner.clone())
    } else if is_text(from)
        && matches!(e, Expr::Cast(_))
        && !matches!(inner, Expr::Placeholder(p) if p.field.is_none())
        && matches!(
            to,
            DataType::Timestamp(..)
                | DataType::Date32
                | DataType::Time64(_)
                | DataType::Interval(IntervalUnit::MonthDayNano)
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::Boolean
                | DataType::UInt32
        )
    {
        // Read as Postgres's microseconds, then cast below to now()'s nanoseconds.
        let read = match to {
            DataType::Timestamp(_, zone) => {
                DataType::Timestamp(TimeUnit::Microsecond, zone.clone())
            }
            to => to.clone(),
        };
        text_in().call(vec![
            inner.clone(),
            Expr::Literal(ScalarValue::try_from(&read)?, None),
        ])
    } else {
        return Ok(Transformed::no(e));
    };
    // The cast's own type where the function returns another: `text[]` is List<Utf8View>.
    let returned = call.get_type(schema)?;
    // A literal of other dimensions than the type's (multidim.rs), `'{{1}}'` to an int[] column:
    // a column holds arrays of its own dimensions.
    let dims = (
        crate::multidim::ndims(&returned),
        crate::multidim::ndims(to),
    );
    if dims.0 > 0 && dims.1 > 0 && dims.0 != dims.1 {
        return Err(refusal(Refusal::unsupported(
            "multidimensional arrays are not supported",
        )));
    }
    Ok(Transformed::yes(match returned == *to {
        true => call,
        false => Expr::Cast(Cast::new(Box::new(call), to.clone())),
    }))
}

/// Literals as the leaves read them: a bytea's text cast to bytea, an array's to its array type.
/// The unparser has no Postgres spelling for either.
pub fn for_leaves(expr: Expr) -> DfResult<Expr> {
    Ok(expr
        .transform(|e| {
            Ok(match e {
                // Inside a cast to an integer array, which rounds on the leaves itself.
                Expr::ScalarFunction(mut f) if f.name() == crate::types::ARRAY_RINT => {
                    Transformed::yes(f.args.remove(0))
                }
                Expr::Literal(ScalarValue::Binary(Some(bytes)), _) => {
                    Transformed::yes(InOut::ByteaIn.call(vec![lit(bytea_text(&bytes))]))
                }
                // ±infinity, which the unparser would write as a date past any calendar.
                Expr::Literal(
                    value @ (ScalarValue::TimestampMicrosecond(Some(i64::MAX | i64::MIN), _)
                    | ScalarValue::Date32(Some(i32::MAX | i32::MIN))),
                    _,
                ) => {
                    let negative = matches!(
                        value,
                        ScalarValue::TimestampMicrosecond(Some(i64::MIN), _)
                            | ScalarValue::Date32(Some(i32::MIN))
                    );
                    let text = if negative { "-infinity" } else { "infinity" };
                    Transformed::yes(Expr::Cast(Cast::new(
                        Box::new(lit(text)),
                        value.data_type(),
                    )))
                }
                // A money's cents, which the leaves' money compares with no integer: its amount
                // as cash_in reads it.
                Expr::Literal(ScalarValue::Int64(cents), Some(metadata))
                    if is_money(&metadata.add_to_field(Field::new("", DataType::Int64, true))) =>
                {
                    let amount = cents.map(|c| crate::money::to_numeric(c).to_text());
                    Transformed::yes(InOut::MoneyIn.call(vec![lit(ScalarValue::Utf8(amount))]))
                }
                // A timetz's Int64 is strata's: its text, which carries its own zone.
                Expr::Literal(ScalarValue::Int64(key), Some(metadata))
                    if is_timetz(&metadata.add_to_field(Field::new("", DataType::Int64, true))) =>
                {
                    let text = key.map(crate::timetz::format);
                    Transformed::yes(InOut::TimetzIn.call(vec![lit(ScalarValue::Utf8(text))]))
                }
                // An inet's or cidr's key is strata's: its text, as inet_in and cidr_in read it.
                Expr::Literal(ScalarValue::Utf8(key), Some(metadata))
                    if is_network(&metadata.add_to_field(Field::new("", DataType::Utf8, true))) =>
                {
                    let cidr =
                        is_cidr(&metadata.add_to_field(Field::new("", DataType::Utf8, true)));
                    let text =
                        (key.map(|k| crate::inet::text(&k, cidr)).transpose()).map_err(refusal)?;
                    let input = match cidr {
                        true => InOut::CidrIn,
                        false => InOut::InetIn,
                    };
                    Transformed::yes(input.call(vec![lit(ScalarValue::Utf8(text))]))
                }
                Expr::Literal(value @ ScalarValue::List(_), metadata) if !value.is_null() => {
                    // A json[], jsonb[], uuid[] or jsonpath[] is text's list: its type is its mark.
                    let marked = metadata.as_ref().and_then(|m| {
                        marked_element(&m.add_to_field(Field::new("", value.data_type(), true)))
                    });
                    match marked.or_else(|| array_element(&value.data_type())) {
                        Some(element) => {
                            let mut value = value.to_array()?;
                            // An enum[]'s keys as text[], which the leaf column's array of its
                            // domain takes by assignment (the domain is the partition's).
                            let element = match element {
                                Element::Enum { .. } => {
                                    value = crate::multidim::map_elements(&value, &|a| {
                                        Ok(Arc::new(crate::enums::keys(a)) as ArrayRef)
                                    })?;
                                    Element::Text
                                }
                                element => element,
                            };
                            // money[]'s elements as their amounts, not their cents.
                            if element == Element::Money {
                                value =
                                    money_lists(&value, |c| crate::money::to_numeric(c).to_text())?;
                            }
                            if element == Element::Timetz {
                                value = money_lists(&value, crate::timetz::format)?;
                            }
                            if matches!(element, Element::Inet | Element::Cidr) {
                                value = crate::inet::texts(&value, element == Element::Cidr)?;
                            }
                            let text = arrays_to_text(&value)?;
                            Transformed::yes(
                                InOut::ArrayIn
                                    .call(vec![lit(text.value(0)), lit(element.ty().name())]),
                            )
                        }
                        None => Transformed::no(Expr::Literal(value, metadata)),
                    }
                }
                // A range's kept text, which its input reads in ISO and UTC on the leaves too.
                Expr::Literal(ScalarValue::Utf8(text), Some(metadata))
                    if let Some(sub) =
                        range(&metadata.add_to_field(Field::new("", DataType::Utf8, true))) =>
                {
                    Transformed::yes(crate::range::input_call(sub, lit(ScalarValue::Utf8(text))))
                }
                // An enum's value: the key its leaf column holds (enums.rs).
                Expr::Literal(ScalarValue::Utf8(Some(value)), Some(metadata))
                    if enum_oid(&metadata.add_to_field(Field::new("", DataType::Utf8, true)))
                        .is_some() =>
                {
                    Transformed::yes(lit(crate::enums::key_of(&value).to_owned()))
                }
                e => Transformed::no(e),
            })
        })?
        .data)
}

/// A value's binary form from its text.
type Encode = fn(&str) -> Result<Vec<u8>, Refusal>;

/// array_send of arrays of text: one dimension from 1, each element `encode`d, of type `member`.
fn text_array_send(
    lists: &ListArray,
    member: &Type,
    encode: Encode,
) -> Result<BinaryArray, Refusal> {
    (0..lists.len())
        .map(|row| {
            if lists.is_null(row) {
                return Ok(None);
            }
            let values = lists.value(row);
            let values = values.as_string::<i32>();
            let mut out = Vec::new();
            let dimensions = i32::from(!values.is_empty());
            out.extend(dimensions.to_be_bytes());
            out.extend(i32::from(values.null_count() > 0).to_be_bytes());
            out.extend(member.oid().to_be_bytes());
            if dimensions == 1 {
                out.extend((values.len() as i32).to_be_bytes());
                out.extend(1i32.to_be_bytes());
            }
            for value in values.iter() {
                match value {
                    Some(text) => {
                        let bytes = encode(text)?;
                        out.extend((bytes.len() as i32).to_be_bytes());
                        out.extend(bytes);
                    }
                    None => out.extend((-1i32).to_be_bytes()),
                }
            }
            Ok(Some(out))
        })
        .collect()
}

/// The money, timetz and their arrays' columns of `batch` the client reads in text, as cash_out's
/// and timetz_out's text.
fn money_texts(batch: RecordBatch, fields: &[FieldInfo]) -> DfResult<RecordBatch> {
    let output = |i: usize| -> Option<fn(i64) -> String> {
        let f = fields.get(i).filter(|f| f.format() == FieldFormat::Text)?;
        let mut ty = batch.column(i).data_type();
        while let DataType::List(item) = ty {
            ty = item.data_type();
        }
        if *ty != DataType::Int64 {
            return None;
        }
        match f.datatype() {
            t if [Type::MONEY, Type::MONEY_ARRAY].contains(t) => Some(crate::money::format),
            t if [Type::TIMETZ, Type::TIMETZ_ARRAY].contains(t) => Some(crate::timetz::format),
            _ => None,
        }
    };
    if !(0..batch.num_columns()).any(|i| output(i).is_some()) {
        return Ok(batch);
    }
    let mut columns = batch.columns().to_vec();
    let mut new_fields: Vec<FieldRef> = batch.schema().fields().iter().cloned().collect();
    for (i, column) in columns.iter_mut().enumerate() {
        if let Some(text) = output(i) {
            *column = money_lists(column, text)?;
            new_fields[i] = Arc::new(Field::new(
                new_fields[i].name(),
                column.data_type().clone(),
                new_fields[i].is_nullable(),
            ));
        }
    }
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(new_fields)),
        columns,
    )?)
}

/// The xml and xml[] columns of `batch` as xml_out and xml_send write them, in either format:
/// each value's declaration rewritten (xml.rs), where strata keeps the text as written.
/// The enum and enum[] columns of `batch` as enum_out and enum_send write them, in either format:
/// each value's label, without its key (enums.rs).
fn enum_texts(batch: RecordBatch, fields: &[FieldInfo]) -> DfResult<RecordBatch> {
    let labeled = |i: usize| {
        fields.get(i).is_some_and(|f| match f.datatype().kind() {
            Kind::Enum(_) => true,
            Kind::Array(element) => matches!(element.kind(), Kind::Enum(_)),
            _ => false,
        }) && match crate::multidim::flat_type(batch.column(i).data_type()) {
            DataType::List(item) => *item.data_type() == DataType::Utf8,
            ty => ty == DataType::Utf8,
        }
    };
    if !(0..batch.num_columns()).any(labeled) {
        return Ok(batch);
    }
    let columns = (batch.columns().iter().enumerate())
        .map(|(i, column)| match labeled(i) {
            true => crate::multidim::map_elements(column, &|a| {
                Ok(Arc::new(crate::enums::labels(a)) as ArrayRef)
            }),
            false => Ok(column.clone()),
        })
        .collect::<DfResult<Vec<_>>>()?;
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

fn xml_texts(batch: RecordBatch, fields: &[FieldInfo]) -> DfResult<RecordBatch> {
    let xml = |i: usize| {
        fields
            .get(i)
            .is_some_and(|f| [Type::XML, Type::XML_ARRAY].contains(f.datatype()))
            && match crate::multidim::flat_type(batch.column(i).data_type()) {
                DataType::List(item) => *item.data_type() == DataType::Utf8,
                ty => ty == DataType::Utf8,
            }
    };
    if !(0..batch.num_columns()).any(xml) {
        return Ok(batch);
    }
    let columns = (batch.columns().iter().enumerate())
        .map(|(i, column)| match xml(i) {
            true => crate::multidim::map_elements(column, &xml_outputs),
            false => Ok(column.clone()),
        })
        .collect::<DfResult<Vec<_>>>()?;
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

/// The geometric columns of `batch` the client reads in text: each value in the session's
/// extra_float_digits, an array as array_out writes it (a box[]'s elements joined at `;`).
fn geo_texts(batch: RecordBatch, fields: &[FieldInfo]) -> DfResult<RecordBatch> {
    let output = |i: usize| {
        let f = fields.get(i).filter(|f| f.format() == FieldFormat::Text)?;
        let (g, array) = crate::geo::Geo::of_wire(f.datatype())?;
        let digits = f.format_options().extra_float_digits;
        let column = batch.column(i).data_type();
        match array {
            true => matches!(column, DataType::List(_)).then_some((g, true, digits)),
            false => (*column == DataType::Utf8 && digits < 1).then_some((g, false, digits)),
        }
    };
    if !(0..batch.num_columns()).any(|i| output(i).is_some()) {
        return Ok(batch);
    }
    let mut columns = batch.columns().to_vec();
    let mut new_fields: Vec<FieldRef> = batch.schema().fields().iter().cloned().collect();
    for (i, column) in columns.iter_mut().enumerate() {
        let Some((g, array, digits)) = output(i) else {
            continue;
        };
        *column = match array {
            true => Arc::new(crate::geo::array_texts(column, g, digits)?),
            false => crate::geo::outputs(column, g, digits)?,
        };
        new_fields[i] = Arc::new(Field::new(
            new_fields[i].name(),
            DataType::Utf8,
            new_fields[i].is_nullable(),
        ));
    }
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(new_fields)),
        columns,
    )?)
}

/// The inet, cidr and their arrays' columns of `batch` the client reads in text, as inet_out and
/// cidr_out write them, where strata holds their keys.
fn inet_texts(batch: RecordBatch, fields: &[FieldInfo]) -> DfResult<RecordBatch> {
    let output = |i: usize| -> Option<bool> {
        let f = fields.get(i).filter(|f| f.format() == FieldFormat::Text)?;
        if crate::multidim::flat_type(batch.column(i).data_type()) != DataType::Utf8
            && !matches!(crate::multidim::flat_type(batch.column(i).data_type()), DataType::List(item) if *item.data_type() == DataType::Utf8)
        {
            return None;
        }
        match f.datatype() {
            t if [Type::INET, Type::INET_ARRAY].contains(t) => Some(false),
            t if [Type::CIDR, Type::CIDR_ARRAY].contains(t) => Some(true),
            _ => None,
        }
    };
    if !(0..batch.num_columns()).any(|i| output(i).is_some()) {
        return Ok(batch);
    }
    let columns = (batch.columns().iter().enumerate())
        .map(|(i, column)| match output(i) {
            Some(cidr) => crate::inet::texts(column, cidr),
            None => Ok(column.clone()),
        })
        .collect::<DfResult<Vec<_>>>()?;
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

/// The tsquery columns of `batch` the client reads in text, as tsqueryout writes them, where
/// strata keeps their trees' shapes (tsearch.rs Tsquery::stored).
fn tsquery_texts(batch: RecordBatch, fields: &[FieldInfo]) -> DfResult<RecordBatch> {
    let output = |i: usize| {
        fields.get(i).is_some_and(|f| {
            f.format() == FieldFormat::Text
                && [Type::TSQUERY, Type::TSQUERY_ARRAY].contains(f.datatype())
        })
    };
    if !(0..batch.num_columns()).any(output) {
        return Ok(batch);
    }
    let columns = (batch.columns().iter().enumerate())
        .map(|(i, column)| match output(i) {
            true => crate::tsearch::query_texts(column),
            false => Ok(column.clone()),
        })
        .collect::<DfResult<Vec<_>>>()?;
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

/// The daterange, tsrange and tstzrange columns of `batch` and their arrays, which the client
/// reads in text: range_out's in its DateStyle and TimeZone, where strata keeps ISO and UTC.
fn range_texts(batch: RecordBatch, fields: &[FieldInfo]) -> DfResult<RecordBatch> {
    let output = |i: usize| {
        let f = fields.get(i).filter(|f| f.format() == FieldFormat::Text)?;
        let sub = crate::range::Sub::of_wire(f.datatype())
            .or_else(|| crate::range::Sub::of_wire_array(f.datatype()))?;
        sub.dated().then_some(sub)
    };
    if !(0..batch.num_columns()).any(|i| output(i).is_some()) {
        return Ok(batch);
    }
    let columns = (batch.columns().iter().enumerate())
        .map(|(i, column)| match output(i) {
            Some(sub) => {
                let options = fields[i].format_options();
                let style = crate::range::Style {
                    zone: Some(options.time_zone.clone().into()),
                    options: options.as_ref().clone(),
                };
                crate::range::outputs(column, sub, &style)
            }
            None => Ok(column.clone()),
        })
        .collect::<DfResult<Vec<_>>>()?;
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

/// `array`, money's cents or lists of them of any dimensions, with each value's `text` in its
/// place.
pub(crate) fn money_lists(array: &ArrayRef, text: fn(i64) -> String) -> DfResult<ArrayRef> {
    let DataType::List(_) = array.data_type() else {
        let texts: StringArray = (array.as_primitive::<Int64Type>().iter())
            .map(|v| v.map(text))
            .collect();
        return Ok(Arc::new(texts));
    };
    let list = array.as_list::<i32>();
    let values = money_lists(list.values(), text)?;
    Ok(Arc::new(ListArray::try_new(
        Arc::new(Field::new_list_field(values.data_type().clone(), true)),
        list.offsets().clone(),
        values,
        list.nulls().cloned(),
    )?))
}

/// jsonb_send's and jsonpath_send's form: a version byte, 1, then the text.
fn versioned(text: &str) -> Result<Vec<u8>, Refusal> {
    Ok([&[1][..], text.as_bytes()].concat())
}

/// The uuid and numeric-text columns of `batch`, and their arrays, in the form the extended
/// protocol's binary format takes: the 16 bytes, numeric_send's. Text needs nothing: the canonical
/// texts are uuid_out's and numeric_out's. money and money[] in text as cash_out writes them, where
/// arrow-pg would write the cents; in binary they are already cash_send's int8.
pub fn for_fields(batch: RecordBatch, fields: &[FieldInfo]) -> DfResult<RecordBatch> {
    let batch = range_texts(batch, fields)?;
    let batch = tsquery_texts(
        inet_texts(
            geo_texts(
                enum_texts(xml_texts(money_texts(batch, fields)?, fields)?, fields)?,
                fields,
            )?,
            fields,
        )?,
        fields,
    )?;
    let binary = |i: usize| -> Option<Encode> {
        let f = fields
            .get(i)
            .filter(|f| f.format() == FieldFormat::Binary)?;
        if *f.datatype() == Type::UUID {
            Some(|t| parse_uuid(t).map(Vec::from))
        } else if [Type::MACADDR, Type::MACADDR8].contains(f.datatype()) {
            Some(crate::macaddr::bytes)
        } else if *f.datatype() == Type::INET {
            Some(|k| crate::inet::send(k, false))
        } else if *f.datatype() == Type::CIDR {
            Some(|k| crate::inet::send(k, true))
        } else if [Type::BIT, Type::VARBIT].contains(f.datatype()) {
            Some(crate::bits::sent)
        } else if *f.datatype() == Type::TS_VECTOR {
            Some(|t| crate::tsearch::Tsvector::parse(t).map(|v| v.send()))
        } else if *f.datatype() == Type::TSQUERY {
            Some(|t| crate::tsearch::Tsquery::parse(t).map(|q| q.send()))
        } else if let Some(sub) = crate::range::Sub::of_wire(f.datatype()) {
            Some(crate::range::sender(sub))
        } else if *f.datatype() == Type::NUMERIC
            && (is_text(batch.column(i).data_type())
                || matches!(batch.column(i).data_type(), DataType::Decimal128(..)))
        {
            // A Decimal128's text has the column's scale, which numeric_send sends; arrow-pg
            // sends a zero's scale as 0 (D32).
            Some(|t| crate::numeric::Num::parse(t).map(|n| n.to_binary()))
        } else if *f.datatype() == Type::JSONPATH {
            // jsonpath_send's version byte, which arrow-pg's text of a Utf8 lacks.
            Some(versioned)
        } else if let Some((g, false)) = crate::geo::Geo::of_wire(f.datatype()) {
            Some(crate::geo::encoder(g))
        } else {
            None
        }
    };
    // Arrays of text whose elements arrow-pg would send as text's: numeric[], uuid[], jsonb[]
    // and jsonpath[]. The values' own list type may have lost the mark the plan's has (a
    // constant's cast); the field's type has not.
    let text_list = |i: usize| -> Option<(Type, Encode)> {
        let f = fields
            .get(i)
            .filter(|f| f.format() == FieldFormat::Binary)?;
        if !matches!(batch.column(i).data_type(), DataType::List(item) if *item.data_type() == DataType::Utf8)
        {
            return None;
        }
        let ty = f.datatype();
        if *ty == Type::NUMERIC_ARRAY {
            Some((Type::NUMERIC, |t| {
                crate::numeric::Num::parse(t).map(|n| n.to_binary())
            }))
        } else if *ty == Type::UUID_ARRAY {
            Some((Type::UUID, |t| parse_uuid(t).map(Vec::from)))
        } else if *ty == Type::MACADDR_ARRAY {
            Some((Type::MACADDR, crate::macaddr::bytes))
        } else if *ty == Type::MACADDR8_ARRAY {
            Some((Type::MACADDR8, crate::macaddr::bytes))
        } else if *ty == Type::INET_ARRAY {
            Some((Type::INET, |k| crate::inet::send(k, false)))
        } else if *ty == Type::CIDR_ARRAY {
            Some((Type::CIDR, |k| crate::inet::send(k, true)))
        } else if *ty == Type::BIT_ARRAY {
            Some((Type::BIT, crate::bits::sent))
        } else if *ty == Type::VARBIT_ARRAY {
            Some((Type::VARBIT, crate::bits::sent))
        } else if *ty == Type::JSONB_ARRAY {
            Some((Type::JSONB, versioned))
        } else if *ty == Type::JSONPATH_ARRAY {
            Some((Type::JSONPATH, versioned))
        } else if *ty == Type::XML_ARRAY {
            // xml_send's text, which xml_texts has given its declaration.
            Some((Type::XML, |t| Ok(t.as_bytes().to_vec())))
        } else if *ty == Type::TS_VECTOR_ARRAY {
            Some((Type::TS_VECTOR, |t| {
                crate::tsearch::Tsvector::parse(t).map(|v| v.send())
            }))
        } else if *ty == Type::TSQUERY_ARRAY {
            Some((Type::TSQUERY, |t| {
                crate::tsearch::Tsquery::parse(t).map(|q| q.send())
            }))
        } else if let Some(sub) = crate::range::Sub::of_wire_array(ty) {
            Some((sub.wire(), crate::range::sender(sub)))
        } else if *ty == Type::CHAR_ARRAY {
            Some((Type::CHAR, |t| char_byte(t).map(|b| vec![b as u8])))
        } else if let Some((g, true)) = crate::geo::Geo::of_wire(ty) {
            Some((g.wire(), crate::geo::encoder(g)))
        } else if let Kind::Array(element) = ty.kind()
            && let Kind::Enum(_) = element.kind()
        {
            // enum_send's label, which enum_texts has left.
            Some((element.clone(), |t| Ok(t.as_bytes().to_vec())))
        } else {
            None
        }
    };
    // An oid[]'s elements as oid_send's four bytes, where arrow-pg sends an int8's eight.
    let oid_list = |i: usize| {
        fields
            .get(i)
            .is_some_and(|f| f.format() == FieldFormat::Binary && *f.datatype() == Type::OID_ARRAY)
            && matches!(batch.column(i).data_type(), DataType::List(item) if *item.data_type() == DataType::UInt32)
    };
    // An oid as oid_send's four bytes, where arrow-pg sends a UInt32 as an int8's eight.
    let binary_oid = |i: usize| {
        fields
            .get(i)
            .is_some_and(|f| f.format() == FieldFormat::Binary && *f.datatype() == Type::OID)
            && *batch.column(i).data_type() == DataType::UInt32
    };
    // A timetz as timetz_send's twelve bytes, and a timetz[]'s elements, where arrow-pg would
    // send its Int64 as an int8's eight.
    let timetz = |i: usize, ty: Type| {
        fields
            .get(i)
            .is_some_and(|f| f.format() == FieldFormat::Binary && *f.datatype() == ty)
            && crate::multidim::flat_type(batch.column(i).data_type()) != DataType::Utf8
    };
    let binary_timetz =
        |i: usize| timetz(i, Type::TIMETZ) && *batch.column(i).data_type() == DataType::Int64;
    let timetz_list = |i: usize| {
        timetz(i, Type::TIMETZ_ARRAY) && matches!(batch.column(i).data_type(), DataType::List(_))
    };
    if !(0..batch.num_columns()).any(|i| {
        binary(i).is_some()
            || text_list(i).is_some()
            || binary_oid(i)
            || oid_list(i)
            || binary_timetz(i)
            || timetz_list(i)
    }) {
        return Ok(batch);
    }
    let schema = batch.schema();
    let mut columns = batch.columns().to_vec();
    let mut new_fields: Vec<FieldRef> = schema.fields().iter().cloned().collect();
    for (i, column) in columns.iter_mut().enumerate() {
        let bytes: BinaryArray = if binary_oid(i) {
            (column.as_primitive::<UInt32Type>().iter())
                .map(|v| v.map(u32::to_be_bytes))
                .collect()
        } else if binary_timetz(i) {
            (column.as_primitive::<Int64Type>().iter())
                .map(|v| v.map(crate::timetz::send))
                .collect()
        } else if timetz_list(i) {
            // timetz_out's text carries its zone, which timetz_in reads back in any session.
            let texts = money_lists(column, crate::timetz::format)?;
            let encode: Encode = |t| {
                crate::timetz::parse(t, &Default::default())
                    .map(|k| crate::timetz::send(k).to_vec())
            };
            text_array_send(texts.as_list::<i32>(), &Type::TIMETZ, encode).map_err(refusal)?
        } else if let Some((member, encode)) = text_list(i) {
            text_array_send(column.as_list::<i32>(), &member, encode).map_err(refusal)?
        } else if oid_list(i) {
            let texts = cast(
                column,
                &DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
            )?;
            let encode: Encode = |t| {
                (t.parse::<u32>().map(|oid| oid.to_be_bytes().to_vec()))
                    .map_err(|e| Refusal::new("XX000", e.to_string()))
            };
            text_array_send(texts.as_list::<i32>(), &Type::OID, encode).map_err(refusal)?
        } else if let Some(encode) = binary(i) {
            let text = cast(column, &DataType::Utf8)?;
            text.as_string::<i32>()
                .iter()
                .map(|v| v.map(encode).transpose())
                .collect::<Result<_, _>>()
                .map_err(refusal)?
        } else {
            continue;
        };
        *column = Arc::new(bytes);
        new_fields[i] = Arc::new(Field::new(
            new_fields[i].name(),
            DataType::Binary,
            new_fields[i].is_nullable(),
        ));
    }
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(new_fields)),
        columns,
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;

    // AdjustTimeForTypmod rounds halves up, to 24:00:00 itself.
    #[test]
    fn time_precision_rounds_halves_up() {
        assert_eq!(round_time(86_399_600_000, 0), 86_400_000_000);
        assert_eq!(round_time(36_000_123_456, 3), 36_000_123_000);
        assert_eq!(round_time(36_000_123_500, 3), 36_000_124_000);
    }

    // AdjustIntervalForTypmod: the fields below the type's last are cut, toward zero, and the
    // seconds rounded half away from zero.
    #[test]
    fn interval_typmod_cuts_and_rounds() {
        use datafusion::sql::sqlparser::ast::IntervalFields as F;
        let i = IntervalMonthDayNano::new;
        let v = i(17, 3, 14_706_789_000_000);
        let adjusted =
            |fields, precision| adjust_interval(v, interval_typmod(fields, precision) as i64);
        assert_eq!(adjusted(Some(&F::Year), None).unwrap(), i(12, 0, 0));
        assert_eq!(adjusted(Some(&F::Month), None).unwrap(), i(17, 0, 0));
        assert_eq!(
            adjusted(Some(&F::DayToHour), None).unwrap(),
            i(17, 3, 14_400_000_000_000)
        );
        assert_eq!(
            adjusted(Some(&F::MinuteToSecond), Some(1)).unwrap(),
            i(17, 3, 14_706_800_000_000)
        );
        let negative = i(0, -1, -7_384_567_800_000);
        assert_eq!(
            adjust_interval(negative, interval_typmod(None, Some(2)) as i64).unwrap(),
            i(0, -1, -7_384_570_000_000)
        );
        let infinity = crate::datetime::INTERVAL_INFINITY;
        assert_eq!(
            adjust_interval(infinity, interval_typmod(Some(&F::Year), None) as i64).unwrap(),
            infinity
        );
    }

    #[test]
    fn timestamp_precision_rounds_halves_away_from_2000() {
        let at = |text: &str| {
            chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f")
                .unwrap()
                .and_utc()
                .timestamp_micros()
        };
        assert_eq!(
            round_micros(at("2024-01-01 10:00:00.785"), 2),
            at("2024-01-01 10:00:00.79")
        );
        assert_eq!(
            round_micros(at("1999-12-31 23:59:59.95"), 1),
            at("1999-12-31 23:59:59.9")
        );
        assert_eq!(
            round_micros(at("1969-12-31 23:59:59.5"), 0),
            at("1969-12-31 23:59:59")
        );
        assert_eq!(
            round_micros(at("2000-01-01 00:00:00.5"), 0),
            at("2000-01-01 00:00:01")
        );
    }

    // Postgres's uuid_in: what it reads, and what it refuses.
    #[test]
    fn uuids_read_as_postgres_reads_them() {
        let want = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
        for text in [
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11",
            "{a0eebc99-9c0b4ef8-bb6d6bb9-bd380a11}",
            "a0eebc999c0b4ef8bb6d6bb9bd380a11",
            "a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11",
            "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
        ] {
            assert_eq!(canonical_uuid(text).unwrap(), want, "{text}");
        }
        for text in [
            "",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11-",
            " a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "a0eebc99--9c0b-4ef8-bb6d-6bb9bd380a11",
            "a0e-ebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "g0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
        ] {
            assert_eq!(canonical_uuid(text).unwrap_err().code, "22P02", "{text}");
        }
    }

    // Canonical text orders as Postgres orders uuids, byte by byte.
    #[test]
    fn uuid_text_orders_as_its_bytes() {
        let a = [0x0f; 16];
        let mut b = [0x0f; 16];
        b[15] = 0xa0;
        assert!(uuid_text(&a) < uuid_text(&b));
    }

    #[test]
    fn bytea_reads_as_postgres_reads_it() {
        assert_eq!(parse_bytea("\\x").unwrap(), b"");
        assert_eq!(parse_bytea("\\x00ff 1A\n2b").unwrap(), [0, 255, 0x1a, 0x2b]);
        assert_eq!(parse_bytea("abc").unwrap(), b"abc");
        assert_eq!(parse_bytea("a\\\\b\\001\\377").unwrap(), b"a\\b\x01\xff");
        assert_eq!(parse_bytea("\\x0").unwrap_err().code, "22023");
        assert_eq!(parse_bytea("\\x0g").unwrap_err().code, "22023");
        assert_eq!(parse_bytea("a\\b").unwrap_err().code, "22P02");
        assert_eq!(parse_bytea("\\400").unwrap_err().code, "22P02");
        assert_eq!(bytea_text(&[0, 255, 16]), "\\x00ff10");
    }

    fn array(text: &str) -> Result<Vec<Option<&'static str>>, &'static str> {
        parse_array(text)
            .map(|v| {
                v.into_iter()
                    .map(|e| e.map(|e| &*Box::leak(e.into_boxed_str())))
                    .collect()
            })
            .map_err(|e| e.code)
    }

    // Postgres's array_in for one dimension: quoting, escapes, blanks, NULL.
    #[test]
    fn arrays_read_as_postgres_reads_them() {
        assert_eq!(array("{}"), Ok(vec![]));
        assert_eq!(array("  { }  "), Ok(vec![]));
        assert_eq!(array("{1,2,3}"), Ok(vec![Some("1"), Some("2"), Some("3")]));
        assert_eq!(array("{ a b , c }"), Ok(vec![Some("a b"), Some("c")]));
        assert_eq!(
            array(r#"{"a,b","","x\"y",NULL,"NULL",null}"#),
            Ok(vec![
                Some("a,b"),
                Some(""),
                Some("x\"y"),
                None,
                Some("NULL"),
                None
            ])
        );
        assert_eq!(array(r"{a\,b,c\\d}"), Ok(vec![Some("a,b"), Some("c\\d")]));
        assert_eq!(array(r#"{"a" , "b"}"#), Ok(vec![Some("a"), Some("b")]));
        for bad in [
            "",
            "1,2",
            "{1,2",
            "{1,,2}",
            "{,}",
            "{1}x",
            r#"{"a"b}"#,
            "{a\"b\"}",
        ] {
            assert_eq!(array(bad), Err("22P02"), "{bad}");
        }
        assert_eq!(array("{{1},{2}}"), Err("0A000"));
        assert_eq!(array("[0:1]={1,2}"), Err("0A000"));
    }

    // Postgres's array_in of more dimensions: the elements in row-major order and each
    // dimension's length, none for sub-arrays all empty; sub-arrays of other shapes, or beside
    // elements, malformed (22P02) with its DETAIL; more than 6 dimensions 54000.
    #[test]
    fn multidimensional_arrays_read_as_postgres_reads_them() {
        let read = |text: &str| {
            parse_array_dims(text)
                .map(|(elements, dims)| {
                    let elements: Vec<String> = (elements.into_iter())
                        .map(|e| e.unwrap_or_else(|| "NULL".into()))
                        .collect();
                    (elements.join(","), dims)
                })
                .map_err(|e| (e.code, e.detail.unwrap_or_default()))
        };
        assert_eq!(read("{{1,2},{3,4}}"), Ok(("1,2,3,4".into(), vec![2, 2])));
        assert_eq!(
            read(" { { a , \"b c\" } } "),
            Ok(("a,b c".into(), vec![1, 2]))
        );
        assert_eq!(
            read("{{{1}},{{NULL}}}"),
            Ok(("1,NULL".into(), vec![2, 1, 1]))
        );
        assert_eq!(read("{{},{}}"), Ok((String::new(), vec![])));
        assert_eq!(read("{{{{{{1}}}}}}"), Ok(("1".into(), vec![1; 6])));
        let mismatch = "Multidimensional arrays must have sub-arrays with matching dimensions.";
        for bad in ["{{1,2},{3}}", "{{1},2}", "{1,{2}}", "{{1},{}}", "{{},{1}}"] {
            assert_eq!(read(bad), Err(("22P02", mismatch.into())), "{bad}");
        }
        assert_eq!(
            read("{{1}{2}}"),
            Err(("22P02", "Unexpected \"{\" character.".into()))
        );
        assert_eq!(
            read("{{1}x}"),
            Err(("22P02", "Unexpected array element.".into()))
        );
        assert_eq!(
            read("{{1},}"),
            Err(("22P02", "Unexpected \"}\" character.".into()))
        );
        assert_eq!(
            read("{{1},{2}"),
            Err(("22P02", "Unexpected end of input.".into()))
        );
        assert_eq!(read("{{{{{{{1}}}}}}}"), Err(("54000", String::new())));
    }

    // A column's arrays have its type's dimensions: text of others is refused (0A000), or NULL
    // with `safe`, as an element its type does not read; an empty array fits any.
    #[test]
    fn arrays_from_text_have_the_columns_dimensions() {
        let text: ArrayRef = Arc::new(StringArray::from(vec!["{{1},{2}}", "{}"]));
        let refused =
            arrays_from_text(&text, Element::Int4, false, 1, &Default::default()).unwrap_err();
        assert_eq!(refused.downcast::<Refusal>().unwrap().code, "0A000");
        let safe = arrays_from_text(&text, Element::Int4, true, 1, &Default::default()).unwrap();
        assert!(safe.is_null(0) && safe.is_valid(1));
        let nested = arrays_from_text(&text, Element::Int4, false, 2, &Default::default()).unwrap();
        assert_eq!(crate::multidim::ndims(nested.data_type()), 2);
        assert_eq!(nested.as_list::<i32>().value(0).len(), 2);
        assert_eq!(nested.as_list::<i32>().value(1).len(), 0);
    }

    #[test]
    fn arrays_print_as_postgres_prints_them() {
        let text: ArrayRef = Arc::new(StringArray::from(vec![
            Some(r#"{a,"b c","",NULL,"x\"y","null"}"#),
            None,
            Some("{}"),
        ]));
        let arrays = arrays_from_text(&text, Element::Text, false, 1, &Default::default()).unwrap();
        let printed = arrays_to_text(&arrays).unwrap();
        assert_eq!(
            printed.iter().collect::<Vec<_>>(),
            [Some(r#"{a,"b c","",NULL,"x\"y","null"}"#), None, Some("{}")]
        );
        let ints: ArrayRef = Arc::new(StringArray::from(vec!["{1, 2 ,NULL}"]));
        let ints = arrays_from_text(&ints, Element::Int4, false, 1, &Default::default()).unwrap();
        assert_eq!(arrays_to_text(&ints).unwrap().value(0), "{1,2,NULL}");
        let bad: ArrayRef = Arc::new(StringArray::from(vec!["{1,x}"]));
        let e = arrays_from_text(&bad, Element::Int4, false, 1, &Default::default()).unwrap_err();
        assert_eq!(e.downcast_ref::<Refusal>().unwrap().code, "22P02");
        assert!(
            arrays_from_text(&bad, Element::Int4, true, 1, &Default::default())
                .unwrap()
                .is_null(0)
        );
    }
}
