//! Postgres column types strata can store, and conversions between leaf rows and Arrow.

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::Arc;

use anyhow::{Context, Result};
use bytes::{Bytes, BytesMut};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Date32Array, Decimal128Array,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, IntervalMonthDayNanoArray,
    ListArray, PrimitiveArray, RecordBatch, RecordBatchOptions, StringArray,
    Time64MicrosecondArray, TimestampMicrosecondArray, UInt32Array,
};
use datafusion::arrow::compute::{CastOptions, cast, cast_with_options};
use datafusion::arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Decimal128Type, Field, FieldRef, Float32Type,
    Float64Type, Int16Type, Int32Type, Int64Type, IntervalMonthDayNano, IntervalMonthDayNanoType,
    IntervalUnit, Schema, SchemaRef, Time64MicrosecondType, TimeUnit, TimestampMicrosecondType,
    UInt32Type,
};
use datafusion::common::DFSchema;
use datafusion::common::ScalarValue;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::functions::math;
use datafusion::logical_expr::expr::InList;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::planner::TypePlanner;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    Between, BinaryExpr, Cast, ColumnarValue, Expr, ExprSchemable, GroupingSet, LogicalPlan,
    Operator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TryCast,
    Values, WriteOp, lit,
};
use datafusion::optimizer::analyzer::AnalyzerRule;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use datafusion::sql::sqlparser::ast::{
    CastKind, CharacterLength, DataType as SqlType, ExactNumberInfo, Expr as SqlExpr, Statement,
    TimezoneInfo, Value, ValueWithSpan, visit_expressions_mut,
};
use datafusion_pg_catalog::pg_catalog::oid_type_planner::PgOidTypePlanner;
use rust_decimal::Decimal;
use tokio_postgres::Row;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type};

use crate::server::Refusal;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PgType {
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Text,
    /// varchar(len), as text: Postgres's type only, which clients and pg_typeof see; the leaves
    /// enforce the length.
    Varchar {
        len: Option<u32>,
    },
    /// char(len), bpchar without one: text padded with spaces to its length, as Postgres stores
    /// it, so that concat, octet_length and LIKE see the spaces as the leaves do; compared,
    /// grouped and hashed without its trailing spaces (bpchar.rs).
    Bpchar {
        len: Option<u32>,
    },
    /// Postgres's identifier type, as text marked so: at most 63 bytes (NAMEDATALEN - 1), longer
    /// text cut there; compared as text is, bytewise, as name's C collation is.
    Name,
    Bool,
    Date,
    Timestamp,
    TimestampTz,
    /// µs since midnight, up to 24:00:00 itself, as Postgres's.
    Time,
    /// Months, days and µs (as nanoseconds), Postgres's three fields; its infinities with every
    /// field at its end (datetime.rs INTERVAL_INFINITY). Segments hold it as 16 bytes: Parquet
    /// has no such type (storage.rs).
    Interval,
    /// numeric(precision, scale), as Arrow's Decimal128 of the same precision and scale.
    Numeric {
        precision: u8,
        scale: u8,
    },
    /// jsonb on the leaves, its text in DataFusion and segments: the leaves normalize every value
    /// they store, so all text strata reads is Postgres's output form (D35).
    Jsonb,
    /// pgvector's vector(dims) on the leaves, List<Float32> in DataFusion and segments (D47).
    Vector {
        dims: u16,
    },
    /// numeric without a precision, or with more than 28 digits: its text as Postgres prints it,
    /// marked as numeric (numeric.rs, D69). `typmod`: numeric(precision, scale).
    NumericText {
        typmod: Option<(u16, u16)>,
    },
    /// Its canonical text, marked as uuid (pgtypes.rs).
    Uuid,
    /// Its text as written, marked as json: Postgres keeps it so.
    Json,
    /// Its text as jsonpath_out prints it, marked as jsonpath (jsonpath.rs).
    Jsonpath,
    /// Binary.
    Bytea,
    /// Postgres's unsigned 32-bit oid, as UInt32 marked so: ordered as Postgres orders it. The
    /// catalog's oid columns are datafusion-pg-catalog's Int32 (pg.oid_alias), whose values are
    /// all below 2^31; the two meet as Int64.
    Oid,
    /// `"char"`: one byte, as Utf8 of the char of that byte's value (U+0000 to U+00FF), so that
    /// text orders as the bytes do; written as Postgres writes it, `\ooo` past 127.
    Char,
    /// macaddr and macaddr8: their canonical text (macaddr_out's, macaddr8_out's), marked so
    /// (macaddr.rs).
    Macaddr,
    Macaddr8,
    /// bit(n) and bit varying(n): their text of 0s and 1s (bit_out's), marked so (bits.rs). `len`
    /// is the type modifier: none for a bit of any length (`B'101'`'s), and a varbit without one.
    Bit {
        len: Option<u32>,
    },
    Varbit {
        len: Option<u32>,
    },
    /// money: its cents as Int64, marked so (money.rs), ordered and compared as the integer.
    Money,
    /// timetz: a time of day and its zone as one Int64, marked so (timetz.rs), whose integer
    /// order is timetz_cmp's.
    Timetz,
    /// xml: the text a client wrote, marked so, which xml_in checked (xml.rs); xml_out rewrites
    /// its XML declaration as clients read it.
    Xml,
    /// point, lseg, line, box, path, polygon and circle: their text as Postgres writes it with
    /// extra_float_digits 1, marked so (geo.rs).
    Geo(crate::geo::Geo),
    /// inet and cidr: their sort key (inet.rs), marked so, whose text order is network_cmp's;
    /// written as inet_out and cidr_out write them.
    Inet,
    Cidr,
    /// tsvector and tsquery: their text as tsvectorout and tsqueryout print it, marked so
    /// (tsearch.rs). A vector's text is canonical: tsvectorin sorts and merges its lexemes.
    Tsvector,
    Tsquery,
    /// The built-in ranges: range_out's text in ISO and UTC, marked so (range.rs).
    Range(crate::range::Sub),
    /// A user's enum, by its pg_type oid: `key label` as Utf8 marked so (enums.rs), its order key
    /// first, so that text's order is enumsortorder's. Below the scans (leaves, segments,
    /// workers) only the key is kept, which RENAME VALUE does not change.
    Enum {
        oid: u32,
    },
    /// A user's composite, by its pg_type oid: an Arrow struct of its attributes, marked so
    /// (composite.rs). The leaves hold it as their composite type `composite <oid>`.
    Composite {
        oid: u32,
    },
    /// An array of the dimensions its column declares (`int[][]`, 1 to 6), as that many nested
    /// Arrow Lists of the element's type (multidim.rs). Postgres's array type holds any
    /// dimensions in a column; strata's column holds its own.
    Array(Element, u8),
    /// An oid alias type: the oid as Int32 marked as a `::regclass` cast's value is
    /// (pg.oid_alias, pg.reg_type), so that names are read and printed by strata's catalog
    /// (relations.rs reg_names, RegText). The leaves hold the oid in a domain over oid
    /// (cluster.rs LEAF_SCHEMA): their own regclass would name their catalog's objects.
    Reg(Reg),
}

/// The oid alias types a column can have: those whose names strata reads and prints.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reg {
    Class,
    Type,
    Proc,
    Namespace,
    Role,
    Config,
    Dictionary,
}

impl Reg {
    pub const ALL: [Self; 7] = [
        Self::Class,
        Self::Type,
        Self::Proc,
        Self::Namespace,
        Self::Role,
        Self::Config,
        Self::Dictionary,
    ];

    /// The type's name, pg_type's typname and the leaves' domain's.
    pub fn name(self) -> &'static str {
        match self {
            Self::Class => "regclass",
            Self::Type => "regtype",
            Self::Proc => "regproc",
            Self::Namespace => "regnamespace",
            Self::Role => "regrole",
            Self::Config => "regconfig",
            Self::Dictionary => "regdictionary",
        }
    }

    pub fn of(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|r| r.name() == name)
    }

    pub fn pg_type(self) -> Type {
        match self {
            Self::Class => Type::REGCLASS,
            Self::Type => Type::REGTYPE,
            Self::Proc => Type::REGPROC,
            Self::Namespace => Type::REGNAMESPACE,
            Self::Role => Type::REGROLE,
            Self::Config => Type::REGCONFIG,
            Self::Dictionary => Type::REGDICTIONARY,
        }
    }
}

/// The element types of the arrays strata stores. real's list is marked on its item: an unmarked
/// List<Float32> is vector's (vector.rs).
/// varchar(n)[] and char(n)[] are lists of text marked on the list's field, as their elements are
/// (pgtypes::mark), so that a type that loses the mark is a text[], not one DataFusion refuses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Element {
    Int2,
    Int4,
    Int8,
    /// real: a list of Float32 marked on its item (utils::float4_item), apart from vector's.
    Float4,
    Float8,
    Text,
    Varchar {
        len: Option<u32>,
    },
    Bpchar {
        len: Option<u32>,
    },
    Name,
    Bool,
    Date,
    Timestamp,
    TimestampTz,
    Time,
    Interval,
    Bytea,
    Numeric {
        precision: u8,
        scale: u8,
    },
    /// numeric without a precision, or past a Decimal128's: its text (PgType::NumericText).
    NumericText {
        typmod: Option<(u16, u16)>,
    },
    /// json, jsonb, uuid and jsonpath: their text, marked on the list's field as varchar(n)[]'s.
    Json,
    Jsonb,
    Uuid,
    Jsonpath,
    /// oid and `"char"`: UInt32's and text's lists, marked on the list's field as json[]'s.
    Oid,
    Char,
    /// macaddr and macaddr8: text's lists, marked on the list's field as uuid[]'s.
    Macaddr,
    Macaddr8,
    /// bit(n) and bit varying(n): text's lists, marked on the list's field as macaddr[]'s.
    Bit {
        len: Option<u32>,
    },
    Varbit {
        len: Option<u32>,
    },
    /// money: Int64's lists, marked on the list's field as oid[]'s.
    Money,
    /// timetz: Int64's lists, marked on the list's field as money[]'s.
    Timetz,
    /// xml: text's lists, marked on the list's field as json[]'s.
    Xml,
    /// The geometric types: text's lists, marked on the list's field as xml[]'s.
    Geo(crate::geo::Geo),
    /// inet and cidr: their keys' lists, marked on the list's field as macaddr[]'s.
    Inet,
    Cidr,
    /// A user's enum: text's lists, marked on the list's field as xml[]'s.
    Enum {
        oid: u32,
    },
    /// tsvector and tsquery: text's lists, as their columns' text (a tsquery's stored form).
    Tsvector,
    Tsquery,
    /// The built-in ranges: text's lists, as their columns' text.
    Range(crate::range::Sub),
}

impl Element {
    pub fn of(ty: PgType) -> Option<Self> {
        Some(match ty {
            PgType::Int2 => Self::Int2,
            PgType::Int4 => Self::Int4,
            PgType::Int8 => Self::Int8,
            PgType::Float4 => Self::Float4,
            PgType::Float8 => Self::Float8,
            PgType::Text => Self::Text,
            PgType::Varchar { len } => Self::Varchar { len },
            PgType::Bpchar { len } => Self::Bpchar { len },
            PgType::Name => Self::Name,
            PgType::Bool => Self::Bool,
            PgType::Date => Self::Date,
            PgType::Timestamp => Self::Timestamp,
            PgType::TimestampTz => Self::TimestampTz,
            PgType::Time => Self::Time,
            PgType::Interval => Self::Interval,
            PgType::Bytea => Self::Bytea,
            PgType::Numeric { precision, scale } => Self::Numeric { precision, scale },
            PgType::NumericText { typmod } => Self::NumericText { typmod },
            PgType::Json => Self::Json,
            PgType::Jsonb => Self::Jsonb,
            PgType::Uuid => Self::Uuid,
            PgType::Jsonpath => Self::Jsonpath,
            PgType::Oid => Self::Oid,
            PgType::Char => Self::Char,
            PgType::Macaddr => Self::Macaddr,
            PgType::Macaddr8 => Self::Macaddr8,
            PgType::Bit { len } => Self::Bit { len },
            PgType::Varbit { len } => Self::Varbit { len },
            PgType::Money => Self::Money,
            PgType::Timetz => Self::Timetz,
            PgType::Xml => Self::Xml,
            PgType::Geo(g) => Self::Geo(g),
            PgType::Inet => Self::Inet,
            PgType::Cidr => Self::Cidr,
            PgType::Enum { oid } => Self::Enum { oid },
            PgType::Tsvector => Self::Tsvector,
            PgType::Tsquery => Self::Tsquery,
            PgType::Range(sub) => Self::Range(sub),
            _ => return None,
        })
    }

    /// The name Postgres's messages give the type, as format_type writes it.
    pub fn display(self) -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed(match self {
            Self::Int2 => "smallint",
            Self::Int4 => "integer",
            Self::Int8 => "bigint",
            Self::Float4 => "real",
            Self::Float8 => "double precision",
            Self::Text => "text",
            Self::Varchar { .. } => "character varying",
            Self::Bpchar { .. } => "character",
            Self::Name => "name",
            Self::Bool => "boolean",
            Self::Date => "date",
            Self::Timestamp => "timestamp without time zone",
            Self::TimestampTz => "timestamp with time zone",
            Self::Time => "time without time zone",
            Self::Interval => "interval",
            Self::Bytea => "bytea",
            Self::Numeric { .. } | Self::NumericText { .. } => "numeric",
            Self::Json => "json",
            Self::Jsonb => "jsonb",
            Self::Uuid => "uuid",
            Self::Jsonpath => "jsonpath",
            Self::Oid => "oid",
            Self::Char => "\"char\"",
            Self::Macaddr => "macaddr",
            Self::Macaddr8 => "macaddr8",
            Self::Bit { .. } => "bit",
            Self::Varbit { .. } => "bit varying",
            Self::Money => "money",
            Self::Timetz => "time with time zone",
            Self::Xml => "xml",
            Self::Geo(g) => g.name(),
            Self::Inet => "inet",
            Self::Cidr => "cidr",
            Self::Enum { oid } => return crate::enums::type_name(oid).into(),
            Self::Tsvector => "tsvector",
            Self::Tsquery => "tsquery",
            Self::Range(sub) => sub.name(),
        })
    }

    pub fn ty(self) -> PgType {
        match self {
            Self::Int2 => PgType::Int2,
            Self::Int4 => PgType::Int4,
            Self::Int8 => PgType::Int8,
            Self::Float4 => PgType::Float4,
            Self::Float8 => PgType::Float8,
            Self::Text => PgType::Text,
            Self::Varchar { len } => PgType::Varchar { len },
            Self::Bpchar { len } => PgType::Bpchar { len },
            Self::Name => PgType::Name,
            Self::Bool => PgType::Bool,
            Self::Date => PgType::Date,
            Self::Timestamp => PgType::Timestamp,
            Self::TimestampTz => PgType::TimestampTz,
            Self::Time => PgType::Time,
            Self::Interval => PgType::Interval,
            Self::Bytea => PgType::Bytea,
            Self::Numeric { precision, scale } => PgType::Numeric { precision, scale },
            Self::NumericText { typmod } => PgType::NumericText { typmod },
            Self::Json => PgType::Json,
            Self::Jsonb => PgType::Jsonb,
            Self::Uuid => PgType::Uuid,
            Self::Jsonpath => PgType::Jsonpath,
            Self::Oid => PgType::Oid,
            Self::Char => PgType::Char,
            Self::Macaddr => PgType::Macaddr,
            Self::Macaddr8 => PgType::Macaddr8,
            Self::Bit { len } => PgType::Bit { len },
            Self::Varbit { len } => PgType::Varbit { len },
            Self::Money => PgType::Money,
            Self::Timetz => PgType::Timetz,
            Self::Xml => PgType::Xml,
            Self::Geo(g) => PgType::Geo(g),
            Self::Inet => PgType::Inet,
            Self::Cidr => PgType::Cidr,
            Self::Enum { oid } => PgType::Enum { oid },
            Self::Tsvector => PgType::Tsvector,
            Self::Tsquery => PgType::Tsquery,
            Self::Range(sub) => PgType::Range(sub),
        }
    }
}

/// The largest numeric precision held as Decimal128: values reach clients through rust_decimal
/// (arrow-pg), whose 96 bits hold every number of 28 digits and not every one of 29. Past it,
/// numeric is NumericText.
pub const NUMERIC_MAX_PRECISION: u8 = 28;
/// Postgres's NUMERIC_MAX_PRECISION.
pub const NUMERIC_TEXT_MAX_PRECISION: u16 = 1000;

impl PgType {
    /// Maps a `pg_type.typname`, or for numeric and vector its `format_type`, as `numeric(10,2)`
    /// and `vector(3)`; `None`
    /// means strata cannot store the type.
    pub fn from_typname(name: &str) -> Option<Self> {
        // pg_type's `_int4`, or format_type's `numeric(10,2)[]` and the name `name` gives: a
        // dimension for each `[]` (`int4[][]`), and read_definition's `_int4[]` of attndims 2.
        let (mut element, mut ndims) = (name, 0);
        while let Some(rest) = element.strip_suffix("[]") {
            (element, ndims) = (rest, ndims + 1);
        }
        if let Some(rest) = element.strip_prefix('_') {
            (element, ndims) = (rest, ndims + 1);
        }
        if ndims > 0 {
            let ndims = u8::try_from(ndims)
                .ok()
                .filter(|&n| n <= crate::pgtypes::MAX_DIMS)?;
            return Element::of(Self::from_typname(element)?).map(|e| Self::Array(e, ndims));
        }
        if let Some(modifiers) = name
            .strip_prefix("numeric(")
            .and_then(|m| m.strip_suffix(')'))
        {
            let (precision, scale) = modifiers.split_once(',')?;
            // A negative scale (Postgres 15) does not parse as unsigned.
            let (precision, scale): (u16, u16) = (precision.parse().ok()?, scale.parse().ok()?);
            if !(1..=NUMERIC_TEXT_MAX_PRECISION).contains(&precision) || scale > precision {
                return None;
            }
            return Some(match u8::try_from(precision) {
                Ok(p) if p <= NUMERIC_MAX_PRECISION => Self::Numeric {
                    precision: p,
                    scale: scale as u8,
                },
                _ => Self::NumericText {
                    typmod: Some((precision, scale)),
                },
            });
        }
        if let Some(len) = name
            .strip_prefix("varchar(")
            .and_then(|m| m.strip_suffix(')'))
        {
            let len: u32 = len.parse().ok()?;
            return (len >= 1).then_some(Self::Varchar { len: Some(len) });
        }
        if let Some(len) = name
            .strip_prefix("bpchar(")
            .and_then(|m| m.strip_suffix(')'))
        {
            let len: u32 = len.parse().ok()?;
            return (len >= 1).then_some(Self::Bpchar { len: Some(len) });
        }
        // bit(n) and varbit(n), as name() writes them; Postgres's longest, VARBITMAXLEN.
        for (prefix, varying) in [("bit(", false), ("varbit(", true)] {
            if let Some(len) = name.strip_prefix(prefix).and_then(|m| m.strip_suffix(')')) {
                let len: u32 = len.parse().ok().filter(|n| (1..=0x7ff_fff8).contains(n))?;
                return Some(match varying {
                    true => Self::Varbit { len: Some(len) },
                    false => Self::Bit { len: Some(len) },
                });
            }
        }
        if let Some(oid) = crate::enums::leaf_oid(name) {
            return Some(Self::Enum { oid });
        }
        if let Some(oid) = crate::composite::leaf_oid(name) {
            return Some(Self::Composite { oid });
        }
        if let Some(dims) = name
            .strip_prefix("vector(")
            .and_then(|m| m.strip_suffix(')'))
        {
            let dims: u16 = dims.parse().ok()?;
            let valid = (1..=crate::vector::MAX_DIM).contains(&usize::from(dims));
            return valid.then_some(Self::Vector { dims });
        }
        Some(match name {
            "int2" => Self::Int2,
            "int4" => Self::Int4,
            "int8" => Self::Int8,
            "float4" => Self::Float4,
            "float8" => Self::Float8,
            "text" => Self::Text,
            "varchar" => Self::Varchar { len: None },
            "bpchar" => Self::Bpchar { len: None },
            "name" => Self::Name,
            "bool" => Self::Bool,
            "date" => Self::Date,
            "timestamp" => Self::Timestamp,
            "timestamptz" => Self::TimestampTz,
            "time" => Self::Time,
            "interval" => Self::Interval,
            "jsonb" => Self::Jsonb,
            "uuid" => Self::Uuid,
            "json" => Self::Json,
            "jsonpath" => Self::Jsonpath,
            "bytea" => Self::Bytea,
            "oid" => Self::Oid,
            "macaddr" => Self::Macaddr,
            "macaddr8" => Self::Macaddr8,
            "bit" => Self::Bit { len: None },
            "varbit" => Self::Varbit { len: None },
            "money" => Self::Money,
            "timetz" => Self::Timetz,
            "xml" => Self::Xml,
            "inet" => Self::Inet,
            "cidr" => Self::Cidr,
            "tsvector" => Self::Tsvector,
            "tsquery" => Self::Tsquery,
            name if let Some(reg) = Reg::of(name) => Self::Reg(reg),
            name if let Some(sub) = crate::range::Sub::of(name) => Self::Range(sub),
            // pg_type's typname, and format_type's (and name's) quoted one.
            "char" | "\"char\"" => Self::Char,
            "numeric" => Self::NumericText { typmod: None },
            name if let Some(g) = crate::geo::Geo::of(name) => Self::Geo(g),
            _ => return None,
        })
    }

    /// Canonical typname stored in meta, and a type Postgres reads; `from_typname` accepts it back.
    pub fn name(self) -> String {
        match self {
            Self::Int2 => "int2",
            Self::Int4 => "int4",
            Self::Int8 => "int8",
            Self::Float4 => "float4",
            Self::Float8 => "float8",
            Self::Text => "text",
            Self::Varchar { len: None } => "varchar",
            Self::Varchar { len: Some(len) } => return format!("varchar({len})"),
            Self::Bpchar { len: None } => "bpchar",
            Self::Bpchar { len: Some(len) } => return format!("bpchar({len})"),
            Self::Name => "name",
            Self::Bool => "bool",
            Self::Date => "date",
            Self::Timestamp => "timestamp",
            Self::TimestampTz => "timestamptz",
            Self::Time => "time",
            Self::Interval => "interval",
            Self::Jsonb => "jsonb",
            Self::Uuid => "uuid",
            Self::Json => "json",
            Self::Jsonpath => "jsonpath",
            Self::Bytea => "bytea",
            Self::Oid => "oid",
            Self::Macaddr => "macaddr",
            Self::Macaddr8 => "macaddr8",
            Self::Bit { len: None } => "bit",
            Self::Bit { len: Some(len) } => return format!("bit({len})"),
            Self::Varbit { len: None } => "varbit",
            Self::Varbit { len: Some(len) } => return format!("varbit({len})"),
            Self::Money => "money",
            Self::Timetz => "timetz",
            Self::Xml => "xml",
            Self::Geo(g) => g.name(),
            Self::Inet => "inet",
            Self::Cidr => "cidr",
            Self::Tsvector => "tsvector",
            Self::Tsquery => "tsquery",
            Self::Range(sub) => sub.name(),
            Self::Reg(reg) => reg.name(),
            // Quoted, as Postgres reads it: `char` is character(1).
            Self::Char => "\"char\"",
            Self::Numeric { precision, scale } => return format!("numeric({precision},{scale})"),
            Self::NumericText { typmod: None } => "numeric",
            Self::NumericText {
                typmod: Some((precision, scale)),
            } => return format!("numeric({precision},{scale})"),
            Self::Vector { dims } => return format!("vector({dims})"),
            // Quoted: the leaves' name of the type, which has a space.
            Self::Enum { oid } => return format!("\"{}\"", crate::udt::leaf_name(oid.into())),
            Self::Composite { oid } => {
                return format!("\"{}\"", crate::composite::leaf_name(oid.into()));
            }
            Self::Array(element, ndims) => {
                return format!("{}{}", element.ty().name(), "[]".repeat(usize::from(ndims)));
            }
        }
        .to_owned()
    }

    /// The refusal of a column whose type `from_typname` did not map.
    pub fn unsupported(column: &str, typname: &str) -> Refusal {
        let hint = if typname.starts_with("numeric") {
            format!(
                "; give numeric a precision of 1 to {NUMERIC_TEXT_MAX_PRECISION} and a scale of 0 \
                 to the precision, or none"
            )
        } else if typname.starts_with('_') || typname.ends_with("[]") {
            "; arrays of int2, int4, int8, float4, float8, numeric, text, varchar, char, name, bool, \
             date, timestamp, timestamptz, time, interval, bytea, json, jsonb, uuid, jsonpath, \
             oid, \"char\", macaddr, macaddr8, bit, varbit, xml, inet, cidr, the geometric \
             types and the ranges are supported"
                .to_owned()
        } else if typname == "vector" {
            "; give vector its dimensions, as vector(3)".to_owned()
        } else {
            String::new()
        };
        Refusal::unsupported(format!(
            "column {column}: type {typname} is not supported{hint}"
        ))
    }

    /// The type CREATE TABLE AS gives a column of the query's `field`, as Postgres would; None
    /// for one strata cannot store, or a vector, whose dimensions the query does not tell.
    pub fn of_field(field: &Field) -> Option<Self> {
        Some(match field.data_type() {
            // Its cents, an Int64 marked so.
            _ if crate::pgtypes::is_money(field) => Self::Money,
            _ if crate::pgtypes::is_timetz(field) => Self::Timetz,
            DataType::Int16 => Self::Int2,
            DataType::Int32 => Self::Int4,
            DataType::Int64 => Self::Int8,
            DataType::Float32 => Self::Float4,
            DataType::Float64 => Self::Float8,
            _ if crate::json::is_jsonb(field) => Self::Jsonb,
            _ if crate::pgtypes::is_uuid(field) => Self::Uuid,
            _ if crate::pgtypes::is_macaddr(field) => Self::Macaddr,
            _ if crate::pgtypes::is_macaddr8(field) => Self::Macaddr8,
            _ if crate::pgtypes::is_inet(field) => Self::Inet,
            _ if crate::pgtypes::is_cidr(field) => Self::Cidr,
            _ if let Some((len, varying)) = crate::pgtypes::bit_len(field) => match varying {
                true => Self::Varbit { len },
                false => Self::Bit { len },
            },
            _ if crate::pgtypes::is_json(field) => Self::Json,
            _ if crate::pgtypes::is_xml(field) => Self::Xml,
            _ if let Some(g) = crate::pgtypes::geo(field) => Self::Geo(g),
            _ if crate::pgtypes::is_tsvector(field) => Self::Tsvector,
            _ if crate::pgtypes::is_tsquery(field) => Self::Tsquery,
            _ if let Some(sub) = crate::pgtypes::range(field) => Self::Range(sub),
            _ if let Some(oid) = crate::enums::of_field(field) => Self::Enum { oid },
            _ if let Some(oid) = crate::composite::of_field(field) => Self::Composite { oid },
            _ if crate::pgtypes::is_jsonpath(field) => Self::Jsonpath,
            _ if let Some(typmod) = crate::pgtypes::numeric_typmod(field) => {
                Self::NumericText { typmod }
            }
            _ if let Some(len) = crate::pgtypes::varchar_len(field) => Self::Varchar { len },
            _ if let Some(len) = crate::pgtypes::bpchar_len(field) => Self::Bpchar { len },
            _ if crate::pgtypes::is_name(field) => Self::Name,
            _ if crate::pgtypes::is_oid(field) => Self::Oid,
            _ if crate::pgcatalog::is_char(field) => Self::Char,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => Self::Bytea,
            _ if let Some(element) = crate::pgtypes::string_list(field) => Self::Array(element, 1),
            DataType::List(_) if !crate::vector::is_vector(field.data_type()) => {
                let ndims = u8::try_from(crate::multidim::ndims(field.data_type())).ok()?;
                // A json[]'s, jsonb[]'s, uuid[]'s or jsonpath[]'s elements are text, marked on
                // the list.
                if let Some(element) = crate::pgtypes::typed_list(field) {
                    return Some(Self::Array(element, ndims));
                }
                let flat = crate::multidim::flat_field(&Arc::new(field.clone()));
                let DataType::List(item) = flat.data_type() else {
                    unreachable!("a list's flat field is a list");
                };
                Self::Array(Element::of(Self::of_field(item)?)?, ndims)
            }
            // A NULL with no type to take is text in Postgres.
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {
                Self::Text
            }
            DataType::Boolean => Self::Bool,
            DataType::Date32 => Self::Date,
            DataType::Timestamp(_, None) => Self::Timestamp,
            DataType::Timestamp(_, Some(_)) => Self::TimestampTz,
            DataType::Time64(_) | DataType::Time32(_) => Self::Time,
            DataType::Interval(IntervalUnit::MonthDayNano) => Self::Interval,
            &DataType::Decimal128(precision, scale)
                if precision <= NUMERIC_MAX_PRECISION && scale >= 0 =>
            {
                Self::Numeric {
                    precision,
                    scale: scale as u8,
                }
            }
            _ => return None,
        })
    }

    pub fn arrow(self) -> DataType {
        match self {
            Self::Int2 => DataType::Int16,
            Self::Int4 | Self::Reg(_) => DataType::Int32,
            Self::Int8 | Self::Money | Self::Timetz => DataType::Int64,
            Self::Float4 => DataType::Float32,
            Self::Float8 => DataType::Float64,
            Self::Text
            | Self::Varchar { .. }
            | Self::Bpchar { .. }
            | Self::Name
            | Self::Jsonb
            | Self::Uuid
            | Self::Json
            | Self::Jsonpath
            | Self::Char
            | Self::Macaddr
            | Self::Macaddr8
            | Self::Bit { .. }
            | Self::Varbit { .. }
            | Self::Xml
            | Self::Geo(_)
            | Self::Inet
            | Self::Cidr
            | Self::Tsvector
            | Self::Tsquery
            | Self::Range(_)
            | Self::Enum { .. }
            | Self::NumericText { .. } => DataType::Utf8,
            Self::Bytea => DataType::Binary,
            Self::Composite { oid } => crate::composite::data_type(oid),
            Self::Oid => DataType::UInt32,
            // numeric's text is marked on the element field, which the list type carries where
            // a plan's schema drops a column's own marks (pgtypes::is_numeric_list).
            Self::Array(element, ndims) => crate::multidim::nested_type(
                &DataType::List(Arc::new(match element.ty() {
                    ty @ Self::NumericText { .. } => ty.field("item", true),
                    Self::Float4 => datafusion::sql::utils::float4_item().as_ref().clone(),
                    ty => Field::new_list_field(ty.arrow(), true),
                })),
                usize::from(ndims),
            ),
            Self::Bool => DataType::Boolean,
            Self::Date => DataType::Date32,
            Self::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
            Self::TimestampTz => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Self::Time => DataType::Time64(TimeUnit::Microsecond),
            Self::Interval => DataType::Interval(IntervalUnit::MonthDayNano),
            Self::Numeric { precision, scale } => DataType::Decimal128(precision, scale as i8),
            Self::Vector { .. } => crate::vector::data_type(),
        }
    }

    /// Type used to encode values for binary COPY.
    pub fn wire(self) -> Type {
        match self {
            Self::Int2 => Type::INT2,
            Self::Int4 => Type::INT4,
            Self::Int8 => Type::INT8,
            Self::Float4 => Type::FLOAT4,
            Self::Float8 => Type::FLOAT8,
            Self::Text => Type::TEXT,
            Self::Varchar { .. } => Type::VARCHAR,
            Self::Bpchar { .. } => Type::BPCHAR,
            Self::Name => Type::NAME,
            Self::Bool => Type::BOOL,
            Self::Date => Type::DATE,
            Self::Timestamp => Type::TIMESTAMP,
            Self::TimestampTz => Type::TIMESTAMPTZ,
            Self::Time => Type::TIME,
            Self::Interval => Type::INTERVAL,
            Self::Numeric { .. } | Self::NumericText { .. } => Type::NUMERIC,
            Self::Jsonb => Type::JSONB,
            Self::Vector { .. } => crate::vector::PG_TYPE.clone(),
            Self::Uuid => Type::UUID,
            Self::Json => Type::JSON,
            Self::Jsonpath => Type::JSONPATH,
            Self::Bytea => Type::BYTEA,
            // The leaves' domain over oid, and a client's binary value of the type.
            Self::Oid | Self::Reg(_) => Type::OID,
            Self::Char => Type::CHAR,
            Self::Macaddr => Type::MACADDR,
            Self::Macaddr8 => Type::MACADDR8,
            Self::Bit { .. } => Type::BIT,
            Self::Varbit { .. } => Type::VARBIT,
            Self::Money => Type::MONEY,
            Self::Timetz => Type::TIMETZ,
            Self::Xml => Type::XML,
            Self::Geo(g) => g.wire(),
            Self::Inet => Type::INET,
            Self::Cidr => Type::CIDR,
            Self::Tsvector => Type::TS_VECTOR,
            Self::Tsquery => Type::TSQUERY,
            Self::Range(sub) => sub.wire(),
            // The leaves' domain over text holds its key, which goes as text.
            Self::Enum { .. } => Type::TEXT,
            Self::Composite { oid } => crate::composite::wire_type(oid),
            Self::Array(element, _) => match element {
                Element::Int2 => Type::INT2_ARRAY,
                Element::Int4 => Type::INT4_ARRAY,
                Element::Int8 => Type::INT8_ARRAY,
                Element::Float4 => Type::FLOAT4_ARRAY,
                Element::Float8 => Type::FLOAT8_ARRAY,
                Element::Text => Type::TEXT_ARRAY,
                Element::Varchar { .. } => Type::VARCHAR_ARRAY,
                Element::Bpchar { .. } => Type::BPCHAR_ARRAY,
                Element::Name => Type::NAME_ARRAY,
                Element::Bool => Type::BOOL_ARRAY,
                Element::Date => Type::DATE_ARRAY,
                Element::Timestamp => Type::TIMESTAMP_ARRAY,
                Element::TimestampTz => Type::TIMESTAMPTZ_ARRAY,
                Element::Time => Type::TIME_ARRAY,
                Element::Interval => Type::INTERVAL_ARRAY,
                Element::Bytea => Type::BYTEA_ARRAY,
                Element::Numeric { .. } | Element::NumericText { .. } => Type::NUMERIC_ARRAY,
                Element::Json => Type::JSON_ARRAY,
                Element::Jsonb => Type::JSONB_ARRAY,
                Element::Uuid => Type::UUID_ARRAY,
                Element::Jsonpath => Type::JSONPATH_ARRAY,
                Element::Oid => Type::OID_ARRAY,
                Element::Char => Type::CHAR_ARRAY,
                Element::Macaddr => Type::MACADDR_ARRAY,
                Element::Macaddr8 => Type::MACADDR8_ARRAY,
                Element::Bit { .. } => Type::BIT_ARRAY,
                Element::Varbit { .. } => Type::VARBIT_ARRAY,
                Element::Money => Type::MONEY_ARRAY,
                Element::Timetz => Type::TIMETZ_ARRAY,
                Element::Xml => Type::XML_ARRAY,
                Element::Geo(g) => g.wire_array(),
                Element::Inet => Type::INET_ARRAY,
                Element::Cidr => Type::CIDR_ARRAY,
                Element::Enum { .. } => Type::TEXT_ARRAY,
                Element::Tsvector => Type::TS_VECTOR_ARRAY,
                Element::Tsquery => Type::TSQUERY_ARRAY,
                Element::Range(sub) => sub.wire_array(),
            },
        }
    }

    /// The column as a field of a table's schema: jsonb, uuid and json marked as theirs.
    pub fn field(self, name: &str, nullable: bool) -> Field {
        let field = Field::new(name, self.arrow(), nullable);
        match self {
            // Arrow's JSON extension type: the json functions mark what they return so, and
            // clients get jsonb for either (server::pg_fields).
            Self::Jsonb => field.with_metadata(datafusion_functions_json::json_field_metadata()),
            // The catalog's mark, which clients are told `"char"` by (pgcatalog::wire_type).
            Self::Char => crate::pgcatalog::char_field(name).with_nullable(nullable),
            Self::Reg(reg) => {
                use datafusion_pg_catalog::pg_catalog::oid_field::{OID_ALIAS_KEY, REG_TYPE_KEY};
                field.with_metadata(HashMap::from([
                    (OID_ALIAS_KEY.to_owned(), reg.name().to_owned()),
                    (REG_TYPE_KEY.to_owned(), reg.name().to_owned()),
                ]))
            }
            ty => crate::pgtypes::mark(field, ty),
        }
    }

    /// Whether the leaves evaluate expressions on the column otherwise than DataFusion, so that
    /// none that reads it runs there: jsonb, which they compare as jsonb, DataFusion as text
    /// (D35); json, jsonpath and xml, which have no equality (and xml's text the leaves send
    /// without its declaration); arrays, whose functions DataFusion names otherwise; numeric's
    /// text, which strata computes with functions the leaves lack (numeric.rs); the geometric
    /// types, whose operators strata computes (geo.rs), not DataFusion's on their text; an enum,
    /// whose leaves and segments hold its keys, and DataFusion `key label` (enums.rs); an oid
    /// alias type, whose names are strata's catalog's.
    pub fn aggregator_only(self) -> bool {
        matches!(
            self,
            Self::Jsonb
                | Self::Enum { .. }
                | Self::Composite { .. }
                | Self::Json
                | Self::Jsonpath
                | Self::Xml
                | Self::Geo(_)
                | Self::Array(..)
                | Self::NumericText { .. }
                | Self::Reg(_)
        )
    }

    /// Only types whose values hash identically on the write path and the pruning path. Floats
    /// cannot: -0 and 0, or the NaNs, are equal in SQL and differ in bits. numeric could, at its
    /// column's scale; strata does not hash it yet. A uuid is hashed as its canonical text, a
    /// char(n) without its trailing spaces (its text's, rebalance hashes on the leaves).
    /// SHARD_KEY_TYPES words this list for the refusal of any other type.
    pub fn can_shard(self) -> bool {
        matches!(
            self,
            Self::Int2
                | Self::Int4
                | Self::Int8
                | Self::Text
                | Self::Varchar { .. }
                | Self::Bpchar { .. }
                | Self::Name
                | Self::Date
                | Self::Timestamp
                | Self::TimestampTz
                | Self::Uuid
                | Self::Macaddr
                | Self::Macaddr8
                | Self::Bit { .. }
                | Self::Varbit { .. }
                | Self::Inet
                | Self::Cidr
        )
    }
}

/// The types PgType::can_shard takes, as CREATE TABLE's refusal of another lists them.
pub const SHARD_KEY_TYPES: &str = "int2, int4, int8, text, varchar, char, name, date, timestamp, timestamptz, uuid, macaddr, macaddr8, bit, varbit, inet or cidr";

#[derive(Clone, Debug)]
pub struct Column {
    pub name: String,
    /// The column's attnum on the leaves, which Postgres never gives another column of the table:
    /// segments and their bounds know columns by it, so that ALTER TABLE leaves them as they are.
    /// Every partition, and every one a rebalance rebuilds, ran the same DDL, so all agree.
    pub attnum: i16,
    pub ty: PgType,
    pub not_null: bool,
    /// DEFAULT as SQL. The aggregator evaluates it (DistributedTable): the leaves have none, as
    /// every INSERT writes all columns there.
    pub default: Option<String>,
    /// serial and identity columns: the aggregator gives NULLs new ids (ShardedSink).
    pub auto_increment: bool,
    /// What the column holds in rows from before ALTER TABLE added it with a DEFAULT, evaluated
    /// then: the leaves filled their rows with it, and segments, which do not have the column,
    /// read it (storage::decode). `None`: NULL.
    pub missing: Option<ScalarValue>,
    /// GENERATED ALWAYS AS (…) STORED: the expression as Postgres prints it. The leaves compute
    /// the column, so writes to the heap leave it out (D66).
    pub generated: Option<String>,
    /// The domain the column has (udt.rs), by its oid: `ty` is the domain's base type, which its
    /// values are, and the leaves' column has the domain, which checks what is written.
    pub domain: Option<u32>,
}

/// A view (D63): the query as the client wrote it, and the names of the columns it had at CREATE
/// VIEW, which it keeps, as Postgres's views do: `SELECT *` does not grow with its table.
#[derive(Clone, Debug, PartialEq)]
pub struct ViewDef {
    pub name: String,
    /// As a table's, and on the leaves too: a scan through the view checks it (D16).
    pub incarnation: i64,
    /// The incarnation CREATE VIEW gave it; CREATE OR REPLACE keeps it.
    pub created: i64,
    pub columns: Vec<String>,
    pub query: String,
    /// The tables and views its query reads, which DROP refuses to drop while it exists.
    pub depends: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct TableDef {
    pub name: String,
    /// One or more columns, in the order they are hashed; none for a reference table, which has
    /// a copy of every row in every partition, and for a keyless one.
    pub shard_key: Vec<String>,
    /// Neither a primary key nor a shard key, Postgres's default table: each row goes to any
    /// partition, the next in turn, as in SingleStore's keyless tables. No filter narrows the
    /// partitions read, and no unique constraint can hold.
    pub keyless: bool,
    pub columns: Vec<Column>,
    /// Columnstore tables flush hot rows into Parquet segments; rowstore tables never do.
    pub columnstore: bool,
    /// Columnstore only, possibly none: every segment holds its rows in this order, ascending with
    /// NULLs last (D34).
    pub sort_key: Vec<String>,
    /// Tells this table from earlier and later tables of the same name, and this definition from
    /// the ones ALTER TABLE gave it before and after (D16).
    pub incarnation: i64,
    /// The incarnation CREATE TABLE gave it, which ALTER TABLE leaves: segment keys go under it
    /// (storage.rs), and DDL runs again in its order (Meta::load_ddl).
    pub created: i64,
}

impl TableDef {
    pub fn arrow_schema(&self) -> SchemaRef {
        // NULL reaches serial and identity columns, NOT NULL on the leaves, until the sink gives it
        // an id (ShardedSink::fill_ids); DataFusion types VALUES after the table's fields.
        let fields: Vec<Field> = self
            .columns
            .iter()
            .map(|c| {
                // A generated column is NULL in what DataFusion writes, which leaves it out.
                let nullable = !c.not_null || c.auto_increment || c.generated.is_some();
                let field = c.ty.field(&c.name, nullable);
                match c.domain {
                    Some(oid) => crate::domains::mark(field, oid),
                    None => field,
                }
            })
            .collect();
        Arc::new(Schema::new(fields))
    }

    /// The schema of segment files: `arrow_schema` with each column's attnum as its Parquet field
    /// id, which `decode` finds columns by, and an interval, an interval[]'s too, as the 16 bytes
    /// storage::to_file makes of it.
    pub fn file_schema(&self) -> SchemaRef {
        let fields: Vec<Field> = self
            .arrow_schema()
            .fields()
            .iter()
            .zip(&self.columns)
            .map(|(field, c)| {
                let id =
                    HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_owned(), c.attnum.to_string())]);
                let field = field.as_ref().clone().with_metadata(id);
                field.with_data_type(crate::storage::file_type(&c.ty.arrow()))
            })
            .collect();
        Arc::new(Schema::new(fields))
    }

    /// A column no expression that reads it runs on the leaves (PgType::aggregator_only).
    pub fn aggregator_only(&self, column: &str) -> bool {
        self.columns
            .iter()
            .any(|c| c.name == column && c.ty.aggregator_only())
    }

    pub fn attnums(&self) -> Vec<i16> {
        self.columns.iter().map(|c| c.attnum).collect()
    }

    /// CREATE REFERENCE TABLE: written to every partition, read from one.
    pub fn reference(&self) -> bool {
        self.shard_key.is_empty() && !self.keyless
    }

    pub fn shard_indices(&self) -> Vec<usize> {
        self.shard_key
            .iter()
            .map(|key| {
                self.columns
                    .iter()
                    .position(|c| c.name == *key)
                    .expect("CREATE TABLE validated that the shard key columns exist")
            })
            .collect()
    }
}

/// A value of type `ty` as text, as Arrow casts it: `scalar_from_text` reads it back, and Postgres
/// reads it as a literal of the column's type. A money as cash_out writes it, not its cents.
pub fn scalar_to_text(ty: PgType, value: &ScalarValue) -> Result<Option<String>> {
    let array = value.to_array()?;
    let array = match ty {
        PgType::Money | PgType::Array(Element::Money, _) => {
            crate::pgtypes::money_lists(&array, crate::money::format)?
        }
        PgType::Timetz | PgType::Array(Element::Timetz, _) => {
            crate::pgtypes::money_lists(&array, crate::timetz::format)?
        }
        // inet_out's text, not strata's key.
        PgType::Inet | PgType::Array(Element::Inet, _) => crate::inet::texts(&array, false)?,
        PgType::Cidr | PgType::Array(Element::Cidr, _) => crate::inet::texts(&array, true)?,
        _ => array,
    };
    let text = scalar_texts(&array)?;
    let text = text.as_string::<i32>();
    Ok((!text.is_null(0)).then(|| text.value(0).to_owned()))
}

/// `scalar_to_text` of each value of `array`, as a Utf8 column.
pub fn scalar_texts(array: &ArrayRef) -> Result<ArrayRef> {
    Ok(if crate::vector::is_vector(array.data_type()) {
        Arc::new(crate::vector::text_array(array)?)
    } else if matches!(array.data_type(), DataType::List(_)) {
        Arc::new(crate::pgtypes::arrays_to_text(array)?)
    } else if let Some(bytes) = array.as_binary_opt::<i32>() {
        Arc::new(StringArray::from_iter(
            bytes.iter().map(|b| b.map(crate::pgtypes::bytea_text)),
        ))
    } else {
        cast(array, &DataType::Utf8)?
    })
}

pub fn scalar_from_text(ty: PgType, text: &str) -> Result<ScalarValue> {
    let text: ArrayRef = Arc::new(StringArray::from(vec![text]));
    let value = cast_text(&text, ty, false, &Default::default())?;
    Ok(ScalarValue::try_from_array(&value, 0)?)
}

/// Text values as a column of `ty`, as Postgres reads them for vectors and as Arrow casts them for
/// the rest. With `safe`, a value that does not convert becomes NULL, except a vector: pgvector's
/// input function raises hard errors, which COPY's ON_ERROR ignore does not skip either.
pub fn cast_text(
    text: &ArrayRef,
    ty: PgType,
    safe: bool,
    cx: &crate::datetime::Context,
) -> Result<ArrayRef> {
    use crate::jsonb::check_json;
    use crate::pgtypes::{canonical_uuid, parse_bytea};

    // A value its type's input function refuses: the refusal, or with `safe` a NULL.
    let checked = |value: Result<Option<String>, Refusal>| match value {
        Err(_) if safe => Ok(None),
        value => value,
    };
    match ty {
        PgType::Vector { dims } => return Ok(crate::vector::from_text(text.as_ref(), Some(dims))?),
        PgType::Array(element, ndims) => {
            return crate::pgtypes::arrays_from_text(text, element, safe, usize::from(ndims), cx);
        }
        PgType::Uuid
        | PgType::Macaddr
        | PgType::Macaddr8
        | PgType::Bit { .. }
        | PgType::Varbit { .. }
        | PgType::Json
        | PgType::Jsonpath
        | PgType::Xml
        | PgType::Geo(_)
        | PgType::Inet
        | PgType::Cidr
        | PgType::Tsvector
        | PgType::Tsquery
        | PgType::Range(_)
        | PgType::NumericText { .. } => {
            let text = cast(text, &DataType::Utf8)?;
            let values = text
                .as_string::<i32>()
                .iter()
                .map(|v| {
                    checked(match (v, ty) {
                        (None, _) => Ok(None),
                        (Some(v), PgType::Uuid) => canonical_uuid(v).map(Some),
                        (Some(v), PgType::Macaddr) => crate::macaddr::canonical(v).map(Some),
                        (Some(v), PgType::Macaddr8) => crate::macaddr::canonical8(v).map(Some),
                        (Some(v), PgType::Bit { .. } | PgType::Varbit { .. }) => {
                            crate::bits::parse(v).map(Some)
                        }
                        (Some(v), PgType::NumericText { typmod }) => {
                            crate::numeric::canonical(v, typmod).map(Some)
                        }
                        (Some(v), PgType::Jsonpath) => crate::jsonpath::canonical(v).map(Some),
                        (Some(v), PgType::Inet) => crate::inet::canonical(v, false).map(Some),
                        (Some(v), PgType::Cidr) => crate::inet::canonical(v, true).map(Some),
                        (Some(v), PgType::Xml) => (crate::xml::check(v, cx.xml()))
                            .map_err(|e| e.literal(v))
                            .map(|()| Some(v.to_owned())),
                        (Some(v), PgType::Geo(g)) => crate::geo::canonical(g, v).map(Some),
                        (Some(v), PgType::Tsvector) => {
                            crate::tsearch::canonical_vector(v).map(Some)
                        }
                        (Some(v), PgType::Tsquery) => crate::tsearch::canonical_query(v).map(Some),
                        (Some(v), PgType::Range(sub)) => {
                            crate::range::canonical(sub, v, cx).map(Some)
                        }
                        (Some(v), _) => check_json(v).map(|()| Some(v.to_owned())),
                    })
                })
                .collect::<Result<StringArray, _>>()?;
            return Ok(Arc::new(values));
        }
        PgType::Composite { oid } => return crate::composite::from_text(text, oid, safe, cx),
        PgType::Enum { oid } => {
            let text = cast(text, &DataType::Utf8)?;
            let ty = crate::enums::current(oid)?;
            let values = (text.as_string::<i32>().iter())
                .map(|v| checked(v.map(|v| crate::enums::input(&ty, v)).transpose()))
                .collect::<Result<StringArray, _>>()?;
            return Ok(Arc::new(values));
        }
        PgType::Money => {
            let text = cast(text, &DataType::Utf8)?;
            let values = (text.as_string::<i32>().iter())
                .map(|v| match v.map(crate::money::parse).transpose() {
                    Err(_) if safe => Ok(None),
                    value => value,
                })
                .collect::<Result<Int64Array, _>>()?;
            return Ok(Arc::new(values));
        }
        PgType::Timetz => {
            let text = cast(text, &DataType::Utf8)?;
            let values = (text.as_string::<i32>().iter())
                .map(
                    |v| match v.map(|v| crate::timetz::parse(v, cx)).transpose() {
                        Err(_) if safe => Ok(None),
                        value => value,
                    },
                )
                .collect::<Result<Int64Array, _>>()?;
            return Ok(Arc::new(values));
        }
        // The type's input function by strata's catalog; a relation's name only the async
        // lookup reads (copy.rs leaves it to the INSERT), so here a regclass is its oid's digits.
        PgType::Reg(reg) => {
            let text = cast(text, &DataType::Utf8)?;
            let values = (text.as_string::<i32>().iter())
                .map(|v| {
                    let Some(v) = v else { return Ok(None) };
                    // Each of the input functions reads `-` as InvalidOid.
                    if v == "-" {
                        return Ok(Some(0));
                    }
                    match crate::pgcatalog::element_oid(reg.name(), v) {
                        Some(Ok(oid)) => Ok(Some(oid as i32)),
                        Some(Err(_)) if safe => Ok(None),
                        Some(Err(refusal)) => Err(refusal),
                        None if safe => Ok(None),
                        None => Err(Refusal::new(
                            "42P01",
                            format!("relation \"{v}\" does not exist"),
                        )),
                    }
                })
                .collect::<Result<Int32Array, _>>()?;
            return Ok(Arc::new(values));
        }
        // charin, which reads every text: `\ooo`'s byte, else the first.
        PgType::Char => {
            let text = cast(text, &DataType::Utf8)?;
            let values: StringArray = (text.as_string::<i32>().iter())
                .map(|v| v.map(crate::pgtypes::char_in))
                .collect();
            return Ok(Arc::new(values));
        }
        PgType::Bytea => {
            let text = cast(text, &DataType::Utf8)?;
            let values = text
                .as_string::<i32>()
                .iter()
                .map(|v| match v.map(parse_bytea).transpose() {
                    Err(_) if safe => Ok(None),
                    value => value,
                })
                .collect::<Result<BinaryArray, _>>()?;
            return Ok(Arc::new(values));
        }
        _ => {}
    }
    let options = CastOptions {
        safe,
        ..Default::default()
    };
    // A timestamptz without an offset is the session's local time (D61): read in its zone, a
    // timestamptz[]'s elements too, then held in the column's.
    if let (PgType::TimestampTz, Some(zone)) = (ty, &cx.zone) {
        let zoned = DataType::Timestamp(TimeUnit::Microsecond, Some(zone.to_string().into()));
        let read = values_from_text(text, &zoned, &options, cx)?;
        return Ok(cast(&read, &ty.arrow())?);
    }
    Ok(values_from_text(text, &ty.arrow(), &options, cx)?)
}

/// `text` cast to `to`: a date, timestamp, timestamptz, time, interval, integer, float or boolean
/// as Postgres's input functions read it (datetime.rs, int_in, float_in, bool_in), with `cx`'s
/// DateStyle order and zone; anything else as Arrow casts it. A timestamptz without an offset is
/// in `to`'s zone, the session's (D61). With `options.safe` a value that does not read is NULL,
/// else its refusal.
pub fn values_from_text(
    text: &ArrayRef,
    to: &DataType,
    options: &CastOptions,
    cx: &crate::datetime::Context,
) -> Result<ArrayRef, datafusion::arrow::error::ArrowError> {
    use crate::datetime::{date_in, interval_in, time_in, timestamp_in, timestamptz_in};
    use datafusion::arrow::array::{
        IntervalMonthDayNanoArray, Time64MicrosecondArray, Time64NanosecondArray,
    };
    use datafusion::arrow::datatypes::IntervalUnit;
    if !matches!(
        to,
        DataType::Timestamp(TimeUnit::Microsecond, _)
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
    ) || !matches!(
        text.data_type(),
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
    ) {
        return cast_with_options(text, to, options);
    }
    let strings = cast(text, &DataType::Utf8)?;
    let strings = strings.as_string::<i32>();
    fn read<T>(
        strings: &StringArray,
        safe: bool,
        input: impl Fn(&str) -> Result<T, Refusal>,
    ) -> Result<Vec<Option<T>>, datafusion::arrow::error::ArrowError> {
        strings
            .iter()
            .map(|v| match v.map(&input).transpose() {
                Err(_) if safe => Ok(None),
                Err(refusal) => Err(datafusion::arrow::error::ArrowError::ExternalError(
                    Box::new(refusal),
                )),
                Ok(v) => Ok(v),
            })
            .collect()
    }
    let safe = options.safe;
    Ok(match to {
        DataType::Date32 => Arc::new(Date32Array::from(read(strings, safe, |v| date_in(v, cx))?)),
        DataType::Time64(TimeUnit::Microsecond) => {
            Arc::new(Time64MicrosecondArray::from(read(strings, safe, |v| {
                time_in(v, cx)
            })?))
        }
        // DataFusion's `time`, of Postgres's microseconds.
        DataType::Time64(_) => Arc::new(Time64NanosecondArray::from(read(strings, safe, |v| {
            time_in(v, cx).map(|micros| micros * 1000)
        })?)),
        DataType::Interval(_) => {
            Arc::new(IntervalMonthDayNanoArray::from(read(strings, safe, |v| {
                interval_in(v, cx.sql_standard, crate::datetime::field::ALL)
            })?))
        }
        DataType::Timestamp(_, None) => {
            Arc::new(TimestampMicrosecondArray::from(read(strings, safe, |v| {
                timestamp_in(v, cx)
            })?))
        }
        DataType::Timestamp(_, Some(zone)) => {
            let cx = crate::datetime::Context {
                zone: zone.parse().ok(),
                ..cx.clone()
            };
            Arc::new(
                TimestampMicrosecondArray::from(read(strings, safe, |v| timestamptz_in(v, &cx))?)
                    .with_timezone(zone.clone()),
            )
        }
        DataType::Int16 => Arc::new(Int16Array::from(read(strings, safe, |v| {
            int_in(v, i16::MIN.into(), i16::MAX.into(), "smallint").map(|n| n as i16)
        })?)),
        DataType::Int32 => Arc::new(Int32Array::from(read(strings, safe, |v| {
            int_in(v, i32::MIN.into(), i32::MAX.into(), "integer").map(|n| n as i32)
        })?)),
        DataType::Int64 => Arc::new(Int64Array::from(read(strings, safe, |v| {
            int_in(v, i64::MIN, i64::MAX, "bigint")
        })?)),
        DataType::Float32 => Arc::new(Float32Array::from(read(strings, safe, |v| {
            float_in(v, true).map(|f| f as f32)
        })?)),
        DataType::Float64 => Arc::new(Float64Array::from(read(strings, safe, |v| {
            float_in(v, false)
        })?)),
        DataType::Boolean => Arc::new(BooleanArray::from(read(strings, safe, bool_in)?)),
        DataType::UInt32 => Arc::new(UInt32Array::from(read(strings, safe, oid_in)?)),
        _ => unreachable!("matched above"),
    })
}

/// oidin (uint32in_subr): strtoul's number, in any base its prefix gives (`0x10`, `010` octal),
/// signed, spaces around; a negative one of int4's range wraps (`-1` is 4294967295).
pub(crate) fn oid_in(text: &str) -> Result<u32, Refusal> {
    let invalid = || invalid_input("oid", text);
    let trimmed = text.trim_matches(is_pg_space);
    let (negative, unsigned) = match trimmed.as_bytes().first() {
        Some(b'-') => (true, &trimmed[1..]),
        Some(b'+') => (false, &trimmed[1..]),
        _ => (false, trimmed),
    };
    let (radix, digits) = match unsigned.as_bytes() {
        [b'0', b'x' | b'X', rest @ ..] if !rest.is_empty() => (16, &unsigned[2..]),
        [b'0', _, ..] => (8, &unsigned[1..]),
        _ => (10, unsigned),
    };
    if digits.is_empty() || !digits.chars().all(|c| c.is_digit(radix)) {
        return Err(invalid());
    }
    let magnitude = u128::from_str_radix(digits, radix).unwrap_or(u128::MAX);
    let value: i128 = match negative {
        true => -(magnitude.min(u128::from(u64::MAX)) as i128),
        false => magnitude.min(u128::from(u64::MAX)) as i128,
    };
    match value {
        0..=0xFFFF_FFFF => Ok(value as u32),
        v if v >= i128::from(i32::MIN) && v < 0 => Ok(v as i32 as u32),
        _ => Err(Refusal::new(
            "22003",
            format!("value \"{text}\" is out of range for type oid"),
        )
        .literal(text)),
    }
}

/// isspace in the C locale, which Postgres's input functions skip around a value.
fn is_pg_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r' | '\u{b}' | '\u{c}')
}

fn invalid_input(type_name: &str, text: &str) -> Refusal {
    Refusal::new(
        "22P02",
        format!("invalid input syntax for type {type_name}: \"{text}\""),
    )
    .literal(text)
}

/// pg_strtoint16/32/64: an optional sign, then decimal digits, or 0x, 0o or 0b and digits of that
/// base, `_` between digits; spaces around. Arrow's cast takes no spaces, no prefix, no `_`, and
/// says a value past the type does not read (22P02) where Postgres says it is out of range.
pub(crate) fn int_in(text: &str, min: i64, max: i64, type_name: &str) -> Result<i64, Refusal> {
    let invalid = || invalid_input(type_name, text);
    let trimmed = text.trim_matches(is_pg_space);
    let (negative, unsigned) = match trimmed.as_bytes().first() {
        Some(b'-') => (true, &trimmed[1..]),
        Some(b'+') => (false, &trimmed[1..]),
        _ => (false, trimmed),
    };
    let prefix = unsigned.get(..2).map(str::to_ascii_lowercase);
    let (radix, digits) = match prefix.as_deref() {
        Some("0x") => (16, &unsigned[2..]),
        Some("0o") => (8, &unsigned[2..]),
        Some("0b") => (2, &unsigned[2..]),
        _ => (10, unsigned),
    };
    let mut magnitude: u128 = 0;
    let mut chars = digits.chars().peekable();
    let mut any = false;
    while let Some(c) = chars.next() {
        if c == '_' {
            // Followed by a digit; a decimal number does not start with one, a prefixed may.
            let next_is_digit = chars.peek().is_some_and(|d| d.is_digit(radix));
            if !next_is_digit || (radix == 10 && !any) {
                return Err(invalid());
            }
            continue;
        }
        let digit = c.to_digit(radix).ok_or_else(invalid)?;
        any = true;
        // Past any i64 already: out of range, once the rest is known to be digits.
        magnitude = (magnitude * u128::from(radix) + u128::from(digit)).min(u128::from(u64::MAX));
    }
    if !any {
        return Err(invalid());
    }
    let value = match negative {
        true => -(magnitude as i128),
        false => magnitude as i128,
    };
    if value < i128::from(min) || value > i128::from(max) {
        return Err(Refusal::new(
            "22003",
            format!("value \"{text}\" is out of range for type {type_name}"),
        )
        .literal(text));
    }
    Ok(value as i64)
}

/// float8in and float4in: a number strtod reads, or NaN, Infinity or inf, signed, spaces around. A
/// finite number past the type, or too small for it to tell from zero, is out of range (22003)
/// where Arrow's cast makes it infinity or zero.
pub(crate) fn float_in(text: &str, real: bool) -> Result<f64, Refusal> {
    let type_name = if real { "real" } else { "double precision" };
    let number = text.trim_matches(is_pg_space);
    let unsigned = number.strip_prefix(['-', '+']).unwrap_or(number);
    let value = match hex_float(unsigned.as_bytes(), real) {
        Some((value, len)) if len == unsigned.len() => match number.starts_with('-') {
            true => Ok(-value),
            false => Ok(value),
        },
        Some(_) => Err(()),
        None => match real {
            true => number.parse::<f32>().map(f64::from).map_err(|_| ()),
            false => number.parse::<f64>().map_err(|_| ()),
        },
    }
    .map_err(|_| invalid_input(type_name, text))?;
    let infinity = number.to_ascii_lowercase().contains("inf");
    if (value.is_infinite() && !infinity) || underflows(number, value) {
        return Err(Refusal::new(
            "22003",
            format!("\"{number}\" is out of range for type {type_name}"),
        )
        .literal(text));
    }
    Ok(value)
}

/// Whether `number`, which strtod read as `value`, is too small to tell from zero but is not
/// zero: what strtod reports as ERANGE with a zero, which Postgres's float8in refuses.
pub(crate) fn underflows(number: &str, value: f64) -> bool {
    let unsigned = number.trim_start_matches(['-', '+']);
    let hex = unsigned
        .get(..2)
        .is_some_and(|p| p.eq_ignore_ascii_case("0x"));
    value == 0.0
        && match hex {
            true => unsigned[2..]
                .split(['p', 'P'])
                .next()
                .is_some_and(|m| m.bytes().any(|b| b.is_ascii_hexdigit() && b != b'0')),
            false => (unsigned.split(['e', 'E']).next())
                .is_some_and(|m| m.bytes().any(|b| (b'1'..=b'9').contains(&b))),
        }
}

/// glibc's strtod (strtof where `real`) of a hexadecimal number, unsigned: `0x`, hexadecimal
/// digits with one `.` among them, and a binary exponent (`p-3`) where digits follow the `p`:
/// the nearest value of the type, ties to even (the digits are exact in binary, so this is not
/// a decimal reading's rounding), infinity past its range, and how many bytes it read. None
/// without a digit after the `0x`, where strtod reads the `0` alone. Rust's parse reads none.
pub(crate) fn hex_float(s: &[u8], real: bool) -> Option<(f64, usize)> {
    let (bits, min_exp): (i64, i64) = if real { (24, -126) } else { (53, -1022) };
    if !(s.first() == Some(&b'0') && matches!(s.get(1), Some(b'x' | b'X'))) {
        return None;
    }
    // The value is m * 2^exp; digits past m's 64 bits only tell whether it is above a tie.
    let (mut m, mut exp, mut sticky) = (0u64, 0i64, false);
    let (mut at, mut digits, mut point) = (2, 0, false);
    loop {
        match s.get(at) {
            Some(b'.') if !point => point = true,
            Some(&c) if c.is_ascii_hexdigit() => {
                let d = u64::from((c as char).to_digit(16).expect("a hexadecimal digit"));
                digits += 1;
                match m >> 60 {
                    0 => {
                        m = m << 4 | d;
                        exp -= if point { 4 } else { 0 };
                    }
                    _ => {
                        sticky |= d != 0;
                        exp += if point { 0 } else { 4 };
                    }
                }
            }
            _ => break,
        }
        at += 1;
    }
    if digits == 0 {
        return None;
    }
    if matches!(s.get(at), Some(b'p' | b'P')) {
        let mut after = at + 1;
        let negative = s.get(after) == Some(&b'-');
        after += usize::from(matches!(s.get(after), Some(b'-' | b'+')));
        let (start, mut e) = (after, 0i64);
        while let Some(&c) = s.get(after).filter(|c| c.is_ascii_digit()) {
            e = (e * 10 + i64::from(c - b'0')).min(1 << 30);
            after += 1;
        }
        if after > start {
            exp += if negative { -e } else { e };
            at = after;
        }
    }
    if m == 0 {
        return Some((0.0, at));
    }
    let zeros = m.leading_zeros();
    m <<= zeros;
    exp -= i64::from(zeros);
    // m's top bit is 2^(exp + 63): keep `bits` of them, fewer below the normal range.
    let shift = 64 - bits + (min_exp - (exp + 63)).max(0);
    if shift > 64 {
        return Some((0.0, at));
    }
    let wide = u128::from(m);
    let kept = (wide >> shift) as u64;
    let rest = wide & ((1u128 << shift) - 1);
    let half = 1u128 << (shift - 1);
    let up = rest > half || (rest == half && (sticky || kept & 1 == 1));
    let kept = kept + u64::from(up);
    // kept * 2^q, exact where the type holds it: scaled in steps a double holds exactly.
    let (mut value, mut q) = (kept as f64, (exp + shift).clamp(-2200, 2200));
    while q > 1000 {
        value *= 2f64.powi(1000);
        q -= 1000;
    }
    while q < -1000 {
        value *= 2f64.powi(-1000);
        q += 1000;
    }
    value *= 2f64.powi(q as i32);
    Some((if real { f64::from(value as f32) } else { value }, at))
}

/// boolin (parse_bool_with_len): a prefix of true, false, yes or no, on, of or off, 1 or 0, in
/// any case, spaces around.
pub(crate) fn bool_in(text: &str) -> Result<bool, Refusal> {
    let word = text.trim_matches(is_pg_space).to_ascii_lowercase();
    let prefix_of = |whole: &str| !word.is_empty() && whole.starts_with(&word);
    let value = match word.chars().next() {
        Some('t') if prefix_of("true") => true,
        Some('y') if prefix_of("yes") => true,
        Some('f') if prefix_of("false") => false,
        Some('n') if prefix_of("no") => false,
        Some('o') if word == "on" => true,
        Some('o') if word.len() >= 2 && prefix_of("off") => false,
        Some('1') if word.len() == 1 => true,
        Some('0') if word.len() == 1 => false,
        _ => return Err(invalid_input("boolean", text)),
    };
    Ok(value)
}

/// A numeric's text as Arrow's cast reads it: Postgres takes an exponent (`-1e3`), the cast does
/// not. Text that does not read as a number stays as it is, for the cast to refuse.
pub fn numeric_text(text: &str) -> std::borrow::Cow<'_, str> {
    if text.contains(['e', 'E'])
        && let Ok(value) = Decimal::from_scientific(text.trim())
    {
        return value.to_string().into();
    }
    text.into()
}

/// Converts leaf rows to a batch; `schema` and `types` describe the selected columns in order.
pub fn rows_to_batch(schema: SchemaRef, types: &[PgType], rows: &[Row]) -> Result<RecordBatch> {
    let columns = types
        .iter()
        .enumerate()
        .map(|(i, ty)| column_from_rows(*ty, rows, i))
        .collect::<Result<Vec<_>>>()?;
    // The row count must be explicit: `SELECT count(*)` projects zero columns.
    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    Ok(RecordBatch::try_new_with_options(
        schema, columns, &options,
    )?)
}

fn column_from_rows(ty: PgType, rows: &[Row], i: usize) -> Result<ArrayRef> {
    fn values<'a, T: FromSql<'a>>(rows: &'a [Row], i: usize) -> Result<Vec<Option<T>>> {
        rows.iter()
            .map(|row| row.try_get::<_, Option<T>>(i))
            .collect::<Result<_, _>>()
            .with_context(|| format!("decode column {i}"))
    }
    Ok(match ty {
        // The leaves' record_out text (table.rs leaf_column), read by record_in.
        PgType::Composite { oid } => {
            let texts: ArrayRef = Arc::new(StringArray::from(values::<&str>(rows, i)?));
            crate::composite::from_text(&texts, oid, false, &Default::default())?
        }
        PgType::Int2 => Arc::new(Int16Array::from(values::<i16>(rows, i)?)),
        PgType::Int4 => Arc::new(Int32Array::from(values::<i32>(rows, i)?)),
        PgType::Int8 => Arc::new(Int64Array::from(values::<i64>(rows, i)?)),
        PgType::Float4 => Arc::new(Float32Array::from(values::<f32>(rows, i)?)),
        PgType::Float8 => Arc::new(Float64Array::from(values::<f64>(rows, i)?)),
        // An enum's keys, which the scan gives their labels (enums::labeled).
        PgType::Text
        | PgType::Varchar { .. }
        | PgType::Bpchar { .. }
        | PgType::Name
        | PgType::Enum { .. } => Arc::new(StringArray::from(values::<&str>(rows, i)?)),
        PgType::Jsonb => Arc::new(StringArray::from_iter(
            values::<JsonbText>(rows, i)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        PgType::Bool => Arc::new(BooleanArray::from(values::<bool>(rows, i)?)),
        PgType::Date => Arc::new(Date32Array::from_iter(
            values::<Days>(rows, i)?.into_iter().map(|d| d.map(|d| d.0)),
        )),
        PgType::Timestamp => Arc::new(TimestampMicrosecondArray::from_iter(
            values::<Micros>(rows, i)?
                .into_iter()
                .map(|t| t.map(|t| t.0)),
        )),
        PgType::TimestampTz => Arc::new(
            TimestampMicrosecondArray::from_iter(
                values::<Micros>(rows, i)?
                    .into_iter()
                    .map(|t| t.map(|t| t.0)),
            )
            .with_timezone("UTC"),
        ),
        PgType::Time => Arc::new(Time64MicrosecondArray::from_iter(
            values::<TimeMicros>(rows, i)?
                .into_iter()
                .map(|t| t.map(|t| t.0)),
        )),
        PgType::Interval => Arc::new(IntervalMonthDayNanoArray::from_iter(
            values::<IntervalParts>(rows, i)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        // Past 28 digits rust_decimal rounds what does not fit its 96 bits, such as pushdown's
        // numeric(38, s) sums: those are read through numeric's exact text.
        PgType::Numeric { precision, scale } if precision > 28 => {
            let mantissas = values::<crate::numeric::NumericText>(rows, i)?
                .into_iter()
                .map(|v| {
                    v.map(|t| crate::numeric::Num::parse(&t.0)?.to_decimal(precision, scale as i8))
                        .transpose()
                })
                .collect::<Result<Vec<_>, _>>()?;
            Arc::new(
                Decimal128Array::from(mantissas)
                    .with_precision_and_scale(precision, scale as i8)?,
            )
        }
        PgType::Numeric { precision, scale } => {
            numeric_array(values::<Decimal>(rows, i)?, precision, scale)?
        }
        PgType::Vector { .. } => crate::vector::from_raw(values::<crate::vector::Raw>(rows, i)?)?,
        PgType::Uuid => Arc::new(StringArray::from_iter(
            values::<crate::pgtypes::UuidText>(rows, i)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        PgType::Macaddr | PgType::Macaddr8 => Arc::new(StringArray::from_iter(
            values::<crate::macaddr::MacText>(rows, i)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        PgType::Inet | PgType::Cidr => Arc::new(StringArray::from_iter(
            values::<crate::inet::InetKey>(rows, i)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        PgType::Tsvector | PgType::Tsquery => Arc::new(StringArray::from_iter(
            values::<crate::tsearch::TsText>(rows, i)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        PgType::Range(_) => Arc::new(StringArray::from_iter(
            values::<crate::range::RangeText>(rows, i)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        PgType::Bit { .. } | PgType::Varbit { .. } => Arc::new(StringArray::from_iter(
            values::<crate::bits::BitText>(rows, i)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        PgType::Json => Arc::new(StringArray::from_iter(
            values::<crate::pgtypes::JsonText>(rows, i)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        PgType::Jsonpath => Arc::new(StringArray::from_iter(
            values::<crate::pgtypes::JsonpathText>(rows, i)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        // Read as `::text` (table.rs): xml_send writes it as xml_out does, its declaration
        // rewritten.
        PgType::Xml => Arc::new(StringArray::from_iter(
            values::<crate::xml::XmlText>(rows, i)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        PgType::Geo(_) => Arc::new(StringArray::from_iter(
            values::<crate::geo::GeoText>(rows, i)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        PgType::NumericText { .. } => Arc::new(StringArray::from_iter(
            values::<crate::numeric::NumericText>(rows, i)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        PgType::Bytea => Arc::new(BinaryArray::from(values::<&[u8]>(rows, i)?)),
        PgType::Oid => Arc::new(UInt32Array::from(values::<u32>(rows, i)?)),
        // The oid's bits, as a `::regclass` cast holds it (D195).
        PgType::Reg(_) => Arc::new(Int32Array::from_iter(
            values::<u32>(rows, i)?
                .into_iter()
                .map(|v| v.map(|v| v as i32)),
        )),
        PgType::Money => Arc::new(Int64Array::from_iter(
            values::<crate::money::Cents>(rows, i)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        PgType::Timetz => Arc::new(Int64Array::from_iter(
            values::<crate::timetz::Timetz>(rows, i)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        PgType::Char => crate::pgtypes::chars(values::<i8>(rows, i)?),
        // An enum[]'s keys as text, which the scan gives their labels, as an enum's.
        PgType::Array(Element::Enum { .. }, ndims) => crate::pgtypes::arrays_from_raw(
            Element::Text,
            ndims,
            values::<crate::pgtypes::RawArray>(rows, i)?,
            crate::xml::Mode::Content,
        )?,
        // The leaves' rows are xml they took, content or document alike.
        PgType::Array(element, ndims) => crate::pgtypes::arrays_from_raw(
            element,
            ndims,
            values::<crate::pgtypes::RawArray>(rows, i)?,
            crate::xml::Mode::Content,
        )?,
    })
}

/// Decimals as a numeric(precision, scale) column: the leaves give every value the column's
/// scale; a value with more digits than the precision fails.
fn numeric_array(values: Vec<Option<Decimal>>, precision: u8, scale: u8) -> Result<ArrayRef> {
    let mantissas: Vec<Option<i128>> = values
        .into_iter()
        .map(|d| {
            d.map(|mut d| {
                d.rescale(u32::from(scale));
                d.mantissa()
            })
        })
        .collect();
    let array =
        Decimal128Array::from(mantissas).with_precision_and_scale(precision, scale as i8)?;
    array.validate_decimal_precision(precision)?;
    Ok(Arc::new(array))
}

/// Converts values in Postgres's binary format (binary COPY's fields; `None` for NULL) to a column of
/// `ty`, decoded as the leaves' rows are; an xml read as `xml` takes it, the session's xmloption.
pub fn column_from_binary(
    ty: PgType,
    values: &[Option<Bytes>],
    xml: crate::xml::Mode,
) -> Result<ArrayRef> {
    fn decode<'a, T: FromSql<'a>>(
        ty: PgType,
        values: &'a [Option<Bytes>],
    ) -> Result<Vec<Option<T>>> {
        // Postgres's recv of a fixed-size type reads that many bytes of the field's: fewer are
        // `insufficient data left in message` (`no data` of a one-byte read), more are left over.
        let size = match ty {
            PgType::Bool | PgType::Char => Some(1),
            PgType::Int2 => Some(2),
            PgType::Int4 | PgType::Float4 | PgType::Date | PgType::Oid | PgType::Reg(_) => Some(4),
            PgType::Int8
            | PgType::Money
            | PgType::Float8
            | PgType::Timestamp
            | PgType::TimestampTz
            | PgType::Time => Some(8),
            PgType::Uuid | PgType::Interval => Some(16),
            _ => None,
        };
        let read = |raw: &'a [u8]| match size {
            Some(1) if raw.is_empty() => Err(Refusal::new("08P01", "no data left in message")),
            Some(n) if raw.len() < n => {
                Err(Refusal::new("08P01", "insufficient data left in message"))
            }
            Some(n) if raw.len() > n => Err(Refusal::new("22P03", "incorrect binary data format")),
            _ => T::from_sql(&ty.wire(), raw).map_err(|e| {
                Refusal::new(
                    "22P03",
                    format!("incorrect binary data format for type {}: {e}", ty.name()),
                )
            }),
        };
        let values = values.iter().map(|v| v.as_deref().map(read).transpose());
        Ok(values.collect::<Result<_, _>>()?)
    }
    Ok(match ty {
        PgType::Composite { oid } => crate::composite::from_binary(oid, values, xml)?,
        PgType::Int2 => Arc::new(Int16Array::from(decode::<i16>(ty, values)?)),
        PgType::Int4 => Arc::new(Int32Array::from(decode::<i32>(ty, values)?)),
        PgType::Int8 => Arc::new(Int64Array::from(decode::<i64>(ty, values)?)),
        PgType::Float4 => Arc::new(Float32Array::from(decode::<f32>(ty, values)?)),
        PgType::Float8 => Arc::new(Float64Array::from(decode::<f64>(ty, values)?)),
        PgType::Text | PgType::Varchar { .. } | PgType::Bpchar { .. } | PgType::Name => {
            Arc::new(StringArray::from(decode::<&str>(ty, values)?))
        }
        PgType::Jsonb => Arc::new(StringArray::from_iter(
            decode::<JsonbText>(ty, values)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        PgType::Bool => Arc::new(BooleanArray::from(decode::<bool>(ty, values)?)),
        PgType::Date => Arc::new(Date32Array::from_iter(
            decode::<Days>(ty, values)?
                .into_iter()
                .map(|d| d.map(|d| d.0)),
        )),
        PgType::Timestamp => Arc::new(TimestampMicrosecondArray::from_iter(
            decode::<Micros>(ty, values)?
                .into_iter()
                .map(|t| t.map(|t| t.0)),
        )),
        PgType::TimestampTz => Arc::new(
            TimestampMicrosecondArray::from_iter(
                decode::<Micros>(ty, values)?
                    .into_iter()
                    .map(|t| t.map(|t| t.0)),
            )
            .with_timezone("UTC"),
        ),
        PgType::Time => Arc::new(Time64MicrosecondArray::from_iter(
            decode::<TimeMicros>(ty, values)?
                .into_iter()
                .map(|t| t.map(|t| t.0)),
        )),
        PgType::Interval => Arc::new(IntervalMonthDayNanoArray::from_iter(
            decode::<IntervalParts>(ty, values)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        PgType::Numeric { precision, scale } => {
            numeric_array(decode::<Decimal>(ty, values)?, precision, scale)?
        }
        PgType::Vector { .. } => {
            crate::vector::from_raw(decode::<crate::vector::Raw>(ty, values)?)?
        }
        PgType::Uuid => Arc::new(StringArray::from_iter(
            decode::<crate::pgtypes::UuidText>(ty, values)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        // Postgres's own refusals of too few or too many bytes (macaddr::recv).
        PgType::Macaddr | PgType::Macaddr8 => Arc::new(
            (values.iter())
                .map(|v| {
                    (v.as_deref())
                        .map(|raw| crate::macaddr::recv(ty == PgType::Macaddr8, raw))
                        .transpose()
                })
                .collect::<Result<StringArray, _>>()?,
        ),
        // network_recv's refusals (inet::recv).
        PgType::Inet | PgType::Cidr => Arc::new(
            (values.iter())
                .map(|v| {
                    (v.as_deref())
                        .map(|raw| crate::inet::recv(raw, ty == PgType::Cidr))
                        .transpose()
                })
                .collect::<Result<StringArray, _>>()?,
        ),
        PgType::Bit { .. } | PgType::Varbit { .. } => Arc::new(
            (values.iter())
                .map(|v| v.as_deref().map(crate::bits::recv).transpose())
                .collect::<Result<StringArray, _>>()?,
        ),
        // Postgres's own refusals of too few or too many bytes, and of a value they hold
        // (geo::recv).
        PgType::Geo(g) => Arc::new(
            (values.iter())
                .map(|v| {
                    (v.as_deref())
                        .map(|raw| crate::geo::recv(g, raw).map(|v| v.text()))
                        .transpose()
                })
                .collect::<Result<StringArray, _>>()?,
        ),
        // tsvectorrecv's and tsqueryrecv's refusals (tsearch.rs).
        PgType::Tsvector | PgType::Tsquery => Arc::new(
            (values.iter())
                .map(|v| {
                    (v.as_deref())
                        .map(|raw| crate::tsearch::recv(ty == PgType::Tsvector, raw))
                        .transpose()
                })
                .collect::<Result<StringArray, _>>()?,
        ),
        // range_recv's refusals (range.rs).
        PgType::Range(sub) => Arc::new(
            (values.iter())
                .map(|v| {
                    (v.as_deref())
                        .map(|raw| crate::range::recv(sub, raw))
                        .transpose()
                })
                .collect::<Result<StringArray, _>>()?,
        ),
        PgType::Json => Arc::new(StringArray::from_iter(
            decode::<crate::pgtypes::JsonText>(ty, values)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        PgType::Jsonpath => Arc::new(StringArray::from_iter(
            decode::<crate::pgtypes::JsonpathText>(ty, values)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        // xml_recv checks by xmloption; the leaves store content, so a document is checked here.
        PgType::Xml => Arc::new(
            decode::<crate::xml::XmlText>(ty, values)?
                .into_iter()
                .map(|v| {
                    v.map(|v| crate::xml::check(v.0, xml).map(|()| v.0))
                        .transpose()
                })
                .collect::<Result<StringArray, Refusal>>()?,
        ),
        PgType::NumericText { typmod } => {
            let values = decode::<crate::numeric::NumericText>(ty, values)?
                .into_iter()
                .map(|v| {
                    v.map(|v| crate::numeric::canonical(&v.0, typmod))
                        .transpose()
                })
                .collect::<Result<StringArray, Refusal>>()?;
            Arc::new(values)
        }
        // enum_recv: the label's text, read as enum_in reads it.
        PgType::Enum { oid } => {
            let ty = crate::enums::current(oid)?;
            Arc::new(
                decode::<&str>(PgType::Text, values)?
                    .into_iter()
                    .map(|v| v.map(|v| crate::enums::input(&ty, v)).transpose())
                    .collect::<Result<StringArray, Refusal>>()?,
            )
        }
        PgType::Bytea => Arc::new(BinaryArray::from(decode::<&[u8]>(ty, values)?)),
        PgType::Oid => Arc::new(UInt32Array::from(decode::<u32>(ty, values)?)),
        PgType::Reg(_) => Arc::new(Int32Array::from_iter(
            decode::<u32>(ty, values)?
                .into_iter()
                .map(|v| v.map(|v| v as i32)),
        )),
        PgType::Money => Arc::new(Int64Array::from_iter(
            decode::<crate::money::Cents>(ty, values)?
                .into_iter()
                .map(|v| v.map(|v| v.0)),
        )),
        // Postgres's own refusals of its length and range (timetz::recv).
        PgType::Timetz => Arc::new(
            (values.iter())
                .map(|v| v.as_deref().map(crate::timetz::recv).transpose())
                .collect::<Result<Int64Array, _>>()?,
        ),
        PgType::Char => crate::pgtypes::chars(decode::<i8>(ty, values)?),
        PgType::Array(element, ndims) => crate::pgtypes::arrays_from_raw(
            element,
            ndims,
            decode::<crate::pgtypes::RawArray>(ty, values)?,
            xml,
        )?,
    })
}

/// One Arrow column, read a row at a time as a value COPY sends. Rows are converted as they are
/// written: Rust values for a whole chunk took about three times its Arrow arrays (a `String` per
/// text cell), memory STRATA_STREAM_MEMORY_MB did not count (T8).
pub enum CellColumn {
    Int2(Int16Array),
    Int4(Int32Array),
    Int8(Int64Array),
    Float4(Float32Array),
    Float8(Float64Array),
    Text(StringArray),
    Jsonb(StringArray),
    Bool(BooleanArray),
    Date(Date32Array),
    Timestamp(TimestampMicrosecondArray),
    TimestampTz(TimestampMicrosecondArray),
    Time(Time64MicrosecondArray),
    Interval(IntervalMonthDayNanoArray),
    Numeric(Decimal128Array, u32),
    Vector(ListArray),
    Uuid(StringArray),
    Mac(StringArray),
    Inet(StringArray),
    Ts(StringArray),
    Range(StringArray),
    Bits(StringArray),
    Json(StringArray),
    Xml(StringArray),
    Geo(StringArray),
    Jsonpath(StringArray),
    NumericText(StringArray),
    Bytea(BinaryArray),
    Oid(UInt32Array),
    Money(Int64Array),
    Timetz(Int64Array),
    Char(StringArray),
    /// The arrays, each of its elements in row-major order, their values as a column of the
    /// element type, its type on the wire, and each array's dimensions.
    Array(ListArray, Box<CellColumn>, Type, Vec<Vec<i32>>),
}

impl CellColumn {
    pub fn from_array(ty: PgType, array: &ArrayRef) -> Result<Self> {
        // DataFusion already casts INSERT input to the table schema, which makes this a no-op;
        // it still guards against string view / large string variants reaching the downcasts.
        if let PgType::Composite { .. } = ty {
            anyhow::bail!("a composite goes to the leaves as its text");
        }
        let array = cast(array, &ty.arrow())?;
        Ok(match ty {
            PgType::Composite { .. } => unreachable!("refused above"),
            PgType::Int2 => Self::Int2(array.as_primitive::<Int16Type>().clone()),
            PgType::Int4 => Self::Int4(array.as_primitive::<Int32Type>().clone()),
            PgType::Int8 => Self::Int8(array.as_primitive::<Int64Type>().clone()),
            PgType::Float4 => Self::Float4(array.as_primitive::<Float32Type>().clone()),
            PgType::Float8 => Self::Float8(array.as_primitive::<Float64Type>().clone()),
            PgType::Text | PgType::Varchar { .. } | PgType::Bpchar { .. } => {
                Self::Text(array.as_string::<i32>().clone())
            }
            // Its keys, which the leaves' domain holds.
            PgType::Enum { .. } => Self::Text(crate::enums::keys(&array)),
            // Assigned as Postgres assigns text to a name, cut to 63 bytes: namerecv refuses a
            // longer one.
            PgType::Name => Self::Text(crate::pgtypes::names(&array)?.as_string::<i32>().clone()),
            PgType::Jsonb => Self::Jsonb(array.as_string::<i32>().clone()),
            PgType::Bool => Self::Bool(array.as_boolean().clone()),
            PgType::Date => Self::Date(array.as_primitive::<Date32Type>().clone()),
            PgType::Timestamp => {
                Self::Timestamp(array.as_primitive::<TimestampMicrosecondType>().clone())
            }
            PgType::TimestampTz => {
                Self::TimestampTz(array.as_primitive::<TimestampMicrosecondType>().clone())
            }
            PgType::Time => Self::Time(array.as_primitive::<Time64MicrosecondType>().clone()),
            PgType::Interval => {
                Self::Interval(array.as_primitive::<IntervalMonthDayNanoType>().clone())
            }
            PgType::Numeric { scale, .. } => Self::Numeric(
                array.as_primitive::<Decimal128Type>().clone(),
                u32::from(scale),
            ),
            PgType::Vector { .. } => Self::Vector(array.as_list::<i32>().clone()),
            PgType::Uuid => Self::Uuid(array.as_string::<i32>().clone()),
            PgType::Macaddr | PgType::Macaddr8 => Self::Mac(array.as_string::<i32>().clone()),
            PgType::Inet | PgType::Cidr => Self::Inet(array.as_string::<i32>().clone()),
            PgType::Tsvector | PgType::Tsquery => Self::Ts(array.as_string::<i32>().clone()),
            PgType::Range(_) => Self::Range(array.as_string::<i32>().clone()),
            PgType::Bit { .. } | PgType::Varbit { .. } => {
                Self::Bits(array.as_string::<i32>().clone())
            }
            PgType::Json => Self::Json(array.as_string::<i32>().clone()),
            PgType::Xml => Self::Xml(array.as_string::<i32>().clone()),
            PgType::Geo(_) => Self::Geo(array.as_string::<i32>().clone()),
            PgType::Jsonpath => Self::Jsonpath(array.as_string::<i32>().clone()),
            PgType::NumericText { .. } => Self::NumericText(array.as_string::<i32>().clone()),
            PgType::Bytea => Self::Bytea(array.as_binary::<i32>().clone()),
            PgType::Oid => Self::Oid(array.as_primitive::<UInt32Type>().clone()),
            PgType::Reg(_) => Self::Oid((array.as_primitive::<Int32Type>()).unary(|v| v as u32)),
            PgType::Money => Self::Money(array.as_primitive::<Int64Type>().clone()),
            PgType::Timetz => Self::Timetz(array.as_primitive::<Int64Type>().clone()),
            PgType::Char => Self::Char(array.as_string::<i32>().clone()),
            PgType::Array(element, _) => {
                // A multidimensional array's elements in row-major order, its dimensions
                // written in the array's header (ArrayCell).
                let (list, dims) = crate::multidim::flatten(array.as_list::<i32>())?;
                let values = Self::from_array(element.ty(), list.values())?;
                Self::Array(list, Box::new(values), element.ty().wire(), dims)
            }
        })
    }

    pub fn get(&self, row: usize) -> Result<Cell<'_>> {
        fn at<T: ArrowPrimitiveType>(array: &PrimitiveArray<T>, row: usize) -> Option<T::Native> {
            array.is_valid(row).then(|| array.value(row))
        }
        Ok(match self {
            Self::Int2(a) => Cell::Int2(at(a, row)),
            Self::Int4(a) => Cell::Int4(at(a, row)),
            Self::Int8(a) => Cell::Int8(at(a, row)),
            Self::Float4(a) => Cell::Float4(at(a, row).map(normalize_f32)),
            Self::Float8(a) => Cell::Float8(at(a, row).map(normalize_f64)),
            Self::Text(a) => Cell::Text(a.is_valid(row).then(|| a.value(row))),
            Self::Jsonb(a) => Cell::Jsonb(a.is_valid(row).then(|| JsonbText(a.value(row)))),
            Self::Bool(a) => Cell::Bool(a.is_valid(row).then(|| a.value(row))),
            Self::Date(a) => Cell::Date(at(a, row).map(Days)),
            Self::Timestamp(a) => Cell::Timestamp(at(a, row).map(Micros)),
            Self::TimestampTz(a) => Cell::TimestampTz(at(a, row).map(Micros)),
            Self::Time(a) => Cell::Time(at(a, row).map(TimeMicros)),
            Self::Interval(a) => Cell::Interval(at(a, row).map(IntervalParts)),
            Self::Numeric(a, scale) => Cell::Numeric(
                at(a, row)
                    .map(|v| Decimal::try_from_i128_with_scale(v, *scale))
                    .transpose()?,
            ),
            Self::Vector(a) => {
                let values = a.values().as_primitive::<Float32Type>().values();
                let offsets = a.value_offsets();
                Cell::Vector(a.is_valid(row).then(|| {
                    crate::vector::Elements(
                        &values[offsets[row] as usize..offsets[row + 1] as usize],
                    )
                }))
            }
            Self::Uuid(a) => Cell::Uuid(
                a.is_valid(row)
                    .then(|| crate::pgtypes::UuidCell(a.value(row))),
            ),
            Self::Mac(a) => Cell::Mac(
                a.is_valid(row)
                    .then(|| crate::macaddr::MacCell(a.value(row))),
            ),
            Self::Inet(a) => {
                Cell::Inet(a.is_valid(row).then(|| crate::inet::InetCell(a.value(row))))
            }
            Self::Range(a) => Cell::Range(
                a.is_valid(row)
                    .then(|| crate::range::RangeCell(a.value(row))),
            ),
            Self::Ts(a) => Cell::Ts(
                a.is_valid(row)
                    .then(|| crate::tsearch::TsCell(a.value(row))),
            ),
            Self::Bits(a) => {
                Cell::Bits(a.is_valid(row).then(|| crate::bits::BitCell(a.value(row))))
            }
            Self::Json(a) => Cell::Json(
                a.is_valid(row)
                    .then(|| crate::pgtypes::JsonText(a.value(row))),
            ),
            Self::Xml(a) => Cell::Xml(a.is_valid(row).then(|| crate::xml::XmlText(a.value(row)))),
            Self::Geo(a) => Cell::Geo(a.is_valid(row).then(|| crate::geo::GeoCell(a.value(row)))),
            Self::Jsonpath(a) => Cell::Jsonpath(
                a.is_valid(row)
                    .then(|| crate::pgtypes::JsonpathText(a.value(row))),
            ),
            Self::NumericText(a) => Cell::NumericText(
                a.is_valid(row)
                    .then(|| crate::numeric::NumericCell(a.value(row))),
            ),
            Self::Bytea(a) => Cell::Bytea(a.is_valid(row).then(|| a.value(row))),
            Self::Oid(a) => Cell::Oid(at(a, row)),
            Self::Money(a) => Cell::Money(at(a, row).map(crate::money::Cents)),
            Self::Timetz(a) => Cell::Timetz(at(a, row).map(crate::timetz::Timetz)),
            Self::Char(a) => Cell::Char(
                (a.is_valid(row))
                    .then(|| crate::pgtypes::char_byte(a.value(row)))
                    .transpose()?,
            ),
            Self::Array(a, values, element, dims) => {
                let offsets = a.value_offsets();
                Cell::Array(a.is_valid(row).then(|| crate::pgtypes::ArrayCell {
                    values,
                    start: offsets[row] as usize,
                    end: offsets[row + 1] as usize,
                    element: element.clone(),
                    dims: &dims[row],
                }))
            }
        })
    }
}

/// The value in one row of a `CellColumn`.
#[derive(Debug)]
pub enum Cell<'a> {
    Int2(Option<i16>),
    Int4(Option<i32>),
    Int8(Option<i64>),
    Float4(Option<f32>),
    Float8(Option<f64>),
    Text(Option<&'a str>),
    Jsonb(Option<JsonbText<'a>>),
    Bool(Option<bool>),
    Date(Option<Days>),
    Timestamp(Option<Micros>),
    TimestampTz(Option<Micros>),
    Time(Option<TimeMicros>),
    Interval(Option<IntervalParts>),
    Numeric(Option<Decimal>),
    Vector(Option<crate::vector::Elements<'a>>),
    Uuid(Option<crate::pgtypes::UuidCell<'a>>),
    Mac(Option<crate::macaddr::MacCell<'a>>),
    Inet(Option<crate::inet::InetCell<'a>>),
    Ts(Option<crate::tsearch::TsCell<'a>>),
    Range(Option<crate::range::RangeCell<'a>>),
    Bits(Option<crate::bits::BitCell<'a>>),
    Json(Option<crate::pgtypes::JsonText<'a>>),
    Xml(Option<crate::xml::XmlText<'a>>),
    Geo(Option<crate::geo::GeoCell<'a>>),
    Jsonpath(Option<crate::pgtypes::JsonpathText<'a>>),
    NumericText(Option<crate::numeric::NumericCell<'a>>),
    Bytea(Option<&'a [u8]>),
    Oid(Option<u32>),
    Money(Option<crate::money::Cents>),
    Timetz(Option<crate::timetz::Timetz>),
    /// The byte, as tokio-postgres sends a `"char"`.
    Char(Option<i8>),
    Array(Option<crate::pgtypes::ArrayCell<'a>>),
}

impl Cell<'_> {
    pub fn is_null(&self) -> bool {
        match self {
            Self::Int2(v) => v.is_none(),
            Self::Int4(v) => v.is_none(),
            Self::Int8(v) => v.is_none(),
            Self::Float4(v) => v.is_none(),
            Self::Float8(v) => v.is_none(),
            Self::Text(v) => v.is_none(),
            Self::Jsonb(v) => v.is_none(),
            Self::Bool(v) => v.is_none(),
            Self::Date(v) => v.is_none(),
            Self::Timestamp(v) => v.is_none(),
            Self::TimestampTz(v) => v.is_none(),
            Self::Time(v) => v.is_none(),
            Self::Interval(v) => v.is_none(),
            Self::Numeric(v) => v.is_none(),
            Self::Vector(v) => v.is_none(),
            Self::Uuid(v) => v.is_none(),
            Self::Mac(v) => v.is_none(),
            Self::Inet(v) => v.is_none(),
            Self::Ts(v) => v.is_none(),
            Self::Range(v) => v.is_none(),
            Self::Bits(v) => v.is_none(),
            Self::Json(v) => v.is_none(),
            Self::Xml(v) => v.is_none(),
            Self::Geo(v) => v.is_none(),
            Self::Jsonpath(v) => v.is_none(),
            Self::NumericText(v) => v.is_none(),
            Self::Bytea(v) => v.is_none(),
            Self::Oid(v) => v.is_none(),
            Self::Money(v) => v.is_none(),
            Self::Timetz(v) => v.is_none(),
            Self::Char(v) => v.is_none(),
            Self::Array(v) => v.is_none(),
        }
    }

    fn value(&self) -> &(dyn ToSql + Sync) {
        match self {
            Self::Int2(v) => v,
            Self::Int4(v) => v,
            Self::Int8(v) => v,
            Self::Float4(v) => v,
            Self::Float8(v) => v,
            Self::Text(v) => v,
            Self::Jsonb(v) => v,
            Self::Bool(v) => v,
            Self::Date(v) => v,
            Self::Timestamp(v) => v,
            Self::TimestampTz(v) => v,
            Self::Time(v) => v,
            Self::Interval(v) => v,
            Self::Numeric(v) => v,
            Self::Vector(v) => v,
            Self::Uuid(v) => v,
            Self::Mac(v) => v,
            Self::Inet(v) => v,
            Self::Ts(v) => v,
            Self::Range(v) => v,
            Self::Bits(v) => v,
            Self::Json(v) => v,
            Self::Xml(v) => v,
            Self::Geo(v) => v,
            Self::Jsonpath(v) => v,
            Self::NumericText(v) => v,
            Self::Bytea(v) => v,
            Self::Oid(v) => v,
            Self::Money(v) => v,
            Self::Timetz(v) => v,
            Self::Char(v) => v,
            Self::Array(v) => v,
        }
    }
}

type BoxError = Box<dyn std::error::Error + Sync + Send>;

/// Postgres's epoch, 2000-01-01, in µs and in days from Arrow's, 1970-01-01.
pub const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;
const PG_EPOCH_DAYS: i32 = 10_957;

/// A timestamp or timestamptz as Arrow holds it, µs from 1970-01-01, through Postgres's binary
/// form, µs from 2000-01-01. ±infinity, i64's ends there, are i64's ends here too: they order
/// before and after every other value, as in Postgres, and come back as they went.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Micros(pub i64);

impl<'a> FromSql<'a> for Micros {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
        let v = i64::from_be_bytes(raw.try_into()?);
        Ok(Self(match v {
            i64::MAX | i64::MIN => v,
            // Postgres's last years (past 294247) are past Arrow's.
            v => v
                .checked_add(PG_EPOCH_MICROS)
                .ok_or("timestamp out of range")?,
        }))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::TIMESTAMP || *ty == Type::TIMESTAMPTZ
    }
}

impl ToSql for Micros {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        let v = match self.0 {
            i64::MAX | i64::MIN => self.0,
            v => v - PG_EPOCH_MICROS,
        };
        out.extend_from_slice(&v.to_be_bytes());
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::TIMESTAMP || *ty == Type::TIMESTAMPTZ
    }

    tokio_postgres::types::to_sql_checked!();
}

/// A date as Arrow's Date32 holds it, days from 1970-01-01, through Postgres's, days from
/// 2000-01-01; ±infinity are i32's ends on both sides, as Micros's are i64's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Days(pub i32);

impl<'a> FromSql<'a> for Days {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
        let v = i32::from_be_bytes(raw.try_into()?);
        Ok(Self(match v {
            i32::MAX | i32::MIN => v,
            v => v.checked_add(PG_EPOCH_DAYS).ok_or("date out of range")?,
        }))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::DATE
    }
}

impl ToSql for Days {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        let v = match self.0 {
            i32::MAX | i32::MIN => self.0,
            v => v - PG_EPOCH_DAYS,
        };
        out.extend_from_slice(&v.to_be_bytes());
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::DATE
    }

    tokio_postgres::types::to_sql_checked!();
}

/// A time as Arrow's Time64(µs) holds it and Postgres's binary form is: µs since midnight, which
/// chrono's NaiveTime would refuse for 24:00:00.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeMicros(pub i64);

impl<'a> FromSql<'a> for TimeMicros {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
        Ok(Self(i64::from_be_bytes(raw.try_into()?)))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::TIME
    }
}

impl ToSql for TimeMicros {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        out.extend_from_slice(&self.0.to_be_bytes());
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::TIME
    }

    tokio_postgres::types::to_sql_checked!();
}

/// An interval as Arrow's MonthDayNano holds it, through Postgres's binary form: µs, days,
/// months. Postgres 17's infinities, every field at its end there, are every field's end here
/// (datetime.rs INTERVAL_INFINITY).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IntervalParts(pub IntervalMonthDayNano);

impl<'a> FromSql<'a> for IntervalParts {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
        let raw: &[u8; 16] = raw.try_into()?;
        let micros = i64::from_be_bytes(raw[..8].try_into()?);
        let days = i32::from_be_bytes(raw[8..12].try_into()?);
        let months = i32::from_be_bytes(raw[12..].try_into()?);
        let nanoseconds = match micros {
            i64::MAX | i64::MIN => micros,
            // Past ±106 days of µs, which nanoseconds do not hold; Postgres's own interval
            // holds ±292 thousand years of them.
            micros => micros
                .checked_mul(1_000)
                .ok_or("interval out of range for strata: its time past 106751 days")?,
        };
        Ok(Self(IntervalMonthDayNano::new(months, days, nanoseconds)))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::INTERVAL
    }
}

impl ToSql for IntervalParts {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        out.extend_from_slice(&crate::timezone::interval_send(self.0));
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::INTERVAL
    }

    tokio_postgres::types::to_sql_checked!();
}

/// A jsonb value as its text: jsonb's binary format is a version byte, 1, then the text, which
/// Postgres parses (and so validates) on the way in.
#[derive(Debug)]
pub struct JsonbText<'a>(pub &'a str);

const JSONB_VERSION: u8 = 1;

impl<'a> FromSql<'a> for JsonbText<'a> {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
        match raw.split_first() {
            Some((&JSONB_VERSION, text)) => Ok(Self(std::str::from_utf8(text)?)),
            _ => Err("unsupported jsonb version".into()),
        }
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::JSONB
    }
}

impl ToSql for JsonbText<'_> {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        out.extend_from_slice(&[JSONB_VERSION]);
        out.extend_from_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::JSONB
    }

    tokio_postgres::types::to_sql_checked!();
}

impl ToSql for Cell<'_> {
    fn to_sql(&self, ty: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        self.value().to_sql_checked(ty, out)
    }

    // Any type here: the value inside checks the column's type in to_sql_checked.
    fn accepts(_: &Type) -> bool {
        true
    }

    fn to_sql_checked(&self, ty: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        self.value().to_sql_checked(ty, out)
    }
}

// Floats are stored without -0 and with one NaN. DataFusion compares floats in IEEE total order
// (-0 < 0, a NaN with the sign bit set below everything), the leaves by value (-0 = 0, every NaN
// equal and greatest); on the values left, the two agree.
pub fn normalize_f64(v: f64) -> f64 {
    if v == 0.0 {
        0.0
    } else if v.is_nan() {
        f64::NAN
    } else {
        v
    }
}

pub fn normalize_f32(v: f32) -> f32 {
    if v == 0.0 {
        0.0
    } else if v.is_nan() {
        f32::NAN
    } else {
        v
    }
}

/// `strata_float_key(x)`: a float as Postgres compares it, -0 as 0 and every NaN as one
/// (normalize_f64). DataFusion compares floats in IEEE total order, where a computed -0 is less
/// than 0 and the NaN `-v` makes of a NaN less than every number; the leaves compare them, as
/// Postgres does, by value. Comparisons and ORDER BY read a computed float through it
/// (pg_float_comparisons); stored floats and literals are normalized already. The leaves get its
/// argument (vector::LeafDialect).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FloatKey {
    signature: Signature,
}

pub const FLOAT_KEY: &str = "strata_float_key";

pub fn float_key() -> Arc<ScalarUDF> {
    static KEY: std::sync::OnceLock<Arc<ScalarUDF>> = std::sync::OnceLock::new();
    KEY.get_or_init(|| {
        Arc::new(ScalarUDF::new_from_impl(FloatKey {
            signature: Signature::uniform(
                1,
                vec![DataType::Float32, DataType::Float64],
                datafusion::logical_expr::Volatility::Immutable,
            ),
        }))
    })
    .clone()
}

impl ScalarUDFImpl for FloatKey {
    fn name(&self) -> &str {
        FLOAT_KEY
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion::error::Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::error::Result<ColumnarValue> {
        Ok(match &args.args[0] {
            ColumnarValue::Scalar(v) => ColumnarValue::Scalar(normalize_float(v.clone())),
            ColumnarValue::Array(a) => ColumnarValue::Array(match a.data_type() {
                DataType::Float64 => {
                    let a: Float64Array = a.as_primitive::<Float64Type>().unary(normalize_f64);
                    Arc::new(a)
                }
                DataType::Float32 => {
                    let a: Float32Array = a.as_primitive::<Float32Type>().unary(normalize_f32);
                    Arc::new(a)
                }
                other => {
                    return datafusion::common::internal_err!("{FLOAT_KEY} of {other}");
                }
            }),
        })
    }
}

/// Whether `e` is a float an expression computes, which may be -0 or a NaN `-v` made negative.
/// Not a distance (vector.rs): ordered by one, the leaves scan an index.
fn float_computed(e: &Expr, schema: &DFSchema) -> bool {
    let mut inner = e;
    while let Expr::Cast(Cast { expr, .. })
    | Expr::Alias(datafusion::logical_expr::expr::Alias { expr, .. }) = inner
    {
        inner = expr;
    }
    let plain = match inner {
        Expr::Column(_)
        | Expr::Literal(..)
        | Expr::Placeholder(_)
        | Expr::OuterReferenceColumn(..) => true,
        Expr::ScalarFunction(f) => f.name() == FLOAT_KEY || crate::vector::is_distance(f.name()),
        _ => false,
    };
    !plain
        && matches!(
            e.get_type(schema),
            Ok(DataType::Float32 | DataType::Float64)
        )
}

/// A text literal compared with a date, timestamp, timestamptz, time or interval is of that type,
/// as Postgres reads an unknown literal: `t = 'infinity'`. DataFusion's coercion would cast both sides to a
/// timestamp in nanoseconds, where a timestamp's ±infinity (types Micros) overflows, and read the
/// text with Arrow's cast, which takes no `infinity`; the cast to the column's own type is the
/// Casts rule's (pgtypes strata_text_in).
pub fn pg_datetime_literals(plan: LogicalPlan) -> datafusion::error::Result<LogicalPlan> {
    let plan = plan.transform_up_with_subqueries(|plan| {
        if plan.inputs().is_empty() {
            return Ok(Transformed::no(plan));
        }
        let schema = merge_schema(&plan.inputs());
        let datetime = |e: &Expr| match e.get_type(&schema) {
            Ok(
                ty @ (DataType::Timestamp(..)
                | DataType::Date32
                | DataType::Time64(_)
                | DataType::Interval(IntervalUnit::MonthDayNano)),
            ) => Some(ty),
            _ => None,
        };
        // `text`, a text literal, as `ty`; anything else as it is.
        let typed = |text: Box<Expr>, ty: &Option<DataType>| -> (Box<Expr>, bool) {
            match (text.as_ref(), ty) {
                (Expr::Literal(ScalarValue::Utf8(Some(_)), _), Some(ty)) => {
                    (Box::new(Expr::Cast(Cast::new(text, ty.clone()))), true)
                }
                _ => (text, false),
            }
        };
        let names = NamePreserver::new(&plan);
        let plan = plan.map_expressions(|expr| {
            let name = names.save(&expr);
            let rewritten = expr.transform_up(|e| {
                Ok(match e {
                    Expr::BinaryExpr(BinaryExpr { left, op, right }) if comparison(op) => {
                        let (lt, rt) = (datetime(&left), datetime(&right));
                        let (left, l) = typed(left, &rt);
                        let (right, r) = typed(right, &lt);
                        Transformed::new_transformed(
                            Expr::BinaryExpr(BinaryExpr { left, op, right }),
                            l || r,
                        )
                    }
                    Expr::Between(b) => {
                        let ty = datetime(&b.expr);
                        let (low, l) = typed(b.low, &ty);
                        let (high, h) = typed(b.high, &ty);
                        Transformed::new_transformed(
                            Expr::Between(Between {
                                expr: b.expr,
                                negated: b.negated,
                                low,
                                high,
                            }),
                            l || h,
                        )
                    }
                    Expr::InList(l) => {
                        let ty = datetime(&l.expr);
                        let mut changed = false;
                        let list = (l.list.into_iter())
                            .map(|e| {
                                let (e, c) = typed(Box::new(e), &ty);
                                changed |= c;
                                *e
                            })
                            .collect();
                        Transformed::new_transformed(
                            Expr::InList(InList {
                                expr: l.expr,
                                list,
                                negated: l.negated,
                            }),
                            changed,
                        )
                    }
                    e => Transformed::no(e),
                })
            })?;
            Ok(rewritten.update_data(|e| name.restore(e)))
        })?;
        match plan.transformed {
            true => plan.map_data(|p| p.recompute_schema()),
            false => Ok(plan),
        }
    })?;
    Ok(plan.data)
}

/// Whether `op` compares its operands.
pub fn comparison(op: Operator) -> bool {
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

/// Comparisons (`=`, `<`, BETWEEN, IN, IS DISTINCT FROM) and ORDER BY read a computed float as
/// strata_float_key gives it: `v * -1 = 0` holds for v = 0, and `-v`, v NaN, sorts last, as in
/// Postgres. A column or literal holds no -0 and one NaN already, and is left alone: the
/// expression stays one the JIT compiles and the leaves' indexes serve.
pub fn pg_float_comparisons(plan: LogicalPlan) -> datafusion::error::Result<LogicalPlan> {
    let mut changed = false;
    let plan = plan.transform_up_with_subqueries(|plan| {
        if plan.inputs().is_empty() {
            return Ok(Transformed::no(plan));
        }
        let schema = merge_schema(&plan.inputs());
        let computed = |e: &Expr| float_computed(e, &schema);
        let key = |e: Box<Expr>| -> Box<Expr> {
            match computed(&e) {
                true => Box::new(float_key().call(vec![*e])),
                false => e,
            }
        };
        // ORDER BY a computed column of the SELECT list sorts the Projection's column.
        let projected: Option<HashMap<datafusion::common::Column, bool>> = match &plan {
            LogicalPlan::Sort(sort) => match sort.input.as_ref() {
                LogicalPlan::Projection(p) => Some(
                    p.schema
                        .columns()
                        .into_iter()
                        .zip(&p.expr)
                        .map(|(c, e)| (c, float_computed(e, p.input.schema())))
                        .collect(),
                ),
                _ => Some(HashMap::new()),
            },
            _ => None,
        };
        let sorted = |e: &Expr| match (&projected, e) {
            (None, _) => false,
            (Some(projected), Expr::Column(c)) => projected.get(c).copied().unwrap_or(false),
            (Some(_), e) => computed(e),
        };
        let names = NamePreserver::new(&plan);
        let plan = plan.map_expressions(|expr| {
            let name = names.save(&expr);
            let expr = if sorted(&expr) {
                Transformed::yes(float_key().call(vec![expr]))
            } else {
                Transformed::no(expr)
            };
            let rewritten = expr.transform_data(|expr| {
                expr.transform_up(|e| {
                    Ok(match e {
                        Expr::BinaryExpr(BinaryExpr { left, op, right })
                            if matches!(
                                op,
                                Operator::Eq
                                    | Operator::NotEq
                                    | Operator::Lt
                                    | Operator::LtEq
                                    | Operator::Gt
                                    | Operator::GtEq
                                    | Operator::IsDistinctFrom
                                    | Operator::IsNotDistinctFrom
                            ) && (computed(&left) || computed(&right)) =>
                        {
                            Transformed::yes(Expr::BinaryExpr(BinaryExpr {
                                left: key(left),
                                op,
                                right: key(right),
                            }))
                        }
                        Expr::Between(b)
                            if computed(&b.expr) || computed(&b.low) || computed(&b.high) =>
                        {
                            Transformed::yes(Expr::Between(Between {
                                expr: key(b.expr),
                                negated: b.negated,
                                low: key(b.low),
                                high: key(b.high),
                            }))
                        }
                        Expr::InList(l) if computed(&l.expr) || l.list.iter().any(computed) => {
                            Transformed::yes(Expr::InList(InList {
                                expr: key(l.expr),
                                list: l.list.into_iter().map(|e| *key(Box::new(e))).collect(),
                                negated: l.negated,
                            }))
                        }
                        e => Transformed::no(e),
                    })
                })
            })?;
            Ok(rewritten.update_data(|e| name.restore(e)))
        })?;
        changed |= plan.transformed;
        if changed {
            plan.data.recompute_schema().map(Transformed::yes)
        } else {
            Ok(plan)
        }
    })?;
    Ok(plan.data)
}

/// A float value normalized as `NormalizeFloatLiterals` normalizes a literal; others as they are.
pub fn normalize_float(value: ScalarValue) -> ScalarValue {
    match value {
        ScalarValue::Float64(Some(v)) => ScalarValue::Float64(Some(normalize_f64(v))),
        ScalarValue::Float32(Some(v)) => ScalarValue::Float32(Some(normalize_f32(v))),
        other => other,
    }
}

/// Normalizes float literals like stored floats, so that `v <= -0` means the same in DataFusion
/// and on the leaves. Registered after the built-in rules, which fold `CAST('-0' AS DOUBLE)` into
/// a literal.
#[derive(Debug)]
pub struct NormalizeFloatLiterals;

impl OptimizerRule for NormalizeFloatLiterals {
    fn name(&self) -> &str {
        "strata_normalize_float_literals"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> datafusion::error::Result<Transformed<LogicalPlan>> {
        // The plan's schemas name unaliased literals by value (`Float64(-0)`); those names stay.
        let names = NamePreserver::new(&plan);
        plan.map_expressions(|expr| {
            let name = names.save(&expr);
            let normalized = expr.transform(|e| {
                Ok(match e {
                    Expr::Literal(ScalarValue::Float64(Some(v)), metadata)
                        if normalize_f64(v).to_bits() != v.to_bits() =>
                    {
                        let v = ScalarValue::Float64(Some(normalize_f64(v)));
                        Transformed::yes(Expr::Literal(v, metadata))
                    }
                    Expr::Literal(ScalarValue::Float32(Some(v)), metadata)
                        if normalize_f32(v).to_bits() != v.to_bits() =>
                    {
                        let v = ScalarValue::Float32(Some(normalize_f32(v)));
                        Transformed::yes(Expr::Literal(v, metadata))
                    }
                    e => Transformed::no(e),
                })
            })?;
            Ok(normalized.update_data(|e| name.restore(e)))
        })
    }
}

/// The literal as the decimal its shortest text spells; `None` if Decimal128 cannot hold it.
fn decimal_literal(value: &ScalarValue) -> Option<ScalarValue> {
    // Display writes the shortest text that reads back as the same float, and no exponent.
    let text = match value {
        ScalarValue::Float64(Some(v)) if v.is_finite() => v.to_string(),
        ScalarValue::Float32(Some(v)) if v.is_finite() => v.to_string(),
        _ => return None,
    };
    let scale = text
        .split_once('.')
        .map_or(0, |(_, fraction)| fraction.len());
    let precision = text.chars().filter(char::is_ascii_digit).count();
    let mantissa: i128 = text.replace('.', "").parse().ok()?;
    (precision <= 38).then(|| ScalarValue::Decimal128(Some(mantissa), precision as u8, scale as i8))
}

/// A double for a numeric value compared with a float, as Postgres casts it; for a decimal literal,
/// the double its text reads as.
fn double_of(e: &mut Expr) {
    let double = match e {
        Expr::Literal(ScalarValue::Decimal128(Some(v), _, scale), _) => {
            Decimal::try_from_i128_with_scale(*v, *scale as u32)
                .ok()
                .and_then(|d| d.to_string().parse::<f64>().ok())
                .map(lit)
        }
        _ => None,
    };
    *e = double.unwrap_or_else(|| Expr::Cast(Cast::new(Box::new(e.clone()), DataType::Float64)));
}

/// Integer literals that fit an int4 are int4, as in Postgres: `SELECT 1` and `int4_col + 1` are
/// int4 there and `2147483647 + 1` overflows (22003), where DataFusion reads every integer literal
/// as an int8. Before type coercion, as pg_numeric_coercion, so that the columns described to the
/// client are int4 as well. Left as they are: LIMIT and OFFSET, which DataFusion evaluates only as
/// int8; an INSERT's VALUES, typed as the table's columns already, its schema with them; and the
/// arguments of the json functions, whose crate takes only int8 and uint64 indexes and coerces
/// none.
pub fn pg_int_literals(plan: LogicalPlan) -> datafusion::error::Result<LogicalPlan> {
    let insert_values = matches!(&plan, LogicalPlan::Dml(dml)
        if matches!(dml.op, WriteOp::Insert(_)) && values_below(&dml.input));
    let mut changed = false;
    let plan = plan.transform_up_with_subqueries(|plan| {
        let plan = match plan {
            LogicalPlan::Limit(_) => Transformed::no(plan),
            LogicalPlan::Values(_) if insert_values => Transformed::no(plan),
            LogicalPlan::Values(values) => int4_values(values)?,
            LogicalPlan::Aggregate(aggregate)
                if (aggregate.group_expr.iter()).any(|e| matches!(e, Expr::GroupingSet(_))) =>
            {
                grouping_set_int4(aggregate)?
            }
            plan => {
                let names = NamePreserver::new(&plan);
                plan.map_expressions(|expr| {
                    let name = names.save(&expr);
                    let rewritten = int4_literals(expr)?;
                    Ok(rewritten.update_data(|e| name.restore(e)))
                })?
            }
        };
        changed |= plan.transformed;
        if !changed {
            return Ok(plan);
        }
        match plan.data {
            LogicalPlan::RecursiveQuery(query) => recursive_types(query).map(Transformed::yes),
            plan => plan.recompute_schema().map(Transformed::yes),
        }
    })?;
    Ok(plan.data)
}

/// An aggregate of ROLLUP, CUBE or GROUPING SETS with int4 literals (pg_int_literals). Each
/// member of a set names a column of the aggregate's, which the plan above reads by that name: a
/// member whose literals change keeps its name as an alias, where NamePreserver would alias the
/// whole set (`ROLLUP (a + 1)`, read above as `da.a + Int64(1)`).
fn grouping_set_int4(
    aggregate: datafusion::logical_expr::Aggregate,
) -> datafusion::error::Result<Transformed<LogicalPlan>> {
    let mut changed = false;
    let mut member = |e: Expr| -> datafusion::error::Result<Expr> {
        let name = e.schema_name().to_string();
        let rewritten = int4_literals(e)?;
        changed |= rewritten.transformed;
        Ok(match rewritten.transformed {
            true => rewritten.data.alias(name),
            false => rewritten.data,
        })
    };
    let mut group = Vec::with_capacity(aggregate.group_expr.len());
    for e in aggregate.group_expr {
        group.push(match e {
            Expr::GroupingSet(GroupingSet::Rollup(exprs)) => {
                Expr::GroupingSet(GroupingSet::Rollup(
                    exprs
                        .into_iter()
                        .map(&mut member)
                        .collect::<Result<_, _>>()?,
                ))
            }
            Expr::GroupingSet(GroupingSet::Cube(exprs)) => Expr::GroupingSet(GroupingSet::Cube(
                exprs
                    .into_iter()
                    .map(&mut member)
                    .collect::<Result<_, _>>()?,
            )),
            Expr::GroupingSet(GroupingSet::GroupingSets(lists)) => {
                Expr::GroupingSet(GroupingSet::GroupingSets(
                    (lists.into_iter())
                        .map(|list| list.into_iter().map(&mut member).collect())
                        .collect::<Result<_, _>>()?,
                ))
            }
            e => member(e)?,
        });
    }
    let mut aggregates = Vec::with_capacity(aggregate.aggr_expr.len());
    for e in aggregate.aggr_expr {
        let name = NamePreserver::new_for_projection().save(&e);
        let rewritten = int4_literals(e)?;
        changed |= rewritten.transformed;
        aggregates.push(name.restore(rewritten.data));
    }
    let plan = LogicalPlan::Aggregate(datafusion::logical_expr::Aggregate::try_new(
        aggregate.input,
        group,
        aggregates,
    )?);
    Ok(match changed {
        true => Transformed::yes(plan),
        false => Transformed::no(plan),
    })
}

/// `expr` with its integer literals that fit an int4 as int4s (pg_int_literals).
pub(crate) fn int4_literals(expr: Expr) -> datafusion::error::Result<Transformed<Expr>> {
    expr.transform_down(|e| {
        Ok(match e {
            Expr::ScalarFunction(f) if f.func.name().starts_with("json") => {
                Transformed::new(Expr::ScalarFunction(f), false, TreeNodeRecursion::Jump)
            }
            Expr::Literal(ScalarValue::Int64(Some(n)), metadata) if i32::try_from(n).is_ok() => {
                let int4 = ScalarValue::Int32(Some(n as i32));
                Transformed::yes(Expr::Literal(int4, metadata))
            }
            e => Transformed::no(e),
        })
    })
}

/// Whether `plan` is VALUES, under projections only: an INSERT's own rows.
fn values_below(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Values(_) => true,
        LogicalPlan::Projection(p) => values_below(&p.input),
        _ => false,
    }
}

/// VALUES with Postgres's int4 literals. A column is of select_common_type's type for its rows:
/// int4 when each row is an int4 (or NULL), int8 when one is larger (`VALUES (1), (2147483648)`).
fn int4_values(values: Values) -> datafusion::error::Result<Transformed<LogicalPlan>> {
    let empty = DFSchema::empty();
    let Values { schema, mut values } = values;
    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut changed = false;
    for (c, field) in schema.fields().iter().enumerate() {
        if field.data_type() != &DataType::Int64 {
            fields.push(Arc::clone(field));
            continue;
        }
        let rows = (values.iter())
            .map(|row| match &row[c] {
                Expr::Literal(ScalarValue::Int64(None), metadata) => {
                    Ok(Expr::Literal(ScalarValue::Int32(None), metadata.clone()))
                }
                e => Ok(int4_literals(e.clone())?.data),
            })
            .collect::<datafusion::error::Result<Vec<_>>>()?;
        let int4 = (rows.iter())
            .all(|e| matches!(e.get_type(&empty), Ok(DataType::Int32 | DataType::Null)));
        if !int4 {
            fields.push(Arc::clone(field));
            continue;
        }
        for (row, e) in values.iter_mut().zip(rows) {
            row[c] = e;
        }
        fields.push(Arc::new(
            field.as_ref().clone().with_data_type(DataType::Int32),
        ));
        changed = true;
    }
    if !changed {
        return Ok(Transformed::no(LogicalPlan::Values(Values {
            schema,
            values,
        })));
    }
    let schema = DFSchema::from_unqualified_fields(fields.into(), schema.metadata().clone())?;
    Ok(Transformed::yes(LogicalPlan::Values(Values {
        schema: Arc::new(schema),
        values,
    })))
}

/// `query` with its anchor's columns of the types the recursive term reads them as: those of the
/// work table, planned before the anchor's literals became int4 (`WITH RECURSIVE n(i) AS
/// (SELECT 1 UNION ALL SELECT i + 1 FROM n ...)` computes in int8). Its result is cast back to the
/// anchor's types, which Postgres gives the whole query: a value past them fails, as the recursive
/// term's arithmetic would in Postgres.
fn recursive_types(
    mut query: datafusion::logical_expr::RecursiveQuery,
) -> datafusion::error::Result<LogicalPlan> {
    let anchor = Arc::clone(query.static_term.schema());
    let recursive = query.recursive_term.schema();
    let differ = anchor.fields().len() == recursive.fields().len()
        && anchor
            .fields()
            .iter()
            .zip(recursive.fields())
            .any(|(a, r)| a.data_type() != r.data_type());
    if differ {
        let exprs = anchor
            .iter()
            .zip(recursive.fields())
            .map(|((qualifier, a), r)| {
                let column = Expr::Column(datafusion::common::Column::new(
                    qualifier.cloned(),
                    a.name(),
                ));
                match a.data_type() == r.data_type() {
                    true => column,
                    false => datafusion::logical_expr::cast(column, r.data_type().clone())
                        .alias(a.name()),
                }
            })
            .collect::<Vec<_>>();
        query.static_term = Arc::new(
            datafusion::logical_expr::LogicalPlanBuilder::from(query.static_term.as_ref().clone())
                .project(exprs)?
                .build()?,
        );
    }
    let plan = LogicalPlan::RecursiveQuery(query).recompute_schema()?;
    if !differ {
        return Ok(plan);
    }
    let exprs =
        plan.schema()
            .iter()
            .zip(anchor.fields())
            .map(|((qualifier, r), a)| {
                let column = Expr::Column(datafusion::common::Column::new(
                    qualifier.cloned(),
                    r.name(),
                ));
                match a.data_type() == r.data_type() {
                    true => column,
                    false => datafusion::logical_expr::cast(column, a.data_type().clone())
                        .alias(r.name()),
                }
            })
            .collect::<Vec<_>>();
    datafusion::logical_expr::LogicalPlanBuilder::from(plan)
        .project(exprs)?
        .build()
}

/// Where a float meets a numeric, Postgres' choices rather than DataFusion's:
/// - A float literal next to a numeric value is the decimal it was written as, which is what
///   Postgres and SingleStore read it as. DataFusion plans `1.005` as a double, 1.00499…: its cast
///   to numeric(10,2) gives 1.00 where they store 1.01, and `cost * 1.08` would be a double. Such
///   casts come from INSERT … VALUES and UPDATE … SET; the session reads most literals as decimals
///   already (exact_number_literals), so this is for those with an exponent past numeric and the
///   float parameters of the extended protocol.
/// - A numeric compared with a float is a double: DataFusion casts the float to a decimal instead,
///   so `float_col = 0.1` failed on a row holding inf or NaN, and compared at the decimal's scale.
/// - A float4 meeting another number is a double, in arithmetic and comparisons alike: Postgres
///   has float4 operators only with float4 and float8, and float8 is the preferred type of the
///   others' implicit casts. DataFusion computed `real_col * 4` as float4 and compared
///   `real_col = 0.1` at float4's precision (T14 compiled checks).
///
/// Runs on the plan SQL gives, before type coercion, which then plans decimal arithmetic. Not an
/// analyzer rule: `cost - 0.01` becomes a numeric, and the columns a statement describes to the
/// client come from this plan, not the analyzed one.
pub fn pg_numeric_coercion(plan: LogicalPlan) -> datafusion::error::Result<LogicalPlan> {
    let decimal =
        |e: &Expr, schema: &DFSchema| matches!(e.get_type(schema), Ok(DataType::Decimal128(..)));
    let float = |e: &Expr, schema: &DFSchema| {
        matches!(
            e.get_type(schema),
            Ok(DataType::Float16 | DataType::Float32 | DataType::Float64)
        )
    };
    let float4 = |e: &Expr, schema: &DFSchema| matches!(e.get_type(schema), Ok(DataType::Float32));
    // Another number than a float4: a float4 next to it is computed as a double.
    let widens = |e: &Expr, schema: &DFSchema| matches!(e.get_type(schema), Ok(t) if t.is_numeric() && t != DataType::Float32);
    let to_float8 = |e: &mut Expr| {
        *e = Expr::Cast(Cast::new(Box::new(e.clone()), DataType::Float64));
        true
    };
    let to_decimal = |e: &mut Expr| {
        if let Expr::Literal(value, _) = e
            && let Some(d) = decimal_literal(value)
        {
            *e = lit(d);
            return true;
        }
        false
    };
    // From the first node rewritten on, every node above it takes its schema again: an input's
    // column may now be a numeric.
    let mut changed = false;
    let plan = plan.transform_up_with_subqueries(|plan| {
        // As type coercion takes it, without the outer query's columns: an expression on them has
        // no type here and is left as it is.
        let mut schema = merge_schema(&plan.inputs());
        if let LogicalPlan::TableScan(scan) = &plan {
            schema.merge(&DFSchema::try_from_qualified_schema(
                scan.table_name.clone(),
                &scan.source.schema(),
            )?);
        }
        let to_double = |e: &mut Expr| {
            let numeric = decimal(e, &schema);
            if numeric {
                double_of(e);
            }
            numeric
        };
        let names = NamePreserver::new(&plan);
        let plan = plan.map_expressions(|expr| {
            let name = names.save(&expr);
            let rewritten = expr.transform_up(|mut e| {
                let rewrote = match &mut e {
                    Expr::Cast(Cast { expr, field })
                        if matches!(field.data_type(), DataType::Decimal128(..)) =>
                    {
                        to_decimal(expr)
                    }
                    Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                        (decimal(right, &schema) && to_decimal(left))
                            || (decimal(left, &schema) && to_decimal(right))
                            || (matches!(
                                op,
                                Operator::Eq
                                    | Operator::NotEq
                                    | Operator::Lt
                                    | Operator::LtEq
                                    | Operator::Gt
                                    | Operator::GtEq
                                    | Operator::IsDistinctFrom
                                    | Operator::IsNotDistinctFrom
                            ) && ((float(left, &schema) && to_double(right))
                                || (float(right, &schema) && to_double(left))))
                            || (!op.is_logic_operator()
                                && ((float4(left, &schema)
                                    && widens(right, &schema)
                                    && to_float8(left))
                                    || (float4(right, &schema)
                                        && widens(left, &schema)
                                        && to_float8(right))))
                    }
                    Expr::Between(Between {
                        expr, low, high, ..
                    }) if float(expr, &schema) => {
                        // Not short-circuited: both bounds.
                        let doubled = to_double(low) | to_double(high);
                        let widened = float4(expr, &schema)
                            && (widens(low, &schema) || widens(high, &schema))
                            && to_float8(expr);
                        doubled | widened
                    }
                    Expr::InList(InList { expr, list, .. }) if float(expr, &schema) => {
                        let doubled = list
                            .iter_mut()
                            .fold(false, |any, item| to_double(item) | any);
                        let widened = float4(expr, &schema)
                            && list.iter().any(|item| widens(item, &schema))
                            && to_float8(expr);
                        doubled | widened
                    }
                    _ => false,
                };
                Ok(if rewrote {
                    Transformed::yes(e)
                } else {
                    Transformed::no(e)
                })
            })?;
            Ok(rewritten.update_data(|e| name.restore(e)))
        })?;
        changed |= plan.transformed;
        if changed {
            plan.data.recompute_schema().map(Transformed::yes)
        } else {
            Ok(plan)
        }
    })?;
    Ok(plan.data)
}

/// The session reads number literals past i64 and u64 as decimals (`parse_float_as_decimal`), as
/// Postgres does: `0.1 + 0.2` is 0.3, and 12345678901234567.89 keeps its digits. One with an
/// exponent is written out if numeric holds it (`1e3` is 1000; DataFusion would make it a decimal
/// of scale -3, and refuse `1e300`); past Decimal128's 28 digits, a literal is numeric's text
/// (numeric.rs), as exact as Postgres's.
pub fn exact_number_literals(statements: &mut Vec<Statement>) {
    let _ = visit_expressions_mut(statements, |expr| {
        if let SqlExpr::Value(ValueWithSpan {
            value: Value::Number(text, _),
            ..
        }) = expr
            && let Some(number) = pg_number(text)
        {
            *expr = number;
        }
        ControlFlow::<()>::Continue(())
    });
}

/// `ARRAY[...]::t[]` and `CAST(ARRAY[...] AS t[])` as Postgres's transformArrayExpr reads them:
/// the ARRAY's elements, a nested ARRAY's too, each cast to t, so that they need no common type
/// (`ARRAY[12.5::money, -3]::text[]` is `{$12.50,-3}`; cast as a whole, the ARRAY would refuse an
/// integer beside a money). Left alone where an element above the type's innermost level is no
/// ARRAY: it may be an array itself, which Postgres casts to the array type, and the text does not
/// tell; and where an ARRAY is empty, whose type is the cast's.
pub fn array_casts(statements: &mut Vec<Statement>) {
    use datafusion::sql::sqlparser::ast::{Array, ArrayElemTypeDef};

    fn element_of(def: &ArrayElemTypeDef) -> Option<(SqlType, usize)> {
        let ty = match def {
            ArrayElemTypeDef::SquareBracket(ty, _)
            | ArrayElemTypeDef::AngleBracket(ty)
            | ArrayElemTypeDef::Parenthesis(ty) => ty,
            ArrayElemTypeDef::None => return None,
        };
        match ty.as_ref() {
            SqlType::Array(inner) => element_of(inner).map(|(ty, n)| (ty, n + 1)),
            ty => Some((ty.clone(), 1)),
        }
    }
    fn castable(array: &Array, ndims: usize, level: usize) -> bool {
        !array.elem.is_empty()
            && array.elem.iter().all(|e| match e {
                SqlExpr::Array(inner) => castable(inner, ndims, level + 1),
                _ => level >= ndims,
            })
    }
    fn cast_elements(array: &mut Array, element: &SqlType, kind: &CastKind) {
        for e in &mut array.elem {
            match e {
                SqlExpr::Array(inner) => cast_elements(inner, element, kind),
                e => {
                    let value = std::mem::replace(e, SqlExpr::value(Value::Null));
                    *e = SqlExpr::Cast {
                        kind: kind.clone(),
                        expr: Box::new(value),
                        data_type: element.clone(),
                        array: false,
                        format: None,
                    };
                }
            }
        }
    }
    let _ = visit_expressions_mut(statements, |expr| {
        if let SqlExpr::Cast {
            kind: kind @ (CastKind::Cast | CastKind::DoubleColon),
            expr: inner,
            data_type: SqlType::Array(def),
            format: None,
            ..
        } = expr
            && let SqlExpr::Array(array) = inner.as_mut()
            // A bare `[...]` is a sub-array of an ARRAY, which Postgres cannot cast (42601).
            && array.named
            && let Some((element, ndims)) = element_of(def)
            && castable(array, ndims, 1)
        {
            let kind = kind.clone();
            let mut array = std::mem::replace(
                array,
                Array {
                    elem: vec![],
                    named: true,
                },
            );
            cast_elements(&mut array, &element, &kind);
            *expr = SqlExpr::Array(array);
        }
        ControlFlow::<()>::Continue(())
    });
}

/// The number `text` as Postgres reads it, where DataFusion would read it otherwise.
fn pg_number(text: &str) -> Option<SqlExpr> {
    if text.parse::<i64>().is_ok() || text.parse::<u64>().is_ok() {
        return None;
    }
    let exponent = text.contains(['e', 'E']);
    let digits = text.chars().filter(char::is_ascii_digit).count();
    if !exponent && digits <= 28 {
        return None;
    }
    if exponent && let Ok(written_out) = Decimal::from_scientific(text) {
        let written_out = written_out.to_string();
        let number = SqlExpr::value(Value::Number(written_out.clone(), false));
        if written_out.contains('.') {
            return Some(number);
        }
        // Without a point it would read as an integer: `k * 1e9` would overflow an int4.
        let digits = written_out.chars().filter(char::is_ascii_digit).count();
        return Some(SqlExpr::Cast {
            kind: CastKind::Cast,
            expr: Box::new(number),
            data_type: SqlType::Numeric(ExactNumberInfo::PrecisionAndScale(digits as u64, 0)),
            array: false,
            format: None,
        });
    }
    Some(SqlExpr::Cast {
        kind: CastKind::Cast,
        expr: Box::new(SqlExpr::value(Value::SingleQuotedString(text.to_owned()))),
        data_type: SqlType::Numeric(ExactNumberInfo::None),
        array: false,
        format: None,
    })
}

/// Postgres' round of a float: to the nearest integer, ties to even (`round(2.5::float8)` is 2), as
/// C's rint, which its casts from a float to an integer use too. DataFusion's round takes ties
/// away from zero, which is Postgres' round only for numeric, left to it here. Under the same name,
/// so that a round pushed to the leaves is Postgres' own.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct PgRound {
    inner: Arc<ScalarUDF>,
}

impl PgRound {
    pub fn new() -> Self {
        PgRound {
            inner: math::round(),
        }
    }
}

/// The round strata registers (main.rs) and its casts to integers use.
pub fn pg_round() -> Arc<ScalarUDF> {
    static ROUND: std::sync::OnceLock<Arc<ScalarUDF>> = std::sync::OnceLock::new();
    ROUND
        .get_or_init(|| Arc::new(ScalarUDF::new_from_impl(PgRound::new())))
        .clone()
}

impl ScalarUDFImpl for PgRound {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion::error::Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> datafusion::error::Result<FieldRef> {
        self.inner.return_field_from_args(args)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::error::Result<ColumnarValue> {
        if args.args.len() != 1 {
            return self.inner.invoke_with_args(args);
        }
        let rint = |value: &ColumnarValue| -> datafusion::error::Result<Option<ColumnarValue>> {
            Ok(Some(match value {
                ColumnarValue::Scalar(ScalarValue::Float64(v)) => {
                    ColumnarValue::Scalar(ScalarValue::Float64(v.map(f64::round_ties_even)))
                }
                ColumnarValue::Scalar(ScalarValue::Float32(v)) => {
                    ColumnarValue::Scalar(ScalarValue::Float32(v.map(f32::round_ties_even)))
                }
                ColumnarValue::Array(a) if a.data_type() == &DataType::Float64 => {
                    let a: Float64Array =
                        a.as_primitive::<Float64Type>().unary(f64::round_ties_even);
                    ColumnarValue::Array(Arc::new(a))
                }
                ColumnarValue::Array(a) if a.data_type() == &DataType::Float32 => {
                    let a: Float32Array =
                        a.as_primitive::<Float32Type>().unary(f32::round_ties_even);
                    ColumnarValue::Array(Arc::new(a))
                }
                _ => return Ok(None),
            }))
        };
        match rint(&args.args[0])? {
            Some(rounded) => Ok(rounded),
            None => self.inner.invoke_with_args(args),
        }
    }
}

/// strata_array_rint(a): a float array's elements rounded as rint rounds them, the cast of an
/// integer array around it then exact: Postgres casts each element as its scalar cast does
/// (`'{1.5,2.5}'::float8[]::int[]` is `{2,2}`), where Arrow's cast of the list truncates. The
/// leaves' cast rounds so itself: pgtypes::for_leaves drops the call.
pub const ARRAY_RINT: &str = "strata_array_rint";

#[derive(Debug, PartialEq, Eq, Hash)]
struct ArrayRint {
    signature: Signature,
}

pub fn array_rint() -> Arc<ScalarUDF> {
    static RINT: std::sync::OnceLock<Arc<ScalarUDF>> = std::sync::OnceLock::new();
    RINT.get_or_init(|| {
        Arc::new(ScalarUDF::new_from_impl(ArrayRint {
            signature: Signature::any(1, datafusion::logical_expr::Volatility::Immutable),
        }))
    })
    .clone()
}

fn rint_elements(a: &ArrayRef) -> datafusion::error::Result<ArrayRef> {
    Ok(match a.data_type() {
        DataType::Float64 => Arc::new(
            a.as_primitive::<Float64Type>()
                .unary::<_, Float64Type>(f64::round_ties_even),
        ),
        DataType::Float32 => Arc::new(
            a.as_primitive::<Float32Type>()
                .unary::<_, Float32Type>(f32::round_ties_even),
        ),
        DataType::List(field) => {
            let list = a.as_list::<i32>();
            Arc::new(ListArray::try_new(
                Arc::clone(field),
                list.offsets().clone(),
                rint_elements(list.values())?,
                list.nulls().cloned(),
            )?)
        }
        _ => Arc::clone(a),
    })
}

impl ScalarUDFImpl for ArrayRint {
    fn name(&self) -> &str {
        ARRAY_RINT
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion::error::Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> datafusion::error::Result<FieldRef> {
        Ok(Arc::clone(&args.arg_fields[0]))
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::error::Result<ColumnarValue> {
        Ok(match &args.args[0] {
            ColumnarValue::Array(a) => ColumnarValue::Array(rint_elements(a)?),
            ColumnarValue::Scalar(s) => ColumnarValue::Scalar(ScalarValue::try_from_array(
                &rint_elements(&s.to_array()?)?,
                0,
            )?),
        })
    }
}

/// Casts from a float or a numeric to an integer round to the nearest integer, as in Postgres
/// (`CAST(3.7 AS int)` is 4, `CAST(avg(n) AS int)`); Arrow truncates. `round` keeps the meaning on
/// the leaves, where Postgres casts the same way. An analyzer rule: after type coercion, which
/// gives every expression its type and adds the casts of INSERT and UPDATE values, and before the
/// optimizer folds constant casts.
#[derive(Debug)]
pub struct RoundIntCasts;

impl AnalyzerRule for RoundIntCasts {
    fn name(&self) -> &str {
        "strata_round_int_casts"
    }

    fn analyze(
        &self,
        plan: LogicalPlan,
        _config: &ConfigOptions,
    ) -> datafusion::error::Result<LogicalPlan> {
        let fractional = |e: &Expr, schema: &DFSchema| {
            matches!(
                e.get_type(schema),
                Ok(DataType::Float16
                    | DataType::Float32
                    | DataType::Float64
                    | DataType::Decimal32(..)
                    | DataType::Decimal64(..)
                    | DataType::Decimal128(..)
                    | DataType::Decimal256(..))
            )
        };
        fn element(t: &DataType) -> &DataType {
            match t {
                DataType::List(item) => element(item.data_type()),
                t => t,
            }
        }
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
                let rounded = expr.transform_up(|e| {
                    Ok(match e {
                        Expr::Cast(Cast { expr, field })
                            if field.data_type().is_integer()
                                && !crate::pgtypes::is_money(&field)
                                && fractional(&expr, &schema) =>
                        {
                            let expr = Box::new(pg_round().call(vec![*expr]));
                            Transformed::yes(Expr::Cast(Cast { expr, field }))
                        }
                        Expr::TryCast(TryCast { expr, field })
                            if field.data_type().is_integer()
                                && !crate::pgtypes::is_money(&field)
                                && fractional(&expr, &schema) =>
                        {
                            let expr = Box::new(pg_round().call(vec![*expr]));
                            Transformed::yes(Expr::TryCast(TryCast { expr, field }))
                        }
                        Expr::Cast(Cast { expr, field })
                            if element(field.data_type()).is_integer()
                                && expr.get_type(&schema).is_ok_and(|t| {
                                    matches!(element(&t), DataType::Float32 | DataType::Float64)
                                })
                                && matches!(field.data_type(), DataType::List(_)) =>
                        {
                            let expr = Box::new(array_rint().call(vec![*expr]));
                            Transformed::yes(Expr::Cast(Cast { expr, field }))
                        }
                        e => Transformed::no(e),
                    })
                })?;
                Ok(rounded.update_data(|e| name.restore(e)))
            })
        })?;
        Ok(plan.data)
    }
}

/// Plans SQL `timestamp` and `timestamptz` as the columns hold them: microseconds, timestamptz in
/// UTC. DataFusion's own choice, nanoseconds, covers only 1677 to 2262, while Postgres takes years
/// 1 to 294276: psycopg2 sends every datetime as `'…'::timestamp`, and year 1 failed to cast (T9).
/// Other types go to datafusion-pg-catalog's planner, for the `::regclass` and `pg_catalog.text`
/// casts of catalog queries; a session has one type planner.
#[derive(Debug)]
pub struct PgTypePlanner;

impl TypePlanner for PgTypePlanner {
    fn plan_domain(
        &self,
        sql_type: &SqlType,
    ) -> datafusion::error::Result<Option<datafusion::logical_expr::planner::DomainCast>> {
        crate::domains::plan_cast(sql_type)
    }

    fn plan_type_field(&self, sql_type: &SqlType) -> datafusion::error::Result<Option<FieldRef>> {
        let ty = match sql_type {
            SqlType::Timestamp(
                None | Some(6),
                TimezoneInfo::None | TimezoneInfo::WithoutTimeZone,
            ) => PgType::Timestamp,
            SqlType::Timestamp(None | Some(6), TimezoneInfo::Tz | TimezoneInfo::WithTimeZone) => {
                PgType::TimestampTz
            }
            // µs, as Postgres's: DataFusion's time is nanoseconds. time(p) as timestamp(p).
            SqlType::Time(p, TimezoneInfo::None | TimezoneInfo::WithoutTimeZone) => {
                let field = PgType::Time.field("", true);
                return Ok(Some(match p {
                    Some(p) if *p < 6 => crate::pgtypes::with_typmod(field, *p),
                    _ => Arc::new(field),
                }));
            }
            // timetz.rs's Int64, timetz(p) as time(p).
            SqlType::Time(p, TimezoneInfo::Tz | TimezoneInfo::WithTimeZone) => {
                let field = PgType::Timetz.field("", true);
                return Ok(Some(match p {
                    Some(p) if *p < 6 => crate::pgtypes::with_typmod(field, *p),
                    _ => Arc::new(field),
                }));
            }
            // interval's fields and precision, a modifier as timestamp(p)'s, encoded as
            // Postgres's typmod (intervaltypmodin).
            SqlType::Interval { fields, precision } => {
                let field = PgType::Interval.field("", true);
                if fields.is_none() && precision.is_none() {
                    return Ok(Some(Arc::new(field)));
                }
                let typmod = crate::pgtypes::interval_typmod(fields.as_ref(), *precision);
                return Ok(Some(crate::pgtypes::with_typmod(field, typmod)));
            }
            // timestamp(p) as `timestamp` is, the precision a modifier the Casts rule applies
            // (pgtypes.rs Modifier): DataFusion would make 0 seconds and 3 milliseconds, and
            // refuse 1, 2, 4 and 5. Above 6 Postgres takes 6.
            SqlType::Timestamp(Some(p), tz) => {
                let ty = match tz {
                    TimezoneInfo::Tz | TimezoneInfo::WithTimeZone => PgType::TimestampTz,
                    _ => PgType::Timestamp,
                };
                let field = ty.field("", true);
                return Ok(Some(match *p < 6 {
                    true => crate::pgtypes::with_typmod(field, *p),
                    false => Arc::new(field),
                }));
            }
            // varchar(n): text marked as varchar, its length a modifier as timestamp(p)'s.
            SqlType::Varchar(Some(CharacterLength::IntegerLength { length, .. }))
            | SqlType::CharacterVarying(Some(CharacterLength::IntegerLength { length, .. }))
            | SqlType::CharVarying(Some(CharacterLength::IntegerLength { length, .. })) => {
                return sized(*length, "varchar", sql_type, |len| PgType::Varchar { len });
            }
            SqlType::Varchar(None)
            | SqlType::CharacterVarying(None)
            | SqlType::CharVarying(None) => PgType::Varchar { len: None },
            // char(n) as varchar(n), padded to n; char alone is char(1), bpchar alone unpadded.
            SqlType::Char(length) | SqlType::Character(length) => {
                let length = match length {
                    None => 1,
                    Some(CharacterLength::IntegerLength { length, .. }) => *length,
                    Some(CharacterLength::Max) => {
                        return Err(datafusion::error::DataFusionError::Plan(
                            "char takes a length".into(),
                        ));
                    }
                };
                return sized(length, "char", sql_type, |len| PgType::Bpchar { len });
            }
            SqlType::Custom(name, modifiers)
                if name.0.len() == 1
                    && name.0[0]
                        .as_ident()
                        .is_some_and(|i| i.value.eq_ignore_ascii_case("bpchar")) =>
            {
                match modifiers.as_slice() {
                    [] => PgType::Bpchar { len: None },
                    [length] => {
                        let length = length.parse().map_err(|_| {
                            datafusion::error::DataFusionError::Plan(format!(
                                "invalid length {length} of bpchar"
                            ))
                        })?;
                        return sized(length, "char", sql_type, |len| PgType::Bpchar { len });
                    }
                    _ => {
                        return Err(datafusion::error::DataFusionError::Plan(
                            "bpchar takes one modifier".into(),
                        ));
                    }
                }
            }
            // `float` is double precision in Postgres, `float(p)` real up to 24 bits of mantissa;
            // DataFusion reads every float as real.
            SqlType::Float(ExactNumberInfo::None) => PgType::Float8,
            SqlType::Float(ExactNumberInfo::Precision(p)) => match p {
                1..=24 => PgType::Float4,
                25..=53 => PgType::Float8,
                _ => {
                    let message = match p {
                        0 => "precision for type float must be at least 1 bit",
                        _ => "precision for type float must be less than 54 bits",
                    };
                    return Err(datafusion::error::DataFusionError::External(Box::new(
                        Refusal::new("22023", message),
                    )));
                }
            },
            // Clients cast what they write to a jsonb column (`$1::jsonb`): the leaf parses and
            // normalizes it as it stores it (D35).
            SqlType::JSONB => PgType::Jsonb,
            // Marked, for pgtypes::Casts to make the casts uuid_in, json_in and jsonpath_in;
            // sqlparser does not know jsonpath.
            SqlType::Uuid => PgType::Uuid,
            SqlType::JSON => PgType::Json,
            SqlType::Custom(name, modifiers)
                if modifiers.is_empty()
                    && name.0.len() == 1
                    && name.0[0]
                        .as_ident()
                        .is_some_and(|i| i.value.eq_ignore_ascii_case("jsonpath")) =>
            {
                PgType::Jsonpath
            }
            // The geometric types (geo.rs), which sqlparser knows by their names alone, and as
            // pg_catalog's.
            SqlType::GeometricType(kind) => {
                PgType::Geo(crate::geo::Geo::of(&kind.to_string()).expect("a geometric type"))
            }
            SqlType::Custom(name, modifiers)
                if let Some(ident) = name.0.last().and_then(|p| p.as_ident())
                    && let Some(g) = crate::geo::Geo::of(&ident.value.to_ascii_lowercase())
                    && catalog_type(name, |_| true) =>
            {
                if !modifiers.is_empty() {
                    let at = crate::server::Point::After(name.to_string());
                    let refusal = Refusal::new(
                        "42601",
                        format!("type modifier is not allowed for type \"{}\"", g.name()),
                    );
                    return Err(datafusion::error::DataFusionError::External(Box::new(
                        refusal.at((1, 1), at),
                    )));
                }
                PgType::Geo(g)
            }
            // xml (xml.rs), which takes no modifier; sqlparser does not know it.
            SqlType::Custom(name, modifiers)
                if catalog_type(name, |i| i.eq_ignore_ascii_case("xml")) =>
            {
                if !modifiers.is_empty() {
                    // Postgres places it at the name, as missing_type does.
                    let at = crate::server::Point::After(name.to_string());
                    let refusal =
                        Refusal::new("42601", "type modifier is not allowed for type \"xml\"");
                    return Err(datafusion::error::DataFusionError::External(Box::new(
                        refusal.at((1, 1), at),
                    )));
                }
                PgType::Xml
            }
            // Text cut to 63 bytes (pgtypes.rs Modifier::Name), which sqlparser does not know.
            SqlType::Custom(name, modifiers)
                if modifiers.is_empty()
                    && name.0.len() == 1
                    && name.0[0]
                        .as_ident()
                        .is_some_and(|i| i.value.eq_ignore_ascii_case("name")) =>
            {
                PgType::Name
            }
            // oid as an unsigned UInt32, where datafusion-pg-catalog's planner makes the int4 of
            // its catalog columns, which a value past 2^31 does not fit; `"char"`, quoted or
            // qualified, one byte (unquoted alone, `char` is character(1)).
            SqlType::Custom(name, modifiers)
                if modifiers.is_empty()
                    && catalog_type(name, |i| i.eq_ignore_ascii_case("oid")) =>
            {
                PgType::Oid
            }
            SqlType::Custom(name, modifiers)
                if modifiers.is_empty()
                    && catalog_type(name, |i| i == "char")
                    && (name.0.len() > 1
                        || (name.0.last().and_then(|p| p.as_ident()))
                            .is_some_and(|i| i.quote_style.is_some())) =>
            {
                PgType::Char
            }
            SqlType::Custom(name, modifiers)
                if modifiers.is_empty()
                    && catalog_type(name, |i| i.eq_ignore_ascii_case("macaddr")) =>
            {
                PgType::Macaddr
            }
            SqlType::Custom(name, modifiers)
                if modifiers.is_empty()
                    && catalog_type(name, |i| i.eq_ignore_ascii_case("macaddr8")) =>
            {
                PgType::Macaddr8
            }
            // Their keys (inet.rs), which pgtypes::Casts reads and writes as their input and output.
            SqlType::Custom(name, modifiers)
                if modifiers.is_empty()
                    && catalog_type(name, |i| i.eq_ignore_ascii_case("inet")) =>
            {
                PgType::Inet
            }
            SqlType::Custom(name, modifiers)
                if modifiers.is_empty()
                    && catalog_type(name, |i| i.eq_ignore_ascii_case("cidr")) =>
            {
                PgType::Cidr
            }
            // tsvector and tsquery (tsearch.rs); `pg_catalog.tsvector` is sqlparser's Custom.
            SqlType::TsVector => PgType::Tsvector,
            SqlType::TsQuery => PgType::Tsquery,
            SqlType::Custom(name, modifiers)
                if modifiers.is_empty()
                    && catalog_type(name, |i| i.eq_ignore_ascii_case("tsvector")) =>
            {
                PgType::Tsvector
            }
            SqlType::Custom(name, modifiers)
                if modifiers.is_empty()
                    && catalog_type(name, |i| i.eq_ignore_ascii_case("tsquery")) =>
            {
                PgType::Tsquery
            }
            // Its cents (money.rs), which pgtypes::Casts reads and writes as cash_in and cash_out.
            SqlType::Custom(name, modifiers)
                if modifiers.is_empty()
                    && catalog_type(name, |i| i.eq_ignore_ascii_case("money")) =>
            {
                PgType::Money
            }
            // bit(n) and varbit(n) (bits.rs): text marked so, the length a modifier as varchar(n)'s;
            // bit alone is bit(1), varbit alone of any length.
            SqlType::Bit(length) => {
                return sized(length.unwrap_or(1), "bit", sql_type, |len| PgType::Bit {
                    len,
                });
            }
            SqlType::BitVarying(Some(length)) | SqlType::VarBit(Some(length)) => {
                return sized(*length, "varbit", sql_type, |len| PgType::Varbit { len });
            }
            SqlType::BitVarying(None) | SqlType::VarBit(None) => PgType::Varbit { len: None },
            // `"bit"`, quoted or qualified, is Postgres's generic name: a bit of no modifier, of
            // any length (`5::"bit"`, bitfromint4's one bit).
            SqlType::Custom(name, modifiers)
                if modifiers.is_empty() && catalog_type(name, |i| i == "bit") =>
            {
                PgType::Bit { len: None }
            }
            SqlType::Custom(name, modifiers)
                if modifiers.is_empty() && catalog_type(name, |i| i == "varbit") =>
            {
                PgType::Varbit { len: None }
            }
            // numeric without a precision, or past Decimal128's 28 digits (numeric.rs, D69).
            SqlType::Numeric(info) | SqlType::Decimal(info) | SqlType::Dec(info)
                if !matches!(info, ExactNumberInfo::Precision(p) | ExactNumberInfo::PrecisionAndScale(p, _)
                    if *p <= u64::from(NUMERIC_MAX_PRECISION)) =>
            {
                let (precision, scale) = match *info {
                    ExactNumberInfo::None => {
                        return Ok(Some(Arc::new(
                            PgType::NumericText { typmod: None }.field("", true),
                        )));
                    }
                    ExactNumberInfo::Precision(p) => (p, 0),
                    ExactNumberInfo::PrecisionAndScale(p, s) => (p, s),
                };
                PgType::from_typname(&format!("numeric({precision},{scale})")).ok_or_else(|| {
                    datafusion::error::DataFusionError::External(Box::new(Refusal::new(
                        "22023",
                        format!(
                            "NUMERIC precision {precision} must be between 1 and \
                             {NUMERIC_TEXT_MAX_PRECISION}, and its scale between 0 and it"
                        ),
                    )))
                })?
            }
            // pgvector's type, `vector` or `vector(3)`, which sqlparser does not know.
            SqlType::Custom(name, modifiers)
                if name.0.len() == 1
                    && name.0[0]
                        .as_ident()
                        .is_some_and(|i| i.value.eq_ignore_ascii_case("vector")) =>
            {
                let dims = match modifiers.as_slice() {
                    [] => None,
                    [dims] => Some(dims.parse().map_err(|_| {
                        datafusion::error::DataFusionError::Plan(format!(
                            "invalid vector dimensions {dims}"
                        ))
                    })?),
                    _ => {
                        return Err(datafusion::error::DataFusionError::Plan(
                            "vector takes one modifier".into(),
                        ));
                    }
                };
                return Ok(Some(crate::vector::sql_field(dims)));
            }
            // A domain: its base type's field, marked (domains.rs).
            SqlType::Custom(name, modifiers)
                if let Some(field) = crate::domains::planned_field(name, modifiers)? =>
            {
                return Ok(Some(field));
            }
            // The built-in ranges (range.rs).
            SqlType::Custom(name, modifiers)
                if modifiers.is_empty()
                    && let Some(sub) = crate::range::Sub::ALL
                        .into_iter()
                        .find(|s| catalog_type(name, |i| i.eq_ignore_ascii_case(s.name()))) =>
            {
                PgType::Range(sub)
            }
            // A user's type, in public (udt.rs), or its name on the leaves.
            SqlType::Custom(name, modifiers)
                if let Some(ty) = crate::udt::planned_type(name, modifiers)? =>
            {
                ty
            }
            SqlType::Custom(name, modifiers) => {
                if let Some(keyword) = modified_by_name(name, modifiers) {
                    // numeric(p,s) within Decimal128's precision is DataFusion's own conversion,
                    // which would take the name as written.
                    return match (self.plan_type_field(&keyword)?, &keyword) {
                        (None, SqlType::Numeric(info)) => {
                            let (p, s) = match *info {
                                ExactNumberInfo::Precision(p) => (p, 0),
                                ExactNumberInfo::PrecisionAndScale(p, s) => (p, s),
                                ExactNumberInfo::None => (0, 0),
                            };
                            let ty = PgType::from_typname(&format!("numeric({p},{s})"));
                            Ok(ty.map(|ty| Arc::new(ty.field("", true))))
                        }
                        (planned, _) => Ok(planned),
                    };
                }
                let planned = PgOidTypePlanner.plan_type_field(sql_type)?;
                return match missing_type(name) {
                    Some(refusal) if planned.is_none() => Err(
                        datafusion::error::DataFusionError::External(Box::new(refusal)),
                    ),
                    // Postgres's typenameTypeMod: a type of no typmodin takes none.
                    _ if !modifiers.is_empty() => Err(no_modifier(&folded(name).join("."), name)),
                    _ => Ok(planned),
                };
            }
            // int4(3) and the like, which sqlparser reads as MySQL's display widths; Postgres's
            // int2, int4 and int8 are generic type names, of no modifier (int(3) is a syntax
            // error there).
            SqlType::Int2(Some(_)) => return Err(no_modifier("int2", "int2")),
            SqlType::Int4(Some(_)) => return Err(no_modifier("int4", "int4")),
            SqlType::Int8(Some(_)) => return Err(no_modifier("int8", "int8")),
            _ => return PgOidTypePlanner.plan_type_field(sql_type),
        };
        Ok(Some(Arc::new(ty.field("", true))))
    }
}

/// Whether `name` is a type of pg_catalog's whose name `is` takes, written alone or qualified.
fn catalog_type(
    name: &datafusion::sql::sqlparser::ast::ObjectName,
    is: impl Fn(&str) -> bool,
) -> bool {
    let ident = |i: usize| name.0.get(i).and_then(|p| p.as_ident());
    match name.0.len() {
        1 => ident(0).is_some_and(|i| is(&i.value)),
        2 => {
            ident(0).is_some_and(|s| s.value.eq_ignore_ascii_case("pg_catalog"))
                && ident(1).is_some_and(|i| is(&i.value))
        }
        _ => false,
    }
}

/// The parts of `name` as Postgres folds them: unquoted in lowercase.
fn folded(name: &datafusion::sql::sqlparser::ast::ObjectName) -> Vec<String> {
    (name.0.iter())
        .map(|part| match part.as_ident() {
            Some(ident) if ident.quote_style.is_some() => ident.value.clone(),
            Some(ident) => ident.value.to_lowercase(),
            None => part.to_string(),
        })
        .collect()
}

/// 42601 `type modifier is not allowed for type "…"`, at `written`, the type's name.
fn no_modifier(typname: &str, written: impl ToString) -> datafusion::error::DataFusionError {
    let at = crate::server::Point::After(written.to_string());
    let refusal = Refusal::new(
        "42601",
        format!("type modifier is not allowed for type \"{typname}\""),
    );
    datafusion::error::DataFusionError::External(Box::new(refusal.at((1, 1), at)))
}

/// A type of pg_catalog's that takes a modifier, named so with one where sqlparser knows it by
/// its keyword only (`pg_catalog.varchar(2)`, `"numeric"(5,1)`): as that keyword's type.
fn modified_by_name(
    name: &datafusion::sql::sqlparser::ast::ObjectName,
    modifiers: &[String],
) -> Option<SqlType> {
    use datafusion::sql::sqlparser::ast::TimezoneInfo;
    let typname = match folded(name).as_slice() {
        [typname] => typname.clone(),
        [schema, typname] if schema == "pg_catalog" => typname.clone(),
        _ => return None,
    };
    let numbers: Vec<u64> = (modifiers.iter())
        .map(|m| m.parse().ok())
        .collect::<Option<_>>()?;
    let length = |length| CharacterLength::IntegerLength { length, unit: None };
    Some(match (typname.as_str(), numbers.as_slice()) {
        ("varchar", &[n]) => SqlType::Varchar(Some(length(n))),
        ("bpchar", &[n]) => SqlType::Char(Some(length(n))),
        ("numeric", &[p]) => SqlType::Numeric(ExactNumberInfo::Precision(p)),
        ("numeric", &[p, s]) => SqlType::Numeric(ExactNumberInfo::PrecisionAndScale(
            p,
            i64::try_from(s).ok()?,
        )),
        ("bit", &[n]) => SqlType::Bit(Some(n)),
        ("varbit", &[n]) => SqlType::VarBit(Some(n)),
        ("timestamp", &[p]) => SqlType::Timestamp(Some(p), TimezoneInfo::None),
        ("timestamptz", &[p]) => SqlType::Timestamp(Some(p), TimezoneInfo::Tz),
        ("time", &[p]) => SqlType::Time(Some(p), TimezoneInfo::None),
        ("timetz", &[p]) => SqlType::Time(Some(p), TimezoneInfo::Tz),
        ("interval", &[p]) => SqlType::Interval {
            fields: None,
            precision: Some(p),
        },
        _ => return None,
    })
}

/// Postgres's refusal of a type name it has no type of: 42704 `type "…" does not exist`, or
/// 3F000 where its schema does not exist, at the name (its first in the statement, as sized's);
/// None for a type of pg_catalog's, which strata does not have (0A000).
fn missing_type(name: &datafusion::sql::sqlparser::ast::ObjectName) -> Option<Refusal> {
    // As Postgres folds them: an unquoted name in lowercase.
    let parts: Vec<String> = (name.0.iter())
        .map(|part| {
            let ident = part.as_ident()?;
            Some(match ident.quote_style {
                Some(_) => ident.value.clone(),
                None => ident.value.to_lowercase(),
            })
        })
        .collect::<Option<_>>()?;
    let (schema, typname) = match parts.as_slice() {
        [typname] => (None, typname),
        [schema, typname] => (Some(schema), typname),
        _ => return None,
    };
    // Postgres places either at the name, which is found as written.
    let at = crate::server::Point::After(name.to_string());
    let (code, message) = match schema.map(String::as_str) {
        Some(schema) if !matches!(schema, "pg_catalog" | "public" | "information_schema") => {
            ("3F000", format!("schema \"{schema}\" does not exist"))
        }
        Some("pg_catalog") | None if crate::procs::type_named(typname) => return None,
        Some(schema) => (
            "42704",
            format!("type \"{schema}.{typname}\" does not exist"),
        ),
        None => ("42704", format!("type \"{typname}\" does not exist")),
    };
    Some(Refusal::new(code, message).at((1, 1), at))
}

/// varchar(n)'s or char(n)'s field: `ty` of the length, marked with it as the modifier the cast
/// applies (pgtypes Modifier); a length under 1 refused as Postgres refuses it, at the type's
/// first name as `written` (its first in the statement: the type has no place).
fn sized(
    length: u64,
    typname: &str,
    written: &SqlType,
    ty: impl Fn(Option<u32>) -> PgType,
) -> datafusion::error::Result<Option<FieldRef>> {
    let len = u32::try_from(length)
        .ok()
        .filter(|n| *n >= 1)
        .ok_or_else(|| {
            let written = written.to_string().to_lowercase();
            let word = written
                .split('(')
                .next()
                .unwrap_or_default()
                .trim()
                .to_owned();
            datafusion::error::DataFusionError::External(Box::new(
                Refusal::new(
                    "22023",
                    format!("length for type {typname} must be at least 1"),
                )
                .at((1, 1), crate::server::Point::After(word)),
            ))
        })?;
    let field = ty(Some(len)).field("", true);
    Ok(Some(crate::pgtypes::with_typmod(field, length)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{DateTime, NaiveDate, NaiveDateTime};

    // Arrow counts from 1970, Postgres from 2000: an epoch off by a day or a microsecond shifts
    // every date and timestamp written. The bytes are those chrono's codec writes for the same
    // value; ±infinity, which chrono cannot hold, are Postgres's i32 and i64 ends both ways.
    #[test]
    fn dates_and_timestamps_cross_the_wire_as_postgres_has_them() {
        let wire = |v: &dyn ToSql, ty: &Type| {
            let mut out = BytesMut::new();
            v.to_sql_checked(ty, &mut out).unwrap();
            out.to_vec()
        };
        for date in [
            (1970, 1, 1),
            (1969, 12, 31),
            (2000, 1, 1),
            (1, 1, 1),
            (9999, 12, 31),
        ] {
            let date = NaiveDate::from_ymd_opt(date.0, date.1, date.2).unwrap();
            let days = Days(Date32Type::from_naive_date(date));
            assert_eq!(wire(&days, &Type::DATE), wire(&date, &Type::DATE), "{date}");
            assert_eq!(
                Days::from_sql(&Type::DATE, &wire(&date, &Type::DATE)).unwrap(),
                days
            );
        }
        for at in [
            "1970-01-01 00:00:00",
            "1969-12-31 23:59:59.999999",
            "2000-01-01 00:00:00.5",
        ] {
            let at = NaiveDateTime::parse_from_str(at, "%Y-%m-%d %H:%M:%S%.f").unwrap();
            let micros = Micros(at.and_utc().timestamp_micros());
            for ty in [Type::TIMESTAMP, Type::TIMESTAMPTZ] {
                let chrono: &dyn ToSql = match ty == Type::TIMESTAMP {
                    true => &at,
                    false => &at.and_utc(),
                };
                assert_eq!(wire(&micros, &ty), wire(chrono, &ty), "{at}");
                assert_eq!(Micros::from_sql(&ty, &wire(chrono, &ty)).unwrap(), micros);
            }
        }
        for end in [i64::MAX, i64::MIN] {
            assert_eq!(wire(&Micros(end), &Type::TIMESTAMP), end.to_be_bytes());
            assert_eq!(
                Micros::from_sql(&Type::TIMESTAMPTZ, &end.to_be_bytes())
                    .unwrap()
                    .0,
                end
            );
        }
        for end in [i32::MAX, i32::MIN] {
            assert_eq!(wire(&Days(end), &Type::DATE), end.to_be_bytes());
            assert_eq!(
                Days::from_sql(&Type::DATE, &end.to_be_bytes()).unwrap().0,
                end
            );
        }
    }

    #[test]
    fn infinities_are_read_from_text_in_postgres_spellings_beside_finite_values() {
        for (text, end) in [
            ("infinity", Some(true)),
            (" +Infinity ", Some(true)),
            ("INFINITY", Some(true)),
            ("-infinity", Some(false)),
            ("\t-INFINITY\n", Some(false)),
            ("infinite", None),
            ("--infinity", None),
            ("2020-01-01", None),
        ] {
            let read = crate::datetime::date_in(text, &Default::default()).ok();
            let read = read.and_then(|d| match d {
                i32::MAX => Some(true),
                i32::MIN => Some(false),
                _ => None,
            });
            assert_eq!(read, end, "{text:?}");
        }
        let text: ArrayRef = Arc::new(StringArray::from(vec![
            Some("infinity"),
            None,
            Some("2020-01-02"),
            Some(" -Infinity"),
        ]));
        let options = CastOptions {
            safe: false,
            ..Default::default()
        };
        let days =
            values_from_text(&text, &DataType::Date32, &options, &Default::default()).unwrap();
        let days: Vec<Option<i32>> = days.as_primitive::<Date32Type>().iter().collect();
        assert_eq!(days, [Some(i32::MAX), None, Some(18_263), Some(i32::MIN)]);
        let zoned = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let micros = values_from_text(&text, &zoned, &options, &Default::default()).unwrap();
        assert_eq!(micros.data_type(), &zoned);
        let micros: Vec<Option<i64>> = (micros.as_primitive::<TimestampMicrosecondType>())
            .iter()
            .collect();
        assert_eq!(
            micros,
            [
                Some(i64::MAX),
                None,
                Some(1_577_923_200_000_000),
                Some(i64::MIN)
            ]
        );
        // A bad value among the infinities is still refused.
        let bad: ArrayRef = Arc::new(StringArray::from(vec!["infinity", "infinite"]));
        assert!(values_from_text(&bad, &DataType::Date32, &options, &Default::default()).is_err());
    }

    #[test]
    fn stored_type_names_round_trip() {
        for ty in [
            PgType::Int2,
            PgType::Int4,
            PgType::Int8,
            PgType::Float4,
            PgType::Float8,
            PgType::Text,
            PgType::Bool,
            PgType::Date,
            PgType::Timestamp,
            PgType::TimestampTz,
            PgType::Numeric {
                precision: 28,
                scale: 0,
            },
            PgType::Numeric {
                precision: 10,
                scale: 2,
            },
            PgType::Numeric {
                precision: 1,
                scale: 1,
            },
            PgType::NumericText { typmod: None },
            PgType::NumericText {
                typmod: Some((29, 0)),
            },
            PgType::NumericText {
                typmod: Some((1000, 1000)),
            },
        ] {
            assert_eq!(PgType::from_typname(&ty.name()), Some(ty));
        }
        // What Postgres refuses (no digits, past 1000), or numeric.rs does not take (a negative
        // scale, a scale past the precision, which Postgres 15 allows).
        for name in [
            "numeric(1001,0)",
            "numeric(0,0)",
            "numeric(5,6)",
            "numeric(10,-2)",
        ] {
            assert_eq!(PgType::from_typname(name), None, "{name}");
        }
    }

    // Every numeric value strata writes to the leaves, it reads back as it was: a codec off by a
    // base-10000 digit, or by the scale, would change amounts.
    #[test]
    fn numeric_values_survive_the_binary_round_trip() {
        let max = 10_i128.pow(28) - 1;
        let cases = [
            (28, 0, vec![Some(max), Some(-max), Some(0), None]),
            (
                10,
                2,
                vec![
                    Some(-1),
                    Some(100_000_001),
                    Some(9_999_999_999),
                    Some(-12_345),
                ],
            ),
            (2, 2, vec![Some(99), Some(-99), Some(1), Some(10)]),
            (
                28,
                28,
                vec![Some(max), Some(-1), Some(10_i128.pow(27)), None],
            ),
        ];
        for (precision, scale, values) in cases {
            let ty = PgType::Numeric { precision, scale };
            let array: ArrayRef = Arc::new(
                Decimal128Array::from(values.clone())
                    .with_precision_and_scale(precision, scale as i8)
                    .unwrap(),
            );
            let column = CellColumn::from_array(ty, &array).unwrap();
            let bytes: Vec<Option<Bytes>> = (0..array.len())
                .map(|row| {
                    let mut out = BytesMut::new();
                    match column
                        .get(row)
                        .unwrap()
                        .to_sql(&ty.wire(), &mut out)
                        .unwrap()
                    {
                        IsNull::Yes => None,
                        IsNull::No => Some(out.freeze()),
                    }
                })
                .collect();
            let read = column_from_binary(ty, &bytes, crate::xml::Mode::Content).unwrap();
            assert_eq!(read.as_ref(), array.as_ref(), "{}", ty.name());
        }
        // A value with more digits than the column takes is refused, not stored cut short.
        let wide = Decimal::from_i128_with_scale(123_456, 2);
        let mut out = BytesMut::new();
        wide.to_sql(&Type::NUMERIC, &mut out).unwrap();
        let ty = PgType::Numeric {
            precision: 3,
            scale: 2,
        };
        assert!(column_from_binary(ty, &[Some(out.freeze())], crate::xml::Mode::Content).is_err());
    }

    // Postgres and SingleStore read 1.005 as a decimal: INSERT and UPDATE round it half away from
    // zero to the column's scale, and arithmetic with a numeric stays exact.
    #[tokio::test]
    async fn float_literals_reach_numeric_as_written() {
        let ctx = datafusion::prelude::SessionContext::new();
        let run = async |sql: &str| {
            let plan = ctx.state().create_logical_plan(sql).await?;
            let df = ctx.execute_logical_plan(pg_numeric_coercion(plan)?).await?;
            // The columns a client is told of are the columns it is sent.
            let described: Vec<DataType> = df
                .schema()
                .fields()
                .iter()
                .map(|f| f.data_type().clone())
                .collect();
            let batches = df.collect().await?;
            for batch in &batches {
                let sent: Vec<DataType> = batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.data_type().clone())
                    .collect();
                assert_eq!(sent, described, "{sql}");
            }
            datafusion::error::Result::Ok(
                datafusion::arrow::util::pretty::pretty_format_batches(&batches)?.to_string(),
            )
        };
        run("CREATE TABLE t (id INT, d DECIMAL(10,2), f DOUBLE)")
            .await
            .unwrap();
        run(
            "INSERT INTO t VALUES (1, 1.005, 0.1), (2, -2.675, 0.1), (3, 0.0000001, 0.1), \
             (4, 1e3, 0.1)",
        )
        .await
        .unwrap();
        run("UPDATE t SET d = 7.125 WHERE id = 4").await.unwrap();
        let rows = run("SELECT id, d FROM t ORDER BY id").await.unwrap();
        let values: Vec<&str> = rows
            .lines()
            .filter_map(|l| l.split('|').nth(2))
            .map(str::trim)
            .collect();
        assert_eq!(values, ["d", "1.01", "-2.68", "0.00", "7.13"]);
        // The output column keeps the name the literal gave it.
        let cast = run("SELECT CAST(1.005 AS DECIMAL(10,2))").await.unwrap();
        assert!(
            cast.contains("Float64(1.005)") && cast.contains("1.01"),
            "{cast}"
        );
        let exact = run(
            "SELECT d - 0.01, d * 1.1 + 0.005, arrow_typeof(d * 1.1), d = 1.005, \
             arrow_typeof(f * 1.1) FROM t WHERE d > 1.005 AND id = 1",
        )
        .await
        .unwrap();
        let cells: Vec<&str> = exact
            .lines()
            .nth(3)
            .unwrap()
            .split('|')
            .map(str::trim)
            .collect();
        assert_eq!(
            cells[1..6],
            ["1.00", "1.116", "Decimal128(13, 3)", "false", "Float64"],
            "{exact}"
        );
        let e: datafusion::error::DataFusionError =
            run("INSERT INTO t VALUES (5, 1e300, 0)").await.unwrap_err();
        assert!(e.to_string().contains("Decimal128"), "{e}");
    }

    // Postgres reads `1` as an int4: `SELECT 1` and `int4_col + 1` are int4 columns for the client,
    // and an int4 sum past 2^31 overflows. DataFusion read every integer literal as an int8.
    #[tokio::test]
    async fn integer_literals_are_int4_when_they_fit() {
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.sql("CREATE TABLE t (i INT, b BIGINT) AS VALUES (1, 1)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let run = async |sql: &str| {
            let plan = ctx.state().create_logical_plan(sql).await?;
            let df = ctx.execute_logical_plan(pg_int_literals(plan)?).await?;
            let described: Vec<DataType> = df
                .schema()
                .fields()
                .iter()
                .map(|f| f.data_type().clone())
                .collect();
            df.collect().await?;
            datafusion::error::Result::Ok(described)
        };
        assert_eq!(
            run("SELECT 1, i + 1, b + 1, 3000000000, -5, CASE WHEN i > 0 THEN 1 ELSE 2 END FROM t")
                .await
                .unwrap(),
            [
                DataType::Int32,
                DataType::Int32,
                DataType::Int64,
                DataType::Int64,
                DataType::Int32,
                DataType::Int32
            ]
        );
        // LIMIT and OFFSET stay as DataFusion takes them.
        assert_eq!(
            run("SELECT i FROM t ORDER BY 1 LIMIT 1 OFFSET 0")
                .await
                .unwrap(),
            [DataType::Int32]
        );
        let e: datafusion::error::DataFusionError =
            run("SELECT i + 2147483647 FROM t").await.unwrap_err();
        assert!(e.to_string().contains("Overflow"), "{e}");
        // VALUES: a column is int4 when each row is, NULL included, else int8 as Postgres's
        // select_common_type makes it; an INSERT's own VALUES are the table's types.
        assert_eq!(
            run("SELECT * FROM (VALUES (1, 1 + 1, 1, 'a'), (NULL, 2, 2147483648, 'b')) v")
                .await
                .unwrap(),
            [
                DataType::Int32,
                DataType::Int32,
                DataType::Int64,
                DataType::Utf8
            ]
        );
        assert_eq!(
            run("INSERT INTO t VALUES (1, 2)").await.unwrap(),
            [DataType::UInt64]
        );
        assert_eq!(
            run("INSERT INTO t SELECT * FROM (VALUES (1, 2)) v")
                .await
                .unwrap(),
            [DataType::UInt64]
        );
    }

    // Postgres and SingleStore read `0.1` as a decimal and round casts to integers; DataFusion read
    // a double (`0.1 + 0.2` was 0.30000000000000004) and truncated (`CAST(3.7 AS int)` was 3).
    // Those past Decimal128's 28 digits are numeric's text, as exact as in Postgres.
    #[tokio::test]
    async fn literals_and_casts_read_as_postgres_reads_them() {
        let sql = "INSERT INTO t VALUES (12345678901234567.89, -1234567890123456789012345678, \
                   0.1, 1e27, 1.5E-3, 1e30, 18446744073709551615, 12345678901234567890123456789.5)";
        let mut statements = crate::ddl::parse(sql).unwrap();
        exact_number_literals(&mut statements);
        assert_eq!(
            statements[0].to_string(),
            "INSERT INTO t VALUES (12345678901234567.89, -1234567890123456789012345678, 0.1, \
             CAST(1000000000000000000000000000 AS NUMERIC(28,0)), 0.0015, CAST('1e30' AS NUMERIC), \
             18446744073709551615, CAST('12345678901234567890123456789.5' AS NUMERIC))"
        );
        // As the aggregator's session (main.rs).
        let mut config = datafusion::prelude::SessionConfig::new();
        config.options_mut().sql_parser.parse_float_as_decimal = true;
        let ctx = datafusion::prelude::SessionContext::new_with_state(
            datafusion::execution::SessionStateBuilder::new()
                .with_config(config)
                .with_default_features()
                .with_analyzer_rules(crate::numeric::analyzer_rules())
                .with_analyzer_rule(Arc::new(RoundIntCasts))
                .with_type_planner(Arc::new(PgTypePlanner))
                .build(),
        );
        crate::numeric::install(&ctx).unwrap();
        let run = async |sql: &str| {
            let mut statements = crate::ddl::parse(sql).unwrap();
            exact_number_literals(&mut statements);
            let plan = ctx
                .state()
                .statement_to_plan(datafusion::sql::parser::Statement::Statement(Box::new(
                    statements.remove(0),
                )))
                .await
                .unwrap();
            let batches = ctx
                .execute_logical_plan(pg_numeric_coercion(plan).unwrap())
                .await
                .unwrap()
                .collect()
                .await;
            datafusion::arrow::util::pretty::pretty_format_batches(&batches.unwrap())
                .unwrap()
                .to_string()
        };
        let row = |out: String| -> Vec<String> {
            let line = out.lines().nth(3).unwrap().to_owned();
            line.split('|')
                .map(|c| c.trim().to_owned())
                .filter(|c| !c.is_empty())
                .collect()
        };
        run("CREATE TABLE t (a DECIMAL(20,2), b DECIMAL(28,0), i INT)").await;
        run("INSERT INTO t VALUES (12345678901234567.89, -1234567890123456789012345678, 3.5)")
            .await;
        let rows = run("SELECT a, b, i FROM t").await;
        assert!(
            rows.contains("| 12345678901234567.89 | -1234567890123456789012345678 | 4 |"),
            "{rows}"
        );
        run("UPDATE t SET i = -2.5").await;
        assert_eq!(row(run("SELECT i FROM t").await), ["-3"]);
        assert_eq!(
            row(run("SELECT 0.1 + 0.2, 1e300 > 1, 0.1 * 3 = 0.3").await),
            ["0.3", "true", "true"]
        );
        // A numeric's tie goes away from zero, a double's to even (`2.5::float8::int` is 2).
        let casts = "SELECT CAST(3.7 AS int) a, CAST(-3.7 AS int) b, CAST(2.5 AS bigint) c, \
                     CAST(CAST(3.7 AS double) AS int) d, TRY_CAST(3.7 AS smallint) e, \
                     CAST(avg(CAST(x AS double)) AS int) f, CAST('42' AS int) g, \
                     CAST(CAST(-2.5 AS double) AS int) h, CAST(CAST(3.5 AS real) AS int) i \
                     FROM (VALUES (1), (2), (3), (4)) AS v(x)";
        assert_eq!(
            row(run(casts).await),
            ["4", "-4", "3", "4", "4", "2", "42", "-2", "4"]
        );
        // A decimal compared with a float is a double, as in Postgres: DataFusion cast the float
        // to a decimal, which inf and NaN are not.
        run("CREATE TABLE f (v DOUBLE)").await;
        run("INSERT INTO f VALUES (CAST('inf' AS DOUBLE)), (CAST('NaN' AS DOUBLE)), (0.1), (-1.5)")
            .await;
        let compared = "SELECT (SELECT count(*) FROM f WHERE v = 0.1) a, \
                        (SELECT count(*) FROM f WHERE v BETWEEN -1.5 AND 0.5) b, \
                        (SELECT count(*) FROM f WHERE v IN (0.1, 1e300)) c, \
                        (SELECT count(*) FROM f WHERE 0.1 < v) d";
        assert_eq!(row(run(compared).await), ["1", "2", "1", "2"]);
    }

    #[test]
    fn numeric_text_takes_an_exponent() {
        for (text, want) in [
            ("-1e3", "-1000"),
            ("1.5E-2", "0.015"),
            (" 2e1 ", "20"),
            ("12.5", "12.5"),
            ("NaN", "NaN"),
            ("1e", "1e"),
        ] {
            assert_eq!(numeric_text(text), want, "{text}");
        }
    }

    // A column's missing value goes to meta as text and comes back from there to every
    // aggregator: one that came back different would give segment rows another value than the
    // leaves gave their rows.
    #[test]
    fn missing_values_survive_the_text_round_trip() {
        let micros = 1_700_000_000_123_456;
        let values = [
            (PgType::Int2, ScalarValue::Int16(Some(-32768))),
            (PgType::Int4, ScalarValue::Int32(Some(7))),
            (PgType::Int8, ScalarValue::Int64(Some(i64::MAX))),
            (PgType::Float4, ScalarValue::Float32(Some(0.1))),
            (PgType::Float8, ScalarValue::Float64(Some(0.1 + 0.2))),
            (
                PgType::Text,
                ScalarValue::Utf8(Some("it's, \"x\" é".to_owned())),
            ),
            (PgType::Bool, ScalarValue::Boolean(Some(false))),
            (PgType::Date, ScalarValue::Date32(Some(-719_162))),
            (
                PgType::Timestamp,
                ScalarValue::TimestampMicrosecond(Some(micros), None),
            ),
            (
                PgType::TimestampTz,
                ScalarValue::TimestampMicrosecond(Some(micros), Some("UTC".into())),
            ),
            (
                PgType::Numeric {
                    precision: 10,
                    scale: 2,
                },
                ScalarValue::Decimal128(Some(-12_345), 10, 2),
            ),
            (
                PgType::Numeric {
                    precision: 28,
                    scale: 0,
                },
                ScalarValue::Decimal128(Some(10_i128.pow(28) - 1), 28, 0),
            ),
            // Its cents would come back as dollars.
            (PgType::Money, ScalarValue::Int64(Some(-123_456_789))),
        ];
        for (ty, value) in values {
            let text = scalar_to_text(ty, &value).unwrap().unwrap();
            assert_eq!(
                scalar_from_text(ty, &text).unwrap(),
                value,
                "{ty:?} as {text}"
            );
        }
        assert_eq!(
            scalar_to_text(PgType::Int4, &ScalarValue::Int32(None)).unwrap(),
            None
        );
    }

    // A stored -0 would be equal to 0 on the leaves but below it in DataFusion, so a count(*)
    // run by the leaves and a SELECT filtered again by DataFusion would disagree.
    #[test]
    fn written_floats_have_no_negative_zero_or_nan_payload() {
        let array: ArrayRef = Arc::new(Float64Array::from(vec![-0.0, -f64::NAN, 1.5]));
        let column = CellColumn::from_array(PgType::Float8, &array).unwrap();
        let bits: Vec<u64> = (0..array.len())
            .map(|row| match column.get(row).unwrap() {
                Cell::Float8(v) => v.unwrap().to_bits(),
                cell => panic!("float8 column: {cell:?}"),
            })
            .collect();
        assert_eq!(bits, [0.0_f64, f64::NAN, 1.5].map(f64::to_bits));
    }

    // Casts as psycopg2 writes them, at the ends of Postgres's range that nanoseconds cannot hold.
    #[tokio::test]
    async fn timestamp_casts_cover_what_postgres_stores() {
        let ctx = datafusion::prelude::SessionContext::new_with_state(
            datafusion::execution::SessionStateBuilder::new()
                .with_type_planner(Arc::new(PgTypePlanner))
                .build(),
        );
        let sql = "SELECT CAST('0001-01-01T00:00:00' AS TIMESTAMP) AS ts, \
                   CAST('9999-12-31T23:59:59.999999+00:00' AS TIMESTAMPTZ) AS tz";
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let schema = batches[0].schema();
        assert_eq!(schema.field(0).data_type(), &PgType::Timestamp.arrow());
        assert_eq!(schema.field(1).data_type(), &PgType::TimestampTz.arrow());
        let micros = |i: usize| {
            batches[0]
                .column(i)
                .as_primitive::<TimestampMicrosecondType>()
                .value(0)
        };
        assert_eq!(
            DateTime::from_timestamp_micros(micros(0))
                .unwrap()
                .naive_utc(),
            NaiveDate::from_ymd_opt(1, 1, 1)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
        );
        assert_eq!(
            DateTime::from_timestamp_micros(micros(1))
                .unwrap()
                .to_rfc3339(),
            "9999-12-31T23:59:59.999999+00:00"
        );
    }
}
