//! A user's composite types (6h-6e): CREATE TYPE … AS (…), its values as Arrow structs whose
//! fields are its attributes, marked `strata.pg_type = "composite <oid>"`, and record_in.
//!
//! Each partition schema on the leaves has the type as a composite of the leaves' types of its
//! attributes, named `composite <oid>`; a column of it is read from the leaves as its text
//! (record_out's) and written to them as text, which the leaves' record_in reads. A type's
//! attributes never change once it is made (ALTER TYPE … ATTRIBUTE is refused), so their Arrow
//! fields are kept by oid for the whole process (`register`): PgType::arrow of a composite is
//! called where no statement's roles are at hand (scans' tasks).

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, RwLock};

use anyhow::{Context as _, Result, bail, ensure};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray, StructArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::sql::sqlparser::ast::{
    ColumnDef, ObjectName, UserDefinedTypeCompositeAttributeDef,
};
use tokio_postgres::GenericClient;
use tokio_postgres::types::{Kind, Type};

use crate::State;
use crate::cluster::{quote_ident, schema_name};
use crate::server::Refusal;
use crate::txn::TxBlock;
use crate::types::PgType;
use crate::udt::{Attribute, UserType};

/// The leaves' name of the composite `oid`.
pub fn leaf_name(oid: i64) -> String {
    format!("composite {oid}")
}

/// The oid the leaves' name `composite <oid>` names, quoted or not.
pub fn leaf_oid(name: &str) -> Option<u32> {
    let name = name
        .strip_prefix('"')
        .and_then(|n| n.strip_suffix('"'))
        .unwrap_or(name);
    let oid = name.strip_prefix("composite ")?;
    (oid.bytes().all(|b| b.is_ascii_digit()) && !oid.starts_with('0'))
        .then(|| oid.parse().ok())
        .flatten()
}

static FIELDS: LazyLock<RwLock<HashMap<u32, Fields>>> = LazyLock::new(Default::default);

/// Keeps the Arrow fields of the composite `oid`'s attributes.
pub fn register(oid: i64, attributes: &[Attribute]) {
    let fields: Fields = (attributes.iter())
        .map(|a| a.ty.field(&a.name, true))
        .collect();
    FIELDS
        .write()
        .expect("composite fields")
        .insert(oid as u32, fields);
}

/// The Arrow fields of the composite `oid`'s attributes; none for a type this process has not
/// loaded.
pub fn fields(oid: u32) -> Fields {
    FIELDS
        .read()
        .expect("composite fields")
        .get(&oid)
        .cloned()
        .unwrap_or_default()
}

pub fn data_type(oid: u32) -> DataType {
    DataType::Struct(fields(oid))
}

/// The composite `field` holds, by its oid: a struct marked so.
pub fn of_field(field: &Field) -> Option<u32> {
    if !matches!(field.data_type(), DataType::Struct(_)) {
        return None;
    }
    leaf_oid(field.metadata().get("strata.pg_type")?)
}

/// format_type's name of the composite `oid`.
pub fn type_name(oid: u32) -> String {
    match crate::roles::current().types.by_oid(i64::from(oid)) {
        Some(t) => t.display(),
        None => leaf_name(i64::from(oid)),
    }
}

/// The type clients are told a column of the composite `oid` has: its own oid.
pub fn wire_type(oid: u32) -> Type {
    let name = match crate::roles::current().types.by_oid(i64::from(oid)) {
        Some(t) => t.name.clone(),
        None => leaf_name(i64::from(oid)),
    };
    Type::new(name, oid, Kind::Composite(Vec::new()), "public".to_owned())
}

/// The type `oid` on the leaves, as `client` (meta) has its attributes.
pub async fn leaf_create(client: &impl GenericClient, oid: i64) -> Result<String> {
    let rows = client
        .query(
            "SELECT name, leaf_type FROM strata_type_attributes WHERE type_oid = $1 \
             ORDER BY attnum",
            &[&oid],
        )
        .await?;
    let attributes: Vec<String> = (rows.iter())
        .map(|r| format!("{} {}", quote_ident(r.get(0)), r.get::<_, String>(1)))
        .collect();
    Ok(format!(
        "CREATE TYPE {} AS ({})",
        quote_ident(&leaf_name(oid)),
        attributes.join(", ")
    ))
}

pub fn leaf_drop(oid: i64) -> String {
    format!("DROP TYPE {}", quote_ident(&leaf_name(oid)))
}

/// The SQL of the leaves' type of each attribute, as CREATE TABLE gives a column's (ddl.rs
/// collate: text in the collation DataFusion orders by, a user's type by its leaves' name).
fn leaf_types(attributes: &[UserDefinedTypeCompositeAttributeDef]) -> Result<Vec<String>> {
    attributes
        .iter()
        .map(|a| {
            ensure!(
                a.collation.is_none(),
                Refusal::unsupported(format!("attribute {}: COLLATE is not supported", a.name))
            );
            let mut column = ColumnDef {
                name: a.name.clone(),
                data_type: a.data_type.clone(),
                options: Vec::new(),
            };
            crate::ddl::collate(&mut column)?;
            let mut sql = column.to_string();
            // ColumnDef writes the name first.
            let name = a.name.to_string();
            sql.drain(..name.len());
            Ok(sql.trim_start().to_owned())
        })
        .collect()
}

/// CREATE TYPE `name` AS (`attributes`).
pub async fn create(
    state: &State,
    block: Option<&TxBlock>,
    name: &ObjectName,
    attributes: &[UserDefinedTypeCompositeAttributeDef],
) -> Result<()> {
    let leaf_types = leaf_types(attributes)?;
    let (txs, groups, oid) = crate::udt::create_type(state, block, name, "c").await?;
    let ddl = format!(
        "CREATE TYPE {} AS ({})",
        quote_ident(&leaf_name(oid)),
        (attributes.iter().zip(&leaf_types))
            .map(|(a, t)| format!("{} {t}", a.name))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let (first_leaf, first) = (groups[0].0, groups[0].1[0]);
    for (leaf, partitions) in &groups {
        for &p in partitions {
            txs.leaf(*leaf)
                .batch_execute(&format!(
                    "SET LOCAL search_path TO {}; {ddl}",
                    schema_name(p)
                ))
                .await
                .with_context(|| format!("create type {oid} in partition {p}"))?;
        }
    }
    // The attributes as the leaves made them: their names folded, their types resolved.
    let relation = format!("{}.{}", schema_name(first), quote_ident(&leaf_name(oid)));
    let rows = txs
        .leaf(first_leaf)
        .query(
            &format!(
                "SELECT a.attnum, a.attname::text, {} FROM pg_attribute a \
                 JOIN pg_type t ON t.oid = a.atttypid \
                 WHERE a.attrelid = (SELECT typrelid FROM pg_type WHERE oid = $1::text::regtype) \
                 AND a.attnum > 0 ORDER BY a.attnum",
                crate::ddl::typname_sql("t", "a.atttypmod", "a.attndims")
            ),
            &[&relation],
        )
        .await?;
    for (row, leaf_type) in rows.iter().zip(&leaf_types) {
        let (attnum, attname, typname): (i16, String, String) =
            (row.get(0), row.get(1), row.get(2));
        // An alias type's: the leaves' would name their catalog's objects (PgType::Reg).
        let ty = PgType::from_typname(&typname)
            .filter(|ty| !matches!(ty, PgType::Reg(_)))
            .ok_or_else(|| PgType::unsupported(&attname, &typname))?;
        // The leaves hold an enum's keys, which a record's text would carry where its labels
        // are read (enums.rs).
        ensure!(
            !matches!(
                ty,
                PgType::Enum { .. } | PgType::Array(crate::types::Element::Enum { .. }, _)
            ),
            Refusal::unsupported(format!(
                "attribute {attname}: enums in composite types are not supported"
            ))
        );
        txs.meta()
            .execute(
                "INSERT INTO strata_type_attributes (type_oid, attnum, name, typname, leaf_type) \
                 VALUES ($1, $2, $3, $4, $5)",
                &[&oid, &attnum, &attname, &ty.name(), leaf_type],
            )
            .await?;
    }
    crate::udt::finish(state, txs).await
}

// --- record_in --------------------------------------------------------------------------------

fn malformed(text: &str, detail: &str) -> Refusal {
    Refusal::new("22P02", format!("malformed record literal: \"{text}\""))
        .detail(detail)
        .literal(text)
}

/// record_in's fields of `text`, for `n` attributes: each one's text, None for NULL.
pub fn split(text: &str, n: usize) -> Result<Vec<Option<String>>, Refusal> {
    let mut chars = text.chars().peekable();
    while chars.next_if(|c| c.is_ascii_whitespace()).is_some() {}
    if chars.next() != Some('(') {
        return Err(malformed(text, "Missing left parenthesis."));
    }
    let mut fields = Vec::with_capacity(n);
    for i in 0..n {
        if i > 0 && chars.next_if_eq(&',').is_none() {
            return Err(malformed(text, "Too few columns."));
        }
        if matches!(chars.peek(), Some(',' | ')')) {
            fields.push(None);
            continue;
        }
        let mut value = String::new();
        let mut quoted = false;
        loop {
            match chars.peek().copied() {
                None => return Err(malformed(text, "Unexpected end of input.")),
                Some(',' | ')') if !quoted => break,
                Some(c) => {
                    chars.next();
                    match c {
                        '\\' => match chars.next() {
                            Some(c) => value.push(c),
                            None => return Err(malformed(text, "Unexpected end of input.")),
                        },
                        '"' if !quoted => quoted = true,
                        '"' if chars.next_if_eq(&'"').is_some() => value.push('"'),
                        '"' => quoted = false,
                        c => value.push(c),
                    }
                }
            }
        }
        fields.push(Some(value));
    }
    if chars.next() != Some(')') {
        return Err(malformed(text, "Too many columns."));
    }
    while chars.next_if(|c| c.is_ascii_whitespace()).is_some() {}
    if chars.next().is_some() {
        return Err(malformed(text, "Junk after right parenthesis."));
    }
    Ok(fields)
}

/// record_in of each of `texts` as the composite `oid`, each field by its type's input.
pub fn from_text(
    texts: &ArrayRef,
    oid: u32,
    safe: bool,
    cx: &crate::datetime::Context,
) -> Result<ArrayRef> {
    let fields = fields(oid);
    let texts = datafusion::arrow::compute::cast(texts, &DataType::Utf8)?;
    let texts = texts.as_string::<i32>();
    let mut columns: Vec<Vec<Option<String>>> = vec![Vec::with_capacity(texts.len()); fields.len()];
    let mut valid = Vec::with_capacity(texts.len());
    for text in texts.iter() {
        let split = text.map(|t| split(t, fields.len())).transpose();
        let split = match split {
            Err(_) if safe => None,
            split => split?,
        };
        valid.push(split.is_some());
        let split = split.unwrap_or_else(|| vec![None; fields.len()]);
        for (column, value) in columns.iter_mut().zip(split) {
            column.push(value);
        }
    }
    let columns = (fields.iter().zip(columns))
        .map(|(field, values)| {
            let ty = PgType::of_field(field).context("an attribute's type")?;
            // The attribute's typmod, which its input applies: a varchar(n) too long, a
            // numeric(p, s) past p digits, refused (COPY's checks of the same).
            let values = values
                .into_iter()
                .map(|v| {
                    let Some(v) = v else { return Ok(None) };
                    if let Some(refusal) = crate::copy::input_refusal(ty, &v) {
                        return Err(refusal);
                    }
                    match ty {
                        PgType::Numeric { precision, scale } => crate::numeric::canonical(
                            &v,
                            Some((u16::from(precision), u16::from(scale))),
                        )
                        .map(Some),
                        _ => Ok(Some(v)),
                    }
                })
                .map(|v| match v {
                    Err(_) if safe => Ok(None),
                    v => v,
                })
                .collect::<Result<Vec<_>, Refusal>>()?;
            let values: ArrayRef = Arc::new(StringArray::from(values));
            match ty {
                PgType::Text => Ok(values),
                ty => crate::types::cast_text(&values, ty, safe, cx),
            }
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(StructArray::try_new(
        fields,
        columns,
        Some(valid.into()),
    )?))
}

/// record_recv of each of `values` as the composite `oid`: its column count, then each column's
/// type oid, length (-1 for NULL) and bytes, read by that type's receive function.
pub fn from_binary(
    oid: u32,
    values: &[Option<bytes::Bytes>],
    xml: crate::xml::Mode,
) -> Result<ArrayRef> {
    let fields = fields(oid);
    let types = (fields.iter())
        .map(|f| PgType::of_field(f).context("an attribute's type"))
        .collect::<Result<Vec<_>>>()?;
    let mut columns: Vec<Vec<Option<bytes::Bytes>>> =
        vec![Vec::with_capacity(values.len()); fields.len()];
    let mut valid = Vec::with_capacity(values.len());
    let short = || Refusal::new("08P01", "insufficient data left in message");
    for value in values {
        valid.push(value.is_some());
        let Some(raw) = value else {
            columns.iter_mut().for_each(|c| c.push(None));
            continue;
        };
        let mut at = 0;
        let int = |at: &mut usize| -> Result<i32, Refusal> {
            let bytes = raw.get(*at..*at + 4).ok_or_else(short)?;
            *at += 4;
            Ok(i32::from_be_bytes(bytes.try_into().expect("four bytes")))
        };
        let count = int(&mut at)?;
        if usize::try_from(count).ok() != Some(fields.len()) {
            bail!(Refusal::new(
                "42804",
                format!(
                    "wrong number of columns: {count}, expected {}",
                    fields.len()
                )
            ));
        }
        let mut items = Vec::with_capacity(fields.len());
        for (i, ty) in types.iter().enumerate() {
            let sent = int(&mut at)? as u32;
            let expected = ty.wire();
            if sent != expected.oid() {
                let sent_name = Type::from_oid(sent)
                    .map_or_else(|| "-".to_owned(), |t| crate::pgcatalog::type_display(&t));
                bail!(Refusal::new(
                    "42804",
                    format!(
                        "binary data has type {sent} ({sent_name}) instead of expected {} ({}) in record column {}",
                        expected.oid(),
                        crate::pgcatalog::type_display(&expected),
                        i + 1
                    )
                ));
            }
            let len = int(&mut at)?;
            items.push(match usize::try_from(len) {
                Ok(len) => {
                    let item = (raw.get(at..at + len)).ok_or_else(|| {
                        Refusal::new("22P03", "insufficient data left in message")
                    })?;
                    at += len;
                    Some(raw.slice_ref(item))
                }
                Err(_) => None,
            });
        }
        if at != raw.len() {
            bail!(Refusal::new("22P03", "incorrect binary data format"));
        }
        for (column, item) in columns.iter_mut().zip(items) {
            column.push(item);
        }
    }
    let columns = (fields.iter().zip(types).zip(columns))
        .map(|((field, ty), values)| {
            let array = crate::types::column_from_binary(ty, &values, xml)?;
            Ok(datafusion::arrow::compute::cast(&array, field.data_type())?)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(StructArray::try_new(
        fields,
        columns,
        Some(valid.into()),
    )?))
}

/// record_out's text of each of `records`.
pub fn texts(records: &ArrayRef) -> Result<ArrayRef> {
    let options = Arc::new(pgwire::types::format::FormatOptions::default());
    Ok(crate::server::record_values(
        records.as_struct(),
        false,
        options,
    )?)
}

/// The refusal in `e`'s chain (an attribute's input's, inside Arrow's error), pointing at the
/// record's `literal` where it is one.
fn external(e: anyhow::Error, literal: Option<&str>) -> DataFusionError {
    let refusal = e
        .chain()
        .find_map(|e| e.downcast_ref::<Refusal>())
        .map(Refusal::copy);
    match (refusal, literal) {
        (Some(r), Some(text)) => DataFusionError::External(Box::new(r.literal(text))),
        (Some(r), None) => DataFusionError::External(Box::new(r)),
        (None, _) => DataFusionError::External(e.into()),
    }
}

const RECORD_IN: &str = "strata_record_in";
const RECORD_AS: &str = "strata_record_as";

/// strata_record_in(text) of the composite `oid`.
pub fn input_call(oid: u32, text: Expr) -> Expr {
    let udf = RecordIn {
        oid,
        signature: Signature::any(1, Volatility::Stable),
    };
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::new_from_impl(udf)),
        vec![text],
    ))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct RecordIn {
    oid: u32,
    signature: Signature,
}

impl ScalarUDFImpl for RecordIn {
    fn name(&self) -> &str {
        RECORD_IN
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(data_type(self.oid))
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(Arc::new(
            PgType::Composite { oid: self.oid }.field(RECORD_IN, true),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let cx = crate::datetime::Context::of(&args.config_options);
        let (array, scalar) = match &args.args[0] {
            ColumnarValue::Scalar(v) => (v.to_array()?, true),
            ColumnarValue::Array(a) => (a.clone(), false),
        };
        let literal = match (scalar, &args.args[0]) {
            (true, ColumnarValue::Scalar(ScalarValue::Utf8(Some(t)))) => Some(t.as_str()),
            _ => None,
        };
        let out = from_text(&array, self.oid, false, &cx).map_err(|e| external(e, literal))?;
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?),
            false => ColumnarValue::Array(out),
        })
    }
}

/// `record`, a record of the composite `oid`'s attributes' types (a named_struct of each field
/// cast), as a value of the composite: NULL where `source` is.
pub fn as_call(oid: u32, source: Expr, record: Expr) -> Expr {
    let udf = RecordAs {
        oid,
        signature: Signature::any(2, Volatility::Immutable),
    };
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::new_from_impl(udf)),
        vec![source, record],
    ))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct RecordAs {
    oid: u32,
    signature: Signature,
}

impl ScalarUDFImpl for RecordAs {
    fn name(&self) -> &str {
        RECORD_AS
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(data_type(self.oid))
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(Arc::new(
            PgType::Composite { oid: self.oid }.field(RECORD_AS, true),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let source = args.args[0].to_array(rows)?;
        let record = args.args[1].to_array(rows)?;
        let record = record.as_struct();
        let out: ArrayRef = Arc::new(StructArray::try_new(
            fields(self.oid),
            record.columns().to_vec(),
            source.logical_nulls(),
        )?);
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?),
            false => ColumnarValue::Array(out),
        })
    }
}

/// The composite a cast of a value of `from` to a composite reads it as: a record (an anonymous
/// one or another composite) field by field, which must have as many as the type.
pub fn convert(
    oid: u32,
    inner: &Expr,
    from: &DataType,
    cast: impl Fn(Expr, &FieldRef) -> DfResult<Expr>,
) -> DfResult<Expr> {
    let DataType::Struct(from_fields) = from else {
        unreachable!("a record");
    };
    let to = fields(oid);
    if from_fields.len() != to.len() {
        let detail = match from_fields.len() < to.len() {
            true => "Input has too few columns.",
            false => "Input has too many columns.",
        };
        return Err(DataFusionError::External(Box::new(
            Refusal::new(
                "42846",
                format!("cannot cast type record to {}", type_name(oid)),
            )
            .detail(detail),
        )));
    }
    let mut args = Vec::with_capacity(to.len() * 2);
    for (source, target) in from_fields.iter().zip(to.iter()) {
        let value =
            datafusion::functions::core::expr_fn::get_field(inner.clone(), source.name().as_str());
        args.push(Expr::Literal(
            ScalarValue::Utf8(Some(target.name().clone())),
            None,
        ));
        args.push(cast(value, target)?);
    }
    let record = datafusion::functions::core::expr_fn::named_struct(args);
    Ok(as_call(oid, inner.clone(), record))
}

/// `other`, a record compared with a value of the composite `oid` (on the left where
/// `composite_left`), as record_eq and record_cmp compare them: of as many columns, each of the
/// composite's attribute's type, an unknown literal of none. Its fields named as the composite's.
pub fn compared(
    oid: u32,
    other: &Expr,
    composite_left: bool,
    schema: &datafusion::common::DFSchema,
) -> DfResult<Expr> {
    use datafusion::logical_expr::ExprSchemable;
    let (_, field) = other.to_field(schema)?;
    let DataType::Struct(from) = field.data_type() else {
        unreachable!("a record");
    };
    let to = fields(oid);
    let refuse = |m: String| DataFusionError::External(Box::new(Refusal::new("42804", m)));
    if from.len() != to.len() {
        return Err(refuse(
            "cannot compare record types with different numbers of columns".to_owned(),
        ));
    }
    let items = match other {
        Expr::ScalarFunction(f) if f.name() == "named_struct" => Some(&f.args),
        _ => None,
    };
    let name = |ty: Option<Type>| {
        ty.map_or("unknown".to_owned(), |ty| {
            crate::pgcatalog::type_display(&ty)
        })
    };
    for (i, (source, target)) in from.iter().zip(to.iter()).enumerate() {
        let item = items.and_then(|args| args.get(2 * i + 1));
        let source_type = match item {
            Some(Expr::Literal(ScalarValue::Utf8(Some(_)), m))
                if m.as_ref().is_none_or(|m| m.is_empty()) =>
            {
                None
            }
            Some(Expr::Literal(ScalarValue::Int64(Some(n)), None)) if i32::try_from(*n).is_ok() => {
                Some(Type::INT4)
            }
            _ => Some(pg_type_of(source)),
        };
        let target_type = Some(pg_type_of(target));
        if source_type != target_type {
            let (l, r) = match composite_left {
                true => (name(target_type), name(source_type)),
                false => (name(source_type), name(target_type)),
            };
            return Err(refuse(format!(
                "cannot compare dissimilar column types {l} and {r} at record column {}",
                i + 1
            )));
        }
    }
    let mut args = Vec::with_capacity(to.len() * 2);
    for (source, target) in from.iter().zip(to.iter()) {
        args.push(Expr::Literal(
            ScalarValue::Utf8(Some(target.name().clone())),
            None,
        ));
        let value =
            datafusion::functions::core::expr_fn::get_field(other.clone(), source.name().as_str());
        args.push(match source.data_type() == target.data_type() {
            true => value,
            false => Expr::Cast(datafusion::logical_expr::Cast::new_from_field(
                Box::new(value),
                Arc::clone(target),
            )),
        });
    }
    let record = datafusion::functions::core::expr_fn::named_struct(args);
    Ok(as_call(oid, other.clone(), record))
}

/// The Postgres type of a value of `field`: its mark's, or its Arrow type's.
fn pg_type_of(field: &FieldRef) -> Type {
    crate::server::pg_type(field)
        .or_else(|| arrow_pg::datatypes::field_into_pg_type(field).ok())
        .unwrap_or(Type::UNKNOWN)
}

/// `record` IS NULL (`not`: IS NOT NULL) as Postgres tests a row: whether every field is NULL
/// (none is), the record itself NULL counting as all of them.
pub fn null_call(record: Expr, not: bool) -> Expr {
    let udf = RecordNull {
        not,
        signature: Signature::any(1, Volatility::Immutable),
    };
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::new_from_impl(udf)),
        vec![record],
    ))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct RecordNull {
    not: bool,
    signature: Signature,
}

impl ScalarUDFImpl for RecordNull {
    fn name(&self) -> &str {
        match self.not {
            true => "strata_record_is_not_null",
            false => "strata_record_is_null",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Boolean, false)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let rows = if scalar { 1 } else { args.number_rows };
        let array = args.args[0].to_array(rows)?;
        let records = array.as_struct();
        // A NULL field of type Null (`ROW(1, NULL)`) is NULL by its logical nulls only.
        let nulls: Vec<_> = records
            .columns()
            .iter()
            .map(|c| c.logical_nulls())
            .collect();
        let out: datafusion::arrow::array::BooleanArray = (0..records.len())
            .map(|row| {
                let null = records.is_null(row);
                let mut fields = nulls
                    .iter()
                    .map(|n| n.as_ref().is_some_and(|n| n.is_null(row)));
                Some(match self.not {
                    true => !null && fields.all(|n| !n),
                    false => null || fields.all(|n| n),
                })
            })
            .collect();
        let out: ArrayRef = Arc::new(out);
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?),
            false => ColumnarValue::Array(out),
        })
    }
}

/// Refuses ALTER TYPE's operations a composite has none of here.
pub fn check_alter(t: &UserType) -> Result<()> {
    if matches!(t.kind, crate::udt::Kind::Composite(_)) {
        bail!(Refusal::new(
            "42809",
            format!("{} is not an enum", t.display())
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fields_of(text: &str, n: usize) -> Result<Vec<Option<String>>, String> {
        split(text, n).map_err(|e| e.detail.unwrap_or_default())
    }

    #[test]
    fn record_in_splits_as_postgres() {
        let some = |s: &str| Some(s.to_owned());
        assert_eq!(fields_of("(1,x)", 2), Ok(vec![some("1"), some("x")]));
        assert_eq!(fields_of("  (,)  ", 2), Ok(vec![None, None]));
        assert_eq!(fields_of("(\"\",a b)", 2), Ok(vec![some(""), some("a b")]));
        assert_eq!(
            fields_of("(\"a\"\"b\",c\\,d)", 2),
            Ok(vec![some("a\"b"), some("c,d")])
        );
        assert_eq!(fields_of("(\"(1,2)\")", 1), Ok(vec![some("(1,2)")]));
        assert_eq!(fields_of("1,2", 2), Err("Missing left parenthesis.".into()));
        assert_eq!(fields_of("(1)", 2), Err("Too few columns.".into()));
        assert_eq!(fields_of("(1,2,3)", 2), Err("Too many columns.".into()));
        assert_eq!(fields_of("(1,2", 2), Err("Unexpected end of input.".into()));
        assert_eq!(
            fields_of("(1,2) x", 2),
            Err("Junk after right parenthesis.".into())
        );
    }

    #[test]
    fn leaf_names_are_read_back() {
        assert_eq!(leaf_oid("composite 16390"), Some(16390));
        assert_eq!(leaf_oid("\"composite 16390\""), Some(16390));
        assert_eq!(leaf_oid("composite 012"), None);
        assert_eq!(leaf_oid("enum 16390"), None);
    }
}
