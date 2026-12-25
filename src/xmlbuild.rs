//! xml's constructors (D175): XMLELEMENT, XMLFOREST, XMLPI, XMLROOT and XMLCONCAT, which vendor's
//! parser makes calls of strata's functions of their names (parse_strata_xml_constructor), and
//! Postgres's functions xmlcomment, xmltext, xml_is_well_formed* and xmlagg (xml.c). A value is
//! written as map_sql_value_to_xml_value writes it: an xml as it is, a string escaped, a boolean
//! as `true`, a date or timestamp as XML Schema's, a bytea in base64, an array's elements each in
//! `<element>`; vendor's planner casts the other types to text first, as Postgres writes them
//! with their output functions. Nothing here runs on the leaves (table::leaf_sql).

use std::collections::HashSet;
use std::fmt::Write as _;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::{DateTime, Offset, Timelike};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Field, FieldRef, TimeUnit, TimestampMicrosecondType,
};
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue, internal_err};
use datafusion::functions_aggregate::array_agg::array_agg_udaf;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;
use pgwire::types::format::FormatOptions;
use tokio_postgres::types::Type;

use crate::server::Refusal;
use crate::types::{Element, PgType};
use crate::xml::{Mode, check, declaration, name_char, name_start};

/// The functions, by the names Postgres's syntax and catalog give them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Build {
    Element,
    Forest,
    Pi,
    Root,
    Concat,
    Comment,
    Text,
    WellFormed,
    WellFormedDocument,
    WellFormedContent,
}

impl Build {
    pub const ALL: [Build; 10] = [
        Build::Element,
        Build::Forest,
        Build::Pi,
        Build::Root,
        Build::Concat,
        Build::Comment,
        Build::Text,
        Build::WellFormed,
        Build::WellFormedDocument,
        Build::WellFormedContent,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Build::Element => "xmlelement",
            Build::Forest => "xmlforest",
            Build::Pi => "xmlpi",
            Build::Root => "xmlroot",
            Build::Concat => "xmlconcat",
            Build::Comment => "xmlcomment",
            Build::Text => "xmltext",
            Build::WellFormed => "xml_is_well_formed",
            Build::WellFormedDocument => "xml_is_well_formed_document",
            Build::WellFormedContent => "xml_is_well_formed_content",
        }
    }
}

/// Whether `name` is one of the functions here, which the leaves would not run as strata does.
pub fn is_function(name: &str) -> bool {
    Build::ALL.iter().any(|b| b.name() == name)
}

/// Registers the functions and xmlagg.
pub fn install(ctx: &SessionContext) {
    for build in Build::ALL {
        ctx.register_udf(ScalarUDF::new_from_impl(XmlBuild {
            build,
            signature: Signature::user_defined(Volatility::Stable),
        }));
    }
    ctx.register_udaf(AggregateUDF::new_from_impl(XmlAgg {
        inner: Arc::new(array_agg_udaf().as_ref().clone()),
        signature: Signature::any(1, Volatility::Immutable),
    }));
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// map_sql_identifier_to_xml_name (not fully escaped, periods kept): an SQL name as an XML name,
/// a character no XML name may have where it is written `_xHHHH_`, as `_x` itself is.
pub fn xml_name(ident: &str) -> String {
    let chars: Vec<char> = ident.chars().collect();
    let mut out = String::with_capacity(ident.len());
    for (i, &c) in chars.iter().enumerate() {
        if c == ':' && i == 0 {
            out.push_str("_x003A_");
        } else if c == '_' && chars.get(i + 1) == Some(&'x') {
            out.push_str("_x005F_");
        } else if (i == 0 && !name_start(c)) || !name_char(c) {
            let _ = write!(out, "_x{:04X}_", c as u32);
        } else {
            out.push(c);
        }
    }
    out
}

/// escape_xml: a string written into an element.
pub(crate) fn escape_xml(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '\r' => out.push_str("&#x0d;"),
            c => out.push(c),
        }
    }
    out
}

/// libxml2's xmlTextWriterWriteAttribute: an attribute's value between its double quotes.
fn escape_attribute(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\r' => out.push_str("&#13;"),
            '\n' => out.push_str("&#10;"),
            '\t' => out.push_str("&#9;"),
            c => out.push(c),
        }
    }
    out
}

/// libxml2's xmlEncodeSpecialChars, which xmltext writes with.
fn encode_special(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\r' => out.push_str("&#13;"),
            c => out.push(c),
        }
    }
    out
}

/// What values are written in: the session's zone, a timestamptz's offset's, and its styles, the
/// text of an array's floats, intervals and times, which vendor's planner casts to text only
/// where they are not in one.
struct Session {
    zone: Option<Tz>,
    styles: FormatOptions,
}

/// map_sql_value_to_xml_value of the value at `row` of `array`, None for NULL: an xml (`xml`) as
/// it is, a string escaped where `escape`, the elements of an array (of any dimensions) each
/// in `<element>`, written as their own values are, escaped.
fn xml_value(
    array: &ArrayRef,
    row: usize,
    xml: bool,
    escape: bool,
    session: &Session,
) -> DfResult<Option<String>> {
    // A NULL literal's NullArray has no null buffer, which is_null reads.
    if array.data_type().is_null() || array.is_null(row) {
        return Ok(None);
    }
    let one = array.slice(row, 1);
    Ok(Some(match array.data_type() {
        DataType::List(_) => {
            let mut out = String::new();
            elements(&array.as_list::<i32>().value(row), xml, session, &mut out)?;
            out
        }
        DataType::Date32 => {
            let days = array.as_primitive::<Date32Type>().value(row);
            if days == i32::MAX || days == i32::MIN {
                return Err(refusal(
                    Refusal::new("22008", "date out of range")
                        .detail("XML does not support infinite date values."),
                ));
            }
            let epoch = DateTime::UNIX_EPOCH.date_naive();
            (epoch + chrono::Duration::days(days.into()))
                .format("%Y-%m-%d")
                .to_string()
        }
        DataType::Timestamp(_, offset) => {
            let micros = cast(&one, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
            let micros = micros.as_primitive::<TimestampMicrosecondType>().value(0);
            xsd_timestamp(micros, offset.is_some().then_some(session.zone.as_ref()))?
        }
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            let bytes = cast(&one, &DataType::Binary)?;
            BASE64.encode(bytes.as_binary::<i32>().value(0))
        }
        ty => {
            let text = match ty {
                DataType::Float16
                | DataType::Float32
                | DataType::Float64
                | DataType::Interval(_)
                | DataType::Duration(_)
                | DataType::Time64(_) => {
                    Arc::new(crate::timezone::texts(&one, session.styles.clone())?) as ArrayRef
                }
                _ => cast(&one, &DataType::Utf8)?,
            };
            let text = text.as_string::<i32>().value(0);
            match escape && !xml {
                true => escape_xml(text),
                false => text.to_owned(),
            }
        }
    }))
}

/// An array's elements, of its innermost dimension, each written in `<element>`; NULLs left out.
fn elements(array: &ArrayRef, xml: bool, session: &Session, out: &mut String) -> DfResult<()> {
    if let DataType::List(_) = array.data_type() {
        let lists = array.as_list::<i32>();
        for i in (0..lists.len()).filter(|&i| lists.is_valid(i)) {
            elements(&lists.value(i), xml, session, out)?;
        }
        return Ok(());
    }
    for row in 0..array.len() {
        if let Some(value) = xml_value(array, row, xml, true, session)? {
            out.push_str("<element>");
            out.push_str(&value);
            out.push_str("</element>");
        }
    }
    Ok(())
}

/// A timestamp as XML Schema's dateTime, `2024-01-02T03:04:05.25`; a timestamptz (`zone`, the
/// session's, None for UTC) with its offset there, `+08:00`.
fn xsd_timestamp(micros: i64, zone: Option<Option<&Tz>>) -> DfResult<String> {
    if micros == i64::MAX || micros == i64::MIN {
        return Err(refusal(
            Refusal::new("22008", "timestamp out of range")
                .detail("XML does not support infinite timestamp values."),
        ));
    }
    let Some(utc) = DateTime::from_timestamp_micros(micros) else {
        return Err(refusal(Refusal::new("22008", "timestamp out of range")));
    };
    let (local, offset) = match zone {
        None => (utc.naive_utc(), None),
        Some(None) => (utc.naive_utc(), Some(0)),
        Some(Some(zone)) => {
            let local = utc.with_timezone(zone);
            (
                local.naive_local(),
                Some(local.offset().fix().local_minus_utc()),
            )
        }
    };
    let mut out = local.format("%Y-%m-%dT%H:%M:%S").to_string();
    let fraction = local.nanosecond() / 1000;
    if fraction != 0 {
        let digits = format!("{fraction:06}");
        out.push('.');
        out.push_str(digits.trim_end_matches('0'));
    }
    if let Some(seconds) = offset {
        let sign = if seconds < 0 { '-' } else { '+' };
        let seconds = seconds.abs();
        let _ = write!(out, "{sign}{:02}:{:02}", seconds / 3600, seconds / 60 % 60);
        if seconds % 60 != 0 {
            let _ = write!(out, ":{:02}", seconds % 60);
        }
    }
    Ok(out)
}

/// print_xml_decl: the declaration of `version` and `standalone`, empty where it says only what
/// one without them would (version 1.0).
fn print_declaration(version: Option<&str>, standalone: Option<bool>) -> String {
    if version.is_none_or(|v| v == "1.0") && standalone.is_none() {
        return String::new();
    }
    let standalone = match standalone {
        Some(true) => " standalone=\"yes\"",
        Some(false) => " standalone=\"no\"",
        None => "",
    };
    format!(
        "<?xml version=\"{}\"{standalone}?>",
        version.unwrap_or("1.0")
    )
}

/// xmlconcat: the texts one after another without their declarations, under one that says the
/// version they all have and the standalone of the least standalone, where any says one.
fn concat<'a>(texts: impl Iterator<Item = &'a str>) -> Option<String> {
    let mut out = String::new();
    let mut any = false;
    // 1 yes, 0 no, -1 not said: Postgres's global_standalone.
    let mut standalone = 1;
    let mut version: Option<&str> = None;
    let mut no_version = false;
    for text in texts {
        any = true;
        let (len, own_version, own_standalone) = match declaration(text) {
            Ok(d) => (d.len, d.version, d.standalone),
            Err(_) => (0, None, None),
        };
        match own_standalone {
            Some(false) if standalone == 1 => standalone = 0,
            None => standalone = -1,
            _ => {}
        }
        match (own_version, version) {
            (None, _) => no_version = true,
            (Some(v), None) => version = Some(v),
            (Some(v), Some(global)) if v != global => no_version = true,
            _ => {}
        }
        out.push_str(&text[len..]);
    }
    if !any {
        return None;
    }
    if !no_version || standalone >= 0 {
        let standalone = (standalone >= 0).then_some(standalone == 1);
        let declared = print_declaration(version.filter(|_| !no_version), standalone);
        out.insert_str(0, &declared);
    }
    Some(out)
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct XmlBuild {
    build: Build,
    signature: Signature,
}

/// The text of a literal at `k`, the names vendor's parser passes.
fn name_at(args: &ReturnFieldArgs, k: usize) -> Option<String> {
    match args.scalar_arguments.get(k).copied().flatten() {
        Some(ScalarValue::Utf8(Some(name))) => Some(name.clone()),
        _ => None,
    }
}

impl ScalarUDFImpl for XmlBuild {
    fn name(&self) -> &str {
        self.build.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// As they are: function resolution (procs.rs) cast the catalog's functions' arguments, and
    /// return_field_from_args refuses what transformXmlExpr would not coerce.
    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok(types.to_vec())
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        internal_err!("return_field_from_args is used instead")
    }

    /// transformXmlExpr's refusals: an XMLATTRIBUTES or XMLFOREST value unnamed and no column
    /// (42601), an attribute named twice (42601), an argument that does not coerce to xml (42804).
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let typed = |k: usize| {
            let field = args.arg_fields.get(k)?;
            crate::resolution::typed_arg(field, args.scalar_arguments.get(k).copied().flatten())
        };
        let not_xml = |what: &str, k: usize| {
            let ty = typed(k).filter(|ty| *ty != Type::XML)?;
            let message = format!(
                "argument of {what} must be type xml, not type {}",
                crate::pgcatalog::type_display(&ty)
            );
            Some(crate::resolution::refused_at(
                Refusal::new("42804", message),
                &args,
                k + 1,
            ))
        };
        let unnamed = |what: &str, at: usize| {
            crate::resolution::refused_at(
                Refusal::new(
                    "42601",
                    format!("unnamed XML {what} value must be a column reference"),
                ),
                &args,
                at,
            )
        };
        match self.build {
            Build::Element => {
                let Some(count) = args
                    .scalar_arguments
                    .get(1)
                    .copied()
                    .flatten()
                    .and_then(integer)
                else {
                    return internal_err!("xmlelement takes its attributes' count");
                };
                let count = count as usize;
                let mut seen = HashSet::new();
                for i in 0..count {
                    let Some(name) = name_at(&args, 2 + 4 * i) else {
                        return Err(unnamed("attribute", 4 + 4 * i));
                    };
                    let name = xml_name(&name);
                    if !seen.insert(name.clone()) {
                        return Err(crate::resolution::refused_at(
                            Refusal::new(
                                "42601",
                                format!("XML attribute name \"{name}\" appears more than once"),
                            ),
                            &args,
                            4 + 4 * i,
                        ));
                    }
                }
            }
            Build::Forest => {
                for i in 0..args.arg_fields.len() / 4 {
                    if name_at(&args, 4 * i).is_none() {
                        return Err(unnamed("element", 4 * i + 2));
                    }
                }
            }
            Build::Concat => {
                for i in 0..args.arg_fields.len() / 3 {
                    if let Some(refused) = not_xml("XMLCONCAT", 3 * i) {
                        return Err(refused);
                    }
                }
            }
            Build::Root => {
                if let Some(refused) = not_xml("XMLROOT", 0) {
                    return Err(refused);
                }
            }
            _ => {}
        }
        Ok(Arc::new(match self.build {
            Build::WellFormed | Build::WellFormedDocument | Build::WellFormedContent => {
                Field::new(self.name(), DataType::Boolean, true)
            }
            _ => PgType::Xml.field(self.name(), true),
        }))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = args.number_rows;
        let arrays = (args.args.iter())
            .map(|a| a.to_array(rows))
            .collect::<DfResult<Vec<_>>>()?;
        let cx = crate::datetime::Context::of(&args.config_options);
        let session = Session {
            zone: cx.zone,
            styles: crate::settings::styles(&args.config_options),
        };
        let xml = |k: usize| {
            let field = &args.arg_fields[k];
            crate::pgtypes::is_xml(field) || crate::pgtypes::typed_list(field) == Some(Element::Xml)
        };
        // An unknown literal of xml, which xml_in reads as the session's xmloption takes it, as
        // Postgres's parser does: refused at the literal.
        let read = |k: usize, text: &str| -> DfResult<()> {
            match xml(k) {
                true => Ok(()),
                false => check(text, cx.xml()).map_err(|e| refusal(e.literal(text))),
            }
        };
        let text = |k: usize, row: usize| -> DfResult<Option<String>> {
            xml_value(&arrays[k], row, true, false, &session)
        };
        let output: ArrayRef = match self.build {
            Build::Element => {
                let name = xml_name(&scalar_text(&args.args[0])?);
                let count = match &args.args[1] {
                    ColumnarValue::Scalar(n) => integer(n),
                    _ => None,
                };
                let Some(count) = count.map(|n| n as usize) else {
                    return internal_err!("xmlelement takes its attributes' count");
                };
                let attributes: Vec<(String, usize)> = (0..count)
                    .map(|i| Ok((xml_name(&scalar_text(&args.args[2 + 4 * i])?), 3 + 4 * i)))
                    .collect::<DfResult<_>>()?;
                let content = 2 + 4 * count..arrays.len();
                let mut out = Vec::with_capacity(rows);
                for row in 0..rows {
                    let mut element = format!("<{name}");
                    for (attribute, k) in &attributes {
                        if let Some(value) = xml_value(&arrays[*k], row, xml(*k), false, &session)?
                        {
                            let _ =
                                write!(element, " {attribute}=\"{}\"", escape_attribute(&value));
                        }
                    }
                    let mut inner = None::<String>;
                    for k in content.clone() {
                        if let Some(value) = xml_value(&arrays[k], row, xml(k), true, &session)? {
                            inner.get_or_insert_with(String::new).push_str(&value);
                        }
                    }
                    match inner {
                        Some(inner) => {
                            let _ = write!(element, ">{inner}</{name}>");
                        }
                        None => element.push_str("/>"),
                    }
                    out.push(Some(element));
                }
                Arc::new(StringArray::from(out))
            }
            Build::Forest => {
                let names: Vec<String> = (0..arrays.len() / 4)
                    .map(|i| Ok(xml_name(&scalar_text(&args.args[4 * i])?)))
                    .collect::<DfResult<_>>()?;
                let mut out = Vec::with_capacity(rows);
                for row in 0..rows {
                    let mut forest = None::<String>;
                    for (i, name) in names.iter().enumerate() {
                        let k = 4 * i + 1;
                        if let Some(value) = xml_value(&arrays[k], row, xml(k), true, &session)? {
                            let _ = write!(
                                forest.get_or_insert_with(String::new),
                                "<{name}>{value}</{name}>"
                            );
                        }
                    }
                    out.push(forest);
                }
                Arc::new(StringArray::from(out))
            }
            Build::Pi => {
                let target = xml_name(&scalar_text(&args.args[0])?);
                if target.eq_ignore_ascii_case("xml") {
                    return Err(refusal(
                        Refusal::new("42601", "invalid XML processing instruction").detail(
                            format!(
                                "XML processing instruction target name cannot be \"{target}\"."
                            ),
                        ),
                    ));
                }
                let mut out = Vec::with_capacity(rows);
                for row in 0..rows {
                    if arrays.len() == 1 {
                        out.push(Some(format!("<?{target}?>")));
                        continue;
                    }
                    let Some(content) = text(1, row)? else {
                        out.push(None);
                        continue;
                    };
                    if content.contains("?>") {
                        return Err(refusal(
                            Refusal::new("2200T", "invalid XML processing instruction")
                                .detail("XML processing instruction cannot contain \"?>\"."),
                        ));
                    }
                    out.push(Some(format!(
                        "<?{target} {}?>",
                        content.trim_start_matches(' ')
                    )));
                }
                Arc::new(StringArray::from(out))
            }
            Build::Root => {
                let standalone = match &args.args[4] {
                    ColumnarValue::Scalar(n) => integer(n),
                    _ => None,
                };
                let Some(standalone) = standalone else {
                    return internal_err!("xmlroot takes its standalone");
                };
                let mut out = Vec::with_capacity(rows);
                for row in 0..rows {
                    let Some(value) = text(0, row)? else {
                        out.push(None);
                        continue;
                    };
                    read(0, &value)?;
                    let declared = declaration(&value).ok();
                    let len = declared.as_ref().map_or(0, |d| d.len);
                    let standalone = match standalone {
                        1 => Some(true),
                        0 => Some(false),
                        -1 => None,
                        _ => declared.as_ref().and_then(|d| d.standalone),
                    };
                    let version = text(3, row)?;
                    let mut root = print_declaration(version.as_deref(), standalone);
                    root.push_str(&value[len..]);
                    out.push(Some(root));
                }
                Arc::new(StringArray::from(out))
            }
            Build::Concat => {
                let mut out = Vec::with_capacity(rows);
                for row in 0..rows {
                    let mut values = Vec::new();
                    for k in (0..arrays.len()).step_by(3) {
                        if let Some(value) = text(k, row)? {
                            read(k, &value)?;
                            values.push(value);
                        }
                    }
                    out.push(concat(values.iter().map(String::as_str)));
                }
                Arc::new(StringArray::from(out))
            }
            Build::Comment => {
                let mut out = Vec::with_capacity(rows);
                for row in 0..rows {
                    let Some(comment) = text(0, row)? else {
                        out.push(None);
                        continue;
                    };
                    if comment.contains("--") || comment.ends_with('-') {
                        return Err(refusal(Refusal::new("2200S", "invalid XML comment")));
                    }
                    out.push(Some(format!("<!--{comment}-->")));
                }
                Arc::new(StringArray::from(out))
            }
            Build::Text => {
                let out = (0..rows)
                    .map(|row| Ok(text(0, row)?.map(|t| encode_special(&t))))
                    .collect::<DfResult<Vec<_>>>()?;
                Arc::new(StringArray::from(out))
            }
            Build::WellFormed | Build::WellFormedDocument | Build::WellFormedContent => {
                let mode = match self.build {
                    Build::WellFormedDocument => Mode::Document,
                    Build::WellFormedContent => Mode::Content,
                    _ => cx.xml(),
                };
                let out = (0..rows)
                    .map(|row| Ok(text(0, row)?.map(|t| check(&t, mode).is_ok())))
                    .collect::<DfResult<BooleanArray>>()?;
                Arc::new(out)
            }
        };
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

/// A number vendor's parser passes, an integer literal of whichever type the planner gives it.
fn integer(value: &ScalarValue) -> Option<i64> {
    match value.cast_to(&DataType::Int64) {
        Ok(ScalarValue::Int64(n)) => n,
        _ => None,
    }
}

/// The text of a constant argument: a name vendor's parser passes.
fn scalar_text(value: &ColumnarValue) -> DfResult<String> {
    match value {
        ColumnarValue::Scalar(ScalarValue::Utf8(Some(text))) => Ok(text.clone()),
        _ => internal_err!("a name is a text constant"),
    }
}

/// xmlagg: DataFusion's array_agg of the values (its ORDER BY, FILTER and partial aggregation
/// Postgres's), concatenated as xmlconcat2 does when it is evaluated, NULLs left out.
#[derive(Debug, PartialEq, Eq, Hash)]
struct XmlAgg {
    inner: Arc<AggregateUDF>,
    signature: Signature,
}

impl AggregateUDFImpl for XmlAgg {
    fn name(&self) -> &str {
        "xmlagg"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field(&self, _: &[FieldRef]) -> DfResult<FieldRef> {
        Ok(Arc::new(PgType::Xml.field(self.name(), true)))
    }

    fn accumulator(&self, args: AccumulatorArgs) -> DfResult<Box<dyn Accumulator>> {
        Ok(Box::new(XmlAccumulator {
            inner: self.inner.accumulator(args)?,
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DfResult<Vec<FieldRef>> {
        self.inner.state_fields(args)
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
                Arc::new(XmlAgg {
                    inner: Arc::new(inner),
                    signature: self.signature.clone(),
                }) as Arc<dyn AggregateUDFImpl>
            }))
    }
}

#[derive(Debug)]
struct XmlAccumulator {
    inner: Box<dyn Accumulator>,
}

impl Accumulator for XmlAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        self.inner.update_batch(values)
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        self.inner.retract_batch(values)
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
        let ScalarValue::List(list) = self.inner.evaluate()? else {
            return internal_err!("array_agg evaluated to no list");
        };
        if list.is_null(0) {
            return Ok(ScalarValue::Utf8(None));
        }
        let values = cast(&list.value(0), &DataType::Utf8)?;
        let values = values.as_string::<i32>();
        // xmlconcat2 concatenates two at a time, and keeps a first value as it is, its
        // declaration as written.
        let concatenated = values.iter().flatten().fold(None::<String>, |done, value| {
            Some(match done {
                None => value.to_owned(),
                // Without a declaration on either side there is nothing to merge.
                Some(mut done) if !done.starts_with("<?xml") && !value.starts_with("<?xml") => {
                    done.push_str(value);
                    done
                }
                Some(done) => concat([done.as_str(), value].into_iter()).unwrap_or_default(),
            })
        });
        Ok(ScalarValue::Utf8(concatenated))
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.inner.size()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_xml_as_postgres_does() {
        assert_eq!(xml_name("_xy"), "_x005F_xy");
        assert_eq!(xml_name(":a"), "_x003A_a");
        assert_eq!(xml_name("1a"), "_x0031_a");
        assert_eq!(xml_name("a:b"), "a:b");
        assert_eq!(xml_name("My Col"), "My_x0020_Col");
        assert_eq!(xml_name("x-y.z"), "x-y.z");
    }

    #[test]
    fn concatenates_declarations_as_xmlconcat_does() {
        let both = ["<?xml version=\"1.1\"?><a/>", "<?xml version=\"1.1\"?><b/>"];
        assert_eq!(
            concat(both.into_iter()).unwrap(),
            "<?xml version=\"1.1\"?><a/><b/>"
        );
        let one = ["<?xml version=\"1.1\"?><a/>", "<b/>"];
        assert_eq!(concat(one.into_iter()).unwrap(), "<a/><b/>");
        let standalone = [
            "<?xml version=\"1.0\" standalone=\"yes\"?><a/>",
            "<?xml version=\"1.0\" standalone=\"no\"?><b/>",
        ];
        assert_eq!(
            concat(standalone.into_iter()).unwrap(),
            "<?xml version=\"1.0\" standalone=\"no\"?><a/><b/>"
        );
        assert_eq!(concat(std::iter::empty()), None);
    }

    #[test]
    fn writes_timestamps_as_xml_schema_does() {
        assert_eq!(
            xsd_timestamp(1_704_164_645_250_000, None).unwrap(),
            "2024-01-02T03:04:05.25"
        );
        assert_eq!(
            xsd_timestamp(1_704_164_645_000_000, Some(None)).unwrap(),
            "2024-01-02T03:04:05+00:00"
        );
        let taipei: Tz = "Asia/Taipei".parse().unwrap();
        assert_eq!(
            xsd_timestamp(1_704_164_645_000_000, Some(Some(&taipei))).unwrap(),
            "2024-01-02T11:04:05+08:00"
        );
        assert!(xsd_timestamp(i64::MAX, None).is_err());
    }
}
