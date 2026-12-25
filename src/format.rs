//! format(formatstr text, VARIADIC "any"), as Postgres 17's text_format: `%[n$][-][width]` and
//! `%[n$][-]*[m$]` of s, I and L, and `%%`. Its arguments come as text, cast as type coercion
//! casts them (strata's casts writing Postgres's text); a bool stays one, whose output function
//! writes `t` where its cast to text writes `true`.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::server::Refusal;

#[derive(Debug, PartialEq, Eq, Hash)]
struct Format {
    signature: Signature,
}

pub fn udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(Format {
        signature: Signature::user_defined(Volatility::Stable),
    })
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

impl ScalarUDFImpl for Format {
    fn name(&self) -> &str {
        "format"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok((types.iter().enumerate())
            .map(|(i, t)| match t {
                DataType::Boolean if i > 0 => DataType::Boolean,
                _ => DataType::Utf8,
            })
            .collect())
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let texts = (args.args.iter())
            .map(|a| {
                let array = a.to_array(rows)?;
                Ok(match array.data_type() {
                    DataType::Boolean => {
                        let bools = array.as_boolean();
                        let texts: ArrayRef = Arc::new(
                            (bools.iter())
                                .map(|b| b.map(|b| if b { "t" } else { "f" }))
                                .collect::<datafusion::arrow::array::StringArray>(),
                        );
                        texts
                    }
                    _ => cast(&array, &DataType::Utf8)?,
                })
            })
            .collect::<DfResult<Vec<ArrayRef>>>()?;
        let texts: Vec<_> = texts.iter().map(|t| t.as_string::<i32>()).collect();
        let mut out = StringBuilder::with_capacity(rows, rows * 16);
        for row in 0..rows {
            let Some(format) = texts
                .first()
                .and_then(|t| t.is_valid(row).then(|| t.value(row)))
            else {
                out.append_null();
                continue;
            };
            let values: Vec<Option<&str>> = (texts[1..].iter())
                .map(|t| t.is_valid(row).then(|| t.value(row)))
                .collect();
            let text = text_format(format, &values).map_err(refusal)?;
            let bytes = out.values_slice().len() + text.len();
            crate::padding::batch("format", bytes, rows).map_err(refusal)?;
            out.append_value(text);
        }
        let output: ArrayRef = Arc::new(out.finish());
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

fn single_percent() -> &'static str {
    "For a single \"%\" use \"%%\"."
}

fn unterminated() -> Refusal {
    Refusal::new("22023", "unterminated format() type specifier").hint(single_percent())
}

fn argument_zero() -> Refusal {
    Refusal::new(
        "22023",
        "format specifies argument 0, but arguments are numbered from 1",
    )
}

/// text_format_parse_digits: a run of digits, None for none; past an int4, 22003.
fn digits(chars: &[char], at: &mut usize) -> Result<Option<i32>, Refusal> {
    let start = *at;
    let mut n: i32 = 0;
    while let Some(d) = chars.get(*at).and_then(|c| c.to_digit(10)) {
        n = (n.checked_mul(10))
            .and_then(|n| n.checked_add(d as i32))
            .ok_or_else(|| Refusal::new("22003", "number is out of range"))?;
        *at += 1;
        if *at == chars.len() {
            return Err(unterminated());
        }
    }
    Ok((*at > start).then_some(n))
}

/// What text_format_parse_format reads after `%`: the argument's position, whether `-`, the
/// width, and the width argument's position (Some(None) for `*` alone, the next argument).
#[derive(Default)]
struct Spec {
    position: Option<i32>,
    minus: bool,
    width: Option<i32>,
    width_position: Option<Option<i32>>,
}

fn spec(chars: &[char], at: &mut usize) -> Result<Spec, Refusal> {
    let mut spec = Spec::default();
    if let Some(n) = digits(chars, at)? {
        if chars[*at] != '$' {
            // Only a width, then the type.
            spec.width = Some(n);
            return Ok(spec);
        }
        if n == 0 {
            return Err(argument_zero());
        }
        spec.position = Some(n);
        *at += 1;
        if *at == chars.len() {
            return Err(unterminated());
        }
    }
    while chars[*at] == '-' {
        spec.minus = true;
        *at += 1;
        if *at == chars.len() {
            return Err(unterminated());
        }
    }
    if chars[*at] == '*' {
        *at += 1;
        if *at == chars.len() {
            return Err(unterminated());
        }
        match digits(chars, at)? {
            Some(n) => {
                if chars[*at] != '$' {
                    return Err(Refusal::new(
                        "22023",
                        "width argument position must be ended by \"$\"",
                    ));
                }
                if n == 0 {
                    return Err(argument_zero());
                }
                spec.width_position = Some(Some(n));
                *at += 1;
                if *at == chars.len() {
                    return Err(unterminated());
                }
            }
            None => spec.width_position = Some(None),
        }
    } else {
        spec.width = digits(chars, at)?;
    }
    Ok(spec)
}

/// text_format of `format` with `values`, the arguments after it as their output functions'
/// text.
fn text_format(format: &str, values: &[Option<&str>]) -> Result<String, Refusal> {
    let chars: Vec<char> = format.chars().collect();
    let mut out = String::with_capacity(format.len());
    // The last argument used, 0 being the format itself.
    let mut last = 0_usize;
    let too_few = || Refusal::new("22023", "too few arguments for format()");
    let mut at = 0;
    while at < chars.len() {
        if chars[at] != '%' {
            out.push(chars[at]);
            at += 1;
            continue;
        }
        at += 1;
        if at == chars.len() {
            return Err(unterminated());
        }
        if chars[at] == '%' {
            out.push('%');
            at += 1;
            continue;
        }
        let spec = spec(&chars, &mut at)?;
        let kind = chars[at];
        if !matches!(kind, 's' | 'I' | 'L') {
            return Err(Refusal::new(
                "22023",
                format!("unrecognized format() type specifier \"{kind}\""),
            )
            .hint(single_percent()));
        }
        at += 1;
        let (mut minus, mut width) = (spec.minus, spec.width.unwrap_or(0));
        if let Some(position) = spec.width_position {
            last = position.map_or(last + 1, |p| p as usize);
            let value = *values.get(last - 1).ok_or_else(too_few)?;
            let given = match value {
                None => 0,
                Some(text) => text.trim().parse::<i32>().map_err(|_| {
                    Refusal::new(
                        "22P02",
                        format!("invalid input syntax for type integer: \"{text}\""),
                    )
                })?,
            };
            if given < 0 {
                minus = true;
                width = given
                    .checked_neg()
                    .ok_or_else(|| Refusal::new("22003", "number is out of range"))?;
            } else {
                width = given;
            }
        }
        last = spec.position.map_or(last + 1, |p| p as usize);
        let value = *values.get(last - 1).ok_or_else(too_few)?;
        let text = match (kind, value) {
            ('s', value) => value.unwrap_or_default().to_owned(),
            ('I', Some(name)) => crate::roles::quote_identifier(name),
            ('I', None) => {
                return Err(Refusal::new(
                    "22004",
                    "null values cannot be formatted as an SQL identifier",
                ));
            }
            (_, Some(text)) => quote_literal(text),
            (_, None) => "NULL".to_owned(),
        };
        let pad = (width as usize).saturating_sub(text.chars().count());
        if out.len() + pad >= crate::padding::VALUE {
            return Err(Refusal::new("54000", "out of memory").detail(format!(
                "Cannot enlarge string buffer containing {} bytes by {pad} more bytes.",
                out.len()
            )));
        }
        if minus {
            out.push_str(&text);
            out.push_str(&" ".repeat(pad));
        } else {
            out.push_str(&" ".repeat(pad));
            out.push_str(&text);
        }
    }
    Ok(out)
}

/// quote_literal, quote_nullable and quote_ident of a text, as Postgres's quote.c. Their
/// anyelement forms are the text form of the argument cast to text (`quote_literal($1::text)`),
/// a cast function resolution adds (resolution.rs). In place of datafusion-pg-catalog's
/// quote_ident, which quotes no upper-case name.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Quote {
    name: &'static str,
    signature: Signature,
}

pub fn quote_udfs() -> Vec<ScalarUDF> {
    ["quote_literal", "quote_nullable", "quote_ident"]
        .into_iter()
        .map(|name| {
            ScalarUDF::new_from_impl(Quote {
                name,
                signature: Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
            })
        })
        .collect()
}

impl ScalarUDFImpl for Quote {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let quote = |text: Option<&str>| match (self.name, text) {
            ("quote_nullable", None) => Some("NULL".to_owned()),
            (_, None) => None,
            ("quote_ident", Some(text)) => Some(crate::roles::quote_identifier(text)),
            (_, Some(text)) => Some(quote_literal(text)),
        };
        Ok(match &args.args[0] {
            ColumnarValue::Scalar(value) => {
                let text = value.cast_to(&DataType::Utf8)?;
                let ScalarValue::Utf8(text) = text else {
                    unreachable!("cast to Utf8");
                };
                ColumnarValue::Scalar(ScalarValue::Utf8(quote(text.as_deref())))
            }
            ColumnarValue::Array(array) => {
                let texts = cast(array, &DataType::Utf8)?;
                let quoted: datafusion::arrow::array::StringArray =
                    texts.as_string::<i32>().iter().map(quote).collect();
                ColumnarValue::Array(Arc::new(quoted))
            }
        })
    }
}

/// quote_literal_cstr: quotes doubled, and with a backslash `E'...'`, backslashes doubled.
fn quote_literal(text: &str) -> String {
    let doubled = text.replace('\'', "''");
    match text.contains('\\') {
        true => format!("E'{}'", doubled.replace('\\', "\\\\")),
        false => format!("'{doubled}'"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn formatted(format: &str, values: &[Option<&str>]) -> String {
        text_format(format, values).unwrap_or_else(|e| format!("{} {e}", e.code))
    }

    // Postgres 17's text_format, as its regression tests and psql show it: positions after a
    // numbered argument continue from it, `*` takes the next argument as the width and a
    // negative one left-justifies, and the refusals come in Postgres's order.
    #[test]
    fn formats_as_postgres() {
        let (a, b, c, d) = (Some("a"), Some("b"), Some("c"), Some("d"));
        assert_eq!(formatted("%2$s %1$s", &[a, b]), "b a");
        assert_eq!(formatted("%1$s %s", &[a, b]), "a b");
        assert_eq!(formatted("%s %1$s", &[a, b]), "a a");
        assert_eq!(formatted("%3$s %s", &[a, b, c, d]), "c d");
        assert_eq!(
            formatted("%-5s|%5s|", &[Some("ab"), Some("ab")]),
            "ab   |   ab|"
        );
        assert_eq!(formatted("%*s|", &[Some("4"), Some("x")]), "   x|");
        assert_eq!(
            formatted("%-*s|%*s|", &[Some("3"), a, Some("-3"), a]),
            "a  |a  |"
        );
        assert_eq!(formatted("%5L|%-6I|", &[a, b]), "  'a'|b     |");
        assert_eq!(
            formatted("%L %L %s|", &[Some("it's"), None, None]),
            "'it''s' NULL |"
        );
        assert_eq!(formatted("%L", &[Some("a\\b'c")]), "E'a\\\\b''c'");
        assert_eq!(formatted("%%", &[]), "%");
        assert_eq!(
            formatted("%*2$s|", &[a, Some("4")]),
            "22023 too few arguments for format()"
        );
        assert_eq!(formatted("%s", &[]), "22023 too few arguments for format()");
        assert_eq!(
            formatted("%x", &[]),
            "22023 unrecognized format() type specifier \"x\""
        );
        assert_eq!(
            formatted("abc%", &[]),
            "22023 unterminated format() type specifier"
        );
        assert_eq!(
            formatted("%0$s", &[a]),
            "22023 format specifies argument 0, but arguments are numbered from 1"
        );
        assert_eq!(
            formatted("%*1s", &[Some("1"), a]),
            "22023 width argument position must be ended by \"$\""
        );
        assert_eq!(
            formatted("%I", &[None]),
            "22004 null values cannot be formatted as an SQL identifier"
        );
        assert_eq!(
            formatted("%99999999999s", &[a]),
            "22003 number is out of range"
        );
        assert_eq!(
            formatted("%*s", &[Some("x"), a]),
            "22P02 invalid input syntax for type integer: \"x\""
        );
    }
}
