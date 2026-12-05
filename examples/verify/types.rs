//! T3: every column type through every read and write path.
//!
//! Each type gets a rowstore table, whose rows stay hot so the leaves evaluate pushed-down
//! filters, and a columnstore table whose rows are all flushed (STRATA_FLUSH_ROWS=1), so DataFusion
//! evaluates filters on segment rows after segment pruning. Expected answers follow DataFusion's
//! semantics, which strata's SELECT promises (design.md, SQL 介面): floats in IEEE total order (NaN
//! above Infinity and equal to itself; -0 is stored and compared as 0), text in byte order.
//! Mismatches are collected rather than returned, so one run reports the whole matrix.

use std::cmp::Ordering;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use rust_decimal::Decimal;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, Row, SimpleQueryMessage};

use crate::common::*;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Ty {
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Text,
    Bool,
    Date,
    Timestamp,
    TimestampTz,
    /// numeric(28,10): the largest precision, and a scale both sides of the point use fully.
    Numeric,
}

const TYPES: [Ty; 11] = [
    Ty::Int2,
    Ty::Int4,
    Ty::Int8,
    Ty::Float4,
    Ty::Float8,
    Ty::Text,
    Ty::Bool,
    Ty::Date,
    Ty::Timestamp,
    Ty::TimestampTz,
    Ty::Numeric,
];

/// A value under DataFusion's ordering.
#[derive(Clone, Debug)]
enum Val {
    Int(i64),
    Float(f64),
    Text(String),
    Bool(bool),
    /// Days for dates, microseconds since the epoch for timestamps.
    Time(i64),
    Decimal(Decimal),
}

impl Val {
    fn cmp(&self, other: &Val) -> Ordering {
        match (self, other) {
            (Val::Int(a), Val::Int(b)) => a.cmp(b),
            (Val::Float(a), Val::Float(b)) => a.total_cmp(b),
            (Val::Text(a), Val::Text(b)) => a.as_bytes().cmp(b.as_bytes()),
            (Val::Bool(a), Val::Bool(b)) => a.cmp(b),
            (Val::Time(a), Val::Time(b)) => a.cmp(b),
            (Val::Decimal(a), Val::Decimal(b)) => a.cmp(b),
            (a, b) => panic!("comparing {a:?} with {b:?}"),
        }
    }

    /// Equality of results: any NaN equals any NaN (a sum's NaN sign is not portable).
    fn same(&self, other: &Val) -> bool {
        match (self, other) {
            (Val::Float(a), Val::Float(b)) if a.is_nan() && b.is_nan() => true,
            _ => self.cmp(other) == Ordering::Equal,
        }
    }
}

/// A value as the binary protocol carries it. Floats compare by their bits: NaN equals NaN, and a
/// -0 sent for a stored 0 is a difference.
#[derive(Debug)]
enum Wire {
    Int2(Option<i16>),
    Int4(Option<i32>),
    Int8(Option<i64>),
    Float4(Option<f32>),
    Float8(Option<f64>),
    Text(Option<String>),
    Bool(Option<bool>),
    Date(Option<NaiveDate>),
    Timestamp(Option<NaiveDateTime>),
    TimestampTz(Option<DateTime<Utc>>),
    Numeric(Option<Decimal>),
}

impl PartialEq for Wire {
    fn eq(&self, other: &Wire) -> bool {
        match (self, other) {
            (Wire::Float4(a), Wire::Float4(b)) => a.map(f32::to_bits) == b.map(f32::to_bits),
            (Wire::Float8(a), Wire::Float8(b)) => a.map(f64::to_bits) == b.map(f64::to_bits),
            (Wire::Int2(a), Wire::Int2(b)) => a == b,
            (Wire::Int4(a), Wire::Int4(b)) => a == b,
            (Wire::Int8(a), Wire::Int8(b)) => a == b,
            (Wire::Text(a), Wire::Text(b)) => a == b,
            (Wire::Bool(a), Wire::Bool(b)) => a == b,
            (Wire::Date(a), Wire::Date(b)) => a == b,
            (Wire::Timestamp(a), Wire::Timestamp(b)) => a == b,
            (Wire::TimestampTz(a), Wire::TimestampTz(b)) => a == b,
            // The scale too: Postgres sends the column's, and 1.5 is not 1.5000000000. Except for
            // zero, which rust_decimal (arrow-pg) sends with scale 0 (design.md D32).
            (Wire::Numeric(a), Wire::Numeric(b)) => {
                let digits = |d: &Option<Decimal>| {
                    d.map(|d| (d.mantissa(), d.scale() * u32::from(!d.is_zero())))
                };
                digits(a) == digits(b)
            }
            _ => false,
        }
    }
}

impl Wire {
    fn read(ty: Ty, row: &Row, i: usize) -> Result<Wire> {
        Ok(match ty {
            Ty::Int2 => Wire::Int2(row.try_get(i)?),
            Ty::Int4 => Wire::Int4(row.try_get(i)?),
            Ty::Int8 => Wire::Int8(row.try_get(i)?),
            Ty::Float4 => Wire::Float4(row.try_get(i)?),
            Ty::Float8 => Wire::Float8(row.try_get(i)?),
            Ty::Text => Wire::Text(row.try_get(i)?),
            Ty::Bool => Wire::Bool(row.try_get(i)?),
            Ty::Date => Wire::Date(row.try_get(i)?),
            Ty::Timestamp => Wire::Timestamp(row.try_get(i)?),
            Ty::TimestampTz => Wire::TimestampTz(row.try_get(i)?),
            Ty::Numeric => Wire::Numeric(row.try_get(i)?),
        })
    }

    fn param(&self) -> &(dyn ToSql + Sync) {
        match self {
            Wire::Int2(v) => v,
            Wire::Int4(v) => v,
            Wire::Int8(v) => v,
            Wire::Float4(v) => v,
            Wire::Float8(v) => v,
            Wire::Text(v) => v,
            Wire::Bool(v) => v,
            Wire::Date(v) => v,
            Wire::Timestamp(v) => v,
            Wire::TimestampTz(v) => v,
            Wire::Numeric(v) => v,
        }
    }

    fn short(&self) -> String {
        let s = format!("{self:?}");
        if s.chars().count() > 60 {
            format!(
                "{}… ({} chars)",
                s.chars().take(40).collect::<String>(),
                s.len()
            )
        } else {
            s
        }
    }
}

/// One inserted value: the SQL literal strata receives and what Postgres prints for it.
struct Value {
    sql: String,
    text: Option<String>,
}

fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Values written as quoted literals that print back unchanged, plus a NULL.
fn printed(texts: &[&str]) -> Vec<Value> {
    texts
        .iter()
        .map(|t| Value {
            sql: quote(t),
            text: Some((*t).to_owned()),
        })
        .chain([Value {
            sql: "NULL".to_owned(),
            text: None,
        }])
        .collect()
}

/// Float values: strata stores -0 as 0, so it prints back as 0.
fn floats(texts: &[&str]) -> Vec<Value> {
    let mut values = printed(texts);
    for value in &mut values {
        if value.text.as_deref() == Some("-0") {
            value.text = Some("0".to_owned());
        }
    }
    values
}

enum Pred {
    Cmp(&'static str, &'static str),
    /// A comparison with a REAL literal (float4 only): it reaches the leaves as a Float32 value.
    Real(&'static str, &'static str),
    In(&'static [&'static str]),
    Between(&'static str, &'static str),
    Like(&'static str),
    ILike(&'static str),
    IsNull,
    IsNotNull,
}

impl Ty {
    fn name(self) -> &'static str {
        match self {
            Ty::Int2 => "int2",
            Ty::Int4 => "int4",
            Ty::Int8 => "int8",
            Ty::Float4 => "float4",
            Ty::Float8 => "float8",
            Ty::Text => "text",
            Ty::Bool => "bool",
            Ty::Date => "date",
            Ty::Timestamp => "timestamp",
            Ty::TimestampTz => "timestamptz",
            Ty::Numeric => "numeric",
        }
    }

    fn sql(self) -> &'static str {
        match self {
            Ty::Int2 => "smallint",
            Ty::Int4 => "int",
            Ty::Int8 => "bigint",
            Ty::Float4 => "real",
            Ty::Float8 => "double precision",
            Ty::Text => "text",
            Ty::Bool => "boolean",
            Ty::Date => "date",
            Ty::Timestamp => "timestamp",
            Ty::TimestampTz => "timestamptz",
            Ty::Numeric => "numeric(28,10)",
        }
    }

    fn summable(self) -> bool {
        matches!(
            self,
            Ty::Int2 | Ty::Int4 | Ty::Int8 | Ty::Float4 | Ty::Float8 | Ty::Numeric
        )
    }

    fn can_shard(self) -> bool {
        matches!(
            self,
            Ty::Int2 | Ty::Int4 | Ty::Int8 | Ty::Text | Ty::Date | Ty::Timestamp | Ty::TimestampTz
        )
    }

    /// Boundaries and the values where Postgres and DataFusion are likely to disagree.
    fn values(self) -> Vec<Value> {
        match self {
            Ty::Int2 => printed(&["-32768", "-1", "0", "1", "32767"]),
            Ty::Int4 => printed(&["-2147483648", "-1", "0", "1", "2147483647"]),
            Ty::Int8 => printed(&[
                "-9223372036854775808",
                "-1",
                "0",
                "1",
                "9223372036854775807",
            ]),
            Ty::Float4 => floats(&[
                "-Infinity",
                "-3.4028235e+38",
                "-1.5",
                "-0",
                "0",
                "1e-45",
                "0.1",
                "0.5",
                "100",
                "3.4028235e+38",
                "Infinity",
                "NaN",
            ]),
            Ty::Float8 => floats(&[
                "-Infinity",
                "-1.7976931348623157e+308",
                "-1.5",
                "-0",
                "0",
                "5e-324",
                "0.1",
                "0.5",
                "100",
                "1.7976931348623157e+308",
                "Infinity",
                "NaN",
            ]),
            Ty::Text => {
                let mut values = printed(&[
                    "",
                    " ",
                    "A",
                    "B",
                    "Banana",
                    "a",
                    "apple",
                    "b",
                    "z",
                    "É",
                    "é",
                    "中文",
                    "😀",
                    "it's",
                    "back\\slash",
                    "two\nlines",
                    "tab\there",
                ]);
                let long = "x".repeat(100_000);
                values.push(Value {
                    sql: quote(&long),
                    text: Some(long),
                });
                values
            }
            Ty::Bool => printed(&["f", "t"]),
            Ty::Date => printed(&[
                "0001-01-01",
                "1969-12-31",
                "1970-01-01",
                "2000-02-29",
                "2262-04-12",
                "9999-12-31",
            ]),
            Ty::Timestamp => printed(&[
                "0001-01-01 00:00:00",
                "1677-09-21 00:12:43.145224",
                "1969-12-31 23:59:59.999999",
                "1970-01-01 00:00:00",
                "2000-02-29 12:34:56.5",
                "2262-04-11 23:47:16.854776",
                "9999-12-31 23:59:59.999999",
            ]),
            Ty::TimestampTz => {
                let mut values = printed(&[
                    "0001-01-01 00:00:00+00",
                    "1969-12-31 23:59:59.999999+00",
                    "1970-01-01 00:00:00+00",
                    "2000-02-29 12:34:56.5+00",
                    "9999-12-31 23:59:59.999999+00",
                ]);
                // An offset other than UTC must be converted, not dropped.
                values.push(Value {
                    sql: quote("2024-03-10 02:30:00-08"),
                    text: Some("2024-03-10 10:30:00+00".to_owned()),
                });
                values
            }
            Ty::Numeric => {
                let mut values = printed(&[
                    "-999999999999999999.9999999999",
                    "-1.5000000000",
                    "0.0000000000",
                    "0.0000000001",
                    "0.1000000000",
                    "1.0000000000",
                    "123456789012345678.1234567890",
                    "999999999999999999.9999999999",
                ]);
                // Unquoted, as clients write them: a double's digits, and more than it holds,
                // rounded half away from zero at the column's scale.
                for (sql, text) in [
                    ("2.00000000005", "2.0000000001"),
                    ("-2.00000000005", "-2.0000000001"),
                    // A double's product with 10^10 is 120000000000.49998.
                    ("12.00000000005", "12.0000000001"),
                    ("98765432109876543.21", "98765432109876543.2100000000"),
                ] {
                    values.push(Value {
                        sql: sql.to_owned(),
                        text: Some(text.to_owned()),
                    });
                }
                values
            }
        }
    }

    fn predicates(self) -> Vec<Pred> {
        use Pred::*;
        match self {
            Ty::Int2 => vec![
                Cmp("=", "0"),
                Cmp("<>", "0"),
                Cmp("<", "0"),
                Cmp(">=", "1"),
                Cmp(">", "32766"),
                Cmp("<=", "-32768"),
                In(&["-1", "32767", "5"]),
                Between("-1", "1"),
                IsNull,
                IsNotNull,
            ],
            Ty::Int4 => vec![
                Cmp("=", "2147483647"),
                Cmp("<>", "-1"),
                Cmp("<", "-2147483647"),
                Cmp(">=", "0"),
                In(&["-2147483648", "1"]),
                Between("-1", "2147483647"),
                IsNull,
                IsNotNull,
            ],
            Ty::Int8 => vec![
                Cmp("=", "9223372036854775807"),
                Cmp("=", "-9223372036854775808"),
                Cmp("<", "0"),
                Cmp(">", "-9223372036854775808"),
                In(&["-1", "1", "2"]),
                Between("-9223372036854775808", "0"),
                IsNull,
                IsNotNull,
            ],
            Ty::Float4 | Ty::Float8 => {
                let mut preds = vec![
                    Cmp("=", "0"),
                    Cmp("=", "-0"),
                    Cmp("<>", "0"),
                    Cmp("<", "0"),
                    Cmp("<=", "-0"),
                    Cmp(">", "1e30"),
                    Cmp("<", "-1e30"),
                    Cmp(">=", "Infinity"),
                    Cmp(">", "Infinity"),
                    Cmp("=", "NaN"),
                    Cmp("<", "NaN"),
                    Cmp("=", "0.1"),
                    Cmp("=", "0.5"),
                    In(&["0.5", "NaN", "-Infinity"]),
                    Between("-1.5", "0.5"),
                    IsNull,
                    IsNotNull,
                ];
                if self == Ty::Float4 {
                    preds.extend([
                        Real("=", "0.1"),
                        Real("<", "0.1"),
                        Real("=", "1e-45"),
                        Real("=", "3.4028235e+38"),
                        Real("=", "-0"),
                        Real(">=", "Infinity"),
                        Real("=", "NaN"),
                    ]);
                }
                preds
            }
            Ty::Text => vec![
                Cmp("=", ""),
                Cmp("=", "É"),
                Cmp("<>", "a"),
                Cmp("<", "B"),
                Cmp(">", "a"),
                Cmp(">=", "É"),
                Cmp("<=", "Banana"),
                Cmp(">", "x"),
                In(&["apple", "😀", "nope"]),
                Between("A", "a"),
                Like("a%"),
                Like("%é%"),
                Like("_"),
                ILike("é%"),
                ILike("A%"),
                IsNull,
                IsNotNull,
            ],
            Ty::Bool => vec![
                Cmp("=", "t"),
                Cmp("=", "f"),
                Cmp("<>", "t"),
                Cmp("<", "t"),
                IsNull,
                IsNotNull,
            ],
            Ty::Date => vec![
                Cmp("=", "1970-01-01"),
                Cmp("<", "1970-01-01"),
                Cmp(">=", "2000-02-29"),
                Cmp(">", "2262-04-11"),
                Cmp("<", "0001-01-02"),
                In(&["0001-01-01", "9999-12-31"]),
                Between("1969-12-31", "2000-02-29"),
                IsNull,
                IsNotNull,
            ],
            // DataFusion parses TIMESTAMP literals as nanoseconds, so they stay within 1677–2262.
            Ty::Timestamp => vec![
                Cmp("=", "1970-01-01 00:00:00"),
                Cmp("<", "1970-01-01 00:00:00"),
                Cmp(">", "2262-04-11 23:47:16"),
                Cmp(">=", "2000-02-29 12:34:56.5"),
                In(&["1970-01-01 00:00:00", "2000-02-29 12:34:56.5"]),
                Between("1677-09-22 00:00:00", "2000-01-01 00:00:00"),
                IsNull,
                IsNotNull,
            ],
            Ty::TimestampTz => vec![
                Cmp("=", "1970-01-01 00:00:00+00:00"),
                Cmp("<", "1970-01-01 00:00:00+00:00"),
                Cmp(">=", "2024-03-10 10:30:00+00:00"),
                Cmp(">", "2262-04-11 23:47:16+00:00"),
                Between("1969-12-31 00:00:00+00:00", "2000-02-29 12:34:56.5+00:00"),
                IsNull,
                IsNotNull,
            ],
            // Literals as numbers: doubles, and past a double's digits.
            Ty::Numeric => vec![
                Cmp("=", "0.1"),
                Cmp("=", "0"),
                Cmp("<>", "-1.5"),
                Cmp("<", "0"),
                Cmp(">=", "0.0000000001"),
                Cmp("=", "1.00000000001"),
                Cmp(">", "123456789012345678.123456789"),
                Cmp("<=", "-999999999999999999.9999999999"),
                In(&["0.1", "1", "-1.5"]),
                Between("-1.5", "0.1"),
                IsNull,
                IsNotNull,
            ],
        }
    }

    /// Parses a stored value as Postgres or strata prints it. float4 values widen to f64, as both
    /// engines do when comparing them with float8 literals.
    fn parse(self, text: &str) -> Result<Val> {
        Ok(match self {
            Ty::Int2 | Ty::Int4 | Ty::Int8 => Val::Int(parse(text)?),
            Ty::Float4 => Val::Float(f64::from(parse::<f32>(text)?)),
            Ty::Float8 => Val::Float(parse(text)?),
            Ty::Text => Val::Text(text.to_owned()),
            Ty::Bool => Val::Bool(match text {
                "t" | "true" => true,
                "f" | "false" => false,
                _ => bail!("not a bool: {text}"),
            }),
            Ty::Date => {
                let date = NaiveDate::parse_from_str(text, "%Y-%m-%d")?;
                Val::Time((date - NaiveDate::default()).num_days())
            }
            Ty::Timestamp => Val::Time(
                NaiveDateTime::parse_from_str(&text.replacen('T', " ", 1), "%Y-%m-%d %H:%M:%S%.f")
                    .with_context(|| format!("timestamp `{text}`"))?
                    .and_utc()
                    .timestamp_micros(),
            ),
            Ty::TimestampTz => {
                let text = text.replacen('T', " ", 1).replace('Z', "+00");
                Val::Time(
                    DateTime::parse_from_str(&text, "%Y-%m-%d %H:%M:%S%.f%#z")
                        .with_context(|| format!("timestamptz `{text}`"))?
                        .timestamp_micros(),
                )
            }
            Ty::Numeric => Val::Decimal(
                Decimal::from_str_exact(text).with_context(|| format!("numeric `{text}`"))?,
            ),
        })
    }

    /// Literals in predicates are float8 even against float4 columns; -0 means 0, as stored.
    fn parse_literal(self, text: &str) -> Result<Val> {
        match self {
            Ty::Float4 | Ty::Float8 => Ok(Val::Float(no_negative_zero(parse(text)?))),
            _ => self.parse(text),
        }
    }

    fn literal(self, text: &str) -> String {
        match self {
            Ty::Int2 | Ty::Int4 => text.to_owned(),
            // i64::MIN has no literal form: 9223372036854775808 does not fit before the minus.
            Ty::Int8 => format!("CAST('{text}' AS BIGINT)"),
            Ty::Float4 | Ty::Float8 => match text.parse::<f64>() {
                Ok(f) if f.is_finite() && !(f == 0.0 && f.is_sign_negative()) => text.to_owned(),
                _ => format!("CAST('{text}' AS DOUBLE)"),
            },
            Ty::Text => quote(text),
            Ty::Bool => if text == "t" { "true" } else { "false" }.to_owned(),
            Ty::Date => format!("DATE '{text}'"),
            Ty::Timestamp => format!("TIMESTAMP '{text}'"),
            Ty::TimestampTz => format!("CAST('{text}' AS TIMESTAMP WITH TIME ZONE)"),
            Ty::Numeric => text.to_owned(),
        }
    }
}

impl Pred {
    fn sql(&self, ty: Ty) -> String {
        match self {
            Pred::Cmp(op, lit) => format!("v {op} {}", ty.literal(lit)),
            Pred::Real(op, lit) => format!("v {op} CAST('{lit}' AS REAL)"),
            Pred::In(list) => {
                let list: Vec<String> = list.iter().map(|l| ty.literal(l)).collect();
                format!("v IN ({})", list.join(", "))
            }
            Pred::Between(lo, hi) => format!("v BETWEEN {} AND {}", ty.literal(lo), ty.literal(hi)),
            Pred::Like(p) => format!("v LIKE {}", quote(p)),
            Pred::ILike(p) => format!("v ILIKE {}", quote(p)),
            Pred::IsNull => "v IS NULL".to_owned(),
            Pred::IsNotNull => "v IS NOT NULL".to_owned(),
        }
    }

    /// SQL's three-valued logic: a NULL value matches only IS NULL.
    fn eval(&self, ty: Ty, v: Option<&Val>) -> Result<bool> {
        let Some(v) = v else {
            return Ok(matches!(self, Pred::IsNull));
        };
        let ord = |lit: &str| -> Result<Ordering> { Ok(v.cmp(&ty.parse_literal(lit)?)) };
        let cmp = |op: &str, o: Ordering| -> Result<bool> {
            Ok(match op {
                "=" => o.is_eq(),
                "<>" => o.is_ne(),
                "<" => o.is_lt(),
                "<=" => o.is_le(),
                ">" => o.is_gt(),
                ">=" => o.is_ge(),
                _ => bail!("operator {op}"),
            })
        };
        Ok(match self {
            Pred::Cmp(op, lit) => cmp(op, ord(lit)?)?,
            Pred::Real(op, lit) => {
                let real = no_negative_zero(f64::from(parse::<f32>(lit)?));
                cmp(op, v.cmp(&Val::Float(real)))?
            }
            Pred::In(list) => {
                let mut any = false;
                for lit in *list {
                    any |= ord(lit)?.is_eq();
                }
                any
            }
            Pred::Between(lo, hi) => ord(lo)?.is_ge() && ord(hi)?.is_le(),
            Pred::Like(p) | Pred::ILike(p) => {
                let Val::Text(s) = v else {
                    bail!("LIKE on {ty:?}")
                };
                let fold = |s: &str| {
                    if matches!(self, Pred::ILike(_)) {
                        s.to_lowercase()
                    } else {
                        s.to_owned()
                    }
                };
                let s: Vec<char> = fold(s).chars().collect();
                let p: Vec<char> = fold(p).chars().collect();
                like(&s, &p)
            }
            Pred::IsNull => false,
            Pred::IsNotNull => true,
        })
    }
}

fn no_negative_zero(f: f64) -> f64 {
    if f == 0.0 { 0.0 } else { f }
}

fn like(s: &[char], p: &[char]) -> bool {
    match p.split_first() {
        None => s.is_empty(),
        Some(('%', rest)) => (0..=s.len()).any(|i| like(&s[i..], rest)),
        Some(('_', rest)) => !s.is_empty() && like(&s[1..], rest),
        Some((c, rest)) => s.first() == Some(c) && like(&s[1..], rest),
    }
}

#[derive(Default)]
struct Report {
    checks: usize,
    failures: Vec<String>,
}

impl Report {
    fn check(&mut self, ty: Ty, ok: bool, what: impl FnOnce() -> String) {
        self.check_as(ty.name(), ok, what);
    }

    fn check_as(&mut self, label: &str, ok: bool, what: impl FnOnce() -> String) {
        self.checks += 1;
        if !ok {
            self.failures.push(format!("[{label}] {}", what()));
        }
    }

    fn fail(&mut self, ty: Ty, what: String) {
        self.check(ty, false, || what);
    }
}

struct Ctx<'a> {
    agg: Client,
    leaves: Vec<Client>,
    log: &'a str,
}

pub async fn checks(log: &str) -> Result<()> {
    let ctx = Ctx {
        agg: connect(&aggregator()?).await?,
        leaves: connect_leaves().await?,
        log,
    };
    // Postgres prints timestamptz in the session's zone; UTC is what strata sends.
    for leaf in &ctx.leaves {
        exec(leaf, "SET TimeZone = 'UTC'").await?;
    }
    let mut report = Report::default();
    let mut skipped = 0;
    for ty in TYPES {
        let before = report.failures.len();
        let checks = report.checks;
        skipped += check_type(&ctx, ty, &mut report).await?;
        if report.failures.len() == before {
            pass(&format!("{}: {} checks", ty.name(), report.checks - checks));
        }
    }
    check_shard_keys(&ctx, &mut report).await?;
    check_composite_shard_key(&ctx, &mut report).await?;
    report.check(Ty::Int8, skipped > 0, || {
        "no segment was skipped: filters never exercised segment pruning".to_owned()
    });

    println!(
        "{} checks, {} mismatches",
        report.checks,
        report.failures.len()
    );
    for failure in &report.failures {
        println!("MISMATCH {failure}");
    }
    ensure!(
        report.failures.is_empty(),
        "{} of {} type checks failed",
        report.failures.len(),
        report.checks
    );
    Ok(())
}

/// Returns how many segments the columnstore filters skipped.
async fn check_type(ctx: &Ctx<'_>, ty: Ty, report: &mut Report) -> Result<usize> {
    let values = ty.values();
    let row = format!("ty_{}", ty.name());
    let col = format!("tyc_{}", ty.name());
    for (table, storage) in [(&row, "rowstore"), (&col, "columnstore")] {
        exec(
            &ctx.agg,
            &format!(
                "CREATE TABLE {table} (id bigint NOT NULL, v {}) \
                 WITH (shard_key = 'id', storage = '{storage}')",
                ty.sql()
            ),
        )
        .await?;
    }
    let tuples: Vec<String> = values
        .iter()
        .enumerate()
        .map(|(i, v)| format!("({}, {})", i + 1, v.sql))
        .collect();
    for table in [&row, &col] {
        let sql = format!("INSERT INTO {table} VALUES {}", tuples.join(", "));
        if let Err(e) = exec(&ctx.agg, &sql).await {
            report.fail(ty, format!("INSERT into {table}: {}", cause(&e)));
            return Ok(0);
        }
    }
    wait_flushed(&ctx.leaves, &col).await?;
    let expected: Vec<Option<Val>> = values
        .iter()
        .map(|v| v.text.as_deref().map(|t| ty.parse(t)).transpose())
        .collect::<Result<_>>()?;

    // Stored values, and the text strata sends for hot and for segment rows, must all be what
    // Postgres itself prints.
    let leaf = leaf_values(&ctx.leaves, &row).await?;
    let hot = by_id(&ctx.agg, &format!("SELECT id, v FROM {row}")).await?;
    let segment = by_id(&ctx.agg, &format!("SELECT id, v FROM {col}")).await?;
    for (i, value) in values.iter().enumerate() {
        let id = i + 1;
        let (stored, sent, flushed) = (&leaf[i], &hot[i], &segment[i]);
        report.check(ty, stored == &value.text, || {
            format!(
                "id {id} stored as {}, inserted {}",
                short(stored),
                short(&value.text)
            )
        });
        report.check(ty, sent == stored, || {
            format!(
                "id {id}: strata sends {}, Postgres prints {}",
                short(sent),
                short(stored)
            )
        });
        report.check(ty, flushed == sent, || {
            format!(
                "id {id}: segment row sends {}, hot row sends {}",
                short(flushed),
                short(sent)
            )
        });
    }

    check_extended(ctx, ty, &row, &col, &leaf, report).await?;

    let mut skipped = 0;
    for pred in ty.predicates() {
        let sql = pred.sql(ty);
        let mut want = Vec::new();
        for (i, v) in expected.iter().enumerate() {
            if pred.eval(ty, v.as_ref())? {
                want.push(i as i64 + 1);
            }
        }
        for table in [&row, &col] {
            let select = format!("SELECT id FROM {table} WHERE {sql} ORDER BY id");
            match ids(&ctx.agg, &select).await {
                Ok(got) => report.check(ty, got == want, || {
                    format!("{table} WHERE {sql}: ids {got:?}, want {want:?}")
                }),
                Err(e) => report.fail(ty, format!("{table} WHERE {sql}: {}", cause(&e))),
            }
            if table == &col {
                skipped += log_number(&last_log_line(ctx.log, "scan", &col)?, "skipped")?;
            }
            let count = format!("SELECT count(*) FROM {table} WHERE {sql}");
            match scalar(&ctx.agg, &count).await {
                Ok(n) => report.check(ty, n == want.len().to_string(), || {
                    format!("{table}: count(*) WHERE {sql} is {n}, want {}", want.len())
                }),
                Err(e) => report.fail(ty, format!("{table}: count(*) WHERE {sql}: {}", cause(&e))),
            }
            // UPDATE and DELETE translate the whole condition for the leaves (design.md D5).
            exec(&ctx.agg, "BEGIN").await?;
            let delete = format!("DELETE FROM {table} WHERE {sql}");
            match affected(&ctx.agg, &delete).await {
                Ok(n) => report.check(ty, n == want.len() as u64, || {
                    format!(
                        "{table}: DELETE WHERE {sql} deletes {n}, want {}",
                        want.len()
                    )
                }),
                Err(e) => report.fail(ty, format!("{table}: DELETE WHERE {sql}: {}", cause(&e))),
            }
            exec(&ctx.agg, "ROLLBACK").await?;
        }
    }

    check_aggregates(ctx, ty, &[&row, &col], &expected, report).await?;
    check_order(ctx, ty, &[&row, &col], &expected, report).await?;

    // UPDATE writes a value through the other path: a segment row moves back to the heap.
    let target = values
        .iter()
        .rev()
        .find(|v| v.text.is_some())
        .context("no non-null value")?;
    for table in [&row, &col] {
        let sql = format!("UPDATE {table} SET v = {} WHERE id = 1", target.sql);
        match affected(&ctx.agg, &sql).await {
            Ok(n) => report.check(ty, n == 1, || format!("{table}: UPDATE updated {n} rows")),
            Err(e) => report.fail(ty, format!("{table}: UPDATE: {}", cause(&e))),
        }
    }
    wait_flushed(&ctx.leaves, &col).await?;
    for table in [&row, &col] {
        let got = by_id(&ctx.agg, &format!("SELECT id, v FROM {table} WHERE id = 1")).await?;
        let want = target.text.clone();
        report.check(ty, got.first() == Some(&want), || {
            format!(
                "{table}: id 1 reads {} after UPDATE, want {}",
                got.first().map(short).unwrap_or_default(),
                short(&want)
            )
        });
    }
    Ok(skipped)
}

/// The extended protocol, in binary as tokio-postgres speaks it: strata sends every stored value as
/// Postgres sends it, a bound value is stored as Postgres stores it, and `v = $1` finds the rows
/// the same value as a literal finds. `printed` is what the leaves print for `row`, by id.
async fn check_extended(
    ctx: &Ctx<'_>,
    ty: Ty,
    row: &str,
    col: &str,
    printed: &[Option<String>],
    report: &mut Report,
) -> Result<()> {
    let sent = leaf_wire(&ctx.leaves, row, ty).await?;
    for table in [row, col] {
        let rows = ctx
            .agg
            .query(&format!("SELECT id, v FROM {table} ORDER BY id"), &[])
            .await?;
        let got = rows
            .iter()
            .map(|r| Wire::read(ty, r, 1))
            .collect::<Result<Vec<_>>>()?;
        report.check(ty, got.len() == sent.len(), || {
            format!("{table}: {} rows in binary, want {}", got.len(), sent.len())
        });
        for (i, (got, want)) in got.iter().zip(&sent).enumerate() {
            report.check(ty, got == want, || {
                format!(
                    "{table} id {}: strata sends {} in binary, Postgres {}",
                    i + 1,
                    got.short(),
                    want.short()
                )
            });
        }
    }

    let bound = format!("tye_{}", ty.name());
    exec(
        &ctx.agg,
        &format!(
            "CREATE TABLE {bound} (id bigint NOT NULL, v {}) WITH (shard_key = 'id')",
            ty.sql()
        ),
    )
    .await?;
    let insert = ctx
        .agg
        .prepare(&format!("INSERT INTO {bound} VALUES ($1, $2)"))
        .await?;
    for (i, value) in sent.iter().enumerate() {
        let id = i as i64 + 1;
        if let Err(e) = ctx.agg.execute(&insert, &[&id, value.param()]).await {
            report.fail(ty, format!("INSERT {} with parameters: {e}", value.short()));
        }
    }
    let stored = leaf_values(&ctx.leaves, &bound).await?;
    for (i, (stored, want)) in stored.iter().zip(printed).enumerate() {
        report.check(ty, stored == want, || {
            format!(
                "id {}: a bound value is stored as {}, a literal as {}",
                i + 1,
                short(stored),
                short(want)
            )
        });
    }

    for (value, text) in sent.iter().zip(printed) {
        let Some(text) = text else { continue };
        for table in [row, col] {
            let literal = format!(
                "SELECT id FROM {table} WHERE v = CAST({} AS {}) ORDER BY id",
                quote(text),
                ty.sql()
            );
            let want = ids(&ctx.agg, &literal).await?;
            let sql = format!("SELECT id FROM {table} WHERE v = $1 ORDER BY id");
            match ctx.agg.query(&sql, &[value.param()]).await {
                Ok(rows) => {
                    let got: Vec<i64> = rows.iter().map(|r| r.get(0)).collect();
                    report.check(ty, got == want, || {
                        format!(
                            "{table} WHERE v = $1 ({}): ids {got:?}, the literal finds {want:?}",
                            value.short()
                        )
                    });
                }
                Err(e) => report.fail(ty, format!("{table} WHERE v = $1 ({}): {e}", value.short())),
            }
        }
    }
    Ok(())
}

/// What each leaf sends for `table` in binary, indexed by id - 1.
async fn leaf_wire(leaves: &[Client], table: &str, ty: Ty) -> Result<Vec<Wire>> {
    let mut rows = Vec::new();
    for p in 0..PARTITIONS {
        let sql = format!("SELECT id, v FROM p{p}.{table}");
        for row in leaf_of(leaves, p).query(&sql, &[]).await? {
            rows.push((row.try_get::<_, i64>(0)?, Wire::read(ty, &row, 1)?));
        }
    }
    rows.sort_by_key(|(id, _)| *id);
    Ok(rows.into_iter().map(|(_, value)| value).collect())
}

/// count / min / max (and sum) pushed down, against the same aggregate kept in DataFusion by a
/// `count(DISTINCT id)` that cannot be pushed down, and against the expected values.
async fn check_aggregates(
    ctx: &Ctx<'_>,
    ty: Ty,
    tables: &[&String],
    expected: &[Option<Val>],
    report: &mut Report,
) -> Result<()> {
    let present: Vec<&Val> = expected.iter().flatten().collect();
    let min = present.iter().copied().min_by(|a, b| a.cmp(b)).cloned();
    let max = present.iter().copied().max_by(|a, b| a.cmp(b)).cloned();
    // Postgres has no min or max of booleans (42883): bool_and and bool_or are theirs.
    let mut list = match ty {
        Ty::Bool => "count(v), bool_and(v), bool_or(v)",
        _ => "count(v), min(v), max(v)",
    }
    .to_owned();
    let sum = match ty {
        Ty::Int2 | Ty::Int4 | Ty::Int8 => {
            let total: i128 = present
                .iter()
                .map(|v| match v {
                    Val::Int(i) => i128::from(*i),
                    _ => 0,
                })
                .sum();
            Some(Val::Int(i64::try_from(total)?))
        }
        Ty::Float4 | Ty::Float8 => Some(Val::Float(
            present
                .iter()
                .map(|v| match v {
                    Val::Float(f) => *f,
                    _ => 0.0,
                })
                .sum(),
        )),
        Ty::Numeric => Some(Val::Decimal(
            present
                .iter()
                .map(|v| match v {
                    Val::Decimal(d) => *d,
                    _ => Decimal::ZERO,
                })
                .sum(),
        )),
        _ => None,
    };
    if ty.summable() {
        list += ", sum(v)";
    }
    for table in tables {
        let pushed = optional_rows(&ctx.agg, &format!("SELECT {list} FROM {table}")).await;
        let fallback = optional_rows(
            &ctx.agg,
            &format!("SELECT {list}, count(DISTINCT id) FROM {table}"),
        )
        .await;
        let (pushed, mut fallback) = match (pushed, fallback) {
            (Ok(mut p), Ok(mut f)) if p.len() == 1 && f.len() == 1 => (p.remove(0), f.remove(0)),
            (p, f) => {
                report.fail(
                    ty,
                    format!("{table}: aggregates failed: pushed {p:?}, fallback {f:?}"),
                );
                continue;
            }
        };
        fallback.pop();
        report.check(ty, pushed == fallback, || {
            format!("{table}: {list} pushed down gives {pushed:?}, DataFusion gives {fallback:?}")
        });
        let count = present.len().to_string();
        report.check(ty, pushed[0].as_deref() == Some(count.as_str()), || {
            format!("{table}: count(v) is {:?}, want {count}", pushed[0])
        });
        let wants = [(1, "min", &min), (2, "max", &max), (3, "sum", &sum)];
        for (i, name, want) in wants {
            if i >= pushed.len() {
                break;
            }
            let got = pushed[i]
                .as_deref()
                .map(|t| match name {
                    // DataFusion sums float4 as float8.
                    "sum" if ty == Ty::Float4 => Ty::Float8.parse(t),
                    _ => ty.parse(t),
                })
                .transpose();
            let ok = match (&got, want) {
                (Ok(Some(g)), Some(w)) => g.same(w),
                (Ok(None), None) => true,
                _ => false,
            };
            report.check(ty, ok, || {
                format!("{table}: {name}(v) is {:?}, want {want:?}", pushed[i])
            });
        }
    }
    Ok(())
}

/// ORDER BY runs in DataFusion: NULLS LAST ascending and NULLS FIRST descending, as in Postgres.
async fn check_order(
    ctx: &Ctx<'_>,
    ty: Ty,
    tables: &[&String],
    expected: &[Option<Val>],
    report: &mut Report,
) -> Result<()> {
    let order = |descending: bool| -> Vec<i64> {
        let mut ids: Vec<usize> = (0..expected.len()).collect();
        ids.sort_by(|&a, &b| {
            let by_value = match (&expected[a], &expected[b]) {
                (Some(x), Some(y)) if descending => y.cmp(x),
                (Some(x), Some(y)) => x.cmp(y),
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (None, None) => Ordering::Equal,
            };
            let by_value = match (&expected[a], &expected[b]) {
                (Some(_), None) | (None, Some(_)) if descending => by_value.reverse(),
                _ => by_value,
            };
            by_value.then(a.cmp(&b))
        });
        ids.into_iter().map(|i| i as i64 + 1).collect()
    };
    for table in tables {
        for (direction, descending) in [("", false), (" DESC", true)] {
            let sql = format!("SELECT id FROM {table} ORDER BY v{direction}, id");
            let want = order(descending);
            match ids(&ctx.agg, &sql).await {
                Ok(got) => report.check(ty, got == want, || {
                    format!("{table} ORDER BY v{direction}: ids {got:?}, want {want:?}")
                }),
                Err(e) => report.fail(ty, format!("{table} ORDER BY v{direction}: {}", cause(&e))),
            }
        }
    }
    Ok(())
}

/// Every boundary value works as a shard key: a point query finds its row in one partition. Types
/// that cannot shard are refused.
async fn check_shard_keys(ctx: &Ctx<'_>, report: &mut Report) -> Result<()> {
    for ty in TYPES {
        let table = format!("sk_{}", ty.name());
        let create = format!(
            "CREATE TABLE {table} (k {} NOT NULL, n int NOT NULL) WITH (shard_key = 'k')",
            ty.sql()
        );
        if !ty.can_shard() {
            let refusal = refused(
                &ctx.agg,
                &create,
                "shard key k must be int2, int4, int8, text, varchar, char, name, date, timestamp, \
                 timestamptz, uuid, macaddr, macaddr8, bit, varbit, inet or cidr, not ",
            )
            .await;
            report.check(ty, refusal.is_ok(), || format!("{refusal:?}"));
            continue;
        }
        exec(&ctx.agg, &create).await?;
        let keys: Vec<String> = ty.values().into_iter().filter_map(|v| v.text).collect();
        let tuples: Vec<String> = keys
            .iter()
            .enumerate()
            .map(|(n, k)| format!("({}, {n})", quote(k)))
            .collect();
        exec(
            &ctx.agg,
            &format!("INSERT INTO {table} VALUES {}", tuples.join(", ")),
        )
        .await?;
        for (n, key) in keys.iter().enumerate() {
            // An int or text key takes the fast path to its partition's leaf (D43); sum does not,
            // and the general path must read the one partition too.
            let sql = format!("SELECT n FROM {table} WHERE k = {}", ty.literal(key));
            let got = column(&ctx.agg, &sql).await;
            let general = format!("SELECT sum(n) FROM {table} WHERE k = {}", ty.literal(key));
            let summed = column(&ctx.agg, &general).await;
            let partitions =
                log_list(&last_log_line(ctx.log, "scan", &table)?, "partitions")?.len();
            report.check(
                ty,
                matches!(&got, Ok(g) if g == &[n.to_string()])
                    && matches!(&summed, Ok(g) if g == &[n.to_string()])
                    && partitions == 1,
                || {
                    format!(
                        "shard key {}: got {got:?}, summed {summed:?} from {partitions} partitions",
                        short(&Some(key.clone()))
                    )
                },
            );
        }
        let sql = format!(
            "SELECT n FROM {table} WHERE k IN ({}, {}) ORDER BY n",
            ty.literal(&keys[0]),
            ty.literal(&keys[1])
        );
        let got = column(&ctx.agg, &sql).await;
        let partitions = log_list(&last_log_line(ctx.log, "scan", &table)?, "partitions")?.len();
        report.check(
            ty,
            matches!(&got, Ok(g) if g == &["0", "1"]) && partitions <= 2,
            || format!("shard key IN: got {got:?} from {partitions} partitions"),
        );
    }
    Ok(())
}

/// A shard key of several columns and types, taken from a composite primary key or named: rows
/// hash on every column, so equality on all of them reads one partition, and on some, all.
async fn check_composite_shard_key(ctx: &Ctx<'_>, report: &mut Report) -> Result<()> {
    const LABEL: &str = "composite shard key";
    let (ints, dates, texts) = (
        [1, 2, 3, 4],
        ["2000-01-01", "2024-02-29", "1969-12-31"],
        ["x", "y", "z", "", "x y"],
    );
    let mut rows = Vec::new();
    for a in ints {
        for d in dates {
            for t in texts {
                rows.push((a, d, t));
            }
        }
    }
    let n_of = |a, d, t| {
        rows.iter()
            .position(|r| *r == (a, d, t))
            .unwrap()
            .to_string()
    };
    let columns = "a int, d date, t text, n int NOT NULL, PRIMARY KEY (a, d, t)";
    let values: Vec<String> = rows
        .iter()
        .enumerate()
        .map(|(n, (a, d, t))| format!("({a}, '{d}', {}, {n})", quote(t)))
        .collect();
    for (table, with) in [("ck_pk", ""), ("ck_named", " WITH (shard_key = 'a, d, t')")] {
        exec(&ctx.agg, &format!("CREATE TABLE {table} ({columns}){with}")).await?;
        exec(
            &ctx.agg,
            &format!("INSERT INTO {table} VALUES {}", values.join(", ")),
        )
        .await?;
    }

    // Read on the leaves: where each row went.
    let (mut same, mut holding_a1) = (true, 0);
    for p in 0..PARTITIONS {
        let leaf = leaf_of(&ctx.leaves, p);
        let ns = |table: &str| {
            format!("SELECT coalesce(string_agg(n::text, ',' ORDER BY n), '') FROM p{p}.{table}")
        };
        same &= scalar(leaf, &ns("ck_pk")).await? == scalar(leaf, &ns("ck_named")).await?;
        let a1 = format!("SELECT count(*) FROM p{p}.ck_named WHERE a = 1");
        holding_a1 += usize::from(scalar(leaf, &a1).await? != "0");
    }
    report.check_as(LABEL, same, || {
        "the primary key (a, d, t) placed rows unlike WITH (shard_key = 'a, d, t')".to_owned()
    });
    report.check_as(LABEL, holding_a1 > 1, || {
        format!("the rows with a = 1 are in {holding_a1} partition: d and t were not hashed")
    });

    let lookups = [
        // Every column pinned, in any order and literal spelling: one partition.
        (
            "a = 1 AND d = DATE '2024-02-29' AND t = 'y'",
            vec![n_of(1, "2024-02-29", "y")],
            1..=1,
        ),
        (
            "t = '' AND d = '1969-12-31' AND a = 4",
            vec![n_of(4, "1969-12-31", "")],
            1..=1,
        ),
        // One partition per combination.
        (
            "a IN (1, 2) AND d = DATE '2000-01-01' AND t = 'x y'",
            vec![n_of(1, "2000-01-01", "x y"), n_of(2, "2000-01-01", "x y")],
            1..=2,
        ),
        // A free column: every partition.
        (
            "a = 3 AND t = 'z'",
            dates.iter().map(|&d| n_of(3, d, "z")).collect(),
            PARTITIONS..=PARTITIONS,
        ),
    ];
    for (filter, want, reads) in lookups {
        let mut want = want;
        want.sort_by_key(|n| n.parse::<usize>().unwrap());
        let sql = format!("SELECT n FROM ck_named WHERE {filter} ORDER BY n");
        let got = column(&ctx.agg, &sql).await;
        let line = last_log_line(ctx.log, "scan", "ck_named")?;
        let partitions = log_list(&line, "partitions")?.len();
        report.check_as(
            LABEL,
            matches!(&got, Ok(g) if *g == want) && reads.contains(&partitions),
            || format!("{filter}: got {got:?} from {partitions} partitions, want {want:?} from {reads:?}"),
        );
    }

    let deleted = affected(
        &ctx.agg,
        "DELETE FROM ck_named WHERE a = 2 AND d = DATE '2024-02-29' AND t = 'z'",
    )
    .await;
    let partitions = log_list(&last_log_line(ctx.log, "delete", "ck_named")?, "partitions")?.len();
    report.check_as(LABEL, matches!(deleted, Ok(1)) && partitions == 1, || {
        format!("DELETE by the whole key: {deleted:?} rows in {partitions} partitions")
    });
    let refusals = [
        (
            "UPDATE ck_named SET t = 'w' WHERE a = 1",
            "cannot update shard key t",
        ),
        // n is unique: Postgres builds the index, and strata must refuse it.
        (
            "CREATE UNIQUE INDEX ck_named_adn ON ck_named (a, d, n)",
            "must include shard key a, d, t",
        ),
    ];
    for (sql, message) in refusals {
        let refusal = refused(&ctx.agg, sql, message).await;
        report.check_as(LABEL, refusal.is_ok(), || format!("{sql}: {refusal:?}"));
    }
    Ok(())
}

/// Waits until a columnstore table has no hot rows left (STRATA_FLUSH_ROWS=1).
async fn wait_flushed(leaves: &[Client], table: &str) -> Result<()> {
    wait_until(
        Duration::from_secs(20),
        "every row flushed",
        || async move {
            for p in 0..PARTITIONS {
                let sql = format!("SELECT count(*) FROM p{p}.{table}");
                if scalar(leaf_of(leaves, p), &sql).await? != "0" {
                    return Ok(false);
                }
            }
            Ok(true)
        },
    )
    .await
}

async fn optional_rows(client: &Client, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
    Ok(client
        .simple_query(sql)
        .await
        .with_context(|| sql.chars().take(200).collect::<String>())?
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                Some((0..r.len()).map(|i| r.get(i).map(str::to_owned)).collect())
            }
            _ => None,
        })
        .collect())
}

/// `SELECT id, v` results as values indexed by id - 1.
async fn by_id(client: &Client, sql: &str) -> Result<Vec<Option<String>>> {
    let mut rows = optional_rows(client, sql).await?;
    rows.sort_by_key(|r| r[0].as_deref().and_then(|id| id.parse::<i64>().ok()));
    Ok(rows.into_iter().map(|mut r| r.remove(1)).collect())
}

/// What each leaf stores, as Postgres prints it, indexed by id - 1.
async fn leaf_values(leaves: &[Client], table: &str) -> Result<Vec<Option<String>>> {
    let mut rows = Vec::new();
    for p in 0..PARTITIONS {
        let sql = format!("SELECT id, v FROM p{p}.{table}");
        rows.extend(optional_rows(leaf_of(leaves, p), &sql).await?);
    }
    rows.sort_by_key(|r| r[0].as_deref().and_then(|id| id.parse::<i64>().ok()));
    Ok(rows.into_iter().map(|mut r| r.remove(1)).collect())
}

async fn ids(client: &Client, sql: &str) -> Result<Vec<i64>> {
    column(client, sql)
        .await?
        .iter()
        .map(|id| parse(id))
        .collect()
}

/// The innermost error message, which for a query is the server's.
fn cause(e: &anyhow::Error) -> String {
    e.root_cause().to_string()
}

fn short(value: &Option<String>) -> String {
    match value {
        None => "NULL".to_owned(),
        Some(s) if s.chars().count() > 40 => {
            format!(
                "{:?}… ({} chars)",
                s.chars().take(20).collect::<String>(),
                s.chars().count()
            )
        }
        Some(s) => format!("{s:?}"),
    }
}
