//! The built-in range types (6h-6f): int4range, int8range, numrange, daterange, tsrange and
//! tstzrange, as Postgres's rangetypes.c reads, writes, orders and sends them.
//!
//! strata holds a range as its text, marked as its type (pgtypes.rs): range_out's text in the
//! ISO DateStyle and UTC, so that an int4range's, int8range's and numrange's stored text is the
//! one clients read, and a daterange's, tsrange's and tstzrange's is written again in the
//! session's DateStyle and TimeZone at every exit (`output`). Comparisons, ORDER BY, GROUP BY,
//! DISTINCT and joins read a key (`Range::key`), bytes in range_cmp's order (tsfns.rs).

use std::cmp::Ordering;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use pgwire::types::format::FormatOptions;
use tokio_postgres::types::Type;

use crate::datetime::Context;
use crate::numeric::Num;
use crate::server::Refusal;
use crate::types::PgType;

/// A range's subtype: which of the six built-in ranges it is, or whose multirange.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Base {
    Int4,
    Int8,
    Num,
    Date,
    Ts,
    Tstz,
}

impl Base {
    pub const ALL: [Base; 6] = [
        Base::Int4,
        Base::Int8,
        Base::Num,
        Base::Date,
        Base::Ts,
        Base::Tstz,
    ];

    /// The range type's pg_type name.
    pub fn name(self) -> &'static str {
        match self {
            Base::Int4 => "int4range",
            Base::Int8 => "int8range",
            Base::Num => "numrange",
            Base::Date => "daterange",
            Base::Ts => "tsrange",
            Base::Tstz => "tstzrange",
        }
    }

    pub fn of(name: &str) -> Option<Base> {
        Base::ALL.into_iter().find(|s| s.name() == name)
    }

    pub fn of_oid(oid: u32) -> Option<Base> {
        Base::ALL.into_iter().find(|s| s.wire().oid() == oid)
    }

    /// The subtype's pg_type oid.
    pub fn subtype_oid(self) -> u32 {
        self.subtype().wire().oid()
    }

    pub fn of_wire(ty: &Type) -> Option<Base> {
        Base::ALL.into_iter().find(|s| s.wire() == *ty)
    }

    pub fn of_wire_array(ty: &Type) -> Option<Base> {
        Base::ALL.into_iter().find(|s| s.wire_array() == *ty)
    }

    pub fn wire(self) -> Type {
        match self {
            Base::Int4 => Type::INT4_RANGE,
            Base::Int8 => Type::INT8_RANGE,
            Base::Num => Type::NUM_RANGE,
            Base::Date => Type::DATE_RANGE,
            Base::Ts => Type::TS_RANGE,
            Base::Tstz => Type::TSTZ_RANGE,
        }
    }

    pub fn wire_array(self) -> Type {
        match self {
            Base::Int4 => Type::INT4_RANGE_ARRAY,
            Base::Int8 => Type::INT8_RANGE_ARRAY,
            Base::Num => Type::NUM_RANGE_ARRAY,
            Base::Date => Type::DATE_RANGE_ARRAY,
            Base::Ts => Type::TS_RANGE_ARRAY,
            Base::Tstz => Type::TSTZ_RANGE_ARRAY,
        }
    }

    /// The subtype.
    pub fn subtype(self) -> PgType {
        match self {
            Base::Int4 => PgType::Int4,
            Base::Int8 => PgType::Int8,
            Base::Num => PgType::NumericText { typmod: None },
            Base::Date => PgType::Date,
            Base::Ts => PgType::Timestamp,
            Base::Tstz => PgType::TimestampTz,
        }
    }

    /// Whether its text depends on the session's DateStyle and TimeZone.
    pub fn dated(self) -> bool {
        matches!(self, Base::Date | Base::Ts | Base::Tstz)
    }

    /// Whether it has a canonical function (int4range_canonical, int8range_canonical,
    /// daterange_canonical), which makes a bound `[)`.
    fn discrete(self) -> bool {
        matches!(self, Base::Int4 | Base::Int8 | Base::Date)
    }
}

/// A range type or a multirange type: of its range's subtype `base`. strata keeps both as
/// text marked by the type's name, so that one pipeline (pgtypes.rs) carries both.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Sub {
    pub base: Base,
    pub multi: bool,
}

impl Sub {
    pub const ALL: [Sub; 12] = {
        let mut all = [Sub {
            base: Base::Int4,
            multi: false,
        }; 12];
        let mut i = 0;
        while i < 12 {
            all[i] = Sub {
                base: Base::ALL[i % 6],
                multi: i >= 6,
            };
            i += 1;
        }
        all
    };

    pub fn range(base: Base) -> Sub {
        Sub { base, multi: false }
    }

    pub fn multirange(base: Base) -> Sub {
        Sub { base, multi: true }
    }

    /// The type's pg_type name.
    pub fn name(self) -> &'static str {
        match (self.multi, self.base) {
            (false, base) => base.name(),
            (true, Base::Int4) => "int4multirange",
            (true, Base::Int8) => "int8multirange",
            (true, Base::Num) => "nummultirange",
            (true, Base::Date) => "datemultirange",
            (true, Base::Ts) => "tsmultirange",
            (true, Base::Tstz) => "tstzmultirange",
        }
    }

    pub fn of(name: &str) -> Option<Sub> {
        Sub::ALL.into_iter().find(|s| s.name() == name)
    }

    pub fn of_oid(oid: u32) -> Option<Sub> {
        Sub::ALL.into_iter().find(|s| s.wire().oid() == oid)
    }

    pub fn subtype_oid(self) -> u32 {
        self.base.subtype_oid()
    }

    pub fn of_wire(ty: &Type) -> Option<Sub> {
        Sub::ALL.into_iter().find(|s| s.wire() == *ty)
    }

    pub fn of_wire_array(ty: &Type) -> Option<Sub> {
        Sub::ALL.into_iter().find(|s| s.wire_array() == *ty)
    }

    pub fn wire(self) -> Type {
        match (self.multi, self.base) {
            (false, base) => base.wire(),
            (true, Base::Int4) => Type::INT4MULTI_RANGE,
            (true, Base::Int8) => Type::INT8MULTI_RANGE,
            (true, Base::Num) => Type::NUMMULTI_RANGE,
            (true, Base::Date) => Type::DATEMULTI_RANGE,
            (true, Base::Ts) => Type::TSMULTI_RANGE,
            (true, Base::Tstz) => Type::TSTZMULTI_RANGE,
        }
    }

    pub fn wire_array(self) -> Type {
        match (self.multi, self.base) {
            (false, base) => base.wire_array(),
            (true, Base::Int4) => Type::INT4MULTI_RANGE_ARRAY,
            (true, Base::Int8) => Type::INT8MULTI_RANGE_ARRAY,
            (true, Base::Num) => Type::NUMMULTI_RANGE_ARRAY,
            (true, Base::Date) => Type::DATEMULTI_RANGE_ARRAY,
            (true, Base::Ts) => Type::TSMULTI_RANGE_ARRAY,
            (true, Base::Tstz) => Type::TSTZMULTI_RANGE_ARRAY,
        }
    }

    pub fn subtype(self) -> PgType {
        self.base.subtype()
    }

    pub fn dated(self) -> bool {
        self.base.dated()
    }
}

/// A bound's value: an integer, a numeric, days since 1970, or µs since 1970 (±infinity at the
/// ends of i32 and i64, as strata holds dates and timestamps).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Int(i64),
    Num(Num),
    Date(i32),
    Ts(i64),
}

impl Value {
    fn compare(&self, other: &Value) -> Ordering {
        match (self, other) {
            (Value::Int(a), Value::Int(b)) => a.cmp(b),
            (Value::Num(a), Value::Num(b)) => a.compare(b),
            (Value::Date(a), Value::Date(b)) => a.cmp(b),
            (Value::Ts(a), Value::Ts(b)) => a.cmp(b),
            _ => Ordering::Equal,
        }
    }

    /// Bytes that order as the values do, none a prefix of another's.
    fn key(&self, out: &mut Vec<u8>) {
        match self {
            Value::Int(v) | Value::Ts(v) => out.extend(((*v as u64) ^ (1 << 63)).to_be_bytes()),
            Value::Date(v) => out.extend(((*v as u32) ^ (1 << 31)).to_be_bytes()),
            Value::Num(n) => out.extend(n.key()),
        }
    }

    /// The subtype's send function's bytes.
    fn send(&self, sub: Base) -> Vec<u8> {
        match self {
            Value::Int(v) if sub == Base::Int4 => (*v as i32).to_be_bytes().to_vec(),
            Value::Int(v) => v.to_be_bytes().to_vec(),
            Value::Num(n) => n.to_binary(),
            Value::Date(v) => match *v {
                i32::MAX | i32::MIN => v.to_be_bytes().to_vec(),
                v => (v - POSTGRES_EPOCH_DAYS).to_be_bytes().to_vec(),
            },
            Value::Ts(v) => match *v {
                i64::MAX | i64::MIN => v.to_be_bytes().to_vec(),
                v => (v - POSTGRES_EPOCH_MICROS).to_be_bytes().to_vec(),
            },
        }
    }
}

/// 2000-01-01, from which Postgres counts days and µs, in strata's days and µs since 1970.
const POSTGRES_EPOCH_DAYS: i32 = 10_957;
const POSTGRES_EPOCH_MICROS: i64 = 946_684_800_000_000;

/// One end of a range: its value, None where it is unbounded, and whether it includes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bound {
    pub value: Option<Value>,
    pub inclusive: bool,
}

/// A range as range_deserialize gives it: empty, or two bounds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Range {
    Empty,
    Bounds(Bound, Bound),
}

/// range_cmp_bounds: `a` and `b` as lower (`lower_a`) or upper bounds.
fn cmp_bounds(a: &Bound, lower_a: bool, b: &Bound, lower_b: bool) -> Ordering {
    let end = |lower: bool| match lower {
        true => Ordering::Less,
        false => Ordering::Greater,
    };
    match (&a.value, &b.value) {
        (None, None) if lower_a == lower_b => Ordering::Equal,
        (None, _) => end(lower_a),
        (_, None) => end(lower_b).reverse(),
        (Some(x), Some(y)) => match x.compare(y) {
            Ordering::Equal => match (a.inclusive, b.inclusive) {
                (false, false) if lower_a == lower_b => Ordering::Equal,
                (false, false) => end(lower_a).reverse(),
                (false, true) => end(lower_a).reverse(),
                (true, false) => end(lower_b),
                (true, true) => Ordering::Equal,
            },
            other => other,
        },
    }
}

fn malformed(text: &str, detail: &str) -> Refusal {
    Refusal::new("22P02", format!("malformed range literal: \"{text}\""))
        .detail(detail)
        .literal(text)
}

/// isspace in the C locale.
fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
}

/// range_parse: "empty", or the bounds' strings (None where unbounded) and whether each includes.
#[allow(clippy::type_complexity)]
fn parse_text(
    text: &str,
) -> Result<Option<((Option<String>, bool), (Option<String>, bool))>, Refusal> {
    let bytes = text.as_bytes();
    let mut at = 0;
    while at < bytes.len() && is_space(bytes[at]) {
        at += 1;
    }
    if bytes.len() >= at + 5 && bytes[at..at + 5].eq_ignore_ascii_case(b"empty") {
        at += 5;
        while at < bytes.len() && is_space(bytes[at]) {
            at += 1;
        }
        if at != bytes.len() {
            return Err(malformed(text, "Junk after \"empty\" key word."));
        }
        return Ok(None);
    }
    let lower_inclusive = match bytes.get(at) {
        Some(b'[') => true,
        Some(b'(') => false,
        _ => return Err(malformed(text, "Missing left parenthesis or bracket.")),
    };
    at += 1;
    let lower = parse_bound(text, &mut at)?;
    match bytes.get(at) {
        Some(b',') => at += 1,
        _ => return Err(malformed(text, "Missing comma after lower bound.")),
    }
    let upper = parse_bound(text, &mut at)?;
    let upper_inclusive = match bytes.get(at) {
        Some(b']') => true,
        Some(b')') => false,
        _ => return Err(malformed(text, "Too many commas.")),
    };
    at += 1;
    while at < bytes.len() && is_space(bytes[at]) {
        at += 1;
    }
    if at != bytes.len() {
        return Err(malformed(text, "Junk after right parenthesis or bracket."));
    }
    Ok(Some(((lower, lower_inclusive), (upper, upper_inclusive))))
}

/// range_parse_bound: the bound's string from `at`, quotes and backslashes taken off; None where
/// nothing is before the comma or bracket.
fn parse_bound(text: &str, at: &mut usize) -> Result<Option<String>, Refusal> {
    let bytes = text.as_bytes();
    if matches!(bytes.get(*at), Some(b',' | b')' | b']')) {
        return Ok(None);
    }
    let mut out = Vec::new();
    let mut quoted = false;
    loop {
        let Some(&c) = bytes.get(*at) else {
            return Err(malformed(text, "Unexpected end of input."));
        };
        if !quoted && matches!(c, b',' | b')' | b']') {
            break;
        }
        *at += 1;
        match c {
            b'\\' => {
                let Some(&next) = bytes.get(*at) else {
                    return Err(malformed(text, "Unexpected end of input."));
                };
                out.push(next);
                *at += 1;
            }
            b'"' if !quoted => quoted = true,
            b'"' if bytes.get(*at) == Some(&b'"') => {
                out.push(b'"');
                *at += 1;
            }
            b'"' => quoted = false,
            c => out.push(c),
        }
    }
    Ok(Some(String::from_utf8_lossy(&out).into_owned()))
}

/// The subtype's input function of `text`.
pub fn value_in(sub: Base, text: &str, cx: &Context) -> Result<Value, Refusal> {
    Ok(match sub {
        Base::Int4 => Value::Int(crate::types::int_in(
            text,
            i32::MIN.into(),
            i32::MAX.into(),
            "integer",
        )?),
        Base::Int8 => Value::Int(crate::types::int_in(text, i64::MIN, i64::MAX, "bigint")?),
        Base::Num => Value::Num(Num::parse(text)?),
        Base::Date => Value::Date(crate::datetime::date_in(text, cx)?),
        Base::Ts => Value::Ts(crate::datetime::timestamp_in(text, cx)?),
        Base::Tstz => Value::Ts(crate::datetime::timestamptz_in(text, cx)?),
    })
}

/// range_in: `text` read in the session `cx`, the subtype's refusals placed at the literal.
pub fn parse(sub: Base, text: &str, cx: &Context) -> Result<Range, Refusal> {
    let Some(((lower, lower_inclusive), (upper, upper_inclusive))) = parse_text(text)? else {
        return Ok(Range::Empty);
    };
    let bound = |value: Option<String>, inclusive: bool| -> Result<Bound, Refusal> {
        Ok(Bound {
            value: value
                .map(|v| value_in(sub, &v, cx))
                .transpose()
                .map_err(|e| e.literal(text))?,
            inclusive,
        })
    };
    let lower = bound(lower, lower_inclusive)?;
    let upper = bound(upper, upper_inclusive)?;
    make(sub, lower, upper).map_err(|e| e.literal(text))
}

/// make_range: the bounds checked (22000), an unbounded end made exclusive, a discrete type's
/// made `[)` (its canonical function), empty where no value is between them.
pub fn make(sub: Base, mut lower: Bound, mut upper: Bound) -> Result<Range, Refusal> {
    if lower.value.is_none() {
        lower.inclusive = false;
    }
    if upper.value.is_none() {
        upper.inclusive = false;
    }
    if let (Some(l), Some(u)) = (&lower.value, &upper.value) {
        match l.compare(u) {
            Ordering::Greater => {
                return Err(Refusal::new(
                    "22000",
                    "range lower bound must be less than or equal to range upper bound",
                ));
            }
            Ordering::Equal if !(lower.inclusive && upper.inclusive) => return Ok(Range::Empty),
            _ => {}
        }
    }
    if !sub.discrete() {
        return Ok(Range::Bounds(lower, upper));
    }
    // daterange_canonical leaves an infinite date, and whether it is included, as it is.
    let finite = |v: &Value| !matches!(v, Value::Date(i32::MAX | i32::MIN));
    if let Some(v) = &lower.value
        && !lower.inclusive
        && finite(v)
    {
        lower = Bound {
            value: Some(next(sub, v)?),
            inclusive: true,
        };
    }
    if let Some(v) = &upper.value
        && upper.inclusive
        && finite(v)
    {
        upper = Bound {
            value: Some(next(sub, v)?),
            inclusive: false,
        };
    }
    if let (Some(l), Some(u)) = (&lower.value, &upper.value)
        && l.compare(u) != Ordering::Less
        && !(lower.inclusive && upper.inclusive)
    {
        return Ok(Range::Empty);
    }
    Ok(Range::Bounds(lower, upper))
}

/// A discrete value's next one: int4pl, int8pl and date_pli of 1; an infinite date as it is.
fn next(sub: Base, v: &Value) -> Result<Value, Refusal> {
    Ok(match (sub, v) {
        (Base::Int4, Value::Int(v)) if *v < i64::from(i32::MAX) => Value::Int(v + 1),
        (Base::Int4, _) => return Err(Refusal::new("22003", "integer out of range")),
        (Base::Int8, Value::Int(v)) => Value::Int(
            v.checked_add(1)
                .ok_or_else(|| Refusal::new("22003", "bigint out of range"))?,
        ),
        (Base::Date, Value::Date(v)) => {
            let next = v + 1;
            if !crate::datetime::valid_date(next) {
                return Err(Refusal::new("22008", "date out of range"));
            }
            Value::Date(next)
        }
        _ => v.clone(),
    })
}

/// How a range's bounds are written: in ISO and UTC, as strata keeps them, or in a session's
/// DateStyle and zone.
#[derive(Clone, Debug)]
pub struct Style {
    pub options: FormatOptions,
    /// The session's zone; None is UTC.
    pub zone: Option<Arc<str>>,
}

impl Style {
    /// strata's: ISO and UTC.
    pub fn stored() -> Style {
        Style {
            options: FormatOptions::default(),
            zone: None,
        }
    }
}

/// The subtype's output function of `v` in `style`.
fn value_text(v: &Value, sub: Base, style: &Style) -> String {
    match v {
        Value::Int(v) => v.to_string(),
        Value::Num(n) => n.to_text(),
        Value::Date(i32::MAX) => "infinity".to_owned(),
        Value::Date(i32::MIN) => "-infinity".to_owned(),
        Value::Date(d) => crate::datetime::date_text(*d, &style.options.date_style),
        Value::Ts(t) => {
            let zone = match sub {
                Base::Tstz => Some(style.zone.clone().unwrap_or_else(|| "UTC".into())),
                _ => None,
            };
            let array: ArrayRef = Arc::new(
                datafusion::arrow::array::TimestampMicrosecondArray::from(vec![*t])
                    .with_timezone_opt(zone),
            );
            crate::timezone::texts(&array, style.options.clone())
                .map(|texts| texts.value(0).to_owned())
                .unwrap_or_else(|_| t.to_string())
        }
    }
}

/// range_bound_escape: quotes where the text is empty or has a character range_parse reads.
fn escape(value: &str, out: &mut String) {
    let quote = value.is_empty()
        || value
            .bytes()
            .any(|c| matches!(c, b'"' | b'\\' | b'(' | b')' | b'[' | b']' | b',') || is_space(c));
    if quote {
        out.push('"');
    }
    for c in value.chars() {
        if c == '"' || c == '\\' {
            out.push(c);
        }
        out.push(c);
    }
    if quote {
        out.push('"');
    }
}

impl Range {
    /// range_out in `style`.
    pub fn text(&self, sub: Base, style: &Style) -> String {
        let Range::Bounds(lower, upper) = self else {
            return "empty".to_owned();
        };
        let mut out = String::new();
        out.push(if lower.inclusive { '[' } else { '(' });
        if let Some(v) = &lower.value {
            escape(&value_text(v, sub, style), &mut out);
        }
        out.push(',');
        if let Some(v) = &upper.value {
            escape(&value_text(v, sub, style), &mut out);
        }
        out.push(if upper.inclusive { ']' } else { ')' });
        out
    }

    /// The text strata keeps.
    #[cfg(test)]
    pub fn stored(&self, sub: Base) -> String {
        self.text(sub, &Style::stored())
    }

    /// Bytes in range_cmp's order: an empty range first, then by the lower bound (unbounded
    /// first, an inclusive one before an exclusive one at a value), then by the upper (unbounded
    /// last, an exclusive one before an inclusive one).
    pub fn key(&self) -> Vec<u8> {
        let Range::Bounds(lower, upper) = self else {
            return vec![0];
        };
        let mut key = vec![1];
        match &lower.value {
            None => key.push(0),
            Some(v) => {
                key.push(1);
                v.key(&mut key);
                key.push(u8::from(!lower.inclusive));
            }
        }
        match &upper.value {
            None => key.push(2),
            Some(v) => {
                key.push(1);
                v.key(&mut key);
                key.push(u8::from(upper.inclusive));
            }
        }
        key
    }

    #[cfg(test)]
    pub fn compare(&self, other: &Range) -> Ordering {
        match (self, other) {
            (Range::Empty, Range::Empty) => Ordering::Equal,
            (Range::Empty, _) => Ordering::Less,
            (_, Range::Empty) => Ordering::Greater,
            (Range::Bounds(l1, u1), Range::Bounds(l2, u2)) => {
                cmp_bounds(l1, true, l2, true).then_with(|| cmp_bounds(u1, false, u2, false))
            }
        }
    }

    /// range_send: the flags, then each bound's length and its subtype's send bytes.
    pub fn send(&self, sub: Base) -> Vec<u8> {
        let Range::Bounds(lower, upper) = self else {
            return vec![FLAG_EMPTY];
        };
        let mut flags = 0;
        if lower.inclusive {
            flags |= FLAG_LB_INC;
        }
        if upper.inclusive {
            flags |= FLAG_UB_INC;
        }
        if lower.value.is_none() {
            flags |= FLAG_LB_INF;
        }
        if upper.value.is_none() {
            flags |= FLAG_UB_INF;
        }
        let mut out = vec![flags];
        for v in [&lower.value, &upper.value].into_iter().flatten() {
            let bytes = v.send(sub);
            out.extend((bytes.len() as i32).to_be_bytes());
            out.extend(bytes);
        }
        out
    }
}

const FLAG_EMPTY: u8 = 0x01;
const FLAG_LB_INC: u8 = 0x02;
const FLAG_UB_INC: u8 = 0x04;
const FLAG_LB_INF: u8 = 0x08;
const FLAG_UB_INF: u8 = 0x10;

fn insufficient() -> Refusal {
    Refusal::new("08P01", "insufficient data left in message")
}

/// The subtype's receive function of `raw`, whose bytes past what it reads range_recv leaves
/// unread.
fn value_recv(sub: Base, raw: &[u8]) -> Result<Value, Refusal> {
    let exact = |n: usize| match raw.len().cmp(&n) {
        Ordering::Less => Err(insufficient()),
        Ordering::Greater => Ok(&raw[..n]),
        Ordering::Equal => Ok(raw),
    };
    Ok(match sub {
        Base::Int4 => {
            let raw = exact(4)?;
            Value::Int(i32::from_be_bytes(raw.try_into().expect("4 bytes")).into())
        }
        Base::Int8 => {
            let raw = exact(8)?;
            Value::Int(i64::from_be_bytes(raw.try_into().expect("8 bytes")))
        }
        Base::Num => Value::Num(Num::from_binary(raw)?),
        Base::Date => {
            let raw = exact(4)?;
            let days = i32::from_be_bytes(raw.try_into().expect("4 bytes"));
            Value::Date(match days {
                i32::MAX | i32::MIN => days,
                days => {
                    let days = days
                        .checked_add(POSTGRES_EPOCH_DAYS)
                        .filter(|d| crate::datetime::valid_date(*d));
                    days.ok_or_else(|| Refusal::new("22008", "date out of range"))?
                }
            })
        }
        Base::Ts | Base::Tstz => {
            let raw = exact(8)?;
            let micros = i64::from_be_bytes(raw.try_into().expect("8 bytes"));
            Value::Ts(match micros {
                i64::MAX | i64::MIN => micros,
                micros => micros
                    .checked_add(POSTGRES_EPOCH_MICROS)
                    .filter(|m| crate::datetime::valid_timestamp(*m))
                    .ok_or_else(|| Refusal::new("22008", "timestamp out of range"))?,
            })
        }
    })
}

/// range_recv: the flags Postgres reads (the others masked off), each bound present, then
/// make_range of them.
pub fn recv_range(sub: Base, raw: &[u8]) -> Result<Range, Refusal> {
    let (&flags, mut rest) = raw.split_first().ok_or_else(insufficient)?;
    let flags = flags & (FLAG_EMPTY | FLAG_LB_INC | FLAG_UB_INC | FLAG_LB_INF | FLAG_UB_INF);
    let mut bound = |present: bool| -> Result<Option<&[u8]>, Refusal> {
        if !present {
            return Ok(None);
        }
        let (len, after) = rest.split_at_checked(4).ok_or_else(insufficient)?;
        let len = u32::from_be_bytes(len.try_into().expect("4 bytes")) as usize;
        let (bytes, after) = after.split_at_checked(len).ok_or_else(insufficient)?;
        rest = after;
        Ok(Some(bytes))
    };
    let empty = flags & FLAG_EMPTY != 0;
    let lower = bound(!empty && flags & FLAG_LB_INF == 0)?;
    let upper = bound(!empty && flags & FLAG_UB_INF == 0)?;
    if !rest.is_empty() {
        return Err(Refusal::new("08P01", "invalid message format"));
    }
    if empty {
        return Ok(Range::Empty);
    }
    let lower = Bound {
        value: lower.map(|b| value_recv(sub, b)).transpose()?,
        inclusive: flags & FLAG_LB_INC != 0,
    };
    let upper = Bound {
        value: upper.map(|b| value_recv(sub, b)).transpose()?,
        inclusive: flags & FLAG_UB_INC != 0,
    };
    make(sub, lower, upper)
}

/// A range's or multirange's value: its ranges, one for a range.
#[derive(Clone, Debug, PartialEq)]
pub enum Kept {
    Range(Range),
    Multi(Vec<Range>),
}

impl Kept {
    /// The text in `style`.
    pub fn text(&self, base: Base, style: &Style) -> String {
        match self {
            Kept::Range(r) => r.text(base, style),
            Kept::Multi(m) => crate::multirange::text(m, base, style),
        }
    }

    pub fn key(&self) -> Vec<u8> {
        match self {
            Kept::Range(r) => r.key(),
            Kept::Multi(m) => crate::multirange::key(m),
        }
    }

    pub fn send(&self, base: Base) -> Vec<u8> {
        match self {
            Kept::Range(r) => r.send(base),
            Kept::Multi(m) => crate::multirange::send(m, base),
        }
    }
}

/// range_in or multirange_in of `text` in the session `cx`.
pub fn parse_kept(sub: Sub, text: &str, cx: &Context) -> Result<Kept, Refusal> {
    match sub.multi {
        false => parse(sub.base, text, cx).map(Kept::Range),
        true => crate::multirange::parse(sub.base, text, cx).map(Kept::Multi),
    }
}

/// A range strata keeps, read back.
#[cfg(test)]
pub fn of_stored(sub: Base, text: &str) -> Result<Range, Refusal> {
    parse(sub, text, &Context::default())
}

/// A range or multirange strata keeps, read back.
pub fn kept(sub: Sub, text: &str) -> Result<Kept, Refusal> {
    parse_kept(sub, text, &Context::default())
}

/// The text strata keeps of `text` read in the session `cx`.
pub fn canonical(sub: Sub, text: &str, cx: &Context) -> Result<String, Refusal> {
    Ok(parse_kept(sub, text, cx)?.text(sub.base, &Style::stored()))
}

/// The key of a kept text, in range_cmp's or multirange_cmp's order.
pub fn key_of(sub: Sub, text: &str) -> Result<Vec<u8>, Refusal> {
    Ok(kept(sub, text)?.key())
}

/// `stored`, a kept text, as the session of `style` reads it; the same text for the types whose
/// subtypes do not depend on it.
pub fn output(sub: Sub, stored: &str, style: &Style) -> Result<String, Refusal> {
    match sub.dated() {
        true => Ok(kept(sub, stored)?.text(sub.base, style)),
        false => Ok(stored.to_owned()),
    }
}

/// `output` of each text of `values`, of any lists of them.
pub fn outputs(values: &ArrayRef, sub: Sub, style: &Style) -> datafusion::common::Result<ArrayRef> {
    if !sub.dated() {
        return Ok(values.clone());
    }
    crate::multidim::map_elements(values, &|texts| {
        let texts = texts.as_string::<i32>();
        let out = (texts.iter())
            .map(|t| t.map(|t| output(sub, t, style)).transpose())
            .collect::<Result<StringArray, Refusal>>()
            .map_err(refusal)?;
        Ok(Arc::new(out) as ArrayRef)
    })
}

/// The session's style of `config`.
pub fn style_of(config: &datafusion::common::config::ConfigOptions) -> Style {
    Style {
        options: crate::settings::styles(config),
        zone: crate::timezone::session_zone(config),
    }
}

/// range_send or multirange_send of a kept text.
pub fn send(sub: Sub, stored: &str) -> Result<Vec<u8>, Refusal> {
    Ok(kept(sub, stored)?.send(sub.base))
}

/// range_recv or multirange_recv, to the text strata keeps.
pub fn recv(sub: Sub, raw: &[u8]) -> Result<String, Refusal> {
    let kept = match sub.multi {
        false => Kept::Range(recv_range(sub.base, raw)?),
        true => Kept::Multi(crate::multirange::recv(sub.base, raw)?),
    };
    Ok(kept.text(sub.base, &Style::stored()))
}

/// `send` of `sub`'s, as a function of the text alone.
pub fn sender(sub: Sub) -> fn(&str) -> Result<Vec<u8>, Refusal> {
    macro_rules! senders {
        ($($multi:literal $base:ident),*) => {
            match (sub.multi, sub.base) {
                $(($multi, Base::$base) => |t| {
                    send(Sub { base: Base::$base, multi: $multi }, t)
                },)*
            }
        };
    }
    senders!(
        false Int4, false Int8, false Num, false Date, false Ts, false Tstz,
        true Int4, true Int8, true Num, true Date, true Ts, true Tstz
    )
}

type BoxError = Box<dyn std::error::Error + Sync + Send>;

/// A range of a leaf's row: range_send's bytes, as strata's text.
#[derive(Debug)]
pub struct RangeText(pub String);

impl<'a> tokio_postgres::types::FromSql<'a> for RangeText {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
        let sub = Sub::of_wire(ty).ok_or("not a range")?;
        Ok(Self(recv(sub, raw)?))
    }

    fn accepts(ty: &Type) -> bool {
        Sub::of_wire(ty).is_some()
    }
}

/// A range's kept text as the leaves receive it: range_send's bytes.
#[derive(Debug)]
pub struct RangeCell<'a>(pub &'a str);

impl tokio_postgres::types::ToSql for RangeCell<'_> {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut bytes::BytesMut,
    ) -> Result<tokio_postgres::types::IsNull, BoxError> {
        let sub = Sub::of_wire(ty).ok_or("not a range")?;
        out.extend_from_slice(&send(sub, self.0)?);
        Ok(tokio_postgres::types::IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        Sub::of_wire(ty).is_some()
    }

    tokio_postgres::types::to_sql_checked!();
}

// ---------------------------------------------------------------------------------------------
// Plans: the input, output and key functions of each range type.

/// What a range type's strata function does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    /// range_in of a text in the session's DateStyle and TimeZone, to strata's text; a range of
    /// the type as it is.
    In,
    /// range_out in the session's style (`::text`, `||`, concat); of an array's elements each.
    Out,
    /// Range::key in hex, which orders as range_cmp (tsfns.rs).
    Key,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct RangeFn {
    sub: Sub,
    kind: Kind,
    name: String,
    signature: datafusion::logical_expr::Signature,
}

fn function(sub: Sub, kind: Kind) -> Arc<datafusion::logical_expr::ScalarUDF> {
    use datafusion::logical_expr::{ScalarUDF, Signature, Volatility};
    static FUNCTIONS: std::sync::OnceLock<Vec<Arc<ScalarUDF>>> = std::sync::OnceLock::new();
    const KINDS: [Kind; 3] = [Kind::In, Kind::Out, Kind::Key];
    let functions = FUNCTIONS.get_or_init(|| {
        (Sub::ALL.iter())
            .flat_map(|&sub| {
                KINDS.iter().map(move |&kind| {
                    let suffix = match kind {
                        Kind::In => "in",
                        Kind::Out => "out",
                        Kind::Key => "key",
                    };
                    Arc::new(ScalarUDF::new_from_impl(RangeFn {
                        sub,
                        kind,
                        name: format!("strata_{}_{suffix}", sub.name()),
                        signature: Signature::any(1, Volatility::Stable),
                    }))
                })
            })
            .collect()
    });
    let i = Sub::ALL.iter().position(|&s| s == sub).expect("a sub");
    let k = KINDS.iter().position(|&x| x == kind).expect("a kind");
    functions[i * KINDS.len() + k].clone()
}

/// `e`, text, read as a range of `sub`.
pub fn input_call(sub: Sub, e: datafusion::logical_expr::Expr) -> datafusion::logical_expr::Expr {
    function(sub, Kind::In).call(vec![e])
}

/// `e`, a range of `sub` or an array of them, as range_out writes it in the session.
pub fn output_call(sub: Sub, e: datafusion::logical_expr::Expr) -> datafusion::logical_expr::Expr {
    function(sub, Kind::Out).call(vec![e])
}

/// `e`'s key.
pub fn key_call(sub: Sub, e: datafusion::logical_expr::Expr) -> datafusion::logical_expr::Expr {
    function(sub, Kind::Key).call(vec![e])
}

/// The range type whose input function `name` is.
pub fn of_input(name: &str) -> Option<Sub> {
    let name = name.strip_prefix("strata_")?.strip_suffix("_in")?;
    Sub::of(name)
}

/// The range type whose output function `name` is.
pub fn of_output(name: &str) -> Option<Sub> {
    let name = name.strip_prefix("strata_")?.strip_suffix("_out")?;
    Sub::of(name)
}

/// Whether `name` is a range's key function, which the leaves have not.
pub fn is_key(name: &str) -> bool {
    name.strip_prefix("strata_")
        .and_then(|n| n.strip_suffix("_key"))
        .is_some_and(|n| Sub::of(n).is_some())
}

/// Registers the input, output and key functions, the constructors, and the operators' and
/// functions' procs; lower and upper over DataFusion's, which they leave text to.
pub fn install(ctx: &datafusion::prelude::SessionContext) -> anyhow::Result<()> {
    use datafusion::execution::FunctionRegistry;
    for sub in Sub::ALL {
        for kind in [Kind::In, Kind::Out, Kind::Key] {
            ctx.register_udf(function(sub, kind).as_ref().clone());
        }
        ctx.register_udf(op_udf(Op::Make(sub)));
    }
    for intersect in [false, true] {
        ctx.register_udaf(datafusion::logical_expr::AggregateUDF::new_from_impl(
            RangeAgg {
                intersect,
                signature: datafusion::logical_expr::Signature::any(
                    1,
                    datafusion::logical_expr::Volatility::Immutable,
                ),
            },
        ));
    }
    for op in Op::NAMED {
        ctx.register_udf(match op {
            Op::Lower | Op::Upper => op_udf_over(op, FunctionRegistry::udf(ctx, op.name())?),
            op => op_udf(op),
        });
    }
    Ok(())
}

fn refusal(e: Refusal) -> datafusion::error::DataFusionError {
    datafusion::error::DataFusionError::External(Box::new(e))
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut out, b| {
            let _ = write!(out, "{b:02x}");
            out
        })
}

impl datafusion::logical_expr::ScalarUDFImpl for RangeFn {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::FieldRef> {
        use crate::types::Element;
        let ndims = crate::multidim::ndims(args.arg_fields[0].data_type());
        let ty = match (self.kind, ndims) {
            (Kind::In, 0) => PgType::Range(self.sub),
            (Kind::In, n) => PgType::Array(Element::Range(self.sub), n as u8),
            (Kind::Out, 0) | (Kind::Key, _) => PgType::Text,
            (Kind::Out, n) => PgType::Array(Element::Text, n as u8),
        };
        Ok(Arc::new(ty.field(self.name(), true)))
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::logical_expr::ColumnarValue;
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = args.args[0].to_array(if scalar { 1 } else { args.number_rows })?;
        let sub = self.sub;
        let output: ArrayRef = match self.kind {
            Kind::In if crate::pgtypes::range(&args.arg_fields[0]) == Some(sub) => input,
            Kind::In => {
                let cx = Context::of(&args.config_options);
                crate::multidim::map_elements(&input, &|texts| {
                    let texts = datafusion::arrow::compute::cast(texts, &DataType::Utf8)?;
                    let out = (texts.as_string::<i32>().iter())
                        .map(|t| t.map(|t| canonical(sub, t, &cx)).transpose())
                        .collect::<Result<StringArray, Refusal>>()
                        .map_err(refusal)?;
                    Ok(Arc::new(out) as ArrayRef)
                })?
            }
            Kind::Out => {
                let style = style_of(&args.config_options);
                outputs(&input, sub, &style)?
            }
            Kind::Key => {
                let out = (input.as_string::<i32>().iter())
                    .map(|t| t.map(|t| key_of(sub, t).map(|k| hex(&k))).transpose())
                    .collect::<Result<StringArray, Refusal>>()
                    .map_err(refusal)?;
                Arc::new(out)
            }
        };
        Ok(match scalar {
            true => {
                ColumnarValue::Scalar(datafusion::common::ScalarValue::try_from_array(&output, 0)?)
            }
            false => ColumnarValue::Array(output),
        })
    }
}

// ---------------------------------------------------------------------------------------------
// Operators and functions: rangetypes.c's

impl Range {
    /// range_contains_internal.
    pub(crate) fn contains(&self, other: &Range) -> bool {
        match (self, other) {
            (_, Range::Empty) => true,
            (Range::Empty, _) => false,
            (Range::Bounds(l1, u1), Range::Bounds(l2, u2)) => {
                cmp_bounds(l1, true, l2, true).is_le() && cmp_bounds(u1, false, u2, false).is_ge()
            }
        }
    }

    /// range_contains_elem_internal.
    pub(crate) fn contains_elem(&self, v: &Value) -> bool {
        let Range::Bounds(lower, upper) = self else {
            return false;
        };
        if let Some(l) = &lower.value {
            match l.compare(v) {
                Ordering::Greater => return false,
                Ordering::Equal if !lower.inclusive => return false,
                _ => {}
            }
        }
        if let Some(u) = &upper.value {
            match u.compare(v) {
                Ordering::Less => return false,
                Ordering::Equal if !upper.inclusive => return false,
                _ => {}
            }
        }
        true
    }

    /// range_overlaps_internal.
    pub(crate) fn overlaps(&self, other: &Range) -> bool {
        let (Range::Bounds(l1, u1), Range::Bounds(l2, u2)) = (self, other) else {
            return false;
        };
        (cmp_bounds(l1, true, l2, true).is_ge() && cmp_bounds(l1, true, u2, false).is_le())
            || (cmp_bounds(l2, true, l1, true).is_ge() && cmp_bounds(l2, true, u1, false).is_le())
    }

    /// range_before_internal (`<<`).
    pub(crate) fn before(&self, other: &Range) -> bool {
        let (Range::Bounds(_, u1), Range::Bounds(l2, _)) = (self, other) else {
            return false;
        };
        cmp_bounds(u1, false, l2, true).is_lt()
    }

    /// range_after_internal (`>>`).
    pub(crate) fn after(&self, other: &Range) -> bool {
        let (Range::Bounds(l1, _), Range::Bounds(_, u2)) = (self, other) else {
            return false;
        };
        cmp_bounds(l1, true, u2, false).is_gt()
    }

    /// range_overleft_internal (`&<`).
    pub(crate) fn overleft(&self, other: &Range) -> bool {
        let (Range::Bounds(_, u1), Range::Bounds(_, u2)) = (self, other) else {
            return false;
        };
        cmp_bounds(u1, false, u2, false).is_le()
    }

    /// range_overright_internal (`&>`).
    pub(crate) fn overright(&self, other: &Range) -> bool {
        let (Range::Bounds(l1, _), Range::Bounds(l2, _)) = (self, other) else {
            return false;
        };
        cmp_bounds(l1, true, l2, true).is_ge()
    }

    /// range_adjacent_internal (`-|-`).
    pub(crate) fn adjacent(&self, other: &Range, sub: Base) -> bool {
        let (Range::Bounds(l1, u1), Range::Bounds(l2, u2)) = (self, other) else {
            return false;
        };
        bounds_adjacent(sub, u1, l2) || bounds_adjacent(sub, u2, l1)
    }

    /// range_union_internal: refused where the two neither overlap nor touch, unless `merge`
    /// (range_merge).
    pub(crate) fn union(&self, other: &Range, sub: Base, merge: bool) -> Result<Range, Refusal> {
        let (Range::Bounds(l1, u1), Range::Bounds(l2, u2)) = (self, other) else {
            return Ok(match self {
                Range::Empty => other.clone(),
                _ => self.clone(),
            });
        };
        if !merge && !self.overlaps(other) && !self.adjacent(other, sub) {
            return Err(Refusal::new(
                "22000",
                "result of range union would not be contiguous",
            ));
        }
        let lower = match cmp_bounds(l1, true, l2, true).is_lt() {
            true => l1,
            false => l2,
        };
        let upper = match cmp_bounds(u1, false, u2, false).is_gt() {
            true => u1,
            false => u2,
        };
        make(sub, lower.clone(), upper.clone())
    }

    /// range_intersect_internal (`*`).
    pub(crate) fn intersect(&self, other: &Range, sub: Base) -> Result<Range, Refusal> {
        let (Range::Bounds(l1, u1), Range::Bounds(l2, u2)) = (self, other) else {
            return Ok(Range::Empty);
        };
        if !self.overlaps(other) {
            return Ok(Range::Empty);
        }
        let lower = match cmp_bounds(l1, true, l2, true).is_ge() {
            true => l1,
            false => l2,
        };
        let upper = match cmp_bounds(u1, false, u2, false).is_le() {
            true => u1,
            false => u2,
        };
        make(sub, lower.clone(), upper.clone())
    }

    /// range_minus_internal (`-`).
    pub(crate) fn minus(&self, other: &Range, sub: Base) -> Result<Range, Refusal> {
        let (Range::Bounds(l1, u1), Range::Bounds(l2, u2)) = (self, other) else {
            return Ok(self.clone());
        };
        let l1l2 = cmp_bounds(l1, true, l2, true);
        let l1u2 = cmp_bounds(l1, true, u2, false);
        let u1l2 = cmp_bounds(u1, false, l2, true);
        let u1u2 = cmp_bounds(u1, false, u2, false);
        if l1l2.is_lt() && u1u2.is_gt() {
            return Err(Refusal::new(
                "22000",
                "result of range difference would not be contiguous",
            ));
        }
        if l1u2.is_gt() || u1l2.is_lt() {
            return Ok(self.clone());
        }
        if l1l2.is_ge() && u1u2.is_le() {
            return Ok(Range::Empty);
        }
        let flipped = |b: &Bound| Bound {
            value: b.value.clone(),
            inclusive: !b.inclusive,
        };
        if l1l2.is_le() && u1l2.is_ge() && u1u2.is_le() {
            return make(sub, l1.clone(), flipped(l2));
        }
        make(sub, flipped(u2), u1.clone())
    }
}

/// bounds_adjacent: whether nothing is between the upper bound `upper` and the lower `lower`;
/// for a discrete type, whether the range between them is empty.
fn bounds_adjacent(sub: Base, upper: &Bound, lower: &Bound) -> bool {
    let (Some(a), Some(b)) = (&upper.value, &lower.value) else {
        return false;
    };
    match a.compare(b) {
        Ordering::Less if sub.discrete() => {
            let between = make(
                sub,
                Bound {
                    value: Some(a.clone()),
                    inclusive: !upper.inclusive,
                },
                Bound {
                    value: Some(b.clone()),
                    inclusive: !lower.inclusive,
                },
            );
            matches!(between, Ok(Range::Empty))
        }
        Ordering::Equal => upper.inclusive != lower.inclusive,
        _ => false,
    }
}

/// The functions and operators' procs, by their pg_proc names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Op {
    Contains,
    ContainsElem,
    ElemContainedBy,
    ContainedBy,
    Overlaps,
    Before,
    After,
    Overleft,
    Overright,
    Adjacent,
    Union,
    Intersect,
    Minus,
    Merge,
    Lower,
    Upper,
    IsEmpty,
    LowerInc,
    UpperInc,
    LowerInf,
    UpperInf,
    /// The range type's constructor of two or three arguments (range_constructor2/3), or the
    /// multirange type's of its ranges.
    Make(Sub),
    /// multirange(anyrange).
    Multi,
}

impl Op {
    const NAMED: [Op; 22] = [
        Op::Multi,
        Op::Contains,
        Op::ContainsElem,
        Op::ElemContainedBy,
        Op::ContainedBy,
        Op::Overlaps,
        Op::Before,
        Op::After,
        Op::Overleft,
        Op::Overright,
        Op::Adjacent,
        Op::Union,
        Op::Intersect,
        Op::Minus,
        Op::Merge,
        Op::Lower,
        Op::Upper,
        Op::IsEmpty,
        Op::LowerInc,
        Op::UpperInc,
        Op::LowerInf,
        Op::UpperInf,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Op::Contains => "range_contains",
            Op::ContainsElem => "range_contains_elem",
            Op::ElemContainedBy => "elem_contained_by_range",
            Op::ContainedBy => "range_contained_by",
            Op::Overlaps => "range_overlaps",
            Op::Before => "range_before",
            Op::After => "range_after",
            Op::Overleft => "range_overleft",
            Op::Overright => "range_overright",
            Op::Adjacent => "range_adjacent",
            Op::Union => "range_union",
            Op::Intersect => "range_intersect",
            Op::Minus => "range_minus",
            Op::Merge => "range_merge",
            Op::Lower => "lower",
            Op::Upper => "upper",
            Op::IsEmpty => "isempty",
            Op::LowerInc => "lower_inc",
            Op::UpperInc => "upper_inc",
            Op::LowerInf => "lower_inf",
            Op::UpperInf => "upper_inf",
            Op::Make(sub) => sub.name(),
            Op::Multi => "multirange",
        }
    }

    /// The operator of two ranges of the symbol `op`.
    fn of_ranges(op: &str) -> Option<Op> {
        Some(match op {
            "@>" => Op::Contains,
            "<@" => Op::ContainedBy,
            "&&" => Op::Overlaps,
            "<<" => Op::Before,
            ">>" => Op::After,
            "&<" => Op::Overleft,
            "&>" => Op::Overright,
            "-|-" => Op::Adjacent,
            "+" => Op::Union,
            "*" => Op::Intersect,
            "-" => Op::Minus,
            _ => return None,
        })
    }

    fn symbol(self) -> Option<&'static str> {
        Some(match self {
            Op::Contains | Op::ContainsElem => "@>",
            Op::ContainedBy | Op::ElemContainedBy => "<@",
            Op::Overlaps => "&&",
            Op::Before => "<<",
            Op::After => ">>",
            Op::Overleft => "&<",
            Op::Overright => "&>",
            Op::Adjacent => "-|-",
            Op::Union => "+",
            Op::Intersect => "*",
            Op::Minus => "-",
            _ => return None,
        })
    }
}

/// The operator a leaf reads for the function `name`: Postgres's range_* functions take two
/// ranges only, its operators a multirange too.
pub fn leaf_operator_symbol(name: &str) -> Option<&'static str> {
    Op::NAMED
        .into_iter()
        .find(|op| op.name() == name)
        .and_then(Op::symbol)
}

/// A function of `op`, which `inner`, the function registered by the name before (DataFusion's
/// lower and upper), answers for arguments that are not ranges.
#[derive(Debug, PartialEq, Eq, Hash)]
struct OpFn {
    op: Op,
    inner: Option<Arc<datafusion::logical_expr::ScalarUDF>>,
    signature: datafusion::logical_expr::Signature,
}

fn op_udf(op: Op) -> datafusion::logical_expr::ScalarUDF {
    use datafusion::logical_expr::{Signature, Volatility};
    datafusion::logical_expr::ScalarUDF::new_from_impl(OpFn {
        op,
        inner: None,
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

/// `op`'s function over `inner`, whose signature it takes: a range is text to it.
fn op_udf_over(
    op: Op,
    inner: Arc<datafusion::logical_expr::ScalarUDF>,
) -> datafusion::logical_expr::ScalarUDF {
    datafusion::logical_expr::ScalarUDF::new_from_impl(OpFn {
        op,
        signature: inner.signature().clone(),
        inner: Some(inner),
    })
}

/// multirange(`e`), of a range.
pub fn multirange_call(e: datafusion::logical_expr::Expr) -> datafusion::logical_expr::Expr {
    op_call(Op::Multi, vec![e])
}

/// The call of `op`'s function.
fn op_call(op: Op, args: Vec<datafusion::logical_expr::Expr>) -> datafusion::logical_expr::Expr {
    datafusion::logical_expr::Expr::ScalarFunction(
        datafusion::logical_expr::expr::ScalarFunction::new_udf(Arc::new(op_udf(op)), args),
    )
}

/// The subtype a value of the Arrow type `ty` is of, for an element whose field has lost its
/// marks (a leaf worker's constant).
fn sub_of_arrow(ty: &DataType) -> Option<Base> {
    use datafusion::arrow::datatypes::TimeUnit;
    Some(match ty {
        DataType::Int32 => Base::Int4,
        DataType::Int64 => Base::Int8,
        DataType::Date32 => Base::Date,
        DataType::Timestamp(TimeUnit::Microsecond, None) => Base::Ts,
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => Base::Tstz,
        DataType::Decimal128(..) | DataType::Utf8 => Base::Num,
        _ => return None,
    })
}

/// The subtype's values of `array`, of the Arrow type strata holds them in.
fn values_of(array: &ArrayRef, sub: Base) -> datafusion::common::Result<Vec<Option<Value>>> {
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{Date32Type, Int64Type, TimeUnit, TimestampMicrosecondType};
    Ok(match sub {
        Base::Int4 | Base::Int8 => (cast(array, &DataType::Int64)?.as_primitive::<Int64Type>())
            .iter()
            .map(|v| v.map(Value::Int))
            .collect(),
        Base::Num => (cast(array, &DataType::Utf8)?.as_string::<i32>().iter())
            .map(|t| t.map(|t| Num::parse(t).map(Value::Num)).transpose())
            .collect::<Result<_, _>>()
            .map_err(refusal)?,
        Base::Date => (cast(array, &DataType::Date32)?.as_primitive::<Date32Type>())
            .iter()
            .map(|v| v.map(Value::Date))
            .collect(),
        Base::Ts | Base::Tstz => {
            let micros = match array.data_type() {
                DataType::Timestamp(TimeUnit::Microsecond, _) => array.clone(),
                _ => cast(array, &DataType::Timestamp(TimeUnit::Microsecond, None))?,
            };
            (micros.as_primitive::<TimestampMicrosecondType>().iter())
                .map(|v| v.map(Value::Ts))
                .collect()
        }
    })
}

/// `values` as an array of the subtype's Arrow type.
fn value_array(values: Vec<Option<Value>>, sub: Base) -> ArrayRef {
    use datafusion::arrow::array::{
        Date32Array, Int32Array, Int64Array, TimestampMicrosecondArray,
    };
    let int = |v: Option<Value>| match v {
        Some(Value::Int(v) | Value::Ts(v)) => Some(v),
        _ => None,
    };
    match sub {
        Base::Int4 => Arc::new(Int32Array::from_iter(
            values.into_iter().map(|v| int(v).map(|v| v as i32)),
        )),
        Base::Int8 => Arc::new(Int64Array::from_iter(values.into_iter().map(int))),
        Base::Num => Arc::new(StringArray::from_iter(values.into_iter().map(
            |v| match v {
                Some(Value::Num(n)) => Some(n.to_text()),
                _ => None,
            },
        ))),
        Base::Date => Arc::new(Date32Array::from_iter(values.into_iter().map(
            |v| match v {
                Some(Value::Date(d)) => Some(d),
                _ => None,
            },
        ))),
        Base::Ts => Arc::new(TimestampMicrosecondArray::from_iter(
            values.into_iter().map(int),
        )),
        Base::Tstz => Arc::new(
            TimestampMicrosecondArray::from_iter(values.into_iter().map(int)).with_timezone("UTC"),
        ),
    }
}

/// range_constructor3's flags: whether each bound includes its value.
fn flags(text: &str) -> Result<(bool, bool), Refusal> {
    Ok(match text {
        "[]" => (true, true),
        "[)" => (true, false),
        "(]" => (false, true),
        "()" => (false, false),
        _ => {
            return Err(Refusal::new("42601", "invalid range bound flags")
                .hint("Valid values are \"[]\", \"[)\", \"(]\", and \"()\"."));
        }
    })
}

impl OpFn {
    /// The type the arguments are of: the first marked one's; an element's Arrow type's
    /// where none is marked.
    fn sub(&self, fields: &[datafusion::arrow::datatypes::FieldRef]) -> Option<Sub> {
        if let Op::Make(sub) = self.op {
            return Some(sub);
        }
        (fields.iter().find_map(|f| crate::pgtypes::range(f))).or_else(|| match self.op {
            Op::ContainsElem => sub_of_arrow(fields.get(1)?.data_type()).map(Sub::range),
            Op::ElemContainedBy => sub_of_arrow(fields.first()?.data_type()).map(Sub::range),
            _ => None,
        })
    }

    fn takes_ranges(&self, fields: &[datafusion::arrow::datatypes::FieldRef]) -> bool {
        self.inner.is_none() || fields.iter().any(|f| crate::pgtypes::range(f).is_some())
    }

    /// The type of what it returns, of arguments of `sub`.
    fn returns(&self, sub: Sub) -> PgType {
        match self.op {
            Op::Make(sub) => PgType::Range(sub),
            Op::Multi => PgType::Range(Sub::multirange(sub.base)),
            Op::Merge => PgType::Range(Sub::range(sub.base)),
            Op::Union | Op::Intersect | Op::Minus => PgType::Range(sub),
            Op::Lower | Op::Upper => sub.subtype(),
            _ => PgType::Bool,
        }
    }
}

/// A range's or multirange's ranges: a range's own, none of an empty one.
fn ranges_in(kept: &Kept) -> Vec<Range> {
    match kept {
        Kept::Range(Range::Empty) => vec![],
        Kept::Range(r) => vec![r.clone()],
        Kept::Multi(m) => m.clone(),
    }
}

/// From the first range's lower bound to the last's upper (range_merge of a multirange), empty
/// where there is none.
fn span(ranges: &[Range]) -> Range {
    match (ranges.first(), ranges.last()) {
        (Some(Range::Bounds(l, _)), Some(Range::Bounds(_, u))) => {
            Range::Bounds(l.clone(), u.clone())
        }
        _ => Range::Empty,
    }
}

/// `op`, a predicate of two ranges or multiranges (multirangetypes.c's of a multirange: of each
/// range for containment and overlap, of the span from the first to the last for position).
fn predicate(op: Op, a: &Kept, b: &Kept, base: Base) -> bool {
    if let (Kept::Range(a), Kept::Range(b)) = (a, b) {
        return match op {
            Op::Contains => a.contains(b),
            Op::ContainedBy => b.contains(a),
            Op::Overlaps => a.overlaps(b),
            Op::Before => a.before(b),
            Op::After => a.after(b),
            Op::Overleft => a.overleft(b),
            Op::Overright => a.overright(b),
            _ => a.adjacent(b, base),
        };
    }
    let (la, lb) = (ranges_in(a), ranges_in(b));
    match op {
        Op::Contains => lb.iter().all(|r| la.iter().any(|q| q.contains(r))),
        Op::ContainedBy => la.iter().all(|r| lb.iter().any(|q| q.contains(r))),
        Op::Overlaps => la.iter().any(|x| lb.iter().any(|y| x.overlaps(y))),
        op => predicate(op, &Kept::Range(span(&la)), &Kept::Range(span(&lb)), base),
    }
}

/// `p` without what `y` covers: none, one or two ranges.
fn split_minus(p: &Range, y: &Range, base: Base) -> Result<Vec<Range>, Refusal> {
    let (Range::Bounds(pl, pu), Range::Bounds(yl, yu)) = (p, y) else {
        return Ok(vec![p.clone()]);
    };
    if !p.overlaps(y) {
        return Ok(vec![p.clone()]);
    }
    let mut out = Vec::new();
    if cmp_bounds(pl, true, yl, true).is_lt() {
        let upper = Bound {
            value: yl.value.clone(),
            inclusive: !yl.inclusive,
        };
        out.push(make(base, pl.clone(), upper)?);
    }
    if cmp_bounds(pu, false, yu, false).is_gt() {
        let lower = Bound {
            value: yu.value.clone(),
            inclusive: !yu.inclusive,
        };
        out.push(make(base, lower, pu.clone())?);
    }
    Ok(out)
}

/// `+`, `*` or `-` of two ranges (a range, refused where it would not be contiguous) or of two
/// multiranges (multirange_union, multirange_intersect, multirange_minus).
fn set_op(op: Op, a: &Kept, b: &Kept, base: Base) -> Result<Kept, Refusal> {
    if let (Kept::Range(a), Kept::Range(b)) = (a, b) {
        return Ok(Kept::Range(match op {
            Op::Union => a.union(b, base, false)?,
            Op::Merge => a.union(b, base, true)?,
            Op::Intersect => a.intersect(b, base)?,
            _ => a.minus(b, base)?,
        }));
    }
    let (la, lb) = (ranges_in(a), ranges_in(b));
    let ranges = match op {
        Op::Union => la.into_iter().chain(lb).collect(),
        Op::Intersect => {
            let mut out = Vec::new();
            for x in &la {
                for y in &lb {
                    out.push(x.intersect(y, base)?);
                }
            }
            out
        }
        _ => {
            let mut out = Vec::new();
            for x in la {
                let mut pieces = vec![x];
                for y in &lb {
                    let mut next = Vec::new();
                    for p in &pieces {
                        next.extend(split_minus(p, y, base)?);
                    }
                    pieces = next;
                }
                out.extend(pieces);
            }
            out
        }
    };
    Ok(Kept::Multi(crate::multirange::canonicalize(base, ranges)?))
}

/// The range or multirange type of `base` an unmarked text `array` is of: a multirange's text
/// begins with its brace, a range's never does.
fn unmarked(array: &ArrayRef, base: Base) -> Sub {
    let multi = datafusion::arrow::compute::cast(array, &DataType::Utf8).is_ok_and(|texts| {
        (texts.as_string::<i32>().iter())
            .flatten()
            .next()
            .is_some_and(|t| t.trim_start().starts_with('{'))
    });
    match multi {
        true => Sub::multirange(base),
        false => Sub::range(base),
    }
}

/// The ranges or multiranges of `array`, of the type `sub`.
fn kepts_of(array: &ArrayRef, sub: Sub) -> datafusion::common::Result<Vec<Option<Kept>>> {
    let texts = datafusion::arrow::compute::cast(array, &DataType::Utf8)?;
    (texts.as_string::<i32>().iter())
        .map(|t| t.map(|t| kept(sub, t)).transpose())
        .collect::<Result<_, _>>()
        .map_err(refusal)
}

/// range_constructor's of each row: `lower`, `upper` and the flags.
fn constructed(
    arrays: &[ArrayRef],
    base: Base,
    rows: usize,
) -> datafusion::common::Result<Vec<Option<Kept>>> {
    let lower = values_of(&arrays[0], base)?;
    let upper = values_of(&arrays[1], base)?;
    let flag_texts = match arrays.get(2) {
        Some(f) => Some(datafusion::arrow::compute::cast(f, &DataType::Utf8)?),
        None => None,
    };
    (0..rows)
        .map(|row| {
            let (lower_inc, upper_inc) = match &flag_texts {
                None => (true, false),
                Some(f) => {
                    let f = f.as_string::<i32>();
                    if f.is_null(row) {
                        return Err(Refusal::new(
                            "22000",
                            "range constructor flags argument must not be null",
                        ));
                    }
                    flags(f.value(row))?
                }
            };
            let range = make(
                base,
                Bound {
                    value: lower[row].clone(),
                    inclusive: lower_inc,
                },
                Bound {
                    value: upper[row].clone(),
                    inclusive: upper_inc,
                },
            )?;
            Ok(Some(Kept::Range(range)))
        })
        .collect::<Result<_, _>>()
        .map_err(refusal)
}

/// A multirange type's constructor of its ranges, the arguments' or a VARIADIC array's.
fn multi_constructed(
    arrays: &[ArrayRef],
    base: Base,
    rows: usize,
) -> datafusion::common::Result<Vec<Option<Kept>>> {
    let range = Sub::range(base);
    let mut columns: Vec<Vec<Option<Vec<Option<Kept>>>>> = Vec::new();
    for array in arrays {
        columns.push(match array.data_type() {
            DataType::List(_) => {
                let list = array.as_list::<i32>();
                (0..rows)
                    .map(|row| {
                        (!list.is_null(row))
                            .then(|| kepts_of(&list.value(row), range))
                            .transpose()
                    })
                    .collect::<datafusion::common::Result<_>>()?
            }
            // A NULL range is a NULL multirange of the constructor of one range, which is strict;
            // of several, a member of the VARIADIC array.
            _ => kepts_of(array, range)?
                .into_iter()
                .map(|k| match (k, arrays.len()) {
                    (None, 1) => None,
                    (k, _) => Some(vec![k]),
                })
                .collect(),
        });
    }
    (0..rows)
        .map(|row| {
            let mut ranges = Vec::new();
            for column in &columns {
                let Some(members) = &column[row] else {
                    return Ok(None);
                };
                for member in members {
                    let Some(member) = member else {
                        return Err(Refusal::new(
                            "22004",
                            "multirange values cannot contain null members",
                        ));
                    };
                    ranges.extend(ranges_in(member));
                }
            }
            Ok(Some(Kept::Multi(crate::multirange::canonicalize(
                base, ranges,
            )?)))
        })
        .collect::<Result<_, _>>()
        .map_err(refusal)
}

impl datafusion::logical_expr::ScalarUDFImpl for OpFn {
    fn name(&self) -> &str {
        self.op.name()
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> datafusion::common::Result<Vec<DataType>> {
        Ok(types.to_vec())
    }

    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        datafusion::common::internal_err!("{} returns by its arguments' fields", self.name())
    }

    fn return_field_from_args(
        &self,
        args: datafusion::logical_expr::ReturnFieldArgs,
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::FieldRef> {
        if !self.takes_ranges(args.arg_fields) {
            return self
                .inner
                .as_ref()
                .expect("an inner")
                .return_field_from_args(args);
        }
        let Some(sub) = self.sub(args.arg_fields) else {
            return datafusion::common::plan_err!("{} takes a range", self.name());
        };
        Ok(Arc::new(self.returns(sub).field(self.name(), true)))
    }

    fn invoke_with_args(
        &self,
        args: datafusion::logical_expr::ScalarFunctionArgs,
    ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
        use datafusion::arrow::array::BooleanArray;
        use datafusion::logical_expr::ColumnarValue;
        if !self.takes_ranges(&args.arg_fields) {
            return self
                .inner
                .as_ref()
                .expect("an inner")
                .invoke_with_args(args);
        }
        let Some(sub) = self.sub(&args.arg_fields) else {
            return datafusion::common::exec_err!("{} takes a range", self.name());
        };
        let base = sub.base;
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let arrays = (args.args.iter())
            .map(|a| a.to_array(rows))
            .collect::<datafusion::common::Result<Vec<_>>>()?;
        // Each argument of its own type: a range beside a multirange. A leaf worker's constant
        // arrives without its mark (geo_ops.rs GeoFn::proc), its text tells which.
        let kepts = |i: usize| {
            let own = crate::pgtypes::range(&args.arg_fields[i])
                .unwrap_or_else(|| unmarked(&arrays[i], base));
            kepts_of(&arrays[i], own)
        };
        let texts = |values: Vec<Option<Kept>>| -> ArrayRef {
            Arc::new(StringArray::from_iter(
                values
                    .into_iter()
                    .map(|k| k.map(|k| k.text(base, &Style::stored()))),
            ))
        };
        let output: ArrayRef = match self.op {
            Op::Make(made) if made.multi => texts(multi_constructed(&arrays, base, rows)?),
            Op::Make(_) => texts(constructed(&arrays, base, rows)?),
            Op::Multi => texts(
                kepts(0)?
                    .into_iter()
                    .map(|k| k.map(|k| Kept::Multi(ranges_in(&k))))
                    .collect(),
            ),
            Op::ContainsElem | Op::ElemContainedBy => {
                let (r, v) = match self.op {
                    Op::ContainsElem => (0, 1),
                    _ => (1, 0),
                };
                let ranges = kepts(r)?;
                let values = values_of(&arrays[v], base)?;
                Arc::new(BooleanArray::from_iter(ranges.iter().zip(&values).map(
                    |(r, v)| match (r, v) {
                        (Some(r), Some(v)) => Some(ranges_in(r).iter().any(|r| r.contains_elem(v))),
                        _ => None,
                    },
                )))
            }
            Op::Merge if arrays.len() == 1 => texts(
                kepts(0)?
                    .into_iter()
                    .map(|k| k.map(|k| Kept::Range(span(&ranges_in(&k)))))
                    .collect(),
            ),
            Op::Lower
            | Op::Upper
            | Op::IsEmpty
            | Op::LowerInc
            | Op::UpperInc
            | Op::LowerInf
            | Op::UpperInf => {
                // Of a multirange, its first range's lower bound and its last's upper.
                let ranges: Vec<Option<Range>> = (kepts(0)?.into_iter())
                    .map(|k| k.map(|k| span(&ranges_in(&k))))
                    .collect();
                let lower = matches!(self.op, Op::Lower | Op::LowerInc | Op::LowerInf);
                let bound = |r: &Range| match r {
                    Range::Empty => None,
                    Range::Bounds(l, u) => Some(if lower { l.clone() } else { u.clone() }),
                };
                match self.op {
                    Op::Lower | Op::Upper => value_array(
                        (ranges.iter())
                            .map(|r| r.as_ref().and_then(bound).and_then(|b| b.value))
                            .collect(),
                        base,
                    ),
                    op => Arc::new(BooleanArray::from_iter(ranges.iter().map(|r| {
                        let r = r.as_ref()?;
                        Some(match (op, bound(r)) {
                            (Op::IsEmpty, _) => *r == Range::Empty,
                            (_, None) => false,
                            (Op::LowerInc | Op::UpperInc, Some(b)) => b.inclusive,
                            (_, Some(b)) => b.value.is_none(),
                        })
                    }))),
                }
            }
            op => {
                let (left, right) = (kepts(0)?, kepts(1)?);
                let pairs = left.iter().zip(&right);
                match op {
                    Op::Union | Op::Intersect | Op::Minus | Op::Merge => texts(
                        pairs
                            .map(|(a, b)| match (a, b) {
                                (Some(a), Some(b)) => set_op(op, a, b, base).map(Some),
                                _ => Ok(None),
                            })
                            .collect::<Result<_, Refusal>>()
                            .map_err(refusal)?,
                    ),
                    op => {
                        Arc::new(BooleanArray::from_iter(pairs.map(|(a, b)| {
                            Some(predicate(op, a.as_ref()?, b.as_ref()?, base))
                        })))
                    }
                }
            }
        };
        Ok(match scalar {
            true => {
                ColumnarValue::Scalar(datafusion::common::ScalarValue::try_from_array(&output, 0)?)
            }
            false => ColumnarValue::Array(output),
        })
    }
}

/// An operand of a range's operator, as Postgres's operator resolution reads it.
#[derive(Clone, PartialEq)]
enum Side {
    Range(Sub),
    /// A string literal, NULL or a parameter of no type: of the type the operator takes.
    Unknown,
    Other(Option<Type>),
}

fn side(e: &datafusion::logical_expr::Expr, schema: &datafusion::common::DFSchema) -> Side {
    use crate::resolution::Arg;
    match crate::resolution::declared_arg(e, schema) {
        Arg::Typed(ty) => match Sub::of_wire(&ty) {
            Some(sub) => Side::Range(sub),
            None => Side::Other(Some(ty)),
        },
        Arg::Unknown | Arg::Untyped => Side::Unknown,
    }
}

/// `e` marked as of `sub`, an unknown read as one.
fn as_range(
    e: datafusion::logical_expr::Expr,
    side: &Side,
    sub: Sub,
) -> datafusion::logical_expr::Expr {
    use datafusion::logical_expr::{Expr, expr::Cast};
    // Marked: a cast's field is its operand's, without the mark of its type (cast_output_field),
    // which the function reads its range type by.
    match side {
        Side::Unknown => crate::pgtypes::typed(
            Expr::Cast(Cast {
                expr: Box::new(e),
                field: Arc::new(PgType::Range(sub).field("", true)),
            }),
            sub.name(),
        ),
        _ => crate::pgtypes::typed(e, sub.name()),
    }
}

/// The binary operators of ranges and multiranges, where an operand is one, as Postgres resolves
/// them: an unknown beside one read as of its type (binary_oper_exact); an element of `@>` and
/// `<@` of the subtype exactly, as anyelement and anyrange must agree; a range beside a
/// multirange of its subtype for the predicates, which Postgres has of each pair, but not for
/// `+`, `*` and `-`.
#[derive(Debug)]
struct Operators;

impl datafusion::logical_expr::planner::ExprPlanner for Operators {
    fn plan_binary_op(
        &self,
        expr: datafusion::logical_expr::planner::RawBinaryExpr,
        schema: &datafusion::common::DFSchema,
    ) -> datafusion::common::Result<
        datafusion::logical_expr::planner::PlannerResult<
            datafusion::logical_expr::planner::RawBinaryExpr,
        >,
    > {
        use datafusion::logical_expr::planner::PlannerResult;
        let symbol = expr.op.to_string();
        let Some(op) = Op::of_ranges(&symbol) else {
            return Ok(PlannerResult::Original(expr));
        };
        let (l, r) = (side(&expr.left, schema), side(&expr.right, schema));
        let ((Side::Range(sub), _) | (_, Side::Range(sub))) = (&l, &r) else {
            let subtype = |s: &Side| match s {
                Side::Other(Some(ty)) if Base::ALL.iter().any(|b| b.subtype().wire() == *ty) => {
                    Some(crate::pgcatalog::type_display(ty))
                }
                _ => None,
            };
            let not_unique = match (op, &l, &r) {
                (
                    Op::Overlaps
                    | Op::Contains
                    | Op::ContainedBy
                    | Op::Overleft
                    | Op::Overright
                    | Op::Adjacent,
                    Side::Unknown,
                    Side::Unknown,
                ) => Some(("unknown".to_owned(), "unknown".to_owned())),
                (Op::Contains, Side::Unknown, e) => subtype(e).map(|e| ("unknown".to_owned(), e)),
                (Op::ContainedBy, e, Side::Unknown) => {
                    subtype(e).map(|e| (e, "unknown".to_owned()))
                }
                _ => None,
            };
            return match not_unique {
                Some((l, r)) => Err(crate::resolution::not_unique_operator(&l, &symbol, &r)),
                None => Ok(PlannerResult::Original(expr)),
            };
        };
        let sub = *sub;
        // Each operand's type: its own, an unknown's the other's.
        let (ls, rs) = match (&l, &r) {
            (Side::Range(a), Side::Range(b)) => (*a, *b),
            (Side::Range(a), _) => (*a, *a),
            (_, Side::Range(b)) => (*b, *b),
            _ => (sub, sub),
        };
        let element =
            |s: &Side| matches!(s, Side::Other(Some(ty)) if ty.oid() == sub.subtype_oid());
        let ranged = |s: &Side| match s {
            Side::Unknown => true,
            Side::Range(t) => t.base == sub.base,
            Side::Other(_) => false,
        };
        let set = matches!(op, Op::Union | Op::Intersect | Op::Minus);
        let (left, right) = (expr.left.clone(), expr.right.clone());
        let planned = match (op, &l, &r) {
            (Op::Contains, Side::Range(_), e) if element(e) => {
                op_call(Op::ContainsElem, vec![as_range(left, &l, ls), right])
            }
            (Op::ContainedBy, e, Side::Range(_)) if element(e) => {
                op_call(Op::ElemContainedBy, vec![left, as_range(right, &r, rs)])
            }
            (op, a, b) if ranged(a) && ranged(b) && (!set || ls == rs) => {
                op_call(op, vec![as_range(left, a, ls), as_range(right, b, rs)])
            }
            _ => {
                return Err(crate::resolution::no_such_operator_named(
                    &expr.left,
                    &symbol,
                    &expr.right,
                    schema,
                ));
            }
        };
        Ok(PlannerResult::Planned(planned))
    }
}

/// range_agg (the union of the ranges or multiranges, a multirange) and range_intersect_agg
/// (their intersection, of the input's type), NULLs left out; NULL of no rows.
#[derive(Debug, PartialEq, Eq, Hash)]
struct RangeAgg {
    intersect: bool,
    signature: datafusion::logical_expr::Signature,
}

impl RangeAgg {
    fn result(&self, input: Sub) -> Sub {
        match self.intersect {
            true => input,
            false => Sub::multirange(input.base),
        }
    }
}

impl datafusion::logical_expr::AggregateUDFImpl for RangeAgg {
    fn name(&self) -> &str {
        match self.intersect {
            true => "range_intersect_agg",
            false => "range_agg",
        }
    }

    fn signature(&self) -> &datafusion::logical_expr::Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> datafusion::common::Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field(
        &self,
        fields: &[datafusion::arrow::datatypes::FieldRef],
    ) -> datafusion::common::Result<datafusion::arrow::datatypes::FieldRef> {
        let Some(input) = fields.first().and_then(|f| crate::pgtypes::range(f)) else {
            return datafusion::common::plan_err!("{} takes a range or a multirange", self.name());
        };
        Ok(Arc::new(
            PgType::Range(self.result(input)).field(self.name(), true),
        ))
    }

    fn accumulator(
        &self,
        args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> datafusion::common::Result<Box<dyn datafusion::logical_expr::Accumulator>> {
        let (Some(input), Some(result)) = (
            args.expr_fields
                .first()
                .and_then(|f| crate::pgtypes::range(f)),
            crate::pgtypes::range(&args.return_field),
        ) else {
            return datafusion::common::internal_err!("{} takes a range", self.name());
        };
        Ok(Box::new(RangeAccumulator {
            intersect: self.intersect,
            input,
            result,
            ranges: None,
        }))
    }

    fn state_fields(
        &self,
        args: datafusion::logical_expr::function::StateFieldsArgs,
    ) -> datafusion::common::Result<Vec<datafusion::arrow::datatypes::FieldRef>> {
        Ok(vec![Arc::new(
            args.return_field
                .as_ref()
                .clone()
                .with_name(format!("{}[state]", args.name)),
        )])
    }
}

#[derive(Debug)]
struct RangeAccumulator {
    intersect: bool,
    /// The type of the values updates read; merges read the result's.
    input: Sub,
    result: Sub,
    /// The ranges so far (the union's, canonicalized when read; the intersection's, a range's
    /// one or none); None before any value.
    ranges: Option<Vec<Range>>,
}

impl RangeAccumulator {
    fn add(&mut self, array: &ArrayRef, sub: Sub) -> datafusion::common::Result<()> {
        let base = self.result.base;
        for value in kepts_of(array, sub)?.into_iter().flatten() {
            let value = ranges_in(&value);
            self.ranges = Some(match (self.ranges.take(), self.intersect) {
                (None, _) => value,
                (Some(mut ranges), false) => {
                    ranges.extend(value);
                    ranges
                }
                (Some(ranges), true) => {
                    let (a, b) = match self.result.multi {
                        true => (Kept::Multi(ranges), Kept::Multi(value)),
                        false => (Kept::Range(span(&ranges)), Kept::Range(span(&value))),
                    };
                    ranges_in(&set_op(Op::Intersect, &a, &b, base).map_err(refusal)?)
                }
            });
        }
        Ok(())
    }

    fn value(&self) -> datafusion::common::Result<datafusion::common::ScalarValue> {
        let base = self.result.base;
        let Some(ranges) = &self.ranges else {
            return Ok(datafusion::common::ScalarValue::Utf8(None));
        };
        let kept = match self.result.multi {
            true => {
                Kept::Multi(crate::multirange::canonicalize(base, ranges.clone()).map_err(refusal)?)
            }
            false => Kept::Range(span(ranges)),
        };
        Ok(datafusion::common::ScalarValue::Utf8(Some(
            kept.text(base, &Style::stored()),
        )))
    }
}

impl datafusion::logical_expr::Accumulator for RangeAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> datafusion::common::Result<()> {
        self.add(&values[0], self.input)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> datafusion::common::Result<()> {
        self.add(&states[0], self.result)
    }

    fn state(&mut self) -> datafusion::common::Result<Vec<datafusion::common::ScalarValue>> {
        Ok(vec![self.value()?])
    }

    fn evaluate(&mut self) -> datafusion::common::Result<datafusion::common::ScalarValue> {
        self.value()
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + self
                .ranges
                .as_ref()
                .map_or(0, |r| r.len() * size_of::<Range>())
    }
}

/// `e` without DISTINCT where it is range_agg's or range_intersect_agg's, which a value repeated
/// leaves as they are: DISTINCT of a range is by its key (tsfns.rs), which would stand in the
/// value's place.
pub fn without_distinct(e: datafusion::logical_expr::Expr) -> datafusion::logical_expr::Expr {
    use datafusion::logical_expr::Expr;
    use datafusion::logical_expr::expr::{AggregateFunction, Alias};
    match e {
        Expr::AggregateFunction(mut f)
            if f.params.distinct
                && matches!(f.func.name(), "range_agg" | "range_intersect_agg") =>
        {
            // Under its name as written, which the plan above reads it by.
            let name = Expr::AggregateFunction(f.clone()).schema_name().to_string();
            f.params.distinct = false;
            Expr::AggregateFunction(AggregateFunction { ..f }).alias(name)
        }
        Expr::Alias(Alias {
            expr,
            relation,
            name,
            metadata,
        }) => Expr::Alias(Alias {
            expr: Box::new(without_distinct(*expr)),
            relation,
            name,
            metadata,
        }),
        e => e,
    }
}

/// Registers the operators' planner: before the others', whose `<<`, `>>`, `&&`, `+`, `-` and
/// `*` would take a range's text as theirs.
pub fn install_operators(ctx: &datafusion::prelude::SessionContext) -> anyhow::Result<()> {
    use datafusion::execution::FunctionRegistry;
    ctx.state_ref()
        .write()
        .register_expr_planner(Arc::new(Operators))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn c(sub: Base, text: &str) -> String {
        match canonical(Sub::range(sub), text, &Context::default()) {
            Ok(t) => t,
            Err(e) => format!("{} {}", e.code, e),
        }
    }

    fn r(sub: Base, text: &str) -> Range {
        of_stored(sub, text).expect("a range")
    }

    #[test]
    fn operators_answer_as_postgres_does() {
        let a = r(Base::Int4, "[1,5)");
        assert!(a.contains(&r(Base::Int4, "[2,3)")));
        assert!(a.contains(&Range::Empty));
        assert!(!Range::Empty.contains(&a));
        assert!(a.contains_elem(&Value::Int(4)));
        assert!(!a.contains_elem(&Value::Int(5)));
        assert!(a.overlaps(&r(Base::Int4, "[3,7)")));
        assert!(!a.overlaps(&r(Base::Int4, "[5,7)")));
        assert!(a.before(&r(Base::Int4, "[5,7)")));
        assert!(!a.after(&r(Base::Int4, "[5,7)")));
        assert!(!a.overleft(&r(Base::Int4, "[3,4)")));
        assert!(a.overright(&r(Base::Int4, "[0,1)")));
        assert!(a.adjacent(&r(Base::Int4, "[5,7)"), Base::Int4));
        assert!(!a.adjacent(&r(Base::Int4, "[6,7)"), Base::Int4));
        let n = |t| r(Base::Num, t);
        assert!(n("[1,3]").adjacent(&n("(3,5)"), Base::Num));
        assert!(!n("[1,3)").adjacent(&n("(3,5)"), Base::Num));
        let text = |result: Result<Range, Refusal>| match result {
            Ok(range) => range.stored(Base::Int4),
            Err(e) => format!("{} {}", e.code, e),
        };
        assert_eq!(
            text(a.union(&r(Base::Int4, "[3,7)"), Base::Int4, false)),
            "[1,7)"
        );
        assert_eq!(
            text(a.union(&r(Base::Int4, "[6,7)"), Base::Int4, false)),
            "22000 result of range union would not be contiguous"
        );
        assert_eq!(
            text(a.union(&r(Base::Int4, "[7,9)"), Base::Int4, true)),
            "[1,9)"
        );
        assert_eq!(
            text(a.intersect(&r(Base::Int4, "[3,7)"), Base::Int4)),
            "[3,5)"
        );
        assert_eq!(text(a.minus(&r(Base::Int4, "[3,7)"), Base::Int4)), "[1,3)");
        assert_eq!(text(a.minus(&r(Base::Int4, "(,2)"), Base::Int4)), "[2,5)");
        assert_eq!(
            text(a.minus(&r(Base::Int4, "[2,3)"), Base::Int4)),
            "22000 result of range difference would not be contiguous"
        );
    }

    #[test]
    fn discrete_ranges_are_written_half_open() {
        assert_eq!(c(Base::Int4, "[1,5]"), "[1,6)");
        assert_eq!(c(Base::Int4, "(1,5)"), "[2,5)");
        assert_eq!(c(Base::Int4, "(1,2)"), "empty");
        assert_eq!(c(Base::Int4, "[,5]"), "(,6)");
        assert_eq!(c(Base::Int4, " EMPTY "), "empty");
        assert_eq!(c(Base::Int4, "[ 1 , 5 ]"), "[1,6)");
        assert_eq!(
            c(Base::Date, "[2020-01-01,2020-01-05]"),
            "[2020-01-01,2020-01-06)"
        );
        assert_eq!(
            c(Base::Date, "(2020-01-01,infinity]"),
            "[2020-01-02,infinity]"
        );
    }

    #[test]
    fn continuous_ranges_keep_their_bounds() {
        assert_eq!(c(Base::Num, "[1.50,2.0]"), "[1.50,2.0]");
        assert_eq!(c(Base::Num, "(1.5,1.5)"), "empty");
        assert_eq!(c(Base::Num, "[1.5,1.5]"), "[1.5,1.5]");
        assert_eq!(
            c(Base::Ts, "[2020-01-01 10:00, 2020-01-02)"),
            "[\"2020-01-01 10:00:00\",\"2020-01-02 00:00:00\")"
        );
        assert_eq!(
            c(Base::Tstz, "[2020-01-01 10:00+02,)"),
            "[\"2020-01-01 08:00:00+00\",)"
        );
    }

    #[test]
    fn malformed_literals_are_refused_as_postgres_refuses_them() {
        assert!(c(Base::Int4, "[2,1]").starts_with("22000"));
        assert!(c(Base::Int4, "[1,2").contains("22P02"));
        assert!(c(Base::Int4, "[1,2147483647]").starts_with("22003"));
        assert_eq!(c(Base::Int4, "[1,\"2147483647\")"), "[1,2147483647)");
        assert_eq!(c(Base::Int4, "[1,\\2)"), "[1,2)");
    }

    #[test]
    fn keys_order_as_range_cmp() {
        let ranges = ["empty", "(,2)", "[1,2)", "[1,3)", "[1,)", "[3,4)"];
        for a in ranges {
            for b in ranges {
                let (x, y) = (
                    of_stored(Base::Int4, a).unwrap(),
                    of_stored(Base::Int4, b).unwrap(),
                );
                assert_eq!(x.key().cmp(&y.key()), x.compare(&y), "{a} {b}");
            }
        }
        let nums = [
            "[1,2]",
            "(1,2]",
            "(1,2)",
            "[1,2)",
            "[1,)",
            "(,1]",
            "[1.0,2.00]",
        ];
        for a in nums {
            for b in nums {
                let (x, y) = (
                    of_stored(Base::Num, a).unwrap(),
                    of_stored(Base::Num, b).unwrap(),
                );
                assert_eq!(x.key().cmp(&y.key()), x.compare(&y), "{a} {b}");
            }
        }
    }

    #[test]
    fn send_and_recv_are_inverse() {
        for (sub, text) in [
            (Base::Int4, "[1,6)"),
            (Base::Int8, "(,6)"),
            (Base::Num, "[1.50,)"),
            (Base::Date, "[2020-01-01,infinity)"),
            (Base::Tstz, "[\"2020-01-01 08:00:00+00\",)"),
            (Base::Int4, "empty"),
        ] {
            let r = of_stored(sub, text).unwrap();
            assert_eq!(recv_range(sub, &r.send(sub)).unwrap(), r, "{text}");
        }
    }
}
