use std::error::Error;
use std::fmt;
#[cfg(feature = "pg-type-chrono")]
use std::time::SystemTime;

use bytes::{BufMut, BytesMut};
#[cfg(feature = "pg-type-chrono")]
use chrono::offset::Utc;
#[cfg(feature = "pg-type-chrono")]
use chrono::{DateTime, Duration, NaiveDate, NaiveDateTime, NaiveTime, Offset, TimeZone};
use lazy_regex::{Lazy, Regex, lazy_regex};
use pg_interval::Interval;
#[cfg(feature = "pg-type-serde-json")]
use postgres_types::Json;
use postgres_types::{IsNull, Type};
#[cfg(feature = "pg-type-rust-decimal")]
use rust_decimal::Decimal;
#[cfg(feature = "pg-type-serde-json")]
use serde::Serialize;
#[cfg(feature = "pg-type-serde-json")]
use serde_json::Value;

use crate::types::format::FormatOptions;
use crate::types::format::bytea_output::ByteaOutput;
use crate::types::format::float_digits::ExtraFloatDigits;
use crate::types::format::interval_style::IntervalStyle;

/// Regex to check if an array element needs quoting.
pub static QUOTE_CHECK: Lazy<Regex> = lazy_regex!(r#"^$|["{},\\ \t\n\r\x0B\x0C]|^null$"#i);
/// Regex to escape special characters in quoted array elements.
pub static QUOTE_ESCAPE: Lazy<Regex> = lazy_regex!(r#"(["\\])"#);

/// Trait for serializing Rust types to PostgreSQL text format.
pub trait ToSqlText: fmt::Debug {
    /// Converts value to text format of Postgres type.
    ///
    /// This trait is modelled after `ToSql` from postgres-types, which is
    /// for binary encoding.
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>>
    where
        Self: Sized;
}

impl<T> ToSqlText for &T
where
    T: ToSqlText,
{
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        (*self).to_sql_text(ty, out, format_options)
    }
}

impl<T: ToSqlText> ToSqlText for Option<T> {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        match *self {
            Some(ref val) => val.to_sql_text(ty, out, format_options),
            None => Ok(IsNull::Yes),
        }
    }
}

impl ToSqlText for bool {
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
        _format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        if *self {
            out.put_slice(b"t");
        } else {
            out.put_slice(b"f");
        }
        Ok(IsNull::No)
    }
}

impl ToSqlText for String {
    fn to_sql_text(
        &self,
        ty: &Type,
        w: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        <&str as ToSqlText>::to_sql_text(&&**self, ty, w, format_options)
    }
}

impl ToSqlText for &str {
    fn to_sql_text(
        &self,
        ty: &Type,
        w: &mut BytesMut,
        _format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        // strata: an array's elements are quoted where the array is written (`&[T]`), whatever
        // their type: Postgres quotes `{"2024-01-02 03:04:05"}` too.
        let _ = ty;
        w.put_slice(self.as_bytes());

        Ok(IsNull::No)
    }
}

macro_rules! impl_to_sql_text {
    ($t:ty) => {
        impl ToSqlText for $t {
            fn to_sql_text(
                &self,
                _ty: &Type,
                w: &mut BytesMut,
                _format_options: &FormatOptions,
            ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
                use std::fmt::Write;
                write!(w, "{}", self)?;
                Ok(IsNull::No)
            }
        }
    };
}

impl_to_sql_text!(i8);
impl_to_sql_text!(i16);
impl_to_sql_text!(i32);
impl_to_sql_text!(i64);
impl_to_sql_text!(u32);
impl_to_sql_text!(char);

impl ToSqlText for f32 {
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        let extra_float_digits = ExtraFloatDigits(format_options.extra_float_digits);
        out.put_slice(extra_float_digits.format_f32(*self).as_bytes());
        Ok(IsNull::No)
    }
}

impl ToSqlText for f64 {
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        let extra_float_digits = ExtraFloatDigits(format_options.extra_float_digits);
        out.put_slice(extra_float_digits.format_f64(*self).as_bytes());
        Ok(IsNull::No)
    }
}

impl ToSqlText for &[u8] {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        let bytea_output =
            ByteaOutput::try_from(format_options.bytea_output.as_str()).map_err(Box::new)?;

        // strata: quoted, in an array, where the array is written (`&[T]`).
        let _ = ty;
        match bytea_output {
            ByteaOutput::Hex => {
                out.put_slice(b"\\x");
                out.put_slice(hex::encode(self).as_bytes());
            }
            ByteaOutput::Escape => {
                self.iter().for_each(|b| match b {
                    0..=31 | 127..=255 => {
                        out.put_slice(b"\\");
                        out.put_slice(format!("{b:03o}").as_bytes());
                    }
                    92 => out.put_slice(b"\\\\"),
                    32..=126 => out.put_u8(*b),
                });
            }
        }

        Ok(IsNull::No)
    }
}

impl ToSqlText for Vec<u8> {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        <&[u8] as ToSqlText>::to_sql_text(&&**self, ty, out, format_options)
    }
}

impl<const N: usize> ToSqlText for [u8; N] {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        <&[u8] as ToSqlText>::to_sql_text(&&self[..], ty, out, format_options)
    }
}

#[cfg(feature = "pg-type-chrono")]
impl ToSqlText for SystemTime {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        let datetime: DateTime<Utc> = DateTime::<Utc>::from(*self);
        datetime.to_sql_text(ty, out, format_options)
    }
}

#[cfg(feature = "pg-type-chrono")]
impl<Tz: TimeZone> ToSqlText for DateTime<Tz>
where
    Tz::Offset: std::fmt::Display,
{
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        use crate::types::format::date_style::DateStyle;
        use std::fmt::Write;

        let date_style = DateStyle::new(&format_options.date_style);
        if date_style.is_iso() {
            match *ty {
                Type::TIMESTAMP | Type::TIMESTAMP_ARRAY => {
                    iso_date_time(out, &self.naive_local(), None);
                    return Ok(IsNull::No);
                }
                Type::TIMESTAMPTZ | Type::TIMESTAMPTZ_ARRAY => {
                    let offset = self.offset().fix().local_minus_utc();
                    iso_date_time(out, &self.naive_local(), Some(offset));
                    return Ok(IsNull::No);
                }
                _ => {}
            }
        }

        match *ty {
            Type::TIMESTAMP | Type::TIMESTAMP_ARRAY => {
                styled_date_time(out, &self.naive_local(), &date_style, None);
                return Ok(IsNull::No);
            }
            Type::TIMESTAMPTZ | Type::TIMESTAMPTZ_ARRAY => {
                let zone = zone_abbreviation(self, &format_options.time_zone);
                styled_date_time(out, &self.naive_local(), &date_style, Some(&zone));
                return Ok(IsNull::No);
            }
            _ => {}
        }
        let fmt = match *ty {
            Type::DATE | Type::DATE_ARRAY => date_style.date_format_str(),
            Type::TIME | Type::TIME_ARRAY => "%H:%M:%S%.6f",
            Type::TIMETZ | Type::TIMETZ_ARRAY => date_style.time_tz_format_str(),
            _ => Err(Box::new(postgres_types::WrongType::new::<DateTime<Tz>>(
                ty.clone(),
            )))?,
        };
        write!(out, "{}", self.format(fmt))?;
        Ok(IsNull::No)
    }
}

#[cfg(feature = "pg-type-chrono")]
impl ToSqlText for NaiveDateTime {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        use crate::types::format::date_style::DateStyle;
        use std::fmt::Write;

        let date_style = DateStyle::new(&format_options.date_style);
        if matches!(*ty, Type::TIMESTAMP | Type::TIMESTAMP_ARRAY) {
            match date_style.is_iso() {
                true => iso_date_time(out, self, None),
                false => styled_date_time(out, self, &date_style, None),
            }
            return Ok(IsNull::No);
        }

        let fmt = match *ty {
            Type::DATE | Type::DATE_ARRAY => date_style.date_format_str(),
            Type::TIME | Type::TIME_ARRAY => "%H:%M:%S%.6f",
            _ => Err(Box::new(postgres_types::WrongType::new::<NaiveDateTime>(
                ty.clone(),
            )))?,
        };
        write!(out, "{}", self.format(fmt))?;
        Ok(IsNull::No)
    }
}

#[cfg(feature = "pg-type-chrono")]
impl ToSqlText for NaiveDate {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        use crate::types::format::date_style::DateStyle;
        use std::fmt::Write;

        if !matches!(*ty, Type::DATE | Type::DATE_ARRAY) {
            return Err(Box::new(postgres_types::WrongType::new::<NaiveDate>(
                ty.clone(),
            )));
        }

        let date_style = DateStyle::new(&format_options.date_style);
        if date_style.is_iso() {
            let bc = iso_date(out, self);
            if bc {
                out.put_slice(b" BC");
            }
            return Ok(IsNull::No);
        }
        // strata: EncodeDateOnly's other styles, a year before 1 written as its BC year with
        // ` BC` (chrono's `%Y` writes 44 BC as -0043).
        use crate::types::format::date_style::DateStyleDisplayStyle;
        use chrono::Datelike;
        let year = self.year();
        let shown = if year > 0 { year } else { 1 - year };
        let (month, day) = (self.month(), self.day());
        let (first, second) = match date_style.day_first() {
            true => (day, month),
            false => (month, day),
        };
        match date_style.style() {
            DateStyleDisplayStyle::SQL => write!(out, "{first:02}/{second:02}/{shown:04}")?,
            DateStyleDisplayStyle::German => write!(out, "{day:02}.{month:02}.{shown:04}")?,
            _ => write!(out, "{first:02}-{second:02}-{shown:04}")?,
        }
        if year <= 0 {
            out.put_slice(b" BC");
        }
        Ok(IsNull::No)
    }
}

/// strata: Postgres' ISO spelling of the date part, `0044-03-15`. Returns whether the year is BC,
/// which Postgres writes as a suffix after the whole value; chrono's `%Y` writes year 0 (1 BC) as
/// `0000` and years past 9999 as `+10000`.
#[cfg(feature = "pg-type-chrono")]
fn iso_date(out: &mut BytesMut, date: &NaiveDate) -> bool {
    use chrono::Datelike;
    use std::fmt::Write;

    let year = date.year();
    let (shown, bc) = if year <= 0 {
        (1 - year, true)
    } else {
        (year, false)
    };
    let _ = write!(out, "{shown:04}-{:02}-{:02}", date.month(), date.day());
    bc
}

/// strata: Postgres' ISO spelling of a timestamp: fractional seconds only when there are any,
/// without trailing zeros (`10:20:00.5`, not `10:20:00.500000`), then the offset of a
/// timestamptz as `+08`, `+05:30` or `+05:21:10`, then ` BC`.
#[cfg(feature = "pg-type-chrono")]
fn iso_date_time(out: &mut BytesMut, value: &NaiveDateTime, offset: Option<i32>) {
    use std::fmt::Write;

    let bc = iso_date(out, &value.date());
    out.put_u8(b' ');
    iso_time(out, &value.time());
    if let Some(offset) = offset {
        let sign = if offset < 0 { '-' } else { '+' };
        let offset = offset.unsigned_abs();
        let _ = write!(out, "{sign}{:02}", offset / 3600);
        let (minutes, seconds) = (offset / 60 % 60, offset % 60);
        if minutes != 0 || seconds != 0 {
            let _ = write!(out, ":{minutes:02}");
        }
        if seconds != 0 {
            let _ = write!(out, ":{seconds:02}");
        }
    }
    if bc {
        out.put_slice(b" BC");
    }
}

/// strata: a timestamp in the SQL, Postgres or German DateStyle, as Postgres's EncodeDateTime
/// writes it: `01/02/2024 04:00:00.5 CST`, `Tue Jan 02 04:00:00 2024 CST`, the fraction trimmed
/// and the zone's abbreviation after a timestamptz.
#[cfg(feature = "pg-type-chrono")]
fn styled_date_time(
    out: &mut BytesMut,
    value: &NaiveDateTime,
    date_style: &crate::types::format::date_style::DateStyle,
    zone: Option<&str>,
) {
    use crate::types::format::date_style::DateStyleDisplayStyle;
    use std::fmt::Write;

    let date = value.date();
    let day_first = date_style.day_first();
    match date_style.style() {
        DateStyleDisplayStyle::Postgres => {
            let fmt = if day_first { "%a %d %b " } else { "%a %b %d " };
            let _ = write!(out, "{}", date.format(fmt));
            iso_time(out, &value.time());
            let _ = write!(out, " {}", date.format("%Y"));
        }
        style => {
            let fmt = match (style, day_first) {
                (DateStyleDisplayStyle::German, _) => "%d.%m.%Y ",
                (_, true) => "%d/%m/%Y ",
                (_, false) => "%m/%d/%Y ",
            };
            let _ = write!(out, "{}", date.format(fmt));
            iso_time(out, &value.time());
        }
    }
    if let Some(zone) = zone {
        let _ = write!(out, " {zone}");
    }
}

/// strata: the abbreviation `zone` (the session's TimeZone) gives `value`'s instant, as Postgres
/// prints it (`CST`, `+08`); its offset when the zone is not a name the zone database has.
#[cfg(feature = "pg-type-chrono")]
fn zone_abbreviation<Tz: TimeZone>(value: &DateTime<Tz>, zone: &str) -> String {
    match zone.parse::<chrono_tz::Tz>() {
        Ok(zone) => value.with_timezone(&zone).format("%Z").to_string(),
        Err(_) => value.fixed_offset().format("%:z").to_string(),
    }
}

/// strata: `10:20:00`, `10:20:00.5`, `10:20:00.123456`, as Postgres writes a time of day.
#[cfg(feature = "pg-type-chrono")]
fn iso_time(out: &mut BytesMut, time: &NaiveTime) {
    use chrono::Timelike;
    use std::fmt::Write;

    let _ = write!(
        out,
        "{:02}:{:02}:{:02}",
        time.hour(),
        time.minute(),
        time.second()
    );
    // chrono keeps a leap second as 1_000_000_000 nanoseconds and more; Postgres has none.
    let micros = (time.nanosecond() % 1_000_000_000) / 1000;
    if micros != 0 {
        let fraction = format!("{micros:06}");
        let _ = write!(out, ".{}", fraction.trim_end_matches('0'));
    }
}

#[cfg(feature = "pg-type-chrono")]
impl ToSqlText for NaiveTime {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        _format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        if !matches!(*ty, Type::TIME | Type::TIME_ARRAY) {
            return Err(Box::new(postgres_types::WrongType::new::<NaiveTime>(
                ty.clone(),
            )));
        }
        // strata: as Postgres, in every DateStyle.
        iso_time(out, self);
        Ok(IsNull::No)
    }
}

#[cfg(feature = "pg-type-chrono")]
impl ToSqlText for Duration {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        // Convert Duration to Interval and delegate to Interval's implementation
        let interval = Interval::from_duration(*self).ok_or_else(|| {
            Box::new(std::io::Error::other(
                "Duration overflow, cannot convert to Interval",
            ))
        })?;

        interval.to_sql_text(ty, out, format_options)
    }
}

#[cfg(feature = "pg-type-rust-decimal")]
impl ToSqlText for Decimal {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        _format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        use std::fmt::Write;

        if !matches!(*ty, Type::NUMERIC | Type::NUMERIC_ARRAY) {
            return Err(Box::new(postgres_types::WrongType::new::<Decimal>(
                ty.clone(),
            )));
        }

        write!(out, "{}", self)?;
        Ok(IsNull::No)
    }
}

#[cfg(feature = "pg-type-serde-json")]
impl<T: Serialize + fmt::Debug> ToSqlText for Json<T> {
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
        _format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        serde_json::ser::to_writer(out.writer(), &self.0)?;
        Ok(IsNull::No)
    }
}

#[cfg(feature = "pg-type-serde-json")]
impl ToSqlText for Value {
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
        _format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        serde_json::ser::to_writer(out.writer(), &self)?;
        Ok(IsNull::No)
    }
}

impl<T: ToSqlText> ToSqlText for &[T] {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        out.put_slice(b"{");
        // strata: each element quoted as Postgres's array_out quotes it, whatever its type.
        let mut element = BytesMut::new();
        for (i, val) in self.iter().enumerate() {
            if i > 0 {
                out.put_slice(b",");
            }
            element.clear();
            // put NULL for null value in array
            if let IsNull::Yes = val.to_sql_text(ty, &mut element, format_options)? {
                out.put_slice(b"NULL");
                continue;
            }
            let text = String::from_utf8_lossy(&element);
            if QUOTE_CHECK.is_match(&text) {
                out.put_u8(b'"');
                out.put_slice(QUOTE_ESCAPE.replace_all(&text, r#"\$1"#).as_bytes());
                out.put_u8(b'"');
            } else {
                out.put_slice(&element);
            }
        }
        out.put_slice(b"}");
        Ok(IsNull::No)
    }
}

impl<T: ToSqlText> ToSqlText for Vec<T> {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        <&[T] as ToSqlText>::to_sql_text(&&**self, ty, out, format_options)
    }
}

impl<T: ToSqlText, const N: usize> ToSqlText for [T; N] {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        <&[T] as ToSqlText>::to_sql_text(&&self[..], ty, out, format_options)
    }
}

impl ToSqlText for Interval {
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
        format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        let interval_style =
            IntervalStyle::try_from(format_options.interval_style.as_str()).map_err(Box::new)?;
        // strata: Postgres's own text (datetime.c EncodeInterval); pg_interval's leaves
        // trailing zeros in fractions and the signs Postgres adds between mixed-sign fields.
        out.put_slice(
            encode_interval(self.months, self.days, self.microseconds, interval_style).as_bytes(),
        );
        Ok(IsNull::No)
    }
}

/// strata: `.5`, `.123456`: microseconds after a second's digits, trailing zeros dropped
/// (datetime.c AppendSeconds); nothing for none.
fn append_seconds(out: &mut String, sec: i64, fsec: i64, fill_zeros: bool) {
    use std::fmt::Write;
    let _ = match fill_zeros {
        true => write!(out, "{:02}", sec.abs()),
        false => write!(out, "{}", sec.abs()),
    };
    if fsec != 0 {
        let fraction = format!("{:06}", fsec.abs());
        let _ = write!(out, ".{}", fraction.trim_end_matches('0'));
    }
}

/// strata: an interval as Postgres writes it in `style` (datetime.c EncodeInterval). The fields
/// are split as interval2itm does: years and months from the months, hours, minutes, seconds
/// and microseconds from the microseconds, each truncated toward zero.
pub fn encode_interval(months: i32, days: i32, micros: i64, style: IntervalStyle) -> String {
    use std::fmt::Write;
    let (year, mon, mday) = (i64::from(months / 12), i64::from(months % 12), i64::from(days));
    let hour = micros / 3_600_000_000;
    let min = micros / 60_000_000 % 60;
    let sec = micros / 1_000_000 % 60;
    let fsec = micros % 1_000_000;
    let mut out = String::new();
    match style {
        IntervalStyle::SQLStandard => {
            let has_negative = year < 0 || mon < 0 || mday < 0 || micros < 0;
            let has_positive = year > 0 || mon > 0 || mday > 0 || micros > 0;
            let has_year_month = year != 0 || mon != 0;
            let has_day_time = mday != 0 || micros != 0;
            let standard = !(has_negative && has_positive) && !(has_year_month && has_day_time);
            let (mut year, mut mon, mut mday, mut hour, mut min, mut sec, mut fsec) =
                (year, mon, mday, hour, min, sec, fsec);
            if has_negative && standard {
                out.push('-');
                (year, mon, mday, hour, min, sec, fsec) =
                    (-year, -mon, -mday, -hour, -min, -sec, -fsec);
            }
            if !has_negative && !has_positive {
                out.push('0');
            } else if !standard {
                let year_sign = if year < 0 || mon < 0 { '-' } else { '+' };
                let day_sign = if mday < 0 { '-' } else { '+' };
                let sec_sign = if hour < 0 || min < 0 || sec < 0 || fsec < 0 {
                    '-'
                } else {
                    '+'
                };
                let _ = write!(
                    out,
                    "{year_sign}{}-{} {day_sign}{} {sec_sign}{}:{:02}:",
                    year.abs(),
                    mon.abs(),
                    mday.abs(),
                    hour.abs(),
                    min.abs()
                );
                append_seconds(&mut out, sec, fsec, true);
            } else if has_year_month {
                let _ = write!(out, "{year}-{mon}");
            } else {
                if mday != 0 {
                    let _ = write!(out, "{mday} ");
                }
                let _ = write!(out, "{hour}:{min:02}:");
                append_seconds(&mut out, sec, fsec, true);
            }
        }
        IntervalStyle::ISO8601 => {
            if year == 0 && mon == 0 && mday == 0 && micros == 0 {
                return "PT0S".to_owned();
            }
            out.push('P');
            let part = |out: &mut String, value: i64, unit: char| {
                if value != 0 {
                    let _ = write!(out, "{value}{unit}");
                }
            };
            part(&mut out, year, 'Y');
            part(&mut out, mon, 'M');
            part(&mut out, mday, 'D');
            if micros != 0 {
                out.push('T');
            }
            part(&mut out, hour, 'H');
            part(&mut out, min, 'M');
            if sec != 0 || fsec != 0 {
                if sec < 0 || fsec < 0 {
                    out.push('-');
                }
                append_seconds(&mut out, sec, fsec, false);
                out.push('S');
            }
        }
        IntervalStyle::Postgres => {
            let (mut is_zero, mut is_before) = (true, false);
            let mut part = |out: &mut String, value: i64, unit: &str| {
                if value == 0 {
                    return;
                }
                let _ = write!(
                    out,
                    "{}{}{value} {unit}{}",
                    if is_zero { "" } else { " " },
                    if is_before && value > 0 { "+" } else { "" },
                    if value != 1 { "s" } else { "" }
                );
                is_before = value < 0;
                is_zero = false;
            };
            part(&mut out, year, "year");
            part(&mut out, mon, "mon");
            part(&mut out, mday, "day");
            if is_zero || micros != 0 {
                let minus = hour < 0 || min < 0 || sec < 0 || fsec < 0;
                let _ = write!(
                    out,
                    "{}{}{:02}:{:02}:",
                    if is_zero { "" } else { " " },
                    if minus {
                        "-"
                    } else if is_before {
                        "+"
                    } else {
                        ""
                    },
                    hour.abs(),
                    min.abs()
                );
                append_seconds(&mut out, sec, fsec, true);
            }
        }
        IntervalStyle::PostgresVerbose => {
            out.push('@');
            let (mut is_zero, mut is_before) = (true, false);
            let mut part = |out: &mut String, value: i64, unit: &str| {
                if value == 0 {
                    return;
                }
                let mut value = value;
                if is_zero {
                    is_before = value < 0;
                    value = value.abs();
                } else if is_before {
                    value = -value;
                }
                let _ = write!(out, " {value} {unit}{}", if value == 1 { "" } else { "s" });
                is_zero = false;
            };
            part(&mut out, year, "year");
            part(&mut out, mon, "mon");
            part(&mut out, mday, "day");
            part(&mut out, hour, "hour");
            part(&mut out, min, "min");
            if sec != 0 || fsec != 0 {
                out.push(' ');
                if sec < 0 || (sec == 0 && fsec < 0) {
                    if is_zero {
                        is_before = true;
                    } else if !is_before {
                        out.push('-');
                    }
                } else if is_before {
                    out.push('-');
                }
                append_seconds(&mut out, sec, fsec, false);
                let plural = sec.abs() != 1 || fsec != 0;
                let _ = write!(out, " sec{}", if plural { "s" } else { "" });
                is_zero = false;
            }
            if is_zero {
                out.push_str(" 0");
            }
            if is_before {
                out.push_str(" ago");
            }
        }
    }
    out
}

#[cfg(test)]
mod test {
    use super::*;
    #[cfg(feature = "pg-type-chrono")]
    use chrono::offset::FixedOffset;

    #[test]
    #[cfg(feature = "pg-type-chrono")]
    fn test_date_time_format() {
        let date = NaiveDate::from_ymd_opt(2023, 3, 5).unwrap();
        let mut buf = BytesMut::new();
        date.to_sql_text(&Type::DATE, &mut buf, &FormatOptions::default())
            .unwrap();
        assert_eq!("2023-03-05", String::from_utf8_lossy(buf.freeze().as_ref()));

        let date = NaiveDate::from_ymd_opt(2023, 3, 5).unwrap();
        let mut buf = BytesMut::new();
        assert!(
            date.to_sql_text(&Type::INT8, &mut buf, &FormatOptions::default())
                .is_err()
        );

        let date = NaiveDateTime::new(
            NaiveDate::from_ymd_opt(2023, 3, 5).unwrap(),
            NaiveTime::from_hms_opt(10, 20, 00).unwrap(),
        )
        .and_local_timezone(FixedOffset::east_opt(8 * 3600).unwrap())
        .unwrap();

        let mut buf = BytesMut::new();
        date.to_sql_text(&Type::TIMESTAMPTZ, &mut buf, &FormatOptions::default())
            .unwrap();
        // format: 2023-02-01 22:31:49.479895+08
        assert_eq!(
            "2023-03-05 10:20:00+08",
            String::from_utf8_lossy(buf.freeze().as_ref())
        );
    }

    // strata: what Postgres 17 prints for each (psql, `v::text`).
    #[test]
    #[cfg(feature = "pg-type-chrono")]
    fn test_postgres_date_time_spelling() {
        let text = |f: &dyn Fn(&mut BytesMut)| {
            let mut buf = BytesMut::new();
            f(&mut buf);
            String::from_utf8(buf.to_vec()).unwrap()
        };
        let options = FormatOptions::default();
        let at = |y, mo, d, h, mi, s, micro| {
            NaiveDate::from_ymd_opt(y, mo, d)
                .unwrap()
                .and_hms_micro_opt(h, mi, s, micro)
                .unwrap()
        };
        for (value, want) in [
            (at(2023, 3, 5, 10, 20, 0, 0), "2023-03-05 10:20:00"),
            (at(2023, 3, 5, 10, 20, 0, 500_000), "2023-03-05 10:20:00.5"),
            (at(2023, 3, 5, 10, 20, 0, 123_456), "2023-03-05 10:20:00.123456"),
            (at(0, 1, 1, 0, 0, 0, 0), "0001-01-01 00:00:00 BC"),
            (at(-43, 3, 15, 12, 0, 0, 0), "0044-03-15 12:00:00 BC"),
            (at(10000, 1, 1, 0, 0, 0, 0), "10000-01-01 00:00:00"),
        ] {
            let got = text(&|out| {
                value.to_sql_text(&Type::TIMESTAMP, out, &options).unwrap();
            });
            assert_eq!(got, want);
        }
        for (offset, micro, want) in [
            (19800, 0, "2023-03-05 15:50:00+05:30"),
            (19800, 250_000, "2023-03-05 15:50:00.25+05:30"),
            (19270, 0, "2023-03-05 15:50:00+05:21:10"),
            (-28800, 0, "2023-03-05 15:50:00-08"),
            (0, 0, "2023-03-05 15:50:00+00"),
        ] {
            let value = at(2023, 3, 5, 15, 50, 0, micro)
                .and_local_timezone(FixedOffset::east_opt(offset).unwrap())
                .unwrap();
            let got = text(&|out| {
                value.to_sql_text(&Type::TIMESTAMPTZ, out, &options).unwrap();
            });
            assert_eq!(got, want);
        }
        for (date, want) in [
            (NaiveDate::from_ymd_opt(2023, 3, 5).unwrap(), "2023-03-05"),
            (NaiveDate::from_ymd_opt(0, 1, 1).unwrap(), "0001-01-01 BC"),
            (NaiveDate::from_ymd_opt(10000, 1, 1).unwrap(), "10000-01-01"),
        ] {
            let got = text(&|out| {
                date.to_sql_text(&Type::DATE, out, &options).unwrap();
            });
            assert_eq!(got, want);
        }
        for (time, want) in [
            (NaiveTime::from_hms_opt(10, 20, 0).unwrap(), "10:20:00"),
            (
                NaiveTime::from_hms_micro_opt(10, 20, 0, 500_000).unwrap(),
                "10:20:00.5",
            ),
        ] {
            let got = text(&|out| {
                time.to_sql_text(&Type::TIME, out, &options).unwrap();
            });
            assert_eq!(got, want);
        }
    }

    #[test]
    fn test_null() {
        let data = vec![None::<i8>, Some(8)];
        let mut buf = BytesMut::new();
        data.to_sql_text(&Type::INT2, &mut buf, &FormatOptions::default())
            .unwrap();
        assert_eq!("{NULL,8}", String::from_utf8_lossy(buf.freeze().as_ref()));
    }

    #[test]
    fn test_bool() {
        let yes = true;
        let no = false;

        let mut buf = BytesMut::new();
        yes.to_sql_text(&Type::BOOL, &mut buf, &FormatOptions::default())
            .unwrap();
        assert_eq!("t", String::from_utf8_lossy(buf.freeze().as_ref()));

        let mut buf = BytesMut::new();
        no.to_sql_text(&Type::BOOL, &mut buf, &FormatOptions::default())
            .unwrap();
        assert_eq!("f", String::from_utf8_lossy(buf.freeze().as_ref()));
    }

    #[test]
    #[cfg(feature = "pg-type-chrono")]
    fn test_array() {
        let date = &[
            NaiveDate::from_ymd_opt(2023, 3, 5).unwrap(),
            NaiveDate::from_ymd_opt(2023, 3, 6).unwrap(),
        ];
        let mut buf = BytesMut::new();
        date.to_sql_text(&Type::DATE_ARRAY, &mut buf, &FormatOptions::default())
            .unwrap();
        assert_eq!(
            "{2023-03-05,2023-03-06}",
            String::from_utf8_lossy(buf.freeze().as_ref())
        );

        let chars = &[
            "{", "abc", "}", "\"", "", "a,b", "null", "NULL", "NULL!", "\\", " ", "\"\"",
        ];
        let mut buf = BytesMut::new();
        chars
            .to_sql_text(&Type::VARCHAR_ARRAY, &mut buf, &FormatOptions::default())
            .unwrap();
        assert_eq!(
            r#"{"{",abc,"}","\"","","a,b","null","NULL",NULL!,"\\"," ","\"\""}"#,
            String::from_utf8_lossy(buf.freeze().as_ref())
        );
    }

    #[test]
    fn test_bytea_array() {
        let data = vec![b"hello", b"world"];
        let mut buf = BytesMut::new();
        data.to_sql_text(&Type::BYTEA_ARRAY, &mut buf, &FormatOptions::default())
            .unwrap();

        assert_eq!(
            "{\"\\\\x68656c6c6f\",\"\\\\x776f726c64\"}",
            String::from_utf8_lossy(buf.freeze().as_ref())
        );
    }
}
