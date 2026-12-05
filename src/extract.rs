//! extract and date_part as Postgres 17 computes them (timestamp.c timestamp_part_common,
//! timestamptz_part_common, interval_part_common; date.c extract_date, time_part_common): extract
//! is a numeric whose fractions are exact (`7.890000`), date_part a double precision, and the
//! fields that grow with time are ±Infinity for ±infinity. DataFusion's date_part is an integer
//! without the fraction, has no decade, century, millennium, julian or timezone, takes an hour
//! from a date, and reads infinity's i64 end as a year.
//!
//! SQL's `EXTRACT(field FROM x)` is strata_extract (vendored datafusion-sql); the leaves get it
//! back as EXTRACT (vector::LeafDialect). A timestamptz is read in the session's zone
//! (timezone::SessionTimeZone, which puts its argument there).

use std::sync::Arc;

use chrono::{DateTime, Offset, TimeZone};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Float64Array, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Field, FieldRef, Int64Type, IntervalMonthDayNanoType, IntervalUnit,
    Time64MicrosecondType, TimeUnit, TimestampMicrosecondType,
};
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use num_bigint::BigInt;

use crate::datetime::{
    DatePart, INTERVAL_INFINITY, INTERVAL_MINUS_INFINITY, UNIX_EPOCH_JDATE, USECS_PER_DAY, date2j,
    j2date,
};
use crate::numeric::Num;
use crate::server::Refusal;
use crate::types::PgType;

pub const EXTRACT: &str = "strata_extract";

const USECS_PER_SEC: i64 = 1_000_000;
const SECS_PER_DAY: i64 = 86_400;

/// `strata_extract(field, x)`, SQL's EXTRACT: a numeric.
pub fn extract() -> ScalarUDF {
    ScalarUDF::new_from_impl(Part {
        numeric: true,
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

/// `date_part(field, x)`: a double precision. In place of DataFusion's, under its alias too: a
/// session rebuilt from another registers every entry again, the alias's DataFusion's function
/// under its name as well.
pub fn date_part() -> ScalarUDF {
    ScalarUDF::new_from_impl(Part {
        numeric: false,
        signature: Signature::user_defined(Volatility::Immutable),
    })
    .with_aliases(["datepart"])
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Part {
    numeric: bool,
    signature: Signature,
}

impl ScalarUDFImpl for Part {
    fn name(&self) -> &str {
        match self.numeric {
            true => EXTRACT,
            false => "date_part",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        let [field, source] = types else {
            return plan_err!("{} takes two arguments", self.name());
        };
        if !matches!(
            field,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
        ) {
            return plan_err!("function {}({field}, {source}) does not exist", self.name());
        }
        let source = match source {
            DataType::Date32 | DataType::Date64 => DataType::Date32,
            DataType::Timestamp(_, zone) => {
                DataType::Timestamp(TimeUnit::Microsecond, zone.clone())
            }
            DataType::Time32(_) | DataType::Time64(_) => DataType::Time64(TimeUnit::Microsecond),
            // A timetz: function resolution (procs.rs) refuses an integer's call before this.
            DataType::Int64 => DataType::Int64,
            DataType::Interval(_) | DataType::Duration(_) => {
                DataType::Interval(IntervalUnit::MonthDayNano)
            }
            DataType::Null => DataType::Timestamp(TimeUnit::Microsecond, None),
            other => return plan_err!("function {}(text, {other}) does not exist", self.name()),
        };
        Ok(vec![DataType::Utf8, source])
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(match self.numeric {
            true => DataType::Utf8,
            false => DataType::Float64,
        })
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> DfResult<FieldRef> {
        let field = Field::new(self.name(), self.return_type(&[])?, true);
        Ok(Arc::new(match self.numeric {
            true => crate::pgtypes::mark(field, PgType::NumericText { typmod: None }),
            false => field,
        }))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let units = cast(&args.args[0].to_array(rows)?, &DataType::Utf8)?;
        let units = units.as_string::<i32>();
        let source = args.args[1].to_array(rows)?;
        let zone = match source.data_type() {
            DataType::Timestamp(_, Some(zone)) => Some(zone.parse::<Tz>()?),
            _ => None,
        };
        let answers = (0..rows)
            .map(|i| {
                if units.is_null(i) || source.is_null(i) {
                    return Ok(None);
                }
                let lowunits = units.value(i).to_ascii_lowercase();
                let unit = crate::datetime::date_part(&lowunits);
                let part = Units {
                    lowunits: &lowunits,
                    unit,
                };
                match source.data_type() {
                    DataType::Date32 => {
                        let date = source.as_primitive::<Date32Type>().value(i);
                        match self.numeric {
                            true => part.date(date),
                            // Postgres has no date_part of a date: the date is a timestamp.
                            false => part.timestamp(crate::datetime::date_timestamp(date)?, None),
                        }
                    }
                    DataType::Timestamp(..) => {
                        let ts = source.as_primitive::<TimestampMicrosecondType>().value(i);
                        let zone = match (&zone, finite(ts)) {
                            (Some(zone), true) => Some(offset(zone, ts)?),
                            (Some(_), false) => Some(0),
                            (None, _) => None,
                        };
                        part.timestamp(ts, zone)
                    }
                    DataType::Time64(_) => {
                        part.time(source.as_primitive::<Time64MicrosecondType>().value(i))
                    }
                    DataType::Int64 => {
                        let key = source.as_primitive::<Int64Type>().value(i);
                        let (time, zone) = crate::timetz::unpack(key);
                        part.timetz(time, zone)
                    }
                    _ => {
                        let v = source.as_primitive::<IntervalMonthDayNanoType>().value(i);
                        part.interval(v)
                    }
                }
            })
            .collect::<Result<Vec<_>, Refusal>>()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let output: ArrayRef = match self.numeric {
            true => Arc::new(
                (answers.into_iter())
                    .map(|a| a.map(|a| a.num().to_text()))
                    .collect::<StringArray>(),
            ),
            false => Arc::new(
                (answers.into_iter())
                    .map(|a| a.map(Answer::float))
                    .collect::<Float64Array>(),
            ),
        };
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

fn finite(ts: i64) -> bool {
    ts != i64::MAX && ts != i64::MIN
}

/// The offset, seconds east, `zone` has at `ts`.
fn offset(zone: &Tz, ts: i64) -> Result<i32, Refusal> {
    let utc = DateTime::from_timestamp_micros(ts)
        .ok_or_else(|| Refusal::new("22008", "timestamp out of range"))?;
    Ok(zone
        .offset_from_utc_datetime(&utc.naive_utc())
        .fix()
        .local_minus_utc())
}

/// A field: an integer, a fraction (an integer of `scale` digits after the point, and the double
/// Postgres computes for date_part), or ±Infinity.
#[derive(Debug)]
enum Answer {
    Int(i64),
    Fraction(i64, u32, f64),
    Julian(i64, i64, f64),
    /// An interval's epoch, past i64 for ±10⁹ days: microseconds, six digits after the point.
    Exact(BigInt, f64),
    Infinity(bool),
}

impl Answer {
    fn num(self) -> Num {
        match self {
            Answer::Int(v) => Num::from_i64(v),
            Answer::Fraction(v, scale, _) => Num::Fin(BigInt::from(v), scale),
            // The day plus the fraction of it, divided with numeric's scale (numeric_div).
            Answer::Julian(day, usec, _) => {
                let fraction = Num::from_i64(usec)
                    .div(&Num::from_i64(SECS_PER_DAY * USECS_PER_SEC))
                    .expect("a nonzero divisor");
                Num::from_i64(day).add(&fraction)
            }
            Answer::Exact(usec, _) => Num::Fin(usec, 6),
            Answer::Infinity(negative) => Num::Inf(negative),
        }
    }

    fn float(self) -> f64 {
        match self {
            Answer::Int(v) => v as f64,
            Answer::Fraction(_, _, f) | Answer::Julian(_, _, f) | Answer::Exact(_, f) => f,
            Answer::Infinity(true) => f64::NEG_INFINITY,
            Answer::Infinity(false) => f64::INFINITY,
        }
    }
}

/// The calendar fields of a local time (timestamp2tm).
pub(crate) struct Tm {
    pub(crate) year: i32,
    pub(crate) mon: i32,
    pub(crate) mday: i32,
    pub(crate) hour: i64,
    pub(crate) min: i64,
    pub(crate) sec: i64,
    pub(crate) fsec: i64,
}

pub(crate) fn tm(local: i64) -> Tm {
    let day = local.div_euclid(USECS_PER_DAY);
    let time = local.rem_euclid(USECS_PER_DAY);
    let (year, mon, mday) = j2date(day + i64::from(UNIX_EPOCH_JDATE));
    Tm {
        year,
        mon,
        mday,
        hour: time / (3600 * USECS_PER_SEC),
        min: time / (60 * USECS_PER_SEC) % 60,
        sec: time / USECS_PER_SEC % 60,
        fsec: time % USECS_PER_SEC,
    }
}

pub(crate) fn j2day(date: i64) -> i64 {
    (date + 1).rem_euclid(7)
}

/// date2isoweek: the ISO 8601 week, whose first is the one with the year's first Thursday.
pub(crate) fn date2isoweek(year: i32, mon: i32, mday: i32) -> i64 {
    let dayn = date2j(year, mon, mday);
    let mut day4 = date2j(year, 1, 4);
    let mut day0 = j2day(day4 - 1);
    if dayn < day4 - day0 {
        day4 = date2j(year - 1, 1, 4);
        day0 = j2day(day4 - 1);
    }
    let mut result = (dayn - (day4 - day0)) / 7 + 1;
    if result >= 52 {
        day4 = date2j(year + 1, 1, 4);
        day0 = j2day(day4 - 1);
        if dayn >= day4 - day0 {
            result = (dayn - (day4 - day0)) / 7 + 1;
        }
    }
    result
}

/// date2isoyear: the year the ISO 8601 week is of.
pub(crate) fn date2isoyear(mut year: i32, mon: i32, mday: i32) -> i64 {
    let dayn = date2j(year, mon, mday);
    let mut day4 = date2j(year, 1, 4);
    let mut day0 = j2day(day4 - 1);
    if dayn < day4 - day0 {
        day4 = date2j(year - 1, 1, 4);
        day0 = j2day(day4 - 1);
        year -= 1;
    }
    let result = (dayn - (day4 - day0)) / 7 + 1;
    if result >= 52 {
        day4 = date2j(year + 1, 1, 4);
        day0 = j2day(day4 - 1);
        if dayn >= day4 - day0 {
            year += 1;
        }
    }
    i64::from(year)
}

/// The year fields, as Postgres counts them: no year 0 (1 BC is -1), decade 0 from 1 BC.
fn year(year: i32) -> i64 {
    let year = i64::from(year);
    if year > 0 { year } else { year - 1 }
}

fn decade(year: i32) -> i64 {
    let year = i64::from(year);
    if year >= 0 {
        year / 10
    } else {
        -((8 - (year - 1)) / 10)
    }
}

fn century(year: i32) -> i64 {
    let year = i64::from(year);
    if year > 0 {
        (year + 99) / 100
    } else {
        -((99 - (year - 1)) / 100)
    }
}

fn millennium(year: i32) -> i64 {
    let year = i64::from(year);
    if year > 0 {
        (year + 999) / 1000
    } else {
        -((999 - (year - 1)) / 1000)
    }
}

fn isoyear(y: i32, mon: i32, mday: i32) -> i64 {
    let year = date2isoyear(y, mon, mday);
    if year <= 0 { year - 1 } else { year }
}

fn dow(y: i32, mon: i32, mday: i32, iso: bool) -> i64 {
    match j2day(date2j(y, mon, mday)) {
        0 if iso => 7,
        day => day,
    }
}

fn doy(y: i32, mon: i32, mday: i32) -> i64 {
    date2j(y, mon, mday) - date2j(y, 1, 1) + 1
}

/// The unit as written, and what Postgres reads it as.
struct Units<'a> {
    lowunits: &'a str,
    unit: Option<DatePart>,
}

const DATE: &str = "date";
const TIMESTAMP: &str = "timestamp without time zone";
const TIMESTAMPTZ: &str = "timestamp with time zone";
const TIME: &str = "time without time zone";
const TIMETZ: &str = "time with time zone";
const INTERVAL: &str = "interval";

impl Units<'_> {
    fn not_recognized(&self, ty: &str) -> Refusal {
        Refusal::new(
            "22023",
            format!("unit \"{}\" not recognized for type {ty}", self.lowunits),
        )
    }

    fn not_supported(&self, ty: &str) -> Refusal {
        Refusal::new(
            "0A000",
            format!("unit \"{}\" not supported for type {ty}", self.lowunits),
        )
    }

    /// Seconds and their fraction, `scale` digits of it (3: milliseconds, 6: seconds).
    fn fraction(&self, sec: i64, fsec: i64, milliseconds: bool) -> Answer {
        let usec = sec * USECS_PER_SEC + fsec;
        match milliseconds {
            true => Answer::Fraction(usec, 3, sec as f64 * 1000.0 + fsec as f64 / 1000.0),
            false => Answer::Fraction(usec, 6, sec as f64 + fsec as f64 / 1_000_000.0),
        }
    }

    /// timestamp_part_common, and timestamptz_part_common with the value's `zone` offset.
    fn timestamp(&self, ts: i64, zone: Option<i32>) -> Result<Option<Answer>, Refusal> {
        use DatePart::*;
        let ty = if zone.is_some() {
            TIMESTAMPTZ
        } else {
            TIMESTAMP
        };
        let unit = self.unit.ok_or_else(|| self.not_recognized(ty))?;
        if !finite(ts) {
            return match unit {
                Microsecond | Millisecond | Second | Minute | Hour | Day | Month | Quarter
                | Week | Dow | IsoDow | Doy | Timezone | TimezoneMinute | TimezoneHour => Ok(None),
                Year | Decade | Century | Millennium | Julian | IsoYear | Epoch => {
                    Ok(Some(Answer::Infinity(ts == i64::MIN)))
                }
                Reserved => Err(self.not_supported(ty)),
            };
        }
        let east = i64::from(zone.unwrap_or(0));
        let t = tm(ts + east * USECS_PER_SEC);
        let (y, m, d) = (t.year, t.mon, t.mday);
        Ok(Some(match (unit, zone) {
            (Timezone, Some(_)) => Answer::Int(east),
            (TimezoneMinute, Some(_)) => Answer::Int(east / 60 % 60),
            (TimezoneHour, Some(_)) => Answer::Int(east / 3600),
            (Microsecond, _) => Answer::Int(t.sec * USECS_PER_SEC + t.fsec),
            (Millisecond, _) => self.fraction(t.sec, t.fsec, true),
            (Second, _) => self.fraction(t.sec, t.fsec, false),
            (Minute, _) => Answer::Int(t.min),
            (Hour, _) => Answer::Int(t.hour),
            (Day, _) => Answer::Int(i64::from(d)),
            (Month, _) => Answer::Int(i64::from(m)),
            (Quarter, _) => Answer::Int(i64::from((m - 1) / 3 + 1)),
            (Week, _) => Answer::Int(date2isoweek(y, m, d)),
            (Year, _) => Answer::Int(year(y)),
            (Decade, _) => Answer::Int(decade(y)),
            (Century, _) => Answer::Int(century(y)),
            (Millennium, _) => Answer::Int(millennium(y)),
            (Julian, _) => {
                let day = date2j(y, m, d);
                let usec = ((t.hour * 60 + t.min) * 60 + t.sec) * USECS_PER_SEC + t.fsec;
                let seconds = ((t.hour * 60 + t.min) * 60 + t.sec) as f64;
                let float = day as f64 + (seconds + t.fsec as f64 / 1_000_000.0) / 86_400.0;
                Answer::Julian(day, usec, float)
            }
            (IsoYear, _) => Answer::Int(isoyear(y, m, d)),
            (Dow, _) => Answer::Int(dow(y, m, d, false)),
            (IsoDow, _) => Answer::Int(dow(y, m, d, true)),
            (Doy, _) => Answer::Int(doy(y, m, d)),
            (Epoch, _) => Answer::Fraction(ts, 6, ts as f64 / 1_000_000.0),
            (Timezone | TimezoneMinute | TimezoneHour | Reserved, _) => {
                return Err(self.not_supported(ty));
            }
        }))
    }

    /// extract_date: a date's fields, none of a time of day.
    fn date(&self, date: i32) -> Result<Option<Answer>, Refusal> {
        use DatePart::*;
        let Some(unit) = self.unit else {
            return Err(self.not_recognized(DATE));
        };
        if date == i32::MAX || date == i32::MIN {
            return match unit {
                Day | Month | Quarter | Week | Dow | IsoDow | Doy => Ok(None),
                Year | Decade | Century | Millennium | Julian | IsoYear | Epoch => {
                    Ok(Some(Answer::Infinity(date == i32::MIN)))
                }
                _ => Err(self.not_supported(DATE)),
            };
        }
        let julian = i64::from(date) + i64::from(UNIX_EPOCH_JDATE);
        let (y, m, d) = j2date(julian);
        Ok(Some(Answer::Int(match unit {
            Day => i64::from(d),
            Month => i64::from(m),
            Quarter => i64::from((m - 1) / 3 + 1),
            Week => date2isoweek(y, m, d),
            Year => year(y),
            Decade => decade(y),
            Century => century(y),
            Millennium => millennium(y),
            Julian => julian,
            IsoYear => isoyear(y, m, d),
            Dow => dow(y, m, d, false),
            IsoDow => dow(y, m, d, true),
            Doy => doy(y, m, d),
            Epoch => i64::from(date) * SECS_PER_DAY,
            _ => return Err(self.not_supported(DATE)),
        })))
    }

    /// time_part_common.
    fn time(&self, time: i64) -> Result<Option<Answer>, Refusal> {
        use DatePart::*;
        let (sec, fsec) = (time / USECS_PER_SEC % 60, time % USECS_PER_SEC);
        Ok(Some(match self.unit {
            Some(Microsecond) => Answer::Int(sec * USECS_PER_SEC + fsec),
            Some(Millisecond) => self.fraction(sec, fsec, true),
            Some(Second) => self.fraction(sec, fsec, false),
            Some(Minute) => Answer::Int(time / (60 * USECS_PER_SEC) % 60),
            Some(Hour) => Answer::Int(time / (3600 * USECS_PER_SEC)),
            Some(Epoch) => Answer::Fraction(time, 6, time as f64 / 1_000_000.0),
            Some(Reserved) | None => return Err(self.not_recognized(TIME)),
            Some(_) => return Err(self.not_supported(TIME)),
        }))
    }

    /// timetz_part_common: a time's fields, its zone's (east, as Postgres's sign is west), and the
    /// epoch of the time in UTC.
    fn timetz(&self, time: i64, zone: i32) -> Result<Option<Answer>, Refusal> {
        use DatePart::*;
        let east = -i64::from(zone);
        Ok(Some(match self.unit {
            Some(Timezone) => Answer::Int(east),
            Some(TimezoneMinute) => Answer::Int(east / 60 % 60),
            Some(TimezoneHour) => Answer::Int(east / 3600),
            Some(Microsecond | Millisecond | Second | Minute | Hour) => return self.time(time),
            Some(Epoch) => {
                let utc = time - east * USECS_PER_SEC;
                Answer::Fraction(utc, 6, time as f64 / 1_000_000.0 - east as f64)
            }
            Some(Reserved) | None => return Err(self.not_recognized(TIMETZ)),
            Some(_) => return Err(self.not_supported(TIMETZ)),
        }))
    }

    /// interval_part_common: the fields interval2itm gives, signed as the interval's.
    fn interval(
        &self,
        v: datafusion::arrow::datatypes::IntervalMonthDayNano,
    ) -> Result<Option<Answer>, Refusal> {
        use DatePart::*;
        let unit = self.unit.ok_or_else(|| self.not_recognized(INTERVAL))?;
        if v == INTERVAL_INFINITY || v == INTERVAL_MINUS_INFINITY {
            return match unit {
                Microsecond | Millisecond | Second | Minute | Month | Quarter => Ok(None),
                Hour | Day | Year | Decade | Century | Millennium | Epoch => {
                    Ok(Some(Answer::Infinity(v == INTERVAL_MINUS_INFINITY)))
                }
                _ => Err(self.not_supported(INTERVAL)),
            };
        }
        let (month, day, time) = (
            i64::from(v.months),
            i64::from(v.days),
            v.nanoseconds / 1_000,
        );
        let (tm_year, tm_mon) = (month / 12, month % 12);
        let hour = time / (3600 * USECS_PER_SEC);
        let min = (time - hour * 3600 * USECS_PER_SEC) / (60 * USECS_PER_SEC);
        let rest = time - hour * 3600 * USECS_PER_SEC - min * 60 * USECS_PER_SEC;
        let (sec, usec) = (rest / USECS_PER_SEC, rest % USECS_PER_SEC);
        Ok(Some(match unit {
            Microsecond => Answer::Int(sec * USECS_PER_SEC + usec),
            Millisecond => self.fraction(sec, usec, true),
            Second => self.fraction(sec, usec, false),
            Minute => Answer::Int(min),
            Hour => Answer::Int(hour),
            Day => Answer::Int(day),
            Month => Answer::Int(tm_mon),
            Quarter => Answer::Int(tm_mon / 3 + 1),
            Year => Answer::Int(tm_year),
            Decade => Answer::Int(tm_year / 10),
            Century => Answer::Int(tm_year / 100),
            Millennium => Answer::Int(tm_year / 1000),
            // A year of 365.25 days, a month of 30.
            Epoch => {
                let seconds = (1461 * tm_year + 120 * tm_mon + 4 * day) * (SECS_PER_DAY / 4);
                let float = time as f64 / 1_000_000.0
                    + (365.25 * 86_400.0) * tm_year as f64
                    + (30.0 * 86_400.0) * tm_mon as f64
                    + 86_400.0 * day as f64;
                Answer::Exact(BigInt::from(seconds) * USECS_PER_SEC + time, float)
            }
            Reserved => return Err(self.not_recognized(INTERVAL)),
            _ => return Err(self.not_supported(INTERVAL)),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::IntervalMonthDayNano;

    fn units(lowunits: &str) -> Units<'_> {
        Units {
            lowunits,
            unit: crate::datetime::date_part(lowunits),
        }
    }

    fn num(answer: Result<Option<Answer>, Refusal>) -> String {
        answer.unwrap().unwrap().num().to_text()
    }

    // The ISO week of the year's first Thursday is week 1, and late December can be in it.
    #[test]
    fn iso_weeks_cross_years() {
        assert_eq!(date2isoweek(2021, 1, 3), 53);
        assert_eq!(date2isoweek(2024, 12, 30), 1);
        assert_eq!(date2isoyear(2024, 12, 30), 2025);
        assert_eq!(date2isoyear(2021, 1, 1), 2020);
    }

    // There is no year 0: 1 BC is -1, and its decade and century are counted from it.
    #[test]
    fn bc_years_count_as_postgres_does() {
        assert_eq!(year(0), -1);
        assert_eq!(decade(0), 0);
        assert_eq!(decade(-10), -1);
        assert_eq!(century(0), -1);
        assert_eq!(century(2000), 20);
        assert_eq!(millennium(2001), 3);
    }

    // extract's fractions keep their digits; an interval's fields take its sign.
    #[test]
    fn fractions_and_signed_intervals() {
        let ts = 1_614_834_367_890_000; // 2021-03-04 05:06:07.89
        assert_eq!(num(units("second").timestamp(ts, None)), "7.890000");
        assert_eq!(num(units("milliseconds").timestamp(ts, None)), "7890.000");
        assert_eq!(num(units("epoch").timestamp(ts, None)), "1614834367.890000");
        assert_eq!(num(units("hour").timestamp(ts, Some(7200))), "7");
        let i = IntervalMonthDayNano::new(-14, -3, -97_203_500_000_000);
        assert_eq!(num(units("hour").interval(i)), "-27");
        assert_eq!(num(units("second").interval(i)), "-3.500000");
        assert_eq!(num(units("month").interval(i)), "-2");
        assert_eq!(num(units("year").interval(i)), "-1");
        assert_eq!(num(units("epoch").interval(i)), "-37098003.500000");
    }

    // ±infinity: the fields that grow with time are ±Infinity, the others NULL; a unit the type
    // has not is refused all the same.
    #[test]
    fn infinities() {
        assert_eq!(num(units("year").timestamp(i64::MIN, None)), "-Infinity");
        assert!(units("day").timestamp(i64::MAX, None).unwrap().is_none());
        assert_eq!(num(units("julian").date(i32::MAX)), "Infinity");
        assert_eq!(units("hour").date(i32::MAX).unwrap_err().code, "0A000");
        assert_eq!(units("foo").date(0).unwrap_err().code, "22023");
        assert_eq!(units("now").time(0).unwrap_err().code, "22023");
        assert_eq!(units("now").timestamp(0, None).unwrap_err().code, "0A000");
    }
}
