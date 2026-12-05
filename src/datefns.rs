//! date_trunc, timezone (`AT TIME ZONE`) and to_timestamp as Postgres 17 computes
//! them (timestamp.c timestamp_trunc, timestamptz_trunc_internal, interval_trunc,
//! timestamp_zone, timestamptz_zone and their interval forms, float8_timestamptz). DataFusion's
//! date_trunc has no decade, century or millennium, truncates a timestamptz in UTC whatever zone it
//! is given, and takes no interval; its AT TIME ZONE is a cast that keeps the instant; its
//! to_timestamp of a number is a timestamp without a zone, in nanoseconds, and of text takes
//! chrono's formats. to_timestamp(text, format) is fromchar.rs's.
//!
//! A date is truncated as a timestamptz and a time as an interval, as Postgres casts them. A
//! timestamptz is truncated in the session's zone (timezone::SessionTimeZone puts it there) or
//! the one named. The leaves get each function as itself.
//!
//! Also Postgres's own: age (timestamp_age, timestamptz_age), justify_days, justify_hours,
//! justify_interval, make_date, make_time, make_timestamp, make_timestamptz, make_interval, and
//! overlaps, SQL's `(a, b) OVERLAPS (c, d)` (overlaps_timestamp, overlaps_time, overlaps_timetz).

use std::sync::Arc;

use chrono::{FixedOffset, TimeZone};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Date32Array, Int64Array, IntervalMonthDayNanoArray,
    Time64MicrosecondArray, TimestampMicrosecondArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, Float64Type, Int32Type, Int64Type, IntervalMonthDayNano,
    IntervalMonthDayNanoType, IntervalUnit, Time64MicrosecondType, TimeUnit,
    TimestampMicrosecondType,
};
use datafusion::common::{
    DataFusionError, Result as DfResult, ScalarValue, internal_err, plan_err,
};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};

use crate::datemath::{
    at, finite_interval, fits_i64, interval, interval_time, local, out_of_range, time_pl_interval,
    timestamp_pl_interval,
};
use crate::datetime::{
    DatePart, INTERVAL_INFINITY, INTERVAL_MINUS_INFINITY, NamedZone, UNIX_EPOCH_JDATE,
    USECS_PER_DAY, date_days, date2j, days_in_month, j2date, valid_julian, valid_timestamp,
    zone_offset,
};
use crate::extract::{date2isoweek, j2day, tm};
use crate::server::Refusal;

const USECS_PER_SEC: i64 = 1_000_000;
const USECS_PER_MINUTE: i64 = 60 * USECS_PER_SEC;
const USECS_PER_HOUR: i64 = 60 * USECS_PER_MINUTE;

fn timestamptz_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

fn timestamp_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, None)
}

fn interval_type() -> DataType {
    DataType::Interval(IntervalUnit::MonthDayNano)
}

fn is_text(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn external(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// Whether every argument is a scalar, and the rows to compute.
fn rows(args: &ScalarFunctionArgs) -> (bool, usize) {
    let scalar = args
        .args
        .iter()
        .all(|a| matches!(a, ColumnarValue::Scalar(_)));
    (scalar, if scalar { 1 } else { args.number_rows })
}

fn output(scalar: bool, array: ArrayRef) -> DfResult<ColumnarValue> {
    Ok(match scalar {
        true => ColumnarValue::Scalar(ScalarValue::try_from_array(&array, 0)?),
        false => ColumnarValue::Array(array),
    })
}

/// A zone given by name: 22023 for one Postgres does not know.
fn named(name: &str) -> Result<NamedZone, Refusal> {
    crate::datetime::timezone_name(name)
        .ok_or_else(|| Refusal::new("22023", format!("time zone \"{name}\" not recognized")))
}

fn fixed(offset: i32) -> Result<FixedOffset, Refusal> {
    FixedOffset::east_opt(offset).ok_or_else(|| out_of_range("time zone displacement"))
}

/// `function name(types) does not exist`, which DataFusion reports as 42883.
fn missing<T>(name: &str, types: &[DataType]) -> DfResult<T> {
    let types: Vec<String> = types.iter().map(ToString::to_string).collect();
    plan_err!("function {name}({}) does not exist", types.join(", "))
}

/// The session's zone of a statement's options, None in UTC.
fn session(config: &datafusion::common::config::ConfigOptions) -> DfResult<Option<Tz>> {
    Ok(crate::timezone::session_zone(config)
        .map(|zone| zone.parse::<Tz>())
        .transpose()?)
}

// ---------------------------------------------------------------------------------------------
// date_trunc

/// `date_trunc(unit, x [, zone])`. In place of DataFusion's, under its alias too (as extract.rs's
/// date_part).
pub fn date_trunc() -> ScalarUDF {
    ScalarUDF::new_from_impl(Trunc {
        signature: Signature::user_defined(Volatility::Immutable),
    })
    .with_aliases(["datetrunc"])
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Trunc {
    signature: Signature,
}

impl ScalarUDFImpl for Trunc {
    fn name(&self) -> &str {
        "date_trunc"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        let (unit, source, zone) = match types {
            [unit, source] => (unit, source, None),
            [unit, source, zone] => (unit, source, Some(zone)),
            _ => return plan_err!("date_trunc takes two or three arguments"),
        };
        let text = |t: &DataType| is_text(t) || *t == DataType::Null;
        let missing = || {
            let types: Vec<String> = types.iter().map(ToString::to_string).collect();
            plan_err!("function date_trunc({}) does not exist", types.join(", "))
        };
        if !text(unit) || zone.is_some_and(|z| !text(z)) {
            return missing();
        }
        let source = match (source, zone) {
            (DataType::Timestamp(_, None), None) => timestamp_type(),
            (DataType::Timestamp(..) | DataType::Date32 | DataType::Date64, _) => {
                timestamptz_type()
            }
            (DataType::Time32(_) | DataType::Time64(_), None) => {
                DataType::Time64(TimeUnit::Microsecond)
            }
            (DataType::Interval(_), None) => interval_type(),
            (DataType::Null, _) => {
                return Err(external(
                    Refusal::new(
                        "42725",
                        "function date_trunc(unknown, unknown) is not unique",
                    )
                    .hint(
                        "Could not choose a best candidate function. You might need to add \
                             explicit type casts.",
                    ),
                ));
            }
            (t, _) if is_text(t) => {
                return Err(external(
                    Refusal::new(
                        "42725",
                        "function date_trunc(unknown, unknown) is not unique",
                    )
                    .hint(
                        "Could not choose a best candidate function. You might need to add \
                             explicit type casts.",
                    ),
                ));
            }
            _ => return missing(),
        };
        let mut coerced = vec![DataType::Utf8, source];
        coerced.extend(zone.map(|_| DataType::Utf8));
        Ok(coerced)
    }

    fn return_type(&self, args: &[DataType]) -> DfResult<DataType> {
        Ok(match args.get(1) {
            // An instant, typed as a timestamptz column's whatever zone SessionTimeZone gave it.
            Some(DataType::Timestamp(_, Some(_))) => timestamptz_type(),
            Some(DataType::Timestamp(_, None)) => timestamp_type(),
            _ => interval_type(),
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let (scalar, rows) = rows(&args);
        let units = cast(&args.args[0].to_array(rows)?, &DataType::Utf8)?;
        let units = units.as_string::<i32>();
        let source = args.args[1].to_array(rows)?;
        let zones = match args.args.get(2) {
            Some(zone) => Some(cast(&zone.to_array(rows)?, &DataType::Utf8)?),
            None => None,
        };
        let zones = zones.as_ref().map(|z| z.as_string::<i32>());
        let null = |row: usize| {
            units.is_null(row) || source.is_null(row) || zones.is_some_and(|z| z.is_null(row))
        };
        let lowunits = |row: usize| units.value(row).to_ascii_lowercase();
        let result: ArrayRef = match source.data_type() {
            DataType::Timestamp(_, zone) => {
                let values = source.as_primitive::<TimestampMicrosecondType>();
                let session: Option<Tz> = zone.as_deref().map(str::parse).transpose()?;
                let truncated = (0..rows)
                    .map(|row| {
                        if null(row) {
                            return Ok(None);
                        }
                        let ts = values.value(row);
                        if ts == i64::MAX || ts == i64::MIN {
                            return Ok(Some(ts));
                        }
                        let lowunits = lowunits(row);
                        let truncated = match (&session, zones) {
                            (None, _) => trunc_timestamp::<Tz>(&lowunits, ts, None),
                            (Some(_), Some(zones)) => match named(zones.value(row))? {
                                NamedZone::Fixed(offset) => {
                                    trunc_timestamp(&lowunits, ts, Some(&fixed(offset)?))
                                }
                                NamedZone::Zone(zone) => {
                                    trunc_timestamp(&lowunits, ts, Some(&zone))
                                }
                            },
                            (Some(session), None) => trunc_timestamp(&lowunits, ts, Some(session)),
                        };
                        truncated.map(Some)
                    })
                    .collect::<Result<TimestampMicrosecondArray, Refusal>>()
                    .map_err(external)?;
                match zone {
                    Some(_) => Arc::new(truncated.with_timezone("UTC")),
                    None => Arc::new(truncated),
                }
            }
            ty => {
                let span = |row: usize| match ty {
                    DataType::Time64(_) => {
                        let time = source.as_primitive::<Time64MicrosecondType>().value(row);
                        interval(0, 0, time)
                    }
                    _ => Ok(source.as_primitive::<IntervalMonthDayNanoType>().value(row)),
                };
                let truncated = (0..rows)
                    .map(|row| {
                        if null(row) {
                            return Ok(None);
                        }
                        trunc_interval(&lowunits(row), span(row)?).map(Some)
                    })
                    .collect::<Result<IntervalMonthDayNanoArray, Refusal>>()
                    .map_err(external)?;
                Arc::new(truncated)
            }
        };
        output(scalar, result)
    }
}

/// DecodeUnits, for date_trunc: the units, not the reserved words (`epoch`) nor the fields only
/// extract takes (`dow`).
fn unit(lowunits: &str, type_name: &str) -> Result<DatePart, Refusal> {
    crate::datetime::decode_units(lowunits).ok_or_else(|| {
        Refusal::new(
            "22023",
            format!("unit \"{lowunits}\" not recognized for type {type_name}"),
        )
    })
}

fn not_supported(lowunits: &str, type_name: &str) -> Refusal {
    Refusal::unsupported(format!(
        "unit \"{lowunits}\" not supported for type {type_name}"
    ))
}

/// timestamp_trunc without a zone, timestamptz_trunc_internal with one: the fields below the unit
/// cleared in the zone's calendar, and the instant of that local time found again where the day
/// changed (redotz), else at the offset the timestamp had.
fn trunc_timestamp<Z: TimeZone>(lowunits: &str, ts: i64, zone: Option<&Z>) -> Result<i64, Refusal> {
    use DatePart::*;
    let type_name = match zone {
        Some(_) => "timestamp with time zone",
        None => "timestamp without time zone",
    };
    let unit = unit(lowunits, type_name)?;
    let local = local(ts, zone)?;
    let mut tm = tm(local);
    let rank = |u: DatePart| match u {
        Millennium => 9,
        Century => 8,
        Decade => 7,
        Year => 6,
        Quarter => 5,
        Month => 4,
        Day => 3,
        Hour => 2,
        Minute => 1,
        _ => 0,
    };
    match unit {
        Week => {
            let woy = date2isoweek(tm.year, tm.mon, tm.mday);
            if woy >= 52 && tm.mon == 1 {
                tm.year -= 1;
            }
            if woy <= 1 && tm.mon == 12 {
                tm.year += 1;
            }
            (tm.year, tm.mon, tm.mday) = j2date(isoweek2j(tm.year, woy));
            (tm.hour, tm.min, tm.sec, tm.fsec) = (0, 0, 0, 0);
        }
        Millennium | Century | Decade | Year | Quarter | Month | Day | Hour | Minute | Second => {
            let rank = rank(unit);
            match unit {
                Millennium if tm.year > 0 => tm.year = (tm.year + 999) / 1000 * 1000 - 999,
                Millennium => tm.year = -((999 - (tm.year - 1)) / 1000) * 1000 + 1,
                Century if tm.year > 0 => tm.year = (tm.year + 99) / 100 * 100 - 99,
                Century => tm.year = -((99 - (tm.year - 1)) / 100) * 100 + 1,
                Decade if tm.year > 0 => tm.year = tm.year / 10 * 10,
                Decade => tm.year = -((8 - (tm.year - 1)) / 10) * 10,
                _ => {}
            }
            if rank >= 6 {
                tm.mon = 1;
            }
            if rank >= 5 {
                tm.mon = 3 * ((tm.mon - 1) / 3) + 1;
            }
            if rank >= 4 {
                tm.mday = 1;
            }
            if rank >= 3 {
                tm.hour = 0;
            }
            if rank >= 2 {
                tm.min = 0;
            }
            if rank >= 1 {
                tm.sec = 0;
            }
            tm.fsec = 0;
        }
        Millisecond => tm.fsec = tm.fsec / 1000 * 1000,
        Microsecond => {}
        _ => return Err(not_supported(lowunits, type_name)),
    }
    let time =
        tm.hour * USECS_PER_HOUR + tm.min * USECS_PER_MINUTE + tm.sec * USECS_PER_SEC + tm.fsec;
    let julian = date2j(tm.year, tm.mon, tm.mday);
    // A day or more is found again in the zone; less keeps the offset the timestamp had.
    let redo = matches!(unit, Week) || rank(unit) >= 3;
    match zone {
        Some(zone) if redo => at(julian, time, Some(zone)),
        _ => {
            let offset = local - ts;
            let truncated = at::<Z>(julian, time, None)?;
            truncated
                .checked_sub(offset)
                .filter(|&v| crate::datetime::valid_timestamp(v) && v != i64::MAX)
                .ok_or_else(|| out_of_range("timestamp"))
        }
    }
}

/// isoweek2j: the Julian day of the Monday of ISO `year`'s `week`.
pub(crate) fn isoweek2j(year: i32, week: i64) -> i64 {
    let day4 = date2j(year, 1, 4);
    let day0 = j2day(day4 - 1);
    (week - 1) * 7 + (day4 - day0)
}

/// interval_trunc: the fields below the unit cleared, of the interval taken apart as
/// interval2itm takes it (C's division, toward zero); ±infinity as they are.
fn trunc_interval(
    lowunits: &str,
    v: IntervalMonthDayNano,
) -> Result<IntervalMonthDayNano, Refusal> {
    use DatePart::*;
    if !finite_interval(v) {
        return Ok(v);
    }
    let unit = unit(lowunits, "interval")?;
    let (mut year, mut mon, mut mday) = (v.months / 12, v.months % 12, v.days);
    let time = interval_time(v);
    let (mut hour, mut min, mut sec, mut usec) = (
        time / USECS_PER_HOUR,
        time % USECS_PER_HOUR / USECS_PER_MINUTE,
        time % USECS_PER_MINUTE / USECS_PER_SEC,
        time % USECS_PER_SEC,
    );
    let rank = match unit {
        Millennium => 9,
        Century => 8,
        Decade => 7,
        Year => 6,
        Quarter => 5,
        Month => 4,
        Day => 3,
        Hour => 2,
        Minute => 1,
        Second => 0,
        Millisecond => -1,
        Microsecond => -2,
        Week => {
            return Err(
                not_supported(lowunits, "interval").detail("Months usually have fractional weeks.")
            );
        }
        _ => return Err(not_supported(lowunits, "interval")),
    };
    if rank >= 9 {
        year = year / 1000 * 1000;
    }
    if rank >= 8 {
        year = year / 100 * 100;
    }
    if rank >= 7 {
        year = year / 10 * 10;
    }
    if rank >= 6 {
        mon = 0;
    }
    if rank >= 5 {
        mon = 3 * (mon / 3);
    }
    if rank >= 4 {
        mday = 0;
    }
    if rank >= 3 {
        hour = 0;
    }
    if rank >= 2 {
        min = 0;
    }
    if rank >= 1 {
        sec = 0;
    }
    if rank >= 0 {
        usec = 0;
    }
    if rank == -1 {
        usec = usec / 1000 * 1000;
    }
    let months = year
        .checked_mul(12)
        .and_then(|m| m.checked_add(mon))
        .ok_or_else(|| out_of_range("interval"))?;
    let time = hour * USECS_PER_HOUR + min * USECS_PER_MINUTE + sec * USECS_PER_SEC + usec;
    interval(months, mday, time)
}

// ---------------------------------------------------------------------------------------------
// timezone

/// `timezone(zone, x)`, SQL's `x AT TIME ZONE zone` (vendored datafusion-sql): a timestamp's local
/// time in the zone as a timestamptz, a timestamptz's as a timestamp, a time's and a timetz's as a
/// timetz. The zone is a name or an interval east of UTC; `x AT LOCAL` is x at the session's
/// TimeZone (vendored sqlparser).
pub fn timezone() -> ScalarUDF {
    ScalarUDF::new_from_impl(AtZone {
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct AtZone {
    signature: Signature,
}

impl ScalarUDFImpl for AtZone {
    fn name(&self) -> &str {
        "timezone"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        let [zone, source] = types else {
            return plan_err!("timezone takes two arguments");
        };
        let missing = || plan_err!("function timezone({zone}, {source}) does not exist");
        let zone = match zone {
            t if is_text(t) || *t == DataType::Null => DataType::Utf8,
            DataType::Interval(_) => interval_type(),
            _ => return missing(),
        };
        // Postgres's preferred type: a date or an unknown literal is a timestamptz.
        let source = match source {
            DataType::Timestamp(_, None) => timestamp_type(),
            DataType::Timestamp(..) | DataType::Date32 | DataType::Date64 | DataType::Null => {
                timestamptz_type()
            }
            t if is_text(t) => timestamptz_type(),
            // A time, which Postgres casts to a timetz (time_timetz), and a timetz: timetz_zone's.
            DataType::Time32(_) | DataType::Time64(_) => DataType::Time64(TimeUnit::Microsecond),
            // A timetz's: the planner (vendored datafusion-sql) refuses a bigint's.
            DataType::Int64 => DataType::Int64,
            _ => return missing(),
        };
        Ok(vec![zone, source])
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        internal_err!("return_field_from_args is used instead")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(Arc::new(match args.arg_fields[1].data_type() {
            DataType::Timestamp(_, None) => Field::new(self.name(), timestamptz_type(), true),
            DataType::Timestamp(..) => Field::new(self.name(), timestamp_type(), true),
            _ => crate::types::PgType::Timetz.field(self.name(), true),
        }))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let (scalar, rows) = rows(&args);
        let zones = args.args[0].to_array(rows)?;
        let source = args.args[1].to_array(rows)?;
        if matches!(source.data_type(), DataType::Int64 | DataType::Time64(_)) {
            let cx = crate::datetime::Context::of(&args.config_options);
            return output(scalar, timetz_zone(&zones, &source, &cx).map_err(external)?);
        }
        let to_local = matches!(source.data_type(), DataType::Timestamp(_, Some(_)));
        let values = source.as_primitive::<TimestampMicrosecondType>();
        let converted = (0..rows)
            .map(|row| {
                if zones.is_null(row) || source.is_null(row) {
                    return Ok(None);
                }
                let ts = values.value(row);
                if ts == i64::MAX || ts == i64::MIN {
                    return Ok(Some(ts));
                }
                let result = match zones.data_type() {
                    DataType::Interval(_) => {
                        let zone = zones.as_primitive::<IntervalMonthDayNanoType>().value(row);
                        let east = interval_zone(zone)?;
                        match to_local {
                            true => ts.checked_add(east * USECS_PER_SEC),
                            false => ts.checked_sub(east * USECS_PER_SEC),
                        }
                    }
                    _ => {
                        let name = zones.as_string::<i32>().value(row);
                        match (named(name)?, to_local) {
                            (NamedZone::Fixed(east), true) => {
                                ts.checked_add(i64::from(east) * USECS_PER_SEC)
                            }
                            (NamedZone::Fixed(east), false) => {
                                ts.checked_sub(i64::from(east) * USECS_PER_SEC)
                            }
                            (NamedZone::Zone(zone), true) => Some(local(ts, Some(&zone))?),
                            (NamedZone::Zone(zone), false) => {
                                let offset = crate::datetime::zone_offset(&zone, ts);
                                ts.checked_sub(i64::from(offset) * USECS_PER_SEC)
                            }
                        }
                    }
                };
                result
                    .filter(|&v| crate::datetime::valid_timestamp(v) && v != i64::MAX)
                    .map(Some)
                    .ok_or_else(|| out_of_range("timestamp"))
            })
            .collect::<Result<TimestampMicrosecondArray, Refusal>>()
            .map_err(external)?;
        output(
            scalar,
            match to_local {
                true => Arc::new(converted),
                false => Arc::new(converted.with_timezone("UTC")),
            },
        )
    }
}

/// timetz_zone and timetz_izone of each row: `source`'s timetz, or its time read as one in the
/// session's zone today (time_timetz), in the zone of `zones`. A named zone's offset is the one it
/// has now (Postgres's: at the transaction's start).
fn timetz_zone(
    zones: &ArrayRef,
    source: &ArrayRef,
    cx: &crate::datetime::Context,
) -> Result<ArrayRef, Refusal> {
    let key = |row: usize| match source.data_type() {
        DataType::Time64(_) => {
            let time = source.as_primitive::<Time64MicrosecondType>().value(row);
            let (time, zone) = crate::datetime::time_timetz(time, cx);
            crate::timetz::pack(time, zone)
        }
        _ => source.as_primitive::<Int64Type>().value(row),
    };
    let converted = (0..source.len())
        .map(|row| {
            if zones.is_null(row) || source.is_null(row) {
                return Ok(None);
            }
            let east = match zones.data_type() {
                DataType::Interval(_) => {
                    interval_zone(zones.as_primitive::<IntervalMonthDayNanoType>().value(row))?
                }
                _ => match named(zones.as_string::<i32>().value(row))? {
                    NamedZone::Fixed(east) => i64::from(east),
                    NamedZone::Zone(zone) => i64::from(zone_offset(&zone, cx.now())),
                },
            };
            crate::timetz::at_zone(key(row), -east).map(Some)
        })
        .collect::<Result<Int64Array, Refusal>>()?;
    Ok(Arc::new(converted))
}

/// An interval zone's seconds east: finite, without months or days.
fn interval_zone(zone: IntervalMonthDayNano) -> Result<i64, Refusal> {
    let text = || {
        let array: ArrayRef = Arc::new(IntervalMonthDayNanoArray::from(vec![zone]));
        crate::timezone::texts(&array, Default::default())
            .map(|t| t.value(0).to_owned())
            .unwrap_or_default()
    };
    if !finite_interval(zone) {
        return Err(Refusal::new(
            "22023",
            format!("interval time zone \"{}\" must be finite", text()),
        ));
    }
    if zone.months != 0 || zone.days != 0 {
        return Err(Refusal::new(
            "22023",
            format!(
                "interval time zone \"{}\" must not include months or days",
                text()
            ),
        ));
    }
    Ok(interval_time(zone) / USECS_PER_SEC)
}

// ---------------------------------------------------------------------------------------------
// to_timestamp

/// `to_timestamp(seconds)`, a timestamptz of seconds since 1970 to the microsecond, and
/// `to_timestamp(text, format)`, in place of DataFusion's. Stable as the second is: it reads a
/// time without a zone in the session's.
pub fn to_timestamp() -> ScalarUDF {
    ScalarUDF::new_from_impl(ToTimestamp {
        signature: Signature::user_defined(Volatility::Stable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ToTimestamp {
    signature: Signature,
}

impl ScalarUDFImpl for ToTimestamp {
    fn name(&self) -> &str {
        "to_timestamp"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        match types {
            [t] if t.is_numeric() || is_text(t) || *t == DataType::Null => {
                Ok(vec![DataType::Float64])
            }
            [t] => plan_err!("function to_timestamp({t}) does not exist"),
            types => crate::fromchar::coerce_text("to_timestamp", types),
        }
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(timestamptz_type())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        if args.args.len() == 2 {
            return crate::fromchar::timestamps(&args);
        }
        let (scalar, rows) = rows(&args);
        let seconds = args.args[0].to_array(rows)?;
        let seconds = seconds.as_primitive::<Float64Type>();
        let values = (0..rows)
            .map(|row| {
                (!seconds.is_null(row))
                    .then(|| float8_timestamptz(seconds.value(row)))
                    .transpose()
            })
            .collect::<Result<TimestampMicrosecondArray, Refusal>>()
            .map_err(external)?;
        output(scalar, Arc::new(values.with_timezone("UTC")))
    }
}

/// float8_timestamptz: rounded to the microsecond from Postgres's epoch, ±infinity for ±Infinity.
fn float8_timestamptz(seconds: f64) -> Result<i64, Refusal> {
    if seconds.is_nan() {
        return Err(Refusal::new("22008", "timestamp cannot be NaN"));
    }
    if seconds.is_infinite() {
        return Ok(if seconds < 0.0 { i64::MIN } else { i64::MAX });
    }
    const SECS_PER_DAY: f64 = 86_400.0;
    /// The Julian day of 294277-01-01, past Postgres's last timestamp.
    const TIMESTAMP_END_JULIAN: f64 = 109_203_528.0;
    /// 2000-01-01, Postgres's epoch, in seconds since 1970.
    const PG_EPOCH: f64 = 946_684_800.0;
    let unix = f64::from(UNIX_EPOCH_JDATE);
    let range = || {
        Refusal::new(
            "22008",
            format!("timestamp out of range: \"{}\"", format_g(seconds)),
        )
    };
    if seconds < SECS_PER_DAY * -unix || seconds >= SECS_PER_DAY * (TIMESTAMP_END_JULIAN - unix) {
        return Err(range());
    }
    let since_pg_epoch = ((seconds - PG_EPOCH) * 1e6).round_ties_even() as i64;
    since_pg_epoch
        .checked_add((PG_EPOCH as i64) * USECS_PER_SEC)
        .filter(|&v| crate::datetime::valid_timestamp(v) && v != i64::MAX)
        .ok_or_else(range)
}

/// C's `%g`: six significant digits, an exponent below 10⁻⁴ and from 10⁶.
fn format_g(v: f64) -> String {
    if v == 0.0 {
        return "0".to_owned();
    }
    let scientific = format!("{v:.5e}");
    let (mantissa, exponent) = scientific.split_once('e').expect("an exponent");
    let exponent: i32 = exponent.parse().expect("a number");
    let trim = |s: String| match s.contains('.') {
        true => s.trim_end_matches('0').trim_end_matches('.').to_owned(),
        false => s,
    };
    if (-4..6).contains(&exponent) {
        let decimals = (5 - exponent).max(0) as usize;
        trim(format!("{v:.decimals$}"))
    } else {
        let sign = if exponent < 0 { '-' } else { '+' };
        format!("{}e{sign}{:02}", trim(mantissa.to_owned()), exponent.abs())
    }
}

/// C's `%02g` in Postgres's snprintf: one digit padded with a zero, NaN and Infinity spelled out.
fn format_02g(v: f64) -> String {
    match v {
        v if v.is_nan() => "NaN".to_owned(),
        f64::INFINITY => "Infinity".to_owned(),
        f64::NEG_INFINITY => "-Infinity".to_owned(),
        v => format!("{:0>2}", format_g(v)),
    }
}

// ---------------------------------------------------------------------------------------------
// justify_days, justify_hours, justify_interval

const DAYS_PER_MONTH: i32 = 30;

/// justify_days, justify_hours and justify_interval: 30-day months, 24-hour days, and the fields
/// of one sign.
pub fn justify() -> [ScalarUDF; 3] {
    [Justify::Days, Justify::Hours, Justify::Interval].map(|which| {
        ScalarUDF::new_from_impl(JustifyUdf {
            which,
            signature: Signature::user_defined(Volatility::Immutable),
        })
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Justify {
    Days,
    Hours,
    Interval,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct JustifyUdf {
    which: Justify,
    signature: Signature,
}

impl ScalarUDFImpl for JustifyUdf {
    fn name(&self) -> &str {
        match self.which {
            Justify::Days => "justify_days",
            Justify::Hours => "justify_hours",
            Justify::Interval => "justify_interval",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        match types {
            [t] if matches!(t, DataType::Interval(_) | DataType::Null) || is_text(t) => {
                Ok(vec![interval_type()])
            }
            types => missing(self.name(), types),
        }
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(interval_type())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let (scalar, rows) = rows(&args);
        let spans = args.args[0].to_array(rows)?;
        let spans = spans.as_primitive::<IntervalMonthDayNanoType>();
        let values = (0..rows)
            .map(|row| {
                (!spans.is_null(row))
                    .then(|| justify_span(self.which, spans.value(row)))
                    .transpose()
            })
            .collect::<Result<IntervalMonthDayNanoArray, Refusal>>()
            .map_err(external)?;
        output(scalar, Arc::new(values))
    }
}

/// interval_justify_days, interval_justify_hours and interval_justify_interval; ±infinity as they
/// are.
fn justify_span(which: Justify, v: IntervalMonthDayNano) -> Result<IntervalMonthDayNano, Refusal> {
    if !finite_interval(v) {
        return Ok(v);
    }
    let range = || out_of_range("interval");
    let (mut months, mut days, mut time) = (v.months, v.days, interval_time(v));
    // TMODULO: the whole days of the time, toward zero, into the days.
    let whole_days = |days: i32, time: &mut i64| {
        let whole = *time / USECS_PER_DAY;
        *time -= whole * USECS_PER_DAY;
        (i32::try_from(whole).ok())
            .and_then(|whole| days.checked_add(whole))
            .ok_or_else(range)
    };
    let whole_months = |months: i32, days: &mut i32| {
        let whole = *days / DAYS_PER_MONTH;
        *days -= whole * DAYS_PER_MONTH;
        months.checked_add(whole).ok_or_else(range)
    };
    // Days and time of one sign could add up past an int's days: their months go first.
    if which == Justify::Interval && ((days > 0 && time > 0) || (days < 0 && time < 0)) {
        months = whole_months(months, &mut days)?;
    }
    if which != Justify::Days {
        days = whole_days(days, &mut time)?;
    }
    if which != Justify::Hours {
        months = whole_months(months, &mut days)?;
        let time_sign = |positive: bool| {
            which == Justify::Interval && days == 0 && (if positive { time > 0 } else { time < 0 })
        };
        if months > 0 && (days < 0 || time_sign(false)) {
            days += DAYS_PER_MONTH;
            months -= 1;
        } else if months < 0 && (days > 0 || time_sign(true)) {
            days -= DAYS_PER_MONTH;
            months += 1;
        }
    }
    if which != Justify::Days {
        if days > 0 && time < 0 {
            time += USECS_PER_DAY;
            days -= 1;
        } else if days < 0 && time > 0 {
            time -= USECS_PER_DAY;
            days += 1;
        }
    }
    interval(months, days, time)
}

// ---------------------------------------------------------------------------------------------
// age

/// `age(a, b)`: `a` less `b` field by field in the session's calendar, years and months kept;
/// `age(x)` from midnight today. Stable: today is the transaction's (clock.rs), put in when the
/// optimizer simplifies the call.
pub fn age() -> ScalarUDF {
    ScalarUDF::new_from_impl(Age {
        signature: Signature::user_defined(Volatility::Stable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Age {
    signature: Signature,
}

impl ScalarUDFImpl for Age {
    fn name(&self) -> &str {
        "age"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        let unknown = |t: &DataType| is_text(t) || *t == DataType::Null;
        let datetime = |t: &DataType| {
            matches!(
                t,
                DataType::Timestamp(..) | DataType::Date32 | DataType::Date64
            ) || unknown(t)
        };
        if !(1..=2).contains(&types.len()) || !types.iter().all(datetime) {
            return missing("age", types);
        }
        // A timestamptz, or only unknown literals (Postgres's preferred type), make it
        // timestamptz_age; else timestamp_age, which computes a date's age as timestamptz_age
        // would.
        let zoned = types
            .iter()
            .any(|t| matches!(t, DataType::Timestamp(_, Some(_))))
            || types.iter().all(unknown);
        let ty = match zoned {
            true => timestamptz_type(),
            false => timestamp_type(),
        };
        Ok(vec![ty; types.len()])
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(interval_type())
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> DfResult<ExprSimplifyResult> {
        let ([arg], Some(start)) = (args.as_slice(), info.query_execution_start_time()) else {
            return Ok(ExprSimplifyResult::Original(args));
        };
        // Midnight of the session's day, as `current_date::timestamp[tz]`.
        let ty = info.get_data_type(arg)?;
        let session = session(info.config_options())?;
        let today = local(start.timestamp_micros(), session.as_ref())
            .map_err(external)?
            .div_euclid(USECS_PER_DAY);
        let midnight = match &ty {
            DataType::Timestamp(_, Some(name)) => {
                let zone: Tz = name.parse()?;
                let midnight = at(today + i64::from(UNIX_EPOCH_JDATE), 0, Some(&zone));
                ScalarValue::TimestampMicrosecond(
                    Some(midnight.map_err(external)?),
                    Some(name.clone()),
                )
            }
            _ => ScalarValue::TimestampMicrosecond(Some(today * USECS_PER_DAY), None),
        };
        let call = ScalarFunction::new_udf(
            Arc::new(age()),
            vec![Expr::Literal(midnight, None), arg.clone()],
        );
        Ok(ExprSimplifyResult::Simplified(Expr::ScalarFunction(call)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let [a, b] = args.args.as_slice() else {
            return plan_err!("age(x) is computed from the statement's start");
        };
        let (scalar, rows) = rows(&args);
        let (a, b) = (a.to_array(rows)?, b.to_array(rows)?);
        let zone: Option<Tz> = match a.data_type() {
            DataType::Timestamp(_, Some(zone)) => Some(zone.parse()?),
            _ => None,
        };
        let (x, y) = (
            a.as_primitive::<TimestampMicrosecondType>(),
            b.as_primitive::<TimestampMicrosecondType>(),
        );
        let values = (0..rows)
            .map(|row| {
                (!x.is_null(row) && !y.is_null(row))
                    .then(|| age_of(x.value(row), y.value(row), zone.as_ref()))
                    .transpose()
            })
            .collect::<Result<IntervalMonthDayNanoArray, Refusal>>()
            .map_err(external)?;
        output(scalar, Arc::new(values))
    }
}

/// timestamp_age and timestamptz_age: each field of `a` less `b`'s, the ones below zero borrowing
/// from the next (a month's days from the earlier timestamp's month), with the sign of `a - b`;
/// ±infinity where either is infinite, an error for an infinity less itself.
fn age_of<Z: TimeZone>(a: i64, b: i64, zone: Option<&Z>) -> Result<IntervalMonthDayNano, Refusal> {
    match (a, b) {
        (i64::MIN, i64::MIN) | (i64::MAX, i64::MAX) => return Err(out_of_range("interval")),
        (i64::MIN, _) | (_, i64::MAX) => return Ok(INTERVAL_MINUS_INFINITY),
        (i64::MAX, _) | (_, i64::MIN) => return Ok(INTERVAL_INFINITY),
        _ => {}
    }
    let (t1, t2) = (tm(local(a, zone)?), tm(local(b, zone)?));
    let sign = if a < b { -1 } else { 1 };
    let mut usec = sign * (t1.fsec - t2.fsec);
    let mut sec = sign * (t1.sec - t2.sec);
    let mut min = sign * (t1.min - t2.min);
    let mut hour = sign * (t1.hour - t2.hour);
    let mut mday = sign * i64::from(t1.mday - t2.mday);
    let mut mon = sign * i64::from(t1.mon - t2.mon);
    let mut year = sign * (i64::from(t1.year) - i64::from(t2.year));
    while usec < 0 {
        usec += USECS_PER_SEC;
        sec -= 1;
    }
    while sec < 0 {
        sec += 60;
        min -= 1;
    }
    while min < 0 {
        min += 60;
        hour -= 1;
    }
    while hour < 0 {
        hour += 24;
        mday -= 1;
    }
    let earlier = if a < b { &t1 } else { &t2 };
    while mday < 0 {
        mday += i64::from(days_in_month(earlier.year, earlier.mon));
        mon -= 1;
    }
    while mon < 0 {
        mon += 12;
        year -= 1;
    }
    // itm2interval, the sign put back.
    let months = (year * 12 + mon) * sign;
    let time = (hour * USECS_PER_HOUR + min * USECS_PER_MINUTE + sec * USECS_PER_SEC + usec) * sign;
    match (i32::try_from(months), i32::try_from(mday * sign)) {
        (Ok(months), Ok(days)) => interval(months, days, time),
        _ => Err(out_of_range("interval")),
    }
}

// ---------------------------------------------------------------------------------------------
// make_date, make_time, make_timestamp, make_timestamptz, make_interval

/// make_interval's parameters, which a call may name (names.rs puts named ones in place).
pub const INTERVAL_PARAMETERS: [&str; 7] =
    ["years", "months", "weeks", "days", "hours", "mins", "secs"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Make {
    Date,
    Time,
    Timestamp,
    TimestampTz,
    Interval,
}

/// make_date, make_time, make_timestamp, make_timestamptz and make_interval: integer fields, a
/// float8 of seconds, a negative year BC. make_timestamptz without a zone reads the fields in the
/// session's: stable.
pub fn make() -> [ScalarUDF; 5] {
    [
        Make::Date,
        Make::Time,
        Make::Timestamp,
        Make::TimestampTz,
        Make::Interval,
    ]
    .map(|make| {
        let volatility = match make {
            Make::TimestampTz => Volatility::Stable,
            _ => Volatility::Immutable,
        };
        let signature = Signature::user_defined(volatility);
        let signature = match make {
            Make::Interval => signature
                .with_parameter_names(INTERVAL_PARAMETERS.to_vec())
                .expect("a user-defined signature takes names"),
            _ => signature,
        };
        ScalarUDF::new_from_impl(MakeUdf { make, signature })
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct MakeUdf {
    make: Make,
    signature: Signature,
}

impl ScalarUDFImpl for MakeUdf {
    fn name(&self) -> &str {
        match self.make {
            Make::Date => "make_date",
            Make::Time => "make_time",
            Make::Timestamp => "make_timestamp",
            Make::TimestampTz => "make_timestamptz",
            Make::Interval => "make_interval",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        // The integer fields, then whether the float8 of seconds follows; a zone after it.
        let (ints, seconds) = match (self.make, types.len()) {
            (Make::Date, 3) => (3, false),
            (Make::Time, 3) => (2, true),
            (Make::Timestamp, 6) | (Make::TimestampTz, 6 | 7) => (5, true),
            (Make::Interval, n @ 0..=7) => (n.min(6), n == 7),
            _ => return missing(self.name(), types),
        };
        let unknown = |t: &DataType| is_text(t) || *t == DataType::Null;
        let coerced = types.iter().enumerate().map(|(i, t)| match i {
            i if i < ints => (t.is_integer() || unknown(t)).then_some(DataType::Int32),
            i if i == ints && seconds => {
                (t.is_numeric() || unknown(t)).then_some(DataType::Float64)
            }
            _ => unknown(t).then_some(DataType::Utf8),
        });
        match coerced.collect::<Option<Vec<_>>>() {
            Some(coerced) => Ok(coerced),
            None => missing(self.name(), types),
        }
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(match self.make {
            Make::Date => DataType::Date32,
            Make::Time => DataType::Time64(TimeUnit::Microsecond),
            Make::Timestamp => timestamp_type(),
            Make::TimestampTz => timestamptz_type(),
            Make::Interval => interval_type(),
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let (scalar, rows) = rows(&args);
        let arrays = (args.args.iter())
            .map(|a| a.to_array(rows))
            .collect::<DfResult<Vec<_>>>()?;
        let int = |i: usize, row: usize| arrays[i].as_primitive::<Int32Type>().value(row);
        let float = |i: usize, row: usize| arrays[i].as_primitive::<Float64Type>().value(row);
        let present = |row: usize| arrays.iter().all(|a| !a.is_null(row));
        let fields = |row: usize, n: usize| -> [i32; 5] {
            std::array::from_fn(|i| if i < n { int(i, row) } else { 0 })
        };
        let result: ArrayRef = match self.make {
            Make::Date => Arc::new(
                (0..rows)
                    .map(|row| {
                        let [y, m, d, ..] = fields(row, 3);
                        present(row).then(|| make_date(y, m, d)).transpose()
                    })
                    .collect::<Result<Date32Array, Refusal>>()
                    .map_err(external)?,
            ),
            Make::Time => Arc::new(
                (0..rows)
                    .map(|row| {
                        present(row)
                            .then(|| make_time(int(0, row), int(1, row), float(2, row)))
                            .transpose()
                    })
                    .collect::<Result<Time64MicrosecondArray, Refusal>>()
                    .map_err(external)?,
            ),
            Make::Timestamp | Make::TimestampTz => {
                let session = session(&args.config_options)?;
                let zones = arrays.get(6).map(|z| z.as_string::<i32>());
                let values = (0..rows)
                    .map(|row| {
                        if !present(row) {
                            return Ok(None);
                        }
                        let [y, mo, d, h, mi] = fields(row, 5);
                        let local = make_timestamp(y, mo, d, h, mi, float(5, row))?;
                        let instant = match (self.make, zones) {
                            (Make::Timestamp, _) => Ok(local),
                            (_, Some(zones)) => {
                                match crate::datetime::sane_timezone(zones.value(row))? {
                                    NamedZone::Fixed(east) => instant(local, i64::from(east)),
                                    NamedZone::Zone(zone) => {
                                        instant(local, i64::from(zone_offset(&zone, local)))
                                    }
                                }
                            }
                            (_, None) => match &session {
                                Some(zone) => instant(local, i64::from(zone_offset(zone, local))),
                                None => instant(local, 0),
                            },
                        };
                        instant.map(Some)
                    })
                    .collect::<Result<TimestampMicrosecondArray, Refusal>>()
                    .map_err(external)?;
                match self.make {
                    Make::Timestamp => Arc::new(values),
                    _ => Arc::new(values.with_timezone("UTC")),
                }
            }
            Make::Interval => {
                let n = arrays.len();
                Arc::new(
                    (0..rows)
                        .map(|row| {
                            let fields: [i32; 6] =
                                std::array::from_fn(|i| if i < n { int(i, row) } else { 0 });
                            let secs = if n == 7 { float(6, row) } else { 0.0 };
                            present(row)
                                .then(|| make_interval(fields, secs))
                                .transpose()
                        })
                        .collect::<Result<IntervalMonthDayNanoArray, Refusal>>()
                        .map_err(external)?,
                )
            }
        };
        output(scalar, result)
    }
}

/// The instant of local time `local` at `east` seconds east of UTC, in a timestamp's range.
fn instant(local: i64, east: i64) -> Result<i64, Refusal> {
    local
        .checked_sub(east * USECS_PER_SEC)
        .filter(|&v| valid_timestamp(v) && v != i64::MAX)
        .ok_or_else(|| out_of_range("timestamp"))
}

/// ValidateDate of a year, month and day, a negative year BC: the year as Postgres holds it (1 BC
/// is 0), or Err with the year as far as it was converted, which make_date's message shows.
fn valid_fields(year: i32, month: i32, day: i32) -> Result<i32, i32> {
    // There is no year 0 AD or BC.
    let year = match year {
        0 => return Err(0),
        y if y < 0 => y + 1,
        y => y,
    };
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || day > days_in_month(year, month) {
        return Err(year);
    }
    Ok(year)
}

/// make_date, in days since 1970.
fn make_date(year: i32, month: i32, day: i32) -> Result<i32, Refusal> {
    let year = valid_fields(year, month, day).map_err(|year| {
        Refusal::new(
            "22008",
            format!("date field value out of range: {year}-{month:02}-{day:02}"),
        )
    })?;
    date_days(year, month, day).ok_or_else(|| {
        Refusal::new(
            "22008",
            format!("date out of range: {year}-{month:02}-{day:02}"),
        )
    })
}

/// float_time_overflows: a field past its range, or a time past 24:00:00, the seconds rounded to
/// the microsecond first.
fn time_overflows(hour: i32, min: i32, sec: f64) -> bool {
    if !(0..=24).contains(&hour) || !(0..60).contains(&min) || sec.is_nan() {
        return true;
    }
    let micros = (sec * USECS_PER_SEC as f64).round_ties_even();
    if !(0.0..=60.0 * USECS_PER_SEC as f64).contains(&micros) {
        return true;
    }
    time_of(hour, min, micros) > USECS_PER_DAY
}

/// tm2time of fields time_overflows let through.
fn time_of(hour: i32, min: i32, micros: f64) -> i64 {
    (i64::from(hour) * 60 + i64::from(min)) * 60 * USECS_PER_SEC + micros as i64
}

/// make_time, in microseconds since midnight.
fn make_time(hour: i32, min: i32, sec: f64) -> Result<i64, Refusal> {
    if time_overflows(hour, min, sec) {
        return Err(Refusal::new(
            "22008",
            format!(
                "time field value out of range: {hour}:{min:02}:{}",
                format_02g(sec)
            ),
        ));
    }
    Ok(time_of(
        hour,
        min,
        (sec * USECS_PER_SEC as f64).round_ties_even(),
    ))
}

/// make_timestamp_internal: the local time of the fields, in microseconds since 1970.
fn make_timestamp(
    year: i32,
    month: i32,
    day: i32,
    hour: i32,
    min: i32,
    sec: f64,
) -> Result<i64, Refusal> {
    let date = format!("{year}-{month:02}-{day:02}");
    let astronomical = valid_fields(year, month, day)
        .map_err(|_| Refusal::new("22008", format!("date field value out of range: {date}")))?;
    if !valid_julian(astronomical, month) {
        return Err(Refusal::new("22008", format!("date out of range: {date}")));
    }
    let time = make_time(hour, min, sec)?;
    (date2j(astronomical, month, day) - i64::from(UNIX_EPOCH_JDATE))
        .checked_mul(USECS_PER_DAY)
        .and_then(|d| d.checked_add(time))
        .filter(|&v| valid_timestamp(v) && v != i64::MAX)
        .ok_or_else(|| {
            Refusal::new(
                "22008",
                format!(
                    "timestamp out of range: {date} {hour}:{min:02}:{}",
                    format_02g(sec)
                ),
            )
        })
}

/// make_interval: years and months as months, weeks and days as days, the rest as time; finite
/// seconds only.
fn make_interval(fields: [i32; 6], secs: f64) -> Result<IntervalMonthDayNano, Refusal> {
    let range = || out_of_range("interval");
    let [years, months, weeks, days, hours, mins] = fields;
    if !secs.is_finite() {
        return Err(range());
    }
    let months = (years.checked_mul(12))
        .and_then(|m| m.checked_add(months))
        .ok_or_else(range)?;
    let days = (weeks.checked_mul(7))
        .and_then(|d| d.checked_add(days))
        .ok_or_else(range)?;
    let micros = secs * USECS_PER_SEC as f64;
    // float8_mul's overflow.
    if micros.is_infinite() {
        return Err(Refusal::new("22003", "value out of range: overflow"));
    }
    let micros = micros.round_ties_even();
    if !fits_i64(micros) {
        return Err(range());
    }
    let time = (i64::from(hours) * USECS_PER_HOUR + i64::from(mins) * USECS_PER_MINUTE)
        .checked_add(micros as i64)
        .ok_or_else(range)?;
    interval(months, days, time)
}

// ---------------------------------------------------------------------------------------------
// overlaps

/// `overlaps(a, b, c, d)`, SQL's `(a, b) OVERLAPS (c, d)` (vendored datafusion-sql): whether the
/// period from `a` to `b` and the one from `c` to `d` overlap, either end of a period first, `b`
/// and `d` possibly intervals from `a` and `c` (Postgres's SQL functions of `a + b`). A period of
/// timestamptz moves by an interval in the session's zone (timezone::SessionTimeZone).
pub fn overlaps() -> ScalarUDF {
    ScalarUDF::new_from_impl(Overlaps {
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Overlaps {
    signature: Signature,
}

impl ScalarUDFImpl for Overlaps {
    fn name(&self) -> &str {
        "overlaps"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        if types.len() != 4 {
            return missing("overlaps", types);
        }
        let unknown = |t: &DataType| is_text(t) || *t == DataType::Null;
        let time = |t: &DataType| matches!(t, DataType::Time32(_) | DataType::Time64(_));
        let timestamp = |t: &DataType| {
            matches!(
                t,
                DataType::Timestamp(..) | DataType::Date32 | DataType::Date64
            )
        };
        // The periods' type: a timestamptz's, a timestamp's (a date's, which Postgres computes as
        // the same), else a time's. A time at an end beside timestamps is an interval, as
        // Postgres casts it.
        let base = if types
            .iter()
            .any(|t| matches!(t, DataType::Timestamp(_, Some(_))))
        {
            timestamptz_type()
        } else if types.iter().any(timestamp) {
            timestamp_type()
        } else if types.iter().any(time) {
            DataType::Time64(TimeUnit::Microsecond)
        } else if types.contains(&DataType::Int64) {
            // overlaps_timetz: timetzs (the planner, vendored datafusion-sql, refuses bigints),
            // an unknown literal read as one in invoke, no interval.
            return match types.iter().all(|t| unknown(t) || *t == DataType::Int64) {
                true => Ok((types.iter())
                    .map(|t| match t {
                        DataType::Int64 | DataType::Null => DataType::Int64,
                        _ => DataType::Utf8,
                    })
                    .collect()),
                false => missing("overlaps", types),
            };
        } else if types
            .iter()
            .all(|t| unknown(t) || matches!(t, DataType::Interval(_)))
        {
            let types: Vec<&str> = types
                .iter()
                .map(|t| match t {
                    DataType::Interval(_) => "interval",
                    _ => "unknown",
                })
                .collect();
            return Err(external(
                Refusal::new(
                    "42725",
                    format!("function overlaps({}) is not unique", types.join(", ")),
                )
                .hint(
                    "Could not choose a best candidate function. You might need to add explicit \
                     type casts.",
                ),
            ));
        } else {
            return missing("overlaps", types);
        };
        let base_time = time(&base);
        let coerced = types.iter().enumerate().map(|(i, t)| {
            let end = i % 2 == 1;
            match t {
                DataType::Interval(_) if end => Some(interval_type()),
                // An interval of its time, which `end` in invoke makes it: Arrow casts no time to
                // an interval.
                t if end && time(t) && !base_time => Some(DataType::Time64(TimeUnit::Microsecond)),
                t if unknown(t) || (time(t) && base_time) || (timestamp(t) && !base_time) => {
                    Some(base.clone())
                }
                _ => None,
            }
        });
        match coerced.collect::<Option<Vec<_>>>() {
            Some(coerced) => Ok(coerced),
            None => missing("overlaps", types),
        }
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let (scalar, rows) = rows(&args);
        let mut arrays = (args.args.iter())
            .map(|a| a.to_array(rows))
            .collect::<DfResult<Vec<_>>>()?;
        // A timetz's period: an unknown literal's timetz_in, in the session's context.
        if arrays.iter().any(|a| *a.data_type() == DataType::Int64) {
            let cx = crate::datetime::Context::of(&args.config_options);
            for array in &mut arrays {
                if is_text(array.data_type()) {
                    let texts = cast(array, &DataType::Utf8)?;
                    let keys = (texts.as_string::<i32>().iter())
                        .map(|t| t.map(|t| crate::timetz::parse(t, &cx)).transpose())
                        .collect::<Result<Int64Array, Refusal>>()
                        .map_err(external)?;
                    *array = Arc::new(keys);
                }
            }
        }
        let base_time = matches!(arrays[0].data_type(), DataType::Time64(_));
        let zone: Option<Tz> = match arrays[0].data_type() {
            DataType::Timestamp(_, Some(zone)) => Some(zone.parse()?),
            _ => None,
        };
        let value = |i: usize, row: usize| -> Option<i64> {
            let array = &arrays[i];
            (!array.is_null(row)).then(|| match array.data_type() {
                DataType::Time64(_) => array.as_primitive::<Time64MicrosecondType>().value(row),
                // A timetz, whose Int64's order is timetz_cmp's (overlaps_timetz).
                DataType::Int64 => array.as_primitive::<Int64Type>().value(row),
                _ => array.as_primitive::<TimestampMicrosecondType>().value(row),
            })
        };
        // A period's other end: its own, or its start plus its interval.
        let end = |start: usize, row: usize| -> Result<Option<i64>, Refusal> {
            let array = &arrays[start + 1];
            let span = |row: usize| match array.data_type() {
                DataType::Interval(_) => {
                    array.as_primitive::<IntervalMonthDayNanoType>().value(row)
                }
                // A time beside timestamps, which Postgres casts to an interval.
                _ => {
                    let time = array.as_primitive::<Time64MicrosecondType>().value(row);
                    IntervalMonthDayNano::new(0, 0, time * 1_000)
                }
            };
            let is_span = match array.data_type() {
                DataType::Interval(_) => true,
                DataType::Time64(_) => !base_time,
                _ => false,
            };
            if !is_span {
                return Ok(value(start + 1, row));
            }
            let (Some(from), false) = (value(start, row), array.is_null(row)) else {
                return Ok(None);
            };
            let span = span(row);
            match base_time {
                true => time_pl_interval(from, span, true).map(Some),
                false => timestamp_pl_interval(from, span, zone.as_ref()).map(Some),
            }
        };
        let values = (0..rows)
            .map(|row| {
                Ok(overlap(
                    (value(0, row), end(0, row)?),
                    (value(2, row), end(2, row)?),
                ))
            })
            .collect::<Result<BooleanArray, Refusal>>()
            .map_err(external)?;
        output(scalar, Arc::new(values))
    }
}

/// overlaps_timestamp, per the SQL standard: true or false where the ends that are known decide,
/// else null. A period's start is its earlier end, or the one it has.
fn overlap(first: (Option<i64>, Option<i64>), second: (Option<i64>, Option<i64>)) -> Option<bool> {
    let order = |(start, end): (Option<i64>, Option<i64>)| match (start, end) {
        (None, None) => None,
        (Some(only), None) | (None, Some(only)) => Some((only, None)),
        (Some(start), Some(end)) => Some((start.min(end), Some(start.max(end)))),
    };
    let ((s1, e1), (s2, e2)) = (order(first)?, order(second)?);
    match s1.cmp(&s2) {
        std::cmp::Ordering::Greater => {
            if s1 < e2? {
                return Some(true);
            }
            e1.map(|_| false)
        }
        std::cmp::Ordering::Less => {
            if s2 < e1? {
                return Some(true);
            }
            e2.map(|_| false)
        }
        std::cmp::Ordering::Equal => e1.and(e2).map(|_| true),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn g_formats_as_c_does() {
        assert_eq!(format_g(1e20), "1e+20");
        assert_eq!(format_g(1614834367.5), "1.61483e+09");
        assert_eq!(format_g(-1.5e-7), "-1.5e-07");
        assert_eq!(format_g(123.456), "123.456");
    }

    /// Postgres 17: `to_timestamp(0.0000005)` is the epoch (half a microsecond rounds to even),
    /// `to_timestamp(1614834367.1234567)` `.123457`.
    #[test]
    fn seconds_round_to_the_microsecond() {
        assert_eq!(float8_timestamptz(0.0000005).unwrap(), 0);
        assert_eq!(
            float8_timestamptz(1614834367.1234567).unwrap(),
            1_614_834_367_123_457
        );
        assert!(float8_timestamptz(1e20).is_err());
        assert_eq!(float8_timestamptz(f64::NEG_INFINITY).unwrap(), i64::MIN);
    }

    #[test]
    fn units_truncate_as_postgres_does() {
        let ts = |s: &str| {
            chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f")
                .unwrap()
                .and_utc()
                .timestamp_micros()
        };
        let trunc = |unit: &str, s: &str| trunc_timestamp::<Tz>(unit, ts(s), None).unwrap();
        assert_eq!(
            trunc("week", "2021-01-01 05:06:00"),
            ts("2020-12-28 00:00:00")
        );
        assert_eq!(
            trunc("century", "2000-12-31 00:00:00"),
            ts("1901-01-01 00:00:00")
        );
        assert_eq!(
            trunc("quarter", "2021-08-04 00:00:00"),
            ts("2021-07-01 00:00:00")
        );
        assert_eq!(
            trunc("ms", "2021-03-04 05:06:07.123456"),
            ts("2021-03-04 05:06:07.123")
        );
        let v = IntervalMonthDayNano::new(-1234 * 12 + 5, 3, 14_706_789_000_000);
        assert_eq!(
            trunc_interval("decade", v).unwrap(),
            IntervalMonthDayNano::new(-1230 * 12, 0, 0)
        );
        assert_eq!(trunc_interval("week", v).unwrap_err().code, "0A000");
    }
}
