//! Postgres's arithmetic of dates, times, timestamps and intervals (timestamp.c, date.c) where
//! Arrow's differs: a difference of timestamps is an interval of days and time (timestamp_mi), not
//! a Duration; a date with an interval is a timestamp, a time with one a time; a timestamptz moves
//! by days and months in the session's zone, across its daylight-saving changes; an interval
//! multiplies and divides by a float8, its fractions of months and days cascading down; ±infinity
//! as Postgres 17 has them. An unknown literal beside a date, time or timestamp takes the type
//! Postgres's operator resolution gives it.
//!
//! The SQL planner makes the operators these functions (Operators, before type coercion, which
//! refuses `timestamp + '1 day'` and `interval * 2.5`); the leaves get the operators back
//! (vector::LeafDialect), which compute the same.

use std::sync::Arc;

use chrono::{DateTime, Offset, TimeZone};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Date32Array, IntervalMonthDayNanoArray, Time64MicrosecondArray,
    TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Float64Type, Int64Type, IntervalMonthDayNano, IntervalMonthDayNanoType,
    IntervalUnit, Time64MicrosecondType, TimeUnit, TimestampMicrosecondType,
};
use datafusion::common::{DFSchema, DataFusionError, Result as DfResult, ScalarValue, plan_err};
use datafusion::execution::FunctionRegistry;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{
    Cast, ColumnarValue, Expr, ExprSchemable, Operator, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility, binary_expr,
};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::BinaryOperator as SqlOperator;

use crate::datetime::{
    INTERVAL_INFINITY, INTERVAL_MINUS_INFINITY, UNIX_EPOCH_JDATE, USECS_PER_DAY, date2j,
    days_in_month, j2date, valid_timestamp, zone_offset,
};
use crate::server::Refusal;

const USECS_PER_SEC: f64 = 1_000_000.0;
const SECS_PER_DAY: f64 = 86_400.0;
const DAYS_PER_MONTH: f64 = 30.0;

/// Registers the functions and the planner of the operators.
pub fn install(ctx: &SessionContext) -> DfResult<()> {
    for arith in Arith::ALL {
        ctx.register_udf(arith.udf());
    }
    for conversion in Conversion::ALL {
        ctx.register_udf(conversion.udf());
    }
    ctx.state_ref()
        .write()
        .register_expr_planner(Arc::new(Operators))?;
    Ok(())
}

/// The operator a leaf computes for one of these functions.
pub fn leaf_operator_symbol(name: &str) -> Option<&'static str> {
    Arith::ALL
        .into_iter()
        .find(|a| a.name() == name)
        .map(Arith::symbol)
}

/// The functions whose timestamptz argument is read in the session's zone
/// (timezone::SessionTimeZone): its days and months are the zone's.
pub const ZONED: [&str; 2] = [
    Arith::TimestampPlInterval.name(),
    Arith::TimestampMiInterval.name(),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Arith {
    TimestampMi,
    TimestampPlInterval,
    TimestampMiInterval,
    TimeMi,
    TimePlInterval,
    TimeMiInterval,
    IntervalMul,
    IntervalDiv,
    DatePlInt,
    DateMiInt,
}

impl Arith {
    const ALL: [Self; 10] = [
        Self::TimestampMi,
        Self::TimestampPlInterval,
        Self::TimestampMiInterval,
        Self::TimeMi,
        Self::TimePlInterval,
        Self::TimeMiInterval,
        Self::IntervalMul,
        Self::IntervalDiv,
        Self::DatePlInt,
        Self::DateMiInt,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::TimestampMi => "strata_timestamp_mi",
            Self::TimestampPlInterval => "strata_timestamp_pl_interval",
            Self::TimestampMiInterval => "strata_timestamp_mi_interval",
            Self::TimeMi => "strata_time_mi_time",
            Self::TimePlInterval => "strata_time_pl_interval",
            Self::TimeMiInterval => "strata_time_mi_interval",
            Self::IntervalMul => "strata_interval_mul",
            Self::IntervalDiv => "strata_interval_div",
            Self::DatePlInt => "strata_date_pli",
            Self::DateMiInt => "strata_date_mii",
        }
    }

    fn symbol(self) -> &'static str {
        match self {
            Self::TimestampPlInterval | Self::TimePlInterval | Self::DatePlInt => "+",
            Self::TimestampMi
            | Self::TimestampMiInterval
            | Self::TimeMi
            | Self::TimeMiInterval
            | Self::DateMiInt => "-",
            Self::IntervalMul => "*",
            Self::IntervalDiv => "/",
        }
    }

    fn udf(self) -> ScalarUDF {
        ScalarUDF::new_from_impl(ArithUdf {
            arith: self,
            signature: Signature::user_defined(Volatility::Immutable),
        })
    }

    fn call(self, a: Expr, b: Expr) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(self.udf()), vec![a, b]))
    }
}

/// What an operand is to these operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Timestamp,
    TimestampTz,
    Date,
    Time,
    Interval,
    Number,
    /// A text literal, whose type Postgres takes from the operator.
    Unknown,
    Other,
}

impl Kind {
    fn of(e: &Expr, schema: &DFSchema) -> Self {
        if let Expr::Literal(v, _) = e
            && !v.is_null()
            && matches!(v.data_type(), DataType::Utf8 | DataType::Utf8View)
        {
            return Self::Unknown;
        }
        match e.get_type(schema) {
            Ok(DataType::Timestamp(_, None)) => Self::Timestamp,
            Ok(DataType::Timestamp(_, Some(_))) => Self::TimestampTz,
            Ok(DataType::Date32 | DataType::Date64) => Self::Date,
            Ok(DataType::Time32(_) | DataType::Time64(_)) => Self::Time,
            Ok(DataType::Interval(_)) => Self::Interval,
            Ok(ty) if ty.is_numeric() => Self::Number,
            _ if crate::numeric::is_numeric_expr(e, schema) => Self::Number,
            _ => Self::Other,
        }
    }

    fn timestamp(self) -> bool {
        matches!(self, Self::Timestamp | Self::TimestampTz)
    }

    fn data_type(self) -> DataType {
        match self {
            Self::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
            Self::TimestampTz => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Self::Date => DataType::Date32,
            Self::Time => DataType::Time64(TimeUnit::Microsecond),
            Self::Interval => DataType::Interval(IntervalUnit::MonthDayNano),
            Self::Number => DataType::Float64,
            Self::Unknown | Self::Other => DataType::Utf8,
        }
    }
}

fn cast(e: Expr, ty: DataType) -> Expr {
    Expr::Cast(Cast::new(Box::new(e), ty))
}

#[derive(Debug)]
struct Operators;

impl ExprPlanner for Operators {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> DfResult<PlannerResult<RawBinaryExpr>> {
        let op = match expr.op {
            SqlOperator::Plus => Operator::Plus,
            SqlOperator::Minus => Operator::Minus,
            SqlOperator::Multiply => Operator::Multiply,
            SqlOperator::Divide => Operator::Divide,
            // A time compared with an interval is one, Postgres's implicit cast (interval = time).
            SqlOperator::Eq
            | SqlOperator::NotEq
            | SqlOperator::Lt
            | SqlOperator::LtEq
            | SqlOperator::Gt
            | SqlOperator::GtEq => {
                let (l, r) = (Kind::of(&expr.left, schema), Kind::of(&expr.right, schema));
                let mut expr = expr;
                match (l, r) {
                    (Kind::Time, Kind::Interval) => {
                        expr.left = cast(expr.left, interval_type());
                    }
                    (Kind::Interval, Kind::Time) => {
                        expr.right = cast(expr.right, interval_type());
                    }
                    _ => {}
                }
                return Ok(PlannerResult::Original(expr));
            }
            _ => return Ok(PlannerResult::Original(expr)),
        };
        Ok(match plan(&expr.left, op, &expr.right, schema)? {
            Some(planned) => PlannerResult::Planned(planned),
            None => PlannerResult::Original(expr),
        })
    }
}

/// `left op right` as Postgres resolves and computes it; None where DataFusion's operator is
/// Postgres's.
fn plan(left: &Expr, op: Operator, right: &Expr, schema: &DFSchema) -> DfResult<Option<Expr>> {
    use Kind::*;
    let (mut l, mut r) = (Kind::of(left, schema), Kind::of(right, schema));
    let (mut left, mut right) = (left.clone(), right.clone());
    let datetime = |k: Kind| matches!(k, Timestamp | TimestampTz | Date | Time | Interval);
    // An unknown literal is first taken as the other operand's type; where that operator does not
    // exist, as the one the operator's other candidates agree on (an interval, a float8).
    let unknown = match (op, l, r) {
        (Operator::Minus, k, Unknown) if datetime(k) => Some((false, k)),
        (Operator::Minus, Unknown, k) if datetime(k) => Some((true, k)),
        (Operator::Plus, Date, Unknown) | (Operator::Plus, Unknown, Date) => {
            let (a, b) = match l {
                Date => ("date", "unknown"),
                _ => ("unknown", "date"),
            };
            return Err(crate::resolution::not_unique_operator(a, "+", b));
        }
        (Operator::Plus, k, Unknown) if datetime(k) => Some((false, Interval)),
        (Operator::Plus, Unknown, k) if datetime(k) => Some((true, Interval)),
        (Operator::Multiply | Operator::Divide, Interval, Unknown) => Some((false, Number)),
        (Operator::Multiply, Unknown, Interval) => Some((true, Number)),
        _ => None,
    };
    match unknown {
        Some((false, k)) => (right, r) = (cast(right, k.data_type()), k),
        Some((true, k)) => (left, l) = (cast(left, k.data_type()), k),
        None => {}
    }
    let timestamp = |e: Expr, k: Kind, zoned: bool| match (k, zoned) {
        (TimestampTz, _) => e,
        (_, true) => cast(e, TimestampTz.data_type()),
        _ => cast(e, Timestamp.data_type()),
    };
    let float = |e: Expr| cast(e, DataType::Float64);
    // date_pli and date_mii take an int4: an int2 casts to it, an integer literal that fits is
    // one (pg_int_literals runs later), an int8 does not.
    let integer = |e: &Expr| match e {
        Expr::Literal(ScalarValue::Int64(Some(n)), _) => i32::try_from(*n).is_ok(),
        Expr::Negative(n) => matches!(n.as_ref(),
            Expr::Literal(ScalarValue::Int64(Some(n)), _) if i32::try_from(-*n).is_ok()),
        e => matches!(
            e.get_type(schema),
            Ok(DataType::Int8 | DataType::Int16 | DataType::Int32)
        ),
    };
    let planned = match (op, l, r) {
        // Arrow's date + integer goes through chrono, which ends at year 262142.
        (Operator::Plus, Date, Number) if integer(&right) => Arith::DatePlInt.call(left, right),
        (Operator::Plus, Number, Date) if integer(&left) => Arith::DatePlInt.call(right, left),
        (Operator::Minus, Date, Number) if integer(&right) => Arith::DateMiInt.call(left, right),
        (Operator::Minus, Date, Date) => cast(binary_expr(left, op, right), DataType::Int32),
        (Operator::Minus, a, b) if (a.timestamp() || a == Date) && (b.timestamp() || b == Date) => {
            let zoned = a == TimestampTz || b == TimestampTz;
            Arith::TimestampMi.call(timestamp(left, a, zoned), timestamp(right, b, zoned))
        }
        (Operator::Plus, a, Interval) if a.timestamp() || a == Date => {
            Arith::TimestampPlInterval.call(timestamp(left, a, false), right)
        }
        (Operator::Plus, Interval, b) if b.timestamp() || b == Date => {
            Arith::TimestampPlInterval.call(timestamp(right, b, false), left)
        }
        (Operator::Minus, a, Interval) if a.timestamp() || a == Date => {
            Arith::TimestampMiInterval.call(timestamp(left, a, false), right)
        }
        (Operator::Minus, Time, Time) => Arith::TimeMi.call(left, right),
        (Operator::Plus, Time, Interval) => Arith::TimePlInterval.call(left, right),
        (Operator::Plus, Interval, Time) => Arith::TimePlInterval.call(right, left),
        (Operator::Minus, Time, Interval) => Arith::TimeMiInterval.call(left, right),
        (Operator::Multiply, Interval, Number) => Arith::IntervalMul.call(left, float(right)),
        (Operator::Multiply, Number, Interval) => Arith::IntervalMul.call(right, float(left)),
        (Operator::Divide, Interval, Number) => Arith::IntervalDiv.call(left, float(right)),
        _ if unknown.is_some() => binary_expr(left, op, right),
        // Postgres has no other operator of a date, time or interval with a number.
        (_, a, Number) | (_, Number, a) if datetime(a) => {
            return Err(crate::resolution::no_such_operator(
                &left, op, &right, schema,
            ));
        }
        _ => return Ok(None),
    };
    Ok(Some(planned))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ArithUdf {
    arith: Arith,
    signature: Signature,
}

fn interval_type() -> DataType {
    DataType::Interval(IntervalUnit::MonthDayNano)
}

fn time_type() -> DataType {
    DataType::Time64(TimeUnit::Microsecond)
}

impl ScalarUDFImpl for ArithUdf {
    fn name(&self) -> &str {
        self.arith.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        let name = self.name();
        let [a, b] = types else {
            return plan_err!("{name} takes two arguments");
        };
        let timestamp = |t: &DataType, other: &DataType| match (t, other) {
            (DataType::Timestamp(_, zone), _) => {
                Ok(DataType::Timestamp(TimeUnit::Microsecond, zone.clone()))
            }
            (DataType::Null, DataType::Timestamp(_, zone)) => {
                Ok(DataType::Timestamp(TimeUnit::Microsecond, zone.clone()))
            }
            (DataType::Null, _) => Ok(DataType::Timestamp(TimeUnit::Microsecond, None)),
            _ => plan_err!("{name} of {t}"),
        };
        let interval = |t: &DataType| match t {
            DataType::Interval(_) | DataType::Null => Ok(interval_type()),
            _ => plan_err!("{name} of {t}"),
        };
        let time = |t: &DataType| match t {
            DataType::Time32(_) | DataType::Time64(_) | DataType::Null => Ok(time_type()),
            _ => plan_err!("{name} of {t}"),
        };
        Ok(match self.arith {
            Arith::TimestampMi => vec![timestamp(a, b)?, timestamp(b, a)?],
            Arith::TimestampPlInterval | Arith::TimestampMiInterval => {
                vec![timestamp(a, &DataType::Null)?, interval(b)?]
            }
            Arith::TimeMi => vec![time(a)?, time(b)?],
            Arith::TimePlInterval | Arith::TimeMiInterval => vec![time(a)?, interval(b)?],
            Arith::IntervalMul | Arith::IntervalDiv => vec![interval(a)?, DataType::Float64],
            Arith::DatePlInt | Arith::DateMiInt => vec![DataType::Date32, DataType::Int64],
        })
    }

    fn return_type(&self, args: &[DataType]) -> DfResult<DataType> {
        Ok(match self.arith {
            Arith::TimestampMi | Arith::TimeMi | Arith::IntervalMul | Arith::IntervalDiv => {
                interval_type()
            }
            // An instant, typed as a timestamptz column's whatever zone SessionTimeZone gave the
            // argument.
            Arith::TimestampPlInterval | Arith::TimestampMiInterval => match args.first() {
                Some(DataType::Timestamp(_, Some(_))) => {
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
                }
                _ => DataType::Timestamp(TimeUnit::Microsecond, None),
            },
            Arith::TimePlInterval | Arith::TimeMiInterval => time_type(),
            Arith::DatePlInt | Arith::DateMiInt => DataType::Date32,
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let a = args.args[0].to_array(rows)?;
        let b = args.args[1].to_array(rows)?;
        let output = compute(self.arith, &a, &b, rows)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

fn compute(arith: Arith, a: &ArrayRef, b: &ArrayRef, rows: usize) -> Result<ArrayRef, Refusal> {
    let arrow = |e: datafusion::arrow::error::ArrowError| Refusal::new("XX000", e.to_string());
    let present = |row: usize| !a.is_null(row) && !b.is_null(row);
    Ok(match arith {
        Arith::TimestampMi => {
            let (x, y) = (micros(a).map_err(arrow)?, micros(b).map_err(arrow)?);
            let values = (0..rows)
                .map(|row| {
                    present(row)
                        .then(|| timestamp_mi(x.value(row), y.value(row)))
                        .transpose()
                })
                .collect::<Result<IntervalMonthDayNanoArray, _>>()?;
            Arc::new(values)
        }
        Arith::TimestampPlInterval | Arith::TimestampMiInterval => {
            let x = micros(a).map_err(arrow)?;
            let spans = b.as_primitive::<IntervalMonthDayNanoType>();
            let zone = match a.data_type() {
                DataType::Timestamp(_, Some(zone)) => Some(
                    zone.parse::<Tz>()
                        .map_err(|e| Refusal::new("22023", e.to_string()))?,
                ),
                _ => None,
            };
            let negate = arith == Arith::TimestampMiInterval;
            let values = (0..rows)
                .map(|row| {
                    present(row)
                        .then(|| {
                            let span = spans.value(row);
                            let span = match negate {
                                true => interval_um(span)?,
                                false => span,
                            };
                            timestamp_pl_interval(x.value(row), span, zone.as_ref())
                        })
                        .transpose()
                })
                .collect::<Result<TimestampMicrosecondArray, _>>()?;
            match zone {
                Some(_) => Arc::new(values.with_timezone("UTC")),
                None => Arc::new(values),
            }
        }
        Arith::TimeMi => {
            let (x, y) = (
                a.as_primitive::<Time64MicrosecondType>(),
                b.as_primitive::<Time64MicrosecondType>(),
            );
            let values = (0..rows)
                .map(|row| {
                    present(row).then(|| {
                        IntervalMonthDayNano::new(0, 0, (x.value(row) - y.value(row)) * 1_000)
                    })
                })
                .collect::<IntervalMonthDayNanoArray>();
            Arc::new(values)
        }
        Arith::TimePlInterval | Arith::TimeMiInterval => {
            let x = a.as_primitive::<Time64MicrosecondType>();
            let spans = b.as_primitive::<IntervalMonthDayNanoType>();
            let plus = arith == Arith::TimePlInterval;
            let values = (0..rows)
                .map(|row| {
                    present(row)
                        .then(|| time_pl_interval(x.value(row), spans.value(row), plus))
                        .transpose()
                })
                .collect::<Result<Time64MicrosecondArray, _>>()?;
            Arc::new(values)
        }
        Arith::IntervalMul | Arith::IntervalDiv => {
            let spans = a.as_primitive::<IntervalMonthDayNanoType>();
            let factors = b.as_primitive::<Float64Type>();
            let values = (0..rows)
                .map(|row| {
                    present(row)
                        .then(|| {
                            let (span, factor) = (spans.value(row), factors.value(row));
                            match arith {
                                Arith::IntervalMul => interval_mul(span, factor),
                                _ => interval_div(span, factor),
                            }
                        })
                        .transpose()
                })
                .collect::<Result<IntervalMonthDayNanoArray, _>>()?;
            Arc::new(values)
        }
        Arith::DatePlInt | Arith::DateMiInt => {
            let dates = a.as_primitive::<Date32Type>();
            let days = b.as_primitive::<Int64Type>();
            let values = (0..rows)
                .map(|row| {
                    present(row)
                        .then(|| {
                            let days = days.value(row);
                            let days = match arith {
                                Arith::DateMiInt => days.checked_neg(),
                                _ => Some(days),
                            };
                            date_pli(dates.value(row), days)
                        })
                        .transpose()
                })
                .collect::<Result<Date32Array, _>>()?;
            Arc::new(values)
        }
    })
}

/// Postgres's casts between time and interval, which Arrow has not: time_interval, the time's
/// microseconds as the interval's time; interval_time, the interval's time within a day, its
/// months and days dropped (pgtypes's Casts rule plans them; the leaves cast).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Conversion {
    TimeInterval,
    IntervalTime,
}

impl Conversion {
    const ALL: [Self; 2] = [Self::TimeInterval, Self::IntervalTime];

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::TimeInterval => "strata_time_interval",
            Self::IntervalTime => "strata_interval_time",
        }
    }

    /// The type the leaves cast to.
    pub(crate) fn leaf_type(name: &str) -> Option<&'static str> {
        Self::ALL
            .into_iter()
            .find(|c| c.name() == name)
            .map(|c| match c {
                Self::TimeInterval => "interval",
                Self::IntervalTime => "time",
            })
    }

    fn udf(self) -> ScalarUDF {
        ScalarUDF::new_from_impl(ConversionUdf {
            conversion: self,
            signature: Signature::user_defined(Volatility::Immutable),
        })
    }

    pub(crate) fn call(self, e: Expr) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(self.udf()), vec![e]))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ConversionUdf {
    conversion: Conversion,
    signature: Signature,
}

impl ScalarUDFImpl for ConversionUdf {
    fn name(&self) -> &str {
        self.conversion.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        let name = self.name();
        match (self.conversion, types) {
            (
                Conversion::TimeInterval,
                [DataType::Time32(_) | DataType::Time64(_) | DataType::Null],
            ) => Ok(vec![time_type()]),
            (Conversion::IntervalTime, [DataType::Interval(_) | DataType::Null]) => {
                Ok(vec![interval_type()])
            }
            _ => plan_err!("{name} of {types:?}"),
        }
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(match self.conversion {
            Conversion::TimeInterval => interval_type(),
            Conversion::IntervalTime => time_type(),
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = args.args[0].to_array(if scalar { 1 } else { args.number_rows })?;
        let output: ArrayRef = match self.conversion {
            Conversion::TimeInterval => Arc::new(
                (input.as_primitive::<Time64MicrosecondType>().iter())
                    .map(|t| t.map(|t| IntervalMonthDayNano::new(0, 0, t * 1_000)))
                    .collect::<IntervalMonthDayNanoArray>(),
            ),
            Conversion::IntervalTime => Arc::new(
                (input.as_primitive::<IntervalMonthDayNanoType>().iter())
                    .map(|v| {
                        v.map(|v| match finite_interval(v) {
                            true => Ok(interval_time(v).rem_euclid(USECS_PER_DAY)),
                            false => Err(Refusal::new(
                                "22008",
                                "cannot convert infinite interval to time",
                            )),
                        })
                        .transpose()
                    })
                    .collect::<Result<Time64MicrosecondArray, _>>()
                    .map_err(|e| DataFusionError::External(Box::new(e)))?,
            ),
        };
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

/// date_pli: an infinite date stays itself; past Postgres's dates is 22008.
fn date_pli(date: i32, days: Option<i64>) -> Result<i32, Refusal> {
    if date == i32::MAX || date == i32::MIN {
        return Ok(date);
    }
    days.and_then(|days| i64::from(date).checked_add(days))
        .and_then(|day| i32::try_from(day).ok())
        .filter(|&day| crate::datetime::valid_date(day))
        .ok_or_else(|| out_of_range("date"))
}

/// A timestamp array's microseconds since 1970, whatever its zone.
fn micros(
    array: &ArrayRef,
) -> Result<TimestampMicrosecondArray, datafusion::arrow::error::ArrowError> {
    let micros =
        datafusion::arrow::compute::cast(array, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
    Ok(micros.as_primitive::<TimestampMicrosecondType>().clone())
}

pub(crate) fn out_of_range(what: &str) -> Refusal {
    Refusal::new("22008", format!("{what} out of range"))
}

pub(crate) fn finite_interval(v: IntervalMonthDayNano) -> bool {
    v != INTERVAL_INFINITY && v != INTERVAL_MINUS_INFINITY
}

/// An interval's time in microseconds, which is what Postgres holds.
pub(crate) fn interval_time(v: IntervalMonthDayNano) -> i64 {
    v.nanoseconds / 1_000
}

/// An interval of `months`, `days` and `time` microseconds, in range of Arrow's nanoseconds.
pub(crate) fn interval(months: i32, days: i32, time: i64) -> Result<IntervalMonthDayNano, Refusal> {
    let nanos = time
        .checked_mul(1_000)
        .ok_or_else(|| out_of_range("interval"))?;
    let v = IntervalMonthDayNano::new(months, days, nanos);
    match finite_interval(v) {
        true => Ok(v),
        false => Err(out_of_range("interval")),
    }
}

/// interval_um_internal: every field negated; ±infinity the other.
fn interval_um(v: IntervalMonthDayNano) -> Result<IntervalMonthDayNano, Refusal> {
    if v == INTERVAL_INFINITY {
        return Ok(INTERVAL_MINUS_INFINITY);
    }
    if v == INTERVAL_MINUS_INFINITY {
        return Ok(INTERVAL_INFINITY);
    }
    let negated = (
        v.months.checked_neg(),
        v.days.checked_neg(),
        interval_time(v).checked_neg(),
    );
    match negated {
        (Some(months), Some(days), Some(time)) => interval(months, days, time),
        _ => Err(out_of_range("interval")),
    }
}

/// timestamp_mi: the difference as days and time of one sign (interval_justify_hours), ±infinity
/// where either is infinite, an error for an infinity less itself.
fn timestamp_mi(a: i64, b: i64) -> Result<IntervalMonthDayNano, Refusal> {
    let end = |v: i64| match v {
        i64::MAX => Some(true),
        i64::MIN => Some(false),
        _ => None,
    };
    match (end(a), end(b)) {
        (Some(x), Some(y)) if x == y => return Err(out_of_range("interval")),
        (Some(true), _) | (_, Some(false)) => return Ok(INTERVAL_INFINITY),
        (Some(false), _) | (_, Some(true)) => return Ok(INTERVAL_MINUS_INFINITY),
        (None, None) => {}
    }
    let time = a.checked_sub(b).ok_or_else(|| out_of_range("interval"))?;
    // TMODULO truncates toward zero: the days and the rest have the same sign.
    interval(0, (time / USECS_PER_DAY) as i32, time % USECS_PER_DAY)
}

/// The local time, in microseconds since 1970, of instant `ts` in `zone`; `ts` itself without one.
pub(crate) fn local<Z: TimeZone>(ts: i64, zone: Option<&Z>) -> Result<i64, Refusal> {
    let Some(zone) = zone else {
        return Ok(ts);
    };
    let utc = DateTime::from_timestamp_micros(ts).ok_or_else(|| out_of_range("timestamp"))?;
    let offset = zone
        .offset_from_utc_datetime(&utc.naive_utc())
        .fix()
        .local_minus_utc();
    Ok(ts + i64::from(offset) * 1_000_000)
}

/// tm2timestamp of the date of Julian day `julian` at `time` in `zone` (DetermineTimeZoneOffset):
/// the instant, or the local time without a zone.
pub(crate) fn at<Z: TimeZone>(julian: i64, time: i64, zone: Option<&Z>) -> Result<i64, Refusal> {
    let local = (julian - i64::from(UNIX_EPOCH_JDATE))
        .checked_mul(USECS_PER_DAY)
        .and_then(|d| d.checked_add(time))
        .ok_or_else(|| out_of_range("timestamp"))?;
    let ts = match zone {
        Some(zone) => local.checked_sub(i64::from(zone_offset(zone, local)) * 1_000_000),
        None => Some(local),
    };
    ts.filter(|&ts| valid_timestamp(ts) && ts != i64::MAX)
        .ok_or_else(|| out_of_range("timestamp"))
}

/// timestamp_pl_interval and timestamptz_pl_interval_internal: the months, then the days, in the
/// calendar of `zone` (the month's last day where the month is shorter), then the time.
pub(crate) fn timestamp_pl_interval<Z: TimeZone>(
    ts: i64,
    span: IntervalMonthDayNano,
    zone: Option<&Z>,
) -> Result<i64, Refusal> {
    if span == INTERVAL_MINUS_INFINITY {
        return match ts == i64::MAX {
            true => Err(out_of_range("timestamp")),
            false => Ok(i64::MIN),
        };
    }
    if span == INTERVAL_INFINITY {
        return match ts == i64::MIN {
            true => Err(out_of_range("timestamp")),
            false => Ok(i64::MAX),
        };
    }
    if ts == i64::MAX || ts == i64::MIN {
        return Ok(ts);
    }
    let mut ts = ts;
    let split = |ts: i64| -> Result<(i64, i64), Refusal> {
        let local = local(ts, zone)?;
        Ok((
            local.div_euclid(USECS_PER_DAY) + i64::from(UNIX_EPOCH_JDATE),
            local.rem_euclid(USECS_PER_DAY),
        ))
    };
    if span.months != 0 {
        let (julian, time) = split(ts)?;
        let (mut year, month, mut day) = j2date(julian);
        let mut month = month
            .checked_add(span.months)
            .ok_or_else(|| out_of_range("timestamp"))?;
        if month > 12 {
            year += (month - 1) / 12;
            month = (month - 1) % 12 + 1;
        } else if month < 1 {
            year += month / 12 - 1;
            month = month % 12 + 12;
        }
        day = day.min(days_in_month(year, month));
        ts = at(date2j(year, month, day), time, zone)?;
    }
    if span.days != 0 {
        let (julian, time) = split(ts)?;
        let julian = julian + i64::from(span.days);
        if julian < 0 {
            return Err(out_of_range("timestamp"));
        }
        ts = at(julian, time, zone)?;
    }
    ts.checked_add(interval_time(span))
        .filter(|&ts| valid_timestamp(ts) && ts != i64::MAX)
        .ok_or_else(|| out_of_range("timestamp"))
}

/// time_pl_interval and time_mi_interval: the interval's time only, around the clock.
pub(crate) fn time_pl_interval(
    time: i64,
    span: IntervalMonthDayNano,
    plus: bool,
) -> Result<i64, Refusal> {
    if !finite_interval(span) {
        return Err(Refusal::new(
            "22008",
            match plus {
                true => "cannot add infinite interval to time",
                false => "cannot subtract infinite interval from time",
            },
        ));
    }
    let result = match plus {
        true => time.wrapping_add(interval_time(span)),
        false => time.wrapping_sub(interval_time(span)),
    };
    Ok(result.rem_euclid(USECS_PER_DAY))
}

/// TSROUND: to the microsecond, where a double's error would leave a whole number a hair off.
fn tsround(v: f64) -> f64 {
    (v * USECS_PER_SEC).round_ties_even() / USECS_PER_SEC
}

fn fits_i32(v: f64) -> bool {
    !v.is_nan() && v >= f64::from(i32::MIN) && v < -f64::from(i32::MIN)
}

pub(crate) fn fits_i64(v: f64) -> bool {
    !v.is_nan() && v >= i64::MIN as f64 && v < -(i64::MIN as f64)
}

/// interval_cmp_value's sign: a month as 30 days, a day as 24 hours.
fn interval_sign(v: IntervalMonthDayNano) -> i32 {
    let span = (i128::from(v.months) * 30 + i128::from(v.days)) * i128::from(USECS_PER_DAY)
        + i128::from(interval_time(v));
    span.signum() as i32
}

/// interval_mul: each field times the factor, the fractions of months and days cascaded down to
/// days and time.
fn interval_mul(span: IntervalMonthDayNano, factor: f64) -> Result<IntervalMonthDayNano, Refusal> {
    let range = || out_of_range("interval");
    if factor.is_nan() {
        return Err(range());
    }
    if !finite_interval(span) {
        if factor == 0.0 {
            return Err(range());
        }
        return match factor < 0.0 {
            true => interval_um(span),
            false => Ok(span),
        };
    }
    if factor.is_infinite() {
        let sign = interval_sign(span);
        if sign == 0 {
            return Err(range());
        }
        return Ok(match factor * f64::from(sign) < 0.0 {
            true => INTERVAL_MINUS_INFINITY,
            false => INTERVAL_INFINITY,
        });
    }
    scale(span, |v| v * factor)
}

/// interval_div: interval_mul's cascade, of each field divided.
pub(crate) fn interval_div(
    span: IntervalMonthDayNano,
    factor: f64,
) -> Result<IntervalMonthDayNano, Refusal> {
    let range = || out_of_range("interval");
    if factor == 0.0 {
        return Err(Refusal::new("22012", "division by zero"));
    }
    if factor.is_nan() {
        return Err(range());
    }
    if !finite_interval(span) {
        if factor.is_infinite() {
            return Err(range());
        }
        return match factor < 0.0 {
            true => interval_um(span),
            false => Ok(span),
        };
    }
    scale(span, |v| v / factor)
}

/// The arithmetic interval_mul and interval_div share, of `by` each field.
fn scale(
    span: IntervalMonthDayNano,
    by: impl Fn(f64) -> f64,
) -> Result<IntervalMonthDayNano, Refusal> {
    let range = || out_of_range("interval");
    let months = by(f64::from(span.months));
    if !fits_i32(months) {
        return Err(range());
    }
    let result_months = months as i32;
    let days = by(f64::from(span.days));
    if !fits_i32(days) {
        return Err(range());
    }
    let mut result_days = days as i32;
    let month_remainder_days = tsround((months - f64::from(result_months)) * DAYS_PER_MONTH);
    let mut sec_remainder = tsround(
        (days - f64::from(result_days) + month_remainder_days
            - f64::from(month_remainder_days as i32))
            * SECS_PER_DAY,
    );
    if sec_remainder.abs() >= SECS_PER_DAY {
        let whole = (sec_remainder / SECS_PER_DAY) as i32;
        result_days = result_days.checked_add(whole).ok_or_else(range)?;
        sec_remainder -= f64::from(whole) * SECS_PER_DAY;
    }
    result_days = result_days
        .checked_add(month_remainder_days as i32)
        .ok_or_else(range)?;
    let time = (by(interval_time(span) as f64) + sec_remainder * USECS_PER_SEC).round_ties_even();
    if !fits_i64(time) {
        return Err(range());
    }
    interval(result_months, result_days, time as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn iv(months: i32, days: i32, micros: i64) -> IntervalMonthDayNano {
        IntervalMonthDayNano::new(months, days, micros * 1_000)
    }

    /// Postgres 17's answers: `interval '1 year 2 mons 3 days 04:05:06.789' * 1.37` is
    /// `1 year 7 mons 9 days 17:50:12.30093` and `/ 1.37` is `10 mons 8 days 21:12:03.197974`.
    #[test]
    fn fractions_cascade_as_postgres_does() {
        let span = iv(14, 3, 14_706_789_000);
        assert_eq!(interval_mul(span, 1.37).unwrap(), iv(19, 9, 64_212_300_930));
        assert_eq!(interval_div(span, 1.37).unwrap(), iv(10, 8, 76_323_197_974));
        assert_eq!(
            interval_div(iv(1, 0, 0), 7.0).unwrap(),
            iv(0, 4, 24_685_689_600)
        );
        assert!(interval_mul(iv(0, 1, 0), 1e10).is_err());
        assert_eq!(interval_div(iv(0, 1, 0), 0.0).unwrap_err().code, "22012");
    }

    #[test]
    fn infinities() {
        assert_eq!(
            interval_mul(INTERVAL_INFINITY, -2.0).unwrap(),
            INTERVAL_MINUS_INFINITY
        );
        assert!(interval_mul(INTERVAL_INFINITY, 0.0).is_err());
        assert_eq!(
            interval_mul(iv(0, -1, 0), f64::INFINITY).unwrap(),
            INTERVAL_MINUS_INFINITY
        );
        assert!(timestamp_mi(i64::MAX, i64::MAX).is_err());
        assert_eq!(timestamp_mi(0, i64::MIN).unwrap(), INTERVAL_INFINITY);
        assert!(timestamp_pl_interval(i64::MIN, INTERVAL_INFINITY, None::<&Tz>).is_err());
        assert!(time_pl_interval(0, INTERVAL_INFINITY, true).is_err());
    }

    /// New York moved its clocks forward on 2021-03-14: a day after noon on the 13th is noon on the
    /// 14th, 23 hours later.
    #[test]
    fn days_are_the_zones() {
        let zone: Tz = "America/New_York".parse().unwrap();
        let noon = 1_615_654_800_000_000; // 2021-03-13 12:00-05
        let day = timestamp_pl_interval(noon, iv(0, 1, 0), Some(&zone)).unwrap();
        assert_eq!(day - noon, 23 * 3_600_000_000);
        let hours = timestamp_pl_interval(noon, iv(0, 0, 24 * 3_600_000_000), Some(&zone)).unwrap();
        assert_eq!(hours - noon, 24 * 3_600_000_000);
        // 2021-01-31 + 1 mon is the last of February.
        let jan31 = 1_612_051_200_000_000;
        let feb28 = timestamp_pl_interval(jan31, iv(1, 0, 0), None::<&Tz>).unwrap();
        assert_eq!(feb28 - jan31, 28 * USECS_PER_DAY);
    }
}
