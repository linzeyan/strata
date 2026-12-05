//! timetz, Postgres's time with time zone (date.c's timetz_*): a time of day and its zone's
//! offset, held as one Int64 marked as timetz (pgtypes::mark) whose integer order is timetz_cmp's:
//! the instant in UTC first, then the zone. Equal integers are equal times in equal zones, as
//! timetz_eq has it (`12:00+08` is not `04:00+00`), so sorting, grouping and hashing take the
//! Int64 as it is.

use std::sync::Arc;

use bytes::BytesMut;
use datafusion::arrow::array::{
    ArrayRef, AsArray, Date32Array, Int64Array, IntervalMonthDayNanoArray,
    TimestampMicrosecondArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, IntervalMonthDayNano, IntervalUnit, TimeUnit,
};
use datafusion::common::internal_err;
use datafusion::common::{DFSchema, DataFusionError, Result as DfResult, ScalarValue};
use datafusion::logical_expr::expr::{Cast, ScalarFunction};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ExprSchemable, Operator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::BinaryOperator;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type, to_sql_checked};

use crate::server::Refusal;
use crate::types::PgType;

type BoxError = Box<dyn std::error::Error + Sync + Send>;

const USECS_PER_SEC: i64 = 1_000_000;
const USECS_PER_DAY: i64 = 86_400 * USECS_PER_SEC;
/// TZDISP_LIMIT less a second: 15:59:59, the largest offset Postgres takes.
pub const MAX_ZONE: i32 = 15 * 3600 + 59 * 60 + 59;
/// The zone's bits under the instant: 2 × MAX_ZONE + 1 values.
const ZONE_BITS: u32 = 17;

/// The Int64 of a time of day (microseconds since midnight, up to 24:00:00) in a zone (seconds
/// west of UTC, as Postgres keeps it).
pub fn pack(time: i64, zone: i32) -> i64 {
    let utc = time + i64::from(zone) * USECS_PER_SEC;
    (utc << ZONE_BITS) | i64::from(zone + MAX_ZONE)
}

/// The time of day and zone `pack` made `key` of.
pub fn unpack(key: i64) -> (i64, i32) {
    let zone = (key & ((1 << ZONE_BITS) - 1)) as i32 - MAX_ZONE;
    let utc = key >> ZONE_BITS;
    (utc - i64::from(zone) * USECS_PER_SEC, zone)
}

/// timetz_in of `text` in the session's context.
pub fn parse(text: &str, cx: &crate::datetime::Context) -> Result<i64, Refusal> {
    let (time, zone) = crate::datetime::timetz_in(text, cx)?;
    Ok(pack(time, zone))
}

/// timetz_out: `04:05:06+08`, `04:05:06.5-03:30`, `24:00:00+05:30:15`.
pub fn format(key: i64) -> String {
    let (time, zone) = unpack(key);
    let mut text = crate::datetime::time_text(time);
    // EncodeTimezone: a zone west of UTC is negative.
    text.push(if zone <= 0 { '+' } else { '-' });
    let west = zone.abs();
    let (hours, minutes, seconds) = (west / 3600, west / 60 % 60, west % 60);
    text.push_str(&match (minutes, seconds) {
        (0, 0) => format!("{hours:02}"),
        (_, 0) => format!("{hours:02}:{minutes:02}"),
        _ => format!("{hours:02}:{minutes:02}:{seconds:02}"),
    });
    text
}

/// AdjustTimeForTypmod of timetz(`precision`): the time rounded half away from zero to that many
/// fractional digits, which can reach 24:00:00.
pub fn rounded(key: i64, precision: u32) -> i64 {
    if precision >= 6 {
        return key;
    }
    let (time, zone) = unpack(key);
    let unit = 10_i64.pow(6 - precision);
    let time = (time + unit / 2) / unit * unit;
    pack(time, zone)
}

/// timetz_recv's checks of a time and zone sent in binary.
pub fn received(time: i64, zone: i32) -> Result<i64, Refusal> {
    if !(0..=USECS_PER_DAY).contains(&time) {
        return Err(Refusal::new("22008", "time out of range"));
    }
    if !(-MAX_ZONE..=MAX_ZONE).contains(&zone) {
        return Err(Refusal::new("22009", "time zone displacement out of range"));
    }
    Ok(pack(time, zone))
}

/// timetz_recv of a binary value (a parameter's, binary COPY's): its 12 bytes, fewer
/// `insufficient data left in message` and more left over, as Postgres refuses them.
pub fn recv(raw: &[u8]) -> Result<i64, Refusal> {
    match raw.len() {
        12 => {}
        n if n < 12 => return Err(Refusal::new("08P01", "insufficient data left in message")),
        _ => return Err(Refusal::new("22P03", "incorrect binary data format")),
    }
    let (time, zone) = raw.split_at(8);
    let time = i64::from_be_bytes(time.try_into().expect("8 bytes"));
    let zone = i32::from_be_bytes(zone.try_into().expect("4 bytes"));
    received(time, zone)
}

/// timetz_send: the time's int8, then the zone's int4.
pub fn send(key: i64) -> [u8; 12] {
    let (time, zone) = unpack(key);
    let mut out = [0; 12];
    out[..8].copy_from_slice(&time.to_be_bytes());
    out[8..].copy_from_slice(&zone.to_be_bytes());
    out
}

/// timetz_pl_interval, and timetz_mi_interval where `subtract`: the interval's time added around
/// the clock, its months and days not at all, the zone kept. The time is not rounded to a
/// timetz(p)'s precision, as in Postgres.
pub fn plus(key: i64, span: IntervalMonthDayNano, subtract: bool) -> Result<i64, Refusal> {
    if !crate::datemath::finite_interval(span) {
        return Err(Refusal::new(
            "22008",
            match subtract {
                false => "cannot add infinite interval to time",
                true => "cannot subtract infinite interval from time",
            },
        ));
    }
    let (time, zone) = unpack(key);
    // Postgres adds the whole interval and then takes the day's remainder; taking the interval's
    // first gives the same time without overflowing past i64.
    let span = crate::datemath::interval_time(span).rem_euclid(USECS_PER_DAY);
    let time = match subtract {
        false => time + span,
        true => time - span,
    };
    Ok(pack(time.rem_euclid(USECS_PER_DAY), zone))
}

/// timetz_zone and timetz_izone: the same instant in the zone `west` seconds west of UTC. Postgres
/// takes any interval's zone (`AT TIME ZONE interval '20 hours'` is `+20`); the Int64 holds those
/// of ±15:59:59, as timetz_in takes them.
pub fn at_zone(key: i64, west: i64) -> Result<i64, Refusal> {
    let west = i32::try_from(west)
        .ok()
        .filter(|w| (-MAX_ZONE..=MAX_ZONE).contains(w))
        .ok_or_else(|| Refusal::new("22009", "time zone displacement out of range"))?;
    let (time, zone) = unpack(key);
    let time = time + i64::from(zone - west) * USECS_PER_SEC;
    Ok(pack(time.rem_euclid(USECS_PER_DAY), west))
}

/// datetimetz_timestamptz, `date + timetz`: the instant of the time in its zone on the date (days
/// since 1970), ±infinity of an infinite date.
pub fn on_date(date: i32, key: i64) -> Result<i64, Refusal> {
    let midnight = crate::datetime::date_timestamp(date)?;
    if midnight == i64::MIN || midnight == i64::MAX {
        return Ok(midnight);
    }
    let (time, zone) = unpack(key);
    (midnight.checked_add(time + i64::from(zone) * USECS_PER_SEC))
        .filter(|&ts| crate::datetime::valid_timestamp(ts) && ts != i64::MAX)
        .ok_or_else(|| Refusal::new("22008", "date out of range for timestamp"))
}

/// The functions of a timetz that its operators are, by Postgres's names, so that a call sent to
/// a leaf is its own. `interval + timetz` and `timetz + date` are these with their operands
/// swapped, as Postgres's SQL functions of them are.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Op {
    PlInterval,
    MiInterval,
    DatePl,
    Larger,
    Smaller,
}

impl Op {
    const ALL: [Op; 5] = [
        Op::PlInterval,
        Op::MiInterval,
        Op::DatePl,
        Op::Larger,
        Op::Smaller,
    ];

    fn name(self) -> &'static str {
        match self {
            Op::PlInterval => "timetz_pl_interval",
            Op::MiInterval => "timetz_mi_interval",
            Op::DatePl => "datetimetz_pl",
            Op::Larger => "timetz_larger",
            Op::Smaller => "timetz_smaller",
        }
    }

    fn udf(self) -> ScalarUDF {
        ScalarUDF::new_from_impl(TimetzFn {
            op: self,
            signature: Signature::user_defined(Volatility::Immutable),
        })
    }

    fn call(self, args: Vec<Expr>) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(self.udf()), args))
    }
}

/// Registers the functions.
pub fn install(ctx: &SessionContext) {
    for op in Op::ALL {
        ctx.register_udf(op.udf());
    }
}

/// Registers the operators' planner: before datemath's, which would refuse `date + timetz` and
/// `timetz + interval` as of no date or time it knows.
pub fn install_operators(ctx: &SessionContext) -> DfResult<()> {
    use datafusion::execution::FunctionRegistry;
    ctx.state_ref()
        .write()
        .register_expr_planner(Arc::new(Operators))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TimetzFn {
    op: Op,
    signature: Signature,
}

impl ScalarUDFImpl for TimetzFn {
    fn name(&self) -> &str {
        self.op.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// As they are: function resolution (procs.rs) and Operators have cast them to the
    /// parameters' types.
    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok(types.to_vec())
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        internal_err!("return_field_from_args is used instead")
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(Arc::new(match self.op {
            Op::DatePl => Field::new(
                self.name(),
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            _ => PgType::Timetz.field(self.name(), true),
        }))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let output = compute(self.op, &arrays)?;
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

fn interval_type() -> DataType {
    DataType::Interval(IntervalUnit::MonthDayNano)
}

/// `op` of each row of `arrays`, NULL where an argument is (date.c's functions are strict).
fn compute(op: Op, arrays: &[ArrayRef]) -> DfResult<ArrayRef> {
    let refusal = |e: Refusal| DataFusionError::External(Box::new(e));
    let int64 = |array: &ArrayRef| -> DfResult<Int64Array> {
        Ok(cast(array, &DataType::Int64)?.as_primitive().clone())
    };
    Ok(match op {
        Op::DatePl => {
            let dates = cast(&arrays[0], &DataType::Date32)?;
            let dates: &Date32Array = dates.as_primitive();
            let keys = int64(&arrays[1])?;
            let out = (dates.iter().zip(keys.iter()))
                .map(|pair| match pair {
                    (Some(d), Some(k)) => on_date(d, k).map(Some),
                    _ => Ok(None),
                })
                .collect::<Result<TimestampMicrosecondArray, _>>()
                .map_err(refusal)?;
            Arc::new(out.with_timezone("UTC"))
        }
        Op::PlInterval | Op::MiInterval => {
            let keys = int64(&arrays[0])?;
            let spans = cast(&arrays[1], &interval_type())?;
            let spans: &IntervalMonthDayNanoArray = spans.as_primitive();
            let out = (keys.iter().zip(spans.iter()))
                .map(|pair| match pair {
                    (Some(k), Some(s)) => plus(k, s, op == Op::MiInterval).map(Some),
                    _ => Ok(None),
                })
                .collect::<Result<Int64Array, _>>()
                .map_err(refusal)?;
            Arc::new(out)
        }
        Op::Larger | Op::Smaller => {
            let (a, b) = (int64(&arrays[0])?, int64(&arrays[1])?);
            // timetz_cmp is the Int64's order.
            let out: Int64Array = (a.iter().zip(b.iter()))
                .map(|pair| match pair {
                    (Some(a), Some(b)) if op == Op::Larger => Some(a.max(b)),
                    (Some(a), Some(b)) => Some(a.min(b)),
                    _ => None,
                })
                .collect();
            Arc::new(out)
        }
    })
}

/// What an operand of an operator of a timetz is, as Postgres resolves the operator.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Operand {
    Timetz,
    Interval,
    Date,
    /// A literal of no type, NULL, or a parameter no context typed.
    Unknown,
    Other,
}

impl Operand {
    fn of(e: &Expr, schema: &DFSchema) -> Self {
        use crate::resolution::Arg;
        match crate::resolution::declared_arg(e, schema) {
            Arg::Typed(ty) if ty == Type::TIMETZ => Operand::Timetz,
            Arg::Typed(ty) if ty == Type::INTERVAL => Operand::Interval,
            Arg::Typed(ty) if ty == Type::DATE => Operand::Date,
            Arg::Unknown => Operand::Unknown,
            Arg::Untyped if matches!(e, Expr::Literal(v, _) if v.is_null()) => Operand::Unknown,
            Arg::Untyped if matches!(e, Expr::Placeholder(_)) => Operand::Unknown,
            _ => Operand::Other,
        }
    }
}

/// Whether `e` is a timetz. A cast's field is its type's, which `to_field` drops the mark of.
fn is_timetz(e: &Expr, schema: &DFSchema) -> bool {
    match e {
        Expr::Cast(Cast { field, .. }) => crate::pgtypes::is_timetz(field),
        e => (e.unnamed_field(schema)).is_ok_and(|f| crate::pgtypes::is_timetz(&f)),
    }
}

/// `timetz ± interval`, `interval + timetz`, `date + timetz` and `timetz + date`: date.c's
/// functions. An unknown operand of `-` is the interval; of `+` it is either, which Postgres
/// finds no best of (42725). Every other operand of `+` or `-` with a timetz has none (42883),
/// where DataFusion would add the Int64s; `* / %` of a timetz resolution refuses
/// (arithmetic_operands).
#[derive(Debug)]
struct Operators;

impl ExprPlanner for Operators {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> DfResult<PlannerResult<RawBinaryExpr>> {
        let operator = match expr.op {
            BinaryOperator::Plus => Operator::Plus,
            BinaryOperator::Minus => Operator::Minus,
            _ => return Ok(PlannerResult::Original(expr)),
        };
        if !is_timetz(&expr.left, schema) && !is_timetz(&expr.right, schema) {
            return Ok(PlannerResult::Original(expr));
        }
        let (l, r) = (
            Operand::of(&expr.left, schema),
            Operand::of(&expr.right, schema),
        );
        let interval = |e: &Expr| Expr::Cast(Cast::new(Box::new(e.clone()), interval_type()));
        let (left, right) = (&expr.left, &expr.right);
        use Operand::*;
        let planned = match (operator, l, r) {
            (Operator::Plus, Timetz, Interval) => {
                Op::PlInterval.call(vec![left.clone(), right.clone()])
            }
            (Operator::Plus, Interval, Timetz) => {
                Op::PlInterval.call(vec![right.clone(), left.clone()])
            }
            (Operator::Plus, Date, Timetz) => Op::DatePl.call(vec![left.clone(), right.clone()]),
            (Operator::Plus, Timetz, Date) => Op::DatePl.call(vec![right.clone(), left.clone()]),
            (Operator::Plus, Timetz, Unknown) => {
                return Err(crate::resolution::not_unique_operator(
                    "time with time zone",
                    "+",
                    "unknown",
                ));
            }
            (Operator::Plus, Unknown, Timetz) => {
                return Err(crate::resolution::not_unique_operator(
                    "unknown",
                    "+",
                    "time with time zone",
                ));
            }
            (Operator::Minus, Timetz, Interval | Unknown) => {
                Op::MiInterval.call(vec![left.clone(), interval(right)])
            }
            _ => {
                return Err(crate::resolution::no_such_operator(
                    left, operator, right, schema,
                ));
            }
        };
        Ok(PlannerResult::Planned(planned))
    }
}

/// A timetz as the leaves send and receive it (timetz_send, timetz_recv: the time's int8, then the
/// zone's int4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timetz(pub i64);

impl<'a> FromSql<'a> for Timetz {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
        Ok(Self(recv(raw)?))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::TIMETZ
    }
}

impl ToSql for Timetz {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        out.extend_from_slice(&send(self.0));
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::TIMETZ
    }

    to_sql_checked!();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(text: &str) -> String {
        let cx = crate::datetime::Context::default();
        match parse(text, &cx) {
            Ok(key) => format(key),
            Err(e) => format!("{} {}", e.code, e),
        }
    }

    /// Postgres 17's answers (target/p6h6/p131.pg); without a zone the session's is UTC here.
    #[test]
    fn reads_and_writes_as_timetz_in_and_out_do() {
        for (text, expected) in [
            ("12:34:56+08", "12:34:56+08"),
            ("12:34:56.789-03:30", "12:34:56.789-03:30"),
            ("12:34 PST", "12:34:00-08"),
            ("24:00:00+08", "24:00:00+08"),
            ("1:2:3+8", "01:02:03+08"),
            ("12:34:56+08:30:15", "12:34:56+08:30:15"),
            ("12:34:56 +0830", "12:34:56+08:30"),
            ("12:34:56Z", "12:34:56+00"),
            ("allballs", "00:00:00+00"),
            ("12:34:56.1234567+08", "12:34:56.123457+08"),
            ("12:00 am +01", "00:00:00+01"),
            ("2026-11-17 12:34:56+08", "12:34:56+08"),
            ("12:34:56-15:59:59", "12:34:56-15:59:59"),
            ("12:34:56", "12:34:56+00"),
            (
                "12:34:56+16",
                "22009 time zone displacement out of range: \"12:34:56+16\"",
            ),
            (
                "04:05:06 Asia/Taipei",
                "22007 invalid input syntax for type time with time zone: \"04:05:06 Asia/Taipei\"",
            ),
            (
                "25:00+00",
                "22008 date/time field value out of range: \"25:00+00\"",
            ),
            (
                "",
                "22007 invalid input syntax for type time with time zone: \"\"",
            ),
        ] {
            assert_eq!(read(text), expected, "{text}");
        }
    }

    /// timetz_cmp: the instant first, then the zone, west after east at one instant.
    #[test]
    fn orders_as_timetz_cmp_does() {
        let cx = crate::datetime::Context::default();
        let key = |t: &str| parse(t, &cx).unwrap();
        let mut texts = [
            "04:00+00",
            "12:00+08",
            "24:00-15:59:59",
            "00:00+15:59:59",
            "04:00:01+00",
        ];
        texts.sort_by_key(|t| key(t));
        assert_eq!(
            texts,
            [
                "00:00+15:59:59",
                "12:00+08",
                "04:00+00",
                "04:00:01+00",
                "24:00-15:59:59"
            ]
        );
        assert_ne!(key("12:00+08"), key("04:00+00"));
        for t in texts {
            assert_eq!(
                unpack(key(t)),
                crate::datetime::timetz_in(t, &cx).unwrap(),
                "{t}"
            );
        }
    }

    #[test]
    fn rounds_as_adjust_time_for_typmod_does() {
        let cx = crate::datetime::Context::default();
        let key = |t: &str| parse(t, &cx).unwrap();
        assert_eq!(format(rounded(key("12:00:00.5+08"), 0)), "12:00:01+08");
        assert_eq!(format(rounded(key("23:59:59.95-03"), 1)), "24:00:00-03");
        assert_eq!(
            format(rounded(key("12:00:00.123456+08"), 2)),
            "12:00:00.12+08"
        );
    }

    /// Postgres 17's answers (target/p6h6/p140.pg, p141.pg).
    #[test]
    fn computes_as_date_c_does() {
        let cx = crate::datetime::Context::default();
        let key = |t: &str| parse(t, &cx).unwrap();
        let hours = |h: i64| IntervalMonthDayNano::new(1, 3, h * 3_600_000_000_000);
        assert_eq!(
            format(plus(key("23:30+08"), hours(1), false).unwrap()),
            "00:30:00+08"
        );
        assert_eq!(
            format(plus(key("00:30-03"), hours(1), true).unwrap()),
            "23:30:00-03"
        );
        assert_eq!(
            format(plus(key("24:00+08"), hours(0), false).unwrap()),
            "00:00:00+08"
        );
        let infinite = crate::datetime::INTERVAL_INFINITY;
        assert_eq!(
            plus(key("12:00+08"), infinite, false).unwrap_err().code,
            "22008"
        );
        assert_eq!(format(at_zone(key("12:00+08"), 0).unwrap()), "04:00:00+00");
        assert_eq!(
            format(at_zone(key("12:00+08"), 19_800).unwrap()),
            "22:30:00-05:30"
        );
        assert_eq!(
            format(at_zone(key("12:00+08"), -57_599).unwrap()),
            "19:59:59+15:59:59"
        );
        assert_eq!(at_zone(key("12:00+08"), -57_600).unwrap_err().code, "22009");
        // 2026-03-01 is 20513 days after 1970-01-01.
        assert_eq!(
            on_date(20_513, key("12:00+05")).unwrap(),
            1_772_348_400_000_000
        );
        assert_eq!(on_date(i32::MAX, key("12:00+05")).unwrap(), i64::MAX);
        assert_eq!(
            on_date(106_751_991, key("23:00-15")).unwrap_err().code,
            "22008"
        );
    }

    #[test]
    fn receives_as_timetz_recv_does() {
        assert_eq!(received(USECS_PER_DAY + 1, 0).unwrap_err().code, "22008");
        assert_eq!(received(0, MAX_ZONE + 1).unwrap_err().code, "22009");
        let mut out = BytesMut::new();
        let key = received(3_600_000_000, -28_800).unwrap();
        Timetz(key).to_sql(&Type::TIMETZ, &mut out).unwrap();
        assert_eq!(out.len(), 12);
        assert_eq!(Timetz::from_sql(&Type::TIMETZ, &out).unwrap(), Timetz(key));
    }
}
