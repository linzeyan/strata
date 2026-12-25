//! Postgres's numeric where Arrow's decimals cannot hold it (D69): without a precision, whose
//! every value keeps its own scale (`1.50` and `1.5` are equal but print differently), or with more
//! than 28 digits. Such a value is held as its text, marked numeric (pgtypes::mark), and computed
//! here exactly as Postgres computes it: the scale of each result follows Postgres's rules, and
//! NaN and ±Infinity are values.
//!
//! A value is an integer and a scale, the count of digits after the point, which is Postgres's
//! display scale (dscale).

use std::cmp::Ordering;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use bytes::BytesMut;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, Decimal128Array, Float32Array, Float64Array, Int16Array,
    Int32Array, Int64Array, ListArray, ListBuilder, StringArray, StringBuilder,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::compute::{cast, sort_to_indices, take};
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Field, FieldRef, Float32Type, Float64Type, Int64Type, IntervalUnit,
};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{
    Column, DFSchema, DataFusionError, Result as DfResult, ScalarValue, internal_err, plan_err,
};
use datafusion::execution::FunctionRegistry;
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::functions_aggregate::first_last::first_value_udaf;
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::expr::{AggregateFunction, Between, InList, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::function::{
    AccumulatorArgs, ExpressionArgs, PartitionEvaluatorArgs, StateFieldsArgs, WindowUDFFieldArgs,
};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::type_coercion::functions::fields_with_udf;
use datafusion::logical_expr::utils::{AggregateOrderSensitivity, format_state_name, merge_schema};
use datafusion::logical_expr::window_state::WindowAggState;
use datafusion::logical_expr::{
    Accumulator, Aggregate, AggregateUDF, AggregateUDFImpl, BinaryExpr, Cast, ColumnarValue,
    Distinct, Documentation, Expr, ExprSchemable, GroupsAccumulator, LogicalPlan, Operator,
    Projection, ReturnFieldArgs, ReversedUDAF, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    SetMonotonicity, Signature, StatisticsArgs, TryCast, Volatility, WindowFunctionDefinition,
    binary_expr, lit,
};
use datafusion::logical_expr::{
    LimitEffect, PartitionEvaluator, ReversedUDWF, WindowUDF, WindowUDFImpl,
};
use datafusion::optimizer::AnalyzerRule;
use datafusion::optimizer::analyzer::Analyzer;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::BinaryOperator as SqlOperator;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type};

use num_bigint::{BigInt, Sign};
use num_integer::Integer;
use num_traits::{Signed, ToPrimitive, Zero};

use crate::intervals::SumAccumulator;
use crate::pgtypes::{is_numeric, numeric_typmod};
use crate::server::Refusal;
use crate::types::PgType;

/// Postgres's NUMERIC_MAX_DISPLAY_SCALE: the largest scale a result gets by the rules below.
const MAX_DISPLAY_SCALE: i64 = 1000;
/// NUMERIC_MIN_SIG_DIGITS: the significant digits a quotient or a square root has at least.
const MIN_SIG_DIGITS: i64 = 16;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Num {
    NaN,
    /// Infinity, or -Infinity when `true`.
    Inf(bool),
    Fin(BigInt, u32),
}

/// The digits numeric's format holds before the point (NUMERIC_WEIGHT_MAX) and after it
/// (NUMERIC_DSCALE_MAX).
const WHOLE_MAX: i64 = 131_072;
const DSCALE_MAX: i64 = 16_383;
const TOO_LONG: &str = "value overflows numeric format";

fn pow10(n: u32) -> BigInt {
    BigInt::from(10).pow(n)
}

/// `int` at `to` digits after the point from `from`, rounded half away from zero, or truncated.
fn rescale(int: &BigInt, from: u32, to: u32, round: bool) -> BigInt {
    if to >= from {
        return int * pow10(to - from);
    }
    let divisor = pow10(from - to);
    let (q, r) = int.div_rem(&divisor);
    if round && r.abs() * 2 >= divisor {
        q + int.signum()
    } else {
        q
    }
}

/// `n / d` rounded half away from zero.
fn div_round(n: &BigInt, d: &BigInt) -> BigInt {
    let (q, r) = n.div_rem(d);
    if r.abs() * 2 >= d.abs() {
        q + n.signum() * d.signum()
    } else {
        q
    }
}

fn digits(int: &BigInt) -> i64 {
    if int.is_zero() {
        1
    } else {
        int.abs().to_string().len() as i64
    }
}

fn invalid(text: &str) -> Refusal {
    Refusal::new(
        "22P02",
        format!("invalid input syntax for type numeric: \"{text}\""),
    )
    .literal(text)
}

fn overflow(message: &str) -> Refusal {
    Refusal::new("22003", message)
}

/// apply_typmod's refusal of a value whose integer digits numeric(precision, scale) does not hold.
pub fn field_overflow(precision: u32, scale: u32) -> Refusal {
    overflow("numeric field overflow").detail(format!(
        "A field with precision {precision}, scale {scale} must round to an absolute value less \
         than {}.",
        if precision == scale {
            "1".to_owned()
        } else {
            format!("10^{}", precision - scale)
        }
    ))
}

impl Num {
    /// numeric_in: decimal digits with a point and an exponent, or an integer in hex, octal or
    /// binary (Postgres 16), `_` between digits, blanks around; NaN and Infinity in any case.
    pub fn parse(text: &str) -> Result<Num, Refusal> {
        Self::parse_within(text, true)
    }

    /// `parse` of a sum or a square on its way to a result, which Postgres does not hold to
    /// numeric's format until it is one.
    pub fn parse_state(text: &str) -> Result<Num, Refusal> {
        Self::parse_within(text, false)
    }

    fn parse_within(text: &str, limited: bool) -> Result<Num, Refusal> {
        let s = text.trim_matches(|c: char| c.is_ascii_whitespace());
        let (negative, body) = match s.as_bytes().first() {
            Some(b'-') => (true, &s[1..]),
            Some(b'+') => (false, &s[1..]),
            _ => (false, s),
        };
        let lower = body.to_ascii_lowercase();
        if lower == "nan" && s.len() == body.len() {
            return Ok(Num::NaN);
        }
        if lower == "infinity" || lower == "inf" {
            return Ok(Num::Inf(negative));
        }
        let radix = match lower.get(..2) {
            Some("0x") => Some(16),
            Some("0o") => Some(8),
            Some("0b") => Some(2),
            _ => None,
        };
        if let Some(radix) = radix {
            let int = parse_digits(&body[2..], radix).ok_or_else(|| invalid(text))?;
            return Num::Fin(if negative { -int } else { int }, 0).stored();
        }
        let (mantissa, exponent) = match lower.find('e') {
            Some(at) => {
                let exponent = &lower[at + 1..];
                let (sign, digits) = match exponent.as_bytes().first() {
                    Some(b'-') => (-1, &exponent[1..]),
                    Some(b'+') => (1, &exponent[1..]),
                    _ => (1, exponent),
                };
                let value: i64 = parse_digits(digits, 10)
                    .and_then(|d| d.to_i64())
                    .filter(|&d| d <= 1_000_000)
                    .ok_or_else(|| invalid(text))?;
                (&body[..at], sign * value)
            }
            None => (body, 0),
        };
        let (whole, fraction) = match mantissa.split_once('.') {
            Some((w, f)) => (w, f),
            None => (mantissa, ""),
        };
        if whole.is_empty() && fraction.is_empty() {
            return Err(invalid(text));
        }
        // Refused by its length, before its digits are made a number of.
        if limited {
            let count = |digits: &str| digits.bytes().filter(|&b| b != b'_').count() as i64;
            let places = count(fraction) - exponent;
            let zero = |b: u8| b == b'0' || b == b'_';
            let before = count(whole.trim_start_matches(['0', '_']));
            let nonzero = !whole.bytes().chain(fraction.bytes()).all(zero);
            let digits = whole
                .bytes()
                .chain(fraction.bytes())
                .all(|b| b == b'_' || b.is_ascii_digit());
            if digits
                && (places > DSCALE_MAX || before + exponent > WHOLE_MAX && nonzero && before > 0)
            {
                return Err(overflow(TOO_LONG));
            }
        }
        let whole_int = match whole {
            "" => Some(BigInt::zero()),
            w => parse_digits(w, 10),
        };
        let fraction_digits: String = fraction.chars().filter(|&c| c != '_').collect();
        let fraction_int = match fraction {
            "" => Some(BigInt::zero()),
            f if f.starts_with('_') || f.ends_with('_') || f.contains("__") => None,
            _ => parse_digits(&fraction_digits, 10),
        };
        let (Some(whole_int), Some(fraction_int)) = (whole_int, fraction_int) else {
            return Err(invalid(text));
        };
        let places = fraction_digits.len() as i64;
        let mut int = whole_int * pow10(places as u32) + fraction_int;
        if negative {
            int = -int;
        }
        // Digits after the point once the exponent moves it.
        let scale = places - exponent;
        let num = if scale >= 0 {
            Num::Fin(int, scale as u32)
        } else if int.is_zero() {
            Num::Fin(int, 0)
        } else {
            Num::Fin(int * pow10((-scale) as u32), 0)
        };
        if limited { num.stored() } else { Ok(num) }
    }

    /// make_result: the value, refused where numeric's format does not hold it.
    pub fn stored(self) -> Result<Num, Refusal> {
        if let Num::Fin(int, scale) = &self {
            let scale = i64::from(*scale);
            // A digit is more than 3.32 bits: only a value near the limit has its digits counted.
            let near = int.bits() as i64 > WHOLE_MAX * 332 / 100;
            if scale > DSCALE_MAX || near && digits(int) - scale > WHOLE_MAX {
                return Err(overflow(TOO_LONG));
            }
        }
        Ok(self)
    }

    pub fn from_i64(v: i64) -> Num {
        Num::Fin(BigInt::from(v), 0)
    }

    /// A Decimal128's value at its scale.
    pub fn from_decimal(v: i128, scale: i8) -> Num {
        if scale >= 0 {
            Num::Fin(BigInt::from(v), scale as u32)
        } else {
            Num::Fin(BigInt::from(v) * pow10(scale.unsigned_abs() as u32), 0)
        }
    }

    /// float8_numeric: the double's 15 significant digits (DBL_DIG), trailing zeros dropped.
    pub fn from_f64(v: f64) -> Num {
        if v.is_nan() {
            return Num::NaN;
        }
        if v.is_infinite() {
            return Num::Inf(v < 0.0);
        }
        Num::parse(&format!("{v:.14e}"))
            .expect("Rust's exponent format is numeric input")
            .trim_scale()
    }

    /// float4_numeric: the float's 6 significant digits (FLT_DIG).
    pub fn from_f32(v: f32) -> Num {
        if v.is_nan() {
            return Num::NaN;
        }
        if v.is_infinite() {
            return Num::Inf(v < 0.0);
        }
        Num::parse(&format!("{v:.5e}"))
            .expect("Rust's exponent format is numeric input")
            .trim_scale()
    }

    pub fn to_text(&self) -> String {
        match self {
            Num::NaN => "NaN".to_owned(),
            Num::Inf(false) => "Infinity".to_owned(),
            Num::Inf(true) => "-Infinity".to_owned(),
            Num::Fin(int, scale) => {
                let digits = int.abs().to_string();
                let scale = *scale as usize;
                let sign = if int.is_negative() { "-" } else { "" };
                if scale == 0 {
                    return format!("{sign}{digits}");
                }
                let padded = format!("{digits:0>width$}", width = scale + 1);
                let (whole, fraction) = padded.split_at(padded.len() - scale);
                format!("{sign}{whole}.{fraction}")
            }
        }
    }

    /// numeric_float8: the double nearest the text, which float8in refuses where it is beyond a
    /// double's range: too large, or so small it would be zero.
    pub fn to_f64(&self) -> Result<f64, Refusal> {
        match self {
            Num::NaN => Ok(f64::NAN),
            Num::Inf(negative) => Ok(if *negative {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            }),
            Num::Fin(int, _) => {
                let text = self.to_text();
                let v: f64 = text.parse().expect("a finite numeric's text is a float");
                match v.is_infinite() || v == 0.0 && !int.is_zero() {
                    true => Err(overflow(&format!(
                        "\"{text}\" is out of range for type double precision"
                    ))),
                    false => Ok(v),
                }
            }
        }
    }

    /// numeric_float4: the float nearest the text, refused as float4in refuses it.
    pub fn to_f32(&self) -> Result<f32, Refusal> {
        match self {
            Num::Fin(int, _) => {
                let text = self.to_text();
                let v: f32 = text.parse().expect("a finite numeric's text is a float");
                match v.is_infinite() || v == 0.0 && !int.is_zero() {
                    true => Err(overflow(&format!(
                        "\"{text}\" is out of range for type real"
                    ))),
                    false => Ok(v),
                }
            }
            _ => Ok(self.to_f64()? as f32),
        }
    }

    /// The integer of `type_name` (smallint, integer or bigint) of `bits`, rounded half away from
    /// zero.
    pub fn to_int(&self, bits: u32, type_name: &str) -> Result<i64, Refusal> {
        let int = match self {
            Num::NaN => {
                return Err(Refusal::unsupported(format!(
                    "cannot convert NaN to {type_name}"
                )));
            }
            Num::Inf(_) => {
                return Err(Refusal::unsupported(format!(
                    "cannot convert infinity to {type_name}"
                )));
            }
            Num::Fin(int, scale) => rescale(int, *scale, 0, true),
        };
        let max = (1_i128 << (bits - 1)) - 1;
        int.to_i128()
            .filter(|v| (-max - 1..=max).contains(v))
            .map(|v| v as i64)
            .ok_or_else(|| overflow(&format!("{type_name} out of range")))
    }

    /// The value as numeric(precision, scale) holds it: rounded to the scale, and refused if its
    /// integer digits do not fit (apply_typmod).
    pub fn typmod(&self, precision: u32, scale: u32) -> Result<Num, Refusal> {
        let detail_infinite = format!(
            "A field with precision {precision}, scale {scale} cannot hold an infinite value."
        );
        let too_big = || field_overflow(precision, scale);
        match self {
            Num::NaN => Ok(Num::NaN),
            Num::Inf(_) => Err(overflow("numeric field overflow").detail(detail_infinite)),
            Num::Fin(int, from) => {
                let int = rescale(int, *from, scale, true);
                if !int.is_zero() && digits(&int) > i64::from(precision) {
                    return Err(too_big());
                }
                Ok(Num::Fin(int, scale))
            }
        }
    }

    /// The value as a Decimal128 of `scale`, None when `precision` digits do not hold it.
    pub fn to_decimal(&self, precision: u8, scale: i8) -> Result<i128, Refusal> {
        let Num::Fin(int, _) = self.typmod(u32::from(precision), scale.max(0) as u32)? else {
            return Err(Refusal::unsupported(format!(
                "cannot convert NaN to numeric({precision},{scale})"
            )));
        };
        int.to_i128()
            .ok_or_else(|| overflow("numeric field overflow"))
    }

    /// trim_scale: the same value with no trailing zeros after the point.
    pub fn trim_scale(self) -> Num {
        match self {
            Num::Fin(mut int, mut scale) => {
                let ten = BigInt::from(10);
                while scale > 0 {
                    let (q, r) = int.div_rem(&ten);
                    if !r.is_zero() {
                        break;
                    }
                    int = q;
                    scale -= 1;
                }
                if int.is_zero() {
                    scale = 0;
                }
                Num::Fin(int, scale)
            }
            other => other,
        }
    }

    /// Postgres's order: NaN after everything and equal to itself, -Infinity first.
    pub fn compare(&self, other: &Num) -> Ordering {
        let rank = |n: &Num| match n {
            Num::Inf(true) => 0,
            Num::Fin(..) => 1,
            Num::Inf(false) => 2,
            Num::NaN => 3,
        };
        match (self, other) {
            (Num::Fin(a, sa), Num::Fin(b, sb)) => {
                let s = (*sa).max(*sb);
                rescale(a, *sa, s, false).cmp(&rescale(b, *sb, s, false))
            }
            _ => rank(self).cmp(&rank(other)),
        }
    }

    pub fn add(&self, other: &Num) -> Num {
        match (self, other) {
            (Num::NaN, _) | (_, Num::NaN) => Num::NaN,
            (Num::Inf(a), Num::Inf(b)) if a != b => Num::NaN,
            (Num::Inf(a), _) | (_, Num::Inf(a)) => Num::Inf(*a),
            (Num::Fin(a, sa), Num::Fin(b, sb)) => {
                let s = (*sa).max(*sb);
                Num::Fin(rescale(a, *sa, s, false) + rescale(b, *sb, s, false), s)
            }
        }
    }

    pub fn neg(&self) -> Num {
        match self {
            Num::NaN => Num::NaN,
            Num::Inf(negative) => Num::Inf(!negative),
            Num::Fin(int, scale) => Num::Fin(-int, *scale),
        }
    }

    pub fn sub(&self, other: &Num) -> Num {
        self.add(&other.neg())
    }

    fn sign(&self) -> i32 {
        match self {
            Num::NaN => 0,
            Num::Inf(negative) => {
                if *negative {
                    -1
                } else {
                    1
                }
            }
            Num::Fin(int, _) => int.signum().to_i32().expect("a signum is small"),
        }
    }

    pub fn mul(&self, other: &Num) -> Num {
        match (self, other) {
            (Num::NaN, _) | (_, Num::NaN) => Num::NaN,
            (Num::Fin(a, sa), Num::Fin(b, sb)) => Num::Fin(a * b, sa + sb),
            _ => match self.sign() * other.sign() {
                0 => Num::NaN,
                s => Num::Inf(s < 0),
            },
        }
    }

    /// numeric_mul's product, whose digits after the point stop where the format's do.
    fn rounded(self) -> Num {
        match self {
            Num::Fin(int, scale) if i64::from(scale) > DSCALE_MAX => {
                let to = DSCALE_MAX as u32;
                Num::Fin(rescale(&int, scale, to, true), to)
            }
            num => num,
        }
    }

    /// The weight of the first base-10000 digit and that digit, as Postgres stores the value; 0
    /// and 0 for zero.
    fn first_digit(int: &BigInt, scale: u32) -> (i64, BigInt) {
        if int.is_zero() {
            return (0, BigInt::zero());
        }
        let exponent = digits(int) - 1 - i64::from(scale);
        let weight = exponent.div_euclid(4);
        let shift = i64::from(scale) + 4 * weight;
        let abs = int.abs();
        let digit = if shift >= 0 {
            abs / pow10(shift as u32)
        } else {
            abs * pow10((-shift) as u32)
        };
        (weight, digit)
    }

    /// numeric_div: the quotient at select_div_scale's scale, at least 16 significant digits.
    pub fn div(&self, other: &Num) -> Result<Num, Refusal> {
        let zero = || Refusal::new("22012", "division by zero");
        Ok(match (self, other) {
            (Num::NaN, _) | (_, Num::NaN) => Num::NaN,
            (_, Num::Fin(b, _)) if b.is_zero() => return Err(zero()),
            (Num::Inf(_), Num::Inf(_)) => Num::NaN,
            (Num::Inf(_), _) => Num::Inf(self.sign() * other.sign() < 0),
            (Num::Fin(..), Num::Inf(_)) => Num::Fin(BigInt::zero(), 0),
            (Num::Fin(a, sa), Num::Fin(b, sb)) => {
                let (w1, d1) = Self::first_digit(a, *sa);
                let (w2, d2) = Self::first_digit(b, *sb);
                let mut qweight = w1 - w2;
                if d1 <= d2 {
                    qweight -= 1;
                }
                let rscale = (MIN_SIG_DIGITS - qweight * 4)
                    .max(i64::from(*sa))
                    .max(i64::from(*sb))
                    .clamp(0, MAX_DISPLAY_SCALE) as u32;
                // a / b * 10^rscale = a * 10^(sb + rscale) / (b * 10^sa)
                let n = a * pow10(sb + rscale);
                let d = b * pow10(*sa);
                Num::Fin(div_round(&n, &d), rscale)
            }
        })
    }

    /// numeric_mod: the remainder of the truncated quotient, with the sign of `self`.
    pub fn modulo(&self, other: &Num) -> Result<Num, Refusal> {
        Ok(match (self, other) {
            (Num::NaN, _) | (_, Num::NaN) => Num::NaN,
            (_, Num::Fin(b, _)) if b.is_zero() => {
                return Err(Refusal::new("22012", "division by zero"));
            }
            (Num::Inf(_), _) => Num::NaN,
            (Num::Fin(..), Num::Inf(_)) => self.clone(),
            (Num::Fin(a, sa), Num::Fin(b, sb)) => {
                let s = (*sa).max(*sb);
                Num::Fin(rescale(a, *sa, s, false) % rescale(b, *sb, s, false), s)
            }
        })
    }

    pub fn abs(&self) -> Num {
        match self {
            Num::Inf(_) => Num::Inf(false),
            Num::Fin(int, scale) => Num::Fin(int.abs(), *scale),
            Num::NaN => Num::NaN,
        }
    }

    /// round(x, places) and trunc(x, places): the scale is the places, at least 0.
    pub fn round(&self, places: i64, round: bool) -> Num {
        let Num::Fin(int, scale) = self else {
            return self.clone();
        };
        let places = places.clamp(-MAX_DISPLAY_SCALE, MAX_DISPLAY_SCALE);
        if places >= 0 {
            return Num::Fin(rescale(int, *scale, places as u32, round), places as u32);
        }
        // To tens, hundreds, ...: v / 10^k rounded to a whole number, times 10^k.
        let k = (-places) as u32;
        Num::Fin(rescale(int, scale + k, 0, round) * pow10(k), 0)
    }

    pub fn ceil(&self, up: bool) -> Num {
        let Num::Fin(int, scale) = self else {
            return self.clone();
        };
        let truncated = rescale(int, *scale, 0, false);
        let exact = rescale(&truncated, 0, *scale, false) == *int;
        let adjust = match (up, int.sign()) {
            _ if exact => 0,
            (true, Sign::Plus) => 1,
            (false, Sign::Minus) => -1,
            _ => 0,
        };
        Num::Fin(truncated + adjust, 0)
    }

    /// sign(x): -1, 0 or 1 at scale 0.
    pub fn signum(&self) -> Num {
        match self {
            Num::NaN => Num::NaN,
            _ => Num::Fin(BigInt::from(self.sign()), 0),
        }
    }

    /// numeric_sqrt, at the scale Postgres gives it.
    pub fn sqrt(&self) -> Result<Num, Refusal> {
        let negative = || Refusal::new("2201F", "cannot take square root of a negative number");
        let (int, scale) = match self {
            Num::NaN => return Ok(Num::NaN),
            Num::Inf(false) => return Ok(self.clone()),
            Num::Inf(true) => return Err(negative()),
            Num::Fin(int, _) if int.is_negative() => return Err(negative()),
            Num::Fin(int, scale) => (int, *scale),
        };
        let (weight, _) = Self::first_digit(int, scale);
        // C's division truncates toward zero.
        let sweight = (weight + 1) * 4 / 2 - 1;
        let rscale = (MIN_SIG_DIGITS - sweight)
            .max(i64::from(scale))
            .clamp(0, MAX_DISPLAY_SCALE) as u32;
        Ok(Self::root(int, scale, rscale))
    }

    /// sqrt_var of a value not negative, at `rscale` digits.
    fn root(int: &BigInt, scale: u32, rscale: u32) -> Num {
        // One digit more than the result keeps, for rounding: sqrt(v) * 10^(rscale + 1).
        let radicand = rescale(int, scale, 2 * (rscale + 1), false);
        let root = radicand.sqrt();
        Num::Fin(rescale(&root, rscale + 1, rscale, true), rscale)
    }

    /// numeric_stddev_internal past its NULL and NaN cases: the variance of values whose count,
    /// sum and sum of squares these are, or its square root at the scale of that division, the
    /// sample's (N * (N - 1) below) or the population's (N * N).
    pub fn variance(
        count: i64,
        sum: &Num,
        squares: &Num,
        sample: bool,
        root: bool,
    ) -> Result<Num, Refusal> {
        let n = Num::from_i64(count);
        let zero = Num::Fin(BigInt::zero(), 0);
        // At twice the sum's scale, which both products have: exact.
        let numerator = n.mul(squares).sub(&sum.mul(sum));
        // Roundoff cannot make it negative here, but Postgres checks.
        if numerator.compare(&zero) != Ordering::Greater {
            return Ok(zero);
        }
        let denominator = match sample {
            true => n.mul(&Num::from_i64(count - 1)),
            false => n.mul(&n),
        };
        let quotient = numerator.div(&denominator)?;
        Ok(match (&quotient, root) {
            (Num::Fin(int, rscale), true) => Self::root(int, *rscale, *rscale),
            _ => quotient,
        })
    }

    /// Bytes that sort as the values do (Postgres's order), for ORDER BY and min / max.
    pub fn key(&self) -> Vec<u8> {
        let Num::Fin(int, scale) = self else {
            return vec![match self {
                Num::Inf(true) => 1,
                Num::Inf(false) => 5,
                _ => 6,
            }];
        };
        if int.is_zero() {
            return vec![3];
        }
        // |v| = 0.d1d2… × 10^exponent, the digits without trailing zeros.
        let text = int.abs().to_string();
        let significant = text.trim_end_matches('0');
        let exponent = text.len() as i64 - i64::from(*scale);
        let mut body = Vec::with_capacity(significant.len() + 9);
        body.extend(((exponent as i32 as u32) ^ 0x8000_0000).to_be_bytes());
        body.extend(significant.bytes());
        body.push(0);
        if int.is_positive() {
            let mut key = vec![4];
            key.extend(body);
            key
        } else {
            let mut key = vec![2];
            key.extend(body.iter().map(|b| !b));
            key
        }
    }

    /// Postgres's binary form: digit count, weight, sign, display scale, base-10000 digits.
    pub fn to_binary(&self) -> Vec<u8> {
        let header = |n: i16, weight: i16, sign: u16, dscale: u16| {
            let mut out = Vec::with_capacity(8);
            out.extend(n.to_be_bytes());
            out.extend(weight.to_be_bytes());
            out.extend(sign.to_be_bytes());
            out.extend(dscale.to_be_bytes());
            out
        };
        let (int, scale) = match self {
            // Postgres reads the display scale of a special value from its header's short-format
            // bits, which for the infinities hold 32.
            Num::NaN => return header(0, 0, 0xC000, 0),
            Num::Inf(false) => return header(0, 0, 0xD000, 32),
            Num::Inf(true) => return header(0, 0, 0xF000, 32),
            Num::Fin(int, scale) => (int, *scale),
        };
        // Whole groups of four digits after the point.
        let fraction_groups = scale.div_ceil(4);
        let mut abs = int.abs() * pow10(fraction_groups * 4 - scale);
        let mut groups = Vec::new();
        let base = BigInt::from(10_000);
        while !abs.is_zero() {
            let (q, r) = abs.div_rem(&base);
            groups.push(r.to_i16().expect("a base-10000 digit"));
            abs = q;
        }
        groups.reverse();
        // No leading zero groups: the first is the most significant nonzero one.
        let mut weight = groups.len() as i64 - 1 - i64::from(fraction_groups);
        while groups.last() == Some(&0) {
            groups.pop();
        }
        if groups.is_empty() {
            weight = 0;
        }
        let sign = if int.is_negative() { 0x4000 } else { 0 };
        let mut out = header(groups.len() as i16, weight as i16, sign, scale as u16);
        for g in groups {
            out.extend(g.to_be_bytes());
        }
        out
    }

    pub fn from_binary(raw: &[u8]) -> Result<Num, Refusal> {
        let bad = || Refusal::new("22P03", "invalid numeric in binary format");
        let field = |at: usize| -> Result<u16, Refusal> {
            Ok(u16::from_be_bytes(
                raw.get(at..at + 2)
                    .ok_or_else(bad)?
                    .try_into()
                    .map_err(|_| bad())?,
            ))
        };
        let n = field(0)? as usize;
        let weight = field(2)? as i16 as i64;
        let sign = field(4)?;
        let dscale = u32::from(field(6)?);
        match sign {
            0xC000 => return Ok(Num::NaN),
            0xD000 => return Ok(Num::Inf(false)),
            0xF000 => return Ok(Num::Inf(true)),
            0 | 0x4000 => {}
            _ => return Err(bad()),
        }
        let mut int = BigInt::zero();
        for i in 0..n {
            let digit = field(8 + 2 * i)?;
            if digit >= 10_000 {
                return Err(bad());
            }
            int = int * 10_000 + digit;
        }
        // The last digit's place is 10000^(weight - n + 1).
        let exponent = 4 * (weight - n as i64 + 1);
        let (int, at) = if exponent >= 0 {
            (int * pow10(exponent as u32), 0)
        } else {
            (int, (-exponent) as u32)
        };
        // Digits past the display scale are zeros: Postgres sends only the scale's.
        let int = rescale(&int, at, dscale, false);
        Ok(Num::Fin(if sign == 0x4000 { -int } else { int }, dscale))
    }
}

type BoxError = Box<dyn std::error::Error + Sync + Send>;

/// A numeric the leaves send, as its text.
pub struct NumericText(pub String);

impl<'a> FromSql<'a> for NumericText {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
        Ok(Self(Num::from_binary(raw)?.to_text()))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::NUMERIC
    }
}

/// A numeric's text, written in Postgres's binary form.
#[derive(Debug)]
pub struct NumericCell<'a>(pub &'a str);

impl ToSql for NumericCell<'_> {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        out.extend_from_slice(&Num::parse(self.0)?.to_binary());
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::NUMERIC
    }

    tokio_postgres::types::to_sql_checked!();
}

/// Text read as numeric, as numeric(precision, scale) when `typmod` says: the value as Postgres
/// prints it.
pub fn canonical(text: &str, typmod: Option<(u16, u16)>) -> Result<String, Refusal> {
    let num = Num::parse(text)?;
    Ok(match typmod {
        Some((p, s)) => num.typmod(u32::from(p), u32::from(s))?,
        None => num,
    }
    .to_text())
}

/// Digits of `radix` with single `_` between them, as Postgres 16 reads numbers.
fn parse_digits(text: &str, radix: u32) -> Option<BigInt> {
    if text.is_empty() || text.starts_with('_') || text.ends_with('_') || text.contains("__") {
        return None;
    }
    let digits: String = text.chars().filter(|&c| c != '_').collect();
    if !digits.chars().all(|c| c.is_digit(radix)) {
        return None;
    }
    BigInt::parse_bytes(digits.as_bytes(), radix)
}

// ---------------------------------------------------------------------------------------------
// DataFusion: the functions, operators, aggregates and casts over numeric's text
//
// None of them runs on the leaves: a column of numeric's text is aggregator-only
// (PgType::aggregator_only), and table::leaf_sql refuses these functions (`is_numeric_function`),
// so a filter or an aggregate that reads one stays in the aggregator.

pub(crate) fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

fn is_text(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

/// The numbers of `array`: text as numeric_in reads it, integers, decimals, and floats as their
/// casts to numeric make them.
pub(crate) fn nums(array: &ArrayRef) -> DfResult<Vec<Option<Num>>> {
    Ok(match array.data_type() {
        DataType::Null => vec![None; array.len()],
        ty if is_text(ty) => cast(array, &DataType::Utf8)?
            .as_string::<i32>()
            .iter()
            .map(|t| t.map(Num::parse).transpose())
            .collect::<Result<_, _>>()
            .map_err(refusal)?,
        &DataType::Decimal128(_, scale) => array
            .as_primitive::<Decimal128Type>()
            .iter()
            .map(|v| v.map(|v| Num::from_decimal(v, scale)))
            .collect(),
        DataType::Float16 | DataType::Float32 => cast(array, &DataType::Float32)?
            .as_primitive::<Float32Type>()
            .iter()
            .map(|v| v.map(Num::from_f32))
            .collect(),
        DataType::Float64 => array
            .as_primitive::<Float64Type>()
            .iter()
            .map(|v| v.map(Num::from_f64))
            .collect(),
        // Every integer type fits a Decimal128 of scale 0, UInt64 too.
        ty if ty.is_integer() => cast(array, &DataType::Decimal128(38, 0))?
            .as_primitive::<Decimal128Type>()
            .iter()
            .map(|v| v.map(|v| Num::from_decimal(v, 0)))
            .collect(),
        ty => {
            return Err(refusal(Refusal::new(
                "42883",
                format!("numeric does not take {ty}"),
            )));
        }
    })
}

/// width_bucket_numeric's bucket of `operand` among `count` of equal width from `b1` to `b2`:
/// exact, as Postgres's compute_bucket, the quotient truncated.
pub(crate) fn width_bucket(operand: &Num, b1: &Num, b2: &Num, count: i32) -> Result<i32, Refusal> {
    let refuse = |m: &str| Err(Refusal::new("2201G", m));
    if count <= 0 {
        return refuse("count must be greater than zero");
    }
    if [operand, b1, b2].iter().any(|n| matches!(n, Num::NaN)) {
        return refuse("operand, lower bound, and upper bound cannot be NaN");
    }
    let (Num::Fin(..), Num::Fin(..)) = (b1, b2) else {
        return refuse("lower and upper bounds must be finite");
    };
    let past = || {
        count
            .checked_add(1)
            .ok_or_else(|| Refusal::new("22003", "integer out of range"))
    };
    let (from, span) = match b1.compare(b2) {
        Ordering::Equal => return refuse("lower bound cannot equal upper bound"),
        Ordering::Less if operand.compare(b1) == Ordering::Less => return Ok(0),
        Ordering::Less if operand.compare(b2) != Ordering::Less => return past(),
        Ordering::Less => (operand.sub(b1), b2.sub(b1)),
        Ordering::Greater if operand.compare(b1) == Ordering::Greater => return Ok(0),
        Ordering::Greater if operand.compare(b2) != Ordering::Greater => return past(),
        Ordering::Greater => (b1.sub(operand), b1.sub(b2)),
    };
    let (Num::Fin(a, sa), Num::Fin(d, sd)) = (from.mul(&Num::from_i64(i64::from(count))), span)
    else {
        unreachable!("finite bounds and an operand between them");
    };
    // a / 10^sa over d / 10^sd, truncated: exact, so below count, the operand being short of the
    // upper bound.
    let quotient = (a * pow10(sd)) / (d * pow10(sa));
    Ok(quotient.to_i32().expect("below count") + 1)
}

/// `f` of each row's numbers, NULL where one is NULL: these functions are strict.
fn each<T>(
    args: &[ColumnarValue],
    f: impl Fn(&[Num]) -> Result<T, Refusal>,
) -> DfResult<Vec<Option<T>>> {
    let arrays = ColumnarValue::values_to_arrays(args)?;
    let rows = arrays.first().map_or(1, |a| a.len());
    let mut columns = arrays
        .iter()
        .map(|a| nums(a).map(Vec::into_iter))
        .collect::<DfResult<Vec<_>>>()?;
    let mut out = Vec::with_capacity(rows);
    for _ in 0..rows {
        // Every column advances, a NULL one too: collecting into an Option would stop at it.
        let row: Vec<Option<Num>> = columns.iter_mut().map(|c| c.next().flatten()).collect();
        let row: Option<Vec<Num>> = row.into_iter().collect();
        out.push(row.map(|row| f(&row)).transpose().map_err(refusal)?);
    }
    Ok(out)
}

fn texts(values: Vec<Option<Num>>) -> ArrayRef {
    Arc::new(StringArray::from_iter(
        values.into_iter().map(|v| v.map(|n| n.to_text())),
    ))
}

/// A literal argument that names a type, as `strata_numeric_in(x, 'numeric(40,2)')` has.
fn type_argument(value: Option<&ScalarValue>, function: &str) -> DfResult<PgType> {
    let name = match value {
        Some(ScalarValue::Utf8(Some(name))) => name,
        _ => return plan_err!("{function} takes the type as a literal"),
    };
    PgType::from_typname(name)
        .ok_or_else(|| DataFusionError::Plan(format!("{function}: unknown type {name}")))
}

/// A cast from numeric strata makes (`strata_numeric_to`): to these types, as Postgres has them.
fn cast_target(ty: PgType) -> Result<PgType, Refusal> {
    match ty {
        PgType::Int2
        | PgType::Int4
        | PgType::Int8
        | PgType::Float4
        | PgType::Float8
        | PgType::Text
        | PgType::Numeric { .. }
        | PgType::NumericText { .. } => Ok(ty),
        ty => Err(Refusal::new(
            "42846",
            format!("cannot cast type numeric to {}", ty.name()),
        )),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Op {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Neg,
    /// -1, 0 or 1, for `<`, `<=`, `>` and `>=` (`numeric_cmp(a, b) < 0`).
    Cmp,
    /// For `=` and `<>`, and grouping: equal values have one text (`1.50` and `1.5`).
    TrimScale,
    /// Bytes that sort as the values, for ORDER BY.
    Key,
    /// A cast to numeric, or to numeric(p,s) when a second argument names it.
    In,
    /// A cast from numeric to the type its second argument names.
    To,
    // Postgres's functions of numeric, which DataFusion has for other types.
    Round,
    Trunc,
    Abs,
    Ceil,
    Floor,
    Sign,
    Sqrt,
    // Postgres's functions whose result is one of their arguments, which DataFusion would compare
    // and coerce as text: NULLs are skipped, not propagated.
    Coalesce,
    Greatest,
    Least,
    NullIf,
    /// The digits after the point, an integer; NULL for NaN and the infinities.
    Scale,
    /// A numeric[]: a list's elements as numeric's text, the list type marked as numeric's.
    Array,
    /// DataFusion's array function of numeric[]s it wraps, whose list it marks as numeric[] again
    /// (its signature's coercion makes the list's element field anew, without the mark).
    List,
    /// DataFusion's array_element of a numeric[] it wraps, marked as a numeric.
    Element,
    /// array_remove and array_replace of a numeric[], which compare by value: `1.50` is 1.5.
    Remove,
    Replace,
}

impl Op {
    const ALL: [Op; 28] = [
        Op::Add,
        Op::Sub,
        Op::Mul,
        Op::Div,
        Op::Mod,
        Op::Neg,
        Op::Cmp,
        Op::TrimScale,
        Op::Key,
        Op::In,
        Op::To,
        Op::Round,
        Op::Trunc,
        Op::Abs,
        Op::Ceil,
        Op::Floor,
        Op::Sign,
        Op::Sqrt,
        Op::Coalesce,
        Op::Greatest,
        Op::Least,
        Op::NullIf,
        Op::Scale,
        Op::Array,
        Op::List,
        Op::Element,
        Op::Remove,
        Op::Replace,
    ];

    fn name(self) -> &'static str {
        match self {
            Op::Add => "strata_numeric_add",
            Op::Sub => "strata_numeric_sub",
            Op::Mul => "strata_numeric_mul",
            Op::Div => "strata_numeric_div",
            Op::Mod => "strata_numeric_mod",
            Op::Neg => "strata_numeric_neg",
            Op::Cmp => "strata_numeric_cmp",
            Op::TrimScale => "trim_scale",
            Op::Key => "strata_numeric_key",
            Op::In => "strata_numeric_in",
            Op::To => "strata_numeric_to",
            Op::Round => "round",
            Op::Trunc => "trunc",
            Op::Abs => "abs",
            Op::Ceil => "ceil",
            Op::Floor => "floor",
            Op::Sign => "sign",
            Op::Sqrt => "sqrt",
            Op::Coalesce => "strata_numeric_coalesce",
            Op::Greatest => "strata_numeric_greatest",
            Op::Least => "strata_numeric_least",
            Op::NullIf => "strata_numeric_nullif",
            Op::Scale => "scale",
            Op::Array => "strata_numeric_array",
            Op::List => "strata_numeric_list",
            Op::Element => "strata_numeric_element",
            Op::Remove => "strata_numeric_array_remove",
            Op::Replace => "strata_numeric_array_replace",
        }
    }

    /// The function of the same name for arguments that are not numeric's text.
    fn builtin(self) -> Option<Arc<ScalarUDF>> {
        use datafusion::functions::math;
        Some(match self {
            Op::Round => crate::types::pg_round(),
            Op::Trunc => math::trunc(),
            Op::Abs => math::abs(),
            Op::Ceil => math::ceil(),
            Op::Floor => math::floor(),
            // Postgres's sign is DataFusion's signum.
            Op::Sign => math::signum(),
            Op::Sqrt => math::sqrt(),
            _ => return None,
        })
    }

    fn udf(self) -> ScalarUDF {
        let builtin = self.builtin();
        let signature = match builtin {
            Some(_) => Signature::user_defined(Volatility::Immutable),
            None => Signature::variadic_any(Volatility::Immutable),
        };
        ScalarUDF::new_from_impl(NumericFn {
            op: self,
            builtin,
            signature,
        })
    }

    fn call(self, args: Vec<Expr>) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(self.udf()), args))
    }

    /// The value of the row's numbers, for the functions whose result is a numeric.
    fn compute(self, n: &[Num]) -> Result<Num, Refusal> {
        let places = || match n.get(1) {
            Some(places) => places.to_int(32, "integer"),
            None => Ok(0),
        };
        match self {
            Op::Add => n[0].add(&n[1]),
            Op::Sub => n[0].sub(&n[1]),
            Op::Mul => n[0].mul(&n[1]).rounded(),
            Op::Div => n[0].div(&n[1])?,
            Op::Mod => n[0].modulo(&n[1])?,
            Op::Neg => n[0].neg(),
            Op::TrimScale => n[0].clone().trim_scale(),
            Op::In => n[0].clone(),
            Op::Round => n[0].round(places()?, true),
            Op::Trunc => n[0].round(places()?, false),
            Op::Abs => n[0].abs(),
            Op::Ceil => n[0].ceil(true),
            Op::Floor => n[0].ceil(false),
            Op::Sign => n[0].signum(),
            Op::Sqrt => n[0].sqrt()?,
            Op::Cmp
            | Op::Key
            | Op::To
            | Op::Scale
            | Op::Array
            | Op::List
            | Op::Element
            | Op::Remove
            | Op::Replace => unreachable!("not a numeric's value"),
            Op::Coalesce | Op::Greatest | Op::Least | Op::NullIf => {
                unreachable!("not strict: `pick` computes it")
            }
        }
        .stored()
    }
}

impl Op {
    /// coalesce's, greatest's, least's or nullif's value of a row's arguments, as Postgres's:
    /// greatest and least keep the first of equal values (`1.50` of 1.50 and 1.5).
    fn pick(self, mut values: impl Iterator<Item = Option<Num>>) -> Option<Num> {
        let keep = |wanted: Ordering| {
            move |kept: Option<Num>, n: Num| match kept {
                Some(k) if n.compare(&k) != wanted => Some(k),
                _ => Some(n),
            }
        };
        match self {
            Op::Coalesce => values.flatten().next(),
            Op::Greatest => values.flatten().fold(None, keep(Ordering::Greater)),
            Op::Least => values.flatten().fold(None, keep(Ordering::Less)),
            Op::NullIf => match (values.next().flatten(), values.next().flatten()) {
                (Some(a), Some(b)) if a.compare(&b) == Ordering::Equal => None,
                (a, _) => a,
            },
            op => unreachable!("{} is strict", op.name()),
        }
    }
}

/// Whether `name` is one of the functions only strata has, which the leaves cannot run.
pub fn is_numeric_function(name: &str) -> bool {
    name == crate::numformat::NUMERIC_TO_CHAR
        || Op::ALL
            .iter()
            .any(|op| op.builtin().is_none() && op.name() == name)
}

/// Whether `expr` is numeric's text (pgtypes::mark). A cast's field is its type's, which
/// `to_field` drops the mark of.
pub(crate) fn is_numeric_expr(expr: &Expr, schema: &DFSchema) -> bool {
    match expr {
        Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => is_numeric(field),
        Expr::Alias(alias) => is_numeric_expr(&alias.expr, schema),
        // to_field drops the mark of what it negates (`-1e30`, a cast of numeric's text).
        Expr::Negative(inner) => is_numeric_expr(inner, schema),
        // An element of a numeric[], whose field DataFusion makes without the element's mark
        // until the rule marks it (Op::Element, Unnest's schema): the planner's operators see it.
        Expr::ScalarFunction(f) if f.name() == "array_element" => {
            is_numeric_list_expr(&f.args[0], schema)
        }
        Expr::Unnest(unnest) => is_numeric_list_expr(&unnest.expr, schema),
        // DataFusion's CASE has no field of its own: numeric when its results are (Rule made
        // each a numeric where one is).
        Expr::Case(case) => {
            let mut results = case
                .when_then_expr
                .iter()
                .map(|(_, then)| then.as_ref())
                .chain(case.else_expr.as_deref())
                .filter(|e| !matches!(e, Expr::Literal(v, _) if v.is_null()))
                .peekable();
            results.peek().is_some() && results.all(|e| is_numeric_expr(e, schema))
        }
        expr => expr.unnamed_field(schema).is_ok_and(|f| is_numeric(&f)),
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct NumericFn {
    op: Op,
    builtin: Option<Arc<ScalarUDF>>,
    signature: Signature,
}

impl NumericFn {
    /// Whether the builtin takes these arguments: none is numeric's text.
    fn builtin_for(&self, first: Option<&DataType>) -> Option<&Arc<ScalarUDF>> {
        self.builtin
            .as_ref()
            .filter(|_| !first.is_some_and(is_text))
    }
}

impl ScalarUDFImpl for NumericFn {
    fn name(&self) -> &str {
        self.op.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        let Some(builtin) = self.builtin_for(types.first()) else {
            return Ok(types.to_vec());
        };
        let fields: Vec<FieldRef> = types
            .iter()
            .map(|t| Arc::new(Field::new("", t.clone(), true)))
            .collect();
        Ok(fields_with_udf(&fields, builtin.as_ref())?
            .iter()
            .map(|f| f.data_type().clone())
            .collect())
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        internal_err!("return_field_from_args is used instead")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        if let Some(builtin) = self.builtin_for(args.arg_fields.first().map(|f| f.data_type())) {
            return builtin.return_field_from_args(args);
        }
        // Of a numeric[]: each element's.
        let list = matches!(
            args.arg_fields.first().map(|f| f.data_type()),
            Some(DataType::List(_))
        );
        let ty = match self.op {
            Op::Array | Op::List | Op::Remove | Op::Replace => {
                return Ok(Arc::new(Field::new(self.name(), numeric_list(), true)));
            }
            Op::TrimScale if list => {
                return Ok(Arc::new(Field::new(self.name(), numeric_list(), true)));
            }
            Op::Cmp | Op::Scale => {
                return Ok(Arc::new(Field::new(self.name(), DataType::Int32, true)));
            }
            Op::Key if list => {
                let keys = DataType::List(Arc::new(Field::new_list_field(DataType::Binary, true)));
                return Ok(Arc::new(Field::new(self.name(), keys, true)));
            }
            Op::Key => return Ok(Arc::new(Field::new(self.name(), DataType::Binary, true))),
            Op::To if list => {
                let ty =
                    type_argument(args.scalar_arguments.get(1).copied().flatten(), self.name())?;
                let element = cast_target(ty).map_err(refusal)?;
                let element = crate::types::Element::of(element).ok_or_else(|| {
                    refusal(Refusal::new(
                        "42846",
                        format!("cannot cast type numeric[] to {}[]", element.name()),
                    ))
                })?;
                let ndims = crate::multidim::ndims(args.arg_fields[0].data_type());
                PgType::Array(element, u8::try_from(ndims).unwrap_or(u8::MAX))
            }
            Op::In if args.arg_fields.len() == 2 => {
                match type_argument(args.scalar_arguments[1], self.name())? {
                    ty @ PgType::NumericText { .. } => ty,
                    ty => return plan_err!("{} cannot make a {}", self.name(), ty.name()),
                }
            }
            Op::To => {
                let ty =
                    type_argument(args.scalar_arguments.get(1).copied().flatten(), self.name())?;
                cast_target(ty).map_err(refusal)?
            }
            _ => PgType::NumericText { typmod: None },
        };
        Ok(Arc::new(ty.field(self.name(), true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        if let Some(builtin) = self.builtin_for(args.args.first().map(|a| a.data_type()).as_ref()) {
            return builtin.invoke_with_args(args);
        }
        let first = &args.args[0];
        let list = matches!(first.data_type(), DataType::List(_));
        let literal = |i: usize| match args.args.get(i) {
            Some(ColumnarValue::Scalar(value)) => Some(value),
            _ => None,
        };
        let DataType::List(item) = numeric_list() else {
            unreachable!("numeric_list is a list");
        };
        match self.op {
            // Of text, which array_in read (as_list): its refusal points at the text.
            Op::Array if args.args.len() == 2 => {
                return numeric_array(first, true).map_err(|e| at_array(first, e));
            }
            Op::Array => return numeric_array(first, true),
            Op::List => return numeric_array(first, false),
            // array_element's text, which is a numeric's already.
            Op::Element => return Ok(first.clone()),
            Op::Remove | Op::Replace => return replaced(&args.args, self.op == Op::Replace),
            Op::Key if list => {
                let keys = Arc::new(Field::new_list_field(DataType::Binary, true));
                return elementwise(first, keys, |values| {
                    crate::numeric::keys(&values.to_array(0)?)
                });
            }
            Op::TrimScale if list => {
                return elementwise(first, item, |values| {
                    Ok(texts(each(&[values], |n| Op::TrimScale.compute(n))?))
                });
            }
            Op::To if list => {
                let ty = cast_target(type_argument(literal(1), self.name())?).map_err(refusal)?;
                let DataType::List(element) = PgType::Array(
                    crate::types::Element::of(ty).expect("return_field_from_args took it"),
                    1,
                )
                .arrow() else {
                    unreachable!("an array is a list");
                };
                return elementwise(first, element, |values| convert(&[values], ty));
            }
            _ => {}
        }
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let output: ArrayRef = match self.op {
            Op::Cmp => Arc::new(Int32Array::from(each(&args.args, |n| {
                Ok(n[0].compare(&n[1]) as i32)
            })?)),
            Op::Scale => Arc::new(Int32Array::from_iter(
                each(&args.args, |n| {
                    Ok(match &n[0] {
                        Num::Fin(_, scale) => Some(*scale as i32),
                        Num::NaN | Num::Inf(_) => None,
                    })
                })?
                .into_iter()
                .map(Option::flatten),
            )),
            Op::Key => Arc::new(BinaryArray::from_iter(each(
                &args.args,
                |n| Ok(n[0].key()),
            )?)),
            Op::In if args.args.len() == 2 => {
                let PgType::NumericText { typmod } = type_argument(literal(1), self.name())? else {
                    return plan_err!("{} takes a numeric type", self.name());
                };
                texts(each(&args.args[..1], |n| match typmod {
                    Some((p, s)) => n[0].typmod(u32::from(p), u32::from(s)),
                    None => Ok(n[0].clone()),
                })?)
            }
            Op::To => {
                let ty = cast_target(type_argument(literal(1), self.name())?).map_err(refusal)?;
                convert(&args.args[..1], ty)?
            }
            // The least or greatest element of each numeric[] (array_min and array_max, which
            // `x op ANY(a)` and ALL compute with).
            Op::Greatest | Op::Least if list => {
                let array = first.to_array(1)?;
                let lists = array.as_list::<i32>();
                let picked = (0..lists.len())
                    .map(|r| match lists.is_null(r) {
                        true => Ok(None),
                        false => Ok(self.op.pick(nums(&lists.value(r))?.into_iter())),
                    })
                    .collect::<DfResult<_>>()?;
                texts(picked)
            }
            Op::Coalesce | Op::Greatest | Op::Least | Op::NullIf => {
                let arrays = ColumnarValue::values_to_arrays(&args.args)?;
                let columns = arrays.iter().map(nums).collect::<DfResult<Vec<_>>>()?;
                let rows = arrays.first().map_or(1, |a| a.len());
                let picked = (0..rows)
                    .map(|r| self.op.pick(columns.iter().map(|c| c[r].clone())))
                    .collect();
                texts(picked)
            }
            op => texts(each(&args.args, |n| op.compute(n))?),
        };
        Ok(if scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?)
        } else {
            ColumnarValue::Array(output)
        })
    }
}

/// numeric[]'s type: the list of numeric's text, its element field marked.
fn numeric_list() -> DataType {
    PgType::Array(crate::types::Element::NumericText { typmod: None }, 1).arrow()
}

/// Op::Array's value, each list's elements read as numerics, or with `parse` false Op::List's,
/// whose elements are numerics' texts already. A list of one row is its value as it is, not
/// ScalarValue::try_from_array's, which makes the element field anew without the mark.
fn numeric_array(arg: &ColumnarValue, parse: bool) -> DfResult<ColumnarValue> {
    let DataType::List(item) = numeric_list() else {
        unreachable!("numeric_list is a list");
    };
    // NULL of no type yet.
    if arg.data_type().is_null() {
        return Ok(ColumnarValue::Scalar(
            ScalarValue::try_from(numeric_list())?,
        ));
    }
    // Each element as its cast to numeric makes it: text as numeric_in reads it, a float as
    // Postgres converts it (`-0` is 0).
    elementwise(arg, item, |values| {
        let values = values.to_array(0)?;
        match parse {
            true => Ok(texts(nums(&values)?)),
            false => Ok(cast(&values, &DataType::Utf8)?),
        }
    })
}

/// A refusal of an element of an array read from text pointing at the array's text, as Postgres's
/// at the array's literal: array_out's text of the one list, which a literal written so is. Of
/// many rows, the text is no literal's, and Postgres points nowhere.
fn at_array(arg: &ColumnarValue, e: DataFusionError) -> DataFusionError {
    let refused = match e {
        DataFusionError::External(e) => match e.downcast::<Refusal>() {
            Ok(refused) => *refused,
            Err(e) => return DataFusionError::External(e),
        },
        e => return e,
    };
    let Ok(array) = arg.to_array(1) else {
        return refusal(refused);
    };
    let text = (array.len() == 1)
        .then(|| crate::pgtypes::arrays_to_text(&array).ok())
        .flatten()
        .map(|text| text.value(0).to_owned());
    refusal(match text {
        Some(text) => refused.literal(&text),
        None => refused,
    })
}

/// The keys of numerics' texts (Num::key), which sort and compare as their values.
pub(crate) fn keys(values: &ArrayRef) -> DfResult<ArrayRef> {
    let values = ColumnarValue::Array(Arc::clone(values));
    Ok(Arc::new(BinaryArray::from_iter(each(&[values], |n| {
        Ok(n[0].key())
    })?)))
}

/// `value` of the elements of each list of `arg`: the lists of its values, `item` their field.
fn elementwise(
    arg: &ColumnarValue,
    item: FieldRef,
    value: impl Fn(ColumnarValue) -> DfResult<ArrayRef>,
) -> DfResult<ColumnarValue> {
    // Of a multidimensional array, its innermost lists' (Op::To's return field nests them).
    fn mapped(
        array: &ArrayRef,
        item: &FieldRef,
        value: &dyn Fn(ColumnarValue) -> DfResult<ArrayRef>,
    ) -> DfResult<ListArray> {
        let lists = array.as_list::<i32>();
        let (item, values): (FieldRef, ArrayRef) = match lists.values().data_type() {
            DataType::List(_) => {
                let inner = mapped(lists.values(), item, value)?;
                let field = Field::new_list_field(inner.data_type().clone(), true);
                (Arc::new(field), Arc::new(inner))
            }
            _ => (
                Arc::clone(item),
                value(ColumnarValue::Array(Arc::clone(lists.values())))?,
            ),
        };
        Ok(ListArray::try_new(
            item,
            lists.offsets().clone(),
            values,
            lists.nulls().cloned(),
        )?)
    }
    let list = mapped(&arg.to_array(1)?, &item, &value)?;
    Ok(match arg {
        ColumnarValue::Scalar(_) => ColumnarValue::Scalar(ScalarValue::List(Arc::new(list))),
        ColumnarValue::Array(_) => ColumnarValue::Array(Arc::new(list)),
    })
}

/// array_remove's, or with `replace` array_replace's, numeric[]s: each element equal to the
/// second argument by value, as `=` compares numerics, and NULL to NULL as Postgres's do,
/// removed or replaced by the third.
fn replaced(args: &[ColumnarValue], replace: bool) -> DfResult<ColumnarValue> {
    let scalar = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
    let arrays = ColumnarValue::values_to_arrays(args)?;
    let texts = DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)));
    let lists = cast(&arrays[0], &texts)?;
    let lists = lists.as_list::<i32>();
    let from = nums(&arrays[1])?;
    let to = match replace {
        true => Some(cast(&arrays[2], &DataType::Utf8)?),
        false => None,
    };
    let to = to.as_ref().map(|t| t.as_string::<i32>());
    let DataType::List(item) = numeric_list() else {
        unreachable!("numeric_list is a list");
    };
    let mut out = ListBuilder::new(StringBuilder::new()).with_field(item);
    for (row, from) in from.iter().enumerate() {
        if lists.is_null(row) {
            out.append_null();
            continue;
        }
        let values = lists.value(row);
        for value in values.as_string::<i32>().iter() {
            let equal = match (value, from) {
                (None, None) => true,
                (Some(v), Some(f)) => Num::parse(v).map_err(refusal)?.compare(f) == Ordering::Equal,
                _ => false,
            };
            match (to, equal) {
                (None, true) => {}
                (Some(to), true) => out
                    .values()
                    .append_option(to.is_valid(row).then(|| to.value(row))),
                _ => out.values().append_option(value),
            }
        }
        out.append(true);
    }
    let list = Arc::new(out.finish());
    Ok(match scalar {
        true => ColumnarValue::Scalar(ScalarValue::List(list)),
        false => ColumnarValue::Array(list),
    })
}

/// numeric's values as `ty`, as Postgres casts them.
fn convert(args: &[ColumnarValue], ty: PgType) -> DfResult<ArrayRef> {
    let int = |bits: u32, name: &'static str| each(args, move |n| n[0].to_int(bits, name));
    Ok(match ty {
        PgType::Int2 => Arc::new(Int16Array::from_iter(
            int(16, "smallint")?
                .into_iter()
                .map(|v| v.map(|v| v as i16)),
        )),
        PgType::Int4 => Arc::new(Int32Array::from_iter(
            int(32, "integer")?.into_iter().map(|v| v.map(|v| v as i32)),
        )),
        PgType::Int8 => Arc::new(Int64Array::from(int(64, "bigint")?)),
        PgType::Float4 => Arc::new(Float32Array::from(each(args, |n| n[0].to_f32())?)),
        PgType::Float8 => Arc::new(Float64Array::from(each(args, |n| n[0].to_f64())?)),
        PgType::Numeric { precision, scale } => Arc::new(
            Decimal128Array::from(each(args, |n| n[0].to_decimal(precision, scale as i8))?)
                .with_precision_and_scale(precision, scale as i8)?,
        ),
        PgType::NumericText { typmod } => texts(each(args, |n| match typmod {
            Some((p, s)) => n[0].typmod(u32::from(p), u32::from(s)),
            None => Ok(n[0].clone()),
        })?),
        PgType::Text => texts(each(args, |n| Ok(n[0].clone()))?),
        ty => return internal_err!("no cast from numeric to {}", ty.name()),
    })
}

// ---------------------------------------------------------------------------------------------
// sum, avg, min and max

/// DataFusion's sum, avg, min or max under its own name, which for numeric's text computes as
/// Postgres does: sum and avg exactly, min and max in numeric's order. The planner names
/// aggregates without looking at their arguments' types, so the one function takes both.
#[derive(Debug, PartialEq, Eq, Hash)]
struct NumericAgg {
    inner: Arc<AggregateUDF>,
    signature: Signature,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AggKind {
    Sum,
    Avg,
    Min,
    Max,
}

impl NumericAgg {
    fn new(inner: Arc<AggregateUDF>) -> Self {
        Self {
            inner,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    fn kind(&self) -> AggKind {
        match self.inner.name() {
            "sum" => AggKind::Sum,
            "avg" => AggKind::Avg,
            "min" => AggKind::Min,
            _ => AggKind::Max,
        }
    }

    /// Whether the result is a numeric this computes: for min and max, of a value marked numeric
    /// (they take text too); for sum and avg, of any text, which is a numeric's or a literal's,
    /// and as Postgres's avg of integers and of numeric(p,s), and its sum of numeric(p,s). Rule
    /// rewrites the last ones to DataFusion's sum where it can (exact_aggregates); a window's are
    /// computed here. Not sum of int8, also a numeric in Postgres: by the time its type is asked
    /// for, type coercion made int2's and int4's int8 too; Rule makes it one.
    fn numeric(&self, fields: &[FieldRef]) -> bool {
        fields.first().is_some_and(|f| match self.kind() {
            AggKind::Sum | AggKind::Avg => self.exact(f.data_type()),
            AggKind::Min | AggKind::Max => is_numeric(f),
        })
    }

    /// For min and max: whether the argument is a numeric[], which compares by its elements'
    /// values.
    fn list(&self, ty: Option<&DataType>) -> bool {
        matches!(self.kind(), AggKind::Min | AggKind::Max)
            && ty.is_some_and(crate::pgtypes::is_numeric_list)
    }

    /// For sum and avg: whether the argument is an interval, which intervals.rs's SumAccumulator
    /// sums as Postgres does; DataFusion's sum takes none.
    fn interval(&self, ty: Option<&DataType>) -> bool {
        matches!(self.kind(), AggKind::Sum | AggKind::Avg)
            && ty == Some(&DataType::Interval(IntervalUnit::MonthDayNano))
    }

    /// For sum and avg: whether `ty`'s result is a numeric.
    fn exact(&self, ty: &DataType) -> bool {
        match ty {
            ty if is_text(ty) => true,
            DataType::Decimal128(..) => true,
            ty => self.kind() == AggKind::Avg && ty.is_integer(),
        }
    }
}

impl AggregateUDFImpl for NumericAgg {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        let kept = match self.kind() {
            AggKind::Sum | AggKind::Avg => types.first().is_some_and(|t| self.exact(t)),
            AggKind::Min | AggKind::Max => types.first().is_some_and(is_text),
        };
        if kept || self.interval(types.first()) || self.list(types.first()) {
            return Ok(types.to_vec());
        }
        let fields: Vec<FieldRef> = types
            .iter()
            .map(|t| Arc::new(Field::new("", t.clone(), true)))
            .collect();
        Ok(fields_with_udf(&fields, self.inner.as_ref())?
            .iter()
            .map(|f| f.data_type().clone())
            .collect())
    }

    fn return_type(&self, types: &[DataType]) -> DfResult<DataType> {
        if self.interval(types.first()) {
            return Ok(DataType::Interval(IntervalUnit::MonthDayNano));
        }
        if self.list(types.first()) {
            return Ok(types[0].clone());
        }
        match (types.first(), self.kind()) {
            (Some(ty), AggKind::Sum | AggKind::Avg) if self.exact(ty) => Ok(DataType::Utf8),
            (Some(ty), _) if is_text(ty) => Ok(DataType::Utf8),
            _ => self.inner.return_type(types),
        }
    }

    fn return_field(&self, fields: &[FieldRef]) -> DfResult<FieldRef> {
        if self.interval(fields.first().map(|f| f.data_type())) {
            let interval = DataType::Interval(IntervalUnit::MonthDayNano);
            return Ok(Arc::new(Field::new(self.name(), interval, true)));
        }
        if self.list(fields.first().map(|f| f.data_type())) {
            return Ok(Arc::new(fields[0].as_ref().clone().with_name(self.name())));
        }
        if !self.numeric(fields) {
            return self.inner.return_field(fields);
        }
        Ok(Arc::new(match self.kind() {
            // numeric(p,s)'s min is a numeric(p,s).
            AggKind::Min | AggKind::Max => fields[0].as_ref().clone().with_name(self.name()),
            AggKind::Sum | AggKind::Avg => {
                PgType::NumericText { typmod: None }.field(self.name(), true)
            }
        }))
    }

    fn is_nullable(&self) -> bool {
        self.inner.is_nullable()
    }

    fn accumulator(&self, args: AccumulatorArgs) -> DfResult<Box<dyn Accumulator>> {
        if self.interval(args.expr_fields.first().map(|f| f.data_type())) {
            let avg = self.kind() == AggKind::Avg;
            return Ok(Box::new(SumAccumulator::new(avg, args.is_distinct)));
        }
        if self.list(args.expr_fields.first().map(|f| f.data_type())) {
            return Ok(Box::new(ListExtreme {
                greatest: self.kind() == AggKind::Max,
                best: None,
            }));
        }
        if !self.numeric(args.expr_fields) {
            return self.inner.accumulator(args);
        }
        Ok(Box::new(NumericAccumulator {
            kind: self.kind(),
            value: None,
            count: 0,
            distinct: args.is_distinct.then(HashMap::new),
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DfResult<Vec<FieldRef>> {
        if self.interval(args.input_fields.first().map(|f| f.data_type())) {
            return Ok(SumAccumulator::state_fields(args.name, args.is_distinct));
        }
        if self.list(args.input_fields.first().map(|f| f.data_type())) {
            let name = format_state_name(args.name, "value");
            return Ok(vec![Arc::new(Field::new(name, numeric_list(), true))]);
        }
        if !self.numeric(args.input_fields) {
            return self.inner.state_fields(args);
        }
        let field = |state: &str, ty: DataType| {
            Arc::new(Field::new(format_state_name(args.name, state), ty, true))
        };
        Ok(if args.is_distinct {
            vec![field(
                "distinct",
                DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
            )]
        } else if self.kind() == AggKind::Avg {
            vec![
                field("sum", DataType::Utf8),
                field("count", DataType::Int64),
            ]
        } else {
            vec![field("value", DataType::Utf8)]
        })
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !self.numeric(args.expr_fields)
            && !self.list(args.expr_fields.first().map(|f| f.data_type()))
            && !self.interval(args.expr_fields.first().map(|f| f.data_type()))
            && self.inner.groups_accumulator_supported(args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> DfResult<Box<dyn GroupsAccumulator>> {
        self.inner.create_groups_accumulator(args)
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> DfResult<Box<dyn Accumulator>> {
        if self.numeric(args.expr_fields)
            || self.interval(args.expr_fields.first().map(|f| f.data_type()))
            || self.list(args.expr_fields.first().map(|f| f.data_type()))
        {
            return self.accumulator(args);
        }
        self.inner.create_sliding_accumulator(args)
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.inner.order_sensitivity()
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        match self.inner.inner().reverse_expr() {
            ReversedUDAF::Reversed(_) => ReversedUDAF::Identical,
            reversed => reversed,
        }
    }

    fn is_descending(&self) -> Option<bool> {
        self.inner.is_descending()
    }

    fn value_from_stats(&self, args: &StatisticsArgs) -> Option<ScalarValue> {
        // Statistics of text order it as text.
        match is_text(args.return_type) || self.list(Some(args.return_type)) {
            true => None,
            false => self.inner.value_from_stats(args),
        }
    }

    fn default_value(&self, ty: &DataType) -> DfResult<ScalarValue> {
        self.inner.default_value(ty)
    }

    fn set_monotonicity(&self, ty: &DataType) -> SetMonotonicity {
        self.inner.inner().set_monotonicity(ty)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}

/// min or max of numeric[]s, as Postgres compares arrays: element by element by value, a NULL
/// element after the others, then the shorter first.
#[derive(Debug)]
struct ListExtreme {
    greatest: bool,
    /// The elements' keys and the list.
    best: Option<(Vec<Vec<u8>>, ScalarValue)>,
}

impl ListExtreme {
    fn add(&mut self, lists: &ArrayRef) -> DfResult<()> {
        let lists = lists.as_list::<i32>();
        for row in 0..lists.len() {
            if lists.is_null(row) {
                continue;
            }
            let values = lists.value(row);
            // Keys start below 0xff (Num::key): a NULL's sorts after them.
            let key: Vec<Vec<u8>> = (nums(&values)?.iter())
                .map(|n| n.as_ref().map_or(vec![0xff], Num::key))
                .collect();
            let better = match &self.best {
                None => true,
                Some((best, _)) if self.greatest => key > *best,
                Some((best, _)) => key < *best,
            };
            if better {
                let list =
                    numeric_array(&ColumnarValue::Array(Arc::new(lists.slice(row, 1))), false)?;
                let ColumnarValue::Array(list) = list else {
                    unreachable!("an array's");
                };
                self.best = Some((
                    key,
                    ScalarValue::List(Arc::new(list.as_list::<i32>().clone())),
                ));
            }
        }
        Ok(())
    }
}

impl Accumulator for ListExtreme {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        self.add(&values[0])
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        match &self.best {
            Some((_, list)) => Ok(list.clone()),
            None => ScalarValue::try_from(numeric_list()),
        }
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + self.best.as_ref().map_or(0, |(key, list)| {
                key.iter().map(Vec::len).sum::<usize>() + list.size()
            })
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        self.add(&states[0])
    }
}

/// array_agg under its own name, whose list of numerics is a numeric[]: DataFusion's, the list
/// marked; of the other types DataFusion's as it is. The planner names aggregates without looking
/// at their arguments' types, so the one function takes both (as NumericAgg).
/// With `order`, a DISTINCT array_agg ordered by its numeric: DataFusion's sorts its distinct
/// values by their text only, so the Rule took the ORDER BY and the list is sorted by value here.
#[derive(Debug, PartialEq, Eq, Hash)]
struct NumericArrayAgg {
    inner: Arc<AggregateUDF>,
    order: Option<SortOptions>,
}

impl NumericArrayAgg {
    fn wrap(inner: AggregateUDF, order: Option<SortOptions>) -> Arc<AggregateUDF> {
        Arc::new(AggregateUDF::new_from_impl(NumericArrayAgg {
            inner: Arc::new(inner),
            order,
        }))
    }

    /// Whether the value is a numeric[].
    fn marks(&self, fields: &[FieldRef]) -> bool {
        fields.first().is_some_and(|f| is_numeric(f))
    }
}

impl AggregateUDFImpl for NumericArrayAgg {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, types: &[DataType]) -> DfResult<DataType> {
        self.inner.return_type(types)
    }

    fn return_field(&self, fields: &[FieldRef]) -> DfResult<FieldRef> {
        match self.marks(fields) {
            true => Ok(Arc::new(Field::new(self.name(), numeric_list(), true))),
            false => self.inner.return_field(fields),
        }
    }

    fn is_nullable(&self) -> bool {
        self.inner.is_nullable()
    }

    fn accumulator(&self, args: AccumulatorArgs) -> DfResult<Box<dyn Accumulator>> {
        let numeric = self.marks(args.expr_fields);
        let accumulator = self.inner.accumulator(args)?;
        Ok(match numeric {
            true => Box::new(MarkedList(accumulator, self.order)),
            false => accumulator,
        })
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> DfResult<Box<dyn Accumulator>> {
        let numeric = self.marks(args.expr_fields);
        let accumulator = self.inner.create_sliding_accumulator(args)?;
        Ok(match numeric {
            true => Box::new(MarkedList(accumulator, self.order)),
            false => accumulator,
        })
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DfResult<Vec<FieldRef>> {
        self.inner.state_fields(args)
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !self.marks(args.expr_fields) && self.inner.groups_accumulator_supported(args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> DfResult<Box<dyn GroupsAccumulator>> {
        self.inner.create_groups_accumulator(args)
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
                Arc::new(NumericArrayAgg {
                    inner: Arc::new(inner),
                    order: self.order,
                }) as Arc<dyn AggregateUDFImpl>
            }))
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        match self.inner.reverse_udf() {
            ReversedUDAF::Reversed(inner) => ReversedUDAF::Reversed(NumericArrayAgg::wrap(
                AggregateUDF::clone(&inner),
                self.order,
            )),
            reversed => reversed,
        }
    }

    fn supports_null_handling_clause(&self) -> bool {
        self.inner.inner().supports_null_handling_clause()
    }

    fn supports_within_group_clause(&self) -> bool {
        self.inner.inner().supports_within_group_clause()
    }

    fn is_descending(&self) -> Option<bool> {
        self.inner.is_descending()
    }

    fn default_value(&self, ty: &DataType) -> DfResult<ScalarValue> {
        self.inner.default_value(ty)
    }

    fn set_monotonicity(&self, ty: &DataType) -> SetMonotonicity {
        self.inner.inner().set_monotonicity(ty)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}

/// A window function whose value is its argument's, a numeric[] Rule made a plain list (lag,
/// first_value of a numeric[]): DataFusion's makes a scalar's list anew, without the mark, and
/// would concatenate it with the marked ones.
#[derive(Debug, PartialEq, Eq, Hash)]
struct NumericWindow {
    inner: Arc<WindowUDF>,
}

impl WindowUDFImpl for NumericWindow {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn expressions(&self, args: ExpressionArgs) -> Vec<Arc<dyn PhysicalExpr>> {
        self.inner.expressions(args)
    }

    fn partition_evaluator(
        &self,
        args: PartitionEvaluatorArgs,
    ) -> DfResult<Box<dyn PartitionEvaluator>> {
        Ok(Box::new(MarkedEvaluator(
            self.inner.partition_evaluator_factory(args)?,
        )))
    }

    fn field(&self, args: WindowUDFFieldArgs) -> DfResult<FieldRef> {
        Ok(Arc::new(Field::new(args.name(), numeric_list(), true)))
    }

    fn sort_options(&self) -> Option<SortOptions> {
        self.inner.sort_options()
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        self.inner.coerce_types(types)
    }

    fn reverse_expr(&self) -> ReversedUDWF {
        match self.inner.reverse_expr() {
            ReversedUDWF::Reversed(inner) => {
                ReversedUDWF::Reversed(Arc::new(WindowUDF::new_from_impl(NumericWindow { inner })))
            }
            reversed => reversed,
        }
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }

    fn limit_effect(&self, args: &[Arc<dyn PhysicalExpr>]) -> LimitEffect {
        self.inner.inner().limit_effect(args)
    }
}

/// A partition evaluator whose lists it marks as numeric[]s.
#[derive(Debug)]
struct MarkedEvaluator(Box<dyn PartitionEvaluator>);

impl MarkedEvaluator {
    fn mark(values: ArrayRef) -> DfResult<ArrayRef> {
        match numeric_array(&ColumnarValue::Array(values), false)? {
            ColumnarValue::Array(values) => Ok(values),
            ColumnarValue::Scalar(value) => value.to_array(),
        }
    }
}

impl PartitionEvaluator for MarkedEvaluator {
    fn memoize(&mut self, state: &mut WindowAggState) -> DfResult<()> {
        self.0.memoize(state)
    }

    fn get_range(&self, idx: usize, n_rows: usize) -> DfResult<std::ops::Range<usize>> {
        self.0.get_range(idx, n_rows)
    }

    fn is_causal(&self) -> bool {
        self.0.is_causal()
    }

    fn evaluate_all(&mut self, values: &[ArrayRef], num_rows: usize) -> DfResult<ArrayRef> {
        Self::mark(self.0.evaluate_all(values, num_rows)?)
    }

    fn evaluate(
        &mut self,
        values: &[ArrayRef],
        range: &std::ops::Range<usize>,
    ) -> DfResult<ScalarValue> {
        let value = self.0.evaluate(values, range)?;
        match numeric_array(&ColumnarValue::Scalar(value), false)? {
            ColumnarValue::Scalar(value) => Ok(value),
            ColumnarValue::Array(values) => ScalarValue::try_from_array(&values, 0),
        }
    }

    fn evaluate_all_with_rank(
        &self,
        num_rows: usize,
        ranks_in_partition: &[std::ops::Range<usize>],
    ) -> DfResult<ArrayRef> {
        Self::mark(
            self.0
                .evaluate_all_with_rank(num_rows, ranks_in_partition)?,
        )
    }

    fn supports_bounded_execution(&self) -> bool {
        self.0.supports_bounded_execution()
    }

    fn uses_window_frame(&self) -> bool {
        self.0.uses_window_frame()
    }

    fn include_rank(&self) -> bool {
        self.0.include_rank()
    }
}

/// An accumulator of numerics' lists whose value it marks as numeric[], sorted by value in the
/// order given.
#[derive(Debug)]
struct MarkedList(Box<dyn Accumulator>, Option<SortOptions>);

impl Accumulator for MarkedList {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        self.0.update_batch(values)
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        Ok(match self.0.evaluate()? {
            ScalarValue::List(list) => {
                let list = match self.1 {
                    Some(order) if !list.is_null(0) => {
                        let values = list.value(0);
                        let sorted = sort_to_indices(&keys(&values)?, Some(order), None)?;
                        Arc::new(ListArray::new(
                            Arc::new(Field::new_list_field(values.data_type().clone(), true)),
                            OffsetBuffer::from_lengths([values.len()]),
                            take(&values, &sorted, None)?,
                            None,
                        ))
                    }
                    _ => list,
                };
                match numeric_array(&ColumnarValue::Scalar(ScalarValue::List(list)), false)? {
                    ColumnarValue::Scalar(value) => value,
                    ColumnarValue::Array(_) => unreachable!("a scalar's"),
                }
            }
            value => value,
        })
    }

    fn size(&self) -> usize {
        self.0.size()
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        self.0.state()
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        self.0.merge_batch(states)
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        self.0.retract_batch(values)
    }

    fn supports_retract_batch(&self) -> bool {
        self.0.supports_retract_batch()
    }
}

#[derive(Debug)]
struct NumericAccumulator {
    kind: AggKind,
    /// The sum, or the least or greatest value.
    value: Option<Num>,
    count: i64,
    /// DISTINCT's values, by their keys: `1.50` and `1.5` are one.
    distinct: Option<HashMap<Vec<u8>, Num>>,
}

impl NumericAccumulator {
    fn add(&mut self, n: Num) {
        if let Some(distinct) = &mut self.distinct {
            distinct.entry(n.key()).or_insert(n);
            return;
        }
        self.value = Some(match self.value.take() {
            None => n,
            Some(v) => match self.kind {
                AggKind::Sum | AggKind::Avg => v.add(&n),
                AggKind::Min if n.compare(&v) == Ordering::Less => n,
                AggKind::Max if n.compare(&v) == Ordering::Greater => n,
                AggKind::Min | AggKind::Max => v,
            },
        });
        self.count += 1;
    }
}

impl Accumulator for NumericAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        for n in nums(&values[0])?.into_iter().flatten() {
            self.add(n);
        }
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        for n in nums(&values[0])?.into_iter().flatten() {
            self.value = self.value.take().map(|v| v.sub(&n));
            self.count -= 1;
        }
        if self.count == 0 {
            self.value = None;
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        self.distinct.is_none() && matches!(self.kind, AggKind::Sum | AggKind::Avg)
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        let mut folded;
        let this = match &self.distinct {
            Some(distinct) => {
                folded = NumericAccumulator {
                    kind: self.kind,
                    value: None,
                    count: 0,
                    distinct: None,
                };
                for n in distinct.values() {
                    folded.add(n.clone());
                }
                &folded
            }
            None => &*self,
        };
        let value = match (&this.value, this.kind) {
            (None, _) => None,
            (Some(sum), AggKind::Avg) => {
                Some(sum.div(&Num::from_i64(this.count)).map_err(refusal)?)
            }
            (Some(v), _) => Some(v.clone()),
        };
        let value = value.map(Num::stored).transpose().map_err(refusal)?;
        Ok(ScalarValue::Utf8(value.map(|v| v.to_text())))
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + self
                .distinct
                .as_ref()
                .map_or(0, |d| d.len() * (size_of::<Num>() + 48))
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        let text = |v: &Option<Num>| ScalarValue::Utf8(v.as_ref().map(Num::to_text));
        Ok(match &self.distinct {
            Some(distinct) => {
                let values: Vec<ScalarValue> = distinct
                    .values()
                    .map(|n| ScalarValue::Utf8(Some(n.to_text())))
                    .collect();
                vec![ScalarValue::List(ScalarValue::new_list_nullable(
                    &values,
                    &DataType::Utf8,
                ))]
            }
            None if self.kind == AggKind::Avg => {
                vec![text(&self.value), ScalarValue::Int64(Some(self.count))]
            }
            None => vec![text(&self.value)],
        })
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        if self.distinct.is_some() {
            for list in states[0].as_list::<i32>().iter().flatten() {
                for n in nums(&list)?.into_iter().flatten() {
                    self.add(n);
                }
            }
            return Ok(());
        }
        let values = nums(&states[0])?;
        let counts = match self.kind {
            AggKind::Avg => Some(states[1].as_primitive::<Int64Type>()),
            _ => None,
        };
        for (i, n) in values.into_iter().enumerate() {
            let Some(n) = n else { continue };
            self.add(n);
            // add counted the partial sum as one value.
            if let Some(counts) = counts {
                self.count += counts.value(i) - 1;
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------
// operators and casts

/// What a binary operator's operand is to numeric: one, a float, an integer or a numeric(p,s), a
/// literal or parameter whose type the other operand gives, as Postgres reads an unknown literal,
/// or something else.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    Num,
    Float,
    Exact,
    Unknown,
    Other,
}

fn side(e: &Expr, schema: &DFSchema) -> Side {
    match e {
        // One a context typed is of that type (`$1 = 1.5, $1 + 1.5`, a numeric).
        Expr::Placeholder(p) if p.field.is_none() => return Side::Unknown,
        Expr::Literal(v, _) if v.is_null() || is_text(&v.data_type()) => return Side::Unknown,
        _ => {}
    }
    if is_numeric_expr(e, schema) {
        return Side::Num;
    }
    match e.unnamed_field(schema) {
        Ok(f) => match f.data_type() {
            DataType::Float16 | DataType::Float32 | DataType::Float64 => Side::Float,
            ty if ty.is_integer() || matches!(ty, DataType::Decimal128(..)) => Side::Exact,
            _ => Side::Other,
        },
        Err(_) => Side::Other,
    }
}

/// `left op right` of two numerics: `=` and `<>` of their trimmed texts, which a join can hash;
/// the others through numeric_cmp.
fn compare(left: Expr, op: Operator, right: Expr) -> Expr {
    match op {
        Operator::Eq | Operator::NotEq | Operator::IsDistinctFrom | Operator::IsNotDistinctFrom => {
            binary_expr(
                Op::TrimScale.call(vec![left]),
                op,
                Op::TrimScale.call(vec![right]),
            )
        }
        op => binary_expr(Op::Cmp.call(vec![left, right]), op, lit(0)),
    }
}

/// `left op right` as Postgres computes it where a side is numeric's text, a numeric(p,s) divides,
/// or a numeric(p,s) sum, difference or product may need more than the 28 digits a Decimal128 is
/// sent with: None
/// where DataFusion's operator is Postgres's.
fn numeric_binary(left: &Expr, op: Operator, right: &Expr, schema: &DFSchema) -> Option<Expr> {
    let arithmetic = match op {
        Operator::Plus => Some(Op::Add),
        Operator::Minus => Some(Op::Sub),
        Operator::Multiply => Some(Op::Mul),
        Operator::Divide => Some(Op::Div),
        Operator::Modulo => Some(Op::Mod),
        Operator::Eq
        | Operator::NotEq
        | Operator::Lt
        | Operator::LtEq
        | Operator::Gt
        | Operator::GtEq
        | Operator::IsDistinctFrom
        | Operator::IsNotDistinctFrom => None,
        _ => return None,
    };
    // numeric[]s compare element by element, by value: by their keys.
    let lists = [left, right].map(|e| is_numeric_list_expr(e, schema));
    if arithmetic.is_none() && lists.contains(&true) {
        // Postgres compares arrays of one element type only: a numeric[] of decimals too
        // (numeric(p,s)[]); the others are refused as theirs.
        let other = if lists[0] { right } else { left };
        if !lists.iter().all(|l| *l)
            && !matches!(other.get_type(schema), Ok(DataType::List(item))
                if matches!(item.data_type(), DataType::Decimal128(..)))
        {
            return None;
        }
        let key = |e: &Expr| Op::Key.call(vec![as_list(e, schema)]);
        return Some(binary_expr(key(left), op, key(right)));
    }
    let (l, r) = (side(left, schema), side(right, schema));
    // Postgres divides a numeric(p,s) as any numeric, to at least 16 significant digits; Arrow's
    // decimal division keeps s + 4 digits after the point.
    let decimal = |e: &Expr| matches!(e.get_type(schema), Ok(DataType::Decimal128(..)));
    let divides_decimal = op == Operator::Divide
        && (decimal(left) || decimal(right))
        && [l, r]
            .iter()
            .all(|s| matches!(s, Side::Exact | Side::Unknown));
    // Postgres's numeric result has as many digits as it takes; a Decimal128 one is sent through
    // rust_decimal (arrow-pg), which holds 28, as numeric(p <= 28) columns are (D69).
    let digits = |e: &Expr| match e.get_type(schema) {
        Ok(DataType::Decimal128(p, s)) => Some((i32::from(p), i32::from(s))),
        Ok(DataType::Int8 | DataType::UInt8) => Some((3, 0)),
        Ok(DataType::Int16 | DataType::UInt16) => Some((5, 0)),
        Ok(DataType::Int32 | DataType::UInt32) => Some((10, 0)),
        Ok(DataType::Int64) => Some((19, 0)),
        Ok(DataType::UInt64) => Some((20, 0)),
        _ => None,
    };
    let overflows_decimal = (decimal(left) || decimal(right))
        && match (digits(left), digits(right)) {
            (Some((p1, s1)), Some((p2, s2))) => match op {
                Operator::Multiply => p1 + p2 > 28,
                Operator::Plus | Operator::Minus => (p1 - s1).max(p2 - s2) + 1 + s1.max(s2) > 28,
                _ => false,
            },
            _ => false,
        };
    // A string literal next to a numeric literal is a numeric, as Postgres reads an unknown one:
    // `'3' * 2.5`. DataFusion has no coercion of text to a Decimal128. A parameter of no type too:
    // DataFusion would type it the literal's numeric(2,1), rounding 2.25 in `$1 + 1.5`.
    let string = |e: &Expr| match e {
        Expr::Literal(v, _) => !v.is_null() && is_text(&v.data_type()),
        Expr::Placeholder(p) => p.field.is_none(),
        _ => false,
    };
    let unknown_decimal = (decimal(left) && string(right)) || (string(left) && decimal(right));
    if !divides_decimal
        && !overflows_decimal
        && !unknown_decimal
        && ((l != Side::Num && r != Side::Num) || l == Side::Other || r == Side::Other)
    {
        return None;
    }
    // Postgres computes a numeric with a float as float8.
    if l == Side::Float || r == Side::Float {
        let float = |e: &Expr| Op::To.call(vec![e.clone(), lit("float8")]);
        return Some(if l == Side::Num {
            binary_expr(float(left), op, right.clone())
        } else {
            binary_expr(left.clone(), op, float(right))
        });
    }
    let operand = |e: &Expr, side: Side| match side {
        Side::Unknown => Op::In.call(vec![e.clone()]),
        _ => e.clone(),
    };
    let (left, right) = (operand(left, l), operand(right, r));
    Some(match arithmetic {
        Some(arithmetic) => arithmetic.call(vec![left, right]),
        None => compare(left, op, right),
    })
}

/// The operators of numeric, while the statement is planned: type coercion would make the text a
/// number of another type, or refuse it.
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
            SqlOperator::Modulo => Operator::Modulo,
            SqlOperator::Eq => Operator::Eq,
            SqlOperator::NotEq => Operator::NotEq,
            SqlOperator::Lt => Operator::Lt,
            SqlOperator::LtEq => Operator::LtEq,
            SqlOperator::Gt => Operator::Gt,
            SqlOperator::GtEq => Operator::GtEq,
            _ => return Ok(PlannerResult::Original(expr)),
        };
        Ok(match numeric_binary(&expr.left, op, &expr.right, schema) {
            Some(planned) => PlannerResult::Planned(planned),
            None => PlannerResult::Original(expr),
        })
    }
}

/// Casts to and from numeric, negation, BETWEEN, IN and ORDER BY, sum and avg (exact_aggregates),
/// and comparisons the planner did not see: an analyzer rule before type coercion, which would
/// refuse `-a` and make `a IN (1, 2)` compare integers. For the aggregator's session only (as
/// pgtypes::Casts). It also runs on the plan SQL gives (`rewrite_plan`), whose columns are what
/// the client is described (sum of int8 becomes a numeric); running it again changes nothing.
#[derive(Debug)]
struct Rule;

impl AnalyzerRule for Rule {
    fn name(&self) -> &str {
        "strata_numeric"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> DfResult<LogicalPlan> {
        // From the first node rewritten on, every node above it takes its schema again: avg's
        // column is a numeric now, and so is `avg(a) + 1`.
        let mut changed = false;
        let plan = plan.transform_up_with_subqueries(|plan| {
            let mut schema = merge_schema(&plan.inputs());
            if let LogicalPlan::TableScan(scan) = &plan {
                schema.merge(&DFSchema::try_from_qualified_schema(
                    scan.table_name.clone(),
                    &scan.source.schema(),
                )?);
            }
            let plan = match plan {
                LogicalPlan::Distinct(Distinct::All(input))
                    if input.schema().fields().iter().any(|f| unconstrained(f)) =>
                {
                    changed = true;
                    let columns = input.schema().columns().into_iter().map(Expr::Column);
                    group_by_value(Aggregate::try_new(input, columns.collect(), vec![])?)?
                }
                LogicalPlan::Aggregate(aggregate) => {
                    let (aggregate, outputs) = exact_aggregates(aggregate)?;
                    let plan = group_by_value(aggregate)?;
                    match outputs {
                        Some(outputs) => {
                            changed = true;
                            LogicalPlan::Projection(Projection::try_new(outputs, Arc::new(plan))?)
                        }
                        None => plan,
                    }
                }
                // USING's and NATURAL's keys, which compare as `=` does (as intervals.rs keys
                // its): a join on what they store would not match 1.0 with 1.
                LogicalPlan::Join(mut join) => {
                    let (left, right) = (join.left.schema().clone(), join.right.schema().clone());
                    for (l, r) in &mut join.on {
                        if !trimmed(l)
                            && matches!(
                                (side(l, &left), side(r, &right)),
                                (Side::Num, Side::Num | Side::Exact) | (Side::Exact, Side::Num)
                            )
                        {
                            *l = Op::TrimScale.call(vec![l.clone()]);
                            *r = Op::TrimScale.call(vec![r.clone()]);
                            changed = true;
                        }
                    }
                    LogicalPlan::Join(join)
                }
                plan => plan,
            };
            let names = NamePreserver::new(&plan);
            let projection = matches!(plan, LogicalPlan::Projection(_));
            // The numerics an Unnest below takes out of numeric[]s, which its physical plan makes
            // fields of anew: Op::Element of them marks them there (pg_typeof, the client's).
            let elements: Vec<String> = match &plan {
                LogicalPlan::Projection(p) => match p.input.as_ref() {
                    LogicalPlan::Unnest(unnest) => (unnest.list_type_columns.iter())
                        .map(|(_, c)| c.output_column.name.clone())
                        .filter(|name| {
                            (unnest.schema.field_with_unqualified_name(name))
                                .is_ok_and(|f| is_numeric(f))
                        })
                        .collect(),
                    _ => vec![],
                },
                _ => vec![],
            };
            let plan = plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let expr = match elements.is_empty() {
                    true => Transformed::no(expr),
                    false => expr.transform_down(|e| match &e {
                        Expr::ScalarFunction(f) if f.name() == Op::Element.name() => {
                            Ok(Transformed::new(e, false, TreeNodeRecursion::Jump))
                        }
                        Expr::Column(c) if elements.contains(&c.name) => Ok(Transformed::new(
                            Op::Element.call(vec![e]),
                            true,
                            TreeNodeRecursion::Jump,
                        )),
                        _ => Ok(Transformed::no(e)),
                    })?,
                };
                let wrapped = expr.transformed;
                let rewritten = expr.data.transform_up(|e| rewrite(e, &schema))?;
                let rewritten = Transformed::new(
                    rewritten.data,
                    rewritten.transformed || wrapped,
                    rewritten.tnr,
                );
                // A numeric CASE's column is a numeric: marked as one by numeric_in.
                let numeric_case =
                    |e: &Expr| matches!(e, Expr::Case(_)) && is_numeric_expr(e, &schema);
                let rewritten = match rewritten.data {
                    e if projection && numeric_case(&e) => Transformed::yes(Op::In.call(vec![e])),
                    Expr::Alias(mut alias) if projection && numeric_case(&alias.expr) => {
                        alias.expr = Box::new(Op::In.call(vec![*alias.expr]));
                        Transformed::yes(Expr::Alias(alias))
                    }
                    e => Transformed::new(e, rewritten.transformed, rewritten.tnr),
                };
                Ok(rewritten.update_data(|e| name.restore(e)))
            })?;
            // Arrow sorts text as text: by the keys, in numeric's order. After the rewrite, which
            // makes a CASE of a numeric and a number one.
            let mut plan = plan;
            if let LogicalPlan::Sort(sort) = &mut plan.data {
                for s in &mut sort.expr {
                    if is_numeric_expr(&s.expr, &schema) || is_numeric_list_expr(&s.expr, &schema) {
                        s.expr = Op::Key.call(vec![s.expr.clone()]);
                        plan.transformed = true;
                    }
                }
            }
            changed |= plan.transformed;
            let mut plan = match changed {
                true => plan.data.recompute_schema().map(Transformed::yes)?,
                false => plan,
            };
            // The elements of numeric[]s it takes out: numerics, which its schema made again.
            if let LogicalPlan::Unnest(unnest) = &mut plan.data
                && datafusion::sql::utils::mark_unnested(unnest)?
            {
                changed = true;
                plan.transformed = true;
            }
            Ok(plan)
        })?;
        Ok(plan.data)
    }
}

/// The results of a CASE, or the arguments of coalesce and the like, which are of one type in
/// Postgres: where one is numeric's text, the others are numerics too (a number, a literal), or
/// float8s where one is a float. None where none is numeric, or one is of another type, which type
/// coercion takes.
fn unify(values: &[&Expr], schema: &DFSchema) -> Option<Vec<Expr>> {
    let sides: Vec<Side> = values.iter().map(|v| side(v, schema)).collect();
    if sides.contains(&Side::Other) {
        return None;
    }
    // Integers and decimals of more than one type, a decimal among them: numerics too, each its
    // own scale (`coalesce(1, 2.5)` is 1), where Arrow's common decimal would give them one.
    let exact: Vec<DataType> = (values.iter().zip(&sides))
        .filter(|(_, side)| **side == Side::Exact)
        .filter_map(|(v, _)| v.get_type(schema).ok())
        .collect();
    let mixed = !sides.contains(&Side::Float)
        && exact.iter().any(|t| matches!(t, DataType::Decimal128(..)))
        && exact.windows(2).any(|w| w[0] != w[1]);
    // Decimals and floats: the widest float, where Arrow's common type would be a decimal.
    let float = (values.iter().zip(&sides))
        .filter(|(_, side)| **side == Side::Float)
        .filter_map(|(v, _)| v.get_type(schema).ok())
        .max_by_key(|ty| *ty == DataType::Float64);
    let decimal_float =
        float.is_some() && exact.iter().any(|t| matches!(t, DataType::Decimal128(..)));
    if !sides.contains(&Side::Num) && !mixed && !decimal_float {
        return None;
    }
    Some(
        values
            .iter()
            .zip(sides)
            .map(|(&v, side)| match (side, &float) {
                (Side::Num, Some(_)) => Op::To.call(vec![v.clone(), lit("float8")]),
                (Side::Exact, Some(ty)) if decimal_float => {
                    Expr::Cast(Cast::new(Box::new(v.clone()), ty.clone()))
                }
                (Side::Exact | Side::Unknown, None) => Op::In.call(vec![v.clone()]),
                _ => v.clone(),
            })
            .collect(),
    )
}

/// The rule on the plan SQL gives, so that the columns described to the client are the ones the
/// statement returns (as types::pg_numeric_coercion).
pub fn rewrite_plan(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    Rule.analyze(plan, &ConfigOptions::default())
}

/// Whether `e` is trim_scale's: what the rule made of a value it compares or groups.
fn trimmed(e: &Expr) -> bool {
    matches!(e, Expr::ScalarFunction(f) if f.name() == Op::TrimScale.name())
}

/// avg of integers and of numeric(p,s), and sum of bigints and of numeric(p,s), which NumericAgg
/// computes as Postgres does, a numeric, one value at a time: here DataFusion's own sum of the
/// values as Decimal128(38, s) instead, vectorized, whose partials the leaves compute (pushdown's
/// DecimalSum), and for avg the count, divided as numeric's. The Projection to put above the
/// aggregate, which makes the same numerics and gives its columns their names again, is None where
/// nothing changed.
fn exact_aggregates(aggregate: Aggregate) -> DfResult<(Aggregate, Option<Vec<Expr>>)> {
    let input = aggregate.input.schema().clone();
    // avg, and the scale of the sum, of an aggregate to compute exactly.
    // Under its name, as subquery.rs keeps an aggregate's whose argument it moved: the output
    // columns take the aggregate's names anyway.
    let unaliased = |e: &Expr| match e {
        Expr::Alias(a) => a.expr.as_ref().clone(),
        e => e.clone(),
    };
    let exact = |e: &Expr| -> Option<(bool, i8)> {
        let Expr::AggregateFunction(f) = unaliased(e) else {
            return None;
        };
        let avg = match f.func.name() {
            "avg" => true,
            // Not DataFusion's sum, which this rewrite leaves.
            "sum" if !Arc::ptr_eq(&f.func, &sum_udaf()) => false,
            _ => return None,
        };
        let [arg] = f.params.args.as_slice() else {
            return None;
        };
        let (_, field) = arg.to_field(&input).ok()?;
        // A money's Int64 is its cents: its sum is a money (money.rs's MoneyAgg).
        if crate::pgtypes::is_money(&field) {
            return None;
        }
        match field.data_type() {
            DataType::Decimal128(_, s) => Some((avg, *s)),
            DataType::Int64 => Some((avg, 0)),
            ty if avg && ty.is_integer() => Some((avg, 0)),
            _ => None,
        }
    };
    if !aggregate.aggr_expr.iter().any(|e| exact(e).is_some()) {
        return Ok((aggregate, None));
    }
    enum Output {
        Same(usize),
        Sum(usize),
        Avg(usize, usize),
    }
    let mut aggr_expr: Vec<Expr> = Vec::new();
    let mut add = |e: Expr| {
        let k = aggr_expr.len();
        aggr_expr.push(e.alias(format!("__strata_exact_{k}")));
        k
    };
    let mut outputs = Vec::new();
    let mut kept = Vec::new();
    for e in &aggregate.aggr_expr {
        let (Some((avg, scale)), Expr::AggregateFunction(f)) = (exact(e), unaliased(e)) else {
            kept.push(e.clone());
            outputs.push(Output::Same(kept.len() - 1));
            continue;
        };
        let arg = f.params.args[0].clone();
        let mut sum = f.clone();
        sum.func = sum_udaf();
        sum.params.args = vec![Expr::Cast(Cast::new(
            Box::new(arg.clone()),
            DataType::Decimal128(38, scale),
        ))];
        let sum = add(Expr::AggregateFunction(sum));
        outputs.push(if avg {
            let mut count = f.clone();
            count.func = count_udaf();
            count.params.args = vec![arg];
            Output::Avg(sum, add(Expr::AggregateFunction(count)))
        } else {
            Output::Sum(sum)
        });
    }
    // The kept aggregates keep their names; the new ones follow them.
    let shift = kept.len();
    let rewritten = Aggregate::try_new(
        aggregate.input.clone(),
        aggregate.group_expr.clone(),
        kept.into_iter().chain(aggr_expr).collect(),
    )?;
    let out = rewritten.schema.clone();
    // The group columns, and grouping sets' id with them.
    let groups = aggregate.schema.fields().len() - aggregate.aggr_expr.len();
    let column = |i: usize| Expr::Column(Column::from(out.qualified_field(i)));
    let mut exprs: Vec<Expr> = (0..groups).map(column).collect();
    for output in outputs {
        exprs.push(match output {
            Output::Same(k) => column(groups + k),
            Output::Sum(k) => Op::In.call(vec![column(groups + shift + k)]),
            Output::Avg(sum, count) => Op::Div.call(vec![
                column(groups + shift + sum),
                column(groups + shift + count),
            ]),
        });
    }
    let exprs = exprs
        .into_iter()
        .enumerate()
        .map(|(i, e)| {
            let (qualifier, field) = aggregate.schema.qualified_field(i);
            e.alias_qualified(qualifier.cloned(), field.name())
        })
        .collect();
    Ok((rewritten, Some(exprs)))
}

/// numeric without a typmod, whose equal values may print differently: `1.5` and `1.50`.
fn unconstrained(field: &Field) -> bool {
    numeric_typmod(field) == Some(None) || crate::pgtypes::is_numeric_list(field.data_type())
}

/// Groups by numeric's value, not its text: by the trimmed text, and each group shows one of its
/// values, as Postgres's.
fn group_by_value(aggregate: Aggregate) -> DfResult<LogicalPlan> {
    let free = |e: &Expr, input: &DFSchema| {
        !trimmed(e) && e.unnamed_field(input).is_ok_and(|f| unconstrained(&f))
    };
    group_by_key(
        aggregate,
        |e, input| free(e, input).then(|| Op::TrimScale.call(vec![e.clone()])),
        // A numeric's bytes in its order (Num::key); a numeric[]'s array_agg is of two dimensions.
        |e, input| {
            (free(e, input) && !is_numeric_list_expr(e, input))
                .then(|| Op::Key.call(vec![e.clone()]))
        },
    )
}

/// Groups by `key` of the group expressions it gives one for, values that are equal but differ
/// in their bits, and each group shows one of its values, as Postgres's. The same for DISTINCT
/// aggregates, which DataFusion may make a grouping; array_agg's shows its values, by `order`, a
/// key in the type's order (strata_distinct_by). Under a Projection that gives the aggregate's
/// columns their names again.
pub(crate) fn group_by_key(
    aggregate: Aggregate,
    key: impl Fn(&Expr, &DFSchema) -> Option<Expr>,
    order: impl Fn(&Expr, &DFSchema) -> Option<Expr>,
) -> DfResult<LogicalPlan> {
    let input = aggregate.input.schema().clone();
    let key = |e: &Expr| key(e, &input);
    let free = |e: &Expr| key(e).is_some();
    let mut changed = false;
    let aggr_expr: Vec<Expr> = aggregate
        .aggr_expr
        .iter()
        .enumerate()
        .map(|(i, e)| {
            // An aggregate whose FILTER coercion changed its name comes under an alias of the
            // name it had.
            let f = match e {
                Expr::Alias(a) => a.expr.as_ref(),
                e => e,
            };
            let Expr::AggregateFunction(f) = f else {
                return e.clone();
            };
            if !f.params.distinct || !f.params.args.iter().any(free) {
                return e.clone();
            }
            changed = true;
            // Named apart, as calls that differ in their order only would not be; the Projection
            // above gives the aggregate's name back.
            let name = format!("__strata_keyed_{i}");
            if let ("array_agg", [arg]) = (f.func.name(), f.params.args.as_slice())
                && let Some(ordered) = order(arg, &input)
            {
                let sort = f.params.order_by.first();
                // The Rule may have taken a numeric's ORDER BY into NumericArrayAgg already.
                let taken =
                    (f.func.inner().downcast_ref::<NumericArrayAgg>()).and_then(|a| a.order);
                let options = taken.unwrap_or(SortOptions {
                    descending: sort.is_some_and(|s| !s.asc),
                    nulls_first: sort.is_some_and(|s| s.nulls_first),
                });
                return Expr::AggregateFunction(AggregateFunction::new_udf(
                    distinct_by(options),
                    vec![arg.clone(), ordered],
                    false,
                    f.params.filter.clone(),
                    vec![],
                    None,
                ))
                .alias(name);
            }
            let mut f = f.clone();
            f.params.args = f
                .params
                .args
                .into_iter()
                .map(|a| key(&a).unwrap_or(a))
                .collect();
            Expr::AggregateFunction(f).alias(name)
        })
        .collect();
    let grouping_sets = aggregate
        .group_expr
        .iter()
        .any(|e| matches!(e, Expr::GroupingSet(_)));
    let regroup = !grouping_sets && aggregate.group_expr.iter().any(free);
    if !changed && !regroup {
        return Ok(LogicalPlan::Aggregate(aggregate));
    }
    let mut group = Vec::with_capacity(aggregate.group_expr.len());
    let mut shown = Vec::new();
    // A numeric[]'s value is shown unmarked, which first_value's makes it (a scalar's list is
    // made anew), and marked again above.
    let list = |e: &Expr| is_numeric_list_expr(e, &input);
    let texts = DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)));
    for g in &aggregate.group_expr {
        if let Some(keyed) = key(g).filter(|_| regroup) {
            group.push(keyed);
            let value = match list(g) {
                true => Expr::Cast(Cast::new(Box::new(g.clone()), texts.clone())),
                false => g.clone(),
            };
            shown.push(Expr::AggregateFunction(AggregateFunction::new_udf(
                first_value_udaf(),
                vec![value],
                false,
                None,
                vec![],
                None,
            )));
        } else {
            group.push(g.clone());
        }
    }
    let (groups, aggregates) = (group.len(), aggr_expr.len());
    let regrouped = Aggregate::try_new(
        aggregate.input.clone(),
        group,
        aggr_expr.into_iter().chain(shown).collect(),
    )?;
    let out = regrouped.schema.clone();
    let column = |i: usize| Expr::Column(Column::from(out.qualified_field(i)));
    let mut next_shown = groups + aggregates;
    let mut exprs = Vec::with_capacity(groups + aggregates);
    for i in 0..groups + aggregates {
        let source = if i < groups && regroup && free(&aggregate.group_expr[i]) {
            next_shown += 1;
            match list(&aggregate.group_expr[i]) {
                true => Op::List.call(vec![column(next_shown - 1)]),
                false => column(next_shown - 1),
            }
        } else {
            column(i)
        };
        let (qualifier, field) = aggregate.schema.qualified_field(i);
        exprs.push(source.alias_qualified(qualifier.cloned(), field.name()));
    }
    Ok(LogicalPlan::Projection(Projection::try_new(
        exprs,
        Arc::new(LogicalPlan::Aggregate(regrouped)),
    )?))
}

/// `strata_distinct_by(value, order)`: array_agg(DISTINCT value) of a type whose equal values may
/// differ (`'1 day'` and `'24 hours'`, `1.0` and `1.00`, bpchar's trailing spaces), as Postgres
/// gives it: a value of each `order`, an ordering key that equal values share, in its order.
/// DataFusion's DISTINCT of the key would show the key in the values' place.
#[derive(Debug, PartialEq, Eq, Hash)]
struct DistinctBy {
    options: SortOptions,
    signature: Signature,
}

fn distinct_by(options: SortOptions) -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::new_from_impl(DistinctBy {
        options,
        signature: Signature::any(2, Volatility::Immutable),
    }))
}

impl AggregateUDFImpl for DistinctBy {
    fn name(&self) -> &str {
        "strata_distinct_by"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::new_list(arg_types[0].clone(), true))
    }

    /// The list of the value's field, its marks with it (a numeric[]'s are its elements'); a
    /// bpchar's list the planner marks a bpchar[] (string_array_agg).
    fn return_field(&self, fields: &[FieldRef]) -> DfResult<FieldRef> {
        let item = fields[0]
            .as_ref()
            .clone()
            .with_name("item")
            .with_nullable(true);
        let list = DataType::List(Arc::new(item));
        Ok(Arc::new(Field::new(self.name(), list, true)))
    }

    /// The values come sorted by their order, whatever the input's.
    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }

    fn accumulator(&self, args: AccumulatorArgs) -> DfResult<Box<dyn Accumulator>> {
        let DataType::List(item) = args.return_field.data_type() else {
            return internal_err!("strata_distinct_by returns a list");
        };
        Ok(Box::new(DistinctByAccumulator {
            options: self.options,
            item: Arc::clone(item),
            value: args.expr_fields[0].data_type().clone(),
            order: args.expr_fields[1].data_type().clone(),
            seen: HashMap::new(),
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DfResult<Vec<FieldRef>> {
        let list = |state: &str, field: &FieldRef| {
            let item = Field::new_list_field(field.data_type().clone(), true);
            let name = format_state_name(args.name, state);
            Arc::new(Field::new(name, DataType::List(Arc::new(item)), true))
        };
        Ok(vec![
            list("values", &args.input_fields[0]),
            list("orders", &args.input_fields[1]),
        ])
    }
}

#[derive(Debug)]
struct DistinctByAccumulator {
    options: SortOptions,
    /// The list's item field, whose marks (numeric's) the values' arrays lack.
    item: FieldRef,
    value: DataType,
    order: DataType,
    /// Each order's least value in its representation's order. Postgres shows the first in
    /// the input's order, which the partitions' partials, merged as they come, do not have: the
    /// first would differ from one run to the next.
    seen: HashMap<ScalarValue, ScalarValue>,
}

impl DistinctByAccumulator {
    fn add(&mut self, values: &ArrayRef, orders: &ArrayRef) -> DfResult<()> {
        for row in 0..values.len() {
            let order = ScalarValue::try_from_array(orders, row)?;
            let value = ScalarValue::try_from_array(values, row)?;
            match self.seen.entry(order) {
                Entry::Vacant(e) => {
                    e.insert(value);
                }
                Entry::Occupied(mut e) => {
                    if value.partial_cmp(e.get()) == Some(std::cmp::Ordering::Less) {
                        e.insert(value);
                    }
                }
            }
        }
        Ok(())
    }

    /// The values and their orders, in the orders' order.
    fn sorted(&self) -> DfResult<(ArrayRef, ArrayRef)> {
        let (orders, values): (Vec<_>, Vec<_>) = self
            .seen
            .iter()
            .map(|(o, v)| (o.clone(), v.clone()))
            .unzip();
        let orders = match orders.is_empty() {
            true => datafusion::arrow::array::new_empty_array(&self.order),
            false => ScalarValue::iter_to_array(orders)?,
        };
        let values = match values.is_empty() {
            true => datafusion::arrow::array::new_empty_array(&self.value),
            false => ScalarValue::iter_to_array(values)?,
        };
        let indices = sort_to_indices(&orders, Some(self.options), None)?;
        Ok((
            take(&values, &indices, None)?,
            take(&orders, &indices, None)?,
        ))
    }
}

impl Accumulator for DistinctByAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        self.add(&values[0], &values[1])
    }

    /// NULL of no rows, as array_agg's.
    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        if self.seen.is_empty() {
            let null = ListArray::new_null(Arc::clone(&self.item), 1);
            return Ok(ScalarValue::List(Arc::new(null)));
        }
        let (values, _) = self.sorted()?;
        let offsets = OffsetBuffer::from_lengths([values.len()]);
        Ok(ScalarValue::List(Arc::new(ListArray::new(
            Arc::clone(&self.item),
            offsets,
            values,
            None,
        ))))
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + (self.seen.iter())
                .map(|(o, v)| o.size() + v.size())
                .sum::<usize>()
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        let (values, orders) = self.sorted()?;
        let list = |a: ArrayRef| {
            ScalarValue::List(Arc::new(
                datafusion::common::utils::SingleRowListArrayBuilder::new(a).build_list_array(),
            ))
        };
        Ok(vec![list(values), list(orders)])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        let (values, orders) = (states[0].as_list::<i32>(), states[1].as_list::<i32>());
        for row in 0..values.len() {
            if values.is_valid(row) && orders.is_valid(row) {
                self.add(&values.value(row), &orders.value(row))?;
            }
        }
        Ok(())
    }
}

/// Whether `e` is a numeric[] (pgtypes::is_numeric_list).
fn is_numeric_list_expr(e: &Expr, schema: &DFSchema) -> bool {
    e.get_type(schema)
        .is_ok_and(|t| crate::pgtypes::is_numeric_list(&t))
}

/// `e` as a numeric[]: another array its elements' numerics (Op::Array of their texts), text as
/// array_in reads it (pgtypes::Casts), which Op::Array's second argument tells.
fn as_list(e: &Expr, schema: &DFSchema) -> Expr {
    match e.get_type(schema) {
        _ if is_numeric_list_expr(e, schema) => e.clone(),
        Ok(DataType::List(_) | DataType::Null) => Op::Array.call(vec![e.clone()]),
        _ => {
            let texts = DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)));
            let texts = Expr::Cast(Cast::new(Box::new(e.clone()), texts));
            Op::Array.call(vec![texts, lit(true)])
        }
    }
}

/// A numeric[] `e` as a list of plain text, which DataFusion's functions may make anew; others as
/// they are.
fn plain_list(e: &Expr, schema: &DFSchema) -> Expr {
    match is_numeric_list_expr(e, schema) {
        true => {
            let texts = DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)));
            Expr::Cast(Cast::new(Box::new(e.clone()), texts))
        }
        false => e.clone(),
    }
}

/// `e` as a numeric: an integer, decimal or literal as numeric_in reads it.
fn as_numeric(e: &Expr, schema: &DFSchema) -> Expr {
    match is_numeric_expr(e, schema) {
        true => e.clone(),
        false => Op::In.call(vec![e.clone()]),
    }
}

fn rewrite(e: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    let numeric = |e: &Expr| is_numeric_expr(e, schema);
    let list = |e: &Expr| is_numeric_list_expr(e, schema);
    let yes = |e: Expr| Ok(Transformed::yes(e));
    match &e {
        // A cast to numeric[]: Op::Array of the value as a list of texts (text as array_in reads
        // it, pgtypes::Casts), whose value keeps the mark where a constant's cast would not. A
        // parameter's type is the cast's.
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field })
            if crate::pgtypes::is_numeric_list(field.data_type())
                && !matches!(expr.as_ref(), Expr::Placeholder(_)) =>
        {
            let value = match expr
                .get_type(schema)
                .is_ok_and(|t| crate::pgtypes::is_numeric_list(&t))
            {
                true => expr.as_ref().clone(),
                false => as_list(expr, schema),
            };
            // numeric(p,s)[] past a decimal's precision: each element rounded to s.
            match field.data_type() {
                DataType::List(item) => match PgType::of_field(item) {
                    Some(ty @ PgType::NumericText { typmod: Some(_) }) => {
                        yes(Op::To.call(vec![value, lit(ty.name())]))
                    }
                    _ => yes(value),
                },
                _ => yes(value),
            }
        }
        // A cast of a numeric[] to an array of another type than text: each element's, as
        // Postgres casts a numeric (`::int[]` rounds), of any dimensions.
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field })
            if (expr.get_type(schema)).is_ok_and(|t| {
                crate::pgtypes::is_numeric_list(&crate::multidim::flat_type(&t))
            }) && matches!(crate::multidim::flat_type(field.data_type()),
                    DataType::List(item) if !is_text(item.data_type())
                    // A vector's, which Arrow's cast makes
                    && !crate::vector::is_vector(&DataType::List(Arc::clone(&item)))
                    && PgType::of_field(&item).and_then(crate::types::Element::of).is_some()) =>
        {
            let DataType::List(item) = crate::multidim::flat_type(field.data_type()) else {
                unreachable!("matched a list");
            };
            let ty = PgType::of_field(&item)
                .filter(|ty| ty.arrow() == *item.data_type())
                .ok_or_else(|| {
                    refusal(Refusal::new(
                        "42846",
                        format!("cannot cast type numeric[] to {}", field.data_type()),
                    ))
                })?;
            let ty = cast_target(ty).map_err(refusal)?;
            yes(Op::To.call(vec![expr.as_ref().clone(), lit(ty.name())]))
        }
        // To and from money: pgtypes::Casts's numeric_cash and cash_numeric. A cast's field is
        // its type's, where DataFusion's to_field of it keeps its operand's marks.
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field })
            if crate::pgtypes::is_money(field)
                || match expr.as_ref() {
                    Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => {
                        crate::pgtypes::is_money(field)
                    }
                    e => (e.unnamed_field(schema)).is_ok_and(|f| crate::pgtypes::is_money(&f)),
                } =>
        {
            Ok(Transformed::no(e))
        }
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) => {
            // A parameter's value is the client's text, or a number.
            let from = match expr.as_ref() {
                Expr::Placeholder(_) => None,
                expr => expr
                    .to_field(schema)
                    .ok()
                    .and_then(|(_, f)| numeric_typmod(&f)),
            };
            match (from, numeric_typmod(field)) {
                (Some(from), Some(to)) if from == to => Ok(Transformed::no(e)),
                (_, Some(typmod)) => {
                    let mut args = vec![expr.as_ref().clone()];
                    if typmod.is_some() {
                        args.push(lit(PgType::NumericText { typmod }.name()));
                    }
                    yes(Op::In.call(args))
                }
                (Some(_), None) if is_text(field.data_type()) => Ok(Transformed::no(e)),
                (Some(_), None) => {
                    let ty = PgType::of_field(field)
                        .filter(|ty| ty.arrow() == *field.data_type())
                        .ok_or_else(|| {
                            refusal(Refusal::new(
                                "42846",
                                format!("cannot cast type numeric to {}", field.data_type()),
                            ))
                        })?;
                    let ty = cast_target(ty).map_err(refusal)?;
                    yes(Op::To.call(vec![expr.as_ref().clone(), lit(ty.name())]))
                }
                (None, None) => Ok(Transformed::no(e)),
            }
        }
        Expr::Negative(inner) if numeric(inner) => yes(Op::Neg.call(vec![inner.as_ref().clone()])),
        Expr::Between(Between {
            expr,
            negated,
            low,
            high,
        }) if numeric(expr) => {
            let within = compare(expr.as_ref().clone(), Operator::GtEq, low.as_ref().clone()).and(
                compare(expr.as_ref().clone(), Operator::LtEq, high.as_ref().clone()),
            );
            yes(if *negated { !within } else { within })
        }
        Expr::InList(InList {
            expr,
            list,
            negated,
        }) if numeric(expr) && !trimmed(expr) => yes(Expr::InList(InList {
            expr: Box::new(Op::TrimScale.call(vec![expr.as_ref().clone()])),
            list: list
                .iter()
                .map(|i| Op::TrimScale.call(vec![i.clone()]))
                .collect(),
            negated: *negated,
        })),
        // As `=` compares a numeric with a numeric or an integer.
        Expr::InSubquery(s) if !trimmed(&s.expr) => {
            let inner = s.subquery.subquery.schema();
            let value = Expr::Column(Column::from(inner.qualified_field(0)));
            match (side(&s.expr, schema), side(&value, inner)) {
                (Side::Num, Side::Num | Side::Exact) | (Side::Exact, Side::Num) => {
                    let trim = |e: Expr| Op::TrimScale.call(vec![e]);
                    yes(crate::subquery::keyed_in(s.clone(), trim, trim)?)
                }
                _ => Ok(Transformed::no(e)),
            }
        }
        Expr::WindowFunction(w) => {
            let mut w = w.clone();
            let mut changed = false;
            // A window function whose value is its numeric[] argument's: of a plain list, marked
            // again.
            if let WindowFunctionDefinition::WindowUDF(f) = &w.fun
                && matches!(
                    f.name(),
                    "lag" | "lead" | "first_value" | "last_value" | "nth_value"
                )
                && w.params.args.first().is_some_and(list)
            {
                let inner = Arc::clone(f);
                w.fun = WindowFunctionDefinition::WindowUDF(Arc::new(WindowUDF::new_from_impl(
                    NumericWindow { inner },
                )));
                w.params.args = (w.params.args.iter())
                    .map(|a| plain_list(a, schema))
                    .collect();
                changed = true;
            }
            // A window's ORDER BY sorts as Sort does, by the key's hex text, which sorts as its
            // bytes: a RANGE frame, the default one too, takes no binary.
            for s in &mut w.params.order_by {
                if numeric(&s.expr) {
                    let key = Op::Key.call(vec![s.expr.clone()]);
                    s.expr = datafusion::functions::encoding::expr_fn::encode(key, lit("hex"));
                    changed = true;
                }
            }
            // sum of int8 is a numeric, which NumericAgg computes of a decimal; DataFusion's sum
            // wraps around past int8's range. Not a money's cents, whose sum is a money.
            if let WindowFunctionDefinition::AggregateUDF(f) = &w.fun
                && f.name() == "sum"
                && !Arc::ptr_eq(f, &sum_udaf())
                && let [arg] = w.params.args.as_mut_slice()
                && matches!(arg.get_type(schema), Ok(DataType::Int64))
                && !(arg.unnamed_field(schema)).is_ok_and(|f| crate::pgtypes::is_money(&f))
            {
                *arg = Expr::Cast(Cast::new(
                    Box::new(arg.clone()),
                    DataType::Decimal128(38, 0),
                ));
                changed = true;
            }
            match changed {
                true => yes(Expr::WindowFunction(w)),
                false => Ok(Transformed::no(e)),
            }
        }
        // A CASE of a numeric[] and other arrays: numeric[]s, as Postgres's common type of them.
        Expr::Case(case)
            if (case.when_then_expr.iter().map(|(_, t)| t.as_ref()))
                .chain(case.else_expr.as_deref())
                .any(list)
                && !(case.when_then_expr.iter().map(|(_, t)| t.as_ref()))
                    .chain(case.else_expr.as_deref())
                    .all(|r| list(r) || matches!(r, Expr::Literal(v, _) if v.is_null())) =>
        {
            let mut case = case.clone();
            for (_, then) in &mut case.when_then_expr {
                **then = as_list(then, schema);
            }
            if let Some(otherwise) = &mut case.else_expr {
                **otherwise = as_list(otherwise, schema);
            }
            yes(Expr::Case(case))
        }
        Expr::Case(case) => {
            let mut case = case.clone();
            let mut changed = false;
            // `CASE n WHEN 1.5 …` compares as `=` does.
            if let Some(operand) = case.expr.take() {
                match case
                    .when_then_expr
                    .iter()
                    .map(|(when, _)| numeric_binary(&operand, Operator::Eq, when, schema))
                    .collect::<Option<Vec<Expr>>>()
                {
                    Some(conditions) => {
                        for ((when, _), condition) in case.when_then_expr.iter_mut().zip(conditions)
                        {
                            **when = condition;
                        }
                        changed = true;
                    }
                    None => case.expr = Some(operand),
                }
            }
            let results: Vec<&Expr> = case
                .when_then_expr
                .iter()
                .map(|(_, then)| then.as_ref())
                .chain(case.else_expr.as_deref())
                .collect();
            if let Some(unified) = unify(&results, schema)
                && unified.iter().zip(&results).any(|(u, r)| u != *r)
            {
                let mut unified = unified.into_iter();
                for (_, then) in &mut case.when_then_expr {
                    **then = unified.next().expect("one per result");
                }
                if let Some(otherwise) = &mut case.else_expr {
                    **otherwise = unified.next().expect("one per result");
                }
                changed = true;
            }
            let case = Expr::Case(case);
            match changed {
                // A numeric of them marked as one by numeric_in wherever it is, an argument's
                // (`pg_typeof(CASE … 1 ELSE 2.5 END)`) too, not only a projection's column.
                true if is_numeric_expr(&case, schema) => yes(Op::In.call(vec![case])),
                true => yes(case),
                false => Ok(Transformed::no(e)),
            }
        }
        Expr::ScalarFunction(f)
            if matches!(f.name(), "coalesce" | "greatest" | "least" | "nullif") =>
        {
            let values: Vec<&Expr> = f.args.iter().collect();
            match unify(&values, schema) {
                Some(args) if args.iter().any(numeric) => {
                    let op = match f.name() {
                        "coalesce" => Op::Coalesce,
                        "greatest" => Op::Greatest,
                        "least" => Op::Least,
                        _ => Op::NullIf,
                    };
                    yes(op.call(args))
                }
                // With a float: float8s, which DataFusion's function takes.
                Some(args) => yes(Expr::ScalarFunction(ScalarFunction::new_udf(
                    f.func.clone(),
                    args,
                ))),
                None => Ok(Transformed::no(e)),
            }
        }
        // Op::List or Op::Element of its own value: the rule wrapped the call again where it ran
        // on its own plan (rewrite_plan, then the analyzer).
        Expr::ScalarFunction(f)
            if [Op::List.name(), Op::Element.name()].contains(&f.name())
                && matches!(&f.args[..], [Expr::ScalarFunction(inner)] if inner.name() == f.name()) =>
        {
            yes(f.args[0].clone())
        }
        // DataFusion's array functions of a numeric[]: the elements they take numerics, the
        // lists numeric[]s; those that compare elements by their keys, as `=` compares by value
        // (`1.50` is 1.5); a list they give marked as numeric[] again, an element as numeric.
        Expr::ScalarFunction(f) if f.args.iter().any(list) => {
            let args = &f.args;
            let call = |args: Vec<Expr>| {
                Expr::ScalarFunction(ScalarFunction::new_udf(f.func.clone(), args))
            };
            let key = |e: Expr| Op::Key.call(vec![e]);
            match (f.name(), &args[..]) {
                ("array_append", [l, x]) => {
                    yes(Op::List.call(vec![call(vec![as_list(l, schema), as_numeric(x, schema)])]))
                }
                ("array_prepend", [x, l]) => {
                    yes(Op::List.call(vec![call(vec![as_numeric(x, schema), as_list(l, schema)])]))
                }
                ("array_concat", lists) => yes(Op::List.call(vec![call(
                    lists.iter().map(|l| as_list(l, schema)).collect(),
                )])),
                ("array_slice" | "array_pop_front" | "array_pop_back", [l, rest @ ..]) => {
                    let mut args = vec![as_list(l, schema)];
                    args.extend(rest.iter().cloned());
                    yes(Op::List.call(vec![call(args)]))
                }
                ("array_element", [l, i]) => {
                    yes(Op::Element.call(vec![call(vec![l.clone(), i.clone()])]))
                }
                ("array_position" | "array_positions" | "array_has", [l, x, rest @ ..]) => {
                    let mut args = vec![key(as_list(l, schema)), key(as_numeric(x, schema))];
                    args.extend(rest.iter().cloned());
                    yes(call(args))
                }
                ("array_has_all" | "array_has_any", [a, b]) => {
                    yes(call(vec![key(as_list(a, schema)), key(as_list(b, schema))]))
                }
                ("array_remove", [l, x]) => {
                    yes(Op::Remove.call(vec![as_list(l, schema), as_numeric(x, schema)]))
                }
                ("array_replace", [l, x, y]) => yes(Op::Replace.call(vec![
                    as_list(l, schema),
                    as_numeric(x, schema),
                    as_numeric(y, schema),
                ])),
                ("coalesce" | "nullif", args) if !args.iter().all(list) => {
                    yes(call(args.iter().map(|a| as_list(a, schema)).collect()))
                }
                ("array_min", [l]) => yes(Op::Least.call(vec![l.clone()])),
                ("array_max", [l]) => yes(Op::Greatest.call(vec![l.clone()])),
                _ => Ok(Transformed::no(e)),
            }
        }
        // A DISTINCT array_agg ordered by its numeric, as Postgres requires it to be: its list
        // sorted by value instead (NumericArrayAgg), which DataFusion's ORDER BY of a DISTINCT
        // aggregate cannot be by a key.
        Expr::AggregateFunction(f)
            if f.params.distinct
                && f.func.name() == "array_agg"
                && matches!((&f.params.order_by[..], &f.params.args[..]), ([s], [a])
                    if numeric(&s.expr)
                        // group_by_key's trimmed argument, of the column ordered by
                        && (*a == s.expr || *a == Op::TrimScale.call(vec![s.expr.clone()]))) =>
        {
            let mut f = f.clone();
            let sort = f.params.order_by.remove(0);
            let order = SortOptions::new(!sort.asc, sort.nulls_first);
            f.func = NumericArrayAgg::wrap(AggregateUDF::clone(&f.func), Some(order));
            yes(Expr::AggregateFunction(f))
        }
        // An aggregate's ORDER BY sorts numerics and numeric[]s by their keys, as Sort does.
        Expr::AggregateFunction(f)
            if (f.params.order_by.iter()).any(|s| numeric(&s.expr) || list(&s.expr)) =>
        {
            let mut f = f.clone();
            for s in &mut f.params.order_by {
                if numeric(&s.expr) || list(&s.expr) {
                    s.expr = Op::Key.call(vec![s.expr.clone()]);
                }
            }
            yes(Expr::AggregateFunction(f))
        }
        // An ARRAY's elements, numerics where one is: `ARRAY[i, n]` is a numeric[].
        Expr::ScalarFunction(f) if f.name() == "make_array" => {
            let values: Vec<&Expr> = f.args.iter().collect();
            match unify(&values, schema) {
                Some(args) if args.iter().zip(&values).any(|(a, v)| a != *v) => yes(
                    Expr::ScalarFunction(ScalarFunction::new_udf(f.func.clone(), args)),
                ),
                _ => Ok(Transformed::no(e)),
            }
        }
        // to_char's text: numeric's is numformat's; the rest Postgres has no to_char of. Here,
        // before type coercion, where the casts still tell them apart.
        Expr::ScalarFunction(f)
            if f.name() == "to_char"
                && f.args.len() == 2
                && f.args[0].get_type(schema).is_ok_and(|t| {
                    matches!(
                        t,
                        DataType::Null | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                    )
                }) =>
        {
            if numeric(&f.args[0]) {
                yes(crate::numformat::numeric_to_char_call(f.args.clone()))
            } else {
                Err(crate::tochar::refusal(&f.args))
            }
        }
        // What the planner did not see as numeric: an aggregate's column exact_aggregates made
        // one, a comparison not written as an operator (IS DISTINCT FROM).
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if !(trimmed(left) && trimmed(right)) => {
            match numeric_binary(left, *op, right, schema) {
                Some(e) => yes(e),
                None => Ok(Transformed::no(e)),
            }
        }
        _ => Ok(Transformed::no(e)),
    }
}

/// Registers the functions and the aggregates, and the planner of the operators.
pub fn install(ctx: &SessionContext) -> DfResult<()> {
    for op in Op::ALL {
        ctx.register_udf(op.udf());
    }
    use datafusion::functions_aggregate::{average, min_max, sum};
    for inner in [
        sum::sum_udaf(),
        average::avg_udaf(),
        min_max::min_udaf(),
        min_max::max_udaf(),
    ] {
        ctx.register_udaf(AggregateUDF::new_from_impl(NumericAgg::new(inner)));
    }
    let array_agg = datafusion::functions_aggregate::array_agg::array_agg_udaf();
    ctx.register_udaf(AggregateUDF::clone(&NumericArrayAgg::wrap(
        AggregateUDF::clone(&array_agg),
        None,
    )));
    ctx.state_ref()
        .write()
        .register_expr_planner(Arc::new(Operators))?;
    Ok(())
}

/// The aggregator's analyzer rules: this module's, then DataFusion's.
pub fn analyzer_rules() -> Vec<Arc<dyn AnalyzerRule + Send + Sync>> {
    let mut rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>> =
        vec![Arc::new(Rule), Arc::new(crate::pgtypes::BooleanOutputs)];
    rules.extend(Analyzer::new().rules);
    rules
}

#[cfg(test)]
mod tests {
    use super::*;

    // The rule runs on the plan SQL gives and again in the analyzer: a second run that rewrote
    // anything would group by trim_scale of trim_scale, or sum avg's sum again.
    #[tokio::test]
    async fn the_rule_changes_nothing_twice() {
        use datafusion::arrow::datatypes::Schema;
        use datafusion::datasource::MemTable;
        let ctx = SessionContext::new_with_state(
            datafusion::execution::SessionStateBuilder::new()
                .with_default_features()
                .with_analyzer_rules(analyzer_rules())
                .with_type_planner(Arc::new(crate::types::PgTypePlanner))
                .build(),
        );
        install(&ctx).unwrap();
        let numeric = PgType::NumericText { typmod: None };
        let schema = Arc::new(Schema::new(vec![
            crate::pgtypes::mark(Field::new("n", DataType::Utf8, true), numeric),
            Field::new("d", DataType::Decimal128(10, 2), true),
            Field::new("i", DataType::Int32, true),
            Field::new("g", DataType::Int32, true),
        ]));
        let table = MemTable::try_new(schema, vec![vec![]]).unwrap();
        ctx.register_table("t", Arc::new(table)).unwrap();
        for sql in [
            "SELECT g, avg(i), sum(d), avg(d) FROM t GROUP BY g HAVING avg(i) > 1 ORDER BY avg(d)",
            "SELECT n, count(DISTINCT n), sum(n) FROM t GROUP BY n",
            "SELECT DISTINCT n FROM t",
            "SELECT d / 3, n + 1, -n FROM t WHERE n IN (1, 2) AND n BETWEEN 0 AND 5 ORDER BY n",
            "SELECT rank() OVER (ORDER BY n) FROM t",
            "SELECT sum(CAST(i AS bigint)) OVER (ORDER BY g) FROM t",
            "SELECT coalesce(n, 0), greatest(n, d), nullif(n, 1.5), coalesce(n, 0.5::float8) FROM t",
            "SELECT CASE WHEN g > 1 THEN n ELSE 0 END AS c, CASE n WHEN 1 THEN 2 END FROM t",
            "SELECT i FROM t WHERE n IN (SELECT n FROM t u WHERE u.g = t.g) AND i IN (SELECT n FROM t)",
            "SELECT a.i FROM t a JOIN t b USING (n)",
        ] {
            let plan = ctx.state().create_logical_plan(sql).await.unwrap();
            let once = Rule.analyze(plan, &ConfigOptions::default()).unwrap();
            let twice = Rule
                .analyze(once.clone(), &ConfigOptions::default())
                .unwrap();
            assert_eq!(
                once.display_indent_schema().to_string(),
                twice.display_indent_schema().to_string(),
                "{sql}"
            );
        }
        // DataFusion's own sum, as the workers write it, is theirs to compute.
        let builtin = datafusion::functions_aggregate::expr_fn::sum;
        let plan = ctx
            .table("t")
            .await
            .unwrap()
            .aggregate(vec![], vec![builtin(datafusion::prelude::col("d"))])
            .unwrap()
            .into_unoptimized_plan();
        assert_eq!(
            Rule.analyze(plan.clone(), &ConfigOptions::default())
                .unwrap()
                .display_indent_schema()
                .to_string(),
            plan.display_indent_schema().to_string()
        );
    }

    // A numeric(p,s) sum, difference or product that may need more than the 28 digits arrow-pg
    // sends a Decimal128 with is numeric's; one that cannot stays Arrow's, vectorized and pushed
    // down.
    #[test]
    fn decimals_past_28_digits_are_numerics() {
        use datafusion::common::Column;
        let schema = DFSchema::from_unqualified_fields(
            vec![
                Field::new("big", DataType::Decimal128(28, 0), true),
                Field::new("amt", DataType::Decimal128(12, 2), true),
                Field::new("k", DataType::Int64, true),
                Field::new("i", DataType::Int32, true),
            ]
            .into(),
            Default::default(),
        )
        .unwrap();
        let c = |name: &str| Expr::Column(Column::from_name(name));
        let exact =
            |l: &str, op, r: &str| numeric_binary(&c(l), op, &c(r), &schema).map(|e| e.to_string());
        assert!(exact("big", Operator::Multiply, "big").is_some_and(|e| e.contains("mul")));
        assert!(exact("amt", Operator::Multiply, "k").is_some_and(|e| e.contains("mul")));
        assert!(exact("big", Operator::Plus, "amt").is_some_and(|e| e.contains("add")));
        assert!(exact("big", Operator::Minus, "big").is_some_and(|e| e.contains("sub")));
        assert_eq!(exact("amt", Operator::Multiply, "amt"), None);
        assert_eq!(exact("amt", Operator::Multiply, "i"), None);
        assert_eq!(exact("amt", Operator::Plus, "amt"), None);
        assert_eq!(exact("k", Operator::Multiply, "k"), None);
        assert_eq!(exact("big", Operator::Modulo, "big"), None);
    }

    fn n(text: &str) -> Num {
        Num::parse(text).unwrap()
    }

    fn t(num: Num) -> String {
        num.to_text()
    }

    // Postgres 17's answers (target/p6e/pgnum.sh).
    #[test]
    fn reads_and_prints_as_postgres() {
        for (input, want) in [
            (" 1.50 ", "1.50"),
            ("-0.0", "0.0"),
            ("+.5", "0.5"),
            ("5.", "5"),
            ("1e3", "1000"),
            ("1.50e1", "15.0"),
            ("1.5e-3", "0.0015"),
            ("1_000.5", "1000.5"),
            ("nan", "NaN"),
            ("-inf", "-Infinity"),
            ("+infinity", "Infinity"),
            ("0x1F", "31"),
            ("-0b101", "-5"),
        ] {
            assert_eq!(t(n(input)), want, "{input}");
        }
        for bad in [
            "1e", ".", "", "-", "1..2", "1_", "_1", "1__0", "0x", "abc", "1e2.5", "- 1",
        ] {
            assert_eq!(Num::parse(bad).unwrap_err().code, "22P02", "{bad:?}");
        }
    }

    #[test]
    fn divides_at_postgres_scale() {
        for (a, b, want) in [
            ("1", "3", "0.33333333333333333333"),
            ("10", "4", "2.5000000000000000"),
            ("1.00", "3", "0.33333333333333333333"),
            ("12345678", "7", "1763668.285714285714"),
            ("0", "3", "0.00000000000000000000"),
            ("0.00", "3", "0.00000000000000000000"),
            ("1.0", "1000000", "0.000001000000000000000000"),
            ("100000000", "3", "33333333.333333333333"),
            ("0.0001", "3", "0.000033333333333333333333"),
            ("200001", "2", "100000.500000000000"),
            ("3", "2", "1.5000000000000000"),
            ("-2", "3", "-0.66666666666666666667"),
        ] {
            assert_eq!(t(n(a).div(&n(b)).unwrap()), want, "{a} / {b}");
        }
        assert_eq!(n("1").div(&n("0")).unwrap_err().code, "22012");
        assert_eq!(n("Infinity").div(&n("0")).unwrap_err().code, "22012");
        assert_eq!(t(n("NaN").div(&n("0")).unwrap()), "NaN");
        assert_eq!(t(n("1").div(&n("Infinity")).unwrap()), "0");
    }

    #[test]
    fn computes_as_postgres() {
        assert_eq!(t(n("1.50").add(&n("1"))), "2.50");
        assert_eq!(t(n("1.5").mul(&n("2.25"))), "3.375");
        assert_eq!(t(n("7.5").modulo(&n("2")).unwrap()), "1.5");
        assert_eq!(t(n("-7.5").modulo(&n("2")).unwrap()), "-1.5");
        assert_eq!(t(n("Infinity").modulo(&n("2")).unwrap()), "NaN");
        assert_eq!(t(n("5").modulo(&n("Infinity")).unwrap()), "5");
        assert_eq!(t(n("Infinity").mul(&n("0"))), "NaN");
        assert_eq!(t(n("Infinity").add(&n("-Infinity"))), "NaN");
        assert_eq!(t(n("1.5").round(3, true)), "1.500");
        assert_eq!(t(n("1234.5678").round(-2, true)), "1200");
        assert_eq!(t(n("-2.5").round(0, true)), "-3");
        assert_eq!(t(n("-2.57").round(1, false)), "-2.5");
        assert_eq!(t(n("-2.5").ceil(true)), "-2");
        assert_eq!(t(n("-2.5").ceil(false)), "-3");
        assert_eq!(t(n("2.000").ceil(true)), "2");
        assert_eq!(t(n("-2.5").signum()), "-1");
        assert_eq!(t(n("-2.50").abs()), "2.50");
        assert_eq!(t(n("1.500").trim_scale()), "1.5");
        assert_eq!(t(n("0.000").trim_scale()), "0");
        assert_eq!(n("1.50").compare(&n("1.5")), Ordering::Equal);
        assert_eq!(n("NaN").compare(&n("Infinity")), Ordering::Greater);
        assert_eq!(n("NaN").compare(&n("NaN")), Ordering::Equal);
    }

    #[test]
    fn converts_as_postgres() {
        assert_eq!(n("2.5").to_int(32, "integer").unwrap(), 3);
        assert_eq!(n("-2.5").to_int(32, "integer").unwrap(), -3);
        assert_eq!(n("NaN").to_int(32, "integer").unwrap_err().code, "0A000");
        assert_eq!(
            n("3000000000").to_int(32, "integer").unwrap_err().code,
            "22003"
        );
        assert_eq!(
            n("-9223372036854775808").to_int(64, "bigint").unwrap(),
            i64::MIN
        );
        assert_eq!(
            n("9223372036854775808")
                .to_int(64, "bigint")
                .unwrap_err()
                .code,
            "22003"
        );
        assert_eq!(n("Infinity").typmod(5, 2).unwrap_err().code, "22003");
        assert_eq!(n("1234.5").typmod(5, 2).unwrap_err().code, "22003");
        assert_eq!(n("999.995").typmod(5, 2).unwrap_err().code, "22003");
        assert_eq!(t(n("999.994").typmod(5, 2).unwrap()), "999.99");
        assert_eq!(t(n("NaN").typmod(5, 2).unwrap()), "NaN");
        for (v, want) in [
            (0.1, "0.1"),
            (2.5, "2.5"),
            (1e20, "100000000000000000000"),
            (1.5e-5, "0.000015"),
            (1.0 / 3.0, "0.333333333333333"),
            (123456789012345678.0, "123456789012346000"),
            (f64::NAN, "NaN"),
        ] {
            assert_eq!(t(Num::from_f64(v)), want, "{v}");
        }
        assert_eq!(t(Num::from_decimal(150, 2)), "1.50");
        assert_eq!(n("1.50").to_f64().unwrap(), 1.5);
        // Beyond a float's range, too large or too small to be other than zero, is refused; a
        // subnormal double is not, nor is zero itself.
        let refused = |r: Result<f64, Refusal>| r.unwrap_err().to_string();
        assert_eq!(
            refused(n("1e400").to_f64()),
            format!(
                "\"1{}\" is out of range for type double precision",
                "0".repeat(400)
            )
        );
        assert!(refused(n("-1e-400").to_f64()).ends_with("out of range for type double precision"));
        assert!(n("1e-310").to_f64().unwrap() > 0.0);
        assert_eq!(n("0.000").to_f64().unwrap(), 0.0);
        assert_eq!(
            n("1e40").to_f32().unwrap_err().to_string(),
            "\"10000000000000000000000000000000000000000\" is out of range for type real"
        );
        assert_eq!(n("1e-50").to_f32().unwrap_err().code, "22003");
    }

    #[test]
    fn square_roots_as_postgres() {
        for (x, want) in [
            ("2", "1.414213562373095"),
            ("0.0002", "0.01414213562373095"),
            ("100", "10.000000000000000"),
            ("1.21", "1.100000000000000"),
            ("12345678901234567890", "3513641828.8201443"),
        ] {
            assert_eq!(t(n(x).sqrt().unwrap()), want, "{x}");
        }
        assert_eq!(n("-1").sqrt().unwrap_err().code, "2201F");
    }

    // A NULL in one argument leaves the row NULL and the next rows paired as they were.
    #[test]
    fn nulls_keep_rows_paired() {
        let a: ArrayRef = Arc::new(StringArray::from(vec![None, Some("1"), Some("2")]));
        let b: ArrayRef = Arc::new(StringArray::from(vec!["10", "20", "30"]));
        let args = [ColumnarValue::Array(a), ColumnarValue::Array(b)];
        let sums = each(&args, |n| Ok(n[0].add(&n[1]))).unwrap();
        let sums: Vec<Option<String>> = sums.into_iter().map(|v| v.map(t)).collect();
        assert_eq!(sums, [None, Some("21".into()), Some("32".into())]);
    }

    // The keys sort as the values; equal values have equal keys.
    #[test]
    fn keys_sort_as_values() {
        let values = [
            "-Infinity",
            "-1000",
            "-2.5",
            "-0.123",
            "-0.12",
            "-0.001",
            "0",
            "0.001",
            "0.12",
            "0.123",
            "2.5",
            "1000",
            "1e40",
            "Infinity",
            "NaN",
        ];
        let keys: Vec<Vec<u8>> = values.iter().map(|v| n(v).key()).collect();
        for pair in keys.windows(2) {
            assert!(pair[0] < pair[1], "{pair:?}");
        }
        assert_eq!(n("1.50").key(), n("1.5").key());
        assert_eq!(n("0.00").key(), n("0").key());
    }

    // Postgres's binary form both ways, the display scale kept.
    #[test]
    fn binary_form_round_trips() {
        for text in [
            "0",
            "0.00",
            "1.50",
            "-1.50",
            "12345.6789",
            "10000",
            "0.0001",
            "-0.00012",
            "123456789012345678901234567890.123456789",
            "NaN",
            "Infinity",
            "-Infinity",
            "1e40",
        ] {
            let num = n(text);
            assert_eq!(Num::from_binary(&num.to_binary()).unwrap(), num, "{text}");
        }
        // 1.50: one digit group, weight 0, dscale 2; 0.5 is digit 5000 at weight -1.
        assert_eq!(
            n("1.50").to_binary(),
            [0, 2, 0, 0, 0, 0, 0, 2, 0, 1, 19, 136]
        );
        // As Postgres 17's numeric_send.
        assert_eq!(n("-Infinity").to_binary(), [0, 0, 0, 0, 240, 0, 0, 32]);
    }
}
