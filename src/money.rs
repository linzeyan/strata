//! money, as Postgres's cash.c reads and writes it in the en_US locale its leaves run with
//! (lc_monetary): an int8 of cents, marked as money (pgtypes::mark), so that it orders, compares
//! and hashes as its integer does; and cash.c's operators, functions and aggregates of it.

use std::collections::BTreeSet;
use std::sync::Arc;

use bytes::BytesMut;
use datafusion::arrow::array::{ArrayRef, AsArray, Float64Array, Int64Array, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type, Int64Type};
use datafusion::common::internal_err;
use datafusion::common::{DFSchema, DataFusionError, Result as DfResult, ScalarValue};
use datafusion::logical_expr::expr::{Cast, ScalarFunction};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::utils::{AggregateOrderSensitivity, format_state_name};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, Expr, ExprSchemable,
    GroupsAccumulator, Operator, ReturnFieldArgs, ReversedUDAF, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::BinaryOperator;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type, to_sql_checked};

use crate::numeric::Num;
use crate::server::Refusal;
use crate::types::PgType;

type BoxError = Box<dyn std::error::Error + Sync + Send>;

/// money's cents as the leaves send and receive them (cash_send, cash_recv: an int8's eight
/// bytes), where i64's FromSql and ToSql accept int8 only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cents(pub i64);

impl<'a> FromSql<'a> for Cents {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
        Ok(Self(i64::from_be_bytes(raw.try_into()?)))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::MONEY
    }
}

impl ToSql for Cents {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        out.extend_from_slice(&self.0.to_be_bytes());
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::MONEY
    }

    to_sql_checked!();
}

/// cash_in's reading of `text`: leading spaces, `$` and a sign (`-`, `+` or `(`); digits, with `,`
/// anywhere among them ignored and one `.`; a third decimal of 5 or more rounds the cents away
/// from zero and later digits are dropped; then only spaces, `)`, `-`, `+` and `$`. Built in the
/// negative, as cash_in does, so that the most negative value is read.
pub fn parse(text: &str) -> Result<i64, Refusal> {
    let invalid = || {
        Refusal::new(
            "22P02",
            format!("invalid input syntax for type money: \"{text}\""),
        )
        .literal(text)
    };
    let range = || {
        Refusal::new(
            "22003",
            format!("value \"{text}\" is out of range for type money"),
        )
        .literal(text)
    };
    let s = text.as_bytes();
    let mut i = 0;
    let skip = |i: &mut usize| {
        while s.get(*i).is_some_and(|&c| is_space(c)) {
            *i += 1;
        }
    };
    let symbol = |i: &mut usize| {
        if s.get(*i) == Some(&b'$') {
            *i += 1;
        }
    };
    skip(&mut i);
    symbol(&mut i);
    skip(&mut i);
    let mut negative = false;
    match s.get(i) {
        Some(b'-' | b'(') => {
            negative = true;
            i += 1;
        }
        Some(b'+') => i += 1,
        _ => {}
    }
    skip(&mut i);
    symbol(&mut i);
    skip(&mut i);
    let (mut value, mut decimals, mut dot) = (0i64, 0, false);
    while let Some(&c) = s.get(i) {
        match c {
            b'0'..=b'9' if !dot || decimals < 2 => {
                value = (value.checked_mul(10))
                    .and_then(|v| v.checked_sub(i64::from(c - b'0')))
                    .ok_or_else(range)?;
                decimals += usize::from(dot);
            }
            b'.' if !dot => dot = true,
            b',' => {}
            _ => break,
        }
        i += 1;
    }
    if s.get(i).is_some_and(|&c| (b'5'..=b'9').contains(&c)) {
        value = value.checked_sub(1).ok_or_else(range)?;
    }
    for _ in decimals..2 {
        value = value.checked_mul(10).ok_or_else(range)?;
    }
    while s.get(i).is_some_and(u8::is_ascii_digit) {
        i += 1;
    }
    while let Some(&c) = s.get(i) {
        match c {
            b'-' => negative = true,
            b')' | b'+' | b'$' => {}
            c if is_space(c) => {}
            _ => return Err(invalid()),
        }
        i += 1;
    }
    match negative {
        true => Ok(value),
        false => value.checked_neg().ok_or_else(range),
    }
}

/// int8_cash's cents of `dollars` (int4_cash's too, which cannot overflow): `bigint out of range`
/// past an int8's, as its multiplication refuses.
pub fn from_int(dollars: i64) -> Result<i64, Refusal> {
    dollars
        .checked_mul(100)
        .ok_or_else(|| Refusal::new("22003", "bigint out of range"))
}

/// numeric_cash's cents: the amount times 100 as numeric_int8 rounds it, half away from zero, its
/// refusals of NaN, infinity and a bigint's range included.
pub fn from_numeric(amount: &Num) -> Result<i64, Refusal> {
    let cents = match amount {
        Num::Fin(..) => Num::parse(&format!("{}e2", amount.to_text()))?,
        other => other.clone(),
    };
    cents.to_int(64, "bigint")
}

/// cash_numeric's value: the cents at a scale of 2.
pub fn to_numeric(cents: i64) -> Num {
    Num::from_decimal(i128::from(cents), 2)
}

/// C's isspace, which counts a vertical tab too.
fn is_space(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
}

/// cash_out's text: `$`, the dollars grouped by threes with `,`, and two decimals; a negative
/// amount's `-` before the `$`.
pub fn format(cents: i64) -> String {
    let amount = cents.unsigned_abs();
    let dollars = (amount / 100).to_string();
    let mut grouped = String::with_capacity(dollars.len() + dollars.len() / 3);
    for (i, c) in dollars.chars().enumerate() {
        if i > 0 && (dollars.len() - i).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(c);
    }
    let sign = if cents < 0 { "-" } else { "" };
    format!("{sign}${grouped}.{:02}", amount % 100)
}

// ---------------------------------------------------------------------------------------------
// Operators, functions and aggregates

fn out_of_range() -> Refusal {
    Refusal::new("22003", "money out of range")
}

fn division_by_zero() -> Refusal {
    Refusal::new("22012", "division by zero")
}

/// cash_pl's sum: `money out of range` past an int8's.
pub fn add(a: i64, b: i64) -> Result<i64, Refusal> {
    a.checked_add(b).ok_or_else(out_of_range)
}

/// cash_mi's difference.
pub fn sub(a: i64, b: i64) -> Result<i64, Refusal> {
    a.checked_sub(b).ok_or_else(out_of_range)
}

/// cash_mul_int8's product, the int2's and int4's too.
pub fn mul_int(cents: i64, n: i64) -> Result<i64, Refusal> {
    cents.checked_mul(n).ok_or_else(out_of_range)
}

/// cash_div_int8's quotient, truncated toward zero. The most negative amount divided by -1 is
/// itself: C's division on the arm64 Postgres runs on here does not trap, and cash.c checks only
/// for zero.
pub fn div_int(cents: i64, n: i64) -> Result<i64, Refusal> {
    match n {
        0 => Err(division_by_zero()),
        n => Ok(cents.wrapping_div(n)),
    }
}

/// cash_mul_flt8's product: float8_mul's (`value out of range: overflow`), rounded half to even
/// as rint rounds, `money out of range` where it is NaN or past an int8's. An integer's product
/// of a finite float is never 0 where neither is, so float8_mul's underflow cannot happen.
pub fn mul_float(cents: i64, f: f64) -> Result<i64, Refusal> {
    let product = cents as f64 * f;
    if product.is_infinite() && f.is_finite() {
        return Err(float_overflow());
    }
    rounded(product)
}

/// cash_div_flt8's quotient: float8_div's (`division by zero` of 0, its overflow), rounded as
/// mul_float's.
pub fn div_float(cents: i64, f: f64) -> Result<i64, Refusal> {
    if f == 0.0 {
        return Err(division_by_zero());
    }
    let quotient = cents as f64 / f;
    if quotient.is_infinite() {
        return Err(float_overflow());
    }
    rounded(quotient)
}

/// cash_div_cash's ratio, a float8.
pub fn div_money(a: i64, b: i64) -> Result<f64, Refusal> {
    match b {
        0 => Err(division_by_zero()),
        b => Ok(a as f64 / b as f64),
    }
}

fn float_overflow() -> Refusal {
    Refusal::new("22003", "value out of range: overflow")
}

/// rint's, as cents: FLOAT8_FITS_IN_INT64's range, NaN outside it.
fn rounded(x: f64) -> Result<i64, Refusal> {
    let x = x.round_ties_even();
    // -2^63 is exact in a float; 2^63 is the first past an int8's.
    match x >= i64::MIN as f64 && x < -(i64::MIN as f64) {
        true => Ok(x as i64),
        false => Err(out_of_range()),
    }
}

/// cash_words's: the dollars in English words, three digits at a time, then the cents; `minus`
/// first for a negative amount, the first letter capitalized. A group of zeros leaves the
/// space before the next (`One million  dollars`), as cash.c writes it.
pub fn words(cents: i64) -> String {
    let mut out = String::new();
    if cents < 0 {
        out.push_str("minus ");
    }
    // The most negative amount's magnitude too.
    let value = cents.unsigned_abs();
    let dollars = value / 100;
    for (scale, word) in [
        (100_000_000_000_000_000, " quadrillion "),
        (100_000_000_000_000, " trillion "),
        (100_000_000_000, " billion "),
        (100_000_000, " million "),
        (100_000, " thousand "),
    ] {
        let group = value / scale % 1000;
        if group != 0 {
            num_word(&mut out, group);
            out.push_str(word);
        }
    }
    if !dollars.is_multiple_of(1000) {
        num_word(&mut out, dollars % 1000);
    }
    if dollars == 0 {
        out.push_str("zero");
    }
    out.push_str(if dollars == 1 {
        " dollar and "
    } else {
        " dollars and "
    });
    num_word(&mut out, value % 100);
    out.push_str(if value % 100 == 1 { " cent" } else { " cents" });
    let mut chars = out.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => out,
    }
}

/// cash.c's num_word of 0 to 999: `and` after `hundred` where the rest is below 20.
fn num_word(out: &mut String, value: u64) {
    const SMALL: [&str; 28] = [
        "zero",
        "one",
        "two",
        "three",
        "four",
        "five",
        "six",
        "seven",
        "eight",
        "nine",
        "ten",
        "eleven",
        "twelve",
        "thirteen",
        "fourteen",
        "fifteen",
        "sixteen",
        "seventeen",
        "eighteen",
        "nineteen",
        "twenty",
        "thirty",
        "forty",
        "fifty",
        "sixty",
        "seventy",
        "eighty",
        "ninety",
    ];
    let small = |n: u64| SMALL[n as usize];
    // big[k] is the word of k tens.
    let big = |k: u64| SMALL[18 + k as usize];
    let tu = value % 100;
    let words = if value <= 20 {
        small(value).to_owned()
    } else if tu == 0 {
        format!("{} hundred", small(value / 100))
    } else if value > 99 {
        if value.is_multiple_of(10) && tu > 10 {
            format!("{} hundred {}", small(value / 100), big(tu / 10))
        } else if tu < 20 {
            format!("{} hundred and {}", small(value / 100), small(tu))
        } else {
            format!(
                "{} hundred {} {}",
                small(value / 100),
                big(tu / 10),
                small(tu % 10)
            )
        }
    } else if value.is_multiple_of(10) && tu > 10 {
        big(tu / 10).to_owned()
    } else if tu < 20 {
        small(tu).to_owned()
    } else {
        format!("{} {}", big(tu / 10), small(tu % 10))
    };
    out.push_str(&words);
}

/// cash.c's functions of money, under Postgres's names, which the leaves call too: `+`, `-`, `*`
/// and `/` of a money are these (Operators). Postgres's variants of the other integer and float
/// widths (cash_mul_int4, flt4_mul_cash …) are not registered: the operators reach these with the
/// operand cast, as Postgres's implicit casts would.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Op {
    Pl,
    Mi,
    MulInt,
    MulFlt,
    DivInt,
    DivFlt,
    DivCash,
    Larger,
    Smaller,
    Words,
}

impl Op {
    const ALL: [Op; 10] = [
        Op::Pl,
        Op::Mi,
        Op::MulInt,
        Op::MulFlt,
        Op::DivInt,
        Op::DivFlt,
        Op::DivCash,
        Op::Larger,
        Op::Smaller,
        Op::Words,
    ];

    fn name(self) -> &'static str {
        match self {
            Op::Pl => "cash_pl",
            Op::Mi => "cash_mi",
            Op::MulInt => "cash_mul_int8",
            Op::MulFlt => "cash_mul_flt8",
            Op::DivInt => "cash_div_int8",
            Op::DivFlt => "cash_div_flt8",
            Op::DivCash => "cash_div_cash",
            Op::Larger => "cashlarger",
            Op::Smaller => "cashsmaller",
            Op::Words => "cash_words",
        }
    }

    fn udf(self) -> ScalarUDF {
        ScalarUDF::new_from_impl(CashFn {
            op: self,
            signature: Signature::user_defined(Volatility::Immutable),
        })
    }

    fn call(self, args: Vec<Expr>) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(self.udf()), args))
    }
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// Registers the operators' planner: before numeric.rs's, which would take `m / 1.5` and
/// `m * 1.5::numeric` for a numeric's.
pub fn install_operators(ctx: &SessionContext) -> DfResult<()> {
    use datafusion::execution::FunctionRegistry;
    ctx.state_ref()
        .write()
        .register_expr_planner(Arc::new(Operators))
}

/// Registers the functions, and sum, min and max over those registered (numeric.rs's).
pub fn install(ctx: &SessionContext) -> DfResult<()> {
    use datafusion::execution::FunctionRegistry;
    for op in Op::ALL {
        ctx.register_udf(op.udf());
    }
    for name in ["sum", "min", "max"] {
        let inner = FunctionRegistry::udaf(ctx, name)?;
        ctx.register_udaf(AggregateUDF::new_from_impl(MoneyAgg {
            inner,
            signature: Signature::user_defined(Volatility::Immutable),
        }));
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct CashFn {
    op: Op,
    signature: Signature,
}

impl ScalarUDFImpl for CashFn {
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
            Op::DivCash => Field::new(self.name(), DataType::Float64, true),
            Op::Words => Field::new(self.name(), DataType::Utf8, true),
            _ => PgType::Money.field(self.name(), true),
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

/// `op` of each row of `arrays`, NULL where an argument is (cash.c's functions are strict).
fn compute(op: Op, arrays: &[ArrayRef]) -> DfResult<ArrayRef> {
    let cents = cast(&arrays[0], &DataType::Int64)?;
    let cents = cents.as_primitive::<Int64Type>();
    if op == Op::Words {
        return Ok(Arc::new(
            cents.iter().map(|c| c.map(words)).collect::<StringArray>(),
        ));
    }
    let second = |ty: &DataType| cast(&arrays[1], ty);
    Ok(match op {
        Op::MulFlt | Op::DivFlt => {
            let floats = second(&DataType::Float64)?;
            let f = |c: i64, x: f64| match op {
                Op::MulFlt => mul_float(c, x),
                _ => div_float(c, x),
            };
            let out = (cents
                .iter()
                .zip(floats.as_primitive::<Float64Type>().iter()))
            .map(|pair| match pair {
                (Some(c), Some(x)) => f(c, x).map(Some),
                _ => Ok(None),
            })
            .collect::<Result<Int64Array, _>>();
            Arc::new(out.map_err(refusal)?)
        }
        Op::DivCash => {
            let divisors = second(&DataType::Int64)?;
            let out = (cents
                .iter()
                .zip(divisors.as_primitive::<Int64Type>().iter()))
            .map(|pair| match pair {
                (Some(a), Some(b)) => div_money(a, b).map(Some),
                _ => Ok(None),
            })
            .collect::<Result<Float64Array, _>>();
            Arc::new(out.map_err(refusal)?)
        }
        op => {
            let ints = second(&DataType::Int64)?;
            let f = |a: i64, b: i64| match op {
                Op::Pl => add(a, b),
                Op::Mi => sub(a, b),
                Op::MulInt => mul_int(a, b),
                Op::DivInt => div_int(a, b),
                Op::Larger => Ok(a.max(b)),
                _ => Ok(a.min(b)),
            };
            let out = (cents.iter().zip(ints.as_primitive::<Int64Type>().iter()))
                .map(|pair| match pair {
                    (Some(a), Some(b)) => f(a, b).map(Some),
                    _ => Ok(None),
                })
                .collect::<Result<Int64Array, _>>();
            Arc::new(out.map_err(refusal)?)
        }
    })
}

/// What an operand of an operator of money is, as Postgres resolves the operator.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Operand {
    Money,
    /// int2, int4, int8: cash_mul_int8's and cash_div_int8's, the others cast to int8.
    Int,
    /// float4, float8, and numeric, which Postgres casts to float8 implicitly.
    Float,
    /// A literal of no type, NULL, or a parameter no context typed: the operator's operand type.
    Unknown,
    Other,
}

impl Operand {
    fn of(e: &Expr, schema: &DFSchema) -> Self {
        use crate::resolution::Arg;
        match crate::resolution::declared_arg(e, schema) {
            Arg::Typed(ty) if ty == Type::MONEY => Operand::Money,
            Arg::Typed(ty) if [Type::INT2, Type::INT4, Type::INT8].contains(&ty) => Operand::Int,
            Arg::Typed(ty) if [Type::FLOAT4, Type::FLOAT8, Type::NUMERIC].contains(&ty) => {
                Operand::Float
            }
            Arg::Unknown => Operand::Unknown,
            Arg::Untyped if matches!(e, Expr::Literal(v, _) if v.is_null()) => Operand::Unknown,
            Arg::Untyped if matches!(e, Expr::Placeholder(_)) => Operand::Unknown,
            _ => Operand::Other,
        }
    }
}

/// Whether `e` is a money. A cast's field is its type's, which `to_field` drops the mark of.
fn is_money(e: &Expr, schema: &DFSchema) -> bool {
    match e {
        Expr::Cast(Cast { field, .. }) => crate::pgtypes::is_money(field),
        e => (e.unnamed_field(schema)).is_ok_and(|f| crate::pgtypes::is_money(&f)),
    }
}

/// `+` and `-` of two moneys, `*` of a money and an integer or a float on either side, `/` of a
/// money by a money (a float8), an integer or a float: cash.c's functions. An unknown operand is
/// the money of `+`, `-` and `/`, and the float8 `*` prefers (`m * '2.5'`). Every other operator
/// or operand of a money has none (42883).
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
            BinaryOperator::Multiply => Operator::Multiply,
            BinaryOperator::Divide => Operator::Divide,
            BinaryOperator::Modulo => Operator::Modulo,
            _ => return Ok(PlannerResult::Original(expr)),
        };
        if !is_money(&expr.left, schema) && !is_money(&expr.right, schema) {
            return Ok(PlannerResult::Original(expr));
        }
        let (l, r) = (
            Operand::of(&expr.left, schema),
            Operand::of(&expr.right, schema),
        );
        let money = |e: &Expr, o: Operand| match o {
            Operand::Money => e.clone(),
            _ => Expr::Cast(Cast::new_from_field(
                Box::new(e.clone()),
                Arc::new(PgType::Money.field("", true)),
            )),
        };
        let float = |e: &Expr| Expr::Cast(Cast::new(Box::new(e.clone()), DataType::Float64));
        let int = |e: &Expr| Expr::Cast(Cast::new(Box::new(e.clone()), DataType::Int64));
        let (left, right) = (&expr.left, &expr.right);
        use Operand::*;
        let planned = match (operator, l, r) {
            (Operator::Plus, Money | Unknown, Money | Unknown) => {
                Op::Pl.call(vec![money(left, l), money(right, r)])
            }
            (Operator::Minus, Money | Unknown, Money | Unknown) => {
                Op::Mi.call(vec![money(left, l), money(right, r)])
            }
            // int8_mul_cash and flt8_mul_cash are the same products.
            (Operator::Multiply, Money, Int) => Op::MulInt.call(vec![left.clone(), int(right)]),
            (Operator::Multiply, Int, Money) => Op::MulInt.call(vec![right.clone(), int(left)]),
            (Operator::Multiply, Money, Float | Unknown) => {
                Op::MulFlt.call(vec![left.clone(), float(right)])
            }
            (Operator::Multiply, Float | Unknown, Money) => {
                Op::MulFlt.call(vec![right.clone(), float(left)])
            }
            (Operator::Divide, Money, Money | Unknown) => {
                Op::DivCash.call(vec![left.clone(), money(right, r)])
            }
            (Operator::Divide, Money, Int) => Op::DivInt.call(vec![left.clone(), int(right)]),
            (Operator::Divide, Money, Float) => Op::DivFlt.call(vec![left.clone(), float(right)]),
            _ => {
                return Err(crate::resolution::no_such_operator(
                    left, operator, right, schema,
                ));
            }
        };
        Ok(PlannerResult::Planned(planned))
    }
}

/// sum, min and max: of a money a money, sum's cash_pl's (`money out of range`); min and max of a
/// timetz a timetz; of anything else the aggregate registered before (numeric.rs's, DataFusion's).
#[derive(Debug, PartialEq, Eq, Hash)]
struct MoneyAgg {
    inner: Arc<AggregateUDF>,
    signature: Signature,
}

impl MoneyAgg {
    fn money(fields: &[FieldRef]) -> bool {
        fields.first().is_some_and(|f| crate::pgtypes::is_money(f))
    }

    /// Whether this is sum of a money, which DataFusion's would wrap past an int8's.
    fn sum(&self, fields: &[FieldRef]) -> bool {
        self.inner.name() == "sum" && Self::money(fields)
    }
}

impl AggregateUDFImpl for MoneyAgg {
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
        self.inner.coerce_types(types)
    }

    fn return_type(&self, types: &[DataType]) -> DfResult<DataType> {
        self.inner.return_type(types)
    }

    fn return_field(&self, fields: &[FieldRef]) -> DfResult<FieldRef> {
        match Self::money(fields) {
            true => Ok(Arc::new(PgType::Money.field(self.name(), true))),
            // min and max of a timetz, the Int64's (its order is timetz_cmp's): of no sum or other
            // aggregate, which function resolution refuses.
            false if fields.first().is_some_and(|f| crate::pgtypes::is_timetz(f)) => {
                Ok(Arc::new(PgType::Timetz.field(self.name(), true)))
            }
            // min and max of an inet or cidr, the keys' (network_cmp's order): network_smaller's
            // and network_larger's inet, of a cidr too.
            false
                if fields
                    .first()
                    .is_some_and(|f| crate::pgtypes::is_network(f)) =>
            {
                Ok(Arc::new(PgType::Inet.field(self.name(), true)))
            }
            // min and max of an enum, the values' (their keys' order is enumsortorder's,
            // enums.rs): of no sum, which function resolution refuses.
            false if let Some(oid) = fields.first().and_then(|f| crate::enums::of_field(f)) => {
                Ok(Arc::new(PgType::Enum { oid }.field(self.name(), true)))
            }
            // An enum[]'s, array_larger's and array_smaller's of its elements' order.
            false
                if let Some(f) = fields.first()
                    && matches!(
                        crate::pgtypes::typed_list(f),
                        Some(crate::types::Element::Enum { .. })
                    ) =>
            {
                Ok(Arc::new(f.as_ref().clone().with_name(self.name())))
            }
            false => self.inner.return_field(fields),
        }
    }

    fn is_nullable(&self) -> bool {
        self.inner.is_nullable()
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DfResult<Vec<FieldRef>> {
        if !self.sum(args.input_fields) {
            return self.inner.state_fields(args);
        }
        let name = format_state_name(args.name, "sum");
        Ok(vec![Arc::new(match args.is_distinct {
            true => Field::new_list(name, Field::new_list_field(DataType::Int64, true), true),
            false => Field::new(name, DataType::Int64, true),
        })])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> DfResult<Box<dyn Accumulator>> {
        match self.sum(args.expr_fields) {
            true => Ok(Box::new(MoneySum {
                sum: None,
                rows: 0,
                distinct: args.is_distinct.then(BTreeSet::new),
            })),
            false => self.inner.accumulator(args),
        }
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !self.sum(args.expr_fields) && self.inner.groups_accumulator_supported(args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> DfResult<Box<dyn GroupsAccumulator>> {
        self.inner.create_groups_accumulator(args)
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> DfResult<Box<dyn Accumulator>> {
        match self.sum(args.expr_fields) {
            true => self.accumulator(args),
            false => self.inner.create_sliding_accumulator(args),
        }
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.inner.order_sensitivity()
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::Identical
    }
}

/// sum of moneys, cash_pl after cash_pl, and cash_mi of the rows a window's frame leaves.
#[derive(Debug)]
struct MoneySum {
    sum: Option<i64>,
    /// The rows summed, for a window's frame that leaves them all: its sum is NULL again.
    rows: usize,
    distinct: Option<BTreeSet<i64>>,
}

impl MoneySum {
    fn take(&mut self, cents: i64) -> Result<(), Refusal> {
        match &mut self.distinct {
            Some(seen) => {
                seen.insert(cents);
            }
            None => {
                self.sum = Some(add(self.sum.unwrap_or(0), cents)?);
                self.rows += 1;
            }
        }
        Ok(())
    }
}

impl Accumulator for MoneySum {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        for cents in values[0].as_primitive::<Int64Type>().iter().flatten() {
            self.take(cents).map_err(refusal)?;
        }
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        for cents in values[0].as_primitive::<Int64Type>().iter().flatten() {
            self.sum = Some(sub(self.sum.unwrap_or(0), cents).map_err(refusal)?);
            self.rows -= 1;
        }
        if self.rows == 0 {
            self.sum = None;
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        self.distinct.is_none()
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        match self.distinct.is_some() {
            true => {
                for list in states[0].as_list::<i32>().iter().flatten() {
                    for cents in list.as_primitive::<Int64Type>().iter().flatten() {
                        self.take(cents).map_err(refusal)?;
                    }
                }
            }
            false => {
                for cents in states[0].as_primitive::<Int64Type>().iter().flatten() {
                    self.take(cents).map_err(refusal)?;
                }
            }
        }
        Ok(())
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        Ok(vec![match &self.distinct {
            Some(seen) => {
                let values: Vec<ScalarValue> =
                    seen.iter().map(|&c| ScalarValue::Int64(Some(c))).collect();
                ScalarValue::List(ScalarValue::new_list_nullable(&values, &DataType::Int64))
            }
            None => ScalarValue::Int64(self.sum),
        }])
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        let Some(seen) = &self.distinct else {
            return Ok(ScalarValue::Int64(self.sum));
        };
        let mut sum: Option<i64> = None;
        for &cents in seen {
            sum = Some(add(sum.unwrap_or(0), cents).map_err(refusal)?);
        }
        Ok(ScalarValue::Int64(sum))
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + self
                .distinct
                .as_ref()
                .map_or(0, |s| s.len() * size_of::<i64>())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The answers Postgres 17 gives in en_US (target/p6h6/p81, p82, p83).
    #[test]
    fn reads_money_as_cash_in_does() {
        for (text, cents) in [
            ("12.345", 1235),
            ("$1,234.5", 123450),
            ("-1234", -123400),
            ("(5)", -500),
            (" 12 ", 1200),
            ("-$3.10", -310),
            ("$-3.10", -310),
            ("12.355", 1236),
            ("0.005", 1),
            ("-0.005", -1),
            ("1,2,3", 12300),
            ("$ 5", 500),
            ("5$", 500),
            ("5-", -500),
            ("5 -", -500),
            ("5+", 500),
            ("+5", 500),
            ("(5", -500),
            ("5)", 500),
            ("- $5", -500),
            ("$ -5", -500),
            ("5$-", -500),
            ("$5 )", 500),
            ("5 $ - ", -500),
            ("$", 0),
            ("", 0),
            (".", 0),
            (",5", 500),
            ("5.", 500),
            (".5", 50),
            ("5.,1", 510),
            ("12.3456789", 1235),
            ("12.344999", 1234),
            ("9.995", 1000),
            ("0.0049", 0),
            ("-0", 0),
            ("92233720368547758.07", i64::MAX),
            ("-92233720368547758.08", i64::MIN),
        ] {
            assert_eq!(
                parse(text).map_err(|e| e.to_string()),
                Ok(cents),
                "{text:?}"
            );
        }
        for text in ["1e3", "abc", "1.2.3", "--5", "5 x", "5 5", "x5"] {
            let e = parse(text).unwrap_err();
            assert_eq!(
                (e.code, e.to_string()),
                (
                    "22P02",
                    format!("invalid input syntax for type money: \"{text}\"")
                )
            );
        }
        for text in [
            "92233720368547758.08",
            "92233720368547758.075",
            "-92233720368547758.085",
        ] {
            let e = parse(text).unwrap_err();
            assert_eq!(
                (e.code, e.to_string()),
                (
                    "22003",
                    format!("value \"{text}\" is out of range for type money")
                )
            );
        }
    }

    #[test]
    fn writes_money_as_cash_out_does() {
        for (cents, text) in [
            (0, "$0.00"),
            (1, "$0.01"),
            (-1, "-$0.01"),
            (123450, "$1,234.50"),
            (-123456789, "-$1,234,567.89"),
            (100000, "$1,000.00"),
            (10000, "$100.00"),
            (i64::MAX, "$92,233,720,368,547,758.07"),
            (i64::MIN, "-$92,233,720,368,547,758.08"),
        ] {
            assert_eq!(format(cents), text);
        }
    }

    // The answers are Postgres 17's (target/p6h6/p110, p111, p112).
    #[test]
    fn computes_as_cash_c_does() {
        let refused = |r: Result<i64, Refusal>| r.map_err(|e| (e.code, e.to_string()));
        let range = Err(("22003", "money out of range".to_owned()));
        let zero = Err(("22012", "division by zero".to_owned()));
        let overflow = Err(("22003", "value out of range: overflow".to_owned()));
        assert_eq!(refused(add(150, 225)), Ok(375));
        assert_eq!(refused(sub(150, 225)), Ok(-75));
        assert_eq!(refused(add(i64::MAX, 1)), range);
        assert_eq!(refused(sub(i64::MIN, 1)), range);
        assert_eq!(refused(mul_int(500, 3)), Ok(1500));
        assert_eq!(refused(mul_int(i64::MAX, 2)), range);
        assert_eq!(refused(mul_int(i64::MIN, -1)), range);
        // Truncated toward zero; the most negative by -1 is itself.
        assert_eq!(refused(div_int(500, 3)), Ok(166));
        assert_eq!(refused(div_int(-500, 3)), Ok(-166));
        assert_eq!(refused(div_int(i64::MIN, -1)), Ok(i64::MIN));
        assert_eq!(refused(div_int(500, 0)), zero);
        // Rounded half to even, as rint.
        assert_eq!(refused(mul_float(500, 1.5)), Ok(750));
        assert_eq!(refused(mul_float(500, 1.005)), Ok(502));
        assert_eq!(refused(mul_float(5, 0.5)), Ok(2));
        assert_eq!(refused(mul_float(15, 0.5)), Ok(8));
        assert_eq!(refused(mul_float(-15, 0.5)), Ok(-8));
        assert_eq!(refused(mul_float(100, -0.001)), Ok(0));
        assert_eq!(refused(mul_float(i64::MIN, 1.0)), Ok(i64::MIN));
        assert_eq!(refused(mul_float(i64::MAX, 1.0)), range);
        assert_eq!(refused(mul_float(100, f64::NAN)), range);
        assert_eq!(refused(mul_float(100, f64::NEG_INFINITY)), range);
        assert_eq!(refused(mul_float(500, 1e300)), range);
        assert_eq!(refused(mul_float(100, 1e307)), overflow);
        assert_eq!(refused(div_float(500, 3.0)), Ok(167));
        assert_eq!(refused(div_float(-500, 3.0)), Ok(-167));
        assert_eq!(refused(div_float(500, 1.5)), Ok(333));
        assert_eq!(refused(div_float(100, f64::INFINITY)), Ok(0));
        assert_eq!(refused(div_float(500, 0.0)), zero);
        assert_eq!(refused(div_float(100, f64::NAN)), range);
        assert_eq!(refused(div_float(500, 1e-300)), range);
        assert_eq!(refused(div_float(100, 1e-307)), overflow);
        assert_eq!(div_money(500, 300).ok(), Some(500.0 / 300.0));
        assert_eq!(div_money(i64::MIN, -1).ok(), Some(9.223372036854776e18));
        assert!(div_money(0, 0).is_err());
    }

    #[test]
    fn writes_words_as_cash_words_does() {
        for (cents, text) in [
            (
                123456,
                "One thousand two hundred thirty four dollars and fifty six cents",
            ),
            (-1, "Minus zero dollars and one cent"),
            (0, "Zero dollars and zero cents"),
            (101, "One dollar and one cent"),
            (100, "One dollar and zero cents"),
            (10000, "One hundred dollars and zero cents"),
            (100000000, "One million  dollars and zero cents"),
            (100110, "One thousand one dollars and ten cents"),
            (2111, "Twenty one dollars and eleven cents"),
            (10100, "One hundred and one dollars and zero cents"),
            (11000, "One hundred and ten dollars and zero cents"),
            (11515, "One hundred and fifteen dollars and fifteen cents"),
            (12000, "One hundred twenty dollars and zero cents"),
            (
                99999,
                "Nine hundred ninety nine dollars and ninety nine cents",
            ),
            (100000, "One thousand  dollars and zero cents"),
            (200000100, "Two million one dollars and zero cents"),
            (1000, "Ten dollars and zero cents"),
            (3040, "Thirty dollars and forty cents"),
            (
                10010000,
                "One hundred thousand one hundred dollars and zero cents",
            ),
            (
                100_000_000_000_000_000,
                "One quadrillion  dollars and zero cents",
            ),
            (
                i64::MAX,
                "Ninety two quadrillion two hundred thirty three trillion seven hundred twenty \
                 billion three hundred sixty eight million five hundred forty seven thousand seven \
                 hundred fifty eight dollars and seven cents",
            ),
            (
                i64::MIN,
                "Minus ninety two quadrillion two hundred thirty three trillion seven hundred \
                 twenty billion three hundred sixty eight million five hundred forty seven \
                 thousand seven hundred fifty eight dollars and eight cents",
            ),
        ] {
            assert_eq!(words(cents), text, "{cents}");
        }
    }
}
