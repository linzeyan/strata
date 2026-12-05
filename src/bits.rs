//! bit(n) and bit varying(n), as Postgres's varbit.c reads, writes and converts them. Each is its
//! text of `0`s and `1`s, bit_out's, marked as its type (pgtypes::mark). Text order is bitcmp's:
//! the bits compared in order, a string that runs out first the smaller, as bitcmp's memcmp of
//! zero-padded bytes and then lengths find.

use std::collections::BTreeSet;
use std::sync::Arc;

use bytes::{BufMut, BytesMut};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, Int32Builder, Int64Builder, StringBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type};
use datafusion::common::{DFSchema, DataFusionError, Result as DfResult, ScalarValue};
use datafusion::common::{internal_err, plan_err};
use datafusion::logical_expr::expr::{Cast, ScalarFunction, TryCast};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, Expr, ExprSchemable,
    GroupsAccumulator, Operator, ReturnFieldArgs, ReversedUDAF, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::BinaryOperator;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type};

use crate::server::Refusal;
use crate::types::PgType;

type BoxError = Box<dyn std::error::Error + Sync + Send>;

/// VARBITMAXLEN: the most bits a bit string holds.
const MAX_BITS: usize = 0x7ff_fff8;

/// bit_in's and varbit_in's reading of `text`, of no type modifier: `b` and binary digits, `x`
/// and hex digits (four bits each), or binary digits alone.
pub fn parse(text: &str) -> Result<String, Refusal> {
    let (hex, digits) = match text.as_bytes().first() {
        Some(b'b' | b'B') => (false, &text[1..]),
        Some(b'x' | b'X') => (true, &text[1..]),
        _ => (false, text),
    };
    if hex && digits.len() > MAX_BITS / 4 {
        return Err(Refusal::new(
            "54000",
            format!("bit string length exceeds the maximum allowed ({MAX_BITS})"),
        ));
    }
    let mut bits = String::with_capacity(digits.len() * if hex { 4 } else { 1 });
    for c in digits.chars() {
        match (hex, c) {
            (false, '0' | '1') => bits.push(c),
            (true, c) if c.is_ascii_hexdigit() => {
                let value = c.to_digit(16).expect("a hex digit");
                bits.push_str(&format!("{value:04b}"));
            }
            (false, c) => {
                return Err(
                    Refusal::new("22P02", format!("\"{c}\" is not a valid binary digit"))
                        .literal(text),
                );
            }
            (true, c) => {
                return Err(Refusal::new(
                    "22P02",
                    format!("\"{c}\" is not a valid hexadecimal digit"),
                )
                .literal(text));
            }
        }
    }
    Ok(bits)
}

/// An explicit cast's length coercion (bit(), varbit()) of `bits` to `len`, 0 for none: bit(n)
/// padded with zeros and either cut to n. An assignment's refusals (22026, 22001) are the leaves',
/// whose columns are of the length.
pub fn sized(bits: &str, len: usize, varying: bool) -> String {
    let kept = match len {
        0 => bits,
        _ => &bits[..bits.len().min(len)],
    };
    match varying || len == 0 {
        true => kept.to_owned(),
        false => format!("{kept:0<len$}"),
    }
}

/// bitfromint4's and bitfromint8's: the low `len` bits of `value` sign-extended past its width (a
/// bit without a length, of one).
pub fn from_int(value: i64, len: Option<usize>) -> String {
    let len = len.filter(|n| (1..=MAX_BITS).contains(n)).unwrap_or(1);
    (0..len)
        .rev()
        .map(|at| match (value >> at.min(63)) & 1 {
            1 => '1',
            _ => '0',
        })
        .collect()
}

/// bittoint4's (`width` 32) and bittoint8's (64): the bits as an unsigned number of that width,
/// read as a signed one; more bits than the width are out of range.
pub fn to_int(bits: &str, width: usize) -> Result<i64, Refusal> {
    if bits.len() > width {
        let name = match width {
            32 => "integer",
            _ => "bigint",
        };
        return Err(Refusal::new("22003", format!("{name} out of range")));
    }
    let value = bits
        .bytes()
        .fold(0u64, |n, b| n << 1 | u64::from(b == b'1'));
    Ok(match width {
        32 => i64::from(value as u32 as i32),
        _ => value as i64,
    })
}

/// bit_send's and varbit_send's: the length in bits, then the bits, zero-padded to whole bytes.
pub fn send(bits: &str, out: &mut BytesMut) -> Result<(), Refusal> {
    let len =
        i32::try_from(bits.len()).map_err(|_| Refusal::new("54000", "bit string too long"))?;
    out.put_i32(len);
    for chunk in bits.as_bytes().chunks(8) {
        let byte = (chunk.iter().enumerate())
            .fold(0u8, |byte, (i, &b)| byte | (u8::from(b == b'1') << (7 - i)));
        out.put_u8(byte);
    }
    Ok(())
}

/// bit_send's bytes of a bit string's text, for a client's binary row.
pub fn sent(bits: &str) -> Result<Vec<u8>, Refusal> {
    let mut out = BytesMut::new();
    send(bits, &mut out)?;
    Ok(out.to_vec())
}

/// bit_recv's and varbit_recv's reading, without a type modifier: an int32 length out of range is
/// 22P03, too few bytes pq_copymsgbytes's 08P01; bytes left over are the caller's to refuse (22P03,
/// as macaddr::recv's are). The pad bits of the last byte are ignored, as VARBIT_PAD zeroes them.
pub fn recv(raw: &[u8]) -> Result<String, Refusal> {
    let Some((len, data)) = raw.split_first_chunk::<4>() else {
        return Err(Refusal::new("08P01", "insufficient data left in message"));
    };
    let len = usize::try_from(i32::from_be_bytes(*len))
        .ok()
        .filter(|n| *n <= MAX_BITS)
        .ok_or_else(|| Refusal::new("22P03", "invalid length in external bit string"))?;
    let bytes = len.div_ceil(8);
    match data.len() {
        n if n < bytes => Err(Refusal::new("08P01", "insufficient data left in message")),
        n if n > bytes => Err(Refusal::new("22P03", "incorrect binary data format")),
        _ => Ok((0..len)
            .map(|i| match data[i / 8] >> (7 - i % 8) & 1 {
                1 => '1',
                _ => '0',
            })
            .collect()),
    }
}

/// A bit or bit varying as its text (recv), for the leaves' rows.
#[derive(Debug)]
pub struct BitText(pub String);

impl<'a> FromSql<'a> for BitText {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
        Ok(Self(recv(raw)?))
    }

    fn accepts(ty: &Type) -> bool {
        [Type::BIT, Type::VARBIT].contains(ty)
    }
}

/// A bit's or bit varying's text as bit_send writes it. Read as its input function reads it, as
/// MacCell is: COPY's array elements reach the leaves as written.
#[derive(Debug)]
pub struct BitCell<'a>(pub &'a str);

impl ToSql for BitCell<'_> {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        send(&parse(self.0)?, out)?;
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        [Type::BIT, Type::VARBIT].contains(ty)
    }

    tokio_postgres::types::to_sql_checked!();
}

// ---------------------------------------------------------------------------------------------
// Functions and operators

/// varbit.c's functions of bit strings, under Postgres's names, which the leaves call too: the
/// operators `&`, `|`, `#`, `<<`, `>>` and `||` of bit strings are these (Operators). get_bit,
/// set_bit and bit_count take a bytea too, as varlena.c's do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Op {
    And,
    Or,
    Xor,
    ShiftLeft,
    ShiftRight,
    Cat,
    Not,
    GetBit,
    SetBit,
    BitCount,
}

impl Op {
    const ALL: [Op; 10] = [
        Op::And,
        Op::Or,
        Op::Xor,
        Op::ShiftLeft,
        Op::ShiftRight,
        Op::Cat,
        Op::Not,
        Op::GetBit,
        Op::SetBit,
        Op::BitCount,
    ];

    fn name(self) -> &'static str {
        match self {
            Op::And => "bitand",
            Op::Or => "bitor",
            Op::Xor => "bitxor",
            Op::ShiftLeft => "bitshiftleft",
            Op::ShiftRight => "bitshiftright",
            Op::Cat => "bitcat",
            // `~` is macaddr.rs's strata_bitwise_not, the integers' too.
            Op::Not => "bitnot",
            Op::GetBit => "get_bit",
            Op::SetBit => "set_bit",
            Op::BitCount => "bit_count",
        }
    }

    fn udf(self) -> ScalarUDF {
        ScalarUDF::new_from_impl(BitFn {
            op: self,
            signature: Signature::user_defined(Volatility::Immutable),
        })
    }

    fn call(self, args: Vec<Expr>) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(self.udf()), args))
    }

    /// The bits of `a` and `b`, of one length, combined bit by bit (bitand, bitor, bitxor).
    fn combine(self, a: &str, b: &str) -> Result<String, Refusal> {
        let word = match self {
            Op::And => "AND",
            Op::Or => "OR",
            _ => "XOR",
        };
        if a.len() != b.len() {
            return Err(Refusal::new(
                "22026",
                format!("cannot {word} bit strings of different sizes"),
            ));
        }
        let bit = |a: u8, b: u8| {
            let (a, b) = (a == b'1', b == b'1');
            match self {
                Op::And => a & b,
                Op::Or => a | b,
                _ => a ^ b,
            }
        };
        Ok((a.bytes().zip(b.bytes()))
            .map(|(a, b)| if bit(a, b) { '1' } else { '0' })
            .collect())
    }
}

/// bitshiftleft's: the bits moved `n` left, zeros in from the right, as many as before; a
/// negative `n` is bitshiftright's.
pub fn shift_left(bits: &str, n: i64) -> String {
    if n < 0 {
        return shift_right(bits, n.saturating_neg());
    }
    let n = usize::try_from(n).unwrap_or(usize::MAX).min(bits.len());
    format!("{}{}", &bits[n..], "0".repeat(n))
}

/// bitshiftright's: the bits moved `n` right, zeros in from the left.
pub fn shift_right(bits: &str, n: i64) -> String {
    if n < 0 {
        return shift_left(bits, n.saturating_neg());
    }
    let n = usize::try_from(n).unwrap_or(usize::MAX).min(bits.len());
    format!("{}{}", "0".repeat(n), &bits[..bits.len() - n])
}

/// bit_catenate's.
pub fn cat(a: &str, b: &str) -> Result<String, Refusal> {
    if a.len() + b.len() > MAX_BITS {
        return Err(Refusal::new(
            "54000",
            format!("bit string length exceeds the maximum allowed ({MAX_BITS})"),
        ));
    }
    Ok(format!("{a}{b}"))
}

/// bitsubstring's: `len` bits from the `start`th (1 the first), or to the end; bits before the
/// first count towards `len`, as text's substring counts them.
pub fn substring(bits: &str, start: i64, len: Option<i64>) -> Result<String, Refusal> {
    let end = match len {
        Some(len) if len < 0 => {
            return Err(Refusal::new(
                "22011",
                "negative substring length not allowed",
            ));
        }
        Some(len) => start
            .checked_add(len)
            .ok_or_else(|| Refusal::new("22003", "integer out of range"))?,
        None => i64::MAX,
    };
    let (from, to) = (start.max(1), end.min(bits.len() as i64 + 1));
    Ok(match to > from {
        true => bits[(from - 1) as usize..(to - 1) as usize].to_owned(),
        false => String::new(),
    })
}

/// bitoverlay's: the bits before the `from`th, `placing`, and the bits from `count` past the
/// `from`th on (placing's length of them by default).
pub fn overlay(
    bits: &str,
    placing: &str,
    from: i64,
    count: Option<i64>,
) -> Result<String, Refusal> {
    let count = count.unwrap_or(placing.len() as i64);
    let end =
        i32::try_from(from + count).map_err(|_| Refusal::new("22003", "integer out of range"))?;
    let head = substring(bits, 1, Some(from - 1))?;
    let tail = substring(bits, i64::from(end), None)?;
    cat(&cat(&head, placing)?, &tail)
}

fn bit_index(n: i64, len: usize) -> Refusal {
    Refusal::new(
        "2202E",
        format!("bit index {n} out of valid range (0..{})", len as i64 - 1),
    )
}

fn byte_index(n: i64, len: usize) -> Refusal {
    Refusal::new(
        "2202E",
        format!("index {n} out of valid range, 0..{}", len as i64 * 8 - 1),
    )
}

/// bitgetbit's: the `n`th bit, 0 the first.
pub fn get_bit(bits: &str, n: i64) -> Result<i32, Refusal> {
    match usize::try_from(n).ok().filter(|&i| i < bits.len()) {
        Some(i) => Ok(i32::from(bits.as_bytes()[i] == b'1')),
        None => Err(bit_index(n, bits.len())),
    }
}

/// bitsetbit's: the index checked before the bit.
pub fn set_bit(bits: &str, n: i64, new: i64) -> Result<String, Refusal> {
    let i = (usize::try_from(n).ok())
        .filter(|&i| i < bits.len())
        .ok_or_else(|| bit_index(n, bits.len()))?;
    let bit = new_bit(new)?;
    let mut out = bits.to_owned();
    out.replace_range(i..=i, if bit { "1" } else { "0" });
    Ok(out)
}

fn new_bit(new: i64) -> Result<bool, Refusal> {
    match new {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(Refusal::new("22023", "new bit must be 0 or 1")),
    }
}

/// byteaGetBit's: the bits of each byte from its least significant.
pub fn get_byte_bit(bytes: &[u8], n: i64) -> Result<i32, Refusal> {
    let i = (usize::try_from(n).ok())
        .filter(|&i| i < bytes.len() * 8)
        .ok_or_else(|| byte_index(n, bytes.len()))?;
    Ok(i32::from(bytes[i / 8] >> (i % 8) & 1))
}

/// byteaSetBit's.
pub fn set_byte_bit(bytes: &[u8], n: i64, new: i64) -> Result<Vec<u8>, Refusal> {
    let i = (usize::try_from(n).ok())
        .filter(|&i| i < bytes.len() * 8)
        .ok_or_else(|| byte_index(n, bytes.len()))?;
    let mut out = bytes.to_vec();
    match new_bit(new)? {
        true => out[i / 8] |= 1 << (i % 8),
        false => out[i / 8] &= !(1 << (i % 8)),
    }
    Ok(out)
}

/// bitnot's.
fn invert(bits: &str) -> String {
    bits.chars()
        .map(|c| if c == '1' { '0' } else { '1' })
        .collect()
}

/// `~` of a bit string (bitnot), for macaddr.rs's strata_bitwise_not, the integers' too.
pub fn not(array: &ArrayRef) -> DfResult<ArrayRef> {
    compute(Op::Not, std::slice::from_ref(array))
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

fn is_bytes(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView
    )
}

/// Registers the functions, the aggregates bit_and, bit_or and bit_xor and the functions
/// substring, overlay, bit_length and octet_length over DataFusion's (or pgtypes.rs's), and the
/// operators.
pub fn install(ctx: &SessionContext) -> anyhow::Result<()> {
    use datafusion::execution::FunctionRegistry;
    for op in Op::ALL {
        ctx.register_udf(op.udf());
    }
    for name in ["substr", "overlay", "bit_length", "octet_length"] {
        let inner = FunctionRegistry::udf(ctx, name)?;
        let signature = match name {
            "overlay" => Signature::user_defined(Volatility::Immutable),
            _ => inner.signature().clone(),
        };
        ctx.register_udf(ScalarUDF::new_from_impl(OfBits { inner, signature }));
    }
    for (op, name) in [
        (Op::And, "bit_and"),
        (Op::Or, "bit_or"),
        (Op::Xor, "bit_xor"),
    ] {
        let inner = FunctionRegistry::udaf(ctx, name)?;
        ctx.register_udaf(AggregateUDF::new_from_impl(BitAgg {
            op,
            inner,
            signature: Signature::user_defined(Volatility::Immutable),
        }));
    }
    let state = ctx.state_ref();
    state.write().register_expr_planner(Arc::new(Operators))?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct BitFn {
    op: Op,
    signature: Signature,
}

impl ScalarUDFImpl for BitFn {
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

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let Some(first) = args.arg_fields.first() else {
            return plan_err!("{} takes an argument", self.name());
        };
        let plain = |ty: DataType| Arc::new(Field::new(self.name(), ty, true));
        Ok(match self.op {
            Op::GetBit => plain(DataType::Int32),
            Op::BitCount => plain(DataType::Int64),
            Op::SetBit if is_bytes(first.data_type()) => plain(DataType::Binary),
            Op::Cat => Arc::new(PgType::Varbit { len: None }.field(self.name(), true)),
            _ => Arc::new(PgType::Bit { len: None }.field(self.name(), true)),
        })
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

/// `op` of each row of `arrays`, NULL where an argument is.
fn compute(op: Op, arrays: &[ArrayRef]) -> DfResult<ArrayRef> {
    let rows = arrays[0].len();
    let bytea = is_bytes(arrays[0].data_type());
    let first = cast(
        &arrays[0],
        if bytea {
            &DataType::Binary
        } else {
            &DataType::Utf8
        },
    )?;
    let rest = (arrays[1..].iter())
        .map(|a| match op {
            Op::And | Op::Or | Op::Xor | Op::Cat => cast(a, &DataType::Utf8),
            _ => cast(a, &DataType::Int64),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let valid = |row: usize| first.is_valid(row) && rest.iter().all(|a| a.is_valid(row));
    let text = |a: &ArrayRef, row: usize| a.as_string::<i32>().value(row).to_owned();
    let int = |i: usize, row: usize| rest[i].as_primitive::<Int64Type>().value(row);
    let bytes = |row: usize| first.as_binary::<i32>().value(row).to_vec();
    Ok(match op {
        Op::GetBit => {
            let mut out = Int32Builder::with_capacity(rows);
            for row in 0..rows {
                match valid(row) {
                    true if bytea => {
                        out.append_value(get_byte_bit(&bytes(row), int(0, row)).map_err(refusal)?)
                    }
                    true => {
                        out.append_value(get_bit(&text(&first, row), int(0, row)).map_err(refusal)?)
                    }
                    false => out.append_null(),
                }
            }
            Arc::new(out.finish())
        }
        Op::BitCount => {
            let mut out = Int64Builder::with_capacity(rows);
            for row in 0..rows {
                match valid(row) {
                    true if bytea => {
                        out.append_value(bytes(row).iter().map(|b| i64::from(b.count_ones())).sum())
                    }
                    true => out.append_value(
                        text(&first, row).bytes().filter(|&b| b == b'1').count() as i64,
                    ),
                    false => out.append_null(),
                }
            }
            Arc::new(out.finish())
        }
        Op::SetBit if bytea => {
            let mut out = BinaryBuilder::with_capacity(rows, rows * 8);
            for row in 0..rows {
                match valid(row) {
                    true => out.append_value(
                        set_byte_bit(&bytes(row), int(0, row), int(1, row)).map_err(refusal)?,
                    ),
                    false => out.append_null(),
                }
            }
            Arc::new(out.finish())
        }
        op => {
            let mut out = StringBuilder::with_capacity(rows, rows * 16);
            for row in 0..rows {
                if !valid(row) {
                    out.append_null();
                    continue;
                }
                let bits = text(&first, row);
                let value = match op {
                    Op::And | Op::Or | Op::Xor => op.combine(&bits, &text(&rest[0], row)),
                    Op::ShiftLeft => Ok(shift_left(&bits, int(0, row))),
                    Op::ShiftRight => Ok(shift_right(&bits, int(0, row))),
                    Op::Cat => cat(&bits, &text(&rest[0], row)),
                    Op::Not => Ok(invert(&bits)),
                    Op::SetBit => set_bit(&bits, int(0, row), int(1, row)),
                    Op::GetBit | Op::BitCount => unreachable!("not a bit string's"),
                };
                out.append_value(value.map_err(refusal)?);
            }
            Arc::new(out.finish())
        }
    })
}

/// substring (DataFusion's substr), overlay, bit_length and octet_length, DataFusion's (or
/// pgtypes.rs's) under their names, and Postgres's of a bit string: substring and overlay of
/// bits are a bit string, bit_length its length and octet_length its bytes'.
#[derive(Debug, PartialEq, Eq, Hash)]
struct OfBits {
    inner: Arc<ScalarUDF>,
    signature: Signature,
}

impl ScalarUDFImpl for OfBits {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// overlay's strings as Utf8, where DataFusion's casts them to Utf8Views first: a physical
    /// cast's field is without the bit string's marks, which invoke reads.
    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        match self.name() {
            "overlay" => Ok((types.iter().enumerate())
                .map(|(i, ty)| match i {
                    0 | 1 if ty == &DataType::LargeUtf8 => DataType::LargeUtf8,
                    0 | 1 => DataType::Utf8,
                    _ => DataType::Int64,
                })
                .collect()),
            _ => self.inner.coerce_types(types),
        }
    }

    fn return_type(&self, types: &[DataType]) -> DfResult<DataType> {
        self.inner.return_type(types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let bits = args
            .arg_fields
            .first()
            .is_some_and(|f| crate::pgtypes::is_bit(f));
        match self.name() {
            // Utf8, whatever DataFusion's coerces the arguments to (a Utf8View): strata's bit
            // strings are, and invoke gives one.
            "substr" | "overlay" if bits => {
                Ok(Arc::new(PgType::Bit { len: None }.field(self.name(), true)))
            }
            _ => self.inner.return_field_from_args(args),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        if !args
            .arg_fields
            .first()
            .is_some_and(|f| crate::pgtypes::is_bit(f))
        {
            return self.inner.invoke_with_args(args);
        }
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let rows = arrays[0].len();
        let first = cast(&arrays[0], &DataType::Utf8)?;
        let texts = (arrays.iter())
            .map(|a| cast(a, &DataType::Utf8))
            .collect::<Result<Vec<_>, _>>()?;
        let ints = (arrays.iter())
            .map(|a| match a.data_type().is_integer() {
                true => cast(a, &DataType::Int64).map(Some),
                false => Ok(None),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let int = |i: usize, row: usize| {
            (ints.get(i).and_then(Option::as_ref))
                .map(|a| a.as_primitive::<Int64Type>())
                .map(|a| a.is_valid(row).then(|| a.value(row)))
        };
        let output: ArrayRef = match self.name() {
            "bit_length" | "octet_length" => {
                let octets = self.name() == "octet_length";
                let lengths: datafusion::arrow::array::Int32Array = (first.as_string::<i32>())
                    .iter()
                    .map(|bits| {
                        bits.map(|bits| match octets {
                            true => bits.len().div_ceil(8) as i32,
                            false => bits.len() as i32,
                        })
                    })
                    .collect();
                Arc::new(lengths)
            }
            name => {
                let mut out = StringBuilder::with_capacity(rows, rows * 16);
                for row in 0..rows {
                    let bits = first.as_string::<i32>();
                    // A NULL argument, or a NULL length given, is a NULL substring.
                    let given = |i: usize| match int(i, row) {
                        Some(None) => None,
                        Some(Some(n)) => Some(Some(n)),
                        None => Some(None),
                    };
                    let value = match name {
                        "substr" => match (bits.is_valid(row), given(1), given(2)) {
                            (true, Some(Some(start)), Some(len)) => {
                                Some(substring(bits.value(row), start, len))
                            }
                            _ => None,
                        },
                        _ => {
                            let placing = texts[1].as_string::<i32>();
                            match (
                                bits.is_valid(row) && placing.is_valid(row),
                                given(2),
                                given(3),
                            ) {
                                (true, Some(Some(from)), Some(count)) => {
                                    Some(overlay(bits.value(row), placing.value(row), from, count))
                                }
                                _ => None,
                            }
                        }
                    };
                    match value.transpose().map_err(refusal)? {
                        Some(value) => out.append_value(value),
                        None => out.append_null(),
                    }
                }
                Arc::new(out.finish())
            }
        };
        let output = cast(&output, args.return_field.data_type())?;
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

/// bit_and, bit_or and bit_xor: DataFusion's of the integers, Postgres's of bit strings, which
/// must be of one length.
#[derive(Debug, PartialEq, Eq, Hash)]
struct BitAgg {
    op: Op,
    inner: Arc<AggregateUDF>,
    signature: Signature,
}

impl BitAgg {
    fn bits(fields: &[FieldRef]) -> bool {
        fields.first().is_some_and(|f| crate::pgtypes::is_bit(f))
    }
}

impl AggregateUDFImpl for BitAgg {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// The integers DataFusion's takes, and a bit string's text.
    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        match types {
            [ty] if ty.is_integer() || matches!(ty, DataType::Utf8 | DataType::Utf8View) => {
                Ok(types.to_vec())
            }
            _ => plan_err!("{} takes an integer or a bit string", self.name()),
        }
    }

    fn return_type(&self, types: &[DataType]) -> DfResult<DataType> {
        self.inner.return_type(types)
    }

    fn return_field(&self, fields: &[FieldRef]) -> DfResult<FieldRef> {
        match Self::bits(fields) {
            true => Ok(Arc::new(PgType::Bit { len: None }.field(self.name(), true))),
            false => self.inner.return_field(fields),
        }
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DfResult<Vec<FieldRef>> {
        if !Self::bits(args.input_fields) {
            return self.inner.state_fields(args);
        }
        let name = format_state_name(args.name, self.name());
        Ok(vec![Arc::new(
            match self.op == Op::Xor && args.is_distinct {
                true => Field::new_list(name, Field::new_list_field(DataType::Utf8, true), true),
                false => Field::new(name, DataType::Utf8, true),
            },
        )])
    }

    fn accumulator(&self, args: AccumulatorArgs) -> DfResult<Box<dyn Accumulator>> {
        match Self::bits(args.expr_fields) {
            true => Ok(Box::new(BitsAccumulator {
                op: self.op,
                value: None,
                // xor's DISTINCT sees each value once; and's and or's are the same either way.
                distinct: (self.op == Op::Xor && args.is_distinct).then(BTreeSet::new),
            })),
            false => self.inner.accumulator(args),
        }
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !Self::bits(args.expr_fields) && self.inner.groups_accumulator_supported(args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> DfResult<Box<dyn GroupsAccumulator>> {
        self.inner.create_groups_accumulator(args)
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::Identical
    }
}

#[derive(Debug)]
struct BitsAccumulator {
    op: Op,
    value: Option<String>,
    distinct: Option<BTreeSet<String>>,
}

impl BitsAccumulator {
    fn take(&mut self, bits: &str) -> DfResult<()> {
        if let Some(seen) = &mut self.distinct {
            seen.insert(bits.to_owned());
            return Ok(());
        }
        self.value = Some(match &self.value {
            Some(value) => self.op.combine(value, bits).map_err(refusal)?,
            None => bits.to_owned(),
        });
        Ok(())
    }

    fn texts(&mut self, array: &ArrayRef) -> DfResult<()> {
        let texts = cast(array, &DataType::Utf8)?;
        for bits in texts.as_string::<i32>().iter().flatten() {
            self.take(bits)?;
        }
        Ok(())
    }
}

impl Accumulator for BitsAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        self.texts(&values[0])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        match self.distinct.is_some() {
            true => {
                for list in states[0].as_list::<i32>().iter().flatten() {
                    self.texts(&list)?;
                }
                Ok(())
            }
            false => self.texts(&states[0]),
        }
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        Ok(vec![match &self.distinct {
            Some(seen) => {
                let values: Vec<ScalarValue> = seen
                    .iter()
                    .map(|b| ScalarValue::Utf8(Some(b.clone())))
                    .collect();
                ScalarValue::List(ScalarValue::new_list_nullable(&values, &DataType::Utf8))
            }
            None => ScalarValue::Utf8(self.value.clone()),
        }])
    }

    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        let Some(seen) = &self.distinct else {
            return Ok(ScalarValue::Utf8(self.value.clone()));
        };
        let mut value: Option<String> = None;
        for bits in seen {
            value = Some(match value {
                Some(value) => self.op.combine(&value, bits).map_err(refusal)?,
                None => bits.clone(),
            });
        }
        Ok(ScalarValue::Utf8(value))
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + self.value.as_ref().map_or(0, String::capacity)
            + (self.distinct.iter().flatten())
                .map(String::capacity)
                .sum::<usize>()
    }
}

/// `&`, `|` and `#` of bit strings, `<<` and `>>` of a bit string and an integer, and `||` of a
/// bit string and a bit string or a literal of no type, which are read as bit strings; the
/// integers' are DataFusion's, and `||` of a text the text's.
#[derive(Debug)]
struct Operators;

impl ExprPlanner for Operators {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> DfResult<PlannerResult<RawBinaryExpr>> {
        let (op, operator) = match expr.op {
            BinaryOperator::BitwiseAnd => (Op::And, Operator::BitwiseAnd),
            BinaryOperator::BitwiseOr => (Op::Or, Operator::BitwiseOr),
            BinaryOperator::PGBitwiseXor => (Op::Xor, Operator::BitwiseXor),
            BinaryOperator::PGBitwiseShiftLeft => (Op::ShiftLeft, Operator::BitwiseShiftLeft),
            BinaryOperator::PGBitwiseShiftRight => (Op::ShiftRight, Operator::BitwiseShiftRight),
            BinaryOperator::StringConcat => (Op::Cat, Operator::StringConcat),
            _ => return Ok(PlannerResult::Original(expr)),
        };
        // A cast's field is its operand's, without the mark of its type (cast_output_field).
        let bits = |e: &Expr| match e {
            Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => {
                crate::pgtypes::is_bit(field)
            }
            e => (e.unnamed_field(schema)).is_ok_and(|f| crate::pgtypes::is_bit(&f)),
        };
        let (l, r) = (bits(&expr.left), bits(&expr.right));
        let shift = matches!(op, Op::ShiftLeft | Op::ShiftRight);
        if !l && (shift || !r) {
            return Ok(PlannerResult::Original(expr));
        }
        let unknown = |e: &Expr| {
            matches!(
                e,
                Expr::Literal(ScalarValue::Utf8(_) | ScalarValue::Null, _) | Expr::Placeholder(_)
            )
        };
        // `text || bit` is textanycat's, a text.
        if op == Op::Cat {
            let text = |e: &Expr, is_bits: bool| {
                !is_bits && !unknown(e) && crate::resolution::is_string(e, schema)
            };
            if text(&expr.left, l) || text(&expr.right, r) {
                return Ok(PlannerResult::Original(expr));
            }
        }
        let refused =
            || crate::resolution::no_such_operator(&expr.left, operator, &expr.right, schema);
        let ty = match op {
            Op::Cat => PgType::Varbit { len: None },
            _ => PgType::Bit { len: None },
        };
        let as_bits = |e: Expr, is_bits: bool| match is_bits {
            true => Ok(e),
            false if unknown(&e) => Ok(Expr::Cast(Cast {
                expr: Box::new(e),
                field: Arc::new(ty.field("", true)),
            })),
            false => Err(refused()),
        };
        let left = as_bits(expr.left.clone(), l)?;
        let right = match shift {
            // An int4's count: an integer literal is one, an int2 casts to one, an unknown
            // literal is read as one; a bigint is not (no operator).
            true => match &expr.right {
                e if unknown(e) => Expr::Cast(Cast::new(Box::new(e.clone()), DataType::Int32)),
                e @ Expr::Literal(ScalarValue::Int64(Some(n)), _) if i32::try_from(*n).is_ok() => {
                    e.clone()
                }
                e if matches!(e.get_type(schema)?, DataType::Int16 | DataType::Int32) => e.clone(),
                _ => return Err(refused()),
            },
            false => as_bits(expr.right.clone(), r)?,
        };
        Ok(PlannerResult::Planned(op.call(vec![left, right])))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The answers are Postgres 17's (target/p6h6/p50.pg, p51.pg).
    #[test]
    fn reads_and_sizes_bit_strings_as_postgres_does() {
        assert_eq!(parse("1010").unwrap(), "1010");
        assert_eq!(parse("B101").unwrap(), "101");
        assert_eq!(parse("x1F").unwrap(), "00011111");
        assert_eq!(parse("").unwrap(), "");
        assert_eq!(
            parse("102").unwrap_err().to_string(),
            "\"2\" is not a valid binary digit"
        );
        assert_eq!(
            parse("x1G").unwrap_err().to_string(),
            "\"G\" is not a valid hexadecimal digit"
        );
        assert_eq!(sized("101", 5, false), "10100");
        assert_eq!(sized("10101", 3, false), "101");
        assert_eq!(sized("10101", 3, true), "101");
        assert_eq!(sized("11", 3, true), "11");
        assert_eq!(sized("101", 0, false), "101");
    }

    #[test]
    fn converts_integers_as_bitfromint_and_bittoint_do() {
        assert_eq!(from_int(5, Some(4)), "0101");
        assert_eq!(from_int(-1, Some(8)), "11111111");
        assert_eq!(from_int(300, Some(4)), "1100");
        assert_eq!(from_int(5, None), "1");
        assert_eq!(from_int(-1, Some(70)), "1".repeat(70));
        assert_eq!(to_int("1010", 32).unwrap(), 10);
        assert_eq!(to_int(&"1".repeat(32), 32).unwrap(), -1);
        assert_eq!(
            to_int(&format!("1{}", "0".repeat(40)), 64).unwrap(),
            1 << 40
        );
        assert_eq!(
            to_int(&"1".repeat(33), 32).unwrap_err().to_string(),
            "integer out of range"
        );
    }

    #[test]
    fn crosses_the_wire_as_bit_send_writes_it() {
        let mut out = BytesMut::new();
        send("101000001", &mut out).unwrap();
        assert_eq!(&out[..], [0, 0, 0, 9, 0b1010_0000, 0b1000_0000]);
        assert_eq!(recv(&out).unwrap(), "101000001");
        assert_eq!(recv(&[0, 0, 0, 9, 0xff]).unwrap_err().code, "08P01");
        assert_eq!(recv(&[0, 0, 0, 1, 0x80, 0]).unwrap_err().code, "22P03");
        assert_eq!(recv(&[0xff, 0xff, 0xff, 0xff]).unwrap_err().code, "22P03");
        assert_eq!(recv(&[0, 0, 0, 3, 0xff]).unwrap(), "111");
    }
}
