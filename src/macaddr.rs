//! macaddr and macaddr8, as Postgres's mac.c and mac8.c read, write and compute them. Each is its
//! canonical text, macaddr_out's or macaddr8_out's, marked as its type (pgtypes::mark): lowercase
//! hex of fixed width, so text orders as Postgres orders the bytes, and the leaves' own
//! comparisons agree with DataFusion's.

use std::sync::Arc;

use bytes::{BufMut, BytesMut};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DFSchema, DataFusionError, Result as DfResult, ScalarValue};
use datafusion::common::{internal_err, plan_err};
use datafusion::logical_expr::expr::{Cast, ScalarFunction, TryCast};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ExprSchemable, Operator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::BinaryOperator;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type};

use crate::server::Refusal;
use crate::types::PgType;

type BoxError = Box<dyn std::error::Error + Sync + Send>;

/// sscanf's `%x` and `%2x` and a literal: macaddr_in's formats are written in these.
#[derive(Clone, Copy)]
enum Scan {
    Hex(Option<usize>),
    Lit(u8),
}

/// macaddr_in's seven formats, tried in its order.
fn formats() -> [Vec<Scan>; 7] {
    use Scan::{Hex, Lit};
    let wide = |sep| {
        let mut f = vec![Hex(None)];
        for _ in 0..5 {
            f.extend([Lit(sep), Hex(None)]);
        }
        f
    };
    let two = Hex(Some(2));
    [
        wide(b':'),
        wide(b'-'),
        vec![two, two, two, Lit(b':'), two, two, two],
        vec![two, two, two, Lit(b'-'), two, two, two],
        vec![two, two, Lit(b'.'), two, two, Lit(b'.'), two, two],
        vec![two, two, Lit(b'-'), two, two, Lit(b'-'), two, two],
        vec![two, two, two, two, two, two],
    ]
}

/// One format matched against `text` as glibc's sscanf does: `%x` skips white space and takes an
/// optional sign and `0x`, then hex digits (at most its width, which the sign and prefix count
/// towards), as strtoul into an unsigned int; a literal matches its byte only. The six values, or
/// None where the format stops short or text is left past white space (macaddr_in's `%1s`).
fn scan(text: &[u8], format: &[Scan]) -> Option<[i64; 6]> {
    let mut at = 0;
    let mut values = [0i64; 6];
    let mut n = 0;
    for step in format {
        match *step {
            Scan::Lit(byte) => {
                if text.get(at) != Some(&byte) {
                    return None;
                }
                at += 1;
            }
            Scan::Hex(width) => {
                while text.get(at).is_some_and(u8::is_ascii_whitespace) {
                    at += 1;
                }
                let end = width.map_or(text.len(), |w| (at + w).min(text.len()));
                let mut i = at;
                let negative = match text.get(i) {
                    Some(b'-') if i < end => {
                        i += 1;
                        true
                    }
                    Some(b'+') if i < end => {
                        i += 1;
                        false
                    }
                    _ => false,
                };
                if i + 1 < end
                    && text[i] == b'0'
                    && matches!(text[i + 1], b'x' | b'X')
                    && text.get(i + 2).is_some_and(u8::is_ascii_hexdigit)
                    && i + 2 < end
                {
                    i += 2;
                }
                let digits = i;
                let mut value: u64 = 0;
                while i < end && text[i].is_ascii_hexdigit() {
                    let digit = u64::from((text[i] as char).to_digit(16).expect("a hex digit"));
                    // strtoul saturates at ULONG_MAX.
                    value = value.saturating_mul(16).saturating_add(digit);
                    i += 1;
                }
                if i == digits {
                    return None;
                }
                let value = if negative {
                    value.wrapping_neg()
                } else {
                    value
                };
                // Stored in an int through %x's unsigned int.
                values[n] = i64::from(value as u32 as i32);
                n += 1;
                at = i;
            }
        }
    }
    text[at..]
        .iter()
        .all(u8::is_ascii_whitespace)
        .then_some(values)
}

/// macaddr_in.
pub fn parse(text: &str) -> Result<[u8; 6], Refusal> {
    let values = formats()
        .iter()
        .find_map(|f| scan(text.as_bytes(), f))
        .ok_or_else(|| {
            Refusal::new(
                "22P02",
                format!("invalid input syntax for type macaddr: \"{text}\""),
            )
            .literal(text)
        })?;
    let mut out = [0; 6];
    for (byte, value) in out.iter_mut().zip(values) {
        *byte = u8::try_from(value).map_err(|_| {
            Refusal::new(
                "22003",
                format!("invalid octet value in \"macaddr\" value: \"{text}\""),
            )
            .literal(text)
        })?;
    }
    Ok(out)
}

/// macaddr8_in: pairs of hex digits, one spacer (`:`, `-` or `.`) throughout or none, white space
/// before and after six or eight bytes; six are an EUI-48 made EUI-64 with ff:fe in the middle.
pub fn parse8(text: &str) -> Result<[u8; 8], Refusal> {
    let fail = || {
        Refusal::new(
            "22P02",
            format!("invalid input syntax for type macaddr8: \"{text}\""),
        )
        .literal(text)
    };
    let s = text.as_bytes();
    let mut at = 0;
    while at < s.len() && s[at].is_ascii_whitespace() {
        at += 1;
    }
    let mut bytes = [0u8; 8];
    let mut count = 0;
    let mut spacer = None;
    let hex = |b: u8| (b as char).to_digit(16).filter(|_| b.is_ascii());
    while at + 1 < s.len() {
        if count == 8 {
            return Err(fail());
        }
        let (Some(high), Some(low)) = (hex(s[at]), hex(s[at + 1])) else {
            return Err(fail());
        };
        bytes[count] = (high << 4 | low) as u8;
        count += 1;
        at += 2;
        if let Some(&c @ (b':' | b'-' | b'.')) = s.get(at) {
            match spacer {
                None => spacer = Some(c),
                Some(sp) if sp != c => return Err(fail()),
                Some(_) => {}
            }
            at += 1;
        }
        if (count == 6 || count == 8) && s.get(at).is_some_and(u8::is_ascii_whitespace) {
            while at < s.len() && s[at].is_ascii_whitespace() {
                at += 1;
            }
            if at < s.len() {
                return Err(fail());
            }
        }
    }
    match count {
        6 => Ok([
            bytes[0], bytes[1], bytes[2], 0xff, 0xfe, bytes[3], bytes[4], bytes[5],
        ]),
        8 => Ok(bytes),
        _ => Err(fail()),
    }
}

/// macaddr_out's and macaddr8_out's text: lowercase hex, colon-separated.
pub fn text(bytes: &[u8]) -> String {
    let hex: Vec<String> = bytes.iter().map(|b| format!("{b:02x}")).collect();
    hex.join(":")
}

pub fn canonical(text_in: &str) -> Result<String, Refusal> {
    parse(text_in).map(|b| text(&b))
}

pub fn canonical8(text_in: &str) -> Result<String, Refusal> {
    parse8(text_in).map(|b| text(&b))
}

/// The bytes of a canonical text (as strata holds it).
pub fn bytes(text: &str) -> Result<Vec<u8>, Refusal> {
    (text.split(':'))
        .map(|h| u8::from_str_radix(h, 16))
        .collect::<Result<_, _>>()
        .map_err(|_| Refusal::new("XX000", format!("\"{text}\" is not a MAC address")))
}

/// macaddr8tomacaddr: only an address with ff:fe as its 4th and 5th bytes.
pub fn to_macaddr(text8: &str) -> Result<String, Refusal> {
    let b = bytes(text8)?;
    if b.len() != 8 || b[3] != 0xff || b[4] != 0xfe {
        return Err(
            Refusal::new("22003", "macaddr8 data out of range to convert to macaddr").hint(
                "Only addresses that have FF and FE as values in the 4th and 5th bytes from the \
             left, for example xx:xx:xx:ff:fe:xx:xx:xx, are eligible to be converted from \
             macaddr8 to macaddr.",
            ),
        );
    }
    Ok(text(&[b[0], b[1], b[2], b[5], b[6], b[7]]))
}

/// macaddr_recv's and macaddr8_recv's reading of a macaddr's 6 bytes or a macaddr8's 8 (or 6,
/// made eight), as canonical text. They read a byte at a time: too few are pq_getmsgbyte's `no
/// data left in message`, more are left over, which their callers refuse.
pub fn recv(eight: bool, raw: &[u8]) -> Result<String, Refusal> {
    let want = match (eight, raw.len()) {
        (false, _) | (true, 6) => 6,
        (true, _) => 8,
    };
    match raw.len() {
        n if n < want => Err(Refusal::new("08P01", "no data left in message")),
        n if n > want => Err(Refusal::new("22P03", "incorrect binary data format")),
        6 if eight => Ok(text(&[
            raw[0], raw[1], raw[2], 0xff, 0xfe, raw[3], raw[4], raw[5],
        ])),
        _ => Ok(text(raw)),
    }
}

/// A macaddr or macaddr8 as its canonical text (recv), for the leaves' rows.
#[derive(Debug)]
pub struct MacText(pub String);

impl<'a> FromSql<'a> for MacText {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
        Ok(Self(recv(*ty == Type::MACADDR8, raw)?))
    }

    fn accepts(ty: &Type) -> bool {
        [Type::MACADDR, Type::MACADDR8].contains(ty)
    }
}

/// A macaddr's or macaddr8's text as its bytes, macaddr_send's and macaddr8_send's. Read as its
/// input function reads it, as UuidCell is: an array's elements reach the leaves as the
/// statement wrote them.
#[derive(Debug)]
pub struct MacCell<'a>(pub &'a str);

impl ToSql for MacCell<'_> {
    fn to_sql(&self, ty: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        match *ty == Type::MACADDR8 {
            true => out.put_slice(&parse8(self.0)?),
            false => out.put_slice(&parse(self.0)?),
        }
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        [Type::MACADDR, Type::MACADDR8].contains(ty)
    }

    tokio_postgres::types::to_sql_checked!();
}

// ---------------------------------------------------------------------------------------------
// Functions and operators

/// `~`'s function, of the integers, of macaddr and macaddr8 and of bit strings (bits.rs) (the SQL
/// planner's unary_op.rs).
pub const BITWISE_NOT: &str = "strata_bitwise_not";

/// mac.c's and mac8.c's functions of the bytes, and `~`, which the integers have too.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Op {
    And,
    Or,
    Not,
    Trunc,
    Set7bit,
}

impl Op {
    fn name(self) -> &'static str {
        match self {
            Op::And => "strata_macaddr_and",
            Op::Or => "strata_macaddr_or",
            Op::Not => BITWISE_NOT,
            Op::Trunc => "trunc",
            Op::Set7bit => "macaddr8_set7bit",
        }
    }

    fn udf(self, inner: Option<Arc<ScalarUDF>>) -> ScalarUDF {
        let signature = match &inner {
            Some(inner) => inner.signature().clone(),
            None => Signature::user_defined(Volatility::Immutable),
        };
        ScalarUDF::new_from_impl(MacFn {
            op: self,
            inner,
            signature,
        })
    }

    fn call(self, args: Vec<Expr>) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(self.udf(None)), args))
    }

    /// The bytes of a row's addresses, each of the same type.
    fn compute(self, a: &mut [u8], b: Option<&[u8]>) {
        match self {
            Op::And => a
                .iter_mut()
                .zip(b.unwrap_or_default())
                .for_each(|(a, b)| *a &= b),
            Op::Or => a
                .iter_mut()
                .zip(b.unwrap_or_default())
                .for_each(|(a, b)| *a |= b),
            Op::Not => a.iter_mut().for_each(|a| *a = !*a),
            // The manufacturer's three bytes, the rest zero.
            Op::Trunc => a[3..].iter_mut().for_each(|a| *a = 0),
            // The universal/local bit, of an EUI-48 made a modified EUI-64 (RFC 4291).
            Op::Set7bit => a[0] |= 0x02,
        }
    }
}

/// Registers the functions, `trunc` over numeric's (whose arguments other than a macaddr's
/// it takes), and `&` and `|` of macaddr and macaddr8.
pub fn install(ctx: &SessionContext) -> anyhow::Result<()> {
    use datafusion::execution::FunctionRegistry;
    let trunc = FunctionRegistry::udf(ctx, "trunc")?;
    ctx.register_udf(Op::Trunc.udf(Some(trunc)));
    for op in [Op::And, Op::Or, Op::Not, Op::Set7bit] {
        ctx.register_udf(op.udf(None));
    }
    let state = ctx.state_ref();
    state.write().register_expr_planner(Arc::new(Operators))?;
    Ok(())
}

/// Whether `field` is a macaddr's or a macaddr8's, and which.
fn of(field: &Field) -> Option<PgType> {
    match () {
        _ if crate::pgtypes::is_macaddr(field) => Some(PgType::Macaddr),
        _ if crate::pgtypes::is_macaddr8(field) => Some(PgType::Macaddr8),
        _ => None,
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct MacFn {
    op: Op,
    /// trunc's function of the numbers.
    inner: Option<Arc<ScalarUDF>>,
    signature: Signature,
}

impl ScalarUDFImpl for MacFn {
    fn name(&self) -> &str {
        self.op.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        match &self.inner {
            Some(inner) => inner.coerce_types(types),
            None => Ok(types.to_vec()),
        }
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        internal_err!("return_field_from_args is used instead")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let Some(first) = args.arg_fields.first() else {
            return plan_err!("{} takes an argument", self.name());
        };
        let ty = match (self.op, of(first)) {
            (Op::Set7bit, _) => PgType::Macaddr8,
            (_, Some(ty)) => ty,
            (Op::Trunc, None) => match &self.inner {
                Some(inner) => return inner.return_field_from_args(args),
                None => return internal_err!("trunc wraps numeric's"),
            },
            (Op::Not, None) if crate::pgtypes::is_bit(first) => PgType::Bit { len: None },
            // inetnot's, an inet of a cidr too.
            (Op::Not, None) if crate::pgtypes::is_network(first) => PgType::Inet,
            (Op::Not, None)
                if matches!(
                    first.data_type(),
                    DataType::Int16 | DataType::Int32 | DataType::Int64
                ) =>
            {
                return Ok(Arc::new(Field::new(
                    self.name(),
                    first.data_type().clone(),
                    true,
                )));
            }
            (Op::Not, None) => {
                let value = args.scalar_arguments.first().copied().flatten();
                return Err(crate::resolution::no_bitwise_not(first, value));
            }
            (op, None) => return internal_err!("{} of {}", op.name(), first.data_type()),
        };
        Ok(Arc::new(ty.field(self.name(), true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        if self.op == Op::Trunc && of(&args.arg_fields[0]).is_none() {
            return (self.inner.as_ref())
                .expect("trunc wraps numeric's")
                .invoke_with_args(args);
        }
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let output: ArrayRef = if let Some(not) = integers_not(&arrays[0])? {
            not
        } else if self.op == Op::Not && crate::pgtypes::is_bit(&args.arg_fields[0]) {
            crate::bits::not(&arrays[0])?
        } else if self.op == Op::Not && crate::pgtypes::is_network(&args.arg_fields[0]) {
            crate::inet::map_keys(&arrays[0], crate::inet::not)?
        } else {
            let texts: Vec<_> = (arrays.iter())
                .map(|a| cast(a, &DataType::Utf8))
                .collect::<Result<_, _>>()?;
            let mut out = StringBuilder::with_capacity(rows, rows * 23);
            for row in 0..rows {
                let value = |i: usize| {
                    let a = texts[i].as_string::<i32>();
                    a.is_valid(row).then(|| bytes(a.value(row)))
                };
                let (Some(a), b) = (value(0), texts.get(1).and_then(|_| value(1))) else {
                    out.append_null();
                    continue;
                };
                if texts.len() > 1 && b.is_none() {
                    out.append_null();
                    continue;
                }
                let mut a = a.map_err(refusal)?;
                let b = b.transpose().map_err(refusal)?;
                self.op.compute(&mut a, b.as_deref());
                out.append_value(text(&a));
            }
            Arc::new(out.finish())
        };
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

/// `~` of an integer array, int2's, int4's or int8's; None of others.
fn integers_not(array: &ArrayRef) -> DfResult<Option<ArrayRef>> {
    use datafusion::arrow::compute::kernels::bitwise::bitwise_not;
    use datafusion::arrow::datatypes::{Int16Type, Int32Type, Int64Type};
    Ok(Some(match array.data_type() {
        DataType::Int16 => Arc::new(bitwise_not(array.as_primitive::<Int16Type>())?),
        DataType::Int32 => Arc::new(bitwise_not(array.as_primitive::<Int32Type>())?),
        DataType::Int64 => Arc::new(bitwise_not(array.as_primitive::<Int64Type>())?),
        _ => return Ok(None),
    }))
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// What the leaves are sent for `&` and `|` of macaddr and macaddr8: Postgres's operators.
pub fn leaf_operator_symbol(name: &str) -> Option<&'static str> {
    match name {
        "strata_macaddr_and" => Some("&"),
        "strata_macaddr_or" => Some("|"),
        _ => None,
    }
}

/// `&` and `|` of macaddr or macaddr8, the other operand an unknown literal read as the same
/// type; those of the integers are DataFusion's.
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
            _ => return Ok(PlannerResult::Original(expr)),
        };
        let kind = |e: &Expr| match e {
            Expr::Placeholder(_) => None,
            // A cast's field is its operand's, without the mark of its type (cast_output_field).
            Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => of(field),
            e => of(e.unnamed_field(schema).ok()?.as_ref()),
        };
        let (l, r) = (kind(&expr.left), kind(&expr.right));
        let ty = match (l, r) {
            (None, None) => return Ok(PlannerResult::Original(expr)),
            (Some(l), Some(r)) if l != r => {
                return Err(crate::resolution::not_unique_operator(
                    &l.name(),
                    &expr.op.to_string(),
                    &r.name(),
                ));
            }
            (Some(ty), _) | (None, Some(ty)) => ty,
        };
        let unknown = |e: &Expr| {
            matches!(
                e,
                Expr::Literal(ScalarValue::Utf8(_), _) | Expr::Placeholder(_)
            )
        };
        // Marked as `ty` where its field is not, which the function's type is of.
        let marked = |e: Expr| match e.unnamed_field(schema).is_ok_and(|f| of(&f).is_some()) {
            true => e,
            false => crate::pgtypes::typed(e, &ty.name()),
        };
        let as_ty = |e: Expr, of: Option<PgType>| match of {
            Some(_) => Ok(marked(e)),
            None if unknown(&e) => Ok(marked(Expr::Cast(Cast {
                expr: Box::new(e),
                field: Arc::new(ty.field("", true)),
            }))),
            None => Err(crate::resolution::no_such_operator(
                &expr.left,
                operator,
                &expr.right,
                schema,
            )),
        };
        let left = as_ty(expr.left.clone(), l)?;
        let right = as_ty(expr.right.clone(), r)?;
        Ok(PlannerResult::Planned(op.call(vec![left, right])))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn macaddr_in_reads_its_seven_formats() {
        for input in [
            "08:00:2b:01:02:03",
            "08-00-2B-01-02-03",
            "08002b:010203",
            "08002b-010203",
            "0800.2b01.0203",
            "0800-2b01-0203",
            "08002b010203",
            "8:0:2b:1:2:3",
            " 08:00:2b:01:02:03 ",
            "0x8:0:2b:1:2:3",
        ] {
            assert_eq!(canonical(input).unwrap(), "08:00:2b:01:02:03", "{input}");
        }
        for (input, code) in [
            ("zz:00:2b:01:02:03", "22P02"),
            ("08:00:2b:01:02", "22P02"),
            ("08:00:2b:01:02:03 x", "22P02"),
            ("08:00:2b:01:02:03:04", "22P02"),
            ("100:00:2b:01:02:03", "22003"),
            ("-1:00:2b:01:02:03", "22003"),
        ] {
            assert_eq!(parse(input).unwrap_err().code, code, "{input}");
        }
    }

    #[test]
    fn macaddr8_in_makes_six_bytes_eui64() {
        assert_eq!(
            canonical8("08:00:2b:01:02:03").unwrap(),
            "08:00:2b:ff:fe:01:02:03"
        );
        for input in [
            "08:00:2b:01:02:03:04:05",
            "08-00-2b-01-02-03-04-05",
            "0800.2b01.0203.0405",
            "08002b0102030405",
            "  08002b0102030405  ",
        ] {
            assert_eq!(
                canonical8(input).unwrap(),
                "08:00:2b:01:02:03:04:05",
                "{input}"
            );
        }
        for input in [
            "08:00-2b:01:02:03",
            "08:00:2b:01:02",
            "08:00:2b:01:02:03:04:05:06",
            "8:0:2b:1:2:3",
            "08:00:2b:01:02:03 x",
        ] {
            assert_eq!(parse8(input).unwrap_err().code, "22P02", "{input}");
        }
    }

    #[test]
    fn macaddr8_converts_back_only_from_ff_fe() {
        assert_eq!(
            to_macaddr("08:00:2b:ff:fe:01:02:03").unwrap(),
            "08:00:2b:01:02:03"
        );
        assert_eq!(
            to_macaddr("08:00:2b:01:02:03:04:05").unwrap_err().code,
            "22003"
        );
    }
}
