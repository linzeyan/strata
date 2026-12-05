//! inet and cidr, as Postgres's network.c, inet_net_pton.c and inet_net_ntop.c read, write and
//! compute them.
//!
//! Each value is held as its sort key, Utf8 marked as its type (pgtypes::mark): the family, the
//! network bits (the address masked to its length), the length and the whole address, so that
//! text order is network_cmp's order (family first, then the network part over the shorter
//! length, then the length, then the whole address). Sorting, grouping, min and max, segment
//! bounds and the leaves' comparisons then agree with DataFusion's own on the text. inet_out's
//! text would not: `1.2.3.0/24` sorts before `1.2.3.4` there, after it as text. The cost is that
//! every way out (pgtypes::for_fields, array_out, casts to text, the leaves) writes the text
//! again from the key.

use std::sync::Arc;

use bytes::BytesMut;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, BooleanBuilder, Int32Array, Int64Builder, StringArray,
    StringBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int32Type, Int64Type};
use datafusion::common::{DFSchema, DataFusionError, Result as DfResult, ScalarValue};
use datafusion::logical_expr::expr::{Cast, ScalarFunction, TryCast};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ExprSchemable, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::BinaryOperator;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type};

use crate::server::Refusal;
use crate::types::PgType;

type BoxError = Box<dyn std::error::Error + Sync + Send>;

/// Postgres's inet struct: the family, the mask length and the address (4 bytes of an IPv4's
/// used).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Inet {
    pub v6: bool,
    pub bits: u8,
    pub addr: [u8; 16],
}

impl Inet {
    /// ip_addrsize.
    pub fn size(&self) -> usize {
        if self.v6 { 16 } else { 4 }
    }

    /// ip_maxbits.
    pub fn max_bits(&self) -> u8 {
        if self.v6 { 128 } else { 32 }
    }

    pub fn bytes(&self) -> &[u8] {
        &self.addr[..self.size()]
    }

    /// The address with the bits past the mask length zeroed (cidr_set_masklen_internal's).
    pub fn masked(&self, bits: u8) -> Inet {
        let mut out = Inet {
            v6: self.v6,
            bits,
            addr: [0; 16],
        };
        let whole = usize::from(bits / 8);
        out.addr[..whole].copy_from_slice(&self.addr[..whole]);
        if !bits.is_multiple_of(8) {
            out.addr[whole] = self.addr[whole] & !(0xffu8 >> (bits % 8));
        }
        out
    }

    /// The sort key strata holds: `4` or `6`, the masked address in hex, the length as three
    /// digits, the whole address in hex. Hex digits order as the bytes do, and the family decides
    /// before the widths differ.
    pub fn key(&self) -> String {
        let mut key = String::with_capacity(1 + 2 * 2 * self.size() + 3);
        key.push(if self.v6 { '6' } else { '4' });
        for b in self.masked(self.bits).bytes() {
            key.push_str(&format!("{b:02x}"));
        }
        key.push_str(&format!("{:03}", self.bits));
        for b in self.bytes() {
            key.push_str(&format!("{b:02x}"));
        }
        key
    }

    /// The value of a key (key).
    pub fn of_key(key: &str) -> Result<Inet, Refusal> {
        let bad = || Refusal::new("XX000", format!("\"{key}\" is not an inet key"));
        let (v6, size) = match key.as_bytes().first() {
            Some(b'4') => (false, 4),
            Some(b'6') => (true, 16),
            _ => return Err(bad()),
        };
        if key.len() != 1 + 4 * size + 3 || !key.is_ascii() {
            return Err(bad());
        }
        let at = 1 + 2 * size;
        let bits: u8 = key[at..at + 3].parse().map_err(|_| bad())?;
        let mut addr = [0; 16];
        for (i, byte) in addr[..size].iter_mut().enumerate() {
            let hex = &key[at + 3 + 2 * i..at + 5 + 2 * i];
            *byte = u8::from_str_radix(hex, 16).map_err(|_| bad())?;
        }
        Ok(Inet { v6, bits, addr })
    }
}

fn type_name(cidr: bool) -> &'static str {
    if cidr { "cidr" } else { "inet" }
}

// ---------------------------------------------------------------------------------------------
// Input: inet_net_pton.c

/// network_in: inet_in, or cidr_in with `cidr`, of `text`; refused as Postgres refuses it.
pub fn parse(text: &str, cidr: bool) -> Result<Inet, Refusal> {
    let syntax = || {
        Refusal::new(
            "22P02",
            format!(
                "invalid input syntax for type {}: \"{text}\"",
                type_name(cidr)
            ),
        )
        .literal(text)
    };
    let src = text.as_bytes();
    let v6 = src.contains(&b':');
    let mut addr = [0u8; 16];
    let bits = match (v6, cidr) {
        (true, _) => cidr_pton_ipv6(src, &mut addr),
        (false, false) => net_pton_ipv4(src, &mut addr),
        (false, true) => cidr_pton_ipv4(src, &mut addr),
    }
    .ok_or_else(syntax)?;
    let value = Inet { v6, bits, addr };
    if bits > value.max_bits() {
        return Err(syntax());
    }
    if cidr && !address_ok(&value) {
        return Err(
            Refusal::new("22P02", format!("invalid cidr value: \"{text}\""))
                .detail("Value has bits set to right of mask.")
                .literal(text),
        );
    }
    Ok(value)
}

/// addressOK: no bits set past the mask length.
fn address_ok(value: &Inet) -> bool {
    value.masked(value.bits) == *value
}

/// inet_cidr_pton_ipv4 (cidr_in's): hex octets (`0x0a0b`), decimal ones (`10.1`), the length
/// given or imputed from the class of the first octet, the octets the length covers zeroed.
fn cidr_pton_ipv4(src: &[u8], dst: &mut [u8; 16]) -> Option<u8> {
    let at = |i: usize| src.get(i).copied().unwrap_or(0);
    let mut size = 4usize;
    let mut n = 0usize; // octets written
    let mut i = 0usize;
    let mut ch = at(i);
    i += 1;
    if ch == b'0' && matches!(at(i), b'x' | b'X') && at(i + 1).is_ascii_hexdigit() {
        // Hexadecimal: a string of nybbles.
        let mut dirty = 0;
        let mut tmp = 0u8;
        i += 1;
        loop {
            ch = at(i);
            i += 1;
            if ch == 0 || !ch.is_ascii_hexdigit() {
                break;
            }
            let nybble = (ch as char).to_digit(16).expect("a hex digit") as u8;
            tmp = if dirty == 0 {
                nybble
            } else {
                (tmp << 4) | nybble
            };
            dirty += 1;
            if dirty == 2 {
                if size == 0 {
                    return None;
                }
                size -= 1;
                dst[n] = tmp;
                n += 1;
                dirty = 0;
            }
        }
        if dirty != 0 {
            if size == 0 {
                return None;
            }
            size -= 1;
            dst[n] = tmp << 4;
            n += 1;
        }
    } else if ch.is_ascii_digit() {
        // Decimal: a dotted string of digits.
        loop {
            let mut tmp = 0u32;
            loop {
                tmp = tmp * 10 + u32::from(ch - b'0');
                if tmp > 255 {
                    return None;
                }
                ch = at(i);
                i += 1;
                if ch == 0 || !ch.is_ascii_digit() {
                    break;
                }
            }
            if size == 0 {
                return None;
            }
            size -= 1;
            dst[n] = tmp as u8;
            n += 1;
            if ch == 0 || ch == b'/' {
                break;
            }
            if ch != b'.' {
                return None;
            }
            ch = at(i);
            i += 1;
            if !ch.is_ascii_digit() {
                return None;
            }
        }
    } else {
        return None;
    }
    let mut bits: Option<u32> = None;
    if ch == b'/' && at(i).is_ascii_digit() && n > 0 {
        // A length; nothing may follow it.
        ch = at(i);
        i += 1;
        let mut b = 0u32;
        loop {
            b = b.saturating_mul(10).saturating_add(u32::from(ch - b'0'));
            ch = at(i);
            i += 1;
            if ch == 0 || !ch.is_ascii_digit() {
                break;
            }
        }
        if ch != 0 || b > 32 {
            return None;
        }
        bits = Some(b);
    }
    if ch != 0 || i < src.len() || n == 0 {
        return None;
    }
    let bits = match bits {
        Some(bits) => bits,
        None => {
            let first = dst[0];
            let mut bits = match first {
                240.. => 32,
                224.. => 8,
                192.. => 24,
                128.. => 16,
                _ => 8,
            };
            // Widened to the octets given.
            bits = bits.max(8 * n as u32);
            // A class D address with nothing more given.
            if bits == 8 && first == 224 {
                bits = 4;
            }
            bits
        }
    };
    // The network extended to the length, which it is already: dst starts zeroed.
    if bits as usize > 8 * (n + size) {
        return None;
    }
    Some(bits as u8)
}

/// inet_net_pton_ipv4 (inet_in's): decimal octets, the length after a `/`; without one all four
/// octets, then /32. A length past the octets given is refused.
fn net_pton_ipv4(src: &[u8], dst: &mut [u8; 16]) -> Option<u8> {
    let at = |i: usize| src.get(i).copied().unwrap_or(0);
    let mut size = 4usize;
    let mut n = 0usize;
    let mut i = 0usize;
    let mut ch;
    loop {
        ch = at(i);
        i += 1;
        if !ch.is_ascii_digit() {
            break;
        }
        let mut tmp = 0u32;
        loop {
            tmp = tmp * 10 + u32::from(ch - b'0');
            if tmp > 255 {
                return None;
            }
            ch = at(i);
            i += 1;
            if ch == 0 || !ch.is_ascii_digit() {
                break;
            }
        }
        if size == 0 {
            return None;
        }
        size -= 1;
        dst[n] = tmp as u8;
        n += 1;
        if ch == 0 || ch == b'/' {
            break;
        }
        if ch != b'.' {
            return None;
        }
    }
    let mut bits: Option<u32> = None;
    if ch == b'/' && at(i).is_ascii_digit() && n > 0 {
        ch = at(i);
        i += 1;
        let mut b = 0u32;
        loop {
            b = b.saturating_mul(10).saturating_add(u32::from(ch - b'0'));
            ch = at(i);
            i += 1;
            if ch == 0 || !ch.is_ascii_digit() {
                break;
            }
        }
        if ch != 0 || b > 32 {
            return None;
        }
        bits = Some(b);
    }
    // A NUL inside the text ends a C string there: nothing past it is read.
    if ch != 0 || i < src.len() {
        return None;
    }
    let bits = match bits {
        Some(bits) => bits,
        None if n == 4 => 32,
        None => return None,
    };
    if n == 0 || (bits / 8) as usize > n {
        return None;
    }
    Some(bits as u8)
}

/// getbits: a length of no leading zeros, at most 128.
fn getbits(src: &[u8]) -> Option<u32> {
    let mut val = 0u32;
    for (n, &ch) in src.iter().enumerate() {
        if !ch.is_ascii_digit() {
            return None;
        }
        if n != 0 && val == 0 {
            return None;
        }
        val = val * 10 + u32::from(ch - b'0');
        if val > 128 {
            return None;
        }
    }
    (!src.is_empty()).then_some(val)
}

/// getv4: an embedded IPv4 address's four octets (no leading zeros), its length after a `/`.
fn getv4(src: &[u8], dst: &mut [u8], bits: &mut Option<u32>) -> bool {
    let mut n = 0usize; // digits of the octet
    let mut val = 0u32;
    let mut written = 0usize;
    for (i, &ch) in src.iter().enumerate() {
        if ch.is_ascii_digit() {
            if n != 0 && val == 0 {
                return false;
            }
            n += 1;
            val = val * 10 + u32::from(ch - b'0');
            if val > 255 {
                return false;
            }
            continue;
        }
        if ch == b'.' || ch == b'/' {
            if written > 3 {
                return false;
            }
            dst[written] = val as u8;
            written += 1;
            if ch == b'/' {
                match getbits(&src[i + 1..]) {
                    Some(b) => {
                        *bits = Some(b);
                        return true;
                    }
                    None => return false,
                }
            }
            val = 0;
            n = 0;
            continue;
        }
        return false;
    }
    if n == 0 || written > 3 {
        return false;
    }
    dst[written] = val as u8;
    true
}

/// inet_cidr_pton_ipv6: groups of up to four hex digits, one `::`, an embedded IPv4 address at
/// the end, the length after a `/`, 128 without one.
fn cidr_pton_ipv6(src: &[u8], dst: &mut [u8; 16]) -> Option<u8> {
    let mut tmp = [0u8; 16];
    let mut tp = 0usize;
    let mut colonp: Option<usize> = None;
    let mut i = 0usize;
    if src.first() == Some(&b':') {
        if src.get(1) != Some(&b':') {
            return None;
        }
        i = 1;
    }
    let mut curtok = i;
    let mut saw_xdigit = false;
    let mut val = 0u32;
    let mut digits = 0;
    let mut bits: Option<u32> = None;
    while i < src.len() {
        let ch = src[i];
        i += 1;
        if let Some(d) = (ch as char).to_digit(16).filter(|_| ch.is_ascii()) {
            val = (val << 4) | d;
            digits += 1;
            if digits > 4 {
                return None;
            }
            saw_xdigit = true;
            continue;
        }
        if ch == b':' {
            curtok = i;
            if !saw_xdigit {
                if colonp.is_some() {
                    return None;
                }
                colonp = Some(tp);
                continue;
            } else if i == src.len() {
                return None;
            }
            if tp + 2 > 16 {
                return None;
            }
            tmp[tp] = (val >> 8) as u8;
            tmp[tp + 1] = val as u8;
            tp += 2;
            saw_xdigit = false;
            digits = 0;
            val = 0;
            continue;
        }
        if ch == b'.' && tp + 4 <= 16 && getv4(&src[curtok..], &mut tmp[tp..tp + 4], &mut bits) {
            tp += 4;
            saw_xdigit = false;
            break;
        }
        if ch == b'/'
            && let Some(b) = getbits(&src[i..])
        {
            bits = Some(b);
            break;
        }
        return None;
    }
    if saw_xdigit {
        if tp + 2 > 16 {
            return None;
        }
        tmp[tp] = (val >> 8) as u8;
        tmp[tp + 1] = val as u8;
        tp += 2;
    }
    if let Some(colon) = colonp {
        // The groups after `::` moved to the end.
        if tp == 16 {
            return None;
        }
        let n = tp - colon;
        for k in 1..=n {
            tmp[16 - k] = tmp[colon + n - k];
            tmp[colon + n - k] = 0;
        }
        tp = 16;
    }
    if tp != 16 {
        return None;
    }
    dst.copy_from_slice(&tmp);
    Some(bits.unwrap_or(128) as u8)
}

// ---------------------------------------------------------------------------------------------
// Output: inet_net_ntop.c and inet_cidr_ntop.c

/// pg_inet_net_ntop: all four octets of an IPv4 address, an IPv6 one with its longest run of
/// zero groups as `::` and an embedded IPv4 address where Postgres writes one; `/bits` unless
/// `bits` is the family's whole width (or None, which is that).
fn net_ntop(value: &Inet, bits: Option<u8>) -> String {
    let mut out = String::new();
    if !value.v6 {
        let a = value.bytes();
        out = format!("{}.{}.{}.{}", a[0], a[1], a[2], a[3]);
        if let Some(b) = bits.filter(|&b| b != 32) {
            out.push_str(&format!("/{b}"));
        }
        return out;
    }
    let src = value.bytes();
    let words: Vec<u32> = (0..8)
        .map(|i| u32::from(src[2 * i]) << 8 | u32::from(src[2 * i + 1]))
        .collect();
    let (mut best_base, mut best_len) = (None::<usize>, 0);
    let (mut cur_base, mut cur_len) = (None::<usize>, 0);
    for (i, &w) in words.iter().enumerate() {
        if w == 0 {
            match cur_base {
                None => (cur_base, cur_len) = (Some(i), 1),
                Some(_) => cur_len += 1,
            }
        } else if cur_base.is_some() {
            if best_base.is_none() || cur_len > best_len {
                (best_base, best_len) = (cur_base, cur_len);
            }
            cur_base = None;
        }
    }
    if cur_base.is_some() && (best_base.is_none() || cur_len > best_len) {
        (best_base, best_len) = (cur_base, cur_len);
    }
    if best_base.is_some() && best_len < 2 {
        best_base = None;
    }
    let mut i = 0;
    while i < 8 {
        if let Some(base) = best_base
            && i >= base
            && i < base + best_len
        {
            if i == base {
                out.push(':');
            }
            i += 1;
            continue;
        }
        if i != 0 {
            out.push(':');
        }
        if i == 6
            && best_base == Some(0)
            && (best_len == 6
                || (best_len == 7 && words[7] != 0x0001)
                || (best_len == 5 && words[5] == 0xffff))
        {
            out.push_str(&format!("{}.{}.{}.{}", src[12], src[13], src[14], src[15]));
            break;
        }
        out.push_str(&format!("{:x}", words[i]));
        i += 1;
    }
    if let Some(base) = best_base
        && base + best_len == 8
    {
        out.push(':');
    }
    if let Some(b) = bits.filter(|&b| b != 128) {
        out.push_str(&format!("/{b}"));
    }
    out
}

/// inet_out, and cidr_out (`/n` always).
pub fn out(value: &Inet, cidr: bool) -> String {
    let mut text = net_ntop(value, Some(value.bits));
    if cidr && !text.contains('/') {
        text.push_str(&format!("/{}", value.bits));
    }
    text
}

/// network_show, the casts to text: the whole address and `/n` always.
pub fn show(value: &Inet) -> String {
    format!("{}/{}", net_ntop(value, None), value.bits)
}

// ---------------------------------------------------------------------------------------------
// Keys as strata holds them

/// inet_in's or cidr_in's reading of `text`, as strata holds it.
pub fn canonical(text: &str, cidr: bool) -> Result<String, Refusal> {
    parse(text, cidr).map(|v| v.key())
}

/// inet_out's or cidr_out's text of a key.
pub fn text(key: &str, cidr: bool) -> Result<String, Refusal> {
    Inet::of_key(key).map(|v| out(&v, cidr))
}

/// network_show's text of a key, a cast to text's.
pub fn show_key(key: &str) -> Result<String, Refusal> {
    Inet::of_key(key).map(|v| show(&v))
}

/// inet_to_cidr: a key with the bits past its length zeroed.
pub fn to_cidr(key: &str) -> Result<String, Refusal> {
    Inet::of_key(key).map(|v| v.masked(v.bits).key())
}

/// Each key of `array`, of any dimensions, through `f`; NULLs stay NULL.
pub fn map_keys(
    array: &ArrayRef,
    f: impl Fn(&str) -> Result<String, Refusal>,
) -> DfResult<ArrayRef> {
    crate::multidim::map_elements(array, &|values| {
        let text = cast(values, &DataType::Utf8)?;
        let out = (text.as_string::<i32>().iter())
            .map(|v| v.map(&f).transpose())
            .collect::<Result<StringArray, _>>()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(std::sync::Arc::new(out) as ArrayRef)
    })
}

/// `array`'s keys, of any dimensions, as inet_out or cidr_out writes them.
pub fn texts(array: &ArrayRef, cidr: bool) -> DfResult<ArrayRef> {
    map_keys(array, |k| text(k, cidr))
}

/// `array`'s keys, of any dimensions, as their casts to text write them (network_show).
pub fn shows(array: &ArrayRef) -> DfResult<ArrayRef> {
    map_keys(array, show_key)
}

// ---------------------------------------------------------------------------------------------
// Binary: network_send and network_recv

/// network_send of a key: the family (PGSQL_AF_INET 2, PGSQL_AF_INET6 3), the length, whether it
/// is a cidr, the address's size, the address.
pub fn send(key: &str, cidr: bool) -> Result<Vec<u8>, Refusal> {
    let v = Inet::of_key(key)?;
    let mut out = vec![
        if v.v6 { 3 } else { 2 },
        v.bits,
        u8::from(cidr),
        v.size() as u8,
    ];
    out.extend_from_slice(v.bytes());
    Ok(out)
}

/// network_recv of `raw`, as strata holds it. Postgres reads a byte at a time: too few are
/// pq_getmsgbyte's `no data left in message`; bytes left over its callers refuse (22P03 here).
pub fn recv(raw: &[u8], cidr: bool) -> Result<String, Refusal> {
    let name = type_name(cidr);
    let byte = |i: usize| {
        raw.get(i)
            .copied()
            .ok_or_else(|| Refusal::new("08P01", "no data left in message"))
    };
    let v6 = match byte(0)? {
        2 => false,
        3 => true,
        _ => {
            return Err(Refusal::new(
                "22P03",
                format!("invalid address family in external \"{name}\" value"),
            ));
        }
    };
    let bits = byte(1)?;
    let max = if v6 { 128 } else { 32 };
    if bits > max {
        return Err(Refusal::new(
            "22P03",
            format!("invalid bits in external \"{name}\" value"),
        ));
    }
    byte(2)?;
    let size = usize::from(byte(3)?);
    if size != if v6 { 16 } else { 4 } {
        return Err(Refusal::new(
            "22P03",
            format!("invalid length in external \"{name}\" value"),
        ));
    }
    let mut addr = [0u8; 16];
    for (i, b) in addr[..size].iter_mut().enumerate() {
        *b = byte(4 + i)?;
    }
    let value = Inet { v6, bits, addr };
    if cidr && !address_ok(&value) {
        return Err(Refusal::new("22P03", "invalid external \"cidr\" value")
            .detail("Value has bits set to right of mask."));
    }
    if raw.len() > 4 + size {
        return Err(Refusal::new("22P03", "incorrect binary data format"));
    }
    Ok(value.key())
}

/// An inet or cidr as strata's key (recv), for the leaves' rows.
#[derive(Debug)]
pub struct InetKey(pub String);

impl<'a> FromSql<'a> for InetKey {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
        Ok(Self(recv(raw, *ty == Type::CIDR)?))
    }

    fn accepts(ty: &Type) -> bool {
        [Type::INET, Type::CIDR].contains(ty)
    }
}

/// A key as network_send writes it, for the leaves.
#[derive(Debug)]
pub struct InetCell<'a>(pub &'a str);

impl ToSql for InetCell<'_> {
    fn to_sql(&self, ty: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        out.extend_from_slice(&send(self.0, *ty == Type::CIDR)?);
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        [Type::INET, Type::CIDR].contains(ty)
    }

    tokio_postgres::types::to_sql_checked!();
}

// ---------------------------------------------------------------------------------------------
// Operators: network.c's

/// network.c's operators of keys: network_sub (`<<`), network_subeq (`<<=`), network_sup (`>>`),
/// network_supeq (`>>=`), network_overlap (`&&`), inetand, inetor, inetpl (`+`, either order),
/// inetmi_int8 and inetmi (`-`). `~`, inetnot, is macaddr.rs's strata_bitwise_not.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Op {
    Sub,
    SubEq,
    Sup,
    SupEq,
    Overlap,
    And,
    Or,
    Plus,
    MinusInt,
    Minus,
}

impl Op {
    fn name(self) -> &'static str {
        match self {
            Op::Sub => "strata_network_sub",
            Op::SubEq => "strata_network_subeq",
            Op::Sup => "strata_network_sup",
            Op::SupEq => "strata_network_supeq",
            Op::Overlap => "strata_network_overlap",
            Op::And => "strata_inetand",
            Op::Or => "strata_inetor",
            Op::Plus => "strata_inetpl",
            Op::MinusInt => "strata_inetmi_int8",
            Op::Minus => "strata_inetmi",
        }
    }

    /// The operator Postgres writes, for refusals and the leaves.
    fn symbol(self) -> &'static str {
        match self {
            Op::Sub => "<<",
            Op::SubEq => "<<=",
            Op::Sup => ">>",
            Op::SupEq => ">>=",
            Op::Overlap => "&&",
            Op::And => "&",
            Op::Or => "|",
            Op::Plus => "+",
            Op::MinusInt | Op::Minus => "-",
        }
    }

    const ALL: [Op; 10] = [
        Op::Sub,
        Op::SubEq,
        Op::Sup,
        Op::SupEq,
        Op::Overlap,
        Op::And,
        Op::Or,
        Op::Plus,
        Op::MinusInt,
        Op::Minus,
    ];

    fn udf(self) -> ScalarUDF {
        ScalarUDF::new_from_impl(NetFn {
            op: self,
            signature: Signature::any(2, Volatility::Immutable),
        })
    }

    fn call(self, args: Vec<Expr>) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(self.udf()), args))
    }
}

fn out_of_range() -> Refusal {
    Refusal::new("22003", "result is out of range")
}

/// bitncmp(a, b, bits) == 0: the first `bits` bits alike.
fn same_bits(a: &Inet, b: &Inet, bits: u8) -> bool {
    a.masked(bits).addr == b.masked(bits).addr
}

/// The inclusion operators, false across families.
fn includes(op: Op, a: &Inet, b: &Inet) -> bool {
    a.v6 == b.v6
        && match op {
            Op::Sub => a.bits > b.bits && same_bits(a, b, b.bits),
            Op::SubEq => a.bits >= b.bits && same_bits(a, b, b.bits),
            Op::Sup => a.bits < b.bits && same_bits(a, b, a.bits),
            Op::SupEq => a.bits <= b.bits && same_bits(a, b, a.bits),
            _ => same_bits(a, b, a.bits.min(b.bits)),
        }
}

/// inetand and inetor: the bytes of each, the longer length.
fn bitwise(op: Op, a: &Inet, b: &Inet) -> Result<Inet, Refusal> {
    if a.v6 != b.v6 {
        let verb = if op == Op::And { "AND" } else { "OR" };
        return Err(Refusal::new(
            "22023",
            format!("cannot {verb} inet values of different sizes"),
        ));
    }
    let mut out = *a;
    for (o, b) in out.addr.iter_mut().zip(b.addr) {
        *o = if op == Op::And { *o & b } else { *o | b };
    }
    out.bits = a.bits.max(b.bits);
    Ok(out)
}

/// inetnot of a key: the bytes inverted, the length kept.
pub fn not(key: &str) -> Result<String, Refusal> {
    let mut v = Inet::of_key(key)?;
    let size = v.size();
    v.addr[..size].iter_mut().for_each(|b| *b = !*b);
    Ok(v.key())
}

/// internal_inetpl: `addend` added a byte at a time from the right, its sign carried.
fn plus(v: &Inet, mut addend: i64) -> Result<Inet, Refusal> {
    let mut out = *v;
    let mut carry: i64 = 0;
    for nb in (0..v.size()).rev() {
        carry += i64::from(v.addr[nb]) + (addend & 0xff);
        out.addr[nb] = (carry & 0xff) as u8;
        carry >>= 8;
        addend &= !0xff;
        addend /= 0x100;
    }
    // Both zero of an addend >= 0, -1 and 1 of one < 0; anything else overflowed.
    if !((addend == 0 && carry == 0) || (addend == -1 && carry == 1)) {
        return Err(out_of_range());
    }
    Ok(out)
}

/// inetmi: a - b as two's complement a byte at a time, refused past int8's range.
fn minus(a: &Inet, b: &Inet) -> Result<i64, Refusal> {
    if a.v6 != b.v6 {
        return Err(Refusal::new(
            "22023",
            "cannot subtract inet values of different sizes",
        ));
    }
    let mut res: i64 = 0;
    let mut carry: i32 = 1;
    let mut byte = 0;
    for nb in (0..a.size()).rev() {
        carry += i32::from(a.addr[nb]) + i32::from(!b.addr[nb]);
        let lobyte = carry & 0xff;
        if byte < 8 {
            res |= i64::from(lobyte) << (byte * 8);
        } else if (res < 0 && lobyte != 0xff) || (res >= 0 && lobyte != 0) {
            // The bytes past int8's must be its sign's.
            return Err(out_of_range());
        }
        carry >>= 8;
        byte += 1;
    }
    // An IPv4's difference, narrower than int8, sign-extended.
    if carry == 0 && byte < 8 {
        res |= -1i64 << (byte * 8);
    }
    Ok(res)
}

/// Registers the operators' functions, their planner, and network.c's functions.
pub fn install(ctx: &SessionContext) -> anyhow::Result<()> {
    use datafusion::execution::FunctionRegistry;
    for op in Op::ALL {
        ctx.register_udf(op.udf());
    }
    for fun in Fun::ALL {
        ctx.register_udf(fun.udf());
    }
    ctx.state_ref()
        .write()
        .register_expr_planner(Arc::new(Operators))?;
    Ok(())
}

/// What the leaves are sent for each operator's function: Postgres's operator.
pub fn leaf_operator_symbol(name: &str) -> Option<&'static str> {
    Op::ALL
        .into_iter()
        .find(|op| op.name() == name)
        .map(Op::symbol)
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct NetFn {
    op: Op,
    signature: Signature,
}

impl ScalarUDFImpl for NetFn {
    fn name(&self) -> &str {
        self.op.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        datafusion::common::internal_err!("return_field_from_args is used instead")
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(Arc::new(match self.op {
            Op::Sub | Op::SubEq | Op::Sup | Op::SupEq | Op::Overlap => {
                Field::new(self.name(), DataType::Boolean, true)
            }
            Op::Minus => Field::new(self.name(), DataType::Int64, true),
            Op::And | Op::Or | Op::Plus | Op::MinusInt => PgType::Inet.field(self.name(), true),
        }))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let keys = cast(&arrays[0], &DataType::Utf8)?;
        let keys = keys.as_string::<i32>();
        let key = |row: usize| Inet::of_key(keys.value(row)).map_err(refusal);
        let output: ArrayRef = match self.op {
            Op::Plus | Op::MinusInt => {
                let addends = cast(&arrays[1], &DataType::Int64)?;
                let addends = addends.as_primitive::<Int64Type>();
                let mut out = StringBuilder::with_capacity(rows, rows * 68);
                for row in 0..rows {
                    if keys.is_null(row) || addends.is_null(row) {
                        out.append_null();
                        continue;
                    }
                    let addend = addends.value(row);
                    // inetmi_int8 is inetpl of -addend, which C wraps at int8's minimum.
                    let addend = match self.op {
                        Op::MinusInt => addend.wrapping_neg(),
                        _ => addend,
                    };
                    out.append_value(plus(&key(row)?, addend).map_err(refusal)?.key());
                }
                Arc::new(out.finish())
            }
            op => {
                let others = cast(&arrays[1], &DataType::Utf8)?;
                let others = others.as_string::<i32>();
                let other = |row: usize| Inet::of_key(others.value(row)).map_err(refusal);
                let valid = |row: usize| keys.is_valid(row) && others.is_valid(row);
                match op {
                    Op::Minus => {
                        let mut out = Int64Builder::with_capacity(rows);
                        for row in 0..rows {
                            match valid(row) {
                                true => out.append_value(
                                    minus(&key(row)?, &other(row)?).map_err(refusal)?,
                                ),
                                false => out.append_null(),
                            }
                        }
                        Arc::new(out.finish())
                    }
                    Op::And | Op::Or => {
                        let mut out = StringBuilder::with_capacity(rows, rows * 68);
                        for row in 0..rows {
                            match valid(row) {
                                true => out.append_value(
                                    bitwise(op, &key(row)?, &other(row)?)
                                        .map_err(refusal)?
                                        .key(),
                                ),
                                false => out.append_null(),
                            }
                        }
                        Arc::new(out.finish())
                    }
                    _ => {
                        let mut out = BooleanBuilder::with_capacity(rows);
                        for row in 0..rows {
                            match valid(row) {
                                true => out.append_value(includes(op, &key(row)?, &other(row)?)),
                                false => out.append_null(),
                            }
                        }
                        Arc::new(out.finish())
                    }
                }
            }
        };
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// An operand of a network's operator, as Postgres's operator resolution reads it.
#[derive(Clone, Copy, PartialEq)]
enum Side {
    Network,
    Integer,
    Unknown,
    Other,
}

/// `<<`, `<<=`, `>>`, `>>=`, `&&`, `&`, `|`, `+` and `-` with an inet or cidr operand. An unknown
/// is an inet, but `+`'s is int8 (the one `+` an inet has), and int2 and int4 widen to int8. Of
/// other operands, Postgres's refusal.
#[derive(Debug)]
struct Operators;

impl ExprPlanner for Operators {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> DfResult<PlannerResult<RawBinaryExpr>> {
        let op = match &expr.op {
            BinaryOperator::PGBitwiseShiftLeft => Op::Sub,
            BinaryOperator::PGBitwiseShiftRight => Op::Sup,
            BinaryOperator::Custom(s) if s == "<<=" => Op::SubEq,
            BinaryOperator::Custom(s) if s == ">>=" => Op::SupEq,
            BinaryOperator::PGOverlap => Op::Overlap,
            BinaryOperator::BitwiseAnd => Op::And,
            BinaryOperator::BitwiseOr => Op::Or,
            BinaryOperator::Plus => Op::Plus,
            BinaryOperator::Minus => Op::Minus,
            _ => return Ok(PlannerResult::Original(expr)),
        };
        let side = |e: &Expr| {
            let field = match e {
                Expr::Placeholder(p) if p.field.is_none() => return Side::Unknown,
                Expr::Literal(ScalarValue::Utf8(_) | ScalarValue::Null, None) => {
                    return Side::Unknown;
                }
                // A cast's field is its operand's, without the mark of its type
                // (cast_output_field).
                Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => {
                    field.clone()
                }
                e => match e.unnamed_field(schema) {
                    Ok(field) => field,
                    Err(_) => return Side::Other,
                },
            };
            match field.data_type() {
                _ if crate::pgtypes::is_network(&field) => Side::Network,
                DataType::Int16 | DataType::Int32 | DataType::Int64 => Side::Integer,
                _ => Side::Other,
            }
        };
        let (l, r) = (side(&expr.left), side(&expr.right));
        if l != Side::Network && r != Side::Network {
            return Ok(PlannerResult::Original(expr));
        }
        let refused = || {
            Err(crate::resolution::no_such_operator_named(
                &expr.left,
                op.symbol(),
                &expr.right,
                schema,
            ))
        };
        // Marked as an inet where its field is not, as the function reads it.
        let marked = |e: Expr| match e
            .unnamed_field(schema)
            .is_ok_and(|f| crate::pgtypes::is_network(&f))
        {
            true => e,
            false => crate::pgtypes::typed(e, "inet"),
        };
        let inet = |e: Expr, side: Side| match side {
            Side::Network => marked(e),
            _ => marked(Expr::Cast(Cast {
                expr: Box::new(e),
                field: Arc::new(PgType::Inet.field("", true)),
            })),
        };
        let int8 = |e: Expr| Expr::Cast(Cast::new(Box::new(e), DataType::Int64));
        let (left, right) = (expr.left.clone(), expr.right.clone());
        use Side::*;
        let planned = match (op, l, r) {
            (Op::Plus, Network, Integer | Unknown) => {
                Op::Plus.call(vec![inet(left, l), int8(right)])
            }
            (Op::Plus, Integer | Unknown, Network) => {
                Op::Plus.call(vec![inet(right, r), int8(left)])
            }
            (Op::Plus, ..) => return refused(),
            (Op::Minus, Network, Integer) => Op::MinusInt.call(vec![inet(left, l), int8(right)]),
            (
                Op::Minus
                | Op::Sub
                | Op::SubEq
                | Op::Sup
                | Op::SupEq
                | Op::Overlap
                | Op::And
                | Op::Or,
                Network | Unknown,
                Network | Unknown,
            ) => op.call(vec![inet(left, l), inet(right, r)]),
            _ => return refused(),
        };
        Ok(PlannerResult::Planned(planned))
    }
}

// ---------------------------------------------------------------------------------------------
// Functions: network.c's

/// network_host: the whole address, no length.
fn host(value: &Inet) -> String {
    net_ntop(value, None)
}

/// pg_inet_cidr_ntop, cidr's abbrev: an IPv4 network's octets as far as its length reaches, an
/// IPv6 one's words as far as it needs, `/n` always.
fn cidr_abbrev(value: &Inet) -> String {
    let bits = usize::from(value.bits);
    let src = value.bytes();
    if !value.v6 {
        let mut out = String::new();
        if bits == 0 {
            out.push('0');
        }
        for (b, byte) in src.iter().enumerate().take(bits / 8) {
            if b > 0 {
                out.push('.');
            }
            out.push_str(&byte.to_string());
        }
        if bits % 8 > 0 {
            if !out.is_empty() {
                out.push('.');
            }
            // pg_inet_cidr_ntop masks this byte; a cidr's bits past its length are zero already.
            out.push_str(&src[bits / 8].to_string());
        }
        return format!("{out}/{bits}");
    }
    let mut out = String::new();
    if bits == 0 {
        out.push_str("::");
    } else {
        let masked = value.masked(value.bits);
        let s = masked.bytes();
        let mut words = bits.div_ceil(16);
        if words == 1 {
            words = 2;
        }
        let (mut zero_s, mut zero_l, mut tmp_s, mut tmp_l) = (0, 0, 0, 0);
        for i in (0..words * 2).step_by(2) {
            if s[i] | s[i + 1] == 0 {
                if tmp_l == 0 {
                    tmp_s = i / 2;
                }
                tmp_l += 1;
            } else if tmp_l != 0 && zero_l < tmp_l {
                (zero_s, zero_l, tmp_l) = (tmp_s, tmp_l, 0);
            }
        }
        if tmp_l != 0 && zero_l < tmp_l {
            (zero_s, zero_l) = (tmp_s, tmp_l);
        }
        let is_ipv4 = zero_l != words
            && zero_s == 0
            && (zero_l == 6
                || (zero_l == 5 && s[10] == 0xff && s[11] == 0xff)
                || (zero_l == 7 && s[14] != 0 && s[15] != 1));
        let mut at = 0;
        for p in 0..words {
            if zero_l != 0 && p >= zero_s && p < zero_s + zero_l {
                if p == zero_s {
                    out.push(':');
                }
                if p == words - 1 {
                    out.push(':');
                }
                at += 2;
                continue;
            }
            if is_ipv4 && p > 5 {
                out.push(if p == 6 { ':' } else { '.' });
                out.push_str(&s[at].to_string());
                at += 1;
                if p != 7 || bits > 120 {
                    out.push('.');
                    out.push_str(&s[at].to_string());
                    at += 1;
                }
            } else {
                if !out.is_empty() {
                    out.push(':');
                }
                out.push_str(&format!(
                    "{:x}",
                    u32::from(s[at]) * 256 + u32::from(s[at + 1])
                ));
                at += 2;
            }
        }
    }
    format!("{out}/{bits}")
}

/// The netmask of `value`'s length: its bits set, the rest clear (network_netmask's).
fn mask(value: &Inet) -> [u8; 16] {
    let mut all = *value;
    all.addr = [0xff; 16];
    all.masked(value.bits).addr
}

/// bitncommon: how many leading bits of the first `n` the two have alike.
fn common_bits(a: &Inet, b: &Inet, n: u8) -> u8 {
    (0..n).find(|&i| !same_bits(a, b, i + 1)).unwrap_or(n)
}

/// The functions of network.c Postgres names inet's and cidr's, by those names; function
/// resolution (procs.rs) casts their arguments to the parameters' types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Fun {
    Abbrev,
    Broadcast,
    Family,
    Host,
    Hostmask,
    InetMerge,
    InetSameFamily,
    Masklen,
    Netmask,
    Network,
    SetMasklen,
}

impl Fun {
    const ALL: [Fun; 11] = [
        Fun::Abbrev,
        Fun::Broadcast,
        Fun::Family,
        Fun::Host,
        Fun::Hostmask,
        Fun::InetMerge,
        Fun::InetSameFamily,
        Fun::Masklen,
        Fun::Netmask,
        Fun::Network,
        Fun::SetMasklen,
    ];

    fn name(self) -> &'static str {
        match self {
            Fun::Abbrev => "abbrev",
            Fun::Broadcast => "broadcast",
            Fun::Family => "family",
            Fun::Host => "host",
            Fun::Hostmask => "hostmask",
            Fun::InetMerge => "inet_merge",
            Fun::InetSameFamily => "inet_same_family",
            Fun::Masklen => "masklen",
            Fun::Netmask => "netmask",
            Fun::Network => "network",
            Fun::SetMasklen => "set_masklen",
        }
    }

    fn udf(self) -> ScalarUDF {
        ScalarUDF::new_from_impl(NetFunc {
            fun: self,
            signature: Signature::user_defined(Volatility::Immutable),
        })
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct NetFunc {
    fun: Fun,
    signature: Signature,
}

/// A function's result, of the type its return field says: a text or a key, an int4, a bool.
enum Value {
    Str(String),
    Int(i32),
    Bool(bool),
}

impl NetFunc {
    /// Of one row's arguments: the first a network, the second a network or an int4.
    fn compute(
        &self,
        a: &Inet,
        cidr: bool,
        b: Option<&Inet>,
        n: Option<i32>,
    ) -> Result<Value, Refusal> {
        Ok(match self.fun {
            Fun::Abbrev if cidr => Value::Str(cidr_abbrev(a)),
            Fun::Abbrev => Value::Str(out(a, false)),
            Fun::Broadcast => {
                let mut out = *a;
                for (o, m) in out.addr[..a.size()].iter_mut().zip(mask(a)) {
                    *o |= !m;
                }
                Value::Str(out.key())
            }
            Fun::Family => Value::Int(if a.v6 { 6 } else { 4 }),
            Fun::Host => Value::Str(host(a)),
            Fun::Hostmask | Fun::Netmask => {
                let mut out = *a;
                out.addr = mask(a);
                if self.fun == Fun::Hostmask {
                    out.addr.iter_mut().for_each(|b| *b = !*b);
                }
                out.addr[a.size()..].fill(0);
                out.bits = a.max_bits();
                Value::Str(out.key())
            }
            Fun::InetMerge => {
                let b = b.expect("inet_merge takes two");
                if a.v6 != b.v6 {
                    return Err(Refusal::new(
                        "22023",
                        "cannot merge addresses from different families",
                    ));
                }
                let bits = common_bits(a, b, a.bits.min(b.bits));
                Value::Str(a.masked(bits).key())
            }
            Fun::InetSameFamily => Value::Bool(a.v6 == b.expect("takes two").v6),
            Fun::Masklen => Value::Int(i32::from(a.bits)),
            Fun::Network => Value::Str(a.masked(a.bits).key()),
            Fun::SetMasklen => {
                let n = n.expect("set_masklen takes a length");
                let bits = if n == -1 { i32::from(a.max_bits()) } else { n };
                let Some(bits) = u8::try_from(bits).ok().filter(|&b| b <= a.max_bits()) else {
                    return Err(Refusal::new("22023", format!("invalid mask length: {n}")));
                };
                Value::Str(match cidr {
                    true => a.masked(bits).key(),
                    false => Inet { bits, ..*a }.key(),
                })
            }
        })
    }
}

impl ScalarUDFImpl for NetFunc {
    fn name(&self) -> &str {
        self.fun.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok(types.to_vec())
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        datafusion::common::internal_err!("return_field_from_args is used instead")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let cidr = args
            .arg_fields
            .first()
            .is_some_and(|f| crate::pgtypes::is_cidr(f));
        let name = self.name();
        Ok(Arc::new(match self.fun {
            Fun::Abbrev | Fun::Host => Field::new(name, DataType::Utf8, true),
            Fun::Family | Fun::Masklen => Field::new(name, DataType::Int32, true),
            Fun::InetSameFamily => Field::new(name, DataType::Boolean, true),
            Fun::Broadcast | Fun::Hostmask | Fun::Netmask => PgType::Inet.field(name, true),
            Fun::InetMerge | Fun::Network => PgType::Cidr.field(name, true),
            Fun::SetMasklen if cidr => PgType::Cidr.field(name, true),
            Fun::SetMasklen => PgType::Inet.field(name, true),
        }))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let cidr = crate::pgtypes::is_cidr(&args.arg_fields[0]);
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let keys = cast(&arrays[0], &DataType::Utf8)?;
        let keys = keys.as_string::<i32>();
        let (others, lengths) = match (self.fun, arrays.get(1)) {
            (Fun::SetMasklen, Some(n)) => (None, Some(cast(n, &DataType::Int32)?)),
            (_, Some(b)) => (Some(cast(b, &DataType::Utf8)?), None),
            _ => (None, None),
        };
        let others = others.as_ref().map(|a| a.as_string::<i32>());
        let lengths = lengths.as_ref().map(|a| a.as_primitive::<Int32Type>());
        let mut values = Vec::with_capacity(rows);
        for row in 0..rows {
            let other = others.map(|o| o.is_valid(row).then(|| o.value(row)));
            let length = lengths.map(|l| l.is_valid(row).then(|| l.value(row)));
            if keys.is_null(row) || other == Some(None) || length == Some(None) {
                values.push(None);
                continue;
            }
            let a = Inet::of_key(keys.value(row)).map_err(refusal)?;
            let b = other
                .flatten()
                .map(Inet::of_key)
                .transpose()
                .map_err(refusal)?;
            values.push(Some(
                self.compute(&a, cidr, b.as_ref(), length.flatten())
                    .map_err(refusal)?,
            ));
        }
        let output: ArrayRef = match self.fun {
            Fun::Family | Fun::Masklen => Arc::new(
                (values.into_iter())
                    .map(|v| match v {
                        Some(Value::Int(n)) => Some(n),
                        _ => None,
                    })
                    .collect::<Int32Array>(),
            ),
            Fun::InetSameFamily => Arc::new(
                (values.into_iter())
                    .map(|v| match v {
                        Some(Value::Bool(b)) => Some(b),
                        _ => None,
                    })
                    .collect::<BooleanArray>(),
            ),
            _ => Arc::new(
                (values.into_iter())
                    .map(|v| match v {
                        Some(Value::Str(s)) => Some(s),
                        _ => None,
                    })
                    .collect::<StringArray>(),
            ),
        };
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

/// Marks the text literals compared with an inet or cidr as inet keys, which they are: the
/// planner reads every other operand of a network's comparison as a key (pgtypes::rewrite), but
/// DataFusion's simplifier drops the marks of the elements it unfolds (`c = ANY(ARRAY[…])` to `c
/// = k1 OR c = k2`), and pgtypes::for_leaves, which writes a key as inet_in's text for the
/// leaves, knows a key by its mark only.
#[derive(Debug)]
pub struct KeyLiterals;

impl datafusion::optimizer::OptimizerRule for KeyLiterals {
    fn name(&self) -> &str {
        "strata_inet_key_literals"
    }

    fn apply_order(&self) -> Option<datafusion::optimizer::ApplyOrder> {
        Some(datafusion::optimizer::ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: datafusion::logical_expr::LogicalPlan,
        _: &dyn datafusion::optimizer::OptimizerConfig,
    ) -> DfResult<datafusion::common::tree_node::Transformed<datafusion::logical_expr::LogicalPlan>>
    {
        use datafusion::common::DFSchema;
        use datafusion::common::tree_node::{Transformed, TreeNode};
        use datafusion::logical_expr::{BinaryExpr, Expr, ExprSchemable, LogicalPlan};
        // A scan's filters read its table's columns, which its projection may leave out.
        let schema = match &plan {
            LogicalPlan::TableScan(scan) => {
                DFSchema::try_from_qualified_schema(scan.table_name.clone(), &scan.source.schema())?
            }
            plan => {
                let mut schema = DFSchema::empty();
                for input in plan.inputs() {
                    schema.merge(input.schema());
                }
                schema
            }
        };
        let network = |e: &Expr| {
            e.unnamed_field(&schema)
                .is_ok_and(|f| crate::pgtypes::is_network(&f))
        };
        let key = |e: Expr| match e {
            Expr::Literal(value @ datafusion::common::ScalarValue::Utf8(_), None) => {
                let field = crate::types::PgType::Inet.field("", true);
                let marks = datafusion::common::metadata::FieldMetadata::new_from_field(&field);
                Expr::Literal(value, Some(marks))
            }
            e => e,
        };
        let unmarked = |e: &Expr| {
            matches!(
                e,
                Expr::Literal(datafusion::common::ScalarValue::Utf8(_), None)
            )
        };
        let names = datafusion::logical_expr::expr_rewriter::NamePreserver::new(&plan);
        plan.map_expressions(|expr| {
            let name = names.save(&expr);
            let marked = expr.transform_up(|e| {
                Ok(match e {
                    Expr::BinaryExpr(BinaryExpr { left, op, right })
                        if crate::pgtypes::comparison(op)
                            && ((network(&left) && unmarked(&right))
                                || (network(&right) && unmarked(&left))) =>
                    {
                        Transformed::yes(Expr::BinaryExpr(BinaryExpr {
                            left: Box::new(key(*left)),
                            op,
                            right: Box::new(key(*right)),
                        }))
                    }
                    e => Transformed::no(e),
                })
            })?;
            Ok(marked.update_data(|e| name.restore(e)))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn inet(text: &str) -> String {
        out(&parse(text, false).unwrap(), false)
    }

    fn cidr(text: &str) -> String {
        out(&parse(text, true).unwrap(), true)
    }

    #[test]
    fn reads_and_writes_as_postgres() {
        for (input, output) in [
            ("1.2.3.4", "1.2.3.4"),
            ("1.2.3.4/24", "1.2.3.4/24"),
            ("1.2.3.4.", "1.2.3.4"),
            ("1.2.3/24", "1.2.3.0/24"),
            ("01.02.03.04", "1.2.3.4"),
            ("1.2.3.4/024", "1.2.3.4/24"),
            ("::1", "::1"),
            ("::", "::"),
            ("1::", "1::"),
            ("::1.2.3.4", "::1.2.3.4"),
            ("::0.0.0.1", "::1"),
            ("::ffff:1.2.3.4", "::ffff:1.2.3.4"),
            ("1:2:3:4:5:6:1.2.3.4", "1:2:3:4:5:6:102:304"),
            ("ABCD::1", "abcd::1"),
            (
                "2001:0DB8:0000:0000:0000:0000:0000:0001/64",
                "2001:db8::1/64",
            ),
        ] {
            assert_eq!(inet(input), output, "{input}");
        }
        for (input, output) in [
            ("10", "10.0.0.0/8"),
            ("10.1", "10.1.0.0/16"),
            ("192.168", "192.168.0.0/24"),
            ("128", "128.0.0.0/16"),
            ("224", "224.0.0.0/4"),
            ("0x0a0b0c0d/32", "10.11.12.13/32"),
            ("0xa", "160.0.0.0/16"),
            ("::/0", "::/0"),
            ("::ffff:0:0/96", "::ffff:0.0.0.0/96"),
            ("1.2.3.4", "1.2.3.4/32"),
        ] {
            assert_eq!(cidr(input), output, "{input}");
        }
        for input in [
            "10",
            "1.2",
            "1.2.3.4/",
            "1.2.3.4/33",
            " 1.2.3.4",
            "1.2.3.4 ",
            "",
            "0x1.2.3.4",
            ":1",
            "1:::2",
            "::1/01",
            "::1/129",
            "1:2:3:4:5:6:7:8:9",
            "1.2/24",
        ] {
            assert_eq!(parse(input, false).unwrap_err().code, "22P02", "{input}");
        }
        assert!(parse("1.2.3.4/24", true).is_err());
        assert!(parse("0x0a0b0c0d0e", true).is_err());
    }

    #[test]
    fn keys_order_as_network_cmp() {
        let order = [
            "0.0.0.0/0",
            "1.2.3.0/24",
            "1.2.3.4/24",
            "1.2.3.4",
            "10.0.0.1/8",
            "192.168.1.255/24",
            "::1",
            "::ffff:1.2.3.4",
            "2001:db8::1/64",
        ];
        let keys: Vec<String> = order.iter().map(|t| canonical(t, false).unwrap()).collect();
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(keys, sorted);
        for t in order {
            assert_eq!(text(&canonical(t, false).unwrap(), false).unwrap(), t);
        }
    }

    #[test]
    fn abbreviates_cidr_as_postgres() {
        for (input, output) in [
            ("10.1.0.0/16", "10.1/16"),
            ("::ffff:1.2.0.0/112", "::ffff:1.2/112"),
            ("0.0.0.0/0", "0/0"),
        ] {
            assert_eq!(cidr_abbrev(&parse(input, true).unwrap()), output, "{input}");
        }
    }
}
