//! The built-in multirange types (6h-6f): int4multirange … tstzmultirange, as Postgres's
//! multirangetypes.c reads, writes, orders and sends them. A multirange is its ranges in
//! range_cmp's order, none empty, none overlapping or adjacent to the next (multirange_canonicalize);
//! strata keeps its text as it keeps a range's (range.rs).

use crate::datetime::Context;
use crate::range::{Base, Range, Style};
use crate::server::Refusal;

fn malformed(text: &str, detail: &str) -> Refusal {
    Refusal::new("22P02", format!("malformed multirange literal: \"{text}\""))
        .detail(detail)
        .literal(text)
}

/// isspace in the C locale.
fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
}

/// multirange_in's states.
#[derive(Clone, Copy, PartialEq)]
enum State {
    BeforeRange,
    InRange,
    InRangeEscaped,
    InRangeQuoted,
    InRangeQuotedEscaped,
    AfterRange,
    Finished,
}

/// multirange_in: `text` read in the session `cx`, canonicalized.
pub fn parse(base: Base, text: &str, cx: &Context) -> Result<Vec<Range>, Refusal> {
    let bytes = text.as_bytes();
    let mut at = 0;
    while at < bytes.len() && is_space(bytes[at]) {
        at += 1;
    }
    if bytes.get(at) != Some(&b'{') {
        return Err(malformed(text, "Missing left brace."));
    }
    at += 1;
    let mut ranges = Vec::new();
    let mut seen = 0;
    let mut begin = 0;
    let mut state = State::BeforeRange;
    while state != State::Finished {
        let Some(&c) = bytes.get(at) else {
            return Err(malformed(text, "Unexpected end of input."));
        };
        if is_space(c) {
            at += 1;
            continue;
        }
        match state {
            State::BeforeRange if c == b'[' || c == b'(' => {
                begin = at;
                state = State::InRange;
            }
            State::BeforeRange if c == b'}' && seen == 0 => state = State::Finished,
            State::BeforeRange
                if bytes.len() >= at + 5 && bytes[at..at + 5].eq_ignore_ascii_case(b"empty") =>
            {
                seen += 1;
                at += 4;
                state = State::AfterRange;
            }
            State::BeforeRange => return Err(malformed(text, "Expected range start.")),
            State::InRange if c == b']' || c == b')' => {
                let range = crate::range::parse(base, &text[begin..=at], cx)
                    .map_err(|e| e.literal(text))?;
                if range != Range::Empty {
                    ranges.push(range);
                }
                seen += 1;
                state = State::AfterRange;
            }
            State::InRange if c == b'"' => state = State::InRangeQuoted,
            State::InRange if c == b'\\' => state = State::InRangeEscaped,
            State::InRange => {}
            State::InRangeEscaped => state = State::InRange,
            State::InRangeQuoted if c == b'"' => match bytes.get(at + 1) {
                Some(b'"') => at += 1,
                _ => state = State::InRange,
            },
            State::InRangeQuoted if c == b'\\' => state = State::InRangeQuotedEscaped,
            State::InRangeQuoted => {}
            State::InRangeQuotedEscaped => state = State::InRangeQuoted,
            State::AfterRange if c == b',' => state = State::BeforeRange,
            State::AfterRange if c == b'}' => state = State::Finished,
            State::AfterRange => {
                return Err(malformed(text, "Expected comma or end of multirange."));
            }
            State::Finished => {}
        }
        at += 1;
    }
    while at < bytes.len() && is_space(bytes[at]) {
        at += 1;
    }
    if at != bytes.len() {
        return Err(malformed(text, "Junk after closing right brace."));
    }
    canonicalize(base, ranges)
}

/// multirange_canonicalize: sorted in range_cmp's order, empty ranges dropped, those that overlap
/// or touch merged.
pub fn canonicalize(base: Base, mut ranges: Vec<Range>) -> Result<Vec<Range>, Refusal> {
    ranges.retain(|r| *r != Range::Empty);
    ranges.sort_by_key(|r| r.key());
    let mut out: Vec<Range> = Vec::with_capacity(ranges.len());
    for range in ranges {
        match out.last_mut() {
            Some(last) if last.overlaps(&range) || last.adjacent(&range, base) => {
                *last = last.union(&range, base, true)?;
            }
            _ => out.push(range),
        }
    }
    Ok(out)
}

/// multirange_out in `style`.
pub fn text(ranges: &[Range], base: Base, style: &Style) -> String {
    let texts: Vec<String> = ranges.iter().map(|r| r.text(base, style)).collect();
    format!("{{{}}}", texts.join(","))
}

/// Bytes in multirange_cmp's order: range by range, a multirange before a longer one it begins.
pub fn key(ranges: &[Range]) -> Vec<u8> {
    let mut key = Vec::new();
    for r in ranges {
        key.push(1);
        key.extend(r.key());
    }
    key.push(0);
    key
}

/// multirange_send: the count, then each range's length and range_send bytes.
pub fn send(ranges: &[Range], base: Base) -> Vec<u8> {
    let mut out = (ranges.len() as u32).to_be_bytes().to_vec();
    for r in ranges {
        let bytes = r.send(base);
        out.extend((bytes.len() as u32).to_be_bytes());
        out.extend(bytes);
    }
    out
}

fn insufficient() -> Refusal {
    Refusal::new("08P01", "insufficient data left in message")
}

/// multirange_recv: its ranges as range_recv reads them, canonicalized.
pub fn recv(base: Base, raw: &[u8]) -> Result<Vec<Range>, Refusal> {
    let (count, mut rest) = raw.split_at_checked(4).ok_or_else(insufficient)?;
    let count = u32::from_be_bytes(count.try_into().expect("4 bytes"));
    let mut ranges = Vec::new();
    for _ in 0..count {
        let (len, after) = rest.split_at_checked(4).ok_or_else(insufficient)?;
        let len = u32::from_be_bytes(len.try_into().expect("4 bytes")) as usize;
        let (bytes, after) = after.split_at_checked(len).ok_or_else(insufficient)?;
        ranges.push(crate::range::recv_range(base, bytes)?);
        rest = after;
    }
    if !rest.is_empty() {
        return Err(Refusal::new("08P01", "invalid message format"));
    }
    canonicalize(base, ranges)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(base: Base, text: &str) -> String {
        match parse(base, text, &Context::default()) {
            Ok(r) => self::text(&r, base, &Style::stored()),
            Err(e) => format!("{} {} {}", e.code, e, e.detail.clone().unwrap_or_default()),
        }
    }

    #[test]
    fn multiranges_are_canonicalized_as_postgres_does() {
        assert_eq!(
            m(Base::Int4, "{[1,3), [2,5), empty, [7,8]}"),
            "{[1,5),[7,9)}"
        );
        assert_eq!(m(Base::Int4, " { [1,2) , [3,4) } "), "{[1,2),[3,4)}");
        assert_eq!(m(Base::Int4, "{}"), "{}");
        assert_eq!(m(Base::Num, "{(,)}"), "{(,)}");
        assert_eq!(m(Base::Int4, "{[1,2),[2,3)}"), "{[1,3)}");
        assert_eq!(m(Base::Num, "{[1,2),(2,3)}"), "{[1,2),(2,3)}");
    }

    #[test]
    fn malformed_multiranges_are_refused_as_postgres_refuses_them() {
        let refused = |t: &str| m(Base::Int4, t);
        assert!(refused("{[1,3)").ends_with("Unexpected end of input."));
        assert!(refused("[1,3)").ends_with("Missing left brace."));
        assert!(refused("{[1,3)} x").ends_with("Junk after closing right brace."));
        assert!(refused("{[1,3),}").ends_with("Expected range start."));
        assert!(refused("{\"[1,3)\"}").ends_with("Expected range start."));
    }

    #[test]
    fn send_and_recv_are_inverse() {
        let ranges = parse(Base::Int4, "{[1,3),[5,7)}", &Context::default()).unwrap();
        assert_eq!(
            recv(Base::Int4, &send(&ranges, Base::Int4)).unwrap(),
            ranges
        );
        assert_eq!(recv(Base::Int4, &[0, 0, 0, 0]).unwrap(), vec![]);
    }
}
