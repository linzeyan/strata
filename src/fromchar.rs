//! to_date and to_timestamp(text, format) as Postgres 17's formatting.c reads them (DCH_from_char,
//! do_to_timestamp), not in standard mode: the template patterns tochar.rs writes, read back.
//! DataFusion's took chrono's strftime patterns (`%Y`), and its to_date returned NULL for text it
//! could not read.
//!
//! Spaces and separators of the format match one of the input or none; FX makes every node of
//! the format take one character. A number takes the keyword's width unless FM or a non-digit
//! node follows it, which lets it take every digit. Fields given twice must agree. A timestamp
//! without a zone in the input is the session's local time.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Date32Array, TimestampMicrosecondArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::datefns::isoweek2j;
use crate::datetime::{
    Context, NamedZone, UNIX_EPOCH_JDATE, USECS_PER_DAY, date_days, date2j, days_in_month, is_leap,
    j2date, timezone_abbreviation_prefix, valid_julian, valid_timestamp, zone_offset,
};
use crate::server::Refusal;
use crate::tochar::{FM, Key, Node, TH_LOWER, TH_UPPER, parse};

const USECS_PER_SEC: i64 = 1_000_000;
/// MAX_TZDISP_HOUR.
const MAX_TZDISP_HOUR: i32 = 15;

/// FromCharDateMode: the calendar a field belongs to, which one format must not mix.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
enum Mode {
    #[default]
    None,
    Gregorian,
    IsoWeek,
}

/// TmFromChar: what the input gives, 0 for a field it does not.
#[derive(Default)]
struct FromChar {
    mode: Mode,
    hh: i32,
    pm: i32,
    mi: i32,
    ss: i32,
    ssss: i32,
    /// 1 to 7, Sunday 1.
    d: i32,
    dd: i32,
    ddd: i32,
    mm: i32,
    ms: i32,
    year: i32,
    bc: i32,
    ww: i32,
    w: i32,
    cc: i32,
    j: i32,
    us: i32,
    yysz: i32,
    clock12: bool,
    /// +1, -1, or 0 without TZH, TZM or OF.
    tzsign: i32,
    tzh: i32,
    tzm: i32,
    ff: i32,
    /// A TZ field's zone: an offset east, or a zone whose offset the time decides.
    zone: Option<NamedZone>,
}

/// The pg_tm do_to_timestamp fills: ZERO_tm's month and day 1, year 0 (1 BC).
struct Tm {
    year: i32,
    mon: i32,
    mday: i32,
    hour: i32,
    min: i32,
    sec: i32,
}

/// What do_to_timestamp gives: the fields, the fraction, the zone's offset east if the input had
/// one, and FF's precision.
struct Parsed {
    tm: Tm,
    fsec: i64,
    east: Option<i32>,
    fprec: i32,
}

fn invalid(message: impl Into<String>) -> Refusal {
    Refusal::new("22007", message)
}

/// is_digit of DCH_keywords: whether the field is a number.
fn is_digit(key: Key) -> bool {
    use Key::*;
    matches!(
        key,
        CC | DDD
            | DD
            | D
            | FF1
            | FF2
            | FF3
            | FF4
            | FF5
            | FF6
            | HH24
            | HH12
            | HH
            | IDDD
            | ID
            | IW
            | IYYY
            | IYY
            | IY
            | I
            | J
            | MI
            | MM
            | MS
            | Q
            | SSSS
            | SS
            | TZM
            | US
            | WW
            | W
            | YCommaYYY
            | YYYY
            | YYY
            | YY
            | Y
    )
}

/// date_mode of DCH_keywords.
fn mode(key: Key) -> Mode {
    use Key::*;
    match key {
        DDD | DD | D | MM | MONTH | MON | Month | Mon | LowerMonth | LowerMon | RM | LowerRM
        | WW | W | YCommaYYY | YYYY | YYY | YY | Y => Mode::Gregorian,
        IDDD | ID | IW | IYYY | IYY | IY | I => Mode::IsoWeek,
        _ => Mode::None,
    }
}

/// is_separator_char: ASCII printable, not a letter or a digit.
fn is_separator(c: u8) -> bool {
    c > 0x20 && c < 0x7f && !c.is_ascii_alphanumeric()
}

/// is_next_separator: whether the node after `at` cannot take digits, so that a number at `at`
/// may take as many as there are.
fn next_is_separator(nodes: &[Node], at: usize) -> bool {
    if let Node::Action { suffix, .. } = &nodes[at]
        && suffix & (TH_UPPER | TH_LOWER) != 0
    {
        return true;
    }
    match nodes.get(at + 1) {
        None => true,
        Some(Node::Action { key, .. }) => !is_digit(*key),
        Some(node) => {
            let text = node.text();
            !(text.len() == 1 && text.as_bytes()[0].is_ascii_digit())
        }
    }
}

/// The input being read, at a byte offset.
struct Input<'a> {
    text: &'a str,
    at: usize,
}

impl Input<'_> {
    fn rest(&self) -> &str {
        &self.text[self.at..]
    }

    fn peek(&self) -> Option<u8> {
        self.text.as_bytes().get(self.at).copied()
    }

    fn done(&self) -> bool {
        self.at >= self.text.len()
    }

    /// pg_mblen: past one character.
    fn skip_char(&mut self) {
        if let Some(c) = self.rest().chars().next() {
            self.at += c.len_utf8();
        }
    }

    /// Past the spaces, how many.
    fn skip_spaces(&mut self) -> usize {
        let n = self
            .rest()
            .bytes()
            .take_while(u8::is_ascii_whitespace)
            .count();
        self.at += n;
        n
    }

    /// SKIP_THth: past the two characters of an ordinal suffix.
    fn skip_th(&mut self, suffix: u8) {
        if suffix & (TH_UPPER | TH_LOWER) != 0 {
            self.skip_char();
            self.skip_char();
        }
    }
}

/// strtol of base 10: leading spaces, a sign, digits; the value (None past i64) and the bytes
/// read, 0 if no digits.
fn strtol(s: &[u8]) -> (Option<i64>, usize) {
    let mut at = s.iter().take_while(|b| b.is_ascii_whitespace()).count();
    let negative = match s.get(at) {
        Some(b'-') => {
            at += 1;
            true
        }
        Some(b'+') => {
            at += 1;
            false
        }
        _ => false,
    };
    let digits = s[at..].iter().take_while(|b| b.is_ascii_digit()).count();
    if digits == 0 {
        return (Some(0), 0);
    }
    let value = s[at..at + digits].iter().try_fold(0i64, |v, b| {
        v.checked_mul(10)?.checked_add(i64::from(b - b'0'))
    });
    (value.map(|v| if negative { -v } else { v }), at + digits)
}

/// from_char_set_int: a field set twice must be set the same.
fn set(dest: &mut i32, value: i32, name: &str) -> Result<(), Refusal> {
    if *dest != 0 && *dest != value {
        return Err(invalid(format!(
            "conflicting values for \"{name}\" field in formatting string"
        ))
        .detail("This value contradicts a previous setting for the same field type."));
    }
    *dest = value;
    Ok(())
}

/// from_char_parse_int_len: a number of `len` characters, or of every digit there is with FM or
/// before a non-digit node; leading spaces are not counted. The characters read, spaces included.
fn parse_int(
    dest: Option<&mut i32>,
    input: &mut Input,
    len: usize,
    nodes: &[Node],
    at: usize,
    name: &str,
    suffix: u8,
) -> Result<usize, Refusal> {
    let init = input.at;
    input.skip_spaces();
    let rest = input.rest().as_bytes();
    let copy = &rest[..len.min(rest.len())];
    let copy_text = String::from_utf8_lossy(copy).into_owned();
    let result =
        if suffix & FM != 0 || next_is_separator(nodes, at) {
            // strtol from before the spaces, which it skips too.
            let (value, used) = strtol(&input.text.as_bytes()[init..]);
            input.at = init + used;
            value
        } else {
            if rest.len() < len {
                return Err(invalid(format!(
                    "source string too short for \"{name}\" formatting field"
                ))
                .detail(format!(
                    "Field requires {len} characters, but only {} remain.",
                    rest.len()
                ))
                .hint("If your source string is not fixed-width, try using the \"FM\" modifier."));
            }
            let (value, used) = strtol(copy);
            if used > 0 && used < len {
                return Err(invalid(format!("invalid value \"{copy_text}\" for \"{name}\""))
                .detail(format!(
                    "Field requires {len} characters, but only {used} could be parsed."
                ))
                .hint("If your source string is not fixed-width, try using the \"FM\" modifier."));
            }
            input.at += used;
            value
        };
    if input.at == init {
        return Err(
            invalid(format!("invalid value \"{copy_text}\" for \"{name}\""))
                .detail("Value must be an integer."),
        );
    }
    let value = result.and_then(|v| i32::try_from(v).ok()).ok_or_else(|| {
        Refusal::new(
            "22008",
            format!("value for \"{name}\" in source string is out of range"),
        )
        .detail(format!(
            "Value must be in the range {} to {}.",
            i32::MIN,
            i32::MAX
        ))
    })?;
    if let Some(dest) = dest {
        set(dest, value, name)?;
    }
    Ok(input.at - init)
}

const AMPM: [&str; 4] = ["am", "pm", "AM", "PM"];
const AMPM_LONG: [&str; 4] = ["a.m.", "p.m.", "A.M.", "P.M."];
const ADBC: [&str; 4] = ["ad", "bc", "AD", "BC"];
const ADBC_LONG: [&str; 4] = ["a.d.", "b.c.", "A.D.", "B.C."];
const MONTHS_FULL: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];
const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];
const DAYS: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];
const DAYS_SHORT: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const RM_LOWER: [&str; 12] = [
    "xii", "xi", "x", "ix", "viii", "vii", "vi", "v", "iv", "iii", "ii", "i",
];

/// from_char_seq_search (seq_search_ascii; TM's names are the C locale's, these): the first of
/// `names` the input starts with, in any case; its index.
fn seq_search(input: &mut Input, names: &[&str], name: &str) -> Result<i32, Refusal> {
    let rest = input.rest().as_bytes();
    let found = names
        .iter()
        .position(|n| rest.len() >= n.len() && rest[..n.len()].eq_ignore_ascii_case(n.as_bytes()));
    match found {
        Some(i) => {
            input.at += names[i].len();
            Ok(i as i32)
        }
        None => {
            let word = input.rest().split(|c: char| c.is_ascii_whitespace()).next();
            Err(invalid(format!(
                "invalid value \"{}\" for \"{name}\"",
                word.unwrap_or_default()
            ))
            .detail("The given value did not match any of the allowed values for this field."))
        }
    }
}

/// adjust_partial_year_to_2020: '70' is 1970, '69' 2069.
fn year_toward_2020(year: i32) -> i32 {
    match year {
        ..70 => year + 2000,
        70..100 => year + 1900,
        100..520 => year + 2000,
        520..1000 => year + 1000,
        _ => year,
    }
}

/// DCH_from_char; in standard mode (`std`) every node takes the input's characters as FX's do,
/// a separator or quoted character only its own, and the input must end with the format.
fn from_char(nodes: &[Node], text: &str, std: bool) -> Result<FromChar, Refusal> {
    let mut out = FromChar::default();
    let mut input = Input { text, at: 0 };
    let mut fx = std;
    // Spaces skipped beyond what the format has: a character node then reads none.
    let mut extra_skip: i64 = 0;
    let mut unread = false;
    for (at, node) in nodes.iter().enumerate() {
        if input.done() {
            unread = true;
            break;
        }
        // Spaces before a field, and at the start, are skipped; not before FX.
        let fx_node = matches!(node, Node::Action { key: Key::FX, .. });
        let action = matches!(node, Node::Action { .. });
        if !fx && !fx_node && (action || at == 0) {
            extra_skip += input.skip_spaces() as i64;
        }
        let (key, suffix, name) = match node {
            Node::Space(c) | Node::Separator(c) if std => {
                if !input.rest().starts_with(c.as_str()) {
                    return Err(invalid(format!("unmatched format separator \"{c}\"")));
                }
                input.at += c.len();
                continue;
            }
            Node::Space(_) | Node::Separator(_) => {
                if !fx {
                    // One space or separator of the format matches one of the input, or none.
                    extra_skip -= 1;
                    if input
                        .peek()
                        .is_some_and(|c| c.is_ascii_whitespace() || is_separator(c))
                    {
                        input.at += 1;
                        extra_skip += 1;
                    }
                } else {
                    input.skip_char();
                }
                continue;
            }
            Node::Char(c) => {
                // Any character, unless spaces before stood for it; in standard mode its own.
                if !fx && extra_skip > 0 {
                    extra_skip -= 1;
                } else {
                    if std && !input.rest().starts_with(c.as_str()) {
                        return Err(invalid(format!("unmatched format character \"{c}\"")));
                    }
                    input.skip_char();
                }
                continue;
            }
            Node::Action { key, suffix, name } => (*key, *suffix, *name),
        };
        let m = mode(key);
        if m != Mode::None {
            if out.mode == Mode::None {
                out.mode = m;
            } else if out.mode != m {
                return Err(invalid("invalid combination of date conventions").hint(
                    "Do not mix Gregorian and ISO week date conventions in a formatting template.",
                ));
            }
        }
        let width = name.len();
        let int = |dest: Option<&mut i32>, input: &mut Input, len: usize| {
            parse_int(dest, input, len, nodes, at, name, suffix)
        };
        use Key::*;
        match key {
            FX => fx = true,
            AMDot | PMDot | LowerAMDot | LowerPMDot => {
                let v = seq_search(&mut input, &AMPM_LONG, name)?;
                set(&mut out.pm, v % 2, name)?;
                out.clock12 = true;
            }
            AM | PM | LowerAM | LowerPM => {
                let v = seq_search(&mut input, &AMPM, name)?;
                set(&mut out.pm, v % 2, name)?;
                out.clock12 = true;
            }
            HH | HH12 => {
                int(Some(&mut out.hh), &mut input, 2)?;
                out.clock12 = true;
                input.skip_th(suffix);
            }
            HH24 => {
                int(Some(&mut out.hh), &mut input, 2)?;
                input.skip_th(suffix);
            }
            MI => {
                int(Some(&mut out.mi), &mut input, width)?;
                input.skip_th(suffix);
            }
            SS => {
                int(Some(&mut out.ss), &mut input, width)?;
                input.skip_th(suffix);
            }
            MS => {
                let len = int(Some(&mut out.ms), &mut input, 3)?;
                // 25 is 0.25 and 250 is 0.25 too; 025 is 0.025.
                out.ms *= match len {
                    1 => 100,
                    2 => 10,
                    _ => 1,
                };
                input.skip_th(suffix);
            }
            FF1 | FF2 | FF3 | FF4 | FF5 | FF6 | US => {
                if key != US {
                    out.ff = match key {
                        FF1 => 1,
                        FF2 => 2,
                        FF3 => 3,
                        FF4 => 4,
                        FF5 => 5,
                        _ => 6,
                    };
                }
                let len = if key == US { 6 } else { out.ff as usize };
                let len = int(Some(&mut out.us), &mut input, len)?;
                out.us *= match len {
                    1 => 100_000,
                    2 => 10_000,
                    3 => 1_000,
                    4 => 100,
                    5 => 10,
                    _ => 1,
                };
                input.skip_th(suffix);
            }
            SSSS => {
                int(Some(&mut out.ssss), &mut input, width)?;
                input.skip_th(suffix);
            }
            TZ | LowerTZ | OF => {
                let abbreviation = match key {
                    OF => None,
                    _ => timezone_abbreviation_prefix(input.rest()),
                };
                if let Some((len, zone)) = abbreviation {
                    out.zone = Some(zone);
                    // An abbreviation drops TZH and TZM read before.
                    out.tzsign = 0;
                    input.at += len;
                } else {
                    if key != OF && input.peek().is_some_and(|c| c.is_ascii_alphabetic()) {
                        return Err(invalid(format!(
                            "invalid value \"{}\" for \"{name}\"",
                            input.rest()
                        ))
                        .detail("Time zone abbreviation is not recognized."));
                    }
                    // Else read as OF: TZH or TZH:TZM.
                    tz_sign(&mut out, &mut input, extra_skip);
                    int(Some(&mut out.tzh), &mut input, 2)?;
                    if input.peek() == Some(b':') {
                        input.at += 1;
                        int(Some(&mut out.tzm), &mut input, 2)?;
                    }
                }
            }
            TZH => {
                tz_sign(&mut out, &mut input, extra_skip);
                int(Some(&mut out.tzh), &mut input, 2)?;
            }
            TZM => {
                if out.tzsign == 0 {
                    out.tzsign = 1;
                }
                int(Some(&mut out.tzm), &mut input, 2)?;
            }
            ADotD | BDotC | LowerADotD | LowerBDotC => {
                let v = seq_search(&mut input, &ADBC_LONG, name)?;
                set(&mut out.bc, v % 2, name)?;
            }
            AD | BC | LowerAD | LowerBC => {
                let v = seq_search(&mut input, &ADBC, name)?;
                set(&mut out.bc, v % 2, name)?;
            }
            MONTH | Month | LowerMonth => {
                let v = seq_search(&mut input, &MONTHS_FULL, name)?;
                set(&mut out.mm, v + 1, name)?;
            }
            MON | Mon | LowerMon => {
                let v = seq_search(&mut input, &MONTHS, name)?;
                set(&mut out.mm, v + 1, name)?;
            }
            MM => {
                int(Some(&mut out.mm), &mut input, width)?;
                input.skip_th(suffix);
            }
            DAY | Day | LowerDay => {
                let v = seq_search(&mut input, &DAYS, name)?;
                set(&mut out.d, v, name)?;
                out.d += 1;
            }
            DY | Dy | LowerDy => {
                let v = seq_search(&mut input, &DAYS_SHORT, name)?;
                set(&mut out.d, v, name)?;
                out.d += 1;
            }
            DDD => {
                int(Some(&mut out.ddd), &mut input, width)?;
                input.skip_th(suffix);
            }
            IDDD => {
                int(Some(&mut out.ddd), &mut input, 3)?;
                input.skip_th(suffix);
            }
            DD => {
                int(Some(&mut out.dd), &mut input, width)?;
                input.skip_th(suffix);
            }
            D => {
                int(Some(&mut out.d), &mut input, width)?;
                input.skip_th(suffix);
            }
            ID => {
                int(Some(&mut out.d), &mut input, 1)?;
                // Sunday is 1, as of D.
                out.d += 1;
                if out.d > 7 {
                    out.d = 1;
                }
                input.skip_th(suffix);
            }
            WW | IW => {
                int(Some(&mut out.ww), &mut input, width)?;
                input.skip_th(suffix);
            }
            Q => {
                // Read, not used: which day of the quarter is unclear, and a month may be given
                // too.
                int(None, &mut input, width)?;
                input.skip_th(suffix);
            }
            CC => {
                int(Some(&mut out.cc), &mut input, width)?;
                input.skip_th(suffix);
            }
            YCommaYYY => {
                let (years, used) = thousands(input.rest())
                    .ok_or_else(|| invalid("invalid input string for \"Y,YYY\""))?;
                set(&mut out.year, years, name)?;
                out.yysz = 4;
                input.at += used;
                input.skip_th(suffix);
            }
            YYYY | IYYY => {
                int(Some(&mut out.year), &mut input, width)?;
                out.yysz = 4;
                input.skip_th(suffix);
            }
            YYY | IYY | YY | IY | Y | I => {
                let len = int(Some(&mut out.year), &mut input, width)?;
                if len < 4 {
                    out.year = year_toward_2020(out.year);
                }
                out.yysz = width as i32;
                input.skip_th(suffix);
            }
            RM | LowerRM => {
                let v = seq_search(&mut input, &RM_LOWER, name)?;
                set(&mut out.mm, 12 - v, name)?;
            }
            W => {
                int(Some(&mut out.w), &mut input, width)?;
                input.skip_th(suffix);
            }
            J => {
                int(Some(&mut out.j), &mut input, width)?;
                input.skip_th(suffix);
            }
        }
        // Spaces after a field are skipped.
        if !fx {
            extra_skip = input.skip_spaces() as i64;
        }
    }
    if std {
        if unread {
            return Err(invalid("input string is too short for datetime format"));
        }
        input.skip_spaces();
        if !input.done() {
            return Err(invalid(
                "trailing characters remain in input string after datetime format",
            ));
        }
    }
    Ok(out)
}

/// TZH's sign, or OF's: a `+`, `-` or space before it, or a `-` skipped as a separator.
fn tz_sign(out: &mut FromChar, input: &mut Input, extra_skip: i64) {
    match input.peek() {
        Some(c @ (b'+' | b'-' | b' ')) => {
            out.tzsign = if c == b'-' { -1 } else { 1 };
            input.at += 1;
        }
        _ => {
            let minus_before = input.at > 0 && input.text.as_bytes()[input.at - 1] == b'-';
            out.tzsign = if extra_skip > 0 && minus_before {
                -1
            } else {
                1
            };
        }
    }
}

/// sscanf's `%d,%03d%n` of Y,YYY: the year and the bytes read.
fn thousands(s: &str) -> Option<(i32, usize)> {
    let b = s.as_bytes();
    let (millennia, used) = strtol(b);
    if used == 0 {
        return None;
    }
    let mut at = used;
    if b.get(at) != Some(&b',') {
        return None;
    }
    at += 1;
    at += b[at..]
        .iter()
        .take_while(|c| c.is_ascii_whitespace())
        .count();
    let start = at;
    if matches!(b.get(at), Some(b'+' | b'-')) {
        at += 1;
    }
    let digits = b[at..]
        .iter()
        .take(start + 3 - at)
        .take_while(|c| c.is_ascii_digit())
        .count();
    if digits == 0 {
        return None;
    }
    let (years, _) = strtol(&b[start..at + digits]);
    let years = i32::try_from(years? + millennia? * 1000).ok()?;
    Some((years, at + digits))
}

/// do_to_timestamp: the fields the input gives, made a date and time.
fn to_tm(format: &str, nodes: &[Node], text: &str, std: bool) -> Result<Parsed, Refusal> {
    let mut f = match format.is_empty() {
        true => FromChar::default(),
        false => from_char(nodes, text, std)?,
    };
    let mut tm = Tm {
        year: 0,
        mon: 1,
        mday: 1,
        hour: 0,
        min: 0,
        sec: 0,
    };
    // ValidateDate's fields: year, month, day.
    let (mut has_year, mut has_month, mut has_day) = (false, false, false);
    let overflow = || {
        Refusal::new(
            "22008",
            format!("date/time field value out of range: \"{text}\""),
        )
    };
    if f.ssss != 0 {
        tm.hour = f.ssss / 3600;
        tm.min = f.ssss % 3600 / 60;
        tm.sec = f.ssss % 60;
    }
    if f.ss != 0 {
        tm.sec = f.ss;
    }
    if f.mi != 0 {
        tm.min = f.mi;
    }
    if f.hh != 0 {
        tm.hour = f.hh;
    }
    if f.clock12 {
        if tm.hour < 1 || tm.hour > 12 {
            return Err(invalid(format!(
                "hour \"{}\" is invalid for the 12-hour clock",
                tm.hour
            ))
            .hint("Use the 24-hour clock, or give an hour between 1 and 12."));
        }
        if f.pm != 0 && tm.hour < 12 {
            tm.hour += 12;
        } else if f.pm == 0 && tm.hour == 12 {
            tm.hour = 0;
        }
    }
    if f.year != 0 {
        // With CC, YY (or Y) are the century's last digits: the 21st is 2001 to 2100, the 6th
        // BC 600 to 501 BC.
        if f.cc != 0 && f.yysz <= 2 {
            if f.bc != 0 {
                f.cc = -f.cc;
            }
            tm.year = f.year % 100;
            if tm.year != 0 {
                tm.year = match f.cc >= 0 {
                    true => tm.year + (f.cc - 1) * 100,
                    false => (f.cc + 1) * 100 - tm.year + 1,
                };
            } else {
                tm.year = f.cc * 100 + i32::from(f.cc < 0);
            }
        } else {
            tm.year = f.year;
            if f.bc != 0 {
                tm.year = -tm.year;
            }
            // 1 BC is year 0.
            if tm.year < 0 {
                tm.year += 1;
            }
        }
        has_year = true;
    } else if f.cc != 0 {
        if f.bc != 0 {
            f.cc = -f.cc;
        }
        tm.year = match f.cc >= 0 {
            true => (f.cc - 1) * 100 + 1,
            false => f.cc * 100 + 1,
        };
        has_year = true;
    }
    if f.j != 0 {
        (tm.year, tm.mon, tm.mday) = j2date(i64::from(f.j));
        (has_year, has_month, has_day) = (true, true, true);
    }
    if f.ww != 0 {
        if f.mode == Mode::IsoWeek {
            // Monday of the week without a day.
            let mut jday = isoweek2j(tm.year, i64::from(f.ww));
            if f.d != 0 {
                jday += if f.d > 1 { i64::from(f.d) - 2 } else { 6 };
            }
            (tm.year, tm.mon, tm.mday) = j2date(jday);
            (has_year, has_month, has_day) = (true, true, true);
        } else {
            f.ddd = (f.ww - 1) * 7 + 1;
        }
    }
    if f.w != 0 {
        f.dd = (f.w - 1) * 7 + 1;
    }
    if f.dd != 0 {
        tm.mday = f.dd;
        has_day = true;
    }
    if f.mm != 0 {
        tm.mon = f.mm;
        has_month = true;
    }
    if f.ddd != 0 && (tm.mon <= 1 || tm.mday <= 1) {
        if tm.year == 0 && f.bc == 0 {
            return Err(invalid(
                "cannot calculate day of year without year information",
            ));
        }
        if f.mode == Mode::IsoWeek {
            let j0 = isoweek2j(tm.year, 1) - 1;
            (tm.year, tm.mon, tm.mday) = j2date(j0 + i64::from(f.ddd));
            (has_year, has_month, has_day) = (true, true, true);
        } else {
            const YSUM: [[i32; 13]; 2] = [
                [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334, 365],
                [0, 31, 60, 91, 121, 152, 182, 213, 244, 274, 305, 335, 366],
            ];
            let y = &YSUM[usize::from(is_leap(tm.year))];
            let i = (1..=12).find(|&i| f.ddd <= y[i]).unwrap_or(13);
            if tm.mon <= 1 {
                tm.mon = i as i32;
            }
            if tm.mday <= 1 {
                tm.mday = f.ddd - y[i - 1];
            }
            (has_month, has_day) = (true, true);
        }
    }
    let fsec = i64::from(f.ms) * 1000 + i64::from(f.us);
    // ValidateDate with the year as it is (AD and BC done above).
    if has_month && !(1..=12).contains(&tm.mon) {
        return Err(overflow());
    }
    if has_day && !(1..=31).contains(&tm.mday) {
        return Err(overflow());
    }
    if has_year && has_month && has_day && tm.mday > days_in_month(tm.year, tm.mon) {
        return Err(overflow());
    }
    if !(0..24).contains(&tm.hour)
        || !(0..60).contains(&tm.min)
        || !(0..60).contains(&tm.sec)
        || !(0..USECS_PER_SEC).contains(&fsec)
    {
        return Err(overflow());
    }
    let east = if f.tzsign != 0 {
        if !(0..=MAX_TZDISP_HOUR).contains(&f.tzh) || !(0..60).contains(&f.tzm) {
            return Err(Refusal::new(
                "22009",
                format!("time zone displacement out of range: \"{text}\""),
            ));
        }
        Some(f.tzsign * (f.tzh * 60 + f.tzm) * 60)
    } else {
        match f.zone {
            Some(NamedZone::Fixed(east)) => Some(east),
            Some(NamedZone::Zone(zone)) => Some(zone_offset(&zone, local(&tm, 0))),
            None => None,
        }
    };
    Ok(Parsed {
        tm,
        fsec,
        east,
        fprec: f.ff,
    })
}

/// The local time of `tm`, in microseconds since 1970; past i64 saturated (refused later).
fn local(tm: &Tm, fsec: i64) -> i64 {
    let day = date2j(tm.year, tm.mon, tm.mday) - i64::from(UNIX_EPOCH_JDATE);
    let time = ((i64::from(tm.hour) * 60 + i64::from(tm.min)) * 60 + i64::from(tm.sec))
        * USECS_PER_SEC
        + fsec;
    day.saturating_mul(USECS_PER_DAY).saturating_add(time)
}

/// AdjustTimestampForTypmod: rounded to `precision` digits, half away from zero from Postgres's
/// epoch, 2000-01-01.
pub(crate) fn round(micros: i64, precision: i32) -> i64 {
    if !(0..6).contains(&precision) {
        return micros;
    }
    const PG_EPOCH: i64 = 946_684_800 * USECS_PER_SEC;
    let scale = 10i64.pow(6 - precision as u32);
    let pg = micros - PG_EPOCH;
    let rounded = match pg >= 0 {
        true => (pg + scale / 2) / scale * scale,
        false => -((-pg + scale / 2) / scale * scale),
    };
    rounded + PG_EPOCH
}

/// to_timestamp(text, format): the instant, in the input's zone or the session's.
fn timestamp(text: &str, format: &str, nodes: &[Node], cx: &Context) -> Result<i64, Refusal> {
    let parsed = to_tm(format, nodes, text, false)?;
    let out_of_range = || Refusal::new("22008", "timestamp out of range");
    if !valid_julian(parsed.tm.year, parsed.tm.mon) {
        return Err(out_of_range());
    }
    let local = local(&parsed.tm, parsed.fsec);
    let east = match (parsed.east, &cx.zone) {
        (Some(east), _) => east,
        (None, Some(zone)) => zone_offset(zone, local),
        (None, None) => 0,
    };
    let utc = local
        .checked_sub(i64::from(east) * USECS_PER_SEC)
        .filter(|&v| valid_timestamp(v) && v != i64::MAX && v != i64::MIN)
        .ok_or_else(out_of_range)?;
    Ok(match parsed.fprec {
        0 => utc,
        precision => round(utc, precision),
    })
}

/// to_date(text, format): the day, in days since 1970.
fn date(text: &str, format: &str, nodes: &[Node]) -> Result<i32, Refusal> {
    let tm = to_tm(format, nodes, text, false)?.tm;
    date_days(tm.year, tm.mon, tm.mday)
        .ok_or_else(|| Refusal::new("22008", format!("date out of range: \"{text}\"")))
}

/// A datetime value of the type its format spells (parse_datetime): days since 1970; microseconds
/// since midnight; a local time in microseconds since 1970; a time or an instant (UTC) with the
/// offset east, in seconds, the input gave.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Typed {
    Date(i32),
    Time(i64),
    TimeTz(i64, i32),
    Timestamp(i64),
    TimestampTz(i64, i32),
}

/// DCH_datetime_type: whether the format has date fields, time fields and zone fields. IW is in
/// none of them, as in Postgres.
fn datetime_type(nodes: &[Node]) -> (bool, bool, bool) {
    use Key::*;
    let (mut dated, mut timed, mut zoned) = (false, false, false);
    for node in nodes {
        let Node::Action { key, .. } = node else {
            continue;
        };
        match key {
            AMDot | PMDot | LowerAMDot | LowerPMDot | AM | PM | LowerAM | LowerPM | HH | HH12
            | HH24 | MI | SS | MS | US | FF1 | FF2 | FF3 | FF4 | FF5 | FF6 | SSSS => timed = true,
            LowerTZ | TZ | OF | TZH | TZM => zoned = true,
            FX | IW => {}
            _ => dated = true,
        }
    }
    (dated, timed, zoned)
}

/// AdjustTimeForTypmod: a time rounded to `precision` digits, half up.
pub(crate) fn round_time(micros: i64, precision: i32) -> i64 {
    match precision {
        0..6 => {
            let scale = 10i64.pow(6 - precision as u32);
            (micros + scale / 2) / scale * scale
        }
        _ => micros,
    }
}

/// parse_datetime in standard mode: `text` read by `format` (its nodes `nodes`, which parse_std
/// made), a value of the type the format's fields make, FF's precision applied.
pub(crate) fn parse_datetime(text: &str, format: &str, nodes: &[Node]) -> Result<Typed, Refusal> {
    let parsed = to_tm(format, nodes, text, true)?;
    let tm = &parsed.tm;
    let local = || {
        let out_of_range = |name| Refusal::new("22008", format!("{name} out of range"));
        let name = match datetime_type(nodes).2 {
            true => "timestamptz",
            false => "timestamp",
        };
        let at = local(tm, parsed.fsec);
        match valid_julian(tm.year, tm.mon) && valid_timestamp(at) && at != i64::MAX {
            true => Ok(at),
            false => Err(out_of_range(name)),
        }
    };
    // Standard mode reads a field for every node, so a zoned format has its offset (Postgres
    // asserts the same: its "missing time zone" errors are for to_timestamp's other callers).
    let east = || {
        parsed
            .east
            .expect("a zoned format read in standard mode has an offset")
    };
    let time = || {
        let time = ((i64::from(tm.hour) * 60 + i64::from(tm.min)) * 60 + i64::from(tm.sec))
            * USECS_PER_SEC
            + parsed.fsec;
        match parsed.fprec {
            0 => time,
            precision => round_time(time, precision),
        }
    };
    let precision = |micros| match parsed.fprec {
        0 => micros,
        precision => round(micros, precision),
    };
    Ok(match datetime_type(nodes) {
        (true, true, true) => {
            let east = east();
            let utc = local()?
                .checked_sub(i64::from(east) * USECS_PER_SEC)
                .filter(|&v| valid_timestamp(v))
                .ok_or_else(|| Refusal::new("22008", "timestamptz out of range"))?;
            Typed::TimestampTz(precision(utc), east)
        }
        (true, true, false) => Typed::Timestamp(precision(local()?)),
        (true, false, true) => return Err(invalid("datetime format is zoned but not timed")),
        (true, false, false) => Typed::Date(
            date_days(tm.year, tm.mon, tm.mday)
                .ok_or_else(|| Refusal::new("22008", format!("date out of range: \"{text}\"")))?,
        ),
        (false, true, true) => Typed::TimeTz(time(), east()),
        (false, true, false) => Typed::Time(time()),
        (false, false, _) => return Err(invalid("datetime format is not dated and not timed")),
    })
}

/// Both arguments text, as Postgres has to_date and to_timestamp of (text, text) only.
pub(crate) fn coerce_text(name: &str, types: &[DataType]) -> DfResult<Vec<DataType>> {
    let text = |t: &DataType| {
        matches!(
            t,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
        )
    };
    match types {
        [a, b] if text(a) && text(b) => Ok(vec![DataType::Utf8, DataType::Utf8]),
        types => {
            let types: Vec<String> = types.iter().map(ToString::to_string).collect();
            plan_err!("function {name}({}) does not exist", types.join(", "))
        }
    }
}

/// Each row's text read by its format, None where either is NULL. The format is a literal almost
/// always: parsed once.
fn each<T>(
    args: &ScalarFunctionArgs,
    read: impl Fn(&str, &str, &[Node]) -> Result<T, Refusal>,
) -> DfResult<(bool, Vec<Option<T>>)> {
    let scalar = args
        .args
        .iter()
        .all(|a| matches!(a, ColumnarValue::Scalar(_)));
    let rows = if scalar { 1 } else { args.number_rows };
    let texts = cast(&args.args[0].to_array(rows)?, &DataType::Utf8)?;
    let formats = cast(&args.args[1].to_array(rows)?, &DataType::Utf8)?;
    let (texts, formats) = (texts.as_string::<i32>(), formats.as_string::<i32>());
    let mut parsed: Option<(String, Vec<Node>)> = None;
    let values = (0..rows)
        .map(|i| {
            if texts.is_null(i) || formats.is_null(i) {
                return Ok(None);
            }
            let format = formats.value(i);
            if parsed.as_ref().is_none_or(|(f, _)| f != format) {
                parsed = Some((format.to_owned(), parse(format)));
            }
            let nodes = &parsed.as_ref().expect("parsed above").1;
            read(texts.value(i), format, nodes).map(Some)
        })
        .collect::<Result<_, Refusal>>()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    Ok((scalar, values))
}

fn output(scalar: bool, array: ArrayRef) -> DfResult<ColumnarValue> {
    Ok(match scalar {
        true => ColumnarValue::Scalar(ScalarValue::try_from_array(&array, 0)?),
        false => ColumnarValue::Array(array),
    })
}

/// to_timestamp(text, format), which datefns's to_timestamp hands its calls of two arguments: a
/// timestamptz.
pub(crate) fn timestamps(args: &ScalarFunctionArgs) -> DfResult<ColumnarValue> {
    let cx = Context::of(&args.config_options);
    let (scalar, values) = each(args, |text, format, nodes| {
        timestamp(text, format, nodes, &cx)
    })?;
    output(
        scalar,
        Arc::new(TimestampMicrosecondArray::from(values).with_timezone("UTC")),
    )
}

/// `to_date(text, format)`, in place of DataFusion's.
pub fn to_date() -> ScalarUDF {
    ScalarUDF::new_from_impl(ToDate {
        signature: Signature::user_defined(Volatility::Stable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ToDate {
    signature: Signature,
}

impl ScalarUDFImpl for ToDate {
    fn name(&self) -> &str {
        "to_date"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        coerce_text("to_date", types)
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Date32)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let (scalar, values) = each(&args, date)?;
        output(scalar, Arc::new(Date32Array::from(values)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(text: &str, format: &str) -> Result<String, &'static str> {
        let cx = Context::default();
        let micros = timestamp(text, format, &parse(format), &cx).map_err(|e| e.code)?;
        let at = chrono::DateTime::from_timestamp_micros(micros).expect("in chrono's range");
        Ok(at.format("%Y-%m-%d %H:%M:%S%.f").to_string())
    }

    // Postgres 17's answers, in UTC.
    #[test]
    fn reads_as_postgres() {
        assert_eq!(
            at("  2021 - 03 - 04", "YYYY-MM-DD").unwrap(),
            "2021-03-04 00:00:00"
        );
        assert_eq!(
            at("2021/03/04", "FXYYYY-MM-DD").unwrap(),
            "2021-03-04 00:00:00"
        );
        assert_eq!(
            at("Thursday 04 mar 21", "Day DD Mon YY").unwrap(),
            "2021-03-04 00:00:00"
        );
        assert_eq!(at("1,999 060", "Y,YYY DDD").unwrap(), "1999-03-01 00:00:00");
        assert_eq!(at("21 20", "CC YY").unwrap(), "2020-01-01 00:00:00");
        assert_eq!(
            at("2021 10 7", "IYYY IW ID").unwrap(),
            "2021-03-14 00:00:00"
        );
        assert_eq!(at("12:30 p.m.", "HH:MI p.m.").unwrap()[11..], *"12:30:00");
        assert_eq!(at("05.012", "SS.MS").unwrap()[17..], *"05.012");
        assert_eq!(at("05.99999", "SS.FF4").unwrap()[17..], *"06");
        assert_eq!(
            at("2021-03-04 05:06-05", "YYYY-MM-DD HH24:MITZH").unwrap(),
            "2021-03-04 10:06:00"
        );
        assert_eq!(
            at("2021-03-04 05:06 EST", "YYYY-MM-DD HH24:MI TZ").unwrap(),
            "2021-03-04 10:06:00"
        );
        assert_eq!(at("2021 366", "YYYY DDD"), Err("22008"));
        assert_eq!(
            at("2021-03-04 13:06 pm", "YYYY-MM-DD HH12:MI pm"),
            Err("22007")
        );
        assert_eq!(at("2021 03 09", "YYYY MM IW"), Err("22007"));
        assert_eq!(at("05:06 +16", "HH24:MI TZH"), Err("22009"));
        assert_eq!(at("2021-03-04 5", "YYYY-MM-DD HH24MI"), Err("22007"));
    }
}
