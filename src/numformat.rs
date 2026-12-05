//! to_char of numbers and to_number as Postgres 17's formatting.c computes them: parse_format of
//! NUM_keywords with NUMDesc_prepare, NUM_processor, and the to_char of each type (int4_to_char,
//! int8_to_char, float4_to_char, float8_to_char, numeric_to_char). DataFusion's to_char took no
//! number, and it has no to_number.
//!
//! The processor is ported as the C writes it, byte by byte, quirks included: what it writes past
//! the number's end is a NUL, at which Postgres's strlen ends the text. The locale is en_US.UTF-8's,
//! the Postgres image's (L is `$`, G `,`, D `.`): strata has no lc_numeric or lc_monetary.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, FieldRef, Float32Type, Float64Type, Int32Type, Int64Type,
};
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue, plan_err};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use num_bigint::BigInt;
use num_traits::{Signed, Zero};

use crate::numeric::Num;
use crate::server::Refusal;
use crate::types::PgType;

/// The name of to_char of numeric's text, which numeric.rs's rule puts in place of to_char.
pub(crate) const NUMERIC_TO_CHAR: &str = "strata_numeric_to_char";

/// DBL_DIG and FLT_DIG: the digits a float8 or float4 shows at most.
const DBL_DIG: i32 = 15;
const FLT_DIG: i32 = 6;

// ---------------------------------------------------------------------------------------------
// the format: NUM_keywords and NUMDesc_prepare

#[allow(clippy::upper_case_acronyms)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Key {
    Comma,
    Dec,
    Zero,
    Nine,
    B,
    C,
    D,
    E,
    FM,
    G,
    L,
    MI,
    PL,
    PR,
    RN,
    LowerRN,
    SG,
    SP,
    S,
    TH,
    LowerTH,
    V,
}

/// NUM_keywords, in its order: the first that the text starts with is the one.
const KEYWORDS: &[(&str, Key)] = {
    use Key::*;
    &[
        (",", Comma),
        (".", Dec),
        ("0", Zero),
        ("9", Nine),
        ("B", B),
        ("C", C),
        ("D", D),
        ("EEEE", E),
        ("FM", FM),
        ("G", G),
        ("L", L),
        ("MI", MI),
        ("PL", PL),
        ("PR", PR),
        ("RN", RN),
        ("SG", SG),
        ("SP", SP),
        ("S", S),
        ("TH", TH),
        ("V", V),
        ("b", B),
        ("c", C),
        ("d", D),
        ("eeee", E),
        ("fm", FM),
        ("g", G),
        ("l", L),
        ("mi", MI),
        ("pl", PL),
        ("pr", PR),
        ("rn", LowerRN),
        ("sg", SG),
        ("sp", SP),
        ("s", S),
        ("th", LowerTH),
        ("v", V),
    ]
};

#[derive(Debug, PartialEq)]
enum Node {
    Action(Key),
    /// Written as it is by to_char; to_number skips one character of the input for it.
    Char(String),
}

const DECIMAL: i32 = 1 << 1;
const LDECIMAL: i32 = 1 << 2;
const ZERO: i32 = 1 << 3;
const BLANK: i32 = 1 << 4;
const FILLMODE: i32 = 1 << 5;
const LSIGN: i32 = 1 << 6;
const BRACKET: i32 = 1 << 7;
const MINUS: i32 = 1 << 8;
const PLUS: i32 = 1 << 9;
const ROMAN: i32 = 1 << 10;
const MULTI: i32 = 1 << 11;
const PLUS_POST: i32 = 1 << 12;
const MINUS_POST: i32 = 1 << 13;
const EEEE: i32 = 1 << 14;

const LSIGN_PRE: i32 = -1;
const LSIGN_POST: i32 = 1;
const LSIGN_NONE: i32 = 0;

/// NUMDesc: what the format says of the number.
#[derive(Clone, Debug, Default)]
struct Desc {
    pre: i32,
    post: i32,
    lsign: i32,
    flag: i32,
    pre_lsign_num: i32,
    multi: i32,
    zero_start: i32,
    zero_end: i32,
}

impl Desc {
    fn is(&self, flag: i32) -> bool {
        self.flag & flag != 0
    }
}

fn syntax(message: &str) -> Refusal {
    Refusal::new("42601", message)
}

/// NUMDesc_prepare: a keyword's part in the description; a combination Postgres refuses.
fn prepare(num: &mut Desc, key: Key) -> Result<(), Refusal> {
    if num.is(EEEE) && key != Key::E {
        return Err(syntax("\"EEEE\" must be the last pattern used"));
    }
    match key {
        Key::Nine => {
            if num.is(BRACKET) {
                return Err(syntax("\"9\" must be ahead of \"PR\""));
            }
            if num.is(MULTI) {
                num.multi += 1;
            } else if num.is(DECIMAL) {
                num.post += 1;
            } else {
                num.pre += 1;
            }
        }
        Key::Zero => {
            if num.is(BRACKET) {
                return Err(syntax("\"0\" must be ahead of \"PR\""));
            }
            if !num.is(ZERO) && !num.is(DECIMAL) {
                num.flag |= ZERO;
                num.zero_start = num.pre + 1;
            }
            if !num.is(DECIMAL) {
                num.pre += 1;
            } else {
                num.post += 1;
            }
            num.zero_end = num.pre + num.post;
        }
        Key::B => {
            if num.pre == 0 && num.post == 0 && !num.is(ZERO) {
                num.flag |= BLANK;
            }
        }
        Key::D | Key::Dec => {
            if key == Key::D {
                num.flag |= LDECIMAL;
            }
            if num.is(DECIMAL) {
                return Err(syntax("multiple decimal points"));
            }
            if num.is(MULTI) {
                return Err(syntax("cannot use \"V\" and decimal point together"));
            }
            num.flag |= DECIMAL;
        }
        Key::FM => num.flag |= FILLMODE,
        Key::S => {
            if num.is(LSIGN) {
                return Err(syntax("cannot use \"S\" twice"));
            }
            if num.is(PLUS) || num.is(MINUS) || num.is(BRACKET) {
                return Err(syntax(
                    "cannot use \"S\" and \"PL\"/\"MI\"/\"SG\"/\"PR\" together",
                ));
            }
            if !num.is(DECIMAL) {
                num.lsign = LSIGN_PRE;
                num.pre_lsign_num = num.pre;
                num.flag |= LSIGN;
            } else if num.lsign == LSIGN_NONE {
                num.lsign = LSIGN_POST;
                num.flag |= LSIGN;
            }
        }
        Key::MI => {
            if num.is(LSIGN) {
                return Err(syntax("cannot use \"S\" and \"MI\" together"));
            }
            num.flag |= MINUS;
            if num.is(DECIMAL) {
                num.flag |= MINUS_POST;
            }
        }
        Key::PL => {
            if num.is(LSIGN) {
                return Err(syntax("cannot use \"S\" and \"PL\" together"));
            }
            num.flag |= PLUS;
            if num.is(DECIMAL) {
                num.flag |= PLUS_POST;
            }
        }
        Key::SG => {
            if num.is(LSIGN) {
                return Err(syntax("cannot use \"S\" and \"SG\" together"));
            }
            num.flag |= MINUS | PLUS;
        }
        Key::PR => {
            if num.is(LSIGN) || num.is(PLUS) || num.is(MINUS) {
                return Err(syntax(
                    "cannot use \"PR\" and \"S\"/\"PL\"/\"MI\"/\"SG\" together",
                ));
            }
            num.flag |= BRACKET;
        }
        Key::RN | Key::LowerRN => num.flag |= ROMAN,
        Key::V => {
            if num.is(DECIMAL) {
                return Err(syntax("cannot use \"V\" and decimal point together"));
            }
            num.flag |= MULTI;
        }
        Key::E => {
            if num.is(EEEE) {
                return Err(syntax("cannot use \"EEEE\" twice"));
            }
            if num.flag & (BLANK | FILLMODE | LSIGN | BRACKET | MINUS | PLUS | ROMAN | MULTI) != 0 {
                return Err(
                    syntax("\"EEEE\" is incompatible with other formats").detail(
                        "\"EEEE\" may only be used together with digit and decimal point patterns.",
                    ),
                );
            }
            num.flag |= EEEE;
        }
        Key::Comma | Key::C | Key::G | Key::L | Key::SP | Key::TH | Key::LowerTH => {}
    }
    Ok(())
}

/// parse_format of NUM_keywords: keywords, quoted text, and every other character as it is.
fn parse(format: &str) -> Result<(Vec<Node>, Desc), Refusal> {
    let mut nodes = Vec::new();
    let mut num = Desc::default();
    let mut s = format;
    while !s.is_empty() {
        let first = s.chars().next().expect("not empty");
        if let Some((name, key)) = KEYWORDS
            .iter()
            .filter(|(name, _)| name.starts_with(first))
            .find(|(name, _)| s.starts_with(name))
        {
            prepare(&mut num, *key)?;
            nodes.push(Node::Action(*key));
            s = &s[name.len()..];
            continue;
        }
        if let Some(quoted) = s.strip_prefix('"') {
            // A double-quoted literal; a backslash quotes the next character.
            let mut chars = quoted.char_indices();
            let mut end = quoted.len();
            while let Some((at, c)) = chars.next() {
                match c {
                    '"' => {
                        end = at + 1;
                        break;
                    }
                    '\\' if at + 1 < quoted.len() => {
                        if let Some((_, next)) = chars.next() {
                            nodes.push(Node::Char(next.to_string()));
                        }
                    }
                    c => nodes.push(Node::Char(c.to_string())),
                }
            }
            s = &quoted[end.min(quoted.len())..];
            continue;
        }
        // Outside quotes, a backslash is special only before a double quote.
        if let Some(rest) = s.strip_prefix('\\')
            && rest.starts_with('"')
        {
            s = rest;
        }
        let c = s.chars().next().expect("not empty");
        nodes.push(Node::Char(c.to_string()));
        s = &s[c.len_utf8()..];
    }
    Ok((nodes, num))
}

// ---------------------------------------------------------------------------------------------
// NUM_processor

/// en_US.UTF-8's lconv: the signs, the decimal point, the thousands separator, the currency.
const NEGATIVE_SIGN: &[u8] = b"-";
const POSITIVE_SIGN: &[u8] = b"+";
const DECIMAL_POINT: &[u8] = b".";
const THOUSANDS_SEP: &[u8] = b",";
const CURRENCY: &[u8] = b"$";

/// NUMProc. Byte offsets stand for the C's pointers; a read past the number or the input is the
/// NUL the C finds there.
struct Proc<'a> {
    num: Desc,
    is_to_char: bool,
    sign: u8,
    sign_wrote: bool,
    num_count: i32,
    num_in: bool,
    num_curr: i32,
    out_pre_spaces: i32,
    read_dec: bool,
    read_post: i32,
    read_pre: i32,
    number: Vec<u8>,
    number_p: usize,
    /// to_char's output.
    out: Vec<u8>,
    /// to_number's input.
    input: &'a [u8],
    at: usize,
    last_relevant: Option<usize>,
}

impl Proc<'_> {
    fn nb(&self, i: usize) -> u8 {
        self.number.get(i).copied().unwrap_or(0)
    }

    fn ib(&self, i: usize) -> u8 {
        self.input.get(i).copied().unwrap_or(0)
    }

    fn set_number(&mut self, i: usize, c: u8) {
        if i >= self.number.len() {
            self.number.resize(i + 1, 0);
        }
        self.number[i] = c;
    }

    /// OVERLOAD_TEST: at the input's end.
    fn overload(&self) -> bool {
        self.at >= self.input.len()
    }

    /// AMOUNT_TEST: at least `s` bytes of input left.
    fn amount(&self, s: usize) -> bool {
        self.at + s <= self.input.len()
    }

    fn starts(&self, pattern: &[u8]) -> bool {
        self.amount(pattern.len()) && self.input[self.at..].starts_with(pattern)
    }

    /// IS_PREDEC_SPACE: a zero before the point that "9.9" writes as a space.
    fn predec_space(&self) -> bool {
        !self.num.is(ZERO) && self.number_p == 0 && self.nb(0) == b'0' && self.num.post != 0
    }

    fn last_relevant_is_point(&self) -> bool {
        self.last_relevant.is_some_and(|i| self.nb(i) == b'.')
    }

    /// The number's text from `from` to its NUL.
    fn number_text(&self, from: usize) -> &[u8] {
        let rest = self.number.get(from..).unwrap_or_default();
        &rest[..rest.iter().position(|&c| c == 0).unwrap_or(rest.len())]
    }

    /// NUM_numpart_from_char.
    fn numpart_from_char(&mut self, key: Key) {
        if self.overload() {
            return;
        }
        if self.ib(self.at) == b' ' {
            self.at += 1;
        }
        if self.overload() {
            return;
        }
        // A sign before the number.
        if self.nb(0) == b' '
            && matches!(key, Key::Zero | Key::Nine)
            && self.read_pre + self.read_post == 0
        {
            if self.num.is(LSIGN) && self.num.lsign == LSIGN_PRE {
                if self.starts(NEGATIVE_SIGN) {
                    self.at += NEGATIVE_SIGN.len();
                    self.set_number(0, b'-');
                } else if self.starts(POSITIVE_SIGN) {
                    self.at += POSITIVE_SIGN.len();
                    self.set_number(0, b'+');
                }
            } else {
                let c = self.ib(self.at);
                if c == b'-' || (self.num.is(BRACKET) && c == b'<') {
                    self.set_number(0, b'-');
                    self.at += 1;
                } else if c == b'+' {
                    self.set_number(0, b'+');
                    self.at += 1;
                }
            }
        }
        if self.overload() {
            return;
        }
        // A digit or the decimal point.
        let mut isread = false;
        if self.ib(self.at).is_ascii_digit() {
            if self.read_dec && self.read_post == self.num.post {
                return;
            }
            self.set_number(self.number_p, self.ib(self.at));
            self.number_p += 1;
            if self.read_dec {
                self.read_post += 1;
            } else {
                self.read_pre += 1;
            }
            isread = true;
        } else if self.num.is(DECIMAL) && !self.read_dec && self.starts(DECIMAL_POINT) {
            self.at += DECIMAL_POINT.len() - 1;
            self.set_number(self.number_p, b'.');
            self.number_p += 1;
            self.read_dec = true;
            isread = true;
        }
        if self.overload() {
            return;
        }
        // A sign behind the last digit.
        if self.nb(0) == b' ' && self.read_pre + self.read_post > 0 {
            if self.num.is(LSIGN)
                && isread
                && self.at + 1 < self.input.len()
                && !self.ib(self.at + 1).is_ascii_digit()
            {
                let tmp = self.at;
                self.at += 1;
                if self.starts(NEGATIVE_SIGN) {
                    self.at += NEGATIVE_SIGN.len() - 1;
                    self.set_number(0, b'-');
                } else if self.starts(POSITIVE_SIGN) {
                    self.at += POSITIVE_SIGN.len() - 1;
                    self.set_number(0, b'+');
                }
                if self.nb(0) == b' ' {
                    self.at = tmp;
                }
            } else if !isread && !self.num.is(LSIGN) && (self.num.is(PLUS) || self.num.is(MINUS)) {
                let c = self.ib(self.at);
                if c == b'-' || c == b'+' {
                    self.set_number(0, c);
                }
            }
        }
    }

    /// NUM_numpart_to_char: a digit, a zero, a space or the point, and the sign before or after.
    fn numpart_to_char(&mut self, key: Key) {
        if self.num.is(ROMAN) {
            return;
        }
        self.num_in = false;
        // The sign, before the first digit written.
        if !self.sign_wrote
            && (self.num_curr >= self.out_pre_spaces
                || (self.num.is(ZERO) && self.num.zero_start == self.num_curr))
            && (!self.predec_space() || self.last_relevant_is_point())
        {
            if self.num.is(LSIGN) {
                if self.num.lsign == LSIGN_PRE {
                    let sign = if self.sign == b'-' {
                        NEGATIVE_SIGN
                    } else {
                        POSITIVE_SIGN
                    };
                    self.out.extend_from_slice(sign);
                    self.sign_wrote = true;
                }
            } else if self.num.is(BRACKET) {
                self.out.push(if self.sign == b'+' { b' ' } else { b'<' });
                self.sign_wrote = true;
            } else if self.sign == b'+' {
                if !self.num.is(FILLMODE) {
                    self.out.push(b' ');
                }
                self.sign_wrote = true;
            } else if self.sign == b'-' {
                self.out.push(b'-');
                self.sign_wrote = true;
            }
        }
        if matches!(key, Key::Nine | Key::Zero | Key::D | Key::Dec) {
            if self.num_curr < self.out_pre_spaces
                && (self.num.zero_start > self.num_curr || !self.num.is(ZERO))
            {
                if !self.num.is(FILLMODE) {
                    self.out.push(b' ');
                }
            } else if self.num.is(ZERO)
                && self.num_curr < self.out_pre_spaces
                && self.num.zero_start <= self.num_curr
            {
                self.out.push(b'0');
                self.num_in = true;
            } else {
                if self.nb(self.number_p) == b'.' {
                    // FM9.9 of a whole number writes the point too ('n.'), as Oracle does.
                    if !self.last_relevant_is_point() || self.num.is(FILLMODE) {
                        self.out.extend_from_slice(DECIMAL_POINT);
                    }
                } else if self
                    .last_relevant
                    .is_some_and(|last| self.number_p > last && key != Key::Zero)
                {
                    // FM drops the zeros after the last relevant digit.
                } else if self.predec_space() {
                    // '0.1' -- 9.9 --> '  .1', and FM9.9 of 0 '0.'.
                    if !self.num.is(FILLMODE) {
                        self.out.push(b' ');
                    } else if self.last_relevant_is_point() {
                        self.out.push(b'0');
                    }
                } else {
                    self.out.push(self.nb(self.number_p));
                    self.num_in = true;
                }
                if self.nb(self.number_p) != 0 {
                    self.number_p += 1;
                }
            }
            let mut end = self.num_count
                + i32::from(self.out_pre_spaces != 0)
                + i32::from(self.num.is(DECIMAL));
            if self.last_relevant == Some(self.number_p) {
                end = self.num_curr;
            }
            if self.num_curr + 1 == end {
                if self.sign_wrote && self.num.is(BRACKET) {
                    self.out.push(if self.sign == b'+' { b' ' } else { b'>' });
                } else if self.num.is(LSIGN) && self.num.lsign == LSIGN_POST {
                    let sign = if self.sign == b'-' {
                        NEGATIVE_SIGN
                    } else {
                        POSITIVE_SIGN
                    };
                    self.out.extend_from_slice(sign);
                }
            }
        }
        self.num_curr += 1;
    }

    /// NUM_eat_non_data_chars: past `n` characters of the input that are no number's.
    fn eat_non_data_chars(&mut self, n: usize) {
        for _ in 0..n {
            if self.overload() || b"0123456789.,+-".contains(&self.ib(self.at)) {
                break;
            }
            self.skip_char();
        }
    }

    /// pg_mblen_range: past one character of the input.
    fn skip_char(&mut self) {
        let len = match self.ib(self.at) {
            c if c < 0x80 => 1,
            c if c >= 0xf0 => 4,
            c if c >= 0xe0 => 3,
            _ => 2,
        };
        self.at = (self.at + len).min(self.input.len());
    }

    /// NUM_processor's loop over the format.
    fn run(&mut self, nodes: &[Node]) -> Result<(), Refusal> {
        for node in nodes {
            if !self.is_to_char && self.overload() {
                break;
            }
            let key = match node {
                Node::Char(text) => {
                    if self.is_to_char {
                        self.out.extend_from_slice(text.as_bytes());
                    } else {
                        self.skip_char();
                    }
                    continue;
                }
                Node::Action(key) => *key,
            };
            // A case that writes or reads one character ends past it (the C's inout_p++).
            match key {
                Key::Nine | Key::Zero | Key::Dec | Key::D => {
                    if self.is_to_char {
                        self.numpart_to_char(key);
                        continue;
                    }
                    self.numpart_from_char(key);
                }
                Key::Comma => {
                    if self.is_to_char {
                        if !self.num_in {
                            if self.num.is(FILLMODE) {
                                continue;
                            }
                            self.out.push(b' ');
                        } else {
                            self.out.push(b',');
                        }
                        continue;
                    }
                    // num_in is to_char's: to_number never sets it.
                    if !self.num_in && self.num.is(FILLMODE) {
                        continue;
                    }
                    if self.ib(self.at) != b',' {
                        continue;
                    }
                }
                Key::G => {
                    if self.is_to_char {
                        if !self.num_in {
                            if self.num.is(FILLMODE) {
                                continue;
                            }
                            self.out
                                .extend(std::iter::repeat_n(b' ', THOUSANDS_SEP.len()));
                        } else {
                            self.out.extend_from_slice(THOUSANDS_SEP);
                        }
                        continue;
                    }
                    if !self.num_in && self.num.is(FILLMODE) {
                        continue;
                    }
                    if self.starts(THOUSANDS_SEP) {
                        self.at += THOUSANDS_SEP.len() - 1;
                    } else {
                        continue;
                    }
                }
                Key::L => {
                    if self.is_to_char {
                        self.out.extend_from_slice(CURRENCY);
                    } else {
                        self.eat_non_data_chars(CURRENCY.len());
                    }
                    continue;
                }
                Key::RN | Key::LowerRN => {
                    let mut roman = self.number_text(self.number_p).to_vec();
                    if key == Key::LowerRN {
                        roman.make_ascii_lowercase();
                    }
                    if !self.num.is(FILLMODE) {
                        let pad = 15usize.saturating_sub(roman.len());
                        self.out.extend(std::iter::repeat_n(b' ', pad));
                    }
                    self.out.extend_from_slice(&roman);
                    continue;
                }
                Key::TH | Key::LowerTH => {
                    if self.num.is(ROMAN)
                        || self.nb(0) == b'#'
                        || self.sign == b'-'
                        || self.num.is(DECIMAL)
                    {
                        continue;
                    }
                    if self.is_to_char {
                        let suffix = th(self.number_text(0), key == Key::TH)?;
                        self.out.extend_from_slice(suffix.as_bytes());
                    } else {
                        // Every 'TH' takes two characters.
                        self.eat_non_data_chars(2);
                    }
                    continue;
                }
                Key::MI | Key::PL => {
                    let mine = if key == Key::MI { b'-' } else { b'+' };
                    if self.is_to_char {
                        if self.sign == mine {
                            self.out.push(mine);
                        } else if self.num.is(FILLMODE) {
                            continue;
                        } else {
                            self.out.push(b' ');
                        }
                        continue;
                    }
                    if self.ib(self.at) == mine {
                        self.set_number(0, mine);
                    } else {
                        self.eat_non_data_chars(1);
                        continue;
                    }
                }
                Key::SG => {
                    if self.is_to_char {
                        self.out.push(self.sign);
                        continue;
                    }
                    match self.ib(self.at) {
                        c @ (b'-' | b'+') => self.set_number(0, c),
                        _ => {
                            self.eat_non_data_chars(1);
                            continue;
                        }
                    }
                }
                Key::B | Key::C | Key::E | Key::FM | Key::PR | Key::SP | Key::S | Key::V => {
                    continue;
                }
            }
            self.at += 1;
        }
        Ok(())
    }
}

/// get_th: the ordinal suffix of the number's text.
fn th(number: &[u8], upper: bool) -> Result<&'static str, Refusal> {
    let Some(&last) = number.last().filter(|c| c.is_ascii_digit()) else {
        return Err(Refusal::new(
            "22P02",
            format!("\"{}\" is not a number", String::from_utf8_lossy(number)),
        ));
    };
    let teen = number.len() > 1 && number[number.len() - 2] == b'1';
    let suffix = match (teen, last) {
        (false, b'1') => "st",
        (false, b'2') => "nd",
        (false, b'3') => "rd",
        _ => "th",
    };
    Ok(if upper {
        match suffix {
            "st" => "ST",
            "nd" => "ND",
            "rd" => "RD",
            _ => "TH",
        }
    } else {
        suffix
    })
}

/// NUM_processor for to_char: the number's text, its spaces before, and its sign.
fn processor_to_char(
    nodes: &[Node],
    mut num: Desc,
    number: Vec<u8>,
    out_pre_spaces: i32,
    sign: u8,
) -> Result<String, Refusal> {
    if num.zero_start != 0 {
        num.zero_start -= 1;
    }
    let mut p = Proc {
        num,
        is_to_char: true,
        sign,
        sign_wrote: false,
        num_count: 0,
        num_in: false,
        num_curr: 0,
        out_pre_spaces: 0,
        read_dec: false,
        read_post: 0,
        read_pre: 0,
        number,
        number_p: 0,
        out: Vec::new(),
        input: b"",
        at: 0,
        last_relevant: None,
    };
    if p.num.is(ROMAN) {
        p.num.lsign = 0;
        p.num.pre_lsign_num = 0;
        p.num.post = 0;
        p.num.pre = 0;
        p.sign = 0;
        p.num.flag = (p.num.flag & FILLMODE) | ROMAN;
    }
    if p.num.is(PLUS) || p.num.is(MINUS) {
        // MI, PL and SG write the sign themselves; PL alone needs it written by the number too.
        p.sign_wrote = !(p.num.is(PLUS) && !p.num.is(MINUS));
    } else {
        if p.sign != b'-' && p.num.is(FILLMODE) {
            p.num.flag &= !BRACKET;
        }
        p.sign_wrote = p.sign == b'+' && p.num.is(FILLMODE) && !p.num.is(LSIGN);
        if p.num.lsign == LSIGN_PRE && p.num.pre == p.num.pre_lsign_num {
            p.num.lsign = LSIGN_POST;
        }
    }
    p.num_count = p.num.post + p.num.pre - 1;
    p.out_pre_spaces = out_pre_spaces;
    if p.num.is(FILLMODE) && p.num.is(DECIMAL) {
        // get_last_relevant_decnum: the last digit after the point that is not a zero, or the
        // point; but no digit before a '0' of the format.
        p.last_relevant = p.number.iter().position(|&c| c == b'.').map(|point| {
            (point + 1..p.number.len())
                .rfind(|&i| p.number[i] != b'0')
                .unwrap_or(point)
        });
        if let Some(last) = p.last_relevant
            && p.num.zero_end > p.out_pre_spaces
        {
            let last_zero = (p.number.len() as i32 - 1).min(p.num.zero_end - p.out_pre_spaces);
            if (last as i32) < last_zero {
                p.last_relevant = Some(last_zero as usize);
            }
        }
    }
    if !p.sign_wrote && p.out_pre_spaces == 0 {
        p.num_count += 1;
    }
    p.run(nodes)?;
    // The text ends at the first NUL, as Postgres's strlen ends it.
    let end = p.out.iter().position(|&c| c == 0).unwrap_or(p.out.len());
    Ok(String::from_utf8_lossy(&p.out[..end]).into_owned())
}

/// NUM_processor for to_number: the number's text it read (a sign or a space first), and the
/// digits read after the point.
fn processor_to_number(
    nodes: &[Node],
    mut num: Desc,
    input: &[u8],
) -> Result<(String, Desc), Refusal> {
    if num.zero_start != 0 {
        num.zero_start -= 1;
    }
    if num.is(EEEE) {
        return Err(Refusal::unsupported("\"EEEE\" not supported for input"));
    }
    if num.is(ROMAN) {
        return Err(Refusal::unsupported("\"RN\" not supported for input"));
    }
    let mut p = Proc {
        num,
        is_to_char: false,
        sign: 0,
        sign_wrote: false,
        num_count: 0,
        num_in: false,
        num_curr: 0,
        out_pre_spaces: 0,
        read_dec: false,
        read_post: 0,
        read_pre: 0,
        number: vec![b' '],
        number_p: 1,
        out: Vec::new(),
        input,
        at: 0,
        last_relevant: None,
    };
    p.num_count = p.num.post + p.num.pre - 1;
    p.run(nodes)?;
    // A point last is dropped.
    let end = match p.nb(p.number_p - 1) {
        b'.' => p.number_p - 1,
        _ => p.number_p,
    };
    p.number.resize(end, 0);
    let text = String::from_utf8_lossy(p.number_text(0)).into_owned();
    p.num.post = p.read_post;
    Ok((text, p.num))
}

// ---------------------------------------------------------------------------------------------
// to_char of each type

/// A number to_char takes, as Postgres's function of its type has it.
pub(crate) enum Number {
    Int4(i32),
    Int8(i64),
    Float4(f32),
    Float8(f64),
    Numeric(Num),
}

fn integer_out_of_range() -> Refusal {
    Refusal::new("22003", "integer out of range")
}

/// int_to_roman: I to MMMCMXCIX, fifteen '#' outside 1 to 3999.
fn int_to_roman(number: i32) -> Vec<u8> {
    const RM1: [&str; 9] = ["I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX"];
    const RM10: [&str; 9] = ["X", "XX", "XXX", "XL", "L", "LX", "LXX", "LXXX", "XC"];
    const RM100: [&str; 9] = ["C", "CC", "CCC", "CD", "D", "DC", "DCC", "DCCC", "CM"];
    if !(1..=3999).contains(&number) {
        return vec![b'#'; 15];
    }
    let digits = number.to_string();
    let mut out = String::new();
    for (i, d) in digits.bytes().enumerate() {
        let len = digits.len() - i;
        let Some(n) = (d - b'0').checked_sub(1) else {
            continue;
        };
        let n = usize::from(n);
        match len {
            4 => out.push_str(&"M".repeat(n + 1)),
            3 => out.push_str(RM100[n]),
            2 => out.push_str(RM10[n]),
            _ => out.push_str(RM1[n]),
        }
    }
    out.into_bytes()
}

/// Postgres's psprintf of `%.*f` (src/port/snprintf.c): `NaN`, `Infinity` and `-Infinity`, else
/// the C library's text of the exact value rounded half to even.
fn c_fixed(v: f64, precision: usize) -> String {
    match v {
        v if v.is_nan() => "NaN".to_owned(),
        v if v.is_infinite() => if v < 0.0 { "-Infinity" } else { "Infinity" }.to_owned(),
        v => format!("{v:.precision$}"),
    }
}

/// C's `%+.*e`: a sign always, and two digits of exponent at least.
fn c_exponent(v: f64, precision: usize) -> String {
    let text = format!("{v:+.precision$e}");
    let (mantissa, exponent) = text.split_once('e').expect("Rust's exponent format");
    let exponent: i32 = exponent.parse().expect("an exponent");
    let sign = if exponent < 0 { '-' } else { '+' };
    format!("{mantissa}e{sign}{:02}", exponent.abs())
}

/// numeric_out_sci: the significand rounded to `scale` digits after the point and the exponent
/// of the first digit.
fn numeric_out_sci(value: &Num, scale: i32) -> String {
    let Num::Fin(int, from) = value else {
        return value.to_text();
    };
    let exponent = if int.is_zero() {
        0
    } else {
        int.abs().to_string().len() as i64 - 1 - i64::from(*from)
    };
    let scale = scale.max(0) as u32;
    // int × 10^-from ÷ 10^exponent at `scale` digits after the point.
    let shift = i64::from(scale) - i64::from(*from) - exponent;
    let significand = if shift >= 0 {
        int * BigInt::from(10).pow(shift as u32)
    } else {
        let divisor = BigInt::from(10).pow((-shift) as u32);
        let (q, r) = (int / &divisor, int % &divisor);
        if r.abs() * 2 >= divisor {
            q + int.signum()
        } else {
            q
        }
    };
    let significand = Num::Fin(significand, scale).to_text();
    let sign = if exponent < 0 { '-' } else { '+' };
    format!("{significand}e{sign}{:02}", exponent.abs())
}

/// The '#' text of an EEEE number that has no digits: NaN or an infinity.
fn eeee_hashes(num: &Desc) -> Vec<u8> {
    let mut text = vec![b'#'; (num.pre + num.post + 6).max(0) as usize];
    text[0] = b' ';
    if let Some(point) = text.get_mut(num.pre as usize + 1) {
        *point = b'.';
    }
    text
}

/// A number's text before and after the point as the format's digits take it: spaces before, or
/// '#' for every digit when it has too many before the point.
fn digits_for(num: &Desc, numstr: Vec<u8>) -> (Vec<u8>, i32) {
    let pre_len = numstr
        .iter()
        .position(|&c| c == b'.')
        .unwrap_or(numstr.len()) as i32;
    if pre_len < num.pre {
        (numstr, num.pre - pre_len)
    } else if pre_len > num.pre {
        let mut hashes = vec![b'#'; (num.pre + num.post + 1) as usize];
        hashes[num.pre as usize] = b'.';
        (hashes, 0)
    } else {
        (numstr, 0)
    }
}

/// to_char of a number by the parsed format.
fn number_to_char(value: &Number, nodes: &[Node], desc: &Desc) -> Result<String, Refusal> {
    let mut num = desc.clone();
    if num.is(ROMAN) {
        let int = match value {
            Number::Int4(v) => *v,
            Number::Int8(v) => i32::try_from(*v).map_err(|_| integer_out_of_range())?,
            Number::Float4(v) => f64::from(*v).round_ties_even() as i32,
            Number::Float8(v) => v.round_ties_even() as i32,
            Number::Numeric(v) => v.round(0, true).to_int(32, "integer")? as i32,
        };
        return processor_to_char(nodes, num, int_to_roman(int), 0, 0);
    }
    if num.is(EEEE) {
        let post = num.post.max(0) as usize;
        let text = match value {
            Number::Int4(v) => plus_spaced(c_exponent(f64::from(*v), post)),
            Number::Float4(v) if !v.is_finite() => hashes_text(&num),
            Number::Float8(v) if !v.is_finite() => hashes_text(&num),
            Number::Float4(v) => plus_spaced(c_exponent(f64::from(*v), post)),
            Number::Float8(v) => plus_spaced(c_exponent(*v, post)),
            Number::Int8(v) => spaced(numeric_out_sci(&Num::from_i64(*v), num.post)),
            Number::Numeric(v @ Num::Fin(..)) => spaced(numeric_out_sci(v, num.post)),
            Number::Numeric(_) => hashes_text(&num),
        };
        // NUM_processor gives the number's text whatever else the format has.
        return Ok(text);
    }
    let (numstr, sign) = match value {
        Number::Int4(v) => {
            let v = match num.multi {
                0 => *v,
                // Postgres 17.8's int4_to_char multiplies in C, unchecked (int8_to_char checks):
                // the product wraps, and a factor past int4 is the cast's on arm64, saturated,
                // as Rust's `as` is.
                multi => {
                    num.pre += multi;
                    v.wrapping_mul(10f64.powi(multi) as i32)
                }
            };
            integer_text(i64::from(v), &num)
        }
        Number::Int8(v) => {
            let v = match num.multi {
                0 => *v,
                multi => {
                    let bigint = || Refusal::new("22003", "bigint out of range");
                    let factor = 10f64.powi(multi);
                    if factor >= 9_223_372_036_854_775_808.0 {
                        return Err(bigint());
                    }
                    num.pre += multi;
                    v.checked_mul(factor as i64).ok_or_else(bigint)?
                }
            };
            integer_text(v, &num)
        }
        Number::Float4(v) => {
            let mut val = *v;
            if num.is(MULTI) {
                val = *v * 10f64.powi(num.multi) as f32;
                num.pre += num.multi;
            }
            float_text(f64::from(val), &mut num, FLT_DIG)
        }
        Number::Float8(v) => {
            let mut val = *v;
            if num.is(MULTI) {
                val = *v * 10f64.powi(num.multi);
                num.pre += num.multi;
            }
            float_text(val, &mut num, DBL_DIG)
        }
        Number::Numeric(v) => {
            let mut val = v.clone();
            if num.is(MULTI) {
                val = val.mul(&Num::Fin(BigInt::from(10).pow(num.multi as u32), 0));
                num.pre += num.multi;
            }
            let text = val.round(i64::from(num.post), true).to_text();
            match text.strip_prefix('-') {
                Some(rest) => (rest.as_bytes().to_vec(), b'-'),
                None => (text.into_bytes(), b'+'),
            }
        }
    };
    let (numstr, out_pre_spaces) = digits_for(&num, numstr);
    processor_to_char(nodes, num, numstr, out_pre_spaces, sign)
}

fn hashes_text(num: &Desc) -> String {
    String::from_utf8_lossy(&eeee_hashes(num)).into_owned()
}

/// `%+e` gives a positive number a `+`: a space in its place.
fn plus_spaced(text: String) -> String {
    match text.strip_prefix('+') {
        Some(rest) => format!(" {rest}"),
        None => text,
    }
}

/// numeric_out_sci gives no sign to a positive number: a space for it, so that signs align.
fn spaced(text: String) -> String {
    match text.starts_with('-') {
        true => text,
        false => format!(" {text}"),
    }
}

/// int4out or int8out without the sign, padded with zeros to the format's digits after the point.
fn integer_text(v: i64, num: &Desc) -> (Vec<u8>, u8) {
    let sign = if v < 0 { b'-' } else { b'+' };
    let mut text = v.unsigned_abs().to_string().into_bytes();
    if num.post != 0 {
        text.push(b'.');
        text.extend(std::iter::repeat_n(b'0', num.post as usize));
    }
    (text, sign)
}

/// `%.*f` of the float at the digits after the point the format has, as many as the float holds.
fn float_text(val: f64, num: &mut Desc, max_digits: i32) -> (Vec<u8>, u8) {
    let pre_len = c_fixed(val.abs(), 0).len() as i32;
    if pre_len >= max_digits {
        num.post = 0;
    } else if pre_len + num.post > max_digits {
        num.post = max_digits - pre_len;
    }
    let text = c_fixed(val, num.post.max(0) as usize);
    match text.strip_prefix('-') {
        Some(rest) => (rest.as_bytes().to_vec(), b'-'),
        None => (text.into_bytes(), b'+'),
    }
}

/// The numbers of a column to_char takes, None for NULL.
fn numbers(values: &ArrayRef) -> DfResult<Vec<Option<Number>>> {
    let n = values.len();
    Ok(match values.data_type() {
        DataType::Int32 => {
            let a = values.as_primitive::<Int32Type>();
            (0..n)
                .map(|i| (!a.is_null(i)).then(|| Number::Int4(a.value(i))))
                .collect()
        }
        DataType::Int64 => {
            let a = values.as_primitive::<Int64Type>();
            (0..n)
                .map(|i| (!a.is_null(i)).then(|| Number::Int8(a.value(i))))
                .collect()
        }
        DataType::Float32 => {
            let a = values.as_primitive::<Float32Type>();
            (0..n)
                .map(|i| (!a.is_null(i)).then(|| Number::Float4(a.value(i))))
                .collect()
        }
        DataType::Float64 => {
            let a = values.as_primitive::<Float64Type>();
            (0..n)
                .map(|i| (!a.is_null(i)).then(|| Number::Float8(a.value(i))))
                .collect()
        }
        DataType::Decimal128(_, scale) => {
            let a = values.as_primitive::<Decimal128Type>();
            (0..n)
                .map(|i| {
                    (!a.is_null(i)).then(|| Number::Numeric(Num::from_decimal(a.value(i), *scale)))
                })
                .collect()
        }
        // numeric's text (NUMERIC_TO_CHAR).
        DataType::Utf8 => {
            let a = values.as_string::<i32>();
            (0..n)
                .map(|i| {
                    (!a.is_null(i))
                        .then(|| Num::parse(a.value(i)).map(Number::Numeric))
                        .transpose()
                })
                .collect::<Result<_, Refusal>>()
                .map_err(|e| DataFusionError::External(Box::new(e)))?
        }
        other => return plan_err!("to_char takes no {other}"),
    })
}

/// The types to_char takes as numbers: smallint as double precision, the numeric category's
/// preferred type, which Postgres's function resolution casts it to.
pub(crate) fn number_type(ty: &DataType) -> Option<DataType> {
    Some(match ty {
        DataType::Int8 | DataType::Int16 => DataType::Float64,
        DataType::Int32 => DataType::Int32,
        DataType::Int64 => DataType::Int64,
        DataType::Float32 => DataType::Float32,
        DataType::Float64 => DataType::Float64,
        DataType::Decimal128(..) => ty.clone(),
        _ => return None,
    })
}

/// to_char(number, format) of tochar.rs's calls: each row's number by its format, which is a
/// literal almost always (parsed once). An empty format writes an empty text.
pub(crate) fn to_char(args: &ScalarFunctionArgs) -> DfResult<ColumnarValue> {
    let scalar = args
        .args
        .iter()
        .all(|a| matches!(a, ColumnarValue::Scalar(_)));
    let rows = if scalar { 1 } else { args.number_rows };
    let values = numbers(&args.args[0].to_array(rows)?)?;
    let formats = cast(&args.args[1].to_array(rows)?, &DataType::Utf8)?;
    let formats = formats.as_string::<i32>();
    let mut parsed: Option<(String, Vec<Node>, Desc)> = None;
    let texts = (0..rows)
        .map(|i| {
            let Some(value) = &values[i] else {
                return Ok(None);
            };
            if formats.is_null(i) {
                return Ok(None);
            }
            let format = formats.value(i);
            if format.is_empty() {
                return Ok(Some(String::new()));
            }
            if parsed.as_ref().is_none_or(|(f, ..)| f != format) {
                let (nodes, desc) = parse(format)?;
                parsed = Some((format.to_owned(), nodes, desc));
            }
            let (_, nodes, desc) = parsed.as_ref().expect("parsed above");
            number_to_char(value, nodes, desc).map(Some)
        })
        .collect::<Result<StringArray, Refusal>>()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    output(scalar, Arc::new(texts))
}

fn output(scalar: bool, array: ArrayRef) -> DfResult<ColumnarValue> {
    Ok(match scalar {
        true => ColumnarValue::Scalar(ScalarValue::try_from_array(&array, 0)?),
        false => ColumnarValue::Array(array),
    })
}

/// `strata_numeric_to_char(numeric's text, format)`: to_char of numeric's text, which to_char
/// would take for an unknown literal.
pub fn numeric_to_char() -> ScalarUDF {
    ScalarUDF::new_from_impl(NumericToChar {
        signature: Signature::user_defined(Volatility::Stable),
    })
}

pub(crate) fn numeric_to_char_call(args: Vec<Expr>) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(numeric_to_char()), args))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct NumericToChar {
    signature: Signature,
}

impl ScalarUDFImpl for NumericToChar {
    fn name(&self) -> &str {
        NUMERIC_TO_CHAR
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok(vec![DataType::Utf8; types.len()])
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        to_char(&args)
    }
}

// ---------------------------------------------------------------------------------------------
// to_number

/// `to_number(text, format)`: a numeric.
pub fn to_number() -> ScalarUDF {
    ScalarUDF::new_from_impl(ToNumber {
        signature: Signature::user_defined(Volatility::Stable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ToNumber {
    signature: Signature,
}

impl ScalarUDFImpl for ToNumber {
    fn name(&self) -> &str {
        "to_number"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        crate::fromchar::coerce_text("to_number", types)
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(Arc::new(
            PgType::NumericText { typmod: None }.field(self.name(), true),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let texts = cast(&args.args[0].to_array(rows)?, &DataType::Utf8)?;
        let formats = cast(&args.args[1].to_array(rows)?, &DataType::Utf8)?;
        let (texts, formats) = (texts.as_string::<i32>(), formats.as_string::<i32>());
        let mut parsed: Option<(String, Vec<Node>, Desc)> = None;
        let values = (0..rows)
            .map(|i| {
                if texts.is_null(i) || formats.is_null(i) || formats.value(i).is_empty() {
                    return Ok(None);
                }
                let format = formats.value(i);
                if parsed.as_ref().is_none_or(|(f, ..)| f != format) {
                    let (nodes, desc) = parse(format)?;
                    parsed = Some((format.to_owned(), nodes, desc));
                }
                let (_, nodes, desc) = parsed.as_ref().expect("parsed above");
                number_of(texts.value(i), nodes, desc).map(|n| Some(n.to_text()))
            })
            .collect::<Result<StringArray, Refusal>>()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        output(scalar, Arc::new(values))
    }
}

/// numeric_to_number: the number read, as numeric_in reads it at the precision and scale the
/// format and the digits read give, divided by 10 to V's digits.
fn number_of(text: &str, nodes: &[Node], desc: &Desc) -> Result<Num, Refusal> {
    let (numstr, num) = processor_to_number(nodes, desc.clone(), text.as_bytes())?;
    let scale = num.post;
    let precision = num.pre + num.multi + scale;
    let value = Num::parse(&numstr)?.typmod(precision.max(0) as u32, scale.max(0) as u32)?;
    if !num.is(MULTI) {
        return Ok(value);
    }
    // power(10, -multi) is 10^-multi at 16 + multi digits after the point (numeric_power).
    let scale = (16 + num.multi) as u32;
    Ok(value.mul(&Num::Fin(BigInt::from(10).pow(16), scale)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn to_char(value: Number, format: &str) -> String {
        let (nodes, desc) = parse(format).expect("a format");
        number_to_char(&value, &nodes, &desc).expect("formats")
    }

    fn to_number(text: &str, format: &str) -> String {
        let (nodes, desc) = parse(format).expect("a format");
        number_of(text, &nodes, &desc).expect("reads").to_text()
    }

    fn numeric(text: &str) -> Number {
        Number::Numeric(Num::parse(text).expect("a numeric"))
    }

    // Postgres 17's answers.
    #[test]
    fn writes_as_postgres() {
        assert_eq!(to_char(Number::Int4(-1234), "9999.99"), "-1234.00");
        assert_eq!(to_char(numeric("1234.5"), "L9G999D99S"), "$1,234.50+");
        assert_eq!(to_char(numeric("-1234.5"), "FM9,999.00PR"), "<1,234.50>");
        assert_eq!(to_char(numeric("0.5"), "9.9"), "  .5");
        assert_eq!(to_char(numeric("0"), "FM9.9"), "0.");
        assert_eq!(to_char(numeric("12345"), "999"), " ###");
        assert_eq!(to_char(Number::Int4(1994), "RN"), "        MCMXCIV");
        assert_eq!(to_char(Number::Int4(22), "FM999th"), "22nd");
        assert_eq!(to_char(Number::Float8(1234.5678), "9.99EEEE"), " 1.23e+03");
        assert_eq!(to_char(numeric("-0.004"), "0.00EEEE"), "-4.00e-03");
        assert_eq!(to_char(Number::Int4(12), "99V99"), " 1200");
    }

    #[test]
    fn reads_as_postgres() {
        assert_eq!(to_number("-34,338,492", "99G999G999"), "-34338492");
        assert_eq!(
            to_number("<564646.654564>", "999999.999999PR"),
            "-564646.654564"
        );
        assert_eq!(to_number("5.01-", "FM9.999999MI"), "-5.01");
        assert_eq!(to_number("$1,234.56", "L99,999.99"), "1234.56");
        assert_eq!(to_number("12", "9V9"), "1.20000000000000000");
    }
}
