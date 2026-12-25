//! jsonpath: Postgres's SQL/JSON path language, read as jsonpath_in reads it (jsonpath_scan.l,
//! jsonpath_gram.y, jsonpath.c) and printed as jsonpath_out prints it. A value is held as its
//! printed text, which reads back to the same path: the evaluator parses it again rather than
//! keeping a binary form no other part of strata could hold.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::LazyLock;

use chrono::{Offset, TimeZone};

use crate::datetime::{USECS_PER_DAY, date_text, date_timestamp, time_text, zone_offset};
use crate::fromchar::{Typed, parse_datetime, round, round_time};
use crate::jsonb::{Jsonb, escape_json, key_order};
use crate::numeric::Num;
use crate::server::Refusal;
use crate::tochar::{Node as FormatNode, parse_std};

#[derive(Clone, Debug, PartialEq)]
pub struct JsonPath {
    pub lax: bool,
    pub expr: Item,
}

/// An item and the accessors after it, Postgres's chain of `next`.
#[derive(Clone, Debug, PartialEq)]
pub struct Item {
    pub head: Node,
    pub chain: Vec<Node>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Node {
    Null,
    Bool(bool),
    Number(Num),
    String(String),
    Variable(String),
    Root,
    Current,
    Last,
    Key(String),
    AnyKey,
    AnyArray,
    /// Subscripts, each an index or a range.
    Index(Vec<(Item, Option<Item>)>),
    /// `.**{first to last}`; `LAST_LEVEL` for `last`.
    Any {
        first: u32,
        last: u32,
    },
    Filter(Box<Item>),
    Method(Method),
    Decimal(Option<Box<Item>>, Option<Box<Item>>),
    /// datetime's template, time's, time_tz's, timestamp's and timestamp_tz's precision.
    Datetime(Datetime, Option<Box<Item>>),
    Binary(Op, Box<Item>, Box<Item>),
    Unary(Unary, Box<Item>),
    LikeRegex {
        expr: Box<Item>,
        pattern: String,
        flags: u8,
    },
}

pub const LAST_LEVEL: u32 = u32::MAX;

const REGEX_ICASE: u8 = 1;
const REGEX_DOTALL: u8 = 2;
const REGEX_MLINE: u8 = 4;
const REGEX_WSPACE: u8 = 8;
const REGEX_QUOTE: u8 = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    Abs,
    Size,
    Type,
    Floor,
    Double,
    Ceiling,
    KeyValue,
    Bigint,
    Boolean,
    Date,
    Integer,
    Number,
    String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Datetime {
    /// `.datetime()`, of whichever type its text or template spells.
    Any,
    Time,
    TimeTz,
    Timestamp,
    TimestampTz,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    And,
    Or,
    Equal,
    NotEqual,
    Less,
    Greater,
    LessOrEqual,
    GreaterOrEqual,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    StartsWith,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unary {
    Plus,
    Minus,
    Not,
    IsUnknown,
    Exists,
}

impl Method {
    fn name(self) -> &'static str {
        match self {
            Method::Abs => "abs",
            Method::Size => "size",
            Method::Type => "type",
            Method::Floor => "floor",
            Method::Double => "double",
            Method::Ceiling => "ceiling",
            Method::KeyValue => "keyvalue",
            Method::Bigint => "bigint",
            Method::Boolean => "boolean",
            Method::Date => "date",
            Method::Integer => "integer",
            Method::Number => "number",
            Method::String => "string",
        }
    }
}

impl Datetime {
    fn name(self) -> &'static str {
        match self {
            Datetime::Any => "datetime",
            Datetime::Time => "time",
            Datetime::TimeTz => "time_tz",
            Datetime::Timestamp => "timestamp",
            Datetime::TimestampTz => "timestamp_tz",
        }
    }
}

impl Op {
    fn name(self) -> &'static str {
        match self {
            Op::And => "&&",
            Op::Or => "||",
            Op::Equal => "==",
            Op::NotEqual => "!=",
            Op::Less => "<",
            Op::Greater => ">",
            Op::LessOrEqual => "<=",
            Op::GreaterOrEqual => ">=",
            Op::Add => "+",
            Op::Sub => "-",
            Op::Mul => "*",
            Op::Div => "/",
            Op::Mod => "%",
            Op::StartsWith => "starts with",
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Scanner (jsonpath_scan.l)

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Keyword {
    Is,
    To,
    Abs,
    Lax,
    Date,
    Flag,
    Last,
    Null,
    Size,
    Time,
    True,
    Type,
    With,
    False,
    Floor,
    Bigint,
    Double,
    Exists,
    Number,
    Starts,
    Strict,
    String,
    Boolean,
    Ceiling,
    Decimal,
    Integer,
    TimeTz,
    Unknown,
    Datetime,
    KeyValue,
    Timestamp,
    LikeRegex,
    TimestampTz,
}

/// checkKeyword's table: in any case but null, true and false, which are lowercase only.
const KEYWORDS: &[(&str, bool, Keyword)] = &[
    ("is", false, Keyword::Is),
    ("to", false, Keyword::To),
    ("abs", false, Keyword::Abs),
    ("lax", false, Keyword::Lax),
    ("date", false, Keyword::Date),
    ("flag", false, Keyword::Flag),
    ("last", false, Keyword::Last),
    ("null", true, Keyword::Null),
    ("size", false, Keyword::Size),
    ("time", false, Keyword::Time),
    ("true", true, Keyword::True),
    ("type", false, Keyword::Type),
    ("with", false, Keyword::With),
    ("false", true, Keyword::False),
    ("floor", false, Keyword::Floor),
    ("bigint", false, Keyword::Bigint),
    ("double", false, Keyword::Double),
    ("exists", false, Keyword::Exists),
    ("number", false, Keyword::Number),
    ("starts", false, Keyword::Starts),
    ("strict", false, Keyword::Strict),
    ("string", false, Keyword::String),
    ("boolean", false, Keyword::Boolean),
    ("ceiling", false, Keyword::Ceiling),
    ("decimal", false, Keyword::Decimal),
    ("integer", false, Keyword::Integer),
    ("time_tz", false, Keyword::TimeTz),
    ("unknown", false, Keyword::Unknown),
    ("datetime", false, Keyword::Datetime),
    ("keyvalue", false, Keyword::KeyValue),
    ("timestamp", false, Keyword::Timestamp),
    ("like_regex", false, Keyword::LikeRegex),
    ("timestamp_tz", false, Keyword::TimestampTz),
];

fn keyword(word: &str) -> Option<Keyword> {
    KEYWORDS
        .iter()
        .find_map(|&(name, lowercase, kw)| match lowercase {
            true => (word == name).then_some(kw),
            false => word.eq_ignore_ascii_case(name).then_some(kw),
        })
}

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    And,
    Or,
    Not,
    Any,
    Less,
    LessEqual,
    Equal,
    NotEqual,
    GreaterEqual,
    Greater,
    /// One of `?%$.[]{}()|&=<>@#,*:-+/` not part of an operator.
    Special(char),
    Numeric(String),
    Int(String),
    String(String),
    Variable(String),
    /// A word not in quotes, and the keyword it is.
    Ident(String, Option<Keyword>),
    End,
}

/// A token, and the text an error at it names: flex's yytext when the parser read it. A word ends
/// at what follows it, which is that text: the blanks, or nothing at all (`None`, "at end") where
/// the scanner put back the character that ended it.
struct Token {
    tok: Tok,
    near: Option<String>,
}

fn is_special(c: char) -> bool {
    "?%$.[]{}()|&!=<>@#,*:-+/".contains(c)
}

fn is_blank(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r' | '\x0c')
}

fn is_other(c: char) -> bool {
    !is_special(c) && !is_blank(c) && c != '\\' && c != '"'
}

fn syntax_error(message: &str, near: Option<&str>) -> Refusal {
    match near {
        None => Refusal::new("42601", format!("{message} at end of jsonpath input")),
        Some(text) => Refusal::new(
            "42601",
            format!("{message} at or near \"{text}\" of jsonpath input"),
        ),
    }
}

fn invalid(detail: &str) -> Refusal {
    Refusal::new("22P02", "invalid input syntax for type jsonpath").detail(detail)
}

struct Scanner<'a> {
    text: &'a str,
    at: usize,
}

impl<'a> Scanner<'a> {
    fn rest(&self) -> &'a str {
        &self.text[self.at..]
    }

    fn next_token(&mut self) -> Result<Token, Refusal> {
        loop {
            let rest = self.rest();
            let Some(c) = rest.chars().next() else {
                return Ok(Token {
                    tok: Tok::End,
                    near: None,
                });
            };
            if is_blank(c) {
                self.at += rest.len() - rest.trim_start_matches(is_blank).len();
                continue;
            }
            if rest.starts_with("/*") {
                self.comment()?;
                continue;
            }
            return self.token();
        }
    }

    fn comment(&mut self) -> Result<(), Refusal> {
        match self.rest()[2..].find("*/") {
            Some(end) => {
                self.at += 2 + end + 2;
                Ok(())
            }
            None => Err(syntax_error("unexpected end of comment", None)),
        }
    }

    /// The longest of flex's rules that matches, the first of them in the file where two are as
    /// long: `12` is an integer, `1a` trailing junk, `1abc` a word.
    fn token(&mut self) -> Result<Token, Refusal> {
        let rest = self.rest();
        let operators: [(&str, Tok); 11] = [
            ("&&", Tok::And),
            ("||", Tok::Or),
            ("**", Tok::Any),
            ("<=", Tok::LessEqual),
            ("==", Tok::Equal),
            ("<>", Tok::NotEqual),
            ("!=", Tok::NotEqual),
            (">=", Tok::GreaterEqual),
            ("!", Tok::Not),
            ("<", Tok::Less),
            (">", Tok::Greater),
        ];
        if let Some((text, tok)) = operators.into_iter().find(|(t, _)| rest.starts_with(t)) {
            self.at += text.len();
            return Ok(Token {
                tok,
                near: Some(text.to_owned()),
            });
        }
        if let Some(name) = rest.strip_prefix('$') {
            if name.starts_with('"') {
                self.at += 2;
                let value = self.quoted()?;
                return Ok(Token {
                    tok: Tok::Variable(value),
                    near: Some("\"".into()),
                });
            }
            let len = name.len() - name.trim_start_matches(is_other).len();
            if len > 0 {
                self.at += 1 + len;
                return Ok(Token {
                    tok: Tok::Variable(name[..len].to_owned()),
                    near: Some(rest[..1 + len].to_owned()),
                });
            }
        }
        let number = number(rest);
        let word = rest.len() - rest.trim_start_matches(is_other).len();
        let c = rest.chars().next().expect("a token's first character");
        if is_special(c) && number.is_none() {
            self.at += c.len_utf8();
            return Ok(Token {
                tok: Tok::Special(c),
                near: Some(c.to_string()),
            });
        }
        if let Some((len, kind)) = number
            && len >= word
        {
            let text = &rest[..len];
            self.at += len;
            let near = Some(text.to_owned());
            return match kind {
                Number::Real | Number::Decimal => Ok(Token {
                    tok: Tok::Numeric(text.to_owned()),
                    near,
                }),
                Number::Integer => Ok(Token {
                    tok: Tok::Int(text.to_owned()),
                    near,
                }),
                Number::Fail => Err(syntax_error("invalid numeric literal", Some(text))),
                Number::Junk => Err(syntax_error(
                    "trailing junk after numeric literal",
                    Some(text),
                )),
            };
        }
        if c == '"' {
            self.at += 1;
            let value = self.quoted()?;
            return Ok(Token {
                tok: Tok::String(value),
                near: Some("\"".into()),
            });
        }
        self.word()
    }

    /// A string in quotes, past its opening quote, to its closing one (xq, xvq).
    fn quoted(&mut self) -> Result<String, Refusal> {
        let mut value = String::new();
        loop {
            let rest = self.rest();
            match rest.chars().next() {
                None => return Err(syntax_error("unterminated quoted string", None)),
                Some('"') => {
                    self.at += 1;
                    return Ok(value);
                }
                Some('\\') => self.escape(&mut value)?,
                Some(_) => {
                    let len = rest.find(['"', '\\']).unwrap_or(rest.len());
                    value.push_str(&rest[..len]);
                    self.at += len;
                }
            }
        }
    }

    /// A word not in quotes (xnq), keyword or key: its characters and escapes, to a blank, a
    /// special character, a quote or the end. A comment right after it loses it, as flex's rule
    /// for one there returns no token.
    fn word(&mut self) -> Result<Token, Refusal> {
        let mut value = String::new();
        loop {
            let rest = self.rest();
            let Some(c) = rest.chars().next() else {
                return Ok(word_token(value, None));
            };
            if is_other(c) {
                let len = rest.len() - rest.trim_start_matches(is_other).len();
                value.push_str(&rest[..len]);
                self.at += len;
            } else if c == '\\' {
                self.escape(&mut value)?;
            } else if is_blank(c) {
                let len = rest.len() - rest.trim_start_matches(is_blank).len();
                self.at += len;
                return Ok(word_token(value, Some(rest[..len].to_owned())));
            } else if rest.starts_with("/*") {
                self.comment()?;
                return self.next_token();
            } else {
                return Ok(word_token(value, None));
            }
        }
    }

    /// An escape at a backslash: `\b \f \n \r \t \v`, `\uXXXX` and `\u{X…}` (a run of them, for
    /// surrogate pairs), `\xXX`, and any other character as itself.
    fn escape(&mut self, value: &mut String) -> Result<(), Refusal> {
        let rest = self.rest();
        let mut chars = rest[1..].chars();
        let Some(c) = chars.next() else {
            return Err(syntax_error("unexpected end after backslash", Some("\\")));
        };
        match c {
            'u' => return self.unicode(value),
            'x' => {
                let hex = rest[2..]
                    .chars()
                    .take(2)
                    .take_while(char::is_ascii_hexdigit)
                    .count();
                if hex < 2 {
                    let text = &rest[..2 + hex];
                    return Err(syntax_error(
                        "invalid hexadecimal character sequence",
                        Some(text),
                    ));
                }
                let code = u32::from_str_radix(&rest[2..4], 16).expect("two hex digits");
                self.at += 4;
                return push_code(value, code);
            }
            'b' => value.push('\x08'),
            'f' => value.push('\x0c'),
            'n' => value.push('\n'),
            'r' => value.push('\r'),
            't' => value.push('\t'),
            'v' => value.push('\x0b'),
            c => value.push(c),
        }
        self.at += 1 + c.len_utf8();
        Ok(())
    }

    /// `{unicode}+`: escapes one after another, a high surrogate paired with the low one after
    /// it; `{unicode}*{unicodefail}` refused whole.
    fn unicode(&mut self, value: &mut String) -> Result<(), Refusal> {
        let start = self.at;
        let mut high: Option<u32> = None;
        while let Some(escape) = self.rest().strip_prefix("\\u") {
            let (code, len) = match escape.strip_prefix('{') {
                Some(braced) => {
                    let hex = braced.chars().take_while(char::is_ascii_hexdigit).count();
                    match (hex, braced[hex..].starts_with('}')) {
                        (1..=6, true) => (
                            u32::from_str_radix(&braced[..hex], 16).expect("hex digits"),
                            2 + 1 + hex + 1,
                        ),
                        _ => {
                            let failed = 2 + 1 + hex.min(6);
                            return Err(self.unicode_fail(start, failed));
                        }
                    }
                }
                None => {
                    let hex = escape
                        .chars()
                        .take(4)
                        .take_while(char::is_ascii_hexdigit)
                        .count();
                    if hex < 4 {
                        return Err(self.unicode_fail(start, 2 + hex));
                    }
                    (
                        u32::from_str_radix(&escape[..4], 16).expect("hex digits"),
                        6,
                    )
                }
            };
            self.at += len;
            match (high, code) {
                (Some(_), 0xD800..=0xDBFF) => {
                    return Err(invalid(
                        "Unicode high surrogate must not follow a high surrogate.",
                    ));
                }
                (None, 0xD800..=0xDBFF) => high = Some(code),
                (Some(h), 0xDC00..=0xDFFF) => {
                    high = None;
                    push_code(value, 0x10000 + ((h - 0xD800) << 10) + (code - 0xDC00))?;
                }
                (None, 0xDC00..=0xDFFF) | (Some(_), _) => {
                    return Err(invalid(
                        "Unicode low surrogate must follow a high surrogate.",
                    ));
                }
                (None, code) => push_code(value, code)?,
            }
        }
        match high {
            Some(_) => Err(invalid(
                "Unicode low surrogate must follow a high surrogate.",
            )),
            None => Ok(()),
        }
    }

    /// The refusal of the run of escapes from `start` that ends in one cut short, `failed` long.
    fn unicode_fail(&self, start: usize, failed: usize) -> Refusal {
        let text = &self.text[start..self.at + failed];
        syntax_error("invalid Unicode escape sequence", Some(text))
    }
}

fn word_token(value: String, near: Option<String>) -> Token {
    let kw = keyword(&value);
    Token {
        tok: Tok::Ident(value, kw),
        near,
    }
}

/// addUnicodeChar: any character but NUL, which text cannot hold.
fn push_code(value: &mut String, code: u32) -> Result<(), Refusal> {
    match char::from_u32(code) {
        Some('\0') => Err(Refusal::new("22P05", "unsupported Unicode escape sequence")
            .detail("\\u0000 cannot be converted to text.")),
        Some(c) => {
            value.push(c);
            Ok(())
        }
        None => Err(Refusal::new(
            "22P05",
            "could not convert Unicode to server encoding",
        )),
    }
}

enum Number {
    Real,
    Decimal,
    Integer,
    Fail,
    Junk,
}

/// The longest numeric rule at the start of `text` and its length: real, decimal, the integers,
/// realfail, and each of the first three with one more character of a word after it (junk).
fn number(text: &str) -> Option<(usize, Number)> {
    let b = text.as_bytes();
    let digits = |from: usize| -> usize {
        // decdigits: a digit, then digits with single underscores between them.
        if !b.get(from).is_some_and(u8::is_ascii_digit) {
            return 0;
        }
        let mut i = from + 1;
        loop {
            match (b.get(i), b.get(i + 1)) {
                (Some(d), _) if d.is_ascii_digit() => i += 1,
                (Some(b'_'), Some(d)) if d.is_ascii_digit() => i += 2,
                _ => return i - from,
            }
        }
    };
    let radix = |prefix: u8, ok: fn(&u8) -> bool| -> usize {
        // 0x, 0o, 0b: a digit right after the prefix, then digits with single underscores.
        if b.first() != Some(&b'0') || !b.get(1).is_some_and(|c| c.eq_ignore_ascii_case(&prefix)) {
            return 0;
        }
        if !b.get(2).is_some_and(ok) {
            return 0;
        }
        let mut i = 3;
        loop {
            match (b.get(i), b.get(i + 1)) {
                (Some(d), _) if ok(d) => i += 1,
                (Some(b'_'), Some(d)) if ok(d) => i += 2,
                _ => return i,
            }
        }
    };
    let integer = match b.first() {
        Some(b'0') => 1,
        Some(b'1'..=b'9') => digits(0),
        _ => 0,
    };
    let decimal = match (integer, b.get(integer)) {
        (1.., Some(b'.')) => integer + 1 + digits(integer + 1),
        _ if b.first() == Some(&b'.') => match digits(1) {
            0 => 0,
            n => 1 + n,
        },
        _ => 0,
    };
    let mantissa = decimal.max(integer);
    let (real, fail) = match (mantissa, b.get(mantissa)) {
        (1.., Some(b'e' | b'E')) => {
            let sign = usize::from(matches!(b.get(mantissa + 1), Some(b'+' | b'-')));
            match digits(mantissa + 1 + sign) {
                0 if sign == 1 => (0, mantissa + 2),
                0 => (0, 0),
                n => (mantissa + 1 + sign + n, 0),
            }
        }
        _ => (0, 0),
    };
    let radixed = radix(b'x', u8::is_ascii_hexdigit)
        .max(radix(b'o', |c| (b'0'..=b'7').contains(c)))
        .max(radix(b'b', |c| matches!(c, b'0' | b'1')));
    let junk = |len: usize| match text[len..].chars().next() {
        Some(c) if len > 0 && is_other(c) => len + c.len_utf8(),
        _ => 0,
    };
    // In the order of the file, the first of the longest wins.
    let rules = [
        (real, Number::Real),
        (decimal, Number::Decimal),
        (integer, Number::Integer),
        (radixed, Number::Integer),
        (fail, Number::Fail),
        (junk(integer), Number::Junk),
        (junk(decimal), Number::Junk),
        (junk(real), Number::Junk),
    ];
    let longest = rules.iter().map(|(len, _)| *len).max()?;
    (longest > 0).then(|| {
        let (len, kind) = rules
            .into_iter()
            .find(|(len, _)| *len == longest)
            .expect("the longest is a rule's");
        (len, kind)
    })
}

// ---------------------------------------------------------------------------------------------
// Parser (jsonpath_gram.y)

/// What a production made: an expression, or a predicate, which the grammar keeps apart.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Expr,
    Predicate,
}

struct Parsed {
    item: Item,
    kind: Kind,
}

fn single(node: Node) -> Item {
    Item {
        head: node,
        chain: Vec::new(),
    }
}

fn expr(item: Item) -> Parsed {
    Parsed {
        item,
        kind: Kind::Expr,
    }
}

fn predicate(item: Item) -> Parsed {
    Parsed {
        item,
        kind: Kind::Predicate,
    }
}

/// The expressions a path nests at most: Postgres 17 read 9,995 parentheses, its parser's stack
/// full (YYMAXDEPTH) at the next.
const DEPTH: usize = 9_995;
/// The operators of a path at most: Postgres 17 read a chain of 13,054 with its default
/// max_stack_depth.
const OPERATORS: usize = 13_054;

struct Parser<'a> {
    scanner: Scanner<'a>,
    token: Token,
    depth: usize,
    operators: usize,
}

impl Parser<'_> {
    fn advance(&mut self) -> Result<Token, Refusal> {
        let next = self.scanner.next_token()?;
        Ok(std::mem::replace(&mut self.token, next))
    }

    /// A syntax error at the token the parser could not take, as bison reports one.
    fn error(&self) -> Refusal {
        syntax_error("syntax error", self.token.near.as_deref())
    }

    fn nested<T>(
        &mut self,
        parse: impl FnOnce(&mut Self) -> Result<T, Refusal>,
    ) -> Result<T, Refusal> {
        if self.depth == DEPTH {
            return Err(syntax_error("memory exhausted", self.token.near.as_deref()));
        }
        self.depth += 1;
        let parsed = parse(self)?;
        self.depth -= 1;
        Ok(parsed)
    }

    fn operator(&mut self, op: Op, left: Parsed, right: Parsed) -> Result<Item, Refusal> {
        self.operators += 1;
        if self.operators > OPERATORS {
            return Err(Refusal::too_deep());
        }
        Ok(binary(op, left.item, right.item))
    }

    fn special(&self, c: char) -> bool {
        self.token.tok == Tok::Special(c)
    }

    fn keyword(&self, kw: Keyword) -> bool {
        matches!(self.token.tok, Tok::Ident(_, Some(k)) if k == kw)
    }

    fn expect_special(&mut self, c: char) -> Result<(), Refusal> {
        match self.special(c) {
            true => self.advance().map(drop),
            false => Err(self.error()),
        }
    }

    fn expect_keyword(&mut self, kw: Keyword) -> Result<(), Refusal> {
        match self.keyword(kw) {
            true => self.advance().map(drop),
            false => Err(self.error()),
        }
    }

    /// A predicate: what parses as an expression is refused at the token after it, where the
    /// grammar wanted a comparison.
    fn predicate(&mut self) -> Result<Item, Refusal> {
        let parsed = self.expr_or_predicate()?;
        match parsed.kind {
            Kind::Predicate => Ok(parsed.item),
            Kind::Expr => Err(self.error()),
        }
    }

    fn expr_or_predicate(&mut self) -> Result<Parsed, Refusal> {
        let mut left = self.and()?;
        while self.token.tok == Tok::Or {
            if left.kind == Kind::Expr {
                return Err(self.error());
            }
            self.advance()?;
            let right = self.and()?;
            if right.kind == Kind::Expr {
                return Err(self.error());
            }
            left = predicate(self.operator(Op::Or, left, right)?);
        }
        Ok(left)
    }

    fn and(&mut self) -> Result<Parsed, Refusal> {
        let mut left = self.not()?;
        while self.token.tok == Tok::And {
            if left.kind == Kind::Expr {
                return Err(self.error());
            }
            self.advance()?;
            let right = self.not()?;
            if right.kind == Kind::Expr {
                return Err(self.error());
            }
            left = predicate(self.operator(Op::And, left, right)?);
        }
        Ok(left)
    }

    /// `!` before a predicate in parentheses or exists, else a comparison.
    fn not(&mut self) -> Result<Parsed, Refusal> {
        if self.token.tok != Tok::Not {
            return self.comparison();
        }
        self.advance()?;
        let arg = match self.keyword(Keyword::Exists) {
            true => self.exists()?,
            false => {
                self.expect_special('(')?;
                let arg = self.predicate()?;
                self.expect_special(')')?;
                arg
            }
        };
        Ok(predicate(unary(Unary::Not, arg)))
    }

    fn exists(&mut self) -> Result<Item, Refusal> {
        self.advance()?;
        self.expect_special('(')?;
        let arg = self.expr()?;
        self.expect_special(')')?;
        Ok(unary(Unary::Exists, arg))
    }

    fn comparison(&mut self) -> Result<Parsed, Refusal> {
        if self.keyword(Keyword::Exists) {
            return self.exists().map(predicate);
        }
        let left = self.additive(true)?;
        if left.kind == Kind::Predicate {
            return Ok(left);
        }
        let op = match self.token.tok {
            Tok::Equal => Some(Op::Equal),
            Tok::NotEqual => Some(Op::NotEqual),
            Tok::Less => Some(Op::Less),
            Tok::Greater => Some(Op::Greater),
            Tok::LessEqual => Some(Op::LessOrEqual),
            Tok::GreaterEqual => Some(Op::GreaterOrEqual),
            _ => None,
        };
        if let Some(op) = op {
            self.advance()?;
            let right = self.expr()?;
            return Ok(predicate(binary(op, left.item, right)));
        }
        if self.keyword(Keyword::Starts) {
            self.advance()?;
            self.expect_keyword(Keyword::With)?;
            let initial = match &self.token.tok {
                Tok::String(s) => Node::String(s.clone()),
                Tok::Variable(v) => Node::Variable(v.clone()),
                _ => return Err(self.error()),
            };
            self.advance()?;
            return Ok(predicate(binary(
                Op::StartsWith,
                left.item,
                single(initial),
            )));
        }
        if self.keyword(Keyword::LikeRegex) {
            self.advance()?;
            let Tok::String(pattern) = self.token.tok.clone() else {
                return Err(self.error());
            };
            self.advance()?;
            let flags = match self.keyword(Keyword::Flag) {
                false => 0,
                true => {
                    self.advance()?;
                    let Tok::String(flags) = self.token.tok.clone() else {
                        return Err(self.error());
                    };
                    self.advance()?;
                    regex_flags(&flags)?
                }
            };
            like_regex(&pattern, flags)?;
            return Ok(predicate(single(Node::LikeRegex {
                expr: Box::new(left.item),
                pattern,
                flags,
            })));
        }
        Ok(left)
    }

    /// An expression where only one may be: a predicate in parentheses with no accessor after it
    /// is refused at the token after it.
    fn expr(&mut self) -> Result<Item, Refusal> {
        Ok(self.additive(false)?.item)
    }

    /// `predicate_ok`: whether a predicate in parentheses may stand here, the leftmost operand
    /// where the grammar takes a predicate.
    fn additive(&mut self, predicate_ok: bool) -> Result<Parsed, Refusal> {
        self.nested(|parser| parser.sum(predicate_ok))
    }

    #[recursive::recursive]
    fn sum(&mut self, predicate_ok: bool) -> Result<Parsed, Refusal> {
        let mut left = self.multiplicative(predicate_ok)?;
        loop {
            let op = match self.token.tok {
                Tok::Special('+') => Op::Add,
                Tok::Special('-') => Op::Sub,
                _ => return Ok(left),
            };
            if left.kind == Kind::Predicate {
                return Err(self.error());
            }
            self.advance()?;
            let right = self.multiplicative(false)?;
            left = expr(self.operator(op, left, right)?);
        }
    }

    fn multiplicative(&mut self, predicate_ok: bool) -> Result<Parsed, Refusal> {
        let mut left = self.unary(predicate_ok)?;
        loop {
            let op = match self.token.tok {
                Tok::Special('*') => Op::Mul,
                Tok::Special('/') => Op::Div,
                Tok::Special('%') => Op::Mod,
                _ => return Ok(left),
            };
            if left.kind == Kind::Predicate {
                return Err(self.error());
            }
            self.advance()?;
            let right = self.unary(false)?;
            left = expr(self.operator(op, left, right)?);
        }
    }

    #[recursive::recursive]
    fn unary(&mut self, predicate_ok: bool) -> Result<Parsed, Refusal> {
        let op = match self.token.tok {
            Tok::Special('+') => Unary::Plus,
            Tok::Special('-') => Unary::Minus,
            _ => return self.accessor_expr(predicate_ok),
        };
        self.advance()?;
        let arg = self.nested(|parser| parser.unary(false))?;
        Ok(expr(unary(op, arg.item)))
    }

    fn accessor_expr(&mut self, predicate_ok: bool) -> Result<Parsed, Refusal> {
        let head = match self.token.tok.clone() {
            Tok::String(s) => Node::String(s),
            Tok::Numeric(n) | Tok::Int(n) => Node::Number(numeric(&n)?),
            Tok::Variable(v) => Node::Variable(v),
            Tok::Ident(_, Some(Keyword::Null)) => Node::Null,
            Tok::Ident(_, Some(Keyword::True)) => Node::Bool(true),
            Tok::Ident(_, Some(Keyword::False)) => Node::Bool(false),
            Tok::Ident(_, Some(Keyword::Last)) => Node::Last,
            Tok::Special('$') => Node::Root,
            Tok::Special('@') => Node::Current,
            Tok::Special('(') => return self.parenthesized(predicate_ok),
            _ => return Err(self.error()),
        };
        self.advance()?;
        let mut item = single(head);
        self.accessors(&mut item)?;
        Ok(expr(item))
    }

    /// `( expr )` and `( predicate )`, with accessors after them or not; `( predicate ) is
    /// unknown`.
    fn parenthesized(&mut self, predicate_ok: bool) -> Result<Parsed, Refusal> {
        self.advance()?;
        let inner = self.expr_or_predicate()?;
        self.expect_special(')')?;
        if self.at_accessor() {
            let mut item = inner.item;
            self.accessors(&mut item)?;
            return Ok(expr(item));
        }
        match (inner.kind, predicate_ok) {
            (Kind::Expr, _) => Ok(inner),
            (Kind::Predicate, false) => Err(self.error()),
            (Kind::Predicate, true) if self.keyword(Keyword::Is) => {
                self.advance()?;
                self.expect_keyword(Keyword::Unknown)?;
                Ok(predicate(unary(Unary::IsUnknown, inner.item)))
            }
            (Kind::Predicate, true) => Ok(inner),
        }
    }

    fn at_accessor(&self) -> bool {
        self.special('.') || self.special('[') || self.special('?')
    }

    fn accessors(&mut self, item: &mut Item) -> Result<(), Refusal> {
        while self.at_accessor() {
            let node = match self.advance()?.tok {
                Tok::Special('.') => self.member()?,
                Tok::Special('[') => self.subscripts()?,
                _ => {
                    self.expect_special('(')?;
                    let filter = self.predicate()?;
                    self.expect_special(')')?;
                    Node::Filter(Box::new(filter))
                }
            };
            item.chain.push(node);
        }
        Ok(())
    }

    /// After `.`: a key, `*`, `**`, or a method.
    fn member(&mut self) -> Result<Node, Refusal> {
        let (word, kw) = match &self.token.tok {
            Tok::Ident(word, kw) => (word.clone(), *kw),
            Tok::String(_) | Tok::Special('*') | Tok::Any => match self.advance()?.tok {
                Tok::String(key) => return Ok(Node::Key(key)),
                Tok::Special('*') => return Ok(Node::AnyKey),
                _ => return self.any(),
            },
            _ => return Err(self.error()),
        };
        self.advance()?;
        // A method's name is its key unless `(` follows.
        let Some(kw) = kw.filter(|_| self.special('(')) else {
            return Ok(Node::Key(word));
        };
        let method = match kw {
            Keyword::Abs => Method::Abs,
            Keyword::Size => Method::Size,
            Keyword::Type => Method::Type,
            Keyword::Floor => Method::Floor,
            Keyword::Double => Method::Double,
            Keyword::Ceiling => Method::Ceiling,
            Keyword::KeyValue => Method::KeyValue,
            Keyword::Bigint => Method::Bigint,
            Keyword::Boolean => Method::Boolean,
            Keyword::Date => Method::Date,
            Keyword::Integer => Method::Integer,
            Keyword::Number => Method::Number,
            Keyword::String => Method::String,
            Keyword::Decimal => return self.decimal(),
            Keyword::Datetime => return self.datetime(Datetime::Any),
            Keyword::Time => return self.datetime(Datetime::Time),
            Keyword::TimeTz => return self.datetime(Datetime::TimeTz),
            Keyword::Timestamp => return self.datetime(Datetime::Timestamp),
            Keyword::TimestampTz => return self.datetime(Datetime::TimestampTz),
            _ => return Ok(Node::Key(word)),
        };
        self.advance()?;
        self.expect_special(')')?;
        Ok(Node::Method(method))
    }

    /// `.decimal(precision, scale)`, each an integer with its sign, both optional.
    fn decimal(&mut self) -> Result<Node, Refusal> {
        self.advance()?;
        let mut args = Vec::new();
        if !self.special(')') {
            loop {
                let sign = match self.token.tok {
                    Tok::Special('+') => Some(Unary::Plus),
                    Tok::Special('-') => Some(Unary::Minus),
                    _ => None,
                };
                if sign.is_some() {
                    self.advance()?;
                }
                let Tok::Int(n) = self.token.tok.clone() else {
                    return Err(self.error());
                };
                self.advance()?;
                let number = single(Node::Number(numeric(&n)?));
                args.push(match sign {
                    Some(op) => unary(op, number),
                    None => number,
                });
                if !self.special(',') {
                    break;
                }
                self.advance()?;
            }
        }
        self.expect_special(')')?;
        let mut args = args.into_iter().map(Box::new);
        match (args.next(), args.next(), args.next()) {
            (precision, scale, None) => Ok(Node::Decimal(precision, scale)),
            _ => Err(
                Refusal::new("42601", "invalid input syntax for type jsonpath")
                    .detail(".decimal() can only have an optional precision[,scale]."),
            ),
        }
    }

    /// `.datetime(template)`, the template a string; the others' precision an integer.
    fn datetime(&mut self, kind: Datetime) -> Result<Node, Refusal> {
        self.advance()?;
        let arg = match (&self.token.tok, kind) {
            (Tok::String(s), Datetime::Any) => Some(Node::String(s.clone())),
            (Tok::Int(n), kind) if kind != Datetime::Any => Some(Node::Number(numeric(n)?)),
            _ => None,
        };
        if arg.is_some() {
            self.advance()?;
        }
        self.expect_special(')')?;
        Ok(Node::Datetime(kind, arg.map(|n| Box::new(single(n)))))
    }

    /// After `**`: its levels in braces, or every level.
    fn any(&mut self) -> Result<Node, Refusal> {
        if !self.special('{') {
            return Ok(Node::Any {
                first: 0,
                last: LAST_LEVEL,
            });
        }
        self.advance()?;
        let first = self.level()?;
        let last = match self.keyword(Keyword::To) {
            true => {
                self.advance()?;
                self.level()?
            }
            false => first,
        };
        self.expect_special('}')?;
        Ok(Node::Any { first, last })
    }

    /// any_level: an integer as pg_strtoint32 reads it, or `last`.
    fn level(&mut self) -> Result<u32, Refusal> {
        let level = match &self.token.tok {
            Tok::Ident(_, Some(Keyword::Last)) => LAST_LEVEL,
            Tok::Int(n) => match numeric(n)?.to_int(32, "integer") {
                Ok(level) => u32::try_from(level).expect("an integer token is not negative"),
                Err(_) => {
                    return Err(Refusal::new(
                        "22003",
                        format!("value \"{n}\" is out of range for type integer"),
                    ));
                }
            },
            _ => return Err(self.error()),
        };
        self.advance()?;
        Ok(level)
    }

    /// After `[`: `*`, or subscripts, each an index or a range.
    fn subscripts(&mut self) -> Result<Node, Refusal> {
        if self.special('*') {
            self.advance()?;
            self.expect_special(']')?;
            return Ok(Node::AnyArray);
        }
        let mut subscripts = Vec::new();
        loop {
            let from = self.expr()?;
            let to = match self.keyword(Keyword::To) {
                true => {
                    self.advance()?;
                    Some(self.expr()?)
                }
                false => None,
            };
            subscripts.push((from, to));
            match self.token.tok {
                Tok::Special(',') => drop(self.advance()?),
                Tok::Special(']') => {
                    self.advance()?;
                    return Ok(Node::Index(subscripts));
                }
                _ => return Err(self.error()),
            }
        }
    }
}

fn binary(op: Op, left: Item, right: Item) -> Item {
    single(Node::Binary(op, Box::new(left), Box::new(right)))
}

/// makeItemUnary: `+` and `-` before a number alone fold into it.
fn unary(op: Unary, arg: Item) -> Item {
    match (op, arg) {
        (
            Unary::Plus,
            Item {
                head: Node::Number(n),
                chain,
            },
        ) if chain.is_empty() => single(Node::Number(n)),
        (
            Unary::Minus,
            Item {
                head: Node::Number(n),
                chain,
            },
        ) if chain.is_empty() => single(Node::Number(n.neg())),
        (op, arg) => single(Node::Unary(op, Box::new(arg))),
    }
}

/// A number token as numeric_in reads it: hex, octal and binary integers, underscores.
fn numeric(text: &str) -> Result<Num, Refusal> {
    Num::parse(text)
}

/// makeItemLikeRegex's flags: i, s, m, x and q, repeated or not; x without q is not implemented.
fn regex_flags(flags: &str) -> Result<u8, Refusal> {
    let mut bits = 0;
    for c in flags.chars() {
        bits |= match c {
            'i' => REGEX_ICASE,
            's' => REGEX_DOTALL,
            'm' => REGEX_MLINE,
            'x' => REGEX_WSPACE,
            'q' => REGEX_QUOTE,
            c => {
                return Err(
                    Refusal::new("42601", "invalid input syntax for type jsonpath").detail(
                        format!("Unrecognized flag character \"{c}\" in LIKE_REGEX predicate."),
                    ),
                );
            }
        };
    }
    if bits & REGEX_WSPACE != 0 && bits & REGEX_QUOTE == 0 {
        return Err(Refusal::unsupported(
            "XQuery \"x\" flag (expanded regular expressions) is not implemented",
        ));
    }
    Ok(bits)
}

impl JsonPath {
    /// jsonpath_in.
    pub fn parse(text: &str) -> Result<JsonPath, Refusal> {
        let mut scanner = Scanner { text, at: 0 };
        let token = scanner.next_token()?;
        let mut parser = Parser {
            scanner,
            token,
            depth: 0,
            operators: 0,
        };
        if parser.token.tok == Tok::End {
            return Err(Refusal::new(
                "22P02",
                format!("invalid input syntax for type jsonpath: \"{text}\""),
            ));
        }
        let lax = match parser.token.tok {
            Tok::Ident(_, Some(Keyword::Strict)) => false,
            Tok::Ident(_, Some(Keyword::Lax)) => true,
            _ => {
                return parser.finish(true);
            }
        };
        parser.advance()?;
        parser.finish(lax)
    }

    /// jsonpath_out.
    pub fn print(&self) -> String {
        let mut out = String::new();
        if !self.lax {
            out.push_str("strict ");
        }
        print_item(&mut out, &self.expr, true);
        out
    }
}

/// `text` as the jsonpath it spells, in the form strata holds: jsonpath_in then jsonpath_out.
pub fn canonical(text: &str) -> Result<String, Refusal> {
    JsonPath::parse(text)
        .map(|path| path.print())
        .map_err(|e| e.literal(text))
}

impl Parser<'_> {
    fn finish(mut self, lax: bool) -> Result<JsonPath, Refusal> {
        let expr = self.expr_or_predicate()?.item;
        if self.token.tok != Tok::End {
            return Err(self.error());
        }
        check(&expr, 0, false)?;
        Ok(JsonPath { lax, expr })
    }
}

/// flattenJsonPathParseItem's refusals, in its order: `@` outside a filter, `last` outside a
/// subscript.
fn check(item: &Item, nesting: u32, subscript: bool) -> Result<(), Refusal> {
    for node in std::iter::once(&item.head).chain(&item.chain) {
        match node {
            Node::Current if nesting == 0 => {
                return Err(Refusal::new(
                    "42601",
                    "@ is not allowed in root expressions",
                ));
            }
            Node::Last if !subscript => {
                return Err(Refusal::new(
                    "42601",
                    "LAST is allowed only in array subscripts",
                ));
            }
            Node::Filter(arg) => check(arg, nesting + 1, subscript)?,
            Node::Unary(_, arg) | Node::LikeRegex { expr: arg, .. } => {
                check(arg, nesting, subscript)?
            }
            Node::Binary(_, left, right) => {
                check(left, nesting, subscript)?;
                check(right, nesting, subscript)?;
            }
            Node::Decimal(left, right) => {
                for arg in left.iter().chain(right) {
                    check(arg, nesting, subscript)?;
                }
            }
            Node::Datetime(_, Some(arg)) => check(arg, nesting, subscript)?,
            Node::Index(subscripts) => {
                for (from, to) in subscripts {
                    check(from, nesting, true)?;
                    if let Some(to) = to {
                        check(to, nesting, true)?;
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Output (printJsonPathItem)

/// operationPriority.
fn priority(node: &Node) -> u8 {
    match node {
        Node::Binary(Op::Or, ..) => 0,
        Node::Binary(Op::And, ..) => 1,
        Node::Binary(
            Op::Equal
            | Op::NotEqual
            | Op::Less
            | Op::Greater
            | Op::LessOrEqual
            | Op::GreaterOrEqual
            | Op::StartsWith,
            ..,
        ) => 2,
        Node::Binary(Op::Add | Op::Sub, ..) => 3,
        Node::Binary(Op::Mul | Op::Div | Op::Mod, ..) => 4,
        Node::Unary(Unary::Plus | Unary::Minus, _) => 5,
        _ => 6,
    }
}

fn print_item(out: &mut String, item: &Item, brackets: bool) {
    print_node(out, &item.head, false, brackets, !item.chain.is_empty());
    for (i, node) in item.chain.iter().enumerate() {
        print_node(out, node, true, true, i + 1 < item.chain.len());
    }
}

/// An operand in parentheses where its operator binds no tighter than the one it is under.
fn print_operand(out: &mut String, arg: &Item, under: &Node) {
    print_item(out, arg, priority(&arg.head) <= priority(under));
}

fn print_node(out: &mut String, node: &Node, in_key: bool, brackets: bool, has_next: bool) {
    let dot = |out: &mut String| {
        if in_key {
            out.push('.');
        }
    };
    match node {
        Node::Null => out.push_str("null"),
        Node::String(s) => out.push_str(&escape_json(s)),
        Node::Number(n) => match has_next {
            true => out.push_str(&format!("({})", n.to_text())),
            false => out.push_str(&n.to_text()),
        },
        Node::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Node::Binary(op, left, right) => {
            if brackets {
                out.push('(');
            }
            print_operand(out, left, node);
            out.push(' ');
            out.push_str(op.name());
            out.push(' ');
            print_operand(out, right, node);
            if brackets {
                out.push(')');
            }
        }
        Node::Unary(Unary::Not, arg) => {
            out.push_str("!(");
            print_item(out, arg, false);
            out.push(')');
        }
        Node::Unary(Unary::IsUnknown, arg) => {
            out.push('(');
            print_item(out, arg, false);
            out.push_str(") is unknown");
        }
        Node::Unary(Unary::Exists, arg) => {
            out.push_str("exists (");
            print_item(out, arg, false);
            out.push(')');
        }
        Node::Unary(op, arg) => {
            if brackets {
                out.push('(');
            }
            out.push(if *op == Unary::Plus { '+' } else { '-' });
            print_operand(out, arg, node);
            if brackets {
                out.push(')');
            }
        }
        Node::AnyArray => out.push_str("[*]"),
        Node::AnyKey => {
            dot(out);
            out.push('*');
        }
        Node::Index(subscripts) => {
            out.push('[');
            for (i, (from, to)) in subscripts.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                print_item(out, from, false);
                if let Some(to) = to {
                    out.push_str(" to ");
                    print_item(out, to, false);
                }
            }
            out.push(']');
        }
        Node::Any { first, last } => {
            dot(out);
            let level = |l: u32| match l {
                LAST_LEVEL => "last".to_owned(),
                l => l.to_string(),
            };
            match (*first, *last) {
                (0, LAST_LEVEL) => out.push_str("**"),
                (f, l) if f == l => out.push_str(&format!("**{{{}}}", level(f))),
                (f, l) => out.push_str(&format!("**{{{} to {}}}", level(f), level(l))),
            }
        }
        Node::Key(key) => {
            dot(out);
            out.push_str(&escape_json(key));
        }
        Node::Current => out.push('@'),
        Node::Root => out.push('$'),
        Node::Variable(name) => {
            out.push('$');
            out.push_str(&escape_json(name));
        }
        Node::Filter(arg) => {
            out.push_str("?(");
            print_item(out, arg, false);
            out.push(')');
        }
        Node::Last => out.push_str("last"),
        Node::Method(method) => {
            out.push('.');
            out.push_str(method.name());
            out.push_str("()");
        }
        Node::Decimal(precision, scale) => {
            out.push_str(".decimal(");
            if let Some(precision) = precision {
                print_item(out, precision, false);
            }
            if let Some(scale) = scale {
                out.push(',');
                print_item(out, scale, false);
            }
            out.push(')');
        }
        Node::Datetime(kind, arg) => {
            out.push('.');
            out.push_str(kind.name());
            out.push('(');
            if let Some(arg) = arg {
                print_item(out, arg, false);
            }
            out.push(')');
        }
        Node::LikeRegex {
            expr,
            pattern,
            flags,
        } => {
            if brackets {
                out.push('(');
            }
            print_operand(out, expr, node);
            out.push_str(" like_regex ");
            out.push_str(&escape_json(pattern));
            if *flags != 0 {
                out.push_str(" flag \"");
                for (bit, c) in [
                    (REGEX_ICASE, 'i'),
                    (REGEX_DOTALL, 's'),
                    (REGEX_MLINE, 'm'),
                    (REGEX_WSPACE, 'x'),
                    (REGEX_QUOTE, 'q'),
                ] {
                    if flags & bit != 0 {
                        out.push(c);
                    }
                }
                out.push('"');
            }
            if brackets {
                out.push(')');
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Evaluation (jsonpath_exec.c)

/// An SQL/JSON item: a part of the document or of vars, or a value the path computed; for a
/// part of an object .keyvalue() made, where it is in that object's binary form (`offset`), as
/// .keyvalue()'s ids count it. A datetime (jbvDatetime) is `datetime`, its json the string a
/// result shows it as; no string method or comparison takes it for that string.
#[derive(Clone, Debug)]
pub struct Value<'a> {
    json: Cow<'a, Jsonb>,
    offset: Option<usize>,
    datetime: Option<Typed>,
}

impl<'a> Value<'a> {
    fn borrowed(json: &'a Jsonb) -> Self {
        Value {
            json: Cow::Borrowed(json),
            offset: None,
            datetime: None,
        }
    }

    fn owned(json: Jsonb) -> Self {
        Value {
            json: Cow::Owned(json),
            offset: None,
            datetime: None,
        }
    }

    fn of_datetime(value: Typed) -> Self {
        Value {
            json: Cow::Owned(Jsonb::String(datetime_json(value))),
            offset: None,
            datetime: Some(value),
        }
    }

    pub fn into_jsonb(self) -> Jsonb {
        self.json.into_owned()
    }
}

impl std::ops::Deref for Value<'_> {
    type Target = Jsonb;

    fn deref(&self) -> &Jsonb {
        &self.json
    }
}

/// The object .keyvalue() counts ids from (JsonBaseObjectInfo): `$`, vars, or an object it made.
#[derive(Clone, Copy)]
enum Base<'a> {
    None,
    Tree(&'a Jsonb, i64),
    Made(i64),
}

/// JsonPathExecResult.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Res {
    Ok,
    NotFound,
    Error,
}

/// JsonPathBool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Truth {
    False,
    True,
    Unknown,
}

/// A position in a path: an item's head, or one of the accessors after it.
#[derive(Clone, Copy)]
struct At<'p> {
    item: &'p Item,
    i: usize,
}

impl<'p> At<'p> {
    fn head(item: &'p Item) -> Self {
        At { item, i: 0 }
    }

    fn node(self) -> &'p Node {
        match self.i {
            0 => &self.item.head,
            i => &self.item.chain[i - 1],
        }
    }

    fn next(self) -> Option<At<'p>> {
        (self.i < self.item.chain.len()).then_some(At {
            item: self.item,
            i: self.i + 1,
        })
    }
}

type Found<'f, 'a> = Option<&'f mut Vec<Value<'a>>>;

/// A predicate's test of one left item and, for a binary one, one right item.
type Test<'f, 'a> = dyn Fn(&Value<'a>, Option<&Value<'a>>) -> Result<Truth, Refusal> + 'f;

/// JsonPathExecContext.
struct Exec<'a> {
    vars: Option<&'a Jsonb>,
    root: &'a Jsonb,
    current: Value<'a>,
    /// The size of the array the innermost subscript is in, for `last`.
    innermost: i64,
    lax: bool,
    ignore_structural: bool,
    throw: bool,
    base: Base<'a>,
    placed: Option<(&'a Jsonb, HashMap<*const Jsonb, usize>)>,
    /// The id of the last object .keyvalue() made (lastGeneratedObjectId).
    generated: i64,
    zone: Zone,
}

fn is_array(v: &Jsonb) -> bool {
    matches!(v, Jsonb::Array(_))
}

fn is_container(v: &Jsonb) -> bool {
    matches!(v, Jsonb::Array(_) | Jsonb::Object(_))
}

fn as_number(v: &Jsonb) -> Option<&Num> {
    match v {
        Jsonb::Number(n) => Some(n),
        _ => None,
    }
}

/// The elements of an array or the values of an object, in their order, as items.
fn children<'a>(v: &Value<'a>) -> Vec<Value<'a>> {
    let n = match &*v.json {
        Jsonb::Array(elements) => elements.len(),
        Jsonb::Object(pairs) => pairs.len(),
        _ => 0,
    };
    (0..n).map(|i| nth(v, i)).collect()
}

/// The `i`th element or value of the container `v`, borrowed where `v` is.
fn nth<'a>(v: &Value<'a>, i: usize) -> Value<'a> {
    let offset = v.offset.map(|at| child_offset(&v.json, at, i));
    let json = match &v.json {
        Cow::Borrowed(json) => Cow::Borrowed(match json {
            Jsonb::Array(elements) => &elements[i],
            Jsonb::Object(pairs) => &pairs[i].1,
            _ => unreachable!("a container"),
        }),
        Cow::Owned(json) => Cow::Owned(match json {
            Jsonb::Array(elements) => elements[i].clone(),
            Jsonb::Object(pairs) => pairs[i].1.clone(),
            _ => unreachable!("a container"),
        }),
    };
    Value {
        json,
        offset,
        datetime: None,
    }
}

fn member<'j>(v: &'j Jsonb, key: &str) -> Option<&'j Jsonb> {
    match v {
        Jsonb::Object(pairs) => pairs
            .binary_search_by(|(k, _)| key_order(k, key))
            .ok()
            .map(|i| &pairs[i].1),
        _ => None,
    }
}

fn int_item(n: i64) -> Value<'static> {
    Value::owned(Jsonb::Number(Num::from_i64(n)))
}

impl<'a> Exec<'a> {
    /// RETURN_ERROR: the error, or only that there was one where errors are suppressed.
    fn fail(&self, e: Refusal) -> Result<Res, Refusal> {
        match self.throw {
            true => Err(e),
            false => Ok(Res::Error),
        }
    }

    fn item<'p>(
        &mut self,
        at: At<'p>,
        jb: Value<'a>,
        found: Found<'_, 'a>,
    ) -> Result<Res, Refusal> {
        let lax = self.lax;
        self.item_unwrap(at, jb, found, lax)
    }

    /// executeNextItem: the next accessor over `v`, or `v` found where there is none.
    fn next<'p>(&mut self, at: At<'p>, v: Value<'a>, found: Found<'_, 'a>) -> Result<Res, Refusal> {
        match at.next() {
            Some(next) => self.item(next, v, found),
            None => {
                if let Some(found) = found {
                    found.push(v);
                }
                Ok(Res::Ok)
            }
        }
    }

    /// executeItemUnwrapTargetArray: `at` over each element of the array `jb`.
    fn unwrap_array<'p>(
        &mut self,
        at: Option<At<'p>>,
        jb: Value<'a>,
        found: Found<'_, 'a>,
        unwrap_elements: bool,
    ) -> Result<Res, Refusal> {
        self.any(at, &jb, found, 1, 1, 1, false, unwrap_elements)
    }

    /// executeItemOptUnwrapTarget.
    fn item_unwrap<'p>(
        &mut self,
        at: At<'p>,
        jb: Value<'a>,
        mut found: Found<'_, 'a>,
        unwrap: bool,
    ) -> Result<Res, Refusal> {
        let node = at.node();
        let unwrapping = unwrap && is_array(&jb);
        Ok(match node {
            Node::Null | Node::Bool(_) | Node::Number(_) | Node::String(_) | Node::Variable(_) => {
                if at.next().is_none() && found.is_none() && !matches!(node, Node::Variable(_)) {
                    return Ok(Res::Ok);
                }
                let v = self.scalar(node)?;
                // A variable's base object is vars, its id 1, while the path goes on from it.
                let saved = self.base;
                if let (Node::Variable(_), Some(vars)) = (node, self.vars) {
                    self.base = Base::Tree(vars, 1);
                }
                let res = self.next(at, v, found);
                self.base = saved;
                return res;
            }
            Node::Binary(
                Op::And
                | Op::Or
                | Op::Equal
                | Op::NotEqual
                | Op::Less
                | Op::Greater
                | Op::LessOrEqual
                | Op::GreaterOrEqual
                | Op::StartsWith,
                ..,
            )
            | Node::Unary(Unary::Not | Unary::IsUnknown | Unary::Exists, _)
            | Node::LikeRegex { .. } => {
                let st = self.truth(node, &jb)?;
                return self.bool_result(at, found, st);
            }
            Node::Binary(op, left, right) => {
                return self.arithmetic(at, *op, left, right, jb, found);
            }
            Node::Unary(op, arg) => return self.unary_arithmetic(at, *op, arg, jb, found),
            Node::AnyArray => match &*jb {
                Jsonb::Array(_) => return self.unwrap_array(at.next(), jb, found, self.lax),
                _ if self.lax => return self.next(at, jb, found),
                _ if !self.ignore_structural => {
                    return self.fail(Refusal::new(
                        "22039",
                        "jsonpath wildcard array accessor can only be applied to an array",
                    ));
                }
                _ => Res::NotFound,
            },
            Node::AnyKey => match &*jb {
                Jsonb::Object(_) => {
                    let lax = self.lax;
                    return self.any(at.next(), &jb, found, 1, 1, 1, false, lax);
                }
                _ if unwrapping => return self.unwrap_array(Some(at), jb, found, false),
                _ if !self.ignore_structural => {
                    return self.fail(Refusal::new(
                        "2203C",
                        "jsonpath wildcard member accessor can only be applied to an object",
                    ));
                }
                _ => Res::NotFound,
            },
            Node::Index(subscripts) => {
                if !is_array(&jb) && !self.lax {
                    return match self.ignore_structural {
                        false => self.fail(Refusal::new(
                            "22039",
                            "jsonpath array accessor can only be applied to an array",
                        )),
                        true => Ok(Res::NotFound),
                    };
                }
                let saved = self.innermost;
                let result = self.subscripts(at, subscripts, jb, found);
                self.innermost = saved;
                return result;
            }
            Node::Any { first, last } => {
                let mut res = Res::NotFound;
                if *first == 0 {
                    let saved = std::mem::replace(&mut self.ignore_structural, true);
                    let r = self.next(at, jb.clone(), found.as_deref_mut());
                    self.ignore_structural = saved;
                    res = r?;
                    if res == Res::Ok && found.is_none() {
                        return Ok(res);
                    }
                }
                if is_container(&jb) {
                    let lax = self.lax;
                    res = self.any(at.next(), &jb, found, 1, *first, *last, true, lax)?;
                }
                res
            }
            Node::Key(key) => match &*jb {
                Jsonb::Object(pairs) => match pairs.binary_search_by(|(k, _)| key_order(k, key)) {
                    Ok(i) => {
                        let v = nth(&jb, i);
                        return self.next(at, v, found);
                    }
                    Err(_) if !self.ignore_structural => {
                        return self.fail(Refusal::new(
                            "2203A",
                            format!("JSON object does not contain key \"{key}\""),
                        ));
                    }
                    Err(_) => Res::NotFound,
                },
                _ if unwrapping => return self.unwrap_array(Some(at), jb, found, false),
                _ if !self.ignore_structural => {
                    return self.fail(Refusal::new(
                        "2203A",
                        "jsonpath member accessor can only be applied to an object",
                    ));
                }
                _ => Res::NotFound,
            },
            Node::Current => {
                let current = self.current.clone();
                return self.next(at, current, found);
            }
            Node::Root => {
                let saved = std::mem::replace(&mut self.base, Base::Tree(self.root, 0));
                let res = self.next(at, Value::borrowed(self.root), found);
                self.base = saved;
                return res;
            }
            Node::Filter(arg) => {
                if unwrapping {
                    return self.unwrap_array(Some(at), jb, found, false);
                }
                match self.nested_truth(arg, &jb)? {
                    Truth::True => return self.next(at, jb, found),
                    _ => Res::NotFound,
                }
            }
            Node::Method(Method::Type) => {
                let name = match jb.datetime {
                    Some(value) => datetime_type_name(value),
                    None => jb.type_name(),
                };
                return self.next(at, Value::owned(Jsonb::String(name.to_owned())), found);
            }
            Node::Method(Method::Size) => {
                let size = match &*jb {
                    Jsonb::Array(elements) => elements.len() as i64,
                    _ if !self.lax && !self.ignore_structural => {
                        return self.fail(Refusal::new(
                            "22039",
                            "jsonpath item method .size() can only be applied to an array",
                        ));
                    }
                    _ if !self.lax => return Ok(Res::NotFound),
                    _ => 1,
                };
                return self.next(at, int_item(size), found);
            }
            Node::Method(method @ (Method::Abs | Method::Floor | Method::Ceiling)) => {
                if unwrapping {
                    return self.unwrap_array(Some(at), jb, found, false);
                }
                let Some(n) = as_number(&jb) else {
                    return self.fail(Refusal::new(
                        "22036",
                        format!(
                            "jsonpath item method .{}() can only be applied to a numeric value",
                            method.name()
                        ),
                    ));
                };
                let n = match method {
                    Method::Abs => n.abs(),
                    Method::Floor => n.ceil(false),
                    _ => n.ceil(true),
                };
                if at.next().is_none() && found.is_none() {
                    return Ok(Res::Ok);
                }
                return self.next(at, Value::owned(Jsonb::Number(n)), found);
            }
            Node::Method(Method::KeyValue) => {
                if unwrapping {
                    return self.unwrap_array(Some(at), jb, found, false);
                }
                return self.keyvalue(at, jb, found);
            }
            Node::Method(Method::Date) | Node::Datetime(..) => {
                if unwrapping {
                    return self.unwrap_array(Some(at), jb, found, false);
                }
                let (kind, arg) = match node {
                    Node::Datetime(kind, arg) => (Some(*kind), arg.as_deref()),
                    _ => (None, None),
                };
                let value = match self.datetime(kind, arg, &jb)? {
                    Ok(value) => value,
                    Err(res) => return Ok(res),
                };
                return self.next(at, Value::of_datetime(value), found);
            }
            Node::Method(method) => {
                if unwrapping {
                    return self.unwrap_array(Some(at), jb, found, false);
                }
                let v = match self.convert(*method, None, &jb)? {
                    Ok(v) => v,
                    Err(res) => return Ok(res),
                };
                return self.next(at, v, found);
            }
            Node::Decimal(precision, scale) => {
                if unwrapping {
                    return self.unwrap_array(Some(at), jb, found, false);
                }
                let typmod = precision.as_deref().map(|p| (p, scale.as_deref()));
                let v = match self.convert(Method::Number, Some(typmod), &jb)? {
                    Ok(v) => v,
                    Err(res) => return Ok(res),
                };
                return self.next(at, v, found);
            }
            Node::Last => {
                if at.next().is_none() && found.is_none() {
                    return Ok(Res::Ok);
                }
                return self.next(at, int_item(self.innermost - 1), found);
            }
        })
    }

    /// Where the containers of `root` are in it, worked out once for the objects of one array.
    fn placed_in(&mut self, root: &'a Jsonb) -> &HashMap<*const Jsonb, usize> {
        if !matches!(&self.placed, Some((of, _)) if std::ptr::eq(*of, root)) {
            let mut placed = HashMap::new();
            place(root, 0, &mut placed);
            self.placed = Some((root, placed));
        }
        &self.placed.as_ref().expect("just placed").1
    }

    /// executeKeyValueMethod: an object of each pair, its key, its value, and an id from where
    /// the object is in its base object; each made object the base of the path after it.
    fn keyvalue<'p>(
        &mut self,
        at: At<'p>,
        jb: Value<'a>,
        mut found: Found<'_, 'a>,
    ) -> Result<Res, Refusal> {
        let Jsonb::Object(pairs) = &*jb else {
            return self.fail(Refusal::new(
                "2203C",
                "jsonpath item method .keyvalue() can only be applied to an object",
            ));
        };
        if pairs.is_empty() {
            return Ok(Res::NotFound);
        }
        let offset = match (self.base, &jb.json) {
            (Base::Tree(root, _), Cow::Borrowed(json)) => {
                let json: *const Jsonb = *json;
                self.placed_in(root).get(&json).copied().unwrap_or(0)
            }
            _ => jb.offset.unwrap_or(0),
        };
        let base_id = match self.base {
            Base::None => 0,
            Base::Tree(_, id) | Base::Made(id) => id,
        };
        let id = Jsonb::Number(Num::from_i64(offset as i64 + base_id * 10_000_000_000));
        let has_next = at.next().is_some();
        let mut res = Res::NotFound;
        for (key, value) in pairs {
            res = Res::Ok;
            if !has_next && found.is_none() {
                break;
            }
            let object = Jsonb::Object(vec![
                ("id".to_owned(), id.clone()),
                ("key".to_owned(), Jsonb::String(key.clone())),
                ("value".to_owned(), value.clone()),
            ]);
            let made = Value {
                json: Cow::Owned(object),
                offset: Some(0),
                datetime: None,
            };
            let saved = std::mem::replace(&mut self.base, Base::Made(self.generated));
            self.generated += 1;
            let r = self.next(at, made, found.as_deref_mut());
            self.base = saved;
            res = r?;
            if res == Res::Error || (res == Res::Ok && found.is_none()) {
                break;
            }
        }
        Ok(res)
    }

    /// A literal, or a variable's value from vars.
    fn scalar(&self, node: &Node) -> Result<Value<'a>, Refusal> {
        Ok(Value::owned(match node {
            Node::Null => Jsonb::Null,
            Node::Bool(b) => Jsonb::Bool(*b),
            Node::Number(n) => Jsonb::Number(n.clone()),
            Node::String(s) => Jsonb::String(s.clone()),
            Node::Variable(name) => {
                return match self.vars.and_then(|vars| member(vars, name)) {
                    Some(v) => Ok(Value::borrowed(v)),
                    None => Err(Refusal::new(
                        "42704",
                        format!("could not find jsonpath variable \"{name}\""),
                    )),
                };
            }
            _ => unreachable!("a scalar item"),
        }))
    }

    /// The subscripts of `[…]` over `jb`, an array or, in lax mode, an item taken as one.
    fn subscripts<'p>(
        &mut self,
        at: At<'p>,
        subscripts: &'p [(Item, Option<Item>)],
        jb: Value<'a>,
        mut found: Found<'_, 'a>,
    ) -> Result<Res, Refusal> {
        let (singleton, size) = match &*jb {
            Jsonb::Array(elements) => (false, elements.len() as i64),
            _ => (true, 1),
        };
        self.innermost = size;
        let has_next = at.next().is_some();
        let mut res = Res::NotFound;
        for (from, to) in subscripts {
            let index_from = match self.index(from, &jb)? {
                Ok(i) => i,
                Err(r) => return Ok(r),
            };
            let index_to = match to {
                Some(to) => match self.index(to, &jb)? {
                    Ok(i) => i,
                    Err(r) => return Ok(r),
                },
                None => index_from,
            };
            if !self.ignore_structural
                && (index_from < 0 || index_from > index_to || index_to >= size)
            {
                return self.fail(Refusal::new(
                    "22033",
                    "jsonpath array subscript is out of bounds",
                ));
            }
            res = Res::NotFound;
            for index in index_from.max(0)..=index_to.min(size - 1) {
                let v = match singleton {
                    true => jb.clone(),
                    false => nth(&jb, index as usize),
                };
                if !has_next && found.is_none() {
                    return Ok(Res::Ok);
                }
                res = self.next(at, v, found.as_deref_mut())?;
                if res == Res::Error || (res == Res::Ok && found.is_none()) {
                    break;
                }
            }
            if res == Res::Error || (res == Res::Ok && found.is_none()) {
                break;
            }
        }
        Ok(res)
    }

    /// getArrayIndex: a subscript's single number, truncated to an integer.
    fn index(&mut self, item: &Item, jb: &Value<'a>) -> Result<Result<i64, Res>, Refusal> {
        let mut found = Vec::new();
        if self.item(At::head(item), jb.clone(), Some(&mut found))? == Res::Error {
            return Ok(Err(Res::Error));
        }
        let n = match found.as_slice() {
            [v] => as_number(v).cloned(),
            _ => None,
        };
        let Some(n) = n else {
            return self
                .fail(Refusal::new(
                    "22033",
                    "jsonpath array subscript is not a single numeric value",
                ))
                .map(Err);
        };
        match n.round(0, false).to_int(32, "integer") {
            Ok(i) => Ok(Ok(i)),
            Err(_) => self
                .fail(Refusal::new(
                    "22033",
                    "jsonpath array subscript is out of integer range",
                ))
                .map(Err),
        }
    }

    /// executeAnyItem: `at` over the items of `jb` from level `first` to `last` down, or those
    /// items found where `at` is None. `.**{last}` alone takes only what is not a container.
    #[allow(clippy::too_many_arguments)]
    fn any<'p>(
        &mut self,
        at: Option<At<'p>>,
        jb: &Value<'a>,
        mut found: Found<'_, 'a>,
        level: u32,
        first: u32,
        last: u32,
        ignore_structural: bool,
        unwrap_next: bool,
    ) -> Result<Res, Refusal> {
        let mut res = Res::NotFound;
        if level > last {
            return Ok(res);
        }
        for v in children(jb) {
            if level >= first || (first == LAST_LEVEL && last == LAST_LEVEL && !is_container(&v)) {
                match at {
                    Some(at) => {
                        let saved = self.ignore_structural;
                        if ignore_structural {
                            self.ignore_structural = true;
                        }
                        let r = self.item_unwrap(at, v.clone(), found.as_deref_mut(), unwrap_next);
                        self.ignore_structural = saved;
                        res = r?;
                        if res == Res::Error || (res == Res::Ok && found.is_none()) {
                            break;
                        }
                    }
                    None => match found.as_deref_mut() {
                        Some(found) => found.push(v.clone()),
                        None => return Ok(Res::Ok),
                    },
                }
            }
            if level < last && is_container(&v) {
                res = self.any(
                    at,
                    &v,
                    found.as_deref_mut(),
                    level + 1,
                    first,
                    last,
                    ignore_structural,
                    unwrap_next,
                )?;
                if res == Res::Error || (res == Res::Ok && found.is_none()) {
                    break;
                }
            }
        }
        Ok(res)
    }

    /// executeItemOptUnwrapResult: in lax mode with `unwrap`, the arrays found unwrapped.
    fn item_unwrap_result(
        &mut self,
        item: &Item,
        jb: Value<'a>,
        unwrap: bool,
        mut found: Found<'_, 'a>,
    ) -> Result<Res, Refusal> {
        if !(unwrap && self.lax) {
            return self.item(At::head(item), jb, found);
        }
        let mut seq = Vec::new();
        if self.item(At::head(item), jb, Some(&mut seq))? == Res::Error {
            return Ok(Res::Error);
        }
        for v in seq {
            match is_array(&v) {
                true => drop(self.unwrap_array(None, v, found.as_deref_mut(), false)?),
                false => {
                    if let Some(found) = found.as_deref_mut() {
                        found.push(v);
                    }
                }
            }
        }
        Ok(Res::Ok)
    }

    /// executeItemOptUnwrapResultNoThrow.
    fn item_unwrap_result_quiet(
        &mut self,
        item: &Item,
        jb: Value<'a>,
        unwrap: bool,
        found: Found<'_, 'a>,
    ) -> Result<Res, Refusal> {
        let saved = std::mem::replace(&mut self.throw, false);
        let res = self.item_unwrap_result(item, jb, unwrap, found);
        self.throw = saved;
        res
    }

    /// executeBoolItem.
    fn truth(&mut self, node: &Node, jb: &Value<'a>) -> Result<Truth, Refusal> {
        Ok(match node {
            Node::Binary(Op::And, left, right) => {
                let res = self.truth(predicate_node(left), jb)?;
                if res == Truth::False {
                    return Ok(Truth::False);
                }
                match self.truth(predicate_node(right), jb)? {
                    Truth::True => res,
                    res2 => res2,
                }
            }
            Node::Binary(Op::Or, left, right) => {
                let res = self.truth(predicate_node(left), jb)?;
                if res == Truth::True {
                    return Ok(Truth::True);
                }
                match self.truth(predicate_node(right), jb)? {
                    Truth::False => res,
                    res2 => res2,
                }
            }
            Node::Unary(Unary::Not, arg) => match self.truth(predicate_node(arg), jb)? {
                Truth::Unknown => Truth::Unknown,
                Truth::True => Truth::False,
                Truth::False => Truth::True,
            },
            Node::Unary(Unary::IsUnknown, arg) => match self.truth(predicate_node(arg), jb)? {
                Truth::Unknown => Truth::True,
                _ => Truth::False,
            },
            Node::Binary(Op::StartsWith, left, right) => {
                self.predicate(left, Some(right), jb, false, &|whole, initial| {
                    Ok(match (&*whole.json, initial.map(|i| &*i.json)) {
                        (Jsonb::String(w), Some(Jsonb::String(i))) if whole.datetime.is_none() => {
                            match w.starts_with(i.as_str()) {
                                true => Truth::True,
                                false => Truth::False,
                            }
                        }
                        _ => Truth::Unknown,
                    })
                })?
            }
            Node::Binary(op, left, right) => {
                let zone = self.zone;
                self.predicate(left, Some(right), jb, true, &|l, r| {
                    compare(*op, l, r.expect("a comparison's right operand"), &zone)
                })?
            }
            Node::LikeRegex {
                expr,
                pattern,
                flags,
            } => {
                let re = like_regex(pattern, *flags)?;
                self.predicate(expr, None, jb, false, &|s, _| {
                    Ok(match &*s.json {
                        Jsonb::String(text) if s.datetime.is_none() => match re.is_match(text)? {
                            true => Truth::True,
                            false => Truth::False,
                        },
                        _ => Truth::Unknown,
                    })
                })?
            }
            Node::Unary(Unary::Exists, arg) => {
                if !self.lax {
                    let mut vals = Vec::new();
                    match self.item_unwrap_result_quiet(arg, jb.clone(), false, Some(&mut vals))? {
                        Res::Error => Truth::Unknown,
                        _ if vals.is_empty() => Truth::False,
                        _ => Truth::True,
                    }
                } else {
                    match self.item_unwrap_result_quiet(arg, jb.clone(), false, None)? {
                        Res::Error => Truth::Unknown,
                        Res::Ok => Truth::True,
                        Res::NotFound => Truth::False,
                    }
                }
            }
            _ => unreachable!("a predicate"),
        })
    }

    /// executeNestedBoolItem: a filter's predicate, with `@` the item filtered.
    fn nested_truth(&mut self, arg: &Item, jb: &Value<'a>) -> Result<Truth, Refusal> {
        let saved = std::mem::replace(&mut self.current, jb.clone());
        let res = self.truth(&arg.head, jb);
        self.current = saved;
        res
    }

    /// executePredicate: true where any pair of the operands' items satisfies it, unknown where
    /// one errs. Strict mode looks at every pair, for errors.
    fn predicate(
        &mut self,
        left: &Item,
        right: Option<&Item>,
        jb: &Value<'a>,
        unwrap_right: bool,
        exec: &Test<'_, 'a>,
    ) -> Result<Truth, Refusal> {
        let mut lseq = Vec::new();
        if self.item_unwrap_result_quiet(left, jb.clone(), true, Some(&mut lseq))? == Res::Error {
            return Ok(Truth::Unknown);
        }
        let mut rseq = Vec::new();
        if let Some(right) = right
            && self.item_unwrap_result_quiet(right, jb.clone(), unwrap_right, Some(&mut rseq))?
                == Res::Error
        {
            return Ok(Truth::Unknown);
        }
        let (mut error, mut found) = (false, false);
        for l in &lseq {
            let pairs: Vec<Option<&Value<'a>>> = match right {
                Some(_) => rseq.iter().map(Some).collect(),
                None => vec![None],
            };
            for r in pairs {
                match exec(l, r)? {
                    Truth::Unknown if !self.lax => return Ok(Truth::Unknown),
                    Truth::Unknown => error = true,
                    Truth::True if self.lax => return Ok(Truth::True),
                    Truth::True => found = true,
                    Truth::False => {}
                }
            }
        }
        Ok(match (found, error) {
            (true, _) => Truth::True,
            (_, true) => Truth::Unknown,
            _ => Truth::False,
        })
    }

    /// appendBoolResult: a predicate's truth as an item, unknown as null.
    fn bool_result<'p>(
        &mut self,
        at: At<'p>,
        found: Found<'_, 'a>,
        st: Truth,
    ) -> Result<Res, Refusal> {
        if at.next().is_none() && found.is_none() {
            return Ok(Res::Ok);
        }
        let v = match st {
            Truth::Unknown => Jsonb::Null,
            st => Jsonb::Bool(st == Truth::True),
        };
        self.next(at, Value::owned(v), found)
    }

    /// executeBinaryArithmExpr: each operand a single number, arrays unwrapped in lax mode.
    fn arithmetic<'p>(
        &mut self,
        at: At<'p>,
        op: Op,
        left: &Item,
        right: &Item,
        jb: Value<'a>,
        found: Found<'_, 'a>,
    ) -> Result<Res, Refusal> {
        let mut lseq = Vec::new();
        if self.item_unwrap_result(left, jb.clone(), true, Some(&mut lseq))? == Res::Error {
            return Ok(Res::Error);
        }
        let mut rseq = Vec::new();
        if self.item_unwrap_result(right, jb, true, Some(&mut rseq))? == Res::Error {
            return Ok(Res::Error);
        }
        let single = |seq: &[Value<'a>]| match seq {
            [v] => as_number(v).cloned(),
            _ => None,
        };
        let Some(l) = single(&lseq) else {
            return self.fail(Refusal::new(
                "22038",
                format!(
                    "left operand of jsonpath operator {} is not a single numeric value",
                    op.name()
                ),
            ));
        };
        let Some(r) = single(&rseq) else {
            return self.fail(Refusal::new(
                "22038",
                format!(
                    "right operand of jsonpath operator {} is not a single numeric value",
                    op.name()
                ),
            ));
        };
        let res = match op {
            Op::Add => Ok(l.add(&r)),
            Op::Sub => Ok(l.sub(&r)),
            Op::Mul => Ok(l.mul(&r)),
            Op::Div => l.div(&r),
            _ => l.modulo(&r),
        };
        let res = match res {
            Ok(res) => res,
            Err(e) => return self.fail(e),
        };
        if at.next().is_none() && found.is_none() {
            return Ok(Res::Ok);
        }
        self.next(at, Value::owned(Jsonb::Number(res)), found)
    }

    /// executeUnaryArithmExpr: `+` and `-` over each number of the operand's items.
    fn unary_arithmetic<'p>(
        &mut self,
        at: At<'p>,
        op: Unary,
        arg: &Item,
        jb: Value<'a>,
        mut found: Found<'_, 'a>,
    ) -> Result<Res, Refusal> {
        let mut seq = Vec::new();
        if self.item_unwrap_result(arg, jb, true, Some(&mut seq))? == Res::Error {
            return Ok(Res::Error);
        }
        let has_next = at.next().is_some();
        let mut res = Res::NotFound;
        for v in seq {
            let n = match as_number(&v) {
                Some(_) if !has_next && found.is_none() => return Ok(Res::Ok),
                Some(n) => n.clone(),
                None if !has_next && found.is_none() => continue,
                None => {
                    let sign = if op == Unary::Plus { "+" } else { "-" };
                    return self.fail(Refusal::new(
                        "2203B",
                        format!("operand of unary jsonpath operator {sign} is not a numeric value"),
                    ));
                }
            };
            let n = match op {
                Unary::Minus => n.neg(),
                _ => n,
            };
            match self.next(at, Value::owned(Jsonb::Number(n)), found.as_deref_mut())? {
                Res::Error => return Ok(Res::Error),
                Res::Ok if found.is_none() => return Ok(Res::Ok),
                Res::Ok => res = Res::Ok,
                Res::NotFound => {}
            }
        }
        Ok(res)
    }

    /// The conversion methods: .double(), .bigint(), .integer(), .boolean(), .number(),
    /// .string(), and .decimal(precision, scale) as .number() with `typmod`. Err: the result of
    /// a suppressed error.
    #[allow(clippy::type_complexity)]
    fn convert(
        &self,
        method: Method,
        typmod: Option<Option<(&Item, Option<&Item>)>>,
        jb: &Value<'a>,
    ) -> Result<Result<Value<'a>, Res>, Refusal> {
        let name = match typmod {
            Some(_) => "decimal",
            None => method.name(),
        };
        let fail = |message: String| self.fail(Refusal::new("22036", message)).map(Err);
        let invalid = |text: &str, type_name: &str| {
            fail(format!(
                "argument \"{text}\" of jsonpath item method .{name}() is invalid for type {type_name}"
            ))
        };
        let not_allowed = || {
            fail(format!(
                "NaN or Infinity is not allowed for jsonpath item method .{name}()"
            ))
        };
        let wrong_type = |kinds: &str| {
            fail(format!(
                "jsonpath item method .{name}() can only be applied to {kinds} value"
            ))
        };
        // A datetime is none of the types the others read; .string() shows it as a result does.
        let jb: &Jsonb = match jb.datetime {
            Some(_) if method != Method::String => &Jsonb::Null,
            _ => jb,
        };
        let v = match (method, jb) {
            (Method::Double, Jsonb::Number(_) | Jsonb::String(_)) => {
                let text = match jb {
                    Jsonb::Number(n) => n.to_text(),
                    _ => string_of(jb).to_owned(),
                };
                let value = match crate::types::float_in(&text, false) {
                    Ok(value) => value,
                    Err(_) => return invalid(&text, "double precision"),
                };
                if value.is_infinite() || value.is_nan() {
                    return not_allowed();
                }
                // A number stays as it is; a string is the double it reads as.
                match jb {
                    Jsonb::Number(_) => jb.clone(),
                    _ => Jsonb::Number(Num::from_f64(value)),
                }
            }
            (Method::Double, _) => return wrong_type("a string or numeric"),
            (Method::Bigint | Method::Integer, Jsonb::Number(_) | Jsonb::String(_)) => {
                let (bits, type_name) = match method {
                    Method::Bigint => (64, "bigint"),
                    _ => (32, "integer"),
                };
                let value = match jb {
                    Jsonb::Number(n) => n.to_int(bits, type_name).map_err(|_| n.to_text()),
                    _ => {
                        let text = string_of(jb);
                        let (min, max) = match bits {
                            64 => (i64::MIN, i64::MAX),
                            _ => (i64::from(i32::MIN), i64::from(i32::MAX)),
                        };
                        crate::types::int_in(text, min, max, type_name).map_err(|_| text.to_owned())
                    }
                };
                match value {
                    Ok(value) => Jsonb::Number(Num::from_i64(value)),
                    Err(text) => return invalid(&text, type_name),
                }
            }
            (Method::Bigint | Method::Integer, _) => return wrong_type("a string or numeric"),
            (Method::Boolean, Jsonb::Bool(b)) => Jsonb::Bool(*b),
            (Method::Boolean, Jsonb::Number(n)) => {
                let text = n.to_text();
                match crate::types::int_in(
                    &text,
                    i64::from(i32::MIN),
                    i64::from(i32::MAX),
                    "integer",
                ) {
                    Ok(i) => Jsonb::Bool(i != 0),
                    Err(_) => return invalid(&text, "boolean"),
                }
            }
            (Method::Boolean, Jsonb::String(text)) => match crate::types::bool_in(text) {
                Ok(b) => Jsonb::Bool(b),
                Err(_) => return invalid(text, "boolean"),
            },
            (Method::Boolean, _) => return wrong_type("a boolean, string, or numeric"),
            (Method::Number, Jsonb::Number(_) | Jsonb::String(_)) => {
                let (n, text) = match jb {
                    Jsonb::Number(n) => (n.clone(), n.to_text()),
                    _ => {
                        let text = string_of(jb);
                        match Num::parse(text) {
                            Ok(n) => (n, text.to_owned()),
                            Err(_) => return invalid(text, "numeric"),
                        }
                    }
                };
                if !matches!(n, Num::Fin(..)) {
                    return not_allowed();
                }
                match typmod.flatten() {
                    None => Jsonb::Number(n),
                    Some((precision, scale)) => {
                        let int = |item: Option<&Item>| match item.map(|i| &i.head) {
                            None => Ok(0),
                            Some(Node::Number(n)) => n.to_int(32, "integer"),
                            Some(_) => unreachable!("a decimal's argument is a number"),
                        };
                        let Ok(p) = int(Some(precision)) else {
                            return fail(format!(
                                "precision of jsonpath item method .{name}() is out of range for type integer"
                            ));
                        };
                        let Ok(s) = int(scale) else {
                            return fail(format!(
                                "scale of jsonpath item method .{name}() is out of range for type integer"
                            ));
                        };
                        // make_numeric_typmod_safe's refusals, which silent does not quiet.
                        if !(1..=1000).contains(&p) {
                            return Err(Refusal::new(
                                "22023",
                                format!("NUMERIC precision {p} must be between 1 and 1000"),
                            ));
                        }
                        if !(-1000..=1000).contains(&s) {
                            return Err(Refusal::new(
                                "22023",
                                format!("NUMERIC scale {s} must be between -1000 and 1000"),
                            ));
                        }
                        match with_typmod(&n, p, s) {
                            Some(n) => Jsonb::Number(n),
                            None => return invalid(&text, "numeric"),
                        }
                    }
                }
            }
            (Method::Number, _) => return wrong_type("a string or numeric"),
            (Method::String, Jsonb::String(s)) => Jsonb::String(s.clone()),
            (Method::String, Jsonb::Number(n)) => Jsonb::String(n.to_text()),
            (Method::String, Jsonb::Bool(b)) => Jsonb::String(b.to_string()),
            (Method::String, _) => return wrong_type("a boolean, string, numeric, or datetime"),
            _ => unreachable!("a conversion method"),
        };
        Ok(Ok(Value::owned(v)))
    }
}

impl Exec<'_> {
    /// executeDateTimeMethod: a string read as a datetime, by .datetime()'s template or the first
    /// of the ISO formats that fits it; .date() (`kind` None), .time() and the others then convert
    /// it to their type, the seconds rounded to `arg`'s precision.
    fn datetime(
        &self,
        kind: Option<Datetime>,
        arg: Option<&Item>,
        jb: &Value,
    ) -> Result<Result<Typed, Res>, Refusal> {
        let name = kind.map_or("date", Datetime::name);
        let fail = |e: Refusal| self.fail(e).map(Err);
        let text = match (&*jb.json, jb.datetime) {
            (Jsonb::String(text), None) => text.as_str(),
            _ => {
                return fail(Refusal::new(
                    "22031",
                    format!("jsonpath item method .{name}() can only be applied to a string"),
                ));
            }
        };
        let unrecognized = |name: &str| {
            Refusal::new(
                "22031",
                format!("{name} format is not recognized: \"{text}\""),
            )
        };
        let mut precision = None;
        let value = match (kind, arg) {
            (Some(Datetime::Any), Some(template)) => {
                let Node::String(template) = &template.head else {
                    unreachable!(".datetime()'s argument is a string");
                };
                // A template standard mode does not take is refused, silent or not.
                let nodes = parse_std(template)?;
                match parse_datetime(text, template, &nodes) {
                    Ok(value) => value,
                    Err(e) => return fail(e),
                }
            }
            _ => {
                if let Some(arg) = arg {
                    let Node::Number(n) = &arg.head else {
                        unreachable!("a precision is a number");
                    };
                    match n.to_int(32, "integer") {
                        Ok(p) => precision = Some(p as i32),
                        Err(_) => {
                            return fail(Refusal::new(
                                "22031",
                                format!(
                                    "time precision of jsonpath item method .{name}() is out of range for type integer"
                                ),
                            ));
                        }
                    }
                }
                let parsed = ISO_FORMATS
                    .iter()
                    .find_map(|(format, nodes)| parse_datetime(text, format, nodes).ok());
                match parsed {
                    Some(value) => value,
                    None if kind == Some(Datetime::Any) => {
                        return fail(unrecognized("datetime").hint(
                            "Use a datetime template argument to specify the input data format.",
                        ));
                    }
                    None => return fail(unrecognized(name)),
                }
            }
        };
        let zone = &self.zone;
        let day = USECS_PER_DAY;
        let days = |local: i64| local.div_euclid(day) as i32;
        Ok(Ok(match kind {
            Some(Datetime::Any) => value,
            None => match value {
                Typed::Date(_) => value,
                Typed::Time(_) | Typed::TimeTz(..) => return fail(unrecognized("date")),
                Typed::Timestamp(local) => Typed::Date(days(local)),
                Typed::TimestampTz(utc, _) => {
                    zone.check("timestamptz", "date")?;
                    Typed::Date(days(zone.local(utc)))
                }
            },
            Some(Datetime::Time) => {
                let time = match value {
                    Typed::Date(_) => return fail(unrecognized("time")),
                    Typed::Time(time) => time,
                    Typed::TimeTz(time, _) => {
                        zone.check("timetz", "time")?;
                        time
                    }
                    Typed::Timestamp(local) => local.rem_euclid(day),
                    Typed::TimestampTz(utc, _) => {
                        zone.check("timestamptz", "time")?;
                        zone.local(utc).rem_euclid(day)
                    }
                };
                Typed::Time(match precision {
                    Some(p) => round_time(time, time_precision("TIME", "", p)),
                    None => time,
                })
            }
            Some(Datetime::TimeTz) => {
                let (time, east) = match value {
                    Typed::Date(_) | Typed::Timestamp(_) => return fail(unrecognized("time_tz")),
                    Typed::Time(time) => {
                        zone.check("time", "timetz")?;
                        (time, zone.time_offset(time))
                    }
                    Typed::TimeTz(time, east) => (time, east),
                    Typed::TimestampTz(utc, _) => {
                        (zone.local(utc).rem_euclid(day), zone.offset_at(utc))
                    }
                };
                let time = match precision {
                    Some(p) => round_time(time, time_precision("TIME", " WITH TIME ZONE", p)),
                    None => time,
                };
                Typed::TimeTz(time, east)
            }
            Some(Datetime::Timestamp) => {
                let local = match value {
                    Typed::Date(date) => date_timestamp(date)?,
                    Typed::Time(_) | Typed::TimeTz(..) => return fail(unrecognized("timestamp")),
                    Typed::Timestamp(local) => local,
                    Typed::TimestampTz(utc, _) => {
                        zone.check("timestamptz", "timestamp")?;
                        zone.local(utc)
                    }
                };
                Typed::Timestamp(match precision {
                    Some(p) => round(local, time_precision("TIMESTAMP", "", p)),
                    None => local,
                })
            }
            Some(Datetime::TimestampTz) => {
                let (utc, east) = match value {
                    Typed::Date(date) => {
                        zone.check("date", "timestamptz")?;
                        zone.instant(date_timestamp(date)?)?
                    }
                    Typed::Time(_) | Typed::TimeTz(..) => {
                        return fail(unrecognized("timestamp_tz"));
                    }
                    Typed::Timestamp(local) => {
                        zone.check("timestamp", "timestamptz")?;
                        zone.instant(local)?
                    }
                    Typed::TimestampTz(utc, east) => (utc, east),
                };
                let utc = match precision {
                    Some(p) => round(utc, time_precision("TIMESTAMP", " WITH TIME ZONE", p)),
                    None => utc,
                };
                Typed::TimestampTz(utc, east)
            }
        }))
    }
}

/// The ISO formats .datetime() and the others try in turn without a template: date, time with a
/// zone, time, timestamp with a zone, timestamp; `T` too between a date and a time, as to_json
/// writes it.
static ISO_FORMATS: LazyLock<Vec<(&str, Vec<FormatNode>)>> = LazyLock::new(|| {
    [
        "yyyy-mm-dd",
        "HH24:MI:SS.USTZ",
        "HH24:MI:SSTZ",
        "HH24:MI:SS.US",
        "HH24:MI:SS",
        "yyyy-mm-dd HH24:MI:SS.USTZ",
        "yyyy-mm-dd HH24:MI:SSTZ",
        "yyyy-mm-dd\"T\"HH24:MI:SS.USTZ",
        "yyyy-mm-dd\"T\"HH24:MI:SSTZ",
        "yyyy-mm-dd HH24:MI:SS.US",
        "yyyy-mm-dd HH24:MI:SS",
        "yyyy-mm-dd\"T\"HH24:MI:SS.US",
        "yyyy-mm-dd\"T\"HH24:MI:SS",
    ]
    .into_iter()
    .map(|format| (format, parse_std(format).expect("a standard format")))
    .collect()
});

/// anytime_typmod_check and anytimestamp_typmod_check: past 6 digits, 6, with Postgres's
/// warning. The grammar takes no negative precision.
pub(crate) fn time_precision(type_name: &str, zoned: &str, precision: i32) -> i32 {
    if precision > 6 {
        crate::server::raise_warning_code(
            "22023",
            format!("{type_name}({precision}){zoned} precision reduced to maximum allowed, 6"),
        );
        return 6;
    }
    precision
}

/// The session's zone, which the datetime methods convert and compare in, and whether the
/// function is a _tz one: only those convert between a type with a zone and one without.
#[derive(Clone, Copy, Debug, Default)]
pub struct Zone {
    pub zone: Option<datafusion::arrow::array::timezone::Tz>,
    pub use_tz: bool,
}

impl Zone {
    /// checkTimezoneIsUsedForCast, which silent does not quiet.
    fn check(&self, from: &str, to: &str) -> Result<(), Refusal> {
        match self.use_tz {
            true => Ok(()),
            false => Err(Refusal::unsupported(format!(
                "cannot convert value from {from} to {to} without time zone usage"
            ))
            .hint("Use *_tz() function for time zone support.")),
        }
    }

    /// The zone's offset east at the instant `utc`.
    fn offset_at(&self, utc: i64) -> i32 {
        match (&self.zone, chrono::DateTime::from_timestamp_micros(utc)) {
            (Some(zone), Some(at)) => zone
                .offset_from_utc_datetime(&at.naive_utc())
                .fix()
                .local_minus_utc(),
            _ => 0,
        }
    }

    /// The local time of the instant `utc`.
    fn local(&self, utc: i64) -> i64 {
        utc + i64::from(self.offset_at(utc)) * 1_000_000
    }

    /// The instant of the local time `local` and the offset it has there
    /// (DetermineTimeZoneOffset).
    fn instant(&self, local: i64) -> Result<(i64, i32), Refusal> {
        let east = match &self.zone {
            Some(zone) => zone_offset(zone, local),
            None => 0,
        };
        let utc = local
            .checked_sub(i64::from(east) * 1_000_000)
            .ok_or_else(|| Refusal::new("22008", "timestamp out of range"))?;
        Ok((utc, east))
    }

    /// time_timetz: the zone's offset at `time` today.
    fn time_offset(&self, time: i64) -> i32 {
        let now = self.local(chrono::Utc::now().timestamp_micros());
        let today = now.div_euclid(USECS_PER_DAY) * USECS_PER_DAY;
        match &self.zone {
            Some(zone) => zone_offset(zone, today + time),
            None => 0,
        }
    }
}

/// JsonbTypeName of a datetime.
fn datetime_type_name(value: Typed) -> &'static str {
    match value {
        Typed::Date(_) => "date",
        Typed::Time(_) => "time without time zone",
        Typed::TimeTz(..) => "time with time zone",
        Typed::Timestamp(_) => "timestamp without time zone",
        Typed::TimestampTz(..) => "timestamp with time zone",
    }
}

/// JsonEncodeDateTime: ISO, `T` between the date and the time, an offset with its minutes, the
/// era last; a timestamptz in the offset it was read or made with.
fn datetime_json(value: Typed) -> String {
    let offset = |east: i32| {
        let sign = if east >= 0 { '+' } else { '-' };
        let east = east.unsigned_abs();
        let (h, m, s) = (east / 3600, east / 60 % 60, east % 60);
        match s {
            0 => format!("{sign}{h:02}:{m:02}"),
            s => format!("{sign}{h:02}:{m:02}:{s:02}"),
        }
    };
    let stamp = |local: i64, zone: Option<i32>| {
        let date = date_text(local.div_euclid(USECS_PER_DAY) as i32, "ISO");
        let (date, era) = match date.strip_suffix(" BC") {
            Some(date) => (date.to_owned(), " BC"),
            None => (date, ""),
        };
        let time = time_text(local.rem_euclid(USECS_PER_DAY));
        let zone = zone.map(offset).unwrap_or_default();
        format!("{date}T{time}{zone}{era}")
    };
    match value {
        Typed::Date(date) => date_text(date, "ISO"),
        Typed::Time(time) => time_text(time),
        Typed::TimeTz(time, east) => format!("{}{}", time_text(time), offset(east)),
        Typed::Timestamp(local) => stamp(local, None),
        Typed::TimestampTz(utc, east) => stamp(utc + i64::from(east) * 1_000_000, Some(east)),
    }
}

/// compareDatetime: None for types not comparable (a date or timestamp and a time); a type with
/// a zone and one without converted in the session's zone, which only the _tz functions may.
fn compare_datetime(x: Typed, y: Typed, zone: &Zone) -> Result<Option<Ordering>, Refusal> {
    use Typed::*;
    let day = i128::from(USECS_PER_DAY);
    // A date's instant at midnight in the session's zone (date2timestamptz).
    let midnight = |date: i32| -> Result<i128, Refusal> {
        zone.check("date", "timestamptz")?;
        let local = i128::from(date) * day;
        let east = match (&zone.zone, i64::try_from(local)) {
            (Some(z), Ok(local)) => zone_offset(z, local),
            _ => 0,
        };
        Ok(local - i128::from(east) * 1_000_000)
    };
    let instant = |local: i64| -> Result<i128, Refusal> {
        zone.check("timestamp", "timestamptz")?;
        Ok(i128::from(zone.instant(local)?.0))
    };
    // timetz_cmp: by the instant, then the zone further west first.
    let timetz = |(t1, e1): (i64, i32), (t2, e2): (i64, i32)| {
        let (u1, u2) = (
            t1 - i64::from(e1) * 1_000_000,
            t2 - i64::from(e2) * 1_000_000,
        );
        u1.cmp(&u2).then(e2.cmp(&e1))
    };
    let time_tz = |time: i64| -> Result<(i64, i32), Refusal> {
        zone.check("time", "timetz")?;
        Ok((time, zone.time_offset(time)))
    };
    Ok(Some(match (x, y) {
        (Date(a), Date(b)) => a.cmp(&b),
        (Date(a), Timestamp(b)) => (i128::from(a) * day).cmp(&i128::from(b)),
        (Date(a), TimestampTz(b, _)) => midnight(a)?.cmp(&i128::from(b)),
        (Time(a), Time(b)) => a.cmp(&b),
        (Time(a), TimeTz(b, e)) => timetz(time_tz(a)?, (b, e)),
        (TimeTz(a, e), Time(b)) => timetz((a, e), time_tz(b)?),
        (TimeTz(a, e1), TimeTz(b, e2)) => timetz((a, e1), (b, e2)),
        (Timestamp(a), Timestamp(b)) => a.cmp(&b),
        (Timestamp(a), TimestampTz(b, _)) => instant(a)?.cmp(&i128::from(b)),
        (TimestampTz(a, _), TimestampTz(b, _)) => a.cmp(&b),
        (Timestamp(_) | TimestampTz(..), Date(_)) | (TimestampTz(..), Timestamp(_)) => {
            return Ok(compare_datetime(y, x, zone)?.map(Ordering::reverse));
        }
        (Date(_) | Timestamp(_) | TimestampTz(..), Time(_) | TimeTz(..))
        | (Time(_) | TimeTz(..), Date(_) | Timestamp(_) | TimestampTz(..)) => return Ok(None),
    }))
}

fn string_of(v: &Jsonb) -> &str {
    match v {
        Jsonb::String(s) => s,
        _ => unreachable!("a string"),
    }
}

// .keyvalue()'s ids count bytes of Postgres's binary jsonb (jsonb_util.c convertJsonbValue):
// a container is 4-byte aligned, a header word, a JEntry word for each element, or each key
// and value, then their data, an object's keys before its values; a string its bytes; a
// numeric 4-byte aligned, its varlena; null and booleans nothing.

fn align(at: usize) -> usize {
    at.next_multiple_of(4)
}

/// Where the data of `v`, put at `at`, ends.
fn stored_end(v: &Jsonb, at: usize) -> usize {
    match v {
        Jsonb::Null | Jsonb::Bool(_) => at,
        Jsonb::String(s) => at + s.len(),
        Jsonb::Number(n) => align(at) + numeric_size(n),
        Jsonb::Array(_) | Jsonb::Object(_) => {
            let mut end = 0;
            for_each_child(v, align(at), |_, child_at| end = child_at);
            end
        }
    }
}

/// `f` with each element, or each key and value, of the container `v` at `at` and where its
/// data starts, in their order; then None and where the container ends.
fn for_each_child(v: &Jsonb, at: usize, mut f: impl FnMut(Option<&Jsonb>, usize)) {
    let entries = match v {
        Jsonb::Array(elements) => elements.len(),
        Jsonb::Object(pairs) => 2 * pairs.len(),
        _ => unreachable!("a container"),
    };
    let mut pos = at + 4 + 4 * entries;
    let keys: Vec<Jsonb>;
    let items: Vec<&Jsonb> = match v {
        Jsonb::Array(elements) => elements.iter().collect(),
        Jsonb::Object(pairs) => {
            keys = pairs
                .iter()
                .map(|(k, _)| Jsonb::String(k.clone()))
                .collect();
            keys.iter().chain(pairs.iter().map(|(_, v)| v)).collect()
        }
        _ => unreachable!("a container"),
    };
    for item in items {
        let start = match item {
            Jsonb::Array(_) | Jsonb::Object(_) => align(pos),
            _ => pos,
        };
        f(Some(item), start);
        pos = stored_end(item, pos);
    }
    f(None, pos);
}

/// The varlena numeric_in makes: the short form where the weight and scale fit it.
fn numeric_size(n: &Num) -> usize {
    let Num::Fin(int, scale) = n else {
        return 6;
    };
    if int.magnitude().bits() == 0 {
        return 6;
    }
    // Base-10000 digits aligned on the point, zero digits at either end dropped.
    let text = int.magnitude().to_string();
    let scale = *scale as usize;
    let (whole, fraction) = match text.len() > scale {
        true => (
            text[..text.len() - scale].to_owned(),
            text[text.len() - scale..].to_owned(),
        ),
        false => (String::new(), format!("{text:0>scale$}")),
    };
    let whole = format!("{whole:0>width$}", width = whole.len().next_multiple_of(4));
    let fraction = format!(
        "{fraction:0<width$}",
        width = fraction.len().next_multiple_of(4)
    );
    let groups: Vec<&str> = whole
        .as_bytes()
        .chunks(4)
        .chain(fraction.as_bytes().chunks(4))
        .map(|g| std::str::from_utf8(g).expect("digits"))
        .collect();
    let first = groups
        .iter()
        .position(|g| *g != "0000")
        .expect("a nonzero digit");
    let last = groups
        .iter()
        .rposition(|g| *g != "0000")
        .expect("a nonzero digit");
    let weight = (whole.len() / 4) as i64 - 1 - first as i64;
    let digits = last - first + 1;
    let short = scale <= 63 && (-64..=63).contains(&weight);
    (if short { 6 } else { 8 }) + 2 * digits
}

/// Where the `i`th element or value of the container `v` at `at` starts.
fn child_offset(v: &Jsonb, at: usize, i: usize) -> usize {
    let skip = match v {
        Jsonb::Object(pairs) => pairs.len() + i,
        _ => i,
    };
    let mut seen = 0;
    let mut offset = 0;
    for_each_child(v, at, |item, start| {
        if item.is_some() {
            if seen == skip {
                offset = start;
            }
            seen += 1;
        }
    });
    offset
}

/// Puts in `placed` where each container of `v`, put at `at`, is; where the data of `v` ends.
#[recursive::recursive]
fn place(v: &Jsonb, at: usize, placed: &mut HashMap<*const Jsonb, usize>) -> usize {
    let at = match is_container(v) {
        true => align(at),
        false => return stored_end(v, at),
    };
    placed.insert(v, at);
    match v {
        Jsonb::Array(elements) => {
            let data = at + 4 + 4 * elements.len();
            (elements.iter()).fold(data, |at, v| place(v, at, placed))
        }
        Jsonb::Object(pairs) => {
            let keys: usize = pairs.iter().map(|(k, _)| k.len()).sum();
            let data = at + 4 + 8 * pairs.len() + keys;
            (pairs.iter()).fold(data, |at, (_, v)| place(v, at, placed))
        }
        _ => unreachable!("a container"),
    }
}

/// numeric_in with numeric(precision, scale)'s typmod: rounded to the scale, which may be
/// negative, None where the integer digits do not fit.
fn with_typmod(n: &Num, precision: i64, scale: i64) -> Option<Num> {
    let rounded = n.round(scale, true);
    let Num::Fin(int, places) = &rounded else {
        return None;
    };
    let digits = int.magnitude().to_string().len() as i64;
    let integer_digits = (digits - i64::from(*places)).max(0);
    (int.magnitude().bits() == 0 || integer_digits <= precision - scale).then_some(rounded)
}

/// A predicate's node: a predicate has no accessor after it.
fn predicate_node(item: &Item) -> &Node {
    debug_assert!(
        item.chain.is_empty(),
        "a predicate has no accessor after it"
    );
    &item.head
}

/// compareItems: items of one type compared as that type; null with another type unequal;
/// other types, and containers, not comparable. Datetimes compare as compareDatetime does.
fn compare(op: Op, a: &Value, b: &Value, zone: &Zone) -> Result<Truth, Refusal> {
    let ordering = match (a.datetime, b.datetime, &*a.json, &*b.json) {
        (Some(x), Some(y), ..) => match compare_datetime(x, y, zone)? {
            Some(ordering) => ordering,
            None => return Ok(Truth::Unknown),
        },
        (.., Jsonb::Null, Jsonb::Null) => Ordering::Equal,
        (.., Jsonb::Null, _) | (.., Jsonb::Null) => {
            return Ok(match op {
                Op::NotEqual => Truth::True,
                _ => Truth::False,
            });
        }
        (None, None, Jsonb::Bool(x), Jsonb::Bool(y)) => x.cmp(y),
        (None, None, Jsonb::Number(x), Jsonb::Number(y)) => x.compare(y),
        (None, None, Jsonb::String(x), Jsonb::String(y)) => x.as_bytes().cmp(y.as_bytes()),
        _ => return Ok(Truth::Unknown),
    };
    let holds = match op {
        Op::Equal => ordering.is_eq(),
        Op::NotEqual => ordering.is_ne(),
        Op::Less => ordering.is_lt(),
        Op::Greater => ordering.is_gt(),
        Op::LessOrEqual => ordering.is_le(),
        _ => ordering.is_ge(),
    };
    Ok(match holds {
        true => Truth::True,
        false => Truth::False,
    })
}

/// executeJsonPath: the path over `json`, the items found where `found` is given; errors
/// suppressed unless `throw`. Strict mode without `found` still finds every item, for errors.
pub fn execute<'a>(
    path: &JsonPath,
    json: &'a Jsonb,
    vars: Option<&'a Jsonb>,
    throw: bool,
    found: Option<&mut Vec<Value<'a>>>,
    zone: Zone,
) -> Result<Res, Refusal> {
    if let Some(vars) = vars
        && !matches!(vars, Jsonb::Object(_))
    {
        return Err(
            Refusal::new("22023", "\"vars\" argument is not an object").detail(
                "Jsonpath parameters should be encoded as key-value pairs of \"vars\" object.",
            ),
        );
    }
    let mut exec = Exec {
        vars,
        root: json,
        current: Value::borrowed(json),
        base: Base::None,
        placed: None,
        generated: 1 + i64::from(vars.is_some()),
        innermost: -1,
        lax: path.lax,
        ignore_structural: path.lax,
        throw,
        zone,
    };
    let at = At::head(&path.expr);
    if !path.lax && found.is_none() {
        let mut vals = Vec::new();
        return Ok(
            match exec.item(at, Value::borrowed(json), Some(&mut vals))? {
                Res::Error => Res::Error,
                _ if vals.is_empty() => Res::NotFound,
                _ => Res::Ok,
            },
        );
    }
    exec.item(at, Value::borrowed(json), found)
}

/// jsonb_path_query: the items found; those found before a suppressed error too.
pub fn query(
    path: &JsonPath,
    json: &Jsonb,
    vars: Option<&Jsonb>,
    silent: bool,
    zone: Zone,
) -> Result<Vec<Jsonb>, Refusal> {
    let mut found = Vec::new();
    execute(path, json, vars, !silent, Some(&mut found), zone)?;
    Ok(found.into_iter().map(Value::into_jsonb).collect())
}

/// jsonb_path_exists: None where an error was suppressed.
pub fn exists(
    path: &JsonPath,
    json: &Jsonb,
    vars: Option<&Jsonb>,
    silent: bool,
    zone: Zone,
) -> Result<Option<bool>, Refusal> {
    Ok(match execute(path, json, vars, !silent, None, zone)? {
        Res::Error => None,
        res => Some(res == Res::Ok),
    })
}

/// jsonb_path_match: the single boolean found; null for a single null.
pub fn path_match(
    path: &JsonPath,
    json: &Jsonb,
    vars: Option<&Jsonb>,
    silent: bool,
    zone: Zone,
) -> Result<Option<bool>, Refusal> {
    let mut found = Vec::new();
    execute(path, json, vars, !silent, Some(&mut found), zone)?;
    match found.as_slice() {
        [v] if matches!(**v, Jsonb::Bool(_)) => Ok(Some(**v == Jsonb::Bool(true))),
        [v] if **v == Jsonb::Null => Ok(None),
        _ if !silent => Err(Refusal::new("22038", "single boolean result is expected")),
        _ => Ok(None),
    }
}

// ---------------------------------------------------------------------------------------------
// like_regex: Postgres's regular expressions (pgregex.rs)

/// jspConvertRegexFlags: like_regex's flags as the library's: without `s`, `.` and a negated
/// bracket miss a newline (REG_NLSTOP); `m` anchors `^` and `$` at newlines too (REG_NLANCH); `q`
/// takes the pattern as written. `x` is refused where the flags are read (regex_flags).
fn regex_cflags(flags: u8) -> i32 {
    use crate::pgregex::{REG_ADVANCED, REG_ICASE, REG_NLANCH, REG_NLSTOP, REG_QUOTE};
    let mut cflags = REG_ADVANCED;
    if flags & REGEX_ICASE != 0 {
        cflags |= REG_ICASE;
    }
    if flags & REGEX_QUOTE != 0 {
        cflags = (cflags & !REG_ADVANCED) | REG_QUOTE;
    } else {
        if flags & REGEX_DOTALL == 0 {
            cflags |= REG_NLSTOP;
        }
        if flags & REGEX_MLINE != 0 {
            cflags |= REG_NLANCH;
        }
    }
    cflags
}

/// The pattern with its flags compiled, once of the last 32 (RE_compile_and_cache), refused as
/// makeItemLikeRegex refuses it.
fn like_regex(pattern: &str, flags: u8) -> Result<std::rc::Rc<crate::pgregex::Regex>, Refusal> {
    crate::pgregex::compiled(pattern, regex_cflags(flags))
}
