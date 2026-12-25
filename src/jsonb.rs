//! jsonb values as Postgres has them (D70): its input function, its output text, its equality,
//! and what its operators compute. json.rs plans the operators onto these; the values are the
//! text the leaves give them, which their jsonb_out wrote, so reading it back gives the value the
//! leaves have.

use std::cmp::Ordering;

use crate::numeric::Num;
use crate::server::Refusal;

#[derive(Clone, Debug, PartialEq)]
pub enum Jsonb {
    Null,
    Bool(bool),
    Number(Num),
    String(String),
    Array(Vec<Jsonb>),
    /// Postgres's order: keys by length, then by byte; each key once, the last value written.
    Object(Vec<(String, Jsonb)>),
}

/// What setPath does where `path` ends (its op_type).
#[derive(Clone, Copy)]
pub enum PathOp<'a> {
    /// jsonb_set: the value put in place of what is there, or where `create` added if only the
    /// last step finds nothing.
    Set { value: &'a Jsonb, create: bool },
    /// jsonb_insert: the value added before (or `after`) the element there; an object's key must
    /// not exist.
    Insert { value: &'a Jsonb, after: bool },
    /// `#-`: what is there taken out.
    Delete,
}

impl<'a> PathOp<'a> {
    /// JB_PATH_CREATE_OR_INSERT: the value a last step finding nothing adds, if it does.
    fn created(self) -> Option<&'a Jsonb> {
        match self {
            PathOp::Set {
                value,
                create: true,
            }
            | PathOp::Insert { value, .. } => Some(value),
            _ => None,
        }
    }
}

fn syntax(detail: impl Into<String>) -> Refusal {
    Refusal::new("22P02", "invalid input syntax for type json").detail(detail)
}

fn invalid_token(token: &str) -> Refusal {
    syntax(format!("Token \"{token}\" is invalid."))
}

fn cannot_delete(message: &str) -> Refusal {
    Refusal::new("22023", message)
}

/// The key order of Postgres's jsonb objects (lengthCompareJsonbString).
pub(crate) fn key_order(a: &str, b: &str) -> Ordering {
    a.len()
        .cmp(&b.len())
        .then_with(|| a.as_bytes().cmp(b.as_bytes()))
}

#[derive(Debug, PartialEq)]
enum Token {
    BeginObject,
    EndObject,
    BeginArray,
    EndArray,
    Comma,
    Colon,
    String(String),
    Number(Num),
    True,
    False,
    Null,
    End,
}

/// json_lex: a token and its text, which the parser's messages quote.
struct Lexer<'a> {
    text: &'a str,
    at: usize,
    /// Whether strings' escapes are read, as jsonb and the json functions do; json_in only checks
    /// their syntax, keeping `\u0000` and a lone surrogate as written.
    unescape: bool,
}

/// JSON_ALPHANUMERIC_CHAR: what a word or a number's trailing garbage runs over.
fn alphanumeric(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

impl<'a> Lexer<'a> {
    fn next(&mut self) -> Result<(Token, &'a str), Refusal> {
        let bytes = self.text.as_bytes();
        while self.at < bytes.len() && matches!(bytes[self.at], b' ' | b'\t' | b'\n' | b'\r') {
            self.at += 1;
        }
        let start = self.at;
        let Some(&first) = bytes.get(start) else {
            return Ok((Token::End, ""));
        };
        let punctuation = match first {
            b'{' => Some(Token::BeginObject),
            b'}' => Some(Token::EndObject),
            b'[' => Some(Token::BeginArray),
            b']' => Some(Token::EndArray),
            b',' => Some(Token::Comma),
            b':' => Some(Token::Colon),
            _ => None,
        };
        if let Some(token) = punctuation {
            self.at += 1;
            return Ok((token, &self.text[start..self.at]));
        }
        let token = match first {
            b'"' => self.string()?,
            b'-' | b'0'..=b'9' => self.number()?,
            _ => {
                while self.at < bytes.len() && alphanumeric(bytes[self.at]) {
                    self.at += 1;
                }
                if self.at == start {
                    // Not alphanumeric, so one ASCII character.
                    self.at = start + 1;
                    return Err(invalid_token(&self.text[start..start + 1]));
                }
                match &self.text[start..self.at] {
                    "true" => Token::True,
                    "false" => Token::False,
                    "null" => Token::Null,
                    word => return Err(invalid_token(word)),
                }
            }
        };
        Ok((token, &self.text[start..self.at]))
    }

    /// json_lex_number's grammar, `-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?`, then the
    /// value as numeric_in reads it: Postgres keeps a number's scale, `1.50` printing so.
    fn number(&mut self) -> Result<Token, Refusal> {
        let bytes = self.text.as_bytes();
        let start = self.at;
        let digit = |at: usize| bytes.get(at).is_some_and(u8::is_ascii_digit);
        let mut at = start;
        let mut error = false;
        if bytes[at] == b'-' {
            at += 1;
        }
        match bytes.get(at) {
            Some(b'0') => at += 1,
            Some(b'1'..=b'9') => {
                while digit(at) {
                    at += 1;
                }
            }
            _ => error = true,
        }
        if bytes.get(at) == Some(&b'.') {
            at += 1;
            if !digit(at) {
                error = true;
            }
            while digit(at) {
                at += 1;
            }
        }
        if matches!(bytes.get(at), Some(b'e' | b'E')) {
            at += 1;
            if matches!(bytes.get(at), Some(b'+' | b'-')) {
                at += 1;
            }
            if !digit(at) {
                error = true;
            }
            while digit(at) {
                at += 1;
            }
        }
        while at < bytes.len() && alphanumeric(bytes[at]) {
            error = true;
            at += 1;
        }
        self.at = at;
        let text = &self.text[start..at];
        if error {
            return Err(invalid_token(text));
        }
        Ok(Token::Number(Num::parse(text)?))
    }

    /// json_lex_string, de-escaping as jsonb does: `\u0000` has no text, and a surrogate must be
    /// half of a pair.
    /// Where it refuses the string, `self.at` is where Postgres's lexer stopped, which the
    /// CONTEXT shows the text up to (json_context): past the character or escape at fault, but
    /// before a character that must be escaped.
    fn string(&mut self) -> Result<Token, Refusal> {
        let text = self.text;
        let bytes = text.as_bytes();
        let start = self.at;
        let mut at = start + 1;
        let mut out = String::new();
        let mut high: Option<u32> = None;
        let unterminated = |at: usize| invalid_token(&text[start..at.min(bytes.len())]);
        let low_surrogate = || syntax("Unicode low surrogate must follow a high surrogate.");
        let past = |at: usize| at + text[at..].chars().next().map_or(0, char::len_utf8);
        loop {
            let Some(&b) = bytes.get(at) else {
                self.at = bytes.len();
                return Err(unterminated(at));
            };
            match b {
                b'"' => {
                    self.at = at + 1;
                    if high.is_some() {
                        return Err(low_surrogate());
                    }
                    return Ok(Token::String(out));
                }
                b'\\' => {
                    at += 1;
                    let Some(&escape) = bytes.get(at) else {
                        self.at = bytes.len();
                        return Err(unterminated(at));
                    };
                    if escape == b'u' {
                        let mut code = 0;
                        for i in 1..=4 {
                            let Some(&h) = bytes.get(at + i) else {
                                self.at = bytes.len();
                                return Err(unterminated(at + i));
                            };
                            let Some(d) = (h as char).to_digit(16) else {
                                self.at = past(at + i);
                                return Err(syntax(
                                    "\"\\u\" must be followed by four hexadecimal digits.",
                                ));
                            };
                            code = code * 16 + d;
                        }
                        at += 5;
                        if !self.unescape {
                            continue;
                        }
                        self.at = at;
                        match code {
                            0xD800..=0xDBFF => {
                                if high.is_some() {
                                    return Err(syntax(
                                        "Unicode high surrogate must not follow a high surrogate.",
                                    ));
                                }
                                high = Some(code);
                                continue;
                            }
                            0xDC00..=0xDFFF => {
                                let Some(h) = high.take() else {
                                    return Err(low_surrogate());
                                };
                                code = 0x10000 + ((h - 0xD800) << 10) + (code - 0xDC00);
                            }
                            _ if high.is_some() => return Err(low_surrogate()),
                            0 => {
                                return Err(Refusal::new(
                                    "22P05",
                                    "unsupported Unicode escape sequence",
                                )
                                .detail("\\u0000 cannot be converted to text."));
                            }
                            _ => {}
                        }
                        out.push(char::from_u32(code).expect("not a surrogate"));
                        continue;
                    }
                    if high.is_some() {
                        self.at = past(at);
                        return Err(low_surrogate());
                    }
                    out.push(match escape {
                        b'"' => '"',
                        b'\\' => '\\',
                        b'/' => '/',
                        b'b' => '\u{8}',
                        b'f' => '\u{c}',
                        b'n' => '\n',
                        b'r' => '\r',
                        b't' => '\t',
                        _ => {
                            let c = text[at..].chars().next().unwrap_or_default();
                            self.at = past(at);
                            return Err(syntax(format!("Escape sequence \"\\{c}\" is invalid.")));
                        }
                    });
                    at += 1;
                }
                b if b < 0x20 => {
                    self.at = at;
                    return Err(syntax(format!(
                        "Character with value 0x{b:02x} must be escaped."
                    )));
                }
                _ => {
                    if high.is_some() {
                        self.at = past(at);
                        return Err(low_surrogate());
                    }
                    let run = bytes[at..]
                        .iter()
                        .position(|&b| b == b'"' || b == b'\\' || b < 0x20)
                        .map_or(bytes.len(), |n| at + n);
                    out.push_str(&text[at..run]);
                    at = run;
                }
            }
        }
    }
}

/// json_in: the syntax Postgres's json parser checks, in its words; json keeps the text.
pub fn check_json(text: &str) -> Result<(), Refusal> {
    (Jsonb::parse_as(text, true, false).map(drop)).map_err(|e| e.literal(text))
}

/// What the parser expected, for the message naming what it found instead.
fn expected(what: &str, (token, text): (Token, &str)) -> Refusal {
    match token {
        Token::End => syntax("The input string ended unexpectedly."),
        _ => syntax(format!("Expected {what}, but found \"{text}\".")),
    }
}

/// The arrays and objects a value nests at most: Postgres 17's jsonb_in and jsonb_out ran 14,501
/// with its default max_stack_depth.
const DEPTH: usize = 14_500;

struct Parser<'a> {
    lexer: Lexer<'a>,
    depth: usize,
    /// json's: objects as written, keys in their order and repeated, where jsonb orders them.
    written: bool,
}

impl<'a> Parser<'a> {
    #[recursive::recursive]
    fn value(&mut self, first: (Token, &'a str)) -> Result<Jsonb, Refusal> {
        Ok(match first.0 {
            Token::String(s) => Jsonb::String(s),
            Token::Number(n) => Jsonb::Number(n),
            Token::True => Jsonb::Bool(true),
            Token::False => Jsonb::Bool(false),
            Token::Null => Jsonb::Null,
            Token::BeginArray | Token::BeginObject => {
                if self.depth == DEPTH {
                    return Err(Refusal::too_deep());
                }
                self.depth += 1;
                let value = match first.0 {
                    Token::BeginArray => self.array()?,
                    _ => self.object()?,
                };
                self.depth -= 1;
                value
            }
            _ => return Err(expected("JSON value", first)),
        })
    }

    fn array(&mut self) -> Result<Jsonb, Refusal> {
        let mut elements = Vec::new();
        let mut next = self.lexer.next()?;
        if next.0 == Token::EndArray {
            return Ok(Jsonb::Array(elements));
        }
        loop {
            elements.push(self.value(next)?);
            match self.lexer.next()? {
                (Token::Comma, _) => next = self.lexer.next()?,
                (Token::EndArray, _) => return Ok(Jsonb::Array(elements)),
                other => return Err(expected("\",\" or \"]\"", other)),
            }
        }
    }

    fn object(&mut self) -> Result<Jsonb, Refusal> {
        let mut pairs: Vec<(String, Jsonb)> = Vec::new();
        let mut next = self.lexer.next()?;
        if next.0 == Token::EndObject {
            return Ok(Jsonb::Object(pairs));
        }
        let mut what = "string or \"}\"";
        loop {
            let Token::String(key) = next.0 else {
                return Err(expected(what, next));
            };
            match self.lexer.next()? {
                (Token::Colon, _) => {}
                other => return Err(expected("\":\"", other)),
            }
            let first = self.lexer.next()?;
            pairs.push((key, self.value(first)?));
            match self.lexer.next()? {
                (Token::Comma, _) => next = self.lexer.next()?,
                (Token::EndObject, _) => break,
                other => return Err(expected("\",\" or \"}\"", other)),
            }
            what = "string";
        }
        Ok(match self.written {
            true => Jsonb::Object(pairs),
            false => Jsonb::object(pairs),
        })
    }
}

impl Jsonb {
    /// jsonb_in, whose refusal points at a literal of the text.
    pub fn parse(text: &str) -> Result<Jsonb, Refusal> {
        Self::parse_as(text, false, true).map_err(|e| e.literal(text))
    }

    /// A json value as the json functions read it: its objects as written, its escapes read.
    pub fn parse_json(text: &str) -> Result<Jsonb, Refusal> {
        Self::parse_as(text, true, true)
    }

    fn parse_as(text: &str, written: bool, unescape: bool) -> Result<Jsonb, Refusal> {
        Self::parse_at(text, written, unescape, |end| json_context(text, end))
    }

    /// The value of `text`, or the refusal with the CONTEXT `context` gives where the lexer
    /// stopped.
    fn parse_at(
        text: &str,
        written: bool,
        unescape: bool,
        context: impl Fn(usize) -> String,
    ) -> Result<Jsonb, Refusal> {
        let mut parser = Parser {
            lexer: Lexer {
                text,
                at: 0,
                unescape,
            },
            depth: 0,
            written,
        };
        let value = (|| {
            let first = parser.lexer.next()?;
            let value = parser.value(first)?;
            match parser.lexer.next()? {
                (Token::End, _) => Ok(value),
                other => Err(expected("end of input", other)),
            }
        })();
        value.map_err(|e| match e.code {
            "54001" => e,
            _ => e.context(|| context(parser.lexer.at)),
        })
    }

    /// An object of `pairs` in Postgres's key order, the last of a key's values kept.
    fn object(mut pairs: Vec<(String, Jsonb)>) -> Jsonb {
        // Stable: of equal keys the last written stays last, and is the one kept.
        pairs.sort_by(|a, b| key_order(&a.0, &b.0));
        let mut kept: Vec<(String, Jsonb)> = Vec::with_capacity(pairs.len());
        for pair in pairs {
            match kept.last_mut() {
                Some(last) if last.0 == pair.0 => *last = pair,
                _ => kept.push(pair),
            }
        }
        Jsonb::Object(kept)
    }

    /// json_object_keys and jsonb_object_keys: an object's keys in its order, which is the text's
    /// for json.
    pub fn object_keys(self, function: &str) -> Result<Vec<String>, Refusal> {
        let kind = match self {
            Jsonb::Object(pairs) => return Ok(pairs.into_iter().map(|(key, _)| key).collect()),
            Jsonb::Array(_) => "an array",
            _ => "a scalar",
        };
        Err(Refusal::new(
            "22023",
            format!("cannot call {function} on {kind}"),
        ))
    }

    /// The rows of jsonb_array_elements and jsonb_each (`each`), and of their _text forms
    /// (`text`): each key (each's, empty for an element) and its value as jsonb_out writes it,
    /// or as `->>` gives it.
    pub fn set_rows(
        self,
        function: &str,
        each: bool,
        text: bool,
    ) -> Result<Vec<(String, Option<String>)>, Refusal> {
        let value = |v: Jsonb| match text {
            true => v.as_text(),
            false => Some(v.to_text()),
        };
        let message = match (self, each) {
            (Jsonb::Array(elements), false) => {
                return Ok(elements
                    .into_iter()
                    .map(|v| (String::new(), value(v)))
                    .collect());
            }
            (Jsonb::Object(pairs), true) => {
                return Ok(pairs.into_iter().map(|(k, v)| (k, value(v))).collect());
            }
            (_, true) => format!("cannot call {function} on a non-object"),
            (Jsonb::Object(_), false) => "cannot extract elements from an object".to_owned(),
            (_, false) => "cannot extract elements from a scalar".to_owned(),
        };
        Err(Refusal::new("22023", message))
    }

    /// The rows of json_array_elements and json_each (`each`), and of their _text forms (`text`),
    /// over `text`: each key and its value as it is written, which Postgres gives unchanged
    /// where jsonb's are normalized, escapes and all; a string's text, read, for the _text forms.
    /// What is not an array, or an object, is refused at its first token, as Postgres's parser
    /// calls its function's actions as it reads; `text` is json, which json_in has read.
    pub fn json_set_rows(
        text: &str,
        function: &str,
        each: bool,
        as_text: bool,
    ) -> Result<Vec<(String, Option<String>)>, Refusal> {
        let mut parser = Parser {
            lexer: Lexer {
                text,
                at: 0,
                unescape: false,
            },
            depth: 0,
            written: true,
        };
        // The parser's refusals, not the function's own, show where it stopped.
        Self::json_set_rows_in(&mut parser, function, each, as_text).map_err(|e| match e.code {
            "22P02" | "22P05" => e.context(|| json_context(text, parser.lexer.at)),
            _ => e,
        })
    }

    fn json_set_rows_in(
        parser: &mut Parser,
        function: &str,
        each: bool,
        as_text: bool,
    ) -> Result<Vec<(String, Option<String>)>, Refusal> {
        let text = parser.lexer.text;
        // A string read again, its escapes now, refused where in `text` it stopped.
        let read = |written: &str| {
            let offset = written.as_ptr() as usize - text.as_ptr() as usize;
            Jsonb::parse_at(written, true, true, |end| json_context(text, offset + end))
        };
        let first = parser.lexer.next()?;
        let (open, close) = match each {
            true => (Token::BeginObject, Token::EndObject),
            false => (Token::BeginArray, Token::EndArray),
        };
        let kind = match first.0 {
            ref token if *token == open => None,
            Token::BeginObject => Some("cannot call {function} on a non-array"),
            Token::BeginArray => Some("cannot deconstruct an array as an object"),
            _ if each => Some("cannot deconstruct a scalar"),
            _ => Some("cannot call {function} on a scalar"),
        };
        if let Some(message) = kind {
            return Err(Refusal::new(
                "22023",
                message.replace("{function}", function),
            ));
        }
        let offset = |token: &str| token.as_ptr() as usize - text.as_ptr() as usize;
        let mut rows = Vec::new();
        let mut next = parser.lexer.next()?;
        if next.0 != close {
            loop {
                let mut key = String::new();
                if each {
                    if !matches!(next.0, Token::String(_)) {
                        let what = match rows.is_empty() {
                            true => "string or \"}\"",
                            false => "string",
                        };
                        return Err(expected(what, next));
                    }
                    // The key's escapes read, as Postgres gives it.
                    if let Jsonb::String(written) = read(next.1)? {
                        key = written;
                    }
                    match parser.lexer.next()? {
                        (Token::Colon, _) => {}
                        other => return Err(expected("\":\"", other)),
                    }
                    next = parser.lexer.next()?;
                }
                let start = offset(next.1);
                let string = matches!(next.0, Token::String(_));
                let null = next.0 == Token::Null;
                parser.value(next)?;
                let written = &text[start..parser.lexer.at];
                let value = match (as_text, string, null) {
                    (true, _, true) => None,
                    (true, true, _) => read(written)?.as_text(),
                    _ => Some(written.to_owned()),
                };
                rows.push((key, value));
                match parser.lexer.next()? {
                    (Token::Comma, _) => next = parser.lexer.next()?,
                    (token, _) if token == close => break,
                    other if each => return Err(expected("\",\" or \"}\"", other)),
                    other => return Err(expected("\",\" or \"]\"", other)),
                }
            }
        }
        match parser.lexer.next()? {
            (Token::End, _) => Ok(rows),
            other => Err(expected("end of input", other)),
        }
    }

    /// jsonb_out.
    pub fn to_text(&self) -> String {
        let mut out = String::new();
        self.write(&mut out, false);
        out
    }

    /// The text two values have alike when Postgres's jsonb equality holds between them: numbers
    /// compare by value, `1.0` equal to `1`; the rest is jsonb_out's, which orders object keys.
    pub fn key(&self) -> String {
        let mut out = String::new();
        self.write(&mut out, true);
        out
    }

    /// Bytes in jsonb's order (compareJsonbContainers): null, string, number, bool, array,
    /// object; an array by its element count first, then its elements; an object by its pair
    /// count, then its keys and values in their stored order. Strings compare by byte, as in a
    /// database of the C.UTF-8 collation, strata's. Prefix-free, so that a value's bytes compare
    /// as the value wherever they stand in an array's.
    pub fn order_key(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            // The raw scalar a top-level scalar is held in counts as an array of one element,
            // which only an empty array has fewer of: `[]` first, before null.
            Jsonb::Array(elements) if elements.is_empty() => out.push(0),
            value => value.write_order(&mut out),
        }
        out
    }

    fn write_order(&self, out: &mut Vec<u8>) {
        let count = |out: &mut Vec<u8>, n: usize| out.extend((n as u32).to_be_bytes());
        match self {
            Jsonb::Null => out.push(1),
            Jsonb::String(s) => {
                out.push(2);
                // jsonb holds no NUL (\u0000 is refused), which ends the string.
                out.extend(s.as_bytes());
                out.push(0);
            }
            Jsonb::Number(n) => {
                out.push(3);
                out.extend(n.key());
            }
            Jsonb::Bool(b) => out.extend([4, u8::from(*b)]),
            Jsonb::Array(elements) => {
                out.push(5);
                count(out, elements.len());
                for e in elements {
                    e.write_order(out);
                }
            }
            Jsonb::Object(pairs) => {
                out.push(6);
                count(out, pairs.len());
                for (k, v) in pairs {
                    Jsonb::String(k.clone()).write_order(out);
                    v.write_order(out);
                }
            }
        }
    }

    fn write(&self, out: &mut String, key: bool) {
        match self {
            Jsonb::Null => out.push_str("null"),
            Jsonb::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Jsonb::Number(n) if key => out.push_str(&n.clone().trim_scale().to_text()),
            Jsonb::Number(n) => out.push_str(&n.to_text()),
            Jsonb::String(s) => write_string(out, s),
            Jsonb::Array(elements) => {
                out.push('[');
                for (i, e) in elements.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    e.write(out, key);
                }
                out.push(']');
            }
            Jsonb::Object(pairs) => {
                out.push('{');
                for (i, (k, v)) in pairs.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    write_string(out, k);
                    out.push_str(": ");
                    v.write(out, key);
                }
                out.push('}');
            }
        }
    }

    /// `->` of an index below 0: from the end of an array, a scalar being an array of itself.
    pub fn nth_from_end(&self, index: i64) -> Option<&Jsonb> {
        let elements = match self {
            Jsonb::Array(elements) => elements.as_slice(),
            Jsonb::Object(_) => return None,
            scalar => std::slice::from_ref(scalar),
        };
        let at = elements.len().checked_sub(index.unsigned_abs() as usize)?;
        elements.get(at)
    }

    fn container(&self) -> bool {
        matches!(self, Jsonb::Array(_) | Jsonb::Object(_))
    }

    fn get(&self, key: &str) -> Option<&Jsonb> {
        let Jsonb::Object(pairs) = self else {
            return None;
        };
        pairs
            .binary_search_by(|(k, _)| key_order(k, key))
            .ok()
            .map(|i| &pairs[i].1)
    }

    /// Scalars equal as jsonb's equality has them (equalsJsonbScalarValue).
    fn scalar_equal(&self, other: &Jsonb) -> bool {
        match (self, other) {
            (Jsonb::Number(a), Jsonb::Number(b)) => a.compare(b) == Ordering::Equal,
            (Jsonb::Array(_) | Jsonb::Object(_), _) | (_, Jsonb::Array(_) | Jsonb::Object(_)) => {
                false
            }
            (a, b) => a == b,
        }
    }

    /// `@>`, jsonb_contains: a scalar at the top is an array of itself, which an array contains
    /// as an element; but an object does not contain an array nor the reverse, nor a scalar an
    /// array.
    pub fn contains(&self, other: &Jsonb) -> bool {
        // Of different containers deep_contains finds nothing, and scalar_equal no container.
        match (self, other) {
            (Jsonb::Object(_), _) | (Jsonb::Array(_), Jsonb::Array(_)) => self.deep_contains(other),
            (Jsonb::Array(elements), scalar) => elements.iter().any(|e| e.scalar_equal(scalar)),
            (a, b) => a.scalar_equal(b),
        }
    }

    /// JsonbDeepContains of two containers below the top: an object's every key with a value its
    /// own contains (a scalar equal, a container of the same kind containing it); an array's every
    /// scalar element among the other's, each container element in one of the other's.
    fn deep_contains(&self, other: &Jsonb) -> bool {
        match (self, other) {
            (Jsonb::Object(_), Jsonb::Object(pairs)) => pairs.iter().all(|(k, want)| {
                self.get(k).is_some_and(|have| match want.container() {
                    false => have.scalar_equal(want),
                    true => have.deep_contains(want),
                })
            }),
            (Jsonb::Array(have), Jsonb::Array(want)) => want.iter().all(|w| match w.container() {
                false => have.iter().any(|h| h.scalar_equal(w)),
                true => have.iter().any(|h| h.deep_contains(w)),
            }),
            _ => false,
        }
    }

    /// `?`, jsonb_exists: a key of an object, a string element of an array, or the string a
    /// scalar is.
    pub fn exists(&self, key: &str) -> bool {
        match self {
            Jsonb::Object(_) => self.get(key).is_some(),
            Jsonb::Array(elements) => elements
                .iter()
                .any(|e| matches!(e, Jsonb::String(s) if s == key)),
            Jsonb::String(s) => s == key,
            _ => false,
        }
    }

    /// `#>`, get_jsonb_path_all: the value at `path`, keys into objects and indexes into arrays,
    /// NULL for a NULL step, a step finding nothing, or any step into a scalar.
    pub fn path(&self, path: &[Option<String>]) -> Option<&Jsonb> {
        let mut value = self;
        for step in path {
            let step = step.as_deref()?;
            value = match value {
                Jsonb::Object(_) => value.get(step)?,
                Jsonb::Array(elements) => {
                    let index = strtoint(step)?;
                    let index = match index {
                        0.. => index as usize,
                        _ => elements.len().checked_sub(index.unsigned_abs() as usize)?,
                    };
                    elements.get(index)?
                }
                _ => return None,
            };
        }
        Some(value)
    }

    /// The value as `#>>` and `->>` give it: a string's text, NULL for JSON's null.
    pub fn as_text(&self) -> Option<String> {
        match self {
            Jsonb::Null => None,
            Jsonb::String(s) => Some(s.clone()),
            v => Some(v.to_text()),
        }
    }

    /// `||`, jsonb_concat: two objects merged, the right one's values kept; otherwise the
    /// elements of both, an object or a scalar being an array of itself.
    pub fn concat(self, other: Jsonb) -> Jsonb {
        match (self, other) {
            (Jsonb::Object(mut a), Jsonb::Object(b)) => {
                a.extend(b);
                Jsonb::object(a)
            }
            (a, b) => {
                let elements = |v: Jsonb| match v {
                    Jsonb::Array(elements) => elements,
                    v => vec![v],
                };
                let mut out = elements(a);
                out.extend(elements(b));
                Jsonb::Array(out)
            }
        }
    }

    /// `-` of text or text[], jsonb_delete and jsonb_delete_array: the keys from an object, the
    /// string elements equal to one from an array. NULL keys are skipped.
    pub fn delete_keys(self, keys: &[Option<String>]) -> Result<Jsonb, Refusal> {
        let doomed = |s: &str| keys.iter().flatten().any(|k| k == s);
        match self {
            Jsonb::Object(pairs) => Ok(Jsonb::Object(
                pairs.into_iter().filter(|(k, _)| !doomed(k)).collect(),
            )),
            Jsonb::Array(elements) => Ok(Jsonb::Array(
                elements
                    .into_iter()
                    .filter(|e| !matches!(e, Jsonb::String(s) if doomed(s)))
                    .collect(),
            )),
            _ => Err(cannot_delete("cannot delete from scalar")),
        }
    }

    /// `-` of an integer, jsonb_delete_idx: the element at the index, counted from the end when
    /// negative; none when out of range.
    pub fn delete_index(self, index: i64) -> Result<Jsonb, Refusal> {
        match self {
            Jsonb::Object(_) => Err(cannot_delete(
                "cannot delete from object using integer index",
            )),
            Jsonb::Array(mut elements) => {
                let n = elements.len() as i64;
                let at = if index < 0 { n + index } else { index };
                if (0..n).contains(&at) {
                    elements.remove(at as usize);
                }
                Ok(Jsonb::Array(elements))
            }
            _ => Err(cannot_delete("cannot delete from scalar")),
        }
    }

    /// jsonb_set, jsonb_insert and `#-` (jsonb_delete_path): `op` done at `path`, keys into
    /// objects and indexes into arrays, as setPath does it; the value as it is where a step finds
    /// nothing or reaches a scalar. A scalar is refused, an empty path or (but for creating) an
    /// empty container is the value itself.
    pub fn set_path(self, path: &[Option<String>], op: PathOp) -> Result<Jsonb, Refusal> {
        let empty = match &self {
            Jsonb::Array(elements) => elements.is_empty(),
            Jsonb::Object(pairs) => pairs.is_empty(),
            _ => {
                return Err(Refusal::new(
                    "22023",
                    match op {
                        PathOp::Delete => "cannot delete path in scalar",
                        _ => "cannot set path in scalar",
                    },
                ));
            }
        };
        match (empty && op.created().is_none()) || path.is_empty() {
            true => Ok(self),
            false => self.set_at(path, 0, op),
        }
    }

    /// setPath at `level`: a NULL step is refused at every level the walk reaches, scalars too.
    fn set_at(self, path: &[Option<String>], level: usize, op: PathOp) -> Result<Jsonb, Refusal> {
        let Some(step) = &path[level] else {
            return Err(Refusal::new(
                "22004",
                format!("path element at position {} is null", level + 1),
            ));
        };
        let last = level + 1 == path.len();
        Ok(match self {
            Jsonb::Object(mut pairs) => {
                match pairs.binary_search_by(|(k, _)| key_order(k, step)) {
                    Ok(i) if last => match op {
                        PathOp::Set { value, .. } => pairs[i].1 = value.clone(),
                        PathOp::Insert { .. } => {
                            return Err(Refusal::new("22023", "cannot replace existing key")
                                .hint("Try using the function jsonb_set to replace key value."));
                        }
                        PathOp::Delete => drop(pairs.remove(i)),
                    },
                    Ok(i) => {
                        let value = std::mem::replace(&mut pairs[i].1, Jsonb::Null);
                        pairs[i].1 = value.set_at(path, level + 1, op)?;
                    }
                    Err(i) => {
                        if let (true, Some(value)) = (last, op.created()) {
                            pairs.insert(i, (step.clone(), value.clone()));
                        }
                    }
                }
                Jsonb::Object(pairs)
            }
            Jsonb::Array(mut elements) => {
                let Some(index) = strtoint(step) else {
                    return Err(Refusal::new(
                        "22P02",
                        format!(
                            "path element at position {} is not an integer: \"{step}\"",
                            level + 1
                        ),
                    ));
                };
                let n = elements.len() as i64;
                // Counted from the end when negative; before the first (None) when past it.
                let at = match index {
                    ..0 if -index > n => None,
                    ..0 => Some(n + index),
                    _ => Some(index),
                };
                match at {
                    Some(i) if i < n && last => {
                        let i = i as usize;
                        match op {
                            PathOp::Set { value, .. } => elements[i] = value.clone(),
                            PathOp::Insert { value, after } => {
                                elements.insert(i + usize::from(after), value.clone())
                            }
                            PathOp::Delete => drop(elements.remove(i)),
                        }
                    }
                    Some(i) if i < n => {
                        let i = i as usize;
                        let value = std::mem::replace(&mut elements[i], Jsonb::Null);
                        elements[i] = value.set_at(path, level + 1, op)?;
                    }
                    // Not found: a new first element, or last.
                    at => {
                        if let (true, Some(value)) = (last, op.created()) {
                            match at {
                                None => elements.insert(0, value.clone()),
                                Some(_) => elements.push(value.clone()),
                            }
                        }
                    }
                }
                Jsonb::Array(elements)
            }
            scalar => scalar,
        })
    }

    /// jsonb_strip_nulls: objects' fields of JSON null taken out, at every depth; arrays keep
    /// theirs.
    pub fn strip_nulls(self) -> Jsonb {
        match self {
            Jsonb::Object(pairs) => Jsonb::Object(
                (pairs.into_iter())
                    .filter(|(_, v)| *v != Jsonb::Null)
                    .map(|(k, v)| (k, v.strip_nulls()))
                    .collect(),
            ),
            Jsonb::Array(elements) => {
                Jsonb::Array(elements.into_iter().map(Jsonb::strip_nulls).collect())
            }
            scalar => scalar,
        }
    }

    /// jsonb_pretty: each element and field on a line of its own, indented four spaces a level.
    pub fn pretty(&self) -> String {
        let mut out = String::new();
        self.write_pretty(&mut out, 0);
        out
    }

    fn write_pretty(&self, out: &mut String, level: usize) {
        let items: Vec<(Option<&str>, &Jsonb)> = match self {
            Jsonb::Array(elements) => elements.iter().map(|e| (None, e)).collect(),
            Jsonb::Object(pairs) => pairs.iter().map(|(k, v)| (Some(k.as_str()), v)).collect(),
            scalar => return scalar.write(out, false),
        };
        let (open, close) = match self {
            Jsonb::Array(_) => ('[', ']'),
            _ => ('{', '}'),
        };
        out.push(open);
        for (i, (key, value)) in items.into_iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push('\n');
            out.push_str(&"    ".repeat(level + 1));
            if let Some(key) = key {
                write_string(out, key);
                out.push_str(": ");
            }
            value.write_pretty(out, level + 1);
        }
        // An empty container's close too is on a line of its own.
        out.push('\n');
        out.push_str(&"    ".repeat(level));
        out.push(close);
    }

    /// jsonb_typeof.
    pub fn type_name(&self) -> &'static str {
        match self {
            Jsonb::Null => "null",
            Jsonb::Bool(_) => "boolean",
            Jsonb::Number(_) => "number",
            Jsonb::String(_) => "string",
            Jsonb::Array(_) => "array",
            Jsonb::Object(_) => "object",
        }
    }

    /// The value as the casts of jsonb to boolean and to the numbers read it (jsonb_bool,
    /// jsonb_numeric, jsonb_int4 and the rest, which go through numeric): its text, a boolean's
    /// for `boolean`, a number's for the others; any other kind refused as they refuse it.
    pub fn cast_text(&self, ty: &str) -> Result<String, Refusal> {
        match (self, ty == "boolean") {
            (Jsonb::Bool(_), true) | (Jsonb::Number(_), false) => Ok(self.to_text()),
            _ => {
                // JsonbTypeName's words, which call a number numeric (jsonb_typeof's do not).
                let kind = match self {
                    Jsonb::Number(_) => "numeric",
                    value => value.type_name(),
                };
                Err(Refusal::new(
                    "22023",
                    format!("cannot cast jsonb {kind} to type {ty}"),
                ))
            }
        }
    }

    /// jsonb_array_length.
    pub fn array_length(&self) -> Result<usize, Refusal> {
        match self {
            Jsonb::Array(elements) => Ok(elements.len()),
            Jsonb::Object(_) => Err(Refusal::new(
                "22023",
                "cannot get array length of a non-array",
            )),
            _ => Err(Refusal::new("22023", "cannot get array length of a scalar")),
        }
    }
}

/// Postgres's CONTEXT of a json value its parser refused, having stopped at `end`
/// (report_json_context): the line up to there, of its last 50 bytes at most, `...` before where
/// it starts past the line's start, and after where more of the line follows.
fn json_context(text: &str, end: usize) -> String {
    let end = end.min(text.len());
    let line_start = text[..end].rfind('\n').map_or(0, |i| i + 1);
    let line = text[..line_start].matches('\n').count() + 1;
    let mut start = line_start;
    while end - start >= 50 {
        start += text[start..].chars().next().map_or(1, char::len_utf8);
    }
    if start - line_start <= 3 {
        start = line_start;
    }
    let prefix = if start > line_start { "..." } else { "" };
    let suffix = match text.as_bytes().get(end) {
        None | Some(b'\n' | b'\r') => "",
        Some(_) => "...",
    };
    format!(
        "JSON data, line {line}: {prefix}{}{suffix}",
        &text[start..end]
    )
}

/// A step of json's `->`, `#>` and json_extract_path: a key, which only an object has; an index,
/// which only an array has, counted from its end when negative; or a path's element, either,
/// as an array's index when it reads as an integer.
pub enum Step<'a> {
    Key(&'a str),
    Index(i64),
    Either(&'a str),
}

/// The value json's `->`, `#>` and json_extract_path find at `steps`, as it is written: json's
/// operators give its text unchanged (a key's last value where it repeats, as Postgres's), where
/// jsonb's are normalized. None where a step finds nothing or reaches a scalar.
pub fn json_at(text: &str, steps: &[Step]) -> Result<Option<String>, Refusal> {
    let mut value = text.to_owned();
    for step in steps {
        let found = match (value.trim_start().as_bytes().first(), step) {
            (Some(b'{'), Step::Key(key) | Step::Either(key)) => {
                (Jsonb::json_set_rows(&value, "", true, false)?.into_iter())
                    .rev()
                    .find(|(k, _)| k == key)
            }
            (Some(b'['), Step::Index(_) | Step::Either(_)) => {
                let index = match step {
                    Step::Index(index) => Some(*index),
                    Step::Either(text) => strtoint(text),
                    Step::Key(_) => None,
                };
                let mut rows = Jsonb::json_set_rows(&value, "", false, false)?;
                let n = rows.len() as i64;
                match index.map(|i| if i < 0 { n + i } else { i }) {
                    Some(i) if (0..n).contains(&i) => Some(rows.swap_remove(i as usize)),
                    _ => None,
                }
            }
            _ => None,
        };
        let Some((_, Some(found))) = found else {
            return Ok(None);
        };
        value = found;
    }
    Ok(Some(value))
}

/// A json value as `->>` and `#>>` give it: a string's text, its escapes read; NULL for null;
/// the rest as it is written.
pub fn json_text(written: String) -> Result<Option<String>, Refusal> {
    match written.trim_start().as_bytes().first() {
        Some(b'"') => Ok(Jsonb::parse_json(&written)?.as_text()),
        _ if written.trim() == "null" => Ok(None),
        _ => Ok(Some(written)),
    }
}

/// json_typeof, of the value's first token.
pub fn json_type_name(text: &str) -> &'static str {
    match text.trim_start().as_bytes().first() {
        Some(b'{') => "object",
        Some(b'[') => "array",
        Some(b'"') => "string",
        Some(b't' | b'f') => "boolean",
        Some(b'n') => "null",
        _ => "number",
    }
}

/// json_array_length.
pub fn json_array_length(text: &str) -> Result<usize, Refusal> {
    match text.trim_start().as_bytes().first() {
        Some(b'[') => Ok(Jsonb::json_set_rows(text, "", false, false)?.len()),
        Some(b'{') => Err(Refusal::new(
            "22023",
            "cannot get array length of a non-array",
        )),
        _ => Err(Refusal::new("22023", "cannot get array length of a scalar")),
    }
}

/// json_strip_nulls: `text` without its objects' fields of JSON null, as Postgres's parser
/// writes it back: no blanks, keys in their order and repeated, numbers as written, strings read
/// and escaped again (escape_json). `text` is json json_in has checked (a json column, cast or
/// parameter, or what a json function returns), so only reading its escapes can refuse it.
pub fn json_strip_nulls(text: &str) -> Result<String, Refusal> {
    let mut lexer = Lexer {
        text,
        at: 0,
        unescape: true,
    };
    let mut out = String::with_capacity(text.len());
    let stripped = (|| {
        let first = lexer.next()?;
        strip_value(&mut lexer, first, &mut out)
    })();
    stripped.map_err(|e| e.context(|| json_context(text, lexer.at)))?;
    Ok(out)
}

/// A value of json_strip_nulls, `first` its first token: each token is one json's grammar
/// allows where it stands.
fn strip_value<'a>(
    lexer: &mut Lexer<'a>,
    first: (Token, &'a str),
    out: &mut String,
) -> Result<(), Refusal> {
    match first.0 {
        Token::String(s) => write_string(out, &s),
        Token::BeginArray => {
            out.push('[');
            let mut next = lexer.next()?;
            while next.0 != Token::EndArray {
                strip_value(lexer, next, out)?;
                next = lexer.next()?;
                if next.0 == Token::Comma {
                    out.push(',');
                    next = lexer.next()?;
                }
            }
            out.push(']');
        }
        Token::BeginObject => {
            out.push('{');
            let mut next = lexer.next()?;
            // Whether a field is written yet, which the next one's comma follows.
            let mut written = false;
            while let Token::String(key) = next.0 {
                // The colon.
                lexer.next()?;
                let value = lexer.next()?;
                if value.0 != Token::Null {
                    if written {
                        out.push(',');
                    }
                    write_string(out, &key);
                    out.push(':');
                    strip_value(lexer, value, out)?;
                    written = true;
                }
                next = lexer.next()?;
                if next.0 == Token::Comma {
                    next = lexer.next()?;
                }
            }
            out.push('}');
        }
        // A number, true, false or null, as written.
        _ => out.push_str(first.1),
    }
    Ok(())
}

/// transform_json_string_values: `text` with each string value (not a key) `f`'s, written back
/// as json_strip_nulls writes it.
pub fn json_map_strings(
    text: &str,
    f: &mut dyn FnMut(&str) -> Result<String, Refusal>,
) -> Result<String, Refusal> {
    fn value<'a>(
        lexer: &mut Lexer<'a>,
        first: (Token, &'a str),
        out: &mut String,
        f: &mut dyn FnMut(&str) -> Result<String, Refusal>,
    ) -> Result<(), Refusal> {
        match first.0 {
            Token::String(s) => write_string(out, &f(&s)?),
            Token::BeginArray => {
                out.push('[');
                let mut next = lexer.next()?;
                while next.0 != Token::EndArray {
                    value(lexer, next, out, f)?;
                    next = lexer.next()?;
                    if next.0 == Token::Comma {
                        out.push(',');
                        next = lexer.next()?;
                    }
                }
                out.push(']');
            }
            Token::BeginObject => {
                out.push('{');
                let mut next = lexer.next()?;
                while let Token::String(key) = next.0 {
                    write_string(out, &key);
                    out.push(':');
                    // The colon.
                    lexer.next()?;
                    let v = lexer.next()?;
                    value(lexer, v, out, f)?;
                    next = lexer.next()?;
                    if next.0 == Token::Comma {
                        out.push(',');
                        next = lexer.next()?;
                    }
                }
                out.push('}');
            }
            _ => out.push_str(first.1),
        }
        Ok(())
    }
    let mut lexer = Lexer {
        text,
        at: 0,
        unescape: true,
    };
    let mut out = String::with_capacity(text.len());
    let first = lexer
        .next()
        .map_err(|e| e.context(|| json_context(text, lexer.at)))?;
    value(&mut lexer, first, &mut out, f)?;
    Ok(out)
}

/// What iterate_json_values and iterate_jsonb_values call back with: an object's key, a string, a
/// number or a boolean (a null never).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scalar {
    Key,
    String,
    Number,
    Bool,
}

/// iterate_json_values' walk of json's text: each key, then its value; strings unescaped,
/// numbers and booleans as written.
pub fn json_scalars(text: &str, f: &mut dyn FnMut(Scalar, &str)) -> Result<(), Refusal> {
    fn value<'a>(
        lexer: &mut Lexer<'a>,
        first: (Token, &'a str),
        f: &mut dyn FnMut(Scalar, &str),
    ) -> Result<(), Refusal> {
        match first.0 {
            Token::String(s) => f(Scalar::String, &s),
            Token::Number(_) => f(Scalar::Number, first.1),
            Token::True | Token::False => f(Scalar::Bool, first.1),
            Token::BeginArray => {
                let mut next = lexer.next()?;
                while next.0 != Token::EndArray {
                    value(lexer, next, f)?;
                    next = lexer.next()?;
                    if next.0 == Token::Comma {
                        next = lexer.next()?;
                    }
                }
            }
            Token::BeginObject => {
                let mut next = lexer.next()?;
                while let Token::String(key) = next.0 {
                    f(Scalar::Key, &key);
                    // The colon.
                    lexer.next()?;
                    let v = lexer.next()?;
                    value(lexer, v, f)?;
                    next = lexer.next()?;
                    if next.0 == Token::Comma {
                        next = lexer.next()?;
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
    let mut lexer = Lexer {
        text,
        at: 0,
        unescape: true,
    };
    let first = lexer
        .next()
        .map_err(|e| e.context(|| json_context(text, lexer.at)))?;
    value(&mut lexer, first, f)
}

impl Jsonb {
    /// iterate_jsonb_values: in jsonb's order, each key before its value; a number as
    /// numeric_out writes it.
    pub fn scalars(&self, f: &mut dyn FnMut(Scalar, &str)) {
        match self {
            Jsonb::Null => {}
            Jsonb::Bool(b) => f(Scalar::Bool, if *b { "true" } else { "false" }),
            Jsonb::Number(_) => f(Scalar::Number, &self.to_text()),
            Jsonb::String(s) => f(Scalar::String, s),
            Jsonb::Array(elements) => elements.iter().for_each(|e| e.scalars(f)),
            Jsonb::Object(pairs) => {
                for (key, value) in pairs {
                    f(Scalar::Key, key);
                    value.scalars(f);
                }
            }
        }
    }
}

/// strtoint as get_jsonb_path_all calls it: blanks first, a sign, decimal digits to the end, in
/// an int's range.
fn strtoint(text: &str) -> Option<i64> {
    let s = text.trim_start_matches([' ', '\t', '\n', '\u{b}', '\u{c}', '\r']);
    let (negative, digits) = match s.as_bytes().first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        _ => (false, s),
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let magnitude: i64 = digits.parse().ok()?;
    let value = if negative { -magnitude } else { magnitude };
    // INT_MIN too: Postgres refuses it as an index from the end.
    (i64::from(i32::MIN) < value && value <= i64::from(i32::MAX)).then_some(value)
}

/// escape_json of `s`, between quotes.
pub fn escape_json(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    write_string(&mut out, s);
    out
}

/// escape_json: the quote, the backslash and control characters escaped, the rest as it is.
fn write_string(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    fn j(text: &str) -> Jsonb {
        Jsonb::parse(text).unwrap_or_else(|e| panic!("{text}: {e}"))
    }

    /// Outputs and error details as Postgres 17's jsonb_in gives them.
    #[test]
    fn values_read_and_print_as_postgres_has_them() {
        for (input, output) in [
            (
                r#"{"bb":1,"a":2,"a":3, "c" : [1.50, 1e2, -0, 0.0, "xé\n\u0001/\"\\", "é"]}"#,
                r#"{"a": 3, "c": [1.50, 100, 0, 0.0, "xé\n\u0001/\"\\", "é"], "bb": 1}"#,
            ),
            (r#""é€😀""#, r#""é€😀""#),
            ("-0", "0"),
            ("-0.0", "0.0"),
            ("1E-2", "0.01"),
            ("[1e2,1.0e2,100.0]", "[100, 100, 100.0]"),
            ("0.1e1", "1"),
            (
                r#"{"b":1,"a":2,"aa":0,"a":3}"#,
                r#"{"a": 3, "b": 1, "aa": 0}"#,
            ),
            (r#"{"a":{"c":1,"b":2}}"#, r#"{"a": {"b": 2, "c": 1}}"#),
            (r#""\/""#, r#""/""#),
            ("\"\\u001f\\u007f\"", "\"\\u001f\u{7f}\""),
            (r#""\ud83d\ude00""#, r#""😀""#),
            ("null", "null"),
            (" true", "true"),
            (" [ true , false,null ] ", "[true, false, null]"),
            (r#""\/\b\f\r\t""#, r#""/\b\f\r\t""#),
            ("{}", "{}"),
            ("[]", "[]"),
        ] {
            assert_eq!(j(input).to_text(), output, "{input}");
        }
        for (input, code, detail) in [
            ("", "22P02", "The input string ended unexpectedly."),
            ("   ", "22P02", "The input string ended unexpectedly."),
            (r#"{"a":1"#, "22P02", "The input string ended unexpectedly."),
            (
                r#""\u0000""#,
                "22P05",
                r"\u0000 cannot be converted to text.",
            ),
            (
                r#""\ud800""#,
                "22P02",
                "Unicode low surrogate must follow a high surrogate.",
            ),
            (
                r#""\ude00""#,
                "22P02",
                "Unicode low surrogate must follow a high surrogate.",
            ),
            (
                r#""\ud800\ud800""#,
                "22P02",
                "Unicode high surrogate must not follow a high surrogate.",
            ),
            (
                r#""\ud800x""#,
                "22P02",
                "Unicode low surrogate must follow a high surrogate.",
            ),
            (
                r#""\u12""#,
                "22P02",
                r#""\u" must be followed by four hexadecimal digits."#,
            ),
            (
                r#""\u12g4""#,
                "22P02",
                r#""\u" must be followed by four hexadecimal digits."#,
            ),
            (r#""\x""#, "22P02", r#"Escape sequence "\x" is invalid."#),
            (r#""abc"#, "22P02", r#"Token ""abc" is invalid."#),
            ("01", "22P02", r#"Token "01" is invalid."#),
            ("-", "22P02", r#"Token "-" is invalid."#),
            ("1.", "22P02", r#"Token "1." is invalid."#),
            ("1.e1", "22P02", r#"Token "1.e1" is invalid."#),
            ("1e", "22P02", r#"Token "1e" is invalid."#),
            ("1e+", "22P02", r#"Token "1e+" is invalid."#),
            ("-01", "22P02", r#"Token "-01" is invalid."#),
            (".5", "22P02", r#"Token "." is invalid."#),
            ("+1", "22P02", r#"Token "+" is invalid."#),
            ("1.5x", "22P02", r#"Token "1.5x" is invalid."#),
            ("[1,]", "22P02", r#"Expected JSON value, but found "]"."#),
            ("[1 2]", "22P02", r#"Expected "," or "]", but found "2"."#),
            (r#"{"a" 1}"#, "22P02", r#"Expected ":", but found "1"."#),
            (r#"{"a":1,}"#, "22P02", r#"Expected string, but found "}"."#),
            (
                "{1:2}",
                "22P02",
                r#"Expected string or "}", but found "1"."#,
            ),
            (
                r#"{"a":1 "b":2}"#,
                "22P02",
                r#"Expected "," or "}", but found ""b""."#,
            ),
            ("[1]]", "22P02", r#"Expected end of input, but found "]"."#),
            ("1 2", "22P02", r#"Expected end of input, but found "2"."#),
            ("tru", "22P02", r#"Token "tru" is invalid."#),
            ("truex", "22P02", r#"Token "truex" is invalid."#),
            (
                "\"a\tb\"",
                "22P02",
                "Character with value 0x09 must be escaped.",
            ),
            ("[", "22P02", "The input string ended unexpectedly."),
            ("{", "22P02", "The input string ended unexpectedly."),
            ("]", "22P02", r#"Expected JSON value, but found "]"."#),
            (",", "22P02", r#"Expected JSON value, but found ","."#),
            ("é", "22P02", r#"Token "é" is invalid."#),
            ("$", "22P02", r#"Token "$" is invalid."#),
            ("[abc]", "22P02", r#"Token "abc" is invalid."#),
            ("[1,é]", "22P02", r#"Token "é" is invalid."#),
        ] {
            let e = Jsonb::parse(input).expect_err(input);
            assert_eq!(
                (e.code, e.detail.as_deref()),
                (code, Some(detail)),
                "{input}"
            );
        }
    }

    /// Postgres 17's answers to the operators, `t`/`f` and texts.
    #[test]
    fn operators_answer_as_postgres() {
        let contains: Vec<bool> = [
            ("[1,2]", "1"),
            ("1", "[1]"),
            ("1", "1"),
            (r#"{"a":[1,2]}"#, r#"{"a":1}"#),
            ("[[1,2]]", "[1]"),
            ("[[1,2]]", "[[1]]"),
            (r#"{"a":1.0}"#, r#"{"a":1}"#),
            ("[]", "[]"),
            ("{}", "[]"),
            ("[1]", "{}"),
            ("[1,[2]]", "[[2],1,1]"),
            (r#"{"a":{"b":1,"c":2}}"#, r#"{"a":{}}"#),
            (r#"[{"a":1}]"#, r#"{"a":1}"#),
        ]
        .iter()
        .map(|(a, b)| j(a).contains(&j(b)))
        .collect();
        let t = true;
        let f = false;
        assert_eq!(contains, [t, f, t, f, f, t, t, t, f, f, t, t, f]);

        let path = |v: &str, p: &[Option<&str>], text: bool| {
            let p: Vec<Option<String>> = p.iter().map(|s| s.map(str::to_owned)).collect();
            let v = j(v);
            match (v.path(&p), text) {
                (None, _) => String::new(),
                (Some(found), false) => found.to_text(),
                (Some(found), true) => found.as_text().unwrap_or_default(),
            }
        };
        let paths = [
            path("[1,2,3]", &[Some("-1")], false),
            path("[1,2,3]", &[Some("x")], false),
            path(
                r#"{"a":[1,{"b":"s"}]}"#,
                &[Some("a"), Some("1"), Some("b")],
                false,
            ),
            path(
                r#"{"a":[1,{"b":"s"}]}"#,
                &[Some("a"), Some("1"), Some("b")],
                true,
            ),
            path(r#""s""#, &[], false),
            path(r#""s""#, &[], true),
            path(r#""s""#, &[Some("0")], false),
            path(r#"{"a":null}"#, &[Some("a")], true),
            path(r#"{"a":1}"#, &[Some("a"), None], false),
            path("[1,2,3]", &[Some(" 1")], false),
            path("[1,2,3]", &[Some("+1")], false),
            path("[1,2,3]", &[Some("-4")], false),
            path(r#"{"a":{"b":1}}"#, &[Some("a")], true),
            path("[1,2,3]", &[Some("01")], false),
        ];
        assert_eq!(paths.join("|"), r#"3||"s"|s|"s"|s||||2|2||{"b": 1}|2"#);

        let concat: Vec<String> = [
            (r#"{"a":1}"#, r#"{"a":2,"b":3}"#),
            ("[1]", "[2]"),
            (r#"{"a":1}"#, "[2]"),
            ("[2]", r#"{"a":1}"#),
            ("1", "2"),
            ("1", "[2]"),
            (r#"{"a":1}"#, "3"),
            ("[]", "{}"),
        ]
        .iter()
        .map(|(a, b)| j(a).concat(j(b)).to_text())
        .collect();
        assert_eq!(
            concat.join("|"),
            r#"{"a": 2, "b": 3}|[1, 2]|[{"a": 1}, 2]|[2, {"a": 1}]|[1, 2]|[1, 2]|[{"a": 1}, 3]|[{}]"#
        );

        let key = |k: &str| vec![Some(k.to_owned())];
        let deleted = [
            j(r#"{"a":1,"b":2}"#).delete_keys(&key("a")),
            j(r#"["a","b","a",1]"#).delete_keys(&key("a")),
            j("[1,2,3]").delete_index(1),
            j("[1,2,3]").delete_index(-1),
            j("[1,2,3]").delete_index(5),
            j(r#"{"a":1,"b":2,"c":3}"#).delete_keys(&[Some("a".into()), Some("c".into())]),
            j(r#"["a","b"]"#).delete_keys(&key("a")),
            j("[1,2,3]").delete_index(-4),
        ]
        .into_iter()
        .map(|d| d.unwrap().to_text())
        .collect::<Vec<_>>();
        assert_eq!(
            deleted.join("|"),
            r#"{"b": 2}|["b", 1]|[1, 3]|[1, 2]|[1, 2, 3]|{"b": 2}|["b"]|[1, 2, 3]"#
        );
        for (refused, message) in [
            (j("1").delete_keys(&key("a")), "cannot delete from scalar"),
            (
                j(r#"{"a":1}"#).delete_index(0),
                "cannot delete from object using integer index",
            ),
            (j(r#""a""#).delete_index(0), "cannot delete from scalar"),
        ] {
            let e = refused.expect_err(message);
            assert_eq!((e.code, e.to_string().as_str()), ("22023", message));
        }

        assert!(j(r#"{"a":1,"b":2}"#).exists("b"));
        assert!(j(r#"["a","b"]"#).exists("a"));
        assert!(j(r#""a""#).exists("a"));
        assert!(!j("[1]").exists("1"));

        for (a, b) in [
            (r#"{"a":1}"#, r#"{"a":1.0}"#),
            ("[1,2]", "[1.00,2]"),
            (r#"{"b":0.50,"a":[]}"#, r#"{"a":[],"b":0.5}"#),
        ] {
            assert_eq!(j(a).key(), j(b).key(), "{a} = {b}");
        }
        assert_ne!(j("[1]").key(), j(r#"["1"]"#).key());
    }

    /// The order Postgres 17 sorts these in, in a database of the builtin C.UTF-8 collation
    /// (`ORDER BY j`): strings by byte, `[]` before null, counts before elements, `1.0` with `1`.
    #[test]
    fn values_order_as_postgres_has_them() {
        let sorted = [
            "[]",
            "null",
            r#""B""#,
            r#""_""#,
            r#""a""#,
            r#""ab""#,
            r#""s""#,
            r#""é""#,
            "-1.5",
            "1.0",
            "1",
            "false",
            "true",
            "[null]",
            r#"["s"]"#,
            "[1]",
            "[3]",
            "[[]]",
            "[{}]",
            "[1, 2]",
            "{}",
            r#"{"a": 1}"#,
            r#"{"aa": 1}"#,
            r#"{"b": 1}"#,
            r#"{"a": 1, "b": 2}"#,
        ];
        for pair in sorted.windows(2) {
            let (a, b) = (j(pair[0]).order_key(), j(pair[1]).order_key());
            match pair {
                ["1.0", "1"] => assert_eq!(a, b),
                _ => assert!(a < b, "{} < {}", pair[0], pair[1]),
            }
        }
        // `'[1,2]' < '[3]'` f, `'{"a":2}' < '{"b":1}'` t, `'[1, "a"]' < '[1, 2]'` t.
        assert!(j("[1,2]").order_key() > j("[3]").order_key());
        assert!(j(r#"{"a":2}"#).order_key() < j(r#"{"b":1}"#).order_key());
        assert!(j(r#"[1, "a"]"#).order_key() < j("[1, 2]").order_key());
    }
}
