//! xml (D174): Postgres's xml, the text a client wrote, marked so (pgtypes.rs). xml_in takes a
//! text libxml2 parses as XML content (a well-balanced chunk, after the XML declaration Postgres
//! reads itself) or, by xmloption and `xmlparse(document …)`, as a document; xml_out prints it with
//! its declaration rewritten (`<?xml version="1.0"?>` dropped, an encoding left out). Postgres's
//! refusals carry libxml2's messages, each with its line and a caret under where libxml2's parser
//! was: this parser recovers where libxml2 does, so that the errors that follow the first (a tag
//! left open by a mismatched end tag, an attribute's construct error) are libxml2's too.

use std::borrow::Cow;
use std::cell::Cell;
use std::collections::HashMap;
use std::sync::Arc;

use bytes::BytesMut;
use datafusion::arrow::array::{ArrayRef, AsArray, BooleanArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue, internal_err};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::prelude::SessionContext;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type};

use crate::server::Refusal;
use crate::types::PgType;

type BoxError = Box<dyn std::error::Error + Sync + Send>;

/// An xml's text as the leaves send and receive it. Strata reads the column as `::text` (table.rs),
/// as xml_send writes what xml_out does; xml_recv reads the text and checks it again.
#[derive(Debug, Clone, Copy)]
pub struct XmlText<'a>(pub &'a str);

impl<'a> FromSql<'a> for XmlText<'a> {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
        Ok(Self(std::str::from_utf8(raw)?))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::XML || *ty == Type::TEXT
    }
}

impl ToSql for XmlText<'_> {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        out.extend_from_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::XML
    }

    tokio_postgres::types::to_sql_checked!();
}

/// XMLOPTION: what xml_in, a cast of text to xml, takes; xmlparse names its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Document,
    Content,
}

/// xml_parse: Ok if `text` is XML of `mode`, else Postgres's refusal of it.
pub fn check(text: &str, mode: Mode) -> Result<(), Refusal> {
    let (errors, mode) = match mode {
        Mode::Document => (Parser::new(text).document(), Mode::Document),
        Mode::Content => {
            let declared = declaration(text).map_err(|detail| {
                Refusal::new("2200N", "invalid XML content: invalid XML declaration").detail(detail)
            })?;
            // Postgres 16's xml_parse: content that has a DOCTYPE is parsed as the document it is.
            let errors = match doctype_in_content(&text[declared.len..]) {
                true => Parser::new(text).document(),
                false => Parser::new(&text[declared.len..]).chunk(),
            };
            (errors, Mode::Content)
        }
    };
    match errors {
        None => Ok(()),
        Some(detail) => Err(match mode {
            Mode::Document => Refusal::new("2200M", "invalid XML document"),
            Mode::Content => Refusal::new("2200N", "invalid XML content"),
        }
        .detail(detail)),
    }
}

/// xml_is_document, `IS DOCUMENT`: whether `text`, XML content, is a document.
pub fn is_document(text: &str) -> bool {
    Parser::new(text).document().is_none()
}

/// xml_out: `text` with the XML declaration print_xml_decl writes of its own, none where it says
/// only version 1.0; where it writes none, one newline that begins what follows is dropped, a text
/// without a declaration's too (`E'\n<a/>'::xml` prints `<a/>`). A stored text whose declaration
/// parse_xml_decl refuses prints as it is (Postgres warns).
pub fn output(text: &str) -> Cow<'_, str> {
    let Ok(declared) = declaration(text) else {
        return Cow::Borrowed(text);
    };
    let rest = &text[declared.len..];
    let version = declared.version.filter(|&v| v != "1.0");
    if version.is_none() && declared.standalone.is_none() {
        return Cow::Borrowed(rest.strip_prefix('\n').unwrap_or(rest));
    }
    let standalone = match declared.standalone {
        Some(true) => " standalone=\"yes\"",
        Some(false) => " standalone=\"no\"",
        None => "",
    };
    let version = declared.version.unwrap_or("1.0");
    Cow::Owned(format!("<?xml version=\"{version}\"{standalone}?>{rest}"))
}

/// What parse_xml_decl reads of a text's XML declaration: its length (0 without one), version
/// and standalone.
pub(crate) struct Declared<'a> {
    pub len: usize,
    pub version: Option<&'a str>,
    pub standalone: Option<bool>,
}

/// parse_xml_decl, with errdetail_for_xml_code's words for what it refuses.
pub(crate) fn declaration(text: &str) -> Result<Declared<'_>, &'static str> {
    let none = Declared {
        len: 0,
        version: None,
        standalone: None,
    };
    let Some(rest) = text.strip_prefix("<?xml") else {
        return Ok(none);
    };
    // `<?xml-stylesheet …?>` is a processing instruction, not a declaration.
    if rest.chars().next().is_some_and(name_char) {
        return Ok(none);
    }
    let mut p = Cursor { text, pos: 5 };
    if !p.blank() {
        return Err("Space required.");
    }
    p.blanks();
    if !p.eat("version") {
        return Err("Malformed declaration: missing version.");
    }
    p.blanks();
    if !p.eat("=") {
        return Err("Malformed declaration: missing version.");
    }
    p.blanks();
    let version = p
        .quoted()
        .ok_or("Malformed declaration: missing version.")?;
    let save = p.pos;
    p.blanks();
    if p.at("encoding") {
        if save == p.pos {
            return Err("Space required.");
        }
        p.pos += "encoding".len();
        p.blanks();
        if !p.eat("=") {
            return Err("Missing encoding in text declaration.");
        }
        p.blanks();
        p.quoted().ok_or("Missing encoding in text declaration.")?;
    } else {
        p.pos = save;
    }
    let save = p.pos;
    p.blanks();
    let mut standalone = None;
    if p.at("standalone") {
        if save == p.pos {
            return Err("Space required.");
        }
        p.pos += "standalone".len();
        p.blanks();
        if !p.eat("=") {
            return Err("standalone accepts only 'yes' or 'no'.");
        }
        p.blanks();
        standalone = Some(match () {
            _ if p.eat("'yes'") || p.eat("\"yes\"") => true,
            _ if p.eat("'no'") || p.eat("\"no\"") => false,
            _ => return Err("standalone accepts only 'yes' or 'no'."),
        });
    } else {
        p.pos = save;
    }
    p.blanks();
    if !p.eat("?>") {
        return Err("Parsing XML declaration: '?>' expected.");
    }
    if !text[..p.pos].is_ascii() {
        return Err("Invalid character value.");
    }
    Ok(Declared {
        len: p.pos,
        version: Some(version),
        standalone,
    })
}

/// xml_doctype_in_content: whether a DOCTYPE follows the comments and processing instructions
/// that begin `text`.
fn doctype_in_content(text: &str) -> bool {
    let mut rest = text;
    loop {
        rest = rest.trim_start_matches(is_blank);
        let Some(after) = rest.strip_prefix('<') else {
            return false;
        };
        if let Some(after) = after.strip_prefix('!') {
            if after.starts_with("DOCTYPE") {
                return true;
            }
            let Some(comment) = after.strip_prefix("--") else {
                return false;
            };
            match comment.find("--") {
                Some(end) if comment[end + 2..].starts_with('>') => rest = &comment[end + 3..],
                _ => return false,
            }
            continue;
        }
        let Some(pi) = after.strip_prefix('?') else {
            return false;
        };
        match pi.find("?>") {
            Some(end) => rest = &pi[end + 2..],
            None => return false,
        }
    }
}

fn is_blank(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\r' | '\n')
}

/// XML 1.0's Char.
fn xml_char(c: u32) -> bool {
    matches!(c, 0x9 | 0xA | 0xD | 0x20..=0xD7FF | 0xE000..=0xFFFD | 0x10000..=0x10FFFF)
}

/// XML 1.0 (fifth edition)'s NameStartChar, which libxml2 reads names of version 1.0 text by.
pub(crate) fn name_start(c: char) -> bool {
    matches!(c, ':' | 'A'..='Z' | '_' | 'a'..='z' | '\u{C0}'..='\u{D6}' | '\u{D8}'..='\u{F6}'
        | '\u{F8}'..='\u{2FF}' | '\u{370}'..='\u{37D}' | '\u{37F}'..='\u{1FFF}'
        | '\u{200C}'..='\u{200D}' | '\u{2070}'..='\u{218F}' | '\u{2C00}'..='\u{2FEF}'
        | '\u{3001}'..='\u{D7FF}' | '\u{F900}'..='\u{FDCF}' | '\u{FDF0}'..='\u{FFFD}'
        | '\u{10000}'..='\u{EFFFF}')
}

pub(crate) fn name_char(c: char) -> bool {
    name_start(c)
        || matches!(c, '-' | '.' | '0'..='9' | '\u{B7}' | '\u{300}'..='\u{36F}' | '\u{203F}'..='\u{2040}')
}

/// A place in a text, read forward.
struct Cursor<'a> {
    text: &'a str,
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn rest(&self) -> &'a str {
        &self.text[self.pos..]
    }

    fn at(&self, s: &str) -> bool {
        self.rest().starts_with(s)
    }

    fn eat(&mut self, s: &str) -> bool {
        let at = self.at(s);
        if at {
            self.pos += s.len();
        }
        at
    }

    fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }

    fn blank(&self) -> bool {
        self.peek().is_some_and(is_blank)
    }

    /// Skips blanks; whether there were any.
    fn blanks(&mut self) -> bool {
        let rest = self.rest();
        let skipped = rest.len() - rest.trim_start_matches(is_blank).len();
        self.pos += skipped;
        skipped > 0
    }

    /// A quoted string's contents, the cursor past its closing quote.
    fn quoted(&mut self) -> Option<&'a str> {
        let quote = self.peek().filter(|&q| q == '"' || q == '\'')?;
        let rest = &self.rest()[1..];
        let end = rest.find(quote)?;
        self.pos += end + 2;
        Some(&rest[..end])
    }

    fn name(&mut self) -> Option<&'a str> {
        let rest = self.rest();
        let mut chars = rest.char_indices();
        if !chars.next().is_some_and(|(_, c)| name_start(c)) {
            return None;
        }
        let end = chars
            .find(|&(_, c)| !name_char(c))
            .map_or(rest.len(), |(i, _)| i);
        self.pos += end;
        Some(&rest[..end])
    }
}

pub(crate) const PREDEFINED: [&str; 5] = ["lt", "gt", "amp", "apos", "quot"];

/// xpath_internal's xmlCtxtReadMemory of `text` (its declaration cut off): its errors as Postgres's
/// DETAIL, None when it is a document, and the WARNINGs libxml2 reports on the way, each as
/// Postgres writes it. Unlike xml input it asks for libxml2's namespace errors (strict).
pub(crate) fn document_errors(text: &str) -> (Option<String>, Vec<String>) {
    let mut parser = Parser::new(text);
    parser.strict = true;
    let errors = parser.document();
    let warnings = (parser.warnings.iter())
        .filter_map(|w| parser.render(std::slice::from_ref(w)))
        .collect();
    (errors, warnings)
}

const XML_NAMESPACE: &str = "http://www.w3.org/XML/1998/namespace";
const XMLNS_NAMESPACE: &str = "http://www.w3.org/2000/xmlns/";

/// A predefined entity's or a character reference's character (`name` between `&` and `;`).
pub(crate) fn reference(name: &str) -> Option<char> {
    match name {
        "lt" => Some('<'),
        "gt" => Some('>'),
        "amp" => Some('&'),
        "apos" => Some('\''),
        "quot" => Some('"'),
        _ => {
            let number = name.strip_prefix('#')?;
            let code = match number.strip_prefix('x') {
                Some(hex) => u32::from_str_radix(hex, 16).ok()?,
                None => number.parse().ok()?,
            };
            char::from_u32(code)
        }
    }
}

/// libxml2 2.9's xmlParseURI of a namespace's name (RFC 3986's URI-reference, ASCII only): None
/// where it refuses it, otherwise whether it is absolute (has a scheme).
fn uri(text: &str) -> Option<bool> {
    let b = text.as_bytes();
    if Uri::absolute(b) {
        return Some(true);
    }
    Uri::relative(b).then_some(false)
}

/// xmlParse3986*'s grammar over a namespace's name, each reading forward from a position.
struct Uri;

impl Uri {
    fn at(b: &[u8], i: usize) -> u8 {
        b.get(i).copied().unwrap_or(0)
    }

    fn unreserved(c: u8) -> bool {
        c.is_ascii_alphanumeric() || matches!(c, b'-' | b'.' | b'_' | b'~')
    }

    fn sub_delim(c: u8) -> bool {
        matches!(
            c,
            b'!' | b'$' | b'&' | b'\'' | b'(' | b')' | b'*' | b'+' | b',' | b';' | b'='
        )
    }

    /// The length of a pct-encoded triplet at `i`, 0 for none.
    fn pct(b: &[u8], i: usize) -> usize {
        let triplet = Self::at(b, i) == b'%'
            && Self::at(b, i + 1).is_ascii_hexdigit()
            && Self::at(b, i + 2).is_ascii_hexdigit();
        if triplet { 3 } else { 0 }
    }

    /// The length of a pchar at `i` (unreserved, pct-encoded, sub-delims, `:`, `@`), 0 for none.
    fn pchar(b: &[u8], i: usize) -> usize {
        let c = Self::at(b, i);
        match c {
            b'%' => Self::pct(b, i),
            c if Self::unreserved(c) || Self::sub_delim(c) || c == b':' || c == b'@' => 1,
            _ => 0,
        }
    }

    /// xmlParse3986Segment: pchars other than `forbid`; at least one unless `empty`.
    fn segment(b: &[u8], i: &mut usize, forbid: u8, empty: bool) -> bool {
        if Self::pchar(b, *i) == 0 {
            return empty;
        }
        while Self::at(b, *i) != forbid
            && let n @ 1.. = Self::pchar(b, *i)
        {
            *i += n;
        }
        true
    }

    /// path-abempty: `/` segments.
    fn slashed(b: &[u8], i: &mut usize) -> bool {
        while Self::at(b, *i) == b'/' {
            *i += 1;
            if !Self::segment(b, i, 0, true) {
                return false;
            }
        }
        true
    }

    /// path-absolute.
    fn path_absolute(b: &[u8], i: &mut usize) -> bool {
        *i += 1;
        if Self::segment(b, i, 0, false) {
            return Self::slashed(b, i);
        }
        true
    }

    /// xmlParse3986Authority: `[userinfo "@"] host [":" port]`.
    fn authority(b: &[u8], i: &mut usize) -> bool {
        let mut cur = *i;
        while Self::unreserved(Self::at(b, cur))
            || Self::sub_delim(Self::at(b, cur))
            || Self::at(b, cur) == b':'
            || Self::pct(b, cur) > 0
        {
            cur += Self::pct(b, cur).max(1);
        }
        *i = if Self::at(b, cur) == b'@' {
            cur + 1
        } else {
            *i
        };
        if !Self::host(b, i) {
            return false;
        }
        if Self::at(b, *i) == b':' {
            *i += 1;
            if !Self::at(b, *i).is_ascii_digit() {
                return false;
            }
            while Self::at(b, *i).is_ascii_digit() {
                *i += 1;
            }
        }
        true
    }

    /// xmlParse3986Host: an IP literal (refused unclosed), an IPv4 address or a name, which may
    /// be empty.
    fn host(b: &[u8], i: &mut usize) -> bool {
        if Self::at(b, *i) == b'[' {
            let Some(end) = b[*i..].iter().position(|&c| c == b']') else {
                return false;
            };
            *i += end + 1;
            return true;
        }
        let mut cur = *i;
        let ipv4 = (0..4).all(|k| {
            let octet = Self::octet(b, &mut cur);
            let dot = k == 3 || Self::at(b, cur) == b'.';
            if octet && k < 3 && dot {
                cur += 1;
            }
            octet && dot
        });
        if ipv4 {
            *i = cur;
            return true;
        }
        while Self::unreserved(Self::at(b, *i))
            || Self::sub_delim(Self::at(b, *i))
            || Self::pct(b, *i) > 0
        {
            *i += Self::pct(b, *i).max(1);
        }
        true
    }

    /// xmlParse3986DecOctet.
    fn octet(b: &[u8], i: &mut usize) -> bool {
        let d = |k: usize| Self::at(b, *i + k).is_ascii_digit();
        let c = Self::at(b, *i);
        let n = if !d(0) {
            return false;
        } else if !d(1) {
            1
        } else if c != b'0' && !d(2) {
            2
        } else if (c == b'1' && d(2))
            || (c == b'2' && (b'0'..=b'4').contains(&Self::at(b, *i + 1)) && d(2))
            // libxml2 compares the second digit, not the third, against '5'.
            || (c == b'2' && Self::at(b, *i + 1) == b'5' && Self::at(b, *i + 2) >= b'0')
        {
            3
        } else {
            return false;
        };
        *i += n;
        true
    }

    /// `["?" query] ["#" fragment]` and the end.
    fn tail(b: &[u8], mut i: usize) -> bool {
        let more = |i: usize, extra: &[u8]| {
            let n = Self::pchar(b, i);
            if n > 0 {
                n
            } else if extra.contains(&Self::at(b, i)) && i < b.len() {
                1
            } else {
                0
            }
        };
        if Self::at(b, i) == b'?' {
            i += 1;
            while let n @ 1.. = more(i, b"/?") {
                i += n;
            }
        }
        if Self::at(b, i) == b'#' {
            i += 1;
            while let n @ 1.. = more(i, b"/?[]") {
                i += n;
            }
        }
        i == b.len()
    }

    /// xmlParse3986URI: `scheme ":" hier-part`.
    fn absolute(b: &[u8]) -> bool {
        if !Self::at(b, 0).is_ascii_alphabetic() {
            return false;
        }
        let mut i = 1;
        while matches!(Self::at(b, i), c if c.is_ascii_alphanumeric() || matches!(c, b'+' | b'-' | b'.'))
        {
            i += 1;
        }
        if Self::at(b, i) != b':' {
            return false;
        }
        i += 1;
        let hier = if Self::at(b, i) == b'/' && Self::at(b, i + 1) == b'/' {
            i += 2;
            Self::authority(b, &mut i) && Self::slashed(b, &mut i)
        } else if Self::at(b, i) == b'/' {
            Self::path_absolute(b, &mut i)
        } else if Self::pchar(b, i) > 0 {
            Self::segment(b, &mut i, 0, false) && Self::slashed(b, &mut i)
        } else {
            true
        };
        hier && Self::tail(b, i)
    }

    /// xmlParse3986RelativeRef.
    fn relative(b: &[u8]) -> bool {
        let mut i = 0;
        let path = if Self::at(b, 0) == b'/' && Self::at(b, 1) == b'/' {
            i = 2;
            Self::authority(b, &mut i) && Self::slashed(b, &mut i)
        } else if Self::at(b, 0) == b'/' {
            Self::path_absolute(b, &mut i)
        } else if Self::pchar(b, 0) > 0 {
            Self::segment(b, &mut i, b':', false) && Self::slashed(b, &mut i)
        } else {
            true
        };
        path && Self::tail(b, i)
    }
}

/// xmlParseStringCharRef's reading of a `&#…;` past its `&#`: the value (capped at 0x110000), or
/// the error of a digit that is not one, and the text after it.
fn string_char_ref(text: &str) -> (Result<u32, &'static str>, &str) {
    let (radix, mut rest) = match text.strip_prefix('x') {
        Some(rest) => (16, rest),
        None => (10, text),
    };
    let mut value: u32 = 0;
    loop {
        match rest.chars().next() {
            Some(';') => return (Ok(value), &rest[1..]),
            Some(c) if c.is_digit(radix) => {
                let digit = c.to_digit(radix).expect("a digit");
                value = (value * radix + digit).min(0x11_0000);
                rest = &rest[1..];
            }
            _ => {
                let message = match radix {
                    16 => "CharRef: invalid hexadecimal value",
                    _ => "CharRef: invalid decimal value",
                };
                return (Err(message), rest);
            }
        }
    }
}

/// A general entity the internal subset declares, as references to it are checked.
#[derive(Debug, Clone)]
enum Entity {
    /// Its replacement text (xmlParseEntityValue's: character references read).
    Internal(String),
    /// An external parsed entity: Postgres's loader reads it as nothing.
    External,
    /// An unparsed entity (NDATA).
    Unparsed,
}

/// A general entity and what libxml2 2.9 keeps on its xmlEntity as references read it, which
/// decides when xmlParserEntityCheck refuses an expansion.
#[derive(Debug, Clone)]
struct General {
    entity: Entity,
    /// ent->length: its replacement text's length as declared, what each copy of it counts.
    length: u64,
    /// ent->checked: 0 before its first check, 1 during it, then twice the entity references its
    /// replacement expands to. (libxml2's `| 1` for a `<` in the replacement is not kept: what
    /// asks for it asks the replacement text itself.)
    checked: u64,
    /// ent->owner: whether a reference in content took its nodes; an attribute's reference counts
    /// it once more.
    owner: bool,
    /// ent->children: whether its content parsed to nodes. One without (empty) is parsed again
    /// at each reference, as XML_PARSE_NOENT asks.
    children: bool,
}

/// An error libxml2 reports: where its parser was in this text and its message, or the errors of
/// an entity's content, already written against that content.
#[derive(Debug)]
enum Report {
    At(usize, String),
    Written(String),
}

/// The error codes libxml2's entity checks look back at (ctxt->lastError, ctxt->errNo).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Code {
    #[default]
    None,
    Loop,
    Undeclared,
    Other,
}

const LOOP: &str = "Detected an entity reference loop";

/// libxml2's depth limit without XML_PARSE_HUGE: ctxt->depth past 40 (two a level of entity
/// content, one a level of an attribute's decoding) and more than 40 parameter entities open.
const ENTITY_DEPTH: usize = 40;

const INTERNAL: &str =
    "internal error: xmlParseInternalSubset: error detected in Markup declaration";

/// Where libxml2's parser stands in the internal subset: the parameter entity whose input it
/// reads (None the document's) and the place in it. An internal parameter entity's input points
/// at the entity's text itself, so each read of one entity stands at the same places.
type Token = (Option<String>, usize);

/// How xmlSkipBlankChars left the subset's round.
enum Skip {
    /// At what is not blank: the round goes on.
    On,
    /// A parameter entity it read ended the round.
    Over,
    /// At the end of this parser's parameter entity, which is closed.
    Popped,
}

/// What xmlParsePEReference did.
enum Pe {
    /// No entity was read (a malformed, undeclared or refused reference).
    NotPushed,
    /// An entity was read: the round its end was in, to go on with (None where it ended one).
    Read(Option<Token>),
}

/// libxml2's xmlParserMaxDepth: the elements open at once at most.
const DEPTH: usize = 256;

/// libxml2's parse of a text, as far as its errors go.
struct Parser<'a> {
    at: Cursor<'a>,
    /// Where `line` counted to last, and the line that is.
    counted: Cell<(usize, usize)>,
    /// Each error libxml2 reports, in order.
    errors: Vec<Report>,
    /// The entities a DOCTYPE's internal subset declares, the first of a name kept: parameter
    /// entities as `%name` (which no general entity's name can be), checked as general ones are.
    entities: HashMap<String, General>,
    /// The parameter entities being read into the subset, innermost last.
    reading: Vec<String>,
    /// The parameter entity (`%name`) whose text this parser reads in the subset, None the
    /// document's.
    pe: Option<String>,
    /// Where the subset's round this parser's parameter entity ended in began: the round goes on
    /// in the input the entity was read from.
    carry: Option<Token>,
    /// ctxt->disableSAX, set by the first fatal error (Postgres asks for no recovery): no entity
    /// is declared after it.
    sax_off: bool,
    /// Whether the DOCTYPE names an external subset (which Postgres loads none of), the subset
    /// referred to a parameter entity, the declaration says `standalone="yes"`: an undeclared
    /// entity is libxml2's warning (which Postgres drops) in the first two, but in the third.
    external_subset: bool,
    pe_refs: bool,
    standalone: bool,
    /// ctxt->depth: two a level of entity content (the document's is 0), one a level of an
    /// attribute value's decoding.
    depth: usize,
    /// ctxt->nbentities: the entity references read, entities' content's included.
    nbentities: u64,
    /// ctxt->sizeentcopy: the text of entities' nodes copied into content.
    sizeentcopy: u64,
    /// ctxt->lastError, by what the entity checks ask of it (ctxt->errNo, which they ask too, is
    /// the same code wherever they do).
    last: Code,
    /// Whether xmlPushInput refused a parameter entity too deep: every one open is closed.
    unwinding: bool,
    /// Whether this parser's content made nodes.
    nodes: bool,
    /// Whether xmlHaltParser stopped the parse: nothing further is reported.
    halted: bool,
    /// The elements open, each with the line of its start tag.
    open: Vec<(&'a str, usize)>,
    /// Whether libxml2's namespace errors count (xpath's parse; xml input asks only for
    /// well-formedness).
    strict: bool,
    /// The WARNINGs libxml2 reports (strict): where its parser was and its message.
    warnings: Vec<(usize, String)>,
    /// The namespaces declared in scope (strict), innermost last: prefix (None the default) and
    /// name.
    bound: Vec<(Option<String>, String)>,
    /// The DOCTYPE as libxml2 reads it (strict), for the namespaces its attribute defaults declare.
    dtd: Option<crate::xmltree::Dtd>,
    /// For each element open, how many of `bound` were declared outside it.
    scopes: Vec<usize>,
}

impl<'a> Parser<'a> {
    fn new(text: &'a str) -> Self {
        Self {
            at: Cursor { text, pos: 0 },
            counted: Cell::new((0, 1)),
            errors: Vec::new(),
            entities: HashMap::new(),
            reading: Vec::new(),
            pe: None,
            carry: None,
            sax_off: false,
            external_subset: false,
            pe_refs: false,
            standalone: false,
            depth: 0,
            nbentities: 0,
            sizeentcopy: 0,
            last: Code::None,
            unwinding: false,
            nodes: false,
            halted: false,
            open: Vec::new(),
            strict: false,
            warnings: Vec::new(),
            bound: Vec::new(),
            dtd: None,
            scopes: Vec::new(),
        }
    }

    fn error(&mut self, message: impl Into<String>) {
        self.raise(Code::Other, message);
    }

    /// xmlFatalErr: nothing once the parser halted.
    fn raise(&mut self, code: Code, message: impl Into<String>) {
        if !self.halted {
            self.errors.push(Report::At(self.at.pos, message.into()));
            self.last = code;
            self.sax_off = true;
        }
    }

    /// xmlHaltParser after `message`: nothing further is reported.
    fn halt(&mut self, code: Code, message: impl Into<String>) {
        self.raise(code, message);
        self.halted = true;
    }

    /// A parser of an entity's content: xmlParseBalancedChunkMemoryInternal's context of its own,
    /// which takes no standalone, external subset or parameter entity reference from this one,
    /// given this one's declarations (taken back with `restore`).
    fn nested<'b>(&mut self, text: &'b str) -> Parser<'b> {
        let mut nested = Parser::new(text);
        nested.entities = std::mem::take(&mut self.entities);
        nested.reading = std::mem::take(&mut self.reading);
        nested
    }

    fn restore(&mut self, nested: &mut Parser<'_>) {
        self.entities = std::mem::take(&mut nested.entities);
        self.reading = std::mem::take(&mut nested.reading);
    }

    fn line(&self, pos: usize) -> usize {
        let (from, line) = match self.counted.get() {
            counted if counted.0 <= pos => counted,
            _ => (0, 1),
        };
        let line = line
            + self.at.text.as_bytes()[from..pos]
                .iter()
                .filter(|&&b| b == b'\n')
                .count();
        self.counted.set((pos, line));
        line
    }

    /// xmlParseBalancedChunkMemory: content, its errors as Postgres's DETAIL.
    fn chunk(mut self) -> Option<String> {
        self.content(false);
        if self.at.at("</") && self.open.is_empty() {
            self.error("chunk is not well balanced");
        }
        self.detail()
    }

    /// xmlCtxtReadDoc: a document, its errors as Postgres's DETAIL.
    fn document(&mut self) -> Option<String> {
        if self.at.text.is_empty() {
            self.error("switching encoding : no input");
            self.error("Document is empty");
            return self.detail();
        }
        if self.at.at("<?xml") && self.at.rest()[5..].starts_with(is_blank) {
            self.xml_declaration();
        }
        self.misc();
        if self.at.at("<!DOCTYPE") {
            self.doctype();
            self.misc();
        }
        if !self.at.at("<") {
            self.error("Start tag expected, '<' not found");
            return self.detail();
        }
        self.content(true);
        if self.open.is_empty() {
            self.misc();
            if self.at.peek().is_some() {
                self.error("Extra content at the end of the document");
            }
        }
        self.detail()
    }

    /// The errors as xml_errorHandler writes them: `line N: message`, then libxml2's
    /// xmlParserPrintFileContextInternal of the line (to 80 bytes) and a caret.
    fn detail(&self) -> Option<String> {
        if self.errors.is_empty() {
            return None;
        }
        let lines = (self.errors.iter()).map(|report| match report {
            Report::At(pos, message) => self.written(*pos, message),
            Report::Written(text) => text.clone(),
        });
        Some(lines.collect::<Vec<_>>().join("\n"))
    }

    /// `reports` as xml_errorHandler writes them (`detail`), None for none.
    fn render(&self, reports: &[(usize, String)]) -> Option<String> {
        if reports.is_empty() {
            return None;
        }
        let lines = (reports.iter()).map(|(pos, message)| self.written(*pos, message));
        Some(lines.collect::<Vec<_>>().join("\n"))
    }

    /// One report as xml_errorHandler writes it.
    fn written(&self, pos: usize, message: &str) -> String {
        let text = self.at.text.as_bytes();
        let mut cur = pos;
        while cur > 0 && matches!(text.get(cur), Some(b'\n' | b'\r')) {
            cur -= 1;
        }
        let mut n = 0;
        while n < 80 && cur > 0 && !matches!(text.get(cur), Some(b'\n' | b'\r')) {
            cur -= 1;
            n += 1;
        }
        if matches!(text.get(cur), Some(b'\n' | b'\r')) {
            cur += 1;
        }
        let col = pos.saturating_sub(cur);
        let line: Vec<u8> = (text[cur.min(text.len())..].iter())
            .take_while(|&&b| b != b'\n' && b != b'\r')
            .take(80)
            .copied()
            .collect();
        let caret: String = (line.iter().take(col.min(79)))
            .map(|&b| if b == b'\t' { '\t' } else { ' ' })
            .collect();
        format!(
            "line {}: {message}\n{}\n{caret}^",
            self.line(pos),
            String::from_utf8_lossy(&line)
        )
    }

    /// Blanks, comments and processing instructions (Misc).
    fn misc(&mut self) {
        loop {
            self.at.blanks();
            if self.at.at("<!--") {
                self.comment();
            } else if self.at.at("<?") {
                self.pi();
            } else {
                return;
            }
        }
    }

    /// xmlParseXMLDecl's reading of a document's declaration.
    fn xml_declaration(&mut self) {
        self.at.pos += 5;
        self.at.blanks();
        let version = match self.at.eat("version") {
            true => {
                self.at.blanks();
                match self.at.eat("=") {
                    true => {
                        self.at.blanks();
                        self.attribute_string()
                    }
                    false => {
                        self.error("'=' required");
                        false
                    }
                }
            }
            false => false,
        };
        if !version {
            self.error("Malformed declaration expecting version");
        }
        if !self.at.blank() {
            if self.at.eat("?>") {
                return;
            }
            self.error("Blank needed here");
        }
        self.at.blanks();
        let encoding = self.at.eat("encoding") && {
            self.at.blanks();
            self.at.eat("=") && {
                self.at.blanks();
                self.attribute_string()
            }
        };
        if encoding && !self.at.blank() {
            if self.at.eat("?>") {
                return;
            }
            self.error("Blank needed here");
        }
        self.at.blanks();
        if self.at.eat("standalone") {
            self.at.blanks();
            if self.at.eat("=") {
                self.at.blanks();
                match self.at.peek() {
                    Some(quote @ ('"' | '\'')) => {
                        self.at.pos += 1;
                        if self.at.eat("yes") {
                            self.standalone = true;
                        } else if !self.at.eat("no") {
                            self.error("standalone accepts only 'yes' or 'no'");
                        }
                        if self.at.peek() == Some(quote) {
                            self.at.pos += 1;
                        } else {
                            self.error("String not closed expecting \" or '");
                        }
                    }
                    _ => self.error("String not started expecting ' or \""),
                }
            } else {
                self.error("'=' required");
            }
        }
        self.at.blanks();
        if self.at.eat("?>") {
            return;
        }
        self.error("parsing XML declaration: '?>' expected");
        match self.at.rest().find('>') {
            Some(end) => self.at.pos += end + 1,
            None => self.at.pos = self.at.text.len(),
        }
    }

    /// A quoted value of the declaration; whether it closed.
    fn attribute_string(&mut self) -> bool {
        match self.at.peek() {
            Some(quote @ ('"' | '\'')) => {
                self.at.pos += 1;
                match self.at.rest().find(quote) {
                    Some(end) => {
                        self.at.pos += end + 1;
                        true
                    }
                    None => {
                        self.at.pos = self.at.text.len();
                        self.error("String not closed expecting \" or '");
                        false
                    }
                }
            }
            _ => {
                self.error("String not started expecting ' or \"");
                false
            }
        }
    }

    /// `<!DOCTYPE name ExternalID? [internal subset]? >`: the general entities its internal subset
    /// declares; markup declarations otherwise skipped (Postgres asks for no validation).
    fn doctype(&mut self) {
        if self.strict {
            let (dtd, _) = crate::xmltree::Dtd::read(self.at.rest(), false);
            self.dtd = Some(dtd);
        }
        self.at.pos += "<!DOCTYPE".len();
        if !self.at.blanks() {
            self.error("Space required after '<!DOCTYPE'");
        }
        if self.at.name().is_none() {
            self.error("xmlParseDocTypeDecl : no DOCTYPE name !");
        }
        self.at.blanks();
        if self.at.eat("SYSTEM") {
            self.at.blanks();
            self.at.quoted();
            self.external_subset = true;
        } else if self.at.eat("PUBLIC") {
            self.at.blanks();
            self.at.quoted();
            self.at.blanks();
            self.at.quoted();
            self.external_subset = true;
        }
        self.at.blanks();
        if self.at.eat("[") {
            self.internal_subset();
        }
        self.at.blanks();
        if !self.at.eat(">") {
            self.error("DOCTYPE improperly terminated");
        }
    }

    /// xmlParseInternalSubset's loop over this parser's input: the document's subset to its `]`,
    /// or a parameter entity's text, whose end hands the round it was in to the input it was read
    /// from (`carry`). Each round (blanks, a declaration, a reference) begins where the last one
    /// ended; one that moved nowhere is an internal error, which closes a parameter entity and
    /// ends the document's subset.
    fn internal_subset(&mut self) {
        loop {
            if self.unwinding || self.halted {
                return;
            }
            // xmlSkipBlankChars reads references where its input was a parameter entity's.
            let (mut check, expand) = match self.carry.take() {
                Some(check) => (check, true),
                None => {
                    if self.pe.is_none() && self.at.eat("]") {
                        return;
                    }
                    ((self.pe.clone(), self.at.pos), self.pe.is_some())
                }
            };
            match self.skip_blanks(expand, &mut check) {
                Skip::On => {}
                Skip::Over => continue,
                Skip::Popped => {
                    self.carry = Some(check);
                    return;
                }
            }
            self.markup_declaration();
            // The entity's text was read in rounds of its own; this round moved (only the
            // document's references are read here, in rounds begun in the document).
            if self.at.at("%")
                && let Pe::Read(carry) = self.parameter_reference(None)
            {
                self.carry = carry;
                continue;
            }
            if (self.pe.clone(), self.at.pos) == check {
                return self.error(INTERNAL);
            }
        }
    }

    /// xmlSkipBlankChars in the DTD: blanks and, where `expand`, the references to parameter
    /// entities it meets, each read in turn (the round going on from where one ended, `check`);
    /// at the end of this parser's parameter entity its input is closed.
    fn skip_blanks(&mut self, expand: bool, check: &mut Token) -> Skip {
        loop {
            match self.at.peek() {
                Some(c) if is_blank(c) => self.at.pos += 1,
                Some('%') if expand && self.at.rest()[1..].starts_with(|c: char| !is_blank(c)) => {
                    match self.parameter_reference(Some(check.clone())) {
                        Pe::NotPushed => {}
                        Pe::Read(Some(round)) => *check = round,
                        Pe::Read(None) => return Skip::Over,
                    }
                }
                None if self.pe.is_some() => return Skip::Popped,
                _ => return Skip::On,
            }
        }
    }

    /// xmlParseMarkupDecl: a declaration, comment or processing instruction where one begins
    /// (markup declarations but entities' skipped: Postgres asks for no validation); nothing
    /// else is read.
    fn markup_declaration(&mut self) {
        if self.at.eat("<!ENTITY") {
            self.entity_declaration();
        } else if ["<!ELEMENT", "<!ATTLIST", "<!NOTATION"]
            .iter()
            .any(|k| self.at.at(k))
        {
            self.declaration_end();
        } else if self.at.at("<!--") {
            self.comment();
        } else if self.at.at("<?") {
            self.pi();
        }
    }

    /// xmlParseEntityDecl past `<!ENTITY`: the entity a first declaration of its name declares
    /// before the first fatal error; a declaration that does not end where its value or external
    /// ID does stops the parse.
    fn entity_declaration(&mut self) {
        self.at.blanks();
        let parameter = self.at.eat("%");
        self.at.blanks();
        let Some(name) = self.at.name() else {
            self.declaration_end();
            return;
        };
        if !self.at.blanks() {
            self.error("Space required after the entity name");
        }
        let mut declared = if matches!(self.at.peek(), Some('"' | '\'')) {
            let Some(literal) = self.at.quoted() else {
                self.at.pos = self.at.text.len();
                return;
            };
            self.entity_value(literal).map(Entity::Internal)
        } else if self.at.eat("SYSTEM") {
            self.at.blanks();
            self.at.quoted();
            Some(Entity::External)
        } else if self.at.eat("PUBLIC") {
            self.at.blanks();
            self.at.quoted();
            self.at.blanks();
            self.at.quoted();
            Some(Entity::External)
        } else {
            self.error("Entity value required");
            None
        };
        self.at.blanks();
        if !parameter && matches!(declared, Some(Entity::External)) && self.at.eat("NDATA") {
            self.at.blanks();
            self.at.name();
            declared = Some(Entity::Unparsed);
            self.at.blanks();
        }
        if !self.at.eat(">") {
            let message = format!("xmlParseEntityDecl: entity {name} not terminated");
            return self.halt(Code::Other, message);
        }
        // SAX's entityDecl declares it, which disableSAX keeps from being called.
        let Some(entity) = declared.filter(|_| !self.sax_off) else {
            return;
        };
        let key = match parameter {
            true => format!("%{name}"),
            false => name.to_owned(),
        };
        let length = match &entity {
            Entity::Internal(text) => text.len() as u64,
            _ => 0,
        };
        self.entities.entry(key).or_insert(General {
            entity,
            length,
            checked: 0,
            owner: false,
            children: false,
        });
    }

    /// xmlParseEntityValue past its literal: a `%`, or a `&` not of a character reference, must
    /// begin a reference (a Name and `;`), and one to a parameter entity is refused in the
    /// document's own subset; the literal then decoded a level deeper (`decode_value`). None
    /// where it fails, its errors past the literal.
    fn entity_value(&mut self, literal: &str) -> Option<String> {
        let mut rest = literal;
        while let Some(at) = rest.find(['%', '&']) {
            let c = char::from(rest.as_bytes()[at]);
            let mut after = Cursor {
                text: &rest[at + 1..],
                pos: 0,
            };
            if c == '&' && after.at("#") {
                rest = after.text;
                continue;
            }
            if after.name().is_none() || !after.eat(";") {
                self.error(format!(
                    "EntityValue: '{c}' forbidden except for entities references"
                ));
                return None;
            }
            if c == '%' && self.pe.is_none() {
                self.error("PEReferences forbidden in internal subset");
                return None;
            }
            rest = after.rest();
        }
        self.depth += 1;
        let value = self.decode_value(literal);
        self.depth -= 1;
        value
    }

    /// xmlStringDecodeEntities (XML_SUBSTITUTE_PEREF) of an entity value: character references
    /// read, references to general entities left as they stand, and (in a parameter entity's
    /// text, the only place one is let through) a reference to a parameter entity replaced by its
    /// text, decoded in turn, each counted and checked as `decode` does it. None where it fails,
    /// its errors at this parser's position.
    fn decode_value(&mut self, text: &str) -> Option<String> {
        if self.depth > ENTITY_DEPTH {
            self.raise(Code::Loop, LOOP);
            return None;
        }
        // The buffer as `decode` sizes it.
        let mut size = 300_u64;
        let mut out = String::new();
        let mut rest = text;
        while let Some(c) = rest.chars().next() {
            if c != '%' {
                match rest.strip_prefix("&#") {
                    Some(after) => {
                        let (value, next) = string_char_ref(after);
                        rest = next;
                        out.push(self.char_ref(value)?);
                    }
                    None => {
                        out.push(c);
                        rest = &rest[c.len_utf8()..];
                    }
                }
                if out.len() as u64 + 100 > size {
                    size = size * 2 + 100;
                }
                continue;
            }
            // xmlParseStringPEReference.
            let mut at = Cursor {
                text: &rest[1..],
                pos: 0,
            };
            let Some(name) = at.name() else {
                self.error("xmlParseStringPEReference: no name");
                rest = at.text;
                continue;
            };
            if !at.eat(";") {
                // XML_ERR_ENTITYREF_SEMICOL_MISSING, as xmlParseStringPEReference raises it.
                self.error("EntityRef: expecting ';'");
                rest = at.rest();
                continue;
            }
            rest = at.rest();
            self.nbentities += 1;
            let key = format!("%{name}");
            let declared = self.entities.contains_key(&key);
            if !declared {
                self.undeclared(format!("PEReference: %{name}; not found"));
            }
            self.pe_refs = true;
            if !declared {
                continue;
            }
            self.entity_check(0, Some(key.as_str()), 0);
            self.nbentities += self.entities[&key].checked / 2;
            // Postgres's loader reads an external entity as nothing.
            let content = match &self.entities[&key].entity {
                Entity::Internal(content) => content.clone(),
                _ => String::new(),
            };
            self.depth += 1;
            let decoded = self.decode_value(&content);
            self.depth -= 1;
            let Some(replacement) = decoded else {
                self.clear(&key);
                return None;
            };
            let (mut len, mut left) = (out.len() as u64, replacement.len() as u64);
            while left > 0 {
                // The bytes copied before the buffer next grows, its size checked first.
                let room = size.saturating_sub(99 + len).max(1);
                if left < room {
                    break;
                }
                (len, left) = (len + room, left - room);
                if self.entity_check(len, Some(key.as_str()), 0) {
                    return None;
                }
                size = size * 2 + 100;
            }
            out.push_str(&replacement);
        }
        Some(out)
    }

    /// xmlParsePEReference, `%name;`: a parameter entity's text read where it stands, as an
    /// input of the same context (its errors written against its text), going on with `round`,
    /// the subset's round it is read in (None where it begins one); an external one, which
    /// Postgres's loader reads as nothing, likewise. One declared nowhere is refused unless an
    /// external subset or an earlier reference may declare it; xmlParserEntityCheck may refuse
    /// one; xmlPushInput refuses a 41st input open as a loop and closes them all.
    fn parameter_reference(&mut self, round: Option<Token>) -> Pe {
        self.at.pos += 1;
        let Some(name) = self.at.name() else {
            self.error("PEReference: no name");
            return Pe::NotPushed;
        };
        if !self.at.eat(";") {
            self.error("PEReference: expecting ';'");
            return Pe::NotPushed;
        }
        self.nbentities += 1;
        let key = format!("%{name}");
        if !self.entities.contains_key(&key) {
            self.undeclared(format!("PEReference: %{name}; not found"));
            self.pe_refs = true;
            return Pe::NotPushed;
        }
        if self.entity_check(0, Some(key.as_str()), 0) {
            return Pe::NotPushed;
        }
        if self.reading.len() >= ENTITY_DEPTH {
            self.raise(Code::Loop, LOOP);
            self.unwinding = true;
            return Pe::Read(None);
        }
        let text = match &self.entities[&key].entity {
            Entity::Internal(text) => text.clone(),
            _ => String::new(),
        };
        self.pe_refs = true;
        self.reading.push(key.clone());
        let mut nested = self.nested(&text);
        // The same context, which xmlParsePEReference marks as having referred to a parameter
        // entity before its text is read (so whether there is an external subset asks nothing
        // more of it). The subset is read at depth 0 and copies no nodes.
        (nested.pe, nested.carry, nested.pe_refs) = (Some(key), round, true);
        (nested.standalone, nested.nbentities) = (self.standalone, self.nbentities);
        // (Its lastError starts as none: an entity check refuses a reference while it is a loop.)
        nested.sax_off = self.sax_off;
        nested.internal_subset();
        self.restore(&mut nested);
        self.reading.pop();
        (self.nbentities, self.last) = (nested.nbentities, nested.last);
        self.sax_off = nested.sax_off;
        if let Some(detail) = nested.detail() {
            self.errors.push(Report::Written(detail));
        }
        self.halted |= nested.halted;
        // The inputs xmlPushInput closed: this one too, unless it is the document's.
        self.unwinding = nested.unwinding && !self.reading.is_empty();
        Pe::Read(nested.carry)
    }

    /// Past the `>` that ends a markup declaration, over its quoted strings.
    fn declaration_end(&mut self) {
        while let Some(c) = self.at.peek() {
            match c {
                '"' | '\'' => {
                    if self.at.quoted().is_none() {
                        self.at.pos = self.at.text.len();
                    }
                }
                '>' => {
                    self.at.pos += 1;
                    return;
                }
                c => self.at.pos += c.len_utf8(),
            }
        }
    }

    /// xmlParseContent: content to the end of the text, of the root element only where `root`,
    /// or to an end tag no element is open for.
    fn content(&mut self, root: bool) {
        loop {
            let Some(c) = self.at.peek() else {
                if let Some(&(name, line)) = self.open.last() {
                    self.error(format!("Premature end of data in tag {name} line {line}"));
                }
                return;
            };
            match c {
                '<' if self.at.at("</") => {
                    if self.open.is_empty() {
                        return;
                    }
                    self.end_tag();
                    if root && self.open.is_empty() {
                        return;
                    }
                }
                '<' if self.at.at("<?") => self.pi(),
                '<' if self.at.at("<!--") => self.comment(),
                '<' if self.at.at("<![CDATA[") => self.cdata(),
                '<' => {
                    let depth = self.open.len();
                    let closed = self.start_tag();
                    if root && depth == 0 && closed {
                        return;
                    }
                }
                '&' => self.reference(false),
                _ => self.text(),
            }
            self.nodes |= c == '<';
        }
    }

    /// Character data up to markup or a reference.
    fn text(&mut self) {
        while let Some(c) = self.at.peek() {
            match c {
                '<' | '&' => return,
                ']' if self.at.at("]]>") => {
                    self.error("Sequence ']]>' not allowed in content");
                    self.at.pos += 3;
                }
                c if !xml_char(c as u32) => {
                    self.error(format!("PCDATA invalid Char value {}", c as u32));
                    self.at.pos += c.len_utf8();
                }
                c => self.at.pos += c.len_utf8(),
            }
            self.nodes = true;
        }
    }

    /// xmlParseStartTag2 and its attributes; whether the element closed with it (`/>`) or failed,
    /// rather than opening.
    fn start_tag(&mut self) -> bool {
        let line = self.line(self.at.pos);
        self.at.pos += 1;
        let Some(name) = self.at.name() else {
            self.error("StartTag: invalid element name");
            return true;
        };
        let mut seen: Vec<&str> = Vec::new();
        let scope = self.bound.len();
        self.at.blanks();
        loop {
            if self.strict && (self.at.at("/>") || self.at.at(">")) {
                let defaulted = self.defaulted(name, &seen);
                let mut attributes = seen.clone();
                attributes.extend(defaulted.iter().map(String::as_str));
                self.qualified(name, &attributes);
            }
            if self.open.len() == DEPTH && (self.at.at("/>") || self.at.at(">")) {
                self.halt(
                    Code::Other,
                    format!("Excessive depth in document: {DEPTH} use XML_PARSE_HUGE option"),
                );
            }
            if self.at.eat("/>") {
                self.bound.truncate(scope);
                return true;
            }
            if self.at.eat(">") {
                self.open.push((name, line));
                self.scopes.push(scope);
                return false;
            }
            if self.at.peek().is_none() {
                self.error(format!("Couldn't find end of Start Tag {name} line {line}"));
                return true;
            }
            if let Some((attribute, value)) = self.attribute() {
                if seen.contains(&attribute) {
                    self.error(format!("Attribute {attribute} redefined"));
                }
                seen.push(attribute);
                if self.strict {
                    self.declaration(attribute, value);
                }
            }
            if self.at.at(">") || self.at.at("/>") {
                continue;
            }
            if !self.at.blanks() {
                self.error("attributes construct error");
                self.error(format!("Couldn't find end of Start Tag {name} line {line}"));
                return true;
            }
        }
    }

    /// xmlParseStartTag2's checks of a namespace declaration, as it reads it (strict).
    fn declaration(&mut self, name: &'a str, value: &str) {
        let prefix = match name.strip_prefix("xmlns") {
            Some("") => None,
            Some(rest) => match rest.strip_prefix(':') {
                Some(prefix) => Some(prefix),
                None => return,
            },
            None => return,
        };
        // Without NOENT the name is the attribute's buffer as it is (`&amp;` kept as `&#38;`).
        let url = crate::xmltree::buffer(value, None, false);
        let Some(prefix) = prefix else {
            if !url.is_empty() {
                match uri(&url) {
                    None => self.error(format!("xmlns: '{url}' is not a valid URI")),
                    Some(false) => {
                        let warning = format!("xmlns: URI {url} is not absolute");
                        self.warnings.push((self.at.pos, warning));
                    }
                    Some(true) => {}
                }
                if url == XML_NAMESPACE {
                    return self.error("xml namespace URI cannot be the default namespace");
                }
                if url == XMLNS_NAMESPACE {
                    return self.error("reuse of the xmlns namespace name is forbidden");
                }
            }
            return self.bound.push((None, url));
        };
        if prefix == "xml" {
            if url != XML_NAMESPACE {
                self.error("xml namespace prefix mapped to wrong URI");
            }
            return;
        }
        if url == XML_NAMESPACE {
            return self.error("xml namespace URI mapped to wrong prefix");
        }
        if prefix == "xmlns" {
            return self.error("redefinition of the xmlns prefix is forbidden");
        }
        if url == XMLNS_NAMESPACE {
            return self.error("reuse of the xmlns namespace name is forbidden");
        }
        if url.is_empty() {
            return self.error(format!(
                "xmlns:{prefix}: Empty XML namespace is not allowed"
            ));
        }
        if uri(&url).is_none() {
            self.error(format!("xmlns:{prefix}: '{url}' is not a valid URI"));
        }
        self.bound.push((Some(prefix.to_owned()), url));
    }

    /// xmlParseStartTag2's defaulting (strict): the namespaces the DTD declares on `element` by
    /// default, but a prefix it declares itself or one bound to the same name already; the names
    /// of the other attributes it defaults that the element does not give, whose prefixes are
    /// checked as its own are.
    fn defaulted(&mut self, element: &str, given: &[&str]) -> Vec<String> {
        let Some(dtd) = &self.dtd else {
            return Vec::new();
        };
        let mut names = Vec::new();
        let mut bound = Vec::new();
        for default in dtd.defaults(element) {
            if given.contains(&default.name.as_str()) {
                continue;
            }
            let value = default.default.clone().unwrap_or_default();
            match default.name.strip_prefix("xmlns:") {
                Some(prefix) => {
                    if prefix != "xml" && self.namespace(prefix) != Some(value.as_str()) {
                        bound.push((Some(prefix.to_owned()), value));
                    }
                }
                // The default namespace checks nothing.
                None if default.name == "xmlns" => {}
                None => names.push(default.name.clone()),
            }
        }
        self.bound.extend(bound);
        names
    }

    /// The name a prefix is bound to in scope (strict).
    fn namespace(&self, prefix: &str) -> Option<&str> {
        if prefix == "xml" {
            return Some(XML_NAMESPACE);
        }
        (self.bound.iter().rev())
            .find(|(p, _)| p.as_deref() == Some(prefix))
            .map(|(_, url)| url.as_str())
    }

    /// xmlParseStartTag2's checks at the end of a start tag (strict): the prefixes of its
    /// attributes and its own declared, no two attributes the same name in the same namespace.
    fn qualified(&mut self, element: &str, attributes: &[&str]) {
        let (prefix, local) = match element.split_once(':') {
            Some((prefix, local)) => (Some(prefix), local),
            None => (None, element),
        };
        let mut resolved: Vec<(&str, &str, Option<String>)> = Vec::new();
        for &attribute in attributes {
            if attribute == "xmlns" || attribute.starts_with("xmlns:") {
                continue;
            }
            let Some((p, l)) = attribute.split_once(':') else {
                resolved.push(("", attribute, None));
                continue;
            };
            let url = self.namespace(p).map(str::to_owned);
            if url.is_none() {
                self.error(format!(
                    "Namespace prefix {p} for {l} on {local} is not defined"
                ));
            }
            let earlier = resolved.iter().find(|(_, other, _)| *other == l);
            if let Some((other, _, other_url)) = earlier
                && *other != p
                && let Some(url) = url.as_deref()
                && other_url.as_deref() == Some(url)
            {
                self.error(format!("Namespaced Attribute {l} in '{url}' redefined"));
            }
            resolved.push((p, l, url));
        }
        if let Some(prefix) = prefix
            && self.namespace(prefix).is_none()
        {
            self.error(format!(
                "Namespace prefix {prefix} on {local} is not defined"
            ));
        }
    }

    /// xmlParseAttribute2: its name and value as written, if it has a value.
    fn attribute(&mut self) -> Option<(&'a str, &'a str)> {
        let Some(name) = self.at.name() else {
            self.error("error parsing attribute name");
            return None;
        };
        self.at.blanks();
        if !self.at.eat("=") {
            self.error(format!("Specification mandates value for attribute {name}"));
            return None;
        }
        self.at.blanks();
        let Some(quote @ ('"' | '\'')) = self.at.peek() else {
            self.error("AttValue: \" or ' expected");
            return None;
        };
        self.at.pos += 1;
        let start = self.at.pos;
        loop {
            match self.at.peek() {
                None => {
                    self.error("AttValue: ' expected");
                    return None;
                }
                Some(c) if c == quote => {
                    let value = &self.at.text[start..self.at.pos];
                    self.at.pos += 1;
                    return Some((name, value));
                }
                Some('<') => {
                    self.error("Unescaped '<' not allowed in attributes values");
                    return None;
                }
                Some('&') => self.reference(true),
                Some(c) if !xml_char(c as u32) => {
                    self.error("invalid character in attribute value");
                    return None;
                }
                Some(c) => self.at.pos += c.len_utf8(),
            }
        }
    }

    /// xmlParseEndTag2: closes the open element, refusing a name that is not its own.
    fn end_tag(&mut self) {
        self.at.pos += 2;
        let (open, line) = self.open.pop().expect("an open element");
        if let Some(scope) = self.scopes.pop() {
            self.bound.truncate(scope);
        }
        let name = self.at.name();
        self.at.blanks();
        if !self.at.eat(">") {
            self.error("expected '>'");
        }
        if name != Some(open) {
            self.error(format!(
                "Opening and ending tag mismatch: {open} line {line} and {}",
                name.unwrap_or("")
            ));
        }
    }

    /// `&name;` and `&#…;`, in an attribute's value or in content.
    fn reference(&mut self, attribute: bool) {
        if self.at.eat("&#") {
            self.nodes |= !attribute;
            let hex = self.at.eat("x");
            let rest = self.at.rest();
            let digits = rest.len()
                - rest
                    .trim_start_matches(|c: char| match hex {
                        true => c.is_ascii_hexdigit(),
                        false => c.is_ascii_digit(),
                    })
                    .len();
            let value = u32::from_str_radix(&rest[..digits], if hex { 16 } else { 10 });
            self.at.pos += digits;
            if digits == 0 || !self.at.eat(";") {
                self.error(match hex {
                    true => "xmlParseCharRef: invalid hexadecimal value",
                    false => "xmlParseCharRef: invalid decimal value",
                });
                return;
            }
            match value {
                Ok(v) if xml_char(v) => {}
                Ok(v) => self.error(format!("xmlParseCharRef: invalid xmlChar value {v}")),
                Err(_) => self.error("xmlParseCharRef: character reference out of bounds"),
            }
            return;
        }
        self.at.pos += 1;
        let Some(name) = self.at.name() else {
            self.error("xmlParseEntityRef: no name");
            return;
        };
        if !self.at.eat(";") {
            self.error("EntityRef: expecting ';'");
            return;
        }
        // xmlParseAttValueComplex counts every reference in a value once more than
        // xmlParseEntityRef does, an owned entity's twice.
        if PREDEFINED.contains(&name) {
            self.nbentities += u64::from(attribute);
            self.nodes |= !attribute;
            return;
        }
        self.nbentities += 1;
        let Some(declared) = self.entities.get(name).cloned() else {
            self.undeclared(format!("Entity '{name}' not defined"));
            self.nbentities += u64::from(attribute);
            return;
        };
        match &declared.entity {
            Entity::Unparsed => self.error(format!("Entity reference to unparsed entity {name}")),
            Entity::External if attribute => {
                self.error(format!("Attribute references external entity '{name}'"));
            }
            Entity::Internal(text) if attribute && text.contains('<') => {
                self.error(format!(
                    "'<' in entity '{name}' is not allowed in attributes values"
                ));
            }
            _ => {}
        }
        if !attribute {
            return self.content_entity(name);
        }
        self.nbentities += 1 + u64::from(declared.owner);
        if let Entity::Internal(text) = &declared.entity {
            self.depth += 1;
            self.decode(text);
            self.depth -= 1;
        }
    }

    /// An entity declared nowhere, `message`: libxml2's error, but its warning (which Postgres's
    /// handler drops, though libxml2 keeps it as its last) where an external subset or a
    /// parameter entity may declare it. xmlParserEntityCheck then refuses more than 10000
    /// references as a loop.
    fn undeclared(&mut self, message: String) {
        if self.standalone || (!self.external_subset && !self.pe_refs) {
            self.raise(Code::Undeclared, message);
        } else {
            self.last = Code::Undeclared;
        }
        if self.nbentities > 10000 {
            self.raise(Code::Loop, LOOP);
        }
    }

    fn entity_mut(&mut self, name: &str) -> &mut General {
        self.entities.get_mut(name).expect("a declared entity")
    }

    /// `ent->content[0] = 0`: an entity that failed is read as empty from then on.
    fn clear(&mut self, name: &str) {
        if let Entity::Internal(text) = &mut self.entity_mut(name).entity {
            text.clear();
        }
    }

    /// xmlParseReference of an entity in content, past xmlParseEntityRef: its first reference
    /// (each, while its content made no nodes) parses the replacement text as a balanced chunk,
    /// counts the references it expands to and checks their density; a later one counts them
    /// again; each copy of its nodes counts its length.
    fn content_entity(&mut self, name: &str) {
        // xmlParseReference reads no entity once the parse is not well-formed.
        if !self.errors.is_empty() {
            return;
        }
        let declared = self.entities[name].clone();
        // (An entity with nodes was checked when it made them.)
        if !declared.children {
            let old = self.nbentities;
            let (code, nodes) = match &declared.entity {
                Entity::Internal(content) => self.balanced(content),
                // Postgres's loader reads an external entity as nothing.
                _ if self.depth + 1 > ENTITY_DEPTH => (Code::Loop, false),
                _ => (Code::None, false),
            };
            self.entity_mut(name).checked = (self.nbentities - old + 1) * 2;
            if code == Code::Loop {
                return self.halt(Code::Loop, LOOP);
            }
            if self.entity_check(0, Some(name), 0) {
                return;
            }
            if code != Code::None {
                self.error(format!("Entity '{name}' failed to parse"));
                self.clear(name);
            }
            self.entity_mut(name).children = nodes;
        } else {
            self.nbentities += declared.checked / 2;
        }
        let declared = &self.entities[name];
        if declared.children {
            self.nodes = true;
            self.sizeentcopy += declared.length + 5;
            if self.entity_check(0, Some(name), self.sizeentcopy) {
                return;
            }
            self.entity_mut(name).owner = true;
        }
    }

    /// xmlParseBalancedChunkMemoryInternal of an entity's replacement text: a context of its own
    /// two levels deeper, which hands back the references it counted and its last error, its
    /// errors written against that text. Its error code (None if it parsed) and whether it made
    /// nodes. (Its last error, which libxml2 hands back too, is its error code where the entity
    /// checks would ask: a loop halts this parser.)
    fn balanced(&mut self, text: &str) -> (Code, bool) {
        // xmlParseReference's depth++ before the chunk's check.
        if self.depth + 1 > ENTITY_DEPTH {
            return (Code::Loop, false);
        }
        let mut nested = self.nested(text);
        nested.depth = self.depth + 2;
        nested.content(false);
        if nested.at.at("</") && nested.open.is_empty() {
            nested.error("chunk is not well balanced");
        }
        self.restore(&mut nested);
        self.nbentities += nested.nbentities;
        match nested.detail() {
            Some(detail) => {
                self.errors.push(Report::Written(detail));
                (nested.last, false)
            }
            None => (Code::None, nested.nodes),
        }
    }

    /// xmlStringDecodeEntities (XML_SUBSTITUTE_REF) of a replacement `text` into libxml2's buffer:
    /// the length of what it decodes to, or None where it fails, its errors at this parser's
    /// position. Every reference counts and has its density checked
    /// (xmlParserEntityCheck); the buffer's size is checked as it grows past what entities copy.
    fn decode(&mut self, text: &str) -> Option<u64> {
        if self.depth > ENTITY_DEPTH {
            self.raise(Code::Loop, LOOP);
            return None;
        }
        // XML_PARSER_BIG_BUFFER_SIZE, which growBuffer doubles (plus XML_PARSER_BUFFER_SIZE)
        // once fewer than XML_PARSER_BUFFER_SIZE bytes are left.
        let (mut size, mut len) = (300_u64, 0_u64);
        let mut rest = text;
        while let Some(c) = rest.chars().next() {
            if c != '&' {
                len += c.len_utf8() as u64;
                rest = &rest[c.len_utf8()..];
                if len + 100 > size {
                    size = size * 2 + 100;
                }
                continue;
            }
            if let Some(after) = rest.strip_prefix("&#") {
                let (value, next) = string_char_ref(after);
                rest = next;
                len += self.char_ref(value)?.len_utf8() as u64;
                if len + 100 > size {
                    size = size * 2 + 100;
                }
                continue;
            }
            let after = &rest[1..];
            let end = (after.char_indices())
                .find(|&(i, c)| !(name_char(c) && (i > 0 || name_start(c))))
                .map_or(after.len(), |(i, _)| i);
            if end == 0 {
                self.error("xmlParseStringEntityRef: no name");
                rest = after;
                continue;
            }
            let name = &after[..end];
            if !after[end..].starts_with(';') {
                self.error("EntityRef: expecting ';'");
                rest = &after[end..];
                continue;
            }
            rest = &after[end + 1..];
            if PREDEFINED.contains(&name) {
                len += 1;
                if len + 100 > size {
                    size = size * 2 + 100;
                }
                continue;
            }
            self.nbentities += 1;
            let Some(declared) = self.entities.get(name).cloned() else {
                self.undeclared(format!("Entity '{name}' not defined"));
                continue;
            };
            match &declared.entity {
                Entity::Unparsed => {
                    self.error(format!("Entity reference to unparsed entity {name}"));
                }
                Entity::External => {
                    self.error(format!("Attribute references external entity '{name}'"));
                }
                Entity::Internal(text) if text.contains('<') => {
                    self.error(format!(
                        "'<' in entity '{name}' is not allowed in attributes values"
                    ));
                }
                Entity::Internal(_) => {}
            }
            self.entity_check(0, Some(name), 0);
            let declared = self.entities[name].clone();
            self.nbentities += declared.checked / 2;
            let Entity::Internal(content) = &declared.entity else {
                // No content: the reference written back as it is.
                let n = name.len() as u64;
                if len + 1 + n + 100 > size {
                    size = size * 2 + n + 100;
                }
                len += n + 2;
                continue;
            };
            self.depth += 1;
            let decoded = self.decode(content);
            self.depth -= 1;
            let Some(mut left) = decoded else {
                self.clear(name);
                return None;
            };
            while left > 0 {
                // The bytes copied before the buffer next grows, its size checked first.
                let room = size.saturating_sub(99 + len).max(1);
                if left < room {
                    len += left;
                    break;
                }
                (len, left) = (len + room, left - room);
                if self.entity_check(len, Some(name), 0) {
                    return None;
                }
                size = size * 2 + 100;
            }
        }
        Some(len)
    }

    /// xmlParseStringCharRef's checks of the value a `&#…;` in a replacement text reads, None
    /// where it fails.
    fn char_ref(&mut self, value: Result<u32, &'static str>) -> Option<char> {
        let value = match value {
            Ok(value) => value,
            Err(message) => {
                self.error(message);
                0
            }
        };
        if value >= 0x11_0000 {
            self.error("xmlParseStringCharRef: character reference out of bounds");
            return None;
        }
        match xml_char(value) {
            true => char::from_u32(value),
            false => {
                self.error(format!(
                    "xmlParseStringCharRef: invalid xmlChar value {value}"
                ));
                None
            }
        }
    }

    /// xmlParserEntityCheck: whether libxml2 refuses an expansion as a loop, which it reports.
    /// An entity's first check decodes its replacement to count the references it expands to.
    /// Then the copies of entities' text (`replacement`) are refused past 10 MB and ten times the
    /// input read, a decoding buffer (`size`) past 1000 bytes and ten times it, or references
    /// three times as many as it; else the references the entity expands to, three times as many
    /// as the input read (at least three bytes each).
    fn entity_check(&mut self, size: u64, name: Option<&str>, replacement: u64) -> bool {
        if self.last == Code::Loop {
            return true;
        }
        if let Some(name) = name
            && let Some(declared) = self.entities.get(name)
            && declared.checked == 0
            && let Entity::Internal(text) = &declared.entity
        {
            let text = text.clone();
            self.entity_mut(name).checked = 1;
            let old = self.nbentities;
            self.depth += 1;
            let decoded = self.decode(&text);
            self.depth -= 1;
            if decoded.is_none() || self.last == Code::Loop {
                self.clear(name);
            }
            self.entity_mut(name).checked = (self.nbentities - old + 1) * 2;
        }
        let consumed = self.at.pos as u64;
        let refused = if replacement != 0 {
            replacement >= 10_000_000 && replacement >= 10 * consumed
        } else if size != 0 {
            size >= 1000 && (size >= 10 * consumed || self.nbentities * 3 >= 10 * consumed)
        } else {
            let checked = name
                .and_then(|name| self.entities.get(name))
                .map_or(0, |d| d.checked);
            checked / 2 * 3 >= consumed * 10
        };
        if refused {
            self.raise(Code::Loop, LOOP);
        }
        refused
    }

    /// `<!-- … -->`, which may not hold `--`.
    fn comment(&mut self) {
        let start = self.at.pos;
        self.at.pos += 4;
        let mut reported = false;
        loop {
            let rest = self.at.rest();
            match rest.find("--") {
                None => {
                    self.at.pos = self.at.text.len();
                    self.error("Comment not terminated");
                    return;
                }
                Some(i) => {
                    self.at.pos += i;
                    if self.at.eat("-->") {
                        return;
                    }
                    if !reported {
                        let seen: String = self.at.text[start + 4..self.at.pos]
                            .chars()
                            .take(46)
                            .collect();
                        self.error(format!("Double hyphen within comment: <!--{seen}"));
                        reported = true;
                    }
                    self.at.pos += 2;
                }
            }
        }
    }

    /// `<?target …?>`.
    fn pi(&mut self) {
        self.at.pos += 2;
        let Some(target) = self.at.name() else {
            self.error("xmlParsePI : no target name");
            return;
        };
        if target == "xml" {
            self.error("XML declaration allowed only at the start of the document");
        } else if target.eq_ignore_ascii_case("xml") {
            self.error("Invalid PI name");
        }
        if self.at.eat("?>") {
            return;
        }
        if !self.at.blank() {
            self.error(format!("ParsePI: PI {target} space expected"));
        }
        match self.at.rest().find("?>") {
            Some(end) => self.at.pos += end + 2,
            None => {
                self.at.pos = self.at.text.len();
                self.error(format!("ParsePI: PI {target} never end ..."));
            }
        }
    }

    /// `<![CDATA[ … ]]>`.
    fn cdata(&mut self) {
        self.at.pos += "<![CDATA[".len();
        match self.at.rest().find("]]>") {
            Some(end) => self.at.pos += end + 3,
            None => {
                self.at.pos = self.at.text.len();
                // libxml2's words for XML_ERR_CDATA_NOT_FINISHED, as Postgres 17's prints them.
                self.error("Unregistered error message");
            }
        }
    }
}

/// xmltotext_with_options with INDENT, of xml `text` its checks took: parsed as xml_parse parses
/// it with whitespace not preserved, and written with XML_SAVE_FORMAT. A document (or content
/// with a DOCTYPE) by xmlSaveDoc, its declaration written only where the text has one and always
/// with libxml2's encoding, its newlines at the end cut where DOCUMENT was asked for; other
/// content node by node, a newline before each but the first and a text.
fn indented(text: &str, mode: Mode) -> String {
    use crate::xmltree::{Dom, Escape, Options};
    let declared = declaration(text).ok();
    let len = declared.as_ref().map_or(0, |d| d.len);
    let rest = &text[len..];
    if mode == Mode::Content && !doctype_in_content(rest) {
        return Dom::content(rest, Options::INDENT).save_content();
    }
    let mut out = String::new();
    // Without a declaration of its own the output has no encoding: xmlEscapeEntities.
    let escape = match &declared {
        Some(d) if d.len > 0 => {
            let version = crate::xmltree::quoted(d.version.unwrap_or("1.0"));
            let standalone = match d.standalone {
                Some(true) => " standalone=\"yes\"",
                Some(false) => " standalone=\"no\"",
                None => "",
            };
            out.push_str(&format!(
                "<?xml version={version} encoding=\"UTF-8\"{standalone}?>\n"
            ));
            Escape::Content
        }
        _ => Escape::Entities,
    };
    out.push_str(&Dom::document(rest, Options::INDENT).save_document(escape));
    if mode == Mode::Document {
        out.truncate(out.trim_end_matches(['\n', '\r']).len());
    }
    out
}

/// The functions vendor's parser makes of Postgres's XML syntax, with the places its refusals
/// point at (resolution::refused_at): `xmlparse(expr, option, line, column)`, `xmlserialize(expr,
/// option, indent, NULL::type, line, column, line, column)` the type's and the expression's, and
/// `strata_is_document(expr, line, column)`. None runs on the leaves (table::leaf_sql), which
/// have no such functions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Syntax {
    Parse,
    Serialize,
    IsDocument,
}

impl Syntax {
    pub const ALL: [Syntax; 3] = [Syntax::Parse, Syntax::Serialize, Syntax::IsDocument];

    pub fn name(self) -> &'static str {
        match self {
            Syntax::Parse => "xmlparse",
            Syntax::Serialize => "xmlserialize",
            Syntax::IsDocument => "strata_is_document",
        }
    }

    fn udf(self) -> ScalarUDF {
        ScalarUDF::new_from_impl(XmlFn {
            syntax: self,
            signature: Signature::user_defined(Volatility::Immutable),
        })
    }
}

/// Registers the functions.
pub fn install(ctx: &SessionContext) {
    for syntax in Syntax::ALL {
        ctx.register_udf(syntax.udf());
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct XmlFn {
    syntax: Syntax,
    signature: Signature,
}

/// Whether text casts to `ty` implicitly, as coerce_to_specific_type and XMLSERIALIZE's
/// coerce_to_target_type ask: the strings.
fn string(ty: &Type) -> bool {
    matches!(*ty, Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME)
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

impl ScalarUDFImpl for XmlFn {
    fn name(&self) -> &str {
        self.syntax.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// As they are: return_field_from_args refuses what Postgres would not coerce.
    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok(types.to_vec())
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        internal_err!("return_field_from_args is used instead")
    }

    /// transformXmlExpr's and transformXmlSerialize's refusals: an argument of a type that does
    /// not coerce to the one taken (42804), a type text does not cast to implicitly (42846).
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let typed = |k: usize| {
            let field = args.arg_fields.get(k)?;
            crate::resolution::typed_arg(field, args.scalar_arguments.get(k).copied().flatten())
        };
        let argument = |what: &str, wanted: &str, ty: &Type, at: usize| {
            let message = format!(
                "argument of {what} must be type {wanted}, not type {}",
                crate::pgcatalog::type_display(ty)
            );
            crate::resolution::refused_at(Refusal::new("42804", message), &args, at)
        };
        let field = match self.syntax {
            // Postgres coerces XMLPARSE's argument to text by assignment, which every type has.
            Syntax::Parse => PgType::Xml.field(self.name(), true),
            Syntax::Serialize => {
                if let Some(ty) = typed(0).filter(|ty| *ty != Type::XML) {
                    return Err(argument("XMLSERIALIZE", "xml", &ty, 6));
                }
                if let Some(to) = typed(3).filter(|ty| !string(ty)) {
                    let message = format!(
                        "cannot cast XMLSERIALIZE result to {}",
                        crate::pgcatalog::type_display(&to)
                    );
                    return Err(crate::resolution::refused_at(
                        Refusal::new("42846", message),
                        &args,
                        4,
                    ));
                }
                Field::new(self.name(), DataType::Utf8, true)
            }
            Syntax::IsDocument => {
                if let Some(ty) = typed(0).filter(|ty| *ty != Type::XML) {
                    return Err(argument("IS DOCUMENT", "xml", &ty, 1));
                }
                Field::new(self.name(), DataType::Boolean, true)
            }
        };
        Ok(Arc::new(field))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = cast(&args.args[0].to_array(args.number_rows)?, &DataType::Utf8)?;
        let texts = input.as_string::<i32>();
        let option = |k: usize| match args.args.get(k) {
            Some(ColumnarValue::Scalar(ScalarValue::Utf8(Some(o)))) if o == "document" => {
                Mode::Document
            }
            _ => Mode::Content,
        };
        // An unknown literal of xml, which xml_in reads as the session's xmloption takes it, as
        // Postgres's parser does: refused at the literal. xmlparse's own refusal has no place.
        let session = crate::datetime::Context::of(&args.config_options).xml();
        let unknown = !crate::pgtypes::is_xml(&args.arg_fields[0]);
        let read = |text: &str| match unknown {
            true => check(text, session).map_err(|e| e.literal(text)),
            false => Ok(()),
        };
        let output: ArrayRef = match self.syntax {
            Syntax::Parse => {
                let mode = option(1);
                let out = (texts.iter())
                    .map(|t| t.map(|t| check(t, mode).map(|()| t)).transpose())
                    .collect::<Result<StringArray, _>>()
                    .map_err(refusal)?;
                Arc::new(out)
            }
            // xmltotext_with_options: the text as it is, once a document's is found one, or with
            // INDENT libxml2's formatting of it.
            Syntax::Serialize => {
                let mode = option(1);
                let indent = matches!(
                    args.args.get(2),
                    Some(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))))
                );
                // transformXmlSerialize coerces the text to the type implicitly: varchar(n) and
                // char(n) refuse a value longer but for spaces, which the cast around then cuts.
                let limit = (args.arg_fields.get(3)).and_then(|f| {
                    let varchar = crate::pgtypes::varchar_len(f).map(|n| (n, "character varying"));
                    let bpchar = || crate::pgtypes::bpchar_len(f).map(|n| (n, "character"));
                    let (n, name) = varchar.or_else(bpchar)?;
                    Some((n?, name))
                });
                let out = (texts.iter())
                    .map(|t| {
                        t.map(|t| {
                            read(t)?;
                            if mode == Mode::Document && !is_document(t) {
                                return Err(Refusal::new("2200L", "not an XML document"));
                            }
                            let out = match indent {
                                true => Cow::Owned(indented(t, mode)),
                                false => Cow::Borrowed(t),
                            };
                            if let Some((n, name)) = limit
                                && out.chars().skip(n as usize).any(|c| c != ' ')
                            {
                                let message = format!("value too long for type {name}({n})");
                                return Err(Refusal::new("22001", message));
                            }
                            Ok(out)
                        })
                        .transpose()
                    })
                    .collect::<Result<StringArray, _>>()
                    .map_err(refusal)?;
                Arc::new(out)
            }
            Syntax::IsDocument => {
                let out = (texts.iter())
                    .map(|t| t.map(|t| read(t).map(|()| is_document(t))).transpose())
                    .collect::<Result<BooleanArray, _>>()
                    .map_err(refusal)?;
                Arc::new(out)
            }
        };
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn detail(text: &str, mode: Mode) -> String {
        let refusal = check(text, mode).expect_err(text);
        refusal.detail.unwrap_or_default()
    }

    #[test]
    fn accepts_what_libxml2_parses() {
        for text in [
            "<a>1</a>",
            "abc",
            "<a/><b/>",
            "",
            "  <a x=\"1\"  y='2'>t</a>  ",
            "<?xml version=\"1.0\"?><a/>",
            "<!DOCTYPE a><a/>",
            "<a>&lt;&#65;&#x42;</a>",
            "<![CDATA[x<y]]>",
            "<!-- c --><a/>",
            "<?pi x?>",
            "<x:b/>",
            "<!DOCTYPE a [<!ENTITY e \"v\">]><a>&e;</a>",
            "<?xml version=\"1.1\"?><a/>",
            "<a>é中</a>",
            "<é/>",
            "<!DOCTYPE a SYSTEM \"x.dtd\"><a/>",
            "<?xml version=\"1.0\"?>",
        ] {
            assert!(check(text, Mode::Content).is_ok(), "{text}");
        }
        for text in [
            "<a/>",
            "<!-- c --><a/>  ",
            "  <a/>",
            "<a/><!-- c --><?p?>  ",
        ] {
            assert!(check(text, Mode::Document).is_ok(), "{text}");
        }
    }

    /// Ten references to a level, nine levels, to an entity of nothing: libxml2 decodes an entity
    /// again at each reference, but an entity whose first check refuses it is emptied, so the
    /// decoding stops near the input's size rather than at 10^9 references.
    #[test]
    fn refuses_an_attribute_of_nothing_expanded_exponentially() {
        let mut dtd = String::from("<!ENTITY a0 \"\">");
        for i in 1..10 {
            let refs = format!("&a{};", i - 1).repeat(10);
            dtd += &format!("<!ENTITY a{i} \"{refs}\">");
        }
        let text = format!("<!DOCTYPE a [{dtd}]><a b=\"&a9;\"/>");
        let detail = detail(&text, Mode::Content);
        assert!(detail.contains(LOOP), "{detail}");
    }

    /// target/p6h6/p150–p152 against Postgres 17.
    #[test]
    fn refuses_as_libxml2_does() {
        let content = [
            (
                "<a>",
                "line 1: Premature end of data in tag a line 1\n<a>\n   ^",
            ),
            (
                "<a></b>",
                "line 1: Opening and ending tag mismatch: a line 1 and b\n<a></b>\n       ^",
            ),
            (
                "<a x=\"1\" x=\"2\"/>",
                "line 1: Attribute x redefined\n<a x=\"1\" x=\"2\"/>\n              ^",
            ),
            ("&foo;", "line 1: Entity 'foo' not defined\n&foo;\n     ^"),
            ("a & b", "line 1: xmlParseEntityRef: no name\na & b\n   ^"),
            ("<1a/>", "line 1: StartTag: invalid element name\n<1a/>\n ^"),
            (
                "<a>]]></a>",
                "line 1: Sequence ']]>' not allowed in content\n<a>]]></a>\n   ^",
            ),
            (
                "x<!DOCTYPE a><a/>",
                "line 1: StartTag: invalid element name\nx<!DOCTYPE a><a/>\n  ^",
            ),
            (
                " <?xml version=\"1.0\"?><a/>",
                "line 1: XML declaration allowed only at the start of the document\n \
                 <?xml version=\"1.0\"?><a/>\n      ^",
            ),
            ("</a>", "line 1: chunk is not well balanced\n</a>\n^"),
            (
                "<a><!-- x -- y --></a>",
                "line 1: Double hyphen within comment: <!-- x \n<a><!-- x -- y --></a>\n          ^",
            ),
            (
                "<a><!-- x",
                "line 1: Comment not terminated\n<a><!-- x\n         ^\n\
                 line 1: Premature end of data in tag a line 1\n<a><!-- x\n         ^",
            ),
            (
                "<a b=1/>",
                "line 1: AttValue: \" or ' expected\n<a b=1/>\n     ^\n\
                 line 1: attributes construct error\n<a b=1/>\n     ^\n\
                 line 1: Couldn't find end of Start Tag a line 1\n<a b=1/>\n     ^",
            ),
            (
                "<a b=\"<\"/>",
                "line 1: Unescaped '<' not allowed in attributes values\n<a b=\"<\"/>\n      ^\n\
                 line 1: attributes construct error\n<a b=\"<\"/>\n      ^\n\
                 line 1: Couldn't find end of Start Tag a line 1\n<a b=\"<\"/>\n      ^\n\
                 line 1: StartTag: invalid element name\n<a b=\"<\"/>\n       ^",
            ),
            (
                "<a b/>",
                "line 1: Specification mandates value for attribute b\n<a b/>\n    ^",
            ),
            (
                "<a>&#0;</a>",
                "line 1: xmlParseCharRef: invalid xmlChar value 0\n<a>&#0;</a>\n       ^",
            ),
            (
                "<?pi",
                "line 1: ParsePI: PI pi space expected\n<?pi\n    ^\n\
                 line 1: ParsePI: PI pi never end ...\n<?pi\n    ^",
            ),
            (
                "<?XML version=\"1.0\"?><a/>",
                "line 1: Invalid PI name\n<?XML version=\"1.0\"?><a/>\n     ^",
            ),
            (
                "<a>\n<b>\n</a>",
                "line 3: Opening and ending tag mismatch: b line 2 and a\n</a>\n    ^\n\
                 line 3: Premature end of data in tag a line 1\n</a>\n    ^",
            ),
            (
                "<a/ >",
                "line 1: error parsing attribute name\n<a/ >\n  ^\n\
                 line 1: attributes construct error\n<a/ >\n  ^\n\
                 line 1: Couldn't find end of Start Tag a line 1\n<a/ >\n  ^",
            ),
            (
                "<!DOCTYPE a [<!ENTITY e \"v\">]><a>&f;</a>",
                "line 1: Entity 'f' not defined\n<!DOCTYPE a [<!ENTITY e \"v\">]><a>&f;</a>\n                                    ^",
            ),
        ];
        for (text, want) in content {
            assert_eq!(detail(text, Mode::Content), want, "{text}");
        }
        let document = [
            ("x", "line 1: Start tag expected, '<' not found\nx\n^"),
            (
                "<a/><b/>",
                "line 1: Extra content at the end of the document\n<a/><b/>\n    ^",
            ),
            (
                "   ",
                "line 1: Start tag expected, '<' not found\n   \n   ^",
            ),
            (
                "<!DOCTYPE a>",
                "line 1: Start tag expected, '<' not found\n<!DOCTYPE a>\n            ^",
            ),
            (
                "<a/>x",
                "line 1: Extra content at the end of the document\n<a/>x\n    ^",
            ),
            (
                "",
                "line 1: switching encoding : no input\n\n^\nline 1: Document is empty\n\n^",
            ),
            (
                "<?xml version=\"1.0\" standalone=\"maybe\"?><a/>",
                "line 1: standalone accepts only 'yes' or 'no'\n\
                 <?xml version=\"1.0\" standalone=\"maybe\"?><a/>\n                                ^\n\
                 line 1: String not closed expecting \" or '\n\
                 <?xml version=\"1.0\" standalone=\"maybe\"?><a/>\n                                ^\n\
                 line 1: parsing XML declaration: '?>' expected\n\
                 <?xml version=\"1.0\" standalone=\"maybe\"?><a/>\n                                ^",
            ),
            (
                "<?xml encoding=\"UTF-8\"?><a/>",
                "line 1: Malformed declaration expecting version\n<?xml encoding=\"UTF-8\"?><a/>\n      ^\n\
                 line 1: Blank needed here\n<?xml encoding=\"UTF-8\"?><a/>\n      ^",
            ),
            (
                "<?xml version=\"1.0\"",
                "line 1: Blank needed here\n<?xml version=\"1.0\"\n                   ^\n\
                 line 1: parsing XML declaration: '?>' expected\n<?xml version=\"1.0\"\n                   ^\n\
                 line 1: Start tag expected, '<' not found\n<?xml version=\"1.0\"\n                   ^",
            ),
        ];
        for (text, want) in document {
            assert_eq!(detail(text, Mode::Document), want, "{text}");
        }
    }

    #[test]
    fn refuses_declarations_as_parse_xml_decl_does() {
        for (text, want) in [
            (
                "<?xml encoding=\"UTF-8\"?><a/>",
                "Malformed declaration: missing version.",
            ),
            (
                "<?xml version=\"1.0\" standalone=\"maybe\"?><a/>",
                "standalone accepts only 'yes' or 'no'.",
            ),
            ("<?xml?>", "Space required."),
        ] {
            let refusal = check(text, Mode::Content).expect_err(text);
            assert_eq!(refusal.detail.as_deref(), Some(want), "{text}");
        }
    }

    #[test]
    fn prints_as_xml_out_does() {
        for (text, want) in [
            ("<?xml version=\"1.0\"?><a/>", "<a/>"),
            (
                "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?><a/>",
                "<?xml version=\"1.0\" standalone=\"yes\"?><a/>",
            ),
            ("<?xml version=\"1.0\"?>\n<a/>", "<a/>"),
            (
                "<?xml version=\"1.0\" standalone=\"no\"?>\n<a/>",
                "<?xml version=\"1.0\" standalone=\"no\"?>\n<a/>",
            ),
            ("<?xml version=\"1.1\"?><a/>", "<?xml version=\"1.1\"?><a/>"),
            ("<?xml version='1.0'?><a/>", "<a/>"),
            ("<?xml version=\"1.0\"  encoding=\"latin1\"  ?><a/>", "<a/>"),
            ("<a/>", "<a/>"),
            (
                "<?xml-stylesheet href=\"x\"?><a/>",
                "<?xml-stylesheet href=\"x\"?><a/>",
            ),
        ] {
            assert_eq!(output(text), want, "{text}");
        }
    }

    #[test]
    fn tells_documents() {
        assert!(is_document("<a/>"));
        assert!(!is_document("x"));
        assert!(!is_document("<a/><b/>"));
    }
}
