//! COPY FROM STDIN and COPY TO STDOUT in Postgres's text, CSV and binary formats (D21).
//!
//! COPY FROM decodes the client's data into batches an INSERT plan reads (server.rs), so the rows
//! reach the leaves the way an INSERT's do. Text and CSV fields stay strings until that plan casts
//! them to the column types: a value means in COPY what the same string literal means in an INSERT.
//! COPY TO encodes a query's rows one CopyData message each, as Postgres sends them.

use std::sync::{Arc, Mutex};

use anyhow::{Result, bail, ensure};
use arrow_pg::encoder::{Encoder, encode_value};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, BooleanBuilder, RecordBatch, StringArray, StringBuilder,
};
use datafusion::arrow::compute::{filter_record_batch, nullif};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::sql::sqlparser::ast::{CopyLegacyOption, CopyOption};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::{Token, TokenWithSpan, Whitespace, Word};
use futures::stream;
use pgwire::api::results::{FieldInfo, to_sql_binary};
use pgwire::error::PgWireResult;
use pgwire::types::ToSqlText;
use tokio::sync::mpsc;
use tokio_postgres::types::{IsNull, ToSql};

use crate::conversion::{Client, Conversion, invalid_utf8};
use crate::server::{Point, Refusal};
use crate::types::{Column, Element, PgType, column_from_binary};

/// A batch handed to the INSERT plan holds at most this many rows or bytes of text: little next to
/// the 16 MiB an INSERT buffers before writing (table.rs), enough to keep the casts cheap.
const BATCH_ROWS: usize = 8192;
const BATCH_BYTES: usize = 4 << 20;

/// Binary COPY's signature; the flags and header extension length follow it.
const SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    Text,
    Csv,
    Binary,
}

#[derive(Clone, Debug)]
pub struct Options {
    pub format: Format,
    delimiter: u8,
    null: String,
    header: Header,
    quote: u8,
    escape: u8,
    /// ON_ERROR ignore: rows with a value that does not convert to its column's type are skipped.
    ignore_errors: bool,
    /// LOG_VERBOSITY verbose: a NOTICE for each row skipped.
    verbose: bool,
    /// FREEZE, which the COPY's transaction must allow (server.rs); it changes nothing else.
    pub freeze: bool,
    /// DEFAULT: a field whose text is this stands for its column's default.
    default: Option<String>,
    force_quote: Option<Force>,
    force_not_null: Option<Force>,
    force_null: Option<Force>,
    /// The COPY's columns FORCE_QUOTE, FORCE_NOT_NULL and FORCE_NULL name, once `resolve` read
    /// their names; empty before.
    quoted: Vec<bool>,
    not_null: Vec<bool>,
    nulled: Vec<bool>,
    /// ENCODING: Postgres's name of the data's, when not the database's (UTF8).
    encoding: Option<&'static str>,
    /// The session's client_encoding, which binary values' text is in (textsend, textrecv),
    /// whatever ENCODING says.
    client: Client,
    to: bool,
}

/// HEADER: none, a line skipped (COPY FROM) or written (COPY TO), or (MATCH) a line whose fields
/// must be the COPY's column names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Header {
    No,
    Yes,
    Match,
}

/// An option of a COPY statement as Postgres's grammar hands it to ProcessCopyOptions (a DefElem):
/// its name, its argument, and where it is written. sqlparser knows neither the generic option
/// list of Postgres 9.0 on nor the whole of the older syntax, so `carry_options` reads both.
#[derive(Clone, Debug, PartialEq)]
struct Def {
    name: String,
    arg: Arg,
    at: (u64, u64),
}

#[derive(Clone, Debug, PartialEq)]
enum Arg {
    None,
    /// A word, lowercased unless quoted, or a string: Postgres's String node.
    Text(String),
    Integer(i32),
    /// A number with a point or an exponent, or too wide for an integer: as written.
    Float(String),
    /// The older syntax's FREEZE, HEADER and CSV options.
    Bool(bool),
    Star,
    List(Vec<String>),
}

/// What `carry_options` names the option list with: the identifier of a FORCE_NULL, prefixed
/// with a word and a space, which no unquoted identifier holds, and taken unquoted only (as ddl.rs
/// marks CREATE REFERENCE TABLE). The rest is the options as JSON, `[name, line, column, kind,
/// value]` each; a syntax error is an option without a name.
const CARRIED: &str = "strata ";

/// A mistake in the option list's syntax: the token it is at (None: the end), and where.
struct Syntax(Option<String>, (u64, u64));

/// The option list's tokens, whitespace left out.
struct OptionTokens<'a> {
    tokens: Vec<&'a TokenWithSpan>,
    i: usize,
    /// Where the statement ends, for a syntax error at the end of the input.
    end: (u64, u64),
}

impl OptionTokens<'_> {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.i).map(|t| &t.token)
    }

    fn at(&self) -> (u64, u64) {
        self.tokens
            .get(self.i)
            .map_or(self.end, |t| (t.span.start.line, t.span.start.column))
    }

    fn error<T>(&self) -> Result<T, Syntax> {
        Err(Syntax(self.peek().map(Token::to_string), self.at()))
    }

    /// An unquoted word, its text lowercased.
    fn keyword(&self) -> Option<String> {
        match self.peek() {
            Some(Token::Word(w)) if w.quote_style.is_none() => Some(w.value.to_ascii_lowercase()),
            _ => None,
        }
    }

    fn eat(&mut self, keyword: &str) -> bool {
        let found = self.keyword().as_deref() == Some(keyword);
        self.i += usize::from(found);
        found
    }

    fn expect(&mut self, token: &Token) -> Result<(), Syntax> {
        if self.peek() != Some(token) {
            return self.error();
        }
        self.i += 1;
        Ok(())
    }

    /// An identifier, lowercased unless quoted, as Postgres's lexer reads it.
    fn name(&mut self) -> Result<String, Syntax> {
        let Some(Token::Word(w)) = self.peek() else {
            return self.error();
        };
        let name = match w.quote_style {
            Some(_) => w.value.clone(),
            None => w.value.to_ascii_lowercase(),
        };
        self.i += 1;
        Ok(name)
    }

    /// A string constant.
    fn string(&mut self) -> Result<String, Syntax> {
        let value = match self.peek() {
            Some(Token::SingleQuotedString(s) | Token::EscapedStringLiteral(s)) => s.clone(),
            _ => return self.error(),
        };
        self.i += 1;
        Ok(value)
    }

    /// A word or a string: opt_boolean_or_string.
    fn text(&mut self) -> Result<String, Syntax> {
        match self.peek() {
            Some(Token::Word(_)) => self.name(),
            _ => self.string(),
        }
    }

    /// A list of column names, or `*`, of the older syntax's FORCE options.
    fn columns(&mut self) -> Result<Arg, Syntax> {
        if self.peek() == Some(&Token::Mul) {
            self.i += 1;
            return Ok(Arg::Star);
        }
        let mut names = vec![self.name()?];
        while self.peek() == Some(&Token::Comma) {
            self.i += 1;
            names.push(self.name()?);
        }
        Ok(Arg::List(names))
    }

    /// The argument of a generic option: copy_generic_opt_arg.
    fn argument(&mut self) -> Result<Arg, Syntax> {
        let sign = match self.peek() {
            Some(Token::Plus) => "",
            Some(Token::Minus) => "-",
            _ => "+",
        };
        if sign != "+" {
            self.i += 1;
            if !matches!(self.peek(), Some(Token::Number(..))) {
                return self.error();
            }
        }
        let arg = match self.peek() {
            None | Some(Token::Comma | Token::RParen) => return Ok(Arg::None),
            Some(Token::Mul) => Arg::Star,
            Some(Token::Number(n, _)) => {
                let n = format!("{}{n}", sign.trim_start_matches('+'));
                match n.parse::<i32>() {
                    Ok(i) => Arg::Integer(i),
                    Err(_) => Arg::Float(n),
                }
            }
            Some(Token::LParen) => {
                self.i += 1;
                let mut items = vec![self.text()?];
                while self.peek() == Some(&Token::Comma) {
                    self.i += 1;
                    items.push(self.text()?);
                }
                self.expect(&Token::RParen)?;
                return Ok(Arg::List(items));
            }
            Some(_) => return self.text().map(Arg::Text),
        };
        self.i += 1;
        Ok(arg)
    }

    /// The options after the COPY's file: the parenthesized list, or the older syntax's.
    fn options(&mut self) -> Result<Vec<Def>, Syntax> {
        let mut defs = Vec::new();
        let at = self.at();
        // copy_delimiter, before WITH.
        if self.eat("using") && self.keyword().as_deref() != Some("delimiters") {
            return self.error();
        }
        if self.eat("delimiters") {
            let arg = Arg::Text(self.string()?);
            defs.push(Def {
                name: "delimiter".to_owned(),
                arg,
                at,
            });
        }
        self.eat("with");
        if self.peek() == Some(&Token::LParen) {
            self.i += 1;
            loop {
                let at = self.at();
                let name = self.name()?;
                let arg = self.argument()?;
                defs.push(Def { name, arg, at });
                match self.peek() {
                    Some(Token::Comma) => self.i += 1,
                    _ => break,
                }
            }
            self.expect(&Token::RParen)?;
            if self.peek().is_some() {
                return self.error();
            }
            return Ok(defs);
        }
        while self.peek().is_some() {
            let at = self.at();
            let Some(keyword) = self.keyword() else {
                return self.error();
            };
            self.i += 1;
            let (name, arg) = match keyword.as_str() {
                "binary" => ("format", Arg::Text("binary".to_owned())),
                "csv" => ("format", Arg::Text("csv".to_owned())),
                "freeze" => ("freeze", Arg::Bool(true)),
                "header" => ("header", Arg::Bool(true)),
                "delimiter" | "null" | "quote" | "escape" => {
                    self.eat("as");
                    let name = match keyword.as_str() {
                        "delimiter" => "delimiter",
                        "null" => "null",
                        "quote" => "quote",
                        _ => "escape",
                    };
                    (name, Arg::Text(self.string()?))
                }
                "encoding" => ("encoding", Arg::Text(self.string()?)),
                "force" if self.eat("quote") => ("force_quote", self.columns()?),
                "force" if self.eat("not") => {
                    if !self.eat("null") {
                        return self.error();
                    }
                    ("force_not_null", self.columns()?)
                }
                "force" if self.eat("null") => ("force_null", self.columns()?),
                _ => {
                    self.i -= 1;
                    return self.error();
                }
            };
            defs.push(Def {
                name: name.to_owned(),
                arg,
                at,
            });
        }
        Ok(defs)
    }
}

fn to_json(defs: &[Def]) -> String {
    use serde_json::{Value, json};
    let defs = defs.iter().map(|d| {
        let (kind, value) = match &d.arg {
            Arg::None => ("none", Value::Null),
            Arg::Text(s) => ("text", json!(s)),
            Arg::Integer(i) => ("integer", json!(i)),
            Arg::Float(s) => ("float", json!(s)),
            Arg::Bool(b) => ("bool", json!(b)),
            Arg::Star => ("star", Value::Null),
            Arg::List(l) => ("list", json!(l)),
        };
        json!([d.name, d.at.0, d.at.1, kind, value])
    });
    Value::Array(defs.collect()).to_string()
}

fn from_json(text: &str) -> Option<Vec<Def>> {
    let defs: serde_json::Value = serde_json::from_str(text).ok()?;
    let def = |d: &serde_json::Value| {
        let text = |v: &serde_json::Value| v.as_str().map(str::to_owned);
        let arg = match d[3].as_str()? {
            "none" => Arg::None,
            "text" => Arg::Text(text(&d[4])?),
            "integer" => Arg::Integer(i32::try_from(d[4].as_i64()?).ok()?),
            "float" => Arg::Float(text(&d[4])?),
            "bool" => Arg::Bool(d[4].as_bool()?),
            "star" => Arg::Star,
            "list" => Arg::List(d[4].as_array()?.iter().map(text).collect::<Option<_>>()?),
            _ => return None,
        };
        Some(Def {
            name: text(&d[0])?,
            arg,
            at: (d[1].as_u64()?, d[2].as_u64()?),
        })
    };
    defs.as_array()?.iter().map(def).collect()
}

/// Rewrites the options of the COPY statement whose first token is `tokens[start]`, in either
/// syntax, as `(FORCE_NULL (<CARRIED><options as JSON>))`, which sqlparser parses and
/// `Options::new` reads back. They are what follows the STDIN, STDOUT or file the COPY reads or
/// writes, so a column of an option's name in a COPY's query is left alone.
pub fn carry_options(tokens: &mut Vec<TokenWithSpan>, start: usize) {
    let solid = |tokens: &[TokenWithSpan], from: usize| {
        (from..tokens.len()).find(|&j| !matches!(tokens[j].token, Token::Whitespace(_)))
    };
    let word = |t: &Token, text: &str| matches!(t, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(text));
    // The FROM or TO at depth 0, then the target.
    let mut depth = 0usize;
    let mut i = start;
    let mut target = None;
    while i < tokens.len() {
        match &tokens[i].token {
            Token::LParen => depth += 1,
            Token::RParen => depth = depth.saturating_sub(1),
            Token::SemiColon if depth == 0 => return,
            t if depth == 0 && (word(t, "from") || word(t, "to")) => {
                target = solid(tokens, i + 1);
                break;
            }
            _ => {}
        }
        i += 1;
    }
    let Some(mut at) = target else { return };
    if word(&tokens[at].token, "program") {
        let Some(next) = solid(tokens, at + 1) else {
            return;
        };
        at = next;
    }
    let from = at + 1;
    let end = (from..tokens.len())
        .find(|&j| tokens[j].token == Token::SemiColon)
        .unwrap_or(tokens.len());
    let mut list = OptionTokens {
        tokens: tokens[from..end]
            .iter()
            .filter(|t| !matches!(t.token, Token::Whitespace(_)))
            .collect(),
        i: 0,
        end: {
            let last = tokens[..end].last().map_or(tokens[at].span, |t| t.span);
            (last.end.line, last.end.column)
        },
    };
    if list.tokens.is_empty() {
        return;
    }
    let defs = list.options().unwrap_or_else(|Syntax(near, at)| {
        vec![Def {
            name: String::new(),
            arg: near.map_or(Arg::None, Arg::Text),
            at,
        }]
    });
    let span = tokens[at].span;
    let carried = Word {
        value: format!("{CARRIED}{}", to_json(&defs)),
        quote_style: None,
        keyword: Keyword::NoKeyword,
    };
    let force_null = Word {
        value: "FORCE_NULL".to_owned(),
        quote_style: None,
        keyword: Keyword::FORCE_NULL,
    };
    tokens.splice(
        from..end,
        [
            Token::Whitespace(Whitespace::Space),
            Token::LParen,
            Token::Word(force_null),
            Token::LParen,
            Token::Word(carried),
            Token::RParen,
            Token::RParen,
        ]
        .map(|token| TokenWithSpan { token, span }),
    );
}

/// The options `carry_options` carried, all there are.
fn carried(options: &[CopyOption], legacy: &[CopyLegacyOption]) -> Result<Vec<Def>> {
    ensure!(legacy.is_empty(), "COPY's options were not carried");
    match options {
        [] => Ok(Vec::new()),
        [CopyOption::ForceNull(columns)]
            if columns.len() == 1
                && columns[0].quote_style.is_none()
                && columns[0].value.starts_with(CARRIED) =>
        {
            from_json(&columns[0].value[CARRIED.len()..])
                .ok_or_else(|| anyhow::anyhow!("COPY's options were not carried"))
        }
        _ => bail!("COPY's options were not carried"),
    }
}

/// An option's argument as a string, as Postgres's defGetString reads it.
fn def_string(def: &Def) -> Result<String> {
    Ok(match &def.arg {
        Arg::None => bail!(Refusal::new(
            "42601",
            format!("{} requires a parameter", def.name)
        )),
        Arg::Text(s) | Arg::Float(s) => s.clone(),
        Arg::Integer(i) => i.to_string(),
        Arg::Bool(b) => b.to_string(),
        Arg::Star => "*".to_owned(),
        Arg::List(names) => names.join("."),
    })
}

/// Postgres's defGetBoolean, and with `matched`, defGetCopyHeaderChoice's `match`: `Some(None)`.
fn def_boolean(def: &Def, matched: bool) -> Result<Option<Option<bool>>> {
    let value = match &def.arg {
        Arg::None => Some(true),
        Arg::Bool(b) => Some(*b),
        Arg::Integer(0) => Some(false),
        Arg::Integer(1) => Some(true),
        Arg::Integer(_) => None,
        _ => match def_string(def)?.to_ascii_lowercase().as_str() {
            "true" | "on" => Some(true),
            "false" | "off" => Some(false),
            "match" if matched => return Ok(Some(None)),
            _ => None,
        },
    };
    Ok(value.map(Some))
}

/// Postgres's encoding of `name`, as pg_char_to_encoding finds it: by its alphanumerics,
/// lowercased (clean_encoding_name), among pg_encname_tbl's names (checked on Postgres 17).
pub(crate) fn encoding(name: &str) -> Option<&'static str> {
    let clean: String = name
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|c| c.to_ascii_lowercase())
        .collect();
    Some(match clean.as_str() {
        "abc" | "tcvn" | "tcvn5712" | "vscii" | "win1258" | "windows1258" => "WIN1258",
        "alt" | "win866" | "windows866" => "WIN866",
        "big5" | "win950" | "windows950" => "BIG5",
        "euccn" => "EUC_CN",
        "eucjis2004" => "EUC_JIS_2004",
        "eucjp" => "EUC_JP",
        "euckr" => "EUC_KR",
        "euctw" => "EUC_TW",
        "gb18030" => "GB18030",
        "gbk" | "win936" | "windows936" => "GBK",
        "iso88591" | "latin1" => "LATIN1",
        "iso88592" | "latin2" => "LATIN2",
        "iso88593" | "latin3" => "LATIN3",
        "iso88594" | "latin4" => "LATIN4",
        "iso88599" | "latin5" => "LATIN5",
        "iso885910" | "latin6" => "LATIN6",
        "iso885913" | "latin7" => "LATIN7",
        "iso885914" | "latin8" => "LATIN8",
        "iso885915" | "latin9" => "LATIN9",
        "iso885916" | "latin10" => "LATIN10",
        "iso88595" => "ISO_8859_5",
        "iso88596" => "ISO_8859_6",
        "iso88597" => "ISO_8859_7",
        "iso88598" => "ISO_8859_8",
        "johab" => "JOHAB",
        "koi8" | "koi8r" => "KOI8R",
        "koi8u" => "KOI8U",
        "mskanji" | "shiftjis" | "sjis" | "win932" | "windows932" => "SJIS",
        "muleinternal" => "MULE_INTERNAL",
        "shiftjis2004" => "SHIFT_JIS_2004",
        "sqlascii" => "SQL_ASCII",
        "uhc" | "win949" | "windows949" => "UHC",
        "unicode" | "utf8" => "UTF8",
        "win" | "win1251" | "windows1251" => "WIN1251",
        "win1250" | "windows1250" => "WIN1250",
        "win1252" | "windows1252" => "WIN1252",
        "win1253" | "windows1253" => "WIN1253",
        "win1254" | "windows1254" => "WIN1254",
        "win1255" | "windows1255" => "WIN1255",
        "win1256" | "windows1256" => "WIN1256",
        "win1257" | "windows1257" => "WIN1257",
        "win874" | "windows874" => "WIN874",
        _ => return None,
    })
}

/// FORCE_QUOTE, FORCE_NOT_NULL and FORCE_NULL: every column (`*`), or those named.
#[derive(Clone, Debug)]
enum Force {
    All,
    Columns(Vec<String>),
}

impl Options {
    /// The options of a COPY statement, which `carry_options` carried, checked as Postgres's
    /// ProcessCopyOptions checks them, in its order. `to`: COPY TO. `client`: the session's
    /// client_encoding, the data's encoding without ENCODING, as in Postgres.
    pub fn new(
        options: &[CopyOption],
        legacy: &[CopyLegacyOption],
        to: bool,
        client: Client,
    ) -> Result<Self> {
        let from = !to;
        let mut format = None;
        let mut freeze = None;
        let mut delimiter = None;
        let mut null = None;
        let mut default = None;
        let mut header = None;
        let mut quote = None;
        let mut escape = None;
        let mut force_quote = None;
        let mut force_not_null = None;
        let mut force_null = None;
        let mut encoding_name = None;
        let mut on_error = None;
        let mut verbosity = None;
        for def in carried(options, legacy)? {
            let at = |refusal: Refusal| refusal.at(def.at, Point::At);
            let invalid = |message: String| at(Refusal::new("22023", message));
            macro_rules! once {
                ($slot:ident) => {
                    ensure!(
                        $slot.is_none(),
                        at(Refusal::new("42601", "conflicting or redundant options"))
                    )
                };
            }
            match def.name.as_str() {
                "" => bail!(at(Refusal::new(
                    "42601",
                    match &def.arg {
                        Arg::Text(near) => format!("syntax error at or near \"{near}\""),
                        _ => "syntax error at end of input".to_owned(),
                    }
                ))),
                "format" => {
                    once!(format);
                    let name = def_string(&def)?;
                    format = Some(match name.as_str() {
                        "text" => Format::Text,
                        "csv" => Format::Csv,
                        "binary" => Format::Binary,
                        _ => bail!(invalid(format!("COPY format \"{name}\" not recognized"))),
                    });
                }
                "freeze" => {
                    once!(freeze);
                    let value = def_boolean(&def, false)?.flatten().ok_or_else(|| {
                        Refusal::new("42601", format!("{} requires a Boolean value", def.name))
                    })?;
                    freeze = Some(value);
                }
                "delimiter" => {
                    once!(delimiter);
                    delimiter = Some(def_string(&def)?);
                }
                "null" => {
                    once!(null);
                    null = Some(def_string(&def)?);
                }
                "default" => {
                    once!(default);
                    default = Some(def_string(&def)?);
                }
                "header" => {
                    once!(header);
                    let value = def_boolean(&def, true)?.ok_or_else(|| {
                        Refusal::new(
                            "42601",
                            format!("{} requires a Boolean value or \"match\"", def.name),
                        )
                    })?;
                    header = Some(match value {
                        Some(true) => Header::Yes,
                        Some(false) => Header::No,
                        None if to => bail!(Refusal::unsupported(format!(
                            "cannot use \"{}\" with HEADER in COPY TO",
                            def_string(&def)?
                        ))),
                        None => Header::Match,
                    });
                }
                "quote" => {
                    once!(quote);
                    quote = Some(def_string(&def)?);
                }
                "escape" => {
                    once!(escape);
                    escape = Some(def_string(&def)?);
                }
                "force_quote" | "force_not_null" | "force_null" => {
                    let slot = match def.name.as_str() {
                        "force_quote" => &mut force_quote,
                        "force_not_null" => &mut force_not_null,
                        _ => &mut force_null,
                    };
                    once!(slot);
                    *slot = Some(match &def.arg {
                        Arg::Star => Force::All,
                        Arg::List(names) => Force::Columns(names.clone()),
                        _ => bail!(invalid(format!(
                            "argument to option \"{}\" must be a list of column names",
                            def.name
                        ))),
                    });
                }
                "encoding" => {
                    once!(encoding_name);
                    let name = encoding(&def_string(&def)?).ok_or_else(|| {
                        invalid(format!(
                            "argument to option \"{}\" must be a valid encoding name",
                            def.name
                        ))
                    })?;
                    encoding_name = Some(name);
                }
                "on_error" => {
                    once!(on_error);
                    ensure!(
                        from,
                        invalid("COPY ON_ERROR cannot be used with COPY TO".to_owned())
                    );
                    let value = def_string(&def)?;
                    on_error = Some(match value.to_ascii_lowercase().as_str() {
                        "stop" => false,
                        "ignore" => true,
                        _ => bail!(invalid(format!("COPY ON_ERROR \"{value}\" not recognized"))),
                    });
                }
                "log_verbosity" => {
                    once!(verbosity);
                    let value = def_string(&def)?;
                    verbosity = Some(match value.to_ascii_lowercase().as_str() {
                        "default" => false,
                        "verbose" => true,
                        _ => bail!(invalid(format!(
                            "COPY LOG_VERBOSITY \"{value}\" not recognized"
                        ))),
                    });
                }
                name => bail!(at(Refusal::new(
                    "42601",
                    format!("option \"{name}\" not recognized")
                ))),
            }
        }

        let format = format.unwrap_or(Format::Text);
        let binary = format == Format::Binary;
        let csv = format == Format::Csv;
        let ignore_errors = on_error.unwrap_or(false);
        let in_binary =
            |name: &str| Refusal::new("42601", format!("cannot specify {name} in BINARY mode"));
        ensure!(!(binary && delimiter.is_some()), in_binary("DELIMITER"));
        ensure!(!(binary && null.is_some()), in_binary("NULL"));
        ensure!(!(binary && default.is_some()), in_binary("DEFAULT"));
        ensure!(
            !(binary && ignore_errors),
            Refusal::new("42601", "only ON_ERROR STOP is allowed in BINARY mode")
        );
        let delimiter = delimiter.unwrap_or_else(|| if csv { "," } else { "\t" }.to_owned());
        let null = null.unwrap_or_else(|| if csv { "" } else { "\\N" }.to_owned());
        let (quote, escape) = match csv {
            true => {
                let quote = quote.unwrap_or_else(|| "\"".to_owned());
                let escape = escape.unwrap_or_else(|| quote.clone());
                (Some(quote), Some(escape))
            }
            false => (quote, escape),
        };
        let invalid = |message: &str| Refusal::new("22023", message.to_owned());
        ensure!(
            delimiter.len() == 1,
            Refusal::unsupported("COPY delimiter must be a single one-byte character")
        );
        let delimiter = delimiter.as_bytes()[0];
        ensure!(
            !matches!(delimiter, b'\n' | b'\r'),
            invalid("COPY delimiter cannot be newline or carriage return")
        );
        ensure!(
            !null.contains(['\n', '\r']),
            invalid("COPY null representation cannot use newline or carriage return")
        );
        ensure!(
            !default.as_ref().is_some_and(|d| d.contains(['\n', '\r'])),
            invalid("COPY default representation cannot use newline or carriage return")
        );
        // In text format, a backslash followed by these means something else.
        ensure!(
            csv || !b"\\.abcdefghijklmnopqrstuvwxyz0123456789".contains(&delimiter),
            invalid(&format!(
                "COPY delimiter cannot be \"{}\"",
                delimiter as char
            ))
        );
        ensure!(
            !(binary && header.is_some_and(|h| h != Header::No)),
            Refusal::unsupported("cannot specify HEADER in BINARY mode")
        );
        let csv_only = |name: &str| Refusal::unsupported(format!("COPY {name} requires CSV mode"));
        ensure!(csv || quote.is_none(), csv_only("QUOTE"));
        let quote = match quote {
            Some(q) => {
                ensure!(
                    q.len() == 1,
                    Refusal::unsupported("COPY quote must be a single one-byte character")
                );
                q.as_bytes()[0]
            }
            None => b'"',
        };
        ensure!(
            !(csv && delimiter == quote),
            invalid("COPY delimiter and quote must be different")
        );
        ensure!(csv || escape.is_none(), csv_only("ESCAPE"));
        let escape = match escape {
            Some(e) => {
                ensure!(
                    e.len() == 1,
                    Refusal::unsupported("COPY escape must be a single one-byte character")
                );
                e.as_bytes()[0]
            }
            None => quote,
        };
        let not_with = |name: &str, code: &'static str| {
            Refusal::new(
                code,
                format!(
                    "COPY {name} cannot be used with COPY {}",
                    if to { "TO" } else { "FROM" }
                ),
            )
        };
        ensure!(csv || force_quote.is_none(), csv_only("FORCE_QUOTE"));
        ensure!(
            to || force_quote.is_none(),
            not_with("FORCE_QUOTE", "0A000")
        );
        ensure!(csv || force_not_null.is_none(), csv_only("FORCE_NOT_NULL"));
        ensure!(
            from || force_not_null.is_none(),
            not_with("FORCE_NOT_NULL", "22023")
        );
        ensure!(csv || force_null.is_none(), csv_only("FORCE_NULL"));
        ensure!(
            from || force_null.is_none(),
            not_with("FORCE_NULL", "22023")
        );
        ensure!(
            !null.as_bytes().contains(&delimiter),
            invalid("COPY delimiter character must not appear in the NULL specification")
        );
        ensure!(
            !(csv && null.as_bytes().contains(&quote)),
            invalid("CSV quote character must not appear in the NULL specification")
        );
        let freeze = freeze.unwrap_or(false);
        ensure!(from || !freeze, not_with("FREEZE", "22023"));
        if let Some(default) = &default {
            ensure!(from, not_with("DEFAULT", "0A000"));
            ensure!(
                !default.as_bytes().contains(&delimiter),
                Refusal::unsupported(
                    "COPY delimiter character must not appear in the DEFAULT specification"
                )
            );
            ensure!(
                !(csv && default.as_bytes().contains(&quote)),
                Refusal::unsupported(
                    "CSV quote character must not appear in the DEFAULT specification"
                )
            );
            ensure!(
                *default != null,
                Refusal::unsupported(
                    "NULL specification and DEFAULT specification cannot be the same"
                )
            );
        }
        Ok(Self {
            format,
            delimiter,
            null,
            header: header.unwrap_or(Header::No),
            quote,
            escape,
            ignore_errors,
            verbose: verbosity.unwrap_or(false),
            freeze,
            default,
            force_quote,
            force_not_null,
            force_null,
            quoted: Vec::new(),
            not_null: Vec::new(),
            nulled: Vec::new(),
            encoding: Some(encoding_name.unwrap_or(client.name())).filter(|&e| e != "UTF8"),
            client,
            to,
        })
    }

    /// ENCODING's conversion: None for UTF-8, and for SQL_ASCII, whose bytes Postgres takes as
    /// they are.
    fn conversion(&self) -> Option<Conversion> {
        Conversion::of(self.encoding?)
    }

    /// Reads the names FORCE_QUOTE, FORCE_NOT_NULL and FORCE_NULL give, as Postgres's
    /// CopyGetAttnums and BeginCopyFrom/BeginCopyTo read them: each a column of `columns`, the
    /// relation's (with whether it is generated) or a query's, of the name as written, given
    /// once, and among the COPY's, `copied`. `relation`: the table's name, which Postgres's
    /// message names; None for a query.
    pub fn resolve(
        &mut self,
        columns: &[(&str, bool)],
        relation: Option<&str>,
        copied: &[usize],
    ) -> Result<()> {
        let forced = |force: &Option<Force>, option: &str| -> Result<Vec<bool>> {
            let mut flags = vec![false; copied.len()];
            let names = match force {
                None => return Ok(flags),
                Some(Force::All) => return Ok(vec![true; copied.len()]),
                Some(Force::Columns(names)) => names,
            };
            let mut seen = Vec::with_capacity(names.len());
            for name in names {
                let Some(a) = columns.iter().position(|(c, _)| c == name) else {
                    bail!(Refusal::new(
                        "42703",
                        match relation {
                            Some(r) =>
                                format!("column \"{name}\" of relation \"{r}\" does not exist"),
                            None => format!("column \"{name}\" does not exist"),
                        }
                    ));
                };
                ensure!(
                    !columns[a].1,
                    Refusal::new("42P10", format!("column \"{name}\" is a generated column"))
                        .detail("Generated columns cannot be used in COPY.")
                );
                ensure!(
                    !seen.contains(&a),
                    Refusal::new(
                        "42701",
                        format!("column \"{name}\" specified more than once")
                    )
                );
                seen.push(a);
            }
            for a in seen {
                let Some(k) = copied.iter().position(|&c| c == a) else {
                    bail!(Refusal::new(
                        "42P10",
                        format!(
                            "{option} column \"{}\" not referenced by COPY",
                            columns[a].0
                        )
                    ));
                };
                flags[k] = true;
            }
            Ok(flags)
        };
        self.quoted = forced(&self.force_quote, "FORCE_QUOTE")?;
        self.not_null = forced(&self.force_not_null, "FORCE_NOT_NULL")?;
        self.nulled = forced(&self.force_null, "FORCE_NULL")?;
        // Then, as Postgres, the conversion the data needs: SQL_ASCII's is none, the other
        // encodings but MULE_INTERNAL have one (Conversion::of).
        if let Some(name @ "MULE_INTERNAL") = self.encoding {
            let (from, to) = if self.to {
                ("UTF8", name)
            } else {
                (name, "UTF8")
            };
            bail!(Refusal::new(
                "42883",
                format!(
                    "default conversion function for encoding \"{from}\" to \"{to}\" does not \
                     exist"
                )
            ));
        }
        Ok(())
    }

    /// The format code of CopyInResponse and CopyOutResponse.
    pub fn code(&self) -> i8 {
        i8::from(self.format == Format::Binary)
    }
}

const MISMATCH: &str = "end-of-copy marker does not match previous newline style";
const CORRUPT: &str = "end-of-copy marker corrupt";

fn bad_format(message: impl Into<String>) -> Refusal {
    Refusal::new("22P04", message)
}

/// The line ends of text and CSV data: those of the first line, which every line must have, as
/// Postgres's CopyReadLineText reads them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Eol {
    Unknown,
    Nl,
    Cr,
    CrNl,
}

/// A line the scan found at the front of the input: its data up to `end`, the next line from
/// `next`; `marker`: the end-of-data marker came after the data (none when `end` is 0).
struct Line {
    end: usize,
    next: usize,
    marker: bool,
}

/// The byte after the one the scan reads: there, past the end of the data, or not come yet.
enum Ahead {
    Byte(u8),
    End,
    More,
}

/// How many bytes `bytes` starts with that are UTF-8 as Postgres verifies it (pg_utf8_verifystr,
/// which takes no NUL), and whether what follows is certainly not UTF-8 rather than a character
/// whose rest has not come.
fn utf8_prefix(bytes: &[u8]) -> (usize, bool) {
    let (valid, bad) = match std::str::from_utf8(bytes) {
        Ok(_) => (bytes.len(), false),
        Err(e) => (e.valid_up_to(), e.error_len().is_some()),
    };
    match bytes[..valid].iter().position(|&b| b == 0) {
        Some(nul) => (nul, true),
        None => (valid, bad),
    }
}

/// `e` with `line` after its CONTEXT, as Postgres's error callback for COPY adds it to the
/// error of an input function. The rest as the client would get it, but for the place of a
/// literal: the value is not in the statement.
fn within(e: anyhow::Error, line: String) -> anyhow::Error {
    let info = crate::server::error_info(&e);
    let code = e
        .chain()
        .find_map(crate::server::sqlstate)
        .unwrap_or("XX000");
    let mut refusal = Refusal::new(code, info.message);
    if let Some(detail) = info.detail {
        refusal = refusal.detail(detail);
    }
    if let Some(hint) = info.hint {
        refusal = refusal.hint(hint);
    }
    if let Some(context) = info.where_context {
        refusal = refusal.context(|| context);
    }
    refusal.within(line).into()
}

/// bit_in's length of the bits `text` stands for, which it checks against bit(n) and varbit(n)
/// before it reads them: a hex digit's four.
fn bit_length(text: &str) -> usize {
    match text.as_bytes().first() {
        Some(b'x' | b'X') => (text.len() - 1) * 4,
        Some(b'b' | b'B') => text.len() - 1,
        _ => text.len(),
    }
}

/// What the leaves' input function refuses of a COPY's `value` of type `ty`, which strata leaves
/// to them in INSERTs: a varchar(n) or char(n) longer than n but for spaces (which they cut), a
/// bit(n) of another length, a varbit(n) longer than n, a jsonb that is not JSON.
pub(crate) fn input_refusal(ty: PgType, value: &str) -> Option<Refusal> {
    match ty {
        PgType::Varchar { len: Some(n) } | PgType::Bpchar { len: Some(n) } => {
            let past = value.char_indices().nth(n as usize)?.0;
            if value[past..].bytes().all(|b| b == b' ') {
                return None;
            }
            let name = match ty {
                PgType::Varchar { .. } => "character varying",
                _ => "character",
            };
            Some(Refusal::new(
                "22001",
                format!("value too long for type {name}({n})"),
            ))
        }
        PgType::Bit { len: Some(n) } if bit_length(value) != n as usize => Some(Refusal::new(
            "22026",
            format!(
                "bit string length {} does not match type bit({n})",
                bit_length(value)
            ),
        )),
        PgType::Varbit { len: Some(n) } if bit_length(value) > n as usize => Some(Refusal::new(
            "22001",
            format!("bit string too long for type bit varying({n})"),
        )),
        PgType::Jsonb => crate::jsonb::Jsonb::parse(value).err(),
        _ => None,
    }
}

/// `values`, a column of type `ty` as text (or bit_out's text), refused as `input_refusal` refuses
/// them; with `safe`, those NULL.
fn checked(ty: PgType, values: ArrayRef, safe: bool) -> Result<ArrayRef> {
    if !matches!(
        ty,
        PgType::Varchar { len: Some(_) }
            | PgType::Bpchar { len: Some(_) }
            | PgType::Bit { len: Some(_) }
            | PgType::Varbit { len: Some(_) }
            | PgType::Jsonb
    ) {
        return Ok(values);
    }
    let strings = values.as_string::<i32>();
    let refused = |v: &str| input_refusal(ty, v);
    let Some(first) = strings.iter().flatten().find_map(refused) else {
        return Ok(values);
    };
    ensure!(safe, first);
    let kept: StringArray = strings
        .iter()
        .map(|v| v.filter(|v| refused(v).is_none()))
        .collect();
    Ok(Arc::new(kept))
}

/// Of `values`, a column of varchar(n)[] or char(n)[] (of any dimensions), the rows with an
/// element varchar's or bpchar's input refuses (`input_refusal`), which strata leaves to the
/// leaves in INSERTs: the first's refusal, or with `safe`, those rows NULL.
fn checked_elements(ty: PgType, values: ArrayRef, safe: bool) -> Result<ArrayRef> {
    let element = match ty {
        PgType::Array(Element::Varchar { len: Some(n) }, _) => PgType::Varchar { len: Some(n) },
        PgType::Array(Element::Bpchar { len: Some(n) }, _) => PgType::Bpchar { len: Some(n) },
        _ => return Ok(values),
    };
    // Each row's range of the innermost elements, a list's offsets down.
    let mut ranges: Vec<(usize, usize)> = (0..values.len()).map(|r| (r, r + 1)).collect();
    let mut items = values.clone();
    while let Some(list) = items.as_list_opt::<i32>() {
        let offsets = list.value_offsets();
        for range in &mut ranges {
            *range = (offsets[range.0] as usize, offsets[range.1] as usize);
        }
        items = list.values().clone();
    }
    let strings = items.as_string::<i32>();
    let refused = |&(start, end): &(usize, usize)| {
        (start..end)
            .filter(|&i| strings.is_valid(i))
            .find_map(|i| input_refusal(element, strings.value(i)))
    };
    let bad: BooleanArray = ranges.iter().map(|r| Some(refused(r).is_some())).collect();
    if bad.true_count() == 0 {
        return Ok(values);
    }
    if !safe {
        let first = ranges.iter().find_map(refused).expect("counted");
        bail!(first);
    }
    Ok(nullif(&values, &bad)?)
}

/// A conversion's result, or its error and the row it is in.
type Refused<T> = std::result::Result<T, (usize, anyhow::Error)>;

/// The rows of COPY FROM STDIN, from the client's data in pieces of any size.
pub struct Decoder {
    options: Options,
    /// The table's name, for the CONTEXT of errors.
    relation: String,
    /// The columns the data holds, in its order.
    columns: Vec<Column>,
    schema: SchemaRef,
    /// Data not decoded yet: the start of a row whose end has not come. Text and CSV: checked as
    /// UTF-8, and followed by `raw`, which is not, or not yet: a character whose rest has not
    /// come, or (`invalid`) bytes that are not UTF-8, which fail the COPY once the scan of the
    /// lines reaches them, as Postgres reports them.
    input: BytesMut,
    raw: BytesMut,
    invalid: bool,
    /// How far the line at the front of `input` was scanned for its end, and the scan's state
    /// there: CSV quoting, the line breaks inside quotes that Postgres counts as lines.
    scanned: usize,
    in_quotes: bool,
    last_was_escape: bool,
    quoted_lines: u64,
    eol: Eol,
    /// The header line, or binary COPY's file header, is still to come.
    header: bool,
    /// The end-of-data marker (`\.`, or binary COPY's trailer) went by.
    ended: bool,
    /// Lines (rows) read, for error messages.
    line: u64,
    pending: Pending,
    rows: usize,
    bytes: usize,
    /// The line of each pending row; with `handed`, in text and CSV, its text.
    lines: Vec<u64>,
    texts: Vec<Bytes>,
    handed: Option<Arc<Handed>>,
    /// After a mistake in the data: the rows decoded before it, which the INSERT is to write
    /// still (`take_decoded`), as Postgres checks each row's constraints before it reads the next.
    decoded: Vec<RecordBatch>,
    /// DEFAULT: for each column, which pending rows' fields were its marker; empty without one.
    marks: Vec<BooleanBuilder>,
    /// ON_ERROR ignore: the rows skipped so far, and the NOTICEs the client has yet to get, each
    /// with its CONTEXT.
    skipped: u64,
    notices: Vec<(String, Option<String>)>,
    /// What the text is read in, the session's DateStyle, zone and xmloption, and binary xml in:
    /// xmloption.
    context: crate::datetime::Context,
}

/// The rows decoded since the last batch, by column.
enum Pending {
    Text(Vec<StringBuilder>),
    Binary(Vec<Vec<Option<Bytes>>>),
}

impl Decoder {
    pub fn new(options: Options, columns: Vec<Column>, relation: &str) -> Self {
        let binary = options.format == Format::Binary;
        // The decoder converts the values itself, to tell the line and column of one that does
        // not convert, or (ON_ERROR ignore) which rows to skip. Its columns carry their type's
        // marks: the INSERT's cast by the column's field (pgtypes::cast_by_field) reads an
        // unmarked text as charin would, a "char"'s byte of 0x80 or more by the first byte of its
        // UTF-8.
        // A regclass's text as it is: only the INSERT's async lookup reads a relation's name
        // (server.rs copy_in).
        let mut fields: Vec<Field> = (columns.iter())
            .map(|c| match c.ty {
                PgType::Reg(crate::types::Reg::Class) if !binary => {
                    Field::new(&c.name, DataType::Utf8, true)
                }
                ty => ty.field(&c.name, true),
            })
            .collect();
        let marks = match options.default {
            Some(_) => columns.iter().map(|_| BooleanBuilder::new()).collect(),
            None => Vec::new(),
        };
        fields.extend(
            (0..marks.len()).map(|i| Field::new(default_mark(i), DataType::Boolean, false)),
        );
        let pending = if binary {
            Pending::Binary(vec![Vec::new(); columns.len()])
        } else {
            Pending::Text(columns.iter().map(|_| StringBuilder::new()).collect())
        };
        Self {
            header: binary || options.header != Header::No,
            options,
            relation: relation.to_owned(),
            columns,
            schema: Arc::new(Schema::new(fields)),
            input: BytesMut::new(),
            raw: BytesMut::new(),
            invalid: false,
            scanned: 0,
            in_quotes: false,
            last_was_escape: false,
            quoted_lines: 0,
            eol: Eol::Unknown,
            ended: false,
            line: 0,
            pending,
            rows: 0,
            bytes: 0,
            lines: Vec::new(),
            texts: Vec::new(),
            handed: None,
            decoded: Vec::new(),
            marks,
            skipped: 0,
            notices: Vec::new(),
            context: Default::default(),
        }
    }

    /// The decoder reading the text as the session `context` takes it.
    pub fn read_in(self, context: crate::datetime::Context) -> Self {
        Self { context, ..self }
    }

    /// The decoder telling `handed` the rows it hands the INSERT.
    pub fn handing(self, handed: Arc<Handed>) -> Self {
        Self {
            handed: Some(handed),
            ..self
        }
    }

    /// The batches' schema: the COPY's columns, as their types; with DEFAULT, then whether each
    /// row's field of each was its marker (`default_mark`).
    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    pub fn has_marks(&self) -> bool {
        !self.marks.is_empty()
    }

    /// Takes the next piece of the client's data; returns the batches it completes.
    pub fn feed(&mut self, data: &[u8]) -> Result<Vec<RecordBatch>> {
        let mut batches = Vec::new();
        let read = match self.options.format {
            Format::Binary => {
                self.input.extend_from_slice(data);
                self.binary_rows(&mut batches)
            }
            // After `\.`, the rest is ignored, as Postgres reads no further.
            Format::Text | Format::Csv if self.ended => Ok(()),
            Format::Text | Format::Csv => {
                self.decode(data);
                self.text_rows(&mut batches, false)
            }
        };
        self.keep(batches, read)
    }

    /// `batches`, or after a mistake, the mistake, the batches kept before the rows that came
    /// before it.
    fn keep(
        &mut self,
        mut batches: Vec<RecordBatch>,
        read: Result<()>,
    ) -> Result<Vec<RecordBatch>> {
        match read {
            Ok(()) => Ok(batches),
            Err(e) => {
                batches.append(&mut self.decoded);
                self.decoded = batches;
                Err(e)
            }
        }
    }

    /// After an error of `feed` or `finish`: the rows decoded before the mistake, which Postgres
    /// would have checked against the table's constraints before it read the mistake.
    pub fn take_decoded(&mut self) -> Vec<RecordBatch> {
        std::mem::take(&mut self.decoded)
    }

    /// After the client's CopyDone: the batches of the rows left.
    pub fn finish(&mut self) -> Result<Vec<RecordBatch>> {
        let mut batches = Vec::new();
        let read = match self.options.format {
            Format::Binary => self.binary_end(),
            Format::Text | Format::Csv => self.text_rows(&mut batches, true),
        };
        let read = read.and_then(|()| {
            batches.extend(self.batch()?);
            Ok(())
        });
        let batches = self.keep(batches, read)?;
        if self.skipped > 0 {
            let n = self.skipped;
            let message = match n {
                1 => "1 row was skipped due to data type incompatibility".to_owned(),
                n => format!("{n} rows were skipped due to data type incompatibility"),
            };
            self.notices.push((message, None));
        }
        Ok(batches)
    }

    /// The NOTICEs of rows ON_ERROR ignore skipped since the last call, for the client, with
    /// their CONTEXT.
    pub fn take_notices(&mut self) -> Vec<(String, Option<String>)> {
        std::mem::take(&mut self.notices)
    }

    /// `data` after the data so far, as far as it is UTF-8, or converts to it from ENCODING's
    /// (as Postgres converts the data before it reads it).
    fn decode(&mut self, data: &[u8]) {
        self.raw.extend_from_slice(data);
        let Some(conversion) = self.options.conversion() else {
            if self.invalid {
                return;
            }
            let (valid, invalid) = utf8_prefix(&self.raw);
            self.input.extend_from_slice(&self.raw[..valid]);
            self.raw.advance(valid);
            self.invalid = invalid;
            return;
        };
        let converted = conversion.decode(&self.raw, &mut self.input);
        self.raw.advance(converted);
        // As Postgres's CopyConvertBuf, which takes what the conversion stops at for an error
        // once 16 bytes from it have come (`undecodable`): a character whose rest has not come
        // converts with the next piece.
        self.invalid = !self.raw.is_empty();
    }

    /// Postgres's error for the bytes `bytes` starts with, which do not convert to UTF-8: not of
    /// the encoding (NUL, or not UTF-8), or of none of its characters.
    fn unconverted(&self, bytes: &[u8]) -> Refusal {
        match self.options.conversion() {
            None => invalid_utf8(bytes),
            Some(conversion) => conversion.decode_error(bytes),
        }
    }

    /// The CONTEXT of an error in the line being read: its number, and its text once read.
    fn line_context(&self, text: Option<&[u8]>) -> String {
        let line = self.line + 1 + self.quoted_lines;
        match text {
            Some(text) => format!(
                "COPY {}, line {line}: \"{}\"",
                self.relation,
                printout(&String::from_utf8_lossy(text))
            ),
            None => format!("COPY {}, line {line}", self.relation),
        }
    }

    /// `e`, a mistake in the data after the pending rows: unless one of their values fails
    /// first, as it would in Postgres, which converts each row before it reads the next.
    fn fail(&mut self, e: anyhow::Error) -> anyhow::Error {
        match self.batch() {
            Err(earlier) => earlier,
            Ok(batch) => {
                self.decoded.extend(batch);
                e
            }
        }
    }

    fn text_rows(&mut self, batches: &mut Vec<RecordBatch>, eof: bool) -> Result<()> {
        while !self.ended {
            let line = match self.scan(eof) {
                Ok(Some(line)) => line,
                Ok(None) => break,
                Err(e) => return Err(self.fail(e)),
            };
            let row = self.input.split_to(line.next).freeze().slice(..line.end);
            let row = &row;
            self.scanned = 0;
            if line.marker {
                self.ended = true;
                self.input.clear();
                self.raw.clear();
            }
            let header = std::mem::take(&mut self.header);
            if header && self.options.header == Header::Match {
                self.match_header(row)?;
            }
            if header || (line.marker && line.end == 0) {
                self.line += 1 + std::mem::take(&mut self.quoted_lines);
                continue;
            }
            let fields = self.fields(row);
            // Postgres converts the fields before a missing one, then refuses the row: the rows
            // before it first.
            if let Ok((fields, _)) = &fields
                && fields.len() < self.columns.len()
            {
                batches.extend(self.batch()?);
            }
            let pushed = fields.and_then(|(fields, marks)| self.push_text(fields, marks, row));
            self.line += 1 + std::mem::take(&mut self.quoted_lines);
            if let Err(e) = pushed {
                return Err(self.fail(e));
            }
            if self.rows >= BATCH_ROWS || self.bytes >= BATCH_BYTES {
                batches.extend(self.batch()?);
            }
        }
        // HEADER MATCH of no data: Postgres reads the header line as an empty one.
        if eof && self.header && !self.ended && self.options.header == Header::Match {
            self.header = false;
            self.match_header(b"")?;
        }
        Ok(())
    }

    /// The fields of a row of the data's format, and which are DEFAULT's marker.
    fn fields(&self, row: &[u8]) -> Result<(Vec<Option<String>>, Vec<bool>)> {
        match self.options.format {
            Format::Csv => self.csv_fields(row),
            _ => self.text_fields(row),
        }
    }

    /// HEADER MATCH: the header line's fields must be the COPY's columns' names, in its order,
    /// as Postgres reads them: decoded as a row's fields are, and compared case for case.
    fn match_header(&self, row: &[u8]) -> Result<()> {
        let (fields, _) = self.fields(row)?;
        let mismatch = |message: String| -> anyhow::Error {
            bad_format(message)
                .within(self.line_context(Some(row)))
                .into()
        };
        ensure!(
            fields.len() == self.columns.len(),
            mismatch(format!(
                "wrong number of fields in header line: got {}, expected {}",
                fields.len(),
                self.columns.len()
            ))
        );
        for (k, (field, column)) in fields.iter().zip(&self.columns).enumerate() {
            let name = crate::names::display(&column.name);
            let got = match field {
                None => format!("null value (\"{}\")", self.options.null),
                Some(field) if *field == name => continue,
                Some(field) => format!("\"{field}\""),
            };
            bail!(mismatch(format!(
                "column name mismatch in header line field {}: got {got}, expected \"{name}\"",
                k + 1
            )));
        }
        Ok(())
    }

    /// Whether field `f` of `row`, of raw text `raw`, is DEFAULT's marker; refused for a column
    /// without a default, as Postgres refuses it as it splits the line.
    fn marked(&self, f: usize, raw: &[u8], row: &[u8]) -> Result<bool> {
        let Some(default) = &self.options.default else {
            return Ok(false);
        };
        let Some(column) = self.columns.get(f).filter(|_| raw == default.as_bytes()) else {
            return Ok(false);
        };
        ensure!(
            column.default.is_some() || column.auto_increment,
            bad_format("unexpected default marker in COPY data")
                .detail(format!(
                    "Column \"{}\" has no default value.",
                    crate::names::display(&column.name)
                ))
                .within(self.line_context(Some(row)))
        );
        Ok(true)
    }

    /// The byte at `at` of the input, after the one the scan reads: the bytes past the UTF-8
    /// fail the COPY there, as Postgres's reading on would.
    fn ahead(&self, at: usize, eof: bool) -> Result<Ahead> {
        if let Some(&b) = self.input.get(at) {
            return Ok(Ahead::Byte(b));
        }
        self.undecodable(eof)?;
        Ok(if eof { Ahead::End } else { Ahead::More })
    }

    /// The bytes after the UTF-8, once they are certainly not: an error in the current line.
    /// Postgres decides so at the end of the data, or with 16 bytes or more of them
    /// (MAX_CONVERSION_INPUT_LENGTH), which shows the error as many as it has.
    fn undecodable(&self, eof: bool) -> Result<()> {
        ensure!(
            self.raw.is_empty() || !(eof || (self.invalid && self.raw.len() >= 16)),
            self.at_line(self.unconverted(&self.raw))
        );
        Ok(())
    }

    /// The line at the front of `input`, read as Postgres's CopyReadLineText reads it: the line
    /// ends the first line has (\n, \r or \r\n) end every line, others are refused; in text, a
    /// backslash escapes the next byte, `\.` and a line end end the data, after any data before it
    /// on its line; in CSV, line ends inside quotes are data, and `\.` alone on a line ends it.
    /// `None`: the line's end has not come.
    fn scan(&mut self, eof: bool) -> Result<Option<Line>> {
        let csv = self.options.format == Format::Csv;
        let quote = self.options.quote;
        // As in Postgres, an escape that is the quote is the quote.
        let escape = (self.options.escape != quote).then_some(self.options.escape);
        let mut i = self.scanned;
        loop {
            let Some(&c) = self.input.get(i) else {
                self.scanned = i;
                self.undecodable(eof)?;
                let len = self.input.len();
                return Ok((eof && len > 0).then_some(Line {
                    end: len,
                    next: len,
                    marker: false,
                }));
            };
            // A byte to look ahead to that has not come: the scan starts again from `c` with
            // the state it had there, as Postgres's does.
            let saved = (self.in_quotes, self.last_was_escape, self.quoted_lines);
            macro_rules! ahead {
                ($at:expr) => {
                    match self.ahead($at, eof)? {
                        Ahead::Byte(b) => Some(b),
                        Ahead::End => None,
                        Ahead::More => {
                            (self.in_quotes, self.last_was_escape, self.quoted_lines) = saved;
                            self.scanned = i;
                            return Ok(None);
                        }
                    }
                };
            }
            let mut next = i + 1;
            if csv {
                if c == b'\r' {
                    ahead!(next);
                }
                if self.in_quotes && Some(c) == escape {
                    self.last_was_escape = !self.last_was_escape;
                }
                if c == quote && !self.last_was_escape {
                    self.in_quotes = !self.in_quotes;
                }
                if Some(c) != escape {
                    self.last_was_escape = false;
                }
                // Postgres's count, which takes the line end for \r until a line has ended.
                let eol = if self.eol == Eol::Nl { b'\n' } else { b'\r' };
                if self.in_quotes && c == eol {
                    self.quoted_lines += 1;
                }
            }
            let data = csv && self.in_quotes;
            if c == b'\r' && !data {
                match self.eol {
                    Eol::Unknown | Eol::CrNl => match ahead!(next) {
                        Some(b'\n') => {
                            next += 1;
                            self.eol = Eol::CrNl;
                        }
                        _ if self.eol == Eol::CrNl => bail!(self.line_break("carriage return")),
                        _ => self.eol = Eol::Cr,
                    },
                    Eol::Nl => bail!(self.line_break("carriage return")),
                    Eol::Cr => {}
                }
                return Ok(Some(Line {
                    end: i,
                    next,
                    marker: false,
                }));
            }
            if c == b'\n' && !data {
                ensure!(
                    !matches!(self.eol, Eol::Cr | Eol::CrNl),
                    self.line_break("newline")
                );
                self.eol = Eol::Nl;
                return Ok(Some(Line {
                    end: i,
                    next,
                    marker: false,
                }));
            }
            if c == b'\\' && (!csv || i == 0) {
                let Some(c2) = ahead!(next) else {
                    // A backslash at the end of the data is data.
                    let len = self.input.len();
                    return Ok(Some(Line {
                        end: len,
                        next: len,
                        marker: false,
                    }));
                };
                if c2 == b'.' {
                    // `\.` and a line end of the data's kind; in CSV, anything else is data, read
                    // on from the `.`.
                    let mut at = next + 1;
                    let mut data = false;
                    if self.eol == Eol::CrNl {
                        let c3 = ahead!(at).unwrap_or(0);
                        at += 1;
                        if c3 != b'\r' {
                            ensure!(
                                csv,
                                self.at_line(bad_format(match c3 {
                                    b'\n' => MISMATCH,
                                    _ => CORRUPT,
                                }))
                            );
                            data = true;
                        }
                    }
                    if !data {
                        let c3 = ahead!(at).unwrap_or(0);
                        at += 1;
                        if c3 == b'\r' || c3 == b'\n' {
                            let expected = if self.eol == Eol::Cr { b'\r' } else { b'\n' };
                            ensure!(
                                self.eol == Eol::Unknown || c3 == expected,
                                self.at_line(bad_format(MISMATCH))
                            );
                            return Ok(Some(Line {
                                end: i,
                                next: at,
                                marker: true,
                            }));
                        }
                        ensure!(csv, self.at_line(bad_format(CORRUPT)));
                    }
                } else if !csv {
                    next += 1;
                }
            }
            i = next;
        }
    }

    fn line_break(&self, what: &str) -> anyhow::Error {
        let csv = self.options.format == Format::Csv;
        let (message, hint) = match (csv, what) {
            (false, "newline") => ("literal newline", "Use \"\\n\" to represent newline."),
            (false, _) => (
                "literal carriage return",
                "Use \"\\r\" to represent carriage return.",
            ),
            (true, "newline") => (
                "unquoted newline",
                "Use quoted CSV field to represent newline.",
            ),
            (true, _) => (
                "unquoted carriage return",
                "Use quoted CSV field to represent carriage return.",
            ),
        };
        self.at_line(bad_format(format!("{message} found in data")).hint(hint))
    }

    /// `refusal` in the line being read.
    fn at_line(&self, refusal: Refusal) -> anyhow::Error {
        refusal.within(self.line_context(None)).into()
    }

    /// The fields of a text-format row, and which are DEFAULT's marker. A field is NULL when its
    /// raw text is the NULL string; otherwise its backslash escapes are decoded.
    fn text_fields(&self, row: &[u8]) -> Result<(Vec<Option<String>>, Vec<bool>)> {
        let delimiter = self.options.delimiter;
        let mut fields = Vec::with_capacity(self.columns.len());
        let mut marks = Vec::with_capacity(self.columns.len());
        let mut i = 0;
        loop {
            let start = i;
            let mut value = Vec::new();
            let mut delimited = false;
            let mut end = row.len();
            while i < row.len() {
                let c = row[i];
                i += 1;
                if c == delimiter {
                    delimited = true;
                    end = i - 1;
                    break;
                }
                if c != b'\\' {
                    value.push(c);
                    continue;
                }
                let Some(&e) = row.get(i) else {
                    end = i - 1;
                    break;
                };
                i += 1;
                let decoded = match e {
                    b'0'..=b'7' => {
                        let mut v = u32::from(e - b'0');
                        for _ in 0..2 {
                            match row.get(i) {
                                Some(&d @ b'0'..=b'7') => {
                                    v = v * 8 + u32::from(d - b'0');
                                    i += 1;
                                }
                                _ => break,
                            }
                        }
                        v as u8
                    }
                    b'x' if row.get(i).is_some_and(u8::is_ascii_hexdigit) => {
                        let mut v = hex(row[i]);
                        i += 1;
                        if let Some(&d) = row.get(i).filter(|d| d.is_ascii_hexdigit()) {
                            v = v * 16 + hex(d);
                            i += 1;
                        }
                        v
                    }
                    b'b' => 8,
                    b'f' => 12,
                    b'n' => b'\n',
                    b'r' => b'\r',
                    b't' => b'\t',
                    b'v' => 11,
                    other => other,
                };
                value.push(decoded);
            }
            let raw = &row[start..end];
            let null = raw == self.options.null.as_bytes();
            fields.push(if null {
                None
            } else {
                Some(self.utf8(value, row)?)
            });
            marks.push(!null && self.marked(marks.len(), raw, row)?);
            if !delimited {
                return Ok((fields, marks));
            }
        }
    }

    /// The fields of a CSV row, and which are DEFAULT's marker. A field is NULL when it is
    /// unquoted and its text is the NULL string; a quoted empty string is an empty string.
    fn csv_fields(&self, row: &[u8]) -> Result<(Vec<Option<String>>, Vec<bool>)> {
        let Options {
            delimiter,
            quote,
            escape,
            ..
        } = self.options;
        let mut fields = Vec::with_capacity(self.columns.len());
        let mut marks = Vec::with_capacity(self.columns.len());
        let mut i = 0;
        loop {
            let start = i;
            let mut value = Vec::new();
            let mut quoted = false;
            let mut delimited = false;
            let end = 'field: loop {
                loop {
                    let Some(&c) = row.get(i) else {
                        break 'field i;
                    };
                    i += 1;
                    if c == delimiter {
                        delimited = true;
                        break 'field i - 1;
                    }
                    if c == quote {
                        quoted = true;
                        break;
                    }
                    value.push(c);
                }
                loop {
                    let Some(&c) = row.get(i) else {
                        bail!(
                            bad_format("unterminated CSV quoted field")
                                .within(self.line_context(Some(row)))
                        );
                    };
                    i += 1;
                    if c == escape
                        && let Some(&next) = row.get(i).filter(|&&n| n == escape || n == quote)
                    {
                        value.push(next);
                        i += 1;
                        continue;
                    }
                    if c == quote {
                        break;
                    }
                    value.push(c);
                }
            };
            let raw = &row[start..end];
            let null = !quoted && raw == self.options.null.as_bytes();
            fields.push(if null {
                None
            } else {
                Some(self.utf8(value, row)?)
            });
            // The raw text: a quoted field is never the marker, which holds no quote.
            marks.push(!null && self.marked(marks.len(), raw, row)?);
            if !delimited {
                return Ok((fields, marks));
            }
        }
    }

    /// A field's decoded bytes, which escapes may have made other than UTF-8: Postgres checks
    /// them, and refuses them in the line `row`.
    fn utf8(&self, value: Vec<u8>, row: &[u8]) -> Result<String> {
        let (valid, _) = utf8_prefix(&value);
        ensure!(
            valid == value.len(),
            invalid_utf8(&value[valid..]).within(self.line_context(Some(row)))
        );
        Ok(String::from_utf8(value).expect("checked as UTF-8"))
    }

    fn push_text(
        &mut self,
        fields: Vec<Option<String>>,
        marks: Vec<bool>,
        row: &Bytes,
    ) -> Result<()> {
        // FORCE_NOT_NULL: a NULL is the NULL string; FORCE_NULL: (a quoted) NULL string is NULL.
        let fields: Vec<Option<String>> = (fields.into_iter().enumerate())
            .map(|(k, field)| match field {
                None if self.options.not_null.get(k) == Some(&true) => {
                    Some(self.options.null.clone())
                }
                Some(v) if self.options.nulled.get(k) == Some(&true) && v == self.options.null => {
                    None
                }
                field => field,
            })
            .collect();
        if let Some(missing) = self.columns.get(fields.len()) {
            let line = self.line + 1 + self.quoted_lines;
            for (c, value) in fields.iter().enumerate() {
                let Some(value) = value.as_ref().filter(|_| !marks[c]) else {
                    continue;
                };
                let text: ArrayRef = Arc::new(StringArray::from(vec![value.as_str()]));
                if let Err(e) = self.convert(c, &text, false) {
                    // ON_ERROR ignore: skipped, as a row of all its fields would be.
                    if self.options.ignore_errors {
                        self.skip(line, c, value);
                        return Ok(());
                    }
                    bail!(within(e, self.value_context(line, c, value)));
                }
            }
            bail!(
                bad_format(format!(
                    "missing data for column \"{}\"",
                    crate::names::display(&missing.name)
                ))
                .within(self.line_context(Some(row.as_ref())))
            );
        }
        ensure!(
            fields.len() == self.columns.len(),
            bad_format("extra data after last expected column")
                .within(self.line_context(Some(row.as_ref())))
        );
        let Pending::Text(builders) = &mut self.pending else {
            unreachable!("text rows go to text columns");
        };
        for (c, (builder, field)) in builders.iter_mut().zip(fields).enumerate() {
            match field {
                // DEFAULT's marker: the INSERT computes the default instead.
                Some(_) if marks[c] => builder.append_null(),
                Some(value) => {
                    self.bytes += value.len();
                    builder.append_value(value);
                }
                None => builder.append_null(),
            }
        }
        for (mark, &marked) in self.marks.iter_mut().zip(&marks) {
            mark.append_value(marked);
        }
        self.lines.push(self.line + 1 + self.quoted_lines);
        if self.handed.is_some() {
            self.texts.push(row.clone());
        }
        self.rows += 1;
        Ok(())
    }

    /// The CONTEXT of an error in a value of column `c`.
    fn value_context(&self, line: u64, c: usize, value: &str) -> String {
        format!(
            "COPY {}, line {line}, column {}: \"{}\"",
            self.relation,
            crate::names::display(&self.columns[c].name),
            printout(value)
        )
    }

    /// ON_ERROR ignore: the row of line `line` skipped for its `value` of column `c`, with
    /// LOG_VERBOSITY verbose's NOTICE.
    fn skip(&mut self, line: u64, c: usize, value: &str) {
        self.skipped += 1;
        if self.options.verbose {
            let message = format!(
                "skipping row due to data type incompatibility at line {line} for column \"{}\": \
                 \"{}\"",
                crate::names::display(&self.columns[c].name),
                printout(value)
            );
            // Postgres's CONTEXT while it reports no line: the table alone.
            self.notices
                .push((message, Some(format!("COPY {}", self.relation))));
        }
    }

    /// The CONTEXT of an error in binary data: Postgres's, which shows no data.
    fn binary_context(&self, line: u64, column: Option<usize>) -> String {
        match column {
            Some(c) => format!(
                "COPY {}, line {line}, column {}",
                self.relation,
                crate::names::display(&self.columns[c].name)
            ),
            None => format!("COPY {}, line {line}", self.relation),
        }
    }

    fn binary_rows(&mut self, batches: &mut Vec<RecordBatch>) -> Result<()> {
        if self.header && !self.file_header(false)? {
            return Ok(());
        }
        loop {
            if self.ended {
                // Postgres waits for the end of the data after the trailer.
                ensure!(
                    self.input.is_empty(),
                    bad_format("received copy data after EOF marker")
                        .within(self.binary_context(self.line, None))
                );
                return Ok(());
            }
            let Some(length) = self.tuple(false)? else {
                return Ok(());
            };
            let mut tuple = self.input.split_to(length).freeze();
            self.line += 1;
            if tuple.get_i16() == -1 {
                self.ended = true;
                continue;
            }
            let Pending::Binary(columns) = &mut self.pending else {
                unreachable!("binary rows go to binary columns");
            };
            for column in columns.iter_mut() {
                let size = tuple.get_i32();
                column.push((size >= 0).then(|| tuple.split_to(size as usize)));
            }
            self.lines.push(self.line);
            self.rows += 1;
            self.bytes += length;
            if self.rows >= BATCH_ROWS || self.bytes >= BATCH_BYTES {
                batches.extend(self.batch()?);
            }
        }
    }

    /// After the client's CopyDone: the binary data cut short, as Postgres reports it.
    fn binary_end(&mut self) -> Result<()> {
        if self.header {
            self.file_header(true)?;
        }
        if !self.ended {
            self.tuple(true)?;
        }
        Ok(())
    }

    /// Binary COPY's file header, checked as Postgres's ReceiveCopyBinaryHeader checks it as it
    /// reads; at the end of the data (`eof`), what of it is missing. Whether it has all come.
    /// Its errors have no CONTEXT: Postgres reads it before the rows.
    fn file_header(&mut self, eof: bool) -> Result<bool> {
        let input = &self.input[..];
        let missing = |what: &str| bad_format(format!("invalid COPY file header ({what})"));
        let signature = || bad_format("COPY file signature not recognized");
        if input.len() < SIGNATURE.len() {
            ensure!(!eof, signature());
            return Ok(false);
        }
        ensure!(input[..SIGNATURE.len()] == SIGNATURE[..], signature());
        if input.len() < 15 {
            ensure!(!eof, missing("missing flags"));
            return Ok(false);
        }
        let flags = (&input[11..15]).get_i32();
        ensure!(flags & (1 << 16) == 0, missing("WITH OIDS"));
        ensure!(
            flags >> 16 == 0,
            bad_format("unrecognized critical flags in COPY file header")
        );
        if input.len() < 19 {
            ensure!(!eof, missing("missing length"));
            return Ok(false);
        }
        let extension = (&input[15..19]).get_i32();
        ensure!(extension >= 0, missing("missing length"));
        let length = 19 + extension as usize;
        if input.len() < length {
            ensure!(!eof, missing("wrong length"));
            return Ok(false);
        }
        self.input.advance(length);
        self.header = false;
        Ok(true)
    }

    /// The length of the binary tuple at the front of `input` once all of it is there. Its
    /// mistakes as Postgres reads it, field by field: after the errors of its fields before;
    /// at the end of the data (`eof`), where it was cut short. Fewer than the two bytes of a
    /// field count Postgres takes for the end.
    fn tuple(&mut self, eof: bool) -> Result<Option<usize>> {
        let input = &self.input[..];
        let Some(count) = input.get(..2) else {
            return Ok(None);
        };
        let count = i16::from_be_bytes([count[0], count[1]]);
        if count == -1 {
            return Ok(Some(2));
        }
        if count as usize != self.columns.len() {
            let e = bad_format(format!(
                "row field count is {count}, expected {}",
                self.columns.len()
            ))
            .within(self.binary_context(self.line + 1, None));
            return Err(self.fail(e.into()));
        }
        let mut at = 2;
        for k in 0..self.columns.len() {
            let Some(size) = input.get(at..at + 4) else {
                return match eof {
                    true => Err(self.fail_at(k, bad_format("unexpected EOF in COPY data"))),
                    false => Ok(None),
                };
            };
            let size = i32::from_be_bytes([size[0], size[1], size[2], size[3]]);
            at += 4;
            if size < -1 {
                return Err(self.fail_at(k, bad_format("invalid field size")));
            }
            at += size.max(0) as usize;
            if input.len() < at {
                return match eof {
                    true => Err(self.fail_at(k, bad_format("unexpected EOF in COPY data"))),
                    false => Ok(None),
                };
            }
        }
        Ok(Some(at))
    }

    /// `refusal` at field `k` of the tuple at the front of `input`, unless a pending row or one of
    /// the tuple's fields before fails first.
    fn fail_at(&mut self, k: usize, refusal: Refusal) -> anyhow::Error {
        let line = self.line + 1;
        let mut tuple = &self.input[2..];
        let mut e = None;
        for c in 0..k {
            let size = tuple.get_i32();
            let value = (size >= 0).then(|| Bytes::copy_from_slice(&tuple[..size as usize]));
            tuple.advance(size.max(0) as usize);
            if let Err(error) = self.receive(c, &[value]) {
                e = Some(within(error, self.binary_context(line, Some(c))));
                break;
            }
        }
        let e = e.unwrap_or_else(|| refusal.within(self.binary_context(line, Some(k))).into());
        self.fail(e)
    }

    /// The rows decoded since the last batch, if any.
    fn batch(&mut self) -> Result<Option<RecordBatch>> {
        if self.rows == 0 {
            return Ok(None);
        }
        self.rows = 0;
        self.bytes = 0;
        let lines = std::mem::take(&mut self.lines);
        let texts = std::mem::take(&mut self.texts);
        let text: Option<Vec<ArrayRef>> = match &mut self.pending {
            Pending::Text(builders) => Some(
                builders
                    .iter_mut()
                    .map(|b| Arc::new(b.finish()) as ArrayRef)
                    .collect(),
            ),
            Pending::Binary(_) => None,
        };
        let marks: Vec<ArrayRef> = (self.marks.iter_mut())
            .map(|b| Arc::new(b.finish()) as ArrayRef)
            .collect();
        let mut columns = match text {
            Some(text) if self.options.ignore_errors => {
                return self.sieve(&text, marks, &lines, texts);
            }
            Some(text) => match self.typed(&text, &lines) {
                Ok(columns) => columns,
                Err((r, e)) => {
                    let text: Vec<ArrayRef> = text.iter().map(|t| t.slice(0, r)).collect();
                    let columns = self.typed(&text, &lines[..r]).map_err(|(_, e)| e)?;
                    self.keep_before(r, columns, &marks, &lines, texts)?;
                    return Err(e);
                }
            },
            None => {
                let Pending::Binary(values) = &mut self.pending else {
                    unreachable!("matched above");
                };
                let values: Vec<_> = values.iter_mut().map(std::mem::take).collect();
                match self.received(&values, &lines) {
                    Ok(columns) => columns,
                    Err((r, e)) => {
                        let values: Vec<_> = values.iter().map(|v| v[..r].to_vec()).collect();
                        let columns = self.received(&values, &lines[..r]).map_err(|(_, e)| e)?;
                        self.keep_before(r, columns, &marks, &lines, texts)?;
                        return Err(e);
                    }
                }
            }
        };
        columns.extend(marks);
        if let Some(handed) = &self.handed {
            handed.hand(&lines, texts, None);
        }
        Ok(Some(RecordBatch::try_new(self.schema.clone(), columns)?))
    }

    /// The first `r` rows of a batch, `columns`, whose row `r` was refused: decoded, for the INSERT
    /// to write before the COPY fails (`take_decoded`).
    fn keep_before(
        &mut self,
        r: usize,
        mut columns: Vec<ArrayRef>,
        marks: &[ArrayRef],
        lines: &[u64],
        mut texts: Vec<Bytes>,
    ) -> Result<()> {
        if r == 0 {
            return Ok(());
        }
        columns.extend(marks.iter().map(|m| m.slice(0, r)));
        texts.truncate(r);
        if let Some(handed) = &self.handed {
            handed.hand(&lines[..r], texts, None);
        }
        let batch = RecordBatch::try_new(self.schema.clone(), columns)?;
        self.decoded.push(batch);
        Ok(())
    }

    /// Column `c`'s text as its type, as the INSERT's cast would read it, refused where the
    /// leaves would refuse it (`checked`, `checked_elements`); with `safe`, NULL where it does
    /// not convert.
    fn convert(&self, c: usize, text: &ArrayRef, safe: bool) -> Result<ArrayRef> {
        let ty = self.columns[c].ty;
        let text = match ty {
            PgType::Numeric { precision, scale } => {
                let typmod = Some((precision.into(), scale.into()));
                let read = (text.as_string::<i32>().iter())
                    .map(
                        |v| match v.map(|v| crate::numeric::canonical(v, typmod)).transpose() {
                            Err(_) if safe => Ok(None),
                            read => read,
                        },
                    )
                    .collect::<Result<StringArray, Refusal>>()?;
                Arc::new(read) as ArrayRef
            }
            _ => text.clone(),
        };
        // Before the cast, as bit_in checks the length before the digits.
        let text = checked(ty, text, safe)?;
        if ty == PgType::Reg(crate::types::Reg::Class) {
            return Ok(text);
        }
        let typed = crate::types::cast_text(&text, ty, safe, &self.context)?;
        checked_elements(ty, typed, safe)
    }

    /// Column `c`'s binary values as its type, refused as `convert` refuses them.
    fn receive(&self, c: usize, values: &[Option<Bytes>]) -> Result<ArrayRef> {
        let ty = self.columns[c].ty;
        // textrecv's conversion of the text it reads from the client's encoding.
        let converted;
        let values = if matches!(
            ty,
            PgType::Text | PgType::Varchar { .. } | PgType::Bpchar { .. } | PgType::Name
        ) {
            converted = (values.iter())
                .map(|value| {
                    let Some(value) = value else { return Ok(None) };
                    Ok(Some(match self.options.client.to_server(value)? {
                        std::borrow::Cow::Borrowed(_) => value.clone(),
                        std::borrow::Cow::Owned(text) => Bytes::from(text),
                    }))
                })
                .collect::<Result<Vec<_>, Refusal>>()?;
            &converted[..]
        } else {
            values
        };
        let values = checked(
            ty,
            column_from_binary(ty, values, self.context.xml())?,
            false,
        )?;
        checked_elements(ty, values, false)
    }

    /// The text of each column as its type. A value that does not convert fails the COPY as its
    /// input function fails it in Postgres, which converts row by row: the first in the rows'
    /// order, then the columns', with its line, column and text.
    fn typed(&self, text: &[ArrayRef], lines: &[u64]) -> Refused<Vec<ArrayRef>> {
        let mut typed = Vec::with_capacity(text.len());
        let mut failed = Vec::new();
        for (c, values) in text.iter().enumerate() {
            match self.convert(c, values, false) {
                Ok(values) => typed.push(values),
                Err(e) => failed.push((c, e)),
            }
        }
        if failed.is_empty() {
            return Ok(typed);
        }
        for (r, line) in lines.iter().enumerate() {
            for &(c, _) in &failed {
                if let Err(e) = self.convert(c, &text[c].slice(r, 1), false) {
                    let value = text[c].as_string::<i32>().value(r);
                    return Err((r, within(e, self.value_context(*line, c, value))));
                }
            }
        }
        Err((0, failed.swap_remove(0).1))
    }

    /// `typed` for binary values, whose CONTEXT shows none.
    fn received(&self, values: &[Vec<Option<Bytes>>], lines: &[u64]) -> Refused<Vec<ArrayRef>> {
        let mut typed = Vec::with_capacity(values.len());
        let mut failed = Vec::new();
        for (c, values) in values.iter().enumerate() {
            match self.receive(c, values) {
                Ok(values) => typed.push(values),
                Err(e) => failed.push((c, e)),
            }
        }
        if failed.is_empty() {
            return Ok(typed);
        }
        for (r, &line) in lines.iter().enumerate() {
            for &(c, _) in &failed {
                if let Err(e) = self.receive(c, &values[c][r..=r]) {
                    return Err((r, within(e, self.binary_context(line, Some(c)))));
                }
            }
        }
        Err((0, failed.swap_remove(0).1))
    }

    /// ON_ERROR ignore: the rows whose every value converts to its column's type, converted; the
    /// others are counted and, with LOG_VERBOSITY verbose, reported by their first such value, as
    /// Postgres 17 does.
    fn sieve(
        &mut self,
        text: &[ArrayRef],
        marks: Vec<ArrayRef>,
        lines: &[u64],
        texts: Vec<Bytes>,
    ) -> Result<Option<RecordBatch>> {
        let rows = lines.len();
        let mut bad: Vec<Option<usize>> = vec![None; rows];
        let mut typed = Vec::with_capacity(text.len());
        for (c, values) in text.iter().enumerate() {
            let converted = self.convert(c, values, true)?;
            for (r, bad) in bad.iter_mut().enumerate() {
                if bad.is_none() && values.is_valid(r) && converted.is_null(r) {
                    *bad = Some(c);
                }
            }
            typed.push(converted);
        }
        for (r, c) in bad.iter().enumerate() {
            let Some(c) = *c else { continue };
            self.skip(lines[r], c, text[c].as_string::<i32>().value(r));
        }
        let keep = BooleanArray::from_iter(bad.iter().map(|b| Some(b.is_none())));
        if let Some(handed) = &self.handed {
            handed.hand(lines, texts, Some(&keep));
        }
        typed.extend(marks);
        let batch = RecordBatch::try_new(self.schema.clone(), typed)?;
        let batch = filter_record_batch(&batch, &keep)?;
        Ok((batch.num_rows() > 0).then_some(batch))
    }
}

/// A value as Postgres prints it in COPY's messages: up to 100 bytes, then "...".
fn printout(value: &str) -> String {
    const MAX: usize = 100;
    if value.len() <= MAX {
        return value.to_owned();
    }
    let mut end = MAX;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &value[..end])
}

fn hex(d: u8) -> u8 {
    (d as char).to_digit(16).expect("checked as a hex digit") as u8
}

/// The name of the decoder's column that tells, with DEFAULT, which rows' field of the COPY's
/// column `i` was its marker: no column of a table has a NUL in its name.
pub fn default_mark(i: usize) -> String {
    format!("\0default {i}")
}

/// The rows COPY FROM's decoder handed its INSERT that the INSERT has not written yet, in the
/// order the INSERT reads them: the line of each, and in text and CSV its text. An error a leaf
/// raises in one of them (NOT NULL, CHECK, unique) gets Postgres's CONTEXT of its line from here
/// (`place`); the INSERT's sink finds it in its session config.
#[derive(Debug)]
pub struct Handed {
    relation: String,
    rows: Mutex<HandedRows>,
}

#[derive(Debug, Default)]
struct HandedRows {
    /// The place among all the rows handed of the first one kept.
    first: u64,
    kept: std::collections::VecDeque<(u64, Option<Bytes>)>,
}

impl Handed {
    pub fn new(relation: &str) -> Self {
        Self {
            relation: relation.to_owned(),
            rows: Mutex::default(),
        }
    }

    /// The rows of `lines` (and `texts`) the decoder hands the INSERT; with `keep`, those it
    /// keeps.
    fn hand(&self, lines: &[u64], texts: Vec<Bytes>, keep: Option<&BooleanArray>) {
        let mut rows = self.rows.lock().expect("never poisoned");
        let mut texts = texts.into_iter();
        for (r, &line) in lines.iter().enumerate() {
            let text = texts.next();
            if keep.is_none_or(|keep| keep.value(r)) {
                rows.kept.push_back((line, text));
            }
        }
    }

    /// The INSERT wrote the first `written` rows: no error of theirs is to come.
    pub fn written(&self, written: u64) {
        let mut rows = self.rows.lock().expect("never poisoned");
        while rows.first < written && rows.kept.pop_front().is_some() {
            rows.first += 1;
        }
    }

    /// `e`, which a leaf raised in its COPY of rows that are, by their places among those handed,
    /// `places` (`COPY t, line K`: the Kth): with the CONTEXT Postgres gives the error in that row
    /// of the client's COPY. Its line's text as well, but for a unique key's, which Postgres
    /// checks once the row is buffered, the line gone.
    pub fn place(&self, e: anyhow::Error, places: &[u64]) -> anyhow::Error {
        let Some(db) = e
            .chain()
            .find_map(|c| c.downcast_ref::<tokio_postgres::error::DbError>())
        else {
            return e;
        };
        let leaf_line = db
            .where_()
            .and_then(|w| w.lines().last())
            .and_then(|w| w.strip_prefix("COPY "))
            .and_then(|w| w.rsplit_once(", line "))
            .map(|(_, k)| {
                // A domain's refusal comes from its input function: `line K, column c: "v"`.
                let digits = k.bytes().take_while(u8::is_ascii_digit).count();
                (k[..digits].parse::<usize>().ok(), &k[digits..])
            });
        let Some((Some(leaf_line), column)) = leaf_line else {
            return e;
        };
        let column = column.starts_with(", column ").then_some(column);
        let Some(&place) = places.get(leaf_line.wrapping_sub(1)) else {
            return e;
        };
        let unique = matches!(db.code().code(), "23505" | "23P01");
        let rows = self.rows.lock().expect("never poisoned");
        let Some((line, text)) = place
            .checked_sub(rows.first)
            .and_then(|i| rows.kept.get(i as usize))
        else {
            return e;
        };
        let context = match text {
            _ if let Some(column) = column => {
                format!("COPY {}, line {line}{column}", self.relation)
            }
            Some(text) if !unique => format!(
                "COPY {}, line {line}: \"{}\"",
                self.relation,
                printout(&String::from_utf8_lossy(text))
            ),
            _ => format!("COPY {}, line {line}", self.relation),
        };
        drop(rows);
        anyhow::Error::new(Placed {
            context,
            per_row: !unique,
            source: e,
        })
    }
}

/// Whether `e` is a leaf's refusal of a COPY FROM's row Postgres checks as it reads the row (NOT
/// NULL, CHECK), which comes before a mistake in a later row.
pub fn per_row(e: &anyhow::Error) -> bool {
    e.chain()
        .any(|c| c.downcast_ref::<Placed>().is_some_and(|p| p.per_row))
}

/// An error a leaf raised in a row of COPY FROM, with Postgres's CONTEXT of the row's line.
#[derive(Debug)]
pub struct Placed {
    pub context: String,
    per_row: bool,
    source: anyhow::Error,
}

impl std::fmt::Display for Placed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.source, f)
    }
}

impl std::error::Error for Placed {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

/// What COPY FROM's decoder hands the INSERT plan. The stream ends at `End`; a COPY abandoned
/// without one (an error, CopyFail, a lost connection) fails the INSERT, which then rolls back.
pub enum Input {
    Batch(RecordBatch),
    End,
}

/// The INSERT plan's source: the batches COPY FROM decodes.
#[derive(Debug)]
pub struct Feed {
    schema: SchemaRef,
    receiver: Mutex<Option<mpsc::Receiver<Input>>>,
}

/// A sender for the decoded batches and the source that yields them. One batch waits at most, so
/// the client's data is read only as fast as the leaves take the rows.
pub fn feed(schema: SchemaRef) -> (mpsc::Sender<Input>, Arc<Feed>) {
    let (sender, receiver) = mpsc::channel(1);
    let feed = Feed {
        schema,
        receiver: Mutex::new(Some(receiver)),
    };
    (sender, Arc::new(feed))
}

impl PartitionStream for Feed {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let receiver = self.receiver.lock().expect("never poisoned").take();
        // The outer `None`: the stream has ended.
        let batches = stream::unfold(Some(receiver), |state| async move {
            let Some(mut receiver) = state? else {
                let e = DataFusionError::Internal("COPY data read twice".to_owned());
                return Some((Err(e), None));
            };
            match receiver.recv().await {
                Some(Input::Batch(batch)) => Some((Ok(batch), Some(Some(receiver)))),
                Some(Input::End) => None,
                None => {
                    let e = DataFusionError::Execution("COPY ended before its data did".to_owned());
                    Some((Err(e), None))
                }
            }
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), batches))
    }
}

/// The rows of COPY TO STDOUT, one CopyData message each, written as Postgres writes them.
pub struct Rows {
    options: Options,
    columns: usize,
    row: BytesMut,
    fields: usize,
    /// ENCODING's conversion of text and CSV.
    conversion: Option<Conversion>,
}

impl Rows {
    pub fn new(options: Options, columns: usize) -> Self {
        let conversion = (options.format != Format::Binary)
            .then(|| options.conversion())
            .flatten();
        Self {
            options,
            columns,
            row: BytesMut::new(),
            fields: 0,
            conversion,
        }
    }

    /// A header or row, written in the data's ENCODING: refused at a character it has none of,
    /// as Postgres refuses it. Postgres converts each field before it escapes it, skipping a
    /// multibyte character's bytes as it looks for those to escape; converting the escaped row
    /// is the same, as the delimiter, quote, escape and line ends are ASCII, which no character
    /// past ASCII has in UTF-8, and no two characters of two fields are one combined character:
    /// the delimiter is between them.
    pub fn convert(&self, text: Bytes) -> Result<Bytes> {
        let Some(conversion) = &self.conversion else {
            return Ok(text);
        };
        if text.is_ascii() {
            return Ok(text);
        }
        let text = std::str::from_utf8(&text).expect("text and CSV rows are UTF-8");
        let mut out = BytesMut::with_capacity(text.len());
        conversion.encode(text, &mut out)?;
        Ok(out.freeze())
    }

    /// What comes before the rows: the header line. Binary COPY's file header goes out with the
    /// first row, or with the trailer when there is none, as Postgres sends it: psycopg 3 reads each
    /// CopyData message as one row, and the header in the first (T9).
    pub fn header<'a>(&mut self, names: impl Iterator<Item = &'a str>) -> Option<Bytes> {
        match self.options.format {
            Format::Binary => {
                self.row.extend_from_slice(SIGNATURE);
                self.row.put_i32(0);
                self.row.put_i32(0);
                return None;
            }
            Format::Text | Format::Csv if self.options.header != Header::No => {
                for name in names {
                    self.text_field(Some(name.as_bytes()), false);
                }
                self.row.put_u8(b'\n');
                self.fields = 0;
            }
            Format::Text | Format::Csv => return None,
        }
        Some(self.row.split().freeze())
    }

    /// What comes after the rows: binary COPY's trailer.
    pub fn trailer(&mut self) -> Option<Bytes> {
        (self.options.format == Format::Binary).then(|| {
            self.row.put_i16(-1);
            self.row.split().freeze()
        })
    }

    /// One message per row of `batch`; `fields` gives each column's Postgres type.
    pub fn encode(
        &mut self,
        batch: &RecordBatch,
        fields: &[FieldInfo],
    ) -> PgWireResult<Vec<Bytes>> {
        let schema = batch.schema();
        (0..batch.num_rows())
            .map(|row| {
                for (i, column) in batch.columns().iter().enumerate() {
                    encode_value(self, column, row, schema.field(i), &fields[i])?;
                }
                Ok(self.take_row())
            })
            .collect()
    }

    /// A text or CSV field (`None` for NULL), after the delimiter that separates it; `forced`:
    /// quoted as FORCE_QUOTE asks, but a header's.
    fn text_field(&mut self, value: Option<&[u8]>, forced: bool) {
        if self.fields > 0 {
            self.row.put_u8(self.options.delimiter);
        }
        let forced = forced && self.options.quoted.get(self.fields) == Some(&true);
        self.fields += 1;
        let Some(value) = value else {
            self.row.extend_from_slice(self.options.null.as_bytes());
            return;
        };
        let Options {
            delimiter,
            quote,
            escape,
            ..
        } = self.options;
        if self.options.format == Format::Text {
            for &c in value {
                match c {
                    8 => self.row.put_slice(b"\\b"),
                    12 => self.row.put_slice(b"\\f"),
                    b'\n' => self.row.put_slice(b"\\n"),
                    b'\r' => self.row.put_slice(b"\\r"),
                    b'\t' => self.row.put_slice(b"\\t"),
                    11 => self.row.put_slice(b"\\v"),
                    c if c == b'\\' || c == delimiter => self.row.put_slice(&[b'\\', c]),
                    c => self.row.put_u8(c),
                }
            }
            return;
        }
        // Quoted so that it reads back as written: a value equal to the NULL string, a lone `\.`
        // (the end-of-data marker), or one holding a delimiter, quote or line break.
        let quoted = forced
            || value == self.options.null.as_bytes()
            || (self.columns == 1 && value == b"\\.")
            || value
                .iter()
                .any(|&c| c == delimiter || c == quote || c == b'\n' || c == b'\r');
        if !quoted {
            self.row.extend_from_slice(value);
            return;
        }
        self.row.put_u8(quote);
        for &c in value {
            if c == quote || c == escape {
                self.row.put_u8(escape);
            }
            self.row.put_u8(c);
        }
        self.row.put_u8(quote);
    }
}

impl Encoder for Rows {
    type Item = Bytes;

    fn encode_field<T>(&mut self, value: &T, pg_field: &FieldInfo) -> PgWireResult<()>
    where
        T: ToSql + ToSqlText + Sized,
    {
        if self.options.format == Format::Binary {
            if self.fields == 0 {
                self.row.put_i16(self.columns as i16);
            }
            self.fields += 1;
            let at = self.row.len();
            self.row.put_i32(-1);
            if let IsNull::No = to_sql_binary(value, pg_field.datatype(), &mut self.row)? {
                // A value's text in the client's encoding, as its send function writes it.
                if !self.options.client.is_utf8() {
                    let value = self.row.split_off(at + 4);
                    let value = crate::client_encoding::binary_to_client(
                        &value,
                        pg_field.datatype(),
                        self.options.client,
                    )?;
                    self.row.extend_from_slice(&value);
                }
                let size = (self.row.len() - at - 4) as i32;
                self.row[at..at + 4].copy_from_slice(&size.to_be_bytes());
            }
            return Ok(());
        }
        let mut text = BytesMut::new();
        match value.to_sql_text(pg_field.datatype(), &mut text, pg_field.format_options())? {
            IsNull::Yes => self.text_field(None, true),
            IsNull::No => self.text_field(Some(&text), true),
        }
        Ok(())
    }

    fn take_row(&mut self) -> Bytes {
        if self.options.format != Format::Binary {
            self.row.put_u8(b'\n');
        }
        self.fields = 0;
        self.row.split().freeze()
    }
}

#[cfg(test)]
mod tests {
    use arrow_pg::datatypes::arrow_schema_to_pg_fields;
    use datafusion::arrow::array::{Array, AsArray, StringArray};
    use datafusion::arrow::compute::concat_batches;
    use datafusion::arrow::datatypes::Int32Type;
    use datafusion::sql::sqlparser::ast::Statement;
    use pgwire::api::portal::Format as WireFormat;

    use super::*;
    use crate::types::PgType;

    fn options(sql: &str) -> Result<Options> {
        let statement = crate::ddl::parse(sql)?.remove(0);
        let Statement::Copy {
            options,
            legacy_options,
            to,
            ..
        } = statement
        else {
            panic!("not a COPY: {sql}");
        };
        Options::new(&options, &legacy_options, to, Client::Utf8)
    }

    /// The SQLSTATE the client gets.
    fn code(e: &anyhow::Error) -> String {
        crate::server::error_info(e).code
    }

    fn text_columns(n: usize) -> Vec<Column> {
        (0..n)
            .map(|i| Column {
                name: format!("c{i}"),
                attnum: i as i16 + 1,
                ty: PgType::Text,
                not_null: false,
                default: None,
                auto_increment: false,
                missing: None,
                generated: None,
                domain: None,
            })
            .collect()
    }

    /// The rows COPY FROM reads from `data`, handed over in `pieces` bytes at a time.
    fn decode(
        sql: &str,
        columns: usize,
        data: &[u8],
        pieces: usize,
    ) -> Result<Vec<Vec<Option<String>>>> {
        let mut decoder = Decoder::new(options(sql)?, text_columns(columns), "t");
        let mut batches = Vec::new();
        for piece in data.chunks(pieces.max(1)) {
            batches.extend(decoder.feed(piece)?);
        }
        batches.extend(decoder.finish()?);
        let mut rows = Vec::new();
        for batch in batches {
            for r in 0..batch.num_rows() {
                rows.push(
                    batch
                        .columns()
                        .iter()
                        .map(|c| {
                            let c = c.as_string::<i32>();
                            c.is_valid(r).then(|| c.value(r).to_owned())
                        })
                        .collect(),
                );
            }
        }
        Ok(rows)
    }

    /// Every way of splitting `data` into CopyData messages reads the same rows.
    fn decode_all_splits(sql: &str, columns: usize, data: &[u8]) -> Vec<Vec<Option<String>>> {
        let whole = decode(sql, columns, data, data.len()).unwrap();
        for pieces in 1..data.len() {
            assert_eq!(
                decode(sql, columns, data, pieces).unwrap(),
                whole,
                "{pieces} bytes at a time"
            );
        }
        whole
    }

    fn row(values: &[Option<&str>]) -> Vec<Option<String>> {
        values.iter().map(|v| v.map(str::to_owned)).collect()
    }

    // Clients write options in both syntaxes: psql passes \copy's through, psycopg2's copy_from
    // writes the pre-9.0 one, asyncpg the parenthesized one.
    #[test]
    fn options_are_read_and_checked_as_postgres_does() {
        let o = options("COPY t FROM STDIN").unwrap();
        assert_eq!(
            (o.format, o.delimiter, o.null.as_str()),
            (Format::Text, b'\t', "\\N")
        );
        let o = options("COPY t FROM STDIN WITH CSV HEADER").unwrap();
        assert_eq!(
            (o.format, o.delimiter, o.null.as_str(), o.header),
            (Format::Csv, b',', "", Header::Yes)
        );
        let o = options("COPY t (a) FROM stdin WITH DELIMITER AS '|' NULL AS 'nil'").unwrap();
        assert_eq!((o.delimiter, o.null.as_str()), (b'|', "nil"));
        let o = options("COPY t FROM STDIN (FORMAT binary)").unwrap();
        assert_eq!(o.format, Format::Binary);
        let o = options("COPY t TO STDOUT (FORMAT csv, QUOTE '''', ESCAPE '\\')").unwrap();
        assert_eq!((o.quote, o.escape), (b'\'', b'\\'));

        for (sql, sqlstate) in [
            ("COPY t FROM STDIN (FORMAT parquet)", "22023"),
            ("COPY t FROM STDIN (FORMAT binary, DELIMITER ',')", "42601"),
            ("COPY t FROM STDIN (FORMAT binary, NULL 'x')", "42601"),
            ("COPY t FROM STDIN (FORMAT binary, HEADER true)", "0A000"),
            ("COPY t FROM STDIN (QUOTE '\"')", "0A000"),
            ("COPY t FROM STDIN (DELIMITER ',', DELIMITER ';')", "42601"),
            ("COPY t FROM STDIN (DELIMITER 'a')", "22023"),
            ("COPY t FROM STDIN (FORMAT csv, DELIMITER '\"')", "22023"),
            ("COPY t FROM STDIN (NULL 'a\tb')", "22023"),
            ("COPY t FROM STDIN (FORCE_NOT_NULL (a))", "0A000"),
        ] {
            assert_eq!(code(&options(sql).unwrap_err()), sqlstate, "{sql}");
        }
    }

    #[test]
    fn text_rows_decode_escapes_and_tell_null_from_text() {
        let data = b"1\tabc\n2\t\\N\n3\ta\\tb\\\\c\\nd\n4\t\\101\\x42\\q\n5\t\n\\.\nignored\tafter the end\n";
        assert_eq!(
            decode_all_splits("COPY t FROM STDIN", 2, data),
            [
                row(&[Some("1"), Some("abc")]),
                row(&[Some("2"), None]),
                row(&[Some("3"), Some("a\tb\\c\nd")]),
                row(&[Some("4"), Some("ABq")]),
                row(&[Some("5"), Some("")]),
            ]
        );
        // As in Postgres 17, `\.` ends the data after what comes before it on its line, and lines
        // end as the first does: \r alone, or \r\n.
        assert_eq!(
            decode_all_splits("COPY t FROM STDIN", 2, b"1\tlast\\.\nignored\tx\n"),
            [row(&[Some("1"), Some("last")])]
        );
        assert_eq!(
            decode_all_splits("COPY t FROM STDIN", 2, b"1\ta\r2\tb\r\\.\r"),
            [row(&[Some("1"), Some("a")]), row(&[Some("2"), Some("b")])]
        );
        assert_eq!(
            decode_all_splits("COPY t FROM STDIN", 2, b"1\ta\r\n2\tb\r\n"),
            [row(&[Some("1"), Some("a")]), row(&[Some("2"), Some("b")])]
        );
        for (data, message) in [
            (
                &b"1\ta\n2\tb\r\n"[..],
                "literal carriage return found in data",
            ),
            (b"1\ta\r\n2\tb\n", "literal newline found in data"),
            (b"1\ta\n\\.x\n", "end-of-copy marker corrupt"),
            (b"1\ta\n\\.", "end-of-copy marker corrupt"),
            (
                b"1\ta\n\\.\r\n",
                "end-of-copy marker does not match previous newline style",
            ),
        ] {
            let e = decode("COPY t FROM STDIN", 2, data, 1).unwrap_err();
            let info = crate::server::error_info(&e);
            assert_eq!(
                (
                    info.code.as_str(),
                    info.message.as_str(),
                    info.where_context.as_deref()
                ),
                ("22P04", message, Some("COPY t, line 2")),
                "{data:?}"
            );
        }
        // The last line needs no newline; a header line is skipped.
        let data = b"a|b\nx|y\nz|\\N";
        assert_eq!(
            decode_all_splits("COPY t FROM STDIN (DELIMITER '|', HEADER true)", 2, data),
            [row(&[Some("x"), Some("y")]), row(&[Some("z"), None])]
        );
        // An escaped newline is data, not the end of the row.
        assert_eq!(
            decode_all_splits("COPY t FROM STDIN", 1, b"two\\\nlines\n"),
            [row(&[Some("two\nlines")])]
        );
    }

    // A quoted empty string and an unquoted empty field are different values in CSV: text and NULL.
    #[test]
    fn csv_rows_follow_quoting() {
        let data =
            b"h1,h2\n1,\"a,b\"\n2,\"\"\n3,\n4,\"x\"\"y\"\n5,\"multi\r\nline\"\n6,ab\"c,d\"e\n";
        assert_eq!(
            decode_all_splits("COPY t FROM STDIN (FORMAT csv, HEADER true)", 2, data),
            [
                row(&[Some("1"), Some("a,b")]),
                row(&[Some("2"), Some("")]),
                row(&[Some("3"), None]),
                row(&[Some("4"), Some("x\"y")]),
                row(&[Some("5"), Some("multi\r\nline")]),
                row(&[Some("6"), Some("abc,de")]),
            ]
        );
        let data = b"1,\"a\\\"b\\\\\"\n";
        assert_eq!(
            decode_all_splits("COPY t FROM STDIN (FORMAT csv, ESCAPE '\\')", 2, data),
            [row(&[Some("1"), Some("a\"b\\")])]
        );
        let e = decode("COPY t FROM STDIN (FORMAT csv)", 2, b"1,\"open\n", 64).unwrap_err();
        assert_eq!(code(&e), "22P04");
        // `\.` is data unless alone on its line; Postgres counts the lines inside quotes once a
        // line has ended.
        assert_eq!(
            decode_all_splits(
                "COPY t FROM STDIN (FORMAT csv)",
                2,
                b"\\.x,\\.\n\\.\nnot,read\n"
            ),
            [row(&[Some("\\.x"), Some("\\.")])]
        );
        let e = decode(
            "COPY t FROM STDIN (FORMAT csv)",
            1,
            b"a\n\"b\nc\"\nd\re\n",
            64,
        )
        .unwrap_err();
        let info = crate::server::error_info(&e);
        assert_eq!(
            (info.message.as_str(), info.where_context.as_deref()),
            (
                "unquoted carriage return found in data",
                Some("COPY t, line 4")
            )
        );
    }

    // Postgres 17's ON_ERROR and LOG_VERBOSITY, which sqlparser cannot parse, with Postgres's
    // SQLSTATEs (checked on Postgres 17).
    #[test]
    fn on_error_is_read_as_postgres_17_does() {
        let o = options("COPY t FROM STDIN (FORMAT csv, on_error 'IGNORE', LOG_VERBOSITY verbose)")
            .unwrap();
        assert!(o.ignore_errors && o.verbose && o.format == Format::Csv);
        let o = options("COPY t FROM STDIN WITH (ON_ERROR stop)").unwrap();
        assert!(!o.ignore_errors && !o.verbose);
        for (sql, sqlstate) in [
            ("COPY t FROM STDIN (ON_ERROR nope)", "22023"),
            ("COPY t TO STDOUT (ON_ERROR stop)", "22023"),
            (
                "COPY t FROM STDIN (ON_ERROR stop, ON_ERROR ignore)",
                "42601",
            ),
            (
                "COPY t FROM STDIN (FORMAT binary, ON_ERROR ignore)",
                "42601",
            ),
            ("COPY t FROM STDIN (LOG_VERBOSITY silent)", "22023"),
            ("COPY t FROM STDIN (ON_ERROR)", "42601"),
            (
                "COPY t FROM STDIN (FORCE_NULL (\"strata on_error=ignore\"))",
                "0A000",
            ),
        ] {
            assert_eq!(code(&options(sql).unwrap_err()), sqlstate, "{sql}");
        }
        // Only the option list is rewritten, not a column of that name in the query, nor the
        // next statement.
        let statement = crate::ddl::parse(
            "COPY (SELECT a, on_error FROM t) TO STDOUT (FORMAT csv); SELECT 'on_error x'",
        )
        .unwrap();
        assert!(
            (statement[0].to_string()).starts_with("COPY (SELECT a, on_error FROM t) TO STDOUT")
        );
        assert_eq!(statement[1].to_string(), "SELECT 'on_error x'");
        let o = options("COPY (SELECT a, on_error FROM t) TO STDOUT (FORMAT csv)").unwrap();
        assert_eq!(o.format, Format::Csv);
    }

    #[test]
    fn on_error_ignore_skips_the_rows_a_value_of_does_not_convert() {
        let mut columns = text_columns(3);
        columns[0].ty = PgType::Int4;
        columns[1].ty = PgType::Float8;
        let sql = "COPY t FROM STDIN (FORMAT csv, HEADER, ON_ERROR ignore, LOG_VERBOSITY verbose)";
        let long = "y".repeat(120);
        let data = format!("k,f,t\n1,1.5,a\n2,x,b\n99999999999,{long},c\n4,,d\n");
        let mut decoder = Decoder::new(options(sql).unwrap(), columns, "t");
        let mut batches = decoder.feed(data.as_bytes()).unwrap();
        batches.extend(decoder.finish().unwrap());
        let batch = concat_batches(&decoder.schema(), &batches).unwrap();
        let k: Vec<_> = batch.column(0).as_primitive::<Int32Type>().iter().collect();
        assert_eq!(k, [Some(1), Some(4)]);
        let notices: Vec<String> = decoder.take_notices().into_iter().map(|n| n.0).collect();
        assert_eq!(
            notices,
            [
                "skipping row due to data type incompatibility at line 3 for column \"c1\": \"x\""
                    .to_owned(),
                // The first value that does not convert, cut at 100 bytes.
                "skipping row due to data type incompatibility at line 4 for column \"c0\": \
                 \"99999999999\""
                    .to_owned(),
                "2 rows were skipped due to data type incompatibility".to_owned(),
            ]
        );
        assert_eq!(printout(&long), format!("{}...", &long[..100]));
    }

    #[test]
    fn rows_must_hold_every_column() {
        // Postgres's CONTEXT: the line, and its text once it has been read.
        for (data, code, message, context) in [
            (
                &b"0\t0\n1\n"[..],
                "22P04",
                "missing data for column \"c1\"",
                "COPY t, line 2: \"1\"",
            ),
            (
                b"1\t2\t3\n",
                "22P04",
                "extra data after last expected column",
                "COPY t, line 1: \"1\t2\t3\"",
            ),
            (
                b"\\xff\t\n",
                "22021",
                "invalid byte sequence for encoding \"UTF8\": 0xff",
                "COPY t, line 1: \"\\xff\t\"",
            ),
            (
                b"a\tb\nc\xe4\x41\tb\n",
                "22021",
                "invalid byte sequence for encoding \"UTF8\": 0xe4 0x41 0x09",
                "COPY t, line 2",
            ),
            (
                b"a\tb\nc\0\tb\n",
                "22021",
                "invalid byte sequence for encoding \"UTF8\": 0x00",
                "COPY t, line 2",
            ),
            (
                b"a\tb\xe4",
                "22021",
                "invalid byte sequence for encoding \"UTF8\": 0xe4",
                "COPY t, line 1",
            ),
        ] {
            for pieces in [1, 64] {
                let e = decode("COPY t FROM STDIN", 2, data, pieces).unwrap_err();
                let info = crate::server::error_info(&e);
                assert_eq!(
                    (
                        info.code.as_str(),
                        info.message.as_str(),
                        info.where_context.as_deref()
                    ),
                    (code, message, Some(context)),
                    "{data:?} in pieces of {pieces}"
                );
            }
        }
        // Bytes that are not UTF-8 after the end of the data are not read.
        assert_eq!(
            decode("COPY t FROM STDIN", 1, b"a\n\\.\n\xff", 64)
                .unwrap()
                .len(),
            1
        );
    }

    fn all_types() -> (Vec<Column>, RecordBatch) {
        use datafusion::arrow::array::{
            BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array, Int16Array,
            Int32Array, Int64Array, TimestampMicrosecondArray,
        };
        let types = [
            PgType::Int2,
            PgType::Int4,
            PgType::Int8,
            PgType::Float4,
            PgType::Float8,
            PgType::Text,
            PgType::Bool,
            PgType::Date,
            PgType::Timestamp,
            PgType::TimestampTz,
            PgType::Numeric {
                precision: 28,
                scale: 6,
            },
        ];
        let columns: Vec<Column> = types
            .iter()
            .enumerate()
            .map(|(i, &ty)| Column {
                name: ty.name().to_owned(),
                attnum: i as i16 + 1,
                ty,
                not_null: false,
                default: None,
                auto_increment: false,
                missing: None,
                generated: None,
                domain: None,
            })
            .collect();
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(Int16Array::from(vec![Some(i16::MIN), None, Some(7)])),
            Arc::new(Int32Array::from(vec![Some(i32::MAX), None, Some(-1)])),
            Arc::new(Int64Array::from(vec![Some(i64::MIN), None, Some(0)])),
            Arc::new(Float32Array::from(vec![
                Some(1.5),
                None,
                Some(f32::INFINITY),
            ])),
            Arc::new(Float64Array::from(vec![
                Some(-1e-300),
                None,
                Some(f64::NAN),
            ])),
            Arc::new(StringArray::from(vec![
                Some("tab\tquote\"back\\slash\nnl"),
                None,
                Some(""),
            ])),
            Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
            Arc::new(Date32Array::from(vec![
                Some(-719_162),
                None,
                Some(2_932_896),
            ])),
            Arc::new(TimestampMicrosecondArray::from(vec![
                Some(-62_135_596_800_000_000),
                None,
                Some(1),
            ])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![
                    Some(253_402_300_799_999_999),
                    None,
                    Some(-1),
                ])
                .with_timezone("UTC"),
            ),
            Arc::new(
                Decimal128Array::from(vec![Some(1 - 10_i128.pow(28)), None, Some(1)])
                    .with_precision_and_scale(28, 6)
                    .unwrap(),
            ),
        ];
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|c| Field::new(&c.name, c.ty.arrow(), true))
                .collect::<Vec<_>>(),
        ));
        (columns, RecordBatch::try_new(schema, arrays).unwrap())
    }

    /// COPY TO's output for `batch`, as one byte string.
    fn encode(sql: &str, batch: &RecordBatch) -> Vec<u8> {
        let fields =
            arrow_schema_to_pg_fields(&batch.schema(), &WireFormat::UnifiedText, None).unwrap();
        let mut rows = Rows::new(options(sql).unwrap(), fields.len());
        let schema = batch.schema();
        let mut out = Vec::new();
        out.extend(
            rows.header(schema.fields().iter().map(|f| f.name().as_str()))
                .unwrap_or_default(),
        );
        for row in rows.encode(batch, &fields).unwrap() {
            out.extend(row);
        }
        out.extend(rows.trailer().unwrap_or_default());
        out
    }

    // Binary COPY carries every type's own binary format: what COPY TO writes, COPY FROM reads back
    // unchanged, at the ends of each type's range, split anywhere.
    #[test]
    fn binary_rows_read_back_what_was_written() {
        let (columns, batch) = all_types();
        let data = encode("COPY t TO STDOUT (FORMAT binary)", &batch);
        for pieces in [1, 7, data.len()] {
            let mut decoder = Decoder::new(
                options("COPY t FROM STDIN (FORMAT binary)").unwrap(),
                columns.clone(),
                "t",
            );
            let mut batches = Vec::new();
            for piece in data.chunks(pieces) {
                batches.extend(decoder.feed(piece).unwrap());
            }
            batches.extend(decoder.finish().unwrap());
            assert_eq!(batches.len(), 1);
            for (read, written) in batches[0].columns().iter().zip(batch.columns()) {
                // NaN != NaN as values; compare the bits through the array data.
                assert_eq!(
                    read.to_data(),
                    written.to_data(),
                    "{pieces} bytes at a time"
                );
            }
        }
        let mut decoder = Decoder::new(
            options("COPY t FROM STDIN (FORMAT binary)").unwrap(),
            columns,
            "t",
        );
        let e = decoder
            .feed(b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0\0\x02")
            .unwrap_err();
        assert_eq!(code(&e), "22P04");
    }

    // psycopg 3 parses each CopyData message as exactly one row, the file header in the first: a
    // header of its own read as a row of garbage (T9).
    #[test]
    fn binary_messages_split_as_postgres_does() {
        let (_, batch) = all_types();
        let fields =
            arrow_schema_to_pg_fields(&batch.schema(), &WireFormat::UnifiedText, None).unwrap();
        let binary = options("COPY t TO STDOUT (FORMAT binary)").unwrap();
        let header = SIGNATURE.len() + 8;
        let count = (fields.len() as i16).to_be_bytes();

        let mut rows = Rows::new(binary.clone(), fields.len());
        assert!(rows.header(std::iter::empty()).is_none());
        let messages = rows.encode(&batch, &fields).unwrap();
        assert_eq!(messages.len(), batch.num_rows());
        assert!(messages[0].starts_with(SIGNATURE));
        assert_eq!(messages[0][header..header + 2], count);
        assert_eq!(messages[1][..2], count);
        assert_eq!(rows.trailer().unwrap(), [0xff, 0xff][..]);

        // No rows: the header goes out with the trailer.
        let mut rows = Rows::new(binary, fields.len());
        assert!(rows.header(std::iter::empty()).is_none());
        let trailer = rows.trailer().unwrap();
        assert_eq!(trailer.len(), header + 2);
        assert!(trailer.starts_with(SIGNATURE) && trailer.ends_with(&[0xff, 0xff]));
    }

    #[test]
    fn text_and_csv_write_as_postgres_does() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b,c", DataType::Utf8, true),
        ]));
        let a: ArrayRef = Arc::new(StringArray::from(vec![
            Some("t\tb\\s\u{8}"),
            Some(""),
            None,
            Some("q\"u,o\nte"),
        ]));
        let b: ArrayRef = Arc::new(StringArray::from(vec![
            Some("plain"),
            Some("\\."),
            Some("\\N"),
            Some("x"),
        ]));
        let batch = RecordBatch::try_new(schema, vec![a, b]).unwrap();
        assert_eq!(
            String::from_utf8(encode("COPY t TO STDOUT (HEADER true)", &batch)).unwrap(),
            "a\tb,c\nt\\tb\\\\s\\b\tplain\n\t\\\\.\n\\N\t\\\\N\nq\"u,o\\nte\tx\n"
        );
        // An empty string is quoted to tell it from NULL; `\.` alone only when it is the whole row.
        assert_eq!(
            String::from_utf8(encode("COPY t TO STDOUT (FORMAT csv, HEADER true)", &batch))
                .unwrap(),
            "a,\"b,c\"\nt\tb\\s\u{8},plain\n\"\",\\.\n,\\N\n\"q\"\"u,o\nte\",x\n"
        );
    }

    // What COPY TO writes, COPY FROM reads back as the same values, NULLs and empty strings apart.
    // (Text format with NULL '' cannot tell them apart, in Postgres as well: it never quotes.)
    #[test]
    fn text_and_csv_read_back_what_was_written() {
        let (_, batch) = all_types();
        let text = batch.project(&[5]).unwrap();
        for sql in [
            "",
            " (FORMAT csv)",
            " (FORMAT csv, HEADER true)",
            " (DELIMITER ',', NULL 'nil')",
        ] {
            let data = encode(&format!("COPY t TO STDOUT{sql}"), &text);
            let read = decode_all_splits(&format!("COPY t FROM STDIN{sql}"), 1, &data);
            let column = text.column(0).as_string::<i32>();
            let written: Vec<_> = column.iter().map(|v| vec![v.map(str::to_owned)]).collect();
            assert_eq!(read, written, "{sql}");
        }
    }

    // Options::resolve lets every encoding but MULE_INTERNAL through: each needs its conversion,
    // or its data would go unconverted as UTF-8's.
    #[test]
    fn every_encoding_converts() {
        for clean in [
            "big5",
            "euccn",
            "eucjis2004",
            "eucjp",
            "euckr",
            "euctw",
            "gb18030",
            "gbk",
            "johab",
            "sjis",
            "shiftjis2004",
            "uhc",
            "latin1",
            "latin2",
            "latin3",
            "latin4",
            "latin5",
            "latin6",
            "latin7",
            "latin8",
            "latin9",
            "latin10",
            "iso88595",
            "iso88596",
            "iso88597",
            "iso88598",
            "win1250",
            "win1251",
            "win1252",
            "win1253",
            "win1254",
            "win1255",
            "win1256",
            "win1257",
            "win1258",
            "win866",
            "win874",
            "koi8r",
            "koi8u",
        ] {
            let name = encoding(clean).unwrap();
            assert!(Conversion::of(name).is_some(), "{name}");
        }
    }

    // A multibyte ENCODING's data split anywhere, inside a character too, reads the same rows. What
    // does not convert fails the COPY once 16 bytes from it have come, as Postgres's
    // CopyConvertBuf decides, not only at the end of the data: the rest of a large COPY after an
    // invalid byte is not kept.
    #[test]
    fn multibyte_encodings_convert_in_pieces() {
        let sql = "COPY t FROM STDIN (ENCODING 'sjis')";
        let rows = decode_all_splits(sql, 2, b"1\t\x82\xa0\x95\x5c\n2\t\x95\x5c\\n\n");
        assert_eq!(
            rows,
            vec![
                row(&[Some("1"), Some("あ表")]),
                row(&[Some("2"), Some("表\n")])
            ]
        );
        let mut decoder = Decoder::new(options(sql).unwrap(), text_columns(2), "t");
        decoder.feed(b"1\t\x81\x20xxxxxxxxxxxxx").unwrap();
        let e = decoder.feed(b"x").unwrap_err();
        let info = crate::server::error_info(&e);
        assert_eq!(
            (info.code.as_str(), info.message.as_str()),
            (
                "22021",
                "invalid byte sequence for encoding \"SJIS\": 0x81 0x20"
            )
        );
    }
}
