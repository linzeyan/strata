//! The default text search parser (6h-6h): wparser_def.c's state machine (TParserGet), its
//! tables converted from Postgres 17's, and its character classes past ASCII as the leaves'
//! glibc gives them in en_US.UTF-8 (iswalpha, p_isspecial, towlower), measured on meta's
//! Postgres 17.8 code point by code point: Unicode's own classes differ from glibc's in
//! hundreds of letters and digits.

use crate::server::Refusal;
use crate::tsearch::{
    Lexeme, MAXENTRYPOS, MAXNUMPOS, MAXSTRLEN, MAXSTRPOS, Op, QueryParser, Syntax, Tsquery,
    Tsvector, is_space, limit_pos,
};

/// The default parser's token types, by number less one: tok_alias and lex_descr
/// (ts_token_type('default')).
pub const TOKEN_TYPES: [(&str, &str); 23] = [
    ("asciiword", "Word, all ASCII"),
    ("word", "Word, all letters"),
    ("numword", "Word, letters and digits"),
    ("email", "Email address"),
    ("url", "URL"),
    ("host", "Host"),
    ("sfloat", "Scientific notation"),
    ("version", "Version number"),
    ("hword_numpart", "Hyphenated word part, letters and digits"),
    ("hword_part", "Hyphenated word part, all letters"),
    ("hword_asciipart", "Hyphenated word part, all ASCII"),
    ("blank", "Space symbols"),
    ("tag", "XML tag"),
    ("protocol", "Protocol head"),
    ("numhword", "Hyphenated word, letters and digits"),
    ("asciihword", "Hyphenated word, all ASCII"),
    ("hword", "Hyphenated word, all letters"),
    ("url_path", "URL path"),
    ("file", "File or path name"),
    ("float", "Decimal notation"),
    ("int", "Signed integer"),
    ("uint", "Unsigned integer"),
    ("entity", "XML entity"),
];

/// Token types, as wparser_def.c numbers them (ts_token_type('default')).
pub const ASCIIWORD: u8 = 1;
pub const WORD: u8 = 2;
pub const NUMWORD: u8 = 3;
pub const EMAIL: u8 = 4;
pub const URL: u8 = 5;
pub const HOST: u8 = 6;
pub const SCIENTIFIC: u8 = 7;
pub const VERSIONNUMBER: u8 = 8;
pub const NUMPARTHWORD: u8 = 9;
pub const PARTHWORD: u8 = 10;
pub const ASCIIPARTHWORD: u8 = 11;
pub const SPACE: u8 = 12;
pub const TAG: u8 = 13;
pub const PROTOCOL: u8 = 14;
pub const NUMHWORD: u8 = 15;
pub const ASCIIHWORD: u8 = 16;
pub const HWORD: u8 = 17;
pub const URLPATH: u8 = 18;
pub const FILEPATH: u8 = 19;
pub const DECIMAL: u8 = 20;
pub const SIGNEDINT: u8 = 21;
pub const UNSIGNEDINT: u8 = 22;
pub const XMLENTITY: u8 = 23;

/// A state's test of the character at the parser's position (the p_is* functions).
#[derive(Clone, Copy, Debug)]
enum Test {
    Eof,
    Eq(u8),
    Ignore,
    AsciiLetter,
    Alpha,
    Alnum,
    NotAlnum,
    Digit,
    Space,
    Special,
    Host,
    UrlPath,
    StopHost,
    UrlChar,
    Xdigit,
    Any,
}

#[derive(Clone, Copy, Debug)]
enum Special {
    Tags,
    Furl,
    Hyphen,
    VerVersion,
}

const A_NEXT: u16 = 0x0000;
const A_BINGO: u16 = 0x0001;
const A_POP: u16 = 0x0002;
const A_PUSH: u16 = 0x0004;
const A_RERUN: u16 = 0x0008;
const A_CLEAR: u16 = 0x0010;
const A_MERGE: u16 = 0x0020;
const A_CLRALL: u16 = 0x0040;

/// TParserStateActionItem: where its test holds, the action's flags, its next state, the type
/// of the token it ends and its special handler.
struct Action {
    test: Test,
    flags: u16,
    to: Option<State>,
    ty: u8,
    special: Option<Special>,
}

/// TParserPosition: poschar is left out, which only indexed the wide string.
#[derive(Clone, Copy, Debug)]
struct Position {
    posbyte: usize,
    charlen: usize,
    lenbytetoken: usize,
    lenchartoken: usize,
    state: State,
    /// The action of `state` that pushed the position above, which a POP resumes after.
    pushed_at: Option<usize>,
}

impl Position {
    fn new(state: State) -> Self {
        Position {
            posbyte: 0,
            charlen: 0,
            lenbytetoken: 0,
            lenchartoken: 0,
            state,
            pushed_at: None,
        }
    }
}

/// TParser over a text: prsd_start, then `next_token` as prsd_nexttoken.
pub struct Parser<'a> {
    text: &'a str,
    stack: Vec<Position>,
    ignore: bool,
    wanthost: bool,
    token: usize,
    lenbytetoken: usize,
    lenchartoken: usize,
    ty: u8,
}

fn in_ranges(ranges: &[(u32, u32)], c: char) -> bool {
    let c = c as u32;
    ranges
        .binary_search_by(|&(lo, hi)| match () {
            _ if hi < c => std::cmp::Ordering::Less,
            _ if lo > c => std::cmp::Ordering::Greater,
            _ => std::cmp::Ordering::Equal,
        })
        .is_ok()
}

/// iswalpha in en_US.UTF-8.
pub fn is_alpha(c: char) -> bool {
    match c.is_ascii() {
        true => c.is_ascii_alphabetic(),
        false => in_ranges(ALPHA, c),
    }
}

/// p_isspecial of a character that is not alpha: one of no display width (pg_dsplen), or a
/// spacing combining mark of its list. None in ASCII.
fn is_special(c: char) -> bool {
    !c.is_ascii() && in_ranges(SPECIAL, c)
}

/// towlower in en_US.UTF-8, one character for one, as str_tolower lowers a text.
pub fn to_lower(c: char) -> char {
    if c.is_ascii() {
        return c.to_ascii_lowercase();
    }
    match LOWER.binary_search_by_key(&(c as u32), |&(from, _)| from) {
        Ok(i) => char::from_u32(LOWER[i].1).unwrap_or(c),
        Err(_) => c,
    }
}

/// str_tolower of the database's collation.
pub fn lower(text: &str) -> String {
    text.chars().map(to_lower).collect()
}

impl<'a> Parser<'a> {
    pub fn new(text: &'a str) -> Self {
        Parser {
            text,
            stack: vec![Position::new(State::Base)],
            ignore: false,
            wanthost: false,
            token: 0,
            lenbytetoken: 0,
            lenchartoken: 0,
            ty: 0,
        }
    }

    /// The next token: its type and its text; None past the last.
    pub fn next_token(&mut self) -> Option<(u8, &'a str)> {
        if !self.get() {
            return None;
        }
        Some((
            self.ty,
            &self.text[self.token..self.token + self.lenbytetoken],
        ))
    }

    fn top(&mut self) -> &mut Position {
        self.stack.last_mut().expect("a parser has a position")
    }

    fn test(&mut self, test: Test) -> bool {
        let p = *self.top();
        let bytes = self.text.as_bytes();
        let byte = || bytes[p.posbyte];
        let ch = match p.charlen {
            0 => None,
            _ => self.text[p.posbyte..].chars().next(),
        };
        let is = |f: fn(char) -> bool| ch.is_some_and(f);
        match test {
            Test::Eof => p.posbyte == self.text.len() || p.charlen == 0,
            Test::Eq(c) => p.charlen == 1 && byte() == c,
            Test::Ignore => self.ignore,
            Test::AsciiLetter => p.charlen == 1 && byte().is_ascii_alphabetic(),
            Test::Alpha => is(is_alpha),
            Test::Alnum => is(|c| is_alpha(c) || c.is_ascii_digit()),
            Test::NotAlnum => !is(|c| is_alpha(c) || c.is_ascii_digit()),
            // iswdigit and iswxdigit: ASCII's only.
            Test::Digit => is(|c| c.is_ascii_digit()),
            Test::Space => is(is_space),
            Test::Special => is(is_special),
            Test::Host => self.sub_token(false),
            Test::UrlPath => self.sub_token(true),
            Test::StopHost => std::mem::take(&mut self.wanthost),
            // No spaces, controls or what RFC 3986 disallows.
            Test::UrlChar => {
                p.charlen == 1
                    && (0x21..0x7f).contains(&byte())
                    && !b"\"<>\\^`{|}".contains(&byte())
            }
            Test::Xdigit => is(|c| c.is_ascii_hexdigit()),
            Test::Any => true,
        }
    }

    /// p_ishost and p_isURLPath: a parser of the rest of the text, wanting a host or starting
    /// in a URL's path, whose token of that type this one's takes.
    fn sub_token(&mut self, path: bool) -> bool {
        let at = self.top().posbyte;
        let mut sub = Parser::new(&self.text[at..]);
        let want = match path {
            true => {
                sub.stack.push(Position::new(State::InURLPathFirst));
                URLPATH
            }
            false => {
                sub.wanthost = true;
                HOST
            }
        };
        if !(sub.get() && sub.ty == want) {
            return false;
        }
        let charlen = sub.top().charlen;
        let p = self.top();
        p.posbyte += sub.lenbytetoken;
        p.lenbytetoken += sub.lenbytetoken;
        p.lenchartoken += sub.lenchartoken;
        p.charlen = charlen;
        true
    }

    fn special(&mut self, special: Special) {
        match special {
            Special::Tags => {
                let len = self.top().lenchartoken;
                let token = &self.text.as_bytes()[self.token..];
                let is = |tag: &str| {
                    token.len() >= tag.len()
                        && token[..tag.len()].eq_ignore_ascii_case(tag.as_bytes())
                };
                match len {
                    8 if is("</script") => self.ignore = false,
                    7 if is("</style") => self.ignore = false,
                    7 if is("<script") => self.ignore = true,
                    6 if is("<style") => self.ignore = true,
                    _ => {}
                }
            }
            Special::Furl => {
                self.wanthost = true;
                let p = self.top();
                p.posbyte -= p.lenbytetoken;
            }
            Special::Hyphen => {
                let p = self.top();
                p.posbyte -= p.lenbytetoken;
            }
            Special::VerVersion => {
                let p = self.top();
                p.posbyte -= p.lenbytetoken;
                p.lenbytetoken = 0;
                p.lenchartoken = 0;
            }
        }
    }

    /// TParserGet.
    fn get(&mut self) -> bool {
        let len = self.text.len();
        if self.top().posbyte >= len {
            return false;
        }
        self.token = self.top().posbyte;
        self.top().pushed_at = None;
        let mut flags = None;
        while self.top().posbyte <= len {
            let at = self.top().posbyte;
            self.top().charlen = match at == len {
                true => 0,
                false => self.text[at..].chars().next().map_or(1, char::len_utf8),
            };
            let state = self.top().state;
            // After a POP, the test after the one that pushed.
            let first = self.top().pushed_at.take().map_or(0, |i| i + 1);
            let actions = ACTIONS[state as usize];
            let mut i = first;
            while !self.test(actions[i].test) {
                i += 1;
            }
            let action = &actions[i];
            if let Some(special) = action.special {
                self.special(special);
            }
            if action.flags & A_BINGO != 0 {
                let p = self.stack.last_mut().expect("a parser has a position");
                self.lenbytetoken = p.lenbytetoken;
                self.lenchartoken = p.lenchartoken;
                p.lenbytetoken = 0;
                p.lenchartoken = 0;
                self.ty = action.ty;
            }
            if action.flags & A_POP != 0 {
                self.stack.pop();
            } else if action.flags & A_PUSH != 0 {
                self.top().pushed_at = Some(i);
                let p = Position {
                    pushed_at: None,
                    ..*self.top()
                };
                self.stack.push(p);
            } else if action.flags & A_CLEAR != 0 {
                let below = self.stack.len() - 2;
                self.stack.remove(below);
            } else if action.flags & A_CLRALL != 0 {
                let top = *self.top();
                self.stack.clear();
                self.stack.push(top);
            } else if action.flags & A_MERGE != 0 {
                let merged = self.stack.pop().expect("a pushed position");
                let p = self.top();
                p.posbyte = merged.posbyte;
                p.charlen = merged.charlen;
                p.lenbytetoken = merged.lenbytetoken;
                p.lenchartoken = merged.lenchartoken;
            }
            if let Some(to) = action.to {
                self.top().state = to;
            }
            flags = Some(action.flags);
            if action.flags & A_BINGO != 0
                || (self.top().posbyte >= len && action.flags & A_RERUN == 0)
            {
                break;
            }
            if action.flags & (A_RERUN | A_POP) != 0 {
                continue;
            }
            let p = self.top();
            if p.charlen != 0 {
                p.posbyte += p.charlen;
                p.lenbytetoken += p.charlen;
                p.lenchartoken += 1;
            }
        }
        flags.is_some_and(|f| f & A_BINGO != 0)
    }
}

#[rustfmt::skip]
mod tables;
use tables::{ACTIONS, ALPHA, LOWER, SPECIAL, State};

// ---------------------------------------------------------------------------------------------
// Configurations and their dictionaries (ts_parse.c, to_tsany.c, dict_snowball.c)

/// The text search configurations, all of the default parser: Postgres's `simple` and its 28
/// snowball ones, each stemming with the algorithm Postgres 17 generates its C from (src/snowball).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Config {
    Simple,
    Arabic,
    Armenian,
    Basque,
    Catalan,
    Danish,
    Dutch,
    English,
    Finnish,
    French,
    German,
    Greek,
    Hindi,
    Hungarian,
    Indonesian,
    Irish,
    Italian,
    Lithuanian,
    Nepali,
    Norwegian,
    Portuguese,
    Romanian,
    Russian,
    Serbian,
    Spanish,
    Swedish,
    Tamil,
    Turkish,
    Yiddish,
}

/// A dictionary: `simple`, or a language's `_stem` (a configuration's other than Simple).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Dictionary {
    Simple,
    Stem(Config),
}

/// The configurations, with their pg_ts_config oids and their dictionaries' pg_ts_dict oids.
const CONFIGS: [(Config, &str, i64, i64); 29] = [
    (Config::Simple, "simple", 3748, 3765),
    (Config::Arabic, "arabic", 13164, 13163),
    (Config::Armenian, "armenian", 13166, 13165),
    (Config::Basque, "basque", 13168, 13167),
    (Config::Catalan, "catalan", 13170, 13169),
    (Config::Danish, "danish", 13172, 13171),
    (Config::Dutch, "dutch", 13174, 13173),
    (Config::English, "english", 13176, 13175),
    (Config::Finnish, "finnish", 13178, 13177),
    (Config::French, "french", 13180, 13179),
    (Config::German, "german", 13182, 13181),
    (Config::Greek, "greek", 13184, 13183),
    (Config::Hindi, "hindi", 13186, 13185),
    (Config::Hungarian, "hungarian", 13188, 13187),
    (Config::Indonesian, "indonesian", 13190, 13189),
    (Config::Irish, "irish", 13192, 13191),
    (Config::Italian, "italian", 13194, 13193),
    (Config::Lithuanian, "lithuanian", 13196, 13195),
    (Config::Nepali, "nepali", 13198, 13197),
    (Config::Norwegian, "norwegian", 13200, 13199),
    (Config::Portuguese, "portuguese", 13202, 13201),
    (Config::Romanian, "romanian", 13204, 13203),
    (Config::Russian, "russian", 13206, 13205),
    (Config::Serbian, "serbian", 13208, 13207),
    (Config::Spanish, "spanish", 13210, 13209),
    (Config::Swedish, "swedish", 13212, 13211),
    (Config::Tamil, "tamil", 13214, 13213),
    (Config::Turkish, "turkish", 13216, 13215),
    (Config::Yiddish, "yiddish", 13218, 13217),
];

/// The stop words of each language Postgres has a file of (tsearch_data/*.stop, copied from
/// meta's Postgres 17.8), as readstoplist reads them: each line's first word.
static STOP_WORDS: std::sync::LazyLock<
    std::collections::HashMap<Config, std::collections::HashSet<&'static str>>,
> = std::sync::LazyLock::new(|| {
    [
        (Config::Danish, include_str!("tsparser/danish.stop")),
        (Config::Dutch, include_str!("tsparser/dutch.stop")),
        (Config::English, include_str!("tsparser/english.stop")),
        (Config::Finnish, include_str!("tsparser/finnish.stop")),
        (Config::French, include_str!("tsparser/french.stop")),
        (Config::German, include_str!("tsparser/german.stop")),
        (Config::Hungarian, include_str!("tsparser/hungarian.stop")),
        (Config::Italian, include_str!("tsparser/italian.stop")),
        (Config::Nepali, include_str!("tsparser/nepali.stop")),
        (Config::Norwegian, include_str!("tsparser/norwegian.stop")),
        (Config::Portuguese, include_str!("tsparser/portuguese.stop")),
        (Config::Russian, include_str!("tsparser/russian.stop")),
        (Config::Spanish, include_str!("tsparser/spanish.stop")),
        (Config::Swedish, include_str!("tsparser/swedish.stop")),
        (Config::Turkish, include_str!("tsparser/turkish.stop")),
    ]
    .into_iter()
    .map(|(c, file)| {
        (
            c,
            file.lines()
                .filter_map(|l| l.split_whitespace().next())
                .collect(),
        )
    })
    .collect()
});

/// An identifier of a qualified name: downcased (ASCII's) unless quoted.
fn identifier(part: &str) -> String {
    let part = part.trim();
    match part.strip_prefix('"').and_then(|p| p.strip_suffix('"')) {
        Some(quoted) => quoted.replace("\"\"", "\""),
        None => part.to_ascii_lowercase(),
    }
}

/// A name of pg_catalog's, qualified or not (the search path finds pg_catalog's): None for
/// another schema's.
fn catalog_name(text: &str) -> (Option<String>, String) {
    let parts: Vec<String> = text.split('.').map(identifier).collect();
    let name = match parts.as_slice() {
        [name] => Some(name.clone()),
        [schema, name] if schema == "pg_catalog" => Some(name.clone()),
        _ => None,
    };
    (name, parts.join("."))
}

impl Config {
    fn row(self) -> &'static (Config, &'static str, i64, i64) {
        CONFIGS
            .iter()
            .find(|r| r.0 == self)
            .expect("every configuration's row")
    }

    pub fn name(self) -> &'static str {
        self.row().1
    }

    /// pg_ts_config's oid.
    pub fn oid(self) -> i64 {
        self.row().2
    }

    /// regconfigin's configuration of `text`: a name, folded to lower case unless quoted, in
    /// pg_catalog or of no schema (the search path finds pg_catalog's).
    pub fn of_name(text: &str) -> Result<Self, Refusal> {
        let (name, written) = catalog_name(text);
        let name = name.unwrap_or_default();
        match CONFIGS.iter().find(|r| r.1 == name) {
            Some(row) => Ok(row.0),
            None => Err(Refusal::new(
                "42704",
                format!("text search configuration \"{written}\" does not exist"),
            )),
        }
    }

    /// regconfig's oid: pg_ts_config's.
    pub fn of_oid(oid: i64) -> Result<Self, Refusal> {
        match CONFIGS.iter().find(|r| r.2 == oid) {
            Some(row) => Ok(row.0),
            None => Err(Refusal::new(
                "XX000",
                format!("cache lookup failed for text search configuration {oid}"),
            )),
        }
    }

    /// regconfigin's oid of `text`.
    pub fn oid_of_name(text: &str) -> Result<i64, Refusal> {
        // `-` is no configuration's, as regconfigout writes 0.
        if text == "-" {
            return Ok(0);
        }
        Self::of_name(text).map(Self::oid)
    }

    /// The default parser of `text`, a parser's name (ts_token_type and ts_parse take its name
    /// or oid): Postgres has no other.
    pub fn parser_of_name(text: &str) -> Result<(), Refusal> {
        match catalog_name(text) {
            (Some(name), _) if name == "default" => Ok(()),
            (_, written) => Err(Refusal::new(
                "42704",
                format!("text search parser \"{written}\" does not exist"),
            )),
        }
    }

    /// The name of a configuration's oid (regconfigout).
    pub fn name_of_oid(oid: i64) -> Option<&'static str> {
        CONFIGS.iter().find(|r| r.2 == oid).map(|r| r.1)
    }

    /// pg_ts_config_map: the dictionary of each token type, None for those it leaves out
    /// (blank, tag, protocol, entity); hindi's and russian's ASCII words english_stem's
    /// (snowball_create.pl's ascii_languages).
    pub(crate) fn dictionary(self, ty: u8) -> Option<Dictionary> {
        let words = matches!(
            ty,
            ASCIIWORD | WORD | PARTHWORD | ASCIIPARTHWORD | ASCIIHWORD | HWORD
        );
        let others = matches!(
            ty,
            NUMWORD
                | EMAIL
                | URL
                | HOST
                | SCIENTIFIC
                | VERSIONNUMBER
                | NUMPARTHWORD
                | NUMHWORD
                | URLPATH
                | FILEPATH
                | DECIMAL
                | SIGNEDINT
                | UNSIGNEDINT
        );
        let ascii = matches!(ty, ASCIIWORD | ASCIIPARTHWORD | ASCIIHWORD);
        match (self, words, others) {
            (Config::Simple, true, _) => Some(Dictionary::Simple),
            (Config::Hindi | Config::Russian, true, _) if ascii => {
                Some(Dictionary::Stem(Config::English))
            }
            (language, true, _) => Some(Dictionary::Stem(language)),
            (_, _, true) => Some(Dictionary::Simple),
            _ => None,
        }
    }
}

impl Dictionary {
    /// ts_lexize's dictionary of `text`, a regdictionary's name: `simple` or a language's
    /// `_stem`, pg_catalog's.
    pub(crate) fn of_name(text: &str) -> Result<Self, Refusal> {
        let (name, written) = catalog_name(text);
        let name = name.unwrap_or_default();
        if name == "simple" {
            return Ok(Dictionary::Simple);
        }
        if let Some(language) = name.strip_suffix("_stem")
            && let Some(row) = CONFIGS
                .iter()
                .find(|r| r.1 == language && r.0 != Config::Simple)
        {
            return Ok(Dictionary::Stem(row.0));
        }
        Err(Refusal::new(
            "42704",
            format!("text search dictionary \"{written}\" does not exist"),
        ))
    }

    /// regdictionaryin's oid of `text`: pg_ts_dict's, 0 for `-`.
    pub(crate) fn oid_of_name(text: &str) -> Result<i64, Refusal> {
        if text == "-" {
            return Ok(0);
        }
        Self::of_name(text).map(Self::oid)
    }

    /// pg_ts_dict's oid.
    pub(crate) fn oid(self) -> i64 {
        match self {
            Dictionary::Simple => CONFIGS[0].3,
            Dictionary::Stem(language) => language.row().3,
        }
    }

    /// regdictionaryout's name of a dictionary's oid.
    pub(crate) fn name_of_oid(oid: i64) -> Option<String> {
        Self::of_oid(oid).ok().map(Self::name)
    }

    /// pg_ts_dict's name.
    pub(crate) fn name(self) -> String {
        match self {
            Dictionary::Simple => "simple".to_owned(),
            Dictionary::Stem(language) => format!("{}_stem", language.name()),
        }
    }

    /// A regdictionary's dictionary: pg_ts_dict's oid.
    pub(crate) fn of_oid(oid: i64) -> Result<Self, Refusal> {
        match CONFIGS.iter().find(|r| r.3 == oid) {
            Some(row) => Ok(match row.0 {
                Config::Simple => Dictionary::Simple,
                language => Dictionary::Stem(language),
            }),
            None => Err(Refusal::new(
                "XX000",
                format!("cache lookup failed for text search dictionary {oid}"),
            )),
        }
    }

    /// The lexemes of a token (dsimple_lexize, dsnowball_lexize): none for a stop word.
    pub(crate) fn lexize(self, token: &str) -> Option<String> {
        let lowered = lower(token);
        let language = match self {
            Dictionary::Simple => return (!lowered.is_empty()).then_some(lowered),
            // Past 1000 bytes not stemmed, as surely no word.
            Dictionary::Stem(_) if token.len() > 1000 => return Some(lowered),
            Dictionary::Stem(language) => language,
        };
        let stop = STOP_WORDS.get(&language);
        if lowered.is_empty() || stop.is_some_and(|s| s.contains(lowered.as_str())) {
            return None;
        }
        use crate::snowball as sb;
        let stem: fn(&mut sb::SnowballEnv) -> bool = match language {
            Config::Arabic => sb::arabic::stem,
            Config::Armenian => sb::armenian::stem,
            Config::Basque => sb::basque::stem,
            Config::Catalan => sb::catalan::stem,
            Config::Danish => sb::danish::stem,
            Config::Dutch => sb::dutch::stem,
            Config::English => sb::english::stem,
            Config::Finnish => sb::finnish::stem,
            Config::French => sb::french::stem,
            Config::German => sb::german::stem,
            Config::Greek => sb::greek::stem,
            Config::Hindi => sb::hindi::stem,
            Config::Hungarian => sb::hungarian::stem,
            Config::Indonesian => sb::indonesian::stem,
            Config::Irish => sb::irish::stem,
            Config::Italian => sb::italian::stem,
            Config::Lithuanian => sb::lithuanian::stem,
            Config::Nepali => sb::nepali::stem,
            Config::Norwegian => sb::norwegian::stem,
            Config::Portuguese => sb::portuguese::stem,
            Config::Romanian => sb::romanian::stem,
            Config::Russian => sb::russian::stem,
            Config::Serbian => sb::serbian::stem,
            Config::Spanish => sb::spanish::stem,
            Config::Swedish => sb::swedish::stem,
            Config::Tamil => sb::tamil::stem,
            Config::Turkish => sb::turkish::stem,
            Config::Yiddish => sb::yiddish::stem,
            Config::Simple => unreachable!("simple has no stemmer"),
        };
        let mut env = sb::SnowballEnv::create(&lowered);
        stem(&mut env);
        let stem = env.get_current().into_owned();
        // dsnowball_lexize keeps the word where the stem is empty (Turkish's `ları`).
        Some(match stem.is_empty() {
            true => lowered,
            false => stem,
        })
    }
}

/// A lexeme of a text and its position (ParsedWord), the position not yet limited.
#[derive(Clone, Debug)]
pub struct Word {
    pub word: String,
    pub pos: i64,
}

pub(crate) fn too_long() {
    crate::server::raise_notice_code(
        "54000",
        "word is too long to be indexed",
        Some(format!(
            "Words longer than {MAXSTRLEN} characters are ignored."
        )),
    );
}

/// parsetext: the lexemes of `text`'s tokens, each at the position after the last's; a stop word
/// takes a position, a token its configuration leaves out none.
pub fn parse_text(config: Config, text: &str, pos: &mut i64, words: &mut Vec<Word>) {
    let mut parser = Parser::new(text);
    while let Some((ty, token)) = parser.next_token() {
        if token.len() >= MAXSTRLEN {
            too_long();
            continue;
        }
        let Some(dictionary) = config.dictionary(ty) else {
            continue;
        };
        *pos += 1;
        if let Some(word) = dictionary.lexize(token) {
            if word.len() > MAXSTRLEN {
                too_long();
                continue;
            }
            words.push(Word {
                word,
                pos: limit_pos(*pos),
            });
        }
    }
}

/// to_tsvector: the lexemes in order, each with its positions (uniqueWORD): at most 255, none
/// after the greatest, each once.
pub fn to_tsvector(config: Config, text: &str) -> Result<Tsvector, Refusal> {
    let mut words = Vec::new();
    parse_text(config, text, &mut 0, &mut words);
    make_tsvector(words)
}

/// make_tsvector of the words parse_text gave.
pub fn make_tsvector(mut words: Vec<Word>) -> Result<Tsvector, Refusal> {
    words.sort_by(|a, b| a.word.cmp(&b.word).then(a.pos.cmp(&b.pos)));
    let mut lexemes: Vec<Lexeme> = Vec::new();
    for w in words {
        let pos = w.pos as u16;
        match lexemes.last_mut() {
            Some(last) if last.word == w.word => {
                let end = *last.pos.last().expect("a lexeme of a text has a position");
                if last.pos.len() < MAXNUMPOS - 1 && i64::from(end) != MAXENTRYPOS - 1 && end != pos
                {
                    last.pos.push(pos);
                }
            }
            _ => lexemes.push(Lexeme {
                word: w.word,
                pos: vec![pos],
            }),
        }
    }
    let vector = Tsvector(lexemes);
    let len = vector.strings_len();
    if len > MAXSTRPOS {
        return Err(Refusal::new(
            "54000",
            format!("string is too long for tsvector ({len} bytes, max {MAXSTRPOS} bytes)"),
        ));
    }
    Ok(vector)
}

/// pushval_morph: a value of to_tsquery's text as the lexemes of its words, those of one
/// position (variants of a word, which these dictionaries do not give) under `&`, and the
/// positions under `operator` (`<->` or `&`), each a stop word left out a placeholder.
pub fn push_morph(
    config: Config,
    operator: Op,
    parser: &mut QueryParser<'_>,
    text: &str,
    weight: u8,
    prefix: bool,
) -> Result<(), Refusal> {
    let mut words = Vec::new();
    parse_text(config, text, &mut 0, &mut words);
    if words.is_empty() {
        parser.push_stop();
        return Ok(());
    }
    let (mut pos, mut positions) = (0, 0);
    let mut count = 0;
    while count < words.len() {
        if pos > 0 && pos + 1 < words[count].pos {
            while pos + 1 < words[count].pos {
                parser.push_stop();
                if positions > 0 {
                    parser.push_operator(operator, 1);
                }
                positions += 1;
                pos += 1;
            }
        }
        pos = words[count].pos;
        // One variant per position here: each word of it under `&`.
        let mut cnt = 0;
        while count < words.len() && words[count].pos == pos {
            parser.push_value(&words[count].word, weight, prefix)?;
            if cnt > 0 {
                parser.push_operator(Op::And, 0);
            }
            cnt += 1;
            count += 1;
        }
        if positions > 0 {
            parser.push_operator(operator, 1);
        }
        positions += 1;
    }
    Ok(())
}

/// to_tsquery, plainto_tsquery, phraseto_tsquery and websearch_to_tsquery: the query, and the
/// NOTICEs of an empty one.
pub fn to_tsquery(
    config: Config,
    syntax: Syntax,
    operator: Op,
    text: &str,
) -> Result<(Tsquery, Vec<String>), Refusal> {
    QueryParser::new(text, syntax).parse(
        &mut |p: &mut QueryParser<'_>, word: &str, weight, prefix| {
            push_morph(config, operator, p, word, weight, prefix)
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tokens(text: &str) -> String {
        let mut parser = Parser::new(text);
        let mut out = Vec::new();
        while let Some((ty, token)) = parser.next_token() {
            out.push(format!("{}:{token}", TOKEN_TYPES[usize::from(ty) - 1].0));
        }
        out.join(" | ")
    }

    /// Postgres 17.8's `ts_debug('english', text)`, alias and token of each.
    #[test]
    fn tokens_are_the_default_parsers() {
        for (text, expected) in [
            (
                "foo@example.com http://www.postgresql.org/docs/x.html?a=1 3.14 -12 1e10 v1.2.3 self-made state-of-the-art 4-wheel <b>bold</b> &amp; /usr/local/bin a_b",
                "email:foo@example.com | blank:  | protocol:http:// | url:www.postgresql.org/docs/x.html?a=1 | host:www.postgresql.org | url_path:/docs/x.html?a=1 | blank:  | float:3.14 | blank:  | int:-12 | blank:  | sfloat:1e10 | blank:  | file:v1.2.3 | blank:  | asciihword:self-made | hword_asciipart:self | blank:- | hword_asciipart:made | blank:  | asciihword:state-of-the-art | hword_asciipart:state | blank:- | hword_asciipart:of | blank:- | hword_asciipart:the | blank:- | hword_asciipart:art | blank:  | uint:4 | blank:- | asciiword:wheel | blank:  | tag:<b> | asciiword:bold | tag:</b> | blank:  | entity:&amp; | blank:  | file:/usr/local/bin | blank:  | asciiword:a | blank:_ | asciiword:b",
            ),
            (
                "Ångström café x² 東京 1.2.3.4 www.example.com:8080/path +7 -0.5e-3 abc123 123abc ab-12 12-ab",
                "word:Ångström | blank:  | word:café | blank:  | asciiword:x | blank:²  | word:東京 | blank:  | version:1.2.3.4 | blank:  | url:www.example.com:8080/path | host:www.example.com:8080 | url_path:/path | blank:  | int:+7 | blank:  | sfloat:-0.5e-3 | blank:  | numword:abc123 | blank:  | numword:123abc | blank:  | asciiword:ab | int:-12 | blank:  | uint:12 | blank:- | asciiword:ab",
            ),
            (
                r#"<script>hidden</script>shown <a href="x">link</a> &#x41; &lt; a.b@c.d mailto:x@y.z https://x.org"#,
                r#"tag:<script> | blank:hidden | tag:</script> | asciiword:shown | blank:  | tag:<a href="x"> | asciiword:link | tag:</a> | blank:  | entity:&#x41; | blank:  | entity:&lt; | blank:  | file:a.b | blank:@ | file:c.d | blank:  | asciiword:mailto | blank:: | asciiword:x | blank:@ | file:y.z | blank:  | protocol:https:// | host:x.org"#,
            ),
        ] {
            assert_eq!(tokens(text), expected, "{text}");
        }
    }

    /// Postgres 17.8's to_tsvector: the english stems and stop words, the simple lowercase, and
    /// the positions of the tokens each configuration keeps.
    #[test]
    fn to_tsvector_as_postgres() {
        for (config, text, expected) in [
            (
                Config::English,
                "The quick brown foxes jumped over the lazy dogs",
                "'brown':3 'dog':9 'fox':4 'jump':5 'lazi':8 'quick':2",
            ),
            (
                Config::Simple,
                "The quick brown foxes jumped over the lazy dogs",
                "'brown':3 'dogs':9 'foxes':4 'jumped':5 'lazy':8 'over':6 'quick':2 'the':1,7",
            ),
            (
                Config::English,
                "a fat  cat sat on a mat - it ate a fat rats",
                "'ate':9 'cat':3 'fat':2,11 'mat':7 'rat':12 'sat':4",
            ),
            (
                Config::English,
                "foo@example.com http://www.postgresql.org/docs/x.html?a=1 3.14 -12 1e10 v1.2.3 self-made state-of-the-art 4-wheel <b>bold</b> &amp; /usr/local/bin a_b",
                "'-12':6 '/docs/x.html?a=1':4 '/usr/local/bin':20 '1e10':7 '3.14':5 '4':17 'art':16 'b':22 'bold':19 'foo@example.com':1 'made':11 'self':10 'self-mad':9 'state':13 'state-of-the-art':12 'v1.2.3':8 'wheel':18 'www.postgresql.org':3 'www.postgresql.org/docs/x.html?a=1':2",
            ),
            (
                Config::Simple,
                "Ångström café naïve ÉCOLE straße ΑΒΓ москва 東京 x²",
                "'café':2 'naïve':3 'straße':5 'x':9 'ångström':1 'école':4 'αβγ':6 'москва':7 '東京':8",
            ),
            (
                Config::English,
                "running runs ran easily fairly generously happiness ponies caresses",
                "'caress':9 'easili':4 'fair':5 'generous':6 'happi':7 'poni':8 'ran':3 'run':1,2",
            ),
        ] {
            assert_eq!(
                to_tsvector(config, text).unwrap().text(),
                expected,
                "{text}"
            );
        }
    }

    /// Postgres 17.8's to_tsquery, plainto_tsquery, phraseto_tsquery and websearch_to_tsquery.
    #[test]
    fn queries_as_postgres() {
        let (to, plain, phrase, web) = (
            (Syntax::Standard, Op::Phrase),
            (Syntax::Plain, Op::And),
            (Syntax::Plain, Op::Phrase),
            (Syntax::Web, Op::Phrase),
        );
        for ((syntax, op), config, text, expected) in [
            (to, Config::English, "The & Fat & Rats", "'fat' & 'rat'"),
            (to, Config::English, "fat:ab & cats:*", "'fat':AB & 'cat':*"),
            (
                to,
                Config::English,
                "supernovae-stars",
                "'supernovae-star' <-> 'supernova' <-> 'star'",
            ),
            (to, Config::Simple, "!a | b <2> c", "!'a' | 'b' <2> 'c'"),
            (to, Config::English, "the & cat", "'cat'"),
            (to, Config::English, "the", ""),
            (plain, Config::English, "The Fat Rats", "'fat' & 'rat'"),
            (plain, Config::English, "a & b | c", "'b' & 'c'"),
            (phrase, Config::English, "The Fat Rats", "'fat' <-> 'rat'"),
            (
                phrase,
                Config::English,
                "the cats ate the rats",
                "'cat' <-> 'ate' <2> 'rat'",
            ),
            (
                web,
                Config::English,
                r#""supernovae stars" -crab or "sad cat""#,
                "'supernova' <-> 'star' & !'crab' | 'sad' <-> 'cat'",
            ),
            (
                web,
                Config::English,
                r#"signal -"segmentation fault""#,
                "'signal' & !( 'segment' <-> 'fault' )",
            ),
            (web, Config::Simple, "a or or b", "'a' | 'or' & 'b'"),
        ] {
            let (query, _) = to_tsquery(config, syntax, op, text).unwrap();
            assert_eq!(query.text(), expected, "{text}");
        }
    }
}
