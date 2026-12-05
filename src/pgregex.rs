//! Postgres's regular expressions: its own library (vendor/pgregex, built by build.rs), compiled,
//! cached and run as utils/adt/regexp.c and varlena.c run it, so that a pattern reads, matches
//! (the longest or shortest match as its greediness says, back references, lookaround) and fails
//! as it does there. The `~` operators are textregexeq and its siblings, planned here; the
//! regexp_ functions, similar_to_escape (SIMILAR TO, planned by the SQL planner as Postgres's
//! grammar does) and textregexsubstr (substring's pattern forms) are Postgres's functions of
//! those names; jsonpath's like_regex compiles here too (jsonpath.rs).

use std::cell::RefCell;
use std::ffi::{CStr, c_char, c_int, c_void};
use std::ptr::NonNull;
use std::rc::Rc;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanBuilder, Int32Builder, ListBuilder, StringBuilder,
    StructBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int32Type};
use datafusion::common::{DFSchema, DataFusionError, Result as DfResult, ScalarValue, plan_err};
use datafusion::execution::FunctionRegistry;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    ColumnarValue, Expr, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::sql::sqlparser::ast::BinaryOperator as SqlOperator;

use crate::server::Refusal;

// regex.h's compile flags.
const REG_EXTENDED: i32 = 0o1;
pub const REG_ADVANCED: i32 = 0o3;
pub const REG_QUOTE: i32 = 0o4;
pub const REG_ICASE: i32 = 0o10;
const REG_NOSUB: i32 = 0o20;
const REG_EXPANDED: i32 = 0o40;
pub const REG_NLSTOP: i32 = 0o100;
pub const REG_NLANCH: i32 = 0o200;
const REG_NEWLINE: i32 = 0o300;

const REG_OKAY: c_int = 0;
const REG_NOMATCH: c_int = 1;

#[repr(C)]
#[derive(Clone, Copy)]
struct RegMatch {
    // pg_regoff_t, a C long: 64 bits on the platforms strata builds for.
    so: i64,
    eo: i64,
}

// vendor/pgregex/shim/strata_regex.c
unsafe extern "C" {
    fn strata_regcomp(
        out: *mut *mut c_void,
        nsub: *mut usize,
        pattern: *const u32,
        len: usize,
        cflags: c_int,
        errbuf: *mut c_char,
        errlen: usize,
    ) -> c_int;
    fn strata_regexec(
        re: *mut c_void,
        data: *const u32,
        len: usize,
        start: usize,
        nmatch: usize,
        pmatch: *mut RegMatch,
        errbuf: *mut c_char,
        errlen: usize,
    ) -> c_int;
    fn strata_regfree(re: *mut c_void);
}

/// The library's character classes (shim/regc_pg_locale.c's pg_wc_isdigit and the others), as a
/// UTF-8 locale of glibc's has them, which a Postgres database made with en_US.utf8 reads: digits
/// only ASCII's, letters Unicode's, spaces Unicode's but the no-break ones.
#[unsafe(no_mangle)]
extern "C" fn strata_regex_ctype(c: u32, ctype: c_int) -> c_int {
    let Some(c) = char::from_u32(c) else {
        return 0;
    };
    let alnum = c.is_alphabetic() || c.is_ascii_digit();
    let space = c.is_whitespace() && !matches!(c, '\u{85}' | '\u{a0}' | '\u{2007}' | '\u{202f}');
    let print = !c.is_control();
    let graph = print && !c.is_whitespace();
    let yes = match ctype {
        0 => c.is_ascii_digit(),
        1 => c.is_alphabetic(),
        2 => alnum,
        3 => c.is_uppercase(),
        4 => c.is_lowercase(),
        5 => graph,
        6 => print,
        7 => graph && !alnum,
        8 => space,
        _ => false,
    };
    c_int::from(yes)
}

/// pg_wc_toupper and pg_wc_tolower: a character's case of one character, else itself.
#[unsafe(no_mangle)]
extern "C" fn strata_regex_case(c: u32, upper: c_int) -> u32 {
    let Some(ch) = char::from_u32(c) else {
        return c;
    };
    let mut mapped: Box<dyn Iterator<Item = char>> = match upper {
        0 => Box::new(ch.to_lowercase()),
        _ => Box::new(ch.to_uppercase()),
    };
    match (mapped.next(), mapped.next()) {
        (Some(one), None) => u32::from(one),
        _ => c,
    }
}

fn message(buf: &[c_char]) -> String {
    let bytes: Vec<u8> = buf.iter().map(|c| c.to_ne_bytes()[0]).collect();
    CStr::from_bytes_until_nul(&bytes)
        .map(|m| m.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// A compiled expression, on the C heap until dropped. Used by the thread that compiled it only
/// (the cache is the thread's), as it is not Send.
pub struct Regex {
    re: NonNull<c_void>,
    nsub: usize,
}

impl Drop for Regex {
    fn drop(&mut self) {
        // SAFETY: re is the library's compiled expression, freed once, here.
        unsafe { strata_regfree(self.re.as_ptr()) }
    }
}

impl Regex {
    /// pg_regcomp, refused as RE_compile_and_cache refuses it.
    fn compile(pattern: &str, cflags: i32) -> Result<Regex, Refusal> {
        let wide: Vec<u32> = pattern.chars().map(u32::from).collect();
        let mut re = std::ptr::null_mut();
        let mut nsub = 0;
        let mut err = [0 as c_char; 100];
        // SAFETY: the pattern is `wide.len()` characters; the out pointers and the message
        // buffer are valid for the call.
        let rc = unsafe {
            strata_regcomp(
                &mut re,
                &mut nsub,
                wide.as_ptr(),
                wide.len(),
                cflags,
                err.as_mut_ptr(),
                err.len(),
            )
        };
        match (rc, NonNull::new(re)) {
            (REG_OKAY, Some(re)) => Ok(Regex { re, nsub }),
            _ => Err(Refusal::new(
                "2201B",
                format!("invalid regular expression: {}", message(&err)),
            )),
        }
    }

    /// pg_regexec of `text` from its character `start`: the first `nmatch` locations of the
    /// match, in characters (the whole match, then each parenthesized subexpression, -1 where
    /// one took no part); None where there is none.
    fn exec(
        &self,
        text: &[u32],
        start: usize,
        nmatch: usize,
    ) -> Result<Option<Vec<(i64, i64)>>, Refusal> {
        let mut pmatch = vec![RegMatch { so: -1, eo: -1 }; nmatch];
        let mut err = [0 as c_char; 100];
        // SAFETY: `text` is `text.len()` characters, pmatch `nmatch` entries, err its length.
        let rc = unsafe {
            strata_regexec(
                self.re.as_ptr(),
                text.as_ptr(),
                text.len(),
                start,
                nmatch,
                pmatch.as_mut_ptr(),
                err.as_mut_ptr(),
                err.len(),
            )
        };
        match rc {
            REG_OKAY => Ok(Some(pmatch.iter().map(|m| (m.so, m.eo)).collect())),
            REG_NOMATCH => Ok(None),
            _ => Err(Refusal::new(
                "2201B",
                format!("regular expression failed: {}", message(&err)),
            )),
        }
    }

    /// Whether the expression matches somewhere in `text` (RE_execute).
    pub fn is_match(&self, text: &str) -> Result<bool, Refusal> {
        let wide: Vec<u32> = text.chars().map(u32::from).collect();
        Ok(self.exec(&wide, 0, 0)?.is_some())
    }
}

thread_local! {
    /// RE_compile_and_cache's: the last expressions compiled, the most recently used first.
    static CACHE: RefCell<Vec<(String, i32, Rc<Regex>)>> = const { RefCell::new(Vec::new()) };
}

const MAX_CACHED_RES: usize = 32;

/// RE_compile_and_cache: `pattern` with `cflags` compiled once of the last 32 used.
pub fn compiled(pattern: &str, cflags: i32) -> Result<Rc<Regex>, Refusal> {
    CACHE.with_borrow_mut(|cache| {
        if let Some(i) = (cache.iter()).position(|(p, f, _)| *f == cflags && p == pattern) {
            let entry = cache.remove(i);
            let re = Rc::clone(&entry.2);
            cache.insert(0, entry);
            return Ok(re);
        }
        let re = Rc::new(Regex::compile(pattern, cflags)?);
        cache.insert(0, (pattern.to_owned(), cflags, Rc::clone(&re)));
        cache.truncate(MAX_CACHED_RES);
        Ok(re)
    })
}

/// RE_compile_and_execute without sub-match details: whether `pattern` matches in `text`.
fn matches(text: &str, pattern: &str, cflags: i32) -> Result<bool, Refusal> {
    compiled(pattern, cflags | REG_NOSUB)?.is_match(text)
}

/// A text as the library reads it: its characters, and where each starts in it.
struct Wide<'a> {
    text: &'a str,
    chars: Vec<u32>,
    starts: Vec<usize>,
}

impl<'a> Wide<'a> {
    fn new(text: &'a str) -> Wide<'a> {
        let (starts, chars): (Vec<usize>, Vec<u32>) = text
            .char_indices()
            .map(|(at, c)| (at, u32::from(c)))
            .unzip();
        let mut starts = starts;
        starts.push(text.len());
        Wide {
            text,
            chars,
            starts,
        }
    }

    /// Characters `so` to `eo`.
    fn slice(&self, so: i64, eo: i64) -> &'a str {
        &self.text[self.starts[so as usize]..self.starts[eo as usize]]
    }
}

/// parse_re_flags: regexp_match's and its siblings' options as compile flags, and whether `g`
/// is among them. As Postgres has them, `e` leaves neither advanced nor extended syntax.
fn parse_re_flags(options: Option<&str>) -> Result<(i32, bool), Refusal> {
    let mut cflags = REG_ADVANCED;
    let mut glob = false;
    for c in options.unwrap_or_default().chars() {
        match c {
            'g' => glob = true,
            'b' => cflags &= !(REG_ADVANCED | REG_EXTENDED | REG_QUOTE),
            'c' => cflags &= !REG_ICASE,
            'e' => {
                cflags |= REG_EXTENDED;
                cflags &= !(REG_ADVANCED | REG_QUOTE);
            }
            'i' => cflags |= REG_ICASE,
            'm' | 'n' => cflags |= REG_NEWLINE,
            'p' => {
                cflags |= REG_NLSTOP;
                cflags &= !REG_NLANCH;
            }
            'q' => {
                cflags |= REG_QUOTE;
                cflags &= !(REG_ADVANCED | REG_EXTENDED);
            }
            's' => cflags &= !REG_NEWLINE,
            't' => cflags &= !REG_EXPANDED,
            'w' => {
                cflags &= !REG_NLSTOP;
                cflags |= REG_NLANCH;
            }
            'x' => cflags |= REG_EXPANDED,
            c => {
                return Err(Refusal::new(
                    "22023",
                    format!("invalid regular expression option: \"{c}\""),
                ));
            }
        }
    }
    Ok((cflags, glob))
}

/// parse_re_flags of a function that takes no `g`.
fn flags_without_g(options: Option<&str>, function: Function) -> Result<i32, Refusal> {
    let (cflags, glob) = parse_re_flags(options)?;
    if glob {
        let refusal = Refusal::new(
            "22023",
            format!(
                "{}() does not support the \"global\" option",
                function.name()
            ),
        );
        return Err(match function {
            Function::Match => refusal.hint("Use the regexp_matches function instead."),
            _ => refusal,
        });
    }
    Ok(cflags)
}

/// setup_regexp_matches's locations: for each match, each subexpression's start and end (or
/// the whole match's where there are none or they are not wanted), then the text's length.
struct Matches {
    npatterns: usize,
    nmatches: usize,
    locs: Vec<i64>,
}

/// setup_regexp_matches: the matches of `pattern` in `wide` from its character `start`, all of
/// them with `glob`; with `ignore_degenerate`, not the zero-length ones at the ends or right
/// after another (a split's).
fn setup_regexp_matches(
    wide: &Wide,
    pattern: &str,
    cflags: i32,
    glob: bool,
    mut start: usize,
    use_subpatterns: bool,
    ignore_degenerate: bool,
) -> Result<Matches, Refusal> {
    let cflags = match use_subpatterns {
        true => cflags,
        false => cflags | REG_NOSUB,
    };
    let re = compiled(pattern, cflags)?;
    let subpatterns = use_subpatterns && re.nsub > 0;
    let npatterns = if subpatterns { re.nsub } else { 1 };
    let len = wide.chars.len();
    let mut locs = Vec::new();
    let mut nmatches = 0;
    let mut prev_match_end = 0;
    while let Some(m) = re.exec(&wide.chars, start, npatterns + usize::from(subpatterns))? {
        let (so, eo) = m[0];
        if !ignore_degenerate || (so < len as i64 && eo > prev_match_end) {
            match subpatterns {
                true => locs.extend(m[1..].iter().flat_map(|&(so, eo)| [so, eo])),
                false => locs.extend([so, eo]),
            }
            nmatches += 1;
        }
        prev_match_end = eo;
        if !glob {
            break;
        }
        // Past a zero-length match by a character, or it would be found again.
        start = eo as usize + usize::from(so == eo);
        if start > len {
            break;
        }
    }
    locs.push(len as i64);
    Ok(Matches {
        npatterns,
        nmatches,
        locs,
    })
}

/// The pieces of `wide` between `matches` (build_regexp_split_result).
fn split<'a>(wide: &Wide<'a>, matches: &Matches) -> Vec<&'a str> {
    (0..=matches.nmatches)
        .map(|i| {
            let start = if i > 0 { matches.locs[i * 2 - 1] } else { 0 };
            wide.slice(start, matches.locs[i * 2])
        })
        .collect()
}

/// Match `i`'s subexpressions, NULL where one took no part (build_regexp_match_result).
fn match_result(wide: &Wide, matches: &Matches, i: usize) -> Vec<Option<String>> {
    let locs = &matches.locs[i * matches.npatterns * 2..(i + 1) * matches.npatterns * 2];
    (locs.chunks(2))
        .map(|l| (l[0] >= 0 && l[1] >= 0).then(|| wide.slice(l[0], l[1]).to_owned()))
        .collect()
}

/// check_replace_text_has_escape: 0 for a replacement without backslashes, 2 with `\1` to `\9`,
/// 1 with others.
fn replace_escapes(replacement: &str) -> u8 {
    let bytes = replacement.as_bytes();
    let mut result = 0;
    let mut i = 0;
    while let Some(at) = bytes[i..].iter().position(|&b| b == b'\\') {
        i += at + 1;
        // A backslash at the end needs no processing.
        if let Some(&next) = bytes.get(i) {
            if next.is_ascii_digit() && next != b'0' {
                return 2;
            }
            result = 1;
            i += 1;
        }
    }
    result
}

/// appendStringInfoRegexpSubstr: `replacement` with `\1` to `\9` the subexpressions' text,
/// `\&` the match's, `\\` one backslash; any other backslash itself.
fn substitute(out: &mut String, replacement: &str, m: &[(i64, i64)], wide: &Wide) {
    let mut rest = replacement;
    while let Some(at) = rest.find('\\') {
        out.push_str(&rest[..at]);
        let after = &rest[at + 1..];
        let (so, eo) = match after.as_bytes().first() {
            None => {
                out.push('\\');
                return;
            }
            Some(&d @ b'1'..=b'9') => m[usize::from(d - b'0')],
            Some(b'&') => m[0],
            Some(b'\\') => {
                out.push('\\');
                rest = &after[1..];
                continue;
            }
            Some(_) => {
                out.push('\\');
                rest = after;
                continue;
            }
        };
        if so >= 0 && eo >= 0 {
            out.push_str(wide.slice(so, eo));
        }
        rest = &after[1..];
    }
    out.push_str(rest);
}

/// replace_text_regexp: `src` with the `n`th match of `pattern` from its character
/// `search_start` replaced, or every match for 0.
fn replace_text_regexp(
    src: &str,
    pattern: &str,
    replacement: &str,
    cflags: i32,
    mut search_start: usize,
    n: usize,
) -> Result<String, Refusal> {
    let wide = Wide::new(src);
    let escapes = replace_escapes(replacement);
    // Without `\1` to `\9`, only the whole match's place is wanted.
    let (cflags, nmatch) = match escapes {
        2 => (cflags, 10),
        _ => (cflags | REG_NOSUB, 1),
    };
    let re = compiled(pattern, cflags)?;
    let len = wide.chars.len();
    let mut out = String::new();
    let mut data_pos = 0;
    let mut nmatches = 0;
    while search_start <= len {
        let Some(m) = re.exec(&wide.chars, search_start, nmatch)? else {
            break;
        };
        let (so, eo) = m[0];
        nmatches += 1;
        // Not the one to replace: its text stays, copied with what follows.
        if n > 0 && nmatches != n {
            search_start = eo as usize + usize::from(so == eo);
            continue;
        }
        out.push_str(wide.slice(data_pos, so));
        match escapes {
            0 => out.push_str(replacement),
            _ => substitute(&mut out, replacement, &m, &wide),
        }
        data_pos = eo;
        if n > 0 {
            break;
        }
        search_start = eo as usize + usize::from(so == eo);
    }
    out.push_str(wide.slice(data_pos, len as i64));
    Ok(out)
}

/// similar_escape_internal: a SIMILAR TO pattern as the regular expression Postgres matches it
/// by, `^(?:…)$`; `%` `.*`, `_` `.`, its parentheses non-capturing, the regular expression's
/// own specials escaped, and the escape-double-quotes, two at most, around the part
/// substring returns: `^(?:part1){1,1}?(part2){1,1}(?:part3)$`, the first part the shortest
/// and the second the longest, as SQL has them. None for the escape is the default backslash;
/// an empty one none.
fn similar_escape(pattern: &str, escape: Option<&str>) -> Result<String, Refusal> {
    let escape = match escape {
        None => Some('\\'),
        Some(e) => {
            let mut chars = e.chars();
            match (chars.next(), chars.next()) {
                (None, _) => None,
                (Some(c), None) => Some(c),
                _ => {
                    return Err(Refusal::new("22025", "invalid escape string")
                        .hint("Escape string must be empty or one character."));
                }
            }
        }
    };
    // Postgres reads a pattern a byte at a time but where both the escape and the character are
    // of more than one byte; then it keeps no count of a bracket expression's characters.
    let wide_escape = escape.is_some_and(|e| e.len_utf8() > 1);
    let mut out = String::from("^(?:");
    let mut afterescape = false;
    let mut nquotes = 0;
    let mut bracket_depth = 0;
    let mut charclass_pos = 0;
    for c in pattern.chars() {
        if wide_escape && c.len_utf8() > 1 {
            if afterescape {
                out.push('\\');
                out.push(c);
                afterescape = false;
            } else if escape == Some(c) {
                afterescape = true;
            } else {
                out.push(c);
            }
            continue;
        }
        if afterescape {
            if c == '"' && bracket_depth < 1 {
                match nquotes {
                    0 => out.push_str("){1,1}?("),
                    1 => out.push_str("){1,1}(?:"),
                    _ => {
                        return Err(Refusal::new(
                            "2200C",
                            "SQL regular expression may not contain more than two \
                             escape-double-quote separators",
                        ));
                    }
                }
                nquotes += 1;
            } else {
                // Any character may be escaped: `\d` is a class escape.
                out.push('\\');
                out.push(c);
                charclass_pos = 3;
            }
            afterescape = false;
        } else if escape == Some(c) {
            afterescape = true;
        } else if bracket_depth > 0 {
            if c == '\\' {
                out.push('\\');
            }
            out.push(c);
            match c {
                ']' if charclass_pos > 2 => bracket_depth -= 1,
                '[' => {
                    bracket_depth += 1;
                    charclass_pos = 3;
                }
                // A caret right after the opening bracket negates; a `]` after it is still
                // a character.
                '^' => charclass_pos += 1,
                _ => charclass_pos = 3,
            }
        } else {
            match c {
                '[' => {
                    out.push(c);
                    bracket_depth = 1;
                    charclass_pos = 1;
                }
                '%' => out.push_str(".*"),
                '_' => out.push('.'),
                '(' => out.push_str("(?:"),
                '\\' | '.' | '^' | '$' => {
                    out.push('\\');
                    out.push(c);
                }
                c => out.push(c),
            }
        }
    }
    out.push_str(")$");
    Ok(out)
}

/// textregexsubstr: the first parenthesized subexpression's text of the first match, or the
/// whole match's where there is none; None where there is no match or it took no part.
fn regex_substr(text: &str, pattern: &str) -> Result<Option<String>, Refusal> {
    let re = compiled(pattern, REG_ADVANCED)?;
    let wide = Wide::new(text);
    let Some(m) = re.exec(&wide.chars, 0, 2)? else {
        return Ok(None);
    };
    let (so, eo) = if re.nsub > 0 { m[1] } else { m[0] };
    Ok((so >= 0 && eo >= 0).then(|| wide.slice(so, eo).to_owned()))
}

/// like_escape(pattern, escape), Postgres's do_like_escape: `pattern` of `escape` made one of
/// the backslash LIKE escapes by: an empty escape escapes nothing (each backslash doubled), any
/// character becomes a backslash and the backslashes that do not follow it are doubled, which
/// leaves a pattern of the backslash as it is. It is how Postgres's grammar reads `LIKE p ESCAPE
/// e`.
fn like_escape(pattern: &str, escape: &str) -> Result<String, Refusal> {
    let mut chars = escape.chars();
    let (e, more) = (chars.next(), chars.next().is_some());
    if more {
        return Err(Refusal::new("22025", "invalid escape string")
            .hint("Escape string must be empty or one character."));
    }
    let mut out = String::with_capacity(pattern.len() * 2);
    match e {
        None => {
            for c in pattern.chars() {
                if c == '\\' {
                    out.push('\\');
                }
                out.push(c);
            }
        }
        Some(e) => {
            let mut after_escape = false;
            for c in pattern.chars() {
                if c == e && !after_escape {
                    out.push('\\');
                    after_escape = true;
                } else if c == '\\' {
                    out.push('\\');
                    if !after_escape {
                        out.push('\\');
                    }
                    after_escape = false;
                } else {
                    out.push(c);
                    after_escape = false;
                }
            }
        }
    }
    Ok(out)
}

/// substring(text FROM text FOR text), Postgres's SQL function of textregexsubstr and
/// similar_escape: strict, unlike similar_escape (`FOR NULL` is NULL, not the default escape).
pub const SIMILAR_SUBSTRING: &str = "strata_similar_substring";

/// The functions, by Postgres's names but strata_similar_substring.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Function {
    RegexEq,
    RegexNe,
    IcRegexEq,
    IcRegexNe,
    Like,
    Match,
    Matches,
    Replace,
    Count,
    Instr,
    Substr,
    SplitToArray,
    SplitToTable,
    SimilarToEscape,
    SimilarEscape,
    RegexSubstr,
    SimilarSubstr,
    LikeEscape,
}

impl Function {
    const ALL: [Function; 18] = [
        Function::RegexEq,
        Function::RegexNe,
        Function::IcRegexEq,
        Function::IcRegexNe,
        Function::Like,
        Function::Match,
        Function::Matches,
        Function::Replace,
        Function::Count,
        Function::Instr,
        Function::Substr,
        Function::SplitToArray,
        Function::SplitToTable,
        Function::SimilarToEscape,
        Function::SimilarEscape,
        Function::RegexSubstr,
        Function::SimilarSubstr,
        Function::LikeEscape,
    ];

    const fn name(self) -> &'static str {
        match self {
            Function::RegexEq => "textregexeq",
            Function::RegexNe => "textregexne",
            Function::IcRegexEq => "texticregexeq",
            Function::IcRegexNe => "texticregexne",
            Function::Like => "regexp_like",
            Function::Match => "regexp_match",
            Function::Matches => "regexp_matches",
            Function::Replace => "regexp_replace",
            Function::Count => "regexp_count",
            Function::Instr => "regexp_instr",
            Function::Substr => "regexp_substr",
            Function::SplitToArray => "regexp_split_to_array",
            Function::SplitToTable => "regexp_split_to_table",
            Function::SimilarToEscape => "similar_to_escape",
            Function::SimilarEscape => "similar_escape",
            Function::RegexSubstr => "textregexsubstr",
            Function::SimilarSubstr => SIMILAR_SUBSTRING,
            Function::LikeEscape => "like_escape",
        }
    }

    /// The parameters of each of Postgres's functions of the name, `t` text and `i` integer:
    /// that of the arguments' count, regexp_replace's fourth an integer (its start) where the
    /// argument is one, else text (its options).
    fn parameters(self, types: &[DataType]) -> Option<&'static str> {
        let pick = |all: &[&'static str]| all.iter().copied().find(|p| p.len() == types.len());
        match self {
            Function::RegexEq
            | Function::RegexNe
            | Function::IcRegexEq
            | Function::IcRegexNe
            | Function::RegexSubstr => pick(&["tt"]),
            Function::Like
            | Function::Match
            | Function::Matches
            | Function::SplitToArray
            | Function::SplitToTable => pick(&["tt", "ttt"]),
            Function::Replace => match types.get(3) {
                Some(t) if t.is_integer() => pick(&["ttti", "tttii", "tttiit"]),
                _ => pick(&["ttt", "tttt", "tttii", "tttiit"]),
            },
            Function::Count => pick(&["tt", "tti", "ttit"]),
            Function::Instr => pick(&["tt", "tti", "ttii", "ttiii", "ttiiit", "ttiiiti"]),
            Function::Substr => pick(&["tt", "tti", "ttii", "ttiit", "ttiiti"]),
            Function::SimilarToEscape => pick(&["t", "tt"]),
            Function::SimilarEscape | Function::LikeEscape => pick(&["tt"]),
            Function::SimilarSubstr => pick(&["ttt"]),
        }
    }

    fn return_type(self) -> DataType {
        let texts = DataType::new_list(DataType::Utf8, true);
        match self {
            Function::RegexEq
            | Function::RegexNe
            | Function::IcRegexEq
            | Function::IcRegexNe
            | Function::Like => DataType::Boolean,
            Function::Match | Function::SplitToArray | Function::SplitToTable => texts,
            // A struct of one field, as jsonb_path_query's rows are (names.rs): a list of lists
            // would be a two-dimensional array, which unnest would take apart.
            Function::Matches => {
                DataType::new_list(DataType::Struct(vec![row_field()].into()), true)
            }
            Function::Count | Function::Instr => DataType::Int32,
            Function::Replace
            | Function::Substr
            | Function::SimilarToEscape
            | Function::SimilarEscape
            | Function::RegexSubstr
            | Function::SimilarSubstr
            | Function::LikeEscape => DataType::Utf8,
        }
    }

    fn udf(self) -> ScalarUDF {
        ScalarUDF::new_from_impl(Udf {
            function: self,
            signature: Signature::user_defined(Volatility::Immutable),
        })
    }

    fn call(self, args: Vec<Expr>) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(self.udf()), args))
    }

    /// One row's result of its arguments, none NULL but similar_escape's.
    fn evaluate(self, args: &[Value]) -> Result<Out, Refusal> {
        let text = |i: usize| match args.get(i) {
            Some(Value::Text(Some(t))) => Some(*t),
            _ => None,
        };
        let int = |i: usize| match args.get(i) {
            Some(Value::Int(Some(n))) => Some(*n),
            _ => None,
        };
        let positive = |i: usize, name: &str, zero: bool| match int(i) {
            None => Ok(None),
            Some(n) if n > 0 || (zero && n == 0) => Ok(Some(n as usize)),
            Some(n) => Err(Refusal::new(
                "22023",
                format!("invalid value for parameter \"{name}\": {n}"),
            )),
        };
        let (source, pattern) = (text(0).unwrap_or_default(), text(1).unwrap_or_default());
        Ok(match self {
            Function::RegexEq => Out::Bool(matches(source, pattern, REG_ADVANCED)?),
            Function::RegexNe => Out::Bool(!matches(source, pattern, REG_ADVANCED)?),
            Function::IcRegexEq => Out::Bool(matches(source, pattern, REG_ADVANCED | REG_ICASE)?),
            Function::IcRegexNe => Out::Bool(!matches(source, pattern, REG_ADVANCED | REG_ICASE)?),
            Function::Like => Out::Bool(matches(source, pattern, flags_without_g(text(2), self)?)?),
            Function::Match => {
                let cflags = flags_without_g(text(2), self)?;
                let wide = Wide::new(source);
                let found = setup_regexp_matches(&wide, pattern, cflags, false, 0, true, false)?;
                match found.nmatches {
                    0 => Out::Null,
                    _ => Out::Texts(match_result(&wide, &found, 0)),
                }
            }
            Function::Matches => {
                let (cflags, glob) = parse_re_flags(text(2))?;
                let wide = Wide::new(source);
                let found = setup_regexp_matches(&wide, pattern, cflags, glob, 0, true, false)?;
                Out::Rows(
                    (0..found.nmatches)
                        .map(|i| match_result(&wide, &found, i))
                        .collect(),
                )
            }
            Function::SplitToArray | Function::SplitToTable => {
                let cflags = flags_without_g(text(2), self)?;
                let wide = Wide::new(source);
                let found = setup_regexp_matches(&wide, pattern, cflags, true, 0, false, true)?;
                Out::Texts(
                    (split(&wide, &found).into_iter())
                        .map(|piece| Some(piece.to_owned()))
                        .collect(),
                )
            }
            Function::Replace => {
                let replacement = text(2).unwrap_or_default();
                let (cflags, start, n) = match args.len() {
                    3 => (REG_ADVANCED, 1, 1),
                    4 if matches!(args[3], Value::Text(_)) => {
                        let options = text(3).unwrap_or_default();
                        // regexp_replace(…, '1') resolves so, its options; a start was
                        // likely meant.
                        if options.starts_with(|c: char| c.is_ascii_digit()) {
                            let first = options.chars().next().unwrap_or_default();
                            return Err(Refusal::new(
                                "22023",
                                format!("invalid regular expression option: \"{first}\""),
                            )
                            .hint(
                                "If you meant to use regexp_replace() with a start parameter, \
                                 cast the fourth argument to integer explicitly.",
                            ));
                        }
                        let (cflags, glob) = parse_re_flags(Some(options))?;
                        (cflags, 1, usize::from(!glob))
                    }
                    _ => {
                        let start = positive(3, "start", false)?.unwrap_or(1);
                        let n = positive(4, "n", true)?;
                        let (cflags, glob) = parse_re_flags(text(5))?;
                        (cflags, start, n.unwrap_or(usize::from(!glob)))
                    }
                };
                Out::Text(replace_text_regexp(
                    source,
                    pattern,
                    replacement,
                    cflags,
                    start - 1,
                    n,
                )?)
            }
            Function::Count => {
                let start = positive(2, "start", false)?.unwrap_or(1);
                let cflags = flags_without_g(text(3), self)?;
                let wide = Wide::new(source);
                let found =
                    setup_regexp_matches(&wide, pattern, cflags, true, start - 1, false, false)?;
                Out::Int(found.nmatches as i32)
            }
            Function::Instr | Function::Substr => {
                let start = positive(2, "start", false)?.unwrap_or(1);
                let n = match int(3) {
                    Some(n) if n <= 0 => {
                        return Err(Refusal::new(
                            "22023",
                            format!("invalid value for parameter \"n\": {n}"),
                        ));
                    }
                    n => n.unwrap_or(1) as usize,
                };
                let (endoption, options, subexpr) = match self {
                    Function::Instr => (int(4).unwrap_or(0), text(5), int(6)),
                    _ => (0, text(4), int(5)),
                };
                if endoption != 0 && endoption != 1 {
                    return Err(Refusal::new(
                        "22023",
                        format!("invalid value for parameter \"endoption\": {endoption}"),
                    ));
                }
                let subexpr = match subexpr {
                    Some(s) if s < 0 => {
                        return Err(Refusal::new(
                            "22023",
                            format!("invalid value for parameter \"subexpr\": {s}"),
                        ));
                    }
                    s => s.unwrap_or(0) as usize,
                };
                let cflags = flags_without_g(options, self)?;
                let wide = Wide::new(source);
                let found = setup_regexp_matches(
                    &wide,
                    pattern,
                    cflags,
                    true,
                    start - 1,
                    subexpr > 0,
                    false,
                )?;
                let missing = match self {
                    Function::Instr => Out::Int(0),
                    _ => Out::Null,
                };
                if n > found.nmatches || subexpr > found.npatterns {
                    return Ok(missing);
                }
                let pos = 2 * ((n - 1) * found.npatterns + subexpr.saturating_sub(1));
                let (so, eo) = (found.locs[pos], found.locs[pos + 1]);
                match self {
                    Function::Instr => {
                        let at = if endoption == 1 { eo } else { so };
                        Out::Int(if at >= 0 { at as i32 + 1 } else { 0 })
                    }
                    _ if so < 0 || eo < 0 => missing,
                    _ => Out::Text(wide.slice(so, eo).to_owned()),
                }
            }
            // similar_to_escape(pattern) is of the default escape.
            Function::SimilarToEscape => Out::Text(similar_escape(source, text(1))?),
            Function::SimilarEscape => match args.first() {
                Some(Value::Text(Some(pattern))) => Out::Text(similar_escape(pattern, text(1))?),
                _ => Out::Null,
            },
            Function::RegexSubstr => match regex_substr(source, pattern)? {
                Some(t) => Out::Text(t),
                None => Out::Null,
            },
            Function::LikeEscape => Out::Text(like_escape(source, pattern)?),
            Function::SimilarSubstr => {
                match regex_substr(source, &similar_escape(pattern, text(2))?)? {
                    Some(t) => Out::Text(t),
                    None => Out::Null,
                }
            }
        })
    }
}

/// One argument of a row.
enum Value<'a> {
    Text(Option<&'a str>),
    Int(Option<i32>),
}

impl Value<'_> {
    fn is_null(&self) -> bool {
        matches!(self, Value::Text(None) | Value::Int(None))
    }
}

/// One row's result.
enum Out {
    Null,
    Bool(bool),
    Int(i32),
    Text(String),
    Texts(Vec<Option<String>>),
    Rows(Vec<Vec<Option<String>>>),
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Udf {
    function: Function,
    signature: Signature,
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

impl ScalarUDFImpl for Udf {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// Function resolution (resolution.rs) has refused arguments of other types, declared
    /// parameters' included; the rest are cast to the parameters' text and int4.
    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        match self.function.parameters(types) {
            Some(params) => Ok(params
                .bytes()
                .map(|p| match p {
                    b't' => DataType::Utf8,
                    _ => DataType::Int32,
                })
                .collect()),
            _ => {
                let types: Vec<String> = types.iter().map(ToString::to_string).collect();
                plan_err!(
                    "function {}({}) does not exist",
                    self.name(),
                    types.join(", ")
                )
            }
        }
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(self.function.return_type())
    }

    /// Postgres inlines substring(text, text, text), an SQL function, where its source is no
    /// constant: the similar_escape of a constant pattern and escape is folded then, before a
    /// row is read, its error in the CONTEXT of the inlining.
    fn simplify(&self, args: Vec<Expr>, _: &SimplifyContext) -> DfResult<ExprSimplifyResult> {
        if let [source, Expr::Literal(pattern, _), Expr::Literal(escape, _)] = args.as_slice()
            && self.function == Function::SimilarSubstr
            && !matches!(source, Expr::Literal(..))
            && let (Some(Some(pattern)), Some(Some(escape))) =
                (pattern.try_as_str(), escape.try_as_str())
            && let Err(e) = similar_escape(pattern, Some(escape))
        {
            return Err(refusal(e.context(|| {
                "SQL function \"substring\" during inlining".to_owned()
            })));
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let rows = arrays.first().map_or(1, |a| a.len());
        let arrays: Vec<ArrayRef> = (arrays.iter())
            .map(|a| match a.data_type() {
                t if t.is_integer() => cast(a, &DataType::Int32),
                _ => cast(a, &DataType::Utf8),
            })
            .collect::<Result<_, _>>()?;
        let strict = self.function != Function::SimilarEscape;
        let mut out = Builder::new(self.function.return_type());
        for row in 0..rows {
            let values: Vec<Value> = (arrays.iter())
                .map(|a| match a.data_type() {
                    DataType::Int32 => {
                        let a = a.as_primitive::<Int32Type>();
                        Value::Int((!a.is_null(row)).then(|| a.value(row)))
                    }
                    _ => {
                        let a = a.as_string::<i32>();
                        Value::Text((!a.is_null(row)).then(|| a.value(row)))
                    }
                })
                .collect();
            let value = match strict && values.iter().any(Value::is_null) {
                true => Out::Null,
                false => (self.function.evaluate(&values))
                    .map_err(|e| match (self.function, scalar) {
                        // Postgres's substring(text, text, text) is an SQL function, run as
                        // one, its errors in its CONTEXT, where its arguments are constants:
                        // of a column's, it is inlined.
                        (Function::SimilarSubstr, true) => {
                            e.context(|| "SQL function \"substring\" statement 1".to_owned())
                        }
                        _ => e,
                    })
                    .map_err(refusal)?,
            };
            out.append(value);
        }
        let out = out.finish();
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?),
            false => ColumnarValue::Array(out),
        })
    }
}

/// The result column of a function's return type.
enum Builder {
    Bool(BooleanBuilder),
    Int(Int32Builder),
    Text(StringBuilder),
    Texts(ListBuilder<StringBuilder>),
    Rows(ListBuilder<StructBuilder>),
}

fn texts_builder() -> ListBuilder<StringBuilder> {
    ListBuilder::new(StringBuilder::new())
        .with_field(Arc::new(Field::new_list_field(DataType::Utf8, true)))
}

/// regexp_matches's row: its text[] as the field `value`.
fn row_field() -> FieldRef {
    Arc::new(Field::new(
        "value",
        DataType::new_list(DataType::Utf8, true),
        true,
    ))
}

impl Builder {
    fn new(ty: DataType) -> Builder {
        match ty {
            DataType::Boolean => Builder::Bool(BooleanBuilder::new()),
            DataType::Int32 => Builder::Int(Int32Builder::new()),
            DataType::Utf8 => Builder::Text(StringBuilder::new()),
            DataType::List(item) if *item.data_type() == DataType::Utf8 => {
                Builder::Texts(texts_builder())
            }
            _ => {
                let row = StructBuilder::new(vec![row_field()], vec![Box::new(texts_builder())]);
                Builder::Rows(
                    ListBuilder::new(row).with_field(Arc::new(Field::new_list_field(
                        DataType::Struct(vec![row_field()].into()),
                        true,
                    ))),
                )
            }
        }
    }

    fn append(&mut self, value: Out) {
        let texts = |b: &mut ListBuilder<StringBuilder>, texts: Vec<Option<String>>| {
            for t in texts {
                b.values().append_option(t);
            }
            b.append(true);
        };
        match (self, value) {
            (Builder::Bool(b), Out::Bool(v)) => b.append_value(v),
            (Builder::Int(b), Out::Int(v)) => b.append_value(v),
            (Builder::Text(b), Out::Text(v)) => b.append_value(v),
            (Builder::Texts(b), Out::Texts(v)) => texts(b, v),
            (Builder::Rows(b), Out::Rows(rows)) => {
                for row in rows {
                    let s = b.values();
                    let value = (s.field_builder::<ListBuilder<StringBuilder>>(0))
                        .expect("regexp_matches's row is a text[]");
                    texts(value, row);
                    s.append(true);
                }
                b.append(true);
            }
            (Builder::Bool(b), _) => b.append_null(),
            (Builder::Int(b), _) => b.append_null(),
            (Builder::Text(b), _) => b.append_null(),
            (Builder::Texts(b), _) => b.append_null(),
            (Builder::Rows(b), _) => b.append_null(),
        }
    }

    fn finish(self) -> ArrayRef {
        match self {
            Builder::Bool(mut b) => Arc::new(b.finish()),
            Builder::Int(mut b) => Arc::new(b.finish()),
            Builder::Text(mut b) => Arc::new(b.finish()),
            Builder::Texts(mut b) => Arc::new(b.finish()),
            Builder::Rows(mut b) => Arc::new(b.finish()),
        }
    }
}

/// `~`, `~*`, `!~` and `!~*` as Postgres has them, of a string and a pattern: textregexeq and its
/// siblings, where DataFusion's operators read the pattern as Rust's regex crate does. Refused
/// where an operand is of another type, as Postgres finds no operator.
#[derive(Debug)]
struct Operators;

impl ExprPlanner for Operators {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> DfResult<PlannerResult<RawBinaryExpr>> {
        let (function, op) = match expr.op {
            SqlOperator::PGRegexMatch => (Function::RegexEq, Operator::RegexMatch),
            SqlOperator::PGRegexIMatch => (Function::IcRegexEq, Operator::RegexIMatch),
            SqlOperator::PGRegexNotMatch => (Function::RegexNe, Operator::RegexNotMatch),
            SqlOperator::PGRegexNotIMatch => (Function::IcRegexNe, Operator::RegexNotIMatch),
            _ => return Ok(PlannerResult::Original(expr)),
        };
        if !crate::resolution::is_string(&expr.left, schema)
            || !crate::resolution::is_string(&expr.right, schema)
        {
            return Err(crate::resolution::no_such_operator(
                &expr.left,
                op,
                &expr.right,
                schema,
            ));
        }
        Ok(PlannerResult::Planned(
            function.call(vec![expr.left, expr.right]),
        ))
    }
}

/// Registers the functions, in place of DataFusion's of the same names, and the operators'
/// planner.
pub fn install(ctx: &SessionContext) -> DfResult<()> {
    for function in Function::ALL {
        ctx.register_udf(function.udf());
    }
    ctx.state_ref()
        .write()
        .register_expr_planner(Arc::new(Operators))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(function: Function, args: &[Option<&str>]) -> Result<Option<String>, Refusal> {
        let values: Vec<Value> = args.iter().map(|a| Value::Text(*a)).collect();
        Ok(match function.evaluate(&values)? {
            Out::Text(t) => Some(t),
            Out::Bool(b) => Some(b.to_string()),
            Out::Int(n) => Some(n.to_string()),
            Out::Texts(t) => Some(format!("{t:?}")),
            Out::Rows(r) => Some(format!("{r:?}")),
            Out::Null => None,
        })
    }

    #[test]
    fn matches_as_postgres_does() {
        // `.` takes a newline unless the options say otherwise.
        assert!(matches("a\nb", "a.b", REG_ADVANCED).unwrap());
        assert!(!matches("a\nb", "a.b", REG_ADVANCED | REG_NLSTOP).unwrap());
        // Back references and lookaround, which Rust's regex crate lacks.
        assert!(matches("abab", r"(ab)\1", REG_ADVANCED).unwrap());
        assert!(matches("ab", "a(?=b)", REG_ADVANCED).unwrap());
        assert!(!matches("ab", "(?<!a)b", REG_ADVANCED).unwrap());
        // A whole match is the longest where the expression is greedy, an alternation always.
        let first = |text: &str, pattern: &str| {
            let wide = Wide::new(text);
            let found =
                setup_regexp_matches(&wide, pattern, REG_ADVANCED, false, 0, false, false).unwrap();
            wide.slice(found.locs[0], found.locs[1]).to_owned()
        };
        assert_eq!(first("abcd", "a|ab"), "ab");
        assert_eq!(first("abcbd", "a.*?b.*"), "ab");
        assert_eq!(
            Regex::compile("(", REG_ADVANCED).err().unwrap().to_string(),
            "invalid regular expression: parentheses () not balanced"
        );
    }

    #[test]
    fn options_as_parse_re_flags_reads_them() {
        assert_eq!(
            parse_re_flags(Some("gi")).unwrap(),
            (REG_ADVANCED | REG_ICASE, true)
        );
        assert_eq!(
            parse_re_flags(Some("n")).unwrap().0,
            REG_ADVANCED | REG_NEWLINE
        );
        assert_eq!(parse_re_flags(Some("z")).unwrap_err().code, "22023");
        assert_eq!(
            flags_without_g(Some("g"), Function::Like)
                .unwrap_err()
                .to_string(),
            "regexp_like() does not support the \"global\" option"
        );
    }

    #[test]
    fn replaces_as_postgres_does() {
        let replace = |args: &[&str]| {
            run(
                Function::Replace,
                &args.iter().map(|a| Some(*a)).collect::<Vec<_>>(),
            )
            .unwrap()
            .unwrap()
        };
        assert_eq!(
            replace(&["foobarbaz", "b(.)(.)", r"[\2\1\&]", "g"]),
            "foo[rabar][zabaz]"
        );
        // `\\` is one backslash; a backslash before anything else, or at the end, itself.
        assert_eq!(replace(&["abc", "(b)", r"\1\1\\"]), r"abb\c");
        assert_eq!(replace(&["abc", "b", r"\x\"]), r"a\x\c");
        assert_eq!(replace(&["aaa", "", "-", "g"]), "-a-a-a-");
        assert_eq!(replace(&["ABC", "b", "-", "gi"]), "A-C");
        assert_eq!(
            replace_escapes(r"\\1"),
            1,
            "an escaped backslash is no submatch"
        );
        let start = run(
            Function::Replace,
            &[Some("a"), Some("a"), Some("b"), Some("1")],
        );
        assert!(format!("{:?}", start.unwrap_err()).contains("cast the fourth argument"));
    }

    #[test]
    fn escapes_similar_patterns_as_postgres_does() {
        assert_eq!(similar_escape("a%b_c", None).unwrap(), "^(?:a.*b.c)$");
        assert_eq!(similar_escape("a#%b", Some("#")).unwrap(), r"^(?:a\%b)$");
        assert_eq!(similar_escape("a.b|c*", None).unwrap(), r"^(?:a\.b|c*)$");
        assert_eq!(
            similar_escape(r#"%#"o_b#"%"#, Some("#")).unwrap(),
            "^(?:.*){1,1}?(o.b){1,1}(?:.*)$"
        );
        // A `]` right after `[` or `[^` is a character, not the bracket's end.
        assert_eq!(similar_escape("[]%]", None).unwrap(), "^(?:[]%])$");
        assert_eq!(similar_escape("a%", Some("")).unwrap(), "^(?:a.*)$");
        assert_eq!(similar_escape("a", Some("xy")).unwrap_err().code, "22025");
        assert_eq!(
            similar_escape(r#"#"a#"b#"c"#, Some("#")).unwrap_err().code,
            "2200C"
        );
    }

    #[test]
    fn finds_matches_as_postgres_does() {
        let call = |f: Function, args: &[Value]| match f.evaluate(args).unwrap() {
            Out::Int(n) => n.to_string(),
            Out::Text(t) => t,
            Out::Null => "NULL".to_owned(),
            Out::Texts(t) => format!("{t:?}"),
            _ => "?".to_owned(),
        };
        let t = |s: &'static str| Value::Text(Some(s));
        let i = |n: i32| Value::Int(Some(n));
        assert_eq!(
            call(Function::Count, &[t("ABCABCAXYaxy"), t("A."), i(1), t("i")]),
            "4"
        );
        assert_eq!(call(Function::Count, &[t("aaa"), t("")]), "4");
        // From the start'th character.
        assert_eq!(call(Function::Count, &[t("aaa"), t("a"), i(2)]), "2");
        assert_eq!(
            call(
                Function::Instr,
                &[
                    t("ABCDEFGHI"),
                    t("(c..)(...)"),
                    i(1),
                    i(1),
                    i(0),
                    t("i"),
                    i(2)
                ]
            ),
            "6"
        );
        assert_eq!(
            call(Function::Instr, &[t("abcabc"), t("bc"), i(1), i(2), i(1)]),
            "7"
        );
        assert_eq!(
            call(
                Function::Substr,
                &[t("abc"), t("(b)(z)?"), i(1), i(1), t(""), i(2)]
            ),
            "NULL"
        );
        assert_eq!(
            call(Function::Match, &[t("foo"), t("(?:f)(o)(o)?(x)?")]),
            r#"[Some("o"), Some("o"), None]"#
        );
        assert_eq!(
            call(Function::SplitToArray, &[t("a b  c"), t(r"\s*")]),
            r#"[Some("a"), Some("b"), Some("c")]"#
        );
        assert_eq!(
            Function::Count
                .evaluate(&[t("a"), t("a"), i(0)])
                .err()
                .unwrap()
                .to_string(),
            "invalid value for parameter \"start\": 0"
        );
        assert_eq!(
            run(Function::RegexSubstr, &[Some("foobar"), Some("o(.)b")])
                .unwrap()
                .unwrap(),
            "o"
        );
    }

    #[test]
    fn classes_characters_as_a_utf8_locale_does() {
        assert!(matches("é", r"^\w$", REG_ADVANCED).unwrap());
        assert!(matches("É", "^é$", REG_ADVANCED | REG_ICASE).unwrap());
        assert!(!matches("\u{a0}", r"^\s$", REG_ADVANCED).unwrap());
        assert!(!matches("٣", "^[[:digit:]]$", REG_ADVANCED).unwrap());
    }
}
