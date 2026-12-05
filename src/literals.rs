//! Postgres's literal forms sqlparser reads otherwise: `U&'…'` and `U&"…"` with Unicode escapes
//! and their UESCAPE clause, which sqlparser decodes without Postgres's checks and cannot follow
//! with UESCAPE; `N'…'`, a bpchar.

use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    CastKind, DataType, Expr, Ident, ObjectName, Statement, Value, ValueWithSpan,
    visit_expressions_mut,
};

use crate::server::{Point, Refusal};

/// `sql` with each `U&'…'` and `U&"…"`, its UESCAPE clause included, decoded into a plain string
/// or quoted identifier padded with spaces to the same length, so that every place after it is
/// where it was; None where it has none. Refused as Postgres's scanner and parser refuse them
/// (str_udeunicode, check_uescapechar), at their places.
pub fn unicode_escapes(sql: &str) -> Result<Option<String>, Refusal> {
    let chars: Vec<char> = sql.chars().collect();
    let mut out = chars.clone();
    let mut changed = false;
    let ident = |c: char| c.is_alphanumeric() || c == '_' || c == '$';
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        let after_word = i > 0 && ident(chars[i - 1]);
        match c {
            '-' if chars.get(i + 1) == Some(&'-') => {
                i = (i..chars.len())
                    .find(|&k| chars[k] == '\n')
                    .unwrap_or(chars.len());
            }
            '/' if chars.get(i + 1) == Some(&'*') => i = comment_end(&chars, i),
            '\'' => {
                let escaped =
                    i > 0 && matches!(chars[i - 1], 'e' | 'E') && !(i > 1 && ident(chars[i - 2]));
                i = quoted_end(&chars, i, '\'', escaped).0;
            }
            '"' => i = quoted_end(&chars, i, '"', false).0,
            '$' if !after_word && let Some(end) = dollar_end(&chars, i) => i = end,
            'u' | 'U'
                if !after_word
                    && chars.get(i + 1) == Some(&'&')
                    && matches!(chars.get(i + 2), Some('\'' | '"')) =>
            {
                let quote = chars[i + 2];
                let (end, body) = quoted_end(&chars, i + 2, quote, false);
                let (escape, end) = uescape(&chars, end, sql)?;
                let decoded = decode(&body, escape, i, &chars, sql)?;
                let doubled = decoded.replace(quote, &format!("{quote}{quote}"));
                let written: Vec<char> = format!("{quote}{doubled}{quote}").chars().collect();
                for (k, slot) in out[i..end].iter_mut().enumerate() {
                    *slot = written.get(k).copied().unwrap_or(' ');
                }
                changed = true;
                i = end;
            }
            _ => i += 1,
        }
    }
    Ok(changed.then(|| out.into_iter().collect()))
}

/// The index past the comment opening at `start`, nested ones in it.
fn comment_end(chars: &[char], start: usize) -> usize {
    let (mut depth, mut i) = (0, start);
    while i + 1 < chars.len() {
        match (chars[i], chars[i + 1]) {
            ('/', '*') => (depth, i) = (depth + 1, i + 2),
            ('*', '/') if depth == 1 => return i + 2,
            ('*', '/') => (depth, i) = (depth - 1, i + 2),
            _ => i += 1,
        }
    }
    chars.len()
}

/// The index past the string or identifier `quote` opens at `start`, and its text, a doubled
/// quote read as one (and a backslash escaping the next character in an `E'…'`).
fn quoted_end(chars: &[char], start: usize, quote: char, escaped: bool) -> (usize, String) {
    let (mut i, mut body) = (start + 1, String::new());
    while i < chars.len() {
        match chars[i] {
            '\\' if escaped => {
                body.extend(chars.get(i..i + 2).unwrap_or(&chars[i..]));
                i += 2;
            }
            c if c == quote && chars.get(i + 1) == Some(&quote) => {
                body.push(quote);
                i += 2;
            }
            c if c == quote => return (i + 1, body),
            c => {
                body.push(c);
                i += 1;
            }
        }
    }
    (chars.len(), body)
}

/// The index past the dollar-quoted string opening at `start` (`$$` or `$tag$`), None where it
/// opens none (a parameter, `$1`).
fn dollar_end(chars: &[char], start: usize) -> Option<usize> {
    let close = (start + 1..chars.len()).find(|&k| chars[k] == '$')?;
    let tag = &chars[start..=close];
    let valid = (tag[1..tag.len() - 1].iter()).all(|c| c.is_alphanumeric() || *c == '_')
        && !tag.get(1).is_some_and(char::is_ascii_digit);
    if !valid {
        return None;
    }
    let found = (close + 1..chars.len()).find(|&k| chars[k..].starts_with(tag));
    Some(found.map_or(chars.len(), |k| k + tag.len()))
}

/// The escape character of the literal ending at `end`, `\` or its UESCAPE clause's, and the
/// index past the clause.
fn uescape(chars: &[char], end: usize, sql: &str) -> Result<(char, usize), Refusal> {
    let mut k = end;
    while k < chars.len() && chars[k].is_whitespace() {
        k += 1;
    }
    let word: String = chars
        .get(k..k + 7)
        .map(|w| w.iter().collect())
        .unwrap_or_default();
    let past = chars
        .get(k + 7)
        .is_none_or(|c| !(c.is_alphanumeric() || *c == '_'));
    if !(word.eq_ignore_ascii_case("uescape") && past) {
        return Ok(('\\', end));
    }
    let mut s = k + 7;
    while s < chars.len() && chars[s].is_whitespace() {
        s += 1;
    }
    if chars.get(s) != Some(&'\'') {
        return Err(near(
            chars,
            s,
            sql,
            "UESCAPE must be followed by a simple string literal",
        ));
    }
    let (past, body) = quoted_end(chars, s, '\'', false);
    let mut escape = body.chars();
    match (escape.next(), escape.next()) {
        (Some(c), None)
            if !c.is_ascii_hexdigit() && !matches!(c, '+' | '\'' | '"') && !c.is_whitespace() =>
        {
            Ok((c, past))
        }
        _ => Err(near(chars, s, sql, "invalid Unicode escape character")),
    }
}

/// scanner_yyerror: `message` at the token at `s`, which it names, or at the end of input.
fn near(chars: &[char], s: usize, sql: &str, message: &str) -> Refusal {
    let word = |c: &char| c.is_alphanumeric() || *c == '_';
    let token: String = match chars.get(s) {
        None => {
            return Refusal::new("42601", format!("{message} at end of input"))
                .at(location(sql, s), Point::At);
        }
        Some('\'') => chars[s..quoted_end(chars, s, '\'', false).0]
            .iter()
            .collect(),
        Some(c) if word(c) => chars[s..].iter().take_while(|c| word(c)).collect(),
        Some(c) => c.to_string(),
    };
    Refusal::new("42601", format!("{message} at or near \"{token}\""))
        .at(location(sql, s), Point::At)
}

/// str_udeunicode: the literal's text with its escapes decoded. Postgres places an error at the
/// escape's index in the text with its doubled quotes read as one, past the `U&'` at `start`.
fn decode(
    body: &str,
    escape: char,
    start: usize,
    chars: &[char],
    sql: &str,
) -> Result<String, Refusal> {
    let text: Vec<char> = body.chars().collect();
    let at = |k: usize| location(sql, (start + 3 + k).min(chars.len()));
    let invalid_pair =
        |k: usize| Refusal::new("42601", "invalid Unicode surrogate pair").at(at(k), Point::At);
    let hex = |from: usize, n: usize| -> Option<u32> {
        let digits: String = text.get(from..from + n)?.iter().collect();
        (digits.chars().all(|c| c.is_ascii_hexdigit()))
            .then(|| u32::from_str_radix(&digits, 16).ok())
            .flatten()
    };
    let (mut out, mut pair_first, mut k) = (String::new(), None::<u32>, 0);
    while k < text.len() {
        if text[k] != escape {
            if pair_first.is_some() {
                return Err(invalid_pair(k));
            }
            out.push(text[k]);
            k += 1;
            continue;
        }
        if text.get(k + 1) == Some(&escape) {
            if pair_first.is_some() {
                return Err(invalid_pair(k));
            }
            out.push(escape);
            k += 2;
            continue;
        }
        let (code, width) = match (hex(k + 1, 4), text.get(k + 1)) {
            (Some(code), _) => (code, 5),
            (None, Some('+')) if let Some(code) = hex(k + 2, 6) => (code, 8),
            _ => {
                return Err(Refusal::new("42601", "invalid Unicode escape")
                    .hint("Unicode escapes must be \\XXXX or \\+XXXXXX.")
                    .at(at(k), Point::At));
            }
        };
        if code == 0 || code > 0x10FFFF {
            return Err(Refusal::new("42601", "invalid Unicode escape value").at(at(k), Point::At));
        }
        let first = (0xD800..=0xDBFF).contains(&code);
        let second = (0xDC00..=0xDFFF).contains(&code);
        let code = match pair_first.take() {
            Some(high) if second => 0x10000 + ((high - 0xD800) << 10) + (code - 0xDC00),
            Some(_) => return Err(invalid_pair(k)),
            None if second => return Err(invalid_pair(k)),
            None if first => {
                pair_first = Some(code);
                k += width;
                continue;
            }
            None => code,
        };
        out.push(char::from_u32(code).expect("a code point past the checks"));
        k += width;
    }
    match pair_first {
        Some(_) => Err(invalid_pair(text.len())),
        None => Ok(out),
    }
}

/// The 1-based line and column of the character at `index` of `sql`.
fn location(sql: &str, index: usize) -> (u64, u64) {
    let before: Vec<char> = sql.chars().take(index).collect();
    let line = before.iter().filter(|&&c| c == '\n').count() + 1;
    let column = before.iter().rev().take_while(|&&c| c != '\n').count() + 1;
    (line as u64, column as u64)
}

/// Each `N'…'` as Postgres reads it: the string cast to bpchar.
pub fn national(statements: &mut Vec<Statement>) {
    let _ = visit_expressions_mut(statements, |expr| {
        if let Expr::Value(ValueWithSpan {
            value: Value::NationalStringLiteral(text),
            span,
        }) = expr
        {
            *expr = Expr::Cast {
                kind: CastKind::DoubleColon,
                expr: Box::new(Expr::Value(ValueWithSpan {
                    value: Value::SingleQuotedString(std::mem::take(text)),
                    span: *span,
                })),
                data_type: DataType::Custom(ObjectName::from(vec![Ident::new("bpchar")]), vec![]),
                array: false,
                format: None,
            };
        }
        ControlFlow::<()>::Continue(())
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decoded(sql: &str) -> String {
        unicode_escapes(sql)
            .unwrap()
            .unwrap_or_else(|| sql.to_owned())
    }

    /// `sql` with `from` replaced by `to` padded to `from`'s length in characters.
    fn padded(sql: &str, from: &str, to: &str) -> String {
        sql.replacen(from, &format!("{to:<0$}", from.chars().count()), 1)
    }

    #[test]
    fn decodes_unicode_escapes_in_place() {
        for (sql, from, to) in [
            (
                r"SELECT U&'d\0061t\+000061', 1",
                r"U&'d\0061t\+000061'",
                "'data'",
            ),
            (
                "SELECT U&'d!0061t' UESCAPE '!' x",
                "U&'d!0061t' UESCAPE '!'",
                "'dat'",
            ),
            (r#"SELECT u&"d\0061t""#, r#"u&"d\0061t""#, r#""dat""#),
            // A doubled escape is the escape; a quote decoded is doubled again.
            (r"SELECT U&'a\\b\0027'", r"U&'a\\b\0027'", r"'a\b'''"),
            // Surrogate pairs make one character.
            (r"SELECT U&'\D83D\DE00'", r"U&'\D83D\DE00'", "'\u{1F600}'"),
        ] {
            assert_eq!(decoded(sql), padded(sql, from, to), "{sql}");
        }
        // Not in other strings, identifiers or comments.
        for sql in [
            "SELECT 'U&''x''', E'\\'U&''', \"U&'\", $$U&'$$ -- U&'\n",
            "SELECT 1 /* U&' /* */ */",
            "SELECT xU&'a'",
        ] {
            assert_eq!(unicode_escapes(sql).unwrap(), None, "{sql}");
        }
    }

    #[test]
    fn refuses_escapes_as_postgres_does() {
        let refused = |sql: &str| {
            let r = unicode_escapes(sql).unwrap_err();
            (r.to_string(), format!("{r:?}"))
        };
        let (message, at) = refused("SELECT U&'\\006'");
        assert_eq!(message, "invalid Unicode escape");
        assert!(at.contains("(1, 11)"), "{at}");
        assert_eq!(
            refused("SELECT U&'\\0000'").0,
            "invalid Unicode escape value"
        );
        let (message, at) = refused("SELECT U&'\\D800'");
        assert_eq!(message, "invalid Unicode surrogate pair");
        assert!(at.contains("(1, 16)"), "{at}");
        assert_eq!(
            refused("SELECT U&'\\DC00'").0,
            "invalid Unicode surrogate pair"
        );
        assert_eq!(
            refused("SELECT U&'a' UESCAPE 'ab'").0,
            "invalid Unicode escape character at or near \"'ab'\""
        );
        assert_eq!(
            refused("SELECT U&'a' UESCAPE '+'").0,
            "invalid Unicode escape character at or near \"'+'\""
        );
        assert_eq!(
            refused("SELECT U&'a' UESCAPE 'b'").0,
            "invalid Unicode escape character at or near \"'b'\""
        );
        // At the token after UESCAPE, as Postgres's parser places it.
        let (message, at) = refused("SELECT U&'a' UESCAPE xy");
        assert_eq!(
            message,
            "UESCAPE must be followed by a simple string literal at or near \"xy\""
        );
        assert!(at.contains("(1, 22)"), "{at}");
        assert_eq!(
            refused("SELECT U&'a' UESCAPE").0,
            "UESCAPE must be followed by a simple string literal at end of input"
        );
    }
}
