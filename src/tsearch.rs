//! tsvector and tsquery (6h-6h): Postgres's text search types, as their output functions print
//! them, marked so (pgtypes.rs). tsvectorin sorts a vector's lexemes and merges their positions,
//! so its text is canonical, and equal vectors have equal text; tsqueryin keeps a query's tree,
//! which tsqueryout prints with the parentheses its operators' priorities need. Both ports follow
//! tsvector.c, tsvector_parser.c and tsquery.c of Postgres 17, whose messages they give.

use crate::server::Refusal;

/// The longest lexeme (WordEntry.len), the most bytes of a vector's lexemes (WordEntry.pos).
pub const MAXSTRLEN: usize = (1 << 11) - 1;
pub const MAXSTRPOS: usize = (1 << 20) - 1;
/// One past the greatest position; LIMITPOS keeps a position below it.
pub const MAXENTRYPOS: i64 = 1 << 14;
/// The most positions of one lexeme.
pub const MAXNUMPOS: usize = 256;

/// LIMITPOS: a position past the greatest is the greatest.
pub fn limit_pos(pos: i64) -> i64 {
    if pos >= MAXENTRYPOS {
        MAXENTRYPOS - 1
    } else {
        pos
    }
}

/// WordEntryPos: a position in the low 14 bits, its weight (D 0 to A 3) in the top two.
pub fn wep_pos(wep: u16) -> u16 {
    wep & 0x3fff
}

pub fn wep_weight(wep: u16) -> u16 {
    wep >> 14
}

pub fn wep(pos: u16, weight: u16) -> u16 {
    (weight << 14) | (pos & 0x3fff)
}

/// A lexeme of a tsvector and its positions, each a WordEntryPos, in order and unique.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Lexeme {
    pub word: String,
    pub pos: Vec<u16>,
}

/// A tsvector: its lexemes in tsCompareString's order (bytewise, a prefix first), each once.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Tsvector(pub Vec<Lexeme>);

/// isspace in the database's locale (en_US.UTF-8, as the leaves'), iswspace past ASCII: glibc's
/// space class, which leaves out the no-break spaces.
pub fn is_space(c: char) -> bool {
    match c {
        ' ' | '\t' | '\n' | '\u{b}' | '\u{c}' | '\r' => true,
        _ if c.is_ascii() => false,
        '\u{1680}' | '\u{2000}'..='\u{2006}' | '\u{2008}'..='\u{200a}' => true,
        '\u{2028}' | '\u{2029}' | '\u{205f}' | '\u{3000}' => true,
        _ => false,
    }
}

/// gettoken_tsvector's state: tsvectorin's, and tsqueryin's, whose operators end a value
/// (`opr_is_delim`) and whose messages name tsquery; websearch_to_tsquery's takes no quotes
/// or backslashes.
pub(crate) struct ValueParser<'a> {
    /// The whole input, which the messages quote.
    pub(crate) text: &'a str,
    pub(crate) opr_is_delim: bool,
    pub(crate) is_tsquery: bool,
    pub(crate) is_web: bool,
}

/// A value gettoken_tsvector read: its text, positions (tsvectorin's) and where it stopped.
pub(crate) struct Token {
    pub(crate) word: String,
    pub(crate) pos: Vec<u16>,
    pub(crate) end: usize,
}

/// ISOPERATOR: the characters that end a tsquery's value.
pub(crate) fn is_operator(c: char) -> bool {
    matches!(c, '!' | '&' | '|' | '(' | ')' | '<')
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Wait {
    Word,
    EndWord,
    NextChar,
    EndComplex,
    PosInfo,
    InPosInfo,
    PosDelim,
    CharComplex,
}

impl ValueParser<'_> {
    fn syntax(&self) -> Refusal {
        let what = if self.is_tsquery {
            "tsquery"
        } else {
            "tsvector"
        };
        Refusal::new(
            "42601",
            format!("syntax error in {what}: \"{}\"", self.text),
        )
    }

    /// gettoken_tsvector from the byte `at` of the text: None at its end.
    pub(crate) fn token(&self, at: usize) -> Result<Option<Token>, Refusal> {
        let bytes = self.text.as_bytes();
        let mut i = at;
        let mut word = String::new();
        let mut pos: Vec<u16> = Vec::new();
        let mut state = Wait::Word;
        let mut old = Wait::EndWord;
        let done = |word: String, pos: Vec<u16>, end: usize| Ok(Some(Token { word, pos, end }));
        loop {
            // The character at i, NUL past the end as a C string has it.
            let c = self.text[i..].chars().next().unwrap_or('\0');
            match state {
                Wait::Word => {
                    if c == '\0' {
                        return Ok(None);
                    } else if !self.is_web && c == '\'' {
                        state = Wait::EndComplex;
                    } else if !self.is_web && c == '\\' {
                        state = Wait::NextChar;
                        old = Wait::EndWord;
                    } else if (self.opr_is_delim && is_operator(c)) || (self.is_web && c == '"') {
                        return Err(self.syntax());
                    } else if !is_space(c) {
                        word.push(c);
                        state = Wait::EndWord;
                    }
                }
                Wait::NextChar => {
                    if c == '\0' {
                        return Err(Refusal::new(
                            "42601",
                            format!("there is no escaped character: \"{}\"", self.text),
                        ));
                    }
                    word.push(c);
                    state = old;
                }
                Wait::EndWord => {
                    if !self.is_web && c == '\\' {
                        state = Wait::NextChar;
                        old = Wait::EndWord;
                    } else if is_space(c)
                        || c == '\0'
                        || (self.opr_is_delim && is_operator(c))
                        || (self.is_web && c == '"')
                    {
                        if word.is_empty() {
                            return Err(self.syntax());
                        }
                        return done(word, pos, i);
                    } else if c == ':' {
                        if word.is_empty() {
                            return Err(self.syntax());
                        }
                        if self.opr_is_delim {
                            return done(word, pos, i);
                        }
                        state = Wait::InPosInfo;
                    } else {
                        word.push(c);
                    }
                }
                Wait::EndComplex => {
                    if !self.is_web && c == '\'' {
                        state = Wait::CharComplex;
                    } else if !self.is_web && c == '\\' {
                        state = Wait::NextChar;
                        old = Wait::EndComplex;
                    } else if c == '\0' {
                        return Err(self.syntax());
                    } else {
                        word.push(c);
                    }
                }
                Wait::CharComplex => {
                    if !self.is_web && c == '\'' {
                        word.push(c);
                        state = Wait::EndComplex;
                    } else {
                        if word.is_empty() {
                            return Err(self.syntax());
                        }
                        if self.opr_is_delim {
                            return done(word, pos, i);
                        }
                        // The character after the quote is read again.
                        state = Wait::PosInfo;
                        continue;
                    }
                }
                Wait::PosInfo => {
                    if c == ':' {
                        state = Wait::InPosInfo;
                    } else {
                        return done(word, pos, i);
                    }
                }
                Wait::InPosInfo => {
                    if !c.is_ascii_digit() {
                        return Err(self.syntax());
                    }
                    let digits = bytes[i..].iter().take_while(|b| b.is_ascii_digit());
                    // atoi, as glibc's strtol reads it: past a long's range, LONG_MAX; then an int.
                    let mut value: i64 = 0;
                    for d in digits {
                        value = value.saturating_mul(10).saturating_add(i64::from(d - b'0'));
                    }
                    let value = limit_pos(i64::from(value as i32));
                    let p = wep(value as u16, 0);
                    if wep_pos(p) == 0 {
                        return Err(Refusal::new(
                            "42601",
                            format!("wrong position info in tsvector: \"{}\"", self.text),
                        ));
                    }
                    pos.push(p);
                    state = Wait::PosDelim;
                }
                Wait::PosDelim => {
                    let weight = match c {
                        ',' => {
                            state = Wait::InPosInfo;
                            None
                        }
                        'a' | 'A' | '*' => Some(3),
                        'b' | 'B' => Some(2),
                        'c' | 'C' => Some(1),
                        'd' | 'D' => Some(0),
                        _ if is_space(c) || c == '\0' => return done(word, pos, i),
                        _ if !c.is_ascii_digit() => return Err(self.syntax()),
                        _ => None,
                    };
                    if let Some(weight) = weight {
                        let last = pos.last_mut().expect("a position before its weight");
                        if wep_weight(*last) != 0 {
                            return Err(self.syntax());
                        }
                        *last = wep(wep_pos(*last), weight);
                    }
                }
            }
            i += c.len_utf8().max(1);
        }
    }
}

/// uniquePos: positions in order, each once with the greatest weight it was given, at most
/// MAXNUMPOS of them and none past the greatest position's first.
fn unique_pos(mut pos: Vec<u16>) -> Vec<u16> {
    if pos.len() <= 1 {
        return pos;
    }
    pos.sort_by_key(|p| wep_pos(*p));
    let mut out: Vec<u16> = vec![pos[0]];
    for &p in &pos[1..] {
        let last = out.last_mut().expect("one at least");
        if wep_pos(p) != wep_pos(*last) {
            out.push(p);
            if out.len() >= MAXNUMPOS || i64::from(wep_pos(p)) == MAXENTRYPOS - 1 {
                break;
            }
        } else if wep_weight(p) > wep_weight(*last) {
            *last = wep(wep_pos(*last), wep_weight(p));
        }
    }
    out
}

/// The space a vector's lexemes and positions take (uniqueentry's buflen), which MAXSTRPOS
/// bounds.
fn data_len(lexemes: &[Lexeme]) -> usize {
    let mut len = 0;
    for l in lexemes {
        len += l.word.len();
        if !l.pos.is_empty() {
            len = (len + 1) & !1;
            len += 2 + 2 * l.pos.len();
        }
    }
    len
}

fn too_long_word(len: usize) -> Refusal {
    Refusal::new(
        "54000",
        format!("word is too long ({len} bytes, max {MAXSTRLEN} bytes)"),
    )
}

fn too_long_string(len: usize) -> Refusal {
    Refusal::new(
        "54000",
        format!("string is too long for tsvector ({len} bytes, max {MAXSTRPOS} bytes)"),
    )
}

impl Tsvector {
    /// tsvectorin.
    pub fn parse(text: &str) -> Result<Self, Refusal> {
        let parser = ValueParser {
            text,
            opr_is_delim: false,
            is_tsquery: false,
            is_web: false,
        };
        let mut lexemes: Vec<Lexeme> = Vec::new();
        let (mut at, mut used) = (0, 0);
        while let Some(token) = parser.token(at)? {
            if token.word.len() > MAXSTRLEN {
                return Err(too_long_word(token.word.len()));
            }
            if used > MAXSTRPOS {
                return Err(too_long_string(used));
            }
            used += token.word.len();
            at = token.end;
            lexemes.push(Lexeme {
                word: token.word,
                pos: token.pos,
            });
        }
        let vector = Self::unique(lexemes);
        let len = data_len(&vector.0);
        if len > MAXSTRPOS {
            return Err(too_long_string(len));
        }
        Ok(vector)
    }

    /// uniqueentry: the lexemes in order, each once, with the positions of all its copies.
    pub fn unique(mut lexemes: Vec<Lexeme>) -> Self {
        lexemes.sort_by(|a, b| a.word.as_bytes().cmp(b.word.as_bytes()));
        let mut out: Vec<Lexeme> = Vec::with_capacity(lexemes.len());
        for l in lexemes {
            match out.last_mut() {
                Some(last) if last.word == l.word => last.pos.extend(l.pos),
                _ => out.push(l),
            }
        }
        for l in &mut out {
            l.pos = unique_pos(std::mem::take(&mut l.pos));
        }
        Self(out)
    }

    /// tsvectorout.
    pub fn text(&self) -> String {
        let mut out = String::new();
        for (i, l) in self.0.iter().enumerate() {
            if i != 0 {
                out.push(' ');
            }
            quote_into(&mut out, &l.word);
            for (k, &p) in l.pos.iter().enumerate() {
                out.push(if k == 0 { ':' } else { ',' });
                out.push_str(&wep_pos(p).to_string());
                match wep_weight(p) {
                    3 => out.push('A'),
                    2 => out.push('B'),
                    1 => out.push('C'),
                    _ => {}
                }
            }
        }
        out
    }

    /// tsvectorsend: the count of lexemes, each lexeme NUL-terminated, its count of positions and
    /// the positions.
    pub fn send(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend((self.0.len() as u32).to_be_bytes());
        for l in &self.0 {
            out.extend(l.word.as_bytes());
            out.push(0);
            out.extend((l.pos.len() as u16).to_be_bytes());
            for p in &l.pos {
                out.extend(p.to_be_bytes());
            }
        }
        out
    }

    /// tsvectorrecv: refused as its elog()s refuse (XX000), a short message as pq_getmsg* does.
    /// Lexemes out of order are sorted, not merged, as tsvectorrecv's qsort leaves them.
    pub fn recv(raw: &[u8]) -> Result<Self, Refusal> {
        let mut r = Reader { raw, at: 0 };
        let n = r.int32()?;
        if n < 0 || n as usize > MAXSTRPOS {
            return Err(internal("invalid size of tsvector"));
        }
        let mut lexemes = Vec::with_capacity((n as usize).min(1024));
        let mut len = 0;
        let mut sorted = true;
        for _ in 0..n {
            let word = r.string()?;
            let npos = r.int16()?;
            if word.is_empty() {
                return Err(internal("invalid tsvector: empty lexeme"));
            }
            if word.len() > MAXSTRLEN {
                return Err(internal("invalid tsvector: lexeme too long"));
            }
            if len > MAXSTRPOS {
                return Err(internal(
                    "invalid tsvector: maximum total lexeme length exceeded",
                ));
            }
            if usize::from(npos) > MAXNUMPOS {
                return Err(internal("unexpected number of tsvector positions"));
            }
            if let Some(Lexeme { word: last, .. }) = lexemes.last()
                && word.as_bytes() <= last.as_bytes()
            {
                sorted = false;
            }
            len += word.len();
            let mut pos = Vec::with_capacity(usize::from(npos));
            for k in 0..npos {
                let p = r.int16()?;
                if k > 0 && wep_pos(p) <= wep_pos(pos[usize::from(k) - 1]) {
                    return Err(internal("position information is misordered"));
                }
                pos.push(p);
            }
            if npos > 0 {
                len = (len + 1) & !1;
                len += 2 + 2 * usize::from(npos);
            }
            lexemes.push(Lexeme { word, pos });
        }
        if len > MAXSTRPOS {
            return Err(internal(
                "invalid tsvector: maximum total lexeme length exceeded",
            ));
        }
        if !sorted {
            lexemes.sort_by(|a, b| a.word.as_bytes().cmp(b.word.as_bytes()));
        }
        r.all()?;
        Ok(Self(lexemes))
    }
}

/// A lexeme or operand quoted as tsvectorout and tsqueryout write it: `'` and `\` doubled.
fn quote_into(out: &mut String, word: &str) {
    out.push('\'');
    for c in word.chars() {
        if c == '\'' || c == '\\' {
            out.push(c);
        }
        out.push(c);
    }
    out.push('\'');
}

fn internal(message: &str) -> Refusal {
    Refusal::new("XX000", message)
}

/// pq_getmsg*'s reading of a binary value.
struct Reader<'a> {
    raw: &'a [u8],
    at: usize,
}

impl Reader<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8], Refusal> {
        let Some(bytes) = self.raw.get(self.at..self.at + n) else {
            return Err(Refusal::new("08P01", "insufficient data left in message"));
        };
        self.at += n;
        Ok(bytes)
    }

    fn int32(&mut self) -> Result<i32, Refusal> {
        let b = self.take(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn int16(&mut self) -> Result<u16, Refusal> {
        let b = self.take(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }

    fn int8(&mut self) -> Result<u8, Refusal> {
        Ok(self.take(1)?[0])
    }

    /// pq_getmsgstring: up to a NUL, which a message without one lacks.
    fn string(&mut self) -> Result<String, Refusal> {
        let rest = &self.raw[self.at..];
        let Some(end) = rest.iter().position(|&b| b == 0) else {
            return Err(Refusal::new("08P01", "invalid string in message"));
        };
        let text = std::str::from_utf8(&rest[..end])
            .map_err(|_| Refusal::new("22021", "invalid byte sequence for encoding \"UTF8\""))?;
        self.at += end + 1;
        Ok(text.to_owned())
    }

    /// The value's end: bytes past it are left over, which a bind parameter and COPY refuse.
    fn all(&self) -> Result<(), Refusal> {
        match self.at == self.raw.len() {
            true => Ok(()),
            false => Err(Refusal::new("22P03", "incorrect binary data format")),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// tsquery

/// A tsquery's operators, numbered as Postgres's OP_NOT to OP_PHRASE.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Op {
    Not = 1,
    And = 2,
    Or = 3,
    Phrase = 4,
}

impl Op {
    /// tsearch_op_priority.
    fn priority(self) -> i32 {
        match self {
            Op::Not => 4,
            Op::And => 2,
            Op::Or => 1,
            Op::Phrase => 3,
        }
    }
}

/// A query's tree. A Stop is a stop word's place, which no query keeps: to_tsquery's cleanup
/// removes them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Node {
    Val {
        word: String,
        /// Bits of the weights asked for: A 8, B 4, C 2, D 1; none is any.
        weight: u8,
        prefix: bool,
    },
    Stop,
    Not(Box<Node>),
    Bin {
        op: Op,
        distance: u16,
        left: Box<Node>,
        right: Box<Node>,
    },
}

/// A tsquery: None is the empty query, which matches nothing.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Tsquery(pub Option<Node>);

/// An item of a query in Postgres's polish notation: an operator, then its right operand, then
/// its left.
#[derive(Clone, Debug)]
pub(crate) enum Item {
    Val {
        word: String,
        weight: u8,
        prefix: bool,
    },
    Stop,
    Op {
        op: Op,
        distance: u16,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum QueryState {
    FirstOperand,
    Operand,
    Operator,
}

/// What parse_tsquery's tokenizers read.
enum QueryToken {
    End,
    Err,
    Val {
        word: String,
        weight: u8,
        prefix: bool,
    },
    Opr {
        op: Op,
        distance: u16,
    },
    Open,
    Close,
}

/// Which of parse_tsquery's tokenizers reads the text.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Syntax {
    /// tsqueryin's and to_tsquery's.
    Standard,
    /// websearch_to_tsquery's.
    Web,
    /// plainto_tsquery's and phraseto_tsquery's: the whole text one value.
    Plain,
}

/// parse_tsquery's state.
pub(crate) struct QueryParser<'a> {
    text: &'a str,
    at: usize,
    count: i32,
    state: QueryState,
    syntax: Syntax,
    /// The items pushed, in the order pushed: polish notation backwards (parse_tsquery lcons's).
    pushed: Vec<Item>,
    /// The parentheses open.
    depth: usize,
    /// The bytes of the operands so far, with their NULs (sumlen).
    sumlen: usize,
    values: ValueParser<'a>,
    /// The NOTICEs parse_tsquery raises, which the caller sends.
    pub(crate) notices: Vec<String>,
}

/// What a value of the query becomes (parse_tsquery's PushFunction): tsqueryin's the value
/// itself, to_tsquery's its lexemes.
pub(crate) type PushVal<'f> =
    dyn FnMut(&mut QueryParser<'_>, &str, u8, bool) -> Result<(), Refusal> + 'f;

fn query_syntax(text: &str) -> Refusal {
    Refusal::new("42601", format!("syntax error in tsquery: \"{text}\""))
}

impl<'a> QueryParser<'a> {
    pub(crate) fn new(text: &'a str, syntax: Syntax) -> Self {
        Self {
            text,
            at: 0,
            count: 0,
            state: QueryState::FirstOperand,
            syntax,
            pushed: Vec::new(),
            depth: 0,
            sumlen: 0,
            values: ValueParser {
                text,
                opr_is_delim: true,
                is_tsquery: true,
                is_web: syntax == Syntax::Web,
            },
            notices: Vec::new(),
        }
    }

    fn here(&self) -> char {
        self.text[self.at..].chars().next().unwrap_or('\0')
    }

    fn next_char(&mut self) {
        self.at += self.here().len_utf8().max(1);
    }

    /// pushValue.
    pub(crate) fn push_value(
        &mut self,
        word: &str,
        weight: u8,
        prefix: bool,
    ) -> Result<(), Refusal> {
        if word.len() > MAXSTRLEN {
            return Err(Refusal::new(
                "54000",
                format!("word is too long in tsquery: \"{}\"", self.text),
            ));
        }
        if self.sumlen > MAXSTRPOS {
            return Err(Refusal::new(
                "54000",
                format!("value is too big in tsquery: \"{}\"", self.text),
            ));
        }
        self.sumlen += word.len() + 1;
        self.pushed.push(Item::Val {
            word: word.to_owned(),
            weight,
            prefix,
        });
        Ok(())
    }

    /// pushOperator.
    pub(crate) fn push_operator(&mut self, op: Op, distance: u16) {
        let distance = if op == Op::Phrase { distance } else { 0 };
        self.pushed.push(Item::Op { op, distance });
    }

    /// pushStop.
    pub(crate) fn push_stop(&mut self) {
        self.pushed.push(Item::Stop);
    }

    /// get_modifiers: `:` and the weights and `*` after a value.
    fn modifiers(&mut self) -> (u8, bool) {
        let (mut weight, mut prefix) = (0, false);
        if self.here() != ':' {
            return (weight, prefix);
        }
        self.at += 1;
        loop {
            match self.here() {
                'a' | 'A' => weight |= 1 << 3,
                'b' | 'B' => weight |= 1 << 2,
                'c' | 'C' => weight |= 1 << 1,
                'd' | 'D' => weight |= 1,
                '*' => prefix = true,
                _ => return (weight, prefix),
            }
            self.at += 1;
        }
    }

    /// parse_phrase_operator: `<->` or `<N>`, followed by something.
    fn phrase_operator(&mut self) -> Result<Option<u16>, Refusal> {
        let bytes = self.text.as_bytes();
        let mut p = self.at;
        if bytes.get(p) != Some(&b'<') {
            return Ok(None);
        }
        p += 1;
        let mut distance: i64 = 1;
        match bytes.get(p) {
            Some(b'-') => p += 1,
            Some(b) if b.is_ascii_digit() => {
                let digits = bytes[p..].iter().take_while(|b| b.is_ascii_digit()).count();
                // strtol: ERANGE past a long's range.
                let value = self.text[p..p + digits].parse::<i64>().ok();
                match value {
                    Some(v) if v <= MAXENTRYPOS => distance = v,
                    _ => {
                        return Err(Refusal::new(
                            "22023",
                            format!(
                                "distance in phrase operator must be an integer value between \
                                 zero and {MAXENTRYPOS} inclusive"
                            ),
                        ));
                    }
                }
                p += digits;
            }
            _ => return Ok(None),
        }
        if bytes.get(p) != Some(&b'>') {
            return Ok(None);
        }
        p += 1;
        // PHRASE_FINISH is reached only on a character after the `>`.
        if p >= bytes.len() {
            return Ok(None);
        }
        self.at = p;
        Ok(Some(distance as u16))
    }

    /// parse_or_operator: websearch's `or`, not part of a word and before an operand.
    fn or_operator(&mut self) -> bool {
        let rest = &self.text[self.at..];
        if rest.len() < 2 || !rest[..2].eq_ignore_ascii_case("or") {
            return false;
        }
        let after = &rest[2..];
        let Some(first) = after.chars().next() else {
            return false;
        };
        if first == '-' || first == '_' || first.is_alphanumeric() {
            return false;
        }
        let mut chars = after.chars().skip(1);
        loop {
            match chars.next() {
                None => return false,
                Some(c) if !is_space(c) => break,
                Some(_) => {}
            }
        }
        self.at += 2;
        true
    }

    fn token(&mut self) -> Result<QueryToken, Refusal> {
        match self.syntax {
            Syntax::Standard => self.token_standard(),
            Syntax::Web => self.token_web(),
            Syntax::Plain => {
                if self.at >= self.text.len() {
                    return Ok(QueryToken::End);
                }
                let word = self.text[self.at..].to_owned();
                self.at = self.text.len();
                self.count += 1;
                Ok(QueryToken::Val {
                    word,
                    weight: 0,
                    prefix: false,
                })
            }
        }
    }

    /// gettoken_query_standard.
    fn token_standard(&mut self) -> Result<QueryToken, Refusal> {
        loop {
            let c = self.here();
            match self.state {
                QueryState::FirstOperand | QueryState::Operand => {
                    if c == '!' {
                        self.at += 1;
                        self.state = QueryState::Operand;
                        return Ok(QueryToken::Opr {
                            op: Op::Not,
                            distance: 0,
                        });
                    } else if c == '(' {
                        self.at += 1;
                        self.state = QueryState::Operand;
                        self.count += 1;
                        return Ok(QueryToken::Open);
                    } else if c == ':' {
                        return Ok(QueryToken::Err);
                    } else if !is_space(c) {
                        match self.values.token(self.at)? {
                            Some(token) => {
                                self.at = token.end;
                                let (weight, prefix) = self.modifiers();
                                self.state = QueryState::Operator;
                                return Ok(QueryToken::Val {
                                    word: token.word,
                                    weight,
                                    prefix,
                                });
                            }
                            None if self.state == QueryState::FirstOperand => {
                                return Ok(QueryToken::End);
                            }
                            None => {
                                return Err(Refusal::new(
                                    "42601",
                                    format!("no operand in tsquery: \"{}\"", self.text),
                                ));
                            }
                        }
                    }
                }
                QueryState::Operator => {
                    if c == '&' {
                        self.at += 1;
                        self.state = QueryState::Operand;
                        return Ok(QueryToken::Opr {
                            op: Op::And,
                            distance: 0,
                        });
                    } else if c == '|' {
                        self.at += 1;
                        self.state = QueryState::Operand;
                        return Ok(QueryToken::Opr {
                            op: Op::Or,
                            distance: 0,
                        });
                    } else if let Some(distance) = self.phrase_operator()? {
                        self.state = QueryState::Operand;
                        return Ok(QueryToken::Opr {
                            op: Op::Phrase,
                            distance,
                        });
                    } else if c == ')' {
                        self.at += 1;
                        self.count -= 1;
                        return Ok(if self.count < 0 {
                            QueryToken::Err
                        } else {
                            QueryToken::Close
                        });
                    } else if c == '\0' {
                        return Ok(if self.count != 0 {
                            QueryToken::Err
                        } else {
                            QueryToken::End
                        });
                    } else if !is_space(c) {
                        return Ok(QueryToken::Err);
                    }
                }
            }
            self.next_char();
        }
    }

    /// gettoken_query_websearch.
    fn token_web(&mut self) -> Result<QueryToken, Refusal> {
        loop {
            let c = self.here();
            match self.state {
                QueryState::FirstOperand | QueryState::Operand => {
                    if c == '-' {
                        self.at += 1;
                        self.state = QueryState::Operand;
                        return Ok(QueryToken::Opr {
                            op: Op::Not,
                            distance: 0,
                        });
                    } else if c == '"' {
                        // Everything in quotes is one value.
                        self.at += 1;
                        let start = self.at;
                        let end = self.text[start..]
                            .find('"')
                            .map_or(self.text.len(), |e| start + e);
                        let word = self.text[start..end].to_owned();
                        self.at = (end + 1).min(self.text.len());
                        self.state = QueryState::Operator;
                        self.count += 1;
                        return Ok(QueryToken::Val {
                            word,
                            weight: 0,
                            prefix: false,
                        });
                    } else if is_operator(c) {
                        self.at += 1;
                        self.state = QueryState::Operand;
                        continue;
                    } else if !is_space(c) {
                        match self.values.token(self.at)? {
                            Some(token) => {
                                self.at = token.end;
                                self.state = QueryState::Operator;
                                return Ok(QueryToken::Val {
                                    word: token.word,
                                    weight: 0,
                                    prefix: false,
                                });
                            }
                            None if self.state == QueryState::FirstOperand => {
                                return Ok(QueryToken::End);
                            }
                            None => {
                                // An operand at last.
                                self.push_stop();
                                return Ok(QueryToken::End);
                            }
                        }
                    }
                }
                QueryState::Operator => {
                    if c == '\0' {
                        return Ok(QueryToken::End);
                    } else if self.or_operator() {
                        self.state = QueryState::Operand;
                        return Ok(QueryToken::Opr {
                            op: Op::Or,
                            distance: 0,
                        });
                    } else if is_operator(c) {
                        self.at += 1;
                        continue;
                    } else if !is_space(c) {
                        // An implicit AND between operands.
                        self.state = QueryState::Operand;
                        return Ok(QueryToken::Opr {
                            op: Op::And,
                            distance: 0,
                        });
                    }
                }
            }
            self.next_char();
        }
    }

    /// cleanOpStack: the stacked operators of no lower priority than `op` pushed; NOT is right
    /// associative.
    fn clean_stack(&mut self, stack: &mut Vec<(Op, u16)>, op: Op) {
        while let Some(&(top, distance)) = stack.last() {
            let p = op.priority();
            if (op != Op::Not && p > top.priority()) || (op == Op::Not && p >= top.priority()) {
                break;
            }
            stack.pop();
            self.push_operator(top, distance);
        }
    }

    /// makepol.
    #[recursive::recursive]
    fn makepol(&mut self, push: &mut PushVal<'_>) -> Result<(), Refusal> {
        let mut stack: Vec<(Op, u16)> = Vec::new();
        loop {
            match self.token()? {
                QueryToken::End => break,
                QueryToken::Val {
                    word,
                    weight,
                    prefix,
                } => push(self, &word, weight, prefix)?,
                QueryToken::Opr { op, distance } => {
                    self.clean_stack(&mut stack, op);
                    if stack.len() >= 32 {
                        return Err(Refusal::new("54000", "tsquery is too complex"));
                    }
                    stack.push((op, distance));
                }
                QueryToken::Open => {
                    if self.depth == PARENTHESES {
                        return Err(Refusal::too_deep());
                    }
                    self.depth += 1;
                    self.makepol(push)?;
                    self.depth -= 1;
                }
                QueryToken::Close => {
                    self.clean_stack(&mut stack, Op::Or);
                    return Ok(());
                }
                QueryToken::Err => return Err(query_syntax(self.text)),
            }
        }
        self.clean_stack(&mut stack, Op::Or);
        Ok(())
    }

    /// parse_tsquery: the query, its stop words removed (cleanup_tsquery_stopwords), and the
    /// NOTICEs of an empty one.
    pub(crate) fn parse(
        mut self,
        push: &mut PushVal<'_>,
    ) -> Result<(Tsquery, Vec<String>), Refusal> {
        self.makepol(push)?;
        if self.pushed.is_empty() {
            self.notices.push(format!(
                "text-search query doesn't contain lexemes: \"{}\"",
                self.text
            ));
            return Ok((Tsquery(None), self.notices));
        }
        let items: Vec<Item> = self.pushed.into_iter().rev().collect();
        let node = from_items(&items)?;
        let mut notices = self.notices;
        let query = match node.has_stop() {
            false => Some(node),
            true => {
                let cleaned = clean_stop_words(node).0;
                if cleaned.is_none() {
                    notices.push(
                        "text-search query contains only stop words or doesn't contain \
                         lexemes, ignored"
                            .to_owned(),
                    );
                }
                cleaned
            }
        };
        Ok((Tsquery(query), notices))
    }
}

/// The parentheses a query nests at most: Postgres 17 read 8,160 with its default max_stack_depth.
const PARENTHESES: usize = 8_160;
/// The operators a query's tree nests at most, one in the other: plainto_tsquery of as many words.
const TREE: usize = 65_536;

/// findoprnd: the tree of items in polish notation, refused as malformed where an operand is
/// missing or left over.
pub(crate) fn from_items(items: &[Item]) -> Result<Node, Refusal> {
    #[recursive::recursive]
    fn node(items: &[Item], at: &mut usize, depth: usize) -> Result<Node, Refusal> {
        if depth > TREE {
            return Err(Refusal::too_deep());
        }
        let Some(item) = items.get(*at) else {
            return Err(internal("malformed tsquery: operand not found"));
        };
        *at += 1;
        Ok(match item {
            Item::Val {
                word,
                weight,
                prefix,
            } => Node::Val {
                word: word.clone(),
                weight: *weight,
                prefix: *prefix,
            },
            Item::Stop => Node::Stop,
            Item::Op { op: Op::Not, .. } => Node::Not(Box::new(node(items, at, depth + 1)?)),
            Item::Op { op, distance } => {
                let right = node(items, at, depth + 1)?;
                let left = node(items, at, depth + 1)?;
                Node::Bin {
                    op: *op,
                    distance: *distance,
                    left: Box::new(left),
                    right: Box::new(right),
                }
            }
        })
    }
    let mut at = 0;
    let tree = node(items, &mut at, 0)?;
    if at != items.len() {
        return Err(internal("malformed tsquery: extra nodes"));
    }
    Ok(tree)
}

/// clean_stopword_intree: the tree without its stop words, and the distances to add to the
/// phrase operators left and right of it.
fn clean_stop_words(node: Node) -> (Option<Node>, i32, i32) {
    match node {
        Node::Val { .. } => (Some(node), 0, 0),
        Node::Stop => (None, 0, 0),
        Node::Not(child) => match clean_stop_words(*child) {
            (Some(child), l, r) => (Some(Node::Not(Box::new(child))), l, r),
            (None, l, r) => (None, l, r),
        },
        Node::Bin {
            op,
            distance,
            left,
            right,
        } => {
            let (left, lladd, lradd) = clean_stop_words(*left);
            let (right, rladd, rradd) = clean_stop_words(*right);
            let phrase = op == Op::Phrase;
            let nd = if phrase { i32::from(distance) } else { 0 };
            match (left, right) {
                (None, None) => {
                    let add = match phrase {
                        true => lladd + nd + rladd,
                        false => lladd.max(rladd),
                    };
                    (None, add, add)
                }
                (None, Some(right)) => match phrase {
                    true => (Some(right), lladd + nd + rladd, rradd),
                    false => (Some(right), rladd, rradd),
                },
                (Some(left), None) => match phrase {
                    true => (Some(left), lladd, lradd + nd + rradd),
                    false => (Some(left), lladd, lradd),
                },
                (Some(left), Some(right)) => {
                    let (distance, l, r) = match phrase {
                        // int16 arithmetic, as the operator's distance field.
                        true => ((i32::from(distance) + lradd + rladd) as u16, lladd, rradd),
                        false => (distance, 0, 0),
                    };
                    let node = Node::Bin {
                        op,
                        distance,
                        left: Box::new(left),
                        right: Box::new(right),
                    };
                    (Some(node), l, r)
                }
            }
        }
    }
}

impl Node {
    fn has_stop(&self) -> bool {
        match self {
            Node::Val { .. } => false,
            Node::Stop => true,
            Node::Not(child) => child.has_stop(),
            Node::Bin { left, right, .. } => left.has_stop() || right.has_stop(),
        }
    }

    /// The items in polish notation.
    pub(crate) fn items(&self, out: &mut Vec<Item>) {
        match self {
            Node::Val {
                word,
                weight,
                prefix,
            } => out.push(Item::Val {
                word: word.clone(),
                weight: *weight,
                prefix: *prefix,
            }),
            Node::Stop => out.push(Item::Stop),
            Node::Not(child) => {
                out.push(Item::Op {
                    op: Op::Not,
                    distance: 0,
                });
                child.items(out);
            }
            Node::Bin {
                op,
                distance,
                left,
                right,
            } => {
                out.push(Item::Op {
                    op: *op,
                    distance: *distance,
                });
                right.items(out);
                left.items(out);
            }
        }
    }

    /// The number of items (tsquery_numnode).
    pub fn size(&self) -> usize {
        match self {
            Node::Val { .. } | Node::Stop => 1,
            Node::Not(child) => 1 + child.size(),
            Node::Bin { left, right, .. } => 1 + left.size() + right.size(),
        }
    }

    /// infix: tsqueryout's text of the node under an operator of `parent` priority, as its right
    /// operand where `is_right`. Where `shaped`, a right operand of its parent's priority is
    /// parenthesized as a phrase's is: tsqueryout leaves out the parentheses of `a & (b & c)`,
    /// whose text tsqueryin reads as `(a & b) & c`, another tree that compares unequal.
    fn infix(&self, out: &mut String, parent: i32, is_right: bool, shaped: bool) {
        match self {
            Node::Val {
                word,
                weight,
                prefix,
            } => {
                quote_into(out, word);
                if *weight != 0 || *prefix {
                    out.push(':');
                    if *prefix {
                        out.push('*');
                    }
                    for (bit, c) in [(8, 'A'), (4, 'B'), (2, 'C'), (1, 'D')] {
                        if weight & bit != 0 {
                            out.push(c);
                        }
                    }
                }
            }
            Node::Stop => {}
            Node::Not(child) => {
                let priority = Op::Not.priority();
                if priority < parent {
                    out.push_str("( ");
                }
                out.push('!');
                child.infix(out, priority, false, shaped);
                if priority < parent {
                    out.push_str(" )");
                }
            }
            Node::Bin {
                op,
                distance,
                left,
                right,
            } => {
                let priority = op.priority();
                let parens = priority < parent
                    || (is_right && priority == parent && (*op == Op::Phrase || shaped));
                if parens {
                    out.push_str("( ");
                }
                left.infix(out, priority, false, shaped);
                match op {
                    Op::Or => out.push_str(" | "),
                    Op::And => out.push_str(" & "),
                    Op::Phrase if *distance != 1 => out.push_str(&format!(" <{distance}> ")),
                    _ => out.push_str(" <-> "),
                }
                right.infix(out, priority, true, shaped);
                if parens {
                    out.push_str(" )");
                }
            }
        }
    }
}

impl Tsquery {
    /// tsqueryin, and the NOTICE of an empty query.
    pub fn parse_noticed(text: &str) -> Result<(Self, Vec<String>), Refusal> {
        QueryParser::new(text, Syntax::Standard).parse(
            &mut |p: &mut QueryParser<'_>, word: &str, weight, prefix| {
                p.push_value(word, weight, prefix)
            },
        )
    }

    /// tsqueryin, its NOTICE left out: of a value strata stored, which raised it once.
    pub fn parse(text: &str) -> Result<Self, Refusal> {
        Self::parse_noticed(text).map(|(q, _)| q)
    }

    /// tsqueryout.
    pub fn text(&self) -> String {
        self.infix(false)
    }

    /// The text strata keeps the query as: tsqueryout's, with the parentheses of right operands
    /// of their parent's priority, so that tsqueryin reads it back as the same tree (Node::infix).
    /// The same as tsqueryout's but for those.
    pub fn stored(&self) -> String {
        self.infix(true)
    }

    fn infix(&self, shaped: bool) -> String {
        let mut out = String::new();
        if let Some(node) = &self.0 {
            node.infix(&mut out, -1, false, shaped);
        }
        out
    }

    /// tsquerysend: the count of items, then each in polish notation.
    pub fn send(&self) -> Vec<u8> {
        let mut items = Vec::new();
        if let Some(node) = &self.0 {
            node.items(&mut items);
        }
        let mut out = Vec::new();
        out.extend((items.len() as u32).to_be_bytes());
        for item in items {
            match item {
                Item::Val {
                    word,
                    weight,
                    prefix,
                } => {
                    out.extend([1, weight, u8::from(prefix)]);
                    out.extend(word.as_bytes());
                    out.push(0);
                }
                Item::Op { op, distance } => {
                    out.extend([2, op as u8]);
                    if op == Op::Phrase {
                        out.extend(distance.to_be_bytes());
                    }
                }
                Item::Stop => out.push(3),
            }
        }
        out
    }

    /// tsqueryrecv, refused as its elog()s refuse.
    pub fn recv(raw: &[u8]) -> Result<Self, Refusal> {
        let mut r = Reader { raw, at: 0 };
        let size = r.int32()? as u32;
        if size as usize > (0x3fff_ffff / 12) {
            return Err(internal("invalid size of tsquery"));
        }
        let mut items = Vec::with_capacity((size as usize).min(1024));
        let mut len = 0;
        for i in 0..size {
            match r.int8()? {
                1 => {
                    let weight = r.int8()?;
                    let prefix = r.int8()? != 0;
                    let word = r.string()?;
                    if weight > 0xf {
                        return Err(internal("invalid tsquery: invalid weight bitmap"));
                    }
                    if word.is_empty() {
                        return Err(internal("invalid tsquery: empty operand"));
                    }
                    if word.len() > MAXSTRLEN {
                        return Err(internal("invalid tsquery: operand too long"));
                    }
                    if len > MAXSTRPOS {
                        return Err(internal("invalid tsquery: total operand length exceeded"));
                    }
                    len += word.len() + 1;
                    items.push(Item::Val {
                        word,
                        weight,
                        prefix,
                    });
                }
                2 => {
                    let oper = r.int8()?;
                    let op = match oper {
                        1 => Op::Not,
                        2 => Op::And,
                        3 => Op::Or,
                        4 => Op::Phrase,
                        _ => {
                            return Err(Refusal::new(
                                "XX000",
                                format!(
                                    "invalid tsquery: unrecognized operator type {}",
                                    oper as i8
                                ),
                            ));
                        }
                    };
                    if i == size - 1 {
                        return Err(internal("invalid pointer to right operand"));
                    }
                    let mut distance = 0;
                    if op == Op::Phrase {
                        let d = r.int16()?;
                        if i64::from(d) > MAXENTRYPOS {
                            return Err(Refusal::new(
                                "XX000",
                                format!("invalid tsquery: invalid phrase distance {d}"),
                            ));
                        }
                        distance = d;
                    }
                    items.push(Item::Op { op, distance });
                }
                ty => {
                    return Err(Refusal::new(
                        "XX000",
                        format!("unrecognized tsquery node type: {}", ty as i8),
                    ));
                }
            }
        }
        r.all()?;
        if items.is_empty() {
            return Ok(Self(None));
        }
        Ok(Self(Some(from_items(&items)?)))
    }
}

// ---------------------------------------------------------------------------------------------
// Comparisons: bytes in the order of Postgres's, equal where its comparison finds the values equal

impl Tsvector {
    /// The bytes of the lexemes and their positions, each list of positions after its own lexeme
    /// at an even offset (uniqueentry, tsvectorrecv and make_tsvector lay them out alike).
    pub fn strings_len(&self) -> usize {
        let mut len = 0;
        for l in &self.0 {
            len += l.word.len();
            if !l.pos.is_empty() {
                len = (len + 1) & !1;
                len += 2 + 2 * l.pos.len();
            }
        }
        len
    }

    /// VARSIZE: the header, a WordEntry each, then the strings.
    fn varsize(&self) -> u32 {
        (8 + 4 * self.0.len() + self.strings_len()) as u32
    }

    /// silly_cmp_tsvector's order: VARSIZE, the number of lexemes, then each lexeme's: one with
    /// positions first, the lexeme bytewise (a prefix first), more positions first, and each
    /// position's, the greater position first, then the greater weight. Every comparison but
    /// the first two is reversed, so its field is.
    pub fn key(&self) -> Vec<u8> {
        let mut key = Vec::new();
        key.extend(self.varsize().to_be_bytes());
        key.extend((self.0.len() as u32).to_be_bytes());
        for l in &self.0 {
            key.push(u8::from(l.pos.is_empty()));
            // A lexeme has no NUL: the terminator puts a prefix first.
            key.extend(l.word.as_bytes());
            key.push(0);
            if !l.pos.is_empty() {
                key.extend((u16::MAX - l.pos.len() as u16).to_be_bytes());
                for &p in &l.pos {
                    key.extend((u16::MAX - wep_pos(p)).to_be_bytes());
                    key.push(3 - wep_weight(p) as u8);
                }
            }
        }
        key
    }
}

/// pg_crc32_table: CRC-32's, of the reflected polynomial 0xEDB88320.
const CRC32_TABLE: [u32; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = match c & 1 {
                1 => 0xEDB8_8320 ^ (c >> 1),
                _ => c >> 1,
            };
            k += 1;
        }
        table[i] = c;
        i += 1;
    }
    table
};

/// The legacy CRC32 of a tsquery's operand (valcrc): the table above shifted the other way
/// (COMP_LEGACY_CRC32), which is not CRC-32's value.
pub(crate) fn legacy_crc32(bytes: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for &b in bytes {
        crc = CRC32_TABLE[(((crc >> 24) as u8) ^ b) as usize] ^ (crc << 8);
    }
    crc ^ u32::MAX
}

impl Node {
    /// QTNodeCompare's order, of the tree QT2QTN makes: the greater type first (an operator
    /// before an operand), the greater operator, the more children, the children (the right
    /// operand, then the left), a phrase's greater distance; an operand's greater valcrc (an
    /// int32), then the lexeme bytewise. Weights and prefixes are not compared.
    fn key(&self, key: &mut Vec<u8>) {
        match self {
            // QI_VAL is 1, QI_OPR 2.
            Node::Val { word, .. } => {
                key.push(u8::MAX - 1);
                // The signed order as unsigned, reversed.
                let crc = legacy_crc32(word.as_bytes()) ^ 0x8000_0000;
                key.extend((!crc).to_be_bytes());
                key.extend(word.as_bytes());
                key.push(0);
            }
            // No stored query has one: cleanup removed them.
            Node::Stop => {}
            Node::Not(child) => {
                key.extend([u8::MAX - 2, u8::MAX - Op::Not as u8, u8::MAX - 1]);
                child.key(key);
            }
            Node::Bin {
                op,
                distance,
                left,
                right,
            } => {
                key.extend([u8::MAX - 2, u8::MAX - *op as u8, u8::MAX - 2]);
                right.key(key);
                left.key(key);
                if *op == Op::Phrase {
                    key.extend((u16::MAX - distance).to_be_bytes());
                }
            }
        }
    }
}

impl Tsquery {
    /// CompareTSQ's order: the number of items, VARSIZE (the header, a QueryItem of 12 bytes
    /// each, the operands each with its NUL), then the trees (QTNodeCompare).
    pub fn key(&self) -> Vec<u8> {
        let mut items = Vec::new();
        if let Some(node) = &self.0 {
            node.items(&mut items);
        }
        let operands: usize = (items.iter())
            .map(|i| match i {
                Item::Val { word, .. } => word.len() + 1,
                _ => 0,
            })
            .sum();
        let mut key = Vec::new();
        key.extend((items.len() as u32).to_be_bytes());
        key.extend(((8 + 12 * items.len() + operands) as u32).to_be_bytes());
        if let Some(node) = &self.0 {
            node.key(&mut key);
        }
        key
    }
}

// ---------------------------------------------------------------------------------------------
// Matching: `@@` (tsvector_op.c's TS_execute, without flags, as ts_match_vq calls it)

/// TSTernaryValue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Ternary {
    No,
    Yes,
    Maybe,
}

/// ExecPhraseData: where a phrase's part matches (WordEntryPos values, the position in the low
/// 14 bits, as WEP_GETPOS reads them), everywhere but there where negated, and its width.
#[derive(Debug, Default)]
pub(crate) struct PhraseData {
    pub(crate) pos: Vec<u16>,
    negate: bool,
    pub(crate) width: i32,
}

/// checkclass_str: whether a lexeme has a position of the operand's weights, those positions
/// into `data`; a stripped lexeme matches any weights, and in a phrase only maybe.
fn check_class(lexeme: &Lexeme, weight: u8, data: Option<&mut PhraseData>) -> Ternary {
    let weighted = |p: &&u16| weight & (1 << wep_weight(**p)) != 0;
    if lexeme.pos.is_empty() {
        return match data {
            Some(_) => Ternary::Maybe,
            None => Ternary::Yes,
        };
    }
    let found = match (weight != 0, data) {
        (true, Some(d)) => {
            d.pos = lexeme
                .pos
                .iter()
                .filter(weighted)
                .map(|p| wep_pos(*p))
                .collect();
            !d.pos.is_empty()
        }
        (true, None) => lexeme.pos.iter().any(|p| weighted(&p)),
        (false, Some(d)) => {
            d.pos = lexeme.pos.iter().map(|p| wep_pos(*p)).collect();
            true
        }
        (false, None) => true,
    };
    match found {
        true => Ternary::Yes,
        false => Ternary::No,
    }
}

impl Tsvector {
    /// checkcondition_str: the operand's lexeme, and with a prefix each lexeme it begins, the
    /// positions of all of them merged in order.
    fn check(
        &self,
        word: &str,
        weight: u8,
        prefix: bool,
        mut data: Option<&mut PhraseData>,
    ) -> Ternary {
        let start = self.0.partition_point(|l| l.word.as_str() < word);
        let mut result = match self.0.get(start) {
            Some(l) if l.word == word => check_class(l, weight, data.as_deref_mut()),
            _ => Ternary::No,
        };
        if !prefix || (result == Ternary::Yes && data.is_none()) {
            return result;
        }
        if let Some(d) = data.as_deref_mut() {
            d.pos.clear();
        }
        result = Ternary::No;
        let mut all = Vec::new();
        for l in self.0[start..]
            .iter()
            .take_while(|l| l.word.starts_with(word))
        {
            if result == Ternary::Yes && data.is_none() {
                break;
            }
            let mut sub = PhraseData::default();
            let positions = data.is_some();
            match check_class(l, weight, positions.then_some(&mut sub)) {
                Ternary::No => {}
                Ternary::Maybe if positions => {
                    // No positions for this one: maybe overall.
                    return Ternary::Maybe;
                }
                found if !positions => {
                    if found == Ternary::Yes || result == Ternary::No {
                        result = found;
                    }
                }
                _ => all.extend(sub.pos),
            }
        }
        if let Some(d) = data
            && !all.is_empty()
        {
            all.sort_unstable_by_key(|p| wep_pos(*p));
            all.dedup_by_key(|p| wep_pos(*p));
            d.pos = all;
            result = Ternary::Yes;
        }
        result
    }
}

const L_ONLY: u8 = 1;
const R_ONLY: u8 = 2;
const BOTH: u8 = 4;

/// TS_phrase_output: the positions of `l` and `r`, offset, merged as `emit` asks.
fn phrase_output(
    data: Option<&mut PhraseData>,
    l: &PhraseData,
    r: &PhraseData,
    emit: u8,
    l_offset: i32,
    r_offset: i32,
) -> Ternary {
    let (mut li, mut ri) = (0, 0);
    let mut out = Vec::new();
    while li < l.pos.len() || ri < r.pos.len() {
        let lpos = match l.pos.get(li) {
            Some(p) => i32::from(wep_pos(*p)) + l_offset,
            None if emit & R_ONLY == 0 => break,
            None => i32::MAX,
        };
        let rpos = match r.pos.get(ri) {
            Some(p) => i32::from(wep_pos(*p)) + r_offset,
            None if emit & L_ONLY == 0 => break,
            None => i32::MAX,
        };
        let mut output = 0;
        match lpos.cmp(&rpos) {
            std::cmp::Ordering::Less => {
                if emit & L_ONLY != 0 {
                    output = lpos;
                }
                li += 1;
            }
            std::cmp::Ordering::Equal => {
                if emit & BOTH != 0 {
                    output = rpos;
                }
                li += 1;
                ri += 1;
            }
            std::cmp::Ordering::Greater => {
                if emit & R_ONLY != 0 {
                    output = rpos;
                }
                ri += 1;
            }
        }
        if output > 0 {
            if data.is_none() {
                return Ternary::Yes;
            }
            // A WordEntryPos: past 16383, its low bits, as Postgres stores it.
            out.push(output as u16);
        }
    }
    match data {
        Some(d) if !out.is_empty() => {
            d.pos = out;
            Ternary::Yes
        }
        _ => Ternary::No,
    }
}

/// What TS_execute's callback reads an operand in: a tsvector (checkcondition_str), or ts_rank_cd's
/// cover (checkcondition_QueryOperand), whose operands are told apart by their place in the
/// query's items (`at`, in polish notation).
pub(crate) trait Operands {
    fn operand(
        &self,
        at: usize,
        word: &str,
        weight: u8,
        prefix: bool,
        data: Option<&mut PhraseData>,
    ) -> Ternary;
}

impl Operands for Tsvector {
    fn operand(
        &self,
        _: usize,
        word: &str,
        weight: u8,
        prefix: bool,
        data: Option<&mut PhraseData>,
    ) -> Ternary {
        self.check(word, weight, prefix, data)
    }
}

impl Node {
    /// The places of a binary operator's operands among the items, the operator's at `at`: its
    /// right operand first.
    fn operand_places(at: usize, right: &Node) -> (usize, usize) {
        (at + 1 + right.size(), at + 1)
    }

    /// TS_phrase_execute; `data` is None at the topmost phrase operator only.
    fn phrase_execute<C: Operands>(
        &self,
        at: usize,
        c: &C,
        data: Option<&mut PhraseData>,
    ) -> Ternary {
        match self {
            Node::Val {
                word,
                weight,
                prefix,
            } => c.operand(at, word, *weight, *prefix, data),
            Node::Stop => Ternary::No,
            Node::Not(child) => {
                let Some(d) = data else {
                    return Ternary::No;
                };
                match child.phrase_execute(at + 1, c, Some(d)) {
                    Ternary::No => {
                        d.negate = true;
                        Ternary::Yes
                    }
                    Ternary::Yes if !d.pos.is_empty() => {
                        d.negate = !d.negate;
                        Ternary::Yes
                    }
                    Ternary::Yes => {
                        d.negate = false;
                        Ternary::No
                    }
                    Ternary::Maybe => Ternary::Maybe,
                }
            }
            Node::Bin {
                op,
                distance,
                left,
                right,
            } => {
                let (mut l, mut r) = (PhraseData::default(), PhraseData::default());
                let (left_at, right_at) = Node::operand_places(at, right);
                let lmatch = left.phrase_execute(left_at, c, Some(&mut l));
                let rmatch = match op {
                    Op::Or => right.phrase_execute(right_at, c, Some(&mut r)),
                    _ if lmatch == Ternary::No => return Ternary::No,
                    _ => right.phrase_execute(right_at, c, Some(&mut r)),
                };
                if *op == Op::Or && lmatch == Ternary::No && rmatch == Ternary::No {
                    return Ternary::No;
                }
                if *op != Op::Or && rmatch == Ternary::No {
                    return Ternary::No;
                }
                if lmatch == Ternary::Maybe || rmatch == Ternary::Maybe {
                    return Ternary::Maybe;
                }
                if lmatch == Ternary::No {
                    l.width = 0;
                }
                if rmatch == Ternary::No {
                    r.width = 0;
                }
                let (l_offset, r_offset, width) = match op {
                    Op::Phrase => (
                        i32::from(*distance) + r.width,
                        0,
                        i32::from(*distance) + l.width + r.width,
                    ),
                    _ => {
                        let max = l.width.max(r.width);
                        (max - l.width, max - r.width, max)
                    }
                };
                let mut data = data;
                if let Some(d) = data.as_deref_mut() {
                    d.width = width;
                }
                let negated = |data: Option<&mut PhraseData>, emit| {
                    let _ = phrase_output(data.map(|d| &mut *d), &l, &r, emit, l_offset, r_offset);
                };
                match (op, l.negate, r.negate) {
                    (Op::Or, true, true) => {
                        negated(data.as_deref_mut(), BOTH);
                        set_negate(data);
                        Ternary::Yes
                    }
                    (Op::Or, true, false) => {
                        negated(data.as_deref_mut(), L_ONLY);
                        set_negate(data);
                        Ternary::Yes
                    }
                    (Op::Or, false, true) => {
                        negated(data.as_deref_mut(), R_ONLY);
                        set_negate(data);
                        Ternary::Yes
                    }
                    (Op::Or, false, false) => {
                        phrase_output(data, &l, &r, BOTH | L_ONLY | R_ONLY, l_offset, r_offset)
                    }
                    // !L & !R as !(L | R).
                    (_, true, true) => {
                        negated(data.as_deref_mut(), BOTH | L_ONLY | R_ONLY);
                        set_negate(data);
                        Ternary::Yes
                    }
                    (_, true, false) => phrase_output(data, &l, &r, R_ONLY, l_offset, r_offset),
                    (_, false, true) => phrase_output(data, &l, &r, L_ONLY, l_offset, r_offset),
                    (_, false, false) => phrase_output(data, &l, &r, BOTH, l_offset, r_offset),
                }
            }
        }
    }

    /// TS_execute_recurse: above any phrase operator, positions not needed; a phrase's maybe
    /// is no.
    pub(crate) fn execute<C: Operands>(&self, at: usize, c: &C) -> Ternary {
        match self {
            Node::Val {
                word,
                weight,
                prefix,
            } => c.operand(at, word, *weight, *prefix, None),
            Node::Stop => Ternary::No,
            Node::Not(child) => match child.execute(at + 1, c) {
                Ternary::No => Ternary::Yes,
                Ternary::Yes => Ternary::No,
                Ternary::Maybe => Ternary::Maybe,
            },
            Node::Bin {
                op: Op::And,
                left,
                right,
                ..
            } => {
                let (left_at, right_at) = Node::operand_places(at, right);
                let l = left.execute(left_at, c);
                if l == Ternary::No {
                    return Ternary::No;
                }
                match right.execute(right_at, c) {
                    Ternary::No => Ternary::No,
                    Ternary::Yes => l,
                    Ternary::Maybe => Ternary::Maybe,
                }
            }
            Node::Bin {
                op: Op::Or,
                left,
                right,
                ..
            } => {
                let (left_at, right_at) = Node::operand_places(at, right);
                let l = left.execute(left_at, c);
                if l == Ternary::Yes {
                    return Ternary::Yes;
                }
                match right.execute(right_at, c) {
                    Ternary::No => l,
                    found => found,
                }
            }
            Node::Bin { .. } => match self.phrase_execute(at, c, None) {
                Ternary::Yes => Ternary::Yes,
                _ => Ternary::No,
            },
        }
    }

    /// TS_execute_locations_recurse, for ts_headline: where each AND'ed term or phrase matches
    /// (a phrase at its last lexeme, with its width), None where the query does not. An OR's
    /// places are each pair of its sides' merged, of the wider width; a NOT reports none.
    pub(crate) fn locations<C: Operands>(&self, at: usize, c: &C) -> Option<Vec<PhraseData>> {
        match self {
            Node::Val {
                word,
                weight,
                prefix,
            } => {
                let mut data = PhraseData::default();
                let found = c.operand(at, word, *weight, *prefix, Some(&mut data));
                (found == Ternary::Yes).then(|| vec![data])
            }
            Node::Stop => None,
            Node::Not(child) => match child.locations(at + 1, c) {
                Some(_) => None,
                None => Some(Vec::new()),
            },
            Node::Bin {
                op: Op::And,
                left,
                right,
                ..
            } => {
                let (left_at, right_at) = Node::operand_places(at, right);
                let mut places = left.locations(left_at, c)?;
                places.extend(right.locations(right_at, c)?);
                Some(places)
            }
            Node::Bin {
                op: Op::Or,
                left,
                right,
                ..
            } => {
                let (left_at, right_at) = Node::operand_places(at, right);
                let (l, r) = (left.locations(left_at, c), right.locations(right_at, c));
                if l.is_none() && r.is_none() {
                    return None;
                }
                let (l, r) = (l.unwrap_or_default(), r.unwrap_or_default());
                if l.is_empty() || r.is_empty() {
                    return Some(if l.is_empty() { r } else { l });
                }
                let mut places = Vec::with_capacity(l.len() * r.len());
                for ld in &l {
                    for rd in &r {
                        let mut data = PhraseData::default();
                        let emit = BOTH | L_ONLY | R_ONLY;
                        let _ = phrase_output(Some(&mut data), ld, rd, emit, 0, 0);
                        data.width = ld.width.max(rd.width);
                        places.push(data);
                    }
                }
                Some(places)
            }
            Node::Bin { .. } => {
                let mut data = PhraseData::default();
                match self.phrase_execute(at, c, Some(&mut data)) {
                    Ternary::Yes if data.negate => Some(Vec::new()),
                    Ternary::Yes => Some(vec![data]),
                    _ => None,
                }
            }
        }
    }
}

/// The negated result of an operator in a phrase.
fn set_negate(data: Option<&mut PhraseData>) {
    if let Some(d) = data {
        d.negate = true;
    }
}

/// ts_match_vq: `vector @@ query`; the empty query matches nothing.
pub fn matches(vector: &Tsvector, query: &Tsquery) -> bool {
    query
        .0
        .as_ref()
        .is_some_and(|node| node.execute(0, vector) != Ternary::No)
}

// ---------------------------------------------------------------------------------------------
// Functions (tsvector_op.c, tsquery_op.c, tsquery_cleanup.c)

/// parse_weight of a "char": its byte, signed as the server's char.
pub fn parse_weight(c: Option<u8>) -> Result<u16, Refusal> {
    match c {
        Some(b'A' | b'a') => Ok(3),
        Some(b'B' | b'b') => Ok(2),
        Some(b'C' | b'c') => Ok(1),
        Some(b'D' | b'd') => Ok(0),
        c => Err(Refusal::new(
            "XX000",
            format!("unrecognized weight: {}", c.unwrap_or(0) as i8),
        )),
    }
}

impl Tsvector {
    /// tsvector_setweight, and tsvector_setweight_by_filter of the lexemes `only` names.
    pub fn set_weight(mut self, weight: u16, only: Option<&[&str]>) -> Self {
        for l in &mut self.0 {
            if only.is_none_or(|only| only.contains(&l.word.as_str())) {
                l.pos.iter_mut().for_each(|p| *p = wep(wep_pos(*p), weight));
            }
        }
        self
    }

    /// tsvector_strip.
    pub fn strip(mut self) -> Self {
        self.0.iter_mut().for_each(|l| l.pos.clear());
        self
    }

    /// tsvector_delete_str and tsvector_delete_arr: without the lexemes `words` names.
    pub fn delete(mut self, words: &[&str]) -> Self {
        self.0.retain(|l| !words.contains(&l.word.as_str()));
        self
    }

    /// tsvector_filter: each lexeme's positions of a weight in `mask` (bit 3 is A's), a lexeme
    /// left without any (or without positions) left out.
    pub fn filter(mut self, mask: u8) -> Self {
        for l in &mut self.0 {
            l.pos.retain(|&p| mask & (1 << wep_weight(p)) != 0);
        }
        self.0.retain(|l| !l.pos.is_empty());
        self
    }

    /// tsvector_concat: the lexemes of both, `other`'s positions after this one's greatest (each
    /// LIMITPOS'd, added while fewer than MAXNUMPOS and the last short of the greatest position).
    pub fn concat(&self, other: &Tsvector) -> Result<Self, Refusal> {
        let max = (self.0.iter().flat_map(|l| &l.pos))
            .map(|p| i64::from(wep_pos(*p)))
            .max()
            .unwrap_or(0);
        let add = |dest: &mut Vec<u16>, src: &[u16]| {
            for &p in src {
                let full = dest.len() >= MAXNUMPOS
                    || dest
                        .last()
                        .is_some_and(|l| i64::from(wep_pos(*l)) == MAXENTRYPOS - 1);
                if full {
                    break;
                }
                let pos = limit_pos(i64::from(wep_pos(p)) + max) as u16;
                dest.push(wep(pos, wep_weight(p)));
            }
        };
        let (mut a, mut b) = (self.0.iter().peekable(), other.0.iter().peekable());
        let mut out = Vec::with_capacity(self.0.len() + other.0.len());
        loop {
            let order = match (a.peek(), b.peek()) {
                (Some(x), Some(y)) => x.word.as_bytes().cmp(y.word.as_bytes()),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => break,
            };
            match order {
                std::cmp::Ordering::Less => out.push(a.next().expect("peeked").clone()),
                std::cmp::Ordering::Greater => {
                    let l = b.next().expect("peeked");
                    let mut pos = Vec::new();
                    add(&mut pos, &l.pos);
                    out.push(Lexeme {
                        word: l.word.clone(),
                        pos,
                    });
                }
                std::cmp::Ordering::Equal => {
                    let mut l = a.next().expect("peeked").clone();
                    add(&mut l.pos, &b.next().expect("peeked").pos);
                    out.push(l);
                }
            }
        }
        let vector = Tsvector(out);
        let len = data_len(&vector.0);
        if len > MAXSTRPOS {
            return Err(too_long_string(len));
        }
        Ok(vector)
    }
}

impl Tsquery {
    /// tsquery_and, tsquery_or and tsquery_phrase_distance: `self` and `other` under `op`, either
    /// alone where the other is empty.
    pub fn join(self, other: Tsquery, op: Op, distance: i32) -> Result<Self, Refusal> {
        if op == Op::Phrase && !(0..=MAXENTRYPOS as i32).contains(&distance) {
            return Err(Refusal::new(
                "22023",
                format!(
                    "distance in phrase operator must be an integer value between zero and {MAXENTRYPOS} inclusive"
                ),
            ));
        }
        Ok(match (self.0, other.0) {
            (None, other) => Tsquery(other),
            (this, None) => Tsquery(this),
            (Some(left), Some(right)) => Tsquery(Some(Node::Bin {
                op,
                distance: if op == Op::Phrase { distance as u16 } else { 0 },
                left: Box::new(left),
                right: Box::new(right),
            })),
        })
    }

    /// tsquery_not.
    pub fn not(self) -> Self {
        Tsquery(self.0.map(|node| Node::Not(Box::new(node))))
    }

    /// tsq_mcontains: whether every operand string of `ex` is one of this query's, compared as
    /// strcmp does (weights, prefixes and operators aside).
    pub fn contains(&self, ex: &Tsquery) -> bool {
        fn values(q: &Tsquery) -> Vec<&str> {
            (q.0.as_ref())
                .map(|n| operands(n).into_iter().map(|(_, w, _, _)| w).collect())
                .unwrap_or_default()
        }
        let query = values(self);
        values(ex).iter().all(|w| query.contains(w))
    }

    /// tsquery_numnode.
    pub fn numnode(&self) -> i32 {
        self.0.as_ref().map_or(0, |n| n.size() as i32)
    }

    /// tsquerytree: the query without its negations (clean_NOT), `T` where nothing is left, empty
    /// for the empty query.
    pub fn querytree(&self) -> String {
        let Some(node) = &self.0 else {
            return String::new();
        };
        match node.clone().without_not() {
            Some(node) => Tsquery(Some(node)).text(),
            None => "T".to_owned(),
        }
    }
}

impl Node {
    /// clean_NOT_intree: a NOT is nothing, an OR with nothing on a side nothing, an AND or phrase
    /// its other side.
    fn without_not(self) -> Option<Node> {
        match self {
            Node::Val { .. } | Node::Stop => Some(self),
            Node::Not(_) => None,
            Node::Bin {
                op: Op::Or,
                distance,
                left,
                right,
            } => Some(Node::Bin {
                op: Op::Or,
                distance,
                left: Box::new(left.without_not()?),
                right: Box::new(right.without_not()?),
            }),
            Node::Bin {
                op,
                distance,
                left,
                right,
            } => match (left.without_not(), right.without_not()) {
                (None, None) => None,
                (None, Some(side)) | (Some(side), None) => Some(side),
                (Some(l), Some(r)) => Some(Node::Bin {
                    op,
                    distance,
                    left: Box::new(l),
                    right: Box::new(r),
                }),
            },
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Ranking (tsrank.c), in its float4 and double arithmetic

/// The weights of D, C, B and A where none are given.
pub const WEIGHTS: [f32; 4] = [0.1, 0.2, 0.4, 1.0];

const RANK_NORM_LOGLENGTH: i32 = 0x01;
const RANK_NORM_LENGTH: i32 = 0x02;
const RANK_NORM_EXTDIST: i32 = 0x04;
const RANK_NORM_UNIQ: i32 = 0x08;
const RANK_NORM_LOGUNIQ: i32 = 0x10;
const RANK_NORM_RDIVRPLUS1: i32 = 0x20;

/// getWeights: the first four of a real[], a negative one the default's.
pub fn weights(given: &[Option<f32>], ndims: usize) -> Result<[f32; 4], Refusal> {
    if ndims != 1 {
        return Err(Refusal::new(
            "2202E",
            "array of weight must be one-dimensional",
        ));
    }
    if given.len() < WEIGHTS.len() {
        return Err(Refusal::new("2202E", "array of weight is too short"));
    }
    if given.iter().any(Option::is_none) {
        return Err(Refusal::new(
            "22004",
            "array of weight must not contain nulls",
        ));
    }
    let mut ws = WEIGHTS;
    for (i, w) in ws.iter_mut().enumerate() {
        let given = given[i].expect("no nulls");
        if given >= 0.0 {
            *w = given;
        }
        if *w > 1.0 {
            return Err(Refusal::new("22023", "weight out of range"));
        }
    }
    Ok(ws)
}

/// word_distance: a word collocation's weight.
fn word_distance(w: i32) -> f32 {
    if w > 100 {
        return 1e-30;
    }
    (1.0 / (1.005 + 0.05 * (f64::from(w as f32) / 1.5 - 2.0).exp())) as f32
}

impl Tsvector {
    /// cnt_length: the positions, a lexeme without any one.
    fn count_positions(&self) -> usize {
        self.0.iter().map(|l| l.pos.len().max(1)).sum()
    }

    /// find_wordentry: the lexemes of an operand, those it begins with its prefix, by index.
    fn entries(&self, word: &str, prefix: bool) -> std::ops::Range<usize> {
        let start = self
            .0
            .partition_point(|l| l.word.as_bytes() < word.as_bytes());
        let end = match prefix {
            true => {
                start
                    + (self.0[start..].iter())
                        .take_while(|l| l.word.starts_with(word))
                        .count()
            }
            false => start + usize::from(self.0.get(start).is_some_and(|l| l.word == word)),
        };
        start..end
    }
}

/// The operands of a query's items, with their places.
pub(crate) fn operands(node: &Node) -> Vec<(usize, &str, u8, bool)> {
    fn walk<'a>(node: &'a Node, at: usize, out: &mut Vec<(usize, &'a str, u8, bool)>) {
        match node {
            Node::Val {
                word,
                weight,
                prefix,
            } => out.push((at, word, *weight, *prefix)),
            Node::Stop => {}
            Node::Not(child) => walk(child, at + 1, out),
            Node::Bin { left, right, .. } => {
                let (left_at, right_at) = Node::operand_places(at, right);
                walk(right, right_at, out);
                walk(left, left_at, out);
            }
        }
    }
    let mut out = Vec::new();
    walk(node, 0, &mut out);
    out.sort_by_key(|(at, ..)| *at);
    out
}

/// SortAndUniqItems: the operands' words and prefixes, in tsCompareString's order, each word once
/// (Postgres's qsort keeps one of the copies; this the first in the items).
fn unique_operands(node: &Node) -> Vec<(&str, bool)> {
    let mut items: Vec<(&str, bool)> = operands(node)
        .into_iter()
        .map(|(_, w, _, p)| (w, p))
        .collect();
    items.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
    items.dedup_by(|a, b| a.0 == b.0);
    items
}

const POSNULL: u16 = (MAXENTRYPOS - 1) as u16;

fn rank_and(w: &[f32; 4], t: &Tsvector, node: &Node) -> f32 {
    let items = unique_operands(node);
    if items.len() < 2 {
        return rank_or(w, t, node);
    }
    let wpos = |p: u16| w[usize::from(wep_weight(p))];
    let null = [POSNULL];
    let mut pos: Vec<Option<(&[u16], bool)>> = vec![None; items.len()];
    let mut res: f32 = -1.0;
    for (i, &(word, prefix)) in items.iter().enumerate() {
        for entry in &t.0[t.entries(word, prefix)] {
            pos[i] = Some(match entry.pos.is_empty() {
                true => (&null[..], true),
                false => (&entry.pos[..], false),
            });
            let (post, inull) = pos[i].expect("set");
            for &(ct, knull) in pos[..i].iter().flatten() {
                for &l in post {
                    for &p in ct {
                        let mut dist = (i32::from(wep_pos(l)) - i32::from(wep_pos(p))).abs();
                        if dist != 0 || inull || knull {
                            if dist == 0 {
                                dist = MAXENTRYPOS as i32;
                            }
                            let curw =
                                f64::from(wpos(l) * wpos(p) * word_distance(dist)).sqrt() as f32;
                            res = match res < 0.0 {
                                true => curw,
                                false => {
                                    (1.0 - (1.0 - f64::from(res)) * (1.0 - f64::from(curw))) as f32
                                }
                            };
                        }
                    }
                }
            }
        }
    }
    res
}

fn rank_or(w: &[f32; 4], t: &Tsvector, node: &Node) -> f32 {
    let items = unique_operands(node);
    let wpos = |p: u16| w[usize::from(wep_weight(p))];
    let mut res: f32 = 0.0;
    for &(word, prefix) in &items {
        for entry in &t.0[t.entries(word, prefix)] {
            let post: &[u16] = match entry.pos.is_empty() {
                true => &[0],
                false => &entry.pos,
            };
            let (mut resj, mut wjm, mut jm): (f32, f32, i32) = (0.0, -1.0, 0);
            for (j, &p) in post.iter().enumerate() {
                let j = j as i32;
                resj += wpos(p) / ((j + 1) * (j + 1)) as f32;
                if wpos(p) > wjm {
                    wjm = wpos(p);
                    jm = j;
                }
            }
            let inner = wjm + resj - wjm / ((jm + 1) * (jm + 1)) as f32;
            res = (f64::from(res) + f64::from(inner) / 1.64493406685) as f32;
        }
    }
    if !items.is_empty() {
        res /= items.len() as f32;
    }
    res
}

/// ts_rank: calc_rank.
pub fn rank(w: &[f32; 4], t: &Tsvector, q: &Tsquery, method: i32) -> f32 {
    let Some(node) = &q.0 else {
        return 0.0;
    };
    if t.0.is_empty() {
        return 0.0;
    }
    let mut res = match node {
        Node::Bin {
            op: Op::And | Op::Phrase,
            ..
        } => rank_and(w, t, node),
        _ => rank_or(w, t, node),
    };
    if res < 0.0 {
        res = 1e-20;
    }
    let log2 = |n: usize| ((n + 1) as f64).ln() / 2f64.ln();
    if method & RANK_NORM_LOGLENGTH != 0 {
        res = (f64::from(res) / log2(t.count_positions())) as f32;
    }
    if method & RANK_NORM_LENGTH != 0 {
        let len = t.count_positions();
        if len > 0 {
            res /= len as f32;
        }
    }
    if method & RANK_NORM_UNIQ != 0 {
        res /= t.0.len() as f32;
    }
    if method & RANK_NORM_LOGUNIQ != 0 {
        res = (f64::from(res) / log2(t.0.len())) as f32;
    }
    if method & RANK_NORM_RDIVRPLUS1 != 0 {
        res /= res + 1.0;
    }
    res
}

/// A position of the document and the operands its lexeme matches there (DocRepresentation).
struct DocPlace {
    pos: u16,
    items: Vec<usize>,
}

/// QueryRepresentationOperand: where an operand matched within the cover so far, in order.
#[derive(Clone, Default)]
struct OperandPlaces {
    exists: bool,
    pos: std::collections::VecDeque<u16>,
}

/// QueryRepresentation, by operand place.
struct Covered {
    operands: Vec<OperandPlaces>,
    reverse: bool,
}

impl Covered {
    fn reset(&mut self, reverse: bool) {
        self.operands
            .iter_mut()
            .for_each(|o| *o = OperandPlaces::default());
        self.reverse = reverse;
    }

    /// fillQueryRepresentationData.
    fn fill(&mut self, place: &DocPlace) {
        for &item in &place.items {
            let o = &mut self.operands[item];
            o.exists = true;
            let last = match self.reverse {
                true => o.pos.front(),
                false => o.pos.back(),
            };
            if last.is_none_or(|l| wep_pos(*l) != wep_pos(place.pos)) {
                match self.reverse {
                    true => o.pos.push_front(place.pos),
                    false => o.pos.push_back(place.pos),
                }
            }
        }
    }
}

impl Operands for Covered {
    /// checkcondition_QueryOperand.
    fn operand(
        &self,
        at: usize,
        _: &str,
        _: u8,
        _: bool,
        data: Option<&mut PhraseData>,
    ) -> Ternary {
        let o = &self.operands[at];
        if !o.exists {
            return Ternary::No;
        }
        if let Some(d) = data {
            d.pos = o.pos.iter().copied().collect();
        }
        Ternary::Yes
    }
}

/// CoverExt.
#[derive(Default)]
struct Extent {
    pos: usize,
    p: i32,
    q: i32,
    begin: usize,
    end: usize,
}

/// Cover: the next extent of the document the query matches, from `ext.pos`.
fn cover(doc: &[DocPlace], node: &Node, qr: &mut Covered, ext: &mut Extent) -> bool {
    loop {
        let mut lastpos = ext.pos;
        let mut found = false;
        qr.reset(false);
        ext.p = i32::MAX;
        ext.q = 0;
        for (i, place) in doc.iter().enumerate().skip(ext.pos) {
            qr.fill(place);
            if node.execute(0, qr) != Ternary::No {
                if i32::from(wep_pos(place.pos)) > ext.q {
                    ext.q = i32::from(wep_pos(place.pos));
                    ext.end = i;
                    lastpos = i;
                    found = true;
                }
                break;
            }
        }
        if !found {
            return false;
        }
        qr.reset(true);
        let mut at = lastpos as isize;
        while at >= ext.pos as isize {
            let place = &doc[at as usize];
            qr.fill(place);
            if node.execute(0, qr) != Ternary::No {
                if i32::from(wep_pos(place.pos)) < ext.p {
                    ext.begin = at as usize;
                    ext.p = i32::from(wep_pos(place.pos));
                }
                break;
            }
            at -= 1;
        }
        if ext.p <= ext.q {
            ext.pos = (at + 1) as usize;
            return true;
        }
        ext.pos += 1;
    }
}

/// get_docrep: the positions of the operands' lexemes, those of their weights, in order of
/// position, weight and lexeme, each position of a lexeme once with the operands it matches.
fn doc_places(t: &Tsvector, node: &Node) -> Vec<DocPlace> {
    let mut doc: Vec<(u16, usize, usize)> = Vec::new();
    for (at, word, weight, prefix) in operands(node) {
        for lexeme in t.entries(word, prefix) {
            for &p in &t.0[lexeme].pos {
                if weight == 0 || weight & (1 << wep_weight(p)) != 0 {
                    doc.push((p, lexeme, at));
                }
            }
        }
    }
    doc.sort_by(|a, b| {
        (wep_pos(a.0), wep_weight(a.0), a.1).cmp(&(wep_pos(b.0), wep_weight(b.0), b.1))
    });
    let mut out: Vec<(DocPlace, usize)> = Vec::new();
    for (pos, lexeme, at) in doc {
        match out.last_mut() {
            Some((place, l)) if place.pos == pos && *l == lexeme => place.items.push(at),
            _ => out.push((
                DocPlace {
                    pos,
                    items: vec![at],
                },
                lexeme,
            )),
        }
    }
    out.into_iter().map(|(place, _)| place).collect()
}

/// ts_rank_cd: calc_rank_cd.
pub fn rank_cd(w: &[f32; 4], t: &Tsvector, q: &Tsquery, method: i32) -> f32 {
    let Some(node) = &q.0 else {
        return 0.0;
    };
    let invws = w.map(|w| 1.0 / f64::from(w));
    let doc = doc_places(t, node);
    if doc.is_empty() {
        return 0.0;
    }
    let mut qr = Covered {
        operands: vec![OperandPlaces::default(); node.size()],
        reverse: false,
    };
    let mut ext = Extent::default();
    let (mut wdoc, mut sum_dist, mut prev_ext_pos, mut extents) = (0.0f64, 0.0f64, 0.0f64, 0);
    while cover(&doc, node, &mut qr, &mut ext) {
        let inv_sum: f64 = (doc[ext.begin..=ext.end].iter())
            .map(|place| invws[usize::from(wep_weight(place.pos))])
            .sum();
        let cpos = (ext.end - ext.begin + 1) as f64 / inv_sum;
        let mut noise = (ext.q - ext.p) - (ext.end - ext.begin) as i32;
        if noise < 0 {
            noise = (ext.end - ext.begin) as i32 / 2;
        }
        wdoc += cpos / f64::from(1 + noise);
        let cur_ext_pos = f64::from(ext.q + ext.p) / 2.0;
        if extents > 0 && cur_ext_pos > prev_ext_pos {
            sum_dist += 1.0 / (cur_ext_pos - prev_ext_pos);
        }
        prev_ext_pos = cur_ext_pos;
        extents += 1;
    }
    if method & RANK_NORM_LOGLENGTH != 0 && !t.0.is_empty() {
        wdoc /= ((t.count_positions() + 1) as f64).ln();
    }
    if method & RANK_NORM_LENGTH != 0 {
        let len = t.count_positions();
        if len > 0 {
            wdoc /= len as f64;
        }
    }
    if method & RANK_NORM_EXTDIST != 0 && extents > 0 && sum_dist > 0.0 {
        wdoc /= f64::from(extents) / sum_dist;
    }
    if method & RANK_NORM_UNIQ != 0 && !t.0.is_empty() {
        wdoc /= t.0.len() as f64;
    }
    if method & RANK_NORM_LOGUNIQ != 0 && !t.0.is_empty() {
        wdoc /= ((t.0.len() + 1) as f64).ln() / 2f64.ln();
    }
    if method & RANK_NORM_RDIVRPLUS1 != 0 {
        wdoc /= wdoc + 1.0;
    }
    wdoc as f32
}

// ---------------------------------------------------------------------------------------------
// Values as strata keeps them, and on the leaves

/// tsvectorin's text of `text`: refused at the literal, as an input function's refusal is.
pub fn canonical_vector(text: &str) -> Result<String, Refusal> {
    Tsvector::parse(text)
        .map(|v| v.text())
        .map_err(|e| e.literal(text))
}

/// tsqueryin's text of `text`, refused at the literal, as strata keeps it; an empty query's
/// NOTICE raised once for the statement at each literal of the text, as Postgres's parser reads
/// a literal once.
pub fn canonical_query(text: &str) -> Result<String, Refusal> {
    let (query, notices) = Tsquery::parse_noticed(text).map_err(|e| e.literal(text))?;
    for notice in notices {
        crate::server::raise_literal_notice("tsquery", text, 0, notice, true);
    }
    Ok(query.stored())
}

/// `canonical_query` of a row a table is written: the NOTICE of an INSERT's literal, where the
/// statement has one, not of a value read from a table, which raised its own when written.
pub fn canonical_written_query(text: &str) -> Result<String, Refusal> {
    let (query, notices) = Tsquery::parse_noticed(text).map_err(|e| e.literal(text))?;
    for notice in notices {
        crate::server::raise_literal_notice("tsquery", text, 0, notice, false);
    }
    Ok(query.stored())
}

/// `canonical_query` of an element of the tsquery[] literal `array`: its NOTICE at the array.
pub fn canonical_element_query(text: &str, array: &str, nth: usize) -> Result<String, Refusal> {
    let (query, notices) = Tsquery::parse_noticed(text)?;
    for notice in notices {
        crate::server::raise_literal_notice("tsquery[]", array, nth, notice, true);
    }
    Ok(query.stored())
}

/// `canonical_query` of a row's text, read at run time: its NOTICE each time, pointing nowhere.
pub fn canonical_query_row(text: &str) -> Result<String, Refusal> {
    let (query, notices) = Tsquery::parse_noticed(text).map_err(|e| e.literal(text))?;
    for notice in notices {
        crate::server::raise_notice(notice, None);
    }
    Ok(query.stored())
}

/// tsqueryout's text of a query strata keeps as `stored` (Tsquery::stored): only the
/// parentheses of a right operand of its parent's priority differ.
pub fn query_text(stored: &str) -> String {
    match stored.contains('(') {
        true => Tsquery::parse(stored).map_or_else(|_| stored.to_owned(), |q| q.text()),
        false => stored.to_owned(),
    }
}

/// `query_text` of each tsquery of `array`, of a tsquery[]'s elements too.
pub fn query_texts(
    array: &datafusion::arrow::array::ArrayRef,
) -> datafusion::common::Result<datafusion::arrow::array::ArrayRef> {
    use datafusion::arrow::array::{AsArray, StringArray};
    use datafusion::arrow::datatypes::DataType;
    crate::multidim::map_elements(array, &|values| {
        let values = datafusion::arrow::compute::cast(values, &DataType::Utf8)?;
        let texts: StringArray = (values.as_string::<i32>().iter())
            .map(|v| v.map(query_text))
            .collect();
        Ok(std::sync::Arc::new(texts))
    })
}

/// tsvectorrecv's or tsqueryrecv's value of `raw` a client sent, as its text. Postgres 17.8's
/// tsqueryrecv refuses the empty query, which tsquerysend writes (measured): its findoprnd finds
/// no operand. A leaf's empty query is read (TsText): the leaves send it so.
pub fn recv(vector: bool, raw: &[u8]) -> Result<String, Refusal> {
    match vector {
        true => Tsvector::recv(raw).map(|v| v.text()),
        false => match Tsquery::recv(raw)? {
            Tsquery(None) => Err(internal("malformed tsquery: operand not found")),
            query => Ok(query.stored()),
        },
    }
}

type BoxError = Box<dyn std::error::Error + Sync + Send>;

/// A tsvector or tsquery of a leaf's row: tsvectorsend's or tsquerysend's bytes, as their text.
#[derive(Debug)]
pub struct TsText(pub String);

impl<'a> tokio_postgres::types::FromSql<'a> for TsText {
    fn from_sql(ty: &tokio_postgres::types::Type, raw: &'a [u8]) -> Result<Self, BoxError> {
        Ok(Self(match *ty == tokio_postgres::types::Type::TS_VECTOR {
            true => Tsvector::recv(raw)?.text(),
            false => Tsquery::recv(raw)?.stored(),
        }))
    }

    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        use tokio_postgres::types::Type;
        [Type::TS_VECTOR, Type::TSQUERY].contains(ty)
    }
}

/// A tsvector's or tsquery's text as the leaves receive it: its send function's bytes, of the
/// value read as its input function reads it.
#[derive(Debug)]
pub struct TsCell<'a>(pub &'a str);

impl tokio_postgres::types::ToSql for TsCell<'_> {
    fn to_sql(
        &self,
        ty: &tokio_postgres::types::Type,
        out: &mut bytes::BytesMut,
    ) -> Result<tokio_postgres::types::IsNull, BoxError> {
        let bytes = match *ty == tokio_postgres::types::Type::TS_VECTOR {
            true => Tsvector::parse(self.0)?.send(),
            false => Tsquery::parse(self.0)?.send(),
        };
        out.extend_from_slice(&bytes);
        Ok(tokio_postgres::types::IsNull::No)
    }

    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        use tokio_postgres::types::Type;
        [Type::TS_VECTOR, Type::TSQUERY].contains(ty)
    }

    tokio_postgres::types::to_sql_checked!();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(text: &str) -> String {
        Tsvector::parse(text)
            .map(|v| v.text())
            .unwrap_or_else(|e| e.to_string())
    }

    fn q(text: &str) -> String {
        Tsquery::parse(text)
            .map(|q| q.text())
            .unwrap_or_else(|e| e.to_string())
    }

    #[test]
    fn vectors_print_sorted_and_merged() {
        assert_eq!(v("a:1A,2,3B b c:3,1 a:4"), "'a':1A,2,3B,4 'b' 'c':1,3");
        assert_eq!(v(r"'it''s' 'a\\b' \c"), r"'a\\b' 'c' 'it''s'");
        assert_eq!(v("b a:3 a"), "'a':3 'b'");
        assert_eq!(v("a:2b,2a"), "'a':2A");
    }

    #[test]
    fn queries_print_with_the_parentheses_priorities_need() {
        assert_eq!(
            q("a & (b | c) & !d <-> e"),
            "'a' & ( 'b' | 'c' ) & !'d' <-> 'e'"
        );
        assert_eq!(q("(a <-> b) <-> c"), "'a' <-> 'b' <-> 'c'");
        assert_eq!(q("a <-> (b <-> c)"), "'a' <-> ( 'b' <-> 'c' )");
        assert_eq!(q("!!a"), "!!'a'");
        assert_eq!(q("!(a & b)"), "!( 'a' & 'b' )");
        assert_eq!(q("a:*AB & b:dc"), "'a':*AB & 'b':CD");
        assert_eq!(q("a <2> b"), "'a' <2> 'b'");
    }

    #[test]
    fn binary_round_trips() {
        for text in ["a:1A,2,3B b c:3,1", "", "x"] {
            let vector = Tsvector::parse(text).unwrap();
            assert_eq!(Tsvector::recv(&vector.send()).unwrap(), vector);
        }
        for text in ["a & (b | c) & !d <-> e", "a <3> b:*A", "x"] {
            let query = Tsquery::parse(text).unwrap();
            assert_eq!(Tsquery::recv(&query.send()).unwrap(), query);
        }
    }

    /// `values` sorted by key, stably, as their texts joined as string_agg would.
    fn sorted(values: &[&str], key: fn(&str) -> (Vec<u8>, String)) -> String {
        let mut keyed: Vec<_> = values.iter().map(|v| key(v)).collect();
        keyed.sort_by(|a, b| a.0.cmp(&b.0));
        keyed
            .into_iter()
            .map(|(_, t)| t)
            .collect::<Vec<_>>()
            .join(" | ")
    }

    // Postgres 17's `string_agg(v::text, ' | ' ORDER BY v)` of the same arrays: VARSIZE before
    // the lexemes, the valcrc before a query's lexeme. Its `'a & (b & c)'`, AND(a, AND(b, c)),
    // came before `( 'a' | 'b' ) & 'c'` (its right operand an operator), `'a & b & c'` after.
    #[test]
    fn keys_sort_as_postgres_compares() {
        let vectors = [
            "b", "a b", "a", "aa", "ab", "a:1", "a:2", "a:1A", "a:1,2", "a:3 b", "b:1", "a:1B",
            "a:1 b:1", "c", "abc", "a b c", "x:16383", "x:1", "é", "z", "a:1D",
        ];
        let vector = |t: &str| {
            let v = Tsvector::parse(t).unwrap();
            (v.key(), v.text())
        };
        assert_eq!(
            sorted(&vectors, vector),
            "'a' | 'b' | 'c' | 'z' | 'aa' | 'ab' | 'é' | 'abc' | 'a':2 | 'a':1A | 'a':1B | 'a':1 \
             | 'a':1 | 'b':1 | 'x':16383 | 'x':1 | 'a' 'b' | 'a':1,2 | 'a':3 'b' | 'a' 'b' 'c' \
             | 'a':1 'b':1"
        );
        let queries = [
            "a",
            "b",
            "c",
            "ab",
            "abc",
            "a & b",
            "b & a",
            "a | b",
            "a <-> b",
            "a <2> b",
            "!a",
            "!b",
            "a & b & c",
            "a:A",
            "x",
            "y",
            "z",
            "foo",
            "bar",
            "a & !b",
            "(a|b) & c",
            "é",
        ];
        let query = |t: &str| {
            let q = Tsquery::parse(t).unwrap();
            (q.key(), q.text())
        };
        assert_eq!(
            sorted(&queries, query),
            "'x' | 'a' | 'a':A | 'y' | 'c' | 'z' | 'b' | 'é' | 'ab' | 'abc' | 'foo' | 'bar' \
             | !'a' | !'b' | 'a' <2> 'b' | 'a' <-> 'b' | 'a' | 'b' | 'b' & 'a' | 'a' & 'b' \
             | 'a' & !'b' | ( 'a' | 'b' ) & 'c' | 'a' & 'b' & 'c'"
        );
        // tsquery_eq leaves weights and prefixes out; tsvector_eq does not.
        assert_eq!(query("a:*").0, query("a").0);
        assert_eq!(query("a:AB").0, query("a:C").0);
        assert_ne!(vector("a:1A").0, vector("a:1").0);
    }

    #[test]
    fn stored_queries_keep_their_trees() {
        for (text, stored, out) in [
            ("a & (b & c)", "'a' & ( 'b' & 'c' )", "'a' & 'b' & 'c'"),
            ("a & b & c", "'a' & 'b' & 'c'", "'a' & 'b' & 'c'"),
            (
                "a | (b | (c | d))",
                "'a' | ( 'b' | ( 'c' | 'd' ) )",
                "'a' | 'b' | 'c' | 'd'",
            ),
            ("a | (b & c)", "'a' | 'b' & 'c'", "'a' | 'b' & 'c'"),
            (
                "(a & b) & !(c & d)",
                "'a' & 'b' & !( 'c' & 'd' )",
                "'a' & 'b' & !( 'c' & 'd' )",
            ),
            (
                "a <-> (b <-> c)",
                "'a' <-> ( 'b' <-> 'c' )",
                "'a' <-> ( 'b' <-> 'c' )",
            ),
        ] {
            let query = Tsquery::parse(text).unwrap();
            assert_eq!(query.stored(), stored, "{text}");
            assert_eq!(query.text(), out, "{text}");
            assert_eq!(query_text(stored), out, "{text}");
            assert_eq!(Tsquery::parse(stored).unwrap(), query, "{text}");
        }
        // tsqueryout's text of `a & (b & c)` reads back as another tree, which compares unequal.
        let right = Tsquery::parse("a & (b & c)").unwrap();
        assert_ne!(Tsquery::parse(&right.text()).unwrap(), right);
        assert_ne!(right.key(), Tsquery::parse("a & b & c").unwrap().key());
    }
}
