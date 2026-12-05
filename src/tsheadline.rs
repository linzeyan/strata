//! ts_headline (6h-6h-2): Postgres 17's headline of the default parser, ported. hlparsetext
//! (ts_parse.c) gives each token of the document a word, its lexeme's position and the query
//! operand it matches; prsd_headline (wparser_def.c) reads the options, finds the covers of the
//! query (hlCover over TS_execute_locations) and marks the words of the headline
//! (mark_hl_words, or mark_hl_fragments with MaxFragments); generateHeadline writes them out.
//! json and jsonb documents have each string value headlined (wparser.c, jsonfuncs.c's
//! transform_*_string_values).

use crate::jsonb::Jsonb;
use crate::server::Refusal;
use crate::tsearch::{MAXSTRLEN, Node, Operands, PhraseData, Ternary, Tsquery, limit_pos};
use crate::tsparser::{
    ASCIIHWORD, Config, DECIMAL, HWORD, NUMHWORD, PROTOCOL, Parser, SCIENTIFIC, SIGNEDINT, SPACE,
    TAG, UNSIGNEDINT, URL, VERSIONNUMBER, XMLENTITY, too_long,
};

/// HeadlineWordEntry: a token of the document, a lexeme's position, the query operand (its place
/// among the query's items) it matches, and what the headline makes of it. A token matching
/// several operands has a copy, `repeated`, for each but the first.
#[derive(Clone, Debug, Default)]
struct Word<'a> {
    ty: u8,
    text: &'a str,
    pos: u16,
    item: Option<usize>,
    repeated: bool,
    selected: bool,
    within: bool,
    replace: bool,
    skip: bool,
}

/// hlparsetext: the words of `text`, each token its own; `vectorpos`, the position of the last
/// lexeme, carries on from a json document's string before.
fn parse<'a>(
    config: Config,
    text: &'a str,
    operands: &[(usize, &str, u8, bool)],
    vectorpos: &mut i64,
) -> Vec<Word<'a>> {
    let mut words: Vec<Word<'a>> = Vec::new();
    let mut parser = Parser::new(text);
    while let Some((ty, token)) = parser.next_token() {
        // As parsetext: such a token is left out, of the headline too.
        if token.len() >= MAXSTRLEN {
            too_long();
            continue;
        }
        words.push(Word {
            ty,
            text: token,
            ..Word::default()
        });
        let Some(dictionary) = config.dictionary(ty) else {
            continue;
        };
        *vectorpos += 1;
        // A stop word has a position but none of its own (hlfinditem is not called).
        let Some(lexeme) = dictionary.lexize(token) else {
            continue;
        };
        // hlfinditem: tsCompareString of each operand, a prefix's beginning the lexeme.
        let last = words.len() - 1;
        words[last].pos = limit_pos(*vectorpos) as u16;
        for &(at, word, _, prefix) in operands {
            let found = match prefix {
                true => lexeme.starts_with(word),
                false => lexeme == word,
            };
            if !found {
                continue;
            }
            match words[last].item {
                Some(_) => {
                    let mut copy = words[last].clone();
                    copy.item = Some(at);
                    copy.repeated = true;
                    words.push(copy);
                }
                None => words[last].item = Some(at),
            }
        }
    }
    words
}

/// checkcondition_HL: an operand is where a word matched it; with positions, theirs in order.
struct Check<'w, 'a>(&'w [Word<'a>]);

impl Operands for Check<'_, '_> {
    fn operand(
        &self,
        at: usize,
        _: &str,
        _: u8,
        _: bool,
        data: Option<&mut PhraseData>,
    ) -> Ternary {
        let matched = self.0.iter().filter(|w| w.item == Some(at));
        let Some(data) = data else {
            return match matched.count() {
                0 => Ternary::No,
                _ => Ternary::Yes,
            };
        };
        for w in matched {
            if data.pos.last().is_none_or(|&last| last < w.pos) {
                data.pos.push(w.pos);
            }
        }
        match data.pos.is_empty() {
            true => Ternary::No,
            false => Ternary::Yes,
        }
    }
}

/// prsd_headline's options: deserialize_deflist's, by defGetString's text of each value.
#[derive(Debug)]
struct Options {
    min_words: i32,
    max_words: i32,
    shortword: i32,
    max_fragments: i32,
    highlight_all: bool,
    start_sel: String,
    stop_sel: String,
    fragment_delimiter: String,
}

fn list_format(text: &str) -> Refusal {
    Refusal::new(
        "42601",
        format!("invalid parameter list format: \"{text}\""),
    )
}

/// buildDefItem and defGetString: an unquoted value strtoint reads whole as an int is its
/// decimal digits (`007` is 7), others as written.
fn def_string(value: String, quoted: bool) -> String {
    if quoted || value.is_empty() {
        return value;
    }
    let digits = value.strip_prefix(['+', '-']).unwrap_or(&value);
    if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        // strtoint: in an int's range; past it strtod reads it, as written.
        if let Ok(v) = value.parse::<i32>() {
            return v.to_string();
        }
    }
    value
}

/// deserialize_deflist: `name = value` pairs between commas or blanks, a name in double quotes
/// or bare, a value in single quotes (E'', `''` and `\\` one each), double quotes or bare.
fn deflist(text: &str) -> Result<Vec<(String, String)>, Refusal> {
    #[derive(PartialEq)]
    enum State {
        WaitKey,
        InKey,
        InQKey,
        WaitEq,
        WaitValue,
        InSqValue,
        InDqValue,
        InWValue,
    }
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut state = State::WaitKey;
    let (mut key, mut value) = (Vec::new(), Vec::new());
    let utf8 = |v: &mut Vec<u8>| String::from_utf8_lossy(&std::mem::take(v)).into_owned();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        let next = bytes.get(i + 1).copied();
        match state {
            State::WaitKey => {
                if !(is_space(c) || c == b',') {
                    key.clear();
                    match c {
                        b'"' => state = State::InQKey,
                        _ => {
                            key.push(c);
                            state = State::InKey;
                        }
                    }
                }
            }
            State::InKey => match c {
                _ if is_space(c) => state = State::WaitEq,
                b'=' => state = State::WaitValue,
                _ => key.push(c),
            },
            State::InQKey => match (c, next) {
                (b'"', Some(b'"')) => {
                    key.push(c);
                    i += 1;
                }
                (b'"', _) => state = State::WaitEq,
                _ => key.push(c),
            },
            State::WaitEq => match c {
                b'=' => state = State::WaitValue,
                _ if is_space(c) => {}
                _ => return Err(list_format(text)),
            },
            State::WaitValue => {
                value.clear();
                match (c, next) {
                    (b'\'', _) => state = State::InSqValue,
                    (b'E', Some(b'\'')) => {
                        i += 1;
                        state = State::InSqValue;
                    }
                    (b'"', _) => state = State::InDqValue,
                    _ if is_space(c) => {}
                    _ => {
                        value.push(c);
                        state = State::InWValue;
                    }
                }
            }
            State::InSqValue => match (c, next) {
                (b'\'', Some(b'\'')) | (b'\\', Some(b'\\')) => {
                    value.push(c);
                    i += 1;
                }
                (b'\'', _) => {
                    out.push((utf8(&mut key), def_string(utf8(&mut value), true)));
                    state = State::WaitKey;
                }
                _ => value.push(c),
            },
            State::InDqValue => match (c, next) {
                (b'"', Some(b'"')) => {
                    value.push(c);
                    i += 1;
                }
                (b'"', _) => {
                    out.push((utf8(&mut key), def_string(utf8(&mut value), true)));
                    state = State::WaitKey;
                }
                _ => value.push(c),
            },
            State::InWValue => match c {
                _ if c == b',' || is_space(c) => {
                    out.push((utf8(&mut key), def_string(utf8(&mut value), false)));
                    state = State::WaitKey;
                }
                _ => value.push(c),
            },
        }
        i += 1;
    }
    match state {
        State::InWValue => out.push((utf8(&mut key), def_string(utf8(&mut value), false))),
        State::WaitKey => {}
        _ => return Err(list_format(text)),
    }
    Ok(out)
}

/// isspace in the C locale.
fn is_space(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\n' | b'\r' | b'\x0b' | b'\x0c')
}

/// pg_strtoint32 of an option's value.
fn int_option(value: &str) -> Result<i32, Refusal> {
    match crate::types::int_in(value, i64::from(i32::MIN), i64::from(i32::MAX), "integer") {
        Ok(v) => Ok(v as i32),
        Err(e) if e.code == "22003" => Err(Refusal::new(
            "22003",
            format!("value \"{value}\" is out of range for type integer"),
        )),
        Err(_) => Err(Refusal::new(
            "22P02",
            format!("invalid input syntax for type integer: \"{value}\""),
        )),
    }
}

impl Options {
    /// prsd_headline's reading of the list, and its checks (none with HighlightAll).
    fn of(list: &[(String, String)]) -> Result<Options, Refusal> {
        let mut o = Options {
            min_words: 15,
            max_words: 35,
            shortword: 3,
            max_fragments: 0,
            highlight_all: false,
            start_sel: "<b>".to_owned(),
            stop_sel: "</b>".to_owned(),
            fragment_delimiter: " ... ".to_owned(),
        };
        for (name, value) in list {
            match name.to_ascii_lowercase().as_str() {
                "maxwords" => o.max_words = int_option(value)?,
                "minwords" => o.min_words = int_option(value)?,
                "shortword" => o.shortword = int_option(value)?,
                "maxfragments" => o.max_fragments = int_option(value)?,
                "startsel" => o.start_sel = value.clone(),
                "stopsel" => o.stop_sel = value.clone(),
                "fragmentdelimiter" => o.fragment_delimiter = value.clone(),
                "highlightall" => {
                    o.highlight_all = matches!(
                        value.to_ascii_lowercase().as_str(),
                        "1" | "on" | "true" | "t" | "y" | "yes"
                    )
                }
                _ => {
                    return Err(Refusal::new(
                        "22023",
                        format!("unrecognized headline parameter: \"{name}\""),
                    ));
                }
            }
        }
        if !o.highlight_all {
            let invalid = |message: &str| Err(Refusal::new("22023", message.to_owned()));
            if o.min_words >= o.max_words {
                return invalid("MinWords must be less than MaxWords");
            }
            if o.min_words <= 0 {
                return invalid("MinWords must be positive");
            }
            if o.shortword < 0 {
                return invalid("ShortWord must be >= 0");
            }
            if o.max_fragments < 0 {
                return invalid("MaxFragments must be >= 0");
            }
        }
        Ok(o)
    }
}

/// The words, by wparser_def.c's macros of the token types, `i` as the C indexes them.
struct Words<'w, 'a> {
    words: &'w mut [Word<'a>],
    shortword: i32,
}

impl Words<'_, '_> {
    fn len(&self) -> i32 {
        self.words.len() as i32
    }

    fn at(&self, i: i32) -> &Word<'_> {
        &self.words[i as usize]
    }

    /// NONWORDTOKEN.
    fn non_word(&self, i: i32) -> bool {
        matches!(
            self.at(i).ty,
            SPACE | TAG | URL | NUMHWORD | ASCIIHWORD | HWORD
        )
    }

    /// INTERESTINGWORD: a search term, not a copy.
    fn interesting(&self, i: i32) -> bool {
        let w = self.at(i);
        w.item.is_some() && !w.repeated
    }

    /// BADENDPOINT: a non-word, a number or a short word, unless interesting.
    fn bad_end(&self, i: i32) -> bool {
        let w = self.at(i);
        let no_end = self.non_word(i)
            || matches!(
                w.ty,
                SCIENTIFIC
                    | VERSIONNUMBER
                    | DECIMAL
                    | SIGNEDINT
                    | UNSIGNEDINT
                    | TAG
                    | PROTOCOL
                    | SPACE
                    | XMLENTITY
            );
        (no_end || w.text.len() as i32 <= self.shortword) && !self.interesting(i)
    }

    /// mark_fragment.
    fn mark(&mut self, highlight_all: bool, start: i32, end: i32) {
        for i in start..=end {
            let w = &mut self.words[i as usize];
            if w.item.is_some() {
                w.selected = true;
            }
            let skipped = matches!(w.ty, URL | NUMHWORD | ASCIIHWORD | HWORD);
            match highlight_all {
                false if w.ty == TAG => w.replace = true,
                _ if skipped => w.skip = true,
                _ => {}
            }
            w.within = !w.repeated;
        }
    }

    /// hlCover: the next cover of the query at or after the lexeme position `next`, as word
    /// indexes, both words of the query; `next` moved past its start.
    fn cover(&self, query: &Node, locations: &[PhraseData], next: &mut i32) -> Option<(i32, i32)> {
        let mut pos = *next;
        loop {
            let mut pose = -1;
            for data in locations {
                let first = data.pos.iter().map(|&p| i32::from(p)).find(|&p| p >= pos)?;
                pose = pose.max(first);
            }
            if pose < 0 {
                return None;
            }
            let mut posb = i32::MAX - 1;
            for data in locations {
                let last = (data.pos.iter().rev())
                    .map(|&p| i32::from(p) - data.width)
                    .find(|&p| p <= pose)
                    .unwrap_or(-1);
                posb = posb.min(last);
            }
            posb = posb.max(pos);
            if posb <= pose {
                let (mut idxb, mut idxe) = (-1, -1);
                for i in 0..self.len() {
                    let w = self.at(i);
                    if w.item.is_none() {
                        continue;
                    }
                    if idxb < 0 && i32::from(w.pos) >= posb {
                        idxb = i;
                    }
                    if i32::from(w.pos) <= pose {
                        idxe = i;
                    } else {
                        break;
                    }
                }
                if idxb >= 0 && idxe >= idxb {
                    let check = Check(&self.words[idxb as usize..=idxe as usize]);
                    if query.execute(0, &check) != Ternary::No {
                        *next = posb + 1;
                        return Some((idxb, idxe));
                    }
                }
            }
            pos = posb + 1;
        }
    }

    /// mark_hl_words: the best cover's headline, at most max_words words and at least
    /// min_words, ending on good words where it can; the whole text with HighlightAll.
    fn mark_words(&mut self, query: Option<&Node>, locations: &[PhraseData], o: &Options) {
        let (min_words, max_words) = (o.min_words, o.max_words);
        let n = self.len();
        let (mut bestb, mut beste) = (-1, -1);
        let mut bestlen = -1;
        let mut bestcover = false;
        if !o.highlight_all {
            let mut next = 0;
            while let Some(query) = query
                && let Some((p, q)) = self.cover(query, locations, &mut next)
            {
                let (mut curlen, mut poslen) = (0, 0);
                let (mut posb, mut pose) = (p, p);
                let mut i = p;
                while i <= q && curlen < max_words {
                    if !self.non_word(i) {
                        curlen += 1;
                    }
                    if self.interesting(i) {
                        poslen += 1;
                    }
                    pose = i;
                    i += 1;
                }
                if curlen < max_words {
                    i -= 1;
                    while i < n && curlen < max_words {
                        if i > q {
                            if !self.non_word(i) {
                                curlen += 1;
                            }
                            if self.interesting(i) {
                                poslen += 1;
                            }
                        }
                        pose = i;
                        if !self.bad_end(i) && curlen >= min_words {
                            break;
                        }
                        i += 1;
                    }
                    if curlen < min_words {
                        i = p - 1;
                        while i >= 0 {
                            if !self.non_word(i) {
                                curlen += 1;
                            }
                            if self.interesting(i) {
                                poslen += 1;
                            }
                            if curlen >= max_words || (!self.bad_end(i) && curlen >= min_words) {
                                break;
                            }
                            i -= 1;
                        }
                        posb = i.max(0);
                    }
                } else {
                    if i > q {
                        i = q;
                    }
                    while curlen > min_words {
                        if !self.bad_end(i) {
                            break;
                        }
                        if !self.non_word(i) {
                            curlen -= 1;
                        }
                        if self.interesting(i) {
                            poslen -= 1;
                        }
                        pose = i - 1;
                        i -= 1;
                    }
                }
                let poscover = posb <= p && pose >= q;
                if (poscover && !bestcover)
                    || (poscover == bestcover && poslen > bestlen)
                    || (poscover == bestcover
                        && poslen == bestlen
                        && !self.bad_end(pose)
                        && self.bad_end(beste))
                {
                    bestb = posb;
                    beste = pose;
                    bestlen = poslen;
                    bestcover = poscover;
                }
            }
            if bestlen < 0 {
                let mut curlen = 0;
                let mut pose = -1;
                let mut i = 0;
                while i < n && curlen < min_words {
                    if !self.non_word(i) {
                        curlen += 1;
                    }
                    pose = i;
                    i += 1;
                }
                bestb = 0;
                beste = pose;
            }
        } else {
            bestb = 0;
            beste = n - 1;
        }
        self.mark(o.highlight_all, bestb, beste);
    }

    /// get_next_fragment: from `start`, at most max_words words of the cover up to `end`, both
    /// ends interesting words; its length in words and interesting words.
    fn next_fragment(&self, start: &mut i32, end: &mut i32, max_words: i32) -> (i32, i32) {
        let mut i = *start;
        while i <= *end {
            *start = i;
            if self.interesting(i) {
                break;
            }
            i += 1;
        }
        let (mut curlen, mut poslen) = (0, 0);
        i = *start;
        while i <= *end && curlen < max_words {
            if !self.non_word(i) {
                curlen += 1;
            }
            if self.interesting(i) {
                poslen += 1;
            }
            i += 1;
        }
        if *end > i {
            *end = i;
            while i >= *start {
                *end = i;
                if self.interesting(i) {
                    break;
                }
                if !self.non_word(i) {
                    curlen -= 1;
                }
                i -= 1;
            }
        }
        (curlen, poslen)
    }

    /// mark_hl_fragments: the covers cut into fragments of at most max_words, the
    /// max_fragments with the most interesting words (then the fewest words) chosen, each
    /// stretched to max_words both ways; the first min_words words if none.
    fn mark_fragments(&mut self, query: Option<&Node>, locations: &[PhraseData], o: &Options) {
        struct CoverPos {
            start: i32,
            end: i32,
            poslen: i32,
            curlen: i32,
            chosen: bool,
            excluded: bool,
        }
        let (min_words, max_words) = (o.min_words, o.max_words);
        let n = self.len();
        let mut covers: Vec<CoverPos> = Vec::new();
        let mut next = 0;
        while let Some(query) = query
            && let Some((p, q)) = self.cover(query, locations, &mut next)
        {
            let (mut start, mut end) = (p, q);
            while start <= end {
                let (curlen, poslen) = self.next_fragment(&mut start, &mut end, max_words);
                covers.push(CoverPos {
                    start,
                    end,
                    poslen,
                    curlen,
                    chosen: false,
                    excluded: false,
                });
                start = end + 1;
                end = q;
            }
        }
        let mut fragments = 0;
        for _ in 0..o.max_fragments {
            let (mut maxitems, mut minwords) = (0, i32::MAX);
            let mut chosen = None;
            for (i, c) in covers.iter().enumerate() {
                if !c.chosen
                    && !c.excluded
                    && (maxitems < c.poslen || (maxitems == c.poslen && minwords > c.curlen))
                {
                    maxitems = c.poslen;
                    minwords = c.curlen;
                    chosen = Some(i);
                }
            }
            let Some(m) = chosen else {
                break;
            };
            covers[m].chosen = true;
            let (mut start, mut end) = (covers[m].start, covers[m].end);
            let mut curlen = covers[m].curlen;
            if curlen < max_words {
                let maxstretch = (max_words - curlen) / 2;
                let mut stretch = 0;
                let mut posmarker = start;
                let mut i = start - 1;
                while i >= 0 && stretch < maxstretch && !self.at(i).within {
                    if !self.non_word(i) {
                        curlen += 1;
                        stretch += 1;
                    }
                    posmarker = i;
                    i -= 1;
                }
                i = posmarker;
                while i < start && self.bad_end(i) {
                    if !self.non_word(i) {
                        curlen -= 1;
                    }
                    i += 1;
                }
                start = i;
                posmarker = end;
                i = end + 1;
                while i < n && curlen < max_words && !self.at(i).within {
                    if !self.non_word(i) {
                        curlen += 1;
                    }
                    posmarker = i;
                    i += 1;
                }
                i = posmarker;
                while i > end && self.bad_end(i) {
                    if !self.non_word(i) {
                        curlen -= 1;
                    }
                    i -= 1;
                }
                end = i;
            }
            covers[m].start = start;
            covers[m].end = end;
            covers[m].curlen = curlen;
            self.mark(o.highlight_all, start, end);
            fragments += 1;
            for (i, c) in covers.iter_mut().enumerate() {
                if i != m
                    && ((c.start >= start && c.start <= end)
                        || (c.end >= start && c.end <= end)
                        || (c.start < start && c.end > end))
                {
                    c.excluded = true;
                }
            }
        }
        if fragments == 0 {
            let mut curlen = 0;
            let mut end = -1;
            let mut i = 0;
            while i < n && curlen < min_words {
                if !self.non_word(i) {
                    curlen += 1;
                }
                end = i;
                i += 1;
            }
            self.mark(o.highlight_all, 0, end);
        }
    }
}

/// generateHeadline: the words within the headline, those of the query between StartSel and
/// StopSel, a tag as a blank, URLs and hyphenated words' wholes left out (their parts follow);
/// FragmentDelimiter between fragments.
fn generate(words: &[Word<'_>], o: &Options) -> String {
    let mut out = String::new();
    let mut fragments = 0;
    let mut within = false;
    for w in words.iter().filter(|w| !w.repeated) {
        if !w.within {
            within = false;
            continue;
        }
        if !within {
            within = true;
            fragments += 1;
            if fragments > 1 {
                out.push_str(&o.fragment_delimiter);
            }
        }
        if w.replace {
            out.push(' ');
        } else if !w.skip {
            if w.selected {
                out.push_str(&o.start_sel);
            }
            out.push_str(w.text);
            if w.selected {
                out.push_str(&o.stop_sel);
            }
        }
    }
    out
}

/// A headline maker of one call: its configuration, query and options, the position carried
/// from one json string to the next.
pub struct Headline<'q> {
    config: Config,
    query: &'q Tsquery,
    options: Vec<(String, String)>,
    vectorpos: i64,
}

impl<'q> Headline<'q> {
    /// deserialize_deflist's errors first; prsd_headline's are each headline's.
    pub fn new(config: Config, query: &'q Tsquery, options: Option<&str>) -> Result<Self, Refusal> {
        let options = match options {
            Some(text) => deflist(text)?,
            None => Vec::new(),
        };
        Ok(Headline {
            config,
            query,
            options,
            vectorpos: 0,
        })
    }

    /// ts_headline_byid_opt and headline_json_value: the headline of one text.
    pub fn of(&mut self, text: &str) -> Result<String, Refusal> {
        let operands = match &self.query.0 {
            Some(node) => crate::tsearch::operands(node),
            None => Vec::new(),
        };
        let mut words = parse(self.config, text, &operands, &mut self.vectorpos);
        let o = Options::of(&self.options)?;
        let node = self.query.0.as_ref();
        let locations = match node {
            Some(node) => node.locations(0, &Check(&words)).unwrap_or_default(),
            None => Vec::new(),
        };
        let mut marked = Words {
            words: &mut words,
            shortword: o.shortword,
        };
        match o.max_fragments {
            0 => marked.mark_words(node, &locations, &o),
            _ => marked.mark_fragments(node, &locations, &o),
        }
        Ok(generate(&words, &o))
    }

    /// ts_headline_jsonb_byid_opt: each string value's headline, in the value's order.
    pub fn jsonb(&mut self, value: Jsonb) -> Result<Jsonb, Refusal> {
        Ok(match value {
            Jsonb::String(s) => Jsonb::String(self.of(&s)?),
            Jsonb::Array(elements) => Jsonb::Array(
                (elements.into_iter())
                    .map(|e| self.jsonb(e))
                    .collect::<Result<_, _>>()?,
            ),
            Jsonb::Object(fields) => Jsonb::Object(
                (fields.into_iter())
                    .map(|(k, v)| Ok((k, self.jsonb(v)?)))
                    .collect::<Result<_, Refusal>>()?,
            ),
            other => other,
        })
    }

    /// ts_headline_json_byid_opt: the text of each string value's headline, written back as
    /// Postgres's json parser writes it, without blanks.
    pub fn json(&mut self, text: &str) -> Result<String, Refusal> {
        crate::jsonb::json_map_strings(text, &mut |s| self.of(s))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headline(config: Config, text: &str, query: &str, options: &str) -> String {
        let query = Tsquery::parse(query).expect("a query");
        let mut h = Headline::new(config, &query, Some(options)).expect("options");
        h.of(text).expect("a headline")
    }

    #[test]
    fn options_read_as_deserialize_deflist() {
        let list = deflist(r#" "Stop""Sel" = 'a''b\\c', MaxWords=007,x="q""r" y=E'z'"#);
        assert_eq!(
            list.expect("a list"),
            [
                ("Stop\"Sel", r"a'b\c"),
                ("MaxWords", "7"),
                ("x", "q\"r"),
                ("y", "z"),
            ]
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
        );
        for bad in ["a", "a b", "a=", "a='b", "a=\"b"] {
            assert!(deflist(bad).is_err(), "{bad}");
        }
    }

    /// Postgres 17's answers (tsearch.sql's).
    #[test]
    fn headlines_as_postgres() {
        assert_eq!(
            headline(
                Config::Simple,
                "1 2 3 1 3",
                "1 <-> 3",
                "MaxWords=2, MinWords=1"
            ),
            "<b>1</b> <b>3</b>"
        );
        assert_eq!(
            headline(
                Config::Simple,
                "1 2 3 1 3",
                "1 & 3",
                "MaxWords=4, MinWords=1"
            ),
            "<b>1</b> 2 <b>3</b>"
        );
        assert_eq!(
            headline(
                Config::English,
                "<b>Bold</b> fat cat",
                "cat",
                "HighlightAll=true"
            ),
            "<b>Bold</b> fat <b>cat</b>"
        );
        assert_eq!(
            headline(
                Config::Simple,
                "x y a b c x y d e f x y g h i x y",
                "x <-> y",
                "MaxFragments=2, MaxWords=3, MinWords=1"
            ),
            "<b>x</b> <b>y</b> ... <b>x</b> <b>y</b>"
        );
    }
}
