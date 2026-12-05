//! libxml2's tree of a document (D176, D177), which xpath evaluates over and XMLSERIALIZE's INDENT
//! writes: built from a text xml.rs's checker took, as libxml2 builds it under the options
//! Postgres parses with (Options), and written as xmlNodeDump and xmlSaveDoc write it. The
//! DOCTYPE's internal subset is read as libxml2 reads it (entities, element and attribute
//! declarations, notations, references to parameter entities) and dumped as xmlDtdDumpOutput
//! dumps it. What the checker does not look into, an entity's content (6h-6a-4), is read without
//! failing: a reference to an entity being expanded is not followed, and expansion stops at a
//! budget.

use std::collections::HashMap;
use std::fmt::Write as _;

pub(crate) const XML_NAMESPACE: &str = "http://www.w3.org/XML/1998/namespace";

/// What expanding entities may read in all, in bytes: a bound on the work only, as libxml2
/// refuses a document that amplifies far less (a refusal the checker lacks, 6h-6a-4).
const EXPANSION_BUDGET: usize = 1 << 24;

/// libxml2's XML_PARSE options Postgres parses a document with.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Options {
    /// XML_PARSE_NOENT: a reference to an entity replaced by its content, in text and attributes.
    pub expand: bool,
    /// XML_PARSE_DTDATTR: the attributes the DTD gives a default added to its elements.
    pub defaults: bool,
    /// XML_PARSE_NOBLANKS: whitespace libxml2's areBlanks finds ignorable dropped.
    pub drop_blanks: bool,
}

impl Options {
    /// xpath_internal's xmlCtxtReadMemory: none.
    pub(crate) const XPATH: Options = Options {
        expand: false,
        defaults: false,
        drop_blanks: false,
    };
    /// xml_parse as XMLSERIALIZE's INDENT calls it: whitespace not preserved.
    pub(crate) const INDENT: Options = Options {
        expand: true,
        defaults: true,
        drop_blanks: true,
    };
}

// ---------------------------------------------------------------------------------------------
// the tree

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Root,
    Element,
    Attribute,
    Namespace,
    Text,
    Cdata,
    Comment,
    Pi,
    /// A reference to an entity, which libxml2 keeps as a node without NOENT (`&e;`), or with it
    /// where the entity is declared nowhere.
    Entity,
    /// The DOCTYPE, a child of the root where it stands.
    Doctype,
}

#[derive(Debug)]
pub(crate) struct Data {
    pub kind: Kind,
    pub parent: Option<usize>,
    /// An element's or attribute's prefix as written.
    pub prefix: Option<String>,
    /// An element's or attribute's local name, a processing instruction's target, a namespace's
    /// prefix (empty for the default), an entity's name.
    pub local: String,
    /// An element's or attribute's namespace, a namespace node's.
    pub uri: Option<String>,
    /// An attribute's string value, a text's, comment's or processing instruction's; an entity
    /// reference's text (its content's string value); the DOCTYPE's dump (xmlSaveDoc's).
    pub value: String,
    /// The DOCTYPE's dump in a copy (xmlCopyNode's, which xpath writes): xmlCopyDtd's DTD.
    pub copied: String,
    /// The references to entities an attribute's value holds as nodes (without NOENT): where in
    /// `value` each one's text begins, its length and the entity's name.
    pub refs: Vec<(usize, usize, String)>,
    /// A processing instruction with nothing after its target (`<?t?>`, not `<?t ?>`).
    pub bare: bool,
    pub children: Vec<usize>,
    pub attributes: Vec<usize>,
    pub namespaces: Vec<usize>,
    /// The namespaces an element declares, in order: prefix (None the default) and URI.
    pub declared: Vec<(Option<String>, String)>,
}

impl Data {
    fn new(kind: Kind, parent: Option<usize>) -> Self {
        Self {
            kind,
            parent,
            prefix: None,
            local: String::new(),
            uri: None,
            value: String::new(),
            copied: String::new(),
            refs: Vec::new(),
            bare: false,
            children: Vec::new(),
            attributes: Vec::new(),
            namespaces: Vec::new(),
            declared: Vec::new(),
        }
    }
}

/// A document's nodes in document order: an element, its namespaces, its attributes, its
/// children's subtrees. An entity's content, read apart from where it is referenced, may leave
/// nodes no parent reaches.
#[derive(Debug)]
pub(crate) struct Dom {
    pub nodes: Vec<Data>,
}

fn string_value(nodes: &[Data], id: usize, out: &mut String) {
    let data = &nodes[id];
    match data.kind {
        Kind::Root | Kind::Element => {
            for &child in &data.children {
                match nodes[child].kind {
                    Kind::Element | Kind::Text | Kind::Cdata | Kind::Entity => {
                        string_value(nodes, child, out)
                    }
                    _ => {}
                }
            }
        }
        Kind::Namespace => out.push_str(data.uri.as_deref().unwrap_or_default()),
        _ => out.push_str(&data.value),
    }
}

/// Where the DOCTYPE begins, after the comments and processing instructions that come first.
fn doctype_at(text: &str) -> Option<usize> {
    let mut pos = 0;
    loop {
        let rest = &text[pos..];
        let trimmed = rest.trim_start_matches(is_blank);
        pos += rest.len() - trimmed.len();
        if trimmed.starts_with("<!DOCTYPE") {
            return Some(pos);
        }
        let end = match () {
            _ if trimmed.starts_with("<!--") => trimmed.find("-->")? + 3,
            _ if trimmed.starts_with("<?") => trimmed.find("?>")? + 2,
            _ => return None,
        };
        pos += end;
    }
}

fn is_blank(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\r' | '\n')
}

/// XML's end-of-line handling: `\r\n` and a lone `\r` are `\n`.
fn line_ends(text: &str) -> String {
    text.replace("\r\n", "\n").replace('\r', "\n")
}

/// xmlBufferWriteQuotedString: in double quotes, or single where the text holds a double one,
/// or double with `&quot;` where it holds both.
pub(crate) fn quoted(text: &str) -> String {
    match (text.contains('"'), text.contains('\'')) {
        (false, _) => format!("\"{text}\""),
        (true, false) => format!("'{text}'"),
        (true, true) => format!("\"{}\"", text.replace('"', "&quot;")),
    }
}

/// xmlAttrNormalizeSpace: no space at either end, a run of them one.
fn normalize_space(text: &str) -> String {
    text.split(' ')
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

/// xmlStringDecodeEntities with XML_SUBSTITUTE_REF: a replacement text with its character
/// references and predefined entities read, another entity's reference replaced by its own text
/// so decoded, an external or undeclared one by nothing.
fn decode(
    text: &str,
    dtd: Option<&Dtd>,
    expanding: &mut Vec<String>,
    budget: &mut usize,
) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find('&') {
        out.push_str(&rest[..at]);
        let after = &rest[at + 1..];
        let Some(end) = after.find(';') else {
            out.push_str(&rest[at..]);
            return out;
        };
        let name = &after[..end];
        match crate::xml::reference(name) {
            Some(c) => out.push(c),
            None => {
                let replacement = dtd.and_then(|d| d.replacement(name));
                if let Some(r) = replacement
                    && !expanding.iter().any(|e| e == name)
                    && *budget >= r.len()
                {
                    *budget -= r.len();
                    expanding.push(name.to_owned());
                    out.push_str(&decode(r, dtd, expanding, budget));
                    expanding.pop();
                }
            }
        }
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    out
}

/// xmlParseAttValueComplex's buffer of an attribute's value as written: each literal tab, newline
/// or line end a space; a character reference's or predefined entity's character, `&` itself as
/// `&#38;` unless entities are expanded; another entity's reference as it is, or (expand) its
/// replacement text decoded, with its whitespace spaces. Without NOENT a namespace's name is this.
pub(crate) fn buffer(raw: &str, dtd: Option<&Dtd>, expand: bool) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    let mut budget = EXPANSION_BUDGET;
    while let Some(c) = rest.chars().next() {
        match c {
            '&' => {
                let after = &rest[1..];
                let Some(end) = after.find(';') else {
                    out.push_str(rest);
                    break;
                };
                let name = &after[..end];
                match crate::xml::reference(name) {
                    Some('&') if !expand => out.push_str("&#38;"),
                    Some(c) => out.push(c),
                    None if expand => {
                        let replacement = dtd.and_then(|d| d.replacement(name));
                        if let Some(r) = replacement {
                            let mut expanding = vec![name.to_owned()];
                            let text = decode(r, dtd, &mut expanding, &mut budget);
                            out.extend(text.chars().map(|c| match c {
                                '\t' | '\n' | '\r' => ' ',
                                c => c,
                            }));
                        }
                    }
                    None => {
                        let _ = write!(out, "&{name};");
                    }
                }
                rest = &after[end + 1..];
                continue;
            }
            '\r' if rest[1..].starts_with('\n') => {}
            '\t' | '\n' | '\r' => out.push(' '),
            c => out.push(c),
        }
        rest = &rest[c.len_utf8()..];
    }
    out
}

/// Builds a Dom from a text xml.rs's checker took.
struct Builder<'a> {
    text: &'a str,
    pos: usize,
    nodes: Vec<Data>,
    options: Options,
    dtd: Option<&'a Dtd>,
    /// The DOCTYPE's place in the text, from its `<!DOCTYPE` to past its `>`.
    doctype: Option<(usize, usize)>,
    /// The namespaces in scope, innermost last: prefix (None the default) and URI, empty where
    /// `xmlns=""` undeclares the default.
    scope: Vec<(Option<String>, String)>,
    /// libxml2's spaceTab for the elements open: -1 xml:space unset, 0 `default`, 1 `preserve`,
    /// -2 unset once character data that began with whitespace was kept.
    space: Vec<i8>,
    /// The entities being read, innermost last: a reference to one of them is not followed.
    expanding: Vec<&'a str>,
    budget: usize,
}

impl Dom {
    /// The tree of `text`, a document (its declaration cut off).
    pub(crate) fn document(text: &str, options: Options) -> Dom {
        let doctype = doctype_at(text).map(|at| {
            let (dtd, len) = Dtd::read(&text[at..], options.expand);
            (at, at + len, dtd)
        });
        let mut builder = Builder::new(text, options, doctype.as_ref().map(|(_, _, dtd)| dtd));
        builder.doctype = doctype.as_ref().map(|&(at, end, _)| (at, end));
        builder.document()
    }

    /// The tree of content, xmlParseBalancedChunkMemory's: its nodes the root's children.
    pub(crate) fn content(text: &str, options: Options) -> Dom {
        let mut builder = Builder::new(text, options, None);
        let root = builder.push(Data::new(Kind::Root, None));
        builder.content(root);
        Dom {
            nodes: builder.nodes,
        }
    }

    pub(crate) fn string_value(&self, id: usize, out: &mut String) {
        string_value(&self.nodes, id, out)
    }
}

impl<'a> Builder<'a> {
    fn new(text: &'a str, options: Options, dtd: Option<&'a Dtd>) -> Self {
        Self {
            text,
            pos: 0,
            nodes: Vec::new(),
            options,
            dtd,
            doctype: None,
            scope: Vec::new(),
            space: vec![-1],
            expanding: Vec::new(),
            budget: EXPANSION_BUDGET,
        }
    }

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

    fn blanks(&mut self) {
        let rest = self.rest();
        self.pos += rest.len() - rest.trim_start_matches(is_blank).len();
    }

    fn name(&mut self) -> &'a str {
        let rest = self.rest();
        let end = rest
            .char_indices()
            .find(|&(i, c)| !(crate::xml::name_char(c) || (i == 0 && crate::xml::name_start(c))))
            .map_or(rest.len(), |(i, _)| i);
        self.pos += end;
        &rest[..end]
    }

    /// Up to and past `end`, what came before it.
    fn until(&mut self, end: &str) -> &'a str {
        let rest = self.rest();
        let at = rest.find(end).unwrap_or(rest.len());
        self.pos += (at + end.len()).min(rest.len());
        &rest[..at]
    }

    /// A quoted string's contents, nothing where none begins here.
    fn quoted(&mut self) -> &'a str {
        match self.rest().chars().next() {
            Some(quote @ ('"' | '\'')) => {
                self.pos += 1;
                self.until(if quote == '"' { "\"" } else { "'" })
            }
            _ => "",
        }
    }

    fn push(&mut self, data: Data) -> usize {
        let id = self.nodes.len();
        if let Some(parent) = data.parent {
            match data.kind {
                Kind::Attribute => self.nodes[parent].attributes.push(id),
                Kind::Namespace => self.nodes[parent].namespaces.push(id),
                _ => self.nodes[parent].children.push(id),
            }
        }
        self.nodes.push(data);
        id
    }

    fn document(mut self) -> Dom {
        let root = self.push(Data::new(Kind::Root, None));
        loop {
            self.blanks();
            match self.doctype {
                Some((at, end)) if at == self.pos => {
                    let mut data = Data::new(Kind::Doctype, Some(root));
                    if let Some(dtd) = self.dtd {
                        data.value = dtd.dump(false);
                        data.copied = dtd.dump(true);
                    }
                    self.push(data);
                    self.pos = end;
                }
                _ if self.at("<!--") || self.at("<?") => self.markup(root),
                _ if self.at("<") => self.element(root),
                _ => break,
            }
        }
        Dom { nodes: self.nodes }
    }

    /// A comment or processing instruction, a child of `parent`.
    fn markup(&mut self, parent: usize) {
        if self.eat("<!--") {
            let mut data = Data::new(Kind::Comment, Some(parent));
            data.value = line_ends(self.until("-->"));
            self.push(data);
            return;
        }
        self.pos += 2;
        let mut data = Data::new(Kind::Pi, Some(parent));
        data.local = self.name().to_owned();
        data.bare = self.at("?>");
        self.blanks();
        data.value = line_ends(self.until("?>"));
        self.push(data);
    }

    /// The URI `prefix` is bound to here: the element's own declarations first, then the scope's.
    fn bound<'s>(
        &'s self,
        declared: &'s [(Option<String>, String)],
        prefix: Option<&str>,
    ) -> Option<&'s str> {
        if prefix == Some("xml") {
            return Some(XML_NAMESPACE);
        }
        (declared.iter().rev().chain(self.scope.iter().rev()))
            .find(|(p, _)| p.as_deref() == prefix)
            .map(|(_, uri)| uri.as_str())
            .filter(|uri| !uri.is_empty())
    }

    fn element(&mut self, parent: usize) {
        self.pos += 1;
        let qname = self.name();
        let top = self.space.last().copied().unwrap_or(-1);
        self.space.push(if top == -2 { -1 } else { top });
        let dtd = self.dtd;
        let mut attributes: Vec<(String, String)> = Vec::new();
        let mut declared = Vec::new();
        loop {
            self.blanks();
            if self.rest().is_empty() || self.at("/>") || self.at(">") {
                break;
            }
            let start = self.pos;
            let name = self.name();
            self.blanks();
            self.eat("=");
            self.blanks();
            let raw = self.quoted();
            if self.pos == start {
                // Only in what the checker refuses (an entity's content): past what is here.
                self.pos += self.rest().chars().next().map_or(0, char::len_utf8);
                continue;
            }
            let mut value = buffer(raw, dtd, self.options.expand);
            if dtd
                .and_then(|d| d.attribute(qname, name))
                .is_some_and(|a| !a.cdata)
            {
                value = normalize_space(&value);
            }
            // xmlParseAttribute2: an element's own xml:space sets what it keeps.
            if name == "xml:space"
                && let Some(space) = self.space.last_mut()
            {
                match value.as_str() {
                    "default" => *space = 0,
                    "preserve" => *space = 1,
                    _ => {}
                }
            }
            match name {
                "xmlns" => declared.push((None, value)),
                // libxml2 keeps no declaration of xml's own prefix.
                "xmlns:xml" => {}
                _ => match name.strip_prefix("xmlns:") {
                    Some(prefix) => declared.push((Some(prefix.to_owned()), value)),
                    None => attributes.push((name.to_owned(), value)),
                },
            }
        }
        // xmlParseStartTag2's defaulting: a namespace the DTD declares by default unless the
        // element declares the prefix or it is bound to the same name already; the other
        // attributes only with DTDATTR.
        for default in dtd.into_iter().flat_map(|d| d.defaults(qname)) {
            let value = default.default.clone().unwrap_or_default();
            let prefix = match default.name.as_str() {
                "xmlns" => None,
                name => match name.strip_prefix("xmlns:") {
                    Some(prefix) => Some(prefix),
                    None => {
                        let given = attributes.iter().any(|(n, _)| *n == default.name);
                        if self.options.defaults && !given {
                            attributes.push((default.name.clone(), value));
                        }
                        continue;
                    }
                },
            };
            let own = declared.iter().any(|(p, _)| p.as_deref() == prefix);
            let same = self.bound(&declared, prefix) == Some(value.as_str());
            if prefix != Some("xml") && !own && !same {
                declared.push((prefix.map(str::to_owned), value));
            }
        }
        let scope = self.scope.len();
        self.scope.extend(declared.iter().cloned());
        let mut data = Data::new(Kind::Element, Some(parent));
        let (prefix, local, uri) = self.resolve(qname, true);
        data.prefix = prefix;
        data.local = local;
        data.uri = uri;
        data.declared = declared;
        let element = self.push(data);
        // The namespace nodes: xml's, then the nearest declaration of each prefix in scope, an
        // undeclared default (`xmlns=""`) one too, as xmlGetNsList lists them.
        let mut seen: Vec<Option<&str>> = Vec::new();
        let mut namespaces = vec![(Some("xml".to_owned()), XML_NAMESPACE.to_owned())];
        for (prefix, uri) in self.scope.iter().rev() {
            if seen.contains(&prefix.as_deref()) {
                continue;
            }
            seen.push(prefix.as_deref());
            if prefix.as_deref() != Some("xml") {
                namespaces.push((prefix.clone(), uri.clone()));
            }
        }
        for (prefix, uri) in namespaces {
            let mut data = Data::new(Kind::Namespace, Some(element));
            data.local = prefix.unwrap_or_default();
            data.uri = Some(uri);
            self.push(data);
        }
        for (name, value) in attributes {
            let mut data = Data::new(Kind::Attribute, Some(element));
            let (prefix, local, uri) = self.resolve(&name, false);
            data.prefix = prefix;
            data.local = local;
            data.uri = uri;
            match self.options.expand {
                true => data.value = value,
                false => (data.value, data.refs) = self.node_list(&value),
            }
            self.push(data);
        }
        if !self.eat("/>") && self.eat(">") {
            self.content(element);
        }
        self.scope.truncate(scope);
        self.space.pop();
    }

    /// A name's prefix, local name and namespace: an unprefixed attribute's none, an element's
    /// the default's. A prefix declared nowhere (what xpath's checker refuses) has none.
    fn resolve(&self, qname: &str, element: bool) -> (Option<String>, String, Option<String>) {
        match qname.split_once(':') {
            Some((prefix, local)) => (
                Some(prefix.to_owned()),
                local.to_owned(),
                self.bound(&[], Some(prefix)).map(str::to_owned),
            ),
            None => {
                let uri = match element {
                    true => self.bound(&[], None).map(str::to_owned),
                    false => None,
                };
                (None, qname.to_owned(), uri)
            }
        }
    }

    /// xmlStringGetNodeList of an attribute's buffer (without NOENT): its string value, and its
    /// references to entities, each one's text that of its replacement decoded.
    fn node_list(&mut self, buffer: &str) -> (String, Vec<(usize, usize, String)>) {
        let mut value = String::with_capacity(buffer.len());
        let mut refs = Vec::new();
        let mut rest = buffer;
        while let Some(at) = rest.find('&') {
            value.push_str(&rest[..at]);
            let after = &rest[at + 1..];
            let Some(end) = after.find(';') else {
                value.push_str(&rest[at..]);
                rest = "";
                break;
            };
            let name = &after[..end];
            match crate::xml::reference(name) {
                Some(c) => value.push(c),
                None => {
                    let text = match self.dtd.and_then(|d| d.replacement(name)) {
                        Some(r) => {
                            let mut expanding = vec![name.to_owned()];
                            decode(r, self.dtd, &mut expanding, &mut self.budget)
                        }
                        None => String::new(),
                    };
                    refs.push((value.len(), text.len(), name.to_owned()));
                    value.push_str(&text);
                }
            }
            rest = &after[end + 1..];
        }
        value.push_str(rest);
        (value, refs)
    }

    /// An element's content to its end tag (or an entity's to its end).
    fn content(&mut self, parent: usize) {
        let mut text = String::new();
        while let Some(c) = self.rest().chars().next() {
            match c {
                '<' if self.at("</") => {
                    self.flush(parent, &mut text);
                    self.until(">");
                    return;
                }
                '<' if self.at("<![CDATA[") => {
                    self.flush(parent, &mut text);
                    self.pos += "<![CDATA[".len();
                    let mut data = Data::new(Kind::Cdata, Some(parent));
                    data.value = line_ends(self.until("]]>"));
                    self.push(data);
                }
                '<' if self.at("<!--") || self.at("<?") => {
                    self.flush(parent, &mut text);
                    self.markup(parent);
                }
                '<' => {
                    self.flush(parent, &mut text);
                    self.element(parent);
                }
                '&' => {
                    self.pos += 1;
                    let name = self.until(";");
                    match crate::xml::reference(name) {
                        Some(c) => text.push(c),
                        None => {
                            self.flush(parent, &mut text);
                            self.entity(parent, name);
                        }
                    }
                }
                _ => self.run(parent, &mut text),
            }
        }
        self.flush(parent, &mut text);
    }

    fn flush(&mut self, parent: usize, text: &mut String) {
        if !text.is_empty() {
            let mut data = Data::new(Kind::Text, Some(parent));
            data.value = std::mem::take(text);
            self.push(data);
        }
    }

    /// A reference to a general entity in content: with NOENT its content in its place (an
    /// external one's nothing, Postgres's loader reading none), otherwise a node whose text is
    /// its content's. One declared nowhere stays a reference either way.
    fn entity(&mut self, parent: usize, name: &'a str) {
        let dtd = self.dtd;
        let entity = dtd.and_then(|d| d.general.get(name));
        let replacement = dtd.and_then(|d| d.replacement(name));
        if self.options.expand && entity.is_some() {
            if let Some(r) = replacement
                && let Some(read) = self.read_entity(name, r)
            {
                let children = std::mem::take(&mut self.nodes[read].children);
                for &child in &children {
                    self.nodes[child].parent = Some(parent);
                }
                self.nodes[parent].children.extend(children);
            }
            return;
        }
        let mut data = Data::new(Kind::Entity, Some(parent));
        data.local = name.to_owned();
        if let Some(r) = replacement
            && let Some(read) = self.read_entity(name, r)
        {
            string_value(&self.nodes, read, &mut data.value);
        }
        self.push(data);
    }

    /// xmlParseBalancedChunkMemoryInternal of an entity's replacement text: its nodes the children
    /// of a parentless `pseudoroot` element, whose name areBlanks looks up in the DTD, its
    /// whitespace read with an xml:space of its own. None for an entity being read or past the
    /// budget.
    fn read_entity(&mut self, name: &'a str, replacement: &'a str) -> Option<usize> {
        if self.expanding.contains(&name) || self.budget < replacement.len() {
            return None;
        }
        self.budget -= replacement.len();
        let mut data = Data::new(Kind::Element, None);
        data.local = "pseudoroot".to_owned();
        let read = self.push(data);
        let text = std::mem::replace(&mut self.text, replacement);
        let pos = std::mem::replace(&mut self.pos, 0);
        let space = std::mem::replace(&mut self.space, vec![-1]);
        self.expanding.push(name);
        self.content(read);
        self.expanding.pop();
        self.text = text;
        self.pos = pos;
        self.space = space;
        Some(read)
    }

    /// Character data up to markup or a reference, as xmlParseCharData hands it on: in chunks,
    /// of which a blank one areBlanks finds ignorable is dropped (NOBLANKS). Its fast path takes
    /// ASCII, a chunk ending at a line end, a non-ASCII or control character; the rest of the run
    /// goes to xmlParseCharDataComplex, in pieces of 300 bytes.
    fn run(&mut self, parent: usize, text: &mut String) {
        let rest = self.rest();
        let end = rest.find(['<', '&']).unwrap_or(rest.len());
        let run = &rest[..end];
        let mut after = rest[end..].chars();
        let (next, next2) = (after.next(), after.next());
        self.pos += end;
        if !self.options.drop_blanks {
            text.push_str(&line_ends(run));
            return;
        }
        let b = run.as_bytes();
        let blank = |c: u8| matches!(c, b' ' | b'\t' | b'\n' | b'\r');
        let (mut start, mut i) = (0, 0);
        loop {
            while i < b.len() && matches!(b[i], b' ' | b'\n') {
                i += 1;
            }
            while i < b.len() && (matches!(b[i], b'\t' | b'\n') || (0x20..0x80).contains(&b[i])) {
                i += 1;
            }
            if i > start {
                let (raw, raw2) = match i < b.len() {
                    true => (Some(b[i] as char), None),
                    false => (next, next2),
                };
                self.chunk(parent, text, &run[start..i], blank(b[start]), raw, raw2);
            }
            if b.get(i) == Some(&b'\r') && b.get(i + 1) == Some(&b'\n') {
                i += 1;
                start = i;
                continue;
            }
            if i == b.len() {
                return;
            }
            break;
        }
        let mut piece = String::new();
        let mut chars = run[i..].chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '\r' if chars.peek() == Some(&'\n') => continue,
                '\r' => piece.push('\n'),
                c => piece.push(c),
            }
            if piece.len() >= 300 {
                // libxml2 2.9 moves past the character before it hands the buffer on: areBlanks
                // reads the next one (a line end's \n, a lone \r as it is, past the run the
                // markup).
                let mut ahead = chars.clone();
                let (raw, raw2) = match ahead.next() {
                    Some('\r') if ahead.peek() == Some(&'\n') => (Some('\n'), None),
                    Some(c) => (Some(c), None),
                    None => (next, next2),
                };
                let done = std::mem::take(&mut piece);
                self.chunk(parent, text, &done, true, raw, raw2);
            }
        }
        if !piece.is_empty() {
            self.chunk(parent, text, &piece, true, next, next2);
        }
    }

    /// One chunk of character data: `checked` where libxml2 asks areBlanks of it (one that begins
    /// with whitespace, or any from its complex path), which also marks the element's xml:space
    /// once such a chunk is kept. `raw` is the character the parser is at, `raw2` the next.
    fn chunk(
        &mut self,
        parent: usize,
        text: &mut String,
        chunk: &str,
        checked: bool,
        raw: Option<char>,
        raw2: Option<char>,
    ) {
        if checked {
            let blank = chunk
                .bytes()
                .all(|c| matches!(c, b' ' | b'\t' | b'\n' | b'\r'));
            if blank && self.ignorable(parent, text, raw, raw2) {
                return;
            }
            if let Some(space) = self.space.last_mut()
                && *space == -1
            {
                *space = -2;
            }
        }
        text.push_str(chunk);
    }

    /// areBlanks: whether whitespace in `parent`, `pending` the text before it not yet a node, is
    /// ignorable.
    fn ignorable(
        &self,
        parent: usize,
        pending: &str,
        raw: Option<char>,
        raw2: Option<char>,
    ) -> bool {
        if matches!(self.space.last(), Some(1 | -2)) {
            return false;
        }
        let data = &self.nodes[parent];
        // xmlIsMixedElement looks the name up as libxml2 keeps it: the local name, or the whole
        // name where the prefix is declared nowhere.
        let name = match (&data.prefix, &data.uri) {
            (Some(prefix), None) => format!("{prefix}:{}", data.local),
            _ => data.local.clone(),
        };
        match self.dtd.and_then(|d| d.element(&name)) {
            Some(ElementType::Children) => return true,
            Some(_) => return false,
            None => {}
        }
        if raw != Some('<') && raw != Some('\r') {
            return false;
        }
        let children = &data.children;
        if children.is_empty() && pending.is_empty() && raw == Some('<') && raw2 == Some('/') {
            return false;
        }
        if !pending.is_empty() {
            return false;
        }
        let text = |id: &usize| self.nodes[*id].kind == Kind::Text;
        !(children.last().is_some_and(text) || children.first().is_some_and(text))
    }
}

// ---------------------------------------------------------------------------------------------
// the DTD

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ElementType {
    Empty,
    Any,
    Mixed,
    Children,
}

#[derive(Debug)]
pub(crate) struct Entity {
    /// An internal entity's replacement text: its literal with character references read.
    replacement: Option<String>,
}

#[derive(Debug)]
pub(crate) struct AttributeDecl {
    pub element: String,
    pub name: String,
    pub cdata: bool,
    /// Its default as xmlParseAttValue reads it, normalized for its type.
    pub default: Option<String>,
}

/// The DOCTYPE as libxml2 reads it, its external subset not loaded (Postgres's loader gives
/// none). A declaration's first wins, as xmlAddEntity, xmlAddElementDecl and xmlAddAttributeDecl
/// keep it.
#[derive(Debug, Default)]
pub(crate) struct Dtd {
    name: String,
    public: Option<String>,
    system: Option<String>,
    /// The notations' dumps: xmlDtdDumpOutput writes them first, from their hash table (whose
    /// order Postgres's libxml2 randomizes; here the order declared).
    notations: Vec<(String, String)>,
    /// The dumps of the other declarations, comments and processing instructions, in order, and
    /// each one's in xmlCopyDtd's copy: no processing instruction (it copies declarations and
    /// comments only), a content model as xmlCopyDocElementContent copies it.
    children: Vec<(String, Option<String>)>,
    /// Whether any declaration was kept, without which the subset is not written.
    declared: bool,
    pub(crate) general: HashMap<String, Entity>,
    parameter: HashMap<String, Entity>,
    elements: HashMap<String, ElementType>,
    attributes: Vec<AttributeDecl>,
}

/// A place in the DOCTYPE's text (or a parameter entity's), read forward.
struct Reader<'t> {
    text: &'t str,
    pos: usize,
}

impl<'t> Reader<'t> {
    fn rest(&self) -> &'t str {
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

    fn blanks(&mut self) {
        let rest = self.rest();
        self.pos += rest.len() - rest.trim_start_matches(is_blank).len();
    }

    fn token(&mut self, start: bool) -> &'t str {
        let rest = self.rest();
        let end = rest
            .char_indices()
            .find(|&(i, c)| {
                !(crate::xml::name_char(c) || (start && i == 0 && crate::xml::name_start(c)))
            })
            .map_or(rest.len(), |(i, _)| i);
        self.pos += end;
        &rest[..end]
    }

    fn name(&mut self) -> &'t str {
        self.token(true)
    }

    fn nmtoken(&mut self) -> &'t str {
        self.token(false)
    }

    fn at_quote(&self) -> bool {
        self.at("\"") || self.at("'")
    }

    /// A quoted literal's contents, nothing where none begins here.
    fn literal(&mut self) -> &'t str {
        let quote = match self.rest().chars().next() {
            Some(q @ ('"' | '\'')) => q,
            _ => return "",
        };
        self.pos += 1;
        self.until(if quote == '"' { "\"" } else { "'" })
    }

    fn until(&mut self, end: &str) -> &'t str {
        let rest = self.rest();
        let at = rest.find(end).unwrap_or(rest.len());
        self.pos += (at + end.len()).min(rest.len());
        &rest[..at]
    }

    /// Past the `>` that ends a declaration, over quoted strings; at least one character.
    fn skip(&mut self) {
        let start = self.pos;
        while let Some(c) = self.rest().chars().next() {
            match c {
                '>' => {
                    self.pos += 1;
                    return;
                }
                '"' | '\'' => {
                    self.literal();
                }
                c => self.pos += c.len_utf8(),
            }
        }
        if self.pos == start {
            self.pos = self.text.len();
        }
    }
}

/// xmlParseEntityValue's replacement text of a literal: character references read; references
/// to general entities bypassed, as they stand.
fn entity_value(literal: &str) -> String {
    let mut out = String::with_capacity(literal.len());
    let mut rest = literal;
    while let Some(at) = rest.find("&#") {
        out.push_str(&rest[..at]);
        let after = &rest[at + 1..];
        match after
            .find(';')
            .and_then(|end| Some((crate::xml::reference(&after[..end])?, end)))
        {
            Some((c, end)) => {
                out.push(c);
                rest = &after[end + 1..];
            }
            None => {
                out.push('&');
                rest = after;
            }
        }
    }
    out.push_str(rest);
    out
}

/// xmlAddEntity's check of a predefined entity declared again: its replacement the character
/// itself (`>`, `'`, `"` only) or a reference to it of two digits.
fn redeclares(c: char, replacement: &str) -> bool {
    let code = c as u32;
    if replacement.len() == 1 && replacement.starts_with(c) {
        return matches!(c, '>' | '\'' | '"');
    }
    if let Some(hex) = replacement.strip_prefix("&#x") {
        return hex.eq_ignore_ascii_case(&format!("{:X}{:X};", code / 16 % 16, code % 16));
    }
    replacement
        .strip_prefix("&#")
        .is_some_and(|dec| dec == format!("{}{};", code / 10 % 10, code % 10))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Particle {
    Pcdata,
    Element,
    Seq,
    Or,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Occur {
    Once,
    Opt,
    Mult,
    Plus,
}

impl Occur {
    fn suffix(self) -> &'static str {
        match self {
            Occur::Once => "",
            Occur::Opt => "?",
            Occur::Mult => "*",
            Occur::Plus => "+",
        }
    }
}

/// A node of an element's content model (xmlElementContent).
#[derive(Debug)]
struct Cm {
    particle: Particle,
    name: String,
    occur: Occur,
    c1: Option<usize>,
    c2: Option<usize>,
    parent: Option<usize>,
}

struct Model {
    nodes: Vec<Cm>,
}

impl Model {
    fn node(&mut self, particle: Particle, name: &str) -> usize {
        self.nodes.push(Cm {
            particle,
            name: name.to_owned(),
            occur: Occur::Once,
            c1: None,
            c2: None,
            parent: None,
        });
        self.nodes.len() - 1
    }

    fn c1(&mut self, of: usize, child: usize) {
        self.nodes[of].c1 = Some(child);
        self.nodes[child].parent = Some(of);
    }

    fn c2(&mut self, of: usize, child: usize) {
        self.nodes[of].c2 = Some(child);
        self.nodes[child].parent = Some(of);
    }

    /// A name with its occurrence, as xmlParseElementChildrenContentDeclPriv reads it.
    fn named(&mut self, r: &mut Reader) -> Option<usize> {
        let name = r.name();
        if name.is_empty() {
            return None;
        }
        let node = self.node(Particle::Element, name);
        self.nodes[node].occur = match () {
            _ if r.eat("?") => Occur::Opt,
            _ if r.eat("*") => Occur::Mult,
            _ if r.eat("+") => Occur::Plus,
            _ => Occur::Once,
        };
        Some(node)
    }

    /// xmlParseElementChildrenContentDeclPriv after a `(`: the group, separators built into
    /// right-nested sequences or choices, and its occurrence with libxml2's normalizations.
    fn children(&mut self, r: &mut Reader, depth: usize) -> Option<usize> {
        if depth > 128 {
            return None;
        }
        r.blanks();
        let mut ret = match r.eat("(") {
            true => {
                r.blanks();
                let group = self.children(r, depth + 1)?;
                r.blanks();
                group
            }
            false => self.named(r)?,
        };
        let mut cur = ret;
        let mut last: Option<usize> = None;
        let mut separator = None;
        r.blanks();
        while !r.at(")") {
            let particle = match r.rest().chars().next()? {
                ',' => Particle::Seq,
                '|' => Particle::Or,
                _ => return None,
            };
            if separator.is_some_and(|s| s != particle) {
                return None;
            }
            separator = Some(particle);
            r.pos += 1;
            let op = self.node(particle, "");
            match last.take() {
                None => {
                    self.c1(op, ret);
                    ret = op;
                }
                Some(last) => {
                    self.c2(cur, op);
                    self.c1(op, last);
                }
            }
            cur = op;
            r.blanks();
            last = Some(match r.eat("(") {
                true => {
                    r.blanks();
                    let group = self.children(r, depth + 1)?;
                    r.blanks();
                    group
                }
                false => self.named(r)?,
            });
            r.blanks();
        }
        if let Some(last) = last {
            self.c2(cur, last);
        }
        r.pos += 1;
        let many = |o: Occur| matches!(o, Occur::Plus | Occur::Mult);
        let optional = |o: Occur| matches!(o, Occur::Opt | Occur::Mult);
        if r.eat("?") {
            let occur = self.nodes[ret].occur;
            self.nodes[ret].occur = if many(occur) { Occur::Mult } else { Occur::Opt };
        } else if r.eat("*") {
            // (a | b* | c?)* is (a | b | c)*.
            self.nodes[ret].occur = Occur::Mult;
            let mut at = Some(ret);
            while let Some(node) = at.filter(|&n| self.nodes[n].particle == Particle::Or) {
                for child in [self.nodes[node].c1, self.nodes[node].c2]
                    .into_iter()
                    .flatten()
                {
                    if optional(self.nodes[child].occur) {
                        self.nodes[child].occur = Occur::Once;
                    }
                }
                at = self.nodes[node].c2;
            }
        } else if r.eat("+") {
            // (a | b*)+ and (a | b?)+ are (a | b)*, looked for from the last choice on only.
            let occur = self.nodes[ret].occur;
            self.nodes[ret].occur = if optional(occur) {
                Occur::Mult
            } else {
                Occur::Plus
            };
            let mut found = false;
            let mut at = Some(cur);
            while let Some(node) = at.filter(|&n| self.nodes[n].particle == Particle::Or) {
                for child in [self.nodes[node].c1, self.nodes[node].c2]
                    .into_iter()
                    .flatten()
                {
                    if optional(self.nodes[child].occur) {
                        self.nodes[child].occur = Occur::Once;
                        found = true;
                    }
                }
                at = self.nodes[node].c2;
            }
            if found {
                self.nodes[ret].occur = Occur::Mult;
            }
        }
        Some(ret)
    }

    /// xmlParseElementMixedContentDecl past `#PCDATA`: `(#PCDATA)`, `(#PCDATA)*` or
    /// `(#PCDATA | a | …)*`, the names right-nested in choices.
    fn mixed(&mut self, r: &mut Reader) -> Option<usize> {
        r.blanks();
        if r.eat(")") {
            let node = self.node(Particle::Pcdata, "");
            if r.eat("*") {
                self.nodes[node].occur = Occur::Mult;
            }
            return Some(node);
        }
        let mut ret = self.node(Particle::Pcdata, "");
        let mut cur = ret;
        let mut element: Option<&str> = None;
        while r.eat("|") {
            match element.take() {
                None => {
                    let op = self.node(Particle::Or, "");
                    self.c1(op, cur);
                    ret = op;
                    cur = op;
                }
                Some(name) => {
                    let op = self.node(Particle::Or, "");
                    let named = self.node(Particle::Element, name);
                    self.c1(op, named);
                    self.c2(cur, op);
                    cur = op;
                }
            }
            r.blanks();
            let name = r.name();
            if name.is_empty() {
                return None;
            }
            element = Some(name);
            r.blanks();
        }
        if !r.eat(")*") {
            return None;
        }
        if let Some(name) = element {
            let named = self.node(Particle::Element, name);
            self.c2(cur, named);
        }
        self.nodes[ret].occur = Occur::Mult;
        Some(ret)
    }

    /// xmlCopyDocElementContent of the model at `cur` into `into`, as libxml2 2.9 copies it: a
    /// group's c1 down its c2 chain gets the copy's top for its parent, not its own, so the copy's
    /// dump climbs out early (`(b, (c | d)*)` dumps as `(b , (c)`, Postgres's xpath of a DOCTYPE).
    fn copy(&self, cur: usize, into: &mut Model) -> usize {
        let like = |into: &mut Model, n: &Cm| {
            let node = into.node(n.particle, &n.name);
            into.nodes[node].occur = n.occur;
            node
        };
        let ret = like(into, &self.nodes[cur]);
        if let Some(c1) = self.nodes[cur].c1 {
            let child = self.copy(c1, into);
            into.c1(ret, child);
        }
        let mut prev = ret;
        let mut at = self.nodes[cur].c2;
        while let Some(cur) = at {
            let tmp = like(into, &self.nodes[cur]);
            into.c2(prev, tmp);
            if let Some(c1) = self.nodes[cur].c1 {
                let child = self.copy(c1, into);
                into.nodes[tmp].c1 = Some(child);
                into.nodes[child].parent = Some(ret);
            }
            prev = tmp;
            at = self.nodes[cur].c2;
        }
        ret
    }

    /// xmlDumpElementContent: a group in parentheses where it differs in kind from its parent's
    /// or has an occurrence of its own.
    fn dump(&self, root: usize) -> Option<String> {
        let mut out = String::from("(");
        let grouped = |n: usize, parent: usize| {
            matches!(self.nodes[n].particle, Particle::Seq | Particle::Or)
                && (self.nodes[n].particle != self.nodes[parent].particle
                    || self.nodes[n].occur != Occur::Once)
        };
        let mut cur = root;
        loop {
            let node = &self.nodes[cur];
            match node.particle {
                Particle::Pcdata => out.push_str("#PCDATA"),
                Particle::Element => out.push_str(&node.name),
                Particle::Seq | Particle::Or => {
                    if cur != root && grouped(cur, node.parent?) {
                        out.push('(');
                    }
                    cur = node.c1?;
                    continue;
                }
            }
            while cur != root {
                let parent = self.nodes[cur].parent?;
                if grouped(cur, parent) {
                    out.push(')');
                }
                out.push_str(self.nodes[cur].occur.suffix());
                if self.nodes[parent].c1 == Some(cur) {
                    out.push_str(match self.nodes[parent].particle {
                        Particle::Seq => " , ",
                        _ => " | ",
                    });
                    cur = self.nodes[parent].c2?;
                    break;
                }
                cur = parent;
            }
            if cur == root {
                break;
            }
        }
        out.push(')');
        out.push_str(self.nodes[root].occur.suffix());
        Some(out)
    }
}

impl Dtd {
    /// The DOCTYPE at the start of `text`, read as libxml2 reads it with NOENT (`expand`) or
    /// without, and its length.
    pub(crate) fn read(text: &str, expand: bool) -> (Dtd, usize) {
        let mut dtd = Dtd::default();
        let mut r = Reader {
            text,
            pos: "<!DOCTYPE".len().min(text.len()),
        };
        r.blanks();
        dtd.name = r.name().to_owned();
        r.blanks();
        if r.eat("SYSTEM") {
            r.blanks();
            dtd.system = Some(r.literal().to_owned());
        } else if r.eat("PUBLIC") {
            r.blanks();
            dtd.public = Some(r.literal().to_owned());
            r.blanks();
            dtd.system = Some(r.literal().to_owned());
        }
        r.blanks();
        if r.eat("[") {
            dtd.declarations(&mut r, expand, &mut Vec::new());
        }
        r.blanks();
        r.eat(">");
        (dtd, r.pos)
    }

    /// An internal general entity's replacement text.
    pub(crate) fn replacement(&self, name: &str) -> Option<&str> {
        self.general.get(name)?.replacement.as_deref()
    }

    /// An element declaration's type, by the name it declares.
    pub(crate) fn element(&self, name: &str) -> Option<ElementType> {
        self.elements.get(name).copied()
    }

    /// The declaration of `element`'s attribute `name`.
    pub(crate) fn attribute(&self, element: &str, name: &str) -> Option<&AttributeDecl> {
        (self.attributes.iter()).find(|a| a.element == element && a.name == name)
    }

    /// `element`'s attributes with a default, in the order declared.
    pub(crate) fn defaults<'s>(
        &'s self,
        element: &'s str,
    ) -> impl Iterator<Item = &'s AttributeDecl> + 's {
        (self.attributes.iter()).filter(move |a| a.element == element && a.default.is_some())
    }

    /// xmlDtdDumpOutput, of the DTD or of xmlCopyDtd's copy of it.
    pub(crate) fn dump(&self, copy: bool) -> String {
        let mut out = format!("<!DOCTYPE {}", self.name);
        match (&self.public, &self.system) {
            (Some(public), system) => {
                let system = system.as_deref().unwrap_or_default();
                let _ = write!(out, " PUBLIC {} {}", quoted(public), quoted(system));
            }
            (None, Some(system)) => {
                let _ = write!(out, " SYSTEM {}", quoted(system));
            }
            (None, None) => {}
        }
        if !self.declared {
            out.push('>');
            return out;
        }
        out.push_str(" [\n");
        for (_, notation) in &self.notations {
            out.push_str(notation);
        }
        for (saved, copied) in &self.children {
            match copy {
                true => out.push_str(copied.as_deref().unwrap_or_default()),
                false => out.push_str(saved),
            }
        }
        out.push_str("]>");
        out
    }

    /// xmlParseInternalSubset's markup declarations, to `]` or the end of a parameter entity's
    /// replacement text; a reference to an internal parameter entity reads its replacement so.
    fn declarations(&mut self, r: &mut Reader, expand: bool, parameters: &mut Vec<String>) {
        loop {
            r.blanks();
            if r.rest().is_empty() || r.eat("]") {
                return;
            }
            if r.eat("<!--") {
                let comment = format!("<!--{}-->", line_ends(r.until("-->")));
                self.children.push((comment.clone(), Some(comment)));
            } else if r.eat("<?") {
                let target = r.name();
                let bare = r.at("?>");
                r.blanks();
                let value = line_ends(r.until("?>"));
                let pi = match bare {
                    true => format!("<?{target}?>"),
                    false => format!("<?{target} {value}?>"),
                };
                self.children.push((pi, None));
            } else if r.eat("<!ENTITY") {
                self.entity(r);
            } else if r.eat("<!ELEMENT") {
                self.element_decl(r);
            } else if r.eat("<!ATTLIST") {
                self.attlist(r, expand);
            } else if r.eat("<!NOTATION") {
                self.notation(r);
            } else if r.eat("%") {
                let name = r.name().to_owned();
                r.eat(";");
                let replacement = (self.parameter.get(&name)).and_then(|e| e.replacement.clone());
                if let Some(text) = replacement
                    && !parameters.contains(&name)
                {
                    parameters.push(name);
                    let mut inner = Reader {
                        text: &text,
                        pos: 0,
                    };
                    self.declarations(&mut inner, expand, parameters);
                    parameters.pop();
                }
            } else {
                r.skip();
            }
        }
    }

    /// An ExternalID, as xmlDumpEntityDecl writes it.
    fn external(r: &mut Reader, dump: &mut String) {
        if r.eat("SYSTEM") {
            r.blanks();
            let _ = write!(dump, " SYSTEM {}", quoted(r.literal()));
        } else if r.eat("PUBLIC") {
            r.blanks();
            let public = quoted(r.literal());
            r.blanks();
            let _ = write!(dump, " PUBLIC {public} {}", quoted(r.literal()));
        }
    }

    fn entity(&mut self, r: &mut Reader) {
        r.blanks();
        let parameter = r.eat("%");
        r.blanks();
        let name = r.name().to_owned();
        r.blanks();
        let percent = if parameter { "% " } else { "" };
        let (replacement, dump) = match r.at_quote() {
            true => {
                let literal = line_ends(r.literal());
                let replacement = entity_value(&literal);
                let dump = format!("<!ENTITY {percent}{name} {}>\n", quoted(&literal));
                (Some(replacement), dump)
            }
            false => {
                let mut dump = format!("<!ENTITY {percent}{name}");
                Self::external(r, &mut dump);
                r.blanks();
                if !parameter && r.eat("NDATA") {
                    r.blanks();
                    let _ = write!(dump, " NDATA {}", r.name());
                }
                dump.push_str(">\n");
                (None, dump)
            }
        };
        r.skip();
        if name.is_empty() {
            return;
        }
        if !parameter
            && crate::xml::PREDEFINED.contains(&name.as_str())
            && let Some(c) = crate::xml::reference(&name)
            && !replacement.as_deref().is_some_and(|r| redeclares(c, r))
        {
            return;
        }
        let table = match parameter {
            true => &mut self.parameter,
            false => &mut self.general,
        };
        if table.contains_key(&name) {
            return;
        }
        table.insert(name, Entity { replacement });
        self.children.push((dump.clone(), Some(dump)));
        self.declared = true;
    }

    fn element_decl(&mut self, r: &mut Reader) {
        r.blanks();
        let name = r.name().to_owned();
        r.blanks();
        let spec = if r.eat("EMPTY") {
            Some((ElementType::Empty, "EMPTY".to_owned(), "EMPTY".to_owned()))
        } else if r.eat("ANY") {
            Some((ElementType::Any, "ANY".to_owned(), "ANY".to_owned()))
        } else if r.eat("(") {
            r.blanks();
            let mut model = Model { nodes: Vec::new() };
            let (ty, root) = match r.eat("#PCDATA") {
                true => (ElementType::Mixed, model.mixed(r)),
                false => (ElementType::Children, model.children(r, 1)),
            };
            root.and_then(|root| {
                let mut copy = Model { nodes: Vec::new() };
                let top = model.copy(root, &mut copy);
                Some((ty, model.dump(root)?, copy.dump(top)?))
            })
        } else {
            None
        };
        r.skip();
        let Some((ty, spec, copied)) = spec else {
            return;
        };
        if name.is_empty() || self.elements.contains_key(&name) {
            return;
        }
        self.children.push((
            format!("<!ELEMENT {name} {spec}>\n"),
            Some(format!("<!ELEMENT {name} {copied}>\n")),
        ));
        self.elements.insert(name, ty);
        self.declared = true;
    }

    /// `(a | b)` after its `(`, as xmlDumpEnumeration writes it.
    fn enumeration(r: &mut Reader) -> String {
        let mut out = String::from("(");
        loop {
            r.blanks();
            out.push_str(r.nmtoken());
            r.blanks();
            if r.eat("|") {
                out.push_str(" | ");
                continue;
            }
            r.eat(")");
            out.push(')');
            return out;
        }
    }

    fn attlist(&mut self, r: &mut Reader, expand: bool) {
        r.blanks();
        let element = r.name().to_owned();
        loop {
            r.blanks();
            if r.rest().is_empty() || r.at(">") {
                break;
            }
            let name = r.name().to_owned();
            if name.is_empty() {
                break;
            }
            r.blanks();
            const TYPES: [&str; 8] = [
                "CDATA", "IDREFS", "IDREF", "ID", "ENTITY", "ENTITIES", "NMTOKENS", "NMTOKEN",
            ];
            let ty = match TYPES.iter().find(|t| r.eat(t)) {
                Some(t) => format!(" {t}"),
                None if r.eat("NOTATION") => {
                    r.blanks();
                    r.eat("(");
                    format!(" NOTATION {}", Self::enumeration(r))
                }
                None if r.eat("(") => format!(" {}", Self::enumeration(r)),
                None => break,
            };
            let cdata = ty == " CDATA";
            r.blanks();
            let (def, default) = if r.eat("#REQUIRED") {
                (" #REQUIRED", None)
            } else if r.eat("#IMPLIED") {
                (" #IMPLIED", None)
            } else {
                let fixed = r.eat("#FIXED");
                r.blanks();
                let mut value = buffer(r.literal(), Some(self), expand);
                if !cdata {
                    value = normalize_space(&value);
                }
                (if fixed { " #FIXED" } else { "" }, Some(value))
            };
            if self.attribute(&element, &name).is_some() {
                continue;
            }
            let mut dump = format!("<!ATTLIST {element} {name}{ty}{def}");
            if let Some(value) = &default {
                let _ = write!(dump, " {}", quoted(value));
            }
            dump.push_str(">\n");
            self.children.push((dump.clone(), Some(dump)));
            self.declared = true;
            self.attributes.push(AttributeDecl {
                element: element.clone(),
                name,
                cdata,
                default,
            });
        }
        r.skip();
    }

    fn notation(&mut self, r: &mut Reader) {
        r.blanks();
        let name = r.name().to_owned();
        r.blanks();
        let mut dump = format!("<!NOTATION {name}");
        if r.eat("PUBLIC") {
            r.blanks();
            let _ = write!(dump, " PUBLIC {}", quoted(r.literal()));
            r.blanks();
            if r.at_quote() {
                let _ = write!(dump, " {}", quoted(r.literal()));
            }
        } else if r.eat("SYSTEM") {
            r.blanks();
            let _ = write!(dump, " SYSTEM {}", quoted(r.literal()));
        }
        dump.push_str(" >\n");
        r.skip();
        if name.is_empty() || self.notations.iter().any(|(n, _)| *n == name) {
            return;
        }
        self.notations.push((name, dump));
        self.declared = true;
    }
}

// ---------------------------------------------------------------------------------------------
// writing

/// How a text node's content is escaped: xmlEscapeContent (an output without an encoding of its
/// own, as a document with its declaration writes) or xmlEscapeEntities (also what is not ASCII,
/// and control characters, as hexadecimal references).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Escape {
    Content,
    Entities,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Style {
    pub text: Escape,
    /// An xmlCopyNode's copy, a node in no document: what is not ASCII in an attribute's value
    /// written as a reference (there is no encoding to write it in), the DTD xmlCopyDtd's.
    pub copy: bool,
}

/// xml_xmlnodetoxmltype's xmlNodeDump of a node's copy.
pub(crate) const COPY: Style = Style {
    text: Escape::Content,
    copy: true,
};

fn text(text: &str, escape: Escape, out: &mut String) {
    for c in text.chars() {
        match c {
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '&' => out.push_str("&amp;"),
            '\r' if escape == Escape::Content => out.push_str("&#13;"),
            '\n' | '\t' => out.push(c),
            c if escape == Escape::Entities && (!c.is_ascii() || (c as u32) < 0x20) => {
                let _ = write!(out, "&#x{:X};", c as u32);
            }
            c => out.push(c),
        }
    }
}

/// xmlBufAttrSerializeTxtContent.
fn attribute_text(text: &str, ascii: bool, out: &mut String) {
    for c in text.chars() {
        match c {
            '\n' => out.push_str("&#10;"),
            '\r' => out.push_str("&#13;"),
            '\t' => out.push_str("&#9;"),
            '"' => out.push_str("&quot;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '&' => out.push_str("&amp;"),
            c if ascii && !c.is_ascii() => {
                let _ = write!(out, "&#x{:X};", c as u32);
            }
            c => out.push(c),
        }
    }
}

impl Dom {
    pub(crate) fn qname(&self, id: usize) -> String {
        let data = &self.nodes[id];
        match &data.prefix {
            Some(prefix) => format!("{prefix}:{}", data.local),
            None => data.local.clone(),
        }
    }

    /// xmlAttrSerializeContent: the text escaped, an entity's reference as it was written.
    fn attribute_value(&self, id: usize, style: Style, out: &mut String) {
        let data = &self.nodes[id];
        let mut at = 0;
        for (start, len, name) in &data.refs {
            attribute_text(&data.value[at..*start], style.copy, out);
            let _ = write!(out, "&{name};");
            at = start + len;
        }
        attribute_text(&data.value[at..], style.copy, out);
    }

    /// xmlNodeDumpOutputInternal of the node `id`, `root` the one the dump began with: with
    /// `format` (XML_SAVE_FORMAT) each element, comment and processing instruction on a line of
    /// its own, indented two spaces a level to libxml2's 60, but in an element with text, CDATA
    /// or a reference among its children. `top` the namespaces a copy's top element declares.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn write(
        &self,
        id: usize,
        top: &[(Option<String>, String)],
        style: Style,
        format: bool,
        level: usize,
        root: bool,
        out: &mut String,
    ) {
        let indent = |out: &mut String, level: usize| {
            out.extend(std::iter::repeat_n(' ', 2 * level.min(30)));
        };
        let data = &self.nodes[id];
        if format && !root && matches!(data.kind, Kind::Element | Kind::Comment | Kind::Pi) {
            indent(out, level);
        }
        match data.kind {
            Kind::Element => {
                let name = self.qname(id);
                let _ = write!(out, "<{name}");
                let declared = match top.is_empty() {
                    true => &data.declared[..],
                    false => top,
                };
                for (prefix, uri) in declared {
                    match prefix {
                        Some(prefix) => {
                            let _ = write!(out, " xmlns:{prefix}={}", quoted(uri));
                        }
                        None => {
                            let _ = write!(out, " xmlns={}", quoted(uri));
                        }
                    }
                }
                for &attribute in &data.attributes {
                    let _ = write!(out, " {}=\"", self.qname(attribute));
                    self.attribute_value(attribute, style, out);
                    out.push('"');
                }
                if data.children.is_empty() {
                    out.push_str("/>");
                    return;
                }
                let mixed = (data.children.iter()).any(|&c| {
                    matches!(self.nodes[c].kind, Kind::Text | Kind::Cdata | Kind::Entity)
                });
                let inner = format && !mixed;
                out.push('>');
                if inner {
                    out.push('\n');
                }
                for &child in &data.children {
                    self.write(child, &[], style, inner, level + 1, false, out);
                    if inner {
                        out.push('\n');
                    }
                }
                if inner {
                    indent(out, level);
                }
                let _ = write!(out, "</{name}>");
            }
            Kind::Text => text(&data.value, style.text, out),
            Kind::Cdata => {
                let _ = write!(out, "<![CDATA[{}]]>", data.value);
            }
            Kind::Comment => {
                let _ = write!(out, "<!--{}-->", data.value);
            }
            Kind::Pi if data.bare => {
                let _ = write!(out, "<?{}?>", data.local);
            }
            Kind::Pi => {
                let _ = write!(out, "<?{} {}?>", data.local, data.value);
            }
            Kind::Entity => {
                let _ = write!(out, "&{};", data.local);
            }
            Kind::Doctype if style.copy => out.push_str(&data.copied),
            Kind::Doctype => out.push_str(&data.value),
            // An attribute's value is written escaped (xpath), a namespace refused.
            Kind::Root | Kind::Attribute | Kind::Namespace => {}
        }
    }

    /// xmlNodeDump of the node's copy (xmlCopyNode): a namespace an element or attribute of the
    /// subtree is in, declared outside it, declared on the copy's top element as it is met. A
    /// document's children each followed by a newline.
    pub(crate) fn dump(&self, id: usize) -> String {
        let mut out = String::new();
        match self.nodes[id].kind {
            Kind::Root => {
                for &child in &self.nodes[id].children {
                    self.write(child, &[], COPY, false, 0, true, &mut out);
                    out.push('\n');
                }
            }
            Kind::Element => {
                let mut top = self.nodes[id].declared.clone();
                let mut scope = Vec::new();
                self.reconcile(id, &mut top, &mut scope, true);
                self.write(id, &top, COPY, false, 0, true, &mut out);
            }
            _ => self.write(id, &[], COPY, false, 0, true, &mut out),
        }
        out
    }

    /// The namespaces the copy of `id`'s subtree must declare on its top element, added to
    /// `top` (xmlStaticCopyNode's search by prefix, then xmlNewNs on the copy's root).
    fn reconcile(
        &self,
        id: usize,
        top: &mut Vec<(Option<String>, String)>,
        scope: &mut Vec<(Option<String>, String)>,
        root: bool,
    ) {
        let data = &self.nodes[id];
        let depth = scope.len();
        if !root {
            scope.extend(data.declared.iter().cloned());
        }
        let mut need = |prefix: &Option<String>, uri: &Option<String>| {
            let Some(uri) = uri else { return };
            if prefix.as_deref() == Some("xml") {
                return;
            }
            let found = (scope.iter().chain(top.iter())).any(|(p, _)| p == prefix);
            if !found {
                top.push((prefix.clone(), uri.clone()));
            }
        };
        need(&data.prefix, &data.uri);
        for &attribute in &data.attributes {
            let attribute = &self.nodes[attribute];
            need(&attribute.prefix, &attribute.uri);
        }
        for &child in &data.children {
            if self.nodes[child].kind == Kind::Element {
                self.reconcile(child, top, scope, false);
            }
        }
        scope.truncate(depth);
    }

    /// xmlSaveDoc's children with XML_SAVE_FORMAT, each followed by a newline (the declaration is
    /// the caller's).
    pub(crate) fn save_document(&self, escape: Escape) -> String {
        let style = Style {
            text: escape,
            copy: false,
        };
        let mut out = String::new();
        for &child in &self.nodes[0].children {
            self.write(child, &[], style, true, 0, true, &mut out);
            out.push('\n');
        }
        out
    }

    /// xmltotext_with_options's content: each node by xmlSaveTree with XML_SAVE_FORMAT, a newline
    /// before each but the first and a text, its output without an encoding (Entities).
    pub(crate) fn save_content(&self) -> String {
        let style = Style {
            text: Escape::Entities,
            copy: false,
        };
        let mut out = String::new();
        for (i, &child) in self.nodes[0].children.iter().enumerate() {
            if i > 0 && self.nodes[child].kind != Kind::Text {
                out.push('\n');
            }
            self.write(child, &[], style, true, 0, true, &mut out);
        }
        out
    }
}
