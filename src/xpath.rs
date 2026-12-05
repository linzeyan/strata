//! xpath, xpath_exists and XMLEXISTS (D176): Postgres's xpath_internal over the document an xml
//! holds, libxml2's XPath 1.0 by xpath-eval's evaluator over a tree built here. The document is
//! read only once xml.rs's checker has found it one (its refusal is Postgres's, libxml2's DETAIL
//! included); the tree is libxml2's (line ends and attribute values normalized, CDATA sections,
//! comments and processing instructions as nodes, namespaces resolved), and a node in the result
//! is written as xmlNodeDump writes its copy (xml_xmlnodetoxmltype): an attribute's or a text's
//! value escaped instead, a namespace an error. Numbers inside the expression are libxml2's
//! (vendor/xpath-eval), a number it gives float8out's. The document's namespaces are checked as
//! libxml2 checks them for xpath, with its WARNINGs (xml::document_errors). Nothing here runs on
//! the leaves (table::leaf_sql).

use std::cell::RefCell;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, ListBuilder, StringBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue, internal_err};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::prelude::SessionContext;
use xpath_eval::{EvalError, EvaluationContext, ExpandedName, NodeKind, Value};

use crate::server::Refusal;
use crate::types::{Element, PgType};
use crate::xmltree::{Data, Dom, Kind, Options, XML_NAMESPACE};

/// The functions, by their catalog names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Function {
    Xpath,
    XpathExists,
    XmlExists,
}

impl Function {
    const ALL: [Function; 3] = [Function::Xpath, Function::XpathExists, Function::XmlExists];

    fn name(self) -> &'static str {
        match self {
            Function::Xpath => "xpath",
            Function::XpathExists => "xpath_exists",
            Function::XmlExists => "xmlexists",
        }
    }
}

/// Whether `name` is one of the functions here, which the leaves would not run as strata does.
pub fn is_function(name: &str) -> bool {
    Function::ALL.iter().any(|f| f.name() == name)
}

pub fn install(ctx: &SessionContext) {
    for function in Function::ALL {
        ctx.register_udf(ScalarUDF::new_from_impl(Xpath {
            function,
            signature: Signature::user_defined(Volatility::Immutable),
        }));
    }
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// A node of a Dom, as xpath-eval sees it.
#[derive(Clone, Copy, Debug)]
struct Node<'a> {
    dom: &'a Dom,
    id: usize,
}

impl PartialEq for Node<'_> {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self.dom, other.dom) && self.id == other.id
    }
}

impl Eq for Node<'_> {}

impl<'a> Node<'a> {
    fn data(self) -> &'a Data {
        &self.dom.nodes[self.id]
    }

    fn ids(self, ids: &'a [usize]) -> impl Iterator<Item = Self> + 'a {
        let dom = self.dom;
        ids.iter().map(move |&id| Node { dom, id })
    }
}

impl<'a> xpath_eval::Node<'a> for Node<'a> {
    fn kind(self) -> NodeKind {
        match self.data().kind {
            Kind::Root => NodeKind::Root,
            Kind::Element => NodeKind::Element,
            Kind::Attribute => NodeKind::Attribute,
            Kind::Namespace => NodeKind::Namespace,
            // Neither an entity's reference nor the DOCTYPE is reached (children).
            Kind::Text | Kind::Cdata | Kind::Entity | Kind::Doctype => NodeKind::Text,
            Kind::Comment => NodeKind::Comment,
            Kind::Pi => NodeKind::ProcessingInstruction,
        }
    }

    fn parent(self) -> Option<Self> {
        let dom = self.dom;
        self.data().parent.map(|id| Node { dom, id })
    }

    /// Neither an entity's reference (its text is the element's still) nor the DOCTYPE is a
    /// child to libxml2's XPath.
    fn children(self) -> impl Iterator<Item = Self> + 'a {
        let dom = self.dom;
        (self.ids(&dom.nodes[self.id].children))
            .filter(move |n| !matches!(dom.nodes[n.id].kind, Kind::Entity | Kind::Doctype))
    }

    fn attributes(self) -> impl Iterator<Item = Self> + 'a {
        self.ids(&self.dom.nodes[self.id].attributes)
    }

    fn namespaces(self) -> impl Iterator<Item = Self> + 'a {
        self.ids(&self.dom.nodes[self.id].namespaces)
    }

    fn expanded_name(self) -> Option<ExpandedName> {
        let data = self.data();
        match data.kind {
            Kind::Element | Kind::Attribute => Some(ExpandedName {
                namespace_uri: data.uri.clone(),
                local_name: data.local.clone(),
            }),
            Kind::Namespace | Kind::Pi => Some(ExpandedName {
                namespace_uri: None,
                local_name: data.local.clone(),
            }),
            _ => None,
        }
    }

    fn has_expanded_name(self, namespace_uri: Option<&str>, local_name: &str) -> bool {
        let data = self.data();
        match data.kind {
            Kind::Element | Kind::Attribute => {
                data.local == local_name && data.uri.as_deref() == namespace_uri
            }
            Kind::Namespace | Kind::Pi => data.local == local_name && namespace_uri.is_none(),
            _ => false,
        }
    }

    fn string_value(self) -> String {
        let mut out = String::new();
        self.dom.string_value(self.id, &mut out);
        out
    }

    fn document_order(self, other: Self) -> std::cmp::Ordering {
        self.id.cmp(&other.id)
    }
}

// ---------------------------------------------------------------------------------------------
// evaluation

/// float8out's text of a number the expression gives (map_sql_value_to_xml_value): the shortest
/// digits that read back as the number, in exponent form below 1e-4 or from 1e15 on. Inside the
/// expression numbers are libxml2's own (vendor/xpath-eval).
fn number_text(n: f64) -> String {
    if n.is_nan() {
        return "NaN".to_owned();
    }
    if n.is_infinite() {
        return if n > 0.0 { "Infinity" } else { "-Infinity" }.to_owned();
    }
    if n == 0.0 {
        return if n.is_sign_negative() { "-0" } else { "0" }.to_owned();
    }
    let shortest = format!("{n:e}");
    let (mantissa, exponent) = shortest.split_once('e').expect("an exponent");
    let exponent: i32 = exponent.parse().expect("an integer exponent");
    let (sign, mantissa) = match mantissa.strip_prefix('-') {
        Some(m) => ("-", m),
        None => ("", mantissa),
    };
    if !(-4..15).contains(&exponent) {
        let sign_e = if exponent < 0 { '-' } else { '+' };
        return format!("{sign}{mantissa}e{sign_e}{:02}", exponent.abs());
    }
    let digits = mantissa.replace('.', "");
    if exponent < 0 {
        let zeros = "0".repeat((-exponent - 1) as usize);
        return format!("{sign}0.{zeros}{digits}");
    }
    let whole = exponent as usize + 1;
    match digits.len() > whole {
        true => format!("{sign}{}.{}", &digits[..whole], &digits[whole..]),
        false => format!("{sign}{digits}{}", "0".repeat(whole - digits.len())),
    }
}

/// libxml2's words for an expression its compiler refuses (xmlXPathErrorMessages), as near as
/// xpath-eval's parser tells.
fn compile_detail(e: &xpath_eval::ParseError) -> &'static str {
    match e.message.as_str() {
        m if m.contains("unterminated string") => "Unfinished literal",
        m if m.contains("']'") => "Invalid predicate",
        _ => "Invalid expression",
    }
}

/// What Postgres's xpath_internal answers: the result's values as xml (`xpath`) or whether it
/// found anything (the others).
enum Answer {
    Values(Vec<String>),
    Found(bool),
}

struct Query<'e> {
    function: Function,
    /// Called as Postgres's SQL function of two arguments (refused).
    wrapped: bool,
    /// A call of constants, which Postgres evaluates once: its WARNINGs raised once.
    constant: bool,
    expr: &'e xpath_eval::Expr,
    namespaces: &'e [(String, String)],
}

/// A refusal as the function called gives it: through Postgres's SQL function of two arguments,
/// which calls the one of three, with that function's CONTEXT.
fn refused(function: Function, wrapped: bool, refusal: Refusal) -> DataFusionError {
    let refusal = match wrapped {
        true => {
            let name = function.name();
            refusal.context(|| format!("SQL function \"{name}\" statement 1"))
        }
        false => refusal,
    };
    crate::xpath::refusal(refusal)
}

impl Query<'_> {
    fn refused(&self, refusal: Refusal) -> DataFusionError {
        refused(self.function, self.wrapped, refusal)
    }

    /// xpath_internal on `xml`, a stored xml's text.
    fn run(&self, xml: &str) -> DfResult<Answer> {
        let len = crate::xml::declaration(xml).map_or(0, |d| d.len);
        let document = &xml[len..];
        let (errors, warnings) = crate::xml::document_errors(document);
        for warning in warnings {
            match self.constant {
                true => {
                    let key = format!(
                        "xpath {:?} {:?} {xml:?} {:?}",
                        self.function, self.expr, self.namespaces
                    );
                    crate::server::raise_warning_once(key + &warning, warning);
                }
                false => crate::server::raise_warning(warning),
            }
        }
        if let Some(detail) = errors {
            return Err(
                self.refused(Refusal::new("2200M", "could not parse XML document").detail(detail))
            );
        }
        let dom = Dom::document(document, Options::XPATH);
        let undefined = RefCell::new(false);
        let lookup = |prefix: &str| -> Option<String> {
            if prefix == "xml" {
                return Some(XML_NAMESPACE.to_owned());
            }
            let found = (self.namespaces.iter())
                .find(|(p, _)| p == prefix)
                .map(|(_, uri)| uri.clone());
            if found.is_none() {
                *undefined.borrow_mut() = true;
            }
            found
        };
        let mut context = EvaluationContext::new(Node { dom: &dom, id: 0 });
        context.namespaces = Some(&lookup);
        let evaluated = xpath_eval::evaluate(self.expr, &context);
        let object = |detail: &str| {
            self.refused(Refusal::new("XX000", "could not create XPath object").detail(detail))
        };
        if *undefined.borrow() {
            return Err(object("Undefined namespace prefix"));
        }
        let value = evaluated.map_err(|e| {
            object(match e {
                EvalError::UnknownFunction(_) => "Unregistered function",
                EvalError::UnboundVariable(_) => "Undefined variable",
                EvalError::ArgumentCount { .. } => "Invalid number of arguments",
                EvalError::ExpectedNodeSet { .. } => "Invalid type",
            })
        })?;
        if self.function != Function::Xpath {
            return Ok(Answer::Found(match value {
                Value::NodeSet(nodes) => !nodes.is_empty(),
                _ => true,
            }));
        }
        let escape = crate::xmlbuild::escape_xml;
        Ok(Answer::Values(match value {
            Value::NodeSet(mut nodes) => {
                nodes.sort_by_key(|n| n.id);
                nodes.dedup();
                let mut values = Vec::with_capacity(nodes.len());
                for node in nodes {
                    values.push(match node.data().kind {
                        Kind::Attribute | Kind::Text => {
                            escape(&xpath_eval::Node::string_value(node))
                        }
                        Kind::Namespace => {
                            return Err(self.refused(Refusal::new("53200", "could not copy node")));
                        }
                        _ => dom.dump(node.id),
                    });
                }
                values
            }
            Value::Boolean(b) => vec![b.to_string()],
            Value::Number(n) => vec![number_text(n)],
            Value::String(s) => vec![escape(&s)],
        }))
    }
}

/// xmlXPathRegisterNs's pairs from a namespace array (xpath_internal's checks): two-dimensional
/// with a second axis of 2, or empty.
fn namespaces(array: &ArrayRef, row: usize) -> Result<Vec<(String, String)>, Refusal> {
    let lists = array.as_list::<i32>();
    let pairs = lists.value(row);
    if pairs.is_empty() {
        return Ok(Vec::new());
    }
    let invalid = || {
        Refusal::new("22000", "invalid array for XML namespace mapping")
            .detail("The array must be two-dimensional with length of the second axis equal to 2.")
    };
    let DataType::List(_) = pairs.data_type() else {
        return Err(invalid());
    };
    let pairs = pairs.as_list::<i32>();
    let mut out = Vec::with_capacity(pairs.len());
    for i in 0..pairs.len() {
        let pair = pairs.value(i);
        if pair.len() != 2 || matches!(pair.data_type(), DataType::List(_)) {
            return Err(invalid());
        }
        let pair = cast(&pair, &DataType::Utf8).map_err(|_| invalid())?;
        let pair = pair.as_string::<i32>();
        if pair.is_null(0) || pair.is_null(1) {
            return Err(Refusal::new(
                "22004",
                "neither namespace name nor URI may be null",
            ));
        }
        out.push((pair.value(0).to_owned(), pair.value(1).to_owned()));
    }
    Ok(out)
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Xpath {
    function: Function,
    signature: Signature,
}

impl ScalarUDFImpl for Xpath {
    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    /// As they are: function resolution (procs.rs) cast them to the catalog's text, xml and
    /// text[].
    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok(types.to_vec())
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        internal_err!("return_field_from_args is used instead")
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(Arc::new(match self.function {
            Function::Xpath => PgType::Array(Element::Xml, 1).field(self.name(), true),
            _ => Field::new(self.name(), DataType::Boolean, true),
        }))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = args.number_rows;
        // Postgres runs its SQL function of two arguments as one (with its CONTEXT) only where it
        // folds a call of constants; on anything else it inlines the call of three.
        let wrapped = scalar && args.args.len() == 2 && self.function != Function::XmlExists;
        let arrays = (args.args.iter())
            .map(|a| a.to_array(rows))
            .collect::<DfResult<Vec<_>>>()?;
        let paths = cast(&arrays[0], &DataType::Utf8)?;
        let paths = paths.as_string::<i32>();
        let documents = cast(&arrays[1], &DataType::Utf8)?;
        let documents = documents.as_string::<i32>();
        let mut values = ListBuilder::new(StringBuilder::new());
        let mut found = Vec::with_capacity(rows);
        // A path's compiled expression, kept while the rows give the same text.
        let mut compiled: Option<(String, xpath_eval::Expr)> = None;
        for row in 0..rows {
            let null = paths.is_null(row)
                || documents.is_null(row)
                || arrays.get(2).is_some_and(|a| a.is_null(row));
            if null {
                values.append_null();
                found.push(None);
                continue;
            }
            let refused = |refusal: Refusal| refused(self.function, wrapped, refusal);
            let path = paths.value(row);
            if path.is_empty() {
                return Err(refused(Refusal::new("22000", "empty XPath expression")));
            }
            let namespaces = match arrays.get(2) {
                Some(array) => namespaces(array, row).map_err(refused)?,
                None => Vec::new(),
            };
            if compiled.as_ref().is_none_or(|(text, _)| text != path) {
                let expr = xpath_eval::parse(path).map_err(|e| {
                    refused(
                        Refusal::new("XX000", "invalid XPath expression")
                            .detail(compile_detail(&e)),
                    )
                })?;
                compiled = Some((path.to_owned(), expr));
            }
            let (_, expr) = compiled.as_ref().expect("compiled");
            let query = Query {
                function: self.function,
                wrapped,
                constant: scalar,
                expr,
                namespaces: &namespaces,
            };
            match query.run(documents.value(row))? {
                Answer::Values(v) => {
                    values.append_value(v.into_iter().map(Some));
                    found.push(None);
                }
                Answer::Found(f) => {
                    values.append_null();
                    found.push(Some(f));
                }
            }
        }
        let output: ArrayRef = match self.function {
            Function::Xpath => {
                let list = values.finish();
                let field = PgType::Array(Element::Xml, 1).field("item", true);
                let DataType::List(item) = field.data_type() else {
                    return internal_err!("xml[] is a list");
                };
                Arc::new(datafusion::arrow::array::ListArray::try_new(
                    Arc::clone(item),
                    list.offsets().clone(),
                    Arc::clone(list.values()),
                    list.nulls().cloned(),
                )?)
            }
            _ => Arc::new(BooleanArray::from(found)),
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

    #[test]
    fn formats_numbers_as_libxml2_does() {
        let cases = [
            (0.0, "0"),
            (-0.0, "-0"),
            (100.0, "100"),
            (123.456, "123.456"),
            (0.1 + 0.2, "0.30000000000000004"),
            (1e15, "1e+15"),
            (1e10, "10000000000"),
            (2147483648.0, "2147483648"),
            (1.5e-7, "1.5e-07"),
            (0.0001, "0.0001"),
            (0.00001, "1e-05"),
            (-2.5, "-2.5"),
            (9007199254740992.0, "9.007199254740992e+15"),
            (1.0 / 7.0, "0.14285714285714285"),
            (1e300, "1e+300"),
            (f64::NAN, "NaN"),
            (f64::NEG_INFINITY, "-Infinity"),
        ];
        for (n, text) in cases {
            assert_eq!(number_text(n), text, "{n}");
        }
    }

    fn dumps(xml: &str, path: &str) -> Vec<String> {
        let expr = xpath_eval::parse(path).unwrap();
        let query = Query {
            function: Function::Xpath,
            wrapped: false,
            constant: false,
            expr: &expr,
            namespaces: &[("x".to_owned(), "d".to_owned())],
        };
        match query.run(xml).unwrap() {
            Answer::Values(v) => v,
            Answer::Found(_) => unreachable!(),
        }
    }

    #[test]
    fn writes_nodes_as_xml_node_dump_does() {
        assert_eq!(
            dumps("<a>é<b y=\"é&#10;\"/></a>", "/a"),
            ["<a>é<b y=\"&#xE9;&#10;\"/></a>"]
        );
        assert_eq!(
            dumps("<a><b/><b></b><b> </b></a>", "/a/b"),
            ["<b/>", "<b/>", "<b> </b>"]
        );
        assert_eq!(
            dumps(
                "<a xmlns:p=\"u\" xmlns:q=\"v\"><b p:x=\"1\"><q:c/></b></a>",
                "/a/b"
            ),
            ["<b xmlns:p=\"u\" xmlns:q=\"v\" p:x=\"1\"><q:c/></b>"]
        );
        assert_eq!(
            dumps("<a xmlns=\"d\"><b c=\"1\"/></a>", "/x:a/x:b"),
            ["<b xmlns=\"d\" c=\"1\"/>"]
        );
        assert_eq!(
            dumps("<a><!--c--><?t d?><![CDATA[x<]]>t</a>", "/a/node()"),
            ["<!--c-->", "<?t d?>", "<![CDATA[x<]]>", "t"]
        );
        assert_eq!(dumps("<!--c--><a/>", "/"), ["<!--c-->\n<a/>\n"]);
        assert_eq!(
            dumps("<a x=\"&lt;&quot;\">x&lt;y&#13;</a>", "/a/@x | /a/text()"),
            ["&lt;\"", "x&lt;y&#x0d;"]
        );
        assert_eq!(dumps("<a b=\"x\ny\tz\"/>", "/a"), ["<a b=\"x y z\"/>"]);
        assert_eq!(dumps("<a>x\r\ny</a>", "/a/text()"), ["x\ny"]);
        // Inside the expression, libxml2's numbers (vendor/xpath-eval).
        let strings = [
            ("string(1 div 3)", "0.333333333333333"),
            ("string(0.1+0.2)", "0.3"),
            ("string(1000000000000000)", "1e+15"),
            ("string(10000000000)", "1e+10"),
            ("string(1000000000)", "1000000000"),
            ("string(0 * -1)", "0"),
            ("string(0.00001)", "0.00001"),
            ("string(0.000001)", "1e-06"),
            ("string(0.0000123)", "0.0000123"),
            ("string(2147483647)", "2.147483647e+09"),
            ("string(-2147483647)", "-2147483647"),
            ("string(1000000000.5)", "1.0000000005e+09"),
            ("string(12345678.123456789)", "12345678.1234568"),
            ("string(123456789012345678)", "1.23456789012346e+17"),
            ("string(5e-324)", "0"),
            ("string(1e-300)", "1e-300"),
            ("123456789012345678", "1.234567890123457e+17"),
            ("12345678901234567890123", "1.234567890123457e+22"),
            ("100000000000000000000000000.5", "9.999999999999999e+25"),
            ("0.1234567890123456789012345", "0.12345678901234569"),
            ("1.0000000000000000000001", "1"),
            ("2e-3", "0.002"),
            ("5.", "5"),
            ("number(\"12345678901234567890\")", "1.234567890123457e+19"),
            ("number(\" -0 \")", "-0"),
            ("number(\"1e\")", "1"),
            ("number(\"+1\")", "NaN"),
            ("number(\"inf\")", "NaN"),
            ("\"1e2\" = 100", "true"),
        ];
        for (path, text) in strings {
            assert_eq!(dumps("<a/>", path), [text], "{path}");
        }
        assert_eq!(dumps("<a>x&lt;y</a>", "string(/a)"), ["x&lt;y"]);
    }
}
