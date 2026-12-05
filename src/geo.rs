//! Postgres's geometric types, point, lseg, line, box, path, polygon and circle, as geo_ops.c reads,
//! writes and computes them. Each value is its text as Postgres writes it with extra_float_digits
//! 1 (every float the shortest digits that read back as it), marked as its type (pgtypes::mark):
//! that text reads back as the same doubles, so clients in the default setting get it as it is,
//! and a session of fewer digits gets it rewritten (`output`). None of the seven has a btree
//! opclass, so strata never orders, groups or hashes the text; the leaves hold Postgres's own
//! types, read and written in their binary forms.

use std::sync::Arc;

use bytes::{Buf, BufMut, BytesMut};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::prelude::SessionContext;
use pgwire::types::format::float_digits::ExtraFloatDigits;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type};

use crate::server::Refusal;

type BoxError = Box<dyn std::error::Error + Sync + Send>;

/// The seven types.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Geo {
    Point,
    Lseg,
    Line,
    Box,
    Path,
    Polygon,
    Circle,
}

impl Geo {
    pub const ALL: [Self; 7] = [
        Self::Point,
        Self::Lseg,
        Self::Line,
        Self::Box,
        Self::Path,
        Self::Polygon,
        Self::Circle,
    ];

    /// pg_type's typname, which is also the name format_type and messages give it.
    pub fn name(self) -> &'static str {
        match self {
            Self::Point => "point",
            Self::Lseg => "lseg",
            Self::Line => "line",
            Self::Box => "box",
            Self::Path => "path",
            Self::Polygon => "polygon",
            Self::Circle => "circle",
        }
    }

    pub fn of(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|g| g.name() == name)
    }

    pub fn wire(self) -> Type {
        match self {
            Self::Point => Type::POINT,
            Self::Lseg => Type::LSEG,
            Self::Line => Type::LINE,
            Self::Box => Type::BOX,
            Self::Path => Type::PATH,
            Self::Polygon => Type::POLYGON,
            Self::Circle => Type::CIRCLE,
        }
    }

    pub fn wire_array(self) -> Type {
        match self {
            Self::Point => Type::POINT_ARRAY,
            Self::Lseg => Type::LSEG_ARRAY,
            Self::Line => Type::LINE_ARRAY,
            Self::Box => Type::BOX_ARRAY,
            Self::Path => Type::PATH_ARRAY,
            Self::Polygon => Type::POLYGON_ARRAY,
            Self::Circle => Type::CIRCLE_ARRAY,
        }
    }

    /// The type of a wire type, or of its array's (and whether it is the array).
    pub fn of_wire(ty: &Type) -> Option<(Self, bool)> {
        Self::ALL.into_iter().find_map(|g| {
            (g.wire() == *ty)
                .then_some((g, false))
                .or_else(|| (g.wire_array() == *ty).then_some((g, true)))
        })
    }

    /// pg_type's typdelim: array_in splits and array_out joins a box[]'s elements at `;`, whose
    /// own text has commas.
    pub fn delimiter(self) -> char {
        match self {
            Self::Box => ';',
            _ => ',',
        }
    }
}

/// A point, as geo_ops.c's Point.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Pt {
    pub x: f64,
    pub y: f64,
}

impl Pt {
    pub fn new(x: f64, y: f64) -> Self {
        Self { x, y }
    }
}

/// A value of one of the seven types, its fields as geo_ops.c's structs hold them.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Point(Pt),
    Lseg([Pt; 2]),
    /// Ax + By + C = 0.
    Line {
        a: f64,
        b: f64,
        c: f64,
    },
    /// The high corner, then the low: box_in and box_recv put the larger coordinates first.
    Box {
        high: Pt,
        low: Pt,
    },
    Path {
        closed: bool,
        points: Vec<Pt>,
    },
    Polygon(Vec<Pt>),
    Circle {
        center: Pt,
        radius: f64,
    },
}

impl Value {
    /// The box of two corners in any order, as box_in and box_recv reorder them (float8_lt, NaN
    /// the largest).
    pub fn boxed(a: Pt, b: Pt) -> Self {
        let (mut high, mut low) = (a, b);
        if float8_lt(high.x, low.x) {
            std::mem::swap(&mut high.x, &mut low.x);
        }
        if float8_lt(high.y, low.y) {
            std::mem::swap(&mut high.y, &mut low.y);
        }
        Self::Box { high, low }
    }

    /// The type's output function with `digits` as extra_float_digits: point_out, lseg_out,
    /// line_out, box_out, path_out, poly_out and circle_out.
    pub fn write(&self, digits: i8) -> String {
        let num = |v: f64| ExtraFloatDigits(digits).format_f64(v);
        let mut out = String::new();
        let pair = |out: &mut String, p: &Pt| {
            out.push('(');
            out.push_str(&num(p.x));
            out.push(',');
            out.push_str(&num(p.y));
            out.push(')');
        };
        let points = |out: &mut String, points: &[Pt]| {
            for (i, p) in points.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                pair(out, p);
            }
        };
        match self {
            Self::Point(p) => points(&mut out, std::slice::from_ref(p)),
            Self::Lseg(p) => {
                out.push('[');
                points(&mut out, p);
                out.push(']');
            }
            Self::Line { a, b, c } => {
                out = format!("{{{},{},{}}}", num(*a), num(*b), num(*c));
            }
            Self::Box { high, low } => points(&mut out, &[*high, *low]),
            Self::Path { closed, points: p } => {
                out.push(if *closed { '(' } else { '[' });
                points(&mut out, p);
                out.push(if *closed { ')' } else { ']' });
            }
            Self::Polygon(p) => {
                out.push('(');
                points(&mut out, p);
                out.push(')');
            }
            Self::Circle { center, radius } => {
                out.push('<');
                points(&mut out, std::slice::from_ref(center));
                out.push(',');
                out.push_str(&num(*radius));
                out.push('>');
            }
        }
        out
    }

    /// The text strata holds: the output in the default extra_float_digits, which reads back as
    /// the same value.
    pub fn text(&self) -> String {
        self.write(1)
    }

    /// The type's send function: point_send, lseg_send, line_send, box_send, path_send, poly_send
    /// and circle_send, big-endian float8s.
    pub fn send(&self) -> Vec<u8> {
        let mut out = BytesMut::new();
        let put = |out: &mut BytesMut, p: &Pt| {
            out.put_f64(p.x);
            out.put_f64(p.y);
        };
        match self {
            Self::Point(p) => put(&mut out, p),
            Self::Lseg(p) => p.iter().for_each(|p| put(&mut out, p)),
            Self::Line { a, b, c } => [a, b, c].into_iter().for_each(|v| out.put_f64(*v)),
            Self::Box { high, low } => [high, low].into_iter().for_each(|p| put(&mut out, p)),
            Self::Path { closed, points } => {
                out.put_u8(u8::from(*closed));
                out.put_i32(points.len() as i32);
                points.iter().for_each(|p| put(&mut out, p));
            }
            Self::Polygon(points) => {
                out.put_i32(points.len() as i32);
                points.iter().for_each(|p| put(&mut out, p));
            }
            Self::Circle { center, radius } => {
                put(&mut out, center);
                out.put_f64(*radius);
            }
        }
        out.to_vec()
    }
}

/// float8_lt: NaN sorts above every number.
pub fn float8_lt(a: f64, b: f64) -> bool {
    match (a.is_nan(), b.is_nan()) {
        (false, false) => a < b,
        (false, true) => true,
        _ => false,
    }
}

// ---------------------------------------------------------------------------------------------
// Input

/// isspace in the C locale.
fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
}

/// A reading of the input text: geo_ops.c's char pointer, and the type and text its refusals name.
struct Reader<'a> {
    s: &'a [u8],
    at: usize,
    type_name: &'static str,
    text: &'a str,
}

impl<'a> Reader<'a> {
    fn new(text: &'a str, kind: Geo) -> Self {
        Self {
            s: text.as_bytes(),
            at: 0,
            type_name: kind.name(),
            text,
        }
    }

    fn peek(&self) -> Option<u8> {
        self.s.get(self.at).copied()
    }

    fn peek_at(&self, at: usize) -> Option<u8> {
        self.s.get(at).copied()
    }

    fn skip_spaces(&mut self) {
        while self.peek().is_some_and(is_space) {
            self.at += 1;
        }
    }

    fn invalid(&self) -> Refusal {
        Refusal::new(
            "22P02",
            format!(
                "invalid input syntax for type {}: \"{}\"",
                self.type_name, self.text
            ),
        )
        .literal(self.text)
    }

    /// `*str++ != c`: the byte read past whether or not it matched.
    fn expect(&mut self, c: u8) -> Result<(), Refusal> {
        let got = self.peek();
        self.at += 1;
        match got == Some(c) {
            true => Ok(()),
            false => Err(self.invalid()),
        }
    }

    /// float8in_internal with an end pointer (single_decode): spaces, the number strtod reads
    /// (decimal, or NaN, Infinity or inf, signed), spaces.
    fn number(&mut self) -> Result<f64, Refusal> {
        self.skip_spaces();
        if self.peek().is_none() {
            return Err(self.invalid());
        }
        let start = self.at;
        let rest = &self.s[start..];
        let (value, len) = match strtod(rest) {
            Some(read) => read,
            None => return Err(self.invalid()),
        };
        let number = &self.text[start..start + len];
        let named =
            value.is_nan() || (value.is_infinite() && number.to_ascii_lowercase().contains("inf"));
        if !named && (value.is_infinite() || crate::types::underflows(number, value)) {
            return Err(Refusal::new(
                "22003",
                format!("\"{number}\" is out of range for type double precision"),
            )
            .literal(self.text));
        }
        self.at = start + len;
        self.skip_spaces();
        Ok(value)
    }

    /// pair_decode with an end pointer: `x,y` or `(x,y)`, spaces after the parenthesis.
    fn pair(&mut self) -> Result<Pt, Refusal> {
        self.skip_spaces();
        let delimited = self.peek() == Some(b'(');
        if delimited {
            self.at += 1;
        }
        let x = self.number()?;
        self.expect(b',')?;
        let y = self.number()?;
        if delimited {
            self.expect(b')')?;
            self.skip_spaces();
        }
        Ok(Pt::new(x, y))
    }

    /// path_decode with an end pointer: `npts` pairs, in `[...]` (an open path, where `open` takes
    /// one), in `(...)`, or bare; whether it was open.
    fn path(&mut self, open: bool, npts: usize) -> Result<(Vec<Pt>, bool), Refusal> {
        let mut depth = 0;
        self.skip_spaces();
        let is_open = self.peek() == Some(b'[');
        if is_open {
            if !open {
                return Err(self.invalid());
            }
            depth += 1;
            self.at += 1;
        } else if self.peek() == Some(b'(') {
            let mut cp = self.at + 1;
            while self.peek_at(cp).is_some_and(is_space) {
                cp += 1;
            }
            if self.peek_at(cp) == Some(b'(') {
                depth += 1;
                self.at = cp;
            } else if self.s[self.at + 1..].iter().all(|&b| b != b'(') {
                // strrchr(str, '(') == str: the only parenthesis opens the whole.
                depth += 1;
                self.at = cp;
            }
        }
        let mut points = Vec::with_capacity(npts);
        for _ in 0..npts {
            points.push(self.pair()?);
            if self.peek() == Some(b',') {
                self.at += 1;
            }
        }
        while depth > 0 {
            match self.peek() {
                Some(b')') => {}
                Some(b']') if is_open && depth == 1 => {}
                _ => return Err(self.invalid()),
            }
            depth -= 1;
            self.at += 1;
            self.skip_spaces();
        }
        Ok((points, is_open))
    }

    /// The end of the text, which pair_decode and path_decode without an end pointer require.
    fn end(&self) -> Result<(), Refusal> {
        match self.peek() {
            None => Ok(()),
            Some(_) => Err(self.invalid()),
        }
    }
}

/// strtod over `s` as glibc reads a decimal, hexadecimal or named number: its value and how many
/// bytes it read, or None.
fn strtod(s: &[u8]) -> Option<(f64, usize)> {
    let mut at = 0;
    let negative = match s.first() {
        Some(b'-') => {
            at += 1;
            true
        }
        Some(b'+') => {
            at += 1;
            false
        }
        _ => false,
    };
    let starts = |word: &str| {
        s.len() >= at + word.len() && s[at..at + word.len()].eq_ignore_ascii_case(word.as_bytes())
    };
    let signed = |v: f64| if negative { -v } else { v };
    if let Some((value, len)) = crate::types::hex_float(&s[at..], false) {
        return Some((signed(value), at + len));
    }
    if starts("infinity") {
        return Some((signed(f64::INFINITY), at + 8));
    }
    if starts("inf") {
        return Some((signed(f64::INFINITY), at + 3));
    }
    if starts("nan") {
        let mut end = at + 3;
        // nan(n-char-sequence).
        if s.get(end) == Some(&b'(') {
            let mut i = end + 1;
            while s
                .get(i)
                .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
            {
                i += 1;
            }
            if s.get(i) == Some(&b')') {
                end = i + 1;
            }
        }
        return Some((f64::NAN, end));
    }
    let digits = |at: &mut usize| {
        let start = *at;
        while s.get(*at).is_some_and(u8::is_ascii_digit) {
            *at += 1;
        }
        *at - start
    };
    let mut any = digits(&mut at) > 0;
    if s.get(at) == Some(&b'.') {
        let mut after = at + 1;
        let fraction = digits(&mut after) > 0;
        if any || fraction {
            at = after;
            any = true;
        }
    }
    if !any {
        return None;
    }
    if matches!(s.get(at), Some(b'e' | b'E')) {
        let mut after = at + 1 + usize::from(matches!(s.get(at + 1), Some(b'+' | b'-')));
        if digits(&mut after) > 0 {
            at = after;
        }
    }
    let text = std::str::from_utf8(&s[..at]).ok()?;
    Some((text.parse().ok()?, at))
}

/// pair_count: the points of a path's or polygon's text, half its commas rounded up; None for an
/// even number of commas.
fn pair_count(text: &str) -> Option<usize> {
    let commas = text.bytes().filter(|&b| b == b',').count();
    (commas % 2 == 1).then_some(commas.div_ceil(2))
}

/// The type's input function: point_in, lseg_in, line_in, box_in, path_in, poly_in, circle_in.
pub fn parse(kind: Geo, text: &str) -> Result<Value, Refusal> {
    let mut r = Reader::new(text, kind);
    match kind {
        Geo::Point => {
            let p = r.pair()?;
            r.end()?;
            Ok(Value::Point(p))
        }
        Geo::Lseg => {
            let (p, _) = r.path(true, 2)?;
            r.end()?;
            Ok(Value::Lseg([p[0], p[1]]))
        }
        Geo::Box => {
            let (p, _) = r.path(false, 2)?;
            r.end()?;
            Ok(Value::boxed(p[0], p[1]))
        }
        Geo::Line => line_in(&mut r),
        Geo::Circle => circle_in(&mut r),
        Geo::Path => {
            let npts = pair_count(text)
                .filter(|&n| n > 0)
                .ok_or_else(|| r.invalid())?;
            r.skip_spaces();
            // A single leading parenthesis, the only one (strrchr), encloses the whole path.
            let depth = r.peek() == Some(b'(') && text[r.at + 1..].bytes().all(|b| b != b'(');
            if depth {
                r.at += 1;
            }
            let (points, open) = r.path(true, npts)?;
            if depth {
                r.expect(b')')?;
                r.skip_spaces();
            }
            r.end()?;
            Ok(Value::Path {
                closed: !open,
                points,
            })
        }
        Geo::Polygon => {
            let npts = pair_count(text)
                .filter(|&n| n > 0)
                .ok_or_else(|| r.invalid())?;
            let (points, _) = r.path(false, npts)?;
            r.end()?;
            Ok(Value::Polygon(points))
        }
    }
}

/// line_in: `{A,B,C}` (A and B not both zero), or two distinct points of the line, as an lseg is
/// written.
fn line_in(r: &mut Reader<'_>) -> Result<Value, Refusal> {
    r.skip_spaces();
    let refused = |message: &str| Refusal::new("22P02", message.to_owned()).literal(r.text);
    if r.peek() == Some(b'{') {
        r.at += 1;
        let a = r.number()?;
        r.expect(b',')?;
        let b = r.number()?;
        r.expect(b',')?;
        let c = r.number()?;
        r.expect(b'}')?;
        r.skip_spaces();
        r.end()?;
        if fp_zero(a) && fp_zero(b) {
            return Err(refused(
                "invalid line specification: A and B cannot both be zero",
            ));
        }
        return Ok(Value::Line { a, b, c });
    }
    let (p, _) = r.path(true, 2)?;
    r.end()?;
    if point_eq_point(p[0], p[1]) {
        return Err(refused(
            "invalid line specification: must be two distinct points",
        ));
    }
    let (a, b, c) = line_construct(p[0], point_sl(p[0], p[1])?)?;
    Ok(Value::Line { a, b, c })
}

/// circle_in: `<(x,y),r>`, `((x,y),r)`, `(x,y),r` or `x,y,r`; a radius not below zero (NaN
/// taken).
fn circle_in(r: &mut Reader<'_>) -> Result<Value, Refusal> {
    let mut depth = 0;
    r.skip_spaces();
    if r.peek() == Some(b'<') {
        depth += 1;
        r.at += 1;
    } else if r.peek() == Some(b'(') {
        let mut cp = r.at + 1;
        while r.peek_at(cp).is_some_and(is_space) {
            cp += 1;
        }
        if r.peek_at(cp) == Some(b'(') {
            depth += 1;
            r.at = cp;
        }
    }
    let center = r.pair()?;
    if r.peek() == Some(b',') {
        r.at += 1;
    }
    let radius = r.number()?;
    if radius < 0.0 {
        return Err(r.invalid());
    }
    while depth > 0 {
        match r.peek() {
            Some(b')') => {}
            Some(b'>') if depth == 1 => {}
            _ => return Err(r.invalid()),
        }
        depth -= 1;
        r.at += 1;
        r.skip_spaces();
    }
    r.end()?;
    Ok(Value::Circle { center, radius })
}

/// The text strata holds of an input text: the input function's value written back.
pub fn canonical(kind: Geo, text: &str) -> Result<String, Refusal> {
    parse(kind, text).map(|v| v.text())
}

/// The output of a value strata holds, with `digits` as extra_float_digits: the text itself in
/// the default and above (Postgres writes the shortest digits for any positive setting).
pub fn output(kind: Geo, text: &str, digits: i8) -> String {
    if digits >= 1 {
        return text.to_owned();
    }
    match parse(kind, text) {
        Ok(value) => value.write(digits),
        Err(_) => text.to_owned(),
    }
}

/// The send function's bytes of a value strata holds.
pub fn bytes(kind: Geo, text: &str) -> Result<Vec<u8>, Refusal> {
    parse(kind, text).map(|v| v.send())
}

/// `bytes` of one type, as the binary encoders take a function of the text alone.
pub fn encoder(kind: Geo) -> fn(&str) -> Result<Vec<u8>, Refusal> {
    match kind {
        Geo::Point => |t| bytes(Geo::Point, t),
        Geo::Lseg => |t| bytes(Geo::Lseg, t),
        Geo::Line => |t| bytes(Geo::Line, t),
        Geo::Box => |t| bytes(Geo::Box, t),
        Geo::Path => |t| bytes(Geo::Path, t),
        Geo::Polygon => |t| bytes(Geo::Polygon, t),
        Geo::Circle => |t| bytes(Geo::Circle, t),
    }
}

// ---------------------------------------------------------------------------------------------
// Binary input

/// The type's receive function over `raw`, as its text: point_recv, lseg_recv, line_recv,
/// box_recv, path_recv, poly_recv and circle_recv. Too few bytes are pq_getmsg*'s 08P01; bytes
/// left over are 22P03 `incorrect binary data format`, which the callers word as theirs.
pub fn recv(kind: Geo, mut raw: &[u8]) -> Result<Value, Refusal> {
    let short = || Refusal::new("08P01", "insufficient data left in message");
    let bad = |message: String| Refusal::new("22P03", message);
    let float = |raw: &mut &[u8]| match raw.len() >= 8 {
        true => Ok(raw.get_f64()),
        false => Err(short()),
    };
    let point = |raw: &mut &[u8]| Ok::<_, Refusal>(Pt::new(float(raw)?, float(raw)?));
    let points = |raw: &mut &[u8], what: &str| {
        if raw.len() < 4 {
            return Err(short());
        }
        let npts = raw.get_i32();
        // (INT_MAX - offsetof(PATH, p)) / sizeof(Point), offsetof being 16 for both.
        if npts <= 0 || npts >= (i32::MAX - 16) / 16 {
            return Err(bad(format!(
                "invalid number of points in external \"{what}\" value"
            )));
        }
        (0..npts).map(|_| point(raw)).collect::<Result<Vec<_>, _>>()
    };
    let value = match kind {
        Geo::Point => Value::Point(point(&mut raw)?),
        Geo::Lseg => Value::Lseg([point(&mut raw)?, point(&mut raw)?]),
        Geo::Box => {
            let high = point(&mut raw)?;
            Value::boxed(high, point(&mut raw)?)
        }
        Geo::Line => {
            let (a, b, c) = (float(&mut raw)?, float(&mut raw)?, float(&mut raw)?);
            if fp_zero(a) && fp_zero(b) {
                return Err(bad(
                    "invalid line specification: A and B cannot both be zero".to_owned(),
                ));
            }
            Value::Line { a, b, c }
        }
        Geo::Path => {
            let Some((&closed, rest)) = raw.split_first() else {
                return Err(Refusal::new("08P01", "no data left in message"));
            };
            raw = rest;
            Value::Path {
                closed: closed != 0,
                points: points(&mut raw, "path")?,
            }
        }
        Geo::Polygon => Value::Polygon(points(&mut raw, "polygon")?),
        Geo::Circle => {
            let center = point(&mut raw)?;
            let radius = float(&mut raw)?;
            if radius < 0.0 {
                return Err(bad("invalid radius in external \"circle\" value".to_owned()));
            }
            Value::Circle { center, radius }
        }
    };
    if !raw.is_empty() {
        return Err(bad("incorrect binary data format".to_owned()));
    }
    Ok(value)
}

/// A value of the leaves' rows as the text strata holds.
#[derive(Debug)]
pub struct GeoText(pub String);

impl<'a> FromSql<'a> for GeoText {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, BoxError> {
        let (kind, _) = Geo::of_wire(ty).ok_or("not a geometric type")?;
        Ok(Self(recv(kind, raw)?.text()))
    }

    fn accepts(ty: &Type) -> bool {
        Geo::of_wire(ty).is_some_and(|(_, array)| !array)
    }
}

/// A value's text in its send function's form, for the leaves. Read as the input function reads
/// it, as MacCell is: an array's elements reach the leaves as the statement wrote them.
#[derive(Debug)]
pub struct GeoCell<'a>(pub &'a str);

impl ToSql for GeoCell<'_> {
    fn to_sql(&self, ty: &Type, out: &mut BytesMut) -> Result<IsNull, BoxError> {
        let (kind, _) = Geo::of_wire(ty).ok_or("not a geometric type")?;
        out.put_slice(&bytes(kind, self.0)?);
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        Geo::of_wire(ty).is_some_and(|(_, array)| !array)
    }

    tokio_postgres::types::to_sql_checked!();
}

// ---------------------------------------------------------------------------------------------
// Input and output functions, and arrays

impl Geo {
    /// `strata_point_in` and the others: the input function a cast of text makes.
    pub fn input_name(self) -> &'static str {
        match self {
            Self::Point => "strata_point_in",
            Self::Lseg => "strata_lseg_in",
            Self::Line => "strata_line_in",
            Self::Box => "strata_box_in",
            Self::Path => "strata_path_in",
            Self::Polygon => "strata_polygon_in",
            Self::Circle => "strata_circle_in",
        }
    }

    /// `strata_point_out` and the others: the output function a cast to text makes.
    pub fn output_name(self) -> &'static str {
        match self {
            Self::Point => "strata_point_out",
            Self::Lseg => "strata_lseg_out",
            Self::Line => "strata_line_out",
            Self::Box => "strata_box_out",
            Self::Path => "strata_path_out",
            Self::Polygon => "strata_polygon_out",
            Self::Circle => "strata_circle_out",
        }
    }

    /// The type whose input function `name` is.
    pub fn of_input(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|g| g.input_name() == name)
    }

    /// A field of this type, marked so.
    pub fn field(self, name: &str) -> Field {
        crate::pgtypes::mark(
            Field::new(name, DataType::Utf8, true),
            crate::types::PgType::Geo(self),
        )
    }
}

/// The input and output functions of the seven types: text to the type (its input function, a
/// refusal at the literal), and the type to text in the session's extra_float_digits.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Io {
    kind: Geo,
    output: bool,
    signature: Signature,
}

fn io(kind: Geo, output: bool) -> ScalarUDF {
    ScalarUDF::new_from_impl(Io {
        kind,
        output,
        signature: Signature::any(1, Volatility::Immutable),
    })
}

/// `kind`'s input function of `text`.
pub fn input(kind: Geo, text: Expr) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(io(kind, false)),
        vec![text],
    ))
}

/// `kind`'s output function of `value`.
pub fn output_of(kind: Geo, value: Expr) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(io(kind, true)),
        vec![value],
    ))
}

/// The session's extra_float_digits of a statement's config.
pub fn digits(config: &ConfigOptions) -> i8 {
    crate::settings::styles(config).extra_float_digits
}

impl ScalarUDFImpl for Io {
    fn name(&self) -> &str {
        match self.output {
            true => self.kind.output_name(),
            false => self.kind.input_name(),
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(Arc::new(match self.output {
            true => Field::new(self.name(), DataType::Utf8, true),
            false => self.kind.field(self.name()),
        }))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = cast(&args.args[0].to_array(args.number_rows)?, &DataType::Utf8)?;
        let digits = digits(&args.config_options);
        let texts = (input.as_string::<i32>().iter())
            .map(|v| {
                v.map(|t| match self.output {
                    true => Ok(output(self.kind, t, digits)),
                    false => canonical(self.kind, t),
                })
                .transpose()
            })
            .collect::<Result<StringArray, Refusal>>()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&texts, 0)?),
            false => ColumnarValue::Array(Arc::new(texts)),
        })
    }
}

/// Registers the input and output functions.
pub fn install(ctx: &SessionContext) {
    for kind in Geo::ALL {
        ctx.register_udf(io(kind, false));
        ctx.register_udf(io(kind, true));
    }
}

/// `array`, the values of `kind` strata holds or lists of them of any dimensions, with each
/// value's output in `digits` in its place.
pub fn outputs(array: &ArrayRef, kind: Geo, digits: i8) -> DfResult<ArrayRef> {
    crate::multidim::map_elements(array, &|values| {
        let values = cast(values, &DataType::Utf8)?;
        let texts: StringArray = (values.as_string::<i32>().iter())
            .map(|v| v.map(|t| output(kind, t, digits)))
            .collect();
        Ok(Arc::new(texts))
    })
}

/// array_out of each array of `list`, arrays of `kind` of any dimensions: each element's output
/// in `digits`, quoted where array_out quotes it, joined at the type's delimiter (a box[]'s `;`).
pub fn array_texts(list: &ArrayRef, kind: Geo, digits: i8) -> DfResult<StringArray> {
    fn write(values: &ArrayRef, kind: Geo, digits: i8, out: &mut String) {
        out.push('{');
        let delimiter = kind.delimiter();
        for i in 0..values.len() {
            if i > 0 {
                out.push(delimiter);
            }
            if values.is_null(i) {
                out.push_str("NULL");
            } else if let Some(inner) = values.as_list_opt::<i32>() {
                write(&inner.value(i), kind, digits, out);
            } else {
                let text = output(kind, values.as_string::<i32>().value(i), digits);
                let quoted = text.chars().any(|c| {
                    matches!(c, '"' | '\\' | '{' | '}') || c == delimiter || is_space(c as u8)
                });
                match quoted {
                    true => {
                        out.push('"');
                        out.push_str(&text);
                        out.push('"');
                    }
                    false => out.push_str(&text),
                }
            }
        }
        out.push('}');
    }
    let list = list.as_list::<i32>();
    let mut texts = StringBuilder::with_capacity(list.len(), list.len() * 16);
    for row in 0..list.len() {
        if list.is_null(row) {
            texts.append_null();
            continue;
        }
        let mut text = String::new();
        let values = list.value(row);
        let values = match values.data_type() {
            DataType::List(_) => values,
            _ => cast(&values, &DataType::Utf8)?,
        };
        write(&values, kind, digits, &mut text);
        texts.append_value(text);
    }
    Ok(texts.finish())
}

// ---------------------------------------------------------------------------------------------
// geo_decls.h's fuzzy comparisons and the float arithmetic of float.h

/// geo_decls.h's EPSILON, which every fuzzy comparison allows.
pub const EPSILON: f64 = 1.0e-06;

pub fn fp_zero(a: f64) -> bool {
    a.abs() <= EPSILON
}

pub fn fp_eq(a: f64, b: f64) -> bool {
    a == b || (a - b).abs() <= EPSILON
}

/// float8_eq: NaN equals NaN.
pub fn float8_eq(a: f64, b: f64) -> bool {
    (a.is_nan() && b.is_nan()) || a == b
}

/// point_eq_point: both coordinates fuzzily equal; with a NaN anywhere, exactly (float8_eq).
pub fn point_eq_point(a: Pt, b: Pt) -> bool {
    if [a.x, a.y, b.x, b.y].iter().any(|v| v.is_nan()) {
        return float8_eq(a.x, b.x) && float8_eq(a.y, b.y);
    }
    fp_eq(a.x, b.x) && fp_eq(a.y, b.y)
}

fn overflow() -> Refusal {
    Refusal::new("22003", "value out of range: overflow")
}

fn underflow() -> Refusal {
    Refusal::new("22003", "value out of range: underflow")
}

/// float8_mi: an infinite difference of finite operands overflows.
pub fn float8_mi(a: f64, b: f64) -> Result<f64, Refusal> {
    let r = a - b;
    match r.is_infinite() && !a.is_infinite() && !b.is_infinite() {
        true => Err(overflow()),
        false => Ok(r),
    }
}

/// float8_mul: an infinite product of finite operands overflows, a zero of non-zero ones
/// underflows.
pub fn float8_mul(a: f64, b: f64) -> Result<f64, Refusal> {
    let r = a * b;
    if r.is_infinite() && !a.is_infinite() && !b.is_infinite() {
        return Err(overflow());
    }
    if r == 0.0 && a != 0.0 && b != 0.0 {
        return Err(underflow());
    }
    Ok(r)
}

/// float8_div: by zero (of a number) refused, an infinite quotient of a finite dividend
/// overflows, a zero of a non-zero dividend by a finite divisor underflows.
pub fn float8_div(a: f64, b: f64) -> Result<f64, Refusal> {
    if b == 0.0 && !a.is_nan() {
        return Err(Refusal::new("22012", "division by zero"));
    }
    let r = a / b;
    if r.is_infinite() && !a.is_infinite() {
        return Err(overflow());
    }
    if r == 0.0 && a != 0.0 && !b.is_infinite() {
        return Err(underflow());
    }
    Ok(r)
}

/// point_sl: the slope from `a` to `b`, infinite where they are fuzzily one above the other.
pub fn point_sl(a: Pt, b: Pt) -> Result<f64, Refusal> {
    if fp_eq(a.x, b.x) {
        return Ok(f64::INFINITY);
    }
    if fp_eq(a.y, b.y) {
        return Ok(0.0);
    }
    float8_div(float8_mi(a.y, b.y)?, float8_mi(a.x, b.x)?)
}

/// line_construct: the line through `p` of slope `m`.
pub fn line_construct(p: Pt, m: f64) -> Result<(f64, f64, f64), Refusal> {
    if m.is_infinite() {
        return Ok((-1.0, 0.0, p.x));
    }
    if m == 0.0 {
        return Ok((0.0, -1.0, p.y));
    }
    let c = float8_mi(p.y, float8_mul(m, p.x)?)?;
    // On some platforms the expression tends to produce -0, which Postgres makes 0.
    Ok((m, -1.0, if c == 0.0 { 0.0 } else { c }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn out(kind: Geo, text: &str) -> String {
        match canonical(kind, text) {
            Ok(text) => text,
            Err(e) => format!("{} {e}", e.code),
        }
    }

    #[test]
    fn input_is_read_as_geo_ops_reads_it() {
        assert_eq!(out(Geo::Point, " ( 1 , 2 ) "), "(1,2)");
        assert_eq!(out(Geo::Point, "1e3,-2.5e-3"), "(1000,-0.0025)");
        assert_eq!(out(Geo::Point, "(NaN,Infinity)"), "(NaN,Infinity)");
        assert_eq!(out(Geo::Point, "(-inf,-0)"), "(-Infinity,-0)");
        assert_eq!(out(Geo::Point, "(1e15,1e-5)"), "(1e+15,1e-05)");
        assert!(out(Geo::Point, "(1,2").starts_with("22P02"));
        assert!(out(Geo::Point, "(1,2))").starts_with("22P02"));
        assert!(out(Geo::Point, "").starts_with("22P02"));
        assert!(out(Geo::Point, "(1e400,2)").starts_with("22003"));
        assert_eq!(out(Geo::Lseg, "((1,2),(3,4))"), "[(1,2),(3,4)]");
        assert_eq!(out(Geo::Box, "(1,4),(3,2)"), "(3,4),(1,2)");
        assert!(out(Geo::Box, "[(1,2),(3,4)]").starts_with("22P02"));
        assert_eq!(out(Geo::Line, "[(1,2),(3,4)]"), "{1,-1,1}");
        assert_eq!(out(Geo::Line, "[(1,2),(1,4)]"), "{-1,0,1}");
        assert_eq!(out(Geo::Line, "[(1,2),(3,2)]"), "{0,-1,2}");
        assert_eq!(out(Geo::Circle, " < ( 1 , 2 ) , 3 > "), "<(1,2),3>");
        assert_eq!(out(Geo::Circle, "1,2,3"), "<(1,2),3>");
        assert!(out(Geo::Circle, "<(1,2),-3>").starts_with("22P02"));
        assert_eq!(out(Geo::Path, "(1,2),(3,4)"), "((1,2),(3,4))");
        assert_eq!(out(Geo::Path, "[(1,2),(3,4)]"), "[(1,2),(3,4)]");
        assert_eq!(out(Geo::Path, "(1,2)"), "((1,2))");
        assert_eq!(out(Geo::Path, "[(1,2)]"), "[(1,2)]");
        assert!(out(Geo::Path, "[]").starts_with("22P02"));
        assert!(out(Geo::Path, "((1,2),(3,4)),(5,6)").starts_with("22P02"));
        assert_eq!(out(Geo::Polygon, "1,2,3,4"), "((1,2),(3,4))");
        assert!(out(Geo::Polygon, "[(1,2),(3,4)]").starts_with("22P02"));
    }

    #[test]
    fn values_go_through_their_binary_forms() {
        for (kind, text) in [
            (Geo::Point, "(1,2)"),
            (Geo::Lseg, "[(1,2),(3,4)]"),
            (Geo::Line, "{1,2,3}"),
            (Geo::Box, "(3,4),(1,2)"),
            (Geo::Path, "[(1,2),(3,4)]"),
            (Geo::Path, "((1,2),(3,4))"),
            (Geo::Polygon, "((1,2),(3,4),(5,6))"),
            (Geo::Circle, "<(1,2),3>"),
        ] {
            let raw = bytes(kind, text).unwrap();
            assert_eq!(recv(kind, &raw).unwrap().text(), text);
        }
        assert_eq!(recv(Geo::Point, &[0; 15]).unwrap_err().code, "08P01");
        assert_eq!(recv(Geo::Point, &[0; 17]).unwrap_err().code, "22P03");
    }

    #[test]
    fn fewer_digits_are_written_as_printf_writes_them() {
        assert_eq!(
            output(Geo::Point, "(0.1,0.30000000000000004)", 0),
            "(0.1,0.3)"
        );
        assert_eq!(
            output(Geo::Circle, "<(1.23456789012345,2),3.3333333333333>", -3),
            "<(1.23456789012,2),3.33333333333>"
        );
    }
}
