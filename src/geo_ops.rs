//! geo_ops.c's operators and functions of the geometric types, ported function by function: the
//! fuzzy comparisons (EPSILON), float.h's checked arithmetic and the order of each computation
//! are Postgres's, so results match to the last bit. Every one is a function of pg_proc's name
//! (`point_add`, `box_area`), which Postgres also lets SQL call; the SQL names (`area`, `center`)
//! choose among them by their arguments' types once procs.rs has resolved the call, and the
//! operators are resolved here (`Operators`) as Postgres's oper_select_candidate does among the
//! geometric ones.

use std::f64::consts::PI;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanBuilder, Float64Builder, Int32Builder, StringBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type, Int32Type, Int64Type};
use datafusion::common::{DFSchema, DataFusionError, Result as DfResult, ScalarValue};
use datafusion::logical_expr::expr::{Cast, ScalarFunction};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::prelude::SessionContext;

use crate::geo::{
    Geo, Pt, Value, float8_div, float8_eq, float8_lt, float8_mi, float8_mul, fp_eq, fp_zero,
    line_construct, point_eq_point, point_sl,
};
use crate::server::Refusal;

type R<T> = Result<T, Refusal>;

// ---------------------------------------------------------------------------------------------
// float.h and geo_decls.h

fn float8_pl(a: f64, b: f64) -> R<f64> {
    let r = a + b;
    match r.is_infinite() && !a.is_infinite() && !b.is_infinite() {
        true => Err(Refusal::new("22003", "value out of range: overflow")),
        false => Ok(r),
    }
}

/// float8_gt: NaN above every number.
fn float8_gt(a: f64, b: f64) -> bool {
    !b.is_nan() && (a.is_nan() || a > b)
}

fn float8_min(a: f64, b: f64) -> f64 {
    if float8_lt(a, b) { a } else { b }
}

fn float8_max(a: f64, b: f64) -> f64 {
    if float8_gt(a, b) { a } else { b }
}

fn fp_ne(a: f64, b: f64) -> bool {
    a != b && (a - b).abs() > crate::geo::EPSILON
}

fn fp_lt(a: f64, b: f64) -> bool {
    a + crate::geo::EPSILON < b
}

fn fp_le(a: f64, b: f64) -> bool {
    a <= b + crate::geo::EPSILON
}

fn fp_gt(a: f64, b: f64) -> bool {
    a > b + crate::geo::EPSILON
}

fn fp_ge(a: f64, b: f64) -> bool {
    a + crate::geo::EPSILON >= b
}

/// pg_hypot: x factored out of the square root, so only a result out of range overflows.
fn pg_hypot(x: f64, y: f64) -> R<f64> {
    if x.is_infinite() || y.is_infinite() {
        return Ok(f64::INFINITY);
    }
    if x.is_nan() || y.is_nan() {
        return Ok(f64::NAN);
    }
    let (mut x, mut y) = (x.abs(), y.abs());
    if x < y {
        std::mem::swap(&mut x, &mut y);
    }
    if y == 0.0 {
        return Ok(x);
    }
    let yx = y / x;
    // `1.0 + yx * yx` as one fused multiply-add, as gcc contracts it on aarch64: meta's
    // Postgres 17 (aarch64) gives `box '(10,10),(5,6)' <-> point '(0,0)'` 7.810249675906654,
    // the source's two roundings 7.810249675906656.
    let r = x * yx.mul_add(yx, 1.0).sqrt();
    if r.is_infinite() {
        return Err(Refusal::new("22003", "value out of range: overflow"));
    }
    if r == 0.0 {
        return Err(Refusal::new("22003", "value out of range: underflow"));
    }
    Ok(r)
}

// ---------------------------------------------------------------------------------------------
// The types' parts

#[derive(Clone, Copy, Debug)]
struct Line {
    a: f64,
    b: f64,
    c: f64,
}

#[derive(Clone, Copy, Debug)]
struct Lseg([Pt; 2]);

#[derive(Clone, Copy, Debug)]
struct Bx {
    high: Pt,
    low: Pt,
}

#[derive(Clone, Copy, Debug)]
struct Circle {
    center: Pt,
    radius: f64,
}

struct Path<'a> {
    closed: bool,
    p: &'a [Pt],
}

fn line_of(m: (f64, f64, f64)) -> Line {
    Line {
        a: m.0,
        b: m.1,
        c: m.2,
    }
}

// ---------------------------------------------------------------------------------------------
// Points

fn point_dt(a: Pt, b: Pt) -> R<f64> {
    pg_hypot(float8_mi(a.x, b.x)?, float8_mi(a.y, b.y)?)
}

/// point_invsl: 0 where the points are fuzzily one above the other, infinite where beside.
fn point_invsl(a: Pt, b: Pt) -> R<f64> {
    if fp_eq(a.x, b.x) {
        return Ok(0.0);
    }
    if fp_eq(a.y, b.y) {
        return Ok(f64::INFINITY);
    }
    float8_div(float8_mi(a.x, b.x)?, float8_mi(b.y, a.y)?)
}

fn point_add_point(a: Pt, b: Pt) -> R<Pt> {
    Ok(Pt::new(float8_pl(a.x, b.x)?, float8_pl(a.y, b.y)?))
}

fn point_sub_point(a: Pt, b: Pt) -> R<Pt> {
    Ok(Pt::new(float8_mi(a.x, b.x)?, float8_mi(a.y, b.y)?))
}

fn point_mul_point(a: Pt, b: Pt) -> R<Pt> {
    Ok(Pt::new(
        float8_mi(float8_mul(a.x, b.x)?, float8_mul(a.y, b.y)?)?,
        float8_pl(float8_mul(a.x, b.y)?, float8_mul(a.y, b.x)?)?,
    ))
}

fn point_div_point(a: Pt, b: Pt) -> R<Pt> {
    let div = float8_pl(float8_mul(b.x, b.x)?, float8_mul(b.y, b.y)?)?;
    Ok(Pt::new(
        float8_div(
            float8_pl(float8_mul(a.x, b.x)?, float8_mul(a.y, b.y)?)?,
            div,
        )?,
        float8_div(
            float8_mi(float8_mul(a.y, b.x)?, float8_mul(a.x, b.y)?)?,
            div,
        )?,
    ))
}

// ---------------------------------------------------------------------------------------------
// Lines

fn line_sl(l: Line) -> R<f64> {
    if fp_zero(l.a) {
        return Ok(0.0);
    }
    if fp_zero(l.b) {
        return Ok(f64::INFINITY);
    }
    float8_div(l.a, -l.b)
}

fn line_invsl(l: Line) -> R<f64> {
    if fp_zero(l.a) {
        return Ok(f64::INFINITY);
    }
    if fp_zero(l.b) {
        return Ok(0.0);
    }
    float8_div(l.b, l.a)
}

/// line_interpt_line: the point where the lines cross, None where they are parallel (or the
/// same line).
fn line_interpt_line(l1: Line, l2: Line) -> R<Option<Pt>> {
    let (mut x, mut y);
    if !fp_zero(l1.b) {
        if fp_eq(l2.a, float8_mul(l1.a, float8_div(l2.b, l1.b)?)?) {
            return Ok(None);
        }
        x = float8_div(
            float8_mi(float8_mul(l1.b, l2.c)?, float8_mul(l2.b, l1.c)?)?,
            float8_mi(float8_mul(l1.a, l2.b)?, float8_mul(l2.a, l1.b)?)?,
        )?;
        y = float8_div(-float8_pl(float8_mul(l1.a, x)?, l1.c)?, l1.b)?;
    } else if !fp_zero(l2.b) {
        if fp_eq(l1.a, float8_mul(l2.a, float8_div(l1.b, l2.b)?)?) {
            return Ok(None);
        }
        x = float8_div(
            float8_mi(float8_mul(l2.b, l1.c)?, float8_mul(l1.b, l2.c)?)?,
            float8_mi(float8_mul(l2.a, l1.b)?, float8_mul(l1.a, l2.b)?)?,
        )?;
        y = float8_div(-float8_pl(float8_mul(l2.a, x)?, l2.c)?, l2.b)?;
    } else {
        return Ok(None);
    }
    // -0 made 0, as geo_ops.c does on the platforms that produce it.
    if x == 0.0 {
        x = 0.0;
    }
    if y == 0.0 {
        y = 0.0;
    }
    Ok(Some(Pt::new(x, y)))
}

fn line_contain_point(l: Line, p: Pt) -> R<bool> {
    Ok(fp_zero(float8_pl(
        float8_pl(float8_mul(l.a, p.x)?, float8_mul(l.b, p.y)?)?,
        l.c,
    )?))
}

/// line_closept_point: the foot of the perpendicular from `p` and its distance; NaN and `p`
/// where none is found.
fn line_closept_point(l: Line, p: Pt) -> R<(f64, Pt)> {
    let tmp = line_of(line_construct(p, line_invsl(l)?)?);
    match line_interpt_line(tmp, l)? {
        None => Ok((f64::NAN, p)),
        Some(close) => Ok((point_dt(close, p)?, close)),
    }
}

fn line_eq(l1: Line, l2: Line) -> R<bool> {
    if [l1.a, l1.b, l1.c, l2.a, l2.b, l2.c]
        .iter()
        .any(|v| v.is_nan())
    {
        return Ok(float8_eq(l1.a, l2.a) && float8_eq(l1.b, l2.b) && float8_eq(l1.c, l2.c));
    }
    let ratio = if !fp_zero(l2.a) {
        float8_div(l1.a, l2.a)?
    } else if !fp_zero(l2.b) {
        float8_div(l1.b, l2.b)?
    } else if !fp_zero(l2.c) {
        float8_div(l1.c, l2.c)?
    } else {
        1.0
    };
    Ok(fp_eq(l1.a, float8_mul(ratio, l2.a)?)
        && fp_eq(l1.b, float8_mul(ratio, l2.b)?)
        && fp_eq(l1.c, float8_mul(ratio, l2.c)?))
}

fn line_perp(l1: Line, l2: Line) -> R<bool> {
    if fp_zero(l1.a) {
        return Ok(fp_zero(l2.b));
    }
    if fp_zero(l2.a) {
        return Ok(fp_zero(l1.b));
    }
    if fp_zero(l1.b) {
        return Ok(fp_zero(l2.a));
    }
    if fp_zero(l2.b) {
        return Ok(fp_zero(l1.a));
    }
    Ok(fp_eq(
        float8_div(float8_mul(l1.a, l2.a)?, float8_mul(l1.b, l2.b)?)?,
        -1.0,
    ))
}

fn line_distance(l1: Line, l2: Line) -> R<f64> {
    if line_interpt_line(l1, l2)?.is_some() {
        return Ok(0.0);
    }
    let usable = |v: f64| !fp_zero(v) && !v.is_nan();
    let ratio = if usable(l1.a) && usable(l2.a) {
        float8_div(l1.a, l2.a)?
    } else if usable(l1.b) && usable(l2.b) {
        float8_div(l1.b, l2.b)?
    } else {
        1.0
    };
    float8_div(
        float8_mi(l1.c, float8_mul(ratio, l2.c)?)?.abs(),
        pg_hypot(l1.a, l1.b)?,
    )
}

// ---------------------------------------------------------------------------------------------
// Segments

fn lseg_sl(s: Lseg) -> R<f64> {
    point_sl(s.0[0], s.0[1])
}

fn lseg_invsl(s: Lseg) -> R<f64> {
    point_invsl(s.0[0], s.0[1])
}

/// lseg_contain_point: by the triangle inequality, its sum unchecked as geo_ops.c's is.
fn lseg_contain_point(s: Lseg, p: Pt) -> R<bool> {
    Ok(fp_eq(
        point_dt(p, s.0[0])? + point_dt(p, s.0[1])?,
        point_dt(s.0[0], s.0[1])?,
    ))
}

/// lseg_interpt_line: where the segment meets the line, an endpoint where it is one.
fn lseg_interpt_line(s: Lseg, l: Line) -> R<Option<Pt>> {
    let tmp = line_of(line_construct(s.0[0], lseg_sl(s)?)?);
    let Some(interpt) = line_interpt_line(tmp, l)? else {
        return Ok(None);
    };
    if !lseg_contain_point(s, interpt)? {
        return Ok(None);
    }
    Ok(Some(if point_eq_point(s.0[0], interpt) {
        s.0[0]
    } else if point_eq_point(s.0[1], interpt) {
        s.0[1]
    } else {
        interpt
    }))
}

fn lseg_interpt_lseg(l1: Lseg, l2: Lseg) -> R<Option<Pt>> {
    let tmp = line_of(line_construct(l2.0[0], lseg_sl(l2)?)?);
    let Some(interpt) = lseg_interpt_line(l1, tmp)? else {
        return Ok(None);
    };
    match lseg_contain_point(l2, interpt)? {
        true => Ok(Some(interpt)),
        false => Ok(None),
    }
}

fn lseg_closept_line(s: Lseg, l: Line) -> R<(f64, Pt)> {
    if let Some(p) = lseg_interpt_line(s, l)? {
        return Ok((0.0, p));
    }
    let d1 = line_closept_point(l, s.0[0])?.0;
    let d2 = line_closept_point(l, s.0[1])?.0;
    match d1 < d2 {
        true => Ok((d1, s.0[0])),
        false => Ok((d2, s.0[1])),
    }
}

fn lseg_closept_point(s: Lseg, p: Pt) -> R<(f64, Pt)> {
    let tmp = line_of(line_construct(p, point_invsl(s.0[0], s.0[1])?)?);
    let (_, close) = lseg_closept_line(s, tmp)?;
    Ok((point_dt(close, p)?, close))
}

fn lseg_closept_lseg(on: Lseg, to: Lseg) -> R<(f64, Pt)> {
    if let Some(p) = lseg_interpt_lseg(on, to)? {
        return Ok((0.0, p));
    }
    let (mut dist, mut result) = lseg_closept_point(on, to.0[0])?;
    let (d, point) = lseg_closept_point(on, to.0[1])?;
    if float8_lt(d, dist) {
        (dist, result) = (d, point);
    }
    for end in on.0 {
        let d = lseg_closept_point(to, end)?.0;
        if float8_lt(d, dist) {
            (dist, result) = (d, end);
        }
    }
    Ok((dist, result))
}

fn lseg_center(s: Lseg) -> R<Pt> {
    Ok(Pt::new(
        float8_div(float8_pl(s.0[0].x, s.0[1].x)?, 2.0)?,
        float8_div(float8_pl(s.0[0].y, s.0[1].y)?, 2.0)?,
    ))
}

// ---------------------------------------------------------------------------------------------
// Boxes

/// box_construct: the corners of two points, NaN the larger (float8_gt).
fn box_construct(a: Pt, b: Pt) -> Bx {
    let (hx, lx) = if float8_gt(a.x, b.x) {
        (a.x, b.x)
    } else {
        (b.x, a.x)
    };
    let (hy, ly) = if float8_gt(a.y, b.y) {
        (a.y, b.y)
    } else {
        (b.y, a.y)
    };
    Bx {
        high: Pt::new(hx, hy),
        low: Pt::new(lx, ly),
    }
}

fn box_ov(a: Bx, b: Bx) -> bool {
    fp_le(a.low.x, b.high.x)
        && fp_le(b.low.x, a.high.x)
        && fp_le(a.low.y, b.high.y)
        && fp_le(b.low.y, a.high.y)
}

fn box_contain_box(a: Bx, b: Bx) -> bool {
    fp_ge(a.high.x, b.high.x)
        && fp_le(a.low.x, b.low.x)
        && fp_ge(a.high.y, b.high.y)
        && fp_le(a.low.y, b.low.y)
}

fn box_wd(b: Bx) -> R<f64> {
    float8_mi(b.high.x, b.low.x)
}

fn box_ht(b: Bx) -> R<f64> {
    float8_mi(b.high.y, b.low.y)
}

fn box_ar(b: Bx) -> R<f64> {
    float8_mul(box_wd(b)?, box_ht(b)?)
}

fn box_cn(b: Bx) -> R<Pt> {
    Ok(Pt::new(
        float8_div(float8_pl(b.high.x, b.low.x)?, 2.0)?,
        float8_div(float8_pl(b.high.y, b.low.y)?, 2.0)?,
    ))
}

fn box_contain_point(b: Bx, p: Pt) -> bool {
    b.high.x >= p.x && b.low.x <= p.x && b.high.y >= p.y && b.low.y <= p.y
}

/// The box's four sides, as box_closept_point and the others take them: low to the upper left
/// corner, high to it, low to the lower right, high to it.
fn box_sides(b: Bx) -> [Lseg; 4] {
    let upper_left = Pt::new(b.low.x, b.high.y);
    let lower_right = Pt::new(b.high.x, b.low.y);
    [
        Lseg([b.low, upper_left]),
        Lseg([b.high, upper_left]),
        Lseg([b.low, lower_right]),
        Lseg([b.high, lower_right]),
    ]
}

fn box_closept_point(b: Bx, p: Pt) -> R<(f64, Pt)> {
    if box_contain_point(b, p) {
        return Ok((0.0, p));
    }
    let [first, rest @ ..] = box_sides(b);
    let (mut dist, mut result) = lseg_closept_point(first, p)?;
    for side in rest {
        let (d, close) = lseg_closept_point(side, p)?;
        if float8_lt(d, dist) {
            (dist, result) = (d, close);
        }
    }
    Ok((dist, result))
}

/// box_interpt_lseg: whether they meet, and with `want`, the point of the segment closest to the
/// box's center, which geo_ops.c computes only for its callers that ask for one.
fn box_interpt_lseg(b: Bx, s: Lseg, want: bool) -> R<(bool, Option<Pt>)> {
    let lbox = Bx {
        low: Pt::new(
            float8_min(s.0[0].x, s.0[1].x),
            float8_min(s.0[0].y, s.0[1].y),
        ),
        high: Pt::new(
            float8_max(s.0[0].x, s.0[1].x),
            float8_max(s.0[0].y, s.0[1].y),
        ),
    };
    if !box_ov(lbox, b) {
        return Ok((false, None));
    }
    let result = match want {
        true => Some(lseg_closept_point(s, box_cn(b)?)?.1),
        false => None,
    };
    if box_contain_point(b, s.0[0]) || box_contain_point(b, s.0[1]) {
        return Ok((true, result));
    }
    for side in box_sides(b) {
        if lseg_interpt_lseg(side, s)?.is_some() {
            return Ok((true, result));
        }
    }
    Ok((false, result))
}

fn box_closept_lseg(b: Bx, s: Lseg, want: bool) -> R<(f64, Pt)> {
    if let (true, result) = box_interpt_lseg(b, s, want)? {
        return Ok((0.0, result.unwrap_or(s.0[0])));
    }
    let [first, rest @ ..] = box_sides(b);
    let (mut dist, mut result) = lseg_closept_lseg(first, s)?;
    for side in rest {
        let (d, close) = lseg_closept_lseg(side, s)?;
        if float8_lt(d, dist) {
            (dist, result) = (d, close);
        }
    }
    Ok((dist, result))
}

fn inter_lb(l: Line, b: Bx) -> R<bool> {
    // The sides in inter_lb's order: left, top, right, bottom.
    let (ll, ul) = (b.low, Pt::new(b.low.x, b.high.y));
    let (ur, lr) = (b.high, Pt::new(b.high.x, b.low.y));
    for side in [
        Lseg([ll, ul]),
        Lseg([ur, ul]),
        Lseg([ur, lr]),
        Lseg([ll, lr]),
    ] {
        if lseg_interpt_line(side, l)?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

// ---------------------------------------------------------------------------------------------
// Circles

fn circle_ar(c: Circle) -> R<f64> {
    float8_mul(float8_mul(c.radius, c.radius)?, PI)
}

fn circle_box(c: Circle) -> R<Bx> {
    let delta = float8_div(c.radius, 2.0_f64.sqrt())?;
    Ok(Bx {
        high: Pt::new(float8_pl(c.center.x, delta)?, float8_pl(c.center.y, delta)?),
        low: Pt::new(float8_mi(c.center.x, delta)?, float8_mi(c.center.y, delta)?),
    })
}

fn box_circle(b: Bx) -> R<Circle> {
    let center = Pt::new(
        float8_div(float8_pl(b.high.x, b.low.x)?, 2.0)?,
        float8_div(float8_pl(b.high.y, b.low.y)?, 2.0)?,
    );
    Ok(Circle {
        center,
        radius: point_dt(center, b.high)?,
    })
}

fn circle_poly(npts: i32, c: Circle) -> R<Vec<Pt>> {
    if fp_zero(c.radius) {
        return Err(Refusal::new(
            "0A000",
            "cannot convert circle with radius zero to polygon",
        ));
    }
    if npts < 2 {
        return Err(Refusal::new("22023", "must request at least 2 points"));
    }
    // The polygon's size, offsetof(POLYGON, p) of 40 bytes and 16 for each point, in an int;
    // palloc0 refuses more than MaxAllocSize.
    let Some(size) = npts.checked_mul(16).and_then(|b| b.checked_add(40)) else {
        return Err(Refusal::new("54000", "too many points requested"));
    };
    if size > 0x3fff_ffff {
        return Err(Refusal::new(
            "XX000",
            format!("invalid memory alloc request size {size}"),
        ));
    }
    let step = float8_div(2.0 * PI, f64::from(npts))?;
    (0..npts)
        .map(|i| {
            let angle = float8_mul(step, f64::from(i))?;
            Ok(Pt::new(
                float8_mi(c.center.x, float8_mul(c.radius, angle.cos())?)?,
                float8_pl(c.center.y, float8_mul(c.radius, angle.sin())?)?,
            ))
        })
        .collect()
}

/// poly_to_circle: the points' mean, and their mean distance from it.
fn poly_to_circle(p: &[Pt]) -> R<Circle> {
    let mut center = Pt::new(0.0, 0.0);
    for &q in p {
        center = point_add_point(center, q)?;
    }
    let n = p.len() as f64;
    center = Pt::new(float8_div(center.x, n)?, float8_div(center.y, n)?);
    let mut radius = 0.0;
    for &q in p {
        radius = float8_pl(radius, point_dt(q, center)?)?;
    }
    Ok(Circle {
        center,
        radius: float8_div(radius, n)?,
    })
}

// ---------------------------------------------------------------------------------------------
// Paths and polygons

/// The segments of a path in geo_ops.c's loops: each point from the one before it, the first from
/// the last where the path is closed.
fn path_segments<'a>(path: &'a Path<'a>) -> impl Iterator<Item = Lseg> + 'a {
    let n = path.p.len();
    (0..n).filter_map(move |i| match i {
        0 if !path.closed => None,
        0 => Some(Lseg([path.p[n - 1], path.p[0]])),
        i => Some(Lseg([path.p[i - 1], path.p[i]])),
    })
}

fn path_area(path: &Path<'_>) -> R<Option<f64>> {
    if !path.closed {
        return Ok(None);
    }
    let n = path.p.len();
    let mut area = 0.0;
    for i in 0..n {
        let j = (i + 1) % n;
        area = float8_pl(area, float8_mul(path.p[i].x, path.p[j].y)?)?;
        area = float8_mi(area, float8_mul(path.p[i].y, path.p[j].x)?)?;
    }
    Ok(Some(float8_div(area.abs(), 2.0)?))
}

/// The bounding box of points, by path_inter's float8_max and float8_min.
fn points_bound(p: &[Pt]) -> Bx {
    let mut b = Bx {
        high: p[0],
        low: p[0],
    };
    for q in &p[1..] {
        b.high.x = float8_max(q.x, b.high.x);
        b.high.y = float8_max(q.y, b.high.y);
        b.low.x = float8_min(q.x, b.low.x);
        b.low.y = float8_min(q.y, b.low.y);
    }
    b
}

/// make_bound_box: a polygon's box, which poly_in and poly_recv keep with it.
fn make_bound_box(p: &[Pt]) -> Bx {
    let (mut x1, mut x2, mut y1, mut y2) = (p[0].x, p[0].x, p[0].y, p[0].y);
    for q in &p[1..] {
        if float8_lt(q.x, x1) {
            x1 = q.x;
        }
        if float8_gt(q.x, x2) {
            x2 = q.x;
        }
        if float8_lt(q.y, y1) {
            y1 = q.y;
        }
        if float8_gt(q.y, y2) {
            y2 = q.y;
        }
    }
    Bx {
        high: Pt::new(x2, y2),
        low: Pt::new(x1, y1),
    }
}

fn path_inter(p1: &Path<'_>, p2: &Path<'_>) -> R<bool> {
    if !box_ov(points_bound(p1.p), points_bound(p2.p)) {
        return Ok(false);
    }
    for s1 in path_segments(p1) {
        for s2 in path_segments(p2) {
            if lseg_interpt_lseg(s1, s2)?.is_some() {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// The least of `distances`, None of none (path_distance's have_min).
fn least(distances: impl Iterator<Item = R<f64>>) -> R<Option<f64>> {
    let mut min = None;
    for d in distances {
        let d = d?;
        if min.is_none_or(|m| float8_lt(d, m)) {
            min = Some(d);
        }
    }
    Ok(min)
}

fn path_distance(p1: &Path<'_>, p2: &Path<'_>) -> R<Option<f64>> {
    least(
        path_segments(p1)
            .flat_map(|s1| path_segments(p2).map(move |s2| lseg_closept_lseg(s1, s2).map(|d| d.0))),
    )
}

fn path_length(path: &Path<'_>) -> R<f64> {
    let mut result = 0.0;
    for s in path_segments(path) {
        result = float8_pl(result, point_dt(s.0[0], s.0[1])?)?;
    }
    Ok(result)
}

fn dist_ppath(p: Pt, path: &Path<'_>) -> R<f64> {
    // A path of one point, open, has no segment: geo_ops.c returns its initial 0.
    Ok(least(path_segments(path).map(|s| lseg_closept_point(s, p).map(|d| d.0)))?.unwrap_or(0.0))
}

fn on_ppath(p: Pt, path: &Path<'_>) -> R<bool> {
    if !path.closed {
        let mut a = point_dt(p, path.p[0])?;
        for i in 0..path.p.len() - 1 {
            let b = point_dt(p, path.p[i + 1])?;
            if fp_eq(float8_pl(a, b)?, point_dt(path.p[i], path.p[i + 1])?) {
                return Ok(true);
            }
            a = b;
        }
        return Ok(false);
    }
    Ok(point_inside(p, path.p)? != 0)
}

/// What lseg_crossing returns for a segment through the point itself.
const POINT_ON_POLYGON: i32 = i32::MAX;

/// point_inside: 1 inside the polygon, 2 on its edge, 0 outside, by the crossings of a ray to
/// the right.
fn point_inside(p: Pt, plist: &[Pt]) -> R<i32> {
    let x0 = float8_mi(plist[0].x, p.x)?;
    let y0 = float8_mi(plist[0].y, p.y)?;
    let (mut prev_x, mut prev_y) = (x0, y0);
    let mut total = 0_i32;
    for q in &plist[1..] {
        let x = float8_mi(q.x, p.x)?;
        let y = float8_mi(q.y, p.y)?;
        let cross = lseg_crossing(x, y, prev_x, prev_y)?;
        if cross == POINT_ON_POLYGON {
            return Ok(2);
        }
        total += cross;
        (prev_x, prev_y) = (x, y);
    }
    let cross = lseg_crossing(x0, y0, prev_x, prev_y)?;
    if cross == POINT_ON_POLYGON {
        return Ok(2);
    }
    total += cross;
    Ok(i32::from(total != 0))
}

fn lseg_crossing(x: f64, y: f64, prev_x: f64, prev_y: f64) -> R<i32> {
    if fp_zero(y) {
        if fp_zero(x) {
            return Ok(POINT_ON_POLYGON);
        }
        if fp_gt(x, 0.0) {
            if fp_zero(prev_y) {
                return Ok(if fp_gt(prev_x, 0.0) {
                    0
                } else {
                    POINT_ON_POLYGON
                });
            }
            return Ok(if fp_lt(prev_y, 0.0) { 1 } else { -1 });
        }
        if fp_zero(prev_y) {
            return Ok(if fp_lt(prev_x, 0.0) {
                0
            } else {
                POINT_ON_POLYGON
            });
        }
        return Ok(0);
    }
    let y_sign = if fp_gt(y, 0.0) { 1 } else { -1 };
    if fp_zero(prev_y) {
        return Ok(if fp_lt(prev_x, 0.0) { 0 } else { y_sign });
    }
    if (y_sign < 0 && fp_lt(prev_y, 0.0)) || (y_sign > 0 && fp_gt(prev_y, 0.0)) {
        return Ok(0);
    }
    if fp_ge(x, 0.0) && fp_gt(prev_x, 0.0) {
        return Ok(2 * y_sign);
    }
    if fp_lt(x, 0.0) && fp_le(prev_x, 0.0) {
        return Ok(0);
    }
    let z = float8_mi(
        float8_mul(float8_mi(x, prev_x)?, y)?,
        float8_mul(float8_mi(y, prev_y)?, x)?,
    )?;
    if fp_zero(z) {
        return Ok(POINT_ON_POLYGON);
    }
    if (y_sign < 0 && fp_lt(z, 0.0)) || (y_sign > 0 && fp_gt(z, 0.0)) {
        return Ok(0);
    }
    Ok(2 * y_sign)
}

fn plist_same(p1: &[Pt], p2: &[Pt]) -> bool {
    let n = p1.len();
    for i in 0..n {
        if !point_eq_point(p2[i], p1[0]) {
            continue;
        }
        let forward = (1..n).all(|ii| point_eq_point(p2[(i + ii) % n], p1[ii]));
        if forward {
            return true;
        }
        let backward = (1..n).all(|ii| point_eq_point(p2[(i + n - ii % n) % n], p1[ii]));
        if backward {
            return true;
        }
    }
    false
}

fn dist_ppoly(p: Pt, poly: &[Pt]) -> R<f64> {
    if point_inside(p, poly)? != 0 {
        return Ok(0.0);
    }
    let n = poly.len();
    let mut result = lseg_closept_point(Lseg([poly[0], poly[n - 1]]), p)?.0;
    for i in 0..n - 1 {
        let d = lseg_closept_point(Lseg([poly[i], poly[i + 1]]), p)?.0;
        if float8_lt(d, result) {
            result = d;
        }
    }
    Ok(result)
}

fn dist_cpoly(c: Circle, poly: &[Pt]) -> R<f64> {
    let d = float8_mi(dist_ppoly(c.center, poly)?, c.radius)?;
    Ok(if d < 0.0 { 0.0 } else { d })
}

fn poly_overlap(a: &[Pt], b: &[Pt]) -> R<bool> {
    if !box_ov(make_bound_box(a), make_bound_box(b)) {
        return Ok(false);
    }
    let mut sa0 = a[a.len() - 1];
    for &sa1 in a {
        let mut sb0 = b[b.len() - 1];
        for &sb1 in b {
            if lseg_interpt_lseg(Lseg([sa0, sa1]), Lseg([sb0, sb1]))?.is_some() {
                return Ok(true);
            }
            sb0 = sb1;
        }
        sa0 = sa1;
    }
    Ok(point_inside(a[0], b)? != 0 || point_inside(b[0], a)? != 0)
}

fn touched_lseg_inside_poly(a: Pt, b: Pt, s: Lseg, poly: &[Pt], start: usize) -> R<bool> {
    let t = Lseg([a, b]);
    if point_eq_point(a, s.0[0]) {
        if lseg_contain_point(t, s.0[1])? {
            return lseg_inside_poly(b, s.0[1], poly, start);
        }
    } else if point_eq_point(a, s.0[1]) {
        if lseg_contain_point(t, s.0[0])? {
            return lseg_inside_poly(b, s.0[0], poly, start);
        }
    } else if lseg_contain_point(t, s.0[0])? {
        return lseg_inside_poly(b, s.0[0], poly, start);
    } else if lseg_contain_point(t, s.0[1])? {
        return lseg_inside_poly(b, s.0[1], poly, start);
    }
    Ok(true)
}

fn lseg_inside_poly(a: Pt, b: Pt, poly: &[Pt], start: usize) -> R<bool> {
    let t = Lseg([a, b]);
    let mut s0 = poly[if start == 0 {
        poly.len() - 1
    } else {
        start - 1
    }];
    let (mut res, mut intersection) = (true, false);
    let mut i = start;
    while i < poly.len() && res {
        let s = Lseg([s0, poly[i]]);
        if lseg_contain_point(s, t.0[0])? {
            if lseg_contain_point(s, t.0[1])? {
                return Ok(true);
            }
            res = touched_lseg_inside_poly(t.0[0], t.0[1], s, poly, i + 1)?;
        } else if lseg_contain_point(s, t.0[1])? {
            res = touched_lseg_inside_poly(t.0[1], t.0[0], s, poly, i + 1)?;
        } else if let Some(interpt) = lseg_interpt_lseg(t, s)? {
            intersection = true;
            res = lseg_inside_poly(t.0[0], interpt, poly, i + 1)?;
            if res {
                res = lseg_inside_poly(t.0[1], interpt, poly, i + 1)?;
            }
        }
        s0 = s.0[1];
        i += 1;
    }
    if res && !intersection {
        let p = Pt::new(
            float8_div(float8_pl(t.0[0].x, t.0[1].x)?, 2.0)?,
            float8_div(float8_pl(t.0[0].y, t.0[1].y)?, 2.0)?,
        );
        res = point_inside(p, poly)? != 0;
    }
    Ok(res)
}

fn poly_contain_poly(contains: &[Pt], contained: &[Pt]) -> R<bool> {
    if !box_contain_box(make_bound_box(contains), make_bound_box(contained)) {
        return Ok(false);
    }
    let mut s0 = contained[contained.len() - 1];
    for &s1 in contained {
        if !lseg_inside_poly(s0, s1, contains, 0)? {
            return Ok(false);
        }
        s0 = s1;
    }
    Ok(true)
}

fn poly_distance(a: &[Pt], b: &[Pt]) -> R<Option<f64>> {
    if poly_overlap(a, b)? {
        return Ok(Some(0.0));
    }
    let (pa, pb) = (Path { closed: true, p: a }, Path { closed: true, p: b });
    path_distance(&pa, &pb)
}

// ---------------------------------------------------------------------------------------------
// The functions

/// A parameter's or result's type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Ty {
    G(Geo),
    Float8,
    Int4,
    Bool,
}

use Geo::{Box as B, Circle as C, Line as L, Lseg as S, Path as H, Point as P, Polygon as Y};
use Ty::{Bool, Float8 as F, G, Int4 as I};

/// pg_proc's functions of the geometric types: name, parameters, result.
const PROCS: &[(&str, &[Ty], Ty)] = &[
    // Points.
    ("construct_point", &[F, F], G(P)),
    ("point_add", &[G(P), G(P)], G(P)),
    ("point_sub", &[G(P), G(P)], G(P)),
    ("point_mul", &[G(P), G(P)], G(P)),
    ("point_div", &[G(P), G(P)], G(P)),
    ("point_distance", &[G(P), G(P)], F),
    ("point_slope", &[G(P), G(P)], F),
    ("point_left", &[G(P), G(P)], Bool),
    ("point_right", &[G(P), G(P)], Bool),
    ("point_above", &[G(P), G(P)], Bool),
    ("point_below", &[G(P), G(P)], Bool),
    ("point_vert", &[G(P), G(P)], Bool),
    ("point_horiz", &[G(P), G(P)], Bool),
    ("point_eq", &[G(P), G(P)], Bool),
    ("point_ne", &[G(P), G(P)], Bool),
    ("point_box", &[G(P)], G(B)),
    ("points_box", &[G(P), G(P)], G(B)),
    ("dist_pb", &[G(P), G(B)], F),
    ("dist_pc", &[G(P), G(C)], F),
    ("dist_pl", &[G(P), G(L)], F),
    ("dist_ps", &[G(P), G(S)], F),
    ("dist_ppath", &[G(P), G(H)], F),
    ("dist_ppoly", &[G(P), G(Y)], F),
    ("on_pb", &[G(P), G(B)], Bool),
    ("on_pl", &[G(P), G(L)], Bool),
    ("on_ps", &[G(P), G(S)], Bool),
    ("on_ppath", &[G(P), G(H)], Bool),
    ("pt_contained_circle", &[G(P), G(C)], Bool),
    ("pt_contained_poly", &[G(P), G(Y)], Bool),
    ("close_pb", &[G(P), G(B)], G(P)),
    ("close_pl", &[G(P), G(L)], G(P)),
    ("close_ps", &[G(P), G(S)], G(P)),
    // Segments.
    ("lseg_construct", &[G(P), G(P)], G(S)),
    ("lseg_length", &[G(S)], F),
    ("lseg_center", &[G(S)], G(P)),
    ("lseg_horizontal", &[G(S)], Bool),
    ("lseg_vertical", &[G(S)], Bool),
    ("lseg_intersect", &[G(S), G(S)], Bool),
    ("lseg_parallel", &[G(S), G(S)], Bool),
    ("lseg_perp", &[G(S), G(S)], Bool),
    ("lseg_eq", &[G(S), G(S)], Bool),
    ("lseg_ne", &[G(S), G(S)], Bool),
    ("lseg_lt", &[G(S), G(S)], Bool),
    ("lseg_le", &[G(S), G(S)], Bool),
    ("lseg_gt", &[G(S), G(S)], Bool),
    ("lseg_ge", &[G(S), G(S)], Bool),
    ("lseg_distance", &[G(S), G(S)], F),
    ("lseg_interpt", &[G(S), G(S)], G(P)),
    ("dist_sp", &[G(S), G(P)], F),
    ("dist_sl", &[G(S), G(L)], F),
    ("dist_sb", &[G(S), G(B)], F),
    ("close_lseg", &[G(S), G(S)], G(P)),
    ("close_sb", &[G(S), G(B)], G(P)),
    ("on_sl", &[G(S), G(L)], Bool),
    ("on_sb", &[G(S), G(B)], Bool),
    ("inter_sl", &[G(S), G(L)], Bool),
    ("inter_sb", &[G(S), G(B)], Bool),
    // Lines.
    ("line_construct_pp", &[G(P), G(P)], G(L)),
    ("line_intersect", &[G(L), G(L)], Bool),
    ("line_parallel", &[G(L), G(L)], Bool),
    ("line_perp", &[G(L), G(L)], Bool),
    ("line_vertical", &[G(L)], Bool),
    ("line_horizontal", &[G(L)], Bool),
    ("line_eq", &[G(L), G(L)], Bool),
    ("line_distance", &[G(L), G(L)], F),
    ("line_interpt", &[G(L), G(L)], G(P)),
    ("dist_lp", &[G(L), G(P)], F),
    ("dist_ls", &[G(L), G(S)], F),
    ("close_ls", &[G(L), G(S)], G(P)),
    ("inter_lb", &[G(L), G(B)], Bool),
    // Boxes.
    ("box_same", &[G(B), G(B)], Bool),
    ("box_overlap", &[G(B), G(B)], Bool),
    ("box_left", &[G(B), G(B)], Bool),
    ("box_overleft", &[G(B), G(B)], Bool),
    ("box_right", &[G(B), G(B)], Bool),
    ("box_overright", &[G(B), G(B)], Bool),
    ("box_below", &[G(B), G(B)], Bool),
    ("box_overbelow", &[G(B), G(B)], Bool),
    ("box_above", &[G(B), G(B)], Bool),
    ("box_overabove", &[G(B), G(B)], Bool),
    ("box_contained", &[G(B), G(B)], Bool),
    ("box_contain", &[G(B), G(B)], Bool),
    ("box_contain_pt", &[G(B), G(P)], Bool),
    ("box_below_eq", &[G(B), G(B)], Bool),
    ("box_above_eq", &[G(B), G(B)], Bool),
    ("box_lt", &[G(B), G(B)], Bool),
    ("box_gt", &[G(B), G(B)], Bool),
    ("box_eq", &[G(B), G(B)], Bool),
    ("box_le", &[G(B), G(B)], Bool),
    ("box_ge", &[G(B), G(B)], Bool),
    ("box_area", &[G(B)], F),
    ("box_width", &[G(B)], F),
    ("box_height", &[G(B)], F),
    ("box_distance", &[G(B), G(B)], F),
    ("box_center", &[G(B)], G(P)),
    ("box_intersect", &[G(B), G(B)], G(B)),
    ("box_diagonal", &[G(B)], G(S)),
    ("box_add", &[G(B), G(P)], G(B)),
    ("box_sub", &[G(B), G(P)], G(B)),
    ("box_mul", &[G(B), G(P)], G(B)),
    ("box_div", &[G(B), G(P)], G(B)),
    ("boxes_bound_box", &[G(B), G(B)], G(B)),
    ("box_circle", &[G(B)], G(C)),
    ("box_poly", &[G(B)], G(Y)),
    ("dist_bp", &[G(B), G(P)], F),
    ("dist_bs", &[G(B), G(S)], F),
    // Paths.
    ("path_area", &[G(H)], F),
    ("path_n_lt", &[G(H), G(H)], Bool),
    ("path_n_gt", &[G(H), G(H)], Bool),
    ("path_n_eq", &[G(H), G(H)], Bool),
    ("path_n_le", &[G(H), G(H)], Bool),
    ("path_n_ge", &[G(H), G(H)], Bool),
    ("path_isclosed", &[G(H)], Bool),
    ("path_isopen", &[G(H)], Bool),
    ("path_npoints", &[G(H)], I),
    ("path_close", &[G(H)], G(H)),
    ("path_open", &[G(H)], G(H)),
    ("path_inter", &[G(H), G(H)], Bool),
    ("path_distance", &[G(H), G(H)], F),
    ("path_length", &[G(H)], F),
    ("path_add", &[G(H), G(H)], G(H)),
    ("path_add_pt", &[G(H), G(P)], G(H)),
    ("path_sub_pt", &[G(H), G(P)], G(H)),
    ("path_mul_pt", &[G(H), G(P)], G(H)),
    ("path_div_pt", &[G(H), G(P)], G(H)),
    ("path_contain_pt", &[G(H), G(P)], Bool),
    ("dist_pathp", &[G(H), G(P)], F),
    ("path_poly", &[G(H)], G(Y)),
    // Polygons.
    ("poly_left", &[G(Y), G(Y)], Bool),
    ("poly_overleft", &[G(Y), G(Y)], Bool),
    ("poly_right", &[G(Y), G(Y)], Bool),
    ("poly_overright", &[G(Y), G(Y)], Bool),
    ("poly_below", &[G(Y), G(Y)], Bool),
    ("poly_overbelow", &[G(Y), G(Y)], Bool),
    ("poly_above", &[G(Y), G(Y)], Bool),
    ("poly_overabove", &[G(Y), G(Y)], Bool),
    ("poly_same", &[G(Y), G(Y)], Bool),
    ("poly_overlap", &[G(Y), G(Y)], Bool),
    ("poly_contain", &[G(Y), G(Y)], Bool),
    ("poly_contained", &[G(Y), G(Y)], Bool),
    ("poly_contain_pt", &[G(Y), G(P)], Bool),
    ("poly_distance", &[G(Y), G(Y)], F),
    ("poly_npoints", &[G(Y)], I),
    ("poly_center", &[G(Y)], G(P)),
    ("poly_box", &[G(Y)], G(B)),
    ("poly_path", &[G(Y)], G(H)),
    ("poly_circle", &[G(Y)], G(C)),
    ("dist_polyp", &[G(Y), G(P)], F),
    ("dist_polyc", &[G(Y), G(C)], F),
    // Circles.
    ("circle_same", &[G(C), G(C)], Bool),
    ("circle_overlap", &[G(C), G(C)], Bool),
    ("circle_overleft", &[G(C), G(C)], Bool),
    ("circle_left", &[G(C), G(C)], Bool),
    ("circle_right", &[G(C), G(C)], Bool),
    ("circle_overright", &[G(C), G(C)], Bool),
    ("circle_contained", &[G(C), G(C)], Bool),
    ("circle_contain", &[G(C), G(C)], Bool),
    ("circle_below", &[G(C), G(C)], Bool),
    ("circle_above", &[G(C), G(C)], Bool),
    ("circle_overbelow", &[G(C), G(C)], Bool),
    ("circle_overabove", &[G(C), G(C)], Bool),
    ("circle_eq", &[G(C), G(C)], Bool),
    ("circle_ne", &[G(C), G(C)], Bool),
    ("circle_lt", &[G(C), G(C)], Bool),
    ("circle_gt", &[G(C), G(C)], Bool),
    ("circle_le", &[G(C), G(C)], Bool),
    ("circle_ge", &[G(C), G(C)], Bool),
    ("circle_add_pt", &[G(C), G(P)], G(C)),
    ("circle_sub_pt", &[G(C), G(P)], G(C)),
    ("circle_mul_pt", &[G(C), G(P)], G(C)),
    ("circle_div_pt", &[G(C), G(P)], G(C)),
    ("circle_area", &[G(C)], F),
    ("circle_diameter", &[G(C)], F),
    ("circle_radius", &[G(C)], F),
    ("circle_distance", &[G(C), G(C)], F),
    ("circle_contain_pt", &[G(C), G(P)], Bool),
    ("circle_center", &[G(C)], G(P)),
    ("circle_box", &[G(C)], G(B)),
    ("circle_poly", &[I, G(C)], G(Y)),
    ("cr_circle", &[G(P), F], G(C)),
    ("dist_cpoint", &[G(C), G(P)], F),
    ("dist_cpoly", &[G(C), G(Y)], F),
];

/// The SQL names pg_proc gives these functions (and `polygon(circle)`, SQL's `polygon(12, $1)`):
/// a name and the procs it is, by their parameters.
const NAMES: &[(&str, &[&str])] = &[
    ("area", &["box_area", "circle_area", "path_area"]),
    ("bound_box", &["boxes_bound_box"]),
    (
        "box",
        &["circle_box", "point_box", "points_box", "poly_box"],
    ),
    ("center", &["box_center", "circle_center"]),
    ("circle", &["box_circle", "cr_circle", "poly_circle"]),
    ("diagonal", &["box_diagonal"]),
    ("diameter", &["circle_diameter"]),
    ("height", &["box_height"]),
    ("isclosed", &["path_isclosed"]),
    (
        "ishorizontal",
        &["line_horizontal", "lseg_horizontal", "point_horiz"],
    ),
    ("isopen", &["path_isopen"]),
    ("isparallel", &["line_parallel", "lseg_parallel"]),
    ("isperp", &["line_perp", "lseg_perp"]),
    (
        "isvertical",
        &["line_vertical", "lseg_vertical", "point_vert"],
    ),
    ("length", &["lseg_length", "path_length"]),
    ("line", &["line_construct_pp"]),
    ("lseg", &["box_diagonal", "lseg_construct"]),
    ("npoints", &["path_npoints", "poly_npoints"]),
    ("path", &["poly_path"]),
    ("pclose", &["path_close"]),
    (
        "point",
        &[
            "box_center",
            "circle_center",
            "construct_point",
            "lseg_center",
            "poly_center",
        ],
    ),
    (
        "polygon",
        &["box_poly", "circle_poly", "polygon_circle", "path_poly"],
    ),
    ("popen", &["path_open"]),
    ("radius", &["circle_radius"]),
    ("slope", &["point_slope"]),
    ("width", &["box_width"]),
];

/// `polygon(circle)`, which pg_proc defines in SQL as `polygon(12, $1)`.
const POLYGON_CIRCLE: (&str, &[Ty], Ty) = ("polygon_circle", &[G(C)], G(Y));

fn proc_named(name: &str) -> Option<&'static (&'static str, &'static [Ty], Ty)> {
    match name {
        "polygon_circle" => Some(&POLYGON_CIRCLE),
        name => PROCS.iter().find(|p| p.0 == name),
    }
}

/// An argument's value.
#[derive(Clone)]
enum Arg {
    G(Value),
    F(f64),
    I(i32),
}

/// A result: NULL where geo_ops.c returns one (box_intersect of boxes apart, a closest point
/// of parallels).
enum Out {
    G(Value),
    F(f64),
    I(i32),
    B(bool),
    Null,
}

/// `path` with each point moved by `f`: path_add_pt and the others.
fn moved(path: Path<'_>, f: impl Fn(Pt) -> R<Pt>) -> R<Out> {
    let points = path.p.iter().map(|&q| f(q)).collect::<R<Vec<_>>>()?;
    Ok(Out::G(Value::Path {
        closed: path.closed,
        points,
    }))
}

/// The function `name` of `args`, of its parameters' types.
fn call(name: &str, args: &[Arg]) -> R<Out> {
    let pt = move |i: usize| match &args[i] {
        Arg::G(Value::Point(p)) => *p,
        _ => unreachable!("{name}'s argument {i} is a point"),
    };
    let lseg = move |i: usize| match &args[i] {
        Arg::G(Value::Lseg(p)) => Lseg(*p),
        _ => unreachable!("{name}'s argument {i} is an lseg"),
    };
    let line = move |i: usize| match &args[i] {
        Arg::G(Value::Line { a, b, c }) => Line {
            a: *a,
            b: *b,
            c: *c,
        },
        _ => unreachable!("{name}'s argument {i} is a line"),
    };
    let bx = move |i: usize| match &args[i] {
        Arg::G(Value::Box { high, low }) => Bx {
            high: *high,
            low: *low,
        },
        _ => unreachable!("{name}'s argument {i} is a box"),
    };
    let circle = move |i: usize| match &args[i] {
        Arg::G(Value::Circle { center, radius }) => Circle {
            center: *center,
            radius: *radius,
        },
        _ => unreachable!("{name}'s argument {i} is a circle"),
    };
    let path = move |i: usize| match &args[i] {
        Arg::G(Value::Path { closed, points }) => Path {
            closed: *closed,
            p: points,
        },
        _ => unreachable!("{name}'s argument {i} is a path"),
    };
    let poly = move |i: usize| match &args[i] {
        Arg::G(Value::Polygon(points)) => points.as_slice(),
        _ => unreachable!("{name}'s argument {i} is a polygon"),
    };
    let float = move |i: usize| match &args[i] {
        Arg::F(v) => *v,
        _ => unreachable!("{name}'s argument {i} is a float8"),
    };
    let int = move |i: usize| match &args[i] {
        Arg::I(v) => *v,
        _ => unreachable!("{name}'s argument {i} is an int4"),
    };
    let point = |p: Pt| Out::G(Value::Point(p));
    let boxed = |b: Bx| {
        Out::G(Value::Box {
            high: b.high,
            low: b.low,
        })
    };
    let circled = |c: Circle| {
        Out::G(Value::Circle {
            center: c.center,
            radius: c.radius,
        })
    };
    let polygon = |p: Vec<Pt>| Out::G(Value::Polygon(p));
    let path_of = |closed: bool, p: Vec<Pt>| Out::G(Value::Path { closed, points: p });
    // A closest point, NULL where its distance is NaN.
    let close = |(d, p): (f64, Pt)| if d.is_nan() { Out::Null } else { point(p) };
    let dist = |d: f64| Out::F(if d < 0.0 { 0.0 } else { d });
    Ok(match name {
        "construct_point" => point(Pt::new(float(0), float(1))),
        "point_add" => point(point_add_point(pt(0), pt(1))?),
        "point_sub" => point(point_sub_point(pt(0), pt(1))?),
        "point_mul" => point(point_mul_point(pt(0), pt(1))?),
        "point_div" => point(point_div_point(pt(0), pt(1))?),
        "point_distance" => Out::F(point_dt(pt(0), pt(1))?),
        "point_slope" => Out::F(point_sl(pt(0), pt(1))?),
        "point_left" => Out::B(fp_lt(pt(0).x, pt(1).x)),
        "point_right" => Out::B(fp_gt(pt(0).x, pt(1).x)),
        "point_above" => Out::B(fp_gt(pt(0).y, pt(1).y)),
        "point_below" => Out::B(fp_lt(pt(0).y, pt(1).y)),
        "point_vert" => Out::B(fp_eq(pt(0).x, pt(1).x)),
        "point_horiz" => Out::B(fp_eq(pt(0).y, pt(1).y)),
        "point_eq" => Out::B(point_eq_point(pt(0), pt(1))),
        "point_ne" => Out::B(!point_eq_point(pt(0), pt(1))),
        "point_box" => boxed(Bx {
            high: pt(0),
            low: pt(0),
        }),
        "points_box" => boxed(box_construct(pt(0), pt(1))),
        "dist_pb" => Out::F(box_closept_point(bx(1), pt(0))?.0),
        "dist_bp" => Out::F(box_closept_point(bx(0), pt(1))?.0),
        "dist_pc" => dist(float8_mi(
            point_dt(pt(0), circle(1).center)?,
            circle(1).radius,
        )?),
        "dist_cpoint" => dist(float8_mi(
            point_dt(pt(1), circle(0).center)?,
            circle(0).radius,
        )?),
        "dist_pl" => Out::F(line_closept_point(line(1), pt(0))?.0),
        "dist_lp" => Out::F(line_closept_point(line(0), pt(1))?.0),
        "dist_ps" => Out::F(lseg_closept_point(lseg(1), pt(0))?.0),
        "dist_sp" => Out::F(lseg_closept_point(lseg(0), pt(1))?.0),
        "dist_ppath" => Out::F(dist_ppath(pt(0), &path(1))?),
        "dist_pathp" => Out::F(dist_ppath(pt(1), &path(0))?),
        "dist_ppoly" => Out::F(dist_ppoly(pt(0), poly(1))?),
        "dist_polyp" => Out::F(dist_ppoly(pt(1), poly(0))?),
        "dist_cpoly" => Out::F(dist_cpoly(circle(0), poly(1))?),
        "dist_polyc" => Out::F(dist_cpoly(circle(1), poly(0))?),
        "dist_sl" => Out::F(lseg_closept_line(lseg(0), line(1))?.0),
        "dist_ls" => Out::F(lseg_closept_line(lseg(1), line(0))?.0),
        "dist_sb" => Out::F(box_closept_lseg(bx(1), lseg(0), false)?.0),
        "dist_bs" => Out::F(box_closept_lseg(bx(0), lseg(1), false)?.0),
        "on_pb" => Out::B(box_contain_point(bx(1), pt(0))),
        "box_contain_pt" => Out::B(box_contain_point(bx(0), pt(1))),
        "on_pl" => Out::B(line_contain_point(line(1), pt(0))?),
        "on_ps" => Out::B(lseg_contain_point(lseg(1), pt(0))?),
        "on_ppath" => Out::B(on_ppath(pt(0), &path(1))?),
        "path_contain_pt" => Out::B(on_ppath(pt(1), &path(0))?),
        "pt_contained_circle" => Out::B(point_dt(circle(1).center, pt(0))? <= circle(1).radius),
        "circle_contain_pt" => Out::B(point_dt(circle(0).center, pt(1))? <= circle(0).radius),
        "pt_contained_poly" => Out::B(point_inside(pt(0), poly(1))? != 0),
        "poly_contain_pt" => Out::B(point_inside(pt(1), poly(0))? != 0),
        "close_pb" => close(box_closept_point(bx(1), pt(0))?),
        "close_pl" => close(line_closept_point(line(1), pt(0))?),
        "close_ps" => close(lseg_closept_point(lseg(1), pt(0))?),
        "close_lseg" => match lseg_sl(lseg(0))? == lseg_sl(lseg(1))? {
            true => Out::Null,
            false => close(lseg_closept_lseg(lseg(1), lseg(0))?),
        },
        "close_sb" => close(box_closept_lseg(bx(1), lseg(0), true)?),
        "close_ls" => match lseg_sl(lseg(1))? == line_sl(line(0))? {
            true => Out::Null,
            false => close(lseg_closept_line(lseg(1), line(0))?),
        },
        "lseg_construct" => Out::G(Value::Lseg([pt(0), pt(1)])),
        "lseg_length" => Out::F(point_dt(lseg(0).0[0], lseg(0).0[1])?),
        "lseg_center" => point(lseg_center(lseg(0))?),
        "lseg_horizontal" => Out::B(fp_eq(lseg(0).0[0].y, lseg(0).0[1].y)),
        "lseg_vertical" => Out::B(fp_eq(lseg(0).0[0].x, lseg(0).0[1].x)),
        "lseg_intersect" => Out::B(lseg_interpt_lseg(lseg(0), lseg(1))?.is_some()),
        "lseg_parallel" => Out::B(fp_eq(lseg_sl(lseg(0))?, lseg_sl(lseg(1))?)),
        "lseg_perp" => Out::B(fp_eq(lseg_sl(lseg(0))?, lseg_invsl(lseg(1))?)),
        "lseg_eq" => Out::B(
            point_eq_point(lseg(0).0[0], lseg(1).0[0])
                && point_eq_point(lseg(0).0[1], lseg(1).0[1]),
        ),
        "lseg_ne" => Out::B(
            !point_eq_point(lseg(0).0[0], lseg(1).0[0])
                || !point_eq_point(lseg(0).0[1], lseg(1).0[1]),
        ),
        "lseg_lt" | "lseg_le" | "lseg_gt" | "lseg_ge" => {
            let a = point_dt(lseg(0).0[0], lseg(0).0[1])?;
            let b = point_dt(lseg(1).0[0], lseg(1).0[1])?;
            Out::B(match name {
                "lseg_lt" => fp_lt(a, b),
                "lseg_le" => fp_le(a, b),
                "lseg_gt" => fp_gt(a, b),
                _ => fp_ge(a, b),
            })
        }
        "lseg_distance" => Out::F(lseg_closept_lseg(lseg(0), lseg(1))?.0),
        "lseg_interpt" => match lseg_interpt_lseg(lseg(0), lseg(1))? {
            Some(p) => point(p),
            None => Out::Null,
        },
        "on_sl" => Out::B(
            line_contain_point(line(1), lseg(0).0[0])?
                && line_contain_point(line(1), lseg(0).0[1])?,
        ),
        "on_sb" => {
            Out::B(box_contain_point(bx(1), lseg(0).0[0]) && box_contain_point(bx(1), lseg(0).0[1]))
        }
        "inter_sl" => Out::B(lseg_interpt_line(lseg(0), line(1))?.is_some()),
        "inter_sb" => Out::B(box_interpt_lseg(bx(1), lseg(0), false)?.0),
        "line_construct_pp" => {
            if point_eq_point(pt(0), pt(1)) {
                return Err(Refusal::new(
                    "22023",
                    "invalid line specification: must be two distinct points",
                ));
            }
            let (a, b, c) = line_construct(pt(0), point_sl(pt(0), pt(1))?)?;
            Out::G(Value::Line { a, b, c })
        }
        "line_intersect" => Out::B(line_interpt_line(line(0), line(1))?.is_some()),
        "line_parallel" => Out::B(line_interpt_line(line(0), line(1))?.is_none()),
        "line_perp" => Out::B(line_perp(line(0), line(1))?),
        "line_vertical" => Out::B(fp_zero(line(0).b)),
        "line_horizontal" => Out::B(fp_zero(line(0).a)),
        "line_eq" => Out::B(line_eq(line(0), line(1))?),
        "line_distance" => Out::F(line_distance(line(0), line(1))?),
        "line_interpt" => match line_interpt_line(line(0), line(1))? {
            Some(p) => point(p),
            None => Out::Null,
        },
        "inter_lb" => Out::B(inter_lb(line(0), bx(1))?),
        "box_same" => {
            Out::B(point_eq_point(bx(0).high, bx(1).high) && point_eq_point(bx(0).low, bx(1).low))
        }
        "box_overlap" => Out::B(box_ov(bx(0), bx(1))),
        "box_left" => Out::B(fp_lt(bx(0).high.x, bx(1).low.x)),
        "box_overleft" => Out::B(fp_le(bx(0).high.x, bx(1).high.x)),
        "box_right" => Out::B(fp_gt(bx(0).low.x, bx(1).high.x)),
        "box_overright" => Out::B(fp_ge(bx(0).low.x, bx(1).low.x)),
        "box_below" => Out::B(fp_lt(bx(0).high.y, bx(1).low.y)),
        "box_overbelow" => Out::B(fp_le(bx(0).high.y, bx(1).high.y)),
        "box_above" => Out::B(fp_gt(bx(0).low.y, bx(1).high.y)),
        "box_overabove" => Out::B(fp_ge(bx(0).low.y, bx(1).low.y)),
        "box_contained" => Out::B(box_contain_box(bx(1), bx(0))),
        "box_contain" => Out::B(box_contain_box(bx(0), bx(1))),
        "box_below_eq" => Out::B(fp_le(bx(0).high.y, bx(1).low.y)),
        "box_above_eq" => Out::B(fp_ge(bx(0).low.y, bx(1).high.y)),
        "box_lt" => Out::B(fp_lt(box_ar(bx(0))?, box_ar(bx(1))?)),
        "box_gt" => Out::B(fp_gt(box_ar(bx(0))?, box_ar(bx(1))?)),
        "box_eq" => Out::B(fp_eq(box_ar(bx(0))?, box_ar(bx(1))?)),
        "box_le" => Out::B(fp_le(box_ar(bx(0))?, box_ar(bx(1))?)),
        "box_ge" => Out::B(fp_ge(box_ar(bx(0))?, box_ar(bx(1))?)),
        "box_area" => Out::F(box_ar(bx(0))?),
        "box_width" => Out::F(box_wd(bx(0))?),
        "box_height" => Out::F(box_ht(bx(0))?),
        "box_distance" => Out::F(point_dt(box_cn(bx(0))?, box_cn(bx(1))?)?),
        "box_center" => point(box_cn(bx(0))?),
        "box_intersect" => {
            let (a, b) = (bx(0), bx(1));
            match box_ov(a, b) {
                false => Out::Null,
                true => boxed(Bx {
                    high: Pt::new(
                        float8_min(a.high.x, b.high.x),
                        float8_min(a.high.y, b.high.y),
                    ),
                    low: Pt::new(float8_max(a.low.x, b.low.x), float8_max(a.low.y, b.low.y)),
                }),
            }
        }
        "box_diagonal" => Out::G(Value::Lseg([bx(0).high, bx(0).low])),
        "box_add" => boxed(Bx {
            high: point_add_point(bx(0).high, pt(1))?,
            low: point_add_point(bx(0).low, pt(1))?,
        }),
        "box_sub" => boxed(Bx {
            high: point_sub_point(bx(0).high, pt(1))?,
            low: point_sub_point(bx(0).low, pt(1))?,
        }),
        "box_mul" => boxed(box_construct(
            point_mul_point(bx(0).high, pt(1))?,
            point_mul_point(bx(0).low, pt(1))?,
        )),
        "box_div" => boxed(box_construct(
            point_div_point(bx(0).high, pt(1))?,
            point_div_point(bx(0).low, pt(1))?,
        )),
        "boxes_bound_box" => {
            let (a, b) = (bx(0), bx(1));
            boxed(Bx {
                high: Pt::new(
                    float8_max(a.high.x, b.high.x),
                    float8_max(a.high.y, b.high.y),
                ),
                low: Pt::new(float8_min(a.low.x, b.low.x), float8_min(a.low.y, b.low.y)),
            })
        }
        "box_circle" => circled(box_circle(bx(0))?),
        "box_poly" => {
            let b = bx(0);
            polygon(vec![
                b.low,
                Pt::new(b.low.x, b.high.y),
                b.high,
                Pt::new(b.high.x, b.low.y),
            ])
        }
        "path_area" => match path_area(&path(0))? {
            Some(a) => Out::F(a),
            None => Out::Null,
        },
        "path_n_lt" => Out::B(path(0).p.len() < path(1).p.len()),
        "path_n_gt" => Out::B(path(0).p.len() > path(1).p.len()),
        "path_n_eq" => Out::B(path(0).p.len() == path(1).p.len()),
        "path_n_le" => Out::B(path(0).p.len() <= path(1).p.len()),
        "path_n_ge" => Out::B(path(0).p.len() >= path(1).p.len()),
        "path_isclosed" => Out::B(path(0).closed),
        "path_isopen" => Out::B(!path(0).closed),
        "path_npoints" => Out::I(path(0).p.len() as i32),
        "path_close" => path_of(true, path(0).p.to_vec()),
        "path_open" => path_of(false, path(0).p.to_vec()),
        "path_inter" => Out::B(path_inter(&path(0), &path(1))?),
        "path_distance" => match path_distance(&path(0), &path(1))? {
            Some(d) => Out::F(d),
            None => Out::Null,
        },
        "path_length" => Out::F(path_length(&path(0))?),
        "path_add" => {
            let (a, b) = (path(0), path(1));
            if a.closed || b.closed {
                return Ok(Out::Null);
            }
            path_of(a.closed, [a.p, b.p].concat())
        }
        "path_add_pt" => moved(path(0), |q| point_add_point(q, pt(1)))?,
        "path_sub_pt" => moved(path(0), |q| point_sub_point(q, pt(1)))?,
        "path_mul_pt" => moved(path(0), |q| point_mul_point(q, pt(1)))?,
        "path_div_pt" => moved(path(0), |q| point_div_point(q, pt(1)))?,
        "path_poly" => {
            let p = path(0);
            if !p.closed {
                return Err(Refusal::new(
                    "22023",
                    "open path cannot be converted to polygon",
                ));
            }
            polygon(p.p.to_vec())
        }
        "poly_left" => Out::B(make_bound_box(poly(0)).high.x < make_bound_box(poly(1)).low.x),
        "poly_overleft" => Out::B(make_bound_box(poly(0)).high.x <= make_bound_box(poly(1)).high.x),
        "poly_right" => Out::B(make_bound_box(poly(0)).low.x > make_bound_box(poly(1)).high.x),
        "poly_overright" => Out::B(make_bound_box(poly(0)).low.x >= make_bound_box(poly(1)).low.x),
        "poly_below" => Out::B(make_bound_box(poly(0)).high.y < make_bound_box(poly(1)).low.y),
        "poly_overbelow" => {
            Out::B(make_bound_box(poly(0)).high.y <= make_bound_box(poly(1)).high.y)
        }
        "poly_above" => Out::B(make_bound_box(poly(0)).low.y > make_bound_box(poly(1)).high.y),
        "poly_overabove" => Out::B(make_bound_box(poly(0)).low.y >= make_bound_box(poly(1)).low.y),
        "poly_same" => Out::B(poly(0).len() == poly(1).len() && plist_same(poly(0), poly(1))),
        "poly_overlap" => Out::B(poly_overlap(poly(0), poly(1))?),
        "poly_contain" => Out::B(poly_contain_poly(poly(0), poly(1))?),
        "poly_contained" => Out::B(poly_contain_poly(poly(1), poly(0))?),
        "poly_distance" => match poly_distance(poly(0), poly(1))? {
            Some(d) => Out::F(d),
            None => Out::Null,
        },
        "poly_npoints" => Out::I(poly(0).len() as i32),
        "poly_center" => point(poly_to_circle(poly(0))?.center),
        "poly_box" => boxed(make_bound_box(poly(0))),
        "poly_path" => path_of(true, poly(0).to_vec()),
        "poly_circle" => circled(poly_to_circle(poly(0))?),
        "circle_same" => {
            let (a, b) = (circle(0), circle(1));
            Out::B(
                ((a.radius.is_nan() && b.radius.is_nan()) || fp_eq(a.radius, b.radius))
                    && point_eq_point(a.center, b.center),
            )
        }
        "circle_overlap" => {
            let (a, b) = (circle(0), circle(1));
            Out::B(fp_le(
                point_dt(a.center, b.center)?,
                float8_pl(a.radius, b.radius)?,
            ))
        }
        "circle_overleft" => {
            let (a, b) = (circle(0), circle(1));
            Out::B(fp_le(
                float8_pl(a.center.x, a.radius)?,
                float8_pl(b.center.x, b.radius)?,
            ))
        }
        "circle_left" => {
            let (a, b) = (circle(0), circle(1));
            Out::B(fp_lt(
                float8_pl(a.center.x, a.radius)?,
                float8_mi(b.center.x, b.radius)?,
            ))
        }
        "circle_right" => {
            let (a, b) = (circle(0), circle(1));
            Out::B(fp_gt(
                float8_mi(a.center.x, a.radius)?,
                float8_pl(b.center.x, b.radius)?,
            ))
        }
        "circle_overright" => {
            let (a, b) = (circle(0), circle(1));
            Out::B(fp_ge(
                float8_mi(a.center.x, a.radius)?,
                float8_mi(b.center.x, b.radius)?,
            ))
        }
        "circle_contained" => {
            let (a, b) = (circle(0), circle(1));
            Out::B(fp_le(
                point_dt(a.center, b.center)?,
                float8_mi(b.radius, a.radius)?,
            ))
        }
        "circle_contain" => {
            let (a, b) = (circle(0), circle(1));
            Out::B(fp_le(
                point_dt(a.center, b.center)?,
                float8_mi(a.radius, b.radius)?,
            ))
        }
        "circle_below" => {
            let (a, b) = (circle(0), circle(1));
            Out::B(fp_lt(
                float8_pl(a.center.y, a.radius)?,
                float8_mi(b.center.y, b.radius)?,
            ))
        }
        "circle_above" => {
            let (a, b) = (circle(0), circle(1));
            Out::B(fp_gt(
                float8_mi(a.center.y, a.radius)?,
                float8_pl(b.center.y, b.radius)?,
            ))
        }
        "circle_overbelow" => {
            let (a, b) = (circle(0), circle(1));
            Out::B(fp_le(
                float8_pl(a.center.y, a.radius)?,
                float8_pl(b.center.y, b.radius)?,
            ))
        }
        "circle_overabove" => {
            let (a, b) = (circle(0), circle(1));
            Out::B(fp_ge(
                float8_mi(a.center.y, a.radius)?,
                float8_mi(b.center.y, b.radius)?,
            ))
        }
        "circle_eq" => Out::B(fp_eq(circle_ar(circle(0))?, circle_ar(circle(1))?)),
        "circle_ne" => Out::B(fp_ne(circle_ar(circle(0))?, circle_ar(circle(1))?)),
        "circle_lt" => Out::B(fp_lt(circle_ar(circle(0))?, circle_ar(circle(1))?)),
        "circle_gt" => Out::B(fp_gt(circle_ar(circle(0))?, circle_ar(circle(1))?)),
        "circle_le" => Out::B(fp_le(circle_ar(circle(0))?, circle_ar(circle(1))?)),
        "circle_ge" => Out::B(fp_ge(circle_ar(circle(0))?, circle_ar(circle(1))?)),
        "circle_add_pt" => circled(Circle {
            center: point_add_point(circle(0).center, pt(1))?,
            radius: circle(0).radius,
        }),
        "circle_sub_pt" => circled(Circle {
            center: point_sub_point(circle(0).center, pt(1))?,
            radius: circle(0).radius,
        }),
        "circle_mul_pt" => circled(Circle {
            center: point_mul_point(circle(0).center, pt(1))?,
            radius: float8_mul(circle(0).radius, pg_hypot(pt(1).x, pt(1).y)?)?,
        }),
        "circle_div_pt" => circled(Circle {
            center: point_div_point(circle(0).center, pt(1))?,
            radius: float8_div(circle(0).radius, pg_hypot(pt(1).x, pt(1).y)?)?,
        }),
        "circle_area" => Out::F(circle_ar(circle(0))?),
        "circle_diameter" => Out::F(float8_mul(circle(0).radius, 2.0)?),
        "circle_radius" => Out::F(circle(0).radius),
        "circle_distance" => {
            let (a, b) = (circle(0), circle(1));
            dist(float8_mi(
                point_dt(a.center, b.center)?,
                float8_pl(a.radius, b.radius)?,
            )?)
        }
        "circle_center" => point(circle(0).center),
        "circle_box" => boxed(circle_box(circle(0))?),
        "circle_poly" => polygon(circle_poly(int(0), circle(1))?),
        "polygon_circle" => polygon(circle_poly(12, circle(0))?),
        "cr_circle" => circled(Circle {
            center: pt(0),
            radius: float(1),
        }),
        _ => unreachable!("{name} is not a geometric function"),
    })
}

// ---------------------------------------------------------------------------------------------
// The operators

/// pg_operator's operators of the geometric types: symbol as sqlparser writes it, left operand
/// (None of a prefix operator), right operand, proc.
const OPERATORS: &[(&str, Option<Geo>, Geo, &str)] = &[
    ("#", None, H, "path_npoints"),
    ("#", None, Y, "poly_npoints"),
    ("?-", None, L, "line_horizontal"),
    ("?-", None, S, "lseg_horizontal"),
    ("?|", None, L, "line_vertical"),
    ("?|", None, S, "lseg_vertical"),
    ("@-@", None, S, "lseg_length"),
    ("@-@", None, H, "path_length"),
    ("@@", None, B, "box_center"),
    ("@@", None, C, "circle_center"),
    ("@@", None, S, "lseg_center"),
    ("@@", None, Y, "poly_center"),
    ("#", Some(B), B, "box_intersect"),
    ("&&", Some(B), B, "box_overlap"),
    ("&<", Some(B), B, "box_overleft"),
    ("&<|", Some(B), B, "box_overbelow"),
    ("&>", Some(B), B, "box_overright"),
    ("*", Some(B), P, "box_mul"),
    ("+", Some(B), P, "box_add"),
    ("-", Some(B), P, "box_sub"),
    ("/", Some(B), P, "box_div"),
    ("<", Some(B), B, "box_lt"),
    ("<->", Some(B), B, "box_distance"),
    ("<->", Some(B), S, "dist_bs"),
    ("<->", Some(B), P, "dist_bp"),
    ("<<", Some(B), B, "box_left"),
    ("<<|", Some(B), B, "box_below"),
    ("<=", Some(B), B, "box_le"),
    ("<@", Some(B), B, "box_contained"),
    ("<^", Some(B), B, "box_below_eq"),
    ("=", Some(B), B, "box_eq"),
    (">", Some(B), B, "box_gt"),
    (">=", Some(B), B, "box_ge"),
    (">>", Some(B), B, "box_right"),
    (">^", Some(B), B, "box_above_eq"),
    ("?#", Some(B), B, "box_overlap"),
    ("@>", Some(B), B, "box_contain"),
    ("@>", Some(B), P, "box_contain_pt"),
    ("|&>", Some(B), B, "box_overabove"),
    ("|>>", Some(B), B, "box_above"),
    ("~=", Some(B), B, "box_same"),
    ("&&", Some(C), C, "circle_overlap"),
    ("&<", Some(C), C, "circle_overleft"),
    ("&<|", Some(C), C, "circle_overbelow"),
    ("&>", Some(C), C, "circle_overright"),
    ("*", Some(C), P, "circle_mul_pt"),
    ("+", Some(C), P, "circle_add_pt"),
    ("-", Some(C), P, "circle_sub_pt"),
    ("/", Some(C), P, "circle_div_pt"),
    ("<", Some(C), C, "circle_lt"),
    ("<->", Some(C), C, "circle_distance"),
    ("<->", Some(C), P, "dist_cpoint"),
    ("<->", Some(C), Y, "dist_cpoly"),
    ("<<", Some(C), C, "circle_left"),
    ("<<|", Some(C), C, "circle_below"),
    ("<=", Some(C), C, "circle_le"),
    ("<>", Some(C), C, "circle_ne"),
    ("<@", Some(C), C, "circle_contained"),
    ("=", Some(C), C, "circle_eq"),
    (">", Some(C), C, "circle_gt"),
    (">=", Some(C), C, "circle_ge"),
    (">>", Some(C), C, "circle_right"),
    ("@>", Some(C), C, "circle_contain"),
    ("@>", Some(C), P, "circle_contain_pt"),
    ("|&>", Some(C), C, "circle_overabove"),
    ("|>>", Some(C), C, "circle_above"),
    ("~=", Some(C), C, "circle_same"),
    ("#", Some(L), L, "line_interpt"),
    ("##", Some(L), S, "close_ls"),
    ("<->", Some(L), L, "line_distance"),
    ("<->", Some(L), S, "dist_ls"),
    ("<->", Some(L), P, "dist_lp"),
    ("=", Some(L), L, "line_eq"),
    ("?#", Some(L), B, "inter_lb"),
    ("?#", Some(L), L, "line_intersect"),
    ("?-|", Some(L), L, "line_perp"),
    ("?||", Some(L), L, "line_parallel"),
    ("#", Some(S), S, "lseg_interpt"),
    ("##", Some(S), B, "close_sb"),
    ("##", Some(S), S, "close_lseg"),
    ("<", Some(S), S, "lseg_lt"),
    ("<->", Some(S), B, "dist_sb"),
    ("<->", Some(S), L, "dist_sl"),
    ("<->", Some(S), S, "lseg_distance"),
    ("<->", Some(S), P, "dist_sp"),
    ("<=", Some(S), S, "lseg_le"),
    ("<>", Some(S), S, "lseg_ne"),
    ("<@", Some(S), B, "on_sb"),
    ("<@", Some(S), L, "on_sl"),
    ("=", Some(S), S, "lseg_eq"),
    (">", Some(S), S, "lseg_gt"),
    (">=", Some(S), S, "lseg_ge"),
    ("?#", Some(S), B, "inter_sb"),
    ("?#", Some(S), L, "inter_sl"),
    ("?#", Some(S), S, "lseg_intersect"),
    ("?-|", Some(S), S, "lseg_perp"),
    ("?||", Some(S), S, "lseg_parallel"),
    ("*", Some(H), P, "path_mul_pt"),
    ("+", Some(H), H, "path_add"),
    ("+", Some(H), P, "path_add_pt"),
    ("-", Some(H), P, "path_sub_pt"),
    ("/", Some(H), P, "path_div_pt"),
    ("<", Some(H), H, "path_n_lt"),
    ("<->", Some(H), H, "path_distance"),
    ("<->", Some(H), P, "dist_pathp"),
    ("<=", Some(H), H, "path_n_le"),
    ("=", Some(H), H, "path_n_eq"),
    (">", Some(H), H, "path_n_gt"),
    (">=", Some(H), H, "path_n_ge"),
    ("?#", Some(H), H, "path_inter"),
    ("@>", Some(H), P, "path_contain_pt"),
    ("##", Some(P), B, "close_pb"),
    ("##", Some(P), L, "close_pl"),
    ("##", Some(P), S, "close_ps"),
    ("*", Some(P), P, "point_mul"),
    ("+", Some(P), P, "point_add"),
    ("-", Some(P), P, "point_sub"),
    ("/", Some(P), P, "point_div"),
    ("<->", Some(P), B, "dist_pb"),
    ("<->", Some(P), C, "dist_pc"),
    ("<->", Some(P), L, "dist_pl"),
    ("<->", Some(P), S, "dist_ps"),
    ("<->", Some(P), H, "dist_ppath"),
    ("<->", Some(P), P, "point_distance"),
    ("<->", Some(P), Y, "dist_ppoly"),
    ("<<", Some(P), P, "point_left"),
    ("<<|", Some(P), P, "point_below"),
    ("<>", Some(P), P, "point_ne"),
    ("<@", Some(P), B, "on_pb"),
    ("<@", Some(P), C, "pt_contained_circle"),
    ("<@", Some(P), L, "on_pl"),
    ("<@", Some(P), S, "on_ps"),
    ("<@", Some(P), H, "on_ppath"),
    ("<@", Some(P), Y, "pt_contained_poly"),
    ("<^", Some(P), P, "point_below"),
    (">>", Some(P), P, "point_right"),
    (">^", Some(P), P, "point_above"),
    ("?-", Some(P), P, "point_horiz"),
    ("?|", Some(P), P, "point_vert"),
    ("|>>", Some(P), P, "point_above"),
    ("~=", Some(P), P, "point_eq"),
    ("&&", Some(Y), Y, "poly_overlap"),
    ("&<", Some(Y), Y, "poly_overleft"),
    ("&<|", Some(Y), Y, "poly_overbelow"),
    ("&>", Some(Y), Y, "poly_overright"),
    ("<->", Some(Y), C, "dist_polyc"),
    ("<->", Some(Y), P, "dist_polyp"),
    ("<->", Some(Y), Y, "poly_distance"),
    ("<<", Some(Y), Y, "poly_left"),
    ("<<|", Some(Y), Y, "poly_below"),
    ("<@", Some(Y), Y, "poly_contained"),
    (">>", Some(Y), Y, "poly_right"),
    ("@>", Some(Y), P, "poly_contain_pt"),
    ("@>", Some(Y), Y, "poly_contain"),
    ("|&>", Some(Y), Y, "poly_overabove"),
    ("|>>", Some(Y), Y, "poly_above"),
    ("~=", Some(Y), Y, "poly_same"),
];

/// The binary operators no type but the geometric ones has.
pub(crate) const GEOMETRIC_ONLY: &[&str] = &[
    "~=", "##", "?#", "?-", "?-|", "?||", "<^", ">^", "<<|", "|>>", "&<|", "|&>",
];

/// Those of PROCS pg_proc names otherwise, whose functions SQL calls by the names NAMES gives:
/// `area`, not `box_area`.
const PROSRC_ONLY: &[&str] = &[
    "box_area",
    "box_circle",
    "box_diagonal",
    "box_height",
    "box_poly",
    "box_width",
    "boxes_bound_box",
    "circle_area",
    "circle_box",
    "circle_diameter",
    "circle_poly",
    "circle_radius",
    "construct_point",
    "cr_circle",
    "line_construct_pp",
    "lseg_construct",
    "path_area",
    "path_close",
    "path_isclosed",
    "path_isopen",
    "path_open",
    "path_poly",
    "point_box",
    "point_slope",
    "points_box",
    "poly_box",
    "poly_circle",
    "poly_path",
];

/// An operand to Postgres's operator resolution.
#[derive(Clone, Copy, PartialEq)]
enum Operand {
    Geo(Geo),
    /// A string literal, NULL or a parameter of no type: of the type the operator takes.
    Unknown,
    Other,
}

/// How Postgres's oper_select_candidate resolves `op` among the geometric operators of
/// `left` and `right` (left None of a prefix operator): the proc and the types its operands are
/// read as; Err of 42883 (none) or 42725 (more than one).
fn resolve(op: &str, left: Option<Operand>, right: Operand) -> Result<&'static str, &'static str> {
    let candidates = || {
        OPERATORS
            .iter()
            .filter(|o| o.0 == op && o.1.is_some() == left.is_some())
    };
    let fits = |param: Option<Geo>, arg: Option<Operand>| match (param, arg) {
        (Some(p), Some(Operand::Geo(a))) => p == a,
        (Some(_), Some(Operand::Unknown)) => true,
        (None, None) => true,
        _ => false,
    };
    let fitting: Vec<_> = candidates()
        .filter(|o| fits(o.1, left) && fits(Some(o.2), Some(right)))
        .collect();
    // binary_oper_exact: an unknown beside a known type is first read as that type.
    let known = match (left, right) {
        (Some(Operand::Geo(g)), Operand::Unknown) | (Some(Operand::Unknown), Operand::Geo(g)) => {
            Some(g)
        }
        _ => None,
    };
    if let Some(g) = known
        && let Some(exact) = fitting.iter().find(|o| o.1 == Some(g) && o.2 == g)
    {
        return Ok(exact.3);
    }
    // anyelement <@ anyrange and <@ anymultirange, anyrange @> anyelement and anymultirange @>
    // anyelement take any type beside an unknown.
    let polymorphic = match (op, left, right) {
        ("<@", Some(Operand::Geo(_)), Operand::Unknown)
        | ("@>", Some(Operand::Unknown), Operand::Geo(_)) => 2,
        _ => 0,
    };
    match (fitting.as_slice(), polymorphic) {
        ([one], 0) => Ok(one.3),
        ([], 0) => Err("42883"),
        _ => Err("42725"),
    }
}

/// The geometric operators of the binary operators, an unknown beside a geometric operand
/// read as the type the operator takes, as Postgres resolves them; neither operand geometric,
/// the others' planning, but for the operators only the geometric types have.
#[derive(Debug)]
struct Operators;

impl ExprPlanner for Operators {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> DfResult<PlannerResult<RawBinaryExpr>> {
        let op = expr.op.to_string();
        let (left, right) = (operand(&expr.left, schema), operand(&expr.right, schema));
        let geometric = [left, right].iter().any(|o| matches!(o, Operand::Geo(_)));
        // `<->` of two unknowns, which tsquery's and pgvector's are candidates for too: not
        // unique, as the geometric ones' alone are.
        let unknowns = left == Operand::Unknown && right == Operand::Unknown && op == "<->";
        // Of the others' operators (`point || text` is anynonarray's), and of the operators
        // others have too where no operand is geometric (`'1' + '2'`, a vector's `<->`).
        if !OPERATORS.iter().any(|o| o.0 == op && o.1.is_some())
            || (!geometric && !unknowns && !GEOMETRIC_ONLY.contains(&op.as_str()))
        {
            return Ok(PlannerResult::Original(expr));
        }
        match operator_call(&op, expr.left, left, expr.right, right, schema) {
            Ok(call) => Ok(PlannerResult::Planned(call)),
            Err(NoOperator { code, left, right }) => Err(match code {
                "42883" => crate::resolution::no_binary_operator(&left, &op, &right),
                _ => crate::resolution::not_unique_operator(&left, &op, &right),
            }),
        }
    }
}

/// Postgres's refusal of a geometric operator: `code` 42883 (none) or 42725 (more than one) of
/// operands of the types named.
pub(crate) struct NoOperator {
    pub code: &'static str,
    pub left: String,
    pub right: String,
}

/// The name Postgres gives `o`'s type in a refusal.
fn operand_name(o: Operand, e: &Expr, schema: &DFSchema) -> String {
    match o {
        Operand::Geo(g) => g.name().to_owned(),
        Operand::Unknown => "unknown".to_owned(),
        Operand::Other => match crate::resolution::declared_arg(e, schema) {
            crate::resolution::Arg::Typed(ty) => crate::pgcatalog::type_display(&ty),
            _ => "unknown".to_owned(),
        },
    }
}

/// `left op right` of the operands `l` and `r` as `resolve` resolves it: the call of its proc.
fn operator_call(
    op: &str,
    left: Expr,
    l: Operand,
    right: Expr,
    r: Operand,
    schema: &DFSchema,
) -> Result<Expr, NoOperator> {
    match resolve(op, Some(l), r) {
        Ok(proc) => {
            let (_, params, _) =
                proc_named(proc).expect("an operator's proc is a geometric function");
            let left = as_param(left, l, params[0]);
            let right = as_param(right, r, params[1]);
            Ok(call_of(proc, vec![left, right]))
        }
        Err(code) => Err(NoOperator {
            code,
            left: operand_name(l, &left, schema),
            right: operand_name(r, &right, schema),
        }),
    }
}

/// `left op right` of a comparison Postgres resolves as an operator but SQL does not write as
/// one (IN's `=` and `<>`, BETWEEN's, NULLIF's, a simple CASE's, IS DISTINCT FROM's `=`), where
/// an operand is geometric: the call of the geometric operator, as the planner makes of `op`
/// written (`Operators`). None where neither operand is geometric.
pub(crate) fn comparison(
    op: &str,
    left: Expr,
    right: Expr,
    schema: &DFSchema,
) -> Option<Result<Expr, NoOperator>> {
    let (l, r) = (operand(&left, schema), operand(&right, schema));
    if ![l, r].iter().any(|o| matches!(o, Operand::Geo(_))) {
        return None;
    }
    Some(operator_call(op, left, l, right, r, schema))
}

/// Whether Postgres finds the geometric operator `op` of operands of types `l` and `r` (None:
/// unknown), where one is geometric: Err the SQLSTATE of its refusal, 42883 or 42725; None
/// where neither is geometric.
pub(crate) fn operator_of(
    op: &str,
    l: Option<&tokio_postgres::types::Type>,
    r: Option<&tokio_postgres::types::Type>,
) -> Option<Result<(), &'static str>> {
    let operand = |t: Option<&tokio_postgres::types::Type>| match t.map(Geo::of_wire) {
        None => Operand::Unknown,
        Some(Some((g, false))) => Operand::Geo(g),
        Some(_) => Operand::Other,
    };
    let (l, r) = (operand(l), operand(r));
    if ![l, r].iter().any(|o| matches!(o, Operand::Geo(_))) {
        return None;
    }
    Some(resolve(op, Some(l), r).map(|_| ()))
}

/// The geometric type of `e`, of those Postgres's resolution reads an unknown beside as it.
pub(crate) fn geometric(e: &Expr, schema: &DFSchema) -> Option<Geo> {
    match operand(e, schema) {
        Operand::Geo(g) => Some(g),
        _ => None,
    }
}

/// `e`, an operand of the resolved `param`: an unknown read as its type, a cast to one marked
/// as it (a cast's field is its operand's, without the mark: cast_output_field).
fn as_param(e: Expr, operand: Operand, param: Ty) -> Expr {
    let G(g) = param else {
        return e;
    };
    match (operand, &e) {
        (Operand::Unknown, _) => crate::pgtypes::typed(
            Expr::Cast(Cast {
                expr: Box::new(e),
                field: Arc::new(g.field("")),
            }),
            g.name(),
        ),
        (_, Expr::Cast(_) | Expr::TryCast(_)) => crate::pgtypes::typed(e, g.name()),
        _ => e,
    }
}

fn operand(e: &Expr, schema: &DFSchema) -> Operand {
    use crate::resolution::Arg;
    match crate::resolution::declared_arg(e, schema) {
        Arg::Typed(ty) => match Geo::of_wire(&ty) {
            Some((g, false)) => Operand::Geo(g),
            _ => Operand::Other,
        },
        Arg::Unknown | Arg::Untyped => Operand::Unknown,
    }
}

fn call_of(name: &'static str, args: Vec<Expr>) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(proc_udf(name)), args))
}

/// The function of the proc `name` alone, which an operator calls.
fn proc_udf(name: &'static str) -> ScalarUDF {
    ScalarUDF::new_from_impl(GeoFn {
        name,
        procs: vec![name],
        inner: None,
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

// ---------------------------------------------------------------------------------------------
// The functions as UDFs

/// A function of geometric values: a proc (point_add), or a SQL name (area) of the procs of
/// its arguments' types, which procs.rs has chosen and cast the arguments to. `length` takes
/// the others' arguments to the function it is registered over.
#[derive(Debug, PartialEq, Eq, Hash)]
struct GeoFn {
    name: &'static str,
    procs: Vec<&'static str>,
    inner: Option<Arc<ScalarUDF>>,
    signature: Signature,
}

/// The type an argument's field holds, of those the functions take.
fn arg_ty(field: &Field) -> Option<Ty> {
    if let Some(g) = crate::pgtypes::geo(field) {
        return Some(G(g));
    }
    match field.data_type() {
        DataType::Float64 | DataType::Float32 | DataType::Decimal128(..) => Some(F),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => Some(I),
        DataType::Boolean => Some(Bool),
        _ => None,
    }
}

impl GeoFn {
    /// The proc of `fields`' types: its name, parameters and result; None where an argument
    /// is no geometric value its procs take.
    fn proc(&self, fields: &[FieldRef]) -> Option<&'static (&'static str, &'static [Ty], Ty)> {
        let fits = |&&(_, params, _): &&(&str, &[Ty], Ty)| {
            params.len() == fields.len()
                && params
                    .iter()
                    .zip(fields)
                    .all(|(p, f)| match (p, arg_ty(f)) {
                        (G(p), Some(G(a))) => *p == a,
                        // A constant of a filter a leaf worker runs: datafusion-proto sends a
                        // literal without its field's metadata (to_proto's
                        // `Expr::Literal(value, _)`), so `c && circle '<(0,0),1>'` arrives as
                        // circle_overlap(circle, Utf8). The aggregator resolved the types already.
                        (G(_), None) => f.data_type().is_null() || f.data_type() == &DataType::Utf8,
                        // NULL, of no type.
                        (_, None) => f.data_type().is_null(),
                        (_, Some(G(_))) => false,
                        (_, Some(_)) => true,
                    })
        };
        let mut found = self.procs.iter().filter_map(|p| proc_named(p)).filter(fits);
        match (found.next(), found.next()) {
            (Some(one), None) => Some(one),
            _ => None,
        }
    }

    /// The type this function is named for, of an argument of that type: Postgres's coercion
    /// of it (`box('(1,1),(0,0)')`, resolution.rs), the value as it is.
    fn coercion(&self, fields: &[FieldRef]) -> Option<Geo> {
        match fields {
            [field] => Geo::of(self.name).filter(|&g| crate::pgtypes::geo(field) == Some(g)),
            _ => None,
        }
    }

    fn not_found(&self, fields: &[FieldRef]) -> DataFusionError {
        let types: Vec<String> = (fields.iter())
            .map(|f| match arg_ty(f) {
                Some(G(g)) => g.name().to_owned(),
                _ => crate::server::pg_type(f)
                    .map_or_else(|| f.data_type().to_string(), |t| t.name().to_owned()),
            })
            .collect();
        DataFusionError::Plan(format!(
            "function {}({}) does not exist",
            self.name,
            types.join(", ")
        ))
    }
}

fn result_field(name: &str, ty: Ty) -> Field {
    match ty {
        G(g) => g.field(name),
        F => Field::new(name, DataType::Float64, true),
        I => Field::new(name, DataType::Int32, true),
        Bool => Field::new(name, DataType::Boolean, true),
    }
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

impl ScalarUDFImpl for GeoFn {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        match &self.inner {
            Some(inner) => inner.coerce_types(types),
            None => Ok(types.to_vec()),
        }
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        datafusion::common::internal_err!("return_field_from_args is used instead")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        if let Some(g) = self.coercion(args.arg_fields) {
            return Ok(Arc::new(g.field(self.name)));
        }
        match (self.proc(args.arg_fields), &self.inner) {
            (Some((_, _, ret)), _) => Ok(Arc::new(result_field(self.name, *ret))),
            (None, Some(inner)) => inner.return_field_from_args(args),
            (None, None) => Err(self.not_found(args.arg_fields)),
        }
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        if self.coercion(&args.arg_fields).is_some() {
            return Ok(args.args.remove(0));
        }
        let proc = match (self.proc(&args.arg_fields), &self.inner) {
            (Some(proc), _) => proc,
            (None, Some(inner)) => return inner.invoke_with_args(args),
            (None, None) => return Err(self.not_found(&args.arg_fields)),
        };
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let output = invoke(proc, &arrays, rows)?;
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

/// `proc` of the rows of `arrays`, its arguments: NULL of a NULL argument, as the procs are
/// strict, and where the proc returns NULL.
fn invoke(proc: &(&str, &[Ty], Ty), arrays: &[ArrayRef], rows: usize) -> DfResult<ArrayRef> {
    let &(name, params, ret) = proc;
    let columns: Vec<ArrayRef> = (params.iter().zip(arrays))
        .map(|(p, a)| match p {
            G(_) => cast(a, &DataType::Utf8),
            F => cast(a, &DataType::Float64),
            I => cast(a, &DataType::Int32),
            Bool => cast(a, &DataType::Boolean),
        })
        .collect::<Result<_, _>>()?;
    let mut out = Builder::new(ret, rows);
    for row in 0..rows {
        if columns.iter().any(|c| c.is_null(row)) {
            out.null();
            continue;
        }
        let values = (params.iter().zip(&columns))
            .map(|(p, c)| {
                Ok(match p {
                    G(g) => Arg::G(crate::geo::parse(*g, c.as_string::<i32>().value(row))?),
                    F => Arg::F(c.as_primitive::<Float64Type>().value(row)),
                    I => Arg::I(c.as_primitive::<Int32Type>().value(row)),
                    Bool => unreachable!("no proc takes a boolean"),
                })
            })
            .collect::<R<Vec<_>>>()
            .map_err(refusal)?;
        out.push(call(name, &values).map_err(refusal)?);
    }
    Ok(out.finish())
}

enum Builder {
    G(StringBuilder),
    F(Float64Builder),
    I(Int32Builder),
    B(BooleanBuilder),
}

impl Builder {
    fn new(ty: Ty, rows: usize) -> Self {
        match ty {
            G(_) => Self::G(StringBuilder::with_capacity(rows, rows * 16)),
            F => Self::F(Float64Builder::with_capacity(rows)),
            I => Self::I(Int32Builder::with_capacity(rows)),
            Bool => Self::B(BooleanBuilder::with_capacity(rows)),
        }
    }

    fn null(&mut self) {
        match self {
            Self::G(b) => b.append_null(),
            Self::F(b) => b.append_null(),
            Self::I(b) => b.append_null(),
            Self::B(b) => b.append_null(),
        }
    }

    fn push(&mut self, out: Out) {
        match (self, out) {
            (b, Out::Null) => b.null(),
            (Self::G(b), Out::G(v)) => b.append_value(v.text()),
            (Self::F(b), Out::F(v)) => b.append_value(v),
            (Self::I(b), Out::I(v)) => b.append_value(v),
            (Self::B(b), Out::B(v)) => b.append_value(v),
            _ => unreachable!("a proc's result is of its type"),
        }
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::G(mut b) => Arc::new(b.finish()),
            Self::F(mut b) => Arc::new(b.finish()),
            Self::I(mut b) => Arc::new(b.finish()),
            Self::B(mut b) => Arc::new(b.finish()),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Prefix operators

const PREFIX: &str = "strata_geo_prefix";

/// strata_geo_prefix(op, line, column, operand): a prefix operator (`# path`, `@@ box`), which
/// the planner makes of sqlparser's unary operators (vendor's unary_op.rs) with the place of its
/// operand, resolved as Postgres resolves it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Prefix {
    signature: Signature,
}

impl Prefix {
    fn proc(
        args: &[Option<&ScalarValue>],
        fields: &[FieldRef],
    ) -> Result<&'static str, (&'static str, String, String)> {
        let op = match args.first().copied().flatten() {
            Some(ScalarValue::Utf8(Some(op))) => op.clone(),
            _ => String::new(),
        };
        let field = &fields[3];
        let value = args.get(3).copied().flatten();
        let (right, ty) = match crate::resolution::typed_arg(field, value) {
            Some(ty) => match Geo::of_wire(&ty) {
                Some((g, false)) => (Operand::Geo(g), g.name().to_owned()),
                _ => (Operand::Other, crate::pgcatalog::type_display(&ty)),
            },
            None => (Operand::Unknown, "unknown".to_owned()),
        };
        resolve(&op, None, right).map_err(|code| (code, op, ty))
    }
}

impl ScalarUDFImpl for Prefix {
    fn name(&self) -> &str {
        PREFIX
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok(types.to_vec())
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        datafusion::common::internal_err!("return_field_from_args is used instead")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        match Self::proc(args.scalar_arguments, args.arg_fields) {
            Ok(proc) => {
                let (_, _, ret) =
                    proc_named(proc).expect("an operator's proc is a geometric function");
                Ok(Arc::new(result_field(PREFIX, *ret)))
            }
            Err((code, op, ty)) => Err(crate::resolution::no_prefix_operator(
                code, &op, &ty, &args, 1,
            )),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalars: Vec<Option<ScalarValue>> = (args.args.iter())
            .map(|a| match a {
                ColumnarValue::Scalar(s) => Some(s.clone()),
                ColumnarValue::Array(_) => None,
            })
            .collect();
        let refs: Vec<Option<&ScalarValue>> = scalars.iter().map(Option::as_ref).collect();
        let Ok(proc) = Self::proc(&refs, &args.arg_fields) else {
            return datafusion::common::internal_err!("{PREFIX} resolves as it plans");
        };
        let proc = proc_named(proc).expect("an operator's proc is a geometric function");
        let scalar = matches!(args.args[3], ColumnarValue::Scalar(_));
        let rows = if scalar { 1 } else { args.number_rows };
        let operand = args.args[3].to_array(rows)?;
        let output = invoke(proc, &[operand], rows)?;
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

// ---------------------------------------------------------------------------------------------
// ANY and ALL of an array

const ARRAY_OP: &str = "strata_geo_array_op";

/// strata_geo_array_op(op, all, x, array, subquery, x_type, element_type): `x op ANY (array)`,
/// ALL where `all`, of a geometric `x` or array, or with `subquery` of the array_agg of a
/// subquery's values (vendor's geometric_subquery, NULL of no rows), which the planner makes of
/// it (vendor's AnyOp) once strata_comparison has refused what Postgres finds no operator of:
/// ExecEvalScalarArrayOp's, each element compared by the operator's proc, where DataFusion's
/// array_has and array_min would compare the texts. The types are literals (`""` of an unknown):
/// a worker's fields of a constant array have lost its element's mark.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ArrayOp {
    signature: Signature,
}

/// A proc of PROCS: its name, parameters and result.
type Proc = (&'static str, &'static [Ty], Ty);

impl ArrayOp {
    /// The proc of `x op element` and whether the quantifier is ALL.
    fn proc(args: &[Option<&ScalarValue>]) -> DfResult<(&'static Proc, bool)> {
        let text = |k: usize| match args.get(k) {
            Some(Some(ScalarValue::Utf8(Some(text)))) => Some(text.as_str()),
            _ => None,
        };
        let (Some(op), Some(Some(ScalarValue::Boolean(Some(all)))), Some(x), Some(element)) =
            (text(0), args.get(1), text(5), text(6))
        else {
            return datafusion::common::plan_err!(
                "{ARRAY_OP} takes an operator, a quantifier and the operands' types"
            );
        };
        let operand = |name: &str| match Geo::of(name) {
            Some(g) => Operand::Geo(g),
            None => Operand::Unknown,
        };
        match resolve(op, Some(operand(x)), operand(element)) {
            Ok(proc) => Ok((
                proc_named(proc).expect("an operator's proc is a geometric function"),
                *all,
            )),
            Err(_) => datafusion::common::internal_err!(
                "{ARRAY_OP} of an operator strata_comparison refuses"
            ),
        }
    }
}

/// The elements of `array`, of any dimensions, in order: NULL or their text.
fn elements(array: &ArrayRef, out: &mut Vec<Option<String>>) {
    match array.as_list_opt::<i32>() {
        Some(list) => (0..list.len())
            .filter(|&i| list.is_valid(i))
            .for_each(|i| elements(&list.value(i), out)),
        None => {
            let texts = array.as_string::<i32>();
            out.extend((0..texts.len()).map(|i| texts.is_valid(i).then(|| texts.value(i).into())));
        }
    }
}

impl ScalarUDFImpl for ArrayOp {
    fn name(&self) -> &str {
        ARRAY_OP
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok(types.to_vec())
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        Self::proc(args.scalar_arguments)?;
        Ok(Arc::new(Field::new(ARRAY_OP, DataType::Boolean, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalars: Vec<Option<ScalarValue>> = (args.args.iter())
            .map(|a| match a {
                ColumnarValue::Scalar(s) => Some(s.clone()),
                ColumnarValue::Array(_) => None,
            })
            .collect();
        let refs: Vec<Option<&ScalarValue>> = scalars.iter().map(Option::as_ref).collect();
        let (&(name, params, _), all) = Self::proc(&refs)?;
        let (G(xg), G(eg)) = (params[0], params[1]) else {
            unreachable!("a comparison's proc takes geometric operands")
        };
        let scalar = args.args[2..]
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let x = cast(&args.args[2].to_array(rows)?, &DataType::Utf8)?;
        let x = x.as_string::<i32>();
        let arrays = args.args[3].to_array(rows)?;
        let lists = arrays.as_list_opt::<i32>();
        // The array_agg of a subquery's values: NULL of no rows.
        let subquery = matches!(
            args.args.get(4),
            Some(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))))
        );
        let mut out = BooleanBuilder::with_capacity(rows);
        for row in 0..rows {
            let Some(list) = lists.filter(|l| l.is_valid(row)) else {
                match subquery {
                    true => out.append_value(all),
                    false => out.append_null(),
                }
                continue;
            };
            let mut items = Vec::new();
            elements(&list.value(row), &mut items);
            // An empty array decides before x is looked at, NULL or not.
            if items.is_empty() {
                out.append_value(all);
                continue;
            }
            if x.is_null(row) {
                out.append_null();
                continue;
            }
            let left = Arg::G(crate::geo::parse(xg, x.value(row)).map_err(refusal)?);
            let mut nulls = false;
            let mut decided = None;
            for item in items {
                let Some(text) = item else {
                    nulls = true;
                    continue;
                };
                let right = Arg::G(crate::geo::parse(eg, &text).map_err(refusal)?);
                let Out::B(v) = call(name, &[left.clone(), right]).map_err(refusal)? else {
                    unreachable!("a comparison's proc is a boolean")
                };
                if v != all {
                    decided = Some(v);
                    break;
                }
            }
            match (decided, nulls) {
                (Some(v), _) => out.append_value(v),
                (None, true) => out.append_null(),
                (None, false) => out.append_value(all),
            }
        }
        let output: ArrayRef = Arc::new(out.finish());
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

// ---------------------------------------------------------------------------------------------
// Subscripts

const ELEMENT: &str = "strata_geo_element";

/// strata_geo_element(value, type, line, column, slice, i, j, …): `value[i][j]…` of a
/// geometric value of `type`, which the planner makes of its subscripts (vendor's
/// geometric_subscripts) with the place of `value`, and the type because a cast's mark
/// (`point '(1,2)'`) is not in its operand field: raw_array_subscript_handler's fixed-length arrays of one dimension, a
/// point's and a line's coordinates (float8), an lseg's and a box's points (the box's high
/// corner first). NULL of a NULL subscript, one past them, or more than one subscript, as
/// array_get_element answers; a slice refused as it is evaluated (array_get_slice); path,
/// polygon and circle have no subscripting (42804, at the value).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Element {
    signature: Signature,
}

impl Element {
    /// The type subscripted, of those that have subscripts.
    fn subscripted(args: &ReturnFieldArgs) -> DfResult<Geo> {
        let name = match args.scalar_arguments.get(1) {
            Some(Some(ScalarValue::Utf8(Some(name)))) => Geo::of(name),
            _ => None,
        };
        match name {
            Some(g @ (P | L | S | B)) => Ok(g),
            Some(g) => Err(crate::resolution::refused_at(
                Refusal::new(
                    "42804",
                    format!(
                        "cannot subscript type {} because it does not support subscripting",
                        g.name()
                    ),
                ),
                args,
                2,
            )),
            None => datafusion::common::internal_err!("{ELEMENT} of a geometric value"),
        }
    }
}

impl ScalarUDFImpl for Element {
    fn name(&self) -> &str {
        ELEMENT
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok(types.to_vec())
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        datafusion::common::internal_err!("return_field_from_args is used instead")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(Arc::new(match Self::subscripted(&args)? {
            P | L => Field::new(ELEMENT, DataType::Float64, true),
            _ => P.field(ELEMENT),
        }))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let g = match &args.args[1] {
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(name))) => Geo::of(name),
            _ => None,
        }
        .ok_or_else(|| DataFusionError::Internal(format!("{ELEMENT} of a geometric value")))?;
        let slice = matches!(
            args.args[4],
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true)))
        );
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let values = args.args[0].to_array(rows)?;
        let values = values.as_string::<i32>();
        let subscripts = (args.args[5..].iter())
            .map(|s| Ok(cast(&s.to_array(rows)?, &DataType::Int64)?))
            .collect::<DfResult<Vec<ArrayRef>>>()?;
        let mut out = Builder::new(if matches!(g, P | L) { F } else { G(P) }, rows);
        for row in 0..rows {
            if values.is_null(row) {
                out.null();
                continue;
            }
            if slice {
                return Err(refusal(Refusal::new(
                    "0A000",
                    "slices of fixed-length arrays not implemented",
                )));
            }
            let at = match subscripts.as_slice() {
                [one] if one.is_valid(row) => one.as_primitive::<Int64Type>().value(row),
                _ => {
                    out.null();
                    continue;
                }
            };
            let value = crate::geo::parse(g, values.value(row)).map_err(refusal)?;
            let element = match (value, at) {
                (Value::Point(p), 0) => Out::F(p.x),
                (Value::Point(p), 1) => Out::F(p.y),
                (Value::Line { a, .. }, 0) => Out::F(a),
                (Value::Line { b, .. }, 1) => Out::F(b),
                (Value::Line { c, .. }, 2) => Out::F(c),
                (Value::Lseg(p), 0 | 1) => Out::G(Value::Point(p[at as usize])),
                (Value::Box { high, .. }, 0) => Out::G(Value::Point(high)),
                (Value::Box { low, .. }, 1) => Out::G(Value::Point(low)),
                _ => Out::Null,
            };
            out.push(element);
        }
        let output = out.finish();
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

const ASSIGN: &str = "strata_geo_assign";

/// strata_geo_assign(value, type, element, i, j, …): `value` of `type` with its element `[i]`
/// set to `element`, which the planner makes of `SET p[0] = …` (vendor's subscript_assignment),
/// as Postgres's array_subscript_assign of a fixed-length array of one dimension: a NULL
/// subscript refused (22004), the value unchanged where it or the element is NULL, more than one
/// subscript or one past the elements refused (2202E). The element is set as stored: a box's
/// corners are not reordered.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Assign {
    signature: Signature,
}

impl ScalarUDFImpl for Assign {
    fn name(&self) -> &str {
        ASSIGN
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok(types.to_vec())
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(Arc::new(
            Field::new(ASSIGN, DataType::Utf8, true)
                .with_metadata(args.arg_fields[0].metadata().clone()),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let g = match &args.args[1] {
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(name))) => Geo::of(name),
            _ => None,
        }
        .ok_or_else(|| DataFusionError::Internal(format!("{ASSIGN} of a geometric value")))?;
        let scalar = (args.args.iter()).all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let values = args.args[0].to_array(rows)?;
        let values = values.as_string::<i32>();
        let element_type = match g {
            P | L => DataType::Float64,
            _ => DataType::Utf8,
        };
        let elements = cast(&args.args[2].to_array(rows)?, &element_type)?;
        let subscripts = (args.args[3..].iter())
            .map(|s| Ok(cast(&s.to_array(rows)?, &DataType::Int64)?))
            .collect::<DfResult<Vec<ArrayRef>>>()?;
        let mut out = StringBuilder::with_capacity(rows, rows * 16);
        for row in 0..rows {
            if subscripts.iter().any(|s| s.is_null(row)) {
                return Err(refusal(Refusal::new(
                    "22004",
                    "array subscript in assignment must not be null",
                )));
            }
            if values.is_null(row) || elements.is_null(row) {
                out.append_option(values.is_valid(row).then(|| values.value(row)));
                continue;
            }
            let [at] = subscripts.as_slice() else {
                return Err(refusal(Refusal::new(
                    "2202E",
                    "wrong number of array subscripts",
                )));
            };
            let at = at.as_primitive::<Int64Type>().value(row);
            let float = || elements.as_primitive::<Float64Type>().value(row);
            let point = || match crate::geo::parse(P, elements.as_string::<i32>().value(row)) {
                Ok(Value::Point(p)) => Ok(p),
                Ok(_) => unreachable!("a point reads as a point"),
                Err(e) => Err(refusal(e)),
            };
            let value = crate::geo::parse(g, values.value(row)).map_err(refusal)?;
            let set = match (value, at) {
                (Value::Point(p), 0) => Value::Point(Pt::new(float(), p.y)),
                (Value::Point(p), 1) => Value::Point(Pt::new(p.x, float())),
                (Value::Line { b, c, .. }, 0) => Value::Line { a: float(), b, c },
                (Value::Line { a, c, .. }, 1) => Value::Line { a, b: float(), c },
                (Value::Line { a, b, .. }, 2) => Value::Line { a, b, c: float() },
                (Value::Lseg(mut p), 0 | 1) => {
                    p[at as usize] = point()?;
                    Value::Lseg(p)
                }
                (Value::Box { low, .. }, 0) => Value::Box {
                    high: point()?,
                    low,
                },
                (Value::Box { high, .. }, 1) => Value::Box {
                    high,
                    low: point()?,
                },
                _ => {
                    return Err(refusal(Refusal::new(
                        "2202E",
                        "array subscript out of range",
                    )));
                }
            };
            out.append_value(set.text());
        }
        let output: ArrayRef = Arc::new(out.finish());
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

// ---------------------------------------------------------------------------------------------
// Casts and installation

/// pg_cast's casts of one geometric type to another: the function of the SQL name it calls
/// (point(box) is box_center), and whether it is an assignment cast (the rest are explicit).
pub fn cast_of(from: Geo, to: Geo) -> Option<bool> {
    Some(match (from, to) {
        (P, B) | (H, Y) | (B, Y) | (Y, H) => true,
        (S, P) | (B, P) | (B, S) | (B, C) | (Y, P) | (Y, B) | (Y, C) | (C, P) | (C, B) | (C, Y) => {
            false
        }
        _ => return None,
    })
}

/// `e`, of the type `from`, cast to `to` by pg_cast's function (cast_of's).
pub fn cast_to(e: Expr, to: Geo) -> Expr {
    let name = NAMES
        .iter()
        .find(|(n, _)| *n == to.name())
        .expect("each geometric type has its function of the others");
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(sql_udf(name.0, name.1, None)),
        vec![e],
    ))
}

fn sql_udf(name: &'static str, procs: &[&'static str], inner: Option<Arc<ScalarUDF>>) -> ScalarUDF {
    let signature = match &inner {
        Some(inner) => inner.signature().clone(),
        None => Signature::user_defined(Volatility::Immutable),
    };
    ScalarUDF::new_from_impl(GeoFn {
        name,
        procs: procs.to_vec(),
        inner,
        signature,
    })
}

/// Registers the functions: the procs by their names, the SQL names, `length` over the
/// function registered as it (pgtypes.rs's), the prefix operators', ANY's and ALL's, and the
/// subscripts'.
pub fn install(ctx: &SessionContext) -> anyhow::Result<()> {
    use datafusion::execution::FunctionRegistry;
    for (name, _, _) in PROCS {
        if !PROSRC_ONLY.contains(name) {
            ctx.register_udf(proc_udf(name));
        }
    }
    for (name, procs) in NAMES {
        let inner = match *name {
            "length" => Some(FunctionRegistry::udf(ctx, "length")?),
            _ => None,
        };
        ctx.register_udf(sql_udf(name, procs, inner));
    }
    ctx.register_udf(ScalarUDF::new_from_impl(Prefix {
        signature: Signature::user_defined(Volatility::Immutable),
    }));
    ctx.register_udf(ScalarUDF::new_from_impl(ArrayOp {
        signature: Signature::user_defined(Volatility::Immutable),
    }));
    ctx.register_udf(ScalarUDF::new_from_impl(Element {
        signature: Signature::user_defined(Volatility::Immutable),
    }));
    ctx.register_udf(ScalarUDF::new_from_impl(Assign {
        signature: Signature::user_defined(Volatility::Immutable),
    }));
    Ok(())
}

/// Registers the binary operators' planner.
pub fn install_operators(ctx: &SessionContext) -> anyhow::Result<()> {
    use datafusion::execution::FunctionRegistry;
    ctx.state_ref()
        .write()
        .register_expr_planner(Arc::new(Operators))?;
    Ok(())
}
