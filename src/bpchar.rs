//! char(n) and bpchar compared as Postgres compares them: without their trailing spaces
//! (bpchareq, bpcharcmp), so `'ab'::char(4) = 'ab'::char(6)`. The values stay padded, as the
//! leaves store them and concat, octet_length and LIKE see them. Comparisons, ORDER BY, joins,
//! GROUP BY, DISTINCT, NULLIF, GREATEST, LEAST, simple CASE and windows' PARTITION BY and ORDER
//! BY read a bpchar through strata_bpchar_key, and the unknown literal or parameter compared with
//! one, which Postgres reads as a bpchar, and a varchar compared with one (bpchareq). A text
//! compared with a bpchar is not keyed: Postgres compares them as text, the bpchar without its
//! trailing spaces, which its key is. Each pair is its own comparison: `v IN (c, 'x')` compares
//! v with c as bpchars and with 'x' as text. A group shows
//! one of its values. min and max are the first value by key, planned so (vendored values.rs).
//! A char(n)[] is compared, ordered and grouped by its elements' keys, as array_eq compares its
//! elements with bpchareq: `=`, ANY and ALL, `@>`, array_position, array_remove and the rest.

use std::sync::Arc;

use datafusion::arrow::array::StringBuilder;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListArray, ListBuilder, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, DataFusionError, Result as DfResult, ScalarValue};
use datafusion::logical_expr::expr::{Between, Case, InList, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    Aggregate, BinaryExpr, ColumnarValue, Distinct, Expr, ExprSchemable, LogicalPlan,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility, when,
};

pub const BPCHAR_KEY: &str = "strata_bpchar_key";

/// `strata_bpchar_key(c)`: the text without its trailing spaces, of a char(n)[] each element's.
/// The leaves get its argument (vector::LeafDialect), which they compare so already, the literal
/// compared with it a bpchar there too.
#[derive(Debug, PartialEq, Eq, Hash)]
struct BpcharKey {
    signature: Signature,
}

pub fn bpchar_key() -> Arc<ScalarUDF> {
    static KEY: std::sync::OnceLock<Arc<ScalarUDF>> = std::sync::OnceLock::new();
    KEY.get_or_init(|| {
        Arc::new(ScalarUDF::new_from_impl(BpcharKey {
            signature: Signature::user_defined(Volatility::Immutable),
        }))
    })
    .clone()
}

impl ScalarUDFImpl for BpcharKey {
    fn name(&self) -> &str {
        BPCHAR_KEY
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok(arg_types.iter().map(key_type).collect())
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(key_type(&arg_types[0]))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = args.args[0].to_array(if scalar { 1 } else { args.number_rows })?;
        let keys: ArrayRef = match input.data_type() {
            DataType::List(_) => {
                let lists = cast(&input, &key_type(input.data_type()))?;
                let lists = lists.as_list::<i32>();
                Arc::new(ListArray::try_new(
                    Arc::new(Field::new_list_field(DataType::Utf8, true)),
                    lists.offsets().clone(),
                    trimmed(lists.values())?,
                    lists.nulls().cloned(),
                )?)
            }
            _ => trimmed(&input)?,
        };
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&keys, 0)?),
            false => ColumnarValue::Array(Arc::new(keys)),
        })
    }
}

/// A key's type: text, of a list a list of text.
fn key_type(ty: &DataType) -> DataType {
    match ty {
        DataType::List(_) => DataType::new_list(DataType::Utf8, true),
        _ => DataType::Utf8,
    }
}

/// `values` without their trailing spaces.
fn trimmed(values: &ArrayRef) -> DfResult<ArrayRef> {
    let text = cast(values, &DataType::Utf8)?;
    let keys: StringArray = (text.as_string::<i32>().iter())
        .map(|v| v.map(|v| v.trim_end_matches(' ')))
        .collect();
    Ok(Arc::new(keys))
}

pub const BPCHAR_ORDER: &str = "strata_bpchar_order";
pub const BPCHAR_FROM_ORDER: &str = "strata_bpchar_from_order";

/// `strata_bpchar_order(c)`: text in the order of the bpchar's key that holds the value itself,
/// the key, a NUL (which no text holds) and the value; `strata_bpchar_from_order` reads the value
/// back. Of a bpchar[], a list in the order array_cmp gives it: each element `\x01` and its key,
/// a NULL element U+10FFFF (above every key, as Postgres orders NULL elements), then a last element
/// of NUL and the array's JSON, below any element's, so that a shorter array comes first. min and
/// max as window functions take it (windows.rs), whose DataFusion's compare the padded values.
#[derive(Debug, PartialEq, Eq, Hash)]
struct BpcharOrder {
    back: bool,
    signature: Signature,
}

pub fn bpchar_order(back: bool) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(BpcharOrder {
        back,
        signature: Signature::user_defined(Volatility::Immutable),
    }))
}

impl ScalarUDFImpl for BpcharOrder {
    fn name(&self) -> &str {
        match self.back {
            true => BPCHAR_FROM_ORDER,
            false => BPCHAR_ORDER,
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok(arg_types.iter().map(key_type).collect())
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(key_type(&arg_types[0]))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = args.args[0].to_array(if scalar { 1 } else { args.number_rows })?;
        let output: ArrayRef = match input.data_type() {
            DataType::List(_) => {
                let lists = cast(&input, &key_type(input.data_type()))?;
                let mut out = ListBuilder::new(StringBuilder::new())
                    .with_field(Arc::new(Field::new_list_field(DataType::Utf8, true)));
                for list in lists.as_list::<i32>().iter() {
                    let Some(list) = list else {
                        out.append_null();
                        continue;
                    };
                    let values: Vec<Option<&str>> = list.as_string::<i32>().iter().collect();
                    match self.back {
                        true => {
                            let held = values.last().copied().flatten().unwrap_or_default();
                            let held: Vec<Option<String>> =
                                serde_json::from_str(held.trim_start_matches('\0'))
                                    .map_err(|e| DataFusionError::Internal(e.to_string()))?;
                            out.values().extend(held);
                        }
                        false => {
                            out.values().extend(values.iter().map(|v| {
                                Some(match v {
                                    Some(v) => format!("\x01{}", v.trim_end_matches(' ')),
                                    None => "\u{10FFFF}".to_owned(),
                                })
                            }));
                            let held = serde_json::to_string(&values)
                                .map_err(|e| DataFusionError::Internal(e.to_string()))?;
                            out.values().append_value(format!("\0{held}"));
                        }
                    }
                    out.append(true);
                }
                Arc::new(out.finish())
            }
            _ => {
                let text = cast(&input, &DataType::Utf8)?;
                let values: StringArray = (text.as_string::<i32>().iter())
                    .map(|v| {
                        v.map(|v| match self.back {
                            true => v.split_once('\0').map_or(v, |(_, v)| v).to_owned(),
                            false => format!("{}\0{v}", v.trim_end_matches(' ')),
                        })
                    })
                    .collect();
                Arc::new(values)
            }
        };
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

fn key(e: Expr) -> Expr {
    bpchar_key().call(vec![e])
}

/// Whether `e` is a bpchar or a bpchar[], which compare by key.
pub fn is_bpchar(e: &Expr, schema: &DFSchema) -> bool {
    e.unnamed_field(schema).is_ok_and(|f| is_keyed_field(&f))
}

fn is_keyed_field(field: &Field) -> bool {
    crate::pgtypes::is_bpchar(field)
        || matches!(
            crate::pgtypes::string_list(field),
            Some(crate::types::Element::Bpchar { .. })
        )
}

/// A literal of no type of its own or a parameter, which Postgres reads as the bpchar it is
/// compared with: here, before DataFusion folds a cast to text into a literal too.
fn unknown(e: &Expr) -> bool {
    matches!(
        e,
        Expr::Literal(
            ScalarValue::Utf8(_) | ScalarValue::Utf8View(_) | ScalarValue::LargeUtf8(_),
            _
        ) | Expr::Placeholder(_)
    )
}

fn is_varchar(e: &Expr, schema: &DFSchema) -> bool {
    e.unnamed_field(schema)
        .is_ok_and(|f| crate::pgtypes::is_varchar(&f))
}

/// `x` compared with each of `items` (an operator's other operand, IN's list, BETWEEN's bounds, a
/// simple CASE's WHENs), as Postgres resolves each pair's operator: where one of the two is a
/// bpchar, it is keyed, and the other too where it is unknown or a varchar, which Postgres reads
/// as a bpchar (bpchareq). None where no pair has a bpchar.
fn pairs(x: Expr, items: Vec<Expr>, schema: &DFSchema) -> Option<Vec<(Expr, Expr)>> {
    let bpchar = |e: &Expr| is_bpchar(e, schema);
    let as_bpchar = |e: &Expr| unknown(e) || is_varchar(e, schema);
    let xb = bpchar(&x);
    if !xb && !items.iter().any(bpchar) {
        return None;
    }
    let keyed = |e: Expr, own: bool, pair: bool| match own || (pair && as_bpchar(&e)) {
        true => key(e),
        false => e,
    };
    Some(
        (items.into_iter())
            .map(|item| {
                let ib = bpchar(&item);
                (keyed(x.clone(), xb, ib), keyed(item, ib, xb))
            })
            .collect(),
    )
}

/// The one `x` of all `pairs`, where every pair keys it alike.
fn same_x(pairs: &[(Expr, Expr)]) -> Option<Expr> {
    let (x, _) = pairs.first()?;
    pairs.iter().all(|(y, _)| y == x).then(|| x.clone())
}

fn compare(e: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    let bpchar = |e: &Expr| is_bpchar(e, schema);
    let bpchar_list = |e: &Expr| {
        e.unnamed_field(schema).is_ok_and(|f| {
            matches!(
                crate::pgtypes::string_list(&f),
                Some(crate::types::Element::Bpchar { .. })
            )
        })
    };
    let varchar = |e: &Expr| is_varchar(e, schema);
    let varchar_list = |e: &Expr| {
        e.unnamed_field(schema).is_ok_and(|f| {
            matches!(
                crate::pgtypes::string_list(&f),
                Some(crate::types::Element::Varchar { .. })
            )
        })
    };
    Ok(match e {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if crate::types::comparison(op) => {
            match pairs(*left.clone(), vec![*right.clone()], schema) {
                Some(pairs) => {
                    let [(left, right)] = <[_; 1]>::try_from(pairs).expect("one pair");
                    Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(left),
                        op,
                        Box::new(right),
                    )))
                }
                None => Transformed::no(Expr::BinaryExpr(BinaryExpr { left, op, right })),
            }
        }
        Expr::Between(b) => {
            match pairs(
                *b.expr.clone(),
                vec![*b.low.clone(), *b.high.clone()],
                schema,
            ) {
                Some(pairs) => {
                    let x = same_x(&pairs);
                    let [(xl, low), (xh, high)] = <[_; 2]>::try_from(pairs).expect("two bounds");
                    Transformed::yes(match (x, b.negated) {
                        (Some(x), negated) => Expr::Between(Between::new(
                            Box::new(x),
                            negated,
                            Box::new(low),
                            Box::new(high),
                        )),
                        // Each bound compared as its own pair keys it: `v BETWEEN c AND 'x'`.
                        (None, false) => xl.gt_eq(low).and(xh.lt_eq(high)),
                        (None, true) => xl.lt(low).or(xh.gt(high)),
                    })
                }
                None => Transformed::no(Expr::Between(b)),
            }
        }
        Expr::InList(l) => match pairs(*l.expr.clone(), l.list.clone(), schema) {
            Some(pairs) => Transformed::yes(match same_x(&pairs) {
                Some(x) => {
                    let items = pairs.into_iter().map(|(_, item)| item).collect();
                    Expr::InList(InList::new(Box::new(x), items, l.negated))
                }
                // Each item compared as its own pair keys it: `v IN (c, 'x')`.
                None => (pairs.into_iter())
                    .map(|(x, item)| match l.negated {
                        true => x.not_eq(item),
                        false => x.eq(item),
                    })
                    .reduce(|a, b| match l.negated {
                        true => a.and(b),
                        false => a.or(b),
                    })
                    .expect("IN has a list"),
            }),
            None => Transformed::no(Expr::InList(l)),
        },
        // `CASE c WHEN 'ab' THEN …` compares c with each WHEN.
        Expr::Case(case) if case.expr.is_some() => {
            let base = case.expr.as_deref().cloned().expect("matched above");
            let whens = case
                .when_then_expr
                .iter()
                .map(|(w, _)| *w.clone())
                .collect();
            let Some(pairs) = pairs(base, whens, schema) else {
                return Ok(Transformed::no(Expr::Case(case)));
            };
            let x = same_x(&pairs);
            let when_then_expr = (pairs.into_iter().zip(case.when_then_expr))
                .map(|((base, w), (_, t))| match x {
                    Some(_) => (Box::new(w), t),
                    // Each WHEN compared as its own pair keys the base: `CASE v WHEN c …`.
                    None => (Box::new(base.eq(w)), t),
                })
                .collect();
            Transformed::yes(Expr::Case(Case::new(
                x.map(Box::new),
                when_then_expr,
                case.else_expr,
            )))
        }
        Expr::WindowFunction(mut w) => {
            let params = &mut w.params;
            let mut changed = false;
            for p in &mut params.partition_by {
                if bpchar(p) {
                    *p = key(p.clone());
                    changed = true;
                }
            }
            for s in &mut params.order_by {
                if bpchar(&s.expr) {
                    s.expr = key(s.expr.clone());
                    changed = true;
                }
            }
            Transformed::new_transformed(Expr::WindowFunction(w), changed)
        }
        // NULLIF by key: NULL where the two are equal, the first otherwise.
        Expr::ScalarFunction(f) if f.name() == "nullif" && f.args.iter().any(bpchar) => {
            let [a, b] = <[Expr; 2]>::try_from(f.args).expect("NULLIF takes two arguments");
            let pairs = pairs(a.clone(), vec![b], schema).expect("one is a bpchar");
            let [(ka, kb)] = <[_; 1]>::try_from(pairs).expect("one pair");
            // Of the first's type, a bpchar[]'s a list, which CASE does not coerce text to.
            let null = Expr::Literal(ScalarValue::try_new_null(&a.get_type(schema)?)?, None);
            Transformed::yes(when(ka.eq(kb), null).otherwise(a)?)
        }
        // GREATEST and LEAST by key: the first of the greatest, NULLs left out. Of a bpchar, their
        // common type, an unknown or a varchar among them is one (the planner made a bpchar text
        // where theirs is text or varchar).
        Expr::ScalarFunction(f)
            if matches!(f.name(), "greatest" | "least")
                && f.args.iter().any(bpchar)
                && (f.args.iter()).all(|e| bpchar(e) || unknown(e) || is_varchar(e, schema)) =>
        {
            let greatest = f.name() == "greatest";
            let mut args = f.args.into_iter();
            let first = args.next().expect("GREATEST and LEAST take an argument");
            let mut kept = first;
            for next in args {
                let better = match greatest {
                    true => key(next.clone()).gt(key(kept.clone())),
                    false => key(next.clone()).lt(key(kept.clone())),
                };
                kept = when(kept.clone().is_null(), next.clone())
                    .when(next.clone().is_null(), kept.clone())
                    .when(better, next)
                    .otherwise(kept)?;
            }
            Transformed::yes(kept)
        }
        // The array functions that compare a bpchar[]'s elements (ANY and ALL are planned as
        // array_has, array_position, array_min and array_max): by key, the element too where it
        // is unknown, a bpchar or a varchar; a varchar[]'s with a bpchar, both (`c = ANY(vs)`).
        Expr::ScalarFunction(f)
            if matches!(
                f.name(),
                "array_has"
                    | "array_has_all"
                    | "array_has_any"
                    | "array_position"
                    | "array_positions"
                    | "array_min"
                    | "array_max"
            ) && (f.args.first().is_some_and(bpchar_list)
                || f.args.first().is_some_and(varchar_list)
                    && f.args.get(1).is_some_and(bpchar)) =>
        {
            let args = (f.args.into_iter().enumerate())
                .map(|(i, e)| {
                    let keyed = bpchar(&e) || unknown(&e) || varchar(&e) || varchar_list(&e);
                    match i < 2 && keyed {
                        true => key(e),
                        false => e,
                    }
                })
                .collect();
            Transformed::yes(Expr::ScalarFunction(ScalarFunction::new_udf(f.func, args)))
        }
        // array_remove and array_replace of a bpchar[]: its elements equal by key removed or
        // replaced, the others kept padded.
        Expr::ScalarFunction(f)
            if matches!(f.name(), "array_remove" | "array_replace")
                && f.args.first().is_some_and(bpchar_list) =>
        {
            let replace = f.name() == "array_replace";
            Transformed::yes(array_edit(replace, false).call(f.args))
        }
        e => Transformed::no(e),
    })
}

/// `strata_bpchar_array_remove(list, x)` and `strata_bpchar_array_replace(list, x, y)`: each
/// element whose key is x's removed or replaced by y, NULL matching NULL as Postgres's do. Of a
/// jsonb[] (`jsonb`), `strata_jsonb_array_remove` and `_replace`, by Jsonb::key.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ArrayEdit {
    replace: bool,
    jsonb: bool,
    signature: Signature,
}

pub fn array_edit(replace: bool, jsonb: bool) -> ScalarUDF {
    ScalarUDF::new_from_impl(ArrayEdit {
        replace,
        jsonb,
        signature: Signature::user_defined(Volatility::Immutable),
    })
}

impl ScalarUDFImpl for ArrayEdit {
    fn name(&self) -> &str {
        match (self.jsonb, self.replace) {
            (false, true) => "strata_bpchar_array_replace",
            (false, false) => "strata_bpchar_array_remove",
            (true, true) => "strata_jsonb_array_replace",
            (true, false) => "strata_jsonb_array_remove",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> DfResult<Vec<DataType>> {
        Ok(arg_types.iter().map(key_type).collect())
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::new_list(DataType::Utf8, true))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let lists = arrays[0].as_list::<i32>();
        let from = cast(&arrays[1], &DataType::Utf8)?;
        let from = from.as_string::<i32>();
        let to = match self.replace {
            true => Some(cast(&arrays[2], &DataType::Utf8)?),
            false => None,
        };
        let to = to.as_ref().map(|t| t.as_string::<i32>());
        let key = |v: &str| -> DfResult<String> {
            match self.jsonb {
                true => (crate::jsonb::Jsonb::parse(v).map(|j| j.key()))
                    .map_err(|e| DataFusionError::External(Box::new(e))),
                false => Ok(v.trim_end_matches(' ').to_owned()),
            }
        };
        let mut out = ListBuilder::new(StringBuilder::new())
            .with_field(Arc::new(Field::new_list_field(DataType::Utf8, true)));
        for row in 0..lists.len() {
            if lists.is_null(row) {
                out.append_null();
                continue;
            }
            let from = (from.is_valid(row))
                .then(|| key(from.value(row)))
                .transpose()?;
            let values = lists.value(row);
            for value in values.as_string::<i32>().iter() {
                let equal = value.map(key).transpose()? == from;
                match (to, equal) {
                    (None, true) => {}
                    (Some(to), true) => out
                        .values()
                        .append_option(to.is_valid(row).then(|| to.value(row))),
                    _ => out.values().append_option(value),
                }
            }
            out.append(true);
        }
        let list = Arc::new(out.finish());
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::List(list)),
            false => ColumnarValue::Array(list),
        })
    }
}

/// Postgres's comparison of bpchars where `plan` and its subqueries compare them.
pub fn pg_bpchar_comparisons(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    let mut changed = false;
    let plan = plan.transform_up_with_subqueries(|plan| {
        if plan.inputs().is_empty() {
            return Ok(Transformed::no(plan));
        }
        let schema = merge_schema(&plan.inputs());
        let grouped = |e: &Expr, input: &DFSchema| is_bpchar(e, input).then(|| key(e.clone()));
        let plan = match plan {
            LogicalPlan::Distinct(Distinct::All(input))
                if (input.schema().fields().iter()).any(|f| is_keyed_field(f)) =>
            {
                let columns = input.schema().columns().into_iter().map(Expr::Column);
                let aggregate = Aggregate::try_new(input, columns.collect(), vec![])?;
                Transformed::yes(crate::numeric::group_by_key(aggregate, grouped, grouped)?)
            }
            LogicalPlan::Aggregate(aggregate) => {
                // The aggregates' comparisons first: the grouping's own Projection names their
                // columns.
                let aggregate = rewrite_expressions(LogicalPlan::Aggregate(aggregate), &schema)?;
                let LogicalPlan::Aggregate(a) = aggregate.data else {
                    unreachable!("an Aggregate stays one");
                };
                let regrouped = crate::numeric::group_by_key(a, grouped, grouped)?;
                let regroup = !matches!(regrouped, LogicalPlan::Aggregate(_));
                Transformed::new_transformed(regrouped, aggregate.transformed || regroup)
            }
            LogicalPlan::Sort(mut sort) => {
                let mut sorted = false;
                for s in &mut sort.expr {
                    if is_bpchar(&s.expr, &schema) {
                        s.expr = key(s.expr.clone());
                        sorted = true;
                    }
                }
                let plan = rewrite_expressions(LogicalPlan::Sort(sort), &schema)?;
                Transformed::new_transformed(plan.data, plan.transformed || sorted)
            }
            LogicalPlan::Join(mut join) => {
                let (left, right) = (join.left.schema().clone(), join.right.schema().clone());
                let mut keyed = false;
                for (l, r) in &mut join.on {
                    let (lb, rb) = (is_bpchar(l, &left), is_bpchar(r, &right));
                    // A varchar joined with a bpchar is compared as one (bpchareq).
                    let lk = lb || (rb && is_varchar(l, &left));
                    let rk = rb || (lb && is_varchar(r, &right));
                    if lk {
                        *l = key(l.clone());
                    }
                    if rk {
                        *r = key(r.clone());
                    }
                    keyed |= lk || rk;
                }
                let plan = rewrite_expressions(LogicalPlan::Join(join), &schema)?;
                Transformed::new_transformed(plan.data, plan.transformed || keyed)
            }
            plan => rewrite_expressions(plan, &schema)?,
        };
        changed |= plan.transformed;
        match changed {
            true => plan.data.recompute_schema().map(Transformed::yes),
            false => Ok(plan),
        }
    })?;
    Ok(plan.data)
}

/// `plan`'s expressions with bpchars compared by key, under their own names.
fn rewrite_expressions(plan: LogicalPlan, schema: &DFSchema) -> DfResult<Transformed<LogicalPlan>> {
    let names = NamePreserver::new(&plan);
    plan.map_expressions(|expr| {
        let name = names.save(&expr);
        let rewritten = expr.transform_up(|e| compare(e, schema))?;
        Ok(rewritten.update_data(|e| name.restore(e)))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Array;

    // Postgres's bpchar comparisons ignore trailing spaces only: a tab or a leading space counts.
    #[test]
    fn the_key_drops_trailing_spaces_only() {
        let input = StringArray::from(vec![Some("ab  "), Some(" ab"), Some("ab\t"), None]);
        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::new(input))],
            arg_fields: vec![Arc::new(datafusion::arrow::datatypes::Field::new(
                "c",
                DataType::Utf8,
                true,
            ))],
            number_rows: 4,
            return_field: Arc::new(datafusion::arrow::datatypes::Field::new(
                "k",
                DataType::Utf8,
                true,
            )),
            config_options: Arc::new(Default::default()),
        };
        let ColumnarValue::Array(keys) = bpchar_key().invoke_with_args(args).unwrap() else {
            panic!("an array");
        };
        let keys = keys.as_string::<i32>();
        assert_eq!(keys.value(0), "ab");
        assert_eq!(keys.value(1), " ab");
        assert_eq!(keys.value(2), "ab\t");
        assert!(keys.is_null(3));
    }
}
