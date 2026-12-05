//! Intervals compared as Postgres compares them: by their span, a month as 30 days and a day as
//! 24 hours (interval_cmp_value), so `'1 mon' = '30 days'` and `'1 day' = '24 hours'`.
//! DataFusion compares an Interval(MonthDayNano) field by field. Comparisons, ORDER BY, joins,
//! GROUP BY, DISTINCT, min, max, NULLIF, GREATEST, LEAST, windows' PARTITION BY and ORDER BY and
//! aggregates' ORDER BY read an interval through strata_interval_key, and an interval[] through
//! the keys of its elements, which ANY, ALL and the array functions that find elements compare
//! too; equal intervals keep their own text, as Postgres's do, and a group shows one of its values. min and max as window functions take strata_interval_order
//! (windows.rs).

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Decimal128Array, Decimal256Array, IntervalMonthDayNanoArray,
    ListArray,
};
use datafusion::arrow::datatypes::{
    DataType, Decimal256Type, Field, FieldRef, Int32Type, Int64Type, IntervalMonthDayNano,
    IntervalMonthDayNanoType, IntervalUnit, i256,
};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, DataFusionError, Result as DfResult, ScalarValue};
use datafusion::functions_aggregate::first_last::first_value_udaf;
use datafusion::logical_expr::expr::{AggregateFunction, Between, InList, ScalarFunction, Sort};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::{format_state_name, merge_schema};
use datafusion::logical_expr::{
    Accumulator, Aggregate, AggregateUDF, AggregateUDFImpl, BinaryExpr, ColumnarValue, Distinct,
    Expr, ExprSchemable, LogicalPlan, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility, WindowFrameBound, WindowFrameUnits, when,
};

use crate::datetime::{INTERVAL_INFINITY, INTERVAL_MINUS_INFINITY};

pub const INTERVAL_KEY: &str = "strata_interval_key";

const NANOS_PER_DAY: i128 = 86_400_000_000_000;

/// `strata_interval_key(i)`: the interval's span in nanoseconds, a numeric(38, 0); of an
/// interval[], of any dimensions, the array of its elements' (`keys`). Postgres 17's infinite
/// intervals, every field at its end (datetime.rs INTERVAL_INFINITY), span past every finite one.
/// The leaves get its argument (vector::LeafDialect): Postgres compares so already.
#[derive(Debug, PartialEq, Eq, Hash)]
struct IntervalKey {
    signature: Signature,
}

pub fn interval_key() -> Arc<ScalarUDF> {
    static KEY: std::sync::OnceLock<Arc<ScalarUDF>> = std::sync::OnceLock::new();
    KEY.get_or_init(|| {
        Arc::new(ScalarUDF::new_from_impl(IntervalKey {
            signature: Signature::any(1, Volatility::Immutable),
        }))
    })
    .clone()
}

/// The type of the key of a `ty`: numeric(38, 0), in the lists of an interval[].
fn key_type(ty: &DataType) -> DfResult<DataType> {
    match ty {
        DataType::Interval(IntervalUnit::MonthDayNano) => Ok(DataType::Decimal128(38, 0)),
        DataType::List(item) => Ok(DataType::List(Arc::new(Field::new_list_field(
            key_type(item.data_type())?,
            true,
        )))),
        ty => datafusion::common::plan_err!("{INTERVAL_KEY} of {ty}"),
    }
}

/// The keys of `array`'s intervals, an interval[]'s in its lists.
fn keys(array: &ArrayRef) -> DfResult<ArrayRef> {
    if let DataType::List(_) = array.data_type() {
        let list = array.as_list::<i32>();
        let values = keys(list.values())?;
        let item = Field::new_list_field(values.data_type().clone(), true);
        return Ok(Arc::new(ListArray::try_new(
            Arc::new(item),
            list.offsets().clone(),
            values,
            list.nulls().cloned(),
        )?));
    }
    let keys: Decimal128Array = (array.as_primitive::<IntervalMonthDayNanoType>().iter())
        .map(|v| v.map(span))
        .collect();
    Ok(Arc::new(keys.with_precision_and_scale(38, 0)?))
}

fn span(v: IntervalMonthDayNano) -> i128 {
    (v.months as i128 * 30 + v.days as i128) * NANOS_PER_DAY + v.nanoseconds as i128
}

impl ScalarUDFImpl for IntervalKey {
    fn name(&self) -> &str {
        INTERVAL_KEY
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> DfResult<DataType> {
        key_type(&args[0])
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = args.args[0].to_array(if scalar { 1 } else { args.number_rows })?;
        let output = keys(&input)?;
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

pub const INTERVAL_ORDER: &str = "strata_interval_order";
pub const INTERVAL_FROM_ORDER: &str = "strata_interval_from_order";

/// `strata_interval_order(i)`: a decimal(76, 0) in the order of the interval's span that holds
/// the interval itself, its span in the high 128 bits, its months and days in the low ones, from
/// which the rest comes back; `strata_interval_from_order` reads the interval back. min and max
/// as window functions take it (windows.rs): DataFusion's, sliding frames included, then answer
/// Postgres's interval_smaller and interval_larger, where a key alone would lose the interval.
#[derive(Debug, PartialEq, Eq, Hash)]
struct IntervalOrder {
    back: bool,
    signature: Signature,
}

pub fn interval_order(back: bool) -> Arc<ScalarUDF> {
    let from = match back {
        true => DataType::Decimal256(76, 0),
        false => DataType::Interval(IntervalUnit::MonthDayNano),
    };
    Arc::new(ScalarUDF::new_from_impl(IntervalOrder {
        back,
        signature: Signature::exact(vec![from], Volatility::Immutable),
    }))
}

fn order(v: IntervalMonthDayNano) -> i256 {
    let fields = (v.months as u32 as u128) << 32 | v.days as u32 as u128;
    i256::from_parts(fields, span(v))
}

fn from_order(v: i256) -> IntervalMonthDayNano {
    let (fields, span) = v.to_parts();
    let (months, days) = ((fields >> 32) as u32 as i32, fields as u32 as i32);
    let rest = span - (months as i128 * 30 + days as i128) * NANOS_PER_DAY;
    IntervalMonthDayNano::new(months, days, rest as i64)
}

impl ScalarUDFImpl for IntervalOrder {
    fn name(&self) -> &str {
        match self.back {
            true => INTERVAL_FROM_ORDER,
            false => INTERVAL_ORDER,
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(match self.back {
            true => DataType::Interval(IntervalUnit::MonthDayNano),
            false => DataType::Decimal256(76, 0),
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let input = args.args[0].to_array(if scalar { 1 } else { args.number_rows })?;
        let output: ArrayRef = match self.back {
            true => Arc::new(
                (input.as_primitive::<Decimal256Type>().iter())
                    .map(|v| v.map(from_order))
                    .collect::<IntervalMonthDayNanoArray>(),
            ),
            false => Arc::new(
                (input.as_primitive::<IntervalMonthDayNanoType>().iter())
                    .map(|v| v.map(order))
                    .collect::<Decimal256Array>()
                    .with_precision_and_scale(76, 0)?,
            ),
        };
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&output, 0)?),
            false => ColumnarValue::Array(output),
        })
    }
}

pub fn is_interval(e: &Expr, schema: &DFSchema) -> bool {
    matches!(
        e.get_type(schema),
        Ok(DataType::Interval(IntervalUnit::MonthDayNano))
    )
}

/// Whether `e` is an interval or an interval[], of any dimensions, which compare by their span.
fn spanned(e: &Expr, schema: &DFSchema) -> bool {
    let Ok(mut ty) = e.get_type(schema) else {
        return false;
    };
    while let DataType::List(item) = ty {
        ty = item.data_type().clone();
    }
    ty == DataType::Interval(IntervalUnit::MonthDayNano)
}

fn key(e: Expr) -> Expr {
    match e {
        // An interval[]'s least or greatest element (ANY and ALL compare it), by span: its keys'.
        Expr::ScalarFunction(f) if matches!(f.name(), "array_min" | "array_max") => {
            Expr::ScalarFunction(ScalarFunction::new_udf(
                f.func,
                f.args.into_iter().map(key).collect(),
            ))
        }
        e => interval_key().call(vec![e]),
    }
}

/// Functions of an interval[] and an interval or interval[] that compare elements, and how many
/// of their arguments (the first) are compared: ANY's and ALL's array_has, the multidimensional
/// comparison (pgtypes::ArrayCmp), `@>`, `<@` and `&&`, array_position and array_positions.
fn compares_elements(name: &str) -> Option<usize> {
    match name {
        "array_has" | "array_has_all" | "array_has_any" | "strata_array_cmp" => Some(2),
        "array_position" | "array_positions" => Some(2),
        _ => None,
    }
}

/// min or max of an interval: the first value by key, ascending or descending, NULLs last, so
/// a NULL is the answer only when every value is.
fn extreme(f: &AggregateFunction, schema: &DFSchema) -> Option<Expr> {
    let ascending = match f.func.name() {
        "min" => true,
        "max" => false,
        _ => return None,
    };
    let [arg] = f.params.args.as_slice() else {
        return None;
    };
    if !spanned(arg, schema) {
        return None;
    }
    Some(Expr::AggregateFunction(AggregateFunction::new_udf(
        first_value_udaf(),
        vec![arg.clone()],
        false,
        f.params.filter.clone(),
        vec![Sort::new(key(arg.clone()), ascending, false)],
        None,
    )))
}

/// sum or avg of DISTINCT intervals: DistinctSum's, which keeps one interval of each span. Not a
/// DISTINCT aggregate DataFusion may make a grouping of (single_distinct_aggregation_to_group_by),
/// which would tell '1 mon' from '30 days', nor one group_by_key reads through
/// strata_interval_key, which would sum the keys.
fn distinct_sum(f: &AggregateFunction, schema: &DFSchema) -> Option<Expr> {
    let avg = match f.func.name() {
        "sum" => false,
        "avg" => true,
        _ => return None,
    };
    let [arg] = f.params.args.as_slice() else {
        return None;
    };
    if !f.params.distinct || !is_interval(arg, schema) {
        return None;
    }
    let udaf = AggregateUDF::new_from_impl(DistinctSum {
        avg,
        signature: Signature::exact(
            vec![DataType::Interval(IntervalUnit::MonthDayNano)],
            Volatility::Immutable,
        ),
    });
    Some(Expr::AggregateFunction(AggregateFunction::new_udf(
        Arc::new(udaf),
        vec![arg.clone()],
        false,
        f.params.filter.clone(),
        f.params.order_by.clone(),
        f.params.null_treatment,
    )))
}

/// Comparisons, BETWEEN and IN of intervals compare their keys.
fn compare(e: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    let interval = |e: &Expr| is_interval(e, schema);
    let spanned = |e: &Expr| spanned(e, schema);
    Ok(match e {
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if crate::types::comparison(op) && spanned(&left) && spanned(&right) =>
        {
            Transformed::yes(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(key(*left)),
                op,
                right: Box::new(key(*right)),
            }))
        }
        Expr::Between(b) if spanned(&b.expr) && spanned(&b.low) && spanned(&b.high) => {
            Transformed::yes(Expr::Between(Between {
                expr: Box::new(key(*b.expr)),
                negated: b.negated,
                low: Box::new(key(*b.low)),
                high: Box::new(key(*b.high)),
            }))
        }
        Expr::InList(l) if spanned(&l.expr) && l.list.iter().all(spanned) => {
            Transformed::yes(Expr::InList(InList {
                expr: Box::new(key(*l.expr)),
                list: l.list.into_iter().map(key).collect(),
                negated: l.negated,
            }))
        }
        // Of an interval's values: planning refused others (compared_with_subquery).
        Expr::InSubquery(s) if interval(&s.expr) => {
            Transformed::yes(crate::subquery::keyed_in(s, key, key)?)
        }
        // A window's partitions and order; not a RANGE frame's offsets from an interval, which
        // DataFusion does not take.
        Expr::WindowFunction(mut w) => {
            let params = &mut w.params;
            let offset = |b: &WindowFrameBound| {
                matches!(b, WindowFrameBound::Preceding(v) | WindowFrameBound::Following(v)
                    if !v.is_null())
            };
            let frame = &params.window_frame;
            let ranged = frame.units == WindowFrameUnits::Range
                && (offset(&frame.start_bound) || offset(&frame.end_bound));
            let mut keyed = false;
            for p in &mut params.partition_by {
                if spanned(p) {
                    *p = key(p.clone());
                    keyed = true;
                }
            }
            for s in &mut params.order_by {
                if !ranged && spanned(&s.expr) {
                    s.expr = key(s.expr.clone());
                    keyed = true;
                }
            }
            Transformed::new_transformed(Expr::WindowFunction(w), keyed)
        }
        // NULLIF by key: NULL where the two are equal.
        Expr::ScalarFunction(f) if f.name() == "nullif" && f.args.iter().all(interval) => {
            let [a, b] = <[Expr; 2]>::try_from(f.args).expect("NULLIF takes two arguments");
            let null = Expr::Literal(ScalarValue::IntervalMonthDayNano(None), None);
            Transformed::yes(
                when(key(a.clone()).eq(key(b)), null)
                    .otherwise(a)
                    .expect("a CASE with a branch"),
            )
        }
        // GREATEST and LEAST by key: the first of the greatest, NULLs left out.
        Expr::ScalarFunction(f)
            if matches!(f.name(), "greatest" | "least") && f.args.iter().all(spanned) =>
        {
            let greatest = f.name() == "greatest";
            let mut args = f.args.into_iter();
            let first = args.next().expect("GREATEST and LEAST take an argument");
            Transformed::yes(args.fold(first, |kept, next| {
                let better = match greatest {
                    true => key(next.clone()).gt(key(kept.clone())),
                    false => key(next.clone()).lt(key(kept.clone())),
                };
                when(kept.clone().is_null(), next.clone())
                    .when(next.clone().is_null(), kept.clone())
                    .when(better, next)
                    .otherwise(kept)
                    .expect("a CASE with branches")
            }))
        }
        Expr::ScalarFunction(mut f)
            if compares_elements(f.name())
                .is_some_and(|n| f.args.len() >= n && f.args[..n].iter().all(spanned)) =>
        {
            let n = compares_elements(f.name()).expect("matched above");
            for a in &mut f.args[..n] {
                *a = key(a.clone());
            }
            Transformed::yes(Expr::ScalarFunction(f))
        }
        Expr::AggregateFunction(f) => {
            let (mut f, extremed) = match extreme(&f, schema).or_else(|| distinct_sum(&f, schema)) {
                Some(Expr::AggregateFunction(e)) => (e, true),
                _ => (f, false),
            };
            // array_agg(i ORDER BY i): by span.
            let mut keyed = false;
            for s in &mut f.params.order_by {
                if spanned(&s.expr) {
                    s.expr = key(s.expr.clone());
                    keyed = true;
                }
            }
            Transformed::new_transformed(Expr::AggregateFunction(f), extremed || keyed)
        }
        e => Transformed::no(e),
    })
}

/// Postgres's comparison of intervals where `plan` and its subqueries compare them.
pub fn pg_interval_comparisons(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    let mut changed = false;
    let plan = plan.transform_up_with_subqueries(|plan| {
        if plan.inputs().is_empty() {
            return Ok(Transformed::no(plan));
        }
        let schema = merge_schema(&plan.inputs());
        let grouped = |e: &Expr, input: &DFSchema| spanned(e, input).then(|| key(e.clone()));
        let plan = match plan {
            LogicalPlan::Distinct(Distinct::All(input))
                if (input.schema().columns().into_iter())
                    .any(|c| spanned(&Expr::Column(c), input.schema())) =>
            {
                let columns = input.schema().columns().into_iter().map(Expr::Column);
                let aggregate = Aggregate::try_new(input, columns.collect(), vec![])?;
                Transformed::yes(crate::numeric::group_by_key(aggregate, grouped, grouped)?)
            }
            LogicalPlan::Aggregate(aggregate) => {
                // min and max first: the grouping's own Projection names their columns.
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
                    if spanned(&s.expr, &schema) {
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
                    if spanned(l, &left) && spanned(r, &right) {
                        *l = key(l.clone());
                        *r = key(r.clone());
                        keyed = true;
                    }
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

/// `plan`'s expressions with intervals compared by key, under their own names.
fn rewrite_expressions(plan: LogicalPlan, schema: &DFSchema) -> DfResult<Transformed<LogicalPlan>> {
    let names = NamePreserver::new(&plan);
    plan.map_expressions(|expr| {
        let name = names.save(&expr);
        let rewritten = expr.transform_up(|e| compare(e, schema))?;
        Ok(rewritten.update_data(|e| name.restore(e)))
    })
}

/// `expr` as the leaves compare intervals, by their own operators: strata_interval_key of `x`
/// is `x` (vector::LeafDialect), and a key DataFusion folded from a literal an interval of the
/// same span, which Postgres compares the same. ±infinity, which the unparser would write as
/// finite fields, as Postgres's text.
pub fn for_leaves(expr: Expr) -> DfResult<Expr> {
    let keyed = |e: &Expr| matches!(e, Expr::ScalarFunction(f) if f.name() == INTERVAL_KEY);
    let unkey = |e: Expr| match e {
        Expr::Literal(ScalarValue::Decimal128(span, 38, 0), _) => {
            Expr::Literal(ScalarValue::IntervalMonthDayNano(span.map(of_span)), None)
        }
        e => e,
    };
    Ok(expr
        .transform_up(|e| {
            Ok(match e {
                Expr::BinaryExpr(BinaryExpr { left, op, right })
                    if keyed(&left) || keyed(&right) =>
                {
                    Transformed::yes(Expr::BinaryExpr(BinaryExpr {
                        left: Box::new(unkey(*left)),
                        op,
                        right: Box::new(unkey(*right)),
                    }))
                }
                Expr::Between(b) if keyed(&b.expr) => Transformed::yes(Expr::Between(Between {
                    expr: b.expr,
                    negated: b.negated,
                    low: Box::new(unkey(*b.low)),
                    high: Box::new(unkey(*b.high)),
                })),
                Expr::InList(l) if keyed(&l.expr) => Transformed::yes(Expr::InList(InList {
                    expr: l.expr,
                    list: l.list.into_iter().map(unkey).collect(),
                    negated: l.negated,
                })),
                e => Transformed::no(e),
            })
        })?
        .data
        .transform(|e| {
            Ok(match e {
                Expr::Literal(ScalarValue::IntervalMonthDayNano(Some(v)), _)
                    if v == INTERVAL_INFINITY || v == INTERVAL_MINUS_INFINITY =>
                {
                    let text = if v == INTERVAL_INFINITY {
                        "infinity"
                    } else {
                        "-infinity"
                    };
                    Transformed::yes(Expr::Cast(datafusion::logical_expr::Cast::new(
                        Box::new(datafusion::logical_expr::lit(text)),
                        DataType::Interval(IntervalUnit::MonthDayNano),
                    )))
                }
                e => Transformed::no(e),
            })
        })?
        .data)
}

/// An interval of `span` (strata_interval_key): months of 30 days, days, and the rest.
fn of_span(span: i128) -> IntervalMonthDayNano {
    if span == self::span(INTERVAL_INFINITY) {
        return INTERVAL_INFINITY;
    }
    if span == self::span(INTERVAL_MINUS_INFINITY) {
        return INTERVAL_MINUS_INFINITY;
    }
    let month = 30 * NANOS_PER_DAY;
    let (months, rest) = (span / month, span % month);
    IntervalMonthDayNano::new(
        months as i32,
        (rest / NANOS_PER_DAY) as i32,
        (rest % NANOS_PER_DAY) as i64,
    )
}

// ---------------------------------------------------------------------------------------------
// sum and avg

/// Postgres 17's IntervalAggState, which sum(interval) and avg(interval) share: the finite values'
/// sum in Postgres's fields (time in microseconds, so a sum overflows where Postgres's does) and
/// count, and the infinities counted apart. numeric.rs's sum and avg take it for an interval.
#[derive(Debug, Default)]
pub struct SumAccumulator {
    avg: bool,
    months: i32,
    days: i32,
    time: i64,
    n: i64,
    infinite: i64,
    minus_infinite: i64,
    /// DISTINCT's values by span: `'1 mon'` and `'30 days'` are one, as Postgres's `=` says.
    distinct: Option<HashMap<i128, IntervalMonthDayNano>>,
}

/// finite_interval_pl's or finite_interval_mi's 22008 where a field overflows or the sum reads
/// as an infinity.
fn range() -> DataFusionError {
    DataFusionError::External(Box::new(crate::datemath::out_of_range("interval")))
}

impl SumAccumulator {
    pub fn new(avg: bool, distinct: bool) -> Self {
        Self {
            avg,
            distinct: distinct.then(HashMap::new),
            ..Self::default()
        }
    }

    /// The state's fields: the sum's, the counts; or DISTINCT's values.
    pub fn state_fields(name: &str, distinct: bool) -> Vec<FieldRef> {
        let field = |state: &str, ty: DataType| {
            Arc::new(Field::new(format_state_name(name, state), ty, true))
        };
        let interval = DataType::Interval(IntervalUnit::MonthDayNano);
        match distinct {
            true => vec![field(
                "distinct",
                DataType::List(Arc::new(Field::new_list_field(interval, true))),
            )],
            false => vec![
                field("months", DataType::Int32),
                field("days", DataType::Int32),
                field("time", DataType::Int64),
                field("count", DataType::Int64),
                field("infinite", DataType::Int64),
                field("minus_infinite", DataType::Int64),
            ],
        }
    }

    /// do_interval_accum, or do_interval_discard where `sign` is -1.
    fn add(&mut self, months: i32, days: i32, time: i64, sign: i32) -> DfResult<()> {
        let sum = match sign {
            1 => (
                self.months.checked_add(months),
                self.days.checked_add(days),
                self.time.checked_add(time),
            ),
            _ => (
                self.months.checked_sub(months),
                self.days.checked_sub(days),
                self.time.checked_sub(time),
            ),
        };
        let (Some(m), Some(d), Some(t)) = sum else {
            return Err(range());
        };
        if (m, d, t) == (i32::MAX, i32::MAX, i64::MAX)
            || (m, d, t) == (i32::MIN, i32::MIN, i64::MIN)
        {
            return Err(range());
        }
        (self.months, self.days, self.time) = (m, d, t);
        Ok(())
    }

    fn accumulate(&mut self, v: IntervalMonthDayNano, sign: i32) -> DfResult<()> {
        if let Some(distinct) = &mut self.distinct {
            distinct.entry(span(v)).or_insert(v);
            return Ok(());
        }
        let sign64 = i64::from(sign);
        if v == INTERVAL_INFINITY {
            self.infinite += sign64;
        } else if v == INTERVAL_MINUS_INFINITY {
            self.minus_infinite += sign64;
        } else {
            self.n += sign64;
            match self.n {
                0 => (self.months, self.days, self.time) = (0, 0, 0),
                _ => self.add(v.months, v.days, crate::datemath::interval_time(v), sign)?,
            }
        }
        Ok(())
    }

    fn values(array: &ArrayRef) -> impl Iterator<Item = IntervalMonthDayNano> + '_ {
        array
            .as_primitive::<IntervalMonthDayNanoType>()
            .iter()
            .flatten()
    }
}

impl Accumulator for SumAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        for v in Self::values(&values[0]) {
            self.accumulate(v, 1)?;
        }
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> DfResult<()> {
        for v in Self::values(&values[0]) {
            self.accumulate(v, -1)?;
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        self.distinct.is_none()
    }

    /// interval_sum or interval_avg.
    fn evaluate(&mut self) -> DfResult<ScalarValue> {
        if let Some(distinct) = &self.distinct {
            let mut folded = Self::new(self.avg, false);
            for v in distinct.values() {
                folded.accumulate(*v, 1)?;
            }
            return folded.evaluate();
        }
        let value = if self.n + self.infinite + self.minus_infinite == 0 {
            None
        } else if self.infinite > 0 && self.minus_infinite > 0 {
            return Err(range());
        } else if self.infinite > 0 {
            Some(INTERVAL_INFINITY)
        } else if self.minus_infinite > 0 {
            Some(INTERVAL_MINUS_INFINITY)
        } else {
            let refused = |e| DataFusionError::External(Box::new(e));
            let sum =
                crate::datemath::interval(self.months, self.days, self.time).map_err(refused)?;
            Some(match self.avg {
                true => crate::datemath::interval_div(sum, self.n as f64).map_err(refused)?,
                false => sum,
            })
        };
        Ok(ScalarValue::IntervalMonthDayNano(value))
    }

    fn size(&self) -> usize {
        size_of_val(self)
            + (self.distinct.as_ref()).map_or(0, |d| d.len() * (size_of::<(i128, i128)>() + 16))
    }

    fn state(&mut self) -> DfResult<Vec<ScalarValue>> {
        if let Some(distinct) = &self.distinct {
            let values: Vec<ScalarValue> = (distinct.values())
                .map(|v| ScalarValue::IntervalMonthDayNano(Some(*v)))
                .collect();
            let interval = DataType::Interval(IntervalUnit::MonthDayNano);
            return Ok(vec![ScalarValue::List(ScalarValue::new_list_nullable(
                &values, &interval,
            ))]);
        }
        Ok(vec![
            ScalarValue::Int32(Some(self.months)),
            ScalarValue::Int32(Some(self.days)),
            ScalarValue::Int64(Some(self.time)),
            ScalarValue::Int64(Some(self.n)),
            ScalarValue::Int64(Some(self.infinite)),
            ScalarValue::Int64(Some(self.minus_infinite)),
        ])
    }

    /// interval_avg_combine.
    fn merge_batch(&mut self, states: &[ArrayRef]) -> DfResult<()> {
        if self.distinct.is_some() {
            for list in states[0].as_list::<i32>().iter().flatten() {
                for v in Self::values(&list) {
                    self.accumulate(v, 1)?;
                }
            }
            return Ok(());
        }
        let int32 = |i: usize| states[i].as_primitive::<Int32Type>();
        let int64 = |i: usize| states[i].as_primitive::<Int64Type>();
        let (months, days, time) = (int32(0), int32(1), int64(2));
        let (n, infinite, minus_infinite) = (int64(3), int64(4), int64(5));
        for row in 0..states[0].len() {
            self.add(months.value(row), days.value(row), time.value(row), 1)?;
            self.n += n.value(row);
            self.infinite += infinite.value(row);
            self.minus_infinite += minus_infinite.value(row);
        }
        Ok(())
    }
}

/// sum or avg of DISTINCT intervals (distinct_sum).
#[derive(Debug, PartialEq, Eq, Hash)]
struct DistinctSum {
    avg: bool,
    signature: Signature,
}

impl AggregateUDFImpl for DistinctSum {
    fn name(&self) -> &str {
        match self.avg {
            true => "strata_interval_avg_distinct",
            false => "strata_interval_sum_distinct",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Interval(IntervalUnit::MonthDayNano))
    }

    fn accumulator(&self, _: AccumulatorArgs) -> DfResult<Box<dyn Accumulator>> {
        Ok(Box::new(SumAccumulator::new(self.avg, true)))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DfResult<Vec<FieldRef>> {
        Ok(SumAccumulator::state_fields(args.name, true))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Postgres compares a month as 30 days and a day as 24 hours; the infinities beyond all.
    #[test]
    fn keys_compare_as_postgres_does() {
        let i = IntervalMonthDayNano::new;
        assert_eq!(span(i(1, 0, 0)), span(i(0, 30, 0)));
        assert_eq!(span(i(0, 1, 0)), span(i(0, 0, 86_400_000_000_000)));
        assert!(span(i(1, 0, 0)) < span(i(0, 31, 0)));
        assert!(span(i(0, -1, 3_600_000_000_000)) < span(i(0, 0, 0)));
        assert!(span(INTERVAL_INFINITY) > span(i(i32::MAX, i32::MAX, i64::MAX - 1)));
        assert!(span(INTERVAL_MINUS_INFINITY) < span(i(i32::MIN, i32::MIN, i64::MIN + 1)));
    }

    // A window's min and max take the order: it sorts as the span, and gives the interval back
    // with its own fields, '1 mon' and not '30 days'.
    #[test]
    fn an_order_sorts_by_span_and_holds_the_interval() {
        let i = IntervalMonthDayNano::new;
        let values = [
            INTERVAL_MINUS_INFINITY,
            i(-1, 2, -5),
            i(0, -1, 3_600_000_000_000),
            i(0, 0, 0),
            i(0, 30, 0),
            i(1, 0, 0),
            i(0, 29, 90_000_000_000_000),
            i(i32::MAX, i32::MAX, i64::MAX - 1),
            INTERVAL_INFINITY,
        ];
        for pair in values.windows(2) {
            let (a, b) = (pair[0], pair[1]);
            assert!(span(a) <= span(b), "{a:?} {b:?}");
            if span(a) < span(b) {
                assert!(order(a) < order(b), "{a:?} {b:?}");
            }
        }
        for v in values {
            assert_eq!(from_order(order(v)), v);
        }
    }

    // A key folded from a literal goes to the leaves as an interval of the same span.
    #[test]
    fn a_span_comes_back_as_an_interval_of_it() {
        let i = IntervalMonthDayNano::new;
        for v in [
            i(14, -3, 7_000),
            i(0, 0, -1_000),
            i(-1, 2, -86_399_999_999_000),
            INTERVAL_INFINITY,
            INTERVAL_MINUS_INFINITY,
        ] {
            assert_eq!(span(of_span(span(v))), span(v), "{v:?}");
        }
        assert_eq!(of_span(span(INTERVAL_INFINITY)), INTERVAL_INFINITY);
    }
}
