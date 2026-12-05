//! Window functions answered as Postgres 17 answers them: row_number, rank and dense_rank are
//! bigint and ntile integer, where DataFusion's are UInt64 (which strata describes as numeric);
//! min and max of an interval compare spans (intervals.rs), where DataFusion's compare fields;
//! of a bpchar or bpchar[] keys (bpchar.rs), where DataFusion's compare the padded values.
//! A Window node computes DataFusion's functions, and a Projection above it gives each changed
//! column Postgres's type under its own name. Keys and arguments DataFusion cannot compute in the
//! Window are a Projection's columns under it (computed_keys).

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, DFSchema, Result as DfResult};
use datafusion::logical_expr::expr::WindowFunction;
use datafusion::logical_expr::{Cast, Expr, LogicalPlan, Projection, Union, Window};

use crate::bpchar::bpchar_order;
use crate::intervals::{interval_order, is_interval};
use crate::subquery::has_subquery;

/// How a window function's column becomes Postgres's.
enum Fix {
    Cast(DataType),
    /// Computed over strata_interval_order of the interval, read back.
    Interval,
    /// Computed over strata_bpchar_order of the bpchar and read back; the planner made the call
    /// a bpchar without its length (bpchar_larger's) already.
    Bpchar,
}

/// `w` as Postgres types it: the function to compute in its place and how to read its column.
fn fix(w: &WindowFunction, input: &DFSchema) -> Option<(WindowFunction, Fix)> {
    match w.fun.name() {
        "row_number" | "rank" | "dense_rank" => Some((w.clone(), Fix::Cast(DataType::Int64))),
        "ntile" => Some((w.clone(), Fix::Cast(DataType::Int32))),
        "min" | "max" => {
            let [arg] = w.params.args.as_slice() else {
                return None;
            };
            let (order, how) = match arg {
                arg if is_interval(arg, input) => (interval_order(false), Fix::Interval),
                arg if crate::bpchar::is_bpchar(arg, input) => (bpchar_order(false), Fix::Bpchar),
                _ => return None,
            };
            let mut ordered = w.clone();
            ordered.params.args = vec![order.call(vec![arg.clone()])];
            Some((ordered, how))
        }
        _ => None,
    }
}

/// `window` with the PARTITION BY and ORDER BY keys, and arguments, DataFusion cannot compute in
/// it made columns of a Projection under it, its columns' names kept (and how many such columns
/// there are): a subquery's, correlated or not, which DataFusion runs in no Window where it is
/// correlated (subquery.rs computes the Projection's); a volatile key, which the sort under the
/// Window and the Window itself would compute twice, and DataFusion's planner refuses to find
/// sorted (`PARTITION BY random() > 0.5`). A subquery key over no column's rows is one too: left
/// in the Window, its sort merged batches of no columns, which Arrow refuses (`count(*) OVER
/// (ORDER BY (SELECT 1)) FROM t`); other keys of no column are constants by the time a sort runs.
/// Postgres computes each once a row, as the Projection does.
fn computed_keys(window: Window) -> DfResult<(Window, usize)> {
    let input = window.input.schema().clone();
    let columns = input.fields().len();
    let mut keys: Vec<Expr> = Vec::new();
    let mut column = |e: &Expr, key: bool| -> Expr {
        let computed = has_subquery(e) || (key && e.is_volatile());
        if !computed {
            return e.clone();
        }
        let k = match keys.iter().position(|k| k.clone().unalias() == *e) {
            Some(k) => k,
            None => {
                keys.push(
                    e.clone()
                        .alias(format!("__strata_window_key{}", keys.len())),
                );
                keys.len() - 1
            }
        };
        Expr::Column(Column::from_name(format!("__strata_window_key{k}")))
    };
    let mut exprs = Vec::with_capacity(window.window_expr.len());
    for (i, e) in window.window_expr.iter().enumerate() {
        let Expr::WindowFunction(w) = e.clone().unalias() else {
            exprs.push(e.clone());
            continue;
        };
        let mut w = *w;
        w.params.args = (w.params.args.iter()).map(|a| column(a, false)).collect();
        w.params.partition_by = (w.params.partition_by.iter())
            .map(|p| column(p, true))
            .collect();
        w.params.order_by = (w.params.order_by.iter())
            .map(|s| s.with_expr(column(&s.expr, true)))
            .collect();
        let (qualifier, field) = window.schema.qualified_field(columns + i);
        exprs.push(
            Expr::WindowFunction(Box::new(w)).alias_qualified(qualifier.cloned(), field.name()),
        );
    }
    if keys.is_empty() {
        return Ok((window, 0));
    }
    let added = keys.len();
    let mut projected: Vec<Expr> = input.columns().into_iter().map(Expr::Column).collect();
    projected.extend(keys);
    let projection = Projection::try_new(projected, window.input.clone())?;
    let computed = Window::try_new(exprs, Arc::new(LogicalPlan::Projection(projection)))?;
    Ok((computed, added))
}

/// Postgres's window functions where `plan` and its subqueries call them.
pub fn pg_windows(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    // The nodes above a changed column take its new type; a Union too, whose recompute_schema
    // keeps its schema while the width is the same, and type coercion would cast the bigint back.
    let mut changed = false;
    let plan = plan.transform_up_with_subqueries(|plan| {
        let LogicalPlan::Window(window) = plan else {
            return match (changed, plan) {
                (false, plan) => Ok(Transformed::no(plan)),
                (true, LogicalPlan::Union(union)) => Union::try_new_with_loose_types(union.inputs)
                    .map(|u| Transformed::yes(LogicalPlan::Union(u))),
                (true, plan) => plan.recompute_schema().map(Transformed::yes),
            };
        };
        let input = window.input.schema().clone();
        let written = window.schema.clone();
        let (window, keys) = computed_keys(window)?;
        let mut fixes = Vec::with_capacity(window.window_expr.len());
        let mut exprs = Vec::with_capacity(window.window_expr.len());
        for e in &window.window_expr {
            let (inner, alias) = match e {
                Expr::Alias(a) => (a.expr.as_ref(), Some(a)),
                e => (e, None),
            };
            let found = match inner {
                Expr::WindowFunction(w) => fix(w, &input),
                _ => None,
            };
            let Some((computed, how)) = found else {
                exprs.push(e.clone());
                fixes.push(None);
                continue;
            };
            let computed = Expr::WindowFunction(Box::new(computed));
            exprs.push(match alias {
                Some(a) => computed.alias_qualified(a.relation.clone(), a.name.clone()),
                None => computed,
            });
            fixes.push(Some(how));
        }
        if keys == 0 && fixes.iter().all(Option::is_none) {
            return match changed {
                true => LogicalPlan::Window(window)
                    .recompute_schema()
                    .map(Transformed::yes),
                false => Ok(Transformed::no(LogicalPlan::Window(window))),
            };
        }
        let computed = Window::try_new(exprs, window.input.clone())?;
        let columns = input.fields().len();
        let mut projection = Vec::with_capacity(written.fields().len());
        // The window's columns past the keys computed under it, which the Projection leaves out.
        for (i, (qualifier, field)) in written.iter().enumerate() {
            let at = if i < columns { i } else { i + keys };
            let column = Expr::Column(Column::from(computed.schema.qualified_field(at)));
            let how = i.checked_sub(columns).and_then(|w| fixes[w].as_ref());
            projection.push(match how {
                None => column,
                Some(how) => {
                    let read = match how {
                        Fix::Cast(to) => Expr::Cast(Cast::new(Box::new(column), to.clone())),
                        Fix::Interval => interval_order(true).call(vec![column]),
                        Fix::Bpchar => bpchar_order(true).call(vec![column]),
                    };
                    read.alias_qualified(qualifier.cloned(), field.name())
                }
            });
        }
        let projection = Projection::try_new(projection, Arc::new(LogicalPlan::Window(computed)))?;
        changed = true;
        Ok(Transformed::yes(LogicalPlan::Projection(projection)))
    })?;
    Ok(plan.data)
}
