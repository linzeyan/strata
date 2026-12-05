//! Subqueries DataFusion plans but cannot run: EXISTS and IN (SELECT …) among a SELECT's columns,
//! or under OR, NOT or CASE in a WHERE; and a scalar subquery correlated by more than equalities
//! (`(SELECT max(b) FROM fb WHERE fb.b < fa.a)`), which DataFusion decorrelates only by grouping
//! the subquery on the inner side of each equality; and a correlated scalar subquery that is not
//! an aggregate, which DataFusion refuses. Each becomes a column of the outer query's input,
//! computed as Postgres computes it, once a row: the input numbered (row_number), LEFT JOINed to
//! the subquery's FROM on its correlated WHERE, and grouped by the number back to one row each.
//! The subquery's aggregates count the joined rows only (FILTER on a marker the FROM side
//! carries), so `count(*)` of no rows is 0, as it is in Postgres; a subquery not aggregated is
//! its one row's value (strata_single), LIMIT 1's in ORDER BY's order (first_value), or that of
//! the one row OFFSET and LIMIT keep of the rows numbered in that order for each outer row.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int64Type};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::functions_aggregate::expr_fn::{bool_or, count, first_value};
use datafusion::functions_window::expr_fn::row_number;
use datafusion::logical_expr::expr::{
    AggregateFunction, Exists, InSubquery, SetComparison, SetQuantifier,
};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::{format_state_name, merge_schema, split_conjunction};
use datafusion::logical_expr::{
    Accumulator, Aggregate, AggregateUDF, AggregateUDFImpl, BinaryExpr, Distinct, DistinctOn, Expr,
    ExprFunctionExt, FetchType, Filter, JoinType, LogicalPlan, LogicalPlanBuilder, Operator,
    Projection, Signature, SkipType, SortExpr, Subquery, Volatility, binary_expr, lit, when,
};
use datafusion::optimizer::AnalyzerRule;
use datafusion::prelude::SessionContext;

use crate::server::Refusal;

/// Rewrites, in `plan` and its subqueries, each subquery DataFusion could not run.
pub fn rewrite_plan(plan: LogicalPlan) -> Result<LogicalPlan> {
    rewrite_all(plan, &mut 0)
}

/// rewrite_plan again, last of the analyzer's rules: for a correlated scalar subquery whose
/// equality the types' rules made a function's since (a numeric's or a jsonb's key, a date's
/// infinity kept where it is compared with a timestamp), which DataFusion no longer decorrelates.
#[derive(Debug)]
struct Again;

impl AnalyzerRule for Again {
    fn name(&self) -> &str {
        "strata_subqueries"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        // Its columns' names after those of the first run, which the plan has.
        let mut next = 0;
        let _ = plan.apply_with_subqueries(|node| {
            for field in node.schema().fields() {
                let k = (field.name().strip_prefix("__strata_sq"))
                    .and_then(|rest| rest.split('_').next()?.parse::<usize>().ok());
                if let Some(k) = k {
                    next = next.max(k + 1);
                }
            }
            Ok(TreeNodeRecursion::Continue)
        });
        rewrite_all(plan, &mut next)
    }
}

pub fn install_rule(ctx: &SessionContext) {
    ctx.add_analyzer_rule(Arc::new(Again));
}

/// `x op ANY (SELECT …)` and `x op ALL (SELECT …)`: `= ANY` as IN, which it is, and the others as
/// DataFusion's optimizer makes them (its rewrite_set_comparison.rs), a CASE of whether the
/// subquery has a row the comparison is true, NULL or false of. Here, before the types' rules, so
/// that these compare as Postgres does, not what the values store, and before LATERAL's, which
/// reads the subqueries these are.
pub fn set_comparisons(plan: LogicalPlan) -> Result<LogicalPlan> {
    let mut next = 0;
    let plan = plan.transform_up_with_subqueries(|node| {
        let schema = merge_schema(&node.inputs());
        let names = NamePreserver::new(&node);
        let node = node.map_expressions(|e| {
            let name = names.save(&e);
            let e = e.transform_up(|e| match e {
                Expr::SetComparison(s) => {
                    next += 1;
                    Ok(Transformed::yes(set_comparison(s, &schema, next)?))
                }
                e => Ok(Transformed::no(e)),
            })?;
            Ok(e.update_data(|e| name.restore(e)))
        })?;
        match node.transformed {
            true => node.data.recompute_schema().map(Transformed::yes),
            false => Ok(node),
        }
    })?;
    Ok(plan.data)
}

fn set_comparison(s: SetComparison, schema: &DFSchema, k: usize) -> Result<Expr> {
    let SetComparison {
        expr,
        subquery,
        op,
        quantifier,
    } = s;
    if op == Operator::Eq && quantifier == SetQuantifier::Any {
        return Ok(Expr::InSubquery(InSubquery::new(expr, subquery, false)));
    }
    let left = expr.transform_up(|e| match e {
        Expr::Column(c) => {
            let (_, field) = schema.qualified_field_from_column(&c)?;
            let field = Arc::clone(field);
            Ok(Transformed::yes(Expr::OuterReferenceColumn(field, c)))
        }
        e => Ok(Transformed::no(e)),
    })?;
    // The subquery under a name of its own: over the same table as the outer query, its column
    // and the outer one are both `t.a`, and once DataFusion decorrelates the EXISTS into a join
    // `t.a > t.a` reads one side only.
    let aliased = LogicalPlanBuilder::from(subquery.subquery.as_ref().clone())
        .alias(format!("__strata_set{k}"))?
        .build()?;
    let right = Expr::Column(Column::from(aliased.schema().qualified_field(0)));
    let compared = binary_expr(left.data, op, right);
    let exists = |filter: Expr| -> Result<Expr> {
        let plan = LogicalPlanBuilder::from(aliased.clone())
            .filter(filter)?
            .build()?;
        let outer_ref_columns = plan.all_out_ref_exprs();
        Ok(Expr::Exists(Exists {
            subquery: Subquery {
                subquery: Arc::new(plan),
                outer_ref_columns,
                spans: subquery.spans.clone(),
            },
            negated: false,
        }))
    };
    let null = exists(compared.clone().is_null())?;
    let (decides, value) = match quantifier {
        SetQuantifier::Any => (exists(compared.is_true())?, true),
        SetQuantifier::All => (exists(compared.is_false())?, false),
    };
    when(decides, lit(value))
        .when(null, lit(ScalarValue::Boolean(None)))
        .otherwise(lit(!value))
}

fn rewrite_all(plan: LogicalPlan, next: &mut usize) -> Result<LogicalPlan> {
    Ok(plan
        .transform_up_with_subqueries(|node| rewrite(node, next))?
        .data)
}

/// How far a subquery's reading of outer queries reaches, from where it is, over `input`.
#[derive(PartialEq)]
enum Reach {
    /// Its own nodes read `input`'s columns, if any.
    Own,
    /// A subquery of its reads `input`'s columns too, which attach and DataFusion do not join.
    Nested,
    /// Its own nodes read an enclosing query's columns: that query's rewrite computes it, once
    /// these are its own (lateral.rs binds them).
    Beyond,
}

fn reach(subquery: &Subquery, input: &DFSchema) -> Reach {
    let mut reach = Reach::Own;
    let _ = subquery.subquery.apply(|node| {
        for e in node.expressions() {
            let _ = e.apply(|e| {
                match e {
                    Expr::OuterReferenceColumn(_, c) if !input.has_column(c) => {
                        reach = Reach::Beyond;
                        return Ok(TreeNodeRecursion::Stop);
                    }
                    Expr::ScalarSubquery(s)
                    | Expr::Exists(Exists { subquery: s, .. })
                    | Expr::InSubquery(InSubquery { subquery: s, .. })
                        if reads(&s.subquery, input) =>
                    {
                        reach = Reach::Nested;
                    }
                    _ => {}
                }
                Ok(TreeNodeRecursion::Continue)
            });
            if reach == Reach::Beyond {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    reach
}

/// Whether `plan` or a subquery of its reads a column of `schema` as an outer query's.
fn reads(plan: &LogicalPlan, schema: &DFSchema) -> bool {
    let mut found = false;
    let _ = plan.apply_with_subqueries(|node| {
        found = node.expressions().iter().any(|e| {
            e.exists(|e| Ok(matches!(e, Expr::OuterReferenceColumn(_, c) if schema.has_column(c))))
                .unwrap_or(true)
        });
        Ok(match found {
            true => TreeNodeRecursion::Stop,
            false => TreeNodeRecursion::Continue,
        })
    });
    found
}

/// Whether `e` holds a subquery.
pub(crate) fn has_subquery(e: &Expr) -> bool {
    e.exists(|e| {
        Ok(matches!(
            e,
            Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_)
        ))
    })
    .unwrap_or(false)
}

/// A Sort by subqueries (`ORDER BY (SELECT o.a FROM db LIMIT 1)`), which DataFusion runs only
/// in a Projection or Filter: their values computed by a Projection under it, rewritten as a
/// select list's, the sort by those columns, and the columns dropped above it.
fn sorted(
    sort: datafusion::logical_expr::Sort,
    next: &mut usize,
) -> Result<Transformed<LogicalPlan>> {
    let columns: Vec<Expr> = (sort.input.schema().columns().into_iter())
        .map(Expr::Column)
        .collect();
    // The outer columns the subqueries read, which DataFusion's missing columns of an ORDER BY
    // leave out of the select list's Projection under the Sort (they are in no column_refs).
    let mut read: Vec<Column> = vec![];
    for s in &sort.expr {
        let _ = s.expr.apply(|e| {
            if let Expr::ScalarSubquery(q)
            | Expr::Exists(Exists { subquery: q, .. })
            | Expr::InSubquery(InSubquery { subquery: q, .. }) = e
            {
                for r in &q.outer_ref_columns {
                    if let Expr::OuterReferenceColumn(_, c) = r
                        && !sort.input.schema().has_column(c)
                        && !read.contains(c)
                    {
                        read.push(c.clone());
                    }
                }
            }
            Ok(TreeNodeRecursion::Continue)
        });
    }
    let input = match sort.input.as_ref() {
        LogicalPlan::Projection(p)
            if !read.is_empty() && read.iter().all(|c| p.input.schema().has_column(c)) =>
        {
            let mut widened = p.expr.clone();
            widened.extend(read.into_iter().map(Expr::Column));
            Arc::new(LogicalPlan::Projection(Projection::try_new(
                widened,
                Arc::clone(&p.input),
            )?))
        }
        _ => sort.input,
    };
    let mut exprs: Vec<Expr> = (input.schema().columns().into_iter())
        .map(Expr::Column)
        .collect();
    let mut keys = Vec::with_capacity(sort.expr.len());
    for (k, s) in sort.expr.into_iter().enumerate() {
        if has_subquery(&s.expr) {
            let name = format!("__strata_sq{next}_sort{k}");
            exprs.push(s.expr.alias(&name));
            keys.push(SortExpr::new(
                Expr::Column(Column::from_name(name)),
                s.asc,
                s.nulls_first,
            ));
        } else {
            keys.push(s);
        }
    }
    *next += 1;
    let projection = LogicalPlan::Projection(Projection::try_new(exprs, input)?);
    let projection = rewrite(projection, next)?.data;
    let plan = LogicalPlanBuilder::from(projection)
        .sort_with_limit(keys, sort.fetch)?
        .project(columns)?
        .build()?;
    Ok(Transformed::yes(plan))
}

/// A DISTINCT ON whose items, ORDER BY or select list have a subquery, which DataFusion runs in
/// no Distinct where it is correlated: each such expression a column of a Projection under it,
/// as `sorted` makes an ORDER BY's, which Again's run of rewrite_all computes (this run has passed
/// the node by). One expression is one column, so that the ORDER BY still begins with the ON
/// items.
fn distinct_on(on: DistinctOn, next: &mut usize) -> Result<Transformed<LogicalPlan>> {
    let DistinctOn {
        on_expr,
        select_expr,
        sort_expr,
        input,
        schema,
    } = on;
    let k = *next;
    *next += 1;
    let mut exprs: Vec<Expr> = (input.schema().columns().into_iter())
        .map(Expr::Column)
        .collect();
    let mut moved: Vec<(Expr, Expr)> = vec![];
    let mut column = |e: Expr, what: &str, i: usize| -> Expr {
        if !has_subquery(&e) {
            return e;
        }
        if let Some((_, c)) = moved.iter().find(|(o, _)| *o == e) {
            return c.clone();
        }
        let name = format!("__strata_sq{k}_{what}{i}");
        exprs.push(e.clone().alias(&name));
        let c = Expr::Column(Column::from_name(name));
        moved.push((e, c.clone()));
        c
    };
    let on_expr: Vec<Expr> = (on_expr.into_iter().enumerate())
        .map(|(i, e)| column(e, "on", i))
        .collect();
    let sort_expr = sort_expr.map(|sort| {
        (sort.into_iter().enumerate())
            .map(|(i, s)| {
                let e = column(s.expr.clone(), "sort", i);
                s.with_expr(e)
            })
            .collect::<Vec<_>>()
    });
    let select_expr: Vec<Expr> = (select_expr.into_iter().zip(schema.iter()).enumerate())
        .map(|(i, (e, (qualifier, field)))| match has_subquery(&e) {
            true => {
                column(e.unalias(), "item", i).alias_qualified(qualifier.cloned(), field.name())
            }
            false => e,
        })
        .collect();
    let projection = LogicalPlan::Projection(Projection::try_new(exprs, input)?);
    let on = DistinctOn::try_new(on_expr, select_expr, sort_expr, Arc::new(projection))?;
    Ok(Transformed::yes(LogicalPlan::Distinct(Distinct::On(on))))
}

/// `plan` with its VALUES cells that have a subquery computed by a Projection over the VALUES,
/// as a SELECT's items are, by DataFusion's planner and by rewrite_plan here: DataFusion
/// computes a VALUES as it plans it, before any subquery has run (`ScalarSubqueryExpr evaluated
/// before the subquery was executed`: `INSERT INTO t VALUES (1, (SELECT …))`), and plans EXISTS
/// and IN in no VALUES. The VALUES numbers its rows and keeps a NULL in such a cell; the
/// Projection's column is a CASE of the row's number, with the marks the VALUES' column has
/// (pgtypes::with_marks), under its name.
pub fn computed_values(plan: LogicalPlan) -> Result<LogicalPlan> {
    let plan = plan.transform_up_with_subqueries(|node| {
        let LogicalPlan::Values(values) = node else {
            return Ok(Transformed::no(node));
        };
        if !values.values.iter().flatten().any(has_subquery) {
            return Ok(Transformed::no(LogicalPlan::Values(values)));
        }
        let schema = Arc::clone(&values.schema);
        // The name a VALUES column has where DataFusion makes the node again from its rows
        // (update_schema_data_type, as a cached plan's parameters are given), which it does.
        let row_name = format!("column{}", schema.fields().len() + 1);
        let mut rows = Vec::with_capacity(values.values.len());
        for (i, row) in values.values.iter().enumerate() {
            let mut cells = Vec::with_capacity(row.len() + 1);
            for (e, field) in row.iter().zip(schema.fields()) {
                // The column's marks, which the rows have alike where the node is made again.
                let marks = datafusion::common::metadata::FieldMetadata::new_from_field(field);
                cells.push(match has_subquery(e) {
                    true => Expr::Literal(ScalarValue::try_from(field.data_type())?, Some(marks)),
                    false => e.clone(),
                });
            }
            cells.push(lit(i as i64));
            rows.push(cells);
        }
        let mut fields: Vec<_> = (schema.iter())
            .map(|(q, f)| (q.cloned(), Arc::clone(f)))
            .collect();
        fields.push((
            None,
            Arc::new(Field::new(&row_name, DataType::Int64, false)),
        ));
        let numbered = LogicalPlan::Values(datafusion::logical_expr::Values {
            schema: Arc::new(DFSchema::new_with_metadata(
                fields,
                schema.metadata().clone(),
            )?),
            values: rows,
        });
        let mut exprs = Vec::with_capacity(schema.fields().len());
        for (j, (qualifier, field)) in schema.iter().enumerate() {
            let column = Expr::Column(Column::new(qualifier.cloned(), field.name()));
            let computed: Vec<(usize, &Expr)> = (values.values.iter().enumerate())
                .filter(|(_, row)| has_subquery(&row[j]))
                .map(|(i, row)| (i, &row[j]))
                .collect();
            let Some(((first, cell), rest)) = computed.split_first() else {
                exprs.push(column);
                continue;
            };
            let row = |i: usize| Expr::Column(Column::from_name(&row_name)).eq(lit(i as i64));
            let mut case = when(row(*first), (*cell).clone());
            for (i, cell) in rest {
                case = case.when(row(*i), (*cell).clone());
            }
            let case = crate::pgtypes::with_marks(case.otherwise(column)?, field.metadata());
            exprs.push(case.alias_qualified(qualifier.cloned(), field.name()));
        }
        let projection = Projection::try_new_with_schema(exprs, Arc::new(numbered), schema)?;
        Ok(Transformed::yes(LogicalPlan::Projection(projection)))
    })?;
    Ok(plan.data)
}

fn rewrite(node: LogicalPlan, next: &mut usize) -> Result<Transformed<LogicalPlan>> {
    let (exprs, filter) = match &node {
        LogicalPlan::Projection(p) => (p.expr.clone(), false),
        LogicalPlan::Filter(f) => (vec![f.predicate.clone()], true),
        LogicalPlan::Aggregate(a) => return arguments(a, next),
        LogicalPlan::Sort(sort) if sort.expr.iter().any(|s| has_subquery(&s.expr)) => {
            return sorted(sort.clone(), next);
        }
        LogicalPlan::Distinct(Distinct::On(on))
            if (on.on_expr.iter().chain(&on.select_expr)).any(has_subquery)
                || (on.sort_expr.iter().flatten()).any(|s| has_subquery(&s.expr)) =>
        {
            return distinct_on(on.clone(), next);
        }
        _ => return Ok(Transformed::no(node)),
    };
    let mut input = node.inputs()[0].clone();
    let mut changed = false;
    let mut rewritten = Vec::with_capacity(exprs.len());
    let names = NamePreserver::new(&node);
    for expr in exprs {
        let name = names.save(&expr);
        // A WHERE's own EXISTS and IN, ANDed, DataFusion runs as semi and anti joins.
        let parts: Vec<Expr> = match filter {
            true => split_conjunction(&expr).into_iter().cloned().collect(),
            false => vec![expr],
        };
        let mut done = Vec::with_capacity(parts.len());
        for part in parts {
            if filter
                && let Expr::Exists(Exists { subquery, .. })
                | Expr::InSubquery(InSubquery { subquery, .. }) = &part
                && reach(subquery, input.schema()) == Reach::Own
                && joinable(subquery)
            {
                done.push(part);
                continue;
            }
            let part = part.transform_down(|e| {
                let subquery = match &e {
                    Expr::ScalarSubquery(s) => s,
                    Expr::Exists(Exists { subquery, .. })
                    | Expr::InSubquery(InSubquery { subquery, .. }) => subquery,
                    _ => return Ok(Transformed::no(e)),
                };
                let reach = reach(subquery, input.schema());
                let runs = match &e {
                    _ if reach != Reach::Own => false,
                    Expr::ScalarSubquery(s) => {
                        equalities_only(s) && (aggregated(s) || s.outer_ref_columns.is_empty())
                    }
                    _ => false,
                };
                if runs || reach == Reach::Beyond {
                    return Ok(Transformed::new(e, false, TreeNodeRecursion::Jump));
                }
                // A subquery that reads the outer row deeper than attach joins it: as a LATERAL
                // one, whose subqueries, which read it now as their own outer query's, are
                // rewritten in turn.
                let attached = match reach {
                    Reach::Own => attach(&input, &e, *next)?,
                    _ => None,
                };
                let attached = match attached {
                    Some(attached) => Some(attached),
                    None => match crate::lateral::subquery(&input, &e, *next)? {
                        Some((plan, column)) => {
                            *next += 1;
                            Some((rewrite_all(plan, next)?, column))
                        }
                        None => None,
                    },
                };
                match attached {
                    Some((plan, column)) => {
                        input = plan;
                        *next += 1;
                        changed = true;
                        Ok(Transformed::new(column, true, TreeNodeRecursion::Jump))
                    }
                    None => Ok(Transformed::new(e, false, TreeNodeRecursion::Jump)),
                }
            })?;
            done.push(part.data);
        }
        rewritten.push(match filter {
            true => done
                .into_iter()
                .reduce(Expr::and)
                .expect("a WHERE has a predicate"),
            false => name.restore(done.into_iter().next().expect("one expression")),
        });
    }
    if !changed {
        return Ok(Transformed::no(node));
    }
    let input = Arc::new(input);
    Ok(Transformed::yes(match node {
        LogicalPlan::Projection(_) => {
            LogicalPlan::Projection(Projection::try_new(rewritten, input)?)
        }
        LogicalPlan::Filter(f) => {
            let predicate = rewritten.pop().expect("a WHERE has a predicate");
            let filtered = LogicalPlan::Filter(Filter::try_new(predicate, input)?);
            // The columns the subqueries added go: the Filter's schema is its input's.
            let columns = f.input.schema().columns().into_iter().map(Expr::Column);
            LogicalPlanBuilder::from(filtered)
                .project(columns)?
                .build()?
        }
        _ => unreachable!("matched above"),
    }))
}

/// Whether DataFusion joins `subquery`, a WHERE's own EXISTS or IN: it pulls the outer query's
/// columns up from WHEREs, not from a FROM function's arguments (`unnest(t.a)`,
/// `generate_series(1, t.n)`) or the SELECT list (`k IN (SELECT t.k + g …)`), which it leaves to
/// its physical plan to fail on. Those are computed as a SELECT list's subqueries are.
fn joinable(subquery: &Subquery) -> bool {
    !subquery
        .subquery
        .exists(|node| {
            Ok(!matches!(node, LogicalPlan::Filter(_)) && node.expressions().iter().any(has_outer))
        })
        .unwrap_or(true)
}

/// `a` with the subqueries of its keys and its aggregates' arguments, `GROUP BY x = ANY (SELECT
/// …)`, `sum((SELECT price FROM p WHERE p.id = o.item))`, which DataFusion runs in no aggregate,
/// computed in a SELECT list under it: there an uncorrelated one runs once, and the others as in
/// any SELECT list.
fn arguments(a: &Aggregate, next: &mut usize) -> Result<Transformed<LogicalPlan>> {
    let mut moved = Vec::new();
    let names = NamePreserver::new_for_projection();
    let mut move_out = |e: &Expr| -> Result<Expr> {
        let name = names.save(e);
        let e = e.clone().transform_down(|e| match e {
            Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) => {
                let column = format!("__strata_sq{next}_argument");
                *next += 1;
                moved.push(e.alias(&column));
                let column = Expr::Column(Column::from_name(column));
                Ok(Transformed::new(column, true, TreeNodeRecursion::Jump))
            }
            e => Ok(Transformed::no(e)),
        })?;
        Ok(name.restore(e.data))
    };
    let group_expr = a
        .group_expr
        .iter()
        .map(&mut move_out)
        .collect::<Result<Vec<_>>>()?;
    let aggr_expr = a
        .aggr_expr
        .iter()
        .map(&mut move_out)
        .collect::<Result<Vec<_>>>()?;
    if moved.is_empty() {
        return Ok(Transformed::no(LogicalPlan::Aggregate(a.clone())));
    }
    let columns = a.input.schema().columns().into_iter().map(Expr::Column);
    let select = Projection::try_new(columns.chain(moved).collect(), a.input.clone())?;
    let select = rewrite(LogicalPlan::Projection(select), next)?.data;
    Ok(Transformed::yes(LogicalPlan::Aggregate(
        Aggregate::try_new(Arc::new(select), group_expr, aggr_expr)?,
    )))
}

/// Whether `subquery` is uncorrelated, or correlated by `inner = outer` conjuncts of WHEREs only,
/// which DataFusion runs as a join: the inner side a column, which it groups the subquery by (its
/// decorrelate.rs can_pullup_over_aggregation), not `i.k + 1` or the key the types' rules compare
/// a jsonb or a numeric by. DataFusion pulls up a cast of a column too, but attach answers those
/// correctly as well, so they need not count here.
fn equalities_only(subquery: &Subquery) -> bool {
    let mut equalities = true;
    let _ = subquery.subquery.apply(|node| {
        for e in node.expressions() {
            if !has_outer(&e) {
                continue;
            }
            let LogicalPlan::Filter(_) = node else {
                equalities = false;
                return Ok(TreeNodeRecursion::Stop);
            };
            for part in split_conjunction(&e).into_iter().filter(|p| has_outer(p)) {
                let Expr::BinaryExpr(BinaryExpr {
                    left,
                    op: Operator::Eq,
                    right,
                }) = part
                else {
                    equalities = false;
                    return Ok(TreeNodeRecursion::Stop);
                };
                let outer_only = |e: &Expr| has_outer(e) && e.column_refs().is_empty();
                let column = |e: &Expr| matches!(e, Expr::Column(_));
                if !(outer_only(left) && column(right) || outer_only(right) && column(left)) {
                    equalities = false;
                    return Ok(TreeNodeRecursion::Stop);
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    equalities
}

/// Whether `subquery` is an aggregate without GROUP BY (under its SELECT list, if any): DataFusion
/// decorrelates a scalar subquery on the condition that it has one row, which only that has.
fn aggregated(subquery: &Subquery) -> bool {
    let plan = match subquery.subquery.as_ref() {
        LogicalPlan::Projection(p) => p.input.as_ref(),
        plan => plan,
    };
    matches!(plan, LogicalPlan::Aggregate(a) if a.group_expr.is_empty())
}

/// `x IN (SELECT y …)` as `outer(x) IN (SELECT inner(y) …)`: for a type whose `=` compares keys of
/// the values (numeric's trimmed text, interval's and jsonb's keys), as its rule's IN list does.
/// DataFusion's semi and anti joins compare what the values store.
pub(crate) fn keyed_in(
    in_subquery: InSubquery,
    outer: impl FnOnce(Expr) -> Expr,
    inner: impl FnOnce(Expr) -> Expr,
) -> Result<Expr> {
    let InSubquery {
        expr,
        subquery,
        negated,
    } = in_subquery;
    let schema = subquery.subquery.schema();
    let value = inner(Expr::Column(Column::from(schema.qualified_field(0))));
    let plan = LogicalPlanBuilder::from(subquery.subquery.as_ref().clone())
        .project(vec![value])?
        .build()?;
    let subquery = Subquery {
        subquery: Arc::new(plan),
        ..subquery
    };
    Ok(Expr::InSubquery(InSubquery::new(
        Box::new(outer(*expr)),
        subquery,
        negated,
    )))
}

fn has_outer(e: &Expr) -> bool {
    e.exists(|e| Ok(matches!(e, Expr::OuterReferenceColumn(..))))
        .unwrap_or(true)
}

/// `input` with the value of `subquery_expr` for each of its rows as one more column, and the
/// column; None when the subquery is not of a shape this rewrites: a scalar one is an aggregate
/// without GROUP BY or rows (Rows), IN's selects one value, and in each the outer query's columns
/// are read in the SELECT list and ORDER BY and in a WHERE right over the FROM, not deeper.
fn attach(
    input: &LogicalPlan,
    subquery_expr: &Expr,
    k: usize,
) -> Result<Option<(LogicalPlan, Expr)>> {
    let (subquery, negated) = match subquery_expr {
        Expr::ScalarSubquery(s) => (s, false),
        Expr::Exists(Exists { subquery, negated }) => (subquery, *negated),
        Expr::InSubquery(InSubquery {
            subquery, negated, ..
        }) => (subquery, *negated),
        _ => return Ok(None),
    };
    let mut plan = subquery.subquery.as_ref();
    let mut select = None;
    if let LogicalPlan::Projection(p) = plan {
        select = Some(p);
        plan = p.input.as_ref();
    }
    let mut aggregate = None;
    let mut rows = None;
    if let Expr::ScalarSubquery(_) = subquery_expr {
        match plan {
            LogicalPlan::Aggregate(a) if a.group_expr.is_empty() => {
                aggregate = Some(a);
                plan = a.input.as_ref();
            }
            LogicalPlan::Aggregate(a) if !a.aggr_expr.is_empty() => return Ok(None),
            _ => {
                let r = Rows::of(subquery.subquery.as_ref())?;
                plan = r.under;
                rows = Some(r);
            }
        }
    }
    let mut predicate = None;
    if let LogicalPlan::Filter(f) = plan {
        predicate = Some(&f.predicate);
        plan = f.input.as_ref();
    }
    let from = plan;
    if from.exists(|node| Ok(node.expressions().iter().any(has_outer)))? {
        return Ok(None);
    }
    let name = |what: &str| format!("__strata_sq{k}_{what}");
    // The FROM under a name of its own: the outer query may read the same tables.
    let Ok(aliased) = LogicalPlanBuilder::from(from.clone()).alias(name("from")) else {
        return Ok(None);
    };
    let aliased = aliased.build()?;
    let mut columns: HashMap<Column, Expr> = from
        .schema()
        .columns()
        .into_iter()
        .zip(aliased.schema().columns())
        .map(|(c, a)| (c, Expr::Column(a)))
        .collect();
    let marker = Expr::Column(Column::from_name(name("joined")));
    let mut side: Vec<Expr> = aliased
        .schema()
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect();
    side.push(lit(true).alias(name("joined")));
    let side = LogicalPlanBuilder::from(aliased).project(side)?.build()?;
    // In the join the outer columns are the input's own; above the grouping, first_value's.
    let inner = |e: &Expr, columns: &HashMap<Column, Expr>| -> Result<Expr> {
        Ok(e.clone()
            .transform(|e| {
                Ok(match e {
                    Expr::Column(c) => match columns.get(&c) {
                        Some(to) => Transformed::yes(to.clone()),
                        None => Transformed::no(Expr::Column(c)),
                    },
                    Expr::OuterReferenceColumn(_, c) => match columns.get(&c) {
                        Some(to) => Transformed::yes(to.clone()),
                        None => Transformed::yes(Expr::Column(c)),
                    },
                    e => Transformed::no(e),
                })
            })?
            .data)
    };
    let numbered = LogicalPlanBuilder::from(input.clone())
        .window(vec![row_number().alias(name("row"))])?
        .build()?;
    // Every row of the FROM for an uncorrelated subquery: DataFusion's join takes a condition.
    let on = match predicate {
        Some(p) => inner(p, &columns)?,
        None => lit(true),
    };
    let mut joined = LogicalPlanBuilder::from(numbered)
        .join_on(side, JoinType::Left, [on])?
        .build()?;
    // An aggregate of the joined rows only: not of the NULLs a row without any has.
    let only_joined = |e: Expr| -> Expr {
        let (e, alias) = match e {
            Expr::Alias(a) => (*a.expr, Some(a.name)),
            e => (e, None),
        };
        let e = match e {
            Expr::AggregateFunction(mut f) => {
                let joined = marker.clone().is_not_null();
                f.params.filter = Some(Box::new(match f.params.filter.take() {
                    Some(filter) => filter.and(joined),
                    None => joined,
                }));
                Expr::AggregateFunction(f)
            }
            e => e,
        };
        match alias {
            Some(alias) => e.alias(alias),
            None => e,
        }
    };
    let outer: Vec<(Column, String)> = input
        .schema()
        .columns()
        .into_iter()
        .enumerate()
        .map(|(i, c)| (c, name(&i.to_string())))
        .collect();
    let mut aggregates: Vec<Expr> = outer
        .iter()
        .map(|(c, as_name)| first_value(Expr::Column(c.clone()), vec![]).alias(as_name))
        .collect();
    let value = match (subquery_expr, aggregate) {
        (Expr::ScalarSubquery(_), Some(aggregate)) => {
            for (i, e) in aggregate.aggr_expr.iter().enumerate() {
                let field = aggregate.schema.field(i).name();
                aggregates.push(only_joined(inner(e, &columns)?).alias(field));
            }
            match select {
                Some(select) => select.expr[0].clone(),
                None => Expr::Column(Column::from_name(aggregate.schema.field(0).name())),
            }
        }
        (Expr::ScalarSubquery(_), None) => {
            let rows = rows.expect("a scalar subquery not aggregated");
            let value = inner(&rows.value, &columns)?;
            let order = (rows.order.into_iter())
                .map(|s| Ok(s.with_expr(inner(&s.expr, &columns)?)))
                .collect::<Result<Vec<_>>>()?;
            let keys = (rows.keys)
                .map(|keys| keys.iter().map(|k| inner(k, &columns)).collect())
                .transpose()?;
            let mut window = None;
            let one = match (rows.skip, rows.fetch) {
                // ORDER BY ... LIMIT 1, the common one: its first row, no row kept or numbered.
                (0, Some(1)) => first_value(value, order),
                (0, None) => single(value, keys, None),
                // OFFSET, or LIMIT past 1: the rows in its window, numbered in its order for
                // each outer row, of which there must be one at most still.
                (skip, fetch) => {
                    let rank = Expr::Column(Column::from_name(name("rank")));
                    let row = Expr::Column(Column::from_name(name("row")));
                    // Numbered in no order, where the subquery has none: DataFusion's window
                    // refuses an empty ORDER BY.
                    let numbered = row_number().partition_by(vec![row]);
                    let numbered = match order.is_empty() {
                        true => numbered.build()?,
                        false => numbered.order_by(order).build()?,
                    };
                    window = Some(numbered.alias(name("rank")));
                    let after = rank.clone().gt(lit(skip as u64));
                    let within = match fetch {
                        Some(fetch) => after.and(rank.lt_eq(lit((skip + fetch) as u64))),
                        None => after,
                    };
                    single(value, keys, Some(within))
                }
            };
            if let Some(window) = window {
                joined = LogicalPlanBuilder::from(joined)
                    .window(vec![window])?
                    .build()?;
            }
            // Of the joined rows only, NULL without any: the value may read the outer row only,
            // which the row of NULLs an outer row without any joined has too
            // (`(SELECT o.a FROM t WHERE false)`). A FILTER, not a CASE over the value: a CASE
            // loses the field's metadata, numeric's among them.
            aggregates.push(only_joined(one).alias(name("one")));
            Expr::Column(Column::from_name(name("one")))
        }
        (Expr::Exists(_), _) => {
            aggregates.push(count(marker.clone()).alias(name("count")));
            Expr::Column(Column::from_name(name("count"))).gt(lit(0i64))
        }
        (Expr::InSubquery(InSubquery { expr, .. }), _) => {
            let Some(select) = select.filter(|s| s.expr.len() == 1) else {
                return Ok(None);
            };
            let equal = expr.as_ref().clone().eq(inner(&select.expr[0], &columns)?);
            // Of the joined rows only: the NULLs' may equal where the subquery reads the outer row.
            aggregates.push(only_joined(bool_or(equal.clone())).alias(name("any")));
            aggregates.push(only_joined(bool_or(equal.is_null())).alias(name("null")));
            // Postgres's IN: true when a value is equal, NULL when none is but one compared NULL.
            when(Expr::Column(Column::from_name(name("any"))), lit(true))
                .when(
                    Expr::Column(Column::from_name(name("null"))),
                    lit(ScalarValue::Boolean(None)),
                )
                .otherwise(lit(false))?
        }
        _ => return Ok(None),
    };
    let value = if negated { !value } else { value };
    let grouped = LogicalPlanBuilder::from(joined)
        .aggregate(
            vec![Expr::Column(Column::from_name(name("row")))],
            aggregates,
        )?
        .build()?;
    // Above the grouping the outer columns are first_value's, under their own names again.
    columns = outer
        .iter()
        .map(|(c, as_name)| (c.clone(), Expr::Column(Column::from_name(as_name))))
        .collect();
    let mut exprs: Vec<Expr> = outer
        .iter()
        .map(|(c, as_name)| {
            Expr::Column(Column::from_name(as_name)).alias_qualified(c.relation.clone(), &c.name)
        })
        .collect();
    exprs.push(inner(&value, &columns)?.alias(name("value")));
    let plan = LogicalPlanBuilder::from(grouped).project(exprs)?.build()?;
    Ok(Some((plan, Expr::Column(Column::from_name(name("value"))))))
}

/// A scalar subquery's rows, not aggregated: the value of its one column, and which row gives it.
struct Rows<'a> {
    value: Expr,
    /// OFFSET and LIMIT, in ORDER BY's order.
    skip: usize,
    fetch: Option<usize>,
    order: Vec<SortExpr>,
    /// DISTINCT's (none: the value) or GROUP BY's: of the rows equal in these, one counts.
    keys: Option<Vec<Expr>>,
    /// The node under the SELECT list, ORDER BY, LIMIT and DISTINCT.
    under: &'a LogicalPlan,
}

impl<'a> Rows<'a> {
    fn of(top: &'a LogicalPlan) -> Result<Rows<'a>> {
        let mut value = Expr::Column(top.schema().columns()[0].clone());
        let (mut skip, mut fetch, mut limited) = (0, None, false);
        let mut order = Vec::new();
        let mut sorted = false;
        let mut keys: Option<Vec<Expr>> = None;
        let mut plan = top;
        loop {
            match plan {
                LogicalPlan::Projection(p) => {
                    let through = |e: Expr| through(e, &p.schema, &p.expr);
                    value = through(value)?;
                    order = (order.into_iter())
                        .map(|s: SortExpr| Ok(s.with_expr(through(s.expr.clone())?)))
                        .collect::<Result<_>>()?;
                    keys = keys
                        .map(|keys| keys.into_iter().map(through).collect())
                        .transpose()?;
                    plan = p.input.as_ref();
                }
                LogicalPlan::Limit(l) if !limited && !sorted && keys.is_none() => {
                    let (SkipType::Literal(s), FetchType::Literal(f)) =
                        (l.get_skip_type()?, l.get_fetch_type()?)
                    else {
                        break;
                    };
                    (skip, fetch, limited) = (s, f, true);
                    plan = l.input.as_ref();
                }
                LogicalPlan::Sort(s) if s.fetch.is_none() && !sorted => {
                    // Without a LIMIT the order of the one row there may be does not matter.
                    if limited {
                        order = s.expr.clone();
                    }
                    sorted = true;
                    plan = s.input.as_ref();
                }
                LogicalPlan::Distinct(Distinct::All(input)) if !limited && keys.is_none() => {
                    keys = Some(vec![]);
                    plan = input.as_ref();
                }
                // GROUP BY without aggregates: a row a group.
                LogicalPlan::Aggregate(a)
                    if !limited
                        && keys.is_none()
                        && a.aggr_expr.is_empty()
                        && !a
                            .group_expr
                            .iter()
                            .any(|e| matches!(e, Expr::GroupingSet(_))) =>
                {
                    value = through(value, &a.schema, &a.group_expr)?;
                    keys = Some(a.group_expr.clone());
                    plan = a.input.as_ref();
                }
                _ => break,
            }
        }
        Ok(Rows {
            value,
            skip,
            fetch,
            order,
            keys,
            under: plan,
        })
    }
}

/// `e` over the columns of a node's input: each of the node's columns in `schema` its expression
/// in `exprs`.
fn through(e: Expr, schema: &DFSchema, exprs: &[Expr]) -> Result<Expr> {
    Ok(e.transform(|e| {
        Ok(match e {
            Expr::Column(c) => match schema.index_of_column(&c) {
                Ok(i) if i < exprs.len() => Transformed::yes(exprs[i].clone().unalias()),
                _ => Transformed::no(Expr::Column(c)),
            },
            e => Transformed::no(e),
        })
    })?
    .data)
}

const SINGLE: &str = "strata_single";

/// Postgres's words (ExecScanSubPlan, ExecSetParamPlan).
pub(crate) const MORE_THAN_ONE_ROW: &str =
    "more than one row returned by a subquery used as an expression";

/// strata_single(`value`) of the rows `filter` passes; of those equal in `keys` (with the value)
/// one, where there are keys.
pub(crate) fn single(value: Expr, keys: Option<Vec<Expr>>, filter: Option<Expr>) -> Expr {
    let distinct = keys.is_some();
    let args = std::iter::once(value).chain(keys.into_iter().flatten());
    Expr::AggregateFunction(AggregateFunction::new_udf(
        Arc::new(single_udaf()),
        args.collect(),
        distinct,
        filter.map(Box::new),
        vec![],
        None,
    ))
}

/// The value `e` carries where it is one of the aggregates a scalar subquery's value comes up
/// by: strata_single's, and first_value's of a LIMIT 1 in an order. Postgres has neither, and
/// what they answer is of their argument's type.
pub(crate) fn carried(e: &Expr) -> Option<&Expr> {
    match e {
        Expr::Alias(a) => carried(&a.expr),
        Expr::AggregateFunction(f) if matches!(f.func.name(), "first_value" | SINGLE) => {
            f.params.args.first()
        }
        _ => None,
    }
}

/// The value (its first argument) of a scalar subquery's one row, NULL without any, Postgres's
/// 21000 with more (its ExecScanSubPlan); with DISTINCT, rows equal in every argument are one.
pub fn single_udaf() -> AggregateUDF {
    AggregateUDF::new_from_impl(Single {
        signature: Signature::variadic_any(Volatility::Immutable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Single {
    signature: Signature,
}

impl AggregateUDFImpl for Single {
    fn name(&self) -> &str {
        SINGLE
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }

    /// The value's field, its metadata too: a numeric is text marked as numeric (pgtypes.rs).
    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        Ok(Arc::new(
            Field::new(SINGLE, arg_fields[0].data_type().clone(), true)
                .with_metadata(arg_fields[0].metadata().clone()),
        ))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let mut fields: Vec<FieldRef> = (args.input_fields.iter().enumerate())
            .map(|(i, f)| {
                let name = format_state_name(args.name, &format!("argument{i}"));
                Arc::new(Field::new(name, f.data_type().clone(), true))
            })
            .collect();
        let rows = format_state_name(args.name, "rows");
        fields.push(Arc::new(Field::new(rows, DataType::Int64, true)));
        Ok(fields)
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let nulls = (args.expr_fields.iter())
            .map(|f| ScalarValue::try_from(f.data_type()))
            .collect::<Result<_>>()?;
        Ok(Box::new(One {
            row: nulls,
            rows: 0,
            distinct: args.is_distinct,
        }))
    }
}

/// `a`'s value at `i`, of `a`'s type: ScalarValue's of a list makes the element field anew,
/// without its marks (a numeric[]'s), and the aggregate's batch would not be of its schema.
fn value_at(a: &ArrayRef, i: usize) -> Result<ScalarValue> {
    match ScalarValue::try_from_array(a, i)? {
        ScalarValue::List(list) if list.data_type() != a.data_type() => {
            let list = cast(list.as_ref(), a.data_type())?;
            Ok(ScalarValue::List(Arc::new(list.as_list::<i32>().clone())))
        }
        value => Ok(value),
    }
}

#[derive(Debug)]
struct One {
    /// The arguments of the row, NULLs before any.
    row: Vec<ScalarValue>,
    rows: i64,
    distinct: bool,
}

impl One {
    fn add(&mut self, arrays: &[ArrayRef], i: usize, rows: i64) -> Result<()> {
        if rows == 0 {
            return Ok(());
        }
        let row = (arrays.iter())
            .map(|a| value_at(a, i))
            .collect::<Result<Vec<_>>>()?;
        if rows > 1 || self.rows > 0 && !(self.distinct && row == self.row) {
            return Err(DataFusionError::External(Box::new(Refusal::new(
                "21000",
                MORE_THAN_ONE_ROW,
            ))));
        }
        (self.row, self.rows) = (row, 1);
        Ok(())
    }
}

impl Accumulator for One {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for i in 0..values[0].len() {
            self.add(values, i, 1)?;
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let (rows, row) = states.split_last().expect("the rows' count");
        let rows = rows.as_primitive::<Int64Type>();
        for i in 0..rows.len() {
            self.add(row, i, rows.value(i))?;
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let mut state = self.row.clone();
        state.push(ScalarValue::Int64(Some(self.rows)));
        Ok(state)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(self.row[0].clone())
    }

    fn size(&self) -> usize {
        size_of_val(self) + ScalarValue::size_of_vec(&self.row) - size_of_val(&self.row)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;

    // A correlated subquery that is not an aggregate has at most one row an outer row in
    // Postgres: its value, NULL without any, LIMIT's row in ORDER BY's order, and 21000 where
    // there are more. The answers are Postgres 17's.
    #[tokio::test]
    async fn unaggregated_subqueries_answer_a_row_each() {
        let ctx = SessionContext::new();
        ctx.register_udaf(single_udaf());
        for sql in [
            "CREATE TABLE ssa AS SELECT * FROM (VALUES (1, 10), (2, 20), (3, 30), (4, NULL)) \
             AS v(id, a)",
            "CREATE TABLE ssb AS SELECT * FROM (VALUES (1, 5, 'x'), (2, 15, 'y'), (3, 25, NULL), \
             (4, 35, 'z'), (5, NULL, 'w'), (10, 10, 'v')) AS v(id, b, t)",
        ] {
            ctx.sql(sql).await.unwrap().collect().await.unwrap();
        }
        let answer = async |sql: &str| -> Result<Vec<String>> {
            let plan = ctx.state().create_logical_plan(sql).await?;
            let batches = (ctx.execute_logical_plan(rewrite_plan(plan)?).await?)
                .collect()
                .await?;
            let mut rows = Vec::new();
            for batch in batches {
                for row in 0..batch.num_rows() {
                    let values = (batch.columns().iter())
                        .map(|c| Ok(ScalarValue::try_from_array(c, row)?.to_string()))
                        .collect::<Result<Vec<_>>>()?;
                    rows.push(values.join("|"));
                }
            }
            Ok(rows)
        };
        for (sql, want) in [
            (
                "SELECT id, (SELECT b FROM ssb WHERE ssb.id = ssa.id) FROM ssa ORDER BY id",
                "1|5 2|15 3|25 4|35",
            ),
            (
                "SELECT id, (SELECT b FROM ssb WHERE ssb.b < ssa.a ORDER BY b DESC LIMIT 1) \
                 FROM ssa ORDER BY id",
                "1|5 2|15 3|25 4|NULL",
            ),
            (
                "SELECT id, (SELECT t FROM ssb WHERE ssb.id > ssa.id ORDER BY ssb.id LIMIT 1) \
                 FROM ssa ORDER BY id",
                "1|y 2|NULL 3|z 4|w",
            ),
            (
                "SELECT id, (SELECT ssb.b + ssa.a FROM ssb WHERE ssb.id = ssa.id + 1) FROM ssa \
                 ORDER BY id",
                "1|25 2|45 3|65 4|NULL",
            ),
            (
                "SELECT id, (SELECT b FROM ssb WHERE ssb.id = ssa.id * 10) FROM ssa ORDER BY id",
                "1|10 2|NULL 3|NULL 4|NULL",
            ),
            (
                "SELECT id FROM ssa WHERE a < (SELECT b FROM ssb WHERE ssb.id = ssa.id + 1) \
                 ORDER BY id",
                "1 2 3",
            ),
            (
                "SELECT id, (SELECT b FROM ssb WHERE ssb.id = ssa.id LIMIT 1) FROM ssa \
                 ORDER BY id",
                "1|5 2|15 3|25 4|35",
            ),
            (
                "SELECT id, (SELECT b FROM ssb WHERE ssb.id = ssa.id OFFSET 0) FROM ssa \
                 ORDER BY id",
                "1|5 2|15 3|25 4|35",
            ),
            (
                "SELECT id, (SELECT DISTINCT b FROM ssb WHERE ssb.b < ssa.a + 100 AND \
                 ssb.id IN (1, 10) AND ssb.b < 6) FROM ssa ORDER BY id",
                "1|5 2|5 3|5 4|NULL",
            ),
            (
                "SELECT id, (SELECT b FROM ssb WHERE ssb.b < ssa.a ORDER BY b NULLS FIRST \
                 LIMIT 1 OFFSET 1) FROM ssa ORDER BY id",
                "1|NULL 2|10 3|10 4|NULL",
            ),
            (
                "SELECT id, (SELECT b FROM ssb WHERE ssb.id = ssa.id LIMIT 0) AS x, \
                 (SELECT b FROM ssb WHERE ssb.id = ssa.id LIMIT 2) AS y, \
                 (SELECT b FROM ssb WHERE ssb.id >= ssa.id ORDER BY ssb.id OFFSET 5) AS z \
                 FROM ssa ORDER BY id",
                "1|NULL|5|10 2|NULL|15|NULL 3|NULL|25|NULL 4|NULL|35|NULL",
            ),
            (
                "SELECT id, (SELECT b FROM ssb WHERE ssb.id = ssa.id GROUP BY b, t) FROM ssa \
                 ORDER BY id",
                "1|5 2|15 3|25 4|35",
            ),
            (
                "SELECT sum((SELECT b FROM ssb WHERE ssb.id = ssa.id)), \
                 count((SELECT t FROM ssb WHERE ssb.id = ssa.id)) FROM ssa",
                "80|3",
            ),
            (
                "SELECT id, (SELECT b FROM ssb WHERE b > 30) FROM ssa ORDER BY id",
                "1|35 2|35 3|35 4|35",
            ),
        ] {
            let rows = answer(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(rows.join(" "), want, "{sql}");
        }
        for sql in [
            "SELECT id, (SELECT b FROM ssb WHERE ssb.b < ssa.a) FROM ssa ORDER BY id",
            "SELECT id, (SELECT DISTINCT b FROM ssb WHERE ssb.b < ssa.a) FROM ssa ORDER BY id",
            "SELECT id, (SELECT b FROM ssb WHERE b > 20) FROM ssa ORDER BY id",
            "SELECT id, (SELECT b / 100 FROM ssb WHERE ssb.b < ssa.a GROUP BY b) FROM ssa \
             ORDER BY id",
            "SELECT id, (SELECT t FROM ssb WHERE ssb.id >= ssa.id ORDER BY ssb.id DESC LIMIT 3 \
             OFFSET 4) FROM ssa ORDER BY id",
        ] {
            let e = answer(sql).await.expect_err(sql);
            let info = crate::server::error_info(&anyhow::Error::from(e));
            assert_eq!(
                (info.code.as_str(), info.message.as_str()),
                ("21000", MORE_THAN_ONE_ROW),
                "{sql}"
            );
        }
    }

    // `= ANY` is IN, which DataFusion joins as it does IN, a semi join; the others a CASE of
    // whether the subquery has a row the comparison is true, NULL or false of, which reads each
    // outer row's (their answers, Postgres 17's, are the sql suite's).
    #[tokio::test]
    async fn equal_any_is_in() {
        let ctx = SessionContext::new();
        let sql = "CREATE TABLE sa AS SELECT * FROM (VALUES (1), (2)) AS v(k)";
        ctx.sql(sql).await.unwrap().collect().await.unwrap();
        for (sql, joined) in [
            ("SELECT k FROM sa WHERE k = ANY (SELECT k FROM sa)", true),
            ("SELECT k FROM sa WHERE k <> ALL (SELECT k FROM sa)", false),
            ("SELECT k FROM sa WHERE k < ANY (SELECT k FROM sa)", false),
        ] {
            let plan = ctx.state().create_logical_plan(sql).await.unwrap();
            let shown = set_comparisons(plan).unwrap().display_indent().to_string();
            assert_eq!(shown.contains("IN (<subquery>)"), joined, "{sql}\n{shown}");
            assert_eq!(shown.contains("EXISTS"), !joined, "{sql}\n{shown}");
        }
    }

    // Correlations deeper than a WHERE right over the FROM, which attach does not join: a
    // subquery in the subquery's SELECT list or FROM that reads the outer row, a grouped subquery
    // with aggregates, a correlation in HAVING or ORDER BY. The answers are Postgres 17's.
    #[tokio::test]
    async fn deeper_correlations_answer_as_postgres() {
        let ctx = SessionContext::new();
        ctx.register_udaf(single_udaf());
        for sql in [
            "CREATE TABLE la AS SELECT * FROM (VALUES (1, 2), (2, 0), (3, 3), (NULL, 1)) AS v(k, n)",
            "CREATE TABLE lb AS SELECT * FROM (VALUES (1, 5, 'a'), (1, 7, 'b'), (1, 9, 'c'), \
             (2, 1, 'd'), (4, 8, 'e'), (NULL, 3, 'f')) AS v(k, v, t)",
        ] {
            ctx.sql(sql).await.unwrap().collect().await.unwrap();
        }
        let answer = async |sql: &str| -> Result<Vec<String>> {
            let plan = ctx.state().create_logical_plan(sql).await?;
            let plan = rewrite_plan(crate::lateral::rewrite_plan(plan)?)?;
            let batches = ctx.execute_logical_plan(plan).await?.collect().await?;
            let mut rows = Vec::new();
            for batch in batches {
                for row in 0..batch.num_rows() {
                    let values = (batch.columns().iter())
                        .map(|c| Ok(ScalarValue::try_from_array(c, row)?.to_string()))
                        .collect::<Result<Vec<_>>>()?;
                    rows.push(values.join("|"));
                }
            }
            Ok(rows)
        };
        let mut failed = Vec::new();
        for (sql, want) in [
            (
                "SELECT a.k, (SELECT (SELECT max(v) FROM lb l2 WHERE l2.k = lb.k AND l2.v > a.n) \
                 FROM lb WHERE lb.k = a.k ORDER BY v LIMIT 1) FROM la a ORDER BY 1",
                "1|9 2|1 3|NULL NULL|NULL",
            ),
            (
                "SELECT a.k, (SELECT count(*) + (SELECT min(v) FROM lb WHERE lb.k = a.k) FROM lb) \
                 FROM la a ORDER BY 1",
                "1|11 2|7 3|NULL NULL|NULL",
            ),
            (
                "SELECT a.k, (SELECT count(*) FROM lb WHERE lb.k = a.k GROUP BY t ORDER BY 1 DESC \
                 LIMIT 1) FROM la a ORDER BY 1",
                "1|1 2|1 3|NULL NULL|NULL",
            ),
            (
                "SELECT a.k, (SELECT sum(v) FROM lb WHERE lb.v > a.n GROUP BY k HAVING k = 1) \
                 FROM la a ORDER BY 1",
                "1|21 2|21 3|21 NULL|21",
            ),
            (
                "SELECT a.k, (SELECT count(*) FROM lb WHERE lb.k = a.k GROUP BY k) FROM la a \
                 ORDER BY 1",
                "1|3 2|1 3|NULL NULL|NULL",
            ),
            (
                "SELECT a.k, EXISTS (SELECT 1 FROM lb WHERE lb.k = a.k GROUP BY t \
                 HAVING count(*) > 0) FROM la a ORDER BY 1",
                "1|true 2|true 3|false NULL|false",
            ),
            (
                "SELECT a.k, (SELECT count(*) FROM lb GROUP BY k HAVING k = a.k) FROM la a \
                 ORDER BY 1",
                "1|3 2|1 3|NULL NULL|NULL",
            ),
            (
                "SELECT a.k FROM la a WHERE (SELECT count(*) FROM lb WHERE lb.k = a.k GROUP BY k) \
                 > 1 ORDER BY 1",
                "1",
            ),
            (
                "SELECT a.k, a.n IN (SELECT v FROM lb WHERE lb.v < a.k * 5 GROUP BY v) FROM la a \
                 ORDER BY 1",
                "1|false 2|false 3|true NULL|false",
            ),
            (
                "SELECT a.k, (SELECT t FROM lb ORDER BY abs(v - a.n), t LIMIT 1) FROM la a \
                 ORDER BY 1",
                "1|d 2|d 3|f NULL|d",
            ),
            (
                "SELECT a.k, (SELECT min(x) FROM (SELECT v + a.n AS x FROM lb WHERE lb.k = a.k) s) \
                 FROM la a ORDER BY 1",
                "1|7 2|1 3|NULL NULL|NULL",
            ),
            (
                "SELECT a.k, (SELECT max(c) FROM (SELECT count(*) c FROM lb WHERE lb.v > a.n \
                 GROUP BY k) s) FROM la a ORDER BY 1",
                "1|3 2|3 3|3 NULL|3",
            ),
            (
                "SELECT a.k FROM la a WHERE EXISTS (SELECT 1 FROM lb WHERE lb.k = a.k AND \
                 EXISTS (SELECT 1 FROM lb l2 WHERE l2.v = lb.v + a.n)) ORDER BY 1",
                "1 2",
            ),
        ] {
            match answer(sql).await {
                Ok(rows) if rows.join(" ") == want => {}
                Ok(rows) => failed.push(format!("{sql}\n  got  {}\n  want {want}", rows.join(" "))),
                Err(e) => failed.push(format!("{sql}\n  error {e}")),
            }
        }
        assert!(failed.is_empty(), "{}", failed.join("\n"));
        let sql = "SELECT a.k, (SELECT count(*) FROM lb WHERE lb.v > a.n GROUP BY t) FROM la a";
        let e = answer(sql).await.expect_err(sql);
        let info = crate::server::error_info(&anyhow::Error::from(e));
        assert_eq!(
            (info.code.as_str(), info.message.as_str()),
            ("21000", MORE_THAN_ONE_ROW)
        );
    }
}
