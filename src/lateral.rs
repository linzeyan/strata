//! LATERAL (design.md D111): a FROM item that reads the columns of the items before it, `FROM t,
//! LATERAL (SELECT … WHERE u.k = t.k ORDER BY v LIMIT 2) u`, `generate_series(1, t.n)`,
//! `unnest(t.a)`. DataFusion plans it as a join to a Subquery and decorrelates the shapes a join on
//! equalities can answer, not LIMIT, OFFSET or a correlation by more than equalities. Here it is
//! computed as Postgres's nested loop computes it, once for each value of the columns it reads,
//! with these values (the domain, distinct) as a relation of their own: the subquery, node by
//! node, a function of them, its FROM joined to the domain, its groups and windows of each value's
//! rows, LIMIT and OFFSET of each value's rows numbered, an aggregate without GROUP BY one row for
//! each value even without rows; then joined back to the items before it on these values, NULLs
//! equal. Distinct values, not numbered rows: the items before it are read twice, and a row's
//! number need not be the same in both.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, DataFusionError, Result, ScalarValue, UnnestOptions};
use datafusion::functions_aggregate::expr_fn::bool_or;
use datafusion::functions_nested::expr_fn::cardinality;
use datafusion::functions_window::expr_fn::row_number;
use datafusion::logical_expr::expr::{Exists, InSubquery, WindowFunction};
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{
    Aggregate, BinaryExpr, Distinct, Expr, ExprFunctionExt, Filter, JoinType, Limit, LogicalPlan,
    LogicalPlanBuilder, Operator, Projection, Subquery, cast, lit, when,
};

use crate::server::{Point, Refusal};

/// Rewrites each LATERAL join of `plan` and its subqueries DataFusion would have to decorrelate.
pub fn rewrite_plan(plan: LogicalPlan) -> Result<LogicalPlan> {
    let mut next = 0;
    Ok(plan
        .transform_up_with_subqueries(|node| lateral(node, &mut next))?
        .data)
}

fn lateral(node: LogicalPlan, next: &mut usize) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Join(join) = &node else {
        return Ok(Transformed::no(node));
    };
    // DataFusion wraps the item in a Subquery where its own nodes read the items before it, not
    // where only a subquery of its does (`LATERAL (SELECT EXISTS (… a.k …))`).
    let mut right = join.right.as_ref();
    if let LogicalPlan::SubqueryAlias(a) = right {
        right = a.input.as_ref();
    }
    if let LogicalPlan::Subquery(s) = right {
        right = s.subquery.as_ref();
    }
    let reads = reads(right, join.left.schema());
    let Some(first) = reads.first() else {
        return Ok(Transformed::no(node));
    };
    if !matches!(join.join_type, JoinType::Inner | JoinType::Left) {
        let table = first.relation.as_ref().map_or(&*first.name, |r| r.table());
        let mut refusal = Refusal::new(
            "42P10",
            format!("invalid reference to FROM-clause entry for table \"{table}\""),
        )
        .detail("The combining JOIN type must be INNER or LEFT for a LATERAL reference.");
        // Postgres points at the reference.
        if let Some(span) = first.spans().first() {
            refusal = refusal.at((span.start.line, span.start.column), Point::At);
        }
        return Err(DataFusionError::External(Box::new(refusal)));
    }
    let k = *next;
    *next += 1;
    // An INNER item of functions of each row alone (`unnest(t.a)`, `generate_series(1, t.n)`,
    // `LATERAL (SELECT t.a + 1)`): of the rows before it themselves, each read once as Postgres
    // reads it, with no values to make distinct and no join back to them.
    if join.join_type == JoinType::Inner && rowwise(right) {
        let all = join.left.schema().columns();
        let mut apply = Apply::new(format!("__strata_lat{k}"), &all, &join.left, false)?;
        if let Some(applied) = apply.plan(right)? {
            let columns = applied.schema().columns();
            let schemas = join.left.schema().iter().chain(join.right.schema().iter());
            let exprs: Vec<Expr> = (schemas.zip(&columns))
                .map(|((q, f), c)| Expr::Column(c.clone()).alias_qualified(q.cloned(), f.name()))
                .collect();
            let on = (join.on.iter())
                .map(|(l, r)| l.clone().eq(r.clone()))
                .chain(join.filter.clone());
            let rows = LogicalPlan::Projection(Projection::try_new(exprs, Arc::new(applied))?);
            let mut rows = LogicalPlanBuilder::from(rows);
            if let Some(on) = conjunction(on) {
                rows = rows.filter(on)?;
            }
            return Ok(Transformed::yes(rows.build()?));
        }
    }
    let mut apply = Apply::new(format!("__strata_lat{k}"), &reads, &join.left, true)?;
    let Some(applied) = apply.plan(right)? else {
        return Ok(Transformed::no(node));
    };
    // The subquery's columns under its alias, the domain's under names the join tells apart.
    let right_schema = join.right.schema();
    let mut exprs: Vec<Expr> = (0..reads.len())
        .map(|i| Expr::Column(Column::from_name(apply.name(i))).alias(apply.name_of(i, "in")))
        .collect();
    let columns = applied.schema().columns();
    for ((qualifier, field), column) in right_schema.iter().zip(&columns[reads.len()..]) {
        exprs.push(Expr::Column(column.clone()).alias_qualified(qualifier.cloned(), field.name()));
    }
    let right = LogicalPlan::Projection(Projection::try_new(exprs, Arc::new(applied))?);
    let mut on: Vec<Expr> = (reads.iter().enumerate())
        .map(|(i, c)| {
            not_distinct(
                Expr::Column(c.clone()),
                Expr::Column(Column::from_name(apply.name_of(i, "in"))),
            )
        })
        .collect();
    on.extend(join.on.iter().map(|(l, r)| l.clone().eq(r.clone())));
    on.extend(join.filter.clone());
    let joined = LogicalPlanBuilder::from(join.left.as_ref().clone())
        .join_on(right, join.join_type, on)?
        .build()?;
    // The join's columns, as before: the domain's go.
    let exprs: Vec<Expr> = (join.schema.iter())
        .map(|(q, f)| Expr::Column(Column::new(q.cloned(), f.name())))
        .collect();
    Ok(Transformed::yes(LogicalPlan::Projection(
        Projection::try_new(exprs, Arc::new(joined))?,
    )))
}

/// `input` with the value of `subquery_expr`, a scalar subquery or EXISTS that reads `input`'s
/// columns where subquery.rs cannot join it to them (a FROM that reads them, `(SELECT sum(g) FROM
/// generate_series(1, t.n) g)`; a subquery or LATERAL of its own that reads them), for each of its
/// rows as one more column, and the column; None where the subquery is of a shape Apply does not
/// apply. Computed as a LATERAL subquery is, once for each value of the columns it reads: a scalar
/// one's one row (strata_single: NULL without any, 21000 for more), EXISTS's whether there is any.
pub(crate) fn subquery(
    input: &LogicalPlan,
    subquery_expr: &Expr,
    k: usize,
) -> Result<Option<(LogicalPlan, Expr)>> {
    let name = |what: &str| format!("__strata_sq{k}_{what}");
    let (plan, negated) = match subquery_expr {
        Expr::ScalarSubquery(s) => (s.subquery.as_ref().clone(), false),
        Expr::Exists(Exists { subquery, negated }) => {
            (subquery.subquery.as_ref().clone(), *negated)
        }
        // `x IN (SELECT c …)`: whether `c = x`, of each row, x's columns read as the outer row's.
        Expr::InSubquery(InSubquery {
            expr,
            subquery,
            negated,
        }) => {
            let x = expr.as_ref().clone().transform(|e| {
                Ok(match e {
                    Expr::Column(c) => {
                        let (_, field) = input.schema().qualified_field_from_column(&c)?;
                        Transformed::yes(Expr::OuterReferenceColumn(Arc::clone(field), c))
                    }
                    e => Transformed::no(e),
                })
            })?;
            let columns = subquery.subquery.schema().columns();
            let [c] = columns.as_slice() else {
                return Ok(None);
            };
            let compared = Expr::Column(c.clone()).eq(x.data).alias(name("equal"));
            let plan = LogicalPlanBuilder::from(subquery.subquery.as_ref().clone())
                .project(vec![compared])?
                .build()?;
            (plan, *negated)
        }
        _ => return Ok(None),
    };
    let reads = reads(&plan, input.schema());
    if reads.is_empty() {
        return Ok(None);
    }
    let mut apply = Apply::new(format!("__strata_sq{k}_lat"), &reads, input, true)?;
    let Some(applied) = apply.plan(&plan)? else {
        return Ok(None);
    };
    let column = Expr::Column(applied.schema().columns()[reads.len()].clone());
    let values = match subquery_expr {
        Expr::ScalarSubquery(_) => {
            vec![crate::subquery::single(column, None, None).alias(name("one"))]
        }
        Expr::Exists(_) => vec![bool_or(lit(true)).alias(name("one"))],
        _ => vec![
            bool_or(column.clone()).alias(name("one")),
            bool_or(column.is_null()).alias(name("null")),
        ],
    };
    let values = LogicalPlanBuilder::from(applied)
        .aggregate(apply.domain_columns(), values)?
        .build()?;
    let on: Vec<Expr> = (reads.iter().enumerate())
        .map(|(i, c)| {
            not_distinct(
                Expr::Column(c.clone()),
                Expr::Column(Column::from_name(apply.name(i))),
            )
        })
        .collect();
    let joined = LogicalPlanBuilder::from(input.clone())
        .join_on(values, JoinType::Left, on)?
        .build()?;
    let one = Expr::Column(Column::from_name(name("one")));
    let value = match subquery_expr {
        Expr::ScalarSubquery(_) => one,
        // A value's row of NULLs, where it has no rows.
        Expr::Exists(_) => one.is_not_null(),
        // Postgres's IN: true when a value is equal, NULL when none is but one compared NULL.
        _ => when(one, lit(true))
            .when(
                Expr::Column(Column::from_name(name("null"))),
                lit(ScalarValue::Boolean(None)),
            )
            .otherwise(lit(false))?,
    };
    let value = if negated { !value } else { value };
    let mut exprs: Vec<Expr> = input
        .schema()
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect();
    exprs.push(value.alias(name("value")));
    let plan = LogicalPlan::Projection(Projection::try_new(exprs, Arc::new(joined))?);
    Ok(Some((plan, Expr::Column(Column::from_name(name("value"))))))
}

/// Whether `plan` computes its rows of a row before it alone: of no table, no aggregate or
/// subquery, which read other rows.
fn rowwise(plan: &LogicalPlan) -> bool {
    let subquery = |e: &Expr| {
        e.exists(|e| {
            Ok(matches!(
                e,
                Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_)
            ))
        })
        .unwrap_or(true)
    };
    !plan
        .exists(|node| {
            Ok(!matches!(
                node,
                LogicalPlan::Projection(_)
                    | LogicalPlan::Filter(_)
                    | LogicalPlan::SubqueryAlias(_)
                    | LogicalPlan::Subquery(_)
                    | LogicalPlan::Unnest(_)
                    | LogicalPlan::Extension(_)
                    | LogicalPlan::EmptyRelation(_)
            ) || node.expressions().iter().any(subquery))
        })
        .unwrap_or(true)
}

fn not_distinct(left: Expr, right: Expr) -> Expr {
    Expr::BinaryExpr(BinaryExpr::new(
        Box::new(left),
        Operator::IsNotDistinctFrom,
        Box::new(right),
    ))
}

/// The columns of `schema` that `plan` reads as an outer query's, in the order it reads them.
fn reads(plan: &LogicalPlan, schema: &DFSchema) -> Vec<Column> {
    let mut reads: Vec<Column> = Vec::new();
    let _ = plan.apply_with_subqueries(|node| {
        for e in node.expressions() {
            let _ = e.apply(|e| {
                if let Expr::OuterReferenceColumn(_, c) = e
                    && schema.has_column(c)
                    && !reads.contains(c)
                {
                    reads.push(c.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            });
        }
        Ok(TreeNodeRecursion::Continue)
    });
    reads
}

/// Whether `e` is a domain's column (Apply::new's `{prefix}_{i}`): the values of the columns of
/// the items before it, which Apply groups and joins on. json's by their text (pgtypes::
/// no_json_equality), which json has no equality but: what the subquery computes of a json value it
/// computes of the text.
pub(crate) fn is_domain(e: &Expr) -> bool {
    let Expr::Column(c) = e else {
        return false;
    };
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let Some(rest) = c.name.strip_prefix("__strata_") else {
        return false;
    };
    let (prefix, i) = rest.rsplit_once('_').unwrap_or_default();
    digits(i)
        && (prefix.strip_prefix("lat").is_some_and(digits)
            || (prefix.strip_prefix("sq"))
                .and_then(|k| k.strip_suffix("_lat"))
                .is_some_and(digits))
}

/// A subquery made a function of its domain: each plan it gives has the domain's columns first.
struct Apply {
    /// Of the names of the columns this adds.
    prefix: String,
    /// The outer query's column each domain column holds, and its name.
    columns: HashMap<Column, String>,
    n: usize,
    domain: LogicalPlan,
    /// Names of the columns this adds, apart from the domain's.
    next: usize,
}

impl Apply {
    /// Of the values of `reads` in `left`, `distinct` or a row each.
    fn new(prefix: String, reads: &[Column], left: &LogicalPlan, distinct: bool) -> Result<Self> {
        let name = |i: usize| format!("{prefix}_{i}");
        let mut domain = LogicalPlanBuilder::from(left.clone()).project(
            (reads.iter().enumerate()).map(|(i, c)| Expr::Column(c.clone()).alias(name(i))),
        )?;
        if distinct {
            domain = domain.distinct()?;
        }
        let domain = domain.build()?;
        Ok(Self {
            columns: (reads.iter().enumerate())
                .map(|(i, c)| (c.clone(), name(i)))
                .collect(),
            n: reads.len(),
            domain,
            next: 0,
            prefix,
        })
    }

    fn name(&self, i: usize) -> String {
        format!("{}_{i}", self.prefix)
    }

    fn name_of(&self, i: usize, what: &str) -> String {
        format!("{}_{i}_{what}", self.prefix)
    }

    fn fresh(&mut self, what: &str) -> String {
        self.next += 1;
        format!("{}_{what}{}", self.prefix, self.next)
    }

    fn domain_columns(&self) -> Vec<Expr> {
        (0..self.n)
            .map(|i| Expr::Column(Column::from_name(self.name(i))))
            .collect()
    }

    /// Whether `plan` reads the domain's columns.
    fn reads(&self, plan: &LogicalPlan) -> bool {
        let mut found = false;
        let _ = plan.apply_with_subqueries(|node| {
            for e in node.expressions() {
                if self.reads_expr(&e) {
                    found = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
            }
            Ok(TreeNodeRecursion::Continue)
        });
        found
    }

    fn reads_expr(&self, e: &Expr) -> bool {
        e.exists(|e| {
            Ok(match e {
                Expr::OuterReferenceColumn(_, c) => self.columns.contains_key(c),
                Expr::ScalarSubquery(s)
                | Expr::Exists(Exists { subquery: s, .. })
                | Expr::InSubquery(InSubquery { subquery: s, .. }) => self.reads(&s.subquery),
                _ => false,
            })
        })
        .unwrap_or(true)
    }

    /// `e` reading the domain's columns where it read the outer query's: its own, or in a
    /// subquery of its, as that subquery's outer query's.
    fn bind(&self, e: &Expr) -> Result<Expr> {
        Ok(e.clone()
            .transform(|e| {
                Ok(match e {
                    // Where the reference is written, which an error about it points at.
                    Expr::OuterReferenceColumn(_, c) if self.columns.contains_key(&c) => {
                        let mut column = Column::from_name(&self.columns[&c]);
                        column.spans = c.spans().clone();
                        Transformed::yes(Expr::Column(column))
                    }
                    Expr::ScalarSubquery(s) => {
                        Transformed::yes(Expr::ScalarSubquery(self.bind_subquery(s)?))
                    }
                    Expr::Exists(Exists { subquery, negated }) => {
                        Transformed::yes(Expr::Exists(Exists {
                            subquery: self.bind_subquery(subquery)?,
                            negated,
                        }))
                    }
                    Expr::InSubquery(InSubquery {
                        expr,
                        subquery,
                        negated,
                    }) => Transformed::yes(Expr::InSubquery(InSubquery {
                        expr,
                        subquery: self.bind_subquery(subquery)?,
                        negated,
                    })),
                    e => Transformed::no(e),
                })
            })?
            .data)
    }

    fn bind_subquery(&self, s: Subquery) -> Result<Subquery> {
        let outer = |e: Expr| -> Result<Transformed<Expr>> {
            e.transform(|e| {
                Ok(match e {
                    Expr::OuterReferenceColumn(f, c) if self.columns.contains_key(&c) => {
                        Transformed::yes(Expr::OuterReferenceColumn(
                            f,
                            Column::from_name(&self.columns[&c]),
                        ))
                    }
                    e => Transformed::no(e),
                })
            })
        };
        let plan = (s.subquery.as_ref().clone())
            .transform_up_with_subqueries(|node| node.map_expressions(outer))?
            .data;
        Ok(Subquery {
            subquery: Arc::new(plan),
            outer_ref_columns: (s.outer_ref_columns.into_iter())
                .map(|e| Ok(outer(e)?.data))
                .collect::<Result<_>>()?,
            spans: s.spans,
        })
    }

    /// `plan` for each row of the domain; None where it is of a shape this does not apply.
    fn plan(&mut self, plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
        // The one row of a SELECT without FROM: the domain's rows as they are. A cross join to it
        // makes a batch of each of them, which the nodes over it pay for a batch each.
        if let LogicalPlan::EmptyRelation(e) = plan
            && e.produce_one_row
            && e.schema.fields().is_empty()
        {
            return Ok(Some(self.domain.clone()));
        }
        if !self.reads(plan) {
            return Ok(Some(
                LogicalPlanBuilder::from(self.domain.clone())
                    .cross_join(plan.clone())?
                    .build()?,
            ));
        }
        let applied = match plan {
            LogicalPlan::Projection(p) => {
                let Some(input) = self.plan(&p.input)? else {
                    return Ok(None);
                };
                let mut exprs = self.domain_columns();
                for (e, (qualifier, field)) in p.expr.iter().zip(p.schema.iter()) {
                    exprs.push(
                        self.bind(e)?
                            .alias_qualified(qualifier.cloned(), field.name()),
                    );
                }
                LogicalPlan::Projection(Projection::try_new(exprs, Arc::new(input))?)
            }
            LogicalPlan::Filter(f) => {
                let Some(input) = self.plan(&f.input)? else {
                    return Ok(None);
                };
                LogicalPlan::Filter(Filter::try_new(self.bind(&f.predicate)?, Arc::new(input))?)
            }
            // Its qualifier is the restored columns'.
            LogicalPlan::SubqueryAlias(a) => match self.plan(&a.input)? {
                Some(input) => input,
                None => return Ok(None),
            },
            // A FROM item DataFusion marks as reading an outer query's columns, which these are.
            LogicalPlan::Subquery(s) => match self.plan(&s.subquery)? {
                Some(input) => input,
                None => return Ok(None),
            },
            // A FROM item's rows are in no order.
            LogicalPlan::Sort(s) if s.fetch.is_none() => match self.plan(&s.input)? {
                Some(input) => input,
                None => return Ok(None),
            },
            // ORDER BY a column the SELECT list drops: the list is between LIMIT and ORDER BY,
            // and LIMIT goes under it, to number the rows in that order.
            LogicalPlan::Limit(l)
                if let LogicalPlan::Projection(p) = l.input.as_ref()
                    && matches!(
                        p.input.as_ref(),
                        LogicalPlan::Sort(_) | LogicalPlan::Projection(_)
                    ) =>
            {
                let limit = LogicalPlan::Limit(Limit {
                    skip: l.skip.clone(),
                    fetch: l.fetch.clone(),
                    input: p.input.clone(),
                });
                let moved = Projection::try_new(p.expr.clone(), Arc::new(limit))?;
                match self.plan(&LogicalPlan::Projection(moved))? {
                    Some(plan) => plan,
                    None => return Ok(None),
                }
            }
            LogicalPlan::Limit(l) => {
                let (order, under) = match l.input.as_ref() {
                    LogicalPlan::Sort(s) if s.fetch.is_none() => (s.expr.clone(), s.input.as_ref()),
                    under => (vec![], under),
                };
                let Some(input) = self.plan(under)? else {
                    return Ok(None);
                };
                let order = (order.into_iter())
                    .map(|s| Ok(s.with_expr(self.bind(&s.expr)?)))
                    .collect::<Result<Vec<_>>>()?;
                let rank = self.fresh("rank");
                let numbered = row_number().partition_by(self.domain_columns());
                let numbered = match order.is_empty() {
                    true => numbered.build()?,
                    false => numbered.order_by(order).build()?,
                };
                let columns: Vec<Expr> = input
                    .schema()
                    .columns()
                    .into_iter()
                    .map(Expr::Column)
                    .collect();
                let numbered = LogicalPlanBuilder::from(input)
                    .window(vec![numbered.alias(&rank)])?
                    .build()?;
                let rank = cast(Expr::Column(Column::from_name(rank)), DataType::Int64);
                let skip = match &l.skip {
                    Some(skip) => self.bind(skip)?,
                    None => lit(0i64),
                };
                let mut keep = rank.clone().gt(skip.clone());
                if let Some(fetch) = &l.fetch {
                    let fetch = self.bind(fetch)?;
                    // LIMIT NULL: all rows, as LIMIT ALL.
                    keep = keep.and(fetch.clone().is_null().or(rank.lt_eq(skip + fetch)));
                }
                LogicalPlanBuilder::from(numbered)
                    .filter(keep)?
                    .project(columns)?
                    .build()?
            }
            LogicalPlan::Distinct(Distinct::All(input)) => {
                let Some(input) = self.plan(input)? else {
                    return Ok(None);
                };
                LogicalPlanBuilder::from(input).distinct()?.build()?
            }
            LogicalPlan::Aggregate(a) if a.group_expr.is_empty() => {
                let Some(input) = self.plan(&a.input)? else {
                    return Ok(None);
                };
                // Each value's one row, with its rows or none: the domain LEFT JOINed to them, of
                // whose rows the aggregates count the joined only.
                let joined = self.fresh("joined");
                let mut side: Vec<Expr> = (0..self.n)
                    .map(|i| {
                        Expr::Column(Column::from_name(self.name(i))).alias(self.name_of(i, "rows"))
                    })
                    .collect();
                side.extend(
                    input
                        .schema()
                        .columns()
                        .into_iter()
                        .skip(self.n)
                        .map(Expr::Column),
                );
                side.push(lit(true).alias(&joined));
                let side = LogicalPlan::Projection(Projection::try_new(side, Arc::new(input))?);
                let on: Vec<Expr> = (0..self.n)
                    .map(|i| {
                        not_distinct(
                            Expr::Column(Column::from_name(self.name(i))),
                            Expr::Column(Column::from_name(self.name_of(i, "rows"))),
                        )
                    })
                    .collect();
                let rows = LogicalPlanBuilder::from(self.domain.clone())
                    .join_on(side, JoinType::Left, on)?
                    .build()?;
                let marker = Expr::Column(Column::from_name(joined)).is_not_null();
                let aggr_expr = (a.aggr_expr.iter())
                    .map(|e| Ok(only(self.bind(e)?, &marker)))
                    .collect::<Result<Vec<_>>>()?;
                LogicalPlanBuilder::from(rows)
                    .aggregate(self.domain_columns(), aggr_expr)?
                    .build()?
            }
            LogicalPlan::Aggregate(a)
                if !matches!(a.group_expr.first(), Some(Expr::GroupingSet(_))) =>
            {
                let Some(input) = self.plan(&a.input)? else {
                    return Ok(None);
                };
                let mut group_expr = self.domain_columns();
                for e in &a.group_expr {
                    // A key of the outer query's columns alone (`GROUP BY o.k`) is the domain's
                    // column, or a cast of it named as it: under a name of its own, which the
                    // Aggregate would otherwise take for the domain's and keep once.
                    let bound = match e.column_refs().is_empty() {
                        true => self.bind(e)?.alias(self.fresh("group")),
                        false => self.bind(e)?,
                    };
                    group_expr.push(bound);
                }
                let aggr_expr = (a.aggr_expr.iter())
                    .map(|e| self.bind(e))
                    .collect::<Result<Vec<_>>>()?;
                LogicalPlan::Aggregate(Aggregate::try_new(Arc::new(input), group_expr, aggr_expr)?)
            }
            LogicalPlan::Window(w) => {
                let Some(input) = self.plan(&w.input)? else {
                    return Ok(None);
                };
                let window_expr = (w.window_expr.iter())
                    .map(|e| {
                        self.bind(e)?
                            .transform(|e| {
                                Ok(match e {
                                    Expr::WindowFunction(mut f) => {
                                        let WindowFunction { params, .. } = f.as_mut();
                                        let mut partition_by = self.domain_columns();
                                        partition_by.append(&mut params.partition_by);
                                        params.partition_by = partition_by;
                                        Transformed::new(
                                            Expr::WindowFunction(f),
                                            true,
                                            TreeNodeRecursion::Jump,
                                        )
                                    }
                                    e => Transformed::no(e),
                                })
                            })
                            .map(|t| t.data)
                    })
                    .collect::<Result<Vec<_>>>()?;
                LogicalPlanBuilder::from(input)
                    .window(window_expr)?
                    .build()?
            }
            LogicalPlan::Union(u) => {
                let mut inputs = Vec::with_capacity(u.inputs.len());
                for input in &u.inputs {
                    let Some(input) = self.plan(input)? else {
                        return Ok(None);
                    };
                    inputs.push(input);
                }
                let mut inputs = inputs.into_iter();
                let mut union =
                    LogicalPlanBuilder::from(inputs.next().expect("a union has inputs"));
                for input in inputs {
                    union = union.union(input)?;
                }
                union.build()?
            }
            LogicalPlan::Join(j) => {
                let filter_reads = j.filter.as_ref().is_some_and(|f| self.reads_expr(f));
                let (left_reads, right_reads) = (self.reads(&j.left), self.reads(&j.right));
                let on: (Vec<Expr>, Vec<Expr>) = j.on.iter().cloned().unzip();
                let filter = j.filter.as_ref().map(|f| self.bind(f)).transpose()?;
                if !right_reads
                    && matches!(
                        j.join_type,
                        JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
                    )
                {
                    let _ = (left_reads, filter_reads);
                    let Some(left) = self.plan(&j.left)? else {
                        return Ok(None);
                    };
                    LogicalPlanBuilder::from(left)
                        .join_with_expr_keys(j.right.as_ref().clone(), j.join_type, on, filter)?
                        .build()?
                } else if !left_reads
                    && !filter_reads
                    && matches!(j.join_type, JoinType::Inner | JoinType::Right)
                {
                    let Some(right) = self.plan(&j.right)? else {
                        return Ok(None);
                    };
                    let joined = LogicalPlanBuilder::from(j.left.as_ref().clone())
                        .join_with_expr_keys(right, j.join_type, on, filter)?
                        .build()?;
                    // The domain's columns first.
                    let columns = joined.schema().columns();
                    let left = j.left.schema().fields().len();
                    let order = (columns[left..left + self.n].iter())
                        .chain(&columns[..left])
                        .chain(&columns[left + self.n..])
                        .cloned()
                        .map(Expr::Column)
                        .collect::<Vec<_>>();
                    LogicalPlanBuilder::from(joined).project(order)?.build()?
                } else {
                    return Ok(None);
                }
            }
            LogicalPlan::Unnest(u) => {
                let Some(input) = self.plan(&u.input)? else {
                    return Ok(None);
                };
                LogicalPlanBuilder::from(input)
                    .unnest_columns_with_options(u.exec_columns.clone(), u.options.clone())?
                    .build()?
            }
            LogicalPlan::Extension(e) => {
                let Some((args, ordinality)) = crate::series::in_from(e) else {
                    return Ok(None);
                };
                // Its values for each value of the domain as a list, unnested: SeriesExec makes
                // those of arguments that are the same for all rows.
                let series = Arc::new(crate::series::function());
                let args = args
                    .iter()
                    .map(|a| self.bind(a))
                    .collect::<Result<Vec<_>>>()?;
                let values = self.fresh("series");
                let mut exprs = self.domain_columns();
                exprs.push(series.call(args).alias(&values));
                let mut lists = vec![Column::from_name(&values)];
                let mut listed = LogicalPlanBuilder::from(self.domain.clone()).project(exprs)?;
                let numbers = self.fresh("ordinality");
                if ordinality {
                    let mut exprs = self.domain_columns();
                    exprs.push(Expr::Column(Column::from_name(&values)));
                    let count = cardinality(Expr::Column(Column::from_name(&values)));
                    let count = cast(count, DataType::Int64);
                    exprs.push(series.call(vec![lit(1i64), count]).alias(&numbers));
                    listed = listed.project(exprs)?;
                    lists.push(Column::from_name(&numbers));
                }
                let options = UnnestOptions::new().with_preserve_nulls(false);
                let mut exprs = self.domain_columns();
                let value = Arc::new(crate::series::value());
                exprs.push(value.call(vec![Expr::Column(Column::from_name(&values))]));
                if ordinality {
                    exprs.push(Expr::Column(Column::from_name(&numbers)));
                }
                listed
                    .unnest_columns_with_options(lists, options)?
                    .project(exprs)?
                    .build()?
            }
            _ => return Ok(None),
        };
        Ok(Some(self.restore(applied, plan.schema())?))
    }

    /// `applied` with the names of `schema`'s columns after the domain's, where they have others.
    fn restore(&self, applied: LogicalPlan, schema: &DFSchema) -> Result<LogicalPlan> {
        let columns = applied.schema().columns();
        let mut changed = false;
        let mut exprs = self.domain_columns();
        for ((qualifier, field), column) in schema.iter().zip(&columns[self.n..]) {
            let e = Expr::Column(column.clone());
            if column.relation.as_ref() == qualifier && column.name == *field.name() {
                exprs.push(e);
            } else {
                changed = true;
                exprs.push(e.alias_qualified(qualifier.cloned(), field.name()));
            }
        }
        if !changed {
            return Ok(applied);
        }
        Ok(LogicalPlan::Projection(Projection::try_new(
            exprs,
            Arc::new(applied),
        )?))
    }
}

/// The aggregate `e` of the rows `marker` holds for.
fn only(e: Expr, marker: &Expr) -> Expr {
    let (e, alias) = match e {
        Expr::Alias(a) => (*a.expr, Some(a.name)),
        e => (e, None),
    };
    let e = match e {
        Expr::AggregateFunction(mut f) => {
            f.params.filter = Some(Box::new(match f.params.filter.take() {
                Some(filter) => filter.and(marker.clone()),
                None => marker.clone(),
            }));
            Expr::AggregateFunction(f)
        }
        e => e,
    };
    match alias {
        Some(alias) => e.alias(alias),
        None => e,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::ScalarValue;
    use datafusion::prelude::SessionContext;

    // A LATERAL subquery is computed for each row before it, as Postgres's nested loop computes
    // it: each row's own top rows, an aggregate's one row even of no rows, a correlation by more
    // than equalities, a LEFT JOIN's row of NULLs. The answers are Postgres 17's.
    #[tokio::test]
    async fn lateral_subqueries_answer_for_each_row_before_them() {
        let ctx = SessionContext::new();
        for sql in [
            "CREATE TABLE la AS SELECT * FROM (VALUES (1, 2), (2, 0), (3, 3), (NULL, 1)) AS v(k, n)",
            "CREATE TABLE lb AS SELECT * FROM (VALUES (1, 5, 'a'), (1, 7, 'b'), (1, 9, 'c'), \
             (2, 1, 'd'), (4, 8, 'e'), (NULL, 3, 'f')) AS v(k, v, t)",
        ] {
            ctx.sql(sql).await.unwrap().collect().await.unwrap();
        }
        let answer = async |sql: &str| -> Result<Vec<String>> {
            let plan = ctx.state().create_logical_plan(sql).await?;
            let plan = crate::subquery::rewrite_plan(rewrite_plan(plan)?)?;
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
        for (sql, want) in [
            (
                "SELECT a.k, b.v FROM la a CROSS JOIN LATERAL (SELECT v FROM lb WHERE lb.k = a.k \
                 ORDER BY v DESC LIMIT 2) b ORDER BY 1, 2",
                "1|7 1|9 2|1",
            ),
            (
                "SELECT a.k, b.v FROM la a, LATERAL (SELECT v FROM lb WHERE lb.k = a.k ORDER BY v \
                 LIMIT 1 OFFSET 1) b ORDER BY 1, 2",
                "1|7",
            ),
            (
                "SELECT a.k, b.v FROM la a LEFT JOIN LATERAL (SELECT v FROM lb WHERE lb.k = a.k \
                 ORDER BY v DESC LIMIT 2) b ON true ORDER BY 1, 2",
                "1|7 1|9 2|1 3|NULL NULL|NULL",
            ),
            (
                "SELECT a.k, b.v FROM la a LEFT JOIN LATERAL (SELECT v FROM lb WHERE lb.k = a.k) b \
                 ON b.v > 6 ORDER BY 1, 2",
                "1|7 1|9 2|NULL 3|NULL NULL|NULL",
            ),
            (
                "SELECT a.k, c.c, c.s FROM la a, LATERAL (SELECT count(*) c, sum(v) s FROM lb \
                 WHERE lb.k = a.k) c ORDER BY 1",
                "1|3|21 2|1|1 3|0|NULL NULL|0|NULL",
            ),
            (
                "SELECT a.k, c.c FROM la a, LATERAL (SELECT count(*) c FROM lb WHERE lb.v > a.n) c \
                 ORDER BY 1",
                "1|5 2|6 3|4 NULL|5",
            ),
            (
                "SELECT a.k, g.t, g.c FROM la a, LATERAL (SELECT t, count(*) c FROM lb \
                 WHERE lb.k = a.k GROUP BY t) g ORDER BY 1, 2",
                "1|a|1 1|b|1 1|c|1 2|d|1",
            ),
            (
                "SELECT a.k, x.m, y.d FROM la a, LATERAL (SELECT a.n + 1 AS m) x, \
                 LATERAL (SELECT x.m * 2 AS d) y ORDER BY 1",
                "1|3|6 2|1|2 3|4|8 NULL|2|4",
            ),
            (
                "SELECT a.k, b.v FROM la a, LATERAL (SELECT v FROM lb WHERE lb.k = a.k \
                 UNION ALL SELECT a.n) b ORDER BY 1, 2",
                "1|2 1|5 1|7 1|9 2|0 2|1 3|3 NULL|1",
            ),
            (
                "SELECT a.k, b.e FROM la a, LATERAL (SELECT EXISTS (SELECT 1 FROM lb \
                 WHERE lb.k = a.k) AS e) b ORDER BY 1",
                "1|true 2|true 3|false NULL|false",
            ),
            (
                "SELECT a.k, b.t FROM la a, LATERAL (SELECT t FROM lb WHERE lb.k = a.k \
                 AND lb.v > a.n ORDER BY v LIMIT 1) b ORDER BY 1",
                "1|a 2|d",
            ),
            (
                "SELECT a.k, b.t FROM la a, LATERAL (SELECT t FROM lb WHERE lb.k = a.k \
                 ORDER BY v DESC LIMIT 1 OFFSET 1) b ORDER BY 1",
                "1|b",
            ),
            (
                "SELECT a.k, b.t FROM la a, LATERAL (SELECT t FROM lb WHERE lb.k = a.k \
                 ORDER BY v DESC LIMIT 1) b ORDER BY 1",
                "1|c 2|d",
            ),
            (
                "SELECT a.k, s.r FROM la a, LATERAL (SELECT row_number() OVER (ORDER BY v) r \
                 FROM lb WHERE lb.k = a.k) s ORDER BY 1, 2",
                "1|1 1|2 1|3 2|1",
            ),
        ] {
            let rows = answer(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(rows.join(" "), want, "{sql}");
        }
        let sql = "SELECT a.k, b.v FROM la a RIGHT JOIN LATERAL (SELECT v FROM lb \
                   WHERE lb.k = a.k) b ON true";
        let e = answer(sql).await.expect_err(sql);
        let info = crate::server::error_info(&anyhow::Error::from(e));
        assert_eq!(
            (info.code.as_str(), info.message.as_str()),
            (
                "42P10",
                "invalid reference to FROM-clause entry for table \"a\""
            )
        );
    }
}
