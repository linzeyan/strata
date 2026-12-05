// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::sync::Arc;

use crate::planner::{ContextProvider, PlannerContext, SqlToRel};

use crate::stack::StackGuard;
use std::ops::ControlFlow;

use arrow::datatypes::{DataType, Field};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, Constraints, DFSchema, DFSchemaRef, JoinType, Result, ScalarValue, Spans,
    not_impl_err, plan_err,
};
use datafusion_expr::expr::{Sort, WildcardOptions, WindowFunction};

use datafusion_expr::logical_plan::builder::{project, unnest_with_options};
use datafusion_expr::select_expr::SelectExpr;
use datafusion_expr::{
    CreateMemoryTable, DdlStatement, Distinct, Expr, ExprFunctionExt, LogicalPlan,
    LogicalPlanBuilder, ReturnFieldArgs, WindowFunctionDefinition, col, lit, when,
};
use sqlparser::ast::{
    Expr as SQLExpr, ExprWithAliasAndOrderBy, Ident, LimitClause, Offset, OffsetRows,
    OrderBy, OrderByExpr, OrderByKind, PipeOperator, Query, SelectInto, SetExpr,
    SetOperator, SetQuantifier, TableAlias,
};
use sqlparser::ast::{Spanned, visit_expressions};
use sqlparser::tokenizer::{Location, Span};

impl<S: ContextProvider> SqlToRel<'_, S> {
    /// Generate a logical plan from an SQL query/subquery
    pub(crate) fn query_to_plan(
        &self,
        query: Query,
        outer_planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        // Each query has its own planner context, including CTEs that are visible within that query.
        // It also inherits the CTEs from the outer query by cloning the outer planner context.
        let mut query_plan_context = outer_planner_context.clone();
        let planner_context = &mut query_plan_context;

        let Query {
            with,
            body,
            order_by,
            limit_clause,
            fetch,
            locks: _,
            for_clause: _,
            settings: _,
            format_clause: _,
            pipe_operators,
        } = query;

        // strata: Postgres's FETCH FIRST: n ROWS ONLY is its LIMIT n, in LIMIT's words
        // (`FETCH FIRST ROW ONLY` of 1), beside an OFFSET; WITH TIES is of the ORDER BY (ties).
        let offset = match &limit_clause {
            Some(LimitClause::LimitOffset { offset, .. }) => offset.clone(),
            _ => None,
        };
        let (limit_clause, ties) = match fetch {
            None => (limit_clause, None),
            Some(fetch) => {
                let count = fetch.quantity.unwrap_or_else(|| {
                    SQLExpr::value(sqlparser::ast::Value::Number("1".to_owned(), false))
                });
                if !fetch.with_ties {
                    let limit = LimitClause::LimitOffset {
                        limit: Some(count),
                        offset,
                        limit_by: vec![],
                    };
                    (Some(limit), None)
                } else if order_by.is_none() {
                    return plan_err!(
                        "WITH TIES cannot be specified without ORDER BY clause"
                    );
                } else {
                    (None, Some((offset, count)))
                }
            }
        };

        if let Some(with) = with {
            self.plan_with_clause(with, planner_context)?;
        }

        let set_expr = *body;
        let plan = match set_expr {
            SetExpr::Select(mut select) => {
                let select_into = select.into.take();
                let plan =
                    self.select_to_plan(*select, order_by.clone(), planner_context)?;
                let plan = match ties {
                    Some((offset, count)) => {
                        self.ties(plan, offset, count, planner_context)?
                    }
                    None => self.limit(plan, limit_clause.clone(), planner_context)?,
                };
                // Process the `SELECT INTO` after `LIMIT`.
                self.select_into(plan, select_into)
            }
            other => {
                // The functions called from `set_expr_to_plan()` need more than 128KB
                // stack in debug builds as investigated in:
                // https://github.com/apache/datafusion/pull/13310#discussion_r1836813902
                let plan = {
                    // scope for dropping _guard
                    let _guard = StackGuard::new(256 * 1024);
                    self.set_expr_to_plan(other, planner_context)
                }?;
                let oby_exprs = to_order_by_exprs(order_by)?;
                let written: Vec<SQLExpr> =
                    oby_exprs.iter().map(|o| o.expr.clone()).collect();
                let order_by_rex = self.order_by_to_sort_expr(
                    oby_exprs,
                    plan.schema(),
                    planner_context,
                    true,
                    None,
                )?;
                self.set_order_by(&plan, &written, &order_by_rex)?;
                let plan = self.order_by(plan, order_by_rex)?;
                match ties {
                    Some((offset, count)) => {
                        self.ties(plan, offset, count, planner_context)
                    }
                    None => self.limit(plan, limit_clause, planner_context),
                }
            }
        }?;

        let plan = self.pipe_operators(plan, pipe_operators, planner_context);
        // strata: the aggregates this query's subqueries moved out to an enclosing query
        // (outer_aggregate), which plans them with its own context, not this copy of it.
        outer_planner_context.outer_aggregates =
            std::mem::take(&mut planner_context.outer_aggregates);
        outer_planner_context.outer_aggregates_named =
            planner_context.outer_aggregates_named;
        outer_planner_context.using_named = planner_context.using_named;
        plan
    }

    /// Apply pipe operators to a plan
    fn pipe_operators(
        &self,
        mut plan: LogicalPlan,
        pipe_operators: Vec<PipeOperator>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        for pipe_operator in pipe_operators {
            plan = self.pipe_operator(plan, pipe_operator, planner_context)?;
        }
        Ok(plan)
    }

    /// Apply a pipe operator to a plan
    fn pipe_operator(
        &self,
        plan: LogicalPlan,
        pipe_operator: PipeOperator,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        match pipe_operator {
            PipeOperator::Where { expr } => {
                self.plan_selection(Some(expr), plan, planner_context)
            }
            PipeOperator::OrderBy { exprs } => {
                let sort_exprs = self.order_by_to_sort_expr(
                    exprs,
                    plan.schema(),
                    planner_context,
                    true,
                    None,
                )?;
                self.order_by(plan, sort_exprs)
            }
            PipeOperator::Limit { expr, offset } => self.limit(
                plan,
                Some(LimitClause::LimitOffset {
                    limit: Some(expr),
                    offset: offset.map(|offset| Offset {
                        value: offset,
                        rows: OffsetRows::None,
                    }),
                    limit_by: vec![],
                }),
                planner_context,
            ),
            PipeOperator::Select { exprs } => {
                let empty_from = matches!(plan, LogicalPlan::EmptyRelation(_));
                let select_exprs =
                    self.prepare_select_exprs(&plan, exprs, empty_from, planner_context)?;
                self.project(plan, select_exprs, None)
            }
            PipeOperator::Extend { exprs } => {
                let empty_from = matches!(plan, LogicalPlan::EmptyRelation(_));
                let extend_exprs =
                    self.prepare_select_exprs(&plan, exprs, empty_from, planner_context)?;
                let all_exprs =
                    std::iter::once(SelectExpr::Wildcard(WildcardOptions::default()))
                        .chain(extend_exprs)
                        .collect();
                self.project(plan, all_exprs, None)
            }
            PipeOperator::As { alias } => self.apply_table_alias(
                plan,
                TableAlias {
                    name: alias,
                    // Apply to all fields
                    columns: vec![],
                    explicit: true,
                    at: None,
                },
            ),
            PipeOperator::Union {
                set_quantifier,
                queries,
            } => self.pipe_operator_set(
                plan,
                SetOperator::Union,
                set_quantifier,
                queries,
                planner_context,
            ),
            PipeOperator::Intersect {
                set_quantifier,
                queries,
            } => self.pipe_operator_set(
                plan,
                SetOperator::Intersect,
                set_quantifier,
                queries,
                planner_context,
            ),
            PipeOperator::Except {
                set_quantifier,
                queries,
            } => self.pipe_operator_set(
                plan,
                SetOperator::Except,
                set_quantifier,
                queries,
                planner_context,
            ),
            PipeOperator::Aggregate {
                full_table_exprs,
                group_by_expr,
            } => self.pipe_operator_aggregate(
                plan,
                full_table_exprs,
                group_by_expr,
                planner_context,
            ),
            PipeOperator::Join(join) => {
                self.parse_relation_join(plan, join, planner_context)
            }

            x => not_impl_err!("`{x}` pipe operator is not supported yet"),
        }
    }

    /// Handle Union/Intersect/Except pipe operators
    fn pipe_operator_set(
        &self,
        mut plan: LogicalPlan,
        set_operator: SetOperator,
        set_quantifier: SetQuantifier,
        queries: Vec<Query>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        for query in queries {
            let right_plan = self.query_to_plan(query, planner_context)?;
            plan = self.set_operation_to_plan(
                set_operator,
                plan,
                right_plan,
                set_quantifier,
                &Default::default(),
            )?;
        }

        Ok(plan)
    }

    /// Wrap a plan in a limit
    fn limit(
        &self,
        input: LogicalPlan,
        limit_clause: Option<LimitClause>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let Some(limit_clause) = limit_clause else {
            return Ok(input);
        };

        let empty_schema = DFSchema::empty();

        let (skip, fetch, limit_by_exprs) = match limit_clause {
            LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            } => {
                let skip = offset
                    .map(|o| self.limit_expr(o.value, "OFFSET", &input, planner_context))
                    .transpose()?;

                let fetch = limit
                    .map(|e| self.limit_expr(e, "LIMIT", &input, planner_context))
                    .transpose()?;

                let limit_by_exprs = limit_by
                    .into_iter()
                    .map(|e| self.sql_to_expr(e, &empty_schema, planner_context))
                    .collect::<Result<Vec<_>>>()?;

                (skip, fetch, limit_by_exprs)
            }
            LimitClause::OffsetCommaLimit { offset, limit } => {
                let skip =
                    Some(self.sql_to_expr(offset, &empty_schema, planner_context)?);
                let fetch =
                    Some(self.sql_to_expr(limit, &empty_schema, planner_context)?);
                (skip, fetch, vec![])
            }
        };

        if !limit_by_exprs.is_empty() {
            return not_impl_err!("LIMIT BY clause is not supported yet");
        }

        if skip.is_none() && fetch.is_none() {
            return Ok(input);
        }
        // strata: a string literal is read as the bigint LIMIT and OFFSET take, as Postgres's
        // (transformLimitClause): `LIMIT '1'`.
        let bigint = |e: Expr| match crate::values::is_unknown(&e) {
            true => datafusion_expr::cast(e, DataType::Int64),
            false => e,
        };
        let (skip, fetch) = (skip.map(bigint), fetch.map(bigint));

        LogicalPlanBuilder::from(input)
            .limit_by_expr(skip, fetch)?
            .build()
    }

    /// strata: FETCH FIRST n ROWS WITH TIES, as Postgres's ExecLimit gives it: past the OFFSET,
    /// the first n rows and those that tie with the last of them in the ORDER BY, i.e. the rows
    /// of rank (in the sort's order) at most offset + n, the offset skipped. DataFusion has no
    /// limit of ties. The count is checked as Postgres's ExecLimit checks it, where strata
    /// registers strata_fetch_ties: NULL or negative refused as the query runs.
    fn ties(
        &self,
        plan: LogicalPlan,
        offset: Option<Offset>,
        count: SQLExpr,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        const RANK: &str = "__strata_ties";
        let skip = offset
            .map(|o| self.limit_expr(o.value, "OFFSET", &plan, planner_context))
            .transpose()?;
        let count = self.limit_expr(count, "LIMIT", &plan, planner_context)?;
        let bigint = |e: Expr| match crate::values::is_unknown(&e) {
            true => datafusion_expr::cast(e, DataType::Int64),
            false => e,
        };
        let (skip, count) = (skip.map(bigint), bigint(count));
        let (Some(rank), Some(checked)) = (
            self.context_provider.get_window_meta("rank"),
            self.context_provider.get_function_meta("strata_fetch_ties"),
        ) else {
            return not_impl_err!("FETCH FIRST WITH TIES");
        };
        let count = Expr::ScalarFunction(datafusion_expr::expr::ScalarFunction::new_udf(
            checked,
            vec![count],
        ));
        let tied = |sort: datafusion_expr::logical_plan::Sort| -> Result<LogicalPlan> {
            let input = Arc::unwrap_or_clone(sort.input);
            let columns: Vec<Expr> = input
                .schema()
                .columns()
                .into_iter()
                .map(Expr::Column)
                .collect();
            let ranked = Expr::from(WindowFunction::new(
                WindowFunctionDefinition::WindowUDF(Arc::clone(&rank)),
                vec![],
            ))
            .order_by(sort.expr.clone())
            .build()?
            .alias(RANK);
            let after = match &skip {
                Some(skip) => {
                    datafusion_expr::cast(col(RANK), DataType::Int64)
                        - when(skip.clone().is_null(), lit(0i64))
                            .otherwise(skip.clone())?
                }
                None => datafusion_expr::cast(col(RANK), DataType::Int64),
            };
            LogicalPlanBuilder::from(input)
                .window(vec![ranked])?
                .filter(after.lt_eq(count.clone()))?
                .sort(sort.expr)?
                .limit_by_expr(skip.clone(), None)?
                .project(columns)?
                .build()
        };
        let mut found = false;
        let plan = plan
            .transform_down(|p| match p {
                LogicalPlan::Sort(sort) if !found => {
                    found = true;
                    Ok(Transformed::new(tied(sort)?, true, TreeNodeRecursion::Stop))
                }
                LogicalPlan::Projection(_) => Ok(Transformed::no(p)),
                p => Ok(Transformed::new(p, false, TreeNodeRecursion::Jump)),
            })?
            .data;
        if !found {
            return not_impl_err!("FETCH FIRST WITH TIES of this query");
        }
        Ok(plan)
    }

    /// strata: LIMIT's or OFFSET's expression as Postgres's transformLimitClause reads it,
    /// over the query's FROM items, so that a column is refused in Postgres's words: one of no
    /// assignment cast to bigint 42804 (`LIMIT s`), any other 42P10 at the variable; the rest
    /// cast to bigint (`LIMIT 1.5` rounds). Planned over no columns without strata_limit.
    fn limit_expr(
        &self,
        e: SQLExpr,
        clause: &str,
        input: &LogicalPlan,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let Some(hook) = self.context_provider.get_function_meta("strata_limit") else {
            return self.sql_to_expr(e, &DFSchema::empty(), planner_context);
        };
        let mut scope = input.schema().as_ref().clone();
        input.apply(|p| {
            if matches!(p, LogicalPlan::TableScan(_) | LogicalPlan::SubqueryAlias(_)) {
                scope.merge(p.schema());
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        // The names written, each at its place: the variable is the first that is a column of
        // this query, not an outer one (LATERAL's `LIMIT a.n`).
        let mut names = vec![];
        let _ = visit_expressions(&e, |x| {
            let parts = match x {
                SQLExpr::Identifier(id) => vec![id.clone()],
                SQLExpr::CompoundIdentifier(ids) => ids.clone(),
                _ => vec![],
            };
            let parts: Vec<String> = parts
                .into_iter()
                .map(|p| self.ident_normalizer.normalize(p))
                .collect();
            if !parts.is_empty() {
                names.push((parts, x.span().start));
            }
            ControlFlow::<()>::Continue(())
        });
        let at = e.span().start;
        let expr = self.sql_to_expr(e, &scope, planner_context)?;
        let columns = expr.column_refs();
        let variable = names
            .into_iter()
            .find(|(parts, _)| {
                columns.iter().any(|c| match parts.as_slice() {
                    [.., table, name] => {
                        c.name == *name
                            && c.relation.as_ref().is_some_and(|r| r.table() == table)
                    }
                    [name] => c.name == *name,
                    [] => false,
                })
            })
            .map(|(_, place)| place);
        let Some(item) = crate::values::Item::of(&expr, &scope, None) else {
            return Ok(expr);
        };
        let place =
            |l: Option<Location>| l.map_or((0, 0), |l| (l.line as i64, l.column as i64));
        let ((line, column), (var_line, var_column)) = (place(Some(at)), place(variable));
        let number = Arc::new(Field::new("place", DataType::Int64, false));
        let fields = [
            item.field,
            Arc::new(Field::new("clause", DataType::Utf8, false)),
            Arc::clone(&number),
            Arc::clone(&number),
            Arc::clone(&number),
            number,
        ];
        let scalars = [
            item.literal,
            Some(ScalarValue::from(clause)),
            Some(ScalarValue::Int64(Some(line))),
            Some(ScalarValue::Int64(Some(column))),
            Some(ScalarValue::Int64(Some(var_line))),
            Some(ScalarValue::Int64(Some(var_column))),
        ];
        let scalars: Vec<Option<&ScalarValue>> =
            scalars.iter().map(Option::as_ref).collect();
        hook.return_field_from_args(ReturnFieldArgs {
            arg_fields: &fields,
            scalar_arguments: &scalars,
        })?;
        // An integer constant as the bigint it is: a LIMIT DataFusion reads as a number of rows
        // (max_rows), which lets it run a correlated subquery of one row. Not a float's, which
        // the cast rounds (RoundIntCasts) as Postgres does.
        if let Expr::Literal(value, _) = &expr
            && matches!(
                value.data_type(),
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            )
        {
            return Ok(lit(value.cast_to(&DataType::Int64)?));
        }
        Ok(datafusion_expr::cast(expr, DataType::Int64))
    }

    /// strata: a set operation's ORDER BY as Postgres's transformSetOperationStatement reads it,
    /// of the result columns only: a table's name is 42P01, a name no result column has 42703
    /// (with the leaf SELECT that has it, `*SELECT* n`, in errorMissingColumn's DETAIL), and an
    /// item that is no result column (`a + 1`, `-a`) 0A000, each at the item or name. DataFusion
    /// would read the first SELECT's FROM, or refuse in DISTINCT's words.
    fn set_order_by(
        &self,
        plan: &LogicalPlan,
        written: &[SQLExpr],
        sorts: &[Sort],
    ) -> Result<()> {
        let outputs: Vec<&str> = (plan.schema().fields().iter())
            .map(|f| f.name().split('\u{1}').next().unwrap_or_default())
            .collect();
        for (written, sort) in written.iter().zip(sorts) {
            // A subquery's names are its own query's, which it plans: only the 0A000 is left.
            let subquery = sort.expr.exists(|e| {
                Ok(matches!(
                    e,
                    Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_)
                ))
            })?;
            let mut refused = None;
            let _ = visit_expressions(written, |e| {
                refused = match e {
                    _ if subquery => None,
                    SQLExpr::CompoundIdentifier(parts) => {
                        let table = self.ident_normalizer.normalize(parts[0].clone());
                        Some(("set table", table, 0, parts[0].span))
                    }
                    SQLExpr::Identifier(ident) => {
                        let name = self.ident_normalizer.normalize(ident.clone());
                        let marked = name.split('\u{1}').next().unwrap_or_default();
                        (!outputs.contains(&marked)).then(|| {
                            let leaf = set_leaves(plan).iter().position(|schema| {
                                (schema.fields().iter()).any(|f| {
                                    f.name().split('\u{1}').next() == Some(marked)
                                })
                            });
                            let leaf = leaf.map_or(0, |n| n as i32 + 1);
                            ("set column", marked.to_owned(), leaf, ident.span)
                        })
                    }
                    _ => None,
                };
                match refused {
                    Some(_) => ControlFlow::Break(()),
                    None => ControlFlow::Continue(()),
                }
            });
            if let Some((kind, name, leaf, place)) = refused {
                return self.sort_group_refusal(kind, &name, leaf, place, "");
            }
            if !matches!(sort.expr, Expr::Column(_)) {
                // Postgres points at the leftmost operand (exprLocation), at the sign of `-a`,
                // and at the outermost parenthesis of `((SELECT …))` (one select_with_parens),
                // which sqlparser's spans leave out: the parentheses are counted back.
                let (mut leftmost, mut parens) = (written, 0);
                loop {
                    match leftmost {
                        SQLExpr::BinaryOp { left, .. } => (leftmost, parens) = (left, 0),
                        SQLExpr::Nested(inner) => {
                            (leftmost, parens) = (inner, parens + 1)
                        }
                        _ => break,
                    }
                }
                let before = match leftmost {
                    SQLExpr::UnaryOp {
                        op: sqlparser::ast::UnaryOperator::Minus,
                        ..
                    } => "-".to_owned(),
                    SQLExpr::Subquery(_) => "(".repeat(parens + 1),
                    _ => String::new(),
                };
                return self.sort_group_refusal(
                    "set expression",
                    "ORDER BY",
                    0,
                    leftmost.span(),
                    &before,
                );
            }
        }
        Ok(())
    }

    /// Wrap the logical in a sort
    pub(super) fn order_by(
        &self,
        plan: LogicalPlan,
        order_by: Vec<Sort>,
    ) -> Result<LogicalPlan> {
        if order_by.is_empty() {
            return Ok(plan);
        }

        if let LogicalPlan::Distinct(Distinct::On(ref distinct_on)) = plan {
            // In case of `DISTINCT ON` we must capture the sort expressions since during the plan
            // optimization we're effectively doing a `first_value` aggregation according to them.
            // strata: an output column's name the expression it names, as Postgres compares
            // the targetlist entries: these sort the input, which has no select list aliases
            // (names.rs marks the select list's, `ORDER BY a` reads one).
            let named: Vec<(String, Expr)> = (distinct_on.select_expr.iter())
                .filter_map(|e| match e {
                    Expr::Alias(a) => Some((a.name.clone(), a.expr.as_ref().clone())),
                    _ => None,
                })
                .collect();
            let order_by = order_by
                .into_iter()
                .map(|s| {
                    let expr = s.expr.clone().transform(|e| match &e {
                        Expr::Column(c) if c.relation.is_none() => {
                            match named.iter().find(|(name, _)| *name == c.name) {
                                Some((_, named)) => Ok(Transformed::yes(named.clone())),
                                None => Ok(Transformed::no(e)),
                            }
                        }
                        _ => Ok(Transformed::no(e)),
                    })?;
                    Ok(s.with_expr(expr.data))
                })
                .collect::<Result<Vec<_>>>()?;
            let distinct_on = distinct_on.clone().with_sort_expr(order_by)?;
            Ok(LogicalPlan::Distinct(Distinct::On(distinct_on)))
        } else if let Some(widened) = Self::unnested_missing(&plan, &order_by)? {
            // strata: the SELECT list's columns again, over the rows sorted.
            let columns = plan.schema().columns().into_iter().map(Expr::Column);
            LogicalPlanBuilder::from(widened)
                .sort(order_by)?
                .project(columns)?
                .build()
        } else {
            // strata: which the builder's rewrite in terms of the SELECT list makes again.
            let written = written_spans(&order_by);
            let mut plan = LogicalPlanBuilder::from(plan).sort(order_by)?.build()?;
            if let LogicalPlan::Sort(sort) = &mut plan {
                with_written_spans(&mut sort.expr, written);
            }
            Ok(plan)
        }
    }

    /// strata: `plan` with the columns `order_by` reads and the SELECT list lacks, where an
    /// unnest is under it (`SELECT unnest(a) FROM t ORDER BY t.k`): DataFusion's builder adds them
    /// through each node with its own expressions, and an Unnest takes none (with_new_exprs
    /// asserts), so they go through its input and it is made again over that. None where no
    /// column is missing or no Unnest is in the way.
    fn unnested_missing(
        plan: &LogicalPlan,
        order_by: &[Sort],
    ) -> Result<Option<LogicalPlan>> {
        let mut missing = Vec::new();
        for sort in order_by {
            for column in sort.expr.column_refs() {
                if !plan.schema().has_column(column) && !missing.contains(column) {
                    missing.push(column.clone());
                }
            }
        }
        let unnested = plan.exists(|p| Ok(matches!(p, LogicalPlan::Unnest(_))))?;
        if missing.is_empty() || !unnested {
            return Ok(None);
        }
        fn widen(plan: LogicalPlan, missing: &[Column]) -> Result<LogicalPlan> {
            match plan {
                LogicalPlan::Projection(p)
                    if missing.iter().all(|c| p.input.schema().has_column(c)) =>
                {
                    let mut expr = p.expr;
                    for c in missing {
                        let column = datafusion_expr::expr_rewriter::normalize_col(
                            Expr::Column(c.clone()),
                            &p.input,
                        )?;
                        if !expr.contains(&column) {
                            expr.push(column);
                        }
                    }
                    project(Arc::unwrap_or_clone(p.input), expr)
                }
                LogicalPlan::Unnest(u) => unnest_with_options(
                    widen(Arc::unwrap_or_clone(u.input), missing)?,
                    u.exec_columns,
                    u.options,
                ),
                plan => {
                    let inputs = (plan.inputs().into_iter())
                        .map(|i| widen(i.clone(), missing))
                        .collect::<Result<Vec<_>>>()?;
                    plan.with_new_exprs(plan.expressions(), inputs)
                }
            }
        }
        widen(plan.clone(), &missing).map(Some)
    }

    /// Handle AGGREGATE pipe operator
    fn pipe_operator_aggregate(
        &self,
        plan: LogicalPlan,
        full_table_exprs: Vec<ExprWithAliasAndOrderBy>,
        group_by_expr: Vec<ExprWithAliasAndOrderBy>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let plan_schema = plan.schema();
        let process_expr =
            |expr_with_alias_and_order_by: ExprWithAliasAndOrderBy,
             planner_context: &mut PlannerContext| {
                let expr_with_alias = expr_with_alias_and_order_by.expr;
                let sql_expr = expr_with_alias.expr;
                let alias = expr_with_alias.alias;

                let df_expr = self.sql_to_expr(sql_expr, plan_schema, planner_context)?;

                match alias {
                    Some(alias_ident) => df_expr.alias_if_changed(alias_ident.value),
                    None => Ok(df_expr),
                }
            };

        let aggr_exprs: Vec<Expr> = full_table_exprs
            .into_iter()
            .map(|e| process_expr(e, planner_context))
            .collect::<Result<Vec<_>>>()?;

        let group_by_exprs: Vec<Expr> = group_by_expr
            .into_iter()
            .map(|e| process_expr(e, planner_context))
            .collect::<Result<Vec<_>>>()?;

        LogicalPlanBuilder::from(plan)
            .aggregate(group_by_exprs, aggr_exprs)?
            .build()
    }

    /// Wrap the logical plan in a `SelectInto`
    fn select_into(
        &self,
        plan: LogicalPlan,
        select_into: Option<SelectInto>,
    ) -> Result<LogicalPlan> {
        match select_into {
            Some(into) => Ok(LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(
                CreateMemoryTable {
                    name: self.object_name_to_table_reference(into.name)?,
                    constraints: Constraints::default(),
                    input: Arc::new(plan),
                    if_not_exists: false,
                    or_replace: false,
                    temporary: false,
                    column_defaults: vec![],
                },
            ))),
            _ => Ok(plan),
        }
    }
}

/// Returns the order by expressions from the query.
fn to_order_by_exprs(order_by: Option<OrderBy>) -> Result<Vec<OrderByExpr>> {
    to_order_by_exprs_with_select(order_by, None)
}

/// Returns the order by expressions from the query with the select expressions.
pub(crate) fn to_order_by_exprs_with_select(
    order_by: Option<OrderBy>,
    select_exprs: Option<&Vec<Expr>>,
) -> Result<Vec<OrderByExpr>> {
    let Some(OrderBy { kind, interpolate }) = order_by else {
        // If no order by, return an empty array.
        return Ok(vec![]);
    };
    if let Some(_interpolate) = interpolate {
        return not_impl_err!("ORDER BY INTERPOLATE is not supported");
    }
    match kind {
        OrderByKind::All(order_by_options) => {
            let Some(exprs) = select_exprs else {
                return Ok(vec![]);
            };
            let order_by_exprs = exprs
                .iter()
                .map(|select_expr| match select_expr {
                    Expr::Column(column) => Ok(OrderByExpr {
                        expr: SQLExpr::Identifier(Ident {
                            value: column.name.clone(),
                            quote_style: None,
                            span: Span::empty(),
                        }),
                        options: order_by_options,
                        with_fill: None,
                    }),
                    // TODO: Support other types of expressions
                    _ => not_impl_err!(
                        "ORDER BY ALL is not supported for non-column expressions"
                    ),
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(order_by_exprs)
        }
        OrderByKind::Expressions(order_by_exprs) => Ok(order_by_exprs),
    }
}

/// strata: where the statement writes each of `sorts` that is a column (or a position's).
/// strata: the schemas of a set operation's SELECTs, in the order they are written, which
/// Postgres names `*SELECT* 1`, `*SELECT* 2`… (set_order_by).
fn set_leaves(plan: &LogicalPlan) -> Vec<&DFSchemaRef> {
    match plan {
        LogicalPlan::Union(union) => {
            union.inputs.iter().flat_map(|i| set_leaves(i)).collect()
        }
        LogicalPlan::Distinct(Distinct::All(input)) => set_leaves(input),
        LogicalPlan::Join(join)
            if matches!(join.join_type, JoinType::LeftSemi | JoinType::LeftAnti) =>
        {
            let mut leaves = set_leaves(&join.left);
            leaves.extend(set_leaves(&join.right));
            leaves
        }
        other => vec![other.schema()],
    }
}

pub(crate) fn written_spans(sorts: &[Sort]) -> Vec<Option<Spans>> {
    sorts.iter().map(|s| s.expr.spans().cloned()).collect()
}

/// strata: `sorts`' columns placed again where `written` says, where one was made again without
/// (pgtypes.rs's refusals of json point there).
pub(crate) fn with_written_spans(sorts: &mut [Sort], written: Vec<Option<Spans>>) {
    for (s, written) in sorts.iter_mut().zip(written) {
        if let (Expr::Column(column), Some(written)) = (&mut s.expr, written)
            && column.spans().first().is_none()
        {
            *column.spans_mut() = written;
        }
    }
}
