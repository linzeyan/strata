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

use std::collections::HashSet;
use std::ops::ControlFlow;
use std::sync::Arc;

use crate::planner::{ContextProvider, PlannerContext, SqlToRel};
use crate::query::to_order_by_exprs_with_select;
use crate::values::Item;
use crate::utils::{
    CheckColumnsMustReferenceAggregatePurpose, CheckColumnsSatisfyExprsPurpose,
    check_columns_satisfy_exprs, extract_aliases, rebase_expr, resolve_aliases_to_exprs,
    resolve_columns, resolve_positions_to_exprs, rewrite_recursive_unnest_bottom_up,
    rewrite_recursive_unnests_bottom_up,
};

use arrow::datatypes::{DataType, FieldRef};
use datafusion_common::error::DataFusionErrorBuilder;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, Diagnostic, Result, Span, Spans, not_impl_err, plan_err,
};
use datafusion_common::{RecursionUnnestOption, UnnestOptions};
use datafusion_expr::ExprSchemable;
use datafusion_expr::builder::get_struct_unnested_columns;
use datafusion_expr::expr::{PlannedReplaceSelectItem, WildcardOptions};
use datafusion_expr::expr_rewriter::{
    normalize_col, normalize_col_with_schemas_and_ambiguity_check, normalize_sorts,
};
use datafusion_expr::select_expr::SelectExpr;
use datafusion_expr::utils::{
    expr_as_column_expr, expr_to_columns, find_aggregate_exprs, find_window_exprs,
};
use datafusion_expr::{
    Aggregate, Expr, Filter, GroupingSet, LogicalPlan, LogicalPlanBuilder,
    LogicalPlanBuilderOptions, Partitioning, Projection, SortExpr,
};

use indexmap::IndexMap;
use sqlparser::ast::{
    Distinct, Expr as SQLExpr, GroupByExpr, NamedWindowExpr, OrderBy,
    SelectItemQualifiedWildcardKind, WildcardAdditionalOptions, WindowType,
    visit_expressions, visit_expressions_mut,
};
use sqlparser::ast::{NamedWindowDefinition, Select, SelectItem, TableWithJoins};

/// strata: a projection whose casts' columns carry the marks of the type cast to (strata's
/// numeric text, varchar(n)), which DataFusion's to_field drops (cast_output_field keeps the
/// operand's): a subquery's or a CTE's column read outside is then of that type, as the
/// planning-time hooks read it (`SELECT n + 1 FROM (SELECT 2.5::numeric AS n) t`).
pub(crate) fn cast_marks(plan: LogicalPlan) -> Result<LogicalPlan> {
    let LogicalPlan::Projection(projection) = &plan else {
        return Ok(plan);
    };
    let input = projection.input.schema();
    let marked: Vec<Option<FieldRef>> = (projection.expr.iter())
        .map(|e| {
            let mut e = e;
            while let Expr::Alias(alias) = e {
                e = &alias.expr;
            }
            matches!(e, Expr::Cast(_) | Expr::Negative(_))
                .then(|| Item::of(e, input, None))
                .flatten()
                .map(|item| item.field)
                .filter(|field| !field.metadata().is_empty())
        })
        .collect();
    if marked.iter().all(Option::is_none) {
        return Ok(plan);
    }
    let fields = (projection.schema.iter().zip(marked))
        .map(|((qualifier, field), mark)| {
            let field = match mark {
                Some(mark) if mark.metadata() != field.metadata() => Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_metadata(mark.metadata().clone()),
                ),
                _ => Arc::clone(field),
            };
            (qualifier.cloned(), field)
        })
        .collect();
    let schema =
        DFSchema::new_with_metadata(fields, projection.schema.metadata().clone())?
            .with_functional_dependencies(
                projection.schema.functional_dependencies().clone(),
            )?;
    Ok(LogicalPlan::Projection(Projection::try_new_with_schema(
        projection.expr.clone(),
        Arc::clone(&projection.input),
        Arc::new(schema),
    )?))
}

/// strata: the start of the names strata's general_dml gives an UPDATE's SET values in the
/// SELECT it plans (server.rs SET_ITEM, general_select), whose calls are the UPDATE's.
const SET_ITEM: &str = "__strata_set";

/// Result of the `aggregate` function, containing the aggregate plan and
/// rewritten expressions that reference the aggregate output columns.
struct AggregatePlanResult {
    /// The aggregate logical plan
    plan: LogicalPlan,
    /// SELECT expressions rewritten to reference aggregate output columns
    select_exprs: Vec<Expr>,
    /// HAVING expression rewritten to reference aggregate output columns
    having_expr: Option<Expr>,
    /// QUALIFY expression rewritten to reference aggregate output columns
    qualify_expr: Option<Expr>,
    /// ORDER BY expressions rewritten to reference aggregate output columns
    order_by_exprs: Vec<SortExpr>,
}

impl<S: ContextProvider> SqlToRel<'_, S> {
    /// Generate a logic plan from an SQL select
    pub(super) fn select_to_plan(
        &self,
        mut select: Select,
        query_order_by: Option<OrderBy>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        // Check for unsupported syntax first
        if !select.cluster_by.is_empty() {
            return not_impl_err!("CLUSTER BY");
        }
        if !select.lateral_views.is_empty() {
            return not_impl_err!("LATERAL VIEWS");
        }

        if select.top.is_some() {
            return not_impl_err!("TOP");
        }
        if !select.sort_by.is_empty() {
            return not_impl_err!("SORT BY");
        }

        // Capture and clear set expression schema so it doesn't leak
        // into subqueries planned during FROM clause handling.
        let set_expr_left_schema = planner_context.set_set_expr_left_schema(None);

        // strata: the depth of this query's own expressions, which its outer aggregates have.
        let depth = planner_context.outer_queries_schemas().len();
        let before = planner_context.outer_aggregates.len();
        // Process `from` clause
        let plan = self.plan_from_tables(select.from, planner_context)?;
        let clause = "FROM clause of their own query level";
        self.no_outer_aggregates(depth, before, clause, planner_context)?;
        let empty_from = matches!(plan, LogicalPlan::EmptyRelation(_));

        // Handle named windows before processing the projection expression
        check_conflicting_windows(&select.named_window)?;
        self.match_window_definitions(&mut select.projection, &select.named_window)?;

        // strata: the items as written, where an aggregate a GROUP BY position names is placed.
        let written_items = select.projection.clone();
        // Process the SELECT expressions
        // strata: before WHERE, as Postgres's transformSelectStmt: a parameter is of the type its
        // first context gives it (`SELECT pg_typeof($1) … WHERE $1 = 1` refused), and the items'
        // mistakes come first. WHERE's Filter has the schema of what it filters.
        let select_exprs = self.prepare_select_exprs(
            &plan,
            select.projection,
            empty_from,
            planner_context,
        )?;
        self.unknown_items_of(&written_items, &select_exprs);
        // strata: an UPDATE's SET values, which strata's general_dml plans as this SELECT's items
        // named SET_ITEM… (server.rs general_select): aggregates and window functions of this
        // query are refused as Postgres's UPDATE refuses them, its subqueries' outer aggregates
        // too. DataFusion would aggregate the rows.
        let set_item = |item: &SelectItem| {
            matches!(item, SelectItem::ExprWithAlias { alias, .. }
                if alias.value.starts_with(SET_ITEM))
        };
        if written_items.iter().any(set_item) {
            for (item, planned) in written_items.iter().zip(&select_exprs) {
                if let (SelectItem::ExprWithAlias { expr, .. }, SelectExpr::Expression(e)) =
                    (item, planned)
                    && set_item(item)
                {
                    self.no_calls(e, expr, "UPDATE")?;
                }
            }
            self.no_outer_aggregates(depth, before, "UPDATE", planner_context)?;
        }

        // Process `where` clause
        let base_plan = self.plan_selection(select.selection, plan, planner_context)?;

        // Having and group by clause may reference aliases defined in select projection
        let projected_plan =
            self.project(base_plan.clone(), select_exprs, set_expr_left_schema)?;
        let select_exprs = projected_plan.expressions();

        let order_by =
            to_order_by_exprs_with_select(query_order_by, Some(&select_exprs))?;
        // strata: where each ORDER BY item is written (distinct_order's refusal).
        let order_places: Vec<sqlparser::tokenizer::Span> = (order_by.iter())
            .map(|o| sqlparser::ast::Spanned::span(&o.expr))
            .collect();

        // Place the fields of the base plan at the front so that when there are references
        // with the same name, the fields of the base plan will be searched first.
        // See https://github.com/apache/datafusion/issues/9162
        let mut combined_schema = base_plan.schema().as_ref().clone();
        combined_schema.merge(projected_plan.schema());

        // Order-by expressions prioritize referencing columns from the select list,
        // then from the FROM clause.
        let order_by_rex = self.order_by_to_sort_expr(
            order_by,
            projected_plan.schema().as_ref(),
            planner_context,
            true,
            Some(base_plan.schema().as_ref()),
        )?;
        // strata: which normalizing an unqualified column makes again.
        let written = crate::query::written_spans(&order_by_rex);
        let mut order_by_rex = normalize_sorts(order_by_rex, &projected_plan)?;
        crate::query::with_written_spans(&mut order_by_rex, written);

        // This alias map is resolved and looked up in both having exprs and group by exprs
        let alias_map = extract_aliases(&select_exprs);

        // Optionally the HAVING expression.
        let having_expr_opt = select
            .having
            .map::<Result<Expr>, _>(|having_expr| {
                let span = sqlparser::ast::Spanned::span(&having_expr);
                let having_expr = self.sql_expr_to_logical_expr(
                    having_expr,
                    &combined_schema,
                    planner_context,
                )?;
                let having_expr =
                    self.condition(having_expr, &combined_schema, "HAVING", span)?;
                // This step "dereferences" any aliases in the HAVING clause.
                //
                // This is how we support queries with HAVING expressions that
                // refer to aliased columns.
                //
                // For example:
                //
                //   SELECT c1, MAX(c2) AS m FROM t GROUP BY c1 HAVING m > 10;
                //
                // are rewritten as, respectively:
                //
                //   SELECT c1, MAX(c2) AS m FROM t GROUP BY c1 HAVING MAX(c2) > 10;
                //
                let having_expr = resolve_aliases_to_exprs(having_expr, &alias_map)?;
                normalize_col(having_expr, &projected_plan)
            })
            .transpose()?;

        // All of the group by expressions
        let before = planner_context.outer_aggregates.len();
        let group_by_exprs = if let GroupByExpr::Expressions(exprs, _) = select.group_by {
            exprs
                .into_iter()
                .map(|e| {
                    let position = self.group_position(&e, select_exprs.len())?;
                    let place = sqlparser::ast::Spanned::span(&e);
                    let written = position
                        .and_then(|n| match written_items.get(n - 1) {
                            Some(SelectItem::UnnamedExpr(item))
                            | Some(SelectItem::ExprWithAlias { expr: item, .. }) => {
                                Some(item.clone())
                            }
                            _ => None,
                        })
                        .unwrap_or_else(|| e.clone());
                    let group_by_expr = match self.group_output(
                        &e,
                        &select_exprs,
                        base_plan.schema(),
                    )? {
                        Some(output) => output,
                        None => self.sql_expr_to_logical_expr(
                            e,
                            &combined_schema,
                            planner_context,
                        )?,
                    };

                    // Aliases from the projection can conflict with same-named expressions in the input
                    let mut alias_map = alias_map.clone();
                    for f in base_plan.schema().fields() {
                        alias_map.remove(f.name());
                    }
                    let group_by_expr =
                        resolve_aliases_to_exprs(group_by_expr, &alias_map)?;
                    // strata: positions in ROLLUP, CUBE and GROUPING SETS too, as
                    // Postgres reads them (group_position refused those not in the list).
                    let positions = |exprs: Vec<Expr>| {
                        (exprs.into_iter())
                            .map(|e| resolve_positions_to_exprs(e, &select_exprs))
                            .collect::<Result<Vec<_>>>()
                    };
                    let group_by_expr = match group_by_expr {
                        Expr::GroupingSet(GroupingSet::Rollup(exprs)) => {
                            Expr::GroupingSet(GroupingSet::Rollup(positions(exprs)?))
                        }
                        Expr::GroupingSet(GroupingSet::Cube(exprs)) => {
                            Expr::GroupingSet(GroupingSet::Cube(positions(exprs)?))
                        }
                        Expr::GroupingSet(GroupingSet::GroupingSets(lists)) => {
                            Expr::GroupingSet(GroupingSet::GroupingSets(
                                (lists.into_iter())
                                    .map(positions)
                                    .collect::<Result<Vec<_>>>()?,
                            ))
                        }
                        e => resolve_positions_to_exprs(e, &select_exprs)?,
                    };
                    // strata: a position's column where the position is written, which
                    // Postgres points at (pgtypes.rs's refusals of json read its span).
                    let group_by_expr = match group_by_expr {
                        Expr::Column(mut column)
                            if position.is_some() && self.options.collect_spans =>
                        {
                            *column.spans_mut() = Spans::new();
                            if let Some(span) = Span::try_from_sqlparser_span(place) {
                                column.spans_mut().add_span(span);
                            }
                            Expr::Column(column)
                        }
                        e => e,
                    };
                    self.no_calls(&group_by_expr, &written, "GROUP BY")?;
                    let group_by_expr = normalize_col(group_by_expr, &projected_plan)?;
                    self.validate_schema_satisfies_exprs(
                        base_plan.schema(),
                        std::slice::from_ref(&group_by_expr),
                    )?;
                    Ok(group_by_expr)
                })
                .collect::<Result<Vec<Expr>>>()?
        } else {
            // 'group by all' groups wrt. all select expressions except 'AggregateFunction's.
            // Filter and collect non-aggregate select expressions.
            select_exprs
                .iter()
                .filter(|select_expr| {
                    find_aggregate_exprs(std::iter::once(*select_expr)).is_empty()
                })
                .cloned()
                .collect()
        };

        self.no_outer_aggregates(depth, before, "GROUP BY", planner_context)?;

        // Optionally the QUALIFY expression.
        let qualify_expr_opt = select
            .qualify
            .map::<Result<Expr>, _>(|qualify_expr| {
                let qualify_expr = self.sql_expr_to_logical_expr(
                    qualify_expr,
                    &combined_schema,
                    planner_context,
                )?;
                // This step "dereferences" any aliases in the QUALIFY clause.
                //
                // This is how we support queries with QUALIFY expressions that
                // refer to aliased columns.
                //
                // For example:
                //
                //   select row_number() over (PARTITION BY id) as rk from users qualify rk > 1;
                //
                // are rewritten as, respectively:
                //
                //   select row_number() over (PARTITION BY id) as rk from users qualify row_number() over (PARTITION BY id) > 1;
                //
                let qualify_expr = resolve_aliases_to_exprs(qualify_expr, &alias_map)?;
                normalize_col(qualify_expr, &projected_plan)
            })
            .transpose()?;

        // The outer expressions we will search through for aggregates.
        // First, find aggregates in SELECT, HAVING, and QUALIFY
        let select_having_qualify_aggrs = find_aggregate_exprs(
            select_exprs
                .iter()
                .chain(having_expr_opt.iter())
                .chain(qualify_expr_opt.iter()),
        );

        // Find aggregates in ORDER BY
        let order_by_aggrs = find_aggregate_exprs(order_by_rex.iter().map(|s| &s.expr));

        // Combine: all aggregates from SELECT/HAVING/QUALIFY, plus ORDER BY aggregates
        // that aren't already in SELECT/HAVING/QUALIFY
        let mut aggr_exprs = select_having_qualify_aggrs;
        for order_by_aggr in order_by_aggrs {
            if !aggr_exprs.iter().any(|e| e == &order_by_aggr) {
                aggr_exprs.push(order_by_aggr);
            }
        }
        // strata: the aggregates of this query's columns its subqueries hold, this query's.
        let outer_aggregates = planner_context.take_outer_aggregates(depth);
        aggr_exprs.extend(outer_aggregates.into_iter().map(|(e, _)| e));

        // Process group by, aggregation or having
        let AggregatePlanResult {
            plan,
            select_exprs: mut select_exprs_post_aggr,
            having_expr: having_expr_post_aggr,
            qualify_expr: qualify_expr_post_aggr,
            order_by_exprs: mut order_by_rex,
        } = if !group_by_exprs.is_empty() || !aggr_exprs.is_empty() {
            self.aggregate(
                &base_plan,
                &select_exprs,
                having_expr_opt.as_ref(),
                qualify_expr_opt.as_ref(),
                &order_by_rex,
                &group_by_exprs,
                &aggr_exprs,
            )?
        } else {
            match having_expr_opt {
                Some(having_expr) => {
                    return plan_err!(
                        "HAVING clause references: {having_expr} must appear in the GROUP BY clause or be used in an aggregate function"
                    );
                }
                None => AggregatePlanResult {
                    plan: base_plan.clone(),
                    select_exprs: select_exprs.clone(),
                    having_expr: having_expr_opt,
                    qualify_expr: qualify_expr_opt,
                    order_by_exprs: order_by_rex,
                },
            }
        };

        let plan = if let Some(having_expr_post_aggr) = having_expr_post_aggr {
            LogicalPlanBuilder::from(plan)
                .having(having_expr_post_aggr)?
                .build()?
        } else {
            plan
        };

        // All of the window expressions (deduplicated and rewritten to reference aggregates as
        // columns from input). Window functions may be sourced from the SELECT list, QUALIFY
        // expression, or ORDER BY.
        let window_func_exprs = find_window_exprs(
            select_exprs_post_aggr
                .iter()
                .chain(qualify_expr_post_aggr.iter())
                .chain(order_by_rex.iter().map(|s| &s.expr)),
        );

        // Process window functions after aggregation as they can reference
        // aggregate functions in their body
        let plan = if window_func_exprs.is_empty() {
            plan
        } else {
            let plan = LogicalPlanBuilder::window_plan(plan, window_func_exprs.clone())?;

            // Re-write the projection
            select_exprs_post_aggr = select_exprs_post_aggr
                .iter()
                .map(|expr| rebase_expr(expr, &window_func_exprs, &plan))
                .collect::<Result<Vec<Expr>>>()?;

            order_by_rex = order_by_rex
                .into_iter()
                .map(|sort_expr| {
                    Ok(sort_expr.with_expr(rebase_expr(
                        &sort_expr.expr,
                        &window_func_exprs,
                        &plan,
                    )?))
                })
                .collect::<Result<Vec<_>>>()?;

            plan
        };

        // Process QUALIFY clause after window functions
        // QUALIFY filters the results of window functions, similar to how HAVING filters aggregates
        let plan = if let Some(qualify_expr) = qualify_expr_post_aggr {
            // Validate that QUALIFY is used with window functions in SELECT or QUALIFY
            let qualify_window_func_exprs = find_window_exprs(
                select_exprs_post_aggr
                    .iter()
                    .chain(std::iter::once(&qualify_expr)),
            );
            if qualify_window_func_exprs.is_empty() {
                return plan_err!(
                    "QUALIFY clause requires window functions in the SELECT list or QUALIFY clause"
                );
            }

            // now attempt to resolve columns and replace with fully-qualified columns
            let windows_projection_exprs = window_func_exprs
                .iter()
                .map(|expr| resolve_columns(expr, &plan))
                .collect::<Result<Vec<Expr>>>()?;

            // Rewrite the qualify expression to reference columns from the window plan
            let qualify_expr_post_window =
                rebase_expr(&qualify_expr, &windows_projection_exprs, &plan)?;

            // Validate that the qualify expression can be resolved from the window plan schema
            self.validate_schema_satisfies_exprs(
                plan.schema(),
                std::slice::from_ref(&qualify_expr_post_window),
            )?;

            LogicalPlanBuilder::from(plan)
                .filter(qualify_expr_post_window)?
                .build()?
        } else {
            plan
        };

        // Try processing unnest expression or do the final projection
        let plan = cast_marks(self.try_process_unnest(plan, select_exprs_post_aggr)?)?;

        // strata: where Postgres refuses DISTINCT ON keys an ORDER BY does not start with (42P10).
        let distinct_on_place = match &select.distinct {
            Some(Distinct::On(on)) => on.first().map(distinct_on_site),
            _ => None,
        };
        // Process distinct clause
        let plan = match select.distinct {
            None => Ok(plan),
            Some(Distinct::All) => Ok(plan),
            Some(Distinct::Distinct) => {
                LogicalPlanBuilder::from(plan).distinct()?.build()
            }
            Some(Distinct::On(on_expr)) => {
                if !aggr_exprs.is_empty()
                    || !group_by_exprs.is_empty()
                    || !window_func_exprs.is_empty()
                {
                    return not_impl_err!(
                        "DISTINCT ON expressions with GROUP BY, aggregation or window functions are not supported "
                    );
                }

                let on_expr = on_expr
                    .into_iter()
                    .map(|e| {
                        self.distinct_on_item(
                            e,
                            &select_exprs,
                            &base_plan,
                            planner_context,
                        )
                    })
                    .collect::<Result<Vec<_>>>()?;

                // Build the final plan
                LogicalPlanBuilder::from(base_plan)
                    .distinct_on(on_expr, select_exprs, None)?
                    .build()
            }
        }?;

        // DISTRIBUTE BY
        let plan = if !select.distribute_by.is_empty() {
            let x = select
                .distribute_by
                .iter()
                .map(|e| {
                    self.sql_expr_to_logical_expr(
                        e.clone(),
                        &combined_schema,
                        planner_context,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            LogicalPlanBuilder::from(plan)
                .repartition(Partitioning::DistributeBy(x))?
                .build()?
        } else {
            plan
        };

        let order_by_rex = self.distinct_order(&plan, order_by_rex, &order_places)?;
        match self.order_by(plan, order_by_rex) {
            Err(e) if e.message().contains("DISTINCT ON expressions must match") => {
                match distinct_on_place {
                    Some((place, before)) => {
                        self.sort_group_refusal("distinct on", "", 0, place, &before)
                    }
                    None => Err(e),
                }
            }
            planned => planned,
        }
    }

    /// strata: the ORDER BY of a SELECT DISTINCT `plan` as Postgres's findTargetlistEntrySQL99
    /// reads it: an item equal to a select item sorts by that output column (`SELECT DISTINCT
    /// a + 1 … ORDER BY a + 1`), and one reading what the select list lacks is 42P10 at the item
    /// (`places`). DataFusion would refuse both, naming the columns.
    fn distinct_order(
        &self,
        plan: &LogicalPlan,
        order_by: Vec<SortExpr>,
        places: &[sqlparser::tokenizer::Span],
    ) -> Result<Vec<SortExpr>> {
        let LogicalPlan::Distinct(datafusion_expr::Distinct::All(input)) = plan else {
            return Ok(order_by);
        };
        let items = input.expressions();
        let order_by: Vec<SortExpr> = (order_by.into_iter())
            .map(|s| {
                let found = (items.iter())
                    .position(|e| e.clone().unalias_nested().data == s.expr);
                match found {
                    Some(i) => {
                        let column = Column::from(input.schema().qualified_field(i));
                        s.with_expr(Expr::Column(column))
                    }
                    None => s,
                }
            })
            .collect();
        let lacking = (order_by.iter()).position(|s| {
            (s.expr.column_refs().iter()).any(|c| !plan.schema().has_column(c))
        });
        match lacking.and_then(|i| places.get(i)) {
            Some(place) => self.sort_group_refusal("distinct", "ORDER BY", 0, *place, ""),
            None => Ok(order_by),
        }
    }

    /// Try converting Expr(Unnest(Expr)) to Projection/Unnest/Projection
    pub(super) fn try_process_unnest(
        &self,
        input: LogicalPlan,
        select_exprs: Vec<Expr>,
    ) -> Result<LogicalPlan> {
        // Try process group by unnest
        let input = self.try_process_aggregate_unnest(input)?;

        let mut intermediate_plan = input;
        let mut intermediate_select_exprs = select_exprs;
        // Fast path: If there is are no unnests in the select_exprs, wrap the plan in a projection
        if !intermediate_select_exprs
            .iter()
            .any(has_unnest_expr_recursively)
        {
            return LogicalPlanBuilder::from(intermediate_plan)
                .project(intermediate_select_exprs)?
                .build();
        }

        // Each expr in select_exprs can contains multiple unnest stage
        // The transformation happen bottom up, one at a time for each iteration
        // Only exhaust the loop if no more unnest transformation is found
        for i in 0.. {
            let mut unnest_columns = IndexMap::new();
            // from which column used for projection, before the unnest happen
            // including non unnest column and unnest column
            let mut inner_projection_exprs = vec![];

            // expr returned here maybe different from the originals in inner_projection_exprs
            // for example:
            // - unnest(struct_col) will be transformed into struct_col.field1, struct_col.field2
            // - unnest(array_col) will be transformed into array_col.element
            // - unnest(array_col) + 1 will be transformed into array_col.element +1
            let mut outer_projection_exprs = vec![];
            for expr in &intermediate_select_exprs {
                let mut rewritten_exprs = rewrite_recursive_unnest_bottom_up(
                    &intermediate_plan,
                    &mut unnest_columns,
                    &mut inner_projection_exprs,
                    expr,
                )?;

                if let Some(columns) =
                    self.get_struct_unnest_columns(&intermediate_plan, expr)?
                {
                    rewritten_exprs = rewritten_exprs
                        .into_iter()
                        .zip(columns)
                        .map(|(expr, column)| expr.alias(column.flat_name()))
                        .collect();
                }

                outer_projection_exprs.extend(rewritten_exprs);
            }

            // No more unnest is possible
            if unnest_columns.is_empty() {
                // The original expr does not contain any unnest
                if i == 0 {
                    return LogicalPlanBuilder::from(intermediate_plan)
                        .project(intermediate_select_exprs)?
                        .build();
                }
                break;
            } else {
                // Set preserve_nulls to false to ensure compatibility with DuckDB and PostgreSQL
                let mut unnest_options = UnnestOptions::new().with_preserve_nulls(false);
                let mut unnest_col_vec = vec![];

                for (col, maybe_list_unnest) in unnest_columns.into_iter() {
                    if let Some(list_unnest) = maybe_list_unnest {
                        unnest_options = list_unnest.into_iter().fold(
                            unnest_options,
                            |options, unnest_list| {
                                options.with_recursions(RecursionUnnestOption {
                                    input_column: col.clone(),
                                    output_column: unnest_list.output_column,
                                    depth: unnest_list.depth,
                                })
                            },
                        );
                    }
                    unnest_col_vec.push(col);
                }
                let mut plan = LogicalPlanBuilder::from(intermediate_plan)
                    .project(inner_projection_exprs)?
                    .unnest_columns_with_options(unnest_col_vec, unnest_options)?
                    .build()?;
                // strata: a numeric[]'s elements are numerics.
                if let LogicalPlan::Unnest(unnest) = &mut plan {
                    crate::utils::mark_unnested(unnest)?;
                }
                intermediate_plan = plan;
                intermediate_select_exprs = outer_projection_exprs;
            }
        }

        LogicalPlanBuilder::from(intermediate_plan)
            .project(intermediate_select_exprs)?
            .build()
    }

    fn get_struct_unnest_columns(
        &self,
        input: &LogicalPlan,
        expr: &Expr,
    ) -> Result<Option<Vec<Column>>> {
        let unnest_expr = match expr {
            Expr::Unnest(unnest_expr) => Some(unnest_expr),
            Expr::Alias(alias) => match alias.expr.as_ref() {
                Expr::Unnest(unnest_expr) => Some(unnest_expr),
                _ => None,
            },
            _ => None,
        };

        let Some(unnest_expr) = unnest_expr else {
            return Ok(None);
        };

        let field = unnest_expr.expr.to_field(input.schema())?.1;
        let DataType::Struct(inner_fields) = field.data_type() else {
            return Ok(None);
        };

        Ok(Some(get_struct_unnested_columns(
            &unnest_expr.expr.schema_name().to_string(),
            inner_fields,
        )))
    }

    fn try_process_aggregate_unnest(&self, input: LogicalPlan) -> Result<LogicalPlan> {
        match input {
            // Fast path if there are no unnest in group by
            LogicalPlan::Aggregate(ref agg)
                if !&agg.group_expr.iter().any(has_unnest_expr_recursively) =>
            {
                Ok(input)
            }
            LogicalPlan::Aggregate(agg) => {
                let agg_expr = agg.aggr_expr.clone();
                let (new_input, new_group_by_exprs) =
                    self.try_process_group_by_unnest(agg)?;
                let options = LogicalPlanBuilderOptions::new()
                    .with_add_implicit_group_by_exprs(true);
                LogicalPlanBuilder::from(new_input)
                    .with_options(options)
                    .aggregate(new_group_by_exprs, agg_expr)?
                    .build()
            }
            LogicalPlan::Filter(mut filter) => {
                filter.input =
                    Arc::new(self.try_process_aggregate_unnest(Arc::unwrap_or_clone(
                        filter.input,
                    ))?);
                Ok(LogicalPlan::Filter(filter))
            }
            _ => Ok(input),
        }
    }

    /// Try converting Unnest(Expr) of group by to Unnest/Projection.
    /// Return the new input and group_by_exprs of Aggregate.
    /// Select exprs can be different from agg exprs, for example:
    fn try_process_group_by_unnest(
        &self,
        agg: Aggregate,
    ) -> Result<(LogicalPlan, Vec<Expr>)> {
        let mut aggr_expr_using_columns: Option<HashSet<Expr>> = None;

        let Aggregate {
            input,
            group_expr,
            aggr_expr,
            ..
        } = agg;

        // Process unnest of group_by_exprs, and input of agg will be rewritten
        // for example:
        //
        // ```
        // Aggregate: groupBy=[[UNNEST(Column(Column { relation: Some(Bare { table: "tab" }), name: "array_col" }))]], aggr=[[]]
        //   TableScan: tab
        // ```
        //
        // will be transformed into
        //
        // ```
        // Aggregate: groupBy=[[unnest(tab.array_col)]], aggr=[[]]
        //   Unnest: lists[unnest(tab.array_col)] structs[]
        //     Projection: tab.array_col AS unnest(tab.array_col)
        //       TableScan: tab
        // ```
        let mut intermediate_plan = Arc::unwrap_or_clone(input);
        let mut intermediate_select_exprs = group_expr;

        loop {
            let mut unnest_columns = IndexMap::new();
            let mut inner_projection_exprs = vec![];

            let outer_projection_exprs = rewrite_recursive_unnests_bottom_up(
                &intermediate_plan,
                &mut unnest_columns,
                &mut inner_projection_exprs,
                &intermediate_select_exprs,
            )?;

            if unnest_columns.is_empty() {
                break;
            } else {
                let mut unnest_options = UnnestOptions::new().with_preserve_nulls(false);

                #[allow(clippy::allow_attributes, clippy::mutable_key_type)]
                // Expr contains Arc with interior mutability but is intentionally used as hash key
                let mut projection_exprs = match &aggr_expr_using_columns {
                    Some(exprs) => (*exprs).clone(),
                    None => {
                        #[allow(clippy::allow_attributes, clippy::mutable_key_type)]
                        let mut columns = HashSet::new();
                        for expr in &aggr_expr {
                            expr.apply(|expr| {
                                if let Expr::Column(c) = expr {
                                    columns.insert(Expr::Column(c.clone()));
                                }
                                Ok(TreeNodeRecursion::Continue)
                            })
                            // As the closure always returns Ok, this "can't" error
                            .expect("Unexpected error");
                        }
                        aggr_expr_using_columns = Some(columns.clone());
                        columns
                    }
                };
                projection_exprs.extend(inner_projection_exprs);

                let mut unnest_col_vec = vec![];

                for (col, maybe_list_unnest) in unnest_columns.into_iter() {
                    if let Some(list_unnest) = maybe_list_unnest {
                        unnest_options = list_unnest.into_iter().fold(
                            unnest_options,
                            |options, unnest_list| {
                                options.with_recursions(RecursionUnnestOption {
                                    input_column: col.clone(),
                                    output_column: unnest_list.output_column,
                                    depth: unnest_list.depth,
                                })
                            },
                        );
                    }
                    unnest_col_vec.push(col);
                }

                intermediate_plan = LogicalPlanBuilder::from(intermediate_plan)
                    .project(projection_exprs)?
                    .unnest_columns_with_options(unnest_col_vec, unnest_options)?
                    .build()?;

                intermediate_select_exprs = outer_projection_exprs;
            }
        }

        Ok((intermediate_plan, intermediate_select_exprs))
    }

    /// strata: `expr`, a WHERE, HAVING or JOIN/ON condition, an operand of AND, OR or IS TRUE
    /// (`clause`), as `strata_condition(expr, clause, line, column)` where it is not a boolean:
    /// strata reads an unknown literal as a boolean (`WHERE 'true'`) and refuses another type in
    /// Postgres's words, pointing at the condition (resolution.rs). Its type is asked for here,
    /// so that the refusal is as soon as Postgres's, before the clauses planned after it.
    /// DataFusion would refuse both in its own words.
    pub(crate) fn condition(
        &self,
        expr: Expr,
        schema: &DFSchema,
        clause: &str,
        span: sqlparser::tokenizer::Span,
    ) -> Result<Expr> {
        // A parameter no context typed is the condition's boolean, as Postgres's
        // coerce_to_boolean makes an unknown one.
        let expr = match expr {
            Expr::Placeholder(datafusion_expr::expr::Placeholder { id, field: None }) => {
                Expr::Placeholder(datafusion_expr::expr::Placeholder {
                    id,
                    field: Some(Arc::new(arrow::datatypes::Field::new(
                        "",
                        DataType::Boolean,
                        true,
                    ))),
                })
            }
            expr => expr,
        };
        let boolean = !matches!(expr.get_type(schema),
            Ok(ty) if !matches!(ty, DataType::Boolean | DataType::Null));
        let function = self.context_provider.get_function_meta("strata_condition");
        Ok(match function {
            Some(function) if !boolean => {
                let condition =
                    Expr::ScalarFunction(datafusion_expr::expr::ScalarFunction::new_udf(
                        function,
                        vec![
                            expr,
                            datafusion_expr::lit(clause),
                            datafusion_expr::lit(span.start.line as i64),
                            datafusion_expr::lit(span.start.column as i64),
                        ],
                    ));
                condition.get_type(schema)?;
                condition
            }
            _ => expr,
        })
    }

    pub(crate) fn plan_selection(
        &self,
        selection: Option<SQLExpr>,
        plan: LogicalPlan,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        match selection {
            Some(predicate_expr) => {
                let fallback_schemas = plan.fallback_normalize_schemas();

                let span = sqlparser::ast::Spanned::span(&predicate_expr);
                // strata: Postgres's refusal (0A000) at the set-returning call, which names.rs
                // made an unnest (its span the call's), where DataFusion fails coercing it.
                let unnest = visit_expressions(&predicate_expr, |e| match e {
                    SQLExpr::Function(f)
                        if f.name.0.len() == 1
                            && f.name.0[0].as_ident().is_some_and(|n| {
                                n.value.eq_ignore_ascii_case("unnest")
                            }) =>
                    {
                        ControlFlow::Break(sqlparser::ast::Spanned::span(f))
                    }
                    _ => ControlFlow::Continue(()),
                });
                if let ControlFlow::Break(at) = unnest {
                    return plan_err!(
                        "set-returning functions are not allowed in WHERE";
                        diagnostic=Diagnostic::new_error(
                            "set-returning function",
                            Span::try_from_sqlparser_span(at),
                        )
                    );
                }
                let depth = planner_context.outer_queries_schemas().len();
                let before = planner_context.outer_aggregates.len();
                let written = predicate_expr.clone();
                let filter_expr =
                    self.sql_to_expr(predicate_expr, plan.schema(), planner_context)?;
                self.no_outer_aggregates(depth, before, "WHERE", planner_context)?;
                // strata: aggregates and window functions as Postgres refuses them, at the call.
                self.no_calls(&filter_expr, &written, "WHERE")?;
                let filter_expr =
                    self.condition(filter_expr, plan.schema(), "WHERE", span)?;

                let mut using_columns = HashSet::new();
                expr_to_columns(&filter_expr, &mut using_columns)?;
                let mut schema_stack: Vec<Vec<&DFSchema>> =
                    vec![vec![plan.schema()], fallback_schemas];
                for sc in planner_context.outer_schemas_iter() {
                    schema_stack.push(vec![sc.as_ref()]);
                }

                let filter_expr = normalize_col_with_schemas_and_ambiguity_check(
                    filter_expr,
                    schema_stack
                        .iter()
                        .map(|sc| sc.as_slice())
                        .collect::<Vec<&[&DFSchema]>>()
                        .as_slice(),
                    &[using_columns],
                )?;

                Ok(LogicalPlan::Filter(Filter::try_new(
                    filter_expr,
                    Arc::new(plan),
                )?))
            }
            None => Ok(plan),
        }
    }

    pub(crate) fn plan_from_tables(
        &self,
        mut from: Vec<TableWithJoins>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        match from.len() {
            0 => Ok(LogicalPlanBuilder::empty(true).build()?),
            1 => {
                let input = from.remove(0);
                self.plan_table_with_joins(input, planner_context)
            }
            _ => {
                let mut from = from.into_iter();

                let mut left = LogicalPlanBuilder::from({
                    let input = from.next().unwrap();
                    self.plan_table_with_joins(input, planner_context)?
                });
                let old_outer_from_schema = {
                    let left_schema = Some(Arc::clone(left.schema()));
                    planner_context.set_outer_from_schema(left_schema)
                };
                for input in from {
                    // Join `input` with the current result (`left`).
                    let right = self.plan_table_with_joins(input, planner_context)?;
                    left = left.cross_join(right)?;
                    // Update the outer FROM schema.
                    let left_schema = Some(Arc::clone(left.schema()));
                    planner_context.set_outer_from_schema(left_schema);
                }
                planner_context.set_outer_from_schema(old_outer_from_schema);
                left.build()
            }
        }
    }

    /// Returns the `Expr`'s corresponding to a SQL query's SELECT expressions.
    /// strata: a DISTINCT ON item as Postgres's findTargetlistEntrySQL92 reads it: a bare name
    /// an output column's, its alias or its column's (`DISTINCT ON (t) upper(t) AS t` is by
    /// the upper), of two different expressions refused (42702); an integer constant one of
    /// the select list's items (sort_group_position); anything else an expression of the FROM's
    /// columns (findTargetlistEntrySQL99), as are its subqueries' outer references, the columns
    /// the select list leaves out too.
    fn distinct_on_item(
        &self,
        e: SQLExpr,
        select_exprs: &[Expr],
        input: &LogicalPlan,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let mut bare = &e;
        while let SQLExpr::Nested(inner) = bare {
            bare = inner;
        }
        if let SQLExpr::Identifier(id) = bare {
            let name = self.ident_normalizer.normalize(id.clone());
            let named: Vec<&Expr> = (select_exprs.iter())
                .filter_map(|s| match s {
                    Expr::Alias(a)
                        if a.name.split('\u{1}').next() == Some(name.as_str()) =>
                    {
                        Some(a.expr.as_ref())
                    }
                    Expr::Column(c) if c.name == name => Some(s),
                    _ => None,
                })
                .collect();
            if let Some(first) = named.first() {
                if named.iter().any(|other| other != first) {
                    let clause = format!("DISTINCT ON \"{name}\"");
                    return self.sort_group_refusal("ambiguous", &clause, 0, id.span, "");
                }
                return Ok((*first).clone());
            }
        }
        if let Some(n) =
            self.sort_group_position(&e, "DISTINCT ON", select_exprs.len())?
        {
            return Ok(select_exprs[n - 1].clone().unalias());
        }
        let planned =
            self.sql_expr_to_logical_expr(e, input.schema(), planner_context)?;
        // Placed at the column, as the select list's are (normalizing it later is not).
        self.validate_schema_satisfies_exprs(
            input.schema(),
            std::slice::from_ref(&planned),
        )?;
        Ok(planned)
    }

    /// strata: a GROUP BY item that is a bare name of no FROM column but of more than one output
    /// column, as Postgres's findTargetlistEntrySQL92 reads it (in GROUP BY a FROM column first):
    /// their expression where they are of one, refused (42702) where of two. None otherwise:
    /// DataFusion's alias resolution, which the names' marks (names.rs) leave unable to tell
    /// two columns of one expression from two of two.
    fn group_output(
        &self,
        e: &SQLExpr,
        select_exprs: &[Expr],
        input: &DFSchema,
    ) -> Result<Option<Expr>> {
        let mut bare = e;
        while let SQLExpr::Nested(inner) = bare {
            bare = inner;
        }
        let SQLExpr::Identifier(id) = bare else {
            return Ok(None);
        };
        let name = self.ident_normalizer.normalize(id.clone());
        if input.fields().iter().any(|f| f.name() == &name) {
            return Ok(None);
        }
        let named: Vec<&Expr> = (select_exprs.iter())
            .filter_map(|s| match s {
                Expr::Alias(a) if a.name.split('\u{1}').next() == Some(name.as_str()) => {
                    Some(a.expr.as_ref())
                }
                _ => None,
            })
            .collect();
        match named.as_slice() {
            [] | [_] => Ok(None),
            [first, rest @ ..] if rest.iter().all(|other| other == first) => {
                Ok(Some((*first).clone()))
            }
            _ => {
                let clause = format!("GROUP BY \"{name}\"");
                self.sort_group_refusal("ambiguous", &clause, 0, id.span, "")
            }
        }
    }

    /// strata: the position a GROUP BY item names (sort_group_position); in ROLLUP, CUBE and
    /// GROUPING SETS each item's constants are refused as Postgres refuses them.
    fn group_position(&self, e: &SQLExpr, count: usize) -> Result<Option<usize>> {
        match e {
            SQLExpr::Rollup(sets) | SQLExpr::Cube(sets) | SQLExpr::GroupingSets(sets) => {
                for item in sets.iter().flatten() {
                    self.sort_group_position(item, "GROUP BY", count)?;
                }
                Ok(None)
            }
            _ => self.sort_group_position(e, "GROUP BY", count),
        }
    }

    /// strata: an aggregate whose arguments read only outer queries' columns is the nearest of
    /// those queries', as Postgres's agglevelsup makes it: `SELECT (SELECT max(o.a) FROM db) FROM da o`
    /// is one row, the max of da's, and `SELECT k, (SELECT count(o.k) FROM db) FROM da o` is
    /// 42803 for k. It is moved out (planned over the outer query's rows by its select_to_plan,
    /// named of its own) and read here as an outer reference to its column. DataFusion would
    /// aggregate it over the subquery's rows, once per outer row.
    pub(crate) fn outer_aggregate(
        &self,
        call: Expr,
        place: sqlparser::tokenizer::Span,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        if planner_context.outer_queries_schemas().is_empty() {
            return Ok(call);
        }
        if find_aggregate_exprs(std::iter::once(&call)).is_empty() {
            return Ok(call);
        }
        let (mut inner, mut outer_columns) = (false, vec![]);
        call.apply(|e| {
            match e {
                Expr::Column(_) => inner = true,
                Expr::OuterReferenceColumn(_, c) => outer_columns.push(c.clone()),
                _ => {}
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if inner || outer_columns.is_empty() {
            return Ok(call);
        }
        // The query it belongs to: the nearest one out whose columns it reads (the least
        // varlevelsup); the columns of queries further out stay outer references there.
        let schemas = planner_context.outer_queries_schemas();
        let level = |c: &Column| schemas.iter().rposition(|s| s.has_column(c));
        let Some(depth) = outer_columns.iter().filter_map(level).max() else {
            return Ok(call);
        };
        let outer = Arc::clone(&schemas[depth]);
        let moved = call
            .transform(|e| match e {
                Expr::OuterReferenceColumn(_, c) if level(&c) == Some(depth) => {
                    Ok(Transformed::yes(Expr::Column(c)))
                }
                e => Ok(Transformed::no(e)),
            })?
            .data;
        planner_context.outer_aggregates_named += 1;
        let name = format!("__strata_up{}", planner_context.outer_aggregates_named);
        let (_, field) = moved.to_field(&outer)?;
        let field = Arc::new(field.as_ref().clone().with_name(&name));
        (planner_context.outer_aggregates).push((depth, moved.alias(&name), place));
        Ok(Expr::OuterReferenceColumn(field, Column::from_name(name)))
    }

    /// strata: 42803 at the first outer aggregate of the query at `depth` its `clause` holds
    /// (those met since `before`), where Postgres allows none.
    fn no_outer_aggregates(
        &self,
        depth: usize,
        before: usize,
        clause: &str,
        planner_context: &PlannerContext,
    ) -> Result<()> {
        let met = planner_context.outer_aggregates[before..].iter();
        match met
            .filter(|(d, _, _)| *d == depth)
            .map(|(_, _, place)| *place)
            .next()
        {
            Some(place) => self.sort_group_refusal("aggregate", clause, 0, place, ""),
            None => Ok(()),
        }
    }

    /// strata: an item of `clause` holding an aggregate (42803) or else a window function
    /// (42P20), refused at the first such call `written` (a GROUP BY's select item a position
    /// names) has, as Postgres's checkTargetlistEntrySQL92 and check_agglevels_and_constraints
    /// do. DataFusion would group by the aggregate, or fail to run it in an UPDATE's SET.
    pub(crate) fn no_calls(
        &self,
        expr: &Expr,
        written: &SQLExpr,
        clause: &str,
    ) -> Result<()> {
        let aggregate = !find_aggregate_exprs(std::iter::once(expr)).is_empty();
        if !aggregate && find_window_exprs(std::iter::once(expr)).is_empty() {
            return Ok(());
        }
        let mut place = sqlparser::ast::Spanned::span(written);
        let _ = visit_expressions(written, |x| {
            let SQLExpr::Function(f) = x else {
                return ControlFlow::Continue(());
            };
            let name = (f.name.0.last())
                .and_then(|part| part.as_ident())
                .map(|ident| self.ident_normalizer.normalize(ident.clone()));
            let found = match aggregate {
                true => {
                    f.over.is_none()
                        && name.is_some_and(|name| {
                            self.context_provider.get_aggregate_meta(&name).is_some()
                        })
                }
                false => f.over.is_some(),
            };
            if !found {
                return ControlFlow::Continue(());
            }
            place = sqlparser::ast::Spanned::span(x);
            ControlFlow::Break(())
        });
        let kind = if aggregate { "aggregate" } else { "window" };
        self.sort_group_refusal(kind, clause, 0, place, "")
    }

    pub(crate) fn prepare_select_exprs(
        &self,
        plan: &LogicalPlan,
        projection: Vec<SelectItem>,
        empty_from: bool,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<SelectExpr>> {
        let mut prepared_select_exprs = vec![];
        let mut error_builder = DataFusionErrorBuilder::new();

        // strata: `*` reads a join USING's merged columns, not its tables' of their names
        // (relation/join.rs), which DataFusion's expansion reads one of instead.
        let hidden = crate::relation::join::using_hidden(plan);
        for expr in projection {
            // strata: `(x).*`, a record's fields as columns of their names.
            if let SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::Expr(record),
                _,
            ) = expr
            {
                match self.record_fields(record, plan, planner_context) {
                    Ok(fields) => prepared_select_exprs.extend(fields),
                    Err(err) => error_builder.add_error(err),
                }
                continue;
            }
            match self.sql_select_to_rex(expr, plan, empty_from, planner_context) {
                Ok(SelectExpr::Wildcard(options))
                    if !hidden.is_empty() && options == WildcardOptions::default() =>
                {
                    for (qualifier, field) in plan.schema().iter() {
                        let column = Column::from((qualifier, field));
                        if !hidden.contains(&column) {
                            prepared_select_exprs
                                .push(SelectExpr::Expression(Expr::Column(column)));
                        }
                    }
                }
                Ok(expr) => prepared_select_exprs.push(expr),
                Err(err) => error_builder.add_error(err),
            }
        }
        error_builder.error_or(prepared_select_exprs)
    }

    /// strata: the fields of `(record).*`, each `(record).field` named as the field; a value of
    /// no record type refused as Postgres refuses it.
    fn record_fields(
        &self,
        record: SQLExpr,
        plan: &LogicalPlan,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<SelectExpr>> {
        let record = self.sql_to_expr(record, plan.schema(), planner_context)?;
        let record = normalize_col_with_schemas_and_ambiguity_check(
            record,
            &[&[plan.schema()]],
            &plan.using_columns()?,
        )?;
        let (_, field) = record.to_field(plan.schema())?;
        let DataType::Struct(fields) = field.data_type() else {
            return plan_err!("type {} is not composite", field.data_type());
        };
        let Some(get_field) = self.context_provider.get_function_meta("get_field") else {
            return plan_err!("get_field is not registered");
        };
        Ok(fields
            .iter()
            .map(|f| {
                SelectExpr::Expression(
                    Expr::ScalarFunction(datafusion_expr::expr::ScalarFunction::new_udf(
                        Arc::clone(&get_field),
                        vec![record.clone(), datafusion_expr::lit(f.name().as_str())],
                    ))
                    .alias(f.name()),
                )
            })
            .collect())
    }

    /// Generate a relational expression from a select SQL expression
    fn sql_select_to_rex(
        &self,
        sql: SelectItem,
        plan: &LogicalPlan,
        empty_from: bool,
        planner_context: &mut PlannerContext,
    ) -> Result<SelectExpr> {
        match sql {
            SelectItem::UnnamedExpr(expr) => {
                let expr = self.sql_to_expr(expr, plan.schema(), planner_context)?;
                let col = normalize_col_with_schemas_and_ambiguity_check(
                    expr,
                    &[&[plan.schema()]],
                    &plan.using_columns()?,
                )?;

                Ok(SelectExpr::Expression(col))
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let select_expr =
                    self.sql_to_expr(expr, plan.schema(), planner_context)?;
                let col = normalize_col_with_schemas_and_ambiguity_check(
                    select_expr,
                    &[&[plan.schema()]],
                    &plan.using_columns()?,
                )?;
                let name = self.ident_normalizer.normalize(alias);
                // avoiding adding an alias if the column name is the same.
                let expr = match &col {
                    Expr::Column(column) if column.name.eq(&name) => col,
                    _ => col.alias(name),
                };

                Ok(SelectExpr::Expression(expr))
            }
            SelectItem::ExprWithAliases { .. } => {
                not_impl_err!("SELECT item with multiple aliases is not supported")
            }
            SelectItem::Wildcard(options) => {
                Self::check_wildcard_options(&options)?;
                if empty_from {
                    return plan_err!("SELECT * with no tables specified is not valid");
                }
                let planned_options = self.plan_wildcard_options(
                    plan,
                    empty_from,
                    planner_context,
                    options,
                )?;

                Ok(SelectExpr::Wildcard(planned_options))
            }
            SelectItem::QualifiedWildcard(object_name, options) => {
                Self::check_wildcard_options(&options)?;
                let object_name = match object_name {
                    SelectItemQualifiedWildcardKind::ObjectName(object_name) => {
                        object_name
                    }
                    SelectItemQualifiedWildcardKind::Expr(_) => {
                        return plan_err!(
                            "Qualified wildcard with expression not supported"
                        );
                    }
                };
                let qualifier = self.object_name_to_table_reference(object_name)?;
                let planned_options = self.plan_wildcard_options(
                    plan,
                    empty_from,
                    planner_context,
                    options,
                )?;

                Ok(SelectExpr::QualifiedWildcard(qualifier, planned_options))
            }
        }
    }

    fn check_wildcard_options(options: &WildcardAdditionalOptions) -> Result<()> {
        let WildcardAdditionalOptions {
            // opt_exclude is handled
            opt_exclude: _opt_exclude,
            opt_except: _opt_except,
            opt_rename,
            opt_replace: _opt_replace,
            opt_ilike: _opt_ilike,
            opt_alias,
            wildcard_token: _wildcard_token,
        } = options;

        if opt_rename.is_some() {
            not_impl_err!("wildcard * with RENAME not supported ")
        } else if opt_alias.is_some() {
            not_impl_err!("wildcard * with AS alias not supported")
        } else {
            Ok(())
        }
    }

    /// If there is a REPLACE statement in the projected expression in the form of
    /// "REPLACE (some_column_within_an_expr AS some_column)", we should plan the
    /// replace expressions first.
    fn plan_wildcard_options(
        &self,
        plan: &LogicalPlan,
        empty_from: bool,
        planner_context: &mut PlannerContext,
        options: WildcardAdditionalOptions,
    ) -> Result<WildcardOptions> {
        let planned_option = WildcardOptions {
            ilike: options.opt_ilike,
            exclude: options.opt_exclude,
            except: options.opt_except,
            replace: None,
            rename: options.opt_rename,
        };
        if let Some(replace) = options.opt_replace {
            let replace_expr = replace
                .items
                .iter()
                .map(|item| {
                    self.sql_select_to_rex(
                        SelectItem::UnnamedExpr(item.expr.clone()),
                        plan,
                        empty_from,
                        planner_context,
                    )
                })
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .filter_map(|expr| match expr {
                    SelectExpr::Expression(expr) => Some(expr),
                    _ => None,
                })
                .collect::<Vec<_>>();

            let planned_replace = PlannedReplaceSelectItem {
                items: replace.items.into_iter().map(|i| *i).collect(),
                planned_expressions: replace_expr,
            };
            Ok(planned_option.with_replace(planned_replace))
        } else {
            Ok(planned_option)
        }
    }

    /// Wrap a plan in a projection
    pub(crate) fn project(
        &self,
        input: LogicalPlan,
        expr: Vec<SelectExpr>,
        set_expr_left_schema: Option<DFSchemaRef>,
    ) -> Result<LogicalPlan> {
        // convert to Expr for validate_schema_satisfies_exprs
        let plain_exprs = expr
            .iter()
            .filter_map(|e| match e {
                SelectExpr::Expression(expr) => Some(expr.to_owned()),
                _ => None,
            })
            .collect::<Vec<_>>();
        self.validate_schema_satisfies_exprs(input.schema(), &plain_exprs)?;

        // When inside a set expression, pass the left-most schema so
        // that expressions get aliased to match, avoiding duplicate
        // name errors from expressions like `count(*), count(*)`.
        let builder = LogicalPlanBuilder::from(input);
        if let Some(left_schema) = set_expr_left_schema {
            builder
                .project_with_validation_and_schema(expr, &left_schema)?
                .build()
        } else {
            builder.project(expr)?.build()
        }
    }

    /// Create an aggregate plan.
    ///
    /// An aggregate plan consists of grouping expressions, aggregate expressions, an
    /// optional HAVING expression (which is a filter on the output of the aggregate),
    /// and an optional QUALIFY clause which may reference aggregates.
    ///
    /// # Arguments
    ///
    /// * `input`           - The input plan that will be aggregated. The grouping, aggregate, and
    ///   "having" expressions must all be resolvable from this plan.
    /// * `select_exprs`    - The projection expressions from the SELECT clause.
    /// * `having_expr_opt` - Optional HAVING clause.
    /// * `qualify_expr_opt` - Optional QUALIFY clause.
    /// * `group_by_exprs`  - Grouping expressions from the GROUP BY clause. These can be column
    ///   references or more complex expressions.
    /// * `aggr_exprs`      - Aggregate expressions, such as `SUM(a)` or `COUNT(1)`.
    ///
    /// # Return
    ///
    /// The return value is a quadruplet of the following items:
    ///
    /// * `plan`                   - A [LogicalPlan::Aggregate] plan for the newly created aggregate.
    /// * `select_exprs_post_aggr` - The projection expressions rewritten to reference columns from
    ///   the aggregate
    /// * `having_expr_post_aggr`  - The "having" expression rewritten to reference a column from
    ///   the aggregate
    /// * `qualify_expr_post_aggr`  - The "qualify" expression rewritten to reference a column from
    ///   the aggregate
    /// * `order_by_post_aggr`     - The ORDER BY expressions rewritten to reference columns from
    ///   the aggregate
    #[expect(clippy::too_many_arguments)]
    fn aggregate(
        &self,
        input: &LogicalPlan,
        select_exprs: &[Expr],
        having_expr_opt: Option<&Expr>,
        qualify_expr_opt: Option<&Expr>,
        order_by_exprs: &[SortExpr],
        group_by_exprs: &[Expr],
        aggr_exprs: &[Expr],
    ) -> Result<AggregatePlanResult> {
        // strata: aggregates of one name that differ, by a cast the name leaves out
        // (`sum(i), sum(i::int8)`), each a column of a name of its own, which clients do not
        // see: the columns are named after the statement (names.rs).
        let names: Vec<String> = aggr_exprs
            .iter()
            .map(|e| e.schema_name().to_string())
            .collect();
        let renamed: Vec<Option<String>> = (0..names.len())
            .map(|k| {
                names[..k]
                    .contains(&names[k])
                    .then(|| format!("{}#{k}", names[k]))
            })
            .collect();
        let named: Vec<Expr> = (aggr_exprs.iter().zip(&renamed))
            .map(|(e, name)| match name {
                Some(name) => e.clone().alias(name),
                None => e.clone(),
            })
            .collect();
        // create the aggregate plan
        let options =
            LogicalPlanBuilderOptions::new().with_add_implicit_group_by_exprs(true);
        let plan = LogicalPlanBuilder::from(input.clone())
            .with_options(options)
            .aggregate(group_by_exprs.to_vec(), named)?
            .build()?;
        let group_by_exprs = if let LogicalPlan::Aggregate(agg) = &plan {
            &agg.group_expr
        } else {
            unreachable!();
        };

        // in this next section of code we are re-writing the projection to refer to columns
        // output by the aggregate plan. For example, if the projection contains the expression
        // `SUM(a)` then we replace that with a reference to a column `SUM(a)` produced by
        // the aggregate plan.

        // combine the original grouping and aggregate expressions into one list (note that
        // we do not add the "having" expression since that is not part of the projection)
        let mut aggr_projection_exprs = vec![];
        for expr in group_by_exprs {
            match expr {
                Expr::GroupingSet(GroupingSet::Rollup(exprs)) => {
                    aggr_projection_exprs.extend_from_slice(exprs)
                }
                Expr::GroupingSet(GroupingSet::Cube(exprs)) => {
                    aggr_projection_exprs.extend_from_slice(exprs)
                }
                Expr::GroupingSet(GroupingSet::GroupingSets(lists_of_exprs)) => {
                    for exprs in lists_of_exprs {
                        aggr_projection_exprs.extend_from_slice(exprs)
                    }
                }
                _ => aggr_projection_exprs.push(expr.clone()),
            }
        }
        aggr_projection_exprs.extend_from_slice(aggr_exprs);

        // now attempt to resolve columns and replace with fully-qualified columns
        let aggr_projection_exprs = aggr_projection_exprs
            .iter()
            .map(|expr| resolve_columns(expr, input))
            .collect::<Result<Vec<Expr>>>()?;

        // next we replace any expressions that are not a column with a column referencing
        // an output column from the aggregate schema
        let mut column_exprs_post_aggr = aggr_projection_exprs
            .iter()
            .map(|expr| expr_as_column_expr(expr, input))
            .collect::<Result<Vec<Expr>>>()?;
        let groups = column_exprs_post_aggr.len() - aggr_exprs.len();
        for (k, name) in renamed.iter().enumerate() {
            if let Some(name) = name {
                column_exprs_post_aggr[groups + k] =
                    Expr::Column(Column::from_name(name));
            }
        }
        // strata: each expression as its column, the renamed ones too (rebase_expr names the
        // column after the expression).
        let rebase = |expr: &Expr| {
            expr.clone()
                .transform_down(|nested| {
                    match aggr_projection_exprs.iter().position(|b| *b == nested) {
                        Some(k) => {
                            Ok(Transformed::yes(column_exprs_post_aggr[k].clone()))
                        }
                        None => Ok(Transformed::no(nested)),
                    }
                })
                .data()
        };

        // next we re-write the projection
        let select_exprs_post_aggr = select_exprs
            .iter()
            .map(rebase)
            .collect::<Result<Vec<Expr>>>()?;

        // finally, we have some validation that the re-written projection can be resolved
        // from the aggregate output columns
        check_columns_satisfy_exprs(
            &column_exprs_post_aggr,
            &select_exprs_post_aggr,
            CheckColumnsSatisfyExprsPurpose::Aggregate(
                CheckColumnsMustReferenceAggregatePurpose::Projection,
            ),
        )?;

        // Rewrite the HAVING expression to use the columns produced by the
        // aggregation.
        let having_expr_post_aggr = if let Some(having_expr) = having_expr_opt {
            let having_expr_post_aggr = rebase(having_expr)?;

            check_columns_satisfy_exprs(
                &column_exprs_post_aggr,
                std::slice::from_ref(&having_expr_post_aggr),
                CheckColumnsSatisfyExprsPurpose::Aggregate(
                    CheckColumnsMustReferenceAggregatePurpose::Having,
                ),
            )?;

            Some(having_expr_post_aggr)
        } else {
            None
        };

        // Rewrite the QUALIFY expression to use the columns produced by the
        // aggregation.
        let qualify_expr_post_aggr = if let Some(qualify_expr) = qualify_expr_opt {
            let qualify_expr_post_aggr = rebase(qualify_expr)?;

            check_columns_satisfy_exprs(
                &column_exprs_post_aggr,
                std::slice::from_ref(&qualify_expr_post_aggr),
                CheckColumnsSatisfyExprsPurpose::Aggregate(
                    CheckColumnsMustReferenceAggregatePurpose::Qualify,
                ),
            )?;

            Some(qualify_expr_post_aggr)
        } else {
            None
        };

        // Rewrite the ORDER BY expressions to use the columns produced by the
        // aggregation. If an ORDER BY expression matches a SELECT expression
        // (ignoring aliases), use the SELECT's output column name to avoid
        // duplication when the SELECT expression has an alias.
        let order_by_post_aggr = order_by_exprs
            .iter()
            .map(|sort_expr| {
                let rewritten_expr = rebase(&sort_expr.expr)?;

                // Check if this ORDER BY expression matches any aliased SELECT expression
                // If so, use the SELECT's alias instead of the raw expression
                let final_expr = select_exprs_post_aggr
                    .iter()
                    .find_map(|select_expr| {
                        // Only consider aliased expressions
                        if let Expr::Alias(alias) = select_expr {
                            let rewritten_unaliased = match &rewritten_expr {
                                Expr::Alias(a) => a.expr.as_ref(),
                                other => other,
                            };
                            if alias.expr.as_ref() == rewritten_unaliased {
                                return Some(Expr::Column(Column::new_unqualified(
                                    alias.name.clone(),
                                )));
                            }
                        }
                        None
                    })
                    .unwrap_or(rewritten_expr);

                Ok(sort_expr.with_expr(final_expr))
            })
            .collect::<Result<Vec<SortExpr>>>()?;

        let all_valid_exprs: Vec<Expr> = column_exprs_post_aggr
            .iter()
            .cloned()
            .chain(select_exprs_post_aggr.iter().filter_map(|e| {
                if let Expr::Alias(alias) = e {
                    Some(Expr::Column(Column::new_unqualified(alias.name.clone())))
                } else {
                    None
                }
            }))
            .collect();

        let order_by_exprs_only: Vec<Expr> =
            order_by_post_aggr.iter().map(|s| s.expr.clone()).collect();
        check_columns_satisfy_exprs(
            &all_valid_exprs,
            &order_by_exprs_only,
            CheckColumnsSatisfyExprsPurpose::Aggregate(
                CheckColumnsMustReferenceAggregatePurpose::OrderBy,
            ),
        )?;

        Ok(AggregatePlanResult {
            plan,
            select_exprs: select_exprs_post_aggr,
            having_expr: having_expr_post_aggr,
            qualify_expr: qualify_expr_post_aggr,
            order_by_exprs: order_by_post_aggr,
        })
    }

    // If the projection is done over a named window, that window
    // name must be defined. Otherwise, it gives an error.
    fn match_window_definitions(
        &self,
        projection: &mut [SelectItem],
        named_windows: &[NamedWindowDefinition],
    ) -> Result<()> {
        let named_windows: Vec<(&NamedWindowDefinition, String)> = named_windows
            .iter()
            .map(|w| (w, self.ident_normalizer.normalize(w.0.clone())))
            .collect();
        for proj in projection.iter_mut() {
            if let SelectItem::ExprWithAlias { expr, alias: _ }
            | SelectItem::UnnamedExpr(expr) = proj
            {
                let mut err = None;
                let _ = visit_expressions_mut(expr, |expr| {
                    if let SQLExpr::Function(f) = expr
                        && let Some(WindowType::NamedWindow(ident)) = &f.over
                    {
                        let normalized_ident =
                            self.ident_normalizer.normalize(ident.clone());
                        for (
                            NamedWindowDefinition(_, window_expr),
                            normalized_window_ident,
                        ) in named_windows.iter()
                        {
                            if normalized_ident.eq(normalized_window_ident) {
                                f.over = Some(match window_expr {
                                    NamedWindowExpr::NamedWindow(ident) => {
                                        WindowType::NamedWindow(ident.clone())
                                    }
                                    NamedWindowExpr::WindowSpec(spec) => {
                                        WindowType::WindowSpec(spec.clone())
                                    }
                                })
                            }
                        }
                        // All named windows must be defined with a WindowSpec.
                        if let Some(WindowType::NamedWindow(ident)) = &f.over {
                            err = Some(plan_err!("The window {ident} is not defined!"));
                            return ControlFlow::Break(());
                        }
                    }
                    ControlFlow::Continue(())
                });
                if let Some(err) = err {
                    return err;
                }
            }
        }
        Ok(())
    }
}

// If there are any multiple-defined windows, we raise an error.
fn check_conflicting_windows(window_defs: &[NamedWindowDefinition]) -> Result<()> {
    for (i, window_def_i) in window_defs.iter().enumerate() {
        for window_def_j in window_defs.iter().skip(i + 1) {
            if window_def_i.0 == window_def_j.0 {
                return plan_err!(
                    "The window {} is defined multiple times!",
                    window_def_i.0
                );
            }
        }
    }
    Ok(())
}

/// Returns true if the expression recursively contains an `Expr::Unnest` expression
fn has_unnest_expr_recursively(expr: &Expr) -> bool {
    let mut has_unnest = false;
    let _ = expr.apply(|e| {
        if let Expr::Unnest(_) = e {
            has_unnest = true;
            Ok(TreeNodeRecursion::Stop)
        } else {
            Ok(TreeNodeRecursion::Continue)
        }
    });
    has_unnest
}

/// strata: where Postgres places a DISTINCT ON item (exprLocation), as a place and the token
/// back from it (sort_group_refusal) where sqlparser's span begins past the item: a subquery's
/// `(`, the outermost of those only around it (select_with_parens); EXISTS; CAST (a `::` is
/// its operand's); ARRAY; an operator's left operand.
fn distinct_on_site(e: &SQLExpr) -> (sqlparser::tokenizer::Span, String) {
    use sqlparser::ast::{CastKind, Spanned};
    let (mut inner, mut pairs) = (e, 0);
    while let SQLExpr::Nested(nested) = inner {
        (inner, pairs) = (nested, pairs + 1);
    }
    match inner {
        SQLExpr::Subquery(_) => (inner.span(), "(".repeat(pairs + 1)),
        SQLExpr::Exists { negated: false, .. } => (inner.span(), "exists".to_owned()),
        SQLExpr::BinaryOp { left, .. } => distinct_on_site(left),
        SQLExpr::Cast {
            kind: CastKind::Cast,
            ..
        } => (inner.span(), "cast".to_owned()),
        SQLExpr::Cast { expr, .. } => distinct_on_site(expr),
        SQLExpr::Array(a) if a.named => (inner.span(), "array".to_owned()),
        _ => (inner.span(), String::new()),
    }
}
