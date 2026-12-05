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

use crate::planner::{ContextProvider, PlannerContext, SqlToRel};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, NullEquality, Result, TableReference, internal_err, not_impl_err,
    plan_datafusion_err, plan_err,
};
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::{
    Expr, ExprSchemable, JoinConstraint as PlanJoinConstraint, JoinType, LogicalPlan,
    LogicalPlanBuilder, Projection,
};
use sqlparser::ast::{
    Join, JoinConstraint, JoinOperator, ObjectName, TableFactor, TableWithJoins,
};
use std::collections::HashSet;
use std::sync::Arc;

impl<S: ContextProvider> SqlToRel<'_, S> {
    pub(crate) fn plan_table_with_joins(
        &self,
        t: TableWithJoins,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let mut left = if is_lateral(&t.relation) {
            self.create_relation_subquery(t.relation, planner_context)?
        } else {
            self.create_relation(t.relation, planner_context)?
        };
        let old_outer_from_schema = planner_context.outer_from_schema();
        for join in t.joins {
            planner_context.extend_outer_from_schema(left.schema())?;
            left = self.parse_relation_join(left, join, planner_context)?;
        }
        planner_context.set_outer_from_schema(old_outer_from_schema);
        Ok(left)
    }

    pub(crate) fn parse_relation_join(
        &self,
        left: LogicalPlan,
        join: Join,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let right = if is_lateral_join(&join)? {
            self.create_relation_subquery(join.relation, planner_context)?
        } else {
            self.create_relation(join.relation, planner_context)?
        };
        match join.join_operator {
            JoinOperator::LeftOuter(constraint) | JoinOperator::Left(constraint) => {
                self.parse_join(left, right, constraint, JoinType::Left, planner_context)
            }
            JoinOperator::RightOuter(constraint) | JoinOperator::Right(constraint) => {
                self.parse_join(left, right, constraint, JoinType::Right, planner_context)
            }
            JoinOperator::Inner(constraint) | JoinOperator::Join(constraint) => {
                self.parse_join(left, right, constraint, JoinType::Inner, planner_context)
            }
            JoinOperator::LeftSemi(constraint) => self.parse_join(
                left,
                right,
                constraint,
                JoinType::LeftSemi,
                planner_context,
            ),
            JoinOperator::RightSemi(constraint) => self.parse_join(
                left,
                right,
                constraint,
                JoinType::RightSemi,
                planner_context,
            ),
            JoinOperator::LeftAnti(constraint) => self.parse_join(
                left,
                right,
                constraint,
                JoinType::LeftAnti,
                planner_context,
            ),
            JoinOperator::RightAnti(constraint) => self.parse_join(
                left,
                right,
                constraint,
                JoinType::RightAnti,
                planner_context,
            ),
            JoinOperator::FullOuter(constraint) => {
                self.parse_join(left, right, constraint, JoinType::Full, planner_context)
            }
            JoinOperator::CrossJoin(JoinConstraint::None) => {
                self.parse_cross_join(left, right)
            }
            other => not_impl_err!("Unsupported JOIN operator {other:?}"),
        }
    }

    fn parse_cross_join(
        &self,
        left: LogicalPlan,
        right: LogicalPlan,
    ) -> Result<LogicalPlan> {
        LogicalPlanBuilder::from(left).cross_join(right)?.build()
    }

    fn parse_join(
        &self,
        left: LogicalPlan,
        right: LogicalPlan,
        constraint: JoinConstraint,
        join_type: JoinType,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        match constraint {
            JoinConstraint::On(sql_expr) => {
                let join_schema = left.schema().join(right.schema())?;
                // parse ON expression
                let span = sqlparser::ast::Spanned::span(&sql_expr);
                let expr = self.sql_to_expr(sql_expr, &join_schema, planner_context)?;
                let expr = self.condition(expr, &join_schema, "JOIN/ON", span)?;
                LogicalPlanBuilder::from(left)
                    .join_on(right, join_type, Some(expr))?
                    .build()
            }
            JoinConstraint::Using(object_names) => {
                let keys = object_names
                    .into_iter()
                    .map(|object_name| {
                        let ObjectName(mut object_names) = object_name;
                        if object_names.len() != 1 {
                            not_impl_err!(
                                "Invalid identifier in USING clause. Expected single identifier, got {}", ObjectName(object_names)
                            )
                        } else {
                            let id = object_names.swap_remove(0);
                            id.as_ident()
                                .ok_or_else(|| {
                                    plan_datafusion_err!(
                                        "Expected identifier in USING clause"
                                    )
                                })
                                .map(|ident| self.ident_normalizer.normalize(ident.clone()))
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;

                self.merged_join(left, right, join_type, keys, planner_context)
            }
            JoinConstraint::Natural => {
                // strata: the names both sides' `*` read, in the left's order, as Postgres's
                // NATURAL has them.
                let names = |plan: &LogicalPlan| {
                    let hidden = using_hidden(plan);
                    let mut names: Vec<String> = vec![];
                    for (qualifier, field) in plan.schema().iter() {
                        if !hidden.contains(&Column::from((qualifier, field)))
                            && !names.contains(field.name())
                        {
                            names.push(field.name().clone());
                        }
                    }
                    names
                };
                let right_names: HashSet<String> = names(&right).into_iter().collect();
                let keys: Vec<String> = names(&left)
                    .into_iter()
                    .filter(|name| right_names.contains(name))
                    .collect();
                if keys.is_empty() {
                    self.parse_cross_join(left, right)
                } else {
                    self.merged_join(left, right, join_type, keys, planner_context)
                }
            }
            JoinConstraint::None => LogicalPlanBuilder::from(left)
                .join_on(right, join_type, [])?
                .build(),
        }
    }
}

impl<S: ContextProvider> SqlToRel<'_, S> {
    /// strata: a join USING `names` as Postgres's (transformFromClauseItem): each name a column
    /// of its own, the left's, the right's for RIGHT JOIN, COALESCE of both for FULL, of their
    /// common type, ahead of the left's and the right's columns. These keep the merged ones for
    /// qualified names (`ua.a`) and leave `*` (using_hidden), which reads the merged ones; an
    /// unqualified name reads the merged one (identifier.rs). DataFusion's join reads the left's
    /// for every join type, NULL where only the right has the row.
    fn merged_join(
        &self,
        left: LogicalPlan,
        right: LogicalPlan,
        join_type: JoinType,
        names: Vec<String>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        if !matches!(
            join_type,
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
        ) {
            let keys = names.into_iter().map(Column::from_name).collect();
            return LogicalPlanBuilder::from(left)
                .join_using(right, join_type, keys)?
                .build();
        }
        let mut keys: (Vec<Column>, Vec<Column>) = (vec![], vec![]);
        for (k, name) in names.iter().enumerate() {
            if names[..k].contains(name) {
                return plan_err!(
                    "column name \"{name}\" appears more than once in USING clause"
                );
            }
            keys.0.push(using_key(&left, name, "left")?);
            keys.1.push(using_key(&right, name, "right")?);
        }
        let LogicalPlan::Join(mut join) = LogicalPlanBuilder::from(left)
            .join_detailed(
                right,
                join_type,
                keys.clone(),
                None,
                NullEquality::NullEqualsNothing,
            )?
            .build()?
        else {
            return internal_err!("a join planned as another plan");
        };
        // The join's own USING: using_hidden reads its keys.
        join.join_constraint = PlanJoinConstraint::Using;
        let join = LogicalPlan::Join(join);
        let schema = join.schema();
        planner_context.using_named += 1;
        let qualifier =
            TableReference::bare(format!("{USING}{}", planner_context.using_named));
        let Some(coalesce) = self.context_provider.get_function_meta("coalesce") else {
            return internal_err!("no coalesce to merge a USING column with");
        };
        let mut exprs = vec![];
        for (name, (l, r)) in names.iter().zip(keys.0.iter().zip(&keys.1)) {
            let (l, r) = (Expr::Column(l.clone()), Expr::Column(r.clone()));
            let both = Expr::ScalarFunction(ScalarFunction::new_udf(
                Arc::clone(&coalesce),
                vec![l.clone(), r.clone()],
            ));
            let common = both.get_type(schema)?;
            let merged = match join_type {
                JoinType::Full => both,
                JoinType::Right => r,
                _ => l,
            };
            let merged = match merged.get_type(schema)? == common {
                true => merged,
                false => datafusion_expr::cast(merged, common),
            };
            exprs.push(merged.alias_qualified(Some(qualifier.clone()), name));
        }
        // A merged column a key here merges again: the new one replaces it.
        let replaced: Vec<&Column> = (keys.0.iter().chain(&keys.1))
            .filter(|c| is_using(c))
            .collect();
        for (q, field) in schema.iter() {
            let column = Column::from((q, field));
            if !replaced.contains(&&column) {
                exprs.push(Expr::Column(column));
            }
        }
        Ok(LogicalPlan::Projection(Projection::try_new(
            exprs,
            Arc::new(join),
        )?))
    }
}

/// strata: the qualifier of the columns a join USING makes (SqlToRel::merged_join).
pub(crate) const USING: &str = "__strata_using";

/// strata: whether `column` is one a join USING made.
pub(crate) fn is_using(column: &Column) -> bool {
    (column.relation.as_ref()).is_some_and(|r| r.table().starts_with(USING))
}

/// strata: the column of `plan` a USING name reads, as Postgres finds it: of the columns `*`
/// reads, one of that name (42703 for none, 42702 for more).
fn using_key(plan: &LogicalPlan, name: &str, side: &str) -> Result<Column> {
    let hidden = using_hidden(plan);
    let found: Vec<Column> = (plan.schema().columns_with_unqualified_name(name))
        .into_iter()
        .filter(|c| !hidden.contains(c))
        .collect();
    match found.as_slice() {
        [column] => Ok(column.clone()),
        [] => plan_err!(
            "column \"{name}\" specified in USING clause does not exist in {side} table"
        ),
        _ => plan_err!(
            "common column name \"{name}\" appears more than once in {side} table"
        ),
    }
}

/// strata: the joined tables' columns that `plan`'s joins USING merged (merged_join), which `*`
/// leaves out; not under an alias, whose relation has only the join's own columns.
pub(crate) fn using_hidden(plan: &LogicalPlan) -> Vec<Column> {
    let mut hidden = vec![];
    let _ = plan.apply(|plan| {
        Ok(match plan {
            LogicalPlan::SubqueryAlias(_) => TreeNodeRecursion::Jump,
            LogicalPlan::Join(join)
                if join.join_constraint == PlanJoinConstraint::Using
                    && matches!(
                        join.join_type,
                        JoinType::Inner
                            | JoinType::Left
                            | JoinType::Right
                            | JoinType::Full
                    ) =>
            {
                for (l, r) in &join.on {
                    for key in [l, r] {
                        if let Expr::Column(c) = key
                            && !is_using(c)
                        {
                            hidden.push(c.clone());
                        }
                    }
                }
                TreeNodeRecursion::Continue
            }
            _ => TreeNodeRecursion::Continue,
        })
    });
    hidden
}

/// strata: `plan` with the names its columns share told apart by strata's mark (names.rs MARK)
/// and position, as apply_expr_alias does: a join under an alias has Postgres's names (`k`, `k`),
/// ambiguous only where a query reads one. DataFusion's alias would rename the later ones `k:1`,
/// which the client would see, and a column list (`AS j (a, b)`) find `k` ambiguous.
pub(crate) fn told_apart(plan: LogicalPlan) -> Result<LogicalPlan> {
    let schema = Arc::clone(plan.schema());
    let twice = |name: &str| schema.fields().iter().filter(|f| f.name() == name).count() > 1;
    if !schema.fields().iter().any(|f| twice(f.name())) {
        return Ok(plan);
    }
    let exprs: Vec<Expr> = (schema.iter().enumerate())
        .map(|(i, (qualifier, field))| {
            let column = Expr::Column(Column::new(qualifier.cloned(), field.name()));
            match twice(field.name()) {
                true => column.alias(format!("{}\u{1}{}", field.name(), i + 1)),
                false => column,
            }
        })
        .collect();
    LogicalPlanBuilder::from(plan).project(exprs)?.build()
}

/// strata: `plan` without the columns its joins USING merged, as an alias names it.
pub(crate) fn without_hidden(plan: LogicalPlan) -> Result<LogicalPlan> {
    let hidden = using_hidden(&plan);
    if hidden.is_empty() {
        return Ok(plan);
    }
    let exprs = (plan.schema().iter())
        .map(|(q, field)| Column::from((q, field)))
        .filter(|c| !hidden.contains(c))
        .map(Expr::Column)
        .collect();
    Ok(LogicalPlan::Projection(Projection::try_new(
        exprs,
        Arc::new(plan),
    )?))
}

/// Returns `true` if the given [`TableFactor`] is lateral.
pub(crate) fn is_lateral(factor: &TableFactor) -> bool {
    match factor {
        TableFactor::Derived { lateral, .. } => *lateral,
        TableFactor::Function { lateral, .. } => *lateral,
        TableFactor::UNNEST { .. } => true,
        // strata: a function in FROM reads the items before it, LATERAL or not, as in Postgres.
        TableFactor::Table { args: Some(_), .. } => true,
        _ => false,
    }
}

/// Returns `true` if the given [`Join`] is lateral.
pub(crate) fn is_lateral_join(join: &Join) -> Result<bool> {
    let is_lateral_syntax = is_lateral(&join.relation);
    // strata: FULL and RIGHT LATERAL plan as the others; lateral.rs refuses them, in
    // Postgres's words, where the item reads the ones before it.
    let is_apply_syntax = match join.join_operator {
        JoinOperator::CrossApply | JoinOperator::OuterApply => true,
        _ => false,
    };
    Ok(is_lateral_syntax || is_apply_syntax)
}
