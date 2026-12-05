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
use arrow::datatypes::{DataType, Field};
use datafusion_common::{
    Column, DFSchema, Diagnostic, Result, Span, Spans, not_impl_err, plan_err,
};
use datafusion_expr::expr::{
    Exists, InSubquery, ScalarFunction, SetComparison, SetQuantifier,
};
use datafusion_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Subquery, lit};
use sqlparser::ast::Expr as SQLExpr;
use sqlparser::ast::{BinaryOperator, Query, SelectItem, SetExpr};
use std::sync::Arc;

impl<S: ContextProvider> SqlToRel<'_, S> {
    pub(super) fn parse_exists_subquery(
        &self,
        subquery: Query,
        negated: bool,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        planner_context.append_outer_query_schema(input_schema.clone().into());
        let sub_plan = self.query_to_plan(subquery, planner_context)?;
        let outer_ref_columns = sub_plan.all_out_ref_exprs();
        planner_context.pop_outer_query_schema();
        Ok(Expr::Exists(Exists {
            subquery: Subquery {
                subquery: Arc::new(sub_plan),
                outer_ref_columns,
                spans: Spans::new(),
            },
            negated,
        }))
    }

    pub(super) fn parse_in_subquery(
        &self,
        expr: SQLExpr,
        subquery: Query,
        negated: bool,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        planner_context.append_outer_query_schema(Arc::new(input_schema.clone()));

        let mut spans = Spans::new();
        if let SetExpr::Select(select) = &subquery.body.as_ref() {
            for item in &select.projection {
                if let SelectItem::UnnamedExpr(SQLExpr::Identifier(ident)) = item
                    && let Some(span) = Span::try_from_sqlparser_span(ident.span)
                {
                    spans.add_span(span);
                }
            }
        }

        let sub_plan = self.query_to_plan(subquery, planner_context)?;
        let outer_ref_columns = sub_plan.all_out_ref_exprs();
        planner_context.pop_outer_query_schema();

        self.validate_single_column(
            &sub_plan,
            &spans,
            "Too many columns! The subquery should only return one column",
            "Select only one column in the subquery",
        )?;

        let span = sqlparser::ast::Spanned::span(&expr);
        let expr_obj = self.sql_to_expr(expr, input_schema, planner_context)?;
        // strata: `x = y` of the subquery's values, as Postgres resolves IN's `=`, refused at
        // IN or NOT where it has none of their types.
        let word = if negated { "not" } else { "in" };
        if let Some(types) =
            self.compared_with_subquery(&expr_obj, "=", &sub_plan, input_schema, span, word)?
        {
            // NOT IN of a subquery is NOT of IN's `= ANY`, not `<> ALL` as of a list.
            let any = self.geometric_subquery(expr_obj, "=", false, sub_plan, spans, types)?;
            return Ok(if negated { Expr::Not(Box::new(any)) } else { any });
        }

        Ok(Expr::InSubquery(InSubquery::new(
            Box::new(expr_obj),
            Subquery {
                subquery: Arc::new(sub_plan),
                outer_ref_columns,
                spans,
            },
            negated,
        )))
    }

    /// strata: `x op y` of `x` and the values of `subquery`, through compared_types, which
    /// points past `x`'s span at `word`; where either is geometric, which geometric_subquery
    /// plans, their geometric types (`""` of another).
    fn compared_with_subquery(
        &self,
        x: &Expr,
        op: &str,
        subquery: &LogicalPlan,
        schema: &DFSchema,
        span: sqlparser::tokenizer::Span,
        word: &str,
    ) -> Result<Option<(String, String)>> {
        let Some(x) = crate::values::Item::of(x, schema, None) else {
            return Ok(None);
        };
        // An untyped NULL the subquery selects is a text, as Postgres resolves its output.
        let field = subquery.schema().field(0);
        let field = match field.data_type() {
            DataType::Null => Arc::new(Field::new(field.name(), DataType::Utf8, true)),
            _ => Arc::clone(field),
        };
        let types = (super::geo_type(Some(&x.field)), super::geo_type(Some(&field)));
        let y = crate::values::Item::field(Arc::clone(&field), None);
        self.compared_types(op, x, y, Some((span, word.to_owned())))?;
        Ok((!types.0.is_empty() || !types.1.is_empty()).then_some(types))
    }

    /// strata: `x op ANY (subquery)`, ALL where `all`, of a geometric `x` or subquery: the
    /// geometric operator (strata_geo_array_op, strata's geo_ops.rs) over the array_agg of the
    /// subquery's values, a NULL one of no rows taken as empty. The decorrelation of the
    /// subquery into a join, which IN and SetComparison become, would compare the texts.
    fn geometric_subquery(
        &self,
        x: Expr,
        op: &str,
        all: bool,
        subquery: LogicalPlan,
        spans: Spans,
        (x_type, y_type): (String, String),
    ) -> Result<Expr> {
        let (Some(op_udf), Some(array_agg)) = (
            self.context_provider.get_function_meta("strata_geo_array_op"),
            self.context_provider.get_aggregate_meta("array_agg"),
        ) else {
            return not_impl_err!(
                "{op} of a geometric value and a subquery's values (IN, ANY, ALL) is not supported"
            );
        };
        let column = Expr::Column(Column::from(subquery.schema().qualified_field(0)));
        let values = LogicalPlanBuilder::from(subquery)
            .aggregate(Vec::<Expr>::new(), vec![array_agg.call(vec![column])])?
            .build()?;
        let outer_ref_columns = values.all_out_ref_exprs();
        let values = Expr::ScalarSubquery(Subquery {
            subquery: Arc::new(values),
            outer_ref_columns,
            spans,
        });
        Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
            op_udf,
            vec![lit(op), lit(all), x, values, lit(true), lit(x_type), lit(y_type)],
        )))
    }

    pub(super) fn parse_scalar_subquery(
        &self,
        subquery: Query,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        planner_context.append_outer_query_schema(Arc::new(input_schema.clone()));
        let mut spans = Spans::new();
        if let SetExpr::Select(select) = subquery.body.as_ref() {
            for item in &select.projection {
                if let SelectItem::ExprWithAlias { alias, .. } = item
                    && let Some(span) = Span::try_from_sqlparser_span(alias.span)
                {
                    spans.add_span(span);
                }
            }
        }
        let sub_plan = self.query_to_plan(subquery, planner_context)?;
        let outer_ref_columns = sub_plan.all_out_ref_exprs();
        planner_context.pop_outer_query_schema();

        self.validate_single_column(
            &sub_plan,
            &spans,
            "Too many columns! The subquery should only return one column",
            "Select only one column in the subquery",
        )?;

        Ok(Expr::ScalarSubquery(Subquery {
            subquery: Arc::new(sub_plan),
            outer_ref_columns,
            spans,
        }))
    }

    fn validate_single_column(
        &self,
        sub_plan: &LogicalPlan,
        spans: &Spans,
        error_message: &str,
        help_message: &str,
    ) -> Result<()> {
        if sub_plan.schema().fields().len() > 1 {
            let sub_schema = sub_plan.schema();
            let field_names = sub_schema.field_names();
            let diagnostic =
                self.build_multi_column_diagnostic(spans, error_message, help_message);
            plan_err!("{}: {}", error_message, field_names.join(", "); diagnostic=diagnostic)
        } else {
            Ok(())
        }
    }

    fn build_multi_column_diagnostic(
        &self,
        spans: &Spans,
        error_message: &str,
        help_message: &str,
    ) -> Diagnostic {
        let full_span = Span::union_iter(spans.0.iter().cloned());
        let mut diagnostic = Diagnostic::new_error(error_message, full_span);

        for (i, span) in spans.iter().skip(1).enumerate() {
            diagnostic.add_note(format!("Extra column {}", i + 1), Some(*span));
        }

        diagnostic.add_help(help_message, None);
        diagnostic
    }

    pub(super) fn parse_set_comparison_subquery(
        &self,
        left_expr: SQLExpr,
        subquery: Query,
        compare_op: &BinaryOperator,
        quantifier: SetQuantifier,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        planner_context.append_outer_query_schema(Arc::new(input_schema.clone()));

        let mut spans = Spans::new();
        if let SetExpr::Select(select) = subquery.body.as_ref() {
            for item in &select.projection {
                if let SelectItem::ExprWithAlias { alias, .. } = item
                    && let Some(span) = Span::try_from_sqlparser_span(alias.span)
                {
                    spans.add_span(span);
                }
            }
        }

        let sub_plan = self.query_to_plan(subquery, planner_context)?;
        let outer_ref_columns = sub_plan.all_out_ref_exprs();
        planner_context.pop_outer_query_schema();

        self.validate_single_column(
            &sub_plan,
            &spans,
            "Too many columns! The subquery should only return one column",
            "Select only one column in the subquery",
        )?;

        let span = sqlparser::ast::Spanned::span(&left_expr);
        let expr_obj = self.sql_to_expr(left_expr, input_schema, planner_context)?;
        // strata: `x op y` of the subquery's values, refused at the operator where Postgres has
        // no such operator of their types (`json = json`), as `x op ANY (array)` is.
        let op = compare_op.to_string();
        if let Some(types) =
            self.compared_with_subquery(&expr_obj, &op, &sub_plan, input_schema, span, &op)?
        {
            let all = matches!(quantifier, SetQuantifier::All);
            return self.geometric_subquery(expr_obj, &op, all, sub_plan, spans, types);
        }
        Ok(Expr::SetComparison(SetComparison::new(
            Box::new(expr_obj),
            Subquery {
                subquery: Arc::new(sub_plan),
                outer_ref_columns,
                spans,
            },
            self.parse_sql_binary_op(compare_op)?,
            quantifier,
        )))
    }
}
