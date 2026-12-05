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
use datafusion_common::{DFSchema, Diagnostic, Result, not_impl_err, plan_err};
use datafusion_expr::{
    Expr, ExprSchemable,
    type_coercion::{is_interval, is_timestamp},
};
use sqlparser::ast::{Expr as SQLExpr, UnaryOperator, Value, ValueWithSpan};

impl<S: ContextProvider> SqlToRel<'_, S> {
    pub(crate) fn parse_sql_unary_op(
        &self,
        op: UnaryOperator,
        expr: SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        match op {
            UnaryOperator::Not => Ok(Expr::Not(Box::new(
                self.sql_expr_to_logical_expr(expr, schema, planner_context)?,
            ))),
            UnaryOperator::Plus => {
                let operand =
                    self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
                let field = operand.to_field(schema)?.1;
                let data_type = field.data_type();
                if data_type.is_numeric()
                    || is_interval(data_type)
                    || is_timestamp(data_type)
                {
                    Ok(operand)
                } else {
                    let span = operand.spans().and_then(|s| s.first());
                    let mut diagnostic = Diagnostic::new_error(
                        format!("+ cannot be used with {data_type}"),
                        span,
                    );
                    diagnostic.add_note(
                        "+ can only be used with numbers, intervals, and timestamps",
                        None,
                    );
                    diagnostic
                        .add_help(format!("perhaps you need to cast {operand}"), None);
                    plan_err!("Unary operator '+' only supports numeric, interval and timestamp types"; diagnostic=diagnostic)
                }
            }
            UnaryOperator::Minus => {
                match expr {
                    // Optimization: if it's a number literal, we apply the negative operator
                    // here directly to calculate the new literal.
                    SQLExpr::Value(ValueWithSpan {
                        value: Value::Number(n, _),
                        span: _,
                    }) => self.parse_sql_number(&n, true),
                    SQLExpr::Interval(interval) => match super::pg_interval(interval) {
                        Ok(cast) => Ok(Expr::Negative(Box::new(
                            self.sql_expr_to_logical_expr(cast, schema, planner_context)?,
                        ))),
                        Err(interval) => self.sql_interval_to_expr(true, interval),
                    },
                    // Not a literal, apply negative operator on expression
                    _ => {
                        let operand =
                            self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
                        // strata: of a parameter no context typed, Postgres finds more than
                        // one `-` (resolution.rs words and places it): `PREPARE p AS SELECT -$1`.
                        if crate::values::is_untyped_parameter(&operand) {
                            return plan_err!("operator is not unique: - unknown");
                        }
                        // strata: money and timetz have no `-` (cash.c has no negation), where DataFusion
                        // would negate its cents; resolution.rs words it as Postgres does. A
                        // negation is no money, and typing one types all it nests, at every
                        // level of `- - … 1` (900 of them would overflow the stack).
                        if !matches!(operand, Expr::Negative(_))
                            && crate::values::Item::of(&operand, schema, None)
                                .is_some_and(|i| {
                                    crate::values::is_money(&i.field)
                                        || crate::values::is_timetz(&i.field)
                                })
                        {
                            return plan_err!(
                                "Negation only supports numeric, interval and timestamp types"
                            );
                        }
                        Ok(Expr::Negative(Box::new(operand)))
                    }
                }
            }
            // strata: `~`, Postgres's of the integers, macaddr and macaddr8, which strata's
            // function computes and refuses of other types (macaddr.rs).
            UnaryOperator::BitwiseNot
                if let Some(not) = self
                    .context_provider
                    .get_function_meta("strata_bitwise_not") =>
            {
                let operand =
                    self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
                // A cast's type, which its field is not marked as (cast_output_field).
                let field =
                    crate::values::Item::of(&operand, schema, None).map(|i| i.field);
                let operand = self.as_typed(operand, &field);
                Ok(Expr::ScalarFunction(
                    datafusion_expr::expr::ScalarFunction::new_udf(not, vec![operand]),
                ))
            }
            // strata: the geometric types' prefix operators (`# path`, `@@ box`), which
            // strata's function resolves as Postgres does and computes (geo_ops.rs), given the
            // place of the operand, before which Postgres points at the operator.
            UnaryOperator::Hash
            | UnaryOperator::AtDashAt
            | UnaryOperator::DoubleAt
            | UnaryOperator::QuestionDash
            | UnaryOperator::QuestionPipe
                if let Some(prefix) =
                    self.context_provider.get_function_meta("strata_geo_prefix") =>
            {
                let start = sqlparser::ast::Spanned::span(&expr).start;
                let operand =
                    self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
                // A cast's type, which its field is not marked as (cast_output_field).
                let field =
                    crate::values::Item::of(&operand, schema, None).map(|i| i.field);
                let operand = self.as_typed(operand, &field);
                let number = |n: u64| datafusion_expr::lit(n as i64);
                Ok(Expr::ScalarFunction(
                    datafusion_expr::expr::ScalarFunction::new_udf(
                        prefix,
                        vec![
                            datafusion_expr::lit(op.to_string()),
                            number(start.line),
                            number(start.column),
                            operand,
                        ],
                    ),
                ))
            }
            // strata: `!!`, Postgres's tsquery_not, which strata's function computes and refuses
            // of other types; an unknown literal is a tsquery (tsfns.rs).
            UnaryOperator::PGPrefixFactorial
                if let Some(not) = self.context_provider.get_function_meta("tsquery_not") =>
            {
                let operand =
                    self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
                let operand = match operand {
                    Expr::Literal(datafusion_common::ScalarValue::Utf8(_), _) => {
                        let ty = sqlparser::parser::Parser::new(
                            &sqlparser::dialect::PostgreSqlDialect {},
                        )
                        .try_with_sql("tsquery")?
                        .parse_data_type()?;
                        Expr::Cast(datafusion_expr::expr::Cast::new_from_field(
                            Box::new(operand),
                            self.convert_data_type_to_field(&ty)?,
                        ))
                    }
                    operand => operand,
                };
                // A cast's type, which its field is not marked as (cast_output_field).
                let field = crate::values::Item::of(&operand, schema, None).map(|i| i.field);
                let operand = self.as_typed(operand, &field);
                Ok(Expr::ScalarFunction(
                    datafusion_expr::expr::ScalarFunction::new_udf(not, vec![operand]),
                ))
            }
            _ => not_impl_err!("Unsupported SQL unary operator {op:?}"),
        }
    }
}
