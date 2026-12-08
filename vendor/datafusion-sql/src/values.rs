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
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{
    DFSchema, Diagnostic, Result, ScalarValue, not_impl_err, plan_err,
};
use datafusion_expr::expr::{Cast, Placeholder, ScalarFunction};
use datafusion_expr::select_expr::SelectExpr;
use datafusion_expr::{
    Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, ReturnFieldArgs, cast,
};
use sqlparser::ast::{
    Expr as SQLExpr, SelectItem, Spanned, UnaryOperator, Value, ValueWithSpan,
    Values as SQLValues,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Span;

impl<S: ContextProvider> SqlToRel<'_, S> {
    pub(super) fn sql_values_to_plan(
        &self,
        values: SQLValues,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let SQLValues {
            explicit_row: _,
            rows,
            value_keyword,
        } = values;
        if value_keyword {
            return not_impl_err!(
                "`VALUE` keyword not supported. Did you mean `VALUES`?"
            )?;
        }

        let empty_schema = Arc::new(DFSchema::empty());
        let spans: Vec<Vec<Span>> = (rows.iter())
            .map(|row| row.content.iter().map(Spanned::span).collect())
            .collect();
        let values = rows
            .into_iter()
            .map(|row| {
                row.content
                    .into_iter()
                    .map(|v| self.sql_to_expr(v, &empty_schema, planner_context))
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;

        let schema = planner_context
            .table_schema()
            .unwrap_or_else(|| Arc::clone(&empty_schema));
        if schema.fields().is_empty() {
            let values = int4_columns(values, &schema);
            let values = self.unknown_literals_in_values(values, &spans, &schema)?;
            let values = marked_nulls(values, &schema);
            let marks = values_marks(&values, &schema);
            let mut plan = LogicalPlanBuilder::values(values)?.build()?;
            if let LogicalPlan::Values(values) = &mut plan
                && marks.iter().any(Option::is_some)
            {
                let fields = (values.schema.iter().zip(marks)).map(|((q, f), mark)| {
                    let field = match mark {
                        Some(mark) => Arc::new(f.as_ref().clone().with_metadata(mark)),
                        None => Arc::clone(f),
                    };
                    (q.cloned(), field)
                });
                values.schema = Arc::new(DFSchema::new_with_metadata(
                    fields.collect(),
                    values.schema.metadata().clone(),
                )?);
            }
            Ok(plan)
        } else {
            // strata: each value is assigned to its column, as Postgres's
            // (transformAssignedExpr): a time to an interval and an interval to a time cast
            // as strata casts them (pgtypes.rs), which Arrow cannot.
            let mut values = values;
            for (row, spans) in values.iter_mut().zip(&spans) {
                for ((value, span), column) in
                    row.iter_mut().zip(spans).zip(schema.fields())
                {
                    if let Some(item) = Item::of(value, &empty_schema, Some(*span)) {
                        self.assigned(column, item)?;
                    }
                    if matches!(
                        (value.get_type(&empty_schema), column.data_type()),
                        (Ok(DataType::Time64(_)), DataType::Interval(_))
                            | (Ok(DataType::Interval(_)), DataType::Time64(_))
                    ) {
                        *value = cast(value.clone(), column.data_type().clone());
                    }
                    // An unknown read as a json[], jsonb[], uuid[] or jsonpath[] column's array,
                    // its marks and all (pgtypes.rs Casts), as the statement is planned: refused
                    // at its place, where values_with_schema's cast to text[] would leave the
                    // leaves to refuse it. So is an xml, which the leaves read as content
                    // whatever the session's xmloption.
                    let record = is_composite(column)
                        && matches!(value.get_type(&empty_schema), Ok(DataType::Struct(_)));
                    if record
                        || (is_unknown(value)
                            && (typed_list_element(column).is_some()
                                || is_xml(column)
                                || is_enum(column)
                                || is_composite(column)))
                    {
                        let unknown = Box::new(std::mem::take(value));
                        *value = Expr::Cast(Cast::new_from_field(unknown, Arc::clone(column)));
                    }
                    // To an oid or a "char" by the column's field, which strata's casts read
                    // (statement.rs assignment_cast): an int4's bits, a text's first byte. To an
                    // inet or a cidr too, each: the column would hold the keys of the values
                    // cast to one beside the text of unknowns (`VALUES ('1.2.3.4'::inet),
                    // ('1.2.3.5')`), which no one cast of it reads. To an oid alias type, whose
                    // name its input function reads.
                    let mark = |f: &Field| f.metadata().get("strata.pg_type").cloned();
                    let network = is_network(column) && !column.data_type().is_nested();
                    // An enum, or an enum[], to a string column by enum_out (assignment_cast).
                    let enumerated = Item::of(value, &empty_schema, None).is_some_and(|item| {
                        mark(&item.field)
                            .is_some_and(|m| m.trim_start_matches('"').starts_with("enum "))
                            && mark(&item.field) != mark(column)
                    });
                    if enumerated
                        || (element_mark(column).is_some()
                        && Item::of(value, &empty_schema, None).is_none_or(|item| {
                            element_mark(&item.field) != element_mark(column)
                        }))
                        || (reg_kind(column).is_some()
                            && Item::of(value, &empty_schema, None)
                                .is_none_or(|item| reg_kind(&item.field) != reg_kind(column)))
                        || (network
                            && Item::of(value, &empty_schema, None)
                                .is_none_or(|item| mark(&item.field) != mark(column)))
                    {
                        let value_ = Box::new(std::mem::take(value));
                        *value =
                            Expr::Cast(Cast::new_from_field(value_, Arc::clone(column)));
                    }
                }
            }
            LogicalPlanBuilder::values_with_schema(values, &schema)?.build()
        }
    }

    /// strata: `left op right` of a comparison, which strata_comparison (resolution.rs) refuses
    /// where Postgres has no such operator of their types (`text = integer`), at the operator:
    /// the word after `after`'s span. Without it, DataFusion compares text with numbers.
    pub(crate) fn compared_types(
        &self,
        op: &str,
        left: Item,
        right: Item,
        after: Option<(Span, String)>,
    ) -> Result<()> {
        let Some(hook) = self.context_provider.get_function_meta("strata_comparison")
        else {
            return Ok(());
        };
        let number = |n: u64| ScalarValue::Int64(Some(n as i64));
        let place = Arc::new(Field::new("place", DataType::Int64, false));
        let (end, word) = match after {
            Some((span, word)) => ((span.end.line, span.end.column), word),
            None => ((0, 0), String::new()),
        };
        let text = Arc::new(Field::new("text", DataType::Utf8, false));
        let fields = [
            Arc::clone(&text),
            text,
            left.field,
            right.field,
            Arc::clone(&place),
            Arc::clone(&place),
        ];
        let scalars = [
            Some(ScalarValue::from(op)),
            Some(ScalarValue::from(word)),
            left.literal,
            right.literal,
            Some(number(end.0)),
            Some(number(end.1)),
        ];
        let scalars: Vec<Option<&ScalarValue>> =
            scalars.iter().map(Option::as_ref).collect();
        hook.return_field_from_args(ReturnFieldArgs {
            arg_fields: &fields,
            scalar_arguments: &scalars,
        })?;
        Ok(())
    }

    /// strata: the arguments of a call of `name`, as written, after Postgres's function
    /// resolution (strata_function, resolution.rs), and the field of the result's type there:
    /// refused where Postgres finds no function of their types (`length(1)`, `sum(text)`) or no
    /// best one, at the name `at`; each cast to its parameter's type, an unknown literal read as
    /// it (`substr(s, '1')` an integer, `abs('1')` a double precision). Without it, DataFusion
    /// coerces what its function's signature takes. A call SQL writes as syntax is refused at
    /// `before`, its keyword, before `at`, its first operand.
    pub(crate) fn resolved_call(
        &self,
        name: &str,
        at: Span,
        before: Option<&str>,
        args: Vec<Expr>,
        spans: &[Span],
        schema: &DFSchema,
    ) -> Result<(Vec<Expr>, Option<FieldRef>)> {
        let Some(hook) = self.context_provider.get_function_meta("strata_function")
        else {
            return Ok((args, None));
        };
        let Some(items) = (args.iter().zip(spans))
            .map(|(e, span)| Item::of(e, schema, Some(*span)))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok((args, None));
        };
        let number = |n: u64| ScalarValue::Int64(Some(n as i64));
        let place = Arc::new(Field::new("place", DataType::Int64, false));
        let text = Arc::new(Field::new("text", DataType::Utf8, false));
        let mut fields = vec![Arc::clone(&text), Arc::clone(&place), place, text];
        let mut scalars = vec![
            Some(ScalarValue::from(name)),
            Some(number(at.start.line)),
            Some(number(at.start.column)),
            Some(ScalarValue::from(before.unwrap_or_default())),
        ];
        for (item, arg) in items.into_iter().zip(&args) {
            fields.push(item.field);
            // A parameter of no type yet is of type unknown to Postgres's resolution, as NULL
            // is: typed by the function chosen (`lower($1)` a text).
            scalars.push(match is_untyped_parameter(arg) {
                true => Some(ScalarValue::Null),
                false => item.literal,
            });
        }
        let scalars: Vec<Option<&ScalarValue>> =
            scalars.iter().map(Option::as_ref).collect();
        let field = hook.return_field_from_args(ReturnFieldArgs {
            arg_fields: &fields,
            scalar_arguments: &scalars,
        })?;
        let DataType::Struct(types) = field.data_type() else {
            return Ok((args, None));
        };
        let field_of = |name: &str| {
            let ty = Parser::new(&PostgreSqlDialect {})
                .try_with_sql(name)?
                .parse_data_type()?;
            self.convert_data_type_to_field(&ty)
        };
        // strata: a range's mark, which a cast's field has not (cast_output_field), for the
        // function to read its range type by at planning (range.rs).
        let range_mark = |arg: &Expr, to: &str| {
            let mark = match to {
                "" => Item::of(arg, schema, None)?
                    .field
                    .metadata()
                    .get("strata.pg_type")
                    .cloned()?,
                to => to.to_owned(),
            };
            is_range_mark(&mark).then_some(mark)
        };
        let args = (args.into_iter().zip(types.iter()).zip(spans))
            .map(|((arg, to), span)| {
                let mark = range_mark(&arg, to.name());
                let arg = self.resolved_arg(arg, to, *span, schema, &field_of)?;
                Ok(match mark {
                    Some(mark) => self.typed_as(arg, &mark),
                    None => arg,
                })
            })
            .collect::<Result<_>>()?;
        let returns = field.metadata().get("returns").map(|name| field_of(name));
        Ok((args, returns.transpose()?))
    }

    /// strata: `arg` cast to `to`, the type resolved_call's resolution chose for it.
    fn resolved_arg(
        &self,
        arg: Expr,
        to: &FieldRef,
        span: Span,
        schema: &DFSchema,
        field_of: &dyn Fn(&str) -> Result<FieldRef>,
    ) -> Result<Expr> {
        match to.name().as_str() {
                _ if to.metadata().contains_key("any") => {
                    Ok(self.any_parameter(arg, span))
                }
                "" => Ok(arg),
                // A "char"'s text is its output, `\300` past 127 (charout): max and min of
                // one are text's, ordered so.
                // An enum's text is its label (enum_out), which strata's cast gives.
                "text"
                    if Item::of(&arg, schema, None).is_some_and(|item| {
                        item.field.metadata().contains_key("strata.pg_char")
                            || is_enum(&item.field)
                    }) =>
                {
                    Ok(Expr::Cast(Cast::new(Box::new(arg), DataType::Utf8)))
                }
                // A bpchar's text is without its trailing spaces (resolution.rs).
                "text" => Ok(self.bpchar_text(arg, schema)),
                to => Ok(Expr::Cast(Cast::new_from_field(
                    Box::new(arg),
                    field_of(to)?,
                ))),
            }
    }

    /// strata: the call of `name` of one argument, `args`'s, as the cast Postgres's resolution
    /// makes it (strata_function's `cast`): func_get_detail's FUNCDETAIL_COERCION (`text(1)`,
    /// `int4('1')`, `inet('1.2.3.4')`), or the function of the type's name returning it, which
    /// is the type's cast (`text(inet)`, `int4(1.5)`). None where it is not one, or with
    /// `coercion_only` not the coercion.
    pub(crate) fn cast_call(
        &self,
        name: &str,
        at: Span,
        args: Vec<Expr>,
        spans: &[Span],
        schema: &DFSchema,
        coercion_only: bool,
    ) -> Result<Option<Expr>> {
        let Some(hook) = self.context_provider.get_function_meta("strata_function")
        else {
            return Ok(None);
        };
        let Some(items) = (args.iter().zip(spans))
            .map(|(e, span)| Item::of(e, schema, Some(*span)))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        let number = |n: u64| ScalarValue::Int64(Some(n as i64));
        let place = Arc::new(Field::new("place", DataType::Int64, false));
        let text = Arc::new(Field::new("text", DataType::Utf8, false));
        let mut fields = vec![Arc::clone(&text), Arc::clone(&place), place, text];
        let mut scalars = vec![
            Some(ScalarValue::from(name)),
            Some(number(at.start.line)),
            Some(number(at.start.column)),
            Some(ScalarValue::from("")),
        ];
        for (item, arg) in items.into_iter().zip(&args) {
            fields.push(item.field);
            scalars.push(match is_untyped_parameter(arg) {
                true => Some(ScalarValue::Null),
                false => item.literal,
            });
        }
        let scalars: Vec<Option<&ScalarValue>> =
            scalars.iter().map(Option::as_ref).collect();
        let field = hook.return_field_from_args(ReturnFieldArgs {
            arg_fields: &fields,
            scalar_arguments: &scalars,
        })?;
        let Some(to) = field.metadata().get("cast") else {
            return Ok(None);
        };
        if coercion_only && !field.metadata().contains_key("coercion") {
            return Ok(None);
        }
        let to = Parser::new(&PostgreSqlDialect {})
            .try_with_sql(to)?
            .parse_data_type()?;
        let to = self.convert_data_type_to_field(&to)?;
        let (args, _) = self.resolved_call(name, at, None, args, spans, schema)?;
        Ok(args.into_iter().next().map(|x| match x {
            // An unknown, read as the type already.
            Expr::Cast(cast) if cast.field == to => Expr::Cast(cast),
            x => Expr::Cast(Cast::new_from_field(Box::new(x), to)),
        }))
    }

    /// strata: `item` assigned to `column` by INSERT or UPDATE, which strata_assignment
    /// (resolution.rs) refuses where Postgres has no assignment cast of its type to the
    /// column's: `column "i" is of type integer but expression is of type text`, at the item's
    /// place. Without it, DataFusion casts any type to any other.
    pub(crate) fn assigned(&self, column: &FieldRef, item: Item) -> Result<()> {
        self.assigned_to(column, item, None)
    }

    /// strata: as assigned, of a subscripted assignment to `subscripted`, the column, whose
    /// element or (of a slice) itself `column` is: Postgres's words are the assignment's.
    fn assigned_to(
        &self,
        column: &FieldRef,
        item: Item,
        subscripted: Option<&str>,
    ) -> Result<()> {
        let Some(hook) = self.context_provider.get_function_meta("strata_assignment")
        else {
            return Ok(());
        };
        let number = |n: u64| ScalarValue::Int64(Some(n as i64));
        let place = Arc::new(Field::new("place", DataType::Int64, false));
        let (line, column_number) = item
            .span
            .map_or((0, 0), |span| (span.start.line, span.start.column));
        let fields = [
            Arc::clone(column),
            item.field,
            Arc::clone(&place),
            Arc::clone(&place),
            Arc::clone(&place),
            Arc::new(Field::new("subscripted", DataType::Utf8, true)),
        ];
        let scalars = [
            None,
            item.literal,
            Some(number(line)),
            Some(number(column_number)),
            Some(ScalarValue::Int64(Some(item.brackets))),
            Some(ScalarValue::Utf8(subscripted.map(str::to_owned))),
        ];
        let scalars: Vec<Option<&ScalarValue>> =
            scalars.iter().map(Option::as_ref).collect();
        hook.return_field_from_args(ReturnFieldArgs {
            arg_fields: &fields,
            scalar_arguments: &scalars,
        })?;
        Ok(())
    }

    /// strata: `strata_subscript_assign(container, value, slice, line, column, i, j, …)`, which
    /// sqlparser makes of `SET c[i][j] = value` (its container the column, or the earlier
    /// assignment to it), as Postgres's transformAssignmentIndirection plans it: the container
    /// subscriptable (42804 at the column, jsonb's not supported), its subscripts integers, the
    /// value assignable to its element (of a slice, to its own type; 42804 at the column) and cast
    /// to it. strata_geo_assign or strata_array_assign set the element as each row is written; a
    /// slice is not supported.
    pub(crate) fn subscript_assignment(
        &self,
        args: Vec<sqlparser::ast::FunctionArg>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        use sqlparser::ast::{FunctionArg, FunctionArgExpr};
        let mut args = (args.into_iter())
            .map(|arg| match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Ok(e),
                _ => plan_err!("strata_subscript_assign takes expressions"),
            })
            .collect::<Result<Vec<SQLExpr>>>()?;
        // A slice's bounds are not kept: a slice may have no subscripts.
        if args.len() < 5 {
            return plan_err!("strata_subscript_assign takes a container, a value and subscripts");
        }
        let subscripts = args.split_off(5);
        let number = |e: &SQLExpr| match e {
            SQLExpr::Value(ValueWithSpan {
                value: Value::Number(n, _),
                ..
            }) => n.parse::<u64>().unwrap_or(0),
            _ => 0,
        };
        let (line, column) = (number(&args[3]), number(&args[4]));
        let slice = matches!(
            &args[2],
            SQLExpr::Value(ValueWithSpan {
                value: Value::Boolean(true),
                ..
            })
        );
        // The column's name, the innermost container's.
        let mut name = &args[0];
        while let SQLExpr::Function(f) = name
            && let sqlparser::ast::FunctionArguments::List(list) = &f.args
            && let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(inner))) = list.args.first()
        {
            name = inner;
        }
        let name = match name {
            SQLExpr::Identifier(ident) => crate::utils::normalize_ident(ident.clone()),
            other => other.to_string(),
        };
        let at = sqlparser::tokenizer::Location::new(line, column);
        let place = Span::new(at, at);
        let value_span = args[1].span();
        let container = self.sql_expr_to_logical_expr(args[0].clone(), schema, planner_context)?;
        let value = self.sql_expr_to_logical_expr(args[1].clone(), schema, planner_context)?;
        let (_, field) = container.to_field(schema)?;
        let mark = (field.metadata().get("strata.pg_type"))
            .filter(|t| is_geo_mark(t))
            .cloned();
        let lit = |v: ScalarValue| Expr::Literal(v, None);
        let (function, element) = if let Some(mark) = &mark {
            let Some(udf) = self.context_provider.get_function_meta("strata_geo_element")
            else {
                return not_impl_err!("subscripted assignment to a geometric value");
            };
            // Its element's field, refused there of a type without subscripts (circle).
            let read = Expr::ScalarFunction(ScalarFunction::new_udf(
                udf,
                vec![
                    container.clone(),
                    lit(ScalarValue::Utf8(Some(mark.clone()))),
                    lit(ScalarValue::Int64(Some(line as i64))),
                    lit(ScalarValue::Int64(Some(column as i64))),
                    lit(ScalarValue::Boolean(Some(false))),
                    lit(ScalarValue::Int32(Some(0))),
                ],
            ));
            ("strata_geo_assign", read.to_field(schema)?.1)
        } else if let DataType::List(_) = field.data_type() {
            let ndims = {
                let (mut ty, mut n) = (field.data_type(), 0);
                while let DataType::List(item) = ty {
                    (ty, n) = (item.data_type(), n + 1);
                }
                n
            };
            let one = SQLExpr::Value(Value::Number("1".to_owned(), false).into());
            let chain = vec![
                sqlparser::ast::AccessExpr::Subscript(sqlparser::ast::Subscript::Index {
                    index: one
                });
                ndims
            ];
            let read = self
                .array_subscripts(&container, &chain, schema, planner_context)?
                .ok_or_else(|| {
                    datafusion_common::DataFusionError::NotImplemented(
                        "subscripted assignment to this array".to_owned(),
                    )
                })?;
            ("strata_array_assign", read.to_field(schema)?.1)
        } else if field.extension_type_name() == Some("arrow.json") {
            return not_impl_err!("subscripted assignment to jsonb is not supported");
        } else {
            if let Some(hook) = self.context_provider.get_function_meta("strata_subscript") {
                let place = Arc::new(Field::new("place", DataType::Int64, false));
                let fields = [
                    Arc::clone(&field),
                    Arc::clone(&place),
                    Arc::clone(&place),
                    Arc::clone(&place),
                    Arc::new(Field::new("container", DataType::Boolean, false)),
                ];
                let scalars = [
                    None,
                    Some(ScalarValue::Int64(Some(line as i64))),
                    Some(ScalarValue::Int64(Some(column as i64))),
                    Some(ScalarValue::Int64(Some(0))),
                    Some(ScalarValue::Boolean(Some(true))),
                ];
                let scalars: Vec<Option<&ScalarValue>> =
                    scalars.iter().map(Option::as_ref).collect();
                hook.return_field_from_args(ReturnFieldArgs {
                    arg_fields: &fields,
                    scalar_arguments: &scalars,
                })?;
            }
            return plan_err!("cannot subscript the column {name}");
        };
        let mut subscripted = Vec::with_capacity(subscripts.len());
        for index in subscripts {
            subscripted.push(self.subscript(index, schema, planner_context)?);
        }
        let to = match slice {
            true => Arc::clone(&field),
            false => element,
        };
        if let Some(item) = Item::of(&value, schema, Some(value_span)) {
            let item = Item {
                span: Some(place),
                brackets: 0,
                ..item
            };
            self.assigned_to(&to, item, Some(&name))?;
        }
        if slice {
            return match mark {
                Some(_) => not_impl_err!("updates on slices of fixed-length arrays not implemented"),
                None => not_impl_err!("subscripted assignment to an array slice is not supported"),
            };
        }
        let value = match is_unknown(&value) {
            true => Expr::Cast(Cast::new_from_field(Box::new(value), Arc::clone(&to))),
            false => crate::statement::assignment_cast(value, &to, schema)?,
        };
        let Some(udf) = self.context_provider.get_function_meta(function) else {
            return not_impl_err!("subscripted assignment");
        };
        let mut call = vec![container];
        if let Some(mark) = mark {
            call.push(lit(ScalarValue::Utf8(Some(mark))));
        }
        call.push(value);
        call.extend(subscripted);
        Ok(Expr::ScalarFunction(ScalarFunction::new_udf(udf, call)))
    }

    /// strata: the subscript `index` (`a[i]`, `a[i:j]`, `p[i]`) as Postgres's
    /// transformContainerSubscripts makes it: cast to integer as an assignment casts (`[1.6]`
    /// is 2, `['2']` int4in's, past int4 22003), refused by strata_subscript (resolution.rs) at
    /// its place where its type has no such cast (`[true]`). DataFusion's take any integer.
    pub(crate) fn subscript(
        &self,
        index: SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let span = index.span();
        let index = self.sql_expr_to_logical_expr(index, schema, planner_context)?;
        let Some(hook) = self.context_provider.get_function_meta("strata_subscript") else {
            return Ok(index);
        };
        if let Some(item) = Item::of(&index, schema, Some(span)) {
            let number = |n: u64| ScalarValue::Int64(Some(n as i64));
            let place = Arc::new(Field::new("place", DataType::Int64, false));
            let (line, column) = item
                .span
                .map_or((0, 0), |span| (span.start.line, span.start.column));
            let fields = [
                item.field,
                Arc::clone(&place),
                Arc::clone(&place),
                Arc::clone(&place),
            ];
            let scalars = [
                item.literal,
                Some(number(line)),
                Some(number(column)),
                Some(ScalarValue::Int64(Some(item.brackets))),
            ];
            let scalars: Vec<Option<&ScalarValue>> =
                scalars.iter().map(Option::as_ref).collect();
            hook.return_field_from_args(ReturnFieldArgs {
                arg_fields: &fields,
                scalar_arguments: &scalars,
            })?;
        }
        Ok(Expr::Cast(Cast::new(Box::new(index), DataType::Int32)))
    }

    /// strata: `item` cast to `to`, which strata_cast (resolution.rs) refuses where Postgres
    /// has no cast of its type to `to`: `cannot cast type json to integer`, at `word` (`::` or
    /// CAST), the `nth` after or before `place`. Without it, DataFusion casts by Arrow's types.
    pub(crate) fn cast_types(
        &self,
        item: Item,
        to: &FieldRef,
        (place, word, nth): (Span, &str, usize),
    ) -> Result<()> {
        let Some(hook) = self.context_provider.get_function_meta("strata_cast") else {
            return Ok(());
        };
        let number = |n: u64| ScalarValue::Int64(Some(n as i64));
        let int = Arc::new(Field::new("place", DataType::Int64, false));
        let text = Arc::new(Field::new("text", DataType::Utf8, false));
        let fields = [
            item.field,
            Arc::clone(to),
            Arc::clone(&int),
            Arc::clone(&int),
            text,
            int,
        ];
        let scalars = [
            item.literal,
            None,
            Some(number(place.start.line)),
            Some(number(place.start.column)),
            Some(ScalarValue::from(word)),
            Some(number(nth as u64)),
        ];
        let scalars: Vec<Option<&ScalarValue>> =
            scalars.iter().map(Option::as_ref).collect();
        hook.return_field_from_args(ReturnFieldArgs {
            arg_fields: &fields,
            scalar_arguments: &scalars,
        })?;
        Ok(())
    }

    /// strata: the position a GROUP BY or ORDER BY item `e` names, as Postgres's
    /// findTargetlistEntrySQL92 reads it: an integer constant (parentheses and a minus sign
    /// are the constant's) is one of the `count` items, any other constant (`true`, `'x'`,
    /// `1.5`, NULL, an integer past int4) is refused, and an expression names none.
    pub(crate) fn sort_group_position(
        &self,
        e: &SQLExpr,
        clause: &str,
        count: usize,
    ) -> Result<Option<usize>> {
        let mut inner = e;
        while let SQLExpr::Nested(nested) = inner {
            inner = nested;
        }
        let (number, minus) = match inner {
            SQLExpr::Value(v) => match &v.value {
                Value::Placeholder(_) => return Ok(None),
                Value::Number(n, _) => (n.parse::<i32>().ok(), ""),
                _ => (None, ""),
            },
            SQLExpr::UnaryOp {
                op: UnaryOperator::Minus,
                expr,
            } => {
                let mut operand = expr.as_ref();
                while let SQLExpr::Nested(nested) = operand {
                    operand = nested;
                }
                match operand {
                    SQLExpr::Value(ValueWithSpan {
                        value: Value::Number(n, _),
                        ..
                    }) => (format!("-{n}").parse::<i32>().ok(), "-"),
                    _ => return Ok(None),
                }
            }
            _ => return Ok(None),
        };
        match number {
            Some(n) if n >= 1 && n as usize <= count => Ok(Some(n as usize)),
            Some(n) => {
                self.sort_group_refusal("position", clause, n, inner.span(), minus)
            }
            None => self.sort_group_refusal("constant", clause, 0, inner.span(), minus),
        }
    }

    /// strata: strata_sort_group (resolution.rs) refuses `kind` of `clause` in Postgres's
    /// words, at `place`, or at the `before` token back from it (a sign or parenthesis
    /// sqlparser's span leaves out). Without it, DataFusion's own errors.
    pub(crate) fn sort_group_refusal<T>(
        &self,
        kind: &str,
        clause: &str,
        number: i32,
        place: Span,
        before: &str,
    ) -> Result<T> {
        let Some(hook) = self.context_provider.get_function_meta("strata_sort_group") else {
            return plan_err!("{kind} in {clause}");
        };
        let int = Arc::new(Field::new("place", DataType::Int64, false));
        let text = Arc::new(Field::new("text", DataType::Utf8, false));
        let fields = [
            Arc::clone(&text),
            Arc::clone(&text),
            Arc::clone(&int),
            Arc::clone(&int),
            int,
            text,
        ];
        let scalars = [
            ScalarValue::from(kind),
            ScalarValue::from(clause),
            ScalarValue::Int64(Some(i64::from(number))),
            ScalarValue::Int64(Some(place.start.line as i64)),
            ScalarValue::Int64(Some(place.start.column as i64)),
            ScalarValue::from(before),
        ];
        let scalars: Vec<Option<&ScalarValue>> = scalars.iter().map(Some).collect();
        hook.return_field_from_args(ReturnFieldArgs {
            arg_fields: &fields,
            scalar_arguments: &scalars,
        })?;
        plan_err!("strata_sort_group accepted {kind} in {clause}")
    }

    /// strata: a string literal is of Postgres's type unknown, which takes the type of the
    /// column's other values (select_common_type): `VALUES ('2021-01-01'::date), ('Jan 2,
    /// 2021')` is a date column. DataFusion would find Date32 and Utf8 inconsistent, or compare
    /// as text.
    fn unknown_literals_in_values(
        &self,
        mut values: Vec<Vec<Expr>>,
        spans: &[Vec<Span>],
        schema: &DFSchema,
    ) -> Result<Vec<Vec<Expr>>> {
        let Some(columns) = values.first().map(Vec::len) else {
            return Ok(values);
        };
        for j in 0..columns {
            let items = (values.iter().zip(spans))
                .filter_map(|(row, spans)| Some((row.get(j)?, spans.get(j).copied())))
                .map(|(e, span)| Item::of(e, schema, span))
                .collect::<Option<Vec<_>>>();
            let ty = self.common_type_of("VALUES", items, || {
                common_type(values.iter().filter_map(|row| row.get(j)), schema)
            })?;
            let fields: Vec<Option<FieldRef>> = (values.iter())
                .filter_map(|row| row.get(j))
                .map(|e| match is_unknown(e) {
                    true => None,
                    // A cast's field with its marks (`10::numeric`), which to_field drops.
                    false => Item::of(e, schema, None).map(|i| i.field),
                })
                .collect();
            // A NULL, of no type yet in Postgres, leaves the column's numbers theirs.
            let typed: Vec<Option<FieldRef>> = (fields.iter())
                .map(|f| f.clone().filter(|f| !f.data_type().is_null()))
                .collect();
            let number = common_number(&typed);
            let field = self.numeric_field()?;
            // Strings of different marks all of their common type, which LogicalPlanBuilder
            // otherwise refuses as inconsistent metadata (`('a'::varchar), ('b')`). Not json,
            // jsonb, uuid or jsonpath, whose marks the common type has: its unknowns are read as
            // it.
            let marked = ty.as_ref().is_some_and(|f| !f.metadata().is_empty());
            // strata: another row's value marked as its type already (a bit string constant,
            // strata_bit_in's), which a cast's field, its operand's, would be inconsistent with.
            let marked_rows = (values.iter())
                .filter_map(|row| row.get(j))
                .filter(|e| !is_null(e) && !is_unknown(e))
                .any(|e| {
                    e.unnamed_field(schema)
                        .is_ok_and(|f| f.metadata().contains_key("strata.pg_type"))
                });
            let string =
                (common_string(&fields)).filter(|(_, differ)| *differ && !marked);
            for row in &mut values {
                if let Some(value) = row.get_mut(j) {
                    *value = match (&number, string) {
                        (Some(n), _) => as_number(std::mem::take(value), n, &field),
                        (None, Some((to, _))) => {
                            self.as_string(std::mem::take(value), to, -1, schema)
                        }
                        // An unknown or a NULL of json[], jsonb[], uuid[] or jsonpath[]
                        // marked as it: a cast to a list keeps its operand's marks
                        // (Cast::to_field), which LogicalPlanBuilder finds inconsistent with
                        // the others'.
                        (None, None)
                            if let Some(to) = ty
                                .as_ref()
                                .filter(|t| typed_list_element(t).is_some())
                                && (is_null(value) || is_unknown(value)) =>
                        {
                            let value = Box::new(std::mem::take(value));
                            let cast = Expr::Cast(Cast::new_from_field(value, Arc::clone(to)));
                            self.as_typed(cast, &ty)
                        }
                        // A NULL of json, jsonb, uuid or jsonpath cast to it as well: the
                        // others' casts fold to literals of its marks, which a NULL without
                        // them would be inconsistent with when the Values is built again.
                        (None, None)
                            if let Some(to) = ty.as_ref().filter(|_| marked)
                                && is_null(value) =>
                        {
                            let null = Box::new(std::mem::take(value));
                            let cast = Expr::Cast(Cast::new_from_field(null, Arc::clone(to)));
                            match marked_rows {
                                true => self.as_typed(cast, &ty),
                                false => cast,
                            }
                        }
                        (None, None) if marked && marked_rows && is_unknown(value) => {
                            self.as_typed(as_common(std::mem::take(value), &ty), &ty)
                        }
                        // A value of other marks than the common type's, marked as it: a cast's
                        // are its operand's (`NULL::bit`'s none) until they are its type's
                        // (`B'0'::bit(1)` next to `B'1'`, a bit varying next to a bit).
                        (None, None)
                            if marked
                                && marked_rows
                                && let Some(to) = ty.as_ref()
                                && (value.metadata(schema).is_ok_and(|m| {
                                    m != datafusion_common::metadata::FieldMetadata::from(
                                        to.metadata(),
                                    )
                                }) || Item::of(value, schema, None).is_some_and(
                                    |i| i.field.metadata() != to.metadata(),
                                )) =>
                        {
                            self.as_typed(as_common(std::mem::take(value), &ty), &ty)
                        }
                        (None, None) => as_common(std::mem::take(value), &ty),
                    };
                }
            }
        }
        Ok(values)
    }

    /// strata: `e`, an item of strings of the type `to`: a bpchar without its trailing spaces
    /// where `to` is text or varchar, as it is where `to` is a bpchar (a text's value is the
    /// bpchar's, unpadded: `greatest('a'::char(3), 'b '::text)` is `'b '`).
    pub(crate) fn string_item(&self, e: Expr, to: Str, schema: &DFSchema) -> Expr {
        match to {
            Str::Bpchar => e,
            Str::Text | Str::Varchar | Str::Name => self.bpchar_text(e, schema),
        }
    }

    /// strata: `e` as text where it is a bpchar: without its trailing spaces, as Postgres's cast
    /// of bpchar to text (rtrim1) gives it; a bpchar[] as text[], each element so
    /// (strata_bpchar_key); as it is otherwise, or where the session lacks the function.
    pub(crate) fn bpchar_text(&self, e: Expr, schema: &DFSchema) -> Expr {
        let Ok(field) = e.unnamed_field(schema) else {
            return e;
        };
        if string_list(&field) == Some(Str::Bpchar) {
            return match self.context_provider.get_function_meta("strata_bpchar_key") {
                Some(udf) => Expr::ScalarFunction(ScalarFunction::new_udf(udf, vec![e])),
                None => e,
            };
        }
        if !is_bpchar(&field) {
            return e;
        }
        match self.context_provider.get_function_meta("rtrim") {
            Some(udf) => Expr::ScalarFunction(ScalarFunction::new_udf(
                udf,
                vec![e, datafusion_expr::lit(" ")],
            )),
            None => e,
        }
    }

    /// strata: `f`, min or max of a bpchar, as Postgres compares bpchars (bpcharcmp): the first
    /// value ordered by strata_bpchar_key, NULLs last, which keeps the argument's type; a bpchar
    /// without its length, as bpchar_larger returns it.
    pub(crate) fn bpchar_extreme(
        &self,
        f: &datafusion_expr::expr::AggregateFunction,
        schema: &DFSchema,
    ) -> Option<Expr> {
        let ascending = match f.func.name() {
            "min" => true,
            "max" => false,
            _ => return None,
        };
        let [arg] = f.params.args.as_slice() else {
            return None;
        };
        // A bpchar[]'s, by its elements' keys (array_larger, array_smaller).
        let field = arg.unnamed_field(schema).ok()?;
        let list = string_list(&field) == Some(Str::Bpchar);
        if !list && !is_bpchar(&field) {
            return None;
        }
        let first = self.context_provider.get_aggregate_meta("first_value")?;
        let key = self
            .context_provider
            .get_function_meta("strata_bpchar_key")?;
        let key = Expr::ScalarFunction(ScalarFunction::new_udf(key, vec![arg.clone()]));
        let first =
            Expr::AggregateFunction(datafusion_expr::expr::AggregateFunction::new_udf(
                first,
                vec![arg.clone()],
                false,
                f.params.filter.clone(),
                vec![datafusion_expr::SortExpr::new(key, ascending, false)],
                None,
            ));
        Some(match list {
            true => self.as_string_list(first, Str::Bpchar, -1),
            false => self.as_string(first, Str::Bpchar, -1, schema),
        })
    }

    /// strata: `call` of `name`, where it is min or max of a bpchar or bpchar[] as a window
    /// function, as a bpchar without its length (bpchar_larger's), which DataFusion's drops: the
    /// casts, `||` and common types planned over it see one. strata computes it by key
    /// (windows.rs).
    pub(crate) fn bpchar_window_extreme(
        &self,
        name: &str,
        args: &[Expr],
        call: Expr,
        schema: &DFSchema,
    ) -> Expr {
        let field = match args {
            [arg]
                if name.eq_ignore_ascii_case("min")
                    || name.eq_ignore_ascii_case("max") =>
            {
                arg.to_field(schema).map(|(_, f)| f)
            }
            _ => return call,
        };
        match field {
            Ok(f) if string_list(&f) == Some(Str::Bpchar) => {
                self.as_string_list(call, Str::Bpchar, -1)
            }
            Ok(f) if is_bpchar(&f) => self.as_string(call, Str::Bpchar, -1, schema),
            _ => call,
        }
    }

    /// strata: the field of strata's numeric without a precision (numeric.rs).
    pub(crate) fn numeric_field(&self) -> Result<FieldRef> {
        self.convert_data_type_to_field(&sqlparser::ast::DataType::Numeric(
            sqlparser::ast::ExactNumberInfo::None,
        ))
    }

    /// strata: the type a parameter of no type among `exprs` takes, `ty` their common type:
    /// numeric where Postgres's select_common_type finds it, numbers of which one is a numeric
    /// or a decimal (`coalesce($1, 1.5)`), which strata_numeric (numeric.rs) makes the others'
    /// only after the parameter's type is told.
    pub(crate) fn parameter_common<'a>(
        &self,
        exprs: impl IntoIterator<Item = &'a Expr>,
        ty: &Option<FieldRef>,
        schema: &DFSchema,
    ) -> Result<Option<FieldRef>> {
        let exprs: Vec<&Expr> = exprs.into_iter().collect();
        if ty.is_some() || !exprs.iter().any(|e| is_untyped_parameter(e)) {
            return Ok(ty.clone());
        }
        let fields: Vec<Option<FieldRef>> = (exprs.iter())
            .filter(|e| !is_untyped_parameter(e))
            .map(|e| match is_unknown(e) {
                true => None,
                false => Item::of(e, schema, None).map(|i| i.field),
            })
            .collect();
        match is_numeric_array(&fields) {
            true => Ok(Some(self.numeric_field()?)),
            false => Ok(None),
        }
    }

    /// strata: `e` of the string type `common_string` found, of the length `len` (-1 without,
    /// common_len), by the function that gives a value it (pgtypes.rs Modifier); a cast would
    /// not do, its logical field keeping its operand's marks. A bpchar made text or varchar is
    /// without its trailing spaces (string_item). As it is where the session lacks the function.
    pub(crate) fn as_string(
        &self,
        e: Expr,
        to: Str,
        len: i64,
        schema: &DFSchema,
    ) -> Expr {
        let e = self.string_item(e, to, schema);
        let name = match to {
            Str::Varchar => "strata_varchar",
            Str::Bpchar => "strata_bpchar",
            Str::Name => "strata_name",
            Str::Text => "strata_as_text",
        };
        // varchar's, bpchar's and name's of text, which `::text` makes Utf8View.
        let e = match to {
            Str::Text => e,
            Str::Varchar | Str::Bpchar | Str::Name => cast(e, DataType::Utf8),
        };
        match self.context_provider.get_function_meta(name) {
            Some(udf) => Expr::ScalarFunction(ScalarFunction::new_udf(
                udf,
                vec![e, datafusion_expr::lit(len)],
            )),
            None => e,
        }
    }

    /// strata: `call` of `name`, where it is array_agg of a varchar or a bpchar, as an array of
    /// its type without its length (anyarray's), which DataFusion's list drops; of a json,
    /// jsonb, uuid or jsonpath, as their array.
    pub(crate) fn string_array_agg(
        &self,
        name: &str,
        args: &[Expr],
        call: Expr,
        schema: &DFSchema,
    ) -> Expr {
        let to = match args.first().map(|a| a.to_field(schema)) {
            Some(Ok((_, field))) if name.eq_ignore_ascii_case("array_agg") => {
                // Of a real, a real[] (crate::utils::float4_item).
                if *field.data_type() == DataType::Float32 {
                    let list = DataType::List(crate::utils::float4_item());
                    return Expr::Cast(Cast::new(Box::new(call), list));
                }
                // Of an oid alias type, its array (`array_agg(oprcode)` a regproc[]).
                if let Some(item) = reg_item(&[Some(Arc::clone(&field))]) {
                    let list = Field::new("", DataType::List(item), true);
                    return Expr::Cast(Cast::new_from_field(
                        Box::new(call),
                        Arc::new(list),
                    ));
                }
                if let (Str::Text, Some(list)) = (Str::of(&field), string_list_field(&field)) {
                    return self.as_typed(call, &Some(list));
                }
                Str::of(&field)
            }
            _ => return call,
        };
        self.as_string_list(call, to, -1)
    }

    /// strata: `call`, where it is one of the functions of arrays that return their arrays'
    /// type (anycompatiblearray: array_append, array_prepend, array_cat and `||`, array_remove,
    /// array_replace), as an array of their elements' common string type (`vs || 'x'` is a
    /// character varying[] without a length), whose mark DataFusion's list drops; an element it
    /// takes of that
    /// type, a bpchar made text or varchar without its trailing spaces.
    pub(crate) fn string_array_call(&self, call: Expr, schema: &DFSchema) -> Expr {
        let Expr::ScalarFunction(f) = &call else {
            return call;
        };
        if !matches!(
            f.name(),
            "array_append"
                | "array_prepend"
                | "array_concat"
                | "array_remove"
                | "array_remove_n"
                | "array_remove_all"
                | "array_replace"
                | "array_replace_n"
                | "array_replace_all"
        ) {
            return call;
        }
        // Of an oid alias type's array (`regtype[] || x::regtype`): that array, the type's marks
        // on its item, which the call's resolution has cast to an oid[].
        let reg = (f.args.iter()).find_map(|e| reg_list_item(e, schema));
        if let Some(item) = reg {
            let list = Field::new("", DataType::List(item), true);
            return Expr::Cast(Cast::new_from_field(Box::new(call), Arc::new(list)));
        }
        // Of reals and no vector: a real[] (crate::utils::float4_item), which DataFusion's list
        // drops.
        let vector = |e: &Expr| {
            e.get_type(schema).is_ok_and(|t| {
                matches!(&t, DataType::List(item) if *item.data_type() == DataType::Float32
                    && !crate::utils::is_float4_item(item))
            })
        };
        if !f.args.iter().any(vector)
            && let Some(list) = (call.get_type(schema).ok())
                .and_then(|t| crate::utils::as_float4_list(&t))
        {
            return Expr::Cast(Cast::new(Box::new(call), list));
        }
        // Of a json[], jsonb[], uuid[] or jsonpath[]: that array. Its unknowns are read as it, or
        // as its element, by the call's resolution (resolved_call).
        let typed = (f.args.iter())
            .filter_map(|e| e.to_field(schema).ok())
            .find(|(_, field)| typed_list_element(field).is_some());
        if let Some((_, list)) = typed {
            return self.as_typed(call, &Some(list));
        }
        let element = |e: &Expr| -> Option<Option<FieldRef>> {
            if is_unknown(e) {
                return Some(None);
            }
            let (_, field) = e.to_field(schema).ok()?;
            Some(Some(element_field(&field).unwrap_or(field)))
        };
        let Some(fields) = f.args.iter().map(element).collect::<Option<Vec<_>>>() else {
            return call;
        };
        let Some((to, _)) = common_string(&fields) else {
            return call;
        };
        let Expr::ScalarFunction(ScalarFunction { func, args }) = call else {
            unreachable!("matched above");
        };
        let args = (args.into_iter())
            .map(|e| self.string_item(e, to, schema))
            .collect();
        self.as_string_list(
            Expr::ScalarFunction(ScalarFunction::new_udf(func, args)),
            to,
            -1,
        )
    }

    /// strata: `e`, an element of an array of `to`'s of the length `len` (-1 without), as one.
    pub(crate) fn string_element(&self, e: Expr, to: Str, len: i64) -> Expr {
        let name = match to {
            Str::Varchar => "strata_varchar",
            Str::Bpchar => "strata_bpchar",
            Str::Name => "strata_name",
            Str::Text => return e,
        };
        match self.context_provider.get_function_meta(name) {
            Some(udf) => Expr::ScalarFunction(ScalarFunction::new_udf(
                udf,
                vec![cast(e, DataType::Utf8), datafusion_expr::lit(len)],
            )),
            None => e,
        }
    }

    /// strata: `list`, a list of text, as an array of `to`'s of the length `len` (-1 without),
    /// varchar(n)[] or char(n)[] (pgtypes's modifiers mark a list as their array). Of Utf8,
    /// which a list of `::text`'s Utf8View would make the list of a function of both.
    pub(crate) fn as_string_list(&self, list: Expr, to: Str, len: i64) -> Expr {
        let name = match to {
            Str::Varchar => "strata_varchar",
            Str::Bpchar => "strata_bpchar",
            Str::Name => "strata_name",
            Str::Text => return list,
        };
        match self.context_provider.get_function_meta(name) {
            Some(udf) => Expr::ScalarFunction(ScalarFunction::new_udf(
                udf,
                vec![
                    cast(list, DataType::new_list(DataType::Utf8, true)),
                    datafusion_expr::lit(len),
                ],
            )),
            None => list,
        }
    }

    /// strata: the type the unknown literals among `items` take, as Postgres's
    /// select_common_type finds it, by strata_common_type (resolution.rs) where the session has
    /// it: it refuses items of no common type, `{context} types … cannot be matched`, at the
    /// place of the one that does not match, and knows the types strata keeps as text (numeric,
    /// varchar) by their fields. `fallback`'s otherwise. None leaves them DataFusion's. Of the
    /// marks of a type strata marks text as (json, jsonb, uuid, jsonpath), which as_typed reads.
    pub(crate) fn common_type_of(
        &self,
        context: &str,
        items: Option<Vec<Item>>,
        fallback: impl FnOnce() -> Option<DataType>,
    ) -> Result<Option<FieldRef>> {
        let (Some(hook), Some(items)) = (
            self.context_provider
                .get_function_meta("strata_common_type"),
            items,
        ) else {
            return Ok(fallback().map(plain));
        };
        let number = |n: u64| ScalarValue::Int64(Some(n as i64));
        let place = Arc::new(Field::new("place", DataType::Int64, false));
        let mut fields = vec![Arc::new(Field::new("context", DataType::Utf8, false))];
        let mut scalars = vec![Some(ScalarValue::from(context))];
        for item in items {
            let (line, column) = item
                .span
                .map_or((0, 0), |span| (span.start.line, span.start.column));
            fields.extend([
                item.field,
                Arc::clone(&place),
                Arc::clone(&place),
                Arc::clone(&place),
            ]);
            scalars.extend([
                item.literal,
                Some(number(line)),
                Some(number(column)),
                Some(ScalarValue::Int64(Some(item.brackets))),
            ]);
        }
        let scalars: Vec<Option<&ScalarValue>> =
            scalars.iter().map(Option::as_ref).collect();
        let field = hook.return_field_from_args(ReturnFieldArgs {
            arg_fields: &fields,
            scalar_arguments: &scalars,
        })?;
        Ok(Some(field).filter(|f| !f.data_type().is_null()))
    }

    /// strata: two arrays, one multidimensional, of their elements' common type
    /// (anycompatiblearray), each of its own dimensions: strata_array_cat (multidim.rs) takes
    /// them of one element type, and would cast the second's to the first's.
    pub(crate) fn common_elements(
        &self,
        left: Expr,
        right: Expr,
        schema: &DFSchema,
    ) -> Result<(Expr, Expr)> {
        let (Some(l), Some(r)) = (
            Item::of(&left, schema, None),
            Item::of(&right, schema, None),
        ) else {
            return Ok((left, right));
        };
        let common = self.common_type_of("||", Some(vec![l, r]), || None)?;
        let Some(element) = common.as_deref().and_then(|f| innermost(f.data_type()))
        else {
            return Ok((left, right));
        };
        let cast = |e: Expr| match e.get_type(schema) {
            Ok(ty @ DataType::List(_)) => {
                let to = with_element(&ty, &element);
                match to == ty {
                    true => e,
                    false => Expr::Cast(Cast::new(Box::new(e), to)),
                }
            }
            _ => e,
        };
        Ok((cast(left), cast(right)))
    }

    /// strata: `e`, a CASE or a call of coalesce, greatest or least, of the common type `ty`,
    /// marked as it (strata_typed, pgtypes.rs) where it is one strata marks text as: json,
    /// jsonb, uuid, jsonpath. DataFusion's give the result's type without its marks, a text.
    pub(crate) fn as_typed(&self, e: Expr, ty: &Option<FieldRef>) -> Expr {
        // Of an oid alias type (`coalesce(x, 'int4'::regtype)`), a cast to it, whose field
        // has its marks.
        if let Some(item) = reg_item(std::slice::from_ref(ty)) {
            return Expr::Cast(Cast::new_from_field(Box::new(e), item));
        }
        let name = match ty.as_deref() {
            Some(f) if f.extension_type_name() == Some("arrow.json") => "jsonb",
            Some(f) if f.metadata().contains_key("strata.pg_char") => "\"char\"",
            Some(f) => match f.metadata().get("strata.pg_type") {
                Some(name) => name.as_str(),
                None => return e,
            },
            None => return e,
        };
        self.typed_as(e, name)
    }

    /// strata: `e` as the type named, by strata_typed (pgtypes.rs).
    pub(crate) fn typed_as(&self, e: Expr, name: &str) -> Expr {
        match self.context_provider.get_function_meta("strata_typed") {
            Some(udf) => Expr::ScalarFunction(ScalarFunction::new_udf(
                udf,
                vec![e, datafusion_expr::lit(name)],
            )),
            None => e,
        }
    }
}

/// strata: the NULLs of a column of a marked type (bpchar, varchar[], …) NULLs of it, as
/// Postgres types them by the column: LogicalPlanBuilder refuses a list of values whose
/// metadata (Expr::metadata, which it reads) differ.
fn marked_nulls(mut rows: Vec<Vec<Expr>>, schema: &DFSchema) -> Vec<Vec<Expr>> {
    let null = |e: &Expr| matches!(unaliased(e), Expr::Literal(v, _) if v.is_null());
    let columns = rows.first().map_or(0, Vec::len);
    for j in 0..columns {
        let Some(value) = (rows.iter().filter_map(|row| row.get(j))).find(|e| !null(e))
        else {
            continue;
        };
        let (Ok(metadata), Ok((_, field))) =
            (value.metadata(schema), value.to_field(schema))
        else {
            continue;
        };
        let Ok(typed) = ScalarValue::try_from(field.data_type()) else {
            continue;
        };
        if metadata.is_empty() {
            continue;
        }
        for value in rows.iter_mut().filter_map(|row| row.get_mut(j)) {
            if null(value) {
                *value = Expr::Literal(typed.clone(), Some(metadata.clone()));
            }
        }
    }
    rows
}

/// strata: the marks of the columns of `rows` whose every value is a cast to one marked type
/// (strata's numeric, jsonb, …) or NULL, which the Values schema, made of to_field, drops.
fn values_marks(
    rows: &[Vec<Expr>],
    schema: &DFSchema,
) -> Vec<Option<std::collections::HashMap<String, String>>> {
    let columns = rows.first().map_or(0, Vec::len);
    (0..columns)
        .map(|j| {
            let mut mark = None;
            for row in rows {
                let value = row.get(j)?;
                if matches!(unaliased(value), Expr::Literal(v, _) if v.is_null()) {
                    continue;
                }
                let field = Item::of(value, schema, None)?.field;
                if field.metadata().is_empty()
                    || mark.as_ref().is_some_and(|m| m != field.metadata())
                {
                    return None;
                }
                mark = Some(field.metadata().clone());
            }
            mark
        })
        .collect()
}

/// strata: an expression of a call or clause that takes a common type, as strata_common_type
/// reads it: its field, its value where it is a literal (an unknown one, or an integer that
/// fits an int4), and its place in the statement.
pub(crate) struct Item {
    pub(crate) field: FieldRef,
    pub(crate) literal: Option<ScalarValue>,
    span: Option<Span>,
    /// Of a sub-array (`[[1], [2]]`'s), the `[`s before its first element, whose span sqlparser
    /// gives it: Postgres points at the first of them; -1 of an ARRAY[...] one, pointed at by
    /// its ARRAY; -2 of an empty ARRAY, which has no span: the first ARRAY past the place.
    brackets: i64,
}

impl Item {
    /// None where `e` has no type yet (a column that does not exist): DataFusion refuses it
    /// later, in its words and place, and the hook is not asked.
    pub(crate) fn of(e: &Expr, schema: &DFSchema, span: Option<Span>) -> Option<Self> {
        let literal = match unaliased(e) {
            Expr::Literal(value, _) => Some(value.clone()),
            _ => None,
        };
        // A cast's field is its type's, marks included (strata's jsonb, varchar(n)), which
        // to_field drops.
        let field = match unaliased(e) {
            Expr::Cast(cast) => Arc::clone(&cast.field),
            // A negation is of its operand's type, whose marks to_field drops too (`-1e30`, a
            // cast of strata's numeric text). Of an unknown it has none: Postgres refuses
            // `- unknown` first (`1 = -'1'`).
            Expr::Negative(inner) if is_unknown(inner) => return None,
            Expr::Negative(inner) => return Item::of(inner, schema, span).map(Item::resolved),
            // A subquery's value is of its item's type, a cast's as above; placed at its `(`.
            Expr::ScalarSubquery(subquery) => {
                return Some(
                    Item::field(subquery_field(&subquery.subquery, 0), span)
                        .bracketed(-4),
                );
            }
            // Of its integer literals as int4s where they fit, as strata makes them later
            // (types::pg_int_literals): `1 + 1` is an integer.
            e => {
                (int4_literals(e).to_field(schema))
                    .or_else(|_| e.to_field(schema))
                    .ok()?
                    .1
            }
        };
        Some(Item {
            literal,
            ..Item::field(field, span)
        })
    }

    /// The item without its string literal, whose context typed it already: text.
    pub(crate) fn resolved(self) -> Self {
        let literal = self
            .literal
            .filter(|v| !matches!(v, ScalarValue::Utf8(_) | ScalarValue::Utf8View(_)));
        Item { literal, ..self }
    }

    pub(crate) fn field(field: FieldRef, span: Option<Span>) -> Self {
        Item {
            field,
            literal: None,
            span: span.filter(|span| span.start.line > 0),
            brackets: 0,
        }
    }

    pub(crate) fn bracketed(self, brackets: i64) -> Self {
        Item { brackets, ..self }
    }
}

/// strata: `e` with its integer literals that fit an int4 as int4s, to type it by.
fn int4_literals(e: &Expr) -> Expr {
    e.clone()
        .transform(|x| match x {
            Expr::Literal(ScalarValue::Int64(Some(n)), meta)
                if i32::try_from(n).is_ok() =>
            {
                Ok(Transformed::yes(Expr::Literal(
                    ScalarValue::Int32(Some(n as i32)),
                    meta,
                )))
            }
            // A scalar subquery's value is of its select list's type (`(SELECT 2)`).
            Expr::ScalarSubquery(mut subquery) => {
                let plan = Arc::unwrap_or_clone(subquery.subquery).transform_up(|p| {
                    let p =
                        p.map_expressions(|e| Ok(Transformed::yes(int4_literals(&e))))?;
                    p.data.recompute_schema().map(Transformed::yes)
                })?;
                subquery.subquery = Arc::new(plan.data);
                Ok(Transformed::yes(Expr::ScalarSubquery(subquery)))
            }
            x => Ok(Transformed::no(x)),
        })
        .map_or_else(|_| e.clone(), |t| t.data)
}

/// strata: `values` with the integer literals of each column whose rows are all int4s or smaller
/// as Postgres types them made int4s, before DataFusion takes the rows' common type: it reads the
/// literals as int8s, and its cast of `NULL::int` or `7::int2` to that int8 leaves the column one
/// that pg_int_literals (types.rs) cannot make an int4 again (`VALUES (5), (NULL::int)` is an
/// integer column in Postgres).
fn int4_columns(mut values: Vec<Vec<Expr>>, schema: &DFSchema) -> Vec<Vec<Expr>> {
    let Some(width) = values.first().map(Vec::len) else {
        return values;
    };
    if values.iter().any(|row| row.len() != width) {
        return values;
    }
    for c in 0..width {
        let narrowed: Vec<Expr> = values.iter().map(|row| int4_literals(&row[c])).collect();
        let small = narrowed.iter().all(|e| {
            is_unknown(e)
                || matches!(
                    e.get_type(schema),
                    Ok(DataType::Int16 | DataType::Int32 | DataType::Null)
                )
        });
        if small {
            for (row, e) in values.iter_mut().zip(narrowed) {
                row[c] = e;
            }
        }
    }
    values
}

fn unaliased(e: &Expr) -> &Expr {
    match e {
        Expr::Alias(alias) => unaliased(&alias.expr),
        e => e,
    }
}

/// strata: the type the unknown literals among `exprs` take, the others' first that is neither
/// a text nor NULL's (select_common_type). None leaves them DataFusion's.
pub(crate) fn common_type<'a>(
    exprs: impl IntoIterator<Item = &'a Expr>,
    schema: &DFSchema,
) -> Option<DataType> {
    exprs.into_iter().find_map(|e| match is_unknown(e) {
        true => None,
        false => match e.get_type(schema) {
            Ok(ty) if !is_string(&ty) && !ty.is_null() => Some(ty),
            _ => None,
        },
    })
}

/// strata: `e`'s type as Postgres reads it, None for an unknown literal or NULL: an integer
/// literal is an int4 where it fits one (strata makes it one later, types::pg_int_literals).
pub(crate) fn pg_type_of(e: &Expr, schema: &DFSchema) -> Option<DataType> {
    match e {
        Expr::Alias(alias) => pg_type_of(&alias.expr, schema),
        e if is_unknown(e) => None,
        Expr::Literal(ScalarValue::Int64(Some(n)), _) if i32::try_from(*n).is_ok() => {
            Some(DataType::Int32)
        }
        e => e.get_type(schema).ok().filter(|ty| !ty.is_null()),
    }
}

/// strata: `e` as `number`, strata's numeric being of `field`. A numeric's cast to numeric
/// keeps it (numeric.rs), and one of numeric(p,s) loses the modifier, as in Postgres's common
/// type of it and another.
pub(crate) fn as_number(e: Expr, number: &Number, field: &FieldRef) -> Expr {
    match number {
        Number::Numeric => {
            Expr::Cast(Cast::new_from_field(Box::new(e), Arc::clone(field)))
        }
        Number::Float(ty) => cast(e, ty.clone()),
        // A cast to the list of numeric's text, which strata makes each element's (numeric.rs).
        Number::Array => Expr::Cast(Cast::new(
            Box::new(e),
            DataType::List(Arc::new(field.as_ref().clone().with_name("item"))),
        )),
    }
}

/// strata: `e`, if an unknown literal, cast to the common type, its marks included (`'{}'` to
/// a json is read as one, pgtypes.rs Casts); a parameter of no type yet too, typed by its
/// context as Postgres types an unknown Param (`$1 = 1` an int4, `ARRAY[$1, 1]`).
pub(crate) fn as_common(e: Expr, ty: &Option<FieldRef>) -> Expr {
    let cast = |e: Expr, to: &FieldRef| match e {
        // The parameter is of the type: bound, a value of it, which `id = $1` prunes partitions
        // by where a cast of it would not. Types strata marks text (or a list) as keep the cast
        // their rules read (numeric_in).
        Expr::Placeholder(mut p)
            if to.metadata().is_empty()
                || !matches!(to.data_type(), DataType::Utf8 | DataType::List(_)) =>
        {
            p.field = Some(Arc::clone(to));
            Expr::Placeholder(p)
        }
        // Of the type in the cast too, which EXECUTE and Bind read (`SELECT $1 UNION SELECT
        // 2.5` a numeric).
        Expr::Placeholder(mut p) => {
            p.field = Some(Arc::clone(to));
            Expr::Cast(Cast::new_from_field(
                Box::new(Expr::Placeholder(p)),
                Arc::clone(to),
            ))
        }
        e => Expr::Cast(Cast::new_from_field(Box::new(e), Arc::clone(to))),
    };
    match ty {
        Some(to) if is_unknown(&e) || is_untyped_parameter(&e) => match e {
            Expr::Alias(alias) => cast(*alias.expr, to).alias(alias.name),
            e => cast(e, to),
        },
        // An oid's typed items too, an integer as Postgres casts it to oid (an int4's bits, -1
        // 4294967295): DataFusion's common type of oid and an integer is bigint. A timetz's, a
        // time as Postgres casts it to timetz (time_timetz), which DataFusion would not. A
        // macaddr's a macaddr8 (and back, arrays too), text marked otherwise, which DataFusion's
        // VALUES refuses as of other metadata.
        Some(to) if is_oid(to) || is_timetz(to) || is_macaddr(to) || is_network(to) => match e {
            Expr::Alias(alias) => {
                Expr::Cast(Cast::new_from_field(alias.expr, Arc::clone(to)))
                    .alias(alias.name)
            }
            e => Expr::Cast(Cast::new_from_field(Box::new(e), Arc::clone(to))),
        },
        _ => e,
    }
}

/// strata: whether `field` is an oid, a UInt32 marked so (pgtypes.rs).
pub(crate) fn is_oid(field: &Field) -> bool {
    field
        .metadata()
        .get("strata.pg_type")
        .is_some_and(|t| t == "oid")
}

/// strata: the oid alias type `field` is a value of (a regclass column's, a `::regclass` cast's):
/// an Int32 marked so, whose text strata's casts read by the type's input function.
pub(crate) fn reg_kind(field: &Field) -> Option<&str> {
    match field.data_type() {
        DataType::Int32 => field.metadata().get("pg.reg_type").map(String::as_str),
        _ => None,
    }
}

/// strata: whether `field` is money, an Int64 of cents marked so (strata's money.rs).
pub(crate) fn is_money(field: &Field) -> bool {
    field
        .metadata()
        .get("strata.pg_type")
        .is_some_and(|t| t == "money")
}

/// strata: whether `field` is timetz, an Int64 of a time and zone marked so (strata's timetz.rs).
pub(crate) fn is_timetz(field: &Field) -> bool {
    field
        .metadata()
        .get("strata.pg_type")
        .is_some_and(|t| t == "timetz")
}

/// strata: whether `field` is a macaddr or macaddr8, or an array of one: text marked so
/// (pgtypes.rs), each of which casts to the other implicitly.
pub(crate) fn is_macaddr(field: &Field) -> bool {
    (field.metadata().get("strata.pg_type"))
        .is_some_and(|t| matches!(t.trim_end_matches("[]"), "macaddr" | "macaddr8"))
}

/// strata: whether `field` is an inet or cidr, or an array of one: text marked so (strata's
/// inet.rs), a cidr casting to inet implicitly.
pub(crate) fn is_network(field: &Field) -> bool {
    (field.metadata().get("strata.pg_type"))
        .is_some_and(|t| matches!(t.trim_end_matches("[]"), "inet" | "cidr"))
}

/// strata: the field an unknown compared with a value of `field` is read as: a cidr's an inet,
/// as Postgres's comparisons of cidrs are inet's (network_eq, which cidr casts to implicitly):
/// `'10/8'::cidr = '1.2.3.4/24'` is false, not cidr_in's refusal.
pub(crate) fn compared_as(field: &FieldRef) -> FieldRef {
    match field.metadata().get("strata.pg_type").map(String::as_str) {
        Some("cidr") => Arc::new(field.as_ref().clone().with_metadata(
            [("strata.pg_type".to_owned(), "inet".to_owned())].into(),
        )),
        _ => Arc::clone(field),
    }
}

/// strata: the name of `field`'s type where it is an oid, a `"char"` or a money, which strata's
/// casts read by its field's marks.
pub(crate) fn element_mark(field: &Field) -> Option<&'static str> {
    match () {
        _ if is_oid(field) => Some("oid"),
        _ if is_money(field) => Some("money"),
        _ if is_timetz(field) => Some("timetz"),
        _ if field.metadata().contains_key("strata.pg_char") => Some("\"char\""),
        _ => None,
    }
}

/// strata: the innermost element field of `ty`, a list of any dimensions.
pub(crate) fn innermost(ty: &DataType) -> Option<FieldRef> {
    match ty {
        DataType::List(item) => innermost(item.data_type()).or(Some(Arc::clone(item))),
        _ => None,
    }
}

/// strata: `ty`, a list of any dimensions, of `element` as its innermost element field.
pub(crate) fn with_element(ty: &DataType, element: &FieldRef) -> DataType {
    match ty {
        DataType::List(item) if matches!(item.data_type(), DataType::List(_)) => {
            let inner = with_element(item.data_type(), element);
            DataType::List(Arc::new(item.as_ref().clone().with_data_type(inner)))
        }
        DataType::List(_) => DataType::List(Arc::clone(element)),
        ty => ty.clone(),
    }
}

/// strata: the field of `ty`, without marks, a common type as DataFusion's rules find it.
pub(crate) fn plain(ty: DataType) -> FieldRef {
    Arc::new(Field::new("", ty, true))
}

/// strata: whether `field` is strata's numeric, held as its text (numeric.rs).
pub(crate) fn is_numeric_text(field: &Field) -> bool {
    *field.data_type() == DataType::Utf8
        && field
            .metadata()
            .get("strata.pg_type")
            .is_some_and(|t| t.starts_with("numeric"))
}

/// strata: Postgres's common type of `fields`, None for an unknown literal, where they are
/// strings, which strata tells apart by their marks: text, varchar or bpchar, the first's that
/// is neither unknown nor NULL (select_common_type: they cast to one another implicitly), and
/// whether their marks differ. Its length is common_len's.
pub(crate) fn common_string(fields: &[Option<FieldRef>]) -> Option<(Str, bool)> {
    let fields: Vec<Option<&FieldRef>> = (fields.iter().map(Option::as_ref))
        .filter(|f| !f.is_some_and(|f| f.data_type().is_null()))
        .collect();
    let first = fields.iter().flatten().next()?;
    // `::text` is Utf8View.
    if !(fields.iter().flatten())
        .all(|f| matches!(f.data_type(), DataType::Utf8 | DataType::Utf8View))
    {
        return None;
    }
    let marks =
        |f: &Option<&FieldRef>| f.map(|f| f.metadata().clone()).unwrap_or_default();
    let differ = !fields.windows(2).all(|w| marks(&w[0]) == marks(&w[1]));
    // A varchar and a bpchar cast to name implicitly and not back, which makes a name of them
    // where one is; text and name both ways, which keeps the first.
    let common = match Str::of(first) {
        Str::Varchar | Str::Bpchar if fields.iter().flatten().any(|f| is_name(f)) => {
            Str::Name
        }
        common => common,
    };
    Some((common, differ))
}

/// strata: Postgres's string types, text, varchar and bpchar, which convert to one another
/// implicitly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Str {
    Text,
    Varchar,
    Bpchar,
    Name,
}

/// strata: the length of the common string type of `fields` (strings, or arrays of them), -1
/// without one, as Postgres's select_common_typmod finds it: the one all of them have, of one
/// type. An unknown literal (None) or a NULL among them, a missing ELSE, has none (`coalesce(c,
/// 'x')` is a bpchar).
pub(crate) fn common_len(fields: &[Option<FieldRef>]) -> i64 {
    let mark =
        |f: &Option<FieldRef>| f.as_ref()?.metadata().get("strata.pg_type").cloned();
    match fields.first() {
        Some(first) if fields.iter().all(|f| mark(f) == mark(first)) => {
            first.as_deref().map_or(-1, string_len)
        }
        _ => -1,
    }
}

/// strata: the length a varchar's, bpchar's, or an array of them's mark names (`varchar(3)`,
/// `bpchar(3)[]`), -1 without one.
pub(crate) fn string_len(field: &Field) -> i64 {
    (field.metadata().get("strata.pg_type"))
        .and_then(|m| m.split_once('('))
        .and_then(|(_, rest)| rest.split_once(')'))
        .and_then(|(n, _)| n.parse().ok())
        .unwrap_or(-1)
}

impl Str {
    pub(crate) fn of(field: &Field) -> Self {
        match field {
            f if is_varchar(f) => Self::Varchar,
            f if is_bpchar(f) => Self::Bpchar,
            f if is_name(f) => Self::Name,
            _ => Self::Text,
        }
    }
}

/// strata: the field of column `i` of a scalar subquery's plan `plan` (its value's at 0): of the
/// expression that computes it, through the nodes that hand a column on and the columns of a
/// Projection's input (`(SELECT t::uuid FROM x ORDER BY id LIMIT 1)` casts in a Projection under
/// the Sort, the select list's only names its column); an expression's as Item::of reads it: a
/// cast's own, marks included, which the schema has not (its to_field keeps the operand's), an
/// integer literal's an int4 (`repeat('a', (SELECT 2))`).
fn subquery_field(plan: &LogicalPlan, i: usize) -> FieldRef {
    match plan {
        LogicalPlan::Projection(p) => match p.expr.get(i).map(unaliased) {
            Some(Expr::Column(c)) => match p.input.schema().index_of_column(c) {
                Ok(j) => subquery_field(&p.input, j),
                Err(_) => Arc::clone(plan.schema().field(i)),
            },
            Some(e) => Item::of(e, p.input.schema(), None)
                .map_or_else(|| Arc::clone(plan.schema().field(i)), |item| item.field),
            None => Arc::clone(plan.schema().field(i)),
        },
        LogicalPlan::Limit(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Filter(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Distinct(datafusion_expr::Distinct::All(_)) => {
            subquery_field(plan.inputs()[0], i)
        }
        _ => Arc::clone(plan.schema().field(i)),
    }
}

/// strata: whether `field` is varchar, text marked so (types.rs PgType::Varchar).
pub(crate) fn is_varchar(field: &Field) -> bool {
    *field.data_type() == DataType::Utf8
        && field
            .metadata()
            .get("strata.pg_type")
            .is_some_and(|t| t.starts_with("varchar"))
}

/// strata: the string type of `field`'s elements where it is a varchar(n)[] or a char(n)[]: a
/// list of text marked on its own field (pgtypes::string_list).
pub(crate) fn string_list(field: &Field) -> Option<Str> {
    let DataType::List(item) = field.data_type() else {
        return None;
    };
    let mark = field.metadata().get("strata.pg_type")?.strip_suffix("[]")?;
    match mark {
        _ if *item.data_type() != DataType::Utf8 => None,
        m if m.starts_with("varchar") => Some(Str::Varchar),
        m if m.starts_with("bpchar") => Some(Str::Bpchar),
        "name" => Some(Str::Name),
        _ => None,
    }
}

/// strata: the string type of a varchar(n)[] or char(n)[] field's elements, and their length
/// (-1 without one), which its mark names: `varchar(3)[]`.
pub(crate) fn string_list_element(field: &Field) -> Option<(Str, i64)> {
    Some((string_list(field)?, string_len(field)))
}

/// strata: the array of `element`, a varchar(n), char(n), json, jsonb, uuid or jsonpath field: a
/// list of text marked as `varchar(n)[]`, with the element's modifier, or as `jsonb[]`.
pub(crate) fn string_list_field(element: &Field) -> Option<FieldRef> {
    // oid's, money's and "char"'s arrays, marked as theirs on the list.
    if let Some(name) = element_mark(element) {
        let item = match name {
            "oid" => DataType::UInt32,
            "money" | "timetz" => DataType::Int64,
            _ => DataType::Utf8,
        };
        // timetz(p)[]'s precision on its item, which strata's casts apply to each element.
        let mut item = Field::new_list_field(item, true);
        if let Some(typmod) = element.metadata().get("strata.typmod") {
            item = item.with_metadata(
                [("strata.typmod".to_owned(), typmod.clone())].into(),
            );
        }
        return Some(Arc::new(
            Field::new(element.name(), DataType::List(Arc::new(item)), true)
                .with_metadata(
                    [("strata.pg_type".to_owned(), format!("{name}[]"))].into(),
                ),
        ));
    }
    let jsonb = element.extension_type_name() == Some("arrow.json");
    let marked = (element.metadata().get("strata.pg_type")).is_some_and(|t| {
        matches!(
            t.as_str(),
            "json" | "uuid" | "jsonpath" | "name" | "macaddr" | "macaddr8" | "xml" | "inet"
                | "cidr" | "tsvector" | "tsquery"
        ) || is_bit_mark(t)
            || is_geo_mark(t)
            || is_enum_mark(t)
            || is_range_mark(t)
    });
    if !is_varchar(element) && !is_bpchar(element) && !jsonb && !marked {
        return None;
    }
    let mut metadata = element.metadata().clone();
    if jsonb {
        metadata = [("strata.pg_type".to_owned(), "jsonb".to_owned())].into();
    }
    let mark = metadata.get_mut("strata.pg_type")?;
    mark.push_str("[]");
    Some(Arc::new(
        Field::new(
            element.name(),
            DataType::new_list(DataType::Utf8, true),
            true,
        )
        .with_metadata(metadata),
    ))
}

/// strata: whether `mark` is bit's or bit varying's, of a length or none (strata's types.rs
/// PgType::name).
pub(crate) fn is_bit_mark(mark: &str) -> bool {
    let name = mark.split('(').next().unwrap_or(mark);
    matches!(name, "bit" | "varbit") && (name == mark || mark.ends_with(')'))
}

/// strata: whether `mark` is one of the geometric types', text marked so (strata's geo.rs).
pub(crate) fn is_geo_mark(mark: &str) -> bool {
    matches!(
        mark,
        "point" | "lseg" | "line" | "box" | "path" | "polygon" | "circle"
    )
}

/// strata: whether `mark` is a built-in range type's (strata's range.rs).
pub(crate) fn is_range_mark(mark: &str) -> bool {
    matches!(
        mark,
        "int4range"
            | "int8range"
            | "numrange"
            | "daterange"
            | "tsrange"
            | "tstzrange"
            | "int4multirange"
            | "int8multirange"
            | "nummultirange"
            | "datemultirange"
            | "tsmultirange"
            | "tstzmultirange"
    )
}

/// strata: whether `mark` is a user's enum's, its leaves' name `"enum <oid>"` (strata's enums.rs).
pub(crate) fn is_enum_mark(mark: &str) -> bool {
    mark.trim_start_matches('"').starts_with("enum ") && !mark.ends_with("[]")
}

/// strata: the field of the elements of `field` where it is a json[], jsonb[], uuid[] or
/// jsonpath[] of any dimensions: text marked as the element, for as_typed.
pub(crate) fn typed_list_element(field: &Field) -> Option<FieldRef> {
    let DataType::List(_) = field.data_type() else {
        return None;
    };
    let mut element = field.metadata().get("strata.pg_type")?.as_str();
    while let Some(inner) = element.strip_suffix("[]") {
        element = inner;
    }
    // jsonb is Arrow's JSON extension type, as strata's columns of it (types.rs); oid a
    // UInt32, "char" text marked as the catalog's.
    let (key, value, ty) = match element {
        "jsonb" => ("ARROW:extension:name", "arrow.json", DataType::Utf8),
        "json" | "uuid" | "jsonpath" | "macaddr" | "macaddr8" | "xml" | "inet" | "cidr"
        | "tsvector" | "tsquery" => {
            ("strata.pg_type", element, DataType::Utf8)
        }
        element
            if is_bit_mark(element)
                || is_geo_mark(element)
                || is_enum_mark(element)
                || is_range_mark(element) =>
        {
            ("strata.pg_type", element, DataType::Utf8)
        }
        "oid" => ("strata.pg_type", element, DataType::UInt32),
        "money" | "timetz" => ("strata.pg_type", element, DataType::Int64),
        "\"char\"" => ("strata.pg_char", "true", DataType::Utf8),
        _ => return None,
    };
    let metadata = [(key.to_owned(), value.to_owned())].into();
    Some(Arc::new(
        Field::new(field.name(), ty, true).with_metadata(metadata),
    ))
}

/// strata: the item of an array of values of `fields`, where all of them but unknowns and NULLs
/// are of one oid alias type (datafusion-pg-catalog's `pg.reg_type`, a `::regclass`): an int4
/// with its marks, as the type planner gives a cast to `regclass[]` (oid_type_planner).
pub(crate) fn reg_item(fields: &[Option<FieldRef>]) -> Option<FieldRef> {
    let mut kind = None;
    for field in fields.iter().flatten() {
        if field.data_type().is_null() {
            continue;
        }
        let of = field.metadata().get("pg.reg_type");
        if *field.data_type() != DataType::Int32
            || of.is_none()
            || kind.is_some_and(|k| Some(k) != of)
        {
            return None;
        }
        kind = of;
    }
    let kind = kind?;
    let metadata = [
        ("pg.oid_alias".to_owned(), kind.clone()),
        ("pg.reg_type".to_owned(), kind.clone()),
    ];
    Some(Arc::new(
        Field::new("", DataType::Int32, true).with_metadata(metadata.into()),
    ))
}

/// strata: the item of `e` where it is an array of an oid alias type, or a cast of one (to the
/// oid[] a function's resolution casts it to): an int4 with the type's marks.
pub(crate) fn reg_list_item(mut e: &Expr, schema: &DFSchema) -> Option<FieldRef> {
    loop {
        if let Ok(field) = e.unnamed_field(schema)
            && let DataType::List(item) = field.data_type()
            && let Some(item) = reg_item(&[Some(Arc::clone(item))])
        {
            return Some(item);
        }
        match e {
            Expr::Cast(Cast { expr, .. }) => e = expr,
            _ => return None,
        }
    }
}

/// strata: whether `field` is an xml, text marked so (types.rs PgType::Xml).
pub(crate) fn is_xml(field: &Field) -> bool {
    field.metadata().get("strata.pg_type").map(String::as_str) == Some("xml")
}

/// strata: whether `field` is a user's enum, text marked `"enum <oid>"` (enums.rs): an unknown
/// assigned to it is read by its labels, as the leaves, which hold keys, cannot.
pub(crate) fn is_enum(field: &Field) -> bool {
    (field.metadata().get("strata.pg_type")).is_some_and(|ty| is_enum_mark(ty))
}

/// strata: whether `field` is a user's composite, a struct marked `"composite <oid>"`
/// (composite.rs): an unknown or a record assigned to it is cast to it, which record_in reads or
/// converts field by field.
pub(crate) fn is_composite(field: &Field) -> bool {
    matches!(field.data_type(), DataType::Struct(_))
        && (field.metadata().get("strata.pg_type"))
            .is_some_and(|ty| ty.trim_start_matches('"').starts_with("composite "))
}

/// strata: whether `field` is a json, jsonb or jsonpath column, whose input errors quote no text
/// a leaf's could be placed by, or an xml column, which the leaves read as content whatever the
/// session's xmloption, or a tsquery column, whose input raises a NOTICE at the literal: an
/// unknown assigned to it is read as the statement is planned.
pub(crate) fn read_when_assigned(field: &Field) -> bool {
    let metadata = field.metadata();
    matches!(
        metadata.get("strata.pg_type").map(String::as_str),
        Some("json" | "jsonpath" | "xml" | "tsquery")
    ) || metadata
        .get("ARROW:extension:name")
        .is_some_and(|name| name == "arrow.json")
        || is_enum(field)
}

/// strata: the field of the elements of `field` where it is a list: a varchar(n)[]'s or
/// char(n)[]'s marked as one, another's its item's.
fn element_field(field: &Field) -> Option<FieldRef> {
    let DataType::List(item) = field.data_type() else {
        return None;
    };
    Some(string_list_field_element(field).unwrap_or_else(|| Arc::clone(item)))
}

/// strata: `fields`, all of them arrays (or unknown, or NULL), as their elements' fields, whose
/// common_string is the arrays' elements'; None where one is not an array.
pub(crate) fn element_fields(
    fields: &[Option<FieldRef>],
) -> Option<Vec<Option<FieldRef>>> {
    (fields.iter())
        .map(|f| match f {
            Some(f) if f.data_type().is_null() => Some(Some(Arc::clone(f))),
            Some(f) => element_field(f).map(Some),
            None => Some(None),
        })
        .collect()
}

/// strata: the field of the elements of `field`, a varchar(n)[] or char(n)[], marked as one.
fn string_list_field_element(field: &Field) -> Option<FieldRef> {
    string_list(field)?;
    let mark = field.metadata().get("strata.pg_type")?.strip_suffix("[]")?;
    let metadata = [("strata.pg_type".to_owned(), mark.to_owned())].into();
    Some(Arc::new(
        Field::new(field.name(), DataType::Utf8, true).with_metadata(metadata),
    ))
}

/// strata: whether `field` is a name, text marked so (types.rs PgType::Name).
pub(crate) fn is_name(field: &Field) -> bool {
    *field.data_type() == DataType::Utf8
        && field.metadata().get("strata.pg_type").map(String::as_str) == Some("name")
}

/// strata: whether `field` is char(n) or bpchar, text marked so (types.rs PgType::Bpchar).
pub(crate) fn is_bpchar(field: &Field) -> bool {
    *field.data_type() == DataType::Utf8
        && field
            .metadata()
            .get("strata.pg_type")
            .is_some_and(|t| t.starts_with("bpchar"))
}

/// strata: the type Postgres gives a column of numbers where Arrow's common type differs.
pub(crate) enum Number {
    /// strata's numeric, each value of its own scale.
    Numeric,
    /// The widest float of the column, where a decimal or a numeric is among its numbers:
    /// Arrow's common type would be a decimal, Postgres's is the float (`1.5 UNION 2.5::float8`).
    Float(DataType),
    /// numeric[], of arrays of integers and decimals where one is a numeric[] or of decimals
    /// (`VALUES (ARRAY[2.5]), (ARRAY[10])`): Arrow's common list would be of integers.
    Array,
}

/// strata: the type of a column of `fields`, None for an unknown literal, where Postgres's
/// common type of numbers is not Arrow's.
pub(crate) fn common_number(fields: &[Option<FieldRef>]) -> Option<Number> {
    let items: Option<Vec<Option<FieldRef>>> = (fields.iter().flatten())
        .map(|f| match f.data_type() {
            DataType::List(item) => Some(Some(Arc::clone(item))),
            _ => None,
        })
        .collect();
    if let Some(items) = items {
        let all_numeric = items.iter().flatten().all(|f| is_numeric_text(f));
        return (is_numeric_array(&items) && !all_numeric).then_some(Number::Array);
    }
    if mixed_numeric(fields) {
        return Some(Number::Numeric);
    }
    let known: Vec<&FieldRef> = fields.iter().flatten().collect();
    let float =
        |f: &FieldRef| matches!(f.data_type(), DataType::Float32 | DataType::Float64);
    let exact = |f: &FieldRef| {
        is_numeric_text(f) || matches!(f.data_type(), DataType::Decimal128(..))
    };
    let number = |f: &FieldRef| float(f) || exact(f) || f.data_type().is_integer();
    if !known.iter().all(|f| number(f)) || !known.iter().any(|f| exact(f)) {
        return None;
    }
    (known.iter().filter(|f| float(f)))
        .map(|f| f.data_type().clone())
        .max_by_key(|ty| *ty == DataType::Float64)
        .map(Number::Float)
}

/// strata: whether a column of `fields`, None for an unknown literal, is Postgres's numeric
/// whose values keep their own scales, where Arrow's common decimal would give them one
/// (`1 UNION 2.5` is 1.0 there): integers and decimals of more than one type, a decimal among
/// them, or strata's numeric with either. A float or another type leaves it.
fn mixed_numeric(fields: &[Option<FieldRef>]) -> bool {
    let known: Vec<&FieldRef> = fields.iter().flatten().collect();
    let exact = |f: &FieldRef| {
        is_numeric_text(f)
            || f.data_type().is_integer()
            || matches!(f.data_type(), DataType::Decimal128(..))
    };
    if !known.iter().all(|f| exact(f)) {
        return false;
    }
    let numeric = known.iter().any(|f| is_numeric_text(f));
    let decimal = known
        .iter()
        .any(|f| matches!(f.data_type(), DataType::Decimal128(..)));
    let one_type = known
        .windows(2)
        .all(|w| w[0].data_type() == w[1].data_type());
    // A column of numerics of one type only keeps it, numeric(p,s)'s modifier with it.
    let all_numeric = known.iter().all(|f| is_numeric_text(f))
        && known.windows(2).all(|w| w[0].metadata() == w[1].metadata());
    !all_numeric && (numeric || (decimal && !one_type))
}

/// strata: whether an ARRAY of `fields`, None for an unknown literal, is Postgres's numeric[]:
/// integers, decimals and strata's numerics, a decimal or a numeric among them.
pub(crate) fn is_numeric_array(fields: &[Option<FieldRef>]) -> bool {
    // NULL is of the others' type.
    let known: Vec<&FieldRef> = (fields.iter().flatten())
        .filter(|f| !f.data_type().is_null())
        .collect();
    let decimal = |f: &FieldRef| {
        is_numeric_text(f) || matches!(f.data_type(), DataType::Decimal128(..))
    };
    known.iter().any(|f| decimal(f))
        && known
            .iter()
            .all(|f| decimal(f) || f.data_type().is_integer())
}

/// strata: a string literal, of Postgres's type unknown.
pub(crate) fn is_unknown(e: &Expr) -> bool {
    match e {
        Expr::Alias(alias) => is_unknown(&alias.expr),
        Expr::Literal(
            ScalarValue::Utf8(Some(_))
            | ScalarValue::LargeUtf8(Some(_))
            | ScalarValue::Utf8View(Some(_)),
            _,
        ) => true,
        _ => false,
    }
}

/// strata: a parameter DataFusion has given no type, Postgres's unknown Param.
pub(crate) fn is_untyped_parameter(e: &Expr) -> bool {
    matches!(unaliased(e), Expr::Placeholder(p) if p.field.is_none())
}

/// strata: the mark of a parameter read by a context of "any" before any typed it, a text
/// meanwhile, as Postgres's unknown (SqlToRel::any_parameter), not its type (expr/mod.rs typed).
pub(crate) const UNKNOWN_PARAMETER: &str = "strata.unknown_parameter";

impl<S: ContextProvider> SqlToRel<'_, S> {
    /// strata: `e` where its context gives a parameter no type: Postgres's "any"
    /// (`pg_typeof($1)`, `concat($1)`), IS NULL's operand. A parameter of no type yet stays
    /// unknown, which Postgres refuses after the statement's analysis: kept, at `span`, for
    /// unknown_parameters_refused, and read as a text meanwhile.
    pub(crate) fn any_parameter(&self, e: Expr, span: Span) -> Expr {
        match e {
            Expr::Placeholder(Placeholder { id, field: None }) => {
                if let Ok(mut unknown) = self.unknown_parameters.lock() {
                    unknown.push((id.clone(), span));
                }
                let mark = [(UNKNOWN_PARAMETER.to_owned(), String::new())];
                let field = Field::new("", DataType::Utf8, true)
                    .with_metadata(mark.into_iter().collect());
                Expr::Placeholder(Placeholder::new_with_field(id, Some(Arc::new(field))))
            }
            e => e,
        }
    }

    /// strata: keeps the items of a SELECT, as `written`, that are a parameter no context had
    /// typed when planned (`SELECT $1`, not `SELECT $1 + 1, $1`), and where, for
    /// unknown_items_typed.
    pub(crate) fn unknown_items_of(&self, written: &[SelectItem], exprs: &[SelectExpr]) {
        let untyped: Vec<&str> = (exprs.iter())
            .filter_map(|e| match e {
                SelectExpr::Expression(e) => match unaliased(e) {
                    Expr::Placeholder(Placeholder { id, field: None }) => {
                        Some(id.as_str())
                    }
                    _ => None,
                },
                _ => None,
            })
            .collect();
        let items = written.iter().filter_map(|item| {
            let (SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. }) =
                item
            else {
                return None;
            };
            let mut e = e;
            while let SQLExpr::Nested(inner) = e {
                e = inner.as_ref();
            }
            match e {
                SQLExpr::Value(ValueWithSpan {
                    value: Value::Placeholder(id),
                    span,
                }) if untyped.contains(&id.as_str()) => Some((id.clone(), *span)),
                _ => None,
            }
        });
        if let Ok(mut unknown) = self.unknown_items.lock() {
            unknown.extend(items);
        }
    }

    /// strata: the parameters unknown_items_of kept of the statement's own SELECT, its `items`,
    /// typed text once it is planned, as Postgres's resolveTargetListUnknowns types them:
    /// refused where a later context gave one another type (`SELECT $1 … WHERE $1 = 1`), at the
    /// item (strata_unknown_item, resolution.rs). Not an INSERT's or a UNION's, whose items
    /// Postgres leaves to the statement (p_resolve_unknowns).
    pub(crate) fn unknown_items_typed(&self, items: Option<&[SelectItem]>) -> Result<()> {
        let kept = (self.unknown_items.lock())
            .map(|mut unknown| std::mem::take(&mut *unknown))
            .unwrap_or_default();
        let spans: Vec<Span> = (items.unwrap_or_default().iter())
            .map(Spanned::span)
            .collect();
        let hook = self
            .context_provider
            .get_function_meta("strata_unknown_item");
        let number = |n: u64| ScalarValue::Int64(Some(n as i64));
        let place = Arc::new(Field::new("place", DataType::Int64, false));
        let text = Arc::new(Field::new("text", DataType::Utf8, false));
        for (id, span) in kept {
            if !spans
                .iter()
                .any(|item| item.start <= span.start && span.end <= item.end)
            {
                continue;
            }
            let typed = (self.typed_parameters.lock())
                .ok()
                .and_then(|typed| typed.get(&id).cloned());
            match (typed, &hook) {
                (Some(field), Some(hook)) => {
                    let scalars = [
                        None,
                        Some(ScalarValue::from(id.as_str())),
                        Some(number(span.start.line)),
                        Some(number(span.start.column)),
                    ];
                    let scalars: Vec<Option<&ScalarValue>> =
                        scalars.iter().map(Option::as_ref).collect();
                    hook.return_field_from_args(ReturnFieldArgs {
                        arg_fields: &[
                            field,
                            Arc::clone(&text),
                            Arc::clone(&place),
                            Arc::clone(&place),
                        ],
                        scalar_arguments: &scalars,
                    })?;
                }
                (Some(_), None) => {}
                (None, _) => {
                    if let Ok(mut typed) = self.typed_parameters.lock() {
                        typed.insert(id, plain(DataType::Utf8));
                    }
                }
            }
        }
        Ok(())
    }

    /// strata: Postgres's refusal of the parameters any_parameter kept, once the statement is
    /// planned, as other mistakes come first (`$1 IS NULL, nosuch`): one a later context typed
    /// (`pg_typeof($1), $1 + 1.5`), at the place it was unknown (check_variable_parameters,
    /// 42P08 by server.rs); else the first of them, without a place (exec_parse_message, 42P18).
    pub(crate) fn unknown_parameters_refused(&self) -> Result<()> {
        let unknown = (self.unknown_parameters.lock())
            .map(|mut unknown| std::mem::take(&mut *unknown))
            .unwrap_or_default();
        let typed = |id: &String| {
            (self.typed_parameters.lock()).is_ok_and(|typed| typed.contains_key(id))
        };
        if let Some((id, span)) = unknown.iter().find(|(id, _)| typed(id)) {
            let message = format!("could not determine data type of parameter {id}");
            let diagnostic = Diagnostic::new_error(
                &message,
                datafusion_common::Span::try_from_sqlparser_span(*span),
            );
            return plan_err!("{message}"; diagnostic=diagnostic);
        }
        let number = |id: &String| id[1..].parse::<usize>().unwrap_or(usize::MAX);
        match unknown.iter().map(|(id, _)| id).min_by_key(|id| number(id)) {
            Some(id) => plan_err!("could not determine data type of parameter {id}"),
            None => Ok(()),
        }
    }
}

/// strata: a NULL literal.
fn is_null(e: &Expr) -> bool {
    matches!(unaliased(e), Expr::Literal(v, _) if v.is_null())
}

pub(crate) fn is_string(ty: &DataType) -> bool {
    matches!(ty, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}
