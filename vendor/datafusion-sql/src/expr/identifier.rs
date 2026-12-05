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

use arrow::datatypes::FieldRef;
use datafusion_common::datatype::DataTypeExt;
use datafusion_common::{
    Column, DFSchema, Result, Span, TableReference, assert_or_internal_err,
    ScalarValue, exec_datafusion_err, internal_err, not_impl_err, plan_datafusion_err, plan_err,
};
use datafusion_expr::expr::LambdaVariable;
use datafusion_expr::planner::PlannerResult;
use datafusion_expr::{Case, Expr};
use sqlparser::ast::{CaseWhen, Expr as SQLExpr, Ident, Spanned};
use std::sync::Arc;

use crate::planner::{ContextProvider, PlannerContext, SqlToRel};
use datafusion_expr::UNNAMED_TABLE;

/// strata: the one column named `name` that a join USING made in `schema`
/// (relation/join.rs merged_join).
fn using_column(schema: &DFSchema, name: &str) -> Option<Column> {
    let mut found = (schema.columns_with_unqualified_name(name).into_iter())
        .filter(crate::relation::join::is_using);
    let column = found.next()?;
    found.next().is_none().then_some(column)
}

impl<S: ContextProvider> SqlToRel<'_, S> {
    pub(super) fn sql_identifier_to_expr(
        &self,
        id: Ident,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let id_span = id.span;
        if id.value.starts_with('@') && id.quote_style.is_none() {
            // TODO: figure out if ScalarVariables should be insensitive.
            let var_names = vec![id.value];
            let field = self
                .context_provider
                .get_variable_field(&var_names)
                .or_else(|| {
                    self.context_provider
                        .get_variable_type(&var_names)
                        .map(|ty| ty.into_nullable_field_ref())
                })
                .ok_or_else(|| {
                    plan_datafusion_err!("variable {var_names:?} has no type information")
                })?;
            Ok(Expr::ScalarVariable(field, var_names))
        } else {
            // Don't use `col()` here because it will try to
            // interpret names with '.' as if they were
            // compound identifiers, but this is not a compound
            // identifier. (e.g. it is "foo.bar" not foo.bar)
            let normalize_ident = self.ident_normalizer.normalize(id);

            // lambdas parameters have higher precedence
            if let Some(field) = planner_context.lambda_parameters().get(&normalize_ident)
            {
                let mut lambda_var =
                    LambdaVariable::new(normalize_ident, Some(Arc::clone(field)));
                if self.options.collect_spans
                    && let Some(span) = Span::try_from_sqlparser_span(id_span)
                {
                    lambda_var.spans_mut().add_span(span);
                }
                return Ok(Expr::LambdaVariable(lambda_var));
            }

            // strata: a column a join USING made, before its tables' of the name, as Postgres
            // reads it (relation/join.rs merged_join).
            if let Some(mut column) = using_column(schema, &normalize_ident) {
                if self.options.collect_spans
                    && let Some(span) = Span::try_from_sqlparser_span(id_span)
                {
                    column.spans_mut().add_span(span);
                }
                return Ok(Expr::Column(column));
            }

            // Check for qualified field with unqualified name
            if let Ok((qualifier, _)) =
                schema.qualified_field_with_unqualified_name(normalize_ident.as_str())
            {
                let mut column = Column::new(
                    qualifier.filter(|q| q.table() != UNNAMED_TABLE).cloned(),
                    normalize_ident,
                );
                if self.options.collect_spans
                    && let Some(span) = Span::try_from_sqlparser_span(id_span)
                {
                    column.spans_mut().add_span(span);
                }
                return Ok(Expr::Column(column));
            }

            // Check the outer query schema
            for outer in planner_context.outer_schemas_iter() {
                // strata: a column a join USING made there, as above.
                let using = using_column(outer, &normalize_ident).and_then(|c| {
                    let field =
                        outer.field_with_qualified_name(c.relation.as_ref()?, &c.name);
                    Some((c.relation.clone(), Arc::clone(field.ok()?)))
                });
                let found = using.map(Ok).unwrap_or_else(|| {
                    outer
                        .qualified_field_with_unqualified_name(normalize_ident.as_str())
                        .map(|(q, f)| (q.cloned(), Arc::clone(f)))
                });
                if let Ok((qualifier, field)) = found {
                    // Found an exact match on a qualified name in the outer plan schema, so this is an outer reference column
                    // strata: with its place, as columns have theirs: a refusal of the
                    // reference points at it (lateral.rs).
                    let mut column = Column::new(qualifier, field.name());
                    if self.options.collect_spans
                        && let Some(span) = Span::try_from_sqlparser_span(id_span)
                    {
                        column.spans_mut().add_span(span);
                    }
                    return Ok(Expr::OuterReferenceColumn(field, column));
                }
            }

            // strata: a relation's name where no column has it is the whole row, a record of
            // its columns (transformWholeRowRef).
            if schema
                .fields_with_unqualified_name(&normalize_ident)
                .is_empty()
                && let Some(row) = self.whole_row(schema, &normalize_ident)
            {
                return Ok(row);
            }

            // Default case
            let mut column = Column::new_unqualified(normalize_ident);
            if self.options.collect_spans
                && let Some(span) = Span::try_from_sqlparser_span(id_span)
            {
                column.spans_mut().add_span(span);
            }
            Ok(Expr::Column(column))
        }
    }

    /// strata: the record of the columns of the relation `name` in `schema`, in their order;
    /// None where no relation has the name.
    fn whole_row(&self, schema: &DFSchema, name: &str) -> Option<Expr> {
        let named_struct = self.context_provider.get_function_meta("named_struct")?;
        let args: Vec<Expr> = schema
            .iter()
            .filter(|(q, _)| q.is_some_and(|q| q.table() == name))
            .flat_map(|(q, f)| {
                [
                    Expr::Literal(ScalarValue::Utf8(Some(f.name().clone())), None),
                    Expr::Column(Column::new(q.cloned(), f.name())),
                ]
            })
            .collect();
        (!args.is_empty()).then(|| {
            Expr::ScalarFunction(datafusion_expr::expr::ScalarFunction::new_udf(
                named_struct,
                args,
            ))
        })
    }

    pub(crate) fn sql_compound_identifier_to_expr(
        &self,
        ids: Vec<Ident>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        assert_or_internal_err!(ids.len() >= 2, "Not a compound identifier: {ids:?}");

        let ids_span = Span::union_iter(
            ids.iter()
                .filter_map(|id| Span::try_from_sqlparser_span(id.span)),
        );

        if ids[0].value.starts_with('@') && ids[0].quote_style.is_none() {
            let var_names: Vec<_> = ids
                .into_iter()
                .map(|id| self.ident_normalizer.normalize(id))
                .collect();
            let field = self
                .context_provider
                .get_variable_field(&var_names)
                .or_else(|| {
                    self.context_provider
                        .get_variable_type(&var_names)
                        .map(|ty| ty.into_nullable_field_ref())
                })
                .ok_or_else(|| {
                    exec_datafusion_err!("variable {var_names:?} has no type information")
                })?;
            Ok(Expr::ScalarVariable(field, var_names))
        } else {
            let ids = ids
                .into_iter()
                .map(|id| self.ident_normalizer.normalize(id))
                .collect::<Vec<_>>();

            let search_result = search_dfschema(&ids, schema);
            match search_result {
                // Found matching field with spare identifier(s) for nested field(s) in structure
                Some((field, qualifier, nested_names)) if !nested_names.is_empty() => {
                    // Found matching field with spare identifier(s) for nested field(s) in structure
                    for planner in self.context_provider.get_expr_planners() {
                        if let Ok(planner_result) = planner.plan_compound_identifier(
                            field,
                            qualifier,
                            nested_names,
                        ) {
                            match planner_result {
                                PlannerResult::Planned(expr) => {
                                    return Ok(expr);
                                }
                                PlannerResult::Original(_args) => {}
                            }
                        }
                    }
                    plan_err!("could not parse compound identifier from {ids:?}")
                }
                // Found matching field with no spare identifier(s)
                Some((field, qualifier, _nested_names)) => {
                    let mut column = Column::from((qualifier, field));
                    if self.options.collect_spans
                        && let Some(span) = ids_span
                    {
                        column.spans_mut().add_span(span);
                    }
                    Ok(Expr::Column(column))
                }
                None => {
                    // Return default where use all identifiers to not have a nested field
                    // this len check is because at 5 or more identifiers will have to have a nested field
                    if ids.len() >= 5 {
                        not_impl_err!("compound identifier: {ids:?}")
                    } else {
                        // Check the outer_query_schema and try to find a match
                        for outer in planner_context.outer_schemas_iter() {
                            let search_result = search_dfschema(&ids, outer);
                            let result = match search_result {
                                // Found matching field with spare identifier(s) for nested field(s) in structure
                                Some((field, qualifier, nested_names))
                                    if !nested_names.is_empty() =>
                                {
                                    // TODO: remove this when we have support for nested identifiers for OuterReferenceColumn
                                    not_impl_err!(
                                        "Nested identifiers are not yet supported for OuterReferenceColumn {}",
                                        Column::from((qualifier, field))
                                            .quoted_flat_name()
                                    )
                                }
                                // Found matching field with no spare identifier(s)
                                Some((field, qualifier, _nested_names)) => {
                                    // Found an exact match on a qualified name in the outer plan schema, so this is an outer reference column
                                    // strata: with its place (lateral.rs).
                                    let mut column = Column::from((qualifier, field));
                                    if self.options.collect_spans
                                        && let Some(span) = ids_span
                                    {
                                        column.spans_mut().add_span(span);
                                    }
                                    Ok(Expr::OuterReferenceColumn(Arc::clone(field), column))
                                }
                                // Found no matching field, will return a default
                                None => continue,
                            };
                            return result;
                        }
                        // Safe unwrap as column name can never be empty or exceed the bounds
                        let (relation, column_name) =
                            form_identifier(&ids[0..ids.len()]).unwrap();
                        let mut column = Column::new(relation, column_name);
                        if self.options.collect_spans
                            && let Some(span) = ids_span
                        {
                            column.spans_mut().add_span(span);
                        }
                        Ok(Expr::Column(column))
                    }
                }
            }
        }
    }

    pub(super) fn sql_case_identifier_to_expr(
        &self,
        operand: Option<Box<SQLExpr>>,
        conditions: Vec<CaseWhen>,
        else_result: Option<Box<SQLExpr>>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let searched = operand.is_none();
        let expr = if let Some(e) = operand {
            Some(Box::new(self.sql_expr_to_logical_expr(
                *e,
                schema,
                planner_context,
            )?))
        } else {
            None
        };
        // strata: an unknown operand is text, as transformCaseExpr makes it before comparing it
        // with each WHEN's value: `CASE '$5' WHEN m` is `text = money` (42883), not a money.
        let expr = expr.map(|e| match crate::values::is_unknown(&e) {
            true => Box::new(datafusion_expr::cast(*e, arrow::datatypes::DataType::Utf8)),
            false => e,
        });
        let then_spans: Vec<_> = conditions.iter().map(|c| c.result.span()).collect();
        let else_span = else_result.as_ref().map(|e| e.span());
        let when_then_expr = conditions
            .into_iter()
            .map(|e| {
                // strata: a searched CASE's conditions are conditions (select.rs).
                let when = match searched {
                    true => {
                        self.tested(e.condition, "CASE/WHEN", schema, planner_context)?
                    }
                    false => self.sql_expr_to_logical_expr(
                        e.condition,
                        schema,
                        planner_context,
                    )?,
                };
                Ok((
                    Box::new(when),
                    Box::new(self.sql_expr_to_logical_expr(
                        e.result,
                        schema,
                        planner_context,
                    )?),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let else_expr = if let Some(e) = else_result {
            Some(Box::new(self.sql_expr_to_logical_expr(
                *e,
                schema,
                planner_context,
            )?))
        } else {
            None
        };

        // strata: unknown literals among the results are of the others' type, as Postgres's
        // (select_common_type): `CASE WHEN c THEN i ELSE '2 hours' END` is an interval. Postgres
        // takes ELSE's first.
        let items = (else_expr.as_deref().zip(else_span))
            .into_iter()
            .chain((when_then_expr.iter().map(|(_, then)| then.as_ref())).zip(then_spans))
            .map(|(e, span)| crate::values::Item::of(e, schema, Some(span)))
            .collect::<Option<Vec<_>>>();
        let ty = self.common_type_of("CASE", items, || {
            crate::values::common_type(
                (when_then_expr.iter())
                    .map(|(_, then)| then.as_ref())
                    .chain(else_expr.as_deref()),
                schema,
            )
        })?;
        let param = self.parameter_common(
            (when_then_expr.iter().map(|(_, then)| then.as_ref()))
                .chain(else_expr.as_deref()),
            &ty,
            schema,
        )?;
        let common = |e: Expr| match crate::values::is_untyped_parameter(&e) {
            true => crate::values::as_common(e, &param),
            false => crate::values::as_common(e, &ty),
        };
        let when_then_expr: Vec<_> = (when_then_expr.into_iter())
            .map(|(when, then)| (when, Box::new(common(*then))))
            .collect();
        let else_expr = else_expr.map(|e| Box::new(common(*e)));
        // strata: varchar or bpchar where that is the results' common type, which DataFusion's
        // CASE gives as text; a bpchar result of text or varchar without its trailing spaces. Of
        // the length all results have, which a missing ELSE (NULL) has not.
        let fields: Vec<Option<FieldRef>> = (else_expr.iter())
            .chain(when_then_expr.iter().map(|(_, then)| then))
            .map(|e| match crate::values::is_unknown(e) {
                true => None,
                false => crate::values::Item::of(e, schema, None).map(|i| i.field),
            })
            .collect();
        // Of arrays, their elements' (an array of it).
        let elements = (crate::values::common_string(&fields).is_none())
            .then(|| crate::values::element_fields(&fields))
            .flatten();
        let Some((to, _)) =
            crate::values::common_string(elements.as_deref().unwrap_or(&fields))
        else {
            let case = Expr::Case(Case::new(expr, when_then_expr, else_expr));
            // An oid, a money, a timetz or an oid alias type's (`::regtype`), which DataFusion's
            // CASE gives unmarked.
            return Ok(
                match ty.as_deref().is_some_and(|f| {
                    crate::values::is_oid(f)
                        || crate::values::is_money(f)
                        || crate::values::is_timetz(f)
                }) || crate::values::reg_item(std::slice::from_ref(&ty)).is_some()
                {
                    true => self.as_typed(case, &ty),
                    false => case,
                },
            );
        };
        let item = |e: Box<Expr>| Box::new(self.string_item(*e, to, schema));
        let when_then_expr = (when_then_expr.into_iter())
            .map(|(when, then)| (when, item(then)))
            .collect();
        let len = match else_expr {
            Some(_) => crate::values::common_len(&fields),
            None => -1,
        };
        let case = Expr::Case(Case::new(expr, when_then_expr, else_expr.map(item)));
        Ok(match (to, elements) {
            // json, jsonb, uuid and jsonpath are text marked as theirs.
            (crate::values::Str::Text, _) => self.as_typed(case, &ty),
            (to, Some(_)) => self.as_string_list(case, to, len),
            (to, None) => self.as_string(case, to, len, schema),
        })
    }
}

// (relation, column name)
fn form_identifier(idents: &[String]) -> Result<(Option<TableReference>, &String)> {
    match idents.len() {
        1 => Ok((None, &idents[0])),
        2 => Ok((
            Some(TableReference::Bare {
                table: idents[0].clone().into(),
            }),
            &idents[1],
        )),
        3 => Ok((
            Some(TableReference::Partial {
                schema: idents[0].clone().into(),
                table: idents[1].clone().into(),
            }),
            &idents[2],
        )),
        4 => Ok((
            Some(TableReference::Full {
                catalog: idents[0].clone().into(),
                schema: idents[1].clone().into(),
                table: idents[2].clone().into(),
            }),
            &idents[3],
        )),
        _ => internal_err!("Incorrect number of identifiers: {}", idents.len()),
    }
}

fn search_dfschema<'ids, 'schema>(
    ids: &'ids [String],
    schema: &'schema DFSchema,
) -> Option<(
    &'schema FieldRef,
    Option<&'schema TableReference>,
    &'ids [String],
)> {
    generate_schema_search_terms(ids).find_map(|(qualifier, column, nested_names)| {
        let qualifier_and_field = schema
            .qualified_field_with_name(qualifier.as_ref(), column)
            .ok();
        qualifier_and_field.map(|(qualifier, field)| (field, qualifier, nested_names))
    })
}

// Possibilities we search with, in order from top to bottom for each len:
//
// len = 2:
// 1. (table.column)
// 2. (column).nested
//
// len = 3:
// 1. (schema.table.column)
// 2. (table.column).nested
// 3. (column).nested1.nested2
//
// len = 4:
// 1. (catalog.schema.table.column)
// 2. (schema.table.column).nested1
// 3. (table.column).nested1.nested2
// 4. (column).nested1.nested2.nested3
//
// len = 5:
// 1. (catalog.schema.table.column).nested
// 2. (schema.table.column).nested1.nested2
// 3. (table.column).nested1.nested2.nested3
// 4. (column).nested1.nested2.nested3.nested4
//
// len > 5:
// 1. (catalog.schema.table.column).nested[.nestedN]+
// 2. (schema.table.column).nested1.nested2[.nestedN]+
// 3. (table.column).nested1.nested2.nested3[.nestedN]+
// 4. (column).nested1.nested2.nested3.nested4[.nestedN]+
fn generate_schema_search_terms(
    ids: &[String],
) -> impl Iterator<Item = (Option<TableReference>, &String, &[String])> {
    // Take at most 4 identifiers to form a Column to search with
    // - 1 for the column name
    // - 0 to 3 for the TableReference
    let bound = ids.len().min(4);
    // Search terms from most specific to least specific
    (0..bound).rev().map(|i| {
        let nested_names_index = i + 1;
        let qualifier_and_column = &ids[0..nested_names_index];
        // Safe unwrap as qualifier_and_column can never be empty or exceed the bounds
        let (relation, column_name) = form_identifier(qualifier_and_column).unwrap();
        (relation, column_name, &ids[nested_names_index..])
    })
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    // testing according to documentation of generate_schema_search_terms function
    // where it ensures generated search terms are in correct order with correct values
    fn test_generate_schema_search_terms() -> Result<()> {
        type ExpectedItem = (
            Option<TableReference>,
            &'static str,
            &'static [&'static str],
        );
        fn assert_vec_eq(
            expected: Vec<ExpectedItem>,
            actual: Vec<(Option<TableReference>, &String, &[String])>,
        ) {
            for (expected, actual) in expected.into_iter().zip(actual) {
                assert_eq!(expected.0, actual.0, "qualifier");
                assert_eq!(expected.1, actual.1, "column name");
                assert_eq!(expected.2, actual.2, "nested names");
            }
        }

        let actual = generate_schema_search_terms(&[]).collect::<Vec<_>>();
        assert!(actual.is_empty());

        let ids = vec!["a".to_string()];
        let actual = generate_schema_search_terms(&ids).collect::<Vec<_>>();
        let expected: Vec<ExpectedItem> = vec![(None, "a", &[])];
        assert_vec_eq(expected, actual);

        let ids = vec!["a".to_string(), "b".to_string()];
        let actual = generate_schema_search_terms(&ids).collect::<Vec<_>>();
        let expected: Vec<ExpectedItem> = vec![
            (Some(TableReference::bare("a")), "b", &[]),
            (None, "a", &["b"]),
        ];
        assert_vec_eq(expected, actual);

        let ids = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        let actual = generate_schema_search_terms(&ids).collect::<Vec<_>>();
        let expected: Vec<ExpectedItem> = vec![
            (Some(TableReference::partial("a", "b")), "c", &[]),
            (Some(TableReference::bare("a")), "b", &["c"]),
            (None, "a", &["b", "c"]),
        ];
        assert_vec_eq(expected, actual);

        let ids = vec![
            "a".to_string(),
            "b".to_string(),
            "c".to_string(),
            "d".to_string(),
        ];
        let actual = generate_schema_search_terms(&ids).collect::<Vec<_>>();
        let expected: Vec<ExpectedItem> = vec![
            (Some(TableReference::full("a", "b", "c")), "d", &[]),
            (Some(TableReference::partial("a", "b")), "c", &["d"]),
            (Some(TableReference::bare("a")), "b", &["c", "d"]),
            (None, "a", &["b", "c", "d"]),
        ];
        assert_vec_eq(expected, actual);

        let ids = vec![
            "a".to_string(),
            "b".to_string(),
            "c".to_string(),
            "d".to_string(),
            "e".to_string(),
        ];
        let actual = generate_schema_search_terms(&ids).collect::<Vec<_>>();
        let expected: Vec<ExpectedItem> = vec![
            (Some(TableReference::full("a", "b", "c")), "d", &["e"]),
            (Some(TableReference::partial("a", "b")), "c", &["d", "e"]),
            (Some(TableReference::bare("a")), "b", &["c", "d", "e"]),
            (None, "a", &["b", "c", "d", "e"]),
        ];
        assert_vec_eq(expected, actual);

        let ids = vec![
            "a".to_string(),
            "b".to_string(),
            "c".to_string(),
            "d".to_string(),
            "e".to_string(),
            "f".to_string(),
        ];
        let actual = generate_schema_search_terms(&ids).collect::<Vec<_>>();
        let expected: Vec<ExpectedItem> = vec![
            (Some(TableReference::full("a", "b", "c")), "d", &["e", "f"]),
            (
                Some(TableReference::partial("a", "b")),
                "c",
                &["d", "e", "f"],
            ),
            (Some(TableReference::bare("a")), "b", &["c", "d", "e", "f"]),
            (None, "a", &["b", "c", "d", "e", "f"]),
        ];
        assert_vec_eq(expected, actual);

        Ok(())
    }

    #[test]
    fn test_form_identifier() -> Result<()> {
        let err = form_identifier(&[]).expect_err("empty identifiers didn't fail");
        let expected = "Internal error: Incorrect number of identifiers: 0.\n\
         This issue was likely caused by a bug in DataFusion's code. Please help us to resolve this \
         by filing a bug report in our issue tracker: https://github.com/apache/datafusion/issues";
        assert!(expected.starts_with(&err.strip_backtrace()));

        let ids = vec!["a".to_string()];
        let (qualifier, column) = form_identifier(&ids)?;
        assert_eq!(qualifier, None);
        assert_eq!(column, "a");

        let ids = vec!["a".to_string(), "b".to_string()];
        let (qualifier, column) = form_identifier(&ids)?;
        assert_eq!(qualifier, Some(TableReference::bare("a")));
        assert_eq!(column, "b");

        let ids = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        let (qualifier, column) = form_identifier(&ids)?;
        assert_eq!(qualifier, Some(TableReference::partial("a", "b")));
        assert_eq!(column, "c");

        let ids = vec![
            "a".to_string(),
            "b".to_string(),
            "c".to_string(),
            "d".to_string(),
        ];
        let (qualifier, column) = form_identifier(&ids)?;
        assert_eq!(qualifier, Some(TableReference::full("a", "b", "c")));
        assert_eq!(column, "d");

        let err = form_identifier(&[
            "a".to_string(),
            "b".to_string(),
            "c".to_string(),
            "d".to_string(),
            "e".to_string(),
        ])
        .expect_err("too many identifiers didn't fail");
        let expected = "Internal error: Incorrect number of identifiers: 5.\n\
         This issue was likely caused by a bug in DataFusion's code. Please help us to resolve this \
         by filing a bug report in our issue tracker: https://github.com/apache/datafusion/issues";
        assert!(expected.starts_with(&err.strip_backtrace()));

        Ok(())
    }
}
