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

use arrow::datatypes::{DataType, Field, FieldRef, IntervalUnit, TimeUnit};
use datafusion_expr::planner::{
    PlannerResult, RawBinaryExpr, RawDictionaryExpr, RawFieldAccessExpr,
};
use sqlparser::ast::{
    AccessExpr, ArrayElemTypeDef, BinaryOperator, CastFormat, CastKind, CeilFloorKind,
    DataType as SQLDataType, DateTimeField, DictionaryField, Expr as SQLExpr,
    ExprWithAlias as SQLExprWithAlias, JsonPath, MapEntry, Spanned, StructField,
    Subscript, TrimWhereField, TypedString, Value, ValueWithSpan,
};
use sqlparser::tokenizer::Span;

use datafusion_common::{
    DFSchema, Result, ScalarValue, internal_datafusion_err, internal_err, not_impl_err,
    plan_err,
};

use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::expr::SetQuantifier;
use datafusion_expr::expr::{InList, WildcardOptions};
use datafusion_expr::{
    Between, BinaryExpr, Cast, Expr, ExprSchemable, GetFieldAccess, Like, Literal,
    Operator, TryCast, lit, when,
};

use crate::planner::{ContextProvider, PlannerContext, SqlToRel};
use datafusion_functions_nested::expr_fn::{
    array_has, array_max, array_min, array_position, cardinality,
};

mod binary_op;
mod function;
mod grouping_set;
mod identifier;
mod order_by;
mod subquery;
mod substring;
mod unary_op;
mod value;

impl<S: ContextProvider> SqlToRel<'_, S> {
    pub(crate) fn sql_expr_to_logical_expr_with_alias(
        &self,
        sql: SQLExprWithAlias,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let mut expr =
            self.sql_expr_to_logical_expr(sql.expr, schema, planner_context)?;
        if let Some(alias) = sql.alias {
            expr = expr.alias(alias.value);
        }
        Ok(expr)
    }
    pub(crate) fn sql_expr_to_logical_expr(
        &self,
        sql: SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        enum StackEntry {
            SQLExpr(Box<SQLExpr>),
            // strata: with its operands' places, an AND's or OR's, and their explicit
            // collations where both have one (explicit_collation).
            Operator(
                BinaryOperator,
                Span,
                Span,
                Option<(sqlparser::ast::ObjectName, sqlparser::ast::ObjectName)>,
            ),
        }

        // Virtual stack machine to convert SQLExpr to Expr
        // This allows visiting the expr tree in a depth-first manner which
        // produces expressions in postfix notations, i.e. `a + b` => `a b +`.
        // See https://github.com/apache/datafusion/issues/1444
        let mut stack = vec![StackEntry::SQLExpr(Box::new(sql))];
        let mut eval_stack = vec![];

        while let Some(entry) = stack.pop() {
            match entry {
                StackEntry::SQLExpr(sql_expr) => {
                    match *sql_expr {
                        // strata: Postgres's `(a, b) OVERLAPS (c, d)`, overlaps(a, b, c, d),
                        // where it is registered (datefns.rs).
                        SQLExpr::BinaryOp {
                            left,
                            op: BinaryOperator::Overlaps,
                            right,
                        } if self.context_provider.get_function_meta("overlaps").is_some() => {
                            let overlaps = self
                                .context_provider
                                .get_function_meta("overlaps")
                                .expect("checked above");
                            let mut args = Vec::with_capacity(4);
                            let mut spans = Vec::with_capacity(4);
                            for (side, name) in [(*left, "left"), (*right, "right")] {
                                let SQLExpr::Tuple(pair) = side else {
                                    return plan_err!(
                                        "wrong number of parameters on {name} side of OVERLAPS expression"
                                    );
                                };
                                if pair.len() != 2 {
                                    return plan_err!(
                                        "wrong number of parameters on {name} side of OVERLAPS expression"
                                    );
                                }
                                for e in pair {
                                    spans.push(e.span());
                                    args.push(self.sql_expr_to_logical_expr(
                                        e,
                                        schema,
                                        planner_context,
                                    )?);
                                }
                            }
                            // Postgres's resolution of pg_catalog.overlaps, refused at
                            // OVERLAPS, before the right side.
                            let (args, _) = self.resolved_call(
                                "pg_catalog.overlaps",
                                spans[2],
                                Some("overlaps"),
                                args,
                                &spans,
                                schema,
                            )?;
                            eval_stack.push(Expr::ScalarFunction(ScalarFunction::new_udf(
                                overlaps, args,
                            )));
                        }
                        // strata: Postgres's comparison of two row constructors, pair by pair
                        // (make_row_comparison_op).
                        SQLExpr::BinaryOp { left, op, right }
                            if row_compared(&op)
                                && row_items(&left).is_some()
                                && row_items(&right).is_some() =>
                        {
                            let (l, r) = (left.span(), right.span());
                            let a = row_items(&left).expect("checked above");
                            let b = row_items(&right).expect("checked above");
                            if a.len() != b.len() {
                                let words = "unequal number of entries in row expressions";
                                let between = datafusion_common::Span::try_from_sqlparser_span(
                                    Span::new(l.end, r.start),
                                );
                                return plan_err!(
                                    "{words}";
                                    diagnostic=datafusion_common::Diagnostic::new_error(words, between)
                                );
                            }
                            stack.push(StackEntry::SQLExpr(Box::new(row_comparison(op, a, b))));
                        }
                        SQLExpr::BinaryOp { left, op, right } => {
                            // Note the order that we push the entries to the stack
                            // is important. We want to visit the left node first.
                            let collations =
                                explicit_collation(&left).zip(explicit_collation(&right));
                            stack.push(StackEntry::Operator(
                                op,
                                left.span(),
                                right.span(),
                                collations.map(|(l, r)| (l.clone(), r.clone())),
                            ));
                            stack.push(StackEntry::SQLExpr(right));
                            stack.push(StackEntry::SQLExpr(left));
                        }
                        _ => {
                            let expr = self.sql_expr_to_logical_expr_internal(
                                *sql_expr,
                                schema,
                                planner_context,
                            )?;
                            eval_stack.push(expr);
                        }
                    }
                }
                StackEntry::Operator(op, left_span, right_span, collations) => {
                    let right = eval_stack.pop().unwrap();
                    let left = eval_stack.pop().unwrap();
                    // strata: Postgres refuses two explicit collations an operator meets that
                    // differ, at the right one (merge_collation_state), once both are known.
                    if let Some((l, r)) = collations
                        && self.collation_name(&l).0 != self.collation_name(&r).0
                    {
                        self.collated(&right, &r, Some(&l), schema)?;
                    }
                    // strata: AND's and OR's operands are conditions, as Postgres's
                    // (transformAExprAnd): `'true' AND t`, and `i AND t` refused at i.
                    let (left, right) = match &op {
                        BinaryOperator::And | BinaryOperator::Or => {
                            let what = op.to_string();
                            (
                                self.condition(left, schema, &what, left_span)?,
                                self.condition(right, schema, &what, right_span)?,
                            )
                        }
                        _ => (left, right),
                    };
                    let expr = self.build_logical_expr(
                        op,
                        left,
                        right,
                        schema,
                        Some(left_span),
                    )?;
                    eval_stack.push(expr);
                }
            }
        }

        assert_eq!(1, eval_stack.len());
        let expr = eval_stack.pop().unwrap();
        Ok(expr)
    }

    /// strata: `left op right`, its unknown literals read as Postgres reads them (read_unknown),
    /// and a comparison of two types Postgres has no operator of refused as soon as it is planned
    /// (values.rs, compared_types), pointing at the operator: the word after `after`'s span.
    fn compared(
        &self,
        left: Expr,
        op: Operator,
        right: Expr,
        schema: &DFSchema,
        after: Option<(Span, String)>,
    ) -> Result<Expr> {
        let (left, right) = read_unknown(left, op, right, schema);
        // Records of as many columns only (record_eq, record_cmp), as Postgres refuses them.
        if let (Ok(DataType::Struct(l)), Ok(DataType::Struct(r))) =
            (left.get_type(schema), right.get_type(schema))
            && l.len() != r.len()
            && !matches!(op, Operator::IsDistinctFrom | Operator::IsNotDistinctFrom)
        {
            return plan_err!("cannot compare record types with different numbers of columns");
        }
        let left = self.array_of(left, &right, schema);
        let right = self.array_of(right, &left, schema);
        // A parameter of no type yet next to a varchar a text: varchar has no operators of its
        // own, text's take it (`$1 = vc`, texteq), where DataFusion would type it the varchar.
        let text_of = |e: &Expr, other: &Expr| {
            crate::values::is_untyped_parameter(e)
                && other
                    .unnamed_field(schema)
                    .is_ok_and(|f| crate::values::is_varchar(&f))
        };
        let text = |e: Expr, yes: bool| match yes {
            true => {
                crate::values::as_common(e, &Some(crate::values::plain(DataType::Utf8)))
            }
            false => e,
        };
        let (l, r) = (text_of(&left, &right), text_of(&right, &left));
        let (left, right) = (text(left, l), text(right, r));
        // `x IS DISTINCT FROM NULL` is Postgres's `x IS NOT NULL`, of any type (transformAExprDistinct).
        let null = |e: &Expr| matches!(e, Expr::Literal(v, _) if v.is_null());
        let distinct =
            matches!(op, Operator::IsDistinctFrom | Operator::IsNotDistinctFrom);
        if !(distinct && (null(&left) || null(&right)))
            && matches!(
                op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom
            )
        {
            let words = match op {
                Operator::IsDistinctFrom | Operator::IsNotDistinctFrom => "=".to_owned(),
                Operator::NotEq => "<>".to_owned(),
                op => op.to_string(),
            };
            // Operands of no type yet (a column that does not exist) are refused later, in
            // DataFusion's words and place.
            if let (Some(l), Some(r)) = (
                crate::values::Item::of(&left, schema, None),
                crate::values::Item::of(&right, schema, None),
            ) {
                self.compared_types(&words, l, r, after)?;
            }
        }
        Ok(Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left),
            op,
            Box::new(right),
        )))
    }

    /// strata: the array of `x op ANY (array)` or ALL: an unknown literal read as an array of
    /// `x`'s type, as Postgres reads it (`i = ANY('{1,2}')`), and `x` compared with its elements
    /// as `x op element` is (compared).
    fn elements_compared(
        &self,
        x: &Expr,
        op: &BinaryOperator,
        array: Expr,
        schema: &DFSchema,
        x_span: Span,
    ) -> Result<Expr> {
        // strata: the array of a text type strata marks (uuid, macaddr, bit, …), which its
        // elements' input reads, as Postgres reads the unknown as x's array type.
        // A cast's field keeps its operand's marks (Expr::to_field), so the list is marked by
        // strata_typed too, for compared_types below.
        // A cidr's is an inet[]: the comparison is inet's (values::compared_as).
        let marked_list = crate::values::Item::of(x, schema, None).and_then(|x| {
            let element = crate::values::compared_as(&x.field);
            // A "char"'s, whose elements charin reads (`c = ANY ('{abc}')` is of 'a').
            let mark = match element.metadata().contains_key("strata.pg_char") {
                true => "\"char\"[]".to_owned(),
                false => format!("{}[]", element.metadata().get("strata.pg_type")?),
            };
            let list = Field::new("", DataType::new_list(DataType::Utf8, true), true)
                .with_metadata([("strata.pg_type".to_owned(), mark.clone())].into());
            crate::values::typed_list_element(&list)
                .filter(|element| element.data_type() == &DataType::Utf8)
                .map(|_| (Arc::new(list), mark))
        });
        let array = match (
            crate::values::is_unknown(&array),
            crate::values::pg_type_of(x, schema),
        ) {
            (true, Some(_)) if let Some((list, mark)) = marked_list => self.typed_as(
                Expr::Cast(Cast::new_from_field(Box::new(array), list)),
                &mark,
            ),
            (true, Some(ty)) => datafusion_expr::cast(
                array,
                DataType::List(Arc::new(Field::new_list_field(ty, true))),
            ),
            // Both unknown, Postgres resolves them as text (`'a' = ANY('{a,b}')`).
            (true, None) if crate::values::is_unknown(x) => datafusion_expr::cast(
                array,
                DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
            ),
            _ => self.decimals_as_numeric(array, schema)?,
        };
        if let Ok((_, field)) = array.to_field(schema)
            && let DataType::List(element) = field.data_type()
            && let Some(x) = crate::values::Item::of(x, schema, None)
        {
            // A json[]'s, jsonb[]'s, uuid[]'s or jsonpath[]'s elements are of that type.
            let element = crate::values::typed_list_element(&field)
                .unwrap_or_else(|| Arc::clone(element));
            self.compared_types(
                &op.to_string(),
                x,
                crate::values::Item::field(element, None),
                Some((x_span, op.to_string())),
            )?;
        }
        Ok(array)
    }

    /// strata: `x op ANY (array)`, ALL where `all`, of a geometric `x` or array, compared by
    /// the geometric operator Postgres resolves (strata_geo_array_op, strata's geo_ops.rs), as
    /// elements_compared has found it: array_has and array_min would compare the texts. The
    /// operands' types are its literals: a worker's plan (datafusion-proto) has a constant
    /// array's field without its element's mark. None of the others.
    fn geometric_array_op(
        &self,
        x: &Expr,
        op: &BinaryOperator,
        all: bool,
        array: &Expr,
        schema: &DFSchema,
    ) -> Option<Expr> {
        let array_field = array.to_field(schema).ok().map(|(_, f)| f);
        let element = array_field.and_then(|f| crate::values::typed_list_element(&f));
        let x_field = crate::values::Item::of(x, schema, None).map(|item| item.field);
        let (x_type, element_type) = (geo_type(x_field.as_ref()), geo_type(element.as_ref()));
        if x_type.is_empty() && element_type.is_empty() {
            return None;
        }
        let udf = self.context_provider.get_function_meta("strata_geo_array_op")?;
        Some(Expr::ScalarFunction(ScalarFunction::new_udf(
            udf,
            vec![
                lit(op.to_string()),
                lit(all),
                x.clone(),
                array.clone(),
                lit(false),
                lit(x_type),
                lit(element_type),
            ],
        )))
    }

    /// strata: a numeric(p,s)[] `e` as a numeric[], whose elements DataFusion's array functions
    /// take a numeric of another scale with (numeric.rs); others as they are.
    pub(crate) fn decimals_as_numeric(&self, e: Expr, schema: &DFSchema) -> Result<Expr> {
        match e.get_type(schema) {
            Ok(DataType::List(item))
                if matches!(item.data_type(), DataType::Decimal128(..)) =>
            {
                Ok(crate::values::as_number(
                    e,
                    &crate::values::Number::Array,
                    &self.numeric_field()?,
                ))
            }
            _ => Ok(e),
        }
    }

    /// strata: the operand of IS [NOT] TRUE, FALSE or UNKNOWN, or a searched CASE's condition: a
    /// condition (select.rs).
    fn tested(
        &self,
        sql: SQLExpr,
        test: &str,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let span = sql.span();
        let expr = self.sql_expr_to_logical_expr(sql, schema, planner_context)?;
        self.condition(expr, schema, test, span)
    }

    /// strata: an unknown literal next to an array is that array, as Postgres reads it (`ia ||
    /// '{3}'`, `ia IN ('{1,2}')`, array_in refusing `'b'`), where DataFusion would append it or
    /// find no common type. An array strata marks (jsonb[], varchar(n)[]) reads it by
    /// strata_array_in of its type, as pgtypes.rs ArrayLiterals does for `=`: a cast's marks
    /// type coercion would drop where it casts again (IN, IS DISTINCT FROM).
    fn array_of(&self, e: Expr, other: &Expr, schema: &DFSchema) -> Expr {
        let Ok(field) = other.unnamed_field(schema) else {
            return e;
        };
        if !matches!(field.data_type(), DataType::List(_))
            || !crate::values::is_unknown(&e)
        {
            return e;
        }
        let marked = field.metadata().get("strata.pg_type");
        match (
            marked,
            self.context_provider.get_function_meta("strata_array_in"),
        ) {
            (Some(name), Some(array_in)) => {
                let (e, alias) = match e {
                    Expr::Alias(alias) => (*alias.expr, Some(alias.name)),
                    e => (e, None),
                };
                let e = Expr::ScalarFunction(ScalarFunction::new_udf(
                    array_in,
                    vec![e, lit(name.clone())],
                ));
                match alias {
                    Some(name) => e.alias(name),
                    None => e,
                }
            }
            _ => crate::values::as_common(
                e,
                &Some(crate::values::plain(field.data_type().clone())),
            ),
        }
    }

    /// strata: `left`'s place, before the operator, where the statement has it.
    fn build_logical_expr(
        &self,
        op: BinaryOperator,
        left: Expr,
        right: Expr,
        schema: &DFSchema,
        left_span: Option<Span>,
    ) -> Result<Expr> {
        // strata: a numeric(p,s)[] concatenated is a numeric[], as Postgres's result is; a
        // bpchar is concatenated as its text, without its trailing spaces (textcat), but to an
        // array as its elements' type (string_array_call).
        let list = |e: &Expr| matches!(e.get_type(schema), Ok(DataType::List(_)));
        let array_of = |e: Expr, other: &Expr| self.array_of(e, other, schema);
        let (left, right) = match op {
            BinaryOperator::StringConcat if list(&left) || list(&right) => {
                let (l, r) = (array_of(left.clone(), &right), array_of(right, &left));
                // An integer array and a numeric (`ARRAY[1] || 2.5`): a numeric[], their
                // common type (anycompatiblearray), which DataFusion's array_append lacks.
                let numeric = |e: &Expr| {
                    e.unnamed_field(schema).is_ok_and(|f| {
                        matches!(f.data_type(), DataType::Decimal128(..))
                            || crate::values::is_numeric_text(&f)
                    })
                };
                let integers = |e: &Expr| {
                    matches!(e.get_type(schema),
                        Ok(DataType::List(item)) if item.data_type().is_integer())
                };
                let as_numeric = |e: Expr, other: &Expr| -> Result<Expr> {
                    Ok(match integers(&e) && numeric(other) {
                        true => crate::values::as_number(
                            e,
                            &crate::values::Number::Array,
                            &self.numeric_field()?,
                        ),
                        false => e,
                    })
                };
                // A float array and a numeric constant (`float8[] || 2.5`): of the floats'
                // type, their common type.
                let as_float = |e: Expr, other: &Expr| match (e.get_type(schema), other.get_type(schema)) {
                    (Ok(DataType::Decimal128(..)), Ok(DataType::List(item)))
                        if matches!(item.data_type(), DataType::Float32 | DataType::Float64) =>
                    {
                        Expr::Cast(Cast::new(Box::new(e), item.data_type().clone()))
                    }
                    _ => e,
                };
                let (l, r) = (as_float(l.clone(), &r), as_float(r, &l));
                let (l, r) = (as_numeric(l.clone(), &r)?, as_numeric(r, &l)?);
                (
                    self.decimals_as_numeric(l, schema)?,
                    self.decimals_as_numeric(r, schema)?,
                )
            }
            BinaryOperator::StringConcat => {
                // strata: a parameter of no type yet a text, as Postgres's anytextcat and
                // textanycat read an unknown one (`$1 || 1`), where DataFusion would type it
                // the other side's integer.
                let text = |e: Expr| match crate::values::is_untyped_parameter(&e) {
                    true => crate::values::as_common(
                        e,
                        &Some(crate::values::plain(DataType::Utf8)),
                    ),
                    false => e,
                };
                (
                    self.bpchar_text(
                        self.decimals_as_numeric(text(left), schema)?,
                        schema,
                    ),
                    self.bpchar_text(
                        self.decimals_as_numeric(text(right), schema)?,
                        schema,
                    ),
                )
            }
            _ => (left, right),
        };
        // strata: `@>`, `<@` and `&&` take arrays of one element type, as `=` does (anyarray);
        // `||` an array and an array or element of a common type (anycompatiblearray).
        let concat = op == BinaryOperator::StringConcat && (list(&left) || list(&right));
        if (concat
            || matches!(
                op,
                BinaryOperator::AtArrow
                    | BinaryOperator::ArrowAt
                    | BinaryOperator::PGOverlap
            ) && list(&left)
                && list(&right))
            && let (Some(l), Some(r)) = (
                crate::values::Item::of(&left, schema, None),
                crate::values::Item::of(&right, schema, None),
            )
        {
            let after = left_span.map(|span| (span, op.to_string()));
            self.compared_types(&op.to_string(), l, r, after)?;
        }
        // strata: Postgres's array_cat where an array is multidimensional (strata's
        // multidim.rs), which DataFusion's would make of other shapes.
        let nested = |e: &Expr| {
            matches!(e.get_type(schema), Ok(DataType::List(item))
                if matches!(item.data_type(), DataType::List(_)))
        };
        if op == BinaryOperator::StringConcat
            && (nested(&left) || nested(&right))
            && let Some(cat) = self.context_provider.get_function_meta("strata_array_cat")
        {
            let (left, right) = self.common_elements(left, right, schema)?;
            return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                cat,
                vec![left, right],
            )));
        }
        // strata: of all the elements of a multidimensional array (strata's multidim.rs).
        let (left, right) = match op {
            BinaryOperator::AtArrow
            | BinaryOperator::ArrowAt
            | BinaryOperator::PGOverlap => {
                let flat = |e: Expr| match (
                    e.get_type(schema),
                    self.context_provider
                        .get_function_meta("strata_array_flatten"),
                ) {
                    (Ok(DataType::List(item)), Some(flatten))
                        if matches!(item.data_type(), DataType::List(_)) =>
                    {
                        Expr::ScalarFunction(ScalarFunction::new_udf(flatten, vec![e]))
                    }
                    _ => e,
                };
                (flat(left), flat(right))
            }
            _ => (left, right),
        };
        // try extension planers
        let mut binary_expr = RawBinaryExpr { op, left, right };
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_binary_op(binary_expr, schema)? {
                PlannerResult::Planned(expr) => {
                    let expr = strict_containment(expr)?;
                    return Ok(self.string_array_call(expr, schema));
                }
                PlannerResult::Original(expr) => {
                    binary_expr = expr;
                }
            }
        }

        let RawBinaryExpr { op, left, right } = binary_expr;
        let after = left_span.map(|span| (span, op.to_string()));
        let op = self.parse_sql_binary_op(&op)?;
        self.compared(left, op, right, schema, after)
    }

    pub fn sql_to_expr_with_alias(
        &self,
        sql: SQLExprWithAlias,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let mut expr =
            self.sql_expr_to_logical_expr_with_alias(sql, schema, planner_context)?;
        expr = self.rewrite_partial_qualifier(expr, schema);
        self.validate_schema_satisfies_exprs(schema, &[expr.clone()])?;
        let (expr, _) = expr.infer_placeholder_types(schema)?;
        self.typed(expr)
    }

    /// Generate a relational expression from a SQL expression
    pub fn sql_to_expr(
        &self,
        sql: SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        // The location of the original SQL expression in the source code
        let mut expr = self.sql_expr_to_logical_expr(sql, schema, planner_context)?;
        expr = self.rewrite_partial_qualifier(expr, schema);
        self.validate_schema_satisfies_exprs(schema, std::slice::from_ref(&expr))?;
        let (expr, _) = expr.infer_placeholder_types(schema)?;
        self.typed(expr)
    }

    /// strata: the parameters `expr` typed, for the statement's later ones (typed_parameters).
    fn typed(&self, expr: Expr) -> Result<Expr> {
        use datafusion_common::tree_node::{Transformed, TreeNode};
        use datafusion_expr::expr::Placeholder;
        self.typed_in(&expr);
        let Ok(mut typed) = self.typed_parameters.lock() else {
            return Ok(expr);
        };
        // Read as a numeric (`$1 + 1.5`, numeric.rs's planner): a numeric, past DataFusion's
        // numeric(2,1), and so in the plan too, where Bind reads its type (server.rs bind).
        let mut numeric = |id: &String| {
            let mark = [("strata.pg_type".to_owned(), "numeric".to_owned())];
            let field = Field::new("", DataType::Utf8, true)
                .with_metadata(mark.into_iter().collect());
            Arc::clone(typed.entry(id.clone()).or_insert_with(|| Arc::new(field)))
        };
        expr.transform_up(|e| match e {
            Expr::ScalarFunction(mut f) if f.name() == "strata_numeric_in" => {
                match f.args.first_mut() {
                    Some(Expr::Placeholder(Placeholder {
                        id,
                        field: field @ None,
                    })) => {
                        *field = Some(numeric(id));
                        Ok(Transformed::yes(Expr::ScalarFunction(f)))
                    }
                    _ => Ok(Transformed::no(Expr::ScalarFunction(f))),
                }
            }
            e => Ok(Transformed::no(e)),
        })
        .map(|t| t.data)
    }

    /// strata: records the parameters `expr` has typed (typed_parameters), the first type of each.
    pub(crate) fn typed_in(&self, expr: &Expr) {
        use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
        use datafusion_expr::expr::Placeholder;
        let Ok(mut typed) = self.typed_parameters.lock() else {
            return;
        };
        let _ = expr.apply(|e| {
            if let Expr::Placeholder(Placeholder {
                id,
                field: Some(field),
            }) = e
                && !field
                    .metadata()
                    .contains_key(crate::values::UNKNOWN_PARAMETER)
            {
                typed.entry(id.clone()).or_insert(Arc::clone(field));
            }
            Ok(TreeNodeRecursion::Continue)
        });
    }

    /// Rewrite aliases which are not-complete (e.g. ones that only include only table qualifier in a schema.table qualified relation)
    fn rewrite_partial_qualifier(&self, expr: Expr, schema: &DFSchema) -> Expr {
        match expr {
            Expr::Column(col) => match &col.relation {
                Some(q) => {
                    match schema.iter().find(|(qualifier, field)| match qualifier {
                        Some(field_q) => {
                            field.name() == &col.name
                                && field_q.to_string().ends_with(&format!(".{q}"))
                        }
                        _ => false,
                    }) {
                        Some((qualifier, df_field)) => Expr::from((qualifier, df_field)),
                        None => Expr::Column(col),
                    }
                }
                None => Expr::Column(col),
            },
            _ => expr,
        }
    }

    /// Internal implementation. Use
    /// [`Self::sql_expr_to_logical_expr`] to plan exprs.
    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    fn sql_expr_to_logical_expr_internal(
        &self,
        sql: SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        // NOTE: This function is called recursively, so each match arm body should be as
        //       small as possible to decrease stack requirement.
        //       Follow the common pattern of extracting into a separate function for
        //       non-trivial arms. See https://github.com/apache/datafusion/pull/12384 for
        //       more context.
        match sql {
            SQLExpr::Value(value) => {
                self.parse_value(value.into(), planner_context.prepare_param_data_types())
            }
            SQLExpr::Extract { field, expr, .. } => {
                // strata: a field written as a word or a string is its text (`'year'`, not
                // `"'year'"`).
                let field = match field {
                    DateTimeField::Custom(ident) => ident.value,
                    field => format!("{field}"),
                };
                let mut extract_args = vec![
                    Expr::Literal(ScalarValue::from(field), None),
                    self.sql_expr_to_logical_expr(*expr, schema, planner_context)?,
                ];
                // strata: Postgres's extract, a numeric (extract.rs), where the session has it;
                // DataFusion's planners make the integer date_part.
                if let Some(extract) = self.context_provider.get_function_meta("strata_extract") {
                    return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                        extract,
                        extract_args,
                    )));
                }

                for planner in self.context_provider.get_expr_planners() {
                    match planner.plan_extract(extract_args)? {
                        PlannerResult::Planned(expr) => return Ok(expr),
                        PlannerResult::Original(args) => {
                            extract_args = args;
                        }
                    }
                }

                not_impl_err!("Extract not supported by ExprPlanner: {extract_args:?}")
            }

            SQLExpr::Array(arr) => {
                self.sql_array_literal(arr.elem, schema, planner_context)
            }
            SQLExpr::Interval(interval) => match pg_interval(interval) {
                Ok(cast) => self.sql_expr_to_logical_expr(cast, schema, planner_context),
                Err(interval) => self.sql_interval_to_expr(false, interval),
            },
            SQLExpr::Identifier(id) => {
                self.sql_identifier_to_expr(id, schema, planner_context)
            }

            // <expr>["foo"], <expr>[4] or <expr>[4:5]
            SQLExpr::CompoundFieldAccess { root, access_chain } => self
                .sql_compound_field_access_to_expr(
                    *root,
                    access_chain,
                    schema,
                    planner_context,
                ),

            SQLExpr::CompoundIdentifier(ids) => {
                self.sql_compound_identifier_to_expr(ids, schema, planner_context)
            }

            SQLExpr::Case {
                operand,
                conditions,
                else_result,
                case_token: _,
                end_token: _,
            } => self.sql_case_identifier_to_expr(
                operand,
                conditions,
                else_result,
                schema,
                planner_context,
            ),

            SQLExpr::Cast { array: true, .. } => {
                not_impl_err!("`CAST(... AS type ARRAY`) not supported")
            }

            SQLExpr::Cast {
                kind: kind @ (CastKind::Cast | CastKind::DoubleColon),
                expr,
                data_type,
                format,
                array: false,
            } => self.sql_cast_to_expr(
                *expr,
                &data_type,
                format,
                &kind,
                schema,
                planner_context,
            ),

            SQLExpr::Cast {
                kind: CastKind::TryCast | CastKind::SafeCast,
                expr,
                data_type,
                format,
                array: false,
            } => {
                if let Some(format) = format {
                    return not_impl_err!("CAST with format is not supported: {format}");
                }

                Ok(Expr::TryCast(TryCast::new_from_field(
                    Box::new(self.sql_expr_to_logical_expr(
                        *expr,
                        schema,
                        planner_context,
                    )?),
                    self.convert_data_type_to_field(&data_type)?,
                )))
            }

            SQLExpr::TypedString(TypedString {
                data_type,
                value,
                uses_odbc_syntax: _,
            }) => {
                let value = match value.into_string() {
                    Some(value) => value,
                    None => {
                        return plan_err!("Typed literal requires a string payload");
                    }
                };

                let field = self.convert_data_type_to_field(&data_type)?;
                let array = field.data_type().clone();
                if let Ok(cast) = self.string_cast(lit(value.clone()), &field, array) {
                    return Ok(cast);
                }
                Ok(Expr::Cast(Cast::new_from_field(
                    Box::new(lit(value)),
                    field,
                )))
            }

            SQLExpr::IsNull(expr) => {
                let span = expr.span();
                Ok(Expr::IsNull(Box::new(self.any_parameter(
                    self.sql_expr_to_logical_expr(*expr, schema, planner_context)?,
                    span,
                ))))
            }

            SQLExpr::IsNotNull(expr) => {
                let span = expr.span();
                Ok(Expr::IsNotNull(Box::new(self.any_parameter(
                    self.sql_expr_to_logical_expr(*expr, schema, planner_context)?,
                    span,
                ))))
            }

            SQLExpr::IsDistinctFrom(left, right) => {
                let span = left.span();
                self.compared(
                    self.sql_expr_to_logical_expr(*left, schema, planner_context)?,
                    Operator::IsDistinctFrom,
                    self.sql_expr_to_logical_expr(*right, schema, planner_context)?,
                    schema,
                    Some((span, "is".to_owned())),
                )
            }

            SQLExpr::IsNotDistinctFrom(left, right) => {
                let span = left.span();
                self.compared(
                    self.sql_expr_to_logical_expr(*left, schema, planner_context)?,
                    Operator::IsNotDistinctFrom,
                    self.sql_expr_to_logical_expr(*right, schema, planner_context)?,
                    schema,
                    Some((span, "is".to_owned())),
                )
            }

            SQLExpr::IsTrue(expr) => Ok(Expr::IsTrue(Box::new(self.tested(
                *expr,
                "IS TRUE",
                schema,
                planner_context,
            )?))),

            SQLExpr::IsFalse(expr) => Ok(Expr::IsFalse(Box::new(self.tested(
                *expr,
                "IS FALSE",
                schema,
                planner_context,
            )?))),

            SQLExpr::IsNotTrue(expr) => Ok(Expr::IsNotTrue(Box::new(self.tested(
                *expr,
                "IS NOT TRUE",
                schema,
                planner_context,
            )?))),

            SQLExpr::IsNotFalse(expr) => Ok(Expr::IsNotFalse(Box::new(self.tested(
                *expr,
                "IS NOT FALSE",
                schema,
                planner_context,
            )?))),

            SQLExpr::IsUnknown(expr) => Ok(Expr::IsUnknown(Box::new(self.tested(
                *expr,
                "IS UNKNOWN",
                schema,
                planner_context,
            )?))),

            SQLExpr::IsNotUnknown(expr) => Ok(Expr::IsNotUnknown(Box::new(
                self.tested(*expr, "IS NOT UNKNOWN", schema, planner_context)?,
            ))),

            SQLExpr::UnaryOp { op, expr } => {
                self.parse_sql_unary_op(op, *expr, schema, planner_context)
            }

            SQLExpr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let expr =
                    self.sql_expr_to_logical_expr(*expr, schema, planner_context)?;
                let low = self.sql_expr_to_logical_expr(*low, schema, planner_context)?;
                let high =
                    self.sql_expr_to_logical_expr(*high, schema, planner_context)?;
                // strata: bounds of an array unknown literals read as that array.
                let (low, high) = (
                    self.array_of(low, &expr, schema),
                    self.array_of(high, &expr, schema),
                );
                // strata: a parameter of no type yet as the bound it is first compared with:
                // Postgres reads `x BETWEEN a AND b` as `x >= a AND x <= b`.
                // A cast's own field, its type's marks included (`'1'::money`, a money).
                let marked = |e: &Expr| match e {
                    Expr::Cast(cast) if !cast.field.metadata().is_empty() => {
                        Some(Arc::new(cast.field.as_ref().clone().with_name("")))
                    }
                    _ => None,
                };
                let bound = |e: &Expr| {
                    marked(e).or_else(|| {
                        crate::values::pg_type_of(e, schema).map(crate::values::plain)
                    })
                };
                let ty = bound(&low).or_else(|| bound(&high));
                let expr = match crate::values::is_untyped_parameter(&expr) {
                    true => crate::values::as_common(expr, &ty),
                    false => expr,
                };
                Ok(Expr::Between(Between::new(
                    Box::new(expr),
                    negated,
                    Box::new(low),
                    Box::new(high),
                )))
            }

            SQLExpr::InList {
                expr,
                list,
                negated,
            } => self.sql_in_list_to_expr(*expr, list, negated, schema, planner_context),

            SQLExpr::Like {
                negated,
                expr,
                pattern,
                escape_char,
                any,
            } => self.sql_like_to_expr(
                negated,
                *expr,
                *pattern,
                escape_char,
                schema,
                planner_context,
                false,
                any,
            ),

            SQLExpr::ILike {
                negated,
                expr,
                pattern,
                escape_char,
                any,
            } => self.sql_like_to_expr(
                negated,
                *expr,
                *pattern,
                escape_char,
                schema,
                planner_context,
                true,
                any,
            ),

            SQLExpr::SimilarTo {
                negated,
                expr,
                pattern,
                escape_char,
            } => self.sql_similarto_to_expr(
                negated,
                *expr,
                *pattern,
                escape_char,
                schema,
                planner_context,
            ),

            SQLExpr::BinaryOp { .. } => {
                internal_err!("binary_op should be handled by sql_expr_to_logical_expr.")
            }

            #[cfg(feature = "unicode_expressions")]
            SQLExpr::Substring {
                expr,
                substring_from,
                substring_for,
                special,
                shorthand,
            } => {
                // strata: the name Postgres resolves and reports: its grammar turns
                // SUBSTRING(… FROM …) into its catalog's function.
                let (name, keyword) = match (shorthand, special) {
                    (true, _) => ("substr", "substr"),
                    (false, true) => ("substring", "substring"),
                    (false, false) => ("pg_catalog.substring", "substring"),
                };
                self.sql_substring_to_expr(
                    (name, keyword),
                    expr,
                    substring_from,
                    substring_for,
                    schema,
                    planner_context,
                )
            }

            #[cfg(not(feature = "unicode_expressions"))]
            SQLExpr::Substring { .. } => {
                internal_err!(
                    "statement substring requires compilation with feature flag: unicode_expressions."
                )
            }

            SQLExpr::Trim {
                expr,
                trim_where,
                trim_what,
                trim_characters,
            } => self.sql_trim_to_expr(
                *expr,
                trim_where,
                trim_what,
                trim_characters,
                schema,
                planner_context,
            ),

            SQLExpr::Function(function) => {
                let place = function.span();
                let call =
                    self.sql_function_to_expr(function, schema, planner_context)?;
                self.outer_aggregate(call, place, planner_context)
            }

            SQLExpr::Rollup(exprs) => {
                self.sql_rollup_to_expr(exprs, schema, planner_context)
            }
            SQLExpr::Cube(exprs) => self.sql_cube_to_expr(exprs, schema, planner_context),
            SQLExpr::GroupingSets(exprs) => {
                self.sql_grouping_sets_to_expr(exprs, schema, planner_context)
            }

            SQLExpr::Floor { expr, field } => match field {
                CeilFloorKind::DateTimeField(DateTimeField::NoDateTime) => {
                    self.sql_ceil_floor_to_expr(*expr, "floor", schema, planner_context)
                }
                CeilFloorKind::DateTimeField(_) => {
                    not_impl_err!("FLOOR with datetime is not supported")
                }
                CeilFloorKind::Scale(_) => {
                    not_impl_err!("FLOOR with scale is not supported")
                }
            },
            SQLExpr::Ceil { expr, field } => match field {
                CeilFloorKind::DateTimeField(DateTimeField::NoDateTime) => {
                    self.sql_ceil_floor_to_expr(*expr, "ceil", schema, planner_context)
                }
                CeilFloorKind::DateTimeField(_) => {
                    not_impl_err!("CEIL with datetime is not supported")
                }
                CeilFloorKind::Scale(_) => {
                    not_impl_err!("CEIL with scale is not supported")
                }
            },
            SQLExpr::Overlay {
                expr,
                overlay_what,
                overlay_from,
                overlay_for,
            } => self.sql_overlay_to_expr(
                *expr,
                *overlay_what,
                *overlay_from,
                overlay_for,
                schema,
                planner_context,
            ),
            SQLExpr::Nested(e) => {
                self.sql_expr_to_logical_expr(*e, schema, planner_context)
            }

            SQLExpr::Exists { subquery, negated } => {
                self.parse_exists_subquery(*subquery, negated, schema, planner_context)
            }
            SQLExpr::InSubquery {
                expr,
                subquery,
                negated,
            } => {
                self.parse_in_subquery(*expr, *subquery, negated, schema, planner_context)
            }
            SQLExpr::Subquery(subquery) => {
                self.parse_scalar_subquery(*subquery, schema, planner_context)
            }

            SQLExpr::Struct { values, fields } => {
                self.parse_struct(schema, planner_context, values, &fields)
            }
            SQLExpr::Position { expr, r#in } => {
                self.sql_position_to_expr(*expr, *r#in, schema, planner_context)
            }
            // strata: Postgres's timezone(zone, x), where it is registered (datefns.rs), after
            // Postgres's resolution of pg_catalog.timezone, refused at AT, before the zone.
            SQLExpr::AtTimeZone {
                timestamp,
                time_zone,
            } if self.context_provider.get_function_meta("timezone").is_some() => {
                let timezone = self
                    .context_provider
                    .get_function_meta("timezone")
                    .expect("checked above");
                let spans = [time_zone.span(), timestamp.span()];
                let args = vec![
                    self.sql_expr_to_logical_expr_internal(
                        *time_zone,
                        schema,
                        planner_context,
                    )?,
                    self.sql_expr_to_logical_expr_internal(
                        *timestamp,
                        schema,
                        planner_context,
                    )?,
                ];
                let (args, _) = self.resolved_call(
                    "pg_catalog.timezone",
                    spans[0],
                    Some("at"),
                    args,
                    &spans,
                    schema,
                )?;
                Ok(Expr::ScalarFunction(ScalarFunction::new_udf(timezone, args)))
            }
            SQLExpr::AtTimeZone {
                timestamp,
                time_zone,
            } => Ok(Expr::Cast(Cast::new(
                Box::new(self.sql_expr_to_logical_expr_internal(
                    *timestamp,
                    schema,
                    planner_context,
                )?),
                match *time_zone {
                    SQLExpr::Value(ValueWithSpan {
                        value: Value::SingleQuotedString(s),
                        span: _,
                    }) => DataType::Timestamp(TimeUnit::Nanosecond, Some(s.into())),
                    _ => {
                        return not_impl_err!(
                            "Unsupported ast node in sqltorel: {time_zone:?}"
                        );
                    }
                },
            ))),
            SQLExpr::Dictionary(fields) => {
                self.try_plan_dictionary_literal(fields, schema, planner_context)
            }
            SQLExpr::Map(map) => {
                self.try_plan_map_literal(map.entries, schema, planner_context)
            }
            SQLExpr::AnyOp {
                left,
                compare_op,
                right,
                // ANY/SOME are equivalent, this field specifies which the user
                // specified but it doesn't affect the plan so ignore the field
                is_some: _,
            } => match *right {
                SQLExpr::Subquery(subquery) => self.parse_set_comparison_subquery(
                    *left,
                    *subquery,
                    &compare_op,
                    SetQuantifier::Any,
                    schema,
                    planner_context,
                ),
                _ => {
                    let span = left.span();
                    let left_expr = self.sql_to_expr(*left, schema, planner_context)?;
                    let right_expr = self.sql_to_expr(*right, schema, planner_context)?;
                    let left_expr = as_element(left_expr, &right_expr, schema);
                    let right_expr = self.elements_compared(
                        &left_expr,
                        &compare_op,
                        right_expr,
                        schema,
                        span,
                    )?;
                    if let Some(op) = self.geometric_array_op(
                        &left_expr,
                        &compare_op,
                        false,
                        &right_expr,
                        schema,
                    ) {
                        return Ok(op);
                    }
                    let null = element_null(&right_expr, schema);
                    plan_any_op(left_expr, right_expr, &compare_op, null)
                }
            },
            SQLExpr::AllOp {
                left,
                compare_op,
                right,
            } => match *right {
                SQLExpr::Subquery(subquery) => self.parse_set_comparison_subquery(
                    *left,
                    *subquery,
                    &compare_op,
                    SetQuantifier::All,
                    schema,
                    planner_context,
                ),
                _ => {
                    let span = left.span();
                    let left_expr = self.sql_to_expr(*left, schema, planner_context)?;
                    let right_expr = self.sql_to_expr(*right, schema, planner_context)?;
                    let left_expr = as_element(left_expr, &right_expr, schema);
                    let right_expr = self.elements_compared(
                        &left_expr,
                        &compare_op,
                        right_expr,
                        schema,
                        span,
                    )?;
                    if let Some(op) = self.geometric_array_op(
                        &left_expr,
                        &compare_op,
                        true,
                        &right_expr,
                        schema,
                    ) {
                        return Ok(op);
                    }
                    let null = element_null(&right_expr, schema);
                    plan_all_op(&left_expr, &right_expr, &compare_op, null)
                }
            },
            #[expect(deprecated)]
            SQLExpr::Wildcard(_token) => Ok(Expr::Wildcard {
                qualifier: None,
                options: Box::new(WildcardOptions::default()),
            }),
            #[expect(deprecated)]
            SQLExpr::QualifiedWildcard(object_name, _token) => Ok(Expr::Wildcard {
                qualifier: Some(self.object_name_to_table_reference(object_name)?),
                options: Box::new(WildcardOptions::default()),
            }),
            SQLExpr::Tuple(values) => self.parse_tuple(schema, planner_context, values),
            SQLExpr::JsonAccess { value, path } => {
                self.parse_json_access(schema, planner_context, value, &path)
            }
            // strata: COLLATE of a collation that orders as strata orders, which leaves the
            // expression as it is (collated).
            SQLExpr::Collate { expr, collation } => {
                let expr =
                    self.sql_expr_to_logical_expr(*expr, schema, planner_context)?;
                self.collated(&expr, &collation, None, schema)?;
                Ok(expr)
            }

            _ => not_impl_err!("Unsupported ast node in sqltorel: {sql:?}"),
        }
    }

    fn parse_json_access(
        &self,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
        value: Box<SQLExpr>,
        path: &JsonPath,
    ) -> Result<Expr> {
        let json_path = path.to_string();
        let json_path = if let Some(json_path) = json_path.strip_prefix(":") {
            // sqlparser's JsonPath display adds an extra `:` at the beginning.
            json_path.to_owned()
        } else {
            json_path
        };
        self.build_logical_expr(
            BinaryOperator::Custom(":".to_owned()),
            self.sql_to_expr(*value, schema, planner_context)?,
            // pass json path as a string literal, let the impl parse it when needed.
            Expr::Literal(ScalarValue::Utf8(Some(json_path)), None),
            schema,
            None,
        )
    }

    /// Parses a struct(..) expression and plans it creation
    fn parse_struct(
        &self,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
        values: Vec<SQLExpr>,
        fields: &[StructField],
    ) -> Result<Expr> {
        if !fields.is_empty() {
            return not_impl_err!("Struct fields are not supported yet");
        }
        let is_named_struct = values
            .iter()
            .any(|value| matches!(value, SQLExpr::Named { .. }));

        let mut create_struct_args = if is_named_struct {
            self.create_named_struct_expr(values, schema, planner_context)?
        } else {
            self.create_struct_expr(values, schema, planner_context)?
        };

        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_struct_literal(create_struct_args, is_named_struct)? {
                PlannerResult::Planned(expr) => return Ok(expr),
                PlannerResult::Original(args) => create_struct_args = args,
            }
        }
        not_impl_err!("Struct not supported by ExprPlanner: {create_struct_args:?}")
    }

    fn parse_tuple(
        &self,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
        values: Vec<SQLExpr>,
    ) -> Result<Expr> {
        match values.first() {
            Some(SQLExpr::Identifier(_))
            | Some(SQLExpr::Value(_))
            | Some(SQLExpr::CompoundIdentifier(_)) => {
                self.parse_struct(schema, planner_context, values, &[])
            }
            None => not_impl_err!("Empty tuple not supported yet"),
            _ => {
                not_impl_err!("Only identifiers and literals are supported in tuples")
            }
        }
    }

    fn sql_position_to_expr(
        &self,
        substr_expr: SQLExpr,
        str_expr: SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let spans = [str_expr.span(), substr_expr.span()];
        let substr =
            self.sql_expr_to_logical_expr(substr_expr, schema, planner_context)?;
        let fullstr = self.sql_expr_to_logical_expr(str_expr, schema, planner_context)?;
        // strata: Postgres's function resolution, which reports the catalog's position(text,
        // text), at POSITION, before the substring written first.
        let mut position_args = self
            .resolved_call(
                "pg_catalog.position",
                spans[1],
                Some("position"),
                vec![fullstr, substr],
                &spans,
                schema,
            )?
            .0;
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_position(position_args)? {
                PlannerResult::Planned(expr) => return Ok(expr),
                PlannerResult::Original(args) => {
                    position_args = args;
                }
            }
        }

        not_impl_err!("Position not supported by ExprPlanner: {position_args:?}")
    }

    fn try_plan_dictionary_literal(
        &self,
        fields: Vec<DictionaryField>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let mut keys = vec![];
        let mut values = vec![];
        for field in fields {
            let key = lit(field.key.value);
            let value =
                self.sql_expr_to_logical_expr(*field.value, schema, planner_context)?;
            keys.push(key);
            values.push(value);
        }

        let mut raw_expr = RawDictionaryExpr { keys, values };

        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_dictionary_literal(raw_expr, schema)? {
                PlannerResult::Planned(expr) => {
                    return Ok(expr);
                }
                PlannerResult::Original(expr) => raw_expr = expr,
            }
        }
        not_impl_err!("Dictionary not supported by ExprPlanner: {raw_expr:?}")
    }

    fn try_plan_map_literal(
        &self,
        entries: Vec<MapEntry>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let mut exprs: Vec<_> = entries
            .into_iter()
            .flat_map(|entry| vec![entry.key, entry.value].into_iter())
            .map(|expr| self.sql_expr_to_logical_expr(*expr, schema, planner_context))
            .collect::<Result<Vec<_>>>()?;
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_make_map(exprs)? {
                PlannerResult::Planned(expr) => {
                    return Ok(expr);
                }
                PlannerResult::Original(expr) => exprs = expr,
            }
        }
        not_impl_err!("MAP not supported by ExprPlanner: {exprs:?}")
    }

    // Handles a call to struct(...) where the arguments are named. For example
    // `struct (v as foo, v2 as bar)` by creating a call to the `named_struct` function
    fn create_named_struct_expr(
        &self,
        values: Vec<SQLExpr>,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<Expr>> {
        Ok(values
            .into_iter()
            .enumerate()
            .map(|(i, value)| {
                let args = if let SQLExpr::Named { expr, name } = value {
                    [
                        name.value.lit(),
                        self.sql_expr_to_logical_expr(
                            *expr,
                            input_schema,
                            planner_context,
                        )?,
                    ]
                } else {
                    [
                        format!("c{i}").lit(),
                        self.sql_expr_to_logical_expr(
                            value,
                            input_schema,
                            planner_context,
                        )?,
                    ]
                };

                Ok(args)
            })
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect())
    }

    // Handles a call to struct(...) where the arguments are not named. For example
    // `struct (v, v2)` by creating a call to the `struct` function
    // which will create a struct with fields named `c0`, `c1`, etc.
    fn create_struct_expr(
        &self,
        values: Vec<SQLExpr>,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<Expr>> {
        values
            .into_iter()
            .map(|value| {
                self.sql_expr_to_logical_expr(value, input_schema, planner_context)
            })
            .collect::<Result<Vec<_>>>()
    }

    fn sql_in_list_to_expr(
        &self,
        expr: SQLExpr,
        list: Vec<SQLExpr>,
        negated: bool,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let list_expr = list
            .into_iter()
            .map(|e| self.sql_expr_to_logical_expr(e, schema, planner_context))
            .collect::<Result<Vec<_>>>()?;
        let expr = self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
        // strata: the list's unknown literals next to an array read as that array.
        let list_expr = (list_expr.into_iter())
            .map(|e| self.array_of(e, &expr, schema))
            .collect::<Vec<_>>();
        // strata: a parameter of no type yet as the list's common type, as Postgres's
        // transformAExprIn types it (`$1 IN (1, 2)` an int4).
        let expr = match crate::values::is_untyped_parameter(&expr) {
            true => {
                let items = (list_expr.iter())
                    .map(|e| crate::values::Item::of(e, schema, None))
                    .collect::<Option<Vec<_>>>();
                let ty = self.common_type_of("IN", items, || None)?;
                let ty =
                    self.parameter_common(list_expr.iter().chain([&expr]), &ty, schema)?;
                crate::values::as_common(expr, &ty)
            }
            false => expr,
        };

        Ok(Expr::InList(InList::new(
            Box::new(expr),
            list_expr,
            negated,
        )))
    }

    /// strata: a collation's name as Postgres looks it up, its parts normalized and pg_catalog's
    /// unqualified (`pg_catalog."C"`), and as written, which Postgres names one it has not.
    fn collation_name(&self, collation: &sqlparser::ast::ObjectName) -> (String, String) {
        let parts: Vec<String> = (collation.0.iter())
            .filter_map(|part| part.as_ident())
            .map(|ident| self.ident_normalizer.normalize(ident.clone()))
            .collect();
        let written = parts.join(".");
        match parts.as_slice() {
            [schema, name] if schema == "pg_catalog" => (name.clone(), written),
            _ => (written.clone(), written),
        }
    }

    /// strata: `item COLLATE collation` asked of strata_collate, which refuses a collation that
    /// does not order as strata orders, bytewise, and a type of no collation, at the
    /// collation's name; with `other`, the left one of two explicit collations that differ.
    fn collated(
        &self,
        item: &Expr,
        collation: &sqlparser::ast::ObjectName,
        other: Option<&sqlparser::ast::ObjectName>,
        schema: &DFSchema,
    ) -> Result<()> {
        let Some(hook) = self.context_provider.get_function_meta("strata_collate") else {
            return not_impl_err!("COLLATE");
        };
        let item = crate::values::Item::of(item, schema, None);
        let at = collation.span().start;
        let text = Arc::new(Field::new("text", DataType::Utf8, true));
        let number = Arc::new(Field::new("place", DataType::Int64, false));
        let fields = [
            item.as_ref().map_or_else(
                || Arc::new(Field::new("item", DataType::Null, true)),
                |item| Arc::clone(&item.field),
            ),
            Arc::clone(&text),
            Arc::clone(&number),
            number,
            Arc::clone(&text),
            text,
        ];
        let (name, written) = self.collation_name(collation);
        let scalars = [
            item.and_then(|item| item.literal),
            Some(ScalarValue::from(name)),
            Some(ScalarValue::Int64(Some(at.line as i64))),
            Some(ScalarValue::Int64(Some(at.column as i64))),
            other.map(|o| ScalarValue::from(self.collation_name(o).0)),
            Some(ScalarValue::from(written)),
        ];
        let scalars: Vec<Option<&ScalarValue>> =
            scalars.iter().map(Option::as_ref).collect();
        hook.return_field_from_args(datafusion_expr::ReturnFieldArgs {
            arg_fields: &fields,
            scalar_arguments: &scalars,
        })?;
        Ok(())
    }

    /// strata: the collation `arg` has, as pg_collation_for names it: an explicit COLLATE's, else
    /// its type's as strata_collation_for gives it (none of an unknown literal or NULL), quoted
    /// as quote_identifier quotes it. Of the collations strata has (strata_collate), only
    /// `default` is a keyword. A type of none is strata_collation_for's to refuse a row at a
    /// time, as Postgres evaluates the call.
    pub(super) fn collation_for(
        &self,
        arg: &SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let item = self.sql_expr_to_logical_expr(arg.clone(), schema, planner_context)?;
        let collation = match explicit_collation(arg) {
            Some(collation) => Some(self.collation_name(collation).0),
            None => {
                let Some(hook) = self
                    .context_provider
                    .get_function_meta("strata_collation_for")
                else {
                    return not_impl_err!("COLLATION FOR");
                };
                let described = crate::values::Item::of(&item, schema, None);
                let fields = [described.as_ref().map_or_else(
                    || Arc::new(Field::new("item", DataType::Null, true)),
                    |item| Arc::clone(&item.field),
                )];
                let scalars = [described.and_then(|item| item.literal)];
                let scalars: Vec<Option<&ScalarValue>> =
                    scalars.iter().map(Option::as_ref).collect();
                let field =
                    hook.return_field_from_args(datafusion_expr::ReturnFieldArgs {
                        arg_fields: &fields,
                        scalar_arguments: &scalars,
                    })?;
                match field.data_type() {
                    DataType::Utf8 => Some(field.name().clone()),
                    DataType::Boolean => {
                        let ty =
                            Expr::Literal(ScalarValue::from(field.name().as_str()), None);
                        return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                            hook,
                            vec![item, ty],
                        )));
                    }
                    _ => None,
                }
            }
        };
        let quoted = collation.map(|name| {
            let plain = name != "default"
                && (name.chars())
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
            match plain {
                true => name,
                false => format!("\"{}\"", name.replace('"', "\"\"")),
            }
        });
        // A text, as pg_collation_for returns: a bare Utf8 literal would be an unknown.
        Ok(Expr::Cast(Cast::new(
            Box::new(Expr::Literal(ScalarValue::Utf8(quoted), None)),
            DataType::Utf8,
        )))
    }

    #[expect(clippy::too_many_arguments)]
    fn sql_like_to_expr(
        &self,
        negated: bool,
        expr: SQLExpr,
        pattern: SQLExpr,
        escape_char: Option<Box<SQLExpr>>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
        case_insensitive: bool,
        any: bool,
    ) -> Result<Expr> {
        if any {
            return not_impl_err!("ANY in LIKE expression");
        }
        let pattern_span = pattern.span();
        // strata: Postgres's LIKE is text's (`~~(text, text)`): a pattern parameter of no type is
        // a text, not the matched side's varchar or char DataFusion would give it. A parameter
        // matched DataFusion leaves of no type, which is a text.
        let mut pattern =
            self.sql_expr_to_logical_expr(pattern, schema, planner_context)?;
        if crate::values::is_untyped_parameter(&pattern) {
            let text = Some(crate::values::plain(DataType::Utf8));
            pattern = crate::values::as_common(pattern, &text);
        }
        // strata: the backslash is the escape DataFusion's LIKE has, the only one it takes; any
        // other is Postgres's grammar's `x LIKE like_escape(p, e)` (pgregex.rs), where it is
        // registered: '' escapes nothing, NULL is NULL, a longer one is refused as it runs.
        let escape_char = match escape_char.map(|e| *e) {
            None => None,
            Some(SQLExpr::Value(ValueWithSpan {
                value: Value::SingleQuotedString(char),
                ..
            })) if char == "\\" => None,
            Some(escape) => {
                let Some(escaped) =
                    self.context_provider.get_function_meta("like_escape")
                else {
                    return plan_err!(
                        "Invalid escape character in LIKE expression. Expected a single character wrapped with single quotes, got {escape}"
                    );
                };
                let spans = [pattern_span, escape.span()];
                let escape =
                    self.sql_expr_to_logical_expr(escape, schema, planner_context)?;
                let word = match (negated, case_insensitive) {
                    (true, _) => "NOT",
                    (false, true) => "ILIKE",
                    (false, false) => "LIKE",
                };
                let (args, _) = self.resolved_call(
                    "pg_catalog.like_escape",
                    pattern_span,
                    Some(word),
                    vec![pattern, escape],
                    &spans,
                    schema,
                )?;
                pattern = Expr::ScalarFunction(ScalarFunction::new_udf(escaped, args));
                None
            }
        };
        Ok(Expr::Like(Like::new(
            negated,
            Box::new(self.sql_expr_to_logical_expr(expr, schema, planner_context)?),
            Box::new(pattern),
            escape_char,
            case_insensitive,
        )))
    }

    fn sql_similarto_to_expr(
        &self,
        negated: bool,
        expr: SQLExpr,
        pattern: SQLExpr,
        escape_char: Option<Box<SQLExpr>>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        // strata: Postgres's SIMILAR TO, as its grammar writes it: `expr ~
        // similar_to_escape(pattern, escape)`, `!~` for NOT; the escape any expression,
        // similar_to_escape resolved as a function, `~` as an operator, both refused at
        // SIMILAR, or NOT (resolution.rs).
        if let (Some(escaped), Some(_)) = (
            self.context_provider.get_function_meta("similar_to_escape"),
            self.context_provider.get_function_meta("strata_function"),
        ) {
            let left_span = expr.span();
            let mut spans = vec![pattern.span()];
            let left = self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
            let mut args =
                vec![self.sql_expr_to_logical_expr(pattern, schema, planner_context)?];
            if let Some(escape) = escape_char {
                spans.push(escape.span());
                args.push(self.sql_expr_to_logical_expr(
                    *escape,
                    schema,
                    planner_context,
                )?);
            }
            let (args, _) = self.resolved_call(
                "pg_catalog.similar_to_escape",
                spans[0],
                Some(if negated { "NOT" } else { "SIMILAR" }),
                args,
                &spans,
                schema,
            )?;
            let op = match negated {
                true => BinaryOperator::PGRegexNotMatch,
                false => BinaryOperator::PGRegexMatch,
            };
            let right = Expr::ScalarFunction(ScalarFunction::new_udf(escaped, args));
            return self.build_logical_expr(op, left, right, schema, Some(left_span));
        }
        let pattern = self.sql_expr_to_logical_expr(pattern, schema, planner_context)?;
        let pattern_type = pattern.get_type(schema)?;
        if pattern_type != DataType::Utf8 && pattern_type != DataType::Null {
            return plan_err!("Invalid pattern in SIMILAR TO expression");
        }
        let escape_char = match escape_char.map(|e| *e) {
            Some(SQLExpr::Value(ValueWithSpan {
                value: Value::SingleQuotedString(char),
                ..
            })) if char.len() == 1 => Some(char.chars().next().unwrap()),
            Some(value) => {
                return plan_err!(
                    "Invalid escape character in SIMILAR TO expression. Expected a single character wrapped with single quotes, got {value}"
                );
            }
            None => None,
        };
        Ok(Expr::SimilarTo(Like::new(
            negated,
            Box::new(self.sql_expr_to_logical_expr(expr, schema, planner_context)?),
            Box::new(pattern),
            escape_char,
            false,
        )))
    }

    fn sql_trim_to_expr(
        &self,
        expr: SQLExpr,
        trim_where: Option<TrimWhereField>,
        trim_what: Option<Box<SQLExpr>>,
        trim_characters: Option<Vec<SQLExpr>>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        // strata: the places for Postgres's function resolution below: TRIM's characters are
        // written before its string (`trim(leading 'x' from s)`).
        let first = trim_what.as_ref().map_or(expr.span(), |what| what.span());
        let mut spans = vec![expr.span()];
        spans.extend(trim_what.as_ref().map(|what| what.span()));
        spans.extend(
            trim_characters
                .as_ref()
                .and_then(|c| c.first())
                .map(Spanned::span),
        );
        let arg = self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
        let args = match (trim_what, trim_characters) {
            (Some(to_trim), None) => {
                let to_trim =
                    self.sql_expr_to_logical_expr(*to_trim, schema, planner_context)?;
                Ok(vec![arg, to_trim])
            }
            (None, Some(trim_characters)) => {
                if let Some(first) = trim_characters.first() {
                    let to_trim = self.sql_expr_to_logical_expr(
                        first.clone(),
                        schema,
                        planner_context,
                    )?;
                    Ok(vec![arg, to_trim])
                } else {
                    plan_err!("TRIM CHARACTERS cannot be empty")
                }
            }
            (Some(_), Some(_)) => {
                plan_err!("Both TRIM and TRIM CHARACTERS cannot be specified")
            }
            (None, None) => Ok(vec![arg]),
        }?;

        let fun_name = match trim_where {
            Some(TrimWhereField::Leading) => "ltrim",
            Some(TrimWhereField::Trailing) => "rtrim",
            Some(TrimWhereField::Both) => "btrim",
            None => "trim",
        };
        let pg_name = match trim_where {
            Some(TrimWhereField::Leading) => "pg_catalog.ltrim",
            Some(TrimWhereField::Trailing) => "pg_catalog.rtrim",
            _ => "pg_catalog.btrim",
        };
        let args = self
            .resolved_call(pg_name, first, Some("trim"), args, &spans, schema)?
            .0;
        let fun = self
            .context_provider
            .get_function_meta(fun_name)
            .ok_or_else(|| {
                internal_datafusion_err!("Unable to find expected '{fun_name}' function")
            })?;

        Ok(Expr::ScalarFunction(ScalarFunction::new_udf(fun, args)))
    }

    /// strata: CEIL(x) and FLOOR(x), which sqlparser reads as syntax, as calls Postgres's
    /// function resolution reads (`floor(text)` refused at FLOOR, `ceil('1.5')` a double
    /// precision).
    fn sql_ceil_floor_to_expr(
        &self,
        expr: SQLExpr,
        name: &str,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let span = expr.span();
        let fun = self
            .context_provider
            .get_function_meta(name)
            .ok_or_else(|| {
                internal_datafusion_err!("Unable to find expected '{name}' function")
            })?;
        let arg = self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
        let args = self
            .resolved_call(name, span, Some(name), vec![arg], &[span], schema)?
            .0;
        Ok(Expr::ScalarFunction(ScalarFunction::new_udf(fun, args)))
    }

    fn sql_overlay_to_expr(
        &self,
        expr: SQLExpr,
        overlay_what: SQLExpr,
        overlay_from: SQLExpr,
        overlay_for: Option<Box<SQLExpr>>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let mut spans = vec![expr.span(), overlay_what.span(), overlay_from.span()];
        spans.extend(overlay_for.as_ref().map(|f| f.span()));
        let arg = self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
        let what_arg =
            self.sql_expr_to_logical_expr(overlay_what, schema, planner_context)?;
        let from_arg =
            self.sql_expr_to_logical_expr(overlay_from, schema, planner_context)?;
        let overlay_args = match overlay_for {
            Some(for_expr) => {
                let for_expr =
                    self.sql_expr_to_logical_expr(*for_expr, schema, planner_context)?;
                vec![arg, what_arg, from_arg, for_expr]
            }
            None => vec![arg, what_arg, from_arg],
        };
        // strata: Postgres's function resolution, at OVERLAY.
        let mut overlay_args = self
            .resolved_call(
                "pg_catalog.overlay",
                spans[0],
                Some("overlay"),
                overlay_args,
                &spans,
                schema,
            )?
            .0;
        // strata: the session's overlay, which takes a bit string too (bits.rs), where the
        // planners' is DataFusion's own.
        if let Some(overlay) = self.context_provider.get_function_meta("overlay") {
            return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                overlay,
                overlay_args,
            )));
        }
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_overlay(overlay_args)? {
                PlannerResult::Planned(expr) => return Ok(expr),
                PlannerResult::Original(args) => overlay_args = args,
            }
        }
        not_impl_err!("Overlay not supported by ExprPlanner: {overlay_args:?}")
    }

    /// strata: a cast to varchar or char as strata_varchar's or strata_bpchar's call (pgtypes.rs
    /// Modifier) of the value's text, its length the modifier, -1 for none: the call's field is
    /// the type's through the schemas strata recomputes before the analyzer, where a cast's
    /// logical field would take its operand's marks again (`2.5::numeric::varchar` would be
    /// numeric).
    /// `array` the array type cast to, of the dimensions of a literal's text.
    /// Any other type gives `expr` back: a caller cloning it first cloned the whole operand at
    /// each cast of a chain, recursively, on the segment of stack the planner's recursion was
    /// in (`1::int8::int8…` of 900 overflowed it).
    fn string_cast(
        &self,
        expr: Expr,
        field: &FieldRef,
        array: DataType,
    ) -> std::result::Result<Expr, Expr> {
        let (name, to) = match field {
            f if crate::values::is_varchar(f) => ("strata_varchar", DataType::Utf8),
            f if crate::values::is_bpchar(f) => ("strata_bpchar", DataType::Utf8),
            f if crate::values::is_name(f) => ("strata_name", DataType::Utf8),
            // An array's elements each (pgtypes's modifiers take a list of text).
            f => match crate::values::string_list(f) {
                Some(crate::values::Str::Varchar) => ("strata_varchar", array),
                Some(crate::values::Str::Bpchar) => ("strata_bpchar", array),
                Some(crate::values::Str::Name) => ("strata_name", array),
                Some(crate::values::Str::Text) | None => return Err(expr),
            },
        };
        let typmod = (field.metadata().get("strata.typmod"))
            .and_then(|t| t.parse::<i64>().ok())
            .unwrap_or(-1);
        let Some(udf) = self.context_provider.get_function_meta(name) else {
            return Err(expr);
        };
        Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
            udf,
            vec![Expr::Cast(Cast::new(Box::new(expr), to)), lit(typmod)],
        )))
    }

    fn sql_cast_to_expr(
        &self,
        expr: SQLExpr,
        data_type: &SQLDataType,
        format: Option<CastFormat>,
        kind: &CastKind,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        if let Some(format) = format {
            return not_impl_err!("CAST with format is not supported: {format}");
        }
        // strata: a domain's cast is its base type's, the value then checked against the
        // domain's constraints, each planned with VALUE a column of the base type replaced by the
        // value (Postgres's CoerceToDomain over the base type's coercion).
        if let Some(planner) = self.context_provider.get_type_planner()
            && let Some(domain) = planner.plan_domain(data_type)?
        {
            use datafusion_common::tree_node::{Transformed, TreeNode};
            let value = self.sql_cast_to_expr(
                expr,
                &domain.base,
                None,
                kind,
                schema,
                planner_context,
            )?;
            let (_, field) = value.to_field(schema)?;
            let field = field.as_ref().clone().with_name("value");
            let own = DFSchema::from_unqualified_fields(vec![field].into(), Default::default())?;
            let mut args = vec![value.clone()];
            for constraint in domain.constraints {
                let planned = self.sql_expr_to_logical_expr(
                    constraint,
                    &own,
                    &mut PlannerContext::new(),
                )?;
                let replaced = planned.transform(|e| {
                    Ok(match e {
                        Expr::Column(c) if c.relation.is_none() && c.name == "value" => {
                            Transformed::yes(value.clone())
                        }
                        e => Transformed::no(e),
                    })
                })?;
                args.push(replaced.data);
            }
            return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                domain.check,
                args,
            )));
        }

        let dt = self.convert_data_type_to_field(data_type)?;
        // strata: ARRAY[…] of constants cast to an array type is its constants each cast to the
        // element type, as Postgres coerces them (transformArrayExpr): one the type does not
        // read is refused at its place, not as the array's text. So are its sub-arrays', to
        // which Postgres passes the type down (`ARRAY[[1],[NULL]]::text[]`).
        fn cast_constants(array: &mut sqlparser::ast::Array, element: &SQLDataType) {
            if array.elem.iter().all(|e| matches!(e, SQLExpr::Value(_))) {
                array.elem = (std::mem::take(&mut array.elem).into_iter())
                    .map(|e| SQLExpr::Cast {
                        kind: CastKind::Cast,
                        expr: Box::new(e),
                        data_type: element.clone(),
                        array: false,
                        format: None,
                    })
                    .collect();
                return;
            }
            for e in &mut array.elem {
                if let SQLExpr::Array(sub) = e {
                    cast_constants(sub, element);
                }
            }
        }
        let expr = match (expr, data_type) {
            (SQLExpr::Array(mut array), SQLDataType::Array(_)) => {
                let mut element = data_type;
                while let SQLDataType::Array(
                    ArrayElemTypeDef::SquareBracket(inner, _)
                    | ArrayElemTypeDef::AngleBracket(inner),
                ) = element
                {
                    element = inner;
                }
                cast_constants(&mut array, element);
                SQLExpr::Array(array)
            }
            (expr, _) => expr,
        };
        let place = cast_place(&expr, kind);
        planner_context.typed_array = match (&expr, data_type) {
            (SQLExpr::Array(_), SQLDataType::Array(_)) => {
                crate::values::innermost(dt.data_type())
            }
            _ => None,
        };
        let expr = self.sql_expr_to_logical_expr(expr, schema, planner_context);
        planner_context.typed_array = None;
        let expr = expr?;
        // strata: refused where Postgres has no such cast (strata_cast, resolution.rs).
        if let Some(item) = crate::values::Item::of(&expr, schema, None) {
            self.cast_types(item, &dt, place)?;
        }
        // strata: an array literal's dimensions, its text's; an array's its own, as Postgres's
        // one array type of any dimensions, whose cast's `[][]` says nothing (strata's
        // multidim.rs). Other text, the type's.
        let ndims = match (&expr, dt.data_type()) {
            (Expr::Literal(ScalarValue::Utf8(Some(text)), _), DataType::List(_)) => {
                Some(crate::utils::array_text_ndims(text))
            }
            (expr, DataType::List(_)) => {
                let mut ndims = 0;
                let mut ty = expr.get_type(schema).ok();
                while let Some(DataType::List(item)) = ty {
                    ndims += 1;
                    ty = Some(item.data_type().clone());
                }
                (ndims > 0).then_some(ndims)
            }
            _ => None,
        };
        let nested = |ty: &DataType| {
            let Some(ndims) = ndims else {
                return ty.clone();
            };
            let mut ty = ty.clone();
            while let DataType::List(item) = &ty
                && let DataType::List(_) = item.data_type()
            {
                ty = item.data_type().clone();
            }
            for _ in 1..ndims {
                ty = DataType::List(Arc::new(Field::new_list_field(ty, true)));
            }
            ty
        };
        // strata: bpchar's text, and its varchar, is without its trailing spaces (Postgres's
        // rtrim1 cast); a char of another length pads or cuts its value as it is.
        // A bpchar[]'s text[] and varchar[], each element so.
        let text = |ty: &DataType| {
            matches!(
                ty,
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
            )
        };
        let string = match dt.data_type() {
            DataType::List(item) => {
                text(item.data_type())
                    && crate::values::string_list(&dt) != Some(crate::values::Str::Bpchar)
            }
            // An array's text is array_out's, its elements as they are.
            ty => {
                text(ty)
                    && !crate::values::is_bpchar(&dt)
                    && !matches!(expr.get_type(schema), Ok(DataType::List(_)))
            }
        };
        let expr = match string {
            true => self.bpchar_text(expr, schema),
            false => expr,
        };
        let expr = match self.string_cast(expr, &dt, nested(dt.data_type())) {
            Ok(cast) => return Ok(cast),
            Err(expr) => expr,
        };

        // numeric constants are treated as seconds (rather as nanoseconds)
        // to align with postgres / duckdb semantics
        let expr = match dt.data_type() {
            DataType::Timestamp(TimeUnit::Nanosecond, tz)
                if expr.get_type(schema)? == DataType::Int64 =>
            {
                Expr::Cast(Cast::new(
                    Box::new(expr),
                    DataType::Timestamp(TimeUnit::Second, tz.clone()),
                ))
            }
            _ => expr,
        };
        let dt = Arc::new(dt.as_ref().clone().with_data_type(nested(dt.data_type())));
        // strata: a cast to json[], jsonb[], uuid[] or jsonpath[] marked as one of its
        // dimensions (strata_typed), where the cast's logical field takes its operand's marks.
        if crate::values::typed_list_element(&dt).is_some()
            && let Some(mark) = dt.metadata().get("strata.pg_type")
        {
            let mut ndims = 0;
            let mut ty = dt.data_type();
            while let DataType::List(item) = ty {
                (ndims, ty) = (ndims + 1, item.data_type());
            }
            let name = format!("{}{}", mark.trim_end_matches("[]"), "[]".repeat(ndims));
            let mut metadata: std::collections::HashMap<String, String> =
                [("strata.pg_type".to_owned(), name)].into();
            // The elements' modifier (`bit(3)[]`'s), which the Casts rule applies to each.
            if let Some(typmod) = dt.metadata().get("strata.typmod") {
                metadata.insert("strata.typmod".to_owned(), typmod.clone());
            }
            let dt = Arc::new(dt.as_ref().clone().with_metadata(metadata));
            let cast = Expr::Cast(Cast::new_from_field(Box::new(expr), Arc::clone(&dt)));
            return Ok(self.as_typed(cast, &Some(dt)));
        }

        Ok(Expr::Cast(Cast::new_from_field(Box::new(expr), dt)))
    }

    /// Extracts the root expression and access chain from a compound expression.
    ///
    /// This function attempts to identify if a compound expression (like `a.b.c`) should be treated
    /// as a column reference with a qualifier (like `table.column`) or as a field access expression.
    ///
    /// # Arguments
    ///
    /// * `root` - The root SQL expression (e.g., the first part of `a.b.c`)
    /// * `access_chain` - Vector of access expressions (e.g., `.b` and `.c` parts)
    /// * `schema` - The schema to resolve column references against
    /// * `planner_context` - Context for planning expressions
    ///
    /// # Returns
    ///
    /// A tuple containing:
    /// * The resolved root expression
    /// * The remaining access chain that should be processed as field accesses
    fn extract_root_and_access_chain(
        &self,
        root: SQLExpr,
        mut access_chain: Vec<AccessExpr>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<(Expr, Vec<AccessExpr>)> {
        let SQLExpr::Identifier(root_ident) = root else {
            let root = self.sql_expr_to_logical_expr(root, schema, planner_context)?;
            return Ok((root, access_chain));
        };

        let mut compound_idents = vec![root_ident];
        let first_non_ident = access_chain
            .iter()
            .position(|access| !matches!(access, AccessExpr::Dot(SQLExpr::Identifier(_))))
            .unwrap_or(access_chain.len());
        for access in access_chain.drain(0..first_non_ident) {
            if let AccessExpr::Dot(SQLExpr::Identifier(ident)) = access {
                compound_idents.push(ident);
            } else {
                return internal_err!("Expected identifier in access chain");
            }
        }

        let root = if compound_idents.len() == 1 {
            self.sql_identifier_to_expr(
                compound_idents.pop().unwrap(),
                schema,
                planner_context,
            )?
        } else {
            self.sql_compound_identifier_to_expr(
                compound_idents,
                schema,
                planner_context,
            )?
        };
        Ok((root, access_chain))
    }

    fn sql_compound_field_access_to_expr(
        &self,
        root: SQLExpr,
        access_chain: Vec<AccessExpr>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        // strata: where Postgres places a subscripted value, which sqlparser's span gives: inside
        // its parentheses, a typed literal at its string.
        let place = Some(root.span());
        let (root, access_chain) = self.extract_root_and_access_chain(
            root,
            access_chain,
            schema,
            planner_context,
        )?;
        if let Some(expr) =
            self.array_subscripts(&root, &access_chain, schema, planner_context)?
        {
            return Ok(expr);
        }
        if let Some(expr) = self.geometric_subscripts(
            &root,
            place,
            &access_chain,
            schema,
            planner_context,
        )? {
            return Ok(expr);
        }
        let fields = access_chain
            .into_iter()
            .map(|field| match field {
                AccessExpr::Subscript(subscript) => {
                    match subscript {
                        Subscript::Index { index } => {
                            // index can be a name, in which case it is a named field access
                            match index {
                                SQLExpr::Value(ValueWithSpan {
                                    value:
                                        Value::SingleQuotedString(s)
                                        | Value::DoubleQuotedString(s),
                                    span: _,
                                }) => Ok(Some(GetFieldAccess::NamedStructField {
                                    name: ScalarValue::from(s),
                                })),
                                SQLExpr::JsonAccess { .. } => {
                                    not_impl_err!("JsonAccess")
                                }
                                // otherwise treat like a list index
                                _ => Ok(Some(GetFieldAccess::ListIndex {
                                    key: Box::new(self.sql_expr_to_logical_expr(
                                        index,
                                        schema,
                                        planner_context,
                                    )?),
                                })),
                            }
                        }
                        Subscript::Slice {
                            lower_bound,
                            upper_bound,
                            stride,
                        } => {
                            // Means access like [:2]
                            let lower_bound = if let Some(lower_bound) = lower_bound {
                                self.sql_expr_to_logical_expr(
                                    lower_bound,
                                    schema,
                                    planner_context,
                                )
                            } else {
                                not_impl_err!("Slice subscript requires a lower bound")
                            }?;

                            // means access like [2:]
                            let upper_bound = if let Some(upper_bound) = upper_bound {
                                self.sql_expr_to_logical_expr(
                                    upper_bound,
                                    schema,
                                    planner_context,
                                )
                            } else {
                                not_impl_err!("Slice subscript requires an upper bound")
                            }?;

                            // stride, default to 1
                            let stride = if let Some(stride) = stride {
                                self.sql_expr_to_logical_expr(
                                    stride,
                                    schema,
                                    planner_context,
                                )?
                            } else {
                                lit(1i64)
                            };

                            Ok(Some(GetFieldAccess::ListRange {
                                start: Box::new(lower_bound),
                                stop: Box::new(upper_bound),
                                stride: Box::new(stride),
                            }))
                        }
                    }
                }
                AccessExpr::Dot(expr) => match expr {
                    SQLExpr::Value(ValueWithSpan {
                        value: Value::SingleQuotedString(s) | Value::DoubleQuotedString(s),
                        span    : _
                    }) => Ok(Some(GetFieldAccess::NamedStructField {
                        name: ScalarValue::from(s),
                    })),
                    // strata: Postgres's field selection, `(jsonb_each(j)).key`.
                    SQLExpr::Identifier(ident) => Ok(Some(GetFieldAccess::NamedStructField {
                        name: ScalarValue::from(self.ident_normalizer.normalize(ident.clone())),
                    })),
                    _ => {
                        not_impl_err!(
                            "Dot access not supported for non-string expr: {expr:?}"
                        )
                    }
                },
            })
            .collect::<Result<Vec<_>>>()?;

        fields
            .into_iter()
            .flatten()
            .try_fold(root, |expr, field_access| {
                // strata: an element of a varchar(n)[] or char(n)[] is a varchar(n) or a
                // char(n), a slice of one its array, which DataFusion's list functions lose.
                let strings = (expr.to_field(schema).ok())
                    .and_then(|(_, f)| crate::values::string_list_element(&f));
                let index = matches!(field_access, GetFieldAccess::ListIndex { .. });
                let accessed = self.plan_field_access(expr, field_access, schema)?;
                Ok(match strings {
                    Some((to, len)) if index => self.string_element(accessed, to, len),
                    Some((to, len)) => self.as_string_list(accessed, to, len),
                    None => accessed,
                })
            })
    }

    /// strata: the subscripts of a geometric value (strata_geo_element, strata's geo_ops.rs),
    /// Postgres's raw_array_subscript_handler of point, line, lseg and box: one subscripting of
    /// them all, as of an array (`b[0][1]` is NULL), with the place of the value, which a type
    /// of no subscripts is refused at. None of other values.
    fn geometric_subscripts(
        &self,
        root: &Expr,
        place: Option<Span>,
        chain: &[AccessExpr],
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Option<Expr>> {
        // A cast's own field holds its mark (`point '(1,2)'`): its to_field has its operand's.
        let field = match root {
            Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. }) => {
                Some(Arc::clone(field))
            }
            root => root.to_field(schema).ok().map(|(_, f)| f),
        };
        let mark = field.and_then(|f| {
            f.metadata()
                .get("strata.pg_type")
                .filter(|t| crate::values::is_geo_mark(t))
                .cloned()
        });
        let Some(udf) = self.context_provider.get_function_meta("strata_geo_element") else {
            return Ok(None);
        };
        let Some(mark) = mark.filter(|_| !chain.is_empty()) else {
            return Ok(None);
        };
        let (mut slice, mut subscripts) = (false, Vec::new());
        for access in chain {
            match access {
                AccessExpr::Subscript(Subscript::Index { index }) => subscripts.push(
                    self.subscript(index.clone(), schema, planner_context)?,
                ),
                AccessExpr::Subscript(Subscript::Slice { .. }) => slice = true,
                AccessExpr::Dot(_) => return Ok(None),
            }
        }
        let (line, column) = place.map_or((0, 0), |s| (s.start.line, s.start.column));
        let mut args = vec![
            root.clone(),
            lit(mark),
            lit(line as i64),
            lit(column as i64),
            lit(slice),
        ];
        if !slice {
            args.extend(subscripts);
        }
        Ok(Some(Expr::ScalarFunction(ScalarFunction::new_udf(udf, args))))
    }

    /// strata: Postgres's subscripts of an array of any dimensions (strata's multidim.rs), where
    /// DataFusion's take each subscript of the outermost list and count a negative one from the
    /// end. Plain subscripts are strata_array_element, NULL but one for each dimension. With a
    /// slice among them each is a slice, `[i]` `[1:i]`, an omitted bound the array's own:
    /// strata_array_slice. An element of array_agg(...) is so the array's, where DataFusion's
    /// planner makes it nth_value. None for other subscripts, which DataFusion's planners take.
    pub(crate) fn array_subscripts(
        &self,
        root: &Expr,
        chain: &[AccessExpr],
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Option<Expr>> {
        let Ok(mut element) = root.get_type(schema) else {
            return Ok(None);
        };
        let mut ndims = 0;
        while let DataType::List(item) = element {
            ndims += 1;
            element = item.data_type().clone();
        }
        if ndims == 0 {
            return Ok(None);
        }
        // Each subscript: whether it is a slice, its lower bound and its upper.
        let mut subscripts = Vec::with_capacity(chain.len());
        for access in chain {
            subscripts.push(match access {
                AccessExpr::Subscript(Subscript::Index {
                    index:
                        SQLExpr::Value(ValueWithSpan {
                            value: Value::DoubleQuotedString(_),
                            ..
                        })
                        | SQLExpr::JsonAccess { .. },
                }) => return Ok(None),
                AccessExpr::Subscript(Subscript::Index { index }) => {
                    (false, None, Some(index.clone()))
                }
                AccessExpr::Subscript(Subscript::Slice {
                    lower_bound,
                    upper_bound,
                    stride: None,
                }) => (true, lower_bound.clone(), upper_bound.clone()),
                _ => return Ok(None),
            });
        }
        let slice = subscripts.iter().any(|(slice, ..)| *slice);
        let name = match slice {
            true => "strata_array_slice",
            false => "strata_array_element",
        };
        let Some(udf) = self.context_provider.get_function_meta(name) else {
            return not_impl_err!("array subscripts");
        };
        let mut args = vec![root.clone()];
        if !slice {
            for (_, _, index) in subscripts {
                let index = index.expect("a plain subscript has its index");
                args.push(self.subscript(index, schema, planner_context)?);
            }
            let element = Expr::ScalarFunction(ScalarFunction::new_udf(udf, args));
            // An element of a varchar(n)[] or char(n)[] is a varchar(n) or a char(n): the
            // marks of the array, on its field of any dimensions.
            let strings = root.to_field(schema).ok().and_then(|(_, field)| {
                let mut ty = field.data_type();
                while let DataType::List(item) = ty
                    && let DataType::List(_) = item.data_type()
                {
                    ty = item.data_type();
                }
                let flat = field.as_ref().clone().with_data_type(ty.clone());
                crate::values::string_list_element(&flat)
            });
            // A json[]'s, jsonb[]'s, uuid[]'s or jsonpath[]'s element is a json, jsonb, uuid or
            // jsonpath.
            let typed = (root.to_field(schema).ok())
                .and_then(|(_, f)| crate::values::typed_list_element(&f));
            return Ok(Some(match (strings, typed) {
                (Some((to, len)), _) => self.string_element(element, to, len),
                (None, Some(typed)) => self.as_typed(element, &Some(typed)),
                (None, None) => element,
            }));
        }
        for (slice, lower, upper) in subscripts {
            let mut bound = |bound: Option<SQLExpr>, omitted: i64| match bound {
                Some(bound) => self.subscript(bound, schema, planner_context),
                None => Ok(lit(omitted)),
            };
            args.push(match slice {
                true => bound(lower, i64::MIN)?,
                false => lit(1i64),
            });
            args.push(bound(upper, i64::MAX)?);
        }
        Ok(Some(Expr::ScalarFunction(ScalarFunction::new_udf(
            udf, args,
        ))))
    }

    fn plan_field_access(
        &self,
        expr: Expr,
        field_access: GetFieldAccess,
        schema: &DFSchema,
    ) -> Result<Expr> {
        let mut field_access_expr = RawFieldAccessExpr { expr, field_access };
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_field_access(field_access_expr, schema)? {
                PlannerResult::Planned(expr) => return Ok(expr),
                PlannerResult::Original(expr) => {
                    field_access_expr = expr;
                }
            }
        }
        not_impl_err!(
            "GetFieldAccess not supported by ExprPlanner: {field_access_expr:?}"
        )
    }
}

/// strata: the geometric type `field` is marked as (`point`), `""` of another or none.
pub(crate) fn geo_type(field: Option<&FieldRef>) -> String {
    (field.and_then(|f| f.metadata().get("strata.pg_type")))
        .filter(|t| crate::values::is_geo_mark(t))
        .cloned()
        .unwrap_or_default()
}

/// Plans a `<left> <op> ANY(<right>)` expression for non-subquery operands.
///
/// strata: with Postgres's NULL semantics (ExecEvalScalarArrayOp), as plan_all_op's: true if a
/// comparison is, else NULL if the left side or an element is NULL (`5 < ANY(ARRAY[2, NULL])`),
/// else false; the array's bounds and array_has skip NULL elements.
///
/// ```text
/// CASE
///   WHEN arr IS NULL        → NULL
///   WHEN empty              → FALSE
///   WHEN lhs IS NULL        → NULL
///   WHEN decisive_condition → TRUE
///   WHEN has_nulls          → NULL
///   ELSE                    → FALSE
/// END
/// ```
fn plan_any_op(
    left_expr: Expr,
    right_expr: Expr,
    compare_op: &BinaryOperator,
    null: ScalarValue,
) -> Result<Expr> {
    let decisive_condition = match compare_op {
        BinaryOperator::Eq => array_has(right_expr.clone(), left_expr.clone()),
        BinaryOperator::NotEq => {
            let min = array_min(right_expr.clone());
            let max = array_max(right_expr.clone());
            // NOT EQ is true when either bound differs from left
            min.not_eq(left_expr.clone())
                .or(max.not_eq(left_expr.clone()))
        }
        BinaryOperator::Gt => array_min(right_expr.clone()).lt(left_expr.clone()),
        BinaryOperator::Lt => array_max(right_expr.clone()).gt(left_expr.clone()),
        BinaryOperator::GtEq => array_min(right_expr.clone()).lt_eq(left_expr.clone()),
        BinaryOperator::LtEq => array_max(right_expr.clone()).gt_eq(left_expr.clone()),
        _ => {
            return plan_err!(
                "Unsupported AnyOp: '{compare_op}', only '=', '<>', '>', '<', '>=', '<=' are supported"
            );
        }
    };
    let has_nulls =
        array_position(right_expr.clone(), lit(null), lit(1i64)).is_not_null();
    let null_bool = lit(ScalarValue::Boolean(None));
    when(right_expr.clone().is_null(), null_bool.clone())
        .when(cardinality(right_expr).eq(lit(0u64)), lit(false))
        .when(left_expr.is_null(), null_bool.clone())
        .when(decisive_condition, lit(true))
        .when(has_nulls, null_bool)
        .otherwise(lit(false))
}

/// Plans `needle <compare_op> ALL(haystack)` with proper SQL NULL semantics.
///
/// CASE/WHEN structure:
///   WHEN arr IS NULL        → NULL
///   WHEN empty              → TRUE
///   WHEN lhs IS NULL        → NULL
///   WHEN decisive_condition → FALSE
///   WHEN has_nulls          → NULL
///   ELSE                    → TRUE
fn plan_all_op(
    needle: &Expr,
    haystack: &Expr,
    compare_op: &BinaryOperator,
    null: ScalarValue,
) -> Result<Expr> {
    let null_arr_check = haystack.clone().is_null();
    let empty_check = cardinality(haystack.clone()).eq(lit(0u64));
    let null_lhs_check = needle.clone().is_null();
    // DataFusion's array_position uses is_null() checks internally (not equality),
    // so it can locate NULL elements even though NULL = NULL is NULL in standard SQL.
    let has_nulls = array_position(haystack.clone(), lit(null), lit(1i64)).is_not_null();

    let decisive_condition = match compare_op {
        BinaryOperator::NotEq => array_has(haystack.clone(), needle.clone()),
        BinaryOperator::Eq => {
            let all_equal = array_min(haystack.clone())
                .eq(needle.clone())
                .and(array_max(haystack.clone()).eq(needle.clone()));
            Expr::Not(Box::new(all_equal))
        }
        BinaryOperator::Gt => {
            Expr::Not(Box::new(needle.clone().gt(array_max(haystack.clone()))))
        }
        BinaryOperator::Lt => {
            Expr::Not(Box::new(needle.clone().lt(array_min(haystack.clone()))))
        }
        BinaryOperator::GtEq => {
            Expr::Not(Box::new(needle.clone().gt_eq(array_max(haystack.clone()))))
        }
        BinaryOperator::LtEq => {
            Expr::Not(Box::new(needle.clone().lt_eq(array_min(haystack.clone()))))
        }
        _ => {
            return plan_err!(
                "Unsupported AllOp: '{compare_op}', only '=', '<>', '>', '<', '>=', '<=' are supported"
            );
        }
    };

    let null_bool = lit(ScalarValue::Boolean(None));
    when(null_arr_check, null_bool.clone())
        .when(empty_check, lit(true))
        .when(null_lhs_check, null_bool.clone())
        .when(decisive_condition, lit(false))
        .when(has_nulls, null_bool)
        .otherwise(lit(true))
}

/// strata: `INTERVAL 'text' [fields] [(p)]` as Postgres reads it: the cast of the text to the
/// interval of those fields and precision, which reads the text with Postgres's interval input,
/// fields named in the text or by the type (`INTERVAL '1' DAY`, `INTERVAL '1-2' YEAR TO MONTH`).
/// DataFusion's own reading takes neither a field range nor Postgres's syntax. `Err`: not text,
/// or fields no interval type has, for DataFusion's.
pub(crate) fn pg_interval(
    interval: sqlparser::ast::Interval,
) -> std::result::Result<SQLExpr, sqlparser::ast::Interval> {
    use sqlparser::ast::IntervalFields as F;
    let text = matches!(
        interval.value.as_ref(),
        SQLExpr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(_),
            ..
        })
    );
    let place = |f: &Option<DateTimeField>| match f {
        None => Some(None),
        Some(DateTimeField::Year | DateTimeField::Years) => Some(Some(0)),
        Some(DateTimeField::Month | DateTimeField::Months) => Some(Some(1)),
        Some(DateTimeField::Day | DateTimeField::Days) => Some(Some(2)),
        Some(DateTimeField::Hour | DateTimeField::Hours) => Some(Some(3)),
        Some(DateTimeField::Minute | DateTimeField::Minutes) => Some(Some(4)),
        Some(DateTimeField::Second | DateTimeField::Seconds) => Some(Some(5)),
        Some(_) => None,
    };
    let (Some(leading), Some(last), true) = (
        place(&interval.leading_field),
        place(&interval.last_field),
        text,
    ) else {
        return Err(interval);
    };
    let fields = match (leading, last) {
        (None, None) => None,
        (Some(0), None) => Some(F::Year),
        (Some(1), None) => Some(F::Month),
        (Some(2), None) => Some(F::Day),
        (Some(3), None) => Some(F::Hour),
        (Some(4), None) => Some(F::Minute),
        (Some(5), None) => Some(F::Second),
        (Some(0), Some(1)) => Some(F::YearToMonth),
        (Some(2), Some(3)) => Some(F::DayToHour),
        (Some(2), Some(4)) => Some(F::DayToMinute),
        (Some(2), Some(5)) => Some(F::DayToSecond),
        (Some(3), Some(4)) => Some(F::HourToMinute),
        (Some(3), Some(5)) => Some(F::HourToSecond),
        (Some(4), Some(5)) => Some(F::MinuteToSecond),
        _ => return Err(interval),
    };
    // `SECOND(p)` alone gives its precision as the leading one.
    let second = matches!(fields, Some(F::Second));
    if interval.leading_precision.is_some() && !second {
        return Err(interval);
    }
    let precision = interval
        .fractional_seconds_precision
        .or(interval.leading_precision);
    Ok(SQLExpr::Cast {
        kind: CastKind::Cast,
        expr: interval.value,
        data_type: SQLDataType::Interval { fields, precision },
        format: None,
        array: false,
    })
}

/// strata: a NULL of `array`'s elements' type, which ANY and ALL find NULL elements by:
/// array_position coerces an untyped NULL to no bytea (`'\x01' = ANY(byteas)`).
fn element_null(array: &Expr, schema: &DFSchema) -> ScalarValue {
    match array.to_field(schema) {
        Ok((_, field)) => match field.data_type() {
            DataType::List(item) if !matches!(item.data_type(), DataType::List(_)) => {
                ScalarValue::try_from(item.data_type()).unwrap_or(ScalarValue::Null)
            }
            _ => ScalarValue::Null,
        },
        Err(_) => ScalarValue::Null,
    }
}

/// strata: `x`, a parameter of no type yet, as the type of `array`'s elements it is compared
/// with (`$1 = ANY(ARRAY[1, 2])` an int4), as Postgres types it.
/// strata: `@>`, `<@` and `&&` of arrays, planned as array_has_all and array_has_any, NULL of a
/// NULL array as Postgres's strict arraycontains, arraycontained and arrayoverlap are: DataFusion's
/// find a NULL holds no elements (`'{1}' @> NULL::int[]` true).
fn strict_containment(expr: Expr) -> Result<Expr> {
    match &expr {
        Expr::ScalarFunction(f)
            if matches!(f.name(), "array_has_all" | "array_has_any") && f.args.len() == 2 =>
        {
            let nulls = f.args[0].clone().is_null().or(f.args[1].clone().is_null());
            when(nulls, Expr::Literal(ScalarValue::Boolean(None), None))
                .otherwise(expr)
        }
        _ => Ok(expr),
    }
}

fn as_element(x: Expr, array: &Expr, schema: &DFSchema) -> Expr {
    let Ok((_, field)) = array.to_field(schema) else {
        return x;
    };
    match field.data_type() {
        DataType::List(element) if crate::values::is_untyped_parameter(&x) => {
            let element = crate::values::typed_list_element(&field)
                .unwrap_or_else(|| Arc::clone(element));
            crate::values::as_common(x, &Some(element))
        }
        // strata: next to "char"s, an unknown is read as one by the cast to their field
        // (charin, `'ab' = ANY('{a}'::"char"[])`); next to uuids, macaddrs, macaddr8s and bit
        // strings, whose text is canonical, by their input (`'A0EEBC99-…' = ANY(uuids)`,
        // `'x6' = ANY(bits)`): array_has compares the elements as text. Next to moneys by
        // cash_in, timetzs by timetz_in, where the elements' Int64 would read it as a bigint.
        // Next to a user's enums by its enum_in, whose values carry their order keys.
        DataType::List(_)
            if crate::values::is_unknown(&x)
                && let Some(element) = crate::values::typed_list_element(&field)
                    .filter(|f| {
                        f.metadata().contains_key("strata.pg_char")
                            || f.metadata().get("strata.pg_type").is_some_and(|t| {
                                matches!(
                                    t.as_str(),
                                    "uuid"
                                        | "macaddr"
                                        | "macaddr8"
                                        | "money"
                                        | "timetz"
                                        | "inet"
                                        | "cidr"
                                ) || crate::values::is_bit_mark(t)
                                    || crate::values::is_enum_mark(t)
                            })
                    }) =>
        {
            Expr::Cast(Cast::new_from_field(
                Box::new(x),
                crate::values::compared_as(&element),
            ))
        }
        // strata: an unknown literal is of the elements' type, as Postgres reads it; array_has
        // coerces text to none (`'1 day' = ANY(intervals)`, `'2' = ANY(ints)`). Text elements,
        // jsonb's and numeric's among them, compare with it as they are.
        DataType::List(element)
            if crate::values::is_unknown(&x)
                && !matches!(
                    element.data_type(),
                    DataType::Utf8
                        | DataType::LargeUtf8
                        | DataType::Utf8View
                        | DataType::List(_)
                ) =>
        {
            Expr::Cast(Cast::new(Box::new(x), element.data_type().clone()))
        }
        // strata: a numeric next to floats, which Postgres compares as double precision
        // (`1.5 = ANY(reals)`): array_has finds no common type of a decimal and a float.
        DataType::List(element)
            if matches!(element.data_type(), DataType::Float32 | DataType::Float64)
                && matches!(
                    x.get_type(schema),
                    Ok(DataType::Decimal128(..) | DataType::Decimal256(..))
                ) =>
        {
            Expr::Cast(Cast::new(Box::new(x), DataType::Float64))
        }
        _ => x,
    }
}

/// strata: `left op right`, an unknown literal next to an interval, a number or a boolean read as
/// the other operand's type, as Postgres reads it: `i > '1 day'`, `f * '2'`, `t = 'yes'`, `b <<
/// '2'` (a shift's count an integer). DataFusion has no coercion of text to these for most
/// operators, and would refuse the expression here, before strata's rules see it.
fn read_unknown(
    left: Expr,
    op: Operator,
    right: Expr,
    schema: &DFSchema,
) -> (Expr, Expr) {
    use Operator::*;
    let comparison = matches!(
        op,
        Eq | NotEq | Lt | LtEq | Gt | GtEq | IsDistinctFrom | IsNotDistinctFrom
    );
    let arithmetic = matches!(
        op,
        Plus | Minus | Multiply | Divide | Modulo | BitwiseAnd | BitwiseOr | BitwiseXor
    );
    let shift = matches!(op, BitwiseShiftLeft | BitwiseShiftRight);
    let read_as = |e: &Expr| match crate::values::pg_type_of(e, schema) {
        Some(ty @ DataType::Interval(IntervalUnit::MonthDayNano)) if comparison => {
            Some(ty)
        }
        Some(DataType::Boolean) if comparison => Some(DataType::Boolean),
        Some(ty) if shift && ty.is_integer() => Some(DataType::Int32),
        // A decimal's literal is numeric's, whose rules read an unknown next to it (numeric.rs).
        Some(ty)
            if (comparison || arithmetic) && (ty.is_integer() || ty.is_floating()) =>
        {
            Some(ty)
        }
        _ => None,
    };
    // Compared with a "char", read by charin, as the field's cast makes it (pgtypes.rs): its
    // first byte (`'ab' = 'a'::"char"`).
    let char_of = |e: &Expr| {
        (crate::values::Item::of(e, schema, None).map(|item| item.field))
            .filter(|f| comparison && f.metadata().contains_key("strata.pg_char"))
    };
    // Compared with a money, by cash_in, as the field's cast makes it (pgtypes.rs): its cents
    // are an Int64 that would read `'$5'` as bigint. Its arithmetic is money.rs's Operators'.
    // A timetz's by timetz_in, as its Int64 is strata's.
    let money_of = |e: &Expr| {
        (crate::values::Item::of(e, schema, None).map(|item| item.field)).filter(|f| {
            comparison && (crate::values::is_money(f) || crate::values::is_timetz(f))
        })
    };
    let read = |e: &Expr| {
        money_of(e)
            .or_else(|| read_as(e).map(crate::values::plain))
            .or_else(|| char_of(e))
    };
    let (lt, rt) = (read(&left), read(&right));
    // A timetz reads an unknown, and casts a time (time_timetz); others it has no operator with,
    // which strata's rules refuse (`t = 5::bigint`), where timetz_in would read the number.
    let to_timetz = |e: &Expr| {
        crate::values::is_unknown(e)
            || crate::values::is_untyped_parameter(e)
            || e.unnamed_field(schema).is_ok_and(|f| {
                matches!(f.data_type(), DataType::Time64(_)) || crate::values::is_timetz(&f)
            })
    };
    let lt = lt.filter(|f| !crate::values::is_timetz(f) || to_timetz(&right));
    let rt = rt.filter(|f| !crate::values::is_timetz(f) || to_timetz(&left));
    // A parameter is of the other side's field, its marks too: `t.oid = $1` an oid, as
    // Postgres describes it (tokio-postgres binds a u32 there), where its plain type is int4.
    let typed = |e: Expr, other: &Expr, ty: &Option<FieldRef>| {
        let ty = match (crate::values::is_untyped_parameter(&e), ty) {
            // A cast's own field, its marks included (`'1'::money = $1` a money).
            (true, Some(t)) => Some(match crate::values::Item::of(other, schema, None) {
                Some(item) if item.field.data_type() == t.data_type() => item.field,
                _ => Arc::clone(t),
            }),
            _ => ty.clone(),
        };
        crate::values::as_common(e, &ty)
    };
    // strata: compared with a catalog oid (an Int32 datafusion-pg-catalog marks), an unknown
    // stays one for strata's resolution, which reads it by oidin (`type oid`, past int4's range).
    let oid = |e: &Expr| {
        comparison
            && e.unnamed_field(schema).is_ok_and(|f| {
                *f.data_type() == DataType::Int32
                    && f.metadata().contains_key("pg.oid_alias")
            })
    };
    let (lt, rt) = (
        lt.filter(|_| !(oid(&left) && crate::values::is_unknown(&right))),
        rt.filter(|_| !(oid(&right) && crate::values::is_unknown(&left))),
    );
    let (left, right) = match shift {
        // The count is read as an integer; an unknown shifted is not.
        true => {
            let right = typed(right, &left, &lt);
            (left, right)
        }
        false => {
            let l = typed(left.clone(), &right, &rt);
            (l, typed(right, &left, &lt))
        }
    };
    (left, right)
}

/// strata: the collation `e` has explicitly, as Postgres's collation state carries one up: a
/// COLLATE's, through parentheses and `||`.
fn explicit_collation(e: &SQLExpr) -> Option<&sqlparser::ast::ObjectName> {
    match e {
        SQLExpr::Collate { collation, .. } => Some(collation),
        SQLExpr::Nested(e) => explicit_collation(e),
        SQLExpr::BinaryOp {
            left,
            op: BinaryOperator::StringConcat,
            right,
        } => explicit_collation(left).or_else(|| explicit_collation(right)),
        _ => None,
    }
}

/// strata: the operators Postgres compares two row constructors with pair by pair.
fn row_compared(op: &BinaryOperator) -> bool {
    use BinaryOperator::*;
    matches!(op, Eq | NotEq | Lt | LtEq | Gt | GtEq)
}

/// strata: the items of a row constructor, `ROW(a, b)` or `(a, b)`.
fn row_items(e: &SQLExpr) -> Option<Vec<SQLExpr>> {
    use sqlparser::ast::{FunctionArg, FunctionArgExpr, FunctionArguments};
    match e {
        SQLExpr::Tuple(items) => Some(items.clone()),
        SQLExpr::Function(f)
            if f.name.to_string().eq_ignore_ascii_case("row")
                && f.over.is_none()
                && f.filter.is_none()
                && f.within_group.is_empty()
                && matches!(f.parameters, FunctionArguments::None) =>
        {
            let FunctionArguments::List(list) = &f.args else {
                return None;
            };
            if list.duplicate_treatment.is_some() || !list.clauses.is_empty() {
                return None;
            }
            (list.args.iter())
                .map(|a| match a {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e.clone()),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()
                .filter(|items| !items.is_empty())
        }
        _ => None,
    }
}

/// strata: `a op b` of two rows of as many items, as Postgres compares them: `=` of every pair,
/// `<>` of any, and an ordering by the first pair that differs, `<` or `>` of the pairs before the
/// last (make_row_comparison_op, RowCompareExpr).
fn row_comparison(op: BinaryOperator, a: Vec<SQLExpr>, b: Vec<SQLExpr>) -> SQLExpr {
    let pair = |l: &SQLExpr, op: BinaryOperator, r: &SQLExpr| SQLExpr::BinaryOp {
        left: Box::new(l.clone()),
        op,
        right: Box::new(r.clone()),
    };
    let join = |l: SQLExpr, op: BinaryOperator, r: SQLExpr| SQLExpr::BinaryOp {
        left: Box::new(l),
        op,
        right: Box::new(r),
    };
    let pairs = a.iter().zip(&b);
    match op {
        BinaryOperator::Eq | BinaryOperator::NotEq => {
            let joined = match op {
                BinaryOperator::Eq => BinaryOperator::And,
                _ => BinaryOperator::Or,
            };
            pairs
                .map(|(l, r)| pair(l, op.clone(), r))
                .reduce(|acc, e| join(acc, joined.clone(), e))
                .expect("rows have items")
        }
        _ => {
            let strict = match op {
                BinaryOperator::LtEq => BinaryOperator::Lt,
                BinaryOperator::GtEq => BinaryOperator::Gt,
                ref op => op.clone(),
            };
            let mut pairs: Vec<_> = pairs.collect();
            let (last_l, last_r) = pairs.pop().expect("rows have items");
            let mut e = pair(last_l, op, last_r);
            for (l, r) in pairs.into_iter().rev() {
                let tie = pair(l, BinaryOperator::Eq, r);
                let rest = join(tie, BinaryOperator::And, e);
                e = join(pair(l, strict.clone(), r), BinaryOperator::Or, rest);
            }
            e
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::datatypes::{Field, Schema};
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    use datafusion_common::TableReference;
    use datafusion_common::config::ConfigOptions;
    use datafusion_expr::logical_plan::builder::LogicalTableSource;
    use datafusion_expr::{
        AggregateUDF, HigherOrderUDF, ScalarUDF, TableSource, WindowUDF,
    };

    use super::*;

    struct TestContextProvider {
        options: ConfigOptions,
        tables: HashMap<String, Arc<dyn TableSource>>,
    }

    impl TestContextProvider {
        pub fn new() -> Self {
            let mut tables = HashMap::new();
            tables.insert(
                "table1".to_string(),
                create_table_source(vec![Field::new(
                    "column1".to_string(),
                    DataType::Utf8,
                    false,
                )]),
            );

            Self {
                options: Default::default(),
                tables,
            }
        }
    }

    impl ContextProvider for TestContextProvider {
        fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>> {
            match self.tables.get(name.table()) {
                Some(table) => Ok(Arc::clone(table)),
                _ => plan_err!("Table not found: {}", name.table()),
            }
        }

        fn get_function_meta(&self, _name: &str) -> Option<Arc<ScalarUDF>> {
            None
        }

        fn get_higher_order_meta(&self, _name: &str) -> Option<Arc<HigherOrderUDF>> {
            None
        }

        fn get_aggregate_meta(&self, name: &str) -> Option<Arc<AggregateUDF>> {
            match name {
                "sum" => Some(datafusion_functions_aggregate::sum::sum_udaf()),
                _ => None,
            }
        }

        fn get_variable_type(&self, _variable_names: &[String]) -> Option<DataType> {
            None
        }

        fn options(&self) -> &ConfigOptions {
            &self.options
        }

        fn get_window_meta(&self, _name: &str) -> Option<Arc<WindowUDF>> {
            None
        }

        fn udf_names(&self) -> Vec<String> {
            Vec::new()
        }

        fn higher_order_function_names(&self) -> Vec<String> {
            Vec::new()
        }

        fn udaf_names(&self) -> Vec<String> {
            vec!["sum".to_string()]
        }

        fn udwf_names(&self) -> Vec<String> {
            Vec::new()
        }
    }

    fn create_table_source(fields: Vec<Field>) -> Arc<dyn TableSource> {
        Arc::new(LogicalTableSource::new(Arc::new(
            Schema::new_with_metadata(fields, HashMap::new()),
        )))
    }

    macro_rules! test_stack_overflow {
        ($name:ident, $num_expr:expr) => {
            #[test]
            fn $name() {
                let schema = DFSchema::empty();
                let mut planner_context = PlannerContext::default();

                let expr_str = (0..$num_expr)
                    .map(|i| format!("column1 = 'value{:?}'", i))
                    .collect::<Vec<String>>()
                    .join(" OR ");

                let dialect = GenericDialect {};
                let mut parser = Parser::new(&dialect)
                    .try_with_sql(expr_str.as_str())
                    .unwrap();
                let sql_expr = parser.parse_expr().unwrap();

                let context_provider = TestContextProvider::new();
                let sql_to_rel = SqlToRel::new(&context_provider);

                // Should not stack overflow
                sql_to_rel
                    .sql_expr_to_logical_expr(sql_expr, &schema, &mut planner_context)
                    .unwrap();
            }
        };
    }

    test_stack_overflow!(test_stack_overflow_64, 64);
    test_stack_overflow!(test_stack_overflow_128, 128);
    test_stack_overflow!(test_stack_overflow_256, 256);
    test_stack_overflow!(test_stack_overflow_512, 512);
    test_stack_overflow!(test_stack_overflow_1024, 1024);
    test_stack_overflow!(test_stack_overflow_2048, 2048);
    test_stack_overflow!(test_stack_overflow_4096, 4096);
    test_stack_overflow!(test_stack_overflow_8192, 8192);
    #[test]
    fn test_sql_to_expr_with_alias() {
        let schema = DFSchema::empty();
        let mut planner_context = PlannerContext::default();

        let expr_str = "SUM(int_col) as sum_int_col";

        let dialect = GenericDialect {};
        let mut parser = Parser::new(&dialect).try_with_sql(expr_str).unwrap();
        // from sqlparser
        let sql_expr = parser.parse_expr_with_alias().unwrap();

        let context_provider = TestContextProvider::new();
        let sql_to_rel = SqlToRel::new(&context_provider);

        let expr = sql_to_rel
            .sql_expr_to_logical_expr_with_alias(sql_expr, &schema, &mut planner_context)
            .unwrap();

        assert!(matches!(expr, Expr::Alias(_)));
    }
}

/// strata: where Postgres points at a cast: its `::` after the operand, or its CAST before it,
/// the `nth` such word from there. sqlparser's span of a cast is its operand's, so the casts the
/// operand ends or begins in, through parentheses, have their words first.
fn cast_place(expr: &SQLExpr, kind: &CastKind) -> (Span, &'static str, usize) {
    let double_colon = matches!(kind, CastKind::DoubleColon);
    let mut nth = 0;
    let mut operand = expr;
    loop {
        match operand {
            SQLExpr::Cast { kind, expr, .. } => {
                nth += usize::from(matches!(kind, CastKind::DoubleColon) == double_colon);
                operand = expr;
            }
            SQLExpr::Nested(expr) => operand = expr,
            _ => break,
        }
    }
    let span = expr.span();
    match double_colon {
        true => (Span::new(span.end, span.end), "::", nth),
        false => (Span::new(span.start, span.start), "cast", nth),
    }
}
