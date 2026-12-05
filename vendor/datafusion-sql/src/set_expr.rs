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
use arrow::datatypes::{DataType, FieldRef};
use datafusion_common::{
    Column, DFSchema, DataFusionError, Diagnostic, Result, Span, not_impl_err, plan_err,
};
use datafusion_expr::{
    Distinct, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Projection,
};
use sqlparser::ast::{SelectItem, SetExpr, SetOperator, SetQuantifier, Spanned};

use crate::values::{
    Item, as_common, as_number, common_number, common_string, is_numeric_array, is_oid,
    is_string, is_unknown, is_untyped_parameter,
};

impl<S: ContextProvider> SqlToRel<'_, S> {
    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    pub(super) fn set_expr_to_plan(
        &self,
        set_expr: SetExpr,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let set_expr_span = Span::try_from_sqlparser_span(set_expr.span());
        match set_expr {
            SetExpr::Select(s) => self.select_to_plan(*s, None, planner_context),
            SetExpr::Values(v) => self.sql_values_to_plan(v, planner_context),
            SetExpr::SetOperation {
                op,
                left,
                right,
                set_quantifier,
            } => {
                let left_span = Span::try_from_sqlparser_span(left.span());
                let right_span = Span::try_from_sqlparser_span(right.span());
                let places = [item_places(&left), item_places(&right)];
                let left_plan = self.set_expr_to_plan(*left, planner_context);
                // Store the left plan's schema so that the right side can
                // alias duplicate expressions to match. Skip for BY NAME
                // operations since those match columns by name, not position.
                if let Ok(plan) = &left_plan
                    && plan.schema().fields().len() > 1
                    && !matches!(
                        set_quantifier,
                        SetQuantifier::ByName
                            | SetQuantifier::AllByName
                            | SetQuantifier::DistinctByName
                    )
                {
                    planner_context
                        .set_set_expr_left_schema(Some(Arc::clone(plan.schema())));
                }
                let right_plan = self.set_expr_to_plan(*right, planner_context);
                planner_context.set_set_expr_left_schema(None);
                let (left_plan, right_plan) = match (left_plan, right_plan) {
                    (Ok(left_plan), Ok(right_plan)) => (left_plan, right_plan),
                    (Err(left_err), Err(right_err)) => {
                        return Err(DataFusionError::Collection(vec![
                            left_err, right_err,
                        ]));
                    }
                    (Err(err), _) | (_, Err(err)) => {
                        return Err(err);
                    }
                };
                if !(set_quantifier == SetQuantifier::ByName
                    || set_quantifier == SetQuantifier::AllByName)
                {
                    self.validate_set_expr_num_of_columns(
                        op,
                        left_span,
                        right_span,
                        &left_plan,
                        &right_plan,
                        set_expr_span,
                    )?;
                }
                let places = [
                    column_places(&places[0], left_plan.schema().fields().len()),
                    column_places(&places[1], right_plan.schema().fields().len()),
                ];
                self.set_operation_to_plan(
                    op,
                    left_plan,
                    right_plan,
                    set_quantifier,
                    &places,
                )
            }
            SetExpr::Query(q) => self.query_to_plan(*q, planner_context),
            _ => not_impl_err!("Query {set_expr} not implemented yet"),
        }
    }

    pub(super) fn is_union_all(set_quantifier: SetQuantifier) -> Result<bool> {
        match set_quantifier {
            SetQuantifier::All | SetQuantifier::AllByName => Ok(true),
            SetQuantifier::Distinct
            | SetQuantifier::ByName
            | SetQuantifier::DistinctByName
            | SetQuantifier::None => Ok(false),
        }
    }

    fn validate_set_expr_num_of_columns(
        &self,
        op: SetOperator,
        left_span: Option<Span>,
        right_span: Option<Span>,
        left_plan: &LogicalPlan,
        right_plan: &LogicalPlan,
        set_expr_span: Option<Span>,
    ) -> Result<()> {
        if left_plan.schema().fields().len() == right_plan.schema().fields().len() {
            return Ok(());
        }
        let diagnostic = Diagnostic::new_error(
            format!("{op} queries have different number of columns"),
            set_expr_span,
        )
        .with_note(
            format!("this side has {} fields", left_plan.schema().fields().len()),
            left_span,
        )
        .with_note(
            format!(
                "this side has {} fields",
                right_plan.schema().fields().len()
            ),
            right_span,
        );
        plan_err!("{} queries have different number of columns", op; diagnostic =diagnostic)
    }

    pub(super) fn set_operation_to_plan(
        &self,
        op: SetOperator,
        left_plan: LogicalPlan,
        right_plan: LogicalPlan,
        set_quantifier: SetQuantifier,
        // strata: the places of each side's items, where known (item_places).
        places: &[Vec<Option<Sited>>; 2],
    ) -> Result<LogicalPlan> {
        // strata: UNION ALL alone compares no rows, and so takes columns of no equality.
        let all = matches!(
            (op, set_quantifier),
            (SetOperator::Union, SetQuantifier::All)
        );
        let (left_plan, right_plan) =
            self.unknown_literals_in_sets(op, all, left_plan, right_plan, places)?;
        let by_name = matches!(
            set_quantifier,
            SetQuantifier::ByName
                | SetQuantifier::AllByName
                | SetQuantifier::DistinctByName
        );
        let right_plan = match by_name {
            true => right_plan,
            false => values_named(right_plan, left_plan.schema())?,
        };
        match (op, set_quantifier) {
            (SetOperator::Union, SetQuantifier::All) => {
                LogicalPlanBuilder::from(left_plan)
                    .union(right_plan)?
                    .build()
            }
            (SetOperator::Union, SetQuantifier::AllByName) => {
                LogicalPlanBuilder::from(left_plan)
                    .union_by_name(right_plan)?
                    .build()
            }
            (SetOperator::Union, SetQuantifier::Distinct | SetQuantifier::None) => {
                LogicalPlanBuilder::from(left_plan)
                    .union_distinct(right_plan)?
                    .build()
            }
            (
                SetOperator::Union,
                SetQuantifier::ByName | SetQuantifier::DistinctByName,
            ) => LogicalPlanBuilder::from(left_plan)
                .union_by_name_distinct(right_plan)?
                .build(),
            (SetOperator::Intersect, SetQuantifier::All) => {
                LogicalPlanBuilder::intersect(left_plan, right_plan, true)
            }
            (SetOperator::Intersect, SetQuantifier::Distinct | SetQuantifier::None) => {
                LogicalPlanBuilder::intersect(left_plan, right_plan, false)
            }
            (SetOperator::Except, SetQuantifier::All) => {
                LogicalPlanBuilder::except(left_plan, right_plan, true)
            }
            (SetOperator::Except, SetQuantifier::Distinct | SetQuantifier::None) => {
                LogicalPlanBuilder::except(left_plan, right_plan, false)
            }
            (op, quantifier) => {
                not_impl_err!("{op} {quantifier} not implemented")
            }
        }
    }
}

/// strata: a VALUES on a set operation's right, its columns named as the left's, the set's names.
/// DataFusion's propagate_empty_relation, which drops a left side of no rows (`SELECT … WHERE
/// false UNION ALL VALUES (…)`, as names.rs's no_ancestors makes psql's `\d` query), projects the
/// set's names out of the VALUES' `column1` and fails. A SELECT's columns it renames itself.
fn values_named(right: LogicalPlan, left: &DFSchema) -> Result<LogicalPlan> {
    let LogicalPlan::Values(_) = &right else {
        return Ok(right);
    };
    let names: Vec<&String> = left.fields().iter().map(|f| f.name()).collect();
    let unique =
        names.iter().collect::<std::collections::HashSet<_>>().len() == names.len();
    if !unique
        || names.len() != right.schema().fields().len()
        || right
            .schema()
            .fields()
            .iter()
            .zip(&names)
            .all(|(f, n)| f.name() == *n)
    {
        return Ok(right);
    }
    let columns: Vec<Expr> = (right.schema().columns().into_iter().zip(names))
        .map(|(c, n)| Expr::Column(c).alias(n))
        .collect();
    LogicalPlanBuilder::from(right).project(columns)?.build()
}

/// strata: the field of `plan`'s j-th column with strata's marks (numeric), which the schema of
/// a projection of a cast drops: the cast's own, through set operations to their first side.
fn column_field(plan: &LogicalPlan, j: usize) -> Option<FieldRef> {
    match plan {
        LogicalPlan::Projection(projection) => {
            Item::of(projection.expr.get(j)?, projection.input.schema(), None)
                .map(|i| i.field)
        }
        // Of its first side that has a type: a NULL there is of the others' (`NULL UNION ALL
        // SELECT 1` is an integer to the operation it is a side of).
        LogicalPlan::Union(union) => {
            let mut sides = union.inputs.iter().filter_map(|side| column_field(side, j));
            let first = sides.next()?;
            match first.data_type().is_null() {
                true => sides.find(|f| !f.data_type().is_null()).or(Some(first)),
                false => Some(first),
            }
        }
        LogicalPlan::Distinct(Distinct::All(input)) => column_field(input, j),
        LogicalPlan::SubqueryAlias(alias) => column_field(&alias.input, j),
        plan => plan.schema().fields().get(j).cloned(),
    }
}

/// strata: a place and how Postgres's is found from it, as Item's `brackets`: 0 the place itself.
pub(crate) type Sited = (sqlparser::tokenizer::Span, i64);

/// strata: an item a set operation's side selects, placed before the side is planned.
#[derive(Clone, Copy)]
struct Place {
    site: Sited,
    /// A `*` or `t.*`, of as many columns as the side's plan then has (column_places).
    star: bool,
    /// A literal: a string or NULL where the column is of a type without equality (a number
    /// is of no such type), which Postgres types by the other side.
    unknown: bool,
}

/// strata: `e` out of the parentheses around it, and how many pairs they were.
fn unparenthesized(e: &sqlparser::ast::Expr) -> (&sqlparser::ast::Expr, i64) {
    let (mut e, mut pairs) = (e, 0);
    while let sqlparser::ast::Expr::Nested(inner) = e {
        (e, pairs) = (inner, pairs + 1);
    }
    (e, pairs)
}

/// strata: where Postgres places `e` (exprLocation): its leftmost part, parentheses not being
/// one. sqlparser's span of an ARRAY[...] begins at its first element, a subquery's at its
/// SELECT and a CAST(...)'s at its operand: -1, the ARRAY before the place (as Item's
/// brackets); -3, the CAST before it, which Postgres points at unless the operand is a literal
/// (a Const, placed where it is written) or an ARRAY[...] (built as the cast's type: no cast
/// is left of it); -4, the `(` before it, and one more `(` back for each pair of parentheses
/// around the subquery's own, which Postgres reads as the subquery's (select_with_parens).
pub(crate) fn place_of(e: &sqlparser::ast::Expr) -> Sited {
    use sqlparser::ast::{CastKind, Expr as SqlExpr};
    match unparenthesized(e) {
        (subquery @ SqlExpr::Subquery(_), pairs) => (subquery.span(), -4 - pairs),
        (SqlExpr::BinaryOp { left, .. }, _) => place_of(left),
        (
            cast @ SqlExpr::Cast {
                expr,
                kind: CastKind::Cast,
                ..
            },
            _,
        ) if !matches!(
            unparenthesized(expr).0,
            SqlExpr::Value(_) | SqlExpr::Array(_)
        ) =>
        {
            (cast.span(), -3)
        }
        (
            SqlExpr::Cast {
                expr,
                kind: CastKind::Cast | CastKind::DoubleColon,
                ..
            },
            _,
        ) => place_of(expr),
        (array @ SqlExpr::Array(a), _) if a.named => (array.span(), -1),
        (e, _) => (e.span(), 0),
    }
}

/// strata: the places of the items `side` selects: a SELECT's, or one's in parentheses (a
/// VALUES' columns Postgres places nowhere). A set operation's columns are placed where
/// Postgres found their types (transformSetOperationTree's bestlocation): its left side's item,
/// or its right's where the left's is an unknown literal, the sides' items being as many: no
/// places otherwise, rather than another column's (a `*` on one side; on both, column_places
/// finds two).
fn item_places(side: &SetExpr) -> Vec<Place> {
    use sqlparser::ast::Expr as SqlExpr;
    let of = |e: &SqlExpr| Place {
        site: place_of(e),
        star: false,
        unknown: matches!(unparenthesized(e).0, SqlExpr::Value(_)),
    };
    match side {
        SetExpr::Select(select) => (select.projection.iter())
            .map(|item| match item {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                    of(e)
                }
                star => Place {
                    site: (star.span(), 0),
                    star: true,
                    unknown: false,
                },
            })
            .collect(),
        SetExpr::Query(query) => item_places(&query.body),
        SetExpr::SetOperation { left, right, .. } => {
            let (left, right) = (item_places(left), item_places(right));
            if !left.iter().any(|p| p.unknown) {
                return left;
            }
            match left.len() == right.len() {
                true => (left.into_iter().zip(right))
                    .map(|(l, r)| if l.unknown { r } else { l })
                    .collect(),
                false => Vec::new(),
            }
        }
        _ => Vec::new(),
    }
}

/// strata: `places` by the columns of the side's plan, `columns` of them: a `*`'s for each
/// column it stands for. One `*` only: of two, the plan does not say which columns are whose.
fn column_places(places: &[Place], columns: usize) -> Vec<Option<Sited>> {
    let stars = places.iter().filter(|p| p.star).count();
    let Some(wide) = columns
        .checked_sub(places.len() - stars)
        .filter(|_| stars <= 1)
    else {
        return Vec::new();
    };
    (places.iter())
        .flat_map(|p| std::iter::repeat_n(Some(p.site), if p.star { wide } else { 1 }))
        .collect()
}

impl<S: ContextProvider> SqlToRel<'_, S> {
    /// strata: the two sides' columns of UNION, INTERSECT or EXCEPT are of one common type, as
    /// Postgres's (transformSetOperationTree): a string literal, of Postgres's type unknown,
    /// takes the other side's type (`SELECT '1 day'::interval UNION SELECT '24 hours'` is an
    /// interval), and two of no common type are refused at the right one's place (`places`).
    /// DataFusion finds the first incompatible and the others text. `all`: a UNION ALL, which
    /// strata_common_type is told (`UNION ALL`): any other needs the common type's equality.
    fn unknown_literals_in_sets(
        &self,
        op: SetOperator,
        all: bool,
        left: LogicalPlan,
        right: LogicalPlan,
        places: &[Vec<Option<Sited>>; 2],
    ) -> Result<(LogicalPlan, LogicalPlan)> {
        let (left_fields, right_fields) = (left.schema().clone(), right.schema().clone());
        if left_fields.fields().len() != right_fields.fields().len() {
            return Ok((left, right));
        }
        // The j-th column of `plan`, the k-th side, and whether it is an unknown literal.
        let item = |plan: &LogicalPlan, k: usize, j: usize| -> (Option<Item>, bool) {
            let (span, brackets) = match places[k].get(j).copied().flatten() {
                Some((span, brackets)) => (Some(span), brackets),
                None => (None, 0),
            };
            match plan {
                LogicalPlan::Projection(projection) => {
                    let e = &projection.expr[j];
                    let item = Item::of(e, projection.input.schema(), span);
                    (item.map(|i| i.bracketed(brackets)), is_unknown(e))
                }
                // A VALUES' column by its first row, whose casts' types (`'x'::regclass`) the
                // plan's schema drops; its string literals are text already (values.rs).
                LogicalPlan::Values(values) => (
                    (values.values.first())
                        .and_then(|row| Item::of(&row[j], &DFSchema::empty(), span))
                        .map(Item::resolved),
                    false,
                ),
                plan => (column_field(plan, j).map(|f| Item::field(f, span)), false),
            }
        };
        let mut types = Vec::with_capacity(left_fields.fields().len());
        for j in 0..left_fields.fields().len() {
            let (l, l_unknown) = item(&left, 0, j);
            let (r, r_unknown) = item(&right, 1, j);
            // Without strata's: the type of the side that is not unknown.
            let fallback = [(&left_fields, l_unknown), (&right_fields, r_unknown)]
                .into_iter()
                .filter(|(_, unknown)| !unknown)
                .map(|(fields, _)| fields.field(j).data_type().clone())
                .find(|ty| !is_string(ty) && !ty.is_null());
            let items = l.zip(r).map(|(l, r)| vec![l, r]);
            let context = match all {
                true => format!("{op} ALL"),
                false => op.to_string(),
            };
            let ty = self.common_type_of(&context, items, || fallback)?;
            // A parameter of no type is of the other side's type (`SELECT $1 UNION SELECT 1` an
            // int4), which the fallback finds but for strings, whose marks (`'a'::varchar` a
            // varchar, not text) it would drop; next to a numeric or a decimal a numeric, which
            // strata_common_type leaves to numeric.rs's rules (parameter_common).
            let param = |plan: &LogicalPlan| matches!(plan, LogicalPlan::Projection(p) if is_untyped_parameter(&p.expr[j]));
            let ty = match (param(&left), param(&right)) {
                (true, false) | (false, true) if ty.is_none() => {
                    let other = if param(&left) { &right } else { &left };
                    let unknown = if param(&left) { r_unknown } else { l_unknown };
                    let field = (!unknown).then(|| column_field(other, j)).flatten();
                    // NULL is of no type to give: the parameter is text, as an unknown item.
                    let field = field.filter(|f| !f.data_type().is_null());
                    match is_numeric_array(std::slice::from_ref(&field)) {
                        true => Some(self.numeric_field()?),
                        false => field,
                    }
                }
                _ => ty,
            };
            types.push(ty);
        }
        // `plan`'s literal columns, of the common types, and its numbers of the common number
        // type, as DataFusion would make them later: a set operation of them is of Postgres's
        // type to the one it is a side of (`1 UNION 2 UNION 'x'::text` refused as integer's,
        // since strata's common type reads an integer literal that fits as an int4, and
        // `i UNION b UNION s` as bigint's).
        let typed = |plan: LogicalPlan| -> Result<LogicalPlan> {
            let LogicalPlan::Projection(projection) = plan else {
                return Ok(plan);
            };
            let input = Arc::clone(projection.input.schema());
            let number = |ty: &DataType| ty.is_integer() || ty.is_floating();
            let mut changed = false;
            let exprs: Vec<Expr> = (projection.expr.iter())
                .zip(&types)
                .map(|(e, ty)| {
                    let inner = match e {
                        Expr::Alias(alias) => alias.expr.as_ref(),
                        e => e,
                    };
                    let typed = match (inner, ty) {
                        // Cast to json, jsonb, uuid or jsonpath where the other side is one:
                        // with_cast_marks marks the side, and the union's schema keeps the marks.
                        (inner, Some(_))
                            if is_unknown(inner) || is_untyped_parameter(inner) =>
                        {
                            as_common(inner.clone(), ty)
                        }
                        // An inet's or cidr's of the other type, the common one (inet where
                        // either is), typed so: a cast's to_field keeps its operand's mark, and
                        // the union's schema would keep neither side's. A time beside a timetz,
                        // which Postgres casts to timetz (time_timetz) and DataFusion's union
                        // refuses as an Int64 beside a Time64.
                        (inner, Some(to))
                            if (crate::values::is_network(to)
                                || crate::values::is_timetz(to))
                                && inner
                                    .unnamed_field(&input)
                                    .is_ok_and(|f| f.metadata() != to.metadata()) =>
                        {
                            let cast = datafusion_expr::expr::Cast::new_from_field(
                                Box::new(inner.clone()),
                                Arc::clone(to),
                            );
                            self.as_typed(Expr::Cast(cast), ty)
                        }
                        (inner, Some(to)) if number(to.data_type()) => {
                            match inner.get_type(&input) {
                                // To oid by its field, which strata's cast reads: an int4's
                                // bits (-1 4294967295), where Arrow's refuses.
                                Ok(from)
                                    if number(&from)
                                        && is_oid(to)
                                        && !from.is_unsigned_integer() =>
                                {
                                    Expr::Cast(
                                        datafusion_expr::expr::Cast::new_from_field(
                                            Box::new(inner.clone()),
                                            Arc::clone(to),
                                        ),
                                    )
                                }
                                Ok(from) if number(&from) && from != *to.data_type() => {
                                    datafusion_expr::cast(
                                        inner.clone(),
                                        to.data_type().clone(),
                                    )
                                }
                                _ => return e.clone(),
                            }
                        }
                        _ => return e.clone(),
                    };
                    changed = true;
                    match e {
                        Expr::Alias(alias) => typed.alias(alias.name.clone()),
                        // A column's own name and relation: `t.c` as one name would be no
                        // column a query around the set operation finds.
                        Expr::Column(c) => {
                            typed.alias_qualified(c.relation.clone(), c.name.clone())
                        }
                        e => typed.alias(e.schema_name().to_string()),
                    }
                })
                .collect();
            if !changed {
                return Ok(LogicalPlan::Projection(projection));
            }
            Ok(LogicalPlan::Projection(Projection::try_new(
                exprs,
                Arc::clone(&projection.input),
            )?))
        };
        // strata: a column of integers and decimals of more than one type is strata's numeric,
        // each value its own scale, as Postgres's (`1 UNION 2.5` is 1, not 1.0); one of floats
        // and decimals the float.
        let unknown = |plan: &LogicalPlan, j: usize| match plan {
            LogicalPlan::Projection(projection) => {
                is_unknown(&projection.expr[j])
                    || is_untyped_parameter(&projection.expr[j])
            }
            _ => false,
        };
        let numbers: Vec<_> = (0..types.len())
            .map(|j| {
                common_number(&[
                    (!unknown(&left, j))
                        .then(|| column_field(&left, j))
                        .flatten(),
                    (!unknown(&right, j))
                        .then(|| column_field(&right, j))
                        .flatten(),
                ])
            })
            .collect();
        // strata: strings of different marks of their common type on both sides (values.rs
        // common_string), which DataFusion's union would make the marks one side has (`t UNION
        // v` would be varchar) or drop those both have (`v5 UNION v10` would be text). Not json,
        // jsonb, uuid or jsonpath, whose marks the common type has: both sides are of them.
        let strings: Vec<Option<crate::values::Str>> = (0..types.len())
            .map(|j| {
                let field = |plan: &LogicalPlan| {
                    (!unknown(plan, j)).then(|| column_field(plan, j)).flatten()
                };
                let marked = types[j].as_ref().is_some_and(|f| !f.metadata().is_empty());
                common_string(&[field(&left), field(&right)])
                    .filter(|(_, differ)| *differ && !marked)
                    .map(|(to, _)| to)
            })
            .collect();
        let (left, right) = (typed(left)?, typed(right)?);
        if numbers.iter().all(Option::is_none) && strings.iter().all(Option::is_none) {
            // An inet's, a cidr's or a timetz's marks on the sides' columns, which the union's
            // schema takes: strata writes its keys as text by them (pgtypes::for_fields).
            if (types.iter().flatten())
                .any(|f| crate::values::is_network(f) || crate::values::is_timetz(f))
            {
                return Ok((
                    crate::select::cast_marks(left)?,
                    crate::select::cast_marks(right)?,
                ));
            }
            return Ok((left, right));
        }
        let field = self.numeric_field()?;
        let as_numerics = |plan: LogicalPlan| -> Result<LogicalPlan> {
            let schema = Arc::clone(plan.schema());
            let exprs: Vec<Expr> = (0..schema.fields().len())
                .map(|j| {
                    let column = Expr::Column(Column::from(schema.qualified_field(j)));
                    let name = schema.field(j).name();
                    match (&numbers[j], &strings[j]) {
                        (Some(n), _) => as_number(column, n, &field).alias(name),
                        (None, Some(to)) => {
                            self.as_string(column, *to, -1, &schema).alias(name)
                        }
                        _ => column,
                    }
                })
                .collect();
            // The casts' marks, which the union's schema takes where both sides have them.
            crate::select::cast_marks(
                LogicalPlanBuilder::from(plan).project(exprs)?.build()?,
            )
        };
        Ok((as_numerics(left)?, as_numerics(right)?))
    }
}
