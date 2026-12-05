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

use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{
    DFSchema, Dependency, Diagnostic, HashSet, Result, Span, datatype::FieldExt,
    internal_datafusion_err, internal_err, not_impl_err, plan_datafusion_err, plan_err,
};
use datafusion_expr::{
    Expr, ExprSchemable, LambdaParametersProgress, SortExpr, ValueOrLambda, WindowFrame,
    WindowFunctionDefinition,
    arguments::ArgumentName,
    expr::{
        self, HigherOrderFunction, Lambda, NullTreatment, ScalarFunction, Unnest,
        WildcardOptions, WindowFunction,
    },
    planner::{PlannerResult, RawAggregateExpr, RawWindowExpr},
    type_coercion::functions::value_fields_with_higher_order_udf,
};
use std::sync::Arc;

use datafusion_expr::expr::Cast;
use sqlparser::ast::{BinaryOperator, DataType as SQLDataType, ExactNumberInfo};
use sqlparser::ast::{
    DuplicateTreatment, Expr as SQLExpr, Function as SQLFunction, FunctionArg,
    FunctionArgExpr, FunctionArgumentClause, FunctionArgumentList, FunctionArguments,
    LambdaFunction, ObjectName, OrderByExpr, Spanned, WindowType,
};

/// Suggest a valid function based on an invalid input function name
///
/// Returns `None` if no valid matches are found. This happens when there are no
/// functions registered with the context.
pub fn suggest_valid_function(
    input_function_name: &str,
    is_window_func: bool,
    ctx: &dyn ContextProvider,
) -> Option<String> {
    let valid_funcs = if is_window_func {
        // All aggregate functions and builtin window functions
        let mut funcs = Vec::new();

        funcs.extend(ctx.udaf_names());
        funcs.extend(ctx.udwf_names());

        funcs
    } else {
        // All scalar functions and aggregate functions
        let mut funcs = Vec::new();

        funcs.extend(ctx.udf_names());
        funcs.extend(ctx.higher_order_function_names());
        funcs.extend(ctx.udaf_names());

        funcs
    };
    find_closest_match(valid_funcs, input_function_name)
}

/// Find the closest matching string to the target string in the candidates list, using edit distance(case insensitive)
/// Input `candidates` must not be empty otherwise an error is returned.
fn find_closest_match(candidates: Vec<String>, target: &str) -> Option<String> {
    let target = target.to_lowercase();
    candidates.into_iter().min_by_key(|candidate| {
        datafusion_common::utils::datafusion_strsim::levenshtein(
            &candidate.to_lowercase(),
            &target,
        )
    })
}

/// Arguments for a function call extracted from the SQL AST
#[derive(Debug)]
struct FunctionArgs {
    /// Function name
    name: ObjectName,
    /// Argument expressions
    args: Vec<FunctionArg>,
    /// ORDER BY clause, if any
    order_by: Vec<OrderByExpr>,
    /// OVER clause, if any
    over: Option<WindowType>,
    /// FILTER clause, if any
    filter: Option<Box<SQLExpr>>,
    /// NULL treatment clause, if any
    null_treatment: Option<NullTreatment>,
    /// DISTINCT
    distinct: bool,
    /// WITHIN GROUP clause, if any
    within_group: Vec<OrderByExpr>,
    /// Was the function called without parenthesis, i.e. could this also be a column reference?
    function_without_parentheses: bool,
}

impl FunctionArgs {
    fn try_new(function: SQLFunction) -> Result<Self> {
        let SQLFunction {
            name,
            args,
            over,
            filter,
            mut null_treatment,
            within_group,
            ..
        } = function;

        // Handle no argument form (aka `current_time`  as opposed to `current_time()`)
        let FunctionArguments::List(args) = args else {
            return Ok(Self {
                name,
                args: vec![],
                order_by: vec![],
                over,
                filter,
                null_treatment: null_treatment.map(|v| v.into()),
                distinct: false,
                within_group,
                function_without_parentheses: args == FunctionArguments::None,
            });
        };

        let FunctionArgumentList {
            duplicate_treatment,
            args,
            clauses,
        } = args;

        let distinct = match duplicate_treatment {
            Some(DuplicateTreatment::Distinct) => true,
            Some(DuplicateTreatment::All) => false,
            None => false,
        };

        // Pull out argument handling
        let mut order_by = None;
        for clause in clauses {
            match clause {
                FunctionArgumentClause::IgnoreOrRespectNulls(nt) => {
                    if null_treatment.is_some() {
                        return not_impl_err!(
                            "Calling {name}: Duplicated null treatment clause"
                        );
                    }
                    null_treatment = Some(nt);
                }
                FunctionArgumentClause::OrderBy(oby) => {
                    if order_by.is_some() {
                        if !within_group.is_empty() {
                            return plan_err!(
                                "ORDER BY clause is only permitted in WITHIN GROUP clause when a WITHIN GROUP is used"
                            );
                        }
                        return not_impl_err!(
                            "Calling {name}: Duplicated ORDER BY clause in function arguments"
                        );
                    }
                    order_by = Some(oby);
                }
                FunctionArgumentClause::Limit(limit) => {
                    return not_impl_err!(
                        "Calling {name}: LIMIT not supported in function arguments: {limit}"
                    );
                }
                FunctionArgumentClause::OnOverflow(overflow) => {
                    return not_impl_err!(
                        "Calling {name}: ON OVERFLOW not supported in function arguments: {overflow}"
                    );
                }
                FunctionArgumentClause::Having(having) => {
                    return not_impl_err!(
                        "Calling {name}: HAVING not supported in function arguments: {having}"
                    );
                }
                FunctionArgumentClause::Separator(sep) => {
                    return not_impl_err!(
                        "Calling {name}: SEPARATOR not supported in function arguments: {sep}"
                    );
                }
                FunctionArgumentClause::JsonNullClause(jn) => {
                    return not_impl_err!(
                        "Calling {name}: JSON NULL clause not supported in function arguments: {jn}"
                    );
                }
                FunctionArgumentClause::JsonReturningClause(jr) => {
                    return not_impl_err!(
                        "Calling {name}: JSON RETURNING clause not supported in function arguments: {jr}"
                    );
                }
            }
        }

        if within_group.len() > 1 {
            return not_impl_err!(
                "Only a single ordering expression is permitted in a WITHIN GROUP clause"
            );
        }

        let order_by = order_by.unwrap_or_default();

        Ok(Self {
            name,
            args,
            order_by,
            over,
            filter,
            null_treatment: null_treatment.map(|v| v.into()),
            distinct,
            within_group,
            function_without_parentheses: false,
        })
    }
}

// Helper type for extracting WITHIN GROUP ordering and prepended args
type WithinGroupExtraction = (Vec<SortExpr>, Vec<Expr>, Vec<Option<ArgumentName>>);

impl<S: ContextProvider> SqlToRel<'_, S> {
    pub(super) fn sql_function_to_expr(
        &self,
        function: SQLFunction,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let function_args = FunctionArgs::try_new(function)?;
        let FunctionArgs {
            name: object_name,
            args,
            order_by,
            over,
            filter,
            null_treatment,
            distinct,
            within_group,
            function_without_parentheses,
        } = function_args;

        if over.is_some() && !within_group.is_empty() {
            return plan_err!(
                "OVER and WITHIN GROUP clause cannot be used together. \
                OVER is for window functions, whereas WITHIN GROUP is for ordered set aggregate functions"
            );
        }

        if !order_by.is_empty() && !within_group.is_empty() {
            return plan_err!(
                "ORDER BY and WITHIN GROUP clauses cannot be used together in the same aggregate function"
            );
        }

        // If function is a window function (it has an OVER clause),
        // it shouldn't have ordering requirement as function argument
        // required ordering should be defined in OVER clause.
        let is_function_window = over.is_some();
        let sql_parser_span = object_name.0[0].span();
        // strata: pg_catalog's functions are the session's, found by their name; the call is
        // resolved and reported as written (`pg_catalog.length(integer)`).
        let catalog = match &object_name.0[..] {
            [schema, name] => (schema.as_ident())
                .filter(|s| s.quote_style.is_none())
                .filter(|s| s.value.eq_ignore_ascii_case("pg_catalog"))
                .and(name.as_ident())
                .map(|name| crate::utils::normalize_ident(name.clone())),
            _ => None,
        };
        let written = match &catalog {
            Some(name) => format!("pg_catalog.{name}"),
            None => object_name.to_string(),
        };
        let name = if let Some(name) = catalog {
            name
        } else if object_name.0.len() > 1 {
            // DF doesn't handle compound identifiers
            // (e.g. "foo.bar") for function names yet
            object_name.to_string()
        } else {
            match object_name.0[0].as_ident() {
                Some(ident) => crate::utils::normalize_ident(ident.clone()),
                None => {
                    return plan_err!(
                        "Expected an identifier in function name, but found {:?}",
                        object_name.0[0]
                    );
                }
            }
        };

        // strata: Postgres's window functions have no aggregate form (DataFusion's first_value,
        // last_value and nth_value do): refused without OVER (42809) at the name.
        if over.is_none()
            && matches!(
                name.as_str(),
                "row_number"
                    | "rank"
                    | "dense_rank"
                    | "percent_rank"
                    | "cume_dist"
                    | "ntile"
                    | "lag"
                    | "lead"
                    | "first_value"
                    | "last_value"
                    | "nth_value"
            )
        {
            return plan_err!(
                "window function {name} requires an OVER clause";
                diagnostic=Diagnostic::new_error(
                    "window function",
                    Span::try_from_sqlparser_span(sql_parser_span),
                )
            );
        }

        // strata: a subscripted assignment, `SET p[0] = 1` (sqlparser's parse_assignment).
        if name == "strata_subscript_assign" {
            return self.subscript_assignment(args, schema, planner_context);
        }

        // strata: ROW(...) is a record of fields f1, f2, ..., as Postgres names an anonymous
        // record's (`to_json(ROW(1))` is `{"f1":1}`), where DataFusion's struct has c0, c1.
        if name == "row"
            && over.is_none()
            && order_by.is_empty()
            && filter.is_none()
            && !distinct
            && !args.is_empty()
            && let Some(named_struct) =
                self.context_provider.get_function_meta("named_struct")
        {
            let args = self.function_args_to_expr(args, schema, planner_context)?;
            let fields = (args.into_iter().enumerate())
                .flat_map(|(i, arg)| {
                    [Expr::Literal(format!("f{}", i + 1).into(), None), arg]
                })
                .collect();
            return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                named_struct,
                fields,
            )));
        }

        // strata: pg_collation_for(x), `COLLATION FOR (x)`, of what Postgres's collation state
        // knows when it plans x: a constant.
        if name == "pg_collation_for"
            && over.is_none()
            && order_by.is_empty()
            && filter.is_none()
            && !distinct
            && let [FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))] = args.as_slice()
        {
            return self.collation_for(arg, schema, planner_context);
        }

        // handle make_map and map functions
        // make_map always uses plan_make_map: make_map(k1, v1, k2, v2, ...)
        // map has 2 syntaxes:
        //     1. map([keys], [values]) - two arrays that get zipped
        //     2. map(k1, v1, k2, v2, ...) - variadic pairs (uses plan_make_map)
        let use_plan_make_map = match name.as_str() {
            "make_map" => true,
            "map" => {
                // for map, check if this is the first syntax variant (two-array)
                let args =
                    self.function_args_to_expr(args.clone(), schema, planner_context)?;

                let is_two_array_syntax = args.len() == 2
                    && args.iter().all(|arg| {
                        matches!(
                            arg.get_type(schema),
                            Ok(DataType::List(_))
                                | Ok(DataType::LargeList(_))
                                | Ok(DataType::FixedSizeList(_, _))
                        )
                    });

                // map function with variadic syntax requires non-empty list of arguments
                if !is_two_array_syntax && args.is_empty() {
                    return plan_err!(
                        "Function 'map' expected at least one argument but received 0"
                    );
                }

                !is_two_array_syntax
            }
            _ => false,
        };

        if use_plan_make_map {
            let mut fn_args =
                self.function_args_to_expr(args.clone(), schema, planner_context)?;

            for planner in self.context_provider.get_expr_planners().iter() {
                match planner.plan_make_map(fn_args)? {
                    PlannerResult::Planned(expr) => return Ok(expr),
                    PlannerResult::Original(args) => fn_args = args,
                }
            }
        }
        // strata: Postgres's mod and div, which DataFusion has no function of, after
        // Postgres's function resolution: mod(a, b) as `a % b`, div(a, b) as numeric's
        // truncated quotient, `trunc((a - a % b) / b)`, which divides exactly. Planned as those
        // operators are, numeric's by numeric.rs.
        if matches!(name.as_str(), "mod" | "div")
            && self.context_provider.get_function_meta(&name).is_none()
            && let Some(trunc) = self.context_provider.get_function_meta("trunc")
            && self
                .context_provider
                .get_function_meta("strata_function")
                .is_some()
        {
            let (spans, _) = argument_places(&args);
            let args = self.function_args_to_expr(args, schema, planner_context)?;
            let (args, _) = self.resolved_call(
                &written,
                sql_parser_span,
                None,
                args,
                &spans,
                schema,
            )?;
            let Ok([a, b]) = <[Expr; 2]>::try_from(args) else {
                return plan_err!("{name} takes two arguments");
            };
            if name == "mod" {
                return self.build_logical_expr(
                    BinaryOperator::Modulo,
                    a,
                    b,
                    schema,
                    None,
                );
            }
            let numeric = self.convert_data_type_to_field(&SQLDataType::Numeric(
                ExactNumberInfo::None,
            ))?;
            let numeric = |e: Expr| {
                Expr::Cast(Cast::new_from_field(Box::new(e), Arc::clone(&numeric)))
            };
            let (a, b) = (numeric(a), numeric(b));
            let rest = self.build_logical_expr(
                BinaryOperator::Modulo,
                a.clone(),
                b.clone(),
                schema,
                None,
            )?;
            let whole =
                self.build_logical_expr(BinaryOperator::Minus, a, rest, schema, None)?;
            let quotient =
                self.build_logical_expr(BinaryOperator::Divide, whole, b, schema, None)?;
            return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                trunc,
                vec![quotient],
            )));
        }

        // strata: Postgres's array_cat where an array is multidimensional (strata's
        // multidim.rs), which DataFusion's would make of other shapes; a NULL of the other's
        // type, as Postgres reads it (anyarray).
        if matches!(name.as_str(), "array_cat" | "array_concat")
            && let Some(cat) = self.context_provider.get_function_meta("strata_array_cat")
        {
            let exprs =
                self.function_args_to_expr(args.clone(), schema, planner_context)?;
            let nested = |e: &Expr| {
                matches!(e.get_type(schema), Ok(DataType::List(item))
                    if matches!(item.data_type(), DataType::List(_)))
            };
            if let [left, right] = exprs.as_slice()
                && let Some(ty) = [left, right].into_iter().find(|e| nested(e))
                && let Ok(ty) = ty.get_type(schema)
            {
                let typed = |e: &Expr| match e.get_type(schema) {
                    Ok(DataType::Null) => {
                        Expr::Cast(Cast::new(Box::new(e.clone()), ty.clone()))
                    }
                    _ => e.clone(),
                };
                // Postgres's resolution of array_cat refuses arrays of elements of no
                // common type (anycompatiblearray).
                let (spans, _) = argument_places(&args);
                self.resolved_call(
                    &written,
                    sql_parser_span,
                    None,
                    vec![typed(left), typed(right)],
                    &spans,
                    schema,
                )?;
                let (left, right) =
                    self.common_elements(typed(left), typed(right), schema)?;
                return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                    cat,
                    vec![left, right],
                )));
            }
        }

        // strata: Postgres's functions named for a date/time type (timetz(time),
        // "time"(interval), "interval"(interval, int4) …), which strata has no function of: the
        // cast of the first argument to the result's type Postgres's resolution gives
        // (resolution.rs), with the second argument's type modifier, and where Postgres makes
        // the call a cast (func_get_detail's FUNCDETAIL_COERCION).
        if matches!(
            name.as_str(),
            "time" | "timetz" | "timestamp" | "timestamptz" | "interval"
        ) && over.is_none()
            && self.context_provider.get_function_meta(&name).is_none()
        {
            let (spans, _) = argument_places(&args);
            let exprs = self.function_args_to_expr(args.clone(), schema, planner_context)?;
            // Written quoted ("time"), as its keyword must be, and named without the quotes, as
            // Postgres's NameListToString names it.
            let written = match written.starts_with("pg_catalog.") {
                true => written.clone(),
                false => name.clone(),
            };
            let (exprs, returns) =
                self.resolved_call(&written, sql_parser_span, None, exprs, &spans, schema)?;
            if let (Some(to), Some(x)) = (returns, exprs.into_iter().next()) {
                return Ok(Expr::Cast(Cast::new_from_field(Box::new(x), to)));
            }
        }

        // strata: Postgres's timezone(x), x at the session's TimeZone as AT LOCAL reads it
        // (vendored sqlparser): timezone(current_setting('TimeZone'), x) after Postgres's
        // resolution of timezone(x).
        if name == "timezone"
            && over.is_none()
            && args.len() == 1
            && let Some(timezone) = self.context_provider.get_function_meta("timezone")
        {
            let (spans, _) = argument_places(&args);
            let exprs = self.function_args_to_expr(args, schema, planner_context)?;
            let (mut exprs, _) =
                self.resolved_call(&written, sql_parser_span, None, exprs, &spans, schema)?;
            let setting = sqlparser::parser::Parser::new(&sqlparser::dialect::PostgreSqlDialect {})
                .try_with_sql("current_setting('TimeZone')")?
                .parse_expr()?;
            exprs.insert(0, self.sql_expr_to_logical_expr(setting, schema, planner_context)?);
            return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(timezone, exprs)));
        }

        // User-defined function (UDF) should have precedence
        if let Some(fm) = self.context_provider.get_function_meta(&name) {
            let spans: Vec<_> = args.iter().map(|a| a.span()).collect();
            let (args, arg_names) =
                self.function_args_to_expr_with_names(args, schema, planner_context)?;

            // strata: Postgres's coercion of one argument to the type of the name, which it makes
            // where no function of the name takes the argument's type as it is, before it looks
            // for one that takes it cast (`uuid('…')`, `point('(1,2)')`).
            if over.is_none()
                && args.len() == 1
                && arg_names.iter().all(Option::is_none)
                && let Some(cast) = self.cast_call(
                    &written,
                    sql_parser_span,
                    args.clone(),
                    &spans,
                    schema,
                    true,
                )?
            {
                return Ok(cast);
            }

            let (resolved_args, returns) = if arg_names.iter().any(|name| name.is_some())
            {
                if let Some(param_names) = &fm.signature().parameter_names {
                    let args = datafusion_expr::arguments::resolve_function_arguments(
                        param_names,
                        args,
                        arg_names,
                    )?;
                    (args, None)
                } else {
                    return plan_err!(
                        "Function '{}' does not support named arguments",
                        fm.name()
                    );
                }
            } else {
                // strata: Postgres's function resolution of the positional arguments.
                self.resolved_call(&written, sql_parser_span, None, args, &spans, schema)?
            };

            // strata: unknown literals among COALESCE's, NULLIF's, GREATEST's and LEAST's
            // arguments are of the others' type, as Postgres's (select_common_type):
            // `COALESCE(i, '1 day')` is an interval. NULLIF's is its `=`'s (resolution.rs).
            // varchar or bpchar where that is the common type, which DataFusion's functions give
            // as text, a bpchar of text or varchar without its trailing spaces. NULLIF's is its
            // `=`'s first operand's: a bpchar's text compared with a text, a varchar's text
            // (texteq's) but a bpchar compared with a varchar (bpchareq's), a bpchar's its own,
            // its length included.
            let mut string = None;
            // `string`'s length, the one all arguments have (common_len).
            let mut len = -1;
            // Whether `string` is the type of arrays' elements, of which the result is an array.
            let mut arrays = false;
            // The common type, which as_typed marks the result as.
            let mut common = None;
            let resolved_args = match fm.name() {
                name @ ("coalesce" | "greatest" | "least") => {
                    let items = (resolved_args.iter().zip(&spans).enumerate())
                        .map(|(i, (e, span))| match span.start.line {
                            // An empty ARRAY, of which sqlparser keeps no place: the first ARRAY
                            // past the argument before it, or past the call's name.
                            0 => {
                                let from = i
                                    .checked_sub(1)
                                    .map_or(sql_parser_span.start, |p| spans[p].end);
                                let place = sqlparser::tokenizer::Span::new(from, from);
                                crate::values::Item::of(e, schema, Some(place))
                                    .map(|item| item.bracketed(-2))
                            }
                            _ => crate::values::Item::of(e, schema, Some(*span)),
                        })
                        .collect::<Option<Vec<_>>>();
                    let ty = self.common_type_of(&name.to_uppercase(), items, || {
                        crate::values::common_type(&resolved_args, schema)
                    })?;
                    let fields: Vec<Option<FieldRef>> = (resolved_args.iter())
                        .map(|e| match crate::values::is_unknown(e) {
                            true => None,
                            false => {
                                crate::values::Item::of(e, schema, None).map(|i| i.field)
                            }
                        })
                        .collect();
                    string = crate::values::common_string(&fields).map(|(to, _)| to);
                    len = crate::values::common_len(&fields);
                    if string.is_none()
                        && let Some(elements) = crate::values::element_fields(&fields)
                    {
                        string =
                            crate::values::common_string(&elements).map(|(to, _)| to);
                        arrays = string.is_some();
                    }
                    // Arrays of integers and numerics, one a numeric[] (`COALESCE(ARRAY[1, 2.5],
                    // make_array())`, an ARRAY(SELECT …)'s): a numeric[], as VALUES and set
                    // operations make them (common_number), where the common list would be text[].
                    // A NULL is of no type to give, as an unknown.
                    let known: Vec<Option<FieldRef>> = (fields.iter().cloned())
                        .map(|f| f.filter(|f| !f.data_type().is_null()))
                        .collect();
                    if matches!(
                        crate::values::common_number(&known),
                        Some(crate::values::Number::Array)
                    ) {
                        let field = self.numeric_field()?;
                        let number = crate::values::Number::Array;
                        (resolved_args.into_iter())
                            .map(|e| crate::values::as_number(e, &number, &field))
                            .collect()
                    } else {
                        let param = self.parameter_common(&resolved_args, &ty, schema)?;
                        let args = (resolved_args.into_iter())
                            .map(|e| match crate::values::is_untyped_parameter(&e) {
                                true => crate::values::as_common(e, &param),
                                false => crate::values::as_common(e, &ty),
                            })
                            .map(|e| match string {
                                Some(to) => self.string_item(e, to, schema),
                                None => e,
                            })
                            .collect();
                        common = ty;
                        args
                    }
                }
                "nullif" => {
                    let ty = crate::values::common_type(&resolved_args, schema)
                        .map(crate::values::plain);
                    let text = |e: &Expr| {
                        !crate::values::is_unknown(e)
                            && e.unnamed_field(schema).is_ok_and(|f| {
                                matches!(
                                    f.data_type(),
                                    DataType::Utf8
                                        | DataType::Utf8View
                                        | DataType::LargeUtf8
                                ) && !crate::values::is_bpchar(&f)
                                    && !crate::values::is_varchar(&f)
                                    && !crate::values::is_name(&f)
                            })
                    };
                    let as_text = resolved_args.iter().any(text);
                    let bpchar = resolved_args.iter().any(|e| {
                        e.unnamed_field(schema)
                            .is_ok_and(|f| crate::values::is_bpchar(&f))
                    });
                    let first = (resolved_args.first())
                        .and_then(|e| e.to_field(schema).ok())
                        .map(|(_, f)| f);
                    let after_timetz = (resolved_args.first())
                        .and_then(|e| crate::values::Item::of(e, schema, None))
                        .is_some_and(|item| crate::values::is_timetz(&item.field));
                    match first {
                        Some(f) if crate::values::is_bpchar(&f) && !as_text => {
                            string = Some(crate::values::Str::Bpchar);
                            len = crate::values::string_len(&f);
                        }
                        Some(f) if crate::values::is_name(&f) => {
                            string = Some(crate::values::Str::Name);
                        }
                        Some(f) if crate::values::is_varchar(&f) => {
                            string = Some(match bpchar && !as_text {
                                true => crate::values::Str::Bpchar,
                                false => crate::values::Str::Text,
                            });
                        }
                        // json[], jsonb[], uuid[] and jsonpath[]: the result and an unknown of
                        // the first's type, marks and all, where the common list would make the
                        // unknown a text[] `=` refuses.
                        Some(f) if crate::values::typed_list_element(&f).is_some() => {
                            common = Some(f);
                        }
                        // array_eq's, of its arrays' type (anyarray).
                        Some(f) if let Some(to) = crate::values::string_list(&f) => {
                            string = Some(to);
                            len = crate::values::string_len(&f);
                            arrays = true;
                        }
                        _ => {}
                    }
                    // An unknown beside a money, timetz, macaddr or jsonb is read as that type,
                    // marks and all, as `=` reads it: as the Int64 or text under the mark,
                    // `nullif('$5', m)` would read a bigint; without an unknown, the result is the
                    // first's type, Postgres's NULLIF's. Not beside others: json has no `=`
                    // (`json = unknown`, 42883), numeric's is the common type's, a char beside a
                    // text is a text.
                    let marked = |f: &FieldRef| {
                        crate::values::is_money(f)
                            || crate::values::is_timetz(f)
                            || crate::values::is_macaddr(f)
                            || crate::values::is_network(f)
                            || f.extension_type_name() == Some("arrow.json")
                    };
                    if common.is_none() && string.is_none() {
                        common = (resolved_args.iter())
                            .filter(|e| !crate::values::is_unknown(e))
                            .find_map(|e| crate::values::Item::of(e, schema, None))
                            .map(|item| item.field)
                            .filter(marked);
                    }
                    (resolved_args.into_iter())
                        // An unknown is the array's, as its cast reads it (string_cast); one to
                        // the common list would make it a text[].
                        .map(|e| match (arrays, string) {
                            _ if crate::values::is_unknown(&e)
                                && let Some(f) = &common =>
                            {
                                let cast =
                                    Cast::new_from_field(Box::new(e), crate::values::compared_as(f));
                                self.as_typed(Expr::Cast(cast), &common)
                            }
                            // A time after a timetz, cast to it as `=` casts it (time_timetz).
                            _ if let Some(f) = &common
                                && crate::values::is_timetz(f)
                                && after_timetz
                                && matches!(e.get_type(schema), Ok(DataType::Time64(_))) =>
                            {
                                Expr::Cast(Cast::new_from_field(Box::new(e), Arc::clone(f)))
                            }
                            (true, Some(to)) if crate::values::is_unknown(&e) => {
                                self.as_string_list(e, to, -1)
                            }
                            _ => crate::values::as_common(e, &ty),
                        })
                        .map(|e| match as_text {
                            true => self.bpchar_text(e, schema),
                            false => e,
                        })
                        .collect()
                }
                // strata: the functions of Postgres's XML syntax (xml.rs), which refuse an
                // argument by its type: a cast's, marks included (strata's xml), which to_field
                // drops.
                "xmlparse" | "xmlserialize" | "strata_is_document" => (resolved_args
                    .into_iter())
                .map(|e| {
                    let field =
                        crate::values::Item::of(&e, schema, None).map(|i| i.field);
                    self.as_typed(e, &field)
                })
                .collect(),
                // strata: XML's constructors (xmlbuild.rs), which write a value as
                // map_sql_value_to_xml_value does: an xml, a string, a boolean, a date, a
                // timestamp, a bytea and arrays of them by their own types, any other by its
                // text, its output function's (a cast to text, Postgres's).
                "xmlelement" | "xmlforest" | "xmlpi" | "xmlroot" | "xmlconcat" => {
                    let n = resolved_args.len();
                    let values: Vec<usize> = match name.as_str() {
                        "xmlelement" => {
                            let count = match resolved_args.get(1) {
                                Some(Expr::Literal(c, _)) => {
                                    c.cast_to(&DataType::Int64).ok()
                                }
                                _ => None,
                            };
                            let count = match count {
                                Some(datafusion_common::ScalarValue::Int64(Some(c))) => {
                                    c as usize
                                }
                                _ => 0,
                            };
                            ((0..count).map(|i| 3 + 4 * i))
                                .chain(2 + 4 * count..n)
                                .collect()
                        }
                        "xmlforest" => (0..n / 4).map(|i| 4 * i + 1).collect(),
                        "xmlpi" => (1..n).collect(),
                        "xmlroot" => vec![3],
                        _ => vec![],
                    };
                    (resolved_args.into_iter().enumerate())
                        .map(|(k, e)| {
                            let field = crate::values::Item::of(&e, schema, None)
                                .map(|i| i.field);
                            match field.as_deref().map(|f| written_as_text(f)) {
                                Some(Some(to)) if values.contains(&k) => {
                                    Expr::Cast(Cast::new(Box::new(e), to))
                                }
                                _ => self.as_typed(e, &field),
                            }
                        })
                        .collect()
                }
                // strata: a cast to a geometric type, which to_field gives without its mark
                // (cast_output_field), as that type: strata's function of the type's name picks
                // the proc of its arguments' types (geo_ops.rs).
                _ => (resolved_args.into_iter())
                    .map(|e| {
                        let field = match &e {
                            Expr::Cast(Cast { field, .. })
                                if field
                                    .metadata()
                                    .get("strata.pg_type")
                                    .is_some_and(|t| crate::values::is_geo_mark(t)) =>
                            {
                                Some(Arc::clone(field))
                            }
                            _ => return e,
                        };
                        self.as_typed(e, &field)
                    })
                    .collect(),
            };

            // After resolution, all arguments are positional
            let inner = ScalarFunction::new_udf(fm, resolved_args);

            // strata: DataFusion's unsigned results (cardinality, array_position) of
            // Postgres's type, which has none, under their own name.
            let unsigned = |ty: &DataType| match ty {
                DataType::List(f) => f.data_type().is_unsigned_integer(),
                ty => ty.is_unsigned_integer(),
            };
            if let Some(to) = returns
                && Expr::ScalarFunction(inner.clone())
                    .get_type(schema)
                    .is_ok_and(|ty| unsigned(&ty))
            {
                let call = Expr::ScalarFunction(inner);
                let named = call.schema_name().to_string();
                return Ok(
                    Expr::Cast(Cast::new_from_field(Box::new(call), to)).alias(named)
                );
            }

            if let Some(
                to @ (crate::values::Str::Varchar
                | crate::values::Str::Bpchar
                | crate::values::Str::Name),
            ) = string
            {
                let call = Expr::ScalarFunction(inner);
                return Ok(match arrays {
                    true => self.as_string_list(call, to, len),
                    false => self.as_string(call, to, len, schema),
                });
            }
            // json, jsonb, uuid and jsonpath, text marked as theirs.
            if common.as_ref().is_some_and(|f| !f.metadata().is_empty()) {
                return Ok(self.as_typed(Expr::ScalarFunction(inner), &common));
            }
            // NULLIF's of a varchar, whose field DataFusion's keeps.
            if inner.name() == "nullif" && string == Some(crate::values::Str::Text) {
                let call = Expr::ScalarFunction(inner);
                return Ok(self.as_string(call, crate::values::Str::Text, -1, schema));
            }
            // strata: an array function's result of its varchar[]s or bpchar[]s.
            let call =
                self.string_array_call(Expr::ScalarFunction(inner.clone()), schema);
            if !matches!(&call, Expr::ScalarFunction(f) if f.func.name() == inner.func.name())
            {
                return Ok(call);
            }
            if name.eq_ignore_ascii_case(inner.name()) {
                return Ok(Expr::ScalarFunction(inner));
            } else {
                // If the function is called by an alias, a verbose string representation is created
                // (e.g., "my_alias(arg1, arg2)") and the expression is wrapped in an `Alias`
                // to ensure the output column name matches the user's query.
                let arg_names = inner
                    .args
                    .iter()
                    .map(|arg| arg.to_string())
                    .collect::<Vec<_>>()
                    .join(",");
                let verbose_alias = format!("{name}({arg_names})");

                return Ok(Expr::ScalarFunction(inner).alias(verbose_alias));
            }
        }

        if let Some(fm) = self.context_provider.get_higher_order_meta(&name) {
            // plan non-lambda arguments first so we can get theirs datatype and call
            // HigherOrderUDFImpl::lambda_parameters to then plan the lambda arguments with
            // resolved lambda variables
            enum ExprOrLambda {
                Expr(Expr),
                Lambda(LambdaFunction),
            }

            let partially_planned = args
                .into_iter()
                .map(|a| match a {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(SQLExpr::Lambda(
                        lambda,
                    ))) => {
                        if !all_unique(&lambda.params) {
                            return plan_err!(
                                "lambda parameters names must be unique, got {}",
                                lambda.params
                            );
                        }

                        Ok(ExprOrLambda::Lambda(lambda))
                    }
                    _ => Ok(ExprOrLambda::Expr(self.sql_fn_arg_to_logical_expr(
                        a,
                        schema,
                        planner_context,
                    )?)),
                })
                .collect::<Result<Vec<_>>>()?;

            let current_fields = partially_planned
                .iter()
                .map(|e| match e {
                    ExprOrLambda::Expr(expr) => {
                        Ok(ValueOrLambda::Value(expr.to_field(schema)?.1))
                    }
                    ExprOrLambda::Lambda(_lambda_function) => {
                        Ok(ValueOrLambda::Lambda(()))
                    }
                })
                .collect::<Result<Vec<_>>>()?;

            // coerce fields because coercion may alter the lambda parameters
            let mut fields =
                value_fields_with_higher_order_udf(&current_fields, fm.as_ref())?
                    .into_iter()
                    .map(|arg| match arg {
                        ValueOrLambda::Value(value) => ValueOrLambda::Value(value),
                        ValueOrLambda::Lambda(_lambda) => ValueOrLambda::Lambda(None),
                    })
                    .collect::<Vec<_>>();

            let lambda_count = partially_planned
                .iter()
                .filter(|a| matches!(a, ExprOrLambda::Lambda(_)))
                .count();

            let mut step = 0;

            let args = loop {
                match fm.lambda_parameters(step, &fields)? {
                    LambdaParametersProgress::Partial(params) => {
                        let mut params = params.into_iter();

                        if params.len() != lambda_count {
                            return plan_err!(
                                "{} lambda_parameters returned {} lambdas but {lambda_count} expected",
                                fm.name(),
                                params.len()
                            );
                        }

                        for (arg, field) in
                            std::iter::zip(&partially_planned, &mut fields)
                        {
                            match (arg, field) {
                                (
                                    ExprOrLambda::Lambda(lambda),
                                    ValueOrLambda::Lambda(field),
                                ) => {
                                    let params = params.next().ok_or_else(|| {
                                        internal_datafusion_err!(
                                            "params len should have been checked above"
                                        )
                                    })?;
                                    if let Some(params) = params {
                                        let lambda = self.sql_lambda_to_logical_lambda(
                                            planner_context,
                                            schema,
                                            lambda.clone(),
                                            params,
                                        )?;

                                        *field = Some(lambda.body.to_field(schema)?.1);
                                    }
                                }
                                (ExprOrLambda::Expr(_), ValueOrLambda::Value(_)) => {} // nothing to do
                                (ExprOrLambda::Expr(_), ValueOrLambda::Lambda(_)) => {
                                    return internal_err!(
                                        "value_fields_with_higher_order_udf returned a value for a lambda argument"
                                    );
                                }
                                (ExprOrLambda::Lambda(_), ValueOrLambda::Value(_)) => {
                                    return internal_err!(
                                        "value_fields_with_higher_order_udf returned a lambda for a value argument"
                                    );
                                }
                            }
                        }
                    }
                    LambdaParametersProgress::Complete(params) => {
                        let mut params = params.into_iter();

                        if params.len() != lambda_count {
                            return plan_err!(
                                "{} lambda_parameters returned {} lambdas but {lambda_count} expected",
                                fm.name(),
                                params.len()
                            );
                        }

                        break partially_planned
                            .into_iter()
                            .map(|arg| match arg {
                                ExprOrLambda::Expr(expr) => Ok(expr),
                                ExprOrLambda::Lambda(lambda) => {
                                    let params = params.next().ok_or_else(|| {
                                        internal_datafusion_err!(
                                            "params len should have been checked above"
                                        )
                                    })?;

                                    Ok(Expr::Lambda(self.sql_lambda_to_logical_lambda(
                                        planner_context,
                                        schema,
                                        lambda,
                                        params,
                                    )?))
                                }
                            })
                            .collect::<Result<Vec<_>>>()?;
                    }
                }

                let limit = fm.signature().lambda_parameters_max_iterations;

                step += 1;

                if step > limit {
                    return plan_err!(
                        "{} lambda_parameters called {limit} times without completion",
                        fm.name()
                    );
                }
            };

            let inner = HigherOrderFunction::new(fm, args);

            if name.eq_ignore_ascii_case(inner.name()) {
                return Ok(Expr::HigherOrderFunction(inner));
            } else {
                // If the function is called by an alias, a verbose string representation is created
                // (e.g., "my_alias(arg1, arg2)") and the expression is wrapped in an `Alias`
                // to ensure the output column name matches the user's query.
                let arg_names = inner
                    .args
                    .iter()
                    .map(|arg| arg.to_string())
                    .collect::<Vec<_>>()
                    .join(",");
                let verbose_alias = format!("{name}({arg_names})");

                return Ok(Expr::HigherOrderFunction(inner).alias(verbose_alias));
            }
        }

        // Build Unnest expression
        if name.eq("unnest") {
            let mut exprs = self.function_args_to_expr(args, schema, planner_context)?;
            if exprs.len() != 1 {
                return plan_err!("unnest() requires exactly one argument");
            }
            let expr = exprs.swap_remove(0);
            let expr = self.tsvector_rows(expr, schema);
            Self::check_unnest_arg(&expr, schema)?;
            // strata: a multidimensional array's elements, all of them, as Postgres's
            // (strata's multidim.rs).
            let expr = match (
                expr.get_type(schema),
                self.context_provider
                    .get_function_meta("strata_array_flatten"),
            ) {
                (Ok(DataType::List(item)), Some(flatten))
                    if matches!(item.data_type(), DataType::List(_)) =>
                {
                    Expr::ScalarFunction(ScalarFunction::new_udf(flatten, vec![expr]))
                }
                _ => expr,
            };
            return Ok(Expr::Unnest(Unnest::new(expr)));
        }

        if !order_by.is_empty() && is_function_window {
            // strata: in Postgres's words, at the function's name.
            return self.sort_group_refusal("window order", "", 0, sql_parser_span, "");
        }
        // Then, window function
        if let Some(WindowType::WindowSpec(window)) = over {
            let partition_by = window
                .partition_by
                .into_iter()
                // Ignore window spec PARTITION BY for scalar values
                // as they do not change and thus do not generate new partitions
                .filter(|e| !matches!(e, sqlparser::ast::Expr::Value { .. },))
                .map(|e| self.sql_expr_to_logical_expr(e, schema, planner_context))
                .collect::<Result<Vec<_>>>()?;
            let mut order_by = self.order_by_to_sort_expr(
                window.order_by,
                schema,
                planner_context,
                // Numeric literals in window function ORDER BY are treated as constants
                false,
                None,
            )?;

            let func_deps = schema.functional_dependencies();
            // Find whether ties are possible in the given ordering
            let is_ordering_strict = order_by.iter().find_map(|orderby_expr| {
                if let Expr::Column(col) = &orderby_expr.expr {
                    let idx = schema.index_of_column(col).ok()?;
                    return if func_deps.iter().any(|dep| {
                        dep.source_indices == vec![idx] && dep.mode == Dependency::Single
                    }) {
                        Some(true)
                    } else {
                        Some(false)
                    };
                }
                Some(false)
            });

            let window_frame = window
                .window_frame
                .as_ref()
                .map(|window_frame| {
                    let window_frame: WindowFrame = window_frame.clone().try_into()?;
                    window_frame
                        .regularize_order_bys(&mut order_by)
                        .map(|_| window_frame)
                })
                .transpose()?;

            let window_frame = if let Some(window_frame) = window_frame {
                window_frame
            } else if let Some(is_ordering_strict) = is_ordering_strict {
                WindowFrame::new(Some(is_ordering_strict))
            } else {
                WindowFrame::new((!order_by.is_empty()).then_some(false))
            };

            if let Ok(fun) = self.find_window_func(&name) {
                let (spans, wildcard) = argument_places(&args);
                let (args, arg_names) =
                    self.function_args_to_expr_with_names(args, schema, planner_context)?;

                let resolved_args = if arg_names.iter().any(|name| name.is_some()) {
                    let signature = match &fun {
                        WindowFunctionDefinition::AggregateUDF(udaf) => udaf.signature(),
                        WindowFunctionDefinition::WindowUDF(udwf) => udwf.signature(),
                    };

                    if let Some(param_names) = &signature.parameter_names {
                        datafusion_expr::arguments::resolve_function_arguments(
                            param_names,
                            args,
                            arg_names,
                        )?
                    } else {
                        return plan_err!(
                            "Window function '{}' does not support named arguments",
                            name
                        );
                    }
                } else if wildcard {
                    args
                } else {
                    // strata: Postgres's function resolution of the positional arguments.
                    self.resolved_call(
                        &written,
                        sql_parser_span,
                        None,
                        args,
                        &spans,
                        schema,
                    )?
                    .0
                };

                // Plan FILTER clause if present
                let filter = filter
                    .map(|e| self.sql_expr_to_logical_expr(*e, schema, planner_context))
                    .transpose()?
                    .map(Box::new);

                let mut window_expr = RawWindowExpr {
                    func_def: fun,
                    args: resolved_args,
                    partition_by,
                    order_by,
                    window_frame,
                    filter,
                    null_treatment,
                    distinct: function_args.distinct,
                };

                for planner in self.context_provider.get_expr_planners().iter() {
                    match planner.plan_window(window_expr)? {
                        PlannerResult::Planned(expr) => return Ok(expr),
                        PlannerResult::Original(expr) => window_expr = expr,
                    }
                }

                let RawWindowExpr {
                    func_def,
                    args,
                    partition_by,
                    order_by,
                    window_frame,
                    filter,
                    null_treatment,
                    distinct,
                } = window_expr;

                let inner = WindowFunction {
                    fun: func_def,
                    params: expr::WindowFunctionParams {
                        args,
                        partition_by,
                        order_by,
                        window_frame,
                        filter,
                        null_treatment,
                        distinct,
                    },
                };

                if name.eq_ignore_ascii_case(inner.fun.name()) {
                    // strata: array_agg of a varchar or bpchar is its array; min and max of a
                    // bpchar a bpchar.
                    let args = inner.params.args.clone();
                    let call = Expr::WindowFunction(Box::new(inner));
                    let call = self.bpchar_window_extreme(&name, &args, call, schema);
                    return Ok(self.string_array_agg(&name, &args, call, schema));
                } else {
                    // If the function is called by an alias, a verbose string representation is created
                    // (e.g., "my_alias(arg1, arg2)") and the expression is wrapped in an `Alias`
                    // to ensure the output column name matches the user's query.
                    let arg_names = inner
                        .params
                        .args
                        .iter()
                        .map(|arg| arg.to_string())
                        .collect::<Vec<_>>()
                        .join(",");
                    let verbose_alias = format!("{name}({arg_names})");

                    return Ok(Expr::WindowFunction(Box::new(inner)).alias(verbose_alias));
                }
            }
        } else {
            // User defined aggregate functions (UDAF) have precedence in case it has the same name as a scalar built-in function
            if let Some(fm) = self.context_provider.get_aggregate_meta(&name) {
                if null_treatment.is_some() && !fm.supports_null_handling_clause() {
                    return plan_err!(
                        "[IGNORE | RESPECT] NULLS are not permitted for {}",
                        fm.name()
                    );
                }

                let (spans, wildcard) = argument_places(&args);
                let (mut args, mut arg_names) =
                    self.function_args_to_expr_with_names(args, schema, planner_context)?;

                // UDAFs must opt-in via `supports_within_group_clause()` to
                // accept a WITHIN GROUP clause.
                let supports_within_group = fm.supports_within_group_clause();

                // Built-in ordered-set aggregates must also support WITHIN GROUP
                let is_builtin_ordered_set = matches!(
                    name.as_str(),
                    "percentile_cont"
                        | "quantile_cont"
                        | "approx_percentile_cont"
                        | "approx_percentile_cont_with_weight"
                );

                let supports_within_group =
                    supports_within_group || is_builtin_ordered_set;

                let mut within_group = within_group;
                let mut order_by = order_by;

                if supports_within_group
                    && within_group.is_empty()
                    && !order_by.is_empty()
                {
                    // Inline ORDER BY syntax:
                    // quantile_cont(value, percentile ORDER BY value)
                    if args.len() >= 2 {
                        args.remove(0);
                        arg_names.remove(0);
                    }

                    within_group = order_by;
                    order_by = vec![];
                }

                if !supports_within_group && !within_group.is_empty() {
                    return plan_err!(
                        "WITHIN GROUP is only supported for ordered-set aggregate functions"
                    );
                }

                // strata: where an ORDER BY item is refused below, its place.
                let order_spans: Vec<_> = order_by.iter().map(|o| o.expr.span()).collect();
                let order_by: Vec<SortExpr> = if supports_within_group {
                    if !within_group.is_empty() {
                        // WITHIN GROUP syntax
                        let sorts = self.order_by_to_sort_expr(
                            within_group,
                            schema,
                            planner_context,
                            false,
                            None,
                        )?;

                        if sorts.len() != 1 {
                            return plan_err!(
                                "Only a single ordering expression is permitted in WITHIN GROUP clause"
                            );
                        }

                        // Prepend ordered value expression to args
                        let value_expr = sorts[0].expr.clone();
                        arg_names = std::iter::once(None).chain(arg_names).collect();
                        args = std::iter::once(value_expr).chain(args).collect();

                        sorts
                    } else {
                        vec![]
                    }
                } else {
                    // Normal aggregate behavior
                    self.order_by_to_sort_expr(
                        order_by,
                        schema,
                        planner_context,
                        true,
                        None,
                    )?
                };

                // strata: as Postgres refuses it (transformAggregateCall), at the item; DataFusion's
                // array_agg would refuse it running, its others not at all.
                if distinct
                    && !supports_within_group
                    && let Some(i) = order_by
                        .iter()
                        .position(|sort| !args.iter().any(|arg| *arg == sort.expr))
                {
                    return self.sort_group_refusal(
                        "aggregate distinct",
                        "",
                        0,
                        order_spans[i],
                        "",
                    );
                }

                let filter: Option<Box<Expr>> = filter
                    .map(|e| self.sql_expr_to_logical_expr(*e, schema, planner_context))
                    .transpose()?
                    .map(Box::new);

                let resolved_args = if arg_names.iter().any(|name| name.is_some()) {
                    if let Some(param_names) = &fm.signature().parameter_names {
                        datafusion_expr::arguments::resolve_function_arguments(
                            param_names,
                            args,
                            arg_names,
                        )?
                    } else {
                        return plan_err!(
                            "Aggregate function '{}' does not support named arguments",
                            fm.name()
                        );
                    }
                } else if wildcard || supports_within_group {
                    // An ordered-set aggregate's arguments are in DataFusion's order here,
                    // the ordered value first.
                    args
                } else {
                    // strata: Postgres's function resolution of the positional arguments.
                    self.resolved_call(
                        &written,
                        sql_parser_span,
                        None,
                        args,
                        &spans,
                        schema,
                    )?
                    .0
                };

                // strata: array_agg's and string_agg's DISTINCT values in their order, as
                // Postgres sorts them to find them, where DataFusion's hash gives no order.
                let order_by = match distinct
                    && order_by.is_empty()
                    && matches!(fm.name(), "array_agg" | "string_agg")
                {
                    true => (resolved_args.first())
                        .map(|a| vec![SortExpr::new(a.clone(), true, false)])
                        .unwrap_or_default(),
                    false => order_by,
                };
                let mut aggregate_expr = RawAggregateExpr {
                    func: fm,
                    args: resolved_args,
                    distinct,
                    filter,
                    order_by,
                    null_treatment,
                };
                for planner in self.context_provider.get_expr_planners().iter() {
                    match planner.plan_aggregate(aggregate_expr)? {
                        PlannerResult::Planned(expr) => return Ok(expr),
                        PlannerResult::Original(expr) => aggregate_expr = expr,
                    }
                }

                let RawAggregateExpr {
                    func,
                    args,
                    distinct,
                    filter,
                    order_by,
                    null_treatment,
                } = aggregate_expr;

                let inner = expr::AggregateFunction::new_udf(
                    func,
                    args,
                    distinct,
                    filter,
                    order_by,
                    null_treatment,
                );

                // strata: min and max of a bpchar, here so that the casts, `||` and common
                // types planned over them see a bpchar, which DataFusion's min loses.
                if let Some(extreme) = self.bpchar_extreme(&inner, schema) {
                    return Ok(extreme);
                }

                if name.eq_ignore_ascii_case(inner.func.name()) {
                    // strata: array_agg of a varchar or bpchar is its array.
                    let args = inner.params.args.clone();
                    let array_agg = inner.func.name() == "array_agg";
                    let call = Expr::AggregateFunction(inner);
                    let call = self.string_array_agg(&name, &args, call, schema);
                    // strata: array_agg of arrays is the next dimension of them, of one shape
                    // (strata's multidim.rs).
                    let arrays = (args.first().map(|a| a.get_type(schema)))
                        .is_some_and(|ty| matches!(ty, Ok(DataType::List(_))));
                    return Ok(
                        match self
                            .context_provider
                            .get_function_meta("strata_array_of_arrays")
                        {
                            Some(udf) if array_agg && arrays => {
                                Expr::ScalarFunction(ScalarFunction::new_udf(
                                    udf,
                                    vec![call, datafusion_expr::lit(true)],
                                ))
                            }
                            _ => call,
                        },
                    );
                } else {
                    // If the function is called by an alias, a verbose string representation is created
                    // (e.g., "my_alias(arg1, arg2)") and the expression is wrapped in an `Alias`
                    // to ensure the output column name matches the user's query.
                    let arg_names = inner
                        .params
                        .args
                        .iter()
                        .map(|arg| arg.to_string())
                        .collect::<Vec<_>>()
                        .join(",");
                    let verbose_alias = format!("{name}({arg_names})");

                    return Ok(Expr::AggregateFunction(inner).alias(verbose_alias));
                }
            }
        }

        // workaround for https://github.com/apache/datafusion-sqlparser-rs/issues/1909
        if function_without_parentheses {
            let maybe_ids = object_name
                .0
                .iter()
                .map(|part| part.as_ident().cloned().ok_or(()))
                .collect::<Result<Vec<_>, ()>>();
            if let Ok(ids) = maybe_ids {
                if ids.len() == 1 {
                    return self.sql_identifier_to_expr(
                        ids.into_iter().next().unwrap(),
                        schema,
                        planner_context,
                    );
                } else {
                    return self.sql_compound_identifier_to_expr(
                        ids,
                        schema,
                        planner_context,
                    );
                }
            }
        }

        // strata: Postgres transforms the arguments before it looks the function up: an
        // argument's error comes first (`nosuchfn(ARRAY[])`, an empty array of no type; a
        // column that does not exist, which the planner otherwise refuses only later).
        let (spans, _) = argument_places(&args);
        let positional = args.iter().all(|a| matches!(a, FunctionArg::Unnamed(_)));
        let args = self.function_args_to_expr(args, schema, planner_context)?;
        self.validate_schema_satisfies_exprs(schema, &args)?;

        // strata: a call of a type's name of one argument, which strata has no function of, as
        // the cast Postgres's resolution makes it (`text(1)`, `int4('1')`, `text(inet)`), by
        // the name as Postgres folds it (`"char"('ab')`, `TEXT(1)`).
        let folded = match object_name.0.len() {
            1 => &name,
            _ => &written,
        };
        if !is_function_window
            && positional
            && args.len() == 1
            && let Some(cast) =
                self.cast_call(folded, sql_parser_span, args.clone(), &spans, schema, false)?
        {
            return Ok(cast);
        }

        // Could not find the relevant function, so return an error
        if let Some(suggested_func_name) =
            suggest_valid_function(&name, is_function_window, self.context_provider)
        {
            let span = Span::try_from_sqlparser_span(sql_parser_span);
            let mut diagnostic =
                Diagnostic::new_error(format!("Invalid function '{name}'"), span);
            diagnostic
                .add_note(format!("Possible function '{suggested_func_name}'"), None);
            plan_err!("Invalid function '{name}'.\nDid you mean '{suggested_func_name}'?"; diagnostic=diagnostic)
        } else {
            internal_err!("No functions registered with this context.")
        }
    }

    fn sql_lambda_to_logical_lambda(
        &self,
        planner_context: &mut PlannerContext,
        schema: &DFSchema,
        lambda: LambdaFunction,
        lambda_params: Vec<FieldRef>,
    ) -> Result<Lambda> {
        if lambda.params.len() > lambda_params.len() {
            return plan_err!(
                "lambda defined {} params but UDF support only {}",
                lambda.params.len(),
                lambda_params.len()
            );
        }

        if lambda.params.iter().any(|p| p.data_type.is_some()) {
            return not_impl_err!(
                "Lambda parameters with explicit data types are not supported"
            );
        }
        let params = lambda
            .params
            .iter()
            .map(|p| crate::utils::normalize_ident(p.name.clone()))
            .collect();

        let lambda_parameters = std::iter::zip(lambda_params, &params)
            .map(|(f, n): (FieldRef, &String)| f.renamed(n.as_str()));

        let mut planner_context = planner_context
            .clone()
            .with_lambda_parameters(lambda_parameters);

        Ok(Lambda {
            params,
            body: Box::new(self.sql_expr_to_logical_expr(
                *lambda.body,
                schema,
                &mut planner_context,
            )?),
        })
    }

    pub(super) fn find_window_func(
        &self,
        name: &str,
    ) -> Result<WindowFunctionDefinition> {
        // Check udaf first
        let udaf = self.context_provider.get_aggregate_meta(name);
        // Use the builtin window function instead of the user-defined aggregate function
        if udaf.as_ref().is_some_and(|udaf| {
            udaf.name() != "first_value"
                && udaf.name() != "last_value"
                && udaf.name() != "nth_value"
        }) {
            Ok(WindowFunctionDefinition::AggregateUDF(udaf.unwrap()))
        } else {
            self.context_provider
                .get_window_meta(name)
                .map(WindowFunctionDefinition::WindowUDF)
                .ok_or_else(|| {
                    plan_datafusion_err!("There is no window function named {name}")
                })
        }
    }

    fn sql_fn_arg_to_logical_expr(
        &self,
        sql: FunctionArg,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let (expr, _) =
            self.sql_fn_arg_to_logical_expr_with_name(sql, schema, planner_context)?;
        Ok(expr)
    }

    fn sql_fn_arg_to_logical_expr_with_name(
        &self,
        sql: FunctionArg,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<(Expr, Option<ArgumentName>)> {
        match sql {
            FunctionArg::Named {
                name,
                arg: FunctionArgExpr::Expr(arg),
                operator: _,
            } => {
                let expr = self.sql_expr_to_logical_expr(arg, schema, planner_context)?;
                let arg_name = ArgumentName {
                    value: name.value,
                    is_quoted: name.quote_style.is_some(),
                };
                Ok((expr, Some(arg_name)))
            }
            FunctionArg::Named {
                name,
                arg: FunctionArgExpr::Wildcard,
                operator: _,
            } => {
                #[expect(deprecated)]
                let expr = Expr::Wildcard {
                    qualifier: None,
                    options: Box::new(WildcardOptions::default()),
                };
                let arg_name = ArgumentName {
                    value: name.value,
                    is_quoted: name.quote_style.is_some(),
                };
                Ok((expr, Some(arg_name)))
            }
            FunctionArg::Unnamed(FunctionArgExpr::Expr(arg)) => {
                let expr = self.sql_expr_to_logical_expr(arg, schema, planner_context)?;
                Ok((expr, None))
            }
            FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => {
                #[expect(deprecated)]
                let expr = Expr::Wildcard {
                    qualifier: None,
                    options: Box::new(WildcardOptions::default()),
                };
                Ok((expr, None))
            }
            FunctionArg::Unnamed(FunctionArgExpr::QualifiedWildcard(object_name)) => {
                let qualifier = self.object_name_to_table_reference(object_name)?;
                // Sanity check on qualifier with schema
                let qualified_indices = schema.fields_indices_with_qualified(&qualifier);
                if qualified_indices.is_empty() {
                    return plan_err!("Invalid qualifier {qualifier}");
                }

                #[expect(deprecated)]
                let expr = Expr::Wildcard {
                    qualifier: qualifier.into(),
                    options: Box::new(WildcardOptions::default()),
                };
                Ok((expr, None))
            }
            // PostgreSQL dialect uses ExprNamed variant with expression for name
            FunctionArg::ExprNamed {
                name: SQLExpr::Identifier(name),
                arg: FunctionArgExpr::Expr(arg),
                operator: _,
            } => {
                let expr = self.sql_expr_to_logical_expr(arg, schema, planner_context)?;
                let arg_name = ArgumentName {
                    value: name.value,
                    is_quoted: name.quote_style.is_some(),
                };
                Ok((expr, Some(arg_name)))
            }
            FunctionArg::ExprNamed {
                name: SQLExpr::Identifier(name),
                arg: FunctionArgExpr::Wildcard,
                operator: _,
            } => {
                #[expect(deprecated)]
                let expr = Expr::Wildcard {
                    qualifier: None,
                    options: Box::new(WildcardOptions::default()),
                };
                let arg_name = ArgumentName {
                    value: name.value,
                    is_quoted: name.quote_style.is_some(),
                };
                Ok((expr, Some(arg_name)))
            }
            _ => not_impl_err!("Unsupported qualified wildcard argument: {sql:?}"),
        }
    }

    pub(super) fn function_args_to_expr(
        &self,
        args: Vec<FunctionArg>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<Expr>> {
        args.into_iter()
            .map(|a| self.sql_fn_arg_to_logical_expr(a, schema, planner_context))
            .collect::<Result<Vec<Expr>>>()
    }

    pub(super) fn function_args_to_expr_with_names(
        &self,
        args: Vec<FunctionArg>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<(Vec<Expr>, Vec<Option<ArgumentName>>)> {
        let results: Result<Vec<(Expr, Option<ArgumentName>)>> = args
            .into_iter()
            .map(|a| {
                self.sql_fn_arg_to_logical_expr_with_name(a, schema, planner_context)
            })
            .collect();

        let pairs = results?;
        let (exprs, names): (Vec<Expr>, Vec<Option<ArgumentName>>) =
            pairs.into_iter().unzip();
        Ok((exprs, names))
    }

    #[expect(dead_code)]
    fn extract_and_prepend_within_group_args(
        &self,
        within_group: Vec<OrderByExpr>,
        mut args: Vec<Expr>,
        mut arg_names: Vec<Option<ArgumentName>>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<WithinGroupExtraction> {
        let within_group = self.order_by_to_sort_expr(
            within_group,
            schema,
            planner_context,
            false,
            None,
        )?;

        if !within_group.is_empty() {
            let within_group_count = within_group.len();
            arg_names = std::iter::repeat_n(None, within_group_count)
                .chain(arg_names)
                .collect();

            args = within_group
                .iter()
                .map(|sort| sort.expr.clone())
                .chain(args)
                .collect::<Vec<_>>();
        }

        Ok((within_group, args, arg_names))
    }

    /// strata: a tsvector's rows (lexeme, positions, weights) where `arg` is one, as unnest's
    /// of a tsvector (strata's tsfns.rs strata_tsvector_unnest).
    pub(crate) fn tsvector_rows(&self, arg: Expr, schema: &DFSchema) -> Expr {
        let marked = |f: &Field| {
            f.metadata().get("strata.pg_type").map(String::as_str) == Some("tsvector")
        };
        // A cast's own field: its output field keeps the operand's marks.
        let tsvector = match &arg {
            Expr::Cast(c) => marked(&c.field),
            arg => arg.unnamed_field(schema).is_ok_and(|f| marked(&f)),
        };
        match (
            tsvector,
            self.context_provider.get_function_meta("strata_tsvector_unnest"),
        ) {
            (true, Some(rows)) => Expr::ScalarFunction(ScalarFunction::new_udf(rows, vec![arg])),
            _ => arg,
        }
    }

    pub(crate) fn check_unnest_arg(arg: &Expr, schema: &DFSchema) -> Result<()> {
        // Check argument type, array types are supported
        match arg.get_type(schema)? {
            DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::Struct(_) => Ok(()),
            DataType::Null => {
                not_impl_err!("unnest() does not support null yet")
            }
            _ => {
                plan_err!("unnest() can only be applied to array, struct and null")
            }
        }
    }
}

/// After normalization with [normalize_ident], check whether all params are unique
///
/// [normalize_ident]: crate::utils::normalize_ident
fn all_unique(params: &[sqlparser::ast::LambdaFunctionParameter]) -> bool {
    match params.len() {
        0 | 1 => true,
        2 => {
            crate::utils::normalize_ident(params[0].name.clone())
                != crate::utils::normalize_ident(params[1].name.clone())
        }
        _ => {
            let mut set = HashSet::with_capacity(params.len());

            params
                .iter()
                .map(|p| crate::utils::normalize_ident(p.name.clone()))
                .all(|p| set.insert(p))
        }
    }
}

/// strata: the places of a call's arguments, and whether one is `*` (`count(*)`), which
/// Postgres's function resolution does not read.
fn argument_places(args: &[FunctionArg]) -> (Vec<sqlparser::tokenizer::Span>, bool) {
    let wildcard = args.iter().any(|a| {
        matches!(
            a,
            FunctionArg::Unnamed(
                FunctionArgExpr::Wildcard | FunctionArgExpr::QualifiedWildcard(_)
            )
        )
    });
    (args.iter().map(|a| a.span()).collect(), wildcard)
}

/// strata: the type a value of `field` is cast to for XML's constructors to write it by its text,
/// None where they write it by its own type (map_sql_value_to_xml_value): the innermost of a
/// list of a marked type (money[]), as its elements are written each. An unmarked list's floats,
/// intervals and times they write themselves: a cast of a list to text[] is Arrow's text.
fn written_as_text(field: &Field) -> Option<DataType> {
    // A list's mark (strata.pg_type, bit[]) is its own, not its items'.
    fn text(ty: &DataType, marked: bool) -> Option<DataType> {
        match ty {
            DataType::List(_) if !marked => None,
            DataType::List(item) => {
                text(item.data_type(), marked).map(|ty| DataType::new_list(ty, true))
            }
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Null => None,
            DataType::Boolean | DataType::Date32 | DataType::Timestamp(..) if !marked => {
                None
            }
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
                if !marked =>
            {
                None
            }
            _ => Some(DataType::Utf8),
        }
    }
    let marked = field.metadata().contains_key("strata.pg_type")
        || field.extension_type_name().is_some();
    text(field.data_type(), marked)
}
