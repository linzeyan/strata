//! Output column names as Postgres gives them (FigureColname): `count(*)` is `count`, `a::text`
//! `a`, `1::int` `int4`, an operator `?column?`. DataFusion names a column after its whole
//! expression, and refuses two of one name, which Postgres allows (`SELECT 1, 1`).
//!
//! The SQL is rewritten before planning. In the statement's own SELECT each unnamed column gets
//! an alias that is its Postgres name with MARK and its position after it, which `display` cuts
//! off for the client: unique, so duplicates plan; and never a name the query writes, so an
//! expression in ORDER BY reads the FROM clause's columns, as in Postgres, where DataFusion would
//! take an output column's (`SELECT b::text ... ORDER BY b + 0`). A bare name in ORDER BY, which
//! Postgres reads as an output column first, is rewritten to the alias. In a nested SELECT
//! (subquery, CTE, INSERT's source, view) the names are the plain Postgres names, which the
//! enclosing query refers to; MARK only tells duplicates apart.

use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    AccessExpr, ArrayElemTypeDef, BinaryOperator, CastKind, DataType, ExactNumberInfo, Expr,
    Function, FunctionArg, FunctionArgExpr, FunctionArgumentClause, FunctionArgumentList,
    FunctionArguments, GroupByExpr, Ident, LambdaFunction, LambdaFunctionParameter, LambdaSyntax,
    ObjectName, ObjectNamePart, OneOrManyWithParens, OrderByExpr, OrderByKind, Query, Select,
    SelectItem, SetExpr, Statement, TableAlias, TableAliasColumnDef, TableFactor,
    TableFunctionArgs, TimezoneInfo, TrimWhereField, TypedString, Value, VisitMut, VisitorMut,
    visit_expressions, visit_expressions_mut,
};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;

use crate::server::{Point, Refusal};

/// What follows a name in the alias of a column that has none: it cannot appear in an identifier
/// the client writes.
pub const MARK: char = '\u{1}';

/// The name the client sees for `name`.
pub fn display(name: &str) -> &str {
    name.split(MARK).next().unwrap_or(name)
}

/// `text` without the marks of the names this module made: an error message naming a column.
pub fn scrub(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut marked = false;
    for c in text.chars() {
        match c {
            MARK => marked = true,
            c if marked && c.is_ascii_digit() => {}
            c => {
                marked = false;
                out.push(c);
            }
        }
    }
    out
}

/// Whether `name` is one this module made for a duplicate or an unnamed column.
pub fn marked(name: &str) -> bool {
    name.contains(MARK)
}

/// Names `statement`'s columns: its own SELECT's (a query's, a cursor's) as the client sees them,
/// and every nested one.
pub fn name_columns(statement: &mut Statement) -> Result<(), Refusal> {
    if let Statement::Query(query) = statement {
        name_set(&mut query.body, true);
        order_by_outputs(query)?;
    }
    let mut nested = Nested::default();
    let _ = statement.visit(&mut nested);
    nested.refusal.map_or(Ok(()), Err)
}

/// The items a statement names its columns by: its first SELECT's, else an INSERT's, UPDATE's or
/// DELETE's RETURNING list.
fn named_items(statement: &mut Statement) -> Option<&mut Vec<SelectItem>> {
    match statement {
        Statement::Query(query) => first_select(&mut query.body).map(|s| &mut s.projection),
        Statement::Insert(insert) => insert.returning.as_mut(),
        Statement::Update(update) => update.returning.as_mut(),
        Statement::Delete(delete) => delete.returning.as_mut(),
        _ => None,
    }
}

/// `after`, `before` with values in place of its parameters (EXECUTE's), its columns named as
/// `before`'s where the values changed their names: Postgres names `$1` `?column?`, where the
/// value cast to the parameter's type would be `int4`.
pub fn keep_names(before: &Statement, after: &mut Statement) {
    let mut before = before.clone();
    let (Some(b), Some(a)) = (named_items(&mut before), named_items(after)) else {
        return;
    };
    for (b, a) in b.iter().zip(a) {
        let (SelectItem::UnnamedExpr(was), SelectItem::UnnamedExpr(expr)) = (b, &*a) else {
            continue;
        };
        let (was, is) = (name(was), name(expr));
        if was != is {
            *a = SelectItem::ExprWithAlias {
                expr: expr.clone(),
                alias: Ident::with_quote('"', was),
            };
        }
    }
}

/// Names the columns of every query `statement` holds as a nested one would be: a view's.
pub fn name_nested(statement: &mut Statement) {
    let _ = statement.visit(&mut Nested::default());
}

#[derive(Default)]
struct Nested {
    /// What the rewriting refused, which stops it: `ARRAY(SELECT a, b …)`.
    refusal: Option<Refusal>,
    /// The aliases of the json functions in FROM whose rows are structs, and their columns: a
    /// relation's name alone is its whole row, which for json_array_elements' one column is the
    /// value, as Postgres's function of one OUT parameter returns a scalar (`FROM
    /// json_array_elements(j) e WHERE e->>'a' = …`), and otherwise a record of the columns.
    whole_rows: Vec<(String, Vec<String>)>,
}

impl VisitorMut for Nested {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        name_set(&mut query.body, false);
        no_ancestors(&mut query.body);
        whole_rows(&query.body, &mut self.whole_rows);
        // DataFusion plans a recursive CTE's recursive term against its anchor's names, before
        // the column list renames them: `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1
        // FROM n ...)`. The anchor takes the list's names.
        if let Some(with) = query.with.as_mut().filter(|w| w.recursive) {
            for cte in &mut with.cte_tables {
                if cte.alias.columns.is_empty() {
                    continue;
                }
                let Some(select) = first_select(&mut cte.query.body) else {
                    continue;
                };
                // A shorter list renames the first columns, as in Postgres.
                if select.projection.len() < cte.alias.columns.len()
                    || !select.projection.iter().all(|item| {
                        matches!(
                            item,
                            SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. }
                        )
                    })
                {
                    continue;
                }
                for (item, column) in select.projection.iter_mut().zip(&cte.alias.columns) {
                    let (SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. }) =
                        std::mem::replace(item, SelectItem::Wildcard(Default::default()))
                    else {
                        unreachable!("checked above")
                    };
                    *item = SelectItem::ExprWithAlias {
                        expr,
                        alias: column.name.clone(),
                    };
                }
            }
        }
        ControlFlow::Continue(())
    }

    /// `current_role` and `current_schema`, functions Postgres calls without parentheses, which
    /// sqlparser reads as column names (current_user and session_user it reads as functions).
    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if let Expr::Identifier(id) = expr
            && id.quote_style.is_none()
            && matches!(
                id.value.to_ascii_lowercase().as_str(),
                "current_role" | "current_schema"
            )
            && let Ok(call) = Parser::new(&PostgreSqlDialect {})
                .try_with_sql(&format!("{}()", id.value))
                .and_then(|mut p| p.parse_expr())
        {
            *expr = call;
        }
        if let Expr::Function(f) = expr
            && let Some(ObjectNamePart::Identifier(name)) = f.name.0.last()
            && let FunctionArguments::List(list) = &mut f.args
        {
            positional(&normalized(name), &mut list.args);
            // ts_rewrite(query, select): the select's rows, a list of structs of its two columns,
            // as tsquery_rewrite_query reads them through SPI (tsfns.rs TsRewriteRows).
            if normalized(name) == "ts_rewrite"
                && let [
                    _,
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(v))),
                ] = list.args.as_mut_slice()
                && let Value::SingleQuotedString(select) = &v.value
                && let Ok(rows) = Parser::new(&PostgreSqlDialect {})
                    .try_with_sql(&format!(
                        "(SELECT array_agg(named_struct('t', x.t, 's', x.s)) \
                         FROM ({select}) AS x(t, s))"
                    ))
                    .and_then(|mut p| p.parse_expr())
            {
                list.args[1] = FunctionArg::Unnamed(FunctionArgExpr::Expr(rows));
                f.name = ObjectName::from(vec![Ident::new(crate::tsfns::TS_REWRITE_ROWS)]);
            }
        }
        if let Expr::Identifier(id) = expr
            && let Some((_, columns)) = (self.whole_rows.iter()).find(|(a, _)| *a == normalized(id))
        {
            let column = |c: &str| Expr::CompoundIdentifier(vec![id.clone(), Ident::new(c)]);
            *expr = match columns.as_slice() {
                [value] => column(value),
                _ => call(
                    "named_struct",
                    (columns.iter())
                        .flat_map(|c| {
                            let name = datafusion::sql::sqlparser::ast::Value::SingleQuotedString(
                                c.clone(),
                            );
                            [Expr::value(name), column(c)]
                        })
                        .collect(),
                    Vec::new(),
                ),
            };
        }
        if let Expr::Function(f) = expr
            && let [ObjectNamePart::Identifier(name)] = f.name.0.as_slice()
            && normalized(name) == "array"
            && let FunctionArguments::Subquery(query) = &f.args
        {
            match array_of(query) {
                Ok(Some(array)) => *expr = array,
                Ok(None) => {}
                Err(refusal) => {
                    let at = (name.span.start.line, name.span.start.column);
                    self.refusal = Some(refusal.at(at, Point::At));
                    return ControlFlow::Break(());
                }
            }
        }
        ControlFlow::Continue(())
    }

    /// A function in FROM that returns one column names it after the relation, as Postgres does:
    /// `generate_series(1, 2) g` reads as `g(g)`, unaliased as `generate_series(generate_series)`.
    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
        // No strata relation is a partition, of which Postgres lists the ancestors: none for
        // another relation. psql's `\d` calls it on the table's triggers, in a subquery that reads
        // the outer row, which DataFusion could not plan as a function.
        if let TableFactor::Table {
            name,
            args: Some(_),
            alias,
            with_ordinality,
            ..
        } = factor
            && name
                .0
                .last()
                .and_then(ObjectNamePart::as_ident)
                .map(normalized)
                .as_deref()
                == Some("pg_partition_ancestors")
        {
            let mut columns: Vec<String> = alias
                .iter()
                .flat_map(|a| &a.columns)
                .map(|c| c.name.to_string())
                .collect();
            let defaults = ["relid", "ordinality"];
            let wanted = if *with_ordinality { 2 } else { 1 };
            for default in defaults.iter().take(wanted).skip(columns.len()) {
                columns.push((*default).to_owned());
            }
            let types = ["integer", "bigint"];
            let select: Vec<String> = (columns.iter().zip(types))
                .map(|(c, t)| format!("CAST(NULL AS {t}) AS {c}"))
                .collect();
            let name = alias.as_ref().map_or_else(
                || "pg_partition_ancestors".to_owned(),
                |a| a.name.to_string(),
            );
            let sql = format!("(SELECT {} WHERE false) AS {name}", select.join(", "));
            if let Ok(parsed) = Parser::new(&PostgreSqlDialect {})
                .try_with_sql(&sql)
                .and_then(|mut p| p.parse_table_factor())
            {
                *factor = parsed;
            }
            return ControlFlow::Continue(());
        }
        // `LATERAL unnest(…)`, which sqlparser reads as a function, and `pg_catalog.unnest(…)`,
        // a table function to it: the UNNEST bare `unnest(…)` is, which DataFusion plans.
        if let TableFactor::Function {
            name,
            args,
            alias,
            with_ordinality,
            ..
        }
        | TableFactor::Table {
            name,
            args: Some(TableFunctionArgs { args, .. }),
            alias,
            with_ordinality,
            ..
        } = factor
            // Bare or pg_catalog's, the one qualifier pgcatalog.rs leaves a call.
            && name.0.last().and_then(ObjectNamePart::as_ident).map(normalized).as_deref()
                == Some("unnest")
            && let Some(array_exprs) = (args.iter())
                .map(|arg| match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e.clone()),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()
        {
            *factor = TableFactor::UNNEST {
                alias: alias.take(),
                array_exprs,
                with_offset: false,
                with_offset_alias: None,
                with_ordinality: *with_ordinality,
            };
        }
        let (alias, function) = match factor {
            TableFactor::Table {
                name,
                args: Some(_),
                alias,
                ..
            }
            | TableFactor::Function { name, alias, .. } => match name.0.last() {
                Some(ObjectNamePart::Identifier(id)) if normalized(id) == "generate_series" => {
                    (alias, "generate_series")
                }
                _ => return ControlFlow::Continue(()),
            },
            TableFactor::UNNEST {
                alias,
                array_exprs,
                with_offset: false,
                ..
            } if array_exprs.len() == 1 => (alias, "unnest"),
            _ => return ControlFlow::Continue(()),
        };
        let alias = alias.get_or_insert_with(|| TableAlias {
            explicit: false,
            name: Ident::new(function),
            columns: Vec::new(),
            at: None,
        });
        if alias.columns.is_empty() {
            alias.columns = vec![TableAliasColumnDef {
                name: alias.name.clone(),
                data_type: None,
            }];
        }
        ControlFlow::Continue(())
    }

    /// json_object_keys in FROM: the relation of the list json.rs makes of the keys, unnested,
    /// one column the alias or the function names; json_each and the others the list of their
    /// rows, whose fields the unnest makes columns, named as Postgres's OUT parameters are. After
    /// its arguments are visited, so that the call stays the list (post_visit_expr).
    fn post_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
        let (TableFactor::Table {
            name,
            args: Some(TableFunctionArgs { args, .. }),
            alias,
            with_ordinality,
            ..
        }
        | TableFactor::Function {
            name,
            args,
            alias,
            with_ordinality,
            ..
        }) = factor
        else {
            return ControlFlow::Continue(());
        };
        let Some(function) = (name.0.last().and_then(ObjectNamePart::as_ident)).map(normalized)
        else {
            return ControlFlow::Continue(());
        };
        // Of any function: series.rs makes another a call in a select list, past this visitor's
        // calls (make_interval in FROM).
        positional(&function, args);
        if !SETS.contains(&function.as_str()) {
            return ControlFlow::Continue(());
        }
        let Some(args) = (args.iter())
            .map(|arg| match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e.clone()),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()
        else {
            return ControlFlow::Continue(());
        };
        let mut alias = alias.take().unwrap_or_else(|| TableAlias {
            explicit: false,
            name: Ident::new(&function),
            columns: Vec::new(),
            at: None,
        });
        if alias.columns.is_empty() {
            let column = |name: Ident| TableAliasColumnDef {
                name,
                data_type: None,
            };
            alias.columns = match set_columns(&function) {
                [] => vec![column(alias.name.clone())],
                names => names.iter().map(|n| column(Ident::new(*n))).collect(),
            };
        }
        *factor = TableFactor::UNNEST {
            alias: Some(alias),
            array_exprs: vec![call(&function, args, Vec::new())],
            with_offset: false,
            with_offset_alias: None,
            with_ordinality: *with_ordinality,
        };
        ControlFlow::Continue(())
    }

    /// generate_series in a select list returns its values a row each, as Postgres's ProjectSet
    /// does: the list series.rs makes of them, unnested, and marked again as numeric where they
    /// are; json_object_keys the list json.rs makes of the keys; json_array_elements its rows'
    /// one field; json_each its rows, records. After the columns are named, which the function
    /// names.
    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if let Expr::Function(f) = expr
            && let Some(ObjectNamePart::Identifier(name)) = f.name.0.last()
        {
            let name = normalized(name);
            if name != "generate_series" && !SETS.contains(&name.as_str()) {
                return ControlFlow::Continue(());
            }
            let list = std::mem::replace(
                expr,
                Expr::value(datafusion::sql::sqlparser::ast::Value::Null),
            );
            let unnest = call("unnest", vec![list], Vec::new());
            let field = match (name.as_str(), set_columns(&name)) {
                ("jsonb_path_query" | "jsonb_path_query_tz" | "regexp_matches", _) => Some("value"),
                (_, [value]) => Some(*value),
                _ => None,
            };
            *expr = match (name.as_str(), field) {
                ("generate_series", _) => call(crate::series::VALUE, vec![unnest], Vec::new()),
                (_, Some(field)) => {
                    let field =
                        Expr::value(datafusion::sql::sqlparser::ast::Value::SingleQuotedString(
                            field.to_owned(),
                        ));
                    call("get_field", vec![unnest, field], Vec::new())
                }
                _ => unnest,
            };
        }
        ControlFlow::Continue(())
    }
}

/// The set-returning functions that return a list of their rows: the json ones (json.rs), and
/// regexp_matches and regexp_split_to_table (pgregex.rs).
const SETS: [&str; 17] = [
    "json_object_keys",
    "jsonb_object_keys",
    "json_array_elements",
    "json_array_elements_text",
    "jsonb_array_elements",
    "jsonb_array_elements_text",
    "json_each",
    "json_each_text",
    "jsonb_each",
    "jsonb_each_text",
    "jsonb_path_query",
    "jsonb_path_query_tz",
    "regexp_matches",
    "regexp_split_to_table",
    "ts_token_type",
    "ts_parse",
    "ts_debug",
];

/// The columns of a function of SETS whose rows are structs: their fields (json.rs). None for one
/// whose one column the alias or the function names: json_object_keys's rows are text, as
/// regexp_split_to_table's are; jsonb_path_query's are structs of one field, `value`, which
/// keeps the jsonb mark, as regexp_matches's are of its text[] (a list of lists would be a
/// two-dimensional array).
fn set_columns(function: &str) -> &'static [&'static str] {
    match function {
        "json_object_keys"
        | "jsonb_object_keys"
        | "jsonb_path_query"
        | "jsonb_path_query_tz"
        | "regexp_matches"
        | "regexp_split_to_table" => &[],
        f if f.contains("_each") => &["key", "value"],
        "ts_token_type" => &["tokid", "alias", "description"],
        "ts_parse" => &["tokid", "token"],
        "ts_debug" => &[
            "alias",
            "description",
            "token",
            "dictionaries",
            "dictionary",
            "lexemes",
        ],
        _ => &["value"],
    }
}

/// The named arguments of make_interval and the jsonb_path functions in their places, and in
/// those before the last that none names the parameter's default (make_interval's 0s, the path
/// functions' `vars` `'{}'` and `silent` false): DataFusion takes named arguments only up to the
/// last without a gap. A name no parameter has is left for DataFusion to refuse.
fn positional(function: &str, args: &mut Vec<FunctionArg>) {
    let (parameters, defaults): (&[&str], &[&str]) = match function {
        "make_interval" => (&crate::datefns::INTERVAL_PARAMETERS, &["0"; 7]),
        f if f.starts_with("jsonb_path_") => (
            &["target", "path", "vars", "silent"],
            &["NULL", "NULL", "'{}'", "false"],
        ),
        _ => return,
    };
    if args.iter().all(|a| matches!(a, FunctionArg::Unnamed(_))) {
        return;
    }
    let mut slots: Vec<Option<FunctionArgExpr>> = vec![None; parameters.len()];
    for (i, arg) in args.iter().enumerate() {
        let (slot, value) = match arg {
            FunctionArg::Unnamed(value) => (Some(i), value),
            FunctionArg::Named { name, arg, .. } => {
                (parameters.iter().position(|p| *p == normalized(name)), arg)
            }
            FunctionArg::ExprNamed {
                name: Expr::Identifier(name),
                arg,
                ..
            } => (parameters.iter().position(|p| *p == normalized(name)), arg),
            FunctionArg::ExprNamed { arg, .. } => (None, arg),
        };
        match slot.and_then(|slot| slots.get_mut(slot)) {
            Some(free) if free.is_none() => *free = Some(value.clone()),
            _ => return,
        }
    }
    let Some(last) = slots.iter().rposition(Option::is_some) else {
        return;
    };
    let default = |i: usize| {
        let expr = Parser::new(&PostgreSqlDialect {})
            .try_with_sql(defaults[i])
            .and_then(|mut p| p.parse_expr())
            .expect("a parameter's default parses");
        FunctionArgExpr::Expr(expr)
    };
    *args = (slots.into_iter().take(last + 1).enumerate())
        .map(|(i, slot)| FunctionArg::Unnamed(slot.unwrap_or_else(|| default(i))))
        .collect();
}

/// Nested's whole_rows of `body`'s FROM items: the aliased json functions whose rows are structs,
/// with their columns: those the alias names, then the rest of the fields and the ordinality.
fn whole_rows(body: &SetExpr, out: &mut Vec<(String, Vec<String>)>) {
    match body {
        SetExpr::Select(select) => {
            let factors = (select.from.iter()).flat_map(|t| {
                std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation))
            });
            for factor in factors {
                let (TableFactor::Table {
                    name,
                    args: Some(_),
                    alias: Some(alias),
                    with_ordinality,
                    ..
                }
                | TableFactor::Function {
                    name,
                    alias: Some(alias),
                    with_ordinality,
                    ..
                }) = factor
                else {
                    continue;
                };
                let function = name
                    .0
                    .last()
                    .and_then(ObjectNamePart::as_ident)
                    .map(normalized);
                if let Some(function) = function.filter(|f| SETS.contains(&f.as_str()))
                    && let fields @ [_, ..] = set_columns(&function)
                {
                    let ordinality = with_ordinality.then_some("ordinality");
                    let defaults = fields.iter().copied().chain(ordinality);
                    let named = alias.columns.iter().map(|c| normalized(&c.name));
                    let columns = named
                        .chain(defaults.skip(alias.columns.len()).map(str::to_owned))
                        .collect();
                    out.push((normalized(&alias.name), columns));
                }
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            whole_rows(left, out);
            whole_rows(right, out);
        }
        SetExpr::Query(query) => whole_rows(&query.body, out),
        _ => {}
    }
}

fn name_set(body: &mut SetExpr, own: bool) {
    match body {
        SetExpr::Select(select) => name_select(select, own),
        SetExpr::SetOperation { left, right, .. } => {
            name_set(left, own);
            name_set(right, own);
        }
        SetExpr::Query(query) => name_set(&mut query.body, own),
        _ => {}
    }
}

/// pg_partition_ancestors in a SELECT list, as psql's `\d` calls it (`confrelid IN (SELECT
/// pg_partition_ancestors(…) UNION ALL VALUES (…::regclass))`): no strata relation is a partition,
/// whose ancestors Postgres lists, so the set it returns is empty, which leaves the SELECT no row.
/// The item becomes a NULL regclass and the SELECT's WHERE false. A SELECT that groups is left as
/// it is: WHERE false would still give it rows of its aggregates.
fn no_ancestors(body: &mut SetExpr) {
    match body {
        SetExpr::Select(select) => {
            if !matches!(&select.group_by, GroupByExpr::Expressions(e, _) if e.is_empty())
                || select.having.is_some()
            {
                return;
            }
            let mut found = false;
            for item in &mut select.projection {
                let (SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. }) = item
                else {
                    continue;
                };
                let Expr::Function(f) = expr else {
                    continue;
                };
                if f.name
                    .0
                    .last()
                    .and_then(ObjectNamePart::as_ident)
                    .map(normalized)
                    .as_deref()
                    != Some("pg_partition_ancestors")
                {
                    continue;
                }
                let Ok(null) = Parser::new(&PostgreSqlDialect {})
                    .try_with_sql("CAST(NULL AS regclass)")
                    .and_then(|mut p| p.parse_expr())
                else {
                    continue;
                };
                *item = match std::mem::replace(item, SelectItem::Wildcard(Default::default())) {
                    SelectItem::ExprWithAlias { alias, .. } => {
                        SelectItem::ExprWithAlias { expr: null, alias }
                    }
                    _ => SelectItem::ExprWithAlias {
                        expr: null,
                        alias: Ident::new("pg_partition_ancestors"),
                    },
                };
                found = true;
            }
            if found {
                select.selection = Some(Expr::value(
                    datafusion::sql::sqlparser::ast::Value::Boolean(false),
                ));
            }
        }
        SetExpr::SetOperation { left, right, .. } => {
            no_ancestors(left);
            no_ancestors(right);
        }
        _ => {}
    }
}

fn call(name: &str, args: Vec<Expr>, clauses: Vec<FunctionArgumentClause>) -> Expr {
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new(name)]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: args
                .into_iter()
                .map(|a| FunctionArg::Unnamed(FunctionArgExpr::Expr(a)))
                .collect(),
            clauses,
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

/// The array and the column of `unnest(array) alias`, alone in a FROM.
fn unnested(factor: &TableFactor) -> Option<(Expr, Ident)> {
    let (array, alias) = match factor {
        TableFactor::UNNEST {
            alias,
            array_exprs,
            with_offset: false,
            with_ordinality: false,
            ..
        } => match array_exprs.as_slice() {
            [array] => (array.clone(), alias),
            _ => return None,
        },
        TableFactor::Table {
            name,
            args: Some(args),
            alias,
            with_ordinality: false,
            ..
        } if name
            .0
            .last()
            .and_then(ObjectNamePart::as_ident)
            .map(normalized)
            .as_deref()
            == Some("unnest") =>
        {
            match args.args.as_slice() {
                [FunctionArg::Unnamed(FunctionArgExpr::Expr(array))] => (array.clone(), alias),
                _ => return None,
            }
        }
        _ => return None,
    };
    // As Postgres names a function's one column: its alias's column, or the alias, or the
    // function.
    let column = match alias {
        Some(alias) => match alias.columns.as_slice() {
            [] => alias.name.clone(),
            [column] => column.name.clone(),
            _ => return None,
        },
        None => Ident::new("unnest"),
    };
    Some((array, column))
}

/// `array(SELECT …)`, Postgres's array of a subquery's rows, which DataFusion lacks: over the
/// elements of one array (`SELECT x * 10 FROM unnest(a) x WHERE x > 1`, which reads the outer row,
/// as psql's `\d+` does) DataFusion's array_filter and array_transform, in the elements' order,
/// which a join of the outer rows to the elements would not keep; otherwise the subquery's rows aggregated as a derived table (derived_array),
/// which takes its aggregates, windows, LIMIT, DISTINCT and set operations as they are. Postgres
/// gives no rows an empty array, array_agg NULL: hence the coalesce. None: a `*`, of columns only
/// the plan knows, left to fail; a subquery of more columns refused, as Postgres refuses it
/// (42601).
fn array_of(query: &Query) -> Result<Option<Expr>, Refusal> {
    let mut body = query.body.clone();
    let Some(first) = first_select(&mut body) else {
        return Ok(None);
    };
    let item = match first.projection.as_slice() {
        [item @ (SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. })] => item.clone(),
        [_] => return Ok(None),
        _ => {
            return Err(Refusal::new(
                "42601",
                "subquery must return only one column",
            ));
        }
    };
    let empty = call("make_array", vec![], vec![]);
    let (SelectItem::UnnamedExpr(value) | SelectItem::ExprWithAlias { expr: value, .. }) = &item
    else {
        unreachable!("matched above")
    };
    // A call may be an aggregate's or a window's, of the rows, which no element's lambda takes.
    let calls = |e: &Expr| {
        visit_expressions(e, |e| match e {
            Expr::Function(_) => ControlFlow::Break(()),
            _ => ControlFlow::Continue(()),
        })
        .is_break()
    };
    if let SetExpr::Select(select) = query.body.as_ref()
        && query.with.is_none()
        && query.order_by.is_none()
        && query.limit_clause.is_none()
        && query.fetch.is_none()
        && matches!(&select.group_by, GroupByExpr::Expressions(e, _) if e.is_empty())
        && select.distinct.is_none()
        && select.having.is_none()
        && let [from] = select.from.as_slice()
        && from.joins.is_empty()
        && let Some((array, column)) = unnested(&from.relation)
        && !calls(value)
    {
        let lambda = |body: &Expr| {
            Expr::Lambda(LambdaFunction {
                params: OneOrManyWithParens::One(LambdaFunctionParameter {
                    name: column.clone(),
                    data_type: None,
                }),
                body: Box::new(body.clone()),
                syntax: LambdaSyntax::Arrow,
            })
        };
        let mut elements = array;
        if let Some(condition) = &select.selection {
            elements = call("array_filter", vec![elements, lambda(condition)], vec![]);
        }
        if !matches!(value, Expr::Identifier(id) if normalized(id) == normalized(&column)) {
            elements = call("array_transform", vec![elements, lambda(value)], vec![]);
        }
        return Ok(Some(call("coalesce", vec![elements, empty], vec![])));
    }
    Ok(derived_array(query, &item, empty))
}

/// The derived table array_of aggregates `query` as, `query`'s one column `item`: `(SELECT
/// array_agg(s.v ORDER BY …) FROM (query) AS s(v, k1, …))`. DataFusion keeps a derived table's
/// order only under a LIMIT, so the aggregate orders by `query`'s ORDER BY itself: a key that is
/// the column (`1`, its name, its expression) by `v`, one of a plain SELECT's rows by a column
/// added for it (`k1`), as Postgres's own sort of them would. Where a key is neither (a DISTINCT's
/// or set operation's) the aggregate is unordered, `query` left to refuse it as it refuses it
/// alone.
fn derived_array(query: &Query, item: &SelectItem, empty: Expr) -> Option<Expr> {
    const ALIAS: &str = "strata\u{1}array";
    let column = |name: &str| Expr::CompoundIdentifier(vec![Ident::new(ALIAS), Ident::new(name)]);
    let mut inner = query.clone();
    let (mut keys, mut extra) = (Vec::new(), Vec::new());
    // Whether the aggregate takes every key.
    let mut ordered = true;
    if let Some(order_by) = &query.order_by {
        let OrderByKind::Expressions(exprs) = &order_by.kind else {
            return None;
        };
        let plain = matches!(query.body.as_ref(), SetExpr::Select(s) if s.distinct.is_none());
        for key in exprs {
            let expr = if is_item(&key.expr, item) {
                column("v")
            } else if plain {
                extra.push(SelectItem::UnnamedExpr(key.expr.clone()));
                column(&format!("k{}", extra.len()))
            } else {
                keys.clear();
                ordered = false;
                break;
            };
            keys.push(OrderByExpr {
                expr,
                ..key.clone()
            });
        }
    }
    // The rows' own sort is then of no use without a LIMIT, and DataFusion refuses a DISTINCT's of
    // the column's expression (`ORDER BY x % 3`) that Postgres takes.
    if ordered && query.limit_clause.is_none() && query.fetch.is_none() {
        inner.order_by = None;
    }
    let names: Vec<String> = std::iter::once("v".to_owned())
        .chain((1..=extra.len()).map(|k| format!("k{k}")))
        .collect();
    if let SetExpr::Select(select) = inner.body.as_mut() {
        select.projection.extend(extra);
    }
    let mut outer = Parser::new(&PostgreSqlDialect {})
        .try_with_sql("SELECT 1 FROM (SELECT 1) AS a")
        .and_then(|mut p| p.parse_query())
        .ok()?;
    let SetExpr::Select(select) = outer.body.as_mut() else {
        return None;
    };
    let order = match keys.is_empty() {
        true => vec![],
        false => vec![FunctionArgumentClause::OrderBy(keys)],
    };
    select.projection = vec![SelectItem::UnnamedExpr(call(
        "array_agg",
        vec![column("v")],
        order,
    ))];
    let TableFactor::Derived {
        subquery, alias, ..
    } = &mut select.from.first_mut()?.relation
    else {
        return None;
    };
    **subquery = inner;
    let alias = alias.as_mut()?;
    alias.name = Ident::new(ALIAS);
    alias.columns = (names.iter())
        .map(|name| TableAliasColumnDef {
            name: Ident::new(name),
            data_type: None,
        })
        .collect();
    Some(call("coalesce", vec![Expr::Subquery(outer), empty], vec![]))
}

/// Whether the ORDER BY key `key` is the query's one column `item`: its position, its name, or its
/// expression.
fn is_item(key: &Expr, item: &SelectItem) -> bool {
    let (expr, alias) = match item {
        SelectItem::UnnamedExpr(expr) => (expr, None),
        SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias)),
        _ => return false,
    };
    let named = |id: &Ident| match (alias, expr) {
        (Some(alias), _) => normalized(alias) == normalized(id),
        (None, Expr::Identifier(column)) => normalized(column) == normalized(id),
        (None, Expr::CompoundIdentifier(parts)) => parts
            .last()
            .is_some_and(|c| normalized(c) == normalized(id)),
        _ => false,
    };
    match key {
        Expr::Value(v) if v.value.to_string() == "1" => true,
        Expr::Identifier(id) if named(id) => true,
        key => key.to_string() == expr.to_string(),
    }
}

/// The SELECT that names a set operation's columns: its first.
fn first_select(mut body: &mut SetExpr) -> Option<&mut Select> {
    loop {
        match body {
            SetExpr::Select(select) => return Some(select),
            SetExpr::SetOperation { left, .. } => body = left,
            SetExpr::Query(query) => body = &mut query.body,
            _ => return None,
        }
    }
}

fn normalized(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_lowercase(),
    }
}

fn name_select(select: &mut Select, own: bool) {
    let names: Vec<Option<String>> = select
        .projection
        .iter()
        .map(|item| match item {
            SelectItem::UnnamedExpr(e) => Some(name(e)),
            SelectItem::ExprWithAlias { alias, .. } => Some(normalized(alias)),
            _ => None,
        })
        .collect();
    let mut count: HashMap<&str, usize> = HashMap::new();
    for name in names.iter().flatten() {
        *count.entry(name).or_default() += 1;
    }
    let marked = |i: usize, name: &str| Ident::with_quote('"', format!("{name}{MARK}{i}"));
    for (i, item) in select.projection.iter_mut().enumerate() {
        let Some(name) = &names[i] else {
            continue;
        };
        let duplicate = count[name.as_str()] > 1;
        // A column a nested query reads as it is already has its name: `(SELECT a FROM t)`.
        let read = matches!(
            item,
            SelectItem::UnnamedExpr(Expr::Identifier(_) | Expr::CompoundIdentifier(_))
        );
        if !own && !duplicate && read {
            continue;
        }
        *item = match std::mem::replace(item, SelectItem::Wildcard(Default::default())) {
            SelectItem::UnnamedExpr(expr) => SelectItem::ExprWithAlias {
                alias: match own || duplicate {
                    true => marked(i, name),
                    false => Ident::with_quote('"', name),
                },
                expr,
            },
            SelectItem::ExprWithAlias { expr, alias } if duplicate => SelectItem::ExprWithAlias {
                expr,
                alias: marked(i, &normalized(&alias)),
            },
            item => item,
        };
    }
}

/// ORDER BY `name` of an output column whose alias this module made: the alias. Postgres reads a
/// bare name as an output column's before an input column's, and a name in an expression as an
/// input column's only (`SELECT b::text AS b ... ORDER BY b + 0`): an alias such a name is
/// marked too. In a set operation the names are the first SELECT's. A name of two output columns
/// of different expressions is refused (42702), as Postgres's findTargetlistEntrySQL92.
fn order_by_outputs(query: &mut Query) -> Result<(), Refusal> {
    let Query { body, order_by, .. } = query;
    let Some(OrderByKind::Expressions(exprs)) = order_by.as_mut().map(|o| &mut o.kind) else {
        return Ok(());
    };
    let mut read = HashSet::new();
    for e in exprs
        .iter()
        .filter(|e| !matches!(e.expr, Expr::Identifier(_)))
    {
        let _ = visit_expressions(&e.expr, |e| {
            if let Expr::Identifier(id) = e {
                read.insert(normalized(id));
            }
            ControlFlow::<()>::Continue(())
        });
    }
    let Some(select) = first_select(body) else {
        return Ok(());
    };
    let mut outputs: HashMap<String, Vec<(Ident, &Expr)>> = HashMap::new();
    for (i, item) in select.projection.iter_mut().enumerate() {
        let SelectItem::ExprWithAlias { alias, expr } = item else {
            continue;
        };
        if !marked(&alias.value) && read.contains(&normalized(alias)) {
            *alias = Ident::with_quote('"', format!("{}{MARK}{i}", normalized(alias)));
        }
        if marked(&alias.value) {
            (outputs.entry(display(&alias.value).to_owned()).or_default())
                .push((alias.clone(), expr));
        }
    }
    for e in exprs {
        let Expr::Identifier(id) = &e.expr else {
            continue;
        };
        match outputs.get(&normalized(id)).map(Vec::as_slice) {
            Some([(alias, _)]) => e.expr = Expr::Identifier(alias.clone()),
            // Two columns of one name and of one expression are one (`SELECT t AS a, (t) AS a
            // ... ORDER BY a`), read as the first.
            Some([(alias, first), rest @ ..])
                if rest
                    .iter()
                    .all(|(_, other)| without_parentheses(first) == without_parentheses(other)) =>
            {
                e.expr = Expr::Identifier(alias.clone())
            }
            // Of two, Postgres refuses the name. Columns of one name may be one too (`qa.a, a`),
            // which only the plan tells: left to it.
            Some([(_, first), rest @ ..]) if rest.iter().any(|(_, other)| !alike(first, other)) => {
                let at = (id.span.start.line, id.span.start.column);
                return Err(Refusal::new(
                    "42702",
                    format!("ORDER BY \"{}\" is ambiguous", normalized(id)),
                )
                .at(at, Point::At));
            }
            _ => {}
        }
    }
    Ok(())
}

/// `e` without its parentheses, which Postgres's parse tree does not keep: `(t)` and `t` are one
/// expression to its equal().
fn without_parentheses(e: &Expr) -> Expr {
    let mut e = e.clone();
    let _ = visit_expressions_mut(&mut e, |e| {
        while let Expr::Nested(inner) = e {
            *e = inner.as_ref().clone();
        }
        ControlFlow::<()>::Continue(())
    });
    e
}

/// Whether `a` and `b` are one expression, or columns of one name.
fn alike(a: &Expr, b: &Expr) -> bool {
    let column = |e: &Expr| match e {
        Expr::Identifier(id) => Some(normalized(id)),
        Expr::CompoundIdentifier(parts) => parts.last().map(normalized),
        _ => None,
    };
    a == b || column(a).is_some_and(|name| column(b) == Some(name))
}

/// FigureColname: the column's name, `?column?` when it has none.
fn name(e: &Expr) -> String {
    figure(e)
        .map(|(name, _)| name)
        .unwrap_or_else(|| "?column?".to_owned())
}

/// A name and its strength: 2 for a column's or a function's, which a cast keeps; 1 for CASE's
/// without such an ELSE, which a cast's type name replaces.
fn figure(e: &Expr) -> Option<(String, u8)> {
    let strong = |name: &str| Some((name.to_owned(), 2));
    match e {
        Expr::Identifier(id) => Some((normalized(id), 2)),
        Expr::CompoundIdentifier(parts) => parts.last().map(|id| (normalized(id), 2)),
        Expr::CompoundFieldAccess { root, access_chain } => {
            let field = access_chain.iter().rev().find_map(|a| match a {
                AccessExpr::Dot(Expr::Identifier(id)) => Some(normalized(id)),
                _ => None,
            });
            match field {
                Some(field) => Some((field, 2)),
                None => figure(root),
            }
        }
        Expr::Function(f) => match f.name.0.last() {
            // IS DOCUMENT's (vendor's parser), an operator's: `?column?`.
            Some(ObjectNamePart::Identifier(id)) if id.value == "strata_is_document" => None,
            Some(ObjectNamePart::Identifier(id)) => Some((normalized(id), 2)),
            _ => None,
        },
        Expr::Cast {
            kind,
            expr,
            data_type,
            ..
        } => match figure(expr) {
            Some((name, 2)) => Some((name, 2)),
            // TRY_CAST is not Postgres's; its name is DataFusion's function's.
            _ if *kind == CastKind::TryCast => None,
            _ => Some((type_name(data_type), 1)),
        },
        Expr::TypedString(TypedString { data_type, .. }) => Some((type_name(data_type), 1)),
        Expr::Interval(_) => Some(("interval".to_owned(), 1)),
        // The ELSE result's name where it is a column's or a function's, as Postgres's.
        Expr::Case { else_result, .. } => match else_result.as_deref().and_then(figure) {
            Some((name, 2)) => Some((name, 2)),
            _ => Some(("case".to_owned(), 1)),
        },
        Expr::Nested(e) | Expr::Collate { expr: e, .. } => figure(e),
        // NOT EXISTS is an operator's: `?column?`.
        Expr::Exists { negated: false, .. } => strong("exists"),
        Expr::Array(_) => strong("array"),
        Expr::Tuple(_) => strong("row"),
        Expr::Subquery(q) => {
            let mut body = &q.body;
            let select = loop {
                match body.as_ref() {
                    SetExpr::Select(select) => break select,
                    SetExpr::SetOperation { left, .. } => body = left,
                    SetExpr::Query(query) => body = &query.body,
                    _ => return None,
                }
            };
            match select.projection.first()? {
                SelectItem::UnnamedExpr(e) => Some((name(e), 2)),
                SelectItem::ExprWithAlias { alias, .. } => {
                    Some((display(&normalized(alias)).to_owned(), 2))
                }
                _ => None,
            }
        }
        Expr::Extract { .. } => strong("extract"),
        Expr::Substring {
            shorthand: true, ..
        } => strong("substr"),
        Expr::Substring { .. } => strong("substring"),
        Expr::Position { .. } => strong("position"),
        Expr::Overlay { .. } => strong("overlay"),
        Expr::Ceil { .. } => strong("ceil"),
        Expr::Floor { .. } => strong("floor"),
        Expr::AtTimeZone { .. } => strong("timezone"),
        Expr::BinaryOp {
            op: BinaryOperator::Overlaps,
            ..
        } => strong("overlaps"),
        Expr::Trim { trim_where, .. } => strong(match trim_where {
            Some(TrimWhereField::Leading) => "ltrim",
            Some(TrimWhereField::Trailing) => "rtrim",
            _ => "btrim",
        }),
        _ => None,
    }
}

/// The name Postgres gives a type written in a cast: its own, `int4` for `int` and `integer`.
fn type_name(ty: &DataType) -> String {
    match ty {
        DataType::Int(_) | DataType::Integer(_) | DataType::Int4(_) => "int4".to_owned(),
        DataType::SmallInt(_) | DataType::Int2(_) => "int2".to_owned(),
        DataType::BigInt(_) | DataType::Int8(_) => "int8".to_owned(),
        DataType::Real | DataType::Float4 => "float4".to_owned(),
        DataType::Float(ExactNumberInfo::Precision(p)) if *p <= 24 => "float4".to_owned(),
        DataType::Double(_) | DataType::DoublePrecision | DataType::Float8 | DataType::Float(_) => {
            "float8".to_owned()
        }
        DataType::Bool | DataType::Boolean => "bool".to_owned(),
        DataType::Varchar(_) | DataType::CharacterVarying(_) => "varchar".to_owned(),
        DataType::Char(_) | DataType::Character(_) => "bpchar".to_owned(),
        DataType::Numeric(_) | DataType::Decimal(_) | DataType::Dec(_) => "numeric".to_owned(),
        DataType::Timestamp(_, tz) => match tz {
            TimezoneInfo::Tz | TimezoneInfo::WithTimeZone => "timestamptz",
            _ => "timestamp",
        }
        .to_owned(),
        DataType::Time(_, tz) => match tz {
            TimezoneInfo::Tz | TimezoneInfo::WithTimeZone => "timetz",
            _ => "time",
        }
        .to_owned(),
        // Its fields are the modifier's: `interval minute` is named interval.
        DataType::Interval { .. } => "interval".to_owned(),
        DataType::Array(inner) => match inner {
            ArrayElemTypeDef::AngleBracket(t)
            | ArrayElemTypeDef::SquareBracket(t, _)
            | ArrayElemTypeDef::Parenthesis(t) => type_name(t),
            ArrayElemTypeDef::None => "anyarray".to_owned(),
        },
        DataType::Custom(name, _) => match name.0.last() {
            Some(ObjectNamePart::Identifier(id)) => normalized(id),
            _ => name.to_string().to_lowercase(),
        },
        ty => {
            let text = ty.to_string().to_lowercase();
            text.split('(').next().unwrap_or(&text).trim().to_owned()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    fn named(sql: &str) -> Vec<String> {
        let mut statement = Parser::parse_sql(&PostgreSqlDialect {}, sql)
            .unwrap()
            .remove(0);
        name_columns(&mut statement).unwrap();
        let Statement::Query(query) = statement else {
            panic!("not a query")
        };
        let SetExpr::Select(select) = *query.body else {
            panic!("not a select")
        };
        select
            .projection
            .iter()
            .map(|item| match item {
                SelectItem::ExprWithAlias { alias, .. } => display(&alias.value).to_owned(),
                other => other.to_string(),
            })
            .collect()
    }

    /// Postgres 17's names for the same columns.
    #[test]
    fn columns_are_named_as_postgres_names_them() {
        assert_eq!(
            named(
                "SELECT count(*), sum(a), 1, 'x', a + 1, version(), CASE WHEN a > 1 THEN 1 END, \
                 a::text, '1'::int, 1::integer, coalesce(a, 0), ARRAY[1], (SELECT 1), \
                 (SELECT max(b) FROM t), EXISTS (SELECT 1), t.a, \"Q\", Q, CASE WHEN true \
                 THEN 1 END::text, now()::date, DATE '2020-01-01', 1.5::float, 1::real, \
                 x::numeric(5,2), (1, 2), a IS NULL, substring('a' FROM 1), substr('a', 1), \
                 trim(' a'), \
                 trim(leading 'a' FROM 'b'), extract(year FROM now()), ia[1], a AS b, \
                 b::varchar(3), 1::double precision, 1::timestamptz FROM t"
            ),
            [
                "count",
                "sum",
                "?column?",
                "?column?",
                "?column?",
                "version",
                "case",
                "a",
                "int4",
                "int4",
                "coalesce",
                "array",
                "?column?",
                "max",
                "exists",
                "a",
                "Q",
                "q",
                "text",
                "now",
                "date",
                "float8",
                "float4",
                "x",
                "row",
                "?column?",
                "substring",
                "substr",
                "btrim",
                "ltrim",
                "extract",
                "ia",
                "b",
                "b",
                "float8",
                "timestamptz",
            ]
        );
    }

    #[test]
    fn own_columns_are_marked_and_order_by_reads_them() {
        let mut statement = Parser::parse_sql(
            &PostgreSqlDialect {},
            "SELECT count(*), a AS x, b AS x, c, d AS e, c FROM t \
             ORDER BY count, c, count + 0, e + 0",
        )
        .unwrap()
        .remove(0);
        name_columns(&mut statement).unwrap();
        assert_eq!(
            statement.to_string().replace(MARK, "^"),
            "SELECT count(*) AS \"count^0\", a AS \"x^1\", b AS \"x^2\", c AS \"c^3\", \
             d AS \"e^4\", c AS \"c^5\" FROM t ORDER BY \"count^0\", \"c^3\", count + 0, e + 0"
        );
        // Two columns of one name and of two expressions: Postgres refuses the name.
        let mut statement = Parser::parse_sql(
            &PostgreSqlDialect {},
            "SELECT a AS x, b AS x FROM t ORDER BY x",
        )
        .unwrap()
        .remove(0);
        let refusal = name_columns(&mut statement).unwrap_err();
        assert_eq!(refusal.code, "42702");
        // Nested: plain names, marked when two are one.
        let mut statement = Parser::parse_sql(
            &PostgreSqlDialect {},
            "INSERT INTO u SELECT a, a, count(*) FROM (SELECT b::text, 1 FROM t) s",
        )
        .unwrap()
        .remove(0);
        name_columns(&mut statement).unwrap();
        assert_eq!(
            statement.to_string().replace(MARK, "^"),
            "INSERT INTO u SELECT a AS \"a^0\", a AS \"a^1\", count(*) AS \"count\" FROM \
             (SELECT b::TEXT AS \"b\", 1 AS \"?column?\" FROM t) s"
        );
    }
}
