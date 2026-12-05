//! Postgres's automatically updatable views (D63). An INSERT, UPDATE or DELETE on a view that reads
//! one table or view, without WITH, DISTINCT, GROUP BY, HAVING, LIMIT, OFFSET, a set operation, an
//! aggregate or a window function, runs as the same statement on what the view reads: its columns
//! are those of its own that are plain column references, its WHERE is added to the statement's,
//! and the statement's references to the view's columns become the view's expressions for them.
//!
//! Only the statement's own expressions are rewritten, not those of its subqueries: a subquery's
//! `id` may be a column of the subquery's table, and rewriting it as the view's would change what
//! the statement does without a word. A subquery that names a view column fails instead.

use std::collections::HashMap;
use std::ops::ControlFlow;

use anyhow::{Result, bail, ensure};
use datafusion::sql::sqlparser::ast::{
    AssignmentTarget, BinaryOperator, Expr, FromTable, GroupByExpr, Ident, ObjectName,
    ObjectNamePart, Query, SelectItem, SetExpr, Statement, TableAlias, TableFactor, TableObject,
    VisitMut, VisitorMut,
};

use crate::ddl::column_name;
use crate::server::Refusal;

/// The table or view an INSERT, UPDATE or DELETE writes to.
pub fn target(statement: &Statement) -> Option<ObjectName> {
    match statement {
        Statement::Insert(insert) => match &insert.table {
            TableObject::TableName(name) => Some(name.clone()),
            _ => None,
        },
        Statement::Update(update) => match &update.table.relation {
            TableFactor::Table { name, .. } => Some(name.clone()),
            _ => None,
        },
        Statement::Delete(delete) => match &delete.from {
            FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from) => {
                match from.first().map(|f| &f.relation) {
                    Some(TableFactor::Table { name, .. }) => Some(name.clone()),
                    _ => None,
                }
            }
        },
        _ => None,
    }
}

/// A view that may be updatable: what it reads and how its columns read it.
pub struct View {
    name: String,
    /// The table or view it reads, and the alias its query gives it.
    base: ObjectName,
    alias: Option<TableAlias>,
    /// The view's column names, and its query's select list.
    names: Vec<String>,
    projection: Vec<SelectItem>,
    /// Each column's name and expression, as the view's query writes it (`expand`).
    columns: Vec<(String, Expr)>,
    selection: Option<Expr>,
    /// Postgres's DETAIL when the view is not updatable.
    not_updatable: Option<&'static str>,
}

impl View {
    /// View `name`, with `columns`, defined by `query`.
    pub fn parse(name: &str, columns: &[String], query: &str) -> Result<Self> {
        let mut statements = crate::ddl::parse(query)?;
        let Some(Statement::Query(query)) = statements.pop() else {
            bail!("view {name}: its query is not a query");
        };
        let mut view = Self {
            name: name.to_owned(),
            base: ObjectName(Vec::new()),
            alias: None,
            columns: Vec::new(),
            names: columns.to_vec(),
            projection: Vec::new(),
            selection: None,
            not_updatable: None,
        };
        let select = match query.body.as_ref() {
            SetExpr::Select(select) => Some(select),
            _ => None,
        };
        view.not_updatable = if query.with.is_some() {
            Some("Views containing WITH are not automatically updatable.")
        } else if query.limit_clause.is_some() || query.fetch.is_some() {
            Some("Views containing LIMIT or OFFSET are not automatically updatable.")
        } else if select.is_none() {
            Some("Views containing UNION, INTERSECT, or EXCEPT are not automatically updatable.")
        } else {
            None
        };
        let Some(select) = select else {
            return Ok(view);
        };
        let single = match select.from.as_slice() {
            [from] if from.joins.is_empty() => match &from.relation {
                TableFactor::Table {
                    name,
                    alias,
                    args: None,
                    ..
                } => Some((name.clone(), alias.clone())),
                _ => None,
            },
            _ => None,
        };
        let grouped = !matches!(&select.group_by, GroupByExpr::Expressions(e, _) if e.is_empty());
        view.not_updatable = view.not_updatable.or(if select.distinct.is_some() {
            Some("Views containing DISTINCT are not automatically updatable.")
        } else if grouped {
            Some("Views containing GROUP BY are not automatically updatable.")
        } else if select.having.is_some() {
            Some("Views containing HAVING are not automatically updatable.")
        } else if single.is_none() {
            Some(
                "Views that do not select from a single table or view are not automatically \
                 updatable.",
            )
        } else if select.projection.iter().any(|i| calls(i, &AGGREGATES)) {
            Some("Views that return aggregate functions are not automatically updatable.")
        } else if select.projection.iter().any(is_windowed) {
            Some("Views that return window functions are not automatically updatable.")
        } else {
            None
        });
        let Some((base, alias)) = single else {
            return Ok(view);
        };
        view.base = base;
        view.alias = alias;
        view.selection = select.selection.clone();
        view.projection = select.projection.clone();
        if !view.wildcard() {
            view.expand(&[]);
        }
        Ok(view)
    }

    fn wildcard(&self) -> bool {
        self.projection.iter().any(|i| {
            matches!(
                i,
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
            )
        })
    }

    /// What the statement goes to, if the view is updatable, and whether `expand` needs that
    /// relation's columns for a `*`.
    pub fn base(&self) -> Option<(&ObjectName, bool)> {
        (self.not_updatable.is_none()).then_some((&self.base, self.wildcard()))
    }

    /// The view's columns as expressions over its base, `*` standing for `base_columns`.
    pub fn expand(&mut self, base_columns: &[String]) {
        let mut exprs = Vec::new();
        for item in &self.projection {
            match item {
                SelectItem::UnnamedExpr(expr)
                | SelectItem::ExprWithAlias { expr, .. }
                | SelectItem::ExprWithAliases { expr, .. } => {
                    exprs.push(expr.clone());
                }
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => exprs.extend(
                    base_columns
                        .iter()
                        .map(|c| Expr::Identifier(Ident::with_quote('"', c))),
                ),
            }
        }
        self.columns = self.names.iter().cloned().zip(exprs).collect();
    }

    /// The base's column the view's `column` plainly is.
    pub fn base_column(&self, column: &str) -> Option<String> {
        let (_, expr) = self.columns.iter().find(|(name, _)| name == column)?;
        match expr {
            Expr::Identifier(ident) => Some(crate::ddl::column_name(ident)),
            Expr::CompoundIdentifier(parts) => parts.last().map(crate::ddl::column_name),
            _ => None,
        }
    }

    /// `statement`, which writes to this view, as it writes to what the view reads.
    pub fn rewrite(&self, statement: Statement) -> Result<Statement> {
        let (verb, doing, command) = match &statement {
            Statement::Insert(_) => ("insert into", "inserting into", "INSERT"),
            Statement::Update(_) => ("update", "updating", "UPDATE"),
            _ => ("delete from", "deleting from", "DELETE"),
        };
        let refused = |detail: &str| {
            Refusal::new("55000", format!("cannot {verb} view \"{}\"", self.name))
                .detail(detail)
                .hint(format!(
                    "To enable {doing} the view, provide an INSTEAD OF {command} trigger or an \
                     unconditional ON {command} DO INSTEAD rule."
                ))
        };
        if let Some(detail) = self.not_updatable {
            bail!(refused(detail));
        }
        // A DELETE writes no column: Postgres refuses only an INSERT or UPDATE of a view that
        // has none it could write, whichever columns the statement names.
        let plain = |e: &Expr| match e {
            Expr::Identifier(_) => true,
            Expr::CompoundIdentifier(parts) => parts.len() == 2,
            _ => false,
        };
        if !matches!(statement, Statement::Delete(_)) && !self.columns.iter().any(|(_, e)| plain(e))
        {
            bail!(refused(
                "Views that have no updatable columns are not automatically updatable."
            ));
        }
        // The base column a view column writes, if it is a plain reference to one.
        let writes = |column: &str| -> Result<String> {
            let expr = self
                .columns
                .iter()
                .find(|(name, _)| name == column)
                .map(|(_, e)| e);
            match expr {
                Some(Expr::Identifier(ident)) => Ok(column_name(ident)),
                Some(Expr::CompoundIdentifier(parts)) if parts.len() == 2 => {
                    Ok(column_name(&parts[1]))
                }
                Some(_) => bail!(
                    Refusal::unsupported(format!(
                        "cannot {verb} column \"{column}\" of view \"{}\"",
                        self.name
                    ))
                    .detail(
                        "View columns that are not columns of their base relation are not \
                         updatable."
                    )
                ),
                None => bail!(Refusal::new(
                    "42703",
                    format!(
                        "column \"{column}\" of relation \"{}\" does not exist",
                        self.name
                    )
                )),
            }
        };
        let exprs: HashMap<String, Expr> = self.columns.iter().cloned().collect();
        let base_relation = |alias: &Option<TableAlias>| TableFactor::Table {
            name: self.base.clone(),
            alias: alias.clone(),
            args: None,
            with_hints: Vec::new(),
            version: None,
            with_ordinality: false,
            partitions: Vec::new(),
            json_path: None,
            sample: None,
            index_hints: Vec::new(),
        };
        Ok(match statement {
            Statement::Insert(mut insert) => {
                ensure!(
                    insert.on.is_none(),
                    Refusal::unsupported(format!(
                        "INSERT ... ON CONFLICT into view \"{}\" is not supported",
                        self.name
                    ))
                );
                let names = vec![self.name.clone()];
                let listed: Vec<String> = match insert.columns.is_empty() {
                    false => insert
                        .columns
                        .iter()
                        .map(|c| {
                            c.0.last()
                                .and_then(ObjectNamePart::as_ident)
                                .map(column_name)
                        })
                        .collect::<Option<_>>()
                        .ok_or_else(|| anyhow::anyhow!("a qualified column name"))?,
                    // Short rows fill the rest with DEFAULT, as for a table.
                    true => {
                        let n = match insert.source.as_ref().map(|s| s.body.as_ref()) {
                            Some(SetExpr::Values(values)) => values
                                .rows
                                .iter()
                                .map(|r| r.content.len())
                                .max()
                                .unwrap_or(0),
                            _ => self.columns.len(),
                        };
                        self.columns
                            .iter()
                            .take(n)
                            .map(|(c, _)| c.clone())
                            .collect()
                    }
                };
                insert.columns = listed
                    .iter()
                    .map(|c| Ok(ObjectName::from(vec![Ident::with_quote('"', writes(c)?)])))
                    .collect::<Result<_>>()?;
                insert.table = TableObject::TableName(self.base.clone());
                insert.table_alias = None;
                if let Some(returning) = &mut insert.returning {
                    // No alias on an INSERT's table: the view's expressions lose theirs.
                    let unqualified: HashMap<String, Expr> = exprs
                        .iter()
                        .map(|(k, e)| (k.clone(), unqualify(e.clone(), &self.alias)))
                        .collect();
                    *returning = self.returning(returning, &names, &unqualified);
                }
                Statement::Insert(insert)
            }
            Statement::Update(mut update) => {
                let TableFactor::Table { alias, .. } = &update.table.relation else {
                    unreachable!("target() found the view");
                };
                ensure!(
                    update.table.joins.is_empty(),
                    Refusal::unsupported("UPDATE of a join is not supported")
                );
                let names = names(&self.name, alias);
                for assignment in &mut update.assignments {
                    let columns = match &mut assignment.target {
                        AssignmentTarget::ColumnName(c) => vec![c],
                        AssignmentTarget::Tuple(cs) => cs.iter_mut().collect(),
                    };
                    for column in columns {
                        let name = column
                            .0
                            .last()
                            .and_then(ObjectNamePart::as_ident)
                            .map(column_name)
                            .unwrap_or_default();
                        *column = ObjectName::from(vec![Ident::with_quote('"', writes(&name)?)]);
                    }
                    substitute(&mut assignment.value, &names, &exprs);
                }
                update.selection = self.selection(update.selection.take(), &names, &exprs);
                update.table.relation = base_relation(&self.alias);
                if let Some(returning) = &mut update.returning {
                    *returning = self.returning(returning, &names, &exprs);
                }
                Statement::Update(update)
            }
            Statement::Delete(mut delete) => {
                let (FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from)) =
                    &mut delete.from;
                ensure!(
                    from.len() == 1 && from[0].joins.is_empty(),
                    Refusal::unsupported("DELETE from a join is not supported")
                );
                let TableFactor::Table { alias, .. } = &from[0].relation else {
                    unreachable!("target() found the view");
                };
                let names = names(&self.name, alias);
                from[0].relation = base_relation(&self.alias);
                delete.selection = self.selection(delete.selection.take(), &names, &exprs);
                if let Some(returning) = &mut delete.returning {
                    *returning = self.returning(returning, &names, &exprs);
                }
                Statement::Delete(delete)
            }
            other => other,
        })
    }

    /// The statement's WHERE in terms of the base, and the view's.
    fn selection(
        &self,
        selection: Option<Expr>,
        names: &[String],
        exprs: &HashMap<String, Expr>,
    ) -> Option<Expr> {
        let selection = selection.map(|mut e| {
            substitute(&mut e, names, exprs);
            e
        });
        match (selection, self.selection.clone()) {
            (Some(a), Some(b)) => Some(Expr::BinaryOp {
                left: Box::new(Expr::Nested(Box::new(a))),
                op: BinaryOperator::And,
                right: Box::new(Expr::Nested(Box::new(b))),
            }),
            (a, b) => a.or(b),
        }
    }

    /// RETURNING in terms of the base, its columns named as the view names them.
    fn returning(
        &self,
        items: &[SelectItem],
        names: &[String],
        exprs: &HashMap<String, Expr>,
    ) -> Vec<SelectItem> {
        let mut out = Vec::new();
        for item in items {
            match item {
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => {
                    for (name, _) in &self.columns {
                        out.push(SelectItem::ExprWithAlias {
                            expr: Expr::Nested(Box::new(exprs[name].clone())),
                            alias: Ident::with_quote('"', name),
                        });
                    }
                }
                SelectItem::UnnamedExpr(expr) => {
                    let named = column_of(expr, names);
                    let mut expr = expr.clone();
                    substitute(&mut expr, names, exprs);
                    out.push(match named {
                        Some(name) => SelectItem::ExprWithAlias {
                            expr,
                            alias: Ident::with_quote('"', name),
                        },
                        None => SelectItem::UnnamedExpr(expr),
                    });
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    let mut expr = expr.clone();
                    substitute(&mut expr, names, exprs);
                    out.push(SelectItem::ExprWithAlias {
                        expr,
                        alias: alias.clone(),
                    });
                }
                SelectItem::ExprWithAliases { expr, aliases } => {
                    let mut expr = expr.clone();
                    substitute(&mut expr, names, exprs);
                    out.push(SelectItem::ExprWithAliases {
                        expr,
                        aliases: aliases.clone(),
                    });
                }
            }
        }
        out
    }
}

/// How the statement names the view: by its name, or by the alias it gives it.
fn names(view: &str, alias: &Option<TableAlias>) -> Vec<String> {
    let mut names = vec![view.to_owned()];
    if let Some(alias) = alias {
        names = vec![column_name(&alias.name)];
    }
    names
}

/// The view column `expr` names, unqualified or qualified by one of `names`.
fn column_of(expr: &Expr, names: &[String]) -> Option<String> {
    match expr {
        Expr::Identifier(ident) => Some(column_name(ident)),
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => names
            .contains(&column_name(&parts[0]))
            .then(|| column_name(&parts[1])),
        _ => None,
    }
}

/// Replaces the references to view columns in `expr`, outside its subqueries, with the view's
/// expressions for them.
fn substitute(expr: &mut Expr, names: &[String], exprs: &HashMap<String, Expr>) {
    struct Substitute<'a> {
        depth: usize,
        names: &'a [String],
        exprs: &'a HashMap<String, Expr>,
    }
    impl VisitorMut for Substitute<'_> {
        type Break = ();

        fn pre_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
            self.depth += 1;
            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
            self.depth -= 1;
            ControlFlow::Continue(())
        }

        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if self.depth == 0
                && let Some(column) = column_of(expr, self.names)
                && let Some(replacement) = self.exprs.get(&column)
            {
                *expr = Expr::Nested(Box::new(replacement.clone()));
            }
            ControlFlow::Continue(())
        }
    }
    let _ = expr.visit(&mut Substitute {
        depth: 0,
        names,
        exprs,
    });
}

/// `expr` with its columns no longer qualified by the view's alias for its base.
fn unqualify(mut expr: Expr, alias: &Option<TableAlias>) -> Expr {
    let Some(alias) = alias else {
        return expr;
    };
    let alias = column_name(&alias.name);
    let _ = datafusion::sql::sqlparser::ast::visit_expressions_mut(&mut expr, |e| {
        if let Expr::CompoundIdentifier(parts) = e
            && parts.len() == 2
            && column_name(&parts[0]) == alias
        {
            *e = Expr::Identifier(parts[1].clone());
        }
        ControlFlow::<()>::Continue(())
    });
    expr
}

const AGGREGATES: [&str; 20] = [
    "count",
    "sum",
    "avg",
    "min",
    "max",
    "array_agg",
    "string_agg",
    "json_agg",
    "jsonb_agg",
    "json_object_agg",
    "jsonb_object_agg",
    "bool_and",
    "bool_or",
    "every",
    "stddev",
    "stddev_pop",
    "stddev_samp",
    "variance",
    "var_pop",
    "var_samp",
];

/// Whether `item` calls one of `functions`, outside an OVER window.
fn calls(item: &SelectItem, functions: &[&str]) -> bool {
    let mut found = false;
    let _ = datafusion::sql::sqlparser::ast::visit_expressions(item, |e| {
        if let Expr::Function(f) = e
            && f.over.is_none()
            && let Some(name) = f.name.0.last().and_then(ObjectNamePart::as_ident)
            && functions.contains(&column_name(name).as_str())
        {
            found = true;
        }
        ControlFlow::<()>::Continue(())
    });
    found
}

fn is_windowed(item: &SelectItem) -> bool {
    let mut found = false;
    let _ = datafusion::sql::sqlparser::ast::visit_expressions(item, |e| {
        if matches!(e, Expr::Function(f) if f.over.is_some()) {
            found = true;
        }
        ControlFlow::<()>::Continue(())
    });
    found
}
