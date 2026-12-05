//! The privileges a client's statement needs of the relations it names, checked before it runs, as
//! Postgres's ExecCheckPermissions checks a plan's range table (D81).
//!
//! Each relation the statement names needs SELECT; the table an INSERT, UPDATE or DELETE writes
//! needs that privilege, and SELECT too when the statement reads one of its columns (a WHERE that
//! names one, `SET a = a + 1`, RETURNING `*`, an ON CONFLICT target), which is why the walk binds
//! column names to the relations in scope. A view needs what the statement asks of it, of the
//! client; what the view reads needs SELECT of the view's owner, and an automatically updatable
//! view's base what the statement asks of the view. Superusers skip the walk.
//!
//! A privilege the relation's ACL lacks may be had of its columns, as ExecCheckOneRelPerms has it:
//! the walk records which columns each use reads (a whole row reads them all, and a use that reads
//! none needs any one), and which an INSERT gives and an UPDATE sets.
//!
//! The walk sees names as the statement writes them. A name no schema holds is left to the
//! planner, whose 42P01 comes first in Postgres too; a name the walk cannot tell from a relation
//! (a table function's, a CTE's) is not checked, and a column it cannot bind binds outward, where
//! it may make the target need SELECT: a mistake of the walk refuses, it never lets through.

use std::collections::{BTreeSet, HashMap};
use std::ops::ControlFlow;
use std::sync::Arc;

use anyhow::{Result, anyhow, bail};
use datafusion::catalog::view::ViewTable;
use datafusion::execution::session_state::SessionState;
use datafusion::sql::TableReference;
use datafusion::sql::planner::object_name_to_table_reference;
use datafusion::sql::sqlparser::ast::{
    AssignmentTarget, ConflictTarget, CopySource, Expr, FromTable, FunctionArg, FunctionArgExpr,
    FunctionArguments, Ident, JoinConstraint, JoinOperator, ObjectName, OnConflictAction, OnInsert,
    Query, SelectItem, SelectItemQualifiedWildcardKind, SetExpr, Spanned, Statement, TableFactor,
    TableObject, TableWithJoins, UpdateTableFromKind, Visit, Visitor,
};

use crate::State;
use crate::ddl::{Change, column_name};
use crate::privileges::{
    CREATE, Class, DELETE, INSERT, Object, PUBLIC_SCHEMA, SELECT, SYSTEM_COLUMNS, UPDATE, USAGE,
    column_id, object_mask,
};
use crate::roles::Auth;
use crate::server::Refusal;
use crate::table::DistributedTable;
use crate::txn::TxBlock;
use crate::types::ViewDef;

/// What a name the statement uses stands for.
#[derive(Clone)]
enum Found {
    Table {
        name: String,
        created: i64,
        columns: Vec<String>,
        /// Each column's attnum on the leaves, its key in strata_privileges.
        keys: Vec<i16>,
    },
    View {
        def: ViewDef,
        columns: Vec<String>,
    },
    /// pg_catalog's and information_schema's: readable by all, but pg_authid.
    System {
        name: String,
        columns: Vec<String>,
    },
    Missing,
}

impl Found {
    fn columns(&self) -> Option<&[String]> {
        match self {
            Found::Table { columns, .. }
            | Found::View { columns, .. }
            | Found::System { columns, .. } => Some(columns),
            Found::Missing => None,
        }
    }

    /// Its columns' keys in strata_privileges (privileges::column_id): a table's attnums, a
    /// view's places.
    fn keys(&self) -> Vec<i16> {
        match self {
            Found::Table { keys, .. } => keys.clone(),
            Found::View { columns, .. } => (1..=columns.len() as i16).collect(),
            Found::System { columns, .. } => (1..=columns.len() as i16).collect(),
            Found::Missing => Vec::new(),
        }
    }

    /// The key of its column `name`, a table's system column's too.
    fn key(&self, name: &str) -> Option<i16> {
        let place = self.columns()?.iter().position(|c| c == name);
        match (place, self) {
            (Some(place), _) => self.keys().get(place).copied(),
            (None, Found::Table { .. }) => (SYSTEM_COLUMNS.iter())
                .find(|(system, _)| *system == name)
                .map(|(_, attnum)| *attnum),
            (None, _) => None,
        }
    }
}

/// A relation the statement or a view names, and what it needs of it.
#[derive(Clone)]
struct Use {
    name: ObjectName,
    mask: u64,
    /// Named by the client's statement, not by a view: its schema's USAGE counts, and if no
    /// schema holds it the statement fails to plan.
    direct: bool,
    /// The table or view an INSERT, UPDATE or DELETE writes: a view passes `mask` to its base.
    target: bool,
    /// Surely a relation's name, which the planner fails on if no schema has it; not one a FROM
    /// the walk has no rule for names.
    strict: bool,
    /// The columns it reads (Postgres's selectedCols), by name; `whole`: a whole-row reference,
    /// which reads them all.
    selected: BTreeSet<String>,
    whole: bool,
    /// The columns an INSERT gives and an UPDATE sets (insertedCols, updatedCols).
    inserted: Vec<String>,
    updated: Vec<String>,
    /// ON CONFLICT ON CONSTRAINT's: its columns are read, as the arbiter's are.
    constraint: Option<String>,
}

/// A column reference bound to a use (`Walk::record`).
enum Read {
    /// The column at that place of the relation's (an alias's list renames them by place).
    Place(usize),
    /// A column by its own name, which a FROM's alias does not rename: a system column's.
    Name(String),
    /// Every column: `*`, `t.*`.
    All,
    /// The whole row: `t` as a value.
    Whole,
}

/// A relation in a FROM, as the expressions of its scope see it.
#[derive(Clone)]
struct Item {
    /// Its alias, else its name.
    name: String,
    /// None: not known to the walk (a table function's).
    columns: Option<Vec<String>>,
    target: bool,
    /// The use of the relation it is, whose columns it reads.
    at: Option<usize>,
}

/// What `check` checks a statement as: the uses, in the order Postgres's range table has them.
struct Walk<'a> {
    found: &'a HashMap<String, Found>,
    /// The CTEs each query level makes visible, innermost last, with their columns.
    ctes: Vec<Vec<(String, Option<Vec<String>>)>>,
    scopes: Vec<Vec<Item>>,
    uses: Vec<Use>,
    direct: bool,
    /// Whether an expression read a column of the target.
    read: bool,
    /// FOR UPDATE or FOR SHARE of the query level walked: of all its FROM's relations (empty), or of
    /// those named; they need UPDATE too, as Postgres's ACL_SELECT_FOR_UPDATE.
    lock: Option<Vec<String>>,
    /// The next query walked is locked whole: a locked FROM's subquery or view.
    pushed: bool,
}

/// The cache key of a name.
fn key(name: &ObjectName) -> String {
    name.to_string()
}

fn alias_name(alias: &Option<datafusion::sql::sqlparser::ast::TableAlias>) -> Option<String> {
    alias.as_ref().map(|a| column_name(&a.name))
}

fn alias_columns(
    alias: &Option<datafusion::sql::sqlparser::ast::TableAlias>,
) -> Option<Vec<String>> {
    let alias = alias.as_ref()?;
    (!alias.columns.is_empty())
        .then(|| alias.columns.iter().map(|c| column_name(&c.name)).collect())
}

fn last_name(name: &ObjectName) -> String {
    name.0
        .last()
        .and_then(|p| p.as_ident())
        .map(column_name)
        .unwrap_or_default()
}

/// The idents an expression names at its own level, and its subqueries, which the walk enters
/// with scopes of their own.
#[derive(Default)]
struct Exprs {
    depth: usize,
    idents: Vec<Vec<String>>,
    queries: Vec<Query>,
    /// Relations named outside any subquery, by FROMs the walk does not know (`fallback`).
    relations: Vec<ObjectName>,
    /// `t.*` as a value: a whole row.
    wholes: Vec<String>,
}

impl Visitor for Exprs {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        if self.depth == 0 {
            self.queries.push(query.clone());
        }
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<()> {
        if self.depth == 0 {
            self.relations.push(relation.clone());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if self.depth == 0 {
            match expr {
                Expr::Identifier(ident) => self.idents.push(vec![column_name(ident)]),
                Expr::CompoundIdentifier(parts) => {
                    self.idents.push(parts.iter().map(column_name).collect())
                }
                Expr::QualifiedWildcard(name, _) => self.wholes.push(last_name(name)),
                Expr::Function(function) => {
                    let FunctionArguments::List(list) = &function.args else {
                        return ControlFlow::Continue(());
                    };
                    for arg in &list.args {
                        let (FunctionArg::Unnamed(arg)
                        | FunctionArg::Named { arg, .. }
                        | FunctionArg::ExprNamed { arg, .. }) = arg;
                        if let FunctionArgExpr::QualifiedWildcard(name) = arg {
                            self.wholes.push(last_name(name));
                        }
                    }
                }
                _ => {}
            }
        }
        ControlFlow::Continue(())
    }
}

impl<'a> Walk<'a> {
    fn new(found: &'a HashMap<String, Found>, direct: bool) -> Self {
        Self {
            found,
            ctes: Vec::new(),
            scopes: Vec::new(),
            uses: Vec::new(),
            direct,
            read: false,
            lock: None,
            pushed: false,
        }
    }

    fn locked(&self, item: &str) -> bool {
        matches!(&self.lock, Some(names) if names.is_empty() || names.iter().any(|n| n == item))
    }

    fn found(&self, name: &ObjectName) -> Option<&Found> {
        self.found.get(&key(name))
    }

    /// A use of the relation `name`; its place in `uses`.
    fn use_relation(&mut self, name: &ObjectName, mask: u64, target: bool) -> usize {
        self.uses.push(Use {
            name: name.clone(),
            mask,
            direct: self.direct,
            target,
            strict: true,
            selected: BTreeSet::new(),
            whole: false,
            inserted: Vec::new(),
            updated: Vec::new(),
            constraint: None,
        });
        self.uses.len() - 1
    }

    /// The columns of the relation the use `at` is of, as it has them.
    fn columns_of(&self, at: usize) -> Vec<String> {
        (self.found(&self.uses[at].name).and_then(Found::columns))
            .map(<[_]>::to_vec)
            .unwrap_or_default()
    }

    /// The use `at` reads `read`.
    fn record(&mut self, at: usize, read: Read) {
        let columns = self.columns_of(at);
        let used = &mut self.uses[at];
        match read {
            Read::Place(place) => used.selected.extend(columns.get(place).cloned()),
            Read::Name(name) => {
                used.selected.insert(name);
            }
            Read::All => used.selected.extend(columns),
            Read::Whole => used.whole = true,
        }
    }

    /// The columns' names `names` give.
    fn names(names: &[ObjectName]) -> Vec<String> {
        names.iter().map(last_name).collect()
    }

    fn statement(&mut self, statement: &Statement) {
        match statement {
            Statement::Query(query) => self.query(query),
            Statement::Explain { statement, .. } => self.statement(statement),
            Statement::Insert(insert) => {
                let TableObject::TableName(name) = &insert.table else {
                    return;
                };
                let at = self.use_relation(name, INSERT, true);
                if let Some(source) = &insert.source {
                    self.query(source);
                }
                let columns = self.columns_of(at);
                // Without a list, the columns the values fill, from the first.
                self.uses[at].inserted = match (insert.columns.is_empty(), &insert.source) {
                    (false, _) => Self::names(&insert.columns),
                    (true, None) => Vec::new(),
                    (true, Some(source)) => {
                        let given = self.arity(source).unwrap_or(columns.len());
                        columns[..given.min(columns.len())].to_vec()
                    }
                };
                let target = Item {
                    name: match &insert.table_alias {
                        Some(alias) => column_name(&alias.alias),
                        None => last_name(name),
                    },
                    columns: Some(columns).filter(|c| !c.is_empty()),
                    target: true,
                    at: Some(at),
                };
                let mut mask = INSERT;
                match &insert.on {
                    Some(OnInsert::OnConflict(conflict)) => {
                        // Its columns or constraint, as Postgres reads the arbiter index's.
                        match &conflict.conflict_target {
                            Some(ConflictTarget::Columns(columns)) => {
                                for column in columns {
                                    self.record(at, Read::Name(column_name(column)));
                                }
                                self.read = true;
                            }
                            Some(ConflictTarget::OnConstraint(constraint)) => {
                                self.uses[at].constraint = Some(last_name(constraint));
                                self.read = true;
                            }
                            None => {}
                        }
                        if let OnConflictAction::DoUpdate(update) = &conflict.action {
                            mask |= UPDATE;
                            self.uses[at].updated = assigned(&update.assignments);
                            // A column of EXCLUDED is the target's, read: Postgres checks it
                            // there.
                            let excluded = Item {
                                name: "excluded".to_owned(),
                                ..target.clone()
                            };
                            self.scopes.push(vec![target.clone(), excluded]);
                            for assignment in &update.assignments {
                                self.exprs(&assignment.value);
                            }
                            self.exprs(&update.selection);
                            self.scopes.pop();
                        }
                    }
                    Some(OnInsert::DuplicateKeyUpdate(assignments)) => {
                        mask |= UPDATE;
                        self.scopes.push(vec![target.clone()]);
                        for assignment in assignments {
                            self.exprs(&assignment.value);
                        }
                        self.scopes.pop();
                    }
                    _ => {}
                }
                if let Some(returning) = &insert.returning {
                    self.scopes.push(vec![target]);
                    self.items(returning);
                    self.scopes.pop();
                }
                self.target_done(at, mask);
            }
            Statement::Update(update) => {
                let TableFactor::Table { name, alias, .. } = &update.table.relation else {
                    return;
                };
                let at = self.use_relation(name, UPDATE, true);
                self.uses[at].updated = assigned(&update.assignments);
                let mut scope = vec![self.target_item(name, alias, at)];
                let mut pending = Vec::new();
                if let Some(
                    UpdateTableFromKind::BeforeSet(from) | UpdateTableFromKind::AfterSet(from),
                ) = &update.from
                {
                    for twj in from {
                        self.table_with_joins(twj, &mut scope, &mut pending);
                    }
                }
                self.scopes.push(scope);
                self.exprs(&pending);
                for assignment in &update.assignments {
                    self.exprs(&assignment.value);
                }
                self.exprs(&update.selection);
                if let Some(returning) = &update.returning {
                    self.items(returning);
                }
                self.scopes.pop();
                self.target_done(at, UPDATE);
            }
            Statement::Delete(delete) => {
                let (FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from)) =
                    &delete.from;
                let Some(TableFactor::Table { name, alias, .. }) =
                    from.first().map(|f| &f.relation)
                else {
                    return;
                };
                let at = self.use_relation(name, DELETE, true);
                let mut scope = vec![self.target_item(name, alias, at)];
                let mut pending = Vec::new();
                for twj in delete.using.iter().flatten() {
                    self.table_with_joins(twj, &mut scope, &mut pending);
                }
                self.scopes.push(scope);
                self.exprs(&pending);
                self.exprs(&delete.selection);
                if let Some(returning) = &delete.returning {
                    self.items(returning);
                }
                self.scopes.pop();
                self.target_done(at, DELETE);
            }
            Statement::Copy { source, to, .. } => match source {
                CopySource::Table {
                    table_name,
                    columns,
                } => {
                    let mask = if *to { SELECT } else { INSERT };
                    let at = self.use_relation(table_name, mask, false);
                    // Its columns, all of them without a list.
                    let columns: Vec<String> = match columns.is_empty() {
                        true => self.columns_of(at),
                        false => columns.iter().map(column_name).collect(),
                    };
                    match to {
                        true => self.uses[at].selected.extend(columns),
                        false => self.uses[at].inserted = columns,
                    }
                }
                CopySource::Query(query) => self.query(query),
            },
            Statement::Declare { stmts } => {
                for declare in stmts {
                    if let Some(query) = &declare.for_query {
                        self.query(query);
                    }
                }
            }
            Statement::CreateTable(create) => {
                if let Some(query) = &create.query {
                    self.query(query);
                }
            }
            _ => {}
        }
    }

    fn target_item(
        &self,
        name: &ObjectName,
        alias: &Option<datafusion::sql::sqlparser::ast::TableAlias>,
        at: usize,
    ) -> Item {
        Item {
            name: alias_name(alias).unwrap_or_else(|| last_name(name)),
            columns: self.visible(name, alias),
            target: true,
            at: Some(at),
        }
    }

    /// The columns of the relation `name` as its FROM item shows them: an alias's list renames
    /// the first of them.
    fn visible(
        &self,
        name: &ObjectName,
        alias: &Option<datafusion::sql::sqlparser::ast::TableAlias>,
    ) -> Option<Vec<String>> {
        let own = self.found(name).and_then(Found::columns);
        match (alias_columns(alias), own) {
            (Some(renamed), Some(own)) => Some(
                (renamed.iter().cloned())
                    .chain(own.iter().skip(renamed.len()).cloned())
                    .collect(),
            ),
            (renamed, own) => renamed.or_else(|| own.map(<[_]>::to_vec)),
        }
    }

    /// The target's use at `at` needs `mask`, and SELECT if a column of it was read.
    fn target_done(&mut self, at: usize, mask: u64) {
        let read = std::mem::take(&mut self.read);
        self.uses[at].mask = mask | if read { SELECT } else { 0 };
    }

    fn query(&mut self, query: &Query) {
        let pushed = std::mem::take(&mut self.pushed);
        let mut visible = Vec::new();
        if let Some(with) = &query.with {
            let columns = |cte: &datafusion::sql::sqlparser::ast::Cte| {
                let named: Vec<String> = cte
                    .alias
                    .columns
                    .iter()
                    .map(|c| column_name(&c.name))
                    .collect();
                match named.is_empty() {
                    true => self.output_columns(&cte.query),
                    false => Some(named),
                }
            };
            // WITH RECURSIVE's CTEs see one another; a plain WITH's those before them.
            let all: Vec<(String, Option<Vec<String>>)> = (with.cte_tables.iter())
                .map(|cte| (column_name(&cte.alias.name), columns(cte)))
                .collect();
            for (i, cte) in with.cte_tables.iter().enumerate() {
                let seen = if with.recursive {
                    all.clone()
                } else {
                    all[..i].to_vec()
                };
                self.ctes.push(seen);
                self.query(&cte.query);
                self.ctes.pop();
            }
            visible = all;
        }
        self.ctes.push(visible);
        let outer = std::mem::replace(
            &mut self.lock,
            match (pushed, query.locks.is_empty()) {
                (true, _) => Some(Vec::new()),
                (false, true) => None,
                (false, false) => match query.locks.iter().any(|l| l.of.is_none()) {
                    true => Some(Vec::new()),
                    false => Some(
                        query
                            .locks
                            .iter()
                            .flat_map(|l| l.of.as_ref())
                            .map(last_name)
                            .collect(),
                    ),
                },
            },
        );
        match query.body.as_ref() {
            SetExpr::Select(select) => self.select(select, Some(query)),
            body => {
                self.set_expr(body);
                self.tail(query);
            }
        }
        self.lock = outer;
        self.ctes.pop();
    }

    /// ORDER BY, LIMIT, OFFSET and FETCH, in the scope of the query's FROM.
    fn tail(&mut self, query: &Query) {
        self.exprs(&query.order_by);
        self.exprs(&query.limit_clause);
        self.exprs(&query.fetch);
    }

    fn set_expr(&mut self, body: &SetExpr) {
        match body {
            SetExpr::Select(select) => self.select(select, None),
            SetExpr::Query(query) => self.query(query),
            SetExpr::SetOperation { left, right, .. } => {
                self.set_expr(left);
                self.set_expr(right);
            }
            SetExpr::Values(values) => self.exprs(values),
            SetExpr::Table(table) => {
                if let Some(name) = &table.table_name {
                    let mut parts = Vec::new();
                    if let Some(schema) = &table.schema_name {
                        parts.push(Ident::new(schema));
                    }
                    parts.push(Ident::new(name));
                    let name = ObjectName::from(parts);
                    self.use_relation(&name, SELECT, false);
                }
            }
            SetExpr::Insert(statement)
            | SetExpr::Update(statement)
            | SetExpr::Delete(statement)
            | SetExpr::Merge(statement) => self.statement(statement),
        }
    }

    fn select(&mut self, select: &datafusion::sql::sqlparser::ast::Select, tail: Option<&Query>) {
        let mut scope = Vec::new();
        let mut pending = Vec::new();
        for twj in &select.from {
            self.table_with_joins(twj, &mut scope, &mut pending);
        }
        self.scopes.push(scope);
        self.exprs(&pending);
        self.items(&select.projection);
        let mut rest = select.clone();
        rest.from.clear();
        rest.projection.clear();
        self.exprs(&rest);
        if let Some(query) = tail {
            self.tail(query);
        }
        self.scopes.pop();
    }

    fn table_with_joins(
        &mut self,
        twj: &TableWithJoins,
        scope: &mut Vec<Item>,
        pending: &mut Vec<Expr>,
    ) {
        let first = scope.len();
        self.table_factor(&twj.relation, scope, pending);
        for join in &twj.joins {
            let right = scope.len();
            self.table_factor(&join.relation, scope, pending);
            // USING's and NATURAL's columns are read of both sides.
            let joined: Vec<String> = match join_constraint(&join.join_operator) {
                Some(JoinConstraint::On(on)) => {
                    pending.push(on.clone());
                    continue;
                }
                Some(JoinConstraint::Using(names)) => Self::names(names),
                Some(JoinConstraint::Natural) => {
                    let (left, right) = scope[first..].split_at(right - first);
                    let right = right.iter().flat_map(|i| i.columns.iter().flatten());
                    right
                        .filter(|c| {
                            (left.iter()).any(|i| i.columns.iter().flatten().any(|l| l == *c))
                        })
                        .cloned()
                        .collect()
                }
                _ => continue,
            };
            let mut reads = Vec::new();
            for item in &scope[first..] {
                for column in &joined {
                    let place = item.columns.iter().flatten().position(|c| c == column);
                    if let (Some(at), Some(place)) = (item.at, place) {
                        reads.push((at, place, item.target));
                    }
                }
            }
            for (at, place, target) in reads {
                self.read |= target;
                self.record(at, Read::Place(place));
            }
        }
    }

    fn table_factor(
        &mut self,
        factor: &TableFactor,
        scope: &mut Vec<Item>,
        pending: &mut Vec<Expr>,
    ) {
        match factor {
            TableFactor::Table {
                name,
                alias,
                args: None,
                ..
            } => {
                if let [part] = name.0.as_slice()
                    && let Some(ident) = part.as_ident()
                    && let Some(columns) = self.cte(&column_name(ident))
                {
                    scope.push(Item {
                        name: alias_name(alias).unwrap_or_else(|| column_name(ident)),
                        columns: alias_columns(alias).or(columns),
                        target: false,
                        at: None,
                    });
                    return;
                }
                let item = alias_name(alias).unwrap_or_else(|| last_name(name));
                let mask = if self.locked(&item) {
                    SELECT | UPDATE
                } else {
                    SELECT
                };
                let at = self.use_relation(name, mask, false);
                scope.push(Item {
                    name: item,
                    columns: self.visible(name, alias),
                    target: false,
                    at: Some(at),
                });
            }
            TableFactor::Derived {
                subquery, alias, ..
            } => {
                self.pushed = self.locked(&alias_name(alias).unwrap_or_default());
                self.query(subquery);
                scope.push(Item {
                    name: alias_name(alias).unwrap_or_default(),
                    columns: alias_columns(alias).or_else(|| self.output_columns(subquery)),
                    target: false,
                    at: None,
                });
            }
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => self.table_with_joins(table_with_joins, scope, pending),
            // Table functions, UNNEST, and FROMs the walk has no rule for: their expressions, and
            // any relation they name, which needs SELECT.
            other => {
                let mut exprs = Exprs::default();
                let _ = other.visit(&mut exprs);
                for relation in &exprs.relations {
                    self.use_relation(relation, SELECT, false);
                    if let Some(used) = self.uses.last_mut() {
                        used.strict = false;
                    }
                }
                self.bind_all(exprs);
                let alias = match other {
                    TableFactor::Table { alias, .. }
                    | TableFactor::TableFunction { alias, .. }
                    | TableFactor::Function { alias, .. }
                    | TableFactor::UNNEST { alias, .. } => alias_name(alias),
                    _ => None,
                };
                scope.push(Item {
                    name: alias.unwrap_or_default(),
                    columns: None,
                    target: false,
                    at: None,
                });
            }
        }
    }

    /// The CTE `name` the query sees, by its columns.
    fn cte(&self, name: &str) -> Option<Option<Vec<String>>> {
        self.ctes.iter().rev().find_map(|frame| {
            frame
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, c)| c.clone())
        })
    }

    /// How many columns `query` returns; None when the walk cannot tell.
    fn arity(&self, query: &Query) -> Option<usize> {
        match query.body.as_ref() {
            SetExpr::Values(values) => values.rows.first().map(|row| row.content.len()),
            SetExpr::Select(select)
                if !(select.projection.iter()).any(|i| {
                    matches!(
                        i,
                        SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
                    )
                }) =>
            {
                Some(select.projection.len())
            }
            _ => self.output_columns(query).map(|c| c.len()),
        }
    }

    /// The names of what `query` returns, as a FROM sees them; None when the walk cannot tell.
    fn output_columns(&self, query: &Query) -> Option<Vec<String>> {
        let SetExpr::Select(select) = query.body.as_ref() else {
            return None;
        };
        let mut names = Vec::new();
        for item in &select.projection {
            match item {
                SelectItem::UnnamedExpr(Expr::Identifier(ident)) => names.push(column_name(ident)),
                SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => {
                    names.extend(parts.last().map(column_name))
                }
                SelectItem::ExprWithAlias { alias, .. } => names.push(column_name(alias)),
                SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAliases { .. } => {}
                SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => {
                    for twj in &select.from {
                        let TableFactor::Table {
                            name, args: None, ..
                        } = &twj.relation
                        else {
                            return None;
                        };
                        names.extend_from_slice(self.found(name)?.columns()?);
                    }
                }
            }
        }
        Some(names)
    }

    fn items(&mut self, items: &[SelectItem]) {
        for item in items {
            match item {
                SelectItem::Wildcard(_) => {
                    let scope = self.scopes.last().cloned().unwrap_or_default();
                    for item in scope {
                        self.read |= item.target;
                        if let Some(at) = item.at {
                            self.record(at, Read::All);
                        }
                    }
                }
                SelectItem::QualifiedWildcard(
                    SelectItemQualifiedWildcardKind::ObjectName(name),
                    _,
                ) => self.relation_read(&last_name(name), Read::All),
                _ => {}
            }
            self.exprs(item);
        }
    }

    /// The innermost relation in scope named `name` reads `read`.
    fn relation_read(&mut self, name: &str, read: Read) {
        let item = (self.scopes.iter().rev())
            .find_map(|scope| scope.iter().find(|i| i.name == name))
            .map(|i| (i.target, i.at));
        if let Some((target, at)) = item {
            self.read |= target;
            if let Some(at) = at {
                self.record(at, read);
            }
        }
    }

    fn exprs<V: Visit>(&mut self, node: &V) {
        let mut exprs = Exprs::default();
        let _ = node.visit(&mut exprs);
        self.bind_all(exprs);
    }

    fn bind_all(&mut self, exprs: Exprs) {
        for ident in &exprs.idents {
            self.bind(ident);
        }
        for name in &exprs.wholes {
            self.relation_read(name, Read::Whole);
        }
        for query in &exprs.queries {
            self.query(query);
        }
    }

    /// Binds a column reference, `c` or `t.c`, to the innermost relation in scope that has it, or
    /// `t` alone to the innermost relation of that name, its whole row, as Postgres's
    /// transformColumnRef; one of the target's is a read of the target.
    fn bind(&mut self, parts: &[String]) {
        let place = |item: &Item, column: &str| {
            let place = item.columns.iter().flatten().position(|c| c == column);
            place.map_or_else(|| Read::Name(column.to_owned()), Read::Place)
        };
        let bound = match parts {
            [] => None,
            [column] => {
                let item = self.scopes.iter().rev().find_map(|scope| {
                    scope.iter().find(|i| {
                        (i.columns.as_ref()).is_some_and(|c| c.iter().any(|c| c == column))
                    })
                });
                match item {
                    Some(item) => Some((item.target, item.at, place(item, column))),
                    None => {
                        return self.relation_read(column, Read::Whole);
                    }
                }
            }
            [.., relation, column] => {
                let qualified = self
                    .scopes
                    .iter()
                    .rev()
                    .find_map(|scope| scope.iter().find(|i| i.name == *relation));
                // `c.f`: a field of the composite column c.
                match qualified {
                    Some(item) => Some((item.target, item.at, place(item, column))),
                    None => return self.bind(&parts[..1]),
                }
            }
        };
        let Some((target, at, read)) = bound else {
            return;
        };
        self.read |= target;
        if let Some(at) = at {
            self.record(at, read);
        }
    }
}

/// The columns `assignments` set.
fn assigned(assignments: &[datafusion::sql::sqlparser::ast::Assignment]) -> Vec<String> {
    (assignments.iter())
        .flat_map(|a| match &a.target {
            AssignmentTarget::ColumnName(name) => vec![last_name(name)],
            AssignmentTarget::Tuple(names) => names.iter().map(last_name).collect(),
        })
        .collect()
}

fn join_constraint(operator: &JoinOperator) -> Option<&JoinConstraint> {
    match operator {
        JoinOperator::Join(c)
        | JoinOperator::Inner(c)
        | JoinOperator::Left(c)
        | JoinOperator::LeftOuter(c)
        | JoinOperator::Right(c)
        | JoinOperator::RightOuter(c)
        | JoinOperator::FullOuter(c)
        | JoinOperator::CrossJoin(c)
        | JoinOperator::Semi(c)
        | JoinOperator::LeftSemi(c)
        | JoinOperator::RightSemi(c)
        | JoinOperator::Anti(c)
        | JoinOperator::LeftAnti(c)
        | JoinOperator::RightAnti(c)
        | JoinOperator::StraightJoin(c) => Some(c),
        JoinOperator::AsOf { constraint, .. } => Some(constraint),
        _ => None,
    }
}

/// The relations a statement's walk names: those of the statement and of the views it reads.
async fn resolve(
    state: &State,
    block: Option<&TxBlock>,
    session: &SessionState,
    name: &ObjectName,
) -> Result<Found> {
    let reference = object_name_to_table_reference(name.clone(), true)?;
    // A bare name is a relation of public, else of pg_catalog's or information_schema's: if none
    // has it, the planner finds none either.
    let candidates = match &reference {
        TableReference::Bare { table } => vec![
            reference.clone(),
            TableReference::partial("pg_catalog", table.as_ref()),
            TableReference::partial("information_schema", table.as_ref()),
        ],
        _ => vec![reference.clone()],
    };
    for candidate in candidates {
        let Ok(schema) = session.schema_for_ref(candidate.clone()) else {
            continue;
        };
        let Some(provider) = schema.table(candidate.table()).await? else {
            continue;
        };
        let columns: Vec<String> = (provider.schema().fields().iter())
            .map(|f| f.name().clone())
            .collect();
        if let Some(table) = provider.downcast_ref::<DistributedTable>() {
            return Ok(Found::Table {
                name: table.def.name.clone(),
                created: table.def.created,
                keys: table.def.columns.iter().map(|c| c.attnum).collect(),
                columns,
            });
        }
        if provider.downcast_ref::<ViewTable>().is_some()
            && let Some(def) = view_def(state, block, candidate.table()).await
        {
            return Ok(Found::View { def, columns });
        }
        return Ok(Found::System {
            name: candidate.table().to_owned(),
            columns,
        });
    }
    Ok(Found::Missing)
}

/// The view `name` as the block sees it: its own CREATE VIEW, or the shared catalog's.
async fn view_def(state: &State, block: Option<&TxBlock>, name: &str) -> Option<ViewDef> {
    let changes = block.map(TxBlock::changed).unwrap_or_default();
    for change in changes.iter().rev() {
        match change {
            Change::View(view, _) if view.name == name => return Some(view.clone()),
            Change::Put(table) if table.def.name == name => return None,
            Change::Remove(removed) if removed == name => return None,
            _ => {}
        }
    }
    state.view_def(name).await
}

/// ExecCheckOneRelPerms past the relation's ACL: whether `role` holds `remaining`, what of `used`'s
/// mask the ACL of the relation `found` (created as `created`, owned by `owner`) lacks, of its
/// columns. Only SELECT, INSERT and UPDATE are columns'; a use that reads, gives or sets no
/// column needs the privilege of any one, a whole row of all.
#[allow(clippy::too_many_arguments)]
/// `column`: the object of the column of a key.
fn columns_hold(
    auth: &Auth,
    role: i64,
    found: &Found,
    column: &dyn Fn(i16) -> Object,
    used: &Use,
    constrained: &[String],
    remaining: u64,
) -> bool {
    if remaining & !(SELECT | INSERT | UPDATE) != 0 {
        return false;
    }
    let holds = |key: i16, privilege: u64| {
        object_mask(auth, role, Class::Column, &column(key), privilege, false) != 0
    };
    // pg_attribute_aclcheck_all: none of no columns.
    let keys = found.keys();
    let any = |privilege| keys.iter().any(|&k| holds(k, privilege));
    let all = |privilege| !keys.is_empty() && keys.iter().all(|&k| holds(k, privilege));
    let each = |names: Vec<&String>, privilege| {
        (names.into_iter()).all(|name| found.key(name).is_some_and(|k| holds(k, privilege)))
    };
    if remaining & SELECT != 0 {
        let selected = used.selected.iter().chain(constrained).collect();
        let none = used.selected.is_empty() && constrained.is_empty() && !used.whole;
        if (none && !any(SELECT)) || (used.whole && !all(SELECT)) || !each(selected, SELECT) {
            return false;
        }
    }
    for (privilege, names) in [(INSERT, &used.inserted), (UPDATE, &used.updated)] {
        if remaining & privilege == 0 {
            continue;
        }
        let held = match names.is_empty() {
            true => any(privilege),
            false => each(names.iter().collect(), privilege),
        };
        if !held {
            return false;
        }
    }
    true
}

/// The columns of the constraint `constraint` of the table `table`, as the leaves keep it: what
/// ON CONFLICT ON CONSTRAINT reads. None if no leaf has it, which fails the statement later.
async fn constraint_columns(state: &State, table: &str, constraint: &str) -> Result<Vec<String>> {
    let cluster = &state.cluster;
    let Some((leaf, partitions)) = cluster.group_by_leaf(0..1).into_iter().next() else {
        return Ok(Vec::new());
    };
    let Some(&partition) = partitions.first() else {
        return Ok(Vec::new());
    };
    let pool = &cluster.leaves[leaf].pool;
    let client = pool.get().await.map_err(|e| pool.blame(e))?;
    let relation = format!(
        "{}.{}",
        crate::cluster::schema_name(partition),
        crate::cluster::quote_ident(table)
    );
    let rows = client
        .query(
            "SELECT a.attname::text FROM pg_constraint c \
             JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY (c.conkey) \
             WHERE c.conrelid = $1::text::regclass AND c.conname = $2",
            &[&relation, &constraint],
        )
        .await
        .map_err(|e| pool.blame(e.into()))?;
    Ok(rows.iter().map(|r| r.get(0)).collect())
}

fn denied(kind: &str, name: &str) -> anyhow::Error {
    anyhow!(Refusal::new(
        "42501",
        format!("permission denied for {kind} {name}")
    ))
}

/// Postgres's error at a name of the statement: its position is the name's.
fn at_name(code: &'static str, message: String, name: &ObjectName) -> anyhow::Error {
    let at = name.span().start;
    anyhow!(crate::roles::positioned_error(code, message, None, at))
}

/// Whether `role` may create relations in public.
pub fn may_create(auth: &Auth, role: i64) -> bool {
    let schema = auth.object(Class::Namespace, PUBLIC_SCHEMA);
    object_mask(auth, role, Class::Namespace, &schema, CREATE, false) != 0
}

/// CREATE TABLE, CTAS and CREATE VIEW need CREATE on public; CREATE TABLE's refusal points at the
/// name, as Postgres's does.
fn check_create(auth: &Auth, user: i64, statement: &Statement) -> Result<()> {
    let positioned = match statement {
        Statement::CreateTable(create) => Some((create.query.is_none()).then_some(&create.name)),
        Statement::CreateView(_) => Some(None),
        _ => None,
    };
    let Some(name) = positioned else {
        return Ok(());
    };
    if may_create(auth, user) {
        return Ok(());
    }
    let message = "permission denied for schema public".to_owned();
    Err(match name {
        Some(name) => at_name("42501", message, name),
        None => anyhow!(Refusal::new("42501", message)),
    })
}

/// The cluster's own statements (REBALANCE PARTITIONS, ADD LEAF, BACKUP DATABASE, ...) are
/// superusers', as Postgres's server-wide operations are.
pub fn superuser_only(user: &str, statement: &str) -> Result<()> {
    let auth = crate::roles::current();
    let superuser = auth.role(user).is_some_and(|r| auth.superuser(r.oid));
    anyhow::ensure!(
        superuser,
        Refusal::new("42501", format!("permission denied to run {statement}")).detail(format!(
            "Only roles with the SUPERUSER attribute may run {statement}."
        ))
    );
    Ok(())
}

/// Whether current_user is a superuser, whom nothing is checked for: the caller need not build the
/// session `check` resolves names in.
pub fn exempt() -> Result<bool> {
    let auth = crate::roles::current();
    Ok(auth.superuser(crate::roles::current_user_oid(&auth)?))
}

/// Refuses `statement` if current_user lacks a privilege it needs (the module's doc).
pub async fn check(
    state: &State,
    block: Option<&Arc<TxBlock>>,
    session: &SessionState,
    statement: &Statement,
) -> Result<()> {
    let auth = crate::roles::current();
    let user = crate::roles::current_user_oid(&auth)?;
    if auth.superuser(user) {
        return Ok(());
    }
    check_create(&auth, user, statement)?;
    let block = block.map(|b| &**b);
    let mut found = HashMap::new();
    let mut names = Vec::new();
    let _ = datafusion::sql::sqlparser::ast::visit_relations(statement, |name| {
        names.push(name.clone());
        ControlFlow::<()>::Continue(())
    });
    // sqlparser's visitor passes COPY's table by; the walk needs its columns.
    if let Statement::Copy {
        source: CopySource::Table { table_name, .. },
        ..
    } = statement
    {
        names.push(table_name.clone());
    }
    for name in &names {
        if let std::collections::hash_map::Entry::Vacant(entry) = found.entry(key(name)) {
            entry.insert(resolve(state, block, session, name).await?);
        }
    }
    let mut walk = Walk::new(&found, true);
    walk.statement(statement);
    let uses = walk.uses;
    // The planner fails on a name nothing holds, before any privilege is checked.
    if (uses.iter()).any(|u| u.strict && matches!(found.get(&key(&u.name)), Some(Found::Missing))) {
        return Ok(());
    }
    let usage = {
        let schema = auth.object(Class::Namespace, PUBLIC_SCHEMA);
        object_mask(&auth, user, Class::Namespace, &schema, USAGE, false) != 0
    };
    // (use, the role it is checked as): the statement's as current_user, a view's as its owner.
    let mut queue: std::collections::VecDeque<(Use, i64)> =
        uses.into_iter().map(|u| (u, user)).collect();
    while let Some((used, role)) = queue.pop_front() {
        let this = match found.get(&key(&used.name)) {
            Some(found) => found.clone(),
            None => {
                let resolved = resolve(state, block, session, &used.name).await?;
                found.insert(key(&used.name), resolved.clone());
                resolved
            }
        };
        if used.direct && !usage && matches!(this, Found::Table { .. } | Found::View { .. }) {
            // As Postgres's search path: public is not searched, and naming it is refused.
            let reference = object_name_to_table_reference(used.name.clone(), true)?;
            bail!(match reference.schema() {
                Some(_) => at_name(
                    "42501",
                    "permission denied for schema public".to_owned(),
                    &used.name
                ),
                None => at_name(
                    "42P01",
                    format!("relation \"{}\" does not exist", reference.table()),
                    &used.name
                ),
            });
        }
        match this {
            Found::Missing => {}
            Found::System { ref name, .. } => {
                // As initdb grants them: PUBLIC reads most, not pg_authid (its rolpassword),
                // pg_shadow, pg_statistic or pg_config; pg_subscription's columns but one.
                let Some(oid) = crate::sysrel::relation_oid(name) else {
                    continue;
                };
                let Some(object) = crate::privileges::system_relation(oid, &auth) else {
                    continue;
                };
                let held = object_mask(&auth, role, Class::Relation, &object, used.mask, true);
                let remaining = used.mask & !held;
                let column = |key| crate::privileges::system_column(oid, key, &auth);
                if remaining != 0
                    && !columns_hold(&auth, role, &this, &column, &used, &[], remaining)
                {
                    let kind = match crate::sysrel::system_kind(oid) {
                        Some(datafusion::datasource::TableType::View) => "view",
                        _ => "table",
                    };
                    bail!(denied(kind, name));
                }
            }
            Found::Table {
                ref name, created, ..
            } => {
                let object = auth.object(Class::Relation, created);
                let held = object_mask(&auth, role, Class::Relation, &object, used.mask, true);
                let remaining = used.mask & !held;
                if remaining != 0 {
                    let constrained = match &used.constraint {
                        Some(c) if remaining & SELECT != 0 => {
                            constraint_columns(state, name, c).await?
                        }
                        _ => Vec::new(),
                    };
                    let owner = object.owner;
                    let column = |key| Object {
                        owner,
                        acl: auth.object(Class::Column, column_id(created, key)).acl,
                    };
                    if !columns_hold(&auth, role, &this, &column, &used, &constrained, remaining) {
                        bail!(denied("table", name));
                    }
                }
            }
            Found::View { ref def, .. } => {
                let object = auth.object(Class::Relation, def.created);
                let held = object_mask(&auth, role, Class::Relation, &object, used.mask, true);
                let remaining = used.mask & !held;
                if remaining != 0
                    && !columns_hold(
                        &auth,
                        role,
                        &this,
                        &|key| Object {
                            owner: object.owner,
                            acl: auth.object(Class::Column, column_id(def.created, key)).acl,
                        },
                        &used,
                        &[],
                        remaining,
                    )
                {
                    bail!(denied("view", &def.name));
                }
                let owner = object.owner;
                let mut statements = crate::ddl::parse(&def.query)?;
                let Some(Statement::Query(query)) = statements.pop() else {
                    continue;
                };
                // What the view reads, with its columns: the owner may hold only some.
                let mut names = Vec::new();
                let _ = datafusion::sql::sqlparser::ast::visit_relations(&query, |name| {
                    names.push(name.clone());
                    ControlFlow::<()>::Continue(())
                });
                for name in &names {
                    if let std::collections::hash_map::Entry::Vacant(entry) = found.entry(key(name))
                    {
                        entry.insert(resolve(state, block, session, name).await?);
                    }
                }
                let mut walk = Walk::new(&found, false);
                // A view locked by FOR UPDATE locks what it reads.
                walk.pushed = used.mask & UPDATE != 0 && !used.target;
                walk.query(&query);
                let mut reads = walk.uses;
                if used.target {
                    // An automatically updatable view's base gets the statement's request, of
                    // the view's owner, the columns it gives or sets as the base's; another view
                    // refuses the statement as it is rewritten. Its reads stay the view's
                    // (rewriteTargetView).
                    let mut view =
                        crate::updatable::View::parse(&def.name, &def.columns, &def.query)?;
                    let Some((base, wildcard)) = view.base() else {
                        return Ok(());
                    };
                    let base = base.clone();
                    if wildcard {
                        let columns = found.get(&key(&base)).and_then(Found::columns);
                        view.expand(columns.unwrap_or_default());
                    }
                    let mapped = |names: &[String]| -> Vec<String> {
                        (names.iter())
                            .map(|c| view.base_column(c).unwrap_or_else(|| c.clone()))
                            .collect()
                    };
                    match reads.first_mut() {
                        Some(first) if first.name == base => {
                            first.mask = used.mask;
                            first.target = true;
                            first.inserted = mapped(&used.inserted);
                            first.updated = mapped(&used.updated);
                        }
                        _ => bail!("view {}: its base is not its first relation", def.name),
                    }
                }
                queue.extend(reads.into_iter().map(|u| (u, owner)));
            }
        }
    }
    Ok(())
}
