//! CREATE / DROP TABLE and INDEX: run the DDL in every partition schema (and record tables,
//! indexes and their DDL in meta), all committed together (txn.rs): by the statement, or in a
//! client's transaction block with the block (design D58).

use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, CatalogProviderList, SchemaProvider, TableProvider};

use anyhow::{Context, Result, bail, ensure};
use datafusion::arrow::datatypes::Schema;
use datafusion::catalog::view::ViewTable;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, DataFusionError, ScalarValue};
use datafusion::datasource::{provider_as_source, source_as_provider};
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::logical_expr::planner::TypePlanner;
use datafusion::logical_expr::{ExprSchemable, LogicalPlan, LogicalPlanBuilder};
use datafusion::optimizer::OptimizerRule;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::helpers::stmt_create_table::CreateTableBuilder;
use datafusion::sql::sqlparser::ast::{
    AlterColumnOperation, AlterTable, AlterTableOperation, ArrayElemTypeDef, CharacterLength,
    ColumnDef, ColumnOption, ColumnOptionDef, ContextModifier, CreateIndex, CreateTable,
    CreateTableOptions, DataType, DropBehavior, ExactNumberInfo, Expr, GeneratedAs, Ident,
    ObjectName, Query, RenameTableNameKind, Select, SelectItem, SelectItemQualifiedWildcardKind,
    Set, SetExpr, SqlOption, Statement, TableConstraint, TableFactor, TimezoneInfo, Value,
    VisitMut, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::keywords::ALL_KEYWORDS;
use datafusion::sql::sqlparser::parser::{Parser, ParserError};
use datafusion::sql::sqlparser::tokenizer::{Location, Token, TokenWithSpan, Tokenizer};
use tokio_postgres::Client;

use crate::State;
use crate::cluster::{CatalogChanged, qualified, quote_ident, schema_name};
use crate::meta::Meta;
use crate::server::{Refusal, raise_notice};
use crate::storage::{decode, list_segments};
use crate::table::{DistributedTable, default_expr, key_tables};
use crate::txn::{Tx, TxBlock};
use crate::types::{Column, Element, PgType, TableDef, ViewDef, scalar_to_text};

pub(crate) const TEXT_COLLATION: &str = "pg_c_utf8";

/// The WITH option `parse` marks a CREATE REFERENCE TABLE with. No unquoted identifier is spelled
/// this way, and take_options takes it unquoted only: a user cannot write it.
const REFERENCE: &str = "strata reference";

/// The WITH option `parse` marks a CREATE TABLE AS … WITH NO DATA with, as REFERENCE.
pub const NO_DATA: &str = "strata no data";

/// The ON CLUSTER `parse` marks an ALTER VIEW it reads as ALTER TABLE with, for its command tag.
pub const ALTER_VIEW: &str = "strata view";

/// A catalog change of a DDL statement, published once it commits: at once, or at the COMMIT of
/// the client's block, whose statements alone see it until then (D58).
#[derive(Clone, Debug)]
pub enum Change {
    /// A table created or altered, with the provider the block's statements read it through.
    Put(Arc<DistributedTable>),
    /// A view created or replaced, likewise.
    View(ViewDef, Arc<dyn TableProvider>),
    /// A table or view dropped.
    Remove(String),
    /// Roles changed (roles.rs): the roles as the block's statements see them since.
    Auth(Arc<crate::roles::Auth>),
}

/// The transactions a DDL statement writes in: meta's and every leaf's, its own, or those of
/// the client's block (D58).
pub(crate) enum Txs<'a> {
    Own {
        meta: Box<Tx>,
        leaves: HashMap<usize, Tx>,
        /// Changes besides the statement's own (`change`): the views a CASCADE dropped.
        extra: std::sync::Mutex<Vec<Change>>,
    },
    Block {
        meta: &'a Tx,
        leaves: &'a [Tx],
        block: &'a TxBlock,
    },
}

/// Partitions by the leaf that hosts them.
pub(crate) type Groups = Vec<(usize, Vec<usize>)>;

impl<'a> Txs<'a> {
    pub(crate) async fn begin(state: &State, block: Option<&'a TxBlock>) -> Result<(Self, Groups)> {
        Ok(match block {
            None => {
                let meta = begin_meta(state).await?;
                let groups = state
                    .cluster
                    .group_by_leaf(0..state.cluster.partition_count());
                let leaves = leaf_transactions(state, &groups).await?;
                let leaves = groups.iter().map(|(leaf, _)| *leaf).zip(leaves).collect();
                (
                    Txs::Own {
                        meta: Box::new(meta),
                        leaves,
                        extra: Default::default(),
                    },
                    groups,
                )
            }
            Some(block) => {
                let meta = block.meta(begin_meta(state)).await?;
                // begin_meta reloaded the map; the block's transactions must have seen it.
                let map = state.cluster.map();
                let groups = map.group_by_leaf(0..map.len());
                let leaves = block.every_leaf(&map).await?;
                (
                    Txs::Block {
                        meta,
                        leaves,
                        block,
                    },
                    groups,
                )
            }
        })
    }

    pub(crate) fn meta(&self) -> &Client {
        match self {
            Txs::Own { meta, .. } => meta.client(),
            Txs::Block { meta, .. } => meta.client(),
        }
    }

    pub(crate) fn leaf(&self, leaf: usize) -> &Client {
        match self {
            Txs::Own { leaves, .. } => leaves[&leaf].client(),
            Txs::Block { leaves, .. } => leaves[leaf].client(),
        }
    }

    /// The tables as the statement sees them: meta's, with what its block changed.
    pub(crate) async fn tables(&self) -> Result<Vec<TableDef>> {
        Meta::tables(self.meta()).await
    }

    /// Records `change` alongside the one `finish` publishes: published once the statement's
    /// own transactions commit, or by the block's COMMIT.
    pub(crate) fn change(&self, change: Change) {
        match self {
            Txs::Own { extra, .. } => extra.lock().expect("extra is never poisoned").push(change),
            Txs::Block { block, .. } => block.change(change),
        }
    }

    /// Commits the statement's own transactions and publishes `change`, or leaves both to the
    /// block's COMMIT.
    pub(crate) async fn finish(self, state: &State, change: Option<Change>) -> Result<()> {
        match self {
            Txs::Own {
                meta,
                leaves,
                extra,
            } => {
                let mut txs: Vec<Tx> = leaves.into_values().collect();
                txs.push(*meta);
                state.coordinator.commit(txs).await?;
                let mut changes = extra.into_inner().expect("extra is never poisoned");
                changes.extend(change);
                state.catalog_apply(changes).await
            }
            Txs::Block { block, .. } => {
                if let Some(change) = change {
                    block.change(change);
                }
                Ok(())
            }
        }
    }
}

/// How deep an expression nests, at most, in a statement strata parses.
pub const RECURSION_LIMIT: usize = 1000;

/// How many operators one chain of them (`1 + 1 + …`) has, at most, `::` aside (RECURSION_LIMIT):
/// Postgres 17's top-level SELECT ran 4224 terms of `+`, `*` and `||` and refused 4225 (stack
/// depth, 54001); of numeric `+`, 4223.
pub const CHAIN_LIMIT: usize = 4223;

/// Parses `sql` as Postgres SQL, and SingleStore's `CREATE REFERENCE TABLE`, which sqlparser does
/// not know: the word REFERENCE is left out of the tokens and the CREATE TABLE gets the REFERENCE
/// option. COPY's options, which sqlparser does not know all of, are carried in the tokens too
/// (copy::carry_options). The tokens are parsed as they are; written back to
/// text, string literals would lose their escaping.
pub fn parse(sql: &str) -> Result<Vec<Statement>, ParserError> {
    let dialect = PostgreSqlDialect {};
    let lower = sql.to_ascii_lowercase();
    if ![
        "reference",
        "copy",
        "<+>",
        "fetch",
        "move",
        "create",
        "rename",
        "alter",
        "drop",
        "grant",
        "revoke",
        "reassign",
        "authorization",
    ]
    .iter()
    .any(|w| lower.contains(w))
    {
        return Parser::new(&dialect)
            .with_recursion_limit(RECURSION_LIMIT)
            .with_chain_limit(CHAIN_LIMIT)
            .try_with_sql(sql)?
            .parse_statements();
    }
    let mut tokens = Tokenizer::new(&dialect, sql).tokenize_with_location()?;
    // pgvector's `<+>`, which Postgres reads as one operator and sqlparser as `<` then `+`, `>`.
    let mut j = 0;
    while j + 1 < tokens.len() {
        let merged = match (&tokens[j].token, &tokens[j + 1].token, tokens.get(j + 2)) {
            (Token::Lt, Token::Plus, Some(t)) if t.token == Token::Gt => 3,
            (Token::Lt, Token::CustomBinaryOperator(op), _) if op == "+>" => 2,
            _ => 1,
        };
        if merged > 1 {
            tokens[j].token = Token::CustomBinaryOperator("<+>".to_owned());
            tokens.drain(j + 1..j + merged);
        }
        j += 1;
    }
    let word = |t: &TokenWithSpan, text: &str| matches!(&t.token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(text));
    // Statements as parse_statements counts them: empty ones between semicolons are skipped.
    let (mut statement, mut started, mut marked) = (0, false, Vec::new());
    // FETCH and MOVE, parsed here (cursor::parse) and parsed by sqlparser as a stand-in.
    let mut fetches = Vec::new();
    let mut ctas = Vec::new();
    let mut views = Vec::new();
    // Role statements (roles.rs), each by a SET stand-in carrying its text.
    let mut roles = Vec::new();
    // SET [LOCAL] SESSION AUTHORIZATION, as sqlparser parses it without LOCAL, and its scope.
    let mut authorizations = Vec::new();
    let mut i = 0;
    while i < tokens.len() {
        match tokens[i].token {
            Token::Whitespace(_) => {}
            Token::SemiColon if started => {
                statement += 1;
                started = false;
            }
            Token::SemiColon => {}
            _ if started => {}
            _ => {
                started = true;
                let words: Vec<usize> = (i..tokens.len())
                    .filter(|&j| !matches!(tokens[j].token, Token::Whitespace(_)))
                    .take(3)
                    .collect();
                if let [create, reference, table] = words[..]
                    && word(&tokens[create], "create")
                    && word(&tokens[reference], "reference")
                    && word(&tokens[table], "table")
                {
                    tokens.remove(reference);
                    marked.push(statement);
                }
                if word(&tokens[i], "copy") {
                    crate::copy::carry_options(&mut tokens, i);
                }
                // ALTER VIEW ... RENAME and OWNER TO, which sqlparser does not know: ALTER TABLE
                // does both to a view as well in Postgres (alter_view).
                if let [alter, view, ..] = words[..]
                    && word(&tokens[alter], "alter")
                    && word(&tokens[view], "view")
                    && (view..tokens.len())
                        .take_while(|&j| tokens[j].token != Token::SemiColon)
                        .any(|j| word(&tokens[j], "rename") || word(&tokens[j], "owner"))
                {
                    tokens[view].token = Token::make_keyword("TABLE");
                    views.push(statement);
                }
                if word(&tokens[i], "create")
                    && let Some(found) = ctas_tokens(&mut tokens, i)
                {
                    ctas.push((statement, found));
                }
                let end = (i..tokens.len())
                    .find(|&j| tokens[j].token == Token::SemiColon)
                    .unwrap_or(tokens.len());
                let all: Vec<&TokenWithSpan> = tokens[i..end]
                    .iter()
                    .filter(|t| !matches!(t.token, Token::Whitespace(_)))
                    .collect();
                if crate::roles::is_role_statement(&all) {
                    crate::roles::check(&all)?;
                    let from = byte_offset(sql, tokens[i].span.start);
                    let to = tokens
                        .get(end)
                        .map_or(sql.len(), |t| byte_offset(sql, t.span.start));
                    roles.push((statement, sql[from..to].trim_end().to_owned()));
                    let stand_in =
                        Tokenizer::new(&dialect, "SET x = 1").tokenize_with_location()?;
                    tokens.splice(i..end, stand_in);
                    i += 1;
                    continue;
                }
                // RESET SESSION AUTHORIZATION, which sqlparser does not know, as RESET of the
                // parameter.
                if let [first, session, authorization, ..] = all[..]
                    && word(first, "reset")
                    && word(session, "session")
                    && word(authorization, "authorization")
                    && all.len() == 3
                {
                    let stand_in = Tokenizer::new(&dialect, "RESET session_authorization")
                        .tokenize_with_location()?;
                    tokens.splice(i..end, stand_in);
                    i += 1;
                    continue;
                }
                if let [first, local, session, authorization, ..] = all[..]
                    && word(first, "set")
                    && word(local, "local")
                    && word(session, "session")
                    && word(authorization, "authorization")
                {
                    let local = tokens[i..end]
                        .iter()
                        .position(|t| word(t, "local"))
                        .map(|j| i + j);
                    if let Some(local) = local {
                        tokens.remove(local);
                        authorizations.push(statement);
                    }
                }
                if word(&tokens[i], "fetch") || word(&tokens[i], "move") {
                    let end = (i..tokens.len())
                        .find(|&j| tokens[j].token == Token::SemiColon)
                        .unwrap_or(tokens.len());
                    let words: Vec<Token> = tokens[i..end]
                        .iter()
                        .filter(|t| !matches!(t.token, Token::Whitespace(_)))
                        .map(|t| t.token.clone())
                        .collect();
                    fetches.push((statement, crate::cursor::parse(&words)?));
                    let stand_in =
                        Tokenizer::new(&dialect, "FETCH NEXT FROM c").tokenize_with_location()?;
                    tokens.splice(i..end, stand_in);
                }
            }
        }
        i += 1;
    }
    // sqlparser's default limit, 50, refuses conditions Postgres runs (an ORM's nested ANDs and
    // ORs); its recursion and DataFusion's grow the stack as they go.
    let mut statements = Parser::new(&dialect)
        .with_recursion_limit(RECURSION_LIMIT)
        .with_chain_limit(CHAIN_LIMIT)
        .with_tokens_with_locations(tokens)
        .parse_statements()?;
    for (k, fetch) in fetches {
        if let Some(statement) = statements.get_mut(k) {
            *statement = fetch;
        }
    }
    for (k, text) in roles {
        if let Some(statement) = statements.get_mut(k) {
            *statement = crate::roles::stand_in(&text);
        }
    }
    for k in authorizations {
        if let Some(Statement::Set(Set::SetSessionAuthorization(param))) = statements.get_mut(k) {
            param.scope = ContextModifier::Local;
        }
    }
    for k in marked {
        let Some(Statement::CreateTable(create)) = statements.get_mut(k) else {
            return Err(ParserError::ParserError(
                "CREATE REFERENCE TABLE did not parse as one".to_owned(),
            ));
        };
        mark(create, REFERENCE)?;
    }
    for k in views {
        let Some(Statement::AlterTable(alter)) = statements.get_mut(k) else {
            return Err(ParserError::ParserError(
                "ALTER VIEW did not parse as ALTER TABLE".to_owned(),
            ));
        };
        alter.on_cluster = Some(Ident::new(ALTER_VIEW));
    }
    for (k, (columns, no_data)) in ctas {
        let Some(Statement::CreateTable(create)) = statements.get_mut(k) else {
            return Err(ParserError::ParserError(
                "CREATE TABLE AS did not parse as one".to_owned(),
            ));
        };
        if create.query.is_none() {
            return Err(ParserError::ParserError(
                "column names without types, or WITH [NO] DATA, outside CREATE TABLE AS".to_owned(),
            ));
        }
        create.columns = columns
            .into_iter()
            .map(|name| ColumnDef {
                name,
                data_type: DataType::Unspecified,
                options: Vec::new(),
            })
            .collect();
        if no_data {
            mark(create, NO_DATA)?;
        }
    }
    Ok(statements)
}

/// The byte offset in `sql` of a token's `at`, whose column counts characters.
fn byte_offset(sql: &str, at: Location) -> usize {
    let mut line_start = 0;
    for _ in 1..at.line {
        line_start += sql[line_start..]
            .find('\n')
            .map_or(sql.len() - line_start, |n| n + 1);
    }
    sql[line_start..]
        .char_indices()
        .nth(at.column.saturating_sub(1) as usize)
        .map_or(sql.len(), |(n, _)| line_start + n)
}

/// Adds the WITH option `key` with which `parse` carries what sqlparser does not know.
fn mark(create: &mut CreateTable, key: &str) -> Result<(), ParserError> {
    let option = SqlOption::KeyValue {
        key: Ident::new(key),
        value: Expr::value(Value::Boolean(true)),
    };
    match &mut create.table_options {
        CreateTableOptions::With(list) => list.push(option),
        options @ CreateTableOptions::None => *options = CreateTableOptions::With(vec![option]),
        _ => {
            return Err(ParserError::ParserError(
                "table options other than WITH (...) are not supported".to_owned(),
            ));
        }
    }
    Ok(())
}

/// Whether `create` carries `parse`'s mark `key`, which it takes out.
pub fn take_mark(create: &mut CreateTable, key: &str) -> bool {
    let CreateTableOptions::With(list) = &mut create.table_options else {
        return false;
    };
    let before = list.len();
    list.retain(|o| !matches!(o, SqlOption::KeyValue { key: k, .. } if k.quote_style.is_none() && k.value == key));
    let (marked, empty) = (before != list.len(), list.is_empty());
    if empty {
        create.table_options = CreateTableOptions::None;
    }
    marked
}

/// For the CREATE TABLE statement at `create`, what sqlparser does not parse of Postgres's CREATE
/// TABLE AS, taken out of the tokens: the column names after the table's (`CREATE TABLE t (a, b)
/// AS …`) and a closing WITH [NO] DATA, which is true for NO DATA. `None` for other statements.
fn ctas_tokens(tokens: &mut Vec<TokenWithSpan>, create: usize) -> Option<(Vec<Ident>, bool)> {
    let next = |tokens: &[TokenWithSpan], from: usize| {
        (from..tokens.len()).find(|&j| !matches!(tokens[j].token, Token::Whitespace(_)))
    };
    let word = |t: &TokenWithSpan, text: &str| matches!(&t.token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(text));
    let mut j = next(tokens, create + 1)?;
    while ["temp", "temporary", "unlogged", "global", "local"]
        .iter()
        .any(|w| word(&tokens[j], w))
    {
        j = next(tokens, j + 1)?;
    }
    if !word(&tokens[j], "table") {
        return None;
    }
    j = next(tokens, j + 1)?;
    if word(&tokens[j], "if") {
        j = next(tokens, next(tokens, next(tokens, j + 1)? + 1)? + 1)?;
    }
    // The name, perhaps qualified.
    loop {
        if !matches!(tokens[j].token, Token::Word(_)) {
            return None;
        }
        j = next(tokens, j + 1)?;
        if tokens[j].token != Token::Period {
            break;
        }
        j = next(tokens, j + 1)?;
    }
    let mut columns = Vec::new();
    if tokens[j].token == Token::LParen {
        let open = j;
        // Names alone, which no CREATE TABLE but CREATE TABLE AS has: a column definition has a
        // type, a constraint or LIKE more than one word.
        let close = loop {
            j = next(tokens, j + 1)?;
            let Token::Word(w) = &tokens[j].token else {
                return None;
            };
            let ident = Ident {
                value: w.value.clone(),
                quote_style: w.quote_style,
                span: tokens[j].span,
            };
            j = next(tokens, j + 1)?;
            columns.push(ident);
            match tokens[j].token {
                Token::Comma => {}
                Token::RParen => break j,
                _ => return None,
            }
        };
        let after = next(tokens, close + 1)?;
        if !word(&tokens[after], "as") && !word(&tokens[after], "with") {
            return None;
        }
        tokens.drain(open..=close);
    }
    let end = (create..tokens.len())
        .find(|&k| tokens[k].token == Token::SemiColon)
        .unwrap_or(tokens.len());
    let last: Vec<usize> = (create..end)
        .rev()
        .filter(|&k| !matches!(tokens[k].token, Token::Whitespace(_)))
        .take(3)
        .collect();
    let no_data = match last[..] {
        [data, no, with]
            if word(&tokens[with], "with")
                && word(&tokens[no], "no")
                && word(&tokens[data], "data") =>
        {
            tokens.drain(with..=data);
            Some(true)
        }
        [data, with, ..] if word(&tokens[with], "with") && word(&tokens[data], "data") => {
            tokens.drain(with..=data);
            Some(false)
        }
        _ => None,
    };
    (!columns.is_empty() || no_data.is_some()).then(|| (columns, no_data.unwrap_or(false)))
}

/// Whether it created the table: not when IF NOT EXISTS found one.
pub async fn create_table(
    state: &State,
    block: Option<&TxBlock>,
    mut create: CreateTable,
) -> Result<bool> {
    let name = simple_name(&mut create.name)?;
    ensure!(
        !create.temporary && !create.external,
        Refusal::unsupported("TEMPORARY and EXTERNAL tables are not supported")
    );
    ensure!(
        create.query.is_none() && create.like.is_none() && create.clone.is_none(),
        Refusal::unsupported("CREATE TABLE LIKE / CLONE are not supported")
    );
    ensure!(
        !create.or_replace,
        Refusal::unsupported("CREATE OR REPLACE TABLE is not supported")
    );
    let options = take_options(&mut create.table_options)?;
    if options.reference {
        ensure!(
            options.shard_key.is_none(),
            "a reference table has no shard key: every partition holds all of its rows"
        );
        ensure!(
            !options.columnstore,
            Refusal::unsupported("columnstore reference tables are not supported")
        );
    }
    let mut generated = HashMap::new();
    for column in &mut create.columns {
        generated.insert(column_name(&column.name), take_generated(column)?);
    }
    for column in &mut create.columns {
        collate(column)?;
    }
    let (txs, groups) = Txs::begin(state, block).await?;
    // Meta's tables, not this aggregator's catalog: another aggregator may have created or dropped
    // the table since, and the block this one.
    if txs.tables().await?.iter().any(|d| d.name == name) {
        if create.if_not_exists {
            raise_notice(
                format!("relation \"{name}\" already exists, skipping"),
                None,
            );
            return Ok(false);
        }
        bail!(Refusal::duplicate_table(&name));
    }
    if Meta::views(txs.meta())
        .await?
        .iter()
        .any(|v| v.name == name)
    {
        if create.if_not_exists {
            raise_notice(
                format!("relation \"{name}\" already exists, skipping"),
                None,
            );
            return Ok(false);
        }
        bail!(Refusal::new(
            "42P07",
            format!("relation \"{name}\" already exists")
        ));
    }
    // A table's row type takes its name, as Postgres's heap_create_with_catalog checks.
    crate::udt::claim(txs.meta(), &name, true).await?;
    // Postgres resolves names through search_path, so the user's DDL runs unchanged per partition.
    let ddl = create.to_string();
    let incarnation = state.meta.next_incarnation().await?;

    let (first_leaf, first) = (groups[0].0, groups[0].1[0]);
    for (leaf, partitions) in &groups {
        let tx = txs.leaf(*leaf);
        for &p in partitions {
            tx.batch_execute(&format!(
                "SET LOCAL search_path TO {}; {ddl}",
                schema_name(p)
            ))
            .await
            .with_context(|| format!("create {name} in partition {p}"))?;
        }
        tx.execute(
            "INSERT INTO strata.tables (name, incarnation) VALUES ($1, $2)",
            &[&name, &incarnation],
        )
        .await?;
    }
    // Every partition ran the same DDL, so the first one is representative.
    let def = read_definition(
        txs.leaf(first_leaf),
        first,
        &name,
        &options,
        &generated,
        incarnation,
    )
    .await?;
    check_foreign_keys(txs.leaf(first_leaf), first, &def, &txs.tables().await?).await?;
    for column in &def.columns {
        if let Some(sql) = &column.default {
            default_value(&state.ctx, column.ty, sql)
                .await
                .with_context(|| format!("column {}: DEFAULT {sql}", column.name))?;
        }
    }

    let mut ddl = ddl;
    if def.columnstore {
        let keys = columnstore_keys(txs.leaf(first_leaf), first, &name).await?;
        if !keys.is_empty() {
            for (leaf, partitions) in &groups {
                for &p in partitions {
                    txs.leaf(*leaf)
                        .batch_execute(&format!(
                            "SET LOCAL search_path TO {}; {keys}",
                            schema_name(p)
                        ))
                        .await
                        .with_context(|| format!("create {name}'s keys in partition {p}"))?;
                }
            }
            // A rebalance rebuilds the partition from this DDL (D26).
            ddl = format!("{ddl}; {keys}");
        }
    }

    Meta::insert_table(txs.meta(), &def, &ddl).await?;
    txs.change(crate::privileges::owned(txs.meta(), def.created).await?);
    txs.finish(state, Some(Change::Put(state.provider(def)?)))
        .await?;
    Ok(true)
}

/// `SELECT … INTO t …` as the `CREATE TABLE t AS SELECT …` it means; other statements as they are.
pub fn select_into(statement: Statement) -> Result<Statement> {
    let Statement::Query(mut query) = statement else {
        return Ok(statement);
    };
    let SetExpr::Select(select) = query.body.as_mut() else {
        return Ok(Statement::Query(query));
    };
    let Some(into) = select.into.take() else {
        return Ok(Statement::Query(query));
    };
    ensure!(
        !into.temporary && !into.unlogged,
        Refusal::unsupported("SELECT INTO TEMPORARY or UNLOGGED is not supported")
    );
    Ok(Statement::CreateTable(
        CreateTableBuilder::new(into.name)
            .query(Some(query))
            .build(),
    ))
}

/// The columns CREATE TABLE AS gives its table: the query's `schema`, named by the column list
/// if it has one, typed as Postgres would type them, a time's, timestamp's or interval's modifier
/// the query's (`typmods`, pgcatalog column_typmods). Those of the shard key are NOT NULL, as
/// strata needs; Postgres has none.
pub fn query_columns(create: &mut CreateTable, schema: &Schema, typmods: &[i32]) -> Result<()> {
    ensure!(
        create.columns.len() <= schema.fields().len(),
        Refusal::new("42601", "too many column names were specified")
    );
    let shard_key = match &create.table_options {
        CreateTableOptions::With(options) => options
            .iter()
            .find_map(|o| match o {
                SqlOption::KeyValue { key, value }
                    if key.value.eq_ignore_ascii_case("shard_key") =>
                {
                    Some(option_columns("shard_key", value.clone()))
                }
                _ => None,
            })
            .transpose()?
            .unwrap_or_default(),
        _ => Vec::new(),
    };
    let named = std::mem::take(&mut create.columns);
    for (i, field) in schema.fields().iter().enumerate() {
        let name = match named.get(i) {
            Some(column) => column.name.clone(),
            None => Ident::with_quote('"', crate::names::display(field.name())),
        };
        ensure!(
            !create
                .columns
                .iter()
                .any(|c| column_name(&c.name) == column_name(&name)),
            Refusal::new(
                "42701",
                format!("column \"{}\" specified more than once", column_name(&name))
            )
        );
        // An oid alias type's value, its oid or (relations.rs reg_names) its name: a column of
        // the type, as Postgres's CTAS makes.
        // Their arrays' names, which a column would keep as text: refused, as a declared one is.
        use datafusion::arrow::datatypes::DataType as Arrow;
        if let Arrow::List(_) = field.data_type()
            && let Some(reg) =
                crate::pgcatalog::reg_of(&field.as_ref().clone().with_data_type(Arrow::Utf8))
        {
            bail!(PgType::unsupported(
                &column_name(&name),
                &format!("{}[]", reg.name())
            ));
        }
        let ty = match crate::pgcatalog::reg_of(field) {
            Some(reg) => PgType::Reg(reg),
            None => PgType::of_field(field).ok_or_else(|| {
                PgType::unsupported(&column_name(&name), &field.data_type().to_string())
            })?,
        };
        let mut options = Vec::new();
        if shard_key.contains(&column_name(&name)) {
            options.push(ColumnOptionDef {
                name: None,
                option: ColumnOption::NotNull,
            });
        }
        create.columns.push(ColumnDef {
            name,
            // A domain's value makes a column of the domain, as Postgres's CTAS does.
            data_type: match crate::domains::of_field(field) {
                Some(oid) => DataType::Custom(
                    ObjectName::from(vec![Ident::with_quote(
                        '"',
                        crate::domains::leaf_name(i64::from(oid)),
                    )]),
                    Vec::new(),
                ),
                None => with_typmod(sql_type(ty), typmods.get(i).copied().unwrap_or(-1)),
            },
            options,
        });
    }
    Ok(())
}

/// `ty`, a time, timestamp, interval or numeric or an array of one, of the modifier `typmod` (-1
/// for none): time(p), timestamp(p), interval's fields over its precision, numeric(p,s) where its
/// PgType has none. Others are as they are, varchar's modifier its PgType's.
fn with_typmod(ty: DataType, typmod: i32) -> DataType {
    use datafusion::sql::sqlparser::ast::IntervalFields as F;
    match ty {
        _ if typmod < 0 => ty,
        DataType::Array(ArrayElemTypeDef::SquareBracket(element, size)) => DataType::Array(
            ArrayElemTypeDef::SquareBracket(Box::new(with_typmod(*element, typmod)), size),
        ),
        DataType::Time(None, zone) => DataType::Time(Some(typmod as u64), zone),
        DataType::Timestamp(None, zone) => DataType::Timestamp(Some(typmod as u64), zone),
        // numeric's text (an ARRAY[...] of numeric(p,s)s): ((p << 16) | s) + 4.
        DataType::Numeric(ExactNumberInfo::None) => {
            DataType::Numeric(ExactNumberInfo::PrecisionAndScale(
                ((typmod - 4) >> 16) as u64,
                i64::from((typmod - 4) & 0xffff),
            ))
        }
        DataType::Interval { .. } => DataType::Interval {
            fields: match crate::pgcatalog::interval_fields(i64::from(typmod)) {
                Some("YEAR") => Some(F::Year),
                Some("MONTH") => Some(F::Month),
                Some("DAY") => Some(F::Day),
                Some("HOUR") => Some(F::Hour),
                Some("MINUTE") => Some(F::Minute),
                Some("SECOND") => Some(F::Second),
                Some("YEAR TO MONTH") => Some(F::YearToMonth),
                Some("DAY TO HOUR") => Some(F::DayToHour),
                Some("DAY TO MINUTE") => Some(F::DayToMinute),
                Some("DAY TO SECOND") => Some(F::DayToSecond),
                Some("HOUR TO MINUTE") => Some(F::HourToMinute),
                Some("HOUR TO SECOND") => Some(F::HourToSecond),
                Some("MINUTE TO SECOND") => Some(F::MinuteToSecond),
                _ => None,
            },
            precision: (typmod & 0xffff != 0xffff).then_some((typmod & 0xffff) as u64),
        },
        ty => ty,
    }
}

/// How CREATE TABLE spells `ty`.
fn sql_type(ty: PgType) -> DataType {
    match ty {
        PgType::Int2 => DataType::SmallInt(None),
        PgType::Int4 => DataType::Integer(None),
        PgType::Int8 => DataType::BigInt(None),
        PgType::Float4 => DataType::Real,
        PgType::Float8 => DataType::DoublePrecision,
        PgType::Text => DataType::Text,
        PgType::Varchar { len } => {
            DataType::Varchar(len.map(|length| CharacterLength::IntegerLength {
                length: u64::from(length),
                unit: None,
            }))
        }
        PgType::Bpchar { len: Some(length) } => {
            DataType::Char(Some(CharacterLength::IntegerLength {
                length: u64::from(length),
                unit: None,
            }))
        }
        PgType::Bpchar { len: None } => {
            DataType::Custom(ObjectName::from(vec![Ident::new("bpchar")]), vec![])
        }
        PgType::Name => DataType::Custom(ObjectName::from(vec![Ident::new("name")]), vec![]),
        PgType::Bool => DataType::Boolean,
        PgType::Date => DataType::Date,
        PgType::Timestamp => DataType::Timestamp(None, TimezoneInfo::None),
        PgType::TimestampTz => DataType::Timestamp(None, TimezoneInfo::WithTimeZone),
        PgType::Time => DataType::Time(None, TimezoneInfo::None),
        PgType::Timetz => DataType::Time(None, TimezoneInfo::Tz),
        PgType::Interval => DataType::Interval {
            fields: None,
            precision: None,
        },
        PgType::Numeric { precision, scale } => DataType::Numeric(
            ExactNumberInfo::PrecisionAndScale(u64::from(precision), i64::from(scale)),
        ),
        PgType::NumericText { typmod } => DataType::Numeric(match typmod {
            Some((precision, scale)) => {
                ExactNumberInfo::PrecisionAndScale(u64::from(precision), i64::from(scale))
            }
            None => ExactNumberInfo::None,
        }),
        PgType::Jsonb => DataType::JSONB,
        PgType::Vector { dims } => DataType::Custom(
            ObjectName::from(vec![Ident::new("vector")]),
            vec![dims.to_string()],
        ),
        PgType::Uuid => DataType::Uuid,
        PgType::Json => DataType::JSON,
        PgType::Jsonpath => {
            DataType::Custom(ObjectName::from(vec![Ident::new("jsonpath")]), vec![])
        }
        PgType::Bytea => DataType::Bytea,
        PgType::Xml => DataType::Custom(ObjectName::from(vec![Ident::new("xml")]), vec![]),
        PgType::Geo(g) => DataType::Custom(ObjectName::from(vec![Ident::new(g.name())]), vec![]),
        PgType::Tsvector => {
            DataType::Custom(ObjectName::from(vec![Ident::new("tsvector")]), vec![])
        }
        PgType::Tsquery => DataType::Custom(ObjectName::from(vec![Ident::new("tsquery")]), vec![]),
        PgType::Range(sub) => {
            DataType::Custom(ObjectName::from(vec![Ident::new(sub.name())]), vec![])
        }
        // The leaves' domain, in the partition's schema.
        PgType::Enum { oid } => DataType::Custom(
            ObjectName::from(vec![Ident::with_quote(
                '"',
                crate::udt::leaf_name(i64::from(oid)),
            )]),
            vec![],
        ),
        PgType::Composite { oid } => DataType::Custom(
            ObjectName::from(vec![Ident::with_quote(
                '"',
                crate::composite::leaf_name(i64::from(oid)),
            )]),
            vec![],
        ),
        PgType::Oid => DataType::Custom(ObjectName::from(vec![Ident::new("oid")]), vec![]),
        // The leaves' domain over oid (cluster.rs LEAF_SCHEMA).
        PgType::Reg(reg) => DataType::Custom(
            ObjectName::from(vec![Ident::new("strata"), Ident::new(reg.name())]),
            vec![],
        ),
        PgType::Money => DataType::Custom(ObjectName::from(vec![Ident::new("money")]), vec![]),
        PgType::Macaddr => DataType::Custom(ObjectName::from(vec![Ident::new("macaddr")]), vec![]),
        PgType::Macaddr8 => {
            DataType::Custom(ObjectName::from(vec![Ident::new("macaddr8")]), vec![])
        }
        PgType::Inet => DataType::Custom(ObjectName::from(vec![Ident::new("inet")]), vec![]),
        PgType::Cidr => DataType::Custom(ObjectName::from(vec![Ident::new("cidr")]), vec![]),
        PgType::Bit { len: Some(len) } => DataType::Bit(Some(u64::from(len))),
        // Quoted: `bit` alone is bit(1); `"bit"` is a bit string of any length, as CREATE TABLE
        // AS gives `B'101'`'s column.
        PgType::Bit { len: None } => DataType::Custom(
            ObjectName::from(vec![Ident::with_quote('"', "bit")]),
            vec![],
        ),
        PgType::Varbit { len } => DataType::VarBit(len.map(u64::from)),
        // Quoted: `char` alone is character(1).
        PgType::Char => DataType::Custom(
            ObjectName::from(vec![Ident::with_quote('"', "char")]),
            vec![],
        ),
        PgType::Array(element, ndims) => {
            let mut ty = sql_type(element.ty());
            for _ in 0..ndims {
                ty = DataType::Array(ArrayElemTypeDef::SquareBracket(Box::new(ty), None));
            }
            ty
        }
    }
}

/// DataFusion orders text by bytes, and the leaves evaluate pushed comparisons. The builtin
/// C.UTF-8 collation (Postgres 17) orders the same way and, unlike "C", keeps Unicode case mapping
/// for lower() and ILIKE. read_definition checks that every text column got it.
pub(crate) fn collate(column: &mut ColumnDef) -> Result<()> {
    ensure!(
        !column
            .options
            .iter()
            .any(|o| matches!(o.option, ColumnOption::Collation(_))),
        Refusal::unsupported(format!("column {}: COLLATE is not supported", column.name))
    );
    // A length under 1, or a type Postgres has not, refused here, at the type after the
    // column's name: the leaf's refusal points into the text it was sent, COLLATE added.
    let planned = TypePlanner::plan_type_field(&crate::types::PgTypePlanner, &column.data_type);
    if let Err(DataFusionError::External(e)) = planned
        && let Ok(refusal) = e.downcast::<Refusal>()
    {
        let end = column.name.span.end;
        return Err(refusal.from((end.line, end.column)).into());
    }
    leaf_type(&mut column.data_type)?;
    if textual(&column.data_type) {
        let collation = ObjectName::from(vec![Ident::new(TEXT_COLLATION)]);
        column.options.insert(
            0,
            ColumnOptionDef {
                name: None,
                option: ColumnOption::Collation(collation),
            },
        );
    }
    Ok(())
}

/// A user's type, or an array of it, named as the leaves name it: its domain (udt.rs), which the
/// leaves know in every partition schema.
pub(crate) fn leaf_type(data_type: &mut DataType) -> Result<()> {
    match data_type {
        DataType::Regclass => *data_type = sql_type(PgType::Reg(crate::types::Reg::Class)),
        DataType::Custom(name, _) if let Some(reg) = reg_type(name) => {
            *data_type = sql_type(PgType::Reg(reg));
        }
        DataType::Custom(name, modifiers) => {
            if let Some(oid) = crate::domains::named(name, modifiers)? {
                crate::domains::check_usage(oid)?;
                *data_type = DataType::Custom(
                    ObjectName::from(vec![Ident::with_quote(
                        '"',
                        crate::domains::leaf_name(i64::from(oid)),
                    )]),
                    Vec::new(),
                );
            } else if let Some(ty) = crate::udt::planned_type(name, modifiers)? {
                // BuildDescForRelation's aclcheck of each column's type; an array's is its
                // element's.
                if let PgType::Enum { oid }
                | PgType::Composite { oid }
                | PgType::Array(crate::types::Element::Enum { oid }, _) = ty
                {
                    use crate::privileges::{Class, USAGE, object_mask};
                    let auth = crate::roles::current();
                    let user = crate::roles::current_user_oid(&auth)?;
                    let object = auth.object(Class::Type, i64::from(oid));
                    ensure!(
                        object_mask(&auth, user, Class::Type, &object, USAGE, false) != 0,
                        Refusal::new(
                            "42501",
                            format!("permission denied for type {}", crate::udt::type_name(oid))
                        )
                    );
                }
                *data_type = sql_type(ty);
            }
        }
        DataType::Array(
            ArrayElemTypeDef::SquareBracket(element, _)
            | ArrayElemTypeDef::AngleBracket(element)
            | ArrayElemTypeDef::Parenthesis(element),
        ) => {
            if let DataType::Custom(name, modifiers) = element.as_ref() {
                ensure!(
                    crate::domains::named(name, modifiers)?.is_none(),
                    Refusal::unsupported("arrays of domains are not supported")
                );
            }
            leaf_type(element)?
        }
        _ => {}
    }
    Ok(())
}

/// The oid alias type `name` names, unqualified or in pg_catalog.
fn reg_type(name: &ObjectName) -> Option<crate::types::Reg> {
    let parts: Vec<String> = (name.0.iter())
        .map(|p| Some(column_name(p.as_ident()?)))
        .collect::<Option<_>>()?;
    match parts.as_slice() {
        [name] => crate::types::Reg::of(name),
        [schema, name] if schema == "pg_catalog" => crate::types::Reg::of(name),
        _ => None,
    }
}

/// The type `data_type` names: a user's type or an array of one as udt.rs plans it, another as
/// the leaf `tx` resolves the name (to_regtype), if strata has it.
async fn type_of(tx: &Client, data_type: &DataType) -> Result<Option<PgType>> {
    let (mut element, mut ndims) = (data_type, 0u8);
    while let DataType::Array(
        ArrayElemTypeDef::SquareBracket(inner, _)
        | ArrayElemTypeDef::AngleBracket(inner)
        | ArrayElemTypeDef::Parenthesis(inner),
    ) = element
    {
        (element, ndims) = (inner, ndims + 1);
    }
    if let DataType::Custom(name, modifiers) = element
        && let Some(ty) = crate::udt::planned_type(name, modifiers)?
    {
        return Ok(match ndims {
            0 => Some(ty),
            n => Element::of(ty).map(|e| PgType::Array(e, n)),
        });
    }
    let typname: Option<String> = tx
        .query_one(
            "SELECT typname::text FROM pg_type WHERE oid = to_regtype($1)",
            &[&data_type.to_string()],
        )
        .await
        .map(|row| row.get(0))
        .unwrap_or_default();
    Ok(typname.as_deref().and_then(PgType::from_typname))
}

/// ALTER COLUMN `column` TYPE `to` of a column of type `was`, one of them an enum, with `using`:
/// the USING the leaves run, a CASE from keys to labels or from labels to keys, and when labels
/// become an enum's, its name and labels, which each value must be one of (enum_in). As Postgres's
/// ATPrepAlterColumnType: the USING is the column cast to a type, or none, and its value must be
/// assignable to `to` (an enum to a string type).
async fn enum_using(
    tx: &Client,
    column: &str,
    was: PgType,
    to: Option<PgType>,
    using: Option<&Expr>,
) -> Result<(Option<Expr>, Option<(String, Vec<String>)>)> {
    let unsupported = || {
        Refusal::unsupported(format!(
            "column {column}: ALTER COLUMN TYPE to or from an enum type takes no USING but the \
             column cast to a type, and no arrays of enums"
        ))
    };
    let Some(to) = to else { bail!(unsupported()) };
    ensure!(
        !matches!(was, PgType::Array(..)) && !matches!(to, PgType::Array(..)),
        unsupported()
    );
    let mut using = using;
    while let Some(Expr::Nested(e)) = using {
        using = Some(e);
    }
    let cast = match using {
        None => None,
        Some(Expr::Cast {
            expr,
            data_type,
            kind,
            ..
        }) => match (expr.as_ref(), type_of(tx, data_type).await?) {
            (Expr::Identifier(i), Some(t)) if column_name(i) == column => {
                // Postgres points at the cast: its `::`, or CAST.
                let point = match kind {
                    datafusion::sql::sqlparser::ast::CastKind::DoubleColon => {
                        crate::server::Point::After("::".to_owned())
                    }
                    _ => crate::server::Point::Before("cast".to_owned()),
                };
                Some((
                    t,
                    data_type,
                    ((i.span.start.line, i.span.start.column), point),
                ))
            }
            _ => bail!(unsupported()),
        },
        Some(_) => bail!(unsupported()),
    };
    let shown = |ty: PgType| match ty {
        PgType::Enum { oid } => crate::enums::type_name(oid),
        ty => crate::pgcatalog::type_name(i64::from(ty.wire().oid())),
    };
    let string = |ty: PgType| {
        matches!(
            ty,
            PgType::Text | PgType::Varchar { .. } | PgType::Bpchar { .. } | PgType::Name
        )
    };
    // The USING's value: an enum casts to itself and to string types, a string type to an enum.
    let value = match cast {
        None => was,
        Some((t, _, _)) if t == was || (enumerated(&was) && string(t)) => t,
        Some((t, _, at)) if enumerated(&was) || (enumerated(&t) && !string(was)) => bail!(
            Refusal::new(
                "42846",
                format!("cannot cast type {} to {}", shown(was), shown(t))
            )
            .at(at.0, at.1)
        ),
        Some((t, _, _)) => t,
    };
    let assignable = value == to || (string(to) && (string(value) || enumerated(&value)));
    if !assignable {
        bail!(match cast {
            None => Refusal::new(
                "42804",
                format!(
                    "column \"{column}\" cannot be cast automatically to type {}",
                    shown(to)
                )
            )
            .hint(format!(
                "You might need to specify \"USING {column}::{}\".",
                shown(to)
            )),
            Some(_) => Refusal::new(
                "42804",
                format!(
                    "result of USING clause for column \"{column}\" cannot be cast automatically \
                     to type {}",
                    shown(to)
                )
            )
            .hint("You might need to add an explicit cast."),
        });
    }
    let quote = |s: &str| format!("'{}'", s.replace('\'', "''"));
    let case = |subject: String, pairs: Vec<(&str, &str)>| match pairs.is_empty() {
        true => "NULL::text".to_owned(),
        false => {
            let arms: Vec<String> = pairs
                .iter()
                .map(|(w, t)| format!("WHEN {} THEN {}", quote(w), quote(t)))
                .collect();
            format!("CASE {subject} {} END", arms.join(" "))
        }
    };
    let expr = |sql: &str| -> Result<Option<Expr>> {
        Ok(Some(
            Parser::new(&PostgreSqlDialect {})
                .try_with_sql(sql)?
                .parse_expr()?,
        ))
    };
    let quoted = quote_ident(column);
    match (was, value) {
        (PgType::Enum { .. }, PgType::Enum { .. }) if to == was => Ok((None, None)),
        (PgType::Enum { oid }, _) => {
            let ty = crate::enums::current(oid)?;
            let labels = ty.labels();
            let pairs = labels
                .iter()
                .map(|l| (l.key.as_str(), l.label.as_str()))
                .collect();
            let labels = case(format!("{quoted}::text"), pairs);
            // A string type's typmod, which an explicit cast truncates to.
            let sql = match cast {
                Some((t, data_type, _)) if string(t) => format!("({labels})::{data_type}"),
                _ => labels,
            };
            Ok((expr(&sql)?, None))
        }
        (_, PgType::Enum { oid }) => {
            let ty = crate::enums::current(oid)?;
            let labels = ty.labels();
            let pairs = labels
                .iter()
                .map(|l| (l.label.as_str(), l.key.as_str()))
                .collect();
            let sql = case(format!("format('%s', {quoted})"), pairs);
            let names = labels.iter().map(|l| l.label.clone()).collect();
            Ok((expr(&sql)?, Some((ty.display(), names))))
        }
        _ => unreachable!("one of the types is an enum"),
    }
}

/// Whether `ty` is an enum or an array of one, whose leaf values are keys (enums.rs).
fn enumerated(ty: &PgType) -> bool {
    matches!(
        ty,
        PgType::Enum { .. } | PgType::Array(crate::types::Element::Enum { .. }, _)
    )
}

/// Text, or an array of it, which collate() gives the collation DataFusion orders by. Not name,
/// whose own collation, C, orders it so too, and which its constants have: another would conflict
/// with theirs (`n > 'x'::name`).
pub(crate) fn textual(data_type: &DataType) -> bool {
    match data_type {
        DataType::Text
        | DataType::Varchar(_)
        | DataType::CharacterVarying(_)
        | DataType::CharVarying(_)
        | DataType::Char(_)
        | DataType::Character(_) => true,
        DataType::Custom(name, _) => {
            name.0.len() == 1
                && name.0[0]
                    .as_ident()
                    .is_some_and(|i| i.value.eq_ignore_ascii_case("bpchar"))
        }
        DataType::Array(
            ArrayElemTypeDef::SquareBracket(element, _)
            | ArrayElemTypeDef::AngleBracket(element)
            | ArrayElemTypeDef::Parenthesis(element),
        ) => textual(element),
        _ => false,
    }
}

/// ALTER TABLE, run in every partition schema as CREATE TABLE is, under a new incarnation: a
/// statement planned with the definition from before fails with 40001 (D16). Segments stay as they
/// are, as they know columns by attnum (Column::attnum): one dropped is no longer read, one renamed
/// is still found, and one added since holds its DEFAULT there, evaluated once by ALTER TABLE as
/// Postgres does (Column::missing). The leaves fill their rows with the value, and drop the
/// DEFAULT, which the aggregator applies from then on (take_generated); SET and DROP DEFAULT
/// change it there alone. On the leaves, SET NOT NULL and CHECK constraints see the heap's rows,
/// and a columnstore table's segments are checked here. A rename carries the views that read the
/// table along, as Postgres's views follow theirs (D64).
pub async fn alter_table(
    state: &State,
    block: Option<&TxBlock>,
    mut alter: AlterTable,
) -> Result<()> {
    let name = simple_name(&mut alter.name)?;
    if is_alter_view(&alter) {
        alter.on_cluster = None;
    }
    ensure!(
        alter.location.is_none() && alter.on_cluster.is_none() && alter.table_type.is_none(),
        Refusal::unsupported(format!("unsupported ALTER TABLE: {alter}"))
    );
    let (txs, groups) = Txs::begin(state, block).await?;
    // Meta's tables: another aggregator may have created, dropped or altered the table since this
    // one loaded its catalog, and the block may have.
    let tables = txs.tables().await?;
    let views = Meta::views(txs.meta()).await?;
    let Some(old) = tables.iter().find(|d| d.name == name).cloned() else {
        if let Some(view) = views.iter().find(|v| v.name == name) {
            crate::privileges::check_owner(view.created, "view", &name)?;
            let view = view.clone();
            return alter_view(state, block, txs, groups, view, &tables, &views, alter).await;
        }
        if alter.if_exists {
            raise_notice(
                format!("relation \"{name}\" does not exist, skipping"),
                None,
            );
            return Ok(());
        }
        bail!(Refusal::undefined_table(&name));
    };
    crate::privileges::check_owner(old.created, "table", &name)?;
    alter_in(state, block, &txs, &groups, &tables, &views, old, alter).await?;
    txs.finish(state, None).await
}

/// DROP TYPE … CASCADE's drop of `columns` of the table `name`, in the statement's transactions:
/// as ALTER TABLE … DROP COLUMN … CASCADE, which the type's owner may do whoever owns the table,
/// as Postgres's deletion of dependent objects does.
pub(crate) async fn drop_columns(
    state: &State,
    block: Option<&TxBlock>,
    txs: &Txs<'_>,
    groups: &Groups,
    name: &str,
    columns: &[String],
) -> Result<()> {
    let tables = txs.tables().await?;
    let views = Meta::views(txs.meta()).await?;
    let old = tables
        .iter()
        .find(|d| d.name == name)
        .cloned()
        .context("a table with a dropped type's column")?;
    let drops: Vec<String> = columns
        .iter()
        .map(|c| format!("DROP COLUMN {} CASCADE", quote_ident(c)))
        .collect();
    let sql = format!("ALTER TABLE {} {}", quote_ident(name), drops.join(", "));
    let Some(Statement::AlterTable(alter)) = parse(&sql)?.pop() else {
        unreachable!("an ALTER TABLE statement");
    };
    alter_in(state, block, txs, groups, &tables, &views, old, alter).await
}

/// ALTER TABLE of the table `old` in `txs`, which commit it: its changes are recorded there.
#[allow(clippy::too_many_arguments)]
async fn alter_in(
    state: &State,
    block: Option<&TxBlock>,
    txs: &Txs<'_>,
    groups: &Groups,
    tables: &[TableDef],
    views: &[ViewDef],
    old: TableDef,
    mut alter: AlterTable,
) -> Result<()> {
    let name = old.name.clone();
    let mut generated: HashMap<String, Generated> = old
        .columns
        .iter()
        .map(|c| {
            let g = Generated {
                default: c.default.clone(),
                auto_increment: c.auto_increment,
            };
            (c.name.clone(), g)
        })
        .collect();
    let operations = std::mem::take(&mut alter.operations);
    ensure!(
        operations.len() == 1
            || !operations.iter().any(|o| matches!(
                o,
                AlterTableOperation::RenameTable { .. } | AlterTableOperation::RenameColumn { .. }
            )),
        Refusal::new(
            "42601",
            "RENAME cannot be combined with other ALTER TABLE operations"
        )
    );
    let (first_leaf, first) = (groups[0].0, groups[0].1[0]);
    // A columnstore table's keys, each in a table of its own (columnstore_keys): (constraint,
    // columns). The operations that change them change those tables, and the trigger function
    // that keeps them is written again.
    let mut keys: Vec<(String, Vec<String>)> = match old.columnstore {
        true => key_tables(txs.leaf(first_leaf), first, &name)
            .await?
            .into_iter()
            .map(|(table, columns)| (table[name.len() + 1..].to_owned(), columns))
            .collect(),
        false => Vec::new(),
    };
    let had_keys = !keys.is_empty();
    let mut key_sql: Vec<String> = Vec::new();
    let undefined_column = |column: &str| {
        Refusal::new(
            "42703",
            format!("column \"{column}\" of relation \"{name}\" does not exist"),
        )
    };
    let serial = |column: &str| {
        Refusal::unsupported(format!(
            "column {column} is a serial or identity column, whose DEFAULT cannot change"
        ))
    };
    let (mut dropped, mut defaults, mut leaf_operations) = (Vec::new(), Vec::new(), Vec::new());
    let (mut not_null, mut checks, mut retyped) = (Vec::new(), false, Vec::new());
    let (mut renamed, mut column_renamed) = (None::<String>, None::<(String, String)>);
    let mut enum_inputs: Vec<(String, String, Vec<String>)> = Vec::new();
    for mut operation in operations {
        match &mut operation {
            AlterTableOperation::AddColumn {
                column_def,
                column_position: None,
                ..
            } => {
                let column = column_name(&column_def.name);
                let g = take_generated(column_def)?;
                ensure!(
                    !g.auto_increment,
                    Refusal::unsupported(format!(
                        "column {column}: ADD COLUMN cannot add a serial or identity column"
                    ))
                );
                // A columnstore table's segments would not have the values the heap computes.
                let generation = |o: &ColumnOption| {
                    !old.columnstore
                        && matches!(
                            o,
                            ColumnOption::Generated {
                                generation_expr: Some(_),
                                ..
                            }
                        )
                };
                ensure!(
                    column_def.options.iter().all(|o| matches!(
                        o.option,
                        ColumnOption::Null | ColumnOption::NotNull
                    ) || generation(&o.option)),
                    Refusal::unsupported(format!(
                        "column {column}: ADD COLUMN takes a type, DEFAULT, NOT NULL, and on a \
                         rowstore table GENERATED ALWAYS AS (...) STORED only"
                    ))
                );
                let not_null = column_def
                    .options
                    .iter()
                    .any(|o| o.option == ColumnOption::NotNull);
                // Without one, rows in segments would hold NULL where Postgres refuses it.
                ensure!(
                    !not_null || g.default.is_some(),
                    Refusal::unsupported(format!(
                        "column {column}: ADD COLUMN ... NOT NULL takes a DEFAULT"
                    ))
                );
                collate(column_def)?;
                if let Some(sql) = &g.default {
                    defaults.push((leaf_operations.len(), column.clone(), sql.clone(), not_null));
                }
                // ADD COLUMN IF NOT EXISTS of a column there: it stays as it is.
                generated.entry(column).or_insert(g);
            }
            AlterTableOperation::DropColumn { column_names, .. } => {
                for column in column_names.iter().map(column_name) {
                    // As Postgres drops the constraints that hold the column.
                    keys.retain(|(constraint, columns)| {
                        if columns.contains(&column) {
                            key_sql.push(format!(
                                "DROP TABLE {}",
                                quote_ident(&format!("{name}:{constraint}"))
                            ));
                        }
                        !columns.contains(&column)
                    });
                    dropped.push(column);
                }
            }
            AlterTableOperation::AlterColumn { column_name: c, op } => {
                let column = column_name(c);
                let Some(g) = generated.get_mut(&column) else {
                    bail!(undefined_column(&column));
                };
                match op {
                    AlterColumnOperation::SetDefault { value } => {
                        ensure!(!g.auto_increment, serial(&column));
                        g.default = Some(value.to_string());
                        continue;
                    }
                    AlterColumnOperation::DropDefault => {
                        ensure!(!g.auto_increment, serial(&column));
                        g.default = None;
                        continue;
                    }
                    AlterColumnOperation::SetNotNull => not_null.push(column),
                    AlterColumnOperation::DropNotNull => ensure!(
                        !old.shard_key.contains(&column),
                        Refusal::unsupported(format!(
                            "column {column} is in the shard key of {name}, which must be NOT NULL"
                        ))
                    ),
                    AlterColumnOperation::SetDataType {
                        data_type, using, ..
                    } => {
                        ensure!(
                            !old.columnstore,
                            Refusal::unsupported(format!(
                                "column {column}: the column types of a columnstore table cannot \
                                 change, as its segments hold values in the types they were \
                                 written in"
                            ))
                        );
                        let was = old.columns.iter().find(|c| c.name == column).map(|c| c.ty);
                        let to = type_of(txs.leaf(first_leaf), data_type).await?;
                        leaf_type(data_type)?;
                        // The leaves hold keys, which their casts would take for labels.
                        if let Some(was) = was
                            && (enumerated(&was) || to.as_ref().is_some_and(enumerated))
                        {
                            let leaf = txs.leaf(first_leaf);
                            let (expr, input) =
                                enum_using(leaf, &column, was, to, using.as_ref()).await?;
                            *using = expr;
                            enum_inputs
                                .extend(input.map(|(ty, labels)| (column.clone(), ty, labels)));
                        }
                        retyped.push(column);
                        // As collate() for CREATE TABLE: text orders as DataFusion orders it.
                        if textual(data_type) {
                            let collated = format!("{data_type} COLLATE {TEXT_COLLATION}");
                            *data_type = DataType::Custom(
                                ObjectName::from(vec![Ident::new(collated)]),
                                Vec::new(),
                            );
                        }
                    }
                    _ => bail!(Refusal::unsupported(format!(
                        "unsupported ALTER COLUMN {column} {op}"
                    ))),
                }
            }
            AlterTableOperation::AddConstraint { constraint, .. } => match constraint {
                TableConstraint::Check(_) => checks = true,
                TableConstraint::Unique(_) | TableConstraint::PrimaryKey(_) => {
                    // As check_unique_indexes, before the leaves build an index.
                    ensure!(
                        !old.columnstore,
                        Refusal::unsupported(format!(
                            "{constraint}: a columnstore table's unique keys are declared in \
                             CREATE TABLE"
                        ))
                    );
                    ensure!(
                        !old.keyless,
                        Refusal::unsupported(
                            "a table with neither a primary key nor a shard key cannot have \
                             unique constraints"
                        )
                    );
                }
                // read_definition holds them to its rules.
                TableConstraint::ForeignKey(_) => {}
                _ => bail!(Refusal::unsupported(format!(
                    "unsupported constraint: {constraint}"
                ))),
            },
            AlterTableOperation::ValidateConstraint { .. } => checks = true,
            AlterTableOperation::DropConstraint {
                name: constraint,
                if_exists,
                ..
            } => {
                let constraint = column_name(constraint);
                if let Some(i) = keys.iter().position(|(k, _)| *k == constraint) {
                    key_sql.push(format!(
                        "DROP TABLE {}",
                        quote_ident(&format!("{name}:{constraint}"))
                    ));
                    keys.remove(i);
                    continue;
                }
                // The leaves' NOTICEs go to the aggregator, not the client.
                if *if_exists
                    && !constraint_exists(txs.leaf(first_leaf), first, &name, &constraint).await?
                {
                    raise_notice(
                        format!(
                            "constraint \"{constraint}\" of relation \"{name}\" does not exist, \
                             skipping"
                        ),
                        None,
                    );
                    continue;
                }
            }
            AlterTableOperation::RenameConstraint { old_name, new_name } => {
                let (from, to) = (column_name(old_name), column_name(new_name));
                if let Some(key) = keys.iter_mut().find(|(k, _)| *k == from) {
                    let table = key_table(&name, &to)?;
                    key_sql.push(format!(
                        "ALTER TABLE {} RENAME TO {table}; \
                         ALTER TABLE {table} RENAME CONSTRAINT {} TO {}",
                        quote_ident(&format!("{name}:{from}")),
                        quote_ident(&from),
                        quote_ident(&to)
                    ));
                    key.0 = to;
                    continue;
                }
            }
            AlterTableOperation::RenameColumn {
                old_column_name,
                new_column_name,
            } => {
                let (from, to) = (column_name(old_column_name), column_name(new_column_name));
                let Some(g) = generated.remove(&from) else {
                    bail!(Refusal::new(
                        "42703",
                        format!("column \"{from}\" does not exist")
                    ));
                };
                ensure!(
                    !generated.contains_key(&to),
                    Refusal::new(
                        "42701",
                        format!("column \"{to}\" of relation \"{name}\" already exists")
                    )
                );
                generated.insert(to.clone(), g);
                for (constraint, columns) in &mut keys {
                    if let Some(column) = columns.iter_mut().find(|c| **c == from) {
                        key_sql.push(format!(
                            "ALTER TABLE {} RENAME COLUMN {} TO {}",
                            quote_ident(&format!("{name}:{constraint}")),
                            quote_ident(&from),
                            quote_ident(&to)
                        ));
                        column.clone_from(&to);
                    }
                }
                column_renamed = Some((from, to));
            }
            AlterTableOperation::RenameTable { table_name } => {
                let (RenameTableNameKind::To(to) | RenameTableNameKind::As(to)) = table_name;
                let to = simple_name(to)?;
                ensure!(
                    !tables.iter().any(|t| t.name == to) && !views.iter().any(|v| v.name == to),
                    Refusal::new("42P07", format!("relation \"{to}\" already exists"))
                );
                // Its row type is renamed too (RenameTypeInternal).
                crate::udt::claim(txs.meta(), &to, false).await?;
                for (constraint, _) in &keys {
                    key_sql.push(format!(
                        "ALTER TABLE {} RENAME TO {}",
                        quote_ident(&format!("{name}:{constraint}")),
                        key_table(&to, constraint)?
                    ));
                }
                if had_keys {
                    key_sql.push(format!(
                        "ALTER FUNCTION {}() RENAME TO {}",
                        quote_ident(&format!("{name}:keys")),
                        key_table(&to, "keys")?
                    ));
                }
                renamed = Some(to);
            }
            _ => bail!(Refusal::unsupported(format!(
                "unsupported ALTER TABLE operation: {operation}"
            ))),
        }
        leaf_operations.push(operation);
    }
    let final_name = renamed.clone().unwrap_or_else(|| name.clone());
    if !key_sql.is_empty() {
        key_sql.push(match keys.is_empty() {
            // The triggers go with it.
            true => format!(
                "DROP FUNCTION {}() CASCADE",
                quote_ident(&format!("{final_name}:keys"))
            ),
            false => keys_function(&final_name, &keys),
        });
    }
    alter.operations = leaf_operations;
    // As Postgres: a column a view reads stays, unless CASCADE drops the view too (D63).
    let cascade = alter.operations.iter().any(|o| {
        matches!(
            o,
            AlterTableOperation::DropColumn {
                drop_behavior: Some(DropBehavior::Cascade),
                ..
            }
        )
    });
    // In the block's session: the table, or the views, may be the block's.
    let session = session_with(state, block, Vec::new());
    let mut read = HashMap::new();
    let changes_columns = !dropped.is_empty() || !retyped.is_empty();
    for view in views
        .iter()
        .filter(|v| changes_columns && v.depends.contains(&name))
    {
        let provider = view_provider(&session, view).await?;
        let plan = provider.get_logical_plan().context("a view's plan")?;
        read.insert(view.name.clone(), columns_read(&plan, &name)?);
    }
    let readers = |column: &String| -> Vec<&ViewDef> {
        views
            .iter()
            .filter(|v| read.get(&v.name).is_some_and(|r| r.contains(column)))
            .collect()
    };
    // As Postgres, which would have to rewrite the views.
    for column in &retyped {
        if let Some(view) = readers(column).first() {
            bail!(
                Refusal::new(
                    "0A000",
                    "cannot alter type of a column used by a view or rule"
                )
                .detail(format!(
                    "rule _RETURN on view {} depends on column \"{column}\"",
                    view.name
                ))
            );
        }
    }
    for column in &dropped {
        let readers = readers(column);
        if readers.is_empty() {
            continue;
        }
        let mut lines = Vec::new();
        for view in &readers {
            lines.push(format!(
                "view {} depends on column {column} of table {name}",
                view.name
            ));
            lines.extend(depend_lines(
                views,
                &format!("view {}", view.name),
                &view.name,
            ));
        }
        ensure!(
            cascade,
            Refusal::new(
                "2BP01",
                format!(
                    "cannot drop column {column} of table {name} because other objects depend \
                     on it"
                )
            )
            .detail(lines.join("\n"))
            .hint(CASCADE_HINT)
        );
        let mut gone: Vec<String> = Vec::new();
        for view in &readers {
            for name in std::iter::once(view.name.clone()).chain(dependents(views, &view.name)) {
                if !gone.contains(&name) {
                    gone.push(name);
                }
            }
        }
        let described: Vec<String> = gone.iter().map(|v| format!("view {v}")).collect();
        gone_notice(&described);
        for view in readers {
            for gone in std::iter::once(view.name.clone()).chain(dependents(views, &view.name)) {
                remove_view(txs, groups, &gone).await?;
                txs.change(Change::Remove(gone));
            }
        }
    }
    for column in &dropped {
        ensure!(
            !old.shard_key.contains(column),
            Refusal::unsupported(format!(
                "column {column} is in the shard key of {name}, which cannot change"
            ))
        );
        ensure!(
            !old.sort_key.contains(column),
            Refusal::unsupported(format!(
                "column {column} is in the sort key of {name}, which cannot change"
            ))
        );
    }

    let incarnation = state.meta.next_incarnation().await?;
    // The leaves fill the rows already there with each DEFAULT's value, then drop the DEFAULT. Two
    // statements: within one, Postgres would drop it before adding the column.
    let mut missing = HashMap::new();
    let mut drop_defaults = Vec::new();
    for (i, column, sql, not_null) in defaults {
        let AlterTableOperation::AddColumn { column_def, .. } = &mut alter.operations[i] else {
            unreachable!("defaults lists ADD COLUMN operations");
        };
        // An enum's leaf domain is the partition schema's, which regtype would not find here.
        let leaf_enum = PgType::from_typname(&column_def.data_type.to_string())
            .filter(enumerated)
            .map(PgType::name);
        let typname: String = match leaf_enum {
            Some(typname) => typname,
            None => txs
                .leaf(first_leaf)
                .query_one(
                    "SELECT CASE WHEN typname IN ('numeric', 'vector') \
                        THEN format_type(oid, to_regtypemod($1)) ELSE typname::text END \
                 FROM pg_type WHERE oid = $1::text::regtype",
                    &[&column_def.data_type.to_string()],
                )
                .await?
                .get(0),
        };
        // regtype names an array of any dimensions `_int4`; the column's are its `[][]`.
        let mut dims = &column_def.data_type;
        let mut typname = typname;
        while let DataType::Array(
            ArrayElemTypeDef::SquareBracket(element, _)
            | ArrayElemTypeDef::AngleBracket(element)
            | ArrayElemTypeDef::Parenthesis(element),
        ) = dims
        {
            if matches!(element.as_ref(), DataType::Array(_)) {
                typname.push_str("[]");
            }
            dims = element;
        }
        // A domain's column holds its base type's values (udt.rs Domain).
        let domain = crate::domains::leaf_oid(&typname);
        let ty = match domain {
            Some(oid) => crate::domains::current(oid)?.ty,
            None => PgType::from_typname(&typname)
                .ok_or_else(|| PgType::unsupported(&column, &typname))?,
        };
        ensure!(
            !default_expr(&state.ctx, &sql)?.is_volatile(),
            Refusal::unsupported(format!(
                "column {column}: ADD COLUMN takes no volatile DEFAULT, which Postgres evaluates \
                 for each row already there"
            ))
        );
        let value = default_value(&state.ctx, ty, &sql)
            .await
            .with_context(|| format!("column {column}: DEFAULT {sql}"))?;
        // The leaves and segments hold an enum's keys (enums.rs).
        let value = match enumerated(&ty) {
            true => crate::enums::keys_value(&value)?,
            false => value,
        };
        let Some(text) = scalar_to_text(ty, &value)? else {
            ensure!(
                !not_null,
                Refusal::new(
                    "23502",
                    format!("column {column}: its DEFAULT is NULL, and it is NOT NULL")
                )
            );
            continue;
        };
        let literal = Expr::value(Value::SingleQuotedString(text));
        column_def.options.push(ColumnOptionDef {
            name: None,
            option: ColumnOption::Default(literal),
        });
        drop_defaults.push(format!(
            "ALTER TABLE {} ALTER COLUMN {} DROP DEFAULT",
            quote_ident(&name),
            column_def.name
        ));
        missing.insert(column, value);
    }
    let mut ddl: Vec<String> = Vec::new();
    if !alter.operations.is_empty() {
        ddl.push(alter.to_string());
    }
    ddl.extend(drop_defaults);
    ddl.extend(key_sql);
    let ddl = ddl.join("; ");
    let indexes = index_names(txs.leaf(first_leaf), first).await?;
    // The CHECK constraints the heaps' rows were checked against: new ones, and those validated.
    let valid = match old.columnstore && checks {
        true => valid_checks(txs.leaf(first_leaf), first, &name).await?,
        false => Vec::new(),
    };
    for (leaf, partitions) in groups {
        let tx = txs.leaf(*leaf);
        // The incarnation's row first, as for DROP TABLE: writers lock it before the tables.
        let read: Option<i64> = tx
            .query_opt(
                "DELETE FROM strata.tables WHERE name = $1 RETURNING incarnation",
                &[&name],
            )
            .await?
            .map(|row| row.get(0));
        ensure!(read == Some(old.incarnation), CatalogChanged::new(&name));
        tx.execute(
            "INSERT INTO strata.tables (name, incarnation) VALUES ($1, $2)",
            &[&final_name, &incarnation],
        )
        .await?;
        // enum_in of each value a column's USING casts to an enum, with the incarnation's row
        // locked: no writer adds one the CASE would make NULL.
        for (column, ty, labels) in &enum_inputs {
            let quoted = quote_ident(column);
            let text = format!("format('%s', {quoted})");
            for &p in partitions {
                let sql = format!(
                    "SELECT {text} FROM {} WHERE {quoted} IS NOT NULL AND {text} <> ALL($1) \
                     LIMIT 1",
                    qualified(p, &name)
                );
                if let Some(row) = tx.query_opt(&sql, &[labels]).await? {
                    let value: String = row.get(0);
                    bail!(Refusal::new(
                        "22P02",
                        format!("invalid input value for enum {ty}: \"{value}\"")
                    ));
                }
            }
        }
        if ddl.is_empty() {
            continue;
        }
        for &p in partitions {
            tx.batch_execute(&format!(
                "SET LOCAL search_path TO {}; {ddl}",
                schema_name(p)
            ))
            .await
            .with_context(|| format!("alter {name} in partition {p}"))?;
        }
        if renamed.is_some() {
            tx.execute(
                "UPDATE strata.segments SET table_name = $2 WHERE table_name = $1",
                &[&name, &final_name],
            )
            .await?;
        }
    }
    if old.columnstore && (!not_null.is_empty() || checks) {
        let mut violations: Vec<(String, Refusal)> = not_null
            .iter()
            .map(|column| {
                let refusal = Refusal::new(
                    "23502",
                    format!("column \"{column}\" of relation \"{name}\" contains null values"),
                );
                (format!("{} IS NULL", quote_ident(column)), refusal)
            })
            .collect();
        for (constraint, expr) in valid_checks(txs.leaf(first_leaf), first, &name).await? {
            if valid.iter().any(|(c, _)| *c == constraint) {
                continue;
            }
            let refusal = Refusal::new(
                "23514",
                format!(
                    "check constraint \"{constraint}\" of relation \"{name}\" is violated by some row"
                ),
            );
            violations.push((format!("NOT ({expr})"), refusal));
        }
        for (violation, refusal) in violations {
            for (leaf, partitions) in groups {
                for &p in partitions {
                    if segments_violate(state, txs.leaf(*leaf), &old, p, &violation, None).await? {
                        bail!(refusal);
                    }
                }
            }
        }
    }
    let rename_key = |key: &Vec<String>| -> Vec<String> {
        key.iter()
            .map(|k| match &column_renamed {
                Some((from, to)) if k == from => to.clone(),
                _ => k.clone(),
            })
            .collect()
    };
    let options = TableOptions {
        shard_key: Some(rename_key(&old.shard_key)),
        columnstore: old.columnstore,
        sort_key: rename_key(&old.sort_key),
        reference: old.reference(),
    };
    let mut def = read_definition(
        txs.leaf(first_leaf),
        first,
        &final_name,
        &options,
        &generated,
        incarnation,
    )
    .await?;
    def.created = old.created;
    check_foreign_keys(txs.leaf(first_leaf), first, &def, tables).await?;
    for c in &mut def.columns {
        let before = old.columns.iter().find(|o| o.attnum == c.attnum);
        c.missing = match before {
            Some(o) => o.missing.clone(),
            None => missing.remove(&c.name),
        };
        // A rowstore table's: it has no segments for the value of the old type.
        if let Some(o) = before
            && o.ty != c.ty
        {
            c.missing = None;
            // Integers hash as int8 whatever their width (ShardValue); other values would hash
            // to other partitions than the ones that hold their rows.
            let integer = |ty| matches!(ty, PgType::Int2 | PgType::Int4 | PgType::Int8);
            ensure!(
                !def.shard_key.contains(&c.name) || (integer(o.ty) && integer(c.ty)),
                Refusal::unsupported(format!(
                    "column {} is in the shard key of {final_name}: its type can only change \
                     from one integer type to another",
                    c.name
                ))
            );
        }
        // SET DEFAULT, or a new type: checked as CREATE TABLE checks one.
        if let (Some(o), Some(sql)) = (before, &c.default)
            && (o.default.as_ref() != Some(sql) || o.ty != c.ty)
        {
            default_value(&state.ctx, c.ty, sql)
                .await
                .with_context(|| format!("column {}: DEFAULT {sql}", c.name))?;
        }
    }
    ensure!(
        !def.columns.is_empty(),
        Refusal::unsupported(format!("{name} would have no columns left"))
    );
    // Postgres drops the indexes of a column along with it.
    let left = index_names(txs.leaf(first_leaf), first).await?;
    let gone: Vec<String> = indexes.into_iter().filter(|i| !left.contains(i)).collect();
    Meta::alter_table(txs.meta(), &old, &def, &ddl, &gone).await?;
    let provider = state.provider(def)?;
    let rename = match (&renamed, &column_renamed) {
        (Some(to), _) => Rename::Relation(to),
        (None, Some((from, to))) => Rename::Column(from, to),
        (None, None) => {
            txs.change(Change::Put(provider));
            return Ok(());
        }
    };
    // A rebalance creates the indexes again after the table's DDL, which ends with the rename.
    for (index, sql) in Meta::indexes(txs.meta(), &final_name).await? {
        let mut statement = parse(&sql)?.pop().context("an index's DDL")?;
        rename_in(&mut statement, &name, &rename);
        Meta::set_index_ddl(txs.meta(), &index, &statement.to_string()).await?;
    }
    let mut changes = vec![Change::Put(provider)];
    if renamed.is_some() {
        changes.insert(0, Change::Remove(name.clone()));
    }
    let readers = follow_rename(state, block, txs, groups, views, &name, &rename, &changes).await?;
    // The table first: the views that read it are built with it.
    for change in changes.into_iter().chain(readers) {
        txs.change(change);
    }
    Ok(())
}

/// Whether `parse` read `alter` from ALTER VIEW.
pub fn is_alter_view(alter: &AlterTable) -> bool {
    alter
        .on_cluster
        .as_ref()
        .is_some_and(|c| c.quote_style.is_none() && c.value == ALTER_VIEW)
}

/// ALTER TABLE or ALTER VIEW of a view: RENAME TO and RENAME COLUMN, as Postgres allows.
#[allow(clippy::too_many_arguments)]
async fn alter_view(
    state: &State,
    block: Option<&TxBlock>,
    txs: Txs<'_>,
    groups: Groups,
    view: ViewDef,
    tables: &[TableDef],
    views: &[ViewDef],
    mut alter: AlterTable,
) -> Result<()> {
    let not_a_table = |operation: &AlterTableOperation| {
        let action: Vec<String> = operation
            .to_string()
            .split_whitespace()
            .take(2)
            .map(str::to_owned)
            .collect();
        Refusal::new(
            "42809",
            format!(
                "ALTER action {} cannot be performed on relation \"{}\"",
                action.join(" "),
                view.name
            ),
        )
        .detail("This operation is not supported for views.")
    };
    let [operation] = alter.operations.as_mut_slice() else {
        bail!(not_a_table(&alter.operations[0]));
    };
    let mut renamed = view.clone();
    renamed.incarnation = state.meta.next_incarnation().await?;
    let rename = match operation {
        AlterTableOperation::RenameTable { table_name } => {
            let (RenameTableNameKind::To(to) | RenameTableNameKind::As(to)) = table_name;
            let to = simple_name(to)?;
            ensure!(
                !tables.iter().any(|t| t.name == to) && !views.iter().any(|v| v.name == to),
                Refusal::new("42P07", format!("relation \"{to}\" already exists"))
            );
            // Its row type is renamed too (RenameTypeInternal).
            crate::udt::claim(txs.meta(), &to, false).await?;
            renamed.name = to;
            Rename::Relation(&renamed.name)
        }
        AlterTableOperation::RenameColumn {
            old_column_name,
            new_column_name,
        } => {
            let (from, to) = (column_name(old_column_name), column_name(new_column_name));
            let Some(i) = view.columns.iter().position(|c| *c == from) else {
                bail!(Refusal::new(
                    "42703",
                    format!("column \"{from}\" does not exist")
                ));
            };
            ensure!(
                !view.columns.contains(&to),
                Refusal::new(
                    "42701",
                    format!(
                        "column \"{to}\" of relation \"{}\" already exists",
                        view.name
                    )
                )
            );
            renamed.columns[i] = to;
            Rename::Column(&view.columns[i], &renamed.columns[i])
        }
        operation => bail!(not_a_table(operation)),
    };
    for (leaf, _) in &groups {
        let tx = txs.leaf(*leaf);
        tx.execute("DELETE FROM strata.tables WHERE name = $1", &[&view.name])
            .await?;
        tx.execute(
            "INSERT INTO strata.tables (name, incarnation) VALUES ($1, $2)",
            &[&renamed.name, &renamed.incarnation],
        )
        .await?;
    }
    Meta::delete_view(txs.meta(), &view.name).await?;
    Meta::put_view(txs.meta(), &renamed).await?;
    let provider = view_provider(&session_with(state, block, Vec::new()), &renamed).await?;
    let mut changes = vec![Change::View(renamed.clone(), provider)];
    if renamed.name != view.name {
        changes.insert(0, Change::Remove(view.name.clone()));
    }
    let readers = follow_rename(
        state, block, &txs, &groups, views, &view.name, &rename, &changes,
    )
    .await?;
    for change in changes.into_iter().chain(readers) {
        txs.change(change);
    }
    txs.finish(state, None).await
}

/// A rename of a table or view, or of one of its columns.
enum Rename<'a> {
    Relation(&'a str),
    Column(&'a str, &'a str),
}

/// The views that read `relation`, which `rename` renamed, made to read it under its new names:
/// those that name it have their queries rewritten (rename_in) under a new incarnation, and every
/// view that reads it, directly or not, is planned again in a session where `changes` made the
/// rename; their changes, to publish after `changes`. A query the rewrite would change the meaning
/// of fails to plan or returns other types, and the rename is refused.
#[allow(clippy::too_many_arguments)]
async fn follow_rename(
    state: &State,
    block: Option<&TxBlock>,
    txs: &Txs<'_>,
    groups: &Groups,
    views: &[ViewDef],
    relation: &str,
    rename: &Rename<'_>,
    changes: &[Change],
) -> Result<Vec<Change>> {
    let before = session_with(state, block, Vec::new());
    let mut overlay = changes.to_vec();
    let mut published = Vec::new();
    let mut readers = dependents(views, relation);
    readers.reverse();
    for name in readers {
        let old = views
            .iter()
            .find(|v| v.name == name)
            .expect("dependents lists views");
        let mut view = old.clone();
        if view.depends.iter().any(|d| d == relation) {
            let mut statement = parse(&view.query)?.pop().context("a view's query")?;
            rename_in(&mut statement, relation, rename);
            view.query = statement.to_string();
            if let Rename::Relation(to) = rename {
                for depend in &mut view.depends {
                    if depend == relation {
                        *depend = to.to_string();
                    }
                }
            }
            view.incarnation = state.meta.next_incarnation().await?;
            for (leaf, _) in groups {
                txs.leaf(*leaf)
                    .execute(
                        "UPDATE strata.tables SET incarnation = $2 WHERE name = $1",
                        &[&view.name, &view.incarnation],
                    )
                    .await?;
            }
            Meta::put_view(txs.meta(), &view).await?;
        }
        let refused = |e: &dyn std::fmt::Display| {
            Refusal::unsupported(format!(
                "view {name} reads {relation} in a way the rename cannot carry over: {e}"
            ))
            .hint("Drop the view, and create it again after the rename.")
        };
        let after = session_with(state, block, overlay.clone());
        let provider = view_provider(&after, &view)
            .await
            .map_err(|e| refused(&e))?;
        let types = |schema: datafusion::arrow::datatypes::SchemaRef| -> Vec<_> {
            schema
                .fields()
                .iter()
                .map(|f| f.data_type().clone())
                .collect()
        };
        let was = types(view_provider(&before, old).await?.schema());
        ensure!(
            types(provider.schema()) == was,
            refused(&"its columns would change type")
        );
        overlay.push(Change::View(view.clone(), provider.clone()));
        published.push(Change::View(view, provider));
    }
    Ok(published)
}

/// The session a DDL statement plans in: its block's, which sees the block's changes (D58), with
/// `changes` too.
fn session_with(state: &State, block: Option<&TxBlock>, changes: Vec<Change>) -> SessionState {
    let session = state.ctx.state();
    let options = &session.config().options().catalog;
    let default = (
        options.default_catalog.clone(),
        options.default_schema.clone(),
    );
    let mut all = block.map(TxBlock::changed).unwrap_or_default();
    all.extend(changes);
    let catalogs = overlay(
        session.catalog_list().clone(),
        all,
        (&default.0, &default.1),
    );
    SessionStateBuilder::new_from_existing(session)
        .with_catalog_list(catalogs)
        .build()
}

/// `statement`, a view's query or an index's DDL, with its references to `relation` renamed: the
/// relation's name where the statement reads it and qualifies columns with it, or one of its
/// columns, bare or qualified by the relation or an alias of it. A bare name may be another
/// relation's column; follow_rename refuses the rename where that changes the query.
fn rename_in(statement: &mut Statement, relation: &str, rename: &Rename<'_>) {
    struct Renamer<'a> {
        relation: &'a str,
        rename: &'a Rename<'a>,
        /// The relation's name and its aliases.
        qualifiers: Vec<String>,
        collecting: bool,
    }
    impl VisitorMut for Renamer<'_> {
        type Break = ();

        fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
            if let TableFactor::Table { name, alias, .. } = factor
                && simple_name(&mut name.clone()).is_ok_and(|n| n == self.relation)
            {
                match (self.collecting, self.rename) {
                    (true, _) => self
                        .qualifiers
                        .extend(alias.as_ref().map(|a| column_name(&a.name))),
                    (false, Rename::Relation(to)) => *name = ObjectName::from(vec![ident_for(to)]),
                    (false, Rename::Column(..)) => {}
                }
            }
            ControlFlow::Continue(())
        }

        fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
            for item in &mut select.projection {
                if let (false, Rename::Relation(to)) = (self.collecting, self.rename)
                    && let SelectItem::QualifiedWildcard(
                        SelectItemQualifiedWildcardKind::ObjectName(name),
                        _,
                    ) = item
                    && simple_name(&mut name.clone()).is_ok_and(|n| n == self.relation)
                {
                    *name = ObjectName::from(vec![ident_for(to)]);
                }
            }
            ControlFlow::Continue(())
        }

        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if self.collecting {
                return ControlFlow::Continue(());
            }
            match (expr, self.rename) {
                (Expr::Identifier(ident), Rename::Column(from, to))
                    if column_name(ident) == *from =>
                {
                    *ident = ident_for(to);
                }
                (Expr::CompoundIdentifier(parts), rename) if parts.len() >= 2 => {
                    let n = parts.len();
                    let qualifier = column_name(&parts[n - 2]);
                    match rename {
                        Rename::Relation(to) if qualifier == self.relation => {
                            parts[n - 2] = ident_for(to);
                        }
                        Rename::Column(from, to)
                            if self.qualifiers.contains(&qualifier)
                                && column_name(&parts[n - 1]) == *from =>
                        {
                            parts[n - 1] = ident_for(to);
                        }
                        _ => {}
                    }
                }
                _ => {}
            }
            ControlFlow::Continue(())
        }
    }
    let mut renamer = Renamer {
        relation,
        rename,
        qualifiers: vec![relation.to_owned()],
        collecting: true,
    };
    let _ = statement.visit(&mut renamer);
    renamer.collecting = false;
    let _ = statement.visit(&mut renamer);
    // An index's: its table, and the columns it INCLUDEs.
    if let Statement::CreateIndex(index) = statement {
        match rename {
            Rename::Relation(to) => index.table_name = ObjectName::from(vec![ident_for(to)]),
            Rename::Column(from, to) => {
                for column in &mut index.include {
                    if column_name(column) == *from {
                        *column = ident_for(to);
                    }
                }
            }
        }
    }
}

/// `name` as an identifier Postgres reads back as `name`: bare where it folds to itself and is no
/// keyword, quoted otherwise.
fn ident_for(name: &str) -> Ident {
    let bare = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        && ALL_KEYWORDS
            .binary_search(&name.to_ascii_uppercase().as_str())
            .is_err();
    match bare {
        true => Ident::new(name),
        false => Ident::with_quote('"', name),
    }
}

/// The name of the key table of `constraint` of columnstore table `table` (columnstore_keys),
/// quoted; Postgres would truncate a longer name, and two tables could then share one.
fn key_table(table: &str, constraint: &str) -> Result<String> {
    let name = format!("{table}:{constraint}");
    ensure!(
        name.len() < 64,
        Refusal::unsupported(format!(
            "{name}: the name of a columnstore table and its constraint together must fit in 62 \
             bytes"
        ))
    );
    Ok(quote_ident(&name))
}

/// The FOREIGN KEY constraints of `def`, which the leaves check within each partition (D65): the
/// rows a key references must be there. They are when it references a reference table, of which
/// every partition holds a copy, or a table sharded alike that it references with its own shard
/// key: the rows of one shard key value are in one partition. A columnstore table's rows in
/// segments are not in the heap, which the leaves check.
async fn check_foreign_keys(
    tx: &Client,
    partition: usize,
    def: &TableDef,
    tables: &[TableDef],
) -> Result<()> {
    let rows = tx
        .query(
            "SELECT c.conname::text, r.relname::text, \
                    ARRAY(SELECT a.attname::text FROM unnest(c.conkey) WITH ORDINALITY k (n, i) \
                          JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.n \
                          ORDER BY k.i), \
                    ARRAY(SELECT a.attname::text FROM unnest(c.confkey) WITH ORDINALITY k (n, i) \
                          JOIN pg_attribute a ON a.attrelid = c.confrelid AND a.attnum = k.n \
                          ORDER BY k.i) \
             FROM pg_constraint c JOIN pg_class r ON r.oid = c.confrelid \
             WHERE c.conrelid = $1::text::regclass AND c.contype = 'f' ORDER BY 1",
            &[&qualified(partition, &def.name)],
        )
        .await?;
    for row in &rows {
        let constraint: String = row.get(0);
        let target: String = row.get(1);
        let columns: Vec<String> = row.get(2);
        let referenced: Vec<String> = row.get(3);
        let refused = |why: String| Refusal::unsupported(format!("constraint {constraint}: {why}"));
        let target = match target == def.name {
            true => def,
            false => tables
                .iter()
                .find(|t| t.name == target)
                .with_context(|| format!("constraint {constraint} references {target}"))?,
        };
        ensure!(
            !def.columnstore && !target.columnstore,
            refused(
                "FOREIGN KEY does not go with columnstore tables, whose rows in segments the \
                 leaves cannot check"
                    .to_owned()
            )
        );
        if target.reference() {
            continue;
        }
        let ty = |table: &TableDef, column: &str| {
            let ty = table
                .columns
                .iter()
                .find(|c| c.name == column)
                .map(|c| c.ty);
            // Integers hash alike whatever their width (ShardValue).
            match ty {
                Some(PgType::Int2 | PgType::Int4 | PgType::Int8) => Some(PgType::Int8),
                ty => ty,
            }
        };
        let colocated = !def.reference()
            && !def.keyless
            && def.shard_key.len() == target.shard_key.len()
            && target
                .shard_key
                .iter()
                .zip(&def.shard_key)
                .all(|(key, own)| {
                    referenced
                        .iter()
                        .position(|r| r == key)
                        .is_some_and(|i| columns[i] == *own && ty(def, own) == ty(target, key))
                });
        ensure!(
            colocated,
            refused(format!(
                "{} is sharded by ({}): a FOREIGN KEY references it with the shard key of the \
                 referencing table, sharded alike, so that the rows it references are in the \
                 same partition; or it references a reference table",
                target.name,
                target.shard_key.join(", ")
            ))
        );
    }
    Ok(())
}

/// Whether `table` has the constraint `constraint` in `partition`.
async fn constraint_exists(
    tx: &Client,
    partition: usize,
    table: &str,
    constraint: &str,
) -> Result<bool> {
    Ok(tx
        .query_one(
            "SELECT EXISTS (SELECT FROM pg_constraint \
                 WHERE conrelid = $1::text::regclass AND conname = $2)",
            &[&qualified(partition, table), &constraint],
        )
        .await?
        .get(0))
}

/// The validated CHECK constraints of `table` in `partition`: (name, expression).
async fn valid_checks(tx: &Client, partition: usize, table: &str) -> Result<Vec<(String, String)>> {
    let rows = tx
        .query(
            "SELECT conname::text, pg_get_expr(conbin, conrelid) FROM pg_constraint \
             WHERE conrelid = $1::text::regclass AND contype = 'c' AND convalidated",
            &[&qualified(partition, table)],
        )
        .await?;
    Ok(rows.iter().map(|r| (r.get(0), r.get(1))).collect())
}

/// The first column (table, column) of the domains `domains` that has a row in a columnstore
/// table's segments for which `violation`, SQL over VALUE, holds: the rows ALTER DOMAIN on the
/// leaves does not see. Tables oldest first, columns in order.
pub(crate) async fn domain_segments_violate(
    state: &State,
    txs: &Txs<'_>,
    groups: &Groups,
    domains: &[u32],
    violation: &str,
) -> Result<Option<(String, String)>> {
    let mut tables = txs.tables().await?;
    tables.sort_by_key(|t| t.created);
    for def in tables.iter().filter(|t| t.columnstore) {
        let columns =
            (def.columns.iter()).filter(|c| c.domain.is_some_and(|d| domains.contains(&d)));
        for c in columns {
            for (leaf, partitions) in groups {
                for &p in partitions {
                    let tx = txs.leaf(*leaf);
                    if segments_violate(state, tx, def, p, violation, Some(&c.name)).await? {
                        return Ok(Some((def.name.clone(), c.name.clone())));
                    }
                }
            }
        }
    }
    Ok(None)
}

/// Whether `violation`, SQL over `def`'s columns (or over VALUE, the column `value`), holds for a
/// live row of its segments in `partition`: the rows ALTER TABLE on the leaves does not see.
async fn segments_violate(
    state: &State,
    tx: &Client,
    def: &TableDef,
    partition: usize,
    violation: &str,
    value: Option<&str>,
) -> Result<bool> {
    let schema = def.arrow_schema();
    let columns: Vec<&Column> = def.columns.iter().collect();
    for segment in list_segments(tx, &def.name, partition).await? {
        let (bytes, _) = state.storage.get(&segment.path).await?;
        let rows = segment.rows as usize;
        let batches = decode(bytes, &schema, &columns, rows, segment.deleted, 8192, None)?
            .collect::<Result<Vec<_>>>()?;
        if batches.is_empty() {
            continue;
        }
        let mut frame = state.ctx.read_batches(batches)?;
        if let Some(column) = value {
            frame = frame.select(vec![datafusion::prelude::ident(column).alias("value")])?;
        }
        let predicate = frame
            .parse_sql_expr(violation)
            .with_context(|| format!("check {violation} against the rows in segments"))?;
        if frame.filter(predicate)?.limit(0, Some(1))?.count().await? > 0 {
            return Ok(true);
        }
    }
    Ok(false)
}

pub async fn drop_tables(
    state: &State,
    block: Option<&TxBlock>,
    names: &[ObjectName],
    if_exists: bool,
    cascade: bool,
) -> Result<()> {
    for object in names {
        let name = simple_name(&mut object.clone())?;
        let (txs, groups) = Txs::begin(state, block).await?;
        // Meta's tables: another aggregator may have created or dropped the table since this one
        // loaded its catalog, and the block may have.
        let tables = txs.tables().await?;
        let Some(def) = tables.iter().find(|d| d.name == name) else {
            let views = Meta::views(txs.meta()).await?;
            ensure!(
                !views.iter().any(|v| v.name == name),
                Refusal::new("42809", format!("\"{name}\" is not a table"))
                    .hint("Use DROP VIEW to remove a view.")
            );
            if if_exists {
                raise_notice(format!("table \"{name}\" does not exist, skipping"), None);
                continue;
            }
            bail!(Refusal::new(
                "42P01",
                format!("table \"{name}\" does not exist")
            ));
        };
        crate::privileges::check_owner(def.created, "table", &name)?;
        drop_dependents(&txs, &groups, "table", &name, cascade).await?;
        remove_table(&txs, &groups, &name, cascade).await?;
        txs.finish(state, Some(Change::Remove(name))).await?;
    }
    Ok(())
}

/// The table `name` gone from the leaves and meta; `cascade`: other tables' FOREIGN KEYs to it
/// with it, which the caller allowed.
async fn remove_table(txs: &Txs<'_>, groups: &Groups, name: &str, cascade: bool) -> Result<()> {
    for (leaf, partitions) in groups {
        let tx = txs.leaf(*leaf);
        // The incarnation's row first: writers lock it before they touch the tables (Guard),
        // and locking in the opposite order could deadlock with one.
        tx.execute("DELETE FROM strata.tables WHERE name = $1", &[&name])
            .await?;
        for &p in partitions {
            // A columnstore table's key tables and their trigger function (D8).
            let schema = quote_ident(&schema_name(p));
            let mut sql = format!(
                "DROP TABLE {}{}; DROP FUNCTION IF EXISTS {schema}.{}()",
                qualified(p, name),
                if cascade { " CASCADE" } else { "" },
                quote_ident(&format!("{name}:keys"))
            );
            for (keys, _) in key_tables(tx, p, name).await? {
                sql.push_str(&format!("; DROP TABLE {schema}.{}", quote_ident(&keys)));
            }
            tx.batch_execute(&sql)
                .await
                .with_context(|| format!("drop {name} in partition {p}"))?;
        }
        // A scan reads segment files after its leaf transaction ends, which the DROP waited
        // for: retired like the files compaction replaces, they outlive the DROP by the GC
        // grace period, and so does the scan's read of them. DISTINCT: the two halves of a
        // split partition list the same files (D37).
        tx.execute(
            "WITH gone AS (DELETE FROM strata.segments WHERE table_name = $1 \
                 RETURNING path) \
                 INSERT INTO strata.retired (path) SELECT DISTINCT path FROM gone \
                 ON CONFLICT (path) DO UPDATE SET retired_at = now()",
            &[&name],
        )
        .await?;
    }
    crate::privileges::forget_relation(txs.meta(), name).await?;
    Meta::delete_table(txs.meta(), name).await
}

/// DROP OWNED (D82): the roles' privileges revoked from them and the memberships they granted
/// gone (roles.rs), then the relations they own dropped as one deletion, as Postgres's
/// performMultipleDeletions drops them. One transaction: the statement's own, or the block's.
pub async fn drop_owned(
    state: &State,
    block: Option<&TxBlock>,
    who: &crate::roles::Who,
    roles: Vec<crate::roles::Spec>,
    cascade: bool,
) -> Result<()> {
    let (txs, groups) = Txs::begin(state, block).await?;
    let (auth, mut owned, types) =
        crate::roles::revoke_owned(txs.meta(), state, who, roles).await?;
    txs.change(Change::Auth(Arc::new(auth)));
    owned.sort_by_key(|r| r.created);
    if !owned.is_empty() {
        drop_together(&txs, &groups, &owned, cascade).await?;
    }
    if !types.is_empty() {
        let domains =
            crate::udt::unused(state, block, &txs, &groups, &types, None, cascade).await?;
        crate::udt::remove(&txs, &groups, &[types, domains].concat()).await?;
        let auth = crate::roles::Auth::load(txs.meta()).await?;
        txs.change(Change::Auth(Arc::new(auth)));
    }
    txs.finish(state, None).await
}

/// Drops `owned` (oldest first) at once. What depends only on them goes without a word; what else
/// does refuses the drop, or with CASCADE goes too, listed as Postgres lists a deletion of several
/// objects: each object's dependents in turn, FOREIGN KEYs before views, views depth first.
async fn drop_together(
    txs: &Txs<'_>,
    groups: &Groups,
    owned: &[crate::privileges::Relation],
    cascade: bool,
) -> Result<()> {
    let views = Meta::views(txs.meta()).await?;
    let ours = |name: &str| owned.iter().any(|r| r.name == name);
    let (mut lines, mut gone, mut others) = (Vec::new(), Vec::new(), Vec::new());
    for r in owned {
        let kind = if r.view { "view" } else { "table" };
        if !r.view {
            for (constraint, table) in foreign_keys(txs, groups, &r.name).await? {
                if !ours(&table) {
                    let what = format!("constraint {constraint} on table {table}");
                    lines.push(format!("{what} depends on table {}", r.name));
                    gone.push(what);
                }
            }
        }
        let mut walk = Walk {
            views: &views,
            ours: &ours,
            found: &mut others,
            lines: &mut lines,
            gone: &mut gone,
        };
        walk.dependents(&format!("{kind} {}", r.name), &r.name);
    }
    if !lines.is_empty() {
        let message = match owned {
            [one] => format!(
                "cannot drop {} {} because other objects depend on it",
                if one.view { "view" } else { "table" },
                one.name
            ),
            _ => "cannot drop desired object(s) because other objects depend on them".to_owned(),
        };
        ensure!(
            cascade,
            Refusal::new("2BP01", message)
                .detail(lines.join("\n"))
                .hint(CASCADE_HINT)
        );
        gone_notice(&gone);
    }
    // Views latest first: none reads a view created after it.
    let mut doomed = others;
    doomed.extend(owned.iter().filter(|r| r.view).map(|r| r.name.clone()));
    doomed.sort_by_key(|v| std::cmp::Reverse(views.iter().position(|w| w.name == *v)));
    for view in doomed {
        remove_view(txs, groups, &view).await?;
        txs.change(Change::Remove(view));
    }
    // CASCADE on the leaves: FOREIGN KEYs between the tables dropped, and others' if allowed.
    for r in owned.iter().filter(|r| !r.view) {
        remove_table(txs, groups, &r.name, true).await?;
        txs.change(Change::Remove(r.name.clone()));
    }
    Ok(())
}

/// The views a deletion of several objects takes along: those not among them (`ours`).
struct Walk<'a, F: Fn(&str) -> bool> {
    views: &'a [ViewDef],
    ours: &'a F,
    found: &'a mut Vec<String>,
    lines: &'a mut Vec<String>,
    gone: &'a mut Vec<String>,
}

impl<F: Fn(&str) -> bool> Walk<'_, F> {
    /// The views that read `name`, which Postgres calls `what`, then those that read them.
    fn dependents(&mut self, what: &str, name: &str) {
        for view in self
            .views
            .iter()
            .filter(|v| v.depends.iter().any(|d| d == name))
        {
            if (self.ours)(&view.name) || self.found.contains(&view.name) {
                continue;
            }
            self.found.push(view.name.clone());
            self.lines
                .push(format!("view {} depends on {what}", view.name));
            self.gone.push(format!("view {}", view.name));
            self.dependents(&format!("view {}", view.name), &view.name);
        }
    }
}

/// TRUNCATE (D81): the tables emptied in every partition and their segments retired, each under a
/// new incarnation, as Postgres gives a truncated table a new relfilenode: writes and flushes
/// through the old one fail and retry (D16), and after RESTART IDENTITY no aggregator hands out
/// ids it reserved before. As ExecuteTruncate: each table is checked in turn (a view is not one,
/// TRUNCATE privilege), then the tables other tables' FOREIGN KEYs reference: CASCADE truncates
/// those too, else the statement fails.
pub async fn truncate(
    state: &State,
    block: Option<&TxBlock>,
    names: &[ObjectName],
    restart: bool,
    cascade: bool,
) -> Result<()> {
    let (txs, groups) = Txs::begin(state, block).await?;
    let tables = txs.tables().await?;
    let views = Meta::views(txs.meta()).await?;
    let mut truncated: Vec<TableDef> = Vec::new();
    for object in names {
        let name = simple_name(&mut object.clone())?;
        let Some(def) = tables.iter().find(|d| d.name == name) else {
            ensure!(
                !views.iter().any(|v| v.name == name),
                Refusal::new("42809", format!("\"{name}\" is not a table"))
            );
            bail!(Refusal::new(
                "42P01",
                format!("relation \"{name}\" does not exist")
            ));
        };
        crate::privileges::check_table(def.created, &name, crate::privileges::TRUNCATE)?;
        if !truncated.iter().any(|d| d.name == name) {
            truncated.push(def.clone());
        }
    }
    let (first_leaf, first) = (groups[0].0, groups[0].1[0]);
    loop {
        let names: Vec<String> = truncated.iter().map(|d| d.name.clone()).collect();
        let rows = txs
            .leaf(first_leaf)
            .query(
                "SELECT t.relname::text, f.relname::text \
                 FROM pg_constraint c JOIN pg_class t ON t.oid = c.conrelid \
                 JOIN pg_class f ON f.oid = c.confrelid \
                 WHERE c.contype = 'f' AND f.relnamespace = $1::text::regnamespace \
                   AND f.relname::text = ANY ($2) ORDER BY 1, 2",
                &[&schema_name(first), &names],
            )
            .await?;
        let mut added = false;
        for row in rows {
            let (referencing, referenced): (String, String) = (row.get(0), row.get(1));
            if truncated.iter().any(|d| d.name == referencing) {
                continue;
            }
            ensure!(
                cascade,
                Refusal::new(
                    "0A000",
                    "cannot truncate a table referenced in a foreign key constraint"
                )
                .detail(format!(
                    "Table \"{referencing}\" references \"{referenced}\"."
                ))
                .hint(format!(
                    "Truncate table \"{referencing}\" at the same time, or use TRUNCATE ... \
                     CASCADE."
                ))
            );
            let def = (tables.iter())
                .find(|d| d.name == referencing)
                .with_context(|| format!("{referencing}, which references {referenced}"))?;
            raise_notice(
                format!("truncate cascades to table \"{referencing}\""),
                None,
            );
            crate::privileges::check_table(def.created, &referencing, crate::privileges::TRUNCATE)?;
            truncated.push(def.clone());
            added = true;
        }
        if !added {
            break;
        }
    }
    let mut renewed = Vec::with_capacity(truncated.len());
    for old in &truncated {
        let mut def = old.clone();
        def.incarnation = state.meta.next_incarnation().await?;
        Meta::alter_table(txs.meta(), old, &def, "", &[]).await?;
        if restart {
            txs.meta()
                .execute(
                    "UPDATE strata_columns SET next_id = 1 \
                     WHERE table_name = $1 AND next_id IS NOT NULL",
                    &[&def.name],
                )
                .await?;
        }
        renewed.push(def);
    }
    for (leaf, partitions) in &groups {
        let tx = txs.leaf(*leaf);
        for (old, new) in truncated.iter().zip(&renewed) {
            // The incarnation's row first, as for DROP TABLE: writers lock it before the tables.
            let read: Option<i64> = tx
                .query_opt(
                    "DELETE FROM strata.tables WHERE name = $1 RETURNING incarnation",
                    &[&old.name],
                )
                .await?
                .map(|row| row.get(0));
            ensure!(
                read == Some(old.incarnation),
                CatalogChanged::new(&old.name)
            );
            tx.execute(
                "INSERT INTO strata.tables (name, incarnation) VALUES ($1, $2)",
                &[&new.name, &new.incarnation],
            )
            .await?;
            // As DROP TABLE's: a scan that listed them may read them for the grace period.
            tx.execute(
                "WITH gone AS (DELETE FROM strata.segments WHERE table_name = $1 \
                     RETURNING path) \
                     INSERT INTO strata.retired (path) SELECT DISTINCT path FROM gone \
                     ON CONFLICT (path) DO UPDATE SET retired_at = now()",
                &[&old.name],
            )
            .await?;
        }
        // One statement per partition: a FOREIGN KEY between two of the tables would refuse
        // either one alone.
        for &p in partitions {
            let mut targets = Vec::new();
            for old in &truncated {
                targets.push(qualified(p, &old.name));
                for (keys, _) in key_tables(tx, p, &old.name).await? {
                    targets.push(format!(
                        "{}.{}",
                        quote_ident(&schema_name(p)),
                        quote_ident(&keys)
                    ));
                }
            }
            tx.batch_execute(&format!("TRUNCATE {}", targets.join(", ")))
                .await
                .with_context(|| format!("truncate in partition {p}"))?;
        }
    }
    for (old, def) in truncated.iter().zip(renewed) {
        if !restart {
            state.ids.carry(old.incarnation, def.incarnation).await;
        }
        txs.change(Change::Put(state.provider(def)?));
    }
    txs.finish(state, None).await
}

const CASCADE_HINT: &str = "Use DROP ... CASCADE to drop the dependent objects too.";

/// Postgres's DETAIL of a drop refused for the views that read `name`, which it calls `what`:
/// `view v depends on table t`, then those that read v, depth first.
fn depend_lines(views: &[ViewDef], what: &str, name: &str) -> Vec<String> {
    let mut lines = Vec::new();
    for view in views.iter().filter(|v| v.depends.iter().any(|d| d == name)) {
        lines.push(format!("view {} depends on {what}", view.name));
        lines.extend(depend_lines(
            views,
            &format!("view {}", view.name),
            &view.name,
        ));
    }
    lines
}

/// The views that read `name`, directly or through other views, latest first: the order to drop
/// them in.
fn dependents(views: &[ViewDef], name: &str) -> Vec<String> {
    let mut found: Vec<String> = Vec::new();
    let mut frontier = vec![name.to_owned()];
    while let Some(next) = frontier.pop() {
        for view in views {
            if view.depends.contains(&next) && !found.contains(&view.name) {
                found.push(view.name.clone());
                frontier.push(view.name.clone());
            }
        }
    }
    found.sort_by_key(|v| std::cmp::Reverse(views.iter().position(|w| w.name == *v)));
    found
}

/// Before `name` (a `kind`) is dropped: refuses as Postgres does when views read it, or with
/// CASCADE drops them (D63).
async fn drop_dependents(
    txs: &Txs<'_>,
    groups: &Groups,
    kind: &str,
    name: &str,
    cascade: bool,
) -> Result<()> {
    let views = Meta::views(txs.meta()).await?;
    let dependents = dependents(&views, name);
    // Other tables' FOREIGN KEYs, which the leaves drop with CASCADE.
    let keys: Vec<String> = match kind {
        "table" => (foreign_keys(txs, groups, name).await?.into_iter())
            .map(|(constraint, table)| format!("constraint {constraint} on table {table}"))
            .collect(),
        _ => Vec::new(),
    };
    if dependents.is_empty() && keys.is_empty() {
        return Ok(());
    }
    let mut lines: Vec<String> = keys
        .iter()
        .map(|k| format!("{k} depends on {kind} {name}"))
        .collect();
    lines.extend(depend_lines(&views, &format!("{kind} {name}"), name));
    ensure!(
        cascade,
        Refusal::new(
            "2BP01",
            format!("cannot drop {kind} {name} because other objects depend on it")
        )
        .detail(lines.join("\n"))
        .hint(CASCADE_HINT)
    );
    cascade_notice(&views, &[name], keys);
    for view in dependents {
        remove_view(txs, groups, &view).await?;
        txs.change(Change::Remove(view));
    }
    Ok(())
}

/// Other tables' FOREIGN KEYs to the table `name`: each constraint's name and its table's.
async fn foreign_keys(txs: &Txs<'_>, groups: &Groups, name: &str) -> Result<Vec<(String, String)>> {
    let (first_leaf, first) = (groups[0].0, groups[0].1[0]);
    let rows = txs
        .leaf(first_leaf)
        .query(
            "SELECT c.conname::text, t.relname::text \
             FROM pg_constraint c JOIN pg_class t ON t.oid = c.conrelid \
             WHERE c.confrelid = $1::text::regclass AND c.contype = 'f' \
               AND c.conrelid <> c.confrelid ORDER BY t.relname, c.conname",
            &[&qualified(first, name)],
        )
        .await?;
    Ok(rows.iter().map(|r| (r.get(0), r.get(1))).collect())
}

/// Postgres's NOTICE of what a CASCADE drops along with `dropped`: `gone`, then the views.
fn cascade_notice(views: &[ViewDef], dropped: &[&str], mut gone: Vec<String>) {
    fn walk(views: &[ViewDef], name: &str, out: &mut Vec<String>) {
        for view in views.iter().filter(|v| v.depends.iter().any(|d| d == name)) {
            if !out.contains(&view.name) {
                out.push(view.name.clone());
                walk(views, &view.name, out);
            }
        }
    }
    let mut names = Vec::new();
    for name in dropped {
        walk(views, name, &mut names);
    }
    gone.extend(names.iter().map(|v| format!("view {v}")));
    gone_notice(&gone);
}

/// `drop cascades to view v`, or for several, how many with each in the DETAIL: `gone` holds
/// what is dropped (`view v`).
fn gone_notice(gone: &[String]) {
    let lines: Vec<String> = gone
        .iter()
        .map(|g| format!("drop cascades to {g}"))
        .collect();
    match lines.as_slice() {
        [] => {}
        [one] => raise_notice(one.clone(), None),
        many => raise_notice(
            format!("drop cascades to {} other objects", many.len()),
            Some(many.join("\n")),
        ),
    }
}

/// A view's rows in meta and on the leaves, gone.
async fn remove_view(txs: &Txs<'_>, groups: &Groups, name: &str) -> Result<()> {
    for (leaf, _) in groups {
        txs.leaf(*leaf)
            .execute("DELETE FROM strata.tables WHERE name = $1", &[&name])
            .await?;
    }
    crate::privileges::forget_relation(txs.meta(), name).await?;
    Meta::delete_view(txs.meta(), name).await
}

/// CREATE [OR REPLACE] VIEW (D63). `fields`: what its query returns, planned by the caller in the
/// client's session, which `session` is; `depends`: the tables and views the query names.
#[allow(clippy::too_many_arguments)]
pub async fn create_view(
    state: &State,
    block: Option<&TxBlock>,
    session: &SessionState,
    mut name: ObjectName,
    columns: Vec<String>,
    query: String,
    depends: Vec<String>,
    or_replace: bool,
) -> Result<()> {
    let name = simple_name(&mut name)?;
    let (txs, groups) = Txs::begin(state, block).await?;
    if txs.tables().await?.iter().any(|d| d.name == name) {
        bail!(match or_replace {
            true => Refusal::new("42809", format!("\"{name}\" is not a view")),
            false => Refusal::new("42P07", format!("relation \"{name}\" already exists")),
        });
    }
    let views = Meta::views(txs.meta()).await?;
    let old = views.iter().find(|v| v.name == name);
    if old.is_none() {
        // A view's row type takes its name, as a table's does.
        crate::udt::claim(txs.meta(), &name, true).await?;
    }
    if let Some(old) = old
        && or_replace
    {
        crate::privileges::check_owner(old.created, "view", &name)?;
    }
    let incarnation = state.meta.next_incarnation().await?;
    let view = ViewDef {
        name: name.clone(),
        incarnation,
        created: old.map_or(incarnation, |v| v.created),
        columns,
        query,
        depends,
    };
    ensure!(
        !view.depends.contains(&name),
        Refusal::new(
            "42P17",
            format!("infinite recursion detected in rules for relation \"{name}\"")
        )
    );
    let provider = view_provider(session, &view).await?;
    if let Some(old) = old {
        ensure!(
            or_replace,
            Refusal::new("42P07", format!("relation \"{name}\" already exists"))
        );
        // As Postgres: a view read by others keeps its columns, and may add some at the end.
        let before = view_provider(session, old).await?.schema();
        let after = provider.schema();
        ensure!(
            after.fields().len() >= before.fields().len(),
            Refusal::new("42P16", "cannot drop columns from view")
        );
        for (b, a) in before.fields().iter().zip(after.fields()) {
            ensure!(
                b.name() == a.name(),
                Refusal::new(
                    "42P16",
                    format!(
                        "cannot change name of view column \"{}\" to \"{}\"",
                        b.name(),
                        a.name()
                    )
                )
            );
            ensure!(
                b.data_type() == a.data_type(),
                Refusal::new(
                    "42P16",
                    format!("cannot change data type of view column \"{}\"", b.name())
                )
            );
        }
    }
    for (leaf, _) in &groups {
        txs.leaf(*leaf)
            .execute(
                "INSERT INTO strata.tables (name, incarnation) VALUES ($1, $2) \
                 ON CONFLICT (name) DO UPDATE SET incarnation = EXCLUDED.incarnation",
                &[&name, &incarnation],
            )
            .await?;
    }
    Meta::put_view(txs.meta(), &view).await?;
    // A replaced view keeps its owner and ACL, as in Postgres.
    if old.is_none() {
        txs.change(crate::privileges::owned(txs.meta(), view.created).await?);
    }
    txs.finish(state, Some(Change::View(view, provider))).await
}

/// DROP VIEW (D63).
pub async fn drop_views(
    state: &State,
    block: Option<&TxBlock>,
    names: &[ObjectName],
    if_exists: bool,
    cascade: bool,
) -> Result<()> {
    for object in names {
        let name = simple_name(&mut object.clone())?;
        let (txs, groups) = Txs::begin(state, block).await?;
        let views = Meta::views(txs.meta()).await?;
        let Some(view) = views.iter().find(|v| v.name == name) else {
            ensure!(
                !txs.tables().await?.iter().any(|d| d.name == name),
                Refusal::new("42809", format!("\"{name}\" is not a view"))
                    .hint("Use DROP TABLE to remove a table.")
            );
            if if_exists {
                raise_notice(format!("view \"{name}\" does not exist, skipping"), None);
                continue;
            }
            bail!(Refusal::new(
                "42P01",
                format!("view \"{name}\" does not exist")
            ));
        };
        crate::privileges::check_owner(view.created, "view", &name)?;
        drop_dependents(&txs, &groups, "view", &name, cascade).await?;
        remove_view(&txs, &groups, &name).await?;
        txs.finish(state, Some(Change::Remove(name))).await?;
    }
    Ok(())
}

/// The tables and views `query` names, as `depends` records them: CTE names and the names of
/// other schemas (pg_catalog's) are not among them.
pub fn view_depends(query: &Query, ctes: &[String]) -> Vec<String> {
    let mut found = Vec::new();
    let _ = datafusion::sql::sqlparser::ast::visit_relations(query, |relation| {
        if let Ok(name) = simple_name(&mut relation.clone())
            && !ctes.contains(&name)
            && !found.contains(&name)
        {
            found.push(name);
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
    found
}

/// The columns of `table` that `plan` reads: its scans' projections once projections are pushed
/// down into them.
fn columns_read(plan: &LogicalPlan, table: &str) -> Result<HashSet<String>> {
    let optimized = datafusion::optimizer::optimize_projections::OptimizeProjections::new()
        .rewrite(
            plan.clone(),
            &datafusion::optimizer::OptimizerContext::new(),
        )?
        .data;
    let mut read = HashSet::new();
    optimized.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && let Ok(provider) = source_as_provider(&scan.source)
            && let Some(t) = provider.downcast_ref::<DistributedTable>()
            && t.def.name == table
        {
            let schema = t.schema.clone();
            match &scan.projection {
                Some(indices) => {
                    read.extend(indices.iter().map(|&i| schema.field(i).name().clone()))
                }
                None => read.extend(schema.fields().iter().map(|f| f.name().clone())),
            }
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    })?;
    Ok(read)
}

/// The provider a view is read through: its query planned in `session`, its tables' scans
/// checking the view's incarnation too (Guard::and_views), its columns those it was created with.
pub async fn view_provider(
    session: &SessionState,
    view: &ViewDef,
) -> Result<Arc<dyn TableProvider>> {
    let mut statement = parse(&view.query)?
        .pop()
        .with_context(|| format!("view {}: no query", view.name))?;
    crate::names::name_nested(&mut statement);
    let plan = session
        .statement_to_plan(datafusion::sql::parser::Statement::Statement(Box::new(
            statement,
        )))
        .await?;
    let plan = crate::server::postgres_semantics(plan)?;
    let plan = plan
        .transform_up_with_subqueries(|node| {
            let LogicalPlan::TableScan(mut scan) = node else {
                return Ok(Transformed::no(node));
            };
            let through = source_as_provider(&scan.source).ok().and_then(|p| {
                p.downcast_ref::<DistributedTable>()
                    .map(|t| t.through_view(&view.name, view.incarnation))
            });
            Ok(match through {
                Some(table) => {
                    scan.source = provider_as_source(Arc::new(table));
                    Transformed::yes(LogicalPlan::TableScan(scan))
                }
                None => Transformed::no(LogicalPlan::TableScan(scan)),
            })
        })?
        .data;
    let columns = plan.schema().columns();
    ensure!(
        columns.len() >= view.columns.len(),
        "view {} returns {} columns, created with {}",
        view.name,
        columns.len(),
        view.columns.len()
    );
    let exprs: Vec<datafusion::prelude::Expr> = columns
        .into_iter()
        .zip(&view.columns)
        .map(|(c, name)| datafusion::prelude::Expr::Column(c).alias(name))
        .collect();
    let plan = LogicalPlanBuilder::from(plan).project(exprs)?.build()?;
    Ok(Arc::new(ViewTable::new(plan, Some(view.query.clone()))))
}

/// The DDL that gives a columnstore table's PRIMARY KEY and UNIQUE constraints effect (D8), run
/// in the partition schema; empty when it has none. A unique index on the heap sees hot rows
/// only, and the flush moves them into segments. So each constraint moves to a table of its own,
/// `"<table>:<constraint>"`, which holds the key of every row, hot or in a segment, and the
/// constraint under its name: a violation reads as it would on a rowstore table. Statement
/// triggers on the heap keep the keys; the flush, which moves rows rather than deleting them, sets
/// strata.flushing to pass them by, and rewrite_segments drops the keys of segment rows. A key
/// holding NULL never conflicts and is not kept.
async fn columnstore_keys(tx: &Client, partition: usize, table: &str) -> Result<String> {
    let keys = tx
        .query(
            "SELECT c.conname::text, c.contype = 'p', \
                    array_agg(a.attname::text ORDER BY array_position(c.conkey, a.attnum)) \
             FROM pg_constraint c \
             JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY (c.conkey) \
             WHERE c.conrelid = $1::text::regclass AND c.contype IN ('p', 'u') \
             GROUP BY c.conname, c.contype ORDER BY c.conname",
            &[&qualified(partition, table)],
        )
        .await?;
    if keys.is_empty() {
        return Ok(String::new());
    }
    let heap = quote_ident(table);
    let (mut drops, mut tables, mut list) = (Vec::new(), String::new(), Vec::new());
    for row in &keys {
        let constraint: String = row.get(0);
        let primary: bool = row.get(1);
        let columns: Vec<String> = row.get(2);
        let keys = key_table(table, &constraint)?;
        let quoted: Vec<String> = columns.iter().map(|c| quote_ident(c)).collect();
        let not_null: Vec<String> = quoted
            .iter()
            .map(|c| format!("ALTER {c} SET NOT NULL"))
            .collect();
        let (name, list_sql) = (quote_ident(&constraint), quoted.join(", "));
        drops.push(format!("DROP CONSTRAINT {name}"));
        tables.push_str(&format!(
            "CREATE TABLE {keys} AS SELECT {list_sql} FROM {heap} WITH NO DATA; \
             ALTER TABLE {keys} {}, ADD CONSTRAINT {name} {} ({list_sql}); \
             ALTER TABLE {keys} REPLICA IDENTITY USING INDEX {name}; ",
            not_null.join(", "),
            if primary { "PRIMARY KEY" } else { "UNIQUE" },
        ));
        list.push((constraint, columns));
    }
    let function = key_table(table, "keys")?;
    Ok(format!(
        "ALTER TABLE {heap} {}; {tables}{}; \
         CREATE TRIGGER strata_keys_insert AFTER INSERT ON {heap} \
         REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION {function}(); \
         CREATE TRIGGER strata_keys_update AFTER UPDATE ON {heap} \
         REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows \
         FOR EACH STATEMENT EXECUTE FUNCTION {function}(); \
         CREATE TRIGGER strata_keys_delete AFTER DELETE ON {heap} \
         REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION {function}()",
        drops.join(", "),
        keys_function(table, &list)
    ))
}

/// The trigger function that keeps the key tables of columnstore table `table` (columnstore_keys),
/// for its keys `keys`: (constraint, columns). Transition tables cannot go with UPDATE OF a column
/// list, so every UPDATE renews the keys of the rows it changes. Its keys are deleted before any is
/// inserted: a statement that swaps two keys passes, as it would with deferred constraints.
fn keys_function(table: &str, keys: &[(String, Vec<String>)]) -> String {
    let (mut deletes, mut inserts) = (String::new(), String::new());
    for (constraint, columns) in keys {
        let keys = quote_ident(&format!("{table}:{constraint}"));
        let quoted: Vec<String> = columns.iter().map(|c| quote_ident(c)).collect();
        let each = |f: &dyn Fn(&str) -> String, sep: &str| {
            quoted.iter().map(|c| f(c)).collect::<Vec<_>>().join(sep)
        };
        deletes.push_str(&format!(
            "DELETE FROM {keys} k USING old_rows o WHERE {}; ",
            each(&|c| format!("k.{c} = o.{c}"), " AND ")
        ));
        inserts.push_str(&format!(
            "INSERT INTO {keys} SELECT {} FROM new_rows WHERE {}; ",
            quoted.join(", "),
            each(&|c| format!("{c} IS NOT NULL"), " AND ")
        ));
    }
    format!(
        "CREATE OR REPLACE FUNCTION {}() RETURNS trigger LANGUAGE plpgsql \
         SET search_path FROM CURRENT AS $strata$ BEGIN \
         IF current_setting('strata.flushing', true) = 'on' THEN RETURN NULL; END IF; \
         IF TG_OP <> 'INSERT' THEN {deletes}END IF; \
         IF TG_OP <> 'DELETE' THEN {inserts}END IF; \
         RETURN NULL; END $strata$",
        quote_ident(&format!("{table}:keys"))
    )
}

/// The meta transaction of a DDL statement, begun before its leaf transactions: it keeps a
/// rebalance from starting until the statement ends, and the map it reloads stays meta's.
pub(crate) async fn begin_meta(state: &State) -> Result<Tx> {
    let tx = Tx::begin(&state.meta.pool).await?;
    Meta::exclude_rebalance(tx.client()).await?;
    state.sync_map().await?;
    Ok(tx)
}

async fn leaf_transactions(state: &State, groups: &[(usize, Vec<usize>)]) -> Result<Vec<Tx>> {
    let mut txs = Vec::with_capacity(groups.len() + 1);
    let tag = state.coordinator.tag();
    for (leaf, _) in groups {
        txs.push(Tx::begin_tagged(&state.cluster.leaves[*leaf].pool, tag).await?);
    }
    Ok(txs)
}

/// Table and index names as Postgres resolves them: unquoted, folded to lower case; quoted, as
/// written. Every table is in public, so a leading `public.` is taken off the statement: the bare
/// name resolves in every partition schema, where the statement runs.
pub(crate) fn simple_name(name: &mut ObjectName) -> Result<String> {
    if let [schema, _] = name.0.as_slice()
        && schema
            .as_ident()
            .is_some_and(|s| column_name(s) == "public")
    {
        name.0.remove(0);
    }
    let [part] = name.0.as_slice() else {
        bail!(Refusal::unsupported(format!(
            "names in schemas other than public are not supported: {name}"
        )));
    };
    let ident = part
        .as_ident()
        .ok_or_else(|| Refusal::unsupported(format!("unsupported name: {name}")))?;
    Ok(column_name(ident))
}

pub async fn create_index(
    state: &State,
    block: Option<&TxBlock>,
    mut create: CreateIndex,
) -> Result<()> {
    if create.concurrently {
        ensure!(
            block.is_none(),
            Refusal::new(
                "25001",
                "CREATE INDEX CONCURRENTLY cannot run inside a transaction block"
            )
        );
        return create_index_concurrently(state, create).await;
    }
    if let Some(name) = &mut create.name {
        simple_name(name)?;
    }
    let table = simple_name(&mut create.table_name)?;
    let (txs, groups) = Txs::begin(state, block).await?;
    let def = txs
        .tables()
        .await?
        .into_iter()
        .find(|t| t.name == table)
        .ok_or_else(|| Refusal::undefined_table(&table))?;
    crate::privileges::check_owner(def.created, "table", &table)?;
    // Before the leaves build it: rows that repeat a value would fail the build with 23505 first.
    ensure!(
        !(create.unique && def.keyless),
        Refusal::unsupported(
            "a table with neither a primary key nor a shard key cannot have unique indexes"
        )
    );
    // Unqualified names resolve in the partition schema, as for CREATE TABLE.
    let ddl = create.to_string();

    let (first_leaf, first) = (groups[0].0, groups[0].1[0]);
    let before = index_names(txs.leaf(first_leaf), first).await?;
    for (leaf, partitions) in &groups {
        for &p in partitions {
            txs.leaf(*leaf)
                .batch_execute(&format!(
                    "SET LOCAL search_path TO {}; {ddl}",
                    schema_name(p)
                ))
                .await
                .with_context(|| format!("create index on {table} in partition {p}"))?;
        }
    }
    check_unique_indexes(txs.leaf(first_leaf), first, &def).await?;
    // None with IF NOT EXISTS and an index of that name. Run again without the name, the DDL
    // could get another one: Postgres picks it from the names taken at the time.
    let made: Vec<String> = index_names(txs.leaf(first_leaf), first)
        .await?
        .into_iter()
        .filter(|n| !before.contains(n))
        .collect();
    ensure!(made.len() <= 1, "CREATE INDEX made {made:?}");
    match made.as_slice() {
        [name] => {
            create.name = Some(ObjectName::from(vec![Ident::with_quote('"', name)]));
            Meta::insert_index(txs.meta(), name, &table, &create.to_string()).await?;
        }
        _ => {
            let name = create
                .name
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_default();
            raise_notice(
                format!("relation \"{name}\" already exists, skipping"),
                None,
            );
        }
    }
    txs.finish(state, None).await
}

/// CREATE INDEX CONCURRENTLY: built in one partition after another, each outside a transaction as
/// Postgres builds it, so that writers go on meanwhile; meta's transaction, open throughout, keeps
/// a rebalance from starting. The first partition picks the name, which the others are given. When
/// a build fails, the index is dropped from the partitions that have it, the failed one included,
/// where Postgres leaves it invalid.
async fn create_index_concurrently(state: &State, mut create: CreateIndex) -> Result<()> {
    let mut name = create.name.as_mut().map(simple_name).transpose()?;
    let table = simple_name(&mut create.table_name)?;
    let meta = begin_meta(state).await?;
    let def = Meta::tables(meta.client())
        .await?
        .into_iter()
        .find(|t| t.name == table)
        .ok_or_else(|| Refusal::undefined_table(&table))?;
    crate::privileges::check_owner(def.created, "table", &table)?;
    ensure!(
        !(create.unique && def.keyless),
        Refusal::unsupported(
            "a table with neither a primary key nor a shard key cannot have unique indexes"
        )
    );
    let groups = state
        .cluster
        .group_by_leaf(0..state.cluster.partition_count());
    if let (Some(name), true) = (&name, create.if_not_exists) {
        let first = state.cluster.leaves[groups[0].0].pool.get().await?;
        if index_names(&first, groups[0].1[0]).await?.contains(name) {
            raise_notice(
                format!("relation \"{name}\" already exists, skipping"),
                None,
            );
            return Ok(());
        }
    }
    let mut built: Vec<(usize, usize)> = Vec::new();
    let result = async {
        for (leaf, partitions) in &groups {
            let client = state.cluster.leaves[*leaf].pool.get().await?;
            for &p in partitions {
                let before = index_names(&client, p).await?;
                let mut statement = create.clone();
                statement.table_name = ObjectName::from(vec![
                    Ident::with_quote('"', schema_name(p)),
                    Ident::with_quote('"', &table),
                ]);
                if let Some(name) = &name {
                    statement.name = Some(ObjectName::from(vec![Ident::with_quote('"', name)]));
                }
                let made = client.batch_execute(&statement.to_string()).await;
                if name.is_none() {
                    name = index_names(&client, p)
                        .await?
                        .into_iter()
                        .find(|n| !before.contains(n));
                }
                built.push((*leaf, p));
                made.with_context(|| format!("create index on {table} in partition {p}"))?;
                if built.len() == 1 {
                    check_unique_indexes(&client, p, &def).await?;
                }
            }
        }
        anyhow::Ok(())
    }
    .await;
    let name = name.context("CREATE INDEX CONCURRENTLY made no index")?;
    if let Err(e) = result {
        for (leaf, p) in built {
            let client = state.cluster.leaves[leaf].pool.get().await?;
            client
                .batch_execute(&format!("DROP INDEX IF EXISTS {}", qualified(p, &name)))
                .await?;
        }
        return Err(e);
    }
    // Run again by a rebalance, inside its transaction.
    create.concurrently = false;
    create.name = Some(ObjectName::from(vec![Ident::with_quote('"', &name)]));
    Meta::insert_index(meta.client(), &name, &table, &create.to_string()).await?;
    meta.commit().await
}

/// The indexes in the schema of `partition`.
async fn index_names(tx: &Client, partition: usize) -> Result<Vec<String>> {
    let rows = tx
        .query(
            "SELECT relname::text FROM pg_class \
             WHERE relnamespace = $1::text::regnamespace AND relkind = 'i'",
            &[&schema_name(partition)],
        )
        .await?;
    Ok(rows.iter().map(|r| r.get(0)).collect())
}

/// The rules of D4 and D8 for constraints, applied to unique indexes read back from Postgres:
/// uniqueness holds only within a partition, and only over its heap rows.
async fn check_unique_indexes(tx: &Client, partition: usize, def: &TableDef) -> Result<()> {
    let unique = tx
        .query(
            "SELECT c.relname::text, NOT EXISTS (SELECT FROM pg_attribute a \
                 WHERE a.attrelid = i.indrelid AND a.attname::text = ANY ($2::text[]) \
                 AND a.attnum <> ALL (i.indkey::int2[])) \
             FROM pg_index i \
             JOIN pg_class c ON c.oid = i.indexrelid \
             WHERE i.indrelid = $1::text::regclass AND i.indisunique",
            &[&qualified(partition, &def.name), &def.shard_key],
        )
        .await?;
    for row in &unique {
        let index: String = row.get(0);
        let has_key: bool = row.get(1);
        // Only the constraints of CREATE TABLE get the key tables of D8, as in SingleStore.
        ensure!(
            !def.columnstore,
            Refusal::unsupported(format!(
                "index {index}: a columnstore table's unique keys are declared in CREATE TABLE"
            ))
        );
        ensure!(
            !def.keyless,
            Refusal::unsupported(format!(
                "index {index}: a table with neither a primary key nor a shard key cannot have \
                 unique indexes"
            ))
        );
        ensure!(
            has_key,
            "unique index {index} must include shard key {}: uniqueness is only enforced within a partition",
            def.shard_key.join(", ")
        );
    }
    Ok(())
}

pub async fn drop_indexes(
    state: &State,
    block: Option<&TxBlock>,
    names: &[ObjectName],
    if_exists: bool,
    cascade: bool,
) -> Result<()> {
    let names = names
        .iter()
        .map(|n| simple_name(&mut n.clone()))
        .collect::<Result<Vec<_>>>()?;
    let (txs, groups) = Txs::begin(state, block).await?;
    // The leaves' NOTICEs go to the aggregator, not the client.
    let (first_leaf, first) = (groups[0].0, groups[0].1[0]);
    let existing = index_names(txs.leaf(first_leaf), first).await?;
    if if_exists {
        for name in names.iter().filter(|n| !existing.contains(n)) {
            raise_notice(format!("index \"{name}\" does not exist, skipping"), None);
        }
    }
    // An index is its table's owner's; constraints' indexes are on the leaves only.
    let tables = txs.tables().await?;
    for name in names.iter().filter(|n| existing.contains(n)) {
        let table: String = txs
            .leaf(first_leaf)
            .query_one(
                "SELECT c.relname::text FROM pg_index x JOIN pg_class c ON c.oid = x.indrelid \
                 WHERE x.indexrelid = $1::text::regclass",
                &[&qualified(first, name)],
            )
            .await?
            .get(0);
        if let Some(def) = tables.iter().find(|d| d.name == table) {
            crate::privileges::check_owner(def.created, "index", name)?;
        }
    }
    if cascade {
        // The FOREIGN KEYs that reference a unique index.
        let mut gone = Vec::new();
        for name in names.iter().filter(|n| existing.contains(n)) {
            let rows = txs
                .leaf(first_leaf)
                .query(
                    "SELECT format('constraint %s on table %s', c.conname, t.relname) \
                     FROM pg_constraint c JOIN pg_class t ON t.oid = c.conrelid \
                     WHERE c.conindid = $1::text::regclass AND c.contype = 'f' \
                     ORDER BY t.relname, c.conname",
                    &[&qualified(first, name)],
                )
                .await?;
            gone.extend(rows.iter().map(|r| r.get::<_, String>(0)));
        }
        gone_notice(&gone);
    }
    let if_exists = if if_exists { "IF EXISTS " } else { "" };
    let cascade = if cascade { " CASCADE" } else { "" };
    for (leaf, partitions) in &groups {
        for &p in partitions {
            for name in &names {
                txs.leaf(*leaf)
                    .batch_execute(&format!(
                        "DROP INDEX {if_exists}{}{cascade}",
                        qualified(p, name)
                    ))
                    .await
                    .with_context(|| format!("drop index {name} in partition {p}"))?;
            }
        }
    }
    Meta::delete_indexes(txs.meta(), &names).await?;
    txs.finish(state, None).await
}

struct TableOptions {
    /// None: the primary key's columns (read_definition).
    shard_key: Option<Vec<String>>,
    columnstore: bool,
    sort_key: Vec<String>,
    /// CREATE REFERENCE TABLE (`parse`).
    reference: bool,
}

/// Removes strata's options from `WITH (...)`; Postgres storage parameters go through.
fn take_options(options: &mut CreateTableOptions) -> Result<TableOptions> {
    let list = match options {
        CreateTableOptions::With(list) => list,
        CreateTableOptions::None => {
            return Ok(TableOptions {
                shard_key: None,
                columnstore: false,
                sort_key: Vec::new(),
                reference: false,
            });
        }
        _ => bail!(Refusal::unsupported(
            "table options other than WITH (...) are not supported"
        )),
    };
    let (mut shard_key, mut storage, mut sort_key, mut reference) = (None, None, None, false);
    let mut passthrough = Vec::new();
    for option in list.drain(..) {
        match option {
            SqlOption::KeyValue { key, .. }
                if key.quote_style.is_none() && key.value == REFERENCE =>
            {
                reference = true;
            }
            SqlOption::KeyValue { key, value } if key.value.eq_ignore_ascii_case("shard_key") => {
                shard_key = Some(option_columns("shard_key", value)?);
            }
            SqlOption::KeyValue { key, value } if key.value.eq_ignore_ascii_case("sort_key") => {
                sort_key = Some(option_columns("sort_key", value)?);
            }
            SqlOption::KeyValue { key, value } if key.value.eq_ignore_ascii_case("storage") => {
                storage = Some(option_text(value)?);
            }
            other => passthrough.push(other),
        }
    }
    *list = passthrough;
    if list.is_empty() {
        *options = CreateTableOptions::None;
    }
    let columnstore = match storage.as_deref() {
        None | Some("rowstore") => false,
        Some("columnstore") => true,
        Some(other) => bail!("storage must be 'rowstore' or 'columnstore', got '{other}'"),
    };
    // A rowstore table's rows are read through Postgres, whose indexes serve the same purpose.
    ensure!(
        columnstore || sort_key.is_none(),
        "sort_key is for columnstore tables: give a rowstore table an index instead"
    );
    Ok(TableOptions {
        shard_key,
        columnstore,
        sort_key: sort_key.unwrap_or_default(),
        reference,
    })
}

/// The columns a `shard_key` or `sort_key` option names: one or more, each once.
fn option_columns(option: &str, value: Expr) -> Result<Vec<String>> {
    let text = option_text(value)?;
    let columns: Vec<String> = text.split(',').map(|c| c.trim().to_owned()).collect();
    ensure!(
        columns.iter().all(|c| !c.is_empty()),
        "{option} '{text}' must name one or more columns, separated by commas"
    );
    if let Some((_, twice)) = columns
        .iter()
        .enumerate()
        .find(|(i, c)| columns[..*i].contains(c))
    {
        bail!("{} column {twice} is named twice", option.replace('_', " "));
    }
    Ok(columns)
}

/// The shard key of a table created without one: its primary key, every column of it, as in
/// SingleStore, which keeps every primary key lookup on one partition. Empty without one: the
/// table is keyless.
async fn primary_key(tx: &Client, relation: &str) -> Result<Vec<String>> {
    Ok(tx
        .query(
            "SELECT a.attname::text FROM pg_constraint c \
             JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY (c.conkey) \
             WHERE c.conrelid = $1::text::regclass AND c.contype = 'p' \
             ORDER BY array_position(c.conkey, a.attnum)",
            &[&relation],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect())
}

/// What a column's DEFAULT, serial type or identity asks of the aggregator, which carries them out
/// itself: an INSERT writes every column on the leaves, where a default would never apply.
#[derive(Debug, Default)]
struct Generated {
    default: Option<String>,
    auto_increment: bool,
}

/// Takes DEFAULT, serial and identity off a column of the leaves' DDL; a serial column becomes the
/// integer it stands for, NOT NULL as in Postgres.
fn take_generated(column: &mut ColumnDef) -> Result<Generated> {
    let name = column_name(&column.name);
    let mut generated = Generated::default();
    if let DataType::Custom(ty, args) = &column.data_type
        && args.is_empty()
    {
        let integer = match ty.to_string().to_ascii_lowercase().as_str() {
            "smallserial" | "serial2" => Some(DataType::SmallInt(None)),
            "serial" | "serial4" => Some(DataType::Integer(None)),
            "bigserial" | "serial8" => Some(DataType::BigInt(None)),
            _ => None,
        };
        if let Some(integer) = integer {
            column.data_type = integer;
            generated.auto_increment = true;
        }
    }
    let twice = || {
        Refusal::new(
            "42601",
            format!("multiple default values specified for column \"{name}\""),
        )
    };
    let mut options = Vec::with_capacity(column.options.len());
    for def in column.options.drain(..) {
        match def.option {
            ColumnOption::Default(expr) => {
                ensure!(
                    generated.default.is_none() && !generated.auto_increment,
                    twice()
                );
                generated.default = Some(expr.to_string());
            }
            ColumnOption::Generated {
                generated_as: GeneratedAs::ByDefault,
                sequence_options,
                generation_expr: None,
                ..
            } => {
                ensure!(
                    sequence_options.is_none_or(|o| o.is_empty()),
                    Refusal::unsupported(format!(
                        "column {name}: identity options are not supported"
                    ))
                );
                ensure!(
                    generated.default.is_none() && !generated.auto_increment,
                    twice()
                );
                generated.auto_increment = true;
            }
            ColumnOption::Generated {
                generated_as: GeneratedAs::Always,
                generation_expr: None,
                ..
            } => bail!(Refusal::unsupported(format!(
                "column {name}: GENERATED ALWAYS AS IDENTITY is not supported (strata cannot \
                 tell an INSERT that names the column from one that leaves it out): use \
                 GENERATED BY DEFAULT AS IDENTITY or serial"
            ))),
            option => options.push(ColumnOptionDef {
                name: def.name,
                option,
            }),
        }
    }
    if generated.auto_increment && !options.iter().any(|o| o.option == ColumnOption::NotNull) {
        options.push(ColumnOptionDef {
            name: None,
            option: ColumnOption::NotNull,
        });
    }
    column.options = options;
    Ok(generated)
}

/// A column name as Postgres folds it, for matching the names read back from the leaves.
pub fn column_name(ident: &Ident) -> String {
    match ident.quote_style {
        None => ident.value.to_ascii_lowercase(),
        Some(_) => ident.value.clone(),
    }
}

/// Plans a DEFAULT and evaluates it once, cast to the column's type: a default that cannot be
/// planned or cast fails CREATE TABLE, not each INSERT that leaves the column out.
async fn default_value(ctx: &SessionContext, ty: PgType, sql: &str) -> Result<ScalarValue> {
    let expr = default_expr(ctx, sql)?;
    let expr = match ty {
        // To the marked field, by which strata's casts read a text, as an INSERT's DEFAULT
        // (vendor's statement.rs): as a bigint, a money's `'$5'` is refused, an oid[]'s `'{1}'`
        // as a UInt32, and a "char"'s `'xy'` is not cut.
        // An inet's and a cidr's key too, which inet_in makes of the text.
        PgType::Money
        | PgType::Timetz
        | PgType::Oid
        | PgType::Reg(_)
        | PgType::Char
        | PgType::Inet
        | PgType::Cidr
        | PgType::Enum { .. }
        | PgType::Composite { .. }
        | PgType::Array(
            Element::Money
            | Element::Timetz
            | Element::Oid
            | Element::Char
            | Element::Inet
            | Element::Cidr
            | Element::Enum { .. },
            _,
        ) => datafusion::logical_expr::Expr::Cast(datafusion::logical_expr::Cast::new_from_field(
            Box::new(expr),
            Arc::new(ty.field("", true)),
        )),
        _ => expr.cast_to(&ty.arrow(), &DFSchema::empty())?,
    };
    // Planned as an INSERT plans it, a projection: the optimizer folds now() into a value.
    let one_row = LogicalPlanBuilder::empty(true).project([expr])?.build()?;
    let batches = ctx.execute_logical_plan(one_row).await?.collect().await?;
    Ok(ScalarValue::try_from_array(batches[0].column(0), 0)?)
}

fn option_text(value: Expr) -> Result<String> {
    match value {
        Expr::Value(v) => match v.value {
            Value::SingleQuotedString(text) => Ok(text),
            other => bail!("expected a name, got {other}"),
        },
        Expr::Identifier(ident) => Ok(ident.value),
        other => bail!("expected a name, got {other}"),
    }
}

/// SQL of the name PgType::from_typname reads of the pg_type row `t` with the type modifier
/// `typmod`: numeric's and vector's format_type, varchar(n), bit(n). An array's dimensions are
/// its declaration's, `ndims`: `_int4[]` for an int[][].
pub(crate) fn typname_sql(t: &str, typmod: &str, ndims: &str) -> String {
    format!(
        "CASE WHEN {t}.typname IN ('numeric', 'vector', '_numeric') \
         THEN format_type({t}.oid, {typmod}) \
         WHEN {t}.typname IN ('varchar', 'bpchar') AND {typmod} > 4 \
         THEN {t}.typname || '(' || ({typmod} - 4) || ')' \
         WHEN {t}.typname IN ('_varchar', '_bpchar') AND {typmod} > 4 \
         THEN substr({t}.typname, 2) || '(' || ({typmod} - 4) || ')[]' \
         WHEN {t}.typname IN ('bit', 'varbit') AND {typmod} > 0 \
         THEN {t}.typname || '(' || {typmod} || ')' \
         WHEN {t}.typname IN ('_bit', '_varbit') AND {typmod} > 0 \
         THEN substr({t}.typname, 2) || '(' || {typmod} || ')[]' \
         ELSE {t}.typname::text END \
         || CASE WHEN {t}.typcategory = 'A' THEN repeat('[]', {ndims} - 1) ELSE '' END"
    )
}

/// Reads the table back from Postgres, the source of truth for types and constraints.
async fn read_definition(
    tx: &Client,
    partition: usize,
    name: &str,
    options: &TableOptions,
    generated: &HashMap<String, Generated>,
    incarnation: i64,
) -> Result<TableDef> {
    let relation = qualified(partition, name);
    // A reference table's constraints and unique indexes need no shard key either: each copy
    // holds every row, so each enforces them for the whole table.
    let shard_key = match &options.shard_key {
        _ if options.reference => Vec::new(),
        Some(key) => key.clone(),
        None => primary_key(tx, &relation).await?,
    };
    let keyless = shard_key.is_empty() && !options.reference;
    let attributes = tx
        .query(
            &format!(
                "SELECT a.attnum, a.attname::text, {}, \
                    a.attnotnull, \
                    ((a.atthasdef AND a.attgenerated = '') OR a.attidentity <> '' \
                     OR a.attgenerated NOT IN ('', 's')), \
                    coalesce(c.collname::text, ''), \
                    CASE WHEN a.attgenerated = 's' THEN pg_get_expr(d.adbin, d.adrelid, true) END \
             FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid \
             LEFT JOIN pg_collation c ON c.oid = a.attcollation \
             LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum \
             WHERE a.attrelid = $1::text::regclass AND a.attnum > 0 AND NOT a.attisdropped \
             ORDER BY a.attnum",
                typname_sql("t", "a.atttypmod", "a.attndims")
            ),
            &[&relation],
        )
        .await?;

    let mut columns = Vec::with_capacity(attributes.len());
    let mut shard_attnums = vec![None; shard_key.len()];
    for row in &attributes {
        let attnum: i16 = row.get(0);
        let column: String = row.get(1);
        let typname: String = row.get(2);
        let not_null: bool = row.get(3);
        let has_default: bool = row.get(4);
        let collation: String = row.get(5);
        let generation: Option<String> = row.get(6);
        // A domain's column holds its base type's values (udt.rs Domain).
        let domain = crate::domains::leaf_oid(&typname);
        let ty = match domain {
            Some(oid) => crate::domains::current(oid)?.ty,
            None => PgType::from_typname(&typname)
                .ok_or_else(|| PgType::unsupported(&column, &typname))?,
        };
        // A spelling of the type that create_table does not recognize (quoted, schema-qualified)
        // keeps the database collation, which orders text unlike DataFusion.
        ensure!(
            !matches!(
                ty,
                PgType::Text
                    | PgType::Varchar { .. }
                    | PgType::Bpchar { .. }
                    | PgType::Array(
                        Element::Text | Element::Varchar { .. } | Element::Bpchar { .. },
                        _
                    )
            ) || collation == TEXT_COLLATION,
            "column {column}: write its type as text, varchar or char"
        );
        // take_generated left the leaves no DEFAULT, serial or identity; they compute STORED
        // generated columns, which writes leave out (D66).
        ensure!(
            !has_default,
            Refusal::unsupported(format!(
                "column {column}: only STORED generated columns are supported"
            ))
        );
        let Generated {
            default,
            auto_increment,
        } = generated
            .get(&column)
            .with_context(|| format!("column {column} of the leaves is not in CREATE TABLE"))?;
        ensure!(
            !auto_increment || matches!(ty, PgType::Int2 | PgType::Int4 | PgType::Int8),
            Refusal::new(
                "22023",
                format!(
                    "column {column}: identity column type must be smallint, integer, or bigint"
                )
            )
        );
        if let Some(i) = shard_key.iter().position(|k| *k == column) {
            ensure!(
                ty.can_shard(),
                "shard key {column} must be {}, not {typname}",
                crate::types::SHARD_KEY_TYPES
            );
            ensure!(not_null, "shard key {column} must be NOT NULL");
            shard_attnums[i] = Some(attnum);
        }
        columns.push(Column {
            name: column,
            attnum,
            ty,
            not_null,
            default: default.clone(),
            auto_increment: *auto_increment,
            missing: None,
            generated: generation,
            domain,
        });
    }
    let shard_attnums = shard_key
        .iter()
        .zip(shard_attnums)
        .map(|(key, attnum)| {
            attnum.with_context(|| format!("shard key column {key} does not exist"))
        })
        .collect::<Result<Vec<i16>>>()?;
    if let Some(key) = options
        .sort_key
        .iter()
        .find(|key| !columns.iter().any(|c| c.name == **key))
    {
        bail!("sort key column {key} does not exist");
    }
    // The leaves would sort a flush's rows as jsonb, compaction's merge and the row group bounds
    // as text (D35); json has no order, arrays none DataFusion shares; vectors have no row group
    // bounds.
    if let Some(column) = options.sort_key.iter().find_map(|key| {
        columns.iter().find(|c| {
            c.name == **key && (c.ty.aggregator_only() || matches!(c.ty, PgType::Vector { .. }))
        })
    }) {
        bail!(
            "sort key column {} must not be {}",
            column.name,
            column.ty.name()
        );
    }

    let constraints = tx
        .query(
            "SELECT c.conname::text, c.contype::text, c.conkey, c.condeferrable, \
                    coalesce(i.indnullsnotdistinct, false) \
             FROM pg_constraint c LEFT JOIN pg_index i ON i.indexrelid = c.conindid \
             WHERE c.conrelid = $1::text::regclass AND c.contype IN ('p', 'u', 'x')",
            &[&relation],
        )
        .await?;
    for row in &constraints {
        let conname: String = row.get(0);
        let contype: String = row.get(1);
        let conkey: Vec<i16> = row.get(2);
        let deferrable: bool = row.get(3);
        let nulls_not_distinct: bool = row.get(4);
        // A columnstore table's keys are checked when each statement ends (columnstore_keys),
        // and a key holding NULL is not kept: both would change what these constraints mean.
        if options.columnstore {
            ensure!(
                contype != "x" && !deferrable && !nulls_not_distinct,
                Refusal::unsupported(format!(
                    "constraint {conname}: columnstore tables take PRIMARY KEY and UNIQUE \
                     constraints only, neither DEFERRABLE nor NULLS NOT DISTINCT"
                ))
            );
        }
        // Its rows land on any partition, where no index sees the others.
        ensure!(
            !keyless,
            Refusal::unsupported(format!(
                "constraint {conname}: a table with neither a primary key nor a shard key cannot \
                 have unique constraints"
            ))
        );
        ensure!(
            shard_attnums.iter().all(|a| conkey.contains(a)),
            "constraint {conname} must include shard key {}: uniqueness is only enforced within a partition",
            shard_key.join(", ")
        );
    }

    Ok(TableDef {
        name: name.to_owned(),
        shard_key,
        keyless,
        columns,
        columnstore: options.columnstore,
        sort_key: options.sort_key.clone(),
        incarnation,
        created: incarnation,
    })
}

#[cfg(test)]
mod tests {
    use datafusion::sql::sqlparser::ast::Statement;
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    use super::*;

    // The leaves create the table under Postgres' folding of the name, and DataFusion resolves
    // queries under its own; strata must register the name both agree on, or the table it just
    // created cannot be found.
    #[test]
    fn names_fold_like_postgres_and_datafusion() {
        let mut name = ObjectName::from(vec![Ident::new("ÉTÉ_Table")]);
        assert_eq!(simple_name(&mut name).unwrap(), "ÉtÉ_table");
        let mut name = ObjectName::from(vec![Ident::new("PUBLIC"), Ident::with_quote('"', "Té")]);
        assert_eq!(simple_name(&mut name).unwrap(), "Té");
        assert_eq!(
            name.to_string(),
            "\"Té\"",
            "the statement keeps the bare name"
        );
        let mut name = ObjectName::from(vec![Ident::new("other"), Ident::new("t")]);
        assert!(simple_name(&mut name).is_err());
    }

    fn create_table(sql: &str) -> CreateTable {
        let parsed = Parser::parse_sql(&PostgreSqlDialect {}, sql).unwrap();
        let [Statement::CreateTable(create)] = parsed.as_slice() else {
            panic!("not one CREATE TABLE: {sql}");
        };
        create.clone()
    }

    // SingleStore's spelling. The mark must land on the statement written with it, and only there:
    // a table marked by mistake would be copied into every partition.
    #[test]
    fn create_reference_table_is_marked_where_written() {
        let marked = |sql: &str| -> Vec<bool> {
            parse(sql)
                .unwrap()
                .into_iter()
                .map(|s| match s {
                    Statement::CreateTable(mut c) => {
                        take_options(&mut c.table_options).unwrap().reference
                    }
                    _ => false,
                })
                .collect()
        };
        assert_eq!(marked("create  Reference\nTABLE d (id int)"), [true]);
        assert_eq!(
            marked(
                "CREATE TABLE reference (id int); ;; \
                 CREATE REFERENCE TABLE d (k text) WITH (fillfactor = 70)"
            ),
            [false, true]
        );
        assert_eq!(
            marked("SELECT 'CREATE REFERENCE TABLE x'; CREATE TABLE t (r text DEFAULT 'it''s')"),
            [false, false]
        );
        // The literal keeps its escaped quote: the tokens are parsed, not printed and parsed again.
        let statements =
            parse("SELECT 1; CREATE REFERENCE TABLE t (r text DEFAULT 'it''s')").unwrap();
        let [_, Statement::CreateTable(create)] = &statements[..] else {
            panic!("not SELECT and CREATE TABLE");
        };
        assert!(create.to_string().contains("'it''s'"), "{create}");
        // Written by hand, the option is a quoted name: a storage parameter, passed to Postgres.
        let mut quoted = create_table(r#"CREATE TABLE t (a int) WITH ("strata reference" = true)"#);
        assert!(!take_options(&mut quoted.table_options).unwrap().reference);
    }

    // A sort key orders a columnstore table's segments (D34). Passed through, Postgres would
    // refuse it as an unknown storage parameter; on a rowstore table it would order nothing.
    #[test]
    fn sort_key_is_taken_for_columnstore_tables_only() {
        let options = |sql: &str| take_options(&mut create_table(sql).table_options);
        let mut create = create_table(
            "CREATE TABLE t (a int, b date) \
             WITH (storage = 'columnstore', sort_key = 'b, a', fillfactor = 70)",
        );
        let taken = take_options(&mut create.table_options).unwrap();
        assert_eq!(taken.sort_key, ["b", "a"]);
        assert_eq!(create.table_options.to_string(), "WITH (fillfactor = 70)");
        let refused = [
            (
                "CREATE TABLE t (a int) WITH (sort_key = 'a')",
                "for columnstore tables",
            ),
            (
                "CREATE TABLE t (a int) WITH (storage = 'columnstore', sort_key = 'a, a')",
                "sort key column a is named twice",
            ),
            (
                "CREATE TABLE t (a int) WITH (storage = 'columnstore', sort_key = '')",
                "must name one or more columns",
            ),
        ];
        for (sql, why) in refused {
            let e = options(sql)
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default();
            assert!(e.contains(why), "{sql}: {e}");
        }
    }

    // Left on the leaves, a default would never apply (an INSERT writes every column there), and
    // serial would make a sequence per partition, whose ids repeat across partitions.
    #[test]
    fn defaults_serial_and_identity_leave_the_leaf_ddl() {
        let mut create = create_table(
            "CREATE TABLE t (a serial, \"B\" bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, \
             c timestamptz DEFAULT now(), d smallserial NOT NULL, e text)",
        );
        let generated: Vec<_> = create
            .columns
            .iter_mut()
            .map(|c| {
                let g = take_generated(c).unwrap();
                (column_name(&c.name), g.default, g.auto_increment)
            })
            .collect();
        let none = None::<String>;
        assert_eq!(
            generated,
            [
                ("a".to_owned(), none.clone(), true),
                ("B".to_owned(), none.clone(), true),
                ("c".to_owned(), Some("now()".to_owned()), false),
                ("d".to_owned(), none.clone(), true),
                ("e".to_owned(), none, false),
            ]
        );
        assert_eq!(
            create.to_string(),
            "CREATE TABLE t (a INTEGER NOT NULL, \"B\" BIGINT PRIMARY KEY NOT NULL, \
             c TIMESTAMPTZ, d SMALLINT NOT NULL, e TEXT)"
        );
    }

    #[test]
    fn identity_always_options_and_second_defaults_are_refused() {
        for (sql, message) in [
            (
                "CREATE TABLE t (a int GENERATED ALWAYS AS IDENTITY)",
                "GENERATED ALWAYS AS IDENTITY is not supported",
            ),
            (
                "CREATE TABLE t (a int GENERATED BY DEFAULT AS IDENTITY (START WITH 10))",
                "identity options are not supported",
            ),
            (
                "CREATE TABLE t (a serial DEFAULT 1)",
                "multiple default values specified for column \"a\"",
            ),
            (
                "CREATE TABLE t (a int DEFAULT 1 GENERATED BY DEFAULT AS IDENTITY)",
                "multiple default values specified for column \"a\"",
            ),
        ] {
            let mut create = create_table(sql);
            let e = take_generated(&mut create.columns[0]).unwrap_err();
            assert!(e.to_string().contains(message), "{sql}: {e}");
        }
    }

    // The defaults people write, spelled as Postgres takes them, plan and cast to the column; the
    // ones that cannot work fail at CREATE TABLE.
    #[tokio::test]
    async fn defaults_are_checked_at_create_table() {
        let ctx = SessionContext::new_with_state(
            datafusion::execution::SessionStateBuilder::new()
                .with_default_features()
                .with_type_planner(std::sync::Arc::new(crate::types::PgTypePlanner))
                .build(),
        );
        for (sql, ty) in [
            ("0", PgType::Int4),
            ("-1", PgType::Int8),
            ("'x'", PgType::Text),
            ("true", PgType::Bool),
            ("1.5", PgType::Float8),
            ("random()", PgType::Float8),
            ("now()", PgType::TimestampTz),
            ("CURRENT_TIMESTAMP", PgType::TimestampTz),
            ("CURRENT_TIMESTAMP", PgType::Timestamp),
            ("CURRENT_DATE", PgType::Date),
            ("'2020-01-02'::date", PgType::Date),
            ("'pending'::text", PgType::Text),
        ] {
            default_value(&ctx, ty, sql)
                .await
                .unwrap_or_else(|e| panic!("{sql} as {ty:?}: {e:#}"));
        }
        for (sql, ty) in [
            ("'abc'", PgType::Int4),
            ("k + 1", PgType::Int4),
            ("nextval('s')", PgType::Int8),
        ] {
            assert!(
                default_value(&ctx, ty, sql).await.is_err(),
                "{sql} as {ty:?}"
            );
        }
    }
}

/// The catalog as a block with DDL sees it (D58): the shared one, with the tables the block
/// created or altered in place of theirs, and those it dropped gone.
pub fn overlay(
    catalogs: Arc<dyn CatalogProviderList>,
    changes: Vec<Change>,
    default: (&str, &str),
) -> Arc<dyn CatalogProviderList> {
    let mut tables: HashMap<String, Option<Arc<dyn TableProvider>>> = HashMap::new();
    for change in changes {
        match change {
            Change::Put(table) => {
                tables.insert(
                    table.def.name.clone(),
                    Some(table as Arc<dyn TableProvider>),
                );
            }
            Change::View(view, provider) => {
                tables.insert(view.name, Some(provider));
            }
            Change::Remove(name) => {
                tables.insert(name, None);
            }
            Change::Auth(_) => {}
        }
    }
    Arc::new(Overlay {
        catalogs,
        tables: Arc::new(tables),
        catalog: default.0.to_owned(),
        schema: default.1.to_owned(),
    })
}

#[derive(Debug)]
struct Overlay {
    catalogs: Arc<dyn CatalogProviderList>,
    /// None: dropped.
    tables: Arc<HashMap<String, Option<Arc<dyn TableProvider>>>>,
    catalog: String,
    schema: String,
}

impl CatalogProviderList for Overlay {
    fn register_catalog(
        &self,
        name: String,
        catalog: Arc<dyn CatalogProvider>,
    ) -> Option<Arc<dyn CatalogProvider>> {
        self.catalogs.register_catalog(name, catalog)
    }

    fn catalog_names(&self) -> Vec<String> {
        self.catalogs.catalog_names()
    }

    fn catalog(&self, name: &str) -> Option<Arc<dyn CatalogProvider>> {
        let catalog = self.catalogs.catalog(name)?;
        if name != self.catalog {
            return Some(catalog);
        }
        Some(Arc::new(OverlayCatalog {
            catalog,
            tables: self.tables.clone(),
            schema: self.schema.clone(),
        }))
    }
}

#[derive(Debug)]
struct OverlayCatalog {
    catalog: Arc<dyn CatalogProvider>,
    tables: Arc<HashMap<String, Option<Arc<dyn TableProvider>>>>,
    schema: String,
}

impl CatalogProvider for OverlayCatalog {
    fn schema_names(&self) -> Vec<String> {
        self.catalog.schema_names()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        let schema = self.catalog.schema(name)?;
        if name != self.schema {
            return Some(schema);
        }
        Some(Arc::new(OverlaySchema {
            schema,
            tables: self.tables.clone(),
        }))
    }

    fn register_schema(
        &self,
        name: &str,
        schema: Arc<dyn SchemaProvider>,
    ) -> datafusion::error::Result<Option<Arc<dyn SchemaProvider>>> {
        self.catalog.register_schema(name, schema)
    }
}

#[derive(Debug)]
struct OverlaySchema {
    schema: Arc<dyn SchemaProvider>,
    tables: Arc<HashMap<String, Option<Arc<dyn TableProvider>>>>,
}

#[async_trait]
impl SchemaProvider for OverlaySchema {
    fn table_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .schema
            .table_names()
            .into_iter()
            .filter(|name| !self.tables.contains_key(name))
            .collect();
        names.extend(
            self.tables
                .iter()
                .filter(|(_, table)| table.is_some())
                .map(|(name, _)| name.clone()),
        );
        names
    }

    async fn table(&self, name: &str) -> datafusion::error::Result<Option<Arc<dyn TableProvider>>> {
        match self.tables.get(name) {
            Some(table) => Ok(table.clone()),
            None => self.schema.table(name).await,
        }
    }

    fn table_exist(&self, name: &str) -> bool {
        match self.tables.get(name) {
            Some(table) => table.is_some(),
            None => self.schema.table_exist(name),
        }
    }
}
