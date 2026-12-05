//! RETURNING (design.md D57): what an INSERT, UPDATE or DELETE wrote, evaluated afterwards.
//!
//! The table providers hand every row the statement wrote, whole and in table order, to the
//! statement's `Returned`: the leaves send theirs back with the statement itself (`returning`),
//! segment rows and inserted batches are already in the aggregator. The RETURNING list then runs
//! as a SELECT over those rows, so its names, types and functions are those of a query.

use std::ops::ControlFlow;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, bail, ensure};
use datafusion::arrow::array::UInt64Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::{
    CatalogProvider, CatalogProviderList, MemoryCatalogProvider, MemoryCatalogProviderList,
    MemorySchemaProvider,
};
use datafusion::common::tree_node::TreeNode;
use datafusion::datasource::MemTable;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::context::SessionState;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::DataFrame;
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::sqlparser::ast::{
    Expr, FromTable, Ident, ObjectName, SelectItem, SelectItemQualifiedWildcardKind, SetExpr,
    Statement, TableFactor, TableObject, Update, UpdateTableFromKind, Value, ValueWithSpan,
    visit_expressions,
};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;

use crate::server::Refusal;
use crate::table::normalized;
use crate::types::{Column, PgType};

/// A statement's RETURNING list, and the table it names.
#[derive(Clone, Debug)]
pub struct Returning {
    items: Vec<SelectItem>,
    table: String,
    alias: Option<Ident>,
    /// The tables of an UPDATE's FROM or a DELETE's USING, which RETURNING reads as Postgres's
    /// does: each written row with the row of each it was joined to.
    others: Vec<Other>,
}

#[derive(Clone, Debug)]
struct Other {
    table: String,
    /// Its alias, else its name: how RETURNING names it.
    qualifier: String,
}

/// The column numbering the rows of a statement with FROM or USING, which pairs each row it wrote
/// with the rows of the other tables it was joined to.
const ROW: &str = "__strata_row";

impl Returning {
    /// Takes the RETURNING list out of `statement`, which DataFusion does not plan with one.
    pub fn take(statement: &mut Statement) -> Result<Option<Self>> {
        let mut others = Vec::new();
        let from = match &*statement {
            Statement::Update(u) => match &u.from {
                Some(
                    UpdateTableFromKind::AfterSet(from) | UpdateTableFromKind::BeforeSet(from),
                ) => from.as_slice(),
                None => &[],
            },
            Statement::Delete(d) => d.using.as_deref().unwrap_or_default(),
            _ => &[],
        };
        for table in from {
            for factor in
                std::iter::once(&table.relation).chain(table.joins.iter().map(|j| &j.relation))
            {
                // A subquery of FROM is not a table to read again; RETURNING does not find it.
                if let TableFactor::Table { name, alias, .. } = factor
                    && let Some(id) = name.0.last().and_then(|p| p.as_ident())
                {
                    others.push(Other {
                        table: normalized(id),
                        qualifier: normalized(alias.as_ref().map_or(id, |a| &a.name)),
                    });
                }
            }
        }
        let (returning, name, alias) = match statement {
            Statement::Insert(insert) => {
                let TableObject::TableName(name) = &insert.table else {
                    bail!("INSERT into a table function");
                };
                let alias = insert.table_alias.as_ref().map(|a| a.alias.clone());
                (&mut insert.returning, name.clone(), alias)
            }
            Statement::Update(update) => {
                let (name, alias) = relation(&update.table.relation)?;
                (&mut update.returning, name, alias)
            }
            Statement::Delete(delete) => {
                let (FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables)) =
                    &delete.from;
                let target = tables.first().context("a DELETE without a table")?;
                let (name, alias) = relation(&target.relation)?;
                (&mut delete.returning, name, alias)
            }
            _ => return Ok(None),
        };
        let Some(items) = returning.take() else {
            return Ok(None);
        };
        let table = name
            .0
            .last()
            .and_then(|p| p.as_ident())
            .context("a table without a name")?;
        Ok(Some(Self {
            items,
            table: normalized(table),
            alias,
            others,
        }))
    }

    /// The names RETURNING gives the tables of FROM or USING; the statement's SELECT (D36) reads
    /// all their columns, in this order, after its own.
    pub fn others(&self) -> Vec<String> {
        self.others.iter().map(|o| o.qualifier.clone()).collect()
    }

    /// The schemas of the tables of FROM or USING.
    pub async fn other_schemas(&self, session: &SessionState) -> Result<Vec<SchemaRef>> {
        let mut schemas = Vec::with_capacity(self.others.len());
        for other in &self.others {
            let reference = datafusion::common::TableReference::bare(other.table.clone());
            let provider = session
                .schema_for_ref(reference.clone())?
                .table(reference.table())
                .await?
                .ok_or_else(|| Refusal::undefined_table(&other.table))?;
            schemas.push(provider.schema());
        }
        Ok(schemas)
    }

    /// The table the statement writes, as its name is normalized.
    pub fn table(&self) -> &str {
        &self.table
    }

    /// The list planned over no rows, for Describe before the statement runs, its columns and
    /// its parameters: `table` is the schema of the table it writes.
    pub async fn planned(&self, session: &SessionState, table: SchemaRef) -> Result<DataFrame> {
        let others = self.other_schemas(session).await?;
        let others = others.into_iter().map(|s| (s, Vec::new())).collect();
        self.over(session, table, Vec::new(), others).await
    }

    /// `update`'s FROM and WHERE, then FROM with this list, as two SELECTs, for the list's
    /// parameters: Postgres types them in that order, before SET's (transformUpdateStmt), where a
    /// SELECT types its items before its WHERE. The clauses keep their spans. None where the list
    /// has no parameter.
    pub fn typing(&self, update: &Update) -> Result<Option<[Statement; 2]>> {
        let parameter = visit_expressions(&self.items, |e| match e {
            Expr::Value(ValueWithSpan {
                value: Value::Placeholder(_),
                ..
            }) => ControlFlow::Break(()),
            _ => ControlFlow::Continue(()),
        });
        if parameter.is_continue() {
            return Ok(None);
        }
        let from = match &update.from {
            Some(UpdateTableFromKind::AfterSet(from) | UpdateTableFromKind::BeforeSet(from)) => {
                from.as_slice()
            }
            None => &[],
        };
        let select =
            |items: Option<&[SelectItem]>, selection: Option<&Expr>| -> Result<Statement> {
                let mut statement = (Parser::parse_sql(&PostgreSqlDialect {}, "SELECT 1")?.pop())
                    .context("a SELECT")?;
                let Statement::Query(query) = &mut statement else {
                    bail!("a SELECT that is no query");
                };
                let SetExpr::Select(select) = query.body.as_mut() else {
                    bail!("a SELECT that is no SELECT");
                };
                if let Some(items) = items {
                    select.projection = items.to_vec();
                }
                select.from = std::iter::once(update.table.clone())
                    .chain(from.iter().cloned())
                    .collect();
                select.selection = selection.cloned();
                Ok(statement)
            };
        Ok(Some([
            select(None, update.selection.as_ref())?,
            select(Some(&self.items), None)?,
        ]))
    }

    /// The RETURNING list over `rows`, every column of each row the statement wrote, and with FROM
    /// or USING, `others`: the rows of each of its tables, the n-th joined to the n-th row written.
    /// It sees the written table under its name or alias, and those tables under theirs; a
    /// subquery of FROM is not found.
    pub async fn over(
        &self,
        session: &SessionState,
        table: SchemaRef,
        rows: Vec<RecordBatch>,
        others: Vec<(SchemaRef, Vec<RecordBatch>)>,
    ) -> Result<DataFrame> {
        let options = &session.config().options().catalog;
        let schema = Arc::new(MemorySchemaProvider::new());
        let joined = !self.others.is_empty();
        let columns = |s: &SchemaRef| -> Vec<String> {
            s.fields().iter().map(|f| f.name().clone()).collect()
        };
        let mut tables = vec![(self.written(), columns(&table))];
        tables.extend(
            self.others
                .iter()
                .zip(&others)
                .map(|(o, (s, _))| (o.qualifier.clone(), columns(s))),
        );
        let register = |name: String, table: SchemaRef, rows: Vec<RecordBatch>| -> Result<()> {
            // The rows written as the INSERT read them, its VALUES nullable (nullable_values);
            // the leaves held them to the table's NOT NULL.
            let rows = (rows.into_iter())
                .map(|b| RecordBatch::try_new(table.clone(), b.columns().to_vec()))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let (table, rows) = match joined {
                true => numbered(table, rows)?,
                false => (table, rows),
            };
            let provider = MemTable::try_new(table, vec![rows])?;
            datafusion::catalog::SchemaProvider::register_table(
                schema.as_ref(),
                name,
                Arc::new(provider),
            )?;
            Ok(())
        };
        let internal = |i: usize| format!("__strata_returning_{i}");
        match joined {
            false => register(self.table.clone(), table, rows)?,
            true => {
                register(internal(0), table, rows)?;
                for (i, (schema, rows)) in others.into_iter().enumerate() {
                    register(internal(i + 1), schema, rows)?;
                }
            }
        }
        let catalog = MemoryCatalogProvider::new();
        catalog.register_schema(&options.default_schema, schema)?;
        let catalogs = MemoryCatalogProviderList::new();
        catalogs.register_catalog(options.default_catalog.clone(), Arc::new(catalog));
        let session = SessionStateBuilder::new_from_existing(session.clone())
            .with_catalog_list(Arc::new(catalogs))
            .build();
        // `t2.k` of a subquery of FROM: Postgres returns it, DataFusion would call it a missing
        // column.
        let known: Vec<&str> = tables.iter().map(|(name, _)| name.as_str()).collect();
        let other = visit_expressions(&self.items, |e| match e {
            Expr::CompoundIdentifier(parts)
                if parts.len() > 1
                    && !known.contains(&normalized(&parts[parts.len() - 2]).as_str()) =>
            {
                ControlFlow::Break(parts[parts.len() - 2].value.clone())
            }
            _ => ControlFlow::Continue(()),
        });
        if let ControlFlow::Break(other) = other {
            bail!(Refusal::unsupported(format!(
                "RETURNING reads the tables of the statement, not {other}"
            )));
        }
        let quoted = |name: &str| Ident::with_quote('"', name).to_string();
        let sql = match joined {
            false => {
                let items: Vec<String> = self.items.iter().map(ToString::to_string).collect();
                let alias = match &self.alias {
                    Some(alias) => format!(" AS {alias}"),
                    None => String::new(),
                };
                format!(
                    "SELECT {} FROM {}{alias}",
                    items.join(", "),
                    Ident::new(&self.table)
                )
            }
            true => {
                // `*` is every table's columns, as in Postgres, and none is the numbering.
                let expand = |(name, columns): &(String, Vec<String>)| -> Vec<String> {
                    columns
                        .iter()
                        .map(|c| format!("{}.{}", quoted(name), quoted(c)))
                        .collect()
                };
                let mut items = Vec::new();
                for item in &self.items {
                    match item {
                        SelectItem::Wildcard(_) => items.extend(tables.iter().flat_map(expand)),
                        SelectItem::QualifiedWildcard(
                            SelectItemQualifiedWildcardKind::ObjectName(name),
                            _,
                        ) if let Some(table) =
                            name.0.last().and_then(|p| p.as_ident()).and_then(|id| {
                                tables.iter().find(|(n, _)| *n == normalized(id))
                            }) =>
                        {
                            items.extend(expand(table))
                        }
                        item => items.push(item.to_string()),
                    }
                }
                let mut from = format!("{} AS {}", internal(0), quoted(&tables[0].0));
                for (i, (name, _)) in tables.iter().enumerate().skip(1) {
                    from.push_str(&format!(
                        " JOIN {} AS {} ON {}.{ROW} = {}.{ROW}",
                        internal(i),
                        quoted(name),
                        quoted(&tables[0].0),
                        quoted(name)
                    ));
                }
                format!("SELECT {} FROM {from}", items.join(", "))
            }
        };
        let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, &sql)?;
        let mut statement = statements.pop().context("RETURNING's SELECT")?;
        crate::names::name_columns(&mut statement)?;
        let plan = match session
            .statement_to_plan(DfStatement::Statement(Box::new(statement)))
            .await
        {
            Ok(plan) => plan,
            Err(e) if e.to_string().contains("not found") => bail!(Refusal::unsupported(format!(
                "RETURNING reads only the table the statement writes ({e})"
            ))),
            Err(e) => return Err(e.into()),
        };
        // As Postgres refuses them: one row per written row.
        let found = |kind: fn(&LogicalPlan) -> bool| plan.exists(|node| Ok(kind(node)));
        ensure!(
            !found(|n| matches!(n, LogicalPlan::Aggregate(_)))?,
            Refusal::new("42803", "aggregate functions are not allowed in RETURNING")
        );
        ensure!(
            !found(|n| matches!(n, LogicalPlan::Window(_)))?,
            Refusal::new("42P20", "window functions are not allowed in RETURNING")
        );
        let plan = crate::types::pg_int_literals(plan)?;
        let plan = crate::types::pg_numeric_coercion(plan)?;
        let plan = crate::relations::reg_names(plan, &session)?;
        Ok(DataFrame::new(session, plan))
    }
}

impl Returning {
    /// The name RETURNING gives the written table: its alias, else its own.
    fn written(&self) -> String {
        self.alias.as_ref().map_or(self.table.clone(), normalized)
    }
}

/// `table` and `rows` with the column ROW, each row's number.
fn numbered(table: SchemaRef, rows: Vec<RecordBatch>) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let mut fields: Vec<_> = table.fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new(ROW, DataType::UInt64, false)));
    let schema = Arc::new(Schema::new(fields));
    let mut next = 0u64;
    let rows = rows
        .into_iter()
        .map(|batch| {
            let n = batch.num_rows() as u64;
            let mut columns = batch.columns().to_vec();
            columns.push(Arc::new(UInt64Array::from_iter_values(next..next + n)));
            next += n;
            RecordBatch::try_new(schema.clone(), columns)
        })
        .collect::<Result<_, _>>()?;
    Ok((schema, rows))
}

/// The table an UPDATE or DELETE writes, and its alias.
fn relation(factor: &TableFactor) -> Result<(ObjectName, Option<Ident>)> {
    let TableFactor::Table { name, alias, .. } = factor else {
        bail!("an UPDATE or DELETE of anything but a table");
    };
    Ok((name.clone(), alias.as_ref().map(|a| a.name.clone())))
}

/// The rows a statement wrote, which the table providers add to as they write (D57). Set in the
/// session config of a statement with RETURNING only, so others keep nothing.
#[derive(Debug, Default)]
pub struct Returned(Mutex<Vec<RecordBatch>>);

impl Returned {
    pub fn push(&self, batch: RecordBatch) {
        if batch.num_rows() > 0 {
            self.0.lock().expect("never poisoned").push(batch);
        }
    }

    pub fn take(&self) -> Vec<RecordBatch> {
        std::mem::take(&mut *self.0.lock().expect("never poisoned"))
    }
}

/// ` RETURNING <every column>`, for a statement the leaves run on a table of `columns`: they send
/// back each row they wrote, in table order.
pub fn clause(columns: &[Column], qualifier: Option<&str>) -> String {
    let names: Vec<String> = columns
        .iter()
        .map(|c| {
            let name = crate::cluster::quote_ident(&c.name);
            let name = match qualifier {
                Some(q) => format!("{q}.{name}"),
                None => name,
            };
            // record_out's text, which rows_to_batch reads by record_in (composite.rs).
            match c.ty {
                PgType::Composite { .. } => format!("{name}::text"),
                _ => name,
            }
        })
        .collect();
    format!(" RETURNING {}", names.join(", "))
}

/// The types of `columns`, as `types::rows_to_batch` reads the leaves' rows.
pub fn types(columns: &[Column]) -> Vec<PgType> {
    columns.iter().map(|c| c.ty).collect()
}
