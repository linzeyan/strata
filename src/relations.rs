//! The relations pg_catalog lists, as strata has them (D75).
//!
//! Oids: datafusion-pg-catalog numbers relations from 16384 in the order it meets them, so a table
//! had another oid on each aggregator and after each restart, and pg_catalog's own relations took
//! numbers among the tables'. strata's come from what meta holds and stay: a table's or a view's
//! is 16384 + its `created` (the incarnation CREATE gave it, which ALTER keeps, as Postgres keeps
//! an oid); a relation of pg_catalog's has Postgres 17's, its row type's typrelid in the built-in
//! pg_type, below Postgres's first user oid; public is 2200, as in Postgres. Indexes and constraints are not in
//! meta under a number of their own (a constraint's index has no row in strata_indexes), so
//! theirs is a hash of the name, above 2^30, where no `created` reaches.
//!
//! Indexes and constraints only the leaves know, every partition alike (each ran the same DDL):
//! they are read from partition 0's schema whenever a query of the catalog lists them, with that
//! schema on the search path, so that the definitions name tables as Postgres's would, unqualified.
//! Sizes are the leaves' too: each partition's heap and indexes, and the table's segments.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, OnceLock, Weak};

use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Float64Array, Int16Array, Int32Array, Int64Array,
    RecordBatch, StringArray, new_null_array,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, SchemaRef};
use datafusion::catalog::CatalogProviderList;
use datafusion::common::Column;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::TableType;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
use datafusion::logical_expr::expr::Cast;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature, Volatility,
};
use datafusion_pg_catalog::pg_catalog::oid_field::{OID_ALIAS_KEY, REG_TYPE_KEY};
use tracing::warn;

use crate::State;
use crate::table::DistributedTable;
use crate::types::TableDef;

pub const PG_CATALOG: i32 = 11;
pub const PUBLIC: i32 = 2200;
pub(crate) const FIRST_NORMAL: i32 = 16384;
const HASHED: u32 = 1 << 30;

/// A table's or a view's oid.
fn created_oid(created: i64) -> i32 {
    FIRST_NORMAL + created as i32
}

/// FNV-1a of `parts`, each ended by a 0 byte so that ("ab", "c") and ("a", "bc") differ, in
/// [2^30, 2^31).
fn hashed(parts: &[&str]) -> i32 {
    let mut h: u32 = 0x811c_9dc5;
    for part in parts {
        for b in part.bytes().chain([0]) {
            h ^= u32::from(b);
            h = h.wrapping_mul(0x0100_0193);
        }
    }
    (HASHED | (h & (HASHED - 1))) as i32
}

pub fn index_oid(name: &str) -> i32 {
    hashed(&["i", name])
}

fn constraint_oid(table: &str, name: &str) -> i32 {
    hashed(&["c", table, name])
}

/// A default's in pg_attrdef.
pub fn default_oid(relid: i32, attnum: i16) -> i32 {
    hashed(&["d", &relid.to_string(), &attnum.to_string()])
}

/// A table or view of the catalog.
pub struct Relation {
    pub name: String,
    pub oid: i32,
    /// A table's; a view has none.
    pub def: Option<Arc<TableDef>>,
    /// Its columns, in pg_attribute's order, with their keys in strata_privileges
    /// (privileges::column_id): a table's leaf attnums, a view's places.
    pub columns: Vec<(String, i16)>,
    /// A view's query, as the client wrote it; a table has none.
    pub query: Option<String>,
}

pub struct Index {
    pub oid: i32,
    pub table: i32,
    pub name: String,
    pub am: String,
    pub unique: bool,
    pub primary: bool,
    pub clustered: bool,
    pub valid: bool,
    pub replident: bool,
    pub natts: i16,
    pub nkeyatts: i16,
    pub nulls_not_distinct: bool,
    pub exclusion: bool,
    pub immediate: bool,
    /// int2vector's text, the aggregator's column numbers.
    pub key: String,
    pub collation: String,
    pub class: String,
    pub option: String,
    /// pg_get_indexdef's, plain and pretty, and of each column.
    pub def: String,
    pub pretty: String,
    pub columns: Vec<String>,
}

pub struct Constraint {
    pub oid: i32,
    pub table: i32,
    /// contypid: the domain's, a table's constraint 0.
    pub domain: i32,
    pub name: String,
    pub kind: String,
    pub deferrable: bool,
    pub deferred: bool,
    pub validated: bool,
    pub index: i32,
    pub foreign: i32,
    pub update: String,
    pub delete: String,
    pub matching: String,
    /// The aggregator's column numbers.
    pub key: Option<Vec<i16>>,
    pub foreign_key: Option<Vec<i16>>,
    pub local: bool,
    pub noinherit: bool,
    pub def: String,
    pub pretty: String,
}

/// A table's column as the leaves have it: its type as CREATE TABLE named it, which the
/// aggregator's Arrow type loses (varchar(n) is text there, timestamptz(p) a timestamp), and a
/// generated column's expression as Postgres prints it.
pub struct LeafColumn {
    pub table: i32,
    /// Its place among the aggregator's columns, pg_attribute's attnum.
    pub place: i16,
    pub typid: i32,
    pub typmod: i32,
    pub generated: Option<String>,
    /// An array's dimensions as declared, attndims: strata's column holds arrays of them.
    pub ndims: i32,
}

/// What the leaves hold of the tables.
#[derive(Default)]
pub struct Objects {
    pub indexes: Vec<Index>,
    pub constraints: Vec<Constraint>,
    pub columns: Vec<LeafColumn>,
}

impl Objects {
    pub fn has_index(&self, table: i32) -> bool {
        self.indexes.iter().any(|i| i.table == table)
    }

    pub fn checks(&self, table: i32) -> i16 {
        let n = (self.constraints.iter())
            .filter(|c| c.table == table && c.kind == "c")
            .count();
        n as i16
    }

    /// Postgres gives both tables of a foreign key triggers, which psql looks for the key under.
    pub fn has_triggers(&self, table: i32) -> bool {
        (self.constraints.iter()).any(|c| c.kind == "f" && (c.table == table || c.foreign == table))
    }
}

/// The relations of one catalog, shared by pg_catalog's tables and functions.
pub struct Relations {
    tables: Arc<dyn CatalogProviderList>,
    catalog: String,
    /// pg_catalog's relations and their oids, sorted by name.
    system: Vec<(String, i32)>,
    /// The aggregator's state, for its cluster and views; none in a worker's session, which
    /// has no catalog queries to answer.
    state: OnceLock<Weak<State>>,
}

impl std::fmt::Debug for Relations {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Relations")
            .field("catalog", &self.catalog)
            .finish()
    }
}

fn external(e: anyhow::Error) -> DataFusionError {
    DataFusionError::External(e.into())
}

tokio::task_local! {
    /// The client's block the running statement is in, whose DDL its catalogs show (D58).
    static BLOCK: Arc<crate::txn::TxBlock>;
}

/// The DDL of the client's block the running statement is in, if it has any.
pub fn block_changes() -> Option<Vec<crate::ddl::Change>> {
    BLOCK
        .try_with(|b| b.has_ddl().then(|| b.changed()))
        .ok()
        .flatten()
}

/// Runs `f`, a statement of `block`'s if any, whose catalogs then show the block's DDL.
pub async fn scoped<F: std::future::Future>(
    block: Option<Arc<crate::txn::TxBlock>>,
    f: F,
) -> F::Output {
    match block {
        Some(block) => BLOCK.scope(block, f).await,
        None => f.await,
    }
}

const INDEXES: &str = "
SELECT c.relname::text, i.relname::text, am.amname::text, x.indisunique, x.indisprimary,
       x.indisclustered, x.indisvalid, x.indisreplident, x.indnatts, x.indnkeyatts,
       x.indnullsnotdistinct, x.indisexclusion, x.indimmediate, x.indkey::int2[],
       x.indcollation::text, x.indclass::text, x.indoption::text,
       pg_get_indexdef(x.indexrelid), pg_get_indexdef(x.indexrelid, 0, true),
       ARRAY(SELECT pg_get_indexdef(x.indexrelid, k, true)
             FROM generate_series(1, x.indnatts) k ORDER BY k)
FROM pg_index x
JOIN pg_class c ON c.oid = x.indrelid
JOIN pg_class i ON i.oid = x.indexrelid
JOIN pg_am am ON am.oid = i.relam
WHERE c.relnamespace = $1::text::regnamespace";

const CONSTRAINTS: &str = "
SELECT r.conname::text, c.relname::text, r.contype::text, r.condeferrable, r.condeferred,
       r.convalidated, i.relname::text, f.relname::text, r.confupdtype::text,
       r.confdeltype::text, r.confmatchtype::text, r.conkey, r.confkey, r.conislocal,
       r.connoinherit, pg_get_constraintdef(r.oid), pg_get_constraintdef(r.oid, true)
FROM pg_constraint r
JOIN pg_class c ON c.oid = r.conrelid
LEFT JOIN pg_class i ON i.oid = r.conindid
LEFT JOIN pg_class f ON f.oid = r.confrelid
WHERE r.connamespace = $1::text::regnamespace";

/// The domains' constraints (udt.rs): their names on the leaves are `domain_<oid>`.
const DOMAIN_CONSTRAINTS: &str = "
SELECT r.conname::text, t.typname::text, r.contype::text, r.convalidated, r.connoinherit,
       pg_get_constraintdef(r.oid), pg_get_constraintdef(r.oid, true)
FROM pg_constraint r
JOIN pg_type t ON t.oid = r.contypid
WHERE r.connamespace = $1::text::regnamespace";

const COLUMNS: &str = "
SELECT c.relname::text, a.attnum, a.atttypid::int8, a.atttypmod,
       CASE WHEN a.attgenerated <> '' THEN pg_get_expr(d.adbin, d.adrelid) END,
       a.attndims::int4, (SELECT t.typname::text FROM pg_type t WHERE t.oid = a.atttypid)
FROM pg_attribute a
JOIN pg_class c ON c.oid = a.attrelid
LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
WHERE c.relnamespace = $1::text::regnamespace AND c.relkind = 'r' AND a.attnum > 0
  AND NOT a.attisdropped";

impl Relations {
    /// The one database there is: the catalog's name.
    pub fn database(&self) -> &str {
        &self.catalog
    }

    /// Refused where a relation of pg_catalog's has no oid of Postgres's: it would take one that
    /// can be a table's.
    pub fn new(
        tables: Arc<dyn CatalogProviderList>,
        catalog: String,
        system: Vec<String>,
    ) -> DfResult<Self> {
        let builtins = crate::describe::builtins()?;
        let mut system = (system.into_iter())
            .map(|name| {
                let oid = (builtins.relation_oid(false, &name))
                    .and_then(|oid| i32::try_from(oid).ok())
                    .ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "pg_catalog.{name} has no row type among the built-in types"
                        ))
                    })?;
                Ok((name, oid))
            })
            .collect::<DfResult<Vec<_>>>()?;
        system.sort();
        Ok(Self {
            tables,
            catalog,
            system,
            state: OnceLock::new(),
        })
    }

    pub fn attach(&self, state: Weak<State>) {
        let _ = self.state.set(state);
    }

    fn state(&self) -> Option<Arc<State>> {
        self.state.get().and_then(Weak::upgrade)
    }

    /// The cluster's client connections, for pg_stat_activity (sysrel.rs).
    pub fn sessions(&self) -> Option<Arc<crate::sessions::Sessions>> {
        self.state().map(|s| s.sessions.clone())
    }

    pub fn system_oid(&self, name: &str) -> Option<i32> {
        let at = (self.system)
            .binary_search_by(|(n, _)| n.as_str().cmp(name))
            .ok()?;
        Some(self.system[at].1)
    }

    /// The columns' names of the pg_catalog relation `oid`, in their order: none for another.
    pub async fn system_columns(&self, oid: i64) -> DfResult<Vec<String>> {
        let Some((name, _)) = (self.system.iter()).find(|(_, o)| i64::from(*o) == oid) else {
            return Ok(Vec::new());
        };
        let schema = (self.tables.catalog(&self.catalog)).and_then(|c| c.schema("pg_catalog"));
        let Some(table) = (match schema {
            Some(schema) => schema.table(name).await?,
            None => None,
        }) else {
            return Ok(Vec::new());
        };
        Ok((table.schema().fields().iter())
            .map(|f| f.name().clone())
            .collect())
    }

    /// The rows of pg_catalog's `name`, as a query of it reads them.
    pub async fn system_rows(
        &self,
        state: &dyn datafusion::catalog::Session,
        name: &str,
    ) -> DfResult<Vec<RecordBatch>> {
        let schema = (self.tables.catalog(&self.catalog)).and_then(|c| c.schema("pg_catalog"));
        let table = match schema {
            Some(schema) => schema.table(name).await?,
            None => None,
        };
        let table =
            table.ok_or_else(|| DataFusionError::Plan(format!("pg_catalog.{name} is missing")))?;
        datafusion::physical_plan::collect(
            table.scan(state, None, &[], None).await?,
            state.task_ctx(),
        )
        .await
    }

    /// The tables and views of the default schema, with their oids: in a block, as its DDL left
    /// them (D58), as Postgres's catalogs show a transaction its own changes.
    pub async fn relations(&self) -> DfResult<Vec<Relation>> {
        let state = self.state();
        let changes = block_changes();
        // Another aggregator's DDL reaches this one's catalog once a statement misses a table or
        // the flusher next looks (D16); a catalog query lists what meta holds now, as Postgres's
        // lists what is committed. With meta down it lists what this aggregator knows.
        if let Some(state) = &state
            && let Err(e) = state.sync_catalog().await
        {
            warn!(error = format!("{e:#}"), "catalog reload failed");
        }
        let tables = match &changes {
            Some(changes) => crate::ddl::overlay(
                self.tables.clone(),
                changes.clone(),
                (&self.catalog, "public"),
            ),
            None => self.tables.clone(),
        };
        let Some(catalog) = tables.catalog(&self.catalog) else {
            return Ok(Vec::new());
        };
        let Some(schema) = catalog.schema("public") else {
            return Ok(Vec::new());
        };
        let mut views = match state {
            Some(state) => state.view_created().await,
            None => HashMap::new(),
        };
        for change in changes.into_iter().flatten() {
            if let crate::ddl::Change::View(view, _) = change {
                views.insert(view.name, view.created);
            }
        }
        let mut relations = Vec::new();
        for name in schema.table_names() {
            let Some(table) = schema.table(&name).await? else {
                continue;
            };
            if let Some(t) = table.downcast_ref::<DistributedTable>() {
                relations.push(Relation {
                    oid: created_oid(t.def.created),
                    columns: (t.def.columns.iter())
                        .map(|c| (c.name.clone(), c.attnum))
                        .collect(),
                    def: Some(t.def.clone()),
                    query: None,
                    name,
                });
            } else if table.table_type() == TableType::View
                && let Some(created) = views.get(&name)
            {
                relations.push(Relation {
                    oid: created_oid(*created),
                    def: None,
                    columns: (table.schema().fields().iter().zip(1..))
                        .map(|(f, place)| (f.name().clone(), place))
                        .collect(),
                    query: table.get_table_definition().map(str::to_owned),
                    name,
                });
            }
        }
        Ok(relations)
    }

    /// The indexes and constraints of `relations`' tables, as partition 0 has them.
    pub async fn objects(&self, relations: &[Relation]) -> DfResult<Objects> {
        let tables: HashMap<&str, (&Relation, &TableDef)> = relations
            .iter()
            .filter_map(|r| Some((r.name.as_str(), (r, r.def.as_deref()?))))
            .collect();
        let types = crate::roles::current().types.clone();
        let domains = types.iter().any(|t| t.domain().is_some());
        let Some(state) = self.state().filter(|_| !tables.is_empty() || domains) else {
            return Ok(Objects::default());
        };
        let schema = crate::cluster::schema_name(0);
        let pool = state.cluster.pool_of(0);
        // Each definition names the tables of its schema as the aggregator's are named.
        let read = async |tx: &tokio_postgres::Client| {
            tx.batch_execute(&format!("SET LOCAL search_path = {schema}"))
                .await?;
            let indexes = tx.query(INDEXES, &[&schema]).await?;
            let mut constraints = tx.query(CONSTRAINTS, &[&schema]).await?;
            constraints.extend(tx.query(DOMAIN_CONSTRAINTS, &[&schema]).await?);
            let columns = tx.query(COLUMNS, &[&schema]).await?;
            anyhow::Ok((indexes, constraints, columns))
        };
        let block = BLOCK.try_with(Arc::clone).ok().filter(|b| b.has_ddl());
        let (indexes, constraints, columns) = match block {
            // The block's own transaction on partition 0's leaf: it sees the block's tables, and
            // another one would wait for the locks the block's DROPs hold, which the block waits
            // for in turn. In a savepoint, which takes the search_path back.
            Some(block) => async {
                let map = state.cluster.map();
                let leaf = map.group_by_leaf(0..1)[0].0;
                let tx = block.every_leaf(&map).await?[leaf].client();
                tx.batch_execute("SAVEPOINT strata_catalog").await?;
                let read = read(tx).await;
                tx.batch_execute("ROLLBACK TO SAVEPOINT strata_catalog; RELEASE strata_catalog")
                    .await?;
                read
            }
            .await
            .map_err(external)?,
            None => async {
                let client = pool.get().await?;
                client.batch_execute("BEGIN").await?;
                let read = read(&client).await;
                client.batch_execute("ROLLBACK").await?;
                read
            }
            .await
            .map_err(|e| external(pool.blame(e)))?,
        };
        // A leaf numbers the columns as they were made, the aggregator as they are now.
        let position = |def: &TableDef, attnum: i16| -> i16 {
            (def.columns.iter())
                .position(|c| c.attnum == attnum)
                .map_or(0, |i| i as i16 + 1)
        };
        let qualified = format!(" ON {schema}.");
        let mut objects = Objects::default();
        for row in indexes {
            let Some((table, def)) = tables.get(row.get::<_, String>(0).as_str()) else {
                continue;
            };
            let name: String = row.get(1);
            let key: Vec<i16> = row.get(13);
            let key: Vec<String> = key.iter().map(|&a| position(def, a).to_string()).collect();
            let plain: String = row.get(17);
            objects.indexes.push(Index {
                oid: index_oid(&name),
                table: table.oid,
                am: row.get(2),
                unique: row.get(3),
                primary: row.get(4),
                clustered: row.get(5),
                valid: row.get(6),
                replident: row.get(7),
                natts: row.get(8),
                nkeyatts: row.get(9),
                nulls_not_distinct: row.get(10),
                exclusion: row.get(11),
                immediate: row.get(12),
                key: key.join(" "),
                collation: row.get(14),
                class: row.get(15),
                option: row.get(16),
                def: plain.replacen(&qualified, " ON public.", 1),
                pretty: row.get(18),
                columns: row.get(19),
                name,
            });
        }
        for row in constraints {
            // A domain's: 7 columns, of DOMAIN_CONSTRAINTS.
            if row.len() == 7 {
                let name: String = row.get(0);
                let Some(t) = crate::domains::leaf_oid(row.get::<_, &str>(1))
                    .and_then(|oid| types.by_oid(i64::from(oid)))
                else {
                    continue;
                };
                let Some(c) = (t.domain().into_iter())
                    .flat_map(|d| &d.constraints)
                    .find(|c| c.name == name)
                else {
                    continue;
                };
                objects.constraints.push(Constraint {
                    oid: c.oid as i32,
                    table: 0,
                    domain: t.oid as i32,
                    kind: row.get(2),
                    deferrable: false,
                    deferred: false,
                    validated: row.get(3),
                    index: 0,
                    foreign: 0,
                    update: " ".to_owned(),
                    delete: " ".to_owned(),
                    matching: " ".to_owned(),
                    key: None,
                    foreign_key: None,
                    local: true,
                    noinherit: row.get(4),
                    def: row.get(5),
                    pretty: row.get(6),
                    name,
                });
                continue;
            }
            let Some((table, def)) = tables.get(row.get::<_, String>(1).as_str()) else {
                continue;
            };
            let name: String = row.get(0);
            let foreign: Option<String> = row.get(7);
            let foreign = foreign.as_deref().and_then(|f| tables.get(f));
            let numbers = |def: &TableDef, key: Option<Vec<i16>>| {
                key.map(|key| key.iter().map(|&a| position(def, a)).collect())
            };
            objects.constraints.push(Constraint {
                oid: constraint_oid(&table.name, &name),
                table: table.oid,
                domain: 0,
                kind: row.get(2),
                deferrable: row.get(3),
                deferred: row.get(4),
                validated: row.get(5),
                index: row.get::<_, Option<String>>(6).map_or(0, |i| index_oid(&i)),
                foreign: foreign.map_or(0, |(f, _)| f.oid),
                update: row.get(8),
                delete: row.get(9),
                matching: row.get(10),
                key: numbers(def, row.get(11)),
                foreign_key: foreign.and_then(|(_, fdef)| numbers(fdef, row.get(12))),
                local: row.get(13),
                noinherit: row.get(14),
                def: row.get(15),
                pretty: row.get(16),
                name,
            });
        }
        for row in columns {
            let Some((table, def)) = tables.get(row.get::<_, String>(0).as_str()) else {
                continue;
            };
            let typid = row.get::<_, i64>(2);
            objects.columns.push(LeafColumn {
                table: table.oid,
                place: position(def, row.get(1)),
                // An extension's type (pgvector's) has another oid on each leaf: strata's own
                // stands, as pg_type lists it.
                // A domain's is the leaves' `domain_<oid>`, which names strata's oid.
                typid: match crate::domains::leaf_oid(row.get::<_, &str>(6)) {
                    Some(domain) => domain as i32,
                    None => i32::try_from(typid)
                        .ok()
                        .filter(|&t| t < FIRST_NORMAL)
                        .unwrap_or(0),
                },
                typmod: row.get(3),
                generated: row.get(4),
                ndims: row.get(5),
            });
        }
        Ok(objects)
    }

    /// The size in bytes of each relation of `oids` in every partition, each a table's or an
    /// index's: (pg_table_size, pg_relation_size, pg_indexes_size). A table's segments count as
    /// its heap. Unknown oids are left out.
    async fn sizes(&self, oids: &[i32]) -> DfResult<HashMap<i32, (i64, i64, i64)>> {
        let relations = self.relations().await?;
        let state = match self.state() {
            Some(state) if !oids.is_empty() => state,
            _ => return Ok(HashMap::new()),
        };
        let tables: HashMap<i32, &str> = (relations.iter())
            .filter(|r| r.def.is_some() && oids.contains(&r.oid))
            .map(|r| (r.oid, r.name.as_str()))
            .collect();
        let indexes: HashMap<i32, String> = if oids.iter().any(|o| *o as u32 >= HASHED) {
            (self.objects(&relations).await?.indexes.into_iter())
                .filter(|i| oids.contains(&i.oid))
                .map(|i| (i.oid, i.name))
                .collect()
        } else {
            HashMap::new()
        };
        let names: Vec<&str> = (tables.values().copied())
            .chain(indexes.values().map(String::as_str))
            .collect();
        if names.is_empty() {
            return Ok(HashMap::new());
        }
        let mut by_name: HashMap<String, (i64, i64, i64)> = HashMap::new();
        let cluster = &state.cluster;
        for (leaf, partitions) in cluster.group_by_leaf(0..cluster.partition_count()) {
            let schemas: Vec<String> = partitions
                .iter()
                .map(|&p| crate::cluster::schema_name(p))
                .collect();
            let parts: Vec<i32> = partitions.iter().map(|&p| p as i32).collect();
            let pool = &cluster.leaves[leaf].pool;
            let rows = async {
                let client = pool.get().await?;
                let heaps = client
                    .query(
                        "SELECT c.relname::text, sum(pg_table_size(c.oid))::int8, \
                         sum(pg_relation_size(c.oid))::int8, sum(pg_indexes_size(c.oid))::int8 \
                         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                         WHERE c.relname = ANY($1) AND n.nspname = ANY($2) GROUP BY 1",
                        &[&names, &schemas],
                    )
                    .await?;
                let segments = client
                    .query(
                        "SELECT table_name, sum(bytes)::int8 FROM strata.segments \
                         WHERE table_name = ANY($1) AND partition = ANY($2) GROUP BY 1",
                        &[&names, &parts],
                    )
                    .await?;
                anyhow::Ok((heaps, segments))
            }
            .await
            .map_err(|e| external(pool.blame(e)))?;
            for row in rows.0 {
                let size = by_name.entry(row.get(0)).or_default();
                size.0 += row.get::<_, i64>(1);
                size.1 += row.get::<_, i64>(2);
                size.2 += row.get::<_, i64>(3);
            }
            for row in rows.1 {
                let size = by_name.entry(row.get(0)).or_default();
                size.0 += row.get::<_, i64>(1);
                size.1 += row.get::<_, i64>(1);
            }
        }
        let size = |name: &str| by_name.get(name).copied().unwrap_or_default();
        Ok((tables.iter().map(|(oid, name)| (*oid, size(name))))
            .chain(indexes.iter().map(|(oid, name)| (*oid, size(name))))
            .collect())
    }

    /// Every relation's name by oid, the indexes' too with `indexes`.
    pub(crate) async fn class_map(&self, indexes: bool) -> DfResult<HashMap<i64, String>> {
        let relations = self.relations().await?;
        let mut names: HashMap<i64, String> = (relations.iter())
            .map(|r| (i64::from(r.oid), r.name.clone()))
            .collect();
        for (name, oid) in &self.system {
            names.insert(i64::from(*oid), name.clone());
        }
        if indexes {
            for index in self.objects(&relations).await?.indexes {
                names.insert(i64::from(index.oid), index.name);
            }
        }
        Ok(names)
    }

    /// What `'name'::regclass` is: the oid of the relation of that name, as an identifier
    /// (`t`, `"T"`, `public.t`, `pg_catalog.pg_class`), or the oid a number spells. An unknown
    /// name is an error, as in Postgres, at the literal regclassin read.
    pub async fn class_oids(&self, names: &[Option<&str>]) -> DfResult<Vec<Option<i64>>> {
        self.read_class_oids(names, true).await
    }

    /// A text's relations, as text_regclass and has_table_privilege(text) read it: a name only,
    /// never the oid its digits spell, refused nowhere in the statement, as Postgres reads the
    /// text when it runs.
    pub async fn text_class_oids(&self, names: &[Option<&str>]) -> DfResult<Vec<Option<i64>>> {
        if let Some(number) = (names.iter().flatten()).find(|n| n.trim().parse::<i64>().is_ok()) {
            return Err(DataFusionError::External(Box::new(
                crate::server::Refusal::new(
                    "42P01",
                    format!("relation \"{number}\" does not exist"),
                ),
            )));
        }
        self.read_class_oids(names, false).await
    }

    async fn read_class_oids(
        &self,
        names: &[Option<&str>],
        placed: bool,
    ) -> DfResult<Vec<Option<i64>>> {
        let place = |refusal: crate::server::Refusal, name: &str| match placed {
            true => refusal.literal(name),
            false => refusal,
        };
        let mut map: Option<HashMap<String, i64>> = None;
        let mut oids = Vec::with_capacity(names.len());
        for name in names {
            let Some(name) = name else {
                oids.push(None);
                continue;
            };
            // regclassin's InvalidOid.
            if name.trim() == "-" {
                oids.push(Some(0));
                continue;
            }
            // regclassin's oid: digits only, so "-1" is a name.
            let digits = name.trim();
            if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
                let oid = digits.parse::<u32>().map_err(|_| {
                    DataFusionError::External(Box::new(place(
                        crate::server::Refusal::new(
                            "22003",
                            format!("value \"{name}\" is out of range for type oid"),
                        ),
                        name,
                    )))
                })?;
                oids.push(Some(i64::from(oid)));
                continue;
            }
            let parts: Vec<String> = name
                .split('.')
                .map(
                    |p| match p.strip_prefix('"').and_then(|p| p.strip_suffix('"')) {
                        Some(quoted) => quoted.to_owned(),
                        None => p.trim().to_lowercase(),
                    },
                )
                .collect();
            let (schema, relation) = match parts.as_slice() {
                [relation] => (None, relation),
                [schema, relation] => (Some(schema.as_str()), relation),
                _ => {
                    return Err(DataFusionError::External(Box::new(
                        crate::server::Refusal::new(
                            "42601",
                            format!("improper relation name (too many dotted names): {name}"),
                        ),
                    )));
                }
            };
            if map.is_none() {
                let by_oid = self.class_map(true).await?;
                map = Some(by_oid.into_iter().map(|(oid, name)| (name, oid)).collect());
            }
            let found = map
                .as_ref()
                .and_then(|m| m.get(relation))
                .copied()
                .filter(|&oid| {
                    let system = oid < i64::from(FIRST_NORMAL);
                    match schema {
                        None => true,
                        Some("pg_catalog") => system,
                        Some("public") => !system,
                        Some(_) => false,
                    }
                })
                .or_else(|| {
                    let information = crate::infoschema::relations_by_oid();
                    (schema == Some("information_schema"))
                        .then(|| information.into_iter().find(|(_, n)| n == relation))
                        .flatten()
                        .map(|(oid, _)| oid)
                });
            match found {
                Some(oid) => oids.push(Some(oid)),
                // Named as read: lowercased, or what its quotes hold.
                None => {
                    return Err(DataFusionError::External(Box::new(place(
                        crate::server::Refusal::new(
                            "42P01",
                            format!("relation \"{}\" does not exist", parts.join(".")),
                        ),
                        name,
                    ))));
                }
            }
        }
        Ok(oids)
    }

    /// The name `::regclass` gives `oid`: Postgres's `-` for 0, the number for an unknown one.
    async fn class_names(&self, oids: &[Option<i64>]) -> DfResult<Vec<Option<String>>> {
        let indexes = oids.iter().flatten().any(|&o| o >= i64::from(HASHED));
        let names = self.class_map(indexes).await?;
        let information = crate::infoschema::relations_by_oid();
        Ok(oids
            .iter()
            .map(|o| {
                // regclassout's quote_identifier: `"T x"`, as the name reads back.
                o.map(|o| match (o, information.get(&o)) {
                    (0, _) => "-".to_owned(),
                    (_, Some(n)) => {
                        format!("information_schema.{}", crate::roles::quote_identifier(n))
                    }
                    (o, None) => (names.get(&o))
                        .map_or_else(|| o.to_string(), |n| crate::roles::quote_identifier(n)),
                })
            })
            .collect())
    }
}

/// The pg_catalog functions that read the leaves or the relations: pg_get_indexdef,
/// pg_get_constraintdef, the size functions, and the names of oid alias casts (`::regclass`).
pub fn functions(relations: &Arc<Relations>) -> Vec<ScalarUDF> {
    let any = |counts: &[usize]| {
        Signature::one_of(
            counts.iter().map(|&n| TypeSignature::Any(n)).collect(),
            Volatility::Stable,
        )
    };
    let lookup = |name: &'static str, what: What, signature: Signature| {
        AsyncScalarUDF::new(Arc::new(Lookup {
            name,
            what,
            signature,
            relations: relations.clone(),
        }))
        .into_scalar_udf()
    };
    vec![
        lookup("pg_get_indexdef", What::IndexDef, any(&[1, 3])),
        lookup("pg_get_constraintdef", What::ConstraintDef, any(&[1, 2])),
        lookup("pg_get_viewdef", What::ViewDef, any(&[1, 2])),
        lookup("pg_table_size", What::Size(0), any(&[1])),
        lookup("pg_relation_size", What::Size(1), any(&[1])),
        lookup("pg_indexes_size", What::Size(2), any(&[1])),
        lookup("pg_total_relation_size", What::Size(3), any(&[1])),
        lookup(REGCLASS_NAME, What::Name("regclass"), any(&[1])),
        lookup(REGCLASS_OID, What::ClassOid, any(&[1])),
        lookup(TEXT_REGCLASS, What::TextClassOid, any(&[1])),
        lookup(REGNAMESPACE_NAME, What::Name("regnamespace"), any(&[1])),
        lookup(REGTYPE_NAME, What::Name("regtype"), any(&[1])),
        lookup(REGPROC_NAME, What::Name("regproc"), any(&[1])),
        lookup(REGROLE_NAME, What::Name("regrole"), any(&[1])),
        lookup(REGCONFIG_NAME, What::Name("regconfig"), any(&[1])),
        lookup(REGDICTIONARY_NAME, What::Name("regdictionary"), any(&[1])),
    ]
}

const REGCLASS_NAME: &str = "strata_regclass_name";
/// `'name'::regclass` (pgcatalog.rs regclass_literals).
pub const REGCLASS_OID: &str = "strata_regclass_oid";
/// A text's cast to regclass (`relname::text::regclass`, `$1::regclass` of a text parameter).
const TEXT_REGCLASS: &str = "strata_text_regclass";
const REGNAMESPACE_NAME: &str = "strata_regnamespace_name";
const REGTYPE_NAME: &str = "strata_regtype_name";
const REGPROC_NAME: &str = "strata_regproc_name";
const REGROLE_NAME: &str = "strata_regrole_name";
const REGCONFIG_NAME: &str = "strata_regconfig_name";
const REGDICTIONARY_NAME: &str = "strata_regdictionary_name";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum What {
    IndexDef,
    ConstraintDef,
    /// A view's query as the client wrote it: strata keeps no parsed form to print as Postgres
    /// does, which also qualifies and parenthesizes.
    ViewDef,
    /// pg_table_size, pg_relation_size, pg_indexes_size, pg_total_relation_size.
    Size(u8),
    /// What a cast to this oid alias type prints.
    Name(&'static str),
    /// The oid a relation's name is.
    ClassOid,
    /// text_regclass: as ClassOid, but a text is a name only, never the oid its digits spell.
    TextClassOid,
}

#[derive(Debug)]
struct Lookup {
    name: &'static str,
    what: What,
    signature: Signature,
    relations: Arc<Relations>,
}

impl PartialEq for Lookup {
    fn eq(&self, other: &Self) -> bool {
        self.what == other.what && Arc::ptr_eq(&self.relations, &other.relations)
    }
}

impl Eq for Lookup {}

impl Hash for Lookup {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.what.hash(state);
    }
}

/// The oids of a column of oids, a number or a relation's name (`pg_table_size('t')`, as Postgres
/// reads a literal as regclass).
async fn oids(relations: &Relations, arg: &ArrayRef) -> DfResult<Vec<Option<i64>>> {
    if matches!(
        arg.data_type(),
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
    ) {
        let names = datafusion::arrow::compute::cast(arg, &DataType::Utf8)?;
        let names: Vec<Option<&str>> = names.as_string::<i32>().iter().collect();
        return relations.class_oids(&names).await;
    }
    // An oid's bits, as an alias type's value holds it (4294967295 as -1).
    if let Some(oids) = arg.as_primitive_opt::<datafusion::arrow::datatypes::Int32Type>() {
        return Ok(oids
            .iter()
            .map(|o| o.map(|o| i64::from(o as u32)))
            .collect());
    }
    let numbers = datafusion::arrow::compute::cast(arg, &DataType::Int64)?;
    Ok(numbers
        .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
        .iter()
        .collect())
}

impl ScalarUDFImpl for Lookup {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(match self.what {
            What::Size(_) => DataType::Int64,
            What::ClassOid | What::TextClassOid => DataType::Int32,
            What::Name(_) => names_type(&arg_types[0]),
            _ => DataType::Utf8,
        })
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(match self.what {
            What::Size(_) => Arc::new(Field::new(self.name, DataType::Int64, true)),
            What::ClassOid | What::TextClassOid => {
                Arc::new(Field::new(self.name, DataType::Int32, true))
            }
            // An array's names are text's array, marked as the alias type's on the list.
            What::Name(kind) => Arc::new(
                crate::pgcatalog::reg_field(self.name, kind)
                    .as_ref()
                    .clone()
                    .with_data_type(names_type(args.arg_fields[0].data_type())),
            ),
            _ => Arc::new(Field::new(self.name, DataType::Utf8, true)),
        })
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        Err(DataFusionError::Internal(format!(
            "{} runs as an async function",
            self.name
        )))
    }
}

/// The type of the names of an alias type's values of `ty`: text, or text's array of as many
/// dimensions.
fn names_type(ty: &DataType) -> DataType {
    match ty {
        DataType::List(item) => DataType::new_list(names_type(item.data_type()), true),
        _ => DataType::Utf8,
    }
}

#[async_trait]
impl AsyncScalarUDFImpl for Lookup {
    async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let rows = args.number_rows;
        let arrays = (args.args.iter())
            .map(|a| a.to_array(rows))
            .collect::<DfResult<Vec<_>>>()?;
        // An array's elements are named each, in the same shape: the innermost values are
        // named, and each dimension's offsets and NULLs put back around them.
        if let What::Name(_) = self.what
            && let DataType::List(_) = arrays[0].data_type()
        {
            let mut lists = Vec::new();
            let mut values = Arc::clone(&arrays[0]);
            while let DataType::List(_) = values.data_type() {
                let list = values.as_list::<i32>().clone();
                values = Arc::clone(list.values());
                lists.push(list);
            }
            let oids = oids(&self.relations, &values).await?;
            let mut names = self.names(&oids).await?;
            for list in lists.into_iter().rev() {
                let item = Arc::new(Field::new_list_field(names.data_type().clone(), true));
                let (_, offsets, _, nulls) = list.into_parts();
                names = Arc::new(datafusion::arrow::array::ListArray::try_new(
                    item, offsets, names, nulls,
                )?);
            }
            return Ok(ColumnarValue::Array(names));
        }
        if self.what == What::TextClassOid {
            let names = datafusion::arrow::compute::cast(&arrays[0], &DataType::Utf8)?;
            let names: Vec<Option<&str>> = names.as_string::<i32>().iter().collect();
            let oids = self.relations.text_class_oids(&names).await?;
            return Ok(ColumnarValue::Array(Arc::new(
                (oids.iter())
                    .map(|o| o.and_then(|o| i32::try_from(o).ok()))
                    .collect::<Int32Array>(),
            )));
        }
        let oids = oids(&self.relations, &arrays[0]).await?;
        if let What::Name(_) = self.what {
            return Ok(ColumnarValue::Array(self.names(&oids).await?));
        }
        let flag = |i: usize| -> DfResult<Vec<Option<bool>>> {
            Ok(match arrays.get(i) {
                Some(a) => datafusion::arrow::compute::cast(a, &DataType::Boolean)?
                    .as_boolean()
                    .iter()
                    .collect(),
                None => vec![Some(false); rows],
            })
        };
        let array: ArrayRef = match self.what {
            What::IndexDef => {
                let relations = self.relations.relations().await?;
                let objects = self.relations.objects(&relations).await?;
                let columns = match arrays.get(1) {
                    Some(a) => datafusion::arrow::compute::cast(a, &DataType::Int64)?
                        .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
                        .iter()
                        .collect(),
                    None => vec![Some(0); rows],
                };
                let pretty = flag(2)?;
                Arc::new(
                    (0..rows)
                        .map(|row| {
                            let index = objects
                                .indexes
                                .iter()
                                .find(|i| Some(i64::from(i.oid)) == oids[row])?;
                            // Postgres's column numbers start at 1; 0 is the whole index, and
                            // past the last column the text is empty.
                            Some(match columns[row]? {
                                0 if pretty[row]? => index.pretty.clone(),
                                0 => index.def.clone(),
                                c => (usize::try_from(c - 1).ok())
                                    .and_then(|c| index.columns.get(c).cloned())
                                    .unwrap_or_default(),
                            })
                        })
                        .collect::<StringArray>(),
                )
            }
            What::ConstraintDef => {
                let relations = self.relations.relations().await?;
                let objects = self.relations.objects(&relations).await?;
                let pretty = flag(1)?;
                Arc::new(
                    (0..rows)
                        .map(|row| {
                            let c = objects
                                .constraints
                                .iter()
                                .find(|c| Some(i64::from(c.oid)) == oids[row])?;
                            Some(match pretty[row]? {
                                true => c.pretty.clone(),
                                false => c.def.clone(),
                            })
                        })
                        .collect::<StringArray>(),
                )
            }
            What::ViewDef => {
                let relations = self.relations.relations().await?;
                // The integer form's (a wrap column) is pretty too, as Postgres's is.
                let pretty = match arrays.get(1) {
                    Some(a) if a.data_type().is_integer() => vec![Some(true); rows],
                    _ => flag(1)?,
                };
                Arc::new(
                    (oids.iter().zip(pretty))
                        .map(|(o, pretty)| {
                            let o = (*o)?;
                            if let Some(view) = crate::sysrel::system_view_of(o) {
                                return Some(match pretty? {
                                    true => view.pretty.clone(),
                                    false => view.definition.clone(),
                                });
                            }
                            let r = relations.iter().find(|r| i64::from(r.oid) == o)?;
                            r.query.clone()
                        })
                        .collect::<StringArray>(),
                )
            }
            What::Size(which) => {
                let wanted: Vec<i32> = oids.iter().flatten().map(|&o| o as i32).collect();
                let sizes = self.relations.sizes(&wanted).await?;
                Arc::new(
                    oids.iter()
                        .map(|o| {
                            let (table, relation, indexes) = *sizes.get(&((*o)? as i32))?;
                            Some(match which {
                                0 => table,
                                1 => relation,
                                2 => indexes,
                                _ => table + indexes,
                            })
                        })
                        .collect::<Int64Array>(),
                )
            }
            What::ClassOid => Arc::new(
                oids.iter()
                    .map(|o| o.and_then(|o| u32::try_from(o).ok()).map(|o| o as i32))
                    .collect::<Int32Array>(),
            ),
            What::Name(_) | What::TextClassOid => unreachable!("returned above"),
        };
        Ok(ColumnarValue::Array(array))
    }
}

impl Lookup {
    /// What the alias type of a What::Name prints for each of `oids`.
    async fn names(&self, oids: &[Option<i64>]) -> DfResult<ArrayRef> {
        let What::Name(kind) = self.what else {
            return Err(DataFusionError::Internal(format!(
                "{} names nothing",
                self.name
            )));
        };
        Ok(match kind {
            "regclass" => Arc::new(StringArray::from(self.relations.class_names(oids).await?)),
            "regnamespace" => Arc::new(
                oids.iter()
                    .map(|o| {
                        o.map(|o| match o {
                            0 => "-".to_owned(),
                            o if o == i64::from(PG_CATALOG) => "pg_catalog".to_owned(),
                            o if o == i64::from(PUBLIC) => "public".to_owned(),
                            o if o == crate::infoschema::namespace() => {
                                "information_schema".to_owned()
                            }
                            o => o.to_string(),
                        })
                    })
                    .collect::<StringArray>(),
            ),
            // regroleout: `-` for 0, the number of no role, the role's name quoted as an
            // identifier.
            "regrole" => {
                let auth = crate::roles::current();
                Arc::new(
                    oids.iter()
                        .map(|o| {
                            o.map(|o| match (o, auth.by_oid(o)) {
                                (0, _) => "-".to_owned(),
                                (_, Some(role)) => crate::roles::quote_identifier(&role.name),
                                (o, None) => o.to_string(),
                            })
                        })
                        .collect::<StringArray>(),
                )
            }
            // regconfigout: `-` for 0, the number of no configuration.
            "regconfig" => Arc::new(
                oids.iter()
                    .map(|o| {
                        o.map(|o| match (o, crate::tsparser::Config::name_of_oid(o)) {
                            (0, _) => "-".to_owned(),
                            (_, Some(name)) => name.to_owned(),
                            (o, None) => o.to_string(),
                        })
                    })
                    .collect::<StringArray>(),
            ),
            // regdictionaryout: `-` for 0, the number of no dictionary.
            "regdictionary" => Arc::new(
                oids.iter()
                    .map(|o| {
                        o.map(|o| match (o, crate::tsparser::Dictionary::name_of_oid(o)) {
                            (0, _) => "-".to_owned(),
                            (_, Some(name)) => name,
                            (o, None) => o.to_string(),
                        })
                    })
                    .collect::<StringArray>(),
            ),
            // regprocout: `-` for 0, the number of no function.
            "regproc" => {
                let builtins = crate::describe::builtins()?;
                Arc::new(
                    oids.iter()
                        .map(|o| {
                            o.map(|o| match o {
                                0 => "-".to_owned(),
                                o => builtins.regproc_name(o).unwrap_or_else(|| o.to_string()),
                            })
                        })
                        .collect::<StringArray>(),
                )
            }
            _ => Arc::new(
                oids.iter()
                    .map(|o| o.map(crate::pgcatalog::type_name))
                    .collect::<StringArray>(),
            ),
        })
    }
}

/// The function that names an oid of the alias type `field` marks (a cast's), if strata names
/// that type.
fn name_function(field: &Field) -> Option<&'static str> {
    kind_name_function(innermost(field).metadata().get(OID_ALIAS_KEY)?)
}

/// The elements' field of `field` where it is an array of any dimensions, else `field`: an
/// array of an alias type (`::regclass[]`, `ARRAY[x::regtype]`) has the type's marks on its
/// item, and its elements are named each.
fn innermost(field: &Field) -> &Field {
    match field.data_type() {
        DataType::List(item) => innermost(item),
        _ => field,
    }
}

/// The function that names an oid of a value the field marks as of an alias type: a catalog
/// column of one (pg_operator.oprcode, a regproc), not one that only reads names as its kind
/// does (atttypid, an oid). A cast's own field is read by name_function instead: the field
/// DataFusion derives for a cast keeps its operand's marks, so only an Int32 is still the oid
/// (`oprcode::text` in a subquery is its name already).
fn value_name_function(field: &Field) -> Option<&'static str> {
    let element = innermost(field);
    if *element.data_type() != DataType::Int32 {
        return None;
    }
    kind_name_function(element.metadata().get(REG_TYPE_KEY)?)
}

fn kind_name_function(kind: &str) -> Option<&'static str> {
    match kind {
        "regclass" => Some(REGCLASS_NAME),
        "regnamespace" => Some(REGNAMESPACE_NAME),
        "regproc" => Some(REGPROC_NAME),
        "regtype" => Some(REGTYPE_NAME),
        "regrole" => Some(REGROLE_NAME),
        "regconfig" => Some(REGCONFIG_NAME),
        "regdictionary" => Some(REGDICTIONARY_NAME),
        _ => None,
    }
}

/// A cast to an oid alias type that strata names, under any aliases; else, of a projection's
/// expression (a column, an array's element), `field` (its output's) marked as of one.
fn alias_cast(expr: &Expr, field: &Field) -> Option<&'static str> {
    match expr {
        Expr::Alias(alias) => alias_cast(&alias.expr, field),
        Expr::Cast(Cast { field, .. })
        | Expr::TryCast(datafusion::logical_expr::TryCast { field, .. }) => name_function(field),
        _ => value_name_function(field),
    }
}

/// Oid alias values convert to text as names, as Postgres's output functions give them
/// (regprocout): `::regclass::text`, `oprcode::text`, and the casts type coercion adds where text
/// is wanted (`'x' || oprcode`, concat_ws). An analyzer rule after DataFusion's, so that it sees
/// those too; it holds the name functions, which an analyzer rule has no registry to find.
#[derive(Debug)]
pub struct RegText {
    functions: HashMap<&'static str, Arc<ScalarUDF>>,
    /// Each alias type's input function, by the type's name: a text that is no literal reads
    /// as a name (`relname::text::regclass`, `$1::regtype`), not an integer.
    inputs: HashMap<&'static str, Arc<ScalarUDF>>,
}

impl RegText {
    pub fn new(session: &dyn datafusion::execution::FunctionRegistry) -> DfResult<Self> {
        let functions = [
            REGCLASS_NAME,
            REGNAMESPACE_NAME,
            REGPROC_NAME,
            REGTYPE_NAME,
            REGROLE_NAME,
            REGCONFIG_NAME,
            REGDICTIONARY_NAME,
        ]
        .into_iter()
        .map(|name| Ok((name, session.udf(name)?)))
        .collect::<DfResult<_>>()?;
        let inputs = [
            "regclass",
            "regnamespace",
            "regproc",
            "regtype",
            "regrole",
            "regconfig",
            "regdictionary",
        ]
        .into_iter()
        .map(|kind| {
            let name = match kind {
                "regclass" => TEXT_REGCLASS.to_owned(),
                kind => crate::pgcatalog::reg_in_name(kind),
            };
            Ok((kind, session.udf(&name)?))
        })
        .collect::<DfResult<_>>()?;
        Ok(Self { functions, inputs })
    }
}

impl datafusion::optimizer::AnalyzerRule for RegText {
    fn name(&self) -> &str {
        "strata_reg_text"
    }

    fn analyze(
        &self,
        plan: LogicalPlan,
        _config: &datafusion::config::ConfigOptions,
    ) -> DfResult<LogicalPlan> {
        Ok(plan
            .transform_up_with_subqueries(|node| {
                let names = NamePreserver::new(&node);
                let schema = datafusion::logical_expr::utils::merge_schema(&node.inputs());
                node.map_expressions(|e| {
                    let saved = names.save(&e);
                    let e = e.transform_up(|e| {
                        // array_to_string writes an array's elements by their output function:
                        // an alias type's names.
                        // Under the coercion's cast of it to a list of no marks.
                        if let Expr::ScalarFunction(call) = &e
                            && call.name() == "array_to_string"
                            && let Some(mut array) = call.args.first()
                        {
                            let reg = loop {
                                let f = (array.to_field(&schema).ok())
                                    .and_then(|(_, f)| value_name_function(&f));
                                match (f, array) {
                                    (Some(f), _) => break Some(f),
                                    (None, Expr::Cast(Cast { expr, .. })) => array = expr,
                                    (None, _) => break None,
                                }
                            };
                            if let Some(f) = reg {
                                let mut call = call.clone();
                                call.args[0] = self.functions[f].call(vec![array.clone()]);
                                return Ok(Transformed::yes(Expr::ScalarFunction(call)));
                            }
                        }
                        let Expr::Cast(Cast { expr, field }) = &e else {
                            return Ok(Transformed::no(e));
                        };
                        let text = |e: &Expr| {
                            (e.to_field(&schema).ok()).is_some_and(|(_, f)| {
                                matches!(
                                    f.data_type(),
                                    DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
                                )
                            })
                        };
                        if *field.data_type() == DataType::Int32
                            && let Some(input) = (field.metadata().get(OID_ALIAS_KEY))
                                .and_then(|kind| self.inputs.get(kind.as_str()))
                            && text(expr)
                        {
                            return Ok(Transformed::yes(Expr::Cast(Cast {
                                expr: Box::new(input.call(vec![(**expr).clone()])),
                                field: field.clone(),
                            })));
                        }
                        let inner = match expr.as_ref() {
                            Expr::Cast(Cast { field: inner, .. }) => name_function(inner),
                            Expr::Column(c) => (schema.qualified_field_from_column(c).ok())
                                .and_then(|(_, f)| value_name_function(f)),
                            // An array's element or slice (`(x::regclass[])[1]::text`).
                            e => (e.to_field(&schema).ok())
                                .and_then(|(_, f)| value_name_function(&f)),
                        };
                        match inner {
                            Some(f)
                                if matches!(
                                    field.data_type(),
                                    DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
                                ) =>
                            {
                                let named = self.functions[f].call(vec![(**expr).clone()]);
                                Ok(Transformed::yes(Expr::Cast(Cast::new(
                                    Box::new(named),
                                    field.data_type().clone(),
                                ))))
                            }
                            _ => Ok(Transformed::no(e)),
                        }
                    })?;
                    Ok(e.update_data(|e| saved.restore(e)))
                })?
                .transform_data(|node| self.hoist(node))
            })?
            .data)
    }
}

impl RegText {
    /// DataFusion evaluates async functions only in projections and filters: a name grouped,
    /// sorted or windowed by (`GROUP BY oprcode::text`) is computed in a projection under the
    /// node instead, which then reads its column. A sort's or window's output keeps its own
    /// columns only.
    fn hoist(&self, node: LogicalPlan) -> DfResult<Transformed<LogicalPlan>> {
        if !matches!(
            node,
            LogicalPlan::Aggregate(_) | LogicalPlan::Sort(_) | LogicalPlan::Window(_)
        ) {
            return Ok(Transformed::no(node));
        }
        let mut calls: Vec<Expr> = Vec::new();
        for e in node.expressions() {
            e.apply(|e| {
                if let Expr::ScalarFunction(f) = e
                    && (self.functions.contains_key(f.name()) || f.name() == TEXT_REGCLASS)
                    && !calls.contains(e)
                {
                    calls.push(e.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        if calls.is_empty() {
            return Ok(Transformed::no(node));
        }
        let column = |i: usize| format!("strata_reg_text_{i}");
        let input = node.inputs()[0].clone();
        let below = (input.schema().columns().into_iter().map(Expr::Column))
            .chain((calls.iter().enumerate()).map(|(i, c)| c.clone().alias(column(i))));
        let below = LogicalPlanBuilder::from(input).project(below)?.build()?;
        // Each call is under the alias analyze gave its expression, which keeps the name.
        let exprs = (node.expressions().into_iter())
            .map(|e| {
                let e = e.transform_up(|e| match calls.iter().position(|c| *c == e) {
                    Some(i) => Ok(Transformed::yes(Expr::Column(Column::from_name(column(i))))),
                    None => Ok(Transformed::no(e)),
                })?;
                Ok(e.data)
            })
            .collect::<DfResult<Vec<_>>>()?;
        let columns = node.schema().columns();
        let hoisted = node.with_new_exprs(exprs, vec![below])?;
        let hoisted = match hoisted {
            LogicalPlan::Aggregate(_) => hoisted,
            _ => LogicalPlanBuilder::from(hoisted)
                .project(columns.into_iter().map(Expr::Column))?
                .build()?,
        };
        Ok(Transformed::yes(hoisted))
    }
}

/// Oid alias values print names as the query's own columns, as in Postgres: `conrelid::regclass`,
/// a regproc column (`SELECT oprcode`). Elsewhere an alias type is an oid, which compares and
/// sorts as Postgres's does; as text it is a name (RegText).
pub fn reg_names(
    plan: LogicalPlan,
    session: &dyn datafusion::execution::FunctionRegistry,
) -> DfResult<LogicalPlan> {
    let udf = |name: &str| session.udf(name);
    // The query's own columns: those of the projection under its ORDER BY and LIMIT. They are
    // named under the ORDER BY, in columns of their own: it sorts by the oid, as Postgres's does,
    // and DataFusion's node for async functions may lose the order of what it reads. An ORDER BY
    // of a column the select list lacks has the list's columns projected over it, put back last.
    let trim_of = |projection: &datafusion::logical_expr::Projection| {
        matches!(
            projection.input.as_ref(),
            LogicalPlan::Sort(_) | LogicalPlan::Limit(_)
        ) && (projection.expr.iter()).all(|e| matches!(e, Expr::Column(_)))
    };
    // With a LIMIT that projection is under it (`ORDER BY c.oid LIMIT 2`, c.oid not listed):
    // taken over the LIMIT instead, which keeps the same rows.
    let plan = match plan {
        LogicalPlan::Limit(mut limit) => match Arc::unwrap_or_clone(limit.input) {
            LogicalPlan::Projection(projection) if trim_of(&projection) => {
                limit.input = projection.input;
                LogicalPlanBuilder::from(LogicalPlan::Limit(limit))
                    .project(projection.expr)?
                    .build()?
            }
            input => {
                limit.input = Arc::new(input);
                LogicalPlan::Limit(limit)
            }
        },
        plan => plan,
    };
    let (trim, plan) = match plan {
        LogicalPlan::Projection(projection) if trim_of(&projection) => (
            Some(projection.expr),
            Arc::unwrap_or_clone(projection.input),
        ),
        plan => (None, plan),
    };
    let trimmed = |plan: LogicalPlan| match &trim {
        Some(exprs) => LogicalPlanBuilder::from(plan)
            .project(exprs.clone())?
            .build(),
        None => Ok(plan),
    };
    let mut above = Vec::new();
    let mut node = plan;
    while let LogicalPlan::Sort(_) | LogicalPlan::Limit(_) = node {
        let input = node.inputs()[0].clone();
        above.push(node);
        node = input;
    }
    let kinds: Vec<Option<&str>> = match &node {
        LogicalPlan::Projection(projection) => (projection.expr.iter())
            .zip(projection.schema.fields())
            .map(|(e, f)| alias_cast(e, f))
            .collect(),
        // A UNION's columns, its first query's fields.
        node => (node.schema().fields().iter())
            .map(|f| value_name_function(f))
            .collect(),
    };
    if kinds.iter().all(Option::is_none) {
        return trimmed(above.into_iter().rev().try_fold(node, put_back)?);
    }
    let columns = node.schema().columns();
    let named = |i: usize| format!("strata_reg_name_{i}");
    let mut exprs: Vec<Expr> = columns.iter().cloned().map(Expr::Column).collect();
    for (i, (column, kind)) in columns.iter().zip(&kinds).enumerate() {
        if let Some(f) = kind {
            exprs.push(
                udf(f)?
                    .call(vec![Expr::Column(column.clone())])
                    .alias(named(i)),
            );
        }
    }
    let node = LogicalPlanBuilder::from(node).project(exprs)?.build()?;
    let node = above.into_iter().rev().try_fold(node, put_back)?;
    let exprs =
        (columns.into_iter().zip(kinds).enumerate()).map(|(i, (column, kind))| match kind {
            Some(_) => Expr::Column(Column::from_name(named(i))).alias(column.name),
            None => Expr::Column(column),
        });
    trimmed(LogicalPlanBuilder::from(node).project(exprs)?.build()?)
}

/// `node`, a Sort or Limit, over `input`.
fn put_back(input: LogicalPlan, node: LogicalPlan) -> DfResult<LogicalPlan> {
    node.with_new_exprs(node.expressions(), vec![input])
}

/// DataFusion runs no async function within another's arguments: its planner computes only the
/// outer call, whose arguments then call the inner one directly, an internal error. A name over
/// a lookup is one (`relname::text::regclass` printed: strata_regclass_name over
/// strata_regclass_oid), which reg_names puts in projections of their own until DataFusion's
/// optimizer merges them. This rule, after it, computes each inner call in a projection under
/// the node instead, which then reads its column.
#[derive(Debug)]
pub struct AsyncSplit;

fn is_async(e: &Expr) -> bool {
    matches!(e, Expr::ScalarFunction(f) if f.func.as_async().is_some())
}

impl datafusion::optimizer::OptimizerRule for AsyncSplit {
    fn name(&self) -> &str {
        "strata_async_split"
    }

    fn apply_order(&self) -> Option<datafusion::optimizer::ApplyOrder> {
        Some(datafusion::optimizer::ApplyOrder::BottomUp)
    }

    fn supports_rewrite(&self) -> bool {
        true
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn datafusion::optimizer::OptimizerConfig,
    ) -> DfResult<Transformed<LogicalPlan>> {
        if !matches!(plan, LogicalPlan::Projection(_) | LogicalPlan::Filter(_)) {
            return Ok(Transformed::no(plan));
        }
        // A filter's output is its input's: the columns split below it are put away again,
        // over it, once it has none left.
        let columns = plan.schema().columns();
        let mut node = plan;
        let mut changed = false;
        loop {
            // The innermost of the calls within another's arguments: what they call is
            // computed below first, a level at a time.
            let mut inner: Vec<Expr> = Vec::new();
            for e in node.expressions() {
                e.apply(|e| {
                    if let Expr::ScalarFunction(f) = e
                        && is_async(e)
                    {
                        for arg in &f.args {
                            arg.apply(|a| {
                                if is_async(a)
                                    && !a.exists(|x| Ok(x != a && is_async(x)))?
                                    && !inner.contains(a)
                                {
                                    inner.push(a.clone());
                                }
                                Ok(TreeNodeRecursion::Continue)
                            })?;
                        }
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
            if inner.is_empty() {
                return Ok(match node {
                    LogicalPlan::Filter(_) if changed => Transformed::yes(
                        LogicalPlanBuilder::from(node)
                            .project(columns.into_iter().map(Expr::Column))?
                            .build()?,
                    ),
                    node => Transformed::new_transformed(node, changed),
                });
            }
            changed = true;
            let input = node.inputs()[0].clone();
            // Names the input has none of: a split level's columns pass through the next's.
            let fresh: Vec<String> = (0..)
                .map(|i| format!("strata_async_{i}"))
                .filter(|c| !input.schema().has_column_with_unqualified_name(c))
                .take(inner.len())
                .collect();
            let column = |i: usize| fresh[i].clone();
            let below = (input.schema().columns().into_iter().map(Expr::Column))
                .chain((inner.iter().enumerate()).map(|(i, c)| c.clone().alias(column(i))));
            let below = LogicalPlanBuilder::from(input).project(below)?.build()?;
            let names = NamePreserver::new(&node);
            let exprs = (node.expressions().into_iter())
                .map(|e| {
                    let saved = names.save(&e);
                    let e = e.transform_up(|e| match inner.iter().position(|c| *c == e) {
                        Some(i) => Ok(Transformed::yes(Expr::Column(Column::from_name(column(i))))),
                        None => Ok(Transformed::no(e)),
                    })?;
                    Ok(saved.restore(e.data))
                })
                .collect::<DfResult<Vec<_>>>()?;
            node = node.with_new_exprs(exprs, vec![below])?;
        }
    }
}

/// A batch of `schema` with `rows` rows: `given` columns by name, the others NULL, or where the
/// column takes no NULL, zero, false or empty.
pub fn batch(
    schema: &SchemaRef,
    rows: usize,
    mut given: HashMap<&str, ArrayRef>,
) -> DfResult<RecordBatch> {
    let columns = schema
        .fields()
        .iter()
        .map(|f| {
            if let Some(a) = given.remove(f.name().as_str()) {
                return a;
            }
            if f.is_nullable() {
                return new_null_array(f.data_type(), rows);
            }
            match f.data_type() {
                DataType::Int16 => Arc::new(Int16Array::from(vec![0; rows])) as ArrayRef,
                DataType::Int32 => Arc::new(Int32Array::from(vec![0; rows])),
                DataType::Int64 => Arc::new(Int64Array::from(vec![0; rows])),
                DataType::Float64 => Arc::new(Float64Array::from(vec![0.0; rows])),
                DataType::Boolean => Arc::new(BooleanArray::from(vec![false; rows])),
                DataType::Utf8 => Arc::new(StringArray::from(vec![""; rows])),
                t => new_null_array(t, rows),
            }
        })
        .collect();
    Ok(RecordBatch::try_new(schema.clone(), columns)?)
}
