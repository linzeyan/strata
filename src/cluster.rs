//! Leaf connections, the partition map, and shard hashing.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, OnceLock, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use deadpool_postgres::{
    Connect, Manager, ManagerConfig, Object, Pool, PoolError, Runtime, TimeoutType,
};
use futures::future::BoxFuture;
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio_postgres::AsyncMessage;
use tokio_postgres::config::Host;
use tokio_postgres::error::DbError;
use tokio_postgres::error::{Severity, SqlState};
use tokio_postgres::tls::NoTlsStream;
use tokio_postgres::{CancelToken, Client, Connection, NoTls, Socket};
use tracing::warn;

use crate::server::Refusal;
use crate::types::TableDef;
use crate::worker::{Local, Worker};

/// Segment metadata lives on the same leaf as the partition's heap rows, so a flush can move
/// rows from one to the other in a single local transaction. `min_values` / `max_values` hold
/// one entry per table column (see stats.rs); `deleted` is the deletion vector (storage.rs).
const LEAF_SCHEMA: &str = "
CREATE SCHEMA IF NOT EXISTS strata;
CREATE SEQUENCE IF NOT EXISTS strata.segment_id;
CREATE TABLE IF NOT EXISTS strata.segments (
    table_name text   NOT NULL,
    partition  int    NOT NULL,
    id         bigint NOT NULL,
    path       text   NOT NULL,
    bytes      bigint NOT NULL,
    row_count  bigint NOT NULL,
    min_values text[] NOT NULL,
    max_values text[] NOT NULL,
    deleted    bytea  NOT NULL DEFAULT '',
    -- Keys of the segment's HNSW graphs, each in a file beside the segment's (hnsw.rs).
    ann        text[] NOT NULL DEFAULT '{}',
    PRIMARY KEY (table_name, partition, id)
);
-- Files compaction replaced (flush.rs). GC keeps each for the grace period after it was replaced, as
-- it keeps a new file for the grace period after it was written: a scan that listed the segments
-- before may still read it.
CREATE TABLE IF NOT EXISTS strata.retired (
    path       text        PRIMARY KEY,
    retired_at timestamptz NOT NULL DEFAULT now()
);
-- The leaf's tables and their incarnations from meta, written by the DDL that creates and drops
-- them: every statement checks the definition it was planned with here (Guard).
CREATE TABLE IF NOT EXISTS strata.tables (
    name        text   PRIMARY KEY,
    incarnation bigint NOT NULL
);
-- The partitions the leaf hosts, and those it hosted before a rebalance moved them away (hosted =
-- false, kept so that an aggregator booting with the map from before the move cannot mark them
-- hosted again): every statement checks that the leaf hosts the partitions it was routed to, and
-- routes rows to them as the leaf does (Guard). modulus: what a row's hash is taken modulo to tell
-- whether the partition holds it, which SPLIT PARTITIONS doubles (PartitionMap).
CREATE TABLE IF NOT EXISTS strata.hosted (
    partition int  PRIMARY KEY,
    hosted    bool NOT NULL,
    modulus   int  NOT NULL
);
-- Written where a partition moves from once its writers are stopped, and replicated with the
-- partition: when the row arrives where it moves to, so has every change committed before it.
CREATE TABLE IF NOT EXISTS strata.moves (
    partition int    PRIMARY KEY,
    mark      bigint NOT NULL
);
-- Guard: raises rather than returns what it found, so that the statement sent after it in the
-- same round trip (fast.rs) runs only when it passed. SGC01: a table's incarnation differs, the
-- message names it; SGP01: the leaf no longer hosts a partition with the modulus given.
CREATE OR REPLACE FUNCTION strata.guard(
    names text[], incarnations bigint[], parts int[], moduli int[], locking bool
) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    found_hosted bigint;
BEGIN
    FOR i IN 1 .. coalesce(cardinality(names), 0) LOOP
        IF locking THEN
            PERFORM FROM strata.tables
                WHERE name = names[i] AND incarnation = incarnations[i] FOR KEY SHARE;
        ELSE
            PERFORM FROM strata.tables WHERE name = names[i] AND incarnation = incarnations[i];
        END IF;
        IF NOT FOUND THEN
            RAISE EXCEPTION USING ERRCODE = 'SGC01', MESSAGE = names[i];
        END IF;
    END LOOP;
    IF locking THEN
        SELECT count(*) INTO found_hosted FROM (
            SELECT FROM strata.hosted
            WHERE hosted AND (partition, modulus) IN (SELECT * FROM unnest(parts, moduli))
            FOR SHARE
        ) h;
    ELSE
        SELECT count(*) INTO found_hosted FROM strata.hosted
            WHERE hosted AND (partition, modulus) IN (SELECT * FROM unnest(parts, moduli));
    END IF;
    IF found_hosted <> coalesce(cardinality(parts), 0) THEN
        RAISE EXCEPTION USING ERRCODE = 'SGP01', MESSAGE = 'partition moved';
    END IF;
END
$$;
-- The columns of oid alias types (types.rs PgType::Reg): oids of strata's catalog, which the leaf's
-- own regclass would print and read as its relations' names. Domains so that a column's type names
-- its alias type when read back (ddl.rs read_definition).
DO $$ DECLARE kind text; BEGIN
    FOREACH kind IN ARRAY ARRAY['regclass', 'regtype', 'regproc', 'regnamespace', 'regrole',
                                'regconfig', 'regdictionary'] LOOP
        IF NOT EXISTS (SELECT FROM pg_type
                       WHERE typname = kind AND typnamespace = 'strata'::regnamespace) THEN
            EXECUTE format('CREATE DOMAIN strata.%I AS oid', kind);
        END IF;
    END LOOP;
END $$;
-- float8_accum's state of the rows (count, sum, sum of squared differences from the mean): a
-- partition's part of a stddev or variance of floats, which the aggregator merges as
-- float8_combine does (pushdown.rs, variance.rs).
CREATE OR REPLACE AGGREGATE strata.float8_state(float8) (
    SFUNC = float8_accum, STYPE = float8[], INITCOND = '{0,0,0}'
);
";

/// Runs first in the batch that creates a node's schema (a simple-query batch is one transaction,
/// so the lock is held until its end): aggregators booting at once would otherwise race in
/// `CREATE ... IF NOT EXISTS`, which Postgres does not guard against concurrent sessions, and one
/// of them fails on a duplicate catalog key. The two-key form stays clear of the aggregator locks
/// (txn.rs, one key) and of the flush locks (storage.rs, which never use a negative partition).
pub const SCHEMA_LOCK: &str = "SELECT pg_advisory_xact_lock(0, -1);";

const POOL_SIZE: usize = 16;
const POOL_WAIT: Duration = Duration::from_secs(30);

pub struct Leaf {
    /// As in STRATA_LEAVES or meta's strata_leaves, which is how meta's partition map names the
    /// leaf.
    pub dsn: String,
    /// How the other leaves reach its primary (STRATA_LEAF_PEERS), for a rebalance's
    /// replication; the standby's after a failover promoted it (D54).
    peer: RwLock<String>,
    pub pool: NodePool,
    /// For the transactions that export a statement's snapshots (txn.rs Snapshots), which stay
    /// open while its reads wait for connections from `pool`: from the same pool, statements
    /// holding every connection that way would wait for each other.
    pub snapshots: NodePool,
    /// The worker beside the leaf, which reads the segments of its partitions (STRATA_WORKERS,
    /// D50); without, the aggregator reads them.
    pub worker: Option<Worker>,
    /// For a leaf with a standby (D54): its pools hand out connections under it.
    pub lease: Option<Arc<Lease>>,
    /// DROP LEAF forgot it: it keeps its place in the list, which the map indexes, hosts nothing,
    /// and nothing that visits every leaf connects to it (Cluster::live_leaves).
    dropped: AtomicBool,
}

impl Leaf {
    /// `standby`: whether the leaf has one, which ha.rs fails over to.
    pub fn connect(dsn: &str, peer: &str, worker: Option<&str>, standby: bool) -> Result<Self> {
        let lease = standby.then(Arc::<Lease>::default);
        let pool = |dsn| {
            let pool = NodePool::connect("leaf", dsn)?;
            anyhow::Ok(match &lease {
                Some(lease) => pool.leased(lease.clone()),
                None => pool,
            })
        };
        Ok(Self {
            dsn: dsn.to_owned(),
            peer: RwLock::new(peer.to_owned()),
            pool: pool(dsn)?,
            snapshots: pool(dsn)?,
            worker: worker.map(Worker::connect).transpose()?,
            lease,
            dropped: AtomicBool::new(false),
        })
    }

    pub fn is_dropped(&self) -> bool {
        self.dropped.load(Ordering::Acquire)
    }

    pub fn set_dropped(&self, dropped: bool) {
        self.dropped.store(dropped, Ordering::Release);
    }

    /// host:port of `dsn`, as REMOVE LEAF and ADD LEAF name the leaf, whichever node is its
    /// primary.
    pub fn address(&self) -> String {
        self.dsn
            .parse()
            .map(|config| address(&config))
            .unwrap_or_default()
    }

    pub fn peer(&self) -> String {
        self.peer
            .read()
            .expect("the peer is never poisoned")
            .clone()
    }

    /// Sends the leaf's connections to `dsn`, reached by the other leaves at `peer`: the node a
    /// failover promoted.
    pub fn follow(&self, dsn: &str, peer: &str) -> Result<()> {
        if self.pool.dsn() != dsn {
            self.pool.retarget(dsn)?;
            self.snapshots.retarget(dsn)?;
        }
        *self.peer.write().expect("the peer is never poisoned") = peer.to_owned();
        Ok(())
    }
}

/// Where each partition is, and which partition a row's shard key routes to.
///
/// SPLIT PARTITIONS doubles the partitions one at a time (rebalance.rs): partition N splits into N
/// and N + base, keeping the rows whose hash modulo 2 * base is N. Rows of a partition thus only
/// ever move to the one split off it, on the same leaf, and the partitions split so far route
/// modulo 2 * base while the others still route modulo base. Once every partition has split, the
/// base is the new partition count.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionMap {
    /// Index into `leaves` for each partition id.
    leaves: Vec<usize>,
    /// The partition count the cluster began with, which meta keeps: the base is the largest
    /// count it doubles to that the map has.
    initial: usize,
    base: usize,
}

impl PartitionMap {
    pub fn new(leaves: Vec<usize>, initial: usize) -> Self {
        assert!(
            initial > 0 && leaves.len() >= initial,
            "a map has its initial partitions"
        );
        let mut base = initial;
        while leaves.len() >= 2 * base {
            base *= 2;
        }
        Self {
            leaves,
            initial,
            base,
        }
    }

    /// This map with `partition` on `leaf`; one past the last partition adds the partition.
    pub fn with(&self, partition: usize, leaf: usize) -> Self {
        let mut leaves = self.leaves.clone();
        match partition.cmp(&leaves.len()) {
            std::cmp::Ordering::Less => leaves[partition] = leaf,
            std::cmp::Ordering::Equal => leaves.push(leaf),
            std::cmp::Ordering::Greater => panic!("partition {partition} is not next"),
        }
        Self::new(leaves, self.initial)
    }

    pub fn initial(&self) -> usize {
        self.initial
    }

    pub fn base(&self) -> usize {
        self.base
    }

    /// The partition of a row whose shard key columns hold `key`, in key order.
    pub fn route(&self, key: &[ShardValue<'_>]) -> usize {
        let hash = shard_hash(key);
        let base = self.base as u64;
        let low = (hash % base) as usize;
        if low < self.leaves.len() - self.base && (hash / base) % 2 == 1 {
            low + self.base
        } else {
            low
        }
    }

    /// What `route` takes hashes modulo to find `partition`, which the leaf hosting it keeps too
    /// (Guard). A partition beyond the map is one split off since, so already split.
    pub fn modulus(&self, partition: usize) -> usize {
        if partition < self.leaves.len() - self.base || partition >= self.base {
            2 * self.base
        } else {
            self.base
        }
    }

    /// Groups partitions by hosting leaf, so writers can use one transaction per leaf.
    pub fn group_by_leaf(
        &self,
        partitions: impl IntoIterator<Item = usize>,
    ) -> Vec<(usize, Vec<usize>)> {
        let mut groups: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
        for p in partitions {
            groups.entry(self.leaves[p]).or_default().push(p);
        }
        groups.into_iter().collect()
    }
}

impl std::ops::Deref for PartitionMap {
    type Target = [usize];

    fn deref(&self) -> &[usize] {
        &self.leaves
    }
}

pub struct Cluster {
    /// Indexed by the partition map. Append-only: ADD LEAF adds a leaf while statements hold
    /// indexes and references into it (D53), and a leaf stays known after REMOVE LEAF.
    pub leaves: boxcar::Vec<Leaf>,
    /// Replaced when a rebalance moves a partition or SPLIT PARTITIONS splits one.
    map: RwLock<Arc<PartitionMap>>,
    /// Set when a Guard finds a table changed: the next statement reloads the catalog.
    pub catalog_stale: AtomicBool,
    /// Set when a Guard finds a partition moved away: the next statement reloads the map.
    map_stale: AtomicBool,
    /// Reads a partition in place of a worker that cannot be reached (D55); set at startup,
    /// before the aggregator takes a statement.
    local: OnceLock<Local>,
}

impl Cluster {
    pub fn new(leaves: Vec<Leaf>, map: PartitionMap) -> Self {
        Self {
            leaves: leaves.into_iter().collect(),
            map: RwLock::new(Arc::new(map)),
            catalog_stale: AtomicBool::new(false),
            map_stale: AtomicBool::new(false),
            local: OnceLock::new(),
        }
    }

    pub fn set_local(&self, local: Local) {
        assert!(self.local.set(local).is_ok(), "set once, at startup");
    }

    pub fn local(&self) -> &Local {
        self.local.get().expect("set at startup")
    }

    /// The partition map as it is now. A statement routes with one, and its Guard checks that
    /// one: see `guard`.
    pub fn map(&self) -> Arc<PartitionMap> {
        self.map.read().expect("the map is never poisoned").clone()
    }

    pub fn set_map(&self, map: PartitionMap) {
        *self.map.write().expect("the map is never poisoned") = Arc::new(map);
    }

    pub fn leaf_of(&self, partition: usize) -> usize {
        self.map()[partition]
    }

    /// Whether a Guard found a partition moved since the last call.
    pub fn take_map_stale(&self) -> bool {
        self.map_stale.swap(false, Ordering::AcqRel)
    }

    /// Checks `def` on the leaves a statement uses (D16), and that they route as `map`, which the
    /// statement's partitions came from. A newer map than that would let through a statement
    /// that routed a key to a partition before it split, while the leaf has moved the key's rows
    /// to the one split off it.
    pub fn guard<'a>(&'a self, def: &'a TableDef, map: &'a PartitionMap) -> Guard<'a> {
        Guard {
            cluster: self,
            tables: vec![(&def.name, def.incarnation)],
            views: Vec::new(),
            map,
        }
    }

    /// The error of a statement planned with a definition `table` no longer has; the next
    /// statement reloads the catalog.
    pub fn catalog_changed(&self, table: &str) -> anyhow::Error {
        self.catalog_stale.store(true, Ordering::Release);
        CatalogChanged::new(table).into()
    }

    /// Whether a Guard found the catalog stale since the last call.
    pub fn take_catalog_stale(&self) -> bool {
        self.catalog_stale.swap(false, Ordering::AcqRel)
    }

    /// Every leaf known so far, in the order the partition map indexes them.
    pub fn all_leaves(&self) -> impl Iterator<Item = &Leaf> {
        self.leaves.iter().map(|(_, leaf)| leaf)
    }

    /// The leaves DROP LEAF has not dropped, for what visits every leaf: a dropped leaf's host
    /// may be gone.
    pub fn live_leaves(&self) -> impl Iterator<Item = &Leaf> {
        self.all_leaves().filter(|l| !l.is_dropped())
    }

    /// Whether the leaves have workers; all or none do (main.rs, State::sync_leaves).
    pub fn has_workers(&self) -> bool {
        self.all_leaves().any(|l| l.worker.is_some())
    }

    pub fn partition_count(&self) -> usize {
        self.map().len()
    }

    pub fn pool_of(&self, partition: usize) -> &NodePool {
        &self.leaves[self.leaf_of(partition)].pool
    }

    /// Groups partitions by hosting leaf, so writers can use one transaction per leaf.
    pub fn group_by_leaf(
        &self,
        partitions: impl IntoIterator<Item = usize>,
    ) -> Vec<(usize, Vec<usize>)> {
        self.map().group_by_leaf(partitions)
    }

    /// Creates the leaves' strata schema, also on a leaf that hosts nothing yet, and the
    /// partition schemas. A partition the map gives a leaf is marked hosted there unless the leaf
    /// has a row for it already: one that says it moved away is newer than this map.
    pub async fn ensure_leaf_schemas(&self) -> Result<()> {
        let map = self.map();
        for (leaf, node) in &self.leaves {
            if node.is_dropped() {
                continue;
            }
            let hosted: Vec<usize> = (0..map.len()).filter(|&p| map[p] == leaf).collect();
            ensure_leaf_schema(node, &map, &hosted).await?;
        }
        Ok(())
    }
}

/// Creates `node`'s strata schema and marks `hosted` hosted there, unless the leaf has a row for
/// them already. Also for a leaf ADD LEAF adds, which hosts nothing yet.
pub async fn ensure_leaf_schema(node: &Leaf, map: &PartitionMap, hosted: &[usize]) -> Result<()> {
    let mut sql = format!("{SCHEMA_LOCK}{LEAF_SCHEMA}");
    // On every leaf: any of them may be where a rebalance moves a partition to.
    for p in 0..map.len() {
        sql.push_str(&format!("CREATE TABLE IF NOT EXISTS {} ();", writers(p)));
    }
    for &p in hosted {
        sql.push_str(&format!(
            "CREATE SCHEMA IF NOT EXISTS {}; \
             INSERT INTO strata.hosted VALUES ({p}, true, {}) ON CONFLICT DO NOTHING;",
            schema_name(p),
            map.modulus(p)
        ));
    }
    // pgvector for vector columns (D47), where the leaf has it: without, CREATE TABLE refuses the
    // type. In pg_catalog, as plpgsql is: partition DDL runs with the partition's schema as its
    // search path, and format_type names the type unqualified.
    sql.push_str(
        "DO $$ BEGIN \
         IF EXISTS (SELECT FROM pg_available_extensions WHERE name = 'vector') THEN \
         CREATE EXTENSION IF NOT EXISTS vector SCHEMA pg_catalog; END IF; END $$;",
    );
    let client = node.pool.get().await?;
    client.batch_execute(&sql).await?;
    // SingleStore keeps rowstore tables in memory; a leaf keeps them in shared buffers, and
    // pg_prewarm's autoprewarm reads back after a restart what they held before it. Without it
    // the first statements after a restart read the rowstore from disk.
    let preloaded = client
        .query_one("SELECT current_setting('shared_preload_libraries')", &[])
        .await?
        .get::<_, String>(0);
    if !preloaded.split(',').any(|l| l.trim() == "pg_prewarm") {
        warn!(
            leaf = &*node.pool.name(),
            shared_preload_libraries = preloaded,
            "pg_prewarm is not preloaded: the leaf's rowstore is read from disk after it restarts"
        );
    }
    Ok(())
}

/// The table definition a statement was planned with, checked in the transaction the statement
/// runs in on each leaf. Each aggregator caches the catalog, and another one may have dropped the
/// table since, or dropped it and created one of the same name with another shard key or storage:
/// writing by the old shard key would put rows where reads never look, and reading a table that
/// became columnstore as rowstore would miss its segments (D16).
pub struct Guard<'a> {
    cluster: &'a Cluster,
    /// Each table's name and incarnation: one, or a sharded table and the reference tables a
    /// pushed-down join reads with it (join.rs).
    tables: Vec<(&'a str, i64)>,
    /// The views the tables are read through (D63): checked as the tables are, but with no
    /// relation in the partition schemas to lock.
    views: Vec<(&'a str, i64)>,
    /// The map the statement routed with.
    map: &'a PartitionMap,
}

impl<'a> Guard<'a> {
    /// Checks `defs` too.
    pub fn and(mut self, defs: &'a [Arc<TableDef>]) -> Self {
        self.tables
            .extend(defs.iter().map(|d| (d.name.as_str(), d.incarnation)));
        self
    }

    /// Checks the views a statement reads its tables through as well (D63): one dropped or
    /// replaced through another aggregator has a new incarnation, or none, on the leaves.
    pub fn and_views(mut self, views: &'a [(String, i64)]) -> Self {
        self.views
            .extend(views.iter().map(|(name, i)| (name.as_str(), *i)));
        self
    }

    pub fn incarnations(&self) -> impl Iterator<Item = i64> + '_ {
        self.tables
            .iter()
            .chain(&self.views)
            .map(|&(_, incarnation)| incarnation)
    }

    /// The statements that check the leaf's incarnation of each table and that the leaf hosts
    /// `partitions` with the modulus the map routes them by, through `strata.guard`, which raises
    /// on a mismatch (`failed`). `lock` keeps those rows until the transaction ends: a DROP TABLE
    /// through another aggregator deletes the incarnation's row before it drops the tables, and a
    /// rebalance marks a partition moved away before it hands it over, so each waits for this
    /// writer to finish; in a transaction block whose snapshot is older than the change the lock
    /// fails with 40001. A read-only snapshot cannot lock; it reads the rows as of its snapshot.
    ///
    /// A writer first locks its partitions' `writers` tables, which a rebalance locks to stop the
    /// writers of the partition it switches over (rebalance.rs). LOCK takes no snapshot: a writer
    /// let through once the switch commits reads the partition moved away.
    ///
    /// A reader first locks the tables it reads in the partitions, as its query would, so that a
    /// DROP TABLE waits for it from the start of its transaction (D16): taken only by the query,
    /// the lock came after the snapshot, and a DROP committed in between left the query a table
    /// that no longer exists. A table already dropped fails the LOCK (`failed`).
    pub fn sql(&self, lock: bool, partitions: &[usize]) -> String {
        let locks = match (lock, partitions) {
            (_, []) => String::new(),
            (true, _) => {
                let tables: Vec<String> = partitions.iter().map(|&p| writers(p)).collect();
                format!("LOCK TABLE {} IN ROW SHARE MODE; ", tables.join(", "))
            }
            (false, _) => {
                let tables: Vec<String> = partitions
                    .iter()
                    .flat_map(|&p| self.tables.iter().map(move |(t, _)| qualified(p, t)))
                    .collect();
                format!("LOCK TABLE {} IN ACCESS SHARE MODE; ", tables.join(", "))
            }
        };
        let list = |items: Vec<String>, ty: &str| format!("ARRAY[{}]::{ty}[]", items.join(", "));
        let checked = || self.tables.iter().chain(&self.views);
        let names = checked()
            .map(|(table, _)| format!("'{}'", table.replace('\'', "''")))
            .collect();
        let incarnations = checked().map(|(_, i)| i.to_string()).collect();
        let parts = partitions.iter().map(usize::to_string).collect();
        let moduli = partitions
            .iter()
            .map(|&p| self.map.modulus(p).to_string())
            .collect();
        format!(
            "{locks}SELECT strata.guard({}, {}, {}, {}, {lock})",
            list(names, "text"),
            list(incarnations, "bigint"),
            list(parts, "int"),
            list(moduli, "int"),
        )
    }

    /// The error of a statement whose `sql` failed: the catalog or the map is reloaded before the
    /// next statement when the guard found the table changed or the partition moved. So when a
    /// reader's LOCK failed because a table it locks was dropped meanwhile, or because the
    /// partition's schema is gone: a rebalance moved the partition away and dropped the copy it
    /// left, and the statement routed with the map from before.
    pub fn failed(&self, e: anyhow::Error) -> anyhow::Error {
        let db = e
            .chain()
            .filter_map(|c| c.downcast_ref::<tokio_postgres::Error>())
            .find_map(|e| e.as_db_error());
        match db.and_then(|db| self.verdict(db.code().code(), db.message())) {
            Some(verdict) => verdict,
            None => e,
        }
    }

    /// What a guard error with SQLSTATE `code` and `message` means; `None`: none of its own.
    fn verdict(&self, code: &str, message: &str) -> Option<anyhow::Error> {
        if code == "SGP01" || code == SqlState::INVALID_SCHEMA_NAME.code() {
            self.cluster.map_stale.store(true, Ordering::Release);
            return Some(PartitionMoved.into());
        }
        if code == "SGC01" {
            return Some(self.cluster.catalog_changed(message));
        }
        match self.tables.first() {
            Some((table, _)) if code == SqlState::UNDEFINED_TABLE.code() => {
                Some(self.cluster.catalog_changed(table))
            }
            _ => None,
        }
    }
}

/// A statement planned with a definition its table no longer has. Retrying it is safe: it failed
/// before writing anything, and the retry is planned with the reloaded catalog.
#[derive(Debug)]
pub struct CatalogChanged {
    table: String,
}

impl CatalogChanged {
    pub fn new(table: &str) -> Self {
        Self {
            table: table.to_owned(),
        }
    }
}

impl std::fmt::Display for CatalogChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "table {} was dropped, recreated or altered through another aggregator; retry the \
             statement",
            self.table
        )
    }
}

impl std::error::Error for CatalogChanged {}

/// A statement routed with a map from before a rebalance moved one of its partitions, or before
/// SPLIT PARTITIONS split one. Like CatalogChanged, it failed before writing anything, and its
/// retry is routed with the reloaded map.
#[derive(Debug)]
pub struct PartitionMoved;

impl std::fmt::Display for PartitionMoved {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "a partition the statement uses moved to another leaf or was split; retry the \
             statement"
        )
    }
}

impl std::error::Error for PartitionMoved {}

/// Connections to one Postgres instance, a leaf or meta. Errors about the connection name the
/// instance: when a node is down, which one is the first thing to know.
#[derive(Clone)]
pub struct NodePool {
    role: Arc<str>,
    /// Replaced when a failover promotes a leaf's standby in its place (ha.rs, D54); clones share
    /// it, the Tx of a statement included.
    target: Arc<RwLock<Arc<Target>>>,
    /// For a leaf with a standby: connections are handed out only while meta has lately confirmed
    /// the target is the leaf's primary (ha.rs); for meta with one, while a majority of the leaves
    /// has (meta_ha.rs).
    lease: Option<Arc<Lease>>,
}

struct Target {
    dsn: String,
    name: Arc<str>,
    pool: Pool,
    /// Where cancel requests go: the DSN's host, when it names one TCP host.
    server: Option<(Arc<str>, u16)>,
    /// The pool's, for connections outside it.
    config: tokio_postgres::Config,
}

/// Until when a leaf's pool may hand out connections; none while a failover is under way, or
/// before meta first confirmed its primary.
#[derive(Default)]
pub struct Lease(std::sync::Mutex<Option<Instant>>);

impl Lease {
    pub fn set(&self, until: Option<Instant>) {
        *self.0.lock().expect("a lease is never poisoned") = until;
    }

    fn valid(&self) -> bool {
        self.0
            .lock()
            .expect("a lease is never poisoned")
            .is_some_and(|until| Instant::now() < until)
    }
}

impl NodePool {
    /// `role` and the DSN's address name the node in errors; the DSN itself may hold a password.
    pub fn connect(role: &str, dsn: &str) -> Result<Self> {
        Ok(Self {
            role: role.into(),
            target: Arc::new(RwLock::new(Arc::new(Target::connect(role, dsn)?))),
            lease: None,
        })
    }

    /// This pool, handing out connections only under `lease`.
    pub fn leased(mut self, lease: Arc<Lease>) -> Self {
        self.lease = Some(lease);
        self
    }

    fn target(&self) -> Arc<Target> {
        self.target
            .read()
            .expect("the target is never poisoned")
            .clone()
    }

    /// The DSN of the node connections go to now.
    pub fn dsn(&self) -> String {
        self.target().dsn.clone()
    }

    /// Sends new connections to `dsn`, the standby promoted in the node's place. The old pool is
    /// closed: its idle connections go now, those in use as they come back.
    pub fn retarget(&self, dsn: &str) -> Result<()> {
        let target = Arc::new(Target::connect(&self.role, dsn)?);
        let old = std::mem::replace(
            &mut *self.target.write().expect("the target is never poisoned"),
            target,
        );
        old.pool.close();
        Ok(())
    }
}

impl Target {
    fn connect(role: &str, dsn: &str) -> Result<Self> {
        let mut config: tokio_postgres::Config = dsn
            .parse()
            .with_context(|| format!("invalid DSN `{dsn}`"))?;
        // Server settings of every session. TimeZone: DataFusion unparses timestamptz literals as
        // `CAST('…+00:00' AS TIMESTAMP)`, which Postgres reads in the session's TimeZone;
        // DataFusion means UTC, so the server default must not matter. tcp_keepalives_*: the
        // server notices an aggregator that is gone (its host died, or it was cut off) within
        // seconds instead of its two-hour default, and ends the session, releasing its locks: rows
        // of an open transaction, and the aggregator lock (txn.rs) that says the aggregator is
        // alive. Not tcp_user_timeout: Linux applies it to a zero receive window as well, so the
        // server would cut off a scan whose client reads slowly (T6).
        let server = "-c TimeZone=UTC -c tcp_keepalives_idle=5 -c tcp_keepalives_interval=2 \
                      -c tcp_keepalives_count=3";
        let options = match config.get_options() {
            Some(options) => format!("{options} {server}"),
            None => server.to_owned(),
        };
        config.options(&options);
        // A node that stops answering (a partition, a host that is gone) must fail statements
        // in bounded time. Left to TCP, a connect waits out SYN retries (minutes per address),
        // and a statement on an open connection waits for retransmissions to give up (about 15
        // minutes) or, while it waits for a result, forever. Keepalives are answered by the
        // peer's kernel, so a long query on a live node is not cut off.
        config
            .connect_timeout(Duration::from_secs(5))
            .tcp_user_timeout(Duration::from_secs(10))
            .keepalives_idle(Duration::from_secs(5))
            .keepalives_interval(Duration::from_secs(2))
            .keepalives_retries(3);
        let name = format!("{role} {}", address(&config)).into();
        let server = match config.get_hosts() {
            [Host::Tcp(host)] => Some((
                host.as_str().into(),
                config.get_ports().first().copied().unwrap_or(5432),
            )),
            _ => None,
        };
        // A statement waits at most POOL_WAIT for a connection: clients that stop reading
        // mid-scan keep theirs, and the next statement must not wait for them forever (T6).
        let manager = Manager::from_connect(config.clone(), Noticed, ManagerConfig::default());
        let pool = Pool::builder(manager)
            .max_size(POOL_SIZE)
            .wait_timeout(Some(POOL_WAIT))
            .runtime(Runtime::Tokio1)
            .build()?;
        Ok(Self {
            dsn: dsn.to_owned(),
            name,
            pool,
            server,
            config,
        })
    }
}

/// The NOTICEs and WARNINGs a pooled connection's server sent, by the connection's backend key:
/// tokio-postgres's Connection only logs them, and its Client exposes nothing else that names the
/// connection. Whoever holds the connection takes them (`take_notices`).
type Raised = Arc<std::sync::Mutex<Vec<DbError>>>;

static RAISED: LazyLock<std::sync::Mutex<HashMap<[u8; 8], Raised>>> =
    LazyLock::new(Default::default);

/// Connects as deadpool does, keeping what the server raises (RAISED) while the connection lives.
struct Noticed;

impl Connect for Noticed {
    fn connect(
        &self,
        config: &tokio_postgres::Config,
    ) -> BoxFuture<'_, Result<(Client, JoinHandle<()>), tokio_postgres::Error>> {
        let config = config.clone();
        Box::pin(async move {
            let (client, mut connection) = config.connect(NoTls).await?;
            let key = backend_key(&client).await;
            let raised = Raised::default();
            RAISED
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(key, raised.clone());
            // Dropped when the connection ends or deadpool aborts its task.
            struct Registered([u8; 8]);
            impl Drop for Registered {
                fn drop(&mut self) {
                    RAISED
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&self.0);
                }
            }
            let task = tokio::spawn(async move {
                let _registered = Registered(key);
                // A notice is kept before the messages after it reach the client: a statement
                // whose response has come finds its notices here.
                let ended = std::future::poll_fn(|cx| {
                    loop {
                        match std::task::ready!(connection.poll_message(cx)) {
                            Some(Ok(AsyncMessage::Notice(notice))) => raised
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .push(notice),
                            Some(Ok(_)) => {}
                            Some(Err(e)) => return std::task::Poll::Ready(Err(e)),
                            None => return std::task::Poll::Ready(Ok(())),
                        }
                    }
                })
                .await;
                if let Err(e) = ended {
                    warn!(error = %e, "connection error");
                }
            });
            Ok((client, task))
        })
    }
}

/// The connection's process id and secret key, as its cancel request carries them.
async fn backend_key(client: &Client) -> [u8; 8] {
    let (mut ours, theirs) = tokio::io::duplex(64);
    let mut request = Vec::new();
    let sent = client.cancel_token().cancel_query_raw(theirs, NoTls).await;
    let read = ours.read_to_end(&mut request).await;
    debug_assert!(sent.is_ok() && read.is_ok() && request.len() == 16);
    request
        .get(8..16)
        .and_then(|key| key.try_into().ok())
        .unwrap_or_default()
}

/// What the server of `client`, a pooled connection, raised since it was last taken.
pub async fn take_notices(client: &Client) -> Vec<DbError> {
    let key = backend_key(client).await;
    let raised = RAISED
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&key)
        .cloned();
    raised.map_or_else(Vec::new, |raised| {
        std::mem::take(&mut *raised.lock().unwrap_or_else(|e| e.into_inner()))
    })
}

impl NodePool {
    /// A connection of its own, named `application_name` in pg_stat_activity. The caller drives
    /// its Connection, through which LISTEN's notifications come (sessions.rs).
    pub async fn connect_named(
        &self,
        application_name: &str,
    ) -> Result<(Client, Connection<Socket, NoTlsStream>)> {
        let mut config = self.target().config.clone();
        config.application_name(application_name);
        config
            .connect(NoTls)
            .await
            .map_err(|e| self.blame(e.into()))
    }

    /// Cancels what the connection of `token` runs, and returns once the server has signalled its
    /// backend: Postgres does that before it closes the cancel connection. tokio-postgres's
    /// `cancel_query` returns as soon as the request is written, when the signal may still be on
    /// its way to hit whatever the connection runs next (scan.rs).
    pub async fn cancel(&self, token: &CancelToken) -> Result<()> {
        let target = self.target();
        let (host, port) = target
            .server
            .as_ref()
            .context("cancel requests need a DSN with one TCP host")?;
        let mut stream = TcpStream::connect((&**host, *port)).await?;
        token.cancel_query_raw(&mut stream, NoTls).await?;
        stream.read_to_end(&mut Vec::new()).await?;
        Ok(())
    }

    pub fn name(&self) -> Arc<str> {
        self.target().name.clone()
    }

    /// host:port, as REMOVE LEAF names a leaf.
    pub fn address(&self) -> String {
        address(&self.target().config)
    }

    pub async fn get(&self) -> Result<Object> {
        let target = self.target();
        if let Some(lease) = &self.lease
            && !lease.valid()
        {
            let arbiter = if &*self.role == "meta" {
                "a majority of the leaves has not confirmed lately which node is meta's primary"
            } else {
                "meta has not confirmed lately which node is the leaf's primary"
            };
            return Err(anyhow::Error::new(Refusal::new(
                "08006",
                format!("{}: {arbiter}; a failover may be under way", target.name),
            )));
        }
        let client = target.pool.get().await.map_err(|e| {
            // deadpool's message only repeats what its source says.
            let e = match e {
                PoolError::Backend(e) => anyhow::Error::new(e),
                PoolError::Timeout(TimeoutType::Wait) => anyhow!(
                    "no free connection within {}s: all {POOL_SIZE} are in use",
                    POOL_WAIT.as_secs()
                ),
                e => anyhow::Error::new(e),
            };
            e.context(target.name.to_string())
        })?;
        // What its last holder's statements raised is no one's now.
        take_notices(&client).await;
        Ok(client)
    }

    /// Names this node in `e` when the error is about the connection (refused, closed, timed
    /// out, the server shutting down). An error Postgres raised for the statement is about the
    /// data and keeps its message as it is.
    pub fn blame(&self, e: anyhow::Error) -> anyhow::Error {
        let about_connection = e
            .chain()
            .filter_map(|c| c.downcast_ref::<tokio_postgres::Error>())
            .any(|pg| {
                pg.as_db_error()
                    .is_none_or(|db| db.parsed_severity() != Some(Severity::Error))
            });
        let name = self.name();
        let named = e.chain().any(|c| c.to_string() == *name);
        if about_connection && !named {
            e.context(name.to_string())
        } else {
            e
        }
    }
}

pub(crate) fn address(config: &tokio_postgres::Config) -> String {
    let port = config.get_ports().first().copied().unwrap_or(5432);
    config
        .get_hosts()
        .iter()
        .map(|host| match host {
            Host::Tcp(host) => format!("{host}:{port}"),
            #[cfg(unix)]
            Host::Unix(dir) => dir.display().to_string(),
        })
        .collect::<Vec<_>>()
        .join(",")
}

pub fn schema_name(partition: usize) -> String {
    format!("p{partition}")
}

/// An empty table on every leaf, locked by the partition's writers and, to stop them, by a
/// rebalance switching the partition over: table locks are granted in the order asked for.
pub fn writers(partition: usize) -> String {
    format!("strata.partition_{partition}")
}

pub fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub fn qualified(partition: usize, table: &str) -> String {
    format!(
        "{}.{}",
        quote_ident(&schema_name(partition)),
        quote_ident(table)
    )
}

/// A shard key value normalized so equal SQL values hash equally regardless of integer width:
/// dates are days and timestamps microseconds since 1970, as Arrow and the literals hold them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ShardValue<'a> {
    Int(i64),
    Text(&'a str),
}

/// The hash of shard key `key`, in key order, which PartitionMap::route routes by: FNV-1a of the
/// values, then MurmurHash3's fmix64, without which the hash modulo 2^k read only the low k bits
/// of each byte ('a' and 'A' in one partition of 8 or 16).
fn shard_hash(key: &[ShardValue<'_>]) -> u64 {
    fmix64(key.iter().fold(FNV_OFFSET, |hash, value| match value {
        ShardValue::Int(v) => fnv1a(hash, &v.to_le_bytes()),
        // The length keeps ('ab', 'c') and ('a', 'bc') apart.
        ShardValue::Text(s) => fnv1a(fnv1a(hash, &(s.len() as u64).to_le_bytes()), s.as_bytes()),
    }))
}

fn fmix64(mut k: u64) -> u64 {
    k ^= k >> 33;
    k = k.wrapping_mul(0xff51_afd7_ed55_8ccd);
    k ^= k >> 33;
    k = k.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    k ^ (k >> 33)
}

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;

fn fnv1a(hash: u64, bytes: &[u8]) -> u64 {
    bytes.iter().fold(hash, |hash, &b| {
        (hash ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    // D16: a leaf without the table's row, or with another incarnation, means another aggregator
    // dropped the table, and the statement must fail before it touches the leaf's relations; the
    // flag makes the next statement plan with the reloaded catalog.
    #[test]
    fn a_missing_incarnation_fails_the_statement_and_marks_the_catalog_stale() {
        let cluster = Cluster::new(Vec::new(), PartitionMap::new(vec![0; 2], 2));
        let def = TableDef {
            name: "t".to_owned(),
            shard_key: Vec::new(),
            keyless: false,
            columns: Vec::new(),
            columnstore: false,
            sort_key: Vec::new(),
            incarnation: 7,
            created: 7,
        };
        let map = cluster.map();
        let guard = cluster.guard(&def, &map);
        let e = guard.verdict("SGC01", "t").unwrap();
        assert!(e.is::<CatalogChanged>());
        assert!(cluster.take_catalog_stale());
        assert!(!cluster.take_catalog_stale());
        assert!(!cluster.take_map_stale());
    }

    // A rebalance moved a partition the statement was routed to: the leaf's copy is no longer
    // written, so the statement must fail before it touches it, and the next statement must route
    // with the map meta holds now.
    #[test]
    fn a_partition_the_leaf_no_longer_hosts_fails_the_statement_and_marks_the_map_stale() {
        let cluster = Cluster::new(Vec::new(), PartitionMap::new(vec![0; 2], 2));
        let def = TableDef {
            name: "t".to_owned(),
            shard_key: Vec::new(),
            keyless: false,
            columns: Vec::new(),
            columnstore: false,
            sort_key: Vec::new(),
            incarnation: 7,
            created: 7,
        };
        let map = cluster.map();
        let guard = cluster.guard(&def, &map);
        // A statement's own errors are its own.
        assert!(guard.verdict("23505", "duplicate key").is_none());
        assert!(!cluster.take_map_stale());
        let e = guard.verdict("SGP01", "partition moved").unwrap();
        assert!(e.is::<PartitionMoved>());
        assert!(cluster.take_map_stale());
        assert!(!cluster.take_catalog_stale());
    }

    // A join pushed to the leaves reads the reference tables' copies there too: one recreated
    // through another aggregator must fail the statement as its sharded table would.
    #[test]
    fn a_pushed_down_join_checks_every_table_it_reads() {
        let cluster = Cluster::new(Vec::new(), PartitionMap::new(vec![0; 2], 2));
        let def = |name: &str, incarnation| TableDef {
            name: name.to_owned(),
            shard_key: Vec::new(),
            keyless: false,
            columns: Vec::new(),
            columnstore: false,
            sort_key: Vec::new(),
            incarnation,
            created: incarnation,
        };
        let (fact, dims) = (def("fact", 7), [Arc::new(def("dim", 9))]);
        let map = cluster.map();
        let guard = cluster.guard(&fact, &map).and(&dims);
        let sql = guard.sql(false, &[1]);
        assert!(
            sql.contains("ARRAY['fact', 'dim']::text[], ARRAY[7, 9]::bigint[]"),
            "{sql}"
        );
        let e = guard.verdict("SGC01", "dim").unwrap();
        assert!(
            e.to_string()
                .contains("table dim was dropped, recreated or altered"),
            "{e}"
        );
        assert!(cluster.take_catalog_stale());
    }

    // Placement is persisted: if the hash ever changes, existing rows become unreachable.
    // Pin it to the published FNV-1a 64 test vectors, and the finalizer to MurmurHash3's fmix64.
    #[test]
    fn hash_matches_fnv1a_reference_vectors() {
        assert_eq!(fmix64(0), 0);
        assert_eq!(fmix64(1), 0xb456_bcfc_34c2_cb2c);
        assert_eq!(
            shard_hash(&[ShardValue::Text("foobar")]),
            fmix64(fnv1a(fnv1a(FNV_OFFSET, &6_u64.to_le_bytes()), b"foobar"))
        );
        assert_eq!(fnv1a(FNV_OFFSET, b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a(FNV_OFFSET, b"a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(fnv1a(FNV_OFFSET, b"foobar"), 0x8594_4171_f739_67e8);
        // Hashing continues across the columns of a key.
        assert_eq!(
            fnv1a(fnv1a(FNV_OFFSET, b"foo"), b"bar"),
            fnv1a(FNV_OFFSET, b"foobar")
        );
    }

    // FNV-1a modulo 2^k reads the low k bits of each byte alone: keys of the bytes '0', '8', 'H',
    // 'P', 'X', 'h', 'p' and 'x' (all 0 modulo 8) were all in one partition of 8, a key and its
    // upper case always in one partition of 8 or 16. The finalizer spreads them as any keys.
    #[test]
    fn text_keys_of_few_low_bits_spread_over_the_partitions() {
        let map = PartitionMap::new(vec![0; 8], 8);
        let chars = "08HPXhpx".chars().collect::<Vec<_>>();
        let mut counts = [0_usize; 8];
        for a in &chars {
            for b in &chars {
                for c in &chars {
                    counts[map.route(&[ShardValue::Text(&format!("{a}{b}{c}"))])] += 1;
                }
            }
        }
        assert!(counts.iter().all(|&n| (32..=96).contains(&n)), "{counts:?}");
        let words = (b'a'..=b'z')
            .flat_map(|a| (b'a'..=b'z').map(move |b| String::from_utf8(vec![a, b]).unwrap()))
            .collect::<Vec<_>>();
        let together = (words.iter())
            .filter(|w| {
                map.route(&[ShardValue::Text(w)])
                    == map.route(&[ShardValue::Text(&w.to_uppercase())])
            })
            .count();
        assert!(together < words.len() / 4, "{together} of {}", words.len());
    }

    #[test]
    fn placement_is_deterministic_and_in_range() {
        let map = PartitionMap::new(vec![0; 8], 8);
        for v in [-1_i64, 0, 1, 42, i64::MAX] {
            let p = map.route(&[ShardValue::Int(v)]);
            assert!(p < 8);
            assert_eq!(p, map.route(&[ShardValue::Int(v)]));
        }
    }

    // SPLIT PARTITIONS moves rows only from a partition to the one split off it, on the same
    // leaf, and only as it splits that partition: a key routes where it did until its partition
    // splits, then to one of the two halves for good, and once all have split the count is
    // simply twice as large. Otherwise a split would strand rows in partitions it never touched.
    #[test]
    fn splitting_moves_keys_only_into_the_half_split_off() {
        let at = |len: usize| PartitionMap::new(vec![0; len], 3);
        let keys: Vec<i64> = (0..2000).collect();
        for &k in &keys {
            let key = [ShardValue::Int(k)];
            let before = at(3).route(&key);
            let after = at(6).route(&key);
            assert!(
                after == before || after == before + 3,
                "{k}: {before} -> {after}"
            );
            for split in 0..=3 {
                let p = at(3 + split).route(&key);
                assert_eq!(
                    p,
                    if before < split { after } else { before },
                    "{k} at {split}"
                );
            }
            // The next doubling goes on from the doubled count.
            let again = at(12).route(&key);
            assert!(again == after || again == after + 6);
            assert_eq!(at(6 + 2).route(&key), if after < 2 { again } else { after });
        }
        // Both halves get keys.
        let split: BTreeSet<usize> = keys
            .iter()
            .map(|&k| at(6).route(&[ShardValue::Int(k)]))
            .collect();
        assert_eq!(split.len(), 6);
    }

    // The guard checks each partition with the modulus the statement routed it by: a statement
    // that routed with the map from before partition 1 split must not pass on a leaf that split
    // it, where some of the keys it sent there now belong to partition 4.
    #[test]
    fn the_guard_checks_the_modulus_the_statement_routed_by() {
        let cluster = Cluster::new(Vec::new(), PartitionMap::new(vec![0; 2], 2));
        let def = TableDef {
            name: "t".to_owned(),
            shard_key: Vec::new(),
            keyless: false,
            columns: Vec::new(),
            columnstore: false,
            sort_key: Vec::new(),
            incarnation: 7,
            created: 7,
        };
        let before = PartitionMap::new(vec![0; 3], 3);
        let after = before.with(3, 0).with(4, 0);
        assert_eq!(
            (after.base(), after.modulus(1), after.modulus(2)),
            (3, 6, 3)
        );
        let sql = |map: &PartitionMap| cluster.guard(&def, map).sql(true, &[1, 2]);
        assert!(
            sql(&before).contains("ARRAY[1, 2]::int[], ARRAY[3, 3]::int[], true"),
            "{}",
            sql(&before)
        );
        assert!(
            sql(&after).contains("ARRAY[1, 2]::int[], ARRAY[6, 3]::int[], true"),
            "{}",
            sql(&after)
        );
        // Once every partition split, all route by the doubled count.
        let doubled = after.with(5, 0);
        assert_eq!(
            (doubled.base(), doubled.modulus(1), doubled.modulus(5)),
            (6, 6, 6)
        );
    }

    // Without the length, ('ab', 'c') and ('a', 'bc') would hash the same bytes, and so would
    // any key whose text values only split differently.
    #[test]
    fn text_values_of_a_key_do_not_run_together() {
        let hash = shard_hash;
        let split = |a, b| hash(&[ShardValue::Text(a), ShardValue::Text(b)]);
        assert_ne!(split("ab", "c"), split("a", "bc"));
        assert_ne!(split("", "abc"), split("abc", ""));
        // Every column counts, in order.
        let pair = |a, b| hash(&[ShardValue::Int(a), ShardValue::Int(b)]);
        assert_ne!(pair(1, 2), pair(2, 1));
        assert_ne!(pair(1, 2), hash(&[ShardValue::Int(1)]));
    }
}
