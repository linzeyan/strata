//! Transactions on leaves and meta, client transaction blocks, and atomic commit across several
//! Postgres instances.
//!
//! A statement that writes to more than one Postgres instance (several leaves, or leaves plus
//! meta for DDL) commits with two-phase commit: every participant runs PREPARE TRANSACTION, the
//! decision is recorded in meta's `strata_decisions`, then every participant runs COMMIT
//! PREPARED, under a fence that reads spanning several leaves take their snapshots under too
//! (D25). The decision row is the commit point. A resolver in every aggregator finishes
//! transactions left in doubt (a participant or meta gone mid-commit, an aggregator that died):
//! its own once their commit has returned, and those of aggregators that are gone.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail, ensure};
use deadpool_postgres::{ClientWrapper, Object};
use futures::future::{join_all, try_join_all};
use tokio::sync::OnceCell;
use tokio_postgres::error::SqlState;
use tokio_postgres::{CancelToken, Client, SimpleQueryMessage};
use tracing::{info, warn};

use crate::State;
use crate::cluster::{Cluster, Guard, NodePool, PartitionMap, PartitionMoved, quote_ident};
use crate::deadlock::Tag;
use crate::server::Refusal;

const GID_PREFIX: &str = "strata_";
/// A commit that has not recorded its decision this long after it began rolls back instead, and
/// the decision INSERT may run this long on meta: an abort record (ABORT_RETENTION) always
/// outlives a late decision of its gid.
const DECISION_DEADLINE: Duration = Duration::from_secs(60);
const DECISION_TIMEOUT: Duration = Duration::from_secs(30);
const ABORT_RETENTION: &str = "1 hour";
const RESOLVE_INTERVAL: Duration = Duration::from_secs(2);
/// Held on meta by the one aggregator whose resolver looks for every aggregator's transactions
/// each RESOLVE_INTERVAL. Two keys, apart from the aggregator locks (one key) and meta.rs's.
const RESOLVER_LOCK: &str = "SELECT pg_advisory_lock(0, -6)";

/// A transaction on one Postgres instance, begun and ended by hand: tokio-postgres's
/// `Transaction` can only end with COMMIT or ROLLBACK, and two-phase commit ends it with
/// PREPARE TRANSACTION.
pub struct Tx {
    client: Option<Object>,
    open: bool,
    node: NodePool,
    /// Held by a read in a block (`reading`).
    reading: tokio::sync::Mutex<()>,
}

impl Tx {
    pub async fn begin(node: &NodePool) -> Result<Self> {
        Self::start(node, "BEGIN", None).await
    }

    /// The turn of one of a block's reads of this transaction, which share its connection. The
    /// leaf runs them one at a time anyway; taking turns here ends the read that fails, error
    /// and all, before another read starts and gets the 25P02 that follows it. Without turns,
    /// that echo reached the client instead of the cause about one time in ten.
    pub async fn reading(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.reading.lock().await
    }

    /// A transaction of distributed transaction `tag` on a leaf, named after it so the deadlock
    /// detector can follow its lock waits from leaf to leaf (deadlock.rs).
    pub async fn begin_tagged(node: &NodePool, tag: Tag) -> Result<Self> {
        Self::start(node, &tagged("BEGIN", tag), None).await
    }

    /// A leaf transaction that writes to `partitions` of the table `guard` checks, holding its
    /// incarnation and the partitions until it ends; tagged like `begin_tagged` when it belongs to
    /// a distributed transaction.
    pub async fn begin_guarded(
        node: &NodePool,
        tag: Option<Tag>,
        guard: &Guard<'_>,
        partitions: &[usize],
    ) -> Result<Self> {
        let begin = match tag {
            Some(tag) => client_tagged("BEGIN", tag),
            None => "BEGIN".to_owned(),
        };
        Self::start(node, &begin, Some((guard, true, partitions))).await
    }

    /// A read-only transaction whose statements all see one snapshot, of `partitions` of the tables
    /// `guard` checks: `snapshot`, exported by another transaction (Snapshots), or else its own.
    /// Tagged with its statement's `tag`: it holds its tables until it ends, which a DROP TABLE
    /// waits for, and a statement reading on several leaves may wait for that DROP on another, a
    /// cycle only the detector sees (deadlock.rs).
    pub async fn begin_snapshot(
        node: &NodePool,
        snapshot: Option<&str>,
        guard: &Guard<'_>,
        partitions: &[usize],
        tag: Option<Tag>,
    ) -> Result<Self> {
        let begin = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY";
        let mut begin = match tag {
            Some(tag) => tagged(begin, tag),
            None => begin.to_owned(),
        };
        if let Some(snapshot) = snapshot {
            begin.push_str(&format!("; SET TRANSACTION SNAPSHOT '{snapshot}'"));
        }
        Self::start(node, &begin, Some((guard, false, partitions))).await
    }

    /// The guard's query goes with BEGIN, in the same round trip.
    async fn start(
        node: &NodePool,
        begin: &str,
        guard: Option<(&Guard<'_>, bool, &[usize])>,
    ) -> Result<Self> {
        // Open before BEGIN is sent: if this future is dropped mid-BEGIN (a scan cut short), the
        // drop must close the connection, not pool one that may be inside a transaction.
        let tx = Self {
            client: Some(node.get().await?),
            open: true,
            node: node.clone(),
            reading: Default::default(),
        };
        match guard {
            None => tx.run(begin).await?,
            Some((guard, lock, partitions)) => {
                tx.client()
                    .batch_execute(&format!("{begin}; {}", guard.sql(lock, partitions)))
                    .await
                    .map_err(|e| guard.failed(tx.node.blame(e.into())))?;
            }
        }
        Ok(tx)
    }

    /// A connection from `node` on which the caller sends BEGIN together with what follows it,
    /// in one round trip (fast.rs). Counted as inside a transaction from the start, as `start`
    /// does: dropped before `ended`, it closes the connection.
    pub async fn unbegun(node: &NodePool) -> Result<Self> {
        Ok(Self {
            reading: Default::default(),
            client: Some(node.get().await?),
            open: true,
            node: node.clone(),
        })
    }

    /// The caller's COMMIT or ROLLBACK went through: the connection is pooled again.
    pub fn ended(mut self) {
        self.open = false;
    }

    /// Runs transaction control on this connection; a failed connection names its node.
    async fn run(&self, sql: &str) -> Result<()> {
        self.client()
            .batch_execute(sql)
            .await
            .map_err(|e| self.node.blame(e.into()))
    }

    /// Locks `partitions` of the tables `guard` checks for reading, as `begin_snapshot` does, in a
    /// transaction already begun.
    pub async fn guard_read(&self, guard: &Guard<'_>, partitions: &[usize]) -> Result<()> {
        self.client()
            .batch_execute(&guard.sql(false, partitions))
            .await
            .map_err(|e| guard.failed(self.node.blame(e.into())))
    }

    pub async fn rollback(mut self) -> Result<()> {
        self.run("ROLLBACK").await?;
        self.open = false;
        Ok(())
    }

    pub fn client(&self) -> &Client {
        self.client
            .as_ref()
            .expect("a Tx keeps its client until dropped")
    }

    pub async fn commit(mut self) -> Result<()> {
        self.run("COMMIT").await?;
        self.open = false;
        Ok(())
    }

    async fn prepare(&mut self, gid: &str) -> Result<()> {
        self.run(&format!("PREPARE TRANSACTION '{gid}'")).await?;
        self.open = false;
        Ok(())
    }

    async fn finish_prepared(&self, gid: &str, commit: bool) -> Result<()> {
        let verb = if commit { "COMMIT" } else { "ROLLBACK" };
        self.run(&format!("{verb} PREPARED '{gid}'")).await
    }

    /// The first value `sql` returns, as text.
    async fn value(&self, sql: &str) -> Result<Option<String>> {
        let messages = self
            .client()
            .simple_query(sql)
            .await
            .map_err(|e| self.node.blame(e.into()))?;
        Ok(messages.iter().find_map(|m| match m {
            SimpleQueryMessage::Row(row) => row.get(0).map(str::to_owned),
            _ => None,
        }))
    }
}

impl Drop for Tx {
    fn drop(&mut self) {
        // Still inside the transaction because an error cut it short: close the connection,
        // which rolls the transaction back, rather than pool a connection that is mid-transaction.
        if self.open
            && let Some(client) = self.client.take()
        {
            drop(Object::take(client));
        }
    }
}

/// Ends a transaction whose outcome does not matter: it only read, or is given up.
async fn end(tx: Tx) {
    if let Err(e) = tx.rollback().await {
        warn!(
            error = format!("{e:#}"),
            "rollback failed; closing the connection"
        );
    }
}

/// A lock on meta's `strata_fence` that keeps snapshots taken on several leaves from falling
/// between the commits of a multi-leaf transaction's participants (D25). Commits hold it in ROW
/// EXCLUSIVE mode from their first COMMIT PREPARED to their last; snapshots are taken under SHARE.
/// Each mode admits any number of holders and none of the other: commits do not wait for each
/// other, nor reads for each other, as they would under one advisory lock, shared by one side and
/// exclusive for the other.
#[derive(Clone)]
pub struct Fence(NodePool);

impl Fence {
    /// For taking snapshots on several leaves. End it with `Tx::commit`, whose success proves the
    /// lock was held throughout: a session that is lost releases it.
    pub(crate) async fn read(&self) -> Result<Tx> {
        self.lock("SHARE").await
    }

    /// For committing a transaction's participants. A failed release ends the session, which
    /// releases the lock as well.
    async fn commit(&self) -> Result<Tx> {
        self.lock("ROW EXCLUSIVE").await
    }

    async fn lock(&self, mode: &str) -> Result<Tx> {
        let lock = format!("BEGIN; LOCK TABLE strata_fence IN {mode} MODE");
        Tx::start(&self.0, &lock, None).await
    }
}

/// Runs `sql`, the first query of each transaction in `txs` and so the one that takes its
/// snapshot, on all of them at once under the fence when there are several; returns each one's
/// first value. Their connections are taken before: waiting for one while holding the fence would
/// hold up every multi-leaf commit.
pub(crate) async fn snapshot_together(
    fence: &Fence,
    txs: &[Tx],
    sql: &str,
) -> Result<Vec<Option<String>>> {
    let fence = match txs.len() {
        0 | 1 => None,
        _ => Some(fence.read().await?),
    };
    let values = try_join_all(txs.iter().map(|tx| tx.value(sql))).await?;
    if let Some(fence) = fence {
        fence
            .commit()
            .await
            .context("the fence on meta was lost while snapshots were taken")?;
    }
    Ok(values)
}

/// The snapshots a statement outside a transaction block reads with (D25), so that it sees a
/// commit on all the partitions it touched or on none. Its scans name their partitions while it is
/// planned; the first partition read takes one snapshot on each leaf among them, together, and
/// every partition read imports its leaf's. A statement that reads one partition reads with that
/// partition's own snapshot, as before.
pub struct Snapshots {
    cluster: Arc<Cluster>,
    fence: Fence,
    /// The statement's, for its read transactions.
    pub tag: Tag,
    partitions: Mutex<BTreeSet<usize>>,
    taken: OnceCell<Taken>,
    /// Per leaf: the transaction small reads share (`read_shared`), and one at a time begins it
    /// or extends its guard.
    readers: Vec<Mutex<Reader>>,
    setup: Vec<tokio::sync::Mutex<()>>,
}

#[derive(Default)]
struct Reader {
    tx: Option<Arc<Tx>>,
    /// The reads under way in `tx`.
    active: usize,
    /// (incarnation, partition) `tx` holds.
    guarded: HashSet<(i64, usize)>,
}

/// A small read under way in its leaf's shared transaction (Snapshots::read_shared).
pub struct SharedRead<'a> {
    snapshots: &'a Snapshots,
    leaf: usize,
    /// `None` only while the transaction begins.
    tx: Option<Arc<Tx>>,
}

impl SharedRead<'_> {
    pub fn tx(&self) -> &Tx {
        self.tx.as_ref().expect("a shared read has its transaction")
    }
}

impl Drop for SharedRead<'_> {
    fn drop(&mut self) {
        // Its own reference goes first, so the last read's can be the only one left.
        drop(self.tx.take());
        let mut reader = self.snapshots.reader(self.leaf);
        reader.active -= 1;
        if reader.active == 0
            && let Some(tx) = reader.tx.take()
        {
            reader.guarded.clear();
            // Dropped open, outside a runtime or still referenced, it closes its connection.
            if let (Ok(tx), Ok(runtime)) =
                (Arc::try_unwrap(tx), tokio::runtime::Handle::try_current())
            {
                runtime.spawn(end(tx));
            }
        }
    }
}

struct Taken {
    /// The partitions planned when the snapshots were taken.
    partitions: BTreeSet<usize>,
    /// The partition map then: every read goes to the leaf whose snapshot it imports.
    map: Arc<PartitionMap>,
    /// Per leaf: the transaction that exported the snapshot, open while reads may import it, and
    /// the snapshot's name.
    leaves: Vec<Option<(Tx, String)>>,
}

impl Snapshots {
    pub fn new(cluster: Arc<Cluster>, fence: Fence, tag: Tag) -> Self {
        let leaves = cluster.leaves.count();
        Self {
            cluster,
            fence,
            tag,
            partitions: Mutex::new(BTreeSet::new()),
            taken: OnceCell::new(),
            readers: (0..leaves).map(|_| Mutex::default()).collect(),
            setup: (0..leaves).map(|_| tokio::sync::Mutex::default()).collect(),
        }
    }

    /// Called for each scan of the statement as it is planned.
    pub fn plan(&self, partitions: &[usize]) {
        self.partitions
            .lock()
            .expect("partitions is never poisoned")
            .extend(partitions);
    }

    /// The leaf `partition`'s read goes to and the snapshot it imports there; `None` when the
    /// statement reads that partition only.
    pub async fn of(&self, partition: usize) -> Result<(usize, Option<&str>)> {
        let taken = self.taken(partition).await?;
        let leaf = taken.map[partition];
        Ok((
            leaf,
            taken.leaves[leaf].as_ref().map(|(_, name)| name.as_str()),
        ))
    }

    /// A small read of `partition` (scan.rs, PartitionRead::shared) in the statement's reading
    /// transaction on its leaf, which imports the leaf's snapshot and holds those of `partitions`
    /// there of the tables `guard` checks; `None` when the statement reads that partition only.
    /// The reads under way share the transaction, and the last to end ends it: a partition's own
    /// transaction held its tables only while it read hot rows, which DROP TABLE and a rebalance
    /// wait for, and so does this one. A read that comes later begins another.
    pub async fn read_shared(
        &self,
        partition: usize,
        partitions: &[usize],
        guard: &Guard<'_>,
    ) -> Result<Option<SharedRead<'_>>> {
        let taken = self.taken(partition).await?;
        let leaf = taken.map[partition];
        let Some((_, snapshot)) = &taken.leaves[leaf] else {
            return Ok(None);
        };
        let on_leaf: Vec<usize> = partitions
            .iter()
            .copied()
            .filter(|&p| taken.map[p] == leaf)
            .collect();
        let pairs: Vec<(i64, usize)> = guard
            .incarnations()
            .flat_map(|i| on_leaf.iter().map(move |&p| (i, p)))
            .collect();
        let _setup = self.setup[leaf].lock().await;
        let tx = {
            let mut reader = self.reader(leaf);
            reader.active += 1;
            reader.tx.clone()
        };
        // Counted from here: an error drops it, which ends the transaction if no other read uses
        // it.
        let mut read = SharedRead {
            snapshots: self,
            leaf,
            tx,
        };
        match &read.tx {
            None => {
                let node = &self.cluster.leaves[leaf].pool;
                let tx = Tx::begin_snapshot(node, Some(snapshot), guard, &on_leaf, Some(self.tag))
                    .await?;
                let tx = Arc::new(tx);
                let mut reader = self.reader(leaf);
                reader.tx = Some(tx.clone());
                reader.guarded = pairs.into_iter().collect();
                read.tx = Some(tx);
            }
            Some(tx) => {
                let unguarded = {
                    let reader = self.reader(leaf);
                    !pairs.iter().all(|pair| reader.guarded.contains(pair))
                };
                if unguarded {
                    tx.guard_read(guard, &on_leaf).await?;
                    self.reader(leaf).guarded.extend(pairs);
                }
            }
        }
        Ok(Some(read))
    }

    fn reader(&self, leaf: usize) -> std::sync::MutexGuard<'_, Reader> {
        self.readers[leaf]
            .lock()
            .expect("readers are never poisoned")
    }

    async fn taken(&self, partition: usize) -> Result<&Taken> {
        let taken = self.taken.get_or_try_init(|| self.take()).await?;
        // DataFusion plans every scan before it executes any; a scan planned later would read
        // outside the snapshots.
        if !taken.partitions.contains(&partition) {
            bail!(
                "partition {partition} was planned after the statement took its snapshots; \
                 its read would not agree with the others"
            );
        }
        Ok(taken)
    }

    async fn take(&self) -> Result<Taken> {
        let partitions = self
            .partitions
            .lock()
            .expect("partitions is never poisoned")
            .clone();
        let map = self.cluster.map();
        // A leaf ADD LEAF added after `new`, which a partition moved to since: the statement
        // routed with the map from before, as one a Guard fails.
        if partitions.iter().any(|&p| map[p] >= self.readers.len()) {
            bail!(PartitionMoved);
        }
        let mut leaves: Vec<Option<(Tx, String)>> = (0..self.readers.len()).map(|_| None).collect();
        if partitions.len() > 1 {
            let used: BTreeSet<usize> = partitions.iter().map(|&p| map[p]).collect();
            // Connections of their own (cluster.rs): an exporting transaction stays open while
            // the statement's reads wait for connections.
            let begin = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY";
            let txs = try_join_all(
                used.iter()
                    .map(|&leaf| Tx::start(&self.cluster.leaves[leaf].snapshots, begin, None)),
            )
            .await?;
            let names = snapshot_together(&self.fence, &txs, "SELECT pg_export_snapshot()").await?;
            for ((leaf, tx), name) in used.into_iter().zip(txs).zip(names) {
                let name = name.context("pg_export_snapshot returned nothing")?;
                leaves[leaf] = Some((tx, name));
            }
        }
        Ok(Taken {
            partitions,
            map,
            leaves,
        })
    }
}

impl Drop for Snapshots {
    fn drop(&mut self) {
        // Rolled back in the background, which pools the connections again; outside a runtime
        // the transactions are dropped open, which closes them.
        if let Some(taken) = self.taken.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(async move {
                for (tx, _) in taken.leaves.into_iter().flatten() {
                    end(tx).await;
                }
            });
        }
    }
}

/// A client's transaction block (BEGIN ... COMMIT): one transaction per leaf, all begun at the
/// block's first statement on any leaf; those it wrote to commit together.
///
/// Leaf transactions are REPEATABLE READ: a statement reads a partition's heap rows and its
/// segment list with separate queries, which must see one snapshot, and statements of the block
/// then agree with each other. The leaves take their snapshots together, under the fence (D25), so
/// the block sees a multi-leaf commit on all leaves or on none: a leaf begun at its own first use
/// would take a later snapshot than the others, and none can go back to theirs.
pub struct TxBlock {
    pools: Vec<NodePool>,
    fence: Fence,
    leaves: OnceCell<Vec<Tx>>,
    /// The map at BEGIN: DDL in the block runs on every partition's leaf, which must be the one
    /// the block's transaction there has seen it on.
    map: Arc<PartitionMap>,
    /// The meta transaction of the block's DDL (D58), begun by the first.
    meta: OnceCell<Tx>,
    /// What the block's DDL changed in the catalog, published at COMMIT: each with the number of
    /// savepoints set when it was made, so ROLLBACK TO undoes those made after the savepoint.
    changes: Mutex<Vec<(usize, crate::ddl::Change)>>,
    /// Opened for the statements of one query string, or of the extended protocol up to Sync,
    /// which commit together at its end, as in Postgres (D59); BEGIN makes it a block the client
    /// ends.
    implicit: std::sync::atomic::AtomicBool,
    /// Leaves a statement of the block wrote to.
    written: Mutex<HashSet<usize>>,
    tag: Tag,
    /// (incarnation, partition) checked so far, each once: a partition is on one leaf.
    guarded: Mutex<HashSet<(i64, usize)>>,
    /// The block's savepoints, innermost last; a name may repeat, as in Postgres.
    savepoints: Mutex<Vec<Savepoint>>,
    /// When the block began: BEGIN's time, or its first statement's. now() of each of its
    /// statements (clock.rs).
    started: std::sync::OnceLock<chrono::DateTime<chrono::Utc>>,
}

struct Savepoint {
    name: String,
    /// `guarded` when it was set: ROLLBACK TO it releases the locks the guard took since.
    guarded: HashSet<(i64, usize)>,
}

impl TxBlock {
    pub fn new(pools: Vec<NodePool>, fence: Fence, tag: Tag, map: Arc<PartitionMap>) -> Self {
        Self {
            pools,
            fence,
            leaves: OnceCell::new(),
            map,
            meta: OnceCell::new(),
            changes: Mutex::new(Vec::new()),
            implicit: std::sync::atomic::AtomicBool::new(false),
            written: Mutex::new(HashSet::new()),
            tag,
            guarded: Mutex::new(HashSet::new()),
            savepoints: Mutex::new(Vec::new()),
            started: std::sync::OnceLock::new(),
        }
    }

    /// When the block began, `now` if it has not until now.
    pub fn started(&self, now: chrono::DateTime<chrono::Utc>) -> chrono::DateTime<chrono::Utc> {
        *self.started.get_or_init(|| now)
    }

    /// The block's transaction on `leaf`, holding the incarnation `guard` checks and `partitions`
    /// until the block ends, as a statement's own transaction does.
    pub async fn leaf(&self, leaf: usize, guard: &Guard<'_>, partitions: &[usize]) -> Result<&Tx> {
        // A leaf ADD LEAF added after BEGIN, which a partition moved to since: the block's
        // snapshot is from before the move, as a Guard on the leaf it left would find.
        let tx = self
            .leaves
            .get_or_try_init(|| self.begin())
            .await?
            .get(leaf)
            .ok_or(PartitionMoved)?;
        // Incarnations are unique across tables, so each table's are kept apart.
        let pairs: Vec<(i64, usize)> = guard
            .incarnations()
            .flat_map(|i| partitions.iter().map(move |&p| (i, p)))
            .collect();
        let checked = {
            let guarded = self.guarded();
            pairs.iter().all(|pair| guarded.contains(pair))
        };
        if !checked {
            let _turn = tx.reading().await;
            tx.client()
                .batch_execute(&guard.sql(true, partitions))
                .await
                .map_err(|e| guard.failed(tx.node.blame(e.into())))?;
            self.guarded().extend(pairs);
        }
        Ok(tx)
    }

    /// The block's transactions on every leaf, for DDL, which writes every partition: all of
    /// them commit with the block. Refused when a partition moved since BEGIN.
    pub async fn every_leaf(&self, map: &PartitionMap) -> Result<&[Tx]> {
        ensure!(**map == **self.map, PartitionMoved);
        let txs = self.leaves.get_or_try_init(|| self.begin()).await?;
        self.written
            .lock()
            .expect("written is never poisoned")
            .extend(0..txs.len());
        Ok(txs)
    }

    /// The block's meta transaction, begun by `begin` at its first DDL statement with the
    /// block's savepoints set on it.
    pub async fn meta<F>(&self, begin: F) -> Result<&Tx>
    where
        F: std::future::Future<Output = Result<Tx>>,
    {
        self.meta
            .get_or_try_init(|| async {
                let tx = begin.await?;
                let names: Vec<String> = self.savepoints().iter().map(|s| s.name.clone()).collect();
                for name in names {
                    tx.client()
                        .batch_execute(&format!("SAVEPOINT {}", quote_ident(&name)))
                        .await?;
                }
                Ok(tx)
            })
            .await
    }

    /// Records a catalog change of the block's DDL.
    pub fn change(&self, change: crate::ddl::Change) {
        let depth = self.savepoints().len();
        self.changes().push((depth, change));
    }

    /// Whether the block's DDL created, truncated or altered `table` since its innermost
    /// savepoint, which COPY FREEZE asks: as Postgres's rd_createSubid and
    /// rd_newRelfilelocatorSubid, but for an ALTER TABLE that rewrites no rows, which Postgres
    /// does not count and strata cannot tell from one that does.
    pub fn put_here(&self, table: &str) -> bool {
        let depth = self.depth();
        (self.changes().iter()).any(|(d, c)| {
            *d == depth && matches!(c, crate::ddl::Change::Put(t) if t.def.name == table)
        })
    }

    /// The block's catalog changes so far, oldest first; empty without DDL.
    pub fn changed(&self) -> Vec<crate::ddl::Change> {
        self.changes().iter().map(|(_, c)| c.clone()).collect()
    }

    /// A block for statements that commit together without BEGIN (D59).
    pub fn implicitly(self) -> Self {
        self.implicit.store(true, Ordering::Relaxed);
        self
    }

    pub fn is_implicit(&self) -> bool {
        self.implicit.load(Ordering::Relaxed)
    }

    /// BEGIN inside an implicit block: the client ends it now.
    pub fn make_explicit(&self) {
        self.implicit.store(false, Ordering::Relaxed);
    }

    /// Whether the block ran DDL, whose tables its statements see apart from other sessions.
    pub fn has_ddl(&self) -> bool {
        self.meta.initialized()
    }

    fn changes(&self) -> std::sync::MutexGuard<'_, Vec<(usize, crate::ddl::Change)>> {
        self.changes.lock().expect("changes is never poisoned")
    }

    async fn begin(&self) -> Result<Vec<Tx>> {
        let begin = client_tagged("BEGIN ISOLATION LEVEL REPEATABLE READ", self.tag);
        let txs = try_join_all(self.pools.iter().map(|pool| Tx::start(pool, &begin, None))).await?;
        snapshot_together(&self.fence, &txs, "SELECT 1").await?;
        // Savepoints set before the block's first statement on the leaves: undoing what follows
        // them needs them on the leaves too.
        let names: Vec<String> = self.savepoints().iter().map(|s| s.name.clone()).collect();
        for name in names {
            on_every(&txs, &format!("SAVEPOINT {}", quote_ident(&name))).await?;
        }
        Ok(txs)
    }

    fn savepoints(&self) -> std::sync::MutexGuard<'_, Vec<Savepoint>> {
        self.savepoints
            .lock()
            .expect("savepoints is never poisoned")
    }

    /// A failed block keeps its leaf transactions while it has a savepoint to roll back to.
    pub fn has_savepoints(&self) -> bool {
        !self.savepoints().is_empty()
    }

    /// How many savepoints are set: what a cursor declared now belongs to (cursor.rs).
    pub fn depth(&self) -> usize {
        self.savepoints().len()
    }

    /// SAVEPOINT: set on the leaves now if the block has begun on them, else when it does.
    pub async fn savepoint(&self, name: String) -> Result<()> {
        let sql = format!("SAVEPOINT {}", quote_ident(&name));
        if let Some(txs) = self.leaves.get() {
            on_every(txs, &sql).await?;
        }
        if let Some(meta) = self.meta.get() {
            meta.client().batch_execute(&sql).await?;
        }
        let guarded = self.guarded().clone();
        self.savepoints().push(Savepoint { name, guarded });
        Ok(())
    }

    /// ROLLBACK TO SAVEPOINT, which keeps the savepoint and drops those set after it.
    /// Returns the savepoint's number in the block.
    pub async fn rollback_to(&self, name: &str) -> Result<usize> {
        let i = self.find(name)?;
        let sql = format!("ROLLBACK TO SAVEPOINT {}", quote_ident(name));
        if let Some(txs) = self.leaves.get() {
            on_every(txs, &sql).await?;
        }
        if let Some(meta) = self.meta.get() {
            meta.client().batch_execute(&sql).await?;
        }
        // Savepoint i was set with i before it: what came after it goes.
        self.changes().retain(|(depth, _)| *depth <= i);
        let mut savepoints = self.savepoints();
        savepoints.truncate(i + 1);
        *self.guarded() = savepoints[i].guarded.clone();
        Ok(i)
    }

    /// RELEASE SAVEPOINT, which drops it and those set after it, keeping what they hold.
    /// Returns the savepoint's number in the block.
    pub async fn release(&self, name: &str) -> Result<usize> {
        let i = self.find(name)?;
        let sql = format!("RELEASE SAVEPOINT {}", quote_ident(name));
        if let Some(txs) = self.leaves.get() {
            on_every(txs, &sql).await?;
        }
        if let Some(meta) = self.meta.get() {
            meta.client().batch_execute(&sql).await?;
        }
        for (depth, _) in self.changes().iter_mut() {
            *depth = (*depth).min(i);
        }
        self.savepoints().truncate(i);
        Ok(i)
    }

    /// The innermost savepoint of that name.
    fn find(&self, name: &str) -> Result<usize> {
        self.savepoints()
            .iter()
            .rposition(|s| s.name == name)
            .ok_or_else(|| {
                anyhow!(Refusal::new(
                    "3B001",
                    format!("savepoint \"{name}\" does not exist")
                ))
            })
    }

    fn guarded(&self) -> std::sync::MutexGuard<'_, HashSet<(i64, usize)>> {
        self.guarded.lock().expect("guarded is never poisoned")
    }

    /// Leaves the block only read from end on their own: a block that wrote to one leaf then
    /// commits there directly, without meta. Returns the catalog changes of its DDL, to publish.
    pub async fn commit(self, coordinator: &Coordinator) -> Result<Vec<crate::ddl::Change>> {
        let written = self
            .written
            .into_inner()
            .expect("written is never poisoned");
        let mut writes = Vec::new();
        for (leaf, tx) in self
            .leaves
            .into_inner()
            .unwrap_or_default()
            .into_iter()
            .enumerate()
        {
            if written.contains(&leaf) {
                writes.push(tx);
            } else {
                end(tx).await;
            }
        }
        writes.extend(self.meta.into_inner());
        coordinator.commit(writes).await?;
        let changes = self
            .changes
            .into_inner()
            .expect("changes is never poisoned");
        Ok(changes.into_iter().map(|(_, c)| c).collect())
    }

    /// Cannot fail: a leaf whose ROLLBACK fails has its connection closed, which rolls back too.
    pub async fn rollback(self) {
        for tx in self.leaves.into_inner().unwrap_or_default() {
            end(tx).await;
        }
        if let Some(meta) = self.meta.into_inner() {
            end(meta).await;
        }
    }
}

/// Runs `sql` in each of the block's leaf transactions.
async fn on_every(txs: &[Tx], sql: &str) -> Result<()> {
    try_join_all(txs.iter().map(|tx| async move {
        tx.client()
            .batch_execute(sql)
            .await
            .map_err(|e| tx.node.blame(e.into()))
    }))
    .await?;
    Ok(())
}

/// The transaction a writing statement uses on one leaf: the client's transaction block when there
/// is one, else a transaction of the statement's own, which the statement commits.
pub enum StatementTx<'a> {
    Own(Box<Tx>),
    Block(&'a Tx),
}

impl<'a> StatementTx<'a> {
    /// For writing to `partitions` on `leaf`. `tag` names the statement's own transactions; a
    /// block's carry the block's tag.
    pub async fn begin(
        block: Option<&'a TxBlock>,
        leaf: usize,
        pool: &NodePool,
        tag: Tag,
        guard: &Guard<'_>,
        partitions: &[usize],
    ) -> Result<Self> {
        Ok(match block {
            Some(block) => {
                let tx = block.leaf(leaf, guard, partitions).await?;
                block
                    .written
                    .lock()
                    .expect("written is never poisoned")
                    .insert(leaf);
                Self::Block(tx)
            }
            None => Self::Own(Box::new(
                Tx::begin_guarded(pool, Some(tag), guard, partitions).await?,
            )),
        })
    }

    pub fn client(&self) -> &Client {
        match self {
            Self::Own(tx) => tx.client(),
            Self::Block(tx) => tx.client(),
        }
    }

    /// Extends the guard to `partitions`, which a later part of the statement writes to.
    pub async fn guard(&self, guard: &Guard<'_>, partitions: &[usize]) -> Result<()> {
        self.client()
            .batch_execute(&guard.sql(true, partitions))
            .await
            .map_err(|e| guard.failed(e.into()))
    }

    /// The statement's own transaction, for the statement to commit; `None` inside a block,
    /// which commits at COMMIT.
    pub fn into_own(self) -> Option<Tx> {
        match self {
            Self::Own(tx) => Some(*tx),
            Self::Block(_) => None,
        }
    }
}

/// A writing statement as its client's cancel requests see it (D29). A cancel stops it until its
/// commit begins, leaf statements included: left running, those would hold their rows until each
/// leaf finished on its own. From the commit on a cancel has no effect, as one that comes too late
/// in Postgres: cut short in 2PC, the statement would leave the client unsure whether it took
/// effect.
#[derive(Default)]
pub struct Interrupt {
    /// RUNNING, COMMITTING or CANCELLED.
    state: AtomicU8,
    /// The connections the statement writes through.
    leaves: Mutex<Vec<(NodePool, CancelToken)>>,
}

const RUNNING: u8 = 0;
const COMMITTING: u8 = 1;
const CANCELLED: u8 = 2;
/// A leaf that does not take a cancel request within this is down; its statement ends with it.
const LEAF_CANCEL_TIMEOUT: Duration = Duration::from_secs(5);

impl Interrupt {
    /// The statement writes on `node` through `client`.
    pub fn track(&self, node: &NodePool, client: &Client) {
        self.leaves().push((node.clone(), client.cancel_token()));
    }

    /// Called right before the statement commits.
    pub fn commit_begins(&self) -> Result<()> {
        let was =
            self.state
                .compare_exchange(RUNNING, COMMITTING, Ordering::SeqCst, Ordering::SeqCst);
        anyhow::ensure!(
            was != Err(CANCELLED),
            "the statement was cancelled before its commit"
        );
        Ok(())
    }

    /// Stops the statement unless its commit began; returns whether it did. Each leaf statement
    /// has its cancel when this returns: one still on its way could hit what the connection runs
    /// next, a block's ROLLBACK (scan.rs, `release`).
    pub async fn cancel(&self) -> bool {
        let was =
            self.state
                .compare_exchange(RUNNING, CANCELLED, Ordering::SeqCst, Ordering::SeqCst);
        if was.is_err() {
            return false;
        }
        let leaves = std::mem::take(&mut *self.leaves());
        let cancelled = leaves.iter().map(|(node, token)| async move {
            match tokio::time::timeout(LEAF_CANCEL_TIMEOUT, node.cancel(token)).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => warn!(
                    node = &*node.name(),
                    error = format!("{e:#}"),
                    "could not cancel a leaf statement"
                ),
                Err(_) => warn!(node = &*node.name(), "a leaf did not take a cancel request"),
            }
        });
        join_all(cancelled).await;
        true
    }

    fn leaves(&self) -> std::sync::MutexGuard<'_, Vec<(NodePool, CancelToken)>> {
        self.leaves.lock().expect("leaves are never poisoned")
    }
}

/// Commits that span several Postgres instances, and the resolver that finishes the ones left in
/// doubt. Several aggregators may share one cluster; each knows only its own commits in flight.
pub struct Coordinator {
    meta: NodePool,
    fence: Fence,
    /// With meta, every instance a transaction can be prepared on; ADD LEAF adds to it.
    cluster: Arc<Cluster>,
    /// From meta's `strata_aggregator_id`; the first number in this aggregator's gids.
    id: i64,
    next: AtomicU64,
    /// Numbers this aggregator's distributed transactions (deadlock.rs).
    tags: AtomicU64,
    /// Gids whose `commit` has not returned yet, which the resolver must leave alone.
    in_flight: Mutex<HashSet<String>>,
    /// A commit of this aggregator may have left a participant prepared: only this aggregator
    /// may finish it while it lives, so its resolver runs a pass even when it does not lead.
    pending: AtomicBool,
    /// Holding RESOLVER_LOCK (`lead_forever`).
    leading: AtomicBool,
    /// The meta session holding the advisory lock on `id`: other aggregators take a free lock as
    /// proof that the owner of a prepared transaction is gone.
    /// With the DSN it went to: after a failover (D56) it holds the lock on the old meta.
    alive: tokio::sync::Mutex<Option<(ClientWrapper, String)>>,
}

impl Coordinator {
    pub async fn start(meta: NodePool, cluster: Arc<Cluster>) -> Result<Self> {
        let id: i64 = meta
            .get()
            .await?
            .query_one("SELECT nextval('strata_aggregator_id')", &[])
            .await?
            .get(0);
        let coordinator = Self {
            fence: Fence(meta.clone()),
            meta,
            cluster,
            id,
            next: AtomicU64::new(0),
            tags: AtomicU64::new(0),
            in_flight: Mutex::new(HashSet::new()),
            pending: AtomicBool::new(false),
            leading: AtomicBool::new(false),
            alive: tokio::sync::Mutex::new(None),
        };
        coordinator.stay_alive().await?;
        info!(aggregator = id, "holding the aggregator lock");
        Ok(coordinator)
    }

    pub fn id(&self) -> i64 {
        self.id
    }

    pub fn fence(&self) -> &Fence {
        &self.fence
    }

    /// A new distributed transaction of this aggregator, for its leaf transactions to carry.
    pub fn tag(&self) -> Tag {
        Tag {
            aggregator: self.id,
            seq: self.tags.fetch_add(1, Ordering::Relaxed),
        }
    }

    /// Takes the lock on `id` again when its session is gone (meta restarted) or on a node meta
    /// failed over from: until then other aggregators treat this one as dead and abort its
    /// undecided transactions, which `commit` then reports as aborted.
    async fn stay_alive(&self) -> Result<()> {
        let mut alive = self.alive.lock().await;
        let dsn = self.meta.dsn();
        if alive
            .as_ref()
            .is_some_and(|(client, at)| !client.is_closed() && *at == dsn)
        {
            return Ok(());
        }
        let client = Object::take(self.meta.get().await?);
        client
            .execute("SELECT pg_advisory_lock($1)", &[&self.id])
            .await
            .map_err(|e| self.meta.blame(e.into()))?;
        *alive = Some((client, dsn));
        Ok(())
    }

    /// Commits every participant or none. A single participant commits directly.
    pub async fn commit(&self, mut txs: Vec<Tx>) -> Result<()> {
        if txs.len() <= 1 {
            if let Some(tx) = txs.pop() {
                tx.commit().await?;
            }
            return Ok(());
        }
        let started = Instant::now();
        let gid = format!(
            "{GID_PREFIX}{}_{}",
            self.id,
            self.next.fetch_add(1, Ordering::Relaxed)
        );
        let mut in_flight = InFlight::new(&self.in_flight, &self.pending, &gid);

        let prepared = join_all(txs.iter_mut().map(|tx| tx.prepare(&gid))).await;
        if prepared.iter().any(Result::is_err) {
            // Participants that did not prepare roll back as their connections close.
            for (tx, result) in txs.iter().zip(&prepared) {
                if result.is_ok()
                    && let Err(e) = tx.finish_prepared(&gid, false).await
                {
                    warn!(
                        gid,
                        error = format!("{e:#}"),
                        "prepared transaction left for recovery"
                    );
                }
            }
            let error = prepared.into_iter().find_map(Result::err);
            return Err(error.unwrap_or_else(|| anyhow!("prepare failed")));
        }
        failpoint("after_prepare");
        pausepoint("after_prepare").await;

        // The commit point is this transaction's COMMIT on meta. Until it is sent nothing can be
        // recorded, so a failure before it rolls every participant back at once: left prepared,
        // they held their locks and prepared-transaction slots until meta came back, and retried
        // commits filled all 64 slots of each leaf during a meta restart (T10). Only a failed
        // COMMIT leaves the outcome unknown: then every participant stays prepared and the
        // resolver decides from the record, the one source of truth, once this call has returned.
        let decision = match Tx::begin(&self.meta).await {
            Ok(decision) => decision,
            Err(e) => {
                self.roll_back(&txs, &gid).await;
                return Err(e.context(format!("{gid} rolled back: meta could not record it")));
            }
        };
        // A resolver that took this aggregator for dead may have recorded an abort; abort records
        // outlive this deadline by far, so a decision that passes it always meets theirs.
        if started.elapsed() > DECISION_DEADLINE {
            self.roll_back(&txs, &gid).await;
            bail!("{gid} took longer than {DECISION_DEADLINE:?} to prepare; rolled back");
        }
        let recorded = decision
            .run(&format!(
                "SET LOCAL statement_timeout = '{}s'; \
                 INSERT INTO strata_decisions (gid, committed) VALUES ('{gid}', true)",
                DECISION_TIMEOUT.as_secs()
            ))
            .await;
        if let Err(e) = recorded {
            // The INSERT never committed, and its transaction dies with the connection `decision`
            // closes when dropped.
            self.roll_back(&txs, &gid).await;
            if code(&e) == Some(&SqlState::UNIQUE_VIOLATION) {
                bail!(
                    "{gid} was aborted while it committed: another aggregator took this one for \
                     dead (its meta session was lost)"
                );
            }
            return Err(e.context(format!("{gid} rolled back: meta could not record it")));
        }
        decision.commit().await.with_context(|| {
            format!("record commit of {gid}; its outcome is resolved once meta is reachable")
        })?;
        failpoint("after_decision");

        // Without the fence the participants stay prepared: the transaction is committed by the
        // decision, which the resolver carries out under the fence once meta answers.
        let fence = match self.fence.commit().await {
            Ok(fence) => fence,
            Err(e) => {
                warn!(
                    gid,
                    error = format!("{e:#}"),
                    "prepared transaction left for recovery"
                );
                return Ok(());
            }
        };
        let mut committed = true;
        for (i, tx) in txs.iter().enumerate() {
            if let Err(e) = tx.finish_prepared(&gid, true).await {
                // Committed by decision; the resolver commits it on this participant.
                warn!(
                    gid,
                    error = format!("{e:#}"),
                    "prepared transaction left for recovery"
                );
                committed = false;
            }
            if i == 0 {
                failpoint("after_first_commit");
                pausepoint("after_first_commit").await;
            }
        }
        let _ = fence.commit().await;
        if committed {
            in_flight.finished = true;
            // The transaction is committed; a record left behind is the resolver's to delete.
            let deleted = async {
                self.meta
                    .get()
                    .await?
                    .execute("DELETE FROM strata_decisions WHERE gid = $1", &[&gid])
                    .await?;
                anyhow::Ok(())
            };
            if let Err(e) = deleted.await {
                warn!(gid, error = format!("{e:#}"), "decision record left behind");
            }
        }
        Ok(())
    }

    /// Rolls back participants that prepared `gid`; one that cannot be reached is left to the
    /// resolver, which finds no commit record.
    async fn roll_back(&self, txs: &[Tx], gid: &str) {
        for tx in txs {
            if let Err(e) = tx.finish_prepared(gid, false).await
                && code(&e) != Some(&SqlState::UNDEFINED_OBJECT)
            {
                warn!(
                    gid,
                    error = format!("{e:#}"),
                    "prepared transaction left for recovery"
                );
            }
        }
    }

    /// One pass over every node. A prepared strata transaction is resolved when its owner is this
    /// aggregator and no longer committing it, or an aggregator that is gone: with the recorded
    /// outcome, or with an abort, recorded first, when there is none. Transactions of live
    /// aggregators are theirs to finish. Records no transaction needs any more are deleted.
    pub async fn resolve(&self) -> Result<()> {
        self.stay_alive().await?;
        // A session of its own: the locks taken on dead owners end with it, however the pass
        // ends.
        let meta = Object::take(self.meta.get().await?);
        // gid -> (committed, expired): abort records stay for ABORT_RETENTION.
        let decided: HashMap<String, (bool, bool)> = meta
            .query(
                &format!(
                    "SELECT gid, committed, decided_at < now() - interval '{ABORT_RETENTION}' \
                     FROM strata_decisions"
                ),
                &[],
            )
            .await?
            .iter()
            .map(|r| (r.get(0), (r.get(1), r.get(2))))
            .collect();
        let mut owners = HashMap::new();
        let mut unresolved = HashSet::new();
        let mut every_node = true;
        // (node, gid) to commit, all under the fence once every node is listed: a transaction's
        // participants are on several nodes.
        let mut clients = Vec::new();
        let mut commits = Vec::new();
        let nodes = std::iter::once(("meta".to_owned(), &self.meta)).chain(
            self.cluster
                .leaves
                .iter()
                .filter(|(_, leaf)| !leaf.is_dropped())
                .map(|(i, leaf)| (format!("leaf{i}"), &leaf.pool)),
        );
        for (instance, node) in nodes {
            let listed = async {
                let client = node.get().await?;
                let rows = client
                    .query(
                        "SELECT gid FROM pg_prepared_xacts \
                         WHERE database = current_database() AND starts_with(gid, $1)",
                        &[&GID_PREFIX],
                    )
                    .await?;
                anyhow::Ok((client, rows))
            };
            let (client, rows) = match listed.await {
                Ok(listed) => listed,
                Err(e) => {
                    warn!(
                        instance,
                        error = format!("{e:#}"),
                        "resolver skipped a node"
                    );
                    every_node = false;
                    continue;
                }
            };
            for row in rows {
                let gid: String = row.get(0);
                if !self.may_resolve(&meta, &gid, &mut owners).await? {
                    unresolved.insert(gid);
                    continue;
                }
                let commit = match decided.get(&gid) {
                    Some(&(commit, _)) => commit,
                    None => abort_unless_decided(&meta, &gid).await?,
                };
                if commit {
                    commits.push((clients.len(), gid));
                } else if !finish(&instance, &client, &gid, false).await {
                    unresolved.insert(gid);
                }
            }
            clients.push((instance, client));
        }
        if !commits.is_empty() {
            let fence = self.fence.commit().await?;
            for (i, gid) in commits {
                let (instance, client) = &clients[i];
                if !finish(instance, client, &gid, true).await {
                    unresolved.insert(gid);
                }
            }
            let _ = fence.commit().await;
        }
        let left = !every_node || {
            let in_flight = self.in_flight.lock().expect("in_flight is never poisoned");
            (unresolved.iter())
                .any(|gid| owner_of(gid) == Some(self.id) && !in_flight.contains(gid))
        };
        if left {
            self.pending.store(true, Ordering::Release);
        }
        // A commit is recorded only after every participant prepared, so a record read before the
        // listing whose gid no node holds any more has no participant left. Abort records stay
        // longer: they turn away a late commit of the same gid.
        let done: Vec<&String> = decided
            .iter()
            .filter(|(gid, (commit, expired))| (*commit || *expired) && !unresolved.contains(*gid))
            .map(|(gid, _)| gid)
            .collect();
        if every_node && !done.is_empty() {
            meta.execute("DELETE FROM strata_decisions WHERE gid = ANY($1)", &[&done])
                .await?;
        }
        Ok(())
    }

    /// Waits for RESOLVER_LOCK on a meta session of its own, then holds it for as long as that
    /// session lasts on the meta node in use. The lock passes to a waiting aggregator as soon as
    /// the session ends: the process exits, or the server ends it once the host is gone
    /// (keepalives, D12). Two aggregators may lead for a moment, which passes allow: any number
    /// of them may run at once.
    async fn lead_forever(&self) {
        loop {
            let dsn = self.meta.dsn();
            let client = match self.meta.get().await {
                Ok(client) => Object::take(client),
                Err(_) => {
                    tokio::time::sleep(RESOLVE_INTERVAL).await;
                    continue;
                }
            };
            // After a meta failover (D56) the lock on the old node leads no one.
            let moved = async {
                let mut tick = tokio::time::interval(RESOLVE_INTERVAL);
                while self.meta.dsn() == dsn && !client.is_closed() {
                    tick.tick().await;
                }
            };
            tokio::select! {
                locked = client.batch_execute(RESOLVER_LOCK) => if locked.is_err() {
                    tokio::time::sleep(RESOLVE_INTERVAL).await;
                    continue;
                },
                () = moved => continue,
            }
            self.leading.store(true, Ordering::Release);
            info!(
                aggregator = self.id,
                "resolving every aggregator's transactions"
            );
            let mut tick = tokio::time::interval(RESOLVE_INTERVAL);
            while self.meta.dsn() == dsn && !client.is_closed() {
                tick.tick().await;
            }
            self.leading.store(false, Ordering::Release);
            info!(
                aggregator = self.id,
                "no longer resolving every aggregator's transactions"
            );
        }
    }

    /// Whether this pass may resolve `gid`: this aggregator's own once `commit` has returned,
    /// another's once it is gone. A live aggregator holds the lock on its id, so taking the lock
    /// proves the owner gone; the pass session keeps it until the pass ends.
    async fn may_resolve(
        &self,
        meta: &Client,
        gid: &str,
        owners: &mut HashMap<i64, bool>,
    ) -> Result<bool> {
        let Some(owner) = owner_of(gid) else {
            return Ok(false);
        };
        if owner == self.id {
            let in_flight = self.in_flight.lock().expect("in_flight is never poisoned");
            return Ok(!in_flight.contains(gid));
        }
        if let Some(&gone) = owners.get(&owner) {
            return Ok(gone);
        }
        let gone: bool = meta
            .query_one("SELECT pg_try_advisory_lock($1)", &[&owner])
            .await?
            .get(0);
        owners.insert(owner, gone);
        Ok(gone)
    }
}

/// Runs COMMIT or ROLLBACK PREPARED of `gid` on `instance` for the resolver; false when it is left
/// in doubt.
async fn finish(instance: &str, client: &Client, gid: &str, commit: bool) -> bool {
    let action = if commit { "COMMIT" } else { "ROLLBACK" };
    match client
        .batch_execute(&format!("{action} PREPARED '{gid}'"))
        .await
    {
        Ok(()) => info!(instance, gid, action, "recovered prepared transaction"),
        // Its owner or another resolver finished it first.
        Err(e) if e.code() == Some(&SqlState::UNDEFINED_OBJECT) => {}
        Err(e) => {
            warn!(instance, gid, action, error = %e, "prepared transaction not resolved");
            return false;
        }
    }
    true
}

/// Records an abort unless a decision is already there, and returns the outcome that stands. A
/// late INSERT of the owner's commit then fails on the primary key.
async fn abort_unless_decided(meta: &Client, gid: &str) -> Result<bool> {
    meta.execute(
        "INSERT INTO strata_decisions (gid, committed) VALUES ($1, false) \
         ON CONFLICT (gid) DO NOTHING",
        &[&gid],
    )
    .await?;
    Ok(meta
        .query_one(
            "SELECT committed FROM strata_decisions WHERE gid = $1",
            &[&gid],
        )
        .await?
        .get(0))
}

/// Runs a resolver pass every RESOLVE_INTERVAL in the aggregator that leads, so a transaction left
/// in doubt by a node that came back, or by an aggregator that died, is finished without anyone
/// restarting anything; in the others only while a commit of theirs left one: the queries on meta
/// and the leaves stay those of one resolver however many aggregators there are.
pub async fn resolve_forever(state: Arc<State>) {
    let coordinator = state.coordinator.clone();
    tokio::spawn(async move { coordinator.lead_forever().await });
    let mut tick = tokio::time::interval(RESOLVE_INTERVAL);
    loop {
        tick.tick().await;
        // Every aggregator: until it holds its lock again, the others abort its commits.
        if let Err(e) = state.coordinator.stay_alive().await {
            warn!(error = format!("{e:#}"), "aggregator lock not taken again");
        }
        // Transactions another aggregator prepared on a leaf ADD LEAF added are resolved here
        // too, should it die: this aggregator may not have used the leaf yet. Deadlock detection
        // reads the list as well (deadlock.rs).
        if let Err(e) = state.sync_leaves().await {
            warn!(error = format!("{e:#}"), "leaf list reload failed");
        }
        let pending = state.coordinator.pending.swap(false, Ordering::AcqRel);
        if !pending && !state.coordinator.leading.load(Ordering::Acquire) {
            continue;
        }
        if let Err(e) = state.coordinator.resolve().await {
            state.coordinator.pending.store(true, Ordering::Release);
            warn!(error = format!("{e:#}"), "resolver pass failed");
        }
    }
}

/// `begin` followed by naming the transaction's session `tag` until the transaction ends.
pub(crate) fn tagged(begin: &str, tag: Tag) -> String {
    format!("{begin}; SET LOCAL application_name = '{}'", tag.name())
}

/// `tagged`, for a client's DML or transaction block: its lock waits end after the aggregator's
/// lock timeout, as SingleStore's row lock waits do. DDL and the aggregator's own work keep
/// waiting: a DROP for the scans before it (D16), the flusher for the blocks it would conflict
/// with.
pub(crate) fn client_tagged(begin: &str, tag: Tag) -> String {
    let begin = tagged(begin, tag);
    match crate::settings::timeouts().lock.as_millis() {
        0 => begin,
        ms => format!("{begin}; SET LOCAL lock_timeout = {ms}"),
    }
}

/// The aggregator id in a gid written by `Coordinator::commit`.
fn owner_of(gid: &str) -> Option<i64> {
    gid.strip_prefix(GID_PREFIX)?
        .split_once('_')?
        .0
        .parse()
        .ok()
}

fn code(e: &anyhow::Error) -> Option<&SqlState> {
    e.chain()
        .find_map(|c| c.downcast_ref::<tokio_postgres::Error>())
        .and_then(tokio_postgres::Error::code)
}

/// Marks a gid as being committed for as long as the guard lives. A commit that ends otherwise
/// than with every participant committed, an error or a client gone mid-commit, leaves a pass to
/// this aggregator's resolver, after the gid is no longer in flight.
struct InFlight<'a> {
    set: &'a Mutex<HashSet<String>>,
    pending: &'a AtomicBool,
    gid: String,
    finished: bool,
}

impl<'a> InFlight<'a> {
    fn new(set: &'a Mutex<HashSet<String>>, pending: &'a AtomicBool, gid: &str) -> Self {
        set.lock()
            .expect("in_flight is never poisoned")
            .insert(gid.to_owned());
        Self {
            set,
            pending,
            gid: gid.to_owned(),
            finished: false,
        }
    }
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.set
            .lock()
            .expect("in_flight is never poisoned")
            .remove(&self.gid);
        if !self.finished {
            self.pending.store(true, Ordering::Release);
        }
    }
}

/// Sleeps five seconds at `name` when STRATA_PAUSEPOINT names it, so a check can freeze or cut
/// off the aggregator at that step of the commit protocol or of a rebalance. scripts/verify-aggs.sh
/// and scripts/verify-rebalance.sh use it.
pub async fn pausepoint(name: &str) {
    static PAUSEPOINT: OnceLock<Option<String>> = OnceLock::new();
    let configured = PAUSEPOINT.get_or_init(|| std::env::var("STRATA_PAUSEPOINT").ok());
    if configured.as_deref() == Some(name) {
        info!(pausepoint = name, "pausepoint reached, sleeping");
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

/// Aborts the process at `name` when STRATA_FAILPOINT names it, as a crash at that step of the
/// commit protocol or of a rebalance would. scripts/verify-l5a.sh and scripts/verify-rebalance.sh
/// use it.
pub fn failpoint(name: &str) {
    static FAILPOINT: OnceLock<Option<String>> = OnceLock::new();
    let configured = FAILPOINT.get_or_init(|| std::env::var("STRATA_FAILPOINT").ok());
    if configured.as_deref() == Some(name) {
        info!(failpoint = name, "failpoint reached, aborting");
        std::process::abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The resolver tells whose transaction a gid is from its first number; one it cannot read is
    // left alone rather than resolved under a wrong owner.
    #[test]
    fn gids_name_their_owner() {
        assert_eq!(owner_of("strata_42_7"), Some(42));
        assert_eq!(owner_of("strata_x_7"), None);
        assert_eq!(owner_of("strata_42"), None);
        assert_eq!(owner_of("other_42_7"), None);
    }
}
