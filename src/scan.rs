//! `PartitionScanExec`: reads a table's partitions when executed, as streams. Its DataFusion
//! partitions share the work (6j): each strata partition is opened by one of them, and its segment
//! files, one at a time, by any of them, so that a columnstore table of fewer partitions than
//! cores is read on as many cores.

use std::collections::{BTreeSet, VecDeque};
use std::fmt;
use std::mem;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::Context;
use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::internal_err;
use datafusion::common::utils::get_available_parallelism;
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_optimizer::pruning::PruningPredicate;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use futures::{TryStreamExt, stream};
use tokio::sync::Notify;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Client, Row, RowStream};
use tracing::info;

use crate::cluster::{Cluster, NodePool, PartitionMap, qualified, quote_ident, schema_name};
use crate::hnsw::{self, Graph};
use crate::ivfflat::Lists;
use crate::memory::{Held, StreamMemory};
use crate::settings::LeafSettings;
use crate::stats::{RowGroupPruning, keep};
use crate::storage::{
    FileParts, Read, Segment, SegmentBatches, Storage, decode_parts, list_segments, plan,
};
use crate::table::external;
use crate::txn::{Snapshots, Tx, TxBlock};
use crate::types::{PgType, TableDef, rows_to_batch};
use crate::vector::Metric;
use crate::worker::{Remote, RemoteJoin, RemoteRead};

pub type SegmentRows = Box<dyn Fn(RecordBatch) -> anyhow::Result<RecordBatch> + Send + Sync>;

/// What every partition read of one scan shares.
pub struct Scan {
    pub def: Arc<TableDef>,
    /// What the scan produces, and the Postgres types of the hot-row query's columns.
    pub schema: SchemaRef,
    pub types: Vec<PgType>,
    /// How the aggregator reads the partitions' segment files.
    pub segments: Arc<SegmentScan>,
    /// The same, as the worker beside a partition's leaf reads them instead (D50); `None` when
    /// the aggregator reads them itself.
    pub remote: Option<Remote>,
    /// The hot-row query, with RELATION standing for the partition's table and SCHEMA for its
    /// schema.
    pub hot_sql: String,
    /// The pushed-down WHERE clause, for the log.
    pub pushed: String,
    /// The leaves return partial aggregates rather than rows (L5e).
    pub partial: bool,
    pub partitions: Vec<usize>,
    /// The map `partitions` were routed with, which the guard checks the leaves against.
    pub map: Arc<PartitionMap>,
    /// The statement's snapshots; `None` in a transaction block, whose leaf transactions have
    /// theirs.
    pub snapshots: Option<Arc<Snapshots>>,
    /// The pgvector parameters the client set, for the leaf transactions the reads run in.
    pub settings: Option<Arc<LeafSettings>>,
    pub cluster: Arc<Cluster>,
    /// The other tables a pushed-down join reads along with `def` (join.rs).
    pub joined: Vec<Arc<TableDef>>,
    /// The views the query reads the tables through (D63), checked with them.
    pub views: Vec<(String, i64)>,
    /// A co-located join the workers run, in place of `hot_sql` (D52).
    pub join: Option<JoinRead>,
    /// The user's types as the statement sees them, which the enums' keys the leaves and
    /// segments hold get their labels by (enums::labeled): the reads run in tasks of their own.
    pub enums: Arc<crate::udt::Types>,
}

/// A co-located join of tables with columnstore ones among them, which the worker beside each
/// partition's leaf runs (D52): each table's hot rows and segment list are read here, in the
/// partition's transaction, and sent along.
pub struct JoinRead {
    pub tables: Vec<JoinTable>,
    pub remote: RemoteJoin,
    /// The join's outputs the scan reads, in its order.
    pub selected: Vec<usize>,
}

/// A table of a JoinRead, in the order RemoteJoin has them.
pub struct JoinTable {
    pub def: Arc<TableDef>,
    /// `SELECT <the columns read> FROM SCHEMA.<table> WHERE <the filters the leaves apply>`.
    pub hot_sql: String,
    /// The columns read, and their Postgres types.
    pub schema: SchemaRef,
    pub types: Vec<PgType>,
    /// The whole table's schema, and what rules out its segments.
    pub table_schema: SchemaRef,
    pub predicate: Option<PruningPredicate>,
}

/// How a partition's segment files become rows of a scan: on the aggregator, or on the worker
/// beside the partition's leaf, which builds one from what the aggregator sends it (worker.rs).
pub struct SegmentScan {
    pub def: Arc<TableDef>,
    /// The whole table's schema, which segment bounds are stored against.
    pub table_schema: SchemaRef,
    /// The table columns decoded from segments, and the decoded schema.
    pub projection: Vec<usize>,
    pub schema: SchemaRef,
    /// Turns decoded segment rows into rows of the scan; `None` when they already are.
    pub rows: Option<SegmentRows>,
    pub predicate: Option<PruningPredicate>,
    /// A top-k that segments with a graph answer from it (D49).
    pub ann: Option<Ann>,
    pub storage: Arc<Storage>,
}

/// `ORDER BY <column> <metric> query LIMIT fetch`, as a segment's graph answers it: the rows of
/// the `ef` nearest it finds, the first `fetch` of them, as pgvector's index scan with
/// `hnsw.ef_search = ef` returns them to a LIMIT; or a segment's lists (ivfflat.rs), those of
/// the vectors in the `probes` nearest lists, as pgvector's with `ivfflat.probes = probes`. A
/// segment with both answers from its graph, as pgvector's planner would pick either.
pub struct Ann {
    /// The graph's (hnsw::key); the lists' is hnsw::lists_of it.
    pub key: String,
    pub metric: Metric,
    pub query: Vec<f32>,
    /// 0: graphs are not used (an iterative scan with filters).
    pub ef: usize,
    /// 0: lists are not used.
    pub probes: usize,
    /// ivfflat.max_probes for an iterative scan; 0 without one.
    pub max_probes: usize,
    pub fetch: usize,
}

/// Placeholders in `Scan::hot_sql`. No SQL text a filter becomes can hold them: Postgres strings
/// cannot hold NUL. `{relation}` could, and a literal spelled so was replaced with the table.
pub const RELATION: &str = "\0relation\0";
pub const SCHEMA: &str = "\0schema\0";

pub struct PartitionScanExec {
    scan: Arc<Scan>,
    /// The streams of the execution under way: executing a stream it already has begins another
    /// (a join may execute its input again).
    work: Mutex<Option<Arc<Work>>>,
    properties: Arc<PlanProperties>,
}

impl PartitionScanExec {
    pub fn new(scan: Scan) -> Self {
        // A columnstore table's segment files are shared out among more streams than it has
        // partitions, up to DataFusion's default target_partitions, the aggregator's (main.rs).
        // A join the workers run reads a partition as a whole (D52); a rowstore partition is one
        // query.
        let streams = if scan.def.columnstore && scan.join.is_none() {
            scan.partitions.len().max(get_available_parallelism())
        } else {
            scan.partitions.len()
        };
        let properties = PlanProperties::new(
            EquivalenceProperties::new(scan.schema.clone()),
            Partitioning::UnknownPartitioning(streams),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        if let Some(snapshots) = &scan.snapshots {
            snapshots.plan(&scan.partitions);
        }
        Self {
            scan: Arc::new(scan),
            work: Mutex::new(None),
            properties: Arc::new(properties),
        }
    }

    fn streams(&self) -> usize {
        self.properties.partitioning.partition_count()
    }

    /// The work stream `stream` takes part in.
    fn work(&self, stream: usize) -> Arc<Work> {
        let mut current = self.work.lock().expect("never poisoned");
        let fresh = current.as_ref().is_none_or(|work| {
            mem::replace(
                &mut work.executed.lock().expect("never poisoned")[stream],
                true,
            )
        });
        if fresh {
            let work = Arc::new(Work::new(&self.scan, self.streams()));
            work.executed.lock().expect("never poisoned")[stream] = true;
            *current = Some(work);
        }
        current.clone().expect("set above")
    }
}

/// What the streams of one execution of a scan share: the strata partitions not yet opened, and
/// the segment files of those opened, which any stream reads.
struct Work {
    queue: Mutex<Queue>,
    /// Told when segment files are added, or a partition is opened.
    ready: Notify,
    executed: Mutex<Vec<bool>>,
    log: Arc<ScanLog>,
}

struct Queue {
    partitions: VecDeque<usize>,
    files: VecDeque<Files>,
    /// Partitions being opened, whose segment files are yet to come.
    opening: usize,
}

/// Segment files of a partition, read by one stream.
struct Files {
    partition: usize,
    segments: Vec<Segment>,
}

enum Take {
    Partition(usize),
    Files(Files),
    Wait,
    Done,
}

impl Work {
    fn new(scan: &Scan, streams: usize) -> Self {
        Self {
            queue: Mutex::new(Queue {
                partitions: scan.partitions.iter().copied().collect(),
                files: VecDeque::new(),
                opening: 0,
            }),
            ready: Notify::new(),
            executed: Mutex::new(vec![false; streams]),
            log: Arc::new(ScanLog::new(scan, streams)),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Queue> {
        self.queue.lock().expect("never poisoned")
    }

    /// Partitions first: opening one starts its leaf query, and lists the files other streams
    /// read meanwhile.
    async fn take(&self) -> Take {
        loop {
            let ready = self.ready.notified();
            tokio::pin!(ready);
            // Before looking: a notice between the look and the wait is not lost.
            ready.as_mut().enable();
            let take = {
                let mut queue = self.lock();
                if let Some(p) = queue.partitions.pop_front() {
                    queue.opening += 1;
                    Take::Partition(p)
                } else if let Some(files) = queue.files.pop_front() {
                    Take::Files(files)
                } else if queue.opening > 0 {
                    Take::Wait
                } else {
                    Take::Done
                }
            };
            match take {
                Take::Wait => ready.await,
                take => return take,
            }
        }
    }

    /// The segment files of a partition opened, one stream's work each; `None` when the
    /// partition will list none (a read dropped or failed while opening it).
    fn opened(&self, files: Option<Files>) {
        let mut queue = self.lock();
        queue.opening -= 1;
        if let Some(Files {
            partition,
            segments,
        }) = files
        {
            queue
                .files
                .extend(segments.into_iter().map(|segment| Files {
                    partition,
                    segments: vec![segment],
                }));
        }
        drop(queue);
        self.ready.notify_waiters();
    }
}

impl fmt::Debug for PartitionScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PartitionScanExec")
            .field("table", &self.scan.def.name)
            .finish()
    }
}

impl DisplayAs for PartitionScanExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "PartitionScanExec: table={}, partitions={:?}, pushed={}, partial={}",
            self.scan.def.name, self.scan.partitions, self.scan.pushed, self.scan.partial
        )
    }
}

impl ExecutionPlan for PartitionScanExec {
    fn name(&self) -> &str {
        "PartitionScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return internal_err!("PartitionScanExec has no children");
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let config = context.session_config();
        let work = self.work(partition);
        let read = PartitionRead {
            scan: self.scan.clone(),
            partition: None,
            opening: false,
            work: work.clone(),
            block: config.get_extension::<TxBlock>(),
            batch_rows: config.batch_size(),
            stage: Stage::Next,
            pending: VecDeque::new(),
            memory: StreamMemory::of(config).map_err(external)?,
            settings: crate::settings::worker_settings(config.options()),
            stats: PartitionStats {
                log: work.log.clone(),
                hot_rows: 0,
                segments: 0,
                skipped: 0,
                remote: BTreeSet::new(),
                files: 0,
                read: SegmentStats::default(),
                shared: 0,
                discarded: 0,
            },
        };
        let cluster = self.scan.cluster.clone();
        let batches = stream::try_unfold(read, PartitionRead::next).map_err(move |(e, p)| {
            external(match p {
                Some(p) => cluster.pool_of(p).blame(e),
                None => e,
            })
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.scan.schema.clone(),
            batches,
        )))
    }
}

/// One stream of a scan, advanced one batch at a time: it opens partitions and reads segment files
/// as the scan's Work has them. Nothing happens until the first poll: operators such as a hash
/// join execute their probe side early but poll it only after the build side is done, and a query
/// sent early would hold a connection the build side needs.
struct PartitionRead {
    scan: Arc<Scan>,
    /// The partition being read, opened or of the files being read.
    partition: Option<usize>,
    /// The partition is being opened: its files are not yet in `work`.
    opening: bool,
    work: Arc<Work>,
    block: Option<Arc<TxBlock>>,
    batch_rows: usize,
    stage: Stage,
    /// Batches ready to be returned before the next stage advances.
    pending: VecDeque<RecordBatch>,
    memory: Arc<StreamMemory>,
    /// The session's parameters, which a worker's read is in.
    settings: std::collections::HashMap<String, String>,
    stats: PartitionStats,
}

enum Stage {
    /// Taking the next partition or files from the scan's Work.
    Next,
    /// Streaming hot rows inside the partition's own snapshot transaction.
    Heap(HotRows),
    /// Segment files are immutable, so they are read outside the snapshot transaction.
    Segments(SegmentRead),
    /// By the worker beside the partition's leaf (D50).
    Remote(RemoteRead),
    Done,
}

impl Drop for PartitionRead {
    // A read cut short (a LIMIT met) still counts what it read so far.
    fn drop(&mut self) {
        // Dropped or failed while opening: the other streams wait for no files of it.
        if self.opening {
            self.work.opened(None);
        }
        match &self.stage {
            Stage::Segments(read) => self.stats.read.add(&read.stats),
            // As the worker last reported them (RemoteRead).
            Stage::Remote(RemoteRead {
                stats: Some(stats), ..
            }) => self.stats.read.add(stats),
            _ => {}
        }
    }
}

impl PartitionRead {
    /// The next batch, or the error with the partition it concerns.
    async fn next(mut self) -> Result<Option<(RecordBatch, Self)>, (anyhow::Error, Option<usize>)> {
        match self.advance().await {
            Ok(Some(batch)) => Ok(Some((batch, self))),
            Ok(None) => Ok(None),
            Err(e) => Err((e, self.partition)),
        }
    }

    async fn advance(&mut self) -> anyhow::Result<Option<RecordBatch>> {
        loop {
            if let Some(batch) = self.pending.pop_front() {
                return Ok(Some(crate::enums::labeled(batch, &self.scan.enums)?));
            }
            self.stage = match mem::replace(&mut self.stage, Stage::Done) {
                Stage::Next => match self.work.take().await {
                    Take::Partition(p) => {
                        self.partition = Some(p);
                        self.opening = true;
                        self.start(p).await?
                    }
                    Take::Files(files) => self.segments(files).await?,
                    Take::Wait => unreachable!("Work::take waits"),
                    Take::Done => Stage::Done,
                },
                Stage::Heap(mut hot) => {
                    let mut chunk = Vec::with_capacity(self.batch_rows);
                    while chunk.len() < self.batch_rows {
                        match hot.next().await? {
                            Some(row) => chunk.push(row),
                            None => break,
                        }
                    }
                    if !chunk.is_empty() {
                        self.push_rows(&chunk)?;
                    }
                    if hot.ended {
                        // Read only, so a rollback ends it as a commit would: HotRows does it in
                        // the background, where a read dropped meanwhile cannot interrupt it and
                        // close the connection.
                        drop(hot);
                        Stage::Next
                    } else {
                        Stage::Heap(hot)
                    }
                }
                Stage::Segments(mut read) => match read.next().await? {
                    Some(batch) => {
                        self.pending.push_back(batch);
                        Stage::Segments(read)
                    }
                    None => {
                        self.stats.read.add(&read.stats);
                        Stage::Next
                    }
                },
                Stage::Remote(mut read) => match read.next().await? {
                    Some(batch) => {
                        self.pending.push_back(batch);
                        Stage::Remote(read)
                    }
                    None => {
                        if let Some(stats) = &read.stats {
                            self.stats.read.add(stats);
                        }
                        Stage::Next
                    }
                },
                Stage::Done => return Ok(None),
            };
        }
    }

    /// Hands the segment files of the partition opened to the scan's streams.
    fn opened(&mut self, segments: Vec<Segment>) {
        let partition = self.partition.expect("a partition opened");
        self.opening = false;
        self.work.opened(Some(Files {
            partition,
            segments,
        }));
    }

    /// Reads `files` here, or has the worker beside the partition's leaf read them (D50): in
    /// one request, which streams back the rows the worker made of them.
    async fn segments(&mut self, files: Files) -> anyhow::Result<Stage> {
        let Files {
            partition,
            segments,
        } = files;
        self.partition = Some(partition);
        self.stats.files += 1;
        let scan = &self.scan;
        let leaf = &scan.cluster.leaves[scan.cluster.leaf_of(partition)];
        if let (Some(remote), Some(worker)) = (&scan.remote, &leaf.worker) {
            let read = worker
                .read(
                    remote,
                    partition,
                    &segments,
                    self.batch_rows,
                    scan.schema.clone(),
                    scan.cluster.local(),
                    &self.settings,
                )
                .await?;
            if read.remote() {
                self.stats.remote.insert(partition);
            }
            return Ok(Stage::Remote(read));
        }
        Ok(Stage::Segments(SegmentRead::new(
            scan.segments.clone(),
            segments,
            self.memory.clone(),
            self.batch_rows,
        )))
    }

    /// Opens partition `p`: its segment list goes to the scan's Work, and its hot rows are read
    /// here.
    async fn start(&mut self, p: usize) -> anyhow::Result<Stage> {
        let scan = self.scan.clone();
        if let Some(join) = &scan.join {
            return self.join(join, p).await;
        }
        let sql = scan
            .hot_sql
            .replace(RELATION, &qualified(p, &scan.def.name))
            .replace(SCHEMA, &quote_ident(&schema_name(p)));
        let block = self.block.clone();
        match &block {
            // The block's partitions on this leaf share one connection. Reading every hot row
            // before returning any means no half-read result holds that connection while the
            // consumer polls another partition.
            Some(block) => {
                let guard = scan
                    .cluster
                    .guard(&scan.def, &scan.map)
                    .and(&scan.joined)
                    .and_views(&scan.views);
                let tx = block.leaf(scan.cluster.leaf_of(p), &guard, &[p]).await?;
                // The read that fails ends in its turn, before the next read gets its echo.
                let turn = tx.reading().await;
                let read = async {
                    let segments = columnstore_segments(&scan, tx.client(), p).await?;
                    set_leaf_settings(&scan, tx.client()).await?;
                    let rows = tx.client().query_typed(sql.as_str(), &[]).await?;
                    anyhow::Ok((segments, rows))
                };
                let (segments, rows) = read.await?;
                drop(turn);
                let segments = self.prune(segments)?;
                self.opened(segments);
                for chunk in rows.chunks(self.batch_rows) {
                    self.push_rows(chunk)?;
                }
                Ok(Stage::Next)
            }
            // In a task of its own: a read dropped halfway through (a LIMIT another partition
            // met first) would drop the transaction mid-BEGIN and close its connection. The task
            // runs to the end instead, and HotRows pools the connection again (D14).
            None => {
                if let Some(stage) = self.shared(p, &sql).await? {
                    return Ok(stage);
                }
                let (hot, segments) = tokio::spawn(open(scan.clone(), p, sql)).await??;
                let segments = self.prune(segments)?;
                self.opened(segments);
                Ok(Stage::Heap(hot))
            }
        }
    }

    /// Reads a rowstore partition in a transaction it shares with the statement's other reads on
    /// its leaf, when the statement reads several partitions, with a condition or for a partial
    /// aggregate, and this one has at most SHARED_ROWS rows (D42). Its own transaction cost the
    /// leaf five statements besides the query: most of what a short read costs there. The reads
    /// on a leaf share its connection, so each reads all its rows at once, and at most SHARED_ROWS
    /// and one: more means a large read, which goes to a transaction of its own, streaming in
    /// parallel with the others (`None`). So does a query that failed here, as the transaction is
    /// then aborted and the other reads in it fail with 25P02: its own transaction reports the
    /// error as a read would. Beginning the shared transaction or locking in it fails as beginning
    /// its own would (a partition moved, no free connection), and so reports that: trying its own
    /// then would wait for a connection twice.
    async fn shared(&mut self, p: usize, sql: &str) -> anyhow::Result<Option<Stage>> {
        let scan = self.scan.clone();
        let Some(snapshots) = &scan.snapshots else {
            return Ok(None);
        };
        // A rowstore read with no condition reads its whole partition: trying would read part of
        // it twice. A columnstore read costs its own transaction little beside decoding segments,
        // and in a shared one waited for the other scans' leaf queries: TPC-H, whose large tables
        // are columnstore, was 5% slower.
        if scan.def.columnstore || (!scan.partial && scan.pushed.is_empty()) {
            return Ok(None);
        }
        let guard = scan
            .cluster
            .guard(&scan.def, &scan.map)
            .and(&scan.joined)
            .and_views(&scan.views);
        let Some(read) = snapshots.read_shared(p, &scan.partitions, &guard).await? else {
            return Ok(None);
        };
        crate::txn::pausepoint("scan_opened").await;
        set_leaf_settings(&scan, read.tx().client()).await?;
        let limited = format!("SELECT * FROM ({sql}) AS hot LIMIT {}", SHARED_ROWS + 1);
        let rows = match read.tx().client().query_typed(limited.as_str(), &[]).await {
            Ok(rows) => rows,
            Err(e) => {
                info!(
                    error = format!("{e:#}"),
                    partition = p,
                    "shared read failed; reading in a transaction of its own"
                );
                return Ok(None);
            }
        };
        if rows.len() > SHARED_ROWS {
            self.stats.discarded += rows.len();
            return Ok(None);
        }
        // Rowstore: no segment files.
        self.opened(Vec::new());
        if !rows.is_empty() {
            self.push_rows(&rows)?;
        }
        self.stats.shared += 1;
        Ok(Some(Stage::Next))
    }

    /// Reads each table's hot rows and segment list in the partition's transaction, and has the
    /// worker beside its leaf join them (D52).
    async fn join(&mut self, join: &JoinRead, p: usize) -> anyhow::Result<Stage> {
        let scan = self.scan.clone();
        let leaf = scan.cluster.leaf_of(p);
        let worker = scan.cluster.leaves[leaf]
            .worker
            .as_ref()
            .context("a join for the workers, on a leaf without one")?;
        let read = match &self.block {
            Some(block) => {
                let guard = scan
                    .cluster
                    .guard(&scan.def, &scan.map)
                    .and(&scan.joined)
                    .and_views(&scan.views);
                let tx = block.leaf(leaf, &guard, &[p]).await?;
                let _turn = tx.reading().await;
                join_inputs(join, tx.client(), p).await?
            }
            // In a task of its own, as `open`.
            None => tokio::spawn(open_join(scan.clone(), p)).await??,
        };
        // The worker reads the segment files along with the join.
        self.opened(Vec::new());
        let mut inputs = Vec::with_capacity(read.len());
        for (table, (rows, segments)) in join.tables.iter().zip(read) {
            self.stats.hot_rows += rows.len();
            let segments = self.kept(
                table.predicate.as_ref(),
                &table.table_schema,
                &table.def,
                segments,
            )?;
            let batches = rows
                .chunks(self.batch_rows)
                .map(|chunk| rows_to_batch(table.schema.clone(), &table.types, chunk))
                .collect::<anyhow::Result<Vec<_>>>()?;
            inputs.push((batches, segments));
        }
        let read = worker
            .join(
                &join.remote,
                p,
                inputs,
                &join.selected,
                self.batch_rows,
                scan.schema.clone(),
                scan.cluster.local(),
                &self.settings,
            )
            .await?;
        if read.remote() {
            self.stats.remote.insert(p);
        }
        Ok(Stage::Remote(read))
    }

    /// The segments that the scan filters cannot rule out.
    fn prune(&mut self, segments: Vec<Segment>) -> anyhow::Result<Vec<Segment>> {
        let scan = self.scan.segments.clone();
        self.kept(
            scan.predicate.as_ref(),
            &scan.table_schema,
            &scan.def,
            segments,
        )
    }

    /// The segments of a table of `table_schema` that `predicate` cannot rule out.
    fn kept(
        &mut self,
        predicate: Option<&PruningPredicate>,
        table_schema: &SchemaRef,
        def: &TableDef,
        segments: Vec<Segment>,
    ) -> anyhow::Result<Vec<Segment>> {
        let keep = match predicate {
            Some(predicate) => keep(predicate, table_schema, &def.attnums(), &segments)?,
            None => vec![true; segments.len()],
        };
        let listed = segments.len();
        self.stats.segments += listed;
        let kept: Vec<Segment> = segments
            .into_iter()
            .zip(keep)
            .filter_map(|(segment, keep)| keep.then_some(segment))
            .collect();
        // Per call: a join's partition read prunes each of its tables'.
        self.stats.skipped += listed - kept.len();
        Ok(kept)
    }

    fn push_rows(&mut self, rows: &[Row]) -> anyhow::Result<()> {
        self.stats.hot_rows += rows.len();
        let batch = rows_to_batch(self.scan.schema.clone(), &self.scan.types, rows)?;
        self.pending.push_back(batch);
        Ok(())
    }
}

/// One snapshot for the segment list and the heap: a flush moves rows between them in one
/// transaction, so every row is read exactly once. It is the statement's on the partition's leaf
/// when the statement reads other partitions too (D25).
async fn open(scan: Arc<Scan>, p: usize, sql: String) -> anyhow::Result<(HotRows, Vec<Segment>)> {
    let guard = scan
        .cluster
        .guard(&scan.def, &scan.map)
        .and(&scan.joined)
        .and_views(&scan.views);
    let (leaf, snapshot) = match &scan.snapshots {
        Some(snapshots) => snapshots.of(p).await?,
        None => (scan.cluster.leaf_of(p), None),
    };
    let node = &scan.cluster.leaves[leaf].pool;
    let tag = scan.snapshots.as_ref().map(|s| s.tag);
    let tx = Tx::begin_snapshot(node, snapshot, &guard, &[p], tag).await?;
    // A check holds the scan here, its tables locked and its snapshot taken, while a DROP TABLE
    // is issued (concurrency suite).
    crate::txn::pausepoint("scan_opened").await;
    let segments = columnstore_segments(&scan, tx.client(), p).await?;
    set_leaf_settings(&scan, tx.client()).await?;
    // Unprepared: preparing first costs a round trip to the leaf, and closing the statement a
    // message, for a statement sent once.
    let no_params: [(&(dyn ToSql + Sync), Type); 0] = [];
    let rows = tx.client().query_typed_raw(sql.as_str(), no_params).await?;
    let hot = HotRows::new(rows, tx, node.clone());
    Ok((hot, segments))
}

/// A join's tables in a transaction of their own, as `open` reads a table's.
async fn open_join(scan: Arc<Scan>, p: usize) -> anyhow::Result<Vec<(Vec<Row>, Vec<Segment>)>> {
    let join = scan.join.as_ref().expect("a scan of a join");
    let guard = scan
        .cluster
        .guard(&scan.def, &scan.map)
        .and(&scan.joined)
        .and_views(&scan.views);
    let (leaf, snapshot) = match &scan.snapshots {
        Some(snapshots) => snapshots.of(p).await?,
        None => (scan.cluster.leaf_of(p), None),
    };
    let node = &scan.cluster.leaves[leaf].pool;
    let tag = scan.snapshots.as_ref().map(|s| s.tag);
    let tx = Tx::begin_snapshot(node, snapshot, &guard, &[p], tag).await?;
    let inputs = join_inputs(join, tx.client(), p).await;
    let ended = tx.rollback().await;
    let inputs = inputs?;
    ended?;
    Ok(inputs)
}

/// Each table's hot rows and, for a columnstore table, segment list, from one snapshot: a flush
/// moves rows between them in one transaction.
async fn join_inputs(
    join: &JoinRead,
    tx: &Client,
    p: usize,
) -> anyhow::Result<Vec<(Vec<Row>, Vec<Segment>)>> {
    let schema = quote_ident(&schema_name(p));
    let mut inputs = Vec::with_capacity(join.tables.len());
    for table in &join.tables {
        let segments = if table.def.columnstore {
            list_segments(tx, &table.def.name, p).await?
        } else {
            Vec::new()
        };
        let sql = table.hot_sql.replace(SCHEMA, &schema);
        let rows = tx.query_typed(sql.as_str(), &[]).await?;
        inputs.push((rows, segments));
    }
    Ok(inputs)
}

/// The pgvector parameters the client set, for the rest of the leaf transaction (D48).
async fn set_leaf_settings(scan: &Scan, tx: &Client) -> anyhow::Result<()> {
    if let Some(sql) = scan.settings.as_ref().and_then(|s| s.sql()) {
        tx.batch_execute(&sql).await?;
    }
    Ok(())
}

async fn columnstore_segments(scan: &Scan, tx: &Client, p: usize) -> anyhow::Result<Vec<Segment>> {
    if !scan.def.columnstore {
        return Ok(Vec::new());
    }
    let mut segments = list_segments(tx, &scan.def.name, p).await?;
    // A graph answers while its index exists, as the index answers for the hot rows: from the
    // same snapshot. DROP INDEX leaves graphs behind, until their segments are compacted.
    if scan.segments.ann.is_some() {
        let indexes = hnsw::indexes(tx, &qualified(p, &scan.def.name)).await?;
        let live: Vec<String> = indexes.iter().map(hnsw::Index::key).collect();
        for segment in &mut segments {
            segment.ann.retain(|key| live.contains(key));
        }
    }
    Ok(segments)
}

/// What reading segments took: files `read`, which is lower when a LIMIT stops the scan early and
/// 0 when no column is read (`count(*)`), of those how many only in the rows their graph found
/// (`searched`, D49) and how many the segment cache had all that was read of (`cached`); of
/// the files read with filters, their `row_groups` and those `row_groups_skipped` by their
/// statistics (D34); the `bytes` read of them (footers and the column chunks read, storage::Read),
/// of which `downloaded` in `requests` GETs. A worker sends its own back after the rows
/// (worker.rs).
#[derive(Clone, PartialEq, prost::Message)]
pub struct SegmentStats {
    #[prost(uint64, tag = "1")]
    pub read: u64,
    #[prost(uint64, tag = "2")]
    pub cached: u64,
    #[prost(uint64, tag = "3")]
    pub searched: u64,
    #[prost(uint64, tag = "4")]
    pub row_groups: u64,
    #[prost(uint64, tag = "5")]
    pub row_groups_skipped: u64,
    #[prost(uint64, tag = "6")]
    pub bytes: u64,
    #[prost(uint64, tag = "7")]
    pub downloaded: u64,
    #[prost(uint64, tag = "8")]
    pub requests: u64,
}

impl SegmentStats {
    pub fn add(&mut self, other: &SegmentStats) {
        self.read += other.read;
        self.cached += other.cached;
        self.searched += other.searched;
        self.row_groups += other.row_groups;
        self.row_groups_skipped += other.row_groups_skipped;
        self.bytes += other.bytes;
        self.downloaded += other.downloaded;
        self.requests += other.requests;
    }
}

/// A partition's segment files read one batch at a time, by the aggregator or a worker.
pub struct SegmentRead {
    scan: Arc<SegmentScan>,
    rest: std::vec::IntoIter<Segment>,
    /// The file being decoded, a batch at a time: decoding all of it at once held each
    /// partition's whole segment in memory (T8).
    batches: Option<SegmentBatches>,
    memory: Arc<StreamMemory>,
    /// For the file being decoded.
    held: Held,
    batch_rows: usize,
    pub stats: SegmentStats,
}

impl SegmentRead {
    pub fn new(
        scan: Arc<SegmentScan>,
        segments: Vec<Segment>,
        memory: Arc<StreamMemory>,
        batch_rows: usize,
    ) -> Self {
        Self {
            scan,
            rest: segments.into_iter(),
            batches: None,
            memory,
            held: Held::default(),
            batch_rows,
            stats: SegmentStats::default(),
        }
    }

    pub async fn next(&mut self) -> anyhow::Result<Option<RecordBatch>> {
        loop {
            if let Some(batches) = &mut self.batches {
                match batches.next() {
                    Some(batch) => {
                        let batch = batch?;
                        return Ok(Some(match &self.scan.rows {
                            Some(map) => map(batch)?,
                            None => batch,
                        }));
                    }
                    None => {
                        self.batches = None;
                        self.held = Held::default();
                    }
                }
            }
            let Some(mut segment) = self.rest.next() else {
                return Ok(None);
            };
            if let Some(found) = self.search(&segment).await? {
                if found.is_empty() {
                    continue;
                }
                segment.deleted = all_but(segment.rows as usize, &found);
            }
            let scan = &self.scan;
            let columns: Vec<_> = scan
                .projection
                .iter()
                .map(|&i| &scan.def.columns[i])
                .collect();
            let attnums = scan.def.attnums();
            let mut pruning = scan.predicate.as_ref().map(|predicate| RowGroupPruning {
                predicate,
                schema: &scan.table_schema,
                attnums: &attnums,
                groups: 0,
                skipped: 0,
            });
            // `SELECT count(*)` reads no column: the metadata has the row count. Otherwise the
            // file's footer, and of the row groups its statistics keep, the column chunks read.
            let batches = if columns.is_empty() {
                decode_parts(
                    None,
                    Bytes::new(),
                    &scan.schema,
                    &columns,
                    segment.rows as usize,
                    segment.deleted,
                    self.batch_rows,
                )?
            } else {
                self.stats.read += 1;
                let size = segment.bytes as u64;
                let mut read = Read::default();
                let metadata = scan
                    .storage
                    .metadata(&segment.path, size, &mut read)
                    .await?;
                let plan = plan(metadata, &columns, pruning.as_mut())?;
                let ranges = plan.ranges();
                let length: u64 = ranges.iter().map(|r| r.end - r.start).sum();
                self.held = self.memory.wait(length as usize).await?;
                let parts = scan
                    .storage
                    .read_parts(&segment.path, &ranges, &mut read)
                    .await?;
                self.stats.cached += u64::from(read.downloaded == 0);
                self.stats.bytes += read.bytes;
                self.stats.downloaded += read.downloaded;
                self.stats.requests += read.requests;
                decode_parts(
                    Some(plan),
                    FileParts::new(size, &ranges, parts),
                    &scan.schema,
                    &columns,
                    segment.rows as usize,
                    segment.deleted,
                    self.batch_rows,
                )?
            };
            if let Some(pruning) = pruning {
                self.stats.row_groups += pruning.groups as u64;
                self.stats.row_groups_skipped += pruning.skipped as u64;
            }
            self.batches = Some(batches);
        }
    }

    /// The rows of `segment` its graph, or else its lists, find for the scan's top-k, if it has
    /// them and they have an answer; the rest of the segment is not read.
    async fn search(&mut self, segment: &Segment) -> anyhow::Result<Option<Vec<u32>>> {
        let Some(ann) = &self.scan.ann else {
            return Ok(None);
        };
        let lists = hnsw::lists_of(&ann.key);
        let found = if ann.ef > 0 && segment.ann.contains(&ann.key) {
            let file = hnsw::object(&segment.path, &ann.key);
            let (bytes, _) = self.scan.storage.get(&file).await?;
            let graph = Graph::read(bytes, ann.metric)?;
            graph
                .search(&ann.query, ann.ef, &segment.deleted)
                .map(|mut found| {
                    found.truncate(ann.fetch);
                    found
                })
        } else if ann.probes > 0 && segment.ann.contains(&lists) {
            let file = hnsw::object(&segment.path, &lists);
            let (bytes, _) = self.scan.storage.get(&file).await?;
            let lists = Lists::read(bytes, ann.metric)?;
            let iterative = (ann.max_probes > 0).then_some(ann.max_probes);
            lists.search(
                &ann.query,
                ann.probes,
                iterative,
                ann.fetch,
                &segment.deleted,
            )
        } else {
            return Ok(None);
        };
        let Some(found) = found else {
            return Ok(None);
        };
        self.stats.searched += 1;
        Ok(Some(found))
    }
}

/// A deletion vector of `rows` rows that marks all but `kept`.
fn all_but(rows: usize, kept: &[u32]) -> Vec<u8> {
    let mut deleted = vec![0xff; rows.div_ceil(8)];
    if !rows.is_multiple_of(8) {
        // No bits past the last row: decode counts the marked ones.
        *deleted.last_mut().expect("rows") = (1 << (rows % 8)) - 1;
    }
    for &row in kept {
        deleted[row as usize / 8] &= !(1 << (row % 8));
    }
    deleted
}

/// Rows a query handed to `release` may still send before it is cancelled: a LIMIT pushed to the
/// leaf ends the query within these.
const RELEASE_DRAIN_ROWS: usize = 8192;
const RELEASE_TIMEOUT: Duration = Duration::from_secs(5);

/// The most rows a partition read takes in the statement's shared transaction on its leaf
/// (PartitionRead::shared). A larger read reads these again in its own: with a batch (8192), TPC-H
/// queries reading 150,000 rows of a rowstore table were 6% slower than without shared reads.
const SHARED_ROWS: usize = 1024;

/// A partition's hot-row query, streaming in its snapshot transaction. Dropped, at its end or
/// before (a LIMIT above the scan was met, another partition failed, the client cancelled), it
/// ends the query in the background and pools the connection again: closing it cost a new leaf
/// session for every partition a LIMIT cut short.
pub(crate) struct HotRows {
    /// `None` once released.
    query: Option<(Pin<Box<RowStream>>, Box<Tx>)>,
    node: NodePool,
    /// The stream returned its end or an error. A RowStream must not be polled after that: it
    /// then reports "connection closed".
    ended: bool,
}

impl HotRows {
    /// `rows` of a query running in `tx`, on a connection from `node`.
    pub(crate) fn new(rows: RowStream, tx: Tx, node: NodePool) -> Self {
        Self {
            query: Some((Box::pin(rows), Box::new(tx))),
            node,
            ended: false,
        }
    }

    /// Whether the query returned its last row.
    pub(crate) fn ended(&self) -> bool {
        self.ended
    }

    /// What the leaf raised running the query since this was last asked.
    pub(crate) async fn notices(&self) -> Vec<tokio_postgres::error::DbError> {
        match &self.query {
            Some((_, tx)) => crate::cluster::take_notices(tx.client()).await,
            None => Vec::new(),
        }
    }

    pub(crate) async fn next(&mut self) -> anyhow::Result<Option<Row>> {
        let (rows, _) = self.query.as_mut().expect("a running query");
        let row = rows.try_next().await;
        self.ended = !matches!(row, Ok(Some(_)));
        Ok(row?)
    }
}

impl Drop for HotRows {
    fn drop(&mut self) {
        // Outside a runtime the transaction is dropped open, which closes its connection.
        if let Some((rows, tx)) = self.query.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(release(rows, tx, self.ended, self.node.clone()));
        }
    }
}

/// Ends an abandoned query and rolls its transaction back, which pools the connection. The rest of
/// a short result is read and dropped; a longer query is cancelled. A cancel that reached the
/// backend after the next statement began would cancel that one instead, so the rollback waits
/// until the backend has the cancel: then the query either ends with 57014, or had ended already,
/// and Postgres drops a cancel that comes while it waits for a command. Anything else, or a
/// release that takes too long, closes the connection.
async fn release(mut rows: Pin<Box<RowStream>>, tx: Box<Tx>, ended: bool, node: NodePool) {
    let released = async move {
        if !ended {
            let mut left = RELEASE_DRAIN_ROWS;
            let finished = loop {
                match rows.try_next().await {
                    Ok(None) => break true,
                    Ok(Some(_)) if left > 0 => left -= 1,
                    Ok(Some(_)) => break false,
                    // The query failed by itself; nothing more comes.
                    Err(e) if e.as_db_error().is_some() => break true,
                    Err(e) => return Err(e.into()),
                }
            };
            if !finished {
                node.cancel(&tx.client().cancel_token()).await?;
                loop {
                    match rows.try_next().await {
                        Ok(Some(_)) => {}
                        Ok(None) => break,
                        Err(e) if e.code() == Some(&SqlState::QUERY_CANCELED) => break,
                        Err(e) => return Err(e.into()),
                    }
                }
            }
        }
        tx.rollback().await
    };
    let _ = tokio::time::timeout(RELEASE_TIMEOUT, released).await;
}

/// The scan's one log line, written when its last stream ends: the `streams` that read it and how
/// many of them read segment files (`parallel`),
/// `hot_rows` received from the leaves, `segments` the partitions have, `skipped` by their bounds,
/// how many partitions had a worker read theirs (`remote`, D50), what reading them took
/// (SegmentStats; a worker's as it last reported them); and how many partitions were
/// read in the statement's `shared` transaction on their leaf, and the rows such reads
/// `discarded` on finding a partition too large for it (D42).
struct ScanLog {
    table: String,
    partitions: Vec<usize>,
    pushed: String,
    partial: bool,
    streams: usize,
    parallel: AtomicUsize,
    remaining: AtomicUsize,
    hot_rows: AtomicUsize,
    segments: AtomicUsize,
    skipped: AtomicUsize,
    remote: Mutex<BTreeSet<usize>>,
    read: std::sync::Mutex<SegmentStats>,
    shared: AtomicUsize,
    discarded: AtomicUsize,
}

impl ScanLog {
    fn new(scan: &Scan, streams: usize) -> Self {
        Self {
            table: scan.def.name.clone(),
            partitions: scan.partitions.clone(),
            pushed: scan.pushed.clone(),
            partial: scan.partial,
            streams,
            parallel: AtomicUsize::new(0),
            remaining: AtomicUsize::new(streams),
            hot_rows: AtomicUsize::new(0),
            segments: AtomicUsize::new(0),
            skipped: AtomicUsize::new(0),
            remote: Mutex::default(),
            read: std::sync::Mutex::default(),
            shared: AtomicUsize::new(0),
            discarded: AtomicUsize::new(0),
        }
    }
}

/// One stream's share of the log. Reported on drop, which covers a stream that runs to the end
/// (its state drops before the stream ends, so before the client gets the result), one that
/// fails, and one cut short by a LIMIT.
struct PartitionStats {
    log: Arc<ScanLog>,
    hot_rows: usize,
    segments: usize,
    skipped: usize,
    /// The partitions whose files a worker read.
    remote: BTreeSet<usize>,
    /// Segment files (Files) read.
    files: usize,
    read: SegmentStats,
    shared: usize,
    discarded: usize,
}

impl Drop for PartitionStats {
    fn drop(&mut self) {
        let log = &self.log;
        log.hot_rows.fetch_add(self.hot_rows, Ordering::Relaxed);
        log.parallel
            .fetch_add(usize::from(self.files > 0), Ordering::Relaxed);
        log.segments.fetch_add(self.segments, Ordering::Relaxed);
        log.skipped.fetch_add(self.skipped, Ordering::Relaxed);
        log.remote
            .lock()
            .expect("the stats are never poisoned")
            .append(&mut self.remote);
        log.read
            .lock()
            .expect("the stats are never poisoned")
            .add(&self.read);
        log.shared.fetch_add(self.shared, Ordering::Relaxed);
        log.discarded.fetch_add(self.discarded, Ordering::Relaxed);
        if log.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            let read = log.read.lock().expect("the stats are never poisoned");
            info!(
                table = %log.table,
                partitions = ?log.partitions,
                pushed = %log.pushed,
                partial = log.partial,
                streams = log.streams,
                parallel = log.parallel.load(Ordering::Relaxed),
                hot_rows = log.hot_rows.load(Ordering::Relaxed),
                segments = log.segments.load(Ordering::Relaxed),
                skipped = log.skipped.load(Ordering::Relaxed),
                remote = log.remote.lock().expect("the stats are never poisoned").len(),
                searched = read.searched,
                read = read.read,
                cached = read.cached,
                row_groups = read.row_groups,
                row_groups_skipped = read.row_groups_skipped,
                bytes = read.bytes,
                downloaded = read.downloaded,
                requests = read.requests,
                shared = log.shared.load(Ordering::Relaxed),
                discarded = log.discarded.load(Ordering::Relaxed),
                "scan"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{deleted_count, is_deleted};

    // decode reads `rows - deleted_count` rows: a mark past the last row would cut the rows a
    // graph found short.
    #[test]
    fn a_graph_read_marks_every_row_but_those_found() {
        let deleted = all_but(10, &[1, 9]);
        assert_eq!(deleted_count(&deleted), 8);
        assert!(!is_deleted(&deleted, 1) && !is_deleted(&deleted, 9));
        assert!(
            (0..10)
                .filter(|r| ![1, 9].contains(r))
                .all(|r| is_deleted(&deleted, r))
        );
        assert_eq!(deleted_count(&all_but(16, &[])), 16);
    }
}
