//! Background work for columnstore tables: flushing hot rows into segments, compacting segments, and
//! deleting segment files that no metadata references.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use datafusion::arrow::array::{ArrayRef, RecordBatch};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, UnboundedMemoryPool};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::physical_expr::expressions::Column as ColumnExpr;
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet};
use datafusion::physical_plan::sorts::streaming_merge::StreamingMergeBuilder;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt, pin_mut};
use tokio_postgres::Client;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;
use tracing::{info, warn};

use crate::State;
use crate::cluster::{CatalogChanged, PartitionMoved, qualified, quote_ident, schema_name};
use crate::hnsw::{self, Builder, Index};
use crate::stats::{Bounds, BoundsBuilder};
use crate::storage::{
    SEGMENT_PREFIX, Segment, decode, deleted_count, list_segments, segment_key, try_lock_segments,
};
use crate::txn::Tx;
use crate::types::{PgType, TableDef, rows_to_batch};
use crate::vector::{Rows, is_vector};

/// A flush starts a new segment once the file it writes reaches this size. It holds that one file
/// in memory, and a scan holds the file of the segment each of its partitions reads, so the size
/// bounds both (T8: 1.25 million hot rows of a partition once took 725 MB to flush).
pub const SEGMENT_BYTES: usize = 16 << 20;
/// Hot rows a flush turns into one batch for the file.
const FLUSH_BATCH_ROWS: usize = 8192;
/// Rows of a Parquet row group, the unit a scan skips within a segment by its statistics (D34).
/// Parquet's default, a million, would make every flush of a partition one group; smaller groups
/// skip more finely, at the cost of a little compression and metadata.
pub const ROW_GROUP_ROWS: usize = 16384;

#[derive(Clone, Copy, Debug)]
pub struct FlushConfig {
    /// A partition is flushed once it holds at least this many hot rows.
    pub rows: i64,
    pub interval: Duration,
    /// Unreferenced segment files younger than this are left alone: a flush uploads its file
    /// before committing the metadata that references it.
    pub gc_grace: Duration,
    /// How often every partition is looked at for segments to compact.
    pub compact_interval: Duration,
    /// STRATA_PITR_RETENTION_MS: files nothing lists are kept this long too, for the milestones
    /// that may list them (pitr.rs).
    pub pitr_retention: Duration,
}

impl FlushConfig {
    /// How long GC keeps a file nothing lists.
    pub fn keep(&self) -> Duration {
        self.gc_grace.max(self.pitr_retention)
    }
}

pub async fn run(state: Arc<State>, config: FlushConfig) {
    let mut tick = tokio::time::interval(config.interval);
    let mut last_gc = Instant::now();
    let mut last_compact = Instant::now();
    let mut cycles = Streaks::default();
    let mut flushes = Partitions::default();
    let mut compactions = Partitions::default();
    let mut indexing = Partitions::default();
    loop {
        tick.tick().await;
        cycle(&state, Work::Flush(config.rows), &mut flushes, &mut cycles).await;
        if last_compact.elapsed() >= config.compact_interval {
            last_compact = Instant::now();
            cycle(&state, Work::Compact, &mut compactions, &mut cycles).await;
            cycle(&state, Work::Index, &mut indexing, &mut cycles).await;
        }
        if last_gc.elapsed() >= config.gc_grace / 2 {
            last_gc = Instant::now();
            if let Err(e) = collect_garbage(&state, config.keep()).await {
                warn!(error = format!("{e:#}"), "segment gc failed");
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Work {
    /// With the hot rows a partition must hold to be flushed.
    Flush(i64),
    Compact,
    /// Building the graphs segments lack.
    Index,
}

impl Work {
    fn name(self) -> &'static str {
        match self {
            Work::Flush(_) => "flush",
            Work::Compact => "compaction",
            Work::Index => "indexing",
        }
    }
}

/// What one kind of work keeps of each partition from cycle to cycle.
#[derive(Default)]
struct Partitions {
    failures: Streaks<(String, usize)>,
    /// Since when the work has found the partition's segment lock taken, each time.
    locked_out: HashMap<(String, usize), Instant>,
}

/// One cycle of `work`. A cycle fails as a whole when the catalog cannot be reloaded: with meta
/// down, every cycle.
async fn cycle(
    state: &State,
    work: Work,
    partitions: &mut Partitions,
    cycles: &mut Streaks<&'static str>,
) {
    let name = work.name();
    match each_partition(state, work, partitions).await {
        Ok(()) => {
            if let Some(streak) = cycles.succeeded(&name) {
                info!(failures = streak.failures, "{name} cycles succeed again");
            }
        }
        Err(e) => {
            if let Some(failures) = cycles.failed(name, Instant::now()) {
                warn!(failures, error = format!("{e:#}"), "{name} cycle failed");
            }
        }
    }
}

/// Reloads the catalog (D16) and does `work` on every partition of every columnstore table.
async fn each_partition(state: &State, work: Work, partitions: &mut Partitions) -> Result<()> {
    let name = work.name();
    let catalog = state.sync_catalog().await?;
    let defs = &catalog.0;
    if state.cluster.take_map_stale() {
        state.sync_map().await?;
    }
    let Partitions {
        failures: streaks,
        locked_out,
    } = partitions;
    streaks.retain(|(table, _)| defs.iter().any(|d| d.name == *table));
    locked_out.retain(|(table, _), _| defs.iter().any(|d| d.name == *table));
    let partitions = state.cluster.partition_count();
    let idle = idle(state, defs, work).await;
    for def in defs {
        if !def.columnstore {
            continue;
        }
        for p in 0..partitions {
            let key = (def.name.clone(), p);
            // One that failed or was locked out is looked at again, to say how that ended.
            if idle.contains(&(def.name.as_str(), p))
                && !streaks.failing.contains_key(&key)
                && !locked_out.contains_key(&key)
            {
                continue;
            }
            let wait = (locked_out.get(&key)).is_some_and(|since| since.elapsed() >= LOCKED_OUT);
            let done = match work {
                Work::Flush(threshold) => flush_partition(state, def, p, threshold, wait).await,
                Work::Compact => compact_partition(state, def, p, wait).await,
                Work::Index => index_partition(state, def, p).await.map(|()| true),
            };
            // A wait that timed out counts as the start of another stretch locked out: a block
            // holding the lock then holds up the partition's other writers, queued behind the
            // wait, for at most LOCK_WAIT every LOCKED_OUT.
            match done {
                Ok(false) if wait => {
                    locked_out.insert(key.clone(), Instant::now());
                }
                Ok(false) => {
                    locked_out.entry(key.clone()).or_insert_with(Instant::now);
                }
                Ok(true) => {
                    locked_out.remove(&key);
                }
                Err(_) => {}
            }
            match done {
                Ok(_) => {
                    if let Some(streak) = streaks.succeeded(&key) {
                        info!(
                            table = %def.name,
                            partition = p,
                            failures = streak.failures,
                            "{name} succeeds again"
                        );
                    }
                }
                // The table list was read before a concurrent DROP TABLE, or one that dropped and
                // created the table again: the next cycle reads the list anew.
                Err(e) if is_undefined_table(&e) || e.is::<CatalogChanged>() => break,
                // A rebalance moved the partition: the next cycle routes it with the new map.
                Err(e) if e.is::<PartitionMoved>() => continue,
                Err(e) => {
                    if let Some(failures) = streaks.failed(key, Instant::now()) {
                        warn!(
                            table = %def.name,
                            partition = p,
                            failures,
                            error = format!("{e:#}"),
                            "{name} failed"
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

/// The rows a page of a leaf's heap holds at most (MaxHeapTuplesPerPage), whatever their width.
const PAGE_ROWS: i64 = 291;

/// The partitions of the columnstore tables of `defs` with nothing for `work` to do, which one
/// query of each leaf tells: each partition otherwise takes round trips of its own every cycle. A
/// leaf that does not answer has none: the work itself then fails, and says so.
async fn idle<'d>(state: &State, defs: &'d [TableDef], work: Work) -> HashSet<(&'d str, usize)> {
    let tables: HashMap<&str, &TableDef> = (defs.iter())
        .filter(|d| d.columnstore)
        .map(|d| (d.name.as_str(), d))
        .collect();
    if tables.is_empty() {
        return HashSet::new();
    }
    let names: Vec<&str> = tables.keys().copied().collect();
    let map = state.cluster.map();
    let groups = map.group_by_leaf(0..map.len());
    let leaves = groups.iter().map(|(leaf, partitions)| {
        let (names, pool) = (&names, &state.cluster.leaves[*leaf].pool);
        async move {
            let client = pool.get().await?;
            let rows = match work {
                // A heap with fewer pages than its rows need is told from its size alone.
                Work::Flush(threshold) => {
                    let schemas: Vec<String> = partitions.iter().map(|&p| schema_name(p)).collect();
                    let ids: Vec<i32> = partitions.iter().map(|&p| p as i32).collect();
                    let bytes = (threshold + PAGE_ROWS - 1) / PAGE_ROWS * 8192;
                    client
                        .query(
                            "SELECT c.relname::text, s.id FROM pg_class c \
                             JOIN pg_namespace n ON n.oid = c.relnamespace \
                             JOIN unnest($1::text[], $2::int4[]) s(name, id) ON s.name = n.nspname \
                             WHERE c.relkind = 'r' AND c.relname = ANY($3::text[]) \
                             AND pg_relation_size(c.oid) >= $4",
                            &[&schemas, &ids, names, &bytes],
                        )
                        .await?
                }
                // What `to_compact` needs at least: a class's worth of small segments, or a row
                // deleted.
                Work::Compact => {
                    client
                        .query(
                            "SELECT table_name, partition FROM strata.segments \
                             WHERE table_name = ANY($1::text[]) GROUP BY 1, 2 \
                             HAVING count(*) FILTER (WHERE bytes < $2) >= $3 \
                             OR bool_or(deleted <> '')",
                            &[names, &(TIERS[TIERS.len() - 1] as i64), &(FANOUT as i64)],
                        )
                        .await?
                }
                Work::Index => {
                    client
                        .query(
                            "SELECT DISTINCT table_name, partition FROM strata.segments \
                             WHERE table_name = ANY($1::text[])",
                            &[names],
                        )
                        .await?
                }
            };
            let busy = rows.iter().map(|r| (r.get(0), r.get::<_, i32>(1) as usize));
            anyhow::Ok(busy.collect::<HashSet<(String, usize)>>())
        }
    });
    let busy = futures::future::join_all(leaves).await;
    let mut idle = HashSet::new();
    for ((_, partitions), busy) in groups.iter().zip(busy) {
        let Ok(busy) = busy else {
            continue;
        };
        for (&name, def) in &tables {
            let vectors = (def.arrow_schema().fields().iter()).any(|f| is_vector(f.data_type()));
            let never = matches!(work, Work::Index) && !vectors;
            for &p in partitions {
                if never || !busy.contains(&(name.to_owned(), p)) {
                    idle.insert((name, p));
                }
            }
        }
    }
    idle
}

fn is_undefined_table(e: &anyhow::Error) -> bool {
    e.downcast_ref::<tokio_postgres::Error>()
        .and_then(tokio_postgres::Error::code)
        == Some(&SqlState::UNDEFINED_TABLE)
}

/// Repeated failures of a node down for 20 s: logged as one warning per partition, not 200 (T10,
/// with flushes every 100 ms).
const REPEAT_WARNING: Duration = Duration::from_secs(60);

/// Runs of failures of the same work (a partition's flush, a flush cycle), logged when they start,
/// once every REPEAT_WARNING after that, and when they end.
struct Streaks<K> {
    failing: HashMap<K, Streak>,
}

impl<K> Default for Streaks<K> {
    fn default() -> Self {
        Self {
            failing: HashMap::new(),
        }
    }
}

struct Streak {
    failures: u64,
    warned: Instant,
}

impl<K: Eq + Hash> Streaks<K> {
    /// The failures so far when this one is to be logged.
    fn failed(&mut self, key: K, now: Instant) -> Option<u64> {
        match self.failing.entry(key) {
            Entry::Vacant(entry) => {
                entry.insert(Streak {
                    failures: 1,
                    warned: now,
                });
                Some(1)
            }
            Entry::Occupied(mut entry) => {
                let streak = entry.get_mut();
                streak.failures += 1;
                if now.duration_since(streak.warned) < REPEAT_WARNING {
                    return None;
                }
                streak.warned = now;
                Some(streak.failures)
            }
        }
    }

    /// The run of failures this success ends, if any.
    fn succeeded(&mut self, key: &K) -> Option<Streak> {
        self.failing.remove(key)
    }

    fn retain(&mut self, keep: impl Fn(&K) -> bool) {
        self.failing.retain(|key, _| keep(key));
    }
}

/// A partition whose flush or compaction has found its segment lock taken for this long waits for
/// the lock the next time, for at most LOCK_WAIT. The UPDATEs and DELETEs that share the lock
/// otherwise keep it taken for as long as they come one after the other, however short each is
/// (T6: one flush during back-to-back UPDATEs): Postgres grants a lock that a waiter wants to new
/// requests only after the waiter.
const LOCKED_OUT: Duration = Duration::from_secs(1);
const LOCK_WAIT: Duration = Duration::from_secs(1);

/// Takes the partition's segment lock in `tx`, which `try_lock_segments` explains: when `wait`,
/// waiting for it at most LOCK_WAIT. False when it is not taken, which leaves `tx` to roll back.
async fn segment_lock(tx: &Tx, table: &str, partition: usize, wait: bool) -> Result<bool> {
    if !wait {
        return try_lock_segments(tx.client(), table, partition).await;
    }
    let timeout = format!("SET LOCAL lock_timeout = {}", LOCK_WAIT.as_millis());
    tx.client().batch_execute(&timeout).await?;
    let lock = "SELECT pg_advisory_xact_lock(hashtext($1), $2)";
    match tx
        .client()
        .execute(lock, &[&table, &(partition as i32)])
        .await
    {
        Ok(_) => {
            tx.client()
                .batch_execute("SET LOCAL lock_timeout = DEFAULT")
                .await?;
            Ok(true)
        }
        Err(e) if e.code() == Some(&SqlState::LOCK_NOT_AVAILABLE) => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// Moves every hot row of one partition into new segments in a single leaf transaction: readers
/// see the rows either in the heap or in the committed segments, never both or neither. False
/// when the partition's segment lock was taken (`segment_lock`).
pub async fn flush_partition(
    state: &State,
    def: &TableDef,
    partition: usize,
    threshold: i64,
    wait: bool,
) -> Result<bool> {
    let relation = qualified(partition, &def.name);
    let pool = state.cluster.pool_of(partition);
    let hot: i64 = pool
        .get()
        .await?
        .query_one(
            &format!("SELECT count(*) FROM (SELECT 1 FROM {relation} LIMIT {threshold}) s"),
            &[],
        )
        .await?
        .get(0);
    if hot < threshold {
        return Ok(true);
    }

    let tx = Tx::begin_guarded(
        pool,
        None,
        &state.cluster.guard(def, &state.cluster.map()),
        &[partition],
    )
    .await?;
    // An UPDATE or DELETE in a client's transaction block holds the lock until the client ends
    // the block; waiting for it without a bound would stall every flush behind this one.
    if !segment_lock(&tx, &def.name, partition, wait).await? {
        tx.rollback().await?;
        return Ok(false);
    }
    let indexes = hnsw::indexes(tx.client(), &relation).await?;
    // xml read as its text, which xml_send would rewrite the declaration of.
    let columns = def
        .columns
        .iter()
        .map(crate::table::leaf_column)
        .collect::<Vec<_>>()
        .join(", ");
    // The rows move into segments with their keys: the key tables' triggers pass them by (D8).
    tx.client()
        .batch_execute("SET LOCAL strata.flushing = on")
        .await?;
    // Sorted by the leaf, which spills to disk as it needs: the rows of each segment, and of the
    // segments one flush writes, come out in sort key order (D34).
    let sql = match def.sort_key.is_empty() {
        true => format!("DELETE FROM {relation} RETURNING {columns}"),
        false => format!(
            "WITH moved AS (DELETE FROM {relation} RETURNING {columns}) \
             SELECT * FROM moved ORDER BY {}",
            def.sort_key
                .iter()
                .map(|c| format!("{} NULLS LAST", quote_ident(c)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    };
    let no_params: [&(dyn ToSql + Sync); 0] = [];
    let rows = tx.client().query_raw(sql.as_str(), no_params).await?;
    pin_mut!(rows);
    // The transaction's session is busy streaming the rows until the last one; segment ids come
    // from another session, as a sequence is not transactional anyway.
    let ids = pool.get().await?;
    let schema = def.arrow_schema();
    let types: Vec<PgType> = def.columns.iter().map(|c| c.ty).collect();
    let mut file: Option<SegmentFile> = None;
    let mut uploaded = Vec::new();
    let mut chunk = Vec::with_capacity(FLUSH_BATCH_ROWS);
    loop {
        let row = rows.try_next().await?;
        let end = row.is_none();
        chunk.extend(row);
        if chunk.len() == FLUSH_BATCH_ROWS || (end && !chunk.is_empty()) {
            let batch = rows_to_batch(schema.clone(), &types, &chunk)?;
            chunk.clear();
            let current = match &mut file {
                Some(current) => current,
                None => file.insert(SegmentFile::new(def, &indexes)?),
            };
            current.write(&batch)?;
        }
        let full = file.as_ref().is_some_and(|f| f.size() >= SEGMENT_BYTES);
        if let Some(done) = file.take_if(|_| full || end) {
            uploaded.push(upload(state, def, partition, &ids, done).await?);
        }
        if end {
            break;
        }
    }
    drop(ids);
    record(tx.client(), def, partition, &uploaded).await?;
    // A failure past an upload leaves unreferenced files; GC removes them.
    tx.commit().await?;
    for u in &uploaded {
        info!(table = %def.name, partition, rows = u.rows, segment = u.id, "flush");
    }
    Ok(true)
}

/// A segment file in the bucket that no metadata lists yet.
struct Uploaded {
    id: i64,
    key: String,
    bytes: i64,
    rows: usize,
    bounds: Bounds,
    /// Its graphs' keys.
    ann: Vec<String>,
}

/// Uploads `file` as a new segment of `partition`, numbered from the sequence through `ids`, and
/// its graphs.
async fn upload(
    state: &State,
    def: &TableDef,
    partition: usize,
    ids: &Client,
    file: SegmentFile,
) -> Result<Uploaded> {
    let row = ids
        .query_one(
            "SELECT nextval('strata.segment_id'), replace(gen_random_uuid()::text, '-', '')",
            &[],
        )
        .await?;
    let id: i64 = row.get(0);
    let key = segment_key(def, partition, id, row.get(1));
    let (bytes, rows, bounds, graphs) = file.finish()?;
    let size = bytes.len() as i64;
    state.storage.put(&key, bytes).await?;
    let ann = put_graphs(state, &key, graphs).await?;
    Ok(Uploaded {
        id,
        key,
        bytes: size,
        rows,
        bounds,
        ann,
    })
}

/// Builds the graphs of the segment at `path` and uploads them before any metadata lists them, as
/// the segment's file is; their keys.
async fn put_graphs(state: &State, path: &str, graphs: Vec<Builder>) -> Result<Vec<String>> {
    let mut keys = Vec::with_capacity(graphs.len());
    for builder in graphs {
        let key = builder.index.key();
        // Seconds of CPU for a large segment: off the runtime's threads.
        let bytes = tokio::task::spawn_blocking(move || builder.file()).await?;
        state.storage.put(&hnsw::object(path, &key), bytes).await?;
        keys.push(key);
    }
    Ok(keys)
}

/// Lists `uploaded` in `strata.segments`, in the transaction that makes them part of the table.
async fn record(
    tx: &Client,
    def: &TableDef,
    partition: usize,
    uploaded: &[Uploaded],
) -> Result<()> {
    for u in uploaded {
        tx.execute(
            "INSERT INTO strata.segments \
             (table_name, partition, id, path, bytes, row_count, min_values, max_values, ann) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
            &[
                &def.name,
                &(partition as i32),
                &u.id,
                &u.key,
                &u.bytes,
                &(u.rows as i64),
                &u.bounds.min,
                &u.bounds.max,
                &u.ann,
            ],
        )
        .await?;
    }
    Ok(())
}

/// Size classes of the segments compaction merges, each four times the one before. A class is
/// merged once it holds FANOUT segments, so a row is rewritten about once per class it passes
/// through, not each time a small flush lands next to it. Segments of half SEGMENT_BYTES or more
/// are left alone.
const TIERS: [usize; 4] = [256 << 10, 1 << 20, 4 << 20, SEGMENT_BYTES / 2];
const FANOUT: usize = 4;
/// What one compaction reads per partition: it runs in the flusher's loop, which must get back to
/// flushing.
const COMPACT_INPUT: usize = 4 * SEGMENT_BYTES;

/// At least a fifth of its rows deleted: worth rewriting without them, at any size.
fn mostly_deleted(segment: &Segment) -> bool {
    deleted_count(&segment.deleted) as i64 * 5 >= segment.rows.max(1)
}

/// The segments of one partition to rewrite, in id order.
fn to_compact(segments: &[Segment]) -> Vec<&Segment> {
    let tier = |s: &Segment| TIERS.iter().position(|&limit| (s.bytes as usize) < limit);
    let mut chosen: Vec<&Segment> = segments
        .iter()
        .filter(|s| tier(s).is_none() && mostly_deleted(s))
        .collect();
    for t in 0..TIERS.len() {
        let class: Vec<&Segment> = segments.iter().filter(|s| tier(s) == Some(t)).collect();
        // A mostly deleted segment takes the rest of its class along. Rewritten alone, it would
        // leave them short of FANOUT, with their own deleted rows, for good (L4).
        if class.len() >= FANOUT || class.iter().any(|s| mostly_deleted(s)) {
            chosen.extend(class);
        }
    }
    chosen.sort_by_key(|s| s.id);
    let mut input = 0;
    chosen.retain(|s| {
        let fits = input < COMPACT_INPUT;
        input += s.bytes as usize;
        fits
    });
    // A lone segment with nothing to leave out would come back as it was.
    if let [only] = chosen[..]
        && !mostly_deleted(only)
    {
        chosen.clear();
    }
    chosen
}

/// Rewrites the segments `to_compact` picks into new ones without their deleted rows, in a leaf
/// transaction holding the partition's segment lock, as a flush does: readers see the old segments
/// or the new ones, and UPDATE and DELETE never mark rows in a file being replaced. The old files go
/// to `strata.retired` until GC may delete them.
async fn compact_partition(
    state: &State,
    def: &TableDef,
    partition: usize,
    wait: bool,
) -> Result<bool> {
    let pool = state.cluster.pool_of(partition);
    let tx = Tx::begin_guarded(
        pool,
        None,
        &state.cluster.guard(def, &state.cluster.map()),
        &[partition],
    )
    .await?;
    if !segment_lock(&tx, &def.name, partition, wait).await? {
        tx.rollback().await?;
        return Ok(false);
    }
    let segments = list_segments(tx.client(), &def.name, partition).await?;
    let chosen = to_compact(&segments);
    if chosen.is_empty() {
        tx.commit().await?;
        return Ok(true);
    }
    let indexes = hnsw::indexes(tx.client(), &qualified(partition, &def.name)).await?;
    let schema = def.arrow_schema();
    let mut file: Option<SegmentFile> = None;
    let mut uploaded = Vec::new();
    let mut batches = compacted(state, def, &schema, &chosen).await?;
    while let Some(batch) = batches.try_next().await? {
        if batch.num_rows() == 0 {
            continue;
        }
        let current = match &mut file {
            Some(current) => current,
            None => file.insert(SegmentFile::new(def, &indexes)?),
        };
        current.write(&batch)?;
        if let Some(done) = file.take_if(|f| f.size() >= SEGMENT_BYTES) {
            uploaded.push(upload(state, def, partition, tx.client(), done).await?);
        }
    }
    if let Some(done) = file.take() {
        uploaded.push(upload(state, def, partition, tx.client(), done).await?);
    }
    let ids: Vec<i64> = chosen.iter().map(|s| s.id).collect();
    let paths: Vec<&str> = chosen.iter().map(|s| s.path.as_str()).collect();
    tx.client()
        .execute(
            "DELETE FROM strata.segments WHERE table_name = $1 AND partition = $2 AND id = ANY($3)",
            &[&def.name, &(partition as i32), &ids],
        )
        .await?;
    // A path can be there already: a rebalance retires the files of a copy it drops, and the
    // partition may come back to this leaf within the grace period (D26). Replaced now, the file
    // must outlive the grace period from now.
    tx.client()
        .execute(
            "INSERT INTO strata.retired (path) SELECT unnest($1::text[]) \
             ON CONFLICT (path) DO UPDATE SET retired_at = now()",
            &[&paths],
        )
        .await?;
    record(tx.client(), def, partition, &uploaded).await?;
    tx.commit().await?;
    let rows: usize = uploaded.iter().map(|u| u.rows).sum();
    info!(
        table = %def.name,
        partition,
        segments = chosen.len(),
        into = uploaded.len(),
        rows,
        "compact"
    );
    Ok(true)
}

/// The live rows of `chosen`, in id order, or for a table with a sort key merged in its order:
/// each segment is sorted (D34), so the files compaction writes are too. A merge needs every file
/// at once, up to COMPACT_INPUT; otherwise one is downloaded at a time.
async fn compacted<'a>(
    state: &'a State,
    def: &TableDef,
    schema: &SchemaRef,
    chosen: &'a [&'a Segment],
) -> Result<BoxStream<'a, Result<RecordBatch>>> {
    let (columns, file_schema) = (def.columns.clone(), schema.clone());
    let read = move |segment: &Segment, bytes| {
        let all: Vec<_> = columns.iter().collect();
        let deleted = segment.deleted.clone();
        let rows = segment.rows as usize;
        decode(
            bytes,
            &file_schema,
            &all,
            rows,
            deleted,
            FLUSH_BATCH_ROWS,
            None,
        )
    };
    if def.sort_key.is_empty() {
        return Ok(stream::iter(chosen.iter().copied())
            .then(move |segment| async move {
                anyhow::Ok((segment, state.storage.get(&segment.path).await?.0))
            })
            .map(move |file| file.and_then(|(segment, bytes)| read(segment, bytes)))
            .map_ok(stream::iter)
            .try_flatten()
            .boxed());
    }
    let mut inputs: Vec<SendableRecordBatchStream> = Vec::with_capacity(chosen.len());
    for segment in chosen {
        let (bytes, _) = state.storage.get(&segment.path).await?;
        let batches = read(segment, bytes)?
            .map(|batch| batch.map_err(|e| DataFusionError::External(e.into())));
        inputs.push(Box::pin(RecordBatchStreamAdapter::new(
            schema.clone(),
            stream::iter(batches),
        )));
    }
    Ok(sorted_merge(def, schema, inputs)?
        .map_err(anyhow::Error::from)
        .boxed())
}

/// Merges `inputs`, each sorted by `def`'s sort key as a flush sorts it (ascending, NULLs last),
/// into one stream in that order.
fn sorted_merge(
    def: &TableDef,
    schema: &SchemaRef,
    inputs: Vec<SendableRecordBatchStream>,
) -> datafusion::error::Result<SendableRecordBatchStream> {
    let options = SortOptions {
        descending: false,
        nulls_first: false,
    };
    let exprs = def
        .sort_key
        .iter()
        .map(|key| {
            let column = ColumnExpr::new_with_schema(key, schema)?;
            Ok(PhysicalSortExpr::new(Arc::new(column), options))
        })
        .collect::<datafusion::error::Result<Vec<_>>>()?;
    let ordering = LexOrdering::new(exprs).expect("a sort key names one or more columns");
    // Outside STRATA_STREAM_MEMORY_MB, as the files compaction holds are (D18).
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    StreamingMergeBuilder::new()
        .with_streams(inputs)
        .with_schema(schema.clone())
        .with_expressions(&ordering)
        .with_metrics(BaselineMetrics::new(&ExecutionPlanMetricsSet::new(), 0))
        .with_batch_size(FLUSH_BATCH_ROWS)
        .with_reservation(MemoryConsumer::new("compaction").register(&pool))
        .build()
}

/// One segment's Parquet file, written batch by batch, the bounds of its rows, and the vectors of
/// its graphs, each with the column it indexes.
struct SegmentFile {
    writer: ArrowWriter<Vec<u8>>,
    /// The table's `file_schema`, which batches of its `arrow_schema` are written with.
    schema: SchemaRef,
    attnums: Vec<i16>,
    bounds: BoundsBuilder,
    rows: usize,
    graphs: Vec<(usize, Builder)>,
}

impl SegmentFile {
    /// For a segment of `def`, with a graph for each of `indexes`.
    fn new(def: &TableDef, indexes: &[Index]) -> Result<Self> {
        let schema = def.file_schema();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(ROW_GROUP_ROWS))
            .build();
        Ok(Self {
            writer: ArrowWriter::try_new(Vec::new(), schema.clone(), Some(properties))?,
            bounds: BoundsBuilder::new(&schema)?,
            schema,
            attnums: def.attnums(),
            rows: 0,
            graphs: graph_builders(def, indexes),
        })
    }

    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        let batch = crate::storage::to_file(batch, &self.schema)?;
        self.writer.write(&batch)?;
        self.bounds.update(&batch)?;
        for (column, builder) in &mut self.graphs {
            add_vectors(builder, batch.column(*column), self.rows)?;
        }
        self.rows += batch.num_rows();
        Ok(())
    }

    /// The file's size so far: what is encoded, and the row group still buffered.
    fn size(&self) -> usize {
        self.writer.bytes_written() + self.writer.in_progress_size()
    }

    fn finish(self) -> Result<(Vec<u8>, usize, Bounds, Vec<Builder>)> {
        let bounds = self.bounds.finish(&self.attnums)?;
        let graphs = self.graphs.into_iter().map(|(_, b)| b).collect();
        Ok((self.writer.into_inner()?, self.rows, bounds, graphs))
    }
}

/// A builder for each of `indexes`, with the place of its column in `def`.
fn graph_builders(def: &TableDef, indexes: &[Index]) -> Vec<(usize, Builder)> {
    indexes
        .iter()
        .filter_map(|index| {
            let column = def.columns.iter().position(|c| c.attnum == index.attnum)?;
            Some((column, Builder::new(index.clone())))
        })
        .collect()
}

/// The vectors of `array`, rows `first` on of the segment, to `builder`.
fn add_vectors(builder: &mut Builder, array: &ArrayRef, first: usize) -> Result<()> {
    let Some(rows) = Rows::new(array, false)? else {
        return Ok(());
    };
    for row in 0..array.len() {
        if let Some(vector) = rows.get(row) {
            builder.add(first + row, vector)?;
        }
    }
    Ok(())
}

/// Most segment bytes one pass of `index_partition` reads per partition, as compaction's.
const INDEX_INPUT: usize = COMPACT_INPUT;

/// Builds the graphs a partition's segments lack: those of an index created after they were
/// written. Outside any leaf transaction while it builds: a segment never changes, and one
/// compaction replaces meanwhile just leaves graphs no metadata lists, which GC deletes with the
/// segment's file. Until its graph is listed, a segment is read in full, as without an index.
async fn index_partition(state: &State, def: &TableDef, partition: usize) -> Result<()> {
    let pool = state.cluster.pool_of(partition);
    let map = state.cluster.map();
    let guard = state.cluster.guard(def, &map);
    let tx = Tx::begin_guarded(pool, None, &guard, &[partition]).await?;
    let indexes = hnsw::indexes(tx.client(), &qualified(partition, &def.name)).await?;
    let segments = match indexes.is_empty() {
        true => Vec::new(),
        false => list_segments(tx.client(), &def.name, partition).await?,
    };
    tx.commit().await?;
    let mut input = 0;
    for segment in segments {
        let missing: Vec<Index> = indexes
            .iter()
            .filter(|i| !segment.ann.contains(&i.key()))
            .cloned()
            .collect();
        let mut graphs = graph_builders(def, &missing);
        if graphs.is_empty() {
            continue;
        }
        if input >= INDEX_INPUT {
            break;
        }
        input += segment.bytes as usize;
        let (bytes, _) = state.storage.get(&segment.path).await?;
        let columns: Vec<_> = graphs.iter().map(|(c, _)| &def.columns[*c]).collect();
        let positions: Vec<usize> = graphs.iter().map(|(c, _)| *c).collect();
        let schema = Arc::new(def.arrow_schema().project(&positions)?);
        // Every row, deleted or not: a graph knows rows by their place in the file.
        let rows = segment.rows as usize;
        let batches = decode(
            bytes,
            &schema,
            &columns,
            rows,
            Vec::new(),
            FLUSH_BATCH_ROWS,
            None,
        )?;
        let mut first = 0;
        for batch in batches {
            let batch = batch?;
            for (k, (_, builder)) in graphs.iter_mut().enumerate() {
                add_vectors(builder, batch.column(k), first)?;
            }
            first += batch.num_rows();
        }
        let builders = graphs.into_iter().map(|(_, b)| b).collect();
        let keys = put_graphs(state, &segment.path, builders).await?;
        let tx = Tx::begin_guarded(pool, None, &guard, &[partition]).await?;
        tx.client()
            .execute(
                "UPDATE strata.segments SET ann = ARRAY(SELECT DISTINCT unnest(ann || $4::text[]) ORDER BY 1) \
                 WHERE table_name = $1 AND partition = $2 AND id = $3",
                &[&def.name, &(partition as i32), &segment.id, &keys],
            )
            .await?;
        tx.commit().await?;
        info!(table = %def.name, partition, segment = segment.id, graphs = ?keys, "index");
    }
    Ok(())
}

async fn collect_garbage(state: &State, grace: Duration) -> Result<()> {
    // Every leaf that may reference a file, including one ADD LEAF added through another
    // aggregator that a rebalance moved partitions to: its files are referenced nowhere else. A
    // leaf is in meta before any partition moves there, and before this listing.
    state.sync_leaves().await?;
    // List before reading references: a file whose metadata commits in between is then seen
    // as referenced, and a file that is still uncommitted is younger than the grace period.
    let objects = state.storage.list(SEGMENT_PREFIX).await?;
    let mut referenced = HashSet::new();
    for leaf in state.cluster.live_leaves() {
        let client = leaf.pool.get().await?;
        // Files compaction replaced longer than the grace period ago are referenced no more.
        client
            .execute(
                "DELETE FROM strata.retired WHERE retired_at < now() - make_interval(secs => $1)",
                &[&grace.as_secs_f64()],
            )
            .await?;
        for row in client
            .query(
                "SELECT path FROM strata.segments UNION ALL SELECT path FROM strata.retired",
                &[],
            )
            .await?
        {
            referenced.insert(row.get::<_, String>(0));
        }
    }
    let cutoff = chrono::Utc::now() - chrono::Duration::from_std(grace)?;
    // A segment's graphs go with it.
    let listed = |object: &str| {
        referenced.contains(object)
            || hnsw::segment_of(object).is_some_and(|s| referenced.contains(s))
    };
    let unreferenced = objects
        .into_iter()
        .filter(|o| o.last_modified < cutoff && !listed(o.location.as_ref()))
        .map(|o| o.location)
        .collect();
    let deleted = state.storage.delete(unreferenced).await?;
    if deleted > 0 {
        info!(deleted, "gc removed unreferenced segment files");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn segment(id: i64, bytes: usize, rows: i64, deleted: &[usize]) -> Segment {
        let mut vector = Vec::new();
        for &row in deleted {
            crate::storage::mark_deleted(&mut vector, rows as usize, row);
        }
        Segment {
            id,
            path: format!("s{id}"),
            bytes: bytes as i64,
            rows,
            min: Vec::new(),
            max: Vec::new(),
            deleted: vector,
            ann: Vec::new(),
        }
    }

    fn ids(chosen: Vec<&Segment>) -> Vec<i64> {
        chosen.into_iter().map(|s| s.id).collect()
    }

    // Small segments are merged once enough of a size class gather: one at a time would rewrite
    // the growing file with every flush.
    #[test]
    fn small_segments_merge_by_size_class() {
        let tiny: Vec<Segment> = (1..=3).map(|id| segment(id, 10 << 10, 100, &[])).collect();
        assert!(to_compact(&tiny).is_empty());
        let mut segments = tiny;
        segments.push(segment(4, 20 << 10, 100, &[]));
        // A 3 MiB segment is of another class, and alone in it.
        segments.push(segment(5, 3 << 20, 100, &[]));
        assert_eq!(ids(to_compact(&segments)), [1, 2, 3, 4]);
        // Half a segment or more is never merged for its size.
        let large: Vec<Segment> = (1..=5).map(|id| segment(id, 9 << 20, 100, &[])).collect();
        assert!(to_compact(&large).is_empty());
    }

    // Deleted rows are dropped by the rewrite; a few are not worth rewriting a file for.
    #[test]
    fn mostly_deleted_segments_are_rewritten_with_their_size_class() {
        let few = segment(1, 16 << 20, 100, &[0, 1, 2]);
        assert!(to_compact(std::slice::from_ref(&few)).is_empty());
        let many: Vec<usize> = (0..20).collect();
        let segments = [few, segment(2, 16 << 20, 100, &many)];
        assert_eq!(ids(to_compact(&segments)), [2]);
        // Fewer than FANOUT small ones, merged because one of them is mostly deleted: left
        // behind, the others would keep their deleted rows until more small segments come.
        let small = [
            segment(3, 10 << 10, 100, &many),
            segment(4, 10 << 10, 100, &[0]),
            segment(5, 20 << 10, 100, &[]),
            segment(6, 3 << 20, 100, &[]),
        ];
        assert_eq!(ids(to_compact(&small)), [3, 4, 5]);
    }

    // One pass reads a bounded amount, starting from the oldest; the rest waits for the next pass.
    #[test]
    fn a_pass_reads_at_most_compact_input() {
        let segments: Vec<Segment> = (1..=40).map(|id| segment(id, 3 << 20, 100, &[])).collect();
        let chosen = ids(to_compact(&segments));
        let read = chosen.len() * (3 << 20);
        assert!(
            (COMPACT_INPUT..COMPACT_INPUT + (3 << 20)).contains(&read),
            "{read}"
        );
        assert_eq!(chosen[0], 1);
    }

    // T10: a leaf down for 20 s with flushes every 100 ms logged 200 warnings per partition. The
    // outage must still show at once, keep showing while it lasts, and its end must show too.
    #[test]
    fn a_run_of_failures_warns_when_it_starts_once_a_minute_and_when_it_ends() {
        let mut streaks = Streaks::default();
        let start = Instant::now();
        assert_eq!(streaks.failed("p0", start), Some(1));
        assert_eq!(streaks.failed("p0", start + Duration::from_secs(1)), None);
        assert_eq!(streaks.failed("p0", start + Duration::from_secs(59)), None);
        assert_eq!(streaks.failed("p0", start + REPEAT_WARNING), Some(4));
        assert_eq!(streaks.failed("p0", start + REPEAT_WARNING * 3 / 2), None);
        // Other work fails on its own schedule.
        assert_eq!(
            streaks.failed("p1", start + Duration::from_secs(30)),
            Some(1)
        );
        assert_eq!(streaks.succeeded(&"p0").map(|s| s.failures), Some(5));
        assert!(streaks.succeeded(&"p0").is_none());
        // A new outage warns at once.
        assert_eq!(streaks.failed("p0", start + REPEAT_WARNING * 2), Some(1));
    }

    // Compaction merges segments of a table with a sort key in its order (D34): each input is
    // sorted as a flush sorts it, ascending with NULLs last, and so must the output be, with every
    // row of every input.
    #[tokio::test]
    async fn segments_merge_in_sort_key_order() {
        use datafusion::arrow::array::{AsArray, Int32Array};
        use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema};

        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("n", DataType::Int32, false),
        ]));
        let def = TableDef {
            name: "t".to_owned(),
            shard_key: vec!["n".to_owned()],
            keyless: false,
            columns: Vec::new(),
            columnstore: true,
            sort_key: vec!["k".to_owned()],
            incarnation: 1,
            created: 1,
        };
        let input = |batches: Vec<Vec<Option<i32>>>| -> SendableRecordBatchStream {
            let schema = schema.clone();
            let batches: Vec<_> = batches
                .into_iter()
                .map(|k| {
                    let n = Int32Array::from_iter_values(0..k.len() as i32);
                    let columns = vec![Arc::new(Int32Array::from(k)) as _, Arc::new(n) as _];
                    Ok(RecordBatch::try_new(schema.clone(), columns)?)
                })
                .collect();
            Box::pin(RecordBatchStreamAdapter::new(schema, stream::iter(batches)))
        };
        let inputs = vec![
            input(vec![vec![Some(1), Some(4)], vec![Some(9), None]]),
            input(vec![vec![Some(2), Some(3), Some(9)]]),
            input(vec![vec![None, None]]),
        ];
        let merged: Vec<RecordBatch> = sorted_merge(&def, &schema, inputs)
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let keys: Vec<Option<i32>> = merged
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_primitive::<Int32Type>()
                    .iter()
                    .collect::<Vec<_>>()
            })
            .collect();
        let mut want = vec![Some(1), Some(2), Some(3), Some(4), Some(9), Some(9)];
        want.extend([None; 3]);
        assert_eq!(keys, want);
    }
}
