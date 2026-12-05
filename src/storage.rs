//! Columnstore segments: immutable Parquet files in S3-compatible object storage, listed in
//! `strata.segments` on the leaf that hosts the partition.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use bytes::{Buf, Bytes};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, FixedSizeBinaryArray, IntervalMonthDayNanoArray,
    ListArray, RecordBatch, RecordBatchOptions, new_null_array,
};
use datafusion::arrow::datatypes::{
    DataType, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit, SchemaRef,
};
use datafusion::common::ScalarValue;
use datafusion::parquet::arrow::ProjectionMask;
use datafusion::parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ParquetRecordBatchReaderBuilder, RowSelection,
};
use datafusion::parquet::errors::ParquetError;
use datafusion::parquet::file::metadata::{FooterTail, ParquetMetaData, ParquetMetaDataReader};
use datafusion::parquet::file::reader::{ChunkReader, Length};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::aws::{AmazonS3, AmazonS3Builder};
use object_store::path::Path;
use object_store::{
    OBJECT_STORE_COALESCE_DEFAULT, ObjectMeta, ObjectStore, ObjectStoreExt, PutPayload,
    RetryConfig, coalesce_ranges,
};
use tokio_postgres::Client;
use tokio_postgres::types::Type;

use crate::cache::SegmentCache;
use crate::stats::RowGroupPruning;
use crate::types::{Column, TableDef};

/// Every segment key starts here, so GC never touches objects strata did not write.
pub const SEGMENT_PREFIX: &str = "segments";

/// Keys per DeleteObjects request, and requests at once. S3 takes 1000 keys per request, but a
/// server's time per key depends on its disk: RustFS on the tart VM takes 45 ms, so 1000 keys ran
/// past object_store's 30 s request timeout and DROP TABLE left its files to GC (T8). Four
/// requests of 100 at once took 9 s at most there.
const DELETE_BATCH: usize = 100;
const DELETES_AT_ONCE: usize = 4;

const RETRY_TIMEOUT: Duration = Duration::from_secs(15);

/// A Parquet file ends in its metadata's length and the magic number.
const FOOTER_TAIL: u64 = 8;
/// Bytes from the end of a segment file a scan downloads for its footer: one request for the
/// footers flushes write, which hold a row group of 16384 rows (flush::ROW_GROUP_ROWS) per
/// column chunk statistics; a longer footer takes a second.
const FOOTER_GUESS: u64 = 64 << 10;

/// What reading parts of segment files took: `bytes` of them, of which `downloaded` from object
/// storage in `requests` GETs (with what lay between ranges merged into one), the rest from the
/// cache.
#[derive(Default, Clone, Copy, Debug)]
pub struct Read {
    pub bytes: u64,
    pub downloaded: u64,
    pub requests: u64,
}

#[derive(Clone)]
pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
}

pub struct Storage {
    store: AmazonS3,
    cache: Option<SegmentCache>,
    config: S3Config,
}

impl Storage {
    pub async fn connect(config: &S3Config, cache: Option<SegmentCache>) -> Result<Self> {
        let store = build(config, &config.bucket)?;
        // Fail at startup rather than at the first flush when the bucket is missing.
        store
            .list_with_delimiter(Some(&Path::from(SEGMENT_PREFIX)))
            .await
            .with_context(|| {
                format!(
                    "list bucket `{}` at {} (it must exist before strata starts)",
                    config.bucket, config.endpoint
                )
            })?;
        Ok(Self {
            store,
            cache,
            config: config.clone(),
        })
    }

    /// The segment bucket itself, past the cache: for BACKUP and RESTORE (backup.rs), which copy
    /// files a scan is unlikely to read.
    pub fn store(&self) -> &AmazonS3 {
        &self.store
    }

    pub fn bucket_name(&self) -> &str {
        &self.config.bucket
    }

    /// Bucket `bucket` at the same endpoint, with the same credentials.
    pub fn bucket(&self, bucket: &str) -> Result<AmazonS3> {
        build(&self.config, bucket)
    }

    /// Also keeps the file in the cache: a new segment is likely to be read soon.
    pub async fn put(&self, key: &str, bytes: Vec<u8>) -> Result<()> {
        let bytes = Bytes::from(bytes);
        self.store
            .put(&Path::from(key), PutPayload::from(bytes.clone()))
            .await
            .with_context(|| format!("upload {key}"))?;
        if let Some(cache) = &self.cache {
            cache.put(key, &bytes).await;
        }
        Ok(())
    }

    /// The file, and whether the cache had it.
    pub async fn get(&self, key: &str) -> Result<(Bytes, bool)> {
        if let Some(bytes) = self.cache_get(key).await {
            return Ok((bytes, true));
        }
        let object = self
            .store
            .get(&Path::from(key))
            .await
            .with_context(|| format!("download {key}"))?;
        let bytes = object.bytes().await?;
        if let Some(cache) = &self.cache {
            cache.put(key, &bytes).await;
        }
        Ok((bytes, false))
    }

    async fn cache_get(&self, key: &str) -> Option<Bytes> {
        self.cache.as_ref()?.get(key).await
    }

    /// The metadata of segment file `key` of `size` bytes, from its footer: from the cache, or
    /// downloaded with a guess at its length.
    pub async fn metadata(
        &self,
        key: &str,
        size: u64,
        read: &mut Read,
    ) -> Result<Arc<ParquetMetaData>> {
        ensure!(size >= FOOTER_TAIL, "segment file {key} of {size} bytes");
        if let Some(cache) = &self.cache
            && let Some(tail) = cache.get_range(key, size - FOOTER_TAIL..size).await
        {
            let start = footer_start(key, size, &tail)?;
            if let Some(footer) = cache.get_range(key, start..size).await {
                read.bytes += footer.len() as u64;
                return parse_footer(&footer);
            }
        }
        let path = Path::from(key);
        let guess = size.min(FOOTER_GUESS);
        let mut tail = self.download(&path, key, size - guess..size, read).await?;
        let start = footer_start(key, size, &tail[tail.len() - FOOTER_TAIL as usize..])?;
        if start < size - guess {
            let rest = self.download(&path, key, start..size - guess, read).await?;
            tail = Bytes::from([rest, tail].concat());
        }
        let footer = tail.slice((start - (size - tail.len() as u64)) as usize..);
        read.bytes += footer.len() as u64;
        if let Some(cache) = &self.cache {
            cache.put_range(key, start, &footer).await;
        }
        parse_footer(&footer)
    }

    /// Bytes `ranges` of `key`, each from the cache or else downloaded, ranges near each other in
    /// one request; the downloaded ones are kept in the cache.
    pub async fn read_parts(
        &self,
        key: &str,
        ranges: &[Range<u64>],
        read: &mut Read,
    ) -> Result<Vec<Bytes>> {
        let mut parts = vec![Bytes::new(); ranges.len()];
        let mut missing = Vec::new();
        for (k, range) in ranges.iter().enumerate() {
            match &self.cache {
                Some(cache) => match cache.get_range(key, range.clone()).await {
                    Some(bytes) => parts[k] = bytes,
                    None => missing.push(k),
                },
                None => missing.push(k),
            }
        }
        if !missing.is_empty() {
            let path = Path::from(key);
            let wanted: Vec<Range<u64>> = missing.iter().map(|&k| ranges[k].clone()).collect();
            let (requests, downloaded) = (AtomicU64::new(0), AtomicU64::new(0));
            let got = coalesce_ranges(
                &wanted,
                |range| {
                    requests.fetch_add(1, Ordering::Relaxed);
                    downloaded.fetch_add(range.end - range.start, Ordering::Relaxed);
                    self.store.get_range(&path, range)
                },
                OBJECT_STORE_COALESCE_DEFAULT,
            )
            .await
            .with_context(|| format!("download {key}"))?;
            read.requests += requests.into_inner();
            read.downloaded += downloaded.into_inner();
            for (&k, bytes) in missing.iter().zip(got) {
                if let Some(cache) = &self.cache {
                    cache.put_range(key, ranges[k].start, &bytes).await;
                }
                parts[k] = bytes;
            }
        }
        read.bytes += ranges.iter().map(|r| r.end - r.start).sum::<u64>();
        Ok(parts)
    }

    async fn download(
        &self,
        path: &Path,
        key: &str,
        range: Range<u64>,
        read: &mut Read,
    ) -> Result<Bytes> {
        let bytes = self
            .store
            .get_range(path, range)
            .await
            .with_context(|| format!("download {key}"))?;
        read.requests += 1;
        read.downloaded += bytes.len() as u64;
        Ok(bytes)
    }

    pub async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        Ok(self
            .store
            .list(Some(&Path::from(prefix)))
            .try_collect()
            .await?)
    }

    /// Deletes `keys` in bulk requests (S3 DeleteObjects): a request per file made DROP TABLE of a
    /// table with 2400 segments take 50 s (T8).
    pub async fn delete(&self, keys: Vec<Path>) -> Result<usize> {
        let count = keys.len();
        if let Some(cache) = &self.cache {
            cache.remove(keys.iter().map(|k| k.as_ref())).await;
        }
        stream::iter(keys)
            .chunks(DELETE_BATCH)
            .map(|batch| {
                let batch = stream::iter(batch.into_iter().map(Ok)).boxed();
                self.store.delete_stream(batch).try_collect::<Vec<_>>()
            })
            .buffer_unordered(DELETES_AT_ONCE)
            .try_collect::<Vec<_>>()
            .await
            .context("delete segment files")?;
        Ok(count)
    }
}

/// Where the footer of a file of `size` bytes whose last 8 are `tail` starts.
fn footer_start(key: &str, size: u64, tail: &[u8]) -> Result<u64> {
    let length = FooterTail::try_from(tail)?.metadata_length() as u64;
    size.checked_sub(FOOTER_TAIL + length)
        .with_context(|| format!("segment file {key}: a footer longer than the file"))
}

fn parse_footer(footer: &[u8]) -> Result<Arc<ParquetMetaData>> {
    let metadata = &footer[..footer.len() - FOOTER_TAIL as usize];
    Ok(Arc::new(ParquetMetaDataReader::decode_metadata(metadata)?))
}

fn build(config: &S3Config, bucket: &str) -> Result<AmazonS3> {
    // object_store retries a request for up to 3 minutes. A scan waits for its download, and
    // an unreachable server (packets dropped) costs each attempt its 5 s connect timeout: the
    // scan failed only after 57 s, where one that needs an unreachable leaf fails within its
    // tcp_user_timeout (cluster.rs). Retries stop after 15 s; an attempt still has its 30 s.
    let retry = RetryConfig {
        retry_timeout: RETRY_TIMEOUT,
        ..RetryConfig::default()
    };
    AmazonS3Builder::new()
        .with_endpoint(&config.endpoint)
        .with_bucket_name(bucket)
        .with_region(&config.region)
        .with_access_key_id(&config.access_key)
        .with_secret_access_key(&config.secret_key)
        .with_allow_http(true)
        .with_retry(retry)
        .build()
        .context("configure object storage")
}

#[derive(Clone, Debug)]
pub struct Segment {
    pub id: i64,
    pub path: String,
    /// The file's size.
    pub bytes: i64,
    pub rows: i64,
    /// Column bounds in table order, as written by `stats::bounds`.
    pub min: Vec<Option<String>>,
    pub max: Vec<Option<String>>,
    /// Deletion vector: bit `i` (least significant bit first) marks row `i` of the file as
    /// deleted. Empty when no row is.
    pub deleted: Vec<u8>,
    /// Keys of the segment's HNSW graphs (hnsw.rs).
    pub ann: Vec<String>,
}

pub fn is_deleted(deleted: &[u8], row: usize) -> bool {
    deleted
        .get(row / 8)
        .is_some_and(|b| b & (1 << (row % 8)) != 0)
}

pub fn mark_deleted(deleted: &mut Vec<u8>, rows: usize, row: usize) {
    deleted.resize(rows.div_ceil(8), 0);
    deleted[row / 8] |= 1 << (row % 8);
}

pub fn deleted_count(deleted: &[u8]) -> usize {
    deleted.iter().map(|b| b.count_ones() as usize).sum()
}

/// Taken until the transaction ends, one partition at a time in partition order, by the writes
/// on several leaves that queue up rather than deadlock across them (table.rs, D17). A key of its
/// own: flushes, and the writes that run without it, do not wait for it.
pub async fn lock_in_order(tx: &Client, table: &str, partition: usize) -> Result<()> {
    tx.execute(
        "SELECT pg_advisory_xact_lock(hashtext($1 || ' in order'), $2)",
        &[&table, &(partition as i32)],
    )
    .await?;
    Ok(())
}

/// The segment lock as an UPDATE or DELETE of a columnstore table takes it: shared, so that they
/// run alongside each other. Each changes only deletion vectors, under the row locks of the
/// segments it marks (`lock_segment_rows`).
pub async fn lock_segments_shared(tx: &Client, table: &str, partition: usize) -> Result<()> {
    tx.execute(
        "SELECT pg_advisory_xact_lock_shared(hashtext($1), $2)",
        &[&table, &(partition as i32)],
    )
    .await?;
    Ok(())
}

/// Locks the rows of segments `ids` in id order, so that statements locking several of a
/// partition's queue up instead of deadlocking.
pub async fn lock_segment_rows(
    tx: &Client,
    table: &str,
    partition: usize,
    ids: &[i64],
) -> Result<()> {
    if !ids.is_empty() {
        tx.execute(
            "SELECT 1 FROM strata.segments \
             WHERE table_name = $1 AND partition = $2 AND id = ANY($3) ORDER BY id FOR UPDATE",
            &[&table, &(partition as i32), &ids],
        )
        .await?;
    }
    Ok(())
}

/// Serializes everything that changes which segments a partition has (flush, compaction) with the
/// UPDATEs and DELETEs that mark rows in them, until the transaction ends; without waiting: false
/// when another transaction holds the lock. Readers do not take it: they rely on their snapshot.
pub async fn try_lock_segments(tx: &Client, table: &str, partition: usize) -> Result<bool> {
    let row = tx
        .query_one(
            "SELECT pg_try_advisory_xact_lock(hashtext($1), $2)",
            &[&table, &(partition as i32)],
        )
        .await?;
    Ok(row.get(0))
}

/// Keys of one table incarnation share a prefix of their own: DROP TABLE deletes what is under it,
/// which must not reach a table created again under the same name meanwhile. `unique` (random)
/// makes the key one no file ever had: ids alone repeat once leaves number from 1 again, as a new
/// cluster's do after RESTORE, and an aggregator's segment cache still held the file a dropped
/// table had under the same key, which a compaction then merged in place of the new one (T12).
pub fn segment_key(def: &TableDef, partition: usize, id: i64, unique: &str) -> String {
    format!(
        "{}/p{partition}/{id:020}-{unique}.parquet",
        table_prefix(def)
    )
}

pub fn table_prefix(def: &TableDef) -> String {
    format!("{SEGMENT_PREFIX}/{}/{}", def.name, def.created)
}

pub async fn list_segments(tx: &Client, table: &str, partition: usize) -> Result<Vec<Segment>> {
    // Unprepared, as a scan's hot rows (scan.rs, `open`).
    let rows = tx
        .query_typed(
            "SELECT id, path, bytes, row_count, min_values, max_values, deleted, ann \
             FROM strata.segments WHERE table_name = $1 AND partition = $2 ORDER BY id",
            &[(&table, Type::TEXT), (&(partition as i32), Type::INT4)],
        )
        .await?;
    Ok(rows
        .iter()
        .map(|r| Segment {
            id: r.get(0),
            path: r.get(1),
            bytes: r.get(2),
            rows: r.get(3),
            min: r.get(4),
            max: r.get(5),
            deleted: r.get(6),
            ann: r.get(7),
        })
        .collect())
}

/// An interval in a segment file: Parquet has no type for Arrow's MonthDayNano, which its writer
/// refuses. The 16 bytes are months, days and nanoseconds, little-endian.
pub const FILE_INTERVAL: DataType = DataType::FixedSizeBinary(16);

/// The type a segment file holds a column of `ty` as: an interval, an interval[]'s elements too,
/// as FILE_INTERVAL.
pub fn file_type(ty: &DataType) -> DataType {
    match ty {
        DataType::Interval(IntervalUnit::MonthDayNano) => FILE_INTERVAL,
        DataType::List(item) => DataType::List(Arc::new(
            item.as_ref()
                .clone()
                .with_data_type(file_type(item.data_type())),
        )),
        ty => ty.clone(),
    }
}

/// `batch` as segment files of `schema` (TableDef::file_schema) hold it: intervals as bytes.
pub fn to_file(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let columns = (batch.columns().iter())
        .zip(schema.fields())
        .map(|(column, field)| to_file_column(column, field.data_type()))
        .collect::<Result<_>>()?;
    Ok(RecordBatch::try_new(schema.clone(), columns)?)
}

fn to_file_column(column: &ArrayRef, ty: &DataType) -> Result<ArrayRef> {
    match (column.data_type(), ty) {
        (DataType::Interval(IntervalUnit::MonthDayNano), &FILE_INTERVAL) => {
            let values = (column.as_primitive::<IntervalMonthDayNanoType>().iter()).map(|v| {
                v.map(|v| {
                    let mut bytes = [0; 16];
                    bytes[..4].copy_from_slice(&v.months.to_le_bytes());
                    bytes[4..8].copy_from_slice(&v.days.to_le_bytes());
                    bytes[8..].copy_from_slice(&v.nanoseconds.to_le_bytes());
                    bytes
                })
            });
            let bytes = FixedSizeBinaryArray::try_from_sparse_iter_with_size(values, 16)?;
            Ok(Arc::new(bytes))
        }
        (DataType::List(_), DataType::List(item)) => {
            let list = column.as_list::<i32>();
            Ok(Arc::new(ListArray::try_new(
                Arc::clone(item),
                list.offsets().clone(),
                to_file_column(list.values(), item.data_type())?,
                list.nulls().cloned(),
            )?))
        }
        _ => Ok(column.clone()),
    }
}

/// A column read from a segment file as the table's `ty` holds it: an interval from its bytes.
fn from_file(column: ArrayRef, ty: &DataType) -> ArrayRef {
    match (ty, column.data_type()) {
        (DataType::Interval(IntervalUnit::MonthDayNano), &FILE_INTERVAL) => {
            let le = |b: &[u8]| -> [u8; 4] { b.try_into().expect("4 bytes") };
            let intervals: IntervalMonthDayNanoArray = (column.as_fixed_size_binary().iter())
                .map(|v| {
                    v.map(|b| {
                        IntervalMonthDayNano::new(
                            i32::from_le_bytes(le(&b[..4])),
                            i32::from_le_bytes(le(&b[4..8])),
                            i64::from_le_bytes(b[8..].try_into().expect("8 bytes")),
                        )
                    })
                })
                .collect();
            Arc::new(intervals)
        }
        // An interval[]: its elements from their bytes, in the table's list fields.
        (DataType::List(item), DataType::List(_)) if column.data_type() != ty => {
            let list = column.as_list::<i32>();
            Arc::new(ListArray::new(
                Arc::clone(item),
                list.offsets().clone(),
                from_file(list.values().clone(), item.data_type()),
                list.nulls().cloned(),
            ))
        }
        _ => column,
    }
}

/// A segment's rows, decoded a batch at a time.
pub type SegmentBatches = Box<dyn Iterator<Item = Result<RecordBatch>> + Send>;

/// What a read of some columns takes of a segment file, found in its metadata: the file's
/// top-level fields that hold them, and the row groups whose statistics do not rule out the
/// scan's filters.
pub struct SegmentPlan {
    metadata: ArrowReaderMetadata,
    /// Each column's place among the file's top-level fields; `None` for a column added by ALTER
    /// TABLE since the file was written.
    roots: Vec<Option<usize>>,
    /// The places found, in file order.
    sorted: Vec<usize>,
    keep: Vec<bool>,
}

/// Plans reading `columns` of a file of `metadata`, with `pruning`, the row groups whose
/// statistics rule out the scan's filters left out.
pub fn plan(
    metadata: Arc<ParquetMetaData>,
    columns: &[&Column],
    pruning: Option<&mut RowGroupPruning<'_>>,
) -> Result<SegmentPlan> {
    let metadata = ArrowReaderMetadata::try_new(metadata, Default::default())?;
    // Each column's place among the file's top-level fields, found by field id (Column::attnum).
    let fields = metadata.parquet_schema().root_schema().get_fields();
    let roots: Vec<Option<usize>> = columns
        .iter()
        .map(|c| {
            fields.iter().position(|f| {
                let info = f.get_basic_info();
                info.has_id() && info.id() == i32::from(c.attnum)
            })
        })
        .collect();
    let mut sorted: Vec<usize> = roots.iter().flatten().copied().collect();
    sorted.sort_unstable();
    sorted.dedup();
    let groups = metadata.metadata().row_groups();
    let keep = match pruning {
        Some(pruning) if !sorted.is_empty() => {
            pruning.keep(metadata.schema(), metadata.parquet_schema(), groups)?
        }
        _ => vec![true; groups.len()],
    };
    Ok(SegmentPlan {
        metadata,
        roots,
        sorted,
        keep,
    })
}

impl SegmentPlan {
    /// The column chunks the read decodes, in file order: only those of the columns read, in the
    /// row groups kept. None when the file has none of the columns.
    pub fn ranges(&self) -> Vec<Range<u64>> {
        let schema = self.metadata.parquet_schema();
        let leaves: Vec<usize> = (0..schema.num_columns())
            .filter(|&leaf| {
                self.sorted
                    .binary_search(&schema.get_column_root_idx(leaf))
                    .is_ok()
            })
            .collect();
        let groups = self.metadata.metadata().row_groups();
        let mut ranges = Vec::new();
        for (group, keep) in groups.iter().zip(&self.keep) {
            if *keep {
                for &leaf in &leaves {
                    let (start, length) = group.column(leaf).byte_range();
                    ranges.push(start..start + length);
                }
            }
        }
        ranges
    }
}

/// The parts of a segment file a read needs, as the Parquet reader reads a file: a read outside
/// them is an error, which a plan's ranges rule out.
pub struct FileParts {
    size: u64,
    /// By start, not overlapping.
    parts: Vec<(u64, Bytes)>,
}

impl FileParts {
    /// `parts` of a file of `size` bytes, read at `ranges`.
    pub fn new(size: u64, ranges: &[Range<u64>], parts: Vec<Bytes>) -> Self {
        let mut parts: Vec<(u64, Bytes)> = ranges.iter().map(|r| r.start).zip(parts).collect();
        parts.sort_by_key(|(start, _)| *start);
        Self { size, parts }
    }

    fn slice(
        &self,
        start: u64,
        length: Option<usize>,
    ) -> datafusion::parquet::errors::Result<Bytes> {
        let k = self.parts.partition_point(|(s, _)| *s <= start);
        let found = k
            .checked_sub(1)
            .map(|k| &self.parts[k])
            .and_then(|(s, bytes)| {
                let from = (start - s) as usize;
                let to = from + length.unwrap_or(bytes.len().saturating_sub(from));
                (to <= bytes.len()).then(|| bytes.slice(from..to))
            });
        found.ok_or_else(|| {
            ParquetError::General(format!(
                "segment file bytes {start}..{:?} were not read",
                length.map(|l| start + l as u64)
            ))
        })
    }
}

impl Length for FileParts {
    fn len(&self) -> u64 {
        self.size
    }
}

impl ChunkReader for FileParts {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> datafusion::parquet::errors::Result<Self::T> {
        Ok(self.slice(start, None)?.reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> datafusion::parquet::errors::Result<Bytes> {
        self.slice(start, Some(length))
    }
}

/// Reads `columns`, in that order, as batches of `schema` (the projected table schema) of up to
/// `batch_rows` rows, leaving out the rows marked in `deleted`, and with `pruning`, the row groups
/// whose statistics rule out the scan's filters. A column the file does not have was added by
/// ALTER TABLE since: its `missing` value in every row. With no columns to read
/// (`SELECT count(*)`), `bytes` is not looked at: the row count comes from the metadata.
pub fn decode(
    bytes: Bytes,
    schema: &SchemaRef,
    columns: &[&Column],
    rows: usize,
    deleted: Vec<u8>,
    batch_rows: usize,
    pruning: Option<&mut RowGroupPruning<'_>>,
) -> Result<SegmentBatches> {
    if columns.is_empty() {
        return decode_parts(None, bytes, schema, columns, rows, deleted, batch_rows);
    }
    let metadata = ArrowReaderMetadata::load(&bytes, Default::default())?;
    let plan = plan(metadata.metadata().clone(), columns, pruning)?;
    decode_parts(
        Some(plan),
        bytes,
        schema,
        columns,
        rows,
        deleted,
        batch_rows,
    )
}

/// `decode` of what `plan` (`None` when `columns` is empty) reads, from `file`, which holds at
/// least the plan's ranges.
pub fn decode_parts<R: ChunkReader + 'static>(
    plan: Option<SegmentPlan>,
    file: R,
    schema: &SchemaRef,
    columns: &[&Column],
    rows: usize,
    deleted: Vec<u8>,
    batch_rows: usize,
) -> Result<SegmentBatches> {
    let live = rows - deleted_count(&deleted);
    let missing: Vec<(DataType, Option<ScalarValue>)> = schema
        .fields()
        .iter()
        .zip(columns)
        .map(|(f, c)| (f.data_type().clone(), c.missing.clone()))
        .collect();
    let fill = move |k: usize, rows: usize| -> Result<ArrayRef> {
        Ok(match &missing[k] {
            (_, Some(value)) => value.to_array_of_size(rows)?,
            (ty, None) => new_null_array(ty, rows),
        })
    };
    let Some(plan) = plan.filter(|_| !columns.is_empty()) else {
        let options = RecordBatchOptions::new().with_row_count(Some(live));
        let batch = RecordBatch::try_new_with_options(schema.clone(), vec![], &options)?;
        return Ok(Box::new(std::iter::once(Ok(batch))));
    };
    let SegmentPlan {
        metadata,
        roots,
        sorted,
        keep,
    } = plan;
    if sorted.is_empty() {
        // Columns added since the file was written, all of them: nothing to read.
        let columns = (0..columns.len()).map(|k| fill(k, live));
        let batch = RecordBatch::try_new(schema.clone(), columns.collect::<Result<_>>()?)?;
        return Ok(Box::new(std::iter::once(Ok(batch))));
    }
    let mask = ProjectionMask::roots(metadata.parquet_schema(), sorted.iter().copied());
    let groups = metadata.metadata().row_groups().to_vec();
    // Deletion vectors count rows across the whole file; the selection counts the rows of the
    // row groups read.
    let mut start = 0;
    let mut kept = Vec::with_capacity(groups.len());
    let mut live = Vec::new();
    for (g, group) in groups.iter().enumerate() {
        let end = start + group.num_rows() as usize;
        if keep[g] {
            kept.push(g);
            if !deleted.is_empty() {
                live.extend((start..end).map(|i| Some(!is_deleted(&deleted, i))));
            }
        }
        start = end;
    }
    let mut builder = ParquetRecordBatchReaderBuilder::new_with_metadata(file, metadata)
        .with_projection(mask)
        .with_batch_size(batch_rows);
    if kept.len() < groups.len() {
        builder = builder.with_row_groups(kept);
    }
    if !deleted.is_empty() {
        builder =
            builder.with_row_selection(RowSelection::from_filters(&[BooleanArray::from(live)]));
    }
    let reader = builder.build()?;
    // The reader returns columns in file order; restore the requested order.
    let order: Vec<Option<usize>> = roots
        .iter()
        .map(|root| {
            root.map(|r| {
                sorted
                    .binary_search(&r)
                    .expect("sorted holds every root found")
            })
        })
        .collect();
    let schema = schema.clone();
    Ok(Box::new(reader.map(move |batch| {
        let batch = batch?;
        let columns = order
            .iter()
            .enumerate()
            .map(|(k, read)| match read {
                Some(r) => Ok(from_file(
                    batch.column(*r).clone(),
                    schema.field(k).data_type(),
                )),
                None => fill(k, batch.num_rows()),
            })
            .collect::<Result<_>>()?;
        Ok(RecordBatch::try_new(schema.clone(), columns)?)
    })))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{AsArray, Float64Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{Field, Int64Type, Schema};
    use datafusion::common::DFSchema;
    use datafusion::execution::context::ExecutionProps;
    use datafusion::logical_expr::Expr;
    use datafusion::parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
    use datafusion::parquet::file::properties::WriterProperties;
    use datafusion::physical_expr::create_physical_expr;
    use datafusion::physical_optimizer::pruning::PruningPredicate;
    use datafusion::prelude::{col, lit};

    use super::*;

    /// A segment file of `batch`, its columns of attnums 1, 2, ... as a flush writes them.
    fn encode(batch: &RecordBatch) -> Bytes {
        let attnums: Vec<i16> = (1..=batch.num_columns() as i16).collect();
        encode_as(batch, &attnums)
    }

    fn encode_as(batch: &RecordBatch, attnums: &[i16]) -> Bytes {
        encode_in_groups(batch, attnums, None)
    }

    fn encode_in_groups(batch: &RecordBatch, attnums: &[i16], group_rows: Option<usize>) -> Bytes {
        let fields: Vec<Field> = batch
            .schema()
            .fields()
            .iter()
            .zip(attnums)
            .map(|(f, attnum)| {
                let id = (PARQUET_FIELD_ID_META_KEY.to_owned(), attnum.to_string());
                f.as_ref().clone().with_metadata([id].into())
            })
            .collect();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), batch.columns().to_vec());
        let batch = batch.unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(group_rows)
            .build();
        let mut writer =
            ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        Bytes::from(writer.into_inner().unwrap())
    }

    /// A column of attnum `attnum`, added with a DEFAULT of `missing` if any; decode looks at
    /// nothing else.
    fn column(attnum: i16, missing: Option<ScalarValue>) -> Column {
        Column {
            name: String::new(),
            attnum,
            ty: crate::types::PgType::Text,
            not_null: false,
            default: None,
            auto_increment: false,
            missing,
            generated: None,
            domain: None,
        }
    }

    /// Every batch of `decode`, with batches of 1024 rows.
    fn decoded(
        bytes: Bytes,
        schema: &SchemaRef,
        attnums: &[i16],
        rows: usize,
        deleted: &[u8],
    ) -> Vec<RecordBatch> {
        let columns: Vec<Column> = attnums.iter().map(|&a| column(a, None)).collect();
        let columns: Vec<&Column> = columns.iter().collect();
        decode(bytes, schema, &columns, rows, deleted.to_vec(), 1024, None)
            .unwrap()
            .collect::<Result<_>>()
            .unwrap()
    }

    fn table() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("note", DataType::Utf8, true),
            Field::new("n", DataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])),
                Arc::new(Int64Array::from(vec![10, 20, 30])),
            ],
        )
        .unwrap()
    }

    // Parquet's writer refuses Arrow's MonthDayNano: a segment holds an interval as its 16
    // bytes, and every field, the infinities' ends and NULL come back as they went.
    #[test]
    fn intervals_survive_a_segment() {
        use crate::datetime::{INTERVAL_INFINITY, INTERVAL_MINUS_INFINITY};
        let ty = DataType::Interval(IntervalUnit::MonthDayNano);
        let schema = Arc::new(Schema::new(vec![Field::new("i", ty.clone(), true)]));
        let intervals = IntervalMonthDayNanoArray::from(vec![
            Some(IntervalMonthDayNano::new(1, -2, 3_004_000)),
            None,
            Some(INTERVAL_INFINITY),
            Some(INTERVAL_MINUS_INFINITY),
            Some(IntervalMonthDayNano::new(-14, 0, -86_399_999_999_000)),
        ]);
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(intervals)]).unwrap();
        let file = Arc::new(Schema::new(vec![Field::new("i", FILE_INTERVAL, true)]));
        let bytes = encode(&to_file(&batch, &file).unwrap());
        let out = decoded(bytes, &schema, &[1], 5, &[]);
        assert_eq!(out[0].column(0).as_ref(), batch.column(0).as_ref());
    }

    // An interval[]'s elements, of one dimension or more, are bytes in a segment as an interval
    // is, and come back with the table's list fields; NULL arrays and elements, and empty ones,
    // as they went.
    #[test]
    fn interval_arrays_survive_a_segment() {
        use crate::types::{Element, PgType};
        let one = PgType::Array(Element::Interval, 1).arrow();
        let two = PgType::Array(Element::Interval, 2).arrow();
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", one.clone(), true),
            Field::new("m", two.clone(), true),
        ]));
        let text: ArrayRef = Arc::new(StringArray::from(vec![
            Some("{\"1 mon -2 days 00:00:03.004\",NULL}"),
            None,
            Some("{}"),
        ]));
        let matrices: ArrayRef = Arc::new(StringArray::from(vec![
            Some("{{1 day},{-1 year}}"),
            Some("{{NULL}}"),
            None,
        ]));
        let cx = Default::default();
        let columns = vec![
            crate::types::cast_text(&text, PgType::Array(Element::Interval, 1), false, &cx)
                .unwrap(),
            crate::types::cast_text(&matrices, PgType::Array(Element::Interval, 2), false, &cx)
                .unwrap(),
        ];
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        let file = Arc::new(Schema::new(vec![
            Field::new("a", file_type(&one), true),
            Field::new("m", file_type(&two), true),
        ]));
        let bytes = encode(&to_file(&batch, &file).unwrap());
        let out = decoded(bytes, &schema, &[1, 2], 3, &[]);
        assert_eq!(out[0], batch);
    }

    // DataFusion may project columns out of table order; Parquet always returns file order.
    #[test]
    fn decode_follows_the_requested_column_order() {
        let batch = table();
        let bytes = encode(&batch);
        let projected = Arc::new(batch.schema().project(&[2, 0]).unwrap());
        let out = decoded(bytes, &projected, &[3, 1], 3, &[]);
        let out = &out[0];
        assert_eq!(out.schema(), projected);
        assert_eq!(out.column(0).as_ref(), batch.column(2).as_ref());
        assert_eq!(out.column(1).as_ref(), batch.column(0).as_ref());
    }

    #[test]
    fn empty_projection_keeps_the_row_count() {
        let batch = table();
        let bytes = encode(&batch);
        let empty = Arc::new(Schema::empty());
        let out = decoded(bytes, &empty, &[], 3, &[]);
        assert_eq!(out.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
    }

    // The file is read in batches of 1024 rows; a position counted per batch instead of per file
    // would hide the wrong rows.
    #[test]
    fn deleted_rows_are_left_out_across_reader_batches() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let ids: Vec<i64> = (0..2500).collect();
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(ids))]).unwrap();
        let bytes = encode(&batch);
        let gone = [0_usize, 1023, 1024, 1500, 2499];
        let mut deleted = Vec::new();
        for &row in &gone {
            mark_deleted(&mut deleted, 2500, row);
        }

        let out = decoded(bytes.clone(), &schema, &[1], 2500, &deleted);
        let read: Vec<i64> = out
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
            .collect();
        let want: Vec<i64> = (0..2500)
            .filter(|i| !gone.contains(&(*i as usize)))
            .collect();
        assert_eq!(read, want);

        let empty = Arc::new(Schema::empty());
        let counted = decoded(bytes, &empty, &[], 2500, &deleted);
        let counted: usize = counted.iter().map(|b| b.num_rows()).sum();
        assert_eq!(counted, 2500 - gone.len());
    }

    // ALTER TABLE leaves segments as they are. A file written after DROP COLUMN of attnum 2 holds
    // attnums 1, 3 and 4; read by position, the column of attnum 4 would be past its end, and
    // one of attnum 3 would read 4's values. Each must read its own values, or NULL when the file
    // predates it.
    #[test]
    fn columns_are_found_by_attnum_after_alter_table() {
        let batch = table();
        let bytes = encode_as(&batch, &[1, 3, 4]);
        // n (4) and id (1) are left, and a column of attnum 5 was added.
        let now = Arc::new(Schema::new(vec![
            Field::new("added", DataType::Utf8, true),
            Field::new("n", DataType::Int64, false),
            Field::new("id", DataType::Int64, false),
        ]));
        let mut deleted = Vec::new();
        mark_deleted(&mut deleted, 3, 1);
        let out = decoded(bytes.clone(), &now, &[5, 4, 1], 3, &deleted);
        let out = &out[0];
        assert_eq!(out.schema(), now);
        assert_eq!(out.column(0).null_count(), 2);
        let ints = |i: usize| out.column(i).as_primitive::<Int64Type>().values().to_vec();
        assert_eq!((ints(1), ints(2)), (vec![10, 30], vec![1, 3]));
        // Only columns the file does not have: their NULLs, one per live row.
        let added = Arc::new(now.project(&[0]).unwrap());
        let out = decoded(bytes.clone(), &added, &[5], 3, &deleted);
        let rows: usize = out.iter().map(|b| b.num_rows()).sum();
        assert_eq!((rows, out[0].column(0).null_count()), (2, 2));
        // Added with a DEFAULT, the column holds its value in the rows from before, which the
        // file has as well as those it does not.
        let filled = column(5, Some(ScalarValue::Utf8(Some("new".to_owned()))));
        for (columns, schema) in [
            (vec![&filled], added.clone()),
            (
                vec![&filled, &column(1, None)],
                Arc::new(now.project(&[0, 2]).unwrap()),
            ),
        ] {
            let out = decode(
                bytes.clone(),
                &schema,
                &columns,
                3,
                deleted.clone(),
                1024,
                None,
            );
            let out: Vec<RecordBatch> = out.unwrap().collect::<Result<_>>().unwrap();
            let text = out[0].column(0).as_string::<i32>();
            let text: Vec<Option<&str>> = text.iter().collect();
            assert_eq!(text, [Some("new"); 2]);
        }
    }

    // A scan reads a segment file's footer and the column chunks of the columns it decodes, in
    // the row groups it keeps, not the file: those parts alone give the rows the whole file does,
    // deleted ones left out, and leave out most of the bytes of a file of more columns.
    #[test]
    fn the_chunks_of_the_columns_read_are_all_a_read_needs() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("note", DataType::Utf8, true),
            Field::new("n", DataType::Int64, false),
        ]));
        let note = (0..2500).map(|i| Some(format!("a longer note, number {i}")));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(0..2500)),
                Arc::new(StringArray::from_iter(note)),
                Arc::new(Int64Array::from_iter_values((0..2500).map(|i| i * 3))),
            ],
        )
        .unwrap();
        let bytes = encode_in_groups(&batch, &[1, 2, 3], Some(1000));
        let mut deleted = Vec::new();
        for row in [3, 1999, 2000] {
            mark_deleted(&mut deleted, 2500, row);
        }
        let projected = Arc::new(schema.project(&[2, 0]).unwrap());
        let columns: Vec<Column> = [3, 1].iter().map(|&a| column(a, None)).collect();
        let columns: Vec<&Column> = columns.iter().collect();
        let metadata = ArrowReaderMetadata::load(&bytes, Default::default()).unwrap();
        let plan = plan(metadata.metadata().clone(), &columns, None).unwrap();
        let ranges = plan.ranges();
        // Three row groups, two columns each.
        assert_eq!(ranges.len(), 6);
        let needed: u64 = ranges.iter().map(|r| r.end - r.start).sum();
        assert!(
            needed * 2 < bytes.len() as u64,
            "{needed} of {}",
            bytes.len()
        );
        let parts = ranges
            .iter()
            .map(|r| bytes.slice(r.start as usize..r.end as usize))
            .collect();
        let file = FileParts::new(bytes.len() as u64, &ranges, parts);
        let read: Vec<RecordBatch> = decode_parts(
            Some(plan),
            file,
            &projected,
            &columns,
            2500,
            deleted.clone(),
            1024,
        )
        .unwrap()
        .collect::<Result<_>>()
        .unwrap();
        let whole = decoded(bytes, &projected, &[3, 1], 2500, &deleted);
        assert_eq!(read, whole);
        assert_eq!(read.iter().map(|b| b.num_rows()).sum::<usize>(), 2497);
    }

    // A segment of a table with a sort key is skipped by row group (D34). Rows of the groups
    // read must still be told deleted by their place in the file, not among the rows read; and
    // a group must not be skipped for statistics that leave its matches out.
    #[test]
    fn row_groups_the_filters_rule_out_are_skipped_and_the_rest_read_whole() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("note", DataType::Utf8, true),
            Field::new("f", DataType::Float64, true),
        ]));
        // Groups of 1000 rows: ids 0..1000, 1000..2000, 2000..2500. NULL notes in the first only,
        // NaN in the last only.
        let note = (0..2500).map(|i| (i >= 10).then(|| format!("n{i}")));
        let f = (0..2500).map(|i| Some(if i == 2400 { f64::NAN } else { i as f64 }));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(0..2500)),
                Arc::new(StringArray::from_iter(note)),
                Arc::new(Float64Array::from_iter(f)),
            ],
        )
        .unwrap();
        let bytes = encode_in_groups(&batch, &[1, 2, 3], Some(1000));
        let gone = [5_usize, 1500, 2100];
        let mut deleted = Vec::new();
        for &row in &gone {
            mark_deleted(&mut deleted, 2500, row);
        }
        let columns: Vec<Column> = [1, 2, 3].iter().map(|&a| column(a, None)).collect();
        let columns: Vec<&Column> = columns.iter().collect();
        let props = ExecutionProps::new();
        let df_schema = DFSchema::try_from(schema.as_ref().clone()).unwrap();
        let read = |expr: &Expr| {
            let physical = create_physical_expr(expr, &df_schema, &props).unwrap();
            let predicate = PruningPredicate::try_new(physical, schema.clone()).unwrap();
            let mut pruning = RowGroupPruning {
                predicate: &predicate,
                schema: &schema,
                attnums: &[1, 2, 3],
                groups: 0,
                skipped: 0,
            };
            let out = decode(
                bytes.clone(),
                &schema,
                &columns,
                2500,
                deleted.clone(),
                1024,
                Some(&mut pruning),
            );
            let out: Vec<RecordBatch> = out.unwrap().collect::<Result<_>>().unwrap();
            let ids: Vec<i64> = out
                .iter()
                .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
                .collect();
            (ids, pruning.groups, pruning.skipped)
        };
        let live = |range: std::ops::Range<i64>| -> Vec<i64> {
            range.filter(|i| !gone.contains(&(*i as usize))).collect()
        };

        let (ids, groups, skipped) = read(&col("id").gt_eq(lit(1400_i64)));
        assert_eq!((groups, skipped), (3, 1));
        assert_eq!(ids, live(1000..2500));
        let (ids, _, skipped) = read(&col("id").lt(lit(900_i64)));
        assert_eq!((ids, skipped), (live(0..1000), 2));
        // Only the first group has NULLs: the others' null counts rule them out.
        let (ids, _, skipped) = read(&col("note").is_null());
        assert!(
            ids == live(0..1000) && skipped == 2,
            "IS NULL: {skipped} skipped"
        );
        let (ids, _, skipped) = read(&col("f").gt(lit(1e9_f64)));
        assert!(
            ids == live(0..2500) && skipped == 0,
            "f > 1e9: {skipped} skipped"
        );
    }
}
