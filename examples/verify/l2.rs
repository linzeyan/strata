//! L2: columnstore tables. Rows land in the leaf heap, the flusher moves them into Parquet
//! segments in the bucket, and reads see every row exactly once throughout.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use tokio_postgres::Client;

use crate::common::*;

const BATCHES: i64 = 40;
const BATCH: i64 = 2_500;
const ROWS: i64 = BATCHES * BATCH;
const DEVICES: i64 = 50;
const PREFIX: &str = "segments/metrics";

/// Expected `count(*), sum(value), count(DISTINCT id), count(tag)` after ids 1..=n.
/// value = id / 4 keeps every partial sum exact in float8, whatever order the rows are summed in.
fn expected(n: i64) -> [f64; 4] {
    let tagged = n - n / 10;
    [
        n as f64,
        (n * (n + 1)) as f64 / 8.0,
        n as f64,
        tagged as f64,
    ]
}

async fn totals(agg: &Client) -> Result<[f64; 4]> {
    let row = first_row(
        agg,
        "SELECT count(*), sum(value), count(DISTINCT id), count(tag) FROM metrics",
    )
    .await?;
    Ok([
        parse(&row[0])?,
        parse(&row[1])?,
        parse(&row[2])?,
        parse(&row[3])?,
    ])
}

pub async fn checks(log: &str) -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    let leaves = connect_leaves().await?;
    let bucket = bucket()?;

    // 1. Constraints a columnstore table cannot keep are refused: its keys are checked when each
    // statement ends (D8).
    exec(&agg, "DROP TABLE IF EXISTS metrics").await?;
    refused(
        &agg,
        "CREATE TABLE bad_cs (id bigint PRIMARY KEY DEFERRABLE, v int) \
         WITH (shard_key = 'id', storage = 'columnstore')",
        "columnstore tables take PRIMARY KEY and UNIQUE constraints only",
    )
    .await?;
    refused(
        &agg,
        "CREATE TABLE bad_storage (id bigint NOT NULL) WITH (shard_key = 'id', storage = 'heap')",
        "storage must be",
    )
    .await?;
    for leaf in &leaves {
        let n = scalar(
            leaf,
            "SELECT count(*) FROM pg_tables WHERE tablename LIKE 'bad%'",
        )
        .await?;
        ensure!(n == "0", "a refused CREATE TABLE left {n} tables behind");
    }
    pass("columnstore refuses unique constraints and unknown storage");

    // 2. Inserts interleave with flushes; every read in between is exact.
    exec(
        &agg,
        "CREATE TABLE metrics (id bigint NOT NULL, device int NOT NULL, value float8 NOT NULL, \
         tag text, at timestamptz NOT NULL) WITH (shard_key = 'id', storage = 'columnstore')",
    )
    .await?;
    for b in 0..BATCHES {
        let (lo, hi) = (b * BATCH + 1, (b + 1) * BATCH);
        let inserted = affected(
            &agg,
            &format!(
                "INSERT INTO metrics SELECT value, CAST(value % {DEVICES} AS INT), \
                 CAST(value AS DOUBLE) / 4, \
                 CASE WHEN value % 10 = 0 THEN NULL ELSE 'd' || CAST(value % {DEVICES} AS VARCHAR) END, \
                 to_timestamp(1700000000 + value) FROM generate_series({lo}, {hi}) AS value"
            ),
        )
        .await?;
        ensure!(inserted == BATCH as u64, "batch {b} inserted {inserted}");
        let got = totals(&agg).await?;
        ensure!(
            got == expected(hi),
            "after batch {b}: count, sum, distinct ids, tags = {got:?}, want {:?}",
            expected(hi)
        );
    }
    let flushes = count_log_lines(log, "flush", "metrics")?;
    ensure!(flushes > 0, "no flush ran while inserting");
    pass(&format!(
        "{BATCHES} inserts of {BATCH} rows: exact after each, {flushes} flushes in between"
    ));

    // 3. Once flushing settles, heap rows plus segment rows equal what was inserted, and the
    // bucket holds exactly the segments the leaves reference.
    wait_for_flush(&leaves, "metrics").await?;
    let (mut hot, mut cold) = (0_i64, 0_i64);
    let mut paths = BTreeSet::new();
    for p in 0..PARTITIONS {
        let leaf = leaf_of(&leaves, p);
        hot += parse::<i64>(&scalar(leaf, &format!("SELECT count(*) FROM p{p}.metrics")).await?)?;
        let segments = rows(
            leaf,
            &format!(
                "SELECT path, row_count FROM strata.segments \
                 WHERE table_name = 'metrics' AND partition = {p}"
            ),
        )
        .await?;
        ensure!(!segments.is_empty(), "partition {p} has no segments");
        for row in segments {
            cold += parse::<i64>(&row[1])?;
            paths.insert(row[0].clone());
        }
    }
    ensure!(hot + cold == ROWS, "heap {hot} + segments {cold} != {ROWS}");
    let objects = object_keys(&bucket, PREFIX).await?;
    ensure!(
        objects == paths,
        "bucket objects differ from referenced segments: {} objects, {} references",
        objects.len(),
        paths.len()
    );
    pass(&format!(
        "{hot} hot + {cold} segment rows; {} segment files, all referenced",
        paths.len()
    ));

    // 4. Queries over segments and heap together.
    let got = totals(&agg).await?;
    ensure!(got == expected(ROWS), "totals {got:?}");
    let per_device = rows(
        &agg,
        "SELECT device, count(*) FROM metrics GROUP BY device ORDER BY device",
    )
    .await?;
    let want: Vec<Vec<String>> = (0..DEVICES)
        .map(|d| vec![d.to_string(), (ROWS / DEVICES).to_string()])
        .collect();
    ensure!(per_device == want, "per-device counts {per_device:?}");
    let epochs = first_row(
        &agg,
        "SELECT date_part('epoch', min(at)), date_part('epoch', max(at)) FROM metrics",
    )
    .await?;
    let (lo, hi): (f64, f64) = (parse(&epochs[0])?, parse(&epochs[1])?);
    ensure!(
        lo == 1_700_000_001.0 && hi == (1_700_000_000 + ROWS) as f64,
        "timestamps span {lo}..{hi}"
    );
    // Only the newest rows stay hot, so id 4242 must come from a segment.
    for p in 0..PARTITIONS {
        let sql = format!("SELECT count(*) FROM p{p}.metrics WHERE id = 4242");
        let n = scalar(leaf_of(&leaves, p), &sql).await?;
        ensure!(n == "0", "id 4242 is still in the heap of partition {p}");
    }
    let row = first_row(
        &agg,
        "SELECT value, tag, device, id FROM metrics WHERE id = 4242",
    )
    .await?;
    ensure!(
        row == ["1060.5", "d42", "42", "4242"],
        "point query returned {row:?}"
    );
    ensure_partitions(log, "scan", "metrics", |n| n == 1)?;
    let nulls = scalar(&agg, "SELECT count(*) FROM metrics WHERE tag IS NULL").await?;
    ensure!(
        nulls == (ROWS / 10).to_string(),
        "NULL tags counted {nulls}"
    );
    pass("aggregates, GROUP BY, timestamps, NULLs and point queries read segments correctly");

    // 5. Each flush kept the file it uploaded in the segment cache, so no scan downloads one.
    totals(&agg).await?;
    let (read, cached) = segment_reads(log)?;
    ensure!(
        read > 0 && cached == read,
        "{cached} of {read} segments read from the cache"
    );
    pass(&format!(
        "all {read} segments read from the cache the flushes filled"
    ));

    // 6. GC removes files no segment references, and only those.
    let orphan = Path::from(format!("{PREFIX}/p0/orphan.parquet"));
    bucket
        .put(&orphan, PutPayload::from_static(b"not a segment"))
        .await?;
    wait_until(Duration::from_secs(15), "gc to remove the orphan", || {
        let (bucket, orphan) = (&bucket, &orphan);
        async move { Ok(bucket.head(orphan).await.is_err()) }
    })
    .await?;
    let objects = object_keys(&bucket, PREFIX).await?;
    ensure!(objects == paths, "gc removed a referenced segment");
    ensure!(
        totals(&agg).await? == expected(ROWS),
        "totals changed after gc"
    );
    pass("gc removes an orphan file and keeps every referenced segment");
    Ok(())
}

pub async fn restart(log: &str) -> Result<()> {
    let agg = connect(&aggregator()?).await?;

    let got = totals(&agg).await?;
    ensure!(got == expected(ROWS), "after restart totals are {got:?}");
    pass("columnstore data survives an aggregator restart");

    // verify-l2.sh starts this aggregator without STRATA_SEGMENT_CACHE_DIR, so its cache is the
    // default one: under HOME, named after the listen address.
    let (host, port) = listen()?;
    let dir = PathBuf::from(std::env::var("HOME").context("HOME")?)
        .join(format!(".cache/strata/segments-{host}-{port}"));
    ensure!(
        dir.join(".lock").exists(),
        "no segment cache in {}",
        dir.display()
    );
    // An aggregator with a new cache directory downloads; what it downloads, it keeps.
    let (read, cached) = segment_reads(log)?;
    ensure!(
        read > 0 && cached == 0,
        "{cached} of {read} segments came from the cache of the aggregator before"
    );
    totals(&agg).await?;
    let (again, cached) = segment_reads(log)?;
    ensure!(
        cached == again,
        "{cached} of {again} segments read from the cache the first scan filled"
    );
    pass(&format!(
        "the restarted aggregator, with no cache directory set, downloads {read} segments once, \
         then reads them from its default cache"
    ));
    Ok(())
}

/// The aggregator `restart` ran on, started again with the same cache directory.
pub async fn reopen(log: &str) -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    let leaves = connect_leaves().await?;
    let bucket = bucket()?;

    // What the aggregator before kept is read again, not downloaded: segment keys never repeat
    // (D24).
    let got = totals(&agg).await?;
    ensure!(got == expected(ROWS), "after reopening totals are {got:?}");
    let (read, cached) = segment_reads(log)?;
    let downloaded = log_number(&last_log_line(log, "scan", "metrics")?, "downloaded")?;
    ensure!(
        read > 0 && cached == read && downloaded == 0,
        "{cached} of {read} segments read from the cache the aggregator before kept, \
         {downloaded} bytes downloaded"
    );
    pass(&format!(
        "an aggregator started again reads all {read} segments from the cache it kept"
    ));
    let (host, port) = listen()?;
    let dir = PathBuf::from(std::env::var("HOME").context("HOME")?)
        .join(format!(".cache/strata/segments-{host}-{port}"));

    let files = object_keys(&bucket, PREFIX).await?.len();
    exec(&agg, "DROP TABLE metrics").await?;
    // A scan reads segment files after its leaf transaction ends: DROP retires them, and GC
    // deletes them once the grace period has passed (D16).
    let mut retired = 0;
    for leaf in &leaves {
        let n = scalar(
            leaf,
            &format!("SELECT count(*) FROM strata.retired WHERE path LIKE '{PREFIX}/%'"),
        )
        .await?;
        retired += n.parse::<usize>()?;
    }
    ensure!(
        retired > 0 && object_keys(&bucket, PREFIX).await?.len() == files,
        "right after DROP TABLE, {retired} files retired and {} of {files} left",
        object_keys(&bucket, PREFIX).await?.len()
    );
    for _ in 0..100 {
        if object_keys(&bucket, PREFIX).await?.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    for leaf in &leaves {
        let tables = scalar(
            leaf,
            "SELECT count(*) FROM pg_tables WHERE tablename = 'metrics'",
        )
        .await?;
        let segments = scalar(
            leaf,
            "SELECT count(*) FROM strata.segments WHERE table_name = 'metrics'",
        )
        .await?;
        ensure!(
            tables == "0" && segments == "0",
            "leaf keeps {tables} tables and {segments} segment rows"
        );
    }
    let objects = object_keys(&bucket, PREFIX).await?;
    ensure!(
        objects.is_empty(),
        "{} segment files left 20 s after DROP TABLE",
        objects.len()
    );
    let cached = std::fs::read_dir(&dir)?
        .filter(|e| {
            e.as_ref().is_ok_and(|e| {
                e.path()
                    .extension()
                    .is_some_and(|x| x == "file" || x == "part")
            })
        })
        .count();
    ensure!(cached == 0, "{cached} files left in {}", dir.display());
    pass(&format!(
        "DROP TABLE removes partitions and segment metadata, retires {retired} segment files, which \
         GC deletes with their cached copies after the grace period"
    ));
    Ok(())
}

/// `read` and `cached` of the last scan of metrics.
fn segment_reads(log: &str) -> Result<(usize, usize)> {
    let line = last_log_line(log, "scan", "metrics")?;
    Ok((log_number(&line, "read")?, log_number(&line, "cached")?))
}

async fn object_keys(bucket: &impl ObjectStore, prefix: &str) -> Result<BTreeSet<String>> {
    let objects: Vec<_> = bucket.list(Some(&Path::from(prefix))).try_collect().await?;
    Ok(objects
        .into_iter()
        .map(|o| o.location.as_ref().to_owned())
        .collect())
}
