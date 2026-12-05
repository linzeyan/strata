//! L4: UPDATE and DELETE on columnstore tables. Every statement runs against a columnstore table
//! and a rowstore copy; affected counts and contents must stay identical while rows sit in
//! segments, move back into the heap, get flushed again, and are compacted into new segments.

use std::collections::BTreeSet;
use std::time::Duration;

use anyhow::{Result, ensure};
use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::Int32Type;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use tokio_postgres::Client;

use crate::common::*;

const BATCH: i64 = 5_000;
const LOADED: i64 = 50_000;
const COLUMNS: &str = "(id bigint NOT NULL, device int NOT NULL, value float8 NOT NULL, tag text, \
                       at timestamptz NOT NULL)";
const TABLES: [&str; 2] = ["ledger", "ledger_row"];

/// Statements on flushed rows, with the rows each affects. device = id % 50, value = id / 4,
/// tag = 'd' || device except NULL when id % 10 = 0.
const ON_SEGMENTS: [(&str, u64); 10] = [
    ("DELETE FROM {t} WHERE id BETWEEN 10001 AND 12000", 2_000),
    // 1000 rows of device 7, 40 of them already deleted.
    ("DELETE FROM {t} WHERE device = 7", 960),
    // Multiples of 1000 except 11000 and 12000.
    ("UPDATE {t} SET value = value + 1 WHERE id % 1000 = 0", 48),
    // Moves 960 segment rows into the heap ...
    ("UPDATE {t} SET value = value * 2 WHERE device = 3", 960),
    // ... where the same statement must find each of them exactly once.
    ("UPDATE {t} SET value = value * 2 WHERE device = 3", 960),
    // ids 45001..=50000 of devices 0..=9 except 7.
    (
        "UPDATE {t} SET tag = 'moved', device = device + 100 WHERE id > 45000 AND device < 10",
        900,
    ),
    ("UPDATE {t} SET tag = NULL WHERE tag = 'd11'", 960),
    ("DELETE FROM {t} WHERE id = 4242", 1),
    ("DELETE FROM {t} WHERE id = 4242", 0),
    ("UPDATE {t} SET value = 0 WHERE id = 50", 1),
];

pub async fn checks(log: &str) -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    let leaves = connect_leaves().await?;

    // 1. The same rows in a columnstore table, all flushed, and in a rowstore copy.
    for (table, storage) in TABLES.iter().zip(["columnstore", "rowstore"]) {
        exec(&agg, &format!("DROP TABLE IF EXISTS {table}")).await?;
        exec(
            &agg,
            &format!(
                "CREATE TABLE {table} {COLUMNS} WITH (shard_key = 'id', storage = '{storage}')"
            ),
        )
        .await?;
    }
    for b in 0..LOADED / BATCH {
        insert_batch(&agg, b).await?;
        wait_for_flush(&leaves, "ledger").await?;
    }
    compare(&agg).await?;
    pass("columnstore table flushed into segments, rowstore copy identical");

    // 2. UPDATE / DELETE on segment rows.
    for (statement, want) in ON_SEGMENTS {
        let affected = apply(&agg, statement).await?;
        ensure!(
            affected == want,
            "{statement}: {affected} rows, want {want}"
        );
        compare(&agg).await?;
    }
    ensure_partitions(log, "delete", "ledger", |n| n == 1)?;
    let mut vectors = 0;
    let mut hot = 0;
    for p in 0..PARTITIONS {
        let leaf = leaf_of(&leaves, p);
        let sql = format!(
            "SELECT count(*) FROM strata.segments \
             WHERE table_name = 'ledger' AND partition = {p} AND deleted <> ''"
        );
        vectors += parse::<i64>(&scalar(leaf, &sql).await?)?;
        hot += parse::<i64>(&scalar(leaf, &format!("SELECT count(*) FROM p{p}.ledger")).await?)?;
    }
    ensure!(
        vectors > 0 && hot > 0,
        "{vectors} segments with deletion vectors, {hot} hot rows"
    );
    pass(&format!(
        "{} statements on segment rows match the rowstore ({vectors} deletion vectors, {hot} rows moved to the heap)",
        ON_SEGMENTS.len()
    ));

    // 3. Statements right after each insert, while the flusher moves hot rows (including
    // updated ones) into new segments.
    for b in LOADED / BATCH..2 * LOADED / BATCH {
        insert_batch(&agg, b).await?;
        let device = b % 50;
        let updated = apply(
            &agg,
            &format!("UPDATE {{t}} SET value = value + 0.25 WHERE device = {device}"),
        )
        .await?;
        ensure!(updated > 0, "device {device} matched no rows");
        apply(&agg, &format!("DELETE FROM {{t}} WHERE id % 97 = {b}")).await?;
    }
    wait_for_flush(&leaves, "ledger").await?;
    compare(&agg).await?;
    // Device 3 rows were moved to the heap and flushed again since; change them once more.
    let again = apply(&agg, "UPDATE {t} SET value = value - 1 WHERE device = 3").await?;
    ensure!(again > 0, "device 3 matched no rows");
    compare(&agg).await?;
    let flushes = count_log_lines(log, "flush", "ledger")?;
    pass(&format!(
        "statements interleaved with {flushes} flushes match the rowstore"
    ));

    // 4. A sort key (D34): a flush writes the segment in its order, and a scan filtering on it
    // skips row groups that the same rows in a table without one cannot.
    for (table, sort_key) in SORT_TABLES.iter().zip([", sort_key = 'at'", ""]) {
        exec(&agg, &format!("DROP TABLE IF EXISTS {table}")).await?;
        exec(
            &agg,
            &format!(
                "CREATE TABLE {table} (g int NOT NULL, at int NOT NULL, n bigint NOT NULL) \
                 WITH (shard_key = 'g', storage = 'columnstore'{sort_key})"
            ),
        )
        .await?;
    }
    insert_shuffled(&agg, &leaves, 0, SORT_ROWS).await?;
    let groups = sorted_segments(&leaves, &bucket()?, 1).await?;
    let (sorted, unsorted) = narrow_scans(&agg, log).await?;
    pass(&format!(
        "a flush writes a table's segment in sort key order ({groups:?} row groups); at < 1000 \
         skipped {sorted}, without a sort key {unsorted}"
    ));
    Ok(())
}

/// This aggregator compacts every 200 ms, with a 2 s GC grace period (verify-l4.sh).
pub async fn restart(log: &str) -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    let leaves = connect_leaves().await?;
    let bucket = bucket()?;
    compare(&agg).await?;
    pass("deletion vectors survive an aggregator restart");

    // 4. Compaction merges each partition's small segments into one, leaving deleted rows out.
    let (before, _) = segments(&leaves).await?;
    wait_until(Duration::from_secs(30), "compaction of ledger", || {
        let leaves = &leaves;
        async move {
            let (count, vectors) = segments(leaves).await?;
            Ok(count == PARTITIONS as i64 && vectors == 0)
        }
    })
    .await?;
    compare(&agg).await?;
    let compactions = count_log_lines(log, "compact", "ledger")?;
    pass(&format!(
        "{compactions} compactions turned {before} segments into one per partition without \
         deletion vectors; contents still match the rowstore"
    ));

    // 5. The replaced files outlive the grace period, then GC deletes them: the bucket ends up
    // holding exactly the files the leaves list.
    let mut listed = BTreeSet::new();
    for p in 0..PARTITIONS {
        let sql = format!(
            "SELECT path FROM strata.segments WHERE table_name = 'ledger' AND partition = {p}"
        );
        listed.extend(column(leaf_of(&leaves, p), &sql).await?);
    }
    wait_until(Duration::from_secs(30), "gc of the replaced files", || {
        let (bucket, listed) = (&bucket, &listed);
        async move {
            let objects: Vec<_> = bucket
                .list(Some(&Path::from("segments/ledger")))
                .try_collect()
                .await?;
            let objects: BTreeSet<String> = objects
                .into_iter()
                .map(|o| o.location.as_ref().to_owned())
                .collect();
            Ok(objects == *listed)
        }
    })
    .await?;
    for leaf in &leaves {
        let retired = scalar(leaf, "SELECT count(*) FROM strata.retired").await?;
        ensure!(retired == "0", "{retired} retired files still listed");
    }
    compare(&agg).await?;
    pass("gc deletes the replaced files after the grace period, and only those");

    // 6. Compaction merges the small segments of a table with a sort key in its order: their
    // rows overlap, so a file of one after the other would not be sorted.
    for b in 0..FANOUT {
        let from = SORT_ROWS + b * SMALL_ROWS;
        insert_shuffled(&agg, &leaves, from, from + SMALL_ROWS).await?;
    }
    for table in SORT_TABLES {
        wait_until(
            Duration::from_secs(30),
            "compaction of the small segments",
            || {
                let leaves = &leaves;
                async move { Ok(segment_paths(leaves, table).await?.len() == 2) }
            },
        )
        .await?;
    }
    let groups = sorted_segments(&leaves, &bucket, 2).await?;
    let (sorted, unsorted) = narrow_scans(&agg, log).await?;
    pass(&format!(
        "compaction merges segments in sort key order ({groups:?} row groups); at < 1000 \
         skipped {sorted}, without a sort key {unsorted}"
    ));

    for table in TABLES.iter().chain(&SORT_TABLES) {
        exec(&agg, &format!("DROP TABLE {table}")).await?;
    }
    Ok(())
}

/// The sort key check's tables, with and without one. Their rows are all in one partition (g is
/// 1), with `at` in shuffled order.
const SORT_TABLES: [&str; 2] = ["sorted", "unsorted"];
/// Rows of the first flush: five row groups of up to ROW_GROUP_ROWS (16384).
const SORT_ROWS: i64 = 80_000;
/// Rows of each later flush, small enough for compaction to merge FANOUT of them.
const SMALL_ROWS: i64 = 5_000;
const FANOUT: i64 = 4;

/// Inserts rows `from..to` into both tables and waits for them to be flushed.
async fn insert_shuffled(agg: &Client, leaves: &[Client], from: i64, to: i64) -> Result<()> {
    for table in SORT_TABLES {
        // 7919 is prime to 80000: `at` takes every value below it, out of order.
        exec(
            agg,
            &format!(
                "INSERT INTO {table} SELECT 1, CAST((value * 7919) % 80000 AS INT), value \
                 FROM generate_series({from}, {}) AS value ",
                to - 1
            ),
        )
        .await?;
        wait_for_flush(leaves, table).await?;
    }
    Ok(())
}

async fn segment_paths(leaves: &[Client], table: &str) -> Result<Vec<String>> {
    let mut paths = Vec::new();
    for p in 0..PARTITIONS {
        let sql = format!(
            "SELECT path FROM strata.segments WHERE table_name = '{table}' AND partition = {p} \
             ORDER BY id"
        );
        paths.extend(column(leaf_of(leaves, p), &sql).await?);
    }
    Ok(paths)
}

/// `sorted` has `want` segments, each in `at` order, read from the bucket; their row groups.
async fn sorted_segments(
    leaves: &[Client],
    bucket: &impl ObjectStore,
    want: usize,
) -> Result<Vec<usize>> {
    let paths = segment_paths(leaves, SORT_TABLES[0]).await?;
    ensure!(paths.len() == want, "{} segments, want {want}", paths.len());
    let mut groups = Vec::new();
    for path in paths {
        let bytes = bucket
            .get(&Path::from(path.as_str()))
            .await?
            .bytes()
            .await?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
        groups.push(builder.metadata().num_row_groups());
        let mut last = i32::MIN;
        for batch in builder.build()? {
            let batch = batch?;
            let at = batch
                .column_by_name("at")
                .expect("at")
                .as_primitive::<Int32Type>();
            for value in at.values().iter().copied() {
                ensure!(value >= last, "{path}: at {value} after {last}");
                last = value;
            }
        }
    }
    Ok(groups)
}

/// Rows with at < 1000 from both tables, which must agree; the row groups each scan skipped, the
/// sorted table's at least one, the other's none.
async fn narrow_scans(agg: &Client, log: &str) -> Result<(String, String)> {
    let mut found = Vec::new();
    let mut skipped = Vec::new();
    for table in SORT_TABLES {
        let sql = format!("SELECT at, n FROM {table} WHERE at < 1000 ORDER BY n");
        found.push(rows(agg, &sql).await?);
        let line = last_log_line(log, "scan", table)?;
        let (groups, skips) = (
            log_number(&line, "row_groups")?,
            log_number(&line, "row_groups_skipped")?,
        );
        skipped.push((skips, format!("{skips} of {groups}")));
    }
    ensure!(
        found[0] == found[1],
        "sorted and unsorted differ for at < 1000"
    );
    ensure!(!found[0].is_empty(), "no rows with at < 1000");
    ensure!(
        skipped[0].0 > 0 && skipped[1].0 == 0,
        "row groups skipped: sorted {}, unsorted {}",
        skipped[0].1,
        skipped[1].1
    );
    Ok((skipped[0].1.clone(), skipped[1].1.clone()))
}

/// ledger's segments, and how many of them have a deletion vector.
async fn segments(leaves: &[Client]) -> Result<(i64, i64)> {
    let (mut count, mut vectors) = (0, 0);
    for p in 0..PARTITIONS {
        let row = first_row(
            leaf_of(leaves, p),
            &format!(
                "SELECT count(*), count(*) FILTER (WHERE deleted <> '') FROM strata.segments \
                 WHERE table_name = 'ledger' AND partition = {p}"
            ),
        )
        .await?;
        count += parse::<i64>(&row[0])?;
        vectors += parse::<i64>(&row[1])?;
    }
    Ok((count, vectors))
}

async fn insert_batch(agg: &Client, b: i64) -> Result<()> {
    let (lo, hi) = (b * BATCH + 1, (b + 1) * BATCH);
    for table in TABLES {
        exec(
            agg,
            &format!(
                "INSERT INTO {table} SELECT value, CAST(value % 50 AS INT), \
                 CAST(value AS DOUBLE) / 4, \
                 CASE WHEN value % 10 = 0 THEN NULL ELSE 'd' || CAST(value % 50 AS VARCHAR) END, \
                 to_timestamp(1700000000 + value) FROM generate_series({lo}, {hi}) AS value"
            ),
        )
        .await?;
    }
    Ok(())
}

/// Runs `statement` (with `{t}` for the table) on both tables; returns the shared row count.
async fn apply(agg: &Client, statement: &str) -> Result<u64> {
    let columnstore = affected(agg, &statement.replace("{t}", TABLES[0])).await?;
    let rowstore = affected(agg, &statement.replace("{t}", TABLES[1])).await?;
    ensure!(
        columnstore == rowstore,
        "{statement}: columnstore {columnstore} rows, rowstore {rowstore}"
    );
    Ok(columnstore)
}

/// Both tables hold the same rows, and no id appears twice. Every value is a multiple of 0.25
/// far below 2^53, so float sums are exact in any order.
async fn compare(agg: &Client) -> Result<()> {
    let queries = [
        "SELECT count(*), count(DISTINCT id), sum(value), sum(device), count(tag), min(id), max(id) \
         FROM {t}",
        "SELECT device, count(*), sum(value), count(tag), sum(id) FROM {t} \
         GROUP BY device ORDER BY device",
    ];
    for query in queries {
        let columnstore = rows(agg, &query.replace("{t}", TABLES[0])).await?;
        let rowstore = rows(agg, &query.replace("{t}", TABLES[1])).await?;
        ensure!(
            columnstore == rowstore,
            "{query}\n  columnstore {columnstore:?}\n  rowstore    {rowstore:?}"
        );
    }
    let totals = first_row(
        agg,
        &format!("SELECT count(*), count(DISTINCT id) FROM {}", TABLES[0]),
    )
    .await?;
    ensure!(totals[0] == totals[1], "duplicate ids: {totals:?}");
    Ok(())
}
