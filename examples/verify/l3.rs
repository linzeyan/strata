//! L3: segment elimination. Each segment records per-column min/max; scans skip the segments
//! the filters rule out and still return what a rowstore copy of the same rows returns.

use anyhow::{Result, ensure};
use tokio_postgres::Client;

use crate::common::*;

const ROWS: i64 = 100_000;
/// Waiting for the flush after every batch makes each segment cover one batch of consecutive
/// ids (and timestamps), which is what lets range filters skip segments.
const BATCH: i64 = 5_000;
const COLUMNS: &str = "(id bigint NOT NULL, device int NOT NULL, value float8 NOT NULL, tag text, \
                       at timestamptz NOT NULL)";

#[derive(Clone, Copy, Debug)]
enum Skips {
    /// More than half of the scanned segments.
    Most,
    Some,
    None,
}

/// Filters with the number of rows they match. at = 1700000000 + id seconds, value = id / 4,
/// device = id % 50, tag = 'd' || device except NULL when id % 10 = 0.
const CASES: [(&str, i64, Skips); 8] = [
    ("id BETWEEN 50001 AND 51000", 1_000, Skips::Most),
    ("id > 99000", 1_000, Skips::Most),
    ("id < 1000 OR id > 99000", 1_999, Skips::Most),
    ("value < 100", 399, Skips::Most),
    ("device = 3 AND id < 5000", 100, Skips::Most),
    // 2023-11-15T12:00:00Z is 1700049600, so ids from 49600 on.
    (
        "at >= '2023-11-15T12:00:00Z'",
        ROWS - 49_600 + 1,
        Skips::Some,
    ),
    // Every segment spans all devices and tags, so min/max cannot rule any out.
    ("device = 3", 2_000, Skips::None),
    ("tag = 'd7'", 2_000, Skips::None),
];

pub async fn checks(log: &str) -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    let leaves = connect_leaves().await?;

    // 1. The same rows in a columnstore table and in a rowstore copy.
    for (table, storage) in [("readings", "columnstore"), ("readings_row", "rowstore")] {
        exec(&agg, &format!("DROP TABLE IF EXISTS {table}")).await?;
        exec(
            &agg,
            &format!(
                "CREATE TABLE {table} {COLUMNS} WITH (shard_key = 'id', storage = '{storage}')"
            ),
        )
        .await?;
    }
    for b in 0..ROWS / BATCH {
        let (lo, hi) = (b * BATCH + 1, (b + 1) * BATCH);
        for table in ["readings", "readings_row"] {
            exec(
                &agg,
                &format!(
                    "INSERT INTO {table} SELECT value, CAST(value % 50 AS INT), \
                     CAST(value AS DOUBLE) / 4, \
                     CASE WHEN value % 10 = 0 THEN NULL ELSE 'd' || CAST(value % 50 AS VARCHAR) END, \
                     to_timestamp(1700000000 + value) FROM generate_series({lo}, {hi}) AS value"
                ),
            )
            .await?;
        }
        wait_for_flush(&leaves, "readings").await?;
    }
    let segments: i64 = parse(
        &scalar(
            &leaves[0],
            "SELECT count(*) FROM strata.segments WHERE table_name = 'readings'",
        )
        .await?,
    )?;
    ensure!(
        segments >= 4 * (ROWS / BATCH) / 2,
        "leaf 1 holds only {segments} segments"
    );
    pass("columnstore and rowstore copies loaded, one segment per batch and partition");

    // 2. Every filter returns what the rowstore copy returns, skipping segments as expected.
    for (filter, want, skips) in CASES {
        check_case(&agg, log, filter, want, skips).await?;
    }
    pass("range, OR, float, timestamp and mixed filters skip segments and match the rowstore");

    // 3. A point query on the shard key reads one partition and one of its segments.
    let row = first_row(&agg, "SELECT value FROM readings WHERE id = 4242").await?;
    ensure!(row == ["1060.5"], "point query returned {row:?}");
    let line = last_log_line(log, "scan", "readings")?;
    let partitions = log_list(&line, "partitions")?.len();
    let (segments, skipped) = (
        log_number(&line, "segments")?,
        log_number(&line, "skipped")?,
    );
    ensure!(
        partitions == 1 && segments - skipped == 1,
        "point query read {partitions} partitions and {} of {segments} segments",
        segments - skipped
    );
    pass(&format!(
        "point query reads 1 partition and 1 of its {segments} segments"
    ));
    Ok(())
}

pub async fn restart(log: &str) -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    let (filter, want, skips) = CASES[0];
    check_case(&agg, log, filter, want, skips).await?;
    pass("segment bounds survive an aggregator restart");
    for table in ["readings", "readings_row"] {
        exec(&agg, &format!("DROP TABLE {table}")).await?;
    }
    Ok(())
}

async fn check_case(agg: &Client, log: &str, filter: &str, want: i64, skips: Skips) -> Result<()> {
    let query = |table: &str| {
        format!(
            "SELECT count(*), sum(value), min(id), max(id), count(tag) FROM {table} WHERE {filter}"
        )
    };
    let rowstore = first_row(agg, &query("readings_row")).await?;
    let columnstore = first_row(agg, &query("readings")).await?;
    ensure!(
        columnstore == rowstore,
        "{filter}: columnstore {columnstore:?}, rowstore {rowstore:?}"
    );
    let count: i64 = parse(&columnstore[0])?;
    ensure!(count == want, "{filter}: {count} rows, want {want}");

    let line = last_log_line(log, "scan", "readings")?;
    let (segments, skipped) = (
        log_number(&line, "segments")?,
        log_number(&line, "skipped")?,
    );
    let ok = match skips {
        Skips::Most => skipped * 2 > segments,
        Skips::Some => skipped > 0 && skipped < segments,
        Skips::None => skipped == 0,
    };
    ensure!(
        ok,
        "{filter}: skipped {skipped} of {segments} segments, want {skips:?}"
    );
    println!("  {filter}: {count} rows, skipped {skipped} of {segments} segments");
    Ok(())
}
