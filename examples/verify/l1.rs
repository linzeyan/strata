//! L1: a distributed rowstore. Every result read through the aggregator is compared with what
//! the leaves hold directly.

use std::time::Duration;

use anyhow::{Result, ensure};
use tokio_postgres::Client;

use crate::common::*;

const ROWS: i64 = 100_000;
/// Rows left after the checks: the series, minus user_id 8 (1000 rows). The VALUES row is
/// inserted and deleted again.
const FINAL_ROWS: i64 = ROWS - 1000;

pub async fn checks(log: &str) -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    let leaves = connect_leaves().await?;

    // 1. Partition layout: p % leaves decides the host.
    for (i, leaf) in leaves.iter().enumerate() {
        let got = column(
            leaf,
            "SELECT nspname FROM pg_namespace WHERE nspname ~ '^p[0-9]+$' ORDER BY nspname",
        )
        .await?;
        let want: Vec<String> = (0..PARTITIONS)
            .filter(|p| p % leaves.len() == i)
            .map(|p| format!("p{p}"))
            .collect();
        ensure!(got == want, "leaf {i} hosts {got:?}, want {want:?}");
    }
    pass(&format!(
        "{PARTITIONS} partitions spread over {} leaves",
        leaves.len()
    ));

    // 2. CREATE TABLE lands in every partition.
    exec(&agg, "DROP TABLE IF EXISTS events").await?;
    exec(
        &agg,
        "CREATE TABLE events (id bigint PRIMARY KEY, user_id int NOT NULL, amount float8 NOT NULL, \
         note text, created_at timestamptz NOT NULL) WITH (shard_key = 'id')",
    )
    .await?;
    for (i, leaf) in leaves.iter().enumerate() {
        let n = scalar(
            leaf,
            "SELECT count(*) FROM pg_tables WHERE tablename = 'events'",
        )
        .await?;
        let want = (0..PARTITIONS).filter(|p| p % leaves.len() == i).count();
        ensure!(
            n == want.to_string(),
            "leaf {i} has {n} partition tables for events, want {want}"
        );
    }
    pass("CREATE TABLE creates the table in all partitions");

    // 3. INSERT spreads rows; aggregator totals equal the sum over leaves.
    // amount = id / 4 keeps every sum exact in float8, so totals compare with ==.
    let inserted = affected(
        &agg,
        &format!(
            "INSERT INTO events SELECT value, CAST(value % 100 AS INT), CAST(value AS DOUBLE) / 4, \
             'note ' || CAST(value AS VARCHAR), to_timestamp(1700000000 + value) \
             FROM generate_series(1, {ROWS}) AS value"
        ),
    )
    .await?;
    ensure!(
        inserted == ROWS as u64,
        "INSERT reported {inserted} rows, want {ROWS}"
    );
    let values = affected(
        &agg,
        "INSERT INTO events VALUES (0, 1000, 0.25, NULL, '2024-01-01T00:00:00Z')",
    )
    .await?;
    ensure!(values == 1, "INSERT VALUES reported {values} rows");

    let (mut count, mut sum) = (0_i64, 0_f64);
    for p in 0..PARTITIONS {
        let row = first_row(
            leaf_of(&leaves, p),
            &format!("SELECT count(*), sum(amount) FROM p{p}.events"),
        )
        .await?;
        let n: i64 = parse(&row[0])?;
        ensure!(n > 0, "partition {p} received no rows");
        count += n;
        sum += parse::<f64>(&row[1])?;
    }
    let total = first_row(
        &agg,
        "SELECT count(*), sum(amount), count(DISTINCT id) FROM events",
    )
    .await?;
    ensure!(
        count == ROWS + 1,
        "leaves hold {count} rows, want {}",
        ROWS + 1
    );
    ensure!(
        parse::<i64>(&total[0])? == count,
        "aggregator count {} != leaves {count}",
        total[0]
    );
    ensure!(
        parse::<f64>(&total[1])? == sum,
        "aggregator sum {} != leaves {sum}",
        total[1]
    );
    ensure!(
        parse::<i64>(&total[2])? == count,
        "ids are not unique across partitions"
    );
    pass("INSERT of 100k rows: every partition used, totals match the leaves");

    // 4. Point queries read one partition; other predicates read all of them.
    let row = first_row(
        &agg,
        "SELECT id, user_id, amount, note FROM events WHERE id = 4242",
    )
    .await?;
    ensure!(
        row == ["4242", "42", "1060.5", "note 4242"],
        "point query returned {row:?}"
    );
    // That one ran on the partition's leaf without a scan (D43); sum takes the general path, which
    // must read the one partition too.
    let sum = scalar(&agg, "SELECT sum(amount) FROM events WHERE id = 4242").await?;
    ensure!(sum == "1060.5", "point sum returned {sum}");
    ensure_partitions(log, "scan", "events", |n| n == 1)?;
    let n = scalar(&agg, "SELECT count(*) FROM events WHERE id IN (1, 2, 3)").await?;
    ensure!(n == "3", "IN-list query counted {n}");
    ensure_partitions(log, "scan", "events", |n| n <= 3)?;
    let n = scalar(&agg, "SELECT count(*) FROM events WHERE user_id = 1").await?;
    ensure!(n == "1000", "user_id = 1 counted {n}");
    ensure_partitions(log, "scan", "events", |n| n == PARTITIONS)?;
    pass("shard key equality reads one partition, other filters read all");

    // 5. UPDATE / DELETE: counts and effects match the leaves.
    let before = leaf_sum(&leaves, "user_id = 7").await?;
    let updated = affected(
        &agg,
        "UPDATE events SET amount = amount + 1 WHERE user_id = 7",
    )
    .await?;
    ensure!(updated == 1000, "UPDATE reported {updated} rows");
    let after = leaf_sum(&leaves, "user_id = 7").await?;
    ensure!(
        after == before + 1000.0,
        "leaf sum went {before} -> {after}"
    );
    let via_agg: f64 =
        parse(&scalar(&agg, "SELECT sum(amount) FROM events WHERE user_id = 7").await?)?;
    ensure!(
        via_agg == after,
        "aggregator sum {via_agg} != leaves {after}"
    );

    let deleted = affected(&agg, "DELETE FROM events WHERE user_id = 8").await?;
    ensure!(deleted == 1000, "DELETE reported {deleted} rows");
    ensure_partitions(log, "delete", "events", |n| n == PARTITIONS)?;

    // Point writes run on their partition's leaf (D43): no UPDATE or DELETE of every partition.
    let (updates, deletes) = (
        count_log_lines(log, "update", "events")?,
        count_log_lines(log, "delete", "events")?,
    );
    let touched = affected(&agg, "UPDATE events SET note = 'touched' WHERE id = 4242").await?;
    ensure!(touched == 1, "point UPDATE reported {touched} rows");
    let note = scalar(&agg, "SELECT note FROM events WHERE id = 4242").await?;
    ensure!(note == "touched", "note is {note}");

    let removed = affected(&agg, "DELETE FROM events WHERE id = 0").await?;
    ensure!(removed == 1, "point DELETE reported {removed} rows");
    ensure!(
        count_log_lines(log, "update", "events")? == updates
            && count_log_lines(log, "delete", "events")? == deletes,
        "a point UPDATE or DELETE ran on every partition"
    );

    let on_leaves = leaf_count(&leaves).await?;
    let agg_count: i64 = parse(&scalar(&agg, "SELECT count(*) FROM events").await?)?;
    ensure!(
        on_leaves == FINAL_ROWS && agg_count == FINAL_ROWS,
        "count: leaves {on_leaves}, aggregator {agg_count}, want {FINAL_ROWS}"
    );
    pass("UPDATE / DELETE counts and effects match the leaves");

    // 6. Refusals leave nothing behind.
    let refusals = [
        (
            "CREATE TABLE bad_pk (id int, k int NOT NULL, PRIMARY KEY (id)) WITH (shard_key = 'k')",
            "must include shard key",
        ),
        (
            "CREATE TABLE bad_fk (id bigint PRIMARY KEY, parent bigint REFERENCES events (id)) WITH (shard_key = 'id')",
            "FOREIGN KEY",
        ),
        (
            "CREATE TABLE bad_identity (id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY) WITH (shard_key = 'id')",
            "GENERATED ALWAYS AS IDENTITY",
        ),
        (
            "CREATE TABLE bad_type (id int PRIMARY KEY, lsn pg_lsn) WITH (shard_key = 'id')",
            "not supported",
        ),
        (
            "CREATE TABLE bad_float_key (k float8 NOT NULL) WITH (shard_key = 'k')",
            "shard key",
        ),
        (
            "UPDATE events SET id = id + 1000000 WHERE id = 1",
            "shard key",
        ),
    ];
    for (sql, expected) in refusals {
        refused(&agg, sql, expected).await?;
    }
    for leaf in &leaves {
        let n = scalar(
            leaf,
            "SELECT count(*) FROM pg_tables WHERE tablename LIKE 'bad%'",
        )
        .await?;
        ensure!(n == "0", "a refused CREATE TABLE left {n} tables behind");
    }
    ensure!(
        leaf_count(&leaves).await? == FINAL_ROWS,
        "a refused statement changed data"
    );
    let id1 = scalar(&agg, "SELECT count(*) FROM events WHERE id = 1").await?;
    ensure!(id1 == "1", "refused shard key UPDATE moved row 1");
    pass("refused statements leave no tables or row changes behind");
    Ok(())
}

pub async fn restart() -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    let n: i64 = parse(&scalar(&agg, "SELECT count(*) FROM events").await?)?;
    ensure!(
        n == FINAL_ROWS,
        "after restart the aggregator counts {n}, want {FINAL_ROWS}"
    );
    let row = first_row(&agg, "SELECT note FROM events WHERE id = 4242").await?;
    ensure!(row == ["touched"], "after restart id 4242 reads {row:?}");
    pass("table metadata survives an aggregator restart");
    Ok(())
}

/// After leaf 1 restarted: its partitions of events, which the checks before read, are in shared
/// buffers again without a statement reading them (D46, pg_prewarm's autoprewarm).
pub async fn prewarmed() -> Result<()> {
    let leaves = connect_leaves().await?;
    let leaf = &leaves[0];
    exec(leaf, "CREATE EXTENSION IF NOT EXISTS pg_buffercache").await?;
    let partitions: Vec<usize> = (0..PARTITIONS).filter(|p| p % leaves.len() == 0).collect();
    let waited = wait_until(
        Duration::from_secs(30),
        "events back in shared buffers",
        || async {
            let counts = buffered(leaf, &partitions).await?;
            Ok(counts
                .iter()
                .all(|&(_, buffered, blocks)| blocks > 0 && buffered >= blocks))
        },
    )
    .await;
    if waited.is_err() {
        let counts = buffered(leaf, &partitions).await?;
        anyhow::bail!("(partition, buffered, blocks): {counts:?}");
    }
    pass("after a leaf restart its rowstore is back in shared buffers");
    Ok(())
}

/// (partition, its events blocks in shared buffers, its events blocks).
async fn buffered(leaf: &Client, partitions: &[usize]) -> Result<Vec<(usize, i64, i64)>> {
    let mut counts = Vec::new();
    for p in partitions {
        let row = first_row(
            leaf,
            &format!(
                "SELECT pg_relation_size('p{p}.events') / current_setting('block_size')::int, \
                 (SELECT count(*) FROM pg_buffercache \
                  WHERE relfilenode = pg_relation_filenode('p{p}.events') \
                    AND reldatabase = (SELECT oid FROM pg_database \
                                       WHERE datname = current_database()))"
            ),
        )
        .await?;
        counts.push((*p, parse(&row[1])?, parse(&row[0])?));
    }
    Ok(counts)
}

async fn leaf_sum(leaves: &[Client], predicate: &str) -> Result<f64> {
    let mut sum = 0.0;
    for p in 0..PARTITIONS {
        let sql = format!("SELECT coalesce(sum(amount), 0) FROM p{p}.events WHERE {predicate}");
        sum += parse::<f64>(&scalar(leaf_of(leaves, p), &sql).await?)?;
    }
    Ok(sum)
}

async fn leaf_count(leaves: &[Client]) -> Result<i64> {
    let mut count = 0;
    for p in 0..PARTITIONS {
        let sql = format!("SELECT count(*) FROM p{p}.events");
        count += parse::<i64>(&scalar(leaf_of(leaves, p), &sql).await?)?;
    }
    Ok(count)
}
