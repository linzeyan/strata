//! L5d: scans read when executed, as streams, instead of reading everything while planning.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use futures::TryStreamExt;
use tokio_postgres::SimpleQueryMessage;

use crate::common::*;

const WIDE_ROWS: i64 = 1_200_000;
const PAD: i64 = 200;
const EVENTS_ROWS: i64 = 100_000;

pub async fn checks(log: &str) -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    let leaves = connect_leaves().await?;
    for table in ["wide", "events"] {
        exec(&agg, &format!("DROP TABLE IF EXISTS {table}")).await?;
    }
    exec(
        &agg,
        "CREATE TABLE wide (id bigint NOT NULL, pad text NOT NULL) WITH (shard_key = 'id')",
    )
    .await?;
    // Small batches keep the INSERTs' own memory, which the allocator may keep, well below
    // what an eager scan of the whole table would need.
    for lo in (1..=WIDE_ROWS).step_by(100_000) {
        let hi = lo + 99_999;
        exec(
            &agg,
            &format!(
                "INSERT INTO wide SELECT value, repeat('x', {PAD}) FROM generate_series({lo}, {hi}) AS value"
            ),
        )
        .await?;
    }
    exec(
        &agg,
        "CREATE TABLE events (id bigint NOT NULL, device int NOT NULL, v bigint NOT NULL) \
         WITH (shard_key = 'id', storage = 'columnstore')",
    )
    .await?;
    // Flushing after every 5000 rows gives each partition many segments.
    for lo in (1..=EVENTS_ROWS).step_by(5000) {
        let hi = lo + 4999;
        exec(
            &agg,
            &format!(
                "INSERT INTO events SELECT value, CAST(value % 10 AS INT), value AS v \
                 FROM generate_series({lo}, {hi}) AS value"
            ),
        )
        .await?;
        wait_for_flush(&leaves, "events").await?;
    }

    // 1. A full scan streams: the aggregator's memory does not grow with the table. Read
    //    eagerly, the rows and their Arrow copy would need more than twice the text's size.
    //    The bound is the text's size, not half of it: mimalloc (main.rs) keeps freed memory in
    //    each worker thread's heap, up to 131 MiB here with 18 threads and 62 MiB with 4, however
    //    large the table. The FILTER keeps the aggregate off the leaves (pushdown::partial_items,
    //    D261), so every row and its text reach the aggregator.
    let pid: u32 =
        parse(&std::env::var("STRATA_AGGREGATOR_PID").context("STRATA_AGGREGATOR_PID")?)?;
    let text_mib = WIDE_ROWS * PAD / (1024 * 1024);
    let before = rss_kib(pid)?;
    let stop = Arc::new(AtomicBool::new(false));
    let sampler = sample_peak_rss(pid, stop.clone());
    let totals = first_row(
        &agg,
        "SELECT count(*), sum(length(pad)) FILTER (WHERE id > 0) FROM wide",
    )
    .await;
    stop.store(true, Ordering::Relaxed);
    let peak = sampler.await??;
    let totals = totals?;
    ensure!(
        totals == [WIDE_ROWS.to_string(), (WIDE_ROWS * PAD).to_string()],
        "wide totals {totals:?}"
    );
    let growth_mib = peak.saturating_sub(before) as i64 / 1024;
    ensure!(
        growth_mib < text_mib,
        "scanning {text_mib} MiB of text raised peak RSS by {growth_mib} MiB"
    );
    pass(&format!(
        "a full scan of {text_mib} MiB of text raised the aggregator's peak RSS by {growth_mib} MiB"
    ));

    // 1b. A statement that reads several partitions reads the small ones in a transaction they
    //     share on each leaf, saving a transaction per partition (D42). The full scan above, with
    //     no condition and no partial aggregate, streamed every row in a transaction per partition
    //     without trying (2b checks a large read that tries).
    let full = last_log_line(log, "scan", "wide")?;
    ensure!(
        full.contains(" partial=false ") && log_number(&full, "hot_rows")? == WIDE_ROWS as usize,
        "the full scan did not stream every row: {full}"
    );
    ensure!(
        log_number(&full, "shared")? == 0 && log_number(&full, "discarded")? == 0,
        "the full scan tried the shared transactions: {full}"
    );
    let lines = count_log_lines(log, "scan", "wide")?;
    let range = first_row(
        &agg,
        "SELECT count(*), sum(length(pad)) FROM wide WHERE id BETWEEN 1 AND 100",
    )
    .await?;
    ensure!(
        range == ["100".to_owned(), (100 * PAD).to_string()],
        "range totals {range:?}"
    );
    wait_until(
        Duration::from_secs(10),
        "the range scan's log line",
        || async move { Ok(count_log_lines(log, "scan", "wide")? > lines) },
    )
    .await?;
    let line = last_log_line(log, "scan", "wide")?;
    ensure!(
        log_number(&line, "shared")? == PARTITIONS,
        "a 100-row range was not read in the shared transactions: {line}"
    );
    pass(&format!(
        "a 100-row range read its {PARTITIONS} partitions in the leaves' shared transactions; \
         the full scan read none there"
    ));

    // 2. A LIMIT stops the scan early: no filter rules out a segment (every segment holds every
    //    device), yet only a few are downloaded. The log line comes when the cut-short partition
    //    reads are dropped, which may be after the result.
    let total_segments = segments_on_leaves(&leaves).await?;
    let lines = count_log_lines(log, "scan", "events")?;
    let found = rows(
        &agg,
        "SELECT id, device FROM events WHERE device = 3 LIMIT 5",
    )
    .await?;
    ensure!(
        found.len() == 5 && found.iter().all(|r| r[1] == "3"),
        "LIMIT returned {found:?}"
    );
    wait_until(
        Duration::from_secs(10),
        "the LIMIT scan's log line",
        || async move { Ok(count_log_lines(log, "scan", "events")? > lines) },
    )
    .await?;
    let line = last_log_line(log, "scan", "events")?;
    let read = log_number(&line, "read")?;
    ensure!(
        read >= 1 && read * 4 <= total_segments,
        "LIMIT 5 read {read} of {total_segments} segments: {line}"
    );
    let matching = scalar(&agg, "SELECT count(*) FROM events WHERE device = 3").await?;
    ensure!(matching == "10000", "device 3 counted {matching}");
    let line = last_log_line(log, "scan", "events")?;
    ensure!(
        log_number(&line, "read")? == total_segments,
        "the full scan did not read every segment: {line}"
    );
    pass(&format!(
        "LIMIT 5 read {read} of {total_segments} segments; the full scan read all of them"
    ));

    // 2b. A LIMIT drops the partition reads it no longer needs, wherever they are: opening their
    //     transaction, streaming, ending. Their connections go back to the pool; closed instead,
    //     each query would cost a connection per partition. Without a WHERE clause the leaves
    //     apply the LIMIT themselves; with one, DataFusion re-applies the filter above the scan,
    //     so the leaf queries stream every row until they are cancelled.
    const LIMITS: usize = 40;
    let lines = count_log_lines(log, "scan", "wide")?;
    let before = leaf_sessions(&leaves).await?;
    for i in 0..LIMITS {
        let sql = if i % 2 == 0 {
            "SELECT id FROM wide LIMIT 5"
        } else {
            "SELECT id FROM wide WHERE id > 0 LIMIT 5"
        };
        let found = rows(&agg, sql).await?;
        ensure!(found.len() == 5, "{sql} returned {} rows", found.len());
    }
    // A backend counts its session by the time it exits.
    tokio::time::sleep(Duration::from_secs(1)).await;
    // Releases run in the background, so the next query may find them still busy: the pools grow
    // to their 16 connections a leaf, and no further.
    let opened = leaf_sessions(&leaves).await? - before;
    let bound = 16 * leaves.len() as i64;
    ensure!(
        opened <= bound,
        "{LIMITS} LIMIT queries opened {opened} leaf connections, more than the pools hold"
    );
    wait_until(
        Duration::from_secs(10),
        "the LIMIT scans' log lines",
        || async move { Ok(count_log_lines(log, "scan", "wide")? >= lines + LIMITS) },
    )
    .await?;
    let line = last_log_line(log, "scan", "wide")?;
    let streamed = log_number(&line, "hot_rows")?;
    ensure!(
        streamed > 5 * PARTITIONS,
        "the filtered LIMIT was applied on the leaves: {line}"
    );
    // With a condition the reads first try their leaf's shared transaction (D42), and each finds
    // more than SHARED_ROWS (1024) there: they drop what they read, at most one more, and stream.
    let discarded = log_number(&line, "discarded")?;
    ensure!(
        log_number(&line, "shared")? == 0 && discarded > 0 && discarded <= PARTITIONS * 1025,
        "the filtered LIMIT read more than SHARED_ROWS in the shared transactions, or none: {line}"
    );
    // A cancel that reached a connection after it went back would fail the next query on it.
    let counted = scalar(&agg, "SELECT count(*) FROM wide WHERE id <= 10").await?;
    ensure!(
        counted == "10",
        "after the LIMITs, a scan counted {counted}"
    );
    pass(&format!(
        "{LIMITS} LIMIT queries, half of them cancelling their leaf queries, opened {opened} leaf \
         connections; every query on the reused ones succeeded; a filtered one dropped {discarded} \
         rows it tried in the shared transactions"
    ));

    // 2c. A statement's shared transaction on a leaf ends once its reads there have (D42): a
    //     reader that stalls on a large result keeps no lock on a small table it read beside it,
    //     which DROP TABLE and a rebalance would wait for.
    exec(&agg, "DROP TABLE IF EXISTS small").await?;
    exec(
        &agg,
        "CREATE TABLE small (id bigint NOT NULL) WITH (shard_key = 'id')",
    )
    .await?;
    exec(
        &agg,
        "INSERT INTO small SELECT value FROM generate_series(1, 100) AS value",
    )
    .await?;
    let lines = count_log_lines(log, "scan", "small")?;
    let reader = connect(&aggregator()?).await?;
    let mut stream = Box::pin(
        reader
            .simple_query_raw(
                "SELECT id FROM small WHERE id > 0 UNION ALL SELECT id FROM wide WHERE id > 0",
            )
            .await?,
    );
    loop {
        match tokio::time::timeout(Duration::from_secs(30), stream.try_next()).await?? {
            Some(SimpleQueryMessage::Row(_)) => break,
            Some(_) => {}
            None => bail!("the union gave no rows"),
        }
    }
    wait_until(
        Duration::from_secs(10),
        "the small scan's log line",
        || async move { Ok(count_log_lines(log, "scan", "small")? > lines) },
    )
    .await?;
    let line = last_log_line(log, "scan", "small")?;
    ensure!(
        log_number(&line, "shared")? == PARTITIONS,
        "small was not read in the shared transactions: {line}"
    );
    let start = Instant::now();
    tokio::time::timeout(Duration::from_secs(10), exec(&agg, "DROP TABLE small"))
        .await
        .context("DROP TABLE small waited for the stalled reader")??;
    let dropped = start.elapsed();
    drop(stream);
    drop(reader);
    pass(&format!(
        "a reader stalled on wide after reading small in the shared transactions held no lock on \
         small: DROP TABLE small took {dropped:.1?}"
    ));

    // 3. EXPLAIN plans the scan without running it.
    let lines = count_log_lines(log, "scan", "events")?;
    let plan = rows(&agg, "EXPLAIN SELECT count(*) FROM events WHERE device = 3").await?;
    ensure!(
        plan.iter()
            .flatten()
            .any(|cell| cell.contains("PartitionScanExec: table=events")),
        "the plan has no PartitionScanExec: {plan:?}"
    );
    scalar(&agg, "SELECT count(*) FROM events WHERE id = 7").await?;
    ensure!(
        count_log_lines(log, "scan", "events")? == lines + 1,
        "EXPLAIN read the table"
    );
    pass("EXPLAIN SELECT reads nothing");

    // 4. A SELECT followed by more statements in the same query string reads before they run.
    let counts = column(
        &agg,
        "SELECT count(*) FROM wide WHERE id > 2000000; \
         INSERT INTO wide VALUES (2000001, 'y')",
    )
    .await?;
    ensure!(
        counts == ["0"],
        "the SELECT saw the INSERT after it: {counts:?}"
    );
    exec(&agg, "DELETE FROM wide WHERE id = 2000001").await?;
    pass("statements in one query string see each other in order");

    // 5. A self-join scans one table twice at once. In a block, both scans share each leaf's
    //    connection.
    let joins = [
        ("events", EVENTS_ROWS.to_string()),
        ("wide", WIDE_ROWS.to_string()),
    ];
    for in_block in [false, true] {
        if in_block {
            exec(&agg, "BEGIN").await?;
        }
        for (table, want) in &joins {
            let sql = format!("SELECT count(*) FROM {table} a JOIN {table} b ON a.id = b.id");
            let n = scalar(&agg, &sql).await?;
            ensure!(n == *want, "{sql} (in block: {in_block}) counted {n}");
        }
        if in_block {
            exec(&agg, "COMMIT").await?;
        }
    }
    pass("self-joins return every row, outside and inside a block");

    for table in ["wide", "events"] {
        exec(&agg, &format!("DROP TABLE {table}")).await?;
    }
    Ok(())
}

/// Connections the leaves have accepted, in all.
async fn leaf_sessions(leaves: &[tokio_postgres::Client]) -> Result<i64> {
    let mut n = 0;
    for leaf in leaves {
        let sql = "SELECT sessions FROM pg_stat_database WHERE datname = current_database()";
        n += parse::<i64>(&scalar(leaf, sql).await?)?;
    }
    Ok(n)
}

async fn segments_on_leaves(leaves: &[tokio_postgres::Client]) -> Result<usize> {
    let mut n = 0;
    for leaf in leaves {
        let sql = "SELECT count(*) FROM strata.segments WHERE table_name = 'events'";
        n += parse::<usize>(&scalar(leaf, sql).await?)?;
    }
    Ok(n)
}

fn rss_kib(pid: u32) -> Result<u64> {
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()?;
    ensure!(out.status.success(), "ps found no process {pid}");
    parse(String::from_utf8(out.stdout)?.trim())
}

/// The highest resident set size seen until `stop` is set.
fn sample_peak_rss(pid: u32, stop: Arc<AtomicBool>) -> tokio::task::JoinHandle<Result<u64>> {
    tokio::task::spawn_blocking(move || {
        let mut peak = 0;
        while !stop.load(Ordering::Relaxed) {
            peak = peak.max(rss_kib(pid)?);
            std::thread::sleep(Duration::from_millis(20));
        }
        Ok(peak)
    })
}
