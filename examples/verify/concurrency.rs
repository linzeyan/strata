//! T6: concurrency. Clients race each other and the flusher through one aggregator: transfers in
//! transaction blocks keep every balance exact while their serialization failures reach clients as
//! retryable SQLSTATEs; deadlocks, on one leaf or across leaves, of UPDATEs or of INSERTs of the
//! same keys, end with an error instead of hanging; concurrent multi-leaf UPDATEs all finish; UPDATE and DELETE of segment rows racing the
//! flusher lose nothing; UPDATE and DELETE wait for those of the same segment only, and lose
//! nothing to them; more scans than the connection pools hold queue up and finish, and a
//! statement that finds the pools held by stalled clients answers within a bound. A cancel request
//! stops a write, leaf statements included, until its commit begins, and not after. A writer
//! waiting for a block's row lock fails after the lock timeout, and a block left idle is closed
//! after the idle timeout. A statement holds no more of the operator pool than
//! STRATA_QUERY_MEMORY_PERCENT allows. DROP TABLE waits for the scans that began before it, and
//! they read every row.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use futures::future::join_all;
use futures::{SinkExt, TryStreamExt, pin_mut};
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

use crate::common::*;
use crate::l5a::in_doubt;

/// Every statement of the suite must answer within this.
const BOUND: Duration = Duration::from_secs(30);
/// SQLSTATEs on which a client retries: serialization_failure and deadlock_detected.
const RETRYABLE: [&str; 2] = ["40001", "40P01"];
const ACCOUNTS: i64 = 40;
const BALANCE: i64 = 1000;
/// Rows of `big`: more than a scan batch per partition, so a stalled reader holds its leaf
/// connections (T5 checks the back-pressure).
const BIG: i64 = 200_000;
const COL_ROWS: i64 = 10_000;
/// How long a statement may take when the pools are exhausted: the aggregator waits 30 s for a
/// connection.
const POOL_ANSWER: Duration = Duration::from_secs(45);
const NO_CONNECTION: &str = "no free connection";
/// A cancel request goes this long after its statement, which must end within CANCELLED_WITHIN.
const CANCEL_AFTER: Duration = Duration::from_secs(1);
const CANCELLED_WITHIN: Duration = Duration::from_secs(5);
/// The timeouts aggregator's STRATA_LOCK_TIMEOUT_MS and STRATA_IDLE_IN_TRANSACTION_TIMEOUT_MS. The
/// block holding the lock in lock_timeout stays idle while writers wait out the lock timeout
/// (about 5 s); a shorter idle timeout closes it and releases the lock they wait for.
const LOCK_TIMEOUT: Duration = Duration::from_secs(2);
const IDLE_TIMEOUT: Duration = Duration::from_secs(8);
/// STRATA_QUERY_MEMORY_MB of the query_memory aggregators, and a hash join whose build side (about
/// 50 MB) fits the whole pool but not a quarter of it.
const POOL_MB: &str = "128";
const JOIN_ROWS: i64 = 2_000_000;
/// What the aggregator logs when a hash join outgrows its memory and the query is planned again.
const SORT_MERGE: &str = "planning the query with sort-merge joins";

pub async fn checks(bin: &str, out: &str) -> Result<()> {
    let out = PathBuf::from(out);
    let agg = Aggregator::start(bin, out.join("aggregator.log"), &[]).await?;
    let mut suite = Suite {
        agg,
        out,
        report: Report::default(),
    };
    setup().await?;
    suite.transfers().await?;
    suite.deadlock(false, false).await?;
    suite.deadlock(true, false).await?;
    suite.deadlock(true, true).await?;
    suite.unique_inserts().await?;
    suite.concurrent_updates().await?;
    suite.flush_races().await?;
    suite.segment_locks().await?;
    suite.pool().await?;
    suite.cancel_writes().await?;
    suite.kill().await?;
    // Timeouts short enough to wait out here would fail the queues and deadlocks above.
    suite.agg.kill()?;
    suite.agg = Aggregator::start(
        bin,
        suite.out.join("timeouts-aggregator.log"),
        &[
            (
                "STRATA_LOCK_TIMEOUT_MS",
                &LOCK_TIMEOUT.as_millis().to_string(),
            ),
            (
                "STRATA_IDLE_IN_TRANSACTION_TIMEOUT_MS",
                &IDLE_TIMEOUT.as_millis().to_string(),
            ),
        ],
    )
    .await?;
    suite.lock_timeout().await?;
    suite.idle_timeout().await?;
    suite.agg.kill()?;
    suite.agg = Aggregator::start(
        bin,
        suite.out.join("pause-aggregator.log"),
        &[("STRATA_PAUSEPOINT", "after_prepare")],
    )
    .await?;
    suite.cancel_in_commit().await?;
    suite.agg.kill()?;
    query_memory(bin, &suite.out, &mut suite.report).await?;
    drop_waits(bin, &suite.out, &mut suite.report).await?;
    let r = no_panics(&suite.out);
    suite.report.detail("no aggregator panicked", r);
    suite.report.finish()
}

/// Rows of `dwc`, inserted in DWC_ROUNDS flushes: more segments per partition than the scan reads
/// ahead, and rows (with `pad`) of more bytes than the client's socket buffers hold, so a stalled
/// reader still has segments to download.
const DWC_ROUNDS: i64 = 10;
const DWC_ROUND_ROWS: i64 = 16_000;

/// DROP TABLE waits for the scans that started before it (D16), as SingleStore's does. The
/// aggregator pauses each scan (STRATA_PAUSEPOINT=scan_opened) with its snapshot taken and before
/// its query: a DROP issued then must wait for the scan, which then counts every row; before, it
/// committed in the pause and the scan failed with 42P01. A scan reads segment files after its leaf
/// transaction ends: a DROP that commits meanwhile retires them, and the reader stalled across the
/// DROP still reads them all.
async fn drop_waits(bin: &str, out: &std::path::Path, report: &mut Report) -> Result<()> {
    let log = out.join("drop-aggregator.log");
    // No compaction: it would retire dwc's segments while the reader pauses, and the reader would
    // then read files compaction kept, whatever DROP does with the table's current ones.
    let env = [
        ("STRATA_PAUSEPOINT", "scan_opened"),
        ("STRATA_COMPACT_INTERVAL_MS", "3600000"),
    ];
    let agg = Aggregator::start(bin, log, &env).await?;
    let admin = connect(&aggregator()?).await?;
    let r = async {
        exec(
            &admin,
            "CREATE TABLE dw (id bigint NOT NULL) WITH (shard_key = 'id')",
        )
        .await?;
        exec(
            &admin,
            "INSERT INTO dw SELECT value FROM generate_series(1, 1000) AS value",
        )
        .await?;
        let paused = agg.log()?.matches("pausepoint reached").count();
        let reader = tokio::spawn(async {
            let client = connect(&aggregator()?).await?;
            scalar(&client, "SELECT count(*) FROM dw").await
        });
        wait_until(BOUND, "the scan to pause", || async {
            Ok(agg.log()?.matches("pausepoint reached").count() > paused)
        })
        .await?;
        let start = Instant::now();
        let dropping = tokio::spawn(async {
            let client = connect(&aggregator()?).await?;
            exec(&client, "DROP TABLE dw").await
        });
        tokio::time::sleep(Duration::from_secs(2)).await;
        ensure!(
            !dropping.is_finished(),
            "DROP TABLE did not wait for the paused scan"
        );
        let n = tokio::time::timeout(BOUND, reader).await???;
        ensure!(n == "1000", "the scan counted {n} rows");
        tokio::time::timeout(BOUND, dropping).await???;
        Ok(format!(
            "DROP TABLE waited {} for the scan, which counted all {n} rows",
            secs(start.elapsed())
        ))
    }
    .await;
    report.detail(
        "DROP TABLE waits for a scan that took its snapshot before it and had not sent its query",
        r,
    );

    let r = async {
        exec(
            &admin,
            "CREATE TABLE dwc (id bigint NOT NULL, pad text NOT NULL) \
             WITH (shard_key = 'id', storage = 'columnstore')",
        )
        .await?;
        for round in 0..DWC_ROUNDS {
            let from = round * DWC_ROUND_ROWS + 1;
            exec(
                &admin,
                &format!(
                    "INSERT INTO dwc SELECT value, repeat('x', 200) \
                     FROM generate_series({from}, {}) AS value",
                    from + DWC_ROUND_ROWS - 1
                ),
            )
            .await?;
            flushed("dwc", BOUND).await?;
        }
        let client = connect(&aggregator()?).await?;
        let mut stream = Box::pin(client.simple_query_raw("SELECT id, pad FROM dwc").await?);
        let mut rows = 0;
        while rows == 0 {
            match tokio::time::timeout(BOUND, stream.try_next()).await?? {
                Some(SimpleQueryMessage::Row(_)) => rows += 1,
                Some(_) => {}
                None => bail!("dwc gave no rows"),
            }
        }
        // The reader stalls; its partitions have no hot rows, so their leaf transactions end and
        // the DROP goes ahead while segments are still to be read.
        tokio::time::timeout(BOUND, exec(&admin, "DROP TABLE dwc")).await??;
        while let Some(message) = tokio::time::timeout(BOUND, stream.try_next()).await?? {
            if let SimpleQueryMessage::Row(_) = message {
                rows += 1;
            }
        }
        let want = DWC_ROUNDS * DWC_ROUND_ROWS;
        ensure!(
            rows == want,
            "the stalled reader read {rows} of {want} rows"
        );
        Ok(format!(
            "the reader stalled across the DROP read all {rows} rows"
        ))
    }
    .await;
    report.detail(
        "a scan reading segments when DROP TABLE commits reads them all: DROP retires the files",
        r,
    );
    agg.kill()
}

/// STRATA_QUERY_MEMORY_PERCENT caps one statement's part of the pool: the same join that runs
/// as a hash join with the whole pool outgrows a quarter of it, and runs again as a sort-merge
/// join, which spills, instead of taking memory other statements would need.
async fn query_memory(bin: &str, out: &std::path::Path, report: &mut Report) -> Result<()> {
    for percent in ["100", "25"] {
        let log = out.join(format!("memory-{percent}-aggregator.log"));
        let agg = Aggregator::start(
            bin,
            log.clone(),
            &[
                ("STRATA_QUERY_MEMORY_MB", POOL_MB),
                ("STRATA_QUERY_MEMORY_PERCENT", percent),
            ],
        )
        .await?;
        let r = async {
            let client = connect(&aggregator()?).await?;
            let sql = format!(
                "SELECT count(*) FROM generate_series(1, {JOIN_ROWS}) a(value) \
                     JOIN generate_series(1, {JOIN_ROWS}) b(value) ON a.value = b.value"
            );
            let n = scalar(&client, &sql).await?;
            ensure!(n == JOIN_ROWS.to_string(), "the join counted {n} rows");
            let again = std::fs::read_to_string(&log)?.contains(SORT_MERGE);
            ensure!(
                again == (percent != "100"),
                "planned again as a sort-merge join: {again}"
            );
            Ok(if again {
                "past its part of the pool, as a sort-merge join"
            } else {
                "as a hash join"
            })
        }
        .await;
        report.detail(
            &format!(
                "a {JOIN_ROWS}-row join with STRATA_QUERY_MEMORY_PERCENT={percent} of \
                     {POOL_MB} MB"
            ),
            r.map(str::to_owned),
        );
        agg.kill()?;
    }
    Ok(())
}

struct Suite {
    agg: Aggregator,
    out: PathBuf,
    report: Report,
}

async fn setup() -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    for sql in [
        "CREATE TABLE acct (id bigint PRIMARY KEY, balance bigint NOT NULL) \
         WITH (shard_key = 'id')",
        &format!(
            "INSERT INTO acct SELECT value, {BALANCE} FROM generate_series(1, {ACCOUNTS}) AS value"
        ),
        "CREATE TABLE dl (id bigint PRIMARY KEY, v bigint NOT NULL) WITH (shard_key = 'id')",
        "INSERT INTO dl SELECT value, 0 FROM generate_series(1, 100) AS value",
        "CREATE TABLE uk (id bigint PRIMARY KEY, v bigint NOT NULL) WITH (shard_key = 'id')",
        "CREATE TABLE wide (id bigint PRIMARY KEY, v bigint NOT NULL) WITH (shard_key = 'id')",
        "INSERT INTO wide SELECT value, 0 FROM generate_series(1, 2000) AS value",
        "CREATE TABLE col (id bigint NOT NULL, v bigint NOT NULL) \
         WITH (shard_key = 'id', storage = 'columnstore')",
        &format!("INSERT INTO col SELECT value, 0 FROM generate_series(1, {COL_ROWS}) AS value"),
        "CREATE TABLE big (id bigint NOT NULL, pad text NOT NULL) WITH (shard_key = 'id')",
        &format!(
            "INSERT INTO big SELECT value, repeat('x', 200) FROM generate_series(1, {BIG}) AS value"
        ),
    ] {
        exec(&agg, sql).await?;
    }
    flushed("col", BOUND).await?;
    Ok(())
}

impl Suite {
    /// Workers move money between few accounts in transaction blocks, locking rows in id order so
    /// they cannot deadlock, and retry what fails with a retryable SQLSTATE, as a client library
    /// would. A reader sums the balances meanwhile: without a snapshot across partitions it may
    /// see money in flight (design.md, known limits), which is reported, not failed.
    async fn transfers(&mut self) -> Result<()> {
        const WORKERS: u64 = 16;
        const EACH: usize = 40;
        let stop = Arc::new(AtomicBool::new(false));
        let reader = tokio::spawn(sum_reader(stop.clone()));
        let workers = join_all((0..WORKERS).map(|w| transfer_worker(w + 1, EACH))).await;
        stop.store(true, Ordering::Relaxed);
        let (reads, off) = reader.await??;

        let mut expected = vec![BALANCE; ACCOUNTS as usize + 1];
        let mut tally = Tally::default();
        for worker in workers {
            let (deltas, worker_tally) = worker?;
            for (id, delta) in deltas {
                expected[id as usize] += delta;
            }
            tally.merge(worker_tally);
        }
        let r = tally.clean();
        self.report.detail(
            "transfers: every failure reaches the client as a retryable SQLSTATE",
            r.map(|_| format!("retried {:?}", tally.retried)),
        );
        let r = async {
            let via_agg = balances(&connect(&aggregator()?).await?).await?;
            let on_leaves = leaf_balances().await?;
            for (id, &want) in expected.iter().enumerate().skip(1) {
                let got = (via_agg.get(&(id as i64)), on_leaves.get(&(id as i64)));
                ensure!(
                    got == (Some(&want), Some(&want)),
                    "account {id}: (aggregator, leaves) {got:?}, want {want}"
                );
            }
            settled().await?;
            Ok(format!(
                "{} transfers committed; readers saw {off} of {reads} totals off",
                tally.done
            ))
        }
        .await;
        self.report
            .detail("transfers: every balance exact, nothing in doubt", r);
        Ok(())
    }

    /// Two blocks update two rows in opposite orders, or insert the same two new keys in opposite
    /// orders: a block waits for the other's uncommitted key as it would for a locked row. On one
    /// leaf Postgres detects the deadlock; across leaves no single Postgres sees the cycle. Either
    /// way one block must fail within BOUND, the other commit.
    async fn deadlock(&mut self, across: bool, insert: bool) -> Result<()> {
        let leaves = connect_leaves().await?;
        let (x, y) = if across {
            (
                min_id(leaf_of(&leaves, 0), 0).await?,
                min_id(leaf_of(&leaves, 1), 1).await?,
            )
        } else {
            let ids = column(
                leaf_of(&leaves, 0),
                "SELECT id FROM p0.dl ORDER BY id LIMIT 2",
            )
            .await?;
            (parse(&ids[0])?, parse(&ids[1])?)
        };
        let where_ = match (across, insert) {
            (false, _) => "on one leaf",
            (true, false) => "across leaves",
            (true, true) => "across leaves, INSERTs of the same keys",
        };
        // dl's ids hash to the same partitions in uk, which is empty.
        let table = if insert { "uk" } else { "dl" };
        let (one, two) = (
            connect(&aggregator()?).await?,
            connect(&aggregator()?).await?,
        );
        let set = |delta: i64, id: i64| {
            if insert {
                format!("INSERT INTO uk VALUES ({id}, {delta})")
            } else {
                format!("UPDATE dl SET v = v + {delta} WHERE id = {id}")
            }
        };
        for (client, delta, id) in [(&one, 1, x), (&two, 10, y)] {
            exec(client, "BEGIN").await?;
            exec(client, &set(delta, id)).await?;
        }
        let start = Instant::now();
        let (one_y, two_x) = (set(1, y), set(10, x));
        let (first, second) = tokio::join!(statement(&one, &one_y), async {
            // `one` waits for `two` first, so `two` closes the cycle.
            tokio::time::sleep(Duration::from_millis(300)).await;
            statement(&two, &two_x).await
        });
        let elapsed = start.elapsed();
        let r = async {
            let winner = match (&first, &second) {
                (Outcome::Done, Outcome::Failed { .. }) => 1,
                (Outcome::Failed { .. }, Outcome::Done) => 10,
                (Outcome::Hung, Outcome::Hung) => {
                    break_lock_waits().await?;
                    bail!(
                        "no answer after {}: the deadlock is not broken",
                        secs(BOUND)
                    )
                }
                other => bail!("want one failure and one success, got {other:?}"),
            };
            let (loser, winning, failure) = if winner == 1 {
                (&two, &one, &second)
            } else {
                (&one, &two, &first)
            };
            exec(loser, "ROLLBACK").await?;
            exec(winning, "COMMIT").await?;
            let Outcome::Failed { code, message } = failure else {
                unreachable!()
            };
            ensure!(
                code == "40P01",
                "the failure has SQLSTATE {code}, not 40P01, on which clients retry: {message}"
            );
            let agg = connect(&aggregator()?).await?;
            let got = rows(
                &agg,
                &format!("SELECT v FROM {table} WHERE id IN ({x}, {y}) ORDER BY v"),
            )
            .await?;
            let want = vec![vec![winner.to_string()]; 2];
            ensure!(got == want, "dl holds {got:?}, want {want:?}");
            settled().await?;
            Ok(format!("{} {code}: {message}", secs(elapsed)))
        }
        .await;
        // Reset the rows for the next case, whatever happened.
        let reset = if insert {
            "DELETE FROM uk"
        } else {
            "UPDATE dl SET v = 0"
        };
        exec(&connect(&aggregator()?).await?, reset).await?;
        self.report.detail(
            &format!("deadlock {where_}: one block fails, the other commits"),
            r,
        );
        Ok(())
    }

    /// Two clients insert the same new keys at once, each in one statement on every leaf. Whether
    /// they deadlock across leaves depends on which leaf each reaches first (design.md, known
    /// limits); either way one gets the keys and the other fails within BOUND with a SQLSTATE a
    /// client acts on: 23505 for the duplicate, or a retryable one if the detector chose it, after
    /// which its retry finds the duplicate.
    async fn unique_inserts(&mut self) -> Result<()> {
        const ROUNDS: i64 = 10;
        const KEYS: i64 = 1000;
        let (one, two) = (
            connect(&aggregator()?).await?,
            connect(&aggregator()?).await?,
        );
        let mut failures = BTreeMap::<String, usize>::new();
        let start = Instant::now();
        let r = async {
            for round in 0..ROUNDS {
                let (low, high) = (1_000 + round * KEYS, 999 + (round + 1) * KEYS);
                let insert = |v: i64| {
                    format!("INSERT INTO uk SELECT value, {v} FROM generate_series({low}, {high}) AS value")
                };
                let (insert_one, insert_two) = (insert(1), insert(2));
                let (first, second) =
                    tokio::join!(statement(&one, &insert_one), statement(&two, &insert_two));
                let (winner, failure) = match (first, second) {
                    (Outcome::Done, Outcome::Failed { code, message }) => (1, (code, message)),
                    (Outcome::Failed { code, message }, Outcome::Done) => (2, (code, message)),
                    (Outcome::Hung, _) | (_, Outcome::Hung) => {
                        break_lock_waits().await?;
                        bail!("round {round}: no answer after {}", secs(BOUND))
                    }
                    other => {
                        bail!("round {round}: want one failure and one success, got {other:?}")
                    }
                };
                let (code, message) = failure;
                ensure!(
                    code == "23505" || RETRYABLE.contains(&code.as_str()),
                    "round {round}: the failure has SQLSTATE {code}: {message}"
                );
                *failures.entry(code).or_default() += 1;
                let row = first_row(
                    &one,
                    &format!(
                        "SELECT count(*), min(v), max(v) FROM uk WHERE id BETWEEN {low} AND {high}"
                    ),
                )
                .await?;
                let want = [KEYS.to_string(), winner.to_string(), winner.to_string()];
                ensure!(
                    row == want,
                    "round {round}: (rows, min, max) {row:?}, want {want:?}"
                );
            }
            settled().await?;
            Ok(format!(
                "{ROUNDS} rounds in {}, failures by SQLSTATE {failures:?}",
                secs(start.elapsed())
            ))
        }
        .await;
        self.report.detail(
            "concurrent multi-leaf INSERTs of the same keys: one gets them, the other fails with \
             23505 or a retryable SQLSTATE",
            r,
        );
        Ok(())
    }

    /// Clients UPDATE every row of a table at once, each statement on every leaf: without an
    /// order between them, two statements that each lock one leaf first deadlock across leaves.
    async fn concurrent_updates(&mut self) -> Result<()> {
        const CLIENTS: usize = 4;
        const ROUNDS: usize = 5;
        let start = Instant::now();
        let tallies = join_all((0..CLIENTS).map(|_| async {
            let client = connect(&aggregator()?).await?;
            let mut tally = Tally::default();
            for _ in 0..ROUNDS {
                if !tally.run(&client, "UPDATE wide SET v = v + 1").await {
                    break;
                }
            }
            anyhow::Ok(tally)
        }))
        .await;
        let mut tally = Tally::default();
        for t in tallies {
            tally.merge(t?);
        }
        if tally.hung > 0 {
            break_lock_waits().await?;
        }
        let r = async {
            tally.clean()?;
            // As in Postgres, UPDATEs of the same rows queue up: a client that does not retry
            // must not see them fail.
            ensure!(
                tally.retried.is_empty(),
                "UPDATEs failed and were retried: {:?}",
                tally.retried
            );
            let row = first_row(
                &connect(&aggregator()?).await?,
                "SELECT count(*), min(v), max(v) FROM wide",
            )
            .await?;
            let want = [
                "2000".to_owned(),
                tally.done.to_string(),
                tally.done.to_string(),
            ];
            ensure!(
                row == want,
                "wide holds (rows, min, max) {row:?}, want {want:?}"
            );
            settled().await?;
            Ok(format!(
                "{} UPDATEs in {}",
                tally.done,
                secs(start.elapsed())
            ))
        }
        .await;
        self.report.detail(
            "concurrent UPDATEs of every row queue up without failing, each applied once",
            r,
        );
        Ok(())
    }

    /// While new rows stream into col and the flusher moves them into segments, clients UPDATE
    /// and DELETE the rows already in segments (which moves new versions into the heap, for the
    /// flusher to move back).
    async fn flush_races(&mut self) -> Result<()> {
        const UPDATERS: usize = 3;
        const UPDATES: usize = 8;
        const BATCHES: i64 = 20;
        const BATCH: i64 = 2000;
        let flushes_before = self.flushes()?;
        let insert = async {
            let client = connect(&aggregator()?).await?;
            let mut tally = Tally::default();
            for b in 0..BATCHES {
                let low = 100_001 + b * BATCH;
                let sql = format!(
                    "INSERT INTO col SELECT value, 0 FROM generate_series({low}, {}) AS value",
                    low + BATCH - 1
                );
                if !tally.run(&client, &sql).await {
                    break;
                }
            }
            anyhow::Ok(tally)
        };
        let update = || async {
            let client = connect(&aggregator()?).await?;
            let mut tally = Tally::default();
            for _ in 0..UPDATES {
                let sql = format!("UPDATE col SET v = v + 1 WHERE id <= {COL_ROWS}");
                if !tally.run(&client, &sql).await {
                    break;
                }
                // An UPDATE holds the partitions' segment locks, which the flusher skips: pauses
                // let flushes in between, so UPDATEs meet freshly flushed segments.
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            anyhow::Ok(tally)
        };
        let delete = async {
            let client = connect(&aggregator()?).await?;
            let mut tally = Tally::default();
            for r in 0..3 {
                let sql = format!("DELETE FROM col WHERE id <= {COL_ROWS} AND id % 10 = {r}");
                if !tally.run(&client, &sql).await {
                    break;
                }
            }
            anyhow::Ok(tally)
        };
        let (inserted, updated, deleted) =
            tokio::join!(insert, join_all((0..UPDATERS).map(|_| update())), delete);
        let (inserted, deleted) = (inserted?, deleted?);
        let mut updates = Tally::default();
        for t in updated {
            updates.merge(t?);
        }
        let mut all = Tally::default();
        for t in [&inserted, &updates, &deleted] {
            all.merge(t.clone());
        }
        if all.hung > 0 {
            break_lock_waits().await?;
        }
        let r = async {
            all.clean()?;
            ensure!(
                inserted.done == BATCHES as usize && deleted.done == 3,
                "{} of {BATCHES} INSERTs and {} of 3 DELETEs done",
                inserted.done,
                deleted.done
            );
            let agg = connect(&aggregator()?).await?;
            let u = updates.done.to_string();
            let old = first_row(
                &agg,
                &format!(
                    "SELECT count(*), count(DISTINCT id), min(v), max(v), \
                     count(*) FILTER (WHERE id % 10 < 3) FROM col WHERE id <= {COL_ROWS}"
                ),
            )
            .await?;
            let want = ["7000", "7000", &u, &u, "0"].map(str::to_owned);
            ensure!(
                old == want,
                "old rows (count, ids, min v, max v, deleted left) {old:?}, want {want:?}"
            );
            let new = first_row(
                &agg,
                &format!(
                    "SELECT count(*), count(DISTINCT id), max(v) FROM col WHERE id > {COL_ROWS}"
                ),
            )
            .await?;
            let n = (BATCHES * BATCH).to_string();
            ensure!(
                new == [n.clone(), n, "0".to_owned()],
                "new rows (count, ids, max v) {new:?}"
            );
            let segments = segments_present().await?;
            settled().await?;
            Ok(format!(
                "{} UPDATEs, {} flushes during the race; {segments}",
                updates.done,
                self.flushes()? - flushes_before
            ))
        }
        .await;
        self.report.detail(
            "UPDATE and DELETE of segment rows racing INSERTs and the flusher lose nothing",
            r,
        );
        Ok(())
    }

    /// UPDATE and DELETE of a columnstore table lock the segments they may change, not the
    /// partition (D11). In a partition of two segments, a block holding a row of the first holds up
    /// a DELETE of another row of it, not an UPDATE of the second. Statements of one segment run
    /// together lose nothing: clients UPDATE the same segment row at once, a round per row, and
    /// DELETE disjoint rows of the other.
    async fn segment_locks(&mut self) -> Result<()> {
        const CLIENTS: i64 = 4;
        const ROUNDS: i64 = 30;
        let agg = connect(&aggregator()?).await?;
        // One shard key value: one partition, so one leaf, and no partition-order locks (D17).
        exec(
            &agg,
            "CREATE TABLE seg (p int NOT NULL, id int NOT NULL, v int NOT NULL) \
             WITH (shard_key = 'p', storage = 'columnstore')",
        )
        .await?;
        for low in [1, 1001] {
            let sql = format!(
                "INSERT INTO seg SELECT 1, value, 0 FROM generate_series({low}, {}) AS value",
                low + 999
            );
            exec(&agg, &sql).await?;
            flushed("seg", BOUND).await?;
        }
        let r = async {
            let block = connect(&aggregator()?).await?;
            block
                .batch_execute("BEGIN; UPDATE seg SET v = v + 1 WHERE p = 1 AND id = 5")
                .await?;
            let other = connect(&aggregator()?).await?;
            let start = Instant::now();
            let outcome = tokio::time::timeout(
                Duration::from_secs(5),
                other.batch_execute("UPDATE seg SET v = v + 1 WHERE p = 1 AND id = 1500"),
            )
            .await;
            ensure!(
                matches!(outcome, Ok(Ok(()))),
                "with a block holding a row of the first segment, an UPDATE of the second ended \
                 {outcome:?} after {}",
                secs(start.elapsed())
            );
            let same = async {
                other
                    .batch_execute("DELETE FROM seg WHERE p = 1 AND id = 6")
                    .await?;
                anyhow::Ok(Instant::now())
            };
            let commit = async {
                wait_until(
                    Duration::from_secs(10),
                    "a DELETE of the block's segment to wait for it",
                    || async { Ok(lock_waits().await? > 0) },
                )
                .await?;
                block.batch_execute("COMMIT").await?;
                anyhow::Ok(Instant::now())
            };
            let (deleted, committed) = tokio::try_join!(same, commit)?;
            ensure!(
                deleted >= committed,
                "the DELETE ended before the block committed"
            );
            let changed = rows(
                &agg,
                "SELECT id, v FROM seg WHERE id IN (5, 6, 1500) ORDER BY id",
            )
            .await?;
            ensure!(
                changed == [["5", "1"], ["1500", "1"]],
                "ids 5, 6 and 1500 hold {changed:?}"
            );

            let mut clients = Vec::new();
            for _ in 0..CLIENTS {
                clients.push(connect(&aggregator()?).await?);
            }
            let mut tallies = vec![Tally::default(); CLIENTS as usize];
            for round in 0..ROUNDS {
                let sql = format!(
                    "UPDATE seg SET v = v + 1 WHERE p = 1 AND id = {}",
                    100 + round
                );
                join_all(
                    clients
                        .iter()
                        .zip(tallies.iter_mut())
                        .map(|(c, t)| t.run(c, &sql)),
                )
                .await;
            }
            let deletes = clients
                .iter()
                .zip(tallies.iter_mut())
                .zip(0..)
                .map(|((c, t), k)| {
                    let sql = format!(
                        "DELETE FROM seg WHERE p = 1 AND id > 1000 AND id % {CLIENTS} = {k}"
                    );
                    async move { t.run(c, &sql).await }
                });
            join_all(deletes).await;
            let mut all = Tally::default();
            for t in tallies {
                all.merge(t);
            }
            all.clean()?;
            let updated = first_row(
                &agg,
                &format!(
                    "SELECT count(*), count(DISTINCT id), min(v), max(v) FROM seg \
                     WHERE id BETWEEN 100 AND {}",
                    100 + ROUNDS - 1
                ),
            )
            .await?;
            let want = [ROUNDS, ROUNDS, CLIENTS, CLIENTS].map(|n| n.to_string());
            ensure!(
                updated == want,
                "rows updated by {CLIENTS} clients at once hold (count, ids, min v, max v) \
                 {updated:?}, want {want:?}"
            );
            let left = scalar(&agg, "SELECT count(*) FROM seg WHERE id > 1000").await?;
            ensure!(
                left == "0",
                "{left} rows of the second segment survived its DELETEs"
            );
            exec(&agg, "DROP TABLE seg").await?;
            Ok(format!(
                "{} statements, retried {:?}",
                all.done, all.retried
            ))
        }
        .await;
        self.report.detail(
            "UPDATE and DELETE of a columnstore table wait for those of the same segment only, \
             and lose no update or deletion to them",
            r,
        );
        Ok(())
    }

    /// More concurrent scans than the leaves' connection pools (16 each) hold queue up and all
    /// finish. Then readers that stop reading mid-scan keep their connections, which exhausts
    /// the pools: another statement must still answer, with its result or an error, within a
    /// bound, and the readers finish once they read on.
    async fn pool(&mut self) -> Result<()> {
        const SCANS: usize = 20;
        const STALLED: usize = 6;
        let start = Instant::now();
        let scans = join_all((0..SCANS).map(|_| async {
            let client = connect(&aggregator()?).await?;
            let n = rows(&client, "SELECT id, pad FROM big WHERE id <= 50000")
                .await?
                .len();
            ensure!(n == 50_000, "a scan returned {n} rows");
            anyhow::Ok(())
        }))
        .await;
        let r = scans
            .into_iter()
            .collect::<Result<Vec<_>>>()
            .map(|_| format!("{SCANS} scans in {}", secs(start.elapsed())));
        self.report
            .detail("more scans than pooled connections all finish", r);

        // (client, result stream, rows read, refused a connection)
        let mut stalled = Vec::new();
        for _ in 0..STALLED {
            let client = connect(&aggregator()?).await?;
            let stream = Box::pin(client.simple_query_raw("SELECT id, pad FROM big").await?);
            stalled.push((client, stream, 0usize, false));
        }
        // The first readers take every pooled connection and read a little; the scans of the
        // last ones wait for a connection and give no rows yet.
        for (_, stream, rows, refused) in &mut stalled {
            let first = tokio::time::timeout(Duration::from_secs(5), async {
                while *rows < 100 {
                    match stream.try_next().await? {
                        Some(SimpleQueryMessage::Row(_)) => *rows += 1,
                        Some(_) => {}
                        None => return Ok(false),
                    }
                }
                Ok::<_, tokio_postgres::Error>(true)
            })
            .await;
            match first {
                Ok(Ok(true)) | Err(_) => {}
                Ok(Ok(false)) => bail!("big ended after {rows} rows"),
                Ok(Err(e)) if message(&e).contains(NO_CONNECTION) => *refused = true,
                Ok(Err(e)) => bail!("a reader failed: {}", message(&e)),
            }
        }
        let held = match wait_until(
            Duration::from_secs(10),
            "the pools to be in use",
            || async { Ok(busy_sessions().await? >= 16) },
        )
        .await
        {
            Ok(()) => Ok(()),
            Err(e) => Err(e.context(sessions().await?)),
        };
        let r = async {
            held?;
            let start = Instant::now();
            let client = connect(&aggregator()?).await?;
            let sql = "SELECT count(*) FROM acct";
            let answer = match tokio::time::timeout(POOL_ANSWER, client.simple_query(sql)).await {
                Err(_) => bail!("no answer after {}", secs(POOL_ANSWER)),
                Ok(Ok(_)) => "answered".to_owned(),
                Ok(Err(e)) if message(&e).contains(NO_CONNECTION) => {
                    format!("failed: {}", message(&e))
                }
                Ok(Err(e)) => bail!("failed, but not for want of a connection: {}", message(&e)),
            };
            Ok(format!("{answer} after {}", secs(start.elapsed())))
        }
        .await;
        self.report.detail(
            "with the pools held by stalled readers, a statement answers within the bound",
            r,
        );
        let r = async {
            let mut outcomes = Vec::new();
            for (_, stream, rows, refused) in &mut stalled {
                if *refused {
                    outcomes.push(false);
                    continue;
                }
                let rest = tokio::time::timeout(BOUND, async {
                    while let Some(m) = stream.try_next().await? {
                        if let SimpleQueryMessage::Row(_) = m {
                            *rows += 1;
                        }
                    }
                    Ok::<_, tokio_postgres::Error>(())
                })
                .await;
                // A reader that holds its connections finishes however long it stalled; one
                // whose scan waited for a connection meanwhile was refused one.
                outcomes.push(match rest {
                    Err(_) => bail!("a stalled reader got no more rows after {}", secs(BOUND)),
                    Ok(Ok(())) if *rows == BIG as usize => true,
                    Ok(Ok(())) => bail!("a stalled reader's result ended after {rows} rows"),
                    Ok(Err(e)) if message(&e).contains(NO_CONNECTION) => false,
                    Ok(Err(e)) => bail!("a stalled reader failed: {}", message(&e)),
                });
            }
            let n = scalar(&connect(&aggregator()?).await?, "SELECT count(*) FROM big").await?;
            ensure!(n == BIG.to_string(), "big counts {n}");
            let complete = outcomes.iter().filter(|&&c| c).count();
            Ok(format!(
                "{complete} complete, {} refused a connection",
                outcomes.len() - complete
            ))
        }
        .await;
        self.report.detail(
            "the stalled readers finish or fail cleanly, and the pools serve again",
            r,
        );
        Ok(())
    }

    /// A block left open holds its row locks: the next writer of those rows fails with 55P03
    /// after the lock timeout, as SingleStore's does after lock_wait_timeout, instead of waiting
    /// for as long as the block stays open. DDL is not bounded: a DROP waits for the reader
    /// before it however long that takes (design.md D16).
    async fn lock_timeout(&mut self) -> Result<()> {
        let (holder, waiter) = (
            connect(&aggregator()?).await?,
            connect(&aggregator()?).await?,
        );
        let r = async {
            let shown = [
                scalar(&waiter, "SHOW lock_timeout").await?,
                scalar(&waiter, "SHOW idle_in_transaction_session_timeout").await?,
            ];
            let want = [LOCK_TIMEOUT, IDLE_TIMEOUT].map(|d| format!("{}s", d.as_secs()));
            ensure!(shown == want, "SHOW reports {shown:?}, want {want:?}");
            Ok(String::new())
        }
        .await;
        self.report
            .detail("SHOW reports the aggregator's lock and idle timeouts", r);
        let r = async {
            exec(&holder, "BEGIN").await?;
            exec(&holder, "UPDATE dl SET v = v + 1 WHERE id = 1").await?;
            let mut waits = Vec::new();
            for block in [false, true] {
                let writer = if block {
                    exec(&waiter, "BEGIN").await?;
                    "the second writer, in a block,"
                } else {
                    "the second writer"
                };
                let start = Instant::now();
                let outcome = statement(&waiter, "UPDATE dl SET v = v + 100 WHERE id = 1").await;
                let waited = start.elapsed();
                let Outcome::Failed { code, message } = outcome else {
                    break_lock_waits().await?;
                    bail!(
                        "{writer} ended {outcome:?} after {}, want 55P03 after {}",
                        secs(waited),
                        secs(LOCK_TIMEOUT)
                    );
                };
                ensure!(code == "55P03", "{writer} failed with {code}: {message}");
                ensure!(
                    waited >= LOCK_TIMEOUT - Duration::from_millis(200),
                    "{writer} failed after {}, before the lock timeout",
                    secs(waited)
                );
                if block {
                    let next = statement(&waiter, "SELECT 1").await;
                    ensure!(
                        matches!(&next, Outcome::Failed { code, .. } if code == "25P02"),
                        "the failed block then ran SELECT 1: {next:?}"
                    );
                    exec(&waiter, "ROLLBACK").await?;
                }
                waits.push(format!("{} {code}: {message}", secs(waited)));
            }
            exec(&holder, "COMMIT").await?;
            let v = scalar(&waiter, "SELECT v FROM dl WHERE id = 1").await?;
            ensure!(v == "1", "dl holds {v} for id 1, want the holder's 1");

            exec(
                &holder,
                "CREATE TABLE lt (id bigint PRIMARY KEY) WITH (shard_key = 'id')",
            )
            .await?;
            exec(&holder, "BEGIN").await?;
            scalar(&holder, "SELECT count(*) FROM lt").await?;
            let start = Instant::now();
            let dropping = tokio::spawn(async {
                let client = connect(&aggregator()?).await?;
                exec(&client, "DROP TABLE lt").await
            });
            tokio::time::sleep(LOCK_TIMEOUT * 2).await;
            ensure!(
                !dropping.is_finished(),
                "DROP TABLE did not wait for the block that read lt"
            );
            exec(&holder, "COMMIT").await?;
            tokio::time::timeout(BOUND, dropping).await???;
            Ok(format!(
                "{}; DROP TABLE waited {} for the reader",
                waits.join("; in a block, "),
                secs(start.elapsed())
            ))
        }
        .await;
        // Closing them ends a block a failure left open, which would hold up the reset.
        drop((holder, waiter));
        exec(&connect(&aggregator()?).await?, "UPDATE dl SET v = 0").await?;
        self.report.detail(
            "a writer waiting for a block's row lock fails with 55P03 after the lock timeout; \
             DROP TABLE still waits",
            r,
        );
        Ok(())
    }

    /// A block whose client stops sending statements is closed after the idle timeout with
    /// FATAL 25P03, as Postgres does with idle_in_transaction_session_timeout, and its leaf
    /// transactions roll back, releasing their locks: the client of an abandoned block holds
    /// a connection on every leaf, and its row locks, until then. A failed block is closed too;
    /// a connection idle outside a block is not.
    async fn idle_timeout(&mut self) -> Result<()> {
        let r = async {
            let mut idlers = Vec::new();
            for (sql, fails) in [
                ("UPDATE dl SET v = v + 1 WHERE id = 2", false),
                ("SELECT 1 / 0", true),
            ] {
                // The connection's own task: an error the server sends unasked ends it.
                let (client, connection) =
                    tokio_postgres::connect(&aggregator()?, tokio_postgres::NoTls).await?;
                let connection = tokio::spawn(connection);
                exec(&client, "BEGIN").await?;
                let failed = client.simple_query(sql).await.is_err();
                ensure!(failed == fails, "{sql} in a block: failed {failed}");
                idlers.push((client, connection, Instant::now()));
            }
            let (outside, outside_since) = (connect(&aggregator()?).await?, Instant::now());
            let mut closed = Vec::new();
            for (client, connection, idle_since) in idlers {
                let ended = tokio::time::timeout(IDLE_TIMEOUT * 3, connection).await;
                let idle = idle_since.elapsed();
                let Ok(ended) = ended else {
                    bail!("a block idle for {} is still open", secs(idle));
                };
                let e = match ended? {
                    Ok(()) => bail!("the connection ended without an error"),
                    Err(e) => e,
                };
                ensure!(
                    sqlstate(&e) == "25P03" && idle >= IDLE_TIMEOUT,
                    "after {} idle the connection ended with {}: {}",
                    secs(idle),
                    sqlstate(&e),
                    message(&e)
                );
                ensure!(
                    client.simple_query("SELECT 1").await.is_err(),
                    "the closed connection still runs statements"
                );
                closed.push(format!("{} {}", secs(idle), message(&e)));
            }
            tokio::time::sleep_until(
                (outside_since + IDLE_TIMEOUT + Duration::from_secs(1)).into(),
            )
            .await;
            // At once, well inside the lock timeout: the idle block's row lock is gone, and so
            // is its update.
            let start = Instant::now();
            exec(&outside, "UPDATE dl SET v = v + 100 WHERE id = 2").await?;
            let waited = start.elapsed();
            let v = scalar(&outside, "SELECT v FROM dl WHERE id = 2").await?;
            ensure!(
                v == "100",
                "dl holds {v} for id 2, want 100: the idle block's update stayed"
            );
            Ok(format!(
                "closed after {}; the next writer waited {}",
                closed.join(", failed block after "),
                secs(waited)
            ))
        }
        .await;
        exec(&connect(&aggregator()?).await?, "UPDATE dl SET v = 0").await?;
        self.report.detail(
            "a block idle past the idle timeout is closed with 25P03 and rolled back; a \
             connection idle outside a block is not",
            r,
        );
        Ok(())
    }

    /// A cancel request stops an INSERT, an UPDATE or a COPY FROM before its commit with 57014,
    /// and nothing it wrote stays, as SingleStore's KILL QUERY rolls a write back (D29). Its leaf
    /// statements stop with it: an UPDATE waiting for a block's row lock does not go on waiting on
    /// the leaf until the lock timeout, holding a leaf connection and, in a block, the block's
    /// rollback.
    async fn cancel_writes(&mut self) -> Result<()> {
        let agg = connect(&aggregator()?).await?;
        exec(
            &agg,
            "CREATE TABLE cw (id bigint PRIMARY KEY, pad text NOT NULL) WITH (shard_key = 'id')",
        )
        .await?;
        let r = async {
            let client = connect(&aggregator()?).await?;
            let mut took = Vec::new();
            let sql = "INSERT INTO cw SELECT value, repeat('x', 100) \
                       FROM generate_series(1, 100000000) AS value";
            took.push(format!(
                "INSERT … SELECT {}",
                secs(cancel_after(&client, sql).await?)
            ));

            let holder = connect(&aggregator()?).await?;
            exec(&holder, "BEGIN").await?;
            exec(&holder, "UPDATE dl SET v = v + 1 WHERE id = 1").await?;
            for block in [false, true] {
                if block {
                    exec(&client, "BEGIN").await?;
                }
                let sql = "UPDATE dl SET v = v + 100 WHERE id = 1";
                let t = cancel_after(&client, sql).await?;
                wait_until(
                    Duration::from_secs(2),
                    "the leaf UPDATE to stop waiting for the lock",
                    || async { Ok(lock_waits().await? == 0) },
                )
                .await?;
                if block {
                    let next = statement(&client, "SELECT 1").await;
                    ensure!(
                        matches!(&next, Outcome::Failed { code, .. } if code == "25P02"),
                        "the block of the cancelled UPDATE then ran SELECT 1: {next:?}"
                    );
                    exec(&client, "ROLLBACK").await?;
                }
                let place = if block { " in a block" } else { "" };
                took.push(format!("UPDATE waiting for a lock{place} {}", secs(t)));
            }
            exec(&holder, "COMMIT").await?;
            let v = scalar(&client, "SELECT v FROM dl WHERE id = 1").await?;
            ensure!(v == "1", "dl holds {v} for id 1, want the holder's 1");

            // The cancel comes while the client sends data; the COPY ends at its next message.
            let copied = async {
                let sink = client.copy_in("COPY cw FROM STDIN").await?;
                pin_mut!(sink);
                sink.send(Bytes::from_static(b"1\tx\n2\ty\n")).await?;
                client.cancel_token().cancel_query(NoTls).await?;
                tokio::time::sleep(CANCEL_AFTER).await;
                sink.send(Bytes::from_static(b"3\tz\n")).await?;
                sink.finish().await
            };
            match tokio::time::timeout(BOUND, copied).await {
                Err(_) => bail!("the cancelled COPY got no answer within {}", secs(BOUND)),
                Ok(Ok(n)) => bail!("the COPY wrote {n} rows despite the cancel"),
                Ok(Err(e)) => ensure!(
                    sqlstate(&e) == "57014",
                    "the cancelled COPY failed with {}: {}",
                    sqlstate(&e),
                    message(&e)
                ),
            }
            took.push("COPY FROM at its next message".to_owned());
            let n = scalar(&client, "SELECT count(*) FROM cw").await?;
            let hot = hot_rows("cw").await?;
            ensure!(
                n == "0" && hot == 0,
                "cw holds {n} rows, {hot} on the leaves, after the cancels"
            );
            settled().await?;
            Ok(format!("57014 after the cancel: {}", took.join(", ")))
        }
        .await;
        exec(&agg, "UPDATE dl SET v = 0").await?;
        self.report.detail(
            "a cancel request stops INSERT, UPDATE and COPY FROM before their commit, leaf \
             statements included; nothing they wrote stays",
            r,
        );
        Ok(())
    }

    /// SHOW PROCESSLIST lists every connection with what it runs, in MySQL's columns with
    /// Postgres's states. KILL QUERY stops a connection's statement as a cancel request does; KILL
    /// CONNECTION, and plain KILL as in MySQL, closes the connection with FATAL 57P01, which rolls
    /// its block back (D29).
    async fn kill(&mut self) -> Result<()> {
        let r = async {
            // Connections told apart in the list by their ids.
            let mut labels = Vec::new();
            let idle = connect(&aggregator()?).await?;
            labels.push(("k_idle", connection_id(&idle).await?));
            // Its own connection task, which ends with the FATAL the server sends unasked.
            let (block, block_connection) = tokio_postgres::connect(&aggregator()?, NoTls).await?;
            let block_connection = tokio::spawn(block_connection);
            labels.push(("k_block", connection_id(&block).await?));
            exec(&block, "BEGIN").await?;
            exec(&block, "UPDATE dl SET v = v + 1 WHERE id = 3").await?;
            let failed = connect(&aggregator()?).await?;
            labels.push(("k_failed", connection_id(&failed).await?));
            exec(&failed, "BEGIN").await?;
            ensure!(
                failed.simple_query("SELECT 1 / 0").await.is_err(),
                "SELECT 1 / 0 did not fail"
            );
            // A reader that stopped reading: its statement returned, its rows are still being sent.
            let streamer = connect(&aggregator()?).await?;
            labels.push(("k_stream", connection_id(&streamer).await?));
            let mut stream = Box::pin(streamer.simple_query_raw("SELECT id FROM big").await?);
            while !matches!(stream.try_next().await?, Some(SimpleQueryMessage::Row(_))) {}
            let runner = connect(&aggregator()?).await?;
            labels.push(("k_run", connection_id(&runner).await?));
            let long = format!(
                "SELECT count(*) FROM generate_series(1, 100000000000) AS value WHERE '{}' <> ''",
                "x".repeat(80)
            );
            let me = connect(&aggregator()?).await?;
            labels.push(("me", connection_id(&me).await?));
            let labels = &labels;

            let running = statement(&runner, &long);
            let listed = async {
                wait_until(BOUND, "k_run's statement to be listed", || async {
                    let list = processes(&me, "SHOW PROCESSLIST", labels).await?;
                    Ok(list.get("k_run").is_some_and(|row| row[4] == "Query"))
                })
                .await?;
                let list = processes(&me, "SHOW PROCESSLIST", labels).await?;
                let short: String = long.chars().take(100).collect();
                for (db, want) in [
                    ("k_idle", ["Sleep", "idle", "NULL"]),
                    ("k_block", ["Sleep", "idle in transaction", "NULL"]),
                    (
                        "k_failed",
                        ["Sleep", "idle in transaction (aborted)", "NULL"],
                    ),
                    ("k_run", ["Query", "active", short.as_str()]),
                    ("k_stream", ["Query", "active", "SELECT id FROM big"]),
                    ("me", ["Query", "active", "SHOW PROCESSLIST"]),
                ] {
                    let row = list
                        .get(db)
                        .with_context(|| format!("{db} is not listed"))?;
                    let got: Vec<&str> = row[4..].iter().map(String::as_str).collect();
                    ensure!(
                        [got[0], got[2], got[3]] == want,
                        "{db} is listed as {got:?}, want {want:?}"
                    );
                }
                let full = processes(&me, "SHOW FULL PROCESSLIST", labels).await?;
                ensure!(full["k_run"][7] == long, "FULL shows {}", full["k_run"][7]);
                // Describe gives the columns their types: Id is a bigint.
                let typed = me.query("SHOW PROCESSLIST", &[]).await?;
                let ids: Vec<i64> = typed.iter().map(|row| row.get("Id")).collect();
                ensure!(
                    ids.contains(&parse(&list["k_run"][0])?),
                    "the extended protocol lists ids {ids:?}"
                );
                exec(&me, &format!("KILL QUERY {}", list["k_run"][0])).await?;
                anyhow::Ok((Instant::now(), list))
            };
            let (outcome, listed) = tokio::join!(running, listed);
            let (killed, list) = listed?;
            let took = killed.elapsed();
            ensure!(
                matches!(&outcome, Outcome::Failed { code, .. } if code == "57014"),
                "the statement KILL QUERY stopped ended {outcome:?}, want 57014"
            );
            ensure!(
                took < CANCELLED_WITHIN,
                "the statement ended {} after KILL QUERY",
                secs(took)
            );
            exec(&runner, "SELECT 1").await?;
            drop(stream);

            exec(&me, &format!("KILL CONNECTION {}", list["k_block"][0])).await?;
            let ended = tokio::time::timeout(CANCELLED_WITHIN, block_connection).await;
            let e = match ended {
                Err(_) => bail!("the connection KILL CONNECTION named is still open"),
                Ok(ended) => match ended? {
                    Ok(()) => bail!("the killed connection ended without an error"),
                    Err(e) => e,
                },
            };
            ensure!(
                sqlstate(&e) == "57P01",
                "the killed connection ended with {}: {}",
                sqlstate(&e),
                message(&e)
            );
            // At once: the killed block's row lock is gone, and so is its update.
            let start = Instant::now();
            exec(&me, "UPDATE dl SET v = v + 100 WHERE id = 3").await?;
            let waited = start.elapsed();
            let v = scalar(&me, "SELECT v FROM dl WHERE id = 3").await?;
            ensure!(
                v == "100",
                "dl holds {v} for id 3: the killed block's update stayed"
            );

            exec(&me, &format!("KILL {}", list["k_idle"][0])).await?;
            wait_until(CANCELLED_WITHIN, "plain KILL to close k_idle", || async {
                Ok(idle.simple_query("SELECT 1").await.is_err())
            })
            .await?;
            wait_until(CANCELLED_WITHIN, "the closed connections to go", || async {
                let list = processes(&me, "SHOW PROCESSLIST", labels).await?;
                Ok(!list.contains_key("k_block") && !list.contains_key("k_idle"))
            })
            .await?;
            let unknown = statement(&me, "KILL 999999999").await;
            ensure!(
                matches!(&unknown, Outcome::Failed { code, .. } if code == "42704"),
                "KILL of an id no session has ended {unknown:?}"
            );
            Ok(format!(
                "KILL QUERY answered in {}; KILL CONNECTION: {}; the next writer waited {}",
                secs(took),
                message(&e),
                secs(waited)
            ))
        }
        .await;
        exec(&connect(&aggregator()?).await?, "UPDATE dl SET v = 0").await?;
        self.report.detail(
            "SHOW PROCESSLIST lists what each connection runs; KILL QUERY stops a statement, KILL \
             CONNECTION closes the connection and rolls its block back",
            r,
        );
        Ok(())
    }

    /// A cancel that comes once the commit began has no effect, as one that comes too late in
    /// Postgres: the statement commits and says so. Cut short between PREPARE and the decision, it
    /// would leave the client unsure whether it took effect (D29).
    async fn cancel_in_commit(&mut self) -> Result<()> {
        let r = async {
            let client = connect(&aggregator()?).await?;
            let sum = "SELECT sum(v) FROM wide";
            let before: i64 = parse(&scalar(&client, sum).await?)?;
            let paused = self.agg.log()?.matches("pausepoint reached").count();
            let token = client.cancel_token();
            let cancel = async {
                wait_until(BOUND, "the UPDATE to pause after PREPARE", || async {
                    Ok(self.agg.log()?.matches("pausepoint reached").count() > paused)
                })
                .await?;
                token.cancel_query(NoTls).await?;
                anyhow::Ok(())
            };
            let (outcome, cancelled) =
                tokio::join!(statement(&client, "UPDATE wide SET v = v + 1"), cancel);
            cancelled?;
            ensure!(
                matches!(outcome, Outcome::Done),
                "the UPDATE cancelled after PREPARE ended {outcome:?}, want done"
            );
            let after: i64 = parse(&scalar(&client, sum).await?)?;
            ensure!(
                after == before + 2000,
                "wide sums to {after}, want {}",
                before + 2000
            );
            settled().await?;
            Ok(String::new())
        }
        .await;
        self.report.detail(
            "a cancel request after PREPARE has no effect: the UPDATE commits",
            r,
        );
        Ok(())
    }

    fn flushes(&self) -> Result<usize> {
        Ok(self.agg.log()?.matches(" flush table=col ").count())
    }
}

/// Runs `sql`, sends a cancel request for it after CANCEL_AFTER, and returns how long after the
/// cancel the statement ended, with 57014.
async fn cancel_after(client: &Client, sql: &str) -> Result<Duration> {
    let token = client.cancel_token();
    let cancel = async {
        tokio::time::sleep(CANCEL_AFTER).await;
        token.cancel_query(NoTls).await?;
        anyhow::Ok(Instant::now())
    };
    let (outcome, sent) = tokio::join!(statement(client, sql), cancel);
    let took = sent?.elapsed();
    ensure!(
        matches!(&outcome, Outcome::Failed { code, .. } if code == "57014"),
        "{sql} ended {outcome:?} after the cancel, want 57014"
    );
    ensure!(
        took < CANCELLED_WITHIN,
        "{sql} ended {} after the cancel",
        secs(took)
    );
    Ok(took)
}

/// Leaf sessions waiting for a lock.
async fn lock_waits() -> Result<i64> {
    let mut n = 0;
    for leaf in connect_leaves().await? {
        let sql = "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'";
        n += parse::<i64>(&scalar(&leaf, sql).await?)?;
    }
    Ok(n)
}

#[derive(Debug)]
enum Outcome {
    Done,
    Failed { code: String, message: String },
    Hung,
}

/// Runs `sql` with BOUND as its limit.
async fn statement(client: &Client, sql: &str) -> Outcome {
    match tokio::time::timeout(BOUND, client.simple_query(sql)).await {
        Ok(Ok(_)) => Outcome::Done,
        Ok(Err(e)) => Outcome::Failed {
            code: sqlstate(&e),
            message: message(&e),
        },
        Err(_) => Outcome::Hung,
    }
}

fn sqlstate(e: &tokio_postgres::Error) -> String {
    e.code()
        .map_or_else(|| "none".to_owned(), |c| c.code().to_owned())
}

/// What a client's statements came to.
#[derive(Default, Clone)]
struct Tally {
    done: usize,
    retried: BTreeMap<String, usize>,
    /// Failures a client could not retry by SQLSTATE: `code: message`.
    refused: Vec<String>,
    hung: usize,
}

impl Tally {
    /// Runs an autocommit statement until it succeeds, retrying retryable failures. False when
    /// the client is stuck behind a statement that hung.
    async fn run(&mut self, client: &Client, sql: &str) -> bool {
        for _ in 0..20 {
            match statement(client, sql).await {
                Outcome::Done => {
                    self.done += 1;
                    return true;
                }
                Outcome::Failed { code, .. } if RETRYABLE.contains(&code.as_str()) => {
                    *self.retried.entry(code).or_default() += 1;
                }
                Outcome::Failed { code, message } => {
                    self.refused.push(format!("{code}: {message}"));
                    return true;
                }
                Outcome::Hung => {
                    self.hung += 1;
                    return false;
                }
            }
        }
        self.refused
            .push(format!("still failing after 20 tries: {sql}"));
        true
    }

    fn merge(&mut self, other: Tally) {
        self.done += other.done;
        for (code, n) in other.retried {
            *self.retried.entry(code).or_default() += n;
        }
        self.refused.extend(other.refused);
        self.hung += other.hung;
    }

    fn clean(&self) -> Result<()> {
        ensure!(
            self.hung == 0,
            "{} statements got no answer within {}",
            self.hung,
            secs(BOUND)
        );
        ensure!(
            self.refused.is_empty(),
            "{} failures a client cannot retry by SQLSTATE, e.g. {}",
            self.refused.len(),
            self.refused[0]
        );
        Ok(())
    }
}

/// xorshift64: the same transfers every run, so a failure can be replayed.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: i64) -> i64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as i64
    }
}

/// Returns the balance changes of the transfers that committed.
async fn transfer_worker(seed: u64, transfers: usize) -> Result<(Vec<(i64, i64)>, Tally)> {
    let client = connect(&aggregator()?).await?;
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let mut deltas = Vec::new();
    let mut tally = Tally::default();
    for _ in 0..transfers {
        let from = 1 + rng.below(ACCOUNTS);
        let mut to = 1 + rng.below(ACCOUNTS - 1);
        if to >= from {
            to += 1;
        }
        let amount = 1 + rng.below(10);
        for attempt in 1.. {
            match transfer(&client, from, to, amount).await {
                Ok(()) => {
                    tally.done += 1;
                    deltas.extend([(from, -amount), (to, amount)]);
                    break;
                }
                Err(e) => {
                    exec(&client, "ROLLBACK").await?;
                    let code = sqlstate(&e);
                    if RETRYABLE.contains(&code.as_str()) && attempt < 100 {
                        *tally.retried.entry(code).or_default() += 1;
                        continue;
                    }
                    tally.refused.push(format!("{code}: {}", message(&e)));
                    break;
                }
            }
        }
    }
    Ok((deltas, tally))
}

async fn transfer(
    client: &Client,
    from: i64,
    to: i64,
    amount: i64,
) -> Result<(), tokio_postgres::Error> {
    // Rows are locked in id order, so transfers cannot deadlock one another.
    let mut changes = [(from, -amount), (to, amount)];
    changes.sort();
    client.simple_query("BEGIN").await?;
    for (id, delta) in changes {
        client
            .simple_query(&format!(
                "UPDATE acct SET balance = balance + ({delta}) WHERE id = {id}"
            ))
            .await?;
    }
    client.simple_query("COMMIT").await?;
    Ok(())
}

/// Sums the balances until stopped; returns (reads, reads whose total was off).
async fn sum_reader(stop: Arc<AtomicBool>) -> Result<(usize, usize)> {
    let client = connect(&aggregator()?).await?;
    let (mut reads, mut off) = (0, 0);
    while !stop.load(Ordering::Relaxed) {
        let sum: i64 = parse(&scalar(&client, "SELECT sum(balance) FROM acct").await?)?;
        reads += 1;
        if sum != ACCOUNTS * BALANCE {
            off += 1;
        }
    }
    Ok((reads, off))
}

async fn balances(client: &Client) -> Result<BTreeMap<i64, i64>> {
    rows(client, "SELECT id, balance FROM acct")
        .await?
        .iter()
        .map(|r| Ok((parse(&r[0])?, parse(&r[1])?)))
        .collect()
}

async fn leaf_balances() -> Result<BTreeMap<i64, i64>> {
    let leaves = connect_leaves().await?;
    let mut all = BTreeMap::new();
    for p in 0..PARTITIONS {
        for r in rows(
            leaf_of(&leaves, p),
            &format!("SELECT id, balance FROM p{p}.acct"),
        )
        .await?
        {
            all.insert(parse(&r[0])?, parse(&r[1])?);
        }
    }
    Ok(all)
}

async fn min_id(leaf: &Client, partition: usize) -> Result<i64> {
    parse(&scalar(leaf, &format!("SELECT min(id) FROM p{partition}.dl")).await?)
}

/// Ends the leaf sessions waiting for a lock, so a deadlock the suite found does not hold up the
/// cases after it.
async fn break_lock_waits() -> Result<()> {
    for leaf in connect_leaves().await? {
        exec(
            &leaf,
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
             WHERE wait_event_type = 'Lock' AND pid <> pg_backend_pid()",
        )
        .await?;
    }
    Ok(())
}

/// The most sessions busy on one leaf: a pool is held when they are POOL_SIZE. Not only the
/// readers' scans of big: the flusher, compaction and the deadlock detector take connections from
/// the same pools, and one of them holding a connection as the readers ask for theirs leaves
/// fewer than 16 scans of big on a held pool (inferred, not reproduced: two runs in about 165
/// timed out counting big's scans on the first leaf). Not the transactions exporting snapshots,
/// from pools of their own (cluster.rs).
async fn busy_sessions() -> Result<i64> {
    let mut most = 0;
    for leaf in connect_leaves().await? {
        let busy = scalar(
            &leaf,
            "SELECT count(*) FROM pg_stat_activity \
             WHERE pid <> pg_backend_pid() AND backend_type = 'client backend' \
             AND state <> 'idle' AND query NOT LIKE '%pg_export_snapshot%'",
        )
        .await?;
        most = most.max(parse(&busy)?);
    }
    Ok(most)
}

/// Each leaf's sessions but this one, counted by state and the start of their query: what the
/// pools held when they were not seen in use.
async fn sessions() -> Result<String> {
    let mut out = Vec::new();
    for (i, leaf) in connect_leaves().await?.iter().enumerate() {
        let sql = "SELECT coalesce(state, '-'), left(query, 70), count(*) FROM pg_stat_activity \
                   WHERE pid <> pg_backend_pid() AND backend_type = 'client backend' \
                   GROUP BY 1, 2 ORDER BY 3 DESC";
        for row in leaf.query(sql, &[]).await? {
            let (state, query, n): (String, String, i64) = (row.get(0), row.get(1), row.get(2));
            out.push(format!("leaf {i}: {n} {state} {query}"));
        }
    }
    Ok(out.join("\n"))
}

async fn settled() -> Result<()> {
    let (prepared, decided) = in_doubt().await?;
    ensure!(
        prepared == 0 && decided == 0,
        "{prepared} prepared transactions and {decided} commit records remain"
    );
    Ok(())
}
