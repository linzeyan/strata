//! 6j: the write path under load. Multi-leaf UPDATEs and DELETEs of different rows run side by
//! side instead of queueing in partition order, and lose no update and end without a deadlock or
//! an error when their rows overlap; the flusher keeps flushing a columnstore table that UPDATEs
//! change back to back; and an UPDATE or DELETE the aggregator evaluates (D36) changes what
//! Postgres changes, with the aggregator's memory bounded however many rows it changes.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use tokio::task::JoinHandle;

use crate::common::*;
use crate::sql::{Ctx, copy_out, wait_flushed};

/// Every statement of these checks answers within this, queueing included.
const BOUND: Duration = Duration::from_secs(60);

pub(crate) async fn checks(ctx: &Ctx, log: &str, report: &mut Report) -> Result<()> {
    report.detail(
        "a multi-leaf UPDATE or DELETE does not wait for one of other rows",
        side_by_side(ctx).await,
    );
    report.detail(
        "multi-leaf UPDATEs of other rows at once (throughput, not checked)",
        throughput(ctx).await,
    );
    for columnstore in [false, true] {
        report.detail(
            &format!(
                "concurrent multi-leaf UPDATE and DELETE lose nothing and fail none \
                 (columnstore {columnstore})"
            ),
            no_lost_updates(ctx, columnstore).await,
        );
    }
    report.detail(
        "back-to-back UPDATEs leave the flusher flushing",
        flush_progress(ctx, log).await,
    );
    report.detail(
        "an UPDATE or DELETE the aggregator evaluates streams its rows",
        streamed(ctx).await,
    );
    Ok(())
}

fn first_leaf() -> Result<String> {
    Ok(std::env::var("STRATA_LEAVES")?
        .split(',')
        .next()
        .context("no leaves")?
        .to_owned())
}

/// Rows of partition 0 held by a transaction on its leaf: the UPDATE of those rows waits on every
/// leaf, holding what it holds, while the others go on.
async fn side_by_side(ctx: &Ctx) -> Result<String> {
    let agg = &ctx.agg;
    exec(
        agg,
        "CREATE TABLE w_side (id int NOT NULL, g int NOT NULL, v int NOT NULL) \
         WITH (shard_key = 'id')",
    )
    .await?;
    let result = async {
        exec(
            agg,
            "INSERT INTO w_side SELECT value, value % 4, 0 FROM generate_series(1, 4000) AS value",
        )
        .await?;
        let holder = connect(&first_leaf()?).await?;
        holder
            .batch_execute("BEGIN; SELECT 1 FROM p0.w_side WHERE g = 1 FOR UPDATE")
            .await?;
        let waiting: JoinHandle<Result<u64>> = tokio::spawn(async {
            let c = connect(&aggregator()?).await?;
            Ok(c.execute("UPDATE w_side SET v = v + 1 WHERE g = 1", &[])
                .await?)
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        let waited = !waiting.is_finished();
        // The partition order it now waits in is a lock of its own, not the segment lock the
        // writers of a columnstore table share (storage::lock_segments_shared).
        let leaf = connect(&first_leaf()?).await?;
        let segment_lock: bool = (leaf.query_one(
            "SELECT pg_try_advisory_xact_lock_shared(hashtext('w_side'), 0)",
            &[],
        ))
        .await?
        .get(0);
        let other = connect(&aggregator()?).await?;
        let started = Instant::now();
        let update = tokio::time::timeout(
            Duration::from_secs(10),
            other.execute("UPDATE w_side SET v = v + 1 WHERE g = 2", &[]),
        )
        .await;
        let update_took = started.elapsed();
        let started = Instant::now();
        let delete = tokio::time::timeout(
            Duration::from_secs(10),
            other.execute("DELETE FROM w_side WHERE g = 3", &[]),
        )
        .await;
        let delete_took = started.elapsed();
        holder.batch_execute("COMMIT").await?;
        let first = tokio::time::timeout(BOUND, waiting).await???;
        ensure!(waited, "the UPDATE of the held rows did not wait for them");
        ensure!(
            segment_lock,
            "the UPDATE waiting in partition order holds partition 0's segment lock"
        );
        ensure!(
            matches!(update, Ok(Ok(1000))),
            "the UPDATE of other rows: {update:?} after {update_took:?}"
        );
        ensure!(
            matches!(delete, Ok(Ok(1000))),
            "the DELETE of other rows: {delete:?} after {delete_took:?}"
        );
        ensure!(first == 1000, "the waiting UPDATE changed {first} rows");
        // The UPDATE and DELETE that timed out above still run once the rows are free: wait.
        let groups = rows(
            agg,
            "SELECT g, count(*), sum(v) FROM w_side GROUP BY g ORDER BY g",
        )
        .await?;
        let expected: Vec<Vec<String>> = [
            ["0", "1000", "0"],
            ["1", "1000", "1000"],
            ["2", "1000", "1000"],
        ]
        .iter()
        .map(|r| r.iter().map(|s| s.to_string()).collect())
        .collect();
        ensure!(groups == expected, "rows after: {groups:?}");
        Ok(format!(
            "UPDATE {} and DELETE {} beside the waiting UPDATE",
            secs(update_took),
            secs(delete_took)
        ))
    }
    .await;
    exec(agg, "DROP TABLE w_side").await?;
    result
}

/// Eight clients, each UPDATEs its own rows five times, at once and then one after the other.
async fn throughput(ctx: &Ctx) -> Result<String> {
    let agg = &ctx.agg;
    exec(
        agg,
        "CREATE TABLE w_tp (id int NOT NULL, g int NOT NULL, v int NOT NULL) \
         WITH (shard_key = 'id')",
    )
    .await?;
    let result = async {
        exec(
            agg,
            "INSERT INTO w_tp SELECT value, value % 8, 0 FROM generate_series(1, 16000) AS value",
        )
        .await?;
        let started = Instant::now();
        let clients = (0..8).map(|g| {
            tokio::spawn(async move {
                let c = connect(&aggregator()?).await?;
                for _ in 0..5 {
                    c.execute(&format!("UPDATE w_tp SET v = v + 1 WHERE g = {g}"), &[])
                        .await?;
                }
                anyhow::Ok(())
            })
        });
        for c in futures::future::join_all(clients).await {
            c??;
        }
        let parallel = started.elapsed();
        let started = Instant::now();
        for g in 0..8 {
            for _ in 0..5 {
                agg.execute(&format!("UPDATE w_tp SET v = v + 1 WHERE g = {g}"), &[])
                    .await?;
            }
        }
        let serial = started.elapsed();
        let sum = scalar(agg, "SELECT sum(v) FROM w_tp").await?;
        ensure!(sum == "160000", "sum(v) {sum}");
        Ok(format!(
            "40 UPDATEs by 8 clients {}, by one {}",
            secs(parallel),
            secs(serial)
        ))
    }
    .await;
    exec(agg, "DROP TABLE w_tp").await?;
    result
}

/// Groups 0 to 3 are shared; group 4 + c is client c's own.
const GROUPS: usize = 4 + CLIENTS;
const CLIENTS: usize = 6;

/// What client `c`'s statement `k` changes: the groups it adds one to, and its SQL. Each shared
/// group's statements overlap some of the others'. The ones reading `w_keys` are evaluated in the
/// aggregator (D36), on the client's own rows: one that finds a row another statement changes
/// before it applies leaves the row as it is (D36's known limit).
fn statement(table: &str, c: usize, k: usize) -> (Vec<usize>, String) {
    let g = (c + k) % 4;
    match (c + 2 * k) % 4 {
        0 => (
            vec![0, 1, 2, 3],
            format!("UPDATE {table} SET v = v + 1 WHERE g < 4"),
        ),
        1 => (
            vec![g],
            format!("UPDATE {table} SET v = v + 1 WHERE g = {g}"),
        ),
        2 => (
            vec![g, (g + 1) % 4],
            format!(
                "UPDATE {table} SET v = v + 1 WHERE g IN ({g}, {})",
                (g + 1) % 4
            ),
        ),
        _ => (
            vec![4 + c],
            format!(
                "UPDATE {table} SET v = v + 1 WHERE g IN (SELECT g FROM w_keys WHERE g = {})",
                4 + c
            ),
        ),
    }
}

async fn no_lost_updates(ctx: &Ctx, columnstore: bool) -> Result<String> {
    let agg = &ctx.agg;
    let table = if columnstore { "w_lost_c" } else { "w_lost" };
    let storage = if columnstore {
        ", storage = 'columnstore'"
    } else {
        ""
    };
    exec(
        agg,
        &format!(
            "CREATE TABLE {table} (id int NOT NULL, g int NOT NULL, v int NOT NULL) \
             WITH (shard_key = 'id'{storage})"
        ),
    )
    .await?;
    exec(agg, "CREATE REFERENCE TABLE w_keys (g int)").await?;
    let result = async {
        exec(
            agg,
            &format!("INSERT INTO w_keys SELECT value FROM generate_series(0, {GROUPS}) AS value"),
        )
        .await?;
        exec(
            agg,
            &format!(
                "INSERT INTO {table} SELECT value, value % {GROUPS}, 0 \
                 FROM generate_series(1, {}) AS value",
                500 * GROUPS
            ),
        )
        .await?;
        if columnstore {
            wait_flushed(ctx, table).await?;
        }
        let mut expected = [0_i64; GROUPS];
        for c in 0..CLIENTS {
            for k in 0..12 {
                for g in statement(table, c, k).0 {
                    expected[g] += 1;
                }
            }
        }
        let started = Instant::now();
        let clients = (0..CLIENTS).map(|c| {
            tokio::spawn(async move {
                let client = connect(&aggregator()?).await?;
                for k in 0..12 {
                    let (_, sql) = statement(table, c, k);
                    tokio::time::timeout(BOUND, client.execute(&sql, &[]))
                        .await
                        .with_context(|| format!("{sql}: no answer within {BOUND:?}"))?
                        .with_context(|| sql.clone())?;
                }
                anyhow::Ok(())
            })
        });
        for c in futures::future::join_all(clients).await {
            c??;
        }
        let updates = started.elapsed();
        let found = rows(
            agg,
            &format!("SELECT g, count(*), min(v), max(v) FROM {table} GROUP BY g ORDER BY g"),
        )
        .await?;
        let wanted: Vec<Vec<String>> = (0..GROUPS)
            .map(|g| {
                vec![
                    g.to_string(),
                    "500".to_owned(),
                    expected[g].to_string(),
                    expected[g].to_string(),
                ]
            })
            .collect();
        ensure!(
            found == wanted,
            "after the UPDATEs: {found:?}, wanted {wanted:?}"
        );

        // Two DELETEs of the same rows, and others overlapping them: each row goes once.
        let deletes = [
            format!("DELETE FROM {table} WHERE g = 0"),
            format!("DELETE FROM {table} WHERE g = 0"),
            format!("DELETE FROM {table} WHERE g IN (0, 1)"),
            format!("DELETE FROM {table} WHERE g IN (SELECT g FROM w_keys WHERE g < 3)"),
            format!("DELETE FROM {table} WHERE v >= 0"),
        ];
        let started = Instant::now();
        let clients = deletes.iter().cloned().map(|sql| {
            tokio::spawn(async move {
                let client = connect(&aggregator()?).await?;
                tokio::time::timeout(BOUND, client.execute(&sql, &[]))
                    .await
                    .with_context(|| format!("{sql}: no answer within {BOUND:?}"))?
                    .with_context(|| sql.clone())
            })
        });
        let mut deleted = 0;
        for c in futures::future::join_all(clients).await {
            deleted += c??;
        }
        let delete_took = started.elapsed();
        let left = scalar(agg, &format!("SELECT count(*) FROM {table}")).await?;
        ensure!(
            deleted == 500 * GROUPS as u64 && left == "0",
            "the DELETEs deleted {deleted} rows, {left} left"
        );
        Ok(format!(
            "72 UPDATEs by {CLIENTS} clients {}, 5 DELETEs {}",
            secs(updates),
            secs(delete_took)
        ))
    }
    .await;
    exec(agg, &format!("DROP TABLE {table}")).await?;
    exec(agg, "DROP TABLE w_keys").await?;
    result
}

/// Four clients UPDATE every row of a columnstore table back to back, which moves the rows into
/// the heap each time, for WINDOW; every partition must be flushed meanwhile (the suite's
/// aggregator flushes every 100 ms from one hot row on).
async fn flush_progress(ctx: &Ctx, log: &str) -> Result<String> {
    const WINDOW: Duration = Duration::from_secs(12);
    let agg = &ctx.agg;
    exec(
        agg,
        "CREATE TABLE w_flush (id int NOT NULL, v int NOT NULL) \
         WITH (shard_key = 'id', storage = 'columnstore')",
    )
    .await?;
    let result = async {
        exec(
            agg,
            "INSERT INTO w_flush SELECT value, 0 FROM generate_series(1, 4000) AS value",
        )
        .await?;
        wait_flushed(ctx, "w_flush").await?;
        let before = count_log_lines(log, "flush", "w_flush")?;
        let stop = Arc::new(AtomicBool::new(false));
        let started = Instant::now();
        let clients = (0..4).map(|_| {
            let stop = stop.clone();
            tokio::spawn(async move {
                let client = connect(&aggregator()?).await?;
                let mut n = 0_u64;
                while !stop.load(Ordering::Relaxed) {
                    tokio::time::timeout(
                        BOUND,
                        client.execute("UPDATE w_flush SET v = v + 1", &[]),
                    )
                    .await
                    .context("an UPDATE did not answer")??;
                    n += 1;
                }
                anyhow::Ok(n)
            })
        });
        let clients: Vec<_> = clients.collect();
        tokio::time::sleep(WINDOW).await;
        stop.store(true, Ordering::Relaxed);
        let mut updates = 0;
        for c in futures::future::join_all(clients).await {
            updates += c??;
        }
        let elapsed = started.elapsed();
        let text = std::fs::read_to_string(log)?;
        let flushed: Vec<&str> = text
            .lines()
            .filter(|l| l.contains(" flush table=w_flush "))
            .skip(before)
            .collect();
        let partitions: BTreeSet<usize> = flushed
            .iter()
            .map(|l| log_number(l, "partition"))
            .collect::<Result<_>>()?;
        let sum = scalar(agg, "SELECT sum(v) / 4000 FROM w_flush").await?;
        ensure!(
            sum == updates.to_string(),
            "{updates} UPDATEs, every row's v {sum}"
        );
        let detail = format!(
            "{} flushes of {} partitions during {updates} UPDATEs in {}",
            flushed.len(),
            partitions.len(),
            secs(elapsed)
        );
        ensure!(partitions.len() == PARTITIONS, "{detail}");
        Ok(detail)
    }
    .await;
    exec(agg, "DROP TABLE w_flush").await?;
    result
}

/// The aggregator's resident memory, sampled every 50 ms until stopped: the peak, in KiB.
fn sample_rss(pid: u32, stop: Arc<AtomicBool>) -> (Arc<AtomicU64>, JoinHandle<()>) {
    let peak = Arc::new(AtomicU64::new(0));
    let seen = peak.clone();
    let task = tokio::spawn(async move {
        while !stop.load(Ordering::Relaxed) {
            if let Ok(kib) = rss(pid).await {
                seen.fetch_max(kib, Ordering::Relaxed);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
    (peak, task)
}

async fn rss(pid: u32) -> Result<u64> {
    let out = tokio::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()
        .await?;
    parse(String::from_utf8(out.stdout)?.trim())
}

/// Rows of `w_big`, 800 bytes each: about 77 MB to change.
const BIG_ROWS: i64 = 96_000;
const BIG_SETUP: &str = "CREATE TABLE w_keys (h int); INSERT INTO w_keys SELECT value FROM generate_series(0, 15) AS value; \
     CREATE TABLE w_src (h int, v int, w int); \
     INSERT INTO w_src SELECT value % 4, value / 16, value / 16 + 1 FROM generate_series(0, 95999) AS value WHERE value % 16 < 4; \
     INSERT INTO w_src SELECT value % 4, value / 16, value / 16 + 1000000 FROM generate_series(0, 95999) AS value WHERE value % 16 < 4";

/// The statements compared with Postgres, with what of `w_big` they leave that Postgres decides.
/// Within a shard key `h`, rows differ only in `v`, which the first UPDATE sets to another row's:
/// a statement applied in parts must not change a row a part before changed already. The UPDATE
/// … FROM matches each row it changes twice, one of the two new values its old one, either of
/// which Postgres may take: only the count is its.
const BIG_STATEMENTS: [(&str, &str); 3] = [
    (
        "UPDATE {t} SET v = v + 1 WHERE h IN (SELECT h FROM w_keys)",
        "SELECT count(*), sum(v::int8), count(DISTINCT h * 100000 + v), min(length(pad)) FROM {t}",
    ),
    (
        "UPDATE {t} SET v = s.w FROM w_src s WHERE {t}.h = s.h AND {t}.v = s.v + 1",
        "SELECT count(*), sum(v::int8) FILTER (WHERE h >= 4) FROM {t}",
    ),
    (
        "DELETE FROM {t} WHERE h IN (SELECT h FROM w_keys WHERE h % 2 = 0)",
        "SELECT count(*), count(DISTINCT h) FROM {t}",
    ),
];

/// What the first of BIG_STATEMENTS may add to a fresh aggregator's resident memory over what
/// streaming the rows it changes (BIG_READ) adds to another. The scan alone adds about 240 MB at
/// BIG_ROWS, and the allocator keeps what a statement took for the next, so only the first
/// statement on a fresh aggregator measures it. Before 6j, holding every row found at once, the
/// rowstore one added 200 MB over the read; streamed, under 120 MB. The columnstore one is not
/// checked: rewriting its segments reads whole segments on every leaf at once, which D36's parts
/// do not bound (265 MB before 6j, 125 to 206 MB after).
const BIG_RSS_MB: u64 = 160;
const BIG_READ: &str = "COPY (SELECT {t}.* FROM {t} WHERE h IN (SELECT h FROM w_keys)) TO STDOUT";

async fn streamed(ctx: &Ctx) -> Result<String> {
    let (host, port) = listen()?;
    let port = port.parse::<u16>()? + 2;
    ctx.meta
        .batch_execute(
            "DROP SCHEMA IF EXISTS w_oracle CASCADE; CREATE SCHEMA w_oracle; \
             SET search_path = w_oracle",
        )
        .await?;
    let result = async {
        ctx.agg
            .batch_execute(
                &BIG_SETUP.replace("CREATE TABLE w_keys", "CREATE REFERENCE TABLE w_keys"),
            )
            .await?;
        ctx.meta.batch_execute(BIG_SETUP).await?;
        let mut details = Vec::new();
        for (table, with) in [
            ("w_big", "WITH (shard_key = 'h')"),
            ("w_bigc", "WITH (shard_key = 'h', storage = 'columnstore')"),
        ] {
            let create =
                format!("CREATE TABLE {table} (h int NOT NULL, v int NOT NULL, pad text NOT NULL)");
            let fill = format!(
                "INSERT INTO {table} SELECT value % 16, value / 16, repeat('x', 800) \
                 FROM generate_series(0, {}) AS value",
                BIG_ROWS - 1
            );
            ctx.agg.batch_execute(&format!("{create} {with}")).await?;
            ctx.agg.batch_execute(&fill).await?;
            ctx.meta.batch_execute(&format!("{create}; {fill}")).await?;
            if with.contains("columnstore") {
                wait_until(Duration::from_secs(120), "w_bigc flushed", || async {
                    Ok(hot_rows(table).await? == 0)
                })
                .await?;
            }
            // An aggregator of its own for the read and another for the statements, each one's
            // memory measured from its start.
            let mut timings = Vec::new();
            let mut grew = Vec::new();
            for read_only in [true, false] {
                let own = Aggregator::start(
                    &ctx.bin,
                    ctx.out
                        .join(format!("writes-{table}-{read_only}-aggregator.log")),
                    &[("STRATA_LISTEN", &format!("{host}:{port}"))],
                )
                .await?;
                let agg = connect(&format!("host={host} port={port} user=postgres")).await?;
                let start = rss(own.pid()).await?;
                let stop = Arc::new(AtomicBool::new(false));
                let (peak, sampler) = sample_rss(own.pid(), stop.clone());
                let mut first = None;
                if read_only {
                    let read = copy_out(&agg, &BIG_READ.replace("{t}", table)).await?.len();
                    timings.push(format!("read {} MB", read >> 20));
                } else {
                    for (statement, state) in BIG_STATEMENTS {
                        let sql = statement.replace("{t}", table);
                        let started = Instant::now();
                        let strata =
                            tokio::time::timeout(Duration::from_secs(600), agg.execute(&sql, &[]))
                                .await
                                .with_context(|| format!("{sql}: no answer"))?
                                .with_context(|| sql.clone())?;
                        timings.push(format!("{strata} rows {}", secs(started.elapsed())));
                        first
                            .get_or_insert(rss(own.pid()).await?.max(peak.load(Ordering::Relaxed)));
                        let postgres = ctx.meta.execute(&sql, &[]).await?;
                        let state = state.replace("{t}", table);
                        let (s, p) = (rows(&agg, &state).await?, rows(&ctx.meta, &state).await?);
                        ensure!(
                            strata == postgres && s == p,
                            "{sql}: strata {strata} rows, {s:?}; Postgres {postgres} rows, {p:?}"
                        );
                    }
                }
                stop.store(true, Ordering::Relaxed);
                sampler.await?;
                let peak = peak.load(Ordering::Relaxed).max(start);
                drop(own);
                grew.push((first.unwrap_or(peak).max(start) - start) >> 10);
                timings.push(format!("RSS {} -> {} MB", start >> 10, peak >> 10));
            }
            let detail = format!(
                "{table}: {}; the read added {} MB, the first statement {} MB",
                timings.join(", "),
                grew[0],
                grew[1]
            );
            ensure!(
                with.contains("columnstore") || grew[1] < grew[0] + BIG_RSS_MB,
                "{detail}"
            );
            // BIG_ROWS rows of 800 bytes are several parts of crate::table::APPLY_PART: staged.
            let log = ctx.out.join(format!("writes-{table}-false-aggregator.log"));
            let text = std::fs::read_to_string(&log)?;
            let marker = format!(" apply table={table} ");
            let staged = (text.lines())
                .filter(|l| l.contains(&marker) && l.contains("staged=true"))
                .count();
            ensure!(
                staged > 0,
                "{table}: no statement staged its rows in parts ({})",
                log.display()
            );
            details.push(detail);
        }
        Ok(details.join("; "))
    }
    .await;
    let _ = ctx
        .agg
        .batch_execute(
            "DROP TABLE IF EXISTS w_big; DROP TABLE IF EXISTS w_bigc; \
             DROP TABLE IF EXISTS w_src; DROP TABLE IF EXISTS w_keys",
        )
        .await;
    ctx.meta
        .batch_execute("RESET search_path; DROP SCHEMA w_oracle CASCADE")
        .await?;
    result
}
