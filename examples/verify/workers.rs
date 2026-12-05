//! T16 (docs/testing.md): leaf workers (design.md D50). Each partition's segments are read by the
//! worker beside its leaf, which filters them, aggregates them or takes their first rows, and
//! streams back only that. `wc` is columnstore, every row in segments; `wr` is the same rows in a
//! rowstore table, which the leaves read themselves: the oracle. The workers' own log lines
//! (`segments table=wc`) show what each returned.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use tokio_postgres::Client;

use crate::common::*;

const ROWS: i64 = 4000;
/// Distinct `k`, so a partial aggregate has at most this many rows per partition.
const KEYS: i64 = 7;

pub async fn checks(log: &str, out: &str) -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    for sql in [
        "DROP TABLE IF EXISTS wc".to_owned(),
        "DROP TABLE IF EXISTS wr".to_owned(),
        "CREATE TABLE wc (id bigint NOT NULL, k int, v float8, s text, e vector(3)) \
         WITH (shard_key = 'id', storage = 'columnstore')"
            .to_owned(),
        "CREATE TABLE wr (id bigint NOT NULL, k int, v float8, s text, e vector(3)) \
         WITH (shard_key = 'id')"
            .to_owned(),
        // Before the rows, so that each flush builds the segment's graph (D49).
        "CREATE INDEX wc_e ON wc USING hnsw (e vector_l2_ops)".to_owned(),
    ] {
        exec(&agg, &sql).await?;
    }
    for table in ["wc", "wr"] {
        exec(
            &agg,
            &format!(
                "INSERT INTO {table} SELECT i, i % {KEYS}, (i % 50) * 0.5, \
                 CASE WHEN i % 5 = 0 THEN NULL ELSE 's' || (i % 11) END, \
                 ('[' || (i % 97) || ',' || (i % 89) || ',' || (i % 83) || ']')::vector \
                 FROM generate_series(1, {ROWS}) AS g(i)"
            ),
        )
        .await?;
    }
    for sql in JOIN_TABLES {
        exec(&agg, sql).await?;
    }
    flushed("wc", Duration::from_secs(90)).await?;
    flushed("cj_a", Duration::from_secs(90)).await?;
    flushed("cj_b", Duration::from_secs(90)).await?;
    let ctx = Ctx {
        agg: &agg,
        log,
        out,
    };
    let mut report = Report::default();

    let r = ctx
        .same(
            "SELECT id, k, v, s FROM {t} WHERE k = 3 AND v > 10 ORDER BY id",
            |rows, read| {
                ensure!(read.rows == rows, "the workers sent {} rows", read.rows);
                Ok(())
            },
        )
        .await;
    report.detail(
        "rows: the workers filter the segments and send only the rows that pass",
        r,
    );

    let r = ctx
        .same(
            "SELECT k, count(*), count(s), sum(v), min(s), max(id), avg(v) FROM {t} \
             GROUP BY k ORDER BY k",
            |_, read| {
                ensure!(
                    read.rows <= PARTITIONS * KEYS as usize,
                    "the workers sent {} rows for {KEYS} groups in {PARTITIONS} partitions",
                    read.rows
                );
                Ok(())
            },
        )
        .await;
    report.detail(
        "partial aggregate: each worker sends a row per group, not per row",
        r,
    );

    let r = ctx
        .same("SELECT count(*) FROM {t}", |_, read| {
            ensure!(
                read.rows == PARTITIONS,
                "the workers sent {} rows",
                read.rows
            );
            Ok(())
        })
        .await;
    report.detail(
        "count(*), which decodes no column: a row per worker read",
        r,
    );

    let r = ctx
        .same(
            "SELECT id, v FROM {t} ORDER BY v DESC, id LIMIT 5",
            |_, read| {
                ensure!(
                    read.rows <= PARTITIONS * 5,
                    "the workers sent {} rows for LIMIT 5",
                    read.rows
                );
                Ok(())
            },
        )
        .await;
    report.detail("top-k: each worker sends its first rows only", r);

    let r = ctx.graph().await;
    report.detail("a worker answers a top-k from the segment graphs", r);

    let r = ctx.cached().await;
    report.detail("each worker keeps the segments it read in its cache", r);

    let r = ctx.block().await;
    report.detail(
        "a transaction block reads its own hot rows, and the segments a worker reads",
        r,
    );

    let r = ctx.joins().await;
    report.detail(
        "co-located joins of columnstore tables run on the workers, as the leaves join the same \
         rows in rowstore tables (D52)",
        r,
    );

    let r = ctx.join_pruned().await;
    report.detail(
        "a filter on the shard key of either table has one worker join one partition",
        r,
    );

    let r = ctx.join_block().await;
    report.detail(
        "a join on the workers inside a block sees the block's inserts and deletes",
        r,
    );

    // Last: a LIMIT cancels the reads it no longer needs, and a worker that finished one first
    // logs it after the statement, into what `run` would count for the next.
    let r = async {
        let rows = rows(&agg, "SELECT 1 FROM wc LIMIT 3").await?;
        ensure!(rows.len() == 3, "{} rows", rows.len());
        Ok(String::new())
    }
    .await;
    report.detail("rows of no column cross from a worker", r);

    let r = async {
        // Eight partitions of one row each would leave OFFSET 8 nothing: each must send nine.
        let sql = "SELECT id, k FROM wc WHERE k = 3 LIMIT 1 OFFSET 8";
        let found = rows(&agg, sql).await?;
        ensure!(
            found.len() == 1 && found[0][1] == "3",
            "{sql} returned {found:?}"
        );
        let line = last_log_line(log, "scan", "wc")?;
        ensure!(
            line.contains(" LIMIT 9 "),
            "the leaves and workers were not given LIMIT 9: {line}"
        );
        Ok(String::new())
    }
    .await;
    report.detail(
        "a filtered LIMIT without ORDER BY: each worker sends its first rows that pass, OFFSET \
         included",
        r,
    );

    report.finish()
}

/// The queries the fallback checks run on `wc` and `wr` (`{t}`): a filter, a partial aggregate
/// and a top-k.
const FALLBACK: &[&str] = &[
    "SELECT id, k, v, s FROM {t} WHERE k = 3 AND v > 10 ORDER BY id",
    "SELECT k, count(*), count(s), sum(v), min(s), max(id), avg(v) FROM {t} \
     GROUP BY k ORDER BY k",
    "SELECT id, v FROM {t} ORDER BY v DESC, id LIMIT 5",
];

/// While the first worker is down (D55): the aggregator reads its partitions itself, the other
/// worker still reads its own, and the results are the rowstore's; the log says so once.
pub async fn down(log: &str) -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    let worker = first_worker()?;
    let mut report = Report::default();
    // Some partitions by the worker that is up, the others here.
    let split = |line: &str| -> Result<()> {
        let remote = log_number(line, "remote")?;
        ensure!(remote > 0 && remote < PARTITIONS, "{line}");
        ensure!(log_number(line, "read")? > 0, "{line}");
        Ok(())
    };
    for query in FALLBACK {
        let r = async {
            let columnstore = rows(&agg, &query.replace("{t}", "wc")).await?;
            split(&last_log_line(log, "scan", "wc")?)?;
            let rowstore = rows(&agg, &query.replace("{t}", "wr")).await?;
            ensure!(
                columnstore == rowstore,
                "{columnstore:?}\n  rowstore {rowstore:?}"
            );
            Ok(())
        }
        .await;
        report.check(&format!("read here in place of the worker: {query}"), r);
    }
    let r = async {
        let query = JOINS[0];
        let columnstore = query.replace("{a}", "cj_a").replace("{b}", "cj_b");
        let plan = explain(&agg, &columnstore).await?;
        ensure!(plan.contains("JOIN on the workers"), "{plan}");
        let got = rows(&agg, &columnstore).await?;
        split(&last_log_line(log, "scan", "cj_a")?)?;
        let want = rows(&agg, &query.replace("{a}", "rj_a").replace("{b}", "rj_b")).await?;
        ensure!(got == want, "{got:?}\n  rowstore {want:?}");
        Ok(())
    }
    .await;
    report.check(
        "joined here in place of the worker: a join of columnstore tables",
        r,
    );
    let r = async {
        // Past the 5 s the aggregator waits before trying the worker again: it fails again,
        // which is the same outage.
        tokio::time::sleep(Duration::from_secs(6)).await;
        rows(&agg, &FALLBACK[0].replace("{t}", "wc")).await?;
        let text = std::fs::read_to_string(log)?;
        let warned = text
            .lines()
            .filter(|l| l.contains("worker unreachable") && l.contains(&worker))
            .count();
        ensure!(
            warned == 1,
            "{warned} `worker unreachable` lines for {worker}"
        );
        Ok(())
    }
    .await;
    report.check(
        "the aggregator logs once that it reads in place of the worker",
        r,
    );
    let r = async {
        let n = scalar(&agg, "SELECT count(*) FROM wr").await?;
        ensure!(n == ROWS.to_string(), "count {n}");
        Ok(())
    }
    .await;
    report.check("rowstore reads need no worker", r);
    report.finish()
}

/// While the first worker is stopped (SIGSTOP), its connection still open: the aggregator gives
/// up waiting for its answer and reads its partitions itself, well before HTTP/2's keepalive would
/// give up on the connection (D55).
pub async fn hung(log: &str) -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    let worker = first_worker()?;
    let mut report = Report::default();
    let r = async {
        let query = FALLBACK[1];
        let started = Instant::now();
        let columnstore = rows(&agg, &query.replace("{t}", "wc")).await?;
        let took = started.elapsed();
        ensure!(took < Duration::from_secs(8), "the read took {took:?}");
        let line = last_log_line(log, "scan", "wc")?;
        ensure!(log_number(&line, "remote")? < PARTITIONS, "{line}");
        let rowstore = rows(&agg, &query.replace("{t}", "wr")).await?;
        ensure!(
            columnstore == rowstore,
            "{columnstore:?}\n  rowstore {rowstore:?}"
        );
        let text = std::fs::read_to_string(log)?;
        ensure!(
            text.lines().any(|l| l.contains("worker unreachable")
                && l.contains(&worker)
                && l.contains("did not answer")),
            "no `worker unreachable … did not answer` line for {worker}"
        );
        Ok(format!("{took:?}"))
    }
    .await;
    report.detail(
        "a worker that stops answering: read here within seconds, with the rowstore's results",
        r,
    );
    report.finish()
}

/// The first worker is back: once the aggregator tries it again, it reads its partitions again.
pub async fn up(log: &str) -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    let mut report = Report::default();
    let r = wait_until(
        Duration::from_secs(15),
        "every partition read by a worker again",
        || async {
            let n = scalar(&agg, "SELECT count(*) FROM wc").await?;
            ensure!(n == ROWS.to_string(), "count {n}");
            Ok(log_number(&last_log_line(log, "scan", "wc")?, "remote")? == PARTITIONS)
        },
    )
    .await;
    report.check("the aggregator goes back to a worker that is back", r);
    report.finish()
}

/// Without STRATA_WORKERS the aggregator reads the segments itself, with the same results.
pub async fn local(log: &str) -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    let mut report = Report::default();
    let r = async {
        let query = JOINS[0];
        let columnstore = query.replace("{a}", "cj_a").replace("{b}", "cj_b");
        let plan = explain(&agg, &columnstore).await?;
        ensure!(
            plan.contains("JoinExec"),
            "without workers the join does not run here:\n{plan}"
        );
        let got = rows(&agg, &columnstore).await?;
        let want = rows(&agg, &query.replace("{a}", "rj_a").replace("{b}", "rj_b")).await?;
        ensure!(got == want, "{got:?}\n  rowstore {want:?}");
        Ok(())
    }
    .await;
    report.check("joined here: a join of columnstore tables", r);
    for query in [
        "SELECT id, k, v, s FROM {t} WHERE k = 3 AND v > 10 ORDER BY id",
        "SELECT k, count(*), count(s), sum(v), min(s), max(id), avg(v) FROM {t} \
         GROUP BY k ORDER BY k",
        "SELECT id, v FROM {t} ORDER BY v DESC, id LIMIT 5",
    ] {
        let r = async {
            let columnstore = rows(&agg, &query.replace("{t}", "wc")).await?;
            let line = last_log_line(log, "scan", "wc")?;
            ensure!(log_number(&line, "remote")? == 0, "{line}");
            ensure!(log_number(&line, "read")? > 0, "{line}");
            let rowstore = rows(&agg, &query.replace("{t}", "wr")).await?;
            ensure!(
                columnstore == rowstore,
                "{columnstore:?}\n  rowstore {rowstore:?}"
            );
            Ok(())
        }
        .await;
        report.check(&format!("read here: {query}"), r);
    }
    report.finish()
}

/// cj_a and cj_b are columnstore, rj_a and rj_b rowstore with the same rows, all sharded by k;
/// cj_dim a reference table. cj_b has the odd k of cj_a and twenty of its own.
const JOIN_TABLES: &[&str] = &[
    "DROP TABLE IF EXISTS cj_a",
    "DROP TABLE IF EXISTS cj_b",
    "DROP TABLE IF EXISTS rj_a",
    "DROP TABLE IF EXISTS rj_b",
    "DROP TABLE IF EXISTS cj_dim",
    "CREATE TABLE cj_a (k int NOT NULL, n int, s text) \
     WITH (shard_key = 'k', storage = 'columnstore')",
    "CREATE TABLE cj_b (k int NOT NULL, m int, t text) \
     WITH (shard_key = 'k', storage = 'columnstore')",
    "CREATE TABLE rj_a (k int NOT NULL, n int, s text) WITH (shard_key = 'k')",
    "CREATE TABLE rj_b (k int NOT NULL, m int, t text) WITH (shard_key = 'k')",
    "CREATE REFERENCE TABLE cj_dim (id int PRIMARY KEY, name text NOT NULL)",
    "INSERT INTO cj_a SELECT i, i % 10, 's' || (i % 7) FROM generate_series(1, 300) AS g(i)",
    "INSERT INTO rj_a SELECT i, i % 10, 's' || (i % 7) FROM generate_series(1, 300) AS g(i)",
    "INSERT INTO cj_b SELECT i, i * 10, CASE WHEN i % 5 = 0 THEN NULL ELSE 't' || i END \
     FROM generate_series(1, 320) AS g(i) WHERE i % 2 = 1 OR i > 300",
    "INSERT INTO rj_b SELECT i, i * 10, CASE WHEN i % 5 = 0 THEN NULL ELSE 't' || i END \
     FROM generate_series(1, 320) AS g(i) WHERE i % 2 = 1 OR i > 300",
    "INSERT INTO cj_dim SELECT i, 'd' || i FROM generate_series(0, 6) AS g(i)",
];

/// Joins on the shard key, `{a}` and `{b}` both columnstore or both rowstore.
const JOINS: &[&str] = &[
    "SELECT a.k, a.n, b.m FROM {a} a JOIN {b} b ON a.k = b.k ORDER BY a.k",
    // The ON filter on b rules out rows of b, which come back as NULLs.
    "SELECT a.k, b.m FROM {a} a LEFT JOIN {b} b ON a.k = b.k AND b.m > 1000 ORDER BY a.k",
    "SELECT b.k, a.s FROM {a} a RIGHT JOIN {b} b ON a.k = b.k ORDER BY b.k",
    "SELECT a.n, count(*), sum(b.m), count(b.t) FROM {a} a JOIN {b} b ON a.k = b.k \
     WHERE a.s <> 's3' GROUP BY a.n ORDER BY a.n",
    "SELECT a.k, d.name FROM {a} a JOIN {b} b ON a.k = b.k JOIN cj_dim d ON d.id = a.n \
     ORDER BY a.k",
    // A rowstore table joins a columnstore one on the workers too.
    "SELECT a.k, r.m FROM {a} a JOIN rj_b r ON r.k = a.k ORDER BY a.k",
    "SELECT count(*) FROM {a} a JOIN {b} b ON a.k = b.k",
];

/// The plan of `sql`, one line per row of EXPLAIN.
async fn explain(agg: &Client, sql: &str) -> Result<String> {
    Ok(rows(agg, &format!("EXPLAIN {sql}"))
        .await?
        .concat()
        .join("\n"))
}

fn first_worker() -> Result<String> {
    let workers = std::env::var("STRATA_WORKERS").context("STRATA_WORKERS is not set")?;
    Ok(workers.split(',').next().unwrap_or_default().to_owned())
}

struct Ctx<'a> {
    agg: &'a Client,
    log: &'a str,
    out: &'a str,
}

/// What the workers logged for the reads of one statement.
#[derive(Debug, Default)]
struct WorkerReads {
    /// Reads, one per partition.
    reads: usize,
    rows: usize,
    read: usize,
    cached: usize,
    searched: usize,
}

impl Ctx<'_> {
    /// Every `segments table=wc` line of each worker's logs, by file.
    fn worker_lines(&self) -> Result<BTreeMap<PathBuf, Vec<String>>> {
        let mut lines = BTreeMap::new();
        for entry in std::fs::read_dir(self.out)? {
            let path = entry?.path();
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            if name.starts_with("worker") && name.ends_with(".log") {
                let text = std::fs::read_to_string(&path)?;
                let found = text
                    .lines()
                    .filter(|l| l.contains(" segments table=wc "))
                    .map(str::to_owned)
                    .collect();
                lines.insert(path, found);
            }
        }
        Ok(lines)
    }

    /// Runs `sql` on the aggregator; what the workers logged for it, and its scan line, which
    /// must say a worker read every partition.
    async fn run(&self, sql: &str) -> Result<(Vec<Vec<String>>, WorkerReads)> {
        let before = self.worker_lines()?;
        let rows = rows(self.agg, sql).await?;
        let line = last_log_line(self.log, "scan", "wc")?;
        ensure!(
            log_number(&line, "remote")? == PARTITIONS,
            "not every partition was read by a worker: {line}"
        );
        let mut reads = WorkerReads::default();
        for (path, lines) in self.worker_lines()? {
            let seen = before.get(&path).map_or(0, Vec::len);
            for line in &lines[seen..] {
                reads.reads += 1;
                reads.rows += log_number(line, "rows")?;
                reads.read += log_number(line, "read")?;
                reads.cached += log_number(line, "cached")?;
                reads.searched += log_number(line, "searched")?;
            }
        }
        ensure!(
            reads.reads == PARTITIONS,
            "{} worker reads for {PARTITIONS} partitions",
            reads.reads
        );
        Ok((rows, reads))
    }

    /// `query` with `{t}` as wc, read by the workers, and as wr: the same rows. `check` gets the
    /// row count and what the workers logged.
    async fn same(
        &self,
        query: &str,
        check: impl Fn(usize, &WorkerReads) -> Result<()>,
    ) -> Result<String> {
        let (columnstore, reads) = self.run(&query.replace("{t}", "wc")).await?;
        let rowstore = rows(self.agg, &query.replace("{t}", "wr")).await?;
        ensure!(
            columnstore == rowstore,
            "columnstore {columnstore:?}\n  rowstore {rowstore:?}"
        );
        check(columnstore.len(), &reads)?;
        Ok(format!(
            "{} rows; the workers sent {}",
            columnstore.len(),
            reads.rows
        ))
    }

    async fn graph(&self) -> Result<String> {
        let sql = "SELECT id FROM wc ORDER BY e <-> '[10.5,20.5,30.5]' LIMIT 5";
        let (rows, reads) = self.run(sql).await?;
        ensure!(rows.len() == 5, "{} rows", rows.len());
        ensure!(reads.searched > 0, "no worker searched a graph: {reads:?}");
        let line = last_log_line(self.log, "scan", "wc")?;
        ensure!(
            log_number(&line, "searched")? == reads.searched,
            "the scan line counts other searches than the workers: {line}"
        );
        Ok(format!("{} graphs searched", reads.searched))
    }

    async fn cached(&self) -> Result<String> {
        let sql = "SELECT id, s FROM wc WHERE k = 5";
        self.run(sql).await?;
        let (_, reads) = self.run(sql).await?;
        ensure!(
            reads.read > 0 && reads.cached == reads.read,
            "the second read found {} of {} segments in the workers' caches",
            reads.cached,
            reads.read
        );
        let line = last_log_line(self.log, "scan", "wc")?;
        ensure!(
            log_number(&line, "cached")? == reads.cached,
            "the scan line counts other cache hits than the workers: {line}"
        );
        Ok(format!("{} segments", reads.read))
    }

    async fn joins(&self) -> Result<String> {
        for query in JOINS {
            let columnstore = query.replace("{a}", "cj_a").replace("{b}", "cj_b");
            let plan = explain(self.agg, &columnstore).await?;
            ensure!(
                plan.contains("JOIN on the workers") && !plan.contains("JoinExec"),
                "the join does not run on the workers: {columnstore}\n{plan}"
            );
            let got = rows(self.agg, &columnstore).await?;
            let line = last_log_line(self.log, "scan", "cj_a")?;
            ensure!(
                log_number(&line, "remote")? == PARTITIONS && log_number(&line, "read")? > 0,
                "not every partition was joined by a worker from its segments: {line}"
            );
            // With no filter, no segment of either table is ruled out.
            ensure!(
                *query != JOINS[0] || log_number(&line, "skipped")? == 0,
                "an unfiltered join skipped segments: {line}"
            );
            let want = rows(
                self.agg,
                &query.replace("{a}", "rj_a").replace("{b}", "rj_b"),
            )
            .await?;
            ensure!(
                got == want,
                "{columnstore}\n  workers  {got:?}\n  rowstore {want:?}"
            );
        }
        // Off the shard key: rows that join are in different partitions.
        let sql = "SELECT count(*) FROM cj_a a JOIN cj_b b ON a.n = b.k";
        let plan = explain(self.agg, sql).await?;
        ensure!(
            plan.contains("JoinExec"),
            "joined per partition: {sql}\n{plan}"
        );
        let got = scalar(self.agg, sql).await?;
        let want = scalar(self.agg, &sql.replace("cj_", "rj_")).await?;
        ensure!(got == want, "{sql}: {got}, rowstore {want}");
        Ok(format!("{} joins", JOINS.len()))
    }

    async fn join_pruned(&self) -> Result<String> {
        let sql = "SELECT b.m FROM cj_a a JOIN cj_b b ON a.k = b.k WHERE b.k = 7";
        let plan = explain(self.agg, sql).await?;
        let partitions = plan
            .lines()
            .find(|l| l.contains("PartitionScanExec") && l.contains("JOIN"))
            .and_then(|l| l.split_once("partitions=["))
            .and_then(|(_, rest)| rest.split_once(']'))
            .with_context(|| format!("no join on the workers:\n{plan}"))?
            .0;
        ensure!(
            !partitions.contains(','),
            "the join on b.k = 7 reads partitions [{partitions}]"
        );
        let got = rows(self.agg, sql).await?;
        ensure!(got == [["70"]], "{sql}: {got:?}");
        Ok(String::new())
    }

    async fn join_block(&self) -> Result<String> {
        let sql = "SELECT a.k, b.m FROM cj_a a JOIN cj_b b ON a.k = b.k \
                   WHERE a.k IN (7, 900) ORDER BY a.k";
        exec(self.agg, "BEGIN").await?;
        let seen = async {
            exec(self.agg, "INSERT INTO cj_a VALUES (900, 1, 'x')").await?;
            exec(self.agg, "INSERT INTO cj_b VALUES (900, 9000, 'y')").await?;
            exec(self.agg, "DELETE FROM cj_b WHERE k = 7").await?;
            rows(self.agg, sql).await
        }
        .await;
        exec(self.agg, "ROLLBACK").await?;
        let seen = seen?;
        ensure!(seen == [["900", "9000"]], "the block's join sees {seen:?}");
        let after = rows(self.agg, sql).await?;
        ensure!(
            after == [["7", "70"]],
            "after ROLLBACK the join sees {after:?}"
        );
        Ok(String::new())
    }

    async fn block(&self) -> Result<String> {
        let count = "SELECT count(*) FROM {t} WHERE k = 3";
        let expected: i64 = parse(&scalar(self.agg, &count.replace("{t}", "wr")).await?)?;
        exec(self.agg, "BEGIN").await?;
        let result = async {
            exec(
                self.agg,
                "INSERT INTO wc VALUES (100001, 3, 1.5, 'x', '[1,2,3]')",
            )
            .await?;
            let (rows, _) = self.run(&count.replace("{t}", "wc")).await?;
            let n: i64 = parse(&rows[0][0])?;
            ensure!(n == expected + 1, "count {n}, expected {}", expected + 1);
            Ok(())
        }
        .await;
        exec(self.agg, "ROLLBACK").await?;
        result?;
        Ok(String::new())
    }
}
