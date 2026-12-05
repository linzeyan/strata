//! T8: scale. Ten million rows through one aggregator. Loading, flushing and reading them keeps
//! the aggregator's memory far below their size; operators that hold state in proportion to their
//! input (sorts, many groups, joins) stay within the aggregator's memory pool by spilling (a hash
//! join that outgrows it runs again as a sort-merge join), or fail with a clear error, instead of
//! exhausting the host, and a spill that fills the disk fails cleanly; aggregate pushdown cuts what
//! the leaves send; UPDATE and DELETE decode the largest segments within the bound; and thousands
//! of segments are read, pruned, rewritten, collected and dropped. The peak resident memory comes
//! from /proc and the full disk is a tmpfs, so the suite runs on Linux (the orb or tart cluster).

use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail, ensure};
use futures::{StreamExt, TryStreamExt, pin_mut};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use tokio_postgres::{Client, SimpleQueryMessage, SimpleQueryRow};

use crate::common::*;
use crate::faults::sudo;

const ROWS: i64 = 10_000_000;
const ID_SUM: i64 = ROWS * (ROWS + 1) / 2;
/// The most resident memory the aggregator may reach while it loads, flushes or streams ROWS rows:
/// far below their size (about 450 MB as Arrow arrays), so no step holds them all. A columnstore
/// scan holds the segment file each of the 8 partitions reads, up to 16 MiB each (flush.rs), on
/// top of the idle aggregator and the batches in flight. Before T8 the load took 1.6 GB and the
/// scan of big_col 570 MB.
const STREAM_BOUND_MB: u64 = 320;
/// The aggregator's DataFusion memory pool in this suite (STRATA_QUERY_MEMORY_MB).
const QUERY_MEMORY_MB: u64 = 256;
/// The bound while an operator fills the pool: the pool plus what the aggregator holds besides.
const QUERY_BOUND_MB: u64 = QUERY_MEMORY_MB + STREAM_BOUND_MB;
/// STRATA_STREAM_MEMORY_MB while statements stream at once: four segment files.
const STREAM_MEMORY_MB: u64 = 64;
const CONCURRENT_SCANS: usize = 8;
const CONCURRENT_LOADS: usize = 4;
const LOAD_ROWS: i64 = 1_000_000;
/// More than STREAM_MEMORY_MB as the aggregator holds it: Arrow arrays of about 60 MB, and a
/// position per row (48 MB). Before positions counted, the block passed the budget and the
/// aggregator reached 544 MB, converting the rows to Rust values at once.
const BLOCK_ROWS: i64 = 3_000_000;
/// What DataFusion says when an operator that cannot spill would exceed the pool.
const EXHAUSTED: &str = "Resources exhausted";
/// What the aggregator logs when a hash join outgrows the pool and the query is planned again.
const SORT_MERGE: &str = "planning the query with sort-merge joins";
/// Rounds of inserts into `many`, each flushed into one segment per partition: more segment files
/// than one S3 list page (1000) holds.
const ROUNDS: i64 = 300;
const ROUND_ROWS: i64 = 600 * PARTITIONS as i64;
const ORPHANS: usize = 1500;
const GC_GRACE_MS: &str = "5000";
/// STRATA_COMPACT_INTERVAL_MS that keeps compaction from running during a step.
const NO_COMPACTION: &str = "3600000";
/// STRATA_FLUSH_ROWS while big_col loads: its flush is measured on its own.
const NO_FLUSH: &str = "1000000000";
/// Every step of the suite must end within this.
const STEP: Duration = Duration::from_secs(900);
/// The file system the full-disk step spills to. ORDER BY s spills up to 65 MB with the suite's
/// pool (tart); a smaller pool does not spill more: below 128 MB, DataFusion refuses the sort at
/// once, as it cannot merge what it spilled.
const SPILL_DISK_MB: u64 = 16;

pub async fn checks(bin: &str, out: &str) -> Result<()> {
    let mut suite = Suite {
        bin: bin.to_owned(),
        out: PathBuf::from(out),
        agg: None,
        starts: 0,
        memory: Memory(0),
        log: String::new(),
        report: Report::default(),
    };
    suite.restart(NO_FLUSH, GC_GRACE_MS).await?;
    println!("idle aggregator: {} MB resident", suite.memory.resident()?);
    suite.load("big_row", "").await?;
    suite.load("big_col", ", storage = 'columnstore'").await?;
    suite.flush().await?;
    suite.scan("big_row").await?;
    suite.scan("big_col").await?;
    suite.pushdown().await?;
    suite.columnstore_aggregates().await?;
    suite.heavy().await?;
    suite.spill_full_disk().await?;
    suite.concurrent().await?;
    suite.segment_writes().await?;
    suite.many_segments().await?;
    let r = no_panics(&suite.out);
    suite.report.detail("no aggregator panicked", r);
    suite.report.finish()
}

struct Suite {
    bin: String,
    out: PathBuf,
    agg: Option<Aggregator>,
    starts: usize,
    memory: Memory,
    /// The running aggregator's log.
    log: String,
    report: Report,
}

/// The aggregator's resident memory, from /proc.
struct Memory(u32);

impl Memory {
    /// Starts a new peak at the current resident size.
    fn reset(&self) -> Result<()> {
        std::fs::write(format!("/proc/{}/clear_refs", self.0), "5").context("reset the peak RSS")
    }

    /// The peak resident size since the last reset, in MB.
    fn peak(&self) -> Result<u64> {
        self.field("VmHWM")
    }

    fn resident(&self) -> Result<u64> {
        self.field("VmRSS")
    }

    fn field(&self, name: &str) -> Result<u64> {
        let path = format!("/proc/{}/status", self.0);
        let status = std::fs::read_to_string(&path).with_context(|| format!("read {path}"))?;
        let kb: u64 = status
            .lines()
            .find_map(|l| l.strip_prefix(name)?.strip_prefix(':'))
            .and_then(|v| v.trim().strip_suffix("kB")?.trim().parse().ok())
            .with_context(|| format!("no {name} in {path}"))?;
        Ok(kb / 1024)
    }
}

struct Measured {
    took: Duration,
    peak: u64,
}

impl Measured {
    /// The measurement for the record, or an error when the peak is above `bound`.
    fn within(&self, bound: u64) -> Result<String> {
        ensure!(self.peak <= bound, "{self}: above the {bound} MB bound");
        Ok(self.to_string())
    }
}

impl fmt::Display for Measured {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}, peak {} MB", secs(self.took), self.peak)
    }
}

impl Suite {
    /// Replaces the aggregator with a fresh one before a measured step: the allocator keeps what
    /// an earlier step freed, and that must not count against the next.
    async fn restart(&mut self, flush_rows: &str, gc_grace_ms: &str) -> Result<()> {
        self.restart_with(flush_rows, gc_grace_ms, &[]).await
    }

    /// `restart` with more of the aggregator's environment.
    async fn restart_with(
        &mut self,
        flush_rows: &str,
        gc_grace_ms: &str,
        more: &[(&str, &str)],
    ) -> Result<()> {
        self.agg = None;
        self.starts += 1;
        let log = self.out.join(format!("{:02}-aggregator.log", self.starts));
        let memory = QUERY_MEMORY_MB.to_string();
        let mut env = vec![
            ("STRATA_GC_GRACE_MS", gc_grace_ms),
            ("STRATA_QUERY_MEMORY_MB", memory.as_str()),
            ("STRATA_FLUSH_ROWS", flush_rows),
        ];
        env.extend_from_slice(more);
        let agg = Aggregator::start(&self.bin, log.clone(), &env).await?;
        self.memory = Memory(agg.pid());
        self.log = log.to_string_lossy().into_owned();
        self.agg = Some(agg);
        Ok(())
    }

    /// Runs `step`, timing it and taking the aggregator's peak resident memory meanwhile.
    async fn measure<T>(
        &self,
        step: impl Future<Output = Result<T>>,
    ) -> Result<(Result<T>, Measured)> {
        self.memory.reset()?;
        let start = Instant::now();
        let value = tokio::time::timeout(STEP, step)
            .await
            .unwrap_or_else(|_| Err(anyhow!("did not end within {STEP:?}")));
        let took = start.elapsed();
        Ok((
            value,
            Measured {
                took,
                peak: self.memory.peak()?,
            },
        ))
    }

    /// One INSERT … SELECT of every row: the aggregator passes them on to the leaves as they come.
    async fn load(&mut self, table: &str, with: &str) -> Result<()> {
        self.restart(NO_FLUSH, GC_GRACE_MS).await?;
        let client = connect(&aggregator()?).await?;
        exec(
            &client,
            &format!(
                "CREATE TABLE {table} (id bigint NOT NULL, k bigint NOT NULL, \
                 v double precision NOT NULL, s text NOT NULL) WITH (shard_key = 'id'{with})"
            ),
        )
        .await?;
        let insert = format!(
            "INSERT INTO {table} SELECT value, value % 1000, CAST(value AS DOUBLE) / 2, \
             concat('row-', CAST(value AS VARCHAR)) FROM generate_series(1, {ROWS}) AS value"
        );
        let (n, m) = self.measure(affected(&client, &insert)).await?;
        let r = n.and_then(|n| {
            ensure!(n == ROWS as u64, "{m}: inserted {n} rows");
            m.within(STREAM_BOUND_MB)
        });
        self.report.detail(
            &format!("load: one INSERT … SELECT of {ROWS} rows into {table}"),
            r,
        );
        Ok(())
    }

    /// The bulk load leaves every partition of big_col with ROWS / PARTITIONS hot rows at once.
    async fn flush(&mut self) -> Result<()> {
        self.restart(&FLUSH_ROWS.to_string(), GC_GRACE_MS).await?;
        let (done, m) = self.measure(flushed("big_col", STEP)).await?;
        let r = async {
            done.with_context(|| m.to_string())?;
            let (segments, rows, largest) = segment_stats("big_col").await?;
            ensure!(rows == ROWS, "{m}: the segments hold {rows} rows");
            let m = m.within(STREAM_BOUND_MB)?;
            Ok(format!(
                "{m}; {segments} segments, the largest {largest} rows"
            ))
        }
        .await;
        self.report
            .detail("flush: every hot row of big_col moves into segments", r);
        Ok(())
    }

    /// A client reads every row as fast as it can.
    async fn scan(&mut self, table: &str) -> Result<()> {
        self.restart(&FLUSH_ROWS.to_string(), GC_GRACE_MS).await?;
        let client = connect(&aggregator()?).await?;
        let sql = format!("SELECT id, k, v, s FROM {table}");
        let mut sum = 0;
        let read = stream(&client, &sql, |row| {
            sum += parse::<i64>(row.get(0).context("NULL id")?)?;
            Ok(())
        });
        let (n, m) = self.measure(read).await?;
        let r = n.and_then(|n| {
            ensure!(
                n == ROWS && sum == ID_SUM,
                "{m}: {n} rows, ids sum to {sum}"
            );
            m.within(STREAM_BOUND_MB)
        });
        self.report
            .detail(&format!("scan: SELECT * FROM {table}"), r);
        Ok(())
    }

    /// The same aggregates with and without pushdown (counts of two DISTINCT arguments are not
    /// pushed down, so adding them makes DataFusion aggregate every row): equal results, and the leaves send a row per group and
    /// partition instead of every row.
    async fn pushdown(&mut self) -> Result<()> {
        let client = connect(&aggregator()?).await?;
        let cases = [
            ("count, sum, avg, min and max of big_row", "", "", 1),
            (
                "the same per k (1000 groups)",
                "k, ",
                " GROUP BY k ORDER BY k",
                1000,
            ),
        ];
        for (name, key, rest, groups) in cases {
            let r = async {
                let select = format!("{key}count(*), sum(id), min(s), max(v), avg(id)");
                let pushed = format!("SELECT {select} FROM big_row{rest}");
                let plain = format!(
                    "SELECT {select}, count(DISTINCT v) + count(DISTINCT s) FROM big_row{rest}"
                );
                let (a, a_took, a_line) = self.timed(&client, &pushed, "big_row").await?;
                let (b, b_took, b_line) = self.timed(&client, &plain, "big_row").await?;
                let b: Vec<Vec<String>> = b
                    .into_iter()
                    .map(|mut r| {
                        r.pop();
                        r
                    })
                    .collect();
                ensure!(a.len() == groups, "{} groups", a.len());
                if let Some(i) = (0..a.len()).find(|&i| a[i] != b[i]) {
                    anyhow::bail!("pushed {:?}, not pushed {:?}", a[i], b[i]);
                }
                if groups == 1 {
                    let want = [ROWS.to_string(), ID_SUM.to_string()];
                    ensure!(a[0][..2] == want, "count and sum {:?}", &a[0][..2]);
                }
                let (a_hot, b_hot) = (
                    log_number(&a_line, "hot_rows")?,
                    log_number(&b_line, "hot_rows")?,
                );
                ensure!(
                    a_line.contains("partial=true") && a_hot <= PARTITIONS * groups,
                    "pushed: {a_line}"
                );
                ensure!(
                    b_line.contains("partial=false") && b_hot == ROWS as usize,
                    "not pushed: {b_line}"
                );
                Ok(format!(
                    "{} vs {} without pushdown; the leaves sent {a_hot} vs {b_hot} rows",
                    secs(a_took),
                    secs(b_took)
                ))
            }
            .await;
            self.report.detail(&format!("pushdown: {name}"), r);
        }
        Ok(())
    }

    /// big_col's rows are all in segments, which only the aggregator reads: count(*) needs their
    /// metadata alone, sum(id) decodes a column of every segment.
    async fn columnstore_aggregates(&mut self) -> Result<()> {
        let client = connect(&aggregator()?).await?;
        for (sql, want) in [
            ("SELECT count(*) FROM big_col", ROWS),
            ("SELECT sum(id) FROM big_col", ID_SUM),
        ] {
            let r = async {
                let (rows, took, line) = self.timed(&client, sql, "big_col").await?;
                ensure!(rows == vec![vec![want.to_string()]], "{rows:?}");
                let (read, segments) = (log_number(&line, "read")?, log_number(&line, "segments")?);
                let want_read = if sql.contains("count(*)") {
                    0
                } else {
                    segments
                };
                ensure!(read == want_read, "read {read} of {segments} segments");
                Ok(format!(
                    "{}; read {read} of {segments} segments, {} from the cache",
                    secs(took),
                    log_number(&line, "cached")?
                ))
            }
            .await;
            self.report.detail(&format!("columnstore: {sql}"), r);
        }
        Ok(())
    }

    /// Operators whose state grows with their input, on ten million rows: each completes within
    /// the pool, spilling to disk, or fails with DataFusion's resources-exhausted error; either way
    /// the aggregator keeps serving.
    async fn heavy(&mut self) -> Result<()> {
        let rows_want = vec![vec![ROWS.to_string()]];
        let cases: [(&str, String); 2] = [
            (
                "count(DISTINCT s)",
                "SELECT count(DISTINCT s) FROM big_row".into(),
            ),
            (
                "GROUP BY id (ten million groups)",
                "SELECT count(*) FROM (SELECT id, count(*) AS n FROM big_row GROUP BY id) g".into(),
            ),
        ];
        for (name, sql) in cases {
            self.restart(&FLUSH_ROWS.to_string(), GC_GRACE_MS).await?;
            let client = connect(&aggregator()?).await?;
            let step = async {
                let got = rows(&client, &sql).await?;
                ensure!(got == rows_want, "{got:?}");
                Ok(())
            };
            let (done, m) = self.measure(step).await?;
            let r = self.spilled_or_refused(&client, done, m).await;
            self.report.detail(&format!("memory: {name}"), r);
        }
        // The build side of a hash join, ten million rows, outgrows the pool: before D18 the
        // join failed; now the query runs again as a sort-merge join, which spills.
        self.restart(&FLUSH_ROWS.to_string(), GC_GRACE_MS).await?;
        let client = connect(&aggregator()?).await?;
        let step = async {
            let sql = "SELECT count(*) FROM big_row r JOIN big_col c ON r.id = c.id";
            let got = rows(&client, sql).await?;
            ensure!(got == rows_want, "{got:?}");
            Ok(())
        };
        let (done, m) = self.measure(step).await?;
        let r = async {
            done.with_context(|| m.to_string())?;
            let m = m.within(QUERY_BOUND_MB)?;
            let log = std::fs::read_to_string(&self.log)?;
            ensure!(log.contains(SORT_MERGE), "no {SORT_MERGE:?} in the log");
            Ok(format!("{m}; as a sort-merge join"))
        };
        let r = r.await;
        self.report.detail("memory: join of big_row and big_col", r);
        // A full sort streams its result: check the order as it arrives.
        self.restart(&FLUSH_ROWS.to_string(), GC_GRACE_MS).await?;
        let client = connect(&aggregator()?).await?;
        let mut previous = String::new();
        let mut unordered = 0;
        let sort = stream(&client, "SELECT s FROM big_row ORDER BY s", |row| {
            let s = row.get(0).context("NULL s")?;
            if s < previous.as_str() {
                unordered += 1;
            }
            previous = s.to_owned();
            Ok(())
        });
        let (n, m) = self.measure(sort).await?;
        let done = n.and_then(|n| {
            ensure!(
                n == ROWS && unordered == 0,
                "{n} rows, {unordered} out of order"
            );
            Ok(())
        });
        let r = self.spilled_or_refused(&client, done, m).await;
        self.report.detail("memory: ORDER BY s (a full sort)", r);
        Ok(())
    }

    /// Statements streaming at once share STRATA_STREAM_MEMORY_MB (D18). Without it, eight scans of
    /// big_col each held a segment file per partition, up to 1 GB together, and four loads 16 MiB
    /// each on top. With room for four files they take turns, and the aggregator stays within
    /// STREAM_BOUND_MB. A block's INSERT … SELECT holds its whole input until it ends: past the
    /// budget it fails, and leaves nothing.
    async fn concurrent(&mut self) -> Result<()> {
        let budget = STREAM_MEMORY_MB.to_string();
        self.restart_with(
            &FLUSH_ROWS.to_string(),
            GC_GRACE_MS,
            &[("STRATA_STREAM_MEMORY_MB", budget.as_str())],
        )
        .await?;
        let admin = connect(&aggregator()?).await?;
        for i in 0..CONCURRENT_LOADS {
            exec(
                &admin,
                &format!(
                    "CREATE TABLE load_{i} (id bigint NOT NULL, s text NOT NULL) \
                     WITH (shard_key = 'id')"
                ),
            )
            .await?;
        }
        let mut clients = Vec::new();
        for _ in 0..CONCURRENT_SCANS + CONCURRENT_LOADS {
            clients.push(connect(&aggregator()?).await?);
        }
        let scans = clients[..CONCURRENT_SCANS].iter().map(|client| async move {
            let sum = scalar(client, "SELECT sum(id) FROM big_col").await?;
            ensure!(sum == ID_SUM.to_string(), "sum(id) {sum}");
            Ok(())
        });
        let loads = clients[CONCURRENT_SCANS..]
            .iter()
            .enumerate()
            .map(|(i, client)| async move {
                let sql = format!(
                    "INSERT INTO load_{i} SELECT value, concat('row-', CAST(value AS VARCHAR)) \
                     FROM generate_series(1, {LOAD_ROWS}) AS value"
                );
                let n = affected(client, &sql).await?;
                ensure!(n == LOAD_ROWS as u64, "load_{i}: {n} rows");
                Ok(())
            });
        let step = async {
            let (scans, loads) = futures::join!(
                futures::future::try_join_all(scans),
                futures::future::try_join_all(loads)
            );
            scans.and(loads).map(drop)
        };
        let (done, m) = self.measure(step).await?;
        let r = done.and_then(|()| m.within(STREAM_BOUND_MB)).map(|m| {
            format!("{m}; {CONCURRENT_SCANS} scans of big_col and {CONCURRENT_LOADS} loads at once")
        });
        self.report.detail(
            &format!("memory: statements streaming at once share {STREAM_MEMORY_MB} MB"),
            r,
        );

        let r = async {
            exec(&admin, "BEGIN").await?;
            let sql = format!(
                "INSERT INTO load_0 SELECT value + {LOAD_ROWS}, 'in a block' \
                 FROM generate_series(1, {BLOCK_ROWS}) AS value"
            );
            let refused = admin.simple_query(&sql).await;
            exec(&admin, "ROLLBACK").await?;
            let e = match refused {
                Ok(_) => bail!("a block's INSERT of {BLOCK_ROWS} rows passed the budget"),
                Err(e) => e,
            };
            ensure!(
                e.code().map(|c| c.code()) == Some("53200"),
                "{}",
                message(&e)
            );
            let left = scalar(&admin, "SELECT count(*) FROM load_0").await?;
            ensure!(left == LOAD_ROWS.to_string(), "load_0 has {left} rows");
            Ok(message(&e))
        }
        .await;
        self.report.detail(
            "memory: a block's INSERT … SELECT past the budget fails with 53200",
            r,
        );
        for i in 0..CONCURRENT_LOADS {
            exec(&admin, &format!("DROP TABLE load_{i}")).await?;
        }
        Ok(())
    }

    /// Spill files go to the OS temp directory, without a limit of their own (design.md, known
    /// limits). When the disk fills, the sort that spills must fail with the OS's error, leave no
    /// spill file behind, and leave the aggregator serving. TMPDIR points it at a small tmpfs.
    async fn spill_full_disk(&mut self) -> Result<()> {
        let dir = self.out.join("spill");
        std::fs::create_dir_all(&dir)?;
        let dir = std::fs::canonicalize(&dir)?;
        let dir = dir.to_str().context("spill directory")?;
        // A run that stopped midway may have left it mounted.
        let _ = sudo(&["umount", dir]).await;
        let size = format!("size={SPILL_DISK_MB}m,mode=1777");
        sudo(&["mount", "-t", "tmpfs", "-o", &size, "strata-spill", dir]).await?;
        let r = self.spill_into(dir).await;
        self.report.detail(
            &format!("memory: a sort that fills the disk ({SPILL_DISK_MB} MB) fails cleanly"),
            r,
        );
        sudo(&["umount", dir]).await
    }

    async fn spill_into(&mut self, dir: &str) -> Result<String> {
        self.restart_with(&FLUSH_ROWS.to_string(), GC_GRACE_MS, &[("TMPDIR", dir)])
            .await?;
        let client = connect(&aggregator()?).await?;
        let sort = stream(&client, "SELECT s FROM big_row ORDER BY s", |_| Ok(()));
        let (n, m) = self.measure(sort).await?;
        let e = match n {
            Ok(n) => bail!("{m}: the sort returned {n} rows on a full disk"),
            Err(e) => format!("{e:#}"),
        };
        ensure!(
            e.contains("No space left on device"),
            "{m}: not the OS's error: {e}"
        );
        // DataFusion deletes a spill file when the sort that wrote it is dropped, as the failed
        // query's tasks wind down: after the error has reached the client.
        let failed = Instant::now();
        let gone = wait_until(Duration::from_secs(10), "the spill files to go", || async {
            Ok(files_under(std::path::Path::new(dir))?.is_empty())
        })
        .await;
        ensure!(
            gone.is_ok(),
            "spill files left behind: {:?}",
            files_under(std::path::Path::new(dir))?
        );
        let cleanup = failed.elapsed();
        let one = scalar(&client, "SELECT count(*) FROM big_row WHERE id = 1")
            .await
            .context("the aggregator stopped serving")?;
        ensure!(one == "1", "SELECT after the sort: {one}");
        let at = e.find("No space").unwrap_or_default();
        let excerpt: String = e[at.saturating_sub(80)..].chars().take(160).collect();
        Ok(format!(
            "{m}; spill files gone {:.1}s after the error; {excerpt}",
            cleanup.as_secs_f64()
        ))
    }

    /// UPDATE and DELETE of segment rows decode each segment they touch whole (D11), one per
    /// partition at a time; big_col's are the largest a flush writes. One row, then a tenth of the
    /// rows of every segment: the aggregator must stay within the bound of a load.
    async fn segment_writes(&mut self) -> Result<()> {
        // Compaction would rewrite the segments meanwhile.
        self.restart_with(
            &FLUSH_ROWS.to_string(),
            GC_GRACE_MS,
            &[("STRATA_COMPACT_INTERVAL_MS", NO_COMPACTION)],
        )
        .await?;
        let client = connect(&aggregator()?).await?;
        let (segments, _, largest) = segment_stats("big_col").await?;
        let cases = [
            (
                "UPDATE of one row",
                "UPDATE big_col SET v = v + 1 WHERE id = 1",
                1,
            ),
            (
                "DELETE of a tenth of the rows",
                "DELETE FROM big_col WHERE id % 10 = 0",
                ROWS / 10,
            ),
        ];
        for (name, sql, want) in cases {
            let (n, m) = self.measure(affected(&client, sql)).await?;
            let r = n.and_then(|n| {
                ensure!(n == want as u64, "{m}: {n} rows");
                m.within(STREAM_BOUND_MB)
            });
            self.report.detail(
                &format!(
                    "segments: {name} of big_col ({segments} segments of up to {largest} rows)"
                ),
                r.map(|m| m.to_string()),
            );
        }
        let r = async {
            let tenth = ROWS / 10;
            let want = vec![
                (ROWS - tenth).to_string(),
                (ID_SUM - 10 * tenth * (tenth + 1) / 2).to_string(),
            ];
            let got = first_row(&client, "SELECT count(*), sum(id) FROM big_col").await?;
            ensure!(got == want, "(count, sum(id)) {got:?}, want {want:?}");
            let v = scalar(&client, "SELECT v FROM big_col WHERE id = 1").await?;
            ensure!(v == "1.5", "the updated row has v = {v}");
            Ok(String::new())
        }
        .await;
        self.report
            .detail("segments: big_col holds what the UPDATE and DELETE left", r);
        Ok(())
    }

    async fn spilled_or_refused(
        &self,
        client: &Client,
        done: Result<()>,
        m: Measured,
    ) -> Result<String> {
        let outcome = match done {
            Ok(()) => m.within(QUERY_BOUND_MB)?,
            Err(e) if format!("{e:#}").contains(EXHAUSTED) => {
                let m = m.within(QUERY_BOUND_MB)?;
                let message = format!("{e:#}");
                let at = message.find(EXHAUSTED).unwrap_or_default();
                let excerpt: String = message[at..].chars().take(120).collect();
                format!("{m}; refused: {excerpt}")
            }
            Err(e) => return Err(e.context(m.to_string())),
        };
        let one = scalar(client, "SELECT count(*) FROM big_row WHERE id = 1")
            .await
            .context("the aggregator stopped serving")?;
        ensure!(one == "1", "SELECT after the query: {one}");
        Ok(outcome)
    }

    /// Rows of `sql`, how long it took, and the scan log line it left for `table`.
    async fn timed(
        &self,
        client: &Client,
        sql: &str,
        table: &str,
    ) -> Result<(Vec<Vec<String>>, Duration, String)> {
        let start = Instant::now();
        let got = rows(client, sql).await?;
        let took = start.elapsed();
        Ok((got, took, last_log_line(&self.log, "scan", table)?))
    }

    /// A table flushed ROUNDS times, into thousands of small segments: reads, pruning, DELETE,
    /// UPDATE, GC with more files than one list page, and DROP TABLE.
    async fn many_segments(&mut self) -> Result<()> {
        // Compaction waits for the last steps: the ones before need every small segment.
        self.restart_with(
            &FLUSH_ROWS.to_string(),
            GC_GRACE_MS,
            &[("STRATA_COMPACT_INTERVAL_MS", NO_COMPACTION)],
        )
        .await?;
        let client = connect(&aggregator()?).await?;
        let leaves = connect_leaves().await?;
        exec(
            &client,
            "CREATE TABLE many (id bigint NOT NULL, v bigint NOT NULL) \
             WITH (shard_key = 'id', storage = 'columnstore')",
        )
        .await?;
        let total = ROUNDS * ROUND_ROWS;
        let start = Instant::now();
        let built = async {
            for round in 0..ROUNDS {
                let first = round * ROUND_ROWS + 1;
                let last = first + ROUND_ROWS - 1;
                exec(
                    &client,
                    &format!(
                        "INSERT INTO many SELECT value, 0 FROM generate_series({first}, {last}) AS value"
                    ),
                )
                .await?;
                wait_for_flush(&leaves, "many").await?;
            }
            let (segments, _, _) = segment_stats("many").await?;
            ensure!(segments > 2000, "{segments} segments");
            Ok(format!("{segments} segments in {}", secs(start.elapsed())))
        }
        .await;
        let ok = built.is_ok();
        self.report
            .detail("segments: build `many` one flush at a time", built);
        if !ok {
            return Ok(());
        }

        let r = async {
            let sql = "SELECT count(*), sum(id) FROM many";
            let (got, took, line) = self.timed(&client, sql, "many").await?;
            let want = vec![vec![
                total.to_string(),
                (total * (total + 1) / 2).to_string(),
            ]];
            ensure!(got == want, "{got:?}");
            Ok(format!(
                "{}; read {} segments, {} from the cache",
                secs(took),
                log_number(&line, "read")?,
                log_number(&line, "cached")?
            ))
        }
        .await;
        self.report.detail("segments: count and sum every row", r);

        let r = async {
            // Ids of one round went into one segment per partition, so a range inside a round
            // can match a handful of segments only.
            let first = ROUNDS / 2 * ROUND_ROWS + 1;
            let sql = format!(
                "SELECT count(*), sum(v) FROM many WHERE id BETWEEN {first} AND {}",
                first + 99
            );
            let (got, took, line) = self.timed(&client, &sql, "many").await?;
            ensure!(
                got == vec![vec!["100".to_owned(), "0".to_owned()]],
                "{got:?}"
            );
            let (segments, read) = (log_number(&line, "segments")?, log_number(&line, "read")?);
            ensure!(read <= 2 * PARTITIONS, "read {read} of {segments} segments");
            Ok(format!(
                "{}; read {read} of {segments} segments",
                secs(took)
            ))
        }
        .await;
        self.report
            .detail("segments: a range prunes all but a few", r);

        for (name, sql) in [
            (
                "DELETE a tenth of the rows",
                "DELETE FROM many WHERE id % 10 = 0",
            ),
            (
                "UPDATE another tenth",
                "UPDATE many SET v = 1 WHERE id % 10 = 1",
            ),
        ] {
            let r = async {
                let start = Instant::now();
                let n = affected(&client, sql).await?;
                ensure!(n == (total / 10) as u64, "{n} rows");
                Ok(secs(start.elapsed()))
            }
            .await;
            self.report.detail(&format!("segments: {name}"), r);
        }
        let r = async {
            flushed("many", STEP).await?;
            let got = first_row(&client, "SELECT count(*), sum(v) FROM many").await?;
            let want = vec![(total / 10 * 9).to_string(), (total / 10).to_string()];
            ensure!(got == want, "{got:?}");
            Ok(String::new())
        }
        .await;
        self.report
            .detail("segments: the rows after DELETE, UPDATE and a flush", r);

        let r = async {
            let bucket = bucket()?;
            let orphans = Path::from("segments/many/orphans");
            futures::stream::iter(0..ORPHANS)
                .map(|i| {
                    let bucket = &bucket;
                    let key = Path::from(format!("{orphans}/{i:04}.parquet"));
                    async move {
                        bucket
                            .put(&key, PutPayload::from_static(b"not a segment"))
                            .await
                    }
                })
                .buffer_unordered(32)
                .try_collect::<Vec<_>>()
                .await?;
            let objects = bucket.list(Some(&Path::from("segments"))).count().await;
            let start = Instant::now();
            wait_until(Duration::from_secs(60), "GC to remove the orphans", || {
                let (bucket, orphans) = (&bucket, &orphans);
                async move { Ok(bucket.list(Some(orphans)).count().await == 0) }
            })
            .await?;
            let present = segments_present().await?;
            Ok(format!(
                "{ORPHANS} orphans among {objects} files gone {} after their upload; {present}",
                secs(start.elapsed())
            ))
        }
        .await;
        self.report
            .detail("segments: GC removes orphans and nothing referenced", r);

        // Compaction merges the small segments, deletion vectors and all; reading every row then
        // reads a few files instead of thousands.
        self.restart_with(
            &FLUSH_ROWS.to_string(),
            GC_GRACE_MS,
            &[("STRATA_COMPACT_INTERVAL_MS", "1000")],
        )
        .await?;
        let client = connect(&aggregator()?).await?;
        let r = async {
            let start = Instant::now();
            wait_until(STEP, "compaction of many", || async {
                Ok(segment_stats("many").await?.0 <= 2 * PARTITIONS as i64)
            })
            .await?;
            let compacted = start.elapsed();
            let (segments, _, largest) = segment_stats("many").await?;
            let sql = "SELECT count(*), sum(v) FROM many";
            let (got, took, line) = self.timed(&client, sql, "many").await?;
            let want = vec![vec![(total / 10 * 9).to_string(), (total / 10).to_string()]];
            ensure!(got == want, "{got:?}");
            Ok(format!(
                "{segments} segments, the largest {largest} rows, after {}; reading every row \
                 {}, {} segment reads, {} from the cache",
                secs(compacted),
                secs(took),
                log_number(&line, "read")?,
                log_number(&line, "cached")?
            ))
        }
        .await;
        self.report
            .detail("segments: compaction merges thousands of small segments", r);

        // DROP retires the files of `many`, as compaction does the ones it replaces (D16): GC
        // deletes them once the 5 s grace has passed, in its bulk deletes, which must not warn.
        let client = connect(&aggregator()?).await?;
        let r = async {
            let start = Instant::now();
            exec(&client, "DROP TABLE many").await?;
            let took = start.elapsed();
            let dsns: Vec<String> = std::env::var("STRATA_LEAVES")?
                .split(',')
                .map(str::to_owned)
                .collect();
            absent(&dsns, "many").await?;
            let bucket = bucket()?;
            let prefix = Path::from("segments/many");
            wait_until(
                Duration::from_secs(60),
                "GC to delete the files of many",
                || {
                    let (bucket, prefix) = (&bucket, &prefix);
                    async move { Ok(bucket.list(Some(prefix)).count().await == 0) }
                },
            )
            .await?;
            let gone = start.elapsed();
            let log = std::fs::read_to_string(&self.log)?;
            if let Some(line) = log.lines().find(|l| l.contains(" WARN ")) {
                bail!("{line}");
            }
            Ok(format!(
                "DROP {}; every file gone {} after it began",
                secs(took),
                secs(gone)
            ))
        }
        .await;
        self.report
            .detail("segments: GC deletes every file of a dropped table", r);
        Ok(())
    }
}

/// Reads the result of `sql` row by row, as a client that keeps up would, calling `each` on every
/// row; returns how many rows there were.
async fn stream(
    client: &Client,
    sql: &str,
    mut each: impl FnMut(&SimpleQueryRow) -> Result<()>,
) -> Result<i64> {
    let messages = client
        .simple_query_raw(sql)
        .await
        .with_context(|| sql.to_owned())?;
    pin_mut!(messages);
    let mut n = 0;
    while let Some(message) = messages.try_next().await.with_context(|| sql.to_owned())? {
        if let SimpleQueryMessage::Row(row) = message {
            each(&row)?;
            n += 1;
        }
    }
    Ok(n)
}

/// (segments, rows in them, rows in the largest) of `table`, read on the leaves.
/// The files under `dir`, at any depth: DataFusion keeps its temp directory while the aggregator
/// runs, and removes each spill file when the operator that wrote it ends.
fn files_under(dir: &std::path::Path) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            files.extend(files_under(&path)?);
        } else {
            files.push(path);
        }
    }
    Ok(files)
}

async fn segment_stats(table: &str) -> Result<(i64, i64, i64)> {
    let mut total = (0, 0, 0);
    for leaf in connect_leaves().await? {
        let sql = format!(
            "SELECT count(*), coalesce(sum(row_count), 0), coalesce(max(row_count), 0) \
             FROM strata.segments WHERE table_name = '{table}'"
        );
        let row = first_row(&leaf, &sql).await?;
        total.0 += parse::<i64>(&row[0])?;
        total.1 += parse::<i64>(&row[1])?;
        total.2 = total.2.max(parse::<i64>(&row[2])?);
    }
    Ok(total)
}
