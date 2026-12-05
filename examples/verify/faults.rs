//! T5: node faults. Each case stops, crashes or cuts off one node while an aggregator serves, and
//! checks that statements needing the node fail with an error within a bound instead of hanging or
//! returning part of a result, that statements not needing it still succeed, that no write is left
//! half-applied, and that the cluster serves again once the node is back, without an aggregator
//! restart. The faults are real: Postgres and the S3 server are stopped on their nodes and the
//! network is cut by iptables where the aggregator runs, so the suite runs on the orb and tart
//! clusters only. It starts, and kills, its own aggregators.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail, ensure};
use futures::{TryStreamExt, pin_mut};
use tokio_postgres::SimpleQueryMessage;

use crate::common::*;
use crate::l5a::in_doubt;

/// A statement that needs a failed node must fail within this, and one that does not must
/// succeed within it.
const BOUND: Duration = Duration::from_secs(30);
/// A statement still running after this is reported as hung rather than waited for.
const HANG: Duration = Duration::from_secs(150);
/// Rows of `big`, the table a scan is cut off in the middle of, and the bytes of each. They are
/// all in one partition of the second leaf: 400 MB, far more than the socket buffers and batches
/// between the leaf and the client hold (on tart a socket takes up to 32 MB), so the leaf is still
/// sending when it crashes. At 40 MB over four partitions it had sent everything.
const BIG: i64 = 200_000;
const PAD: usize = 2000;
/// Rows of each INSERT an aggregator is killed during.
const KILL_ROWS: i64 = 50_000;
/// Rows of the INSERT a leaf stops reading: about 30 MB, far more than the socket buffers between
/// the aggregator and the leaf hold.
const STALL_ROWS: i64 = 30_000;

/// iptables chain where the aggregator runs, for packets out and in, that network faults add DROP
/// rules to; scripts/lib.sh flushes it when it resets the cluster, in case a run stopped midway.
const CHAIN: &str = "STRATA_FAULT";
const FIREWALLS: [&str; 2] = ["iptables", "ip6tables"];
pub(crate) const S3: &str = "strata-s3";

pub async fn checks(bin: &str, out: &str) -> Result<()> {
    ensure!(
        nodes(),
        "T5 injects faults into the nodes of the orb or tart cluster: run it with \
         scripts/orb/test.sh faults or scripts/tart/test.sh faults"
    );
    install_chain().await?;
    let leaves: Vec<String> = std::env::var("STRATA_LEAVES")?
        .split(',')
        .map(str::to_owned)
        .collect();
    let mut suite = Suite {
        bin: bin.to_owned(),
        out: PathBuf::from(out),
        agg: None,
        starts: 0,
        down: machine(&leaves[1])?,
        meta: machine(&meta()?)?,
        leaves,
        near: 0,
        far: 0,
        acct: (0, 0),
        col: (0, 0),
        report: Report::default(),
    };
    suite.start().await?;
    suite.setup().await?;
    suite.leaf_stopped().await?;
    suite.leaf_crash_mid_stream().await?;
    suite.leaf_lost_before_prepare().await?;
    suite.leaf_lost_after_decision().await?;
    suite.meta_stopped().await?;
    suite.s3_stopped().await?;
    suite.leaf_cut().await?;
    suite.meta_cut().await?;
    suite.s3_cut().await?;
    suite.leaf_stops_reading().await?;
    suite.aggregator_killed().await?;
    let r = no_panics(&suite.out);
    suite.check("no aggregator panicked", r);
    heal().await?;
    suite.report.finish()
}

struct Suite {
    bin: String,
    out: PathBuf,
    agg: Option<Aggregator>,
    starts: usize,
    leaves: Vec<String>,
    /// The machine of the second leaf, which the leaf faults hit; the first stays up.
    down: String,
    meta: String,
    /// An id stored on the first leaf (partition 0), for statements that need no other node.
    near: i64,
    /// An id stored on the second leaf (partition 1).
    far: i64,
    /// (count, sum) the suite expects in acct (of balance) and col (of v).
    acct: (i64, i64),
    col: (i64, i64),
    report: Report,
}

impl Suite {
    fn check(&mut self, name: &str, result: Result<String>) {
        self.report.detail(name, result);
    }

    async fn start(&mut self) -> Result<()> {
        self.starts += 1;
        let log = self.out.join(format!("{:02}-aggregator.log", self.starts));
        self.agg = Some(Aggregator::start(&self.bin, log, &[]).await?);
        Ok(())
    }

    /// SIGKILL, then a new aggregator, which resolves what the killed one left in doubt.
    async fn crash_restart(&mut self) -> Result<()> {
        if let Some(agg) = self.agg.take() {
            agg.kill()?;
        }
        self.start().await
    }

    fn log(&self) -> Result<String> {
        self.agg.as_ref().context("no aggregator")?.log()
    }

    async fn setup(&mut self) -> Result<()> {
        let agg = connect(&aggregator()?).await?;
        for sql in [
            "CREATE TABLE acct (id bigint PRIMARY KEY, balance bigint NOT NULL) \
             WITH (shard_key = 'id')",
            "INSERT INTO acct SELECT value, 100 FROM generate_series(1, 10000) AS value",
            "CREATE TABLE col (id bigint NOT NULL, v bigint NOT NULL) \
             WITH (shard_key = 'id', storage = 'columnstore')",
            "INSERT INTO col SELECT value AS id, value AS v FROM generate_series(1, 10000) AS value",
        ] {
            exec(&agg, sql).await?;
        }
        flushed("col", BOUND).await?;
        self.acct = (10_000, 1_000_000);
        self.col = (10_000, series_sum(1, 10_000));
        // Partition p is on leaf p % leaves until a rebalance moves it.
        let near = connect(&self.leaves[0]).await?;
        self.near = parse(&scalar(&near, "SELECT min(id) FROM p0.acct").await?)?;
        let far = connect(&self.leaves[1]).await?;
        self.far = parse(&scalar(&far, "SELECT min(id) FROM p1.acct").await?)?;
        exec(
            &agg,
            "CREATE TABLE big (g bigint NOT NULL, id bigint NOT NULL, pad text NOT NULL) \
             WITH (shard_key = 'g')",
        )
        .await?;
        exec(
            &agg,
            &format!(
                "INSERT INTO big SELECT {}, value, repeat('x', {PAD}) \
                 FROM generate_series(1, {BIG}) AS value",
                self.far
            ),
        )
        .await?;
        let r = self.healthy().await;
        self.check("setup: tables loaded, col flushed into segments", r);
        Ok(())
    }

    /// The second leaf's Postgres stops, as on a host shutdown: open connections get a FATAL,
    /// new ones are refused.
    async fn leaf_stopped(&mut self) -> Result<()> {
        pg_stop(&self.down, "fast").await?;
        let down = host(&self.down);
        let near = self.near;
        self.check(
            "leaf stopped: rowstore scan fails",
            fails("SELECT count(*) FROM acct", &down).await,
        );
        self.check(
            "leaf stopped: columnstore scan fails",
            fails("SELECT sum(v) FROM col", &down).await,
        );
        self.check(
            "leaf stopped: point query on the other leaf succeeds",
            returns(
                &format!("SELECT balance FROM acct WHERE id = {near}"),
                "100",
            )
            .await,
        );
        self.check(
            "leaf stopped: single-leaf UPDATE succeeds",
            returns(
                &format!("UPDATE acct SET balance = balance WHERE id = {near}"),
                "1",
            )
            .await,
        );
        self.check(
            "leaf stopped: multi-leaf INSERT fails",
            fails(
                "INSERT INTO acct SELECT value, 1 FROM generate_series(20001, 20100) AS value",
                &down,
            )
            .await,
        );
        let r = self.near_leftovers("acct", 20_000).await;
        self.check("leaf stopped: the INSERT left nothing on the other leaf", r);
        self.check(
            "leaf stopped: CREATE TABLE fails",
            fails(
                "CREATE TABLE gone (id bigint PRIMARY KEY) WITH (shard_key = 'id')",
                &down,
            )
            .await,
        );
        let r = absent(&self.leaves[..1], "gone").await;
        self.check(
            "leaf stopped: CREATE TABLE left nothing in meta or the other leaf",
            r,
        );
        self.check(
            "leaf stopped: the connection that got the error still works",
            usable_after_error("SELECT count(*) FROM acct").await,
        );

        pg_start(&self.down).await?;
        let want = self.acct.0.to_string();
        self.check(
            "leaf back: rowstore scan succeeds",
            returns("SELECT count(*) FROM acct", &want).await,
        );
        let r = absent(&self.leaves, "gone").await;
        self.check("leaf back: no leaf has the refused table", r);
        let r = self.healthy().await;
        self.check("leaf back: consistent", r);
        Ok(())
    }

    /// The second leaf crashes while a scan is streaming from it: the client must get an error,
    /// not a result that just ends early.
    async fn leaf_crash_mid_stream(&mut self) -> Result<()> {
        let client = connect(&aggregator()?).await?;
        let stream = client
            .simple_query_raw("SELECT g, id, pad FROM big")
            .await?;
        pin_mut!(stream);
        let mut rows = 0;
        while rows < 1000 {
            match stream.try_next().await? {
                Some(SimpleQueryMessage::Row(_)) => rows += 1,
                Some(_) => {}
                None => bail!("big ended after {rows} rows"),
            }
        }
        // Back-pressure holds the rest: the leaf must still be sending when it crashes.
        let leaf = connect(&self.leaves[1]).await?;
        let sending: i64 = parse(
            &scalar(
                &leaf,
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE pid <> pg_backend_pid() AND state = 'active' AND query LIKE '%\"big\"%'",
            )
            .await?,
        )?;
        drop(leaf);
        pg_stop(&self.down, "immediate").await?;
        let start = Instant::now();
        let rest = tokio::time::timeout(HANG, async {
            while let Some(m) = stream.try_next().await? {
                if let SimpleQueryMessage::Row(_) = m {
                    rows += 1;
                }
            }
            Ok::<_, tokio_postgres::Error>(())
        })
        .await;
        let elapsed = start.elapsed();
        let r = match rest {
            _ if sending == 0 => Err(anyhow!("the leaf was not sending when it crashed")),
            Err(_) => Err(anyhow!("no answer after {}", secs(elapsed))),
            Ok(Ok(())) => Err(anyhow!(
                "the result ended normally after {rows} of {BIG} rows"
            )),
            Ok(Err(e)) if !message(&e).contains(&host(&self.down)) => {
                Err(anyhow!("the error does not name the leaf: {}", message(&e)))
            }
            Ok(Err(e)) if elapsed <= BOUND => Ok(format!(
                "{} after {rows} rows: {}",
                secs(elapsed),
                message(&e)
            )),
            Ok(Err(e)) => Err(anyhow!(
                "failed only after {}: {}",
                secs(elapsed),
                message(&e)
            )),
        };
        self.check("leaf crash mid-scan: the scan fails", r);
        let r = scalar(&client, "SELECT 1").await.map(|_| String::new());
        self.check("leaf crash mid-scan: the connection still works", r);

        pg_start(&self.down).await?;
        self.check(
            "leaf back after crash: full scan succeeds",
            returns("SELECT count(*) FROM big", &BIG.to_string()).await,
        );
        let r = self.healthy().await;
        self.check("leaf back after crash: consistent", r);
        Ok(())
    }

    /// The second leaf goes away inside a transaction block, so COMMIT cannot prepare it.
    async fn leaf_lost_before_prepare(&mut self) -> Result<()> {
        let client = connect(&aggregator()?).await?;
        exec(&client, "BEGIN").await?;
        exec(
            &client,
            "INSERT INTO acct SELECT value, 1 FROM generate_series(30001, 30100) AS value",
        )
        .await?;
        pg_stop(&self.down, "fast").await?;
        let start = Instant::now();
        let commit = tokio::time::timeout(HANG, client.simple_query("COMMIT")).await;
        let elapsed = start.elapsed();
        let r = match commit {
            Err(_) => Err(anyhow!("no answer after {}", secs(elapsed))),
            Ok(Ok(_)) => Err(anyhow!("COMMIT succeeded without one of its leaves")),
            Ok(Err(e)) if !message(&e).contains(&host(&self.down)) => {
                Err(anyhow!("the error does not name the leaf: {}", message(&e)))
            }
            Ok(Err(e)) if elapsed <= BOUND => Ok(format!("{}: {}", secs(elapsed), message(&e))),
            Ok(Err(e)) => Err(anyhow!(
                "failed only after {}: {}",
                secs(elapsed),
                message(&e)
            )),
        };
        self.check("leaf lost before PREPARE: COMMIT fails", r);
        let r = self.near_leftovers("acct", 30_000).await;
        self.check(
            "leaf lost before PREPARE: the other leaf rolled back, nothing prepared",
            r,
        );
        pg_start(&self.down).await?;
        let r = self.healthy().await;
        self.check(
            "leaf lost before PREPARE: consistent once the leaf is back",
            r,
        );
        Ok(())
    }

    /// The second leaf goes away after every participant prepared and the decision is recorded,
    /// before its COMMIT PREPARED. A lock on strata_decisions holds the coordinator at the
    /// decision while the leaf is stopped.
    async fn leaf_lost_after_decision(&mut self) -> Result<()> {
        let lock = connect(&meta()?).await?;
        exec(&lock, "BEGIN").await?;
        exec(
            &lock,
            "LOCK TABLE strata_decisions IN ACCESS EXCLUSIVE MODE",
        )
        .await?;
        let client = connect(&aggregator()?).await?;
        let insert = tokio::spawn(async move {
            client
                .simple_query(
                    "INSERT INTO acct SELECT value, 1 FROM generate_series(40001, 40100) AS value",
                )
                .await
                .map(drop)
        });
        let leaves = connect_leaves().await?;
        wait_until(Duration::from_secs(20), "every leaf to prepare", || {
            let leaves = &leaves;
            async move {
                for leaf in leaves {
                    if prepared(leaf).await? != 1 {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
        })
        .await?;
        drop(leaves);
        pg_stop(&self.down, "fast").await?;
        exec(&lock, "COMMIT").await?;
        let r = match tokio::time::timeout(HANG, insert).await {
            Err(_) => Err(anyhow!("no answer after {HANG:?}")),
            Ok(Err(e)) => Err(e.into()),
            Ok(Ok(Err(e))) => Err(anyhow!("failed: {}", message(&e))),
            Ok(Ok(Ok(()))) => Ok(String::new()),
        };
        self.check(
            "leaf lost after the decision: the INSERT reports success",
            r,
        );
        self.acct = (self.acct.0 + 100, self.acct.1 + 100);

        pg_start(&self.down).await?;
        // The decision is the commit point: once the leaf is back the transaction must commit
        // there too, without waiting for an aggregator restart.
        let r = resolved().await;
        let unresolved = r.is_err();
        self.check(
            "leaf lost after the decision: committed on the leaf once it is back",
            r,
        );
        if unresolved {
            self.crash_restart().await?;
        }
        let r = self.healthy().await;
        self.check("leaf lost after the decision: consistent", r);
        Ok(())
    }

    async fn meta_stopped(&mut self) -> Result<()> {
        let warned = self.log()?.matches("flush cycle failed").count();
        let stopped = Instant::now();
        pg_stop(&self.meta, "fast").await?;
        let meta = host(&self.meta);
        let near = self.near;
        // Snapshots on several leaves are taken under the fence on meta (D25).
        self.check(
            "meta stopped: a scan across leaves fails, naming meta",
            fails("SELECT count(*) FROM acct", &meta).await,
        );
        self.check(
            "meta stopped: a single-partition read succeeds",
            returns(&format!("SELECT count(*) FROM acct WHERE id = {near}"), "1").await,
        );
        self.check(
            "meta stopped: single-leaf UPDATE succeeds",
            returns(
                &format!("UPDATE acct SET balance = balance WHERE id = {near}"),
                "1",
            )
            .await,
        );
        self.check(
            "meta stopped: multi-leaf INSERT fails",
            fails(
                "INSERT INTO acct SELECT value, 1 FROM generate_series(50001, 50100) AS value",
                &meta,
            )
            .await,
        );
        let r = self.nothing_prepared().await;
        self.check("meta stopped: the failed INSERT left nothing prepared", r);
        self.check(
            "meta stopped: CREATE TABLE fails",
            fails(
                "CREATE TABLE gone (id bigint PRIMARY KEY) WITH (shard_key = 'id')",
                &meta,
            )
            .await,
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        // A cycle every 100 ms: once when the outage starts, then once a minute.
        let most = 1 + stopped.elapsed().as_secs() as usize / 60;
        let r = self.log().and_then(|log| {
            let n = log.matches("flush cycle failed").count() - warned;
            ensure!(
                (1..=most).contains(&n),
                "`flush cycle failed` {n} times in {}",
                secs(stopped.elapsed())
            );
            Ok(format!("{n} warning in {}", secs(stopped.elapsed())))
        });
        self.check("meta stopped: the flusher reports the outage, once", r);

        pg_start(&self.meta).await?;
        self.check(
            "meta back: CREATE TABLE succeeds",
            returns(
                "CREATE TABLE back (id bigint PRIMARY KEY) WITH (shard_key = 'id')",
                "0",
            )
            .await,
        );
        self.check(
            "meta back: DROP TABLE succeeds",
            returns("DROP TABLE back", "0").await,
        );
        self.check(
            "meta back: INSERT into col succeeds",
            returns(
                "INSERT INTO col SELECT value AS id, value AS v FROM generate_series(10001, 18000) AS value",
                "8000",
            )
            .await,
        );
        self.col = (self.col.0 + 8000, self.col.1 + series_sum(10_001, 18_000));
        let r = flushed("col", BOUND).await.and_then(|flushed| {
            ensure!(
                self.log()?.contains("flush cycles succeed again"),
                "no `flush cycles succeed again` in the log"
            );
            Ok(flushed)
        });
        self.check("meta back: the flusher flushes again and says so", r);
        let r = self.in_doubt_settled("acct", 50_001, 50_100).await;
        self.check(
            "meta back: the INSERT that failed at its decision is resolved",
            r,
        );
        Ok(())
    }

    /// The S3 server stops. Segments the aggregator has cached are read without it (D24); the
    /// rest is checked with a new aggregator, whose cache starts empty.
    async fn s3_stopped(&mut self) -> Result<()> {
        on(S3, &["systemctl", "stop", &s3_unit()]).await?;
        let sum = self.col.1.to_string();
        self.check(
            "S3 stopped: a scan of segments the aggregator cached succeeds",
            returns("SELECT sum(v) FROM col", &sum).await,
        );
        on(S3, &["systemctl", "start", &s3_unit()]).await?;
        self.crash_restart().await?;
        on(S3, &["systemctl", "stop", &s3_unit()]).await?;
        let s3 = "download segments/".to_owned();
        let acct = self.acct;
        self.check(
            "S3 stopped: a scan that reads segments fails",
            fails("SELECT sum(v) FROM col", &s3).await,
        );
        self.check(
            "S3 stopped: rowstore scan succeeds",
            returns("SELECT count(*) FROM acct", &acct.0.to_string()).await,
        );
        self.check(
            "S3 stopped: INSERT into col succeeds",
            returns(
                "INSERT INTO col SELECT value AS id, value AS v FROM generate_series(20001, 28000) AS value",
                "8000",
            )
            .await,
        );
        self.col = (self.col.0 + 8000, self.col.1 + series_sum(20_001, 28_000));
        tokio::time::sleep(Duration::from_secs(2)).await;
        let r = hot_rows("col").await.and_then(|n| {
            ensure!(n == 8000, "{n} hot rows, want 8000");
            Ok(String::new())
        });
        self.check("S3 stopped: unflushable rows stay hot", r);

        on(S3, &["systemctl", "start", &s3_unit()]).await?;
        let start = Instant::now();
        let r = flushed("col", Duration::from_secs(120)).await;
        self.check("S3 back: the hot rows are flushed", r);
        let r = self.healthy().await;
        self.check(
            &format!(
                "S3 back: consistent ({} after the restart)",
                secs(start.elapsed())
            ),
            r,
        );
        Ok(())
    }

    /// Packets from strata-agg to the second leaf are dropped: nothing answers and nothing is
    /// refused, as when a host or a link is gone.
    async fn leaf_cut(&mut self) -> Result<()> {
        cut(&self.down).await?;
        let down = host(&self.down);
        let near = self.near;
        self.check(
            "leaf cut off: rowstore scan fails",
            fails("SELECT count(*) FROM acct", &down).await,
        );
        self.check(
            "leaf cut off: point query on the other leaf succeeds",
            returns(
                &format!("SELECT balance FROM acct WHERE id = {near}"),
                "100",
            )
            .await,
        );
        self.check(
            "leaf cut off: multi-leaf INSERT fails",
            fails(
                "INSERT INTO acct SELECT value, 1 FROM generate_series(60001, 60100) AS value",
                &down,
            )
            .await,
        );
        heal().await?;
        let want = self.acct.0.to_string();
        self.check(
            "leaf reachable again: rowstore scan succeeds",
            returns("SELECT count(*) FROM acct", &want).await,
        );
        let r = self.in_doubt_settled("acct", 60_001, 60_100).await;
        self.check("leaf reachable again: the failed INSERT is resolved", r);
        Ok(())
    }

    async fn meta_cut(&mut self) -> Result<()> {
        cut(&self.meta).await?;
        let meta = host(&self.meta);
        let near = self.near;
        // As with meta stopped: snapshots on several leaves are taken under the fence (D25).
        self.check(
            "meta cut off: a scan across leaves fails, naming meta",
            fails("SELECT count(*) FROM acct", &meta).await,
        );
        self.check(
            "meta cut off: a single-partition read succeeds",
            returns(&format!("SELECT count(*) FROM acct WHERE id = {near}"), "1").await,
        );
        self.check(
            "meta cut off: multi-leaf INSERT fails",
            fails(
                "INSERT INTO acct SELECT value, 1 FROM generate_series(70001, 70100) AS value",
                &meta,
            )
            .await,
        );
        let r = self.nothing_prepared().await;
        self.check("meta cut off: the failed INSERT left nothing prepared", r);
        self.check(
            "meta cut off: CREATE TABLE fails",
            fails(
                "CREATE TABLE gone (id bigint PRIMARY KEY) WITH (shard_key = 'id')",
                &meta,
            )
            .await,
        );
        heal().await?;
        self.check(
            "meta reachable again: CREATE TABLE succeeds",
            returns(
                "CREATE TABLE back (id bigint PRIMARY KEY) WITH (shard_key = 'id')",
                "0",
            )
            .await,
        );
        self.check(
            "meta reachable again: DROP TABLE succeeds",
            returns("DROP TABLE back", "0").await,
        );
        let r = self.in_doubt_settled("acct", 70_001, 70_100).await;
        self.check("meta reachable again: the failed INSERT is resolved", r);
        Ok(())
    }

    /// Packets to the S3 server are dropped: a download waits out its connect timeout instead of
    /// being refused, and object_store retries it. A scan that needs a segment must still fail
    /// within BOUND. A new aggregator, so that no segment is cached.
    async fn s3_cut(&mut self) -> Result<()> {
        self.crash_restart().await?;
        cut(S3).await?;
        let acct = self.acct;
        self.check(
            "S3 cut off: a scan that reads segments fails",
            fails("SELECT sum(v) FROM col", "download segments/").await,
        );
        self.check(
            "S3 cut off: rowstore scan succeeds",
            returns("SELECT count(*) FROM acct", &acct.0.to_string()).await,
        );
        heal().await?;
        let sum = self.col.1.to_string();
        self.check(
            "S3 reachable again: the scan succeeds",
            returns("SELECT sum(v) FROM col", &sum).await,
        );
        let r = self.healthy().await;
        self.check("S3 reachable again: consistent", r);
        Ok(())
    }

    /// A leaf stops reading what the aggregator sends: its backend waits for a row lock while a
    /// large INSERT streams to it, and the aggregator's socket meets a closed window, which the
    /// leaf's kernel keeps announcing. tcp_user_timeout (cluster.rs) cannot tell that from a hung
    /// leaf: the INSERT fails within BOUND instead of waiting for the lock as it would on Postgres
    /// (design.md, known limits). The leaf must then let go of it once the lock is released.
    async fn leaf_stops_reading(&mut self) -> Result<()> {
        let holder = connect(&aggregator()?).await?;
        exec(
            &holder,
            "CREATE TABLE stall (g bigint NOT NULL, id bigint NOT NULL, pad text NOT NULL, \
             PRIMARY KEY (g, id)) WITH (shard_key = 'g')",
        )
        .await?;
        exec(&holder, "BEGIN").await?;
        exec(&holder, "INSERT INTO stall VALUES (1, 1, 'held')").await?;
        // One partition: its first row waits for the holder's.
        let insert = format!(
            "INSERT INTO stall SELECT 1, value, repeat('x', 1000) \
             FROM generate_series(1, {STALL_ROWS}) AS value"
        );
        self.check(
            "leaf stops reading: a large INSERT waiting for a row lock fails",
            fails(&insert, "leaf strata-leaf").await,
        );
        exec(&holder, "COMMIT").await?;
        let r = async {
            let leaves = connect_leaves().await?;
            wait_until(BOUND, "the leaves to end the failed INSERT", || {
                let leaves = &leaves;
                async move {
                    for leaf in leaves {
                        let copying = scalar(
                            leaf,
                            "SELECT count(*) FROM pg_stat_activity \
                             WHERE state <> 'idle' AND query LIKE 'COPY %stall%'",
                        )
                        .await?;
                        if copying != "0" {
                            return Ok(false);
                        }
                    }
                    Ok(true)
                }
            })
            .await?;
            let rows = scalar(&holder, "SELECT count(*) FROM stall").await?;
            ensure!(rows == "1", "stall has {rows} rows, want the holder's 1");
            self.healthy().await
        }
        .await;
        self.check(
            "leaf stops reading: once the lock is released, the leaf lets go of the INSERT",
            r,
        );
        self.check(
            "leaf stops reading: DROP TABLE succeeds",
            returns("DROP TABLE stall", "0").await,
        );
        Ok(())
    }

    /// SIGKILL during a multi-leaf INSERT, a flush, and an UPDATE that rewrites segment rows, at
    /// fractions of how long each takes when left alone, so kills land before, at and after the
    /// commit point: after a restart each is applied completely or not at all.
    async fn aggregator_killed(&mut self) -> Result<()> {
        let insert = |low: i64| {
            format!(
                "INSERT INTO acct SELECT value, 1 FROM generate_series({low}, {}) AS value",
                low + KILL_ROWS - 1
            )
        };
        let start = Instant::now();
        exec(&connect(&aggregator()?).await?, &insert(100_001)).await?;
        let took = start.elapsed();
        self.acct = (self.acct.0 + KILL_ROWS, self.acct.1 + KILL_ROWS);
        for (i, fraction) in [0.1, 0.3, 0.5, 0.7, 0.9].into_iter().enumerate() {
            let low = 200_001 + i as i64 * 100_000;
            let delay = took.mul_f64(fraction);
            let finished = self.kill_during(&insert(low), delay).await?;
            let name = format!(
                "kill -9 at {:.0}% of a multi-leaf INSERT ({} of {})",
                fraction * 100.0,
                ms(delay),
                ms(took)
            );
            let r = self
                .applied_or_not("acct", low, low + KILL_ROWS - 1, finished)
                .await;
            self.check(&name, r);
        }

        // Each partition is flushed in a leaf transaction of its own, one after another.
        let took = self.flush_batch(1_000_001).await?;
        for (i, fraction) in [0.2, 0.5, 0.8].into_iter().enumerate() {
            flushed("col", BOUND).await?;
            let before = self.log()?.matches(" flush table=col ").count();
            let low = 1_100_001 + i as i64 * 100_000;
            self.insert_col(low, low + 79_999).await?;
            let delay = took.mul_f64(fraction);
            tokio::time::sleep(delay).await;
            let flushes = self.log()?.matches(" flush table=col ").count() - before;
            self.crash_restart().await?;
            let name = format!(
                "kill -9 at {:.0}% of flushing 80000 rows ({flushes} of {PARTITIONS} partitions \
                 flushed)",
                fraction * 100.0
            );
            let r = match self.healthy().await {
                Ok(_) => segments_present().await,
                Err(e) => Err(e),
            };
            self.check(&name, r);
        }

        let start = Instant::now();
        exec(&connect(&aggregator()?).await?, "UPDATE col SET v = v + 1").await?;
        let took = start.elapsed();
        self.col.1 += self.col.0;
        for fraction in [0.2, 0.5, 0.8] {
            let before = self.col;
            let delay = took.mul_f64(fraction);
            let finished = self.kill_during("UPDATE col SET v = v + 1", delay).await?;
            let r = async {
                let row = first_row(
                    &connect(&aggregator()?).await?,
                    "SELECT count(*), sum(v) FROM col",
                )
                .await?;
                let got: (i64, i64) = (parse(&row[0])?, parse(&row[1])?);
                let applied = (before.0, before.1 + before.0);
                ensure!(
                    got == before || got == applied,
                    "col is {got:?}: neither {before:?} (not applied) nor {applied:?} (applied)"
                );
                ensure!(
                    !finished || got == applied,
                    "the UPDATE reported success but is not applied"
                );
                self.col = got;
                Ok(if got == applied {
                    "applied"
                } else {
                    "not applied"
                }
                .to_owned())
            }
            .await;
            let r = match r {
                Ok(outcome) => self.healthy().await.map(|_| outcome),
                Err(e) => Err(e),
            };
            let name = format!(
                "kill -9 at {:.0}% of an UPDATE of segment rows ({} of {})",
                fraction * 100.0,
                ms(delay),
                ms(took)
            );
            self.check(&name, r);
        }
        Ok(())
    }

    async fn insert_col(&mut self, low: i64, high: i64) -> Result<()> {
        exec(
            &connect(&aggregator()?).await?,
            &format!(
                "INSERT INTO col SELECT value AS id, value AS v FROM generate_series({low}, {high}) AS value"
            ),
        )
        .await?;
        self.col = (
            self.col.0 + high - low + 1,
            self.col.1 + series_sum(low, high),
        );
        Ok(())
    }

    /// Inserts 80000 rows into col and returns how long the flusher takes to move them all.
    async fn flush_batch(&mut self, low: i64) -> Result<Duration> {
        flushed("col", BOUND).await?;
        self.insert_col(low, low + 79_999).await?;
        let start = Instant::now();
        while hot_rows("col").await? > 0 {
            ensure!(
                start.elapsed() < BOUND,
                "80000 rows not flushed after {BOUND:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok(start.elapsed())
    }

    /// Starts `sql`, kills the aggregator after `delay` and starts a new one. True when the
    /// statement had already succeeded.
    async fn kill_during(&mut self, sql: &str, delay: Duration) -> Result<bool> {
        let client = connect(&aggregator()?).await?;
        let sql = sql.to_owned();
        let statement = tokio::spawn(async move { client.simple_query(&sql).await.is_ok() });
        tokio::time::sleep(delay).await;
        self.crash_restart().await?;
        Ok(statement.await?)
    }

    /// Rows `low..=high` of `table` are all there or all absent, nothing is in doubt, and the
    /// rest of the tables is as expected.
    async fn applied_or_not(
        &mut self,
        table: &str,
        low: i64,
        high: i64,
        finished: bool,
    ) -> Result<String> {
        let agg = connect(&aggregator()?).await?;
        let n: i64 = parse(
            &scalar(
                &agg,
                &format!("SELECT count(*) FROM {table} WHERE id BETWEEN {low} AND {high}"),
            )
            .await?,
        )?;
        let rows = high - low + 1;
        ensure!(n == 0 || n == rows, "{n} of {rows} rows are there");
        ensure!(
            !finished || n == rows,
            "the statement reported success but its rows are not there"
        );
        if n == rows {
            self.acct = (self.acct.0 + rows, self.acct.1 + rows);
        }
        self.healthy().await?;
        Ok(if n == rows { "applied" } else { "not applied" }.to_owned())
    }

    /// The statement that failed in doubt is resolved within BOUND, all or nothing; when it is
    /// not, an aggregator restart resolves it, so the next case starts clean.
    async fn in_doubt_settled(&mut self, table: &str, low: i64, high: i64) -> Result<String> {
        let resolved = resolved().await;
        if resolved.is_err() {
            self.crash_restart().await?;
        }
        let outcome = self.applied_or_not(table, low, high, false).await;
        match (resolved, outcome) {
            (Ok(time), Ok(outcome)) => Ok(format!("{outcome} after {time}")),
            (Err(e), _) | (_, Err(e)) => Err(e),
        }
    }

    /// The tables hold what the suite expects, every id once, and nothing is in doubt.
    async fn healthy(&self) -> Result<String> {
        let agg = connect(&aggregator()?).await?;
        for (table, column, want) in [("acct", "balance", self.acct), ("col", "v", self.col)] {
            let row = first_row(
                &agg,
                &format!("SELECT count(*), sum({column}), count(DISTINCT id) FROM {table}"),
            )
            .await?;
            let got: (i64, i64) = (parse(&row[0])?, parse(&row[1])?);
            ensure!(
                got == want,
                "{table}: (count, sum) is {got:?}, want {want:?}"
            );
            ensure!(
                row[2] == row[0],
                "{table}: {} rows but {} ids",
                row[0],
                row[2]
            );
        }
        let (prepared, decided) = in_doubt().await?;
        ensure!(
            prepared == 0 && decided == 0,
            "{prepared} prepared transactions and {decided} decisions remain"
        );
        Ok(String::new())
    }

    /// No leaf holds a prepared transaction while meta is out: a commit that could not record its
    /// decision rolled back at once instead of keeping its rows locked until meta returned.
    async fn nothing_prepared(&self) -> Result<String> {
        let mut held = 0;
        for dsn in &self.leaves {
            held += prepared(&connect(dsn).await?).await?;
        }
        ensure!(held == 0, "{held} prepared transactions on the leaves");
        Ok(String::new())
    }

    /// No rows with ids above `above` in `table`, and nothing prepared, on the first leaf.
    async fn near_leftovers(&self, table: &str, above: i64) -> Result<String> {
        let leaf = connect(&self.leaves[0]).await?;
        let mut rows = 0;
        for p in (0..PARTITIONS).filter(|p| p % self.leaves.len() == 0) {
            let sql = format!("SELECT count(*) FROM p{p}.{table} WHERE id > {above}");
            rows += parse::<i64>(&scalar(&leaf, &sql).await?)?;
        }
        let prepared = prepared(&leaf).await?;
        ensure!(
            rows == 0 && prepared == 0,
            "the other leaf holds {rows} new rows and {prepared} prepared transactions"
        );
        Ok(String::new())
    }
}

enum Outcome {
    Done(Vec<SimpleQueryMessage>),
    Failed(String),
    Hung,
}

/// Runs `sql` on a new connection, so a statement stuck on a dead node cannot queue the next
/// one behind it.
async fn run(sql: &str) -> Result<(Duration, Outcome)> {
    let client = connect(&aggregator()?).await?;
    let start = Instant::now();
    let outcome = match tokio::time::timeout(HANG, client.simple_query(sql)).await {
        Ok(Ok(messages)) => Outcome::Done(messages),
        Ok(Err(e)) => Outcome::Failed(message(&e)),
        Err(_) => Outcome::Hung,
    };
    Ok((start.elapsed(), outcome))
}

/// `sql` fails within BOUND with a message that names what failed (`says`); the detail is the
/// time and the message.
async fn fails(sql: &str, says: &str) -> Result<String> {
    let (elapsed, outcome) = run(sql).await?;
    match outcome {
        Outcome::Failed(message) => {
            ensure!(
                elapsed <= BOUND,
                "failed only after {}: {message}",
                secs(elapsed)
            );
            ensure!(
                message.contains(says),
                "the error does not name {says}: {message}"
            );
            Ok(format!("{}: {message}", secs(elapsed)))
        }
        Outcome::Done(_) => bail!("succeeded after {}", secs(elapsed)),
        Outcome::Hung => bail!("no answer after {}", secs(elapsed)),
    }
}

/// `sql` succeeds within BOUND with `want` as its first value, or as its row count when it
/// returns no rows.
async fn returns(sql: &str, want: &str) -> Result<String> {
    let (elapsed, outcome) = run(sql).await?;
    let messages = match outcome {
        Outcome::Done(messages) => messages,
        Outcome::Failed(message) => bail!("failed after {}: {message}", secs(elapsed)),
        Outcome::Hung => bail!("no answer after {}", secs(elapsed)),
    };
    let value = messages.iter().find_map(|m| match m {
        SimpleQueryMessage::Row(r) => r.get(0).map(str::to_owned),
        _ => None,
    });
    let count = messages.iter().find_map(|m| match m {
        SimpleQueryMessage::CommandComplete(n) => Some(n.to_string()),
        _ => None,
    });
    let got = value.or(count).unwrap_or_default();
    ensure!(got == want, "returned {got}, want {want}");
    ensure!(elapsed <= BOUND, "took {}", secs(elapsed));
    Ok(secs(elapsed))
}

/// `sql` fails, and the same connection then serves the next statement.
async fn usable_after_error(sql: &str) -> Result<String> {
    let client = connect(&aggregator()?).await?;
    ensure!(client.simple_query(sql).await.is_err(), "succeeded: {sql}");
    ensure!(scalar(&client, "SELECT 1").await? == "1", "SELECT 1 failed");
    Ok(String::new())
}

/// Waits up to BOUND until nothing is prepared and no decision is left.
pub(crate) async fn resolved() -> Result<String> {
    let start = Instant::now();
    loop {
        let (prepared, decided) = in_doubt().await?;
        if prepared == 0 && decided == 0 {
            return Ok(secs(start.elapsed()));
        }
        ensure!(
            start.elapsed() < BOUND,
            "{prepared} prepared transactions and {decided} decisions remain after {}",
            secs(start.elapsed())
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Whether the cluster's nodes can be stopped and cut off: they are machines of their own on orb,
/// and services of the VM the suite runs on on tart, each on a loopback address of its own
/// (scripts/tart/node.sh). docker's are containers, which neither lets stop.
pub(crate) fn nodes() -> bool {
    matches!(
        std::env::var("STRATA_CLUSTER").as_deref(),
        Ok("orb" | "tart")
    )
}

fn tart() -> bool {
    std::env::var("STRATA_CLUSTER").as_deref() == Ok("tart")
}

/// The domain of the nodes' host names in the cluster env (scripts/lib.sh).
fn domain() -> &'static str {
    if tart() { "tart.internal" } else { "orb.local" }
}

pub(crate) fn host(machine: &str) -> String {
    format!("{machine}.{}", domain())
}

/// The S3 server's systemd unit: RustFS on orb; on tart, whichever STRATA_S3 picks.
pub(crate) fn s3_unit() -> String {
    std::env::var("STRATA_S3").unwrap_or_else(|_| "rustfs".to_owned())
}

/// A node's Postgres cluster: `main` on its orb machine. On tart, the node's name without its
/// prefix: systemd reads a dash in `postgresql@17-<cluster>` as a slash in the cluster's path.
fn pg_cluster(machine: &str) -> &str {
    if tart() {
        machine.trim_start_matches("strata-")
    } else {
        "main"
    }
}

/// Runs a command as root on a node: on its orb machine through the Mac, or here on tart.
pub(crate) async fn on(machine: &str, args: &[&str]) -> Result<()> {
    if tart() {
        return sudo(args).await;
    }
    let mut command = tokio::process::Command::new("mac");
    command.args(["orb", "-m", machine, "sudo"]).args(args);
    output(command, &format!("{machine}: {}", args.join(" "))).await
}

pub(crate) async fn sudo(args: &[&str]) -> Result<()> {
    let mut command = tokio::process::Command::new("sudo");
    command.args(args);
    output(command, &args.join(" ")).await
}

async fn output(mut command: tokio::process::Command, what: &str) -> Result<()> {
    let out = command
        .output()
        .await
        .with_context(|| format!("run {what}"))?;
    ensure!(
        out.status.success(),
        "{what} failed: {}",
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(())
}

pub(crate) async fn pg_stop(machine: &str, mode: &str) -> Result<()> {
    on(
        machine,
        &[
            "pg_ctlcluster",
            "17",
            pg_cluster(machine),
            "stop",
            "-m",
            mode,
        ],
    )
    .await
}

pub(crate) async fn pg_start(machine: &str) -> Result<()> {
    on(
        machine,
        &["pg_ctlcluster", "17", pg_cluster(machine), "start"],
    )
    .await?;
    let dsn = &format!("host={} user=postgres", host(machine));
    wait_until(
        BOUND,
        &format!("{machine} to accept connections"),
        || async move { Ok(connect(dsn).await.is_ok()) },
    )
    .await
}

pub(crate) async fn install_chain() -> Result<()> {
    for tool in FIREWALLS {
        // Both fail harmlessly when an earlier run left the chain and its jumps in place.
        let _ = sudo(&[tool, "-N", CHAIN]).await;
        for hook in ["OUTPUT", "INPUT"] {
            if sudo(&[tool, "-C", hook, "-j", CHAIN]).await.is_err() {
                sudo(&[tool, "-I", hook, "-j", CHAIN]).await?;
            }
        }
    }
    heal().await
}

/// Drops every packet between here and `machine`, both ways, on each of its addresses. Dropping
/// only what goes to it left the node's retransmissions coming in: each one restarted the
/// aggregator's tcp_user_timeout (Linux resets the clock of unanswered zero-window probes on any
/// ACK with an open window), and the connection lasted until they were more than 10 s apart,
/// about 24 s in all.
pub(crate) async fn cut(machine: &str) -> Result<()> {
    let mut n = 0;
    for addr in tokio::net::lookup_host(format!("{}:5432", host(machine))).await? {
        let tool = if addr.is_ipv4() {
            "iptables"
        } else {
            "ip6tables"
        };
        let ip = addr.ip().to_string();
        for direction in ["-d", "-s"] {
            sudo(&[tool, "-A", CHAIN, direction, &ip, "-j", "DROP"]).await?;
        }
        n += 1;
    }
    ensure!(n > 0, "{machine} has no address");
    Ok(())
}

pub(crate) async fn heal() -> Result<()> {
    for tool in FIREWALLS {
        sudo(&[tool, "-F", CHAIN]).await?;
    }
    Ok(())
}

/// The node in a DSN of the cluster env (`host=<machine>.<domain> ...`, `host` above).
pub(crate) fn machine(dsn: &str) -> Result<String> {
    let suffix = format!(".{}", domain());
    dsn.split_whitespace()
        .find_map(|kv| kv.strip_prefix("host="))
        .and_then(|name| name.strip_suffix(&suffix))
        .map(str::to_owned)
        .with_context(|| format!("not a DSN of the orb or tart cluster: {dsn}"))
}

fn ms(d: Duration) -> String {
    format!("{} ms", d.as_millis())
}

fn series_sum(low: i64, high: i64) -> i64 {
    (low + high) * (high - low + 1) / 2
}
