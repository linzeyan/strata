//! T17: leaf high availability (design.md D54), on docker with a standby beside each leaf
//! (profile ha). Two aggregators carry a load of inserts and transfers across leaves while the
//! suite kills a leaf's primary: one aggregator fails it over, both follow, no acknowledged insert
//! is lost and the transfers' total stays. The old primary, rebuilt in place as the new one's
//! standby, gets back in sync. A standby that dies leaves its primary taking writes alone, which
//! then does not fail over. With meta out of reach, an aggregator stops using the leaves once its
//! lease runs out. The suite starts and kills its own aggregators.
//!
//! T18 (D56) follows on the same cluster, whose meta has a standby too (metab): aggregators started
//! with STRATA_META_STANDBY record meta's pair on the leaves, fail meta over under load, rebuild
//! it, and do not fail it over while a majority of the leaves cannot be reached.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use tokio::sync::Mutex;

use crate::common::*;
use crate::rebalance::dsn;

const A: &str = "127.0.0.1:5433";
const B: &str = "127.0.0.1:5434";
/// Meta's standby, as STRATA_META_STANDBY names it.
const META_B: &str = "host=127.0.0.1 port=5460 user=postgres";
const ACCOUNTS: i64 = 200;
const BALANCE: i64 = 100;
const BOUND: Duration = Duration::from_secs(60);
/// The load runs this long before a fault, and after the cluster serves again.
const SETTLE: Duration = Duration::from_secs(3);
/// A check that hangs, as one does when a fault leaves a leaf's commits waiting, fails instead of
/// holding up the rest of the suite.
const CHECK: Duration = Duration::from_secs(300);

pub async fn checks(bin: &str, out: &str) -> Result<()> {
    let mut suite = Suite {
        bin: bin.to_owned(),
        out: PathBuf::from(out),
        starts: 0,
        report: Report::default(),
        acknowledged: Arc::new(Mutex::new(BTreeSet::new())),
        next: 0,
    };
    let a = suite.start(A).await?;
    let b = suite.start(B).await?;
    let r = bounded(suite.in_sync(&["leaf1", "leaf2"])).await;
    suite
        .report
        .detail("each leaf's standby gets in sync with its primary", r);
    suite.setup().await?;
    let r = bounded(suite.failover("leaf1", "leaf1b", 1, &a, &b)).await;
    suite.report.detail(
        "killing leaf1's primary under load: an aggregator fails it over to the standby, both \
         follow, no acknowledged write is lost and the transfers' total stays",
        r,
    );
    let r = bounded(suite.rebuilt("leaf1", "leaf1b")).await;
    suite.report.detail(
        "the old primary, rebuilt in place as the new one's standby, gets back in sync",
        r,
    );
    let r = bounded(suite.degraded()).await;
    suite.report.detail(
        "killing leaf2's standby: its primary goes on taking writes alone, does not fail over \
         when it dies too, and gets its standby back in sync once both return",
        r,
    );
    let r = bounded(suite.lease()).await;
    suite.report.detail(
        "with meta paused, an aggregator refuses leaf statements with 08006 once its lease runs \
         out, and serves again once meta answers",
        r,
    );
    let r = bounded(suite.frozen()).await;
    suite.report.detail(
        "with leaf2 and its standby frozen, an aggregator goes on serving leaf1, and leaf2 does \
         not fail over once they thaw",
        r,
    );
    let r = bounded(suite.failover("leaf1b", "leaf1", 2, &a, &b)).await;
    suite.report.detail(
        "killing the promoted primary fails the leaf back over to the rebuilt node",
        r,
    );
    drop((a, b));
    let r = bounded(suite.mispaired()).await;
    suite.report.detail(
        "an aggregator whose STRATA_LEAF_STANDBYS pairs a leaf otherwise than meta does refuses \
         to start",
        r,
    );

    let meta_ha = [("STRATA_META_STANDBY", META_B)];
    let a = suite.start_with(A, &meta_ha).await?;
    let b = suite.start_with(B, &meta_ha).await?;
    let r = bounded(suite.meta_in_sync()).await;
    suite
        .report
        .detail("T18: the leaves record meta's pair, which gets in sync", r);
    let r = bounded(suite.meta_failover("meta", 1, &a, &b)).await;
    suite.report.detail(
        "killing meta's primary under load: the leaves' majority fails it over to the standby, \
         both aggregators follow, no acknowledged write is lost and the transfers' total stays",
        r,
    );
    let r = bounded(suite.meta_rebuilt()).await;
    suite.report.detail(
        "the old meta primary, rebuilt in place as the new one's standby, gets back in sync",
        r,
    );
    let r = bounded(suite.meta_lease()).await;
    suite.report.detail(
        "with one of two leaves out of reach and meta alive, an aggregator stops using meta once \
         its lease runs out, and serves again once the leaf is back",
        r,
    );
    let r = bounded(suite.no_majority()).await;
    suite.report.detail(
        "with one of two leaves out of reach, killing meta's primary fails nothing over and the \
         aggregators stop using meta; once the leaf is back, meta fails back over",
        r,
    );
    drop((a, b));
    let r = bounded(suite.meta_mispaired()).await;
    suite.report.detail(
        "an aggregator whose STRATA_META_STANDBY differs from the leaves' record, or is not set, \
         refuses to start",
        r,
    );
    let r = no_panics(&suite.out);
    suite.report.detail("no aggregator panicked", r);
    suite.report.finish()
}

async fn bounded<T>(check: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(CHECK, check)
        .await
        .with_context(|| format!("still running after {}", secs(CHECK)))?
}

struct Suite {
    bin: String,
    out: PathBuf,
    starts: usize,
    report: Report,
    /// Ledger ids whose INSERT was acknowledged.
    acknowledged: Arc<Mutex<BTreeSet<i64>>>,
    /// The first ledger id of the next load.
    next: i64,
}

/// A row of strata_leaf_hosts, as the checks read it.
#[derive(Debug, PartialEq)]
struct Pair {
    primary_b: bool,
    epoch: i64,
    promoted: bool,
    sync: bool,
}

impl Suite {
    async fn start(&mut self, listen: &str) -> Result<Aggregator> {
        self.start_with(listen, &[]).await
    }

    async fn start_with(&mut self, listen: &str, env: &[(&str, &str)]) -> Result<Aggregator> {
        self.starts += 1;
        let name = if listen == A { "a" } else { "b" };
        let log = self
            .out
            .join(format!("{:02}-{name}-aggregator.log", self.starts));
        let mut env = env.to_vec();
        env.push(("STRATA_LISTEN", listen));
        Aggregator::start(&self.bin, log, &env).await
    }

    async fn setup(&mut self) -> Result<()> {
        let client = connect(&dsn(A)).await?;
        for sql in [
            "CREATE TABLE acct (id bigint PRIMARY KEY, balance bigint NOT NULL) \
             WITH (shard_key = 'id')"
                .to_owned(),
            "CREATE TABLE ledger (id bigint PRIMARY KEY, via text NOT NULL) \
             WITH (shard_key = 'id')"
                .to_owned(),
            format!(
                "INSERT INTO acct SELECT value, {BALANCE} FROM generate_series(1, {ACCOUNTS}) AS value"
            ),
        ] {
            exec(&client, &sql).await?;
        }
        Ok(())
    }

    /// Waits until meta records each of `leaves`' pairs in sync, and checks that its primary
    /// waits for the standby.
    async fn in_sync(&self, leaves: &[&str]) -> Result<String> {
        let started = Instant::now();
        for leaf in leaves {
            wait_until(BOUND, &format!("{leaf}'s pair to be in sync"), || async {
                Ok(pair(leaf).await?.sync)
            })
            .await?;
            let primary = connect(&node_dsn(&primary_of(leaf).await?)).await?;
            let waits = scalar(&primary, "SHOW synchronous_standby_names").await?;
            ensure!(waits == "*", "{leaf}'s primary waits for `{waits}`");
        }
        Ok(secs(started.elapsed()))
    }

    /// Kills `primary`, the node of `leaf` (as compose names it) serving now, under load; the
    /// pair must end up at `epoch` with `standby` promoted.
    async fn failover(
        &mut self,
        primary: &str,
        standby: &str,
        epoch: i64,
        a: &Aggregator,
        b: &Aggregator,
    ) -> Result<String> {
        let leaf = "leaf1";
        let load = self.load();
        tokio::time::sleep(SETTLE).await;
        compose(&["kill", primary], &[]).await?;
        let killed = Instant::now();
        let back = serving().await;
        let down = killed.elapsed();
        tokio::time::sleep(SETTLE).await;
        let (inserted, failed) = load.stop().await?;
        back?;
        let want = Pair {
            primary_b: standby == "leaf1b",
            epoch,
            promoted: true,
            sync: false,
        };
        let now = pair(leaf).await?;
        ensure!(now == want, "meta holds {now:?}, want {want:?}");
        self.whole().await?;
        let resolved = resolved().await?;
        for agg in [a, b] {
            ensure!(
                agg.log()?
                    .matches("connecting to the leaf's new primary")
                    .count() as i64
                    == epoch,
                "an aggregator did not follow every failover"
            );
        }
        ensure!(
            a.log()?.contains("failing over the leaf")
                || b.log()?.contains("failing over the leaf"),
            "no aggregator logged the failover"
        );
        Ok(format!(
            "served again {} after the kill; {inserted} inserts acknowledged, {failed} failed; \
             in-doubt transactions resolved within {resolved}",
            secs(down)
        ))
    }

    /// Recreates `node` empty as the standby of `primary`, which copies it; the pair gets in
    /// sync again.
    async fn rebuilt(&mut self, node: &str, primary: &str) -> Result<String> {
        let var = format!("STRATA_{}_STANDBY_OF", node.to_uppercase());
        compose(
            &[
                "up",
                "-d",
                "--wait",
                "--force-recreate",
                "--renew-anon-volumes",
                "--no-deps",
                node,
            ],
            &[(var.as_str(), primary)],
        )
        .await?;
        let load = self.load();
        let r = self.in_sync(&["leaf1"]).await;
        load.stop().await?;
        self.whole().await?;
        r
    }

    /// Kills leaf2's standby under load, then its primary; starts the standby, which then cannot
    /// stream and is out of sync, then the primary.
    async fn degraded(&mut self) -> Result<String> {
        let load = self.load();
        tokio::time::sleep(SETTLE).await;
        compose(&["kill", "leaf2b"], &[]).await?;
        let killed = Instant::now();
        wait_until(BOUND, "leaf2's pair to fall out of sync", || async {
            Ok(!pair("leaf2").await?.sync)
        })
        .await?;
        let degraded = killed.elapsed();
        let before = load.inserted().await;
        tokio::time::sleep(SETTLE).await;
        let after = load.inserted().await;
        let (inserted, _) = load.stop().await?;
        ensure!(
            after > before,
            "no insert was acknowledged with leaf2's standby gone"
        );
        let waits = scalar(
            &connect(&node_dsn("leaf2")).await?,
            "SHOW synchronous_standby_names",
        )
        .await?;
        ensure!(waits.is_empty(), "leaf2 still waits for `{waits}`");
        // As an aggregator that died between meta's record and the primary's change would leave
        // it: the primary waits for a standby that is gone, and its commits hang until a pass
        // finds it so.
        let leaf2 = connect(&node_dsn("leaf2")).await?;
        exec(&leaf2, "ALTER SYSTEM SET synchronous_standby_names = '*'").await?;
        exec(&leaf2, "SELECT pg_reload_conf()").await?;
        let insert = connect(&dsn(A)).await?;
        let started = Instant::now();
        // Bounded: with the primary left waiting, the insert never returns.
        tokio::time::timeout(
            Duration::from_secs(10),
            exec(
                &insert,
                "INSERT INTO ledger SELECT -value, 'stuck' FROM generate_series(1, 64) AS value",
            ),
        )
        .await
        .context("an insert into every partition hung with leaf2 waiting for its gone standby")??;
        let unstuck = started.elapsed();

        compose(&["kill", "leaf2"], &[]).await?;
        // Without its dependency, which `start` would start too.
        compose(&["up", "-d", "--wait", "--no-deps", "leaf2b"], &[]).await?;
        tokio::time::sleep(Duration::from_secs(10)).await;
        let held = pair("leaf2").await?;
        ensure!(
            held.epoch == 0 && !held.primary_b,
            "leaf2 failed over to a standby out of sync: {held:?}"
        );
        compose(&["start", "leaf2"], &[]).await?;
        serving().await?;
        let resynced = self.in_sync(&["leaf2"]).await?;
        self.whole().await?;
        Ok(format!(
            "out of sync {} after the kill, {inserted} inserts acknowledged meanwhile; made to \
             wait again, leaf2 took an insert after {}; back in sync within {resynced}",
            secs(degraded),
            secs(unstuck)
        ))
    }

    /// Pauses meta: A's leases run out, and a statement that needs no meta fails with 08006.
    async fn lease(&mut self) -> Result<String> {
        let client = connect(&dsn(A)).await?;
        let read = "SELECT balance FROM acct WHERE id = 1";
        scalar(&client, read).await?;
        compose(&["pause", "meta"], &[]).await?;
        tokio::time::sleep(Duration::from_secs(6)).await;
        let refused = client.simple_query(read).await;
        compose(&["unpause", "meta"], &[]).await?;
        let code = match refused {
            Ok(_) => bail!("a leaf statement went through with meta paused for 6s"),
            Err(e) => e.code().map(|c| c.code().to_owned()),
        };
        ensure!(code.as_deref() == Some("08006"), "refused with {code:?}");
        let started = Instant::now();
        wait_until(BOUND, "A to serve again", || async {
            Ok(client.simple_query(read).await.is_ok())
        })
        .await?;
        Ok(format!(
            "served again {} after meta did",
            secs(started.elapsed())
        ))
    }

    /// Pauses leaf2 and its standby past FAILOVER_AFTER and a lease: A's attempts to fail leaf2
    /// over cannot reach the standby, and must not hold up renewing leaf1's lease meanwhile. A
    /// paused node's port still accepts connections; only its startup reply never comes.
    async fn frozen(&mut self) -> Result<String> {
        let id = id_on_leaf1().await?;
        let client = connect(&dsn(A)).await?;
        let read = format!("SELECT balance FROM acct WHERE id = {id}");
        scalar(&client, &read).await?;
        let before = pair("leaf2").await?;
        compose(&["pause", "leaf2", "leaf2b"], &[]).await?;
        tokio::time::sleep(Duration::from_secs(10)).await;
        let served = client.simple_query(&read).await;
        compose(&["unpause", "leaf2", "leaf2b"], &[]).await?;
        served.context("a read of leaf1 with leaf2's pair frozen for 10s")?;
        tokio::time::sleep(Duration::from_secs(5)).await;
        let after = pair("leaf2").await?;
        ensure!(
            after == before,
            "leaf2 went from {before:?} to {after:?} once thawed"
        );
        serving().await?;
        Ok("leaf1 served throughout; leaf2's record unchanged".to_owned())
    }

    /// An aggregator given leaf2's standby for leaf1 and leaf1's for leaf2.
    async fn mispaired(&mut self) -> Result<String> {
        let standbys = std::env::var("STRATA_LEAF_STANDBYS")?;
        let swapped: Vec<&str> = standbys.split(',').rev().collect();
        let swapped = swapped.join(",");
        let log = self.out.join("mispaired-aggregator.log");
        match Aggregator::start(
            &self.bin,
            log.clone(),
            &[("STRATA_LISTEN", A), ("STRATA_LEAF_STANDBYS", &swapped)],
        )
        .await
        {
            Ok(_) => bail!("it started"),
            Err(_) => {
                let log = std::fs::read_to_string(&log)?;
                ensure!(
                    log.contains("meta pairs the leaf at"),
                    "it exited otherwise: {}",
                    log.lines().last().unwrap_or_default()
                );
                Ok(String::new())
            }
        }
    }

    /// Waits until both leaves record meta's pair in sync, and checks that meta's primary waits for
    /// the standby.
    async fn meta_in_sync(&self) -> Result<String> {
        let started = Instant::now();
        wait_until(BOUND, "meta's pair to be in sync", || async {
            Ok(record().await?.is_some_and(|r| r.sync))
        })
        .await?;
        let primary = connect(&meta_now().await?).await?;
        let waits = scalar(&primary, "SHOW synchronous_standby_names").await?;
        ensure!(waits == "*", "meta's primary waits for `{waits}`");
        Ok(secs(started.elapsed()))
    }

    /// Kills `primary`, meta's node serving now, under load; the leaves must end up recording
    /// `epoch` with the other node promoted.
    async fn meta_failover(
        &mut self,
        primary: &str,
        epoch: i64,
        a: &Aggregator,
        b: &Aggregator,
    ) -> Result<String> {
        let load = self.load();
        tokio::time::sleep(SETTLE).await;
        compose(&["kill", primary], &[]).await?;
        let killed = Instant::now();
        let back = serving().await;
        let down = killed.elapsed();
        tokio::time::sleep(SETTLE).await;
        let (inserted, failed) = load.stop().await?;
        back?;
        let now = record()
            .await?
            .context("the leaves disagree on meta's record")?;
        ensure!(
            (now.primary_b, now.epoch, now.promoted) == (primary == "meta", epoch, true),
            "the leaves record {now:?} after killing {primary}"
        );
        self.whole().await?;
        let resolved = resolved().await?;
        for agg in [a, b] {
            ensure!(
                agg.log()?
                    .matches("connecting to meta's new primary")
                    .count() as i64
                    == 1,
                "an aggregator did not follow the failover"
            );
        }
        ensure!(
            a.log()?.contains("failing over meta") || b.log()?.contains("failing over meta"),
            "no aggregator logged the failover"
        );
        Ok(format!(
            "served again {} after the kill; {inserted} inserts acknowledged, {failed} failed; \
             in-doubt transactions resolved within {resolved}",
            secs(down)
        ))
    }

    /// Recreates meta empty as the standby of metab; the pair gets in sync again.
    async fn meta_rebuilt(&mut self) -> Result<String> {
        compose(
            &[
                "up",
                "-d",
                "--wait",
                "--force-recreate",
                "--renew-anon-volumes",
                "--no-deps",
                "meta",
            ],
            &[("STRATA_META_STANDBY_OF", "metab")],
        )
        .await?;
        let load = self.load();
        let r = self.meta_in_sync().await;
        load.stop().await?;
        self.whole().await?;
        r
    }

    /// Pauses leaf2 and its standby with meta alive: no majority confirms meta's primary, so A's
    /// lease on meta runs out, and with it the leaves' (D54), even for a read of leaf1 alone. An
    /// aggregator cut off from the leaves cannot tell whether meta failed over without it.
    /// The leases run out one after the other: meta's within LEASE of the pause, leaf1's within
    /// LEASE of the last read of meta under it; 10s covers both.
    async fn meta_lease(&mut self) -> Result<String> {
        let id = id_on_leaf1().await?;
        let client = connect(&dsn(A)).await?;
        let read = format!("SELECT balance FROM acct WHERE id = {id}");
        scalar(&client, &read).await?;
        compose(&["pause", "leaf2", "leaf2b"], &[]).await?;
        tokio::time::sleep(Duration::from_secs(10)).await;
        let refused = client.simple_query(&read).await;
        compose(&["unpause", "leaf2", "leaf2b"], &[]).await?;
        let code = match refused {
            Ok(_) => bail!("a read of leaf1 went through with leaf2 out of reach for 10s"),
            Err(e) => e.code().map(|c| c.code().to_owned()),
        };
        ensure!(code.as_deref() == Some("08006"), "refused with {code:?}");
        let started = Instant::now();
        serving().await?;
        let now = record()
            .await?
            .context("the leaves disagree on meta's record")?;
        ensure!(
            (now.primary_b, now.epoch) == (true, 1),
            "the leaves record {now:?}: meta failed over"
        );
        Ok(format!(
            "served again {} after leaf2 was back",
            secs(started.elapsed())
        ))
    }

    /// Pauses leaf2 and its standby, then kills metab, meta's primary: with one of two witnesses,
    /// nothing fails over, and A stops using meta; once leaf2 is back, meta fails over to meta.
    async fn no_majority(&mut self) -> Result<String> {
        let client = connect(&dsn(A)).await?;
        let read = "SELECT balance FROM acct WHERE id = 1";
        scalar(&client, read).await?;
        compose(&["pause", "leaf2", "leaf2b"], &[]).await?;
        compose(&["kill", "metab"], &[]).await?;
        tokio::time::sleep(Duration::from_secs(10)).await;
        let leaf1 = records().await?.into_iter().next().flatten();
        let refused = client.simple_query(read).await;
        compose(&["unpause", "leaf2", "leaf2b"], &[]).await?;
        let leaf1 = leaf1.context("leaf1 holds no copy of meta's record")?;
        ensure!(
            (leaf1.epoch, leaf1.primary_b) == (1, true),
            "leaf1 records {leaf1:?} with leaf2 out of reach"
        );
        let code = match refused {
            Ok(_) => bail!("a statement went through with meta's primary dead"),
            Err(e) => e.code().map(|c| c.code().to_owned()),
        };
        ensure!(code.as_deref() == Some("08006"), "refused with {code:?}");
        let started = Instant::now();
        serving().await?;
        let back = started.elapsed();
        let now = record()
            .await?
            .context("the leaves disagree on meta's record")?;
        ensure!(
            (now.primary_b, now.epoch, now.promoted) == (false, 2, true),
            "the leaves record {now:?} once leaf2 is back"
        );
        self.whole().await?;
        Ok(format!("served again {} after leaf2 was back", secs(back)))
    }

    /// Aggregators given another standby for meta, and none.
    async fn meta_mispaired(&mut self) -> Result<String> {
        for (name, env, expected) in [
            (
                "meta-mispaired",
                vec![(
                    "STRATA_META_STANDBY",
                    "host=127.0.0.1 port=5461 user=postgres",
                )],
                "records meta at",
            ),
            (
                "meta-unpaired",
                vec![],
                "the leaves record meta's pair with a standby",
            ),
        ] {
            let log = self.out.join(format!("{name}-aggregator.log"));
            let mut env = env;
            env.push(("STRATA_LISTEN", A));
            match Aggregator::start(&self.bin, log.clone(), &env).await {
                Ok(_) => bail!("{name}: it started"),
                Err(_) => {
                    let log = std::fs::read_to_string(&log)?;
                    ensure!(
                        log.contains(expected),
                        "{name}: it exited otherwise: {}",
                        log.lines().last().unwrap_or_default()
                    );
                }
            }
        }
        Ok(String::new())
    }

    /// Every acknowledged insert is there, through A and B, and the accounts hold their total.
    async fn whole(&self) -> Result<()> {
        let acknowledged = self.acknowledged.lock().await.clone();
        for listen in [A, B] {
            let client = connect(&dsn(listen)).await?;
            let present: BTreeSet<i64> = column(&client, "SELECT id FROM ledger")
                .await?
                .iter()
                .map(|id| parse(id))
                .collect::<Result<_>>()?;
            let lost: Vec<&i64> = acknowledged.difference(&present).take(5).collect();
            ensure!(
                lost.is_empty(),
                "{listen}: acknowledged inserts are missing, such as {lost:?}"
            );
            let total = first_row(&client, "SELECT count(*), sum(balance) FROM acct").await?;
            let want = [ACCOUNTS.to_string(), (ACCOUNTS * BALANCE).to_string()];
            ensure!(
                total == want,
                "{listen}: acct reads {total:?}, want {want:?}"
            );
        }
        Ok(())
    }

    /// Inserts into ledger through A and B, two clients each, and transfers between accounts
    /// through both, until stopped.
    fn load(&mut self) -> Load {
        let stop = Arc::new(AtomicBool::new(false));
        let mut tasks = Vec::new();
        for (n, listen) in [A, A, B, B].into_iter().enumerate() {
            let first = self.next + n as i64 * 1_000_000;
            tasks.push(tokio::spawn(insert(
                listen,
                first,
                stop.clone(),
                self.acknowledged.clone(),
            )));
        }
        self.next += 10_000_000;
        let transfers = [A, B].map(|listen| tokio::spawn(transfer(listen, stop.clone())));
        Load {
            stop,
            inserts: tasks,
            transfers: transfers.into(),
            acknowledged: self.acknowledged.clone(),
        }
    }
}

struct Load {
    stop: Arc<AtomicBool>,
    inserts: Vec<tokio::task::JoinHandle<Result<u64>>>,
    transfers: Vec<tokio::task::JoinHandle<Result<()>>>,
    acknowledged: Arc<Mutex<BTreeSet<i64>>>,
}

impl Load {
    /// Inserts acknowledged so far, by every load.
    async fn inserted(&self) -> usize {
        self.acknowledged.lock().await.len()
    }

    /// Stops the load; returns how many inserts were acknowledged, by every load, and how many of
    /// this one's failed.
    async fn stop(self) -> Result<(usize, u64)> {
        self.stop.store(true, Ordering::Relaxed);
        let mut failed = 0;
        for task in self.inserts {
            failed += task.await??;
        }
        for task in self.transfers {
            task.await??;
        }
        Ok((self.acknowledged.lock().await.len(), failed))
    }
}

/// Inserts ledger rows from `first` on, one per statement, through a connection made again after
/// each failure; records the ids acknowledged. Returns how many failed.
async fn insert(
    listen: &'static str,
    first: i64,
    stop: Arc<AtomicBool>,
    acknowledged: Arc<Mutex<BTreeSet<i64>>>,
) -> Result<u64> {
    let mut failed = 0;
    let mut client = None;
    let mut id = first;
    while !stop.load(Ordering::Relaxed) {
        if client.is_none() {
            client = connect(&dsn(listen)).await.ok();
        }
        let Some(c) = &client else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        let sql = format!("INSERT INTO ledger VALUES ({id}, '{listen}')");
        match c.simple_query(&sql).await {
            Ok(_) => {
                acknowledged.lock().await.insert(id);
            }
            Err(e) => {
                failed += 1;
                if c.is_closed() || e.code().is_none() {
                    client = None;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        // Each id once: one that failed may or may not have been written.
        id += 1;
    }
    Ok(failed)
}

/// Moves 1 between two accounts in a transaction block, until stopped; failures are retried
/// with other accounts.
async fn transfer(listen: &'static str, stop: Arc<AtomicBool>) -> Result<()> {
    let mut n: i64 = 0;
    let mut client = None;
    while !stop.load(Ordering::Relaxed) {
        if client.is_none() {
            client = connect(&dsn(listen)).await.ok();
        }
        let Some(c) = &client else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        n += 1;
        let (from, to) = (n % ACCOUNTS + 1, (n * 7 + 3) % ACCOUNTS + 1);
        if from == to {
            continue;
        }
        let sql = format!(
            "BEGIN; UPDATE acct SET balance = balance - 1 WHERE id = {from}; \
             UPDATE acct SET balance = balance + 1 WHERE id = {to}; COMMIT"
        );
        if let Err(e) = c.simple_query(&sql).await {
            if c.is_closed() || e.code().is_none() {
                client = None;
            } else {
                let _ = c.simple_query("ROLLBACK").await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    Ok(())
}

/// Waits until a read and a write of every partition go through A and B.
async fn serving() -> Result<()> {
    wait_until(BOUND, "the cluster to serve again", || async {
        for listen in [A, B] {
            let Ok(client) = connect(&dsn(listen)).await else {
                return Ok(false);
            };
            for sql in [
                "SELECT count(*) FROM acct",
                "UPDATE acct SET balance = balance WHERE id > 0",
            ] {
                if client.simple_query(sql).await.is_err() {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    })
    .await
}

/// Waits until no transaction is prepared on meta or the leaves' primaries, nor decided.
async fn resolved() -> Result<String> {
    let started = Instant::now();
    let sql = "SELECT count(*) FROM pg_prepared_xacts WHERE starts_with(gid, 'strata_')";
    wait_until(BOUND, "in-doubt transactions to be resolved", || async {
        let meta = connect(&meta_now().await?).await?;
        let mut n: i64 = parse(
            &scalar(
                &meta,
                "SELECT count(*) FROM strata_decisions WHERE committed",
            )
            .await?,
        )?;
        n += parse::<i64>(&scalar(&meta, sql).await?)?;
        for leaf in ["leaf1", "leaf2"] {
            let primary = connect(&node_dsn(&primary_of(leaf).await?)).await?;
            n += parse::<i64>(&scalar(&primary, sql).await?)?;
        }
        Ok(n == 0)
    })
    .await?;
    Ok(secs(started.elapsed()))
}

/// Meta's record, as a witness holds it (D56).
#[derive(Debug, Clone, PartialEq)]
struct Record {
    primary_b: bool,
    epoch: i64,
    promoted: bool,
    sync: bool,
    term: i64,
}

/// Each leaf's copy of meta's record, from its node that is not in recovery; none for a leaf that
/// holds none or cannot be read within 2 s.
async fn records() -> Result<Vec<Option<Record>>> {
    let mut copies = Vec::new();
    for nodes in [["leaf1", "leaf1b"], ["leaf2", "leaf2b"]] {
        let mut best: Option<Record> = None;
        for node in nodes {
            let read = tokio::time::timeout(Duration::from_secs(2), async {
                let client = connect(&node_dsn(node)).await?;
                let row = first_row(
                    &client,
                    "SELECT pg_is_in_recovery(), primary_b, epoch, promoted, sync, term \
                     FROM strata.meta_hosts",
                )
                .await?;
                anyhow::Ok(row)
            })
            .await;
            let Ok(Ok(row)) = read else {
                continue;
            };
            if row[0] == "t" {
                continue;
            }
            let copy = Record {
                primary_b: row[1] == "t",
                epoch: parse(&row[2])?,
                promoted: row[3] == "t",
                sync: row[4] == "t",
                term: parse(&row[5])?,
            };
            if best.as_ref().is_none_or(|b| copy.term > b.term) {
                best = Some(copy);
            }
        }
        copies.push(best);
    }
    Ok(copies)
}

/// Meta's record when both leaves hold it, in the same term.
async fn record() -> Result<Option<Record>> {
    let copies = records().await?;
    Ok(match (&copies[0], &copies[1]) {
        (Some(x), Some(y)) if x.term == y.term => Some(x.clone()),
        _ => None,
    })
}

/// An acct id whose partition is on leaf1.
async fn id_on_leaf1() -> Result<i64> {
    let meta = connect(&meta_now().await?).await?;
    let partitions = column(
        &meta,
        &format!(
            "SELECT id FROM strata_partitions WHERE leaf = '{}' ORDER BY id",
            node_dsn("leaf1")
        ),
    )
    .await?;
    let p = partitions.first().context("leaf1 holds no partition")?;
    let leaf = connect(&node_dsn(&primary_of("leaf1").await?)).await?;
    parse(&scalar(&leaf, &format!("SELECT id FROM p{p}.acct LIMIT 1")).await?)
}

/// The DSN of meta's primary now: STRATA_META until the leaves record a failover to metab.
async fn meta_now() -> Result<String> {
    Ok(match record().await? {
        Some(r) if r.primary_b => META_B.to_owned(),
        _ => meta()?,
    })
}

/// The pair of `leaf` (leaf1 or leaf2) in meta.
async fn pair(leaf: &str) -> Result<Pair> {
    let meta = connect(&meta_now().await?).await?;
    let row = first_row(
        &meta,
        &format!(
            "SELECT primary_b, epoch, promoted, sync FROM strata_leaf_hosts WHERE leaf = '{}'",
            node_dsn(leaf)
        ),
    )
    .await?;
    Ok(Pair {
        primary_b: row[0] == "t",
        epoch: parse(&row[1])?,
        promoted: row[2] == "t",
        sync: row[3] == "t",
    })
}

/// The compose service serving `leaf` as its primary now.
async fn primary_of(leaf: &str) -> Result<String> {
    Ok(if pair(leaf).await?.primary_b {
        format!("{leaf}b")
    } else {
        leaf.to_owned()
    })
}

/// The DSN of a compose service, as STRATA_LEAVES and STRATA_LEAF_STANDBYS name it.
fn node_dsn(service: &str) -> String {
    let port = match service {
        "leaf1" => 5441,
        "leaf2" => 5442,
        "leaf1b" => 5461,
        "leaf2b" => 5462,
        _ => panic!("no node {service}"),
    };
    format!("host=127.0.0.1 port={port} user=postgres")
}

/// `docker compose` with `args`, in the repository, the suite's profiles and `env`.
async fn compose(args: &[&str], env: &[(&str, &str)]) -> Result<()> {
    let out = tokio::process::Command::new("docker")
        .arg("compose")
        .args(args)
        .envs(env.iter().copied())
        .output()
        .await
        .context("run docker compose")?;
    ensure!(
        out.status.success(),
        "docker compose {}: {}",
        args.join(" "),
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(())
}
