//! T11: REBALANCE PARTITIONS (D26). ADD LEAF adds a third leaf to the two that host the 8
//! partitions while aggregators run (D53), and a rebalance moves partitions onto it while clients transfer between accounts, insert into a
//! columnstore table and read through two aggregators: reads across leaves always see the
//! accounts' total, every write lands where its partition went, a writer routed with the old map
//! fails with 40001 before it writes and its retry succeeds, and DDL is refused until the
//! rebalance ends. A rebalance cut off after its copy leaves the map as it was; the next one
//! cleans up after it. SPLIT PARTITIONS (D37) then doubles the partitions under the same kind of
//! load: every row lands in the partition its key hashes to, and the halves share their segment
//! files through a rebalance and a DROP TABLE. The suite starts and kills its own aggregators.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use tokio_postgres::SimpleQueryMessage;

use crate::common::*;
use crate::l5a::in_doubt;

/// A runs the rebalance, B carries the load, C stays idle with the map from before.
pub const A: &str = "127.0.0.1:5433";
pub const B: &str = "127.0.0.1:5434";
pub const C: &str = "127.0.0.1:5435";
const BOUND: Duration = Duration::from_secs(60);
pub const ACCOUNTS: i64 = 1000;
pub const BALANCE: i64 = 100;
const LOG_ROWS: i64 = 1000;
const COL_ROWS: i64 = 8000;
const REGIONS: i64 = 20;
/// Where the rows the load inserts into col start.
const LOADED: i64 = 100_001;
/// What clients retry: a partition moved or a serialization failure, a deadlock between transfers.
const RETRY: [&str; 2] = ["40001", "40P01"];
/// How long `hold` keeps each transaction open, and how many hold at once.
const HELD: Duration = Duration::from_secs(1);
const HOLDERS: i64 = 4;
/// The indexes every partition schema has: the primary keys (col's on its key table, D8), and the
/// one CREATE INDEX named.
const INDEXES: &str =
    "acct_pkey,col_pkey,gen_pkey,keyed_pkey,log_note_idx,rb_feel_pkey,sw_next_pkey,sw_pkey";

pub async fn checks(bin: &str, out: &str) -> Result<()> {
    let leaves: Vec<String> = std::env::var("STRATA_LEAVES")?
        .split(',')
        .map(str::to_owned)
        .collect();
    ensure!(
        leaves.len() == 3,
        "STRATA_LEAVES must list three leaves, not {}",
        leaves.len()
    );
    let peers = std::env::var("STRATA_LEAF_PEERS")
        .ok()
        .map(|p| p.split(',').map(str::to_owned).collect());
    let mut suite = Suite {
        bin: bin.to_owned(),
        out: PathBuf::from(out),
        starts: 0,
        leaves,
        peers,
        report: Report::default(),
    };
    suite.setup().await?;
    suite.added().await?;
    let r = suite.cut_off().await;
    suite.report.detail(
        "a rebalance cut off after its copy leaves the map as it was, its subscription and copy \
         behind",
        r,
    );
    // B and C look for the replication of moves every second, and find A's while it pauses
    // after each copy: they must leave it be.
    let long = [
        ("STRATA_FLUSH_INTERVAL_MS", "3600000"),
        ("STRATA_MOVE_CLEANUP_INTERVAL_MS", "1000"),
    ];
    let c = suite.start(C, &long).await?;
    let b = suite.start(B, &long).await?;
    let a = suite
        .start(A, &[("STRATA_PAUSEPOINT", "rebalance_copied")])
        .await?;
    suite.under_load(&a).await?;
    let r = (|| {
        let (b, c) = (b.log()?, c.log()?);
        let left = "it is left to that";
        ensure!(
            b.contains(left) || c.contains(left),
            "neither B nor C found the moves' replication while A paused"
        );
        Ok(String::new())
    })();
    suite.report.detail(
        "aggregators looking for what moves left behind find the rebalance's own while it runs, \
         and leave it be",
        r,
    );
    drop((a, b, c));
    suite.restarted().await?;
    suite.removed().await?;
    suite.split().await?;
    let r = no_panics(&suite.out);
    suite.report.detail("no aggregator panicked", r);
    let r = no_warnings(&suite.out);
    suite
        .report
        .detail("no aggregator logged a warning or an error", r);
    suite.report.finish()
}

struct Suite {
    bin: String,
    out: PathBuf,
    starts: usize,
    leaves: Vec<String>,
    peers: Option<Vec<String>>,
    report: Report,
}

/// What one client of the load did.
#[derive(Default)]
pub struct Load {
    pub done: u64,
    pub retried: u64,
    pub failures: Vec<String>,
}

impl Load {
    fn failed(&mut self, e: &tokio_postgres::Error) {
        match e.code() {
            Some(code) if RETRY.contains(&code.code()) => self.retried += 1,
            _ => self.failures.push(message(e)),
        }
    }
}

impl Suite {
    async fn start(&mut self, listen: &str, env: &[(&str, &str)]) -> Result<Aggregator> {
        self.starts += 1;
        let name = match listen {
            A => "a",
            B => "b",
            _ => "c",
        };
        let log = self
            .out
            .join(format!("{:02}-{name}-aggregator.log", self.starts));
        // The first two leaves, unless `env` says: the third is one ADD LEAF added, which they
        // find in meta.
        let two = self.leaves[..2].join(",");
        let two_peers = self.peers.as_ref().map(|p| p[..2].join(","));
        let mut env = env.to_vec();
        env.push(("STRATA_LISTEN", listen));
        if !env.iter().any(|(k, _)| *k == "STRATA_LEAVES") {
            env.push(("STRATA_LEAVES", &two));
            if let Some(peers) = &two_peers {
                env.push(("STRATA_LEAF_PEERS", peers));
            }
        }
        Aggregator::start(&self.bin, log, &env).await
    }

    /// A boots on the first two leaves alone, which then host the partitions, and creates a
    /// table of each kind: rowstore with a primary key, rowstore without one and with a shard key
    /// of two columns (with an index Postgres names and one dropped again), columnstore with a
    /// primary key, whose key table moves with each partition, flushed into segments, and a reference table without a primary key, which the moves copy with each
    /// partition.
    async fn setup(&mut self) -> Result<()> {
        let a = self.start(A, &[]).await?;
        let client = connect(&dsn(A)).await?;
        for sql in [
            "CREATE TABLE acct (id bigint PRIMARY KEY, balance bigint NOT NULL) \
             WITH (shard_key = 'id')"
                .to_owned(),
            "CREATE TABLE log (id bigint NOT NULL, part int NOT NULL, note text NOT NULL) \
             WITH (shard_key = 'id, part')"
                .to_owned(),
            "CREATE INDEX ON log (note)".to_owned(),
            "CREATE INDEX log_dropped ON log (id, note)".to_owned(),
            "DROP INDEX log_dropped".to_owned(),
            // After its index: a rebalance runs the table's DDL, ALTER TABLE included, before.
            "ALTER TABLE log ADD COLUMN tag text DEFAULT 'old'".to_owned(),
            "CREATE TABLE col (id bigint PRIMARY KEY, v bigint NOT NULL) \
             WITH (shard_key = 'id', storage = 'columnstore')"
                .to_owned(),
            "CREATE REFERENCE TABLE region (id int NOT NULL, name text NOT NULL)".to_owned(),
            format!(
                "INSERT INTO region SELECT value, 'r' || value FROM generate_series(1, {REGIONS}) AS value"
            ),
            format!(
                "INSERT INTO acct SELECT value, {BALANCE} FROM generate_series(1, {ACCOUNTS}) AS value"
            ),
            format!(
                "INSERT INTO log (id, part, note) SELECT value, value % 3, 'new' \
                 FROM generate_series(1, {LOG_ROWS}) AS value"
            ),
            format!(
                "INSERT INTO col SELECT value AS id, value AS v FROM generate_series(1, {COL_ROWS}) AS value"
            ),
        ] {
            exec(&client, &sql).await?;
        }
        self.flushed("col").await?;
        // Segments from before: w is missing from their files (Column::missing), and the moved
        // partitions must number their columns as the others do, attnum 3 dropped.
        for sql in [
            "ALTER TABLE col ADD COLUMN gone int, ADD COLUMN w bigint NOT NULL DEFAULT 5",
            "ALTER TABLE col DROP COLUMN gone",
        ] {
            exec(&client, sql).await?;
        }
        // A rebalance and a split replay each table's DDL history in a fresh schema (D64), where
        // a name a table had is one another table has now: sw and sw_next swapped in a block,
        // and ck, renamed with its key table. gen's b is computed on the leaves, and so again by
        // the INSERTs that copy its rows.
        for sql in [
            "CREATE TABLE sw (id bigint PRIMARY KEY, v text NOT NULL) WITH (shard_key = 'id')",
            "CREATE TABLE sw_next (id bigint PRIMARY KEY, v text NOT NULL) WITH (shard_key = 'id')",
            "INSERT INTO sw SELECT value, 'old' FROM generate_series(1, 300) AS value",
            "INSERT INTO sw_next SELECT value, 'new' FROM generate_series(1, 300) AS value",
            "BEGIN; ALTER TABLE sw RENAME TO sw_tmp; ALTER TABLE sw_next RENAME TO sw; \
             ALTER TABLE sw_tmp RENAME TO sw_next; COMMIT",
            "ALTER TABLE sw_next ALTER COLUMN v TYPE varchar(8)",
            "CREATE TABLE ck (id bigint PRIMARY KEY, v bigint NOT NULL) \
             WITH (shard_key = 'id', storage = 'columnstore')",
            "INSERT INTO ck SELECT value AS id, value AS v FROM generate_series(1, 8000) AS value",
        ] {
            exec(&client, sql).await?;
        }
        self.flushed("ck").await?;
        for sql in [
            "ALTER TABLE ck RENAME TO keyed",
            "ALTER TABLE keyed RENAME CONSTRAINT ck_pkey TO keyed_pkey",
            "CREATE TABLE gen (id bigint PRIMARY KEY, a bigint NOT NULL, \
             b bigint GENERATED ALWAYS AS (a * 2) STORED) WITH (shard_key = 'id')",
            "INSERT INTO gen (id, a) SELECT value AS id, value AS a FROM generate_series(1, 300) AS value",
            // A rebalance and a split replay the types too, a dropped one included, before the
            // tables, with the labels as they are now (meta::catalog_ddl).
            "CREATE TYPE rb_gone AS ENUM ('x')",
            "CREATE TYPE rb_mood AS ENUM ('sad', 'ok')",
            "ALTER TYPE rb_mood ADD VALUE 'meh' BEFORE 'ok'",
            "DROP TYPE rb_gone",
            "ALTER TYPE rb_mood RENAME VALUE 'sad' TO 'blue'",
            // An enum column's rows hold order keys on the leaves (enums.rs), which move as
            // they are.
            "CREATE TABLE rb_feel (id bigint PRIMARY KEY, m rb_mood) WITH (shard_key = 'id')",
            "INSERT INTO rb_feel SELECT value, (ARRAY['blue', 'meh', 'ok'])[value % 3 + 1]::rb_mood \
             FROM generate_series(1, 300) AS value",
            // inet and cidr keys hash as strata holds them; a split reads the leaves' text of
            // them (rebalance.rs move_rows).
            "CREATE TABLE rb_net (k inet NOT NULL, n int NOT NULL) WITH (shard_key = 'k')",
            "INSERT INTO rb_net SELECT ('10.' || (value / 256) || '.' || (value % 256) || '.1/' \
             || (8 + value % 25))::inet, value FROM generate_series(1, 300) AS value",
            "CREATE TABLE rb_rnet (k cidr NOT NULL, n int NOT NULL) WITH (shard_key = 'k')",
            "INSERT INTO rb_rnet SELECT ('10.' || (value / 256) || '.' || (value % 256) || '.0/24')::cidr, \
             value FROM generate_series(1, 300) AS value",
            "CREATE TABLE rb_cnet (k cidr NOT NULL, n int NOT NULL) \
             WITH (shard_key = 'k', storage = 'columnstore')",
            "INSERT INTO rb_cnet SELECT ('10.' || (value / 256) || '.' || (value % 256) || '.0/24')::cidr, \
             value FROM generate_series(1, 300) AS value",
            // Past FLUSH_ROWS in every partition, so that the flush moves every row into
            // segments; the checks read the 300 above (n <= 300).
            "INSERT INTO rb_cnet SELECT ('11.' || (value / 256) || '.' || (value % 256) || '.0/24')::cidr, \
             1000 + value FROM generate_series(1, 8000) AS value",
        ] {
            exec(&client, sql).await?;
        }
        self.flushed("rb_cnet").await?;
        drop(a);
        Ok(())
    }

    /// ADD LEAF through A adds the third leaf, as the first is set up at its own address, with
    /// PEER and WORKER where the leaves have those; C, running since before, connects to it
    /// without a restart, and B, started after, from boot.
    async fn added(&mut self) -> Result<()> {
        // Without compaction, whose GC would also find the leaf: the resolver's pass does.
        let c = self
            .start(C, &[("STRATA_COMPACT_INTERVAL_MS", "3600000")])
            .await?;
        scalar(&connect(&dsn(C)).await?, "SELECT count(*) FROM acct").await?;
        let a = self.start(A, &[]).await?;
        let (host, port) = address(&self.leaves[2])
            .rsplit_once(':')
            .map(|(h, p)| (h.to_owned(), p.to_owned()))
            .context("host:port")?;
        let bare = format!("ADD LEAF '{host}':{port}");
        let peer = self
            .peers
            .as_ref()
            .map(|p| format!(" PEER '{}'", address(&p[2])))
            .unwrap_or_default();
        let worker = std::env::var("STRATA_WORKERS")
            .ok()
            .and_then(|w| w.split(',').nth(2).map(|w| format!(" WORKER '{w}'")))
            .unwrap_or_default();
        let r = async {
            if !peer.is_empty() {
                refusal(A, &format!("{bare}{worker}"), "42601", "with PEER").await?;
            }
            if worker.is_empty() {
                let bogus = format!("{bare}{peer} WORKER 'nowhere':1");
                refusal(A, &bogus, "42601", "takes no WORKER").await?;
            } else {
                refusal(A, &format!("{bare}{peer}"), "42601", "with WORKER").await?;
            }
            // With SingleStore's account, which is the first leaf's here (6k).
            let added = format!("ADD LEAF postgres@'{host}':{port}{peer}{worker}");
            exec(&connect(&dsn(A)).await?, &added).await?;
            refusal(A, &bare, "42710", "not removed").await?;
            let meta = connect(&meta()?).await?;
            let row = first_row(
                &meta,
                "SELECT dsn, peer, count(*) OVER () FROM strata_leaves",
            )
            .await?;
            ensure!(
                address(&row[0]) == address(&self.leaves[2]) && row[2] == "1",
                "strata_leaves holds {row:?}"
            );
            // The suite's maps name the leaf as meta does.
            self.leaves[2] = row[0].clone();
            if let Some(peers) = &mut self.peers {
                peers[2] = row[1].clone();
            }
            let hosted = scalar(
                &connect_leaves().await?[2],
                "SELECT count(*) FROM strata.hosted",
            )
            .await?;
            ensure!(hosted == "0", "the new leaf hosts {hosted} partitions");
            wait_until(
                Duration::from_secs(10),
                "C to connect to the new leaf",
                || async { Ok(c.log()?.contains("connected to a leaf ADD LEAF added")) },
            )
            .await?;
            let b = self.start(B, &[]).await?;
            ensure!(
                b.log()?.contains("leaves=3"),
                "B, started with two leaves in STRATA_LEAVES, does not list three"
            );
            drop(b);
            // Listed in STRATA_LEAVES as meta spells it, the leaf is one leaf, not two.
            let all = self.leaves.join(",");
            let mut env = vec![("STRATA_LEAVES", all.as_str())];
            let peers = self.peers.as_ref().map(|p| p.join(","));
            if let Some(peers) = &peers {
                env.push(("STRATA_LEAF_PEERS", peers.as_str()));
            }
            let b = self.start(B, &env).await?;
            ensure!(
                b.log()?.contains("leaves=3"),
                "B, started with the three leaves in STRATA_LEAVES, does not list three"
            );
            Ok(format!("{bare}{peer}{worker}"))
        }
        .await;
        self.report.detail(
            "ADD LEAF adds a leaf online: aggregators running connect to it, new ones from meta; \
             without its PEER or WORKER, or with a WORKER the leaves lack, 42601; again, 42710",
            r,
        );
        drop((a, c));
        Ok(())
    }

    /// A dies right after the first move's copy: the map stays, and the subscription that feeds
    /// the copy keeps running until the next rebalance cleans up.
    async fn cut_off(&mut self) -> Result<String> {
        let a = self
            .start(A, &[("STRATA_FAILPOINT", "rebalance_copied")])
            .await?;
        let before = map(&self.leaves).await?;
        let client = connect(&dsn(A)).await?;
        let rebalance =
            tokio::spawn(async move { client.simple_query("REBALANCE PARTITIONS").await });
        wait_until(BOUND, "A to reach its failpoint", || async {
            Ok(a.log()?.contains("failpoint reached"))
        })
        .await?;
        ensure!(!a.wait()?.success(), "A exited cleanly at its failpoint");
        ensure!(
            rebalance.await?.is_err(),
            "the client saw the rebalance succeed"
        );
        ensure!(map(&self.leaves).await? == before, "the map changed");
        let new = &connect_leaves().await?[2];
        let subscriptions = column(
            new,
            "SELECT subname FROM pg_subscription WHERE subname LIKE 'strata\\_move\\_%'",
        )
        .await?;
        let copies = column(
            new,
            "SELECT nspname FROM pg_namespace WHERE nspname ~ '^p[0-9]+$'",
        )
        .await?;
        ensure!(
            subscriptions.len() == 1 && copies.len() == 1,
            "the new leaf has subscriptions {subscriptions:?} and partition schemas {copies:?}"
        );
        let found = format!(
            "{} and {} left on the new leaf",
            subscriptions[0], copies[0]
        );
        let r = self.tidied(&copies).await;
        self.report.detail(
            "an aggregator starting drops the subscription, publication and slot the cut-off \
             rebalance left, and leaves its copy to the next rebalance",
            r,
        );
        Ok(found)
    }

    /// C, started after A died mid-move, drops the move's replication at once; the copy stays.
    async fn tidied(&mut self, copies: &[String]) -> Result<String> {
        let c = self.start(C, &[]).await?;
        let started = Instant::now();
        let leaves = connect_leaves().await?;
        wait_until(
            BOUND,
            "C to drop the cut-off move's replication",
            || async {
                let mut left = 0;
                for leaf in &leaves {
                    left += parse::<i64>(
                        &scalar(
                            leaf,
                            "SELECT (SELECT count(*) FROM pg_subscription \
                         WHERE subname LIKE 'strata\\_move\\_%') \
                         + (SELECT count(*) FROM pg_publication \
                         WHERE pubname LIKE 'strata\\_move\\_%') \
                         + (SELECT count(*) FROM pg_replication_slots \
                         WHERE slot_name LIKE 'strata\\_move\\_%')",
                        )
                        .await?,
                    )?;
                }
                Ok(left == 0)
            },
        )
        .await?;
        let took = started.elapsed();
        ensure!(
            c.log()?
                .contains("dropped the replication left by moves cut off"),
            "C's log does not say it dropped the replication"
        );
        let still = column(
            &leaves[2],
            "SELECT nspname FROM pg_namespace WHERE nspname ~ '^p[0-9]+$'",
        )
        .await?;
        ensure!(
            still == copies,
            "the new leaf's partition schemas are {still:?}, were {copies:?}"
        );
        drop(c);
        Ok(secs(took))
    }

    /// REBALANCE PARTITIONS through A, which pauses after each copy, while A and B transfer
    /// between accounts in transaction blocks, both read the accounts' total, and B inserts into
    /// col. During the first pause, B's DDL is refused and B deletes and updates rows of the
    /// table without a primary key, which reach the copy through REPLICA IDENTITY FULL.
    async fn under_load(&mut self, a: &Aggregator) -> Result<()> {
        let stop = Arc::new(AtomicBool::new(false));
        let transfers = [A, B].map(|listen| tokio::spawn(transfer(listen, stop.clone())));
        let want = [ACCOUNTS.to_string(), (ACCOUNTS * BALANCE).to_string()];
        let readers = [A, B].map(|listen| tokio::spawn(read(listen, want.clone(), stop.clone())));
        let inserts = tokio::spawn(insert(B, LOADED, stop.clone()));
        let client = connect(&dsn(A)).await?;
        let started = Instant::now();
        let rebalance = tokio::spawn(async move {
            let moved = affected(&client, "REBALANCE PARTITIONS").await;
            (moved, started.elapsed())
        });

        let paused = wait_until(BOUND, "A to pause after its first copy", || async {
            Ok(a.log()?.contains("pausepoint reached"))
        })
        .await;
        let r = async {
            paused?;
            let message = refusal(
                B,
                "CREATE TABLE late (id bigint PRIMARY KEY) WITH (shard_key = 'id')",
                "55006",
                "BACKUP or RESTORE is running",
            )
            .await?;
            refusal(
                B,
                "CREATE INDEX ON acct (balance)",
                "55006",
                "BACKUP or RESTORE is running",
            )
            .await?;
            Ok(message)
        }
        .await;
        self.report.detail(
            "DDL through another aggregator is refused while partitions move",
            r,
        );
        let changed = async {
            // Replicated without an index: a reference table has no shard key to make one of.
            retried(B, "UPDATE region SET name = 'moved' WHERE id % 2 = 0").await?;
            retried(B, "DELETE FROM log WHERE id % 10 = 0").await?;
            retried(B, "UPDATE log SET note = 'updated' WHERE id % 10 = 1").await
        }
        .await;

        let (moved, took) = rebalance.await?;
        // Past the end, so B's statements meet the map they knew last.
        tokio::time::sleep(Duration::from_secs(2)).await;
        stop.store(true, Ordering::Relaxed);
        let mut loads = Vec::new();
        for (what, task) in transfers
            .into_iter()
            .map(|t| ("transfers", t))
            .chain(readers.into_iter().map(|t| ("reads", t)))
        {
            loads.push((what, task.await??));
        }
        let (load, rows) = inserts.await??;
        loads.push(("inserts", load));

        let r = async {
            let moved = moved?;
            let map = map(&self.leaves).await?;
            let mut hosted = [0; 3];
            for &leaf in &map {
                hosted[leaf] += 1;
            }
            ensure!(
                moved == 2 && hosted == [3, 3, 2],
                "REBALANCE reported {moved} moves; the leaves host {hosted:?} partitions"
            );
            Ok(secs(took))
        }
        .await;
        self.report.detail(
            "REBALANCE PARTITIONS moves 2 partitions onto the new leaf, which leaves the leaves \
             3, 3 and 2",
            r,
        );
        let r = (|| {
            let mut detail = Vec::new();
            for (what, load) in &loads {
                ensure!(
                    load.failures.is_empty(),
                    "{what}: {}",
                    load.failures.join("; ")
                );
                ensure!(load.done > 0, "no {what} went through during the rebalance");
                detail.push(format!("{} {what} ({} retried)", load.done, load.retried));
            }
            Ok(detail.join(", "))
        })();
        self.report.detail(
            "clients go on through the rebalance: reads across leaves always see the accounts' \
             total, and writes routed with the old map fail with 40001 and are retried",
            r,
        );
        let r = async {
            changed?;
            self.totals(a, rows).await
        }
        .await;
        self.report.detail(
            "every transfer, insert, update and delete made during the moves is there, read \
             through A and B",
            r,
        );
        let r = self.placement().await;
        self.report.detail(
            "each partition's schema, rows, segments and hosted mark are on the leaf the map \
             names and nowhere else",
            r,
        );
        let r = self.leftovers().await;
        self.report.detail(
            "nothing of the moves or of the cut-off one is left: publications, subscriptions, \
             slots, marks, temporary indexes, prepared transactions; the moved partitions have \
             the indexes the others have",
            r,
        );
        let r = self.types_replayed().await;
        self.report.detail(
            "the moved partitions have the types, as meta has their labels, a dropped one not",
            r,
        );
        let r = renamed(A).await;
        self.report.detail(
            "tables renamed, swapped in a block and retyped, a columnstore table renamed with its \
             key table, and generated columns move with their rows and keys",
            r,
        );
        let r = stale().await;
        self.report.detail(
            "C, idle with the map from before: its INSERT fails with 40001 before writing, and \
             the retry succeeds",
            r,
        );
        let r = self.ddl_after().await;
        self.report.detail(
            "DDL after the rebalance runs on the new leaf as on the others",
            r,
        );
        Ok(())
    }

    /// Hot rows of `table`, on the leaf meta's map names for each partition.
    async fn hot(&self, table: &str) -> Result<i64> {
        let map = map(&self.leaves).await?;
        let leaves = connect_leaves().await?;
        let mut n = 0;
        for (p, &leaf) in map.iter().enumerate() {
            let sql = format!("SELECT count(*) FROM p{p}.{table}");
            n += parse::<i64>(&scalar(&leaves[leaf], &sql).await?)?;
        }
        Ok(n)
    }

    async fn flushed(&self, table: &str) -> Result<()> {
        wait_until(BOUND, &format!("{table} to be flushed"), || async {
            Ok(self.hot(table).await? == 0)
        })
        .await
    }

    /// `rows` is what the load inserted into col. As many again as setup inserted follow, past the
    /// flush threshold in every partition: A, the only flusher running, must flush the moved ones
    /// on the new leaf.
    async fn totals(&self, a: &Aggregator, rows: i64) -> Result<String> {
        let more = format!(
            "INSERT INTO col (id, v) SELECT value AS id, value AS v FROM generate_series({}, {}) AS value",
            LOADED + rows,
            LOADED + rows + COL_ROWS - 1
        );
        exec(&connect(&dsn(A)).await?, &more).await?;
        let detail = format!("{rows} rows inserted into col during the moves");
        let rows = rows + COL_ROWS;
        let map = map(&self.leaves).await?;
        let moved: Vec<usize> = (0..map.len()).filter(|&p| map[p] == 2).collect();
        wait_until(BOUND, "A to flush the moved partitions", || async {
            let log = a.log()?;
            Ok(moved.iter().all(|p| {
                log.split_once(&format!("partition moved partition={p} "))
                    .is_some_and(|(_, after)| {
                        after.contains(&format!(" flush table=col partition={p} "))
                    })
            }))
        })
        .await?;
        let col = [
            (COL_ROWS + rows).to_string(),
            (COL_ROWS * (COL_ROWS + 1) / 2 + rows * (LOADED - 1) + rows * (rows + 1) / 2)
                .to_string(),
        ];
        for listen in [A, B] {
            let client = connect(&dsn(listen)).await?;
            let checks = [
                (
                    "SELECT count(*), sum(balance) FROM acct",
                    [ACCOUNTS.to_string(), (ACCOUNTS * BALANCE).to_string()],
                ),
                ("SELECT count(*), sum(v) FROM col", col.clone()),
                // ALTER TABLE's DEFAULTs, in rows from before and after them.
                (
                    "SELECT count(*), count(*) FILTER (WHERE w = 5) FROM col",
                    [col[0].clone(), col[0].clone()],
                ),
                (
                    "SELECT count(*), count(*) FILTER (WHERE tag = 'old') FROM log",
                    [
                        (LOG_ROWS * 9 / 10).to_string(),
                        (LOG_ROWS * 9 / 10).to_string(),
                    ],
                ),
                (
                    "SELECT count(*), sum(CASE WHEN note = 'updated' THEN 1 ELSE 0 END) FROM log",
                    [(LOG_ROWS * 9 / 10).to_string(), (LOG_ROWS / 10).to_string()],
                ),
            ];
            for (sql, want) in checks {
                let got = first_row(&client, sql).await?;
                ensure!(
                    got == want,
                    "{sql} through {listen}: {got:?}, want {want:?}"
                );
            }
        }
        // col's keys (D8) moved with its partitions: each row has its key on its partition's
        // leaf, and an INSERT of an id col holds is refused, in the moved partitions too. Ids 1
        // to 64 reach every partition.
        let leaves = connect_leaves().await?;
        let mut keys = 0;
        for (p, &home) in map.iter().enumerate() {
            let sql = format!("SELECT count(*) FROM p{p}.\"col:col_pkey\"");
            keys += parse::<i64>(&scalar(&leaves[home], &sql).await?)?;
        }
        ensure!(
            keys == COL_ROWS + rows,
            "col's key tables hold {keys} keys for {} rows",
            COL_ROWS + rows
        );
        let client = connect(&dsn(A)).await?;
        for id in 1..=64 {
            let sql = format!("INSERT INTO col (id, v) VALUES ({id}, 0)");
            match client.simple_query(&sql).await {
                Ok(_) => bail!("col took id {id} twice"),
                Err(e) => ensure!(e.code().map(|c| c.code()) == Some("23505"), "{sql}: {e}"),
            }
        }
        Ok(detail)
    }

    async fn placement(&self) -> Result<String> {
        let map = map(&self.leaves).await?;
        let leaves = connect_leaves().await?;
        let mut accounts = 0;
        for (p, &home) in map.iter().enumerate() {
            for (i, leaf) in leaves.iter().enumerate() {
                let row = first_row(
                    leaf,
                    &format!(
                        "SELECT (SELECT count(*) FROM pg_namespace WHERE nspname = 'p{p}'), \
                         (SELECT count(*) FROM strata.hosted WHERE partition = {p} AND hosted), \
                         (SELECT count(*) FROM strata.segments WHERE partition = {p})"
                    ),
                )
                .await?;
                let segments: i64 = parse(&row[2])?;
                if i == home {
                    ensure!(
                        row[0] == "1" && row[1] == "1" && segments > 0,
                        "leaf {i} hosts partition {p}: (schema, hosted, segments) {row:?}"
                    );
                } else {
                    ensure!(
                        row == ["0", "0", "0"],
                        "leaf {i} keeps partition {p} (schema, hosted, segments) {row:?}; it is \
                         on leaf {home}"
                    );
                }
            }
            let sql = format!("SELECT count(*) FROM p{p}.acct");
            accounts += parse::<i64>(&scalar(&leaves[home], &sql).await?)?;
            // Every copy of the reference table, those the moves brought too, has every row with
            // the UPDATE made while they moved.
            let sql =
                format!("SELECT count(*), count(*) FILTER (WHERE name = 'moved') FROM p{p}.region");
            let row = first_row(&leaves[home], &sql).await?;
            let want = [REGIONS.to_string(), (REGIONS / 2).to_string()];
            ensure!(
                row == want,
                "partition {p}'s copy of region has (rows, moved) {row:?}, want {want:?}"
            );
        }
        ensure!(
            accounts == ACCOUNTS,
            "the partitions' leaves hold {accounts} accounts"
        );
        // The new leaf numbers its segments past the ones the copies brought: ids name the files.
        let row = first_row(
            &leaves[2],
            "SELECT (SELECT last_value FROM strata.segment_id), \
             (SELECT coalesce(max(id), 0) FROM strata.segments)",
        )
        .await?;
        ensure!(
            parse::<i64>(&row[0])? >= parse::<i64>(&row[1])?,
            "the new leaf's segment_id is at {} under segment {}",
            row[0],
            row[1]
        );
        segments_present().await
    }

    async fn leftovers(&self) -> Result<String> {
        let map = map(&self.leaves).await?;
        let leaves = connect_leaves().await?;
        for (i, leaf) in leaves.iter().enumerate() {
            let row = first_row(
                leaf,
                "SELECT (SELECT count(*) FROM pg_publication WHERE pubname LIKE 'strata\\_move\\_%'), \
                 (SELECT count(*) FROM pg_subscription WHERE subname LIKE 'strata\\_move\\_%'), \
                 (SELECT count(*) FROM pg_replication_slots), \
                 (SELECT count(*) FROM strata.moves), \
                 (SELECT count(*) FROM pg_class WHERE relkind = 'i' \
                  AND relname LIKE 'strata\\_move\\_%')",
            )
            .await?;
            ensure!(
                row.iter().all(|n| n == "0"),
                "leaf {i} keeps (publications, subscriptions, slots, marks, temporary indexes) \
                 {row:?}"
            );
        }
        let (prepared, decided) = in_doubt().await?;
        ensure!(
            prepared == 0 && decided == 0,
            "{prepared} prepared transactions and {decided} commit records remain"
        );
        for (p, &home) in map.iter().enumerate() {
            let indexes = scalar(
                &leaves[home],
                &format!(
                    "SELECT string_agg(indexname, ',' ORDER BY indexname) FROM pg_indexes \
                     WHERE schemaname = 'p{p}'"
                ),
            )
            .await?;
            ensure!(
                indexes == INDEXES,
                "partition {p} has the indexes {indexes}, want {INDEXES}"
            );
            // Segments know columns by attnum (D31): a moved partition must have the same ones.
            let columns = scalar(
                &leaves[home],
                &format!(
                    "SELECT string_agg(attrelid::regclass::text || '.' || attnum || attname, ',' \
                     ORDER BY attrelid::regclass::text, attnum) FROM pg_attribute \
                     WHERE attrelid IN ('p{p}.col'::regclass, 'p{p}.log'::regclass) \
                     AND attnum > 0 AND NOT attisdropped"
                ),
            )
            .await?;
            let want = format!(
                "p{p}.col.1id,p{p}.col.2v,p{p}.col.4w,p{p}.log.1id,p{p}.log.2part,p{p}.log.3note,\
                 p{p}.log.4tag"
            );
            ensure!(
                columns == want,
                "partition {p} has the columns {columns}, want {want}"
            );
        }
        Ok(String::new())
    }

    /// Every partition's schema, on the leaf the map has, has rb_mood's domain over text, and no
    /// other type; rb_feel's values read as before, each label in its place.
    async fn types_replayed(&self) -> Result<String> {
        let map = map(&self.leaves).await?;
        let leaves = connect_leaves().await?;
        let meta = connect(&meta()?).await?;
        let oid = scalar(&meta, "SELECT oid FROM strata_types WHERE name = 'rb_mood'").await?;
        for (p, &home) in map.iter().enumerate() {
            let row = first_row(
                &leaves[home],
                &format!(
                    "SELECT string_agg(t.typname || ':' || t.typbasetype::regtype::text, ';') \
                     FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace \
                     WHERE n.nspname = 'p{p}' AND t.typtype IN ('d', 'e')"
                ),
            )
            .await?;
            let want = format!("enum {oid}:text");
            ensure!(
                row == [want.clone()],
                "partition {p} has the types {row:?}, want {want}"
            );
        }
        let moods = column(
            &connect(&dsn(A)).await?,
            "SELECT m || ':' || count(*) FROM rb_feel GROUP BY m ORDER BY m",
        )
        .await?;
        ensure!(
            moods == ["blue:100", "meh:100", "ok:100"],
            "rb_feel reads {moods:?}"
        );
        Ok(format!("{} partitions", map.len()))
    }

    async fn ddl_after(&self) -> Result<String> {
        let via_b = connect(&dsn(B)).await?;
        exec(
            &via_b,
            "CREATE TABLE late (id bigint PRIMARY KEY) WITH (shard_key = 'id')",
        )
        .await?;
        exec(
            &via_b,
            "INSERT INTO late SELECT value FROM generate_series(1, 100) AS value",
        )
        .await?;
        let n = scalar(&connect(&dsn(C)).await?, "SELECT count(*) FROM late").await?;
        ensure!(n == "100", "late holds {n} rows through C");
        let map = map(&self.leaves).await?;
        let leaves = connect_leaves().await?;
        let mut rows = 0;
        for (p, &home) in map.iter().enumerate() {
            let sql = format!("SELECT count(*) FROM p{p}.late");
            rows += parse::<i64>(&scalar(&leaves[home], &sql).await?)?;
        }
        ensure!(rows == 100, "the partitions hold {rows} rows of late");
        exec(&via_b, "DROP TABLE late").await?;
        absent(&self.leaves, "late").await
    }

    /// Everything as it was after a restart, and a balanced cluster has nothing to move. The
    /// statement runs outside transaction blocks, and through the simple protocol only.
    async fn restarted(&mut self) -> Result<()> {
        let a = self.start(A, &[]).await?;
        let client = connect(&dsn(A)).await?;
        let r = async {
            let row = first_row(&client, "SELECT count(*), sum(balance) FROM acct").await?;
            let want = [
                (ACCOUNTS + 100).to_string(),
                (ACCOUNTS * BALANCE).to_string(),
            ];
            ensure!(row == want, "acct reads {row:?}, want {want:?}");
            let moved = affected(&client, "REBALANCE PARTITIONS").await?;
            ensure!(moved == 0, "a balanced cluster moved {moved} partitions");
            Ok(String::new())
        }
        .await;
        self.report.detail(
            "after a restart the data is as it was, and REBALANCE PARTITIONS moves nothing",
            r,
        );
        let r = async {
            exec(&client, "BEGIN").await?;
            let code = match client.simple_query("REBALANCE PARTITIONS").await {
                Ok(_) => bail!("REBALANCE PARTITIONS ran in a block"),
                Err(e) => e.code().map(|c| c.code().to_owned()),
            };
            exec(&client, "ROLLBACK").await?;
            ensure!(code.as_deref() == Some("25001"), "in a block: {code:?}");
            let moved = client.execute("REBALANCE PARTITIONS", &[]).await?;
            ensure!(
                moved == 0,
                "through Execute, a balanced cluster moved {moved}"
            );
            Ok(String::new())
        }
        .await;
        self.report.detail(
            "REBALANCE PARTITIONS in a block fails with 25001, and runs through the extended \
             protocol",
            r,
        );
        let r = self.targeted(&client).await;
        self.report.detail(
            "REBALANCE PARTITIONS n TO 'host':port moves the partition there and back, through \
             Execute with the leaf bound and through the simple protocol; the data stays whole",
            r,
        );
        drop(a);
        Ok(())
    }

    /// A partition of the first leaf moves to the third, named by a parameter, and back, named in
    /// the text; a plain REBALANCE PARTITIONS in between finds the leaves balanced (3, 2, 3).
    async fn targeted(&self, client: &tokio_postgres::Client) -> Result<String> {
        let before = map(&self.leaves).await?;
        let p = (0..before.len())
            .rev()
            .find(|&p| before[p] == 0)
            .context("the first leaf hosts no partition")?;
        let moved = client
            .execute(
                &format!("REBALANCE PARTITIONS {p} TO $1"),
                &[&address(&self.leaves[2])],
            )
            .await?;
        let there = map(&self.leaves).await?;
        ensure!(
            moved == 1 && there[p] == 2,
            "REBALANCE PARTITIONS {p} TO the third leaf moved {moved}; the map is {there:?}"
        );
        let balanced = affected(client, "REBALANCE PARTITIONS").await?;
        ensure!(balanced == 0, "then REBALANCE PARTITIONS moved {balanced}");
        let row = first_row(client, "SELECT count(*), sum(balance) FROM acct").await?;
        let want = [
            (ACCOUNTS + 100).to_string(),
            (ACCOUNTS * BALANCE).to_string(),
        ];
        ensure!(row == want, "acct reads {row:?}, want {want:?}");
        let (host, port) = address(&self.leaves[0])
            .rsplit_once(':')
            .map(|(h, p)| (h.to_owned(), p.to_owned()))
            .context("host:port")?;
        let back = affected(
            client,
            &format!("REBALANCE PARTITIONS {p} TO '{host}':{port}"),
        )
        .await?;
        let after = map(&self.leaves).await?;
        ensure!(
            back == 1 && after == before,
            "moving partition {p} back moved {back}; the map is {after:?}, was {before:?}"
        );
        let refused = refusal(
            A,
            &format!("REBALANCE PARTITIONS {} TO '{host}':{port}", before.len()),
            "22023",
            "no partition",
        )
        .await?;
        Ok(format!("partition {p}; {refused}"))
    }

    /// DROP LEAF of the leaf REMOVE LEAF emptied, through B; A finds it dropped from meta.
    async fn dropped(&self, leaf: &str) -> Result<String> {
        let first = address(&self.leaves[0]);
        refusal(
            B,
            &format!("DROP LEAF '{first}'"),
            "55000",
            "is not removed",
        )
        .await?;
        // What a move that failed leaves on the leaf it was going to: DROP LEAF drops it first.
        let gone = &connect_leaves().await?[2];
        exec(gone, "CREATE SCHEMA p0").await?;
        let client = connect(&dsn(B)).await?;
        exec(&client, &format!("DROP LEAF '{leaf}'")).await?;
        let copies = column(
            gone,
            "SELECT nspname FROM pg_namespace WHERE nspname ~ '^p[0-9]+$'",
        )
        .await?;
        ensure!(copies.is_empty(), "DROP LEAF left {copies:?}");
        let meta = connect(&meta()?).await?;
        let rows = first_row(
            &meta,
            &format!(
                "SELECT (SELECT count(*) FROM strata_dropped_leaves WHERE leaf = '{0}'), \
                 (SELECT count(*) FROM strata_removed_leaves WHERE leaf = '{0}')",
                self.leaves[2]
            ),
        )
        .await?;
        ensure!(rows == ["1", "0"], "dropped, removed: {rows:?}");
        refusal(B, &format!("DROP LEAF '{leaf}'"), "42704", "no leaf").await?;
        let again = affected(&client, "REBALANCE PARTITIONS").await?;
        ensure!(
            again == 0,
            "REBALANCE PARTITIONS moved {again} after DROP LEAF"
        );
        // A reads meta's leaves under the rebalance lock, before it plans.
        refusal(
            A,
            &format!("REBALANCE PARTITIONS 0 TO '{leaf}'"),
            "42704",
            "no leaf",
        )
        .await?;
        Ok(format!("{leaf} dropped"))
    }

    /// REMOVE LEAF empties the new leaf through A, which pauses with each switch's writers
    /// stopped. Meanwhile, through B, an UPDATE of the leaf's other partition goes through at once
    /// and one of the partition being switched waits for the switch. REBALANCE PARTITIONS then
    /// leaves the leaf empty, until ADD LEAF; then it refills it while writers hold every
    /// partition locked.
    async fn removed(&mut self) -> Result<()> {
        let b = self.start(B, &[]).await?;
        let a = self
            .start(A, &[("STRATA_PAUSEPOINT", "rebalance_stopped")])
            .await?;
        let leaf = address(&self.leaves[2]);
        let before = map(&self.leaves).await?;
        let on_leaf: Vec<usize> = (0..before.len()).filter(|&p| before[p] == 2).collect();
        let client = connect(&dsn(A)).await?;
        // As SingleStore spells it: the host quoted, the port not.
        let (host, port) = leaf.rsplit_once(':').context("host:port")?;
        let remove = format!("REMOVE LEAF '{host}':{port}");
        let removing = tokio::spawn(async move { affected(&client, &remove).await });

        let r = async {
            wait_until(BOUND, "A to pause with writers stopped", || async {
                Ok(a.log()?.contains("pausepoint reached"))
            })
            .await?;
            let log = a.log()?;
            let moving: usize = log
                .lines()
                .rev()
                .find_map(|l| {
                    l.split_once("moving partition partition=")?
                        .1
                        .split(' ')
                        .next()
                })
                .context("no `moving partition` line")?
                .parse()?;
            let other = *on_leaf
                .iter()
                .find(|&&p| p != moving)
                .with_context(|| format!("the new leaf hosts {on_leaf:?} alone"))?;
            let leaves = connect_leaves().await?;
            let id = |p: usize| {
                let leaves = &leaves;
                async move { scalar(&leaves[2], &format!("SELECT min(id) FROM p{p}.acct")).await }
            };
            let timed = |id: String| async move {
                let started = Instant::now();
                retried(
                    B,
                    &format!("UPDATE acct SET balance = balance WHERE id = {id}"),
                )
                .await?;
                anyhow::Ok(started.elapsed())
            };
            let (stays, moves) = tokio::join!(timed(id(other).await?), timed(id(moving).await?));
            let (stays, moves) = (stays?, moves?);
            ensure!(
                stays < Duration::from_secs(2) && moves > stays + Duration::from_secs(2),
                "partition {other} took {}, partition {moving}, the one switching, {}",
                secs(stays),
                secs(moves)
            );
            Ok(format!(
                "partition {other} took {}, partition {moving} {}",
                secs(stays),
                secs(moves)
            ))
        }
        .await;
        self.report.detail(
            "during a switch only the partition switching waits: an UPDATE of the leaf's other \
             partition goes through at once",
            r,
        );

        let moved = removing.await?;
        let r = async {
            let moved = moved?;
            let after = map(&self.leaves).await?;
            ensure!(
                moved == on_leaf.len() as u64 && !after.contains(&2),
                "REMOVE LEAF moved {moved}; the map is {after:?}"
            );
            // B's map is from before the moves A made: its first statement on a moved partition
            // fails with 40001 and reloads the map.
            retried(B, "SELECT count(*) FROM acct").await?;
            let client = connect(&dsn(B)).await?;
            let row = first_row(&client, "SELECT count(*), sum(balance) FROM acct").await?;
            let want = [
                (ACCOUNTS + 100).to_string(),
                (ACCOUNTS * BALANCE).to_string(),
            ];
            ensure!(row == want, "acct reads {row:?}, want {want:?}");
            let again = affected(&client, "REBALANCE PARTITIONS").await?;
            ensure!(
                again == 0 && map(&self.leaves).await? == after,
                "REBALANCE PARTITIONS moved {again} onto the removed leaf"
            );
            refusal(
                B,
                &format!("REBALANCE PARTITIONS 0 TO '{leaf}'"),
                "55000",
                "is removed",
            )
            .await?;
            Ok(format!("{moved} partitions moved off {leaf}"))
        }
        .await;
        self.report.detail(
            "REMOVE LEAF empties the leaf, the data stays whole, REBALANCE PARTITIONS leaves the \
             leaf empty",
            r,
        );
        let r = self.dropped(&leaf).await;
        self.report.detail(
            "DROP LEAF forgets the emptied leaf, through B and through A; a leaf not \
             removed is refused with 55000, the dropped one is no leaf (42704); ADD LEAF takes it \
             back",
            r,
        );

        let r = async {
            let client = connect(&dsn(B)).await?;
            exec(&client, &format!("ADD LEAF '{leaf}'")).await?;
            let stop = Arc::new(AtomicBool::new(false));
            let mut holders = Vec::new();
            for n in 0..HOLDERS {
                holders.push(tokio::spawn(hold(B, n, stop.clone())));
                tokio::time::sleep(HELD / HOLDERS as u32).await;
            }
            let started = Instant::now();
            let back = affected(&client, "REBALANCE PARTITIONS").await;
            let took = started.elapsed();
            stop.store(true, Ordering::Relaxed);
            let mut loads = Vec::new();
            for holder in holders {
                loads.push(holder.await??);
            }
            let back = back?;
            let hosted = map(&self.leaves).await?.iter().filter(|&&l| l == 2).count();
            ensure!(
                back == 2 && hosted == 2,
                "after ADD LEAF, REBALANCE PARTITIONS moved {back}; the leaf hosts {hosted}"
            );
            // An UPDATE starved this way never times out: each wait is for the holders of the
            // moment, which finish within HELD. It got the row after two minutes once.
            ensure!(
                took < BOUND,
                "REBALANCE PARTITIONS took {}: its switches waited on the writers",
                secs(took)
            );
            let failures: Vec<&String> = loads.iter().flat_map(|l| &l.failures).collect();
            ensure!(
                failures.is_empty() && loads.iter().all(|l| l.done > 0),
                "writers holding their transactions: {failures:?}"
            );
            let done: u64 = loads.iter().map(|l| l.done).sum();
            Ok(format!(
                "moved 2 back in {} while {done} transactions held each partition {}",
                secs(took),
                secs(HELD)
            ))
        }
        .await;
        self.report.detail(
            "after ADD LEAF, REBALANCE PARTITIONS refills the leaf, its switches stopping writers \
             that keep every partition locked without a break",
            r,
        );
        let r = async {
            refusal(B, "REMOVE LEAF 'nowhere':1", "42704", "no leaf nowhere:1").await?;
            let first = address(&self.leaves[0]);
            refusal(B, &format!("ADD LEAF '{first}'"), "42710", "not removed").await
        }
        .await;
        self.report.detail(
            "REMOVE LEAF of a leaf the cluster does not have fails with 42704, ADD LEAF of one \
             not removed with 42710",
            r,
        );
        drop((a, b));
        Ok(())
    }
    /// SPLIT PARTITIONS (D37). A split cut off before its commit leaves the map as it was. Then,
    /// through A, which pauses with each partition's writers stopped, it doubles the 8 partitions
    /// while A and B transfer and read and B inserts into col; C keeps the map from before. A
    /// REBALANCE after it moves a half like any partition, and DROP TABLE drops a columnstore table
    /// whose halves list the same files.
    async fn split(&mut self) -> Result<()> {
        let r = self.split_cut_off().await;
        self.report.detail(
            "a split cut off before its commit leaves the map as it was, the partition schema it \
             made behind",
            r,
        );
        let long = [("STRATA_FLUSH_INTERVAL_MS", "3600000")];
        let c = self.start(C, &long).await?;
        let b = self.start(B, &long).await?;
        // No compaction: the halves' segments are half deleted each, and it would soon rewrite
        // the files they share, which the checks below are about. GC with a short grace.
        let a = self
            .start(
                A,
                &[
                    ("STRATA_PAUSEPOINT", "split_stopped"),
                    ("STRATA_COMPACT_INTERVAL_MS", "3600000"),
                    ("STRATA_GC_GRACE_MS", "2000"),
                ],
            )
            .await?;
        let before = map(&self.leaves).await?;
        let client = connect(&dsn(A)).await?;
        let accounts = first_row(&client, "SELECT count(*), sum(balance) FROM acct").await?;
        let col = first_row(&client, "SELECT count(*), sum(v) FROM col").await?;

        let stop = Arc::new(AtomicBool::new(false));
        let want = [accounts[0].clone(), accounts[1].clone()];
        let transfers = [A, B].map(|listen| tokio::spawn(transfer(listen, stop.clone())));
        let readers = [A, B].map(|listen| tokio::spawn(read(listen, want.clone(), stop.clone())));
        let inserts = tokio::spawn(insert(B, SPLIT_LOADED, stop.clone()));
        let started = Instant::now();
        let splitting = tokio::spawn(async move {
            // Through the extended protocol (6k); the cut-off split goes through the simple one.
            let split = client
                .execute("SPLIT PARTITIONS", &[])
                .await
                .map_err(anyhow::Error::from);
            (split, started.elapsed())
        });
        let r = async {
            wait_until(BOUND, "A to pause with partition 0's writers stopped", || async {
                Ok(a.log()?.contains("pausepoint reached"))
            })
            .await?;
            let leaf = before[0];
            let other = (1..before.len())
                .find(|&p| before[p] == leaf)
                .context("partition 0's leaf hosts no other")?;
            let leaves = connect_leaves().await?;
            let id = |p: usize| {
                let leaves = &leaves;
                async move {
                    scalar(&leaves[leaf], &format!("SELECT min(id) FROM p{p}.acct")).await
                }
            };
            let timed = |id: String| async move {
                let started = Instant::now();
                retried(
                    B,
                    &format!("UPDATE acct SET balance = balance WHERE id = {id}"),
                )
                .await?;
                anyhow::Ok(started.elapsed())
            };
            let (stays, splits) = tokio::join!(timed(id(other).await?), timed(id(0).await?));
            let (stays, splits) = (stays?, splits?);
            ensure!(
                stays < Duration::from_secs(2) && splits > stays + Duration::from_secs(2),
                "partition {other} took {}, partition 0, the one splitting, {}",
                secs(stays),
                secs(splits)
            );
            Ok(format!(
                "partition {other} took {}, partition 0 {}",
                secs(stays),
                secs(splits)
            ))
        }
        .await;
        self.report.detail(
            "during a split only the partition splitting waits: an UPDATE of another partition \
             on its leaf goes through at once",
            r,
        );

        let (split, took) = splitting.await?;
        // Past the end, so B's statements meet the map they knew last.
        tokio::time::sleep(Duration::from_secs(2)).await;
        stop.store(true, Ordering::Relaxed);
        let mut loads = Vec::new();
        for (what, task) in transfers
            .into_iter()
            .map(|t| ("transfers", t))
            .chain(readers.into_iter().map(|t| ("reads", t)))
        {
            loads.push((what, task.await??));
        }
        let (load, rows) = inserts.await??;
        loads.push(("inserts", load));

        let r = async {
            let split = split?;
            let after = map(&self.leaves).await?;
            ensure!(
                split == 8 && after.len() == 16,
                "SPLIT PARTITIONS reported {split}; meta maps {} partitions",
                after.len()
            );
            for p in 0..8 {
                ensure!(
                    after[p] == before[p] && after[p + 8] == before[p],
                    "partition {p} was on leaf {}: now {}, partition {} on {}",
                    before[p],
                    after[p],
                    p + 8,
                    after[p + 8]
                );
            }
            // Each leaf routes its partitions by the doubled count, as aggregators now do.
            for (i, leaf) in connect_leaves().await?.iter().enumerate() {
                let row = first_row(
                    leaf,
                    "SELECT count(*), count(*) FILTER (WHERE modulus = 16) FROM strata.hosted \
                     WHERE hosted",
                )
                .await?;
                let hosts = after.iter().filter(|&&l| l == i).count().to_string();
                ensure!(
                    row == [hosts.clone(), hosts],
                    "leaf {i} hosts (partitions, by modulus 16) {row:?}"
                );
            }
            Ok(secs(took))
        }
        .await;
        self.report.detail(
            "SPLIT PARTITIONS splits the 8 partitions into 16, each half on the leaf of the \
             partition it split from, which routes it by modulus 16",
            r,
        );
        let r = (|| {
            let mut detail = Vec::new();
            for (what, load) in &loads {
                ensure!(
                    load.failures.is_empty(),
                    "{what}: {}",
                    load.failures.join("; ")
                );
                ensure!(load.done > 0, "no {what} went through during the split");
                detail.push(format!("{} {what} ({} retried)", load.done, load.retried));
            }
            Ok(detail.join(", "))
        })();
        self.report.detail(
            "clients go on through the split: reads always see the accounts' total, and writes \
             routed with the old map fail with 40001 and are retried",
            r,
        );
        let r = split_placement(&self.leaves).await;
        self.report.detail(
            "every row, hot or a key in col's key table, is in the partition its key hashes to \
             modulo 16, and every partition's copy of the reference table is whole",
            r,
        );
        let r = async { crate::split_stats::checks(&map(&self.leaves).await?).await }.await;
        self.report.detail(
            "each half of a split partition bounds the segment files it shares with the other \
             by the rows it keeps",
            r,
        );

        // C's map is from before the split: its INSERT reaches partitions the leaves route by
        // another modulus, which turn it away before it writes.
        let stale = async {
            let insert =
                "INSERT INTO acct SELECT value, 0 FROM generate_series(3001, 3100) AS value";
            let message = refusal(C, insert, "40001", "was split").await?;
            exec(&connect(&dsn(C)).await?, insert).await?;
            anyhow::Ok(message)
        }
        .await;
        let r = async {
            let message = stale?;
            let accounts = [
                (parse::<i64>(&accounts[0])? + 100).to_string(),
                accounts[1].clone(),
            ];
            let inserted = (SPLIT_LOADED..SPLIT_LOADED + rows).sum::<i64>();
            let col = [
                (parse::<i64>(&col[0])? + rows).to_string(),
                (parse::<i64>(&col[1])? + inserted).to_string(),
            ];
            for listen in [A, B, C] {
                found(listen, &accounts, &col).await?;
            }
            let client = connect(&dsn(A)).await?;
            for id in 1..=64 {
                let sql = format!("INSERT INTO col (id, v) VALUES ({id}, 0)");
                match client.simple_query(&sql).await {
                    Ok(_) => bail!("col took id {id} twice"),
                    Err(e) => ensure!(e.code().map(|c| c.code()) == Some("23505"), "{sql}: {e}"),
                }
            }
            Ok(message)
        }
        .await;
        self.report.detail(
            "C, with the map from before, fails with 40001 before writing and its retry \
             succeeds; every row is found through A, B and C, by its key too, and col's keys \
             still refuse duplicates",
            r,
        );
        let r = renamed(B).await;
        self.report.detail(
            "the renamed, swapped and retyped tables, the renamed columnstore table's keys and \
             the generated columns are whole after the split",
            r,
        );
        let r = self.types_replayed().await;
        self.report
            .detail("the halves of a split partition have the types", r);

        let r = async {
            let shared = shared_files().await?;
            ensure!(shared > 0, "the halves list no file in common");
            let client = connect(&dsn(A)).await?;
            let moved = affected(&client, "REBALANCE PARTITIONS").await?;
            let hosted = map(&self.leaves).await?.iter().fold([0; 3], |mut n, &l| {
                n[l] += 1;
                n
            });
            ensure!(
                moved == 1 && hosted.iter().all(|&n| n == 5 || n == 6),
                "REBALANCE moved {moved}; the leaves host {hosted:?}"
            );
            // Past GC's grace: the copy the move left is dropped and its files retired, while
            // the other half, still on the leaf, lists them.
            tokio::time::sleep(Duration::from_secs(5)).await;
            let present = segments_present().await?;
            let accounts = first_row(&client, "SELECT count(*), sum(balance) FROM acct").await?;
            let col = first_row(&client, "SELECT count(*), sum(v) FROM col").await?;
            found(
                B,
                &[accounts[0].clone(), accounts[1].clone()],
                &[col[0].clone(), col[1].clone()],
            )
            .await?;
            Ok(format!("{shared} files listed by both halves; {present}"))
        }
        .await;
        self.report.detail(
            "REBALANCE after the split moves a half like any partition; the files both halves \
             list stay, and every row is found by its key",
            r,
        );
        let r = async {
            let shared = shared_files().await?;
            ensure!(shared > 0, "the halves list no file in common");
            exec(&connect(&dsn(B)).await?, "DROP TABLE col").await?;
            absent(&self.leaves, "col").await?;
            Ok(format!("{shared} files listed twice"))
        }
        .await;
        self.report.detail(
            "DROP TABLE drops a columnstore table whose split partitions list the same files",
            r,
        );
        drop((a, b, c));
        Ok(())
    }

    /// A dies with partition 0's rows split on its leaf, before the commit: the map and the rows
    /// stay as they were, and the schema it made for partition 8 is left for the next split.
    async fn split_cut_off(&mut self) -> Result<String> {
        let a = self
            .start(A, &[("STRATA_FAILPOINT", "split_divided")])
            .await?;
        let before = map(&self.leaves).await?;
        let client = connect(&dsn(A)).await?;
        let accounts = first_row(&client, "SELECT count(*), sum(balance) FROM acct").await?;
        let split = tokio::spawn(async move { client.simple_query("SPLIT PARTITIONS").await });
        wait_until(BOUND, "A to reach its failpoint", || async {
            Ok(a.log()?.contains("failpoint reached"))
        })
        .await?;
        ensure!(!a.wait()?.success(), "A exited cleanly at its failpoint");
        ensure!(split.await?.is_err(), "the client saw the split succeed");
        ensure!(map(&self.leaves).await? == before, "the map changed");
        let leaf = &connect_leaves().await?[before[0]];
        let row = first_row(
            leaf,
            "SELECT (SELECT count(*) FROM pg_namespace WHERE nspname = 'p8'), \
             (SELECT count(*) FROM strata.hosted WHERE partition = 8), \
             (SELECT count(*) FROM p8.acct)",
        )
        .await?;
        ensure!(
            row == ["1", "0", "0"],
            "partition 0's leaf has (p8, hosted 8, p8.acct rows) {row:?}"
        );
        let b = self.start(B, &[]).await?;
        let after = first_row(
            &connect(&dsn(B)).await?,
            "SELECT count(*), sum(balance) FROM acct",
        )
        .await?;
        ensure!(after == accounts, "acct reads {after:?}, was {accounts:?}");
        drop(b);
        Ok(String::new())
    }
}

/// host:port of a STRATA_LEAVES entry, as REMOVE LEAF names it.
fn address(leaf: &str) -> String {
    let field = |key: &str| {
        leaf.split_whitespace()
            .find_map(|kv| kv.strip_prefix(key))
            .map(str::to_owned)
    };
    format!(
        "{}:{}",
        field("host=").unwrap_or_default(),
        field("port=").unwrap_or_else(|| "5432".to_owned())
    )
}

pub fn dsn(listen: &str) -> String {
    let (host, port) = listen.rsplit_once(':').expect("host:port");
    format!("host={host} port={port} user=postgres")
}

/// Meta's map: for each partition, the index of its leaf in STRATA_LEAVES.
pub async fn map(leaves: &[String]) -> Result<Vec<usize>> {
    let meta = connect(&meta()?).await?;
    column(&meta, "SELECT leaf FROM strata_partitions ORDER BY id")
        .await?
        .into_iter()
        .map(|leaf| {
            leaves
                .iter()
                .position(|l| *l == leaf)
                .with_context(|| format!("meta maps a partition to {leaf}"))
        })
        .collect()
}

/// Transfers of 1 between accounts, each in a transaction block across leaves.
pub async fn transfer(listen: &'static str, stop: Arc<AtomicBool>) -> Result<Load> {
    let client = connect(&dsn(listen)).await?;
    let mut load = Load::default();
    let mut i: i64 = if listen == A { 0 } else { 5000 };
    while !stop.load(Ordering::Relaxed) {
        i += 1;
        let (from, to) = (i * 7919 % ACCOUNTS + 1, i * 104_729 % ACCOUNTS + 1);
        if from == to {
            continue;
        }
        let statements = [
            "BEGIN".to_owned(),
            format!("UPDATE acct SET balance = balance - 1 WHERE id = {from}"),
            format!("UPDATE acct SET balance = balance + 1 WHERE id = {to}"),
            "COMMIT".to_owned(),
        ];
        let mut done = Ok(());
        for sql in &statements {
            done = client.simple_query(sql).await.map(drop);
            if done.is_err() {
                break;
            }
        }
        match done {
            Ok(()) => load.done += 1,
            Err(e) => {
                load.failed(&e);
                let _ = client.simple_query("ROLLBACK").await;
            }
        }
    }
    Ok(load)
}

/// Reads of the accounts' count and total, which transfers keep at `want`.
async fn read(listen: &'static str, want: [String; 2], stop: Arc<AtomicBool>) -> Result<Load> {
    let client = connect(&dsn(listen)).await?;
    let mut load = Load::default();
    while !stop.load(Ordering::Relaxed) {
        match client
            .simple_query("SELECT count(*), sum(balance) FROM acct")
            .await
        {
            Ok(messages) => {
                let row: Vec<String> = messages
                    .iter()
                    .find_map(|m| match m {
                        SimpleQueryMessage::Row(r) => Some(
                            (0..r.len())
                                .map(|i| r.get(i).unwrap_or("NULL").to_owned())
                                .collect(),
                        ),
                        _ => None,
                    })
                    .unwrap_or_default();
                if row == want {
                    load.done += 1;
                } else {
                    load.failures.push(format!("read {row:?}"));
                }
            }
            Err(e) => load.failed(&e),
        }
    }
    Ok(load)
}

/// Inserts into col, 100 rows at a time from id `first` on, each with v = id; a failed statement
/// wrote nothing, and its rows go again. Returns how many rows went in.
async fn insert(listen: &'static str, first: i64, stop: Arc<AtomicBool>) -> Result<(Load, i64)> {
    let client = connect(&dsn(listen)).await?;
    let mut load = Load::default();
    let mut next = first;
    while !stop.load(Ordering::Relaxed) {
        let sql = format!(
            "INSERT INTO col (id, v) SELECT value AS id, value AS v \
             FROM generate_series({next}, {}) AS value",
            next + 99
        );
        match client.simple_query(&sql).await {
            Ok(_) => {
                load.done += 1;
                next += 100;
            }
            Err(e) => load.failed(&e),
        }
    }
    Ok((load, next - first))
}

/// Inserts empty accounts, in every partition, in transaction blocks held open for HELD, until
/// `stop`. HOLDERS of them started HELD / HOLDERS apart keep each partition's hosted row locked
/// FOR SHARE without a break: Postgres grants FOR SHARE past a waiting UPDATE, so a switch that
/// only updated the row would never get it. Into acct, which has a primary key: the copy sets
/// REPLICA IDENTITY FULL on the other tables, which would stop the holders all at once and let
/// them go in step, with gaps between.
async fn hold(listen: &'static str, n: i64, stop: Arc<AtomicBool>) -> Result<Load> {
    let client = connect(&dsn(listen)).await?;
    let mut load = Load::default();
    let mut next = 1_000_000 + n * 1_000_000;
    while !stop.load(Ordering::Relaxed) {
        let insert = format!(
            "INSERT INTO acct SELECT value, 0 FROM generate_series({next}, {}) AS value",
            next + 63
        );
        let mut done = client.simple_query("BEGIN").await.map(drop);
        if done.is_ok() {
            done = client.simple_query(&insert).await.map(drop);
        }
        if done.is_ok() {
            tokio::time::sleep(HELD).await;
            done = client.simple_query("COMMIT").await.map(drop);
        }
        match done {
            Ok(()) => {
                load.done += 1;
                next += 64;
            }
            Err(e) => {
                load.failed(&e);
                let _ = client.simple_query("ROLLBACK").await;
            }
        }
    }
    Ok(load)
}

/// `sql` through `listen`, retried while it fails with a code in RETRY.
pub async fn retried(listen: &str, sql: &str) -> Result<()> {
    let client = connect(&dsn(listen)).await?;
    for _ in 0..50 {
        match client.simple_query(sql).await {
            Ok(_) => return Ok(()),
            Err(e) if e.code().is_some_and(|c| RETRY.contains(&c.code())) => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => bail!("{sql}: {}", message(&e)),
        }
    }
    bail!("{sql} kept failing with a retryable error")
}

/// C's map is from before the moves: its INSERT reaches a leaf a partition left, which turns it
/// away before anything is written; C reloads the map, and the retry goes where the partitions
/// are now.
async fn stale() -> Result<String> {
    let insert = "INSERT INTO acct SELECT value, 0 FROM generate_series(1001, 1100) AS value";
    let message = refusal(C, insert, "40001", "moved to another leaf").await?;
    let n = scalar(
        &connect(&dsn(A)).await?,
        "SELECT count(*) FROM acct WHERE id > 1000",
    )
    .await?;
    ensure!(n == "0", "the refused INSERT left {n} rows");
    exec(&connect(&dsn(C)).await?, insert).await?;
    let n = scalar(
        &connect(&dsn(A)).await?,
        "SELECT count(*) FROM acct WHERE id > 1000",
    )
    .await?;
    ensure!(n == "100", "the retried INSERT left {n} rows");
    Ok(message)
}

/// `sql` through the aggregator at `listen` fails with SQLSTATE `code` and a message containing
/// `says`; the detail is the message.
pub async fn refusal(listen: &str, sql: &str, code: &str, says: &str) -> Result<String> {
    match connect(&dsn(listen)).await?.simple_query(sql).await {
        Ok(_) => bail!("succeeded: {sql}"),
        Err(e) => {
            let message = message(&e);
            let got = e.code().map_or("none", |c| c.code());
            ensure!(
                got == code && message.contains(says),
                "want {code} saying `{says}`, got {got}: {message}"
            );
            Ok(message)
        }
    }
}

/// Background work (flush, compaction, gc) reports failures only in the log: a compaction that
/// failed on the new leaf after the moves showed nowhere else.
pub fn no_warnings(out: &std::path::Path) -> Result<String> {
    for entry in std::fs::read_dir(out)? {
        let path = entry?.path();
        if !path.to_string_lossy().ends_with("aggregator.log") {
            continue;
        }
        let text = std::fs::read_to_string(&path)?;
        if let Some(line) = text
            .lines()
            .find(|l| l.contains(" WARN ") || l.contains(" ERROR "))
        {
            bail!("{}: {line}", path.display());
        }
    }
    Ok(String::new())
}

/// Where the rows inserted into col during the split start.
const SPLIT_LOADED: i64 = 10_000_001;

/// The partition a row whose shard key holds the integers `key` routes to among `partitions`, none
/// of them split: FNV-1a over each value's eight little-endian bytes, then MurmurHash3's fmix64
/// (cluster.rs), written again here so the check does not take placement from the code it checks.
fn home(key: &[i64], partitions: u64) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for value in key {
        for byte in value.to_le_bytes() {
            hash = (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    crate::shard_hash::fmix64(hash) % partitions
}

/// Each partition's hot rows and keys are those `home` puts there, on the leaf meta's map names;
/// every copy of region is whole.
async fn split_placement(leaves: &[String]) -> Result<String> {
    let map = map(leaves).await?;
    let leaves = connect_leaves().await?;
    let mut rows = 0;
    for (p, &leaf) in map.iter().enumerate() {
        for (relation, key) in [
            ("acct", "id"),
            ("log", "id, part"),
            ("col", "id"),
            ("\"col:col_pkey\"", "id"),
            ("sw", "id"),
            ("sw_next", "id"),
            ("keyed", "id"),
            ("\"keyed:keyed_pkey\"", "id"),
            ("gen", "id"),
        ] {
            let sql = format!("SELECT {key} FROM p{p}.{relation}");
            for row in leaves[leaf].query(sql.as_str(), &[]).await? {
                let key: Vec<i64> = (0..row.len())
                    .map(|i| match row.columns()[i].type_().name() {
                        "int4" => i64::from(row.get::<_, i32>(i)),
                        _ => row.get::<_, i64>(i),
                    })
                    .collect();
                let to = home(&key, map.len() as u64);
                ensure!(
                    to == p as u64,
                    "p{p}.{relation} holds key {key:?}, which hashes to partition {to}"
                );
                rows += 1;
            }
        }
        let n = scalar(&leaves[leaf], &format!("SELECT count(*) FROM p{p}.region")).await?;
        ensure!(
            n == REGIONS.to_string(),
            "partition {p}'s copy of region has {n} rows"
        );
    }
    Ok(format!("{rows} rows and keys"))
}

/// Through `listen`: acct and col read `accounts` and `col` (count, sum), and each of ids 1 to
/// 200 is found by its key, in acct and in col, whose segments the split marked for each half.
async fn found(listen: &str, accounts: &[String; 2], col: &[String; 2]) -> Result<()> {
    retried(listen, "SELECT count(*) FROM acct").await?;
    let client = connect(&dsn(listen)).await?;
    for (sql, want) in [
        ("SELECT count(*), sum(balance) FROM acct", accounts),
        ("SELECT count(*), sum(v) FROM col", col),
    ] {
        let got = first_row(&client, sql).await?;
        ensure!(
            got == *want,
            "{sql} through {listen}: {got:?}, want {want:?}"
        );
    }
    for id in 1..=200 {
        let sql = format!(
            "SELECT (SELECT count(*) FROM acct WHERE id = {id}) AS a, \
             (SELECT count(*) FROM col WHERE id = {id} AND v = {id}) AS c"
        );
        let got = first_row(&client, &sql).await?;
        ensure!(got == ["1", "1"], "id {id} through {listen}: {got:?}");
    }
    Ok(())
}

/// Through `listen`: the tables setup renamed, swapped and retyped have their rows, keyed's key
/// table refuses duplicates in every partition, and gen computes b for rows moved and new.
async fn renamed(listen: &str) -> Result<String> {
    retried(listen, "SELECT count(*) FROM sw").await?;
    let client = connect(&dsn(listen)).await?;
    for (sql, want) in [
        (
            "SELECT count(*), min(v), max(v) FROM sw",
            ["300", "new", "new"],
        ),
        (
            "SELECT count(*), min(v), max(v) FROM sw_next",
            ["300", "old", "old"],
        ),
        (
            "SELECT count(*), sum(v), sum(id) FROM keyed",
            ["8000", "32004000", "32004000"],
        ),
        (
            "SELECT count(*), sum(b), sum(CASE WHEN b = a * 2 THEN 1 ELSE 0 END) FROM gen",
            ["300", "90300", "300"],
        ),
    ] {
        let got = first_row(&client, sql).await?;
        ensure!(
            got == want,
            "{sql} through {listen}: {got:?}, want {want:?}"
        );
    }
    for id in 1..=64 {
        let sql = format!("INSERT INTO keyed (id, v) VALUES ({id}, 0)");
        match client.simple_query(&sql).await {
            Ok(_) => bail!("keyed took id {id} twice"),
            Err(e) => ensure!(e.code().map(|c| c.code()) == Some("23505"), "{sql}: {e}"),
        }
    }
    let b = scalar(
        &client,
        "INSERT INTO gen (id, a) VALUES (1000, 7) RETURNING b",
    )
    .await?;
    exec(&client, "DELETE FROM gen WHERE id = 1000").await?;
    ensure!(b == "14", "gen computed b = {b} for a = 7");
    // Each inet and cidr key is found where its hash puts it: a point query reads that partition
    // alone.
    for table in ["rb_net", "rb_rnet", "rb_cnet"] {
        let keys = rows(
            &client,
            &format!("SELECT k::text, n FROM {table} WHERE n <= 300"),
        )
        .await?;
        ensure!(
            keys.len() == 300,
            "{table} has {} rows through {listen}",
            keys.len()
        );
        for key in keys {
            let sql = format!("SELECT sum(n) FROM {table} WHERE k = '{}'", key[0]);
            let got = scalar(&client, &sql).await?;
            ensure!(
                got == key[1],
                "{sql} through {listen}: {got}, want {}",
                key[1]
            );
        }
    }
    Ok(String::new())
}

/// How many files two partitions of one leaf list.
async fn shared_files() -> Result<i64> {
    let mut shared = 0;
    for leaf in connect_leaves().await? {
        let n = scalar(
            &leaf,
            "SELECT count(*) FROM (SELECT path FROM strata.segments GROUP BY path \
             HAVING count(*) > 1) s",
        )
        .await?;
        shared += parse::<i64>(&n)?;
    }
    Ok(shared)
}
