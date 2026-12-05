//! T12: BACKUP DATABASE and RESTORE DATABASE (D38). A backup taken while clients transfer between
//! accounts across leaves holds the accounts' total, and nothing committed after its snapshots;
//! restored into the cluster once its tables are dropped, their files collected and its partitions
//! moved onto a third leaf, every table reads as before, on the leaves the map has now, keys and
//! serial ids still hold, the files outlive GC, and flushes after it number segments past the
//! restored ones. Refused: a backup that exists, a location under segments/, CONFIG, a backup that
//! does not, a cluster with tables or with other partitions, a transaction block, the extended
//! protocol, DDL while a backup runs, and a RESTORE that ran past half the GC grace period. A set
//! of backups WITH INIT and DIFFERENTIAL copies each segment file once and keeps only the latest's
//! copies, compressed; what a BACKUP cut off left is deleted by the next one there. The suite
//! starts and kills its own aggregators.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

use crate::common::*;
use crate::rebalance::{
    A, ACCOUNTS, B, BALANCE, C, dsn, map, no_warnings, refusal, retried, transfer,
};

const BOUND: Duration = Duration::from_secs(60);
const GRACE_MS: u64 = 20_000;
/// In strata's own bucket, and in one of its own.
const V1: &str = "strata/backups/v1";
const NIGHTLY: &str = "strata-backup/nightly";
const COL_ROWS: i64 = 8000;
const DOCS: i64 = 300;
const VECTORS: i64 = 8000;
const TABLES: [&str; 8] = [
    "acct", "col", "region", "doc", "marker", "vg", "mood", "inc",
];
/// A set of backups, WITH INIT and then DIFFERENTIAL (6k).
const SET: &str = "strata-backup/set";
/// Where an aggregator dies after writing the copies, before the manifest.
const FAILED: &str = "strata-backup/failed";
/// Nothing writes to these between the backups and the restore: they must read the same after.
const QUIET: [&str; 10] = [
    "SELECT * FROM col ORDER BY id",
    "SELECT * FROM region ORDER BY id",
    "SELECT * FROM doc ORDER BY id",
    "SELECT * FROM vg ORDER BY id",
    // Owners and grants come back with the tables (D80).
    "SELECT relname, pg_get_userbyid(relowner), relacl FROM pg_class \
     WHERE relname IN ('acct', 'col', 'doc') ORDER BY 1",
    // And default privileges, which a RESTORE puts back as they were (D85).
    "SELECT pg_get_userbyid(defaclrole), defaclnamespace, defaclobjtype, defaclacl \
     FROM pg_default_acl ORDER BY oid",
    // And the database's options (D87).
    "SELECT datconnlimit, datistemplate FROM pg_database WHERE datname = current_database()",
    // And the types, with their oids, labels in order, owners and grants (6h-6c).
    "SELECT t.oid, t.typname, pg_get_userbyid(t.typowner), t.typacl, e.enumlabel, \
     e.enumsortorder FROM pg_type t JOIN pg_enum e ON e.enumtypid = t.oid ORDER BY 2, 6",
    // And enum values, whose leaves and segments hold keys that the restored type's labels name:
    // in the labels' order, and compared and grouped on the leaves by keys (6h-6c-4).
    "SELECT id, m, a, m::text AS label FROM mood ORDER BY m NULLS FIRST, id",
    "SELECT m, count(*), max(id) FROM mood WHERE m >= 'meh' AND m <> 'happy' GROUP BY m ORDER BY m",
];
/// Each partition schema on `leaf` that lacks the leaf type of bk_mood, whose oid is `$1`: a
/// domain over text, its labels in meta alone (enums.rs).
const TYPE_MISSING: &str = "SELECT n.nspname FROM pg_namespace n WHERE n.nspname ~ '^p[0-9]+$' \
     AND NOT EXISTS (SELECT FROM pg_type t WHERE t.typnamespace = n.oid \
     AND t.typname = 'enum ' || $1 AND t.typtype = 'd' AND t.typbasetype = 'text'::regtype)";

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
    let mut suite = Suite {
        bin: bin.to_owned(),
        out: PathBuf::from(out),
        starts: 0,
        leaves,
        report: Report::default(),
    };
    let quiet = suite.setup().await?;
    let a = suite
        .start(A, &[("STRATA_PAUSEPOINT", "backup_snapshot")])
        .await?;
    let b = suite.start(B, &[]).await?;
    let split = affected(&connect(&dsn(A)).await?, "SPLIT PARTITIONS").await?;
    ensure!(split == 8, "SPLIT PARTITIONS split {split} partitions");
    suite.under_load(&a).await?;
    suite.emptied().await?;
    suite.too_slow().await?;
    suite.restored(&quiet).await?;
    drop((a, b));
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
    report: Report,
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
        let grace = GRACE_MS.to_string();
        let mut env = env.to_vec();
        if !env.iter().any(|(k, _)| *k == "STRATA_GC_GRACE_MS") {
            env.push(("STRATA_GC_GRACE_MS", &grace));
        }
        env.push(("STRATA_LISTEN", listen));
        Aggregator::start(&self.bin, log, &env).await
    }

    /// A boots on the first two leaves, which then host the 8 partitions, and makes a table of
    /// each kind: rowstore with a primary key, columnstore with one, flushed into segments, altered
    /// and deleted from, with hot rows besides, a reference table, and one with a serial key,
    /// jsonb, numeric and an index. Takes backup v1 in strata's own bucket, and checks the
    /// refusals that need tables. Returns what QUIET reads.
    async fn setup(&mut self) -> Result<Vec<Vec<Vec<String>>>> {
        let two = self.leaves[..2].join(",");
        let peers = std::env::var("STRATA_LEAF_PEERS").ok();
        let two_peers = peers.map(|p| p.split(',').take(2).collect::<Vec<_>>().join(","));
        let mut env = vec![("STRATA_LEAVES", two.as_str())];
        if let Some(peers) = &two_peers {
            env.push(("STRATA_LEAF_PEERS", peers.as_str()));
        }
        let a = self.start(A, &env).await?;
        let client = connect(&dsn(A)).await?;
        let db = scalar(&client, "SELECT current_database()").await?;
        let docs: Vec<String> = (1..=DOCS)
            .map(|i| format!("('{{\"n\": {i}, \"tag\": \"t{}\"}}', {i}.25)", i % 7))
            .collect();
        for sql in [
            "CREATE TABLE acct (id bigint PRIMARY KEY, balance bigint NOT NULL) \
             WITH (shard_key = 'id')"
                .to_owned(),
            format!(
                "INSERT INTO acct SELECT value, {BALANCE} FROM generate_series(1, {ACCOUNTS}) AS value"
            ),
            "CREATE TABLE col (id bigint PRIMARY KEY, v bigint NOT NULL) \
             WITH (shard_key = 'id', storage = 'columnstore')"
                .to_owned(),
            format!(
                "INSERT INTO col SELECT value, value * 3 FROM generate_series(1, {COL_ROWS}) AS value"
            ),
            "CREATE REFERENCE TABLE region (id int NOT NULL, name text NOT NULL)".to_owned(),
            "INSERT INTO region SELECT value, 'r' || value FROM generate_series(1, 20) AS value"
                .to_owned(),
            "CREATE TABLE doc (id bigserial PRIMARY KEY, body jsonb, amount numeric(12, 2))"
                .to_owned(),
            format!("INSERT INTO doc (body, amount) VALUES {}", docs.join(", ")),
            "CREATE INDEX doc_amount ON doc (amount)".to_owned(),
            "CREATE ROLE bk_reader".to_owned(),
            "GRANT SELECT ON acct TO bk_reader".to_owned(),
            "ALTER TABLE doc OWNER TO bk_reader".to_owned(),
            "ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO bk_reader".to_owned(),
            // A type dropped before the one kept: the leaves replay both, in their order.
            "CREATE TYPE bk_gone AS ENUM ('x')".to_owned(),
            "CREATE TYPE bk_mood AS ENUM ('sad', 'ok')".to_owned(),
            "ALTER TYPE bk_mood ADD VALUE 'happy' AFTER 'ok'".to_owned(),
            "ALTER TYPE bk_mood ADD VALUE 'meh' BEFORE 'ok'".to_owned(),
            "DROP TYPE bk_gone".to_owned(),
            "GRANT USAGE ON TYPE bk_mood TO bk_reader".to_owned(),
            "CREATE TABLE mood (id bigint PRIMARY KEY, m bk_mood, a bk_mood[]) \
             WITH (shard_key = 'id', storage = 'columnstore')"
                .to_owned(),
            format!(
                "INSERT INTO mood SELECT value, \
                 (enum_range(NULL::bk_mood))[value % 5 + 1], \
                 ARRAY[(enum_range(NULL::bk_mood))[value % 4 + 1], 'sad'] \
                 FROM generate_series(1, {COL_ROWS}) AS value"
            ),
            format!("ALTER DATABASE {db} CONNECTION LIMIT 50 IS_TEMPLATE true"),
            "CREATE TABLE marker (id bigint PRIMARY KEY) WITH (shard_key = 'id')".to_owned(),
            "CREATE TABLE vg (id bigint NOT NULL, v vector(3)) \
             WITH (shard_key = 'id', storage = 'columnstore')"
                .to_owned(),
            "CREATE INDEX vg_v ON vg USING hnsw (v vector_l2_ops)".to_owned(),
            format!(
                "INSERT INTO vg SELECT value, \
                 ('[' || value % 89 || ',' || value % 97 || ',' || value % 101 || ']')::vector \
                 FROM generate_series(1, {VECTORS}) AS value"
            ),
        ] {
            exec(&client, &sql).await?;
        }
        let leaves = &self.leaves;
        wait_until(BOUND, "col, vg and mood to be flushed", || async {
            Ok(
                hot("col", leaves).await? + hot("vg", leaves).await? + hot("mood", leaves).await?
                    == 0,
            )
        })
        .await?;
        // Segment files without w, deletion vectors, and hot rows besides.
        for sql in [
            "ALTER TABLE col ADD COLUMN w bigint NOT NULL DEFAULT 5".to_owned(),
            "DELETE FROM col WHERE id % 10 = 0".to_owned(),
            format!(
                "INSERT INTO col (id, v, w) SELECT value AS id, value AS v, 7 \
                 FROM generate_series({}, {}) AS value",
                COL_ROWS + 1,
                COL_ROWS + 100
            ),
            format!(
                "INSERT INTO mood VALUES ({}, 'happy', '{{meh,ok}}'), ({}, NULL, NULL)",
                COL_ROWS + 1,
                COL_ROWS + 2
            ),
        ] {
            exec(&client, &sql).await?;
        }
        let quiet = contents(&client).await?;

        let started = Instant::now();
        // Through the extended protocol, the location bound to a parameter (6k).
        client
            .execute("BACKUP DATABASE db TO S3 $1", &[&V1])
            .await?;
        let r = async {
            let files = backed_up_files("strata", "backups/v1/db.backup").await?;
            let mut listed = BTreeSet::new();
            for dsn in &self.leaves[..2] {
                let leaf = connect(dsn).await?;
                listed.extend(column(&leaf, SEGMENT_FILES).await?);
            }
            ensure!(
                files == listed,
                "the backup has files {files:?}, the leaves list {listed:?}"
            );
            Ok(format!(
                "{} segment files, {}",
                files.len(),
                secs(started.elapsed())
            ))
        }
        .await;
        self.report.detail(
            "BACKUP into strata's own bucket copies every segment file the leaves list",
            r,
        );
        let r = self.refusals().await;
        self.report
            .detail("BACKUP and RESTORE refuse what they cannot do", r);
        let r = self.incremental(&a).await;
        self.report.detail(
            "BACKUP WITH DIFFERENTIAL copies only the files the set lacks and keeps the latest \
             backup alone; the copies are zstd-compressed",
            r,
        );
        let r = self.failed(&env, &a).await;
        self.report.detail(
            "the next BACKUP to a location deletes what a BACKUP cut off left there",
            r,
        );
        drop(a);
        Ok(quiet)
    }

    async fn refusals(&self) -> Result<String> {
        let mut said = Vec::new();
        for (sql, code, says) in [
            (
                format!("BACKUP DATABASE db TO S3 '{V1}'"),
                "42710",
                "holds a backup already",
            ),
            (
                "BACKUP db TO S3 'strata/segments/x'".to_owned(),
                "22023",
                "cannot write under segments/",
            ),
            (
                "BACKUP db TO S3 'strata-backup/x' CONFIG '{\"region\": \"x\"}'".to_owned(),
                "0A000",
                "CONFIG and CREDENTIALS are not supported",
            ),
            (
                "RESTORE DATABASE db FROM S3 'strata-backup/none'".to_owned(),
                "58P01",
                "no backup at strata-backup/none/db.backup",
            ),
            (
                format!("RESTORE DATABASE db FROM S3 '{V1}'"),
                "55000",
                "needs a cluster without tables",
            ),
        ] {
            said.push(refusal(A, &sql, code, says).await?);
        }
        let client = connect(&dsn(A)).await?;
        exec(&client, "BEGIN").await?;
        refused(
            &client,
            "BACKUP db TO S3 'strata-backup/x'",
            "cannot run inside a transaction block",
        )
        .await?;
        exec(&client, "ROLLBACK").await?;
        match client
            .execute("BACKUP db TO S3 $1", &[&"strata/segments/x"])
            .await
        {
            Ok(_) => bail!("BACKUP ran under segments/ through the extended protocol"),
            Err(e) => ensure!(
                e.code().map(|c| c.code()) == Some("22023"),
                "the extended protocol: {}",
                message(&e)
            ),
        }
        // None of them wrote anything.
        let stray = backed_up_files("strata-backup", "x/db.backup").await?;
        ensure!(stray.is_empty(), "refused statements wrote {stray:?}");
        Ok(said.join(" | "))
    }

    /// A set WITH INIT, then inc's new segments and one WITH DIFFERENTIAL, which copies just them
    /// and deletes the first backup's copies; the refusals of a set.
    async fn incremental(&self, a: &Aggregator) -> Result<String> {
        let client = connect(&dsn(A)).await?;
        for sql in [
            "CREATE TABLE inc (id bigint PRIMARY KEY, v bigint NOT NULL) \
             WITH (shard_key = 'id', storage = 'columnstore')"
                .to_owned(),
            format!(
                "INSERT INTO inc SELECT value, value FROM generate_series(1, {COL_ROWS}) AS value"
            ),
        ] {
            exec(&client, &sql).await?;
        }
        let leaves = &self.leaves;
        wait_until(BOUND, "inc to be flushed", || async {
            Ok(hot("inc", leaves).await? == 0)
        })
        .await?;
        exec(
            &client,
            &format!("BACKUP DATABASE db WITH INIT TO S3 '{SET}'"),
        )
        .await?;
        let first = objects("strata-backup", "set/db.backup").await?;
        let copy = first
            .iter()
            .find(|key| key.starts_with("g0/p0/"))
            .context("no copy of partition 0 under g0/")?;
        let head = object_head("strata-backup", &format!("set/db.backup/{copy}")).await?;
        ensure!(
            head.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]),
            "{copy} is not zstd: {head:02x?}"
        );
        let mut said = Vec::new();
        for (sql, code, says) in [
            (
                format!("BACKUP DATABASE db WITH INIT TO S3 '{SET}'"),
                "42710",
                "holds a backup already",
            ),
            (
                format!("BACKUP DATABASE db WITH DIFFERENTIAL TO S3 '{V1}'"),
                "55000",
                "was not made WITH INIT",
            ),
            (
                "BACKUP DATABASE db WITH DIFFERENTIAL TO S3 'strata-backup/none'".to_owned(),
                "58P01",
                "WITH INIT starts a set there",
            ),
            (
                "BACKUP DATABASE db WITH SPLIT PARTITIONS TO S3 'strata-backup/none'".to_owned(),
                "0A000",
                "not supported",
            ),
        ] {
            said.push(refusal(A, &sql, code, says).await?);
        }

        exec(
            &client,
            &format!(
                "INSERT INTO inc SELECT value, value FROM generate_series({}, {}) AS value",
                COL_ROWS + 1,
                2 * COL_ROWS
            ),
        )
        .await?;
        wait_until(BOUND, "inc to be flushed again", || async {
            Ok(hot("inc", leaves).await? == 0)
        })
        .await?;
        exec(
            &client,
            &format!("BACKUP DATABASE db WITH DIFFERENTIAL TO S3 '{SET}'"),
        )
        .await?;
        let line = a
            .log()?
            .lines()
            .filter(|line| line.contains("backup written"))
            .last()
            .map(str::to_owned)
            .context("no backup written")?;
        let copied = log_number(&line, "copied")?;
        let generation = log_number(&line, "generation")?;
        let files = backed_up_files("strata-backup", "set/db.backup").await?;
        let mut listed = BTreeSet::new();
        for dsn in &self.leaves[..2] {
            listed.extend(column(&connect(dsn).await?, SEGMENT_FILES).await?);
        }
        let had = first
            .iter()
            .filter_map(|key| key.strip_prefix("files/"))
            .filter(|path| listed.contains(*path))
            .count();
        ensure!(
            files == listed,
            "the set has files {files:?}, the leaves list {listed:?}"
        );
        ensure!(
            generation == 1 && copied == listed.len() - had && copied > 0,
            "the differential backup is generation {generation} and copied {copied} of {} \
             files, {had} of them in the set already",
            listed.len()
        );
        let now = objects("strata-backup", "set/db.backup").await?;
        let stale: Vec<_> = now.iter().filter(|key| key.starts_with("g0/")).collect();
        ensure!(
            stale.is_empty() && now.iter().any(|key| key.starts_with("g1/")),
            "after the differential backup: {now:?}"
        );
        said.push(format!("{copied} of {} files copied", listed.len()));
        Ok(said.join(" | "))
    }

    /// C, on the same two leaves, dies once its copies are written; A's BACKUP to the same
    /// location deletes them and writes its own.
    async fn failed(&mut self, env: &[(&str, &str)], a: &Aggregator) -> Result<String> {
        let mut env = env.to_vec();
        env.push(("STRATA_FAILPOINT", "backup_copied"));
        let c = self.start(C, &env).await?;
        let cut = connect(&dsn(C))
            .await?
            .simple_query(&format!("BACKUP DATABASE db TO S3 '{FAILED}'"))
            .await;
        ensure!(cut.is_err(), "the BACKUP through C was not cut off");
        drop(c);
        let left = objects("strata-backup", "failed/db.backup").await?;
        ensure!(
            !left.is_empty() && !left.contains(MANIFEST),
            "C left {left:?}"
        );
        exec(
            &connect(&dsn(A)).await?,
            &format!("BACKUP DATABASE db TO S3 '{FAILED}'"),
        )
        .await?;
        ensure!(
            a.log()?.contains("deleted what a failed backup left"),
            "A did not say it deleted the leftovers"
        );
        let now = objects("strata-backup", "failed/db.backup").await?;
        let first = objects("strata-backup", "set/db.backup").await?;
        let copies = |keys: &BTreeSet<String>| -> BTreeSet<String> {
            keys.iter()
                .filter_map(|key| key.split_once('/').map(|(_, rest)| rest.to_owned()))
                .filter(|key| !key.starts_with("segments/"))
                .collect()
        };
        ensure!(
            now.contains(MANIFEST) && copies(&now) == copies(&first),
            "after the BACKUP over the leftovers: {now:?}"
        );
        Ok(format!("{} objects left, then deleted", left.len()))
    }

    /// Backup "nightly" while A and B transfer between accounts across leaves. A pauses it right
    /// after its snapshots, while B commits marker rows and is refused DDL.
    async fn under_load(&mut self, a: &Aggregator) -> Result<()> {
        let stop = Arc::new(AtomicBool::new(false));
        let transfers = [
            tokio::spawn(transfer(A, stop.clone())),
            tokio::spawn(transfer(B, stop.clone())),
        ];
        tokio::time::sleep(Duration::from_secs(1)).await;
        let client = connect(&dsn(A)).await?;
        let backup = tokio::spawn(async move {
            client
                .simple_query(&format!("BACKUP DATABASE db TO S3 '{NIGHTLY}'"))
                .await
        });
        let paused = wait_until(BOUND, "the backup to take its snapshots", || async {
            Ok(a.log()?.contains("pausepoint reached"))
        })
        .await;
        let during = async {
            paused?;
            let message = refusal(
                B,
                "CREATE TABLE late (id bigint PRIMARY KEY) WITH (shard_key = 'id')",
                "55006",
                "BACKUP or RESTORE is running",
            )
            .await?;
            exec(
                &connect(&dsn(B)).await?,
                "INSERT INTO marker SELECT value FROM generate_series(1, 100) AS value",
            )
            .await?;
            Ok(message)
        }
        .await;
        let backed_up = backup.await?;
        tokio::time::sleep(Duration::from_secs(1)).await;
        stop.store(true, Ordering::Relaxed);
        let mut done = 0;
        let mut failures = Vec::new();
        for t in transfers {
            let load = t.await??;
            done += load.done;
            failures.extend(load.failures);
        }
        self.report
            .detail("DDL is refused while BACKUP runs", during);
        let r = async {
            backed_up.map_err(|e| anyhow::anyhow!("BACKUP failed: {}", message(&e)))?;
            ensure!(
                failures.is_empty() && done > 0,
                "{done} transfers, failures: {failures:?}"
            );
            let marker = scalar(&connect(&dsn(A)).await?, "SELECT count(*) FROM marker").await?;
            ensure!(marker == "100", "marker has {marker} rows");
            Ok(format!("{done} transfers alongside"))
        }
        .await;
        self.report
            .detail("BACKUP runs alongside transfers, which do not fail", r);
        Ok(())
    }

    /// Every table dropped, and their files collected; a backup with other partitions refused;
    /// the partitions rebalanced onto the third leaf.
    async fn emptied(&mut self) -> Result<()> {
        let client = connect(&dsn(A)).await?;
        for table in TABLES {
            exec(&client, &format!("DROP TABLE {table}")).await?;
        }
        exec(
            &client,
            "ALTER DEFAULT PRIVILEGES REVOKE SELECT ON TABLES FROM bk_reader",
        )
        .await?;
        let db = scalar(&client, "SELECT current_database()").await?;
        exec(
            &client,
            &format!("ALTER DATABASE {db} CONNECTION LIMIT -1 IS_TEMPLATE false"),
        )
        .await?;
        let r = refusal(
            A,
            &format!("RESTORE DATABASE db FROM S3 '{V1}'"),
            "55000",
            "the backup has 8 partitions, routed from 8, and this cluster 16",
        )
        .await;
        self.report
            .detail("RESTORE refuses a backup taken before SPLIT PARTITIONS", r);
        let r = async {
            let started = Instant::now();
            wait_until(
                BOUND * 2,
                "GC to delete the dropped tables' files",
                || async {
                    let mut files = 0;
                    for table in TABLES {
                        files += segment_files(table).await?;
                    }
                    Ok(files == 0)
                },
            )
            .await?;
            Ok(secs(started.elapsed()))
        }
        .await;
        self.report
            .detail("GC deletes the dropped tables' segment files", r);
        let moved = affected(&client, "REBALANCE PARTITIONS").await?;
        let map = map(&self.leaves).await?;
        ensure!(
            moved > 0 && map.contains(&2),
            "REBALANCE moved {moved} partitions: {map:?}"
        );
        // The type moves with the partitions; RESTORE needs a cluster without types.
        let r = async {
            let oid = scalar(&client, "SELECT 'bk_mood'::regtype::oid::text").await?;
            for dsn in &self.leaves {
                let missing = column(
                    &connect(dsn).await?,
                    &TYPE_MISSING.replace("$1", &format!("'{oid}'")),
                )
                .await?;
                ensure!(missing.is_empty(), "{dsn}: {missing:?} lack bk_mood");
            }
            exec(&client, "DROP TYPE bk_mood").await?;
            for dsn in &self.leaves {
                let left = scalar(
                    &connect(dsn).await?,
                    "SELECT count(*) FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace \
                     WHERE n.nspname ~ '^p[0-9]+$' AND t.typname LIKE 'enum %'",
                )
                .await?;
                ensure!(left == "0", "{dsn} keeps {left} types after DROP TYPE");
            }
            Ok(oid)
        }
        .await;
        self.report.detail(
            "REBALANCE makes the types on the leaf the partitions move to, and DROP TYPE drops \
             them on every leaf",
            r,
        );
        // As a new cluster's leaves, which number segments from 1: the files restored keep their
        // ids, and the leaves must number new ones past them.
        for dsn in &self.leaves {
            exec(
                &connect(dsn).await?,
                "ALTER SEQUENCE strata.segment_id RESTART",
            )
            .await?;
        }
        Ok(())
    }

    /// C, with a GC grace period of 1 ms, cannot commit a RESTORE within half of it: it leaves
    /// no table behind, on meta or on any leaf, and nothing prepared.
    async fn too_slow(&mut self) -> Result<()> {
        let c = self.start(C, &[("STRATA_GC_GRACE_MS", "1")]).await?;
        let r = async {
            let message = refusal(
                C,
                &format!("RESTORE DATABASE db FROM S3 '{NIGHTLY}'"),
                "55000",
                "past half the GC grace period",
            )
            .await?;
            let meta = connect(&meta()?).await?;
            let n = scalar(&meta, "SELECT count(*) FROM strata_tables").await?;
            ensure!(n == "0", "meta has {n} tables");
            ensure!(
                prepared(&meta).await? == 0,
                "meta has prepared transactions"
            );
            for dsn in &self.leaves {
                let leaf = connect(dsn).await?;
                let n = scalar(&leaf, "SELECT count(*) FROM strata.tables").await?;
                ensure!(n == "0", "{dsn} lists {n} tables");
                let n = scalar(
                    &leaf,
                    "SELECT count(*) FROM pg_tables WHERE schemaname ~ '^p[0-9]+$'",
                )
                .await?;
                ensure!(n == "0", "{dsn} has {n} partition tables");
                ensure!(
                    prepared(&leaf).await? == 0,
                    "{dsn} has prepared transactions"
                );
            }
            Ok(message)
        }
        .await;
        drop(c);
        self.report.detail(
            "a RESTORE past half the GC grace period rolls back everywhere",
            r,
        );
        Ok(())
    }

    async fn restored(&mut self, quiet: &[Vec<Vec<String>>]) -> Result<()> {
        let client = connect(&dsn(A)).await?;
        let started = Instant::now();
        let r = exec(&client, &format!("RESTORE DATABASE db FROM S3 '{NIGHTLY}'"))
            .await
            .map(|()| secs(started.elapsed()));
        self.report
            .detail("RESTORE into the emptied, rebalanced cluster", r);

        let r = async {
            let total = first_row(&client, "SELECT count(*), sum(balance) FROM acct").await?;
            let want = [ACCOUNTS.to_string(), (ACCOUNTS * BALANCE).to_string()];
            ensure!(total == want, "acct holds {total:?}, not {want:?}");
            let marker = scalar(&client, "SELECT count(*) FROM marker").await?;
            ensure!(
                marker == "0",
                "marker has {marker} rows from after the snapshots"
            );
            let privileges = format!("{:?}", quiet[4]);
            ensure!(
                privileges.contains("bk_reader=r/postgres") && privileges.contains("\"bk_reader\""),
                "the grant and the owner were not made before the backups: {privileges}"
            );
            let defaults = format!("{:?}", quiet[5]);
            ensure!(
                defaults.contains("bk_reader=r/postgres"),
                "the default privileges were not set before the backups: {defaults}"
            );
            let options = format!("{:?}", quiet[6]);
            ensure!(
                options == r#"[["50", "t"]]"#,
                "the database's options were not set before the backups: {options}"
            );
            let types = format!("{:?}", quiet[7]);
            ensure!(
                types.contains("bk_reader=U/postgres") && !types.contains("bk_gone"),
                "the types were not made before the backups: {types}"
            );
            ensure!(
                contents(&client).await? == quiet,
                "col, region, doc, their privileges, the default privileges, the database's \
                 options or the types read otherwise than before the backups"
            );
            let oid = &quiet[7][0][0];
            for dsn in &self.leaves {
                let missing = column(
                    &connect(dsn).await?,
                    &TYPE_MISSING.replace("$1", &format!("'{oid}'")),
                )
                .await?;
                ensure!(missing.is_empty(), "{dsn}: {missing:?} lack bk_mood");
            }
            // The type is the restored cluster's to alter: its labels are no other meta's
            // transaction's, and the leaves know it by its oid.
            exec(&client, "ALTER TYPE bk_mood ADD VALUE 'new'").await?;
            exec(&client, "ALTER TYPE bk_mood RENAME VALUE 'new' TO 'newer'").await?;
            let tagged = scalar(
                &client,
                "SELECT count(*) FROM doc WHERE body ->> 'tag' = 't3'",
            )
            .await?;
            let want = (1..=DOCS).filter(|i| i % 7 == 3).count();
            ensure!(
                tagged == want.to_string(),
                "{tagged} docs tagged t3, not {want}"
            );
            Ok(String::new())
        }
        .await;
        self.report.detail(
            "the restore holds the accounts' total, nothing committed after the snapshots, and \
             every other table as it was, with its owner and grants",
            r,
        );

        let r = self.placement().await;
        self.report
            .detail("each partition is restored on the leaf the map has now", r);

        let r = async {
            refusal(
                A,
                "INSERT INTO acct VALUES (1, 0)",
                "23505",
                "duplicate key",
            )
            .await?;
            // Id 1 is in a segment: only its key table knows it.
            refusal(
                A,
                "INSERT INTO col (id, v) VALUES (1, 1)",
                "23505",
                "duplicate key",
            )
            .await?;
            exec(
                &client,
                "INSERT INTO doc (body, amount) SELECT '{}', 1 FROM generate_series(1, 50) AS value",
            )
            .await?;
            let ids = first_row(&client, "SELECT count(*), count(DISTINCT id) FROM doc").await?;
            let want = (DOCS + 50).to_string();
            ensure!(ids == [want.clone(), want], "doc ids: {ids:?}");
            Ok(String::new())
        }
        .await;
        self.report.detail(
            "keys, in rows and segments alike, and serial ids hold after the restore",
            r,
        );

        let r = self.incarnations().await;
        self.report.detail(
            "restored tables get incarnations past every one before, the same on meta and the \
             leaves",
            r,
        );

        // B's catalog has the tables dropped before the restore.
        let r = async {
            retried(B, "SELECT sum(balance) FROM acct").await?;
            let sum = scalar(&connect(&dsn(B)).await?, "SELECT sum(balance) FROM acct").await?;
            ensure!(sum == (ACCOUNTS * BALANCE).to_string(), "B reads {sum}");
            Ok(String::new())
        }
        .await;
        self.report.detail(
            "an aggregator that knew the dropped tables reads the restored ones",
            r,
        );

        // Past the flush threshold in every partition: every leaf flushes new segments, numbered
        // past the restored ones; then past the grace period, which the restored files outlive.
        let c = self.start(C, &[]).await?;
        let r = async {
            exec(
                &client,
                "INSERT INTO col (id, v, w) SELECT value AS id, 0 AS v, 0 AS w \
                 FROM generate_series(1000001, 1012000) AS value",
            )
            .await?;
            wait_until(BOUND, "col to be flushed", || async {
                Ok(hot("col", &self.leaves).await? == 0)
            })
            .await?;
            tokio::time::sleep(Duration::from_millis(GRACE_MS + 2000)).await;
            segments_present().await?;
            // Through C, whose cache is empty: A's would still hold a restored file a new flush
            // had overwritten in the bucket.
            let after = contents(&connect(&dsn(C)).await?).await?;
            let old: Vec<Vec<String>> = after[0]
                .iter()
                .filter(|row| row[0].parse::<i64>().is_ok_and(|id| id < 1_000_001))
                .cloned()
                .collect();
            ensure!(
                old == quiet[0],
                "col's restored rows changed after new flushes"
            );
            // vg's segments answer from their restored graphs: one row each with ef_search 1,
            // where reading them would give 100. A graph file missing fails the query.
            let c_client = connect(&dsn(C)).await?;
            exec(&c_client, "SET hnsw.ef_search = 1").await?;
            let found = scalar(
                &c_client,
                "SELECT count(*) FROM (SELECT id FROM vg ORDER BY v <-> '[40,40,40]' LIMIT 100) s",
            )
            .await?;
            let mut segments = 0;
            for dsn in &self.leaves {
                let leaf = connect(dsn).await?;
                let sql = "SELECT count(*) FROM strata.segments WHERE table_name = 'vg'";
                segments += parse::<i64>(&scalar(&leaf, sql).await?)?;
            }
            ensure!(
                (1..=segments).contains(&parse::<i64>(&found)?),
                "{found} of vg's rows with hnsw.ef_search = 1, from {segments} segments"
            );
            Ok(String::new())
        }
        .await;
        drop(c);
        self.report.detail(
            "new flushes leave the restored segments alone, and GC keeps their files and graphs",
            r,
        );
        Ok(())
    }

    /// For each partition, its tables are on the leaf the map has, and nowhere else; the third
    /// leaf, which held nothing at the backup, hosts some of them.
    async fn placement(&self) -> Result<String> {
        let map = map(&self.leaves).await?;
        let mut leaves = Vec::new();
        for dsn in &self.leaves {
            leaves.push(connect(dsn).await?);
        }
        let mut accounts = 0;
        for (p, &home) in map.iter().enumerate() {
            for (l, leaf) in leaves.iter().enumerate() {
                let sql = format!(
                    "SELECT count(*) FROM pg_tables WHERE schemaname = 'p{p}' AND tablename = 'acct'"
                );
                let n = scalar(leaf, &sql).await?;
                let want = if l == home { "1" } else { "0" };
                ensure!(n == want, "leaf {l} has {n} acct tables of partition {p}");
            }
            let n = scalar(&leaves[home], &format!("SELECT count(*) FROM p{p}.acct")).await?;
            accounts += parse::<i64>(&n)?;
        }
        ensure!(
            accounts == ACCOUNTS,
            "the partitions hold {accounts} accounts"
        );
        let third = (0..map.len()).filter(|&p| map[p] == 2).count();
        Ok(format!("{third} partitions on the third leaf"))
    }

    async fn incarnations(&self) -> Result<String> {
        let meta = connect(&meta()?).await?;
        let low = first_row(
            &meta,
            "SELECT (SELECT min(incarnation) FROM strata_tables) > \
                    greatest((SELECT max(created) FROM strata_tables), \
                             (SELECT max(created) FROM strata_indexes))",
        )
        .await?;
        ensure!(low == ["t"], "an incarnation is not past every created");
        let want = rows(
            &meta,
            "SELECT name, incarnation FROM strata_tables ORDER BY name",
        )
        .await?;
        for dsn in &self.leaves {
            let leaf = connect(dsn).await?;
            let got = rows(
                &leaf,
                "SELECT name, incarnation FROM strata.tables ORDER BY name",
            )
            .await?;
            ensure!(got == want, "{dsn} lists {got:?}, meta {want:?}");
        }
        Ok(String::new())
    }
}

/// What QUIET reads through `client`.
async fn contents(client: &tokio_postgres::Client) -> Result<Vec<Vec<Vec<String>>>> {
    let mut contents = Vec::new();
    for sql in QUIET {
        contents.push(rows(client, sql).await?);
    }
    Ok(contents)
}

/// The manifest's name in a backup's directory.
const MANIFEST: &str = "manifest.json";

fn bucket(bucket: &str) -> Result<object_store::aws::AmazonS3> {
    Ok(object_store::aws::AmazonS3Builder::new()
        .with_endpoint(std::env::var("STRATA_S3_ENDPOINT")?)
        .with_bucket_name(bucket)
        .with_region(std::env::var("STRATA_S3_REGION")?)
        .with_access_key_id(std::env::var("STRATA_S3_ACCESS_KEY")?)
        .with_secret_access_key(std::env::var("STRATA_S3_SECRET_KEY")?)
        .with_allow_http(true)
        .build()?)
}

/// The objects under `dir` in `bucket`, by their keys below it.
async fn objects(bucket_name: &str, dir: &str) -> Result<BTreeSet<String>> {
    let prefix = format!("{dir}/");
    let objects: Vec<_> = bucket(bucket_name)?
        .list(Some(&Path::from(dir)))
        .try_collect()
        .await
        .with_context(|| format!("list {bucket_name}/{prefix}"))?;
    Ok(objects
        .into_iter()
        .map(|o| {
            o.location
                .as_ref()
                .strip_prefix(&prefix)
                .unwrap_or_default()
                .to_owned()
        })
        .collect())
}

/// The first bytes of object `key`.
async fn object_head(bucket_name: &str, key: &str) -> Result<Vec<u8>> {
    let bytes = bucket(bucket_name)?
        .get(&Path::from(key))
        .await
        .with_context(|| format!("download {bucket_name}/{key}"))?
        .bytes()
        .await?;
    Ok(bytes[..bytes.len().min(4)].to_vec())
}

/// The segment files backup `dir` in `bucket` holds, by the path they came from.
async fn backed_up_files(bucket: &str, dir: &str) -> Result<BTreeSet<String>> {
    Ok(objects(bucket, dir)
        .await?
        .into_iter()
        .filter_map(|key| key.strip_prefix("files/").map(str::to_owned))
        .collect())
}

/// Hot rows of `table` in every partition, each read on the leaf meta's map has it on.
async fn hot(table: &str, leaves: &[String]) -> Result<i64> {
    let map = map(leaves).await?;
    let mut clients = Vec::new();
    for dsn in leaves {
        clients.push(connect(dsn).await?);
    }
    let mut n = 0;
    for (p, &leaf) in map.iter().enumerate() {
        let sql = format!("SELECT count(*) FROM p{p}.{table}");
        n += parse::<i64>(&scalar(&clients[leaf], &sql).await?)?;
    }
    Ok(n)
}
