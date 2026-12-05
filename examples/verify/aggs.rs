//! T7: two aggregators on one cluster. They start at the same time on an empty cluster; the
//! resolver of one leaves the commits the other has in flight alone (also at its startup),
//! finishes the transactions of one that died without anyone restarting anything, and fences off
//! one it took for dead, which then cannot report a commit; two flushers move every row exactly
//! once. Tables created, dropped or recreated through one aggregator reach the other at its next
//! statement on them (D16): a statement already planned with the old definition fails with 40001
//! before it writes anything, and its retry uses the new one. Reads across leaves through one see
//! a commit of the other on all leaves or on none (D25). SHOW PROCESSLIST through either lists the
//! sessions of both, and KILL through one reaches the other's (D29). The suite starts, freezes and
//! kills its own aggregators, so it runs on any cluster.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail, ensure};
use tokio::task::JoinHandle;

use crate::common::*;
use crate::l5a::in_doubt;

const A: &str = "127.0.0.1:5433";
const B: &str = "127.0.0.1:5434";
/// What a resolver (a pass every two seconds) and the flushers get to finish their work in.
const BOUND: Duration = Duration::from_secs(30);

pub async fn checks(bin: &str, out: &str) -> Result<()> {
    let mut suite = Suite {
        bin: bin.to_owned(),
        out: PathBuf::from(out),
        starts: 0,
        leaves: std::env::var("STRATA_LEAVES")?
            .split(',')
            .map(str::to_owned)
            .collect(),
        report: Report::default(),
    };
    let (a, b) = suite.concurrent_startup().await?;
    let b = suite.ddl_visibility(b).await?;
    suite.two_flushers(&a, &b).await?;
    let r = crate::resolver::one_leads(&[("A", &a), ("B", &b)]);
    suite
        .report
        .detail("one aggregator at a time runs the resolver's passes", r);
    suite.ids_through_both().await?;
    suite.processes_through_both(&a, &b).await?;
    let r = roles_through_both().await;
    suite.report.detail(
        "a role created or changed through A logs in through B at once, its settings with it; \
         CONNECTION LIMIT counts the sessions of both",
        r,
    );
    let b = suite.oids_through_both(b).await?;
    drop((a, b));
    suite.live_commit_left_alone().await?;
    let b = suite.start(B, &[]).await?;
    suite.dead_owner_resolved(&b).await?;
    let r = suite.commits_read_whole().await;
    suite.report.detail(
        "reads across leaves while A commits see all of its rows or none, in a statement and in a block",
        r,
    );
    let r = suite.fenced(&b).await;
    suite
        .report
        .detail("an A that B took for dead cannot report a commit", r);
    let r = no_panics(&suite.out);
    suite.report.detail("no aggregator panicked", r);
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
        let log = self.log_path(listen);
        let mut env = env.to_vec();
        env.push(("STRATA_LISTEN", listen));
        Aggregator::start(&self.bin, log, &env).await
    }

    fn log_path(&mut self, listen: &str) -> PathBuf {
        self.starts += 1;
        let name = if listen == A { "a" } else { "b" };
        self.out
            .join(format!("{:02}-{name}-aggregator.log", self.starts))
    }

    /// Both aggregators boot at once on the empty cluster: one creates meta's tables, the
    /// partition map and the leaves' schemas, the other must neither fail on them nor create them
    /// twice. Then A creates the suite's tables, and B restarts to learn them.
    async fn concurrent_startup(&mut self) -> Result<(Aggregator, Aggregator)> {
        let (log_a, log_b) = (self.log_path(A), self.log_path(B));
        let (a, b) = tokio::join!(
            Aggregator::start(&self.bin, log_a, &[("STRATA_LISTEN", A)]),
            Aggregator::start(&self.bin, log_b, &[("STRATA_LISTEN", B)]),
        );
        let started = async {
            let (a, b) = (a?, b?);
            let ids = (aggregator_id(&a)?, aggregator_id(&b)?);
            ensure!(ids.0 != ids.1, "both aggregators have id {}", ids.0);
            let meta = connect(&meta()?).await?;
            let row = first_row(
                &meta,
                "SELECT count(*), count(DISTINCT id) FROM strata_partitions",
            )
            .await?;
            let want = PARTITIONS.to_string();
            ensure!(
                row == [want.clone(), want],
                "strata_partitions holds (rows, ids) {row:?}"
            );
            Ok((a, b, ids))
        }
        .await;
        let (a, b) = match started {
            Ok((a, b, ids)) => {
                self.report.detail(
                    "two aggregators boot at once on an empty cluster",
                    Ok(format!("ids {} and {}", ids.0, ids.1)),
                );
                (a, b)
            }
            Err(e) => {
                self.report
                    .detail("two aggregators boot at once on an empty cluster", Err(e));
                bail!("the suite needs two aggregators");
            }
        };
        let via_a = connect(&dsn(A)).await?;
        exec(
            &via_a,
            "CREATE TABLE acct (id bigint PRIMARY KEY, balance bigint NOT NULL) \
             WITH (shard_key = 'id')",
        )
        .await?;
        exec(
            &via_a,
            "CREATE TABLE col (id bigint NOT NULL, v bigint NOT NULL) \
             WITH (shard_key = 'id', storage = 'columnstore')",
        )
        .await?;
        drop(b);
        let b = self.start(B, &[]).await?;
        Ok((a, b))
    }

    /// DDL through A reaches B without a restart (D16). B's flusher, which reloads the catalog on
    /// each pass, is held off: what is checked is that B's statements alone find the change.
    async fn ddl_visibility(&mut self, b: Aggregator) -> Result<Aggregator> {
        drop(b);
        let b = self
            .start(B, &[("STRATA_FLUSH_INTERVAL_MS", "3600000")])
            .await?;
        let via_a = connect(&dsn(A)).await?;
        let create = "CREATE TABLE seen (id bigint PRIMARY KEY) WITH (shard_key = 'id')";
        exec(&via_a, create).await?;
        exec(&via_a, "INSERT INTO seen VALUES (1), (2), (3)").await?;
        let r = expect(B, "SELECT count(*) FROM seen", "3").await;
        self.report
            .detail("created through A: B reads it at once", r);
        let r = async {
            let message = refusal(B, create, "42P07", "already exists").await?;
            expect(A, "SELECT count(*) FROM seen", "3").await?;
            let meta = connect(&meta()?).await?;
            let n = scalar(
                &meta,
                "SELECT count(*) FROM strata_tables WHERE name = 'seen'",
            )
            .await?;
            ensure!(n == "1", "meta lists seen {n} times");
            Ok(message)
        }
        .await;
        self.report.detail(
            "created through A: B's CREATE of the same name fails, A's table intact",
            r,
        );

        exec(&via_a, "DROP TABLE seen").await?;
        // B planned the INSERT with the table it knew; the leaves turn it away, and B reloads.
        let r = refusal(B, "INSERT INTO seen VALUES (4)", "40001", "retry").await;
        self.report.detail(
            "dropped through A: B's first statement on it fails with 40001",
            r,
        );
        for (what, sql, code, says) in [
            (
                "SELECT",
                "SELECT count(*) FROM seen",
                "42P01",
                "does not exist",
            ),
            ("DROP", "DROP TABLE seen", "42P01", "does not exist"),
        ] {
            let r = refusal(B, sql, code, says).await;
            self.report
                .detail(&format!("dropped through A: then B's {what} fails"), r);
        }
        let r = absent(&self.leaves, "seen").await;
        self.report.detail(
            "dropped through A: nothing of it left in meta or on a leaf",
            r,
        );

        let r = self.recreated(&via_a).await;
        self.report.detail(
            "recreated through A with another shard key: B's INSERT fails with 40001 and its retry \
             puts every row where the new shard key says",
            r,
        );
        let r = self.join_recreated(&via_a).await;
        self.report.detail(
            "a reference table recreated through A: B's join of it on the leaves fails with 40001 \
             and its retry reads the new table",
            r,
        );
        let r = self.altered(&via_a).await;
        self.report.detail(
            "altered through A: B's INSERT planned with the old columns fails with 40001, and its \
             retry writes the new ones",
            r,
        );
        drop(b);
        self.start(B, &[]).await
    }

    /// B knows `re` sharded by id; A drops it and creates it sharded by k. Written by the old
    /// shard key, a row would sit in a partition a read by k never looks in.
    async fn recreated(&self, via_a: &tokio_postgres::Client) -> Result<String> {
        const ROWS: i64 = 100;
        let create = |key: &str| {
            format!(
                "CREATE TABLE re (id bigint NOT NULL, k bigint NOT NULL) WITH (shard_key = '{key}')"
            )
        };
        exec(via_a, &create("id")).await?;
        expect(B, "SELECT count(*) FROM re", "0").await?;
        exec(via_a, "DROP TABLE re").await?;
        exec(via_a, &create("k")).await?;
        let insert = format!(
            "INSERT INTO re SELECT value, value * 7 FROM generate_series(1, {ROWS}) AS value"
        );
        let message = refusal(B, &insert, "40001", "retry").await?;
        expect(A, "SELECT count(*) FROM re", "0").await?;
        exec(&connect(&dsn(B)).await?, &insert).await?;
        for id in 1..=ROWS {
            let found = scalar(
                via_a,
                &format!("SELECT count(*) FROM re WHERE k = {}", id * 7),
            )
            .await?;
            ensure!(found == "1", "a read by k finds {found} rows for id {id}");
        }
        expect(B, "SELECT count(*) FROM re", &ROWS.to_string()).await?;
        exec(via_a, "DROP TABLE re").await?;
        Ok(message)
    }

    /// B joins `fact` with the reference table `dim` on the leaves; A recreates `dim`. The leaves
    /// hold a new table by the old name, so the join's guard must check `dim` as well as `fact`:
    /// read by the old definition, the new rows would come back unnoticed (D30).
    async fn join_recreated(&self, via_a: &tokio_postgres::Client) -> Result<String> {
        let create = "CREATE REFERENCE TABLE dim (id bigint PRIMARY KEY, name text NOT NULL)";
        let insert = |name: &str| {
            format!(
                "INSERT INTO dim SELECT value, '{name}' || value FROM generate_series(1, 20) AS value"
            )
        };
        exec(
            via_a,
            "CREATE TABLE fact (id bigint PRIMARY KEY, d bigint NOT NULL) WITH (shard_key = 'id')",
        )
        .await?;
        exec(
            via_a,
            "INSERT INTO fact SELECT value AS id, value AS d FROM generate_series(1, 20) AS value",
        )
        .await?;
        exec(via_a, create).await?;
        exec(via_a, &insert("old")).await?;
        let join = "SELECT dim.name FROM fact JOIN dim ON dim.id = fact.d WHERE fact.id = 7";
        expect(B, join, "old7").await?;
        let plan = rows(&connect(&dsn(B)).await?, &format!("EXPLAIN {join}"))
            .await?
            .concat()
            .join("\n");
        ensure!(
            plan.lines()
                .any(|l| l.contains("PartitionScanExec") && l.contains("JOIN")),
            "B does not run the join on the leaves:\n{plan}"
        );
        exec(via_a, "DROP TABLE dim").await?;
        exec(via_a, create).await?;
        exec(via_a, &insert("new")).await?;
        let message = refusal(B, join, "40001", "retry").await?;
        expect(B, join, "new7").await?;
        exec(via_a, "DROP TABLE dim").await?;
        exec(via_a, "DROP TABLE fact").await?;
        Ok(message)
    }

    /// B knows `alt` with column b; A drops it and adds c with a DEFAULT. Planned with the old
    /// columns, B's INSERT would name b, which the leaves no longer have, and leave c out. A
    /// column's new type reaches B too.
    async fn altered(&self, via_a: &tokio_postgres::Client) -> Result<String> {
        exec(
            via_a,
            "CREATE TABLE alt (id bigint PRIMARY KEY, a int, b text) WITH (shard_key = 'id')",
        )
        .await?;
        exec(via_a, "INSERT INTO alt VALUES (1, 1, 'x')").await?;
        expect(B, "SELECT count(*) FROM alt", "1").await?;
        exec(
            via_a,
            "ALTER TABLE alt DROP COLUMN b, ADD COLUMN c int DEFAULT 3",
        )
        .await?;
        let insert = "INSERT INTO alt (id, a) VALUES (2, 2)";
        let message = refusal(B, insert, "40001", "retry").await?;
        exec(&connect(&dsn(B)).await?, insert).await?;
        expect(A, "SELECT sum(c) FROM alt", "6").await?;
        expect(B, "SELECT sum(c) FROM alt", "6").await?;
        // B learns the new type from meta's record of the table, which must have it too.
        exec(via_a, "ALTER TABLE alt ALTER COLUMN a TYPE bigint").await?;
        exec(via_a, "UPDATE alt SET a = 5000000000 WHERE id = 1").await?;
        // Not by the shard key: the fast path passes the leaf's text through without the type.
        let select = "SELECT max(a) FROM alt";
        refusal(B, select, "40001", "retry").await?;
        expect(B, select, "5000000000").await?;
        exec(via_a, "DROP TABLE alt").await?;
        Ok(message)
    }

    /// Rows inserted through both aggregators at once and flushed by both flushers: each row is
    /// read exactly once through either aggregator, and every segment listed has its file.
    async fn two_flushers(&mut self, a: &Aggregator, b: &Aggregator) -> Result<()> {
        let (via_a, via_b) = (connect(&dsn(A)).await?, connect(&dsn(B)).await?);
        let insert = |low: i64, high: i64| {
            format!(
                "INSERT INTO col SELECT value AS id, value AS v \
                 FROM generate_series({low}, {high}) AS value"
            )
        };
        let (sql_a, sql_b) = (insert(1, 40_000), insert(40_001, 80_000));
        let (ra, rb) = tokio::join!(exec(&via_a, &sql_a), exec(&via_b, &sql_b));
        ra?;
        rb?;
        let r = async {
            flushed("col", BOUND).await?;
            let want = ["80000", "3200040000", "80000"].map(str::to_owned);
            for client in [&via_a, &via_b] {
                let row = first_row(
                    client,
                    "SELECT count(*), sum(v), count(DISTINCT id) FROM col",
                )
                .await?;
                ensure!(row == want, "col reads {row:?}, want {want:?}");
            }
            let flushes = |agg: &Aggregator| -> Result<usize> {
                Ok(agg.log()?.matches(" flush table=col ").count())
            };
            Ok(format!(
                "A flushed {} times, B {}; {}",
                flushes(a)?,
                flushes(b)?,
                segments_present().await?
            ))
        }
        .await;
        self.report
            .detail("two flushers move every row exactly once", r);
        Ok(())
    }

    /// A serial column written through both aggregators at once: each takes ids from blocks it
    /// reserved in meta, so no id is given twice.
    async fn ids_through_both(&mut self) -> Result<()> {
        let (via_a, via_b) = (connect(&dsn(A)).await?, connect(&dsn(B)).await?);
        exec(
            &via_a,
            "CREATE TABLE ids (id bigserial PRIMARY KEY, via text NOT NULL)",
        )
        .await?;
        let r = async {
            let (ra, rb) = tokio::join!(write_ids(&via_a, "a"), write_ids(&via_b, "b"));
            ra?;
            rb?;
            let row = first_row(&via_b, "SELECT count(*), count(DISTINCT id) FROM ids").await?;
            ensure!(row == ["4600", "4600"], "(rows, distinct ids) is {row:?}");
            let ranges = rows(
                &via_a,
                "SELECT via, min(id), max(id) FROM ids GROUP BY via ORDER BY via",
            )
            .await?;
            Ok(ranges
                .iter()
                .map(|r| format!("{} took ids {} to {}", r[0], r[1], r[2]))
                .collect::<Vec<_>>()
                .join(", "))
        }
        .await;
        self.report.detail(
            "a serial column written through A and B at once gets no id twice",
            r,
        );
        exec(&via_a, "DROP TABLE ids").await
    }

    /// SHOW PROCESSLIST through either aggregator lists the sessions of both, and KILL through one
    /// reaches a session of the other by its id alone (D29).
    async fn processes_through_both(&mut self, a: &Aggregator, b: &Aggregator) -> Result<()> {
        let r = async {
            let (id_a, id_b) = (aggregator_id(a)?, aggregator_id(b)?);
            let runner = connect(&dsn(B)).await?;
            // Its own connection task, which ends with the FATAL the server sends unasked.
            let (idle, idle_connection) =
                tokio_postgres::connect(&dsn(A), tokio_postgres::NoTls).await?;
            let idle_connection = tokio::spawn(idle_connection);
            let labels = [
                ("x_run", connection_id(&runner).await?),
                ("x_idle", connection_id(&idle).await?),
            ];
            let labels = &labels;
            let (via_a, via_b) = (connect(&dsn(A)).await?, connect(&dsn(B)).await?);
            exec(&runner, "SET application_name = 'x runner'").await?;
            let long = "SELECT count(*) FROM generate_series(1, 100000000000) AS value";
            let running = runner.simple_query(long);
            let killed = async {
                wait_until(BOUND, "B's statement to be listed through A", || async {
                    let list = processes(&via_a, "SHOW PROCESSLIST", labels).await?;
                    Ok(list.get("x_run").is_some_and(|row| row[4] == "Query"))
                })
                .await?;
                let through_a = processes(&via_a, "SHOW PROCESSLIST", labels).await?;
                let through_b = processes(&via_b, "SHOW PROCESSLIST", labels).await?;
                // pg_stat_activity through A shows B's session as B has it.
                let activity = scalar(
                    &via_a,
                    &format!(
                        "SELECT concat_ws('|', application_name, state, query, \
                         (backend_start < query_start)::text) FROM pg_stat_activity \
                         WHERE pid = {}",
                        through_a["x_run"][0]
                    ),
                )
                .await?;
                for (db, owner) in [("x_run", id_b), ("x_idle", id_a)] {
                    for (via, list) in [("A", &through_a), ("B", &through_b)] {
                        let row = list
                            .get(db)
                            .with_context(|| format!("{db} is not listed through {via}"))?;
                        let id: i64 = parse(&row[0])?;
                        ensure!(
                            id / 1_000_000 == owner,
                            "{db}'s id {id}, listed through {via}, is not aggregator {owner}'s"
                        );
                    }
                }
                exec(&via_a, &format!("KILL QUERY {}", through_a["x_run"][0])).await?;
                anyhow::Ok((Instant::now(), through_b["x_idle"][0].clone(), activity))
            };
            let (ran, killed) = tokio::join!(running, killed);
            let (at, idle_id, activity) = killed?;
            // Checked once the statement is stopped: a failure here leaves it running no longer.
            ensure!(
                activity == format!("x runner|active|{long}|true"),
                "pg_stat_activity through A shows B's session as {activity}"
            );
            let took = at.elapsed();
            match ran {
                Ok(_) => bail!("the statement KILL QUERY through A stopped on B completed"),
                Err(e) => ensure!(
                    e.code().is_some_and(|c| c.code() == "57014") && took < Duration::from_secs(5),
                    "the statement on B ended {} after KILL QUERY through A: {}",
                    secs(took),
                    message(&e)
                ),
            }
            exec(&via_b, &format!("KILL CONNECTION {idle_id}")).await?;
            let e = match tokio::time::timeout(Duration::from_secs(5), idle_connection).await {
                Err(_) => bail!("A's connection killed through B is still open"),
                Ok(ended) => match ended? {
                    Ok(()) => bail!("A's connection killed through B ended without an error"),
                    Err(e) => e,
                },
            };
            ensure!(
                e.code().is_some_and(|c| c.code() == "57P01"),
                "A's connection killed through B ended with {}",
                message(&e)
            );
            drop(idle);
            let gone = format!("KILL {}", id_b * 1_000_000 + 999_999);
            refusal(A, &gone, "42704", "no session").await?;
            signals_across(&via_a).await?;
            Ok(format!(
                "aggregators {id_a} and {id_b}; B's statement ended {} after KILL QUERY through A",
                secs(took)
            ))
        }
        .await;
        self.report.detail(
            "SHOW PROCESSLIST and pg_stat_activity through A or B list the sessions of both; KILL \
             through one reaches a session of the other, and the other decides who may signal it",
            r,
        );
        Ok(())
    }

    /// A relation's oid is the same through both aggregators, whatever each met first, and it is
    /// the one meta keeps (D75): 16384 + the number CREATE gave the table, which ALTER keeps. B's
    /// flusher, which reloads the catalog on each pass, is held off: B lists what A created
    /// because a catalog query reloads it.
    async fn oids_through_both(&mut self, b: Aggregator) -> Result<Aggregator> {
        drop(b);
        let b = self
            .start(B, &[("STRATA_FLUSH_INTERVAL_MS", "3600000")])
            .await?;
        let r = async {
            let (via_a, via_b) = (connect(&dsn(A)).await?, connect(&dsn(B)).await?);
            let list = "SELECT c.relname, c.oid, c.relnamespace FROM pg_catalog.pg_class c \
                        WHERE c.relname IN ('acct', 'col', 'oided', 'oided_v', 'oided_pkey', \
                        'oided_n') ORDER BY 1";
            // A numbers the tables it has before the new ones; B meets them all at once.
            rows(&via_a, list).await?;
            exec(
                &via_a,
                "CREATE TABLE oided (id bigint PRIMARY KEY, n text) WITH (shard_key = 'id')",
            )
            .await?;
            exec(&via_a, "CREATE INDEX oided_n ON oided (n)").await?;
            exec(&via_a, "CREATE VIEW oided_v AS SELECT id FROM oided").await?;
            exec(&via_a, "ALTER TABLE oided ADD COLUMN w int").await?;
            let (a, b) = (rows(&via_a, list).await?, rows(&via_b, list).await?);
            ensure!(a == b, "through A {a:?}, through B {b:?}");
            ensure!(a.len() == 6, "pg_class lists {a:?}");
            let meta = connect(&meta()?).await?;
            let created = scalar(
                &meta,
                "SELECT 16384 + created FROM strata_tables WHERE name = 'oided'",
            )
            .await?;
            let oided = a.iter().find(|r| r[0] == "oided").map(|r| r[1].clone());
            ensure!(
                oided.as_deref() == Some(created.as_str()),
                "oided's oid {oided:?}, 16384 + its created {created}"
            );
            exec(&via_a, "DROP VIEW oided_v; DROP TABLE oided").await?;
            Ok(format!("{a:?}"))
        }
        .await;
        self.report.detail(
            "a relation's oid is the same through A and B and after ALTER: 16384 + meta's created",
            r,
        );
        Ok(b)
    }

    /// B boots while A sits between PREPARE and its decision: B's startup resolver and its passes
    /// must leave A's transaction alone (before T7 they rolled it back under a commit A then
    /// reported).
    async fn live_commit_left_alone(&mut self) -> Result<()> {
        let a = self
            .start(A, &[("STRATA_PAUSEPOINT", "after_prepare")])
            .await?;
        let insert = spawn_insert(1001, 1100).await?;
        self.every_leaf_prepared().await?;
        let b = self.start(B, &[]).await?;
        let r = async {
            ensure!(
                !insert.is_finished(),
                "A's commit ended before B was up; the pause is too short to test anything"
            );
            match tokio::time::timeout(BOUND, insert).await {
                Err(_) => bail!("A's INSERT does not finish"),
                Ok(r) => r?.map_err(|e| anyhow!("A's INSERT failed: {}", message(&e)))?,
            }
            ensure_rows(1001, 1100, 100).await?;
            ensure!(
                !b.log()?.contains("recovered prepared transaction"),
                "B resolved a transaction"
            );
            settled().await
        }
        .await;
        self.report.detail(
            "B booting while A commits leaves A's transaction alone; A's INSERT commits",
            r,
        );
        drop(a);
        Ok(())
    }

    /// A dies between PREPARE and its decision, or after it: B, which keeps running, finishes the
    /// transaction with the recorded outcome, or with an abort when none was recorded.
    async fn dead_owner_resolved(&mut self, b: &Aggregator) -> Result<()> {
        for (failpoint, low, rows, action) in [
            ("after_decision", 2001, 100, "COMMIT"),
            ("after_prepare", 3001, 0, "ROLLBACK"),
        ] {
            let a = self.start(A, &[("STRATA_FAILPOINT", failpoint)]).await?;
            let id = aggregator_id(&a)?;
            let insert = spawn_insert(low, low + 99).await?;
            let r = async {
                wait_until(BOUND, "A to reach its failpoint", || async {
                    Ok(a.log()?.contains("failpoint reached"))
                })
                .await?;
                let died = Instant::now();
                ensure!(!a.wait()?.success(), "A exited cleanly at {failpoint}");
                // A's client lost its connection; the outcome is the record's, not the client's.
                let _ = insert.await;
                wait_until(BOUND, "B to resolve A's transaction", || async {
                    Ok(in_doubt().await? == (0, 0))
                })
                .await?;
                let took = died.elapsed();
                ensure_rows(low, low + 99, rows).await?;
                self.resolved_by(b, id, action)?;
                Ok(format!("{action} by B {} after A died", secs(took)))
            }
            .await;
            self.report.detail(
                &format!("A dies {failpoint}: B finishes its transaction, no restart"),
                r,
            );
        }
        Ok(())
    }

    /// A pauses after its first participant commits, with the rows on one leaf only. Reads through
    /// B that start then, a statement and a transaction block, must count all of the rows or none:
    /// before D25 they counted the committed leaf's.
    async fn commits_read_whole(&mut self) -> Result<String> {
        const SQL: &str = "SELECT count(*) FROM acct WHERE id BETWEEN 5001 AND 5100";
        let a = self
            .start(A, &[("STRATA_PAUSEPOINT", "after_first_commit")])
            .await?;
        let insert = spawn_insert(5001, 5100).await?;
        wait_until(BOUND, "A to pause between its commits", || async {
            Ok(a.log()?.contains("pausepoint reached"))
        })
        .await?;
        let leaves = connect_leaves().await?;
        let mut committed = 0;
        for p in 0..PARTITIONS {
            let sql = format!("SELECT count(*) FROM p{p}.acct WHERE id BETWEEN 5001 AND 5100");
            committed += parse::<i64>(&scalar(leaf_of(&leaves, p), &sql).await?)?;
        }
        ensure!(
            0 < committed && committed < 100,
            "the leaves hold {committed} of the 100 rows during the pause: nothing to test"
        );
        let statement = tokio::spawn(async {
            let started = Instant::now();
            let n = scalar(&connect(&dsn(B)).await?, SQL).await?;
            anyhow::Ok((n, started.elapsed()))
        });
        let block = tokio::spawn(async {
            let started = Instant::now();
            let client = connect(&dsn(B)).await?;
            exec(&client, "BEGIN").await?;
            let n = scalar(&client, SQL).await?;
            exec(&client, "COMMIT").await?;
            anyhow::Ok((n, started.elapsed()))
        });
        let (statement, block) = (statement.await??, block.await??);
        for (read, (n, _)) in [("statement", &statement), ("block", &block)] {
            ensure!(
                n == "0" || n == "100",
                "the {read} counted {n} rows while the leaves held {committed}"
            );
        }
        match tokio::time::timeout(BOUND, insert).await {
            Err(_) => bail!("A's INSERT does not finish"),
            Ok(r) => r?.map_err(|e| anyhow!("A's INSERT failed: {}", message(&e)))?,
        }
        ensure_rows(5001, 5100, 100).await?;
        settled().await?;
        drop(a);
        Ok(format!(
            "leaves held {committed}; the statement counted {} after {}, the block {} after {}",
            statement.0,
            secs(statement.1),
            block.0,
            secs(block.1)
        ))
    }

    /// A is frozen between PREPARE and its decision while its aggregator lock is taken from it
    /// (its meta session ends, as when meta restarts), so B's resolver takes it for dead and
    /// aborts. Thawed, A must report the abort, not a commit.
    async fn fenced(&mut self, b: &Aggregator) -> Result<String> {
        let a = self
            .start(A, &[("STRATA_PAUSEPOINT", "after_prepare")])
            .await?;
        let id = aggregator_id(&a)?;
        let insert = spawn_insert(4001, 4100).await?;
        self.every_leaf_prepared().await?;
        signal("-STOP", a.pid())?;
        let aborted = async {
            end_aggregator_lock(id).await?;
            wait_until(BOUND, "B to abort A's transaction", || async {
                Ok(in_doubt().await?.0 == 0)
            })
            .await
        }
        .await;
        signal("-CONT", a.pid())?;
        aborted?;
        let outcome = tokio::time::timeout(BOUND, insert)
            .await
            .context("A's INSERT does not finish")??;
        let message = match outcome {
            Ok(()) => bail!("A reported a commit although B aborted it"),
            Err(e) => message(&e),
        };
        ensure!(
            message.contains("was aborted while it committed"),
            "A's error does not say it was aborted: {message}"
        );
        ensure_rows(4001, 4100, 0).await?;
        settled().await?;
        self.resolved_by(b, id, "ROLLBACK")?;
        Ok(message)
    }

    /// Waits until every leaf holds a prepared transaction: A's commit sits at its pausepoint.
    async fn every_leaf_prepared(&self) -> Result<()> {
        let leaves = connect_leaves().await?;
        wait_until(BOUND, "every leaf to prepare", || {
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
        .await
    }

    /// B's log shows it resolving aggregator `id`'s transaction with `action` on every leaf.
    fn resolved_by(&self, b: &Aggregator, id: i64, action: &str) -> Result<()> {
        let (gid, action) = (
            format!("gid=\"strata_{id}_"),
            format!("action=\"{action}\""),
        );
        let n = b
            .log()?
            .lines()
            .filter(|l| {
                l.contains("recovered prepared transaction")
                    && l.contains(&gid)
                    && l.contains(&action)
            })
            .count();
        ensure!(
            n == self.leaves.len(),
            "B logged {action} of aggregator {id}'s transaction on {n} nodes, want {}",
            self.leaves.len()
        );
        Ok(())
    }
}

/// D78: roles live in meta, and a role statement returns once every aggregator read them again.
async fn roles_through_both() -> Result<String> {
    let via_a = connect(&dsn(A)).await?;
    let _ = exec(&via_a, "DROP ROLE IF EXISTS x_ag").await;
    exec(&via_a, "CREATE USER x_ag CONNECTION LIMIT 1").await?;
    exec(&via_a, "ALTER ROLE x_ag SET statement_timeout = '3s'").await?;
    let db = scalar(&via_a, "SELECT current_database()").await?;
    let as_role = |listen: &str| format!("{} user=x_ag dbname={db}", dsn(listen));
    let result = async {
        let held = connect(&as_role(B)).await?;
        let timeout = scalar(&held, "SHOW statement_timeout").await?;
        ensure!(
            timeout == "3s",
            "x_ag's statement_timeout through B: {timeout}"
        );
        let second = match connect(&as_role(A)).await {
            Ok(_) => bail!("a second session of x_ag (CONNECTION LIMIT 1) through A logged in"),
            Err(e) => format!("{e:#}"),
        };
        ensure!(
            second.contains("too many connections for role \"x_ag\""),
            "a second session through A: {second}"
        );
        drop(held);
        let via_b = connect(&dsn(B)).await?;
        exec(&via_b, "BEGIN; ALTER ROLE x_ag NOLOGIN; COMMIT").await?;
        let refused = match connect(&as_role(A)).await {
            Ok(_) => bail!("x_ag logged in through A after B's NOLOGIN"),
            Err(e) => format!("{e:#}"),
        };
        ensure!(
            refused.contains("role \"x_ag\" is not permitted to log in"),
            "x_ag through A after NOLOGIN: {refused}"
        );
        Ok(String::new())
    }
    .await;
    let _ = exec(&via_a, "DROP ROLE IF EXISTS x_ag").await;
    result
}

/// pg_cancel_backend, pg_terminate_backend and KILL through A of sessions on B (D82): B, which
/// has them, refuses a role without the privileges of their role or of pg_signal_backend, and
/// any role without SUPERUSER a superuser's; with pg_signal_backend, granted through A, the
/// session ends, its pid what pg_backend_pid() gave it.
async fn signals_across(via_a: &tokio_postgres::Client) -> Result<()> {
    let _ = exec(via_a, "DROP ROLE IF EXISTS x_sig, x_sigt").await;
    exec(via_a, "CREATE ROLE x_sig LOGIN").await?;
    exec(via_a, "CREATE ROLE x_sigt LOGIN").await?;
    let db = scalar(via_a, "SELECT current_database()").await?;
    let checked = async {
        let signaller = connect(&format!("{} user=x_sig dbname={db}", dsn(A))).await?;
        let (target, target_connection) = tokio_postgres::connect(
            &format!("{} user=x_sigt dbname={db}", dsn(B)),
            tokio_postgres::NoTls,
        )
        .await?;
        let target_connection = tokio::spawn(target_connection);
        let superuser = connect(&dsn(B)).await?;
        let pid = "SELECT pg_backend_pid()";
        let (target_pid, superuser_pid) =
            (scalar(&target, pid).await?, scalar(&superuser, pid).await?);
        for (sql, wanted) in [
            (
                format!("SELECT pg_cancel_backend({target_pid})"),
                "Only roles with privileges of the role whose query is being canceled",
            ),
            (
                format!("SELECT pg_terminate_backend({superuser_pid})"),
                "Only roles with the SUPERUSER attribute may terminate processes",
            ),
            (
                format!("KILL QUERY {superuser_pid}"),
                "Only roles with the SUPERUSER attribute may cancel queries",
            ),
        ] {
            match signaller.simple_query(&sql).await {
                Ok(_) => bail!("{sql} by x_sig through A went through"),
                Err(e) => ensure!(
                    e.code().is_some_and(|c| c.code() == "42501")
                        && e.as_db_error()
                            .and_then(|d| d.detail())
                            .is_some_and(|d| d.starts_with(wanted)),
                    "{sql} by x_sig through A: {} {:?}",
                    message(&e),
                    e.as_db_error().and_then(|d| d.detail())
                ),
            }
        }
        exec(via_a, "GRANT pg_signal_backend TO x_sig").await?;
        let ended = scalar(
            &signaller,
            &format!("SELECT pg_terminate_backend({target_pid}, 5000)"),
        )
        .await?;
        ensure!(
            ended == "t",
            "pg_terminate_backend of x_sigt's session on B answered {ended}"
        );
        let e = match tokio::time::timeout(Duration::from_secs(5), target_connection).await {
            Err(_) => bail!("x_sigt's connection on B, terminated through A, is still open"),
            Ok(ended) => match ended? {
                Ok(()) => bail!("x_sigt's connection on B ended without an error"),
                Err(e) => e,
            },
        };
        ensure!(
            e.code().is_some_and(|c| c.code() == "57P01"),
            "x_sigt's connection on B ended with {}",
            message(&e)
        );
        drop((signaller, target, superuser));
        anyhow::Ok(())
    }
    .await;
    // The sessions logged out before their roles go.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = exec(via_a, "DROP ROLE IF EXISTS x_sig, x_sigt").await;
    checked
}

fn dsn(listen: &str) -> String {
    let (host, port) = listen.rsplit_once(':').expect("host:port");
    format!("host={host} port={port} user=postgres")
}

/// Sends an INSERT of ids `low..=high` (rows on every leaf) through A without waiting for it.
/// 300 one-row INSERTs, as an application makes them, then one of 2000 rows.
async fn write_ids(client: &tokio_postgres::Client, via: &str) -> Result<()> {
    for _ in 0..300 {
        exec(client, &format!("INSERT INTO ids (via) VALUES ('{via}')")).await?;
    }
    exec(
        client,
        &format!("INSERT INTO ids (via) SELECT '{via}' FROM generate_series(1, 2000) AS value"),
    )
    .await
}

async fn spawn_insert(
    low: i64,
    high: i64,
) -> Result<JoinHandle<Result<(), tokio_postgres::Error>>> {
    let client = connect(&dsn(A)).await?;
    let sql =
        format!("INSERT INTO acct SELECT value, 1 FROM generate_series({low}, {high}) AS value");
    Ok(tokio::spawn(async move {
        client.simple_query(&sql).await.map(drop)
    }))
}

/// Ends the meta session holding aggregator `id`'s lock, as a lost connection to meta would.
async fn end_aggregator_lock(id: i64) -> Result<()> {
    let meta = connect(&meta()?).await?;
    // pg_advisory_lock(bigint) shows up with the key's high and low halves and objsubid 1.
    let ended = scalar(
        &meta,
        &format!(
            "SELECT count(pg_terminate_backend(pid)) FROM pg_locks \
             WHERE locktype = 'advisory' AND classid = 0 AND objid = {id} AND objsubid = 1 \
             AND granted"
        ),
    )
    .await?;
    ensure!(ended == "1", "{ended} sessions held aggregator {id}'s lock");
    Ok(())
}

fn aggregator_id(agg: &Aggregator) -> Result<i64> {
    let log = agg.log()?;
    let line = log
        .lines()
        .find(|l| l.contains("holding the aggregator lock"))
        .context("no `holding the aggregator lock` line in the log")?;
    Ok(log_number(line, "aggregator")? as i64)
}

fn signal(signal: &str, pid: u32) -> Result<()> {
    let status = std::process::Command::new("kill")
        .args([signal, &pid.to_string()])
        .status()?;
    ensure!(status.success(), "kill {signal} {pid} failed");
    Ok(())
}

/// acct, read through B, holds `want` of the ids `low..=high`.
async fn ensure_rows(low: i64, high: i64, want: i64) -> Result<()> {
    let sql = format!("SELECT count(*) FROM acct WHERE id BETWEEN {low} AND {high}");
    let n: i64 = parse(&scalar(&connect(&dsn(B)).await?, &sql).await?)?;
    ensure!(
        n == want,
        "acct holds {n} of the ids {low}..={high}, want {want}"
    );
    Ok(())
}

async fn settled() -> Result<String> {
    let (prepared, decided) = in_doubt().await?;
    ensure!(
        prepared == 0 && decided == 0,
        "{prepared} prepared transactions and {decided} commit records remain"
    );
    Ok(String::new())
}

async fn expect(listen: &str, sql: &str, want: &str) -> Result<String> {
    let got = scalar(&connect(&dsn(listen)).await?, sql).await?;
    ensure!(got == want, "{sql} returned {got}, want {want}");
    Ok(String::new())
}

/// `sql` through the aggregator at `listen` fails with SQLSTATE `code` and a message containing
/// `says`; the detail is the message.
async fn refusal(listen: &str, sql: &str, code: &str, says: &str) -> Result<String> {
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
