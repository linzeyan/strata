//! T13: point-in-time recovery (D39) on the docker cluster, its nodes archiving WAL with
//! scripts/pitr. `pitr-before`: aggregators make milestones every 3 s, one at a time between the
//! two of them; milestone m1 is made while clients transfer between accounts across leaves, then
//! the data changes past recognition, compaction replaces col's files and GC keeps them for the
//! retention. scripts/pitr-restore.sh then recovers every node to m1, and `pitr-after` finds the
//! cluster as it was at m1: the accounts' total, what committed before and none of what after,
//! col read from the files kept, no transaction left in doubt, and writes that go on.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Result, ensure};
use futures::TryStreamExt;
use object_store::ObjectStore;

use crate::common::*;
use crate::rebalance::{A, ACCOUNTS, B, BALANCE, dsn, no_warnings, refusal, transfer};

const BOUND: Duration = Duration::from_secs(60);
const ENV: [(&str, &str); 4] = [
    ("STRATA_PITR_RETENTION_MS", "600000"),
    ("STRATA_GC_GRACE_MS", "2000"),
    ("STRATA_MILESTONE_INTERVAL_MS", "3000"),
    ("STRATA_COMPACT_INTERVAL_MS", "1000"),
];
const COL_ROWS: i64 = 8000;
/// col as m1 has it, one row a line, for `pitr-after`.
const COL_FILE: &str = "pitr-col.txt";
/// The segment files col listed at m1.
const FILES_FILE: &str = "pitr-files.txt";
/// m1's time, which scripts/pitr-restore.sh cannot read from meta once every node is killed.
const TIME_FILE: &str = "pitr-m1-time.txt";

pub async fn before(bin: &str, out: &str) -> Result<()> {
    let out = PathBuf::from(out);
    let mut report = Report::default();
    let a = start(bin, &out, A, "01-a").await?;
    let b = start(bin, &out, B, "02-b").await?;
    let client = connect(&dsn(A)).await?;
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
            "INSERT INTO col SELECT value AS id, value * 3 AS v FROM generate_series(1, {COL_ROWS}) AS value"
        ),
        "CREATE TABLE marker (id bigint PRIMARY KEY) WITH (shard_key = 'id')".to_owned(),
    ] {
        exec(&client, &sql).await?;
    }
    wait_until(BOUND, "col to be flushed", || async {
        Ok(hot_rows("col").await? == 0)
    })
    .await?;

    let r = async {
        let mut said = vec![refusal(A, "CREATE MILESTONE 'x y'", "42601", "is spelled").await?];
        said.push(refusal(A, "CREATE MILESTONE 'x;y'", "42602", "milestone name").await?);
        exec(&client, "BEGIN").await?;
        refused(
            &client,
            "CREATE MILESTONE 'x'",
            "cannot run inside a transaction block",
        )
        .await?;
        exec(&client, "ROLLBACK").await?;
        // Through Execute, the value bound is checked as the simple protocol checks it, and a
        // block refuses it alike.
        for (block, name, code) in [(false, "x;y", "42602"), (true, "x", "25001")] {
            if block {
                exec(&client, "BEGIN").await?;
            }
            let got = client.execute("CREATE MILESTONE $1", &[&name]).await;
            if block {
                exec(&client, "ROLLBACK").await?;
            }
            match got {
                Ok(_) => anyhow::bail!("CREATE MILESTONE $1 ran with '{name}', block {block}"),
                Err(e) => ensure!(
                    e.code().map(|c| c.code()) == Some(code),
                    "extended protocol with '{name}', block {block}: {}, want {code}",
                    message(&e)
                ),
            }
            said.push(format!("Execute {code}"));
        }
        Ok(said.join(" | "))
    }
    .await;
    report.detail("CREATE MILESTONE refuses what it cannot do", r);

    let r = async {
        let meta = connect(&meta()?).await?;
        wait_until(BOUND, "three automatic milestones", || async {
            let n = scalar(&meta, "SELECT count(*) FROM strata_milestones WHERE auto").await?;
            Ok(parse::<i64>(&n)? >= 3)
        })
        .await?;
        // Two aggregators tick every 3 s each; one milestone per interval between them.
        let gaps = column(
            &meta,
            "SELECT extract(epoch FROM created_at - lag(created_at) OVER (ORDER BY created_at)) \
             FROM strata_milestones WHERE auto ORDER BY created_at OFFSET 1",
        )
        .await?;
        let gaps: Vec<f64> = gaps.iter().map(|g| parse(g)).collect::<Result<_>>()?;
        ensure!(
            gaps.iter().all(|&g| g >= 2.0),
            "automatic milestones closer than 2 s: {gaps:?}"
        );
        Ok(format!("gaps {gaps:?}"))
    }
    .await;
    report.detail(
        "aggregators make a milestone every interval, one between them",
        r,
    );

    // m1 amid transfers across leaves; marker 1..100 before it, 101..200 after.
    let stop = Arc::new(AtomicBool::new(false));
    let transfers = [
        tokio::spawn(transfer(A, stop.clone())),
        tokio::spawn(transfer(B, stop.clone())),
    ];
    tokio::time::sleep(Duration::from_secs(1)).await;
    exec(
        &client,
        "INSERT INTO marker SELECT value FROM generate_series(1, 100) AS value",
    )
    .await?;
    let made = affected(&client, "CREATE MILESTONE 'm1'").await;
    exec(
        &client,
        "INSERT INTO marker SELECT value FROM generate_series(101, 200) AS value",
    )
    .await?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    stop.store(true, Ordering::Relaxed);
    let mut done = 0;
    let mut failures = Vec::new();
    for t in transfers {
        let load = t.await??;
        done += load.done;
        failures.extend(load.failures);
    }
    let r = async {
        made?;
        ensure!(
            failures.is_empty() && done > 0,
            "{done} transfers, failures: {failures:?}"
        );
        refusal(A, "CREATE MILESTONE 'm1'", "42710", "milestone m1 exists").await?;
        Ok(format!("{done} transfers alongside"))
    }
    .await;
    report.detail("CREATE MILESTONE m1 amid transfers, which do not fail", r);

    let time = scalar(
        &connect(&meta()?).await?,
        "SELECT to_char(created_at AT TIME ZONE 'UTC', 'YYYYMMDD\"T\"HH24MISS\"Z\"') \
         FROM strata_milestones WHERE name = 'm1'",
    )
    .await?;
    std::fs::write(out.join(TIME_FILE), time)?;
    let col = rows(&client, "SELECT * FROM col ORDER BY id").await?;
    let lines: Vec<String> = col.iter().map(|row| row.join("\t")).collect();
    std::fs::write(out.join(COL_FILE), lines.join("\n"))?;
    let files = col_files().await?;
    std::fs::write(out.join(FILES_FILE), files.join("\n"))?;

    // Past recognition: every balance, half of col (which compaction then rewrites), a new table.
    for sql in [
        "UPDATE acct SET balance = 0",
        "DELETE FROM col WHERE id % 2 = 0",
        "CREATE TABLE late (id bigint PRIMARY KEY) WITH (shard_key = 'id')",
    ] {
        exec(&client, sql).await?;
    }
    let r = async {
        wait_until(BOUND, "compaction to replace col's files", || async {
            let now = col_files().await?;
            Ok(files.iter().all(|f| !now.contains(f)))
        })
        .await?;
        // Several GC rounds past the grace period.
        tokio::time::sleep(Duration::from_secs(6)).await;
        let stored: Vec<String> = bucket()?
            .list(Some(&object_store::path::Path::from("segments/col")))
            .map_ok(|o| o.location.to_string())
            .try_collect()
            .await?;
        let gone: Vec<&String> = files.iter().filter(|f| !stored.contains(f)).collect();
        ensure!(gone.is_empty(), "GC deleted files m1 lists: {gone:?}");
        Ok(format!("{} files replaced and kept", files.len()))
    }
    .await;
    report.detail(
        "GC keeps the files compaction replaced for the retention, past the grace period",
        r,
    );

    drop((a, b));
    let r = no_panics(&out);
    report.detail("no aggregator panicked", r);
    let r = no_warnings(&out);
    report.detail("no aggregator logged a warning or an error", r);
    report.finish()
}

pub async fn after(bin: &str, out: &str) -> Result<()> {
    let out = PathBuf::from(out);
    let mut report = Report::default();
    let a = start(bin, &out, A, "06-a").await?;
    let client = connect(&dsn(A)).await?;

    let r = async {
        let total = first_row(&client, "SELECT count(*), sum(balance) FROM acct").await?;
        let want = [ACCOUNTS.to_string(), (ACCOUNTS * BALANCE).to_string()];
        ensure!(total == want, "acct holds {total:?}, not {want:?}");
        let marker = first_row(&client, "SELECT count(*), min(id), max(id) FROM marker").await?;
        ensure!(marker == ["100", "1", "100"], "marker holds {marker:?}");
        let n = scalar(
            &connect(&meta()?).await?,
            "SELECT count(*) FROM strata_tables WHERE name = 'late'",
        )
        .await?;
        ensure!(n == "0", "late, made after m1, exists");
        Ok(String::new())
    }
    .await;
    report.detail(
        "the cluster is as at m1: the accounts' total, the markers before it and none after, no \
         table made later",
        r,
    );

    let r = async {
        let want = std::fs::read_to_string(out.join(COL_FILE))?;
        let col = rows(&client, "SELECT * FROM col ORDER BY id").await?;
        let got: Vec<String> = col.iter().map(|row| row.join("\t")).collect();
        ensure!(got.join("\n") == want, "col reads otherwise than at m1");
        let files = std::fs::read_to_string(out.join(FILES_FILE))?;
        let now = col_files().await?;
        ensure!(
            now.join("\n") == files,
            "col lists {now:?}, not the files of m1"
        );
        Ok(format!("{} rows", col.len()))
    }
    .await;
    report.detail("col reads as at m1, from the files GC kept", r);

    let r = async {
        wait_until(BOUND, "no transaction in doubt", || async {
            let mut n = prepared(&connect(&meta()?).await?).await?;
            for leaf in connect_leaves().await? {
                n += prepared(&leaf).await?;
            }
            Ok(n == 0)
        })
        .await?;
        exec(
            &client,
            "INSERT INTO acct SELECT value, 1 FROM generate_series(1001, 1100) AS value",
        )
        .await?;
        exec(
            &client,
            "INSERT INTO col SELECT value AS id, 0 AS v FROM generate_series(100001, 108000) AS value",
        )
        .await?;
        wait_until(BOUND, "col to be flushed", || async {
            Ok(hot_rows("col").await? == 0)
        })
        .await?;
        let n = scalar(&client, "SELECT count(*) FROM col").await?;
        ensure!(n == (2 * COL_ROWS).to_string(), "col has {n} rows");
        Ok(String::new())
    }
    .await;
    report.detail(
        "no transaction is left in doubt, and writes and flushes go on",
        r,
    );

    drop(a);
    let r = no_panics(&out);
    report.detail("no aggregator panicked", r);
    let r = no_warnings(&out);
    report.detail("no aggregator logged a warning or an error", r);
    report.finish()
}

async fn start(bin: &str, out: &Path, listen: &str, name: &str) -> Result<Aggregator> {
    let mut env = ENV.to_vec();
    env.push(("STRATA_LISTEN", listen));
    Aggregator::start(bin, out.join(format!("{name}-aggregator.log")), &env).await
}

/// The segment files col lists, on every leaf.
async fn col_files() -> Result<Vec<String>> {
    let mut files = Vec::new();
    for leaf in connect_leaves().await? {
        files.extend(
            column(
                &leaf,
                "SELECT path FROM strata.segments WHERE table_name = 'col'",
            )
            .await?,
        );
    }
    files.sort();
    files.dedup();
    Ok(files)
}
