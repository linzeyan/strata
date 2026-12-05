//! inet and cidr shard keys, and min and max of them run on the leaves: every row is found by its
//! key, written in any of its forms, through the fast path, the general path pruned to one
//! partition and a key bound in binary; min and max of an inet and of a cidr (an inet's) are
//! partial aggregates of the leaves. Each answer as meta's Postgres 17 gives it.

use anyhow::{Context, Result, ensure};
use tokio_postgres::Client;

use crate::common::*;
use crate::inet::RawNet;
use crate::sql::{Ctx, answers, explain, wait_flushed};

const NK: &str = "k inet NOT NULL, c cidr, n int NOT NULL";
const NR: &str = "k cidr NOT NULL, i inet, n int NOT NULL";

const ROWS: &[&str] = &[
    "INSERT INTO nk SELECT ('10.' || (v / 256) || '.' || (v % 256) || '.1/' || (8 + v % 25))::inet, \
     ('10.' || (v % 7) || '.0.0/16')::cidr, v FROM generate_series(1, 200) v",
    "INSERT INTO nk VALUES ('1.2.3.4', '1.2.3.0/24', 1001), ('1.2.3.4/24', NULL, 1002), \
     ('::ffff:1.2.3.4', '::ffff:1.2.3.0/120', 1003), ('::1', '::/0', 1004), \
     ('2001:db8::1/64', '2001:db8::/32', 1005), ('0.0.0.0/0', '0/0', 1006)",
    "INSERT INTO nr SELECT ('10.' || (v / 256) || '.' || (v % 256) || '.0/24')::cidr, \
     ('172.16.' || (v % 5) || '.1')::inet, v FROM generate_series(1, 200) v",
    "INSERT INTO nr VALUES ('10/8', '1.2.3.4', 1001), ('::/0', NULL, 1002), \
     ('2001:db8::/32', '::1', 1003), ('1.2.3.4/32', '1.2.3.4/24', 1004)",
    "INSERT INTO nrc SELECT * FROM nr",
];

/// Point reads in other spellings of the keys, and min and max.
const READS: &[&str] = &[
    "SELECT n FROM nk WHERE k = '1.2.3.4/32'",
    "SELECT n FROM nk WHERE k = '::ffff:1.2.3.4/128'",
    "SELECT n FROM nk WHERE k = '1.2.3.4/24'",
    "SELECT n FROM nk WHERE k = '1.2.3.0/24'",
    "SELECT n FROM nk WHERE k = '10.0.7.1/15'",
    "SELECT sum(n) FROM nk WHERE k = '10.0.7.1/15'",
    "SELECT n FROM nk WHERE k IN ('1.2.3.4', '::1', '0/0') ORDER BY n",
    "SELECT n FROM nr WHERE k = '10/8'",
    "SELECT n FROM nr WHERE k = '10.0.5/24'",
    "SELECT n FROM nr WHERE k = '1.2.3.4'",
    "SELECT n FROM nr WHERE k = '10.0.5.1/24'",
    "SELECT sum(n) FROM nr WHERE k = '2001:db8::/32'::cidr",
    "SELECT min(k), max(k), min(c), max(c), pg_typeof(min(c)), count(*) FROM nk",
    "SELECT min(k), max(k), min(i), max(i), pg_typeof(max(k)), count(*) FROM nr",
    "SELECT c, min(k), max(k), count(*) FROM nk GROUP BY c ORDER BY c",
    "SELECT min(c), max(k) FROM nk WHERE n < 0",
];

/// The same of the columnstore copy, before and after its rows are in segments.
const COLUMNSTORE: &[&str] = &[
    "SELECT n FROM nrc WHERE k = '10/8'",
    "SELECT n FROM nrc WHERE k = '10.0.5/24'",
    "SELECT n FROM nrc WHERE k = '1.2.3.4'",
    "SELECT sum(n) FROM nrc WHERE k = '2001:db8::/32'::cidr",
    "SELECT min(k), max(k), min(i), max(i), pg_typeof(max(k)), count(*) FROM nrc",
];

/// Aggregates the leaves run: each a PartialAggregate scan (`partial=true`).
const PARTIAL: &[&str] = &[
    "SELECT min(k), max(k), min(c), max(c) FROM nk",
    "SELECT min(k), max(k), min(i), max(i) FROM nr",
    "SELECT c, min(k), max(k) FROM nk GROUP BY c",
    "SELECT min(k), max(k), min(i), max(i) FROM nrc",
];

pub(crate) async fn checks(ctx: &Ctx, log: &str, report: &mut Report) -> Result<()> {
    exec(
        &ctx.agg,
        &format!(
            "CREATE TABLE nk ({NK}) WITH (shard_key = 'k'); \
             CREATE TABLE nr ({NR}) WITH (shard_key = 'k'); \
             CREATE TABLE nrc ({NR}) WITH (shard_key = 'k', storage = 'columnstore')"
        ),
    )
    .await?;
    let result = async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS inet_keys_oracle CASCADE; CREATE SCHEMA inet_keys_oracle; \
                 SET search_path = inet_keys_oracle; CREATE TABLE nk ({NK}); \
                 CREATE TABLE nr ({NR}); CREATE TABLE nrc ({NR}); RESET search_path"
            ))
            .await?;
        let strata_client = connect(&aggregator()?).await?;
        let oracle = connect(&meta()?).await?;
        exec(&oracle, "SET search_path = inet_keys_oracle").await?;
        let mut strata = answers(&strata_client, ROWS).await;
        let mut postgres = answers(&oracle, ROWS).await;
        strata.extend(answers(&strata_client, READS).await);
        postgres.extend(answers(&oracle, READS).await);
        strata.extend(answers(&strata_client, COLUMNSTORE).await);
        postgres.extend(answers(&oracle, COLUMNSTORE).await);
        for table in ["nk", "nr", "nrc"] {
            found(ctx, log, &strata_client, table).await?;
        }
        bound(log, &strata_client).await?;
        for sql in PARTIAL {
            let plan = explain(ctx, sql).await?;
            ensure!(
                plan.contains("partial=true"),
                "not run on the leaves: {sql}\n{plan}"
            );
        }
        wait_flushed(ctx, "nrc").await?;
        strata.extend(answers(&strata_client, COLUMNSTORE).await);
        postgres.extend(answers(&oracle, COLUMNSTORE).await);
        found(ctx, log, &strata_client, "nrc").await?;
        let differs: Vec<String> = (strata.iter().zip(&postgres))
            .filter(|(a, b)| a != b)
            .map(|(a, b)| format!("strata    {a}\n  postgres  {b}"))
            .collect();
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    }
    .await;
    report.check(
        "inet and cidr shard keys: each row is found by its key through the fast path, the \
         general path pruned to its one partition and a key bound in binary, rowstore and \
         columnstore, segments too; min and max of an inet and of a cidr run on the leaves, as \
         Postgres answers",
        result,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA inet_keys_oracle CASCADE")
        .await;
    exec(&ctx.agg, "DROP TABLE nk; DROP TABLE nr; DROP TABLE nrc").await?;
    Ok(())
}

/// Each row of `table` by its key's text: a point query (the fast path on a rowstore) finds it,
/// and sum(n), the general path, reads the one partition its key's hash names, where the row is.
/// A key hashed one way when written and another when read is found by neither.
async fn found(ctx: &Ctx, log: &str, client: &Client, table: &str) -> Result<()> {
    let keys = rows(client, &format!("SELECT k::text, n FROM {table}")).await?;
    ensure!(keys.len() > 200, "{table} has {} rows", keys.len());
    for key in &keys {
        let (k, n) = (&key[0], &key[1]);
        let got = column(client, &format!("SELECT n FROM {table} WHERE k = '{k}'")).await?;
        ensure!(got == [n.clone()], "{table} k = '{k}': {got:?}, want [{n}]");
        let sql = format!("SELECT sum(n) FROM {table} WHERE k = '{k}'");
        let got = scalar(client, &sql).await?;
        ensure!(got == *n, "{sql}: {got}, want {n}");
        let partitions = log_list(&last_log_line(log, "scan", table)?, "partitions")?;
        ensure!(
            partitions.len() == 1,
            "{sql}: the scan read partitions {partitions:?}"
        );
    }
    let sql = format!("SELECT sum(n) FROM {table} WHERE k = '10.0.1.0/24' AND n > 0");
    let plan = explain(ctx, &sql).await?;
    let partitions = (plan.lines())
        .find(|l| l.contains("PartitionScanExec"))
        .and_then(|l| l.split_once("partitions=["))
        .and_then(|(_, rest)| rest.split_once(']'))
        .with_context(|| format!("{sql}: no partitions in EXPLAIN\n{plan}"))?
        .0;
    ensure!(
        !partitions.contains(','),
        "{sql}: the scan reads partitions [{partitions}]"
    );
    Ok(())
}

/// Keys bound in binary, an inet's and a cidr's, are read as the fast path reads them: their
/// rows, and no partition scanned.
async fn bound(log: &str, client: &Client) -> Result<()> {
    let scans = || -> Result<usize> {
        Ok(count_log_lines(log, "scan", "nk")? + count_log_lines(log, "scan", "nr")?)
    };
    let before = scans()?;
    for (sql, key, want) in [
        (
            "SELECT n FROM nk WHERE k = $1",
            RawNet(vec![2, 32, 0, 4, 1, 2, 3, 4]),
            "1001",
        ),
        (
            "SELECT n FROM nk WHERE k = $1",
            RawNet(vec![2, 24, 0, 4, 1, 2, 3, 4]),
            "1002",
        ),
        (
            "SELECT n FROM nr WHERE k = $1",
            RawNet(vec![2, 8, 1, 4, 10, 0, 0, 0]),
            "1001",
        ),
    ] {
        let got: Vec<String> = (client.query(sql, &[&key]).await?.iter())
            .map(|r| r.try_get::<_, i32>(0).map(|n| n.to_string()))
            .collect::<Result<_, _>>()?;
        ensure!(got == [want], "{sql} with {key:?}: {got:?}, want [{want}]");
    }
    let scanned = scans()? - before;
    ensure!(scanned == 0, "{scanned} scans of nk and nr for binary keys");
    Ok(())
}
