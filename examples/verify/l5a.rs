//! L5a: two-phase commit. An aggregator stopped by a failpoint at each step of the protocol
//! leaves its transaction in doubt; the next aggregator resolves it at startup, so every
//! statement ends up applied everywhere or nowhere.

use anyhow::{Result, bail, ensure};
use tokio_postgres::Client;

use crate::common::*;

/// meter: ids 1..=4000, value = id / 4, all flushed into segments.
const METER_ROWS: i64 = 4_000;
const METER_SUM: f64 = (METER_ROWS * (METER_ROWS + 1)) as f64 / 8.0;

/// What a case runs and the in-doubt state the failpoint leaves behind: prepared transactions
/// across meta and leaves, and decision rows in meta.
struct Case {
    statement: &'static str,
    prepared: i64,
    decided: i64,
}

/// Every statement below reaches every leaf (1000 keys, or the whole table); DDL also writes meta.
fn case(name: &str) -> Result<Case> {
    let leaves = std::env::var("STRATA_LEAVES")?.split(',').count() as i64;
    let (statement, prepared, decided) = match name {
        "insert-prepare" => (
            "INSERT INTO accounts SELECT value, 100 FROM generate_series(1001, 2000) AS value",
            leaves,
            0,
        ),
        "insert-decision" => (
            "INSERT INTO accounts SELECT value, 100 FROM generate_series(2001, 3000) AS value",
            leaves,
            1,
        ),
        // The first leaf committed before the failpoint.
        "insert-first-commit" => (
            "INSERT INTO accounts SELECT value, 100 FROM generate_series(3001, 4000) AS value",
            leaves - 1,
            1,
        ),
        "create-prepare" => (
            "CREATE TABLE ddl_a (id bigint PRIMARY KEY) WITH (shard_key = 'id')",
            leaves + 1,
            0,
        ),
        "create-decision" => (
            "CREATE TABLE ddl_b (id bigint PRIMARY KEY) WITH (shard_key = 'id')",
            leaves + 1,
            1,
        ),
        "update-prepare" => ("UPDATE meter SET value = value + 1", leaves, 0),
        "update-decision" => ("UPDATE meter SET value = value + 1", leaves, 1),
        other => bail!("unknown case {other}"),
    };
    Ok(Case {
        statement,
        prepared,
        decided,
    })
}

pub async fn setup() -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    let leaves = connect_leaves().await?;
    for table in ["accounts", "meter", "ddl_a", "ddl_b"] {
        exec(&agg, &format!("DROP TABLE IF EXISTS {table}")).await?;
    }
    exec(
        &agg,
        "CREATE TABLE accounts (id bigint PRIMARY KEY, balance bigint NOT NULL) \
         WITH (shard_key = 'id')",
    )
    .await?;
    exec(
        &agg,
        "INSERT INTO accounts SELECT value, 100 FROM generate_series(1, 1000) AS value",
    )
    .await?;
    exec(
        &agg,
        "CREATE TABLE meter (id bigint NOT NULL, value float8 NOT NULL) \
         WITH (shard_key = 'id', storage = 'columnstore')",
    )
    .await?;
    exec(
        &agg,
        &format!(
            "INSERT INTO meter SELECT value, CAST(value AS DOUBLE) / 4 \
             FROM generate_series(1, {METER_ROWS}) AS value"
        ),
    )
    .await?;
    wait_for_flush(&leaves, "meter").await?;
    ensure!(
        accounts_on_leaves(&leaves).await? == 1000,
        "accounts not loaded"
    );
    // Every statement above spanned both leaves and meta; none may leave anything in doubt.
    ensure_settled().await?;
    pass("multi-leaf INSERT, CREATE TABLE and DROP TABLE commit and leave nothing prepared");
    Ok(())
}

/// Runs the case against an aggregator that dies at the case's failpoint.
pub async fn crash(name: &str) -> Result<()> {
    let case = case(name)?;
    let agg = connect(&aggregator()?).await?;
    ensure!(
        agg.simple_query(case.statement).await.is_err(),
        "{name}: the statement succeeded although the aggregator should have died"
    );
    let (prepared, decided) = in_doubt().await?;
    ensure!(
        (prepared, decided) == (case.prepared, case.decided),
        "{name}: {prepared} prepared transactions and {decided} decisions, want {} and {}",
        case.prepared,
        case.decided
    );
    if name == "insert-first-commit" {
        // One leaf committed, the other did not: visible only until recovery finishes the job.
        let n = accounts_on_leaves(&connect_leaves().await?).await?;
        ensure!(
            n > 2000 && n < 3000,
            "{name}: leaves hold {n} accounts, want a partial commit"
        );
    }
    pass(&format!(
        "{name}: aggregator died with {prepared} prepared and {decided} decided"
    ));
    Ok(())
}

/// Checks the case's outcome after a clean aggregator started and ran recovery.
pub async fn recovered(name: &str, log: &str) -> Result<()> {
    let case = case(name)?;
    ensure_settled().await?;
    let action = if case.decided > 0 {
        "COMMIT"
    } else {
        "ROLLBACK"
    };
    let text = std::fs::read_to_string(log)?;
    let resolved = text
        .lines()
        .filter(|l| l.contains("recovered prepared transaction") && l.contains(action))
        .count() as i64;
    ensure!(
        resolved == case.prepared,
        "{name}: recovery logged {resolved} {action}s, want {}",
        case.prepared
    );

    let agg = connect(&aggregator()?).await?;
    let leaves = connect_leaves().await?;
    match name {
        "insert-prepare" | "insert-decision" | "insert-first-commit" => {
            let want = match name {
                "insert-prepare" => 1000,
                "insert-decision" => 2000,
                _ => 3000,
            };
            let on_leaves = accounts_on_leaves(&leaves).await?;
            let via_agg: i64 = parse(&scalar(&agg, "SELECT count(*) FROM accounts").await?)?;
            ensure!(
                on_leaves == want && via_agg == want,
                "{name}: leaves hold {on_leaves} accounts, aggregator counts {via_agg}, want {want}"
            );
        }
        "create-prepare" => {
            ensure!(
                tables_named(&leaves, "ddl_a").await? == 0,
                "{name}: ddl_a left behind"
            );
            refused(&agg, "SELECT count(*) FROM ddl_a", "ddl_a").await?;
            exec(
                &agg,
                "CREATE TABLE ddl_a (id bigint PRIMARY KEY) WITH (shard_key = 'id')",
            )
            .await?;
            exec(&agg, "DROP TABLE ddl_a").await?;
        }
        "create-decision" => {
            ensure!(
                tables_named(&leaves, "ddl_b").await? == PARTITIONS as i64,
                "{name}: ddl_b missing in some partitions"
            );
            exec(&agg, "INSERT INTO ddl_b VALUES (1), (2), (3)").await?;
            let n = scalar(&agg, "SELECT count(*) FROM ddl_b").await?;
            ensure!(n == "3", "{name}: ddl_b counts {n}");
        }
        "update-prepare" | "update-decision" => {
            let want = if name == "update-prepare" {
                METER_SUM
            } else {
                METER_SUM + METER_ROWS as f64
            };
            let row = first_row(
                &agg,
                "SELECT count(*), count(DISTINCT id), sum(value) FROM meter",
            )
            .await?;
            let (count, distinct, sum): (i64, i64, f64) =
                (parse(&row[0])?, parse(&row[1])?, parse(&row[2])?);
            ensure!(
                count == METER_ROWS && distinct == METER_ROWS && sum == want,
                "{name}: meter has {count} rows ({distinct} ids), sum {sum}, want {METER_ROWS} rows, sum {want}"
            );
        }
        other => bail!("unknown case {other}"),
    }
    let verb = if case.decided > 0 {
        "commits"
    } else {
        "rolls back"
    };
    pass(&format!(
        "{name}: recovery {verb} the transaction everywhere"
    ));
    Ok(())
}

/// Prepared strata transactions across meta and leaves, and commit records in meta. Abort records
/// are not in doubt: a resolver keeps them to turn away a late commit.
pub async fn in_doubt() -> Result<(i64, i64)> {
    let sql = "SELECT count(*) FROM pg_prepared_xacts WHERE starts_with(gid, 'strata_')";
    let mut prepared = 0;
    let meta = connect(&meta()?).await?;
    for client in std::iter::once(&meta).chain(connect_leaves().await?.iter()) {
        prepared += parse::<i64>(&scalar(client, sql).await?)?;
    }
    let decided = parse(
        &scalar(
            &meta,
            "SELECT count(*) FROM strata_decisions WHERE committed",
        )
        .await?,
    )?;
    Ok((prepared, decided))
}

async fn ensure_settled() -> Result<()> {
    let (prepared, decided) = in_doubt().await?;
    ensure!(
        prepared == 0 && decided == 0,
        "{prepared} prepared transactions and {decided} decisions remain"
    );
    Ok(())
}

async fn accounts_on_leaves(leaves: &[Client]) -> Result<i64> {
    let mut n = 0;
    for p in 0..PARTITIONS {
        let sql = format!("SELECT count(*) FROM p{p}.accounts");
        n += parse::<i64>(&scalar(leaf_of(leaves, p), &sql).await?)?;
    }
    Ok(n)
}

async fn tables_named(leaves: &[Client], name: &str) -> Result<i64> {
    let sql = format!("SELECT count(*) FROM pg_tables WHERE tablename = '{name}'");
    let mut n = 0;
    for leaf in leaves {
        n += parse::<i64>(&scalar(leaf, &sql).await?)?;
    }
    Ok(n)
}
