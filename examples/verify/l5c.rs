//! L5c: BEGIN / COMMIT / ROLLBACK. A block's statements share one transaction per leaf, which
//! COMMIT ends with the same two-phase commit as a single multi-leaf statement.

use std::time::Duration;

use anyhow::{Result, ensure};
use tokio_postgres::Client;

use crate::common::*;

pub async fn checks() -> Result<()> {
    let a = connect(&aggregator()?).await?;
    let b = connect(&aggregator()?).await?;
    let leaves = connect_leaves().await?;
    let meta = connect(&meta()?).await?;
    for table in ["accounts", "events", "metrics", "t"] {
        exec(&a, &format!("DROP TABLE IF EXISTS {table}")).await?;
    }
    exec(
        &a,
        "CREATE TABLE accounts (id bigint NOT NULL, balance bigint NOT NULL) \
         WITH (shard_key = 'id')",
    )
    .await?;

    // 1. A block's writes are visible to the block alone until COMMIT, which makes them
    //    visible on every leaf through two-phase commit.
    exec(&a, "BEGIN").await?;
    exec(
        &a,
        "INSERT INTO accounts SELECT value, 100 FROM generate_series(1, 100) AS value",
    )
    .await?;
    ensure!(
        count(&a, "accounts").await? == 100,
        "the block does not see its own INSERT"
    );
    ensure!(
        count(&b, "accounts").await? == 0 && rows_on_leaves(&leaves, "accounts").await? == 0,
        "uncommitted rows are visible outside the block"
    );
    exec(&a, "COMMIT").await?;
    ensure!(
        count(&b, "accounts").await? == 100,
        "COMMIT did not publish the rows"
    );
    ensure_no_leftovers(&leaves, &meta).await?;
    pass(
        "a block's INSERT is visible only inside the block until COMMIT; nothing is left prepared",
    );

    // 2. ROLLBACK undoes UPDATE and DELETE on every leaf.
    exec(&a, "BEGIN").await?;
    ensure!(affected(&a, "UPDATE accounts SET balance = 0").await? == 100);
    ensure!(affected(&a, "DELETE FROM accounts WHERE id <= 10").await? == 10);
    ensure!(
        balances(&a).await? == ["90", "0"],
        "the block does not see its UPDATE and DELETE"
    );
    exec(&a, "ROLLBACK").await?;
    for client in [&a, &b] {
        ensure!(
            balances(client).await? == ["100", "10000"],
            "ROLLBACK left changes behind"
        );
    }
    wait_no_open(&leaves).await?;
    pass("ROLLBACK undoes UPDATE and DELETE on every leaf");

    // 3. A block reads one snapshot per leaf, whatever other sessions commit meanwhile.
    exec(&a, "BEGIN").await?;
    ensure!(count(&a, "accounts").await? == 100);
    exec(
        &b,
        "INSERT INTO accounts SELECT value, 1 FROM generate_series(201, 210) AS value",
    )
    .await?;
    ensure!(
        count(&a, "accounts").await? == 100,
        "the block saw rows committed after its snapshot"
    );
    exec(&a, "COMMIT").await?;
    ensure!(count(&a, "accounts").await? == 110);
    pass("statements in a block share one snapshot per leaf");

    // 4. A whole block in one query string: the SELECT finishes before COMMIT runs.
    let n = column(
        &a,
        "BEGIN; INSERT INTO accounts VALUES (301, 1), (302, 1); \
         SELECT count(*) FROM accounts; COMMIT",
    )
    .await?;
    ensure!(n == ["112"], "the block in one string counted {n:?}");
    ensure!(count(&b, "accounts").await? == 112);
    ensure_no_leftovers(&leaves, &meta).await?;
    pass("BEGIN ... COMMIT in a single query string");

    // 5. An error fails the block: it rolls back at once, every later statement is refused, and
    //    COMMIT ends it without committing.
    exec(&a, "BEGIN").await?;
    exec(
        &a,
        "INSERT INTO accounts SELECT value, 7 FROM generate_series(401, 420) AS value",
    )
    .await?;
    refused(&a, "SELECT * FROM nope", "does not exist").await?;
    wait_no_open(&leaves).await?;
    for sql in [
        "SELECT count(*) FROM accounts",
        "INSERT INTO accounts VALUES (421, 7)",
        "BEGIN",
    ] {
        refused(&a, sql, "current transaction is aborted").await?;
    }
    exec(&a, "COMMIT").await?;
    ensure!(
        count(&a, "accounts").await? == 112,
        "a failed block left rows behind"
    );
    pass("an error aborts the block; later statements are refused and COMMIT rolls back");

    // 6. DDL in a block is undone by its ROLLBACK, as in Postgres (D58).
    for ddl in [
        "CREATE TABLE t (id bigint NOT NULL) WITH (shard_key = 'id')",
        "CREATE INDEX accounts_balance ON accounts (balance)",
        "DROP TABLE accounts",
    ] {
        exec(&a, "BEGIN").await?;
        exec(&a, ddl).await?;
        exec(&a, "ROLLBACK").await?;
    }
    // SELECT ... INTO is DDL too (D67): its table and rows go with the block.
    exec(&b, "BEGIN").await?;
    exec(&b, "SELECT * INTO t FROM accounts").await?;
    ensure!(
        count(&b, "t").await? == 112,
        "SELECT INTO filled t in its block"
    );
    exec(&b, "ROLLBACK").await?;
    refused(&b, "SELECT * FROM t", "does not exist").await?;
    ensure!(count(&b, "accounts").await? == 112);
    let indexed = scalar(
        &leaves[0],
        "SELECT count(*) FROM pg_indexes WHERE indexname = 'accounts_balance'",
    )
    .await?;
    ensure!(
        indexed == "0",
        "a rolled back CREATE INDEX left indexes behind"
    );
    pass("CREATE, DROP and SELECT ... INTO in a block roll back with it");

    // 7. A client that disconnects mid-block leaves nothing behind.
    let c = connect(&aggregator()?).await?;
    exec(&c, "BEGIN").await?;
    exec(
        &c,
        "INSERT INTO accounts SELECT value, 1 FROM generate_series(501, 550) AS value",
    )
    .await?;
    ensure!(
        open_on_leaves(&leaves).await? >= 2,
        "the block's leaf transactions are not open"
    );
    drop(c);
    wait_no_open(&leaves).await?;
    ensure!(
        count(&b, "accounts").await? == 112,
        "a disconnected client's block was committed"
    );
    pass("disconnecting inside a block rolls it back");

    // 8. Columnstore UPDATE in a block: segment rows change for the block alone, and the
    //    segment locks it holds until COMMIT do not stall the flusher.
    for table in [
        "events (id bigint NOT NULL, v bigint NOT NULL)",
        "metrics (id bigint NOT NULL)",
    ] {
        exec(
            &a,
            &format!("CREATE TABLE {table} WITH (shard_key = 'id', storage = 'columnstore')"),
        )
        .await?;
    }
    exec(
        &a,
        "INSERT INTO events SELECT value, value AS v FROM generate_series(1, 8000) AS value",
    )
    .await?;
    wait_for_flush(&leaves, "events").await?;
    // sum(1..=8000) = 32_004_000; the UPDATE adds 1000 to 2000 rows.
    exec(&a, "BEGIN").await?;
    ensure!(affected(&a, "UPDATE events SET v = v + 1000 WHERE id <= 2000").await? == 2000);
    ensure!(
        sum_v(&a).await? == "34004000",
        "the block does not see its UPDATE"
    );
    ensure!(
        sum_v(&b).await? == "32004000",
        "the uncommitted UPDATE is visible outside the block"
    );
    // The block holds the segment lock of every events partition while committed hot rows pile
    // up there. The flusher visits tables in name order, so had it waited on events, metrics
    // would never flush.
    exec(
        &b,
        "INSERT INTO events SELECT value, value AS v FROM generate_series(8001, 16000) AS value",
    )
    .await?;
    exec(
        &b,
        "INSERT INTO metrics SELECT value FROM generate_series(1, 8000) AS value",
    )
    .await?;
    wait_for_flush(&leaves, "metrics").await?;
    ensure!(
        max_hot(&leaves, "events").await? >= FLUSH_ROWS,
        "events was flushed while the block held its segment locks"
    );
    ensure!(
        sum_v(&a).await? == "34004000",
        "the block saw rows committed after its snapshot"
    );
    exec(&a, "COMMIT").await?;
    wait_for_flush(&leaves, "events").await?;
    // sum(1..=16000) = 128_008_000, plus the UPDATE's 2_000_000.
    let totals = first_row(&b, "SELECT count(*), sum(v) FROM events").await?;
    ensure!(
        totals == ["16000", "130008000"],
        "events after COMMIT: {totals:?}"
    );
    ensure_no_leftovers(&leaves, &meta).await?;
    pass("columnstore UPDATE in a block; the flusher skips locked partitions and flushes the rest");

    for table in ["accounts", "events", "metrics"] {
        exec(&a, &format!("DROP TABLE {table}")).await?;
    }
    Ok(())
}

async fn count(client: &Client, table: &str) -> Result<i64> {
    parse(&scalar(client, &format!("SELECT count(*) FROM {table}")).await?)
}

async fn balances(client: &Client) -> Result<Vec<String>> {
    first_row(client, "SELECT count(*), sum(balance) FROM accounts").await
}

async fn sum_v(client: &Client) -> Result<String> {
    scalar(client, "SELECT sum(v) FROM events").await
}

/// Rows the leaves hold, read without the aggregator.
async fn rows_on_leaves(leaves: &[Client], table: &str) -> Result<i64> {
    let mut n = 0;
    for p in 0..PARTITIONS {
        let sql = format!("SELECT count(*) FROM p{p}.{table}");
        n += parse::<i64>(&scalar(leaf_of(leaves, p), &sql).await?)?;
    }
    Ok(n)
}

async fn max_hot(leaves: &[Client], table: &str) -> Result<i64> {
    let mut max = 0;
    for p in 0..PARTITIONS {
        let sql = format!("SELECT count(*) FROM p{p}.{table}");
        max = max.max(parse::<i64>(&scalar(leaf_of(leaves, p), &sql).await?)?);
    }
    Ok(max)
}

/// Leaf sessions inside a transaction but between statements, as a block's are.
async fn open_on_leaves(leaves: &[Client]) -> Result<i64> {
    let sql = "SELECT count(*) FROM pg_stat_activity WHERE state LIKE 'idle in transaction%'";
    let mut n = 0;
    for leaf in leaves {
        n += parse::<i64>(&scalar(leaf, sql).await?)?;
    }
    Ok(n)
}

/// Polls rather than checks once: a flush also holds a leaf transaction for a moment.
async fn wait_no_open(leaves: &[Client]) -> Result<()> {
    wait_until(
        Duration::from_secs(10),
        "no open leaf transactions",
        || async { Ok(open_on_leaves(leaves).await? == 0) },
    )
    .await
}

async fn ensure_no_leftovers(leaves: &[Client], meta: &Client) -> Result<()> {
    let sql = "SELECT count(*) FROM pg_prepared_xacts";
    for client in leaves.iter().chain([meta]) {
        ensure!(
            scalar(client, sql).await? == "0",
            "a prepared transaction is left"
        );
    }
    ensure!(
        scalar(meta, "SELECT count(*) FROM strata_decisions").await? == "0",
        "a commit decision is left"
    );
    Ok(())
}
