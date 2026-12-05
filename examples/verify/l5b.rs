//! L5b: CREATE INDEX / DROP INDEX in every partition, with the uniqueness rules of constraints.

use anyhow::{Result, ensure};
use tokio_postgres::Client;

use crate::common::*;

pub async fn checks() -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    let leaves = connect_leaves().await?;
    for table in ["users", "samples"] {
        exec(&agg, &format!("DROP TABLE IF EXISTS {table}")).await?;
    }
    exec(
        &agg,
        "CREATE TABLE users (id bigint NOT NULL, email text NOT NULL, team int NOT NULL) \
         WITH (shard_key = 'id')",
    )
    .await?;
    exec(
        &agg,
        "INSERT INTO users SELECT value, 'u' || CAST(value AS VARCHAR) || '@x', \
         CAST(value % 10 AS INT) FROM generate_series(1, 1000) AS value",
    )
    .await?;

    // 1. Unique indexes follow the constraint rules; a refusal leaves no partition indexed.
    refused(
        &agg,
        "CREATE UNIQUE INDEX users_email ON users (email)",
        "must include shard key",
    )
    .await?;
    ensure!(
        indexes(&leaves, "users_email").await? == 0,
        "a refused index was left in some partitions"
    );
    exec(&agg, "CREATE UNIQUE INDEX users_id ON users (id)").await?;
    ensure!(
        indexes(&leaves, "users_id").await? == PARTITIONS as i64,
        "users_id is missing in some partitions"
    );
    pass("unique index without the shard key is refused; with it, every partition has it");

    // 2. The unique index rejects duplicates, and the whole multi-leaf INSERT with them.
    refused(
        &agg,
        "INSERT INTO users SELECT value, 'dup', 0 FROM generate_series(990, 1100) AS value",
        "duplicate key",
    )
    .await?;
    ensure!(
        users_on_leaves(&leaves).await? == 1000,
        "a failed INSERT left rows behind"
    );
    pass("duplicate ids are rejected and the INSERT leaves no rows on any leaf");

    // 3. Plain indexes, IF NOT EXISTS, and refusals.
    exec(&agg, "CREATE INDEX users_team ON users (team)").await?;
    ensure!(
        indexes(&leaves, "users_team").await? == PARTITIONS as i64,
        "users_team is missing in some partitions"
    );
    refused(
        &agg,
        "CREATE INDEX users_team ON users (team)",
        "already exists",
    )
    .await?;
    exec(
        &agg,
        "CREATE INDEX IF NOT EXISTS users_team ON users (team)",
    )
    .await?;
    let n = scalar(&agg, "SELECT count(*) FROM users WHERE team = 3").await?;
    ensure!(n == "100", "team 3 counted {n}");
    // Built outside a transaction, partition after partition (D67).
    exec(&agg, "CREATE INDEX CONCURRENTLY users_c ON users (team)").await?;
    exec(&agg, "DROP INDEX users_c").await?;
    refused(&agg, "CREATE INDEX nope_i ON nope (id)", "does not exist").await?;
    pass("plain index in every partition; IF NOT EXISTS, CONCURRENTLY and unknown tables handled");

    // 4. Columnstore tables take plain indexes only.
    exec(
        &agg,
        "CREATE TABLE samples (id bigint NOT NULL, device int NOT NULL) \
         WITH (shard_key = 'id', storage = 'columnstore')",
    )
    .await?;
    refused(
        &agg,
        "CREATE UNIQUE INDEX samples_id ON samples (id)",
        "a columnstore table's unique keys are declared in CREATE TABLE",
    )
    .await?;
    exec(&agg, "CREATE INDEX samples_device ON samples (device)").await?;
    ensure!(
        indexes(&leaves, "samples_id").await? == 0
            && indexes(&leaves, "samples_device").await? == PARTITIONS as i64,
        "columnstore indexes are not as expected"
    );
    pass("columnstore tables refuse unique indexes and take plain ones");

    // 5. DROP INDEX removes the index everywhere; without users_id, duplicates go in.
    exec(&agg, "DROP INDEX users_team").await?;
    ensure!(
        indexes(&leaves, "users_team").await? == 0,
        "users_team survived DROP INDEX"
    );
    refused(&agg, "DROP INDEX users_team", "does not exist").await?;
    exec(&agg, "DROP INDEX IF EXISTS users_team").await?;
    exec(&agg, "DROP INDEX users_id").await?;
    exec(&agg, "INSERT INTO users VALUES (1, 'dup', 0)").await?;
    ensure!(
        users_on_leaves(&leaves).await? == 1001,
        "the duplicate was not inserted after DROP INDEX"
    );
    pass("DROP INDEX removes the index from every partition");

    for table in ["users", "samples"] {
        exec(&agg, &format!("DROP TABLE {table}")).await?;
    }
    Ok(())
}

async fn indexes(leaves: &[Client], name: &str) -> Result<i64> {
    let sql = format!("SELECT count(*) FROM pg_indexes WHERE indexname = '{name}'");
    let mut n = 0;
    for leaf in leaves {
        n += parse::<i64>(&scalar(leaf, &sql).await?)?;
    }
    Ok(n)
}

async fn users_on_leaves(leaves: &[Client]) -> Result<i64> {
    let mut n = 0;
    for p in 0..PARTITIONS {
        let sql = format!("SELECT count(*) FROM p{p}.users");
        n += parse::<i64>(&scalar(leaf_of(leaves, p), &sql).await?)?;
    }
    Ok(n)
}
