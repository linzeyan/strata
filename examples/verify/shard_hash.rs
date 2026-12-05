//! The shard hash of text keys: each row is in the partition FNV-1a and MurmurHash3's fmix64 of
//! its key name (written again here, not taken from the code checked), however it was written (a
//! general INSERT, COPY, the fast path's INSERT, the flusher's segments), and every read finds it
//! there (the fast path, the general path pruned to that one partition). Keys of bytes alike in
//! their low bits spread over every partition: FNV-1a alone put them all in one.

use anyhow::{Result, ensure};
use tokio_postgres::Client;

use crate::common::*;
use crate::sql::{Ctx, wait_flushed};

pub(crate) fn fmix64(mut k: u64) -> u64 {
    k ^= k >> 33;
    k = k.wrapping_mul(0xff51_afd7_ed55_8ccd);
    k ^= k >> 33;
    k = k.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    k ^ (k >> 33)
}

/// The partition of a row whose text shard key is `key`, none of the partitions split.
fn home(key: &str) -> usize {
    let fnv = |hash: u64, bytes: &[u8]| {
        bytes.iter().fold(hash, |hash, &b| {
            (hash ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3)
        })
    };
    let hash = fnv(
        fnv(0xcbf2_9ce4_8422_2325, &(key.len() as u64).to_le_bytes()),
        key.as_bytes(),
    );
    (fmix64(hash) % PARTITIONS as u64) as usize
}

/// Every key of three of '0', '8', 'H', 'P', 'X', 'h', 'p', 'x' (0 modulo 8 each).
fn keys() -> Vec<String> {
    let chars = "08HPXhpx".chars().collect::<Vec<_>>();
    let mut keys = Vec::new();
    for a in &chars {
        for b in &chars {
            for c in &chars {
                keys.push(format!("{a}{b}{c}"));
            }
        }
    }
    keys
}

pub(crate) async fn checks(ctx: &Ctx, log: &str, report: &mut Report) -> Result<()> {
    exec(
        &ctx.agg,
        "CREATE TABLE hk (k text NOT NULL, n int NOT NULL) WITH (shard_key = 'k'); \
         CREATE TABLE hkc (k text NOT NULL, n int NOT NULL) \
         WITH (shard_key = 'k', storage = 'columnstore')",
    )
    .await?;
    let result = async {
        let keys = keys();
        let homes = (keys.iter().map(|k| home(k))).collect::<std::collections::BTreeSet<_>>();
        ensure!(
            homes.len() == PARTITIONS,
            "the keys' homes are {homes:?}, not every partition"
        );
        let client = connect(&aggregator()?).await?;
        // A general INSERT of many rows, COPY, and the fast path's INSERT of one, a third each.
        let third = keys.len() / 3;
        let values = (keys[..third].iter().enumerate())
            .map(|(n, k)| format!("('{k}', {n})"))
            .collect::<Vec<_>>()
            .join(", ");
        exec(&client, &format!("INSERT INTO hk VALUES {values}")).await?;
        let lines = (keys[third..2 * third].iter().enumerate())
            .map(|(n, k)| format!("{k}\t{}\n", third + n))
            .collect::<String>();
        let sink = client.copy_in("COPY hk FROM STDIN").await?;
        futures::pin_mut!(sink);
        futures::SinkExt::send(&mut sink, bytes::Bytes::from(lines)).await?;
        sink.finish().await?;
        let insert = client.prepare("INSERT INTO hk VALUES ($1, $2)").await?;
        for (n, k) in keys.iter().enumerate().skip(2 * third) {
            client.execute(&insert, &[k, &(n as i32)]).await?;
        }
        placed(ctx, &keys).await?;
        point_reads(log, &client, &keys).await?;
        pruned(log, &client, "hk", &keys).await?;
        exec(&client, "INSERT INTO hkc SELECT * FROM hk").await?;
        wait_flushed(ctx, "hkc").await?;
        pruned(log, &client, "hkc", &keys).await?;
        Ok(())
    }
    .await;
    report.check(
        "text shard keys are placed by FNV-1a and fmix64: 512 keys of bytes alike modulo 8 cover \
         every partition, each row is in its key's partition on the leaves whether written by a \
         general INSERT, COPY or the fast path, and the fast path and the general path pruned to \
         that partition read it, from hot rows and from segments",
        result,
    );
    exec(&ctx.agg, "DROP TABLE hk; DROP TABLE hkc").await?;
    Ok(())
}

/// Each partition's copy of hk on its leaf holds exactly the keys whose home it is.
async fn placed(ctx: &Ctx, keys: &[String]) -> Result<()> {
    let mut found = 0;
    for p in 0..PARTITIONS {
        let held = column(leaf_of(&ctx.leaves, p), &format!("SELECT k FROM p{p}.hk")).await?;
        if let Some(k) = held.iter().find(|k| home(k) != p) {
            anyhow::bail!("{k} is in partition {p}, its home is {}", home(k));
        }
        found += held.len();
    }
    ensure!(
        found == keys.len(),
        "{found} rows on the leaves, {} written",
        keys.len()
    );
    Ok(())
}

/// Each key bound in a point query: its row, and no partition scanned (the fast path routed it).
async fn point_reads(log: &str, client: &Client, keys: &[String]) -> Result<()> {
    let before = count_log_lines(log, "scan", "hk")?;
    let select = client.prepare("SELECT n FROM hk WHERE k = $1").await?;
    for (n, k) in keys.iter().enumerate() {
        let got: Vec<i32> = (client.query(&select, &[k]).await?.iter())
            .map(|r| r.get(0))
            .collect();
        ensure!(got == [n as i32], "k = {k}: {got:?}, want [{n}]");
    }
    let scanned = count_log_lines(log, "scan", "hk")? - before;
    ensure!(scanned == 0, "{scanned} scans of hk for point reads");
    Ok(())
}

/// Each key through the general path: sum(n) reads only the key's home, where its row is.
async fn pruned(log: &str, client: &Client, table: &str, keys: &[String]) -> Result<()> {
    for (n, k) in keys.iter().enumerate() {
        let sql = format!("SELECT sum(n) FROM {table} WHERE k = '{k}'");
        let got = scalar(client, &sql).await?;
        ensure!(got == n.to_string(), "{sql}: {got}, want {n}");
        let partitions = log_list(&last_log_line(log, "scan", table)?, "partitions")?;
        ensure!(
            partitions == [home(k).to_string()],
            "{sql}: the scan read partitions {partitions:?}, the key's home is {}",
            home(k)
        );
    }
    Ok(())
}
