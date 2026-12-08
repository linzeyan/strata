//! Segment reads (design.md D24 and 6j), part of T4: a scan of a wide columnstore table answers as
//! Postgres does, and reads of each segment file only its footer and the column chunks of the
//! columns it needs, from the cache or in ranged GETs; an aggregator started again with the same
//! cache directory reads what the one before kept. A partition's files are read by several of the
//! scan's streams. An IVFFlat index covers segments, as an HNSW one does (D49).

use std::time::Duration;

use anyhow::{Context, Result, ensure};

use crate::common::*;
use crate::sql::{Ctx, answered};

/// Columns besides k: enough that one column is a small share of a file.
const WIDE: usize = 16;
/// Rows: two row groups (flush::ROW_GROUP_ROWS) in a partition's segment, at least.
const ROWS: usize = 200_000;

fn columns() -> String {
    (1..=WIDE)
        .map(|i| format!(", c{i} bigint"))
        .collect::<String>()
}

fn values() -> String {
    (1..=WIDE)
        .map(|i| format!(", (g * {i} + 7) % 100003"))
        .collect::<String>()
}

const STATEMENTS: &[&str] = &[
    "SELECT count(*), sum(c3) FROM seg_wide",
    "SELECT sum(c1 + c16), min(c8), max(c9) FROM seg_wide WHERE c2 > 50000",
    "SELECT c5, count(*) FROM seg_wide WHERE k <= 2000 GROUP BY c5 ORDER BY count(*) DESC, c5 \
     LIMIT 5",
    "SELECT * FROM seg_wide WHERE k IN (1, 77777, 199999) ORDER BY k",
];

pub(crate) async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    let create = format!("CREATE TABLE seg_wide (k bigint NOT NULL{})", columns());
    let insert = format!(
        "INSERT INTO seg_wide SELECT g{} FROM generate_series(1, {ROWS}) AS g",
        values()
    );
    exec(
        &ctx.agg,
        &format!("{create} WITH (shard_key = 'k', storage = 'columnstore')"),
    )
    .await?;
    exec(&ctx.agg, &insert).await?;
    ctx.meta
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS seg_wide; {create}; {insert}"
        ))
        .await?;
    wait_flushed(ctx, "seg_wide").await?;

    let strata = answered(&ctx.agg, STATEMENTS, true).await;
    let postgres = answered(&ctx.meta, STATEMENTS, true).await;
    report.check(
        "a wide columnstore table's segments answer as Postgres does",
        same(&strata, &postgres),
    );

    report.detail(
        "an aggregator with an empty cache downloads only the footers and the column chunks \
         read, in ranged GETs, keeps them, and reads them again from the cache, as an aggregator \
         started again with the same cache directory does",
        ranged(ctx).await,
    );
    report.detail(
        "a scan of one partition shares its segment files among several streams, and answers as \
         Postgres does",
        parallel(ctx).await,
    );
    report.detail(
        "IVFFlat indexes cover segments: their lists answer the nearest rows, all of Postgres's \
         with every list probed, those of the nearest lists with fewer, more with an iterative \
         scan, and none with its filters",
        ivfflat(ctx).await,
    );
    Ok(())
}

/// A partition's segment files are shared among the scan's streams (6j): a scan of one partition
/// of several segment files answers as Postgres does, with more than one stream reading them.
async fn parallel(ctx: &Ctx) -> Result<String> {
    let create = "CREATE TABLE seg_one (k bigint NOT NULL, v bigint)";
    exec(
        &ctx.agg,
        &format!("{create} WITH (shard_key = 'k', storage = 'columnstore')"),
    )
    .await?;
    ctx.meta
        .batch_execute(&format!("DROP TABLE IF EXISTS seg_one; {create}"))
        .await?;
    // A flush each, so a segment file each in every partition; every k in each file, so that
    // none is skipped by its bounds.
    for i in 0..8 {
        let insert = format!(
            "INSERT INTO seg_one SELECT g * 8 + {i}, g * {i} FROM generate_series(1, 20000) AS g"
        );
        exec(&ctx.agg, &insert).await?;
        exec(&ctx.meta, &insert).await?;
        wait_flushed(ctx, "seg_one").await?;
    }
    let statements = [
        "SELECT count(*), sum(v), min(k), max(k) FROM seg_one WHERE k = 8003",
        "SELECT count(*), sum(v), count(DISTINCT v % 1000) FROM seg_one",
    ];
    let strata = answered(&ctx.agg, &statements, true).await;
    let postgres = answered(&ctx.meta, &statements, true).await;
    ensure!(
        strata == postgres,
        "strata:   {strata:?}\npostgres: {postgres:?}"
    );
    let log = std::fs::read_to_string(ctx.out.join("03-aggregator.log"))?;
    let line = log
        .lines()
        .rev()
        .find(|l| {
            l.contains(" scan table=seg_one ")
                && log_list(l, "partitions").is_ok_and(|p| p.len() == 1)
        })
        .context("no scan of one partition of seg_one")?;
    let (streams, parallel, read) = (
        log_number(line, "streams")?,
        log_number(line, "parallel")?,
        log_number(line, "read")?,
    );
    ensure!(
        read >= 8 && streams > 1 && parallel > 1,
        "one partition's {read} files read by {parallel} of {streams} streams: {line}"
    );
    exec(&ctx.agg, "DROP TABLE seg_one").await?;
    Ok(format!(
        "{read} files of one partition read by {parallel} of {streams} streams"
    ))
}

/// IVFFlat covers segments (6j): a flush builds each segment's lists of an IVFFlat index; with
/// every list probed the nearest rows are Postgres's exact ones, with fewer probes the segments
/// return the rows of their nearest lists only, an iterative scan reads on until the LIMIT is met,
/// and one with filters reads the segments whole.
async fn ivfflat(ctx: &Ctx) -> Result<String> {
    // A session of its own on meta: pgvector, once loaded, adds settings other groups compare.
    let oracle = connect(&meta()?).await?;
    let had = scalar(
        &oracle,
        "SELECT count(*) FROM pg_extension WHERE extname = 'vector'",
    )
    .await?
        == "1";
    let create = "CREATE TABLE seg_vec (k int NOT NULL, v vector(3))";
    let insert = "INSERT INTO seg_vec SELECT g, ('[' || g * 7 % 101 || ',' || g * 13 % 97 || ',' \
                  || g % 89 || ']')::vector FROM generate_series(1, 4000) AS g";
    oracle
        .batch_execute(&format!(
            "CREATE EXTENSION IF NOT EXISTS vector; DROP TABLE IF EXISTS seg_vec; {create}; {insert}"
        ))
        .await?;
    let agg = connect(&aggregator()?).await?;
    exec(
        &agg,
        &format!("{create} WITH (shard_key = 'k', storage = 'columnstore')"),
    )
    .await?;
    exec(
        &agg,
        "CREATE INDEX seg_vec_ivf ON seg_vec USING ivfflat (v vector_l2_ops) WITH (lists = 4)",
    )
    .await?;
    exec(&agg, insert).await?;
    wait_flushed(ctx, "seg_vec").await?;
    let result = async {
        let mut listed = 0;
        let mut segments = 0;
        for leaf in &ctx.leaves {
            let counts = rows(
                leaf,
                "SELECT count(*), count(*) FILTER (WHERE '2.vector_l2_ops.ivfflat' = ANY(ann)) \
                 FROM strata.segments WHERE table_name = 'seg_vec'",
            )
            .await?;
            segments += counts[0][0].parse::<usize>()?;
            listed += counts[0][1].parse::<usize>()?;
        }
        ensure!(
            segments > 0 && listed == segments,
            "{listed} of {segments} segments have lists"
        );
        let log = ctx.out.join("03-aggregator.log");
        let log = log.to_str().expect("a UTF-8 path");
        let searched = || log_number(&last_log_line(log, "scan", "seg_vec")?, "searched");
        // Distances, not rows: rows at one distance come in any order.
        let nearest = |limit: usize| {
            format!(
                "SELECT v <-> '[50,40,30]' FROM (SELECT v FROM seg_vec \
                 ORDER BY v <-> '[50,40,30]' LIMIT {limit}) s"
            )
        };
        exec(&agg, "SET ivfflat.probes = 4").await?;
        let exact = nearest(10);
        let (strata, postgres) = (
            answered(&agg, &[exact.as_str()], true).await,
            answered(&oracle, &[exact.as_str()], true).await,
        );
        ensure!(
            strata == postgres,
            "every list probed:\nstrata:   {strata:?}\npostgres: {postgres:?}"
        );
        let all = searched()?;
        ensure!(all == segments, "{all} of {segments} segments searched");
        let count = |limit| format!("SELECT count(*) FROM ({}) n", nearest(limit));
        // The index's `lists = 4`, not pgvector's default 100: four probes reach every row.
        let every: usize = scalar(&agg, &count(3000)).await?.parse()?;
        ensure!(
            every == 3000,
            "{every} rows of the nearest 3000 with ivfflat.probes = lists = 4"
        );
        exec(&agg, "SET ivfflat.probes = 1").await?;
        let some: usize = scalar(&agg, &count(3000)).await?.parse()?;
        ensure!(
            some < 3000 && searched()? == segments,
            "{some} rows of the nearest 3000 with ivfflat.probes = 1"
        );
        exec(&agg, "SET ivfflat.iterative_scan = relaxed_order").await?;
        let on: usize = scalar(&agg, &count(3000)).await?.parse()?;
        ensure!(on == 3000, "{on} rows with ivfflat.iterative_scan");
        // With filters an iterative scan does not use the lists: the LIMIT is met among the rows
        // the filters keep.
        let filtered = "SELECT v <-> '[50,40,30]' FROM (SELECT v FROM seg_vec WHERE k % 2 = 0 \
             ORDER BY v <-> '[50,40,30]' LIMIT 10) s"
            .to_string();
        let (strata, postgres) = (
            answered(&agg, &[filtered.as_str()], true).await,
            answered(&oracle, &[filtered.as_str()], true).await,
        );
        ensure!(
            strata == postgres && searched()? == 0,
            "an iterative scan with filters:\nstrata:   {strata:?}\npostgres: {postgres:?}"
        );
        Ok(format!(
            "{segments} segments, {some} rows of 3000 with one list probed"
        ))
    }
    .await;
    exec(&agg, "DROP TABLE seg_vec").await?;
    let drop = match had {
        true => "DROP TABLE seg_vec",
        false => "DROP TABLE seg_vec; DROP EXTENSION vector",
    };
    oracle.batch_execute(drop).await?;
    result
}

/// Every row of `table` in segments. Each partition's flush of a wide table takes seconds in a
/// debug build on a busy machine, one partition after another: longer than sql.rs allows.
async fn wait_flushed(ctx: &Ctx, table: &str) -> Result<()> {
    let leaves = &ctx.leaves;
    wait_until(
        Duration::from_secs(120),
        "every row flushed",
        || async move {
            for p in 0..PARTITIONS {
                let sql = format!("SELECT count(*) FROM p{p}.{table}");
                if scalar(leaf_of(leaves, p), &sql).await? != "0" {
                    return Ok(false);
                }
            }
            Ok(true)
        },
    )
    .await
}

fn same(strata: &[String], postgres: &[String]) -> Result<()> {
    for ((s, p), sql) in strata.iter().zip(postgres).zip(STATEMENTS) {
        ensure!(s == p, "{sql}\nstrata:   {s}\npostgres: {p}");
    }
    Ok(())
}

/// An aggregator of its own, reading the segments itself, so that nothing is cached at first: the
/// suite's kept what its flushes uploaded.
async fn ranged(ctx: &Ctx) -> Result<String> {
    let mut total = 0;
    for leaf in &ctx.leaves {
        total += scalar(
            leaf,
            "SELECT coalesce(sum(bytes), 0) FROM strata.segments WHERE table_name = 'seg_wide'",
        )
        .await?
        .parse::<usize>()?;
    }
    let (host, port) = listen()?;
    let port = port.parse::<u16>()? + 2;
    let listen = format!("{host}:{port}");
    let dsn = format!("host={host} port={port} user=postgres");
    let cache = ctx.out.join("segments-cache");
    let cache = cache.to_str().expect("a UTF-8 path");
    let sql = "SELECT sum(c3) FROM seg_wide";
    let mut reads = Vec::new();
    for start in 0..2 {
        let log = ctx.out.join(format!("segments-aggregator-{start}.log"));
        // Compaction off, as the suite's: it would download the files into the cache first.
        // Without workers, whose caches hold what the suite's aggregator had them read (D50).
        let env = [
            ("STRATA_LISTEN", listen.as_str()),
            ("STRATA_SEGMENT_CACHE_DIR", cache),
            ("STRATA_COMPACT_INTERVAL_MS", "3600000"),
            ("STRATA_WORKERS", ""),
        ];
        let agg = Aggregator::start(&ctx.bin, log, &env).await?;
        let first = reads.len();
        let client = connect(&dsn).await?;
        for _ in 0..2 - start {
            scalar(&client, sql).await?;
            // The scan's line is written as its last partition read ends.
            let line = wait_line(&agg, reads.len() - first + 1).await?;
            reads.push(Reads::of(&line)?);
        }
        drop(client);
        drop(agg);
    }
    let [cold, warm, reopened] = &reads[..] else {
        unreachable!("three scans")
    };
    ensure!(
        cold.read > 0 && cold.cached == 0 && cold.downloaded > 0,
        "the first scan: {cold:?}"
    );
    // One column of 17, and the footers: well under a quarter of the files.
    ensure!(
        cold.bytes * 4 < total && cold.downloaded * 4 < total,
        "the first scan read {} and downloaded {} of {total} bytes",
        cold.bytes,
        cold.downloaded
    );
    ensure!(
        cold.requests >= cold.read * 2,
        "a footer and the chunks are two requests per file at least: {cold:?}"
    );
    for (scan, what) in [(warm, "again"), (reopened, "after a restart")] {
        ensure!(
            scan.read == cold.read
                && scan.cached == scan.read
                && scan.downloaded == 0
                && scan.requests == 0
                && scan.bytes == cold.bytes,
            "read {what}: {scan:?}, first {cold:?}"
        );
    }
    Ok(format!(
        "{} files of {total} bytes: {} bytes read, {} downloaded in {} requests",
        cold.read, cold.bytes, cold.downloaded, cold.requests
    ))
}

/// The `n`th scan line of seg_wide in `agg`'s log.
async fn wait_line(agg: &Aggregator, n: usize) -> Result<String> {
    let mut found = None;
    wait_until(Duration::from_secs(10), "the scan's log line", || {
        let lines: Vec<String> = agg
            .log()
            .unwrap_or_default()
            .lines()
            .filter(|l| l.contains(" scan table=seg_wide "))
            .map(str::to_owned)
            .collect();
        let line = lines.get(n - 1).cloned();
        let done = line.is_some();
        found = line;
        async move { Ok(done) }
    })
    .await?;
    Ok(found.expect("waited for"))
}

#[derive(Debug)]
struct Reads {
    read: usize,
    cached: usize,
    bytes: usize,
    downloaded: usize,
    requests: usize,
}

impl Reads {
    fn of(line: &str) -> Result<Self> {
        Ok(Self {
            read: log_number(line, "read")?,
            cached: log_number(line, "cached")?,
            bytes: log_number(line, "bytes")?,
            downloaded: log_number(line, "downloaded")?,
            requests: log_number(line, "requests")?,
        })
    }
}
