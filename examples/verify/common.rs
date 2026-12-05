//! Connections and query helpers shared by the per-layer checks.

use std::collections::BTreeSet;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use futures::TryStreamExt;
use object_store::ObjectStore;
use object_store::aws::{AmazonS3, AmazonS3Builder};
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

pub const PARTITIONS: usize = 8;

// The checks find the cluster through the same env as the aggregator (scripts/lib.sh exports it),
// so every cluster backend configures both in one place.
fn var(name: &str) -> Result<String> {
    std::env::var(name).with_context(|| format!("{name} is not set"))
}

pub fn aggregator() -> Result<String> {
    let (host, port) = listen()?;
    Ok(format!("host={host} port={port} user=postgres"))
}

/// The aggregator's host and port, from STRATA_LISTEN.
pub fn listen() -> Result<(String, String)> {
    let listen = std::env::var("STRATA_LISTEN").unwrap_or_else(|_| "127.0.0.1:5433".to_owned());
    let (host, port) = listen
        .rsplit_once(':')
        .with_context(|| format!("STRATA_LISTEN is not host:port: {listen}"))?;
    Ok((host.to_owned(), port.to_owned()))
}

pub fn meta() -> Result<String> {
    var("STRATA_META")
}

pub fn pass(name: &str) {
    println!("PASS {name}");
}

/// Collects check results, so one run of a suite reports every failure.
#[derive(Default)]
pub struct Report {
    checks: usize,
    failures: Vec<String>,
}

impl Report {
    pub fn check(&mut self, name: &str, result: Result<()>) {
        self.checks += 1;
        match result {
            Ok(()) => pass(name),
            Err(e) => {
                println!("FAIL {name}: {e:#}");
                self.failures.push(name.to_owned());
            }
        }
    }

    /// A check whose success carries a detail (timings, messages) for the record.
    pub fn detail(&mut self, name: &str, result: Result<String>) {
        match result {
            Ok(detail) if detail.is_empty() => self.check(name, Ok(())),
            Ok(detail) => self.check(&format!("{name} ({detail})"), Ok(())),
            Err(e) => self.check(name, Err(e)),
        }
    }

    pub fn finish(self) -> Result<()> {
        println!("{} checks, {} failed", self.checks, self.failures.len());
        ensure!(
            self.failures.is_empty(),
            "failed: {}",
            self.failures.join("; ")
        );
        Ok(())
    }
}

pub async fn connect(dsn: &str) -> Result<Client> {
    let (client, connection) = tokio_postgres::connect(dsn, NoTls)
        .await
        .with_context(|| format!("connect {dsn}"))?;
    tokio::spawn(connection);
    Ok(client)
}

/// One connection per leaf, in `STRATA_LEAVES` order.
pub async fn connect_leaves() -> Result<Vec<Client>> {
    let mut leaves = Vec::new();
    for dsn in var("STRATA_LEAVES")?.split(',') {
        leaves.push(connect(dsn).await?);
    }
    Ok(leaves)
}

/// Partition `p` lives on leaf `p % leaves` (the map the aggregator creates on first boot).
pub fn leaf_of(leaves: &[Client], partition: usize) -> &Client {
    &leaves[partition % leaves.len()]
}

/// The bucket the aggregator writes segments to, configured from the same env as the aggregator.
pub fn bucket() -> Result<AmazonS3> {
    Ok(AmazonS3Builder::new()
        .with_endpoint(var("STRATA_S3_ENDPOINT")?)
        .with_bucket_name(var("STRATA_S3_BUCKET")?)
        .with_region(var("STRATA_S3_REGION")?)
        .with_access_key_id(var("STRATA_S3_ACCESS_KEY")?)
        .with_secret_access_key(var("STRATA_S3_SECRET_KEY")?)
        .with_allow_http(true)
        .build()?)
}

/// Checks read results as text, the way Postgres prints them, so they use the simple protocol. The
/// extended protocol has its own checks (sql.rs, types.rs).
async fn messages(client: &Client, sql: &str) -> Result<Vec<SimpleQueryMessage>> {
    client
        .simple_query(sql)
        .await
        .with_context(|| sql.to_owned())
}

pub async fn exec(client: &Client, sql: &str) -> Result<()> {
    messages(client, sql).await.map(drop)
}

pub async fn rows(client: &Client, sql: &str) -> Result<Vec<Vec<String>>> {
    Ok(messages(client, sql)
        .await?
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(
                (0..r.len())
                    .map(|i| r.get(i).unwrap_or("NULL").to_owned())
                    .collect(),
            ),
            _ => None,
        })
        .collect())
}

/// The rows of `sql`, a SHOW [FULL] PROCESSLIST, of the connections `labels` names by their
/// ids (`connection_id`), by label.
pub async fn processes(
    client: &Client,
    sql: &str,
    labels: &[(&str, String)],
) -> Result<std::collections::BTreeMap<String, Vec<String>>> {
    Ok(rows(client, sql)
        .await?
        .into_iter()
        .filter_map(|row| {
            let (label, _) = labels.iter().find(|(_, id)| *id == row[0])?;
            Some((label.to_string(), row))
        })
        .collect())
}

/// The connection's SHOW PROCESSLIST id, as SingleStore's CONNECTION_ID() gives it.
pub async fn connection_id(client: &Client) -> Result<String> {
    scalar(client, "SELECT CONNECTION_ID()").await
}

pub async fn first_row(client: &Client, sql: &str) -> Result<Vec<String>> {
    rows(client, sql)
        .await?
        .into_iter()
        .next()
        .with_context(|| format!("no rows: {sql}"))
}

pub async fn scalar(client: &Client, sql: &str) -> Result<String> {
    Ok(first_row(client, sql).await?.remove(0))
}

pub async fn column(client: &Client, sql: &str) -> Result<Vec<String>> {
    Ok(rows(client, sql)
        .await?
        .into_iter()
        .map(|mut r| r.remove(0))
        .collect())
}

pub async fn affected(client: &Client, sql: &str) -> Result<u64> {
    messages(client, sql)
        .await?
        .into_iter()
        .find_map(|m| match m {
            SimpleQueryMessage::CommandComplete(n) => Some(n),
            _ => None,
        })
        .with_context(|| format!("no command tag: {sql}"))
}

pub async fn refused(client: &Client, sql: &str, expected: &str) -> Result<()> {
    match client.simple_query(sql).await {
        Ok(_) => bail!("expected a refusal: {sql}"),
        Err(e) => {
            let message = e
                .as_db_error()
                .map(|d| d.message().to_owned())
                .unwrap_or_else(|| e.to_string());
            ensure!(
                message.contains(expected),
                "{sql}\n  expected an error containing `{expected}`, got `{message}`"
            );
            Ok(())
        }
    }
}

pub fn parse<T: std::str::FromStr>(s: &str) -> Result<T>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    s.parse().with_context(|| format!("parse `{s}`"))
}

/// Matches `<op> table=<table>` followed by more fields, so `readings` does not match
/// `readings_row`.
fn log_marker(op: &str, table: &str) -> String {
    format!(" {op} table={table} ")
}

/// The most recent aggregator log line for `<op> table=<table>`.
pub fn last_log_line(log: &str, op: &str, table: &str) -> Result<String> {
    let text = std::fs::read_to_string(log).with_context(|| format!("read {log}"))?;
    let marker = log_marker(op, table);
    text.lines()
        .rev()
        .find(|l| l.contains(&marker))
        .map(str::to_owned)
        .with_context(|| format!("no `{op} table={table}` line in {log}"))
}

pub fn count_log_lines(log: &str, op: &str, table: &str) -> Result<usize> {
    let text = std::fs::read_to_string(log).with_context(|| format!("read {log}"))?;
    let marker = log_marker(op, table);
    Ok(text.lines().filter(|l| l.contains(&marker)).count())
}

/// The `key=[a, b, ...]` list in a log line.
pub fn log_list(line: &str, key: &str) -> Result<Vec<String>> {
    let list = line
        .split_once(&format!("{key}=["))
        .and_then(|(_, rest)| rest.split_once(']'))
        .with_context(|| format!("no {key} list in `{line}`"))?
        .0;
    Ok(list
        .split(',')
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .collect())
}

/// Checks the partitions named in the most recent `<op>` log line for `table`.
pub fn ensure_partitions(
    log: &str,
    op: &str,
    table: &str,
    ok: impl Fn(usize) -> bool,
) -> Result<()> {
    let line = last_log_line(log, op, table)?;
    let n = log_list(&line, "partitions")?.len();
    ensure!(ok(n), "`{op}` touched {n} partitions: {line}");
    Ok(())
}

/// STRATA_FLUSH_ROWS in the verify scripts that run columnstore checks.
pub const FLUSH_ROWS: i64 = 500;

/// Waits until every partition of `table` holds fewer hot rows than the flush threshold, so no
/// flush is pending or running.
pub async fn wait_for_flush(leaves: &[Client], table: &str) -> Result<()> {
    wait_until(
        Duration::from_secs(10),
        "hot rows below the flush threshold",
        || async move {
            for p in 0..PARTITIONS {
                let sql = format!("SELECT count(*) FROM p{p}.{table}");
                if parse::<i64>(&scalar(leaf_of(leaves, p), &sql).await?)? >= FLUSH_ROWS {
                    return Ok(false);
                }
            }
            Ok(true)
        },
    )
    .await
}

/// The `key=<number>` field in a log line.
pub fn log_number(line: &str, key: &str) -> Result<usize> {
    let value = line
        .split_once(&format!(" {key}="))
        .map(|(_, rest)| rest.split(' ').next().unwrap_or_default())
        .with_context(|| format!("no {key} in `{line}`"))?;
    parse(value)
}

/// Polls `check` until it returns true or `timeout` passes.
pub async fn wait_until<F, Fut>(timeout: Duration, what: &str, mut check: F) -> Result<()>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<bool>>,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if check().await? {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    bail!("timed out after {timeout:?} waiting for {what}")
}

/// An aggregator a suite starts itself (the T5 and T7 suites start, kill and freeze theirs),
/// logging to its own file. Killed when dropped.
pub struct Aggregator {
    child: Child,
    log: PathBuf,
}

impl Aggregator {
    /// Starts `bin` with the cluster env, FLUSH_ROWS and `env`; returns once it listens.
    pub async fn start(bin: &str, log: PathBuf, env: &[(&str, &str)]) -> Result<Self> {
        let file = File::create(&log)?;
        let mut command = Command::new(bin);
        // A segment cache each: two aggregators running at once cannot share one.
        if let Ok(base) = std::env::var("STRATA_SEGMENT_CACHE_DIR") {
            let name = log.file_stem().context("the log has no file name")?;
            command.env("STRATA_SEGMENT_CACHE_DIR", PathBuf::from(base).join(name));
        }
        // An aggregator on the first leaves only (T12, T13) has the workers beside those.
        if let (Some((_, leaves)), Ok(workers)) = (
            env.iter().find(|(k, _)| *k == "STRATA_LEAVES"),
            std::env::var("STRATA_WORKERS"),
        ) {
            let n = leaves.split(',').count();
            let workers: Vec<&str> = workers.split(',').take(n).collect();
            command.env("STRATA_WORKERS", workers.join(","));
        }
        let child = command
            .env("STRATA_FLUSH_ROWS", FLUSH_ROWS.to_string())
            .env("STRATA_FLUSH_INTERVAL_MS", "100")
            .envs(env.iter().copied())
            .stdout(file.try_clone()?)
            .stderr(file)
            .spawn()
            .with_context(|| format!("start {bin}"))?;
        let mut agg = Self { child, log };
        let deadline = Instant::now() + Duration::from_secs(60);
        while !agg.log()?.contains("listening") {
            if let Some(status) = agg.child.try_wait()? {
                bail!(
                    "the aggregator exited ({status}); see {}",
                    agg.log.display()
                );
            }
            ensure!(
                Instant::now() < deadline,
                "the aggregator does not listen; see {}",
                agg.log.display()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(agg)
    }

    pub fn log(&self) -> Result<String> {
        std::fs::read_to_string(&self.log).with_context(|| format!("read {}", self.log.display()))
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    /// Waits for the process to exit by itself (a failpoint).
    pub fn wait(mut self) -> Result<std::process::ExitStatus> {
        Ok(self.child.wait()?)
    }

    /// SIGKILL: the process gets no chance to finish anything.
    pub fn kill(mut self) -> Result<()> {
        self.child.kill()?;
        self.child.wait()?;
        Ok(())
    }
}

impl Drop for Aggregator {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub async fn prepared(client: &Client) -> Result<i64> {
    parse(
        &scalar(
            client,
            "SELECT count(*) FROM pg_prepared_xacts WHERE starts_with(gid, 'strata_')",
        )
        .await?,
    )
}

/// Hot rows of `table` across all partitions, read on the leaves.
pub async fn hot_rows(table: &str) -> Result<i64> {
    let leaves = connect_leaves().await?;
    let mut n = 0;
    for p in 0..PARTITIONS {
        let sql = format!("SELECT count(*) FROM p{p}.{table}");
        n += parse::<i64>(&scalar(leaf_of(&leaves, p), &sql).await?)?;
    }
    Ok(n)
}

/// Waits until `table` has no hot rows. The suite inserts at least a threshold's worth into
/// every partition, so each one flushes.
pub async fn flushed(table: &str, within: Duration) -> Result<String> {
    let start = Instant::now();
    wait_until(within, &format!("{table} to be flushed"), || async move {
        Ok(hot_rows(table).await? == 0)
    })
    .await?;
    Ok(secs(start.elapsed()))
}

/// Each segment's file and its graphs' (D49), as a leaf lists them.
pub const SEGMENT_FILES: &str = "SELECT path FROM strata.segments \
     UNION SELECT path || '.' || key || '.hnsw' FROM strata.segments, unnest(ann) AS key";

/// Every segment the leaves list is in the bucket, with its graphs. A crash may leave files no
/// segment lists (GC removes them later), never a listed segment without its file.
pub async fn segments_present() -> Result<String> {
    let mut listed = BTreeSet::new();
    for leaf in connect_leaves().await? {
        listed.extend(column(&leaf, SEGMENT_FILES).await?);
    }
    let stored: BTreeSet<String> = bucket()?
        .list(Some(&object_store::path::Path::from("segments")))
        .map_ok(|o| o.location.to_string())
        .try_collect()
        .await?;
    let missing: Vec<_> = listed.difference(&stored).collect();
    ensure!(
        missing.is_empty(),
        "listed segments without a file: {missing:?}"
    );
    Ok(format!(
        "{} unreferenced files",
        stored.difference(&listed).count()
    ))
}

/// How many segment files of `table` the bucket holds, of every incarnation of it.
pub async fn segment_files(table: &str) -> Result<usize> {
    let prefix = object_store::path::Path::from(format!("segments/{table}"));
    let files: Vec<_> = bucket()?.list(Some(&prefix)).try_collect().await?;
    Ok(files.len())
}

pub fn no_panics(out: &Path) -> Result<String> {
    for entry in std::fs::read_dir(out)? {
        let path = entry?.path();
        if path.to_string_lossy().ends_with("aggregator.log")
            && std::fs::read_to_string(&path)?.contains("panicked")
        {
            bail!("{} has a panic", path.display());
        }
    }
    Ok(String::new())
}

/// The table is in meta and on none of `leaves`.
pub async fn absent(leaves: &[String], table: &str) -> Result<String> {
    let meta = connect(&meta()?).await?;
    let n = scalar(
        &meta,
        &format!("SELECT count(*) FROM strata_tables WHERE name = '{table}'"),
    )
    .await?;
    ensure!(n == "0", "meta lists {table}");
    for dsn in leaves {
        let leaf = connect(dsn).await?;
        let sql = format!("SELECT count(*) FROM pg_tables WHERE tablename = '{table}'");
        let n = scalar(&leaf, &sql).await?;
        ensure!(n == "0", "{dsn} has {n} {table} tables");
        let sql = format!("SELECT count(*) FROM strata.tables WHERE name = '{table}'");
        let n = scalar(&leaf, &sql).await?;
        ensure!(n == "0", "{dsn} still lists {table}");
        // A columnstore table's key tables and their trigger function (D8).
        let sql = format!(
            "SELECT (SELECT count(*) FROM pg_class WHERE starts_with(relname::text, '{table}:')) \
                  + (SELECT count(*) FROM pg_proc WHERE starts_with(proname::text, '{table}:'))"
        );
        let n = scalar(&leaf, &sql).await?;
        ensure!(
            n == "0",
            "{dsn} has {n} key tables or functions of {table} left"
        );
    }
    Ok(String::new())
}

pub fn message(e: &tokio_postgres::Error) -> String {
    e.as_db_error()
        .map(|d| d.message().to_owned())
        .unwrap_or_else(|| e.to_string())
}

pub fn secs(d: Duration) -> String {
    format!("{:.1}s", d.as_secs_f64())
}
