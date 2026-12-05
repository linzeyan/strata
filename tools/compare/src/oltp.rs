//! An OLTP mix in the manner of sysbench: a table of a million rows keyed by id, then point
//! selects, 100-row range sums, updates and inserts by key, each for a fixed time with 1 and 8
//! clients, through prepared statements. Reports throughput and latency percentiles.
//!
//! strata and SingleStore hold the table as a rowstore sharded on id, the layout either gives an
//! OLTP table; Postgres a plain table; SQLite a WAL database file with a connection per client.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use bytes::Bytes;
use futures::SinkExt;
use serde::Serialize;

use crate::engine::{Engine, Kind};

const ROWS: i64 = 1_000_000;
const SECS: u64 = 20;
const CLIENTS: [usize; 2] = [1, 8];

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum Work {
    PointSelect,
    RangeSum,
    Update,
    Insert,
}

const WORK: [Work; 4] = [Work::PointSelect, Work::RangeSum, Work::Update, Work::Insert];

impl Work {
    /// `?` placeholders, rewritten to $n for the Postgres protocol.
    fn sql(self) -> &'static str {
        match self {
            Work::PointSelect => "SELECT c FROM oltp WHERE id = ?",
            Work::RangeSum => "SELECT sum(k) FROM oltp WHERE id BETWEEN ? AND ?",
            Work::Update => "UPDATE oltp SET k = k + 1 WHERE id = ?",
            Work::Insert => "INSERT INTO oltp (id, k, c, pad) VALUES (?, ?, ?, ?)",
        }
    }
}

#[derive(Serialize)]
struct Measured {
    work: Work,
    clients: usize,
    ops: usize,
    errors: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    first_error: Option<String>,
    qps: f64,
    p50_us: u64,
    p95_us: u64,
    p99_us: u64,
}

#[derive(Serialize)]
struct Report {
    engine: &'static str,
    rows: i64,
    load_secs: f64,
    results: Vec<Measured>,
}

pub async fn run(kind: Kind, url: &str, out: &Path) -> Result<()> {
    let start = Instant::now();
    setup(kind, url).await?;
    let mut report = Report {
        engine: kind.name(),
        rows: ROWS,
        load_secs: start.elapsed().as_secs_f64(),
        results: Vec::new(),
    };
    eprintln!("{} oltp: loaded {ROWS} rows in {:.1}s", kind.name(), report.load_secs);
    // Inserts take ids past the loaded ones, unique across clients and rounds.
    let next_id = Arc::new(AtomicI64::new(ROWS + 1));
    for work in WORK {
        for clients in CLIENTS {
            let m = measure(kind, url, work, clients, next_id.clone()).await?;
            eprintln!(
                "{} {:?} x{clients}: {:.0} qps, p50 {} µs, p99 {} µs, {} errors",
                kind.name(),
                work,
                m.qps,
                m.p50_us,
                m.p99_us,
                m.errors
            );
            report.results.push(m);
        }
    }
    std::fs::write(out, serde_json::to_string_pretty(&report)?)?;
    Ok(())
}

async fn setup(kind: Kind, url: &str) -> Result<()> {
    let mut engine = Engine::connect(kind, url).await?;
    if kind == Kind::Sqlite {
        engine.must("PRAGMA journal_mode = WAL").await?;
    }
    engine.run("DROP TABLE IF EXISTS oltp", Duration::from_secs(600)).await?;
    let columns = "id bigint not null, k int not null, c varchar(120) not null, \
                   pad varchar(60) not null, PRIMARY KEY (id)";
    engine
        .must(&match kind {
            Kind::SingleStore => format!("CREATE ROWSTORE TABLE oltp ({columns}, SHARD KEY (id))"),
            // Sharded on the primary key, strata's default (design.md D3).
            _ => format!("CREATE TABLE oltp ({columns})"),
        })
        .await?;
    let row = |id: i64| {
        let mut rng = Rng(id as u64 * 0x9E37_79B9_7F4A_7C15 + 1);
        (id, (rng.next() % ROWS as u64) as i64, rng.text(120), rng.text(60))
    };
    match kind {
        Kind::Strata | Kind::Postgres => {
            let client = engine.postgres().unwrap();
            let sink = client
                .copy_in::<_, Bytes>("COPY oltp FROM STDIN WITH (DELIMITER '|')")
                .await?;
            futures::pin_mut!(sink);
            let mut buf = String::new();
            for id in 1..=ROWS {
                let (id, k, c, pad) = row(id);
                buf.push_str(&format!("{id}|{k}|{c}|{pad}\n"));
                if buf.len() >= 1 << 20 {
                    sink.send(Bytes::from(std::mem::take(&mut buf))).await?;
                }
            }
            sink.send(Bytes::from(buf)).await?;
            sink.finish().await?;
            if kind == Kind::Postgres {
                engine.must("VACUUM ANALYZE oltp").await?;
            }
        }
        Kind::SingleStore => {
            use mysql_async::prelude::Queryable;
            let conn = engine.mysql().unwrap();
            for chunk in (1..=ROWS).collect::<Vec<_>>().chunks(5000) {
                let values: Vec<String> = chunk
                    .iter()
                    .map(|&id| {
                        let (id, k, c, pad) = row(id);
                        format!("({id},{k},'{c}','{pad}')")
                    })
                    .collect();
                conn.query_drop(format!("INSERT INTO oltp VALUES {}", values.join(",")))
                    .await?;
            }
            conn.query_drop("ANALYZE TABLE oltp").await?;
        }
        Kind::Sqlite => {
            let conn = engine.sqlite().unwrap();
            let tx = conn.unchecked_transaction()?;
            {
                let mut insert = tx.prepare("INSERT INTO oltp VALUES (?, ?, ?, ?)")?;
                for id in 1..=ROWS {
                    let (id, k, c, pad) = row(id);
                    insert.execute(rusqlite::params![id, k, c, pad])?;
                }
            }
            tx.commit()?;
            conn.execute_batch("ANALYZE")?;
        }
    }
    Ok(())
}

async fn measure(
    kind: Kind,
    url: &str,
    work: Work,
    clients: usize,
    next_id: Arc<AtomicI64>,
) -> Result<Measured> {
    let deadline = Instant::now() + Duration::from_secs(SECS);
    let mut tasks = Vec::new();
    for client in 0..clients {
        let url = url.to_owned();
        let next_id = next_id.clone();
        let seed = (client as u64 + 1) * 0xA076_1D64_78BD_642F;
        tasks.push(match kind {
            // SQLite blocks: a thread per client, each with its own connection.
            Kind::Sqlite => tokio::task::spawn_blocking(move || {
                sqlite_client(&url, work, deadline, seed, &next_id)
            }),
            _ => tokio::spawn(async move {
                server_client(kind, &url, work, deadline, seed, &next_id).await
            }),
        });
    }
    let (mut latencies, mut errors, mut first_error) = (Vec::new(), 0, None);
    for task in tasks {
        let (l, e, f) = task.await??;
        latencies.extend(l);
        errors += e;
        first_error = first_error.or(f);
    }
    latencies.sort_unstable();
    let pct = |p: f64| -> u64 {
        if latencies.is_empty() {
            0
        } else {
            latencies[((latencies.len() - 1) as f64 * p) as usize] as u64
        }
    };
    Ok(Measured {
        work,
        clients,
        ops: latencies.len(),
        errors,
        first_error,
        qps: latencies.len() as f64 / SECS as f64,
        p50_us: pct(0.50),
        p95_us: pct(0.95),
        p99_us: pct(0.99),
    })
}

type ClientResult = Result<(Vec<u32>, usize, Option<String>)>;

async fn server_client(
    kind: Kind,
    url: &str,
    work: Work,
    deadline: Instant,
    seed: u64,
    next_id: &AtomicI64,
) -> ClientResult {
    let mut rng = Rng(seed);
    let mut latencies = Vec::new();
    let (mut errors, mut first_error) = (0, None);
    let mut engine = Engine::connect(kind, url).await?;
    match kind {
        Kind::Strata | Kind::Postgres => {
            let client = engine.postgres().unwrap();
            let mut n = 0;
            let sql = work.sql().split('?').fold(String::new(), |mut s, part| {
                if !s.is_empty() || n > 0 {
                    n += 1;
                    s.push_str(&format!("${n}"));
                }
                s.push_str(part);
                s
            });
            let stmt = client.prepare(&sql).await.with_context(|| format!("preparing {sql}"))?;
            while Instant::now() < deadline {
                let id = rng.key();
                let start = Instant::now();
                let result = match work {
                    Work::PointSelect => client.query(&stmt, &[&id]).await.map(drop),
                    Work::RangeSum => client.query(&stmt, &[&id, &(id + 99)]).await.map(drop),
                    Work::Update => client.execute(&stmt, &[&id]).await.map(drop),
                    Work::Insert => {
                        let id = next_id.fetch_add(1, Ordering::Relaxed);
                        let k = id as i32;
                        let (c, pad) = (rng.text(120), rng.text(60));
                        client.execute(&stmt, &[&id, &k, &c, &pad]).await.map(drop)
                    }
                };
                record(start, result.map_err(|e| e.to_string()), &mut latencies, &mut errors, &mut first_error);
            }
        }
        Kind::SingleStore => {
            use mysql_async::prelude::Queryable;
            let conn = engine.mysql().unwrap();
            let stmt = conn.prep(work.sql()).await?;
            while Instant::now() < deadline {
                let id = rng.key();
                let start = Instant::now();
                let result = match work {
                    Work::PointSelect => conn.exec::<mysql_async::Row, _, _>(&stmt, (id,)).await.map(drop),
                    Work::RangeSum => {
                        conn.exec::<mysql_async::Row, _, _>(&stmt, (id, id + 99)).await.map(drop)
                    }
                    Work::Update => conn.exec_drop(&stmt, (id,)).await,
                    Work::Insert => {
                        let id = next_id.fetch_add(1, Ordering::Relaxed);
                        conn.exec_drop(&stmt, (id, id as i32, rng.text(120), rng.text(60))).await
                    }
                };
                record(start, result.map_err(|e| e.to_string()), &mut latencies, &mut errors, &mut first_error);
            }
        }
        Kind::Sqlite => unreachable!(),
    }
    Ok((latencies, errors, first_error))
}

fn sqlite_client(url: &str, work: Work, deadline: Instant, seed: u64, next_id: &AtomicI64) -> ClientResult {
    let mut rng = Rng(seed);
    let mut latencies = Vec::new();
    let (mut errors, mut first_error) = (0, None);
    let conn = rusqlite::Connection::open(url)?;
    // Writers wait for the lock as the servers' do, instead of failing at once with SQLITE_BUSY.
    conn.busy_timeout(Duration::from_secs(5))?;
    conn.execute_batch("PRAGMA cache_size = -131072")?;
    let mut stmt = conn.prepare(work.sql())?;
    while Instant::now() < deadline {
        let id = rng.key();
        let start = Instant::now();
        let result = match work {
            Work::PointSelect => stmt.query_row([id], |r| r.get::<_, String>(0)).map(drop),
            Work::RangeSum => stmt.query_row([id, id + 99], |r| r.get::<_, Option<i64>>(0)).map(drop),
            Work::Update => stmt.execute([id]).map(drop),
            Work::Insert => {
                let id = next_id.fetch_add(1, Ordering::Relaxed);
                stmt.execute(rusqlite::params![id, id, rng.text(120), rng.text(60)]).map(drop)
            }
        };
        record(start, result.map_err(|e| e.to_string()), &mut latencies, &mut errors, &mut first_error);
    }
    Ok((latencies, errors, first_error))
}

fn record(
    start: Instant,
    result: std::result::Result<(), String>,
    latencies: &mut Vec<u32>,
    errors: &mut usize,
    first_error: &mut Option<String>,
) {
    match result {
        Ok(()) => latencies.push(start.elapsed().as_micros().min(u32::MAX as u128) as u32),
        Err(e) => {
            *errors += 1;
            first_error.get_or_insert(e);
        }
    }
}

/// xorshift64*: deterministic per client, and no dependency for it.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn key(&mut self) -> i64 {
        (self.next() % ROWS as u64) as i64 + 1
    }

    fn text(&mut self, len: usize) -> String {
        (0..len).map(|_| (b'a' + (self.next() % 26) as u8) as char).collect()
    }
}
