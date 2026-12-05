//! TPC-H: dbgen's rows (tpchgen) loaded into each engine as it is meant to hold them, then the 22
//! queries with the specification's validation parameters, timed and checked against SF1's
//! official answers (tpchgen's q_and_a), so a fast wrong answer does not count.
//!
//! Layouts: strata and SingleStore hold the six large tables in columnstore, sharded on their key,
//! lineitem and orders sorted on their date, nation and region as reference tables. Postgres and
//! SQLite hold row tables with the primary keys and an index on each foreign key, the usual setup
//! for a row store.

use std::fmt::Write as _;
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use futures::SinkExt;
use serde::Serialize;
use tpchgen::generators::{
    CustomerGenerator, LineItemGenerator, NationGenerator, OrderGenerator, PartGenerator,
    PartSuppGenerator, RegionGenerator, SupplierGenerator,
};

use crate::engine::{self, Engine, Kind, Outcome, Ran};

/// Parallel load streams per table, the same for every server engine.
const STREAMS: i32 = 4;

struct Table {
    name: &'static str,
    columns: &'static str,
    key: &'static str,
    /// strata's and SingleStore's shard key; None for the reference tables.
    shard: Option<&'static str>,
    sort: Option<&'static str>,
    /// Row stores' indexes on the foreign keys.
    indexes: &'static [&'static str],
}

const TABLES: &[Table] = &[
    Table {
        name: "region",
        columns: "r_regionkey int not null, r_name varchar(25) not null, r_comment varchar(152) not null",
        key: "r_regionkey",
        shard: None,
        sort: None,
        indexes: &[],
    },
    Table {
        name: "nation",
        columns: "n_nationkey int not null, n_name varchar(25) not null, n_regionkey int not null, \
                  n_comment varchar(152) not null",
        key: "n_nationkey",
        shard: None,
        sort: None,
        indexes: &["n_regionkey"],
    },
    Table {
        name: "part",
        columns: "p_partkey int not null, p_name varchar(55) not null, p_mfgr varchar(25) not null, \
                  p_brand varchar(10) not null, p_type varchar(25) not null, p_size int not null, \
                  p_container varchar(10) not null, p_retailprice decimal(15,2) not null, \
                  p_comment varchar(23) not null",
        key: "p_partkey",
        shard: Some("p_partkey"),
        sort: None,
        indexes: &[],
    },
    Table {
        name: "supplier",
        columns: "s_suppkey int not null, s_name varchar(25) not null, s_address varchar(40) not null, \
                  s_nationkey int not null, s_phone varchar(15) not null, \
                  s_acctbal decimal(15,2) not null, s_comment varchar(101) not null",
        key: "s_suppkey",
        shard: Some("s_suppkey"),
        sort: None,
        indexes: &["s_nationkey"],
    },
    Table {
        name: "partsupp",
        columns: "ps_partkey int not null, ps_suppkey int not null, ps_availqty int not null, \
                  ps_supplycost decimal(15,2) not null, ps_comment varchar(199) not null",
        key: "ps_partkey, ps_suppkey",
        shard: Some("ps_partkey"),
        sort: None,
        indexes: &["ps_suppkey"],
    },
    Table {
        name: "customer",
        columns: "c_custkey int not null, c_name varchar(25) not null, c_address varchar(40) not null, \
                  c_nationkey int not null, c_phone varchar(15) not null, \
                  c_acctbal decimal(15,2) not null, c_mktsegment varchar(10) not null, \
                  c_comment varchar(117) not null",
        key: "c_custkey",
        shard: Some("c_custkey"),
        sort: None,
        indexes: &["c_nationkey"],
    },
    Table {
        name: "orders",
        columns: "o_orderkey int not null, o_custkey int not null, o_orderstatus varchar(1) not null, \
                  o_totalprice decimal(15,2) not null, o_orderdate date not null, \
                  o_orderpriority varchar(15) not null, o_clerk varchar(15) not null, \
                  o_shippriority int not null, o_comment varchar(79) not null",
        key: "o_orderkey",
        shard: Some("o_orderkey"),
        sort: Some("o_orderdate"),
        indexes: &["o_custkey"],
    },
    Table {
        name: "lineitem",
        columns: "l_orderkey int not null, l_partkey int not null, l_suppkey int not null, \
                  l_linenumber int not null, l_quantity decimal(15,2) not null, \
                  l_extendedprice decimal(15,2) not null, l_discount decimal(15,2) not null, \
                  l_tax decimal(15,2) not null, l_returnflag varchar(1) not null, \
                  l_linestatus varchar(1) not null, l_shipdate date not null, \
                  l_commitdate date not null, l_receiptdate date not null, \
                  l_shipinstruct varchar(25) not null, l_shipmode varchar(10) not null, \
                  l_comment varchar(44) not null",
        key: "l_orderkey, l_linenumber",
        shard: Some("l_orderkey"),
        sort: Some("l_shipdate"),
        indexes: &["l_partkey, l_suppkey"],
    },
];

fn create(kind: Kind, t: &Table) -> String {
    let (name, columns, key) = (t.name, t.columns, t.key);
    match (kind, t.shard) {
        (Kind::Strata, None) => {
            format!("CREATE REFERENCE TABLE {name} ({columns}, PRIMARY KEY ({key}))")
        }
        (Kind::Strata, Some(shard)) => {
            let sort = t.sort.map(|s| format!(", sort_key = '{s}'")).unwrap_or_default();
            format!(
                "CREATE TABLE {name} ({columns}, PRIMARY KEY ({key})) \
                 WITH (storage = 'columnstore', shard_key = '{shard}'{sort})"
            )
        }
        (Kind::SingleStore, None) => {
            format!("CREATE REFERENCE TABLE {name} ({columns}, PRIMARY KEY ({key}))")
        }
        (Kind::SingleStore, Some(shard)) => {
            let sort = t.sort.unwrap_or("");
            format!(
                "CREATE TABLE {name} ({columns}, PRIMARY KEY ({key}), SHARD KEY ({shard}), \
                 SORT KEY ({sort}))"
            )
        }
        (Kind::Postgres | Kind::Sqlite, _) => {
            format!("CREATE TABLE {name} ({columns}, PRIMARY KEY ({key}))")
        }
    }
}

/// One stream's rows of a table, as dbgen's .tbl lines without the trailing '|'.
fn rows(table: &str, sf: f64, part: i32, parts: i32) -> Box<dyn Iterator<Item = String> + Send> {
    fn tbl(s: String) -> String {
        s.strip_suffix('|').map(str::to_owned).unwrap_or(s)
    }
    match table {
        "region" => Box::new(RegionGenerator::new(sf, part, parts).iter().map(|r| tbl(r.to_string()))),
        "nation" => Box::new(NationGenerator::new(sf, part, parts).iter().map(|r| tbl(r.to_string()))),
        "part" => Box::new(PartGenerator::new(sf, part, parts).iter().map(|r| tbl(r.to_string()))),
        "supplier" => {
            Box::new(SupplierGenerator::new(sf, part, parts).iter().map(|r| tbl(r.to_string())))
        }
        "partsupp" => {
            Box::new(PartSuppGenerator::new(sf, part, parts).iter().map(|r| tbl(r.to_string())))
        }
        "customer" => {
            Box::new(CustomerGenerator::new(sf, part, parts).iter().map(|r| tbl(r.to_string())))
        }
        "orders" => Box::new(OrderGenerator::new(sf, part, parts).iter().map(|r| tbl(r.to_string()))),
        "lineitem" => {
            Box::new(LineItemGenerator::new(sf, part, parts).iter().map(|r| tbl(r.to_string())))
        }
        other => unreachable!("table {other}"),
    }
}

#[derive(Serialize)]
struct LoadReport {
    engine: &'static str,
    sf: f64,
    /// Seconds per table, its streams in parallel; tables one after another.
    tables: Vec<(String, f64)>,
    /// Indexes, statistics, and for strata and SingleStore waiting until rows are in segments.
    finish_secs: f64,
    total_secs: f64,
}

pub async fn load(kind: Kind, url: &str, sf: f64) -> Result<()> {
    let started = Instant::now();
    let mut engine = Engine::connect(kind, url).await?;
    if kind == Kind::Sqlite {
        // WAL, as an application with concurrent readers runs it.
        engine.must("PRAGMA journal_mode = WAL").await?;
    }
    for t in TABLES.iter().rev() {
        engine.run(&format!("DROP TABLE IF EXISTS {}", t.name), Duration::from_secs(600)).await?;
    }
    let mut report = LoadReport {
        engine: kind.name(),
        sf,
        tables: Vec::new(),
        finish_secs: 0.0,
        total_secs: 0.0,
    };
    for t in TABLES {
        engine.must(&create(kind, t)).await?;
        let start = Instant::now();
        let streams = if kind == Kind::Sqlite || t.shard.is_none() { 1 } else { STREAMS };
        let mut tasks = Vec::new();
        for part in 1..=streams {
            let url = url.to_owned();
            let name = t.name;
            tasks.push(tokio::spawn(async move {
                load_stream(kind, &url, name, sf, part, streams).await
            }));
        }
        for task in tasks {
            task.await??;
        }
        let secs = start.elapsed().as_secs_f64();
        eprintln!("{} loaded {} in {secs:.1}s", kind.name(), t.name);
        report.tables.push((t.name.to_owned(), secs));
    }
    let finish = Instant::now();
    match kind {
        Kind::Postgres | Kind::Sqlite => {
            for t in TABLES {
                for (i, columns) in t.indexes.iter().enumerate() {
                    engine
                        .must(&format!("CREATE INDEX {}_fk{i} ON {} ({columns})", t.name, t.name))
                        .await?;
                }
            }
            engine
                .must(if kind == Kind::Postgres { "VACUUM ANALYZE" } else { "ANALYZE" })
                .await?;
        }
        Kind::SingleStore => {
            for t in TABLES {
                engine.must(&format!("OPTIMIZE TABLE {} FLUSH", t.name)).await?;
                engine.must(&format!("ANALYZE TABLE {}", t.name)).await?;
            }
        }
        Kind::Strata => wait_for_flush().await?,
    }
    report.finish_secs = finish.elapsed().as_secs_f64();
    report.total_secs = started.elapsed().as_secs_f64();
    eprintln!(
        "{} load done: finish {:.1}s, total {:.1}s",
        kind.name(),
        report.finish_secs,
        report.total_secs
    );
    println!("{}", serde_json::to_string(&report)?);
    Ok(())
}

async fn load_stream(kind: Kind, url: &str, table: &str, sf: f64, part: i32, parts: i32) -> Result<()> {
    let mut engine = Engine::connect(kind, url).await?;
    let rows = rows(table, sf, part, parts);
    match kind {
        Kind::Strata | Kind::Postgres => {
            let client = engine.postgres().unwrap();
            let sink = client
                .copy_in::<_, Bytes>(&format!("COPY {table} FROM STDIN WITH (DELIMITER '|')"))
                .await
                .with_context(|| format!("COPY {table}"))?;
            futures::pin_mut!(sink);
            let mut buf = String::with_capacity(1 << 20);
            for row in rows {
                buf.push_str(&row);
                buf.push('\n');
                if buf.len() >= 1 << 20 {
                    sink.send(Bytes::from(std::mem::take(&mut buf))).await?;
                }
            }
            if !buf.is_empty() {
                sink.send(Bytes::from(buf)).await?;
            }
            sink.finish().await.with_context(|| format!("COPY {table}"))?;
        }
        Kind::SingleStore => {
            use mysql_async::prelude::Queryable;
            let conn = engine.mysql().unwrap();
            let mut sql = String::new();
            let mut n = 0;
            for row in rows {
                if n == 0 {
                    write!(sql, "INSERT INTO {table} VALUES ")?;
                } else {
                    sql.push(',');
                }
                sql.push('(');
                for (i, v) in row.split('|').enumerate() {
                    if i > 0 {
                        sql.push(',');
                    }
                    // Quoted: MySQL converts a string to the column's number or date type.
                    write!(sql, "'{}'", v.replace('\\', "\\\\").replace('\'', "''"))?;
                }
                sql.push(')');
                n += 1;
                if n == 2000 {
                    conn.query_drop(std::mem::take(&mut sql)).await?;
                    n = 0;
                }
            }
            if n > 0 {
                conn.query_drop(sql).await?;
            }
        }
        Kind::Sqlite => {
            let conn = engine.sqlite().unwrap();
            let tx = conn.unchecked_transaction()?;
            {
                let mut insert: Option<rusqlite::Statement> = None;
                for row in rows {
                    let values: Vec<&str> = row.split('|').collect();
                    if insert.is_none() {
                        let marks = vec!["?"; values.len()].join(",");
                        insert = Some(tx.prepare(&format!("INSERT INTO {table} VALUES ({marks})"))?);
                    }
                    insert
                        .as_mut()
                        .unwrap()
                        .execute(rusqlite::params_from_iter(values.iter()))?;
                }
            }
            tx.commit()?;
        }
    }
    Ok(())
}

/// strata flushes a partition's rows to a segment once it holds STRATA_FLUSH_ROWS (src/flush.rs);
/// fewer stay in the leaf's heap, as SingleStore keeps a small rowstore segment. Waits until no
/// heap on any leaf (STRATA_LEAVES, as scripts/lib.sh exports it) has changed for 5 seconds.
async fn wait_for_flush() -> Result<()> {
    let leaves = std::env::var("STRATA_LEAVES").context("STRATA_LEAVES is not set")?;
    let mut clients = Vec::new();
    for leaf in leaves.split(',') {
        let (client, conn) = tokio_postgres::connect(leaf, tokio_postgres::NoTls).await?;
        tokio::spawn(conn);
        clients.push(client);
    }
    let mut last = Vec::new();
    let mut stable_since = Instant::now();
    loop {
        // Each heap's live rows: a flush deletes the rows it wrote, so the count, not the size,
        // shows it.
        let mut live = Vec::new();
        for client in &clients {
            for r in client
                .query(
                    "SELECT relname::text, schemaname::text, n_live_tup FROM pg_stat_user_tables \
                     WHERE schemaname ~ '^p[0-9]+$'",
                    &[],
                )
                .await?
            {
                live.push((r.get::<_, String>(0), r.get::<_, String>(1), r.get::<_, i64>(2)));
            }
        }
        live.sort();
        if live != last {
            last = live;
            stable_since = Instant::now();
        } else if stable_since.elapsed() > Duration::from_secs(5) {
            let left: i64 = last.iter().map(|(_, _, n)| n).sum();
            eprintln!("strata: flush idle, {left} rows left in leaf heaps");
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[derive(Serialize)]
struct QueryReport {
    query: usize,
    /// pass, wrong, error or timeout.
    status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    detail: Option<String>,
    /// The timed runs after the first, which also checked the answer.
    runs_ms: Vec<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    median_ms: Option<f64>,
}

#[derive(Serialize)]
struct RunReport {
    engine: &'static str,
    queries: Vec<QueryReport>,
}

pub async fn run(kind: Kind, url: &str, out: &Path, only: &[usize], timeout: Duration) -> Result<()> {
    let mut engine = Engine::connect(kind, url).await?;
    if kind == Kind::Sqlite {
        // The page cache Postgres' default shared_buffers gets (128 MB); SQLite's is 2 MB.
        engine.must("PRAGMA cache_size = -131072").await?;
    }
    let mut report = RunReport {
        engine: kind.name(),
        queries: Vec::new(),
    };
    for q in 1..=22 {
        if !only.is_empty() && !only.contains(&q) {
            continue;
        }
        let sql = query(kind, q);
        let mut r = QueryReport {
            query: q,
            status: String::new(),
            detail: None,
            runs_ms: Vec::new(),
            median_ms: None,
        };
        let start = Instant::now();
        match engine.run(&sql, timeout).await? {
            Ran::Timeout => r.status = "timeout".into(),
            Ran::Failed(f) => {
                r.status = "error".into();
                r.detail = Some(format!("{} ({})", f.message, f.code));
            }
            Ran::Ok(Outcome::Done) => bail!("Q{q} returned no rows"),
            Ran::Ok(Outcome::Rows(rows)) => {
                let first = engine::ms(start);
                match check(q, &rows) {
                    Ok(()) => r.status = "pass".into(),
                    Err(e) => {
                        r.status = "wrong".into();
                        r.detail = Some(format!("{e:#}"));
                    }
                }
                // A query that took most of the timeout once is not run three more times.
                let runs = if first > timeout.as_secs_f64() * 1000.0 / 4.0 { 0 } else { 3 };
                for _ in 0..runs {
                    let start = Instant::now();
                    match engine.run(&sql, timeout).await? {
                        Ran::Ok(_) => r.runs_ms.push(engine::ms(start)),
                        _ => break,
                    }
                }
                if r.runs_ms.is_empty() {
                    r.runs_ms.push(first);
                }
                let mut sorted = r.runs_ms.clone();
                sorted.sort_by(f64::total_cmp);
                r.median_ms = Some(sorted[sorted.len() / 2]);
            }
        }
        eprintln!(
            "{} Q{q}: {} {} {}",
            kind.name(),
            r.status,
            r.median_ms.map(|m| format!("{m:.0} ms")).unwrap_or_default(),
            r.detail.as_deref().unwrap_or("")
        );
        report.queries.push(r);
    }
    std::fs::write(out, serde_json::to_string_pretty(&report)?)?;
    Ok(())
}

/// Checks the rows against SF1's answer: the same number of rows, and each value the same,
/// numbers within the answer's rounding (two decimals) plus what summing doubles loses. Rows tied
/// on the ORDER BY keys may come in any order, so a second pass compares them sorted.
fn check(q: usize, rows: &[Vec<Option<String>>]) -> Result<()> {
    let answer = tpchgen::q_and_a::answers_sf1::answer(q as i32).context("no answer")?;
    let expected: Vec<Vec<String>> = answer
        .lines()
        .filter(|l| !l.trim().is_empty())
        .skip(1)
        .map(|l| l.split('|').map(|v| v.trim().to_owned()).collect())
        .collect();
    if rows.len() != expected.len() {
        bail!("{} rows, the answer has {}", rows.len(), expected.len());
    }
    let got: Vec<Vec<String>> = rows
        .iter()
        .map(|r| {
            r.iter()
                .enumerate()
                .map(|(j, v)| {
                    let v = v.clone().unwrap_or_default().trim().to_owned();
                    match (q, j) {
                        // The packaged answer cuts ps_partkey, right-aligned in six characters,
                        // to its first four: 129760 is "1297", 34452 " 344".
                        (11, 0) => format!("{v:>6}")[..4].trim().to_owned(),
                        // The packaged answer is 348406.02; an exact numeric avg, as Postgres'
                        // is, gives 348406.05.
                        (17, 0) if same(&v, "348406.05") => "348406.02".to_owned(),
                        _ => v,
                    }
                })
                .collect()
        })
        .collect();
    let mismatch = |got: &[Vec<String>], expected: &[Vec<String>]| {
        for (i, (g, e)) in got.iter().zip(expected).enumerate() {
            if g.len() != e.len() {
                return Some(format!("row {i}: {} columns, the answer has {}", g.len(), e.len()));
            }
            for (j, (a, b)) in g.iter().zip(e).enumerate() {
                if !same(a, b) {
                    return Some(format!("row {i} column {j}: {a}, the answer has {b}"));
                }
            }
        }
        None
    };
    let Some(first) = mismatch(&got, &expected) else { return Ok(()) };
    let (mut g, mut e) = (got.clone(), expected.clone());
    g.sort();
    e.sort();
    // Sorting as text puts 9.5 after 10.0, but the same values sort the same way on both sides,
    // and `same` tolerates the rounding only, which does not move a value past another.
    if mismatch(&g, &e).is_none() {
        return Ok(());
    }
    bail!("{first}")
}

fn same(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    match (a.parse::<f64>(), b.parse::<f64>()) {
        (Ok(x), Ok(y)) => (x - y).abs() <= 0.011 + 1e-11 * y.abs(),
        _ => false,
    }
}

/// Query `q` with the validation parameters (TPC-H 2.4.x.4), date arithmetic done ahead, Q15's
/// view as a CTE. SQLite has no date type: its dates are text, compared as text.
fn query(kind: Kind, q: usize) -> String {
    let sql = QUERIES[q - 1];
    if kind != Kind::Sqlite {
        return sql.to_owned();
    }
    sql.replace("date '", "'")
        .replace("extract(year from l_shipdate)", "cast(strftime('%Y', l_shipdate) as integer)")
        .replace("extract(year from o_orderdate)", "cast(strftime('%Y', o_orderdate) as integer)")
}

const QUERIES: [&str; 22] = [
    // Q1
    "select l_returnflag, l_linestatus, sum(l_quantity) as sum_qty,
        sum(l_extendedprice) as sum_base_price,
        sum(l_extendedprice * (1 - l_discount)) as sum_disc_price,
        sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) as sum_charge,
        avg(l_quantity) as avg_qty, avg(l_extendedprice) as avg_price,
        avg(l_discount) as avg_disc, count(*) as count_order
     from lineitem
     where l_shipdate <= date '1998-09-02'
     group by l_returnflag, l_linestatus
     order by l_returnflag, l_linestatus",
    // Q2
    "select s_acctbal, s_name, n_name, p_partkey, p_mfgr, s_address, s_phone, s_comment
     from part, supplier, partsupp, nation, region
     where p_partkey = ps_partkey and s_suppkey = ps_suppkey and p_size = 15
       and p_type like '%BRASS' and s_nationkey = n_nationkey and n_regionkey = r_regionkey
       and r_name = 'EUROPE'
       and ps_supplycost = (
         select min(ps_supplycost) from partsupp, supplier, nation, region
         where p_partkey = ps_partkey and s_suppkey = ps_suppkey
           and s_nationkey = n_nationkey and n_regionkey = r_regionkey and r_name = 'EUROPE')
     order by s_acctbal desc, n_name, s_name, p_partkey
     limit 100",
    // Q3
    "select l_orderkey, sum(l_extendedprice * (1 - l_discount)) as revenue, o_orderdate,
        o_shippriority
     from customer, orders, lineitem
     where c_mktsegment = 'BUILDING' and c_custkey = o_custkey and l_orderkey = o_orderkey
       and o_orderdate < date '1995-03-15' and l_shipdate > date '1995-03-15'
     group by l_orderkey, o_orderdate, o_shippriority
     order by revenue desc, o_orderdate
     limit 10",
    // Q4
    "select o_orderpriority, count(*) as order_count
     from orders
     where o_orderdate >= date '1993-07-01' and o_orderdate < date '1993-10-01'
       and exists (select * from lineitem
                   where l_orderkey = o_orderkey and l_commitdate < l_receiptdate)
     group by o_orderpriority
     order by o_orderpriority",
    // Q5
    "select n_name, sum(l_extendedprice * (1 - l_discount)) as revenue
     from customer, orders, lineitem, supplier, nation, region
     where c_custkey = o_custkey and l_orderkey = o_orderkey and l_suppkey = s_suppkey
       and c_nationkey = s_nationkey and s_nationkey = n_nationkey
       and n_regionkey = r_regionkey and r_name = 'ASIA'
       and o_orderdate >= date '1994-01-01' and o_orderdate < date '1995-01-01'
     group by n_name
     order by revenue desc",
    // Q6
    "select sum(l_extendedprice * l_discount) as revenue
     from lineitem
     where l_shipdate >= date '1994-01-01' and l_shipdate < date '1995-01-01'
       and l_discount between 0.05 and 0.07 and l_quantity < 24",
    // Q7
    "select supp_nation, cust_nation, l_year, sum(volume) as revenue
     from (
       select n1.n_name as supp_nation, n2.n_name as cust_nation,
         extract(year from l_shipdate) as l_year,
         l_extendedprice * (1 - l_discount) as volume
       from supplier, lineitem, orders, customer, nation n1, nation n2
       where s_suppkey = l_suppkey and o_orderkey = l_orderkey and c_custkey = o_custkey
         and s_nationkey = n1.n_nationkey and c_nationkey = n2.n_nationkey
         and ((n1.n_name = 'FRANCE' and n2.n_name = 'GERMANY')
           or (n1.n_name = 'GERMANY' and n2.n_name = 'FRANCE'))
         and l_shipdate between date '1995-01-01' and date '1996-12-31'
     ) as shipping
     group by supp_nation, cust_nation, l_year
     order by supp_nation, cust_nation, l_year",
    // Q8
    "select o_year,
        sum(case when nation = 'BRAZIL' then volume else 0 end) / sum(volume) as mkt_share
     from (
       select extract(year from o_orderdate) as o_year,
         l_extendedprice * (1 - l_discount) as volume, n2.n_name as nation
       from part, supplier, lineitem, orders, customer, nation n1, nation n2, region
       where p_partkey = l_partkey and s_suppkey = l_suppkey and l_orderkey = o_orderkey
         and o_custkey = c_custkey and c_nationkey = n1.n_nationkey
         and n1.n_regionkey = r_regionkey and r_name = 'AMERICA'
         and s_nationkey = n2.n_nationkey
         and o_orderdate between date '1995-01-01' and date '1996-12-31'
         and p_type = 'ECONOMY ANODIZED STEEL'
     ) as all_nations
     group by o_year
     order by o_year",
    // Q9
    "select nation, o_year, sum(amount) as sum_profit
     from (
       select n_name as nation, extract(year from o_orderdate) as o_year,
         l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity as amount
       from part, supplier, lineitem, partsupp, orders, nation
       where s_suppkey = l_suppkey and ps_suppkey = l_suppkey and ps_partkey = l_partkey
         and p_partkey = l_partkey and o_orderkey = l_orderkey and s_nationkey = n_nationkey
         and p_name like '%green%'
     ) as profit
     group by nation, o_year
     order by nation, o_year desc",
    // Q10
    "select c_custkey, c_name, sum(l_extendedprice * (1 - l_discount)) as revenue, c_acctbal,
        n_name, c_address, c_phone, c_comment
     from customer, orders, lineitem, nation
     where c_custkey = o_custkey and l_orderkey = o_orderkey
       and o_orderdate >= date '1993-10-01' and o_orderdate < date '1994-01-01'
       and l_returnflag = 'R' and c_nationkey = n_nationkey
     group by c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment
     order by revenue desc
     limit 20",
    // Q11
    "select ps_partkey, sum(ps_supplycost * ps_availqty) as value
     from partsupp, supplier, nation
     where ps_suppkey = s_suppkey and s_nationkey = n_nationkey and n_name = 'GERMANY'
     group by ps_partkey
     having sum(ps_supplycost * ps_availqty) > (
       select sum(ps_supplycost * ps_availqty) * 0.0001
       from partsupp, supplier, nation
       where ps_suppkey = s_suppkey and s_nationkey = n_nationkey and n_name = 'GERMANY')
     order by value desc",
    // Q12
    "select l_shipmode,
        sum(case when o_orderpriority = '1-URGENT' or o_orderpriority = '2-HIGH'
            then 1 else 0 end) as high_line_count,
        sum(case when o_orderpriority <> '1-URGENT' and o_orderpriority <> '2-HIGH'
            then 1 else 0 end) as low_line_count
     from orders, lineitem
     where o_orderkey = l_orderkey and l_shipmode in ('MAIL', 'SHIP')
       and l_commitdate < l_receiptdate and l_shipdate < l_commitdate
       and l_receiptdate >= date '1994-01-01' and l_receiptdate < date '1995-01-01'
     group by l_shipmode
     order by l_shipmode",
    // Q13
    "select c_count, count(*) as custdist
     from (
       select c_custkey, count(o_orderkey) as c_count
       from customer left outer join orders
         on c_custkey = o_custkey and o_comment not like '%special%requests%'
       group by c_custkey
     ) as c_orders
     group by c_count
     order by custdist desc, c_count desc",
    // Q14
    "select 100.00 * sum(case when p_type like 'PROMO%'
            then l_extendedprice * (1 - l_discount) else 0 end)
        / sum(l_extendedprice * (1 - l_discount)) as promo_revenue
     from lineitem, part
     where l_partkey = p_partkey
       and l_shipdate >= date '1995-09-01' and l_shipdate < date '1995-10-01'",
    // Q15
    "with revenue0 as (
       select l_suppkey as supplier_no, sum(l_extendedprice * (1 - l_discount)) as total_revenue
       from lineitem
       where l_shipdate >= date '1996-01-01' and l_shipdate < date '1996-04-01'
       group by l_suppkey)
     select s_suppkey, s_name, s_address, s_phone, total_revenue
     from supplier, revenue0
     where s_suppkey = supplier_no
       and total_revenue = (select max(total_revenue) from revenue0)
     order by s_suppkey",
    // Q16
    "select p_brand, p_type, p_size, count(distinct ps_suppkey) as supplier_cnt
     from partsupp, part
     where p_partkey = ps_partkey and p_brand <> 'Brand#45'
       and p_type not like 'MEDIUM POLISHED%' and p_size in (49, 14, 23, 45, 19, 3, 36, 9)
       and ps_suppkey not in (
         select s_suppkey from supplier where s_comment like '%Customer%Complaints%')
     group by p_brand, p_type, p_size
     order by supplier_cnt desc, p_brand, p_type, p_size",
    // Q17
    "select sum(l_extendedprice) / 7.0 as avg_yearly
     from lineitem, part
     where p_partkey = l_partkey and p_brand = 'Brand#23' and p_container = 'MED BOX'
       and l_quantity < (
         select 0.2 * avg(l_quantity) from lineitem where l_partkey = p_partkey)",
    // Q18
    "select c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, sum(l_quantity)
     from customer, orders, lineitem
     where o_orderkey in (
         select l_orderkey from lineitem group by l_orderkey having sum(l_quantity) > 300)
       and c_custkey = o_custkey and o_orderkey = l_orderkey
     group by c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice
     order by o_totalprice desc, o_orderdate
     limit 100",
    // Q19
    "select sum(l_extendedprice * (1 - l_discount)) as revenue
     from lineitem, part
     where (p_partkey = l_partkey and p_brand = 'Brand#12'
         and p_container in ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
         and l_quantity >= 1 and l_quantity <= 11 and p_size between 1 and 5
         and l_shipmode in ('AIR', 'AIR REG') and l_shipinstruct = 'DELIVER IN PERSON')
       or (p_partkey = l_partkey and p_brand = 'Brand#23'
         and p_container in ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
         and l_quantity >= 10 and l_quantity <= 20 and p_size between 1 and 10
         and l_shipmode in ('AIR', 'AIR REG') and l_shipinstruct = 'DELIVER IN PERSON')
       or (p_partkey = l_partkey and p_brand = 'Brand#34'
         and p_container in ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
         and l_quantity >= 20 and l_quantity <= 30 and p_size between 1 and 15
         and l_shipmode in ('AIR', 'AIR REG') and l_shipinstruct = 'DELIVER IN PERSON')",
    // Q20
    "select s_name, s_address
     from supplier, nation
     where s_suppkey in (
         select ps_suppkey from partsupp
         where ps_partkey in (select p_partkey from part where p_name like 'forest%')
           and ps_availqty > (
             select 0.5 * sum(l_quantity) from lineitem
             where l_partkey = ps_partkey and l_suppkey = ps_suppkey
               and l_shipdate >= date '1994-01-01' and l_shipdate < date '1995-01-01'))
       and s_nationkey = n_nationkey and n_name = 'CANADA'
     order by s_name",
    // Q21
    "select s_name, count(*) as numwait
     from supplier, lineitem l1, orders, nation
     where s_suppkey = l1.l_suppkey and o_orderkey = l1.l_orderkey and o_orderstatus = 'F'
       and l1.l_receiptdate > l1.l_commitdate
       and exists (select * from lineitem l2
                   where l2.l_orderkey = l1.l_orderkey and l2.l_suppkey <> l1.l_suppkey)
       and not exists (select * from lineitem l3
                       where l3.l_orderkey = l1.l_orderkey and l3.l_suppkey <> l1.l_suppkey
                         and l3.l_receiptdate > l3.l_commitdate)
       and s_nationkey = n_nationkey and n_name = 'SAUDI ARABIA'
     group by s_name
     order by numwait desc, s_name
     limit 100",
    // Q22
    "select cntrycode, count(*) as numcust, sum(c_acctbal) as totacctbal
     from (
       select substr(c_phone, 1, 2) as cntrycode, c_acctbal
       from customer
       where substr(c_phone, 1, 2) in ('13', '31', '23', '29', '30', '18', '17')
         and c_acctbal > (
           select avg(c_acctbal) from customer
           where c_acctbal > 0.00
             and substr(c_phone, 1, 2) in ('13', '31', '23', '29', '30', '18', '17'))
         and not exists (select * from orders where o_custkey = c_custkey)
     ) as custsale
     group by cntrycode
     order by cntrycode",
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_are_tbl_lines_without_the_trailing_bar() {
        let first = rows("lineitem", 1.0, 1, 1).next().unwrap();
        assert!(first.starts_with("1|155190|7706|1|17|21168.23|"), "{first}");
        assert!(!first.ends_with('|'));
    }

    #[test]
    fn checks_against_the_answer() {
        let q6 = vec![vec![Some("123141078.2283".to_owned())]];
        check(6, &q6).unwrap();
        let wrong = vec![vec![Some("123141078.30".to_owned())]];
        assert!(check(6, &wrong).is_err());
    }

    #[test]
    fn sqlite_dialect() {
        let q7 = query(Kind::Sqlite, 7);
        assert!(!q7.contains("date '") && !q7.contains("extract("), "{q7}");
    }
}
