//! strata compared with Postgres, SQLite and SingleStore (docs/testing.md T14).
//!
//!   compare slt <engine> <url> <out.jsonl> <root> <path>...   run sqllogictest files
//!   compare report <out dir> <engine>=<results.jsonl>...      compare the runs
//!   compare bench-report <results dir> <out dir>               TPC-H and OLTP tables
//!   compare tpch-load <engine> <url> <scale factor>
//!   compare tpch <engine> <url> <out.json> [query...]         time TPC-H, check SF1's answers
//!   compare oltp <engine> <url> <out.json>                    time the OLTP mix
//!
//! `<url>`: a libpq connection string (strata, postgres), a mysql:// URL (singlestore), a file
//! (sqlite). COMPARE_TIMEOUT_SECS bounds each statement (default 60, TPC-H 600).

mod engine;
mod oltp;
mod report;
mod slt;
mod tpch;

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail};

use engine::{Engine, Kind};

fn timeout(default: u64) -> Result<Duration> {
    let secs = match std::env::var("COMPARE_TIMEOUT_SECS") {
        Ok(s) => s.parse().context("COMPARE_TIMEOUT_SECS")?,
        Err(_) => default,
    };
    Ok(Duration::from_secs(secs))
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let arg = |i: usize| -> Result<&str> {
        args.get(i).map(String::as_str).with_context(|| format!("missing argument {i}"))
    };
    match arg(0)? {
        "slt" => {
            let mut engine = Engine::connect(Kind::parse(arg(1)?)?, arg(2)?).await?;
            let opts = slt::Options {
                timeout: timeout(60)?,
                root: PathBuf::from(arg(4)?),
            };
            let paths: Vec<PathBuf> = args[5..].iter().map(PathBuf::from).collect();
            slt::run(&mut engine, &paths, &opts, arg(3)?.as_ref()).await
        }
        "report" => {
            let inputs = args[2..]
                .iter()
                .map(|a| {
                    let (e, p) = a.split_once('=').context("<engine>=<results.jsonl>")?;
                    Ok((e.to_owned(), p.to_owned()))
                })
                .collect::<Result<Vec<_>>>()?;
            report::report(&inputs, arg(1)?.as_ref())
        }
        "bench-report" => report::bench(arg(1)?.as_ref(), arg(2)?.as_ref()),
        "tpch-load" => {
            let kind = Kind::parse(arg(1)?)?;
            let sf: f64 = arg(3)?.parse().context("scale factor")?;
            tpch::load(kind, arg(2)?, sf).await
        }
        "tpch" => {
            let kind = Kind::parse(arg(1)?)?;
            let only: Vec<usize> = args[4..].iter().map(|q| q.parse()).collect::<Result<_, _>>()?;
            tpch::run(kind, arg(2)?, arg(3)?.as_ref(), &only, timeout(600)?).await
        }
        "oltp" => oltp::run(Kind::parse(arg(1)?)?, arg(2)?, arg(3)?.as_ref()).await,
        other => bail!("unknown command {other}"),
    }
}
