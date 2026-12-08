//! Acceptance checks for each layer in docs/roadmap.md, and the test suites in docs/testing.md.
//! `scripts/verify-<layer>.sh` starts the cluster and the aggregator, then runs
//! `verify <layer>-checks <aggregator log>` and, after an aggregator restart,
//! `verify <layer>-restart`.
//!
//! Results read through the aggregator are compared with what the leaves and the bucket hold
//! directly, so a bug cannot hide behind a query that is wrong in the same way twice.

mod access;
mod aggregates;
mod aggs;
mod auth;
mod backup;
mod bindings;
mod bugs1;
mod chains;
mod client_encoding;
mod clients;
mod cluster_statements;
mod columns;
mod common;
mod composite;
mod concurrency;
mod connection;
mod copies;
mod database;
mod defaults;
mod domains;
mod enum_ops;
mod enums;
mod faults;
mod geo;
mod geo_followups;
mod ha;
mod inet;
mod inet_keys;
mod infoschema;
mod l1;
mod l2;
mod l3;
mod l4;
mod l5a;
mod l5b;
mod l5c;
mod l5d;
mod l5e;
mod notice;
mod owned;
mod pitr;
mod privileges;
mod ranges;
mod real_arrays;
mod rebalance;
mod reg_columns;
mod resolver;
mod roles;
mod scale;
mod segments;
mod set_types;
mod shard_hash;
mod short_circuit;
mod soak;
mod split_stats;
mod sql;
mod tsearch;
mod tsfuncs;
mod tsparity;
mod type_names;
mod types;
mod udt;
mod vector;
mod workers;
mod writes;

use anyhow::{Context, Result, bail};

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let log = || args.get(2).context("missing the aggregator log path");
    let arg = || args.get(2).context("missing the case name");
    match args.get(1).map(String::as_str) {
        Some("l1-checks") => l1::checks(log()?).await,
        Some("l1-restart") => l1::restart().await,
        Some("l1-prewarmed") => l1::prewarmed().await,
        Some("l2-checks") => l2::checks(log()?).await,
        Some("l2-restart") => l2::restart(log()?).await,
        Some("l2-reopen") => l2::reopen(log()?).await,
        Some("l3-checks") => l3::checks(log()?).await,
        Some("l3-restart") => l3::restart(log()?).await,
        Some("l4-checks") => l4::checks(log()?).await,
        Some("l4-restart") => l4::restart(log()?).await,
        Some("l5a-setup") => l5a::setup().await,
        Some("l5b-checks") => l5b::checks().await,
        Some("l5c-checks") => l5c::checks().await,
        Some("l5d-checks") => l5d::checks(log()?).await,
        Some("l5e-checks") => l5e::checks(log()?).await,
        Some("types-checks") => types::checks(log()?).await,
        Some("sql-checks") => {
            let bin = args.get(3).context("missing the aggregator binary")?;
            sql::checks(log()?, bin).await
        }
        Some("roles-checks") => {
            let mut report = common::Report::default();
            roles::checks(&mut report).await;
            report.finish()
        }
        Some("privileges-checks") => {
            let mut report = common::Report::default();
            privileges::checks(&mut report).await;
            access::checks(&mut report).await;
            owned::checks(&mut report).await;
            database::checks(&mut report).await;
            columns::checks(&mut report).await;
            defaults::checks(&mut report).await;
            infoschema::checks(&mut report).await;
            report.finish()
        }
        Some("vector-checks") => vector::checks().await,
        Some("auth-setup") => auth::setup().await,
        Some("auth-scram") => auth::scram(arg()?).await,
        Some("auth-cert") => auth::cert(arg()?).await,
        Some("auth-tls-required") => auth::tls_required(arg()?).await,
        Some("workers-checks") => {
            let out = args.get(3).context("missing the output directory")?;
            workers::checks(log()?, out).await
        }
        Some("workers-down") => workers::down(log()?).await,
        Some("workers-up") => workers::up(log()?).await,
        Some("workers-hung") => workers::hung(log()?).await,
        Some("workers-local") => workers::local(log()?).await,
        Some(
            suite @ ("faults-checks" | "aggs-checks" | "concurrency-checks" | "scale-checks"
            | "clients-checks" | "soak-checks" | "rebalance-checks" | "backup-checks"
            | "pitr-before" | "pitr-after" | "ha-checks"),
        ) => {
            let bin = args.get(2).context("missing the aggregator binary")?;
            let out = args.get(3).context("missing the output directory")?;
            match suite {
                "faults-checks" => faults::checks(bin, out).await,
                "aggs-checks" => aggs::checks(bin, out).await,
                "concurrency-checks" => concurrency::checks(bin, out).await,
                "scale-checks" => scale::checks(bin, out).await,
                "clients-checks" => clients::checks(bin, out).await,
                "rebalance-checks" => rebalance::checks(bin, out).await,
                "backup-checks" => backup::checks(bin, out).await,
                "pitr-before" => pitr::before(bin, out).await,
                "pitr-after" => pitr::after(bin, out).await,
                "ha-checks" => ha::checks(bin, out).await,
                _ => soak::checks(bin, out).await,
            }
        }
        Some("l5a-crash") => l5a::crash(arg()?).await,
        Some("l5a-recovered") => l5a::recovered(arg()?, args.get(3).context("missing log")?).await,
        _ => bail!("usage: verify <layer>-checks|<layer>-restart [aggregator log]"),
    }
}
