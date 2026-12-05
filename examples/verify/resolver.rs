//! 6j: one aggregator at a time leads the resolver (D12): it holds RESOLVER_LOCK on meta and runs
//! the passes over every aggregator's transactions, so their queries on meta and the leaves do not
//! grow with the number of aggregators. Run by the aggs suite (scripts/verify-aggs.sh) with A and
//! B up; that B, the leader once A is gone, resolves a dead A's transactions is its
//! dead_owner_resolved check.

use anyhow::{Result, ensure};

use crate::common::Aggregator;

/// Exactly one of `aggregators`, all running, logs that it leads and has not let go since.
pub fn one_leads(aggregators: &[(&str, &Aggregator)]) -> Result<String> {
    let mut leading = Vec::new();
    for (name, aggregator) in aggregators {
        let log = aggregator.log()?;
        let took = log.matches("txn: resolving every aggregator's").count();
        let lost = log
            .matches("txn: no longer resolving every aggregator's")
            .count();
        if took > lost {
            leading.push(*name);
        }
    }
    ensure!(
        leading.len() == 1,
        "aggregators leading the resolver: {leading:?}"
    );
    Ok(format!("{} leads", leading[0]))
}
