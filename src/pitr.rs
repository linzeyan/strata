//! Point-in-time recovery (D39): milestones, named points of the whole cluster that its nodes can
//! each be recovered to from their archived WAL, and the segment files those points list.
//!
//! Every node archives its own WAL (archive_command, scripts/pitr). Recovered each to its own
//! time, the nodes would not agree: a multi-leaf commit could be on one leaf and not on another.
//! So a cluster is recovered only to a milestone: a restore point of the same name on meta and on
//! every leaf, all made under the commit fence (D25), which no multi-leaf commit is halfway
//! through while the fence is held. With STRATA_PITR_RETENTION_MS set, aggregators make one every
//! STRATA_MILESTONE_INTERVAL_MS, and GC keeps the files nothing lists for the retention: a point
//! within it may list files compaction or DROP TABLE has replaced since.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use chrono::Utc;
use futures::future::try_join_all;
use tokio_postgres::error::SqlState;
use tracing::{info, warn};

use crate::State;
use crate::cluster::NodePool;
use crate::rebalance::Statement;
use crate::server::Refusal;

/// Postgres keeps restore point names to 63 bytes.
const NAME_BYTES: usize = 63;

/// CREATE MILESTONE ['name'] [FOR db], as SingleStore spells it, if `sql` is one.
pub fn parse(sql: &str) -> Option<Result<Statement>> {
    let sql = sql.trim().trim_end_matches(';');
    let mut words = sql.split_whitespace();
    let (create, milestone) = (words.next()?, words.next()?);
    if !create.eq_ignore_ascii_case("CREATE") || !milestone.eq_ignore_ascii_case("MILESTONE") {
        return None;
    }
    let rest: Vec<&str> = words.collect();
    let syntax = || {
        anyhow::Error::new(Refusal::new(
            "42601",
            "CREATE MILESTONE is spelled CREATE MILESTONE ['name'] [FOR database]",
        ))
    };
    let (name, rest) = match rest.split_first() {
        Some((first, rest)) if first.starts_with('\'') || first.starts_with('"') => {
            let quote = &first[..1];
            match first[1..].strip_suffix(quote) {
                Some(name) if !name.is_empty() => (Some(name.to_owned()), rest),
                _ => return Some(Err(syntax())),
            }
        }
        _ => (None, &rest[..]),
    };
    match rest {
        [] => {}
        [r#for, _] if r#for.eq_ignore_ascii_case("FOR") => {}
        _ => return Some(Err(syntax())),
    }
    if let Some(name) = &name
        && let Err(e) = valid(name)
    {
        return Some(Err(e));
    }
    Some(Ok(Statement::Milestone(name)))
}

/// Names go into recovery_target_name and the scripts' command lines as they are.
fn valid(name: &str) -> Result<()> {
    ensure!(
        name.len() <= NAME_BYTES
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "_.:-".contains(c)),
        Refusal::new(
            "42602",
            format!("milestone name `{name}`: up to {NAME_BYTES} letters, digits and _ . : -")
        )
    );
    Ok(())
}

/// Makes milestone `name`, or one named after the time; returns its name. `switch`: each node
/// then starts a new WAL file, so that the one with the milestone is archived now rather than
/// once it fills up or archive_timeout passes.
pub async fn create(state: &State, name: Option<&str>, switch: bool) -> Result<String> {
    let auto = name.is_none();
    let name = match name {
        Some(name) => name.to_owned(),
        None => format!("auto_{}", Utc::now().format("%Y%m%dT%H%M%S%.3fZ")),
    };
    // A milestone is a restore point of every leaf, including those ADD LEAF added through
    // another aggregator.
    state.sync_leaves().await?;
    let nodes: Vec<&NodePool> = std::iter::once(&state.meta.pool)
        .chain(state.cluster.live_leaves().map(|l| &l.pool))
        .collect();
    archiving(&nodes).await?;
    let inserted = state
        .meta
        .pool
        .get()
        .await?
        .execute(
            "INSERT INTO strata_milestones (name, auto) VALUES ($1, $2)",
            &[&name, &auto],
        )
        .await;
    if let Err(e) = inserted {
        if e.code() == Some(&SqlState::UNIQUE_VIOLATION) {
            return Err(Refusal::new("42710", format!("milestone {name} exists")).into());
        }
        return Err(e.into());
    }
    if let Err(e) = restore_points(state, &nodes, &name, switch).await {
        // Points made on some nodes stay in their WAL; without the row, nothing offers them.
        if let Err(undo) = state
            .meta
            .pool
            .get()
            .await?
            .execute("DELETE FROM strata_milestones WHERE name = $1", &[&name])
            .await
        {
            warn!(
                milestone = name,
                error = format!("{undo:#}"),
                "the row of a failed milestone stays"
            );
        }
        return Err(e);
    }
    info!(milestone = name, "milestone created");
    Ok(name)
}

async fn restore_points(
    state: &State,
    nodes: &[&NodePool],
    name: &str,
    switch: bool,
) -> Result<()> {
    // Connections first: waiting for one while holding the fence would hold up every multi-leaf
    // commit.
    let clients = try_join_all(nodes[1..].iter().map(|n| n.get())).await?;
    let fence = state.coordinator.fence().read().await?;
    // Meta's in the fence's own session.
    let point = "SELECT pg_create_restore_point($1)::text";
    fence
        .client()
        .query_one(point, &[&name])
        .await
        .with_context(|| format!("{}: restore point {name}", nodes[0].name()))?;
    try_join_all(
        clients
            .iter()
            .zip(&nodes[1..])
            .map(|(client, node)| async move {
                client
                    .query_one(point, &[&name])
                    .await
                    .with_context(|| format!("{}: restore point {name}", node.name()))
            }),
    )
    .await?;
    fence
        .commit()
        .await
        .context("the fence on meta was lost while the restore points were made")?;
    if switch {
        let meta = state.meta.pool.get().await?;
        meta.query_one("SELECT pg_switch_wal()::text", &[]).await?;
        try_join_all(
            clients
                .iter()
                .map(|client| client.query_one("SELECT pg_switch_wal()::text", &[])),
        )
        .await?;
    }
    Ok(())
}

/// Refuses unless every node archives its WAL: a milestone a node cannot be recovered to is no
/// milestone.
async fn archiving(nodes: &[&NodePool]) -> Result<()> {
    let modes = try_join_all(nodes.iter().map(|node| async move {
        let mode: String = node
            .get()
            .await?
            .query_one("SHOW archive_mode", &[])
            .await?
            .get(0);
        anyhow::Ok(mode)
    }))
    .await?;
    for (node, mode) in nodes.iter().zip(modes) {
        ensure!(
            mode != "off",
            Refusal::new(
                "55000",
                format!(
                    "{}: archive_mode is off; a milestone needs every node to archive its WAL \
                     (D39)",
                    node.name()
                )
            )
        );
    }
    Ok(())
}

/// At startup with STRATA_PITR_RETENTION_MS set: a cluster that cannot be recovered should not
/// look as if it could.
pub async fn check(state: &State) -> Result<()> {
    let nodes: Vec<&NodePool> = std::iter::once(&state.meta.pool)
        .chain(state.cluster.live_leaves().map(|l| &l.pool))
        .collect();
    archiving(&nodes)
        .await
        .context("STRATA_PITR_RETENTION_MS is set")
}

/// Makes a milestone every `interval`, unless one was made within it, by any aggregator, and
/// forgets milestones older than `retention`, whose files GC no longer keeps.
pub async fn run(state: Arc<State>, interval: Duration, retention: Duration) {
    let mut tick = tokio::time::interval(interval);
    let mut failing = false;
    loop {
        tick.tick().await;
        match milestone_due(&state, interval, retention).await {
            Ok(false) => {}
            Ok(true) => match create(&state, None, false).await {
                Ok(_) if failing => {
                    failing = false;
                    info!("milestones are made again");
                }
                Ok(_) => {}
                // Once per streak: a node that is down would log it at every interval.
                Err(e) if !failing => {
                    failing = true;
                    warn!(error = format!("{e:#}"), "milestone failed");
                }
                Err(_) => {}
            },
            Err(e) => warn!(error = format!("{e:#}"), "milestone check failed"),
        }
    }
}

async fn milestone_due(state: &State, interval: Duration, retention: Duration) -> Result<bool> {
    let meta = state.meta.pool.get().await?;
    meta.execute(
        "DELETE FROM strata_milestones \
         WHERE created_at < now() - make_interval(secs => $1)",
        &[&retention.as_secs_f64()],
    )
    .await?;
    // Less a tenth, so that aggregators ticking alike do not skip every other interval.
    let recent: bool = meta
        .query_one(
            "SELECT EXISTS (SELECT FROM strata_milestones WHERE auto \
             AND created_at > now() - make_interval(secs => $1))",
            &[&(interval.as_secs_f64() * 0.9)],
        )
        .await?
        .get(0);
    Ok(!recent)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(sql: &str) -> Statement {
        parse(sql).expect("CREATE MILESTONE").expect("parses")
    }

    #[test]
    fn parses_singlestore_spellings() {
        assert_eq!(
            parsed("CREATE MILESTONE \"before_load\" FOR db;"),
            Statement::Milestone(Some("before_load".to_owned()))
        );
        assert_eq!(
            parsed("create milestone 'm-1.2:3'"),
            Statement::Milestone(Some("m-1.2:3".to_owned()))
        );
        assert_eq!(parsed("CREATE MILESTONE"), Statement::Milestone(None));
        assert!(parse("CREATE TABLE t (id int)").is_none());
    }

    // A name reaches the restore scripts' command lines and recovery_target_name unquoted.
    #[test]
    fn refuses_names_the_scripts_cannot_take() {
        let code = |sql: &str| {
            let e = parse(sql).expect("CREATE MILESTONE").unwrap_err();
            e.downcast_ref::<Refusal>().expect("a refusal").code
        };
        assert_eq!(code("CREATE MILESTONE 'a b'"), "42601");
        assert_eq!(code("CREATE MILESTONE 'x;rm'"), "42602");
        assert_eq!(
            code(&format!("CREATE MILESTONE '{}'", "m".repeat(64))),
            "42602"
        );
        assert_eq!(code("CREATE MILESTONE ''"), "42601");
        assert_eq!(code("CREATE MILESTONE 'm' FOR"), "42601");
        assert_eq!(code("CREATE MILESTONE 'm' TO db"), "42601");
    }
}
