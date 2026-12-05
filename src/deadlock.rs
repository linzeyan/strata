//! Deadlocks across leaves. Postgres breaks a deadlock among the sessions of one instance, but a
//! cycle through two leaves (one transaction holds a row on leaf A and waits on leaf B, another
//! the other way round) is invisible to each of them, and both would wait forever: concurrent
//! UPDATEs of every row of a table run into one half the time (T6).
//!
//! Every write transaction on a leaf carries the tag of its distributed transaction as
//! application_name (txn.rs). Each aggregator reads the lock waits on every leaf once a second;
//! a cycle through more than one leaf that is still there in the next pass is a deadlock, and the
//! aggregator that owns the cycle's greatest tag cancels that transaction's waiting statements.
//! The client gets 40P01, as for a deadlock Postgres breaks (server.rs).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use tracing::{info, warn};

use crate::cluster::{Cluster, NodePool};

const PREFIX: &str = "strata ";
const INTERVAL: Duration = Duration::from_secs(1);

/// A distributed transaction: the aggregator that runs it and its number there. Ordered, so every
/// aggregator picks the same victim of a cycle.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
pub struct Tag {
    pub aggregator: i64,
    pub seq: u64,
}

impl Tag {
    pub fn name(&self) -> String {
        format!("{PREFIX}{}.{}", self.aggregator, self.seq)
    }

    fn parse(name: &str) -> Option<Self> {
        let (aggregator, seq) = name.strip_prefix(PREFIX)?.split_once('.')?;
        Some(Self {
            aggregator: aggregator.parse().ok()?,
            seq: seq.parse().ok()?,
        })
    }
}

/// Session `pid` on `leaf`, of transaction `waiter`, waits for a lock `blocker` holds or waits
/// for ahead of it.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct Wait {
    leaf: usize,
    pid: i32,
    waiter: Tag,
    blocker: Tag,
}

/// Breaks the deadlocks across leaves that involve a transaction of aggregator `id`.
pub async fn detect_forever(id: i64, cluster: Arc<Cluster>) {
    let mut tick = tokio::time::interval(INTERVAL);
    let mut previous = HashSet::new();
    loop {
        tick.tick().await;
        // Each pass, as ADD LEAF adds leaves (txn.rs resolve_forever); a leaf keeps its index.
        let leaves: Vec<NodePool> = cluster.live_leaves().map(|l| l.pool.clone()).collect();
        let waits = lock_waits(&leaves).await;
        // The leaves are read one after another, so one pass can stitch a cycle out of waits
        // that never existed at the same time; a deadlock is still there a second later.
        let lasting: Vec<&Wait> = waits.iter().filter(|w| previous.contains(*w)).collect();
        for victim in victims(&lasting) {
            if victim.aggregator == id {
                cancel(&leaves, &lasting, victim).await;
            }
        }
        previous = waits;
    }
}

async fn lock_waits(leaves: &[NodePool]) -> HashSet<Wait> {
    let mut waits = HashSet::new();
    for (leaf, pool) in leaves.iter().enumerate() {
        let read = async {
            Ok::<_, anyhow::Error>(
                pool.get()
                    .await?
                    .query(
                        "SELECT w.pid, w.application_name, b.application_name \
                         FROM pg_stat_activity w \
                         CROSS JOIN LATERAL unnest(pg_blocking_pids(w.pid)) AS blocking(pid) \
                         JOIN pg_stat_activity b ON b.pid = blocking.pid \
                         WHERE w.wait_event_type = 'Lock' \
                         AND starts_with(w.application_name, $1) \
                         AND starts_with(b.application_name, $1)",
                        &[&PREFIX],
                    )
                    .await?,
            )
        };
        match read.await {
            Ok(rows) => waits.extend(rows.iter().filter_map(|row| {
                Some(Wait {
                    leaf,
                    pid: row.get(0),
                    waiter: Tag::parse(row.get(1))?,
                    blocker: Tag::parse(row.get(2))?,
                })
            })),
            // A cycle through a leaf that cannot be read waits for the next pass.
            Err(e) => warn!(
                leaf,
                error = format!("{e:#}"),
                "deadlock detector skipped a leaf"
            ),
        }
    }
    waits
}

/// One transaction per cycle through more than one leaf: the greatest tag in it. A cycle on one
/// leaf is left to that leaf's Postgres, which breaks it with a clearer message.
fn victims(waits: &[&Wait]) -> Vec<Tag> {
    let mut edges: HashMap<Tag, Vec<(Tag, usize)>> = HashMap::new();
    for w in waits {
        edges.entry(w.waiter).or_default().push((w.blocker, w.leaf));
    }
    let mut removed = HashSet::new();
    let mut victims = Vec::new();
    while let Some(cycle) = find_cycle(&edges, &removed) {
        let victim = cycle
            .iter()
            .map(|&(tag, _)| tag)
            .max()
            .expect("a cycle has members");
        removed.insert(victim);
        let leaves: HashSet<usize> = cycle.iter().map(|&(_, leaf)| leaf).collect();
        if leaves.len() > 1 {
            victims.push(victim);
        }
    }
    victims
}

/// A cycle among the transactions not `removed`, as (transaction, leaf of its wait for the next).
fn find_cycle(
    edges: &HashMap<Tag, Vec<(Tag, usize)>>,
    removed: &HashSet<Tag>,
) -> Option<Vec<(Tag, usize)>> {
    // `on_path`: true while the depth-first search is inside the node, false once it is done.
    fn visit(
        node: Tag,
        edges: &HashMap<Tag, Vec<(Tag, usize)>>,
        removed: &HashSet<Tag>,
        on_path: &mut HashMap<Tag, bool>,
        path: &mut Vec<(Tag, usize)>,
    ) -> Option<Vec<(Tag, usize)>> {
        on_path.insert(node, true);
        for &(next, leaf) in edges.get(&node).into_iter().flatten() {
            if removed.contains(&next) {
                continue;
            }
            path.push((node, leaf));
            match on_path.get(&next) {
                Some(true) => {
                    let start = path.iter().position(|&(n, _)| n == next)?;
                    return Some(path[start..].to_vec());
                }
                Some(false) => {}
                None => {
                    if let Some(cycle) = visit(next, edges, removed, on_path, path) {
                        return Some(cycle);
                    }
                }
            }
            path.pop();
        }
        on_path.insert(node, false);
        None
    }

    let mut on_path = HashMap::new();
    for &node in edges.keys() {
        if !removed.contains(&node) && !on_path.contains_key(&node) {
            let cycle = visit(node, edges, removed, &mut on_path, &mut Vec::new());
            if cycle.is_some() {
                return cycle;
            }
        }
    }
    None
}

async fn cancel(leaves: &[NodePool], waits: &[&Wait], victim: Tag) {
    for wait in waits.iter().filter(|w| w.waiter == victim) {
        // Only while the session still waits for the victim: it may have moved on since.
        let cancelled = async {
            let n: i64 = leaves[wait.leaf]
                .get()
                .await?
                .query_one(
                    "SELECT count(pg_cancel_backend(pid)) FROM pg_stat_activity \
                     WHERE pid = $1 AND application_name = $2 AND wait_event_type = 'Lock'",
                    &[&wait.pid, &victim.name()],
                )
                .await?
                .get(0);
            Ok::<_, anyhow::Error>(n)
        };
        match cancelled.await {
            Ok(n) if n > 0 => info!(
                transaction = victim.name(),
                leaf = wait.leaf,
                "cancelled a statement to break a deadlock across leaves"
            ),
            Ok(_) => {}
            Err(e) => warn!(
                transaction = victim.name(),
                error = format!("{e:#}"),
                "could not cancel a deadlocked statement"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tag(seq: u64) -> Tag {
        Tag { aggregator: 1, seq }
    }

    fn wait(leaf: usize, waiter: u64, blocker: u64) -> Wait {
        Wait {
            leaf,
            pid: waiter as i32,
            waiter: tag(waiter),
            blocker: tag(blocker),
        }
    }

    // Two transactions waiting for each other on different leaves deadlock; the greatest tag is
    // the victim, so every aggregator agrees on it.
    #[test]
    fn a_cycle_across_leaves_has_one_victim() {
        let waits = [wait(0, 1, 2), wait(1, 2, 1)];
        assert_eq!(victims(&waits.iter().collect::<Vec<_>>()), vec![tag(2)]);
    }

    // A cycle on one leaf is that Postgres's to break; a chain of waits is no deadlock.
    #[test]
    fn local_cycles_and_chains_are_left_alone() {
        let local = [wait(0, 1, 2), wait(0, 2, 1)];
        assert!(victims(&local.iter().collect::<Vec<_>>()).is_empty());
        let chain = [wait(0, 1, 2), wait(1, 2, 3)];
        assert!(victims(&chain.iter().collect::<Vec<_>>()).is_empty());
    }

    // Each of two separate cycles loses one transaction; three transactions in a ring lose one.
    #[test]
    fn every_cycle_is_broken_once() {
        let two = [wait(0, 1, 2), wait(1, 2, 1), wait(0, 3, 4), wait(1, 4, 3)];
        let mut found = victims(&two.iter().collect::<Vec<_>>());
        found.sort();
        assert_eq!(found, vec![tag(2), tag(4)]);
        let ring = [wait(0, 1, 2), wait(1, 2, 3), wait(0, 3, 1)];
        assert_eq!(victims(&ring.iter().collect::<Vec<_>>()), vec![tag(3)]);
    }

    #[test]
    fn tags_round_trip() {
        let t = Tag {
            aggregator: 3,
            seq: 17,
        };
        assert_eq!(t.name(), "strata 3.17");
        assert_eq!(Tag::parse(&t.name()), Some(t));
        assert_eq!(Tag::parse("psql"), None);
    }
}
