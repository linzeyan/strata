//! Meta high availability (design.md D56). Meta is a pair of Postgres nodes in synchronous
//! streaming replication, as a leaf with a standby is (D54), and is reconciled the same way
//! (ha.rs). Its record cannot live in meta: each leaf of STRATA_LEAVES holds a copy in
//! strata.meta_hosts and is a witness. A record counts once a majority of the witnesses hold it,
//! written in the same term; each aggregator follows it once a second, and uses meta only within a
//! lease of the last time a majority named meta's primary.
//!
//! A change is a round of single-decree Paxos on the record. The writer takes the witnesses'
//! advisory lock on a majority, so that writers take turns, has that majority promise a term above
//! any they promised before, takes the copy written in the highest term among them as the record,
//! and writes the changed record in its term where that promise still holds. Any two majorities
//! share a witness: a writer that died halfway left its term promised where the next writer sees
//! it, so a copy it wrote on a minority, never counted, cannot outrank a record written since.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Result, bail, ensure};
use futures::future::join_all;
use tokio_postgres::Client;
use tokio_postgres::error::SqlState;
use tracing::{info, warn};

use crate::cluster::{Lease, NodePool};
use crate::ha::{self, Arbiter, Change, Hosts, LEASE, PROBE_TIMEOUT, Reconciler, TICK, address};

/// The witnesses' copy of meta's record: one row, keyed by meta's node a (STRATA_META). `promised`
/// is the highest term a writer was promised, `term` the one the copy was written in.
const TABLE: &str = "CREATE SCHEMA IF NOT EXISTS strata; \
    CREATE TABLE IF NOT EXISTS strata.meta_hosts (a text PRIMARY KEY, b text NOT NULL, \
    primary_b bool NOT NULL DEFAULT false, epoch bigint NOT NULL DEFAULT 0, \
    promoted bool NOT NULL DEFAULT true, sync bool NOT NULL DEFAULT false, \
    promised bigint NOT NULL DEFAULT 0, term bigint NOT NULL DEFAULT 0, \
    changed timestamptz NOT NULL DEFAULT now())";

const COLUMNS: &str = "pg_is_in_recovery(), a, b, primary_b, epoch, promoted, sync, promised, \
                       term, extract(epoch FROM now() - changed)::float8";

/// The witnesses' lock, apart from the leaf keys of cluster.rs and storage.rs.
const LOCK: &str = "SELECT pg_try_advisory_lock(0, -5)";
const UNLOCK: &str = "SELECT pg_advisory_unlock(0, -5)";

/// How long a booting aggregator waits for the witnesses to name a promoted primary.
const BOOT: Duration = Duration::from_secs(60);

/// A witness node's copy of the record.
#[derive(Clone)]
struct Copy {
    node: String,
    a: String,
    b: String,
    primary_b: bool,
    epoch: i64,
    promoted: bool,
    sync: bool,
    promised: i64,
    term: i64,
    age: Duration,
}

impl Copy {
    fn hosts(&self) -> Hosts {
        Hosts {
            pair: "meta",
            leaf: self.a.clone(),
            a_peer: self.a.clone(),
            b: self.b.clone(),
            b_peer: self.b.clone(),
            primary_b: self.primary_b,
            epoch: self.epoch,
            promoted: self.promoted,
            sync: self.sync,
            age: self.age,
        }
    }
}

/// The leaves of STRATA_LEAVES as witnesses of meta's record.
pub struct Witnesses {
    /// Meta's node a, which keys the record.
    a: String,
    /// Each witness's nodes: the leaf's DSN, then its standby's (D54).
    witnesses: Vec<Vec<String>>,
    sessions: HashMap<String, Client>,
    /// Each witness's node that is not in recovery, as last read.
    primaries: Vec<Option<String>>,
    /// During `locked`: the nodes holding this aggregator's lock, and the term they promised it.
    held: Vec<String>,
    term: i64,
}

impl Witnesses {
    /// `a` and `b` are meta's nodes; `witnesses`, each leaf's nodes.
    pub fn new(a: &str, witnesses: Vec<Vec<String>>) -> Self {
        Self {
            a: a.to_owned(),
            primaries: vec![None; witnesses.len()],
            witnesses,
            sessions: HashMap::new(),
            held: Vec::new(),
            term: 0,
        }
    }

    fn majority(&self) -> usize {
        self.witnesses.len() / 2 + 1
    }

    /// Each witness's copy, from its node that is not in recovery: the later one when neither is
    /// (a leaf's old primary, not rebuilt after a failover, is behind; it cannot commit what it is
    /// sent, as it waits for a standby it no longer has). A standby is never read: it may not have
    /// applied the last change yet. All nodes at once, each bounded by PROBE_TIMEOUT.
    async fn copies(&mut self) -> Vec<Option<Copy>> {
        let reads = self
            .witnesses
            .iter()
            .flatten()
            .map(|node| {
                let client = self.sessions.remove(node);
                let (node, a) = (node.clone(), self.a.clone());
                async move {
                    let read = tokio::time::timeout(PROBE_TIMEOUT, read(client, &node, &a)).await;
                    match read {
                        Ok(Ok((client, copy))) => (node, Some(client), copy),
                        _ => (node, None, None),
                    }
                }
            })
            .collect::<Vec<_>>();
        let mut copies: HashMap<String, Copy> = HashMap::new();
        for (node, client, copy) in join_all(reads).await {
            if let Some(client) = client {
                self.sessions.insert(node.clone(), client);
            }
            if let Some(copy) = copy {
                copies.insert(node, copy);
            }
        }
        let mut chosen = Vec::with_capacity(self.witnesses.len());
        for (i, nodes) in self.witnesses.iter().enumerate() {
            let copy = nodes
                .iter()
                .filter_map(|n| copies.get(n))
                .max_by_key(|c| (c.term, c.promised))
                .cloned();
            self.primaries[i] = copy.as_ref().map(|c| c.node.clone());
            chosen.push(copy);
        }
        chosen
    }

    /// The record a majority holds, written in one term; its age the least of theirs, as a
    /// change counts only once it is on a majority.
    fn agreed(&self, copies: &[Option<Copy>]) -> Option<Hosts> {
        let copies: Vec<&Copy> = copies.iter().flatten().collect();
        copies.iter().find_map(|c| {
            let same: Vec<&&Copy> = copies.iter().filter(|o| o.term == c.term).collect();
            (same.len() >= self.majority()).then(|| {
                let mut hosts = c.hosts();
                hosts.age = same.iter().map(|o| o.age).min().unwrap_or_default();
                hosts
            })
        })
    }

    /// `row` as a copy in this writer's term.
    fn copy_of(&self, row: &Hosts) -> Copy {
        Copy {
            node: String::new(),
            a: row.leaf.clone(),
            b: row.b.clone(),
            primary_b: row.primary_b,
            epoch: row.epoch,
            promoted: row.promoted,
            sync: row.sync,
            promised: self.term,
            term: self.term,
            age: Duration::ZERO,
        }
    }

    /// Writes `copy` as the record, in the term the held nodes promised; a majority must take it.
    async fn write(&self, copy: &Copy) -> Result<()> {
        let mut written = 0;
        for node in &self.held {
            let Some(client) = self.sessions.get(node) else {
                continue;
            };
            let write = tokio::time::timeout(
                PROBE_TIMEOUT,
                client.execute(
                    "UPDATE strata.meta_hosts SET b = $2, primary_b = $3, epoch = $4, \
                     promoted = $5, sync = $6, term = $7, changed = now() \
                     WHERE a = $1 AND promised = $7",
                    &[
                        &copy.a,
                        &copy.b,
                        &copy.primary_b,
                        &copy.epoch,
                        &copy.promoted,
                        &copy.sync,
                        &self.term,
                    ],
                ),
            )
            .await;
            if let Ok(Ok(1)) = write {
                written += 1;
            }
        }
        ensure!(
            written >= self.majority(),
            "meta's record was written on {written} of {} witnesses, fewer than a majority",
            self.witnesses.len()
        );
        Ok(())
    }

    /// The nodes of `held` that promise `term`, above any they promised before.
    async fn promise(&self, term: i64) -> usize {
        let mut promised = 0;
        for node in &self.held {
            let Some(client) = self.sessions.get(node) else {
                continue;
            };
            let promise = tokio::time::timeout(
                PROBE_TIMEOUT,
                client.execute(
                    "UPDATE strata.meta_hosts SET promised = $2 WHERE a = $1 AND promised < $2",
                    &[&self.a, &term],
                ),
            )
            .await;
            if let Ok(Ok(1)) = promise {
                promised += 1;
            }
        }
        promised
    }

    /// Takes the lock on each witness's primary; the nodes that gave it.
    async fn lock(&mut self) -> Vec<String> {
        let mut held = Vec::new();
        for node in self.primaries.iter().flatten() {
            let Some(client) = self.sessions.get(node) else {
                continue;
            };
            let lock = tokio::time::timeout(PROBE_TIMEOUT, client.query_one(LOCK, &[])).await;
            if let Ok(Ok(row)) = lock
                && row.get::<_, bool>(0)
            {
                held.push(node.clone());
            }
        }
        held
    }

    async fn unlock(&mut self) {
        for node in std::mem::take(&mut self.held) {
            if let Some(client) = self.sessions.get(&node) {
                let unlock = tokio::time::timeout(PROBE_TIMEOUT, client.execute(UNLOCK, &[])).await;
                if !matches!(unlock, Ok(Ok(_))) {
                    // The lock ends with the session.
                    self.sessions.remove(&node);
                }
            }
        }
    }

    /// The copy written in the highest term among the held nodes: the record, or a change a
    /// writer before made on fewer than a majority, which a writer after it may complete.
    async fn latest(&mut self) -> Result<(Copy, i64)> {
        let copies = self.copies().await;
        let held: Vec<&Copy> = copies
            .iter()
            .flatten()
            .filter(|c| self.held.contains(&c.node))
            .collect();
        let latest = held
            .iter()
            .max_by_key(|c| c.term)
            .map(|c| (*c).clone())
            .ok_or_else(|| anyhow::anyhow!("no held witness answered"))?;
        let promised = held
            .iter()
            .map(|c| c.promised.max(c.term))
            .max()
            .unwrap_or(0);
        Ok((latest, promised))
    }
}

/// What `node` holds of the record keyed by `a`: none when it is in recovery or holds none.
async fn read(client: Option<Client>, node: &str, a: &str) -> Result<(Client, Option<Copy>)> {
    let client = match client {
        Some(client) if !client.is_closed() => client,
        _ => ha::connect(node).await?,
    };
    let row = match client
        .query_opt(
            &format!("SELECT {COLUMNS} FROM strata.meta_hosts WHERE a = $1"),
            &[&a],
        )
        .await
    {
        Ok(row) => row,
        Err(e) if e.code() == Some(&SqlState::UNDEFINED_TABLE) => None,
        Err(e) => return Err(e.into()),
    };
    let copy = row.filter(|r| !r.get::<_, bool>(0)).map(|r| Copy {
        node: node.to_owned(),
        a: r.get(1),
        b: r.get(2),
        primary_b: r.get(3),
        epoch: r.get(4),
        promoted: r.get(5),
        sync: r.get(6),
        promised: r.get(7),
        term: r.get(8),
        age: Duration::from_secs_f64(r.get::<_, f64>(9).max(0.0)),
    });
    Ok((client, copy))
}

impl Arbiter for Witnesses {
    async fn locked<F>(&mut self, row: &Hosts, action: F) -> Result<()>
    where
        F: AsyncFnOnce(&Self, &Hosts) -> Result<()>,
    {
        self.held = self.lock().await;
        let result = async {
            if self.held.len() < self.majority() {
                return Ok(());
            }
            let (latest, promised) = self.latest().await?;
            self.term = promised + 1;
            let promised = self.promise(self.term).await;
            if promised < self.majority() {
                return Ok(());
            }
            let now = latest.hosts();
            if (now.epoch, now.promoted, now.sync) != (row.epoch, row.promoted, row.sync) {
                return Ok(());
            }
            action(self, &now).await
        }
        .await;
        self.unlock().await;
        result
    }

    async fn record(&self, row: &Hosts, change: Change) -> Result<()> {
        let mut copy = self.copy_of(row);
        match change {
            Change::FailOver => {
                copy.primary_b = !copy.primary_b;
                copy.epoch += 1;
                copy.promoted = false;
                copy.sync = false;
            }
            Change::Promoted => copy.promoted = true,
            Change::Sync(sync) => copy.sync = sync,
        }
        self.write(&copy).await
    }
}

/// Whether a witness records meta's pair: an aggregator without STRATA_META_STANDBY must not run
/// beside ones with it.
pub async fn recorded(witnesses: &[Vec<String>]) -> Result<bool> {
    for node in witnesses.iter().flatten() {
        let Ok(client) = ha::connect(node).await else {
            continue;
        };
        match client
            .query_one("SELECT count(*) FROM strata.meta_hosts", &[])
            .await
        {
            Ok(row) if row.get::<_, i64>(0) > 0 => return Ok(true),
            Ok(_) => {}
            Err(e) if e.code() == Some(&SqlState::UNDEFINED_TABLE) => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(false)
}

/// At boot: records meta's pair on the witnesses the first time, checks it later, and waits for
/// them to name a promoted primary, reconciling meanwhile (a failover may be under way). Returns
/// the reconciler `run` goes on with, the record, and when it was read.
pub async fn start(
    a: &str,
    b: &str,
    witnesses: Vec<Vec<String>>,
) -> Result<(Reconciler<Witnesses>, Hosts, Instant)> {
    let mut registered = 0;
    for nodes in &witnesses {
        let mut done = false;
        for node in nodes {
            let Ok(client) = ha::connect(node).await else {
                continue;
            };
            let in_recovery: bool = client
                .query_one("SELECT pg_is_in_recovery()", &[])
                .await?
                .get(0);
            if in_recovery {
                continue;
            }
            client.batch_execute(TABLE).await?;
            client
                .execute(
                    "INSERT INTO strata.meta_hosts (a, b) VALUES ($1, $2) ON CONFLICT DO NOTHING",
                    &[&a, &b],
                )
                .await?;
            for row in client
                .query("SELECT a, b FROM strata.meta_hosts", &[])
                .await?
            {
                let (ra, rb): (String, String) = (row.get(0), row.get(1));
                ensure!(
                    ra == a && rb == b,
                    "the leaf at {} records meta at {} with the standby at {}; STRATA_META and \
                     STRATA_META_STANDBY name {} and {}",
                    address(node),
                    address(&ra),
                    address(&rb),
                    address(a),
                    address(b)
                );
            }
            done = true;
        }
        registered += usize::from(done);
    }
    let mut reconciler = Reconciler::new(Witnesses::new(a, witnesses));
    ensure!(
        registered >= reconciler.arbiter.majority(),
        "only {registered} of {} leaves answered as witnesses of meta's pair: a majority must",
        reconciler.arbiter.witnesses.len()
    );
    let started = Instant::now();
    loop {
        let read = Instant::now();
        if let Some(row) = pass(&mut reconciler).await
            && row.promoted
        {
            return Ok((reconciler, row, read));
        }
        if started.elapsed() > BOOT {
            bail!(
                "the leaves have not named a promoted primary of meta within {}s",
                BOOT.as_secs()
            );
        }
        tokio::time::sleep(TICK).await;
    }
}

/// Follows meta's record once a second: points `pool` at the primary it names and renews `lease`,
/// which lapses while a failover is under way or no majority agrees.
pub async fn run(mut reconciler: Reconciler<Witnesses>, pool: NodePool, lease: Arc<Lease>) {
    let mut tick = tokio::time::interval(TICK);
    loop {
        tick.tick().await;
        let read = Instant::now();
        let Some(row) = pass(&mut reconciler).await else {
            continue;
        };
        if !row.promoted {
            lease.set(None);
            continue;
        }
        let primary = row.primary().0;
        if pool.dsn() != primary {
            info!(
                primary = address(primary),
                epoch = row.epoch,
                "connecting to meta's new primary"
            );
            if let Err(e) = pool.retarget(primary) {
                warn!(error = format!("{e:#}"), "meta HA");
                continue;
            }
        }
        lease.set(Some(read + LEASE));
    }
}

/// One pass: reads the witnesses and reconciles meta's pair as a majority records it; when none
/// agrees, completes the latest change (a writer died halfway). The record, when a majority
/// agrees.
async fn pass(reconciler: &mut Reconciler<Witnesses>) -> Option<Hosts> {
    let copies = reconciler.arbiter.copies().await;
    let Some(row) = reconciler.arbiter.agreed(&copies) else {
        if let Some(latest) = copies.iter().flatten().max_by_key(|c| c.term) {
            let rewrite = async |w: &Witnesses, row: &Hosts| w.write(&w.copy_of(row)).await;
            if let Err(e) = reconciler.arbiter.locked(&latest.hosts(), rewrite).await {
                warn!(error = format!("{e:#}"), "meta HA");
            }
        }
        return None;
    };
    if let Err(e) = reconciler.reconcile(&row).await {
        warn!(error = format!("{e:#}"), "meta HA");
    }
    Some(row)
}
