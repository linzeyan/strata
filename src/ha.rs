//! Leaf high availability (design.md D54). A leaf with a standby is a pair of Postgres nodes in
//! synchronous streaming replication, recorded in meta's strata_leaf_hosts. Every aggregator
//! reconciles each pair once a second: it follows the primary meta names, fails over to the
//! standby when the primary is gone, stops the primary waiting for a standby that is gone
//! (degrade), and makes it wait again once the standby is back and has caught up (resync). Changes
//! to a pair are made under its advisory lock on meta, by whichever aggregator takes it.
//!
//! Synchronous replication is what makes a failover lose nothing: while the pair is in sync, the
//! primary acknowledges a commit only once the standby has flushed it, and once the standby is
//! promoted, it no longer streams from the old primary, whose commits then wait forever.
//!
//! Meta's own pair (D56, meta_ha.rs) is reconciled the same way; only where the pair is recorded,
//! and who may change it, differ (Arbiter).

use std::collections::HashMap;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use deadpool_postgres::{ClientWrapper, Object};
use tokio_postgres::{Client, GenericClient, NoTls};
use tracing::{info, warn};

use crate::State;
use crate::cluster::{Cluster, NodePool};
use crate::meta::Meta;

pub(crate) const TICK: Duration = Duration::from_secs(1);
/// How long a primary stays unreachable, to this aggregator and to its standby, before a failover.
const FAILOVER_AFTER: Duration = Duration::from_secs(3);
/// How long a primary in sync goes without a streaming standby before it stops waiting for one:
/// meanwhile its commits wait.
const DEGRADE_AFTER: Duration = Duration::from_secs(3);
/// How long a leaf's pools hand out connections after meta last named their target the leaf's
/// primary. A failover promotes the standby only this long after it recorded the switch: by then
/// every aggregator has either read the record or stopped using the old primary, which may still
/// answer reads if it is cut off rather than gone.
pub(crate) const LEASE: Duration = Duration::from_secs(4);
pub(crate) const PROBE_TIMEOUT: Duration = Duration::from_secs(1);
/// How long a resync waits for the standby to flush what the primary wrote before it waited.
const CATCH_UP: Duration = Duration::from_secs(10);
/// The second key of a leaf's HA lock on meta, the first being hashtext of its DSN; apart from
/// the keys of meta.rs.
const LOCK_KEY: i32 = -4;

const COLUMNS: &str = "leaf, a_peer, b, b_peer, primary_b, epoch, promoted, sync, \
                       extract(epoch FROM now() - changed)::float8";

/// A pair as its arbiter records it: a row of strata_leaf_hosts, or of the leaves' meta_hosts.
pub(crate) struct Hosts {
    /// For the log: "the leaf", or "meta".
    pub pair: &'static str,
    /// Node a's DSN, which names the pair.
    pub leaf: String,
    pub a_peer: String,
    pub b: String,
    pub b_peer: String,
    pub primary_b: bool,
    pub epoch: i64,
    pub promoted: bool,
    pub sync: bool,
    /// Since the record last changed (epoch, for strata_leaf_hosts).
    pub age: Duration,
}

impl Hosts {
    fn of(row: &tokio_postgres::Row) -> Self {
        Self {
            pair: "the leaf",
            leaf: row.get(0),
            a_peer: row.get(1),
            b: row.get(2),
            b_peer: row.get(3),
            primary_b: row.get(4),
            epoch: row.get(5),
            promoted: row.get(6),
            sync: row.get(7),
            age: Duration::from_secs_f64(row.get::<_, f64>(8).max(0.0)),
        }
    }

    /// The primary's DSN, and how the other leaves reach it.
    pub fn primary(&self) -> (&str, &str) {
        if self.primary_b {
            (&self.b, &self.b_peer)
        } else {
            (&self.leaf, &self.a_peer)
        }
    }

    pub fn standby(&self) -> &str {
        if self.primary_b { &self.leaf } else { &self.b }
    }
}

async fn load(client: &impl GenericClient) -> Result<Vec<Hosts>> {
    Ok(client
        .query(&format!("SELECT {COLUMNS} FROM strata_leaf_hosts"), &[])
        .await?
        .iter()
        .map(Hosts::of)
        .collect())
}

/// The leaves meta pairs with a standby.
pub async fn paired(meta: &Meta) -> Result<Vec<String>> {
    Ok(load(&**meta.pool.get().await?)
        .await?
        .into_iter()
        .map(|h| h.leaf)
        .collect())
}

/// Records `leaf`'s pair, `standby` as its node b, on first boot; checks it on later ones, when a
/// failover may have made b the primary.
pub async fn register(
    meta: &Meta,
    (leaf, peer): (&str, &str),
    (standby, standby_peer): (&str, &str),
) -> Result<()> {
    let client = meta.pool.get().await?;
    client
        .execute(
            "INSERT INTO strata_leaf_hosts (leaf, a_peer, b, b_peer) VALUES ($1, $2, $3, $4) \
             ON CONFLICT DO NOTHING",
            &[&leaf, &peer, &standby, &standby_peer],
        )
        .await?;
    let b: String = client
        .query_one("SELECT b FROM strata_leaf_hosts WHERE leaf = $1", &[&leaf])
        .await?
        .get(0);
    ensure!(
        b == standby,
        "meta pairs the leaf at {} with the standby at {}, STRATA_LEAF_STANDBYS with {}",
        address(leaf),
        address(&b),
        address(standby)
    );
    Ok(())
}

/// Points each paired leaf's pools at the primary meta names and renews their lease, which lapses
/// while a failover is under way. `read`: when the rows were read, or before.
fn follow(cluster: &Cluster, rows: &[Hosts], read: Instant) -> Result<()> {
    for row in rows {
        let Some(leaf) = cluster.all_leaves().find(|l| l.dsn == row.leaf) else {
            continue;
        };
        let Some(lease) = &leaf.lease else {
            continue;
        };
        if !row.promoted {
            lease.set(None);
            continue;
        }
        let (dsn, peer) = row.primary();
        if leaf.pool.dsn() != dsn {
            info!(
                leaf = address(&row.leaf),
                primary = address(dsn),
                epoch = row.epoch,
                "connecting to the leaf's new primary"
            );
        }
        leaf.follow(dsn, peer)?;
        lease.set(Some(read + LEASE));
    }
    Ok(())
}

/// At boot, before anything uses the leaves.
pub async fn start(cluster: &Cluster, meta: &Meta) -> Result<()> {
    let read = Instant::now();
    let rows = load(&**meta.pool.get().await?).await?;
    follow(cluster, &rows, read)
}

pub async fn run(state: std::sync::Arc<State>) {
    let mut reconciler = Reconciler::new(MetaArbiter {
        pool: state.meta.pool.clone(),
        session: None,
    });
    let mut tick = tokio::time::interval(TICK);
    loop {
        tick.tick().await;
        if let Err(e) = reconciler.pass(&state).await {
            warn!(error = format!("{e:#}"), "leaf HA pass failed");
        }
    }
}

/// What changes a pair's record.
pub(crate) enum Change {
    /// The standby becomes the primary, not promoted yet, and the pair out of sync.
    FailOver,
    Promoted,
    Sync(bool),
}

/// Where a pair is recorded, and who may change it: meta for a leaf's pair (D54), a majority of
/// the leaves for meta's own (D56).
pub(crate) trait Arbiter {
    /// Runs `action` on the pair as recorded now, when this aggregator gets to change it and the
    /// pair is still as `row` has it; nothing otherwise.
    async fn locked<F>(&mut self, row: &Hosts, action: F) -> Result<()>
    where
        F: AsyncFnOnce(&Self, &Hosts) -> Result<()>;

    /// Records `change` of `row`, as `locked` passed it to the action.
    async fn record(&self, row: &Hosts, change: Change) -> Result<()>;
}

/// Leaves' pairs, in meta's strata_leaf_hosts, each changed under its advisory lock there.
struct MetaArbiter {
    pool: NodePool,
    /// The meta session that holds a pair's HA lock while this aggregator changes the pair.
    session: Option<ClientWrapper>,
}

impl Arbiter for MetaArbiter {
    async fn locked<F>(&mut self, row: &Hosts, action: F) -> Result<()>
    where
        F: AsyncFnOnce(&Self, &Hosts) -> Result<()>,
    {
        if self.session.as_ref().is_none_or(|s| s.is_closed()) {
            self.session = Some(Object::take(self.pool.get().await?));
        }
        let session = self.session.as_ref().expect("taken above");
        let locked: bool = session
            .query_one(
                "SELECT pg_try_advisory_lock(hashtext($1), $2)",
                &[&row.leaf, &LOCK_KEY],
            )
            .await?
            .get(0);
        if !locked {
            return Ok(());
        }
        let result = async {
            let now = Hosts::of(
                &session
                    .query_one(
                        &format!("SELECT {COLUMNS} FROM strata_leaf_hosts WHERE leaf = $1"),
                        &[&row.leaf],
                    )
                    .await?,
            );
            if (now.epoch, now.promoted, now.sync) != (row.epoch, row.promoted, row.sync) {
                return Ok(());
            }
            action(self, &now).await
        }
        .await;
        session
            .execute(
                "SELECT pg_advisory_unlock(hashtext($1), $2)",
                &[&row.leaf, &LOCK_KEY],
            )
            .await?;
        result
    }

    async fn record(&self, row: &Hosts, change: Change) -> Result<()> {
        let session = self.session.as_ref().context("record outside `locked`")?;
        match change {
            Change::FailOver => {
                session
                    .execute(
                        "UPDATE strata_leaf_hosts SET primary_b = NOT primary_b, \
                         epoch = epoch + 1, promoted = false, sync = false, changed = now() \
                         WHERE leaf = $1",
                        &[&row.leaf],
                    )
                    .await?
            }
            Change::Promoted => {
                session
                    .execute(
                        "UPDATE strata_leaf_hosts SET promoted = true WHERE leaf = $1",
                        &[&row.leaf],
                    )
                    .await?
            }
            Change::Sync(sync) => {
                session
                    .execute(
                        "UPDATE strata_leaf_hosts SET sync = $2 WHERE leaf = $1",
                        &[&row.leaf, &sync],
                    )
                    .await?
            }
        };
        Ok(())
    }
}

/// Reconciles pairs that `arbiter` records.
pub(crate) struct Reconciler<A> {
    /// Per node DSN.
    probes: HashMap<String, Probe>,
    pub arbiter: A,
}

#[derive(Default)]
struct Probe {
    client: Option<Client>,
    down_since: Option<Instant>,
    /// Since when the node, a primary, has had no streaming standby.
    alone_since: Option<Instant>,
}

/// What a probe saw of a node.
struct Seen {
    in_recovery: bool,
    /// synchronous_standby_names.
    waits_for: String,
    /// Standbys streaming from it.
    streaming: i64,
}

impl Reconciler<MetaArbiter> {
    async fn pass(&mut self, state: &State) -> Result<()> {
        let read = Instant::now();
        let rows = load(&**state.meta.pool.get().await?).await?;
        follow(&state.cluster, &rows, read)?;
        for row in &rows {
            if state.cluster.all_leaves().all(|l| l.dsn != row.leaf) {
                continue;
            }
            if let Err(e) = self.reconcile(row).await {
                warn!(
                    leaf = address(&row.leaf),
                    error = format!("{e:#}"),
                    "leaf HA"
                );
            }
        }
        Ok(())
    }
}

impl<A: Arbiter> Reconciler<A> {
    pub fn new(arbiter: A) -> Self {
        Self {
            probes: HashMap::new(),
            arbiter,
        }
    }

    /// Follows up on the pair as recorded in `row`: promotes the standby a failover named, fails
    /// over from a primary that is gone, and keeps the primary waiting for its standby exactly
    /// while the record says the pair is in sync.
    pub async fn reconcile(&mut self, row: &Hosts) -> Result<()> {
        let (primary, _) = row.primary();
        let seen = self.probe(primary).await;
        let probe = &self.probes[primary];
        let since = |at: Option<Instant>| at.map_or(Duration::ZERO, |at| at.elapsed());
        let (down, alone) = (since(probe.down_since), since(probe.alone_since));
        let arbiter = &mut self.arbiter;
        if !row.promoted {
            if row.age >= LEASE && seen.is_some() {
                arbiter.locked(row, promote).await?;
            }
            return Ok(());
        }
        let Some(seen) = seen else {
            if row.sync && down >= FAILOVER_AFTER {
                arbiter.locked(row, fail_over).await?;
            }
            return Ok(());
        };
        if seen.in_recovery {
            warn!(
                pair = address(&row.leaf),
                node = address(primary),
                "the record names a standby {}'s primary",
                row.pair
            );
            return Ok(());
        }
        match (row.sync, seen.streaming > 0) {
            (true, false) if alone >= DEGRADE_AFTER => arbiter.locked(row, degrade).await,
            (true, _) if seen.waits_for != "*" => arbiter.locked(row, wait_for_standby).await,
            (false, true) => arbiter.locked(row, resync).await,
            (false, false) if !seen.waits_for.is_empty() => {
                arbiter.locked(row, wait_for_none).await
            }
            _ => Ok(()),
        }
    }

    /// What `dsn` answers within PROBE_TIMEOUT; none when it does not.
    async fn probe(&mut self, dsn: &str) -> Option<Seen> {
        let probe = self.probes.entry(dsn.to_owned()).or_default();
        let seen = tokio::time::timeout(PROBE_TIMEOUT, async {
            if probe.client.as_ref().is_none_or(Client::is_closed) {
                probe.client = Some(connect(dsn).await?);
            }
            let row = probe
                .client
                .as_ref()
                .expect("connected above")
                .query_one(
                    "SELECT pg_is_in_recovery(), current_setting('synchronous_standby_names'), \
                     (SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming')",
                    &[],
                )
                .await?;
            anyhow::Ok(Seen {
                in_recovery: row.get(0),
                waits_for: row.get(1),
                streaming: row.get(2),
            })
        })
        .await
        .unwrap_or_else(|_| Err(anyhow::anyhow!("no answer within {PROBE_TIMEOUT:?}")));
        match seen {
            Ok(seen) => {
                probe.down_since = None;
                probe.alone_since = match (seen.streaming, probe.alone_since) {
                    (0, None) => Some(Instant::now()),
                    (0, since) => since,
                    _ => None,
                };
                Some(seen)
            }
            Err(_) => {
                probe.client = None;
                probe.down_since.get_or_insert_with(Instant::now);
                probe.alone_since = None;
                None
            }
        }
    }
}

/// The primary is gone: once its standby has lost it too, meta names the standby the primary.
/// Nothing connects to it until it is promoted, a lease later (`promote`).
async fn fail_over<A: Arbiter>(arbiter: &A, row: &Hosts) -> Result<()> {
    let standby = row.standby();
    let lost: bool = connect(standby)
        .await?
        .query_one(
            "SELECT pg_is_in_recovery() AND NOT EXISTS \
             (SELECT FROM pg_stat_wal_receiver WHERE status = 'streaming')",
            &[],
        )
        .await?
        .get(0);
    if !lost {
        // Still streaming: the primary is alive, and this aggregator is cut off from it.
        return Ok(());
    }
    // Both nodes thawing from a freeze (a paused host or VM): the standby's receiver timed out
    // meanwhile and is reconnecting, so it looks lost, though the primary answers again.
    let primary = row.primary().0;
    let answers = async { anyhow::Ok(connect(primary).await?.simple_query("SELECT 1").await?) };
    if let Ok(Ok(_)) = tokio::time::timeout(PROBE_TIMEOUT, answers).await {
        return Ok(());
    }
    arbiter.record(row, Change::FailOver).await?;
    warn!(
        pair = address(&row.leaf),
        from = address(row.primary().0),
        to = address(standby),
        epoch = row.epoch + 1,
        "failing over {}",
        row.pair
    );
    Ok(())
}

/// A lease after a failover's record: the new primary is promoted, and aggregators connect to it.
/// It waits for a standby, as the one it was copied from did, until the next pass finds the pair
/// out of sync without a standby (`wait_for_none`).
async fn promote<A: Arbiter>(arbiter: &A, row: &Hosts) -> Result<()> {
    let (primary, _) = row.primary();
    let node = connect(primary).await?;
    let in_recovery: bool = node
        .query_one("SELECT pg_is_in_recovery()", &[])
        .await?
        .get(0);
    if in_recovery {
        let promoted: bool = node
            .query_one("SELECT pg_promote(true, 60)", &[])
            .await?
            .get(0);
        ensure!(promoted, "{} was not promoted within 60s", address(primary));
    }
    arbiter.record(row, Change::Promoted).await?;
    info!(
        pair = address(&row.leaf),
        primary = address(primary),
        "promoted {}'s standby",
        row.pair
    );
    Ok(())
}

/// The standby is gone: meta first records that a failover would lose commits, then the primary
/// stops waiting for it.
async fn degrade<A: Arbiter>(arbiter: &A, row: &Hosts) -> Result<()> {
    arbiter.record(row, Change::Sync(false)).await?;
    set_waits_for(&connect(row.primary().0).await?, "").await?;
    warn!(
        pair = address(&row.leaf),
        standby = address(row.standby()),
        "{}'s standby is gone: its primary no longer waits for it, and cannot fail over",
        row.pair
    );
    Ok(())
}

/// The standby streams again: the primary waits for it, and once it has flushed everything the
/// primary wrote before, meta records the pair in sync.
async fn resync<A: Arbiter>(arbiter: &A, row: &Hosts) -> Result<()> {
    let node = connect(row.primary().0).await?;
    set_waits_for(&node, "*").await?;
    let lsn: String = node
        .query_one("SELECT pg_current_wal_lsn()::text", &[])
        .await?
        .get(0);
    let started = Instant::now();
    loop {
        let caught_up: bool = node
            .query_one(
                "SELECT EXISTS (SELECT FROM pg_stat_replication WHERE sync_state = 'sync' \
                 AND flush_lsn >= $1::text::pg_lsn)",
                &[&lsn],
            )
            .await?
            .get(0);
        if caught_up {
            break;
        }
        if started.elapsed() > CATCH_UP {
            // The next pass tries again; meanwhile the primary waits for the standby.
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    arbiter.record(row, Change::Sync(true)).await?;
    info!(
        pair = address(&row.leaf),
        standby = address(row.standby()),
        "{}'s standby is in sync",
        row.pair
    );
    Ok(())
}

/// The pair is in sync, and its primary must wait for the standby.
async fn wait_for_standby<A: Arbiter>(_arbiter: &A, row: &Hosts) -> Result<()> {
    set_waits_for(&connect(row.primary().0).await?, "*").await
}

/// The pair is not in sync, and no standby streams: the primary must not wait for one.
async fn wait_for_none<A: Arbiter>(_arbiter: &A, row: &Hosts) -> Result<()> {
    set_waits_for(&connect(row.primary().0).await?, "").await
}

/// Apart: statements sent together run as one transaction, which ALTER SYSTEM refuses.
async fn set_waits_for(node: &Client, names: &str) -> Result<()> {
    node.batch_execute(&format!(
        "ALTER SYSTEM SET synchronous_standby_names = '{names}'"
    ))
    .await?;
    node.batch_execute("SELECT pg_reload_conf()").await?;
    Ok(())
}

/// A connection of its own to `dsn`, which gives up connecting after PROBE_TIMEOUT. The timeout
/// covers the startup handshake, not just the socket (`connect_timeout`): a frozen node's port
/// still accepts connections (docker's proxy does), and its startup reply never comes; one pass
/// stuck on it renews no other pair's lease.
pub(crate) async fn connect(dsn: &str) -> Result<Client> {
    let config: tokio_postgres::Config = dsn
        .parse()
        .with_context(|| format!("invalid DSN `{dsn}`"))?;
    let (client, connection) = tokio::time::timeout(PROBE_TIMEOUT, config.connect(NoTls))
        .await
        .map_err(|_| anyhow::anyhow!("no answer within {PROBE_TIMEOUT:?}"))
        .and_then(|c| Ok(c?))
        .with_context(|| address(dsn))?;
    tokio::spawn(connection);
    Ok(client)
}

/// host:port of `dsn`, which may hold a password.
pub(crate) fn address(dsn: &str) -> String {
    dsn.parse()
        .map(|config| crate::cluster::address(&config))
        .unwrap_or_default()
}
