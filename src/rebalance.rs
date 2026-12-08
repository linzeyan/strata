//! REBALANCE PARTITIONS (D26): moves partitions between leaves until each hosts as many as any
//! other, give or take one, as SingleStore's statement of the name does. A move copies the
//! partition to the leaf it goes to by Postgres logical replication while its writers go on, stops
//! them only for the switch, and switches in one two-phase commit: the leaf it leaves marks it
//! moved away, the leaf it goes to marks it hosted, and meta's map points there. Statements routed
//! with the old map find it moved (Guard) and are retried with the new one.
//!
//! REMOVE LEAF moves every partition off a leaf the same way, and marks it removed in meta so that
//! later rebalances leave it empty; ADD LEAF takes the mark off again.
//!
//! SPLIT PARTITIONS (D37) doubles the partitions, splitting one at a time on its own leaf as
//! PartitionMap routes: like a move, it stops only the writers of the partition it splits, and
//! commits on the leaf and in meta together.
//!
//! BACKUP DATABASE and RESTORE DATABASE (backup.rs) take the lock a rebalance holds, and parse
//! here with the rest, as does CREATE MILESTONE (pitr.rs), which does not take it.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Utc};
use datafusion::arrow::array::BooleanArray;
use datafusion::arrow::compute::filter_record_batch;
use deadpool_postgres::Object;
use tokio_postgres::Client;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;
use tracing::{info, warn};

use crate::cluster::{
    Leaf, NodePool, PartitionMap, ShardValue, ensure_leaf_schema, qualified, quote_ident,
    schema_name, writers,
};
use crate::meta::{AddedLeaf, REBALANCE_LOCK, SWITCH_LOCK};
use crate::server::Refusal;
use crate::stats::{Bounds, BoundsBuilder};
use crate::storage::{Segment, decode, is_deleted, list_segments, mark_deleted, to_file};
use crate::table::{key_tables, shard_value_at};
use crate::txn::{Tx, failpoint, pausepoint};
use crate::types::{Column, PgType, TableDef};
use crate::{State, backup, pitr};

/// A move's publication, subscription and replication slot are named this and the partition;
/// cleanup finds them by the LIKE pattern.
const MOVE: &str = "strata_move_";
const MOVE_PATTERN: &str = "strata\\_move\\_%";
/// How long one attempt to stop the partition's writers waits for those already running. They
/// queue behind the attempt meanwhile, so it is short; a flush uploading a segment can take that.
const STOP_TIMEOUT: &str = "3s";
const STOP_ATTEMPTS: u32 = 10;
/// How long writers may stay stopped while the copy applies what they committed last.
const CATCH_UP: Duration = Duration::from_secs(30);
/// How long dropping the copy a partition left behind waits for transactions that may read it.
const OLD_READERS: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_millis(100);

/// The statements of this module, which sqlparser does not parse.
#[derive(Debug, PartialEq)]
pub enum Statement {
    Rebalance,
    /// REBALANCE PARTITIONS n [, ...] TO 'host':port: moves the partitions numbered to the leaf
    /// at host:port, those not there already.
    RebalanceTo {
        partitions: Vec<usize>,
        address: String,
    },
    /// REMOVE LEAF 'host':port
    RemoveLeaf(String),
    /// DROP LEAF 'host':port: forgets a leaf REMOVE LEAF emptied, which no aggregator then
    /// connects to.
    DropLeaf(String),
    /// ADD LEAF [user[:'password']@]'host':port [PEER 'host':port] [WORKER 'host':port]
    /// [STANDBY 'host':port [STANDBY PEER 'host':port]]: adds a leaf the cluster does not have
    /// (D53), or takes back REMOVE LEAF or DROP LEAF. PEER is where the other leaves reach it,
    /// WORKER its worker (STRATA_LEAF_PEERS, STRATA_WORKERS), STANDBY its standby and STANDBY PEER
    /// where the other leaves reach that (STRATA_LEAF_STANDBYS, STRATA_LEAF_STANDBY_PEERS); all as
    /// host:port. The account, SingleStore's spelling, is the leaf's and its standby's.
    AddLeaf(NewLeaf),
    Split,
    Backup(backup::Target),
    Restore(backup::Target),
    /// CREATE MILESTONE, with its name if it has one (pitr.rs).
    Milestone(Option<String>),
}

#[derive(Debug, Default, PartialEq)]
pub struct NewLeaf {
    pub address: String,
    pub account: Option<Account>,
    pub peer: Option<String>,
    pub worker: Option<String>,
    pub standby: Option<String>,
    pub standby_peer: Option<String>,
}

/// The user, and password, ADD LEAF connects to a new leaf as, in place of the first leaf's.
#[derive(Debug, PartialEq)]
pub struct Account {
    pub user: String,
    pub password: Option<String>,
}

impl Statement {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Rebalance | Self::RebalanceTo { .. } => "REBALANCE PARTITIONS",
            Self::RemoveLeaf(_) => "REMOVE LEAF",
            Self::DropLeaf(_) => "DROP LEAF",
            Self::AddLeaf { .. } => "ADD LEAF",
            Self::Split => "SPLIT PARTITIONS",
            Self::Backup(_) => "BACKUP DATABASE",
            Self::Restore(_) => "RESTORE DATABASE",
            Self::Milestone(_) => "CREATE MILESTONE",
        }
    }
}

/// The statement `sql` is, if it is one of this module's; an error when it names a leaf in a way
/// that cannot be read.
pub fn parse(sql: &str) -> Option<Result<Statement>> {
    if let Some(statement) = backup::parse(sql).or_else(|| pitr::parse(sql)) {
        return Some(statement);
    }
    let mut words = sql.trim().trim_end_matches(';').split_whitespace();
    let first = words.next()?.to_ascii_uppercase();
    let second = words.next()?.to_ascii_uppercase();
    let rest: Vec<&str> = words.collect();
    let leaf = |statement: fn(String) -> Statement| {
        let address = leaf_address(&rest.concat()).ok_or_else(|| {
            anyhow::Error::new(Refusal::new(
                "42601",
                format!("{first} {second} names the leaf as 'host':port or 'host:port'"),
            ))
        });
        Some(address.map(statement))
    };
    match (first.as_str(), second.as_str()) {
        ("REBALANCE", "PARTITIONS") if rest.is_empty() => Some(Ok(Statement::Rebalance)),
        ("REBALANCE", "PARTITIONS") if rest.iter().any(|w| w.eq_ignore_ascii_case("TO")) => {
            Some(rebalance_to(&rest))
        }
        ("SPLIT", "PARTITIONS") if rest.is_empty() => Some(Ok(Statement::Split)),
        ("REMOVE", "LEAF") => leaf(Statement::RemoveLeaf),
        ("DROP", "LEAF") => leaf(Statement::DropLeaf),
        ("ADD", "LEAF") => Some(add_leaf(&rest)),
        _ => None,
    }
}

/// REBALANCE PARTITIONS's words after REBALANCE PARTITIONS when it names where they go: partition
/// numbers, TO, a leaf.
fn rebalance_to(words: &[&str]) -> Result<Statement> {
    let syntax = || {
        Refusal::new(
            "42601",
            "REBALANCE PARTITIONS moves chosen partitions as REBALANCE PARTITIONS n [, ...] TO \
             'host':port",
        )
    };
    let to = words
        .iter()
        .position(|w| w.eq_ignore_ascii_case("TO"))
        .ok_or_else(syntax)?;
    let mut partitions = Vec::new();
    for n in words[..to].concat().split(',') {
        let n: usize = n.parse().map_err(|_| syntax())?;
        if !partitions.contains(&n) {
            partitions.push(n);
        }
    }
    let address = leaf_address(&words[to + 1..].concat()).ok_or_else(syntax)?;
    Ok(Statement::RebalanceTo {
        partitions,
        address,
    })
}

/// The parameters of one of this module's statements sent by Parse: each of $1, $2, ... outside
/// quotes stands for a quoted string, the leaf, S3 location or milestone name it names. Returns
/// how many there are.
pub fn parameters(sql: &str) -> Result<usize> {
    let mut count = 0;
    for (_, n) in placeholders(sql) {
        // Postgres's limit: Bind counts parameters in 16 bits.
        ensure!(
            n > 0 && n <= usize::from(u16::MAX),
            Refusal::new("42P02", format!("there is no parameter ${n}"))
        );
        count = count.max(n);
    }
    Ok(count)
}

/// `sql` with each $n replaced by `values[n - 1]` quoted; `parameters` checked the numbers.
pub fn bind(sql: &str, values: &[&str]) -> String {
    let mut bound = String::with_capacity(sql.len());
    let mut from = 0;
    for (at, n) in placeholders(sql) {
        bound.push_str(&sql[from..at.start]);
        bound.push('\'');
        bound.push_str(&values[n - 1].replace('\'', "''"));
        bound.push('\'');
        from = at.end;
    }
    bound.push_str(&sql[from..]);
    bound
}

/// Where $1, $2, ... are in `sql`, outside quotes, and their numbers.
fn placeholders(sql: &str) -> Vec<(std::ops::Range<usize>, usize)> {
    let mut found = Vec::new();
    let mut quote = None;
    let mut chars = sql.char_indices().peekable();
    while let Some((at, c)) = chars.next() {
        match (quote, c) {
            (None, '\'' | '"') => quote = Some(c),
            (Some(q), c) if c == q => quote = None,
            (None, '$') => {
                let mut end = at + 1;
                while let Some(&(i, d)) = chars.peek()
                    && d.is_ascii_digit()
                {
                    end = i + 1;
                    chars.next();
                }
                if end > at + 1 {
                    let n = sql[at + 1..end].parse().unwrap_or(usize::MAX);
                    found.push((at..end, n));
                }
            }
            _ => {}
        }
    }
    found
}

/// ADD LEAF's words after ADD LEAF: an address, perhaps with an account, then PEER, WORKER,
/// STANDBY and STANDBY PEER clauses.
fn add_leaf(words: &[&str]) -> Result<Statement> {
    let syntax = || {
        Refusal::new(
            "42601",
            "ADD LEAF names the leaf as [user[:'password']@]'host':port or 'host:port', and may \
             follow it with PEER 'host':port, WORKER 'host':port, STANDBY 'host':port and \
             STANDBY PEER 'host':port",
        )
    };
    let mut clauses = vec![(None, String::new())];
    for word in words {
        let keyword = word.to_ascii_uppercase();
        match keyword.as_str() {
            "PEER" if matches!(clauses.last(), Some((Some(k), t)) if k == "STANDBY" && t.is_empty()) =>
            {
                clauses.last_mut().expect("STANDBY").0 = Some("STANDBY PEER".to_owned());
            }
            "PEER" | "WORKER" | "STANDBY" => clauses.push((Some(keyword), String::new())),
            _ => {
                let text = &mut clauses.last_mut().expect("the first clause").1;
                if !text.is_empty() {
                    text.push(' ');
                }
                text.push_str(word)
            }
        }
    }
    let mut leaf = NewLeaf::default();
    let (mut address, mut peer, mut worker, mut standby, mut standby_peer) =
        (None, None, None, None, None);
    for (keyword, text) in clauses {
        let (clause, text) = match keyword.as_deref() {
            None => {
                let (account, text) = account(&text).ok_or_else(syntax)?;
                leaf.account = account;
                (&mut address, text)
            }
            Some("PEER") => (&mut peer, text),
            Some("WORKER") => (&mut worker, text),
            Some("STANDBY") => (&mut standby, text),
            _ => (&mut standby_peer, text),
        };
        ensure!(clause.is_none(), syntax());
        let text: String = text.split_whitespace().collect();
        *clause = Some(leaf_address(&text).ok_or_else(syntax)?);
    }
    ensure!(standby.is_some() || standby_peer.is_none(), syntax());
    leaf.address = address.expect("the first clause has an address");
    (leaf.peer, leaf.worker, leaf.standby, leaf.standby_peer) =
        (peer, worker, standby, standby_peer);
    Ok(Statement::AddLeaf(leaf))
}

/// `user[:'password']@` off the front of `text`, SingleStore's spelling of the account ADD LEAF
/// connects as, and the rest without whitespace; None when it is spelled wrong. The password
/// keeps the whitespace inside its quotes, which a DSN cannot hold (with_address).
fn account(text: &str) -> Option<(Option<Account>, String)> {
    let squeezed = |text: &str| text.split_whitespace().collect::<String>();
    let text = text.trim_start();
    if text.starts_with('\'') {
        return Some((None, squeezed(text)));
    }
    let at = text.find(['@', ':'])?;
    let user = text[..at].trim();
    let valid = !user.is_empty()
        && user
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_.-".contains(c));
    if !valid {
        return None;
    }
    let (password, rest) = match text[at..].strip_prefix(':') {
        None => (None, &text[at + 1..]),
        Some(rest) => {
            let (password, rest) = rest.trim_start().strip_prefix('\'')?.split_once('\'')?;
            (
                Some(password.to_owned()),
                rest.trim_start().strip_prefix('@')?,
            )
        }
    };
    let account = Account {
        user: user.to_owned(),
        password,
    };
    Some((Some(account), squeezed(rest)))
}

/// host:port from `'host':port` (SingleStore's spelling), `'host:port'` or `'host'` (port 5432).
fn leaf_address(text: &str) -> Option<String> {
    let (host, rest) = text.strip_prefix('\'')?.split_once('\'')?;
    match rest.strip_prefix(':') {
        Some(port) => Some(format!("{host}:{}", port.parse::<u16>().ok()?)),
        None if !rest.is_empty() => None,
        None if host.contains(':') => Some(host.to_owned()),
        None => Some(format!("{host}:5432")),
    }
}

#[derive(Debug, PartialEq)]
struct Move {
    partition: usize,
    from: usize,
    to: usize,
}

/// The moves that empty the leaves marked `removed` and leave every other leaf with as many
/// partitions as any other, give or take one: each from a removed leaf that hosts one, else from
/// a leaf with the most, to a leaf with the fewest.
fn plan(map: &[usize], removed: &[bool]) -> Vec<Move> {
    let leaves = removed.len();
    let mut map = map.to_vec();
    let mut moves = Vec::new();
    loop {
        let mut counts = vec![0usize; leaves];
        for &leaf in &map {
            counts[leaf] += 1;
        }
        let kept = (0..leaves).filter(|&l| !removed[l]);
        let Some(to) = kept.clone().min_by_key(|&l| (counts[l], l)) else {
            return moves;
        };
        let from = match (0..leaves).find(|&l| removed[l] && counts[l] > 0) {
            Some(from) => from,
            None => {
                let from = kept
                    .max_by_key(|&l| (counts[l], std::cmp::Reverse(l)))
                    .expect("the leaf with the fewest partitions is kept");
                if counts[from] <= counts[to] + 1 {
                    return moves;
                }
                from
            }
        };
        let partition = (0..map.len())
            .rev()
            .find(|&p| map[p] == from)
            .expect("the leaf with the most partitions hosts one");
        map[partition] = to;
        moves.push(Move {
            partition,
            from,
            to,
        });
    }
}

/// Runs `statement`; returns how many partitions moved, or split, and 0 for the others.
pub async fn run(state: &State, statement: &Statement) -> Result<usize> {
    // Under the fence alone: what a rebalance does meanwhile commits as any 2PC does.
    if let Statement::Milestone(name) = statement {
        pitr::create(state, name.as_deref(), true).await?;
        return Ok(0);
    }
    // A session of its own, not a pooled one: should the statement be cut off, the lock goes with
    // the connection.
    let lock = Object::take(state.meta.pool.get().await?);
    // Waits for DDL under way, then for a move of an earlier rebalance whose commit is unresolved.
    for sql in [
        format!("SET lock_timeout = '30s'; SELECT pg_advisory_lock({REBALANCE_LOCK})"),
        format!("BEGIN; SELECT pg_advisory_xact_lock({SWITCH_LOCK}); COMMIT"),
    ] {
        lock.batch_execute(&sql).await.map_err(|e| {
            if e.code() == Some(&SqlState::LOCK_NOT_AVAILABLE) {
                anyhow::Error::new(Refusal::new(
                    "55006",
                    "another REBALANCE PARTITIONS, SPLIT PARTITIONS, BACKUP or RESTORE, or DDL, \
                     has been running for 30 seconds; try again once it has finished",
                ))
            } else {
                state.meta.pool.blame(e.into())
            }
        })?;
    }
    state.sync_map().await?;
    match statement {
        Statement::Backup(target) => {
            backup::backup(state, target).await?;
            drop(lock);
            return Ok(0);
        }
        Statement::Restore(target) => {
            backup::restore(state, target).await?;
            drop(lock);
            return Ok(0);
        }
        _ => {}
    }
    let leaves = &state.cluster.leaves;
    let dsns: Vec<String> = state.cluster.all_leaves().map(|l| l.dsn.clone()).collect();
    // A dropped leaf keeps its place in the list, which the map indexes, and is no leaf of the
    // cluster's until ADD LEAF.
    let known = |address: &str| {
        leaves
            .iter()
            .find(|(_, l)| l.address() == address)
            .map(|(leaf, _)| leaf)
    };
    let position = |address: &str| known(address).filter(|&l| !leaves[l].is_dropped());
    if let Statement::AddLeaf(new) = statement {
        let address = &new.address;
        let Some(leaf) = known(address) else {
            add_new_leaf(state, new).await?;
            return Ok(0);
        };
        ensure!(
            new.peer.is_none()
                && new.worker.is_none()
                && new.standby.is_none()
                && new.account.is_none(),
            Refusal::new(
                "42601",
                format!(
                    "leaf {address} is in the cluster: an account, PEER, WORKER and STANDBY \
                     describe a new leaf"
                )
            )
        );
        if leaves[leaf].is_dropped() {
            let node = &leaves[leaf];
            ensure!(
                node.lease.is_none(),
                Refusal::new(
                    "55000",
                    format!(
                        "ADD LEAF {address}: the dropped leaf had a standby, and this aggregator \
                         keeps the pair until it restarts; restart the aggregators, then ADD LEAF \
                         {address} adds it without one"
                    )
                )
            );
            ensure_leaf_schema(node, &state.cluster.map(), &[]).await?;
            // The map gives it nothing; what it still says it hosts (a primary that failed over
            // before the DROP) becomes copies the next rebalance drops.
            node.pool
                .get()
                .await?
                .execute("UPDATE strata.hosted SET hosted = false WHERE hosted", &[])
                .await?;
            state.meta.undrop_leaf(&node.dsn).await?;
            node.set_dropped(false);
            info!(leaf = &*node.pool.name(), "dropped leaf added again");
            return Ok(0);
        }
        ensure!(
            state.meta.set_removed(&dsns[leaf], false).await?,
            Refusal::new(
                "42710",
                format!(
                    "leaf {address} is in the cluster and not removed: ADD LEAF adds a new leaf, \
                     or takes back REMOVE LEAF"
                )
            )
        );
        return Ok(0);
    }
    let unknown = |address: &str| {
        let known: Vec<String> = state.cluster.live_leaves().map(|l| l.address()).collect();
        Refusal::new(
            "42704",
            format!("no leaf {address}: the leaves are {}", known.join(", ")),
        )
    };
    let mut targeted = None;
    if let Statement::RebalanceTo {
        partitions,
        address,
    } = statement
    {
        let count = state.cluster.map().len();
        if let Some(p) = partitions.iter().find(|&&p| p >= count) {
            bail!(Refusal::new(
                "22023",
                format!("no partition {p}: the partitions are 0 to {}", count - 1)
            ));
        }
        let to = position(address).ok_or_else(|| unknown(address))?;
        ensure!(
            !removed_leaves(state, &dsns).await?[to],
            Refusal::new(
                "55000",
                format!(
                    "leaf {address} is removed (REMOVE LEAF): no partition moves to it until \
                     ADD LEAF {address}"
                )
            )
        );
        targeted = Some((partitions, to));
    }
    if let Statement::DropLeaf(address) = statement {
        let leaf = position(address).ok_or_else(|| unknown(address))?;
        // What a failed move left there first: copies are partition schemas.
        clean_up(state).await?;
        drop_leaf(state, leaf, address).await?;
        drop(lock);
        return Ok(0);
    }
    if let Statement::RemoveLeaf(address) = statement {
        let leaf = position(address).ok_or_else(|| unknown(address))?;
        let removed = removed_leaves(state, &dsns).await?;
        ensure!(
            (0..leaves.count()).any(|l| l != leaf && !removed[l]),
            Refusal::new(
                "55000",
                format!("REMOVE LEAF {address} would leave no leaf to host the partitions")
            )
        );
        // Marked before the moves: one that fails leaves the leaf removed, and REMOVE LEAF or
        // REBALANCE PARTITIONS run again goes on emptying it.
        state.meta.set_removed(&dsns[leaf], true).await?;
    }
    clean_up(state).await?;
    if *statement == Statement::Split {
        let split = split(state).await?;
        drop(lock);
        return Ok(split);
    }

    let map = state.cluster.map();
    let moves = match targeted {
        Some((partitions, to)) => partitions
            .iter()
            .filter(|&&p| map[p] != to)
            .map(|&p| Move {
                partition: p,
                from: map[p],
                to,
            })
            .collect(),
        None => plan(&map, &removed_leaves(state, &dsns).await?),
    };
    for from in moves.iter().map(|m| m.from) {
        let level: String = leaves[from]
            .pool
            .get()
            .await?
            .query_one("SHOW wal_level", &[])
            .await?
            .get(0);
        ensure!(
            level == "logical",
            Refusal::new(
                "55000",
                format!(
                    "{}: wal_level is {level}; REBALANCE PARTITIONS copies partitions by logical \
                     replication, which needs wal_level = logical",
                    leaves[from].pool.name()
                )
            )
        );
    }
    let defs = state.meta.load_tables().await?;
    let ddl = state.meta.load_ddl().await?;
    for m in &moves {
        move_partition(state, m, &defs, &ddl)
            .await
            .with_context(|| {
                format!(
                    "move partition {} from {} to {}",
                    m.partition,
                    leaves[m.from].pool.name(),
                    leaves[m.to].pool.name()
                )
            })?;
    }
    drop(lock);
    Ok(moves.len())
}

/// For each leaf, whether REMOVE LEAF removed it or DROP LEAF dropped it: no partition moves
/// there.
async fn removed_leaves(state: &State, dsns: &[String]) -> Result<Vec<bool>> {
    let mut removed = state.meta.removed_leaves(dsns).await?;
    for (leaf, node) in &state.cluster.leaves {
        removed[leaf] |= node.is_dropped();
    }
    Ok(removed)
}

/// DROP LEAF of `leaf`, which REMOVE LEAF must have emptied: no partition, no copy of one, no
/// transaction prepared there unresolved. Meta forgets it; every aggregator stops connecting to
/// it as it reads that (State::sync_leaves), and the leaf can go.
async fn drop_leaf(state: &State, leaf: usize, address: &str) -> Result<()> {
    let node = &state.cluster.leaves[leaf];
    let not_empty = |what: String| {
        Refusal::new(
            "55000",
            format!("DROP LEAF {address}: {what}; REMOVE LEAF {address} moves them off first"),
        )
    };
    ensure!(
        state
            .meta
            .removed_leaves(std::slice::from_ref(&node.dsn))
            .await?[0],
        not_empty("the leaf is not removed".to_owned())
    );
    let hosted = state.cluster.map().iter().filter(|&&l| l == leaf).count();
    ensure!(
        hosted == 0,
        not_empty(format!("it hosts {hosted} partitions"))
    );
    let client = node.pool.get().await?;
    let schemas: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_namespace WHERE nspname ~ '^p[0-9]+$'",
            &[],
        )
        .await?
        .get(0);
    ensure!(
        schemas == 0,
        not_empty(format!("it has {schemas} partition schemas"))
    );
    let prepared: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_prepared_xacts WHERE database = current_database()",
            &[],
        )
        .await?
        .get(0);
    ensure!(
        prepared == 0,
        Refusal::new(
            "55000",
            format!(
                "DROP LEAF {address}: {prepared} transactions are prepared there; the resolver \
                 ends them within seconds, then DROP LEAF again"
            )
        )
    );
    drop(client);
    state.meta.drop_leaf(&node.dsn).await?;
    node.set_dropped(true);
    info!(leaf = &*node.pool.name(), "leaf dropped");
    Ok(())
}

/// Adds the leaf `new` names, which the cluster does not have, as the first leaf is set up: its
/// DSN and peer DSN are the first's with the address, and the account if ADD LEAF names one,
/// replaced, and it has a worker if the others do. It gets its strata schema here and is recorded
/// in meta, with its standby if it has one (ha.rs), where every aggregator finds it
/// (State::sync_leaves); REBALANCE PARTITIONS then moves partitions to it.
async fn add_new_leaf(state: &State, new: &NewLeaf) -> Result<()> {
    let first = &state.cluster.leaves[0];
    let account = new.account.as_ref();
    let peer_of = |dsn: &str, peer: Option<&str>, clause: &str| match peer {
        Some(peer) => with_address(&first.peer(), peer, account),
        None => {
            ensure!(
                first.peer() == first.dsn,
                Refusal::new(
                    "42601",
                    format!(
                        "the leaves reach each other at other addresses than the aggregator's \
                         (STRATA_LEAF_PEERS): ADD LEAF names the new leaf's with {clause} \
                         'host':port"
                    )
                )
            );
            Ok(dsn.to_owned())
        }
    };
    let dsn = with_address(&first.dsn, &new.address, account)?;
    let peer = peer_of(&dsn, new.peer.as_deref(), "PEER")?;
    let worker = new.worker.as_deref();
    let workers = state.cluster.has_workers();
    ensure!(
        worker.is_some() == workers,
        Refusal::new(
            "42601",
            if workers {
                "the leaves have workers (STRATA_WORKERS): ADD LEAF names the new leaf's with \
                 WORKER 'host':port"
            } else {
                "the leaves have no workers: ADD LEAF takes no WORKER"
            }
        )
    );
    let standby = match &new.standby {
        Some(address) => {
            let standby = with_address(&first.dsn, address, account)?;
            let standby_peer = peer_of(&standby, new.standby_peer.as_deref(), "STANDBY PEER")?;
            let node = NodePool::connect("leaf", &standby)?;
            let recovering: bool = node
                .get()
                .await?
                .query_one("SELECT pg_is_in_recovery()", &[])
                .await?
                .get(0);
            ensure!(
                recovering,
                Refusal::new(
                    "55000",
                    format!(
                        "ADD LEAF {}: {address} is not a standby (pg_is_in_recovery() is false); \
                         make it one of the new leaf with pg_basebackup -R",
                        new.address
                    )
                )
            );
            Some((standby, standby_peer))
        }
        None => None,
    };
    let leaf = Leaf::connect(&dsn, &peer, worker, false)?;
    // Before meta lists it: from then on statements may use it.
    ensure_leaf_schema(&leaf, &state.cluster.map(), &[]).await?;
    state
        .meta
        .add_leaf(
            &AddedLeaf {
                dsn,
                peer,
                worker: worker.map(str::to_owned),
            },
            standby
                .as_ref()
                .map(|(dsn, peer)| (dsn.as_str(), peer.as_str())),
        )
        .await?;
    info!(
        leaf = &*leaf.pool.name(),
        standby = standby.is_some(),
        "leaf added"
    );
    state.sync_leaves().await
}

/// `dsn` with the host and port of `address`, host:port, and the user and password of `account`
/// if there is one. Read as libpq's key=value words without quoting, which is what the leaves'
/// DSNs are written as.
fn with_address(dsn: &str, address: &str, account: Option<&Account>) -> Result<String> {
    let (host, port) = address
        .rsplit_once(':')
        .expect("leaf_address gives host:port");
    ensure!(
        dsn.split_whitespace().all(|word| {
            matches!(word.split_once('='), Some((k, v)) if !k.is_empty() && !v.is_empty())
        }) && !dsn.contains(['\'', '\\']),
        Refusal::new(
            "0A000",
            "ADD LEAF writes the new leaf's DSN after the first leaf's, which must be key=value \
             words without quotes or spaces around `=`"
        )
    );
    let mut replaced = vec![format!("host={host} port={port}")];
    let mut keys = vec!["host", "hostaddr", "port"];
    if let Some(account) = account {
        // libpq's dbname defaults to the user's name: the database stays the first leaf's.
        let value = |key: &str| {
            dsn.split_whitespace()
                .find_map(|word| word.strip_prefix(key)?.strip_prefix('='))
        };
        if value("dbname").is_none()
            && let Some(user) = value("user")
        {
            replaced.push(format!("dbname={user}"));
        }
        replaced.push(format!("user={}", account.user));
        keys.push("user");
        if let Some(password) = &account.password {
            ensure!(
                !password.is_empty()
                    && !password.contains(|c: char| c.is_whitespace() || "'\\".contains(c)),
                Refusal::new(
                    "0A000",
                    "ADD LEAF writes the password into the leaf's DSN as a key=value word: it \
                     cannot be empty or hold spaces, quotes or backslashes"
                )
            );
            replaced.push(format!("password={password}"));
            keys.push("password");
        }
    }
    let rest = dsn.split_whitespace().filter(|word| {
        let key = word.split_once('=').map_or("", |(k, _)| k);
        !keys.contains(&key)
    });
    Ok(replaced
        .iter()
        .map(String::as_str)
        .chain(rest)
        .collect::<Vec<_>>()
        .join(" "))
}

async fn move_partition(state: &State, m: &Move, defs: &[TableDef], ddl: &[String]) -> Result<()> {
    let started = Instant::now();
    info!(
        partition = m.partition,
        from = &*state.cluster.leaves[m.from].pool.name(),
        to = &*state.cluster.leaves[m.to].pool.name(),
        "moving partition"
    );
    let temporary = match copy(state, m, defs, ddl).await {
        Ok(temporary) => temporary,
        Err(e) => return Err(undone(state, e).await),
    };
    failpoint("rebalance_copied");
    pausepoint("rebalance_copied").await;
    let txs = match switch(state, m, &temporary).await {
        Ok(txs) => txs,
        Err(e) => return Err(undone(state, e).await),
    };
    // Rolled back up to meta's record of the commit, done from it on; what is left either way
    // the next rebalance cleans up, once the commit is resolved (SWITCH_LOCK).
    state.coordinator.commit(txs).await?;
    state
        .cluster
        .set_map(state.cluster.map().with(m.partition, m.to));
    info!(
        partition = m.partition,
        seconds = started.elapsed().as_secs_f64(),
        "partition moved"
    );
    let from = &state.cluster.leaves[m.from].pool;
    let unpublished = async {
        let sql = format!("DROP PUBLICATION {MOVE}{}", m.partition);
        from.get().await?.batch_execute(&sql).await?;
        anyhow::Ok(())
    };
    if let Err(e) = unpublished.await {
        warn!(
            partition = m.partition,
            error = format!("{e:#}"),
            "the publication of the move stays until the next rebalance"
        );
    }
    if let Err(e) = drop_copies(state, m.from, true).await {
        warn!(
            partition = m.partition,
            error = format!("{e:#}"),
            "the copy the partition left behind stays until the next rebalance"
        );
    }
    Ok(())
}

/// Makes the partition's tables on the leaf it goes to and copies it there by logical
/// replication, which keeps the copy current until the switch. Returns the indexes made for the
/// copy alone.
async fn copy(state: &State, m: &Move, defs: &[TableDef], ddl: &[String]) -> Result<Vec<String>> {
    let (from, to) = (&state.cluster.leaves[m.from], &state.cluster.leaves[m.to]);
    let p = m.partition;
    let schema = quote_ident(&schema_name(p));
    let name = format!("{MOVE}{p}");

    let target = Tx::begin(&to.pool).await?;
    make_schema(&target, &to.pool, p, ddl).await?;
    let mut keyless = Vec::new();
    let mut temporary = Vec::new();
    for def in defs {
        let relation = qualified(p, &def.name);
        let row = target
            .client()
            .query_one(
                "SELECT c.oid::int8, EXISTS (SELECT FROM pg_index i \
                 WHERE i.indrelid = c.oid AND i.indisprimary) \
                 FROM pg_class c WHERE c.oid = $1::text::regclass",
                &[&relation],
            )
            .await?;
        let (oid, keyed): (i64, bool) = (row.get(0), row.get(1));
        if keyed {
            continue;
        }
        // Without a primary key, replication finds the row an UPDATE or DELETE changes by
        // comparing whole rows (REPLICA IDENTITY FULL), through an index if the table has one
        // (Postgres 16) and else by reading the table: each hot row a flush deletes would read
        // all of them. A reference table has no shard key to index; it is meant to be small. Nor
        // has a keyless one.
        if def.reference() || def.keyless {
            keyless.push(relation);
            continue;
        }
        let index = format!("strata_move_{oid}");
        target
            .client()
            .batch_execute(&format!(
                "CREATE INDEX {index} ON {relation} ({})",
                def.shard_key
                    .iter()
                    .map(|c| quote_ident(c))
                    .collect::<Vec<_>>()
                    .join(", ")
            ))
            .await?;
        keyless.push(relation);
        temporary.push(index);
    }
    // What Guards check there: the leaf may host nothing yet, and then missed the DDL since.
    // Views' too (D63).
    let views = state.meta.load_views().await?;
    let registered: Vec<(&str, i64)> = defs
        .iter()
        .map(|d| (d.name.as_str(), d.incarnation))
        .chain(views.iter().map(|v| (v.name.as_str(), v.incarnation)))
        .collect();
    let names: Vec<&str> = registered.iter().map(|(name, _)| *name).collect();
    target
        .client()
        .execute("DELETE FROM strata.tables WHERE name <> ALL($1)", &[&names])
        .await?;
    for (name, incarnation) in registered {
        target
            .client()
            .execute(
                "INSERT INTO strata.tables (name, incarnation) VALUES ($1, $2) \
                 ON CONFLICT (name) DO UPDATE SET incarnation = EXCLUDED.incarnation \
                 WHERE strata.tables.incarnation <> EXCLUDED.incarnation",
                &[&name, &incarnation],
            )
            .await?;
    }
    target
        .client()
        .execute(
            "DELETE FROM strata.moves WHERE partition = $1",
            &[&(p as i32)],
        )
        .await?;
    target.commit().await?;

    let source = Tx::begin(&from.pool).await?;
    let mut sql = format!(
        "SET LOCAL lock_timeout = '{STOP_TIMEOUT}'; DELETE FROM strata.moves WHERE partition = {p};"
    );
    // Postgres refuses UPDATE and DELETE on a published table without a replica identity.
    for relation in &keyless {
        sql.push_str(&format!("ALTER TABLE {relation} REPLICA IDENTITY FULL;"));
    }
    sql.push_str(&format!(
        "CREATE PUBLICATION {name} FOR TABLES IN SCHEMA {schema}, \
         TABLE strata.segments WHERE (partition = {p}), TABLE strata.moves WHERE (partition = {p})"
    ));
    source
        .client()
        .batch_execute(&sql)
        .await
        .with_context(|| format!("publish partition {p} on {}", from.pool.name()))?;
    source.commit().await?;

    let client = to.pool.get().await?;
    client
        .batch_execute(&format!(
            "CREATE SUBSCRIPTION {name} CONNECTION '{}' PUBLICATION {name}",
            from.peer().replace('\'', "''")
        ))
        .await
        .with_context(|| {
            format!(
                "subscribe {} to partition {p} through `{}` (STRATA_LEAF_PEERS)",
                to.pool.name(),
                from.peer()
            )
        })?;
    let copying = Instant::now();
    loop {
        let row = client
            .query_one(
                "SELECT (SELECT count(*) FROM pg_subscription_rel r \
                         JOIN pg_subscription s ON s.oid = r.srsubid \
                         WHERE s.subname = $1 AND r.srsubstate <> 'r'), \
                        (SELECT apply_error_count + sync_error_count \
                         FROM pg_stat_subscription_stats WHERE subname = $1)",
                &[&name],
            )
            .await?;
        let (pending, errors): (i64, Option<i64>) = (row.get(0), row.get(1));
        ensure!(
            errors.unwrap_or(0) == 0,
            "copying partition {p} into {} failed; its Postgres log has the error",
            to.pool.name()
        );
        if pending == 0 {
            break;
        }
        tokio::time::sleep(POLL).await;
    }
    info!(
        partition = p,
        seconds = copying.elapsed().as_secs_f64(),
        "partition copied"
    );
    Ok(temporary)
}

/// Stops the partition's writers on the leaf it leaves, waits for the copy to apply what they
/// committed, and returns the transactions whose commit switches the partition over: the leaf it
/// leaves, the leaf it goes to, and meta.
async fn switch(state: &State, m: &Move, temporary: &[String]) -> Result<Vec<Tx>> {
    let (from, to) = (&state.cluster.leaves[m.from], &state.cluster.leaves[m.to]);
    let p = m.partition as i32;
    let name = format!("{MOVE}{p}");

    let source = stop(state, m.from, m.partition).await?;
    let updated = source
        .client()
        .execute(
            "UPDATE strata.hosted SET hosted = false WHERE partition = $1 AND hosted",
            &[&p],
        )
        .await?;
    ensure!(
        updated == 1,
        "{} does not host partition {p}",
        from.pool.name()
    );
    pausepoint("rebalance_stopped").await;
    // Logical replication applies commits in order: once the mark arrives, so has every change
    // to the partition, all committed before the writers stopped.
    let mark = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as i64;
    from.pool
        .get()
        .await?
        .execute("INSERT INTO strata.moves VALUES ($1, $2)", &[&p, &mark])
        .await?;
    let client = to.pool.get().await?;
    let deadline = Instant::now() + CATCH_UP;
    while client
        .query_opt(
            "SELECT FROM strata.moves WHERE partition = $1 AND mark = $2",
            &[&p, &mark],
        )
        .await?
        .is_none()
    {
        ensure!(
            Instant::now() < deadline,
            "the copy on {} did not catch up within {CATCH_UP:?}",
            to.pool.name()
        );
        tokio::time::sleep(POLL).await;
    }
    let ids: i64 = source
        .client()
        .query_one("SELECT last_value FROM strata.segment_id", &[])
        .await?
        .get(0);
    // Outside the switch, as DROP SUBSCRIPTION cannot run in a transaction; before it, or the
    // deletions that drop the partition where it was would reach the copy.
    client
        .batch_execute(&format!("DROP SUBSCRIPTION {name}"))
        .await?;

    let target = Tx::begin(&to.pool).await?;
    let mut sql = format!(
        "INSERT INTO strata.hosted VALUES ({p}, true, {}) \
         ON CONFLICT (partition) DO UPDATE SET hosted = true, modulus = EXCLUDED.modulus; \
         DELETE FROM strata.moves WHERE partition = {p};",
        state.cluster.map().modulus(m.partition)
    );
    for index in temporary {
        sql.push_str(&format!(
            "DROP INDEX {}.{index};",
            quote_ident(&schema_name(m.partition))
        ));
    }
    target.client().batch_execute(&sql).await?;
    // Segment ids name the files: the leaf must not number a new one like one the copy lists.
    target
        .client()
        .query_one(
            "SELECT setval('strata.segment_id', greatest(last_value, $1)) FROM strata.segment_id",
            &[&ids],
        )
        .await?;

    let meta = Tx::begin(&state.meta.pool).await?;
    meta.client()
        .batch_execute(&format!("SELECT pg_advisory_xact_lock({SWITCH_LOCK})"))
        .await?;
    let updated = meta
        .client()
        .execute(
            "UPDATE strata_partitions SET leaf = $1 WHERE id = $2 AND leaf = $3",
            &[&to.dsn, &p, &from.dsn],
        )
        .await?;
    ensure!(
        updated == 1,
        "meta's map no longer has partition {p} on {}",
        from.pool.name()
    );
    Ok(vec![source, target, meta])
}

/// Stops the writers of `partition` on `leaf`, flushes and compactions included, in a
/// transaction left open for the switch or split, which then changes the partition's `hosted`
/// row. Under the lock of the partition's `writers` table, not that row alone: writers lock it FOR
/// SHARE, which Postgres grants past a waiting UPDATE, so under steady writes that would wait
/// forever, while table locks are granted in order. Every writer takes the table lock before the
/// row's (Guard), so once this has it, nothing holds the row. Writers of the leaf's other
/// partitions, and readers, go on.
async fn stop(state: &State, leaf: usize, partition: usize) -> Result<Tx> {
    let leaf = &state.cluster.leaves[leaf];
    let mut attempt = 1;
    loop {
        let tx = Tx::begin(&leaf.pool).await?;
        let stopped = tx
            .client()
            .batch_execute(&format!(
                "SET LOCAL lock_timeout = '{STOP_TIMEOUT}'; \
                 LOCK TABLE {} IN EXCLUSIVE MODE",
                writers(partition)
            ))
            .await;
        match stopped {
            Ok(()) => return Ok(tx),
            Err(e)
                if e.code() == Some(&SqlState::LOCK_NOT_AVAILABLE) && attempt < STOP_ATTEMPTS =>
            {
                // Dropping `tx` closes its connection, which lets the queued writers through.
                info!(
                    partition,
                    attempt, "writers of the partition did not finish; trying again"
                );
                attempt += 1;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(e) => {
                return Err(anyhow::Error::new(e).context(format!(
                    "stop the writers of partition {partition} on {} (tried {attempt} times)",
                    leaf.pool.name()
                )));
            }
        }
    }
}

/// Cleans up after a move that failed before its switch; returns its error.
async fn undone(state: &State, e: anyhow::Error) -> anyhow::Error {
    if let Err(cleanup) = clean_up(state).await {
        warn!(
            error = format!("{cleanup:#}"),
            "cleanup after a failed move failed; the next rebalance tries again"
        );
    }
    e
}

/// Removes what moves left behind. Subscriptions first: while one runs, the copy it feeds would
/// see the deletions below on the leaf it copies from. Runs under REBALANCE_LOCK, so no move is
/// under way.
async fn clean_up(state: &State) -> Result<()> {
    drop_replication(state).await?;
    for (leaf, node) in &state.cluster.leaves {
        if node.is_dropped() {
            continue;
        }
        drop_copies(state, leaf, false).await?;
    }
    Ok(())
}

/// The subscriptions, publications and replication slots of moves, in that order.
async fn drop_replication(state: &State) -> Result<()> {
    for leaf in state.cluster.live_leaves() {
        let client = leaf.pool.get().await?;
        let rows = client
            .query(
                "SELECT subname::text FROM pg_subscription WHERE subname LIKE $1 \
                 AND subdbid = (SELECT oid FROM pg_database WHERE datname = current_database())",
                &[&MOVE_PATTERN],
            )
            .await?;
        for row in rows {
            let name: String = row.get(0);
            drop_subscription(&client, &name)
                .await
                .with_context(|| format!("drop subscription {name} on {}", leaf.pool.name()))?;
        }
    }
    for leaf in state.cluster.live_leaves() {
        let client = leaf.pool.get().await?;
        let rows = client
            .query(
                "SELECT pubname::text FROM pg_publication WHERE pubname LIKE $1",
                &[&MOVE_PATTERN],
            )
            .await?;
        for row in rows {
            let name: String = row.get(0);
            client
                .batch_execute(&format!("DROP PUBLICATION {name}"))
                .await?;
        }
        // Left by a subscription dropped while this leaf was unreachable.
        client
            .query(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots \
                 WHERE slot_name LIKE $1 AND NOT active AND database = current_database()",
                &[&MOVE_PATTERN],
            )
            .await?;
    }
    Ok(())
}

/// Drops the replication moves cut off left behind (an aggregator that died mid-move, a leaf
/// unreachable when its move failed), whose slots keep the leaf they copy from holding WAL: when
/// the aggregator starts and every `every` after. Only when there is some, so that DDL, refused
/// while REBALANCE_LOCK is held, is not; and only under that lock with no switch unresolved, as a
/// rebalance cleans up as it starts, so none of a move under way. The copies they fed stay for
/// the next rebalance: one may still be read by a transaction from before its switch, which
/// only the rebalance that switched waits for.
pub async fn tidy_forever(state: Arc<State>, every: Duration) {
    loop {
        if let Err(e) = tidy(&state).await {
            warn!(
                error = format!("{e:#}"),
                "the replication left by moves cut off stays until the next try"
            );
        }
        tokio::time::sleep(every).await;
    }
}

async fn tidy(state: &State) -> Result<()> {
    let mut found = false;
    for leaf in state.cluster.live_leaves() {
        let left = async {
            let client = leaf.pool.get().await?;
            let row = client
                .query_one(
                    "SELECT EXISTS (SELECT FROM pg_subscription WHERE subname LIKE $1 \
                     AND subdbid = (SELECT oid FROM pg_database \
                     WHERE datname = current_database())) \
                     OR EXISTS (SELECT FROM pg_publication WHERE pubname LIKE $1) \
                     OR EXISTS (SELECT FROM pg_replication_slots WHERE slot_name LIKE $1 \
                     AND NOT active AND database = current_database())",
                    &[&MOVE_PATTERN],
                )
                .await?;
            anyhow::Ok(row.get::<_, bool>(0))
        };
        // A leaf down is the failover's to report; this looks again next time.
        match left.await {
            Ok(left) => found |= left,
            Err(e) => info!(
                leaf = &*leaf.pool.name(),
                error = format!("{e:#}"),
                "could not look for replication left by moves"
            ),
        }
    }
    if !found {
        return Ok(());
    }
    let lock = Object::take(state.meta.pool.get().await?);
    let free: bool = lock
        .query_one(
            &format!("SELECT pg_try_advisory_lock({REBALANCE_LOCK})"),
            &[],
        )
        .await?
        .get(0);
    if !free {
        info!(
            "replication of moves found while a rebalance, split, backup, restore or DDL runs; \
             it is left to that"
        );
        return Ok(());
    }
    lock.batch_execute("BEGIN").await?;
    let settled: bool = lock
        .query_one(
            &format!("SELECT pg_try_advisory_xact_lock({SWITCH_LOCK})"),
            &[],
        )
        .await?
        .get(0);
    lock.batch_execute("COMMIT").await?;
    if !settled {
        info!(
            "replication of moves found while a switch is unresolved; it is left to the next try"
        );
        return Ok(());
    }
    drop_replication(state).await?;
    info!("dropped the replication left by moves cut off");
    // Closing the session releases REBALANCE_LOCK.
    drop(lock);
    Ok(())
}

/// DROP SUBSCRIPTION drops the replication slot on the leaf the subscription copies from, and
/// fails when it cannot: then the slot is left to that leaf's cleanup.
async fn drop_subscription(client: &Client, name: &str) -> Result<()> {
    let Err(e) = client
        .batch_execute(&format!("DROP SUBSCRIPTION {name}"))
        .await
    else {
        return Ok(());
    };
    warn!(
        subscription = name,
        error = format!("{e:#}"),
        "dropping the subscription without its replication slot"
    );
    client
        .batch_execute(&format!("ALTER SUBSCRIPTION {name} DISABLE"))
        .await?;
    client
        .batch_execute(&format!("ALTER SUBSCRIPTION {name} SET (slot_name = NONE)"))
        .await?;
    client
        .batch_execute(&format!("DROP SUBSCRIPTION {name}"))
        .await?;
    Ok(())
}

/// The partitions leaf `leaf` has a schema of but does not host.
const COPIES: &str = "SELECT substr(nspname, 2)::int FROM pg_namespace n \
                      WHERE nspname ~ '^p[0-9]+$' AND NOT EXISTS (SELECT FROM strata.hosted h \
                      WHERE h.partition = substr(n.nspname, 2)::int AND h.hosted)";

/// Drops the copies of partitions leaf `leaf` has but does not host: the leaf a partition moved
/// away from keeps its copy until the switch commits, and a move that failed leaves one where
/// the partition was going. Their segment files go to `strata.retired`: GC reads each leaf's
/// references in turn, and might read the leaf a partition moved to before the copy arrived and
/// this one after its rows are gone. `readers`: first wait for the transactions open now, which
/// may still read a copy the switch has just made one: a statement routed with the map from
/// before it can hold a snapshot from before it.
async fn drop_copies(state: &State, leaf: usize, readers: bool) -> Result<()> {
    let node = &state.cluster.leaves[leaf];
    let client = node.pool.get().await?;
    if client.query(COPIES, &[]).await?.is_empty() {
        return Ok(());
    }
    if readers {
        let since: DateTime<Utc> = client.query_one("SELECT now()", &[]).await?.get(0);
        let deadline = Instant::now() + OLD_READERS;
        loop {
            let open: i64 = client
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
                     AND backend_type = 'client backend' AND pid <> pg_backend_pid() \
                     AND xact_start < $1",
                    &[&since],
                )
                .await?
                .get(0);
            if open == 0 {
                break;
            }
            if Instant::now() >= deadline {
                bail!(
                    "{open} transactions on {} older than the move are still open",
                    node.pool.name()
                );
            }
            tokio::time::sleep(POLL).await;
        }
    }
    drop(client);

    let tx = Tx::begin(&node.pool).await?;
    // SHARE waits for a move whose two-phase commit is still prepared here, which marks a
    // partition hosted or moved away; writers' FOR SHARE locks do not conflict with it.
    tx.client()
        .batch_execute("SET LOCAL lock_timeout = '5s'; LOCK TABLE strata.hosted IN SHARE MODE")
        .await?;
    let map = state.cluster.map();
    for row in tx.client().query(COPIES, &[]).await? {
        let partition: i32 = row.get(0);
        if map.get(partition as usize) == Some(&leaf) {
            warn!(
                partition,
                leaf = &*node.pool.name(),
                "the map routes a partition to a leaf that does not host it; its schema stays"
            );
            continue;
        }
        tx.client()
            .batch_execute(&format!(
                "INSERT INTO strata.retired (path) \
                 SELECT path FROM strata.segments WHERE partition = {partition} \
                 ON CONFLICT (path) DO UPDATE SET retired_at = now(); \
                 DELETE FROM strata.segments WHERE partition = {partition}; \
                 DELETE FROM strata.moves WHERE partition = {partition}; \
                 DROP SCHEMA {} CASCADE",
                quote_ident(&schema_name(partition as usize))
            ))
            .await?;
        info!(
            partition,
            leaf = &*node.pool.name(),
            "dropped the copy of a partition the leaf does not host"
        );
    }
    tx.commit().await
}

/// Makes partition schema `partition` in `tx`: runs the DDL that ran in every partition schema,
/// in the order it ran.
async fn make_schema(tx: &Tx, node: &NodePool, partition: usize, ddl: &[String]) -> Result<()> {
    let schema = quote_ident(&schema_name(partition));
    tx.client()
        .batch_execute(&format!(
            "CREATE SCHEMA {schema}; SET LOCAL search_path TO {schema}"
        ))
        .await?;
    for statement in ddl {
        tx.client()
            .batch_execute(statement)
            .await
            .with_context(|| format!("{}: {statement}", node.name()))?;
    }
    Ok(())
}

/// Splits each partition not split yet; returns how many it split. A SPLIT PARTITIONS that failed
/// part of the way is finished by the next.
async fn split(state: &State) -> Result<usize> {
    let defs = state.meta.load_tables().await?;
    let ddl = state.meta.load_ddl().await?;
    let dsns: Vec<String> = state.cluster.all_leaves().map(|l| l.dsn.clone()).collect();
    let map = state.meta.load_map(&dsns).await?;
    let (base, split) = (map.base(), map.len() - map.base());
    for n in split..base {
        // From meta, not the cluster's: a statement that found its map stale may be setting
        // the one it read before the last split.
        let map = state.meta.load_map(&dsns).await?;
        ensure!(
            map.len() == n + base,
            "meta's map has {} partitions, not {}",
            map.len(),
            n + base
        );
        let into = map.with(n + base, map[n]);
        split_partition(state, &into, n, &defs, &ddl)
            .await
            .with_context(|| format!("split partition {n} into {n} and {}", n + base))?;
    }
    Ok(base - split)
}

/// Splits partition `n` into itself and `m`, the last partition of `into`, the map it makes.
async fn split_partition(
    state: &State,
    into: &PartitionMap,
    n: usize,
    defs: &[TableDef],
    ddl: &[String],
) -> Result<()> {
    let started = Instant::now();
    let m = into.len() - 1;
    let leaf = &state.cluster.leaves[into[n]];
    info!(
        partition = n,
        into = m,
        leaf = &*leaf.pool.name(),
        "splitting partition"
    );
    let txs = match divide(state, into, n, m, defs, ddl).await {
        Ok(txs) => txs,
        Err(e) => return Err(undone(state, e).await),
    };
    // As a move's switch: rolled back up to meta's record of the commit, done from it on; the
    // next SPLIT PARTITIONS cleans up a partition schema the split left behind.
    state.coordinator.commit(txs).await?;
    state.cluster.set_map(into.clone());
    info!(
        partition = n,
        into = m,
        seconds = started.elapsed().as_secs_f64(),
        "partition split"
    );
    Ok(())
}

/// Makes partition `m` on the leaf of partition `n`, stops the writers of `n`, and moves there
/// the rows and segment rows of `n` that `into` routes to `m`; returns the transactions whose
/// commit makes the split: the leaf's and meta's.
async fn divide(
    state: &State,
    into: &PartitionMap,
    n: usize,
    m: usize,
    defs: &[TableDef],
    ddl: &[String],
) -> Result<Vec<Tx>> {
    let leaf = &state.cluster.leaves[into[n]];
    // On every leaf, as at boot: writers of `m` lock it on whichever leaf a rebalance moves it to.
    for node in state.cluster.live_leaves() {
        node.pool
            .get()
            .await?
            .batch_execute(&format!("CREATE TABLE IF NOT EXISTS {} ()", writers(m)))
            .await?;
    }
    // Committed apart: DDL is not something to run while the writers wait. The schema is a copy
    // the leaf does not host until the split commits, which cleanup drops otherwise.
    let made = Tx::begin(&leaf.pool).await?;
    make_schema(&made, &leaf.pool, m, ddl).await?;
    made.commit().await?;

    // A keyless table's rows stay where they are (move_rows).
    let sharded: Vec<&TableDef> = defs
        .iter()
        .filter(|d| !d.reference() && !d.keyless)
        .collect();
    let mut masks = Masks::new();
    let client = leaf.pool.get().await?;
    for def in sharded.iter().filter(|d| d.columnstore) {
        let segments = list_segments(&client, &def.name, n).await?;
        segment_masks(state, def, into, n, &segments, &mut masks).await?;
    }
    drop(client);

    let tx = stop(state, into[n], n).await?;
    pausepoint("split_stopped").await;
    // The rows moved take their keys along, in the key tables too, rather than their triggers'
    // (D8), which would also miss the keys of segment rows.
    tx.client()
        .batch_execute("SET LOCAL strata.flushing = on")
        .await?;
    let mut moved = 0;
    for def in defs {
        let mut relations = vec![def.name.clone()];
        relations.extend(
            key_tables(tx.client(), n, &def.name)
                .await?
                .into_iter()
                .map(|(name, _)| name),
        );
        for relation in &relations {
            moved += move_rows(tx.client(), def, into, n, relation).await?;
        }
        if def.columnstore {
            split_segments(state, tx.client(), def, into, n, &mut masks).await?;
        }
    }
    let modulus = into.modulus(n) as i32;
    let updated = tx
        .client()
        .execute(
            "UPDATE strata.hosted SET modulus = $2 WHERE partition = $1 AND hosted",
            &[&(n as i32), &modulus],
        )
        .await?;
    ensure!(
        updated == 1,
        "{} does not host partition {n}",
        leaf.pool.name()
    );
    tx.client()
        .execute(
            "INSERT INTO strata.hosted VALUES ($1, true, $2)",
            &[&(m as i32), &modulus],
        )
        .await?;
    info!(partition = n, into = m, rows = moved, "rows split");
    failpoint("split_divided");

    let meta = Tx::begin(&state.meta.pool).await?;
    meta.client()
        .batch_execute(&format!("SELECT pg_advisory_xact_lock({SWITCH_LOCK})"))
        .await?;
    meta.client()
        .execute(
            "INSERT INTO strata_partitions (id, leaf) VALUES ($1, $2)",
            &[&(m as i32), &leaf.dsn],
        )
        .await?;
    Ok(vec![tx, meta])
}

/// A shard key column as the leaf computes the value it hashes (ShardValue), and whether that is
/// an integer rather than text.
fn hashed(column: &Column) -> (String, bool) {
    let c = quote_ident(&column.name);
    match column.ty {
        // uuid_out's text, which is how strata hashes a uuid.
        // A char(n)'s text is without its trailing spaces, as strata hashes it.
        PgType::Text
        | PgType::Varchar { .. }
        | PgType::Bpchar { .. }
        | PgType::Uuid
        | PgType::Macaddr
        | PgType::Macaddr8
        | PgType::Bit { .. }
        | PgType::Varbit { .. }
        | PgType::Inet
        | PgType::Cidr => (format!("{c}::text"), false),
        PgType::Date => (format!("({c} - DATE '1970-01-01')::int8"), true),
        PgType::Timestamp | PgType::TimestampTz => {
            (format!("(extract(epoch FROM {c}) * 1000000)::int8"), true)
        }
        _ => (format!("{c}::int8"), true),
    }
}

/// Moves the rows of `relation` (a table of `def` or one of its key tables) in partition `n` that
/// `into` routes to its last partition; copies all of them for a reference table. Returns how
/// many.
async fn move_rows(
    tx: &Client,
    def: &TableDef,
    into: &PartitionMap,
    n: usize,
    relation: &str,
) -> Result<u64> {
    let m = into.len() - 1;
    let (from, to) = (qualified(n, relation), qualified(m, relation));
    // The heap computes its generated columns, which an INSERT must leave out (D66).
    let columns = match relation == def.name {
        true => def
            .columns
            .iter()
            .filter(|c| c.generated.is_none())
            .map(|c| quote_ident(&c.name))
            .collect::<Vec<_>>()
            .join(", "),
        false => "*".to_owned(),
    };
    let into_list = match relation == def.name {
        true => format!(" ({columns})"),
        false => String::new(),
    };
    if def.reference() {
        let sql = format!("INSERT INTO {to}{into_list} SELECT {columns} FROM {from}");
        return Ok(tx.execute(sql.as_str(), &[]).await?);
    }
    // A keyless table's rows may be in any partition: they stay where they are.
    if def.keyless {
        return Ok(0);
    }
    let key: Vec<(String, bool)> = def
        .shard_indices()
        .iter()
        .map(|&i| hashed(&def.columns[i]))
        .collect();
    let list = key
        .iter()
        .map(|(e, _)| e.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    // Routed here rather than by Postgres, which cannot hash as strata does: by distinct key,
    // which there are fewer of than rows.
    let rows = tx
        .query(&format!("SELECT DISTINCT {list} FROM {from}"), &[])
        .await?;
    // An inet or a cidr hashes as strata holds it (inet.rs key), which the leaf's text reads as.
    let network: Vec<bool> = def
        .shard_indices()
        .iter()
        .map(|&i| matches!(def.columns[i].ty, PgType::Inet | PgType::Cidr))
        .collect();
    let mut picked = Vec::new();
    for (r, row) in rows.iter().enumerate() {
        let keys = (0..key.len())
            .map(|i| match network[i] {
                true => crate::inet::canonical(row.get(i), false).map(Some),
                false => Ok(None),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let values: Vec<ShardValue<'_>> = key
            .iter()
            .enumerate()
            .map(|(i, &(_, int))| match (int, &keys[i]) {
                (true, _) => ShardValue::Int(row.get(i)),
                (false, Some(k)) => ShardValue::Text(k),
                (false, None) => ShardValue::Text(row.get(i)),
            })
            .collect();
        match into.route(&values) {
            p if p == n => {}
            p if p == m => picked.push(r),
            p => bail!("{from} holds a row of partition {p}"),
        }
    }
    if picked.is_empty() {
        return Ok(0);
    }
    let params: Vec<Box<dyn ToSql + Sync + Send>> = key
        .iter()
        .enumerate()
        .map(|(i, &(_, int))| -> Box<dyn ToSql + Sync + Send> {
            match int {
                true => Box::new(picked.iter().map(|&r| rows[r].get(i)).collect::<Vec<i64>>()),
                false => Box::new(
                    picked
                        .iter()
                        .map(|&r| rows[r].get(i))
                        .collect::<Vec<String>>(),
                ),
            }
        })
        .collect();
    let arrays: Vec<String> = key
        .iter()
        .enumerate()
        .map(|(i, &(_, int))| format!("${}::{}[]", i + 1, if int { "int8" } else { "text" }))
        .collect();
    let sql = format!(
        "WITH moved AS (DELETE FROM {from} WHERE ({list}) IN \
         (SELECT * FROM unnest({})) RETURNING *) \
         INSERT INTO {to}{into_list} SELECT {columns} FROM moved",
        arrays.join(", ")
    );
    let params: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| p.as_ref() as _).collect();
    Ok(tx.execute(sql.as_str(), &params).await?)
}

/// For each segment file by path, which of its rows route to the partition split off, and the
/// bounds of the live rows each half keeps: files never change, so this is found before the
/// writers stop, and after only for those written since.
type Masks = HashMap<String, Divided>;

struct Divided {
    to_m: Vec<bool>,
    /// Over the rows that stay in `n` and those that go to `m`: copied, the file's bounds would
    /// span both halves' rows in each, and prune neither (D37).
    stays: Bounds,
    goes: Bounds,
}

/// Rows decoded at a time: all of the file's columns are read, for the halves' bounds.
const SPLIT_BATCH_ROWS: usize = 8192;

async fn segment_masks(
    state: &State,
    def: &TableDef,
    into: &PartitionMap,
    n: usize,
    segments: &[Segment],
    masks: &mut Masks,
) -> Result<()> {
    let m = into.len() - 1;
    let keys = def.shard_indices();
    let columns: Vec<&Column> = def.columns.iter().collect();
    let (schema, file_schema, attnums) = (def.arrow_schema(), def.file_schema(), def.attnums());
    let missing: Vec<&Segment> = segments
        .iter()
        .filter(|s| !masks.contains_key(&s.path))
        .collect();
    for segment in missing {
        let rows = segment.rows as usize;
        let (bytes, _) = state.storage.get(&segment.path).await?;
        // Deleted rows too: a mask, like a deletion vector, counts positions in the file.
        let batches = decode(
            bytes,
            &schema,
            &columns,
            rows,
            Vec::new(),
            SPLIT_BATCH_ROWS,
            None,
        )?;
        let mut to_m = Vec::with_capacity(rows);
        let (mut stays, mut goes) = (
            BoundsBuilder::new(&file_schema)?,
            BoundsBuilder::new(&file_schema)?,
        );
        for batch in batches {
            let batch = batch?;
            let (mut in_n, mut in_m) = (Vec::new(), Vec::new());
            for r in 0..batch.num_rows() {
                // Neither half keeps a deleted row, which may be one an earlier split left to
                // the other half of `n`, and routes there.
                if is_deleted(&segment.deleted, to_m.len()) {
                    to_m.push(false);
                    in_n.push(false);
                    in_m.push(false);
                    continue;
                }
                let key = (keys.iter())
                    .map(|&k| {
                        shard_value_at(batch.column(k), r, def.columns[k].ty)
                            .context("a NULL shard key")
                    })
                    .collect::<Result<Vec<_>>>()?;
                let p = into.route(&key);
                ensure!(
                    p == n || p == m,
                    "segment {} of partition {n} holds a row of {p}",
                    segment.path
                );
                to_m.push(p == m);
                in_n.push(p == n);
                in_m.push(p == m);
            }
            let batch = to_file(&batch, &file_schema)?;
            stays.update(&filter_record_batch(&batch, &BooleanArray::from(in_n))?)?;
            goes.update(&filter_record_batch(&batch, &BooleanArray::from(in_m))?)?;
        }
        ensure!(
            to_m.len() == rows,
            "segment {} has {} rows, not {rows}",
            segment.path,
            to_m.len()
        );
        masks.insert(
            segment.path.clone(),
            Divided {
                to_m,
                stays: stays.finish(&attnums)?,
                goes: goes.finish(&attnums)?,
            },
        );
    }
    Ok(())
}

/// Splits the segments of `def` in partition `n`: each file's rows that `into` routes to its last
/// partition are marked deleted in `n` and listed there under the same file and id, with the
/// others marked deleted, as an UPDATE or DELETE marks rows (D11). Files are shared, not copied:
/// GC keeps a file while any partition lists it. A reference table's are listed there as they are.
async fn split_segments(
    state: &State,
    tx: &Client,
    def: &TableDef,
    into: &PartitionMap,
    n: usize,
    masks: &mut Masks,
) -> Result<()> {
    let (n, m) = (n as i32, (into.len() - 1) as i32);
    const COPY: &str = "INSERT INTO strata.segments \
         (table_name, partition, id, path, bytes, row_count, min_values, max_values, deleted, ann) \
         SELECT table_name, $3, id, path, bytes, row_count, coalesce($6, min_values), \
         coalesce($7, max_values), coalesce($4, deleted), ann FROM strata.segments \
         WHERE table_name = $1 AND partition = $2 AND id = coalesce($5, id)";
    if def.reference() {
        let (deleted, id): (Option<Vec<u8>>, Option<i64>) = (None, None);
        let bound: Option<&Vec<Option<String>>> = None;
        tx.execute(COPY, &[&def.name, &n, &m, &deleted, &id, &bound, &bound])
            .await?;
        return Ok(());
    }
    if def.keyless {
        return Ok(());
    }
    let segments = list_segments(tx, &def.name, n as usize).await?;
    segment_masks(state, def, into, n as usize, &segments, masks).await?;
    for segment in &segments {
        let rows = segment.rows as usize;
        let (mut kept, mut moved) = (segment.deleted.clone(), segment.deleted.clone());
        let (mut live_n, mut live_m) = (false, false);
        let divided = &masks[&segment.path];
        for (r, &to_m) in divided.to_m.iter().enumerate() {
            if is_deleted(&segment.deleted, r) {
                continue;
            }
            if to_m {
                mark_deleted(&mut kept, rows, r);
                live_m = true;
            } else {
                mark_deleted(&mut moved, rows, r);
                live_n = true;
            }
        }
        if !live_m {
            continue;
        }
        let (min, max) = (Some(&divided.goes.min), Some(&divided.goes.max));
        tx.execute(
            COPY,
            &[
                &def.name,
                &n,
                &m,
                &Some(moved),
                &Some(segment.id),
                &min,
                &max,
            ],
        )
        .await?;
        if live_n {
            tx.execute(
                "UPDATE strata.segments SET deleted = $4, min_values = $5, max_values = $6 \
                 WHERE table_name = $1 AND partition = $2 AND id = $3",
                &[
                    &def.name,
                    &n,
                    &segment.id,
                    &kept,
                    &divided.stays.min,
                    &divided.stays.max,
                ],
            )
            .await?;
        } else {
            tx.execute(
                "DELETE FROM strata.segments WHERE table_name = $1 AND partition = $2 AND id = $3",
                &[&def.name, &n, &segment.id],
            )
            .await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A varchar or char key moves to the partition the write path hashed it to: as its text,
    /// as text's; a char's text is without its trailing spaces on the leaves, as the write path
    /// hashes it (table.rs shard_value_at).
    #[test]
    fn a_varchar_or_char_key_is_hashed_as_text() {
        let column = |ty| Column {
            name: "k".to_owned(),
            attnum: 1,
            ty,
            not_null: true,
            default: None,
            auto_increment: false,
            missing: None,
            generated: None,
            domain: None,
        };
        let text = hashed(&column(PgType::Text));
        assert_eq!(hashed(&column(PgType::Varchar { len: Some(5) })), text);
        assert_eq!(hashed(&column(PgType::Varchar { len: None })), text);
        assert_eq!(hashed(&column(PgType::Bpchar { len: Some(3) })), text);
    }

    #[test]
    fn only_these_statements_are_taken_from_sqlparser() {
        let parsed = |sql| parse(sql).map(|r| r.map_err(|e| e.to_string()));
        assert_eq!(
            parsed("REBALANCE PARTITIONS"),
            Some(Ok(Statement::Rebalance))
        );
        assert_eq!(
            parsed("  rebalance   partitions ; "),
            Some(Ok(Statement::Rebalance))
        );
        assert_eq!(parsed("REBALANCE PARTITIONS ON db"), None);
        assert_eq!(parsed("split partitions;"), Some(Ok(Statement::Split)));
        assert_eq!(parsed("SPLIT PARTITIONS ON db"), None);
        assert_eq!(parsed("SELECT 'REBALANCE PARTITIONS'"), None);
        // SingleStore quotes the host alone; STRATA_LEAVES' addresses read as one string too.
        let leaf = |address: &str| Some(Ok(Statement::RemoveLeaf(address.to_owned())));
        assert_eq!(parsed("REMOVE LEAF '10.0.0.3':5443"), leaf("10.0.0.3:5443"));
        assert_eq!(parsed("remove leaf 'leaf3:5432';"), leaf("leaf3:5432"));
        assert_eq!(parsed("REMOVE LEAF 'leaf3'"), leaf("leaf3:5432"));
        let add = |address: &str, peer: Option<&str>, worker: Option<&str>| {
            Some(Ok(Statement::AddLeaf(NewLeaf {
                address: address.to_owned(),
                peer: peer.map(str::to_owned),
                worker: worker.map(str::to_owned),
                ..NewLeaf::default()
            })))
        };
        assert_eq!(
            parsed("ADD LEAF 'leaf3':5432"),
            add("leaf3:5432", None, None)
        );
        assert_eq!(
            parsed("add leaf '127.0.0.1':5443 peer 'leaf3' WORKER '127.0.0.1:5453';"),
            add("127.0.0.1:5443", Some("leaf3:5432"), Some("127.0.0.1:5453"))
        );
        assert_eq!(
            parsed("ADD LEAF 'h':1 WORKER 'w':2"),
            add("h:1", None, Some("w:2"))
        );
        // A host may be named peer.
        assert_eq!(parsed("ADD LEAF 'peer'"), add("peer:5432", None, None));
        // SingleStore's account: user[:'password']@, the password quoted.
        let account = |user: &str, password: Option<&str>| {
            Some(Account {
                user: user.to_owned(),
                password: password.map(str::to_owned),
            })
        };
        assert_eq!(
            parsed("ADD LEAF root : 'p@ss: w' @ '10.0.0.3':3306"),
            Some(Ok(Statement::AddLeaf(NewLeaf {
                address: "10.0.0.3:3306".to_owned(),
                account: account("root", Some("p@ss: w")),
                ..NewLeaf::default()
            })))
        );
        assert_eq!(
            parsed("ADD LEAF app_user@'leaf3' STANDBY 'leaf3b':5432 STANDBY PEER 'b3' PEER 'p3'"),
            Some(Ok(Statement::AddLeaf(NewLeaf {
                address: "leaf3:5432".to_owned(),
                account: account("app_user", None),
                peer: Some("p3:5432".to_owned()),
                standby: Some("leaf3b:5432".to_owned()),
                standby_peer: Some("b3:5432".to_owned()),
                ..NewLeaf::default()
            })))
        );
        assert_eq!(
            parsed("DROP LEAF '10.0.0.3':5443"),
            Some(Ok(Statement::DropLeaf("10.0.0.3:5443".to_owned())))
        );
        assert_eq!(parsed("DROP TABLE leaf"), None);
        // Not left to sqlparser, whose error would not say how to name a leaf.
        for sql in [
            "REMOVE LEAF leaf3",
            "REMOVE LEAF 'leaf3':x",
            "ADD LEAF",
            "ADD LEAF PEER 'leaf3'",
            "ADD LEAF 'h':1 PEER",
            "ADD LEAF 'h':1 PEER 'a' PEER 'b'",
            "ADD LEAF 'h':1 OTHER 'a'",
            "ADD LEAF @'h':1",
            "ADD LEAF root:pw@'h':1",
            "ADD LEAF root:'pw''h':1",
            "ADD LEAF 'h':1 STANDBY PEER 'b'",
            "ADD LEAF 'h':1 STANDBY 'a' STANDBY 'b'",
            "DROP LEAF h",
        ] {
            assert!(
                matches!(parsed(sql), Some(Err(e)) if e.contains("'host':port")),
                "{sql}"
            );
        }
        let to = |partitions: &[usize], address: &str| {
            Some(Ok(Statement::RebalanceTo {
                partitions: partitions.to_vec(),
                address: address.to_owned(),
            }))
        };
        assert_eq!(
            parsed("REBALANCE PARTITIONS 3 TO '10.0.0.3':5443"),
            to(&[3], "10.0.0.3:5443")
        );
        assert_eq!(
            parsed("rebalance partitions 1,2 , 1 to 'leaf3';"),
            to(&[1, 2], "leaf3:5432")
        );
        for sql in [
            "REBALANCE PARTITIONS TO 'leaf3'",
            "REBALANCE PARTITIONS x TO 'leaf3'",
            "REBALANCE PARTITIONS 1,,2 TO 'leaf3'",
            "REBALANCE PARTITIONS 1 TO leaf3",
            "REBALANCE PARTITIONS 1 TO",
        ] {
            assert!(
                matches!(parsed(sql), Some(Err(e)) if e.contains("n [, ...] TO")),
                "{sql}"
            );
        }
    }

    /// Parameters stand for quoted strings, wherever they are outside quotes, in their order or
    /// not, and a value's quotes are doubled, as a literal's are.
    #[test]
    fn parameters_are_bound_as_quoted_strings() {
        assert_eq!(parameters("REBALANCE PARTITIONS").unwrap(), 0);
        assert_eq!(parameters("ADD LEAF $2 PEER $1 WORKER '$3'").unwrap(), 2);
        assert_eq!(
            bind("ADD LEAF $2 PEER $1 WORKER '$3'", &["p:1", "a:2"]),
            "ADD LEAF 'a:2' PEER 'p:1' WORKER '$3'"
        );
        assert_eq!(bind("REMOVE LEAF $1:5443", &["h"]), "REMOVE LEAF 'h':5443");
        assert_eq!(
            bind("BACKUP db TO S3 $1", &["it's/x"]),
            "BACKUP db TO S3 'it''s/x'"
        );
        let Some(Ok(Statement::Backup(target))) = parse(&bind("BACKUP db TO S3 $1", &["it's/x"]))
        else {
            panic!("BACKUP with a bound location");
        };
        assert!(format!("{target:?}").contains(r#"bucket: "it's", path: "x""#));
        for sql in ["REMOVE LEAF $0", "REMOVE LEAF $65536"] {
            let e = parameters(sql).unwrap_err();
            assert_eq!(e.downcast_ref::<Refusal>().unwrap().code, "42P02", "{sql}");
        }
    }

    #[test]
    fn a_new_leaf_has_the_first_leafs_settings_at_its_own_address() {
        let dsn = "host=127.0.0.1 port=5441 user=postgres password=x dbname=strata";
        assert_eq!(
            with_address(dsn, "10.0.0.3:5443", None).unwrap(),
            "host=10.0.0.3 port=5443 user=postgres password=x dbname=strata"
        );
        // A peer DSN without a port, and hostaddr, which would win over host.
        assert_eq!(
            with_address(
                "hostaddr=10.0.0.1 host=leaf1 user=postgres",
                "leaf3:5432",
                None
            )
            .unwrap(),
            "host=leaf3 port=5432 user=postgres"
        );
        for dsn in [
            "postgres://postgres@leaf1/strata",
            "host=leaf1 password='a b'",
            "host = leaf1",
        ] {
            assert!(with_address(dsn, "leaf3:5432", None).is_err(), "{dsn}");
        }
        // ADD LEAF's account in place of the first leaf's, the password added if it has none.
        let account = |password: Option<&str>| Account {
            user: "app".to_owned(),
            password: password.map(str::to_owned),
        };
        let dsn = "host=leaf1 port=5441 user=postgres dbname=strata";
        assert_eq!(
            with_address(dsn, "leaf3:5432", Some(&account(Some("s3cret")))).unwrap(),
            "host=leaf3 port=5432 user=app password=s3cret dbname=strata"
        );
        assert_eq!(
            with_address(
                "host=leaf1 user=postgres",
                "leaf3:5432",
                Some(&account(None))
            )
            .unwrap(),
            "host=leaf3 port=5432 dbname=postgres user=app"
        );
        assert_eq!(
            with_address(
                &format!("{dsn} password=x"),
                "leaf3:5432",
                Some(&account(None))
            )
            .unwrap(),
            "host=leaf3 port=5432 user=app dbname=strata password=x"
        );
        for password in ["a b", "a'b", "a\\b", ""] {
            let e = with_address(dsn, "leaf3:5432", Some(&account(Some(password)))).unwrap_err();
            assert_eq!(
                e.downcast_ref::<Refusal>().unwrap().code,
                "0A000",
                "{password}"
            );
        }
    }

    // A third leaf added to two that host 8 partitions takes partitions until no leaf has two
    // more than another; every move takes one from a leaf with the most, so the leaves that
    // already balance stay as they are.
    #[test]
    fn a_new_leaf_takes_partitions_until_the_leaves_balance() {
        let map = [0, 1, 0, 1, 0, 1, 0, 1];
        let moves = plan(&map, &[false; 3]);
        assert_eq!(
            moves,
            [
                Move {
                    partition: 6,
                    from: 0,
                    to: 2
                },
                Move {
                    partition: 7,
                    from: 1,
                    to: 2
                },
            ]
        );
        assert!(plan(&map, &[false; 2]).is_empty());
        // A leaf that lost its partitions gets them back.
        assert_eq!(plan(&[0, 0, 0, 0], &[false; 2]).len(), 2);
    }

    // A removed leaf gives up every partition, each to the kept leaf with the fewest, and gets
    // none back even when it hosts the fewest: a later REBALANCE PARTITIONS must not refill it.
    #[test]
    fn a_removed_leaf_is_emptied_and_stays_empty() {
        let map = [0, 1, 0, 1, 0, 1, 2, 2];
        let moves = plan(&map, &[false, false, true]);
        assert_eq!(
            moves,
            [
                Move {
                    partition: 7,
                    from: 2,
                    to: 0
                },
                Move {
                    partition: 6,
                    from: 2,
                    to: 1
                },
            ]
        );
        let emptied = [0, 1, 0, 1, 0, 1, 1, 0];
        assert!(plan(&emptied, &[false, false, true]).is_empty());
        // The kept leaves balance among themselves.
        assert_eq!(
            plan(&[0, 0, 0, 1], &[false, false, true]),
            [Move {
                partition: 2,
                from: 0,
                to: 1
            }]
        );
        // Nothing is kept: nothing can move.
        assert!(plan(&map, &[true; 3]).is_empty());
    }
}
