//! strata aggregator: a Postgres-protocol front end over sharded Postgres leaves, with
//! columnstore segments in S3-compatible object storage.

mod access;
mod aggregate_limits;
mod anyvalue;
mod backup;
mod bits;
mod bpchar;
mod cache;
mod client_encoding;
mod clock;
mod cluster;
mod composite;
mod conversion;
mod coop;
mod copy;
mod cursor;
mod datefns;
mod datemath;
mod datetime;
mod ddl;
mod deadlock;
mod describe;
mod domains;
mod encodings;
mod enums;
mod extract;
mod fast;
mod filters;
mod flush;
mod format;
mod fromchar;
mod geo;
mod geo_ops;
mod ha;
mod hnsw;
mod inet;
mod infoschema;
mod intervals;
mod ivfflat;
mod jit;
mod join;
mod json;
mod jsonb;
mod jsonpath;
mod lateral;
mod literals;
mod login;
mod macaddr;
mod memory;
mod meta;
mod meta_ha;
mod money;
mod multidim;
mod multirange;
mod names;
mod nulls;
mod numeric;
mod numformat;
mod padding;
mod pgcatalog;
mod pgregex;
mod pgtypes;
mod pitr;
mod plancache;
mod prepare;
mod privileges;
mod procs;
mod pushdown;
mod range;
mod rebalance;
#[cfg(test)]
mod regressions;
mod relations;
mod resolution;
mod returning;
mod roles;
mod scan;
mod series;
mod server;
mod sessions;
mod settings;
#[allow(clippy::all, warnings)]
mod snowball;
mod sorts;
mod stats;
mod storage;
mod subquery;
mod sysrel;
mod table;
mod timetz;
mod timezone;
mod tochar;
mod tojson;
mod topk;
mod tsearch;
mod tsfns;
mod tsheadline;
mod tsparser;
mod tsrewrite;
mod txn;
mod types;
mod udt;
mod updatable;
mod variance;
mod vector;
mod widthbucket;
mod windows;
mod worker;
mod xml;
mod xmlbuild;
mod xmltree;
mod xpath;

use std::collections::{HashMap, HashSet};
use std::io::IsTerminal;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use datafusion::common::TableReference;
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::prelude::{SessionConfig, SessionContext};
use pgwire::tokio::{TlsAcceptor, process_socket};
use tokio::net::TcpListener;
use tokio_rustls::rustls::crypto::aws_lc_rs;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::server::WebPkiClientVerifier;
use tokio_rustls::rustls::{RootCertStore, ServerConfig};
use tracing::{info, warn};

use crate::cache::SegmentCache;
use crate::cluster::{Cluster, Leaf, Lease};
use crate::coop::YieldEverywhere;
use crate::ddl::Change;
use crate::flush::FlushConfig;
use crate::join::JoinPushdown;
use crate::memory::{QueryLimit, StreamMemory};
use crate::meta::{AddedLeaf, Definitions, Ids, Meta};
use crate::pushdown::AggregatePushdown;
use crate::sessions::Sessions;
use crate::settings::Timeouts;
use crate::storage::{S3Config, Storage};
use crate::table::DistributedTable;
use crate::topk::TopKPushdown;
use crate::txn::Coordinator;
use crate::types::{NormalizeFloatLiterals, RoundIntCasts, TableDef, ViewDef};
use crate::worker::{Local, WorkerConfig};

// glibc's malloc took some 30% of a point SELECT's CPU in the aggregator, much of it on the lock
// of another thread's arena: tokio moves a query's tasks between worker threads, which then free
// what another allocated (T14).
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

// The mimalloc crate does not expose its options, and libmimalloc-sys declares them only behind a
// feature that needs another crate. mimalloc keeps the option numbers stable: retired options keep
// their place as `mi_option_deprecated_*` (include/mimalloc.h).
unsafe extern "C" {
    fn mi_option_set(option: std::ffi::c_int, value: std::ffi::c_long);
}
const MI_OPTION_PURGE_DELAY: std::ffi::c_int = 15;

/// The tables and views registered in State::ctx.
#[derive(Default)]
struct Catalog {
    /// The incarnation of each table.
    tables: HashMap<String, i64>,
    /// In the order they were created.
    views: Vec<ViewDef>,
}

pub struct State {
    pub ctx: SessionContext,
    pub cluster: Arc<Cluster>,
    pub storage: Arc<Storage>,
    pub meta: Meta,
    pub coordinator: Arc<Coordinator>,
    pub sessions: Arc<Sessions>,
    ids: Arc<Ids>,
    /// How long a segment file nothing lists outlives its upload (FlushConfig::keep), which a
    /// RESTORE must commit within (backup.rs).
    pub gc_grace: Duration,
    /// What is registered in `ctx`. Held while the catalog changes, so views of meta apply in the
    /// order they were read.
    catalog: tokio::sync::Mutex<Catalog>,
    /// Counts the changes to the tables in `ctx`: a prepared SELECT keeps its plan while this stays
    /// the same (server.rs, CachedPlan). The partition map is not part of a logical plan.
    catalog_version: AtomicU64,
    pub plans: plancache::PlanCache,
    /// Held while leaves ADD LEAF added are connected, each once.
    leaves_sync: tokio::sync::Mutex<()>,
}

impl State {
    /// The one database there is (STRATA_DATABASE): the default catalog's name.
    pub fn database(&self) -> String {
        self.ctx
            .copied_config()
            .options()
            .catalog
            .default_catalog
            .clone()
    }

    /// With the roles' changes: a plan that reads pg_roles holds them (roles.rs).
    pub fn catalog_version(&self) -> u64 {
        self.catalog_version.load(Ordering::Acquire) + roles::version()
    }

    pub fn catalog_changed(&self) {
        self.catalog_version.fetch_add(1, Ordering::AcqRel);
    }

    /// The `created` of each view, its oid's part (relations.rs).
    pub async fn view_created(&self) -> HashMap<String, i64> {
        let catalog = self.catalog.lock().await;
        (catalog.views.iter())
            .map(|v| (v.name.clone(), v.created))
            .collect()
    }

    /// The view `name` as this aggregator has it registered.
    pub async fn view_def(&self, name: &str) -> Option<ViewDef> {
        let catalog = self.catalog.lock().await;
        catalog.views.iter().find(|v| v.name == name).cloned()
    }

    /// Makes the catalog what meta holds: tables created through other aggregators appear,
    /// dropped ones go, and a table dropped and created again gets its new definition (D16).
    /// Returns the definitions.
    pub async fn sync_catalog(&self) -> Result<Arc<Definitions>> {
        let mut catalog = self.catalog.lock().await;
        let loaded = self.meta.load_catalog().await?;
        let (defs, views) = &*loaded;
        let version = self.catalog_version();
        let names: HashSet<&str> = defs.iter().map(|d| d.name.as_str()).collect();
        let gone: Vec<String> = catalog
            .tables
            .keys()
            .filter(|name| !names.contains(name.as_str()))
            .cloned()
            .collect();
        for name in gone {
            catalog.tables.remove(&name);
            self.ctx.deregister_table(TableReference::bare(name))?;
            self.catalog_changed();
        }
        for def in defs {
            self.put(&mut catalog, def)?;
        }
        if self.catalog_version() != version || catalog.views != *views {
            self.build_views(&mut catalog, views.clone()).await;
        }
        Ok(loaded)
    }

    /// Routes partitions as meta's map does now: a rebalance moved one (D26), or SPLIT PARTITIONS
    /// split one (D37).
    pub async fn sync_map(&self) -> Result<()> {
        // First: a partition may have moved to a leaf added since.
        self.sync_leaves().await?;
        let dsns: Vec<String> = self.cluster.all_leaves().map(|l| l.dsn.clone()).collect();
        self.cluster.set_map(self.meta.load_map(&dsns).await?);
        Ok(())
    }

    /// Connects to the leaves ADD LEAF added through any aggregator since this one last looked
    /// (D53). Those it does not know of it neither routes to, nor resolves, nor collects the
    /// segment files of: GC would delete the files only they reference (flush.rs).
    pub async fn sync_leaves(&self) -> Result<()> {
        let _syncing = self.leaves_sync.lock().await;
        let mut paired = false;
        for added in self.meta.added_leaves().await? {
            if self.cluster.all_leaves().any(|l| l.dsn == added.dsn) {
                continue;
            }
            let worker = added_worker(&added, self.cluster.has_workers())?;
            let standby = ha::paired(&self.meta).await?.contains(&added.dsn);
            let leaf = Leaf::connect(&added.dsn, &added.peer, worker, standby)?;
            info!(
                leaf = &*leaf.pool.name(),
                "connected to a leaf ADD LEAF added"
            );
            self.cluster.leaves.push(leaf);
            paired |= standby;
        }
        // Its lease from the start, as at boot, not from the next HA pass: until then its pools
        // would hand out no connection.
        if paired {
            ha::start(&self.cluster, &self.meta).await?;
        }
        let dropped = self.meta.dropped_leaves().await?;
        for leaf in self.cluster.all_leaves() {
            leaf.set_dropped(dropped.contains(&leaf.dsn));
        }
        Ok(())
    }

    /// Publishes what a DDL statement, or a block's COMMIT, changed in the catalog, all at once:
    /// the views are built again once, over the tables as the last change leaves them. Built after
    /// each change, a view would fail to plan between two of them, as when a rename removes the
    /// table before the view that reads it under its new name comes (D64).
    pub async fn catalog_apply(&self, changes: Vec<Change>) -> Result<()> {
        let auth = changes.iter().any(|c| matches!(c, Change::Auth(_)));
        self.apply_tables(changes).await?;
        if auth {
            self.sessions.auth_changed().await;
        }
        Ok(())
    }

    async fn apply_tables(&self, changes: Vec<Change>) -> Result<()> {
        let mut catalog = self.catalog.lock().await;
        // Out of the way first: a table may take a dropped view's name.
        let mut views = std::mem::take(&mut catalog.views);
        for view in &views {
            let _ = self
                .ctx
                .deregister_table(TableReference::bare(view.name.clone()));
        }
        for change in changes {
            match change {
                Change::Put(table) => self.put(&mut catalog, &table.def)?,
                Change::View(view, _) => match views.iter_mut().find(|v| v.name == view.name) {
                    Some(old) => *old = view,
                    None => views.push(view),
                },
                Change::Remove(name) => {
                    if catalog.tables.remove(&name).is_some() {
                        self.ctx
                            .deregister_table(TableReference::bare(name.clone()))?;
                        self.catalog_changed();
                    }
                    views.retain(|v| v.name != name);
                }
                Change::Auth(_) => {}
            }
        }
        self.build_views(&mut catalog, views).await;
        Ok(())
    }

    /// Registers `views` anew, over the tables registered now: a view's plan holds the providers
    /// of the tables it read when it was built. One whose query no longer plans (D63 keeps
    /// what it reads from being dropped, so a bug) is left out, with a warning.
    async fn build_views(&self, catalog: &mut Catalog, views: Vec<ViewDef>) {
        for old in std::mem::take(&mut catalog.views) {
            let _ = self.ctx.deregister_table(TableReference::bare(old.name));
        }
        let state = self.ctx.state();
        // Created first, read first; a replaced view may read a newer one, so in rounds.
        let mut pending = views.clone();
        while !pending.is_empty() {
            let before = pending.len();
            let mut later = Vec::new();
            for view in pending {
                let ready = view.depends.iter().all(|d| {
                    catalog.tables.contains_key(d) || catalog.views.iter().any(|v| v.name == *d)
                });
                if !ready {
                    later.push(view);
                    continue;
                }
                match ddl::view_provider(&state, &view).await {
                    Ok(provider) => {
                        let name = TableReference::bare(view.name.clone());
                        if let Err(e) = self.ctx.register_table(name, provider) {
                            warn!(view = view.name, error = %e, "view not registered");
                        } else {
                            catalog.views.push(view);
                        }
                    }
                    Err(e) => warn!(
                        view = view.name,
                        error = format!("{e:#}"),
                        "view does not plan"
                    ),
                }
            }
            if later.len() == before {
                for view in later {
                    warn!(view = view.name, "view reads what does not exist");
                }
                break;
            }
            pending = later;
        }
        // The views as meta holds them, so the next sync compares like with like.
        catalog.views = views;
        self.catalog_changed();
    }

    fn put(&self, catalog: &mut Catalog, def: &TableDef) -> Result<()> {
        if catalog.tables.get(&def.name) == Some(&def.incarnation) {
            return Ok(());
        }
        let name = def.name.clone();
        // Bare: a &str would be read as SQL, folding a quoted name's case.
        if catalog
            .tables
            .insert(name.clone(), def.incarnation)
            .is_some()
        {
            self.ctx
                .deregister_table(TableReference::bare(name.clone()))?;
        }
        self.ctx
            .register_table(TableReference::bare(name), self.provider(def.clone())?)?;
        self.catalog_changed();
        Ok(())
    }

    /// The table provider of `def`: the catalog's, or a block's own until it commits (D58).
    pub fn provider(&self, def: TableDef) -> Result<Arc<DistributedTable>> {
        Ok(Arc::new(DistributedTable::new(
            &self.ctx,
            def,
            self.cluster.clone(),
            self.storage.clone(),
            self.coordinator.clone(),
            self.ids.clone(),
        )?))
    }
}

struct Config {
    meta: String,
    /// Meta's standby (D56); none without STRATA_META_STANDBY.
    meta_standby: Option<String>,
    leaves: Vec<String>,
    /// How the leaves reach each other, in the order of `leaves`.
    peers: Vec<String>,
    /// The worker beside each leaf, in the order of `leaves`, as host:port; none without
    /// STRATA_WORKERS (D50).
    workers: Vec<String>,
    /// Each leaf's standby and how the other leaves reach it, in the order of `leaves`; none
    /// without STRATA_LEAF_STANDBYS (D54).
    standbys: Vec<(String, String)>,
    partitions: usize,
    listen: String,
    /// The one database clients connect to (STRATA_DATABASE, default postgres): the default
    /// catalog's name, which current_database() and pg_database give.
    database: String,
    s3: S3Config,
    flush: FlushConfig,
    /// Of automatic milestones, made only with STRATA_PITR_RETENTION_MS set; zero for none.
    milestone_interval: Duration,
    /// How often to look for the replication moves cut off left behind (rebalance.rs).
    move_cleanup_interval: Duration,
    query_memory_mb: usize,
    /// The most of `query_memory_mb` one statement may hold, in percent.
    query_memory_percent: usize,
    stream_memory_mb: usize,
    /// Compile filters, projections and aggregate arguments (jit.rs); off to compare.
    jit: bool,
    /// The directory and its size in MB.
    segment_cache: Option<(PathBuf, usize)>,
    /// PEM files of the certificate chain and its key.
    tls: Option<(String, String)>,
    /// PEM file of the CAs a client certificate is verified against; clients without one are
    /// still served, as by a Postgres with ssl_ca_file.
    tls_ca: Option<String>,
    /// Refuse plaintext connections.
    tls_required: bool,
    auth: login::Method,
    timeouts: Timeouts,
}

/// The worker of a leaf ADD LEAF added, for an aggregator with workers or without: all leaves
/// have one or none do.
fn added_worker(leaf: &AddedLeaf, workers: bool) -> Result<Option<&str>> {
    match (&leaf.worker, workers) {
        (Some(worker), true) => Ok(Some(worker)),
        (None, true) => bail!(
            "leaf `{}` was added by ADD LEAF without a WORKER, but this aggregator runs with \
             STRATA_WORKERS",
            leaf.dsn
        ),
        (_, false) => Ok(None),
    }
}

fn required(name: &str) -> Result<String> {
    std::env::var(name).with_context(|| format!("{name} is not set"))
}

fn optional<T: FromStr>(name: &str, default: T) -> Result<T>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match std::env::var(name) {
        Ok(v) => v.parse().with_context(|| format!("{name}=`{v}`")),
        Err(_) => Ok(default),
    }
}

impl Config {
    fn from_env() -> Result<Self> {
        let leaves: Vec<String> = required("STRATA_LEAVES")?
            .split(',')
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .collect();
        ensure!(!leaves.is_empty(), "STRATA_LEAVES lists no leaf");
        let peers = match std::env::var("STRATA_LEAF_PEERS") {
            Ok(peers) => {
                let peers: Vec<String> = peers.split(',').map(|s| s.trim().to_owned()).collect();
                ensure!(
                    peers.len() == leaves.len(),
                    "STRATA_LEAF_PEERS lists {} leaves, STRATA_LEAVES {}",
                    peers.len(),
                    leaves.len()
                );
                peers
            }
            Err(_) => leaves.clone(),
        };
        // Empty is none, as unset is.
        let workers = match std::env::var("STRATA_WORKERS") {
            Ok(workers) if !workers.trim().is_empty() => {
                let workers: Vec<String> =
                    workers.split(',').map(|s| s.trim().to_owned()).collect();
                ensure!(
                    workers.len() == leaves.len(),
                    "STRATA_WORKERS lists {} workers, STRATA_LEAVES {} leaves: each leaf has one",
                    workers.len(),
                    leaves.len()
                );
                workers
            }
            _ => Vec::new(),
        };
        let standbys = match std::env::var("STRATA_LEAF_STANDBYS") {
            Ok(standbys) if !standbys.trim().is_empty() => {
                let standbys: Vec<String> =
                    standbys.split(',').map(|s| s.trim().to_owned()).collect();
                ensure!(
                    standbys.len() == leaves.len(),
                    "STRATA_LEAF_STANDBYS lists {} standbys, STRATA_LEAVES {} leaves: each leaf \
                     has one",
                    standbys.len(),
                    leaves.len()
                );
                let peers = match std::env::var("STRATA_LEAF_STANDBY_PEERS") {
                    Ok(peers) => {
                        let peers: Vec<String> =
                            peers.split(',').map(|s| s.trim().to_owned()).collect();
                        ensure!(
                            peers.len() == standbys.len(),
                            "STRATA_LEAF_STANDBY_PEERS lists {} standbys, STRATA_LEAF_STANDBYS {}",
                            peers.len(),
                            standbys.len()
                        );
                        peers
                    }
                    Err(_) => standbys.clone(),
                };
                standbys.into_iter().zip(peers).collect()
            }
            _ => Vec::new(),
        };
        let partitions = optional("STRATA_PARTITIONS", 8)?;
        ensure!(
            partitions >= leaves.len(),
            "STRATA_PARTITIONS must be at least the number of leaves"
        );
        let flush = FlushConfig {
            rows: optional("STRATA_FLUSH_ROWS", 100_000)?,
            interval: Duration::from_millis(optional("STRATA_FLUSH_INTERVAL_MS", 1_000)?),
            gc_grace: Duration::from_millis(optional("STRATA_GC_GRACE_MS", 600_000)?),
            compact_interval: Duration::from_millis(optional(
                "STRATA_COMPACT_INTERVAL_MS",
                10_000,
            )?),
            pitr_retention: Duration::from_millis(optional("STRATA_PITR_RETENTION_MS", 0)?),
        };
        let milestone_interval =
            Duration::from_millis(optional("STRATA_MILESTONE_INTERVAL_MS", 60_000)?);
        ensure!(flush.rows > 0, "STRATA_FLUSH_ROWS must be positive");
        let query_memory_mb = query_memory_mb()?;
        // As SingleStore's default resource pool: one query may take the whole pool.
        let query_memory_percent = optional("STRATA_QUERY_MEMORY_PERCENT", 100)?;
        ensure!(
            (1..=100).contains(&query_memory_percent),
            "STRATA_QUERY_MEMORY_PERCENT must be 1 to 100"
        );
        let stream_memory_mb = stream_memory_mb()?;
        let jit = optional("STRATA_JIT", true)?;
        let listen = optional("STRATA_LISTEN", "127.0.0.1:5433".to_owned())?;
        let segment_cache = segment_cache(&listen)?;
        let tls = match (
            std::env::var("STRATA_TLS_CERT"),
            std::env::var("STRATA_TLS_KEY"),
        ) {
            (Ok(cert), Ok(key)) => Some((cert, key)),
            (Err(_), Err(_)) => None,
            _ => bail!("set both STRATA_TLS_CERT and STRATA_TLS_KEY, or neither"),
        };
        let tls_ca = std::env::var("STRATA_TLS_CA").ok();
        let auth = optional("STRATA_AUTH", login::Method::Trust)?;
        // A certificate is only seen through TLS, as Postgres's cert method is hostssl's only.
        let tls_required = optional("STRATA_TLS_REQUIRED", false)? || auth == login::Method::Cert;
        ensure!(
            tls.is_some() || (tls_ca.is_none() && !tls_required),
            "STRATA_TLS_CA, STRATA_TLS_REQUIRED and STRATA_AUTH=cert need STRATA_TLS_CERT"
        );
        ensure!(
            auth != login::Method::Cert || tls_ca.is_some(),
            "STRATA_AUTH=cert needs STRATA_TLS_CA"
        );
        let defaults = Timeouts::default();
        let timeouts = Timeouts {
            lock: Duration::from_millis(optional(
                "STRATA_LOCK_TIMEOUT_MS",
                defaults.lock.as_millis() as u64,
            )?),
            idle_in_transaction: Duration::from_millis(optional(
                "STRATA_IDLE_IN_TRANSACTION_TIMEOUT_MS",
                defaults.idle_in_transaction.as_millis() as u64,
            )?),
        };
        Ok(Self {
            meta: required("STRATA_META")?,
            meta_standby: std::env::var("STRATA_META_STANDBY")
                .ok()
                .filter(|s| !s.trim().is_empty()),
            peers,
            leaves,
            workers,
            standbys,
            partitions,
            listen,
            database: optional("STRATA_DATABASE", "postgres".to_owned())?,
            s3: s3_config()?,
            flush,
            milestone_interval,
            move_cleanup_interval: Duration::from_millis(optional(
                "STRATA_MOVE_CLEANUP_INTERVAL_MS",
                60_000,
            )?),
            query_memory_mb,
            query_memory_percent,
            stream_memory_mb,
            jit,
            segment_cache,
            tls,
            tls_ca,
            tls_required,
            auth,
            timeouts,
        })
    }
}

fn s3_config() -> Result<S3Config> {
    Ok(S3Config {
        endpoint: required("STRATA_S3_ENDPOINT")?,
        bucket: required("STRATA_S3_BUCKET")?,
        region: optional("STRATA_S3_REGION", "us-east-1".to_owned())?,
        access_key: required("STRATA_S3_ACCESS_KEY")?,
        secret_key: required("STRATA_S3_SECRET_KEY")?,
    })
}

fn stream_memory_mb() -> Result<usize> {
    let mb = optional("STRATA_STREAM_MEMORY_MB", 512)?;
    ensure!(
        mb << 20 >= flush::SEGMENT_BYTES,
        "STRATA_STREAM_MEMORY_MB must hold a segment file ({} MB)",
        flush::SEGMENT_BYTES >> 20
    );
    Ok(mb)
}

fn query_memory_mb() -> Result<usize> {
    let mb = optional("STRATA_QUERY_MEMORY_MB", 2048)?;
    ensure!(mb > 0, "STRATA_QUERY_MEMORY_MB must be positive");
    Ok(mb)
}

/// On unless turned off, as SingleStore's blob cache is: without it every scan of a segment
/// downloads it again.
fn segment_cache(listen: &str) -> Result<Option<(PathBuf, usize)>> {
    Ok(
        match (
            std::env::var("STRATA_SEGMENT_CACHE_DIR"),
            optional("STRATA_SEGMENT_CACHE_MB", 10_240)?,
        ) {
            (Err(_), 0) => None,
            (Ok(_), 0) => bail!(
                "STRATA_SEGMENT_CACHE_DIR is set, but STRATA_SEGMENT_CACHE_MB=0 turns the cache off"
            ),
            (dir, mb) => {
                ensure!(
                    mb << 20 >= flush::SEGMENT_BYTES,
                    "STRATA_SEGMENT_CACHE_MB must hold a segment file ({} MB), or be 0",
                    flush::SEGMENT_BYTES >> 20
                );
                let dir = match dir {
                    Ok(dir) => PathBuf::from(dir),
                    Err(_) => default_cache_dir(listen)?,
                };
                Some((dir, mb))
            }
        },
    )
}

/// The functions statements may call, which a worker evaluates too (D50).
fn install_functions(ctx: &SessionContext) -> Result<()> {
    // First: it rebuilds the state twice to set the type planner (types.rs, PgTypePlanner, and
    // the pg_catalog crate's), registering every function again in hash order, which would pick
    // between a replacement registered before it and DataFusion's original still under an alias.
    pgcatalog::install(ctx)?;
    ctx.register_udf(types::pg_round().as_ref().clone());
    ctx.register_udf(types::array_rint().as_ref().clone());
    ctx.register_udf(settings::current_setting());
    ctx.register_udf(timezone::strata_text().as_ref().clone());
    ctx.register_udf(types::float_key().as_ref().clone());
    ctx.register_udf(intervals::interval_key().as_ref().clone());
    ctx.register_udf(bpchar::bpchar_key().as_ref().clone());
    for back in [false, true] {
        ctx.register_udf(intervals::interval_order(back).as_ref().clone());
    }
    ctx.register_udf(timezone::now());
    ctx.register_udf(extract::extract());
    // In place of DataFusion's.
    ctx.register_udf(extract::date_part());
    // In place of DataFusion's.
    ctx.register_udf(datefns::date_trunc());
    ctx.register_udf(datefns::to_timestamp());
    ctx.register_udf(fromchar::to_date());
    ctx.register_udf(datefns::timezone());
    ctx.register_udf(datefns::age());
    ctx.register_udf(datefns::overlaps());
    // In place of DataFusion's, with its alias date_format, which Postgres lacks.
    ctx.deregister_udf("to_char");
    ctx.register_udf(tochar::to_char());
    ctx.register_udf(numformat::to_number());
    ctx.register_udf(numformat::numeric_to_char());
    ctx.register_udf(resolution::argtypes());
    ctx.register_udf(resolution::condition_udf());
    ctx.register_udf(resolution::unknown_item_udf());
    ctx.register_udf(resolution::common_type_udf());
    ctx.register_udf(resolution::assignment_udf());
    ctx.register_udf(resolution::subscript_udf());
    ctx.register_udf(resolution::comparison_udf());
    ctx.register_udf(resolution::cast_udf());
    ctx.register_udf(resolution::sort_group_udf());
    ctx.register_udf(resolution::function_udf());
    ctx.register_udf(resolution::limit_udf());
    ctx.register_udf(resolution::collate_udf());
    ctx.register_udf(resolution::collation_for_udf());
    ctx.register_udf(resolution::fetch_ties_udf());
    ctx.register_udf(widthbucket::udf());
    for udf in nulls::udfs() {
        ctx.register_udf(udf);
    }
    ctx.register_udf(format::udf());
    for udf in format::quote_udfs() {
        ctx.register_udf(udf);
    }
    ctx.register_udf(multidim::slice_udf());
    ctx.register_udf(multidim::element_udf());
    ctx.register_udf(multidim::assign_udf());
    ctx.register_udf(multidim::flatten_udf());
    ctx.register_udf(multidim::cat_udf());
    ctx.register_udf(multidim::arrays_udf());
    // Without DataFusion's aliases list_dims and list_ndims, which Postgres lacks.
    ctx.deregister_udf("array_dims");
    ctx.register_udf(multidim::dims_udf());
    ctx.deregister_udf("array_ndims");
    ctx.register_udf(multidim::ndims_udf());
    let joined = datafusion::execution::FunctionRegistry::udf(ctx, "array_to_string")?;
    ctx.deregister_udf("array_to_string");
    ctx.register_udf(pgtypes::array_to_string(joined));
    for name in multidim::ARRAY_FUNCTIONS {
        let inner = datafusion::execution::FunctionRegistry::udf(ctx, name)?;
        ctx.deregister_udf(name);
        ctx.register_udf(multidim::array_function(inner));
    }
    ctx.register_udaf(resolution::argtypes_agg());
    ctx.register_udaf(subquery::single_udaf());
    ctx.register_udaf(anyvalue::udaf());
    // In place of DataFusion's, under Postgres's names (variance, stddev too). DataFusion's var
    // and var_population, left registered, would claim var_samp and var_pop as their aliases.
    ctx.deregister_udaf("var");
    ctx.deregister_udaf("var_pop");
    for udaf in variance::udafs() {
        ctx.register_udaf(udaf);
    }
    // Postgres's every is bool_and under the SQL standard's name.
    ctx.register_udaf(
        datafusion::logical_expr::AggregateUDF::clone(
            &datafusion::functions_aggregate::bool_and_or::bool_and_udaf(),
        )
        .with_aliases(["every"]),
    );
    for udf in datefns::justify()
        .into_iter()
        .chain(datefns::make())
        .chain(clock::functions())
    {
        // make_date and make_time, current_timestamp and current_time in place of DataFusion's.
        ctx.register_udf(udf);
    }
    // First of the operators: the others' would plan a geometric `#`, `<<`, `-` or `<->` as
    // theirs (bits.rs, datemath.rs, vector.rs).
    geo_ops::install_operators(ctx)?;
    // Before inet's, bits' and numeric's, which would take a range's `<<`, `&&` or `+` as theirs.
    range::install_operators(ctx)?;
    inet::install(ctx)?;
    // Before datemath's operators, which would refuse a timetz's `+` and `-` as of no time it has.
    timetz::install_operators(ctx)?;
    datemath::install(ctx)?;
    pgregex::install(ctx)?;
    // After pgcatalog's, whose pg_backend_pid is the aggregator's process id.
    for udf in settings::identity() {
        ctx.register_udf(udf);
    }
    json::install(ctx)?;
    tojson::install(ctx)?;
    vector::install(ctx)?;
    pgtypes::install(ctx)?;
    // Before numeric's operators, which would plan `m / 1.5` as a numeric's.
    money::install_operators(ctx)?;
    // After pg_round, which its round takes other arguments to.
    numeric::install(ctx)?;
    // After numeric's trunc, which its trunc takes other arguments to.
    macaddr::install(ctx)?;
    // After pgtypes's octet_length, which its octet_length takes other arguments to.
    bits::install(ctx)?;
    padding::install(ctx)?;
    // After numeric's sum, min and max, which its aggregates take other arguments to.
    money::install(ctx)?;
    timetz::install(ctx);
    xml::install(ctx);
    geo::install(ctx);
    // After pgtypes's length, which its length takes other arguments to.
    geo_ops::install(ctx)?;
    tsfns::install(ctx)?;
    range::install(ctx)?;
    xmlbuild::install(ctx);
    xpath::install(ctx);
    enums::install(ctx);
    // generate_series in FROM is a Series node (series.rs), in a select list this list of its
    // values, both in place of DataFusion's.
    ctx.deregister_udtf("generate_series");
    // DataFusion's range, which Postgres has no function of (resolution.rs DATAFUSION_ONLY for
    // its scalar one); nothing of strata's reads it.
    ctx.deregister_udtf("range");
    ctx.register_udf(series::function());
    ctx.register_udf(series::value());
    // Its query planner, series::Planner, is the state builder's. A state rebuilt from this one
    // registers every function again in hash order: each name must be its function's alone
    // (every_name_is_its_function), which no rebuild here hides.
    ctx.register_relation_planner(Arc::new(series::Relations::new(&ctx.state())))?;
    Ok(())
}

/// The user's cache directory, not the temporary one: on many systems /tmp is memory, and the cache
/// holds up to STRATA_SEGMENT_CACHE_MB. Named after the listen address, since aggregators on one
/// host each need a directory of their own (cache.rs).
fn default_cache_dir(listen: &str) -> Result<PathBuf> {
    let base = match (std::env::var_os("XDG_CACHE_HOME"), std::env::var_os("HOME")) {
        (Some(xdg), _) if !xdg.is_empty() => PathBuf::from(xdg),
        (_, Some(home)) if !home.is_empty() => PathBuf::from(home).join(".cache"),
        _ => bail!(
            "neither XDG_CACHE_HOME nor HOME is set: set STRATA_SEGMENT_CACHE_DIR, or \
             STRATA_SEGMENT_CACHE_MB=0 to run without the segment cache"
        ),
    };
    let name: String = listen
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '.' {
                c
            } else {
                '-'
            }
        })
        .collect();
    Ok(base.join("strata").join(format!("segments-{name}")))
}

/// Clients that ask for TLS get it, and the others are served in plaintext unless
/// STRATA_TLS_REQUIRED (login.rs). With `ca`, a client certificate is asked for and verified.
fn tls_acceptor(cert: &str, key: &str, ca: Option<&str>) -> Result<TlsAcceptor> {
    let chain = CertificateDer::pem_file_iter(cert)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .with_context(|| format!("STRATA_TLS_CERT: read {cert}"))?;
    let key =
        PrivateKeyDer::from_pem_file(key).with_context(|| format!("STRATA_TLS_KEY: read {key}"))?;
    // Both of rustls's crypto providers are compiled in (the dependencies ask for one each), so
    // it cannot pick a default by itself.
    let provider = Arc::new(aws_lc_rs::default_provider());
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()?;
    let builder = match ca {
        Some(ca) => {
            let mut roots = RootCertStore::empty();
            for c in CertificateDer::pem_file_iter(ca)
                .and_then(Iterator::collect::<Result<Vec<_>, _>>)
                .with_context(|| format!("STRATA_TLS_CA: read {ca}"))?
            {
                roots.add(c).context("STRATA_TLS_CA")?;
            }
            // Whether a client must have one is the login method's (login.rs), as in Postgres.
            let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .allow_unauthenticated()
                .build()
                .context("STRATA_TLS_CA")?;
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    };
    let mut config = builder
        .with_single_cert(chain, key)
        .context("STRATA_TLS_CERT and STRATA_TLS_KEY")?;
    // Postgres 17 clients negotiating TLS directly (sslnegotiation=direct) require it.
    config.alpn_protocols = vec![b"postgresql".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(config)))
}

fn main() -> Result<()> {
    // mimalloc holds freed memory for a second before returning it (purge_delay): T8's columnstore
    // scan peaked at 340 MB, past its 320 MB bound, and at 297 MB returning it at once, which cost
    // no throughput measurable in T14's OLTP. Set before the runtime starts its threads.
    unsafe { mi_option_set(MI_OPTION_PURGE_DELAY, 0) };
    // A statement's future nests the handler, the transaction block, planning and the scans; a
    // debug build's futures are several times a release build's, and overflowed tokio's 2 MiB
    // stacks now and then (sql suite, the JIT checks). An expression nested as deep as the parser
    // allows (ddl::RECURSION_LIMIT) is cloned recursively, a few KiB a level in a debug build:
    // 8 MiB overflowed at 450 levels, and 32 MiB, once a statement's notices scope (D180) grew
    // the frames below planning, between 850 and 900 parentheses (about 37 KiB a level). Only
    // touched pages cost memory.
    // sqlparser's and DataFusion's #[recursive] walks go on in a new segment of stack when less
    // than the red zone is left, and whatever they call that is not #[recursive] (derived Clone,
    // Display, Hash of an expression) runs in what is left of it. With the 128 KiB default,
    // prepared `SELECT 1 + 1 + …` of 900 terms overflowed 64 MiB at about 330 levels of
    // sqlparser's Visit (188 KiB a level in a debug build), never having grown; with 1 MiB and
    // 2 MiB segments, 900 `::int8` overflowed a segment cloning their DataFusion Expr in
    // sql_cast_to_expr: every time on 40 MiB threads, now and then on 64 MiB ones (the whole sql
    // suite, never query_semantics alone), where the walks only just fit. On 16 MiB threads, where
    // segments are always used, the long chains needed more than 4 MiB and passed with 8 MiB
    // (query_semantics's, 900 levels each). Chains as long as Postgres's (ddl::CHAIN_LIMIT, 4224
    // terms) clone their sqlparser expression at about 8 KiB a level, 34 MiB: on 16 MiB threads
    // that overflowed outside any walk (plancache::parameterize), and within one it needs the
    // red zone of 48 MiB; 64 MiB threads ran 4224 terms of int and numeric +, 4224 `::int8` and
    // 990 `::int8` under 4223 `+`. A segment larger than the red zone: one smaller would be short
    // of it already, and every call would allocate another.
    recursive::set_minimum_stack_size(48 << 20);
    recursive::set_stack_allocation_size(96 << 20);
    // STRATA_THREAD_STACK_MB: the sql suite's long chains run on an aggregator of 16 MiB, where
    // the walks always need segments, so that what the red zone guarantees is tested every run.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(optional("STRATA_THREAD_STACK_MB", 64usize)? << 20)
        .build()?;
    match std::env::args().nth(1).as_deref() {
        None => {
            server::trace_notices();
            runtime.block_on(run())
        }
        Some("worker") => runtime.block_on(run_worker()),
        Some(other) => bail!("unknown command `{other}`: run `strata`, or `strata worker`"),
    }
}

/// A leaf worker (worker.rs): S3 and a segment cache, no leaf or meta.
async fn run_worker() -> Result<()> {
    tracing_subscriber::fmt()
        .with_ansi(std::io::stdout().is_terminal())
        .init();
    let listen = optional("STRATA_WORKER_LISTEN", "127.0.0.1:5450".to_owned())?;
    let config = WorkerConfig {
        s3: s3_config()?,
        segment_cache: segment_cache(&listen)?,
        stream_memory_mb: stream_memory_mb()?,
        query_memory_mb: query_memory_mb()?,
        jit: optional("STRATA_JIT", true)?,
        listen,
    };
    let cache = match &config.segment_cache {
        Some((dir, mb)) => Some(SegmentCache::open(dir, *mb)?),
        None => None,
    };
    let storage = Storage::connect(&config.s3, cache).await?;
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(config.query_memory_mb << 20)))
        .build_arc()?;
    let state = worker_state(runtime, config.jit)?;
    worker::serve(config, state, storage).await
}

/// How a worker plans what the aggregator asks of it; also the aggregator's, reading in place of
/// a worker it cannot reach (D55).
fn worker_state(runtime: Arc<RuntimeEnv>, jit: bool) -> Result<SessionState> {
    // One partition per request: the aggregator sends a request per partition read, at once.
    let session = SessionConfig::new().with_target_partitions(1);
    let mut builder = SessionStateBuilder::new()
        .with_config(session)
        .with_runtime_env(runtime)
        .with_default_features()
        .with_physical_optimizer_rule(Arc::new(YieldEverywhere))
        .with_physical_optimizer_rule(Arc::new(filters::QualOrder))
        .with_query_planner(Arc::new(series::Planner));
    if jit {
        builder = builder.with_physical_optimizer_rule(Arc::new(jit::Compile));
    }
    builder = builder.with_physical_optimizer_rule(Arc::new(filters::Quals));
    let ctx = SessionContext::new_with_state(builder.build());
    install_functions(&ctx)?;
    Ok(ctx.state())
}

async fn run() -> Result<()> {
    tracing_subscriber::fmt()
        .with_ansi(std::io::stdout().is_terminal())
        .init();
    let config = Config::from_env()?;
    settings::set_timeouts(config.timeouts)?;
    let tls = match &config.tls {
        Some((cert, key)) => Some(tls_acceptor(cert, key, config.tls_ca.as_deref())?),
        None => None,
    };
    let certificate = match &config.tls {
        Some((cert, _)) => Some(std::fs::read(cert).with_context(|| format!("read {cert}"))?),
        None => None,
    };
    let login = Arc::new(login::Login::new(
        config.auth,
        config.tls_required,
        certificate.as_deref(),
    )?);
    // Before the cluster: a directory another aggregator uses is refused at once.
    let cache = match &config.segment_cache {
        Some((dir, mb)) => Some(SegmentCache::open(dir, *mb)?),
        None => None,
    };

    // Each leaf of STRATA_LEAVES witnesses meta's pair (D56), at its standby too once a failover
    // made that the primary.
    let witnesses: Vec<Vec<String>> = config
        .leaves
        .iter()
        .enumerate()
        .map(|(i, dsn)| {
            let mut nodes = vec![dsn.clone()];
            nodes.extend(config.standbys.get(i).map(|(standby, _)| standby.clone()));
            nodes
        })
        .collect();
    let meta = match &config.meta_standby {
        Some(standby) => {
            let (reconciler, row, read) = meta_ha::start(&config.meta, standby, witnesses).await?;
            let lease = Arc::new(Lease::default());
            lease.set(Some(read + ha::LEASE));
            let meta = Meta::connect(row.primary().0, Some(lease.clone())).await?;
            // At once: the lease runs out within seconds, and the rest of boot uses meta.
            tokio::spawn(meta_ha::run(reconciler, meta.pool.clone(), lease));
            meta
        }
        None => {
            ensure!(
                !meta_ha::recorded(&witnesses).await?,
                "the leaves record meta's pair with a standby, and STRATA_META_STANDBY is not set"
            );
            Meta::connect(&config.meta, None).await?
        }
    };
    let dropped = meta.dropped_leaves().await?;
    for ((dsn, peer), (standby, standby_peer)) in config
        .leaves
        .iter()
        .zip(&config.peers)
        .zip(&config.standbys)
    {
        // Its pair went with it.
        if dropped.contains(dsn) {
            continue;
        }
        ha::register(&meta, (dsn, peer), (standby, standby_peer)).await?;
    }
    let paired = ha::paired(&meta).await?;
    if let Some(dsn) = config
        .leaves
        .iter()
        .find(|dsn| config.standbys.is_empty() && paired.contains(dsn))
    {
        bail!(
            "meta pairs the leaf at {} with a standby, and STRATA_LEAF_STANDBYS is not set",
            cluster::address(&dsn.parse()?)
        );
    }
    let mut leaves = config
        .leaves
        .iter()
        .zip(&config.peers)
        .enumerate()
        .map(|(i, (dsn, peer))| {
            let worker = config.workers.get(i).map(String::as_str);
            Leaf::connect(dsn, peer, worker, paired.contains(dsn))
        })
        .collect::<Result<Vec<_>>>()?;
    // Listing one in STRATA_LEAVES too is allowed, spelled as meta does: a leaf spelled two ways
    // would be two leaves, and a rebalance would move partitions from one to the other.
    for added in meta.added_leaves().await? {
        if config.leaves.contains(&added.dsn) {
            continue;
        }
        let worker = added_worker(&added, !config.workers.is_empty())?;
        let leaf = Leaf::connect(&added.dsn, &added.peer, worker, paired.contains(&added.dsn))?;
        let address = leaf.address();
        ensure!(
            !leaves.iter().any(|l| l.address() == address),
            "STRATA_LEAVES lists the leaf at {address}, which ADD LEAF added, with another DSN: \
             list it as meta's strata_leaves does, or leave it out"
        );
        leaves.push(leaf);
    }
    for leaf in &leaves {
        leaf.set_dropped(dropped.contains(&leaf.dsn));
    }
    let dsns: Vec<String> = leaves.iter().map(|l| l.dsn.clone()).collect();
    let partition_leaf = meta.partition_map(&dsns, config.partitions).await?;
    let cluster = Arc::new(Cluster::new(leaves, partition_leaf));
    // Before anything uses the leaves: a failover may have promoted standbys.
    ha::start(&cluster, &meta).await?;
    let coordinator = Arc::new(Coordinator::start(meta.pool.clone(), cluster.clone()).await?);
    // Before anything reads tables or segments: an earlier run may have stopped mid-commit.
    coordinator.resolve().await?;
    cluster.ensure_leaf_schemas().await?;
    let storage = Arc::new(Storage::connect(&config.s3, cache).await?);

    // Scans already have one partition per strata partition. A round-robin repartition above
    // them keeps pulling batches while any of its outputs is empty, which defeats the scans'
    // back-pressure: a LIMIT would no longer stop them early.
    let mut session = SessionConfig::new();
    session
        .options_mut()
        .optimizer
        .enable_round_robin_repartition = false;
    // `0.1` is a numeric, as in Postgres and SingleStore (types::exact_number_literals).
    session.options_mut().sql_parser.parse_float_as_decimal = true;
    // Errors carry where in the statement they are, which clients are told (server::positioned).
    session.options_mut().sql_parser.collect_spans = true;
    session.options_mut().catalog.default_catalog = config.database.clone();
    // INSERT input and segment files take memory from this budget, outside the pool below (D18).
    let stream_memory = Arc::new(StreamMemory::new(config.stream_memory_mb));
    session.set_extension(stream_memory.clone());
    if config.query_memory_percent < 100 {
        session.set_extension(Arc::new(QueryLimit {
            bytes: (config.query_memory_mb << 20) / 100 * config.query_memory_percent,
            percent: config.query_memory_percent,
        }));
    }
    // Sorts, aggregations and joins reserve memory from this pool, shared by every query. Sorts
    // and aggregations spill to disk past their share; the rest fail with "Resources exhausted".
    // Unbounded, a hash join over ten million rows took 670 MB, and a larger one would take the
    // aggregator past what its host has (T8).
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(config.query_memory_mb << 20)))
        .build_arc()?;
    let sessions = Sessions::new(coordinator.id(), meta.pool.clone());
    let mut builder = SessionStateBuilder::new()
        .with_config(session)
        .with_runtime_env(runtime.clone())
        .with_default_features()
        .with_analyzer_rules(numeric::analyzer_rules())
        .with_analyzer_rule(Arc::new(RoundIntCasts))
        .with_analyzer_rule(Arc::new(timezone::SessionTimeZone))
        .with_physical_optimizer_rules(sorts::SubqueryOrder::with_default_rules())
        // Before the pushdown: the filters it moves into a PartialAggregate are out of
        // reach of later rules.
        .with_optimizer_rule(Arc::new(NormalizeFloatLiterals))
        .with_optimizer_rule(Arc::new(inet::KeyLiterals))
        .with_optimizer_rule(Arc::new(JoinPushdown))
        .with_optimizer_rule(Arc::new(AggregatePushdown))
        .with_optimizer_rule(Arc::new(TopKPushdown))
        // Last: after DataFusion's merges of projections.
        .with_optimizer_rule(Arc::new(relations::AsyncSplit))
        .with_physical_optimizer_rule(Arc::new(filters::FilterFirst))
        .with_physical_optimizer_rule(Arc::new(aggregate_limits::ReachableLimits))
        .with_physical_optimizer_rule(Arc::new(sorts::ColumnlessSorts))
        .with_physical_optimizer_rule(Arc::new(YieldEverywhere))
        .with_physical_optimizer_rule(Arc::new(filters::QualOrder))
        .with_query_planner(Arc::new(series::Planner));
    if config.jit {
        builder = builder.with_physical_optimizer_rule(Arc::new(jit::Compile));
    }
    builder = builder.with_physical_optimizer_rule(Arc::new(filters::Quals));
    let state = Arc::new(State {
        ctx: SessionContext::new_with_state(builder.build()),
        coordinator,
        sessions,
        cluster,
        storage,
        ids: Arc::new(Ids::new(meta.pool.clone())),
        gc_grace: config.flush.keep(),
        meta,
        catalog: Default::default(),
        catalog_version: AtomicU64::new(0),
        plans: plancache::PlanCache::default(),
        leaves_sync: tokio::sync::Mutex::new(()),
    });
    install_functions(&state.ctx)?;
    // The aggregator's alone: they signal its clients' sessions.
    for udf in sessions::functions(&state.sessions) {
        state.ctx.register_udf(udf);
    }
    pgcatalog::attach(&state)?;
    pgtypes::install_rule(&state.ctx);
    json::install_rule(&state.ctx);
    tsfns::install_rule(&state.ctx);
    pgtypes::install_inputs_rule(&state.ctx);
    subquery::install_rule(&state.ctx);
    state.cluster.set_local(Local::new(
        worker_state(runtime, config.jit)?,
        state.storage.clone(),
        stream_memory,
    ));
    // Before a client logs in (server.rs, post_startup), and before the tables, whose providers
    // take their domains' defaults from it (table.rs).
    roles::reload(&state.meta.pool).await?;
    let table_count = state.sync_catalog().await?.0.len();
    if !config.flush.pitr_retention.is_zero() {
        pitr::check(&state).await?;
    }

    let listener = TcpListener::bind(&config.listen)
        .await
        .with_context(|| format!("bind {}", config.listen))?;
    info!(
        listen = %config.listen,
        partitions = state.cluster.partition_count(),
        leaves = state.cluster.leaves.count(),
        tables = table_count,
        flush_rows = config.flush.rows,
        query_memory_mb = config.query_memory_mb,
        query_memory_percent = config.query_memory_percent,
        stream_memory_mb = config.stream_memory_mb,
        jit = config.jit,
        workers = config.workers.join(","),
        segment_cache_mb = config.segment_cache.as_ref().map_or(0, |(_, mb)| *mb),
        // On by default, so where its files go is worth a line.
        segment_cache_dir = config
            .segment_cache
            .as_ref()
            .map(|(dir, _)| dir.display().to_string())
            .unwrap_or_default(),
        tls = tls.is_some(),
        auth = ?login.method(),
        "listening"
    );
    if !config.flush.pitr_retention.is_zero() && !config.milestone_interval.is_zero() {
        tokio::spawn(pitr::run(
            state.clone(),
            config.milestone_interval,
            config.flush.pitr_retention,
        ));
    }
    tokio::spawn(flush::run(state.clone(), config.flush));
    tokio::spawn(rebalance::tidy_forever(
        state.clone(),
        config.move_cleanup_interval,
    ));
    tokio::spawn(txn::resolve_forever(state.clone()));
    tokio::spawn(ha::run(state.clone()));
    tokio::spawn(deadlock::detect_forever(
        state.coordinator.id(),
        state.cluster.clone(),
    ));
    state.sessions.start();
    loop {
        let (socket, peer) = listener.accept().await?;
        let factory = Arc::new(server::Factory::new(
            state.clone(),
            login.clone(),
            socket.local_addr().ok(),
        ));
        let tls = tls.clone();
        tokio::spawn(async move {
            match process_socket(socket, tls, factory).await {
                Ok(()) => {}
                // The client went away mid-reply: its doing, which Postgres logs, not a fault of
                // the server's to warn of.
                Err(e) if client_gone(&e) => info!(%peer, error = %e, "client disconnected"),
                Err(e) => warn!(%peer, error = %e, "connection failed"),
            }
        });
    }
}

/// Whether `e` is the client closing or resetting its connection while the server still wrote.
fn client_gone(e: &std::io::Error) -> bool {
    use std::io::ErrorKind;
    matches!(
        e.kind(),
        ErrorKind::BrokenPipe
            | ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::UnexpectedEof
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A client that closed or reset its socket mid-reply is logged as its doing; another I/O
    /// error stays a warning (l5d's run failed its no-warnings step on a client's Broken pipe).
    #[test]
    fn a_client_gone_is_not_a_warning() {
        use std::io::{Error, ErrorKind};
        assert!(client_gone(&Error::from_raw_os_error(32)), "EPIPE");
        assert!(client_gone(&Error::from(ErrorKind::ConnectionReset)));
        assert!(client_gone(&Error::from(ErrorKind::UnexpectedEof)));
        assert!(!client_gone(&Error::from(ErrorKind::InvalidData)));
        assert!(!client_gone(&Error::other("tls handshake failed")));
    }

    /// The names, a function's and its aliases', that map to another function.
    fn claimed<F: ?Sized>(
        kind: &str,
        functions: &std::collections::HashMap<String, Arc<F>>,
        names: impl Fn(&F) -> Vec<String>,
    ) -> Vec<String> {
        let mut wrong = Vec::new();
        for (key, function) in functions {
            for name in names(function) {
                if !functions
                    .get(&name)
                    .is_some_and(|f| Arc::ptr_eq(f, function))
                {
                    wrong.push(format!("{kind} {name}, a name of {key}'s"));
                }
            }
        }
        wrong.sort();
        wrong
    }

    /// A state rebuilt from another (SessionStateBuilder::new_from_existing: DML sessions,
    /// QueryLimit, block DDL) registers every function again under its name and aliases, in hash
    /// order. A function registered in place of DataFusion's stays only if every name of every
    /// function is that function's: DataFusion's character_length, still registered as
    /// char_length, would take back its alias `length` from Postgres's, which counts a bytea's
    /// bytes, some of the time.
    #[test]
    fn every_name_is_its_function() {
        let state = worker_state(Arc::new(RuntimeEnv::default()), false).unwrap();
        let mut wrong = claimed("function", state.scalar_functions(), |f| {
            [f.name().to_owned()]
                .into_iter()
                .chain(f.aliases().iter().cloned())
                .collect()
        });
        wrong.extend(claimed("aggregate", state.aggregate_functions(), |f| {
            [f.name().to_owned()]
                .into_iter()
                .chain(f.aliases().iter().cloned())
                .collect()
        }));
        wrong.extend(claimed("window function", state.window_functions(), |f| {
            [f.name().to_owned()]
                .into_iter()
                .chain(f.aliases().iter().cloned())
                .collect()
        }));
        assert!(wrong.is_empty(), "{wrong:#?}");
    }
}
