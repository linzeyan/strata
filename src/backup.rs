//! BACKUP DATABASE and RESTORE DATABASE (D38), in SingleStore's syntax: a copy of every table, as
//! of one moment on all the leaves, in a bucket at strata's own S3 endpoint.
//!
//! BACKUP takes a snapshot on every leaf together under the commit fence (D25), as a statement
//! reading several leaves does, so the copy holds a multi-leaf commit on all of them or on none. It
//! writes each partition's tables and segment rows with COPY, compressed, then meta's catalog, the
//! segment files, and last a manifest, whose presence marks the backup complete. WITH INIT starts a
//! set that WITH DIFFERENTIAL adds to, copying only the segment files the set lacks; RESTORE
//! restores its latest. What a failed BACKUP wrote is deleted, then or by the next one there. RESTORE puts it all back
//! into a cluster without tables and with the same partitions, committing on the leaves and in
//! meta together.
//!
//! Both run under REBALANCE_LOCK, as a rebalance does: partitions stay where the map has them and
//! DDL is refused, so the catalog in the copy is the one that made its tables.

use std::collections::{BTreeSet, HashMap};
use std::io::Write;
use std::pin::Pin;
use std::time::Instant;

use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use futures::future::try_join_all;
use futures::{SinkExt, StreamExt, TryStreamExt, pin_mut, stream};
use object_store::aws::AmazonS3;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, WriteMultipart};
use serde_json::{Value, json};
use tokio::task::JoinSet;
use tokio_postgres::{Client, CopyOutStream};
use tracing::{info, warn};

use crate::State;
use crate::cluster::{NodePool, qualified, quote_ident, schema_name};
use crate::meta::catalog_ddl;
use crate::rebalance::Statement;
use crate::server::Refusal;
use crate::storage::SEGMENT_PREFIX;
use crate::txn::{Tx, failpoint, pausepoint, snapshot_together};

/// Under the backup's directory: MANIFEST; under `g<generation>/` the copies, zstd-compressed:
/// `meta/<table>.copy` for each of META_TABLES, `p<N>/<i>.copy` for the i-th table of partition
/// N's schema, in the manifest's order, and `p<N>/segments.copy` for its rows of strata.segments;
/// `files/<path>` for each segment file, which the backups of a set share.
const MANIFEST: &str = "manifest.json";
/// 2: with strata_privileges (D80). 3: with strata_default_acls (D85). 4: with strata_database
/// (D87). 5: with strata_types and strata_enum_labels (udt.rs). 6: a table with a tsquery
/// column copied in text (`copied_as`). 7: with strata_domains and strata_domain_constraints
/// (udt.rs). 8: with strata_type_attributes (composite.rs). 9: copies compressed and under
/// `g<generation>/`.
const FORMAT: u64 = 9;
const ZSTD_LEVEL: i32 = 3;
/// In the order RESTORE copies them in: strata_columns and strata_indexes reference strata_tables,
/// strata_enum_labels, strata_domains, strata_domain_constraints and strata_type_attributes
/// strata_types.
/// strata_privileges and strata_default_acls keep owners and ACLs by role oid: the roles are the
/// cluster's, as Postgres's are no database's, and a backup restored into another cluster needs
/// them with the same oids.
const META_TABLES: [&str; 12] = [
    "strata_tables",
    "strata_columns",
    "strata_indexes",
    "strata_views",
    "strata_privileges",
    "strata_default_acls",
    "strata_database",
    "strata_types",
    "strata_enum_labels",
    "strata_domains",
    "strata_domain_constraints",
    "strata_type_attributes",
];
const FILES_AT_ONCE: usize = 4;
/// Parts of one COPY's upload in flight at once.
const PARTS_AT_ONCE: usize = 4;
/// A copy up to this size is uploaded whole, in one request where a multipart upload takes three,
/// COPIES_AT_ONCE of them at once. S3 takes no smaller part than this but the last.
const PART: usize = 5 << 20;
const COPIES_AT_ONCE: usize = 16;
const RELATIONS: &str = "SELECT c.relname::text FROM pg_class c \
                         JOIN pg_namespace n ON n.oid = c.relnamespace \
                         WHERE n.nspname = $1 AND c.relkind = 'r' ORDER BY c.relname";
/// Whether the table `$1` has a tsquery or tsquery[] column.
const HAS_TSQUERY: &str = "SELECT EXISTS (SELECT FROM pg_attribute WHERE attrelid = $1::text::regclass \
                           AND atttypid IN ('tsquery'::regtype, 'tsquery[]'::regtype) \
                           AND attnum > 0 AND NOT attisdropped)";

/// The COPY format a partition's table `table` is backed up and restored in: binary, but text
/// for one with a tsquery column, whose empty query Postgres 17.8's tsqueryrecv refuses
/// (findoprnd finds no operand) though tsquerysend writes it. Text loses what tsqueryout leaves
/// out, the parentheses of `a & (b & c)`, as pg_dump's COPY does.
async fn copied_as(client: &Client, table: &str) -> Result<&'static str> {
    let row = client.query_one(HAS_TSQUERY, &[&table]).await?;
    Ok(match row.get::<_, bool>(0) {
        true => "",
        false => " BINARY",
    })
}

/// Where a backup goes: `<path>/<database>.backup` in `bucket`, as SingleStore names it.
#[derive(Debug, PartialEq)]
pub struct Target {
    pub database: String,
    bucket: String,
    path: String,
    mode: Mode,
}

/// How BACKUP writes to its location, in SingleStore's words: a backup of its own; WITH INIT, the
/// first of a set; WITH DIFFERENTIAL, the set's next, which copies only the segment files the set
/// lacks and replaces the one before.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
    Full,
    Init,
    Differential,
}

impl Target {
    fn dir(&self) -> String {
        match self.path.as_str() {
            "" => format!("{}.backup", self.database),
            path => format!("{path}/{}.backup", self.database),
        }
    }

    fn location(&self) -> String {
        format!("{}/{}", self.bucket, self.dir())
    }
}

/// BACKUP or RESTORE, if `sql` is one; an error when it is not spelled as either takes it.
pub fn parse(sql: &str) -> Option<Result<Statement>> {
    let sql = sql.trim().trim_end_matches(';');
    let backup = match sql.split_whitespace().next()?.to_ascii_uppercase().as_str() {
        "BACKUP" => true,
        "RESTORE" => false,
        _ => return None,
    };
    Some(target(sql, backup).map(|target| match backup {
        true => Statement::Backup(target),
        false => Statement::Restore(target),
    }))
}

fn target(sql: &str, backup: bool) -> Result<Target> {
    let (verb, preposition) = match backup {
        true => ("BACKUP", "TO"),
        false => ("RESTORE", "FROM"),
    };
    let syntax = || {
        Refusal::new(
            "42601",
            match backup {
                true => {
                    "BACKUP is spelled BACKUP [DATABASE] name [WITH {INIT | DIFFERENTIAL}] TO S3 \
                         'bucket/path'"
                        .to_owned()
                }
                false => {
                    "RESTORE is spelled RESTORE [DATABASE] name FROM S3 'bucket/path'".to_owned()
                }
            },
        )
    };
    let tokens = tokens(sql).ok_or_else(syntax)?;
    let keyword = |token: Option<&(String, bool)>, word: &str| {
        token.is_some_and(|(w, quoted)| !quoted && w.eq_ignore_ascii_case(word))
    };
    let mut rest = &tokens[1..];
    if keyword(rest.first(), "DATABASE") {
        rest = &rest[1..];
    }
    let (database, mut rest) = match rest {
        [(database, false), rest @ ..] => (database, rest),
        _ => bail!(syntax()),
    };
    let mut mode = Mode::Full;
    if backup && keyword(rest.first(), "WITH") {
        mode = if keyword(rest.get(1), "INIT") {
            Mode::Init
        } else if keyword(rest.get(1), "DIFFERENTIAL") {
            Mode::Differential
        } else if keyword(rest.get(1), "SPLIT") || keyword(rest.get(1), "SPLIT_PARTITIONS") {
            bail!(Refusal::unsupported(
                "BACKUP WITH SPLIT PARTITIONS is not supported: RESTORE puts a backup back into a \
                 cluster with its partitions, which SPLIT PARTITIONS gets to"
            ))
        } else {
            bail!(syntax())
        };
        rest = &rest[2..];
    }
    let location = match rest {
        [_, _, (location, true), ..]
            if keyword(rest.first(), preposition) && keyword(rest.get(1), "S3") =>
        {
            location
        }
        _ => bail!(syntax()),
    };
    match rest.get(3) {
        None => {}
        Some((word, false))
            if ["CONFIG", "CREDENTIALS"]
                .iter()
                .any(|k| word.eq_ignore_ascii_case(k)) =>
        {
            bail!(Refusal::unsupported(format!(
                "{verb} uses strata's own S3 endpoint and credentials (STRATA_S3_*); \
                 CONFIG and CREDENTIALS are not supported"
            )))
        }
        Some(_) => bail!(syntax()),
    }
    ensure!(
        !database.is_empty()
            && database
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_'),
        Refusal::new(
            "42602",
            format!("{verb}: database name `{database}` is not letters, digits and underscores")
        )
    );
    let (bucket, path) = location.split_once('/').unwrap_or((location, ""));
    ensure!(
        !bucket.is_empty(),
        Refusal::new(
            "22023",
            format!("{verb}: '{location}' names no bucket; write 'bucket/path'")
        )
    );
    Ok(Target {
        database: database.clone(),
        bucket: bucket.to_owned(),
        path: path.trim_matches('/').to_owned(),
        mode,
    })
}

/// The words of `sql`, and whether each was quoted, with '' or "" inside quotes standing for the
/// quote; `None` when a quote is not closed.
fn tokens(sql: &str) -> Option<Vec<(String, bool)>> {
    let mut tokens = Vec::new();
    let mut chars = sql.chars().peekable();
    while let Some(&c) = chars.peek() {
        if c.is_whitespace() {
            chars.next();
        } else if c == '\'' || c == '"' {
            chars.next();
            let mut text = String::new();
            loop {
                match chars.next()? {
                    q if q == c && chars.peek() == Some(&c) => {
                        chars.next();
                        text.push(c);
                    }
                    q if q == c => break,
                    other => text.push(other),
                }
            }
            tokens.push((text, true));
        } else {
            let mut word = String::new();
            while let Some(&ch) = chars.peek() {
                if ch.is_whitespace() || ch == '\'' || ch == '"' {
                    break;
                }
                word.push(ch);
                chars.next();
            }
            tokens.push((word, false));
        }
    }
    Some(tokens)
}

/// What RESTORE needs to know of a backup besides its copies.
struct Manifest {
    /// The backup's place in its set, which names the directory of its copies.
    generation: u64,
    /// Made WITH INIT or DIFFERENTIAL: the start of a set, or one in it.
    incremental: bool,
    initial: usize,
    partitions: usize,
    /// Per partition, its schema's tables, in the order of their copies.
    relations: Vec<Vec<String>>,
    files: Vec<String>,
}

impl Manifest {
    fn json(&self, database: &str) -> Value {
        json!({
            "format": FORMAT,
            "database": database,
            "generation": self.generation,
            "incremental": self.incremental,
            "initial": self.initial,
            "partitions": self.partitions,
            "relations": self.relations,
            "files": self.files,
        })
    }

    fn from_json(value: &Value) -> Option<Self> {
        let strings = |v: &Value| -> Option<Vec<String>> {
            v.as_array()?
                .iter()
                .map(|s| s.as_str().map(str::to_owned))
                .collect()
        };
        if value.get("format")?.as_u64()? != FORMAT {
            return None;
        }
        Some(Self {
            generation: value.get("generation")?.as_u64()?,
            incremental: value.get("incremental")?.as_bool()?,
            initial: value.get("initial")?.as_u64()? as usize,
            partitions: value.get("partitions")?.as_u64()? as usize,
            relations: value
                .get("relations")?
                .as_array()?
                .iter()
                .map(strings)
                .collect::<Option<_>>()?,
            files: strings(value.get("files")?)?,
        })
    }

    fn copies(&self, dir: &str) -> String {
        format!("{dir}/g{}", self.generation)
    }
}

/// The manifest at `target`; 58P01 when there is none.
async fn manifest(store: &AmazonS3, target: &Target) -> Result<Manifest> {
    let key = format!("{}/{MANIFEST}", target.dir());
    let manifest = match store.get(&Path::from(key.as_str())).await {
        Ok(object) => object.bytes().await?,
        Err(object_store::Error::NotFound { .. }) => bail!(Refusal::new(
            "58P01",
            format!("no backup at {}", target.location())
        )),
        Err(e) => return Err(anyhow::Error::new(e).context(format!("download {key}"))),
    };
    serde_json::from_slice(&manifest)
        .ok()
        .as_ref()
        .and_then(Manifest::from_json)
        .with_context(|| format!("{key} is not a manifest of format {FORMAT}"))
}

/// The objects of a backup's directory that a backup there needs: its manifest, copies and
/// files. None of them when there is no backup.
struct Kept {
    manifest: String,
    copies: String,
    files: BTreeSet<String>,
}

impl Kept {
    fn of(dir: &str, manifest: Option<&Manifest>) -> Option<Self> {
        let manifest = manifest?;
        Some(Self {
            manifest: format!("{dir}/{MANIFEST}"),
            copies: format!("{}/", manifest.copies(dir)),
            files: manifest
                .files
                .iter()
                .map(|path| format!("{dir}/files/{path}"))
                .collect(),
        })
    }

    fn has(kept: Option<&Self>, key: &str) -> bool {
        kept.is_some_and(|k| {
            key == k.manifest || key.starts_with(&k.copies) || k.files.contains(key)
        })
    }
}

/// Deletes the objects under `dir` that `kept` does not have: what a failed BACKUP left, or what
/// the set's latest backup no longer needs. Returns how many.
async fn tidy(store: &AmazonS3, dir: &str, kept: Option<&Kept>) -> Result<usize> {
    let stale: Vec<Path> = store
        .list(Some(&Path::from(dir)))
        .map_ok(|object| object.location)
        .try_filter(|key| futures::future::ready(!Kept::has(kept, key.as_ref())))
        .try_collect()
        .await
        .with_context(|| format!("list {dir}"))?;
    let deletes: Vec<_> = stale
        .iter()
        .map(|key| async move {
            store
                .delete(key)
                .await
                .with_context(|| format!("delete {key}"))
        })
        .collect();
    stream::iter(deletes)
        .buffer_unordered(FILES_AT_ONCE)
        .try_collect::<Vec<()>>()
        .await?;
    Ok(stale.len())
}

pub async fn backup(state: &State, target: &Target) -> Result<()> {
    let started = Instant::now();
    let dir = target.dir();
    ensure!(
        target.bucket != state.storage.bucket_name()
            || !dir.starts_with(&format!("{SEGMENT_PREFIX}/")),
        Refusal::new(
            "22023",
            format!(
                "BACKUP cannot write under {SEGMENT_PREFIX}/ in strata's own bucket: GC deletes \
                 the files there that no leaf lists"
            )
        )
    );
    let store = state.storage.bucket(&target.bucket)?;
    let manifest_path = Path::from(format!("{dir}/{MANIFEST}"));
    let present = match store.head(&manifest_path).await {
        Ok(_) => true,
        Err(object_store::Error::NotFound { .. }) => false,
        Err(e) => {
            return Err(anyhow::Error::new(e)
                .context(format!("look for a backup at {}", target.location())));
        }
    };
    let earlier = match target.mode {
        Mode::Full | Mode::Init => {
            ensure!(
                !present,
                Refusal::new(
                    "42710",
                    format!("{} holds a backup already", target.location())
                )
            );
            None
        }
        Mode::Differential => {
            ensure!(
                present,
                Refusal::new(
                    "58P01",
                    format!(
                        "no backup at {} to add to: BACKUP ... WITH INIT starts a set there",
                        target.location()
                    )
                )
            );
            let earlier = manifest(&store, target).await?;
            ensure!(
                earlier.incremental,
                Refusal::new(
                    "55000",
                    format!(
                        "the backup at {} was not made WITH INIT: WITH DIFFERENTIAL adds to a set \
                         WITH INIT starts",
                        target.location()
                    )
                )
            );
            Some(earlier)
        }
    };
    let kept = Kept::of(&dir, earlier.as_ref());
    let left = tidy(&store, &dir, kept.as_ref()).await?;
    if left > 0 {
        info!(
            location = target.location(),
            objects = left,
            "deleted what a failed backup left"
        );
    }
    let generation = earlier.as_ref().map_or(0, |m| m.generation + 1);
    let written = write(state, target, &store, generation).await;
    let (manifest, copied) = match written {
        Ok(written) => written,
        Err(e) => {
            if let Err(t) = tidy(&store, &dir, kept.as_ref()).await {
                warn!(
                    location = target.location(),
                    error = format!("{t:#}"),
                    "what the failed backup wrote stays until the next BACKUP there"
                );
            }
            return Err(e);
        }
    };
    // The set's latest is all RESTORE reads: the copies of the one before and the files no
    // backup of it lists go.
    if earlier.is_some()
        && let Err(e) = tidy(&store, &dir, Kept::of(&dir, Some(&manifest)).as_ref()).await
    {
        warn!(
            location = target.location(),
            error = format!("{e:#}"),
            "what the backup replaced stays until the next BACKUP there"
        );
    }
    info!(
        location = target.location(),
        generation,
        files = manifest.files.len(),
        copied,
        seconds = started.elapsed().as_secs_f64(),
        "backup written"
    );
    Ok(())
}

/// Writes the copies of backup `generation` at `target`, the segment files the location lacks,
/// and last its manifest; returns it, and how many files it copied.
async fn write(
    state: &State,
    target: &Target,
    store: &AmazonS3,
    generation: u64,
) -> Result<(Manifest, usize)> {
    let dir = target.dir();
    let dsns: Vec<String> = state.cluster.all_leaves().map(|l| l.dsn.clone()).collect();
    let map = state.meta.load_map(&dsns).await?;
    let groups = map.group_by_leaf(0..map.len());
    let mut manifest = Manifest {
        generation,
        incremental: target.mode != Mode::Full,
        initial: map.initial(),
        partitions: map.len(),
        relations: vec![Vec::new(); map.len()],
        files: Vec::new(),
    };

    let txs = try_join_all(
        groups
            .iter()
            .map(|(leaf, _)| read_only(&state.cluster.leaves[*leaf].pool)),
    )
    .await?;
    snapshot_together(state.coordinator.fence(), &txs, "SELECT 1").await?;
    // Meta's after the leaves': a serial column's ids are reserved in meta before a leaf commits a
    // row holding one, so every id in the copy is reserved in its catalog too.
    let meta = read_only(&state.meta.pool).await?;
    meta.client().batch_execute("SELECT 1").await?;
    pausepoint("backup_snapshot").await;

    let copies = manifest.copies(&dir);
    let (copies, dir) = (copies.as_str(), dir.as_str());
    let leaves = try_join_all(groups.iter().zip(&txs).map(|((leaf, partitions), tx)| {
        let name = state.cluster.leaves[*leaf].pool.name();
        async move {
            back_up_leaf(store, copies, tx, partitions)
                .await
                .with_context(|| format!("back up the partitions on {name}"))
        }
    }))
    .await?;
    for tx in txs {
        tx.rollback().await?;
    }
    let mut uploads = JoinSet::new();
    for table in META_TABLES {
        copy_out(
            meta.client(),
            &format!("COPY {table} TO STDOUT BINARY"),
            store,
            format!("{copies}/meta/{table}.copy"),
            &mut uploads,
        )
        .await?;
    }
    uploaded(&mut uploads, 0).await?;
    meta.rollback().await?;
    failpoint("backup_copied");

    for (partitions, paths) in leaves {
        for (p, names) in partitions {
            manifest.relations[p] = names;
        }
        manifest.files.extend(paths);
    }
    // The two halves of a split partition list the same files (D37).
    manifest.files.sort();
    manifest.files.dedup();
    // The files the set has already, of the backups before this one.
    let had: HashMap<String, u64> = store
        .list(Some(&Path::from(format!("{dir}/files"))))
        .map_ok(|object| (object.location.to_string(), object.size))
        .try_collect()
        .await
        .with_context(|| format!("list {dir}/files"))?;
    // Once the snapshots are released, which hold back vacuum on the leaves. A file compaction
    // replaced since they were taken outlives that by the GC grace period only, which so bounds
    // the whole BACKUP. Collected first: a stream mapping borrowed paths to futures trips up the
    // compiler's proof that the statement's future is Send.
    let had = &had;
    let files: Vec<_> = manifest
        .files
        .iter()
        .map(|path| async move {
            let key = format!("{dir}/files/{path}");
            let copied = async {
                let Some(&size) = had.get(&key) else {
                    copy_file(state.storage.store(), path, store, &key).await?;
                    return anyhow::Ok(true);
                };
                let source = state
                    .storage
                    .store()
                    .head(&Path::from(path.as_str()))
                    .await
                    .with_context(|| format!("look at {path}"))?;
                ensure!(
                    source.size == size,
                    Refusal::new(
                        "55000",
                        format!(
                            "segment file {path} is not the one of that name the backup set at {} \
                             has: the cluster made another since (a RESTORE or a PITR recovery \
                             renumbers segments); BACKUP ... WITH INIT starts a new set",
                            target.location()
                        )
                    )
                );
                Ok(false)
            }
            .await;
            copied.map_err(|e| {
                if not_found(&e) {
                    e.context(format!(
                        "segment file {path} is gone: BACKUP ran for longer than the GC grace \
                         period (STRATA_GC_GRACE_MS) after compaction replaced it"
                    ))
                } else {
                    e
                }
            })
        })
        .collect();
    let copied = stream::iter(files)
        .buffer_unordered(FILES_AT_ONCE)
        .try_collect::<Vec<bool>>()
        .await?
        .into_iter()
        .filter(|&copied| copied)
        .count();

    let key = Path::from(format!("{dir}/{MANIFEST}"));
    store
        .put(
            &key,
            PutPayload::from(serde_json::to_vec_pretty(&manifest.json(&target.database))?),
        )
        .await
        .with_context(|| format!("upload {key}"))?;
    Ok((manifest, copied))
}

/// A transaction whose statements all read the snapshot its first statement takes.
async fn read_only(node: &NodePool) -> Result<Tx> {
    let tx = Tx::begin(node).await?;
    tx.client()
        .batch_execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .await?;
    Ok(tx)
}

/// Copies `partitions` from the snapshot of `tx`; returns each one's tables, in the order of
/// their copies, and the segment files they list.
async fn back_up_leaf(
    store: &AmazonS3,
    copies: &str,
    tx: &Tx,
    partitions: &[usize],
) -> Result<(Vec<(usize, Vec<String>)>, Vec<String>)> {
    let client = tx.client();
    let mut relations = Vec::new();
    // The small copies' uploads, while the leaf writes the next: dropped, they stop.
    let mut uploads: JoinSet<Result<()>> = JoinSet::new();
    for &p in partitions {
        let names: Vec<String> = client
            .query(RELATIONS, &[&schema_name(p)])
            .await?
            .iter()
            .map(|row| row.get(0))
            .collect();
        for (i, name) in names.iter().enumerate() {
            let table = qualified(p, name);
            let sql = format!("COPY {table} TO STDOUT{}", copied_as(client, &table).await?);
            let key = format!("{copies}/p{p}/{i}.copy");
            copy_out(client, &sql, store, key, &mut uploads).await?;
        }
        let sql =
            format!("COPY (SELECT * FROM strata.segments WHERE partition = {p}) TO STDOUT BINARY");
        let key = format!("{copies}/p{p}/segments.copy");
        copy_out(client, &sql, store, key, &mut uploads).await?;
        relations.push((p, names));
    }
    uploaded(&mut uploads, 0).await?;
    let ids: Vec<i32> = partitions.iter().map(|&p| p as i32).collect();
    // Each segment's file and its graphs' (hnsw.rs). A set: the halves of a split partition list
    // the same files (D37).
    let mut files = BTreeSet::new();
    for row in client
        .query(
            "SELECT path, ann FROM strata.segments WHERE partition = ANY($1)",
            &[&ids],
        )
        .await?
    {
        let (path, ann): (String, Vec<String>) = (row.get(0), row.get(1));
        files.extend(ann.iter().map(|key| crate::hnsw::object(&path, key)));
        files.insert(path);
    }
    Ok((relations, files.into_iter().collect()))
}

pub async fn restore(state: &State, target: &Target) -> Result<()> {
    let started = Instant::now();
    let dir = target.dir();
    let store = state.storage.bucket(&target.bucket)?;
    let manifest = manifest(&store, target).await?;
    let copies = manifest.copies(&dir);

    let dsns: Vec<String> = state.cluster.all_leaves().map(|l| l.dsn.clone()).collect();
    let map = state.meta.load_map(&dsns).await?;
    ensure!(
        map.len() == manifest.partitions && map.initial() == manifest.initial,
        Refusal::new(
            "55000",
            format!(
                "the backup has {} partitions, routed from {}, and this cluster {}, routed from \
                 {}: RESTORE puts each partition back as it was. A cluster begun with \
                 STRATA_PARTITIONS={} gets there with SPLIT PARTITIONS",
                manifest.partitions,
                manifest.initial,
                map.len(),
                map.initial(),
                manifest.initial
            )
        )
    );
    let tables: Vec<String> = state
        .meta
        .pool
        .get()
        .await?
        .query(
            "SELECT name FROM strata_tables UNION ALL SELECT name FROM strata_views \
             UNION ALL SELECT name FROM strata_types WHERE name IS NOT NULL ORDER BY name",
            &[],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    ensure!(
        tables.is_empty(),
        Refusal::new(
            "55000",
            format!(
                "RESTORE needs a cluster without tables or types; this one has {}",
                tables.join(", ")
            )
        )
    );

    let files: Vec<_> = manifest
        .files
        .iter()
        .map(|path| {
            let (store, dir) = (&store, &dir);
            async move {
                let from = format!("{dir}/files/{path}");
                copy_file(store, &from, state.storage.store(), path).await
            }
        })
        .collect();
    stream::iter(files)
        .buffer_unordered(FILES_AT_ONCE)
        .try_collect::<Vec<()>>()
        .await?;

    let meta = Tx::begin(&state.meta.pool).await?;
    // The backup's privileges in place of the cluster's, as a database restored has its own
    // schema's ACL; a cluster without tables has no relation's. ROW SHARE: no GRANT meanwhile
    // (roles.rs Writer, EXCLUSIVE), yet a RESTORE in doubt lets the next aggregator start
    // (privileges::owned).
    meta.client()
        .batch_execute(
            "LOCK TABLE strata_roles IN ROW SHARE MODE; DELETE FROM strata_privileges; \
             DELETE FROM strata_default_acls; DELETE FROM strata_database; \
             DELETE FROM strata_enum_labels; DELETE FROM strata_domain_constraints; \
             DELETE FROM strata_domains; DELETE FROM strata_type_attributes; \
             DELETE FROM strata_types",
        )
        .await?;
    for table in META_TABLES {
        let sql = format!("COPY {table} FROM STDIN BINARY");
        copy_in(
            meta.client(),
            &sql,
            &store,
            &format!("{copies}/meta/{table}.copy"),
        )
        .await?;
    }
    // New incarnations, past every one this cluster gave: an aggregator may still have a dropped
    // table of the same name and incarnation in its catalog, which its leaves would then take
    // for the table restored (D16). `created` stays, as the files' keys have it. Types' oids come
    // from the same sequence. The xids of the transactions that made the types and added their
    // labels are the other meta's: here the same numbers could make labels uncommitted (udt.rs).
    meta.client()
        .batch_execute(
            "SELECT setval('strata_table_incarnation', greatest(last_value, \
                (SELECT max(greatest(incarnation, created)) FROM strata_tables), \
                (SELECT max(created) FROM strata_indexes), \
                (SELECT max(greatest(incarnation, created)) FROM strata_views), \
                (SELECT max(id) FROM strata_default_acls), \
                (SELECT max(oid) - 16384 FROM strata_types), \
                (SELECT max(oid) - 16384 FROM strata_enum_labels), \
                (SELECT max(oid) - 16384 FROM strata_domain_constraints))) \
             FROM strata_table_incarnation; \
             UPDATE strata_tables SET incarnation = nextval('strata_table_incarnation'); \
             UPDATE strata_views SET incarnation = nextval('strata_table_incarnation'); \
             UPDATE strata_types SET created = NULL; UPDATE strata_enum_labels SET added = NULL",
        )
        .await?;
    let incarnations: Vec<(String, i64)> = meta
        .client()
        .query(
            "SELECT name, incarnation FROM strata_tables \
             UNION ALL SELECT name, incarnation FROM strata_views",
            &[],
        )
        .await?
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    let ddl = catalog_ddl(meta.client()).await?;

    let groups = map.group_by_leaf(0..map.len());
    let mut txs = try_join_all(groups.iter().map(|(leaf, partitions)| {
        let node = &state.cluster.leaves[*leaf].pool;
        let (store, copies, manifest) = (&store, &copies, &manifest);
        let (incarnations, ddl) = (&incarnations, &ddl);
        async move {
            let tx = Tx::begin(node).await?;
            restore_leaf(&tx, store, copies, manifest, partitions, incarnations, ddl)
                .await
                .with_context(|| format!("restore the partitions on {}", node.name()))?;
            anyhow::Ok(tx)
        }
    }))
    .await?;
    // The files copied back are listed nowhere until the commit, and GC deletes a file nothing
    // lists once it is older than the grace period. Half of it allows for the clocks of S3 and
    // of this host to disagree.
    let elapsed = started.elapsed();
    ensure!(
        elapsed < state.gc_grace / 2,
        Refusal::new(
            "55000",
            format!(
                "RESTORE ran for {elapsed:?}, past half the GC grace period ({:?}, \
                 STRATA_GC_GRACE_MS): GC may have deleted segment files it copied back before its \
                 commit lists them; raise STRATA_GC_GRACE_MS and run it again",
                state.gc_grace
            )
        )
    );
    txs.push(meta);
    state.coordinator.commit(txs).await?;
    state.sync_catalog().await?;
    state.sessions.auth_changed().await;
    info!(
        location = target.location(),
        tables = incarnations.len(),
        seconds = started.elapsed().as_secs_f64(),
        "backup restored"
    );
    Ok(())
}

/// Makes the tables of `partitions` in `tx` and copies their rows and segment rows back.
async fn restore_leaf(
    tx: &Tx,
    store: &AmazonS3,
    copies: &str,
    manifest: &Manifest,
    partitions: &[usize],
    incarnations: &[(String, i64)],
    ddl: &[String],
) -> Result<()> {
    let client = tx.client();
    // The rows come with their keys, in the key tables too (D8), as those a split moves do.
    client
        .batch_execute("SET LOCAL strata.flushing = on")
        .await?;
    for (name, incarnation) in incarnations {
        client
            .execute(
                "INSERT INTO strata.tables (name, incarnation) VALUES ($1, $2)",
                &[name, incarnation],
            )
            .await?;
    }
    for &p in partitions {
        client
            .batch_execute(&format!(
                "SET LOCAL search_path TO {}",
                quote_ident(&schema_name(p))
            ))
            .await?;
        for statement in ddl {
            client
                .batch_execute(statement)
                .await
                .with_context(|| format!("partition {p}: {statement}"))?;
        }
        let made: Vec<String> = client
            .query(RELATIONS, &[&schema_name(p)])
            .await?
            .iter()
            .map(|row| row.get(0))
            .collect();
        ensure!(
            made == manifest.relations[p],
            "partition {p}: the backup has tables {:?}, and its DDL makes {made:?}",
            manifest.relations[p]
        );
        for (i, name) in made.iter().enumerate() {
            let table = qualified(p, name);
            let sql = format!(
                "COPY {table} FROM STDIN{}",
                copied_as(client, &table).await?
            );
            copy_in(client, &sql, store, &format!("{copies}/p{p}/{i}.copy")).await?;
        }
        let sql = "COPY strata.segments FROM STDIN BINARY";
        copy_in(client, sql, store, &format!("{copies}/p{p}/segments.copy")).await?;
    }
    // Segment ids name the files: the leaf must not number a new one like one restored.
    client
        .batch_execute(
            "SELECT setval('strata.segment_id', greatest(last_value, \
                (SELECT max(id) FROM strata.segments))) FROM strata.segment_id",
        )
        .await?;
    Ok(())
}

/// Writes what COPY ... TO STDOUT `sql` gives to object `key`, zstd-compressed: one of up to PART
/// bytes among `uploads`, a larger one streamed.
async fn copy_out(
    client: &Client,
    sql: &str,
    store: &AmazonS3,
    key: String,
    uploads: &mut JoinSet<Result<()>>,
) -> Result<()> {
    let rows = client.copy_out(sql).await.context(sql.to_owned())?;
    pin_mut!(rows);
    let mut zstd = zstd::stream::write::Encoder::new(Vec::new(), ZSTD_LEVEL)?;
    while let Some(chunk) = rows.try_next().await? {
        zstd.write_all(&chunk)?;
        if zstd.get_ref().len() >= PART {
            return copy_out_parts(rows, zstd, store, &key).await;
        }
    }
    let bytes = zstd.finish()?;
    uploaded(uploads, COPIES_AT_ONCE - 1).await?;
    let store = store.clone();
    uploads.spawn(async move {
        store
            .put(&Path::from(key.as_str()), PutPayload::from(bytes))
            .await
            .with_context(|| format!("upload {key}"))?;
        Ok(())
    });
    Ok(())
}

/// Waits until at most `left` of `uploads` are under way.
async fn uploaded(uploads: &mut JoinSet<Result<()>>, left: usize) -> Result<()> {
    while uploads.len() > left {
        if let Some(done) = uploads.join_next().await {
            done??;
        }
    }
    Ok(())
}

/// The rest of a COPY whose first bytes are in `zstd`, streamed to object `key`.
async fn copy_out_parts(
    mut rows: Pin<&mut CopyOutStream>,
    mut zstd: zstd::stream::write::Encoder<'_, Vec<u8>>,
    store: &AmazonS3,
    key: &str,
) -> Result<()> {
    let upload = store
        .put_multipart(&Path::from(key))
        .await
        .with_context(|| format!("upload {key}"))?;
    let mut writer = WriteMultipart::new(upload);
    let copied = async {
        writer.put(std::mem::take(zstd.get_mut()).into());
        while let Some(chunk) = rows.try_next().await? {
            zstd.write_all(&chunk)?;
            let compressed = std::mem::take(zstd.get_mut());
            if !compressed.is_empty() {
                writer.wait_for_capacity(PARTS_AT_ONCE).await?;
                writer.put(compressed.into());
            }
        }
        writer.put(zstd.finish()?.into());
        anyhow::Ok(())
    }
    .await;
    if let Err(e) = copied {
        // An upload left unfinished keeps its parts, which the bucket charges for.
        if let Err(abort) = writer.abort().await {
            warn!(
                key,
                error = format!("{abort:#}"),
                "aborting the upload failed"
            );
        }
        return Err(e.context(format!("upload {key}")));
    }
    writer
        .finish()
        .await
        .with_context(|| format!("upload {key}"))?;
    Ok(())
}

/// Streams object `key`, zstd-compressed, into COPY ... FROM STDIN `sql`.
async fn copy_in(client: &Client, sql: &str, store: &AmazonS3, key: &str) -> Result<()> {
    let mut chunks = store
        .get(&Path::from(key))
        .await
        .with_context(|| format!("download {key}"))?
        .into_stream();
    let sink = client
        .copy_in::<_, Bytes>(sql)
        .await
        .context(sql.to_owned())?;
    pin_mut!(sink);
    let mut zstd = zstd::stream::write::Decoder::new(Vec::new())?;
    let mut last = false;
    while !last {
        match chunks
            .try_next()
            .await
            .with_context(|| format!("download {key}"))?
        {
            Some(chunk) => zstd.write_all(&chunk),
            None => {
                last = true;
                zstd.flush()
            }
        }
        .with_context(|| format!("decompress {key}"))?;
        let rows = std::mem::take(zstd.get_mut());
        if !rows.is_empty() {
            sink.as_mut()
                .send(Bytes::from(rows))
                .await
                .context(sql.to_owned())?;
        }
    }
    sink.as_mut().finish().await.context(sql.to_owned())?;
    Ok(())
}

async fn copy_file(from: &AmazonS3, from_key: &str, to: &AmazonS3, to_key: &str) -> Result<()> {
    let bytes = from
        .get(&Path::from(from_key))
        .await
        .with_context(|| format!("download {from_key}"))?
        .bytes()
        .await
        .with_context(|| format!("download {from_key}"))?;
    to.put(&Path::from(to_key), PutPayload::from(bytes))
        .await
        .with_context(|| format!("upload {to_key}"))?;
    Ok(())
}

fn not_found(e: &anyhow::Error) -> bool {
    e.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<object_store::Error>(),
            Some(object_store::Error::NotFound { .. })
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(sql: &str) -> Statement {
        parse(sql).expect("BACKUP or RESTORE").expect("parses")
    }

    fn refused(sql: &str) -> String {
        let e = parse(sql).expect("BACKUP or RESTORE").unwrap_err();
        e.downcast_ref::<Refusal>()
            .expect("a refusal")
            .code
            .to_owned()
    }

    fn target(database: &str, bucket: &str, path: &str) -> Target {
        Target {
            database: database.to_owned(),
            bucket: bucket.to_owned(),
            path: path.to_owned(),
            mode: Mode::Full,
        }
    }

    #[test]
    fn parses_singlestore_spellings() {
        assert_eq!(
            parsed("BACKUP DATABASE db TO S3 'bkt/nightly/'"),
            Statement::Backup(target("db", "bkt", "nightly"))
        );
        assert_eq!(
            parsed("backup db to s3 \"bkt\";"),
            Statement::Backup(target("db", "bkt", ""))
        );
        assert_eq!(
            parsed("RESTORE DATABASE db FROM S3 'bkt/a/b'"),
            Statement::Restore(target("db", "bkt", "a/b"))
        );
        assert_eq!(target("db", "bkt", "a/b").dir(), "a/b/db.backup");
        assert_eq!(target("db", "bkt", "").dir(), "db.backup");
        assert!(parse("SELECT 1").is_none());
        let mode = |sql| match parsed(sql) {
            Statement::Backup(target) => target.mode,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            mode("BACKUP DATABASE db WITH INIT TO S3 'bkt/p'"),
            Mode::Init
        );
        assert_eq!(
            mode("backup db with differential to s3 'bkt'"),
            Mode::Differential
        );
        assert_eq!(mode("BACKUP with TO S3 'bkt'"), Mode::Full);
    }

    // Each is a mistake the user can act on; the wrong code would send them to the wrong one.
    #[test]
    fn refuses_what_it_cannot_do() {
        assert_eq!(refused("BACKUP db TO S3 'bkt' CONFIG '{}'"), "0A000");
        assert_eq!(refused("BACKUP db TO S3 'bkt' CREDENTIALS '{}'"), "0A000");
        assert_eq!(refused("BACKUP db FROM S3 'bkt'"), "42601");
        assert_eq!(refused("RESTORE db TO S3 'bkt'"), "42601");
        assert_eq!(refused("BACKUP db TO S3 bkt"), "42601");
        assert_eq!(refused("BACKUP db TO S3 'bkt"), "42601");
        assert_eq!(refused("BACKUP db TO S3 '/path'"), "22023");
        assert_eq!(refused("BACKUP \"d b\" TO S3 'bkt'"), "42601");
        assert_eq!(refused("BACKUP d.b TO S3 'bkt'"), "42602");
        assert_eq!(
            refused("BACKUP db WITH SPLIT PARTITIONS TO S3 'bkt'"),
            "0A000"
        );
        assert_eq!(refused("BACKUP db WITH FULL TO S3 'bkt'"), "42601");
        assert_eq!(refused("BACKUP db WITH TO S3 'bkt'"), "42601");
        assert_eq!(refused("BACKUP db TO S3 'bkt' WITH INIT"), "42601");
        assert_eq!(refused("RESTORE db WITH INIT FROM S3 'bkt'"), "42601");
    }

    // A differential backup deletes the set's earlier copies and the files no longer listed,
    // and nothing its own manifest needs; with no backup there, everything is a leftover.
    #[test]
    fn tidy_keeps_what_the_manifest_needs() {
        let manifest = Manifest {
            generation: 2,
            incremental: true,
            initial: 1,
            partitions: 1,
            relations: vec![vec![]],
            files: vec!["segments/t/1/p0/2.parquet".to_owned()],
        };
        let kept = Kept::of("b/db.backup", Some(&manifest));
        let has = |key| Kept::has(kept.as_ref(), key);
        assert!(has("b/db.backup/manifest.json"));
        assert!(has("b/db.backup/g2/p0/0.copy"));
        assert!(has("b/db.backup/files/segments/t/1/p0/2.parquet"));
        assert!(!has("b/db.backup/g1/p0/0.copy"));
        assert!(!has("b/db.backup/g22/p0/0.copy"));
        assert!(!has("b/db.backup/files/segments/t/1/p0/1.parquet"));
        assert!(!Kept::has(None, "b/db.backup/manifest.json"));
    }

    #[test]
    fn the_manifest_reads_back() {
        let manifest = Manifest {
            generation: 3,
            incremental: true,
            initial: 4,
            partitions: 8,
            relations: vec![vec!["t".to_owned(), "t:pk".to_owned()]; 8],
            files: vec!["segments/t/3/p0/1.parquet".to_owned()],
        };
        let back = Manifest::from_json(&manifest.json("db")).expect("reads back");
        assert_eq!(
            (
                back.generation,
                back.incremental,
                back.initial,
                back.partitions,
                back.relations,
                back.files
            ),
            (
                manifest.generation,
                manifest.incremental,
                manifest.initial,
                manifest.partitions,
                manifest.relations,
                manifest.files
            )
        );
        let mut other = manifest_value();
        other["format"] = json!(FORMAT + 1);
        assert!(Manifest::from_json(&other).is_none());
    }

    fn manifest_value() -> Value {
        Manifest {
            generation: 0,
            incremental: false,
            initial: 1,
            partitions: 1,
            relations: vec![vec![]],
            files: vec![],
        }
        .json("db")
    }
}
