//! Cluster metadata in the meta Postgres: the partition map and table definitions.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, ensure};
use tokio_postgres::{Client, GenericClient, Row};

use crate::cluster::{CatalogChanged, Lease, NodePool, PartitionMap, SCHEMA_LOCK};
use crate::server::Refusal;
use crate::types::{Column, PgType, TableDef, ViewDef, scalar_from_text, scalar_to_text};

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS strata_partitions (
    id   int PRIMARY KEY,
    leaf text NOT NULL
);
-- One row: the partition count of the first boot, which routing starts from; SPLIT PARTITIONS
-- adds partitions to strata_partitions (cluster.rs PartitionMap).
CREATE TABLE IF NOT EXISTS strata_routing (
    initial int NOT NULL
);
-- Leaves REMOVE LEAF emptied, named by their DSN: rebalances move no partition onto them
-- until ADD LEAF (rebalance.rs).
CREATE TABLE IF NOT EXISTS strata_removed_leaves (
    leaf text PRIMARY KEY
);
-- Leaves ADD LEAF added, beyond those every aggregator's STRATA_LEAVES lists: each aggregator
-- connects to them as it finds them here (main.rs State::sync_leaves, D53). peer: how the other
-- leaves reach it (STRATA_LEAF_PEERS); worker: its worker's host:port (STRATA_WORKERS).
CREATE TABLE IF NOT EXISTS strata_leaves (
    dsn    text PRIMARY KEY,
    peer   text NOT NULL,
    worker text,
    added  bigserial
);
-- Leaves DROP LEAF forgot, named by their DSN: every aggregator stops connecting to them, also
-- one STRATA_LEAVES lists, until ADD LEAF (rebalance.rs, main.rs State::sync_leaves).
CREATE TABLE IF NOT EXISTS strata_dropped_leaves (
    leaf text PRIMARY KEY
);
-- A leaf's two nodes when it has a standby (ha.rs, D54): node a is the leaf's DSN, as
-- strata_partitions names it, node b its standby (STRATA_LEAF_STANDBYS). primary_b: which one is the
-- primary. epoch: counts failovers. promoted: false from a failover's record until its pg_promote;
-- aggregators connect to the new primary from then on. sync: the standby holds every commit the
-- primary acknowledged, which a failover requires. changed: when epoch last did, on meta's clock.
CREATE TABLE IF NOT EXISTS strata_leaf_hosts (
    leaf      text   PRIMARY KEY,
    a_peer    text   NOT NULL,
    b         text   NOT NULL,
    b_peer    text   NOT NULL,
    primary_b bool   NOT NULL DEFAULT false,
    epoch     bigint NOT NULL DEFAULT 0,
    promoted  bool   NOT NULL DEFAULT true,
    sync      bool   NOT NULL DEFAULT false,
    changed   timestamptz NOT NULL DEFAULT now()
);
-- incarnation: from strata_table_incarnation, new with CREATE TABLE and each ALTER TABLE, and
-- kept on the leaves too (cluster.rs), where a statement planned with the definition of a dropped
-- table of the same name, or with the one before an ALTER TABLE, finds out (D16). created: the
-- incarnation CREATE TABLE gave it.
-- ddl: what CREATE TABLE and every ALTER TABLE since ran in each partition schema. A rebalance
-- runs it again on the leaf it moves a partition to: logical replication copies rows, not tables
-- (rebalance.rs).
CREATE TABLE IF NOT EXISTS strata_tables (
    name        text   PRIMARY KEY,
    shard_key   text[] NOT NULL,
    keyless     bool   NOT NULL,
    columnstore bool   NOT NULL,
    sort_key    text[] NOT NULL,
    incarnation bigint NOT NULL UNIQUE,
    created     bigint NOT NULL,
    ddl         text   NOT NULL,
    -- The names the table had before ALTER TABLE ... RENAME, oldest first: `ddl` creates it under
    -- the first (catalog_ddl).
    renamed     text[] NOT NULL DEFAULT '{}'
);
CREATE SEQUENCE IF NOT EXISTS strata_table_incarnation;
CREATE TABLE IF NOT EXISTS strata_columns (
    table_name text NOT NULL REFERENCES strata_tables (name) ON DELETE CASCADE ON UPDATE CASCADE,
    attnum     int2 NOT NULL,
    name       text NOT NULL,
    pg_type    text NOT NULL,
    not_null   bool NOT NULL,
    default_sql text,
    -- Column::missing, as text (scalar_to_text).
    missing    text,
    -- serial and identity columns: the first id no aggregator has reserved (Ids).
    next_id    bigint,
    -- Column::generated.
    generated  text,
    -- Column::domain: the domain the column has, whose base type pg_type is.
    domain     bigint,
    PRIMARY KEY (table_name, attnum)
);
-- What CREATE INDEX ran, for a rebalance as strata_tables.ddl, with the name Postgres chose
-- spelled out. `created` comes from the sequence of incarnations, so tables and indexes run again
-- in the order they were made: the names Postgres gives constraints' indexes depend on it.
CREATE TABLE IF NOT EXISTS strata_indexes (
    name       text   PRIMARY KEY,
    table_name text   NOT NULL REFERENCES strata_tables (name) ON DELETE CASCADE ON UPDATE CASCADE,
    created    bigint NOT NULL DEFAULT nextval('strata_table_incarnation'),
    ddl        text   NOT NULL
);
-- Views (ViewDef, D63). incarnation: as strata_tables', kept on the leaves in strata.tables, the
-- namespace views share with tables.
CREATE TABLE IF NOT EXISTS strata_views (
    name        text   PRIMARY KEY,
    incarnation bigint NOT NULL UNIQUE,
    created     bigint NOT NULL,
    columns     text[] NOT NULL,
    query       text   NOT NULL,
    depends     text[] NOT NULL
);
-- Milestones (pitr.rs): restore points of one name on meta and every leaf, which the cluster can be
-- recovered to. auto: made every STRATA_MILESTONE_INTERVAL_MS.
CREATE TABLE IF NOT EXISTS strata_milestones (
    name       text        PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now(),
    auto       bool        NOT NULL
);
-- Decisions of two-phase commits (txn.rs). A commit record exists from the commit point until
-- every participant has committed; an abort record, written by a resolver, turns away a late
-- commit of the same transaction.
CREATE TABLE IF NOT EXISTS strata_decisions (
    gid        text        PRIMARY KEY,
    committed  bool        NOT NULL,
    decided_at timestamptz NOT NULL DEFAULT now()
);
-- Locked, never written: multi-leaf commits in ROW EXCLUSIVE mode, reads that take snapshots on
-- several leaves in SHARE mode (txn.rs Fence).
CREATE TABLE IF NOT EXISTS strata_fence ();
-- Aggregator ids: the first number of an aggregator's gids, and the key of the advisory lock
-- that tells other aggregators it is alive (txn.rs).
CREATE SEQUENCE IF NOT EXISTS strata_aggregator_id;
-- The sessions of each aggregator asked by another for SHOW PROCESSLIST (sessions.rs), until the
-- asker reads them.
CREATE TABLE IF NOT EXISTS strata_processes (
    request text        NOT NULL,
    id      bigint      NOT NULL,
    \"user\"  text        NOT NULL,
    host    text        NOT NULL,
    db      text        NOT NULL,
    command text        NOT NULL,
    since   bigint      NOT NULL,
    started bigint      NOT NULL,
    application text    NOT NULL,
    state   text        NOT NULL,
    info    text,
    created timestamptz NOT NULL DEFAULT now()
);
-- Roles (roles.rs, D78): Postgres's pg_authid, pg_auth_members and pg_db_role_setting. New oids
-- are 16384 + nextval('strata_table_incarnation'); those below are Postgres's own roles.
CREATE TABLE IF NOT EXISTS strata_roles (
    name        text        PRIMARY KEY,
    oid         bigint      NOT NULL UNIQUE,
    superuser   bool        NOT NULL DEFAULT false,
    inherit     bool        NOT NULL DEFAULT true,
    createrole  bool        NOT NULL DEFAULT false,
    createdb    bool        NOT NULL DEFAULT false,
    login       bool        NOT NULL DEFAULT false,
    replication bool        NOT NULL DEFAULT false,
    bypassrls   bool        NOT NULL DEFAULT false,
    connlimit   int         NOT NULL DEFAULT -1,
    password    text,
    valid_until timestamptz
);
CREATE TABLE IF NOT EXISTS strata_role_members (
    oid     bigint PRIMARY KEY,
    role    bigint NOT NULL REFERENCES strata_roles (oid) ON DELETE CASCADE,
    member  bigint NOT NULL REFERENCES strata_roles (oid) ON DELETE CASCADE,
    grantor bigint NOT NULL REFERENCES strata_roles (oid),
    admin   bool   NOT NULL,
    inherit bool   NOT NULL,
    \"set\"   bool   NOT NULL,
    UNIQUE (role, member, grantor)
);
-- database 0: every database; role 0: every role (ALTER ROLE ALL).
CREATE TABLE IF NOT EXISTS strata_role_settings (
    database int    NOT NULL,
    role     bigint NOT NULL,
    config   text[] NOT NULL,
    PRIMARY KEY (database, role)
);
-- Owners and ACLs (privileges.rs, D80): of a table or view (class 'r'), by its `created`; of the
-- public schema (class 'n', id 2200); of the database (class 'd', id 5). acl: aclitem[] as
-- (grantee, grantor, rights) triples, NULL the default. A relation or the database without a row
-- is the bootstrap superuser's.
CREATE TABLE IF NOT EXISTS strata_privileges (
    class text   NOT NULL,
    id    bigint NOT NULL,
    owner bigint NOT NULL,
    acl   bigint[],
    PRIMARY KEY (class, id)
);
-- ALTER DEFAULT PRIVILEGES (privileges.rs, D85): pg_default_acl's rows. id: from
-- strata_table_incarnation, as relations' and roles' oids, which DROP ROLE orders its lines by;
-- namespace 0 for every schema's, 2200 for public's; objtype as defaclobjtype; acl as
-- strata_privileges', sorted.
CREATE TABLE IF NOT EXISTS strata_default_acls (
    id        bigint   PRIMARY KEY,
    role      bigint   NOT NULL,
    namespace bigint   NOT NULL,
    objtype   text     NOT NULL,
    acl       bigint[] NOT NULL,
    UNIQUE (role, namespace, objtype)
);
-- ALTER DATABASE's options (privileges.rs, D87): pg_database's datconnlimit and datistemplate of
-- the database (id 5). Without a row, as CREATE DATABASE leaves them: -1 and false.
CREATE TABLE IF NOT EXISTS strata_database (
    id          bigint  PRIMARY KEY,
    connlimit   integer NOT NULL,
    is_template boolean NOT NULL
);
-- User-defined types (udt.rs): Postgres's pg_type rows of the types CREATE TYPE makes and of their
-- arrays. oid and array_oid: 16384 + nextval('strata_table_incarnation'), as roles' oids, so that
-- types run again in the order they were made. kind: typtype, 'e' for an enum. name and array_name
-- are NULL once the type is dropped: a table's DDL history may still name it, so catalog_ddl
-- creates it before the tables and drops it after them. created: the transaction that made it.
CREATE TABLE IF NOT EXISTS strata_types (
    oid        bigint PRIMARY KEY,
    name       text   UNIQUE,
    array_oid  bigint NOT NULL UNIQUE,
    array_name text   UNIQUE,
    kind       text   NOT NULL,
    created    xid8   DEFAULT pg_current_xact_id()
);
-- pg_enum's rows (udt.rs). sortorder: enumsortorder, as AddEnumLabel computes it. key: the label's
-- place in the order as a string, which the type's values are stored as and never changes (udt.rs
-- order keys), where sortorder does when the labels are renumbered. added: the transaction of the
-- ALTER TYPE … ADD VALUE that added it, which may not use it (udt.rs Label::uncommitted).
CREATE TABLE IF NOT EXISTS strata_enum_labels (
    oid       bigint PRIMARY KEY,
    type_oid  bigint NOT NULL REFERENCES strata_types (oid),
    sortorder real   NOT NULL,
    label     text   NOT NULL,
    key       text   NOT NULL,
    added     xid8,
    UNIQUE (type_oid, label),
    UNIQUE (type_oid, key)
);
-- A domain's pg_type columns (udt.rs Domain). base: its base type as the leaves' DDL writes it (a
-- user type by its leaf name); base_oid and typmod: typbasetype and typtypmod as strata shows them;
-- pg_type: the type its values are, PgType::name() of the base under every domain of the chain;
-- default_sql: typdefault as the leaves print it; collname: what COLLATE named. A dropped domain
-- keeps its row: catalog_ddl creates it again on a rebalance's leaf.
CREATE TABLE IF NOT EXISTS strata_domains (
    oid         bigint PRIMARY KEY REFERENCES strata_types (oid),
    base        text   NOT NULL,
    base_oid    bigint NOT NULL,
    typmod      int    NOT NULL,
    pg_type     text   NOT NULL,
    default_sql text,
    collname    text
);
-- A domain's pg_constraint rows: check_sql the CHECK as pg_get_constraintdef prints it on the
-- leaves, NULL for NOT NULL. oid: as types'.
CREATE TABLE IF NOT EXISTS strata_domain_constraints (
    oid       bigint PRIMARY KEY,
    type_oid  bigint NOT NULL REFERENCES strata_domains (oid),
    name      text   NOT NULL,
    check_sql text,
    validated bool   NOT NULL,
    UNIQUE (type_oid, name)
);
-- A composite type's attributes (composite.rs), pg_attribute's rows of its relation. typname: the
-- leaves' type as PgType::from_typname reads it; leaf_type: the type as the leaves' CREATE TYPE …
-- AS gives it, which catalog_ddl runs again.
CREATE TABLE IF NOT EXISTS strata_type_attributes (
    type_oid  bigint   NOT NULL REFERENCES strata_types (oid),
    attnum    smallint NOT NULL,
    name      text     NOT NULL,
    typname   text     NOT NULL,
    leaf_type text     NOT NULL,
    PRIMARY KEY (type_oid, attnum)
);
INSERT INTO strata_roles (name, oid, superuser, createrole, createdb, login, replication, bypassrls)
VALUES ('postgres', 10, true, true, true, true, true, true)
ON CONFLICT DO NOTHING;
INSERT INTO strata_roles (name, oid) VALUES
    ('pg_monitor', 3373), ('pg_read_all_settings', 3374), ('pg_read_all_stats', 3375),
    ('pg_stat_scan_tables', 3377), ('pg_signal_backend', 4200), ('pg_checkpoint', 4544),
    ('pg_use_reserved_connections', 4550), ('pg_read_server_files', 4569),
    ('pg_write_server_files', 4570), ('pg_execute_server_program', 4571),
    ('pg_database_owner', 6171), ('pg_read_all_data', 6181), ('pg_write_all_data', 6182),
    ('pg_create_subscription', 6304), ('pg_maintain', 6337)
ON CONFLICT DO NOTHING;
INSERT INTO strata_role_members (oid, role, member, grantor, admin, inherit, \"set\") VALUES
    (10226, 3374, 3373, 10, false, true, true), (10227, 3375, 3373, 10, false, true, true),
    (10228, 3377, 3373, 10, false, true, true)
ON CONFLICT DO NOTHING;
";

const INCARNATIONS: &str = "SELECT md5(coalesce(string_agg(i::text, ',' ORDER BY i), '')) \
     FROM (SELECT incarnation FROM strata_tables UNION ALL SELECT incarnation FROM strata_views) t (i)";

pub struct Meta {
    pub pool: NodePool,
    /// What `load_catalog` read last, by the incarnations it read.
    catalog: Mutex<Option<(String, Arc<Definitions>)>>,
}

/// The tables and the views of one snapshot.
pub type Definitions = (Vec<TableDef>, Vec<ViewDef>);

impl Meta {
    /// `lease`: for meta with a standby, which the leaves name the primary of (D56).
    pub async fn connect(dsn: &str, lease: Option<Arc<Lease>>) -> Result<Self> {
        let mut pool = NodePool::connect("meta", dsn)?;
        if let Some(lease) = lease {
            pool = pool.leased(lease);
        }
        pool.get()
            .await?
            .batch_execute(&format!("{SCHEMA_LOCK}{SCHEMA}"))
            .await?;
        Ok(Self {
            pool,
            catalog: Mutex::default(),
        })
    }

    /// Returns the partition map, creating it with `partitions` partitions on first boot. Later
    /// boots take the map meta holds, which SPLIT PARTITIONS may have grown past `partitions`:
    /// placement is persisted, and quietly remapping it would make existing rows unreachable.
    pub async fn partition_map(
        &self,
        leaves: &[String],
        partitions: usize,
    ) -> Result<PartitionMap> {
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;
        // Two aggregators booting at once must not both initialize the map.
        tx.batch_execute("LOCK TABLE strata_partitions IN EXCLUSIVE MODE")
            .await?;
        let rows = tx
            .query("SELECT id, leaf FROM strata_partitions ORDER BY id", &[])
            .await?;

        if rows.is_empty() {
            let mut map = Vec::with_capacity(partitions);
            for p in 0..partitions {
                let leaf = p % leaves.len();
                tx.execute(
                    "INSERT INTO strata_partitions (id, leaf) VALUES ($1, $2)",
                    &[&(p as i32), &leaves[leaf]],
                )
                .await?;
                map.push(leaf);
            }
            tx.execute(
                "INSERT INTO strata_routing VALUES ($1)",
                &[&(partitions as i32)],
            )
            .await?;
            tx.commit().await?;
            return Ok(PartitionMap::new(map, partitions));
        }

        let map = map_of(&*tx, &rows, leaves).await?;
        tx.commit().await?;
        Ok(map)
    }

    /// For each of `leaves`, whether REMOVE LEAF removed it.
    pub async fn removed_leaves(&self, leaves: &[String]) -> Result<Vec<bool>> {
        let removed: Vec<String> = self
            .pool
            .get()
            .await?
            .query("SELECT leaf FROM strata_removed_leaves", &[])
            .await?
            .iter()
            .map(|row| row.get(0))
            .collect();
        Ok(leaves.iter().map(|leaf| removed.contains(leaf)).collect())
    }

    /// Marks `leaf` removed, or no longer removed; returns whether that changed anything.
    pub async fn set_removed(&self, leaf: &str, removed: bool) -> Result<bool> {
        let sql = if removed {
            "INSERT INTO strata_removed_leaves VALUES ($1) ON CONFLICT DO NOTHING"
        } else {
            "DELETE FROM strata_removed_leaves WHERE leaf = $1"
        };
        Ok(self.pool.get().await?.execute(sql, &[&leaf]).await? == 1)
    }

    /// The leaves ADD LEAF added, in the order it did.
    pub async fn added_leaves(&self) -> Result<Vec<AddedLeaf>> {
        Ok(self
            .pool
            .get()
            .await?
            .query(
                "SELECT dsn, peer, worker FROM strata_leaves ORDER BY added",
                &[],
            )
            .await?
            .iter()
            .map(|row| AddedLeaf {
                dsn: row.get(0),
                peer: row.get(1),
                worker: row.get(2),
            })
            .collect())
    }

    /// Records a leaf ADD LEAF added, with its standby (DSN, peer DSN) if it has one, in one
    /// transaction: an aggregator that finds the leaf finds its pair too (ha.rs).
    pub async fn add_leaf(&self, leaf: &AddedLeaf, standby: Option<(&str, &str)>) -> Result<()> {
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;
        if let Some((standby, standby_peer)) = standby {
            tx.execute(
                "INSERT INTO strata_leaf_hosts (leaf, a_peer, b, b_peer) VALUES ($1, $2, $3, $4)",
                &[&leaf.dsn, &leaf.peer, &standby, &standby_peer],
            )
            .await?;
        }
        tx.execute(
            "INSERT INTO strata_leaves (dsn, peer, worker) VALUES ($1, $2, $3)",
            &[&leaf.dsn, &leaf.peer, &leaf.worker],
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// The leaves DROP LEAF dropped.
    pub async fn dropped_leaves(&self) -> Result<Vec<String>> {
        Ok(self
            .pool
            .get()
            .await?
            .query("SELECT leaf FROM strata_dropped_leaves", &[])
            .await?
            .iter()
            .map(|row| row.get(0))
            .collect())
    }

    /// DROP LEAF: the leaf is dropped instead of removed, and no longer paired with a standby,
    /// which no aggregator would watch. strata_leaves keeps it: aggregators started later list it
    /// in its place, dropped.
    pub async fn drop_leaf(&self, leaf: &str) -> Result<()> {
        let mut client = self.pool.get().await?;
        let tx = client.transaction().await?;
        tx.execute(
            "INSERT INTO strata_dropped_leaves VALUES ($1) ON CONFLICT DO NOTHING",
            &[&leaf],
        )
        .await?;
        for table in ["strata_removed_leaves", "strata_leaf_hosts"] {
            tx.execute(&format!("DELETE FROM {table} WHERE leaf = $1"), &[&leaf])
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// ADD LEAF of a dropped leaf.
    pub async fn undrop_leaf(&self, leaf: &str) -> Result<()> {
        self.pool
            .get()
            .await?
            .execute(
                "DELETE FROM strata_dropped_leaves WHERE leaf = $1",
                &[&leaf],
            )
            .await?;
        Ok(())
    }

    /// The map as meta holds it now, after a rebalance moved partitions or a split added some.
    pub async fn load_map(&self, leaves: &[String]) -> Result<PartitionMap> {
        let client = self.pool.get().await?;
        let rows = client
            .query("SELECT id, leaf FROM strata_partitions ORDER BY id", &[])
            .await?;
        map_of(&**client, &rows, leaves).await
    }

    pub async fn load_tables(&self) -> Result<Vec<TableDef>> {
        Ok(self.load_catalog().await?.0.clone())
    }

    /// The tables, their columns and the views in one snapshot: read in statements of their own,
    /// a DDL statement committing between them pairs one's new definitions with another's old,
    /// as a renamed column's view with its table from before the rename.
    /// Read again only once the incarnations differ from the last time: every change of a definition
    /// gives it a new one.
    pub async fn load_catalog(&self) -> Result<Arc<Definitions>> {
        let client = self.pool.get().await?;
        client
            .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await?;
        let read = async {
            let incarnations: String = client.query_one(INCARNATIONS, &[]).await?.get(0);
            let held = self.catalog.lock().expect("never poisoned").clone();
            if let Some((of, definitions)) = held
                && of == incarnations
            {
                return anyhow::Ok(definitions);
            }
            let definitions = Arc::new((Self::tables(&client).await?, Self::views(&client).await?));
            *self.catalog.lock().expect("never poisoned") =
                Some((incarnations, definitions.clone()));
            Ok(definitions)
        }
        .await;
        let end = if read.is_ok() { "COMMIT" } else { "ROLLBACK" };
        client.batch_execute(end).await?;
        read
    }

    /// The tables as `client` sees them: a DDL statement's meta transaction sees what it, or
    /// its block, changed (D58).
    pub async fn tables(client: &Client) -> Result<Vec<TableDef>> {
        let tables = client
            .query(
                "SELECT name, shard_key, columnstore, incarnation, created, sort_key, keyless \
                 FROM strata_tables ORDER BY name",
                &[],
            )
            .await?;
        let columns = client
            .query(
                "SELECT table_name, name, pg_type, not_null, default_sql, next_id IS NOT NULL, \
                        attnum, missing, generated, domain \
                 FROM strata_columns ORDER BY table_name, attnum",
                &[],
            )
            .await?;
        let mut of_table: HashMap<&str, Vec<&Row>> = HashMap::new();
        for column in &columns {
            of_table.entry(column.get(0)).or_default().push(column);
        }
        tables
            .iter()
            .map(|table| {
                let name: String = table.get(0);
                let columns = of_table
                    .remove(name.as_str())
                    .unwrap_or_default()
                    .into_iter()
                    .map(|c| {
                        let typname: &str = c.get(2);
                        let ty = PgType::from_typname(typname)
                            .with_context(|| format!("unknown type `{typname}` in meta"))?;
                        let missing: Option<&str> = c.get(7);
                        Ok(Column {
                            name: c.get(1),
                            attnum: c.get(6),
                            ty,
                            not_null: c.get(3),
                            default: c.get(4),
                            auto_increment: c.get(5),
                            missing: missing
                                .map(|m| scalar_from_text(crate::enums::held(ty), m))
                                .transpose()?,
                            generated: c.get(8),
                            domain: c.get::<_, Option<i64>>(9).map(|d| d as u32),
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(TableDef {
                    name,
                    shard_key: table.get(1),
                    keyless: table.get(6),
                    columns,
                    columnstore: table.get(2),
                    sort_key: table.get(5),
                    incarnation: table.get(3),
                    created: table.get(4),
                })
            })
            .collect()
    }

    pub async fn next_incarnation(&self) -> Result<i64> {
        Ok(self
            .pool
            .get()
            .await?
            .query_one("SELECT nextval('strata_table_incarnation')", &[])
            .await?
            .get(0))
    }

    pub async fn insert_table(tx: &Client, def: &TableDef, ddl: &str) -> Result<()> {
        tx.execute(
            "INSERT INTO strata_tables \
             (name, shard_key, columnstore, sort_key, incarnation, created, ddl, keyless) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            &[
                &def.name,
                &def.shard_key,
                &def.columnstore,
                &def.sort_key,
                &def.incarnation,
                &def.created,
                &ddl,
                &def.keyless,
            ],
        )
        .await?;
        insert_columns(tx, def, &def.columns).await
    }

    /// Records what ALTER TABLE `ddl` made of `old`: `new`, perhaps under another name, and the
    /// indexes it dropped along with columns. Fails with CatalogChanged when `old` is not the
    /// definition meta holds.
    pub async fn alter_table(
        tx: &Client,
        old: &TableDef,
        new: &TableDef,
        ddl: &str,
        dropped_indexes: &[String],
    ) -> Result<()> {
        // The columns' and indexes' rows follow a new name (ON UPDATE CASCADE).
        let altered = tx
            .execute(
                "UPDATE strata_tables SET incarnation = $3, \
                     ddl = CASE WHEN $4 = '' THEN ddl ELSE ddl || '; ' || $4 END, \
                     name = $5, shard_key = $6, sort_key = $7, \
                     renamed = CASE WHEN $5 = name THEN renamed ELSE renamed || name END \
                 WHERE name = $1 AND incarnation = $2",
                &[
                    &old.name,
                    &old.incarnation,
                    &new.incarnation,
                    &ddl,
                    &new.name,
                    &new.shard_key,
                    &new.sort_key,
                ],
            )
            .await?;
        if altered == 0 {
            return Err(CatalogChanged::new(&old.name).into());
        }
        // Kept, the others' rows keep the ids serial columns reserved (Ids).
        tx.execute(
            "DELETE FROM strata_columns WHERE table_name = $1 AND attnum <> ALL ($2)",
            &[&new.name, &new.attnums()],
        )
        .await?;
        // A dropped column's grants go with it (privileges.rs column_id); the system columns'
        // stay with the table. No cast to int2: Postgres may compare before it filters.
        tx.execute(
            "DELETE FROM strata_privileges WHERE class = 'c' AND id >> 16 = $1 \
                 AND (id & 65535) BETWEEN 1 AND 32767 AND (id & 65535) <> ALL ($2::int2[])",
            &[&new.created, &new.attnums()],
        )
        .await?;
        // All of a column but its reserved ids: an aggregator that loads the table from here
        // (D16), or this one's flusher between the commit and the catalog's update, must get the
        // definition this one registers.
        for c in &new.columns {
            tx.execute(
                "UPDATE strata_columns SET name = $3, pg_type = $4, not_null = $5, \
                     default_sql = $6, missing = $7, generated = $8, domain = $9 \
                 WHERE table_name = $1 AND attnum = $2",
                &[
                    &new.name,
                    &c.attnum,
                    &c.name,
                    &c.ty.name(),
                    &c.not_null,
                    &c.default,
                    &c.missing
                        .as_ref()
                        .map(|v| scalar_to_text(c.ty, v))
                        .transpose()?
                        .flatten(),
                    &c.generated,
                    &c.domain.map(i64::from),
                ],
            )
            .await?;
        }
        let added: Vec<Column> = new
            .columns
            .iter()
            .filter(|c| !old.columns.iter().any(|o| o.attnum == c.attnum))
            .cloned()
            .collect();
        insert_columns(tx, new, &added).await?;
        Self::delete_indexes(tx, dropped_indexes).await
    }

    pub async fn load_views(&self) -> Result<Vec<ViewDef>> {
        Self::views(&**self.pool.get().await?).await
    }

    /// The views, in the order they were created, as `client` sees them (`tables`).
    pub async fn views(client: &Client) -> Result<Vec<ViewDef>> {
        let rows = client
            .query(
                "SELECT name, incarnation, created, columns, query, depends FROM strata_views \
                 ORDER BY created",
                &[],
            )
            .await?;
        Ok(rows
            .iter()
            .map(|r| ViewDef {
                name: r.get(0),
                incarnation: r.get(1),
                created: r.get(2),
                columns: r.get(3),
                query: r.get(4),
                depends: r.get(5),
            })
            .collect())
    }

    /// Records `view`, replacing the one of its name.
    pub async fn put_view(tx: &Client, view: &ViewDef) -> Result<()> {
        tx.execute(
            "INSERT INTO strata_views (name, incarnation, created, columns, query, depends) \
             VALUES ($1, $2, $3, $4, $5, $6) \
             ON CONFLICT (name) DO UPDATE SET incarnation = EXCLUDED.incarnation, \
             columns = EXCLUDED.columns, query = EXCLUDED.query, depends = EXCLUDED.depends",
            &[
                &view.name,
                &view.incarnation,
                &view.created,
                &view.columns,
                &view.query,
                &view.depends,
            ],
        )
        .await?;
        Ok(())
    }

    pub async fn delete_view(tx: &Client, name: &str) -> Result<()> {
        tx.execute("DELETE FROM strata_views WHERE name = $1", &[&name])
            .await?;
        Ok(())
    }

    pub async fn delete_table(tx: &Client, name: &str) -> Result<()> {
        tx.execute("DELETE FROM strata_tables WHERE name = $1", &[&name])
            .await?;
        Ok(())
    }

    pub async fn insert_index(tx: &Client, name: &str, table: &str, ddl: &str) -> Result<()> {
        tx.execute(
            "INSERT INTO strata_indexes (name, table_name, ddl) VALUES ($1, $2, $3)",
            &[&name, &table, &ddl],
        )
        .await?;
        Ok(())
    }

    /// The indexes CREATE INDEX made on `table`: (name, DDL).
    pub async fn indexes(tx: &Client, table: &str) -> Result<Vec<(String, String)>> {
        let rows = tx
            .query(
                "SELECT name, ddl FROM strata_indexes WHERE table_name = $1",
                &[&table],
            )
            .await?;
        Ok(rows.iter().map(|r| (r.get(0), r.get(1))).collect())
    }

    pub async fn set_index_ddl(tx: &Client, name: &str, ddl: &str) -> Result<()> {
        tx.execute(
            "UPDATE strata_indexes SET ddl = $2 WHERE name = $1",
            &[&name, &ddl],
        )
        .await?;
        Ok(())
    }

    pub async fn delete_indexes(tx: &Client, names: &[String]) -> Result<()> {
        tx.execute("DELETE FROM strata_indexes WHERE name = ANY($1)", &[&names])
            .await?;
        Ok(())
    }

    /// The DDL of every table and index, in the order it ran.
    pub async fn load_ddl(&self) -> Result<Vec<String>> {
        let client = self.pool.get().await?;
        catalog_ddl(&client).await
    }

    /// Refuses DDL in meta transaction `tx` while a rebalance runs or the outcome of a move is
    /// unknown, and keeps a rebalance from starting until `tx` ends: a table or index made on a
    /// leaf after a move copied the partition's schema would be missing where the partition
    /// lands. Past this point meta's map is final for as long as `tx` runs.
    pub async fn exclude_rebalance(tx: &Client) -> Result<()> {
        let free: bool = tx
            .query_one(
                &format!(
                    "SELECT pg_try_advisory_xact_lock_shared({REBALANCE_LOCK}) \
                     AND pg_try_advisory_xact_lock_shared({SWITCH_LOCK})"
                ),
                &[],
            )
            .await?
            .get(0);
        ensure!(
            free,
            Refusal::new(
                "55006",
                "REBALANCE PARTITIONS, SPLIT PARTITIONS, BACKUP or RESTORE is running; run the DDL \
                 once it has finished"
            )
        );
        Ok(())
    }
}

/// Ids of serial and identity columns, reserved in meta a block at a time. One meta round trip per
/// INSERT would queue every writer of a table on one row; with blocks, each aggregator's ids rise
/// and two aggregators' interleave, as SingleStore's AUTO_INCREMENT values do. Ids an aggregator
/// reserved and did not use when it stops, or that a rolled-back INSERT took, are never used.
pub struct Ids {
    meta: NodePool,
    /// Per (incarnation, column): the ids reserved and not used yet.
    reserved: tokio::sync::Mutex<HashMap<(i64, String), Range<i64>>>,
}

const ID_BLOCK: i64 = 1000;

impl Ids {
    pub fn new(meta: NodePool) -> Self {
        Self {
            meta,
            reserved: Default::default(),
        }
    }

    /// TRUNCATE … CONTINUE IDENTITY: the ids this aggregator reserved under the table's incarnation
    /// `old` go on under `new`, as a sequence goes on after Postgres's TRUNCATE.
    pub async fn carry(&self, old: i64, new: i64) {
        let mut reserved = self.reserved.lock().await;
        let keys: Vec<(i64, String)> = (reserved.keys())
            .filter(|(incarnation, _)| *incarnation == old)
            .cloned()
            .collect();
        for key in keys {
            if let Some(range) = reserved.remove(&key) {
                reserved.insert((new, key.1), range);
            }
        }
    }

    /// `n` new ids for `column` of `def`, rising; `None` when the table was dropped since `def`
    /// was read.
    pub async fn take(&self, def: &TableDef, column: &str, n: usize) -> Result<Option<Vec<i64>>> {
        let mut reserved = self.reserved.lock().await;
        let range = reserved
            .entry((def.incarnation, column.to_owned()))
            .or_default();
        let mut ids: Vec<i64> = range.by_ref().take(n).collect();
        let missing = (n - ids.len()) as i64;
        if missing > 0 {
            let block = missing.max(ID_BLOCK);
            let first: Option<i64> = self
                .meta
                .get()
                .await?
                .query_opt(
                    "UPDATE strata_columns c SET next_id = c.next_id + $3 FROM strata_tables t \
                     WHERE t.name = c.table_name AND t.incarnation = $1 AND c.name = $2 \
                     RETURNING c.next_id - $3",
                    &[&def.incarnation, &column, &block],
                )
                .await?
                .map(|row| row.get(0));
            let Some(first) = first else {
                return Ok(None);
            };
            *range = first..first + block;
            ids.extend(range.by_ref().take(missing as usize));
        }
        Ok(Some(ids))
    }
}

/// Held by a rebalance's own session for as long as it runs, and shared by DDL. Two-key advisory
/// locks, with keys apart from SCHEMA_LOCK's.
pub const REBALANCE_LOCK: &str = "0, -2";
/// Held by the meta transaction that moves a partition in the map, which stays prepared until its
/// two-phase commit is resolved: a crash in the commit releases REBALANCE_LOCK with the session,
/// while this one keeps DDL away until the map is final.
pub const SWITCH_LOCK: &str = "0, -3";

async fn insert_columns(tx: &Client, def: &TableDef, columns: &[Column]) -> Result<()> {
    for c in columns {
        tx.execute(
            "INSERT INTO strata_columns \
             (table_name, attnum, name, pg_type, not_null, default_sql, next_id, missing, \
              generated, domain) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            &[
                &def.name,
                &c.attnum,
                &c.name,
                &c.ty.name(),
                &c.not_null,
                &c.default,
                &c.auto_increment.then_some(1_i64),
                &c.missing
                    .as_ref()
                    .map(|v| scalar_to_text(c.ty, v))
                    .transpose()?
                    .flatten(),
                &c.generated,
                &c.domain.map(i64::from),
            ],
        )
        .await?;
    }
    Ok(())
}

/// `Meta::load_ddl` as `client` sees the catalog: RESTORE reads it in the transaction that
/// copies it back (backup.rs).
pub async fn catalog_ddl(client: &Client) -> Result<Vec<String>> {
    let rows = client
        .query(
            "SELECT ddl, renamed FROM (SELECT created, ddl, renamed FROM strata_tables \
             UNION ALL SELECT created, ddl, '{}' FROM strata_indexes) d ORDER BY created",
            &[],
        )
        .await?;
    // Types first, the dropped ones too, which a table's history may name before it dropped the
    // column; those go again once the tables are made.
    let (create, drop) = crate::udt::catalog_ddl(client).await?;
    Ok(create
        .into_iter()
        .chain(
            rows.iter()
                .map(|r| aside(r.get(0), &r.get::<_, Vec<String>>(1))),
        )
        .chain(drop)
        .collect())
}

/// `ddl`, the history of a table once named `renamed`, as it runs again in a partition schema
/// where tables made later may hold those names by now: two tables that swapped names each
/// create theirs under the other's. Those tables, with a columnstore table's key tables and trigger
/// function, are renamed out of the way while `ddl` runs and back after it; their names are
/// distinct from this table's last name, which no other table holds.
fn aside(ddl: String, renamed: &[String]) -> String {
    if renamed.is_empty() {
        return ddl;
    }
    let literal = |s: &str| format!("'{}'", s.replace('\'', "''"));
    let names: Vec<String> = renamed.iter().map(|n| literal(n)).collect();
    format!(
        "DO $strata_aside$ DECLARE \
             names text[] := ARRAY[{}]::text[]; \
             tables text[] := '{{}}'; functions text[] := '{{}}'; r record; \
         BEGIN \
             FOR r IN SELECT relname::text AS name FROM pg_class \
                 WHERE relnamespace = current_schema()::regnamespace AND relkind = 'r' \
                   AND (relname = ANY (names) OR split_part(relname, ':', 1) = ANY (names)) LOOP \
                 EXECUTE format('ALTER TABLE %I RENAME TO %I', r.name, \
                     'strata aside ' || cardinality(tables)); \
                 tables := tables || r.name; \
             END LOOP; \
             FOR r IN SELECT proname::text AS name FROM pg_proc \
                 WHERE pronamespace = current_schema()::regnamespace \
                   AND proname = ANY (SELECT n || ':keys' FROM unnest(names) n) LOOP \
                 EXECUTE format('ALTER FUNCTION %I() RENAME TO %I', r.name, \
                     'strata aside ' || cardinality(functions)); \
                 functions := functions || r.name; \
             END LOOP; \
             EXECUTE {}; \
             FOR i IN 1 .. cardinality(tables) LOOP \
                 EXECUTE format('ALTER TABLE %I RENAME TO %I', 'strata aside ' || (i - 1), \
                     tables[i]); \
             END LOOP; \
             FOR i IN 1 .. cardinality(functions) LOOP \
                 EXECUTE format('ALTER FUNCTION %I() RENAME TO %I', 'strata aside ' || (i - 1), \
                     functions[i]); \
             END LOOP; \
         END $strata_aside$",
        names.join(", "),
        literal(&ddl)
    )
}

/// A row of strata_leaves.
pub struct AddedLeaf {
    pub dsn: String,
    pub peer: String,
    pub worker: Option<String>,
}

/// The map of `rows` of strata_partitions, in id order: the index in `leaves` of each partition's
/// leaf. A leaf that hosts nothing yet is allowed: one added to STRATA_LEAVES, or by ADD LEAF,
/// gets partitions from a rebalance.
async fn map_of(
    client: &impl GenericClient,
    rows: &[tokio_postgres::Row],
    leaves: &[String],
) -> Result<PartitionMap> {
    let map = rows
        .iter()
        .enumerate()
        .map(|(p, row)| {
            let id: i32 = row.get(0);
            let dsn: String = row.get(1);
            ensure!(
                id as usize == p,
                "meta's partition ids skip from {p} to {id}"
            );
            leaves.iter().position(|l| *l == dsn).with_context(|| {
                format!(
                    "partition {id} lives on leaf `{dsn}`, which is neither in STRATA_LEAVES nor \
                     added by ADD LEAF"
                )
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let initial: i32 = client
        .query_one("SELECT initial FROM strata_routing", &[])
        .await?
        .get(0);
    Ok(PartitionMap::new(map, initial as usize))
}
