//! Object privileges (design.md D80): the owners and ACLs of tables, views and the public schema,
//! and GRANT and REVOKE of them, as Postgres 17's aclchk.c and acl.c keep and change them,
//! messages included. They live in meta (strata_privileges) beside the roles, and every aggregator
//! keeps them in its roles' snapshot (roles.rs Auth), which a change reloads everywhere before it
//! returns, and which a block's own changes stay in until it commits.
//!
//! An ACL is Postgres's aclitem[]: who (0: PUBLIC) holds which privileges, and their grant
//! options, as granted by whom. None stands for the default, which the owner's privileges are, as
//! a NULL relacl does in Postgres.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Result, anyhow, bail, ensure};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray};
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use tokio_postgres::{Client, GenericClient};

use crate::ddl::Change;
use crate::relations::Relations;

use crate::roles::{Auth, Me, Spec};
use crate::server::{Refusal, raise_warning_code};

pub const INSERT: u64 = 1 << 0;
pub const SELECT: u64 = 1 << 1;
pub const UPDATE: u64 = 1 << 2;
pub const DELETE: u64 = 1 << 3;
pub const TRUNCATE: u64 = 1 << 4;
pub const REFERENCES: u64 = 1 << 5;
pub const TRIGGER: u64 = 1 << 6;
pub const EXECUTE: u64 = 1 << 7;
pub const USAGE: u64 = 1 << 8;
pub const CREATE: u64 = 1 << 9;
pub const TEMPORARY: u64 = 1 << 10;
pub const CONNECT: u64 = 1 << 11;
pub const SET: u64 = 1 << 12;
pub const ALTER_SYSTEM: u64 = 1 << 13;
pub const MAINTAIN: u64 = 1 << 14;

/// aclitem's letters, a bit each in this order (ACL_ALL_RIGHTS_STR).
const LETTERS: &[u8] = b"arwdDxtXUCTcsAm";
/// privilege_to_string's names, likewise.
const NAMES: [&str; 15] = [
    "INSERT",
    "SELECT",
    "UPDATE",
    "DELETE",
    "TRUNCATE",
    "REFERENCES",
    "TRIGGER",
    "EXECUTE",
    "USAGE",
    "CREATE",
    "TEMP",
    "CONNECT",
    "SET",
    "ALTER SYSTEM",
    "MAINTAIN",
];

pub const ALL_RELATION: u64 =
    INSERT | SELECT | UPDATE | DELETE | TRUNCATE | REFERENCES | TRIGGER | MAINTAIN;
const ALL_SEQUENCE: u64 = USAGE | SELECT | UPDATE;
pub const ALL_SCHEMA: u64 = USAGE | CREATE;
const ALL_DATABASE: u64 = CREATE | TEMPORARY | CONNECT;
pub const ALL_COLUMN: u64 = SELECT | INSERT | UPDATE | REFERENCES;

/// An AclMode keeps the privileges in its low half and their grant options in its high half.
const GOPTION_SHIFT: u32 = 32;
const ALL_GOPTIONS: u64 = 0xffff_ffff << GOPTION_SHIFT;

fn goptions_for(privileges: u64) -> u64 {
    (privileges & 0xffff_ffff) << GOPTION_SHIFT
}

fn option_to_privs(goptions: u64) -> u64 {
    goptions >> GOPTION_SHIFT
}

/// ACL_ID_PUBLIC: an aclitem's grantee for every role.
pub const PUBLIC: i64 = 0;
/// The public schema's oid; the key of its row in strata_privileges.
pub const PUBLIC_SCHEMA: i64 = 2200;
/// The database's oid, likewise.
pub const DATABASE: i64 = crate::roles::DATABASE as i64;
const PG_READ_ALL_DATA: i64 = 6181;
const PG_WRITE_ALL_DATA: i64 = 6182;
const PG_MAINTAIN: i64 = 6337;

/// What strata_privileges keeps privileges of.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Class {
    /// A table or a view, by the incarnation that created it (`created`, its oid's part).
    Relation,
    /// The public schema.
    Namespace,
    /// The one database there is.
    Database,
    /// A column of a table or view, by `column_id`.
    Column,
    /// A user-defined type, by its oid (udt.rs); its array has the element's privileges.
    Type,
}

/// A column's key in strata_privileges: its relation's `created`, and its attnum, the leaves' for
/// a table's (types.rs Column), which a rename leaves; its place for a view's, which CREATE OR
/// REPLACE only adds to.
pub fn column_id(created: i64, attnum: i16) -> i64 {
    (created << 16) | i64::from(attnum as u16)
}

/// Postgres's system columns, in the order of their attnums: GRANT and REVOKE name them as any
/// column of a table, and a REVOKE of the table's privileges goes through them too (with its
/// warnings). Strata has no rows' versions to show in them.
pub const SYSTEM_COLUMNS: [(&str, i16); 6] = [
    ("tableoid", -6),
    ("cmax", -5),
    ("xmax", -4),
    ("cmin", -3),
    ("xmin", -2),
    ("ctid", -1),
];

impl Class {
    fn code(self) -> &'static str {
        match self {
            Class::Relation => "r",
            Class::Namespace => "n",
            Class::Database => "d",
            Class::Column => "c",
            Class::Type => "T",
        }
    }

    fn from_code(code: &str) -> Option<Self> {
        match code {
            "r" => Some(Class::Relation),
            "n" => Some(Class::Namespace),
            "d" => Some(Class::Database),
            "c" => Some(Class::Column),
            "T" => Some(Class::Type),
            _ => None,
        }
    }

    /// acldefault's grants to the owner.
    fn all_rights(self) -> u64 {
        match self {
            Class::Relation => ALL_RELATION,
            Class::Namespace => ALL_SCHEMA,
            Class::Database => ALL_DATABASE,
            Class::Column => ALL_COLUMN,
            Class::Type => USAGE,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AclItem {
    pub grantee: i64,
    pub grantor: i64,
    /// Privileges, and their grant options shifted up (AclMode).
    pub rights: u64,
}

impl AclItem {
    fn privs(&self) -> u64 {
        self.rights & 0xffff_ffff
    }

    fn goptions(&self) -> u64 {
        self.rights & ALL_GOPTIONS
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Object {
    pub owner: i64,
    /// None: the default (acldefault).
    pub acl: Option<Vec<AclItem>>,
}

impl Object {
    /// The ACL, the default's in place of none.
    pub fn acl(&self, class: Class) -> Vec<AclItem> {
        self.acl
            .clone()
            .unwrap_or_else(|| default_acl(class, self.owner))
    }
}

/// acldefault: the owner holds every privilege of the class, but a column's, whose owner holds
/// them through its relation; PUBLIC connects to the database and makes temporary tables in it,
/// and uses types (its item first, as acldefault puts it), and holds nothing else.
pub fn default_acl(class: Class, owner: i64) -> Vec<AclItem> {
    let own = AclItem {
        grantee: owner,
        grantor: owner,
        rights: class.all_rights(),
    };
    match class {
        Class::Database => vec![
            AclItem {
                grantee: PUBLIC,
                grantor: owner,
                rights: TEMPORARY | CONNECT,
            },
            own,
        ],
        Class::Type => vec![
            AclItem {
                grantee: PUBLIC,
                grantor: owner,
                rights: USAGE,
            },
            own,
        ],
        Class::Column => Vec::new(),
        _ => vec![own],
    }
}

/// The privileges of what strata_privileges has no row for: a relation created before it existed,
/// and the database, which the bootstrap superuser owns.
pub fn unrecorded(class: Class) -> Object {
    match class {
        Class::Relation | Class::Database | Class::Column | Class::Type => Object {
            owner: crate::roles::BOOTSTRAP,
            acl: None,
        },
        Class::Namespace => public_schema(),
    }
}

/// The public schema as Postgres 15 and later create it: pg_database_owner's, every role may use
/// it, and only its owner create in it.
fn public_schema() -> Object {
    let owner = crate::roles::DATABASE_OWNER;
    Object {
        owner,
        acl: Some(vec![
            AclItem {
                grantee: owner,
                grantor: owner,
                rights: ALL_SCHEMA,
            },
            AclItem {
                grantee: PUBLIC,
                grantor: owner,
                rights: USAGE,
            },
        ]),
    }
}

/// What ALTER DEFAULT PRIVILEGES sets the privileges of new objects of, as pg_default_acl's
/// defaclobjtype. Strata creates relations only; the other kinds are kept, shown and followed as
/// Postgres keeps them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DefaultKind {
    Relations,
    Sequences,
    Functions,
    Types,
    Schemas,
}

impl DefaultKind {
    pub fn code(self) -> &'static str {
        match self {
            DefaultKind::Relations => "r",
            DefaultKind::Sequences => "S",
            DefaultKind::Functions => "f",
            DefaultKind::Types => "T",
            DefaultKind::Schemas => "n",
        }
    }

    fn from_code(code: &str) -> Option<Self> {
        [
            DefaultKind::Relations,
            DefaultKind::Sequences,
            DefaultKind::Functions,
            DefaultKind::Types,
            DefaultKind::Schemas,
        ]
        .into_iter()
        .find(|k| k.code() == code)
    }

    fn all_rights(self) -> u64 {
        match self {
            DefaultKind::Relations => ALL_RELATION,
            DefaultKind::Sequences => ALL_SEQUENCE,
            DefaultKind::Functions => EXECUTE,
            DefaultKind::Types => USAGE,
            DefaultKind::Schemas => ALL_SCHEMA,
        }
    }

    /// The object's word in "invalid privilege type".
    fn what(self) -> &'static str {
        match self {
            DefaultKind::Relations => "relation",
            DefaultKind::Sequences => "sequence",
            DefaultKind::Functions => "function",
            DefaultKind::Types => "type",
            DefaultKind::Schemas => "schema",
        }
    }

    /// acldefault of the kind: PUBLIC runs functions and uses types (its item first).
    fn default_acl(self, owner: i64) -> Vec<AclItem> {
        let own = AclItem {
            grantee: owner,
            grantor: owner,
            rights: self.all_rights(),
        };
        let public = match self {
            DefaultKind::Functions => EXECUTE,
            DefaultKind::Types => USAGE,
            _ => return vec![own],
        };
        vec![
            AclItem {
                grantee: PUBLIC,
                grantor: owner,
                rights: public,
            },
            own,
        ]
    }
}

/// A row of pg_default_acl: what `role`'s new objects of `kind` get, in every schema (namespace
/// 0) or in public.
#[derive(Clone, Debug, PartialEq)]
pub struct DefaultAcl {
    /// From strata_table_incarnation, as a relation's `created`: the part of its oid.
    pub id: i64,
    pub role: i64,
    pub namespace: i64,
    pub kind: DefaultKind,
    /// Sorted (`sorted`), as SetDefaultACL stores it.
    pub acl: Vec<AclItem>,
}

impl DefaultAcl {
    pub fn oid(&self) -> i64 {
        16384 + self.id
    }

    /// getObjectDescription's words for it: the role's name unquoted.
    fn describe(&self, auth: &Auth) -> String {
        let kind = match self.kind {
            DefaultKind::Relations => "relations",
            DefaultKind::Sequences => "sequences",
            DefaultKind::Functions => "functions",
            DefaultKind::Types => "types",
            DefaultKind::Schemas => "schemas",
        };
        let schema = if self.namespace == 0 {
            ""
        } else {
            " in schema public"
        };
        format!(
            "default privileges on new {kind} belonging to role {}{schema}",
            auth.name_of(self.role)
        )
    }
}

/// aclitemsort: by grantee, grantor, then rights, which pg_default_acl and the ACLs it gives
/// new objects are kept in, and compared by.
fn sorted(mut acl: Vec<AclItem>) -> Vec<AclItem> {
    acl.sort_by_key(|a| (a.grantee, a.grantor, a.rights));
    acl
}

/// get_user_default_acl: the ACL of a new object of `kind` that `owner` creates in the public
/// schema, every schema's entry (else acldefault) merged with public's (aclmerge); None, the
/// default, when it comes to acldefault or to nothing, as Postgres stores NULL then.
pub fn new_object_acl(auth: &Auth, kind: DefaultKind, owner: i64) -> Result<Option<Vec<AclItem>>> {
    let entry = |namespace| {
        (auth.default_acls().iter())
            .find(|d| d.role == owner && d.namespace == namespace && d.kind == kind)
            .map(|d| d.acl.clone())
    };
    let (every, public) = (entry(0), entry(PUBLIC_SCHEMA));
    if every.is_none() && public.is_none() {
        return Ok(None);
    }
    let default = sorted(kind.default_acl(owner));
    let mut merged = every.unwrap_or_else(|| default.clone());
    for item in public.iter().flatten() {
        merged = aclupdate(&merged, item, true, owner, false, auth)?;
    }
    let merged = sorted(merged);
    Ok((!merged.is_empty() && merged != default).then_some(merged))
}

// --- Meta ---------------------------------------------------------------------------------------

/// strata_default_acls' rows, by id.
pub async fn load_defaults(client: &impl GenericClient) -> Result<Vec<DefaultAcl>> {
    let rows = client
        .query(
            "SELECT id, role, namespace, objtype, acl FROM strata_default_acls ORDER BY id",
            &[],
        )
        .await?;
    rows.iter()
        .map(|row| {
            let code: &str = row.get(3);
            let kind = DefaultKind::from_code(code)
                .ok_or_else(|| anyhow!("unknown default privileges' kind `{code}`"))?;
            Ok(DefaultAcl {
                id: row.get(0),
                role: row.get(1),
                namespace: row.get(2),
                kind,
                acl: unflat(row.get(4)),
            })
        })
        .collect()
}

/// An ACL as meta stores it: (grantee, grantor, rights) triples.
fn flat(acl: &[AclItem]) -> Vec<i64> {
    acl.iter()
        .flat_map(|a| [a.grantee, a.grantor, a.rights as i64])
        .collect()
}

fn unflat(flat: Vec<i64>) -> Vec<AclItem> {
    flat.chunks_exact(3)
        .map(|t| AclItem {
            grantee: t[0],
            grantor: t[1],
            rights: t[2] as u64,
        })
        .collect()
}

/// strata_privileges' rows. An ACL is stored as (grantee, grantor, rights) triples.
pub async fn load(client: &impl GenericClient) -> Result<HashMap<(Class, i64), Object>> {
    let rows = client
        .query("SELECT class, id, owner, acl FROM strata_privileges", &[])
        .await?;
    let mut objects = HashMap::new();
    for row in rows {
        let code: &str = row.get(0);
        let class =
            Class::from_code(code).ok_or_else(|| anyhow!("unknown privilege class `{code}`"))?;
        let acl: Option<Vec<i64>> = row.get(3);
        let acl = acl.map(unflat);
        objects.insert(
            (class, row.get(1)),
            Object {
                owner: row.get(2),
                acl,
            },
        );
    }
    Ok(objects)
}

pub async fn store(tx: &impl GenericClient, class: Class, id: i64, object: &Object) -> Result<()> {
    let acl: Option<Vec<i64>> = object.acl.as_deref().map(flat);
    tx.execute(
        "INSERT INTO strata_privileges (class, id, owner, acl) VALUES ($1, $2, $3, $4) \
         ON CONFLICT (class, id) DO UPDATE SET owner = EXCLUDED.owner, acl = EXCLUDED.acl",
        &[&class.code(), &id, &object.owner, &acl],
    )
    .await?;
    Ok(())
}

/// CREATE TABLE and CREATE VIEW: the relation `created` is current_user's, with the ACL its
/// default privileges give it, from the DDL's meta transaction `tx` on. Returns the roles'
/// snapshot with it, which the DDL publishes: pg_class shows the owner, and GRANT finds it, on
/// every aggregator at once.
pub async fn owned(tx: &Client, created: i64) -> Result<Change> {
    // As Postgres's lock on pg_authid: a DROP ROLE (Writer, EXCLUSIVE) comes before or after,
    // never leaving a relation to a role gone. ROW SHARE, not SHARE: a prepared DDL in doubt
    // keeps it, and the next aggregator's startup (meta's SCHEMA) inserts the built-in roles,
    // ROW EXCLUSIVE, before it resolves the DDL.
    tx.batch_execute("LOCK TABLE strata_roles IN ROW SHARE MODE")
        .await?;
    let mut auth = Auth::load(tx).await?;
    let owner = crate::roles::current_user_oid(&auth)?;
    let object = Object {
        owner,
        acl: new_object_acl(&auth, DefaultKind::Relations, owner)?,
    };
    store(tx, Class::Relation, created, &object).await?;
    auth.put_object(Class::Relation, created, object);
    Ok(Change::Auth(Arc::new(auth)))
}

/// DROP TABLE and DROP VIEW, a CASCADE's too: the privileges of the relation `name`, and of its
/// columns, go with it. The snapshots keep them until they reload: nothing reads the privileges
/// of a relation gone, and a new one has another `created`.
pub async fn forget_relation(tx: &Client, name: &str) -> Result<()> {
    tx.execute(
        "WITH r AS (SELECT created FROM strata_tables WHERE name = $1 \
                    UNION ALL SELECT created FROM strata_views WHERE name = $1) \
         DELETE FROM strata_privileges WHERE (class = 'r' AND id IN (SELECT created FROM r)) \
             OR (class = 'c' AND id >> 16 IN (SELECT created FROM r))",
        &[&name],
    )
    .await?;
    Ok(())
}

// --- aclitem text ---------------------------------------------------------------------------------

/// aclitemout's putid: a name of letters, digits and underscores as it is, else double-quoted.
fn putid(out: &mut String, name: &str) {
    let safe = name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if !safe {
        out.push('"');
    }
    for c in name.chars() {
        if c == '"' {
            out.push('"');
        }
        out.push(c);
    }
    if !safe {
        out.push('"');
    }
}

/// aclitemout: `grantee=privileges/grantor`, `*` after a privilege held with its grant option,
/// PUBLIC as an empty name, a role gone as its oid.
pub fn item_text(item: &AclItem, auth: &Auth) -> String {
    let mut out = String::new();
    let name = |out: &mut String, oid: i64| match auth.by_oid(oid) {
        Some(r) => putid(out, &r.name),
        None => out.push_str(&oid.to_string()),
    };
    if item.grantee != PUBLIC {
        name(&mut out, item.grantee);
    }
    out.push('=');
    for (i, letter) in LETTERS.iter().enumerate() {
        if item.rights & (1 << i) != 0 {
            out.push(*letter as char);
        }
        if item.rights & (1 << (i as u32 + GOPTION_SHIFT)) != 0 {
            out.push('*');
        }
    }
    out.push('/');
    name(&mut out, item.grantor);
    out
}

pub fn acl_text(acl: &[AclItem], auth: &Auth) -> Vec<String> {
    acl.iter().map(|a| item_text(a, auth)).collect()
}

/// aclitemin of an item of initdb's ACLs (the export's): its roles by name, the bootstrap
/// superuser's (`postgres` there) strata's. None for a role strata has not.
fn catalog_item(text: &str, auth: &Auth) -> Option<AclItem> {
    let (grantee, rest) = text.split_once('=')?;
    let (privileges, grantor) = rest.split_once('/')?;
    let role = |name: &str| match name {
        "" => Some(PUBLIC),
        "postgres" => Some(crate::roles::BOOTSTRAP),
        name => auth.role(name).map(|r| r.oid),
    };
    let mut rights = 0;
    for letter in privileges.bytes() {
        rights |= 1 << LETTERS.iter().position(|&l| l == letter)?;
    }
    Some(AclItem {
        grantee: role(grantee)?,
        grantor: role(grantor)?,
        rights,
    })
}

/// The system relation `oid` (pg_catalog's, information_schema's) as initdb leaves it: the
/// bootstrap superuser's, of the export's relacl (PUBLIC reads most; pg_authid, pg_statistic and
/// pg_config none). None for no system relation.
pub fn system_relation(oid: i64, auth: &Auth) -> Option<Object> {
    let acl = crate::sysrel::relation_acl(oid)?;
    Some(Object {
        owner: crate::roles::BOOTSTRAP,
        acl: acl.map(|items| {
            (items.iter())
                .filter_map(|i| catalog_item(i, auth))
                .collect()
        }),
    })
}

/// The column `attnum` of the system relation `oid`, of the export's attacl (pg_subscription's
/// but subconninfo PUBLIC reads).
pub fn system_column(oid: i64, attnum: i16, auth: &Auth) -> Object {
    let acl = crate::sysrel::column_acl(oid, i64::from(attnum));
    Object {
        owner: crate::roles::BOOTSTRAP,
        acl: acl.map(|items| {
            (items.iter())
                .filter_map(|i| catalog_item(i, auth))
                .collect()
        }),
    }
}

/// has_function_privilege(f, 'EXECUTE') of `role` on a built-in function of proacl `acl` (initdb's
/// items; None: acldefault's, PUBLIC executes). Superusers execute any.
pub fn executes_system_function(acl: Option<&[String]>, role: i64, auth: &Auth) -> bool {
    let Some(items) = acl else {
        return true;
    };
    if auth.superuser(role) {
        return true;
    }
    let acl: Vec<AclItem> = (items.iter())
        .filter_map(|i| catalog_item(i, auth))
        .collect();
    aclmask(&acl, role, crate::roles::BOOTSTRAP, EXECUTE, false, auth) != 0
}

/// The bootstrap superuser's object of `class`, which it holds `rights` on and PUBLIC `public`.
fn catalog_object(class: Class, public: u64) -> Object {
    let postgres = crate::roles::BOOTSTRAP;
    Object {
        owner: postgres,
        acl: Some(vec![
            AclItem {
                grantee: postgres,
                grantor: postgres,
                rights: class.all_rights(),
            },
            AclItem {
                grantee: PUBLIC,
                grantor: postgres,
                rights: public,
            },
        ]),
    }
}

/// A catalog's relation, as initdb leaves most: every role reads it.
fn catalog_relation() -> Object {
    catalog_object(Class::Relation, SELECT)
}

/// pg_catalog and information_schema, as initdb leaves them: every role uses them.
pub(crate) fn catalog_schema() -> Object {
    catalog_object(Class::Namespace, USAGE)
}

/// relacl of a catalog's relation.
pub fn catalog_acl(auth: &Auth) -> Vec<String> {
    acl_text(&catalog_relation().acl(Class::Relation), auth)
}

/// nspowner and nspacl of the schema `name`: public's as strata_privileges has them, the
/// catalogs' as initdb leaves them.
pub fn namespace_privileges(auth: &Auth, name: &str) -> (i32, Option<Vec<String>>) {
    let object = match name {
        "public" => auth.object(Class::Namespace, PUBLIC_SCHEMA),
        _ => catalog_schema(),
    };
    let acl = object.acl.map(|acl| acl_text(&acl, auth));
    (object.owner as i32, acl)
}

/// privilege_to_string of the lowest privilege in `privileges`.
fn privilege_name(privileges: u64) -> &'static str {
    NAMES[privileges.trailing_zeros() as usize % NAMES.len()]
}

/// string_to_privilege: a privilege's name as GRANT writes it, folded. RULE, a privilege of old,
/// is none.
pub fn privilege_of(name: &str) -> Result<u64> {
    Ok(match name {
        "insert" => INSERT,
        "select" => SELECT,
        "update" => UPDATE,
        "delete" => DELETE,
        "truncate" => TRUNCATE,
        "references" => REFERENCES,
        "trigger" => TRIGGER,
        "execute" => EXECUTE,
        "usage" => USAGE,
        "create" => CREATE,
        "temporary" | "temp" => TEMPORARY,
        "connect" => CONNECT,
        "set" => SET,
        "alter system" => ALTER_SYSTEM,
        "maintain" => MAINTAIN,
        "rule" => 0,
        _ => bail!(Refusal::new(
            "42601",
            format!("unrecognized privilege type \"{name}\"")
        )),
    })
}

// --- Postgres's ACL algorithms (acl.c) ----------------------------------------------------------

/// aclmask: which of `mask` `role` holds, directly, through PUBLIC or through the roles whose
/// privileges it has; the owner holds every grant option. `all`: stop only when every one is found
/// (ACLMASK_ALL), else at the first (ACLMASK_ANY).
fn aclmask(acl: &[AclItem], role: i64, owner: i64, mask: u64, all: bool, auth: &Auth) -> u64 {
    if mask == 0 {
        return 0;
    }
    let done = |result: u64| if all { result == mask } else { result != 0 };
    let mut result = 0;
    if mask & ALL_GOPTIONS != 0 && auth.has_privs_of_role(role, owner) {
        result = mask & ALL_GOPTIONS;
        if done(result) {
            return result;
        }
    }
    for a in acl {
        if a.grantee == PUBLIC || a.grantee == role {
            result |= a.rights & mask;
            if done(result) {
                return result;
            }
        }
    }
    let mut remaining = mask & !result;
    for a in acl {
        if a.grantee == PUBLIC || a.grantee == role {
            continue;
        }
        if a.rights & remaining != 0 && auth.has_privs_of_role(role, a.grantee) {
            result |= a.rights & mask;
            if done(result) {
                return result;
            }
            remaining = mask & !result;
        }
    }
    result
}

/// aclmask_direct: as aclmask, of grants to `role` itself only.
fn aclmask_direct(acl: &[AclItem], role: i64, owner: i64, mask: u64) -> u64 {
    if mask == 0 {
        return 0;
    }
    let mut result = 0;
    if mask & ALL_GOPTIONS != 0 && role == owner {
        result = mask & ALL_GOPTIONS;
        if result == mask {
            return result;
        }
    }
    for a in acl.iter().filter(|a| a.grantee == role) {
        result |= a.rights & mask;
        if result == mask {
            return result;
        }
    }
    result
}

/// aclupdate: adds or removes `change`'s rights in the item of its grantee and grantor, which goes
/// once it holds none; grant options it removes take what was granted through them along, which
/// `cascade` allows.
fn aclupdate(
    acl: &[AclItem],
    change: &AclItem,
    add: bool,
    owner: i64,
    cascade: bool,
    auth: &Auth,
) -> Result<Vec<AclItem>> {
    if add && change.goptions() != 0 {
        check_circularity(acl, change, owner, auth)?;
    }
    let mut new = acl.to_vec();
    let dst = match new
        .iter()
        .position(|a| a.grantee == change.grantee && a.grantor == change.grantor)
    {
        Some(i) => i,
        None => {
            new.push(AclItem {
                grantee: change.grantee,
                grantor: change.grantor,
                rights: 0,
            });
            new.len() - 1
        }
    };
    let old_goptions = new[dst].goptions();
    if add {
        new[dst].rights |= change.rights;
    } else {
        new[dst].rights &= !change.rights;
    }
    let new_goptions = new[dst].goptions();
    if new[dst].rights == 0 {
        new.remove(dst);
    }
    if old_goptions & !new_goptions != 0 {
        new = recursive_revoke(
            new,
            change.grantee,
            option_to_privs(old_goptions & !new_goptions),
            owner,
            cascade,
            auth,
        )?;
    }
    Ok(new)
}

/// recursive_revoke: what `grantee` granted of `revoke`, which it no longer may, goes too.
fn recursive_revoke(
    mut acl: Vec<AclItem>,
    grantee: i64,
    mut revoke: u64,
    owner: i64,
    cascade: bool,
    auth: &Auth,
) -> Result<Vec<AclItem>> {
    if grantee == owner {
        return Ok(acl);
    }
    let still = aclmask(&acl, grantee, owner, goptions_for(revoke), true, auth);
    revoke &= !option_to_privs(still);
    if revoke == 0 {
        return Ok(acl);
    }
    while let Some(i) = acl
        .iter()
        .position(|a| a.grantor == grantee && a.privs() & revoke != 0)
    {
        ensure!(
            cascade,
            Refusal::new("2BP01", "dependent privileges exist")
                .hint("Use CASCADE to revoke them too.")
        );
        let change = AclItem {
            grantee: acl[i].grantee,
            grantor: grantee,
            rights: revoke | goptions_for(revoke),
        };
        acl = aclupdate(&acl, &change, false, owner, cascade, auth)?;
    }
    Ok(acl)
}

/// check_circularity: a grant option goes to `change`'s grantee only if its grantor holds it
/// otherwise than through that grantee.
fn check_circularity(acl: &[AclItem], change: &AclItem, owner: i64, auth: &Auth) -> Result<()> {
    if change.grantor == owner {
        return Ok(());
    }
    let mut acl = acl.to_vec();
    while let Some(item) = acl
        .iter()
        .find(|a| a.grantee == change.grantee && a.goptions() != 0)
        .copied()
    {
        acl = aclupdate(&acl, &item, false, owner, true, auth)?;
    }
    let own = aclmask(&acl, change.grantor, owner, change.goptions(), true, auth);
    ensure!(
        option_to_privs(change.goptions()) & !option_to_privs(own) == 0,
        Refusal::new(
            "0LP01",
            "grant options cannot be granted back to your own grantor"
        )
    );
    Ok(())
}

/// select_best_grantor: the role `role` grants as, and the grant options it has of `privileges`:
/// the owner for the owner or a superuser; else the role whose privileges it has that holds them
/// all, or the most of them.
fn select_best_grantor(
    role: i64,
    privileges: u64,
    acl: &[AclItem],
    owner: i64,
    auth: &Auth,
) -> (i64, u64) {
    let needed = goptions_for(privileges);
    if role == owner || auth.superuser(role) {
        return (owner, needed);
    }
    let (mut grantor, mut goptions, mut count) = (role, 0, 0);
    for other in auth.privileges_of(role) {
        let held = aclmask_direct(acl, other, owner, needed);
        if held == needed {
            return (other, held);
        }
        if held != 0 && held.count_ones() > count {
            (grantor, goptions, count) = (other, held, held.count_ones());
        }
    }
    (grantor, goptions)
}

/// aclnewowner: the ACL with `new` in place of `old` as grantee and grantor, entries it then has
/// twice merged into the first.
pub fn new_owner(acl: &[AclItem], old: i64, new: i64) -> Vec<AclItem> {
    let mut out: Vec<AclItem> = Vec::with_capacity(acl.len());
    for a in acl {
        let swap = |oid: i64| if oid == old { new } else { oid };
        let item = AclItem {
            grantee: swap(a.grantee),
            grantor: swap(a.grantor),
            rights: a.rights,
        };
        match out
            .iter_mut()
            .find(|o| o.grantee == item.grantee && o.grantor == item.grantor)
        {
            Some(o) => o.rights |= item.rights,
            None => out.push(item),
        }
    }
    out
}

// --- Checking ---------------------------------------------------------------------------------------

/// pg_class_aclmask and pg_namespace_aclmask: which of `mask` `role` holds on `object`. Superusers
/// hold all; pg_read_all_data reads, pg_write_all_data writes and pg_maintain maintains every
/// relation, and the first two use every schema.
pub fn object_mask(
    auth: &Auth,
    role: i64,
    class: Class,
    object: &Object,
    mask: u64,
    all: bool,
) -> u64 {
    // pg_attribute_aclmask: the column's own grants, none without an ACL, and no superuser's or
    // predefined role's rights, which its relation's check gives.
    if class == Class::Column {
        return (object.acl.as_ref())
            .map_or(0, |acl| aclmask(acl, role, object.owner, mask, all, auth));
    }
    if auth.superuser(role) {
        return mask;
    }
    let mut result = aclmask(&object.acl(class), role, object.owner, mask, all, auth);
    match class {
        Class::Relation => {
            if mask & SELECT != 0
                && result & SELECT == 0
                && auth.has_privs_of_role(role, PG_READ_ALL_DATA)
            {
                result |= SELECT;
            }
            let write = INSERT | UPDATE | DELETE;
            if mask & write != 0
                && result & write == 0
                && auth.has_privs_of_role(role, PG_WRITE_ALL_DATA)
            {
                result |= mask & write;
            }
            if mask & MAINTAIN != 0
                && result & MAINTAIN == 0
                && auth.has_privs_of_role(role, PG_MAINTAIN)
            {
                result |= MAINTAIN;
            }
        }
        Class::Namespace => {
            if mask & USAGE != 0
                && result & USAGE == 0
                && (auth.has_privs_of_role(role, PG_READ_ALL_DATA)
                    || auth.has_privs_of_role(role, PG_WRITE_ALL_DATA))
            {
                result |= USAGE;
            }
        }
        Class::Database | Class::Column | Class::Type => {}
    }
    result
}

/// pg_class_ownercheck for current_user, as DROP, ALTER, CREATE INDEX and CREATE OR REPLACE VIEW
/// check it: `must be owner of table|view|index name`.
pub fn check_owner(created: i64, kind: &str, name: &str) -> Result<()> {
    let auth = crate::roles::current();
    let user = crate::roles::current_user_oid(&auth)?;
    let owner = auth.object(Class::Relation, created).owner;
    ensure!(
        auth.has_privs_of_role(user, owner),
        Refusal::new("42501", format!("must be owner of {kind} {name}"))
    );
    Ok(())
}

/// Refuses unless current_user holds all of `mask` on the table `created` (TRUNCATE's check).
pub fn check_table(created: i64, name: &str, mask: u64) -> Result<()> {
    let auth = crate::roles::current();
    let user = crate::roles::current_user_oid(&auth)?;
    let object = auth.object(Class::Relation, created);
    ensure!(
        object_mask(&auth, user, Class::Relation, &object, mask, true) & mask == mask,
        Refusal::new("42501", format!("permission denied for table {name}"))
    );
    Ok(())
}

// --- GRANT and REVOKE ---------------------------------------------------------------------------

/// What GRANT or REVOKE names ON.
#[derive(Clone, Debug)]
pub enum Target {
    /// [TABLE] names, each perhaps qualified by its schema.
    Tables(Vec<(Option<String>, String)>),
    /// ALL TABLES IN SCHEMA names.
    AllTables(Vec<String>),
    Schemas(Vec<String>),
    Databases(Vec<String>),
    /// TYPE names, or DOMAIN names (`domain`).
    Types {
        names: Vec<datafusion::sql::sqlparser::ast::ObjectName>,
        domain: bool,
    },
    /// ALTER DEFAULT PRIVILEGES' ON TABLES and the like: new objects, none named (Postgres's
    /// ACL_TARGET_DEFAULTS).
    Defaults(DefaultKind),
}

/// ALTER DEFAULT PRIVILEGES [FOR ROLE roles] [IN SCHEMA schemas] GRANT or REVOKE.
#[derive(Clone, Debug)]
pub struct DefaultPrivileges {
    /// None named: current_user.
    pub roles: Vec<Spec>,
    /// None named: every schema.
    pub schemas: Vec<String>,
    /// Its target Target::Defaults.
    pub grant: Grant,
}

/// A privilege a GRANT or REVOKE names: its name (None: ALL), folded, and its column list.
pub type Privilege = (Option<String>, Option<Vec<String>>);

/// A GRANT or REVOKE of privileges on objects.
#[derive(Clone, Debug)]
pub struct Grant {
    pub grant: bool,
    /// None: ALL [PRIVILEGES].
    pub privileges: Option<Vec<Privilege>>,
    pub target: Target,
    pub grantees: Vec<Spec>,
    /// WITH GRANT OPTION, or REVOKE GRANT OPTION FOR.
    pub grant_option: bool,
    pub granted_by: Option<Spec>,
    pub cascade: bool,
}

/// A table or view of meta, as a statement's transaction sees it.
#[derive(Clone, Debug)]
pub struct Relation {
    pub name: String,
    pub created: i64,
    pub view: bool,
    /// Its columns' names and attnums (`column_id`).
    pub columns: Vec<(String, i16)>,
}

impl Relation {
    /// getObjectDescription's words for it.
    pub fn describe(&self) -> String {
        let kind = if self.view { "view" } else { "table" };
        format!("{kind} {}", crate::roles::quote_identifier(&self.name))
    }

    pub fn oid(&self) -> i64 {
        16384 + self.created
    }

    /// The columns GRANT and REVOKE know: a table's system columns first, as their attnums order
    /// them, then its own.
    fn grantable_columns(&self) -> Vec<(String, i16)> {
        let system = SYSTEM_COLUMNS.iter().filter(|_| !self.view);
        (system.map(|(name, attnum)| (name.to_string(), *attnum)))
            .chain(self.columns.iter().cloned())
            .collect()
    }
}

/// The tables and views, in the order they were created, as Postgres scans pg_class.
pub async fn relations(client: &impl GenericClient) -> Result<Vec<Relation>> {
    let rows = client
        .query(
            "SELECT t.name, t.created, false, \
                    ARRAY(SELECT c.name FROM strata_columns c WHERE c.table_name = t.name \
                          ORDER BY c.attnum), \
                    ARRAY(SELECT c.attnum FROM strata_columns c WHERE c.table_name = t.name \
                          ORDER BY c.attnum) \
             FROM strata_tables t \
             UNION ALL SELECT name, created, true, columns, \
                    ARRAY(SELECT i::smallint FROM generate_series(1, cardinality(columns)) i) \
             FROM strata_views ORDER BY 2",
            &[],
        )
        .await?;
    Ok(rows
        .iter()
        .map(|r| {
            let names: Vec<String> = r.get(3);
            let attnums: Vec<i16> = r.get(4);
            Relation {
                name: r.get(0),
                created: r.get(1),
                view: r.get(2),
                columns: names.into_iter().zip(attnums).collect(),
            }
        })
        .collect())
}

/// One object a GRANT or REVOKE changes.
struct Granted {
    class: Class,
    id: i64,
    name: String,
    /// What ExecGrant refuses of the object once the privileges named are checked: an index
    /// (ExecGrant_Relation), an array or a domain that is none (ExecGrant_Type_check). Its
    /// SQLSTATE, message and hint.
    refused: Option<crate::udt::Refused>,
    /// A relation's columns (Relation::grantable_columns).
    columns: Vec<(String, i16)>,
}

/// merge_acl_with_grant: `acl` with `privileges` of `stmt` granted to or revoked from each of
/// `grantees`, as `grantor`.
fn merge_grant(
    acl: &[AclItem],
    stmt: &Grant,
    grantees: &[i64],
    privileges: u64,
    grantor: i64,
    owner: i64,
    auth: &Auth,
) -> Result<Vec<AclItem>> {
    let mut new = acl.to_vec();
    for &grantee in grantees {
        ensure!(
            !(stmt.grant && stmt.grant_option && grantee == PUBLIC),
            Refusal::new("0LP01", "grant options can only be granted to roles")
        );
        let privs = if stmt.grant || !stmt.grant_option {
            privileges
        } else {
            0
        };
        let goptions = if !stmt.grant || stmt.grant_option {
            goptions_for(privileges)
        } else {
            0
        };
        let change = AclItem {
            grantee,
            grantor,
            rights: privs | goptions,
        };
        new = aclupdate(&new, &change, stmt.grant, owner, stmt.cascade, auth)?;
    }
    Ok(new)
}

impl crate::roles::Writer<'_> {
    /// Postgres's ExecuteGrantStmt and ExecGrant_Relation / ExecGrant_Namespace.
    pub(crate) async fn grant_objects(&mut self, me: &Me, stmt: Grant) -> Result<()> {
        if let Some(spec) = &stmt.granted_by {
            let grantor = self.spec_oid(me, spec)?;
            ensure!(
                grantor == me.current,
                Refusal::new("0A000", "grantor must be current user")
            );
        }
        let objects = self.grant_targets(&stmt.target).await?;
        let mut grantees = Vec::new();
        for spec in &stmt.grantees {
            grantees.push(match spec {
                Spec::Public => PUBLIC,
                spec => self.spec_oid(me, spec)?,
            });
        }
        let (all_privileges, what) = match stmt.target {
            Target::Schemas(_) => (ALL_SCHEMA, "schema"),
            Target::Databases(_) => (ALL_DATABASE, "database"),
            Target::Types { domain: false, .. } => (USAGE, "type"),
            Target::Types { domain: true, .. } => (USAGE, "domain"),
            Target::Tables(_) | Target::AllTables(_) => (ALL_RELATION | ALL_SEQUENCE, "relation"),
            Target::Defaults(_) => unreachable!("alter_default_privileges runs those"),
        };
        let mut privileges = 0;
        // Of columns, by name (None: ALL): checked against each relation, as ExecGrant_Relation
        // does.
        let mut column_privileges: Vec<(Option<&str>, &[String])> = Vec::new();
        for (name, listed) in stmt.privileges.iter().flatten() {
            if let Some(columns) = listed {
                ensure!(
                    what == "relation",
                    Refusal::new("0LP01", "column privileges are only valid for relations")
                );
                column_privileges.push((name.as_deref(), columns));
                continue;
            }
            let Some(name) = name else { continue };
            let privilege = privilege_of(name)?;
            ensure!(
                privilege & !all_privileges == 0,
                Refusal::new(
                    "0LP01",
                    format!(
                        "invalid privilege type {} for {what}",
                        privilege_name(privilege)
                    )
                )
            );
            privileges |= privilege;
        }
        for object in objects {
            if let Some((code, message, hint)) = &object.refused {
                let refusal = Refusal::new(code, message.clone());
                bail!(match hint {
                    Some(hint) => refusal.hint(hint.clone()),
                    None => refusal,
                });
            }
            let class = object.class;
            let mut this = match stmt.privileges {
                None => class.all_rights(),
                Some(_) => privileges,
            };
            if class == Class::Relation && this & !ALL_RELATION != 0 {
                bail!(Refusal::new(
                    "0LP01",
                    format!(
                        "invalid privilege type {} for table",
                        privilege_name(this & !ALL_RELATION)
                    )
                ));
            }
            let current = self.auth.object(class, object.id);
            let acl = current.acl(class);
            // Each column's privileges, by attnum. A REVOKE takes what it takes from the relation
            // from each of its columns too, as the standard has it.
            let mut columns: std::collections::BTreeMap<i16, u64> = Default::default();
            if !stmt.grant && this & ALL_COLUMN != 0 {
                for (_, attnum) in &object.columns {
                    *columns.entry(*attnum).or_default() |= this & ALL_COLUMN;
                }
            }
            // GRANT RULE grants nothing, and leaves the ACL as it is.
            if this != 0 {
                let (grantor, goptions) =
                    select_best_grantor(me.current, this, &acl, current.owner, &self.auth);
                this = self.restrict_and_check(
                    stmt.grant,
                    goptions,
                    stmt.privileges.is_none(),
                    this,
                    grantor,
                    class,
                    &current,
                    &object.name,
                    None,
                )?;
                let new = merge_grant(
                    &acl,
                    &stmt,
                    &grantees,
                    this,
                    grantor,
                    current.owner,
                    &self.auth,
                )?;
                let object_now = Object {
                    owner: current.owner,
                    acl: Some(new),
                };
                self.put_object(class, object.id, object_now).await?;
            }
            for (name, listed) in &column_privileges {
                let privilege = match name {
                    None => ALL_COLUMN,
                    Some(name) => privilege_of(name)?,
                };
                ensure!(
                    privilege & !ALL_COLUMN == 0,
                    Refusal::new(
                        "0LP01",
                        format!(
                            "invalid privilege type {} for column",
                            privilege_name(privilege)
                        )
                    )
                );
                for column in *listed {
                    let Some((_, attnum)) = object.columns.iter().find(|(c, _)| c == column) else {
                        bail!(Refusal::new(
                            "42703",
                            format!(
                                "column \"{column}\" of relation \"{}\" does not exist",
                                object.name
                            )
                        ));
                    };
                    *columns.entry(*attnum).or_default() |= privilege;
                }
            }
            // ExecGrant_Attribute, in attnum order: the grantor as of the relation's ACL before
            // the statement and the column's together.
            for (attnum, privileges) in columns {
                if privileges == 0 {
                    continue;
                }
                let name = &(object.columns.iter())
                    .find(|(_, a)| *a == attnum)
                    .expect("a column of the relation")
                    .0;
                let id = column_id(object.id, attnum);
                let column = Object {
                    owner: current.owner,
                    acl: self.auth.object(Class::Column, id).acl,
                };
                let column_acl = column.acl(Class::Column);
                let merged: Vec<AclItem> = acl.iter().chain(&column_acl).copied().collect();
                let (grantor, goptions) =
                    select_best_grantor(me.current, privileges, &merged, current.owner, &self.auth);
                let privileges = self.restrict_and_check(
                    stmt.grant,
                    goptions,
                    privileges == ALL_COLUMN,
                    privileges,
                    grantor,
                    Class::Column,
                    &column,
                    &object.name,
                    Some((name, &current)),
                )?;
                let new = merge_grant(
                    &column_acl,
                    &stmt,
                    &grantees,
                    privileges,
                    grantor,
                    current.owner,
                    &self.auth,
                )?;
                // An ACL left empty is none: attacl NULL.
                let column_now = Object {
                    owner: current.owner,
                    acl: (!new.is_empty()).then_some(new),
                };
                self.put_object(Class::Column, id, column_now).await?;
            }
        }
        Ok(())
    }

    /// restrict_and_check_grant: what of `privileges` may be granted or revoked as `grantor`,
    /// with the standard's warnings; none at all and no privilege on the object is an error.
    /// `column`: of the relation `name`, that object, on which any privilege of a column's will
    /// do too, as pg_aclmask has it for a column.
    #[allow(clippy::too_many_arguments)]
    fn restrict_and_check(
        &self,
        grant: bool,
        goptions: u64,
        all_privs: bool,
        privileges: u64,
        grantor: i64,
        class: Class,
        object: &Object,
        name: &str,
        column: Option<(&str, &Object)>,
    ) -> Result<u64> {
        let whole = class.all_rights();
        if goptions == 0 {
            let any = |class, object| {
                object_mask(
                    &self.auth,
                    grantor,
                    class,
                    object,
                    whole | goptions_for(whole),
                    false,
                )
            };
            let relation = column.map_or(0, |(_, relation)| any(Class::Relation, relation));
            if any(class, object) | relation == 0 {
                let column = column.map(|(column, _)| column);
                let what = match (class, column) {
                    (_, Some(column)) => format!("column \"{column}\" of relation \"{name}\""),
                    (Class::Relation, None) => format!("table {name}"),
                    (Class::Namespace, None) => format!("schema {name}"),
                    (Class::Database | Class::Column, None) => format!("database {name}"),
                    (Class::Type, None) => format!("type {name}"),
                };
                bail!(Refusal::new(
                    "42501",
                    format!("permission denied for {what}")
                ));
            }
        }
        let this = privileges & option_to_privs(goptions);
        let what = match column {
            Some((column, _)) => format!("column \"{column}\" of relation \"{name}\""),
            None => format!("\"{name}\""),
        };
        let warn = |code: &'static str, message: String| raise_warning_code(code, message);
        if grant {
            if this == 0 {
                warn("01007", format!("no privileges were granted for {what}"));
            } else if !all_privs && this != privileges {
                warn(
                    "01007",
                    format!("not all privileges were granted for {what}"),
                );
            }
        } else if this == 0 {
            warn(
                "01006",
                format!("no privileges could be revoked for {what}"),
            );
        } else if !all_privs && this != privileges {
            warn(
                "01006",
                format!("not all privileges could be revoked for {what}"),
            );
        }
        Ok(this)
    }

    /// objectNamesToOids and objectsInSchemaToOids.
    async fn grant_targets(&self, target: &Target) -> Result<Vec<Granted>> {
        let relations = relations(self.tx).await?;
        let schema_exists = |name: &str| -> Result<()> {
            ensure!(
                name == "public",
                Refusal::new("3F000", format!("schema \"{name}\" does not exist"))
            );
            Ok(())
        };
        let mut out = Vec::new();
        match target {
            Target::Tables(names) => {
                for (schema, name) in names {
                    if let Some(schema) = schema {
                        if schema == "pg_catalog" || schema == "information_schema" {
                            bail!(Refusal::unsupported(format!(
                                "privileges on {schema}'s relations are not supported"
                            )));
                        }
                        schema_exists(schema)?;
                    }
                    let Some(r) = relations.iter().find(|r| r.name == *name) else {
                        let index = self
                            .tx
                            .query_opt(
                                "SELECT created FROM strata_indexes WHERE name = $1",
                                &[name],
                            )
                            .await?;
                        if let Some(index) = index {
                            out.push(Granted {
                                class: Class::Relation,
                                id: index.get(0),
                                name: name.clone(),
                                refused: Some(("42809", format!("\"{name}\" is an index"), None)),
                                columns: Vec::new(),
                            });
                            continue;
                        }
                        let shown = match schema {
                            Some(schema) => format!("{schema}.{name}"),
                            None => name.clone(),
                        };
                        bail!(Refusal::new(
                            "42P01",
                            format!("relation \"{shown}\" does not exist")
                        ));
                    };
                    out.push(Granted {
                        class: Class::Relation,
                        id: r.created,
                        name: r.name.clone(),
                        refused: None,
                        columns: r.grantable_columns(),
                    });
                }
            }
            Target::AllTables(schemas) => {
                for schema in schemas {
                    schema_exists(schema)?;
                    out.extend(relations.iter().map(|r| Granted {
                        class: Class::Relation,
                        id: r.created,
                        name: r.name.clone(),
                        refused: None,
                        columns: r.grantable_columns(),
                    }));
                }
            }
            Target::Schemas(schemas) => {
                for schema in schemas {
                    schema_exists(schema)?;
                    out.push(Granted {
                        class: Class::Namespace,
                        id: PUBLIC_SCHEMA,
                        name: schema.clone(),
                        refused: None,
                        columns: Vec::new(),
                    });
                }
            }
            Target::Databases(names) => {
                let database = self.state.database();
                for name in names {
                    ensure!(
                        *name == database,
                        Refusal::new("3D000", format!("database \"{name}\" does not exist"))
                    );
                    out.push(Granted {
                        class: Class::Database,
                        id: DATABASE,
                        name: name.clone(),
                        refused: None,
                        columns: Vec::new(),
                    });
                }
            }
            Target::Types { names, domain } => {
                let database = self.state.database();
                for name in names {
                    let (id, name, refused) = crate::udt::grant_target(
                        &self.auth.types,
                        &relations,
                        name,
                        &database,
                        *domain,
                    )?;
                    out.push(Granted {
                        class: Class::Type,
                        id,
                        name,
                        refused,
                        columns: Vec::new(),
                    });
                }
            }
            Target::Defaults(_) => unreachable!("alter_default_privileges runs those"),
        }
        Ok(out)
    }

    async fn put_object(&mut self, class: Class, id: i64, object: Object) -> Result<()> {
        store(self.tx, class, id, &object).await?;
        self.auth.put_object(class, id, object);
        Ok(())
    }
}

/// ALTER TABLE or VIEW `relation` OWNER TO `owner`; `view`: ALTER VIEW.
#[derive(Clone, Debug)]
pub struct OwnerChange {
    pub relation: String,
    pub view: bool,
    pub if_exists: bool,
    pub owner: Spec,
}

/// ALTER DATABASE `database` OWNER TO, RENAME TO, its options, SET TABLESPACE or REFRESH
/// COLLATION VERSION.
#[derive(Clone, Debug)]
pub struct DatabaseChange {
    pub database: String,
    pub action: DatabaseAction,
}

#[derive(Clone, Debug)]
pub enum DatabaseAction {
    Owner(Spec),
    Rename(String),
    /// [WITH] ALLOW_CONNECTIONS, CONNECTION LIMIT and IS_TEMPLATE, each at most once.
    Options(DatabaseOptions),
    /// SET TABLESPACE, or the option TABLESPACE alone: its value, None for DEFAULT.
    Tablespace(Option<String>),
    RefreshCollation,
}

#[derive(Clone, Debug, Default)]
pub struct DatabaseOptions {
    pub allow_connections: Option<OptionValue>,
    pub connection_limit: Option<OptionValue>,
    pub is_template: Option<OptionValue>,
}

/// An option's value as the grammar hands it to defGetBoolean and defGetInt32.
#[derive(Clone, Debug)]
pub enum OptionValue {
    Default,
    Integer(i32),
    /// A string, a word, or a number that is no int4.
    Text(String),
}

/// pg_database's datconnlimit and datistemplate (strata_database).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DatabaseFlags {
    pub connlimit: i32,
    pub is_template: bool,
}

impl Default for DatabaseFlags {
    fn default() -> Self {
        Self {
            connlimit: -1,
            is_template: false,
        }
    }
}

pub async fn load_database(client: &impl GenericClient) -> Result<DatabaseFlags> {
    let row = client
        .query_opt(
            "SELECT connlimit, is_template FROM strata_database WHERE id = $1",
            &[&DATABASE],
        )
        .await?;
    Ok(row.map_or_else(DatabaseFlags::default, |r| DatabaseFlags {
        connlimit: r.get(0),
        is_template: r.get(1),
    }))
}

/// defGetBoolean: DEFAULT is the option's default.
fn option_boolean(name: &str, value: &OptionValue, default: bool) -> Result<bool> {
    let refused = || Refusal::new("42601", format!("{name} requires a Boolean value"));
    Ok(match value {
        OptionValue::Default => default,
        OptionValue::Integer(0) => false,
        OptionValue::Integer(1) => true,
        OptionValue::Integer(_) => bail!(refused()),
        OptionValue::Text(text) => match text.to_ascii_lowercase().as_str() {
            "true" | "on" => true,
            "false" | "off" => false,
            _ => bail!(refused()),
        },
    })
}

impl DatabaseOptions {
    /// Postgres's AlterDatabase before it looks the database up: ALLOW_CONNECTIONS, then
    /// IS_TEMPLATE, then CONNECTION LIMIT, whatever their order in the statement.
    fn values(&self) -> Result<(Option<bool>, Option<i32>, Option<bool>)> {
        let allow = (self.allow_connections.as_ref())
            .map(|v| option_boolean("allow_connections", v, true))
            .transpose()?;
        let template = (self.is_template.as_ref())
            .map(|v| option_boolean("is_template", v, false))
            .transpose()?;
        let limit = match &self.connection_limit {
            None => None,
            Some(OptionValue::Default) => Some(-1),
            Some(OptionValue::Integer(n)) => {
                ensure!(
                    *n >= -1,
                    Refusal::new("22023", format!("invalid connection limit: {n}"))
                );
                Some(*n)
            }
            Some(OptionValue::Text(_)) => bail!(Refusal::new(
                "42601",
                "connection_limit requires an integer value"
            )),
        };
        Ok((allow, limit, template))
    }
}

impl crate::roles::Writer<'_> {
    /// Postgres's AlterDatabaseOwner, RenameDatabase, AlterDatabase, movedb and
    /// AlterDatabaseRefreshColl, of the one database there is: every session's current one, which
    /// cannot be renamed, refuse connections or move.
    pub(crate) async fn alter_database(
        &mut self,
        me: &Me,
        current_database: &str,
        change: DatabaseChange,
    ) -> Result<()> {
        let name = &change.database;
        let options = match &change.action {
            DatabaseAction::Options(options) => Some(options.values()?),
            DatabaseAction::Tablespace(None) => {
                bail!(Refusal::new("42601", "tablespace requires a parameter"))
            }
            _ => None,
        };
        ensure!(
            name == current_database,
            Refusal::new("3D000", format!("database \"{name}\" does not exist"))
        );
        let current = self.auth.object(Class::Database, DATABASE);
        // have_createdb_privilege.
        let createdb = (self.auth.by_oid(me.current)).is_some_and(|r| r.createdb)
            || self.auth.superuser(me.current);
        let not_owner = || Refusal::new("42501", format!("must be owner of database {name}"));
        match change.action {
            DatabaseAction::Rename(to) => {
                ensure!(
                    self.auth.has_privs_of_role(me.current, current.owner),
                    not_owner()
                );
                ensure!(
                    createdb,
                    Refusal::new("42501", "permission denied to rename database")
                );
                ensure!(
                    to != *name,
                    Refusal::new("42P04", format!("database \"{to}\" already exists"))
                );
                bail!(Refusal::new("0A000", "current database cannot be renamed"))
            }
            DatabaseAction::Owner(spec) => {
                let new = self.spec_oid(me, &spec)?;
                if new == current.owner {
                    return Ok(());
                }
                ensure!(
                    self.auth.has_privs_of_role(me.current, current.owner),
                    not_owner()
                );
                ensure!(
                    self.auth.member_can_set_role(me.current, new),
                    Refusal::new(
                        "42501",
                        format!("must be able to SET ROLE \"{}\"", self.auth.name_of(new))
                    )
                );
                ensure!(
                    createdb,
                    Refusal::new("42501", "permission denied to change owner of database")
                );
                let object = Object {
                    owner: new,
                    acl: (current.acl.as_ref()).map(|acl| new_owner(acl, current.owner, new)),
                };
                self.put_object(Class::Database, DATABASE, object).await
            }
            DatabaseAction::Options(_) => {
                let (allow, limit, template) = options.expect("values of the options");
                ensure!(
                    self.auth.has_privs_of_role(me.current, current.owner),
                    not_owner()
                );
                // As Postgres refuses it for the database a session is in, lest it lock itself
                // out: here, the only one.
                ensure!(
                    allow != Some(false),
                    Refusal::new("22023", "cannot disallow connections for current database")
                );
                if limit.is_none() && template.is_none() {
                    return Ok(());
                }
                let mut flags = self.auth.database();
                flags.connlimit = limit.unwrap_or(flags.connlimit);
                flags.is_template = template.unwrap_or(flags.is_template);
                self.tx
                    .execute(
                        "INSERT INTO strata_database (id, connlimit, is_template) \
                         VALUES ($1, $2, $3) ON CONFLICT (id) DO UPDATE \
                         SET connlimit = EXCLUDED.connlimit, is_template = EXCLUDED.is_template",
                        &[&DATABASE, &flags.connlimit, &flags.is_template],
                    )
                    .await?;
                self.auth.put_database(flags);
                Ok(())
            }
            DatabaseAction::Tablespace(_) => {
                ensure!(
                    self.auth.has_privs_of_role(me.current, current.owner),
                    not_owner()
                );
                bail!(Refusal::new(
                    "55006",
                    "cannot change the tablespace of the currently open database"
                ))
            }
            DatabaseAction::RefreshCollation => {
                ensure!(
                    self.auth.has_privs_of_role(me.current, current.owner),
                    not_owner()
                );
                // Text compares by bytes (pg_c_utf8), which no library's version changes.
                crate::server::raise_notice("version has not changed".to_owned(), None);
                Ok(())
            }
        }
    }

    /// Postgres's RangeVarCallbackForAlterRelation, then ATExecChangeOwner.
    pub(crate) async fn change_owner(&mut self, me: &Me, change: OwnerChange) -> Result<()> {
        let name = &change.relation;
        let relations = relations(self.tx).await?;
        let Some(r) = relations.iter().find(|r| r.name == *name) else {
            let index = self
                .tx
                .query_opt("SELECT FROM strata_indexes WHERE name = $1", &[name])
                .await?;
            ensure!(
                index.is_none(),
                Refusal::unsupported("changing the owner of an index is not supported")
            );
            ensure!(
                change.if_exists,
                Refusal::new("42P01", format!("relation \"{name}\" does not exist"))
            );
            crate::server::raise_notice(
                format!("relation \"{name}\" does not exist, skipping"),
                None,
            );
            return Ok(());
        };
        let current = self.auth.object(Class::Relation, r.created);
        let kind = if r.view { "view" } else { "table" };
        let not_owner = || Refusal::new("42501", format!("must be owner of {kind} {name}"));
        ensure!(
            self.auth.has_privs_of_role(me.current, current.owner),
            not_owner()
        );
        ensure!(
            !change.view || r.view,
            Refusal::new("42809", format!("\"{name}\" is not a view"))
        );
        let new = self.spec_oid(me, &change.owner)?;
        if new == current.owner {
            return Ok(());
        }
        if !self.auth.superuser(me.current) {
            ensure!(
                self.auth.member_can_set_role(me.current, new),
                Refusal::new(
                    "42501",
                    format!(
                        "must be able to SET ROLE \"{}\"",
                        self.auth.by_oid(new).map_or("", |r| r.name.as_str())
                    )
                )
            );
            let schema = self.auth.object(Class::Namespace, PUBLIC_SCHEMA);
            ensure!(
                object_mask(&self.auth, new, Class::Namespace, &schema, CREATE, false) != 0,
                Refusal::new("42501", "permission denied for schema public")
            );
        }
        let object = Object {
            owner: new,
            acl: (current.acl.as_ref()).map(|acl| new_owner(acl, current.owner, new)),
        };
        self.put_object(Class::Relation, r.created, object).await?;
        self.columns_new_owner(r, current.owner, new).await
    }

    /// ALTER TYPE `name` OWNER TO `owner`, as AlterTypeOwner: the role first, then the type; a
    /// superuser's change, or the owner's to a role it may SET ROLE to which may create in public.
    /// The array has the element's owner and ACL.
    pub(crate) async fn change_type_owner(
        &mut self,
        me: &Me,
        name: &datafusion::sql::sqlparser::ast::ObjectName,
        owner: Spec,
        database: &str,
    ) -> Result<()> {
        let new = self.spec_oid(me, &owner)?;
        let (oid, display) = crate::udt::owner_target(self.tx, &self.auth, name, database).await?;
        let current = self.auth.object(Class::Type, oid);
        if new == current.owner {
            return Ok(());
        }
        if !self.auth.superuser(me.current) {
            ensure!(
                self.auth.has_privs_of_role(me.current, current.owner),
                Refusal::new("42501", format!("must be owner of type {display}"))
            );
            ensure!(
                self.auth.member_can_set_role(me.current, new),
                Refusal::new(
                    "42501",
                    format!(
                        "must be able to SET ROLE \"{}\"",
                        self.auth.by_oid(new).map_or("", |r| r.name.as_str())
                    )
                )
            );
            let schema = self.auth.object(Class::Namespace, PUBLIC_SCHEMA);
            ensure!(
                object_mask(&self.auth, new, Class::Namespace, &schema, CREATE, false) != 0,
                Refusal::new("42501", "permission denied for schema public")
            );
        }
        let object = Object {
            owner: new,
            acl: (current.acl.as_ref()).map(|acl| new_owner(acl, current.owner, new)),
        };
        self.put_object(Class::Type, oid, object).await
    }

    /// change_owner_fix_column_acls: the grants on the columns of `r` as its new owner's.
    async fn columns_new_owner(&mut self, r: &Relation, old: i64, new: i64) -> Result<()> {
        for (_, attnum) in r.grantable_columns() {
            let id = column_id(r.created, attnum);
            let Some(acl) = self.auth.object(Class::Column, id).acl else {
                continue;
            };
            let object = Object {
                owner: new,
                acl: Some(new_owner(&acl, old, new)),
            };
            self.put_object(Class::Column, id, object).await?;
        }
        Ok(())
    }

    /// Postgres's ReassignOwnedObjects and shdepReassignOwned: the relations the roles own become
    /// `to`'s, their ACLs as OWNER TO changes them, without OWNER TO's checks of the new owner.
    /// Grants the roles made on others' objects, and memberships they granted, stay theirs.
    pub(crate) async fn reassign_owned(
        &mut self,
        me: &Me,
        roles: Vec<Spec>,
        to: Spec,
    ) -> Result<()> {
        let olds: Vec<i64> = (roles.iter())
            .map(|spec| self.spec_oid(me, spec))
            .collect::<Result<_>>()?;
        for &old in &olds {
            if !self.auth.has_privs_of_role(me.current, old) {
                return Err(crate::roles::denied(
                    "permission denied to reassign objects",
                    format!(
                        "Only roles with privileges of role \"{}\" may reassign objects owned by it.",
                        self.auth.name_of(old)
                    ),
                ));
            }
        }
        let new = self.spec_oid(me, &to)?;
        if !self.auth.has_privs_of_role(me.current, new) {
            return Err(crate::roles::denied(
                "permission denied to reassign objects",
                format!(
                    "Only roles with privileges of role \"{}\" may reassign objects to it.",
                    self.auth.name_of(new)
                ),
            ));
        }
        let relations = relations(self.tx).await?;
        let database = self.auth.object(Class::Database, DATABASE);
        for old in olds {
            // Built-in roles are pinned: nothing records what they own.
            ensure!(
                old >= crate::roles::FIRST_NORMAL,
                Refusal::new(
                    "2BP01",
                    format!(
                        "cannot reassign ownership of objects owned by role {} because they are \
                         required by the database system",
                        self.auth.name_of(old)
                    )
                )
            );
            if database.owner == old && old != new {
                let object = Object {
                    owner: new,
                    acl: (database.acl.as_ref()).map(|acl| new_owner(acl, old, new)),
                };
                self.put_object(Class::Database, DATABASE, object).await?;
            }
            for r in &relations {
                let current = self.auth.object(Class::Relation, r.created);
                if current.owner != old || old == new {
                    continue;
                }
                let object = Object {
                    owner: new,
                    acl: (current.acl.as_ref()).map(|acl| new_owner(acl, old, new)),
                };
                self.put_object(Class::Relation, r.created, object).await?;
                self.columns_new_owner(r, old, new).await?;
            }
            let types: Vec<i64> = self.auth.types.iter().map(|t| t.oid).collect();
            for oid in types {
                let current = self.auth.object(Class::Type, oid);
                if current.owner != old || old == new {
                    continue;
                }
                let object = Object {
                    owner: new,
                    acl: (current.acl.as_ref()).map(|acl| new_owner(acl, old, new)),
                };
                self.put_object(Class::Type, oid, object).await?;
            }
        }
        Ok(())
    }

    /// DROP OWNED's RemoveRoleFromObjectACL: on each object of another owner whose ACL names
    /// `role`, REVOKE ALL FROM it CASCADE, as the current user, with that REVOKE's choice of
    /// grantor and its warnings. By oid: the database, the public schema, then the relations as
    /// they were created, a relation's REVOKE taking its columns' grants too, then the types.
    pub(crate) async fn revoke_from(&mut self, me: &Me, role: i64, name: &str) -> Result<()> {
        // As grantee only: a grantor other than the owner holds the grant option it granted by
        // (losing it revokes what it granted, CASCADE or an error), so it is a grantee too.
        let names = |acl: &Option<Vec<AclItem>>| {
            (acl.as_ref()).is_some_and(|acl| acl.iter().any(|a| a.grantee == role))
        };
        let names = |object: &Object| object.owner != role && names(&object.acl);
        let mut targets = Vec::new();
        if names(&self.auth.object(Class::Database, DATABASE)) {
            targets.push(Target::Databases(vec![self.state.database()]));
        }
        if names(&self.auth.object(Class::Namespace, PUBLIC_SCHEMA)) {
            targets.push(Target::Schemas(vec!["public".to_owned()]));
        }
        for r in relations(self.tx).await? {
            let relation = self.auth.object(Class::Relation, r.created);
            let columns = (r.grantable_columns().iter()).any(|(_, attnum)| {
                let column = self
                    .auth
                    .object(Class::Column, column_id(r.created, *attnum));
                names(&Object {
                    owner: relation.owner,
                    acl: column.acl,
                })
            });
            if names(&relation) || columns {
                targets.push(Target::Tables(vec![(None, r.name)]));
            }
        }
        for t in self.auth.types.iter() {
            if names(&self.auth.object(Class::Type, t.oid)) {
                targets.push(Target::Types {
                    names: vec![crate::udt::object_name(&t.name)],
                    domain: false,
                });
            }
        }
        for target in targets {
            let revoke = Grant {
                grant: false,
                privileges: None,
                target,
                grantees: vec![Spec::Name(name.to_owned())],
                grant_option: false,
                granted_by: None,
                cascade: true,
            };
            self.grant_objects(me, revoke).await?;
        }
        // Others' default privileges: REVOKE ALL FROM it CASCADE as their role, whoever runs
        // DROP OWNED.
        let named: Vec<DefaultAcl> = (self.auth.default_acls().iter())
            .filter(|d| d.role != role && d.acl.iter().any(|a| a.grantee == role))
            .cloned()
            .collect();
        for entry in named {
            let revoke = Grant {
                grant: false,
                privileges: None,
                target: Target::Defaults(entry.kind),
                grantees: Vec::new(),
                grant_option: false,
                granted_by: None,
                cascade: true,
            };
            let all = entry.kind.all_rights();
            self.set_default(
                entry.role,
                entry.namespace,
                entry.kind,
                &revoke,
                &[role],
                all,
            )
            .await?;
        }
        Ok(())
    }

    /// DROP OWNED's deletion of the default privileges `role` owns.
    pub(crate) async fn drop_defaults(&mut self, role: i64) -> Result<()> {
        let owned: Vec<i64> = (self.auth.default_acls().iter())
            .filter(|d| d.role == role)
            .map(|d| d.id)
            .collect();
        for id in owned {
            self.delete_default(id).await?;
        }
        Ok(())
    }

    /// Postgres's ExecAlterDefaultPrivilegesStmt, in its order: the grantees, the privileges,
    /// then for each role its check and each schema's entry.
    pub(crate) async fn alter_default_privileges(
        &mut self,
        me: &Me,
        stmt: DefaultPrivileges,
    ) -> Result<()> {
        let DefaultPrivileges {
            roles,
            schemas,
            grant,
        } = stmt;
        let Target::Defaults(kind) = grant.target else {
            unreachable!("the parser gives ALTER DEFAULT PRIVILEGES its own target")
        };
        let mut grantees = Vec::new();
        for spec in &grant.grantees {
            grantees.push(match spec {
                Spec::Public => PUBLIC,
                spec => self.spec_oid(me, spec)?,
            });
        }
        let mut privileges = 0;
        for (name, columns) in grant.privileges.iter().flatten() {
            ensure!(
                columns.is_none(),
                Refusal::new("0LP01", "default privileges cannot be set for columns")
            );
            let Some(name) = name else { continue };
            let privilege = privilege_of(name)?;
            ensure!(
                privilege & !kind.all_rights() == 0,
                Refusal::new(
                    "0LP01",
                    format!(
                        "invalid privilege type {} for {}",
                        privilege_name(privilege),
                        kind.what()
                    )
                )
            );
            privileges |= privilege;
        }
        if grant.privileges.is_none() {
            privileges = kind.all_rights();
        }
        let roles = match roles.is_empty() {
            true => vec![None],
            false => roles.iter().map(Some).collect(),
        };
        for spec in roles {
            let role = match spec {
                None => me.current,
                Some(spec) => {
                    let role = self.spec_oid(me, spec)?;
                    ensure!(
                        self.auth.has_privs_of_role(me.current, role),
                        Refusal::new("42501", "permission denied to change default privileges")
                    );
                    role
                }
            };
            if schemas.is_empty() {
                self.set_default(role, 0, kind, &grant, &grantees, privileges)
                    .await?;
            }
            for schema in &schemas {
                if schema == "pg_catalog" || schema == "information_schema" {
                    bail!(Refusal::unsupported(format!(
                        "default privileges in {schema} are not supported"
                    )));
                }
                ensure!(
                    schema == "public",
                    Refusal::new("3F000", format!("schema \"{schema}\" does not exist"))
                );
                ensure!(
                    kind != DefaultKind::Schemas,
                    Refusal::new(
                        "0LP01",
                        "cannot use IN SCHEMA clause when using GRANT/REVOKE ON SCHEMAS"
                    )
                );
                self.set_default(role, PUBLIC_SCHEMA, kind, &grant, &grantees, privileges)
                    .await?;
            }
        }
        Ok(())
    }

    /// SetDefaultACL: `stmt`'s `privileges` granted to or revoked from `grantees` in `role`'s
    /// entry, as `role`. Every schema's starts from acldefault, public's from nothing; an entry
    /// that comes back to that goes.
    async fn set_default(
        &mut self,
        role: i64,
        namespace: i64,
        kind: DefaultKind,
        stmt: &Grant,
        grantees: &[i64],
        privileges: u64,
    ) -> Result<()> {
        let default = match namespace {
            0 => sorted(kind.default_acl(role)),
            _ => Vec::new(),
        };
        let current = (self.auth.default_acls().iter())
            .find(|d| d.role == role && d.namespace == namespace && d.kind == kind)
            .cloned();
        let old = current.as_ref().map_or(&default, |d| &d.acl);
        let new = sorted(merge_grant(
            old, stmt, grantees, privileges, role, role, &self.auth,
        )?);
        if new == default {
            if let Some(current) = current {
                self.delete_default(current.id).await?;
            }
            return Ok(());
        }
        let id = match &current {
            Some(current) => current.id,
            None => (self.tx)
                .query_one("SELECT nextval('strata_table_incarnation')", &[])
                .await?
                .get(0),
        };
        let entry = DefaultAcl {
            id,
            role,
            namespace,
            kind,
            acl: new,
        };
        self.tx
            .execute(
                "INSERT INTO strata_default_acls (id, role, namespace, objtype, acl) \
                 VALUES ($1, $2, $3, $4, $5) ON CONFLICT (id) DO UPDATE SET acl = EXCLUDED.acl",
                &[&id, &role, &namespace, &kind.code(), &flat(&entry.acl)],
            )
            .await?;
        self.auth.put_default(entry);
        Ok(())
    }

    async fn delete_default(&mut self, id: i64) -> Result<()> {
        self.tx
            .execute("DELETE FROM strata_default_acls WHERE id = $1", &[&id])
            .await?;
        self.auth.remove_default(id);
        Ok(())
    }
}

/// DROP ROLE's DETAIL lines of the objects that depend on `role`: those it owns and those whose
/// ACL names it, with the key Postgres sorts the lines by (shared_dependency_comparator): the
/// object's oid, then its column's attnum as unsigned, the object itself first and system
/// columns last.
pub fn dependencies(
    auth: &Auth,
    database: &str,
    relations: &[Relation],
    role: i64,
) -> Vec<((i64, u32), String)> {
    let mut lines = Vec::new();
    let mut add = |key: (i64, u32), object: &Object, describe: String| {
        if object.owner == role {
            lines.push((key, format!("owner of {describe}")));
        } else if object
            .acl
            .as_ref()
            .is_some_and(|acl| acl.iter().any(|a| a.grantee == role || a.grantor == role))
        {
            lines.push((key, format!("privileges for {describe}")));
        }
    };
    add(
        (DATABASE, 0),
        &auth.object(Class::Database, DATABASE),
        format!("database {}", crate::roles::quote_identifier(database)),
    );
    add(
        (PUBLIC_SCHEMA, 0),
        &auth.object(Class::Namespace, PUBLIC_SCHEMA),
        "schema public".to_owned(),
    );
    for r in relations {
        let relation = auth.object(Class::Relation, r.created);
        add((r.oid(), 0), &relation, r.describe());
        // updateAclDependencies records no owner's: the relation's line has it.
        for (name, attnum) in r.grantable_columns() {
            let column = auth.object(Class::Column, column_id(r.created, attnum));
            if relation.owner == role || column.acl.is_none() {
                continue;
            }
            let column = Object {
                owner: relation.owner,
                acl: column.acl,
            };
            let key = (r.oid(), i32::from(attnum) as u32);
            add(key, &column, format!("column {name} of {}", r.describe()));
        }
    }
    for t in auth.types.iter() {
        add(
            (t.oid, 0),
            &auth.object(Class::Type, t.oid),
            format!("type {}", t.display()),
        );
    }
    for entry in auth.default_acls() {
        let object = Object {
            owner: entry.role,
            acl: Some(entry.acl.clone()),
        };
        add((entry.oid(), 0), &object, entry.describe(auth));
    }
    lines
}

// --- has_table_privilege and the like -------------------------------------------------------------

/// has_table_privilege, has_schema_privilege, has_database_privilege, has_column_privilege and
/// has_any_column_privilege, of current_user or of a role given by name or oid, on an object
/// given by name or oid, as Postgres's acl.c answers them.
pub fn functions(relations: &Arc<Relations>) -> Vec<ScalarUDF> {
    [
        (Class::Relation, false),
        (Class::Namespace, false),
        (Class::Database, false),
        (Class::Column, false),
        (Class::Column, true),
        (Class::Type, false),
    ]
    .into_iter()
    .map(|(class, any)| {
        let function = HasPrivilege {
            class,
            any,
            signature: Signature::any(0, Volatility::Stable),
            relations: relations.clone(),
        };
        let arity = function.arity();
        AsyncScalarUDF::new(Arc::new(HasPrivilege {
            signature: Signature::one_of(
                vec![TypeSignature::Any(arity), TypeSignature::Any(arity + 1)],
                Volatility::Stable,
            ),
            ..function
        }))
        .into_scalar_udf()
    })
    .chain([ScalarUDF::new_from_impl(HasRole {
        signature: Signature::one_of(
            vec![TypeSignature::Any(2), TypeSignature::Any(3)],
            Volatility::Stable,
        ),
    })])
    .collect()
}

#[derive(Debug)]
struct HasPrivilege {
    class: Class,
    /// has_any_column_privilege, of a relation's columns, rather than has_column_privilege.
    any: bool,
    signature: Signature,
    relations: Arc<Relations>,
}

impl PartialEq for HasPrivilege {
    fn eq(&self, other: &Self) -> bool {
        (self.class, self.any) == (other.class, other.any)
            && Arc::ptr_eq(&self.relations, &other.relations)
    }
}

impl Eq for HasPrivilege {}

impl std::hash::Hash for HasPrivilege {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        (self.class, self.any).hash(state);
    }
}

fn external(refusal: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(refusal))
}

fn is_text(array: &ArrayRef) -> bool {
    matches!(
        array.data_type(),
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
    )
}

fn texts(array: &ArrayRef) -> DfResult<Vec<Option<String>>> {
    let array = datafusion::arrow::compute::cast(array, &DataType::Utf8)?;
    Ok((array.as_string::<i32>().iter())
        .map(|v| v.map(str::to_owned))
        .collect())
}

fn numbers(array: &ArrayRef) -> DfResult<Vec<Option<i64>>> {
    let array = datafusion::arrow::compute::cast(array, &DataType::Int64)?;
    Ok(array.as_primitive::<Int64Type>().iter().collect())
}

/// convert_any_priv_string: privileges' names, separated by commas, each perhaps WITH GRANT
/// OPTION, in any case.
fn privilege_mask(class: Class, text: &str) -> DfResult<u64> {
    let names: &[(&str, u64)] = match class {
        Class::Relation => &[
            ("SELECT", SELECT),
            ("INSERT", INSERT),
            ("UPDATE", UPDATE),
            ("DELETE", DELETE),
            ("TRUNCATE", TRUNCATE),
            ("REFERENCES", REFERENCES),
            ("TRIGGER", TRIGGER),
            ("MAINTAIN", MAINTAIN),
            ("RULE", 0),
        ],
        Class::Namespace => &[("CREATE", CREATE), ("USAGE", USAGE)],
        Class::Database => &[
            ("CREATE", CREATE),
            ("CONNECT", CONNECT),
            ("TEMPORARY", TEMPORARY),
            ("TEMP", TEMPORARY),
        ],
        Class::Column => &[
            ("SELECT", SELECT),
            ("INSERT", INSERT),
            ("UPDATE", UPDATE),
            ("REFERENCES", REFERENCES),
        ],
        Class::Type => &[("USAGE", USAGE)],
    };
    let mut mask = 0;
    for chunk in text.split(',') {
        let chunk = chunk.trim_matches(|c: char| c.is_ascii_whitespace());
        let found = names.iter().find_map(|(name, bits)| {
            if chunk.eq_ignore_ascii_case(name) {
                Some(*bits)
            } else if chunk.eq_ignore_ascii_case(&format!("{name} WITH GRANT OPTION")) {
                Some(goptions_for(*bits))
            } else {
                None
            }
        });
        mask |= found.ok_or_else(|| {
            external(Refusal::new(
                "22023",
                format!("unrecognized privilege type: \"{chunk}\""),
            ))
        })?;
    }
    Ok(mask)
}

impl HasPrivilege {
    fn name(&self) -> &'static str {
        match (self.class, self.any) {
            (Class::Relation, _) => "has_table_privilege",
            (Class::Namespace, _) => "has_schema_privilege",
            (Class::Database, _) => "has_database_privilege",
            (Class::Column, false) => "has_column_privilege",
            (Class::Column, true) => "has_any_column_privilege",
            (Class::Type, _) => "has_type_privilege",
        }
    }

    /// The arguments but the role's.
    fn arity(&self) -> usize {
        match (self.class, self.any) {
            (Class::Column, false) => 3,
            _ => 2,
        }
    }

    /// The relations' oids `array` names or gives.
    async fn relation_oids(&self, array: &ArrayRef) -> DfResult<Vec<Option<i64>>> {
        if !is_text(array) {
            return numbers(array);
        }
        let names = texts(array)?;
        let names: Vec<Option<&str>> = names.iter().map(|n| n.as_deref()).collect();
        self.relations.text_class_oids(&names).await
    }

    /// The relations of `oids`: None for an oid of none, as Postgres answers NULL.
    async fn relation_objects(
        &self,
        oids: &[Option<i64>],
        auth: &Auth,
    ) -> DfResult<Vec<Option<Object>>> {
        let users: HashMap<i64, ()> = (self.relations.relations().await?.iter())
            .map(|r| (i64::from(r.oid), ()))
            .collect();
        let known = self.relations.class_map(true).await?;
        Ok(oids
            .iter()
            .map(|oid| {
                let oid = (*oid)?;
                if users.contains_key(&oid) {
                    let created = oid - i64::from(crate::relations::FIRST_NORMAL);
                    Some(auth.object(Class::Relation, created))
                } else {
                    system_relation(oid, auth)
                        .or_else(|| known.contains_key(&oid).then(catalog_relation))
                }
            })
            .collect())
    }

    /// The objects of `array`, names or oids: None for an oid of none, as Postgres answers NULL.
    async fn objects(&self, array: &ArrayRef, auth: &Auth) -> DfResult<Vec<Option<Object>>> {
        match self.class {
            Class::Relation | Class::Column => {
                let oids = self.relation_oids(array).await?;
                self.relation_objects(&oids, auth).await
            }
            Class::Namespace => {
                let schema = |name: &str| match name {
                    "public" => Some(auth.object(Class::Namespace, PUBLIC_SCHEMA)),
                    "pg_catalog" | "information_schema" => Some(catalog_schema()),
                    _ => None,
                };
                if is_text(array) {
                    return (texts(array)?.iter())
                        .map(|name| {
                            let Some(name) = name else { return Ok(None) };
                            schema(name).map(Some).ok_or_else(|| {
                                external(Refusal::new(
                                    "3F000",
                                    format!("schema \"{name}\" does not exist"),
                                ))
                            })
                        })
                        .collect();
                }
                Ok((numbers(array)?.into_iter())
                    .map(|oid| match oid? {
                        PUBLIC_SCHEMA => schema("public"),
                        11 => schema("pg_catalog"),
                        n if n == crate::infoschema::namespace() => schema("information_schema"),
                        _ => None,
                    })
                    .collect())
            }
            Class::Database => {
                let database = || auth.object(Class::Database, DATABASE);
                if is_text(array) {
                    return (texts(array)?.iter())
                        .map(|name| {
                            let Some(name) = name else { return Ok(None) };
                            if name != self.relations.database() {
                                return Err(external(Refusal::new(
                                    "3D000",
                                    format!("database \"{name}\" does not exist"),
                                )));
                            }
                            Ok(Some(database()))
                        })
                        .collect();
                }
                Ok((numbers(array)?.into_iter())
                    .map(|oid| (oid? == DATABASE).then(database))
                    .collect())
            }
            // pg_type_aclmask: an array has its element's privileges; a system type is the
            // bootstrap superuser's, with the default ACL.
            Class::Type => {
                let object = |oid: i64| {
                    let types = &auth.types;
                    let user = (types.by_oid(oid).or_else(|| types.by_array_oid(oid)))
                        .map(|t| auth.object(Class::Type, t.oid));
                    user.or_else(|| {
                        let system = u32::try_from(oid)
                            .ok()
                            .and_then(tokio_postgres::types::Type::from_oid)
                            .is_some()
                            || oid == i64::from(crate::vector::OID);
                        system.then(|| unrecorded(Class::Type))
                    })
                };
                if is_text(array) {
                    return (texts(array)?.iter())
                        .map(|name| {
                            let Some(name) = name else { return Ok(None) };
                            let oid = crate::pgcatalog::element_oid("regtype", name)
                                .expect("regtype is an alias")
                                .map_err(external)?;
                            Ok(object(i64::from(oid)))
                        })
                        .collect();
                }
                Ok((numbers(array)?.into_iter())
                    .map(|oid| object(oid?))
                    .collect())
            }
        }
    }
}

impl HasPrivilege {
    /// has_column_privilege, of `columns` by name or attnum (pg_attribute's: its place), and
    /// has_any_column_privilege, without: column_privilege_check and pg_attribute_aclcheck_all.
    /// NULL for a relation or a column number of none; a column name of none is an error.
    async fn columns(
        &self,
        auth: &Auth,
        roles: &[Option<i64>],
        tables: &ArrayRef,
        columns: Option<&ArrayRef>,
        privileges: &[Option<String>],
    ) -> DfResult<Vec<Option<bool>>> {
        let oids = self.relation_oids(tables).await?;
        let objects = self.relation_objects(&oids, auth).await?;
        let users = self.relations.relations().await?;
        let names = self.relations.class_map(true).await?;
        let (by_name, by_number) = match columns {
            Some(c) if is_text(c) => (Some(texts(c)?), None),
            Some(c) => (None, Some(numbers(c)?)),
            None => (None, None),
        };
        let mut out = Vec::with_capacity(roles.len());
        for row in 0..roles.len() {
            let (Some(oid), Some(relation)) = (oids[row], &objects[row]) else {
                out.push(None);
                continue;
            };
            let user = users.iter().find(|r| i64::from(r.oid) == oid);
            // Each column's name, its key's attnum (a system relation's: its place), and whether
            // it is a system column; a table's system columns first, as their attnums order them.
            let attributes: Vec<(String, Option<i16>, bool)> = match user {
                Some(r) => {
                    let system = SYSTEM_COLUMNS.iter().filter(|_| r.def.is_some());
                    (system.map(|(name, attnum)| (name.to_string(), Some(*attnum), true)))
                        .chain(r.columns.iter().map(|(n, a)| (n.clone(), Some(*a), false)))
                        .collect()
                }
                None => (self.relations.system_columns(oid).await?.into_iter())
                    .zip(1..)
                    .map(|(name, attnum)| (name, Some(attnum), false))
                    .collect(),
            };
            let attribute = match (&by_name, &by_number) {
                (Some(by_name), _) => {
                    let Some(name) = &by_name[row] else {
                        out.push(None);
                        continue;
                    };
                    let found = attributes.iter().find(|(n, ..)| n == name);
                    Some(found.ok_or_else(|| {
                        external(Refusal::new(
                            "42703",
                            format!(
                                "column \"{name}\" of relation \"{}\" does not exist",
                                names.get(&oid).map_or("", String::as_str)
                            ),
                        ))
                    })?)
                }
                (_, Some(by_number)) => {
                    let ours = attributes.iter().filter(|(.., system)| !system);
                    let found = match by_number[row] {
                        Some(n) if n > 0 => ours.clone().nth(n as usize - 1),
                        Some(n) => (attributes.iter()).find(|(_, attnum, system)| {
                            *system && Some(n) == attnum.map(i64::from)
                        }),
                        None => None,
                    };
                    let Some(found) = found else {
                        out.push(None);
                        continue;
                    };
                    Some(found)
                }
                (None, None) => None,
            };
            let (Some(role), Some(text)) = (roles[row], &privileges[row]) else {
                out.push(None);
                continue;
            };
            let mask = privilege_mask(Class::Column, text)?;
            // A column's own grants, under its relation's owner.
            let column = |attnum: Option<i16>| -> bool {
                let Some(attnum) = attnum else {
                    return false;
                };
                // A system relation's, as initdb grants them (pg_subscription's).
                let Some(user) = user else {
                    let object = system_column(oid, attnum, auth);
                    return object_mask(auth, role, Class::Column, &object, mask, false) != 0;
                };
                let created = i64::from(user.oid) - i64::from(crate::relations::FIRST_NORMAL);
                let object = Object {
                    owner: relation.owner,
                    acl: auth.object(Class::Column, column_id(created, attnum)).acl,
                };
                object_mask(auth, role, Class::Column, &object, mask, false) != 0
            };
            let table = object_mask(auth, role, Class::Relation, relation, mask, false) != 0;
            out.push(Some(match attribute {
                Some((_, attnum, _)) => column(*attnum) || table,
                None => {
                    table
                        || (attributes.iter()).any(|(_, attnum, system)| !system && column(*attnum))
                }
            }));
        }
        Ok(out)
    }
}

impl ScalarUDFImpl for HasPrivilege {
    fn name(&self) -> &str {
        HasPrivilege::name(self)
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        Err(DataFusionError::Internal(format!(
            "{} runs as an async function",
            HasPrivilege::name(self)
        )))
    }
}

#[async_trait::async_trait]
impl AsyncScalarUDFImpl for HasPrivilege {
    async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let rows = args.number_rows;
        let arrays = (args.args.iter())
            .map(|a| a.to_array(rows))
            .collect::<DfResult<Vec<_>>>()?;
        let auth = crate::roles::current();
        let (users, rest) = match arrays.len() - self.arity() {
            0 => (None, &arrays[..]),
            1 => (Some(&arrays[0]), &arrays[1..]),
            _ => return Err(DataFusionError::Internal("too many arguments".to_owned())),
        };
        let (objects, privileges) = (&rest[0], &rest[rest.len() - 1]);
        // get_role_oid_or_public: `public`, exactly, is PUBLIC.
        let roles: Vec<Option<i64>> = match users {
            None => vec![Some(current_user(&args, &auth)?); rows],
            Some(users) if is_text(users) => (texts(users)?.into_iter())
                .map(|name| {
                    let Some(name) = name else { return Ok(None) };
                    if name == "public" {
                        return Ok(Some(PUBLIC));
                    }
                    auth.role(&name).map(|r| Some(r.oid)).ok_or_else(|| {
                        external(Refusal::new(
                            "42704",
                            format!("role \"{name}\" does not exist"),
                        ))
                    })
                })
                .collect::<DfResult<_>>()?,
            Some(users) => numbers(users)?,
        };
        let privileges = texts(privileges)?;
        if self.class == Class::Column {
            let columns = (!self.any).then(|| &rest[1]);
            let out = self
                .columns(&auth, &roles, objects, columns, &privileges)
                .await?;
            return Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(out))));
        }
        let given = (0..rows)
            .map(|row| objects.is_valid(row))
            .collect::<Vec<_>>();
        let objects = self.objects(objects, &auth).await?;
        let mut out = Vec::with_capacity(rows);
        for row in 0..rows {
            let (Some(role), Some(text), true) = (roles[row], &privileges[row], given[row]) else {
                out.push(None);
                continue;
            };
            let mask = privilege_mask(self.class, text)?;
            // pg_type_aclmask_ext and object_aclmask_ext (a schema's, a database's) let a
            // superuser through before they look the object up: true for an oid of none
            // (measured on Postgres 17), NULL for anyone else.
            if objects[row].is_none()
                && matches!(self.class, Class::Type | Class::Namespace | Class::Database)
                && auth.superuser(role)
            {
                out.push(Some(true));
                continue;
            }
            out.push(
                objects[row]
                    .as_ref()
                    .map(|object| object_mask(&auth, role, self.class, object, mask, false) != 0),
            );
        }
        Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(out))))
    }
}

/// The oid of the statement's current_user, -1 for a role dropped meanwhile.
fn current_user(args: &ScalarFunctionArgs, auth: &Auth) -> DfResult<i64> {
    let user = (args.config_options.extensions)
        .get::<crate::settings::SessionValues>()
        .and_then(|v| v.0.get(crate::settings::CURRENT_USER).cloned())
        .ok_or_else(|| DataFusionError::Internal("no session settings".to_owned()))?;
    Ok(auth.role(&user).map_or(-1, |r| r.oid))
}

/// pg_has_role([user,] role, privileges), roles by name or oid, as acl.c's pg_role_aclcheck
/// answers it: USAGE, the role's privileges; MEMBER, membership; SET, SET ROLE; WITH ADMIN (or
/// GRANT) OPTION, of any, ADMIN. Unlike has_table_privilege's, `public` is no role here, and an
/// oid of none is answered as any role's, not NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
struct HasRole {
    signature: Signature,
}

const ROLE_USAGE: u64 = 1;
const ROLE_MEMBER: u64 = 2;
const ROLE_SET: u64 = 4;
const ROLE_ADMIN: u64 = 8;

/// convert_role_priv_string.
fn role_privilege_mask(text: &str) -> DfResult<u64> {
    let mut mask = 0;
    for chunk in text.split(',') {
        let chunk = chunk.trim_matches(|c: char| c.is_ascii_whitespace());
        let found = [
            ("USAGE", ROLE_USAGE),
            ("MEMBER", ROLE_MEMBER),
            ("SET", ROLE_SET),
        ]
        .iter()
        .find_map(|(name, bit)| {
            if chunk.eq_ignore_ascii_case(name) {
                Some(*bit)
            } else {
                ["GRANT", "ADMIN"]
                    .iter()
                    .any(|o| chunk.eq_ignore_ascii_case(&format!("{name} WITH {o} OPTION")))
                    .then_some(ROLE_ADMIN)
            }
        });
        mask |= found.ok_or_else(|| {
            external(Refusal::new(
                "22023",
                format!("unrecognized privilege type: \"{chunk}\""),
            ))
        })?;
    }
    Ok(mask)
}

impl ScalarUDFImpl for HasRole {
    fn name(&self) -> &str {
        "pg_has_role"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let rows = args.number_rows;
        let arrays = (args.args.iter())
            .map(|a| a.to_array(rows))
            .collect::<DfResult<Vec<_>>>()?;
        let auth = crate::roles::current();
        /// A role argument's values: names or oids.
        enum Roles {
            Names(Vec<Option<String>>),
            Oids(Vec<Option<i64>>),
        }
        let roles_of = |array: &ArrayRef| -> DfResult<Roles> {
            Ok(if is_text(array) {
                Roles::Names(texts(array)?)
            } else {
                Roles::Oids(numbers(array)?)
            })
        };
        let me = Roles::Oids(vec![Some(current_user(&args, &auth)?); rows]);
        let (users, roles) = match &arrays[..] {
            [roles, _] => (me, roles_of(roles)?),
            [users, roles, _] => (roles_of(users)?, roles_of(roles)?),
            _ => return Err(DataFusionError::Internal("too many arguments".to_owned())),
        };
        let privileges = texts(&arrays[arrays.len() - 1])?;
        let present = |roles: &Roles, row: usize| match roles {
            Roles::Names(names) => names[row].is_some(),
            Roles::Oids(oids) => oids[row].is_some(),
        };
        // get_role_oid: by name, which must be a role's; by oid, as it is.
        let oid = |roles: &Roles, row: usize| -> DfResult<i64> {
            match roles {
                Roles::Oids(oids) => Ok(oids[row].unwrap_or_default()),
                Roles::Names(names) => {
                    let name = names[row].as_deref().unwrap_or_default();
                    auth.role(name).map(|r| r.oid).ok_or_else(|| {
                        external(Refusal::new(
                            "42704",
                            format!("role \"{name}\" does not exist"),
                        ))
                    })
                }
            }
        };
        let mut out = Vec::with_capacity(rows);
        for (row, text) in privileges.iter().enumerate() {
            // Strict: a NULL argument answers NULL, before any lookup.
            let Some(text) =
                (text.as_ref()).filter(|_| present(&users, row) && present(&roles, row))
            else {
                out.push(None);
                continue;
            };
            let (user, role) = (oid(&users, row)?, oid(&roles, row)?);
            let mask = role_privilege_mask(text)?;
            out.push(Some(
                (mask & ROLE_ADMIN != 0 && auth.is_admin_of_role(user, role))
                    || (mask & ROLE_MEMBER != 0 && auth.is_member_of_role(user, role))
                    || (mask & ROLE_USAGE != 0 && auth.has_privs_of_role(user, role))
                    || (mask & ROLE_SET != 0 && auth.member_can_set_role(user, role)),
            ));
        }
        Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(out))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(grantee: i64, grantor: i64, rights: u64) -> AclItem {
        AclItem {
            grantee,
            grantor,
            rights,
        }
    }

    fn text(acl: &[AclItem], auth: &Auth) -> String {
        acl_text(acl, auth).join(",")
    }

    #[test]
    fn aclitems_read_as_postgres_prints_them() {
        let auth = crate::roles::tests::auth(&[]);
        let acl = [
            item(20, 10, INSERT | SELECT | goptions_for(SELECT)),
            item(PUBLIC, 20, SELECT),
            item(99, 20, ALL_RELATION),
        ];
        assert_eq!(text(&acl, &auth), "r20=ar*/r10,=r/r20,99=arwdDxtm/r20");
        let mut quoted = String::new();
        putid(&mut quoted, "a \"b\"");
        assert_eq!(quoted, "\"a \"\"b\"\"\"");
    }

    /// 20 owns the table; 21 holds SELECT with its grant option from 20, and granted it to 22.
    fn chain(auth: &Auth) -> Vec<AclItem> {
        let mut acl = default_acl(Class::Relation, 20);
        let with_option = SELECT | goptions_for(SELECT);
        acl = aclupdate(&acl, &item(21, 20, with_option), true, 20, false, auth).unwrap();
        aclupdate(&acl, &item(22, 21, SELECT), true, 20, false, auth).unwrap()
    }

    #[test]
    fn revoking_a_grant_option_takes_what_it_granted_only_with_cascade() {
        let auth = crate::roles::tests::auth(&[]);
        let acl = chain(&auth);
        assert_eq!(text(&acl, &auth), "r20=arwdDxtm/r20,r21=r*/r20,r22=r/r21");
        let revoke = item(21, 20, SELECT | goptions_for(SELECT));
        let refused = aclupdate(&acl, &revoke, false, 20, false, &auth).unwrap_err();
        assert_eq!(refused.to_string(), "dependent privileges exist");
        let revoked = aclupdate(&acl, &revoke, false, 20, true, &auth).unwrap();
        assert_eq!(text(&revoked, &auth), "r20=arwdDxtm/r20");
        // GRANT OPTION FOR: 21 keeps SELECT, 22 loses what came through the option.
        let option = item(21, 20, goptions_for(SELECT));
        let revoked = aclupdate(&acl, &option, false, 20, true, &auth).unwrap();
        assert_eq!(text(&revoked, &auth), "r20=arwdDxtm/r20,r21=r/r20");
    }

    #[test]
    fn grant_options_go_back_to_no_grantor() {
        let auth = crate::roles::tests::auth(&[]);
        let mut acl = default_acl(Class::Relation, 20);
        let with_option = SELECT | goptions_for(SELECT);
        acl = aclupdate(&acl, &item(21, 20, with_option), true, 20, false, &auth).unwrap();
        acl = aclupdate(&acl, &item(22, 21, with_option), true, 20, false, &auth).unwrap();
        let back = aclupdate(&acl, &item(21, 22, with_option), true, 20, false, &auth);
        assert_eq!(
            back.unwrap_err().to_string(),
            "grant options cannot be granted back to your own grantor"
        );
    }

    #[test]
    fn a_new_owner_takes_the_old_one_s_place_merged() {
        let auth = crate::roles::tests::auth(&[]);
        let acl = [item(20, 20, ALL_RELATION), item(21, 20, SELECT)];
        assert_eq!(text(&new_owner(&acl, 20, 21), &auth), "r21=arwdDxtm/r21");
    }

    #[test]
    fn the_best_grantor_holds_the_most_options() {
        // 22 has 21's privileges; 21 holds SELECT's option, 22 INSERT's and UPDATE's.
        let auth = crate::roles::tests::auth(&[(21, 22, 10, false, true, true)]);
        let acl = [
            item(20, 20, ALL_RELATION),
            item(21, 20, SELECT | goptions_for(SELECT)),
            item(22, 20, INSERT | UPDATE | goptions_for(INSERT | UPDATE)),
        ];
        let wanted = SELECT | INSERT | UPDATE;
        assert_eq!(
            select_best_grantor(22, wanted, &acl, 20, &auth),
            (22, goptions_for(INSERT | UPDATE))
        );
        assert_eq!(
            select_best_grantor(22, SELECT, &acl, 20, &auth),
            (21, goptions_for(SELECT))
        );
        assert_eq!(
            select_best_grantor(10, wanted, &acl, 20, &auth),
            (20, goptions_for(wanted))
        );
    }

    #[test]
    fn predefined_roles_read_and_write_every_table() {
        let auth = crate::roles::tests::auth(&[]);
        let table = Object {
            owner: 20,
            acl: None,
        };
        assert_eq!(
            object_mask(&auth, 21, Class::Relation, &table, SELECT, true),
            0
        );
        assert_eq!(
            object_mask(&auth, 20, Class::Relation, &table, SELECT, true),
            SELECT
        );
        assert_eq!(
            object_mask(&auth, 10, Class::Relation, &table, ALL_RELATION, true),
            ALL_RELATION
        );
    }
}
