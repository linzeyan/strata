//! User-defined types: CREATE TYPE … AS ENUM, ALTER TYPE and DROP TYPE, as Postgres 17 runs them.
//!
//! Meta keeps the types (strata_types: a row per type with its array's oid and name, `kind` its
//! typtype) and an enum's labels (strata_enum_labels: enumsortorder as AddEnumLabel computes it,
//! and an order key). The snapshot `Types` rides in the roles' snapshot (roles::Auth), so a type
//! DDL publishes Change::Auth: a block's statements see it until its COMMIT, then every
//! aggregator reloads it (D58).
//!
//! Every partition schema on the leaves has each type, as it has each table, under the name
//! `leaf_name` gives it, which no rename changes: a table's DDL history names the type so, and a
//! rebalance runs that history again after the types (meta::catalog_ddl). An enum there is a
//! domain over text of the C collation, which holds its values' order keys (enums.rs): ADD VALUE,
//! RENAME VALUE, RENAME TO, OWNER TO and SET SCHEMA are meta's alone.
//!
//! Domains, composites and ranges extend this: a `Kind` each, its own rows besides strata_types'
//! (strata_enum_labels is an enum's), its leaf DDL in `leaf_create`, and its pg_type row in
//! pgcatalog.rs's `Types::user_rows`.

use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail, ensure};
use datafusion::sql::sqlparser::ast::{
    AlterType, AlterTypeAddValue, AlterTypeAddValuePosition, AlterTypeOperation, AlterTypeRename,
    AlterTypeRenameValue, Ident, ObjectName,
};
use tokio_postgres::GenericClient;
use tokio_postgres::types::Type;

use crate::State;
use crate::cluster::{quote_ident, schema_name};
use crate::ddl::{Change, Txs, column_name};
use crate::privileges::{CREATE, Class, Object, PUBLIC_SCHEMA, object_mask};
use crate::roles::Auth;
use crate::server::{Refusal, raise_notice};
use crate::txn::TxBlock;

/// Postgres's NAMEDATALEN - 1: the longest label, as a name.
const MAX_LABEL: usize = 63;

/// The user-defined types, by oid.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Types {
    list: Vec<UserType>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct UserType {
    pub oid: i64,
    pub name: String,
    /// Its array type's, `_name` as makeArrayTypeName makes it.
    pub array_oid: i64,
    pub array_name: String,
    pub kind: Kind,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Kind {
    /// Its labels, in their order (enumsortorder's).
    Enum(Vec<Label>),
    Domain(Domain),
    /// Its attributes, by attnum (composite.rs).
    Composite(Vec<Attribute>),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Attribute {
    pub name: String,
    pub ty: crate::types::PgType,
}

/// A domain (CREATE DOMAIN): on the leaves the domain itself, constraints and all, which checks
/// every value written there; the aggregator checks its casts (domains.rs).
#[derive(Clone, Debug, PartialEq)]
pub struct Domain {
    /// The base type as the leaves' DDL writes it: a user type by its leaf name.
    pub base: String,
    /// typbasetype and typtypmod, as strata shows them: a system type's oid or a user type's.
    pub base_oid: i64,
    pub typmod: i32,
    /// The type its values are: the base type under every domain of the chain.
    pub ty: crate::types::PgType,
    /// typdefault, as the leaves print it.
    pub default: Option<String>,
    /// What COLLATE named, if anything.
    pub collation: Option<String>,
    /// Its pg_constraint rows, by oid.
    pub constraints: Vec<Constraint>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Constraint {
    pub oid: i64,
    pub name: String,
    /// The CHECK as pg_get_constraintdef prints it on the leaves; None for NOT NULL.
    pub check: Option<String>,
    pub validated: bool,
}

impl Domain {
    pub fn not_null(&self) -> bool {
        self.constraints.iter().any(|c| c.check.is_none())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Label {
    pub oid: i64,
    pub sortorder: f32,
    pub label: String,
    /// Its order key (`midpoint`): what a value of the label is stored as.
    pub key: String,
    /// Added by ALTER TYPE … ADD VALUE in the transaction reading it, to a type made before:
    /// Postgres's EnumUncommitted, whose values the transaction may not use (55P04).
    pub uncommitted: bool,
}

impl Types {
    pub fn by_oid(&self, oid: i64) -> Option<&UserType> {
        self.list.iter().find(|t| t.oid == oid)
    }

    pub fn by_array_oid(&self, oid: i64) -> Option<&UserType> {
        self.list.iter().find(|t| t.array_oid == oid)
    }

    pub fn by_name(&self, name: &str) -> Option<&UserType> {
        self.list.iter().find(|t| t.name == name)
    }

    pub fn by_array_name(&self, name: &str) -> Option<&UserType> {
        self.list.iter().find(|t| t.array_name == name)
    }

    pub fn iter(&self) -> impl Iterator<Item = &UserType> {
        self.list.iter()
    }
}

impl UserType {
    pub fn labels(&self) -> &[Label] {
        match &self.kind {
            Kind::Enum(labels) => labels,
            Kind::Domain(_) | Kind::Composite(_) => &[],
        }
    }

    pub fn domain(&self) -> Option<&Domain> {
        match &self.kind {
            Kind::Domain(d) => Some(d),
            Kind::Enum(_) | Kind::Composite(_) => None,
        }
    }

    /// format_type's name: quoted where it needs to be.
    pub fn display(&self) -> String {
        crate::roles::quote_identifier(&self.name)
    }

    /// The type of a value of it.
    pub fn ty(&self) -> crate::types::PgType {
        match self.kind {
            Kind::Enum(_) => crate::types::PgType::Enum {
                oid: self.oid as u32,
            },
            Kind::Composite(_) => crate::types::PgType::Composite {
                oid: self.oid as u32,
            },
            Kind::Domain(ref d) => d.ty,
        }
    }

    pub fn typtype(&self) -> &'static str {
        match self.kind {
            Kind::Enum(_) => "e",
            Kind::Domain(_) => "d",
            Kind::Composite(_) => "c",
        }
    }
}

/// The type a statement's `name` (a cast's, a column's) stands for, where it is a user's or its
/// array, or the leaves' name of one; None for another name. A user's type takes no modifier
/// (42601, as typenameTypeMod refuses one of a type without typmodin).
pub fn planned_type(
    name: &ObjectName,
    modifiers: &[String],
) -> datafusion::error::Result<Option<crate::types::PgType>> {
    use crate::types::{Element, PgType};
    let parts: Option<Vec<String>> = (name.0.iter())
        .map(|p| p.as_ident().map(column_name))
        .collect();
    let own = match parts.as_deref() {
        Some([own]) => own,
        Some([schema, own]) if schema == "public" => own,
        _ => return Ok(None),
    };
    // pg_catalog's come first in the search path: a user's type never has their names.
    if crate::pgcatalog::builtin_type(own).is_some() {
        return Ok(None);
    }
    if let Some(oid) = crate::enums::leaf_oid(own) {
        return Ok(Some(PgType::Enum { oid }));
    }
    if let Some(oid) = crate::composite::leaf_oid(own) {
        return Ok(Some(PgType::Composite { oid }));
    }
    let auth = crate::roles::current();
    let ty = match (auth.types.by_name(own), auth.types.by_array_name(own)) {
        // A domain is domains.rs's: a field of its base type, marked.
        (Some(t), _) if t.domain().is_some() => return Ok(None),
        (None, Some(t)) if t.domain().is_some() => {
            return Err(datafusion::error::DataFusionError::External(Box::new(
                Refusal::unsupported("arrays of domains are not supported"),
            )));
        }
        (Some(t), _) => t.ty(),
        (None, Some(t)) => match t.ty() {
            PgType::Enum { oid } => PgType::Array(Element::Enum { oid }, 1),
            _ => {
                return Err(datafusion::error::DataFusionError::External(Box::new(
                    Refusal::unsupported(format!(
                        "arrays of composite type {own} are not supported"
                    )),
                )));
            }
        },
        (None, None) => return Ok(None),
    };
    if !modifiers.is_empty() {
        return Err(datafusion::error::DataFusionError::External(Box::new(
            Refusal::new(
                "42601",
                format!("type modifier is not allowed for type \"{own}\""),
            ),
        )));
    }
    Ok(Some(ty))
}

/// format_type's name of the user's type `oid`, as Postgres's messages give it.
pub fn type_name(oid: u32) -> String {
    match crate::roles::current().types.by_oid(i64::from(oid)) {
        Some(t) => t.display(),
        None => leaf_name(i64::from(oid)),
    }
}

/// The type's name in each partition schema on the leaves.
pub fn leaf_name(oid: i64) -> String {
    format!("enum {oid}")
}

/// Whether the transaction reading it wrote the row whose transaction id `column` holds:
/// pg_current_xact_id is the top transaction's in a subtransaction too, and NULL never matches.
fn written_here(column: &str) -> String {
    format!("coalesce({column} = pg_current_xact_id_if_assigned(), false)")
}

/// The types as `client` sees meta.
pub async fn load(client: &impl GenericClient) -> Result<Types> {
    let rows = client
        .query(
            "SELECT oid, name, array_oid, array_name, kind FROM strata_types \
             WHERE name IS NOT NULL ORDER BY oid",
            &[],
        )
        .await?;
    let mut list: Vec<UserType> = rows
        .iter()
        .map(|r| {
            let kind = match r.get::<_, &str>(4) {
                "e" => Kind::Enum(Vec::new()),
                "d" => Kind::Domain(Domain {
                    base: String::new(),
                    base_oid: 0,
                    typmod: -1,
                    ty: crate::types::PgType::Text,
                    default: None,
                    collation: None,
                    constraints: Vec::new(),
                }),
                "c" => Kind::Composite(Vec::new()),
                kind => bail!("unknown type kind `{kind}`"),
            };
            Ok(UserType {
                oid: r.get(0),
                name: r.get(1),
                array_oid: r.get(2),
                array_name: r.get(3),
                kind,
            })
        })
        .collect::<Result<_>>()?;
    let labels = client
        .query(
            &format!(
                "SELECT l.type_oid, l.oid, l.sortorder, l.label, l.key, \
                 {} AND NOT {} \
                 FROM strata_enum_labels l JOIN strata_types t ON t.oid = l.type_oid \
                 WHERE t.name IS NOT NULL ORDER BY l.type_oid, l.sortorder",
                written_here("l.added"),
                written_here("t.created")
            ),
            &[],
        )
        .await?;
    for r in &labels {
        let oid: i64 = r.get(0);
        let Some(Kind::Enum(list)) = list.iter_mut().find(|t| t.oid == oid).map(|t| &mut t.kind)
        else {
            bail!("labels of type {oid}, which meta does not have");
        };
        list.push(Label {
            oid: r.get(1),
            sortorder: r.get(2),
            label: r.get(3),
            key: r.get(4),
            uncommitted: r.get(5),
        });
    }
    let domains = client
        .query(
            "SELECT d.oid, d.base, d.base_oid, d.typmod, d.pg_type, d.default_sql, d.collname \
             FROM strata_domains d JOIN strata_types t ON t.oid = d.oid \
             WHERE t.name IS NOT NULL",
            &[],
        )
        .await?;
    for r in &domains {
        let oid: i64 = r.get(0);
        let Some(Kind::Domain(d)) = list.iter_mut().find(|t| t.oid == oid).map(|t| &mut t.kind)
        else {
            bail!("domain {oid}, which strata_types does not have as one");
        };
        let typname: &str = r.get(4);
        d.base = r.get(1);
        d.base_oid = r.get(2);
        d.typmod = r.get(3);
        d.ty = crate::types::PgType::from_typname(typname)
            .with_context(|| format!("unknown type `{typname}` of domain {oid}"))?;
        d.default = r.get(5);
        d.collation = r.get(6);
    }
    let constraints = client
        .query(
            "SELECT type_oid, oid, name, check_sql, validated FROM strata_domain_constraints \
             ORDER BY type_oid, oid",
            &[],
        )
        .await?;
    for r in &constraints {
        let oid: i64 = r.get(0);
        if let Some(Kind::Domain(d)) = list.iter_mut().find(|t| t.oid == oid).map(|t| &mut t.kind) {
            d.constraints.push(Constraint {
                oid: r.get(1),
                name: r.get(2),
                check: r.get(3),
                validated: r.get(4),
            });
        }
    }
    let attributes = client
        .query(
            "SELECT a.type_oid, a.name, a.typname FROM strata_type_attributes a \
             JOIN strata_types t ON t.oid = a.type_oid \
             WHERE t.name IS NOT NULL ORDER BY a.type_oid, a.attnum",
            &[],
        )
        .await?;
    for r in &attributes {
        let oid: i64 = r.get(0);
        let Some(Kind::Composite(list)) =
            list.iter_mut().find(|t| t.oid == oid).map(|t| &mut t.kind)
        else {
            bail!("attributes of type {oid}, which meta does not have as a composite");
        };
        let typname: String = r.get(2);
        list.push(Attribute {
            name: r.get(1),
            ty: crate::types::PgType::from_typname(&typname)
                .ok_or_else(|| anyhow!("attribute type `{typname}`"))?,
        });
    }
    for t in &list {
        if let Kind::Composite(attributes) = &t.kind {
            crate::composite::register(t.oid, attributes);
        }
    }
    Ok(Types { list })
}

/// What a rebalance, a SPLIT PARTITIONS and a RESTORE run in a partition schema before the tables'
/// DDL, and after it: every type, a dropped one too, which a table's history may name; then the
/// dropped ones go.
pub async fn catalog_ddl(client: &impl GenericClient) -> Result<(Vec<String>, Vec<String>)> {
    let rows = client
        .query(
            "SELECT t.oid, t.name IS NULL, d.base, d.default_sql, d.collname IS NOT NULL, \
                    (SELECT array_agg(c.name ORDER BY c.oid) FROM strata_domain_constraints c \
                     WHERE c.type_oid = t.oid), \
                    (SELECT array_agg(coalesce(c.check_sql, '') ORDER BY c.oid) \
                     FROM strata_domain_constraints c WHERE c.type_oid = t.oid), t.kind \
             FROM strata_types t LEFT JOIN strata_domains d ON d.oid = t.oid ORDER BY t.oid",
            &[],
        )
        .await?;
    let (mut create, mut drop) = (Vec::new(), Vec::new());
    for r in &rows {
        let oid: i64 = r.get(0);
        let dropped: bool = r.get(1);
        match r.get::<_, Option<String>>(2) {
            Some(base) => {
                let names: Vec<String> = r.get::<_, Option<_>>(5).unwrap_or_default();
                let checks: Vec<String> = r.get::<_, Option<_>>(6).unwrap_or_default();
                let constraints: Vec<(String, String)> = names
                    .into_iter()
                    .zip(checks)
                    .map(|(name, check)| {
                        // A leaf's new partition has no rows a NOT VALID constraint lets be.
                        let check = check.strip_suffix(" NOT VALID").unwrap_or(&check);
                        let check = if check.is_empty() { "NOT NULL" } else { check };
                        (name, check.to_owned())
                    })
                    .collect();
                create.push(domain_create(oid, &base, r.get(4), r.get(3), &constraints)?);
                if dropped {
                    drop.push(domain_drop(oid));
                }
            }
            None if r.get::<_, &str>(7) == "c" => {
                create.push(crate::composite::leaf_create(client, oid).await?);
                if dropped {
                    drop.push(crate::composite::leaf_drop(oid));
                }
            }
            None => {
                create.push(leaf_create(oid));
                if dropped {
                    drop.push(leaf_drop(oid));
                }
            }
        }
    }
    Ok((create, drop))
}

/// The domain `oid` on the leaves: CREATE DOMAIN of the base type as they name it, the collation
/// DataFusion orders text by where the base is textual (as ddl.rs gives text columns) or COLLATE
/// named one (`collate`, which the leaves refuse of a type without collations), and the
/// DEFAULT and `constraints` (name, `CHECK (…)` or `NOT NULL`) as written there.
pub(crate) fn domain_create(
    oid: i64,
    base: &str,
    collate: bool,
    default: Option<&str>,
    constraints: &[(String, String)],
) -> Result<String> {
    let mut sql = format!(
        "CREATE DOMAIN {} AS {base}",
        quote_ident(&crate::domains::leaf_name(oid))
    );
    if collate || crate::ddl::textual(&crate::domains::parse_type(base)?) {
        sql.push_str(&format!(" COLLATE {}", crate::ddl::TEXT_COLLATION));
    }
    if let Some(default) = default {
        sql.push_str(&format!(" DEFAULT {default}"));
    }
    for (name, constraint) in constraints {
        sql.push_str(&format!(" CONSTRAINT {} {constraint}", quote_ident(name)));
    }
    Ok(sql)
}

fn domain_drop(oid: i64) -> String {
    format!(
        "DROP DOMAIN {}",
        quote_ident(&crate::domains::leaf_name(oid))
    )
}

/// The type `oid` on the leaves: a domain over text whose C collation orders the order keys it
/// holds bytewise, as DataFusion orders `key label` (enums.rs).
fn leaf_create(oid: i64) -> String {
    format!(
        "CREATE DOMAIN {} AS text COLLATE \"C\"",
        quote_ident(&leaf_name(oid))
    )
}

fn leaf_drop(oid: i64) -> String {
    format!("DROP DOMAIN {}", quote_ident(&leaf_name(oid)))
}

// --- Order keys ---------------------------------------------------------------------------------

/// The digits of order keys, in ASCII's order, which is the order bytes and Utf8 compare in.
const DIGITS: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

fn digit(c: u8) -> usize {
    DIGITS
        .iter()
        .position(|&d| d == c)
        .expect("an order key has only DIGITS")
}

/// An order key between `a` and `b` (`a` < `b`; `""` below every key, None above them): the
/// fraction of base 62 between theirs. A key never ends in `0`, so there is always one between
/// two others, and a label keeps its key whatever is added around it. Postgres's enumsortorder,
/// a float4, has no room left after some 20 halvings, where it renumbers the labels (each
/// sortorder changes); a key does not change, so the values stored as keys stay as they are.
pub fn midpoint(a: &str, b: Option<&str>) -> String {
    let (a, b) = (a.as_bytes(), b.map(str::as_bytes));
    let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).expect("keys are ASCII");
    if let Some(b) = b {
        let mut n = 0;
        while n < b.len() && a.get(n).copied().unwrap_or(b'0') == b[n] {
            n += 1;
        }
        if n > 0 {
            let rest = midpoint(&text(a.get(n..).unwrap_or_default()), Some(&text(&b[n..])));
            return text(&b[..n]) + &rest;
        }
    }
    let low = a.first().map_or(0, |&c| digit(c));
    let high = b.map_or(DIGITS.len(), |b| digit(b[0]));
    if high - low > 1 {
        return text(&[DIGITS[(low + high) / 2]]);
    }
    match b {
        Some(b) if b.len() > 1 => text(&b[..1]),
        _ => text(&[DIGITS[low]]) + &midpoint(&text(a.get(1..).unwrap_or_default()), None),
    }
}

/// `n` order keys, rising, spread evenly over as few digits as hold them, as CREATE TYPE gives
/// its labels: each later one added between two of them has room.
pub fn spread(n: usize) -> Vec<String> {
    let slots = n as u128 + 1;
    let (mut width, mut span) = (1u32, DIGITS.len() as u128);
    while span <= slots {
        (width, span) = (width + 1, span * DIGITS.len() as u128);
    }
    (1..=n as u128)
        .map(|i| {
            let mut value = i * span / slots;
            let mut key = vec![b'0'; width as usize];
            for place in key.iter_mut().rev() {
                *place = DIGITS[(value % DIGITS.len() as u128) as usize];
                value /= DIGITS.len() as u128;
            }
            while key.last() == Some(&b'0') {
                key.pop();
            }
            String::from_utf8(key).expect("keys are ASCII")
        })
        .collect()
}

// --- Postgres's enumsortorder -----------------------------------------------------------------------

/// Where ADD VALUE puts a label.
#[derive(Clone, Copy)]
enum Place {
    Last,
    Before(usize),
    After(usize),
}

/// AddEnumLabel's enumsortorder of a label added at `place` among `labels` (in their order), and
/// whether RenumberEnumType renumbered them first, 1 to n: the float4 midpoint of two neighbors
/// equal to either.
fn sortorder(labels: &mut [Label], place: Place) -> (f32, bool) {
    let mut renumbered = false;
    loop {
        let (neighbor, other) = match place {
            Place::Last => {
                return (labels.last().map_or(1.0, |l| l.sortorder + 1.0), renumbered);
            }
            Place::Before(i) => (i, i.checked_sub(1)),
            Place::After(i) => (i, Some(i + 1).filter(|&o| o < labels.len())),
        };
        let at = labels[neighbor].sortorder;
        let Some(other) = other else {
            return match place {
                Place::Before(_) => (at - 1.0, renumbered),
                _ => (at + 1.0, renumbered),
            };
        };
        let them = labels[other].sortorder;
        let mid = (at + them) / 2.0;
        if mid != at && mid != them {
            return (mid, renumbered);
        }
        for (i, label) in labels.iter_mut().enumerate() {
            label.sortorder = (i + 1) as f32;
        }
        renumbered = true;
    }
}

// --- Names --------------------------------------------------------------------------------------

/// What a type name in a statement stands for.
enum Found<'a> {
    Type(&'a UserType),
    /// A user type's array.
    Array(&'a UserType),
    /// A table's or view's row type, which Postgres has and strata does not show.
    Relation(crate::privileges::Relation),
    /// pg_catalog's type of the oid.
    Builtin(u32),
    Missing,
}

/// How `name` is written in Postgres's messages of a type that does not exist: as given.
fn written(name: &ObjectName) -> String {
    let parts: Vec<String> = name
        .0
        .iter()
        .map(|p| p.as_ident().map_or_else(|| p.to_string(), column_name))
        .collect();
    parts.join(".")
}

/// The schema `name` is in, if it names one, and its own name: Postgres's
/// DeconstructQualifiedName. A schema other than public, pg_catalog and information_schema does
/// not exist (3F000).
fn parts(name: &ObjectName, database: &str) -> Result<(Option<String>, String)> {
    let idents: Vec<String> = name
        .0
        .iter()
        .map(|p| {
            p.as_ident().map(column_name).ok_or_else(|| {
                anyhow!(Refusal::new("42601", format!("improper type name: {name}")))
            })
        })
        .collect::<Result<_>>()?;
    match idents.as_slice() {
        [own] => Ok((None, own.clone())),
        [schema, own] => {
            ensure!(
                ["public", "pg_catalog", "information_schema"].contains(&schema.as_str()),
                Refusal::new("3F000", format!("schema \"{schema}\" does not exist"))
            );
            Ok((Some(schema.clone()), own.clone()))
        }
        [catalog, schema, own] => {
            ensure!(
                catalog == database,
                Refusal::unsupported(format!(
                    "cross-database references are not implemented: {}",
                    written(name)
                ))
            );
            parts(
                &ObjectName::from(vec![
                    Ident::with_quote('"', schema),
                    Ident::with_quote('"', own),
                ]),
                database,
            )
        }
        _ => bail!(Refusal::new(
            "42601",
            format!("improper qualified name (too many dotted names): {name}")
        )),
    }
}

/// What `name` stands for, as Postgres's LookupTypeName finds it in search_path (pg_catalog,
/// then public). ALTER TYPE's name is an any_name, which Postgres looks up as a typname (so
/// `integer` does not exist there); DROP TYPE's is a Typename, where `integer` is int4.
fn find<'a>(
    types: &'a Types,
    relations: &[crate::privileges::Relation],
    name: &ObjectName,
    database: &str,
    any_name: bool,
) -> Result<Found<'a>> {
    let (schema, name) = parts(name, database)?;
    let builtin = || {
        crate::pgcatalog::builtin_type(&name)
            .filter(|oid| !any_name || Type::from_oid(*oid).is_none_or(|t| t.name() == name))
            .map(Found::Builtin)
    };
    let public = || {
        if let Some(t) = types.by_name(&name) {
            Some(Found::Type(t))
        } else if let Some(t) = types.by_array_name(&name) {
            Some(Found::Array(t))
        } else {
            (relations.iter())
                .find(|r| r.name == name)
                .map(|r| Found::Relation(r.clone()))
        }
    };
    Ok(match schema.as_deref() {
        None => builtin().or_else(public),
        Some("pg_catalog") => builtin(),
        Some("public") => public(),
        _ => None,
    }
    .unwrap_or(Found::Missing))
}

/// A type's name in its errors, format_type's.
fn display(found: &Found<'_>) -> String {
    match found {
        Found::Type(t) => t.display(),
        Found::Array(t) => format!("{}[]", t.display()),
        Found::Relation(r) => crate::roles::quote_identifier(&r.name),
        Found::Builtin(oid) => crate::pgcatalog::type_name(i64::from(*oid)),
        Found::Missing => String::new(),
    }
}

fn missing(name: &ObjectName) -> anyhow::Error {
    anyhow!(Refusal::new(
        "42704",
        format!("type \"{}\" does not exist", written(name))
    ))
}

/// The name CREATE TYPE or RENAME TO gives a type, in public.
fn new_name(name: &ObjectName, database: &str) -> Result<String> {
    let (schema, name) = parts(name, database)?;
    ensure!(
        matches!(schema.as_deref(), None | Some("public")),
        Refusal::unsupported("types are created in schema public only")
    );
    ensure!(
        crate::pgcatalog::builtin_type(&name).is_none(),
        Refusal::unsupported(format!(
            "a type named as the system type {name} is not supported"
        ))
    );
    Ok(name)
}

/// makeArrayTypeName: makeObjectName("", name, pass), so `_name`, then `_name_1`, `_name_2`…
/// while the name is taken, the name cut by characters to keep the whole within 63 bytes.
fn array_name(name: &str, taken: impl Fn(&str) -> bool) -> String {
    let mut pass = 0;
    loop {
        let suffix = if pass == 0 {
            String::new()
        } else {
            format!("_{pass}")
        };
        let mut base = name.to_string();
        while 1 + base.len() + suffix.len() > MAX_LABEL {
            base.pop();
        }
        let candidate = format!("_{base}{suffix}");
        if !taken(&candidate) {
            return candidate;
        }
        pass += 1;
    }
}

/// Every name a new type, a type renamed or its array may not take: types', arrays', and
/// relations'.
async fn names_taken(tx: &impl GenericClient) -> Result<Vec<String>> {
    Ok(tx
        .query(
            "SELECT name FROM strata_types WHERE name IS NOT NULL \
             UNION ALL SELECT array_name FROM strata_types WHERE array_name IS NOT NULL \
             UNION ALL SELECT name FROM strata_tables UNION ALL SELECT name FROM strata_views",
            &[],
        )
        .await?
        .iter()
        .map(|r| r.get(0))
        .collect())
}

/// Postgres's moveArrayTypeName, when `name` is about to be taken (a type or relation created or
/// renamed so): the array of that name is renamed out of its way. Refuses with 42710 when a type
/// has it, with the HINT a new `relation`'s refusal has.
pub async fn claim(tx: &impl GenericClient, name: &str, relation: bool) -> Result<()> {
    let row = tx
        .query_opt(
            "SELECT oid, name = $1 FROM strata_types WHERE name = $1 OR array_name = $1",
            &[&name],
        )
        .await?;
    let Some(row) = row else {
        return Ok(());
    };
    if row.get::<_, bool>(1) {
        let refusal = Refusal::new("42710", format!("type \"{name}\" already exists"));
        bail!(match relation {
            true => refusal.hint(
                "A relation has an associated type of the same name, so you must use a name \
                 that doesn't conflict with any existing type."
            ),
            false => refusal,
        });
    }
    let taken = names_taken(tx).await?;
    // makeArrayTypeName of the name taken from the array, as if it were an element's.
    let renamed = array_name(name, |n| taken.iter().any(|t| t == n));
    tx.execute(
        "UPDATE strata_types SET array_name = $2 WHERE oid = $1",
        &[&row.get::<_, i64>(0), &renamed],
    )
    .await?;
    Ok(())
}

// --- Privileges -----------------------------------------------------------------------------------

/// pg_type_ownercheck for current_user: `must be owner of type name`, by the element's name for
/// an array.
fn check_owner(auth: &Auth, owner: i64, name: &str) -> Result<()> {
    let user = crate::roles::current_user_oid(auth)?;
    ensure!(
        auth.has_privs_of_role(user, owner),
        Refusal::new("42501", format!("must be owner of type {name}"))
    );
    Ok(())
}

/// The owner of what `found` names.
fn owner(auth: &Auth, found: &Found<'_>) -> i64 {
    match found {
        Found::Type(t) | Found::Array(t) => auth.object(Class::Type, t.oid).owner,
        Found::Relation(r) => auth.object(Class::Relation, r.created).owner,
        Found::Builtin(_) | Found::Missing => crate::roles::BOOTSTRAP,
    }
}

/// The element's name for the owner check of an array (aclcheck_error_type).
fn owner_name(found: &Found<'_>) -> String {
    match found {
        Found::Array(t) => t.display(),
        found => display(found),
    }
}

fn may_create(auth: &Auth) -> Result<bool> {
    let user = crate::roles::current_user_oid(auth)?;
    let schema = auth.object(Class::Namespace, PUBLIC_SCHEMA);
    Ok(object_mask(auth, user, Class::Namespace, &schema, CREATE, false) != 0)
}

// --- DDL ----------------------------------------------------------------------------------------

/// Begins the type DDL's transactions: one type DDL at a time, as Postgres's locks of the type
/// serialize them, and no DROP ROLE meanwhile (privileges::owned's lock).
async fn begin<'a>(
    state: &State,
    block: Option<&'a TxBlock>,
) -> Result<(Txs<'a>, crate::ddl::Groups)> {
    let (txs, groups) = Txs::begin(state, block).await?;
    txs.meta()
        .batch_execute(
            "LOCK TABLE strata_types IN EXCLUSIVE MODE; \
             LOCK TABLE strata_roles IN ROW SHARE MODE",
        )
        .await?;
    Ok((txs, groups))
}

/// Runs `ddl` in every partition schema.
async fn on_leaves(txs: &Txs<'_>, groups: &crate::ddl::Groups, ddl: &str) -> Result<()> {
    for (leaf, partitions) in groups {
        for &p in partitions {
            txs.leaf(*leaf)
                .batch_execute(&format!(
                    "SET LOCAL search_path TO {}; {ddl}",
                    schema_name(p)
                ))
                .await
                .with_context(|| format!("{ddl} in partition {p}"))?;
        }
    }
    Ok(())
}

async fn next_oid(tx: &impl GenericClient) -> Result<i64> {
    Ok(tx
        .query_one("SELECT 16384 + nextval('strata_table_incarnation')", &[])
        .await?
        .get(0))
}

/// Publishes the types and roles as the DDL's meta transaction sees them.
pub(crate) async fn finish(state: &State, txs: Txs<'_>) -> Result<()> {
    let auth = Auth::load(txs.meta()).await?;
    txs.finish(state, Some(Change::Auth(Arc::new(auth)))).await
}

/// AddEnumLabel's and RenameEnumLabel's check of a label's length.
fn check_label(label: &str) -> Result<()> {
    ensure!(
        label.len() <= MAX_LABEL,
        Refusal::new("42602", format!("invalid enum label \"{label}\""))
            .detail(format!("Labels must be {MAX_LABEL} bytes or less."))
    );
    Ok(())
}

/// CREATE TYPE `name` AS ENUM (`labels`).
pub async fn create_enum(
    state: &State,
    block: Option<&TxBlock>,
    name: &ObjectName,
    labels: &[Ident],
) -> Result<()> {
    let (txs, groups, oid) = create_type(state, block, name, "e").await?;
    // EnumValuesCreate checks every label's length before its multi-insert finds a duplicate.
    for label in labels {
        check_label(&label.value)?;
    }
    let keys = spread(labels.len());
    let mut texts: Vec<String> = Vec::new();
    for (i, (label, key)) in labels.iter().zip(&keys).enumerate() {
        let label = label.value.clone();
        ensure!(
            !texts.contains(&label),
            Refusal::new(
                "23505",
                "duplicate key value violates unique constraint \"pg_enum_typid_label_index\""
            )
            .detail(format!(
                "Key (enumtypid, enumlabel)=({oid}, {label}) already exists."
            ))
        );
        txs.meta()
            .execute(
                "INSERT INTO strata_enum_labels (oid, type_oid, sortorder, label, key) \
                 VALUES ($1, $2, $3, $4, $5)",
                &[
                    &next_oid(txs.meta()).await?,
                    &oid,
                    &((i + 1) as f32),
                    &label,
                    key,
                ],
            )
            .await?;
        texts.push(label);
    }
    on_leaves(&txs, &groups, &leaf_create(oid)).await?;
    finish(state, txs).await
}

/// CREATE TYPE `name`'s row in strata_types, of typtype `kind`, its array's, and its owner and
/// ACL, in the DDL's transactions: what every kind of type makes alike.
pub(crate) async fn create_type<'a>(
    state: &State,
    block: Option<&'a TxBlock>,
    name: &ObjectName,
    kind: &str,
) -> Result<(Txs<'a>, crate::ddl::Groups, i64)> {
    let name = new_name(name, &state.database())?;
    let (txs, groups) = begin(state, block).await?;
    let mut auth = Auth::load(txs.meta()).await?;
    ensure!(
        may_create(&auth)?,
        Refusal::new("42501", "permission denied for schema public")
    );
    let relations = crate::privileges::relations(txs.meta()).await?;
    if relations.iter().any(|r| r.name == name) {
        bail!(Refusal::new(
            "42710",
            format!("type \"{name}\" already exists")
        ));
    }
    claim(txs.meta(), &name, false).await?;
    let taken = names_taken(txs.meta()).await?;
    let array = array_name(&name, |n| n == name || taken.iter().any(|t| t == n));
    let (oid, array_oid) = (next_oid(txs.meta()).await?, next_oid(txs.meta()).await?);
    txs.meta()
        .execute(
            "INSERT INTO strata_types (oid, name, array_oid, array_name, kind) \
             VALUES ($1, $2, $3, $4, $5)",
            &[&oid, &name, &array_oid, &array, &kind],
        )
        .await?;
    let owner = crate::roles::current_user_oid(&auth)?;
    let object = Object {
        owner,
        acl: crate::privileges::new_object_acl(
            &auth,
            crate::privileges::DefaultKind::Types,
            owner,
        )?,
    };
    crate::privileges::store(txs.meta(), Class::Type, oid, &object).await?;
    auth.put_object(Class::Type, oid, object);
    Ok((txs, groups, oid))
}

/// `code`, a SQLSTATE, as Refusal keeps one: each leaked once.
fn interned(code: &str) -> &'static str {
    static CODES: std::sync::Mutex<Vec<&'static str>> = std::sync::Mutex::new(Vec::new());
    let mut codes = CODES.lock().expect("codes are never poisoned");
    if let Some(&c) = codes.iter().find(|&&c| c == code) {
        return c;
    }
    let c: &'static str = Box::leak(code.to_owned().into_boxed_str());
    codes.push(c);
    c
}

/// The collations COLLATE may name in CREATE DOMAIN: those that order text bytewise, as
/// DataFusion does (`default` is the database's, which strata's text is in already).
const COLLATIONS: [&str; 3] = ["default", "C", "POSIX"];

/// ChooseConstraintName of a domain's constraint: `name_label`, `name_label1`… while `taken`, the
/// name cut by characters to keep the whole within 63 bytes (makeObjectName).
fn constraint_name(name: &str, label: &str, taken: impl Fn(&str) -> bool) -> String {
    let mut pass = 0;
    loop {
        let label = match pass {
            0 => label.to_owned(),
            n => format!("{label}{n}"),
        };
        let mut base = name.to_owned();
        while base.len() + 1 + label.len() > MAX_LABEL {
            base.pop();
        }
        let candidate = format!("{base}_{label}");
        if !taken(&candidate) {
            return candidate;
        }
        pass += 1;
    }
}

/// CREATE DOMAIN, as DefineDomain: the domain in meta, and on the leaves with its constraints,
/// named here as Postgres names them, which then check every value written there. The leaves
/// refuse what DefineDomain refuses of the constraints and DEFAULT (a subquery, an aggregate, a
/// column, a CHECK not boolean), and print them as pg_get_constraintdef and typdefault do.
pub async fn create_domain(
    state: &State,
    block: Option<&TxBlock>,
    create: &datafusion::sql::sqlparser::ast::CreateDomain,
) -> Result<()> {
    use datafusion::sql::sqlparser::ast::DomainConstraintKind;
    let name = new_name(&create.name, &state.database())?;
    let (txs, groups) = begin(state, block).await?;
    let mut auth = Auth::load(txs.meta()).await?;
    ensure!(
        may_create(&auth)?,
        Refusal::new("42501", "permission denied for schema public")
    );
    let mut base = create.data_type.clone();
    // The base type's USAGE, a domain's or an enum's, and its name on the leaves.
    crate::ddl::leaf_type(&mut base)?;
    let base_sql = base.to_string();
    let collation = match &create.collation {
        None => None,
        Some(c) => {
            let parts: Vec<String> = (c.0.iter())
                .map(|p| p.as_ident().map(column_name).unwrap_or_default())
                .collect();
            let collation = match parts.as_slice() {
                [own] | [_, own] => own.clone(),
                _ => c.to_string(),
            };
            ensure!(
                COLLATIONS.contains(&collation.as_str()),
                Refusal::unsupported(format!(
                    "COLLATE {collation} is not supported: a domain's text is ordered bytewise \
                     (COLLATE \"C\")"
                ))
            );
            Some(collation)
        }
    };
    let relations = crate::privileges::relations(txs.meta()).await?;
    if relations.iter().any(|r| r.name == name) {
        bail!(Refusal::new(
            "42710",
            format!("type \"{name}\" already exists")
        ));
    }
    claim(txs.meta(), &name, false).await?;
    let taken = names_taken(txs.meta()).await?;
    let array = array_name(&name, |n| n == name || taken.iter().any(|t| t == n));
    let (oid, array_oid) = (next_oid(txs.meta()).await?, next_oid(txs.meta()).await?);
    txs.meta()
        .execute(
            "INSERT INTO strata_types (oid, name, array_oid, array_name, kind) \
             VALUES ($1, $2, $3, $4, 'd')",
            &[&oid, &name, &array_oid, &array],
        )
        .await?;
    // The constraints' names, as DefineDomain gives them in their order; a NULL has none.
    let mut constraints: Vec<(String, String)> = Vec::new();
    let namespace = namespace_constraints(&txs, &groups).await?;
    for c in &create.constraints {
        let label = match c.kind {
            DomainConstraintKind::Null => {
                constraints.push((String::new(), "NULL".to_owned()));
                continue;
            }
            DomainConstraintKind::NotNull => "not_null",
            DomainConstraintKind::Check { .. } => "check",
        };
        let chosen = match &c.name {
            Some(n) => column_name(n),
            None => constraint_name(&name, label, |n| {
                namespace.iter().any(|c| c == n) || constraints.iter().any(|(c, _)| c == n)
            }),
        };
        let mut unnamed = c.clone();
        unnamed.name = None;
        constraints.push((chosen, unnamed.to_string()));
    }
    let base_domain = match &base {
        datafusion::sql::sqlparser::ast::DataType::Custom(n, m) => crate::domains::named(n, m)?,
        _ => None,
    };
    let mut ddl = domain_create(
        oid,
        &base_sql,
        collation.is_some(),
        create.default.as_ref().map(ToString::to_string).as_deref(),
        &[],
    )?;
    for (n, c) in &constraints {
        match n.is_empty() {
            true => ddl.push_str(&format!(" {c}")),
            false => ddl.push_str(&format!(" CONSTRAINT {} {c}", quote_ident(n))),
        }
    }
    // The domain is not in the types yet, by which domains::shown names it in the leaves'
    // refusals: named here.
    if let Err(e) = on_leaves(&txs, &groups, &ddl).await {
        let leaf = crate::domains::leaf_name(oid);
        let Some(db) = e
            .chain()
            .find_map(|c| c.downcast_ref::<tokio_postgres::error::DbError>())
        else {
            return Err(e);
        };
        if !db.message().contains(&leaf) {
            return Err(e);
        }
        let code = interned(db.code().code());
        let mut refusal = Refusal::new(code, db.message().replace(&leaf, &name));
        if let Some(detail) = db.detail() {
            refusal = refusal.detail(detail);
        }
        if let Some(hint) = db.hint() {
            refusal = refusal.hint(hint);
        }
        bail!(refusal);
    }
    // What the leaves made of it, in the first partition: they all ran the same DDL.
    let (leaf, partition) = (groups[0].0, groups[0].1[0]);
    let client = txs.leaf(leaf);
    client
        .batch_execute(&format!(
            "SET LOCAL search_path TO {}",
            schema_name(partition)
        ))
        .await?;
    let leaf_type = format!(
        "'{}'::regtype",
        quote_ident(&crate::domains::leaf_name(oid))
    );
    let row = client
        .query_one(
            &format!(
                "SELECT t.typdefault, t.typbasetype::int8, t.typtypmod, {} \
                 FROM pg_type t JOIN pg_type b ON b.oid = t.typbasetype \
                 WHERE t.oid = {leaf_type}",
                crate::ddl::typname_sql("b", "t.typtypmod", "t.typndims")
            ),
            &[],
        )
        .await?;
    let mut default: Option<String> = row.get(0);
    let typmod: i32 = row.get(2);
    let typname: String = row.get(3);
    let (base_oid, ty) = match base_domain {
        Some(domain) => (i64::from(domain), crate::domains::current(domain)?.ty),
        None => match crate::enums::leaf_oid(&typname) {
            Some(e) => (i64::from(e), crate::types::PgType::Enum { oid: e }),
            None if let Some(c) = crate::composite::leaf_oid(&typname) => {
                (i64::from(c), crate::types::PgType::Composite { oid: c })
            }
            None => (
                row.get(1),
                // An alias type's: the leaves' would name their catalog's objects (PgType::Reg).
                crate::types::PgType::from_typname(&typname)
                    .filter(|ty| !matches!(ty, crate::types::PgType::Reg(_)))
                    .ok_or_else(|| {
                        Refusal::unsupported(format!(
                            "type {} is not supported as a domain's base type",
                            create.data_type
                        ))
                    })?,
            ),
        },
    };
    // The leaves read an enum's DEFAULT as text (`'ok'::text`): the aggregator reads it by
    // enum_in, of the DEFAULT as written.
    // A domain over another without a DEFAULT inherits that one's (DefineDomain), as meta has it.
    match (&create.default, base_domain) {
        (Some(written), _) if matches!(ty, crate::types::PgType::Enum { .. }) => {
            default = Some(format!("CAST({written} AS {base_sql})"));
        }
        (None, Some(base)) => default = crate::domains::current(base)?.default,
        _ => {}
    }
    // A CHECK would see an enum's order keys on the leaves (enums.rs).
    ensure!(
        !matches!(ty, crate::types::PgType::Enum { .. })
            || !constraints.iter().any(|(_, c)| c.starts_with("CHECK")),
        Refusal::unsupported("CHECK constraints of a domain over an enum are not supported")
    );
    txs.meta()
        .execute(
            "INSERT INTO strata_domains \
             (oid, base, base_oid, typmod, pg_type, default_sql, collname) \
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
            &[
                &oid,
                &base_sql,
                &base_oid,
                &typmod,
                &ty.name(),
                &default,
                &collation,
            ],
        )
        .await?;
    let rows = client
        .query(
            &format!(
                "SELECT conname::text, pg_get_constraintdef(oid), convalidated, contype = 'n' \
                 FROM pg_constraint WHERE contypid = {leaf_type} ORDER BY oid"
            ),
            &[],
        )
        .await?;
    for r in &rows {
        let not_null: bool = r.get(3);
        let check: Option<String> = (!not_null).then(|| r.get(1));
        txs.meta()
            .execute(
                "INSERT INTO strata_domain_constraints \
                 (oid, type_oid, name, check_sql, validated) VALUES ($1, $2, $3, $4, $5)",
                &[
                    &next_oid(txs.meta()).await?,
                    &oid,
                    &r.get::<_, String>(0),
                    &check,
                    &r.get::<_, bool>(2),
                ],
            )
            .await?;
    }
    let owner = crate::roles::current_user_oid(&auth)?;
    let object = Object {
        owner,
        acl: crate::privileges::new_object_acl(
            &auth,
            crate::privileges::DefaultKind::Types,
            owner,
        )?,
    };
    crate::privileges::store(txs.meta(), Class::Type, oid, &object).await?;
    auth.put_object(Class::Type, oid, object);
    finish(state, txs).await
}

/// The constraint names in the first partition's schema on the leaves, tables' and domains': what
/// ChooseConstraintName avoids, in the namespace (every partition has the same).
async fn namespace_constraints(txs: &Txs<'_>, groups: &crate::ddl::Groups) -> Result<Vec<String>> {
    let (leaf, partition) = (groups[0].0, groups[0].1[0]);
    let rows = txs
        .leaf(leaf)
        .query(
            "SELECT conname::text FROM pg_constraint WHERE connamespace = $1::text::regnamespace",
            &[&schema_name(partition)],
        )
        .await?;
    Ok(rows.iter().map(|r| r.get(0)).collect())
}

/// checkDomainOwner's and AlterTypeOwner's, RenameType's check of an ALTER DOMAIN's type: a
/// domain (42809, format_type's name), before its owner.
pub(crate) fn check_domain(
    types: &Types,
    relations: &[crate::privileges::Relation],
    name: &ObjectName,
    database: &str,
) -> Result<()> {
    let found = find(types, relations, name, database, true)?;
    let shown = match &found {
        Found::Type(t) if t.domain().is_some() => return Ok(()),
        Found::Missing => return Ok(()),
        Found::Relation(r) => crate::roles::quote_identifier(&r.name),
        Found::Type(t) => t.display(),
        Found::Array(t) => format!("{}[]", t.display()),
        Found::Builtin(oid) => crate::pgcatalog::type_name(i64::from(*oid)),
    };
    bail!(Refusal::new("42809", format!("{shown} is not a domain")))
}

/// The domain `oid` and every domain over it, at any depth: what a constraint of `oid` checks.
fn domain_family(types: &Types, oid: i64) -> Vec<u32> {
    let mut family = vec![oid as u32];
    let mut at = 0;
    while at < family.len() {
        let base = i64::from(family[at]);
        for t in types.iter() {
            if t.domain().is_some_and(|d| d.base_oid == base) && !family.contains(&(t.oid as u32)) {
                family.push(t.oid as u32);
            }
        }
        at += 1;
    }
    family
}

/// ALTER DOMAIN's changes of the domain itself, as AlterDomainDefault, AlterDomainNotNull,
/// AlterDomainAddConstraint, AlterDomainDropConstraint, AlterDomainValidateConstraint and
/// RenameConstraint: run on the leaves, whose domains check the rows of every table there
/// (validateDomainCheckConstraint), then on the rows of columnstore segments here, which the
/// leaves do not have; meta keeps what the leaves made of it.
pub async fn alter_domain(
    state: &State,
    block: Option<&TxBlock>,
    alter: &datafusion::sql::sqlparser::ast::AlterDomain,
) -> Result<()> {
    use datafusion::sql::sqlparser::ast::{AlterDomainOperation as Op, DomainConstraintKind};
    let (txs, groups) = begin(state, block).await?;
    let auth = Auth::load(txs.meta()).await?;
    let relations = crate::privileges::relations(txs.meta()).await?;
    let found = find(
        &auth.types,
        &relations,
        &alter.name,
        &state.database(),
        true,
    )?;
    if matches!(found, Found::Missing) {
        return Err(missing(&alter.name));
    }
    check_domain(&auth.types, &relations, &alter.name, &state.database())?;
    let Found::Type(t) = found else {
        unreachable!("check_domain refuses all but a domain")
    };
    check_owner(&auth, auth.object(Class::Type, t.oid).owner, &t.display())?;
    let domain = t.domain().expect("a domain");
    let leaf = quote_ident(&crate::domains::leaf_name(t.oid));
    let constraint = |name: &Ident| {
        let name = column_name(name);
        domain.constraints.iter().find(|c| c.name == name).cloned()
    };
    let no_constraint = |name: &Ident| {
        format!(
            "constraint \"{}\" of domain \"{}\" does not exist",
            column_name(name),
            t.name
        )
    };
    let missing_constraint = |name: &Ident| Refusal::new("42704", no_constraint(name));
    // What the leaves validate the rows with, and what is then checked of the segments.
    let mut validate: Option<(String, bool)> = None;
    match &alter.operation {
        Op::SetDefault(expr) => {
            on_leaves(
                &txs,
                &groups,
                &format!("ALTER DOMAIN {leaf} SET DEFAULT {expr}"),
            )
            .await?;
            let default: Option<String> = match domain.ty {
                // The leaves read an enum's DEFAULT as text: the aggregator reads it by enum_in.
                crate::types::PgType::Enum { .. } => {
                    Some(format!("CAST({expr} AS {})", domain.base))
                }
                _ => {
                    let (l, p) = (groups[0].0, groups[0].1[0]);
                    let client = txs.leaf(l);
                    client
                        .batch_execute(&format!("SET LOCAL search_path TO {}", schema_name(p)))
                        .await?;
                    client
                        .query_one(
                            &format!(
                                "SELECT typdefault FROM pg_type WHERE oid = '{leaf}'::regtype"
                            ),
                            &[],
                        )
                        .await?
                        .get(0)
                }
            };
            txs.meta()
                .execute(
                    "UPDATE strata_domains SET default_sql = $2 WHERE oid = $1",
                    &[&t.oid, &default],
                )
                .await?;
        }
        Op::DropDefault => {
            on_leaves(&txs, &groups, &format!("ALTER DOMAIN {leaf} DROP DEFAULT")).await?;
            txs.meta()
                .execute(
                    "UPDATE strata_domains SET default_sql = NULL WHERE oid = $1",
                    &[&t.oid],
                )
                .await?;
        }
        Op::SetNotNull
        | Op::AddConstraint(datafusion::sql::sqlparser::ast::DomainConstraint {
            kind: DomainConstraintKind::NotNull,
            ..
        }) => {
            // AlterDomainNotNull: nothing to do of a domain NOT NULL already.
            if !domain.not_null() {
                let name = match &alter.operation {
                    Op::AddConstraint(c) if c.name.is_some() => {
                        column_name(c.name.as_ref().expect("named"))
                    }
                    _ => {
                        let taken = namespace_constraints(&txs, &groups).await?;
                        constraint_name(&t.name, "not_null", |n| taken.iter().any(|c| c == n))
                    }
                };
                let ddl = format!(
                    "ALTER DOMAIN {leaf} ADD CONSTRAINT {} NOT NULL",
                    quote_ident(&name)
                );
                on_leaves(&txs, &groups, &ddl).await?;
                add_constraint(&txs, t.oid, &name, None, true).await?;
                validate = Some(("value IS NULL".to_owned(), false));
            }
        }
        Op::DropNotNull => {
            on_leaves(&txs, &groups, &format!("ALTER DOMAIN {leaf} DROP NOT NULL")).await?;
            txs.meta()
                .execute(
                    "DELETE FROM strata_domain_constraints \
                     WHERE type_oid = $1 AND check_sql IS NULL",
                    &[&t.oid],
                )
                .await?;
        }
        Op::AddConstraint(c) => {
            let DomainConstraintKind::Check { not_valid, .. } = &c.kind else {
                unreachable!("NOT NULL above, NULL refused by the parser")
            };
            // A CHECK would see an enum's order keys on the leaves (enums.rs).
            ensure!(
                !matches!(domain.ty, crate::types::PgType::Enum { .. }),
                Refusal::unsupported(
                    "CHECK constraints of a domain over an enum are not supported"
                )
            );
            let name = match &c.name {
                Some(n) => column_name(n),
                None => {
                    let taken = namespace_constraints(&txs, &groups).await?;
                    constraint_name(&t.name, "check", |n| taken.iter().any(|c| c == n))
                }
            };
            let mut unnamed = c.clone();
            unnamed.name = None;
            let ddl = format!(
                "ALTER DOMAIN {leaf} ADD CONSTRAINT {} {unnamed}",
                quote_ident(&name)
            );
            on_leaves(&txs, &groups, &ddl).await?;
            let check = leaf_constraint(&txs, &groups, t.oid, &name).await?;
            let expr = crate::domains::check_expr(&check)
                .ok_or_else(|| anyhow!("a domain's CHECK as the leaves print it: {check}"))?
                .to_owned();
            add_constraint(&txs, t.oid, &name, Some(&check), !not_valid).await?;
            if !not_valid {
                validate = Some((format!("NOT ({expr})"), true));
            }
        }
        Op::DropConstraint {
            if_exists, name, ..
        } => match constraint(name) {
            Some(c) => {
                let ddl = format!(
                    "ALTER DOMAIN {leaf} DROP CONSTRAINT {}",
                    quote_ident(&c.name)
                );
                on_leaves(&txs, &groups, &ddl).await?;
                txs.meta()
                    .execute(
                        "DELETE FROM strata_domain_constraints WHERE oid = $1",
                        &[&c.oid],
                    )
                    .await?;
            }
            None if *if_exists => {
                raise_notice(format!("{}, skipping", no_constraint(name)), None);
            }
            None => bail!(missing_constraint(name)),
        },
        Op::ValidateConstraint(name) => {
            let Some(c) = constraint(name) else {
                bail!(missing_constraint(name));
            };
            let Some(check) = c.check.as_deref() else {
                bail!(Refusal::new(
                    "42809",
                    format!(
                        "constraint \"{}\" of domain \"{}\" is not a check constraint",
                        c.name, t.name
                    )
                ));
            };
            let ddl = format!(
                "ALTER DOMAIN {leaf} VALIDATE CONSTRAINT {}",
                quote_ident(&c.name)
            );
            on_leaves(&txs, &groups, &ddl).await?;
            if !c.validated {
                let expr = crate::domains::check_expr(check)
                    .ok_or_else(|| anyhow!("a domain's CHECK as the leaves print it: {check}"))?;
                validate = Some((format!("NOT ({expr})"), true));
                let check = leaf_constraint(&txs, &groups, t.oid, &c.name).await?;
                txs.meta()
                    .execute(
                        "UPDATE strata_domain_constraints SET validated = true, check_sql = $2 \
                         WHERE oid = $1",
                        &[&c.oid, &check],
                    )
                    .await?;
            }
        }
        Op::RenameConstraint { old_name, new_name } => {
            // The leaves refuse a missing constraint and a name taken, as RenameConstraint does.
            let ddl = format!(
                "ALTER DOMAIN {leaf} RENAME CONSTRAINT {} TO {}",
                quote_ident(&column_name(old_name)),
                quote_ident(&column_name(new_name))
            );
            on_leaves(&txs, &groups, &ddl).await?;
            txs.meta()
                .execute(
                    "UPDATE strata_domain_constraints SET name = $3 \
                     WHERE type_oid = $1 AND name = $2",
                    &[&t.oid, &column_name(old_name), &column_name(new_name)],
                )
                .await?;
        }
        Op::RenameTo(_) | Op::OwnerTo(_) | Op::SetSchema(_) => {
            unreachable!("ALTER TYPE's, which server.rs runs")
        }
    }
    if let Some((violation, check)) = validate {
        let family = domain_family(&auth.types, t.oid);
        let found =
            crate::ddl::domain_segments_violate(state, &txs, &groups, &family, &violation).await?;
        if let Some((table, column)) = found {
            bail!(match check {
                true => Refusal::new(
                    "23514",
                    format!(
                        "column \"{column}\" of table \"{table}\" contains values that violate \
                         the new constraint"
                    ),
                ),
                false => Refusal::new(
                    "23502",
                    format!("column \"{column}\" of table \"{table}\" contains null values"),
                ),
            });
        }
    }
    finish(state, txs).await
}

/// pg_get_constraintdef of the domain `oid`'s constraint `name` on the leaves.
async fn leaf_constraint(
    txs: &Txs<'_>,
    groups: &crate::ddl::Groups,
    oid: i64,
    name: &str,
) -> Result<String> {
    let (leaf, partition) = (groups[0].0, groups[0].1[0]);
    let client = txs.leaf(leaf);
    client
        .batch_execute(&format!(
            "SET LOCAL search_path TO {}",
            schema_name(partition)
        ))
        .await?;
    let leaf_type = quote_ident(&crate::domains::leaf_name(oid));
    Ok(client
        .query_one(
            &format!(
                "SELECT pg_get_constraintdef(oid) FROM pg_constraint \
                 WHERE contypid = '{leaf_type}'::regtype AND conname = $1"
            ),
            &[&name],
        )
        .await?
        .get(0))
}

async fn add_constraint(
    txs: &Txs<'_>,
    oid: i64,
    name: &str,
    check: Option<&str>,
    validated: bool,
) -> Result<()> {
    txs.meta()
        .execute(
            "INSERT INTO strata_domain_constraints \
             (oid, type_oid, name, check_sql, validated) VALUES ($1, $2, $3, $4, $5)",
            &[
                &next_oid(txs.meta()).await?,
                &oid,
                &name,
                &check,
                &validated,
            ],
        )
        .await?;
    Ok(())
}

/// ALTER TYPE, but OWNER TO (roles.rs runs it, as Postgres's changes of owners serialize with
/// those of roles).
pub async fn alter(state: &State, block: Option<&TxBlock>, alter: &AlterType) -> Result<()> {
    // Labels live in meta alone: the leaves hold keys (enums.rs).
    let (txs, _) = begin(state, block).await?;
    let auth = Auth::load(txs.meta()).await?;
    let relations = crate::privileges::relations(txs.meta()).await?;
    let found = find(
        &auth.types,
        &relations,
        &alter.name,
        &state.database(),
        true,
    )?;
    if matches!(found, Found::Missing) {
        return Err(missing(&alter.name));
    }
    if let AlterTypeOperation::SetSchema(schema) = &alter.operation {
        // AlterTypeNamespace: LookupCreationNamespace after the type, before its owner.
        let [schema] = schema.0.as_slice() else {
            bail!(Refusal::new(
                "42601",
                format!("improper schema name: {schema}")
            ));
        };
        let schema = schema.as_ident().map(column_name).unwrap_or_default();
        ensure!(
            ["public", "pg_catalog", "information_schema"].contains(&schema.as_str()),
            Refusal::new("3F000", format!("schema \"{schema}\" does not exist"))
        );
        ensure!(
            schema == "public" || auth.superuser(crate::roles::current_user_oid(&auth)?),
            Refusal::new("42501", format!("permission denied for schema {schema}"))
        );
        ensure!(
            schema != "public" || may_create(&auth)?,
            Refusal::new("42501", "permission denied for schema public")
        );
        check_alterable(&auth, &found)?;
        ensure!(
            schema == "public",
            Refusal::unsupported("types are kept in schema public only")
        );
        return Ok(());
    }
    match &alter.operation {
        AlterTypeOperation::Rename(AlterTypeRename { new_name: to }) => {
            check_alterable(&auth, &found)?;
            let Found::Type(t) = found else {
                unreachable!("check_alterable refuses all but a user type")
            };
            let to = new_name(&ObjectName::from(vec![to.clone()]), &state.database())?;
            if to != t.name {
                ensure!(
                    !relations.iter().any(|r| r.name == to),
                    Refusal::new("42710", format!("type \"{to}\" already exists"))
                );
            }
            claim(txs.meta(), &to, false).await?;
            let taken = names_taken(txs.meta()).await?;
            let array = array_name(&to, |n| {
                n == to || (n != t.array_name && taken.iter().any(|x| x == n))
            });
            txs.meta()
                .execute(
                    "UPDATE strata_types SET name = $2, array_name = $3 WHERE oid = $1",
                    &[&t.oid, &to, &array],
                )
                .await?;
        }
        AlterTypeOperation::AddValue(add) => {
            let t = enum_owned(&auth, &found)?;
            add_value(&txs, t, add).await?;
        }
        AlterTypeOperation::RenameValue(AlterTypeRenameValue { from, to }) => {
            let t = enum_owned(&auth, &found)?;
            check_label(&to.value)?;
            let labels = t.labels();
            let Some(old) = labels.iter().find(|l| l.label == from.value) else {
                bail!(Refusal::new(
                    "22023",
                    format!("\"{}\" is not an existing enum label", from.value)
                ));
            };
            ensure!(
                !labels.iter().any(|l| l.label == to.value),
                Refusal::new(
                    "42710",
                    format!("enum label \"{}\" already exists", to.value)
                )
            );
            txs.meta()
                .execute(
                    "UPDATE strata_enum_labels SET label = $2 WHERE oid = $1",
                    &[&old.oid, &to.value],
                )
                .await?;
        }
        AlterTypeOperation::OwnerTo(_) | AlterTypeOperation::SetSchema(_) => {
            unreachable!("OWNER TO runs in roles.rs, SET SCHEMA above")
        }
    }
    finish(state, txs).await
}

/// RenameType's, AlterTypeOwner's and AlterTypeNamespace's checks: the owner's (a superuser's
/// for a system type, which strata does not alter), and that the type is not a relation's row
/// type or an array.
fn check_alterable(auth: &Auth, found: &Found<'_>) -> Result<()> {
    check_owner(auth, owner(auth, found), &owner_name(found))?;
    alterable(found)
}

/// That `found` is a user type, not a relation's row type, an array or a system type.
fn alterable(found: &Found<'_>) -> Result<()> {
    match found {
        Found::Type(_) => Ok(()),
        Found::Array(t) => bail!(
            Refusal::new(
                "42809",
                format!("cannot alter array type {}[]", t.display())
            )
            .hint(format!(
                "You can alter type {}, which will alter the array type as well.",
                t.display()
            ))
        ),
        Found::Relation(r) => bail!(
            Refusal::new(
                "42809",
                format!(
                    "{} is a table's row type",
                    crate::roles::quote_identifier(&r.name)
                )
            )
            .hint("Use ALTER TABLE instead.")
        ),
        Found::Builtin(oid) => bail!(Refusal::unsupported(format!(
            "altering the system type {} is not supported",
            crate::pgcatalog::type_name(i64::from(*oid))
        ))),
        Found::Missing => unreachable!("a missing type is refused before"),
    }
}

/// checkEnumOwner: an enum, and current_user's.
fn enum_owned<'a>(auth: &Auth, found: &Found<'a>) -> Result<&'a UserType> {
    let Found::Type(t) = found else {
        bail!(Refusal::new(
            "42809",
            format!("{} is not an enum", display(found))
        ));
    };
    crate::composite::check_alter(t)?;
    check_owner(auth, auth.object(Class::Type, t.oid).owner, &t.display())?;
    Ok(t)
}

/// ALTER TYPE … ADD VALUE, as AddEnumLabel.
async fn add_value(txs: &Txs<'_>, t: &UserType, add: &AlterTypeAddValue) -> Result<()> {
    let label = &add.value.value;
    check_label(label)?;
    let mut labels = t.labels().to_vec();
    if labels.iter().any(|l| l.label == *label) {
        let message = format!("enum label \"{label}\" already exists");
        ensure!(add.if_not_exists, Refusal::new("42710", message));
        crate::server::raise_notice_code("42710", format!("{message}, skipping"), None);
        return Ok(());
    }
    let position = |neighbor: &Ident| {
        (labels.iter())
            .position(|l| l.label == neighbor.value)
            .ok_or_else(|| {
                anyhow!(Refusal::new(
                    "22023",
                    format!("\"{}\" is not an existing enum label", neighbor.value)
                ))
            })
    };
    let place = match &add.position {
        None => Place::Last,
        Some(AlterTypeAddValuePosition::Before(n)) => Place::Before(position(n)?),
        Some(AlterTypeAddValuePosition::After(n)) => Place::After(position(n)?),
    };
    let (sortorder, renumbered) = sortorder(&mut labels, place);
    let key = |i: Option<usize>| i.map(|i| labels[i].key.as_str());
    let key = match place {
        Place::Last => midpoint(key(labels.len().checked_sub(1)).unwrap_or(""), None),
        Place::Before(i) => midpoint(key(i.checked_sub(1)).unwrap_or(""), key(Some(i))),
        Place::After(i) => midpoint(
            &labels[i].key,
            key(Some(i + 1).filter(|&n| n < labels.len())),
        ),
    };
    if renumbered {
        for l in &labels {
            txs.meta()
                .execute(
                    "UPDATE strata_enum_labels SET sortorder = $2 WHERE oid = $1",
                    &[&l.oid, &l.sortorder],
                )
                .await?;
        }
    }
    txs.meta()
        .execute(
            "INSERT INTO strata_enum_labels (oid, type_oid, sortorder, label, key, added) \
             VALUES ($1, $2, $3, $4, $5, pg_current_xact_id())",
            &[
                &next_oid(txs.meta()).await?,
                &t.oid,
                &sortorder,
                label,
                &key,
            ],
        )
        .await?;
    Ok(())
}

/// DROP TYPE `names`, or DROP DOMAIN (`domain`): all of them or none, as RemoveObjects.
pub async fn drop_types(
    state: &State,
    block: Option<&TxBlock>,
    names: &[ObjectName],
    if_exists: bool,
    cascade: bool,
    domain: bool,
) -> Result<()> {
    let (txs, groups) = begin(state, block).await?;
    let auth = Auth::load(txs.meta()).await?;
    let relations = crate::privileges::relations(txs.meta()).await?;
    let mut dropped: Vec<&UserType> = Vec::new();
    for name in names {
        let found = match find(&auth.types, &relations, name, &state.database(), false) {
            Err(e) if if_exists && is_code(&e, "3F000") => {
                raise_notice(format!("{}, skipping", e.root_cause()), None);
                continue;
            }
            found => found?,
        };
        match found {
            Found::Missing if if_exists => {
                raise_notice(
                    format!("type \"{}\" does not exist, skipping", written(name)),
                    None,
                );
                continue;
            }
            Found::Missing => return Err(missing(name)),
            _ => {}
        }
        // get_object_address_type: before the owner.
        ensure!(
            !domain || matches!(&found, Found::Type(t) if t.domain().is_some()),
            Refusal::new("42809", format!("\"{}\" is not a domain", written(name)))
        );
        check_owner(&auth, owner(&auth, &found), &owner_name(&found))?;
        match found {
            Found::Type(t) => {
                if !dropped.iter().any(|d| d.oid == t.oid) {
                    dropped.push(t);
                }
            }
            Found::Array(t) => bail!(
                Refusal::new(
                    "2BP01",
                    format!(
                        "cannot drop type {0}[] because type {0} requires it",
                        t.display()
                    )
                )
                .hint(format!("You can drop type {} instead.", t.display()))
            ),
            Found::Relation(r) => bail!(
                Refusal::new(
                    "2BP01",
                    format!(
                        "cannot drop type {} because {} requires it",
                        crate::roles::quote_identifier(&r.name),
                        r.describe()
                    )
                )
                .hint(format!("You can drop {} instead.", r.describe()))
            ),
            Found::Builtin(oid) => bail!(Refusal::new(
                "2BP01",
                format!(
                    "cannot drop type {} because it is required by the database system",
                    crate::pgcatalog::type_name(i64::from(oid))
                )
            )),
            Found::Missing => unreachable!("handled above"),
        }
    }
    let oids: Vec<i64> = dropped.iter().map(|t| t.oid).collect();
    let single = match dropped.as_slice() {
        [t] => Some(t.display()),
        _ => None,
    };
    let domains = unused(state, block, &txs, &groups, &oids, single, cascade).await?;
    remove(&txs, &groups, &[oids, domains].concat()).await?;
    finish(state, txs).await
}

/// Refuses to drop the types `oids` while a column has one (2BP01, as reportDependentObjects
/// words it: `single` names the one type a DROP TYPE drops, otherwise "desired object(s)").
/// Postgres lists the columns by type, the last named first (measured on 17), the columns of its
/// array before its own, then by table, oldest first, and within one from the last column.
/// With CASCADE, the columns go (ddl::drop_columns), with Postgres's NOTICE naming them in that
/// order, and the domains over the types are returned, for the caller to remove with them.
pub(crate) async fn unused(
    state: &State,
    block: Option<&TxBlock>,
    txs: &Txs<'_>,
    groups: &crate::ddl::Groups,
    oids: &[i64],
    single: Option<String>,
    cascade: bool,
) -> Result<Vec<i64>> {
    let auth = Auth::load(txs.meta()).await?;
    let mut tables = txs.tables().await?;
    tables.sort_by_key(|t| t.created);
    let mut found = Vec::new();
    for &dropped in oids.iter().rev() {
        dependents(&auth.types, &tables, dropped, oids, &mut found);
    }
    if found.is_empty() {
        return Ok(Vec::new());
    }
    if cascade {
        ensure!(
            !found.iter().any(|d| matches!(d.what, Dependent::Attribute)),
            Refusal::unsupported("DROP TYPE … CASCADE of a type a composite type's attribute has")
        );
        let gone_lines: Vec<String> = (found.iter())
            .map(|d| format!("drop cascades to {}", d.object))
            .collect();
        match gone_lines.as_slice() {
            [one] => raise_notice(one.clone(), None),
            many => raise_notice(
                format!("drop cascades to {} other objects", many.len()),
                Some(many.join("\n")),
            ),
        }
        let mut gone = Vec::<(&str, Vec<String>)>::new();
        let mut domains = Vec::new();
        for d in &found {
            match &d.what {
                Dependent::Domain(oid) => domains.push(*oid),
                Dependent::Attribute => unreachable!("refused above"),
                Dependent::Column(table, column) => {
                    match gone.iter_mut().find(|(t, _)| t == table) {
                        Some((_, columns)) => columns.push(column.clone()),
                        None => gone.push((table, vec![column.clone()])),
                    }
                }
            }
        }
        for (table, columns) in gone {
            crate::ddl::drop_columns(state, block, txs, groups, table, &columns).await?;
        }
        return Ok(domains);
    }
    let message = match single {
        Some(name) => format!("cannot drop type {name} because other objects depend on it"),
        None => "cannot drop desired object(s) because other objects depend on them".to_owned(),
    };
    bail!(
        Refusal::new("2BP01", message)
            .detail(
                (found.iter())
                    .map(|d| d.line.as_str())
                    .collect::<Vec<_>>()
                    .join("\n")
            )
            .hint("Use DROP ... CASCADE to drop the dependent objects too.")
    )
}

/// What depends on a dropped type: its line in reportDependentObjects' DETAIL, the object as
/// its NOTICE names it under CASCADE, and what CASCADE drops.
struct Dependency {
    line: String,
    object: String,
    what: Dependent,
}

enum Dependent {
    Domain(i64),
    Column(String, String),
    /// An attribute of a composite type, which CASCADE would drop (not supported).
    Attribute,
}

/// What depends on the type `oid` (and is not dropped with it, `dropped`), in Postgres's order
/// (measured on 17): the columns of the type's array, then a domain over it and what depends on
/// that, then the columns of the type itself; columns by table, oldest first, and within one from
/// the last column.
fn dependents(
    types: &Types,
    tables: &[crate::types::TableDef],
    oid: i64,
    dropped: &[i64],
    found: &mut Vec<Dependency>,
) {
    let name = types.by_oid(oid).map(UserType::display).unwrap_or_default();
    enum Who<'a> {
        Table,
        Composite,
        Domain(&'a UserType),
    }
    type Holder<'a> = (
        i64,
        Who<'a>,
        &'a str,
        Vec<(i16, &'a str, Option<u32>, crate::types::PgType)>,
    );
    // Tables' columns, composite types' attributes and domains over the type, by when each was
    // made (pg_depend's order, measured on 17): a type's oid and a table's `created` come from
    // one sequence.
    let mut holders: Vec<Holder<'_>> = (tables.iter())
        .map(|t| {
            let columns = (t.columns.iter())
                .map(|c| (c.attnum, c.name.as_str(), c.domain, c.ty))
                .collect();
            (t.created, Who::Table, t.name.as_str(), columns)
        })
        .chain(
            (types.iter())
                .filter(|t| !dropped.contains(&t.oid))
                .filter_map(|t| match &t.kind {
                    Kind::Composite(attributes) => {
                        let columns = (attributes.iter().enumerate())
                            .map(|(i, a)| (i as i16 + 1, a.name.as_str(), None, a.ty))
                            .collect();
                        Some((t.oid - 16384, Who::Composite, t.name.as_str(), columns))
                    }
                    Kind::Domain(d) if d.base_oid == oid => {
                        Some((t.oid - 16384, Who::Domain(t), t.name.as_str(), Vec::new()))
                    }
                    _ => None,
                }),
        )
        .collect();
    holders.sort_by_key(|h| h.0);
    for array in [true, false] {
        for (_, who, holder, columns) in &holders {
            if let Who::Domain(t) = who {
                if !array {
                    let object = format!("type {}", t.display());
                    found.push(Dependency {
                        line: format!("{object} depends on type {name}"),
                        object,
                        what: Dependent::Domain(t.oid),
                    });
                    dependents(types, tables, t.oid, dropped, found);
                }
                continue;
            }
            let mut columns = columns.clone();
            columns.sort_by_key(|c| std::cmp::Reverse(c.0));
            for (_, column, domain, ty) in columns {
                // A column of a domain over an enum depends on the domain, not the enum.
                let has = match (domain, &ty) {
                    (Some(d), _) => !array && i64::from(d) == oid,
                    (
                        None,
                        crate::types::PgType::Enum { oid: e }
                        | crate::types::PgType::Composite { oid: e },
                    ) => !array && i64::from(*e) == oid,
                    (
                        None,
                        crate::types::PgType::Array(crate::types::Element::Enum { oid: e }, _),
                    ) => array && i64::from(*e) == oid,
                    _ => false,
                };
                if has {
                    let suffix = if array { "[]" } else { "" };
                    let (object, what) = match who {
                        Who::Composite => (
                            format!(
                                "column {column} of composite type {}",
                                crate::roles::quote_identifier(holder)
                            ),
                            Dependent::Attribute,
                        ),
                        _ => (
                            format!("column {column} of table {holder}"),
                            Dependent::Column((*holder).to_owned(), column.to_owned()),
                        ),
                    };
                    found.push(Dependency {
                        line: format!("{object} depends on type {name}{suffix}"),
                        object,
                        what,
                    });
                }
            }
        }
    }
}

/// Drops the types `oids` in meta and on the leaves: DROP TYPE's and DROP OWNED's. A dropped
/// type keeps its row, without names, for catalog_ddl to replay the leaves' oids in order; a
/// domain its strata_domains row, without its constraints. The newest go first on the leaves: a
/// domain over another depends on it there.
pub(crate) async fn remove(txs: &Txs<'_>, groups: &crate::ddl::Groups, oids: &[i64]) -> Result<()> {
    let mut oids = oids.to_vec();
    oids.sort_by_key(|o| std::cmp::Reverse(*o));
    for oid in &oids {
        let composite = txs
            .meta()
            .query_one("SELECT kind = 'c' FROM strata_types WHERE oid = $1", &[oid])
            .await?
            .get::<_, bool>(0);
        txs.meta()
            .execute(
                "UPDATE strata_types SET name = NULL, array_name = NULL WHERE oid = $1",
                &[oid],
            )
            .await?;
        txs.meta()
            .execute(
                "DELETE FROM strata_privileges WHERE class = 'T' AND id = $1",
                &[oid],
            )
            .await?;
        let domain = txs
            .meta()
            .execute(
                "DELETE FROM strata_domain_constraints WHERE type_oid = $1",
                &[oid],
            )
            .await?
            > 0
            || txs
                .meta()
                .query_opt("SELECT FROM strata_domains WHERE oid = $1", &[oid])
                .await?
                .is_some();
        let ddl = match (domain, composite) {
            (true, _) => domain_drop(*oid),
            (false, true) => crate::composite::leaf_drop(*oid),
            (false, false) => leaf_drop(*oid),
        };
        on_leaves(txs, groups, &ddl).await?;
    }
    Ok(())
}

fn is_code(e: &anyhow::Error, code: &str) -> bool {
    e.downcast_ref::<Refusal>().is_some_and(|r| r.code == code)
}

/// ALTER TYPE `name` OWNER TO's checks before the owner changes, in the role statement's
/// transaction (privileges.rs change_type_owner): the type it names.
pub(crate) async fn owner_target(
    tx: &impl GenericClient,
    auth: &Auth,
    name: &ObjectName,
    database: &str,
) -> Result<(i64, String)> {
    let relations = crate::privileges::relations(tx).await?;
    let found = find(&auth.types, &relations, name, database, true)?;
    if matches!(found, Found::Missing) {
        return Err(missing(name));
    }
    // An array or a row type is refused whoever owns it, as AlterTypeOwner checks them before
    // the owner; a system type (a base type there) after it.
    match &found {
        Found::Type(t) => Ok((t.oid, t.display())),
        Found::Builtin(_) => {
            check_alterable(auth, &found)?;
            unreachable!("check_alterable refuses all but a user type")
        }
        _ => {
            alterable(&found)?;
            unreachable!("alterable refuses all but a user type")
        }
    }
}

/// `name` as one quoted identifier: a type's name as it is, not folded again.
pub(crate) fn object_name(name: &str) -> ObjectName {
    qualified_name(&[name.to_owned()])
}

/// The name of `parts`, each folded already.
pub(crate) fn qualified_name(parts: &[String]) -> ObjectName {
    ObjectName::from(
        parts
            .iter()
            .map(|p| Ident::with_quote('"', p))
            .collect::<Vec<_>>(),
    )
}

/// A refusal ExecGrant makes once it has checked the privileges: SQLSTATE, message, hint.
pub(crate) type Refused = (&'static str, String, Option<String>);

/// objectNamesToOids for GRANT and REVOKE … ON TYPE or ON DOMAIN (`domain`): the type `name`
/// (an any_name, so `integer` is none), its oid and typname, and what ExecGrant_Type_check
/// refuses of it: an array (0LP01, before) or a type that is no domain for ON DOMAIN (42809).
/// strata keeps no privileges of system types or of relations' row types (0A000).
pub(crate) fn grant_target(
    types: &Types,
    relations: &[crate::privileges::Relation],
    name: &ObjectName,
    database: &str,
    domain: bool,
) -> Result<(i64, String, Option<Refused>)> {
    let no_domain =
        |typname: &str| domain.then(|| ("42809", format!("\"{typname}\" is not a domain"), None));
    match find(types, relations, name, database, true)? {
        Found::Missing => Err(missing(name)),
        Found::Type(t) => Ok((
            t.oid,
            t.name.clone(),
            no_domain(&t.name).filter(|_| t.domain().is_none()),
        )),
        Found::Array(t) => Ok((
            t.array_oid,
            t.array_name.clone(),
            Some((
                "0LP01",
                "cannot set privileges of array types".to_owned(),
                Some("Set the privileges of the element type instead.".to_owned()),
            )),
        )),
        Found::Relation(r) => match no_domain(&r.name) {
            Some(refused) => Ok((0, r.name.clone(), Some(refused))),
            None => bail!(Refusal::unsupported(
                "privileges on a relation's row type are not supported"
            )),
        },
        Found::Builtin(oid) => {
            let typname = Type::from_oid(oid).map_or_else(String::new, |t| t.name().to_owned());
            match no_domain(&typname) {
                Some(refused) => Ok((i64::from(oid), typname, Some(refused))),
                None => bail!(Refusal::unsupported(
                    "privileges on system types are not supported"
                )),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn midpoints_stay_between_and_never_end_in_zero() {
        // A label added again and again in one place: before the first, after the last, and
        // between two neighbors from both sides.
        let mut keys = spread(3);
        for round in 0..200 {
            let i = round % (keys.len() + 1);
            let a = if i == 0 { "" } else { keys[i - 1].as_str() };
            let b = keys.get(i).map(String::as_str);
            let key = midpoint(a, b);
            assert!(
                key.as_str() > a && b.is_none_or(|b| key.as_str() < b),
                "{a} {key} {b:?}"
            );
            assert!(!key.ends_with('0'));
            keys.insert(i, key);
        }
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(keys, sorted);
    }

    #[test]
    fn spread_keys_rise_and_stay_short() {
        assert_eq!(spread(0), Vec::<String>::new());
        assert_eq!(spread(1), vec!["V"]);
        for n in [2, 61, 62, 1000] {
            let keys = spread(n);
            assert!(keys.windows(2).all(|w| w[0] < w[1]));
            assert!(keys.iter().all(|k| !k.ends_with('0') && !k.is_empty()));
            assert!(keys.iter().all(|k| k.len() <= 2));
        }
    }

    #[test]
    fn sortorder_follows_add_enum_label() {
        let labels = |orders: &[f32]| -> Vec<Label> {
            (orders.iter())
                .map(|&sortorder| Label {
                    oid: 0,
                    sortorder,
                    label: String::new(),
                    key: String::new(),
                    uncommitted: false,
                })
                .collect()
        };
        assert_eq!(sortorder(&mut labels(&[]), Place::Last), (1.0, false));
        assert_eq!(
            sortorder(&mut labels(&[1.0, 2.0]), Place::Last),
            (3.0, false)
        );
        assert_eq!(
            sortorder(&mut labels(&[1.0, 2.0]), Place::Before(0)),
            (0.0, false)
        );
        assert_eq!(
            sortorder(&mut labels(&[1.0, 2.0]), Place::After(1)),
            (3.0, false)
        );
        assert_eq!(
            sortorder(&mut labels(&[1.0, 2.0]), Place::Before(1)),
            (1.5, false)
        );
        assert_eq!(
            sortorder(&mut labels(&[1.0, 2.0]), Place::After(0)),
            (1.5, false)
        );
        // No float4 between them: renumbered 1 to n, then halved.
        let next = f32::from_bits(1.0f32.to_bits() + 1);
        let mut tight = labels(&[1.0, next, 3.0]);
        assert_eq!(sortorder(&mut tight, Place::After(0)), (1.5, true));
        assert_eq!(
            tight.iter().map(|l| l.sortorder).collect::<Vec<_>>(),
            [1.0, 2.0, 3.0]
        );
    }
}
