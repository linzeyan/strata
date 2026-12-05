//! information_schema, as Postgres 17's information_schema.sql defines its views: those of roles
//! and privileges (design.md D86), enabled_roles, applicable_roles,
//! administrable_role_authorizations, table_privileges, role_table_grants, column_privileges and
//! role_column_grants; and those of schemas, relations and constraints (D89), schemata, tables,
//! views, columns, table_constraints, key_column_usage, referential_constraints,
//! constraint_column_usage and check_constraints. Their rows depend on current_user
//! (pg_has_role, has_table_privilege), so they are computed when a statement scans them, not when
//! it is planned: the plan cache keeps plans across sessions and roles (D44).
//!
//! The relations listed are strata's, in public, and Postgres's of pg_catalog and
//! information_schema (sysrel.rs), as initdb's privileges show them.
//!
//! A column's type, nullability, default and identity are pg_attribute's and pg_attrdef's, as a
//! query of them reads them, and constraints pg_constraint's, the leaves' (relations.rs). Where
//! Postgres follows pg_depend, strata follows what the dependency stands for: a foreign key's
//! unique constraint is the one whose index the key uses, a CHECK's columns are its conkey.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int32Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::catalog::{SchemaProvider, Session, TableProvider};
use datafusion::datasource::TableType;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::ExecutionPlan;
use tokio_postgres::types::{Kind, Type};

use crate::privileges::{
    ALL_COLUMN, Class, DELETE, INSERT, Object, PUBLIC, REFERENCES, SELECT, TRIGGER, TRUNCATE,
    UPDATE, column_id, object_mask,
};
use crate::relations::{Objects, Relation, Relations};
use crate::roles::Auth;

#[derive(Clone, Copy, Debug, PartialEq)]
enum View {
    EnabledRoles,
    ApplicableRoles,
    AdministrableRoleAuthorizations,
    TablePrivileges,
    RoleTableGrants,
    ColumnPrivileges,
    RoleColumnGrants,
    Schemata,
    Tables,
    Views,
    Columns,
    TableConstraints,
    KeyColumnUsage,
    ReferentialConstraints,
    ConstraintColumnUsage,
    CheckConstraints,
    CatalogName,
    Routines,
    Parameters,
    Domains,
    DomainConstraints,
    ColumnDomainUsage,
}

const VIEWS: [(&str, View); 22] = [
    (
        "administrable_role_authorizations",
        View::AdministrableRoleAuthorizations,
    ),
    ("applicable_roles", View::ApplicableRoles),
    ("check_constraints", View::CheckConstraints),
    ("column_domain_usage", View::ColumnDomainUsage),
    ("column_privileges", View::ColumnPrivileges),
    ("columns", View::Columns),
    ("constraint_column_usage", View::ConstraintColumnUsage),
    ("domain_constraints", View::DomainConstraints),
    ("domains", View::Domains),
    ("enabled_roles", View::EnabledRoles),
    ("information_schema_catalog_name", View::CatalogName),
    ("key_column_usage", View::KeyColumnUsage),
    ("parameters", View::Parameters),
    ("referential_constraints", View::ReferentialConstraints),
    ("role_column_grants", View::RoleColumnGrants),
    ("role_table_grants", View::RoleTableGrants),
    ("routines", View::Routines),
    ("schemata", View::Schemata),
    ("table_constraints", View::TableConstraints),
    ("table_privileges", View::TablePrivileges),
    ("tables", View::Tables),
    ("views", View::Views),
];

/// information_schema's oid in pg_namespace: the one the built-in types are of (Postgres 17's,
/// of the export's initdb; another's differs), so that they join back to it. Relations::new
/// fails without the built-in rows, so a running server has them.
pub fn namespace() -> i64 {
    crate::describe::builtins().map_or(0, |b| b.information_schema())
}

/// The oid of the view `name`: Postgres's, its row type's typrelid.
pub fn oid(name: &str) -> Option<i32> {
    let oid = crate::describe::builtins().ok()?.relation_oid(true, name)?;
    i32::try_from(oid).ok()
}

/// information_schema's relations by oid, which `::regclass` names qualified: the schema is in
/// no search path.
pub fn relations_by_oid() -> HashMap<i64, String> {
    (crate::sysrel::information_schema_names()
        .unwrap_or_default()
        .into_iter())
    .filter_map(|name| Some((i64::from(oid(&name)?), name)))
    .collect()
}

/// The privileges table_privileges lists (and column_privileges the column ones of).
const TABLE_PRIVILEGES: [&str; 7] = [
    "INSERT",
    "SELECT",
    "UPDATE",
    "DELETE",
    "TRUNCATE",
    "REFERENCES",
    "TRIGGER",
];

/// `'SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER'`, as the views' WHERE clauses
/// ask has_table_privilege.
const ANY_TABLE: u64 = SELECT | INSERT | UPDATE | DELETE | TRUNCATE | REFERENCES | TRIGGER;

/// The columns information_schema.sql gives as cardinal_number, an integer; the others are text.
const CARDINAL: [&str; 10] = [
    "ordinal_position",
    "character_maximum_length",
    "character_octet_length",
    "numeric_precision",
    "numeric_precision_radix",
    "numeric_scale",
    "datetime_precision",
    "interval_precision",
    "maximum_cardinality",
    "position_in_unique_constraint",
];

impl View {
    fn columns(self) -> &'static [&'static str] {
        match self {
            View::EnabledRoles => &["role_name"],
            View::CatalogName => &["catalog_name"],
            // Of Postgres's relation's shape (`schema`), each column by name (`routines`).
            View::Routines | View::Parameters => &[],
            View::ApplicableRoles | View::AdministrableRoleAuthorizations => {
                &["grantee", "role_name", "is_grantable"]
            }
            View::TablePrivileges | View::RoleTableGrants => &[
                "grantor",
                "grantee",
                "table_catalog",
                "table_schema",
                "table_name",
                "privilege_type",
                "is_grantable",
                "with_hierarchy",
            ],
            View::ColumnPrivileges | View::RoleColumnGrants => &[
                "grantor",
                "grantee",
                "table_catalog",
                "table_schema",
                "table_name",
                "column_name",
                "privilege_type",
                "is_grantable",
            ],
            View::Schemata => &[
                "catalog_name",
                "schema_name",
                "schema_owner",
                "default_character_set_catalog",
                "default_character_set_schema",
                "default_character_set_name",
                "sql_path",
            ],
            View::Tables => &[
                "table_catalog",
                "table_schema",
                "table_name",
                "table_type",
                "self_referencing_column_name",
                "reference_generation",
                "user_defined_type_catalog",
                "user_defined_type_schema",
                "user_defined_type_name",
                "is_insertable_into",
                "is_typed",
                "commit_action",
            ],
            View::Views => &[
                "table_catalog",
                "table_schema",
                "table_name",
                "view_definition",
                "check_option",
                "is_updatable",
                "is_insertable_into",
                "is_trigger_updatable",
                "is_trigger_deletable",
                "is_trigger_insertable_into",
            ],
            View::Columns => &[
                "table_catalog",
                "table_schema",
                "table_name",
                "column_name",
                "ordinal_position",
                "column_default",
                "is_nullable",
                "data_type",
                "character_maximum_length",
                "character_octet_length",
                "numeric_precision",
                "numeric_precision_radix",
                "numeric_scale",
                "datetime_precision",
                "interval_type",
                "interval_precision",
                "character_set_catalog",
                "character_set_schema",
                "character_set_name",
                "collation_catalog",
                "collation_schema",
                "collation_name",
                "domain_catalog",
                "domain_schema",
                "domain_name",
                "udt_catalog",
                "udt_schema",
                "udt_name",
                "scope_catalog",
                "scope_schema",
                "scope_name",
                "maximum_cardinality",
                "dtd_identifier",
                "is_self_referencing",
                "is_identity",
                "identity_generation",
                "identity_start",
                "identity_increment",
                "identity_maximum",
                "identity_minimum",
                "identity_cycle",
                "is_generated",
                "generation_expression",
                "is_updatable",
            ],
            View::TableConstraints => &[
                "constraint_catalog",
                "constraint_schema",
                "constraint_name",
                "table_catalog",
                "table_schema",
                "table_name",
                "constraint_type",
                "is_deferrable",
                "initially_deferred",
                "enforced",
                "nulls_distinct",
            ],
            View::KeyColumnUsage => &[
                "constraint_catalog",
                "constraint_schema",
                "constraint_name",
                "table_catalog",
                "table_schema",
                "table_name",
                "column_name",
                "ordinal_position",
                "position_in_unique_constraint",
            ],
            View::ReferentialConstraints => &[
                "constraint_catalog",
                "constraint_schema",
                "constraint_name",
                "unique_constraint_catalog",
                "unique_constraint_schema",
                "unique_constraint_name",
                "match_option",
                "update_rule",
                "delete_rule",
            ],
            View::ConstraintColumnUsage => &[
                "table_catalog",
                "table_schema",
                "table_name",
                "column_name",
                "constraint_catalog",
                "constraint_schema",
                "constraint_name",
            ],
            View::CheckConstraints => &[
                "constraint_catalog",
                "constraint_schema",
                "constraint_name",
                "check_clause",
            ],
            View::Domains => &[
                "domain_catalog",
                "domain_schema",
                "domain_name",
                "data_type",
                "character_maximum_length",
                "character_octet_length",
                "character_set_catalog",
                "character_set_schema",
                "character_set_name",
                "collation_catalog",
                "collation_schema",
                "collation_name",
                "numeric_precision",
                "numeric_precision_radix",
                "numeric_scale",
                "datetime_precision",
                "interval_type",
                "interval_precision",
                "domain_default",
                "udt_catalog",
                "udt_schema",
                "udt_name",
                "scope_catalog",
                "scope_schema",
                "scope_name",
                "maximum_cardinality",
                "dtd_identifier",
            ],
            View::DomainConstraints => &[
                "constraint_catalog",
                "constraint_schema",
                "constraint_name",
                "domain_catalog",
                "domain_schema",
                "domain_name",
                "is_deferrable",
                "initially_deferred",
            ],
            View::ColumnDomainUsage => &[
                "domain_catalog",
                "domain_schema",
                "domain_name",
                "table_catalog",
                "table_schema",
                "table_name",
                "column_name",
            ],
        }
    }

    fn schema(self) -> SchemaRef {
        // 82 and 32 columns of several domains (routines' created is a time_stamp): Postgres's
        // relation's own shape.
        let shaped = match self {
            View::Routines => Some("routines"),
            View::Parameters => Some("parameters"),
            _ => None,
        };
        if let Some(name) = shaped {
            let table = crate::sysrel::information_schema_table(name).ok().flatten();
            return table.map_or_else(|| Arc::new(Schema::empty()), |t| t.schema());
        }
        let fields: Vec<Field> = (self.columns().iter())
            .map(|name| {
                let ty = match CARDINAL.contains(name) {
                    true => DataType::Int32,
                    false => DataType::Utf8,
                };
                Field::new(*name, ty, true)
            })
            .collect();
        Arc::new(Schema::new(fields))
    }
}

/// information_schema, in the default catalog beside pg_catalog.
#[derive(Debug)]
pub struct InformationSchema {
    relations: Arc<Relations>,
}

impl InformationSchema {
    pub fn new(relations: Arc<Relations>) -> Self {
        Self { relations }
    }
}

#[async_trait]
impl SchemaProvider for InformationSchema {
    /// Postgres's 69 relations: those strata computes, and the others of no rows.
    fn table_names(&self) -> Vec<String> {
        crate::sysrel::information_schema_names().unwrap_or_default()
    }

    async fn table(&self, name: &str) -> DfResult<Option<Arc<dyn TableProvider>>> {
        let name = name.to_ascii_lowercase();
        if let Some(&(_, view)) = VIEWS.iter().find(|(n, _)| *n == name) {
            return Ok(Some(Arc::new(Computed {
                view,
                relations: self.relations.clone(),
            })));
        }
        crate::sysrel::information_schema_table(&name)
    }

    fn table_exist(&self, name: &str) -> bool {
        let name = name.to_ascii_lowercase();
        (crate::sysrel::information_schema_names()).is_ok_and(|names| names.contains(&name))
    }
}

/// A view of information_schema, its rows computed as a statement scans it.
#[derive(Debug)]
struct Computed {
    view: View,
    relations: Arc<Relations>,
}

#[async_trait]
impl TableProvider for Computed {
    fn schema(&self) -> SchemaRef {
        self.view.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let rows = self.rows(state).await?;
        let schema = self.view.schema();
        let columns = (schema.fields().iter().enumerate())
            .map(|(i, field)| -> DfResult<ArrayRef> {
                let values = rows.iter().map(|r| r[i].as_deref());
                if *field.data_type() == DataType::Utf8 {
                    return Ok(Arc::new(StringArray::from_iter(values)));
                }
                // routines' created and last_altered, NULL.
                if *field.data_type() != DataType::Int32 {
                    let text = StringArray::from_iter(values);
                    return Ok(datafusion::arrow::compute::cast(&text, field.data_type())?);
                }
                let numbers = values.map(|v| v.map(str::parse::<i32>).transpose());
                Ok(Arc::new(
                    numbers
                        .collect::<Result<Int32Array, _>>()
                        .map_err(|e| DataFusionError::Internal(format!("{}: {e}", field.name())))?,
                ))
            })
            .collect::<DfResult<Vec<_>>>()?;
        let batch = RecordBatch::try_new(schema.clone(), columns)?;
        Ok(MemorySourceConfig::try_new_exec(
            &[vec![batch]],
            schema,
            projection.cloned(),
        )?)
    }
}

fn yes_or_no(yes: bool) -> Option<String> {
    Some(if yes { "YES" } else { "NO" }.to_owned())
}

fn text(value: impl ToString) -> Option<String> {
    Some(value.to_string())
}

/// A privilege of a relation's or a column's ACL, as aclexplode gives it.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Exploded {
    grantor: i64,
    grantee: i64,
    privilege: &'static str,
    grantable: bool,
}

/// aclexplode of `acl`, the privileges named in `names` only.
fn explode(acl: &[crate::privileges::AclItem], names: &[&str]) -> Vec<Exploded> {
    let mut out = Vec::new();
    for item in acl {
        for (bit, name) in TABLE_PRIVILEGES.iter().enumerate() {
            if item.rights & (1 << bit) == 0 || !names.contains(name) {
                continue;
            }
            out.push(Exploded {
                grantor: item.grantor,
                grantee: item.grantee,
                privilege: name,
                grantable: item.rights & (1 << (bit + 32)) != 0,
            });
        }
    }
    out
}

/// What current_user sees: pg_has_role(role, 'USAGE') and the has_*_privilege functions the
/// views' WHERE clauses call, as privileges.rs answers them.
struct Sight {
    auth: Arc<Auth>,
    me: i64,
}

fn created(r: &Relation) -> i64 {
    i64::from(r.oid) - crate::relations::FIRST_NORMAL as i64
}

impl Sight {
    fn new() -> DfResult<Self> {
        let auth = crate::roles::current();
        let me = crate::roles::current_user_oid(&auth)
            .map_err(|e| DataFusionError::External(e.into()))?;
        Ok(Self { auth, me })
    }

    /// pg_has_role(role, 'USAGE'): current_user has role's privileges.
    fn usage(&self, role: i64) -> bool {
        role != PUBLIC && self.auth.has_privs_of_role(self.me, role)
    }

    fn name(&self, role: i64) -> String {
        match role {
            PUBLIC => "PUBLIC".to_owned(),
            role => self.auth.name_of(role),
        }
    }

    fn relation(&self, r: &Relation) -> Object {
        self.auth.object(Class::Relation, created(r))
    }

    fn owner(&self, r: &Relation) -> i64 {
        self.relation(r).owner
    }

    /// has_table_privilege(r, mask): any of it.
    fn table(&self, r: &Relation, mask: u64) -> bool {
        let object = self.relation(r);
        object_mask(&self.auth, self.me, Class::Relation, &object, mask, false) != 0
    }

    /// The column `key`'s own grants of any of `mask`.
    fn own_column(&self, r: &Relation, key: i16, mask: u64) -> bool {
        let object = Object {
            owner: self.owner(r),
            acl: (self.auth.object(Class::Column, column_id(created(r), key))).acl,
        };
        object_mask(&self.auth, self.me, Class::Column, &object, mask, false) != 0
    }

    /// has_column_privilege(r, the column `key`, mask).
    fn column(&self, r: &Relation, key: i16, mask: u64) -> bool {
        self.table(r, mask) || self.own_column(r, key, mask)
    }

    /// has_any_column_privilege(r, mask).
    fn any_column(&self, r: &Relation, mask: u64) -> bool {
        self.table(r, mask) || (r.columns.iter()).any(|(_, key)| self.own_column(r, *key, mask))
    }

    /// tables', views' and columns' relations: those current_user owns or has a privilege on.
    fn sees(&self, r: &Relation) -> bool {
        self.usage(self.owner(r)) || self.table(r, ANY_TABLE) || self.any_column(r, ALL_COLUMN)
    }

    /// `sees` of the system relation `s` (`sees_constraints` of masks without SELECT), of
    /// initdb's relacl and attacl: what current_user may do to it.
    fn sees_system(
        &self,
        s: &crate::sysrel::SystemRelation,
        table: u64,
        column: u64,
    ) -> Option<Object> {
        let object = crate::privileges::system_relation(s.oid, &self.auth)?;
        let holds_column = |attnum: i16| {
            let own = crate::privileges::system_column(s.oid, attnum, &self.auth);
            self.holds(Class::Column, &own, column)
        };
        let sees = self.usage(object.owner)
            || self.holds(Class::Relation, &object, table)
            || (1..=s.columns.len() as i16).any(holds_column);
        sees.then_some(object)
    }

    /// columns' WHERE of the system relation `oid`'s column `attnum`: the owner's, or
    /// has_column_privilege of it.
    fn sees_system_column(&self, oid: i64, attnum: i16) -> bool {
        let Some(object) = crate::privileges::system_relation(oid, &self.auth) else {
            return false;
        };
        let column = crate::privileges::system_column(oid, attnum, &self.auth);
        self.usage(object.owner)
            || self.holds(Class::Relation, &object, ALL_COLUMN)
            || self.holds(Class::Column, &column, ALL_COLUMN)
    }

    /// current_user holds any of `mask` on `object`.
    fn holds(&self, class: Class, object: &Object, mask: u64) -> bool {
        object_mask(&self.auth, self.me, class, object, mask, false) != 0
    }

    /// table_constraints' and referential_constraints' tables: as `sees`, but SELECT alone shows
    /// no constraint.
    fn sees_constraints(&self, r: &Relation) -> bool {
        self.usage(self.owner(r))
            || self.table(r, ANY_TABLE & !SELECT)
            || self.any_column(r, ALL_COLUMN & !SELECT)
    }
}

/// A relation the privilege views list: its schema and name, its privileges, and its columns
/// with their own ACLs.
struct Granted {
    schema: &'static str,
    name: String,
    object: Object,
    columns: Vec<(String, Option<Vec<crate::privileges::AclItem>>)>,
}

impl Computed {
    /// strata's relations, then the system relations of initdb's relacl and attacl.
    async fn granted(&self, sight: &Sight) -> DfResult<Vec<Granted>> {
        let mut out = Vec::new();
        for r in self.relations.relations().await? {
            let columns = (r.columns.iter())
                .map(|(column, key)| {
                    let own = (sight.auth).object(Class::Column, column_id(created(&r), *key));
                    (column.clone(), own.acl)
                })
                .collect();
            out.push(Granted {
                schema: "public",
                object: sight.relation(&r),
                name: r.name,
                columns,
            });
        }
        for s in crate::sysrel::system_relations()? {
            let Some(object) = crate::privileges::system_relation(s.oid, &sight.auth) else {
                continue;
            };
            let columns = (s.columns.into_iter().zip(1..))
                .map(|(column, attnum)| {
                    let own = crate::privileges::system_column(s.oid, attnum, &sight.auth);
                    (column, own.acl)
                })
                .collect();
            out.push(Granted {
                schema: s.schema,
                name: s.name,
                object,
                columns,
            });
        }
        Ok(out)
    }

    async fn rows(&self, state: &dyn Session) -> DfResult<Vec<Vec<Option<String>>>> {
        let sight = Sight::new()?;
        let enabled: BTreeSet<i64> = (sight.auth.roles().iter())
            .map(|r| r.oid)
            .filter(|&r| sight.usage(r))
            .collect();
        let database = self.relations.database().to_owned();
        Ok(match self.view {
            View::EnabledRoles => (sight.auth.roles().iter())
                .filter(|r| enabled.contains(&r.oid))
                .map(|r| vec![Some(r.name.clone())])
                .collect(),
            View::ApplicableRoles | View::AdministrableRoleAuthorizations => {
                let admin_only = self.view == View::AdministrableRoleAuthorizations;
                applicable(&sight.auth)
                    .into_iter()
                    .filter(|&(member, _, admin)| sight.usage(member) && (admin || !admin_only))
                    .map(|(member, role, admin)| {
                        vec![
                            Some(sight.name(member)),
                            Some(sight.name(role)),
                            yes_or_no(admin),
                        ]
                    })
                    .collect()
            }
            View::TablePrivileges | View::RoleTableGrants => {
                let mut rows = Vec::new();
                for g in self.granted(&sight).await? {
                    let object = &g.object;
                    for e in explode(&object.acl(Class::Relation), &TABLE_PRIVILEGES) {
                        let role_grants = self.view == View::RoleTableGrants;
                        if !visible(&e, &sight, role_grants, &enabled) {
                            continue;
                        }
                        rows.push(vec![
                            Some(sight.name(e.grantor)),
                            Some(sight.name(e.grantee)),
                            Some(database.clone()),
                            text(g.schema),
                            Some(g.name.clone()),
                            Some(e.privilege.to_owned()),
                            yes_or_no(
                                (e.grantee != PUBLIC
                                    && sight.auth.has_privs_of_role(e.grantee, object.owner))
                                    || e.grantable,
                            ),
                            yes_or_no(e.privilege == "SELECT"),
                        ]);
                    }
                }
                rows
            }
            View::ColumnPrivileges | View::RoleColumnGrants => {
                let names: Vec<&str> = (TABLE_PRIVILEGES.iter().copied())
                    .filter(|p| matches!(*p, "INSERT" | "SELECT" | "UPDATE" | "REFERENCES"))
                    .collect();
                debug_assert_eq!(names.len(), ALL_COLUMN.count_ones() as usize);
                let mut rows = Vec::new();
                for g in self.granted(&sight).await? {
                    let object = &g.object;
                    let relation = explode(&object.acl(Class::Relation), &names);
                    for (column, own) in &g.columns {
                        // The UNION of the relation's privileges, on every column, and the
                        // column's own: one row of each alike.
                        let mut each: BTreeSet<Exploded> = relation.iter().cloned().collect();
                        each.extend(explode(own.as_deref().unwrap_or_default(), &names));
                        for e in each {
                            let role_grants = self.view == View::RoleColumnGrants;
                            if !visible(&e, &sight, role_grants, &enabled) {
                                continue;
                            }
                            rows.push(vec![
                                Some(sight.name(e.grantor)),
                                Some(sight.name(e.grantee)),
                                Some(database.clone()),
                                text(g.schema),
                                Some(g.name.clone()),
                                Some(column.clone()),
                                Some(e.privilege.to_owned()),
                                yes_or_no(
                                    (e.grantee != PUBLIC
                                        && sight.auth.has_privs_of_role(e.grantee, object.owner))
                                        || e.grantable,
                                ),
                            ]);
                        }
                    }
                }
                rows
            }
            View::Schemata => schemata(&sight, &database),
            View::CatalogName => vec![vec![Some(database)]],
            View::Routines | View::Parameters => routines(self.view, &sight, &database)?,
            View::Domains | View::DomainConstraints => domains(self.view, &sight, &database),
            View::ColumnDomainUsage => {
                let relations = self.relations.relations().await?;
                let attributes = attributes(&self.relations, state).await?;
                let types = &sight.auth.types;
                let mut rows = Vec::new();
                for r in relations.iter().filter(|r| r.def.is_some()) {
                    for a in attributes.get(&r.oid).into_iter().flatten() {
                        let Some(t) = types.by_oid(a.typid).filter(|t| t.domain().is_some()) else {
                            continue;
                        };
                        if !sight.usage(sight.auth.object(Class::Type, t.oid).owner) {
                            continue;
                        }
                        rows.push(vec![
                            text(&database),
                            text("public"),
                            Some(t.name.clone()),
                            text(&database),
                            text("public"),
                            Some(r.name.clone()),
                            Some(a.name.clone()),
                        ]);
                    }
                }
                rows
            }
            View::Tables | View::Views => {
                let relations = self.relations.relations().await?;
                let mut rows = Vec::new();
                for r in relations.iter().filter(|r| sight.sees(r)) {
                    let events = events(&relations, r, None);
                    let insertable = yes_or_no(events & EVENT_INSERT != 0);
                    let row = match (self.view, &r.query) {
                        (View::Tables, query) => vec![
                            Some(database.clone()),
                            text("public"),
                            Some(r.name.clone()),
                            text(if query.is_some() {
                                "VIEW"
                            } else {
                                "BASE TABLE"
                            }),
                            None,
                            None,
                            None,
                            None,
                            None,
                            insertable,
                            yes_or_no(false),
                            None,
                        ],
                        (_, Some(query)) => vec![
                            Some(database.clone()),
                            text("public"),
                            Some(r.name.clone()),
                            // pg_get_viewdef's text is Postgres's deparsed query; strata keeps
                            // the client's.
                            sight.usage(sight.owner(r)).then(|| query.clone()),
                            // No WITH CHECK OPTION in strata (D63).
                            text("NONE"),
                            yes_or_no(events & EVENT_UPDATE_DELETE == EVENT_UPDATE_DELETE),
                            insertable,
                            // No triggers.
                            yes_or_no(false),
                            yes_or_no(false),
                            yes_or_no(false),
                        ],
                        (_, None) => continue,
                    };
                    rows.push(row);
                }
                for s in crate::sysrel::system_relations()? {
                    let Some(object) = sight.sees_system(&s, ANY_TABLE, ALL_COLUMN) else {
                        continue;
                    };
                    let view = crate::sysrel::system_view(&s.name);
                    let events = match s.kind {
                        TableType::View => view.map_or(0, |v| v.events),
                        _ => EVENT_ALL,
                    };
                    let insertable = yes_or_no(events & EVENT_INSERT != 0);
                    rows.push(match (self.view, view) {
                        (View::Tables, _) => vec![
                            Some(database.clone()),
                            text(s.schema),
                            Some(s.name),
                            text(match s.kind {
                                TableType::View => "VIEW",
                                _ => "BASE TABLE",
                            }),
                            None,
                            None,
                            None,
                            None,
                            None,
                            insertable,
                            yes_or_no(false),
                            None,
                        ],
                        (_, Some(view)) => vec![
                            Some(database.clone()),
                            text(s.schema),
                            Some(s.name),
                            sight.usage(object.owner).then(|| view.definition.clone()),
                            text("NONE"),
                            yes_or_no(events & EVENT_UPDATE_DELETE == EVENT_UPDATE_DELETE),
                            insertable,
                            yes_or_no(false),
                            yes_or_no(false),
                            yes_or_no(false),
                        ],
                        (_, None) => continue,
                    });
                }
                rows
            }
            View::Columns => {
                let relations = self.relations.relations().await?;
                let attributes = attributes(&self.relations, state).await?;
                let mut rows = Vec::new();
                for r in &relations {
                    let owner = sight.usage(sight.owner(r));
                    for a in attributes.get(&r.oid).into_iter().flatten() {
                        let Some((_, key)) = r.columns.get(a.num as usize - 1) else {
                            continue;
                        };
                        if !(owner || sight.column(r, *key, ALL_COLUMN)) {
                            continue;
                        }
                        rows.push(column_row(&database, &relations, r, a));
                    }
                }
                for row in crate::sysrel::SYSTEM_COLUMNS.iter() {
                    let place = |i: usize| row.get(i).copied().flatten();
                    let (Some(name), Some(attnum)) = (place(1), place(3)) else {
                        continue;
                    };
                    let oid = crate::sysrel::relation_oid(name);
                    let attnum = attnum.parse::<i16>().ok();
                    let (Some(oid), Some(attnum)) = (oid, attnum) else {
                        continue;
                    };
                    if !sight.sees_system_column(oid, attnum) {
                        continue;
                    }
                    rows.push(system_column_row(&database, row));
                }
                rows
            }
            View::TableConstraints
            | View::KeyColumnUsage
            | View::ReferentialConstraints
            | View::ConstraintColumnUsage
            | View::CheckConstraints => {
                let relations = self.relations.relations().await?;
                let tables: Vec<&Relation> =
                    (relations.iter()).filter(|r| r.def.is_some()).collect();
                let objects = self.relations.objects(&relations).await?;
                let not_null = match self.view {
                    View::TableConstraints | View::CheckConstraints => {
                        attributes(&self.relations, state).await?
                    }
                    _ => HashMap::new(),
                };
                let constraints = Constraints {
                    sight: &sight,
                    database: &database,
                    tables,
                    objects,
                    attributes: not_null,
                };
                let mut rows = match self.view {
                    View::TableConstraints => constraints.table_constraints(),
                    View::KeyColumnUsage => constraints.key_column_usage(),
                    View::ReferentialConstraints => constraints.referential_constraints(),
                    View::ConstraintColumnUsage => constraints.constraint_column_usage(),
                    _ => constraints.check_constraints(),
                };
                rows.extend(system_constraints(self.view, &sight, &database)?);
                rows
            }
        })
    }
}

/// A row of sysrel::SYSTEM_COLUMNS as columns gives it in `database`: table_catalog and the
/// other catalog columns (character_set_, collation_, domain_, udt_ and scope_catalog), the
/// meta's database's name there, are current_database().
fn system_column_row(database: &str, row: &[Option<&str>]) -> Vec<Option<String>> {
    const CATALOGS: [usize; 5] = [16, 19, 22, 25, 28];
    let place = |i: usize| row.get(i).copied().flatten();
    (0..View::Columns.columns().len())
        .map(|i| match i {
            0 => text(database),
            i if CATALOGS.contains(&i) => place(i - 1).map(|_| database.to_owned()),
            i => place(i - 1).map(str::to_owned),
        })
        .collect()
}

/// The constraint views' rows of the system relations and domains: their keys and the domains'
/// CHECKs (sysrel::SYSTEM_CONSTRAINTS), and the CHECK Postgres names for each NOT NULL column of
/// a system table (is_nullable of SYSTEM_COLUMNS). Seen as Postgres's WHERE has it:
/// table_constraints' by a role that may change the table, key_column_usage's by one that may
/// use the column, constraint_column_usage's and check_constraints' by the owner's members. No
/// system relation has a foreign key, so referential_constraints has none of them.
fn system_constraints(
    view: View,
    sight: &Sight,
    database: &str,
) -> DfResult<Vec<Vec<Option<String>>>> {
    let relations: HashMap<String, crate::sysrel::SystemRelation> =
        (crate::sysrel::system_relations()?.into_iter())
            .map(|s| (s.name.clone(), s))
            .collect();
    // Only tables have constraints or NOT NULL columns.
    let table_of = |name: Option<&str>| relations.get(name?);
    let owns = |s: &crate::sysrel::SystemRelation| {
        crate::privileges::system_relation(s.oid, &sight.auth)
            .is_some_and(|object| sight.usage(object.owner))
    };
    // (relation, attnum, column) of each NOT NULL column of a system table. Postgres names its
    // CHECK `<namespace oid>_<relation oid>_<attnum>_not_null`: all are pg_catalog's
    // (information_schema's tables have none).
    let not_nulls = (crate::sysrel::SYSTEM_COLUMNS.iter()).filter_map(|row| {
        let place = |i: usize| row.get(i).copied().flatten();
        if place(5) != Some("NO") {
            return None;
        }
        let s = table_of(place(1))?;
        Some((s, place(3)?.parse::<i16>().ok()?, place(2)?))
    });
    let not_null_name = |s: &crate::sysrel::SystemRelation, attnum: i16| -> String {
        format!(
            "{}_{}_{attnum}_not_null",
            crate::relations::PG_CATALOG,
            s.oid
        )
    };
    let named = |schema: &str, name: &str| vec![text(database), text(schema), text(name)];
    let mut rows = Vec::new();
    match view {
        View::TableConstraints => {
            let changes = |s| sight.sees_system(s, ANY_TABLE & !SELECT, ALL_COLUMN & !SELECT);
            for c in crate::sysrel::SYSTEM_CONSTRAINTS.iter() {
                let Some(s) = table_of(c.relation).filter(|s| changes(s).is_some()) else {
                    continue;
                };
                let kind = match c.kind {
                    "p" => "PRIMARY KEY",
                    "u" => "UNIQUE",
                    _ => continue,
                };
                let mut row = named(c.schema, c.name);
                row.extend([text(database), text(s.schema), Some(s.name.clone())]);
                row.extend([
                    text(kind),
                    yes_or_no(false),
                    yes_or_no(false),
                    yes_or_no(true),
                    c.nulls_distinct.and_then(yes_or_no),
                ]);
                rows.push(row);
            }
            for (s, attnum, _) in not_nulls.filter(|(s, ..)| changes(s).is_some()) {
                let mut row = named(s.schema, &not_null_name(s, attnum));
                row.extend([text(database), text(s.schema), Some(s.name.clone())]);
                row.extend([
                    text("CHECK"),
                    yes_or_no(false),
                    yes_or_no(false),
                    yes_or_no(true),
                    None,
                ]);
                rows.push(row);
            }
        }
        View::KeyColumnUsage | View::ConstraintColumnUsage => {
            for c in crate::sysrel::SYSTEM_CONSTRAINTS.iter() {
                let Some(s) = table_of(c.relation) else {
                    continue;
                };
                if view == View::ConstraintColumnUsage && !owns(s) {
                    continue;
                }
                for (n, &attnum) in c.key.iter().enumerate() {
                    let Some(column) = s.columns.get(attnum as usize - 1) else {
                        continue;
                    };
                    let table = [text(database), text(s.schema), Some(s.name.clone())];
                    if view == View::ConstraintColumnUsage {
                        let mut row = table.to_vec();
                        row.push(Some(column.clone()));
                        row.extend(named(c.schema, c.name));
                        rows.push(row);
                    } else if sight.sees_system_column(s.oid, attnum) {
                        let mut row = named(c.schema, c.name);
                        row.extend(table);
                        row.extend([Some(column.clone()), text(n + 1), None]);
                        rows.push(row);
                    }
                }
            }
        }
        View::CheckConstraints => {
            for c in crate::sysrel::SYSTEM_CONSTRAINTS.iter() {
                // Only a domain's CHECK has a clause: its type's owner is the bootstrap superuser.
                let Some(clause) = c.clause else {
                    continue;
                };
                if sight.usage(crate::roles::BOOTSTRAP) {
                    let mut row = named(c.schema, c.name);
                    row.push(text(clause));
                    rows.push(row);
                }
            }
            for (s, attnum, column) in not_nulls.filter(|(s, ..)| owns(s)) {
                let mut row = named(s.schema, &not_null_name(s, attnum));
                row.push(text(format!("{column} IS NOT NULL")));
                rows.push(row);
            }
        }
        _ => {}
    }
    Ok(rows)
}

/// routines' and parameters' rows: the built-in functions' (strata has no others), of
/// Postgres's view definitions over pg_proc, pg_type and pg_language, each column by name.
/// Seen by the owner's members and those that may execute the function; the owner's members
/// see routine_definition and parameter_default.
fn routines(view: View, sight: &Sight, database: &str) -> DfResult<Vec<Vec<Option<String>>>> {
    let builtins = crate::describe::builtins()?;
    let pg_catalog = i64::from(crate::relations::PG_CATALOG);
    let schema_of = |namespace: i64| match namespace {
        n if n == pg_catalog => Some("pg_catalog"),
        n if n == builtins.information_schema() => Some("information_schema"),
        _ => None,
    };
    // data_type: an array's ARRAY, else format_type. Every built-in's parameter and result
    // types are pg_catalog's (none is information_schema's domain), so none is USER-DEFINED and
    // every udt_schema is pg_catalog.
    let data_type = |oid: i64, t: &crate::describe::TypeRow| {
        if t.elem != 0 && t.len == -1 {
            return "ARRAY".to_owned();
        }
        match crate::pgcatalog::type_name(oid) {
            name if name.parse::<i64>().is_err() => name,
            _ => crate::describe::type_name(builtins, oid, None).unwrap_or_default(),
        }
    };
    let owner = sight.usage(crate::roles::BOOTSTRAP);
    let shape = view.schema();
    let mut rows = Vec::new();
    for (oid, p) in builtins.procs() {
        let Some(schema) = schema_of(p.namespace) else {
            continue;
        };
        // Postgres's WHERE is the owner's members or EXECUTE; the owner holds EXECUTE in every
        // built-in's proacl, so EXECUTE alone decides.
        let executes =
            crate::privileges::executes_system_function(p.acl.as_deref(), sight.me, &sight.auth);
        if !executes {
            continue;
        }
        let specific = format!("{}_{oid}", p.name);
        // No built-in is a procedure (prokind p): a routine's columns of its result are each
        // function's.
        if view == View::Routines {
            let returns = builtins.type_row(p.returns);
            let value = |column: &str| -> Option<String> {
                match column {
                    "specific_catalog" | "routine_catalog" => text(database),
                    "specific_schema" | "routine_schema" => text(schema),
                    "specific_name" => text(&specific),
                    "routine_name" => text(&p.name),
                    // An aggregate's and a window function's: NULL.
                    "routine_type" => (p.kind == "f").then(|| "FUNCTION".to_owned()),
                    "data_type" => returns.map(|t| data_type(p.returns, t)),
                    "type_udt_catalog" => text(database),
                    "type_udt_schema" => text("pg_catalog"),
                    "type_udt_name" => returns.and_then(|t| text(&t.name)),
                    "dtd_identifier" => text(0),
                    "routine_body" => text(if p.language == "sql" {
                        "SQL"
                    } else {
                        "EXTERNAL"
                    }),
                    "routine_definition" => owner.then(|| p.source.clone()),
                    "external_name" => (p.language == "c").then(|| p.source.clone()),
                    "external_language" => text(p.language.to_uppercase()),
                    "parameter_style" => text("GENERAL"),
                    "is_deterministic" => yes_or_no(p.immutable),
                    "sql_data_access" => text("MODIFIES"),
                    "is_null_call" => yes_or_no(p.strict),
                    "schema_level_routine" => yes_or_no(true),
                    "max_dynamic_result_sets" => text(0),
                    "security_type" => text(if p.definer { "DEFINER" } else { "INVOKER" }),
                    "as_locator" | "is_udt_dependent" => yes_or_no(false),
                    _ => None,
                }
            };
            rows.push(shape.fields().iter().map(|f| value(f.name())).collect());
            continue;
        }
        let types = p.all.as_deref().unwrap_or(&p.inputs);
        // pg_get_function_arg_default: the defaults are the last inputs'.
        let first_default = p.inputs.len() - p.defaults.len();
        let mut inputs = 0;
        for (n, &ty) in types.iter().enumerate() {
            let mode = (p.modes.as_ref()).map_or("i", |m| m.get(n).map_or("", String::as_str));
            let input = matches!(mode, "i" | "v");
            inputs += usize::from(input);
            let Some(t) = builtins.type_row(ty) else {
                continue;
            };
            let default = (owner && input && inputs > first_default)
                .then(|| {
                    p.defaults
                        .get(inputs - 1 - first_default)
                        .map(|d| d.to_string())
                })
                .flatten();
            let value = |column: &str| -> Option<String> {
                match column {
                    "specific_catalog" | "udt_catalog" => text(database),
                    "specific_schema" => text(schema),
                    "specific_name" => text(&specific),
                    "ordinal_position" | "dtd_identifier" => text(n + 1),
                    "parameter_mode" => text(match mode {
                        "i" | "v" => "IN",
                        // No built-in has a TABLE (t) or INOUT parameter.
                        "o" => "OUT",
                        _ => return None,
                    }),
                    "is_result" | "as_locator" => yes_or_no(false),
                    "parameter_name" => (p.names.as_ref())
                        .and_then(|names| names.get(n))
                        .filter(|name| !name.is_empty())
                        .cloned(),
                    "data_type" => Some(data_type(ty, t)),
                    "udt_schema" => text("pg_catalog"),
                    "udt_name" => text(&t.name),
                    "parameter_default" => default.clone(),
                    _ => None,
                }
            };
            rows.push(shape.fields().iter().map(|f| value(f.name())).collect());
        }
    }
    Ok(rows)
}

/// table_privileges' and column_privileges' WHERE: current_user has the grantor's or the
/// grantee's privileges, or the grantee is PUBLIC. role_*_grants': the grantor or the grantee
/// is an enabled role.
fn visible(e: &Exploded, sight: &Sight, role_grants: bool, enabled: &BTreeSet<i64>) -> bool {
    if role_grants {
        return enabled.contains(&e.grantor) || enabled.contains(&e.grantee);
    }
    sight.usage(e.grantor) || sight.usage(e.grantee) || e.grantee == PUBLIC
}

/// applicable_roles' memberships before its WHERE: (member, role, admin) of each grant, and the
/// database's owner's implicit one of pg_database_owner, distinct.
fn applicable(auth: &Auth) -> BTreeSet<(i64, i64, bool)> {
    let owner = auth
        .object(Class::Database, crate::privileges::DATABASE)
        .owner;
    (auth.members().iter())
        .map(|m| (m.member, m.role, m.admin))
        .chain([(owner, crate::roles::DATABASE_OWNER, false)])
        .collect()
}

/// schemata: pg_namespace's schemas current_user owns or may use or create in.
fn schemata(sight: &Sight, database: &str) -> Vec<Vec<Option<String>>> {
    let schemas = [
        ("information_schema", crate::privileges::catalog_schema()),
        ("pg_catalog", crate::privileges::catalog_schema()),
        (
            "public",
            (sight.auth).object(Class::Namespace, crate::privileges::PUBLIC_SCHEMA),
        ),
    ];
    let mut rows = Vec::new();
    for (name, object) in schemas {
        let mask = crate::privileges::CREATE | crate::privileges::USAGE;
        let uses = object_mask(
            &sight.auth,
            sight.me,
            Class::Namespace,
            &object,
            mask,
            false,
        );
        if !(sight.usage(object.owner) || uses != 0) {
            continue;
        }
        rows.push(vec![
            text(database),
            text(name),
            Some(sight.name(object.owner)),
            None,
            None,
            None,
            None,
        ]);
    }
    rows
}

/// A column as pg_attribute and pg_attrdef give it.
struct Attribute {
    name: String,
    /// attnum: its place.
    num: i16,
    typid: i64,
    typmod: i64,
    not_null: bool,
    /// attidentity: `a`, `d` or empty.
    identity: String,
    generated: bool,
    /// pg_attrdef's: the DEFAULT, or a generated column's expression.
    default: Option<String>,
}

/// `name` of `batch`, as `ty`.
fn cast_column(batch: &RecordBatch, name: &str, ty: &DataType) -> DfResult<ArrayRef> {
    let column = (batch.column_by_name(name))
        .ok_or_else(|| DataFusionError::Internal(format!("pg_catalog has no column {name}")))?;
    Ok(datafusion::arrow::compute::cast(column, ty)?)
}

/// The columns of each relation, by its oid, in their order.
async fn attributes(
    relations: &Relations,
    state: &dyn Session,
) -> DfResult<HashMap<i32, Vec<Attribute>>> {
    let mut defaults: HashMap<(i64, i64), String> = HashMap::new();
    for batch in relations.system_rows(state, "pg_attrdef").await? {
        let relids = cast_column(&batch, "adrelid", &DataType::Int64)?;
        let nums = cast_column(&batch, "adnum", &DataType::Int64)?;
        let exprs = cast_column(&batch, "adbin", &DataType::Utf8)?;
        let (relids, nums) = (
            relids.as_primitive::<Int64Type>(),
            nums.as_primitive::<Int64Type>(),
        );
        for (row, expr) in exprs.as_string::<i32>().iter().enumerate() {
            if let Some(expr) = expr {
                defaults.insert((relids.value(row), nums.value(row)), expr.to_owned());
            }
        }
    }
    let mut out: HashMap<i32, Vec<Attribute>> = HashMap::new();
    for batch in relations.system_rows(state, "pg_attribute").await? {
        let int = |name| cast_column(&batch, name, &DataType::Int64);
        let (relids, nums, typids, typmods) = (
            int("attrelid")?,
            int("attnum")?,
            int("atttypid")?,
            int("atttypmod")?,
        );
        let (relids, nums, typids, typmods) = (
            relids.as_primitive::<Int64Type>(),
            nums.as_primitive::<Int64Type>(),
            typids.as_primitive::<Int64Type>(),
            typmods.as_primitive::<Int64Type>(),
        );
        let names = cast_column(&batch, "attname", &DataType::Utf8)?;
        let identities = cast_column(&batch, "attidentity", &DataType::Utf8)?;
        let generateds = cast_column(&batch, "attgenerated", &DataType::Utf8)?;
        let not_nulls = cast_column(&batch, "attnotnull", &DataType::Boolean)?;
        let dropped = cast_column(&batch, "attisdropped", &DataType::Boolean)?;
        let (names, identities, generateds) = (
            names.as_string::<i32>(),
            identities.as_string::<i32>(),
            generateds.as_string::<i32>(),
        );
        let (not_nulls, dropped) = (not_nulls.as_boolean(), dropped.as_boolean());
        for row in 0..batch.num_rows() {
            let (relid, num) = (relids.value(row), nums.value(row));
            if num <= 0 || dropped.value(row) {
                continue;
            }
            let Ok(relid32) = i32::try_from(relid) else {
                continue;
            };
            out.entry(relid32).or_default().push(Attribute {
                name: names.value(row).to_owned(),
                num: num as i16,
                typid: typids.value(row),
                typmod: if typmods.is_valid(row) {
                    typmods.value(row)
                } else {
                    -1
                },
                not_null: not_nulls.value(row),
                identity: identities.value(row).to_owned(),
                generated: !generateds.value(row).is_empty(),
                default: defaults.get(&(relid, num)).cloned(),
            });
        }
    }
    for columns in out.values_mut() {
        columns.sort_by_key(|a| a.num);
    }
    Ok(out)
}

/// relation_is_updatable's events (rewriteHandler.c), by their bits.
const EVENT_UPDATE: u8 = 1 << 2;
const EVENT_INSERT: u8 = 1 << 3;
const EVENT_DELETE: u8 = 1 << 4;
const EVENT_ALL: u8 = EVENT_UPDATE | EVENT_INSERT | EVENT_DELETE;
/// What views' is_updatable and pg_column_is_updatable ask for.
const EVENT_UPDATE_DELETE: u8 = EVENT_UPDATE | EVENT_DELETE;

/// relation_is_updatable: the events `r` takes, of its `columns` only if some are named. A
/// table takes all; a view those strata rewrites onto its base (updatable.rs), when its base takes
/// them too, and INSERT and UPDATE only where a column is updatable.
fn events(relations: &[Relation], r: &Relation, columns: Option<&[String]>) -> u8 {
    events_within(relations, r, columns, 0)
}

fn events_within(
    relations: &[Relation],
    r: &Relation,
    columns: Option<&[String]>,
    depth: usize,
) -> u8 {
    let Some(query) = &r.query else {
        return EVENT_ALL;
    };
    // A view cannot read itself, through others or not; the bound only guards the recursion.
    if depth > relations.len() {
        return 0;
    }
    let names: Vec<String> = r.columns.iter().map(|(n, _)| n.clone()).collect();
    let Ok(mut view) = crate::updatable::View::parse(&r.name, &names, query) else {
        return 0;
    };
    let Some((base, wildcard)) = view.base() else {
        return 0;
    };
    let base = match base.0.as_slice() {
        [name] => name.as_ident().map(crate::ddl::column_name),
        [schema, name]
            if schema
                .as_ident()
                .is_some_and(|s| crate::ddl::column_name(s) == "public") =>
        {
            name.as_ident().map(crate::ddl::column_name)
        }
        _ => None,
    };
    let Some(base) = (base.as_ref()).and_then(|b| relations.iter().find(|r| &r.name == b)) else {
        return 0;
    };
    if wildcard {
        let base_columns: Vec<String> = base.columns.iter().map(|(n, _)| n.clone()).collect();
        view.expand(&base_columns);
    }
    let updatable: Vec<String> = (names.iter())
        .filter(|c| columns.is_none_or(|columns| columns.contains(c)))
        .filter_map(|c| view.base_column(c))
        .collect();
    let (events, base_columns) = match updatable.is_empty() {
        true => (EVENT_DELETE, None),
        false => (EVENT_ALL, Some(updatable.as_slice())),
    };
    events & events_within(relations, base, base_columns, depth + 1)
}

/// _pg_char_max_length: varchar(n)'s n.
fn char_max_length(typid: i64, typmod: i64) -> Option<i64> {
    match typid {
        _ if typmod == -1 => None,
        1042 | 1043 => Some(typmod - 4),
        1560 | 1562 => Some(typmod),
        _ => None,
    }
}

/// _pg_char_octet_length: in UTF8, up to 4 bytes a character.
fn char_octet_length(typid: i64, typmod: i64) -> Option<i64> {
    match typid {
        25 | 1042 | 1043 if typmod == -1 => Some(1 << 30),
        25 | 1042 | 1043 => char_max_length(typid, typmod).map(|n| n * 4),
        _ => None,
    }
}

/// _pg_numeric_precision.
fn numeric_precision(typid: i64, typmod: i64) -> Option<i64> {
    match typid {
        21 => Some(16),
        23 => Some(32),
        20 => Some(64),
        1700 if typmod == -1 => None,
        1700 => Some(((typmod - 4) >> 16) & 0xffff),
        700 => Some(24),
        701 => Some(53),
        _ => None,
    }
}

/// _pg_numeric_precision_radix.
fn numeric_precision_radix(typid: i64) -> Option<i64> {
    match typid {
        21 | 23 | 20 | 700 | 701 => Some(2),
        1700 => Some(10),
        _ => None,
    }
}

/// _pg_numeric_scale.
fn numeric_scale(typid: i64, typmod: i64) -> Option<i64> {
    match typid {
        21 | 23 | 20 => Some(0),
        1700 if typmod == -1 => None,
        1700 => Some((typmod - 4) & 0xffff),
        _ => None,
    }
}

/// _pg_datetime_precision.
fn datetime_precision(typid: i64, typmod: i64) -> Option<i64> {
    match typid {
        1082 => Some(0),
        1083 | 1114 | 1184 | 1266 if typmod < 0 => Some(6),
        1083 | 1114 | 1184 | 1266 => Some(typmod),
        1186 if typmod < 0 || typmod & 0xffff == 0xffff => Some(6),
        1186 => Some(typmod & 0xffff),
        _ => None,
    }
}

/// An identity column's sequence as Postgres makes it for the column's type: from 1 by 1 up to
/// the type's largest value, no cycle. strata's ids go so (meta.rs Ids), each aggregator's rising.
fn identity_maximum(typid: i64) -> Option<String> {
    match typid {
        21 => text(i16::MAX),
        23 => text(i32::MAX),
        _ => text(i64::MAX),
    }
}

/// The rows of domains and domain_constraints: the user's domains whose owner current_user is a
/// member of or that it may use (USAGE).
fn domains(view: View, sight: &Sight, database: &str) -> Vec<Vec<Option<String>>> {
    use crate::privileges::USAGE;
    let mut rows = Vec::new();
    for t in sight.auth.types.iter() {
        let Some(d) = t.domain() else {
            continue;
        };
        let object = sight.auth.object(Class::Type, t.oid);
        let usable = object_mask(&sight.auth, sight.me, Class::Type, &object, USAGE, false) != 0;
        if !(sight.usage(object.owner) || usable) {
            continue;
        }
        if view == View::DomainConstraints {
            for c in &d.constraints {
                rows.push(vec![
                    text(database),
                    text("public"),
                    Some(c.name.clone()),
                    text(database),
                    text("public"),
                    Some(t.name.clone()),
                    yes_or_no(false),
                    yes_or_no(false),
                ]);
            }
            continue;
        }
        // The base type's description, as a column of the domain has it.
        let a = Attribute {
            name: String::new(),
            num: 1,
            typid: t.oid,
            typmod: -1,
            not_null: false,
            identity: String::new(),
            generated: false,
            default: None,
        };
        let r = Relation {
            name: String::new(),
            oid: 0,
            def: None,
            columns: Vec::new(),
            query: None,
        };
        let column = column_row(database, &[], &r, &a);
        let collation = match d.collation.as_deref() {
            Some(c @ ("C" | "POSIX")) => Some(c),
            _ => None,
        };
        let mut row = vec![text(database), text("public"), Some(t.name.clone())];
        // The domain itself is no array: a base type of pg_catalog is format_type's.
        let data_type = match column[7].as_deref() {
            Some("ARRAY") => Some(crate::pgcatalog::type_name(d.base_oid)),
            _ => column[7].clone(),
        };
        row.push(data_type);
        row.extend(column[8..10].iter().cloned());
        row.extend([None, None, None]);
        row.extend([
            collation.map(|_| database.to_owned()),
            collation.map(|_| "pg_catalog".to_owned()),
            collation.map(str::to_owned),
        ]);
        row.extend(column[10..16].iter().cloned());
        row.push(d.default.as_deref().map(crate::domains::default_shown));
        row.extend(column[25..32].iter().cloned());
        row.push(text(1));
        rows.push(row);
    }
    rows
}

/// A row of columns.
fn column_row(
    database: &str,
    relations: &[Relation],
    r: &Relation,
    a: &Attribute,
) -> Vec<Option<String>> {
    let types = &crate::roles::current().types;
    // A column of a domain is described by the domain's base type and modifier
    // (_pg_truetypid, _pg_truetypmod), and names the domain.
    let domain = types.by_oid(a.typid).filter(|t| t.domain().is_some());
    let (typid, typmod) = match domain.and_then(|t| t.domain()) {
        Some(d) => (d.base_oid, i64::from(d.typmod)),
        None => (a.typid, a.typmod),
    };
    let ty = u32::try_from(typid).ok().and_then(Type::from_oid);
    let vector = typid == i64::from(crate::vector::OID);
    // A user's type (udt.rs), in public, or its array.
    let user = (types.by_oid(typid).map(|t| t.name.clone()))
        .or_else(|| types.by_array_oid(typid).map(|t| t.array_name.clone()));
    // Postgres names a type of pg_catalog as format_type does and any other (pgvector's, a
    // user's, in public) USER-DEFINED.
    let data_type = match &ty {
        Some(ty) if matches!(ty.kind(), Kind::Array(_)) => "ARRAY".to_owned(),
        None if types.by_array_oid(typid).is_some() => "ARRAY".to_owned(),
        _ if vector || user.is_some() => "USER-DEFINED".to_owned(),
        _ => crate::pgcatalog::type_name(typid),
    };
    let (udt_schema, udt_name) = match (&ty, user) {
        (Some(ty), _) => ("pg_catalog", ty.name().to_owned()),
        (None, _) if vector => ("public", "vector".to_owned()),
        (None, Some(name)) => ("public", name),
        (None, None) => ("pg_catalog", typid.to_string()),
    };
    let identity = !a.identity.is_empty();
    let updatable = match r.query {
        None => true,
        Some(_) => {
            let column = [a.name.clone()];
            events(relations, r, Some(&column)) & EVENT_UPDATE_DELETE == EVENT_UPDATE_DELETE
        }
    };
    vec![
        text(database),
        text("public"),
        Some(r.name.clone()),
        Some(a.name.clone()),
        text(a.num),
        a.default.clone().filter(|_| !a.generated),
        yes_or_no(!a.not_null),
        Some(data_type),
        char_max_length(typid, typmod).map(|n| n.to_string()),
        char_octet_length(typid, typmod).map(|n| n.to_string()),
        numeric_precision(typid, typmod).map(|n| n.to_string()),
        numeric_precision_radix(typid).map(|n| n.to_string()),
        numeric_scale(typid, typmod).map(|n| n.to_string()),
        datetime_precision(typid, typmod).map(|n| n.to_string()),
        // _pg_interval_type: format_type's words after `interval`, the precision with them;
        // interval_precision, which Postgres has no use for.
        (typid == 1186 && typmod >= 0)
            .then(|| crate::pgcatalog::interval_fields(typmod))
            .flatten()
            .map(|fields| match typmod & 0xffff {
                0xffff => fields.to_owned(),
                precision => format!("{fields}({precision})"),
            }),
        None,
        // The character set, unnamed in Postgres; the collation, named only where it is not the
        // default, which strata's columns always have.
        None,
        None,
        None,
        None,
        None,
        None,
        domain.map(|_| database.to_owned()),
        domain.map(|_| "public".to_owned()),
        domain.map(|t| t.name.clone()),
        text(database),
        text(udt_schema),
        Some(udt_name),
        None,
        None,
        None,
        None,
        text(a.num),
        yes_or_no(false),
        yes_or_no(identity),
        match a.identity.as_str() {
            "a" => text("ALWAYS"),
            "d" => text("BY DEFAULT"),
            _ => None,
        },
        identity.then(|| "1".to_owned()),
        identity.then(|| "1".to_owned()),
        identity.then(|| identity_maximum(typid)).flatten(),
        identity.then(|| "1".to_owned()),
        yes_or_no(false),
        text(if a.generated { "ALWAYS" } else { "NEVER" }),
        a.default.clone().filter(|_| a.generated),
        yes_or_no(updatable),
    ]
}

/// The constraint views' sources: the tables of public, and their constraints and indexes.
struct Constraints<'a> {
    sight: &'a Sight,
    database: &'a str,
    tables: Vec<&'a Relation>,
    objects: Objects,
    /// The tables' columns, for their NOT NULLs: of table_constraints and check_constraints only.
    attributes: HashMap<i32, Vec<Attribute>>,
}

/// confupdtype's and confdeltype's rules.
fn rule(action: &str) -> Option<String> {
    text(match action {
        "c" => "CASCADE",
        "n" => "SET NULL",
        "d" => "SET DEFAULT",
        "r" => "RESTRICT",
        "a" => "NO ACTION",
        _ => return None,
    })
}

/// pg_get_expr of a CHECK's expression: what pg_get_constraintdef's `CHECK (expr)` holds, before
/// the ` NO INHERIT` and ` NOT VALID` it may add.
fn check_clause(def: &str) -> Option<String> {
    let def = def.strip_suffix(" NOT VALID").unwrap_or(def);
    let def = def.strip_suffix(" NO INHERIT").unwrap_or(def);
    let clause = def.strip_prefix("CHECK (")?.strip_suffix(')')?;
    text(clause)
}

impl Constraints<'_> {
    fn table(&self, oid: i32) -> Option<&Relation> {
        self.tables.iter().copied().find(|r| r.oid == oid)
    }

    /// The name of `table`'s column at `place`, and its key.
    fn column(table: &Relation, place: i16) -> Option<&(String, i16)> {
        table
            .columns
            .get(usize::try_from(place).ok()?.checked_sub(1)?)
    }

    /// The constraint row's columns of its schema and name.
    fn named(&self, name: &str) -> [Option<String>; 3] {
        [text(self.database), text("public"), text(name)]
    }

    /// Postgres's name for the NOT NULL of a table's column, which pg_constraint does not hold.
    fn not_null_name(table: &Relation, a: &Attribute) -> String {
        format!(
            "{}_{}_{}_not_null",
            crate::relations::PUBLIC,
            table.oid,
            a.num
        )
    }

    fn not_nulls(&self, table: &Relation) -> impl Iterator<Item = &Attribute> {
        (self.attributes.get(&table.oid).into_iter().flatten()).filter(|a| a.not_null)
    }

    fn table_constraints(&self) -> Vec<Vec<Option<String>>> {
        let mut rows = Vec::new();
        for table in self
            .tables
            .iter()
            .filter(|t| self.sight.sees_constraints(t))
        {
            let of_table = [
                text(self.database),
                text("public"),
                Some(table.name.clone()),
            ];
            for c in self
                .objects
                .constraints
                .iter()
                .filter(|c| c.table == table.oid)
            {
                let kind = match c.kind.as_str() {
                    "c" => "CHECK",
                    "f" => "FOREIGN KEY",
                    "p" => "PRIMARY KEY",
                    "u" => "UNIQUE",
                    _ => continue,
                };
                let nulls_distinct = (c.kind == "u").then(|| {
                    let index = self.objects.indexes.iter().find(|i| i.oid == c.index);
                    yes_or_no(index.is_some_and(|i| !i.nulls_not_distinct))
                });
                let mut row: Vec<Option<String>> = self.named(&c.name).into();
                row.extend(of_table.clone());
                row.extend([
                    text(kind),
                    yes_or_no(c.deferrable),
                    yes_or_no(c.deferred),
                    yes_or_no(true),
                    nulls_distinct.flatten(),
                ]);
                rows.push(row);
            }
            for a in self.not_nulls(table) {
                let mut row: Vec<Option<String>> =
                    self.named(&Self::not_null_name(table, a)).into();
                row.extend(of_table.clone());
                row.extend([
                    text("CHECK"),
                    yes_or_no(false),
                    yes_or_no(false),
                    yes_or_no(true),
                    None,
                ]);
                rows.push(row);
            }
        }
        rows
    }

    fn key_column_usage(&self) -> Vec<Vec<Option<String>>> {
        let mut rows = Vec::new();
        for c in &self.objects.constraints {
            let (Some(table), Some(key)) = (self.table(c.table), &c.key) else {
                continue;
            };
            if !matches!(c.kind.as_str(), "p" | "u" | "f") {
                continue;
            }
            let owner = self.sight.usage(self.sight.owner(table));
            for (n, &place) in key.iter().enumerate() {
                let Some((column, column_key)) = Self::column(table, place) else {
                    continue;
                };
                if !(owner || self.sight.column(table, *column_key, ALL_COLUMN)) {
                    continue;
                }
                // _pg_index_position: where the referenced column is in the unique index the
                // foreign key uses.
                let position = (c.kind == "f").then(|| {
                    let referenced = c.foreign_key.as_ref()?.get(n)?;
                    let index = self.objects.indexes.iter().find(|i| i.oid == c.index)?;
                    let at = (index.key.split_whitespace())
                        .position(|k| k.parse::<i16>().ok() == Some(*referenced))?;
                    text(at + 1)
                });
                let mut row: Vec<Option<String>> = self.named(&c.name).into();
                row.extend([
                    text(self.database),
                    text("public"),
                    Some(table.name.clone()),
                    Some(column.clone()),
                    text(n + 1),
                    position.flatten(),
                ]);
                rows.push(row);
            }
        }
        rows
    }

    fn referential_constraints(&self) -> Vec<Vec<Option<String>>> {
        let mut rows = Vec::new();
        for c in self.objects.constraints.iter().filter(|c| c.kind == "f") {
            let Some(table) = self.table(c.table) else {
                continue;
            };
            if !self.sight.sees_constraints(table) {
                continue;
            }
            let unique = self.objects.constraints.iter().find(|u| {
                matches!(u.kind.as_str(), "p" | "u") && u.table == c.foreign && u.index == c.index
            });
            let mut row: Vec<Option<String>> = self.named(&c.name).into();
            match unique {
                Some(u) => row.extend(self.named(&u.name)),
                None => row.extend([None, None, None]),
            }
            row.extend([
                match c.matching.as_str() {
                    "f" => text("FULL"),
                    "p" => text("PARTIAL"),
                    "s" => text("NONE"),
                    _ => None,
                },
                rule(&c.update),
                rule(&c.delete),
            ]);
            rows.push(row);
        }
        rows
    }

    fn constraint_column_usage(&self) -> Vec<Vec<Option<String>>> {
        // A CHECK's columns and a key's, a foreign key's those it references; distinct.
        let mut used: BTreeSet<(String, String, String)> = BTreeSet::new();
        for c in &self.objects.constraints {
            let (table, key) = match c.kind.as_str() {
                "c" | "p" | "u" => (c.table, &c.key),
                "f" => (c.foreign, &c.foreign_key),
                _ => continue,
            };
            let (Some(table), Some(key)) = (self.table(table), key) else {
                continue;
            };
            if !self.sight.usage(self.sight.owner(table)) {
                continue;
            }
            for &place in key {
                if let Some((column, _)) = Self::column(table, place) {
                    used.insert((table.name.clone(), column.clone(), c.name.clone()));
                }
            }
        }
        (used.into_iter())
            .map(|(table, column, constraint)| {
                let mut row = vec![
                    text(self.database),
                    text("public"),
                    Some(table),
                    Some(column),
                ];
                row.extend(self.named(&constraint));
                row
            })
            .collect()
    }

    fn check_constraints(&self) -> Vec<Vec<Option<String>>> {
        let mut rows: BTreeSet<Vec<Option<String>>> = BTreeSet::new();
        for table in &self.tables {
            if !self.sight.usage(self.sight.owner(table)) {
                continue;
            }
            for c in self.objects.constraints.iter() {
                if c.table != table.oid || c.kind != "c" {
                    continue;
                }
                let mut row: Vec<Option<String>> = self.named(&c.name).into();
                row.push(check_clause(&c.def));
                rows.insert(row);
            }
            for a in self.not_nulls(table) {
                let mut row: Vec<Option<String>> =
                    self.named(&Self::not_null_name(table, a)).into();
                row.push(text(format!("{} IS NOT NULL", a.name)));
                rows.insert(row);
            }
        }
        // A domain's, by the owner's members; its NOT NULL as `VALUE IS NOT NULL`.
        for c in self.objects.constraints.iter().filter(|c| c.domain != 0) {
            let owner = self
                .sight
                .auth
                .object(Class::Type, i64::from(c.domain))
                .owner;
            if !self.sight.usage(owner) {
                continue;
            }
            let mut row: Vec<Option<String>> = self.named(&c.name).into();
            row.push(match c.kind.as_str() {
                "n" => text("VALUE IS NOT NULL"),
                _ => check_clause(&c.def),
            });
            rows.insert(row);
        }
        rows.into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The catalog columns are the database's a client connects to, whichever STRATA_DATABASE
    /// names: the export's are the meta's `postgres`.
    #[test]
    fn a_system_column_is_of_the_current_database() {
        let row = (crate::sysrel::SYSTEM_COLUMNS.iter())
            .find(|r| r[1] == Some("pg_class") && r[2] == Some("relname"))
            .unwrap();
        let out = system_column_row("shop", row);
        let columns = View::Columns.columns();
        let at = |name| out[columns.iter().position(|c| *c == name).unwrap()].as_deref();
        assert_eq!(out.len(), columns.len());
        assert_eq!(at("table_catalog"), Some("shop"));
        assert_eq!(at("collation_catalog"), Some("shop"));
        assert_eq!(at("udt_catalog"), Some("shop"));
        assert_eq!(at("domain_catalog"), None);
        assert_eq!(at("character_set_catalog"), None);
        assert_eq!(at("table_name"), Some("pg_class"));
        assert_eq!(at("collation_name"), Some("C"));
        assert_eq!(at("udt_name"), Some("name"));
        assert_eq!(at("is_updatable"), Some("YES"));
        let domain = (crate::sysrel::SYSTEM_COLUMNS.iter())
            .find(|r| r[1] == Some("tables") && r[2] == Some("table_name"))
            .unwrap();
        let out = system_column_row("shop", domain);
        assert_eq!(
            out[columns.iter().position(|c| *c == "domain_catalog").unwrap()].as_deref(),
            Some("shop")
        );
    }

    #[test]
    fn a_check_clause_is_the_expression_pg_get_constraintdef_wraps() {
        let clause = |def| check_clause(def).unwrap();
        assert_eq!(clause("CHECK ((n > (0)::numeric))"), "(n > (0)::numeric)");
        assert_eq!(clause("CHECK ((a > 0)) NOT VALID"), "(a > 0)");
        assert_eq!(clause("CHECK ((a > 0)) NO INHERIT NOT VALID"), "(a > 0)");
        assert_eq!(check_clause("PRIMARY KEY (id)"), None);
    }

    #[test]
    fn type_facts_are_postgres_helpers() {
        // varchar(10): typmod 14; numeric(8,2): ((8 << 16) | 2) + 4.
        assert_eq!(char_max_length(1043, 14), Some(10));
        assert_eq!(char_octet_length(1043, 14), Some(40));
        assert_eq!(char_octet_length(25, -1), Some(1 << 30));
        assert_eq!(numeric_precision(1700, ((8 << 16) | 2) + 4), Some(8));
        assert_eq!(numeric_scale(1700, ((8 << 16) | 2) + 4), Some(2));
        assert_eq!(numeric_scale(1700, -1), None);
        assert_eq!(datetime_precision(1184, -1), Some(6));
        assert_eq!(datetime_precision(1184, 3), Some(3));
    }
}
