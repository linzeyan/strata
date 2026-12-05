//! Postgres 17's relations of pg_catalog as its own catalog has them (the crate's export of
//! pg_class and pg_attribute): their kinds, and the columns of those strata has no table of.
//!
//! A client that reads a catalog view strata lacks (pg_stat_activity, pg_locks, pg_indexes)
//! fails on a relation that does not exist; with the view there, of Postgres's columns, it reads
//! what strata has to say of it, no rows where strata keeps nothing of the kind. Each such view is
//! empty until strata fills it: by Postgres's query of the catalogs strata has (pg_indexes,
//! pg_shadow), or of strata's own lists (pg_stat_activity, pg_cursors).

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Int32Array, IntervalMonthDayNanoArray, RecordBatch,
    RecordBatchOptions, StringArray, TimestampMicrosecondArray, new_null_array,
};
use datafusion::arrow::compute::{CastOptions, cast, cast_with_options};
use datafusion::arrow::datatypes::{
    DataType, Field, Int64Type, IntervalMonthDayNano, Schema, SchemaRef,
};
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::TableType;
use datafusion::datasource::memory::MemTable;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::SessionState;
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_pg_catalog::pg_catalog::ArrowTable;
use datafusion_pg_catalog::pg_catalog::oid_field::{REG_TYPE_KEY, oid_field};

use crate::relations::Relations;
use crate::sessions::Process;
use crate::types::PgType;

/// pg_catalog's namespace.
const PG_CATALOG: i64 = 11;

struct Export {
    /// Each table's and view's kind, by name.
    kinds: HashMap<String, TableType>,
    /// Each table's and view's columns, by name: name and type oid, by attnum.
    columns: HashMap<String, Vec<(String, i64)>>,
    /// information_schema's, likewise: kind and columns, by name.
    information: HashMap<String, (TableType, Vec<(String, i64)>)>,
    /// The domains' base types (information_schema's sql_identifier, cardinal_number, ...).
    domains: HashMap<i64, i64>,
    /// The tables' and views' of both by oid: relacl as initdb leaves it (None: the owner's
    /// only), and the oid by name (no name is in both).
    acls: HashMap<i64, Option<String>>,
    oids: HashMap<String, i64>,
    /// attacl by relation and attnum, of the columns that have one (pg_subscription's).
    column_acls: HashMap<(i64, i64), String>,
}

static EXPORT: LazyLock<Result<Export, String>> =
    LazyLock::new(|| load().map_err(|e| format!("Postgres's pg_catalog relations: {e}")));

fn export() -> DfResult<&'static Export> {
    EXPORT
        .as_ref()
        .map_err(|e| DataFusionError::Internal(e.clone()))
}

fn exported(bytes: &[u8]) -> DfResult<Vec<RecordBatch>> {
    Ok(ArrowTable::from_ipc_data(bytes.to_vec())?.data().to_vec())
}

fn column<'a>(
    batch: &'a RecordBatch,
    name: &str,
) -> DfResult<&'a datafusion::arrow::array::ArrayRef> {
    batch
        .column_by_name(name)
        .ok_or_else(|| DataFusionError::Internal(format!("no column {name}")))
}

fn ints(batch: &RecordBatch, name: &str) -> DfResult<Vec<Option<i64>>> {
    let values = cast(column(batch, name)?, &DataType::Int64)?;
    Ok(values.as_primitive::<Int64Type>().iter().collect())
}

fn texts(batch: &RecordBatch, name: &str) -> DfResult<Vec<Option<String>>> {
    let values = cast(column(batch, name)?, &DataType::Utf8)?;
    Ok((values.as_string::<i32>().iter())
        .map(|v| v.map(str::to_owned))
        .collect())
}

fn load() -> DfResult<Export> {
    let information_schema = crate::describe::builtins()?.information_schema();
    let mut kinds = HashMap::new();
    let mut names = HashMap::new();
    let mut information_kinds = HashMap::new();
    let mut information_names = HashMap::new();
    let classes = exported(include_bytes!(
        "../vendor/datafusion-pg-catalog/pg_catalog_arrow_exports/pg_class.feather"
    ))?;
    let mut acls = HashMap::new();
    let mut oids = HashMap::new();
    for batch in &classes {
        let (oid, namespace) = (ints(batch, "oid")?, ints(batch, "relnamespace")?);
        let (name, kind) = (texts(batch, "relname")?, texts(batch, "relkind")?);
        let acl = texts(batch, "relacl")?;
        for row in 0..batch.num_rows() {
            let kind = match kind[row].as_deref() {
                Some("r") => TableType::Base,
                Some("v") => TableType::View,
                _ => continue,
            };
            if let (Some(oid), Some(n), Some(name)) = (oid[row], namespace[row], name[row].clone())
                && (n == PG_CATALOG || n == information_schema)
            {
                acls.insert(oid, acl[row].clone());
                oids.insert(name, oid);
            }
            match (oid[row], namespace[row], name[row].clone()) {
                (Some(oid), Some(PG_CATALOG), Some(name)) => {
                    kinds.insert(name.clone(), kind);
                    names.insert(oid, name);
                }
                (Some(oid), Some(n), Some(name)) if n == information_schema => {
                    information_kinds.insert(name.clone(), kind);
                    information_names.insert(oid, name);
                }
                _ => {}
            }
        }
    }
    let mut columns: HashMap<String, Vec<(i64, String, i64)>> = HashMap::new();
    let mut information_columns: HashMap<String, Vec<(i64, String, i64)>> = HashMap::new();
    let mut column_acls = HashMap::new();
    let attributes = exported(include_bytes!(
        "../vendor/datafusion-pg-catalog/pg_catalog_arrow_exports/pg_attribute.feather"
    ))?;
    for batch in &attributes {
        let (relid, num, ty) = (
            ints(batch, "attrelid")?,
            ints(batch, "attnum")?,
            ints(batch, "atttypid")?,
        );
        let attname = texts(batch, "attname")?;
        let attacl = texts(batch, "attacl")?;
        for row in 0..batch.num_rows() {
            if let (Some(relid), Some(num), Some(acl)) = (relid[row], num[row], attacl[row].clone())
            {
                column_acls.insert((relid, num), acl);
            }
            let (Some(relid), Some(num @ 1..), Some(ty), Some(attname)) =
                (relid[row], num[row], ty[row], attname[row].clone())
            else {
                continue;
            };
            if let Some(name) = names.get(&relid) {
                columns
                    .entry(name.clone())
                    .or_default()
                    .push((num, attname, ty));
            } else if let Some(name) = information_names.get(&relid) {
                (information_columns.entry(name.clone()).or_default()).push((num, attname, ty));
            }
        }
    }
    fn ordered(
        columns: HashMap<String, Vec<(i64, String, i64)>>,
    ) -> HashMap<String, Vec<(String, i64)>> {
        (columns.into_iter())
            .map(|(name, mut c)| {
                c.sort();
                (name, c.into_iter().map(|(_, n, t)| (n, t)).collect())
            })
            .collect()
    }
    let information = (ordered(information_columns).into_iter())
        .filter_map(|(name, c)| Some((name.clone(), (*information_kinds.get(&name)?, c))))
        .collect();
    let mut domains = HashMap::new();
    let types = exported(include_bytes!(
        "../vendor/datafusion-pg-catalog/pg_catalog_arrow_exports/pg_type.feather"
    ))?;
    for batch in &types {
        let (oid, base, kind) = (
            ints(batch, "oid")?,
            ints(batch, "typbasetype")?,
            texts(batch, "typtype")?,
        );
        for row in 0..batch.num_rows() {
            if let (Some(oid), Some(base), Some("d")) = (oid[row], base[row], kind[row].as_deref())
            {
                domains.insert(oid, base);
            }
        }
    }
    Ok(Export {
        kinds,
        columns: ordered(columns),
        information,
        domains,
        acls,
        oids,
        column_acls,
    })
}

/// The kind Postgres's relation `name` of pg_catalog is: a table or a view.
pub fn kind(name: &str) -> Option<TableType> {
    export()
        .ok()?
        .kinds
        .get(&name.to_ascii_lowercase())
        .copied()
}

/// Postgres's tables and views of pg_catalog that `present` has none of, sorted.
pub fn missing(present: &[String]) -> DfResult<Vec<String>> {
    let mut names: Vec<String> = (export()?.kinds.keys())
        .filter(|name| !present.iter().any(|p| p.eq_ignore_ascii_case(name)))
        .cloned()
        .collect();
    names.sort();
    Ok(names)
}

/// The field of a column of Postgres's type `oid`, as strata's catalog columns of it are: an
/// oid's or an alias type's Int32 marked so, `"char"`, name; a type strata has no values of
/// (xid, pg_lsn, inet, aclitem[], anyarray) as text.
fn field(name: &str, oid: i64) -> Field {
    let reg = |kind: &str| {
        let field = oid_field(name, kind, true);
        let mut metadata = field.metadata().clone();
        metadata.insert(REG_TYPE_KEY.to_owned(), kind.to_owned());
        field.with_metadata(metadata)
    };
    match oid {
        26 => return oid_field(name, "oid", true),
        24 => return reg("regproc"),
        2205 => return reg("regclass"),
        2206 => return reg("regtype"),
        4089 => return reg("regnamespace"),
        // An alias type's array: the type planner's List(Int32), the marks on the item.
        2211 => {
            let item = reg("regtype").with_name("item");
            return Field::new(name, DataType::List(Arc::new(item)), true);
        }
        _ => {}
    }
    let ty = (crate::describe::builtins().ok())
        .and_then(|b| b.typname(oid))
        .and_then(PgType::from_typname);
    match ty {
        Some(PgType::Oid) => oid_field(name, "oid", true),
        Some(ty) => ty.field(name, true),
        None => Field::new(name, DataType::Utf8, true),
    }
}

/// The schema of Postgres's relation `name` of pg_catalog.
fn schema(name: &str) -> DfResult<SchemaRef> {
    let columns = (export()?.columns.get(name))
        .ok_or_else(|| DataFusionError::Internal(format!("pg_catalog.{name} has no columns")))?;
    Ok(Arc::new(Schema::new(
        (columns.iter())
            .map(|(n, t)| field(n, *t))
            .collect::<Vec<_>>(),
    )))
}

/// The items of an aclitem[]'s text (`{a=r/b,=r/b}`).
fn items(acl: &str) -> Vec<String> {
    let inner = acl.trim_start_matches('{').trim_end_matches('}');
    (inner.split(',').filter(|i| !i.is_empty()))
        .map(str::to_owned)
        .collect()
}

/// relacl of the system relation `oid` (pg_catalog's, information_schema's) as initdb leaves it:
/// its items, None for the owner's only; None outer for no system relation.
pub fn relation_acl(oid: i64) -> Option<Option<Vec<String>>> {
    let acl = export().ok()?.acls.get(&oid)?;
    Some(acl.as_deref().map(items))
}

/// The kind of the system relation `oid`, of either schema.
pub fn system_kind(oid: i64) -> Option<TableType> {
    let export = export().ok()?;
    let (name, _) = export.oids.iter().find(|(_, o)| **o == oid)?;
    (export.kinds.get(name).copied()).or_else(|| export.information.get(name).map(|(k, _)| *k))
}

/// The oid of the system relation `name`.
pub fn relation_oid(name: &str) -> Option<i64> {
    export().ok()?.oids.get(name).copied()
}

/// attacl of the system relation `oid`'s column `attnum`, if it has one.
pub fn column_acl(oid: i64, attnum: i64) -> Option<Vec<String>> {
    Some(items(export().ok()?.column_acls.get(&(oid, attnum))?))
}

/// A system relation (pg_catalog's, information_schema's) as information_schema lists it.
pub struct SystemRelation {
    pub schema: &'static str,
    pub name: String,
    pub oid: i64,
    pub kind: TableType,
    pub columns: Vec<String>,
}

/// The system relations of both schemas, by schema and name.
pub fn system_relations() -> DfResult<Vec<SystemRelation>> {
    let export = export()?;
    let catalog = (export.kinds.iter())
        .map(|(name, kind)| ("pg_catalog", name, *kind, export.columns.get(name)));
    let information = (export.information.iter())
        .map(|(name, (kind, columns))| ("information_schema", name, *kind, Some(columns)));
    let mut out: Vec<SystemRelation> = (catalog.chain(information))
        .filter_map(|(schema, name, kind, columns)| {
            Some(SystemRelation {
                schema,
                name: name.clone(),
                oid: *export.oids.get(name)?,
                kind,
                columns: (columns.into_iter().flatten())
                    .map(|(n, _)| n.clone())
                    .collect(),
            })
        })
        .collect();
    out.sort_by(|a, b| (a.schema, &a.name).cmp(&(b.schema, &b.name)));
    Ok(out)
}

/// A system view as Postgres 17 has it (system_views.tsv): which of UPDATE, INSERT and DELETE
/// it takes (pg_relation_is_updatable's bits), and pg_get_viewdef's text, plain and pretty.
pub struct SystemView {
    pub events: u8,
    pub definition: String,
    pub pretty: String,
}

/// COPY's text format's field. The definitions have newlines and backslashes (regular
/// expressions) to escape, no tabs or carriage returns.
fn unescaped(field: &str) -> String {
    let mut out = String::with_capacity(field.len());
    let mut chars = field.chars();
    while let Some(c) = chars.next() {
        out.push(match c {
            '\\' => match chars.next() {
                Some('n') => '\n',
                Some(other) => other,
                None => break,
            },
            c => c,
        });
    }
    out
}

static SYSTEM_VIEWS: LazyLock<HashMap<&'static str, SystemView>> = LazyLock::new(|| {
    (include_str!("system_views.tsv").lines())
        .filter(|line| !line.starts_with('#') && !line.is_empty())
        .filter_map(|line| {
            let [_, name, events, definition, pretty] =
                (line.splitn(5, '\t')).collect::<Vec<_>>().try_into().ok()?;
            let view = SystemView {
                events: events.parse().ok()?,
                definition: unescaped(definition),
                pretty: unescaped(pretty),
            };
            Some((name, view))
        })
        .collect()
});

/// information_schema.columns' rows of the system relations as Postgres 17's superuser reads
/// them (system_columns.tsv), by schema, relation and place: each but table_catalog, NULL as
/// None. Its other catalog columns are the meta's database's name, which a caller replaces.
pub static SYSTEM_COLUMNS: LazyLock<Vec<Vec<Option<&'static str>>>> = LazyLock::new(|| {
    (include_str!("system_columns.tsv").lines())
        .filter(|line| !line.starts_with('#') && !line.is_empty())
        .map(|line| {
            line.split('\t')
                .map(|f| (f != "\\N").then_some(f))
                .collect()
        })
        .collect()
});

/// A constraint of a system relation or domain as Postgres 17 has it (system_constraints.tsv);
/// strata's pg_constraint lists none of them. None is deferrable.
pub struct SystemConstraint {
    pub schema: &'static str,
    /// The relation's name; None for a domain's.
    pub relation: Option<&'static str>,
    pub name: &'static str,
    /// contype: p, u, or a domain's c.
    pub kind: &'static str,
    /// NOT indnullsnotdistinct of a UNIQUE's index.
    pub nulls_distinct: Option<bool>,
    /// conkey's attnums.
    pub key: Vec<i16>,
    /// A domain's CHECK expression, as pg_get_expr gives it.
    pub clause: Option<&'static str>,
}

pub static SYSTEM_CONSTRAINTS: LazyLock<Vec<SystemConstraint>> = LazyLock::new(|| {
    let field = |f: &'static str| (f != "\\N").then_some(f);
    (include_str!("system_constraints.tsv").lines())
        .filter(|line| !line.starts_with('#') && !line.is_empty())
        .filter_map(|line| {
            let [schema, relation, name, kind, nulls, key, clause] =
                (line.split('\t')).collect::<Vec<_>>().try_into().ok()?;
            Some(SystemConstraint {
                schema,
                relation: field(relation),
                name,
                kind,
                nulls_distinct: field(nulls).map(|n| n == "t"),
                key: (field(key).into_iter())
                    .flat_map(|k| k.trim_matches(['{', '}']).split(','))
                    .filter_map(|n| n.parse().ok())
                    .collect(),
                clause: field(clause),
            })
        })
        .collect()
});

/// The system view `name` of either schema (no name is in both).
pub fn system_view(name: &str) -> Option<&'static SystemView> {
    SYSTEM_VIEWS.get(name)
}

/// The system view of oid `oid`.
pub fn system_view_of(oid: i64) -> Option<&'static SystemView> {
    let (name, _) = export().ok()?.oids.iter().find(|(_, o)| **o == oid)?;
    system_view(name)
}

/// The names of Postgres's relations of information_schema, sorted.
pub fn information_schema_names() -> DfResult<Vec<String>> {
    let mut names: Vec<String> = export()?.information.keys().cloned().collect();
    names.sort();
    Ok(names)
}

/// The rows initdb gives information_schema's tables sql_features, sql_implementation_info,
/// sql_parts and sql_sizing (information_rows.tsv), by relation: each row's fields, NULL as None.
static INFORMATION_ROWS: LazyLock<HashMap<&'static str, Vec<Vec<Option<&'static str>>>>> =
    LazyLock::new(|| {
        let mut rows: HashMap<_, Vec<_>> = HashMap::new();
        let lines = (include_str!("information_rows.tsv").lines())
            .filter(|line| !line.starts_with('#') && !line.is_empty());
        for line in lines {
            let mut fields = line.split('\t');
            let Some(name) = fields.next() else {
                continue;
            };
            let row = fields.map(|f| (f != "\\N").then_some(f)).collect();
            rows.entry(name).or_default().push(row);
        }
        rows
    });

/// Postgres's relation `name` of information_schema, of its kind and columns: one strata does
/// not compute, of the rows initdb gives it (sql_features …), else none (routines, triggers). A
/// column of one of its domains is of the type strata's computed views give those:
/// cardinal_number an integer, time_stamp a timestamptz, sql_identifier, character_data and
/// yes_or_no text.
pub fn information_schema_table(name: &str) -> DfResult<Option<Arc<dyn TableProvider>>> {
    let export = export()?;
    let Some((kind, columns)) = export.information.get(name) else {
        return Ok(None);
    };
    let out = Arc::new(Schema::new(
        (columns.iter())
            .map(|(n, t)| match export.domains.get(t) {
                Some(base @ (23 | 1184)) => field(n, *base),
                // The others' names are no type strata has: text.
                _ => field(n, *t),
            })
            .collect::<Vec<_>>(),
    ));
    let mut batches = Vec::new();
    if let Some(rows) = INFORMATION_ROWS.get(name) {
        let columns = (out.fields().iter().enumerate())
            .map(|(i, f)| {
                let text: StringArray = rows.iter().map(|r| r.get(i).copied().flatten()).collect();
                // Strict: a field that is no integer fails the scan instead of reading NULL.
                let strict = CastOptions {
                    safe: false,
                    ..Default::default()
                };
                cast_with_options(&text, f.data_type(), &strict)
            })
            .collect::<Result<Vec<_>, _>>()?;
        batches.push(RecordBatch::try_new(out.clone(), columns)?);
    }
    let inner = Arc::new(MemTable::try_new(out.clone(), vec![batches])?);
    Ok(Some(Arc::new(Shaped {
        inner,
        kind: *kind,
        out,
        sources: None,
    })))
}

/// Postgres's relation `name` of pg_catalog, of its columns and no rows.
pub fn empty(name: &str) -> DfResult<Arc<dyn TableProvider>> {
    let schema = schema(name)?;
    let table = MemTable::try_new(schema, vec![vec![]])?;
    shaped(name, Arc::new(table))
}

/// Columns the crate names otherwise than Postgres, by relation: Postgres's name, the crate's.
/// (The crate's pg_settings has `bool_val` for boot_val, of no value: NULL either way.)
const RENAMED: [(&str, &str, &str); 1] = [("pg_tables", "hasindexes", "hasindex")];

/// `inner`, the crate's or strata's relation `name` of pg_catalog, as Postgres's: of its kind
/// (pg_class.relkind: pg_attribute is a table, pg_roles a view), and of its columns in its order
/// (`SELECT *`, pg_attribute), each the inner one of its name, else NULL. One Postgres has not
/// (pg_namespace's options) is left out.
pub fn shaped(name: &str, inner: Arc<dyn TableProvider>) -> DfResult<Arc<dyn TableProvider>> {
    let name = name.to_ascii_lowercase();
    let (Some(kind), Some(columns)) = (kind(&name), export()?.columns.get(&name)) else {
        return Ok(inner);
    };
    let schema = inner.schema();
    let sources: Vec<Option<usize>> = (columns.iter())
        .map(|(column, _)| {
            let own = (RENAMED.iter())
                .find(|(r, pg, _)| *r == name && pg == column)
                .map_or(column.as_str(), |(_, _, crate_name)| crate_name);
            schema.index_of(own).ok()
        })
        .collect();
    let out = Arc::new(Schema::new_with_metadata(
        (columns.iter().zip(&sources))
            .map(|((column, ty), source)| {
                let pg = field(column, *ty);
                let Some(i) = source else {
                    return pg;
                };
                // Of the same values, a column the crate leaves unmarked is marked as
                // Postgres's type: an oid, a name, a regproc (wire_type, pg_attribute).
                let own = schema.field(*i);
                // Or of a narrower type of the same kind (attndims a smallint, reltuples a
                // real, a timestamp with a time zone), cast to it.
                let narrower = matches!(
                    (own.data_type(), pg.data_type()),
                    (DataType::Int32 | DataType::Int64, DataType::Int16)
                        | (DataType::Float64, DataType::Float32)
                        | (
                            DataType::Timestamp(_, None),
                            DataType::Timestamp(_, Some(_))
                        )
                );
                match own.metadata().is_empty()
                    && ((!pg.metadata().is_empty() && pg.data_type() == own.data_type())
                        || narrower)
                {
                    true => pg.with_nullable(own.is_nullable()),
                    false => own.clone().with_name(column),
                }
            })
            .collect::<Vec<_>>(),
        schema.metadata().clone(),
    ));
    let same = out.fields() == schema.fields();
    if same && kind == inner.table_type() {
        return Ok(inner);
    }
    Ok(Arc::new(Shaped {
        inner,
        kind,
        out,
        sources: (!same).then_some(sources),
    }))
}

#[derive(Debug)]
struct Shaped {
    inner: Arc<dyn TableProvider>,
    kind: TableType,
    out: SchemaRef,
    /// Where each column is in the inner relation's, if they differ.
    sources: Option<Vec<Option<usize>>>,
}

#[async_trait::async_trait]
impl TableProvider for Shaped {
    fn schema(&self) -> SchemaRef {
        self.out.clone()
    }

    fn table_type(&self) -> TableType {
        self.kind
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let Some(sources) = &self.sources else {
            return self.inner.scan(state, projection, filters, limit).await;
        };
        let exec = self.inner.scan(state, None, &[], None).await?;
        let batches = datafusion::physical_plan::collect(exec, state.task_ctx()).await?;
        memory(rebuilt(batches, sources, &self.out)?, &self.out, projection)
    }
}

/// `batches` of the columns `sources` names of each, each as `out`'s, cast to it or NULL.
fn rebuilt(
    batches: Vec<RecordBatch>,
    sources: &[Option<usize>],
    out: &SchemaRef,
) -> DfResult<Vec<RecordBatch>> {
    (batches.into_iter())
        .map(|b| {
            let columns = (sources.iter().zip(out.fields()))
                .map(|(source, f)| match source {
                    Some(i) if b.column(*i).data_type() == f.data_type() => {
                        Ok(Arc::clone(b.column(*i)))
                    }
                    Some(i) => cast(b.column(*i), f.data_type()),
                    None => Ok(new_null_array(f.data_type(), b.num_rows())),
                })
                .collect::<Result<Vec<_>, _>>()?;
            let rows = RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
            Ok(RecordBatch::try_new_with_options(
                out.clone(),
                columns,
                &rows,
            )?)
        })
        .collect()
}

fn memory(
    batches: Vec<RecordBatch>,
    out: &SchemaRef,
    projection: Option<&Vec<usize>>,
) -> DfResult<Arc<dyn ExecutionPlan>> {
    Ok(MemorySourceConfig::try_new_exec(
        &[batches],
        out.clone(),
        projection.cloned(),
    )?)
}

/// Postgres's views of pg_catalog that strata defines as Postgres does, by a query of the
/// catalogs it has (Postgres's system_views.sql, its tablespaces' join left out: none is an
/// index's).
const DEFINED: [(&str, &str); 6] = [
    (
        "pg_views",
        "SELECT n.nspname, c.relname, pg_catalog.pg_get_userbyid(c.relowner), \
         pg_catalog.pg_get_viewdef(c.oid) \
         FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.relkind = 'v'",
    ),
    (
        "pg_indexes",
        "SELECT n.nspname, c.relname, i.relname, NULL, pg_catalog.pg_get_indexdef(i.oid) \
         FROM pg_catalog.pg_index x \
         JOIN pg_catalog.pg_class c ON c.oid = x.indrelid \
         JOIN pg_catalog.pg_class i ON i.oid = x.indexrelid \
         LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.relkind IN ('r', 'm', 'p') AND i.relkind IN ('i', 'I')",
    ),
    (
        "pg_shadow",
        "SELECT a.rolname, a.oid, a.rolcreatedb, a.rolsuper, a.rolreplication, a.rolbypassrls, \
         a.rolpassword, a.rolvaliduntil, s.setconfig \
         FROM pg_catalog.pg_authid a \
         LEFT JOIN pg_catalog.pg_db_role_setting s ON a.oid = s.setrole AND s.setdatabase = 0 \
         WHERE a.rolcanlogin",
    ),
    // The extensions installed are those there are: strata has no CREATE EXTENSION.
    (
        "pg_available_extensions",
        "SELECT e.extname, e.extversion AS a, e.extversion AS b, d.description \
         FROM pg_catalog.pg_extension e LEFT JOIN pg_catalog.pg_description d \
         ON d.objoid = e.oid AND d.classoid = 3079",
    ),
    // superuser and trusted: plpgsql's control file's.
    (
        "pg_available_extension_versions",
        "SELECT e.extname, e.extversion, true AS a, true AS b, true AS c, e.extrelocatable, n.nspname, NULL, \
         d.description \
         FROM pg_catalog.pg_extension e \
         LEFT JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace \
         LEFT JOIN pg_catalog.pg_description d ON d.objoid = e.oid AND d.classoid = 3079",
    ),
    // Postgres's ARRAY(subquery) is `{}` of a role of no members, where array_agg is NULL.
    (
        "pg_group",
        "SELECT a.rolname, a.oid, \
         coalesce((SELECT array_agg(m.member) FROM pg_catalog.pg_auth_members m \
         WHERE m.roleid = a.oid), make_array()) \
         FROM pg_catalog.pg_authid a WHERE NOT a.rolcanlogin",
    ),
];

/// Postgres's relation `name` of pg_catalog that neither the crate nor strata has a table of:
/// one strata defines by a query (DEFINED), or lists of its own (the sessions, the connection's
/// cursors, the session's parameters, the zones), else of no rows. pg_settings, which the crate
/// has of one row, is strata's too.
pub fn table(name: &str, relations: &Arc<Relations>) -> DfResult<Arc<dyn TableProvider>> {
    let out = schema(name)?;
    if let Some((_, sql)) = DEFINED.iter().find(|(n, _)| *n == name) {
        return Ok(Arc::new(Defined { out, sql }));
    }
    match name {
        "pg_stat_activity" => Ok(Arc::new(Activity {
            out,
            relations: relations.clone(),
        })),
        "pg_settings" => Ok(Arc::new(Listed {
            out,
            list: |state| {
                let values = (state.config_options().extensions)
                    .get::<crate::settings::SessionValues>()
                    .ok_or_else(|| DataFusionError::Internal("no session settings".to_owned()))?;
                Ok(crate::settings::catalog_table(values))
            },
        })),
        "pg_timezone_names" => Ok(Arc::new(Listed {
            out,
            list: |_| Ok(zone_names(chrono::Utc::now())),
        })),
        "pg_timezone_abbrevs" => Ok(Arc::new(Listed {
            out,
            list: |_| {
                let rows = crate::datetime::abbreviation_rows(chrono::Utc::now());
                let columns = vec![
                    (
                        "abbrev",
                        Arc::new(rows.iter().map(|r| Some(&r.0)).collect::<StringArray>())
                            as ArrayRef,
                    ),
                    ("utc_offset", offsets(rows.iter().map(|r| r.1))),
                    (
                        "is_dst",
                        Arc::new(rows.iter().map(|r| Some(r.2)).collect::<BooleanArray>()),
                    ),
                ];
                Ok((rows.len(), columns))
            },
        })),
        "pg_cursors" => {
            let batch = crate::cursor::catalog_table()?;
            let table = MemTable::try_new(batch.schema(), vec![vec![batch]])?;
            shaped(name, Arc::new(table))
        }
        _ => empty(name),
    }
}

/// A listing's number of rows and its columns by name.
pub type Listing = (usize, Vec<(&'static str, ArrayRef)>);

/// Offsets in seconds east as intervals.
fn offsets(east: impl Iterator<Item = i32>) -> ArrayRef {
    Arc::new(IntervalMonthDayNanoArray::from_iter_values(east.map(|e| {
        IntervalMonthDayNano::new(0, 0, i64::from(e) * 1_000_000_000)
    })))
}

/// pg_timezone_names at `now`: the zones a session's TimeZone may be (timezone::canonical), each
/// with its abbreviation, offset and daylight saving then. Postgres's lists the files of its zone
/// directory besides: posix/ and right/ copies, Factory, localtime and posixrules, which strata's
/// TimeZone does not take.
fn zone_names(now: chrono::DateTime<chrono::Utc>) -> Listing {
    use chrono::{Offset, TimeZone};
    use chrono_tz::{OffsetComponents, OffsetName};
    let rows: Vec<(&str, String, i32, bool)> = (chrono_tz::TZ_VARIANTS.iter())
        .map(|zone| {
            let offset = zone.offset_from_utc_datetime(&now.naive_utc());
            let east = offset.fix().local_minus_utc();
            let abbrev = (offset.abbreviation())
                .map_or_else(|| crate::tochar::offset_text(east), str::to_owned);
            (zone.name(), abbrev, east, !offset.dst_offset().is_zero())
        })
        .collect();
    let columns = vec![
        (
            "name",
            Arc::new(rows.iter().map(|r| Some(r.0)).collect::<StringArray>()) as ArrayRef,
        ),
        (
            "abbrev",
            Arc::new(rows.iter().map(|r| Some(&r.1)).collect::<StringArray>()),
        ),
        ("utc_offset", offsets(rows.iter().map(|r| r.2))),
        (
            "is_dst",
            Arc::new(rows.iter().map(|r| Some(r.3)).collect::<BooleanArray>()),
        ),
    ];
    (rows.len(), columns)
}

/// The rows of `out` of `rows` and their columns by name, each cast to Postgres's type; one not
/// given is NULL.
fn named(out: &SchemaRef, rows: usize, columns: &[(&str, ArrayRef)]) -> DfResult<RecordBatch> {
    let named = (out.fields().iter())
        .map(|f| match columns.iter().find(|(n, _)| n == f.name()) {
            Some((_, c)) => cast(c, f.data_type()),
            None => Ok(new_null_array(f.data_type(), rows)),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(
        out.clone(),
        named,
        &options,
    )?)
}

/// A view of Postgres's of rows strata lists at each scan, of the statement's session.
#[derive(Debug)]
struct Listed {
    out: SchemaRef,
    list: fn(&dyn Session) -> DfResult<Listing>,
}

#[async_trait::async_trait]
impl TableProvider for Listed {
    fn schema(&self) -> SchemaRef {
        self.out.clone()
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
        let (rows, columns) = (self.list)(state)?;
        memory(
            vec![named(&self.out, rows, &columns)?],
            &self.out,
            projection,
        )
    }
}

/// A view of Postgres's defined by its query, its columns by position.
#[derive(Debug)]
struct Defined {
    out: SchemaRef,
    sql: &'static str,
}

#[async_trait::async_trait]
impl TableProvider for Defined {
    fn schema(&self) -> SchemaRef {
        self.out.clone()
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
        // The statement's own session: its role, its block's catalogs (D58).
        let session = (state.as_any().downcast_ref::<SessionState>())
            .ok_or_else(|| DataFusionError::Internal("a view of no session".to_owned()))?;
        let plan = session.create_logical_plan(self.sql).await?;
        let exec = session.create_physical_plan(&plan).await?;
        let batches = datafusion::physical_plan::collect(exec, state.task_ctx()).await?;
        let sources: Vec<Option<usize>> = (0..self.out.fields().len()).map(Some).collect();
        memory(
            rebuilt(batches, &sources, &self.out)?,
            &self.out,
            projection,
        )
    }
}

/// pg_read_all_stats, whose members see every session's activity.
const PG_READ_ALL_STATS: i64 = 3375;

/// pg_stat_activity: the client connections of every aggregator (SHOW PROCESSLIST's), as
/// Postgres's pg_stat_get_activity shows them. Of a session the caller has no privileges of
/// (HAS_PGSTAT_PERMISSIONS) only who it is, its query `<insufficient privilege>`. strata keeps
/// no transaction's start or wait event (NULL).
#[derive(Debug)]
struct Activity {
    out: SchemaRef,
    relations: Arc<Relations>,
}

#[async_trait::async_trait]
impl TableProvider for Activity {
    fn schema(&self) -> SchemaRef {
        self.out.clone()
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
        let sessions = (self.relations.sessions())
            .ok_or_else(|| DataFusionError::Internal("no sessions".to_owned()))?;
        let processes =
            (sessions.processes().await).map_err(|e| DataFusionError::External(e.into()))?;
        let user = (state.config_options().extensions)
            .get::<crate::settings::SessionValues>()
            .and_then(|v| v.0.get(crate::settings::CURRENT_USER).cloned())
            .ok_or_else(|| DataFusionError::Internal("no session settings".to_owned()))?;
        let auth = crate::roles::current();
        let caller = auth.role(&user).map_or(-1, |r| r.oid);
        let all = auth.has_privs_of_role(caller, PG_READ_ALL_STATS);
        let role = |p: &Process| auth.role(&p.user).map(|r| r.oid);
        // The sessions the caller sees all of; of the others, who and where only.
        let shown: Vec<Option<&Process>> = (processes.iter())
            .map(|p| {
                (all || role(p).is_some_and(|r| auth.has_privs_of_role(caller, r))).then_some(p)
            })
            .collect();
        let rows = processes.len();
        fn strings<'a>(rows: usize, f: impl Fn(usize) -> Option<&'a str>) -> ArrayRef {
            Arc::new((0..rows).map(f).collect::<StringArray>())
        }
        let ints = |f: &dyn Fn(usize) -> Option<i32>| -> ArrayRef {
            Arc::new((0..rows).map(f).collect::<Int32Array>())
        };
        let times = |f: &dyn Fn(usize) -> Option<i64>| -> ArrayRef {
            Arc::new(TimestampMicrosecondArray::from_iter((0..rows).map(f)).with_timezone("UTC"))
        };
        // Postgres's has no port of a Unix socket's client, strata's none of a Unix socket.
        let address = |i: usize| shown[i].and_then(|p| p.host.parse::<std::net::SocketAddr>().ok());
        let active = |i: usize| shown[i].filter(|p| p.state == "active");
        let columns = [
            ("datid", ints(&|_| Some(crate::privileges::DATABASE as i32))),
            ("datname", strings(rows, |i| Some(&processes[i].db))),
            ("pid", ints(&|i| i32::try_from(processes[i].id).ok())),
            ("usesysid", ints(&|i| role(&processes[i]).map(|r| r as i32))),
            ("usename", strings(rows, |i| Some(&processes[i].user))),
            (
                "application_name",
                strings(rows, |i| Some(&processes[i].application)),
            ),
            // An inet's key, as the column's type has it.
            (
                "client_addr",
                Arc::new(
                    (0..rows)
                        .map(|i| {
                            let ip = address(i)?.ip().to_string();
                            crate::inet::canonical(&ip, false).ok()
                        })
                        .collect::<StringArray>(),
                ),
            ),
            (
                "client_port",
                ints(&|i| address(i).map(|a| i32::from(a.port()))),
            ),
            ("backend_start", times(&|i| shown[i].map(|p| p.started))),
            ("query_start", times(&|i| active(i).map(|p| p.since))),
            ("state_change", times(&|i| shown[i].map(|p| p.since))),
            (
                "state",
                strings(rows, |i| shown[i].map(|p| p.state.as_str())),
            ),
            // An idle session's last statement strata keeps no more.
            (
                "query",
                strings(rows, |i| match shown[i] {
                    Some(p) => Some(p.info.as_deref().unwrap_or("")),
                    None => Some("<insufficient privilege>"),
                }),
            ),
            (
                "backend_type",
                strings(rows, |i| shown[i].map(|_| "client backend")),
            ),
        ];
        memory(
            vec![named(&self.out, rows, &columns)?],
            &self.out,
            projection,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every line of the export is read: a field lost to a changed format would drop the line,
    /// and its constraint with it, unseen.
    #[test]
    fn the_system_constraints_are_postgres_17s() {
        let count = |kind| {
            (SYSTEM_CONSTRAINTS.iter())
                .filter(|c| c.kind == kind)
                .count()
        };
        assert_eq!((count("p"), count("u"), count("c")), (62, 48, 2));
        let c = (SYSTEM_CONSTRAINTS.iter())
            .find(|c| c.name == "pg_class_relname_nsp_index")
            .unwrap();
        assert_eq!((c.schema, c.relation), ("pg_catalog", Some("pg_class")));
        assert_eq!(
            (c.nulls_distinct, c.key.as_slice()),
            (Some(true), &[2, 3][..])
        );
        let domain = (SYSTEM_CONSTRAINTS.iter())
            .find(|c| c.name == "cardinal_number_domain_check")
            .unwrap();
        assert_eq!(
            (domain.relation, domain.clause),
            (None, Some("(VALUE >= 0)"))
        );
        assert!(domain.key.is_empty() && domain.nulls_distinct.is_none());
    }
}
