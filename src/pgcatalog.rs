//! pg_catalog, for the clients that read their metadata from it: psql's `\d` family, pgjdbc's
//! DatabaseMetaData (design.md D22). The tables and functions come from datafusion-pg-catalog,
//! which builds them from the catalog DataFusion holds, so they list the tables this aggregator
//! knows.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};

use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Float64Array, Int16Array, Int32Array,
    Int64Array, ListArray, ListBuilder, RecordBatch, RecordBatchOptions, StringArray,
    StringBuilder, new_null_array,
};
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, Int16Type, Int32Type, Int64Type, Schema, SchemaRef,
};
use datafusion::catalog::view::ViewTable;
use datafusion::catalog::{CatalogProviderList, SchemaProvider, Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::{TableType, source_as_provider};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
use datafusion::logical_expr::{
    ColumnarValue, Expr, LogicalPlan, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, TypeSignature, Volatility, create_udf,
};
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::Statement;
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::ParserError;
use datafusion::sql::sqlparser::tokenizer::Location;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use datafusion_pg_catalog::pg_catalog::context::EmptyContextProvider;
use datafusion_pg_catalog::pg_catalog::format_type::create_format_type_udf;
use datafusion_pg_catalog::pg_catalog::oid_field::{OID_ALIAS_KEY, REG_TYPE_KEY};
use datafusion_pg_catalog::pg_catalog::{
    PgCatalogSchemaProvider, PgCatalogStaticTables, create_current_database_udf,
};
use datafusion_pg_catalog::setup_pg_catalog;
use datafusion_pg_catalog::sql::PostgresCompatibilityParser;
use pgwire::api::auth::DefaultServerParameterProvider;
use pgwire::api::results::{FieldFormat, FieldInfo};
use tokio_postgres::types::Type;

use crate::relations::Relations;
use crate::types::PgTypePlanner;

/// Adds the pg_catalog schema and its functions (`format_type`, `pg_get_expr`, ...) to the
/// default catalog of `ctx`.
/// The pg_catalog relations strata adds to the crate's: pg_user (roles.rs) and
/// pg_prepared_statements (prepare.rs).
const ADDED: [&str; 2] = ["pg_user", "pg_prepared_statements"];

pub fn install(ctx: &SessionContext) -> Result<()> {
    let name = ctx
        .state()
        .config()
        .options()
        .catalog
        .default_catalog
        .clone();
    setup_pg_catalog(ctx, &name, EmptyContextProvider).map_err(|e| anyhow!(*e))?;
    // pgjdbc's getCatalog() runs `select current_catalog`, Postgres' name without parentheses for
    // current_database(). It names nothing of pg_catalog, so parse() leaves it to DataFusion, which
    // reads a name it has no function for as a column.
    ctx.register_udf(create_current_database_udf(&name).with_aliases(["current_catalog"]));
    let catalog = ctx.catalog(&name).context("the default catalog")?;
    let schema = catalog.schema("pg_catalog").context("pg_catalog")?;
    // What PgCatalog adds is the system's too: else it keeps the crate's number for it, which
    // can be a table's.
    let mut system = schema.table_names();
    system.extend(ADDED.map(str::to_owned));
    // Postgres's other relations of pg_catalog, empty (sysrel.rs).
    let missing = Arc::new(crate::sysrel::missing(&system)?);
    system.extend(missing.iter().cloned());
    let relations = Arc::new(Relations::new(
        ctx.state().catalog_list().clone(),
        name.clone(),
        system,
    )?);
    for udf in crate::relations::functions(&relations) {
        ctx.register_udf(udf);
    }
    for kind in ["regtype", "regproc", "regnamespace", "regrole"] {
        ctx.register_udf(reg_in(kind));
        ctx.register_udf(ScalarUDF::new_from_impl(ToReg::new(kind)));
    }
    // Postgres has no to_regconfig nor to_regdictionary.
    ctx.register_udf(reg_in("regconfig"));
    ctx.register_udf(reg_in("regdictionary"));
    ctx.add_analyzer_rule(Arc::new(crate::relations::RegText::new(&ctx.state())?));
    for udf in crate::privileges::functions(&relations) {
        ctx.register_udf(udf);
    }
    catalog.register_schema(
        "information_schema",
        Arc::new(crate::infoschema::InformationSchema::new(relations.clone())),
    )?;
    catalog.register_schema(
        "pg_catalog",
        Arc::new(PgCatalog {
            schema,
            tables: ctx.state().catalog_list().clone(),
            catalog: name,
            relations,
            static_tables: Arc::new(PgCatalogStaticTables::try_new()?),
            missing,
        }),
    )?;
    ctx.register_udf(ScalarUDF::new_from_impl(SizePretty {
        signature: Signature::any(1, Volatility::Immutable),
    }));
    // No COMMENT ON: no column or shared object has a description (the built-in objects' are
    // describe.rs's obj_description). No triggers either, which psql asks for the definition of
    // from an empty pg_trigger.
    for (name, args) in [
        ("col_description", &[2][..]),
        ("shobj_description", &[2]),
        ("pg_get_triggerdef", &[1, 2]),
    ] {
        ctx.register_udf(ScalarUDF::new_from_impl(NoComment {
            name,
            signature: Signature::one_of(
                args.iter().map(|&n| TypeSignature::Any(n)).collect(),
                Volatility::Stable,
            ),
        }));
    }
    // DataFusion's version() names DataFusion; SQLAlchemy and other clients read the Postgres
    // version from it, as `PostgreSQL <major>.<minor> ...`.
    let version = format!(
        "PostgreSQL {} (strata {})",
        DefaultServerParameterProvider::default().server_version,
        env!("CARGO_PKG_VERSION")
    );
    ctx.register_udf(create_udf(
        "version",
        Vec::new(),
        DataType::Utf8,
        Volatility::Immutable,
        Arc::new(move |_| Ok(ColumnarValue::Scalar(ScalarValue::from(version.as_str())))),
    ));
    // The crate's pg_get_expr gives an empty string; pg_attrdef's adbin is the DEFAULT's text.
    let inner = datafusion::execution::FunctionRegistry::udf(ctx, "pg_get_expr")
        .map_err(|e| anyhow::anyhow!("datafusion-pg-catalog's pg_get_expr: {e}"))?;
    ctx.register_udf(ScalarUDF::new_from_impl(GetExpr { inner }));
    // The crate's names UTF8 `UTF-8`; psql's \l shows Postgres's name.
    ctx.register_udf(create_udf(
        "pg_encoding_to_char",
        vec![DataType::Int32],
        DataType::Utf8,
        Volatility::Immutable,
        Arc::new(|args| {
            let names = |e: Option<i32>| e.map(|e| if e == 6 { "UTF8" } else { "" });
            Ok(match &args[0] {
                ColumnarValue::Scalar(ScalarValue::Int32(e)) => {
                    ColumnarValue::Scalar(ScalarValue::from(names(*e)))
                }
                ColumnarValue::Array(a) => {
                    let a = a.as_primitive::<Int32Type>();
                    ColumnarValue::Array(Arc::new(a.iter().map(names).collect::<StringArray>()))
                }
                other => {
                    return Err(DataFusionError::Internal(format!(
                        "pg_encoding_to_char of {other:?}"
                    )));
                }
            })
        }),
    ));
    ctx.register_udf(ScalarUDF::new_from_impl(TypeOf {
        signature: Signature::any(1, Volatility::Immutable),
    }));
    crate::describe::install(ctx);
    ctx.register_udf(ScalarUDF::new_from_impl(CurrentSchemas {
        signature: Signature::exact(vec![DataType::Boolean], Volatility::Stable),
    }));
    // The roles are strata's (roles.rs); an oid no role has reads as Postgres words it.
    ctx.register_udf(create_udf(
        "pg_get_userbyid",
        vec![DataType::Int64],
        DataType::Utf8,
        Volatility::Stable,
        Arc::new(|args| {
            let name = |oid: Option<i64>| oid.map(crate::roles::user_by_id);
            Ok(match &args[0] {
                ColumnarValue::Scalar(ScalarValue::Int64(oid)) => {
                    ColumnarValue::Scalar(ScalarValue::Utf8(name(*oid)))
                }
                ColumnarValue::Array(a) => {
                    let a = a.as_primitive::<datafusion::arrow::datatypes::Int64Type>();
                    ColumnarValue::Array(Arc::new(a.iter().map(name).collect::<StringArray>()))
                }
                other => {
                    return Err(DataFusionError::Internal(format!(
                        "pg_get_userbyid of {other:?}"
                    )));
                }
            })
        }),
    ));
    ctx.register_udf(
        AsyncScalarUDF::new(Arc::new(Sleep {
            signature: Signature::uniform(1, vec![DataType::Float64], Volatility::Volatile),
        }))
        .into_scalar_udf(),
    );
    // The crate's format_type knows built-in types only; vector is strata's (D47).
    ctx.register_udf(ScalarUDF::new_from_impl(FormatType {
        inner: create_format_type_udf(),
    }));
    // setup_pg_catalog replaced the session's type planner with its own; strata's falls back to
    // it.
    let state = ctx.state_ref();
    let rebuilt = SessionStateBuilder::new_from_existing(state.read().clone())
        .with_type_planner(Arc::new(PgTypePlanner))
        .build();
    *state.write() = rebuilt;
    Ok(())
}

/// Lets pg_catalog read the aggregator's leaves and views (relations.rs): the indexes,
/// constraints and sizes there, the views' oids.
pub fn attach(state: &Arc<crate::State>) -> Result<()> {
    relations(&state.ctx)?.attach(Arc::downgrade(state));
    Ok(())
}

/// datafusion-pg-catalog's pg_catalog with pg_attribute corrected: 0.18.3 gives timestamptz,
/// jsonb and vector columns the type text (its `datafusion_to_pg_type` has no arm for them), which
/// psql's `\d` and pgjdbc's getColumns would report. pg_type lists vector too, which clients look
/// its oid up by (pgvector-python's register_vector).
#[derive(Debug)]
struct PgCatalog {
    schema: Arc<dyn SchemaProvider>,
    /// Where the columns' own types are.
    tables: Arc<dyn CatalogProviderList>,
    catalog: String,
    relations: Arc<Relations>,
    /// The crate's built-in rows, for a block's own pg_catalog.
    static_tables: Arc<PgCatalogStaticTables>,
    /// Postgres's relations of pg_catalog that neither the crate nor strata has a table of.
    missing: Arc<Vec<String>>,
}

impl PgCatalog {
    /// The crate's pg_catalog and the tables, as the running statement sees them: in a block
    /// with DDL, over the block's own tables, as Postgres's catalogs show a transaction its own
    /// changes; else every session's.
    fn statement_catalogs(
        &self,
    ) -> DfResult<(Arc<dyn SchemaProvider>, Arc<dyn CatalogProviderList>)> {
        let Some(changes) = crate::relations::block_changes() else {
            return Ok((self.schema.clone(), self.tables.clone()));
        };
        let tables = crate::ddl::overlay(self.tables.clone(), changes, (&self.catalog, "public"));
        let schema = PgCatalogSchemaProvider::try_new(
            tables.clone(),
            self.static_tables.clone(),
            EmptyContextProvider,
        )?;
        Ok((Arc::new(schema), tables))
    }
}

#[async_trait]
impl SchemaProvider for PgCatalog {
    fn table_names(&self) -> Vec<String> {
        let mut names = self.schema.table_names();
        names.extend(ADDED.map(str::to_owned));
        names.extend(self.missing.iter().cloned());
        names
    }

    fn table_exist(&self, name: &str) -> bool {
        ADDED.iter().any(|added| name.eq_ignore_ascii_case(added))
            || self.missing.iter().any(|m| name.eq_ignore_ascii_case(m))
            || self.schema.table_exist(name)
    }

    async fn table(&self, name: &str) -> DfResult<Option<Arc<dyn TableProvider>>> {
        // The crate's pg_settings has one row, of no metadata; its pg_views none.
        if self.missing.iter().any(|m| name.eq_ignore_ascii_case(m))
            || name.eq_ignore_ascii_case("pg_settings")
            || name.eq_ignore_ascii_case("pg_views")
        {
            return crate::sysrel::table(&name.to_ascii_lowercase(), &self.relations).map(Some);
        }
        // Of Postgres's kind: pg_attribute is a table, pg_roles a view.
        let table = (self.unmarked_table(name).await?)
            .map(|t| crate::sysrel::shaped(name, t))
            .transpose()?;
        let lower = name.to_ascii_lowercase();
        let columns =
            (CATALOG_CHARS.iter()).find_map(|(t, columns)| (*t == lower).then_some(*columns));
        Ok(match (table, columns) {
            (Some(inner), Some(columns)) => Some(Arc::new(CharMarked { inner, columns })),
            (table, _) => table,
        })
    }
}

impl PgCatalog {
    /// The table `name`, its `"char"` columns as the crate has them, text.
    async fn unmarked_table(&self, name: &str) -> DfResult<Option<Arc<dyn TableProvider>>> {
        // The roles as meta has them, or as the statement's block left them (roles.rs).
        if let Some(batch) =
            crate::roles::catalog_table(&name.to_ascii_lowercase(), &crate::roles::current())
        {
            let batch = batch?;
            return Ok(Some(Arc::new(datafusion::datasource::MemTable::try_new(
                batch.schema(),
                vec![vec![batch]],
            )?)));
        }
        // The connection's prepared statements (prepare.rs).
        if name.eq_ignore_ascii_case("pg_prepared_statements") {
            let batch = crate::prepare::catalog_table()?;
            return Ok(Some(Arc::new(datafusion::datasource::MemTable::try_new(
                batch.schema(),
                vec![vec![batch]],
            )?)));
        }
        // In a block with DDL, the crate's catalogs over the block's tables (D58).
        let (schema, tables) = self.statement_catalogs()?;
        let table = schema.table(name).await?;
        if name.eq_ignore_ascii_case("pg_tables") {
            return Ok(table.map(|inner| {
                Arc::new(Indexed {
                    inner,
                    relations: self.relations.clone(),
                }) as _
            }));
        }
        if name.eq_ignore_ascii_case("pg_database") {
            return table
                .map(|t| database(&t.schema(), &self.catalog))
                .transpose();
        }
        if name.eq_ignore_ascii_case("pg_type") {
            return Ok(table.map(|types| Arc::new(Types { types }) as _));
        }
        if name.eq_ignore_ascii_case("pg_enum") {
            return Ok(table.map(|labels| Arc::new(Enums { labels }) as _));
        }
        if name.eq_ignore_ascii_case("pg_proc") {
            return Ok(table.map(|procs| Arc::new(crate::describe::Procs { procs }) as _));
        }
        let listed = match name.to_ascii_lowercase().as_str() {
            "pg_class" => Some(Listing::Classes),
            "pg_namespace" => Some(Listing::Namespaces),
            "pg_index" => Some(Listing::Indexes),
            "pg_constraint" => Some(Listing::Constraints),
            _ => None,
        };
        if let Some(listing) = listed {
            return Ok(table.map(|t| {
                let mut out = t.schema();
                if listing == Listing::Constraints {
                    // smallint[], as Postgres has them: clients join them with pg_attribute's
                    // attnum by `= ANY (conkey)`.
                    let fields: Vec<FieldRef> = (out.fields().iter())
                        .map(|f| match f.name().as_str() {
                            "conkey" | "confkey" => Arc::new(Field::new(
                                f.name(),
                                DataType::List(Arc::new(Field::new_list_field(
                                    DataType::Int16,
                                    true,
                                ))),
                                true,
                            )),
                            _ => f.clone(),
                        })
                        .collect();
                    out = Arc::new(Schema::new_with_metadata(fields, out.metadata().clone()));
                }
                if listing == Listing::Classes {
                    // psql's `\d+` reads reloptions; strata has no storage parameters. relacl:
                    // aclitem[], as text[] (privileges.rs).
                    let mut fields: Vec<FieldRef> = out.fields().iter().cloned().collect();
                    for name in ["reloptions", "relacl"] {
                        fields.push(Arc::new(Field::new(name, text_list_type(), true)));
                    }
                    out = Arc::new(Schema::new_with_metadata(fields, out.metadata().clone()));
                }
                if listing == Listing::Namespaces {
                    // aclitem[], where the crate has text.
                    let fields: Vec<FieldRef> = (out.fields().iter())
                        .map(|f| match f.name().as_str() {
                            "nspacl" => Arc::new(Field::new("nspacl", text_list_type(), true)),
                            _ => f.clone(),
                        })
                        .collect();
                    out = Arc::new(Schema::new_with_metadata(fields, out.metadata().clone()));
                }
                Arc::new(Listed {
                    listing,
                    out,
                    schema: schema.clone(),
                    relations: self.relations.clone(),
                }) as _
            }));
        }
        let defaults = name.eq_ignore_ascii_case("pg_attrdef");
        if !defaults && !name.eq_ignore_ascii_case("pg_attribute") {
            return Ok(table);
        }
        Ok(table.map(|attributes| {
            Arc::new(Attributes {
                attributes,
                schema,
                tables,
                catalog: self.catalog.clone(),
                relations: self.relations.clone(),
                defaults,
            }) as _
        }))
    }
}

/// pg_database: the one database there is (STRATA_DATABASE), where the crate lists each catalog
/// and a `postgres` besides. Its locale is what text compares by: bytes, as Postgres's builtin
/// provider's C.UTF-8 (the leaves' `pg_c_utf8`); its owner and ACL are strata_privileges', its
/// connection limit and IS_TEMPLATE strata_database's.
fn database(schema: &SchemaRef, name: &str) -> DfResult<Arc<dyn TableProvider>> {
    use crate::privileges::{Class, DATABASE, acl_text};
    let text = |v: &str| Arc::new(StringArray::from(vec![v])) as ArrayRef;
    let int = |v: i32| Arc::new(Int32Array::from(vec![v])) as ArrayRef;
    let auth = crate::roles::current();
    let object = auth.object(Class::Database, DATABASE);
    // aclitem[], where the crate has text.
    let fields: Vec<FieldRef> = (schema.fields().iter())
        .map(|f| match f.name().as_str() {
            "datacl" => Arc::new(Field::new("datacl", text_list_type(), true)),
            _ => f.clone(),
        })
        .collect();
    let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    let columns = schema
        .fields()
        .iter()
        .map(|f| {
            Ok(match f.name().as_str() {
                // Postgres's own database has oid 5.
                "oid" => int(DATABASE as i32),
                "datname" => text(name),
                "datdba" => int(object.owner as i32),
                "datacl" => text_lists(vec![object.acl.as_ref().map(|acl| acl_text(acl, &auth))]),
                "encoding" => int(6),
                "datlocprovider" => text("b"),
                "datcollate" | "datctype" | "daticulocale" | "datlocale" => text("C.UTF-8"),
                "datistemplate" => {
                    Arc::new(BooleanArray::from(vec![auth.database().is_template])) as ArrayRef
                }
                "datallowconn" => Arc::new(BooleanArray::from(vec![true])) as ArrayRef,
                "datconnlimit" => int(auth.database().connlimit),
                "dattablespace" => int(1663),
                "datlastsysoid" | "datfrozenxid" | "datminmxid" => int(1),
                _ => datafusion::arrow::array::new_null_array(f.data_type(), 1),
            })
        })
        .collect::<DfResult<Vec<_>>>()?;
    let batch = RecordBatch::try_new(schema.clone(), columns)?;
    Ok(Arc::new(datafusion::datasource::MemTable::try_new(
        schema.clone(),
        vec![vec![batch]],
    )?))
}

/// pg_attribute, or with `defaults` pg_attrdef, which the crate leaves empty: the DEFAULT of each
/// column of a strata table, its text as `adbin` (pg_get_expr gives it back as it is).
#[derive(Debug)]
struct Attributes {
    attributes: Arc<dyn TableProvider>,
    schema: Arc<dyn SchemaProvider>,
    tables: Arc<dyn CatalogProviderList>,
    catalog: String,
    relations: Arc<Relations>,
    defaults: bool,
}

/// What the crate cannot tell of a column of a strata table (types.rs Column): a serial's or
/// identity's arrow field is nullable, as the aggregator plans its NULLs (D28), yet the leaves
/// hold it NOT NULL.
struct Facts {
    not_null: bool,
    /// DEFAULT, or a generated column's expression, as pg_attrdef holds both.
    default: Option<String>,
    identity: bool,
    generated: bool,
}

/// The rows of the crate's `table`.
async fn rows(
    schema: &Arc<dyn SchemaProvider>,
    state: &dyn Session,
    table: &str,
) -> DfResult<Vec<RecordBatch>> {
    let provider = schema
        .table(table)
        .await?
        .ok_or_else(|| DataFusionError::Plan(format!("pg_catalog.{table} is missing")))?;
    collect(
        provider.scan(state, None, &[], None).await?,
        state.task_ctx(),
    )
    .await
}

/// The crate's oids of the relations and namespaces, and strata's for each (relations.rs).
struct Renumbering {
    classes: HashMap<i32, i32>,
    namespaces: HashMap<i32, i32>,
    relations: Vec<crate::relations::Relation>,
    /// The crate's pg_class.
    class_rows: Vec<RecordBatch>,
}

async fn renumbering(
    schema: &Arc<dyn SchemaProvider>,
    relations: &Relations,
    state: &dyn Session,
) -> DfResult<Renumbering> {
    let user = relations.relations().await?;
    let public: HashMap<&str, i32> = user.iter().map(|r| (r.name.as_str(), r.oid)).collect();
    let mut names = HashMap::new();
    let mut namespaces = HashMap::new();
    for batch in rows(schema, state, "pg_namespace").await? {
        let (Some(oids), Some(nspnames)) =
            (batch.column_by_name("oid"), batch.column_by_name("nspname"))
        else {
            continue;
        };
        let (oids, nspnames) = (
            oids.as_primitive::<Int32Type>(),
            nspnames.as_string::<i32>(),
        );
        for (oid, name) in oids.values().iter().zip(nspnames.iter()) {
            let name = name.unwrap_or_default().to_owned();
            namespaces.insert(
                *oid,
                match name.as_str() {
                    "public" => crate::relations::PUBLIC,
                    "pg_catalog" => crate::relations::PG_CATALOG,
                    "information_schema" => crate::infoschema::namespace() as i32,
                    _ => *oid,
                },
            );
            names.insert(*oid, name);
        }
    }
    let class_rows = rows(schema, state, "pg_class").await?;
    let mut classes = HashMap::new();
    for batch in &class_rows {
        let (Some(oids), Some(relnames), Some(spaces)) = (
            batch.column_by_name("oid"),
            batch.column_by_name("relname"),
            batch.column_by_name("relnamespace"),
        ) else {
            continue;
        };
        let oids = oids.as_primitive::<Int32Type>();
        let (relnames, spaces) = (
            relnames.as_string::<i32>(),
            spaces.as_primitive::<Int32Type>(),
        );
        for row in 0..batch.num_rows() {
            let relname = relnames.value(row);
            let stable = match names.get(&spaces.value(row)).map(String::as_str) {
                Some("pg_catalog") => relations.system_oid(relname),
                Some("information_schema") => crate::infoschema::oid(relname),
                Some("public") => public.get(relname).copied(),
                _ => None,
            };
            if let Some(stable) = stable {
                classes.insert(oids.value(row), stable);
            }
        }
    }
    Ok(Renumbering {
        classes,
        namespaces,
        relations: user,
        class_rows,
    })
}

/// `column` of `batch`, an int4 one, through `map`.
fn mapped(
    batch: &RecordBatch,
    column: &str,
    map: &HashMap<i32, i32>,
) -> DfResult<Option<ArrayRef>> {
    let Some(values) = batch.column_by_name(column) else {
        return Ok(None);
    };
    let values = values
        .as_primitive_opt::<Int32Type>()
        .ok_or_else(|| DataFusionError::Internal(format!("pg_catalog's {column} is not int4")))?;
    Ok(Some(Arc::new(
        values
            .iter()
            .map(|v| v.map(|v| map.get(&v).copied().unwrap_or(v)))
            .collect::<Int32Array>(),
    )))
}

/// `batch` with `columns` in place of its own of those names.
fn replaced(batch: &RecordBatch, columns: Vec<(&str, ArrayRef)>) -> DfResult<RecordBatch> {
    let schema = batch.schema();
    let mut arrays = batch.columns().to_vec();
    for (name, array) in columns {
        let i = schema
            .index_of(name)
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
        arrays[i] = array;
    }
    Ok(RecordBatch::try_new(schema, arrays)?)
}

fn text_list_type() -> DataType {
    DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)))
}

/// text[] values, None for NULL.
fn text_lists(values: Vec<Option<Vec<String>>>) -> ArrayRef {
    let mut builder = ListBuilder::new(StringBuilder::new());
    for value in values {
        match value {
            Some(items) => {
                for item in items {
                    builder.values().append_value(item);
                }
                builder.append(true);
            }
            None => builder.append(false),
        }
    }
    Arc::new(builder.finish())
}

fn int(values: Vec<i32>) -> ArrayRef {
    Arc::new(Int32Array::from(values))
}

/// relowner and relacl of the relation `oid`: a strata relation's (`users`) as strata_privileges
/// has them, a catalog's as Postgres's.
fn class_privileges(
    auth: &crate::roles::Auth,
    users: &HashSet<i32>,
    oid: i32,
) -> (i32, Option<Vec<String>>) {
    use crate::privileges::{Class, acl_text, catalog_acl};
    if !users.contains(&oid) {
        let acl = match crate::privileges::system_relation(i64::from(oid), auth) {
            Some(object) => object.acl.map(|acl| acl_text(&acl, auth)),
            None => Some(catalog_acl(auth)),
        };
        return (crate::roles::BOOTSTRAP as i32, acl);
    }
    let object = auth.object(
        Class::Relation,
        i64::from(oid - crate::relations::FIRST_NORMAL),
    );
    let acl = object.acl.map(|acl| acl_text(&acl, auth));
    (object.owner as i32, acl)
}

/// `batch` with `columns` in place of its own of those names, as `out`, whose types they have.
fn replaced_typed(
    batch: &RecordBatch,
    out: &SchemaRef,
    columns: Vec<(&str, ArrayRef)>,
) -> DfResult<RecordBatch> {
    let mut arrays = batch.columns().to_vec();
    for (name, array) in columns {
        let i = out
            .index_of(name)
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
        arrays[i] = array;
    }
    Ok(RecordBatch::try_new(out.clone(), arrays)?)
}

/// What `Listed` lists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Listing {
    /// The crate's, strata's oids in place of its own, the indexes added.
    Classes,
    Namespaces,
    /// From the leaves.
    Indexes,
    Constraints,
}

/// pg_class, pg_namespace, pg_index and pg_constraint with strata's oids and the leaves'
/// indexes and constraints (relations.rs, D75).
#[derive(Debug)]
struct Listed {
    listing: Listing,
    out: SchemaRef,
    /// The crate's pg_catalog.
    schema: Arc<dyn SchemaProvider>,
    relations: Arc<Relations>,
}

/// pg_am's oid of an access method: Postgres's own; 0 for an extension's (pgvector's), whose
/// oid differs from leaf to leaf.
fn am_oid(name: &str) -> i32 {
    match name {
        "btree" => 403,
        "hash" => 405,
        "gist" => 783,
        "gin" => 2742,
        "spgist" => 4000,
        "brin" => 3580,
        _ => 0,
    }
}

impl Listed {
    async fn batches(&self, state: &dyn Session) -> DfResult<Vec<RecordBatch>> {
        use crate::relations::{PUBLIC, batch};
        let r = renumbering(&self.schema, &self.relations, state).await?;
        // The owners and ACLs as the statement sees them (roles.rs).
        let auth = crate::roles::current();
        if self.listing == Listing::Namespaces {
            return rows(&self.schema, state, "pg_namespace")
                .await?
                .iter()
                .map(|b| {
                    let oids = mapped(b, "oid", &r.namespaces)?;
                    let names = (b.column_by_name("nspname"))
                        .ok_or_else(|| DataFusionError::Internal("no nspname".to_owned()))?
                        .as_string::<i32>();
                    let privileges: Vec<_> = (names.iter())
                        .map(|n| crate::privileges::namespace_privileges(&auth, n.unwrap_or("")))
                        .collect();
                    let mut columns: Vec<(&str, ArrayRef)> = vec![
                        ("nspowner", int(privileges.iter().map(|p| p.0).collect())),
                        (
                            "nspacl",
                            text_lists(privileges.into_iter().map(|p| p.1).collect()),
                        ),
                    ];
                    columns.extend(oids.map(|o| ("oid", o)));
                    let b = replaced_typed(b, &self.out, columns)?;
                    Ok(b)
                })
                .collect();
        }
        let objects = self.relations.objects(&r.relations).await?;
        let n = |len: usize| len;
        let text = |v: Vec<String>| Arc::new(StringArray::from(v)) as ArrayRef;
        let smalls = |v: Vec<Option<Vec<i16>>>| {
            let v = v.into_iter().map(|k| Some(k?.into_iter().map(Some)));
            Arc::new(ListArray::from_iter_primitive::<Int16Type, _, _>(v)) as ArrayRef
        };
        let small = |v: Vec<i16>| Arc::new(Int16Array::from(v)) as ArrayRef;
        let flag = |v: Vec<bool>| Arc::new(BooleanArray::from(v)) as ArrayRef;
        match self.listing {
            Listing::Indexes => {
                let ix = &objects.indexes;
                let given = HashMap::from([
                    ("indexrelid", int(ix.iter().map(|i| i.oid).collect())),
                    ("indrelid", int(ix.iter().map(|i| i.table).collect())),
                    ("indnatts", small(ix.iter().map(|i| i.natts).collect())),
                    (
                        "indnkeyatts",
                        small(ix.iter().map(|i| i.nkeyatts).collect()),
                    ),
                    ("indisunique", flag(ix.iter().map(|i| i.unique).collect())),
                    (
                        "indnullsnotdistinct",
                        flag(ix.iter().map(|i| i.nulls_not_distinct).collect()),
                    ),
                    ("indisprimary", flag(ix.iter().map(|i| i.primary).collect())),
                    (
                        "indisexclusion",
                        flag(ix.iter().map(|i| i.exclusion).collect()),
                    ),
                    (
                        "indimmediate",
                        flag(ix.iter().map(|i| i.immediate).collect()),
                    ),
                    (
                        "indisclustered",
                        flag(ix.iter().map(|i| i.clustered).collect()),
                    ),
                    ("indisvalid", flag(ix.iter().map(|i| i.valid).collect())),
                    ("indisready", flag(vec![true; ix.len()])),
                    ("indislive", flag(vec![true; ix.len()])),
                    (
                        "indisreplident",
                        flag(ix.iter().map(|i| i.replident).collect()),
                    ),
                    ("indkey", text(ix.iter().map(|i| i.key.clone()).collect())),
                    (
                        "indcollation",
                        text(ix.iter().map(|i| i.collation.clone()).collect()),
                    ),
                    (
                        "indclass",
                        text(ix.iter().map(|i| i.class.clone()).collect()),
                    ),
                    (
                        "indoption",
                        text(ix.iter().map(|i| i.option.clone()).collect()),
                    ),
                ]);
                Ok(vec![batch(&self.out, n(ix.len()), given)?])
            }
            Listing::Constraints => {
                let cs = &objects.constraints;
                let given = HashMap::from([
                    ("oid", int(cs.iter().map(|c| c.oid).collect())),
                    ("conname", text(cs.iter().map(|c| c.name.clone()).collect())),
                    ("connamespace", int(vec![PUBLIC; cs.len()])),
                    ("contype", text(cs.iter().map(|c| c.kind.clone()).collect())),
                    (
                        "condeferrable",
                        flag(cs.iter().map(|c| c.deferrable).collect()),
                    ),
                    ("condeferred", flag(cs.iter().map(|c| c.deferred).collect())),
                    (
                        "convalidated",
                        flag(cs.iter().map(|c| c.validated).collect()),
                    ),
                    ("conrelid", int(cs.iter().map(|c| c.table).collect())),
                    ("contypid", int(cs.iter().map(|c| c.domain).collect())),
                    ("conindid", int(cs.iter().map(|c| c.index).collect())),
                    ("confrelid", int(cs.iter().map(|c| c.foreign).collect())),
                    (
                        "confupdtype",
                        text(cs.iter().map(|c| c.update.clone()).collect()),
                    ),
                    (
                        "confdeltype",
                        text(cs.iter().map(|c| c.delete.clone()).collect()),
                    ),
                    (
                        "confmatchtype",
                        text(cs.iter().map(|c| c.matching.clone()).collect()),
                    ),
                    ("conislocal", flag(cs.iter().map(|c| c.local).collect())),
                    (
                        "connoinherit",
                        flag(cs.iter().map(|c| c.noinherit).collect()),
                    ),
                    ("conkey", smalls(cs.iter().map(|c| c.key.clone()).collect())),
                    (
                        "confkey",
                        smalls(cs.iter().map(|c| c.foreign_key.clone()).collect()),
                    ),
                ]);
                Ok(vec![batch(&self.out, n(cs.len()), given)?])
            }
            Listing::Classes => {
                let users: HashSet<i32> = r.relations.iter().map(|t| t.oid).collect();
                let mut out = Vec::with_capacity(r.class_rows.len() + 1);
                for b in &r.class_rows {
                    let oids = mapped(b, "oid", &r.classes)?;
                    let spaces = mapped(b, "relnamespace", &r.namespaces)?;
                    let stable = oids.as_ref().map(|o| o.as_primitive::<Int32Type>().clone());
                    let mut columns: Vec<(&str, ArrayRef)> = Vec::new();
                    if let Some(stable) = &stable {
                        let of = |f: &dyn Fn(i32) -> bool| -> ArrayRef {
                            flag(stable.values().iter().map(|&o| f(o)).collect())
                        };
                        columns.push(("relhasindex", of(&|o| objects.has_index(o))));
                        columns.push(("relhastriggers", of(&|o| objects.has_triggers(o))));
                        columns.push((
                            "relchecks",
                            small(stable.values().iter().map(|&o| objects.checks(o)).collect()),
                        ));
                        // A table's access method is heap, as the leaves' are; a view has none.
                        if let Some(relam) = mapped(b, "relam", &HashMap::new())? {
                            let relam = relam.as_primitive::<Int32Type>();
                            let tables: HashSet<i32> = (r.relations.iter())
                                .filter(|t| t.def.is_some())
                                .map(|t| t.oid)
                                .collect();
                            columns.push((
                                "relam",
                                int((stable.values().iter().zip(relam.values()))
                                    .map(|(o, &am)| if tables.contains(o) { 2 } else { am })
                                    .collect()),
                            ));
                        }
                    }
                    columns.extend(oids.map(|o| ("oid", o)));
                    columns.extend(spaces.map(|s| ("relnamespace", s)));
                    // The crate leaves it NULL; Postgres has 0 but for typed tables, which strata
                    // has none of, and psql's \d compares it with 0.
                    columns.push(("reloftype", int(vec![0; b.num_rows()])));
                    // The crate leaves 0, no role's oid (pg_get_userbyid, roles.rs).
                    let privileges: Vec<_> = match &stable {
                        Some(stable) => (stable.values().iter())
                            .map(|&o| class_privileges(&auth, &users, o))
                            .collect(),
                        None => vec![(crate::roles::BOOTSTRAP as i32, None); b.num_rows()],
                    };
                    columns.push(("relowner", int(privileges.iter().map(|p| p.0).collect())));
                    let b = replaced(b, columns)?;
                    let mut arrays = b.columns().to_vec();
                    arrays.push(new_null_array(&text_list_type(), b.num_rows()));
                    arrays.push(text_lists(privileges.into_iter().map(|p| p.1).collect()));
                    out.push(RecordBatch::try_new(self.out.clone(), arrays)?);
                }
                let ix = &objects.indexes;
                // An index is its table's owner's, and has no ACL.
                let owners = (ix.iter())
                    .map(|i| class_privileges(&auth, &users, i.table).0)
                    .collect();
                let given = HashMap::from([
                    ("oid", int(ix.iter().map(|i| i.oid).collect())),
                    ("relname", text(ix.iter().map(|i| i.name.clone()).collect())),
                    ("relnamespace", int(vec![PUBLIC; ix.len()])),
                    ("relowner", int(owners)),
                    ("reloftype", int(vec![0; ix.len()])),
                    ("relam", int(ix.iter().map(|i| am_oid(&i.am)).collect())),
                    ("relkind", text(vec!["i".to_owned(); ix.len()])),
                    ("relpersistence", text(vec!["p".to_owned(); ix.len()])),
                    ("relnatts", small(ix.iter().map(|i| i.natts).collect())),
                    ("relreplident", text(vec!["n".to_owned(); ix.len()])),
                    ("relispopulated", flag(vec![true; ix.len()])),
                    (
                        "reltuples",
                        Arc::new(Float64Array::from(vec![-1.0; ix.len()])) as ArrayRef,
                    ),
                ]);
                out.push(batch(&self.out, ix.len(), given)?);
                Ok(out)
            }
            Listing::Namespaces => unreachable!("listed above"),
        }
    }
}

#[async_trait]
impl TableProvider for Listed {
    fn schema(&self) -> SchemaRef {
        self.out.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let batches = self.batches(state).await?;
        Ok(MemorySourceConfig::try_new_exec(
            &[batches],
            self.out.clone(),
            projection.cloned(),
        )?)
    }
}

impl Attributes {
    async fn rows(&self, state: &dyn Session, table: &str) -> DfResult<Vec<RecordBatch>> {
        rows(&self.schema, state, table).await
    }

    /// The type and type modifier of each column (`attrelid`, `attnum`) that pg_attribute gives as
    /// text: a timestamp with a time zone, jsonb (Arrow's JSON extension type), or a vector.
    /// And the Facts of each column of a strata table.
    #[allow(clippy::type_complexity)]
    async fn corrected_columns(&self, state: &dyn Session) -> DfResult<Corrected> {
        let mut namespaces = HashMap::new();
        for batch in self.rows(state, "pg_namespace").await? {
            let oids = batch
                .column_by_name("oid")
                .map(|c| c.as_primitive::<Int32Type>());
            let names = batch
                .column_by_name("nspname")
                .map(|c| c.as_string::<i32>());
            let (Some(oids), Some(names)) = (oids, names) else {
                continue;
            };
            let names = names.iter().map(|n| n.unwrap_or_default().to_owned());
            namespaces.extend(oids.values().iter().copied().zip(names));
        }
        let Some(catalog) = self.tables.catalog(&self.catalog) else {
            return Ok(Corrected::default());
        };
        let mut columns = HashMap::new();
        let mut facts = HashMap::new();
        let mut traced = HashMap::new();
        for batch in self.rows(state, "pg_class").await? {
            let oids = batch
                .column_by_name("oid")
                .map(|c| c.as_primitive::<Int32Type>());
            let names = batch
                .column_by_name("relname")
                .map(|c| c.as_string::<i32>());
            let spaces = batch
                .column_by_name("relnamespace")
                .map(|c| c.as_primitive::<Int32Type>());
            let (Some(oids), Some(names), Some(spaces)) = (oids, names, spaces) else {
                continue;
            };
            for row in 0..batch.num_rows() {
                let Some(schema) = namespaces.get(&spaces.value(row)) else {
                    continue;
                };
                let Some(table) = catalog.schema(schema) else {
                    continue;
                };
                let Some(table) = table.table(names.value(row)).await? else {
                    continue;
                };
                let defs = table.downcast_ref::<crate::table::DistributedTable>();
                // A view's columns are never NOT NULL in Postgres, whatever they read.
                let view = table.table_type() == TableType::View;
                let plan = table.downcast_ref::<ViewTable>().map(|v| v.logical_plan());
                for (i, field) in table.schema().fields().iter().enumerate() {
                    // A view's column that is a table's has its type and modifier, which the
                    // leaves know (scan); an expression has a cast's modifier, else none.
                    let mut modifier = None;
                    match plan.map_or(Origin::Unknown, |plan| origin(plan, i)) {
                        columns @ (Origin::Columns(..) | Origin::Own(..)) => {
                            traced.insert((oids.value(row), i as i16 + 1), columns);
                        }
                        Origin::Expr(e) => modifier = expression_typmod(&e),
                        Origin::Unknown => {}
                    }
                    if view {
                        facts.insert(
                            (oids.value(row), i as i16 + 1),
                            Facts {
                                not_null: false,
                                default: None,
                                identity: false,
                                generated: false,
                            },
                        );
                    }
                    if let Some(def) = defs {
                        let c = &def.def.columns[i];
                        facts.insert(
                            (oids.value(row), i as i16 + 1),
                            Facts {
                                not_null: c.not_null,
                                default: c.default.clone().or_else(|| c.generated.clone()),
                                identity: c.auto_increment,
                                generated: c.generated.is_some(),
                            },
                        );
                    }
                    let column_type = defs.map(|t| t.def.columns[i].ty);
                    let ty = if matches!(field.data_type(), DataType::Timestamp(_, Some(_))) {
                        (Type::TIMESTAMPTZ, -1)
                    } else if crate::json::is_jsonb(field) {
                        (Type::JSONB, -1)
                    } else if let Some(ty) = crate::pgtypes::wire_type(field) {
                        // numeric(p,s)'s atttypmod: ((p << 16) | s) + 4; varchar(n)'s and
                        // char(n)'s n + 4.
                        let length = crate::pgtypes::varchar_len(field)
                            .or_else(|| crate::pgtypes::bpchar_len(field))
                            .or_else(|| match crate::pgtypes::string_list(field)? {
                                crate::types::Element::Varchar { len }
                                | crate::types::Element::Bpchar { len } => Some(len),
                                _ => None,
                            });
                        // bit(n)'s and varbit(n)'s, and their arrays', n.
                        let bits =
                            crate::pgtypes::bit_len(field)
                                .map(|(len, _)| len)
                                .or_else(|| match crate::pgtypes::string_list(field)? {
                                    crate::types::Element::Bit { len }
                                    | crate::types::Element::Varbit { len } => Some(len),
                                    _ => None,
                                });
                        let typmod = match crate::pgtypes::numeric_typmod(field) {
                            Some(Some((p, s))) => ((i32::from(p) << 16) | i32::from(s)) + 4,
                            _ if let Some(len) = bits => len.map_or(-1, |n| n as i32),
                            _ => match length {
                                Some(Some(n)) => n as i32 + 4,
                                _ => -1,
                            },
                        };
                        (ty, typmod)
                    } else if let Some(
                        ty @ (crate::types::PgType::Bytea | crate::types::PgType::Array(..)),
                    ) = column_type
                    {
                        // numeric(p,s)[]'s atttypmod is its element's, as numeric_typmod_in makes it.
                        let typmod = match ty {
                            crate::types::PgType::Array(
                                crate::types::Element::Numeric { precision, scale },
                                _,
                            ) => ((i32::from(precision) << 16) | i32::from(scale)) + 4,
                            crate::types::PgType::Array(
                                crate::types::Element::NumericText {
                                    typmod: Some((precision, scale)),
                                },
                                _,
                            ) => ((i32::from(precision) << 16) | i32::from(scale)) + 4,
                            _ => -1,
                        };
                        (ty.wire(), typmod)
                    } else if crate::vector::is_vector(field.data_type()) {
                        // pgvector's atttypmod is the dimensions.
                        let dims = match defs.map(|t| t.def.columns[i].ty) {
                            Some(crate::types::PgType::Vector { dims }) => i32::from(dims),
                            _ => -1,
                        };
                        (crate::vector::PG_TYPE.clone(), dims)
                    } else if *field.data_type() == DataType::Int32
                        && let Some(ty) = (field.metadata().get(REG_TYPE_KEY))
                            .and_then(|kind| Type::from_oid(regtype_oid(kind)?))
                    {
                        // A catalog's column of an alias type (pg_aggregate's aggfnoid, a
                        // regproc), which pg_typeof gives too.
                        (ty, -1)
                    } else if let Some(ty) = wire_type(field) {
                        // A catalog's oid or `"char"`, as clients are told it is.
                        (ty, -1)
                    } else if view {
                        // The type a query's column has (interval, arrays), which the crate
                        // gives as text where it has none.
                        let ty = match crate::server::pg_type(field) {
                            Some(ty) => ty,
                            None => arrow_pg::datatypes::field_into_pg_type(field)
                                .map_err(|e| DataFusionError::External(Box::new(e)))?,
                        };
                        match modifier {
                            Some((cast, typmod)) => (cast.unwrap_or(ty), typmod),
                            None => (ty, -1),
                        }
                    } else {
                        continue;
                    };
                    columns.insert((oids.value(row), i as i16 + 1), ty);
                }
            }
        }
        Ok(Corrected {
            columns,
            facts,
            traced,
        })
    }

    /// pg_attrdef: a row for each column with a DEFAULT.
    async fn defaults(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let facts = self.corrected_columns(state).await?.facts;
        let renumbering = renumbering(&self.schema, &self.relations, state).await?;
        let classes = renumbering.classes;
        // A generated column's expression as the leaves print it, as Postgres would.
        let leaves = self.relations.objects(&renumbering.relations).await?;
        let generated: HashMap<(i32, i16), String> = (leaves.columns.into_iter())
            .filter_map(|c| Some(((c.table, c.place), c.generated?)))
            .collect();
        let mut rows: Vec<(i32, i16, String)> = facts
            .into_iter()
            .filter_map(|((relid, num), f)| {
                let relid = classes.get(&relid).copied().unwrap_or(relid);
                let default = match f.generated {
                    true => generated.get(&(relid, num)).cloned().or(f.default),
                    false => f.default,
                };
                Some((relid, num, default?))
            })
            .collect();
        rows.sort_unstable();
        let schema = self.attributes.schema();
        let oids: Int32Array = (rows.iter())
            .map(|r| crate::relations::default_oid(r.0, r.1))
            .collect();
        let relids: Int32Array = rows.iter().map(|r| r.0).collect();
        let nums: Int16Array = rows.iter().map(|r| r.1).collect();
        let exprs: StringArray = rows.iter().map(|r| Some(r.2.as_str())).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(oids),
                Arc::new(relids),
                Arc::new(nums),
                Arc::new(exprs),
            ],
        )?;
        Ok(MemorySourceConfig::try_new_exec(
            &[vec![batch]],
            schema,
            projection.cloned(),
        )?)
    }
}

#[async_trait]
impl TableProvider for Attributes {
    /// The crate's, attacl aclitem[] (as text[]) where the crate has text: a column's grants as
    /// strata_privileges has them (privileges.rs column_id), NULL for none.
    fn schema(&self) -> SchemaRef {
        let schema = self.attributes.schema();
        let fields: Vec<FieldRef> = (schema.fields().iter())
            .map(|f| match f.name().as_str() {
                "attacl" => Arc::new(Field::new("attacl", text_list_type(), true)),
                _ => f.clone(),
            })
            .collect();
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
    }

    fn table_type(&self) -> TableType {
        self.attributes.table_type()
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if self.defaults {
            return self.defaults(state, projection).await;
        }
        let Corrected {
            columns: corrected,
            facts,
            traced,
        } = self.corrected_columns(state).await?;
        let renumbering = renumbering(&self.schema, &self.relations, state).await?;
        let classes = renumbering.classes;
        // The leaves' types of the tables' columns, with their modifiers (varchar(n),
        // timestamptz(p), numeric(p,s)), which the Arrow types the crate reads do not keep.
        let leaves = self.relations.objects(&renumbering.relations).await?;
        let ndims: HashMap<(i32, i16), i32> = (leaves.columns.iter())
            .map(|c| ((c.table, c.place), c.ndims))
            .collect();
        let mut declared: HashMap<(i32, i16), (i32, i32)> = (leaves.columns.iter())
            .filter(|c| c.typid != 0)
            .map(|c| ((c.table, c.place), (c.typid, c.typmod)))
            .collect();
        // A view's column that is a table's is of the table column's type, modifier included.
        let user_oid = |name: &str| {
            (renumbering.relations.iter())
                .find(|r| r.name == name)
                .map(|r| r.oid)
        };
        // Of several (a UNION's, a CASE's), the type they all have, and the modifier if they all
        // have it and no constant is among them, as Postgres's select_common_typmod.
        // An Own's type is the view's column's, its modifier its sources'.
        for ((raw, place), origin) in &traced {
            let (Some(view), Origin::Columns(columns, typmods) | Origin::Own(columns, typmods)) =
                (classes.get(raw), origin)
            else {
                continue;
            };
            let types: Option<Vec<(i32, i32)>> = (columns.iter())
                .map(|(table, column)| declared.get(&(user_oid(table)?, *column)).copied())
                .collect();
            let Some(types) = types else {
                continue;
            };
            let typmod = common_typmod(types.iter().map(|t| t.1).chain(typmods.iter().copied()));
            let typid = match origin {
                Origin::Own(..) => match corrected.get(&(*raw, *place)) {
                    Some((ty, _)) => ty.oid() as i32,
                    None => continue,
                },
                _ => match types.first() {
                    Some(&(typid, _)) if types.iter().all(|t| t.0 == typid) => typid,
                    _ => continue,
                },
            };
            declared.insert((*view, *place), (typid, typmod));
        }
        // Each type's length, passing, alignment and storage, which a column of it has.
        let mut storage: HashMap<i32, [ArrayRef; 4]> = HashMap::new();
        for batch in self.rows(state, "pg_type").await? {
            let (Some(oids), Some(lens), Some(byvals), Some(aligns), Some(storages)) = (
                batch.column_by_name("oid"),
                batch.column_by_name("typlen"),
                batch.column_by_name("typbyval"),
                batch.column_by_name("typalign"),
                batch.column_by_name("typstorage"),
            ) else {
                continue;
            };
            let oids = oids.as_primitive::<Int32Type>();
            for row in 0..batch.num_rows() {
                storage.insert(
                    oids.value(row),
                    [lens, byvals, aligns, storages].map(|c| c.slice(row, 1)),
                );
            }
        }
        let mut batches = self.rows(state, "pg_attribute").await?;
        for batch in &mut batches {
            let column = |name| {
                batch
                    .schema()
                    .index_of(name)
                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
            };
            let (relid, num, typid, typmod) = (
                column("attrelid")?,
                column("attnum")?,
                column("atttypid")?,
                column("atttypmod")?,
            );
            let relids = batch.column(relid).as_primitive::<Int32Type>();
            let nums = batch.column(num).as_primitive::<Int16Type>();
            let fixed: Vec<Option<&(Type, i32)>> = (0..batch.num_rows())
                .map(|row| corrected.get(&(relids.value(row), nums.value(row))))
                .collect();
            let known: Vec<Option<&Facts>> = (0..batch.num_rows())
                .map(|row| facts.get(&(relids.value(row), nums.value(row))))
                .collect();
            let mut arrays = batch.columns().to_vec();
            if known.iter().any(Option::is_some) {
                let (notnull, hasdef, identity, generated) = (
                    column("attnotnull")?,
                    column("atthasdef")?,
                    column("attidentity")?,
                    column("attgenerated")?,
                );
                let notnulls = batch.column(notnull).as_boolean();
                let notnulls: BooleanArray = (known.iter().enumerate())
                    .map(|(row, f)| Some(f.map_or(notnulls.value(row), |f| f.not_null)))
                    .collect();
                let hasdefs = batch.column(hasdef).as_boolean();
                let hasdefs: BooleanArray = (known.iter().enumerate())
                    .map(|(row, f)| Some(f.map_or(hasdefs.value(row), |f| f.default.is_some())))
                    .collect();
                let identities = batch.column(identity).as_string::<i32>();
                let identities: StringArray = (known.iter().enumerate())
                    .map(|(row, f)| {
                        Some(match f {
                            Some(f) if f.identity => "d",
                            Some(_) => "",
                            None => identities.value(row),
                        })
                    })
                    .collect();
                let generateds = batch.column(generated).as_string::<i32>();
                let generateds: StringArray = (known.iter().enumerate())
                    .map(|(row, f)| {
                        Some(match f {
                            Some(f) if f.generated => "s",
                            Some(_) => "",
                            None => generateds.value(row),
                        })
                    })
                    .collect();
                arrays[notnull] = Arc::new(notnulls);
                arrays[hasdef] = Arc::new(hasdefs);
                arrays[identity] = Arc::new(identities);
                arrays[generated] = Arc::new(generateds);
            }
            if fixed.iter().all(Option::is_none) {
                *batch = RecordBatch::try_new(batch.schema(), arrays)?;
                continue;
            }
            let typids = batch.column(typid).as_primitive::<Int32Type>().values();
            let typmods = batch.column(typmod).as_primitive::<Int32Type>().values();
            let typids: Int32Array = (fixed.iter().zip(typids))
                .map(|(f, &t)| f.map_or(t, |(ty, _)| ty.oid() as i32))
                .collect();
            let typmods: Int32Array = (fixed.iter().zip(typmods))
                .map(|(f, &m)| f.map_or(m, |(_, typmod)| *typmod))
                .collect();
            arrays[typid] = Arc::new(typids);
            arrays[typmod] = Arc::new(typmods);
            *batch = RecordBatch::try_new(batch.schema(), arrays)?;
        }
        let out = self.schema();
        let users: HashMap<i32, crate::relations::Relation> = (self.relations.relations().await?)
            .into_iter()
            .map(|r| (r.oid, r))
            .collect();
        let auth = crate::roles::current();
        // pg_attribute's attnum is the column's place; its grants are under its key.
        let attacl = |oid: i32, attnum: i16| -> Option<Vec<String>> {
            use crate::privileges::{Class, acl_text, column_id};
            let place = usize::try_from(attnum).ok()?.checked_sub(1)?;
            let Some(user) = users.get(&oid) else {
                // A system relation's, as initdb grants them (pg_subscription's).
                let acl = crate::privileges::system_column(i64::from(oid), attnum, &auth).acl?;
                return Some(acl_text(&acl, &auth));
            };
            let (_, key) = user.columns.get(place)?;
            let created = i64::from(oid - crate::relations::FIRST_NORMAL);
            let acl = auth.object(Class::Column, column_id(created, *key)).acl?;
            Some(acl_text(&acl, &auth))
        };
        for batch in &mut batches {
            let relids = mapped(batch, "attrelid", &classes)?;
            let acls = match (&relids, batch.column_by_name("attnum")) {
                (Some(relids), Some(nums)) => {
                    let relids = relids.as_primitive::<Int32Type>();
                    let nums = nums.as_primitive::<Int16Type>();
                    (0..batch.num_rows())
                        .map(|row| attacl(relids.value(row), nums.value(row)))
                        .collect()
                }
                _ => vec![None; batch.num_rows()],
            };
            let mut columns = vec![("attacl", text_lists(acls))];
            if let (Some(relids), Some(nums), Some(typids), Some(typmods)) = (
                &relids,
                batch.column_by_name("attnum"),
                batch.column_by_name("atttypid"),
                batch.column_by_name("atttypmod"),
            ) {
                let relids = relids.as_primitive::<Int32Type>();
                let nums = nums.as_primitive::<Int16Type>();
                let (typids, typmods) = (
                    typids.as_primitive::<Int32Type>(),
                    typmods.as_primitive::<Int32Type>(),
                );
                let mut types = Vec::with_capacity(batch.num_rows());
                let mut collations = Vec::with_capacity(batch.num_rows());
                for row in 0..batch.num_rows() {
                    let relid = relids.value(row);
                    let (typid, typmod) = declared
                        .get(&(relid, nums.value(row)))
                        .copied()
                        .unwrap_or((typids.value(row), typmods.value(row)));
                    types.push((typid, typmod));
                    // A collatable type's column has the default collation, as Postgres's
                    // have; the leaves' pg_c_utf8 (ddl.rs collate) is how strata's default
                    // orders.
                    let domain = auth.types.by_oid(i64::from(typid)).and_then(|t| t.domain());
                    let collation = match users.contains_key(&relid) {
                        true if domain.is_some() => domain_collation(&auth.types, typid),
                        true if COLLATABLE.contains(&typid) => 100,
                        true => 0,
                        false => batch
                            .column_by_name("attcollation")
                            .map_or(0, |c| c.as_primitive::<Int32Type>().value(row)),
                    };
                    collations.push(collation);
                }
                let kept: Vec<[ArrayRef; 4]> = (0..batch.num_rows())
                    .map(|row| {
                        let own = ["attlen", "attbyval", "attalign", "attstorage"].map(|name| {
                            batch.column_by_name(name).map_or_else(
                                || new_null_array(&DataType::Null, 1),
                                |c| c.slice(row, 1),
                            )
                        });
                        storage.get(&types[row].0).cloned().unwrap_or(own)
                    })
                    .collect();
                for (k, name) in ["attlen", "attbyval", "attalign", "attstorage"]
                    .iter()
                    .enumerate()
                {
                    if batch.column_by_name(name).is_none() {
                        continue;
                    }
                    let parts: Vec<&dyn Array> = kept.iter().map(|p| p[k].as_ref()).collect();
                    columns.push((name, datafusion::arrow::compute::concat(&parts)?));
                }
                if let Some(own) = batch.column_by_name("attndims") {
                    let own = own.as_primitive::<Int32Type>();
                    let dims = (0..batch.num_rows())
                        .map(|row| {
                            let key = (relids.value(row), nums.value(row));
                            ndims.get(&key).copied().unwrap_or(own.value(row))
                        })
                        .collect();
                    columns.push(("attndims", int(dims)));
                }
                columns.push(("atttypid", int(types.iter().map(|t| t.0).collect())));
                columns.push(("atttypmod", int(types.iter().map(|t| t.1).collect())));
                columns.push(("attcollation", int(collations)));
            }
            columns.extend(relids.map(|r| ("attrelid", r)));
            *batch = replaced_typed(batch, &out, columns)?;
        }
        Ok(MemorySourceConfig::try_new_exec(
            &[batches],
            self.schema(),
            projection.cloned(),
        )?)
    }
}

/// What corrected_columns finds of the crate's columns: the types and facts it gets wrong, and the
/// views' columns that are tables' (the crate's oid and attnum of each, and the table's name and
/// attnum).
#[derive(Default)]
struct Corrected {
    columns: HashMap<(i32, i16), (Type, i32)>,
    facts: HashMap<(i32, i16), Facts>,
    traced: HashMap<(i32, i16), Origin>,
}

/// Where a view's column comes from, as Postgres's exprTypmod sees it: tables' columns (name and
/// attnum), one or those a UNION, CASE or coalesce chooses between, whose type the view's column
/// has, with the modifiers of the constants among them (-1 for one without): its modifier is the
/// one they all have. Of its own type, its modifier its sources' alike: an ARRAY[...], a VALUES
/// column, a UNION of either with columns. Or an expression.
enum Origin {
    Columns(Vec<(String, i16)>, Vec<i32>),
    Own(Vec<(String, i16)>, Vec<i32>),
    Expr(Expr),
    Unknown,
}

/// The modifier all of `typmods` have, -1 if they differ or there are none (Postgres's
/// select_common_typmod).
fn common_typmod(typmods: impl IntoIterator<Item = i32>) -> i32 {
    let mut typmods = typmods.into_iter();
    let first = typmods.next().unwrap_or(-1);
    match typmods.all(|t| t == first) {
        true => first,
        false => -1,
    }
}

/// The origin of `e`, an expression over `input`'s columns.
fn expr_origin(input: &LogicalPlan, e: &Expr) -> Origin {
    let e = e.clone().unalias_nested().data;
    let branches: Vec<&Expr> = match &e {
        Expr::Column(c) => {
            return (input.schema().index_of_column(c))
                .map_or(Origin::Unknown, |j| origin(input, j));
        }
        Expr::Case(case) => (case.when_then_expr.iter())
            .map(|(_, then)| then.as_ref())
            .chain(case.else_expr.as_deref())
            .collect(),
        Expr::ScalarFunction(f) if matches!(f.name(), "coalesce" | "greatest" | "least") => {
            f.args.iter().collect()
        }
        Expr::ScalarFunction(f) if f.name() == "nullif" => f.args.iter().take(1).collect(),
        Expr::ScalarFunction(f) if f.name() == "make_array" => {
            return array_origin(input, f.args.iter());
        }
        // A multidimensional ARRAY[...] is strata's of its elements' arrays.
        Expr::ScalarFunction(f) if f.name() == "strata_array_of_arrays" => {
            return match f.args.first().map(|array| expr_origin(input, array)) {
                Some(array @ Origin::Own(..)) => array,
                _ => Origin::Expr(e),
            };
        }
        // strata's numeric[] is an ARRAY[...] of numeric's text, each element made it by
        // numeric.rs's strata_numeric_in, under which is the element as written.
        Expr::ScalarFunction(f) if f.name() == "strata_numeric_array" => match f.args.first() {
            Some(Expr::ScalarFunction(array)) if array.name() == "make_array" => {
                return array_origin(
                    input,
                    array.args.iter().map(|element| match element {
                        Expr::ScalarFunction(cast) if cast.name() == "strata_numeric_in" => {
                            cast.args.first().unwrap_or(element)
                        }
                        element => element,
                    }),
                );
            }
            _ => return Origin::Expr(e),
        },
        _ => return Origin::Expr(e),
    };
    // A CASE without ELSE has a NULL of no modifier for one.
    let mut typmods = match &e {
        Expr::Case(case) if case.else_expr.is_none() => vec![-1],
        _ => Vec::new(),
    };
    let mut columns = Vec::new();
    for branch in branches {
        let constant = match branch {
            Expr::Literal(..) => true,
            Expr::Cast(cast) => matches!(cast.expr.as_ref(), Expr::Literal(..)),
            _ => false,
        };
        if constant {
            typmods.push(expression_typmod(branch).map_or(-1, |(_, typmod)| typmod));
            continue;
        }
        match expr_origin(input, branch) {
            Origin::Columns(more, also) => {
                columns.extend(more);
                typmods.extend(also);
            }
            _ => return Origin::Expr(e),
        }
    }
    match columns.is_empty() {
        true => Origin::Expr(e),
        false => Origin::Columns(columns, typmods),
    }
}

/// The origin of ARRAY[`elements`], expressions over `input`'s columns, an Own: their columns,
/// and the modifiers of the others (Postgres's exprTypmod of an ArrayExpr, a nested one's its
/// elements').
fn array_origin<'a>(input: &LogicalPlan, elements: impl Iterator<Item = &'a Expr>) -> Origin {
    let (mut columns, mut typmods) = (Vec::new(), Vec::new());
    for element in elements {
        match expr_origin(input, element) {
            Origin::Columns(more, also) | Origin::Own(more, also) => {
                columns.extend(more);
                typmods.extend(also);
            }
            Origin::Expr(e) => typmods.push(expression_typmod(&e).map_or(-1, |(_, t)| t)),
            Origin::Unknown => typmods.push(-1),
        }
    }
    Origin::Own(columns, typmods)
}

/// The origin of `plan`'s `i`th column, through projections, aliases, filters, joins, the GROUP
/// BY columns of an aggregate, UNIONs, and views.
fn origin(plan: &LogicalPlan, i: usize) -> Origin {
    use datafusion::logical_expr::{Distinct, JoinType};
    match plan {
        LogicalPlan::Projection(p) => {
            (p.expr.get(i)).map_or(Origin::Unknown, |e| expr_origin(&p.input, e))
        }
        LogicalPlan::Aggregate(a) => match a.group_expr.get(i) {
            Some(e) => match expr_origin(&a.input, e) {
                columns @ Origin::Columns(..) => columns,
                _ => Origin::Unknown,
            },
            // subquery.rs's rewrite of a scalar subquery carries the outer query's columns and
            // the subquery's value up through first_value and strata_single, aggregates Postgres
            // has not: they are what they carry.
            None => match (a.aggr_expr.get(i - a.group_expr.len())).map(|e| e.clone().unalias()) {
                Some(Expr::AggregateFunction(f))
                    if matches!(f.func.name(), "first_value" | "strata_single") =>
                {
                    (f.params.args.first()).map_or(Origin::Unknown, |e| expr_origin(&a.input, e))
                }
                _ => Origin::Unknown,
            },
        },
        LogicalPlan::Union(u) => {
            let (mut columns, mut typmods, mut own) = (Vec::new(), Vec::new(), false);
            for input in &u.inputs {
                match origin(input, i) {
                    Origin::Columns(more, also) => {
                        columns.extend(more);
                        typmods.extend(also);
                    }
                    Origin::Own(more, also) => {
                        columns.extend(more);
                        typmods.extend(also);
                        own = true;
                    }
                    _ => return Origin::Unknown,
                }
            }
            match own {
                true => Origin::Own(columns, typmods),
                false => Origin::Columns(columns, typmods),
            }
        }
        // A VALUES column's is its rows' alike (Postgres's VALUES RTE coltypmods).
        LogicalPlan::Values(v) => Origin::Own(
            Vec::new(),
            (v.values.iter())
                .map(|row| {
                    (row.get(i).and_then(expression_typmod)).map_or(-1, |(_, typmod)| typmod)
                })
                .collect(),
        ),
        LogicalPlan::Window(w) if i < w.input.schema().fields().len() => origin(&w.input, i),
        LogicalPlan::SubqueryAlias(s) => origin(&s.input, i),
        LogicalPlan::Filter(f) => origin(&f.input, i),
        LogicalPlan::Sort(s) => origin(&s.input, i),
        LogicalPlan::Limit(l) => origin(&l.input, i),
        LogicalPlan::Distinct(Distinct::All(input)) => origin(input, i),
        LogicalPlan::Join(j) => {
            let left = j.left.schema().fields().len();
            match j.join_type {
                JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                    match i < left {
                        true => origin(&j.left, i),
                        false => origin(&j.right, i - left),
                    }
                }
                JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark if i < left => {
                    origin(&j.left, i)
                }
                JoinType::RightSemi | JoinType::RightAnti => origin(&j.right, i),
                _ => Origin::Unknown,
            }
        }
        LogicalPlan::TableScan(scan) => {
            let place = match &scan.projection {
                Some(projection) => projection.get(i).copied(),
                None => Some(i),
            };
            let (Some(place), Ok(provider)) = (place, source_as_provider(&scan.source)) else {
                return Origin::Unknown;
            };
            if let Some(table) = provider.downcast_ref::<crate::table::DistributedTable>() {
                Origin::Columns(vec![(table.def.name.clone(), place as i16 + 1)], Vec::new())
            } else if let Some(view) = provider.downcast_ref::<ViewTable>() {
                origin(view.logical_plan(), place)
            } else {
                Origin::Unknown
            }
        }
        _ => Origin::Unknown,
    }
}

/// The type and atttypmod Postgres gives an expression with a modifier, a cast's: numeric(p,s)'s
/// ((p << 16) | s) + 4, and pgtypes's modifiers (varchar(n), timestamp(p), time(p), interval's).
fn expression_typmod(e: &Expr) -> Option<(Option<Type>, i32)> {
    match e {
        Expr::Cast(datafusion::logical_expr::Cast { field, .. }) => {
            // numeric(p,s)[]'s is its elements'.
            let mut ty = field.data_type();
            while let DataType::List(item) = ty {
                ty = item.data_type();
            }
            match ty {
                DataType::Decimal128(p, s) => Some((None, ((i32::from(*p) << 16) | *s as i32) + 4)),
                _ => crate::pgtypes::cast_typmod(field).map(|typmod| (None, typmod)),
            }
        }
        e => crate::pgtypes::modifier_typmod(e),
    }
}

/// The atttypmod CREATE TABLE AS gives each column of `plan`, as a view's column has it: a cast's
/// modifier, or the tables' columns' where it reads them (the leaves' declarations, which the
/// Arrow types do not keep: time(p), timestamp(p), interval's fields); -1 for none.
pub(crate) async fn column_typmods(ctx: &SessionContext, plan: &LogicalPlan) -> Result<Vec<i32>> {
    let origins: Vec<Origin> = (0..plan.schema().fields().len())
        .map(|i| origin(plan, i))
        .collect();
    let mut declared = HashMap::new();
    if origins
        .iter()
        .any(|o| matches!(o, Origin::Columns(..) | Origin::Own(..)))
    {
        let relations = relations(ctx)?;
        let tables = relations.relations().await?;
        let oids: HashMap<i32, &str> = (tables.iter()).map(|r| (r.oid, r.name.as_str())).collect();
        for c in relations.objects(&tables).await?.columns {
            if let Some(name) = oids.get(&c.table) {
                declared.insert((name.to_string(), c.place), c.typmod);
            }
        }
    }
    Ok((origins.into_iter())
        .map(|origin| match origin {
            Origin::Expr(e) => expression_typmod(&e).map_or(-1, |(_, typmod)| typmod),
            // Of several, the modifier they all have, the constants' among them.
            Origin::Columns(columns, typmods) | Origin::Own(columns, typmods) => common_typmod(
                (columns.iter())
                    .map(|c| declared.get(c).copied().unwrap_or(-1))
                    .chain(typmods),
            ),
            Origin::Unknown => -1,
        })
        .collect())
}

/// The collatable types strata's columns may have: text, varchar, bpchar, and their arrays.
/// typcollation of the domain `oid`: COLLATE's, else its base type's (DefineDomain).
fn domain_collation(types: &crate::udt::Types, oid: i32) -> i32 {
    let mut oid = i64::from(oid);
    while let Some(d) = types.by_oid(oid).and_then(|t| t.domain()) {
        match d.collation.as_deref() {
            Some("C") => return 950,
            Some("POSIX") => return 951,
            Some(_) => return 100,
            None => oid = d.base_oid,
        }
    }
    match i32::try_from(oid) {
        Ok(base) if COLLATABLE.contains(&base) => 100,
        _ => 0,
    }
}

const COLLATABLE: [i32; 6] = [25, 1043, 1042, 1009, 1015, 1014];

/// The field metadata that marks a column of type `"char"`, Postgres' one-byte type, which the
/// crate gives as text.
const CHAR: &str = "strata.pg_char";

/// The field metadata of pg_typeof's result, a regtype in Postgres: its name as text, its oid in
/// binary.
const REGTYPE: &str = "strata.pg_regtype";

/// The field metadata of pg_sleep's result, a void in Postgres: empty in text and in binary.
const VOID: &str = "strata.pg_void";

/// The field metadata of a relation's or a namespace's name, a `::regclass` or `::regnamespace`
/// in Postgres (relations.rs reg_names). In binary the client is told it is text (server.rs
/// pg_fields): its oid is not at hand there.
const REGCLASS: &str = "strata.pg_regclass";
const REGNAMESPACE: &str = "strata.pg_regnamespace";
const REGPROC: &str = "strata.pg_regproc";
const REGROLE: &str = "strata.pg_regrole";
const REGCONFIG: &str = "strata.pg_regconfig";
const REGDICTIONARY: &str = "strata.pg_regdictionary";

/// The field of a name an oid alias type `kind` prints.
pub fn reg_field(name: &str, kind: &str) -> FieldRef {
    marked(
        name,
        match kind {
            "regclass" => REGCLASS,
            "regnamespace" => REGNAMESPACE,
            "regproc" => REGPROC,
            "regrole" => REGROLE,
            "regconfig" => REGCONFIG,
            "regdictionary" => REGDICTIONARY,
            _ => REGTYPE,
        },
    )
}

/// The oid alias type of the values `field` holds: oids marked as one (a cast's, a column's), or
/// the names reg_field marks.
pub fn reg_of(field: &Field) -> Option<crate::types::Reg> {
    let metadata = field.metadata();
    let kind = match field.data_type() {
        DataType::Int32 => metadata.get(REG_TYPE_KEY)?.as_str(),
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => {
            [
                (REGCLASS, "regclass"),
                (REGTYPE, "regtype"),
                (REGPROC, "regproc"),
                (REGNAMESPACE, "regnamespace"),
                (REGROLE, "regrole"),
                (REGCONFIG, "regconfig"),
                (REGDICTIONARY, "regdictionary"),
            ]
            .into_iter()
            .find(|(mark, _)| metadata.contains_key(*mark))?
            .1
        }
        _ => return None,
    };
    crate::types::Reg::of(kind)
}

/// What `oid::regtype` prints: format_type's name, `-` for 0, the number for an unknown oid.
pub fn type_name(oid: i64) -> String {
    if oid == 0 {
        return "-".to_owned();
    }
    if let Some(name) = user_type_name(oid) {
        return name;
    }
    if oid == i64::from(crate::vector::OID) {
        return "vector".to_owned();
    }
    match u32::try_from(oid).ok().and_then(Type::from_oid) {
        Some(ty) => type_display(&ty),
        None => oid.to_string(),
    }
}

/// format_type's name of a user-defined type (udt.rs) or of its array, by its oid.
pub fn user_type_name(oid: i64) -> Option<String> {
    let types = crate::roles::current().types.clone();
    if let Some(t) = types.by_oid(oid) {
        return Some(t.display());
    }
    types
        .by_array_oid(oid)
        .map(|t| format!("{}[]", t.display()))
}

/// The oid of pg_catalog's type `name`, a typname (`int4`, `_int4`) or format_type's (`integer`,
/// `integer[]`), as Postgres's LookupTypeName finds it before public.
pub(crate) fn builtin_type(name: &str) -> Option<u32> {
    regtype_oid(name)
}

/// The oid of the user-defined type (or its array) `text` names, as regtypein reads it after
/// pg_catalog's: `mood`, `"Mood"`, `public.mood`, `mood[]`, `_mood`.
fn user_regtype(text: &str) -> Option<u32> {
    let text = text.trim();
    let (text, array) = match text.strip_suffix("[]") {
        Some(element) => (element.trim_end(), true),
        None => (text, false),
    };
    let text = text.strip_prefix("public.").unwrap_or(text);
    let name = identifier(text);
    let types = crate::roles::current().types.clone();
    let oid = match (types.by_name(&name), array) {
        (Some(t), false) => t.oid,
        (Some(t), true) => t.array_oid,
        (None, false) => types.by_array_name(&name)?.array_oid,
        (None, true) => return None,
    };
    u32::try_from(oid).ok()
}

/// Each type's format_type name, for a regtype's oid in binary.
static TYPE_OIDS: LazyLock<HashMap<String, u32>> = LazyLock::new(|| {
    (0..20_000)
        .filter_map(Type::from_oid)
        .chain([crate::vector::PG_TYPE.clone()])
        .map(|ty| (type_display(&ty), ty.oid()))
        .collect()
});

/// A `"char"` column of a catalog the crate leaves to strata (roles.rs catalog_table).
pub fn char_field(name: &str) -> Field {
    Field::new(name, DataType::Utf8, true)
        .with_metadata(HashMap::from([(CHAR.to_owned(), "true".to_owned())]))
}

/// Whether `field` is a `"char"`: a catalog's (char_field) or a column's (PgType::Char).
pub fn is_char(field: &Field) -> bool {
    *field.data_type() == DataType::Utf8 && field.metadata().contains_key(CHAR)
}

fn marked(name: &str, key: &str) -> FieldRef {
    Arc::new(
        Field::new(name, DataType::Utf8, true)
            .with_metadata(HashMap::from([(key.to_owned(), "true".to_owned())])),
    )
}

/// The `"char"` columns of Postgres's catalogs, which the crate has as text.
const CATALOG_CHARS: [(&str, &[&str]); 20] = [
    ("pg_class", &["relkind", "relpersistence", "relreplident"]),
    (
        "pg_type",
        &[
            "typtype",
            "typcategory",
            "typalign",
            "typstorage",
            "typdelim",
        ],
    ),
    (
        "pg_attribute",
        &[
            "attalign",
            "attstorage",
            "attcompression",
            "attidentity",
            "attgenerated",
        ],
    ),
    (
        "pg_constraint",
        &["contype", "confupdtype", "confdeltype", "confmatchtype"],
    ),
    ("pg_proc", &["prokind", "provolatile", "proparallel"]),
    ("pg_am", &["amtype"]),
    ("pg_amop", &["amoppurpose"]),
    ("pg_cast", &["castcontext", "castmethod"]),
    ("pg_trigger", &["tgenabled"]),
    ("pg_depend", &["deptype"]),
    ("pg_shdepend", &["deptype"]),
    ("pg_default_acl", &["defaclobjtype"]),
    ("pg_policy", &["polcmd"]),
    ("pg_rewrite", &["ev_type", "ev_enabled"]),
    ("pg_operator", &["oprkind"]),
    ("pg_aggregate", &["aggkind"]),
    ("pg_database", &["datlocprovider"]),
    ("pg_collation", &["collprovider"]),
    ("pg_event_trigger", &["evtenabled"]),
    ("pg_partitioned_table", &["partstrat"]),
];

/// A catalog table with its `"char"` columns (CATALOG_CHARS) marked as the catalog's are
/// (`char_field`): clients are told `"char"`, pg_typeof says it, and they compare and cast as one.
#[derive(Debug)]
struct CharMarked {
    inner: Arc<dyn TableProvider>,
    columns: &'static [&'static str],
}

impl CharMarked {
    fn marked(&self, schema: &Schema) -> SchemaRef {
        let fields: Vec<Field> = (schema.fields().iter())
            .map(|f| match self.columns.contains(&f.name().as_str()) {
                true if *f.data_type() == DataType::Utf8 => {
                    char_field(f.name()).with_nullable(f.is_nullable())
                }
                _ => f.as_ref().clone(),
            })
            .collect();
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
    }
}

#[async_trait]
impl TableProvider for CharMarked {
    fn schema(&self) -> SchemaRef {
        self.marked(&self.inner.schema())
    }

    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let exec = self.inner.scan(state, projection, filters, limit).await?;
        let schema = self.marked(&exec.schema());
        let batches = (collect(exec, state.task_ctx()).await?.into_iter())
            .map(|b| {
                // count(*)'s scan projects no column: the rows are only counted.
                let rows = RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
                RecordBatch::try_new_with_options(schema.clone(), b.columns().to_vec(), &rows)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(MemorySourceConfig::try_new_exec(&[batches], schema, None)?)
    }
}

/// pg_tables with hasindex as pg_class's relhasindex: whether strata has an index of the table.
/// The crate's is false for every table.
#[derive(Debug)]
struct Indexed {
    inner: Arc<dyn TableProvider>,
    relations: Arc<Relations>,
}

#[async_trait]
impl TableProvider for Indexed {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let relations = self.relations.relations().await?;
        let objects = self.relations.objects(&relations).await?;
        let indexed: HashSet<&str> = (relations.iter())
            .filter(|r| objects.has_index(r.oid))
            .map(|r| r.name.as_str())
            .collect();
        let exec = self.inner.scan(state, None, &[], None).await?;
        let schema = self.inner.schema();
        let batches = (collect(exec, state.task_ctx()).await?.into_iter())
            .map(|b| {
                let (Ok(at), Some(names), Some(spaces)) = (
                    schema.index_of("hasindex"),
                    b.column_by_name("tablename").map(|c| c.as_string::<i32>()),
                    b.column_by_name("schemaname").map(|c| c.as_string::<i32>()),
                ) else {
                    return Ok(b);
                };
                let flags: BooleanArray = (0..b.num_rows())
                    .map(|i| Some(spaces.value(i) == "public" && indexed.contains(names.value(i))))
                    .collect();
                let mut columns = b.columns().to_vec();
                columns[at] = Arc::new(flags);
                RecordBatch::try_new(schema.clone(), columns)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(MemorySourceConfig::try_new_exec(
            &[batches],
            schema,
            projection.cloned(),
        )?)
    }
}

/// An oid column of pg_catalog, which the crate marks (`oid_field`) and Postgres gives as oid;
/// an oid alias cast (`::regclass`) is one too.
fn is_oid(field: &Field) -> bool {
    *field.data_type() == DataType::Int32 && field.metadata().contains_key(OID_ALIAS_KEY)
}

/// The type clients are told a catalog column has, where it is not arrow-pg's: oid for oid
/// columns, `"char"` for those. Drivers that read a type's description in binary
/// (tokio-postgres, sqlx) take nothing else there, as they do to read vector's (D47).
pub fn wire_type(field: &Field) -> Option<Type> {
    if is_oid(field) {
        return Some(Type::OID);
    }
    // The names of an alias type's array (relations.rs reg_names): text's list, marked as the
    // type's on the list.
    if let DataType::List(item) = field.data_type()
        && *item.data_type() == DataType::Utf8
    {
        let element =
            Field::new(field.name(), DataType::Utf8, true).with_metadata(field.metadata().clone());
        return match wire_type(&element)? {
            Type::REGTYPE => Some(Type::REGTYPE_ARRAY),
            Type::REGCLASS => Some(Type::REGCLASS_ARRAY),
            Type::REGNAMESPACE => Some(Type::REGNAMESPACE_ARRAY),
            Type::REGPROC => Some(Type::REGPROC_ARRAY),
            Type::REGROLE => Some(Type::REGROLE_ARRAY),
            Type::REGCONFIG => Some(Type::REGCONFIG_ARRAY),
            Type::REGDICTIONARY => Some(Type::REGDICTIONARY_ARRAY),
            _ => None,
        };
    }
    if *field.data_type() != DataType::Utf8 {
        return None;
    }
    let metadata = field.metadata();
    if metadata.contains_key(CHAR) {
        Some(Type::CHAR)
    } else if metadata.contains_key(REGTYPE) {
        Some(Type::REGTYPE)
    } else if metadata.contains_key(VOID) {
        Some(Type::VOID)
    } else if metadata.contains_key(REGCLASS) {
        Some(Type::REGCLASS)
    } else if metadata.contains_key(REGNAMESPACE) {
        Some(Type::REGNAMESPACE)
    } else if metadata.contains_key(REGPROC) {
        Some(Type::REGPROC)
    } else if metadata.contains_key(REGROLE) {
        Some(Type::REGROLE)
    } else if metadata.contains_key(REGCONFIG) {
        Some(Type::REGCONFIG)
    } else if metadata.contains_key(REGDICTIONARY) {
        Some(Type::REGDICTIONARY)
    } else {
        None
    }
}

/// The placeholders of `plan` compared with an oid column: described as oid, as Postgres
/// describes them; tokio-postgres binds an oid there to look a type up.
pub fn oid_placeholders(plan: &LogicalPlan) -> DfResult<HashSet<String>> {
    Ok(plan
        .get_parameter_fields()?
        .into_iter()
        .filter(|(_, field)| field.as_ref().is_some_and(|f| is_oid(f)))
        .map(|(id, _)| id)
        .collect())
}

/// The `"char"` and regtype columns of `batch` in the form the extended protocol's binary format
/// takes: the one byte, the oid. Text needs nothing: the character, the name is its text.
pub fn for_fields(batch: RecordBatch, fields: &[FieldInfo]) -> DfResult<RecordBatch> {
    // A `"char"` in text too: its byte as charout writes it (pgtypes::char_out).
    let converts = |i: usize| {
        fields.get(i).is_some_and(|f| match *f.datatype() {
            Type::CHAR => true,
            Type::REGTYPE => f.format() == FieldFormat::Binary,
            _ => false,
        })
    };
    // A `"char"[]` in text: its elements as charout writes them, which arrow-pg then quotes as
    // array_out does (`{a,"\\300"}`); in binary pgtypes::for_fields sends their bytes.
    let char_list = |i: usize| {
        fields
            .get(i)
            .is_some_and(|f| *f.datatype() == Type::CHAR_ARRAY && f.format() != FieldFormat::Binary)
            && matches!(batch.column(i).data_type(), DataType::List(_))
    };
    if !(0..batch.num_columns()).any(|i| converts(i) || char_list(i)) {
        return Ok(batch);
    }
    let schema = batch.schema();
    let mut columns = batch.columns().to_vec();
    let mut new_fields: Vec<FieldRef> = schema.fields().iter().cloned().collect();
    for (i, column) in columns.iter_mut().enumerate() {
        if char_list(i) {
            *column = crate::pgtypes::char_items(column)?;
            new_fields[i] = Arc::new(Field::new(
                new_fields[i].name(),
                column.data_type().clone(),
                new_fields[i].is_nullable(),
            ));
            continue;
        }
        if !converts(i) || *column.data_type() != DataType::Utf8 {
            continue;
        }
        if fields[i].format() != FieldFormat::Binary {
            let texts: StringArray = (column.as_string::<i32>().iter())
                .map(|v| v.map(crate::pgtypes::char_out))
                .collect();
            *column = Arc::new(texts);
            continue;
        }
        let bytes: BinaryArray = match *fields[i].datatype() {
            Type::REGTYPE => column
                .as_string::<i32>()
                .iter()
                .map(|v| v.map(|v| TYPE_OIDS.get(v).copied().unwrap_or(0).to_be_bytes()))
                .collect(),
            // The byte, which a char past ASCII is two of in UTF-8.
            _ => (column.as_string::<i32>().iter())
                .map(|v| {
                    v.map(|v| crate::pgtypes::char_byte(v).map(|b| [b as u8]))
                        .transpose()
                })
                .collect::<Result<_, _>>()
                .map_err(|e| DataFusionError::External(Box::new(e)))?,
        };
        *column = Arc::new(bytes);
        new_fields[i] = Arc::new(Field::new(
            new_fields[i].name(),
            DataType::Binary,
            new_fields[i].is_nullable(),
        ));
    }
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(new_fields)),
        columns,
    )?)
}

/// The crate's pg_type and a row for vector, copied from bytea's (a base type of category U that
/// varies in length, as pgvector's is) with pgvector's name and strata's oid; and the user-defined
/// types' (udt.rs) and their arrays', copied from bool's and _bool's with Postgres's values of an
/// enum. typacl: aclitem[], where the crate has text.
#[derive(Debug)]
struct Types {
    types: Arc<dyn TableProvider>,
}

impl Types {
    /// A row of `template` (one row) with `values` in place of its columns of those names.
    fn row(template: &RecordBatch, values: &[(&str, ScalarValue)]) -> DfResult<Vec<ArrayRef>> {
        let schema = template.schema();
        (schema.fields().iter().zip(template.columns()))
            .map(
                |(field, column)| match values.iter().find(|(name, _)| name == field.name()) {
                    Some((_, value)) => value.cast_to(field.data_type())?.to_array_of_size(1),
                    None => Ok(column.clone()),
                },
            )
            .collect()
    }

    /// The rows of the user-defined types and of their arrays, as `bool` and `array` (_bool's row)
    /// are turned into them.
    fn user_rows(
        bool: &RecordBatch,
        array: &RecordBatch,
        of_oid: &dyn Fn(u32) -> Option<RecordBatch>,
    ) -> DfResult<Vec<RecordBatch>> {
        use crate::privileges::{Class, acl_text};
        let auth = crate::roles::current();
        let int = |v: i64| ScalarValue::Int64(Some(v));
        let text = |v: &str| ScalarValue::Utf8(Some(v.to_owned()));
        let flag = |v: bool| ScalarValue::Boolean(Some(v));
        // enum_in, enum_out, enum_recv and enum_send; record_in, record_out, record_recv and
        // record_send of a composite.
        let align = |t: &crate::udt::UserType| match t.kind {
            crate::udt::Kind::Composite(_) => "d",
            _ => "i",
        };
        let enum_row = |t: &crate::udt::UserType| {
            let composite = matches!(t.kind, crate::udt::Kind::Composite(_));
            let (len, byval, category, io) = match composite {
                true => (-1, false, "C", [2290, 2291, 2402, 2403]),
                false => (4, true, "E", [3506, 3507, 3532, 3533]),
            };
            let mut columns = vec![
                ("oid", int(t.oid)),
                ("typname", text(&t.name)),
                ("typnamespace", int(crate::privileges::PUBLIC_SCHEMA)),
                ("typlen", int(len)),
                ("typbyval", flag(byval)),
                ("typtype", text(t.typtype())),
                ("typcategory", text(category)),
                ("typispreferred", flag(false)),
                ("typarray", int(t.array_oid)),
                ("typinput", int(io[0])),
                ("typoutput", int(io[1])),
                ("typreceive", int(io[2])),
                ("typsend", int(io[3])),
                ("typalign", text(align(t))),
            ];
            if composite {
                columns.push(("typstorage", text("x")));
            }
            Self::row(bool, &columns)
        };
        let mut batches = Vec::new();
        for t in auth.types.iter() {
            let object = auth.object(Class::Type, t.oid);
            let acl = object.acl.as_ref().map(|acl| acl_text(acl, &auth));
            let common = |row: Vec<ArrayRef>, schema: SchemaRef, acl: Option<Vec<String>>| {
                let mut row = row;
                if let Ok(i) = schema.index_of("typacl") {
                    row[i] = text_lists(vec![acl]);
                }
                RecordBatch::try_new(Self::acl_schema(&schema), row)
            };
            let owner = [("typowner", int(object.owner))];
            let (own, collation) = match t.domain() {
                None => {
                    let row = RecordBatch::try_new(bool.schema(), enum_row(t)?)?;
                    (Self::row(&row, &owner)?, 0)
                }
                // DefineDomain: the base type's storage, output and send functions, analyze
                // function and collation (or COLLATE's), domain_in and domain_recv.
                Some(d) => {
                    let mut bottom = d.base_oid;
                    while let Some(b) = auth.types.by_oid(bottom).and_then(|b| b.domain()) {
                        bottom = b.base_oid;
                    }
                    let template = match auth.types.by_oid(bottom) {
                        Some(e) => RecordBatch::try_new(bool.schema(), enum_row(e)?)?,
                        None => match of_oid(bottom as u32) {
                            Some(row) => row,
                            None => continue,
                        },
                    };
                    let base_collation = (template.column_by_name("typcollation"))
                        .and_then(|c| ScalarValue::try_from_array(c, 0).ok())
                        .and_then(|v| v.cast_to(&DataType::Int64).ok())
                        .and_then(|v| match v {
                            ScalarValue::Int64(v) => v,
                            _ => None,
                        })
                        .unwrap_or(0);
                    let collation = match d.collation.as_deref() {
                        Some("C") => 950,
                        Some("POSIX") => 951,
                        Some(_) => 100,
                        None => base_collation,
                    };
                    let ndims = match &d.ty {
                        crate::types::PgType::Array(_, n) if d.base_oid == bottom => *n as i64,
                        _ => 0,
                    };
                    let default = d.default.as_deref().map(crate::domains::default_shown);
                    let row = Self::row(
                        &template,
                        &[
                            ("oid", int(t.oid)),
                            ("typname", text(&t.name)),
                            ("typnamespace", int(crate::privileges::PUBLIC_SCHEMA)),
                            ("typowner", int(object.owner)),
                            ("typtype", text("d")),
                            ("typispreferred", flag(false)),
                            ("typarray", int(t.array_oid)),
                            ("typrelid", int(0)),
                            ("typelem", int(0)),
                            ("typsubscript", int(0)),
                            ("typinput", int(2597)),
                            ("typreceive", int(2598)),
                            ("typmodin", int(0)),
                            ("typmodout", int(0)),
                            ("typbasetype", int(d.base_oid)),
                            ("typtypmod", int(i64::from(d.typmod))),
                            ("typnotnull", flag(d.not_null())),
                            ("typndims", int(ndims)),
                            ("typcollation", int(collation)),
                            ("typdefault", ScalarValue::Utf8(default.clone())),
                            ("typdefaultbin", ScalarValue::Utf8(default)),
                        ],
                    )?;
                    (row, collation)
                }
            };
            batches.push(common(own, bool.schema(), acl)?);
            // array_in, array_out, array_recv, array_send, array_typanalyze and
            // array_subscript_handler.
            let of_array = Self::row(
                array,
                &[
                    ("oid", int(t.array_oid)),
                    ("typname", text(&t.array_name)),
                    ("typnamespace", int(crate::privileges::PUBLIC_SCHEMA)),
                    ("typowner", int(object.owner)),
                    ("typelem", int(t.oid)),
                    ("typcollation", int(collation)),
                    ("typalign", text(align(t))),
                ],
            )?;
            // TypeCreate gives an implicit array no typacl, and GRANT never sets one (measured
            // on Postgres 17): it uses its element's.
            batches.push(common(of_array, array.schema(), None)?);
        }
        Ok(batches)
    }

    /// `schema` with typacl a text[].
    fn acl_schema(schema: &SchemaRef) -> SchemaRef {
        let fields: Vec<FieldRef> = (schema.fields().iter())
            .map(|f| match f.name().as_str() {
                "typacl" => Arc::new(Field::new("typacl", text_list_type(), true)),
                _ => f.clone(),
            })
            .collect();
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
    }
}

#[async_trait]
impl TableProvider for Types {
    fn schema(&self) -> SchemaRef {
        Self::acl_schema(&self.types.schema())
    }

    fn table_type(&self) -> TableType {
        self.types.table_type()
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let mut batches = collect(
            self.types.scan(state, None, &[], None).await?,
            state.task_ctx(),
        )
        .await?;
        let of_oid = |oid: u32| {
            batches.iter().find_map(|batch| {
                let oids = batch
                    .column_by_name("oid")?
                    .as_primitive_opt::<Int32Type>()?;
                let row = oids.values().iter().position(|&o| o == oid as i32)?;
                Some(batch.slice(row, 1))
            })
        };
        let vector = of_oid(Type::BYTEA.oid());
        let users = match (of_oid(Type::BOOL.oid()), of_oid(Type::BOOL_ARRAY.oid())) {
            (Some(bool), Some(array)) => Self::user_rows(&bool, &array, &of_oid)?,
            _ => Vec::new(),
        };
        if let Some(bytea) = vector {
            let schema = bytea.schema();
            let mut arrays = bytea.columns().to_vec();
            for (i, field) in schema.fields().iter().enumerate() {
                // pgvector's functions (vector_in, …) have no pg_proc rows here (D47), so its
                // regproc columns name none rather than bytea's.
                if field.metadata().contains_key(REG_TYPE_KEY) {
                    arrays[i] = Arc::new(Int32Array::from(vec![0]));
                    continue;
                }
                let text = match field.name().as_str() {
                    "typname" => "vector",
                    "oid" | "typarray" if *field.data_type() == DataType::Int32 => {
                        let oid = if field.name() == "oid" {
                            crate::vector::OID as i32
                        } else {
                            0
                        };
                        arrays[i] = Arc::new(Int32Array::from(vec![oid]));
                        continue;
                    }
                    _ => continue,
                };
                if *field.data_type() == DataType::Utf8 {
                    arrays[i] = Arc::new(StringArray::from(vec![text]));
                }
            }
            batches.push(RecordBatch::try_new(schema, arrays)?);
        }
        let schema = self.schema();
        let acl = schema.index_of("typacl").ok();
        let mut batches = batches
            .into_iter()
            .map(|b| {
                let mut columns = b.columns().to_vec();
                if let Some(i) = acl {
                    columns[i] = new_null_array(&text_list_type(), b.num_rows());
                }
                RecordBatch::try_new(schema.clone(), columns)
            })
            .collect::<Result<Vec<_>, _>>()?;
        for b in users {
            batches.push(RecordBatch::try_new(schema.clone(), b.columns().to_vec())?);
        }
        Ok(MemorySourceConfig::try_new_exec(
            &[batches],
            self.schema(),
            projection.cloned(),
        )?)
    }
}

/// pg_enum: the labels of the user-defined enums (udt.rs), where the crate has none.
#[derive(Debug)]
struct Enums {
    labels: Arc<dyn TableProvider>,
}

#[async_trait]
impl TableProvider for Enums {
    fn schema(&self) -> SchemaRef {
        self.labels.schema()
    }

    fn table_type(&self) -> TableType {
        self.labels.table_type()
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let auth = crate::roles::current();
        let schema = self.schema();
        let mut batches = Vec::new();
        for t in auth.types.iter() {
            for label in t.labels() {
                let columns = (schema.fields().iter())
                    .map(|f| {
                        let value = match f.name().as_str() {
                            "oid" => ScalarValue::Int64(Some(label.oid)),
                            "enumtypid" => ScalarValue::Int64(Some(t.oid)),
                            "enumsortorder" => ScalarValue::Float32(Some(label.sortorder)),
                            "enumlabel" => ScalarValue::Utf8(Some(label.label.clone())),
                            _ => ScalarValue::Null,
                        };
                        value.cast_to(f.data_type())?.to_array_of_size(1)
                    })
                    .collect::<DfResult<Vec<_>>>()?;
                batches.push(RecordBatch::try_new(schema.clone(), columns)?);
            }
        }
        Ok(MemorySourceConfig::try_new_exec(
            &[batches],
            schema,
            projection.cloned(),
        )?)
    }
}

/// datafusion-pg-catalog's format_type, which names an oid it does not know `???`, and vector as
/// pgvector does: `vector(3)`, or `vector` without a modifier.
#[derive(Debug, PartialEq, Eq, Hash)]
struct FormatType {
    inner: ScalarUDF,
}

impl ScalarUDFImpl for FormatType {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        self.inner.return_type(arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let as_i64 = |a: &ArrayRef| datafusion::arrow::compute::cast(a, &DataType::Int64);
        let names = self.format(as_i64(&arrays[0])?, as_i64(&arrays[1])?)?;
        if scalar {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &names, 0,
            )?));
        }
        Ok(ColumnarValue::Array(Arc::new(names)))
    }
}

/// format_type_be: each of `oids` named without a type modifier.
pub(crate) fn format_type_be(oids: &[i64]) -> DfResult<Vec<String>> {
    let format = FormatType {
        inner: create_format_type_udf(),
    };
    let typmods = new_null_array(&DataType::Int64, oids.len());
    let names = format.format(Arc::new(Int64Array::from(oids.to_vec())), typmods)?;
    Ok((names.iter())
        .map(|name| name.unwrap_or_default().to_owned())
        .collect())
}

impl FormatType {
    /// The names of the types `oids` (Int64) of the modifiers `typmods` (Int64).
    fn format(&self, oids: ArrayRef, typmods: ArrayRef) -> DfResult<StringArray> {
        let rows = oids.len();
        let field = |name: &str, ty: DataType| Arc::new(Field::new(name, ty, true));
        let formatted = self
            .inner
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(oids.clone()),
                    ColumnarValue::Array(typmods.clone()),
                ],
                arg_fields: vec![
                    field("oid", DataType::Int64),
                    field("typmod", DataType::Int64),
                ],
                number_rows: rows,
                return_field: field("format_type", DataType::Utf8),
                config_options: Arc::new(Default::default()),
            })?
            .into_array(rows)?;
        let (oids, typmods) = (
            oids.as_primitive::<Int64Type>(),
            typmods.as_primitive::<Int64Type>(),
        );
        let formatted = formatted.as_string::<i32>();
        let builtins = crate::describe::builtins()?;
        let names: StringArray = (0..formatted.len())
            .map(|row| {
                let typmod = typmods.is_valid(row).then(|| typmods.value(row));
                // No type's, as format_type_extended names it.
                if oids.is_valid(row) && oids.value(row) == 0 {
                    return Some("-".to_owned());
                }
                if oids.is_valid(row) && oids.value(row) == i64::from(crate::vector::OID) {
                    return Some(match typmod {
                        Some(dims) if dims > 0 => format!("vector({dims})"),
                        _ => "vector".to_owned(),
                    });
                }
                // numeric(p,s), its scale even when 0, which datafusion-pg-catalog leaves out, and
                // in arrays, where it gives no precision.
                let numeric = [Type::NUMERIC.oid(), Type::NUMERIC_ARRAY.oid()].map(i64::from);
                if oids.is_valid(row)
                    && numeric.contains(&oids.value(row))
                    && let Some(typmod) = typmod.filter(|&m| m >= 4)
                {
                    let (precision, scale) = ((typmod - 4) >> 16, (typmod - 4) & 0xffff);
                    let array = if oids.value(row) == numeric[1] {
                        "[]"
                    } else {
                        ""
                    };
                    return Some(format!("numeric({precision},{scale}){array}"));
                }
                // bpchar of the typmod -1, which is not character, char(1) (format_type_extended),
                // and its array.
                let bpchar = [Type::BPCHAR.oid(), Type::BPCHAR_ARRAY.oid()].map(i64::from);
                if oids.is_valid(row)
                    && bpchar.contains(&oids.value(row))
                    && typmod.is_some_and(|m| m < 0)
                {
                    let array = if oids.value(row) == bpchar[1] {
                        "[]"
                    } else {
                        ""
                    };
                    return Some(format!("bpchar{array}"));
                }
                // varchar(n)[] and char(n)[], whose length datafusion-pg-catalog leaves out.
                let strings = [Type::VARCHAR_ARRAY, Type::BPCHAR_ARRAY].map(|t| i64::from(t.oid()));
                if oids.is_valid(row)
                    && strings.contains(&oids.value(row))
                    && let Some(typmod) = typmod.filter(|&m| m > 4)
                {
                    let name = if oids.value(row) == strings[0] {
                        "character varying"
                    } else {
                        "character"
                    };
                    return Some(format!("{name}({})[]", typmod - 4));
                }
                // bit of the typmod -1, which is not bit, bit(1): quoted, as format_type_extended
                // reports it.
                if oids.is_valid(row)
                    && oids.value(row) == i64::from(Type::BIT.oid())
                    && typmod.is_some_and(|m| m < 0)
                {
                    return Some("\"bit\"".to_owned());
                }
                // bit(n)[] and varbit(n)[], which datafusion-pg-catalog names by typname and no
                // length.
                let bits = [Type::BIT_ARRAY, Type::VARBIT_ARRAY].map(|t| i64::from(t.oid()));
                if oids.is_valid(row) && bits.contains(&oids.value(row)) {
                    let name = if oids.value(row) == bits[0] {
                        "bit"
                    } else {
                        "bit varying"
                    };
                    return Some(match typmod.filter(|&m| m > 0) {
                        Some(len) => format!("{name}({len})[]"),
                        None => format!("{name}[]"),
                    });
                }
                // interval's fields and precision, which datafusion-pg-catalog leaves out, and its
                // array, which it does not know.
                let interval = [Type::INTERVAL, Type::INTERVAL_ARRAY].map(|t| i64::from(t.oid()));
                if oids.is_valid(row) && interval.contains(&oids.value(row)) {
                    let array = if oids.value(row) == interval[1] {
                        "[]"
                    } else {
                        ""
                    };
                    let Some(typmod) = typmod.filter(|&m| m >= 0) else {
                        return Some(format!("interval{array}"));
                    };
                    let fields = interval_fields(typmod)
                        .map_or(String::new(), |f| format!(" {}", f.to_lowercase()));
                    return Some(match typmod & 0xffff {
                        0xffff => format!("interval{fields}{array}"),
                        precision => format!("interval{fields}({precision}){array}"),
                    });
                }
                // The arrays of time, timetz, timestamp and timestamptz of a precision, which
                // datafusion-pg-catalog names without it: `time(3) with time zone[]`.
                if oids.is_valid(row)
                    && let Some(typmod) = typmod.filter(|&m| m >= 0)
                    && let Some(ty) = u32::try_from(oids.value(row)).ok().and_then(Type::from_oid)
                    && let tokio_postgres::types::Kind::Array(element) = ty.kind()
                    && let Some((name, zone)) = match *element {
                        Type::TIME => Some(("time", "without")),
                        Type::TIMETZ => Some(("time", "with")),
                        Type::TIMESTAMP => Some(("timestamp", "without")),
                        Type::TIMESTAMPTZ => Some(("timestamp", "with")),
                        _ => None,
                    }
                {
                    return Some(format!("{name}({typmod}) {zone} time zone[]"));
                }
                // A type datafusion-pg-catalog does not know, which it names `oid(N)`: by its
                // pg_type row (name[], int2vector, "any", the catalogs' row types), `???` for no
                // type.
                if oids.is_valid(row)
                    && formatted.is_valid(row)
                    && formatted.value(row).starts_with("oid(")
                {
                    if let Some(name) = user_type_name(oids.value(row)) {
                        return Some(name);
                    }
                    return Some(
                        crate::describe::type_name(builtins, oids.value(row), typmod)
                            .unwrap_or_else(|| "???".to_owned()),
                    );
                }
                formatted
                    .is_valid(row)
                    .then(|| formatted.value(row).to_owned())
            })
            .collect();
        Ok(names)
    }
}

/// The fields an interval's `typmod` restricts it to (intervaltypmodout), as information_schema
/// names them: `DAY TO SECOND`; None for all of them.
pub fn interval_fields(typmod: i64) -> Option<&'static str> {
    use crate::datetime::field::*;
    Some(match (typmod >> 16) & ALL {
        YEAR => "YEAR",
        MONTH => "MONTH",
        DAY => "DAY",
        HOUR => "HOUR",
        MINUTE => "MINUTE",
        SECOND => "SECOND",
        r if r == YEAR | MONTH => "YEAR TO MONTH",
        r if r == DAY | HOUR => "DAY TO HOUR",
        r if r == DAY | HOUR | MINUTE => "DAY TO MINUTE",
        r if r == DAY | HOUR | MINUTE | SECOND => "DAY TO SECOND",
        r if r == HOUR | MINUTE => "HOUR TO MINUTE",
        r if r == HOUR | MINUTE | SECOND => "HOUR TO SECOND",
        r if r == MINUTE | SECOND => "MINUTE TO SECOND",
        _ => return None,
    })
}

/// current_schemas(include_implicit): search_path's schemas, a name[]. strata's search_path is
/// public, whatever SET accepted as meaning it (settings.rs); with the implicit ones, pg_catalog
/// first, as Postgres searches it. The crate's gives public, information_schema and pg_catalog, a
/// text[], of its first row's argument for every row.
#[derive(Debug, PartialEq, Eq, Hash)]
struct CurrentSchemas {
    signature: Signature,
}

impl ScalarUDFImpl for CurrentSchemas {
    fn name(&self) -> &str {
        "current_schemas"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::List(Arc::new(Field::new_list_field(
            DataType::Utf8,
            true,
        ))))
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> DfResult<FieldRef> {
        let list = DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)));
        Ok(Arc::new(crate::pgtypes::mark(
            Field::new(self.name(), list, true),
            crate::types::PgType::Array(crate::types::Element::Name, 1),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        use datafusion::arrow::array::{ListBuilder, StringBuilder};
        let rows = args.number_rows;
        let implicit = args.args[0].to_array(rows)?;
        let implicit = implicit.as_boolean();
        let mut schemas = ListBuilder::new(StringBuilder::new());
        for row in 0..rows {
            if implicit.is_null(row) {
                schemas.append_null();
                continue;
            }
            if implicit.value(row) {
                schemas.values().append_value("pg_catalog");
            }
            schemas.values().append_value("public");
            schemas.append(true);
        }
        Ok(ColumnarValue::Array(Arc::new(schemas.finish())))
    }
}

/// pg_typeof: the argument's type, a regtype as Postgres returns it, of the type the client is
/// told (server.rs pg_type): its oid, marked as to_regtype's is, so that it prints its name
/// (relations.rs) and casts to oid, compares with other regtypes and goes to format_type as one.
#[derive(Debug, PartialEq, Eq, Hash)]
struct TypeOf {
    signature: Signature,
}

fn type_of_field() -> FieldRef {
    let field =
        datafusion_pg_catalog::pg_catalog::oid_field::oid_field("pg_typeof", "regtype", true);
    let mut metadata = field.metadata().clone();
    metadata.insert(REG_TYPE_KEY.to_owned(), "regtype".to_owned());
    Arc::new(field.with_metadata(metadata))
}

/// pg_typeof of an unknown literal or a NULL, which the argument's Arrow type would make a text:
/// Postgres's `unknown`.
pub(crate) fn type_of_unknown() -> Expr {
    Expr::Literal(
        ScalarValue::Int32(Some(Type::UNKNOWN.oid() as i32)),
        Some(datafusion::common::metadata::FieldMetadata::new_from_field(
            &type_of_field(),
        )),
    )
}

impl ScalarUDFImpl for TypeOf {
    fn name(&self) -> &str {
        "pg_typeof"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Int32)
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(type_of_field())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let field = &args.arg_fields[0];
        if let Some(oid) = crate::domains::of_field(field) {
            return Ok(ColumnarValue::Scalar(ScalarValue::Int32(Some(oid as i32))));
        }
        // An oid alias cast (`::regclass`) is an oid marked as of its type. A catalog column marked
        // only with the kind it resolves names as (atttypid) is an oid. Its array (`::regclass[]`)
        // has those marks on its item: Postgres's one array type of any dimensions.
        let mut element = field.as_ref();
        while let DataType::List(item) = element.data_type() {
            element = item;
        }
        let alias = (*element.data_type() == DataType::Int32)
            .then(|| element.metadata().get(REG_TYPE_KEY))
            .flatten();
        let oid = match alias {
            Some(kind) => {
                let name = match std::ptr::eq(element, field.as_ref()) {
                    true => kind.clone(),
                    false => format!("{kind}[]"),
                };
                element_oid("regtype", &name)
                    .expect("regtype is an alias")
                    .map_err(|e| DataFusionError::External(Box::new(e)))?
            }
            None => match crate::server::pg_type(field) {
                Some(ty) => ty.oid(),
                None => arrow_pg::datatypes::field_into_pg_type(field)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?
                    .oid(),
            },
        };
        Ok(ColumnarValue::Scalar(ScalarValue::Int32(Some(oid as i32))))
    }
}

/// format_type's name for `ty`: `integer`, `double precision`, `text[]`.
pub(crate) fn type_display(ty: &Type) -> String {
    if let tokio_postgres::types::Kind::Array(element) = ty.kind() {
        return format!("{}[]", type_display(element));
    }
    match *ty {
        Type::INT2 => "smallint",
        Type::INT4 => "integer",
        Type::INT8 => "bigint",
        Type::FLOAT4 => "real",
        Type::FLOAT8 => "double precision",
        Type::BOOL => "boolean",
        Type::VARCHAR => "character varying",
        Type::BPCHAR => "character",
        Type::TIMESTAMP => "timestamp without time zone",
        Type::TIMESTAMPTZ => "timestamp with time zone",
        Type::TIME => "time without time zone",
        Type::TIMETZ => "time with time zone",
        Type::CHAR => "\"char\"",
        // A reserved word: format_type quotes it.
        Type::ANY => "\"any\"",
        Type::VARBIT => "bit varying",
        _ => ty.name(),
    }
    .to_owned()
}

/// pg_sleep: waits without holding a thread, and stops when the query does (a cancel request,
/// statement_timeout), as the future is dropped. Postgres returns void, which prints as nothing.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Sleep {
    signature: Signature,
}

impl ScalarUDFImpl for Sleep {
    fn name(&self) -> &str {
        "pg_sleep"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(marked(self.name(), VOID))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        Err(DataFusionError::Internal(
            "pg_sleep runs as an async function".to_owned(),
        ))
    }
}

#[async_trait]
impl AsyncScalarUDFImpl for Sleep {
    async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let rows = args.number_rows;
        let seconds = args.args[0].to_array(rows)?;
        let seconds = seconds.as_primitive::<datafusion::arrow::datatypes::Float64Type>();
        // Once a row, as Postgres calls it.
        for s in seconds.iter().flatten().filter(|s| *s > 0.0) {
            tokio::time::sleep(std::time::Duration::from_secs_f64(s.min(1e9))).await;
        }
        Ok(ColumnarValue::Array(Arc::new(StringArray::from(vec![
            "";
            rows
        ]))))
    }
}

/// pg_size_pretty of a bigint or a numeric, as Postgres's: bytes below 10 kB, then each unit
/// below 20 of the next, rounded half away from zero; truncated in between.
#[derive(Debug, PartialEq, Eq, Hash)]
struct SizePretty {
    signature: Signature,
}

/// pg_size_pretty of `value` × 10^-`scale`.
fn size_pretty(value: i128, scale: u32) -> String {
    const UNITS: [(&str, i128, bool, u32); 6] = [
        ("bytes", 10 * 1024, false, 0),
        ("kB", 20 * 1024 - 1, true, 10),
        ("MB", 20 * 1024 - 1, true, 20),
        ("GB", 20 * 1024 - 1, true, 30),
        ("TB", 20 * 1024 - 1, true, 40),
        ("PB", 20 * 1024 - 1, true, 50),
    ];
    let (mut size, mut scale) = (value, scale);
    for (i, (name, limit, round, bits)) in UNITS.iter().enumerate() {
        let factor = 10i128.pow(scale);
        if i == UNITS.len() - 1 || size.abs() < limit * factor {
            if *round {
                size = (size + if size < 0 { -1 } else { 1 }) / 2;
            }
            if scale == 0 {
                return format!("{size} {name}");
            }
            // Only bytes keep a fraction: a numeric prints as it is.
            let (whole, fraction) = (size / factor, (size % factor).abs());
            let sign = if size < 0 && whole == 0 { "-" } else { "" };
            return format!(
                "{sign}{whole}.{fraction:0width$} {name}",
                width = scale as usize
            );
        }
        let (next_round, next_bits) = (UNITS[i + 1].2, UNITS[i + 1].3);
        let shift = next_bits - bits - u32::from(next_round) + u32::from(*round);
        // Postgres divides, truncating toward zero, so negative sizes round as positive ones.
        size /= (1i128 << shift) * factor;
        scale = 0;
    }
    unreachable!("the last unit takes any size")
}

impl ScalarUDFImpl for SizePretty {
    fn name(&self) -> &str {
        "pg_size_pretty"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let rows = args.number_rows;
        let values = args.args[0].to_array(rows)?;
        let names: StringArray = match values.data_type() {
            DataType::Decimal128(_, scale) => {
                let scale = u32::try_from(*scale).unwrap_or(0);
                (values
                    .as_primitive::<datafusion::arrow::datatypes::Decimal128Type>()
                    .iter())
                .map(|v| v.map(|v| size_pretty(v, scale)))
                .collect()
            }
            t if t.is_integer() || *t == DataType::Null => {
                let values = datafusion::arrow::compute::cast(&values, &DataType::Int64)?;
                (values.as_primitive::<Int64Type>().iter())
                    .map(|v| v.map(|v| size_pretty(i128::from(v), 0)))
                    .collect()
            }
            // A numeric's exact text (numeric.rs): a literal, or one wider than Decimal128's.
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => {
                let values = datafusion::arrow::compute::cast(&values, &DataType::Utf8)?;
                (values.as_string::<i32>().iter())
                    .map(|v| {
                        v.map(|v| {
                            let (whole, fraction) =
                                v.trim().split_once('.').unwrap_or((v.trim(), ""));
                            let digits = format!("{whole}{fraction}");
                            match digits.parse::<i128>() {
                                Ok(value) => Ok(size_pretty(value, fraction.len() as u32)),
                                Err(_) => Err(DataFusionError::External(Box::new(
                                    crate::server::Refusal::new(
                                        "22P02",
                                        format!("invalid input syntax for type numeric: \"{v}\""),
                                    ),
                                ))),
                            }
                        })
                        .transpose()
                    })
                    .collect::<DfResult<StringArray>>()?
            }
            t => {
                return Err(DataFusionError::Plan(format!(
                    "function pg_size_pretty({t}) does not exist"
                )));
            }
        };
        Ok(ColumnarValue::Array(Arc::new(names)))
    }
}

/// col_description and the like: NULL, as strata has no COMMENT ON, nor triggers.
#[derive(Debug, PartialEq, Eq, Hash)]
struct NoComment {
    name: &'static str,
    signature: Signature,
}

impl ScalarUDFImpl for NoComment {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)))
    }
}

/// datafusion-pg-catalog's pg_get_expr (its signatures: psql passes a third, pretty argument),
/// giving back the expression's text: strata keeps a DEFAULT as SQL, not a node tree.
#[derive(Debug, PartialEq, Eq, Hash)]
struct GetExpr {
    inner: Arc<ScalarUDF>,
}

impl ScalarUDFImpl for GetExpr {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        Ok(args.args[0].clone())
    }
}

static COMPATIBLE: LazyLock<PostgresCompatibilityParser> =
    LazyLock::new(PostgresCompatibilityParser::new);

/// Parses `sql` with the Postgres dialect (ddl::parse, which also reads CREATE REFERENCE TABLE). A
/// string that is one statement reading the catalog goes through datafusion-pg-catalog's parser
/// instead, which rewrites what client catalog queries
/// use and DataFusion lacks: `OPERATOR(pg_catalog.~)`, `'t'::regclass`, COLLATE, whole psql
/// queries it replaces. Only those: its rewrites would change what other queries mean, e.g. a
/// subquery DataFusion cannot plan becomes NULL, and COLLATE disappears.
pub fn parse(sql: &str) -> anyhow::Result<Vec<Statement>> {
    let unicode = crate::literals::unicode_escapes(sql)?;
    let sql = unicode.as_deref().unwrap_or(sql);
    let (blanked, spreads) = variadic_arrays(sql)?;
    let sql = blanked.as_deref().unwrap_or(sql);
    // What follows rewrites only a statement that does.
    let reads = reads_catalog(sql);
    let lifted = reads.then(|| lift_lookups(sql)).flatten();
    let sql = lifted.as_deref().unwrap_or(sql);
    let resolved = match reads && reads_catalog(sql) {
        true => regclass_literals(sql)?,
        false => None,
    };
    let sql = resolved.as_deref().unwrap_or(sql);
    let arrays = (reads && reads_catalog(sql))
        .then(|| array_literal_casts(sql))
        .flatten();
    let sql = arrays.as_deref().unwrap_or(sql);
    if reads && reads_catalog(sql) {
        known_collations(sql)?;
    }
    let mut statements = match (reads && reads_catalog(sql)).then(|| COMPATIBLE.parse(sql)) {
        // Role statements are ddl::parse's (roles.rs), `pg_` names among their roles or not.
        Some(Ok(mut statements)) if statements.len() == 1 && !role_statement(&statements[0]) => {
            // Where it rewrote nothing, the plain parse's, whose spans are the text's: its
            // parser reads a text of its own, and an error would lose its place (`LINE 1:`).
            if let Ok(plain) = crate::ddl::parse(sql)
                && plain == statements
            {
                statements = plain;
            }
            qualify_catalog_calls(sql, &mut statements);
            statements
        }
        _ => crate::ddl::parse(sql)?,
    };
    if reads && reads_catalog(sql) {
        array_subqueries(&mut statements);
        empty_subqueries(&mut statements);
        qualify_added(&mut statements);
    }
    spread_variadic(&mut statements, &spreads)?;
    crate::types::exact_number_literals(&mut statements);
    crate::types::array_casts(&mut statements);
    crate::literals::national(&mut statements);
    star_alone(sql, &statements)?;
    Ok(statements)
}

/// Where a call's last argument is `VARIADIC ARRAY[...]`: from its `[` to its `]`.
type Spread = (Location, Location);

/// `sql` with each VARIADIC that Postgres reads as one blanked, which sqlparser reads none of,
/// and the arrays that `spread_variadic` then makes the call's arguments: of a function with a
/// VARIADIC parameter, the last argument's ARRAY[...] of its elements. The word becomes spaces,
/// so that every place in the statement stays where it was written. Of a function without one,
/// the array is the argument, which no function takes (`function abs(integer[]) does not
/// exist`). Where Postgres's grammar has no VARIADIC (greatest's) or no argument after it, a
/// syntax error; a VARIADIC of another array (a column, a cast, `ARRAY[[1], [2]]`) refused as
/// unsupported.
fn variadic_arrays(sql: &str) -> Result<(Option<String>, Vec<Spread>), ParserError> {
    use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};

    let Ok(tokens) = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize_with_location() else {
        return Ok((None, vec![]));
    };
    let tokens: Vec<_> = (tokens.into_iter())
        .filter(|t| !matches!(t.token, Token::Whitespace(_)))
        .collect();
    let word = |k: usize, value: &str| {
        matches!(tokens.get(k).map(|t| &t.token),
            Some(Token::Word(w)) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(value))
    };
    let is = |k: usize, token: Token| tokens.get(k).is_some_and(|t| t.token == token);
    let syntax = |k: usize| {
        let at = tokens[k].span.start;
        ParserError::ParserError(format!(
            "Expected: an expression, found: {} at Line: {}, Column: {}",
            tokens[k].token, at.line, at.column
        ))
    };
    // The index of the bracket or parenthesis closing the one at `open`.
    let closing = |open: usize| {
        let mut depth = 0;
        (open + 1..tokens.len()).find(|&i| {
            match tokens[i].token {
                Token::LParen | Token::LBracket => depth += 1,
                Token::RParen | Token::RBracket if depth == 0 => return true,
                Token::RParen | Token::RBracket => depth -= 1,
                _ => {}
            }
            false
        })
    };
    let mut blanks = Vec::new();
    let mut spreads = Vec::new();
    for k in (1..tokens.len()).filter(|&k| word(k, "variadic")) {
        if !(is(k - 1, Token::LParen) || is(k - 1, Token::Comma)) {
            continue;
        }
        // The call's `(`, and its name before it.
        let mut depth = 0;
        let Some(open) = (0..k).rev().find(|&i| {
            match tokens[i].token {
                Token::RParen | Token::RBracket => depth += 1,
                Token::LParen | Token::LBracket if depth == 0 => return true,
                Token::LParen | Token::LBracket => depth -= 1,
                _ => {}
            }
            false
        }) else {
            continue;
        };
        // A routine's parameter list (`CREATE FUNCTION f(VARIADIC a int[])`), not a call.
        let mut before = open;
        while before > 0 && matches!(tokens[before - 1].token, Token::Word(_) | Token::Period) {
            before -= 1;
        }
        if (before..open).any(|i| {
            ["function", "procedure", "aggregate"]
                .iter()
                .any(|w| word(i, w))
        }) {
            continue;
        }
        let name = match open.checked_sub(1).map(|i| &tokens[i].token) {
            Some(Token::Word(w)) if is(open, Token::LParen) && w.quote_style.is_none() => {
                w.value.to_lowercase()
            }
            Some(Token::Word(w)) if is(open, Token::LParen) => w.value.clone(),
            _ => return Err(syntax(k)),
        };
        if !crate::procs::named(&name) {
            return Err(syntax(k));
        }
        // The argument's end: the call's `)`, or a comma, where Postgres's grammar has none.
        let mut depth = 0;
        let Some(end) = (k + 1..tokens.len()).find(|&i| {
            match tokens[i].token {
                Token::LParen | Token::LBracket => depth += 1,
                Token::RParen if depth == 0 => return true,
                Token::Comma if depth == 0 => return true,
                Token::RParen | Token::RBracket => depth -= 1,
                _ => {}
            }
            false
        }) else {
            continue;
        };
        if is(end, Token::Comma) {
            return Err(syntax(end));
        }
        blanks.push((tokens[k].span.start, tokens[k].span.end));
        if !crate::procs::variadic(&name) {
            continue;
        }
        let spread = (word(k + 1, "array") && is(k + 2, Token::LBracket))
            .then(|| closing(k + 2))
            .flatten()
            .filter(|&close| close + 1 == end && close > k + 3 && !is(k + 3, Token::LBracket));
        let Some(close) = spread else {
            return Err(crate::roles::positioned_error(
                "0A000",
                "VARIADIC of an array other than an ARRAY[...] of its elements is not supported",
                None,
                tokens[k].span.start,
            ));
        };
        spreads.push((tokens[k + 2].span.start, tokens[close].span.end));
    }
    if blanks.is_empty() {
        return Ok((None, spreads));
    }
    // Each line's first character's index.
    let mut lines = vec![0];
    let mut chars: Vec<char> = sql.chars().collect();
    lines.extend((chars.iter().enumerate()).filter_map(|(i, &c)| (c == '\n').then_some(i + 1)));
    let index = |at: Location| lines[at.line as usize - 1] + at.column as usize - 1;
    for (start, end) in blanks {
        chars[index(start)..index(end)].fill(' ');
    }
    Ok((Some(chars.into_iter().collect()), spreads))
}

/// Each array of `spreads` (variadic_arrays) as its elements, the last arguments of its call, of
/// the array's type: `(ARRAY[a, b])[1], (ARRAY[a, b])[2]`, as Postgres passes a VARIADIC array's
/// elements of its common type (`concat(VARIADIC ARRAY[true, 'yes'])` is `tt`).
fn spread_variadic(statements: &mut [Statement], spreads: &[Spread]) -> Result<(), ParserError> {
    use datafusion::sql::sqlparser::ast::{
        AccessExpr, Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments, Spanned,
        Subscript, Value, VisitMut, VisitorMut,
    };
    use std::ops::ControlFlow;

    struct Spreader<'a>(&'a [Spread], usize);
    impl VisitorMut for Spreader<'_> {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<()> {
            let place = |l: Location| (l.line, l.column);
            if let SqlExpr::Function(f) = expr
                && let FunctionArguments::List(list) = &mut f.args
                && let Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(SqlExpr::Array(array)))) =
                    list.args.last()
                && self.0.iter().any(|(open, close)| {
                    let span = array.span();
                    place(*open) <= place(span.start) && place(span.end) <= place(*close)
                })
            {
                let array = array.clone();
                list.args.pop();
                for i in 1..=array.elem.len() {
                    let index = SqlExpr::value(Value::Number(i.to_string(), false));
                    list.args.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(
                        SqlExpr::CompoundFieldAccess {
                            root: Box::new(SqlExpr::Nested(Box::new(SqlExpr::Array(
                                array.clone(),
                            )))),
                            access_chain: vec![AccessExpr::Subscript(Subscript::Index { index })],
                        },
                    )));
                }
                self.1 += 1;
            }
            ControlFlow::Continue(())
        }
    }
    if spreads.is_empty() {
        return Ok(());
    }
    let mut spreader = Spreader(spreads, 0);
    for statement in statements.iter_mut() {
        let _ = statement.visit(&mut spreader);
    }
    // An array not found (a catalog query's parser read a text of its own) would be passed whole.
    match spreader.1 == spreads.len() {
        true => Ok(()),
        false => Err(crate::roles::positioned_error(
            "0A000",
            "VARIADIC in this statement is not supported",
            None,
            spreads[0].0,
        )),
    }
}

/// `*` as a call's argument with others, which Postgres's grammar refuses where it reads past
/// it: at the comma after a first `*` (`count(*, 1)`), at a later `*` (`count(i, *)`). sqlparser
/// reads both.
fn star_alone(sql: &str, statements: &[Statement]) -> Result<(), ParserError> {
    use datafusion::sql::sqlparser::ast::{
        Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments, Spanned,
        visit_expressions,
    };
    use std::ops::ControlFlow;

    let star = |a: &FunctionArg| {
        matches!(
            a,
            FunctionArg::Unnamed(FunctionArgExpr::Wildcard | FunctionArgExpr::QualifiedWildcard(_))
        )
    };
    let refused = statements.iter().try_for_each(|s| {
        visit_expressions(s, |e| match e {
            SqlExpr::Function(f)
                if let FunctionArguments::List(list) = &f.args
                    && list.args.len() > 1
                    && let Some(k) = list.args.iter().position(star) =>
            {
                ControlFlow::Break(match k {
                    // The comma before the second argument.
                    0 => (list.args[1].span().start, ','),
                    // The star after the argument before it.
                    k => (list.args[k - 1].span().end, '*'),
                })
            }
            _ => ControlFlow::Continue(()),
        })
    });
    let ControlFlow::Break((place, token)) = refused else {
        return Ok(());
    };
    let line: Vec<char> = (sql.split('\n'))
        .nth(place.line.saturating_sub(1) as usize)
        .unwrap_or_default()
        .chars()
        .collect();
    let from = place.column.saturating_sub(1) as usize;
    let found = match token {
        ',' => (0..from.min(line.len())).rev().find(|&i| line[i] == ','),
        _ => (from..line.len()).find(|&i| line[i] == '*'),
    };
    let column = found.map_or(place.column, |i| i as u64 + 1);
    Err(ParserError::ParserError(format!(
        "Expected: ), found: {token} at Line: {}, Column: {column}",
        place.line
    )))
}

/// The calls `sql` qualifies by pg_catalog qualified again, where the crate's parser dropped it
/// (StripCallableQualifier) with the names' places: the planner resolves them by their name and
/// reports them as written, `function pg_catalog.length(integer) does not exist` at the
/// qualifier, as Postgres does; a function's in FROM too (series.rs one_row). The crate's calls
/// are told by their names, the k-th of a name being the k-th written, where its rules left as
/// many as were written.
fn qualify_catalog_calls(sql: &str, statements: &mut [Statement]) {
    use datafusion::sql::sqlparser::ast::ObjectNamePart;

    let last = |parts: &[ObjectNamePart]| {
        parts
            .last()
            .and_then(ObjectNamePart::as_ident)
            .map(|i| i.value.to_lowercase())
    };
    let Ok(mut written) = crate::ddl::parse(sql) else {
        return;
    };
    let mut calls: HashMap<String, Vec<Vec<ObjectNamePart>>> = HashMap::new();
    for statement in &mut written {
        call_names(statement, |name| {
            if let Some(last) = last(&name.0) {
                calls.entry(last).or_default().push(name.0.clone());
            }
        });
    }
    let qualified = |parts: &Vec<ObjectNamePart>| {
        matches!(&parts[..], [ObjectNamePart::Identifier(schema), _]
            if schema.quote_style.is_none() && schema.value.eq_ignore_ascii_case("pg_catalog"))
    };
    if !calls.values().flatten().any(qualified) {
        return;
    }
    let mut seen: HashMap<String, usize> = HashMap::new();
    for statement in &mut *statements {
        call_names(statement, |name| {
            if let Some(last) = last(&name.0) {
                *seen.entry(last).or_default() += 1;
            }
        });
    }
    let mut next: HashMap<String, usize> = HashMap::new();
    for statement in statements {
        call_names(statement, |name| {
            if let Some(last) = last(&name.0)
                && let Some(written) = calls.get(&last)
                && seen.get(&last) == Some(&written.len())
            {
                let k = next.entry(last).or_default();
                if qualified(&written[*k]) {
                    name.0 = written[*k].clone();
                }
                *k += 1;
            }
        });
    }
}

/// The name of each call in `statement`, in an expression or in FROM, in the order written.
fn call_names(
    statement: &mut Statement,
    each: impl FnMut(&mut datafusion::sql::sqlparser::ast::ObjectName),
) {
    use datafusion::sql::sqlparser::ast::{
        Expr as SqlExpr, ObjectName, TableFactor, VisitMut, VisitorMut,
    };
    use std::ops::ControlFlow;

    struct Names<F>(F);
    impl<F: FnMut(&mut ObjectName)> VisitorMut for Names<F> {
        type Break = ();
        fn pre_visit_expr(&mut self, e: &mut SqlExpr) -> ControlFlow<()> {
            if let SqlExpr::Function(f) = e {
                (self.0)(&mut f.name);
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
            if let TableFactor::Table {
                name,
                args: Some(_),
                ..
            }
            | TableFactor::Function { name, .. } = factor
            {
                (self.0)(name);
            }
            ControlFlow::Continue(())
        }
    }
    let _ = statement.visit(&mut Names(each));
}

/// What strata adds to pg_catalog (ADDED, sysrel.rs) in pg_catalog, as the crate's parser
/// qualifies the pg_catalog tables it has, which those are not among: Postgres's search_path
/// reads pg_catalog first.
fn qualify_added(statements: &mut [Statement]) {
    use datafusion::sql::sqlparser::ast::{Ident, ObjectNamePart, visit_relations_mut};
    use std::ops::ControlFlow;

    for statement in statements {
        let _ = visit_relations_mut(statement, |name| {
            if let [ObjectNamePart::Identifier(ident)] = &name.0[..]
                && ident.quote_style.is_none()
                && (ADDED
                    .iter()
                    .any(|added| ident.value.eq_ignore_ascii_case(added))
                    || crate::sysrel::kind(&ident.value).is_some())
            {
                name.0
                    .insert(0, ObjectNamePart::Identifier(Ident::new("pg_catalog")));
            }
            ControlFlow::<()>::Continue(())
        });
    }
}

fn role_statement(statement: &Statement) -> bool {
    use datafusion::sql::sqlparser::ast::ObjectType;
    matches!(
        statement,
        Statement::Grant(_)
            | Statement::Revoke(_)
            | Statement::CreateRole(_)
            | Statement::AlterRole { .. }
            | Statement::CreateUser(_)
            | Statement::AlterUser(_)
            | Statement::Drop {
                object_type: ObjectType::Role | ObjectType::User,
                ..
            }
    )
}

/// The oids of the names `regclass_literals` left to strata's function, in place of the calls:
/// a constant, as Postgres reads `'t'::regclass` when it plans. DataFusion runs no async function
/// within another, as the name `reg_names` puts over the cast would be.
pub async fn resolve_regclass(state: &crate::State, statement: &mut Statement) -> Result<()> {
    use datafusion::sql::sqlparser::ast::{
        Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments, Value, Visit, VisitMut,
        Visitor, VisitorMut,
    };
    use std::ops::ControlFlow;

    fn literal(expr: &SqlExpr) -> Option<&str> {
        let SqlExpr::Function(f) = expr else {
            return None;
        };
        if !f
            .name
            .to_string()
            .eq_ignore_ascii_case(crate::relations::REGCLASS_OID)
        {
            return None;
        }
        let FunctionArguments::List(list) = &f.args else {
            return None;
        };
        match list.args.as_slice() {
            [FunctionArg::Unnamed(FunctionArgExpr::Expr(SqlExpr::Value(v)))] => match &v.value {
                Value::SingleQuotedString(s) => Some(s),
                _ => None,
            },
            _ => None,
        }
    }
    struct Names(Vec<String>);
    impl Visitor for Names {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &SqlExpr) -> ControlFlow<()> {
            if let Some(name) = literal(expr) {
                self.0.push(name.to_owned());
            }
            ControlFlow::Continue(())
        }
    }
    let mut names = Names(Vec::new());
    let _ = Visit::visit(&*statement, &mut names);
    if names.0.is_empty() {
        return Ok(());
    }
    let relations = relations(&state.ctx)?;
    let wanted: Vec<Option<&str>> = names.0.iter().map(|n| Some(n.as_str())).collect();
    let oids = match relations.class_oids(&wanted).await {
        Ok(oids) => oids,
        // Postgres reads the literal as it parses the statement and points at the one it
        // refuses: which one, by reading them one at a time, on this path only.
        Err(e) => {
            for name in &names.0 {
                if let Err(DataFusionError::External(refused)) =
                    relations.class_oids(&[Some(name.as_str())]).await
                    && let Ok(refusal) = refused.downcast::<crate::server::Refusal>()
                {
                    return Err(refusal.literal(name).into());
                }
            }
            return Err(e.into());
        }
    };
    let resolved: HashMap<String, i64> = (names.0.iter().cloned())
        .zip(oids.into_iter().map(|o| o.unwrap_or_default()))
        .collect();
    struct Resolve(HashMap<String, i64>);
    impl VisitorMut for Resolve {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<()> {
            if let Some(oid) = literal(expr).and_then(|n| self.0.get(n)) {
                *expr = SqlExpr::Value(Value::Number(oid.to_string(), false).into());
            }
            ControlFlow::Continue(())
        }
    }
    let _ = statement.visit(&mut Resolve(resolved));
    Ok(())
}

/// The relations of `ctx`'s pg_catalog.
fn relations(ctx: &SessionContext) -> Result<Arc<Relations>> {
    let name = ctx
        .state()
        .config()
        .options()
        .catalog
        .default_catalog
        .clone();
    let catalog = ctx.catalog(&name).context("the default catalog")?;
    let schema = catalog.schema("pg_catalog").context("pg_catalog")?;
    let pg = schema
        .downcast_ref::<PgCatalog>()
        .context("pg_catalog is strata's")?;
    Ok(pg.relations.clone())
}

/// The collations of `sql`'s COLLATEs, which datafusion-pg-catalog's StripCollate drops from a
/// statement reading the catalog: one strata does not have is 42704 there too, at its COLLATE,
/// as resolution.rs strata_collate refuses it elsewhere.
fn known_collations(sql: &str) -> Result<()> {
    use datafusion::sql::sqlparser::ast::{Expr as SqlExpr, Spanned, visit_expressions};
    use std::ops::ControlFlow;

    use crate::server::{Point, Refusal};

    let Ok(statements) = crate::ddl::parse(sql) else {
        return Ok(());
    };
    let unknown = visit_expressions(&statements, |e| {
        let SqlExpr::Collate { collation, .. } = e else {
            return ControlFlow::Continue(());
        };
        let parts: Vec<String> = (collation.0.iter())
            .filter_map(|part| part.as_ident())
            .map(crate::table::normalized)
            .collect();
        let name = match parts.as_slice() {
            [schema, name] if schema == "pg_catalog" => name.clone(),
            _ => parts.join("."),
        };
        match crate::resolution::COLLATIONS.contains(&name.as_str()) {
            true => ControlFlow::Continue(()),
            false => {
                let at = collation.span().start;
                ControlFlow::Break(
                    Refusal::new(
                        "42704",
                        format!(
                            "collation \"{}\" for encoding \"UTF8\" does not exist",
                            parts.join(".")
                        ),
                    )
                    .at((at.line, at.column), Point::Before("collate".to_owned())),
                )
            }
        }
    });
    match unknown {
        ControlFlow::Break(refusal) => Err(refusal.into()),
        ControlFlow::Continue(()) => Ok(()),
    }
}

/// The reg* input functions' first reading: a text of digits only is the oid (regclassin's
/// `strspn(…, "0123456789") == strlen(…)`), read by oidin.
pub(crate) fn numeric_oid(text: &str) -> Option<Result<u32, crate::server::Refusal>> {
    (!text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()))
        .then(|| crate::types::oid_in(text))
}

/// The oid `text` names as an element of an array of `kind`, where it is read without a
/// query; None for a relation's name, which only strata's async lookup reads.
pub(crate) fn element_oid(kind: &str, text: &str) -> Option<Result<u32, crate::server::Refusal>> {
    if let Some(oid) = numeric_oid(text) {
        return Some(oid);
    }
    Some(match kind {
        "regtype" => regtype_oid(text)
            .or_else(|| user_regtype(text))
            .ok_or_else(|| {
                crate::server::Refusal::new("42704", format!("type \"{text}\" does not exist"))
            }),
        "regproc" => crate::describe::builtins()
            .map_err(|e| crate::server::Refusal::new("XX000", e.to_string()))
            .and_then(|b| b.regproc_oid(text))
            .map(|oid| oid as u32),
        // regrolein: `-` is no role.
        "regrole" if text == "-" => Ok(0),
        "regrole" => {
            let name = identifier(text);
            (crate::roles::current().role(&name))
                .map(|r| r.oid as u32)
                .ok_or_else(|| {
                    crate::server::Refusal::new("42704", format!("role \"{name}\" does not exist"))
                })
        }
        // regconfigin: a configuration's name, as to_tsvector reads one.
        "regconfig" => crate::tsparser::Config::oid_of_name(text).map(|oid| oid as u32),
        // regdictionaryin: a dictionary's name, as ts_lexize reads one.
        "regdictionary" => crate::tsparser::Dictionary::oid_of_name(text).map(|oid| oid as u32),
        "regnamespace" => {
            let name = identifier(text);
            match name.as_str() {
                "pg_catalog" => Ok(crate::relations::PG_CATALOG as u32),
                "public" => Ok(crate::relations::PUBLIC as u32),
                "information_schema" => Ok(crate::infoschema::namespace() as u32),
                _ => Err(crate::server::Refusal::new(
                    "3F000",
                    format!("schema \"{name}\" does not exist"),
                )),
            }
        }
        _ => return None,
    })
}

/// The name an identifier's text gives, downcased unless quoted (regnamespacein, regrolein).
fn identifier(text: &str) -> String {
    match text.strip_prefix('"').and_then(|t| t.strip_suffix('"')) {
        Some(quoted) => quoted.replace("\"\"", "\""),
        None => text.to_lowercase(),
    }
}

/// The name of reg_in's function of `kind`.
pub(crate) fn reg_in_name(kind: &str) -> String {
    format!("strata_{kind}_in")
}

/// Whether `name` is one of reg_in's functions.
pub(crate) fn is_reg_in(name: &str) -> bool {
    [
        "regtype",
        "regproc",
        "regnamespace",
        "regrole",
        "regconfig",
        "regdictionary",
    ]
    .iter()
    .any(|kind| name == reg_in_name(kind))
}

/// The input function of the alias type `kind` (regtypein, regprocin, regnamespacein) for a text
/// that is no literal (`typname::text::regtype`, `$1::regtype`): a literal's oid is read as the
/// query is parsed (regclass_literals). A relation's name needs the async lookup instead
/// (relations.rs ClassOid).
fn reg_in(kind: &'static str) -> ScalarUDF {
    create_udf(
        &reg_in_name(kind),
        vec![DataType::Utf8],
        DataType::Int32,
        Volatility::Stable,
        Arc::new(move |args| {
            let texts = args[0].to_array(1)?;
            let texts = datafusion::arrow::compute::cast(&texts, &DataType::Utf8)?;
            let oids = (texts.as_string::<i32>().iter())
                .map(|t| match t.map(|t| element_oid(kind, t)) {
                    None => Ok(None),
                    Some(Some(Ok(oid))) => Ok(Some(oid as i32)),
                    Some(Some(Err(refusal))) => Err(DataFusionError::External(Box::new(refusal))),
                    Some(None) => Err(DataFusionError::Internal(format!("no input of {kind}"))),
                })
                .collect::<DfResult<Int32Array>>()?;
            Ok(match &args[0] {
                ColumnarValue::Scalar(_) => {
                    ColumnarValue::Scalar(ScalarValue::try_from_array(&oids, 0)?)
                }
                ColumnarValue::Array(_) => ColumnarValue::Array(Arc::new(oids)),
            })
        }),
    )
}

/// to_regtype, to_regproc, to_regnamespace and to_regrole: the alias type's input of a text, NULL
/// where it fails, as Postgres's soft errors make it (no such name, a syntax the input refuses).
/// The result is the type's, so it prints a name (relations.rs RegText) and pg_typeof gives it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ToReg {
    name: String,
    kind: &'static str,
    signature: Signature,
}

impl ToReg {
    fn new(kind: &'static str) -> Self {
        Self {
            name: format!("to_{kind}"),
            kind,
            signature: Signature::exact(vec![DataType::Utf8], Volatility::Stable),
        }
    }
}

impl ScalarUDFImpl for ToReg {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Int32)
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> DfResult<FieldRef> {
        let field =
            datafusion_pg_catalog::pg_catalog::oid_field::oid_field(&self.name, self.kind, true);
        let mut metadata = field.metadata().clone();
        metadata.insert(REG_TYPE_KEY.to_owned(), self.kind.to_owned());
        Ok(Arc::new(field.with_metadata(metadata)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let texts = args.args[0].to_array(args.number_rows)?;
        let oids = (texts.as_string::<i32>().iter())
            .map(|t| match t.and_then(|t| element_oid(self.kind, t)) {
                Some(Ok(oid)) => Some(oid as i32),
                _ => None,
            })
            .collect::<Int32Array>();
        Ok(match &args.args[0] {
            ColumnarValue::Scalar(_) => {
                ColumnarValue::Scalar(ScalarValue::try_from_array(&oids, 0)?)
            }
            ColumnarValue::Array(_) => ColumnarValue::Array(Arc::new(oids)),
        })
    }
}

/// `'name'::regclass`, `'name'::regtype` and `'name'::regproc`, which datafusion-pg-catalog's
/// parser makes subqueries of pg_class, pg_type and pg_proc, oids that print as numbers, of names as stored only (not `"T"`, an
/// index, `integer` or `varchar(5)`): strata's function of a relation's name under the cast, and
/// a type's oid, which then print names as Postgres's do (relations.rs), the columns named as
/// the casts. A type of no such name is regtypein's 42704, at the literal. None: no such cast in
/// `sql`, one statement.
fn regclass_literals(sql: &str) -> Result<Option<String>> {
    use datafusion::sql::sqlparser::ast::{
        ArrayElemTypeDef, DataType as SqlType, Expr as SqlExpr, FunctionArg, FunctionArgExpr,
        FunctionArguments, Ident, ObjectNamePart, Value, VisitMut, VisitorMut,
    };
    use datafusion::sql::sqlparser::parser::Parser;
    use std::ops::ControlFlow;

    use crate::server::{Point, Refusal};

    /// The oid alias type `data_type` is, of those whose literals this reads.
    fn reg_kind(data_type: &SqlType) -> Option<&'static str> {
        [
            "regclass",
            "regtype",
            "regproc",
            "regnamespace",
            "regrole",
            "regconfig",
            "regdictionary",
        ]
        .into_iter()
        .find(|kind| match data_type {
            SqlType::Regclass => *kind == "regclass",
            SqlType::Custom(name, args) if args.is_empty() => matches!(
                name.0.last(),
                Some(ObjectNamePart::Identifier(id)) if id.value.eq_ignore_ascii_case(kind)
            ),
            _ => false,
        })
    }

    /// The alias type a call of one argument is named for, as Postgres folds the name: alone or
    /// pg_catalog's, of no OVER, FILTER or the like.
    fn reg_call(call: &datafusion::sql::sqlparser::ast::Function) -> Option<SqlType> {
        let ident = |part: &ObjectNamePart| part.as_ident().cloned();
        let name = match &call.name.0[..] {
            [one] => ident(one)?,
            [schema, one] if ident(schema)?.value.eq_ignore_ascii_case("pg_catalog") => ident(one)?,
            _ => return None,
        };
        let folded = match name.quote_style {
            Some(_) => name.value.clone(),
            None => name.value.to_lowercase(),
        };
        let plain = call.over.is_none()
            && call.filter.is_none()
            && call.within_group.is_empty()
            && call.null_treatment.is_none();
        let data_type = SqlType::Custom(
            datafusion::sql::sqlparser::ast::ObjectName::from(vec![Ident::with_quote(
                '"',
                folded.as_str(),
            )]),
            vec![],
        );
        (plain && reg_kind(&data_type) == Some(folded.as_str())).then_some(data_type)
    }

    /// The element type of `data_type`, an array type.
    fn element_type(data_type: &SqlType) -> Option<&SqlType> {
        match data_type {
            SqlType::Array(
                ArrayElemTypeDef::SquareBracket(inner, None)
                | ArrayElemTypeDef::AngleBracket(inner),
            ) => Some(inner),
            _ => None,
        }
    }

    /// array_out's text of `oids` in the shape `dims` (no dimensions: empty).
    fn oids_text(oids: &[Option<u32>], dims: &[usize]) -> String {
        fn write(out: &mut String, oids: &mut std::slice::Iter<Option<u32>>, dims: &[usize]) {
            out.push('{');
            for i in 0..dims[0] {
                if i > 0 {
                    out.push(',');
                }
                match dims.len() {
                    1 => match oids.next().copied().flatten() {
                        Some(oid) => out.push_str(&(oid as i32).to_string()),
                        None => out.push_str("NULL"),
                    },
                    _ => write(out, oids, &dims[1..]),
                }
            }
            out.push('}');
        }
        if dims.is_empty() {
            return "{}".to_owned();
        }
        let mut out = String::new();
        write(&mut out, &mut oids.iter(), dims);
        out
    }

    struct Literals(bool);
    impl VisitorMut for Literals {
        type Break = Refusal;
        fn pre_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<Refusal> {
            // regclass('name'): Postgres's coercion of the unknown literal to the type of the
            // function's name (func_get_detail's FUNCDETAIL_COERCION), its cast.
            if let SqlExpr::Function(call) = expr
                && let Some(data_type) = reg_call(call)
                && let FunctionArguments::List(list) = &call.args
                && let [FunctionArg::Unnamed(FunctionArgExpr::Expr(literal))] = &list.args[..]
                && let SqlExpr::Value(value) = literal
                && let Value::SingleQuotedString(_) = value.value
            {
                *expr = SqlExpr::Cast {
                    kind: datafusion::sql::sqlparser::ast::CastKind::DoubleColon,
                    expr: Box::new(literal.clone()),
                    data_type,
                    array: false,
                    format: None,
                };
            }
            // regclass 'name': the literal read by the type's input function, as its cast is.
            if let SqlExpr::TypedString(typed) = expr
                && reg_kind(&typed.data_type).is_some()
            {
                *expr = SqlExpr::Cast {
                    kind: datafusion::sql::sqlparser::ast::CastKind::DoubleColon,
                    expr: Box::new(SqlExpr::Value(typed.value.clone())),
                    data_type: typed.data_type.clone(),
                    array: false,
                    format: None,
                };
            }
            // ARRAY[x::regclass, 'name']: an unknown element is of the others' alias type, as
            // Postgres resolves an ARRAY's common type.
            if let SqlExpr::Array(array) = expr {
                let typed = (array.elem.iter()).find_map(|e| match e {
                    SqlExpr::Cast { data_type, .. } if reg_kind(data_type).is_some() => {
                        Some(data_type.clone())
                    }
                    _ => None,
                });
                if let Some(data_type) = typed {
                    for e in &mut array.elem {
                        if let SqlExpr::Value(v) = e
                            && let Value::SingleQuotedString(_) = v.value
                        {
                            *e = SqlExpr::Cast {
                                kind: datafusion::sql::sqlparser::ast::CastKind::DoubleColon,
                                expr: Box::new(e.clone()),
                                data_type: data_type.clone(),
                                array: false,
                                format: None,
                            };
                        }
                    }
                }
                return ControlFlow::Continue(());
            }
            // ARRAY['a', 'b']::regtype[]: each unknown element is of the array's element type, as
            // Postgres coerces the ARRAY to the cast's type.
            if let SqlExpr::Cast {
                expr: inner,
                data_type,
                ..
            } = expr
                && let SqlExpr::Array(array) = inner.as_mut()
                && let Some(element) = element_type(data_type).filter(|e| reg_kind(e).is_some())
            {
                for e in &mut array.elem {
                    if let SqlExpr::Value(v) = e
                        && let Value::SingleQuotedString(_) = v.value
                    {
                        *e = SqlExpr::Cast {
                            kind: datafusion::sql::sqlparser::ast::CastKind::DoubleColon,
                            expr: Box::new(e.clone()),
                            data_type: element.clone(),
                            array: false,
                            format: None,
                        };
                    }
                }
                return ControlFlow::Continue(());
            }
            let SqlExpr::Cast {
                expr: inner,
                data_type,
                ..
            } = expr
            else {
                return ControlFlow::Continue(());
            };
            let data_type = &*data_type;
            let alias = |alias: &str| reg_kind(data_type) == Some(alias);
            let SqlExpr::Value(value) = inner.as_ref() else {
                return ControlFlow::Continue(());
            };
            let Value::SingleQuotedString(name) = &value.value else {
                return ControlFlow::Continue(());
            };
            let at = (value.span.start.line, value.span.start.column);
            // An array of an alias type, as array_in reads it: each element by the type's input
            // function, into the oids' text the cast to the array then reads. A relation's
            // names are its async lookup's, an ARRAY[...] of them (one dimension).
            if let Some(kind) = element_type(data_type).and_then(reg_kind) {
                let (elements, dims) = match crate::pgtypes::parse_array_dims(name) {
                    Ok(parsed) => parsed,
                    Err(refusal) => return ControlFlow::Break(refusal.at(at, Point::At)),
                };
                let oids = (elements.iter())
                    .map(|e| match e {
                        Some(text) => element_oid(kind, text).map(|oid| oid.map(Some)),
                        None => Some(Ok(None)),
                    })
                    .collect::<Option<Result<Vec<_>, _>>>();
                **inner = match oids {
                    Some(Ok(oids)) => {
                        SqlExpr::value(Value::SingleQuotedString(oids_text(&oids, &dims)))
                    }
                    Some(Err(refusal)) => return ControlFlow::Break(refusal.at(at, Point::At)),
                    None if dims.len() == 1 => {
                        let elem = (elements.iter())
                            .map(|e| {
                                let text = match e {
                                    Some(text) => text,
                                    None => return Ok(SqlExpr::value(Value::Null)),
                                };
                                if let Some(oid) = numeric_oid(text) {
                                    let oid = oid.map_err(|r| r.at(at, Point::At))?;
                                    return Ok(SqlExpr::value(Value::Number(
                                        (oid as i32).to_string(),
                                        false,
                                    )));
                                }
                                Parser::new(&PostgreSqlDialect {})
                                    .try_with_sql(&format!(
                                        "{}('{}')",
                                        crate::relations::REGCLASS_OID,
                                        text.replace('\'', "''")
                                    ))
                                    .and_then(|mut p| p.parse_expr())
                                    .map_err(|e| Refusal::new("XX000", e.to_string()))
                            })
                            .collect::<Result<Vec<_>, Refusal>>();
                        match elem {
                            Ok(elem) => SqlExpr::Array(datafusion::sql::sqlparser::ast::Array {
                                elem,
                                named: true,
                            }),
                            Err(refusal) => return ControlFlow::Break(refusal),
                        }
                    }
                    None => return ControlFlow::Continue(()),
                };
                self.0 = true;
                return ControlFlow::Continue(());
            }
            if reg_kind(data_type).is_some()
                && let Some(oid) = numeric_oid(name)
            {
                let oid = match oid {
                    Ok(oid) => oid,
                    Err(refusal) => return ControlFlow::Break(refusal.at(at, Point::At)),
                };
                **inner = SqlExpr::value(Value::Number((oid as i32).to_string(), false));
                self.0 = true;
            } else if alias("regclass")
                && let Ok(call) = Parser::new(&PostgreSqlDialect {})
                    .try_with_sql(&format!(
                        "{}('{}')",
                        crate::relations::REGCLASS_OID,
                        name.replace('\'', "''")
                    ))
                    .and_then(|mut p| p.parse_expr())
            {
                **inner = call;
                self.0 = true;
            } else if alias("regtype") {
                let Some(oid) = regtype_oid(name).or_else(|| user_regtype(name)) else {
                    return ControlFlow::Break(
                        Refusal::new("42704", format!("type \"{name}\" does not exist"))
                            .at((value.span.start.line, value.span.start.column), Point::At),
                    );
                };
                **inner = SqlExpr::value(Value::Number(oid.to_string(), false));
                self.0 = true;
            } else if alias("regproc") {
                let oid = crate::describe::builtins()
                    .map_err(|e| Refusal::new("XX000", e.to_string()))
                    .and_then(|b| b.regproc_oid(name));
                let oid = match oid {
                    Ok(oid) => oid,
                    Err(refusal) => {
                        return ControlFlow::Break(
                            refusal.at((value.span.start.line, value.span.start.column), Point::At),
                        );
                    }
                };
                **inner = SqlExpr::value(Value::Number(oid.to_string(), false));
                self.0 = true;
            } else if let Some(kind) = (["regnamespace", "regrole", "regconfig", "regdictionary"]
                .into_iter())
            .find(|k| alias(k))
                && let Some(oid) = element_oid(kind, name)
            {
                // The crate's reading of a namespace's name is a subquery, whose column is an
                // oid's: its oid instead, which the cast then names.
                let oid = match oid {
                    Ok(oid) => oid,
                    Err(refusal) => return ControlFlow::Break(refusal.at(at, Point::At)),
                };
                **inner = SqlExpr::value(Value::Number(oid.to_string(), false));
                self.0 = true;
            }
            ControlFlow::Continue(())
        }
    }
    let Ok(mut statements) = Parser::parse_sql(&PostgreSqlDialect {}, sql) else {
        return Ok(None);
    };
    let [statement] = statements.as_mut_slice() else {
        return Ok(None);
    };
    let written = statement.clone();
    let mut literals = Literals(false);
    if let ControlFlow::Break(refusal) = statement.visit(&mut literals) {
        return Err(refusal.into());
    }
    crate::names::keep_names(&written, statement);
    Ok(literals.0.then(|| statement.to_string()))
}

/// The oid of the type `name` names, as regtypein reads it: by its format_type name or its own
/// (`integer`, `int4`), with SQL's other names for it (`int`, `float`, `decimal`, `char`), a
/// modifier (`varchar(5)`) or `pg_catalog.`; `[]` an array of it.
fn regtype_oid(name: &str) -> Option<u32> {
    static NAMES: LazyLock<HashMap<String, u32>> = LazyLock::new(|| {
        let own = (0..20_000)
            .filter_map(Type::from_oid)
            .chain([crate::vector::PG_TYPE.clone()])
            .map(|ty| (ty.name().to_owned(), ty.oid()));
        TYPE_OIDS
            .iter()
            .map(|(n, oid)| (n.clone(), *oid))
            .chain(own)
            .collect()
    });
    let name = name.trim().to_ascii_lowercase();
    let name = name.strip_prefix("pg_catalog.").unwrap_or(&name);
    if let Some(element) = name.strip_suffix("[]") {
        let element = Type::from_oid(regtype_oid(element)?)?;
        return TYPE_OIDS
            .get(&format!("{}[]", type_display(&element)))
            .copied();
    }
    let name = match (name.find('('), name.rfind(')')) {
        (Some(open), Some(close)) if open < close => {
            format!("{}{}", name[..open].trim_end(), &name[close + 1..])
        }
        _ => name.to_owned(),
    };
    let name = match name.as_str() {
        "int" => "int4",
        "float" => "float8",
        "decimal" | "dec" => "numeric",
        "char" => "bpchar",
        name => name,
    };
    NAMES.get(name).copied()
}

/// `sql` with each `'{..}'::type[]` as `CAST('{..}' AS type[])`, when it has any: the form
/// datafusion-pg-catalog's FixArrayLiteral leaves to strata's array_in. It would read the
/// elements by splitting the text at its commas, a quoted element's (`'{"a,b"}'`) and a
/// sub-array's (`'{{1,2},{3,4}}'`) too.
fn array_literal_casts(sql: &str) -> Option<String> {
    use datafusion::sql::sqlparser::ast::{
        CastKind, DataType as SqlType, Expr as SqlExpr, Value, VisitMut, VisitorMut,
    };
    use datafusion::sql::sqlparser::parser::Parser;
    use std::ops::ControlFlow;

    struct Casts(bool);
    impl VisitorMut for Casts {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<()> {
            if let SqlExpr::Cast {
                kind: kind @ CastKind::DoubleColon,
                expr: inner,
                data_type: SqlType::Array(_),
                ..
            } = expr
                && let SqlExpr::Value(value) = inner.as_ref()
                && let Value::SingleQuotedString(_) = &value.value
            {
                *kind = CastKind::Cast;
                self.0 = true;
            }
            ControlFlow::Continue(())
        }
    }
    let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, sql).ok()?;
    let [statement] = statements.as_mut_slice() else {
        return None;
    };
    let mut casts = Casts(false);
    let _ = statement.visit(&mut casts);
    casts.0.then(|| statement.to_string())
}

/// The catalogs strata never has a row in.
const EMPTY: [&str; 2] = ["pg_trigger", "pg_policy"];

fn empty_catalog(factor: &datafusion::sql::sqlparser::ast::TableFactor) -> bool {
    use datafusion::sql::sqlparser::ast::{ObjectNamePart, TableFactor};
    matches!(
        factor,
        TableFactor::Table { name, args: None, .. }
            if name.0.last().and_then(ObjectNamePart::as_ident)
                .is_some_and(|n| EMPTY.contains(&n.value.to_ascii_lowercase().as_str()))
    )
}

/// Whether `select` joins a catalog strata never has a row in, and so has no rows.
fn joins_empty(select: &datafusion::sql::sqlparser::ast::Select) -> bool {
    use datafusion::sql::sqlparser::ast::JoinOperator;
    select.from.iter().any(|from| {
        empty_catalog(&from.relation)
            || from.joins.iter().any(|j| {
                matches!(
                    j.join_operator,
                    JoinOperator::Join(_) | JoinOperator::Inner(_) | JoinOperator::CrossJoin(_)
                ) && empty_catalog(&j.relation)
            })
    })
}

/// psql's `\dp` lists column privileges and policies as
/// `array_to_string(ARRAY(SELECT e FROM … WHERE … ORDER BY …), sep)`, and DataFusion has no
/// ARRAY(subquery). Each becomes `coalesce((SELECT string_agg(e::text, sep ORDER BY …) FROM …
/// WHERE …), '')`, which is the same text: array_to_string leaves NULLs out, as string_agg does,
/// and joins no element into ''. One reading a catalog strata never has a row in is ''.
fn array_subqueries(statements: &mut [Statement]) {
    use datafusion::sql::sqlparser::ast::{
        Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, OrderByKind,
        SelectItem, SetExpr, Value, VisitMut, VisitorMut,
    };
    use datafusion::sql::sqlparser::parser::Parser;
    use std::ops::ControlFlow;

    fn named(f: &datafusion::sql::sqlparser::ast::Function, name: &str) -> bool {
        (f.name.0.last()).is_some_and(|p| p.to_string().eq_ignore_ascii_case(name))
    }
    fn rewritten(expr: &SqlExpr) -> Option<SqlExpr> {
        let SqlExpr::Function(f) = expr else {
            return None;
        };
        let FunctionArguments::List(list) = &f.args else {
            return None;
        };
        let [
            FunctionArg::Unnamed(FunctionArgExpr::Expr(SqlExpr::Function(array))),
            FunctionArg::Unnamed(FunctionArgExpr::Expr(separator)),
        ] = list.args.as_slice()
        else {
            return None;
        };
        let FunctionArguments::Subquery(query) = &array.args else {
            return None;
        };
        if !named(f, "array_to_string") || !named(array, "array") {
            return None;
        }
        let SetExpr::Select(select) = query.body.as_ref() else {
            return None;
        };
        let parse = |sql: &str| {
            Parser::new(&PostgreSqlDialect {})
                .try_with_sql(sql)?
                .parse_expr()
        };
        if joins_empty(select) {
            return Some(SqlExpr::Value(
                Value::SingleQuotedString(String::new()).into(),
            ));
        }
        let [SelectItem::UnnamedExpr(element) | SelectItem::ExprWithAlias { expr: element, .. }] =
            select.projection.as_slice()
        else {
            return None;
        };
        let plain = matches!(&select.group_by, GroupByExpr::Expressions(e, _) if e.is_empty())
            && select.having.is_none()
            && select.distinct.is_none()
            && query.limit_clause.is_none()
            && query.with.is_none();
        if !plain {
            return None;
        }
        let order: Vec<String> = match &query.order_by {
            None => Vec::new(),
            Some(order) => match &order.kind {
                OrderByKind::Expressions(exprs) => (exprs.iter())
                    .map(|o| match &o.expr {
                        SqlExpr::Value(v) if v.value == Value::Number("1".into(), false) => {
                            format!("{element}{}", o.options)
                        }
                        _ => o.to_string(),
                    })
                    .collect(),
                OrderByKind::All(_) => return None,
            },
        };
        let order = match order.is_empty() {
            true => String::new(),
            false => format!(" ORDER BY {}", order.join(", ")),
        };
        let aggregate = parse(&format!(
            "string_agg(CAST({element} AS text), {separator}{order})"
        ))
        .ok()?;
        let mut query = query.clone();
        query.order_by = None;
        let SetExpr::Select(select) = query.body.as_mut() else {
            return None;
        };
        select.projection = vec![SelectItem::UnnamedExpr(aggregate)];
        parse(&format!("coalesce(({query}), '')")).ok()
    }
    struct Arrays;
    impl VisitorMut for Arrays {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<()> {
            if let Some(new) = rewritten(expr) {
                *expr = new;
            }
            ControlFlow::Continue(())
        }
    }
    for statement in statements {
        let _ = statement.visit(&mut Arrays);
    }
}

/// A scalar subquery that joins a catalog strata never has a row in, and does not aggregate, is
/// NULL, as it is in Postgres when the catalog is empty: psql's `\d` asks pg_trigger for a
/// trigger's parent with one DataFusion cannot plan (correlated, with ORDER BY and LIMIT).
fn empty_subqueries(statements: &mut [Statement]) {
    use datafusion::sql::sqlparser::ast::{
        Expr as SqlExpr, GroupByExpr, Query, SetExpr, Value, VisitMut, VisitorMut,
        visit_expressions,
    };
    use std::ops::ControlFlow;

    fn reads_empty(query: &Query) -> bool {
        let SetExpr::Select(select) = query.body.as_ref() else {
            return false;
        };
        let grouped = !matches!(&select.group_by, GroupByExpr::Expressions(e, _) if e.is_empty());
        // An aggregate without GROUP BY has a row of no rows.
        let aggregates = select.projection.iter().any(|item| {
            let mut found = false;
            let _ = visit_expressions(item, |e| {
                if let SqlExpr::Function(f) = e
                    && AGGREGATES.contains(&f.name.to_string().to_ascii_lowercase().as_str())
                {
                    found = true;
                }
                ControlFlow::<()>::Continue(())
            });
            found
        });
        if (aggregates && !grouped) || select.having.is_some() {
            return false;
        }
        joins_empty(select)
    }
    struct Empty;
    impl VisitorMut for Empty {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<()> {
            if let SqlExpr::Subquery(query) = expr
                && reads_empty(query)
            {
                *expr = SqlExpr::Value(Value::Null.into());
            }
            ControlFlow::Continue(())
        }
    }
    for statement in statements {
        let _ = statement.visit(&mut Empty);
    }
}

const AGGREGATES: &[&str] = &[
    "count",
    "sum",
    "min",
    "max",
    "avg",
    "array_agg",
    "string_agg",
    "bool_and",
    "bool_or",
    "every",
    "json_agg",
    "jsonb_agg",
];

/// psql's `\d` reads a column's DEFAULT with a correlated subquery in the select list,
/// `(SELECT pg_get_expr(d.adbin, ...) FROM pg_attrdef d WHERE d.adrelid = a.attrelid AND
/// d.adnum = a.attnum AND a.atthasdef)`: DataFusion plans such a subquery only aggregated, and
/// without a condition on the outer row alone. `sql` with each one of those it can plan rewritten
/// to `CASE WHEN <outer-only> THEN (SELECT max(e) FROM ... WHERE <keys and inner-only>) END`, the
/// same value when the subquery looks one row up by its key, as a catalog lookup does, under the
/// subquery's column name. None: no such subquery, `sql` goes on as it came (the crate's
/// whole-query replacements match its text).
fn lift_lookups(sql: &str) -> Option<String> {
    use datafusion::sql::sqlparser::ast::{
        BinaryOperator, Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident,
        SelectItem, SetExpr, TableFactor, visit_expressions,
    };
    use datafusion::sql::sqlparser::parser::Parser;
    use std::ops::ControlFlow;

    // The qualifiers `expr` names (`d` of `d.adnum`); a bare name is the subquery's own.
    fn qualifiers(expr: &SqlExpr) -> HashSet<String> {
        let mut found = HashSet::new();
        let _ = visit_expressions(expr, |e| {
            if let SqlExpr::CompoundIdentifier(parts) = e
                && parts.len() > 1
            {
                found.insert(parts[parts.len() - 2].value.to_ascii_lowercase());
            }
            ControlFlow::<()>::Continue(())
        });
        found
    }
    fn conjuncts(expr: SqlExpr, into: &mut Vec<SqlExpr>) {
        match expr {
            SqlExpr::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } => {
                conjuncts(*left, into);
                conjuncts(*right, into);
            }
            SqlExpr::Nested(inner) => conjuncts(*inner, into),
            other => into.push(other),
        }
    }
    fn and(exprs: Vec<SqlExpr>) -> Option<SqlExpr> {
        exprs.into_iter().reduce(|left, right| SqlExpr::BinaryOp {
            left: Box::new(left),
            op: BinaryOperator::And,
            right: Box::new(right),
        })
    }
    // The rewritten subquery, or None to leave it to the crate.
    fn lift(subquery: &datafusion::sql::sqlparser::ast::Query) -> Option<SqlExpr> {
        let mut query = subquery.clone();
        if query.order_by.is_some() || query.limit_clause.is_some() || query.fetch.is_some() {
            return None;
        }
        let SetExpr::Select(select) = query.body.as_mut() else {
            return None;
        };
        let grouped = !matches!(
            &select.group_by,
            datafusion::sql::sqlparser::ast::GroupByExpr::Expressions(e, _) if e.is_empty()
        );
        if grouped || select.distinct.is_some() || select.having.is_some() {
            return None;
        }
        let mut inner = HashSet::new();
        for from in &select.from {
            for factor in
                std::iter::once(&from.relation).chain(from.joins.iter().map(|j| &j.relation))
            {
                let TableFactor::Table { name, alias, .. } = factor else {
                    return None;
                };
                let named = match alias {
                    Some(alias) => &alias.name,
                    None => name.0.last()?.as_ident()?,
                };
                inner.insert(named.value.to_ascii_lowercase());
            }
        }
        let outer_only = |e: &SqlExpr| {
            let q = qualifiers(e);
            !q.is_empty() && q.is_disjoint(&inner)
        };
        let inner_only = |e: &SqlExpr| qualifiers(e).is_subset(&inner);
        let [item] = select.projection.as_mut_slice() else {
            return None;
        };
        let (SelectItem::UnnamedExpr(value) | SelectItem::ExprWithAlias { expr: value, .. }) = item
        else {
            return None;
        };
        if !inner_only(value) {
            return None;
        }
        if let SqlExpr::Function(f) = value
            && AGGREGATES.contains(&f.name.to_string().to_ascii_lowercase().as_str())
        {
            return None;
        }
        let mut all = Vec::new();
        if let Some(selection) = select.selection.take() {
            conjuncts(selection, &mut all);
        }
        let (mut kept, mut outer, mut keys) = (Vec::new(), Vec::new(), 0);
        for c in all {
            if outer_only(&c) {
                outer.push(c);
                continue;
            }
            if inner_only(&c) {
                kept.push(c);
                continue;
            }
            let SqlExpr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } = &c
            else {
                return None;
            };
            let key =
                (inner_only(left) && outer_only(right)) || (outer_only(left) && inner_only(right));
            if !key {
                return None;
            }
            keys += 1;
            kept.push(c);
        }
        if keys == 0 && outer.is_empty() {
            return None;
        }
        select.selection = and(kept);
        *value = SqlExpr::Function(datafusion::sql::sqlparser::ast::Function {
            name: datafusion::sql::sqlparser::ast::ObjectName::from(vec![
                datafusion::sql::sqlparser::ast::Ident::new("max"),
            ]),
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args: FunctionArguments::List(datafusion::sql::sqlparser::ast::FunctionArgumentList {
                duplicate_treatment: None,
                args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(value.clone()))],
                clauses: vec![],
            }),
            filter: None,
            null_treatment: None,
            over: None,
            within_group: vec![],
        });
        let lifted = SqlExpr::Subquery(Box::new(query));
        Some(match and(outer) {
            Some(condition) => SqlExpr::Case {
                case_token:
                    datafusion::sql::sqlparser::ast::helpers::attached_token::AttachedToken::empty(),
                end_token:
                    datafusion::sql::sqlparser::ast::helpers::attached_token::AttachedToken::empty(),
                operand: None,
                conditions: vec![datafusion::sql::sqlparser::ast::CaseWhen {
                    condition,
                    result: lifted,
                }],
                else_result: None,
            },
            None => SqlExpr::Nested(Box::new(lifted)),
        })
    }

    let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, sql).ok()?;
    let [Statement::Query(query)] = statements.as_mut_slice() else {
        return None;
    };
    let SetExpr::Select(select) = query.body.as_mut() else {
        return None;
    };
    // The column's name, as Postgres names a subquery's (FigureColname of its one item), which
    // the lifted max() or CASE would not keep.
    fn item_name(subquery: &datafusion::sql::sqlparser::ast::Query) -> Option<Ident> {
        let SetExpr::Select(select) = subquery.body.as_ref() else {
            return None;
        };
        let [item] = select.projection.as_slice() else {
            return None;
        };
        let name = match item {
            SelectItem::ExprWithAlias { alias, .. } => alias.value.clone(),
            SelectItem::UnnamedExpr(SqlExpr::Identifier(ident)) => ident.value.clone(),
            SelectItem::UnnamedExpr(SqlExpr::CompoundIdentifier(parts)) => {
                parts.last()?.value.clone()
            }
            SelectItem::UnnamedExpr(SqlExpr::Function(f)) => {
                f.name.0.last()?.as_ident()?.value.clone()
            }
            _ => return None,
        };
        Some(Ident::with_quote('"', name))
    }
    let mut changed = false;
    for item in &mut select.projection {
        let (SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. }) = item else {
            continue;
        };
        let SqlExpr::Subquery(subquery) = expr else {
            continue;
        };
        let name = item_name(subquery);
        if let Some(lifted) = lift(subquery) {
            *item = match (item.clone(), name) {
                (SelectItem::UnnamedExpr(_), Some(alias)) => SelectItem::ExprWithAlias {
                    expr: lifted,
                    alias,
                },
                (SelectItem::ExprWithAlias { alias, .. }, _) => SelectItem::ExprWithAlias {
                    expr: lifted,
                    alias,
                },
                _ => SelectItem::UnnamedExpr(lifted),
            };
            changed = true;
        }
    }
    changed.then(|| statements[0].to_string())
}

/// Whether `sql` names the catalog: pg_catalog itself, a relation or function of it (`pg_class`,
/// `pg_get_userbyid`), or an oid alias type (`::regclass`). An unquoted `pg_` name means the
/// catalog in Postgres too, where pg_catalog comes first on the search path. Not a collation's
/// (`COLLATE pg_c_utf8`, `COLLATE pg_catalog."C"`): the catalog parser drops COLLATE, and with
/// it the refusals Postgres gives it (resolution.rs strata_collate).
fn reads_catalog(sql: &str) -> bool {
    let Ok(tokens) = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize() else {
        return false;
    };
    let tokens: Vec<&Token> = (tokens.iter())
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .collect();
    let collate =
        |at: usize| matches!(tokens.get(at), Some(Token::Word(w)) if w.keyword == Keyword::COLLATE);
    (tokens.iter().enumerate()).any(|(k, token)| match token {
        Token::Word(_)
            if k >= 1 && collate(k - 1)
                || k >= 3 && tokens[k - 1] == &Token::Period && collate(k - 3) =>
        {
            false
        }
        Token::Word(w) => {
            // Quoted, only an alias type's own name (`"regclass"('x')`): the case is kept.
            let word = match w.quote_style {
                None => w.value.to_ascii_lowercase(),
                Some(_) => w.value.clone(),
            };
            (w.quote_style.is_none() && word.starts_with("pg_"))
                || matches!(
                    word.as_str(),
                    "regclass"
                        | "regtype"
                        | "regproc"
                        | "regprocedure"
                        | "regnamespace"
                        | "regrole"
                        | "regconfig"
                        | "regdictionary"
                )
        }
        _ => false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_regtype_in_binary_is_the_oid_its_name_has() {
        assert_eq!(TYPE_OIDS["integer"], Type::INT4.oid());
        assert_eq!(TYPE_OIDS["double precision"], Type::FLOAT8.oid());
        assert_eq!(TYPE_OIDS["integer[]"], Type::INT4_ARRAY.oid());
        assert_eq!(TYPE_OIDS["text"], Type::TEXT.oid());
        assert_eq!(
            TYPE_OIDS[&type_display(&crate::vector::PG_TYPE)],
            crate::vector::PG_TYPE.oid()
        );
    }

    #[test]
    fn only_catalog_queries_are_rewritten() {
        // psql's \dt: the catalog's operator and COLLATE, which DataFusion cannot plan.
        let sql = "SELECT c.relname FROM pg_catalog.pg_class c \
                   WHERE c.relname OPERATOR(pg_catalog.~) '^(t)$' COLLATE pg_catalog.default";
        let rewritten = parse(sql).unwrap()[0].to_string();
        assert!(!rewritten.contains("OPERATOR"), "{rewritten}");
        assert!(!rewritten.contains("COLLATE"), "{rewritten}");
        // The same rewrite would drop a user's COLLATE; DataFusion refuses it instead.
        let sql = "SELECT v FROM t ORDER BY v COLLATE \"C\"";
        assert_eq!(parse(sql).unwrap()[0].to_string(), sql);
        // A quoted name is the user's, not the catalog's.
        assert!(!reads_catalog("SELECT \"pg_x\" FROM t"));
        assert!(reads_catalog("SELECT 't'::regclass"));
        assert!(reads_catalog("select * from PG_TABLES"));
        // A collation's name is not the catalog's: its COLLATE is planned, and refused as
        // Postgres refuses it.
        assert!(!reads_catalog("SELECT 1 COLLATE pg_c_utf8"));
        assert!(!reads_catalog("SELECT 'a' COLLATE pg_catalog.\"nosuch\""));
        assert!(!reads_catalog("SELECT 'a' COLLATE pg_catalog.pg_c_utf8"));
        assert!(reads_catalog("SELECT relname COLLATE \"C\" FROM pg_class"));
    }

    #[test]
    fn psql_default_lookup_is_lifted() {
        let sql = "SELECT a.attname, (SELECT pg_catalog.pg_get_expr(d.adbin, d.adrelid, true) \
                   FROM pg_catalog.pg_attrdef d \
                   WHERE d.adrelid = a.attrelid AND d.adnum = a.attnum AND a.atthasdef) \
                   FROM pg_catalog.pg_attribute a WHERE a.attrelid = '1'";
        let lifted = lift_lookups(sql).expect("lifted");
        assert!(
            lifted.contains(
                "CASE WHEN a.atthasdef THEN (SELECT max(pg_catalog.pg_get_expr(d.adbin, \
                 d.adrelid, true)) FROM pg_catalog.pg_attrdef d WHERE d.adrelid = a.attrelid \
                 AND d.adnum = a.attnum) END"
            ),
            "{lifted}"
        );
        // The crate's parser keeps it, where it made the subquery NULL.
        let parsed = parse(sql).unwrap()[0].to_string();
        assert!(parsed.contains("max("), "{parsed}");
        // Left to the crate: a condition on both rows other than equality, an aggregate.
        let collation = "SELECT (SELECT c.collname FROM pg_catalog.pg_collation c, \
                         pg_catalog.pg_type t WHERE c.oid = a.attcollation \
                         AND a.attcollation <> t.typcollation) FROM pg_catalog.pg_attribute a";
        assert_eq!(lift_lookups(collation), None);
        let counted = "SELECT (SELECT count(*) FROM pg_catalog.pg_index i \
                       WHERE i.indrelid = c.oid) FROM pg_catalog.pg_class c";
        assert_eq!(lift_lookups(counted), None);
    }

    // pgjdbc's getCatalog() runs it, and DatabaseMetaData calls getCatalog() (T9).
    #[tokio::test]
    async fn current_catalog_is_the_database() {
        use datafusion::sql::parser::Statement as DfStatement;

        let ctx = SessionContext::new();
        install(&ctx).unwrap();
        let statement = parse("select current_catalog, current_database()")
            .unwrap()
            .remove(0);
        let plan = ctx
            .state()
            .statement_to_plan(DfStatement::Statement(Box::new(statement)))
            .await
            .unwrap();
        let batches = ctx
            .execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let [catalog, database] = [0, 1].map(|i| batches[0].column(i).as_string::<i32>().value(0));
        assert_eq!((catalog, database), ("datafusion", "datafusion"));
    }
}
