//! The catalog functions psql's describe commands (`\df`, `\dT`, `\dD`, `\dC`) call, over the
//! built-in pg_type, pg_proc, pg_operator, pg_aggregate and pg_description rows strata serves:
//! datafusion-pg-catalog's, which are Postgres 17's. strata has no CREATE TYPE, FUNCTION,
//! OPERATOR or COMMENT ON, so those rows are every type, function, operator and description
//! there is (vector aside, pgcatalog.rs Types).

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, ListBuilder, RecordBatch, StringArray, StringBuilder,
    UInt32Builder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::TableType;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;
use datafusion_pg_catalog::pg_catalog::PgCatalogStaticTables;
use tokio_postgres::types::{Kind, Type};

const PG_CATALOG: i64 = 11;

/// The catalogs pg_description describes objects of, by Postgres's fixed oids (the catalogs'
/// headers), which its classoid holds: obj_description names the catalog.
const DESCRIBED: [(&str, i64); 13] = [
    ("pg_type", 1247),
    ("pg_proc", 1255),
    ("pg_am", 2601),
    ("pg_conversion", 2607),
    ("pg_language", 2612),
    ("pg_namespace", 2615),
    ("pg_operator", 2617),
    ("pg_extension", 3079),
    ("pg_collation", 3456),
    ("pg_ts_dict", 3600),
    ("pg_ts_parser", 3601),
    ("pg_ts_config", 3602),
    ("pg_ts_template", 3764),
];

/// The built-in functions' argument defaults, as pg_get_function_arguments prints them (Postgres
/// 17's): proargdefaults is a node tree whose constants are binary datums (jsonb, numeric, text[])
/// strata does not decode, and these are all the defaults there are.
const DEFAULTS: [(i64, &[&str]); 34] = [
    (1177, &["'{}'::jsonb", "false"]),
    (1179, &["'{}'::jsonb", "false"]),
    (1180, &["'{}'::jsonb", "false"]),
    (1268, &["true"]),
    (2023, &["'{}'::jsonb", "false"]),
    (2030, &["'{}'::jsonb", "false"]),
    (2096, &["0"]),
    (2172, &["false"]),
    (2307, &["NULL::text"]),
    (2739, &["true"]),
    (3305, &["true"]),
    (3436, &["true", "60"]),
    (3464, &["0", "0", "0", "0", "0", "0", "0.0"]),
    (3577, &["false"]),
    (3578, &["false"]),
    (3579, &["false"]),
    (3775, &["NULL::text"]),
    (3779, &["false", "false"]),
    (3782, &["'{}'::text[]"]),
    (3783, &["'{}'::text[]"]),
    (3784, &["'{}'::text[]"]),
    (3785, &["'{}'::text[]"]),
    (3786, &["false", "false", "false"]),
    (3960, &["false"]),
    (3961, &["false"]),
    (4005, &["'{}'::jsonb", "false"]),
    (4006, &["'{}'::jsonb", "false"]),
    (4007, &["'{}'::jsonb", "false"]),
    (4008, &["'{}'::jsonb", "false"]),
    (4009, &["'{}'::jsonb", "false"]),
    (4350, &["'NFC'::text"]),
    (4351, &["'NFC'::text"]),
    (5054, &["true", "'use_json_null'::text"]),
    (6212, &["0", "1"]),
];

pub(crate) struct TypeRow {
    pub(crate) name: String,
    pub(crate) namespace: i64,
    pub(crate) elem: i64,
    /// typstorage: an array is a type with an element that is not plain (int2vector is).
    storage: String,
    /// typlen: information_schema's ARRAY is a type with an element of no fixed length.
    pub(crate) len: i64,
}

pub(crate) struct ProcRow {
    pub(crate) name: String,
    pub(crate) namespace: i64,
    /// proargtypes: the input parameters'.
    pub(crate) inputs: Vec<i64>,
    /// proallargtypes, proargmodes and proargnames, when the function has them.
    pub(crate) all: Option<Vec<i64>>,
    pub(crate) modes: Option<Vec<String>>,
    pub(crate) names: Option<Vec<String>>,
    pub(crate) returns: i64,
    set: bool,
    /// The defaults of the last input parameters.
    pub(crate) defaults: &'static [&'static str],
    /// An ordered-set aggregate's direct arguments, before which ORDER BY goes.
    direct: Option<usize>,
    /// prokind, pg_language's lanname of prolang, prosrc.
    pub(crate) kind: String,
    pub(crate) language: String,
    pub(crate) source: String,
    /// provolatile is i, proisstrict, prosecdef.
    pub(crate) immutable: bool,
    pub(crate) strict: bool,
    pub(crate) definer: bool,
    /// proacl's items as initdb leaves them; None for acldefault's (PUBLIC executes).
    pub(crate) acl: Option<Vec<String>>,
    /// procost, in units of cpu_operator_cost.
    cost: i64,
}

pub(crate) struct Builtins {
    types: HashMap<i64, TypeRow>,
    procs: HashMap<i64, ProcRow>,
    /// The operators' namespaces.
    operators: HashMap<i64, i64>,
    /// By classoid and objoid: the built-in descriptions are all of whole objects (objsubid 0).
    descriptions: HashMap<(i64, i64), String>,
    /// By objoid, the first row's (obj_description(oid), which reads any catalog's).
    any_descriptions: HashMap<i64, String>,
    /// The system relations' oids by namespace and name: their row types' typrelid.
    relations: HashMap<(i64, String), i64>,
    /// information_schema's namespace, the one other than pg_catalog's the built-in types are of.
    information_schema: i64,
    /// The functions of each name.
    proc_names: HashMap<String, Vec<i64>>,
}

static BUILTINS: LazyLock<Result<Builtins, String>> =
    LazyLock::new(|| load().map_err(|e| format!("the built-in catalog rows: {e}")));

pub(crate) fn builtins() -> DfResult<&'static Builtins> {
    BUILTINS
        .as_ref()
        .map_err(|e| DataFusionError::Internal(e.clone()))
}

fn load() -> DfResult<Builtins> {
    let tables = PgCatalogStaticTables::try_new()?;
    let mut types = HashMap::new();
    let mut relations = HashMap::new();
    for batch in tables.pg_type.data() {
        let (oid, namespace, elem, relid) = (
            ints(batch, "oid")?,
            ints(batch, "typnamespace")?,
            ints(batch, "typelem")?,
            ints(batch, "typrelid")?,
        );
        let (name, storage) = (text(batch, "typname")?, text(batch, "typstorage")?);
        let len = ints(batch, "typlen")?;
        for row in 0..batch.num_rows() {
            let (Some(oid), Some(name)) = (oid[row], name[row].clone()) else {
                continue;
            };
            if let (Some(relid @ 1..), Some(namespace)) = (relid[row], namespace[row]) {
                relations.insert((namespace, name.clone()), relid);
            }
            types.insert(
                oid,
                TypeRow {
                    name,
                    namespace: namespace[row].unwrap_or(0),
                    elem: elem[row].unwrap_or(0),
                    storage: storage[row].clone().unwrap_or_default(),
                    len: len[row].unwrap_or(0),
                },
            );
        }
    }
    // An ordered-set aggregate's direct arguments, by its function's oid.
    let mut direct: HashMap<i64, usize> = HashMap::new();
    for batch in tables.pg_aggregate.data() {
        let (aggfnoid, kind, count) = (
            ints(batch, "aggfnoid")?,
            text(batch, "aggkind")?,
            ints(batch, "aggnumdirectargs")?,
        );
        for row in 0..batch.num_rows() {
            if let (Some(oid), Some("o" | "h")) = (aggfnoid[row], kind[row].as_deref()) {
                direct.insert(oid, count[row].unwrap_or(0) as usize);
            }
        }
    }
    let defaults: HashMap<i64, &'static [&'static str]> = DEFAULTS.into_iter().collect();
    let mut languages: HashMap<i64, String> = HashMap::new();
    for batch in tables.pg_language.data() {
        let (oid, name) = (ints(batch, "oid")?, text(batch, "lanname")?);
        for row in 0..batch.num_rows() {
            if let (Some(oid), Some(name)) = (oid[row], name[row].clone()) {
                languages.insert(oid, name);
            }
        }
    }
    let mut procs = HashMap::new();
    for batch in tables.pg_proc.data() {
        let (oid, namespace, returns, ndefaults) = (
            ints(batch, "oid")?,
            ints(batch, "pronamespace")?,
            ints(batch, "prorettype")?,
            ints(batch, "pronargdefaults")?,
        );
        let (name, inputs, all, modes, names, kind) = (
            text(batch, "proname")?,
            text(batch, "proargtypes")?,
            text(batch, "proallargtypes")?,
            text(batch, "proargmodes")?,
            text(batch, "proargnames")?,
            text(batch, "prokind")?,
        );
        let (language, source, volatile, acl) = (
            ints(batch, "prolang")?,
            text(batch, "prosrc")?,
            text(batch, "provolatile")?,
            text(batch, "proacl")?,
        );
        let bools = |name: &str| -> DfResult<Vec<bool>> {
            let column = batch.column_by_name(name).ok_or_else(|| missing(name))?;
            let column = cast(column, &DataType::Boolean)?;
            let column = column.as_boolean();
            Ok((0..column.len())
                .map(|i| column.is_valid(i) && column.value(i))
                .collect())
        };
        let (strict, definer) = (bools("proisstrict")?, bools("prosecdef")?);
        let cost = ints(batch, "procost")?;
        let set = cast(
            batch
                .column_by_name("proretset")
                .ok_or_else(|| missing("proretset"))?,
            &DataType::Boolean,
        )?;
        let set = set.as_boolean();
        for row in 0..batch.num_rows() {
            let (Some(oid), Some(proname)) = (oid[row], name[row].clone()) else {
                continue;
            };
            let inputs = (inputs[row]
                .as_deref()
                .unwrap_or_default()
                .split_whitespace())
            .map(|t| t.parse().map_err(|_| list_error("proargtypes", t)))
            .collect::<DfResult<Vec<i64>>>()?;
            let all = (all[row].as_deref())
                .map(|l| {
                    list(l)?
                        .into_iter()
                        .map(|t| t.parse().map_err(|_| list_error("proallargtypes", l)))
                        .collect::<DfResult<Vec<i64>>>()
                })
                .transpose()?;
            let defaults = match ndefaults[row].unwrap_or(0) {
                0 => &[][..],
                n => match defaults.get(&oid) {
                    Some(d) if d.len() as i64 == n => *d,
                    _ => {
                        return Err(DataFusionError::Internal(format!(
                            "no {n} argument defaults for function {oid}"
                        )));
                    }
                },
            };
            let direct = (kind[row].as_deref() == Some("a"))
                .then(|| direct.get(&oid).copied())
                .flatten();
            procs.insert(
                oid,
                ProcRow {
                    name: proname,
                    namespace: namespace[row].unwrap_or(0),
                    inputs,
                    all,
                    modes: modes[row].as_deref().map(list).transpose()?,
                    names: names[row].as_deref().map(list).transpose()?,
                    returns: returns[row].unwrap_or(0),
                    set: set.is_valid(row) && set.value(row),
                    defaults,
                    direct,
                    kind: kind[row].clone().unwrap_or_default(),
                    language: (language[row].and_then(|l| languages.get(&l)).cloned())
                        .unwrap_or_default(),
                    source: source[row].clone().unwrap_or_default(),
                    immutable: volatile[row].as_deref() == Some("i"),
                    strict: strict[row],
                    definer: definer[row],
                    cost: cost[row].unwrap_or(1),
                    // relacl's form: `{item,item}`.
                    acl: (acl[row].as_deref()).map(|a| {
                        (a.trim_matches(['{', '}']).split(','))
                            .filter(|i| !i.is_empty())
                            .map(str::to_owned)
                            .collect()
                    }),
                },
            );
        }
    }
    let mut operators = HashMap::new();
    for batch in tables.pg_operator.data() {
        let (oid, namespace) = (ints(batch, "oid")?, ints(batch, "oprnamespace")?);
        for row in 0..batch.num_rows() {
            if let Some(oid) = oid[row] {
                operators.insert(oid, namespace[row].unwrap_or(0));
            }
        }
    }
    let (mut descriptions, mut any_descriptions) = (HashMap::new(), HashMap::new());
    for batch in tables.pg_description.data() {
        let (object, class) = (ints(batch, "objoid")?, ints(batch, "classoid")?);
        let text = text(batch, "description")?;
        for row in 0..batch.num_rows() {
            let (Some(object), Some(class), Some(text)) =
                (object[row], class[row], text[row].clone())
            else {
                continue;
            };
            any_descriptions
                .entry(object)
                .or_insert_with(|| text.clone());
            descriptions.insert((class, object), text);
        }
    }
    let mut others = (types.values())
        .map(|t| t.namespace)
        .filter(|&n| n != PG_CATALOG);
    let information_schema = others.next().ok_or_else(|| missing("information_schema"))?;
    if others.any(|n| n != information_schema) {
        return Err(DataFusionError::Internal(
            "the built-in types are of more than two namespaces".to_owned(),
        ));
    }
    let mut proc_names: HashMap<String, Vec<i64>> = HashMap::new();
    for (&oid, proc) in &procs {
        proc_names.entry(proc.name.clone()).or_default().push(oid);
    }
    Ok(Builtins {
        proc_names,
        types,
        procs,
        operators,
        descriptions,
        any_descriptions,
        relations,
        information_schema,
    })
}

impl Builtins {
    /// The oid Postgres gave the system relation `name` of pg_catalog, or of information_schema
    /// with `information_schema`: the typrelid of its row type.
    pub(crate) fn relation_oid(&self, information_schema: bool, name: &str) -> Option<i64> {
        let namespace = match information_schema {
            true => self.information_schema,
            false => PG_CATALOG,
        };
        self.relations.get(&(namespace, name.to_owned())).copied()
    }

    pub(crate) fn information_schema(&self) -> i64 {
        self.information_schema
    }

    /// The built-in functions, by oid.
    pub(crate) fn procs(&self) -> impl Iterator<Item = (i64, &ProcRow)> {
        self.procs.iter().map(|(oid, p)| (*oid, p))
    }

    /// The built-in type `oid`'s pg_type row.
    pub(crate) fn type_row(&self, oid: i64) -> Option<&TypeRow> {
        self.types.get(&oid)
    }

    /// pg_type.typname of the built-in type `oid`.
    pub(crate) fn typname(&self, oid: i64) -> Option<&str> {
        self.types.get(&oid).map(|t| t.name.as_str())
    }

    /// The function regprocin reads `text` as: an oid's number, or a name (`pg_catalog.` too)
    /// of one function; refused as regprocin refuses no function or more than one.
    /// The highest procost of the built-in functions named `name` (their overloads are alike:
    /// to_tsvector's are all 100), None of no such function.
    pub(crate) fn procost(&self, name: &str) -> Option<i64> {
        (self.proc_names.get(name)?.iter())
            .filter_map(|oid| self.procs.get(oid))
            .map(|p| p.cost)
            .max()
    }

    pub(crate) fn regproc_oid(&self, text: &str) -> Result<i64, crate::server::Refusal> {
        if let Ok(oid) = text.trim().parse::<i64>() {
            return Ok(oid);
        }
        let parts: Vec<String> = (text.split('.'))
            .map(
                |p| match p.strip_prefix('"').and_then(|p| p.strip_suffix('"')) {
                    Some(quoted) => quoted.to_owned(),
                    None => p.trim().to_lowercase(),
                },
            )
            .collect();
        let oids = match parts.as_slice() {
            [name] | [_, name] if parts.len() == 1 || parts[0] == "pg_catalog" => self
                .proc_names
                .get(name)
                .map(Vec::as_slice)
                .unwrap_or_default(),
            _ => &[],
        };
        match oids {
            [oid] => Ok(*oid),
            [] => Err(crate::server::Refusal::new(
                "42883",
                format!("function \"{text}\" does not exist"),
            )),
            _ => Err(crate::server::Refusal::new(
                "42725",
                format!("more than one function named \"{text}\""),
            )),
        }
    }

    /// What regprocout prints of the function `oid`: its name, qualified where the name is not
    /// the function's alone (regprocin would not find it); None for no such function.
    pub(crate) fn regproc_name(&self, oid: i64) -> Option<String> {
        let proc = self.procs.get(&oid)?;
        let name = crate::roles::quote_identifier(&proc.name);
        let alone = self
            .proc_names
            .get(&proc.name)
            .is_some_and(|o| o.len() == 1);
        Some(match (alone, proc.namespace) {
            (true, _) => name,
            (false, PG_CATALOG) => format!("pg_catalog.{name}"),
            (false, _) => format!("information_schema.{name}"),
        })
    }
}

fn missing(column: &str) -> DataFusionError {
    DataFusionError::Internal(format!("the built-in catalog has no {column}"))
}

fn list_error(column: &str, text: &str) -> DataFusionError {
    DataFusionError::Internal(format!("{column} {text}"))
}

fn text(batch: &RecordBatch, name: &str) -> DfResult<Vec<Option<String>>> {
    let column = cast(
        batch.column_by_name(name).ok_or_else(|| missing(name))?,
        &DataType::Utf8,
    )?;
    Ok((column.as_string::<i32>().iter())
        .map(|v| v.map(str::to_owned))
        .collect())
}

fn ints(batch: &RecordBatch, name: &str) -> DfResult<Vec<Option<i64>>> {
    let column = cast(
        batch.column_by_name(name).ok_or_else(|| missing(name))?,
        &DataType::Int64,
    )?;
    Ok(column.as_primitive::<Int64Type>().iter().collect())
}

/// An array column of the crate's export, which holds it as Python writes a list:
/// `['o', 'o']`, `[25, 18]`.
fn list(text: &str) -> DfResult<Vec<String>> {
    let inner = (text.strip_prefix('[').and_then(|t| t.strip_suffix(']')))
        .ok_or_else(|| list_error("array", text))?;
    if inner.is_empty() {
        return Ok(Vec::new());
    }
    (inner.split(", "))
        .map(|item| match item.strip_prefix('\'') {
            Some(quoted) => quoted
                .strip_suffix('\'')
                .map(str::to_owned)
                .ok_or_else(|| list_error("array", text)),
            None => Ok(item.to_owned()),
        })
        .collect()
}

/// pg_proc with its array columns as Postgres has them: proallargtypes an oid[], proargmodes a
/// `"char"[]`, proargnames a text[], where the crate's export has the text of a Python list
/// (`['o', 'o']`), which clients (pgjdbc's getProcedureColumns) cannot read as an array.
#[derive(Debug)]
pub(crate) struct Procs {
    pub(crate) procs: Arc<dyn TableProvider>,
}

/// The array columns and their elements' types.
const PROC_ARRAYS: [(&str, crate::types::Element); 3] = [
    ("proallargtypes", crate::types::Element::Oid),
    ("proargmodes", crate::types::Element::Char),
    ("proargnames", crate::types::Element::Text),
];

impl Procs {
    fn arrays(column: &str) -> Option<crate::types::Element> {
        (PROC_ARRAYS.iter()).find_map(|(name, element)| (*name == column).then_some(*element))
    }
}

#[async_trait]
impl TableProvider for Procs {
    fn schema(&self) -> SchemaRef {
        let inner = self.procs.schema();
        let fields: Vec<Field> = (inner.fields().iter())
            .map(|f| match Self::arrays(f.name()) {
                Some(element) => {
                    let item = match element {
                        crate::types::Element::Oid => DataType::UInt32,
                        _ => DataType::Utf8,
                    };
                    let list = DataType::List(Arc::new(Field::new_list_field(item, true)));
                    crate::pgtypes::mark(
                        Field::new(f.name(), list, true),
                        crate::types::PgType::Array(element, 1),
                    )
                }
                None => f.as_ref().clone(),
            })
            .collect();
        Arc::new(Schema::new_with_metadata(fields, inner.metadata().clone()))
    }

    fn table_type(&self) -> TableType {
        self.procs.table_type()
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[datafusion::logical_expr::Expr],
        _limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let schema = self.schema();
        let batches = collect(
            self.procs.scan(state, None, &[], None).await?,
            state.task_ctx(),
        )
        .await?;
        let batches = (batches.iter())
            .map(|batch| {
                let columns = (schema.fields().iter().zip(batch.columns()))
                    .map(|(field, column)| match Self::arrays(field.name()) {
                        Some(element) => python_lists(column, element),
                        None => Ok(column.clone()),
                    })
                    .collect::<DfResult<Vec<ArrayRef>>>()?;
                Ok(RecordBatch::try_new(schema.clone(), columns)?)
            })
            .collect::<DfResult<Vec<_>>>()?;
        Ok(MemorySourceConfig::try_new_exec(
            &[batches],
            schema,
            projection.cloned(),
        )?)
    }
}

/// The lists the Python texts of `column` write, of oids or text.
fn python_lists(column: &ArrayRef, element: crate::types::Element) -> DfResult<ArrayRef> {
    let texts = cast(column, &DataType::Utf8)?;
    let texts = texts.as_string::<i32>();
    Ok(match element {
        crate::types::Element::Oid => {
            let mut lists = ListBuilder::new(UInt32Builder::new());
            for text in texts.iter() {
                match text {
                    Some(text) => {
                        for item in list(text)? {
                            let oid = item.parse().map_err(|_| list_error("oid[]", text))?;
                            lists.values().append_value(oid);
                        }
                        lists.append(true);
                    }
                    None => lists.append_null(),
                }
            }
            Arc::new(lists.finish())
        }
        _ => {
            let mut lists = ListBuilder::new(StringBuilder::new());
            for text in texts.iter() {
                match text {
                    Some(text) => {
                        for item in list(text)? {
                            lists.values().append_value(item);
                        }
                        lists.append(true);
                    }
                    None => lists.append_null(),
                }
            }
            Arc::new(lists.finish())
        }
    })
}

/// The functions, registered on `ctx`.
pub fn install(ctx: &SessionContext) {
    for (name, kind) in [
        ("pg_type_is_visible", Catalog::Type),
        ("pg_function_is_visible", Catalog::Function),
        ("pg_operator_is_visible", Catalog::Operator),
    ] {
        ctx.register_udf(ScalarUDF::new_from_impl(Visible {
            name,
            kind,
            signature: Signature::any(1, Volatility::Stable),
        }));
    }
    for (name, result) in [
        ("pg_get_function_result", true),
        ("pg_get_function_arguments", false),
    ] {
        ctx.register_udf(ScalarUDF::new_from_impl(FunctionText {
            name,
            result,
            signature: Signature::any(1, Volatility::Stable),
        }));
    }
    ctx.register_udf(ScalarUDF::new_from_impl(Description {
        signature: Signature::one_of(
            vec![TypeSignature::Any(1), TypeSignature::Any(2)],
            Volatility::Stable,
        ),
    }));
}

/// The type `oid`'s name by its pg_type row, as format_type_extended gives one it has no special
/// words for: an array's element's and `[]`, else its quoted typname with the generic `(typmod)`,
/// qualified when the search path does not find it. None for no type.
pub(crate) fn type_name(builtins: &Builtins, oid: i64, typmod: Option<i64>) -> Option<String> {
    let row = builtins.types.get(&oid)?;
    if row.elem != 0 && row.storage != "p" {
        let element = match u32::try_from(row.elem).ok().and_then(Type::from_oid) {
            Some(ty) if !matches!(ty.kind(), Kind::Array(_)) => {
                Some(crate::pgcatalog::type_display(&ty) + &modifier(typmod))
            }
            _ => type_name(builtins, row.elem, typmod),
        };
        return element.map(|e| e + "[]");
    }
    // A built-in type is pg_catalog's or information_schema's.
    let name = crate::roles::quote_identifier(&row.name);
    let name = match row.namespace {
        PG_CATALOG => name,
        _ => format!("information_schema.{name}"),
    };
    Some(name + &modifier(typmod))
}

/// printTypmod for a type without a typmodout.
fn modifier(typmod: Option<i64>) -> String {
    typmod
        .filter(|&m| m >= 0)
        .map_or(String::new(), |m| format!("({m})"))
}

/// Each argument of `args` as an oid array of `rows` rows.
fn oids(args: &ScalarFunctionArgs, at: usize) -> DfResult<Arc<dyn Array>> {
    let array = args.args[at].to_array(args.number_rows)?;
    Ok(cast(&array, &DataType::Int64)?)
}

#[derive(Debug, PartialEq, Eq, Hash, Clone, Copy)]
enum Catalog {
    Type,
    Function,
    Operator,
}

/// pg_type_is_visible and the like: whether the search path finds the object, NULL for none.
/// strata's path is public (settings.rs) after the implicit pg_catalog, and public holds no
/// functions or operators, and the user-defined types, named apart from pg_catalog's (udt.rs);
/// information_schema's are not in it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Visible {
    name: &'static str,
    kind: Catalog,
    signature: Signature,
}

impl ScalarUDFImpl for Visible {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let builtins = builtins()?;
        let oids = oids(&args, 0)?;
        let types = crate::roles::current().types.clone();
        let visible: BooleanArray = (oids.as_primitive::<Int64Type>().iter())
            .map(|oid| {
                let oid = oid?;
                if self.kind == Catalog::Type
                    && (types.by_oid(oid).is_some() || types.by_array_oid(oid).is_some())
                {
                    return Some(true);
                }
                let namespace = match self.kind {
                    Catalog::Type if oid == i64::from(crate::vector::OID) => PG_CATALOG,
                    Catalog::Type => builtins.types.get(&oid)?.namespace,
                    Catalog::Function => builtins.procs.get(&oid)?.namespace,
                    Catalog::Operator => *builtins.operators.get(&oid)?,
                };
                Some(namespace == PG_CATALOG)
            })
            .collect();
        Ok(ColumnarValue::Array(Arc::new(visible)))
    }
}

/// pg_get_function_result and pg_get_function_arguments (ruleutils.c's print_function_rettype and
/// print_function_arguments), NULL for no function. The built-in functions have no INOUT or TABLE
/// parameters, and none is a procedure.
#[derive(Debug, PartialEq, Eq, Hash)]
struct FunctionText {
    name: &'static str,
    result: bool,
    signature: Signature,
}

impl ScalarUDFImpl for FunctionText {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let builtins = builtins()?;
        let oids = oids(&args, 0)?;
        let texts = (oids.as_primitive::<Int64Type>().iter())
            .map(|oid| {
                let Some(proc) = oid.and_then(|oid| builtins.procs.get(&oid)) else {
                    return Ok(None);
                };
                match self.result {
                    true => result(proc),
                    false => arguments(proc),
                }
                .map(Some)
            })
            .collect::<DfResult<Vec<Option<String>>>>()?;
        Ok(ColumnarValue::Array(Arc::new(StringArray::from(texts))))
    }
}

/// format_type_be of each of `oids`.
fn type_names(oids: &[i64]) -> DfResult<Vec<String>> {
    crate::pgcatalog::format_type_be(oids)
}

fn result(proc: &ProcRow) -> DfResult<String> {
    let name = type_names(&[proc.returns])?.remove(0);
    Ok(match proc.set {
        true => format!("SETOF {name}"),
        false => name,
    })
}

fn arguments(proc: &ProcRow) -> DfResult<String> {
    let types = proc.all.as_ref().unwrap_or(&proc.inputs);
    let names = type_names(types)?;
    let lacking = proc.inputs.len() - proc.defaults.len();
    let (mut out, mut printed, mut input) = (String::new(), 0, 0);
    let mut i = 0;
    let mut defaults = true;
    while i < types.len() {
        let mode = (proc.modes.as_ref()).map_or("i", |m| m.get(i).map_or("i", String::as_str));
        let (word, is_input) = match mode {
            "o" => ("OUT ", false),
            "v" => ("VARIADIC ", true),
            _ => ("", true),
        };
        if is_input {
            input += 1;
        }
        if Some(printed) == proc.direct {
            if printed > 0 {
                out.push(' ');
            }
            out.push_str("ORDER BY ");
        } else if printed > 0 {
            out.push_str(", ");
        }
        out.push_str(word);
        // Every built-in function names all of its parameters or none.
        if let Some(name) = (proc.names.as_ref()).and_then(|n| n.get(i)) {
            out.push_str(&crate::roles::quote_identifier(name));
            out.push(' ');
        }
        out.push_str(&names[i]);
        if defaults && is_input && input > lacking {
            out.push_str(" DEFAULT ");
            out.push_str(proc.defaults[input - lacking - 1]);
        }
        printed += 1;
        // A variadic ordered-set aggregate's last argument is both direct and aggregated:
        // printed again after ORDER BY.
        if Some(printed) == proc.direct && i + 1 == types.len() {
            defaults = false;
            continue;
        }
        i += 1;
    }
    Ok(out)
}

/// obj_description: the built-in object's comment from pg_description, of the catalog named, or
/// any (the one-argument form). strata has no COMMENT ON.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Description {
    signature: Signature,
}

impl ScalarUDFImpl for Description {
    fn name(&self) -> &str {
        "obj_description"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let builtins = builtins()?;
        let oids = oids(&args, 0)?;
        let oids = oids.as_primitive::<Int64Type>();
        let described: StringArray = match args.args.len() {
            1 => (oids.iter())
                .map(|oid| builtins.any_descriptions.get(&oid?).cloned())
                .collect(),
            _ => {
                let catalogs = cast(&args.args[1].to_array(args.number_rows)?, &DataType::Utf8)?;
                (oids.iter().zip(catalogs.as_string::<i32>().iter()))
                    .map(|(oid, catalog)| {
                        let (_, class) =
                            DESCRIBED.iter().find(|(name, _)| Some(*name) == catalog)?;
                        builtins.descriptions.get(&(*class, oid?)).cloned()
                    })
                    .collect()
            }
        };
        Ok(ColumnarValue::Array(Arc::new(described)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The crate's export holds array columns as Python lists; an unnamed parameter is ''.
    #[test]
    fn a_python_list_reads_as_its_items() {
        assert_eq!(list("['o', '', 'x']").unwrap(), ["o", "", "x"]);
        assert_eq!(list("[25, 18]").unwrap(), ["25", "18"]);
        assert!(list("[]").unwrap().is_empty());
        assert!(list("{25}").is_err());
    }
}
