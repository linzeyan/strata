//! Domains (6h-6d): a domain's value is its base type's, its field marked `strata.domain = <oid>`
//! (`mark`) for pg_typeof; operators and functions see the base type, as Postgres's do, and their
//! results lose the mark. Clients are told the base type (printtup's RowDescription), as on
//! Postgres.
//!
//! The leaves have each domain as `domain <oid>` (udt.rs domain_create), its constraints too, and
//! a column of a domain has it there: every write, whichever way it reaches a leaf (INSERT,
//! UPDATE on the leaves, COPY, ON CONFLICT), is checked by Postgres itself. The aggregator checks
//! its own casts to a domain (`Check`, planned by the vendored SQL planner's cast as the base
//! type's cast and then the constraints, each with VALUE the value), and names the leaves'
//! domains by their names in what the leaves raise (`shown`).

use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::planner::DomainCast;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion::sql::sqlparser::ast::{DataType as SqlType, ObjectName};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;

use crate::server::Refusal;
use crate::udt::{Domain, UserType};

/// The field metadata that marks a domain's value: the domain's oid.
const DOMAIN: &str = "strata.domain";

/// The name of the function a cast to a domain checks its value with.
pub const CHECK: &str = "strata_domain_check";

/// The leaves' name of the domain `oid`: one format_type does not quote, so that `shown` tells
/// the leaves' messages that quote a name themselves (`constraint "c" for domain "d"`) from those
/// that write format_type's (`value for domain d violates …`).
pub fn leaf_name(oid: i64) -> String {
    format!("{LEAF_PREFIX}{oid}")
}

const LEAF_PREFIX: &str = "domain_";

/// The domain a leaves' name, quoted or not, names.
pub fn leaf_oid(name: &str) -> Option<u32> {
    let name = name
        .strip_prefix('"')
        .and_then(|n| n.strip_suffix('"'))
        .unwrap_or(name);
    let oid = name.strip_prefix(LEAF_PREFIX)?;
    (oid.bytes().all(|b| b.is_ascii_digit()) && !oid.starts_with('0'))
        .then(|| oid.parse().ok())
        .flatten()
}

fn refusal(e: Refusal) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// The domain `oid` as the statement sees it.
pub fn current(oid: u32) -> Result<Domain, Refusal> {
    user_type(oid)?
        .domain()
        .cloned()
        .ok_or_else(|| Refusal::new("42704", format!("type with OID {oid} does not exist")))
}

fn user_type(oid: u32) -> Result<UserType, Refusal> {
    crate::roles::current()
        .types
        .by_oid(i64::from(oid))
        .cloned()
        .ok_or_else(|| Refusal::new("42704", format!("type with OID {oid} does not exist")))
}

/// The domain `name` (a statement's, in public, or the leaves' name of one) stands for; a domain
/// takes no type modifier (42601, as typenameTypeMod refuses one of a type without typmodin).
pub fn named(name: &ObjectName, modifiers: &[String]) -> DfResult<Option<u32>> {
    let parts: Option<Vec<String>> = (name.0.iter())
        .map(|p| p.as_ident().map(crate::ddl::column_name))
        .collect();
    let own = match parts.as_deref() {
        Some([own]) => own,
        Some([schema, own]) if schema == "public" => own,
        _ => return Ok(None),
    };
    if let Some(oid) = leaf_oid(own) {
        return Ok(Some(oid));
    }
    // pg_catalog's come first in the search path.
    if crate::pgcatalog::builtin_type(own).is_some() {
        return Ok(None);
    }
    let auth = crate::roles::current();
    let Some(t) = auth.types.by_name(own).filter(|t| t.domain().is_some()) else {
        return Ok(None);
    };
    if !modifiers.is_empty() {
        return Err(refusal(Refusal::new(
            "42601",
            format!("type modifier is not allowed for type \"{own}\""),
        )));
    }
    Ok(Some(t.oid as u32))
}

/// The USAGE a column or a domain over the domain `oid` needs (BuildDescForRelation's and
/// DefineDomain's aclcheck).
pub fn check_usage(oid: u32) -> anyhow::Result<()> {
    use crate::privileges::{Class, USAGE, object_mask};
    let auth = crate::roles::current();
    let user = crate::roles::current_user_oid(&auth)?;
    let object = auth.object(Class::Type, i64::from(oid));
    anyhow::ensure!(
        object_mask(&auth, user, Class::Type, &object, USAGE, false) != 0,
        Refusal::new(
            "42501",
            format!("permission denied for type {}", type_name(oid))
        )
    );
    Ok(())
}

/// format_type's name of the domain `oid`.
pub fn type_name(oid: u32) -> String {
    match crate::roles::current().types.by_oid(i64::from(oid)) {
        Some(t) => t.display(),
        None => leaf_name(i64::from(oid)),
    }
}

/// A type as the leaves' DDL writes it, parsed.
pub fn parse_type(sql: &str) -> anyhow::Result<SqlType> {
    Ok(Parser::new(&PostgreSqlDialect {})
        .try_with_sql(sql)?
        .parse_data_type()?)
}

/// `field`, a value of the domain `oid`.
pub fn mark(field: Field, oid: u32) -> Field {
    let mut metadata = field.metadata().clone();
    metadata.insert(DOMAIN.to_owned(), oid.to_string());
    field.with_metadata(metadata)
}

/// The domain `field` is a value of.
pub fn of_field(field: &Field) -> Option<u32> {
    field.metadata().get(DOMAIN)?.parse().ok()
}

/// The field a column or cast of the domain `name` has: its base type's, marked.
pub fn planned_field(name: &ObjectName, modifiers: &[String]) -> DfResult<Option<FieldRef>> {
    let Some(oid) = named(name, modifiers)? else {
        return Ok(None);
    };
    let domain = current(oid).map_err(refusal)?;
    Ok(Some(Arc::new(mark(domain.ty.field("", true), oid))))
}

/// A cast to `sql_type` if it is a domain: to the base type under every domain of the chain, then
/// the constraints of each domain, the base domain's first, as Postgres's one CoerceToDomain of
/// the type cast to checks them all, naming that type (load_domaintype_info): each domain's NOT
/// NULL, then its CHECKs by name.
pub fn plan_cast(sql_type: &SqlType) -> DfResult<Option<DomainCast>> {
    let SqlType::Custom(name, modifiers) = sql_type else {
        return Ok(None);
    };
    let Some(oid) = named(name, modifiers)? else {
        return Ok(None);
    };
    let ty = user_type(oid).map_err(refusal)?;
    let mut chain = vec![current(oid).map_err(refusal)?];
    while let Some(base) = leaf_oid(&chain[chain.len() - 1].base) {
        chain.push(current(base).map_err(refusal)?);
    }
    let base = parse_type(&chain[chain.len() - 1].base)
        .map_err(|e| DataFusionError::External(e.into()))?;
    let (mut order, mut constraints) = (Vec::new(), Vec::new());
    for domain in chain.iter().rev() {
        if domain.not_null() {
            order.push(None);
        }
        let mut checks: Vec<(&str, &str)> = (domain.constraints.iter())
            .filter_map(|c| Some((c.name.as_str(), c.check.as_deref()?)))
            .collect();
        checks.sort();
        for (name, check) in checks {
            let expr = check_expr(check).ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "a domain's CHECK as the leaves print it: {check}"
                ))
            })?;
            constraints.push(
                Parser::new(&PostgreSqlDialect {})
                    .try_with_sql(expr)
                    .and_then(|mut p| p.parse_expr())
                    .map_err(|e| DataFusionError::External(e.into()))?,
            );
            order.push(Some(name.to_owned()));
        }
    }
    let check = Check {
        oid,
        name: ty.display(),
        constraints: order,
        signature: Signature::variadic_any(Volatility::Immutable),
    };
    Ok(Some(DomainCast {
        base,
        constraints,
        check: Arc::new(ScalarUDF::new_from_impl(check)),
    }))
}

/// A domain's DEFAULT `sql`, planned: TableProvider::get_column_default lends a reference, and a
/// domain's DEFAULT changes under a table's provider (ALTER DOMAIN … SET DEFAULT), so each text
/// is planned once and kept for the process's life (a few per domain ever altered).
pub fn default_expr(
    ctx: &datafusion::prelude::SessionContext,
    sql: &str,
) -> Option<&'static datafusion::logical_expr::Expr> {
    type Planned = std::collections::HashMap<String, &'static datafusion::logical_expr::Expr>;
    static PLANNED: std::sync::Mutex<Option<Planned>> = std::sync::Mutex::new(None);
    let mut planned = PLANNED.lock().expect("planned defaults are never poisoned");
    let planned = planned.get_or_insert_with(Default::default);
    if let Some(expr) = planned.get(sql) {
        return Some(expr);
    }
    let expr: &'static _ = Box::leak(Box::new(crate::table::default_expr(ctx, sql).ok()?));
    planned.insert(sql.to_owned(), expr);
    Some(expr)
}

/// typdefault as Postgres prints it: a domain over an enum keeps its DEFAULT as
/// `CAST(written AS "enum N")` (udt.rs create_domain), which Postgres prints `'ok'::mood`.
pub fn default_shown(default: &str) -> String {
    let enum_default = default
        .strip_prefix("CAST(")
        .and_then(|d| d.strip_suffix(')'))
        .and_then(|d| {
            let (written, ty) = d.rsplit_once(" AS ")?;
            let oid = crate::enums::leaf_oid(ty)?;
            let t = crate::roles::current()
                .types
                .by_oid(i64::from(oid))?
                .clone();
            Some(format!("{written}::{}", t.display()))
        });
    enum_default.unwrap_or_else(|| default.to_owned())
}

/// The expression of pg_get_constraintdef's `CHECK (expr)`, `NOT VALID` or not.
pub fn check_expr(def: &str) -> Option<&str> {
    let def = def.strip_suffix(" NOT VALID").unwrap_or(def);
    def.strip_prefix("CHECK (")?.strip_suffix(')')
}

/// CoerceToDomain's check of a value: its first argument, which it returns marked as the domain's,
/// and the constraints' results after it, in the order of `constraints`' names.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Check {
    oid: u32,
    /// format_type's name of the domain, as the statement was planned.
    name: String,
    /// In the order they are checked: a CHECK's name, the result of which is the next argument,
    /// or None for a NOT NULL.
    constraints: Vec<Option<String>>,
    signature: Signature,
}

impl ScalarUDFImpl for Check {
    fn name(&self) -> &str {
        CHECK
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> DfResult<DataType> {
        Ok(args[0].clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let field = args.arg_fields[0].as_ref().clone().with_name(CHECK);
        Ok(Arc::new(mark(field, self.oid)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let rows = args.number_rows;
        let value = args.args[0].to_array(rows)?;
        let checks = (args.args[1..].iter())
            .map(|c| {
                let array = c.to_array(rows)?;
                Ok(datafusion::arrow::compute::cast(
                    &array,
                    &DataType::Boolean,
                )?)
            })
            .collect::<DfResult<Vec<_>>>()?;
        for row in 0..rows {
            let mut results = checks.iter();
            for constraint in &self.constraints {
                let Some(name) = constraint else {
                    if value.is_null(row) {
                        return Err(refusal(Refusal::new(
                            "23502",
                            format!("domain {} does not allow null values", self.name),
                        )));
                    }
                    continue;
                };
                let check = results
                    .next()
                    .expect("a result for each CHECK")
                    .as_boolean();
                if check.is_valid(row) && !check.value(row) {
                    return Err(refusal(Refusal::new(
                        "23514",
                        format!(
                            "value for domain {} violates check constraint \"{name}\"",
                            self.name
                        ),
                    )));
                }
            }
        }
        Ok(args.args[0].clone())
    }
}

/// `text`, a leaf's message, with the leaves' names of domains (`domain_16400`) the domains'
/// names: as the message quotes it (`"d"`), or as format_type writes it.
pub fn shown(text: &str) -> String {
    let types = crate::roles::current().types.clone();
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut at = 0;
    while let Some(found) = text[at..].find(LEAF_PREFIX) {
        let start = at + found;
        let digits = bytes[start + LEAF_PREFIX.len()..]
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .count();
        let end = start + LEAF_PREFIX.len() + digits;
        let word = |i: Option<&u8>| i.is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_');
        let name = (digits > 0
            && !word(start.checked_sub(1).and_then(|i| bytes.get(i)))
            && !word(bytes.get(end)))
        .then(|| leaf_oid(&text[start..end]))
        .flatten()
        .and_then(|oid| types.by_oid(i64::from(oid)));
        // format_type_be qualifies a type not in the search path by its partition's schema.
        let mut before = &text[at..start];
        if name.is_some()
            && let Some(qualified) = before.strip_suffix('.')
            && let Some(p) = qualified
                .rfind(|c: char| !c.is_ascii_alphanumeric())
                .map_or(Some(0), |i| Some(i + 1))
            && partition_schema(&qualified[p..])
        {
            before = &qualified[..p];
        }
        out.push_str(before);
        match name {
            Some(t) if start > 0 && bytes[start - 1] == b'"' && bytes.get(end) == Some(&b'"') => {
                out.push_str(&t.name)
            }
            Some(t) => out.push_str(&t.display()),
            None => out.push_str(&text[start..end]),
        }
        at = end;
    }
    out.push_str(&text[at..]);
    out
}

/// Whether `name` is a partition's schema on the leaves, `p<n>` (cluster::schema_name).
fn partition_schema(name: &str) -> bool {
    name.strip_prefix('p')
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn leaf_names_are_the_oid_alone() {
        assert_eq!(leaf_oid("domain_16400"), Some(16400));
        assert_eq!(leaf_oid("\"domain_16400\""), Some(16400));
        assert_eq!(leaf_oid("domain_016400"), None);
        assert_eq!(leaf_oid("domain_x"), None);
        assert_eq!(leaf_oid("enum 16400"), None);
    }

    #[test]
    fn check_exprs_are_what_check_holds() {
        assert_eq!(check_expr("CHECK ((VALUE > 0))"), Some("(VALUE > 0)"));
        assert_eq!(
            check_expr("CHECK ((VALUE > 0)) NOT VALID"),
            Some("(VALUE > 0)")
        );
        assert_eq!(check_expr("NOT NULL"), None);
    }
}
