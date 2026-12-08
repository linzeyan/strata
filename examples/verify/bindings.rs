//! Parameters and literals as Postgres analyzes a statement (6h-6b-7, 6h-6c-5), part of T4: each
//! statement runs on strata and on meta's Postgres 17 and must answer alike. A parameter compared
//! with a cast is of the cast's type (`'1'::money = $1`), Parse reads a literal by its type's input,
//! a value its type's receive function refuses at Bind is refused with the parameter in the
//! CONTEXT, and the smaller things found beside them: `interval(1)`, `"regclass"('x')`, named
//! arguments in 42883's words, pg_typeof as a regtype, quote_literal of any type, reg types in
//! operator messages, has_schema_privilege of no schema, an ARRAY's place.

use anyhow::{Result, ensure};
use bytes::BytesMut;
use tokio_postgres::Client;
use tokio_postgres::types::{IsNull, ToSql, Type, to_sql_checked};

use crate::common::*;
use crate::sql::{Ctx, answered, wait_flushed};

const COLUMNS: &str = "k int PRIMARY KEY, m bmood, i inet, c cidr, y money, z timetz";

/// Statements Parse describes: their parameters' types, Postgres's of each side of a comparison
/// with a cast or a column; a literal Parse refuses, where Postgres analyzes it.
const DESCRIBED: &[&str] = &[
    "SELECT '1.2.3.4'::inet = $1",
    "SELECT $1 = inet '1.2.3.4'",
    "SELECT '08:00:2b:01:02:03'::macaddr = $1",
    "SELECT '1'::money = $1",
    "SELECT '12:00+01'::timetz = $1",
    "SELECT '10.0/8'::cidr = $1",
    "SELECT 'ok'::bmood = $1",
    "SELECT '1.2.3.4'::inet IN ($1, $2)",
    "SELECT k FROM bt WHERE m = $1 OR i = $2 OR c = $3 OR y = $4 OR z = $5",
    "SELECT 'x'::inet",
    "SELECT inet 'x'",
    "SELECT 'x'::money, $1::int",
    "SELECT interval(1)",
];

/// Through the simple protocol.
const ANSWERED: &[&str] = &[
    "SELECT interval(1)",
    "SELECT interval('1 day')",
    "SELECT \"regclass\"('pg_class'), \"regtype\"('int4'), pg_catalog.\"regclass\"('pg_class')",
    "SELECT \"Regclass\"('pg_class')",
    "SELECT pg_catalog.\"Regclass\"('pg_class')",
    "SELECT int4(x => '1')",
    "SELECT upper(1, x => 'a')",
    "SELECT int4(\"X\" => 1)",
    "SELECT pg_typeof(1)::oid, format_type(pg_typeof(1), NULL), pg_typeof(now())::oid::regtype",
    "SELECT pg_typeof(ARRAY[1])::oid, format_type(pg_typeof(1.5::numeric(3,1)), 4), \
     pg_typeof(pg_typeof(1)), pg_typeof(1)::text, pg_typeof(1) || 'x'",
    "SELECT pg_typeof(1) = to_regtype('int4'), pg_typeof('a'::text) = 'text'::regtype, \
     CASE pg_typeof(1) WHEN 'integer'::regtype THEN 'y' END",
    "SELECT pg_typeof(m), pg_typeof(m)::oid = 'bmood'::regtype::oid, \
     format_type(pg_typeof(m), NULL), pg_typeof(i), pg_typeof(y) FROM bt ORDER BY k",
    "SELECT max(pg_typeof(k)::text), count(DISTINCT pg_typeof(k)) FROM bt",
    "SELECT quote_literal(1), quote_literal(1.5), quote_literal(true), quote_literal(DATE '2026-12-04'), \
     quote_literal('1.2.3.4'::inet), quote_literal(ARRAY[1, 2]), quote_literal('{\"a\":1}'::jsonb)",
    "SELECT quote_literal('a'), quote_literal('it''s'), quote_literal(E'a\\\\b'), \
     quote_literal(NULL::int), quote_nullable(NULL::int), quote_nullable(1), quote_nullable('a')",
    "SELECT quote_nullable(NULL::int) IS NULL, quote_nullable(NULL::text) IS NULL, \
     quote_nullable('1.2.3.4'::inet), quote_nullable('10/8'::cidr)",
    "SELECT quote_ident('A'), quote_ident('a b'), quote_ident('select'), quote_ident('ab'), \
     quote_literal(m), quote_literal(y) FROM bt ORDER BY k",
    "SELECT now() = 'pg_class'::regclass",
    "SELECT 'x'::text = 'int4'::regtype",
    "SELECT 'int4'::regtype + 1",
    "SELECT k + 'int4'::regtype FROM bt",
    "SELECT m = 'pg_class'::regclass FROM bt",
    "SELECT has_schema_privilege(999999::oid, 'USAGE'), \
     has_schema_privilege('postgres', 999999::oid, 'USAGE'), \
     has_database_privilege(999999::oid, 'CONNECT'), has_table_privilege(999999::oid, 'SELECT'), \
     has_schema_privilege(NULL::oid, 'USAGE'), has_type_privilege(NULL::oid, 'USAGE')",
    "UPDATE bt SET m = ARRAY['a']",
];

/// A value bound as its bytes, in binary, to a parameter of any type: what a receive function
/// refuses.
#[derive(Debug)]
struct Raw(&'static [u8]);

impl ToSql for Raw {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(self.0);
        Ok(IsNull::No)
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    to_sql_checked!();
}

/// A statement and the values bound to it.
type Bound = (&'static str, &'static [Raw]);

/// Values bound to a statement Parse typed, run in the unnamed portal: rows, or the refusal of
/// the first value its receive function refuses, with the parameter in the CONTEXT.
const BOUND: &[Bound] = &[
    ("SELECT k FROM bt WHERE m = $1 ORDER BY k", &[Raw(b"ok")]),
    ("SELECT k FROM bt WHERE m = $1 ORDER BY k", &[Raw(b"meh")]),
    ("SELECT k FROM btc WHERE m = $1 ORDER BY k", &[Raw(b"ok")]),
    ("SELECT k FROM btc WHERE m = $1 ORDER BY k", &[Raw(b"meh")]),
    (
        "SELECT '1'::money = $1",
        &[Raw(&[0, 0, 0, 0, 0, 0, 0, 100])],
    ),
    (
        "SELECT '1.2.3.4'::inet = $1",
        &[Raw(&[2, 32, 0, 4, 1, 2, 3, 4])],
    ),
    (
        "SELECT '1.2.3.4'::inet = $1",
        &[Raw(&[9, 32, 0, 4, 1, 2, 3, 4])],
    ),
    (
        "SELECT '1.2.3.4'::inet = $1",
        &[Raw(&[2, 32, 0, 4, 1, 2, 3, 4, 5])],
    ),
    ("SELECT $1::int", &[Raw(&[0])]),
    ("SELECT $1::int", &[Raw(&[0, 0, 0, 0, 1])]),
    (
        "SELECT $1::int8, $2::int",
        &[Raw(&[0, 0, 0, 0, 0, 0, 0, 1]), Raw(&[0, 0])],
    ),
    ("SELECT $1::float8", &[Raw(&[0, 0])]),
    ("SELECT $1::bool", &[Raw(&[0, 1])]),
    ("SELECT $1::date", &[Raw(&[0])]),
    ("SELECT $1::uuid", &[Raw(&[0, 1, 2])]),
];

/// A refusal's words, the CONTEXT's portal named as the unnamed one: tokio-postgres numbers the
/// portals it binds across its connections.
fn refusal(e: &tokio_postgres::Error) -> String {
    match e.as_db_error() {
        Some(db) => {
            let context = db.where_().map(|w| match w.strip_prefix("portal \"") {
                Some(rest) => format!("named {}", rest.split_once("\" ").map_or(rest, |r| r.1)),
                None => w.to_owned(),
            });
            format!(
                "{} {} at {:?} context {context:?}",
                db.code().code(),
                db.message(),
                db.position()
            )
        }
        None => e.to_string(),
    }
}

/// The types Parse gives each statement's parameters, or its refusal.
async fn described(client: &Client) -> Vec<String> {
    let mut seen = Vec::new();
    for sql in DESCRIBED {
        seen.push(match client.prepare(sql).await {
            Ok(statement) => {
                let types: Vec<&str> = statement.params().iter().map(Type::name).collect();
                format!("{sql}: {types:?}")
            }
            Err(e) => format!("{sql}: {}", refusal(&e)),
        });
    }
    seen
}

/// Each of BOUND run in the unnamed portal, and in a named one (a transaction's).
async fn bound(client: &mut Client) -> Result<Vec<String>> {
    let mut seen = Vec::new();
    for (sql, values) in BOUND {
        let params: Vec<&(dyn ToSql + Sync)> =
            values.iter().map(|v| v as &(dyn ToSql + Sync)).collect();
        let statement = client.prepare(sql).await?;
        seen.push(match client.query(&statement, &params).await {
            Ok(rows) => {
                let rows: Vec<String> = (rows.iter())
                    .map(|row| format!("{:?}", row.try_get::<_, Option<i32>>(0).ok()))
                    .collect();
                format!("{sql}: {} rows {rows:?}", rows.len())
            }
            Err(e) => format!("{sql}: {}", refusal(&e)),
        });
        let transaction = client.transaction().await?;
        seen.push(match transaction.bind(&statement, &params).await {
            Ok(_) => format!("{sql}: bound"),
            Err(e) => format!("{sql}: {}", refusal(&e)),
        });
        let _ = transaction.rollback().await;
    }
    Ok(seen)
}

pub(crate) async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    let tables = format!(
        "CREATE TYPE bmood AS ENUM ('ok', 'sad'); CREATE TABLE bt ({COLUMNS}); \
         CREATE TABLE btc ({COLUMNS}) WITH (storage = 'columnstore')"
    );
    let rows = "INSERT INTO bt VALUES (1, 'ok', '1.2.3.4', '10/8', '1', '12:00+01'), \
                (2, 'sad', '::1', '1.2.3.0/24', '2.5', '13:00-02'); \
                INSERT INTO btc SELECT * FROM bt";
    exec(&ctx.agg, &tables).await?;
    exec(&ctx.agg, rows).await?;
    let result = async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS bindings_oracle CASCADE; CREATE SCHEMA bindings_oracle; \
                 SET search_path = bindings_oracle; {}; {rows}; RESET search_path",
                tables.replace(" WITH (storage = 'columnstore')", "")
            ))
            .await?;
        let mut strata_client = connect(&aggregator()?).await?;
        let mut oracle = connect(&meta()?).await?;
        exec(&oracle, "SET search_path = bindings_oracle").await?;
        let mut strata = described(&strata_client).await;
        let mut postgres = described(&oracle).await;
        strata.extend(answered(&strata_client, ANSWERED, true).await);
        postgres.extend(answered(&oracle, ANSWERED, true).await);
        wait_flushed(ctx, "btc").await?;
        strata.extend(bound(&mut strata_client).await?);
        postgres.extend(bound(&mut oracle).await?);
        let differs: Vec<String> = (strata.iter().zip(&postgres))
            .filter(|(a, b)| a != b)
            .map(|(a, b)| format!("strata    {a}\n  postgres  {b}"))
            .collect();
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    }
    .await;
    report.check(
        "parameters and literals as Postgres analyzes a statement: a parameter compared with a \
         cast of the cast's type (money, timetz, inet; a cidr's an inet), Parse refusing a \
         literal its type's input refuses, Bind refusing a value its receive function refuses \
         with the portal's parameter in the CONTEXT (enum labels, sizes; rowstore and \
         columnstore); interval(1), \"regclass\"('x'), named arguments in 42883's words, \
         pg_typeof a regtype, quote_literal and quote_nullable of any type, quote_ident, reg \
         types in operator messages, has_schema_privilege of no schema, an ARRAY at its ARRAY",
        result,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA bindings_oracle CASCADE")
        .await;
    exec(&ctx.agg, "DROP TABLE bt; DROP TABLE btc; DROP TYPE bmood").await?;
    Ok(())
}
