//! Wrong answers and wrong refusals found beside other steps (bugs1): array containment of a
//! NULL, IS DISTINCT FROM's precedence, an array column set to NULL on the leaves, assignments
//! between arrays and other types, numerics next to float arrays, float arrays cast to integer
//! arrays, NULLIF of a timetz and a time, the types of parameters of BETWEEN and of a bare
//! condition, oid alias types in IN and CASE, pg_typeof of an unknown, and SET's arguments;
//! each statement answered alike by strata and by meta's Postgres.

use anyhow::Result;

use crate::common::*;
use crate::sql::{Ctx, answers, wait_flushed};

const COLUMNS: &str = "k int, a int[], t text[], n int, f float8[]";

const ROWS: &[&str] = &[
    "INSERT INTO {t} VALUES (1, '{1,2}', '{x}', 5, '{1.5,2.5}'), (2, NULL, NULL, NULL, NULL), (3, '{}', '{}', 0, '{-0.5}')",
];

/// Of rowstore (`{t}` b1r) and columnstore (b1c) tables alike.
const READS: &[&str] = &[
    "SELECT k, a @> NULL, NULL <@ a, a && NULL, a @> NULL::int[], NULL::int[] <@ a, a @> a, '{1}' <@ a FROM {t} ORDER BY k",
    "SELECT k, a && a, a && '{1}', '{1}' && a FROM {t} ORDER BY k",
    "SELECT k FROM {t} WHERE k IS DISTINCT FROM 2 AND n > 1 ORDER BY k",
    "SELECT k, 1.5 = ANY(f), 2.5 = ANY(f), f || 2.5, 2.5 || f FROM {t} ORDER BY k",
    "SELECT k, f::int[], f::int8[], f::int2[] FROM {t} ORDER BY k",
    "SELECT k FROM {t} WHERE f::int[] = '{2,2}' ORDER BY k",
    "SELECT k, (SELECT count(*) FROM {t} x WHERE x.n > {t}.n), (SELECT max(x.k) FROM {t} x, {t} y WHERE x.k = {t}.k AND y.k = x.k) FROM {t} ORDER BY k",
];

const WRITES: &[&str] = &[
    "UPDATE {t} SET a = NULL WHERE k = 1",
    "UPDATE {t} SET t = NULL, a = NULL WHERE k = 3",
    "SELECT k, a, t FROM {t} ORDER BY k",
    "UPDATE {t} SET a = 1",
    "UPDATE {t} SET n = ARRAY[1,2]",
    "UPDATE {t} SET n = ARRAY['a']",
    "INSERT INTO {t} (k, a) VALUES (9, 1)",
    "UPDATE {t} SET t = ARRAY['a'] WHERE k = 1",
    "SELECT k, a, t, n FROM {t} ORDER BY k",
];

/// Statements of no table.
const LITERALS: &[&str] = &[
    "SELECT NULL <@ ARRAY[1], '{1}'::int[] @> NULL::int[], ARRAY[1] @> NULL, NULL::int[] && ARRAY[1]",
    "SELECT '{1}'::int[] <@ NULL, NULL @> '{1}'::int[]",
    "SELECT 1 WHERE 2 IS DISTINCT FROM 3 AND 1 < 15",
    "SELECT 2 IS NOT DISTINCT FROM 2 AND false, 1 IS DISTINCT FROM 1 OR true",
    "SELECT 1 IS DISTINCT FROM 2 = false, NULL IS NOT DISTINCT FROM NULL = true",
    "SELECT 1.5 = ANY('{1.5,2}'::float8[]), 1.5 = ANY('{1.5,2}'::real[]), 1.1 = ANY('{1.1}'::real[]), 1.5 <> ALL('{1.5}'::float8[])",
    "SELECT '{1}'::float8[] || 2.5, '{1}'::real[] || 2.5, 2.5 || '{1}'::float8[], pg_typeof('{1}'::real[] || 2.5)",
    "SELECT '{1.5,2.5,-1.5,-2.5,0.5}'::float8[]::int[], '{1.5,2.5,-1.5}'::real[]::int[]",
    "SELECT '{1.5,2.5}'::float8[]::int8[], '{1.5,2.5}'::float8[]::int2[], '{{1.5},{2.5}}'::float8[]::int[]",
    "SELECT '{1.5,NULL}'::float8[]::int[], NULL::float8[]::int[]",
    "SELECT true + 1",
    "SET TimeZone = 'UTC'",
    "SELECT NULLIF('12:00+00'::timetz, '12:00'::time), NULLIF('12:00+01'::timetz, '12:00'::time)",
    "SELECT NULLIF('12:00+00'::timetz, '12:00'), pg_typeof(NULLIF('12:00+01'::timetz, '12:00'::time))",
    "SET TimeZone = 'Asia/Taipei'",
    "SELECT NULLIF('12:00+08'::timetz, '12:00'::time), NULLIF('12:00+00'::timetz, '12:00'::time)",
    "RESET TimeZone",
    "SELECT 'int4'::regtype IN ('integer', 'text'), pg_typeof(1) IN ('integer', 'text')",
    "SELECT CASE pg_typeof(1) WHEN 'integer' THEN 'i' ELSE 'o' END",
    "SELECT pg_typeof(1) IN ('nosuchtype')",
    "SELECT to_regtype('int4') = 'integer'",
    "SELECT pg_typeof('a'), pg_typeof(NULL), pg_typeof('a'::text), pg_typeof(pg_typeof('a'))",
    "SELECT t.typname, (SELECT count(*) FROM pg_namespace n WHERE n.oid = t.typnamespace) FROM pg_type t WHERE t.oid < 30 ORDER BY t.oid",
    "SELECT t.typname, (SELECT count(*) FROM pg_namespace n, pg_class c WHERE n.oid = t.typnamespace AND c.oid = t.typrelid) FROM pg_type t WHERE t.oid < 30 ORDER BY t.oid",
    "SELECT t.typname, (SELECT n.nspname FROM pg_namespace n WHERE n.oid = t.typnamespace), (SELECT n.nspname AS ns FROM pg_namespace n WHERE n.oid = t.typnamespace), (SELECT n.nspname FROM pg_namespace n WHERE n.oid = t.typnamespace) AS x FROM pg_type t WHERE t.oid < 30 ORDER BY t.oid",
    "SET NAMES utf8",
    "SET NAMES 'utf8'",
    "SET client_encoding TO 'utf8', 'latin1'",
    "SET work_mem TO '1MB', '2MB'",
    "SET timezone TO 'UTC', 'x'",
    "SET nosuch.param TO 1, 2",
    "SET datestyle TO iso, mdy",
    "SHOW datestyle",
    "RESET datestyle",
];

/// Parameters' types, as PREPARE and the extended protocol's Parse resolve them.
const PREPARED: &[&str] = &[
    "PREPARE b1m AS SELECT $1 BETWEEN '1'::money AND '2'::money",
    "PREPARE b1n AS SELECT $1 NOT BETWEEN 1.5 AND $2",
    "PREPARE b1w AS SELECT 1 WHERE $1",
    "PREPARE b1h AS SELECT count(*) HAVING $1",
    "SELECT name, parameter_types::text FROM pg_prepared_statements WHERE name LIKE 'b1%' ORDER BY name",
    "EXECUTE b1m('1.5')",
    "EXECUTE b1w(true)",
    "EXECUTE b1w('f')",
    "DEALLOCATE ALL",
];

/// Statements whose parameters' types the extended protocol's Parse is told.
const PARSED: &[&str] = &[
    "SELECT $1 BETWEEN '1'::money AND '2'::money",
    "SELECT 1 WHERE $1",
    "SELECT 1 WHERE $1 AND $2",
];

/// Statements whose columns' names are compared: a correlated lookup's is its item's.
const NAMED: &[&str] = &[
    "SELECT t.typname, (SELECT n.nspname FROM pg_namespace n WHERE n.oid = t.typnamespace), (SELECT n.nspname AS ns FROM pg_namespace n WHERE n.oid = t.typnamespace), (SELECT n.nspname FROM pg_namespace n WHERE n.oid = t.typnamespace) AS x, (SELECT count(*) FROM pg_namespace n WHERE n.oid = t.typnamespace) FROM pg_type t",
];

async fn named(client: &tokio_postgres::Client) -> Vec<String> {
    let mut seen = Vec::new();
    for sql in NAMED {
        seen.push(match client.prepare(sql).await {
            Ok(statement) => format!(
                "{sql}: {:?}",
                (statement.columns().iter())
                    .map(|c| c.name().to_owned())
                    .collect::<Vec<_>>()
            ),
            Err(e) => format!("{sql}: {:?}", e.code()),
        });
    }
    seen
}

fn each_table(statements: &[&str]) -> Vec<String> {
    ["b1r", "b1c"]
        .iter()
        .flat_map(|t| statements.iter().map(move |sql| sql.replace("{t}", t)))
        .collect()
}

fn alike(strata: &[String], postgres: &[String]) -> Result<()> {
    crate::geo::alike(strata, postgres)
}

async fn parsed(client: &tokio_postgres::Client) -> Vec<String> {
    let mut seen = Vec::new();
    for sql in PARSED {
        seen.push(match client.prepare(sql).await {
            Ok(statement) => format!("{sql}: {:?}", statement.params()),
            Err(e) => format!("{sql}: {:?}", e.code()),
        });
    }
    seen
}

pub(crate) async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    exec(
        &ctx.agg,
        &format!(
            "CREATE TABLE b1r ({COLUMNS}, PRIMARY KEY (k)); \
             CREATE TABLE b1c ({COLUMNS}) WITH (storage = 'columnstore')"
        ),
    )
    .await?;
    let result = async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS bugs1_oracle CASCADE; \
                 CREATE SCHEMA bugs1_oracle; SET search_path = bugs1_oracle; \
                 CREATE TABLE b1r ({COLUMNS}, PRIMARY KEY (k)); CREATE TABLE b1c ({COLUMNS}); \
                 RESET search_path"
            ))
            .await?;
        let strata = connect(&aggregator()?).await?;
        let oracle = connect(&meta()?).await?;
        exec(&oracle, "SET search_path = bugs1_oracle").await?;
        let rows = each_table(ROWS);
        let rows: Vec<&str> = rows.iter().map(String::as_str).collect();
        let mut seen = answers(&strata, &rows).await;
        let mut want = answers(&oracle, &rows).await;
        wait_flushed(ctx, "b1c").await?;
        let reads = each_table(READS);
        let reads: Vec<&str> = reads.iter().map(String::as_str).collect();
        seen.extend(answers(&strata, &reads).await);
        want.extend(answers(&oracle, &reads).await);
        let read = alike(&seen, &want);

        let mut seen = answers(&strata, LITERALS).await;
        let mut want = answers(&oracle, LITERALS).await;
        seen.extend(named(&strata).await);
        want.extend(named(&oracle).await);
        let literal = alike(&seen, &want);

        let mut seen = answers(&strata, PREPARED).await;
        let mut want = answers(&oracle, PREPARED).await;
        seen.extend(parsed(&strata).await);
        want.extend(parsed(&oracle).await);
        let prepared = alike(&seen, &want);

        let writes = each_table(WRITES);
        let writes: Vec<&str> = writes.iter().map(String::as_str).collect();
        let written = alike(
            &answers(&strata, &writes).await,
            &answers(&oracle, &writes).await,
        );
        Ok::<_, anyhow::Error>((read, literal, prepared, written))
    }
    .await;
    let not_reached = |e: &anyhow::Error| Err(anyhow::anyhow!("not reached: {e}"));
    let (read, literal, prepared, written) = match result {
        Ok(checks) => checks,
        Err(e) => (
            not_reached(&e),
            not_reached(&e),
            not_reached(&e),
            not_reached(&e),
        ),
    };
    report.check(
        "of rowstore and columnstore tables, `@>`, `<@` and `&&` of a NULL array are NULL, IS \
         DISTINCT FROM binds tighter than AND, a numeric compares with and concatenates to a \
         float8[], and a float8[] cast to an integer array rounds as rint, as in Postgres",
        read,
    );
    report.check(
        "array containment of NULL, IS [NOT] DISTINCT FROM's precedence, numerics next to float \
         arrays, float arrays cast to integer arrays, `true + 1`, correlated catalog subqueries, NULLIF of a timetz and a time, \
         oid alias types in IN and CASE, pg_typeof of an unknown, SET NAMES and SET's one \
         argument answer as Postgres's",
        literal,
    );
    report.check(
        "a parameter of BETWEEN takes its bounds' type and a bare condition's is a boolean, in \
         PREPARE and in the extended protocol's Parse",
        prepared,
    );
    report.check(
        "an array column set to NULL on rowstore and columnstore tables, and assignments between \
         an array and a scalar refused with Postgres's 42804",
        written,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA bugs1_oracle CASCADE")
        .await;
    exec(&ctx.agg, "DROP TABLE b1r; DROP TABLE b1c").await?;
    Ok(())
}
