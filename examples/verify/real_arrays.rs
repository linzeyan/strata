//! real[] apart from vector (15g-6c-3e), part of T4: real[] columns of rowstore and columnstore
//! (segment) tables, literals, casts, ARRAY, array_agg, unnest, subscripts, `||` and the array
//! functions, comparisons, ORDER BY, GROUP BY, set operations, CTAS, views, COPY, the binary
//! format, prepared statements and the fast path; each statement answered alike by strata and by
//! meta's Postgres, in the same column types.

use anyhow::{Result, ensure};
use tokio_postgres::types::{FromSql, Type};
use tokio_postgres::{Client, SimpleQueryMessage};

use crate::common::*;
use crate::sql::{Ctx, answers, copy_in, copy_out, wait_flushed};

const COLUMNS: &str = "k int, a real[], b real[][], f real";

const WORKER_COLUMNS: &str = "k int NOT NULL, a real[]";

const JOINS: &[&str] = &[
    "INSERT INTO rwa VALUES (1, '{1.5,2.5}'), (2, '{3.5}'), (3, NULL)",
    "INSERT INTO rwb VALUES (1, '{0.5}'), (2, ARRAY[4.5::real]), (3, '{}')",
];

/// A join of columnstore tables, which the workers run (Worker::join).
const JOIN: &str = "SELECT x.k, x.a, y.a, x.a || y.a, pg_typeof(x.a || y.a) FROM rwa x JOIN rwb y ON x.k = y.k ORDER BY 1";

const ROWS: &[&str] = &[
    "INSERT INTO rr VALUES (1, '{1.5,2.5}', '{{1,2},{3,4}}', 1.5), (2, ARRAY[3.5::real, NULL], NULL, NULL), (3, NULL, NULL, 2.5), (4, '{}', '{}', 0), (5, '{NaN,Infinity,-Infinity,1e-38,3.4e38,0.1}', NULL, 'NaN')",
    "INSERT INTO rc SELECT * FROM rr",
];

/// Read from rowstore (`{t}` rr) and columnstore (rc) tables alike.
const READS: &[&str] = &[
    "SELECT k, a, b, pg_typeof(a), pg_typeof(b) FROM {t} ORDER BY k",
    "SELECT k, a FROM {t} ORDER BY a, k",
    "SELECT k, a FROM {t} ORDER BY a DESC NULLS LAST, k",
    "SELECT k, a FROM {t} WHERE k = 1",
    "SELECT a[1], a[2:3], a[1:1], pg_typeof(a[1:1]), pg_typeof(a[1]), b[2][1], b[1:1] FROM {t} ORDER BY k",
    "SELECT k, a || 9::real, 9::real || a, a || a, a || f, pg_typeof(a || 9::real) FROM {t} ORDER BY k",
    "SELECT k, array_append(a, 1), array_prepend(1, a), array_cat(a, a), array_remove(a, 1.5), array_replace(a, 1.5, 7), pg_typeof(array_append(a, 1)) FROM {t} ORDER BY k",
    "SELECT k, a = '{1.5,2.5}', a < '{2}', a @> '{1.5}', a && '{3.5}', 1.5::real = ANY(a), 2::real > ALL(a) FROM {t} ORDER BY k",
    "SELECT array_agg(f ORDER BY k), pg_typeof(array_agg(f)) FROM {t}",
    "SELECT array_agg(x ORDER BY x), pg_typeof(array_agg(x)) FROM (SELECT unnest(a) x FROM {t}) s",
    "SELECT k, array_agg(f) OVER (ORDER BY k) FROM {t} ORDER BY k",
    "SELECT u, pg_typeof(u) FROM {t}, unnest(a) u ORDER BY k, u",
    "SELECT k, u, pg_typeof(u) FROM (SELECT k, unnest(a) u FROM {t}) s ORDER BY k, u",
    "SELECT max(a), min(a) FROM {t}",
    "SELECT DISTINCT a FROM {t} ORDER BY a",
    "SELECT a, count(*) FROM {t} GROUP BY a ORDER BY a",
    "SELECT a FROM {t} WHERE k = 1 UNION SELECT '{9}'::real[] ORDER BY 1",
    "SELECT a FROM {t} WHERE k = 1 UNION ALL SELECT ARRAY[8::real] ORDER BY 1",
    "SELECT coalesce(a, '{0}'), CASE WHEN k > 1 THEN a ELSE ARRAY[0::real] END FROM {t} ORDER BY k",
    "SELECT array_to_string(a, ','), array_length(a, 1), array_dims(a), cardinality(a), array_position(a, 2.5) FROM {t} ORDER BY k",
    "SELECT a::text, a::float8[], a::numeric[], a::text[] FROM {t} ORDER BY k",
    "SELECT to_json(a), to_jsonb(a), array_to_json(b) FROM {t} ORDER BY k",
    "SELECT k FROM {t} WHERE a = ARRAY[1.5::real, 2.5] ORDER BY k",
    "SELECT k FROM {t} WHERE a IS NULL ORDER BY k",
    "SELECT ts_rank(a || '{1,1}'::real[], to_tsvector('a b'), to_tsquery('a')) FROM {t} WHERE k = 1",
];

/// Statements of no table.
const LITERALS: &[&str] = &[
    "SELECT '{1.5,2}'::real[], pg_typeof('{1.5}'::real[])",
    "SELECT '{1.5}'::text[]::real[], pg_typeof('{1.5}'::text[]::real[])",
    "SELECT ARRAY[1.5::real, 2], pg_typeof(ARRAY[1.5::real])",
    "SELECT ARRAY[1.5]::real[], pg_typeof(ARRAY[1.5]::real[])",
    "SELECT pg_typeof(ARRAY[1.5::real, 2.5]), pg_typeof(ARRAY[1.5::real, 2.5::float8]), pg_typeof(ARRAY[1::real, 2])",
    "SELECT ARRAY[[1::real, 2], [3, 4]], pg_typeof(ARRAY[[1::real]])",
    "SELECT ARRAY[]::real[], pg_typeof(ARRAY[]::real[])",
    "SELECT ('{1.5,2.5}'::real[])[2], pg_typeof(('{1.5,2.5}'::real[])[2])",
    "SELECT '{1.5}'::real[] || 2.5::real, ARRAY[1::real] || ARRAY[2::real]",
    "SELECT '{1.5}'::real[] = '{1.5}'::real[], '{1}'::real[] < '{2}'::real[]",
    "SELECT unnest('{1.5,2.5}'::real[]), pg_typeof(unnest('{1.5}'::real[]))",
    "SELECT array_agg(x), pg_typeof(array_agg(x)) FROM (VALUES (1.5::real), (2.5)) v(x)",
    "SELECT '{1.5}'::real[]::float8[], '{1.5}'::float8[]::real[], '{1.5}'::real[]::text, '{1.5}'::numeric[]::real[]",
    "SELECT array_length('{1,2,3}'::real[], 1), cardinality('{1,2}'::real[])",
    "SELECT '{1.5,NULL}'::real[], '{{1.5},{2}}'::real[]",
    "SELECT '{1e40}'::real[]",
    "SELECT '{x}'::real[]",
    "SELECT string_to_array('1.5,2', ',')::real[]",
    "SELECT * FROM (VALUES ('{1}'::real[]), (ARRAY[2::real])) v(x) ORDER BY x",
    "SELECT x, pg_typeof(x) FROM (VALUES ('{1}'::real[]), ('{2}')) v(x) ORDER BY x",
    "SELECT ts_rank('{0.1,0.2,0.4,1.0}', to_tsvector('a b'), to_tsquery('a')), ts_rank('{0.1,0.2,0.4,1.0}'::real[], to_tsvector('a b'), to_tsquery('a'))",
    "PREPARE rp(real[]) AS SELECT $1, pg_typeof($1)",
    "EXECUTE rp('{1.5}')",
    "EXECUTE rp('{2.5}')",
    "DEALLOCATE rp",
];

/// Writes, of rowstore and columnstore tables alike, and what they leave.
const WRITES: &[&str] = &[
    "UPDATE {t} SET a = a || 0::real WHERE k = 1",
    "UPDATE {t} SET a[1] = 42 WHERE k = 2",
    "UPDATE {t} SET a = ARRAY[f] WHERE k = 3",
    "SELECT k, a FROM {t} ORDER BY k",
    "DELETE FROM {t} WHERE a = '{2.5}'",
    "SELECT k, a FROM {t} ORDER BY k",
];

/// CREATE TABLE AS and views of real[] columns and expressions.
const DERIVED: &[&str] = &[
    "CREATE TABLE rd AS SELECT k, a, a || 1::real AS c, ARRAY[k::real] AS d, array_agg(f) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS e, b FROM rr",
    "SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'rd'::regclass AND attnum > 0 ORDER BY attnum",
    "SELECT * FROM rd ORDER BY k",
    "SELECT k, a FROM rd ORDER BY a, k",
    "CREATE VIEW rv AS SELECT k, a, a[1] AS f, a || f AS g FROM rc",
    "SELECT * FROM rv ORDER BY k",
    "SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'rv'::regclass AND attnum > 0 ORDER BY attnum",
    "SELECT table_name, column_name, data_type, udt_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name IN ('rr', 'rd') AND column_name IN ('a', 'b', 'c') ORDER BY 1, 2",
    "DROP VIEW rv",
    "DROP TABLE rd",
];

/// The binary format's bytes, of any type.
struct Raw(Vec<u8>);

impl<'a> FromSql<'a> for Raw {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw.to_vec()))
    }

    fn accepts(_: &Type) -> bool {
        true
    }
}

/// Each column's described type and its value in binary, and the values' text.
async fn typed(client: &Client, sql: &str) -> String {
    let binary = match client.query(sql, &[]).await {
        Ok(rows) => rows
            .iter()
            .map(|row| {
                (0..row.len())
                    .map(|i| {
                        let value: Option<Raw> = row.get(i);
                        format!("{} {:?}", row.columns()[i].type_(), value.map(|v| v.0))
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            })
            .collect::<Vec<_>>()
            .join("; "),
        Err(e) => format!("{:?}", e.code()),
    };
    let text = match client.simple_query(sql).await {
        Ok(messages) => (messages.iter())
            .filter_map(|m| match m {
                SimpleQueryMessage::Row(row) => Some(
                    (0..row.len())
                        .map(|i| row.get(i).unwrap_or("NULL"))
                        .collect::<Vec<_>>()
                        .join("|"),
                ),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("; "),
        Err(e) => format!("{:?}", e.code()),
    };
    format!("{sql}: {binary} / {text}")
}

/// Statements whose column types and binary values are compared.
const TYPED: &[&str] = &[
    "SELECT k, a, b FROM {t} ORDER BY k",
    "SELECT a FROM {t} WHERE k = 1",
    "SELECT a || f, array_agg(f) OVER (ORDER BY k), a[1] FROM {t} ORDER BY k",
    "SELECT '{1.5,NULL}'::real[], ARRAY[1::real], '{{1}}'::real[]",
];

fn each_table(statements: &[&str]) -> Vec<String> {
    ["rr", "rc"]
        .iter()
        .flat_map(|t| statements.iter().map(move |sql| sql.replace("{t}", t)))
        .collect()
}

fn alike(strata: &[String], postgres: &[String]) -> Result<()> {
    crate::geo::alike(strata, postgres)
}

pub(crate) async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    exec(
        &ctx.agg,
        &format!(
            "CREATE TABLE rr ({COLUMNS}, PRIMARY KEY (k)); \
             CREATE TABLE rc ({COLUMNS}) WITH (storage = 'columnstore'); \
             CREATE TABLE rwa ({WORKER_COLUMNS}) WITH (shard_key = 'k', storage = 'columnstore'); \
             CREATE TABLE rwb ({WORKER_COLUMNS}) WITH (shard_key = 'k', storage = 'columnstore')"
        ),
    )
    .await?;
    let result = async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS real_arrays_oracle CASCADE; \
                 CREATE SCHEMA real_arrays_oracle; SET search_path = real_arrays_oracle; \
                 CREATE TABLE rr ({COLUMNS}, PRIMARY KEY (k)); CREATE TABLE rc ({COLUMNS}); \
                 CREATE TABLE rwa ({WORKER_COLUMNS}); CREATE TABLE rwb ({WORKER_COLUMNS}); \
                 RESET search_path"
            ))
            .await?;
        let strata = connect(&aggregator()?).await?;
        let oracle = connect(&meta()?).await?;
        exec(&oracle, "SET search_path = real_arrays_oracle").await?;
        let mut seen = answers(&strata, ROWS).await;
        let mut want = answers(&oracle, ROWS).await;
        wait_flushed(ctx, "rc").await?;
        let reads = each_table(READS);
        let reads: Vec<&str> = reads.iter().map(String::as_str).collect();
        seen.extend(answers(&strata, &reads).await);
        want.extend(answers(&oracle, &reads).await);
        seen.extend(answers(&strata, LITERALS).await);
        want.extend(answers(&oracle, LITERALS).await);
        let read = alike(&seen, &want);

        let typed_statements = each_table(TYPED);
        let (mut seen, mut want) = (Vec::new(), Vec::new());
        for sql in &typed_statements {
            seen.push(typed(&strata, sql).await);
            want.push(typed(&oracle, sql).await);
        }
        // A real[] bound in binary, its type taken from the statement's description.
        let bound =
            "SELECT $1::real[], pg_typeof($1::real[])::text, k FROM rr WHERE a = $1 ORDER BY k";
        let param: Vec<Option<f32>> = vec![Some(1.5), Some(2.5)];
        for (client, out) in [(&strata, &mut seen), (&oracle, &mut want)] {
            let rows = client.query(bound, &[&param]).await;
            out.push(match rows {
                Ok(rows) => (rows.iter())
                    .map(|row| {
                        let value: Option<Raw> = row.get(0);
                        let ty: Option<String> = row.try_get(1).ok();
                        let k: Option<i32> = row.try_get(2).ok();
                        format!(
                            "{} {:?} {ty:?} {k:?}",
                            row.columns()[0].type_(),
                            value.map(|v| v.0)
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("; "),
                Err(e) => format!("{:?}", e.code()),
            });
        }
        let binary = alike(&seen, &want);

        let copies = async {
            let out = "COPY (SELECT k, a, b FROM rr ORDER BY k) TO STDOUT";
            let text = copy_out(&strata, out).await?;
            ensure!(
                text == copy_out(&oracle, out).await?,
                "COPY TO: {}",
                String::from_utf8_lossy(&text)
            );
            let binary = "COPY (SELECT k, a, b FROM rr ORDER BY k) TO STDOUT (FORMAT binary)";
            let bytes = copy_out(&strata, binary).await?;
            ensure!(bytes == copy_out(&oracle, binary).await?, "COPY TO binary");
            for client in [&strata, &oracle] {
                exec(client, "CREATE TABLE rk (k int, a real[], b real[][])").await?;
                copy_in(client, "COPY rk FROM STDIN", &text).await?;
                copy_in(client, "COPY rk FROM STDIN (FORMAT binary)", &bytes).await?;
            }
            let back = ["SELECT k, a, b, pg_typeof(a) FROM rk ORDER BY k, a"];
            let alikeness = alike(
                &answers(&strata, &back).await,
                &answers(&oracle, &back).await,
            );
            for client in [&strata, &oracle] {
                exec(client, "DROP TABLE rk").await?;
            }
            alikeness?;
            // A composite's real[] attribute in Postgres's binary record: its type oid real[]'s.
            for client in [&strata, &oracle] {
                exec(
                    client,
                    "CREATE TYPE rt AS (x real[], y int); CREATE TABLE rtt (k int, r rt)",
                )
                .await?;
            }
            exec(
                &oracle,
                "INSERT INTO rtt VALUES (1, ROW('{1.5,2.5}', 7)), (2, ROW(NULL, 8))",
            )
            .await?;
            let record = copy_out(&oracle, "COPY rtt TO STDOUT (FORMAT binary)").await?;
            let copied = copy_in(&strata, "COPY rtt FROM STDIN (FORMAT binary)", &record).await;
            let back = ["SELECT k, r, (r).x, pg_typeof((r).x) FROM rtt ORDER BY k"];
            let alikeness = alike(
                &answers(&strata, &back).await,
                &answers(&oracle, &back).await,
            );
            for client in [&strata, &oracle] {
                exec(client, "DROP TABLE rtt; DROP TYPE rt").await?;
            }
            copied?;
            alikeness
        }
        .await;

        let derived = alike(
            &answers(&strata, DERIVED).await,
            &answers(&oracle, DERIVED).await,
        );
        let writes = each_table(WRITES);
        let writes: Vec<&str> = writes.iter().map(String::as_str).collect();
        let written = alike(
            &answers(&strata, &writes).await,
            &answers(&oracle, &writes).await,
        );
        let joins = async {
            let mut seen = answers(&strata, JOINS).await;
            let mut want = answers(&oracle, JOINS).await;
            wait_flushed(ctx, "rwa").await?;
            wait_flushed(ctx, "rwb").await?;
            let plan = rows(&strata, &format!("EXPLAIN {JOIN}")).await?;
            let plan: Vec<String> = plan.into_iter().map(|row| row.join(" ")).collect();
            let plan = plan.join("\n");
            ensure!(plan.contains("JOIN on the workers"), "{plan}");
            seen.extend(answers(&strata, &[JOIN]).await);
            want.extend(answers(&oracle, &[JOIN]).await);
            alike(&seen, &want)
        }
        .await;
        Ok::<_, anyhow::Error>((read, binary, copies, derived, written, joins))
    }
    .await;
    let not_reached = |e: &anyhow::Error| Err(anyhow::anyhow!("not reached: {e}"));
    let (read, binary, copies, derived, written, joins) = match result {
        Ok(checks) => checks,
        Err(e) => (
            not_reached(&e),
            not_reached(&e),
            not_reached(&e),
            not_reached(&e),
            not_reached(&e),
            not_reached(&e),
        ),
    };
    report.check(
        "real[] is real's array, not a vector: its columns of rowstore and columnstore tables, \
         literals, casts, ARRAY, array_agg, unnest, subscripts, `||` and the array functions, \
         comparisons, ORDER BY, GROUP BY, DISTINCT, UNION, VALUES, coalesce, CASE, PREPARE and \
         ts_rank's weights answer as Postgres's, pg_typeof real[]",
        read,
    );
    report.check(
        "real[] columns and expressions are described as real[] (FLOAT4_ARRAY) and sent in \
         Postgres's binary format, on the fast path too, and a real[] is bound in binary",
        binary,
    );
    report.check(
        "COPY writes real[] columns as Postgres does, in text and binary, and reads them back, \
         a composite's real[] attribute in binary too",
        copies,
    );
    report.check(
        "CREATE TABLE AS and views of real[] columns and expressions have real[] columns",
        derived,
    );
    report.check(
        "UPDATE and DELETE of real[] columns of rowstore and columnstore tables are Postgres's",
        written,
    );
    report.check(
        "a join of columnstore tables with real[] columns runs on the workers and answers \
         Postgres's real[]",
        joins,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA real_arrays_oracle CASCADE")
        .await;
    exec(
        &ctx.agg,
        "DROP TABLE rr; DROP TABLE rc; DROP TABLE rwa; DROP TABLE rwb",
    )
    .await?;
    Ok(())
}
