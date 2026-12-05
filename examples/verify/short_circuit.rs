//! AND and OR as Postgres evaluates them (part of T4): the right side only for the rows the left
//! side leaves open (AND: true or NULL; OR: false or NULL), so `c <> 0 AND 10 / c > 1` does not
//! divide by the zero its left side rejected; a WHERE's or HAVING's top-level ANDs stop at a NULL
//! too (ExecQual), an AND in a value goes on past it, after Postgres has put them cheapest first
//! (order_qual_clauses); CASE and COALESCE evaluate only the branch they take. Each statement runs on strata and on meta's Postgres 17 over VALUES, a rowstore
//! table (its filters run on the leaves) and a columnstore one read from segments (DataFusion's
//! filters, compiled or not); answers and SQLSTATEs must match.

use anyhow::{Result, ensure};
use tokio_postgres::{Client, SimpleQueryMessage};

use crate::common::*;
use crate::sql::{Ctx, explain, wait_flushed};

const COLUMNS: &str = "k int PRIMARY KEY, c int, d int, t text";

/// c is 0..3 by k with a NULL, d 0..2 with a NULL, t a number or not: every batch mixes rows
/// whose left side is true, false and NULL.
const ROWS: &str = "INSERT INTO {} VALUES (1, 0, 5, 'a'), (2, 2, NULL, '1'), (3, NULL, 0, 'x'), \
     (4, 5, 1, '2'), (5, 1, 0, 'y'); \
     INSERT INTO {} SELECT k, k % 4, k % 3, CASE WHEN k % 5 = 0 THEN 'z' ELSE k::text END \
     FROM generate_series(6, 60) k";

const VALUES: &[&str] = &[
    "SELECT c FROM (VALUES (0), (2)) v(c) WHERE c <> 0 AND 10 / c > 1",
    "SELECT c FROM (VALUES (0), (2)) v(c) WHERE c = 0 OR 10 / c > 1 ORDER BY c",
    "SELECT c, c <> 0 AND 10 / c > 1, c = 0 OR 10 / c > 1, NOT (c = 0 OR 10 / c > 1) \
     FROM (VALUES (0), (2), (NULL)) v(c) ORDER BY c",
    "SELECT c FROM (VALUES (0::numeric), (2)) v(c) WHERE c <> 0 AND 10 / c > 1",
    "SELECT c FROM (VALUES ('1'), ('x'), ('7')) v(c) WHERE c ~ '^[0-9]+$' AND c::int > 1 \
     ORDER BY c",
    // A WHERE stops at a NULL qual; the same AND as a value, under an OR or in an aggregate's
    // FILTER goes on and divides by zero, in Postgres too.
    "SELECT k FROM (VALUES (1, NULL::int, 0), (2, 2, 1)) v(k, c, d) WHERE c <> 0 AND 10 / d > 1",
    "SELECT k FROM (VALUES (1, NULL::int, 0), (2, 2, 1)) v(k, c, d) \
     WHERE c <> 0 AND d <> 5 AND 10 / d > 1",
    "SELECT k, c <> 0 AND 10 / d > 1 FROM (VALUES (1, NULL::int, 0), (2, 2, 1)) v(k, c, d)",
    "SELECT k FROM (VALUES (1, NULL::int, 0), (2, 2, 1)) v(k, c, d) \
     WHERE (c <> 0 AND 10 / d > 1) OR k = 2",
    "SELECT count(*) FILTER (WHERE c <> 0 AND 10 / d > 1) \
     FROM (VALUES (1, NULL::int, 0), (2, 2, 1)) v(k, c, d)",
    "SELECT k FROM (VALUES (1, NULL::int, 0), (2, 2, 1)) v(k, c, d) GROUP BY k, c, d \
     HAVING c <> 0 AND 10 / d > 1",
    // Postgres moves the NOT inside (`c <> 0 AND 10 / d >= 1`), two quals.
    "SELECT k FROM (VALUES (1, NULL::int, 0), (2, 2, 1)) v(k, c, d) \
     WHERE NOT (c = 0 OR 10 / d < 1)",
    "SELECT c FROM (VALUES (0), (2)) v(c) WHERE c <> 1 AND 10 / c > 1",
    // Postgres runs a WHERE's quals cheapest first (order_qual_clauses): `c <> 0` (one operator)
    // before `10 / c > 1` (two), whichever is written first.
    "SELECT c FROM (VALUES (0), (2)) v(c) WHERE 10 / c > 1 AND c <> 0",
];

/// Run on `{}` = the rowstore table and then the columnstore one.
const TABLE: &[&str] = &[
    "SELECT k FROM {} WHERE c <> 0 AND 10 / c > 1 ORDER BY k",
    "SELECT k FROM {} WHERE c = 0 OR 10 / c >= 2 ORDER BY k",
    "SELECT k, c <> 0 AND 10 / c > 1, c = 0 OR 10 / c >= 2 FROM {} ORDER BY k",
    "SELECT k FROM {} WHERE c <> 0 AND d <> 0 AND 10 / c + 10 / d > 1 ORDER BY k",
    "SELECT k FROM {} WHERE d = 0 OR c = 0 OR 10 / d + 10 / c > 1 ORDER BY k",
    "SELECT k FROM {} WHERE t ~ '^[0-9]+$' AND t::int > 1 ORDER BY k",
    "SELECT k FROM {} WHERE c::numeric <> 0 AND 10 / c::numeric > 1 ORDER BY k",
    // c NULL with d 0 (k 3): the WHERE stops at `c <> 0`.
    "SELECT k FROM {} WHERE c <> 0 AND (10 / c > 1 OR 10 / d > 1) ORDER BY k",
    "SELECT count(*) FILTER (WHERE c <> 0 AND 10 / c > 1), count(*) FROM {}",
    "SELECT c, count(*) FROM {} GROUP BY c HAVING c <> 0 AND 100 / c > 40 ORDER BY c",
    "SELECT k, CASE WHEN c = 0 THEN -1 ELSE 10 / c END, \
     COALESCE(CASE WHEN c = 0 THEN 7 END, 10 / c) FROM {} ORDER BY k",
    "SELECT k FROM {} WHERE c <> 1 AND 10 / c > 1",
    "SELECT k FROM {} WHERE 10 / c > 1 AND c <> 0 ORDER BY k",
    "SELECT k FROM {} WHERE 10 / c + 10 / d > 1 AND d <> 0 AND c <> 0 ORDER BY k",
    "SELECT c, count(*) FROM {} GROUP BY c HAVING 100 / c > 40 AND c <> 0 ORDER BY c",
    "SELECT a.k FROM {} a JOIN {} b ON a.k = b.k + 1 AND 10 / b.c > 1 AND b.c <> 0 ORDER BY 1",
];

pub(crate) async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    let tables = format!(
        "CREATE TABLE sc ({COLUMNS}); \
         CREATE TABLE scc ({COLUMNS}) WITH (storage = 'columnstore'); {}; {}",
        ROWS.replace("{}", "sc"),
        ROWS.replace("{}", "scc"),
    );
    exec(&ctx.agg, &tables).await?;
    let result = async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS short_circuit_oracle CASCADE; \
                 CREATE SCHEMA short_circuit_oracle; SET search_path = short_circuit_oracle; \
                 {}; RESET search_path",
                tables.replace(" WITH (storage = 'columnstore')", "")
            ))
            .await?;
        let strata = connect(&aggregator()?).await?;
        let oracle = connect(&meta()?).await?;
        exec(&oracle, "SET search_path = short_circuit_oracle").await?;
        let rowstore: Vec<String> = TABLE.iter().map(|s| s.replace("{}", "sc")).collect();
        let segments: Vec<String> = TABLE.iter().map(|s| s.replace("{}", "scc")).collect();
        wait_flushed(ctx, "scc").await?;
        let compiled = &segments[0];
        let plan = explain(ctx, compiled).await?;
        ensure!(plan.contains("jit("), "not compiled: {compiled}\n{plan}");
        let statements: Vec<&str> = (VALUES.iter().copied())
            .chain(rowstore.iter().map(String::as_str))
            .chain(segments.iter().map(String::as_str))
            .collect();
        let mut differs = Vec::new();
        for sql in statements {
            let (a, b) = (answer(&strata, sql).await, answer(&oracle, sql).await);
            if a != b {
                differs.push(format!("{sql}\n  strata    {a}\n  postgres  {b}"));
            }
        }
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    }
    .await;
    report.check(
        "AND and OR evaluate their right side only for the rows their left side leaves open, a \
         WHERE's and HAVING's top-level ANDs stop at NULL, CASE and COALESCE only the branch \
         taken, as Postgres: no division by zero or cast failure in a row Postgres skips, the \
         same ones where it does not, over VALUES, rowstore and columnstore, compiled or not",
        result,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA short_circuit_oracle CASCADE")
        .await;
    exec(&ctx.agg, "DROP TABLE sc; DROP TABLE scc").await?;
    Ok(())
}

/// The rows, or the SQLSTATE alone: a worker's error names the worker in its message.
async fn answer(client: &Client, sql: &str) -> String {
    match client.simple_query(sql).await {
        Ok(messages) => {
            let rows: Vec<String> = messages
                .iter()
                .filter_map(|m| match m {
                    SimpleQueryMessage::Row(row) => Some(
                        (0..row.len())
                            .map(|i| row.get(i).unwrap_or("NULL"))
                            .collect::<Vec<_>>()
                            .join("|"),
                    ),
                    _ => None,
                })
                .collect();
            format!("{rows:?}")
        }
        Err(e) => match e.as_db_error() {
            Some(db) => format!("ERROR {}", db.code().code()),
            None => format!("ERROR {e}"),
        },
    }
}
