//! Aggregates computed on the leaves and workers (6j, design D15), part of T4: each statement is
//! answered alike by strata and by meta's Postgres, of a rowstore table and of a columnstore one
//! whose rows are partly in segments, partly hot; and the plan of each one that should run as a
//! partial aggregate shows it does (`partial=true`), so that a pushdown which silently fell back
//! to the aggregator fails here.

use anyhow::{Result, ensure};

use crate::common::*;
use crate::geo::alike;
use crate::sql::{Ctx, answers, wait_flushed};

const COLUMNS: &str = "id int8 NOT NULL, g int4, s int2, i int4, b int8, f8 float8, f4 real, \
                       n numeric(10,2), ok bool, t text";

/// Rows `lo..=hi` of `{t}`. Floats are multiples of 0.25 small enough that every sum is exact in
/// any order; b's sum leaves int8's range, as Postgres's sum(int8), a numeric, may.
fn insert(lo: i64, hi: i64) -> String {
    format!(
        "INSERT INTO {{t}} SELECT v, v % 5, (v % 300)::int2, v * 7 % 1000, \
         v * 9000000000000000, (v % 89) * 0.25, (v % 13) * 0.5, (v % 1000) / 3.0, v % 3 <> 0, \
         'k' || (v % 11) FROM generate_series({lo}, {hi}) v"
    )
}

/// `{t}` the table; whether the plan reads a partial aggregate.
const READS: &[(&str, bool)] = &[
    // An alias, a filter through it.
    (
        "SELECT count(*) AS c, sum(x.i), avg(x.n), max(x.t) FROM {t} x WHERE x.g = 1",
        true,
    ),
    // Expressions as arguments: computed by the leaves and over segment rows alike.
    (
        "SELECT sum(i * 2), sum(i + b), max(i - 3), min(f8 * 2), count(t || 'x'), avg(f8 / 2), \
         avg(i * 2), sum(s + 1) FROM {t}",
        true,
    ),
    // A cast of an integer to a float: summed as the float, not as the integer DataFusion's sum
    // would cast it to.
    (
        "SELECT sum(i::float8), sum(s::float8), sum(i::float4), pg_typeof(sum(i::float8)) FROM {t}",
        true,
    ),
    // A cast to an integer rounds halves to even (rint) on the leaves too.
    (
        "SELECT sum(f8::int8), sum(f4::int4), sum(round(f8)), max(round(f4)) FROM {t}",
        true,
    ),
    // Expressions as group keys, with HAVING and DISTINCT.
    (
        "SELECT g % 2 AS k, count(*), sum(i), avg(i) FROM {t} GROUP BY g % 2 ORDER BY 1",
        true,
    ),
    (
        "SELECT t || g AS k, count(*), min(i) FROM {t} WHERE g < 2 GROUP BY 1 ORDER BY 1",
        true,
    ),
    (
        "SELECT g, i % 3, count(*) FROM {t} GROUP BY g, i % 3 HAVING count(*) > 120 ORDER BY 1, 2",
        true,
    ),
    ("SELECT DISTINCT g % 3 FROM {t} ORDER BY 1", true),
    // count(DISTINCT): grouped by the argument first, on the leaves.
    ("SELECT count(DISTINCT g), count(DISTINCT g) FROM {t}", true),
    (
        "SELECT g, count(DISTINCT t), count(*) FROM {t} GROUP BY g ORDER BY 1",
        true,
    ),
    ("SELECT count(DISTINCT i % 7), sum(i) FROM {t}", true),
    ("SELECT count(DISTINCT g) FROM {t} WHERE id < 0", true),
    // bool_and, bool_or, every; of expressions, grouped, over no rows.
    (
        "SELECT bool_and(ok), bool_or(ok), every(ok), bool_and(i >= 0), bool_or(i > 990) FROM {t}",
        true,
    ),
    (
        "SELECT g, bool_and(ok), bool_or(i > 990), every(i >= 0) FROM {t} GROUP BY g ORDER BY 1",
        true,
    ),
    (
        "SELECT bool_and(ok), every(ok), bool_or(ok), count(*) FROM {t} WHERE id < 0",
        true,
    ),
    // Integer sums: sum(int8) a numeric past int8's range, sum(int4) and sum(int2) int8s.
    (
        "SELECT sum(b), avg(b), sum(i), sum(s), sum(b) / 2 FROM {t}",
        true,
    ),
    (
        "SELECT pg_typeof(sum(b)), pg_typeof(sum(i)), pg_typeof(sum(s)), pg_typeof(every(ok)) \
         FROM {t}",
        true,
    ),
    // stddev and variance: numerics exact, of integers and numeric; float8s of real and double
    // precision, the leaves' float8_accum states merged as float8_combine merges them.
    (
        "SELECT stddev(i), variance(i), stddev_pop(i), var_pop(i), stddev_samp(i), var_samp(i) \
         FROM {t}",
        true,
    ),
    (
        "SELECT stddev(b), variance(b), stddev(s), var_pop(s), stddev(n), variance(n), \
         var_pop(n) FROM {t}",
        true,
    ),
    (
        "SELECT g, stddev(i), var_samp(n), stddev_pop(i % 7 * 2) FROM {t} GROUP BY g ORDER BY 1",
        true,
    ),
    (
        "SELECT stddev(i), variance(f8), stddev(n), var_pop(f4) FROM {t} WHERE id = 1",
        true,
    ),
    (
        "SELECT stddev(i), var_pop(f8), stddev_pop(n) FROM {t} WHERE id < 0",
        true,
    ),
    (
        "SELECT pg_typeof(stddev(i)), pg_typeof(stddev(f4)), pg_typeof(stddev(n)), \
         pg_typeof(variance(b)), pg_typeof(var_pop(s)) FROM {t}",
        true,
    ),
    // Partitions accumulate their own rows and are combined, so the last digits of a
    // float result follow the partition order, as in Postgres's parallel aggregates.
    (
        "SELECT round(var_pop(f8)::numeric, 9), round(stddev(f4)::numeric, 9), \
         round(variance(f8 * 2)::numeric, 9), round(stddev_samp(f8)::numeric, 9) FROM {t}",
        true,
    ),
    (
        "SELECT g, round(var_pop(f8)::numeric, 9), round(stddev(f4)::numeric, 9) \
         FROM {t} GROUP BY g ORDER BY 1",
        true,
    ),
    // DISTINCT: each value once, in their order, as Postgres sorts them.
    (
        "SELECT stddev(DISTINCT g), variance(DISTINCT f8), var_pop(DISTINCT n), \
         stddev_pop(DISTINCT s) FROM {t}",
        false,
    ),
    // One DISTINCT argument beside count and sum: not grouped by it on the leaves either.
    (
        "SELECT stddev(DISTINCT f8), var_pop(DISTINCT f8), count(*), sum(i) FROM {t}",
        false,
    ),
    // A moving frame: computed again from its rows, in order.
    (
        "SELECT id, stddev(i) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), \
         variance(f8) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), \
         var_pop(n) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) \
         FROM {t} WHERE id < 9 ORDER BY id",
        false,
    ),
    // NaN and infinities, float8's overflow, a type without these functions.
    (
        "SELECT variance(x), stddev_pop(x) FROM (VALUES (1.5::numeric), ('Infinity'), (2)) v(x)",
        false,
    ),
    (
        "SELECT variance(x), stddev_pop(x) FROM (VALUES (1.5::float8), ('Infinity'), (2)) v(x)",
        false,
    ),
    (
        "SELECT var_samp(x), var_pop(x) FROM (VALUES ('NaN'::numeric), (2)) v(x)",
        false,
    ),
    (
        "SELECT variance(x) FROM (VALUES (1e308::float8), (1e308)) v(x)",
        false,
    ),
    ("SELECT stddev(t) FROM {t}", false),
    // Two DISTINCT arguments: DataFusion aggregates the rows itself.
    (
        "SELECT count(DISTINCT g), count(DISTINCT t) FROM {t}",
        false,
    ),
];

pub(crate) async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    exec(
        &ctx.agg,
        &format!(
            "CREATE TABLE agr ({COLUMNS}) WITH (shard_key = 'id'); \
             CREATE TABLE agc ({COLUMNS}) WITH (shard_key = 'id', storage = 'columnstore')"
        ),
    )
    .await?;
    let result = async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS aggregates_oracle CASCADE; \
                 CREATE SCHEMA aggregates_oracle; SET search_path = aggregates_oracle; \
                 CREATE TABLE agr ({COLUMNS}); CREATE TABLE agc ({COLUMNS}); RESET search_path"
            ))
            .await?;
        let strata = connect(&aggregator()?).await?;
        let oracle = connect(&meta()?).await?;
        exec(&oracle, "SET search_path = aggregates_oracle").await?;
        let null =
            "INSERT INTO {t} VALUES (0, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)";
        for t in ["agr", "agc"] {
            for sql in [insert(1, 600), null.to_owned()] {
                exec(&strata, &sql.replace("{t}", t)).await?;
                exec(&oracle, &sql.replace("{t}", t)).await?;
            }
        }
        wait_flushed(ctx, "agc").await?;
        // Hot rows after the segments: both kinds of partials in one answer.
        for t in ["agr", "agc"] {
            let sql = insert(601, 1000).replace("{t}", t);
            exec(&strata, &sql).await?;
            exec(&oracle, &sql).await?;
        }
        let statements: Vec<String> = ["agr", "agc"]
            .iter()
            .flat_map(|t| READS.iter().map(move |(sql, _)| sql.replace("{t}", t)))
            .collect();
        let statements: Vec<&str> = statements.iter().map(String::as_str).collect();
        let reads = alike(
            &answers(&strata, &statements).await,
            &answers(&oracle, &statements).await,
        );
        let plans = async {
            let mut wrong = Vec::new();
            for t in ["agr", "agc"] {
                for (sql, pushed) in READS {
                    let sql = sql.replace("{t}", t);
                    // A refused statement has no plan.
                    let plan = (rows(&strata, &format!("EXPLAIN {sql}")).await).unwrap_or_default();
                    let plan: Vec<String> = plan.into_iter().map(|row| row.join(" ")).collect();
                    let partial = plan.iter().any(|line| line.contains("partial=true"));
                    if partial != *pushed {
                        wrong.push(format!("{sql}: partial={partial}, want {pushed}"));
                    }
                }
            }
            ensure!(wrong.is_empty(), "{}", wrong.join("\n"));
            Ok(())
        }
        .await;
        Ok::<_, anyhow::Error>((reads, plans))
    }
    .await;
    let (reads, plans) = match result {
        Ok(checks) => checks,
        Err(e) => (
            Err(anyhow::anyhow!("not reached: {e}")),
            Err(anyhow::anyhow!("not reached: {e}")),
        ),
    };
    report.check(
        "aggregates of a table alias, of expressions, grouped by expressions, count(DISTINCT), \
         bool_and, bool_or and every, stddev and variance, and integer sums past int8's range answer as Postgres, of \
         rowstore and columnstore (segment and hot) rows",
        reads,
    );
    report.check(
        "those aggregates run as partial aggregates on the leaves and workers; two DISTINCT \
         arguments do not",
        plans,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA aggregates_oracle CASCADE")
        .await;
    exec(&ctx.agg, "DROP TABLE agr; DROP TABLE agc").await?;
    Ok(())
}
