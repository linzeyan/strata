//! The geometric types' follow-ups (6h-6g-7), part of T4: subscripts cast to integer and
//! subscripted assignment, geometric comparisons of a subquery, `~=` and `&&` with ANY, arrays
//! of arrays on the fast path, array literals with explicit bounds, a record cast to text,
//! `"char"` compared with an unknown, and a join on the workers in the session's settings; each
//! statement answered alike by strata and by meta's Postgres, of rowstore and columnstore
//! (segment) columns.

use anyhow::{Result, ensure};

use crate::common::*;
use crate::geo::alike;
use crate::sql::{Ctx, answers, sqlstate, wait_flushed};

const COLUMNS: &str = "k int, p point, b box, s lseg, n line, c circle, pa path, a int[], \
                       t text[], m int[][], ch \"char\", f float8, d date, x text";

const ROWS: &[&str] = &[
    "INSERT INTO fr VALUES (1, '(1,2)', '(2,2),(0,0)', '[(0,0),(1,1)]', '{1,2,3}', '<(0,0),1>', '[(0,0),(1,1)]', '{1,2,3}', '{x,y}', '{{1,2},{3,4}}', 'a', 0.30000000000000004, '2024-01-02', 'a b'), (2, '(2,2)', '(3,3),(1,1)', '[(0,0),(2,2)]', '{0,1,-2}', '<(0,0),2>', '[(0,0),(2,2),(3,3)]', '{}', '{z}', NULL, 'b', 1e30, NULL, 'x\"y'), (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    "INSERT INTO fc SELECT * FROM fr",
];

/// Reads of both tables, fr a rowstore and fc a columnstore read from its segments.
const READS: &[&str] = &[
    // transformContainerSubscripts: each subscript cast to int4 as an assignment casts.
    "SELECT (point '(1,2)')[1.6], (point '(1,2)')[0.4], (point '(1,2)')[1::int2], (point '(1,2)')[1::int8], (point '(1,2)')[0.5::numeric], (point '(1,2)')['1'], (point '(1,2)')[0.6::float4], (point '(1,2)')[NULL]",
    "SELECT (point '(1,2)')[true]",
    "SELECT (point '(1,2)')['1'::text]",
    "SELECT (point '(1,2)')[3000000000]",
    "SELECT (point '(1,2)')['1.5']",
    "SELECT (box '(1,1),(0,0)')[1::oid], (lseg '[(1,2),(3,4)]')[0.7], (line '{1,2,3}')[2.4]",
    "SELECT (array[1,2])[1.6], (array[1,2])[1.4], (array[1,2])['2'], (array[[1,2],[3,4]])[2][1.5], (array[1,2,3])[1.5:2.6], (array[1,2,3])[:'2'], pg_typeof((array[1,2])['1'])",
    "SELECT (array[1,2])[true]",
    "SELECT (array[1,2])['x']",
    "SELECT (array[1,2])[1::money]",
    "SELECT (array[1,2])[3000000000]",
    "SELECT (array[1,2,3])[true:2]",
    "SELECT (array[1,2,3])[2:3000000000]",
    "SELECT k, p[0.6], b[1.2], s[0.2], a[1.6], t['1'], m[2][0.6], a[k::float8 + 0.5], p[k - 1.5] FROM fr ORDER BY k",
    "SELECT k, p[0.6], b[1.2], s[0.2], a[1.6], t['1'], m[2][0.6], a[k::float8 + 0.5], p[k - 1.5] FROM fc ORDER BY k",
    "SELECT k FROM fr WHERE a[1.6] = 2 OR p[0.6] = 2 ORDER BY k",
    "SELECT k FROM fc WHERE a[1.6] = 2 OR p[0.6] = 2 ORDER BY k",
    // IN, NOT IN, ANY and ALL of a subquery by the geometric operator.
    "SELECT k FROM fr WHERE b IN (SELECT box '(1,1),(0,0)' UNION ALL SELECT box '(9,9),(8,8)') ORDER BY k",
    "SELECT k FROM fr WHERE b = ANY (SELECT b FROM fc WHERE k = 1) ORDER BY k",
    "SELECT k FROM fc WHERE b < ANY (SELECT b FROM fr) ORDER BY k",
    "SELECT k FROM fc WHERE b <= ALL (SELECT b FROM fc WHERE b IS NOT NULL) ORDER BY k",
    "SELECT k FROM fr WHERE c <> ALL (SELECT c FROM fc WHERE k = 1) ORDER BY k",
    "SELECT k FROM fc WHERE b NOT IN (SELECT b FROM fr WHERE k = 1) ORDER BY k",
    "SELECT k FROM fr WHERE p IN (SELECT p FROM fr)",
    "SELECT k FROM fc WHERE s IN (SELECT s FROM fr WHERE k = 2) ORDER BY k",
    "SELECT k FROM fr WHERE pa IN (SELECT pa FROM fc WHERE k = 1) ORDER BY k",
    "SELECT k FROM fc WHERE c IN (SELECT c FROM fc WHERE k = 2) ORDER BY k",
    "SELECT k, b IN (SELECT b FROM fr WHERE k = 9), b NOT IN (SELECT b FROM fr WHERE k = 9), b = ALL (SELECT b FROM fr WHERE k = 9), b IN (SELECT b FROM fr), b = ANY (SELECT NULL::box) FROM fr ORDER BY k",
    "SELECT k, (SELECT count(*) FROM fc o WHERE o.b = ANY (SELECT i.b FROM fr i WHERE i.k = o.k)) FROM fr ORDER BY k",
    "SELECT k FROM fr o WHERE b IN (SELECT i.b FROM fc i WHERE i.k <> o.k) ORDER BY k",
    "SELECT k FROM fr WHERE b IN (SELECT '(2,2),(0,0)')",
    "SELECT k FROM fr WHERE b IN (SELECT s FROM fr)",
    "SELECT k FROM fr WHERE b = ANY (SELECT c FROM fr)",
    // The other operators with ANY and ALL, of subqueries and arrays.
    "SELECT k FROM fr WHERE p ~= ANY (SELECT p FROM fc WHERE k = 2) ORDER BY k",
    "SELECT k FROM fc WHERE b && ANY (SELECT b FROM fr WHERE k = 2) ORDER BY k",
    "SELECT k FROM fr WHERE c && ALL (SELECT c FROM fc WHERE k = 1) ORDER BY k",
    "SELECT k FROM fc WHERE p ~= ANY (ARRAY[point '(1,2)', point '(5,5)']) ORDER BY k",
    "SELECT k FROM fr WHERE p ~= ALL (ARRAY[point '(1,2)', point '(5,5)']) ORDER BY k",
    "SELECT k FROM fc WHERE b && ANY (ARRAY[box '(1,1),(0,0)']) ORDER BY k",
    "SELECT k FROM fr WHERE b && ALL (ARRAY[box '(1,1),(0,0)', box '(3,3),(2.5,2.5)']) ORDER BY k",
    "SELECT k FROM fc WHERE p <@ ANY (ARRAY[box '(1,2),(0,0)']) ORDER BY k",
    "SELECT k FROM fr WHERE b @> ANY ('{(1,1),(0,0);(9,9),(8,8)}'::box[]) ORDER BY k",
    "SELECT k FROM fc WHERE p ~= ANY ('{\"(1,2)\"}') ORDER BY k",
    "SELECT k FROM fr WHERE p << ANY (ARRAY[point '(1.5,0)']) ORDER BY k",
    "SELECT k, p ~= ANY (ARRAY[NULL::point, point '(1,2)']), p ~= ALL ('{}'::point[]), p ~= ANY (NULL::point[]) FROM fc ORDER BY k",
    "SELECT 1 ~= ANY (ARRAY[1])",
    "SELECT k FROM fr WHERE p ~= ANY (ARRAY[box '(1,1),(0,0)'])",
    // Explicit bounds of lower bound 1, and ReadArrayDimensions's refusals.
    "SELECT '[1:2]={1,2}'::int[], '[1:2][1:1]={{1},{2}}'::int[], '[2]={1,2}'::int[], '[1:2]={1,2}'::int[][], ' [1:2] = {1,2}'::text[], '[+1:02]={1,2}'::int[]",
    "SELECT '[1:1] [1:2] = {{\"a\",NULL}}'::text[], '[1:2]={(1,1),(0,0);(2,2),(0,0)}'::box[], ('[1:2]={1,2}'::int[])[2], array_dims('[1:2]={1,2}'::int[]), '[1:2]={1,2}'::int[] = '{1,2}'",
    "SELECT '[1:3]={1,2}'::int[]",
    "SELECT '[1:2]={{1},{2}}'::int[]",
    "SELECT '[1:0]={}'::int[]",
    "SELECT '[1:1]={}'::int[]",
    "SELECT '[1:2={1,2}'::int[]",
    "SELECT '[1:2] {1,2}'::int[]",
    "SELECT '[1:2]= x'::int[]",
    "SELECT '[a:2]={1,2}'::int[]",
    "SELECT '[]={1}'::int[]",
    "SELECT '[1:]={1}'::int[]",
    "SELECT '[ 1 : 2 ]={1,2}'::int[]",
    "SELECT '[2:1]={1,2}'::int[]",
    "SELECT '[1:2][1:1]={1,2}'::int[]",
    "SELECT '[1:2]={1,2}x'::int[]",
    "SELECT '[99999999999:1]={1}'::int[]",
    "SELECT '[1:2147483647]={1}'::int[]",
    "SELECT '[1:1][1:1][1:1][1:1][1:1][1:1][1:1]={{{{{{{1}}}}}}}'::int[]",
    "SELECT k FROM fr WHERE a = '[1:3]={1,2,3}' ORDER BY k",
    // A record as text, record_out's quoting and the session's styles, on the aggregator.
    "SELECT k, row(f)::text, row(f, x, k)::text, row(x)::text, (k, f, d)::text, row(d, ch, b)::text FROM fr ORDER BY k",
    "SELECT k, row(f)::text, row(f, x, k)::text, row(x)::text, (k, f, d)::text, row(d, ch, b)::text FROM fc ORDER BY k",
    "SELECT row(1, 'a')::text, row(NULL)::text, row(NULL, NULL)::text, (1, 2.5, 'x')::text, row(1, row(2, 'a b'))::text, row(array[1,2])::text, row(1)::varchar, row(1)::varchar(3), pg_typeof(row(1)::text)",
    "SELECT row(date '2024-01-02', interval '1 day', true, '\\x01'::bytea, '{\"a\": 1}'::jsonb, 'é,'::text)::text",
    "SELECT k FROM fr WHERE row(f)::text = '(0.3)'",
    "SELECT k FROM fc WHERE row(f, x)::text LIKE '(1e+30,%' ORDER BY k",
    "SET extra_float_digits = 0",
    "SELECT k, row(f)::text FROM fr ORDER BY k",
    "SELECT k FROM fc WHERE row(f)::text = '(0.3)'",
    "RESET extra_float_digits",
    "SET DateStyle = German",
    "SELECT k, row(d)::text FROM fc ORDER BY k",
    "RESET DateStyle",
    // "char" compared with an unknown: charin's first byte.
    "SELECT k FROM fr WHERE ch = 'abc'",
    "SELECT k FROM fc WHERE ch = 'abc'",
    "SELECT k FROM fr WHERE ch <> 'abc' ORDER BY k",
    "SELECT k FROM fc WHERE ch IN ('abc', 'bcd') ORDER BY k",
    "SELECT k FROM fr WHERE ch < 'bzz' ORDER BY k",
    "SELECT k FROM fc WHERE 'abc' = ch",
    "SELECT k FROM fr WHERE ch = ANY ('{abc,xyz}') ORDER BY k",
    "SELECT k FROM fc WHERE ch = ANY ('{bcd}') ORDER BY k",
    "SELECT k FROM fr WHERE ch = 'abc'::varchar",
    "SELECT k FROM fc WHERE ch BETWEEN 'aaa' AND 'azz'",
    "SELECT k FROM fr WHERE ch = '' ORDER BY k",
    "SELECT k FROM fc WHERE ch LIKE 'a%'",
    "SELECT k, ch = 'abc', ch = 'abc'::text, ch IN ('bxx') FROM fc ORDER BY k",
    // Arrays of arrays on the fast path (`WHERE k = 1`, one partition).
    "SELECT ARRAY[a, a] FROM fr WHERE k = 1",
    "SELECT ARRAY[p, p], ARRAY[ARRAY[p], ARRAY[p]], ARRAY[ARRAY[k]], string_to_array(x, ' ') FROM fr WHERE k = 1",
    "SELECT ARRAY[a, a], ARRAY[t] FROM fr WHERE k = 2",
    "SELECT k, ARRAY[m, m] FROM fr WHERE k = 1",
];

/// Subscripted assignment of `{t}`, each table: transformAssignmentIndirection's types and
/// places, array_subscript_assign's fixed-length values and array_set_element's arrays.
const ASSIGNMENTS: &[&str] = &[
    "UPDATE {t} SET p[0] = 10, b[0] = '(7,8)', s[1] = point '(5,5)', n[2] = 9 WHERE k = 1",
    "SELECT k, p, b, s, n FROM {t} ORDER BY k",
    "UPDATE {t} SET b[0][0] = 9",
    "UPDATE {t} SET b[0][0] = '(1,1)'",
    "UPDATE {t} SET p[2] = 1",
    "UPDATE {t} SET p[NULL] = 1",
    "UPDATE {t} SET p[0] = NULL WHERE k = 1",
    "UPDATE {t} SET b[0] = NULL, s[1] = NULL WHERE k = 1",
    "SELECT k, p, b, s, n FROM {t} ORDER BY k",
    "UPDATE {t} SET c[0] = 1",
    "UPDATE {t} SET p[1:1] = 1",
    "UPDATE {t} SET p[0] = 'x'",
    "UPDATE {t} SET p[0] = true",
    "UPDATE {t} SET p[0] = '5', p[1] = 6.5 WHERE k = 1",
    "UPDATE {t} SET p[0] = 1, p = '(0,0)'",
    "UPDATE {t} SET p = '(0,0)', p[0] = 1",
    "UPDATE {t} SET p[1.6] = 1",
    "UPDATE {t} SET p[true] = 1",
    "UPDATE {t} SET p[0] = p[1] + 1 WHERE k >= 2",
    "UPDATE {t} SET x[1] = 1",
    "SELECT k, p, b, s, n FROM {t} ORDER BY k",
    "UPDATE {t} SET a[2] = 20, t[1] = 'w' WHERE k = 1",
    "UPDATE {t} SET a[5] = 50 WHERE k = 1",
    "UPDATE {t} SET m[2][1] = 30 WHERE k = 1",
    "UPDATE {t} SET a[1] = 7, m[1][1] = 5, t[1] = NULL WHERE k = 3",
    "UPDATE {t} SET a[1] = 4 WHERE k = 2",
    "SELECT k, a, t, m FROM {t} ORDER BY k",
    "UPDATE {t} SET m[3][1] = 1 WHERE k = 1",
    "UPDATE {t} SET m[1] = 1 WHERE k = 1",
    "UPDATE {t} SET a[1][1] = 1 WHERE k = 1",
    "UPDATE {t} SET a[NULL] = 1",
    "UPDATE {t} SET a[1] = 'x'",
    "UPDATE {t} SET a[1] = true",
    "UPDATE {t} SET a[1] = 2.7, a[1.5] = 3 WHERE k = 1",
    "UPDATE {t} SET a[2] = a[1] * 10, a[3] = k WHERE k <= 2",
    "UPDATE {t} SET m[1][2] = NULL, m[2][2] = m[1][1] WHERE k = 1",
    "UPDATE {t} SET t[2] = NULL, t[1] = t[2] WHERE k = 1",
    "SELECT k, a, t, m FROM {t} ORDER BY k",
];

/// What Postgres answers with values strata has none of (an array of a lower bound other than 1
/// or of other dimensions than its column's, 4c-2), or does not plan: strata refuses them as not
/// supported.
const UNSUPPORTED: &[&str] = &[
    "SELECT '[0:1]={1,2}'::int[]",
    "SELECT '[1:1][0:1]={{1,2}}'::int[]",
    "UPDATE fr SET t[0] = 'z' WHERE k = 1",
    "UPDATE fc SET a[-1] = 4 WHERE k = 1",
    "UPDATE fr SET m[2][2] = 1 WHERE k = 2",
    "UPDATE fc SET m[1] = 1 WHERE k = 2",
    "UPDATE fr SET a[1:2] = '{7,8}'",
    "UPDATE fc SET p[0:1] = '(1,1)'",
];

const WORKER_COLUMNS: &str = "k int NOT NULL, d date, i interval, f float8";

/// A join of columnstore tables on the workers (Worker::join), its filters in the session's
/// DateStyle, IntervalStyle and extra_float_digits.
const JOINS: &[&str] = &[
    "INSERT INTO wa VALUES (1, '2024-01-02', '1 day 2 hours', 0.30000000000000004), (2, '2024-03-04', '3 hours', 0.1)",
    "INSERT INTO wb VALUES (1, '2024-01-02', '1 day', 0.30000000000000004), (2, '2024-05-06', '2 hours', 0.2)",
];

const JOINED: &[&str] = &[
    "SET DateStyle = German",
    "SELECT a.k FROM wa a JOIN wb b ON a.k = b.k WHERE a.d::text = '02.01.2024' ORDER BY 1",
    "SELECT a.k, b.d::text FROM wa a JOIN wb b ON a.k = b.k WHERE b.d::text LIKE '%.2024' ORDER BY 1",
    "RESET DateStyle",
    "SET IntervalStyle = iso_8601",
    "SELECT a.k FROM wa a JOIN wb b ON a.k = b.k WHERE a.i::text = 'P1DT2H' ORDER BY 1",
    "RESET IntervalStyle",
    "SET extra_float_digits = 0",
    "SELECT a.k FROM wa a JOIN wb b ON a.k = b.k WHERE b.f::text = '0.3' ORDER BY 1",
    "RESET extra_float_digits",
];

pub(crate) async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    exec(
        &ctx.agg,
        &format!(
            "CREATE TABLE fr ({COLUMNS}, PRIMARY KEY (k)); \
             CREATE TABLE fc ({COLUMNS}) WITH (storage = 'columnstore'); \
             CREATE TABLE wa ({WORKER_COLUMNS}) WITH (shard_key = 'k', storage = 'columnstore'); \
             CREATE TABLE wb ({WORKER_COLUMNS}) WITH (shard_key = 'k', storage = 'columnstore')"
        ),
    )
    .await?;
    let result = async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS geo_followups_oracle CASCADE; \
                 CREATE SCHEMA geo_followups_oracle; SET search_path = geo_followups_oracle; \
                 CREATE TABLE fr ({COLUMNS}, PRIMARY KEY (k)); CREATE TABLE fc ({COLUMNS}); \
                 CREATE TABLE wa ({WORKER_COLUMNS}); CREATE TABLE wb ({WORKER_COLUMNS}); \
                 RESET search_path"
            ))
            .await?;
        let strata = connect(&aggregator()?).await?;
        let oracle = connect(&meta()?).await?;
        exec(&oracle, "SET search_path = geo_followups_oracle").await?;
        let mut seen = answers(&strata, ROWS).await;
        let mut want = answers(&oracle, ROWS).await;
        wait_flushed(ctx, "fc").await?;
        seen.extend(answers(&strata, READS).await);
        want.extend(answers(&oracle, READS).await);
        let reads = alike(&seen, &want);
        let assigned: Vec<String> = ["fr", "fc"]
            .iter()
            .flat_map(|t| ASSIGNMENTS.iter().map(move |sql| sql.replace("{t}", t)))
            .collect();
        let assigned: Vec<&str> = assigned.iter().map(String::as_str).collect();
        let assignments = alike(
            &answers(&strata, &assigned).await,
            &answers(&oracle, &assigned).await,
        );
        let unsupported = async {
            for sql in UNSUPPORTED {
                let refused = strata.simple_query(sql).await;
                ensure!(
                    matches!(&refused, Err(e) if sqlstate(e) == "0A000"),
                    "{sql}: {refused:?}"
                );
            }
            Ok(())
        }
        .await;
        let joins = async {
            let mut seen = answers(&strata, JOINS).await;
            let mut want = answers(&oracle, JOINS).await;
            wait_flushed(ctx, "wa").await?;
            wait_flushed(ctx, "wb").await?;
            let plan = rows(
                &strata,
                "EXPLAIN SELECT a.k FROM wa a JOIN wb b ON a.k = b.k WHERE a.d::text = '2024-01-02'",
            )
            .await?;
            let plan: Vec<String> = plan.into_iter().map(|row| row.join(" ")).collect();
            let plan = plan.join("\n");
            ensure!(plan.contains("JOIN on the workers"), "{plan}");
            seen.extend(answers(&strata, JOINED).await);
            want.extend(answers(&oracle, JOINED).await);
            alike(&seen, &want)
        }
        .await;
        Ok::<_, anyhow::Error>((reads, assignments, unsupported, joins))
    }
    .await;
    let not_reached = |e: &anyhow::Error| Err(anyhow::anyhow!("not reached: {e}"));
    let (reads, assignments, unsupported, joins) = match result {
        Ok(checks) => checks,
        Err(e) => (
            not_reached(&e),
            not_reached(&e),
            not_reached(&e),
            not_reached(&e),
        ),
    };
    report.check(
        "subscripts are cast to integer as Postgres's assignment casts (rounded, int4in's, \
         refused past int4 and of types without the cast), geometric values are compared with a \
         subquery's by their operators (IN, NOT IN, ANY, ALL), `~=`, `&&` and the other \
         geometric operators take ANY and ALL, arrays with explicit bounds of lower bound 1 are \
         read as Postgres reads them and refused in its words, records are cast to text as \
         record_out writes them, `\"char\"` compares with an unknown's first byte and arrays of \
         arrays are answered on the fast path, of rowstore and columnstore columns",
        reads,
    );
    report.check(
        "subscripted assignment (`SET p[0] = …`, `SET a[2] = …`, `SET m[1][2] = …`) of \
         geometric values and arrays of rowstore and columnstore columns is Postgres's: the \
         element's type checked and cast, assignments to one column composed in order, NULLs, \
         extension of a one-dimensional array and the refusals of array_set_element",
        assignments,
    );
    report.check(
        "arrays Postgres gives a lower bound other than 1 are refused as not supported",
        unsupported,
    );
    report.check(
        "a join of columnstore tables runs on the workers in the session's DateStyle, \
         IntervalStyle and extra_float_digits",
        joins,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA geo_followups_oracle CASCADE")
        .await;
    exec(
        &ctx.agg,
        "DROP TABLE fr; DROP TABLE fc; DROP TABLE wa; DROP TABLE wb",
    )
    .await?;
    Ok(())
}
