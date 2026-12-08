//! Text search as Postgres has it past 6h-6h-3 (6h-6h-4): tsquery values that keep their trees,
//! which CompareTSQ compares, through every way in and out; tsqueryin's NOTICE at each literal and
//! for each row; GREATEST, LEAST and NULLIF of tsvectors and tsqueries; pg_settings's
//! default_text_search_config; tsvector[] and tsquery[]; unnest(tsvector); ts_rewrite(query, select); regdictionary. Statement by statement as meta's Postgres 17 answers, NOTICEs and
//! their positions included, in an oracle schema of the same tables.

use std::sync::{Arc, Mutex};

use anyhow::{Result, ensure};
use tokio_postgres::types::{FromSql, Type};
use tokio_postgres::{AsyncMessage, Client, NoTls};

use crate::common::*;
use crate::sql::{Ctx, copy_in, copy_out, wait_flushed};

pub async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    trees(ctx, report).await?;
    noticed(ctx, report).await?;
    picks(report).await;
    settings(report).await;
    arrays(ctx, report).await?;
    unnests(report).await;
    rewrites(ctx, report).await?;
    dictionaries(report).await;
    Ok(())
}

/// A connection whose NOTICEs `crate::roles::answer` reports with their positions.
async fn connect_positioned(dsn: &str) -> Result<(Client, Arc<Mutex<Vec<String>>>)> {
    let (client, mut connection) = tokio_postgres::connect(dsn, NoTls).await?;
    let notices = Arc::new(Mutex::new(Vec::new()));
    let kept = notices.clone();
    tokio::spawn(async move {
        while let Some(Ok(message)) = std::future::poll_fn(|cx| connection.poll_message(cx)).await {
            if let AsyncMessage::Notice(n) = message {
                kept.lock().expect("notices").push(format!(
                    "{} {} {} at {:?}",
                    n.severity(),
                    n.code().code(),
                    n.message(),
                    n.position()
                ));
            }
        }
    });
    Ok((client, notices))
}

/// The statements whose answers, NOTICEs and their positions included, differ between strata and
/// meta's Postgres, there in `schema` where it has one.
async fn differences(schema: Option<&str>, statements: &[String]) -> Result<Vec<String>> {
    let (strata, strata_notices) = connect_positioned(&aggregator()?).await?;
    let (oracle, oracle_notices) = connect_positioned(&meta()?).await?;
    if let Some(schema) = schema {
        exec(&oracle, &format!("SET search_path = {schema}")).await?;
        oracle_notices.lock().expect("notices").clear();
    }
    let mut differs = Vec::new();
    for sql in statements {
        let s = crate::roles::answer(&strata, &strata_notices, sql).await;
        let p = crate::roles::answer(&oracle, &oracle_notices, sql).await;
        if s != p {
            differs.push(format!("{sql}\n  strata    {s}\n  postgres  {p}"));
        }
    }
    Ok(differs)
}

/// A value's bytes in binary, of any type.
struct Raw(Vec<u8>);

impl<'a> FromSql<'a> for Raw {
    fn from_sql(
        _: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw.to_vec()))
    }

    fn accepts(_: &Type) -> bool {
        true
    }
}

const TREE_TABLE: &str = "k int PRIMARY KEY, q tsquery";

const TREE_ROWS: &str = "(1, 'a & (b & c)'), (2, 'a & b & c'), (3, 'a | (b | c)'), \
    (4, '(a | b) | c'), (5, 'a <-> (b <-> c)'), (6, '!(a & (b & c))'), (7, 'a & (b & (c | d))'), \
    (8, '(a & b) & (c & d)'), (9, 'x:A & (y:*B & z)'), (10, NULL)";

/// What reads a table's tsqueries: comparisons, ORDER BY, DISTINCT, GROUP BY and joins by their
/// trees; their text, cast, concatenated and formatted; the operators and functions of them; and
/// the rows written again by INSERT … SELECT and CREATE TABLE AS.
fn tree_rows_of(t: &str) -> Vec<String> {
    [
        format!("SELECT k, q, q::text, q::varchar, numnode(q), querytree(q) FROM {t} ORDER BY k"),
        format!("SELECT k FROM {t} ORDER BY q, k"),
        format!("SELECT k FROM {t} ORDER BY q DESC, k"),
        format!("SELECT count(DISTINCT q), count(*) FROM {t}"),
        format!("SELECT count(*), min(k) FROM {t} GROUP BY q ORDER BY 2"),
        format!("SELECT a.k, b.k FROM {t} a JOIN {t} b ON a.q = b.q AND a.k < b.k ORDER BY 1, 2"),
        format!("SELECT k FROM {t} WHERE q = 'a & b & c' OR q = 'a & (b & c)' ORDER BY k"),
        format!("SELECT k, q = 'a & b & c', q < 'a & b & c', q = q::text::tsquery FROM {t} ORDER BY k"),
        format!("SELECT k, concat(q, '.'), format('%s|%s', q, k), q || '!'::text, length(q::text) FROM {t} ORDER BY k"),
        format!("SELECT k, q && 'd', q || 'd', !!q, q <-> 'd', ts_rewrite(q, 'b', 'x & y') FROM {t} ORDER BY k"),
        format!("SELECT k, q = ('a'::tsquery && ('b'::tsquery && 'c')) FROM {t} ORDER BY k"),
        format!("INSERT INTO {t} SELECT k + 100, q FROM {t} WHERE k < 3"),
        format!("SELECT k, q, q = 'a & b & c' FROM {t} WHERE k > 100 ORDER BY k"),
        format!("CREATE TABLE {t}_ctas AS SELECT k, q FROM {t}"),
        format!("SELECT k, q, q = 'a & b & c' FROM {t}_ctas WHERE k < 3 ORDER BY k"),
        format!("DROP TABLE {t}_ctas"),
        format!("UPDATE {t} SET q = 'x & (y & z)' WHERE k = 2"),
        format!("SELECT k, q = 'x & y & z' FROM {t} WHERE k = 2"),
    ]
    .to_vec()
}

/// A tsquery keeps its tree: `a & (b & c)` and `a & b & c` print alike, tsqueryin reads the
/// first's text as the second, and they compare unequal, in rowstore and segment rows, written by
/// INSERT, COPY or UPDATE, read in text, binary or COPY.
async fn trees(ctx: &Ctx, report: &mut Report) -> Result<()> {
    let tables = format!(
        "CREATE TABLE tp_r ({TREE_TABLE}); CREATE TABLE tp_c ({TREE_TABLE}) WITH (storage = 'columnstore'); \
         INSERT INTO tp_r VALUES {TREE_ROWS}; INSERT INTO tp_c VALUES {TREE_ROWS}"
    );
    exec(&ctx.agg, &tables).await?;
    let result = async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS tsparity_oracle CASCADE; CREATE SCHEMA tsparity_oracle; \
                 SET search_path = tsparity_oracle; {}; RESET search_path",
                tables.replace(" WITH (storage = 'columnstore')", "")
            ))
            .await?;
        wait_flushed(ctx, "tp_c").await?;
        let mut statements: Vec<String> = [
            "SELECT 'a & (b & c)'::tsquery, 'a & (b & c)'::tsquery = 'a & b & c', 'a & (b & c)'::tsquery < 'a & b & c'",
            "SELECT ('a & (b & c)'::tsquery)::text::tsquery = 'a & (b & c)'::tsquery, 'a'::tsquery && ('b'::tsquery && 'c') = 'a & b & c'",
            "SELECT 'a | (b | c)'::tsquery = '(a | b) | c', 'a <-> (b <-> c)'::tsquery = 'a <-> b <-> c', '(a & b) & c'::tsquery = 'a & b & c'",
        ]
        .map(str::to_owned)
        .to_vec();
        statements.extend(tree_rows_of("tp_r"));
        statements.extend(tree_rows_of("tp_c"));
        let mut differs = differences(Some("tsparity_oracle"), &statements).await?;
        // Binary rows: tsquerysend's polish notation of each tree.
        let strata = connect(&aggregator()?).await?;
        let oracle = connect(&meta()?).await?;
        exec(&oracle, "SET search_path = tsparity_oracle").await?;
        for t in ["tp_r", "tp_c"] {
            let sql = format!("SELECT k, q FROM {t} ORDER BY k");
            let rows = |rows: Vec<tokio_postgres::Row>| -> Vec<(i32, Option<Vec<u8>>)> {
                (rows.iter())
                    .map(|r| (r.get(0), r.get::<_, Option<Raw>>(1).map(|r| r.0)))
                    .collect()
            };
            let (s, p) = (
                rows(strata.query(&sql, &[]).await?),
                rows(oracle.query(&sql, &[]).await?),
            );
            if s != p {
                differs.push(format!("{sql} in binary\n  strata    {s:?}\n  postgres  {p:?}"));
            }
            // COPY in and out.
            let copy = format!("COPY {t} TO STDOUT");
            let (s, p) = (copy_out(&strata, &copy).await?, copy_out(&oracle, &copy).await?);
            let sorted = |b: Vec<u8>| {
                let mut lines: Vec<String> =
                    String::from_utf8_lossy(&b).lines().map(str::to_owned).collect();
                lines.sort();
                lines
            };
            if sorted(s.clone()) != sorted(p.clone()) {
                differs.push(format!(
                    "{copy}\n  strata    {:?}\n  postgres  {:?}",
                    String::from_utf8_lossy(&s),
                    String::from_utf8_lossy(&p)
                ));
            }
            let data = b"201\ta & (b & c)\n202\t(a | b) | c\n203\ta | (b | c)\n";
            let copy = format!("COPY {t} FROM STDIN");
            copy_in(&strata, &copy, data).await?;
            copy_in(&oracle, &copy, data).await?;
        }
        let read: Vec<String> = ["tp_r", "tp_c"]
            .iter()
            .map(|t| format!("SELECT k, q, q = 'a & b & c', q = 'a | b | c' FROM {t} WHERE k > 200 ORDER BY k"))
            .collect();
        differs.extend(differences(Some("tsparity_oracle"), &read).await?);
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    }
    .await;
    report.check(
        "a tsquery keeps its tree as Postgres's does: `a & (b & c)` prints as `a & b & c` and \
         compares unequal to it in literals, rowstore and segment rows, ORDER BY, DISTINCT, GROUP \
         BY and joins; its text, casts, concat, format and `||` print tsqueryout's; binary rows \
         are tsquerysend's of the tree; COPY in and out, INSERT … SELECT, CREATE TABLE AS and \
         UPDATE keep it",
        result,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA tsparity_oracle CASCADE")
        .await;
    exec(&ctx.agg, "DROP TABLE tp_r; DROP TABLE tp_c").await?;
    Ok(())
}

/// tsqueryin's NOTICE of an empty query once at each literal, pointing at it (an INSERT's VALUES
/// of several rows, an UPDATE's SET, a comparison, a cast), none for a value read from a table;
/// one for each row read at run time, and for each row to_tsquery and the others are called on.
async fn noticed(ctx: &Ctx, report: &mut Report) -> Result<()> {
    let tables = "CREATE TABLE tn_r (k int PRIMARY KEY, q tsquery); \
                  CREATE TABLE tn_c (k int, q tsquery) WITH (storage = 'columnstore')";
    exec(&ctx.agg, tables).await?;
    let result = async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS tsparity_oracle2 CASCADE; CREATE SCHEMA tsparity_oracle2; \
                 SET search_path = tsparity_oracle2; {}; RESET search_path",
                tables.replace(" WITH (storage = 'columnstore')", "")
            ))
            .await?;
        let mut statements: Vec<String> = [
            "SELECT ''::tsquery",
            "SELECT ''::tsquery, ' '::tsquery, ''::text, 'a'::tsquery",
            "SELECT '', ''::tsquery",
            "SELECT CAST('' AS tsquery), tsquery '  '",
            "SELECT ''::text::tsquery",
            "SELECT w::tsquery FROM (VALUES (''), ('a'), ('')) t(w)",
            "SELECT to_tsquery('english', w), plainto_tsquery(w), phraseto_tsquery(w), websearch_to_tsquery(w) FROM (VALUES ('the'), ('cat'), ('the')) t(w)",
            "SELECT to_tsquery('english', 'the'), to_tsquery('english', 'a & the')",
            "SELECT to_tsquery('english', 'the') FROM generate_series(1, 3)",
        ]
        .map(str::to_owned)
        .to_vec();
        for t in ["tn_r", "tn_c"] {
            statements.extend([
                format!("INSERT INTO {t} VALUES (1, ''), (2, ''), (3, 'a')"),
                format!("INSERT INTO {t} VALUES (4, ''::tsquery)"),
                format!("INSERT INTO {t} SELECT g, '' FROM generate_series(5, 6) g"),
                format!("INSERT INTO {t} SELECT k + 10, q FROM {t} WHERE k < 3"),
                format!("UPDATE {t} SET q = '' WHERE k = 3"),
                format!("UPDATE {t} SET q = q WHERE k = 3"),
                format!("SELECT k FROM {t} WHERE q = '' ORDER BY k"),
                format!("SELECT k, q FROM {t} WHERE q <> '' OR k = 1 ORDER BY k"),
                format!("CREATE TABLE {t}_ctas AS SELECT * FROM {t}"),
                format!("SELECT count(*) FROM {t}_ctas"),
                format!("DROP TABLE {t}_ctas"),
            ]);
        }
        let differs = differences(Some("tsparity_oracle2"), &statements).await?;
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    }
    .await;
    report.check(
        "tsqueryin's NOTICE of an empty query is raised once at each literal, pointing at it, \
         and once for each row read at run time; to_tsquery and the others raise theirs for each \
         row; a value read from a table raises none",
        result,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA tsparity_oracle2 CASCADE")
        .await;
    exec(&ctx.agg, "DROP TABLE tn_r; DROP TABLE tn_c").await?;
    Ok(())
}

/// GREATEST, LEAST and NULLIF compare tsvectors and tsqueries as their operators do (by
/// tsvector_cmp and tsquery_cmp, not their text), an unknown literal beside one read as one.
async fn picks(report: &mut Report) {
    let statements: Vec<String> = [
        "SELECT greatest('b'::tsquery, 'a:A'::tsquery), least('a b'::tsvector, 'c'::tsvector), greatest('a b'::tsvector, 'c'::tsvector)",
        "SELECT greatest('a'::tsquery, 'a:B', 'a:*'), least('a:*'::tsquery, 'a'), least(NULL, 'b'::tsvector), greatest('x'::tsquery, NULL, 'a & b')",
        "SELECT nullif('a:A'::tsquery, 'a'::tsquery), nullif('a b'::tsvector, 'a:1 b'::tsvector), nullif('a & (b & c)'::tsquery, 'a & b & c')",
        "SELECT nullif('a'::tsquery, 'a'), nullif(NULL::tsquery, 'a'), nullif('b a'::tsvector, 'a b'), pg_typeof(nullif('a'::tsquery, 'b')), pg_typeof(greatest('a'::tsvector, 'b'))",
        "SELECT greatest(q, 'x'), least(q, 'x'), nullif(q, 'b & a') FROM (VALUES ('a & b'::tsquery), ('z'), (NULL)) t(q)",
    ]
    .map(str::to_owned)
    .to_vec();
    let result = async {
        let differs = differences(None, &statements).await?;
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    }
    .await;
    report.check(
        "GREATEST, LEAST and NULLIF of tsvectors and tsqueries pick as tsvector_cmp and \
         tsquery_cmp compare, the first of equal values, an unknown literal read as the type",
        result,
    );
}

/// pg_settings's default_text_search_config: Postgres's own default as boot_val, the value
/// initdb wrote into postgresql.conf, as DateStyle's.
async fn settings(report: &mut Report) {
    let statements: Vec<String> = [
        "SELECT name, setting, boot_val, reset_val, source FROM pg_settings WHERE name IN ('default_text_search_config', 'DateStyle') ORDER BY 1",
        "SET default_text_search_config = 'simple'",
        "SELECT setting, boot_val, reset_val, source FROM pg_settings WHERE name = 'default_text_search_config'",
        "RESET default_text_search_config",
        "SELECT setting, source FROM pg_settings WHERE name = 'default_text_search_config'",
    ]
    .map(str::to_owned)
    .to_vec();
    let result = async {
        let differs = differences(None, &statements).await?;
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    }
    .await;
    report.check(
        "pg_settings shows default_text_search_config's boot_val and source as Postgres does: \
         pg_catalog.simple, set by the configuration file",
        result,
    );
}

type KeyedBytes = (i32, Option<Vec<u8>>, Option<Vec<u8>>);

const ARRAY_TABLE: &str = "k int PRIMARY KEY, v tsvector[], q tsquery[]";

const ARRAY_ROWS: &str = "(1, '{\"b a:3\",c}', '{\"a & (b & c)\",\"x | y\"}'), \
    (2, ARRAY['z:1A'::tsvector], ARRAY['a & b & c'::tsquery]), (3, NULL, '{}')";

/// tsvector[] and tsquery[]: literals, ARRAY[…], columns of rowstore and segments, their text,
/// casts, subscripts, unnest, comparisons (a tsquery[]'s elements by their trees), binary rows,
/// COPY in and out, and tsqueryin's NOTICE at the array's literal, one for each element.
async fn arrays(ctx: &Ctx, report: &mut Report) -> Result<()> {
    let tables = format!(
        "CREATE TABLE ta_r ({ARRAY_TABLE}); CREATE TABLE ta_c ({ARRAY_TABLE}) WITH (storage = 'columnstore'); \
         INSERT INTO ta_r VALUES {ARRAY_ROWS}; INSERT INTO ta_c VALUES {ARRAY_ROWS}"
    );
    exec(&ctx.agg, &tables).await?;
    let result = async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS tsparity_oracle3 CASCADE; CREATE SCHEMA tsparity_oracle3; \
                 SET search_path = tsparity_oracle3; {}; RESET search_path",
                tables.replace(" WITH (storage = 'columnstore')", "")
            ))
            .await?;
        wait_flushed(ctx, "ta_c").await?;
        let mut statements: Vec<String> = [
            "SELECT '{\"a & (b & c)\", \"x:A\"}'::tsquery[], ARRAY['a b'::tsvector, 'c'], pg_typeof(ARRAY['a'::tsquery]), pg_typeof('{a}'::tsvector[])",
            "SELECT ARRAY['a & (b & c)'::tsquery] = ARRAY['a & b & c'::tsquery], ARRAY['a & (b & c)'::tsquery] = '{\"a & (b & c)\"}', ARRAY['b'::tsvector] = '{b}'",
            "SELECT ARRAY['a'::tsquery]::text[], array_to_string(ARRAY['a & (b & c)'::tsquery], ','), ('{\"a & (b & c)\"}'::tsquery[])[1], ('{\"a & (b & c)\"}'::tsquery[])[1] = 'a & b & c'::tsquery",
            "SELECT unnest('{\"b a:3\",c}'::tsvector[]), array_length('{a,b}'::tsquery[], 1)",
            "SELECT to_json(ARRAY['a & (b & c)'::tsquery]), ARRAY['a & (b & c)'::tsquery]::text, '{\"a & (b & c)\"}'::tsquery[]::varchar, array_agg(q) FROM (VALUES ('a & (b & c)'::tsquery)) t(q)",
            "SELECT '{\"a:Z\"}'::tsvector[]",
            "SELECT '{\"a & \"}'::tsquery[]",
            "SELECT '{\"\"}'::tsquery[]",
            "SELECT '{\"\",x}'::tsquery[], '{\"\", \"\"}'::tsquery[]",
            "SELECT DISTINCT x FROM (VALUES ('{\"a & (b & c)\"}'::tsquery[]), ('{\"a & b & c\"}'::tsquery[])) t(x) ORDER BY 1",
        ]
        .map(str::to_owned)
        .to_vec();
        for t in ["ta_r", "ta_c"] {
            statements.extend([
                format!("SELECT k, v, q, pg_typeof(v), pg_typeof(q), q[1] = 'a & b & c'::tsquery, v[1], q::text FROM {t} ORDER BY k"),
                format!("SELECT k, unnest(q) FROM {t} ORDER BY k, 2"),
                format!("SELECT k FROM {t} WHERE q = '{{\"a & b & c\"}}' ORDER BY k"),
                format!("SELECT format_type(atttypid, atttypmod), attndims FROM pg_attribute WHERE attrelid = '{t}'::regclass AND attnum > 1 ORDER BY attnum"),
                format!("UPDATE {t} SET q = '{{\"(a | b) & c\"}}', v = ARRAY['q'::tsvector] WHERE k = 3"),
                format!("SELECT k, v, q FROM {t} WHERE k = 3"),
            ]);
        }
        let mut differs = differences(Some("tsparity_oracle3"), &statements).await?;
        let strata = connect(&aggregator()?).await?;
        let oracle = connect(&meta()?).await?;
        exec(&oracle, "SET search_path = tsparity_oracle3").await?;
        for t in ["ta_r", "ta_c"] {
            let sql = format!("SELECT k, v, q FROM {t} ORDER BY k");
            let rows = |rows: Vec<tokio_postgres::Row>| -> Vec<KeyedBytes> {
                (rows.iter())
                    .map(|r| {
                        (
                            r.get(0),
                            r.get::<_, Option<Raw>>(1).map(|r| r.0),
                            r.get::<_, Option<Raw>>(2).map(|r| r.0),
                        )
                    })
                    .collect()
            };
            let (s, p) = (
                rows(strata.query(&sql, &[]).await?),
                rows(oracle.query(&sql, &[]).await?),
            );
            if s != p {
                differs.push(format!("{sql} in binary\n  strata    {s:?}\n  postgres  {p:?}"));
            }
            let copy = format!("COPY {t} TO STDOUT");
            let (s, p) = (copy_out(&strata, &copy).await?, copy_out(&oracle, &copy).await?);
            let sorted = |b: &[u8]| {
                let mut lines: Vec<String> =
                    String::from_utf8_lossy(b).lines().map(str::to_owned).collect();
                lines.sort();
                lines
            };
            if sorted(&s) != sorted(&p) {
                differs.push(format!(
                    "{copy}\n  strata    {:?}\n  postgres  {:?}",
                    String::from_utf8_lossy(&s),
                    String::from_utf8_lossy(&p)
                ));
            }
            let data = b"201\t{\"a:1 b\"}\t{\"a & (b & c)\",\"(a | b) | c\"}\n202\t\\N\t{}\n";
            let copy = format!("COPY {t} FROM STDIN");
            copy_in(&strata, &copy, data).await?;
            copy_in(&oracle, &copy, data).await?;
        }
        let read: Vec<String> = ["ta_r", "ta_c"]
            .iter()
            .map(|t| format!("SELECT k, v, q, q[1] = 'a & b & c'::tsquery, q[2] = 'a | b | c'::tsquery FROM {t} WHERE k > 200 ORDER BY k"))
            .collect();
        differs.extend(differences(Some("tsparity_oracle3"), &read).await?);
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    }
    .await;
    report.check(
        "tsvector[] and tsquery[] are Postgres's: literals and ARRAY[…] typed so, rowstore and \
         segment columns, text, casts, subscripts, unnest, comparisons by the elements' trees, \
         binary rows, COPY in and out, and tsqueryin's NOTICE at the array's literal",
        result,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA tsparity_oracle3 CASCADE")
        .await;
    exec(&ctx.agg, "DROP TABLE ta_r; DROP TABLE ta_c").await?;
    Ok(())
}

/// unnest(tsvector): a row of each lexeme, its positions and their weights, in FROM (its columns
/// named as Postgres's OUT parameters, beside a table's rows) and in the select list (a record).
async fn unnests(report: &mut Report) {
    let statements: Vec<String> = [
        "SELECT * FROM unnest('a:1A,2 b:3 c'::tsvector)",
        "SELECT unnest('a:1A b'::tsvector)",
        "SELECT lexeme, weights FROM unnest('x:5C y'::tsvector) u ORDER BY 1",
        "SELECT u.* FROM (VALUES ('a:1 b'::tsvector), ('c:2B')) t(v), unnest(t.v) u",
        "SELECT x FROM unnest('a b'::tsvector) AS u(x)",
        "SELECT pg_typeof(positions), pg_typeof(weights) FROM unnest('a:1'::tsvector)",
        "SELECT unnest(NULL::tsvector), unnest(''::tsvector)",
    ]
    .map(str::to_owned)
    .to_vec();
    let result = async {
        let differs = differences(None, &statements).await?;
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    }
    .await;
    report.check(
        "unnest(tsvector) gives Postgres's rows of lexeme, positions and weights, in FROM and \
         in the select list",
        result,
    );
}

/// ts_rewrite(query, select): each row of the select, a target and its substitute, rewrites the
/// query in turn, NULL and empty targets skipped, an empty substitute removing what it matches;
/// a select of other than two tsquery columns refused as Postgres refuses it.
async fn rewrites(ctx: &Ctx, report: &mut Report) -> Result<()> {
    let table = "CREATE TABLE trw (k int PRIMARY KEY, t tsquery, s tsquery); \
                 INSERT INTO trw VALUES (1, 'a & b', ''), (2, 'c', 'd')";
    exec(&ctx.agg, table).await?;
    ctx.meta
        .batch_execute(&format!(
            "DROP SCHEMA IF EXISTS tsparity_oracle4 CASCADE; CREATE SCHEMA tsparity_oracle4; \
             SET search_path = tsparity_oracle4; {table}; RESET search_path"
        ))
        .await?;
    let rows = "SELECT t, s FROM (VALUES (1, ''a''::tsquery, ''x & y''::tsquery), \
                (2, ''b'', ''z'')) v(n, t, s) ORDER BY n";
    let statements: Vec<String> = [
        format!("SELECT ts_rewrite('a & b'::tsquery, '{rows}')"),
        format!("SELECT ts_rewrite('a | c'::tsquery, '{rows}')"),
        format!("SELECT ts_rewrite(q, '{rows}') FROM (VALUES ('a | b'::tsquery), (NULL)) t(q)"),
        "SELECT ts_rewrite('a'::tsquery, 'SELECT 1, 2')".to_owned(),
        "SELECT ts_rewrite('a & b'::tsquery, 'SELECT ''a''::tsquery, NULL::tsquery')".to_owned(),
        "SELECT ts_rewrite('a & b'::tsquery, 'SELECT NULL::tsquery, ''x''::tsquery \
         UNION ALL SELECT ''b'', ''c''')"
            .to_owned(),
        // A skipped row before others, in an order UNION ALL does not promise.
        "SELECT ts_rewrite('a & b'::tsquery, 'SELECT t, s FROM (VALUES (1, NULL::tsquery, \
         ''x''::tsquery), (2, ''b'', ''c'')) v(n, t, s) ORDER BY n')"
            .to_owned(),
        "SELECT ts_rewrite('a & b'::tsquery, 'SELECT t, s FROM (VALUES (1, ''a''::tsquery, \
         NULL::tsquery), (2, ''b'', ''c'')) v(n, t, s) ORDER BY n')"
            .to_owned(),
        "SELECT ts_rewrite('a & b'::tsquery, 'SELECT t, s FROM (VALUES (1, ''a''::tsquery, \
         ''b''::tsquery), (2, ''b'', ''c'')) v(n, t, s) ORDER BY n')"
            .to_owned(),
        "SELECT ts_rewrite(''::tsquery, 'SELECT ''a''::tsquery, ''b''::tsquery')".to_owned(),
        "SELECT ts_rewrite('a'::tsquery, 'SELECT ''a''::tsquery, ''b''::tsquery WHERE false')"
            .to_owned(),
        "SELECT ts_rewrite('(a & b) | c'::tsquery, 'SELECT t, s FROM trw ORDER BY k')".to_owned(),
        "SELECT ts_rewrite('a & b'::tsquery, 'SELECT t, s FROM trw ORDER BY k')".to_owned(),
    ]
    .to_vec();
    let result = async {
        let differs = differences(Some("tsparity_oracle4"), &statements).await?;
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    }
    .await;
    report.check(
        "ts_rewrite(query, select) rewrites by the select's rows as Postgres does",
        result,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA tsparity_oracle4 CASCADE")
        .await;
    exec(&ctx.agg, "DROP TABLE trw").await?;
    Ok(())
}

/// regdictionary: a text search dictionary by name or oid, printed by name, `-` for 0 and the
/// number for no dictionary's oid, and taken by ts_lexize.
async fn dictionaries(report: &mut Report) {
    let statements: Vec<String> = [
        "SELECT 'simple'::regdictionary, 3765::regdictionary, pg_typeof('simple'::regdictionary)",
        "SELECT 13191::regdictionary, 0::regdictionary, 99::regdictionary",
        "SELECT 'nosuch'::regdictionary",
        "SELECT ts_lexize('french_stem'::regdictionary, 'chevaux'), \
         ARRAY['simple'::regdictionary], 'pg_catalog.danish_stem'::regdictionary::text",
        "SELECT 'english_stem'::regdictionary::oid",
    ]
    .map(str::to_owned)
    .to_vec();
    let result = async {
        let differs = differences(None, &statements).await?;
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    }
    .await;
    report.check(
        "regdictionary reads and prints text search dictionaries as Postgres does",
        result,
    );
}
