//! Text search (6h-6h): tsvector and tsquery, statement by statement as meta's Postgres 17
//! answers, in an oracle schema of the same tables.

use anyhow::{Context, Result, ensure};
use tokio_postgres::Client;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type, to_sql_checked};

use crate::common::*;
use crate::sql::{Ctx, answers, copy_in, copy_out, explain, wait_flushed};

/// How long a check's statements may take: a parser that loops (a mutant's) would otherwise hold
/// the suite until the red proof's case timeout, which reports no failed check. A red-proof case
/// of the whole group, its build included, took 21 to 58 s.
const LIMIT: std::time::Duration = std::time::Duration::from_secs(120);

async fn within<T>(check: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    match tokio::time::timeout(LIMIT, check).await {
        Ok(result) => result,
        Err(_) => anyhow::bail!("strata did not answer within {LIMIT:?}"),
    }
}

pub async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    types(ctx, report).await?;
    search(ctx, report).await?;
    functions(report).await;
    indexed(ctx, report).await
}

const COLUMNS: &str = "k int PRIMARY KEY, v tsvector, q tsquery";

/// Literals: tsvectorin's quoting, escapes, positions, weights, order and merging, and its
/// refusals; tsqueryin's operators, priorities and parentheses, weights and prefixes, phrase
/// distances, and its refusals; casts, pg_typeof and the comparisons.
const LITERALS: &[&str] = &[
    "SELECT 'b:2 a:1A,3 c a:2'::tsvector, pg_typeof('a'::tsvector)",
    r"SELECT $$'it''s' 'a\\b' \c 'x y':3$$::tsvector",
    "SELECT 'a:1A,2,3B,4 b c:3,1 a:4,2C'::tsvector, 'a:99999'::tsvector, 'a:1,1,1'::tsvector",
    "SELECT 'a & (b | c) & !d <-> e'::tsquery, pg_typeof('a'::tsquery)",
    "SELECT 'a <-> (b <-> c)'::tsquery, '!!a'::tsquery, '!(a & b)'::tsquery, 'a:*AB & b:C'::tsquery",
    "SELECT 'a <3> b <0> c'::tsquery, '(a | b) <-> c'::tsquery, 'a | b & c | d'::tsquery",
    r"SELECT $$'a b' & 'it''s':*$$::tsquery, ' a '::tsquery",
    "SELECT ''::tsvector, ''::tsquery",
    "SELECT 'a & '::tsquery",
    "SELECT 'a:0'::tsvector",
    "SELECT 'a:1Z'::tsvector",
    "SELECT 'a <-1> b'::tsquery",
    "SELECT 'a <16385> b'::tsquery",
    "SELECT '(a'::tsquery",
    "SELECT CAST('x y' AS tsvector), CAST('x | y' AS tsquery), 'x y'::tsvector::text, 'x|y'::tsquery::text",
    "SELECT 'a'::tsvector::tsquery",
    "SELECT 1::tsvector",
    "SELECT 'a b'::tsvector = 'b a', 'a:A'::tsquery = 'a', 'a:*'::tsquery = 'a', 'a'::tsquery <> 'b'",
    "SELECT 'b'::tsvector < 'a b', 'b'::tsvector < 'a', 'aa'::tsvector < 'b', 'a:1'::tsvector > 'a:2'",
    "SELECT 'x'::tsquery < 'a', 'a & b'::tsquery < 'b & a', 'a'::tsquery < 'a & b'",
    "SELECT 'a'::tsvector BETWEEN 'a' AND 'b', 'a'::tsquery IN ('a:B', 'c')",
];

/// Rows of every kind in a rowstore and a columnstore table: the empty vector and query, NULLs,
/// written as INSERT's VALUES of several rows (whose empty tsquery the leaves receive as text),
/// read back, updated, compared, ordered, grouped and joined as tsvector_cmp and tsquery_cmp do.
fn rows_of(t: &str) -> Vec<String> {
    vec![
        format!(
            "INSERT INTO {t} VALUES (1, 'b a:3', 'x & y'), (2, $$'x y':1$$, '!z'), \
             (3, NULL, NULL), (4, '', ''), (5, 'a b', 'x:A & y'), (6, 'b', 'a:*'), (7, 'aa', 'a')"
        ),
        format!("INSERT INTO {t} VALUES (8, 'a:0', 'x')"),
        format!("INSERT INTO {t} VALUES (8, 'a', 'x &')"),
        format!("SELECT k, v, q, pg_typeof(v), pg_typeof(q) FROM {t} ORDER BY k"),
        format!("SELECT k FROM {t} ORDER BY v, k"),
        format!("SELECT k FROM {t} ORDER BY q DESC, k"),
        format!("SELECT k FROM {t} WHERE v = 'b a' ORDER BY k"),
        format!("SELECT k FROM {t} WHERE q = 'x & y:B' ORDER BY k"),
        format!("SELECT k FROM {t} WHERE v < 'a b' ORDER BY k"),
        format!("SELECT k FROM {t} WHERE q IN ('a', '!z') ORDER BY k"),
        format!("SELECT count(*), min(k) FROM {t} GROUP BY q ORDER BY 2"),
        format!("SELECT DISTINCT v FROM {t} ORDER BY v"),
        format!("SELECT a.k, b.k FROM {t} a JOIN {t} b ON a.q = b.q AND a.k < b.k ORDER BY 1, 2"),
        format!("SELECT k, rank() OVER (ORDER BY v) FROM {t} ORDER BY k"),
    ]
}

fn writes_of(t: &str) -> Vec<String> {
    vec![
        format!("UPDATE {t} SET v = 'z y x', q = '' WHERE k = 1"),
        format!("UPDATE {t} SET q = 'c <2> d' WHERE v = 'x y z'"),
        format!("DELETE FROM {t} WHERE q = 'a:B'"),
        format!("SELECT * FROM {t} ORDER BY k"),
    ]
}

async fn types(ctx: &Ctx, report: &mut Report) -> Result<()> {
    exec(
        &ctx.agg,
        &format!(
            "CREATE TABLE tsr ({COLUMNS}); \
             CREATE TABLE tsc ({COLUMNS}) WITH (storage = 'columnstore')"
        ),
    )
    .await?;
    let result = within(async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS tsearch_oracle CASCADE; CREATE SCHEMA tsearch_oracle; \
                 SET search_path = tsearch_oracle; \
                 CREATE TABLE tsr ({COLUMNS}); CREATE TABLE tsc ({COLUMNS}); RESET search_path"
            ))
            .await?;
        let strata_client = connect(&aggregator()?).await?;
        let oracle = connect(&meta()?).await?;
        exec(&oracle, "SET search_path = tsearch_oracle").await?;
        let mut statements: Vec<String> = LITERALS.iter().map(|s| s.to_string()).collect();
        statements.extend(rows_of("tsr"));
        statements.extend(rows_of("tsc"));
        let statements: Vec<&str> = statements.iter().map(String::as_str).collect();
        let mut strata = answers(&strata_client, &statements).await;
        let mut postgres = answers(&oracle, &statements).await;
        strata.extend(copied(&strata_client).await?);
        postgres.extend(copied(&oracle).await?);
        wait_flushed(ctx, "tsc").await?;
        let mut statements = rows_of("tsc")[3..].to_vec();
        statements.extend(writes_of("tsr"));
        statements.extend(writes_of("tsc"));
        let statements: Vec<&str> = statements.iter().map(String::as_str).collect();
        strata.extend(answers(&strata_client, &statements).await);
        postgres.extend(answers(&oracle, &statements).await);
        strata.extend(binary(&strata_client).await?);
        postgres.extend(binary(&oracle).await?);
        let differs: Vec<String> = (strata.iter().zip(&postgres))
            .filter(|(a, b)| a != b)
            .map(|(a, b)| format!("strata    {a}\n  postgres  {b}"))
            .collect();
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    })
    .await;
    report.check(
        "tsvector and tsquery are read, written, cast and compared as Postgres's: tsvectorin's \
         and tsqueryin's texts and refusals, rowstore and segment rows, the empty query, \
         comparisons, ORDER BY, GROUP BY, DISTINCT and joins as tsvector_cmp and tsquery_cmp, \
         COPY in and out, and binary rows and parameters",
        result,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA tsearch_oracle CASCADE")
        .await;
    within(exec(&ctx.agg, "DROP TABLE tsr; DROP TABLE tsc")).await?;
    Ok(())
}

/// COPY in and out in text, csv and binary: the texts tsvectorin and tsqueryin read, a refused
/// row, and binary COPY TO's rows read back.
async fn copied(client: &Client) -> Result<Vec<String>> {
    let text = "20\tb:2 a:1\ta & !b\n21\t\\N\t\n22\t'x\\\\\\\\y'\tc:*\n";
    let csv = "23,\"'a b':1A\",\"(a|b)<->c\"\n";
    let mut seen = Vec::new();
    for (sql, data) in [
        ("COPY tsr FROM STDIN", text),
        ("COPY tsr FROM STDIN WITH (FORMAT csv)", csv),
        ("COPY tsr FROM STDIN WITH (FORMAT csv)", "24,a:0,\n"),
    ] {
        seen.push(format!(
            "{sql}: {}",
            match copy_in(client, sql, data.as_bytes()).await {
                Ok(n) => n.to_string(),
                Err(e) => e.to_string(),
            }
        ));
    }
    for format in ["text", "csv", "binary"] {
        let sql = format!(
            "COPY (SELECT * FROM tsr WHERE k >= 20 AND q::text <> '' ORDER BY k) TO STDOUT (FORMAT {format})"
        );
        let out = copy_out(client, &sql).await?;
        seen.push(format!(
            "{sql}: {}",
            String::from_utf8_lossy(&out).escape_debug()
        ));
    }
    let binary = copy_out(
        client,
        "COPY (SELECT k + 10, v, q FROM tsr WHERE k >= 20 AND q::text <> '' ORDER BY k) TO STDOUT (FORMAT binary)",
    )
    .await?;
    let sql = "COPY tsr FROM STDIN (FORMAT binary)";
    seen.push(format!("{sql}: {}", copy_in(client, sql, &binary).await?));
    seen.push(format!(
        "{:?}",
        rows(client, "SELECT * FROM tsr WHERE k >= 30 ORDER BY k").await?
    ));
    Ok(seen)
}

/// A tsvector or tsquery as clients send and read it in binary: tsvectorsend's or tsquerysend's
/// bytes.
#[derive(Debug, PartialEq)]
struct RawTs(Vec<u8>);

impl ToSql for RawTs {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut bytes::BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(&self.0);
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        [Type::TS_VECTOR, Type::TSQUERY].contains(ty)
    }

    to_sql_checked!();
}

impl<'a> FromSql<'a> for RawTs {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw.to_vec()))
    }

    fn accepts(ty: &Type) -> bool {
        [Type::TS_VECTOR, Type::TSQUERY].contains(ty)
    }
}

/// Rows and parameters in binary, with the types the client is told: the columnstore copy's
/// rows, values bound as their send functions' bytes, the empty query Postgres's tsqueryrecv
/// refuses, and bytes it refuses.
async fn binary(client: &Client) -> Result<Vec<String>> {
    let mut seen = Vec::new();
    for row in client
        .query("SELECT k, v, q FROM tsc ORDER BY k", &[])
        .await?
    {
        let types: Vec<&str> = row.columns().iter().map(|c| c.type_().name()).collect();
        seen.push(format!(
            "{types:?} {} {:?} {:?}",
            row.try_get::<_, i32>(0)?,
            row.try_get::<_, Option<RawTs>>(1)?,
            row.try_get::<_, Option<RawTs>>(2)?,
        ));
    }
    // 'a':1A,2 'b': two lexemes, the first with two positions.
    let vector = RawTs(vec![
        0, 0, 0, 2, b'a', 0, 0, 2, 0xc0, 1, 0, 2, b'b', 0, 0, 0,
    ]);
    // 'x' & !'y': AND, its right operand NOT 'y', then 'x'.
    let query = RawTs(vec![
        0, 0, 0, 4, 2, 2, 2, 1, 1, 0, 0, b'y', 0, 1, 0, 0, b'x', 0,
    ]);
    let found = client
        .query(
            "SELECT $1::tsvector, $2::tsquery, $1::tsvector::text",
            &[&vector, &query],
        )
        .await;
    seen.push(match found {
        Ok(rows) => format!(
            "{:?} {:?} {:?}",
            rows[0].try_get::<_, RawTs>(0)?,
            rows[0].try_get::<_, RawTs>(1)?,
            rows[0].try_get::<_, String>(2)?
        ),
        Err(e) => error_text(&e),
    });
    for (sql, raw) in [
        ("SELECT $1::tsquery::text", vec![0, 0, 0, 0]),
        (
            "SELECT $1::tsvector::text",
            vec![0, 0, 0, 1, b'a', 0, 0, 0, 7],
        ),
        (
            "SELECT $1::tsvector::text",
            vec![0, 0, 0, 2, b'b', 0, 0, 0, b'a', 0, 0, 0],
        ),
        ("SELECT $1::tsquery::text", vec![0, 0, 0, 1, 2, 2]),
    ] {
        seen.push(match client.query(sql, &[&RawTs(raw)]).await {
            Ok(rows) => format!("{:?}", rows[0].try_get::<_, String>(0)?),
            Err(e) => error_text(&e),
        });
    }
    let found = client
        .query(
            "SELECT k FROM tsr WHERE v = $1 OR q = $2 ORDER BY k",
            &[&vector, &query],
        )
        .await?;
    seen.push(format!(
        "{:?}",
        found.iter().map(|r| r.get::<_, i32>(0)).collect::<Vec<_>>()
    ));
    Ok(seen)
}

/// The default parser's tokens and the simple and english configurations' lexemes (english_stem's
/// stems and stop words), to_tsvector and the four functions of a query, each of a
/// configuration, of an oid and of the session's, and their refusals; `@@` of each pair Postgres
/// has, unknown literals as it resolves them, phrases with their distances, weights, prefixes,
/// negations and stripped positions; default_text_search_config set, shown and refused; tables
/// whose rows are searched in rowstore and columnstore.
const SEARCHES: &[&str] = &[
    "SHOW default_text_search_config",
    "SELECT to_tsvector('The quick brown foxes jumped over the lazy dogs')",
    "SELECT to_tsvector('simple', 'The quick brown foxes jumped over the lazy dogs')",
    "SELECT to_tsvector('english', 'a fat  cat sat on a mat - it ate a fat rats'), pg_typeof(to_tsvector('x'))",
    "SELECT to_tsvector('english', 'foo@example.com http://www.postgresql.org/docs/x.html?a=1 3.14 -12 1e10 v1.2.3 self-made state-of-the-art 4-wheel <b>bold</b> &amp; /usr/local/bin a_b')",
    "SELECT to_tsvector('simple', 'Ångström café naïve ÉCOLE straße ΑΒΓ москва 東京 x²')",
    "SELECT to_tsvector('english', 'running runs ran easily fairly generously happiness ponies caresses')",
    "SELECT to_tsvector('english', '<script>hidden</script>shown <a href=\"x\">link</a> &#x41; a.b@c.d https://x.org 1.2.3.4 ab-12 12-ab')",
    "SELECT to_tsvector(3748, 'The Cats'), to_tsvector(13176, 'The Cats')",
    "SELECT to_tsquery('english', 'The & Fat & Rats'), to_tsquery('fat:ab & cats:*'), to_tsquery('supernovae-stars'), to_tsquery('simple', '!a | b <2> c')",
    "SELECT plainto_tsquery('english', 'The Fat Rats'), plainto_tsquery('a & b | c'), phraseto_tsquery('english', 'The Fat Rats'), phraseto_tsquery('the cats ate the rats')",
    "SELECT websearch_to_tsquery('english', '\"supernovae stars\" -crab or \"sad cat\"'), websearch_to_tsquery('signal -\"segmentation fault\"'), websearch_to_tsquery('simple', 'a or or b')",
    "SELECT to_tsquery('the')",
    "SELECT plainto_tsquery('the a'), pg_typeof(plainto_tsquery('x'))",
    "SELECT to_tsquery('english', 'the & cat'), to_tsquery('a <-> the <-> b')",
    "SELECT to_tsquery('a & ')",
    "SELECT to_tsvector('fat cats ate rats') @@ to_tsquery('cat & rat'), to_tsvector('fat cats ate rats') @@ to_tsquery('fat <-> rat'), to_tsvector('fat cats ate rats') @@ to_tsquery('fat <-> cat')",
    "SELECT 'a fat cat sat on a mat'::tsvector @@ 'cat & !dog'::tsquery, 'cat & rat'::tsquery @@ 'a fat cat'::tsvector",
    "SELECT 'fat cats ate rats' @@ to_tsquery('cat & rat'), 'fat cats ate rats' @@ 'cats', 'a b c'::tsvector @@ 'a & c', 'b' @@ 'a b'::tsvector",
    "SELECT 'a:1 b:3'::tsvector @@ 'a <2> b', 'a:1 b:3'::tsvector @@ 'a <-> b', 'a:1A b:2'::tsvector @@ 'a:B <-> b', 'a:1A b:2'::tsvector @@ 'a:A <-> b'",
    "SELECT 'a b'::tsvector @@ 'a <-> b', 'a b'::tsvector @@ '!a <-> b', strip('a:1 b:2'::tsvector) @@ 'a <-> b'",
    "SELECT 'a:1 b:2 c:3'::tsvector @@ '(a <-> b) <-> c', 'a:1 b:2 c:3'::tsvector @@ 'a <-> (b | d) <-> c', 'a:1 b:2 c:3'::tsvector @@ '!(a <-> c)', 'a:1 b:2 c:3'::tsvector @@ 'a <-> !c'",
    "SELECT 'abc:1 abd:2'::tsvector @@ 'ab:*', 'abc:1 abd:2'::tsvector @@ 'ab:* <-> abd', ''::tsvector @@ ''::tsquery, 'a'::tsvector @@ '!b'",
    "SELECT 'a:1,3 b:2,6 c:4'::tsvector @@ '(a | c) <2> b', 'a:1 b:2'::tsvector @@ 'a <0> a', 'a:1 b:2'::tsvector @@ '!(a <-> b) | a', 'a:1A b:2B'::tsvector @@ 'a:AB <-> b:A'",
    "SELECT to_tsvector('english', NULL), to_tsvector(NULL::text), to_tsquery(NULL), NULL::tsvector @@ 'a'",
    "SELECT to_tsvector('nosuch', 'x')",
    "SELECT to_tsvector('Simple', 'X Y'), to_tsvector('pg_catalog.simple', 'X'), to_tsvector('\"simple\"', 'Z')",
    "SELECT to_tsvector('\"Simple\"', 'x')",
    "SELECT to_tsvector(99999, 'x')",
    "SELECT 'a'::tsvector @@ 'a'::text",
    "SELECT 'a'::tsvector @@ 1",
    "SELECT 'a' @@ 'a', 'the' @@ 'the', 'cats' @@ 'cat'",
    "SET default_text_search_config = 'simple'",
    "SHOW default_text_search_config",
    "SELECT to_tsvector('The Cats'), to_tsquery('The & Cats'), 'the cats' @@ 'the'",
    "SET default_text_search_config = 'pg_catalog.english'",
    "SHOW default_text_search_config",
    "SET default_text_search_config = 'nosuch'",
    "RESET default_text_search_config",
    "SHOW default_text_search_config",
];

/// The rows each table's statements search.
fn searched(t: &str) -> Vec<String> {
    vec![
        format!(
            "INSERT INTO {t} VALUES (1, 'The fat cats ate the rats', to_tsvector('The fat cats ate the rats')), \
             (2, 'A dog chased a cat', to_tsvector('simple', 'A dog chased a cat')), (3, NULL, NULL), \
             (4, 'supernovae stars shine', to_tsvector('supernovae stars shine'))"
        ),
        format!("SELECT id, v FROM {t} ORDER BY id"),
        format!("SELECT id FROM {t} WHERE v @@ to_tsquery('cat') ORDER BY id"),
        format!("SELECT id FROM {t} WHERE v @@ 'rat <-> cat' OR v @@ 'dog <-> chased' ORDER BY id"),
        format!("SELECT id FROM {t} WHERE to_tsvector(body) @@ 'cat & rat' ORDER BY id"),
        format!("SELECT id FROM {t} WHERE body @@ 'star' ORDER BY id"),
        format!(
            "SELECT id, to_tsvector('simple', body) @@ plainto_tsquery('simple', 'a cat') FROM {t} ORDER BY id"
        ),
        format!("SELECT id, to_tsvector(body), phraseto_tsquery(body) FROM {t} ORDER BY id"),
        format!("SELECT id, to_tsquery(body) FROM {t} WHERE id = 4"),
        format!("SELECT count(*) FROM {t} WHERE NOT v @@ 'cat'"),
        // The session's configuration is the leaves' too: english would find no 'the'.
        "SET default_text_search_config = 'simple'".to_owned(),
        format!("SELECT id FROM {t} WHERE body @@ 'the' ORDER BY id"),
        format!("SELECT id FROM {t} WHERE to_tsvector(body) @@ to_tsquery('a & cat') ORDER BY id"),
        "RESET default_text_search_config".to_owned(),
    ]
}

async fn search(ctx: &Ctx, report: &mut Report) -> Result<()> {
    let tables = "CREATE TABLE tsq_r (id int PRIMARY KEY, body text, v tsvector); \
                  CREATE TABLE tsq_c (id int PRIMARY KEY, body text, v tsvector)";
    exec(
        &ctx.agg,
        &format!("{tables} WITH (storage = 'columnstore')"),
    )
    .await?;
    let result = within(async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS tsearch_oracle CASCADE; CREATE SCHEMA tsearch_oracle; \
                 SET search_path = tsearch_oracle; {tables}; RESET search_path"
            ))
            .await?;
        let (strata, strata_notices) = crate::roles::connect_noticed(&aggregator()?).await?;
        let (oracle, oracle_notices) = crate::roles::connect_noticed(&meta()?).await?;
        exec(&oracle, "SET search_path = tsearch_oracle").await?;
        let mut statements: Vec<String> = SEARCHES.iter().map(|s| s.to_string()).collect();
        statements.extend(searched("tsq_r"));
        statements.extend(searched("tsq_c")[..1].to_vec());
        let mut later: Vec<String> = searched("tsq_c")[1..].to_vec();
        let mut differs = Vec::new();
        for (n, batch) in [std::mem::take(&mut statements), std::mem::take(&mut later)]
            .into_iter()
            .enumerate()
        {
            if n == 1 {
                // Read from the segments.
                wait_flushed(ctx, "tsq_c").await?;
            }
            for sql in &batch {
                let s = crate::roles::answer(&strata, &strata_notices, sql).await;
                let p = crate::roles::answer(&oracle, &oracle_notices, sql).await;
                if s != p {
                    differs.push(format!("{sql}\n  strata    {s}\n  postgres  {p}"));
                }
            }
        }
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    })
    .await;
    report.check(
        "to_tsvector, to_tsquery, plainto_tsquery, phraseto_tsquery and websearch_to_tsquery \
         answer as Postgres's, by the default parser's tokens, the simple and english \
         configurations and the session's default_text_search_config, with its NOTICEs; @@ of \
         tsvector, tsquery and text matches as Postgres's, phrases included, in rowstore and \
         columnstore tables",
        result,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA tsearch_oracle CASCADE")
        .await;
    within(exec(&ctx.agg, "DROP TABLE tsq_r; DROP TABLE tsq_c")).await?;
    Ok(())
}

/// tsvector_op.c's, tsquery_op.c's and tsrank.c's functions and operators: setweight of all
/// lexemes and of some, its refused weights; strip, length (and text's), numnode, querytree;
/// `||` of vectors (positions after the first's greatest, limited) and of queries, `&&`, `!!`,
/// `<->` and tsquery_phrase with its distances, the empty query on either side; ts_rank and
/// ts_rank_cd with weights, every normalization, prefixes, phrases and stripped lexemes, and
/// the refused weights.
const FUNCTIONS: &[&str] = &[
    "SELECT setweight('a:1 b:2,3A c'::tsvector, 'b'), setweight('a:1 b:2 c:3'::tsvector, 'A', '{a,c,x}'), setweight('a:1'::tsvector, 'D'), setweight('a:1'::tsvector, 'ab')",
    "SELECT setweight('a b'::tsvector, 'x')",
    "SELECT strip('a:1A,2 b:3 c'::tsvector), length('a:1 b c:2,3'::tsvector), length(''::tsvector), numnode('a & b | !c'::tsquery), numnode(''::tsquery), numnode('a <-> b'::tsquery)",
    "SELECT querytree('a & !b'::tsquery), querytree('!a'::tsquery), querytree('a | !b'::tsquery), querytree('!a <-> b'::tsquery), querytree('a:* & (b | !c)'::tsquery), querytree(''::tsquery)",
    "SELECT 'a:1 b:2'::tsvector || 'b:1 c:3'::tsvector, 'a:1A'::tsvector || 'a:2B'::tsvector, 'x'::tsvector || 'a:1 b:3'::tsvector, ''::tsvector || 'a:5'::tsvector, 'a:1 b'::tsvector || 'b:2 c'::tsvector",
    "SELECT 'a'::tsvector || 'b', 'b:1'::tsvector || 'a:2', 'a:16383'::tsvector || 'a:5', 'a b' || 'c'::tsvector, 'x'::tsvector || 'y'::text",
    "SELECT 'a'::tsquery && 'b | c', 'a'::tsquery || 'b & c', !! 'a | b'::tsquery, 'a'::tsquery <-> 'b', tsquery_phrase('a', 'b', 3)",
    // One empty query each: strata raises a literal's NOTICE once a statement.
    "SELECT ''::tsquery && 'a'",
    "SELECT 'a'::tsquery || ''",
    "SELECT !! ''::tsquery",
    "SELECT 'a'::tsquery <-> ''",
    "SELECT 'a'::tsquery && 'b', 'a' && 'b'::tsquery, 'a'::tsquery || 'b', 'a' <-> 'b'::tsquery, 'a'::tsquery <-> 'b <-> c', tsquery_phrase('a', 'b', 0), !! 'x'",
    "SELECT tsquery_phrase('a', 'b', -1)",
    "SELECT tsquery_phrase('a', 'b', 16385)",
    "SELECT !! 5",
    "SELECT !! 'a'::text",
    "SELECT length('abc'), length('a b c'::tsvector), length(NULL::tsvector), numnode('(a | b) & !c <-> d'), querytree('!a & b')",
    "SELECT strip('a:1'::tsvector) || 'a:3', setweight(to_tsvector('fat cats'), 'A') || to_tsvector('ate rats')",
    "SELECT to_tsvector('fat cats') @@ (to_tsquery('cat') && !! to_tsquery('dog')), 'a:1 b:2'::tsvector @@ ('a'::tsquery <-> 'b')",
    "SELECT ts_rank(to_tsvector('fat cats ate fat rats'), to_tsquery('fat & rat')), ts_rank(to_tsvector('fat cats ate fat rats'), to_tsquery('fat | dog')), ts_rank_cd(to_tsvector('fat cats ate fat rats'), to_tsquery('fat & rat'))",
    "SELECT ts_rank('{0.1,0.2,0.4,1.0}', 'a:1A b:2B c:3'::tsvector, 'a & b'), ts_rank('a:1A b:2B c:3'::tsvector, 'a & b', 1), ts_rank_cd('a:1 b:5 a:9'::tsvector, 'a <-> b', 32), ts_rank('a b'::tsvector, 'a <-> b'), ts_rank_cd('a:1 b:3 c:5 a:7 b:9'::tsvector, 'a & b', 2|4|8|16)",
    "SELECT ts_rank(''::tsvector, 'a'), ts_rank('a'::tsvector, ''::tsquery), ts_rank_cd('a:1,2,3 b:4'::tsvector, 'a | b'), ts_rank('a:1,2,3 b:4'::tsvector, '!a')",
    "SELECT ts_rank(to_tsvector('english', 'The quick brown fox jumps over the lazy dog quick fox'), to_tsquery('quick & fox')), ts_rank_cd(to_tsvector('english', 'The quick brown fox jumps over the lazy dog quick fox'), to_tsquery('quick & fox'))",
    "SELECT n, ts_rank('b:1 c:3 d:4 b:6 c:8'::tsvector, 'b & c', n), ts_rank_cd('b:1 c:3 d:4 b:6 c:8'::tsvector, 'b & c', n), ts_rank('b:1A c:3 d:4'::tsvector, 'b | d', n), ts_rank_cd('b:1A c:3 d:4 b:9'::tsvector, 'b | d', n) FROM generate_series(0, 63) n ORDER BY n",
    "SELECT ts_rank_cd('a:1 b:2 c:3 a:4 b:5'::tsvector, 'a <-> b'), ts_rank_cd('a:1A b:2B c:3 a:4 b:5'::tsvector, 'a:A & b'), ts_rank_cd('{1,1,1,1}', 'a:1 b:3'::tsvector, 'a | b'), ts_rank_cd('a b'::tsvector, 'a & b')",
    "SELECT ts_rank('a:1 ab:2 abc:3'::tsvector, 'ab:* & a'), ts_rank_cd('a:1 ab:2 abc:3'::tsvector, 'ab:* & a'), ts_rank('a:1,2,3,4,5,6,7,8'::tsvector, 'a'), ts_rank('x:100 y:1'::tsvector, 'x & y')",
    "SELECT ts_rank('{0.1,0.2}', 'a'::tsvector, 'a')",
    "SELECT ts_rank('{0.1,0.2,0.3,1.5}', 'a'::tsvector, 'a')",
    "SELECT ts_rank('{0.1,0.2,NULL,1}', 'a'::tsvector, 'a')",
    "SELECT ts_rank('{-1,0.2,0.3,1}', 'a:1 b:2'::tsvector, 'a & b'), ts_rank_cd('{-1,0.2,0.3,1}', 'a:1 b:2'::tsvector, 'a & b')",
    "SELECT ts_rank('{{1,1},{1,1}}', 'a'::tsvector, 'a')",
];

async fn functions(report: &mut Report) {
    report.check(
        "setweight, strip, length, numnode, querytree, tsvector || tsvector, tsquery || && !! \
         <-> and tsquery_phrase, ts_rank and ts_rank_cd answer as Postgres's, in its float4 \
         arithmetic, with its refusals",
        within(async {
            let (strata, strata_notices) = crate::roles::connect_noticed(&aggregator()?).await?;
            let (oracle, oracle_notices) = crate::roles::connect_noticed(&meta()?).await?;
            let mut differs = Vec::new();
            for sql in FUNCTIONS {
                let s = crate::roles::answer(&strata, &strata_notices, sql).await;
                let p = crate::roles::answer(&oracle, &oracle_notices, sql).await;
                if s != p {
                    differs.push(format!("{sql}\n  strata    {s}\n  postgres  {p}"));
                }
            }
            ensure!(differs.is_empty(), "{}", differs.join("\n"));
            Ok(())
        })
        .await,
    );
}

const INDEXED: &str = "CREATE TABLE tsg (id int PRIMARY KEY, body text, v tsvector); \
    INSERT INTO tsg SELECT n, 'row ' || n || CASE n % 3 WHEN 0 THEN ' fat cats' WHEN 1 THEN ' lazy dogs' ELSE ' the rats' END, \
    to_tsvector('row ' || n || CASE WHEN n % 3 = 0 THEN ' fat cats' ELSE ' lazy dog' END) FROM generate_series(1, 300) n; \
    CREATE INDEX tsg_body ON tsg USING gin (to_tsvector('english', body)); \
    CREATE INDEX tsg_v ON tsg USING gin (v)";

/// `@@` filters of a rowstore table reach the leaves as Postgres's operator, which the leaves'
/// GIN indexes (of a column and of to_tsvector of one) serve, and the rows found are the oracle's.
async fn indexed(ctx: &Ctx, report: &mut Report) -> Result<()> {
    exec(&ctx.agg, INDEXED).await?;
    let result = within(async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS tsearch_oracle CASCADE; CREATE SCHEMA tsearch_oracle; \
                 SET search_path = tsearch_oracle; {INDEXED}; RESET search_path"
            ))
            .await?;
        let oracle = connect(&meta()?).await?;
        exec(&oracle, "SET search_path = tsearch_oracle").await?;
        let leaf = &ctx.leaves[0];
        let mut differs = Vec::new();
        for (sql, index) in [
            (
                "SELECT id FROM tsg WHERE to_tsvector('english', body) @@ to_tsquery('english', 'cat') ORDER BY id",
                "tsg_body",
            ),
            ("SELECT id FROM tsg WHERE v @@ 'dog & lazi' ORDER BY id", "tsg_v"),
            ("SELECT id FROM tsg WHERE v @@ plainto_tsquery('fat cat') ORDER BY id", "tsg_v"),
            ("SELECT id FROM tsg WHERE 'lazi <-> dog' @@ v ORDER BY id", "tsg_v"),
            ("SELECT id FROM tsg WHERE v @@ 'row:* & !cat' AND id % 7 = 0 ORDER BY id", "tsg_v"),
        ] {
            let plan = explain(ctx, sql).await?;
            let pushed = plan
                .lines()
                .find_map(|l| l.split_once("pushed=").map(|(_, p)| p))
                .and_then(|p| p.split(", partial=").next())
                .with_context(|| format!("{sql}: nothing pushed:\n{plan}"))?;
            ensure!(pushed.contains("@@"), "{sql}: the leaves are sent {pushed}");
            let schema = scalar(
                leaf,
                &format!(
                    "SELECT schemaname::text FROM pg_indexes WHERE indexname = '{index}' LIMIT 1"
                ),
            )
            .await?;
            leaf.batch_execute("SET enable_seqscan = off").await?;
            let used = rows(leaf, &format!("EXPLAIN SELECT 1 FROM \"{schema}\".tsg{pushed}")).await;
            leaf.batch_execute("RESET enable_seqscan").await?;
            let used = used?.concat().join("\n");
            ensure!(
                used.contains(index),
                "{sql}: a leaf plans {pushed} without {index}:\n{used}"
            );
            let (s, p) = (column(&ctx.agg, sql).await?, column(&oracle, sql).await?);
            if s != p {
                differs.push(format!("{sql}\n  strata    {s:?}\n  postgres  {p:?}"));
            }
        }
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    })
    .await;
    report.check(
        "@@ filters of rowstore tables reach the leaves as Postgres's @@, which their GIN indexes \
         on a tsvector column and on to_tsvector('english', text) answer, the rows Postgres's",
        result,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA tsearch_oracle CASCADE")
        .await;
    within(exec(&ctx.agg, "DROP TABLE tsg")).await?;
    Ok(())
}

fn error_text(e: &tokio_postgres::Error) -> String {
    match e.as_db_error() {
        Some(db) => format!("{} {}", db.code().code(), db.message()),
        None => e.to_string(),
    }
}
