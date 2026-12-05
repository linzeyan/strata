//! Text search functions past the types (6h-6h-2): ts_headline of text, json and jsonb with
//! every option, the tsvector and tsquery functions, ts_rewrite, the dictionaries and the
//! parser's functions, regconfig, json's tsvectors and the snowball configurations, statement
//! by statement as meta's Postgres 17 answers, in an oracle schema of the same tables.

use anyhow::{Result, ensure};

use crate::common::*;
use crate::sql::{Ctx, wait_flushed};

/// How long a check's statements may take: a cover search that loops (a mutant's) would
/// otherwise hold the suite until the red proof's case timeout.
const LIMIT: std::time::Duration = std::time::Duration::from_secs(120);

async fn within<T>(check: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    match tokio::time::timeout(LIMIT, check).await {
        Ok(result) => result,
        Err(_) => anyhow::bail!("strata did not answer within {LIMIT:?}"),
    }
}

pub async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    headlines(report).await;
    headline_rows(ctx, report).await?;
    functions(report).await;
    function_rows(ctx, report).await
}

/// Each statement's answer, rows or refusal with its NOTICEs, where strata's and Postgres's
/// differ.
async fn compare(statements: &[String]) -> Result<Vec<String>> {
    let (strata, strata_notices) = crate::roles::connect_noticed(&aggregator()?).await?;
    let (oracle, oracle_notices) = crate::roles::connect_noticed(&meta()?).await?;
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

/// Postgres's regression document (tsearch.sql's headline tests).
const COLERIDGE: &str = "
Day after day, day after day,
  We stuck, nor breath nor motion,
As idle as a painted Ship
  Upon a painted Ocean.
Water, water, every where
  And all the boards did shrink;
Water, water, every where,
  Nor any drop to drink.
S. T. Coleridge (1772-1834)
";

const HTML: &str = "
<html>
<!-- some comment -->
<body>
Sea view wow <u>foo bar</u> <i>qq</i>
<a href=\"http://www.google.com/foo.bar.html\" target=\"_blank\">YES &nbsp;</a>
ff-bg
<script>
       document.write(15);
</script>
</body>
</html>";

/// ts_headline of each form: of a configuration (name or oid) or the session's, of text, json
/// and jsonb, the options deserialize_deflist reads (bare, quoted and E'' values, an int's
/// digits, quoted names) and prsd_headline's checks; covers of AND, OR, NOT, phrases and
/// prefixes, fragments, HighlightAll's tags and the default parser's token types; NULLs, the
/// empty query, a word too long to index, and Postgres's refusals and ambiguities.
fn headline_statements() -> Vec<String> {
    let mut statements: Vec<String> = [
        "paint&water",
        "breath&motion&water",
        "ocean",
        "day & drink",
        "day | drink",
        "day | !drink",
        "painted <-> Ship & drink",
        "painted <-> Ship | drink",
        "painted <-> Ship | !drink",
    ]
    .iter()
    .map(|q| format!("SELECT ts_headline('english', '{COLERIDGE}', to_tsquery('english', '{q}'))"))
    .collect();
    for (q, o) in [
        ("phraseto_tsquery('english', 'painted Ocean')", ""),
        ("phraseto_tsquery('english', 'idle as a painted Ship')", ""),
        ("to_tsquery('english', 'ocean')", ", 'MaxFragments=1'"),
        (
            "to_tsquery('english', 'Coleridge & stuck')",
            ", 'MaxFragments=2'",
        ),
        (
            "to_tsquery('english', 'ocean & seahorse')",
            ", 'MaxFragments=1'",
        ),
        (
            "to_tsquery('english', 'Coleridge & stuck')",
            ", 'MaxFragments=2,FragmentDelimiter=***'",
        ),
    ] {
        statements.push(format!(
            "SELECT ts_headline('english', '{COLERIDGE}', {q}{o})"
        ));
    }
    statements.extend(
        [
            "SELECT ts_headline('english', 'Lorem ipsum urna.  Nullam nullam ullamcorper urna.', to_tsquery('english','Lorem') && phraseto_tsquery('english','ullamcorper urna'), 'MaxWords=100, MinWords=1')",
            "SELECT ts_headline('english', 'Lorem ipsum urna.  Nullam nullam ullamcorper urna.', phraseto_tsquery('english','ullamcorper urna'), 'MaxWords=100, MinWords=5')",
            "SELECT ts_headline('english', 'Lorem ipsum urna.  Nullam nullam ullamcorper urna.', to_tsquery('english','Lorem') && phraseto_tsquery('english','ullamcorper urna'), 'MaxFragments=100, MaxWords=100, MinWords=1')",
            "SELECT ts_headline('simple', '1 2 3 1 3'::text, '1 <-> 3', 'MaxWords=2, MinWords=1'), ts_headline('simple', '1 2 3 1 3'::text, '1 & 3', 'MaxWords=4, MinWords=1'), ts_headline('simple', '1 2 3 1 3'::text, '1 <-> 3', 'MaxWords=4, MinWords=1')",
            // One empty query each: strata raises a NOTICE once a statement.
            "SELECT ts_headline('english', '', to_tsquery('english', ''))",
            "SELECT ts_headline('english', 'foo bar', to_tsquery('english', ''))",
            "SELECT ts_headline('The fat cats ate the fat rats on a mat', to_tsquery('fat & rat')), ts_headline('english', 'The fat cats ate the fat rats on a mat', to_tsquery('cat'), 'StartSel=<, StopSel=>, MaxWords=5, MinWords=2')",
            "SELECT ts_headline('A very long text about search engines and how full text search works in postgres with many words in it to show fragments', to_tsquery('search & postgres'), 'MaxFragments=2, MaxWords=6, MinWords=3, FragmentDelimiter=\" ... \"')",
            "SELECT ts_headline('simple', 'no match here at all', to_tsquery('simple', 'zebra')), pg_typeof(ts_headline('a', 'a'))",
            "SELECT ts_headline('<b>Bold</b> fat cat', to_tsquery('cat'), 'HighlightAll=true'), ts_headline('<b>Bold</b> fat cat', to_tsquery('cat')), ts_headline('<b>Bold</b> fat cat', to_tsquery('cat'), 'HighlightAll=TRUE')",
            "SELECT ts_headline('<b>B</b> c', 'c'::tsquery, 'HighlightAll=yes'), ts_headline('<b>B</b> c', 'c'::tsquery, 'HighlightAll=1'), ts_headline('<b>B</b> c', 'c'::tsquery, 'HighlightAll=on'), ts_headline('<b>B</b> c', 'c'::tsquery, 'HighlightAll=y, MinWords=0'), ts_headline('<b>B</b> c', 'c'::tsquery, 'HighlightAll=t, MaxWords=1, MinWords=5')",
            "SELECT ts_headline('<b>B</b> c', 'c'::tsquery, 'HighlightAll=off, MinWords=0')",
            "SELECT ts_headline('fat cat'::text, 'cat', 'StartSel=007, StopSel=+5'), ts_headline('fat cat'::text, 'cat', 'StartSel=1e3, StopSel=-0'), ts_headline('fat cat'::text, 'cat', 'StartSel=true, StopSel=false'), ts_headline('fat cat'::text, 'cat', 'StartSel=99999999999, StopSel=0x10')",
            "SELECT ts_headline('fat cat'::text, 'cat', 'StartSel=''<em class=\"x\">'', StopSel=''</em>'''), ts_headline('fat cat'::text, 'cat', 'StartSel=\"<em>\", StopSel=\"</\"\"em>\"'), ts_headline('fat cat'::text, 'cat', 'StartSel=E''<\\\\em>'', StopSel=''a''''b''')",
            "SELECT ts_headline('fat cat'::text, 'cat', '\"StartSel\" = [, StopSel = ]'), ts_headline('fat cat'::text, 'cat', 'startsel=[,stopsel=]'), ts_headline('fat cat'::text, 'cat', 'StartSel=, StopSel=]'), ts_headline('fat cat'::text, 'cat', 'StartSel='''''), ts_headline('fat cat'::text, 'cat', ''), ts_headline('fat cat'::text, 'cat', '   ,,  ')",
            "SELECT ts_headline('fat cat'::text, 'cat', '\"StartSel\" = [, \"Stop\"\"Sel\" = ]')",
            "SELECT ts_headline('fat cat'::text, 'cat', 'Foo=1')",
            "SELECT ts_headline('fat cat'::text, 'cat', 'StartSel')",
            "SELECT ts_headline('fat cat'::text, 'cat', 'StartSel x')",
            "SELECT ts_headline('fat cat'::text, 'cat', 'StartSel=')",
            "SELECT ts_headline('fat cat'::text, 'cat', 'StartSel=''abc')",
            "SELECT ts_headline('fat cat'::text, 'cat', 'StartSel=\"abc')",
            "SELECT ts_headline('fat cat'::text, 'cat', 'MaxWords=abc')",
            "SELECT ts_headline('fat cat'::text, 'cat', 'MaxWords=99999999999')",
            "SELECT ts_headline('fat cat'::text, 'cat', 'MaxWords=''  7 ''')",
            "SELECT ts_headline('fat cat'::text, 'cat', 'MaxWords=0x10'), ts_headline('fat cat'::text, 'cat', 'MaxWords=\"20\", MinWords=1_9'), ts_headline('fat cat'::text, 'cat', 'MaxWords=5, MinWords=6, HighlightAll=1')",
            "SELECT ts_headline('fat cat'::text, 'cat', 'MaxWords=5, MinWords=5')",
            "SELECT ts_headline('fat cat'::text, 'cat', 'MaxWords=5, MinWords=0')",
            "SELECT ts_headline('fat cat'::text, 'cat', 'ShortWord=-1')",
            "SELECT ts_headline('fat cat'::text, 'cat', 'MaxFragments=-1')",
            "SELECT ts_headline('fat cat'::text, 'cat', 'MaxWords=1.5')",
            "SELECT ts_headline('fat cat'::text, 'cat', 'MaxFragments=1, MaxWords=2, MinWords=1'), ts_headline('fat cat'::text, 'cat', 'MaxFragments=1, ShortWord=0, MaxWords=2, MinWords=1')",
            "SELECT ts_headline('fat cat', NULL::tsquery), ts_headline(NULL::text, 'cat'), ts_headline('fat cat'::text, 'cat', NULL::text), ts_headline('english', NULL::text, 'cat'::tsquery)",
            "SELECT ts_headline('fat cat', 'cat', NULL)",
            "SELECT ts_headline('nosuch', 'fat cat', 'cat'::tsquery)",
            "SELECT ts_headline('fat cat', 'cat'::text)",
            "SELECT ts_headline('fat cat'::varchar, 'cat'), ts_headline(3748, 'fat cat', 'cat'::tsquery), ts_headline('pg_catalog.simple', 'fat cat', 'cat'::tsquery), ts_headline('\"simple\"', 'fat cat', 'cat'::tsquery)",
            "SELECT ts_headline('simple', 'The the THE', 'the')",
            "SELECT ts_headline('simple', 'The the THE', 'the'::tsquery), ts_headline('english', 'The the THE cat', 'the'::tsquery), ts_headline('english', 'Postgres', 'postgr'::tsquery)",
            "SELECT ts_headline('fat cat', 'cat:*'), ts_headline('fat cats catalog', 'cat:*'), ts_headline('fat cats', 'cat:A'), ts_headline('the cat and the cat', 'cat & cat'), ts_headline('the cat and the cat', 'cat <-> cat'), ts_headline('cat cat', 'cat <-> cat')",
            "SELECT ts_headline('the cat and the dog', '!cat'), ts_headline('the cat and the dog', 'dog & !cat'), ts_headline('the cat and the dog', '!dog | cat'), ts_headline('a b c a d', '(a <-> b) | d'), ts_headline('a b c a d', '!(a <-> d) & c')",
            "SELECT ts_headline('http://www.example.com/a/b fat-cat cat-fat', 'cat'), ts_headline('foo-bar foo bar', 'foo <-> bar'), ts_headline('simple', 'a &amp; b <!-- c --> d', 'b'::tsquery), ts_headline('simple', 'a &amp; b <!-- c --> d', 'b'::tsquery, 'HighlightAll=1')",
            "SELECT ts_headline('a b c d e f g h i j k l m n o p q r s t u v w x y z a1 b1 c1 d1 e1 f1 g1 h1 i1 j1 k1 l1 m1 n1 o1 p1 q1 r1 s1 t1 u1 v1 w1 x1 y1 z1 end', 'end')",
            "SELECT ts_headline('simple', 'a b c d e f g h i j k l m n o p q r s t u v w x y z a1 b1 c1 d1 e1 f1 g1 h1 i1 j1 k1 l1 m1 n1 o1 p1 q1 r1 s1 t1 u1 v1 w1 x1 y1 z1 end', 'a & end'::tsquery), ts_headline('simple', 'a b c d e f g h i j k l m n o p q r s t u v w x y z a1 b1 c1 d1 e1 f1 g1 h1 i1 j1 k1 l1 m1 n1 o1 p1 q1 r1 s1 t1 u1 v1 w1 x1 y1 z1 end', 'a & end', 'MaxFragments=3, MaxWords=4, MinWords=2')",
            "SELECT ts_headline('simple', 'x y a b c x y d e f x y g h i x y', 'x <-> y', 'MaxFragments=2, MaxWords=3, MinWords=1'), ts_headline('simple', 'x y a b c x y d e f x y g h i x y', 'x & y', 'MaxFragments=10, MaxWords=5, MinWords=1, FragmentDelimiter=|')",
            "SELECT ts_headline('simple', '3.14 1.2.3 -5 +7 1e10 longwordhere ab', 'ab', 'MaxWords=3, MinWords=1'), ts_headline('simple', 'ab 3.14 1.2.3 -5 +7 1e10 longwordhere', 'ab', 'MaxWords=3, MinWords=2'), ts_headline('simple', 'one two three four five six seven', 'seven', 'MaxWords=3, MinWords=2'), ts_headline('simple', 'one two three four five six seven', 'one', 'MaxWords=3, MinWords=2, ShortWord=5')",
            "SELECT ts_headline('simple', 'Ünïcödé wörds ça va', 'wörds'::tsquery), ts_headline('simple', 'fat cat', 'cat'::tsquery, 'MaxWords=1, MinWords=0')",
            "SELECT ts_headline('english', 'x '||repeat('a', 2047)||' y', 'y'::tsquery), length(ts_headline('english', 'x '||repeat('a', 2046)||' y', 'y'::tsquery))",
            "SELECT ts_headline('simple', 'fat cat', ''::tsquery, 'MaxWords=1, MinWords=0')",
            "SELECT ts_headline('x', 'y', 'z', 'w', 'v')",
            "SELECT ts_headline(1, 'a')",
            "SELECT ts_headline('{\"a\": \"aaa bbb\", \"b\": {\"c\": \"ccc ddd fff\", \"c1\": \"ccc1 ddd1\"}, \"d\": [\"ggg hhh\", \"iii jjj\"]}'::json, tsquery('bbb & ddd & hhh')), ts_headline('english', '{\"a\": \"aaa bbb\", \"b\": {\"c\": \"ccc ddd fff\"}, \"d\": [\"ggg hhh\", \"iii jjj\"]}'::json, tsquery('bbb & ddd & hhh'), 'StartSel = <, StopSel = >')",
            "SELECT ts_headline('{\"a\": \"aaa bbb\", \"b\": {\"c\": \"ccc ddd fff\", \"c1\": \"ccc1 ddd1\"}, \"d\": [\"ggg hhh\", \"iii jjj\"]}'::jsonb, tsquery('bbb & ddd & hhh')), ts_headline('english', '{\"a\": \"aaa bbb\", \"b\": {\"c\": \"ccc ddd fff\"}, \"d\": [\"ggg hhh\", \"iii jjj\"]}'::jsonb, tsquery('bbb & ddd & hhh'), 'StartSel = <, StopSel = >')",
            "SELECT ts_headline('null'::json, tsquery('aaa & bbb')), ts_headline('{}'::json, tsquery('aaa & bbb')), ts_headline('[]'::json, tsquery('aaa & bbb')), ts_headline('null'::jsonb, tsquery('aaa & bbb')), ts_headline('{}'::jsonb, tsquery('aaa & bbb')), ts_headline('[]'::jsonb, tsquery('aaa & bbb'))",
            "SELECT ts_headline('{\"a\": \"fat cat\", \"b\": [1, true, null, \"cat\\\"s é\"], \"cat\": \"dog\", \"k\\\\\": 1.50}'::json, 'cat'), ts_headline('{\"a\": \"fat cat\", \"b\": [1, true, null, \"cat\\\"s é\"], \"cat\": \"dog\"}'::jsonb, 'cat'), ts_headline('{ \"a\" :  \"fat cat\" ,\"b\":[ 1 ,2 ], \"a\": \"cat\" }'::json, 'cat')",
            "SELECT ts_headline('\"fat cat\"'::json, 'cat'), ts_headline('\"fat cat\"'::jsonb, 'cat'), ts_headline('12'::json, 'cat'), ts_headline('12'::jsonb, 'cat'), pg_typeof(ts_headline('{}'::json, 'x')), pg_typeof(ts_headline('{}'::jsonb, 'x'))",
            "SELECT ts_headline('{\"a\":\"fat cat\"}'::jsonb, 'cat', 'StartSel=\"\\\"\", StopSel=\\')",
            "SELECT ts_headline('{\"a\":\"fat cat\"}'::json, 'cat', 'Foo=1')",
            "SELECT ts_headline('{\"a\":1}'::json, 'cat', 'Foo=1'), ts_headline('{\"a\":1}'::jsonb, 'cat', 'Foo=1')",
            "SELECT ts_headline('{\"a\":1}'::json, 'cat', 'Foo')",
            "SELECT ts_headline('english', '{\"a\":\"fat cats\"}'::jsonb, 'cat'), ts_headline('simple', '{\"a\":\"fat cats\"}'::jsonb, 'cat'), ts_headline('simple', '[\"a b\", \"b a\"]'::json, 'a <-> b'), ts_headline('simple', '[\"a b c\", \"d a b\"]'::jsonb, 'a <-> b', 'MaxWords=2, MinWords=1')",
            "SELECT tsvector('a b'), tsquery('a & b'), tsquery('x'::text), pg_typeof(tsquery('a')), tsvector('b a'::varchar), pg_typeof(tsvector('a'))",
            // json strings' positions carry on: past 16383 the phrase of the second is no cover.
            "SELECT ts_headline('simple', ('[\"' || repeat('x ', 16400) || '\", \"' || repeat('c ', 20) || 'a b\"]')::jsonb, 'a <-> b') -> 1, ts_headline('simple', ('[\"' || repeat('x ', 16400) || '\", \"' || repeat('c ', 20) || 'a b\"]')::json, 'a <-> b') -> 1, ts_headline('simple', ('[\"' || repeat('x ', 100) || '\", \"' || repeat('c ', 20) || 'a b\"]')::jsonb, 'a <-> b') -> 1",
            "SELECT tsquery(1)",
            "SELECT tsvector('a:0')",
            "SET default_text_search_config = 'simple'",
            "SELECT ts_headline('The cats', 'the'), ts_headline('{\"a\":\"The cats\"}'::jsonb, 'the'), ts_headline('The cats'::text, 'the', 'StartSel=*')",
            "RESET default_text_search_config",
        ]
        .map(str::to_owned),
    );
    statements.push(format!(
        "SELECT ts_headline('english', '{HTML}', to_tsquery('english', 'sea&foo'), 'HighlightAll=true')"
    ));
    statements.push(format!(
        "SELECT ts_headline('english', '{HTML}', to_tsquery('english', 'sea&foo'))"
    ));
    statements.extend(random_headlines());
    statements
}

/// Documents, queries and options drawn from a fixed seed, as many cases as a hand could not
/// write: each word kind of the default parser, every query operator, every option.
fn random_headlines() -> Vec<String> {
    const VOCAB: &[&str] = &[
        "a",
        "b",
        "c",
        "d",
        "ab",
        "abc",
        "cat",
        "cats",
        "dog",
        "the",
        "and",
        "foo-bar",
        "x-1",
        "3.14",
        "42",
        "-7",
        "1.2.3",
        "http://h.com/p",
        "<i>",
        "</i>",
        "&amp;",
        "über",
        "<!-- c -->",
        "me@x.org",
        "1e5",
    ];
    const WORDS: &[&str] = &[
        "a", "b", "c", "d", "ab", "cat", "dog", "foo", "bar", "x", "über", "the",
    ];
    let mut seed: u64 = 0x2545_f491_4f6c_dd1d;
    let mut next = move |n: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % n as u64) as usize
    };
    fn query(next: &mut dyn FnMut(usize) -> usize, depth: u32) -> String {
        match next(20) {
            r if depth > 3 || r < 7 => {
                let word = WORDS[next(WORDS.len())];
                match next(7) {
                    0 => format!("{word}:*"),
                    _ => word.to_owned(),
                }
            }
            r if r < 9 => format!("!{}", query(next, depth + 1)),
            _ => {
                let op = ["&", "|", "<->", "<2>", "&", "|"][next(6)];
                let (l, r) = (query(next, depth + 1), query(next, depth + 1));
                format!("({l} {op} {r})")
            }
        }
    }
    let mut rows = Vec::new();
    for id in 0..150 {
        let doc: Vec<&str> = (0..next(50)).map(|_| VOCAB[next(VOCAB.len())]).collect();
        let q = query(&mut next, 0);
        let mut options = Vec::new();
        if next(7) > 0 {
            let max = 2 + next(13);
            options.push(format!("MaxWords={max}, MinWords={}", 1 + next(max - 1)));
        }
        if next(5) < 2 {
            options.push(format!("ShortWord={}", next(5)));
        }
        if next(5) < 2 {
            options.push(format!("MaxFragments={}", next(4)));
        }
        if next(10) == 0 {
            options.push("HighlightAll=true".to_owned());
        }
        if next(5) == 0 {
            options.push("FragmentDelimiter=|".to_owned());
        }
        rows.push(format!(
            "({id}, '{}', '{q}', '{}')",
            doc.join(" "),
            options.join(", ")
        ));
    }
    ["simple", "english"]
        .map(|config| {
            format!(
                "SELECT id, ts_headline('{config}', doc, q::tsquery, o) FROM (VALUES {}) AS t(id, doc, q, o) ORDER BY id",
                rows.join(", ")
            )
        })
        .to_vec()
}

async fn headlines(report: &mut Report) {
    report.check(
        "ts_headline of text, json and jsonb answers as Postgres's: hlCover's covers of every \
         query operator, mark_hl_words and mark_hl_fragments by MaxWords, MinWords, ShortWord, \
         MaxFragments and HighlightAll, StartSel, StopSel and FragmentDelimiter as \
         deserialize_deflist reads them, prsd_headline's refusals, json and jsonb string values",
        within(async {
            let differs = compare(&headline_statements()).await?;
            ensure!(differs.is_empty(), "{}", differs.join("\n"));
            Ok(())
        })
        .await,
    );
}

const TABLE: &str = "id int PRIMARY KEY, body text, j json, jb jsonb, q tsquery, o text";

const ROWS: &str = "(1, 'The fat cats ate the fat rats on a mat', '{\"t\": \"fat cats\", \"n\": [1, \"the rats\"]}', '{\"t\": \"fat cats\", \"n\": [1, \"the rats\"]}', 'fat & rat', 'MaxWords=4, MinWords=2'), \
    (2, 'A dog chased a cat up a tree and the cat ran', '[\"a dog\", {\"k\": \"cat\"}]', '[\"a dog\", {\"k\": \"cat\"}]', 'cat <-> ran', NULL), \
    (3, NULL, NULL, NULL, NULL, NULL), \
    (4, 'supernovae stars shine in the night sky far away from earth', '\"stars\"', '\"stars\"', 'star | sky', 'MaxFragments=2, MaxWords=3, MinWords=1, StartSel=[, StopSel=]'), \
    (5, 'nothing here', '{}', '{}', 'zebra', 'HighlightAll=true')";

/// Headlines of a table's columns: each form, per row options and NULLs, in a filter, under the
/// session's configuration, a prepared statement's parameters and a table made of them.
fn headline_rows_of(t: &str) -> Vec<String> {
    vec![
        format!(
            "SELECT id, ts_headline(body, q), ts_headline('simple', body, q), ts_headline(body, q, o), ts_headline('english', body, q, o) FROM {t} ORDER BY id"
        ),
        format!(
            "SELECT id, ts_headline(j, q), ts_headline(jb, q), ts_headline('simple', j, q, 'StartSel=<, StopSel=>'), ts_headline('english', jb, q, o) FROM {t} ORDER BY id"
        ),
        format!("SELECT id FROM {t} WHERE ts_headline(body, q) LIKE '%<b>cat</b>%' ORDER BY id"),
        format!(
            "SELECT ts_headline(body, to_tsquery(split_part(body, ' ', 2))) FROM {t} ORDER BY id"
        ),
        format!("SELECT id, ts_headline(body, q, 'Bad=1') FROM {t} ORDER BY id"),
        format!("SELECT id, ts_headline(body, q, 'Bad=1') FROM {t} WHERE body IS NULL"),
        "SET default_text_search_config = 'simple'".to_owned(),
        format!(
            "SELECT id, ts_headline(body, q), ts_headline(jb, q), ts_headline(j, q, 'MaxWords=3, MinWords=1') FROM {t} ORDER BY id"
        ),
        // A filter a leaf worker may compute, in the session's configuration.
        format!(
            "SELECT id FROM {t} WHERE ts_headline(body, 'the'::tsquery) LIKE '%<b>The</b>%' ORDER BY id"
        ),
        format!(
            "SELECT id FROM {t} WHERE ts_headline(body, 'the'::tsquery, 'StartSel=<') LIKE '%<The</b>%' ORDER BY id"
        ),
        "RESET default_text_search_config".to_owned(),
        format!(
            "CREATE TABLE {t}_h AS SELECT id, ts_headline(body, q) AS h, ts_headline(jb, q) AS hb, ts_headline(j, q) AS hj FROM {t}"
        ),
        format!(
            "SELECT id, h, hb, hj, pg_typeof(h), pg_typeof(hb), pg_typeof(hj), hb -> 't', hj -> 'n' FROM {t}_h ORDER BY id"
        ),
        format!("DROP TABLE {t}_h"),
    ]
}

/// tsfuncs.sql's statements: ts_delete, ts_filter, tsvector_to_array, array_to_tsvector, `@>`
/// and `<@`, ts_rewrite (QTNSort's orders, subsets of ANDs and ORs, removals), ts_lexize,
/// ts_token_type, ts_parse, ts_debug, get_current_ts_config, regconfig's input and output,
/// to_tsvector and json_to_tsvector of json and jsonb with their flags, the snowball
/// configurations' stems and stop words, and Postgres's refusals.
async fn functions(report: &mut Report) {
    report.check(
        "the tsvector and tsquery functions, ts_rewrite, ts_lexize, ts_token_type, ts_parse, \
         ts_debug, regconfig, json's tsvectors and 16 snowball configurations answer as \
         Postgres's",
        within(async {
            let statements: Vec<String> = (include_str!("tsfuncs.sql").lines())
                .filter(|l| !l.starts_with("--") && !l.is_empty())
                .map(str::to_owned)
                .collect();
            let differs = compare(&statements).await?;
            ensure!(differs.is_empty(), "{}", differs.join("\n"));
            Ok(())
        })
        .await,
    );
}

/// `statements` answered by strata and by meta in the schema `schema`, where `tables` (its
/// statements, the columnstore's WITH left out) made the same tables.
async fn oracle_compare(
    ctx: &Ctx,
    schema: &str,
    tables: &str,
    statements: &[String],
) -> Result<()> {
    ctx.meta
        .batch_execute(&format!(
            "DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}; \
             SET search_path = {schema}; {}; RESET search_path",
            tables.replace(" WITH (storage = 'columnstore')", "")
        ))
        .await?;
    let (strata, strata_notices) = crate::roles::connect_noticed(&aggregator()?).await?;
    let (oracle, oracle_notices) = crate::roles::connect_noticed(&meta()?).await?;
    exec(&oracle, &format!("SET search_path = {schema}")).await?;
    let mut differs = Vec::new();
    for sql in statements {
        let s = crate::roles::answer(&strata, &strata_notices, sql).await;
        let p = crate::roles::answer(&oracle, &oracle_notices, sql).await;
        if s != p {
            differs.push(format!("{sql}\n  strata    {s}\n  postgres  {p}"));
        }
    }
    ensure!(differs.is_empty(), "{}", differs.join("\n"));
    Ok(())
}

const FUNCTION_TABLE: &str = "k int PRIMARY KEY, v tsvector, q tsquery, t tsquery, s tsquery, w text[], d text, j json, jb jsonb";

const FUNCTION_ROWS: &str = "(1, 'a:1A b:2B c:3', 'a & b', 'a', 'c | d', '{a}', 'The fat cats', '{\"a\": \"fat cats\", \"n\": 1}', '{\"a\": \"fat cats\", \"n\": 1}'), \
    (2, 'x y:4D', 'x | y & z', 'y & z', '', '{y,z}', 'a b-c 3.14', '[\"x\", true]', '[\"x\", true]'), \
    (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL), \
    (4, '', '', 'a', 'b', '{}', '', '{}', '{}')";

/// The functions of a table's columns: in the select list, in filters, LATERAL in FROM, of the
/// session's configuration, a table made of them and a prepared statement's parameters.
fn function_rows_of(t: &str) -> Vec<String> {
    [
        format!("SELECT k, ts_delete(v, w), ts_delete(v, w[1]), ts_filter(v, '{{a,d}}'), tsvector_to_array(v), array_to_tsvector(w) FROM {t} ORDER BY k"),
        format!("SELECT k, q @> t, t <@ q, q @> 'a', ts_rewrite(q, t, s), ts_rewrite(t, q, s), tsq_mcontains(q, s), tsq_mcontained(t, q) FROM {t} ORDER BY k"),
        format!("SELECT k, to_tsvector(j), to_tsvector('simple', jb), json_to_tsvector(j, '\"all\"'), jsonb_to_tsvector('english', jb, '[\"string\",\"numeric\"]') FROM {t} ORDER BY k"),
        format!("SELECT k, ts_lexize('english_stem', d), to_tsvector('german', d), to_tsvector(get_current_ts_config(), d) FROM {t} ORDER BY k"),
        format!("SELECT x.* FROM {t}, LATERAL ts_debug(d) x WHERE k = 1"),
        format!("SELECT x.* FROM {t}, LATERAL ts_debug('simple', d) x WHERE k = 2"),
        format!("SELECT x.* FROM {t}, LATERAL ts_parse('default', d) x WHERE k = 2"),
        format!("SELECT count(*) FROM {t}, LATERAL ts_debug(d) x"),
        format!("SELECT k FROM {t} WHERE q @> 'a' ORDER BY k"),
        format!("SELECT k FROM {t} WHERE cardinality(tsvector_to_array(v)) > 1 ORDER BY k"),
        // Of no empty tsquery and no regconfig: strata's CREATE TABLE AS reads a tsquery again
        // (an empty one's NOTICE) and makes a regconfig column text.
        format!("CREATE TABLE {t}_f AS SELECT k, ts_delete(v, w) AS dv, tsvector_to_array(v) AS a, ts_rewrite(q, t, s) AS r, ts_lexize('english_stem', d) AS l FROM {t} WHERE k <> 4"),
        format!("SELECT k, dv, a, r, l, pg_typeof(dv), pg_typeof(a), pg_typeof(r), pg_typeof(l) FROM {t}_f ORDER BY k"),
        format!("DROP TABLE {t}_f"),
        "SET default_text_search_config = 'german'".to_owned(),
        format!("SELECT k, to_tsvector(d), ts_lexize('german_stem', d), get_current_ts_config() FROM {t} ORDER BY k"),
        "RESET default_text_search_config".to_owned(),
    ]
    .to_vec()
}

async fn function_rows(ctx: &Ctx, report: &mut Report) -> Result<()> {
    let tables = format!(
        "CREATE TABLE tf_r ({FUNCTION_TABLE}); CREATE TABLE tf_c ({FUNCTION_TABLE}) WITH (storage = 'columnstore'); \
         INSERT INTO tf_r VALUES {FUNCTION_ROWS}; INSERT INTO tf_c VALUES {FUNCTION_ROWS}"
    );
    exec(&ctx.agg, &tables).await?;
    let result = within(async {
        wait_flushed(ctx, "tf_c").await?;
        let mut statements = function_rows_of("tf_r");
        statements.extend(function_rows_of("tf_c"));
        statements.extend(
            [
                "PREPARE tf_p(tsquery, tsquery, tsquery) AS SELECT ts_rewrite($1, $2, $3)",
                "EXECUTE tf_p('a & b', 'a', 'z')",
                "PREPARE tf_p2(tsvector, text[]) AS SELECT ts_delete($1, $2), ts_filter($1, '{a}')",
                "EXECUTE tf_p2('a:1A b:2', '{b}')",
                "SET default_text_search_config = 'german'",
                "SELECT get_current_ts_config(), to_tsvector('Die Häuser'), plainto_tsquery('Häuser')",
                "SELECT x.* FROM ts_debug('Häuser') x",
                "RESET default_text_search_config",
            ]
            .map(str::to_owned),
        );
        oracle_compare(ctx, "tsfuncs_oracle2", &tables, &statements).await
    })
    .await;
    report.check(
        "the tsvector and tsquery functions, ts_rewrite, ts_debug, ts_parse and json's tsvectors \
         of rowstore and segment rows answer as Postgres's: in the select list, filters, LATERAL, \
         the session's configuration, tables made of them and prepared parameters",
        result,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA tsfuncs_oracle2 CASCADE")
        .await;
    within(exec(&ctx.agg, "DROP TABLE tf_r; DROP TABLE tf_c")).await?;
    Ok(())
}

async fn headline_rows(ctx: &Ctx, report: &mut Report) -> Result<()> {
    exec(
        &ctx.agg,
        &format!(
            "CREATE TABLE th_r ({TABLE}); CREATE TABLE th_c ({TABLE}) WITH (storage = 'columnstore'); \
             INSERT INTO th_r VALUES {ROWS}; INSERT INTO th_c VALUES {ROWS}"
        ),
    )
    .await?;
    let result = within(async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS tsfuncs_oracle CASCADE; CREATE SCHEMA tsfuncs_oracle; \
                 SET search_path = tsfuncs_oracle; CREATE TABLE th_r ({TABLE}); \
                 CREATE TABLE th_c ({TABLE}); INSERT INTO th_r VALUES {ROWS}; \
                 INSERT INTO th_c VALUES {ROWS}; RESET search_path"
            ))
            .await?;
        // Read from the segments.
        wait_flushed(ctx, "th_c").await?;
        let mut statements = headline_rows_of("th_r");
        statements.extend(headline_rows_of("th_c"));
        statements.extend(
            [
                "PREPARE th_p(text, tsquery, text) AS SELECT ts_headline($1, $2, $3)",
                "EXECUTE th_p('fat cats ate', 'cat', 'StartSel=*, StopSel=*')",
                "PREPARE th_p2 AS SELECT ts_headline('english', $1, $2::tsquery)",
                "EXECUTE th_p2('fat cats ate', 'cat')",
            ]
            .map(str::to_owned),
        );
        let (strata, strata_notices) = crate::roles::connect_noticed(&aggregator()?).await?;
        let (oracle, oracle_notices) = crate::roles::connect_noticed(&meta()?).await?;
        exec(&oracle, "SET search_path = tsfuncs_oracle").await?;
        let mut differs = Vec::new();
        for sql in &statements {
            let s = crate::roles::answer(&strata, &strata_notices, sql).await;
            let p = crate::roles::answer(&oracle, &oracle_notices, sql).await;
            if s != p {
                differs.push(format!("{sql}\n  strata    {s}\n  postgres  {p}"));
            }
        }
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    })
    .await;
    report.check(
        "ts_headline of rowstore and segment rows answers as Postgres's: text, json and jsonb \
         columns, each row's query and options, NULLs, the session's configuration, prepared \
         parameters, and tables made of headlines",
        result,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA tsfuncs_oracle CASCADE")
        .await;
    within(exec(&ctx.agg, "DROP TABLE th_r; DROP TABLE th_c")).await?;
    Ok(())
}
