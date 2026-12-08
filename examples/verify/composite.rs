//! Composite types (6h-6e), part of T4: the script runs on strata and on meta's Postgres and must
//! answer alike, statement by statement: CREATE TYPE … AS (…) and its pg_type row; record_in's
//! readings and refusals; ROW(…) and its casts to a composite; `(x).f`; columns of a composite in
//! a rowstore table and in a columnstore table's segments, written by INSERT, UPDATE and DELETE
//! and read back as record_out writes them; IS [NOT] NULL of a record; DROP TYPE while a column
//! or another composite has it. Then strata's own: each partition schema has the type.

use anyhow::{Result, ensure};

use crate::common::*;
use crate::enums::{Raw, copied_out, line, wait_flushed};
use crate::roles::{answer, connect_noticed};

const CLEANUP: &[&str] = &[
    "DROP TABLE IF EXISTS vc_r, vc_c, vc_j",
    "DROP DOMAIN IF EXISTS vc_dp",
    "DROP TABLE IF EXISTS vc_w, vc_w2",
    "DROP TYPE IF EXISTS vc_trio, vc_pair, vc_p2, vc_one, vc_wire, vc_js",
];

/// Where strata's columnstore table is declared so; Postgres's is a heap.
const COLUMNSTORE: &str = "{columnstore}";

/// A statement whose error's position is not compared: Postgres places a cast's 42846 at the
/// cast, strata nowhere (design.md D254).
const NO_POSITION: &str = "-- no position ";

/// Strata waits here until vc_c's rows are in segments; Postgres goes on.
const FLUSHED: &str = "-- vc_c flushed";

const SCRIPT: &[&str] = &[
    "CREATE TYPE vc_pair AS (a int, b text)",
    "CREATE TYPE vc_one AS (x numeric(6,2))",
    "CREATE TYPE vc_p2 AS (c int, d text)",
    "CREATE TYPE vc_trio AS (p vc_pair, n numeric(5,2), t timestamp, u uuid, v varchar(3))",
    "SELECT typname, typtype, typcategory, typlen, typbyval, typalign, typstorage, \
     typinput::text, typoutput::text, typreceive::text, typsend::text \
     FROM pg_type WHERE typname IN ('vc_pair', '_vc_pair') ORDER BY 1",
    "SELECT format_type('vc_pair'::regtype, NULL), 'vc_trio'::regtype::text, \
     to_regtype('_vc_pair')::text",
    // record_in.
    "SELECT '(1,x)'::vc_pair, pg_typeof('(1,x)'::vc_pair)",
    "SELECT ' ( 1 , x y ) '::vc_pair, '(,)'::vc_pair, '(,\"\")'::vc_pair",
    "SELECT '(1,\"a\"\"b\\\\c,d\")'::vc_pair, ('(1,\"a\"\"b\\\\c,d\")'::vc_pair).b",
    "SELECT '1,x'::vc_pair",
    "SELECT '(1)'::vc_pair",
    "SELECT '(1,2,3)'::vc_pair",
    "SELECT '(1,2'::vc_pair",
    "SELECT '(1,2) x'::vc_pair",
    "SELECT '(z,2)'::vc_pair",
    "SELECT '(1234.567)'::vc_one, '(\" 12.5 \")'::vc_one",
    "SELECT '(10000)'::vc_one",
    "SELECT '(\"(1,x)\",1.5,\"2020-01-02 03:04:05\",a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11,abc)'::vc_trio",
    "SELECT (('(\"(1,x)\",1.5,,,)'::vc_trio).p).b, ('(,,,,)'::vc_trio).p IS NULL",
    "SELECT '(,,,,abcd)'::vc_trio",
    "SELECT NULL::vc_pair, (NULL::vc_pair).a",
    // ROW(…), its fields and its casts.
    "SELECT ROW(1, 'a'), ROW(1, NULL, 'a b', '', 2.5), pg_typeof(ROW(1, 'a'))",
    // `(ROW(1, 'a')).f2` Postgres refuses (XX000, no conversion of unknown to text).
    "SELECT (ROW(1, 'a'::text)).f2, (ROW(2, 'y')::vc_pair).a, ROW(2, 'y')::vc_pair",
    "SELECT ROW(1.5, 2)::vc_pair",
    "SELECT ROW('7', 'z')::vc_pair, CAST(ROW(3, 'w') AS vc_pair)",
    "SELECT ROW(ROW(1, 'x'), 2, NULL, NULL, 'ab')::vc_trio",
    "SELECT ROW(1, 'a')::vc_pair::text, ROW(1, 'a')::vc_pair::text || '!'",
    "-- no position SELECT ROW(1)::vc_pair",
    "-- no position SELECT ROW(1, 'a', 2)::vc_pair",
    "SELECT (x).a, (x).b FROM (SELECT '(4,d)'::vc_pair AS x) s",
    // IS NULL of a record: all of its fields; IS NOT NULL: none.
    "SELECT ROW(NULL, NULL) IS NULL, ROW(1, NULL) IS NULL, ROW(1, NULL) IS NOT NULL, \
     ROW(1, 2) IS NOT NULL, NULL::vc_pair IS NULL, '(,)'::vc_pair IS NULL",
    // Columns.
    "CREATE TABLE vc_r (id int PRIMARY KEY, p vc_pair, t vc_trio)",
    "CREATE TABLE vc_c (id int PRIMARY KEY, p vc_pair){columnstore}",
    "INSERT INTO vc_r VALUES (1, ROW(1, 'x'), NULL), (2, '(2,\"y z\")', \
     '(\"(5,q)\",1.25,\"2021-03-04 05:06:07\",,ab)'), (3, NULL, NULL), (4, ROW(NULL, NULL), NULL), \
     (5, '(5,\"\")', ROW(ROW(6, 'r'), 2, NULL, NULL, 'c')), (6, ROW(6, NULL), NULL)",
    "INSERT INTO vc_r (id, p) VALUES (7, ROW(7, 'seven')) RETURNING *",
    "INSERT INTO vc_r (id, p) SELECT 8, '(8,eight)'",
    "INSERT INTO vc_c SELECT id, p FROM vc_r",
    FLUSHED,
    "SELECT * FROM vc_r ORDER BY id",
    "SELECT * FROM vc_c ORDER BY id",
    "SELECT id, (p).a, (p).b, p IS NULL, p IS NOT NULL FROM vc_r ORDER BY id",
    "SELECT id, (p).a + 1, upper((p).b) FROM vc_c ORDER BY id",
    "SELECT id, ((t).p).a, (t).n, (t).v FROM vc_r WHERE t IS NOT NULL ORDER BY id",
    "SELECT p FROM vc_r WHERE (p).a = 2",
    "SELECT id FROM vc_c WHERE (p).b IS NULL ORDER BY id",
    "SELECT p::text, length(p::text) FROM vc_r ORDER BY id",
    "UPDATE vc_r SET p = ROW(9, 'nine') WHERE id = 1 RETURNING *",
    "UPDATE vc_r SET p = '(3,three)' WHERE id = 3",
    "UPDATE vc_r SET t = ROW(p, 1, NULL, NULL, 'x') WHERE id = 6 RETURNING t",
    "DELETE FROM vc_r WHERE id = 4 RETURNING p",
    "SELECT * FROM vc_r ORDER BY id",
    "UPDATE vc_c SET p = ROW(7, 'seven') WHERE id = 2 RETURNING p, (p).b",
    "DELETE FROM vc_c WHERE (p).a = 5 RETURNING id",
    "SELECT * FROM vc_c ORDER BY id",
    // A table's name as its whole row, and records compared as Postgres compares them.
    "SELECT vc_c FROM vc_c ORDER BY id",
    "SELECT t, t.*, (t).id, t::text FROM vc_c t ORDER BY id",
    "SELECT row_to_json(vc_c), count(vc_c) OVER () FROM vc_c ORDER BY id",
    "SELECT ROW(1, 'a') = ROW(1, 'a'), ROW(1, 'a') < ROW(1, 'b'), ROW(1, NULL) = ROW(1, NULL), \
     ROW(1, NULL) <> ROW(2, NULL), ROW(1, NULL) < ROW(2, NULL), ROW(NULL, 1) < ROW(1, 2)",
    "SELECT (1, 2) <= (1, 2), ROW(1, 2) > (1, NULL), ROW(1, 2) >= ROW(1, 2), ROW(1, 2) = ROW(1, 2.5)",
    "SELECT ROW(1, NULL) IS DISTINCT FROM ROW(1, NULL), ROW(1, 2) IS NOT DISTINCT FROM ROW(1, 2)",
    "SELECT '(1,)'::vc_pair = '(1,)'::vc_pair, '(1,)'::vc_pair < '(1,a)'::vc_pair, \
     '(,a)'::vc_pair > '(1,a)'::vc_pair, '(1,a)'::vc_pair <> '(1,b)'::vc_pair",
    "SELECT id, p FROM vc_c ORDER BY p, id",
    "SELECT id, p FROM vc_r ORDER BY p DESC, id",
    "SELECT p, count(*) FROM vc_c GROUP BY p ORDER BY p",
    "SELECT DISTINCT p FROM vc_c ORDER BY 1",
    "SELECT a.id, b.id FROM vc_r a JOIN vc_c b ON a.p = b.p ORDER BY 1, 2",
    "SELECT id FROM vc_c WHERE p IN (ROW(1, 'x')::vc_pair, ROW(7, 'seven')::vc_pair) ORDER BY id",
    "SELECT id, p < ROW(2, 'a')::vc_pair FROM vc_c ORDER BY id",
    "SELECT id, (p).* FROM vc_c ORDER BY id",
    "SELECT ('(1,x)'::vc_pair).*, (ROW(1, 'a'::text)).*",
    "SELECT ((t).p).* FROM vc_r WHERE id = 5",
    "SELECT max(p) FROM vc_c",
    "SELECT ROW(1, 2) = ROW(1, 2, 3)",
    "SELECT (1, 2) < (1, 2, 3)",
    "SELECT p = '(1,x)' FROM vc_c",
    "SELECT '(1,x)'::vc_pair = ROW(1, 2)",
    "SELECT ROW(1, 2) = '(1,x)'::vc_pair",
    "SELECT '(1,x)'::vc_pair = ROW(1, 'x'::text), ROW(2, 'x'::text) > '(1,x)'::vc_pair",
    "SELECT '(1,x)'::vc_pair = '(1,x)'::vc_p2, '(1,x)'::vc_pair < '(2,a)'::vc_p2",
    "SELECT (1, 3) <= (1, 2), ROW(1, 3) >= ROW(1, 4), (1, 3) <= (1, NULL), (2, 1) >= (1, 5)",
    "INSERT INTO vc_r (id, p) VALUES (10, '(x,1)')",
    // A composite of json, which has no `=`: the leaves find the aggregator's rows by its text.
    "CREATE TYPE vc_js AS (a int, j json)",
    "CREATE TABLE vc_j (id int, v vc_js)",
    "INSERT INTO vc_j VALUES (1, ROW(1, '{\"a\":1}')), (2, ROW(2, '[1]')), (3, NULL)",
    "UPDATE vc_j SET v = ROW((v).a + 10, (v).j) WHERE id = 1",
    "UPDATE vc_j SET id = id + 1 WHERE (v).a = 2",
    "DELETE FROM vc_j WHERE (v).j::text = '[1]'",
    "SELECT * FROM vc_j ORDER BY id",
    "DROP TABLE vc_j",
    "DROP TYPE vc_js",
    // DROP TYPE while a column, a composite's attribute or a domain has it.
    "CREATE DOMAIN vc_dp AS vc_pair",
    "SELECT ROW(1, 'a')::vc_dp, ('(2,b)'::vc_dp).b",
    "DROP TYPE vc_pair",
    "DROP TYPE vc_one",
];

/// The script's answers on the server at `dsn`; `strata` waits for vc_c's flush.
async fn transcript(dsn: &str, strata: bool) -> Result<Vec<String>> {
    let (client, notices) = connect_noticed(dsn).await?;
    for sql in CLEANUP {
        let _ = client.simple_query(sql).await;
    }
    notices.lock().expect("notices").clear();
    let leaves = match strata {
        true => Some(connect_leaves().await?),
        false => None,
    };
    let mut out = Vec::new();
    for &sql in SCRIPT {
        if sql == FLUSHED {
            if let Some(leaves) = &leaves {
                wait_flushed(leaves, "vc_c").await?;
            }
            continue;
        }
        let storage = match strata {
            true => " WITH (storage = 'columnstore')",
            false => "",
        };
        let (sql, placed) = match sql.strip_prefix(NO_POSITION) {
            Some(sql) => (sql, false),
            None => (sql, true),
        };
        let sql = sql.replace(COLUMNSTORE, storage);
        let mut answered = answer(&client, &notices, &sql).await;
        if !placed && let Some((unplaced, _)) = answered.rsplit_once(" | ") {
            answered = unplaced.to_owned();
        }
        out.push(format!("{}\n  {answered}", sql.replace(storage, "")));
    }
    for sql in CLEANUP {
        let _ = client.simple_query(sql).await;
    }
    Ok(out)
}

/// Each partition schema has the type, a composite of the leaves' types.
async fn strata_only() -> Result<String> {
    let agg = connect(&aggregator()?).await?;
    let leaves = connect_leaves().await?;
    for sql in CLEANUP {
        let _ = agg.simple_query(sql).await;
    }
    exec(&agg, "CREATE TYPE vc_pair AS (a int, b text)").await?;
    let oid = scalar(&agg, "SELECT 'vc_pair'::regtype::oid").await?;
    for p in 0..PARTITIONS {
        let attributes = column(
            leaf_of(&leaves, p),
            &format!(
                "SELECT a.attname || ' ' || format_type(a.atttypid, a.atttypmod) || ' ' || \
                 coalesce(c.collname, '') FROM pg_attribute a \
                 LEFT JOIN pg_collation c ON c.oid = a.attcollation \
                 WHERE a.attrelid = (SELECT typrelid FROM pg_type \
                 WHERE oid = 'p{p}.\"composite {oid}\"'::regtype) ORDER BY a.attnum"
            ),
        )
        .await?;
        ensure!(
            attributes == ["a integer ", "b text pg_c_utf8"],
            "partition {p}'s composite {oid}: {attributes:?}"
        );
    }
    exec(&agg, "DROP TYPE vc_pair").await?;
    for p in 0..PARTITIONS {
        let left = scalar(
            leaf_of(&leaves, p),
            &format!("SELECT to_regtype('p{p}.\"composite {oid}\"') IS NULL"),
        )
        .await?;
        ensure!(left == "t", "partition {p} keeps composite {oid}");
    }
    Ok(format!("{PARTITIONS} partitions"))
}

/// COPY into and out of a table of a composite in text, csv and binary, and the extended
/// protocol's binary results and parameters (record_send, record_recv), on the server at `dsn`:
/// each answer a line. A refused COPY FROM is on a connection of its own.
async fn wire(dsn: &str) -> Result<Vec<String>> {
    let client = connect(dsn).await?;
    for sql in CLEANUP {
        let _ = client.simple_query(sql).await;
    }
    client
        .batch_execute(
            "CREATE TYPE vc_wire AS (a int, b text); \
             CREATE TABLE vc_w (id int PRIMARY KEY, p vc_wire); \
             CREATE TABLE vc_w2 (id int PRIMARY KEY, p vc_wire)",
        )
        .await?;
    let copy_in = |sql: &'static str, data: &'static [u8]| async move {
        let result: Result<String> = async {
            let client = connect(dsn).await?;
            let sink = client.copy_in(sql).await?;
            futures::pin_mut!(sink);
            futures::SinkExt::send(&mut sink, bytes::Bytes::from_static(data)).await?;
            Ok(format!("{} rows", sink.finish().await?))
        }
        .await;
        let context = (result.as_ref().err())
            .and_then(|e| e.downcast_ref::<tokio_postgres::Error>())
            .and_then(|e| e.as_db_error())
            .and_then(|db| db.where_())
            .map(|w| format!(" context {w}"))
            .unwrap_or_default();
        format!("{}{context}", line(result))
    };
    let mut out = vec![
        copy_in("COPY vc_w FROM STDIN", b"1\t(1,x)\n2\t\\N\n3\t(,\"a b\")\n").await,
        copy_in(
            "COPY vc_w FROM STDIN (FORMAT csv)",
            b"4,\"(4,\"\"y\"\")\"\n",
        )
        .await,
        copy_in("COPY vc_w FROM STDIN", b"5\t(z,1)\n").await,
    ];
    for sql in [
        "COPY (SELECT * FROM vc_w ORDER BY id) TO STDOUT",
        "COPY (SELECT p, id FROM vc_w ORDER BY id) TO STDOUT (FORMAT csv)",
    ] {
        out.push(line(
            copied_out(&client, sql)
                .await
                .map(|b| String::from_utf8_lossy(&b).into_owned()),
        ));
    }
    // Binary COPY out, then in again: record_send and record_recv.
    let binary = copied_out(
        &client,
        "COPY (SELECT id, p FROM vc_w ORDER BY id) TO STDOUT (FORMAT binary)",
    )
    .await?;
    out.push(format!("binary {binary:?}"));
    let taken = line(
        async {
            let client = connect(dsn).await?;
            let sink = client
                .copy_in("COPY vc_w2 FROM STDIN (FORMAT binary)")
                .await?;
            futures::pin_mut!(sink);
            futures::SinkExt::send(&mut sink, bytes::Bytes::from(binary)).await?;
            Ok(format!("{} rows", sink.finish().await?))
        }
        .await,
    );
    out.push(taken);
    out.push(line(
        rows(&client, "SELECT id, p::text FROM vc_w2 ORDER BY id")
            .await
            .map(|r| format!("{r:?}")),
    ));
    // The extended protocol in binary: the column's type, the value's bytes, parameters'.
    let statement = client.prepare("SELECT p FROM vc_w WHERE id = $1").await?;
    let own = scalar(&client, "SELECT 'vc_wire'::regtype::oid").await?;
    out.push(format!(
        "column of the type's oid: {}",
        statement.columns()[0].type_().oid().to_string() == own
    ));
    for id in [1i32, 3] {
        let values: Vec<Option<Raw>> = (client.query(&statement, &[&id]).await?)
            .iter()
            .map(|r| r.get(0))
            .collect();
        out.push(format!("{values:?}"));
    }
    let seven = b"\0\0\0\x02\0\0\0\x17\0\0\0\x04\0\0\0\x07\0\0\0\x19\0\0\0\x03sev";
    let one_column = b"\0\0\0\x01\0\0\0\x17\0\0\0\x04\0\0\0\x07";
    let wrong_type = b"\0\0\0\x02\0\0\0\x19\0\0\0\x01x\0\0\0\x19\0\0\0\x03sev";
    let short = b"\0\0\0\x02\0\0\0\x17\0\0\0\x04\0\0";
    let trailing = b"\0\0\0\x02\0\0\0\x17\0\0\0\x04\0\0\0\x07\0\0\0\x19\0\0\0\x03sevx";
    for (id, value) in [
        (7i32, &seven[..]),
        (8, &one_column[..]),
        (9, &wrong_type[..]),
        (10, &short[..]),
        (11, &trailing[..]),
    ] {
        let inserted = client
            .execute(
                "INSERT INTO vc_w VALUES ($1, $2)",
                &[&id, &Raw(value.to_vec())],
            )
            .await;
        out.push(line(inserted.map(|n| n.to_string()).map_err(Into::into)));
    }
    let compared = client
        .query(
            "SELECT id FROM vc_w WHERE p = $1::vc_wire ORDER BY id",
            &[&Raw(seven.to_vec())],
        )
        .await
        .map(|r| {
            format!(
                "{:?}",
                r.iter().map(|r| r.get::<_, i32>(0)).collect::<Vec<_>>()
            )
        });
    out.push(line(compared.map_err(Into::into)));
    for sql in CLEANUP {
        let _ = client.simple_query(sql).await;
    }
    Ok(out)
}

pub async fn checks(report: &mut Report) {
    let result = async {
        let strata = transcript(&aggregator()?, true).await?;
        let postgres = transcript(&meta()?, false).await?;
        let differs: Vec<String> = strata
            .iter()
            .zip(&postgres)
            .filter(|(s, p)| s != p)
            .map(|(s, p)| format!("strata:   {s}\n  Postgres: {p}"))
            .collect();
        ensure!(
            differs.is_empty() && strata.len() == postgres.len(),
            "{} of {} statements differ:\n{}",
            differs.len(),
            strata.len(),
            differs.join("\n")
        );
        Ok(format!("{} statements", strata.len()))
    }
    .await;
    report.detail(
        "composite types as Postgres has them: CREATE TYPE AS, pg_type, record_in, ROW and its \
         casts, (x).f, columns in rowstore and columnstore tables written and read as \
         record_out writes them, IS NULL of records, DROP TYPE of a type in use",
        result,
    );
    let wired = async {
        let strata = wire(&aggregator()?).await?;
        let postgres = wire(&meta()?).await?;
        ensure!(
            strata == postgres,
            "strata:\n  {}\nPostgres:\n  {}",
            strata.join("\n  "),
            postgres.join("\n  ")
        );
        Ok(format!("{} answers", strata.len()))
    }
    .await;
    report.detail(
        "composite columns on the wire as Postgres sends and takes them: COPY in text, csv and \
         binary (record_recv), binary results (record_send), binary parameters",
        wired,
    );
    report.detail(
        "composite types on the leaves: each partition schema has the type, which DROP TYPE drops",
        strata_only().await,
    );
}
