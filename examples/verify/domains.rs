//! Domains (6h-6d), part of T4: the script runs on strata and on meta's Postgres and must answer
//! alike, statement by statement: CREATE DOMAIN over integers, varchar(n), numeric(p,s), arrays,
//! text with COLLATE "C", an enum and another domain, NOT NULL, CHECK (VALUE …) and DEFAULT; casts
//! checked with 23514 and 23502 naming the domain cast to (a domain over another checks the
//! base's constraints first, under its own name); pg_typeof the domain's name, its operators the
//! base type's; columns of domains in a rowstore table and in a columnstore table's segments,
//! written by INSERT, INSERT … SELECT, UPDATE, ON CONFLICT DO UPDATE and COPY, each checked by the
//! leaves' domain and refused in the domain's name; the DEFAULT of a column without one; CREATE
//! TABLE AS; DROP DOMAIN and DROP TYPE with what depends on them (2BP01, or with CASCADE the
//! domains over the type and the columns gone), and the refusals
//! CREATE DOMAIN leaves to the leaves' DefineDomain. Then the extended protocol: the base type's
//! oid in RowDescription, bound parameters checked.

use std::time::Duration;

use anyhow::{Result, ensure};
use tokio_postgres::Client;

use crate::common::*;
use crate::roles::{answer, connect_noticed};

const CLEANUP: &[&str] = &[
    "DROP TABLE IF EXISTS vd_r, vd_c, vd_d, vd_m, vd_k, vd_w, vd_cc, vd_cg, vd_ar, vd_t1, vd_t2, vd_t3",
    "DROP DOMAIN IF EXISTS vd_pos3, vd_nn2, vd_nn, vd_ba, vd_q, vd_q2, vd_long_name_long_name_long_name_long_name_long_name_long_nam, vd_cf2, vd_cf",
    "DROP DOMAIN IF EXISTS vd_cs, vd_ap2, vd_ap, vd_ren, vd_pos2, vd_pos, vd_vc, vd_num, vd_arr, vd_tc, vd_dv, vd_dvv, vd_dm2, vd_dm, \
     vd_e1, \"vd_E2\", vd_cd2, vd_cd, vd_ci2, vd_ci",
    "DROP TYPE IF EXISTS vd_mood, vd_ce",
];

/// Where strata's columnstore table is declared so; Postgres's is a heap.
const COLUMNSTORE: &str = "{columnstore}";

/// Strata waits here until the named table's rows are in segments; Postgres goes on.
const FLUSHED: &str = "-- flushed ";

const SCRIPT: &[&str] = &[
    "CREATE DOMAIN vd_pos AS int CHECK (VALUE > 0)",
    "CREATE DOMAIN vd_pos2 AS vd_pos CONSTRAINT small CHECK (VALUE < 100) NOT NULL",
    "CREATE DOMAIN vd_vc AS varchar(5) DEFAULT 'abc'",
    "CREATE DOMAIN vd_num AS numeric(6,2) CONSTRAINT b CHECK (VALUE <> 0) \
     CONSTRAINT a CHECK (VALUE > -5)",
    "CREATE DOMAIN vd_arr AS int[] CHECK (array_length(VALUE, 1) < 3)",
    "CREATE DOMAIN vd_tc AS text COLLATE \"C\" CHECK (VALUE <> '')",
    // Casts: the constraints in Postgres's order, under the name of the domain cast to.
    "SELECT 5::vd_pos, pg_typeof(5::vd_pos), pg_typeof(5::vd_pos + 1), pg_typeof(5::vd_pos2)",
    "SELECT 0::vd_pos",
    "SELECT 200::vd_pos2",
    "SELECT 0::vd_pos2",
    "SELECT NULL::vd_pos2",
    "SELECT NULL::vd_pos, CAST(7 AS vd_pos), CAST(NULL AS vd_pos)",
    "SELECT 0::vd_num",
    "SELECT 'abcdef'::vd_vc, pg_typeof('a'::vd_vc)",
    "SELECT '{1,2,3}'::vd_arr",
    "SELECT '{1,2}'::vd_arr, pg_typeof('{1}'::vd_arr)",
    "SELECT 1.5::vd_pos",
    "SELECT 'x'::vd_pos",
    "SELECT ''::vd_tc",
    "SELECT CASE WHEN false THEN 0::vd_pos END",
    // A domain over another checks the base's constraints first, then its own; CHECKs by name.
    "CREATE DOMAIN vd_pos3 AS vd_pos CONSTRAINT big CHECK (VALUE > 5)",
    "SELECT (-1)::vd_pos3",
    "CREATE DOMAIN vd_nn AS int NOT NULL CHECK (VALUE > 0)",
    "CREATE DOMAIN vd_nn2 AS vd_nn CONSTRAINT a CHECK (VALUE IS NOT NULL)",
    "SELECT NULL::vd_nn2",
    "CREATE DOMAIN vd_ba AS int CONSTRAINT b CHECK (VALUE > 0) CONSTRAINT a CHECK (VALUE > 1)",
    "SELECT 0::vd_ba",
    // ChooseConstraintName: apart from every constraint name of the schema, cut to 63 bytes.
    "CREATE DOMAIN vd_q AS int CONSTRAINT vd_q2_check CHECK (VALUE > 0)",
    "CREATE DOMAIN vd_q2 AS int CHECK (VALUE > 0)",
    "CREATE DOMAIN vd_long_name_long_name_long_name_long_name_long_name_long_nam AS int CHECK (VALUE > 0) NOT NULL",
    "SELECT t.typname, c.conname FROM pg_constraint c JOIN pg_type t ON t.oid = c.contypid \
     WHERE t.typname IN ('vd_q2', 'vd_long_name_long_name_long_name_long_name_long_name_long_nam') ORDER BY 1, 2",
    "DROP DOMAIN vd_pos3, vd_nn2, vd_nn, vd_ba, vd_q, vd_q2, vd_long_name_long_name_long_name_long_name_long_name_long_nam",
    // Columns.
    "CREATE TABLE vd_r (k int PRIMARY KEY, a vd_pos, b vd_pos2, c vd_vc, d vd_num, e vd_tc)",
    "INSERT INTO vd_r VALUES (1, 1, 2, 'x', 1, 'q')",
    "INSERT INTO vd_r VALUES (2, 0, 2, 'x', 1, 'q')",
    "INSERT INTO vd_r VALUES (3, 1, NULL, 'x', 1, 'q')",
    "INSERT INTO vd_r VALUES (4, 1, 200, 'x', 1, 'q')",
    "INSERT INTO vd_r VALUES (5, 1, 2, 'abcdefg', 1, 'q')",
    "INSERT INTO vd_r VALUES (6, 1, 2, 'x', 0, 'q')",
    "INSERT INTO vd_r VALUES (7, 1, 2, 'x', 1, '')",
    "INSERT INTO vd_r VALUES (8, 3, 4, 'y', 2.5, 'r')",
    "INSERT INTO vd_r (k, a, b) SELECT 9, 0, 5",
    "INSERT INTO vd_r (k, a, b) SELECT 9, 9, 5",
    "SELECT * FROM vd_r ORDER BY k",
    "SELECT k, a + b, pg_typeof(a), pg_typeof(b), pg_typeof(c), pg_typeof(a + b), a = 1, \
     c || '!', d * 2 FROM vd_r ORDER BY k",
    "SELECT k FROM vd_r WHERE a = 3::vd_pos ORDER BY k",
    "SELECT sum(a), max(b), min(c) FROM vd_r",
    "UPDATE vd_r SET a = 0 WHERE k = 1",
    "UPDATE vd_r SET a = a - 1 WHERE k = 1",
    "UPDATE vd_r SET b = NULL WHERE k = 1",
    "UPDATE vd_r SET a = a + 1",
    "INSERT INTO vd_r (k, a, b) VALUES (1, 2, 3) ON CONFLICT (k) DO UPDATE SET a = excluded.a - 10",
    "INSERT INTO vd_r (k, a, b) VALUES (10, 2, 3) RETURNING a, b, c",
    "DELETE FROM vd_r WHERE a = 2::vd_pos",
    "SELECT k, a FROM vd_r ORDER BY k",
    "CREATE TABLE vd_k AS SELECT k, a, c FROM vd_r",
    "SELECT pg_typeof(a), pg_typeof(c) FROM vd_k LIMIT 1",
    "INSERT INTO vd_k VALUES (20, 0, 'x')",
    // A columnstore table's rows in segments.
    "CREATE TABLE vd_c (k int, a vd_pos, c vd_vc, PRIMARY KEY (k)){columnstore}",
    "INSERT INTO vd_c SELECT g, g, 'v' || g FROM generate_series(1, 20) g",
    "INSERT INTO vd_c VALUES (21, -1, 'x')",
    "-- flushed vd_c",
    "SELECT k, a, c, pg_typeof(a), pg_typeof(c) FROM vd_c WHERE k < 4 ORDER BY k",
    "SELECT count(*), sum(a) FROM vd_c WHERE a > 10",
    "UPDATE vd_c SET a = a - 5 WHERE k = 3",
    "UPDATE vd_c SET a = a + 100, c = 'w' WHERE k = 3",
    "SELECT k, a, c FROM vd_c WHERE k = 3",
    // DEFAULT: the domain's, its base domain's, of a column without its own.
    "CREATE DOMAIN vd_dv AS varchar(5) DEFAULT 'abc' NOT NULL",
    "CREATE DOMAIN vd_dvv AS vd_dv CHECK (VALUE <> 'zz')",
    "CREATE TABLE vd_d (k int PRIMARY KEY, c vd_dv, d vd_dvv, e int)",
    "INSERT INTO vd_d (k, e) VALUES (1, 1)",
    "INSERT INTO vd_d VALUES (2, DEFAULT, DEFAULT, 2)",
    "INSERT INTO vd_d (k, c, d) VALUES (3, NULL, 'x')",
    "INSERT INTO vd_d (k, c, d) VALUES (3, 'x', 'zz')",
    "INSERT INTO vd_d (k, c, d) SELECT 4, 'q', 'r'",
    "SELECT * FROM vd_d ORDER BY k",
    "SELECT 'zz'::vd_dvv",
    "SELECT NULL::vd_dvv",
    // A domain over an enum.
    "CREATE TYPE vd_mood AS ENUM ('sad', 'ok', 'happy')",
    "CREATE DOMAIN vd_dm AS vd_mood NOT NULL DEFAULT 'ok'",
    "CREATE TABLE vd_m (k int PRIMARY KEY, m vd_dm)",
    "INSERT INTO vd_m VALUES (1, 'happy'), (2, 'sad')",
    "INSERT INTO vd_m (k) VALUES (3)",
    "INSERT INTO vd_m VALUES (4, NULL)",
    "INSERT INTO vd_m VALUES (4, 'nope')",
    "SELECT k, m, pg_typeof(m) FROM vd_m ORDER BY m",
    "SELECT 'ok'::vd_dm, pg_typeof('ok'::vd_dm)",
    // A domain over it inherits its DEFAULT, of the enum.
    "CREATE DOMAIN vd_dm2 AS vd_dm",
    "SELECT typname, typdefault FROM pg_type WHERE typname = 'vd_dm2'",
    "DROP DOMAIN vd_dm2",
    // The catalogs' rows of the domains, their constraints and the columns of them.
    "SELECT typname, typtype, typbasetype::regtype, typtypmod, typnotnull, typdefault, typndims, \
     typcollation, typlen, typbyval, typalign, typstorage, typcategory, typrelid, typelem, \
     typarray <> 0, typinput, typoutput, typreceive, typsend, typmodin, typanalyze, typsubscript \
     FROM pg_type WHERE typtype = 'd' AND typname LIKE 'vd\\_%' ORDER BY typname",
    "SELECT a.typname, a.typcategory, a.typcollation FROM pg_type a JOIN pg_type d \
     ON d.oid = a.typelem WHERE d.typtype = 'd' AND d.typname LIKE 'vd\\_%' ORDER BY 1",
    "SELECT conname, contype, contypid::regtype, conrelid, convalidated, condeferrable, \
     connoinherit, pg_get_constraintdef(oid), pg_get_constraintdef(oid, true) FROM pg_constraint \
     WHERE contypid IN (SELECT oid FROM pg_type WHERE typname LIKE 'vd\\_%') ORDER BY 1, 3",
    "SELECT domain_name, data_type, character_maximum_length, numeric_precision, numeric_scale, \
     collation_name, domain_default, udt_schema, udt_name, dtd_identifier \
     FROM information_schema.domains WHERE domain_name LIKE 'vd\\_%' ORDER BY 1",
    "SELECT constraint_name, domain_name, is_deferrable, initially_deferred \
     FROM information_schema.domain_constraints WHERE domain_name LIKE 'vd\\_%' ORDER BY 2, 1",
    "SELECT constraint_name, check_clause FROM information_schema.check_constraints \
     WHERE constraint_name LIKE 'vd\\_%' OR constraint_name = 'small' ORDER BY 1",
    "SELECT domain_name, table_name, column_name FROM information_schema.column_domain_usage \
     WHERE table_name LIKE 'vd\\_%' ORDER BY 2, 3",
    "SELECT table_name, column_name, data_type, character_maximum_length, domain_name, udt_name, \
     column_default FROM information_schema.columns WHERE table_name IN ('vd_r', 'vd_d', 'vd_m') \
     ORDER BY 1, ordinal_position",
    "SELECT attname, atttypid::regtype, atttypmod, attcollation, attnotnull FROM pg_attribute \
     WHERE attrelid = 'vd_r'::regclass AND attnum > 0 ORDER BY attnum",
    "SELECT format_type('vd_vc'::regtype, NULL), 'vd_pos2'::regtype, \
     to_regtype('vd_dm')::oid = 'vd_dm'::regtype::oid",
    // GRANT and REVOKE … ON DOMAIN: of a domain only.
    "GRANT USAGE ON DOMAIN vd_pos TO PUBLIC",
    "GRANT USAGE ON DOMAIN vd_mood TO PUBLIC",
    "GRANT USAGE ON DOMAIN int4 TO PUBLIC",
    "REVOKE USAGE ON DOMAIN vd_pos FROM PUBLIC",
    "SELECT typname, typacl IS NULL FROM pg_type WHERE typname = 'vd_pos'",
    "GRANT USAGE ON TYPE vd_pos TO PUBLIC",
    // ALTER DOMAIN: the rows of a rowstore table checked on the leaves.
    "CREATE DOMAIN vd_ap AS int",
    "CREATE DOMAIN vd_ap2 AS vd_ap",
    "CREATE TABLE vd_ar (k int PRIMARY KEY, a vd_ap, b vd_ap2)",
    "INSERT INTO vd_ar VALUES (1, 1, 1), (2, -1, 5), (3, NULL, NULL)",
    "ALTER DOMAIN vd_ap ADD CHECK (VALUE > 0)",
    "ALTER DOMAIN vd_ap ADD CONSTRAINT pos CHECK (VALUE > -10) NOT VALID",
    "INSERT INTO vd_ar VALUES (4, 1, -20)",
    "ALTER DOMAIN vd_ap VALIDATE CONSTRAINT pos",
    "ALTER DOMAIN vd_ap VALIDATE CONSTRAINT nope",
    "ALTER DOMAIN vd_ap ADD CHECK (VALUE < 100)",
    "ALTER DOMAIN vd_ap ADD CHECK (VALUE < 1000)",
    "ALTER DOMAIN vd_ap ADD CONSTRAINT pos CHECK (VALUE > 1)",
    "ALTER DOMAIN vd_ap2 ADD NOT NULL",
    "ALTER DOMAIN vd_ap2 ADD CONSTRAINT x NULL",
    "ALTER DOMAIN vd_ap SET NOT NULL",
    "DELETE FROM vd_ar WHERE k = 3",
    "ALTER DOMAIN vd_ap SET NOT NULL",
    "ALTER DOMAIN vd_ap SET NOT NULL",
    "SELECT constraint_name FROM information_schema.domain_constraints \
     WHERE domain_name = 'vd_ap' ORDER BY 1",
    "ALTER DOMAIN vd_ap VALIDATE CONSTRAINT vd_ap_not_null",
    "INSERT INTO vd_ar VALUES (5, NULL, 1)",
    "SELECT NULL::vd_ap2",
    "ALTER DOMAIN vd_ap DROP NOT NULL",
    "SELECT NULL::vd_ap",
    "ALTER DOMAIN vd_ap DROP CONSTRAINT vd_ap_check",
    "ALTER DOMAIN vd_ap DROP CONSTRAINT nope",
    "ALTER DOMAIN vd_ap DROP CONSTRAINT IF EXISTS nope",
    "SELECT 500::vd_ap, 2000::vd_ap",
    "ALTER DOMAIN vd_ap SET DEFAULT 7",
    "INSERT INTO vd_ar (k) VALUES (6)",
    "ALTER DOMAIN vd_ap SET DEFAULT 'x'",
    "ALTER DOMAIN vd_ap SET DEFAULT -5",
    "INSERT INTO vd_ar (k) VALUES (7)",
    "ALTER DOMAIN vd_ap DROP DEFAULT",
    "INSERT INTO vd_ar (k) VALUES (8)",
    "INSERT INTO vd_ar (k) SELECT 11",
    "SELECT * FROM vd_ar ORDER BY k",
    "ALTER DOMAIN vd_ap RENAME CONSTRAINT pos TO positive",
    "ALTER DOMAIN vd_ap RENAME CONSTRAINT nope TO x",
    "SELECT -20::vd_ap",
    "ALTER DOMAIN vd_ap RENAME TO vd_ren",
    "SELECT -20::vd_ren, pg_typeof(1::vd_ren)",
    "SELECT pg_typeof(a) FROM vd_ar LIMIT 1",
    "INSERT INTO vd_ar VALUES (9, -20, 1)",
    "ALTER DOMAIN vd_ren RENAME TO vd_ap2",
    "ALTER DOMAIN vd_nope RENAME TO x",
    "ALTER DOMAIN int4 RENAME TO x",
    "ALTER DOMAIN vd_ren OWNER TO vd_nobody",
    "ALTER DOMAIN vd_ren SET SCHEMA public",
    "ALTER DOMAIN vd_ren ADD CONSTRAINT c CHECK (VALUE > (SELECT 1))",
    "ALTER DOMAIN vd_ren ADD CONSTRAINT c CHECK (x > 1)",
    "ALTER DOMAIN vd_ren ADD CONSTRAINT c CHECK (VALUE > 0) NO INHERIT",
    "ALTER DOMAIN vd_mood ADD CHECK (VALUE IS NOT NULL)",
    "ALTER DOMAIN vd_mood RENAME TO x",
    "ALTER DOMAIN int4 ADD CHECK (VALUE > 0)",
    "BEGIN",
    "ALTER DOMAIN vd_ren DROP CONSTRAINT positive",
    "SELECT -20::vd_ren",
    "ROLLBACK",
    "SELECT -20::vd_ren",
    "BEGIN",
    "ALTER DOMAIN vd_ren SET DEFAULT 5",
    "INSERT INTO vd_ar (k) VALUES (10)",
    "COMMIT",
    "SELECT a FROM vd_ar WHERE k = 10",
    // A columnstore table's rows in segments, which the aggregator checks.
    "CREATE DOMAIN vd_cs AS int",
    "CREATE TABLE vd_cc (k int, a vd_cs, PRIMARY KEY (k)){columnstore}",
    "INSERT INTO vd_cc SELECT g, g FROM generate_series(1, 20) g",
    "INSERT INTO vd_cc VALUES (21, NULL)",
    "-- flushed vd_cc",
    "ALTER DOMAIN vd_cs ADD CONSTRAINT lt CHECK (VALUE < 10)",
    "ALTER DOMAIN vd_cs SET NOT NULL",
    "ALTER DOMAIN vd_cs ADD CONSTRAINT lt CHECK (VALUE < 10) NOT VALID",
    "INSERT INTO vd_cc VALUES (30, 30)",
    "ALTER DOMAIN vd_cs VALIDATE CONSTRAINT lt",
    "DELETE FROM vd_cc WHERE a >= 10 OR a IS NULL",
    "-- flushed vd_cc",
    "ALTER DOMAIN vd_cs VALIDATE CONSTRAINT lt",
    "ALTER DOMAIN vd_cs SET NOT NULL",
    "INSERT INTO vd_cc VALUES (31, NULL)",
    "ALTER DOMAIN vd_cs SET DEFAULT 4",
    "INSERT INTO vd_cc (k) VALUES (32)",
    "ALTER DOMAIN vd_cs DROP CONSTRAINT lt",
    "INSERT INTO vd_cc VALUES (33, 100)",
    "SELECT count(*), sum(a), max(a) FROM vd_cc",
    "SELECT a FROM vd_cc WHERE k = 32",
    // A segment's row of a domain over the one altered.
    "CREATE DOMAIN vd_cf AS int",
    "CREATE DOMAIN vd_cf2 AS vd_cf",
    "CREATE TABLE vd_cg (k int, a vd_cf, b vd_cf2, PRIMARY KEY (k)){columnstore}",
    "INSERT INTO vd_cg VALUES (1, 1, 50)",
    "-- flushed vd_cg",
    "ALTER DOMAIN vd_cf ADD CHECK (VALUE < 10)",
    "DROP TABLE vd_ar, vd_cc, vd_cg",
    "DROP DOMAIN vd_cf2, vd_cf",
    "DROP DOMAIN vd_cs, vd_ap2, vd_ren",
    // What depends on a domain.
    "DROP DOMAIN vd_pos",
    "DROP DOMAIN vd_vc",
    "DROP DOMAIN vd_num, vd_arr",
    "DROP TYPE vd_mood",
    "DROP DOMAIN vd_dm",
    "DROP TABLE vd_r, vd_k, vd_c, vd_d, vd_m",
    "DROP DOMAIN vd_pos",
    "DROP DOMAIN vd_pos2, vd_pos",
    "DROP TYPE vd_vc",
    "DROP DOMAIN vd_num, vd_arr, vd_tc, vd_dvv, vd_dv, vd_dm",
    "DROP TYPE vd_mood",
    "DROP DOMAIN IF EXISTS vd_nope",
    "DROP DOMAIN int4",
    "DROP DOMAIN vd_nope",
    // CASCADE: the columns of the type's array, then the domains over it and their columns, then
    // its own columns.
    "CREATE TYPE vd_ce AS ENUM ('a', 'b')",
    "CREATE DOMAIN vd_cd AS vd_ce",
    "CREATE DOMAIN vd_cd2 AS vd_cd",
    "CREATE TABLE vd_t1 (k int PRIMARY KEY, x vd_ce, y vd_cd, z vd_ce[], w vd_cd2)",
    "CREATE TABLE vd_t2 (k int PRIMARY KEY, y vd_cd, x vd_ce)",
    "INSERT INTO vd_t1 VALUES (1, 'a', 'b', '{a}', 'a')",
    "INSERT INTO vd_t2 VALUES (1, 'a', 'b')",
    "DROP TYPE vd_ce",
    "DROP TYPE vd_ce CASCADE",
    "SELECT * FROM vd_t1",
    "SELECT * FROM vd_t2",
    "SELECT 'a'::vd_cd",
    "CREATE DOMAIN vd_ci AS int",
    "CREATE DOMAIN vd_ci2 AS vd_ci",
    "CREATE TABLE vd_t3 (k int PRIMARY KEY, a vd_ci, b vd_ci2)",
    "DROP DOMAIN vd_ci",
    "DROP DOMAIN vd_ci CASCADE",
    "SELECT * FROM vd_t3",
    "DROP TABLE vd_t1, vd_t2, vd_t3",
    // DefineDomain's refusals, which the leaves make.
    "CREATE DOMAIN vd_e1 AS int CHECK (VALUE > (SELECT 1))",
    "CREATE DOMAIN vd_e1 AS int CHECK (sum(VALUE) > 1)",
    "CREATE DOMAIN vd_e1 AS int CHECK (x > 1)",
    "CREATE DOMAIN vd_e1 AS int CHECK (VALUE > 1) NO INHERIT",
    "CREATE DOMAIN vd_e1 AS int CHECK (VALUE + 1)",
    "CREATE DOMAIN vd_e1 AS int DEFAULT 'x'",
    "CREATE DOMAIN vd_e1 AS int NOT NULL NULL",
    "CREATE DOMAIN vd_e1 AS vd_nosuch",
    "CREATE DOMAIN vd_e1 AS int COLLATE \"C\"",
    "CREATE DOMAIN vd_e1 AS int CONSTRAINT c CHECK (VALUE > 0) CONSTRAINT c CHECK (VALUE > 1)",
    "CREATE DOMAIN vd_e1 AS int CHECK (VALUE > 0) CHECK (VALUE > 1)",
    "SELECT 1::vd_e1",
    "CREATE DOMAIN \"vd_E2\" AS int CHECK (VALUE > 0)",
    "SELECT 0::\"vd_E2\"",
    "ALTER DOMAIN \"vd_E2\" ADD CONSTRAINT \"vd_E2_check\" CHECK (VALUE > 1)",
    "CREATE DOMAIN vd_e1 AS int",
    "CREATE TABLE vd_e1 (a int)",
    "DROP DOMAIN vd_e1, \"vd_E2\"",
];

/// The script's answers on the server at `dsn`; `strata` waits for vd_c's flush.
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
        if let Some(table) = sql.strip_prefix(FLUSHED) {
            if let Some(leaves) = &leaves {
                wait_flushed(leaves, table).await?;
            }
            continue;
        }
        let storage = match strata {
            true => " WITH (shard_key = 'k', storage = 'columnstore')",
            false => "",
        };
        let sql = sql.replace(COLUMNSTORE, storage);
        let answered = answer(&client, &notices, &sql).await;
        out.push(format!("{}\n  {answered}", sql.replace(storage, "")));
    }
    for sql in CLEANUP {
        let _ = client.simple_query(sql).await;
    }
    Ok(out)
}

/// Waits until a columnstore table has no hot rows left (STRATA_FLUSH_ROWS=1).
async fn wait_flushed(leaves: &[Client], table: &str) -> Result<()> {
    wait_until(
        Duration::from_secs(20),
        "every row flushed",
        || async move {
            for p in 0..PARTITIONS {
                let sql = format!("SELECT count(*) FROM p{p}.{table}");
                if scalar(leaf_of(leaves, p), &sql).await? != "0" {
                    return Ok(false);
                }
            }
            Ok(true)
        },
    )
    .await
}

/// `result` as a line: its text, or its error's SQLSTATE and message.
fn line(result: Result<String>) -> String {
    match result {
        Ok(text) => format!("ok {text}"),
        Err(e) => match e
            .downcast_ref::<tokio_postgres::Error>()
            .and_then(|e| e.as_db_error())
        {
            Some(db) => format!("{} {}", db.code().code(), db.message()),
            None => format!("? {e}"),
        },
    }
}

/// COPY into a table of domains, and the extended protocol: the columns' types, bound parameters
/// checked, on the server at `dsn`. A refused COPY FROM is on a connection of its own.
async fn wire(dsn: &str) -> Result<Vec<String>> {
    let client = connect(dsn).await?;
    for sql in CLEANUP {
        let _ = client.simple_query(sql).await;
    }
    client
        .batch_execute(
            "CREATE DOMAIN vd_pos AS int CHECK (VALUE > 0); \
             CREATE DOMAIN vd_vc AS varchar(3) NOT NULL; \
             CREATE TABLE vd_w (k int PRIMARY KEY, a vd_pos, c vd_vc)",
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
        line(result)
    };
    let mut out = vec![
        copy_in("COPY vd_w FROM STDIN", b"1\t5\tab\n2\t7\tcd\n").await,
        copy_in("COPY vd_w FROM STDIN", b"3\t0\tab\n").await,
        copy_in("COPY vd_w FROM STDIN", b"4\t1\t\\N\n").await,
        copy_in("COPY vd_w FROM STDIN (FORMAT csv)", b"5,1,abcd\n").await,
    ];
    out.push(line(
        rows(&client, "SELECT * FROM vd_w ORDER BY k")
            .await
            .map(|r| format!("{r:?}")),
    ));
    let statement = client.prepare("SELECT k, a, c FROM vd_w").await?;
    out.push(format!(
        "columns {:?}",
        (statement.columns().iter())
            .map(|c| c.type_().oid())
            .collect::<Vec<_>>()
    ));
    for value in ["0", "6"] {
        let inserted = client
            .execute("INSERT INTO vd_w VALUES (6, $1::text::int, 'x')", &[&value])
            .await;
        out.push(line(inserted.map(|n| n.to_string()).map_err(Into::into)));
    }
    let cast = client.query("SELECT $1::text::vd_pos", &[&"0"]).await;
    out.push(line(
        cast.map(|r| format!("{}", r.len())).map_err(Into::into),
    ));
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
        "domains as Postgres has them: CREATE DOMAIN over integers, varchar(n), numeric, arrays, \
         text COLLATE \"C\", an enum and another domain; casts checked against NOT NULL and \
         CHECK; pg_typeof; columns in rowstore and columnstore tables written by INSERT, UPDATE, \
         ON CONFLICT and CREATE TABLE AS; DEFAULT; ALTER DOMAIN's constraints, NOT NULL, DEFAULT \
         and names, the rows of rowstore tables and of columnstore segments validated; DROP \
         DOMAIN and DROP TYPE; DefineDomain's refusals; pg_type, pg_constraint, pg_attribute and \
         information_schema's domains, domain_constraints, check_constraints, column_domain_usage \
         and columns of domains; GRANT … ON DOMAIN",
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
        "domains over the wire as Postgres has them: COPY FROM checked by the domains, the base \
         types' oids in RowDescription, bound parameters checked",
        wired,
    );
}
