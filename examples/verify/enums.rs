//! Columns of a user's enum (6h-6c layer 2), part of T4: the script runs on strata and on meta's
//! Postgres and must answer alike, statement by statement: values stored in a rowstore table and
//! in a columnstore table's segments, read back as their labels; compared, sorted, grouped and
//! joined in the labels' order, which ALTER TYPE ADD VALUE … BEFORE and RENAME VALUE change for
//! the rows already stored; enum_in's 22P02, the casts Postgres has and refuses (42846), the
//! operators and functions it has none of (42883), assignments (42804); the functions that write
//! a value's label; UPDATE, DELETE and RETURNING; enum_first, enum_last and enum_range, and 55P04
//! of a label the transaction added. Then strata's own: the leaves and segments hold
//! each value's order key, and what strata refuses that Postgres does.

use std::time::Duration;

use anyhow::{Result, bail, ensure};
use tokio_postgres::Client;

use tokio_postgres::types::{FromSql, IsNull, ToSql, Type, to_sql_checked};

use crate::common::*;
use crate::roles::{answer, connect_noticed};

const CLEANUP: &[&str] = &[
    "DROP OWNED BY ve_user",
    "DROP ROLE IF EXISTS ve_user",
    "DROP TABLE IF EXISTS ve_r, ve_c, ve_j, ve_k, ve_bad, ve_u, ve_w, ve_w2, ve_a, ve_pairs, ve_t, ve_tc",
    "DROP DOMAIN IF EXISTS ve_txt",
    "DROP TYPE IF EXISTS ve_pair, ve_mood, ve_other, ve_feel, ve_empty, ve_fresh",
];

/// Where strata's columnstore table is declared so; Postgres's is a heap.
const COLUMNSTORE: &str = "{columnstore}";

/// Strata waits here until ve_c's rows are in segments; Postgres goes on.
const FLUSHED: &str = "-- ve_c flushed";

const SCRIPT: &[&str] = &[
    "CREATE TYPE ve_mood AS ENUM ('sad', 'ok', 'happy')",
    "CREATE TYPE ve_other AS ENUM ('x', 'y')",
    "CREATE TABLE ve_r (id int PRIMARY KEY, m ve_mood NOT NULL, o ve_other)",
    // m in the key: a segment row's UPDATE forgets its key (table.rs forget_keys).
    "CREATE TABLE ve_c (id int, m ve_mood, PRIMARY KEY (id, m)){columnstore}",
    "CREATE TABLE ve_j (id int, m ve_mood)",
    "INSERT INTO ve_r VALUES (1, 'happy', 'x') RETURNING *",
    "INSERT INTO ve_r VALUES (2, 'sad', NULL), (3, 'ok', 'y'), (4, 'happy', NULL)",
    "INSERT INTO ve_r (id, m) SELECT 5, 'ok'",
    "INSERT INTO ve_j VALUES (1, 'happy'), (2, 'ok'), (3, NULL)",
    "INSERT INTO ve_c SELECT g, (ARRAY['sad', 'ok', 'happy'])[g % 3 + 1]::ve_mood \
     FROM generate_series(1, 30) g",
    FLUSHED,
    // Read back as labels, in the labels' order.
    "SELECT * FROM ve_r ORDER BY m, id",
    "SELECT m, o FROM ve_r ORDER BY m DESC, id",
    "SELECT m, count(*) FROM ve_r GROUP BY m ORDER BY m",
    "SELECT m, count(*) FROM ve_c GROUP BY m ORDER BY m",
    "SELECT DISTINCT m FROM ve_j ORDER BY m NULLS FIRST",
    "SELECT min(m), max(m), count(DISTINCT m) FROM ve_r",
    "SELECT min(m), max(m) FROM ve_c",
    "SELECT m, count(*) FROM ve_r GROUP BY m HAVING count(*) > 1 ORDER BY m",
    "SELECT r.id, j.id, r.m FROM ve_r r JOIN ve_j j ON r.m = j.m ORDER BY 1, 2",
    "SELECT r.id, c.id FROM ve_r r JOIN ve_c c USING (m) WHERE c.id < 7 ORDER BY 1, 2",
    "SELECT m, row_number() OVER (ORDER BY m, id) FROM ve_r ORDER BY id",
    "SELECT max(m) OVER (), id FROM ve_r ORDER BY id",
    "SELECT DISTINCT ON (m) m, id FROM ve_r ORDER BY m, id DESC",
    "SELECT count(*) FILTER (WHERE m > 'sad') FROM ve_r",
    "SELECT id FROM ve_r WHERE m = (SELECT max(m) FROM ve_c) ORDER BY id",
    // Comparisons: an unknown is read by enum_in.
    "SELECT id FROM ve_r WHERE m = 'happy' ORDER BY id",
    "SELECT id FROM ve_c WHERE m > 'ok' ORDER BY id LIMIT 4",
    // On the leaves and over segments, by keys (6h-6c-4).
    "SELECT id FROM ve_c WHERE m <= 'ok' AND (m IS NOT DISTINCT FROM 'sad') ORDER BY id",
    "SELECT id FROM ve_r WHERE 'ok' >= m AND id < 9 ORDER BY id",
    "SELECT m, count(*), sum(id) FROM ve_c WHERE m >= 'ok' GROUP BY m ORDER BY m DESC",
    "SELECT id, m FROM ve_c ORDER BY m DESC, id LIMIT 4",
    "SELECT id, m FROM ve_r WHERE m <> 'happy' ORDER BY m, id DESC LIMIT 3",
    "SELECT id FROM ve_r WHERE m <> 'sad' ORDER BY id",
    "SELECT id FROM ve_r WHERE m IN ('ok', 'sad') ORDER BY id",
    "SELECT id, m BETWEEN 'sad' AND 'ok', m NOT BETWEEN 'ok' AND 'happy' FROM ve_r ORDER BY id",
    "SELECT id, m IS DISTINCT FROM 'ok', o IS NULL FROM ve_r ORDER BY id",
    "SELECT 'happy'::ve_mood > 'sad'::ve_mood, 'ok'::ve_mood = 'ok', NULL::ve_mood",
    "SELECT id FROM ve_r WHERE m = 'nope'",
    "SELECT m IN ('sad', 'nope') FROM ve_r",
    // enum_in and the casts.
    "SELECT 'nope'::ve_mood",
    "SELECT ''::ve_mood",
    "SELECT 'happy '::ve_mood",
    "SELECT 'HAPPY'::ve_mood",
    "SELECT CAST('ok' AS ve_mood), 'ok'::text::ve_mood, 'ok'::varchar::ve_mood",
    "SELECT 'nope'::text::ve_mood",
    "SELECT m::text, m::varchar, m::name, m::varchar(2), m::char(2), m::text::ve_mood \
     FROM ve_r ORDER BY id",
    "SELECT CAST(m AS text) || '!', m || 'x', 'x' || m FROM ve_r ORDER BY id",
    "SELECT id FROM ve_r WHERE m::text = 'sad'",
    "SELECT m::text::ve_other FROM ve_r WHERE id = 1",
    "SELECT 1::ve_mood",
    "SELECT 'x'::ve_other::ve_mood",
    "SELECT m::int FROM ve_r",
    // What Postgres has no operator or function of.
    "SELECT m = 'x'::ve_other FROM ve_r",
    "SELECT m = 'sad'::text FROM ve_r",
    "SELECT m = 1 FROM ve_r",
    "SELECT m = ARRAY['ok'] FROM ve_r",
    "SELECT m IN ('{ok}'::text[]) FROM ve_r",
    "SELECT m LIKE 'h%' FROM ve_r",
    "SELECT m + 1 FROM ve_r",
    "SELECT length(m) FROM ve_r",
    "SELECT sum(m) FROM ve_r",
    "SELECT avg(m) FROM ve_r",
    // A value's text is its label.
    "SELECT concat(m, 1), concat_ws(',', m, o), format('%s', m), to_json(m), to_jsonb(m), \
     json_build_object('m', m), jsonb_build_array(m, o) FROM ve_r ORDER BY id",
    "SELECT pg_typeof(m), pg_typeof(m::text), format_type(pg_typeof(m)::regtype, NULL) \
     FROM ve_r WHERE id = 2",
    // Common types.
    "SELECT coalesce(o, 'x'), coalesce(NULL, m), CASE WHEN id = 2 THEN 'happy' ELSE m END \
     FROM ve_r ORDER BY id",
    "SELECT greatest(m, 'ok'), least('ok', m) FROM ve_r ORDER BY id",
    "SELECT coalesce(m, o) FROM ve_r",
    "SELECT coalesce(m, 'x'::text) FROM ve_r",
    "SELECT m FROM ve_r UNION SELECT 'happy' ORDER BY 1",
    "SELECT m FROM ve_r UNION ALL SELECT m FROM ve_j ORDER BY 1",
    "SELECT x FROM (VALUES ('ok'::ve_mood), ('sad')) v(x) ORDER BY x",
    "WITH w AS (SELECT m FROM ve_r) SELECT m FROM w ORDER BY m",
    "CREATE TABLE ve_k AS SELECT id, m FROM ve_r WHERE id < 3",
    "SELECT *, pg_typeof(m) FROM ve_k ORDER BY id",
    // Assignments.
    "INSERT INTO ve_r VALUES (6, 'nope')",
    "INSERT INTO ve_r VALUES (6, 'sad'::text)",
    "INSERT INTO ve_r (id, m) SELECT 6, 'ok'::text",
    "INSERT INTO ve_r (id, m) SELECT 6, o FROM ve_r WHERE id = 1",
    "INSERT INTO ve_r (id, m, o) SELECT 6, m, o FROM ve_r WHERE id = 3",
    // Neither way between an enum and a type of no category, a composite.
    "CREATE TYPE ve_pair AS (a int, b text)",
    "CREATE TABLE ve_pairs (id int PRIMARY KEY, p ve_pair)",
    "INSERT INTO ve_pairs VALUES (1, ROW(1, 'ok'))",
    "INSERT INTO ve_r (id, m) SELECT 6, p FROM ve_pairs",
    "INSERT INTO ve_pairs SELECT id, m FROM ve_r",
    "DROP TABLE ve_pairs",
    "DROP TYPE ve_pair",
    // To a string column, an enum's label (enum_out), not the key strata holds beside it: SET,
    // INSERT … SELECT and VALUES, rowstore and columnstore, enum[] to text[] and varchar[].
    "CREATE DOMAIN ve_txt AS text",
    "CREATE TABLE ve_t (id int PRIMARY KEY, m ve_mood DEFAULT 'happy', a ve_mood[], t text, \
     v varchar(10), d ve_txt, b bpchar(6), n name, ta text[], va varchar[])",
    "CREATE TABLE ve_tc (id int PRIMARY KEY, m ve_mood DEFAULT 'happy', a ve_mood[], t text, \
     v varchar(10), d ve_txt, b bpchar(6), n name, ta text[], va varchar[]){columnstore}",
    "INSERT INTO ve_t (id, m, a) VALUES (1, 'ok', '{sad,happy}'), (2, 'happy', '{ok}'), \
     (3, NULL, NULL)",
    "INSERT INTO ve_tc SELECT * FROM ve_t",
    "UPDATE ve_t SET t = m, v = m, d = m, b = m, n = m, ta = a, va = a WHERE id = 1 \
     RETURNING id, t, v, d, b, n, ta, va",
    "UPDATE ve_tc SET t = m, v = m, d = m, b = m, n = m, ta = a, va = a WHERE id = 1 \
     RETURNING id, t, v, d, b, n, ta, va",
    "UPDATE ve_t SET t = m, v = m, d = m, b = m, n = m, ta = a, va = a WHERE id > 1",
    "UPDATE ve_tc SET t = m, v = m, d = m, b = m, n = m, ta = a, va = a WHERE id > 1",
    "INSERT INTO ve_t (id, t, v, d, b, n, ta, va) SELECT id + 10, m, m, m, m, m, a, a FROM ve_t",
    "INSERT INTO ve_tc (id, t, v, d, b, n, ta, va) SELECT id + 10, m, m, m, m, m, a, a \
     FROM ve_tc",
    "INSERT INTO ve_t (id, t, ta) VALUES (20, 'ok'::ve_mood, ARRAY['ok'::ve_mood]), \
     (21, (SELECT m FROM ve_t WHERE id = 1), NULL)",
    "INSERT INTO ve_tc (id, t, ta) VALUES (20, 'ok'::ve_mood, ARRAY['ok'::ve_mood])",
    "SELECT id, t, v, d, b, n, ta, va, t = 'ok', length(t), length(v) FROM ve_t ORDER BY id",
    "SELECT id, t, v, d, b, n, ta, va, t = 'ok', length(t), length(v) FROM ve_tc ORDER BY id",
    // A string column cast to the enum in SET, by enum_in on the aggregator.
    "UPDATE ve_t SET m = t::ve_mood, a = ta::ve_mood[] WHERE id = 12",
    "UPDATE ve_t SET m = CAST(v AS ve_mood) WHERE id = 11",
    "UPDATE ve_tc SET m = t::ve_mood WHERE id = 11",
    "UPDATE ve_t SET m = 'nope'::text::ve_mood WHERE id = 11",
    "INSERT INTO ve_t (id, m) SELECT 30, t::ve_mood FROM ve_t WHERE id = 11",
    // SET … = DEFAULT, the column's.
    "UPDATE ve_t SET m = DEFAULT, t = DEFAULT WHERE id = 1",
    "UPDATE ve_tc SET m = DEFAULT, t = DEFAULT WHERE id = 1",
    "UPDATE ve_t SET (m, v) = (DEFAULT, 'z') WHERE id = 2",
    "SELECT id, m, a, t, v FROM ve_t ORDER BY id",
    "SELECT id, m, a, t, v FROM ve_tc ORDER BY id",
    "DROP TABLE ve_t, ve_tc",
    "DROP DOMAIN ve_txt",
    "INSERT INTO ve_r VALUES (1, 'sad') ON CONFLICT (id) DO UPDATE SET m = EXCLUDED.m \
     RETURNING id, m",
    "PREPARE ve_p(ve_mood) AS SELECT id FROM ve_r WHERE m = $1 ORDER BY id",
    "EXECUTE ve_p('sad')",
    "EXECUTE ve_p('nope')",
    "DEALLOCATE ve_p",
    "PREPARE ve_q AS SELECT id FROM ve_r WHERE m = $1 ORDER BY id",
    "EXECUTE ve_q('ok')",
    "DEALLOCATE ve_q",
    // UPDATE and DELETE: on the leaves where the filter is the key, by the aggregator where it
    // reads the enum; in segments too.
    "UPDATE ve_r SET m = 'ok' WHERE id = 1 RETURNING id, m",
    "UPDATE ve_r SET m = 'sad' WHERE m = 'ok' AND id < 4",
    "UPDATE ve_r SET m = 'nope' WHERE id = 1",
    "UPDATE ve_r SET m = o WHERE id = 1",
    "UPDATE ve_r SET m = '{ok}'::text[] WHERE id = 1",
    "UPDATE ve_r SET o = 'y'::text WHERE id = 1",
    "DELETE FROM ve_r WHERE m = 'happy' RETURNING id, m",
    "SELECT * FROM ve_r ORDER BY id",
    "UPDATE ve_c SET m = 'sad' WHERE id = 2 RETURNING *",
    "UPDATE ve_c SET m = 'ok' WHERE m = 'happy' AND id < 10",
    "DELETE FROM ve_c WHERE m = 'sad' AND id < 8",
    "SELECT m, count(*) FROM ve_c GROUP BY m ORDER BY m",
    "SELECT id, m FROM ve_c WHERE id < 12 ORDER BY id",
    // A new label sorts in its place, and a renamed one reads as its new name, in the rows
    // stored before.
    "ALTER TYPE ve_mood ADD VALUE 'meh' BEFORE 'ok'",
    "ALTER TYPE ve_mood RENAME VALUE 'happy' TO 'glad'",
    "INSERT INTO ve_c VALUES (40, 'meh')",
    "INSERT INTO ve_r VALUES (7, 'meh')",
    "SELECT m, count(*) FROM ve_c GROUP BY m ORDER BY m",
    "SELECT id, m FROM ve_c WHERE m < 'ok' ORDER BY m, id LIMIT 4",
    "SELECT * FROM ve_r ORDER BY m, id",
    "SELECT id FROM ve_c WHERE m = 'happy'",
    // enum_first, enum_last and enum_range, of a type's labels in their order.
    "SELECT enum_first(NULL::ve_mood), enum_last(NULL::ve_mood), enum_range(NULL::ve_mood)",
    "SELECT id, enum_first(m), enum_last(m), enum_range(m), enum_range(m, 'happy'), \
     enum_range(NULL, m), enum_range(m, NULL) FROM ve_r ORDER BY id",
    "SELECT id, enum_range(m, m) FROM ve_c ORDER BY id",
    "SELECT enum_range('happy'::ve_mood, 'sad'), enum_range(NULL::ve_mood, NULL), \
     enum_range('ok', NULL::ve_mood)",
    "SELECT enum_range('happy'::ve_mood, 'meh')",
    "SELECT pg_typeof(enum_first(NULL::ve_mood)), pg_typeof(enum_range(NULL::ve_mood)), \
     array_length(enum_range(NULL::ve_mood), 1)",
    "SELECT x FROM (SELECT enum_last(NULL::ve_mood) AS x) s WHERE x > 'sad'",
    "SELECT enum_first(x), enum_range(x, 'happy') FROM (SELECT NULL::ve_mood AS x) s",
    "SELECT enum_first(1)",
    "SELECT enum_first(NULL)",
    "SELECT enum_range(NULL, NULL)",
    "SELECT enum_range('x'::ve_other, NULL::ve_mood)",
    "SELECT enum_last('sad'::text)",
    "SELECT id FROM ve_r WHERE m = enum_last(NULL::ve_mood) ORDER BY id",
    "CREATE TYPE ve_empty AS ENUM ()",
    "SELECT enum_first(NULL::ve_empty)",
    "SELECT enum_last(NULL::ve_empty)",
    "SELECT enum_range(NULL::ve_empty), enum_range(NULL::ve_empty, NULL)",
    // A label added in the transaction may not be used in it (55P04), unless the type was made
    // in it too; only the values a range reads are checked.
    "CREATE TYPE ve_feel AS ENUM ('low', 'high')",
    "BEGIN",
    "ALTER TYPE ve_feel ADD VALUE 'mid' BEFORE 'high'",
    "SELECT 'mid'::ve_feel",
    "ROLLBACK",
    "BEGIN",
    "ALTER TYPE ve_feel ADD VALUE 'mid' BEFORE 'high'",
    "SELECT enum_first(NULL::ve_feel), enum_last(NULL::ve_feel), \
     enum_range(NULL, 'low'::ve_feel), enum_range('high'::ve_feel, NULL)",
    "SELECT enum_range(NULL::ve_feel)",
    "ROLLBACK",
    "BEGIN",
    "ALTER TYPE ve_feel ADD VALUE 'top'",
    "SELECT enum_last(NULL::ve_feel)",
    "ROLLBACK",
    "BEGIN",
    "ALTER TYPE ve_feel ADD VALUE 'bottom' BEFORE 'low'",
    "SELECT enum_first(NULL::ve_feel)",
    "ROLLBACK",
    "BEGIN",
    "ALTER TYPE ve_feel ADD VALUE 'mid' BEFORE 'high'",
    "SELECT 'low'::ve_feel < 'high', 'x'::ve_other",
    "SELECT 'mid'::text::ve_feel",
    "ROLLBACK",
    "BEGIN",
    "ALTER TYPE ve_feel ADD VALUE 'mid' BEFORE 'high'",
    "INSERT INTO ve_r VALUES (90, 'mid')",
    "ROLLBACK",
    "BEGIN",
    "CREATE TYPE ve_fresh AS ENUM ('a')",
    "ALTER TYPE ve_fresh ADD VALUE 'b'",
    "SELECT 'b'::ve_fresh, enum_range(NULL::ve_fresh), enum_last(NULL::ve_fresh)",
    "ROLLBACK",
    "BEGIN",
    "ALTER TYPE ve_feel ADD VALUE 'mid' BEFORE 'high'",
    "COMMIT",
    "SELECT 'mid'::ve_feel, enum_range(NULL::ve_feel)",
    "DROP TYPE ve_feel, ve_empty",
    // psql's \d of a table of enums (describeOneTableDetails' columns).
    "SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), a.attnotnull \
     FROM pg_catalog.pg_attribute a WHERE a.attrelid = 've_r'::regclass AND a.attnum > 0 \
     AND NOT a.attisdropped ORDER BY a.attnum",
    // A user's type in information_schema; USAGE of it to make a column of it (42501).
    "SELECT column_name, data_type, udt_schema, udt_name FROM information_schema.columns \
     WHERE table_name = 've_r' ORDER BY ordinal_position",
    "CREATE ROLE ve_user",
    "GRANT CREATE ON SCHEMA public TO ve_user",
    "REVOKE USAGE ON TYPE ve_mood FROM PUBLIC",
    "SET ROLE ve_user",
    "CREATE TABLE ve_u (m ve_mood)",
    "CREATE TABLE ve_u (id int)",
    "ALTER TABLE ve_u ADD COLUMN m ve_mood",
    "SELECT 'ok'::ve_mood",
    "RESET ROLE",
    "GRANT USAGE ON TYPE ve_mood TO ve_user",
    "SET ROLE ve_user",
    "ALTER TABLE ve_u ADD COLUMN m ve_mood",
    "RESET ROLE",
    "DROP TABLE ve_u",
    "REVOKE ALL ON TYPE ve_mood FROM ve_user",
    "GRANT USAGE ON TYPE ve_mood TO PUBLIC",
    "REVOKE CREATE ON SCHEMA public FROM ve_user",
    "DROP ROLE ve_user",
    // A type columns have stays: their tables oldest first, each from its last column.
    "DROP TYPE ve_mood",
    "DROP TYPE ve_other",
    "DROP TYPE IF EXISTS ve_other, ve_mood",
    "DROP TYPE ve_mood RESTRICT",
];

/// The script's answers on the server at `dsn`; `strata` waits for ve_c's flush.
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
                wait_flushed(leaves, "ve_c").await?;
            }
            continue;
        }
        let storage = match strata {
            true => " WITH (shard_key = 'id', storage = 'columnstore')",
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
pub(crate) async fn wait_flushed(leaves: &[Client], table: &str) -> Result<()> {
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

/// What strata stores of an enum's values, and refuses of what Postgres does.
async fn strata_only() -> Result<String> {
    let agg = connect(&aggregator()?).await?;
    let leaves = connect_leaves().await?;
    let meta = connect(&meta()?).await?;
    for sql in CLEANUP {
        let _ = agg.simple_query(sql).await;
    }
    exec(&agg, "CREATE TYPE ve_mood AS ENUM ('sad', 'ok', 'happy')").await?;
    exec(
        &agg,
        "CREATE TABLE ve_r (id int PRIMARY KEY, m ve_mood); \
         CREATE TABLE ve_c (id int PRIMARY KEY, m ve_mood) WITH (storage = 'columnstore'); \
         INSERT INTO ve_r SELECT g, (ARRAY['sad', 'ok', 'happy'])[g % 3 + 1]::ve_mood \
         FROM generate_series(1, 30) g; \
         INSERT INTO ve_c SELECT * FROM ve_r",
    )
    .await?;
    wait_flushed(&leaves, "ve_c").await?;
    let keys = column(
        &meta,
        "SELECT l.key FROM strata_enum_labels l JOIN strata_types t ON t.oid = l.type_oid \
         WHERE t.name = 've_mood' ORDER BY l.sortorder",
    )
    .await?;
    ensure!(keys.len() == 3, "ve_mood's keys: {keys:?}");
    // The heap holds each value's key, in a domain over text of the C collation, which orders
    // keys bytewise as the aggregator does.
    let mut held = Vec::new();
    for p in 0..PARTITIONS {
        let leaf = leaf_of(&leaves, p);
        held.extend(column(leaf, &format!("SELECT m::text FROM p{p}.ve_r")).await?);
        let ty = rows(
            leaf,
            &format!(
                "SELECT t.typname, t.typtype, t.typbasetype::regtype::text, \
                 coalesce(c.collname, '') FROM pg_attribute a \
                 JOIN pg_type t ON t.oid = a.atttypid \
                 LEFT JOIN pg_collation c ON c.oid = t.typcollation \
                 WHERE a.attrelid = 'p{p}.ve_r'::regclass AND a.attname = 'm'"
            ),
        )
        .await?;
        let oid = scalar(&agg, "SELECT 've_mood'::regtype::oid").await?;
        let want = vec![format!("enum {oid}"), "d".into(), "text".into(), "C".into()];
        ensure!(
            ty.first() == Some(&want),
            "partition {p}'s column m: {ty:?}"
        );
    }
    ensure!(
        held.len() == 30 && held.iter().all(|k| keys.contains(k)),
        "the heaps hold {held:?}, not ve_mood's keys {keys:?}"
    );
    // Segments hold keys too: their bounds are keys, which a filter on m prunes by as its keys.
    let segment_rows = scalar(&agg, "SELECT count(*) FROM ve_c WHERE m = 'happy'").await?;
    ensure!(
        segment_rows == "10",
        "ve_c's happy rows in segments: {segment_rows}"
    );
    // Parsed with its literals (the extended protocol), the partial aggregate reads the segments'
    // rows by the filter's keys; as text, the plan cache's placeholders keep it on the aggregator.
    for (sql, want) in [
        ("SELECT count(*) FROM ve_c WHERE m = 'ok'", 10),
        ("SELECT count(*) FROM ve_c WHERE m >= 'ok'", 20),
    ] {
        let got: i64 = agg.query_one(sql, &[]).await?.get(0);
        ensure!(got == want, "{sql}: {got} rows in segments, want {want}");
    }
    // Comparisons, GROUP BY and ORDER BY of m run on the leaves, with the values' keys.
    let (sad, happy) = (&keys[0], &keys[2]);
    for (sql, pushed) in [
        (
            "SELECT id FROM ve_r WHERE m > 'sad' AND m <> 'happy'",
            vec![format!("\"m\" > '{sad}'"), format!("\"m\" <> '{happy}'")],
        ),
        (
            "SELECT m, count(*) FROM ve_c WHERE m = 'sad' GROUP BY m",
            vec![
                format!("\"m\" = '{sad}'"),
                "GROUP BY \"m\", partial=true".to_owned(),
            ],
        ),
        (
            "SELECT id FROM ve_r ORDER BY m DESC LIMIT 2",
            vec!["ORDER BY (\"m\") DESC".to_owned()],
        ),
    ] {
        let plan = rows(&agg, &format!("EXPLAIN {sql}"))
            .await?
            .concat()
            .join("\n");
        ensure!(
            pushed.iter().all(|p| plan.contains(p.as_str())),
            "{sql}: the leaves are not sent {pushed:?}:\n{plan}"
        );
    }
    exec(
        &agg,
        "CREATE TABLE ve_a (id int PRIMARY KEY, a ve_mood[], t text[]); \
         INSERT INTO ve_a VALUES (1, '{ok}', '{sad}')",
    )
    .await?;
    let mut refusals = 0;
    for (sql, code) in [
        (
            "INSERT INTO ve_r VALUES (1, 'ok') ON CONFLICT (id) DO UPDATE SET m = 'happy'",
            "0A000",
        ),
        // Postgres changes an array of an enum to text[] and back; strata refuses both (D251).
        ("ALTER TABLE ve_a ALTER COLUMN a TYPE text[]", "0A000"),
        (
            "ALTER TABLE ve_a ALTER COLUMN t TYPE ve_mood[] USING t::ve_mood[]",
            "0A000",
        ),
        (
            "INSERT INTO ve_r VALUES (1, 'ok') ON CONFLICT (id) DO UPDATE SET m = EXCLUDED.m \
             WHERE ve_r.m = 'ok'",
            "0A000",
        ),
    ] {
        refused_code(&agg, sql, code).await?;
        refusals += 1;
    }
    for sql in CLEANUP {
        let _ = agg.simple_query(sql).await;
    }
    Ok(format!("{} keys held, {refusals} refusals", held.len()))
}

/// A value as the server sent or takes it in binary: enum_send's and enum_recv's label bytes.
#[derive(Debug)]
pub(crate) struct Raw(pub(crate) Vec<u8>);

impl<'a> FromSql<'a> for Raw {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Raw(raw.to_vec()))
    }

    fn accepts(_: &Type) -> bool {
        true
    }
}

impl ToSql for Raw {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut bytes::BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(&self.0);
        Ok(IsNull::No)
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    to_sql_checked!();
}

/// `result` as a line: its text, or its error's SQLSTATE and message.
pub(crate) fn line(result: Result<String>) -> String {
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

/// What a COPY TO sent.
pub(crate) async fn copied_out(client: &Client, sql: &str) -> Result<Vec<u8>> {
    let stream = client.copy_out(sql).await?;
    let pieces: Vec<bytes::Bytes> = futures::TryStreamExt::try_collect(stream).await?;
    Ok(pieces.concat())
}

/// COPY into and out of a table of an enum in text, csv and binary, and the extended protocol's
/// binary results and parameters, on the server at `dsn`: each answer a line. A refused COPY FROM
/// is on a connection of its own (tokio-postgres loses its place in the protocol after one).
async fn wire(dsn: &str) -> Result<Vec<String>> {
    let client = connect(dsn).await?;
    for sql in CLEANUP {
        let _ = client.simple_query(sql).await;
    }
    client
        .batch_execute(
            "CREATE TYPE ve_mood AS ENUM ('lo', 'mid', 'hi'); \
             CREATE TABLE ve_w (id int PRIMARY KEY, m ve_mood); \
             CREATE TABLE ve_w2 (id int PRIMARY KEY, m ve_mood)",
        )
        .await?;
    // With a refusal's CONTEXT: the line, column and value enum_in refused.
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
        copy_in("COPY ve_w FROM STDIN", b"1\tmid\n2\t\\N\n").await,
        copy_in("COPY ve_w FROM STDIN (FORMAT csv)", b"3,hi\n4,lo\n").await,
        copy_in("COPY ve_w FROM STDIN", b"5\tnope\n").await,
        copy_in("COPY ve_w (m, id) FROM STDIN (FORMAT csv)", b"MID,6\n").await,
        // enum_recv of a label the type lacks: one tuple (9, 'nope').
        copy_in(
            "COPY ve_w FROM STDIN (FORMAT binary)",
            b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0\0\x02\0\0\0\x04\0\0\0\x09\0\0\0\x04nope\xff\xff",
        )
        .await,
    ];
    let sorted = "COPY (SELECT * FROM ve_w ORDER BY m, id) TO STDOUT";
    out.push(line(
        copied_out(&client, sorted)
            .await
            .map(|b| String::from_utf8_lossy(&b).into_owned()),
    ));
    let csv = "COPY (SELECT m, id FROM ve_w ORDER BY id) TO STDOUT (FORMAT csv)";
    out.push(line(
        copied_out(&client, csv)
            .await
            .map(|b| String::from_utf8_lossy(&b).into_owned()),
    ));
    // Binary COPY out of the rows in order, then in again: enum_send and enum_recv.
    let binary = copied_out(
        &client,
        "COPY (SELECT id, m FROM ve_w ORDER BY id) TO STDOUT (FORMAT binary)",
    )
    .await?;
    out.push(format!("binary {binary:?}"));
    let taken = line(
        async {
            let client = connect(dsn).await?;
            let sink = client
                .copy_in("COPY ve_w2 FROM STDIN (FORMAT binary)")
                .await?;
            futures::pin_mut!(sink);
            futures::SinkExt::send(&mut sink, bytes::Bytes::from(binary)).await?;
            Ok(format!("{} rows", sink.finish().await?))
        }
        .await,
    );
    out.push(taken);
    out.push(line(
        rows(&client, "SELECT id, m::text FROM ve_w2 ORDER BY m, id")
            .await
            .map(|r| format!("{r:?}")),
    ));
    // The extended protocol in binary: the column's type, the value's bytes, a parameter's.
    let statement = client.prepare("SELECT m FROM ve_w WHERE id = $1").await?;
    let own = scalar(&client, "SELECT 've_mood'::regtype::oid").await?;
    out.push(format!(
        "column of the type's oid: {}",
        statement.columns()[0].type_().oid().to_string() == own
    ));
    let values: Vec<Option<Raw>> = (client.query(&statement, &[&1i32]).await?)
        .iter()
        .map(|r| r.get(0))
        .collect();
    out.push(format!("{values:?}"));
    for value in [&b"hi"[..], b"nope"] {
        let inserted = client
            .execute("INSERT INTO ve_w VALUES (7, $1)", &[&Raw(value.to_vec())])
            .await;
        out.push(line(inserted.map(|n| n.to_string()).map_err(Into::into)));
    }
    let compared = client
        .query(
            "SELECT id FROM ve_w WHERE m >= $1 ORDER BY id",
            &[&Raw(b"mid".to_vec())],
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

/// `sql` refused with SQLSTATE `code`.
pub(crate) async fn refused_code(client: &Client, sql: &str, code: &str) -> Result<()> {
    match client.simple_query(sql).await {
        Ok(_) => bail!("expected a refusal: {sql}"),
        Err(e) => {
            let got = e.as_db_error().map(|d| d.code().code().to_owned());
            ensure!(
                got.as_deref() == Some(code),
                "{sql}\n  expected {code}, got {got:?} {}",
                message(&e)
            );
            Ok(())
        }
    }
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
        "enum columns as Postgres has them: stored in rowstore and columnstore tables, read as \
         labels, compared, sorted, grouped and joined in the labels' order, ADD VALUE and RENAME \
         VALUE over stored rows; enum_in, casts, missing operators and functions, assignments, \
         labels in text functions, UPDATE, DELETE, RETURNING; enum_first, enum_last, enum_range; \
         55P04 of labels added in the transaction",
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
        "enum columns over the wire as Postgres has them: COPY FROM and TO in text, csv and \
         binary (enum_in, enum_send, enum_recv), binary results of the type's oid and binary \
         parameters",
        wired,
    );
    report.detail(
        "enum columns on the leaves: heaps and segments hold order keys in a domain over text; \
         comparisons, GROUP BY and ORDER BY sent to the leaves with keys; what strata refuses",
        strata_only().await,
    );
}
