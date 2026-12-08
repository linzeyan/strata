//! Arrays of a user's enum (6h-6c-2), part of T4: the script runs on strata and on meta's
//! Postgres and must answer alike, statement by statement: enum[] columns in rowstore and
//! columnstore tables, read back as labels and ordered by the elements' enumsortorder; enum[]
//! values (enum_range, ARRAY[…], array_agg, literals) through casts, subscripts, unnest, `||`,
//! comparisons, containment, ANY and ALL, the array functions and the functions that write a
//! value's text; assignments Postgres refuses; ADD VALUE and RENAME VALUE over stored arrays.
//! Then over the wire (COPY in text, csv and binary, binary results and parameters), and what
//! the leaves hold: each element's order key.
//! Then the DDL of columns of an enum (6h-6c-3): ADD COLUMN … DEFAULT a label, ALTER COLUMN TYPE
//! to and from an enum with and without USING, and DROP TYPE … CASCADE, which drops the columns.

use anyhow::{Result, ensure};

use crate::common::*;
use crate::enums::{Raw, copied_out, line, refused_code, wait_flushed};
use crate::roles::{answer, connect_noticed};

const CLEANUP: &[&str] = &[
    "DROP VIEW IF EXISTS vo_v",
    "DROP TABLE IF EXISTS vo_r, vo_c, vo_k, vo_d, vo_w, vo_w2, vo_p",
    "DROP TYPE IF EXISTS vo_mood, vo_other, vo_pad",
];

/// Where strata's columnstore table is declared so; Postgres's is a heap.
const COLUMNSTORE: &str = "{columnstore}";

/// Strata waits here until vo_c's rows are in segments; Postgres goes on.
const FLUSHED: &str = "-- vo_c flushed";

const SCRIPT: &[&str] = &[
    "CREATE TYPE vo_mood AS ENUM ('sad', 'ok', 'happy')",
    "CREATE TYPE vo_other AS ENUM ('x', 'y')",
    "CREATE TABLE vo_r (id int PRIMARY KEY, a vo_mood[], o _vo_other)",
    "CREATE TABLE vo_c (id int PRIMARY KEY, a vo_mood[]){columnstore}",
    "INSERT INTO vo_r VALUES (1, '{sad,happy}', '{x}'), \
     (2, ARRAY['happy', 'ok']::vo_mood[], NULL), (3, '{}', '{y,NULL}'), (4, NULL, NULL), \
     (5, ARRAY[NULL]::vo_mood[], '{x,y}') RETURNING *",
    "INSERT INTO vo_r SELECT 6, array_agg(x ORDER BY x DESC), NULL \
     FROM unnest(enum_range(NULL::vo_mood)) x",
    "INSERT INTO vo_r VALUES (7, enum_range('ok'::vo_mood, NULL), NULL)",
    "INSERT INTO vo_c SELECT id, a FROM vo_r",
    FLUSHED,
    // Read back as labels, in the elements' order.
    "SELECT * FROM vo_r ORDER BY a NULLS FIRST, id",
    "SELECT * FROM vo_c ORDER BY a DESC NULLS LAST, id",
    "SELECT DISTINCT a FROM vo_c ORDER BY a",
    "SELECT a, count(*) FROM vo_r GROUP BY a ORDER BY a DESC NULLS LAST",
    "SELECT min(a), max(a), array_agg(a[1] ORDER BY id) FROM vo_c",
    "SELECT min(a), max(a) FROM vo_r",
    "SELECT id, min(a), max(a) FROM vo_r GROUP BY id ORDER BY id",
    "SELECT r.id, c.id FROM vo_r r JOIN vo_c c ON r.a = c.a WHERE r.id < 4 ORDER BY 1",
    // Comparisons: an unknown is read as the array's type.
    "SELECT id, a = '{sad,happy}', a < ARRAY['ok'::vo_mood], a IS DISTINCT FROM '{}' \
     FROM vo_r ORDER BY id",
    "SELECT id FROM vo_c WHERE a > '{ok}' ORDER BY id",
    "SELECT id FROM vo_r WHERE 'ok' = ANY(a) ORDER BY id",
    "SELECT id FROM vo_c WHERE 'happy' = ANY(a) ORDER BY id",
    "SELECT id FROM vo_r WHERE a[1] = 'happy' ORDER BY id",
    "SELECT id FROM vo_r WHERE 'sad' <> ALL(a) AND a IS NOT NULL ORDER BY id",
    "SELECT id FROM vo_r WHERE a @> '{happy}' ORDER BY id",
    "SELECT id FROM vo_c WHERE a && '{sad,ok}' ORDER BY id",
    "SELECT id FROM vo_r WHERE a <@ '{sad,happy,ok}' AND a IS NOT NULL ORDER BY id",
    "SELECT 'ok'::vo_mood = ANY('{sad,ok}'), 'ok'::vo_mood = ANY(enum_range(NULL::vo_mood))",
    "SELECT ARRAY['ok', 'sad']::vo_mood[] = ARRAY['ok', 'sad']::vo_mood[], \
     ARRAY['ok']::vo_mood[] < ARRAY['happy']::vo_mood[], ARRAY['happy']::vo_mood[] > '{sad,ok}'",
    // Casts: array_in and array_out by enum_in and enum_out.
    "SELECT id, a::text, a::varchar[], a::text[], o::text FROM vo_r ORDER BY id",
    "SELECT enum_range(NULL::vo_mood)::text, enum_range(NULL::vo_mood)::name[]",
    "SELECT '{ok,sad}'::vo_mood[], ARRAY['ok', 'sad']::vo_mood[], '{ok}'::text[]::vo_mood[]",
    "SELECT '{ok,nope}'::vo_mood[]",
    "SELECT '{x}'::vo_other[]::vo_mood[]",
    "SELECT ARRAY['ok'::vo_mood, 'happy'], pg_typeof(ARRAY['ok'::vo_mood])",
    "SELECT ARRAY['ok'::vo_mood, 'x']",
    "SELECT ARRAY['ok'::vo_mood, 'x'::vo_other]",
    "SELECT ARRAY['ok'::vo_mood] = '{ok}'::text[]",
    "SELECT ARRAY['ok'::vo_mood] = ARRAY['x'::vo_other]",
    // Elements: subscripts, slices, unnest, array_agg.
    "SELECT id, a[1], a[2:3], array_length(a, 1), cardinality(a), array_upper(a, 1) \
     FROM vo_r ORDER BY id",
    "SELECT (enum_range(NULL::vo_mood))[2], pg_typeof((enum_range(NULL::vo_mood))[2])",
    "SELECT id, x, pg_typeof(x) FROM vo_c, unnest(a) x ORDER BY x, id",
    "SELECT unnest(enum_range(NULL::vo_mood))",
    "SELECT array_agg(x ORDER BY x DESC), pg_typeof(array_agg(x)) \
     FROM unnest(enum_range(NULL::vo_mood)) x",
    "SELECT pg_typeof(a), pg_typeof(a[1]), pg_typeof(o) FROM vo_r WHERE id = 1",
    // `||` and the array functions: an unknown element is read by enum_in.
    "SELECT enum_range(NULL::vo_mood) || 'ok'::vo_mood, 'ok'::vo_mood || enum_range(NULL::vo_mood), \
     enum_range(NULL::vo_mood) || enum_range('ok'::vo_mood, NULL)",
    "SELECT ARRAY['ok'::vo_mood] || ARRAY['x'::vo_other]",
    "SELECT ARRAY['ok'::vo_mood] || 'x'::vo_other",
    "SELECT id, a || o FROM vo_r ORDER BY id",
    "SELECT id, array_position(a, 'happy'), array_remove(a, 'sad'), \
     array_replace(a, 'ok', 'sad'), array_prepend('ok', a), array_append(a, 'ok'), \
     array_cat(a, a) FROM vo_r ORDER BY id",
    "SELECT id, array_cat(a, '{ok}'), array_cat('{sad}', a) FROM vo_r ORDER BY id",
    "SELECT array_position(a, 'nope') FROM vo_r",
    // An element's text is its label.
    "SELECT id, concat(a), format('%s', a), to_json(a), to_jsonb(o), \
     array_to_string(a, '/', '-') FROM vo_r ORDER BY id",
    "SELECT id, json_build_array(a), jsonb_build_object('a', a), concat_ws(',', a, 'x') \
     FROM vo_r ORDER BY id",
    // The type of a column made of them, and of the catalog's.
    "CREATE TABLE vo_k AS SELECT id, a FROM vo_c WHERE id < 3",
    "SELECT *, pg_typeof(a) FROM vo_k ORDER BY id",
    "SELECT column_name, data_type, udt_name FROM information_schema.columns \
     WHERE table_name = 'vo_r' ORDER BY ordinal_position",
    "SELECT a.attname, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a \
     WHERE a.attrelid = 'vo_r'::regclass AND a.attnum > 0 ORDER BY a.attnum",
    // Assignments: an unknown by array_in, another array by its elements' assignment cast.
    "UPDATE vo_r SET a = a || 'ok'::vo_mood WHERE id = 1 RETURNING *",
    "UPDATE vo_r SET a = '{ok}' WHERE id = 2 RETURNING id, a",
    "UPDATE vo_c SET a = '{happy,happy}' WHERE id = 3 RETURNING *",
    "UPDATE vo_c SET a = a[2:2] WHERE a[1] = 'happy'",
    "UPDATE vo_r SET a = '{nope}' WHERE id = 3",
    "UPDATE vo_r SET a = o WHERE id = 3",
    "UPDATE vo_r SET a = '{ok}'::text[] WHERE id = 3",
    "UPDATE vo_r SET a = ARRAY['happy'::vo_mood, NULL] WHERE id = 3 RETURNING *",
    "DELETE FROM vo_r WHERE a = '{ok}' RETURNING *",
    "DELETE FROM vo_c WHERE 'sad' = ANY(a) RETURNING id",
    "INSERT INTO vo_r VALUES (8, '{ok,nope}')",
    "INSERT INTO vo_r VALUES (8, '{ok}'::text[])",
    "INSERT INTO vo_r (id, a) SELECT 8, ARRAY[m] FROM (SELECT 'ok'::vo_mood AS m) s",
    "SELECT * FROM vo_r ORDER BY id",
    "SELECT * FROM vo_c ORDER BY id",
    // A new label sorts in its place in the arrays stored before, a renamed one reads anew.
    "ALTER TYPE vo_mood ADD VALUE 'meh' BEFORE 'ok'",
    "ALTER TYPE vo_mood RENAME VALUE 'happy' TO 'glad'",
    "INSERT INTO vo_c VALUES (9, '{meh,glad}')",
    "SELECT * FROM vo_r ORDER BY a NULLS FIRST, id",
    "SELECT * FROM vo_c ORDER BY a, id",
    "SELECT enum_range(NULL::vo_mood), '{meh,glad}'::vo_mood[] < '{ok}'",
    "SELECT id FROM vo_c WHERE 'happy' = ANY(a)",
    "DROP TYPE vo_mood",
    // ADD COLUMN … DEFAULT: the rows there have its value, in the heaps and the segments, and the
    // rows to come.
    "ALTER TABLE vo_r ADD COLUMN m vo_mood DEFAULT 'ok', ADD COLUMN m2 vo_mood NOT NULL DEFAULT 'glad'",
    "ALTER TABLE vo_c ADD COLUMN m vo_mood DEFAULT 'meh', ADD COLUMN b vo_mood[] DEFAULT '{sad,glad}'",
    "INSERT INTO vo_r (id) VALUES (10)",
    "INSERT INTO vo_c (id, a) VALUES (10, '{ok}')",
    "SELECT id, m, m2 FROM vo_r WHERE m2 > 'ok' ORDER BY id",
    "SELECT id, m, b FROM vo_c WHERE m = 'meh' AND b[2] > 'ok' ORDER BY id",
    // ALTER COLUMN TYPE: labels to an enum by a USING cast, each one of its labels; an enum to a
    // string type by assignment; no other cast.
    "CREATE TABLE vo_d (id int PRIMARY KEY, t text, c char(4), n int, m vo_mood)",
    "INSERT INTO vo_d VALUES (1, 'ok', 'ok', 1, 'sad'), (2, NULL, NULL, NULL, NULL), \
     (3, 'glad', NULL, 2, 'glad')",
    "ALTER TABLE vo_d ALTER COLUMN t TYPE vo_mood",
    "ALTER TABLE vo_d ALTER COLUMN n TYPE vo_mood USING n::vo_mood",
    "ALTER TABLE vo_d ALTER COLUMN c TYPE vo_mood USING c::vo_mood",
    "ALTER TABLE vo_d ALTER COLUMN t TYPE vo_mood USING t::vo_other",
    "ALTER TABLE vo_d ALTER COLUMN t TYPE vo_mood USING (t::vo_mood)",
    "SELECT id, t, pg_typeof(t) FROM vo_d WHERE t > 'meh' ORDER BY t",
    "INSERT INTO vo_d (id, t) VALUES (4, 'nope')",
    "INSERT INTO vo_d (id, t, m) VALUES (4, 'meh', 'meh')",
    "ALTER TABLE vo_d ALTER COLUMN m TYPE varchar(3)",
    "ALTER TABLE vo_d ALTER COLUMN m TYPE varchar(3) USING m::varchar(3)",
    "ALTER TABLE vo_d ALTER COLUMN t TYPE int",
    "ALTER TABLE vo_d ALTER COLUMN t TYPE int USING t::int",
    "ALTER TABLE vo_d ALTER COLUMN t TYPE vo_other USING CAST(t AS vo_other)",
    "ALTER TABLE vo_d ALTER COLUMN t TYPE vo_mood",
    "ALTER TABLE vo_d ALTER COLUMN t TYPE text",
    "SELECT id, t, pg_typeof(t), m, pg_typeof(m) FROM vo_d ORDER BY id",
    "ALTER TABLE vo_d ALTER COLUMN t TYPE vo_mood USING t::vo_mood",
    "UPDATE vo_d SET t = 'sad' WHERE id = 2",
    "SELECT id, t FROM vo_d ORDER BY t NULLS FIRST, id",
    // A char(n)'s text to an enum is its output, trailing spaces and all (bpcharout).
    "CREATE TYPE vo_pad AS ENUM ('ok', 'ok  ')",
    "CREATE TABLE vo_p (id int PRIMARY KEY, c char(4))",
    "INSERT INTO vo_p VALUES (1, 'ok'), (2, NULL)",
    "ALTER TABLE vo_p ALTER COLUMN c TYPE vo_pad USING c::vo_pad",
    "SELECT id, c, c::text = 'ok  ' FROM vo_p ORDER BY id",
    // DROP TYPE … CASCADE: the columns of the type and of its array go, those of the array first.
    "DROP TYPE vo_mood",
    "DROP TYPE vo_mood CASCADE",
    "SELECT * FROM vo_r ORDER BY id",
    "SELECT * FROM vo_c ORDER BY id",
    "SELECT * FROM vo_k ORDER BY id",
    "SELECT * FROM vo_d ORDER BY id",
    "SELECT count(*) FROM pg_type WHERE typname IN ('vo_mood', '_vo_mood')",
];

/// The script's answers on the server at `dsn`; `strata` waits for vo_c's flush.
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
                wait_flushed(leaves, "vo_c").await?;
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

/// array_send's bytes as words: dimensions, whether NULLs are among the elements, whether the
/// element type is `own`, each dimension's length and lower bound, then each element's bytes
/// (enum_send's label) or NULL.
fn array_words(raw: &[u8], own: u32) -> Result<String> {
    let int = |at: usize| -> Result<i32> {
        let bytes = raw
            .get(at..at + 4)
            .ok_or_else(|| anyhow::anyhow!("short array"))?;
        Ok(i32::from_be_bytes(bytes.try_into()?))
    };
    let (ndim, nulls, element) = (int(0)?, int(4)?, int(8)? as u32);
    let mut words = vec![
        format!("ndim {ndim}"),
        format!("nulls {nulls}"),
        format!("element of the type {}", element == own),
    ];
    let mut at = 12;
    // An empty array has no dimensions and no elements.
    let mut count = i32::from(ndim > 0);
    for _ in 0..ndim {
        let (len, lower) = (int(at)?, int(at + 4)?);
        words.push(format!("[{lower}:{len}]"));
        count *= len;
        at += 8;
    }
    for _ in 0..count {
        let len = int(at)?;
        at += 4;
        match len {
            -1 => words.push("NULL".into()),
            len => {
                let bytes = &raw[at..at + len as usize];
                words.push(String::from_utf8_lossy(bytes).into_owned());
                at += len as usize;
            }
        }
    }
    ensure!(at == raw.len(), "array_send's bytes past its elements");
    Ok(words.join(" "))
}

/// array_send's bytes of `labels` (None a NULL) of the enum `own`, one dimension from 1.
fn array_bytes(labels: &[Option<&str>], own: u32) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend(1i32.to_be_bytes());
    out.extend(i32::from(labels.contains(&None)).to_be_bytes());
    out.extend(own.to_be_bytes());
    out.extend((labels.len() as i32).to_be_bytes());
    out.extend(1i32.to_be_bytes());
    for label in labels {
        match label {
            None => out.extend((-1i32).to_be_bytes()),
            Some(l) => {
                out.extend((l.len() as i32).to_be_bytes());
                out.extend(l.as_bytes());
            }
        }
    }
    out
}

/// A binary COPY's tuples of (int4, enum[]) as words: each id and array_words of its array.
fn copy_words(data: &[u8], own: u32) -> Result<String> {
    let mut at = 19;
    let mut tuples = Vec::new();
    loop {
        let fields = i16::from_be_bytes(data[at..at + 2].try_into()?);
        at += 2;
        if fields == -1 {
            break;
        }
        let mut words = Vec::new();
        for f in 0..fields {
            let len = i32::from_be_bytes(data[at..at + 4].try_into()?);
            at += 4;
            if len == -1 {
                words.push("NULL".to_owned());
                continue;
            }
            let bytes = &data[at..at + len as usize];
            at += len as usize;
            words.push(match f {
                0 => i32::from_be_bytes(bytes.try_into()?).to_string(),
                _ => array_words(bytes, own)?,
            });
        }
        tuples.push(words.join(" "));
    }
    Ok(tuples.join("; "))
}

/// COPY into and out of a table of an enum[] in text, csv and binary, and the extended protocol's
/// binary results and parameters, on the server at `dsn`: each answer a line.
async fn wire(dsn: &str) -> Result<Vec<String>> {
    let client = connect(dsn).await?;
    for sql in CLEANUP {
        let _ = client.simple_query(sql).await;
    }
    client
        .batch_execute(
            "CREATE TYPE vo_mood AS ENUM ('lo', 'mid', 'hi'); \
             CREATE TABLE vo_w (id int PRIMARY KEY, a vo_mood[]); \
             CREATE TABLE vo_w2 (id int PRIMARY KEY, a vo_mood[])",
        )
        .await?;
    let own: u32 = scalar(&client, "SELECT 'vo_mood'::regtype::oid")
        .await?
        .parse()?;
    let copy_in = |sql: &'static str, data: Vec<u8>| async move {
        let result: Result<String> = async {
            let client = connect(dsn).await?;
            let sink = client.copy_in(sql).await?;
            futures::pin_mut!(sink);
            futures::SinkExt::send(&mut sink, bytes::Bytes::from(data)).await?;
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
        copy_in(
            "COPY vo_w FROM STDIN",
            b"1\t{mid,hi}\n2\t\\N\n3\t{}\n".to_vec(),
        )
        .await,
        copy_in(
            "COPY vo_w FROM STDIN (FORMAT csv)",
            b"4,\"{lo,NULL,\"\"hi\"\"}\"\n".to_vec(),
        )
        .await,
        copy_in("COPY vo_w FROM STDIN", b"5\t{nope}\n".to_vec()).await,
    ];
    let sorted = "COPY (SELECT * FROM vo_w ORDER BY a, id) TO STDOUT";
    out.push(line(
        copied_out(&client, sorted)
            .await
            .map(|b| String::from_utf8_lossy(&b).into_owned()),
    ));
    let csv = "COPY (SELECT a, id FROM vo_w ORDER BY id) TO STDOUT (FORMAT csv)";
    out.push(line(
        copied_out(&client, csv)
            .await
            .map(|b| String::from_utf8_lossy(&b).into_owned()),
    ));
    // Binary COPY out, its arrays of the type's oid, then in again.
    let binary = copied_out(
        &client,
        "COPY (SELECT id, a FROM vo_w ORDER BY id) TO STDOUT (FORMAT binary)",
    )
    .await?;
    out.push(format!("binary {}", copy_words(&binary, own)?));
    out.push(copy_in("COPY vo_w2 FROM STDIN (FORMAT binary)", binary).await);
    out.push(line(
        rows(&client, "SELECT id, a::text FROM vo_w2 ORDER BY id")
            .await
            .map(|r| format!("{r:?}")),
    ));
    // The extended protocol in binary: the column's type, the value's bytes, a parameter's.
    let statement = client.prepare("SELECT a FROM vo_w WHERE id = $1").await?;
    let own_array = scalar(&client, "SELECT '_vo_mood'::regtype::oid").await?;
    out.push(format!(
        "column of the array type's oid: {}",
        statement.columns()[0].type_().oid().to_string() == own_array
    ));
    for id in [1i32, 4] {
        let values: Vec<Option<Raw>> = (client.query(&statement, &[&id]).await?)
            .iter()
            .map(|r| r.get(0))
            .collect();
        for v in values {
            out.push(match v {
                Some(Raw(bytes)) => array_words(&bytes, own)?,
                None => "NULL".to_owned(),
            });
        }
    }
    for (id, labels) in [
        (7, vec![Some("hi"), None, Some("lo")]),
        (8, vec![Some("nope")]),
    ] {
        let inserted = client
            .execute(
                "INSERT INTO vo_w VALUES ($1, $2)",
                &[&id, &Raw(array_bytes(&labels, own))],
            )
            .await;
        out.push(line(inserted.map(|n| n.to_string()).map_err(Into::into)));
    }
    let compared = client
        .query(
            "SELECT id FROM vo_w WHERE a >= $1 ORDER BY id",
            &[&Raw(array_bytes(&[Some("mid")], own))],
        )
        .await
        .map(|r| {
            format!(
                "{:?}",
                r.iter().map(|r| r.get::<_, i32>(0)).collect::<Vec<_>>()
            )
        });
    out.push(line(compared.map_err(Into::into)));
    out.push(line(
        rows(&client, "SELECT id, a::text FROM vo_w ORDER BY id")
            .await
            .map(|r| format!("{r:?}")),
    ));
    for sql in CLEANUP {
        let _ = client.simple_query(sql).await;
    }
    Ok(out)
}

/// What strata stores of an enum[]: each element's order key, in an array of the leaves' domain.
async fn strata_only() -> Result<String> {
    let agg = connect(&aggregator()?).await?;
    let leaves = connect_leaves().await?;
    let meta = connect(&meta()?).await?;
    for sql in CLEANUP {
        let _ = agg.simple_query(sql).await;
    }
    exec(
        &agg,
        "CREATE TYPE vo_mood AS ENUM ('sad', 'ok', 'happy'); \
         CREATE TABLE vo_r (id int PRIMARY KEY, a vo_mood[]); \
         CREATE TABLE vo_c (id int PRIMARY KEY, a vo_mood[]) WITH (storage = 'columnstore'); \
         INSERT INTO vo_r SELECT g, ARRAY[(ARRAY['sad', 'ok', 'happy'])[g % 3 + 1], 'ok']::vo_mood[] \
         FROM generate_series(1, 30) g; \
         INSERT INTO vo_c SELECT * FROM vo_r",
    )
    .await?;
    wait_flushed(&leaves, "vo_c").await?;
    let keys = column(
        &meta,
        "SELECT l.key FROM strata_enum_labels l JOIN strata_types t ON t.oid = l.type_oid \
         WHERE t.name = 'vo_mood' ORDER BY l.sortorder",
    )
    .await?;
    let oid = scalar(&agg, "SELECT 'vo_mood'::regtype::oid").await?;
    let mut held = Vec::new();
    for p in 0..PARTITIONS {
        let leaf = leaf_of(&leaves, p);
        held.extend(column(leaf, &format!("SELECT unnest(a)::text FROM p{p}.vo_r")).await?);
        let ty = column(
            leaf,
            &format!(
                "SELECT format_type(a.atttypid, NULL) FROM pg_attribute a \
                 WHERE a.attrelid = 'p{p}.vo_r'::regclass AND a.attname = 'a'"
            ),
        )
        .await?;
        let want = format!("p{p}.\"enum {oid}\"[]");
        ensure!(
            ty.first() == Some(&want),
            "partition {p}'s column a: {ty:?}, not {want}"
        );
    }
    ensure!(
        held.len() == 60 && held.iter().all(|k| keys.contains(k)),
        "the heaps hold {held:?}, not vo_mood's keys {keys:?}"
    );
    let segment_rows = scalar(&agg, "SELECT count(*) FROM vo_c WHERE 'happy' = ANY(a)").await?;
    ensure!(
        segment_rows == "10",
        "vo_c's happy rows in segments: {segment_rows}"
    );
    // A DEFAULT's value and a USING's are keys too.
    exec(
        &agg,
        "ALTER TABLE vo_r ADD COLUMN m vo_mood DEFAULT 'happy', ADD COLUMN t text; \
         UPDATE vo_r SET t = 'sad' WHERE id <= 10; \
         ALTER TABLE vo_r ALTER COLUMN t TYPE vo_mood USING t::vo_mood",
    )
    .await?;
    let mut added = Vec::new();
    for p in 0..PARTITIONS {
        let leaf = leaf_of(&leaves, p);
        let sql = format!("SELECT m::text || '/' || coalesce(t::text, '') FROM p{p}.vo_r");
        added.extend(column(leaf, &sql).await?);
    }
    let (sad, happy) = (&keys[0], &keys[2]);
    let defaulted = added
        .iter()
        .filter(|v| **v == format!("{happy}/{sad}"))
        .count();
    ensure!(
        added.len() == 30
            && defaulted == 10
            && added.iter().all(|v| v.starts_with(&format!("{happy}/"))),
        "the heaps hold {added:?} of m and t, not the keys {happy} and {sad}"
    );
    // Postgres's error has no position and no context: the DEFAULT's text is all it reads.
    refused_code(
        &agg,
        "ALTER TABLE vo_r ADD COLUMN m2 vo_mood DEFAULT 'nope'",
        "22P02",
    )
    .await?;
    // What strata does not do of ALTER COLUMN TYPE to or from an enum, which Postgres does: a
    // USING other than the column cast to a type, and arrays of enums.
    for sql in [
        "ALTER TABLE vo_r ALTER COLUMN m TYPE text USING 'x'",
        "ALTER TABLE vo_r ALTER COLUMN m TYPE text USING t::text",
        "ALTER TABLE vo_r ALTER COLUMN a TYPE text[]",
    ] {
        refused_code(&agg, sql, "0A000").await?;
    }
    // DROP TYPE … CASCADE drops a view of the type's column with it. Strata's NOTICE of the view
    // is one of its own where Postgres's is in the DETAIL, so the transcript has no view.
    exec(
        &agg,
        "CREATE VIEW vo_v AS SELECT id, m FROM vo_r; DROP TYPE vo_mood CASCADE",
    )
    .await?;
    refused_code(&agg, "SELECT * FROM vo_v", "42P01").await?;
    for sql in CLEANUP {
        let _ = agg.simple_query(sql).await;
    }
    Ok(format!("{} keys held", held.len()))
}

/// The transcripts of strata and Postgres, as `run` gives them on each, alike.
async fn alike<F, Fut>(run: F) -> Result<String>
where
    F: Fn(String, bool) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<String>>>,
{
    let strata = run(aggregator()?, true).await?;
    let postgres = run(meta()?, false).await?;
    let differs: Vec<String> = strata
        .iter()
        .zip(&postgres)
        .filter(|(s, p)| s != p)
        .map(|(s, p)| format!("strata:   {s}\n  Postgres: {p}"))
        .collect();
    ensure!(
        differs.is_empty() && strata.len() == postgres.len(),
        "{} of {} answers differ:\n{}",
        differs.len(),
        strata.len(),
        differs.join("\n")
    );
    Ok(format!("{} answers", strata.len()))
}

pub async fn checks(report: &mut Report) {
    report.detail(
        "enum[] as Postgres has it: columns in rowstore and columnstore tables read as labels in \
         the elements' order; casts, subscripts, unnest, ||, comparisons, containment, ANY and \
         ALL, array functions, labels in text functions; assignments; ADD VALUE and RENAME VALUE \
         over stored arrays; ADD COLUMN … DEFAULT, ALTER COLUMN TYPE to and from an enum, DROP \
         TYPE … CASCADE",
        alike(|dsn, strata| async move { transcript(&dsn, strata).await }).await,
    );
    report.detail(
        "enum[] over the wire as Postgres has it: COPY FROM and TO in text, csv and binary, \
         binary results of the array type's oid and binary parameters",
        alike(|dsn, _| async move { wire(&dsn).await }).await,
    );
    report.detail(
        "enum[] on the leaves: arrays of the domain holding order keys; a DEFAULT's and a \
         USING's values as keys",
        strata_only().await,
    );
}
