//! User-defined types (6h-6c), part of T4: the script runs on strata and on meta's Postgres and
//! must answer alike, statement by statement: CREATE TYPE … AS ENUM, ALTER TYPE (ADD VALUE with
//! BEFORE, AFTER and IF NOT EXISTS, RENAME VALUE, RENAME TO, OWNER TO, SET SCHEMA) and DROP TYPE,
//! their errors and NOTICEs; pg_type and pg_enum, enumsortorder as AddEnumLabel computes it, its
//! renumbering too; regtype, to_regtype, format_type, has_type_privilege, `\dT`; names a type
//! shares with a relation or an array; DDL in blocks. Then strata's own: every partition on the
//! leaves has the type, and what strata refuses that Postgres does.

use anyhow::{Result, bail, ensure};
use tokio_postgres::Client;

use crate::common::*;
use crate::roles::{answer, connect_noticed};

const CLEANUP: &[&str] = &[
    "DROP VIEW IF EXISTS vu_v",
    "DROP DOMAIN IF EXISTS vu_d",
    "DROP TABLE IF EXISTS vu_t",
    "DROP TYPE IF EXISTS vu_mood, vu_feeling, vu_e, _vu_e, vu_e2, vu_q, \"Vu Odd\", vu_b, vu_dup, \
     vu_x, vu_n, vu_o, vu_k, vu_long_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx",
    "DROP ROLE IF EXISTS vu_r1, vu_r2",
    "ALTER DEFAULT PRIVILEGES GRANT USAGE ON TYPES TO PUBLIC",
];

const TYPES: &str = "SELECT typname, typlen, typbyval, typtype, typcategory, typispreferred, \
                     typisdefined, typdelim, typrelid, typelem::regtype, typarray::regtype, \
                     typinput, typoutput, typreceive, typsend, typmodin, typmodout, typanalyze, \
                     typalign, typstorage, typnotnull, typbasetype, typtypmod, typndims, \
                     typcollation, typnamespace::regnamespace, pg_get_userbyid(typowner), \
                     typacl, typsubscript FROM pg_type \
                     WHERE (typname LIKE '%vu\\_%' OR typname LIKE '%Vu %') \
                     AND typname NOT IN ('vu_t', '_vu_t', 'vu_v', '_vu_v') ORDER BY typname";
const LABELS: &str = "SELECT t.typname, e.enumlabel, e.enumsortorder FROM pg_enum e \
                      JOIN pg_type t ON t.oid = e.enumtypid \
                      WHERE t.typname LIKE 'vu\\_%' OR t.typname LIKE 'Vu %' \
                      ORDER BY 1, e.enumsortorder";
/// psql's `\dT` and `\dT+ vu_*`.
const DT: &str = "SELECT n.nspname as \"Schema\", pg_catalog.format_type(t.oid, NULL) AS \"Name\", \
                  pg_catalog.obj_description(t.oid, 'pg_type') as \"Description\" \
                  FROM pg_catalog.pg_type t \
                  LEFT JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace \
                  WHERE (t.typrelid = 0 OR (SELECT c.relkind = 'c' FROM pg_catalog.pg_class c \
                  WHERE c.oid = t.typrelid)) \
                  AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_type el WHERE el.oid = t.typelem \
                  AND el.typarray = t.oid) \
                  AND n.nspname <> 'pg_catalog' AND n.nspname <> 'information_schema' \
                  AND pg_catalog.pg_type_is_visible(t.oid) ORDER BY 1, 2";
const DT_PLUS: &str = "SELECT n.nspname as \"Schema\", \
    pg_catalog.format_type(t.oid, NULL) AS \"Name\", t.typname AS \"Internal name\", \
    CASE WHEN t.typrelid != 0 THEN CAST('tuple' AS pg_catalog.text) \
    WHEN t.typlen < 0 THEN CAST('var' AS pg_catalog.text) \
    ELSE CAST(t.typlen AS pg_catalog.text) END AS \"Size\", \
    pg_catalog.array_to_string(ARRAY(SELECT e.enumlabel FROM pg_catalog.pg_enum e \
    WHERE e.enumtypid = t.oid ORDER BY e.enumsortorder), E'\\n') AS \"Elements\", \
    pg_catalog.pg_get_userbyid(t.typowner) AS \"Owner\", \
    CASE WHEN pg_catalog.array_length(t.typacl, 1) = 0 THEN '(none)' \
    ELSE pg_catalog.array_to_string(t.typacl, E'\\n') END AS \"Access privileges\", \
    pg_catalog.obj_description(t.oid, 'pg_type') as \"Description\" \
    FROM pg_catalog.pg_type t LEFT JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace \
    WHERE (t.typrelid = 0 OR (SELECT c.relkind = 'c' FROM pg_catalog.pg_class c \
    WHERE c.oid = t.typrelid)) \
    AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_type el WHERE el.oid = t.typelem \
    AND el.typarray = t.oid) \
    AND (t.typname OPERATOR(pg_catalog.~) '^(vu_.*)$' COLLATE pg_catalog.default \
    OR pg_catalog.format_type(t.oid, NULL) OPERATOR(pg_catalog.~) '^(vu_.*)$' \
    COLLATE pg_catalog.default) \
    AND pg_catalog.pg_type_is_visible(t.oid) ORDER BY 1, 2";

const SCRIPT: &[&str] = &[
    "CREATE TYPE vu_mood AS ENUM ('sad', 'ok', 'happy')",
    "CREATE TYPE vu_mood AS ENUM ('x')",
    "CREATE TYPE public.vu_e AS ENUM ()",
    "CREATE TYPE vu_e2 AS ENUM ('')",
    "CREATE TYPE vu_q AS ENUM (E'a\\tb', U&'\\0041', $$c'd$$, 'it''s')",
    "CREATE TYPE \"Vu Odd\" AS ENUM ('x', 'X')",
    // Every label's length is checked before a duplicate is found.
    "CREATE TYPE vu_dup AS ENUM ('a', 'b', 'a', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa')",
    "CREATE TYPE vu_dup AS ENUM ('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'a', 'a')",
    "CREATE TYPE vu_dup AS ENUM ('a', 'b', 'a')",
    // An array's name is cut to 63 bytes: of a type named in 63.
    "CREATE TYPE vu_long_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx AS ENUM ()",
    "SELECT typname, length(typname) FROM pg_type WHERE typname LIKE '%vu\\_long\\_%' ORDER BY 1",
    "DROP TYPE vu_long_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx",
    "CREATE TYPE vu_dup AS ENUM ('a' 'b')",
    "CREATE TYPE vu_dup AS ENUM (a)",
    "CREATE TYPE nosuch.vu_dup AS ENUM ()",
    "CREATE TYPE a.b.vu_dup AS ENUM ()",
    TYPES,
    LABELS,
    // AddEnumLabel: before the first, after the last, and halfway between two.
    "ALTER TYPE vu_mood ADD VALUE 'meh' BEFORE 'ok'",
    "ALTER TYPE vu_mood ADD VALUE 'first' BEFORE 'sad'",
    "ALTER TYPE vu_mood ADD VALUE 'last'",
    "ALTER TYPE vu_mood ADD VALUE 'ecstatic' AFTER 'happy'",
    "ALTER TYPE vu_mood ADD VALUE IF NOT EXISTS 'ok'",
    "ALTER TYPE vu_mood ADD VALUE IF NOT EXISTS 'ok' BEFORE 'nope'",
    "ALTER TYPE vu_mood ADD VALUE 'ok'",
    "ALTER TYPE vu_mood ADD VALUE 'x' BEFORE 'nope'",
    "ALTER TYPE vu_mood ADD VALUE 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'",
    "ALTER TYPE vu_e ADD VALUE 'x' AFTER 'nope'",
    "ALTER TYPE vu_e ADD VALUE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'before' BEFORE 'only'",
    LABELS,
    // Halving the gap below 'only' until no float4 is left in it: the labels are renumbered.
    "ALTER TYPE vu_e ADD VALUE 'n1' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n2' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n3' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n4' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n5' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n6' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n7' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n8' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n9' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n10' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n11' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n12' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n13' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n14' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n15' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n16' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n17' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n18' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n19' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n20' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n21' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n22' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n23' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n24' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n25' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n26' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n27' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n28' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n29' BEFORE 'only'",
    "ALTER TYPE vu_e ADD VALUE 'n30' BEFORE 'only'",
    "SELECT enumlabel, enumsortorder::text FROM pg_enum e JOIN pg_type t ON t.oid = enumtypid \
     WHERE typname = 'vu_e' ORDER BY enumsortorder",
    // RenameEnumLabel: the new label's length, the old label, then the new one taken.
    "ALTER TYPE vu_mood RENAME VALUE 'meh' TO 'so-so'",
    "ALTER TYPE vu_mood RENAME VALUE 'nope' TO 'x'",
    "ALTER TYPE vu_mood RENAME VALUE 'sad' TO 'ok'",
    "ALTER TYPE vu_mood RENAME VALUE 'sad' TO 'sad'",
    "ALTER TYPE vu_mood RENAME VALUE 'nope' TO 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'",
    LABELS,
    // RENAME TO renames the array too; a name taken by a type or a relation is refused.
    "ALTER TYPE vu_mood RENAME TO vu_feeling",
    "ALTER TYPE vu_feeling RENAME TO vu_feeling",
    "ALTER TYPE vu_feeling RENAME TO vu_e",
    "ALTER TYPE vu_feeling RENAME TO 'x'",
    "ALTER TYPE nosuch RENAME TO vu_x",
    "ALTER TYPE _vu_feeling RENAME TO vu_x",
    "ALTER TYPE _vu_feeling ADD VALUE 'x'",
    "ALTER TYPE _vu_feeling RENAME VALUE 'ok' TO 'x'",
    "ALTER TYPE int4 ADD VALUE 'x'",
    "ALTER TYPE integer RENAME VALUE 'x' TO 'y'",
    "ALTER TYPE nosuch ADD VALUE 'x'",
    "ALTER TYPE nosuch.vu_feeling ADD VALUE 'x'",
    "ALTER TYPE pg_catalog.vu_feeling ADD VALUE 'x'",
    "ALTER TYPE public.vu_feeling ADD VALUE 'public'",
    "ALTER TYPE vu_feeling SET SCHEMA public",
    "ALTER TYPE vu_feeling SET SCHEMA nosuch",
    "ALTER TYPE nosuch SET SCHEMA nosuch",
    "ALTER TYPE nosuch SET SCHEMA public",
    "ALTER TYPE _vu_feeling SET SCHEMA public",
    "ALTER TYPE vu_feeling OWNER TO nobody",
    "ALTER TYPE nosuch OWNER TO nobody",
    "ALTER TYPE vu_feeling OWNER TO public",
    "ALTER TYPE _vu_feeling OWNER TO postgres",
    "ALTER TYPE vu_feeling OWNER TO current_user",
    "CREATE ROLE vu_r1",
    "ALTER TYPE vu_feeling OWNER TO vu_r1",
    "SELECT typname, pg_get_userbyid(typowner) FROM pg_type WHERE typname LIKE '%vu\\_feeling' \
     ORDER BY 1",
    // A role that owns a type, and one that does not, as Postgres checks them.
    "SET ROLE vu_r1",
    "SELECT has_type_privilege(999999::oid, 'USAGE')",
    "CREATE TYPE vu_x AS ENUM ()",
    "ALTER TYPE vu_feeling ADD VALUE 'owned'",
    "ALTER TYPE vu_feeling RENAME VALUE 'owned' TO 'mine'",
    "ALTER TYPE vu_feeling RENAME TO vu_feeling2",
    "ALTER TYPE vu_feeling2 RENAME TO vu_feeling",
    "ALTER TYPE vu_feeling SET SCHEMA public",
    "ALTER TYPE vu_feeling OWNER TO postgres",
    "ALTER TYPE vu_e ADD VALUE 'x'",
    "ALTER TYPE vu_e RENAME VALUE 'only' TO 'x'",
    "ALTER TYPE vu_e RENAME TO vu_x",
    "ALTER TYPE vu_e OWNER TO vu_r1",
    "ALTER TYPE _vu_e OWNER TO vu_r1",
    "ALTER TYPE int4 RENAME TO vu_x",
    "ALTER TYPE int4 OWNER TO vu_r1",
    "DROP TYPE vu_e",
    "DROP TYPE int4",
    "RESET ROLE",
    "DROP ROLE vu_r1",
    "ALTER TYPE vu_feeling OWNER TO postgres",
    "DROP ROLE vu_r1",
    // REASSIGN OWNED gives a role's types away, DROP OWNED drops them.
    "CREATE ROLE vu_r1",
    "CREATE ROLE vu_r2",
    "ALTER TYPE vu_feeling OWNER TO vu_r1",
    "ALTER TYPE \"Vu Odd\" OWNER TO vu_r1",
    "REASSIGN OWNED BY vu_r1 TO vu_r2",
    "SELECT typname, pg_get_userbyid(typowner) FROM pg_type \
     WHERE typname IN ('vu_feeling', '_vu_feeling', 'Vu Odd', '_Vu Odd') ORDER BY 1",
    "REASSIGN OWNED BY vu_r2 TO postgres",
    "CREATE TYPE vu_o AS ENUM ('o')",
    "ALTER TYPE vu_o OWNER TO vu_r2",
    "DROP ROLE vu_r2",
    "DROP OWNED BY vu_r2",
    "SELECT count(*) FROM pg_type WHERE typname IN ('vu_o', '_vu_o')",
    "DROP ROLE vu_r1, vu_r2",
    // GRANT and REVOKE USAGE ON TYPE: typacl, what ExecGrant_Type_check refuses, ON DOMAIN, the
    // grant options and their warnings, and the roles named.
    "CREATE ROLE vu_r1",
    "CREATE ROLE vu_r2",
    "GRANT USAGE ON TYPE vu_feeling TO vu_r1",
    "SELECT typname, typacl FROM pg_type WHERE typname IN ('vu_feeling', '_vu_feeling') \
     ORDER BY 1",
    "GRANT USAGE ON TYPE _vu_feeling TO vu_r1",
    "GRANT ALL ON TYPE _vu_feeling TO vu_r1",
    "GRANT SELECT ON TYPE _vu_feeling TO vu_r1",
    "GRANT USAGE ON DOMAIN vu_feeling TO vu_r1",
    "GRANT USAGE ON DOMAIN int4 TO vu_r1",
    "GRANT USAGE ON DOMAIN _vu_feeling TO vu_r1",
    "GRANT SELECT ON DOMAIN vu_feeling TO vu_r1",
    "GRANT USAGE ON DOMAIN nosuch TO vu_r1",
    "GRANT SELECT ON TYPE vu_feeling TO vu_r1",
    "GRANT USAGE ON TYPE vu_feeling, nosuch TO vu_r1",
    "GRANT USAGE ON TYPE integer TO vu_r1",
    "GRANT USAGE ON TYPE nosuch.vu_feeling TO vu_r1",
    "GRANT USAGE (a) ON TYPE vu_feeling TO vu_r1",
    "GRANT USAGE ON TYPE vu_feeling TO nosuch",
    "GRANT USAGE ON TYPE public.vu_feeling TO vu_r1 WITH GRANT OPTION",
    "GRANT ALL PRIVILEGES ON TYPE vu_feeling, vu_feeling TO vu_r2",
    "SELECT typacl FROM pg_type WHERE typname = 'vu_feeling'",
    "SELECT has_type_privilege('vu_r1', 'vu_feeling', 'USAGE WITH GRANT OPTION'), \
     has_type_privilege('vu_r2', '_vu_feeling', 'USAGE WITH GRANT OPTION'), \
     has_type_privilege('vu_r2', 'vu_feeling', 'USAGE')",
    "REVOKE USAGE ON TYPE vu_feeling FROM PUBLIC",
    "SET ROLE vu_r2",
    "GRANT USAGE ON TYPE vu_feeling TO vu_r1",
    "REVOKE USAGE ON TYPE vu_feeling FROM vu_r1",
    "RESET ROLE",
    "REVOKE USAGE ON TYPE \"Vu Odd\" FROM PUBLIC",
    "SET ROLE vu_r1",
    "GRANT USAGE ON TYPE \"Vu Odd\" TO vu_r1",
    "SELECT has_type_privilege('\"Vu Odd\"', 'USAGE'), has_type_privilege('vu_feeling', 'USAGE')",
    "GRANT USAGE ON TYPE vu_feeling TO vu_r2",
    "RESET ROLE",
    "SELECT typacl FROM pg_type WHERE typname IN ('vu_feeling', 'Vu Odd') ORDER BY typname",
    "DROP ROLE vu_r1",
    "REVOKE GRANT OPTION FOR USAGE ON TYPE vu_feeling FROM vu_r1",
    "REVOKE GRANT OPTION FOR USAGE ON TYPE vu_feeling FROM vu_r1 CASCADE",
    "SELECT typacl FROM pg_type WHERE typname = 'vu_feeling'",
    "GRANT USAGE ON TYPE vu_feeling TO vu_r1 WITH GRANT OPTION",
    "SET ROLE vu_r1",
    "GRANT USAGE ON TYPE vu_feeling TO vu_r2",
    "RESET ROLE",
    "DROP OWNED BY vu_r1",
    "SELECT typacl FROM pg_type WHERE typname = 'vu_feeling'",
    "REVOKE ALL ON TYPE vu_feeling FROM postgres",
    "SELECT has_type_privilege('vu_feeling', 'USAGE'), has_type_privilege('vu_r1', 'vu_feeling', 'USAGE')",
    "GRANT USAGE ON TYPE vu_feeling TO postgres, PUBLIC",
    "ALTER TYPE vu_feeling OWNER TO vu_r2",
    "SELECT typacl FROM pg_type WHERE typname = 'vu_feeling'",
    "DROP ROLE vu_r1, vu_r2",
    "ALTER TYPE vu_feeling OWNER TO postgres",
    "DROP OWNED BY vu_r1, vu_r2",
    "DROP ROLE vu_r1, vu_r2",
    "SELECT typacl FROM pg_type WHERE typname = 'vu_feeling'",
    // A type's default privileges: ALTER DEFAULT PRIVILEGES … ON TYPES.
    "ALTER DEFAULT PRIVILEGES REVOKE USAGE ON TYPES FROM PUBLIC",
    "CREATE TYPE vu_o AS ENUM ()",
    "SELECT typname, typacl FROM pg_type WHERE typname IN ('vu_o', '_vu_o') ORDER BY 1",
    "ALTER DEFAULT PRIVILEGES GRANT USAGE ON TYPES TO PUBLIC",
    "DROP TYPE vu_o",
    // Relations' row types share the types' names.
    "CREATE TABLE vu_feeling (a int)",
    "CREATE VIEW vu_feeling AS SELECT 1 AS a",
    "CREATE TABLE vu_t (a int)",
    "CREATE VIEW vu_v AS SELECT 1 AS a",
    "CREATE TYPE vu_t AS ENUM ()",
    "CREATE TYPE vu_v AS ENUM ()",
    "ALTER TYPE vu_t ADD VALUE 'x'",
    "ALTER TYPE vu_t RENAME VALUE 'x' TO 'y'",
    "ALTER TYPE vu_t RENAME TO vu_x",
    "ALTER TYPE vu_v RENAME TO vu_x",
    "ALTER TYPE vu_t OWNER TO postgres",
    "ALTER TYPE vu_t SET SCHEMA public",
    "ALTER TYPE vu_feeling RENAME TO vu_t",
    "ALTER TABLE vu_t RENAME TO vu_feeling",
    "ALTER VIEW vu_v RENAME TO vu_feeling",
    "DROP TYPE vu_t",
    "DROP TYPE vu_v",
    // An array's name is given up to a new type or relation (moveArrayTypeName).
    "CREATE TYPE _vu_e AS ENUM ('q')",
    "ALTER TYPE vu_e2 RENAME TO _vu_feeling",
    "ALTER TYPE _vu_feeling RENAME TO vu_e2",
    TYPES,
    // regtype, format_type and the like.
    "SELECT 'vu_feeling'::regtype, 'vu_feeling[]'::regtype, '_vu_feeling'::regtype, \
     '__vu_e'::regtype, '\"Vu Odd\"'::regtype, '\"Vu Odd\"[]'::regtype, \
     'public.vu_feeling'::regtype",
    "SELECT to_regtype('vu_feeling'), to_regtype('_vu_feeling'), to_regtype('nosuch')",
    "SELECT format_type('vu_feeling'::regtype, NULL), format_type('_vu_feeling'::regtype, -1), \
     format_type('\"Vu Odd\"'::regtype, NULL)",
    "SELECT 'nosuch'::regtype",
    "SELECT has_type_privilege('vu_feeling', 'USAGE'), has_type_privilege('vu_feeling[]', 'usage'), \
     has_type_privilege('int4', 'USAGE'), has_type_privilege('postgres', 'vu_feeling', 'USAGE')",
    "SELECT has_type_privilege('nosuch', 'USAGE')",
    "SELECT has_type_privilege('vu_feeling', 'SELECT')",
    "SELECT has_type_privilege('vu_feeling'::regtype::oid, 'USAGE'), \
     has_type_privilege(999999::oid, 'USAGE')",
    DT_PLUS,
    // DROP TYPE: all names or none.
    "DROP TYPE _vu_feeling",
    "DROP TYPE int4",
    "DROP TYPE integer",
    "DROP TYPE pg_catalog.int4",
    "DROP TYPE pg_catalog.vu_feeling",
    "DROP TYPE nosuch",
    "DROP TYPE nosuch.vu_x",
    "DROP TYPE IF EXISTS nosuch, nosuch.vu_x, nosuch",
    "DROP TYPE vu_e2, nosuch",
    "SELECT count(*) FROM pg_type WHERE typname = 'vu_e2'",
    "DROP TYPE vu_e2, vu_e2, \"Vu Odd\"",
    "SELECT count(*) FROM pg_type WHERE typname IN ('vu_e2', '_vu_e2', 'Vu Odd', '_Vu Odd')",
    // After "Vu Odd" goes: \dT sorts format_type's text, which strata compares bytewise.
    DT,
    // Type DDL in blocks: seen by the block's statements, undone by ROLLBACK.
    "BEGIN",
    "CREATE TYPE vu_b AS ENUM ('a')",
    "ALTER TYPE vu_b ADD VALUE 'b'",
    "ALTER TYPE vu_feeling ADD VALUE 'blocky'",
    LABELS,
    "ROLLBACK",
    LABELS,
    "BEGIN",
    "DROP TYPE vu_q",
    "CREATE TYPE vu_q AS ENUM ('again')",
    "COMMIT",
    LABELS,
];

/// Postgres's 23505 names the new type's oid, strata's and Postgres's apart.
fn without_oids(answer: String) -> String {
    match answer.find("(enumtypid, enumlabel)=(") {
        Some(at) => {
            let start = at + "(enumtypid, enumlabel)=(".len();
            let end = start + answer[start..].find(',').unwrap_or(0);
            format!("{}OID{}", &answer[..start], &answer[end..])
        }
        None => answer,
    }
}

/// The script's answers on the server at `dsn`.
async fn transcript(dsn: &str) -> Result<Vec<String>> {
    let (client, notices) = connect_noticed(dsn).await?;
    for sql in CLEANUP {
        let _ = client.simple_query(sql).await;
    }
    notices.lock().expect("notices").clear();
    let mut out = Vec::new();
    for sql in SCRIPT {
        let answered = without_oids(answer(&client, &notices, sql).await);
        out.push(format!("{sql}\n  {answered}"));
    }
    for sql in CLEANUP {
        let _ = client.simple_query(sql).await;
    }
    Ok(out)
}

/// What strata does with a type on the leaves, and refuses of what Postgres does.
async fn strata_only() -> Result<String> {
    let agg = connect(&aggregator()?).await?;
    let leaves = connect_leaves().await?;
    for sql in CLEANUP {
        let _ = agg.simple_query(sql).await;
    }
    exec(&agg, "CREATE TYPE vu_n AS ENUM ('a', 'b')").await?;
    exec(&agg, "ALTER TYPE vu_n ADD VALUE 'c' BEFORE 'a'").await?;
    exec(&agg, "ALTER TYPE vu_n RENAME VALUE 'b' TO 'bee'").await?;
    exec(&agg, "ALTER TYPE vu_n RENAME TO vu_x").await?;
    let oid = scalar(&agg, "SELECT 'vu_x'::regtype::oid").await?;
    // Every partition schema has it, a domain over text under the name renames keep: its labels
    // live in meta alone, the leaves holding order keys (enums.rs).
    let mut partitions = 0;
    for leaf in &leaves {
        let domains = column(
            leaf,
            &format!(
                "SELECT n.nspname || ':' || t.typtype::text || ':' || t.typbasetype::regtype::text || \
                 ':' || (SELECT count(*) FROM pg_enum e WHERE e.enumtypid = t.oid) \
                 FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace \
                 WHERE t.typname = 'enum {oid}'"
            ),
        )
        .await?;
        for row in &domains {
            ensure!(row.ends_with(":d:text:0"), "a leaf's type: {row}");
        }
        partitions += domains.len();
    }
    let meta = connect(&meta()?).await?;
    let expected: usize = parse(&scalar(&meta, "SELECT count(*) FROM strata_partitions").await?)?;
    ensure!(
        partitions == expected,
        "{partitions} partition schemas have the type, of {expected}"
    );
    // Order keys, which a type's values will be stored as, rise as the labels' order does
    // however many are added where: before the first, after the last, and again and again next
    // to the same neighbors.
    exec(&agg, "CREATE TYPE vu_k AS ENUM ('m1', 'm2', 'm3')").await?;
    let mut order = vec!["m1".to_owned(), "m2".to_owned(), "m3".to_owned()];
    for i in 0..40 {
        let label = format!("k{i}");
        let (at, place) = match i % 4 {
            0 => (0, format!("BEFORE '{}'", order[0])),
            1 => (order.len(), format!("AFTER '{}'", order[order.len() - 1])),
            2 => (
                order.iter().position(|l| l == "m2").expect("m2"),
                "BEFORE 'm2'".to_owned(),
            ),
            _ => (
                order.iter().position(|l| l == "m1").expect("m1") + 1,
                "AFTER 'm1'".to_owned(),
            ),
        };
        exec(
            &agg,
            &format!("ALTER TYPE vu_k ADD VALUE '{label}' {place}"),
        )
        .await?;
        order.insert(at, label);
    }
    let keyed = rows(
        &meta,
        "SELECT l.label, l.key FROM strata_enum_labels l JOIN strata_types t ON t.oid = l.type_oid \
         WHERE t.name = 'vu_k' ORDER BY l.sortorder",
    )
    .await?;
    let labels: Vec<&str> = keyed.iter().map(|r| r[0].as_str()).collect();
    ensure!(
        labels == order,
        "vu_k's labels in sortorder: {labels:?}, want {order:?}"
    );
    for pair in keyed.windows(2) {
        ensure!(
            pair[0][1].as_bytes() < pair[1][1].as_bytes() && !pair[1][1].ends_with('0'),
            "the order keys of {} and {}: {} and {}",
            pair[0][0],
            pair[1][0],
            pair[0][1],
            pair[1][1]
        );
    }
    exec(&agg, "DROP TYPE vu_k, vu_x").await?;
    for leaf in &leaves {
        let left = scalar(
            leaf,
            &format!("SELECT count(*) FROM pg_type WHERE typname = 'enum {oid}'"),
        )
        .await?;
        ensure!(left == "0", "DROP TYPE left {left} on a leaf");
    }
    // Types live in public, and are named apart from pg_catalog's; no range or shell types.
    for (sql, expected) in [
        ("CREATE TYPE int4 AS ENUM ()", "0A000"),
        ("CREATE TYPE pg_catalog.vu_x AS ENUM ()", "0A000"),
        ("CREATE TYPE information_schema.vu_x AS ENUM ()", "0A000"),
        ("CREATE TYPE vu_x AS RANGE (subtype = int4)", "0A000"),
        ("CREATE TYPE vu_x", "0A000"),
        ("GRANT USAGE ON TYPE int4 TO PUBLIC", "0A000"),
    ] {
        refused_code(&agg, sql, expected).await?;
    }
    exec(&agg, "CREATE TYPE vu_x AS ENUM ()").await?;
    let moved = refused_code(&agg, "ALTER TYPE vu_x SET SCHEMA pg_catalog", "0A000").await;
    let renamed = refused_code(&agg, "ALTER TYPE vu_x RENAME TO int4", "0A000").await;
    // A CHECK of a domain over an enum would see the leaves' keys.
    let checked = refused_code(
        &agg,
        "CREATE DOMAIN vu_d AS vu_x CHECK (VALUE IS NOT NULL)",
        "0A000",
    )
    .await;
    exec(&agg, "CREATE DOMAIN vu_d AS vu_x").await?;
    let added = refused_code(
        &agg,
        "ALTER DOMAIN vu_d ADD CHECK (VALUE IS NOT NULL)",
        "0A000",
    )
    .await;
    exec(&agg, "DROP DOMAIN vu_d").await?;
    exec(&agg, "DROP TYPE vu_x").await?;
    moved?;
    renamed?;
    checked?;
    added?;
    Ok(format!("{partitions} partition schemas"))
}

/// `sql` refused with SQLSTATE `code`.
async fn refused_code(client: &Client, sql: &str, code: &str) -> Result<()> {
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
        let strata = transcript(&aggregator()?).await?;
        let postgres = transcript(&meta()?).await?;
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
        "user-defined types as Postgres has them: CREATE, ALTER and DROP TYPE of enums, their \
         errors and NOTICEs; pg_type, pg_enum, enumsortorder renumbered; regtype, format_type, \
         has_type_privilege, \\dT; names shared with relations and arrays; DDL in blocks",
        result,
    );
    report.detail(
        "user-defined types on the leaves: every partition schema has each, as meta orders its \
         labels; what strata refuses",
        strata_only().await,
    );
}
