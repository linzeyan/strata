//! Columns of the oid alias types (regclass, regtype, regproc, regnamespace, regrole, regconfig,
//! regdictionary), declared or made by CREATE TABLE AS: each script runs on strata, into a rowstore
//! and then a columnstore table, its rows in segments too, and on meta's Postgres 17, message by
//! message (copies.rs transcript): the column's type, pg_typeof, the names written and printed,
//! COPY in and out, the refusals of names that do not exist, a renamed or dropped relation's.

use anyhow::{Result, bail, ensure};
use tokio_postgres::types::Type;

use crate::common::*;
use crate::copies::{Step, step, transcript};
use crate::enums::Raw;
use crate::sql::Ctx;

/// The schema the scripts run in on Postgres; strata's tables are public's.
const SCHEMA: &str = "reg_columns";

const KINDS: &str = "a regclass, b regtype, c regproc, d regnamespace, e regrole, f regconfig, \
                     g regdictionary";

/// Binary COPY of (n int4, a regclass, b regtype): 1259 and 23, the oids as oidsend writes them.
fn binary_rows() -> Vec<u8> {
    let mut data = b"PGCOPY\n\xff\r\n\0".to_vec();
    data.extend(0i32.to_be_bytes());
    data.extend(0i32.to_be_bytes());
    data.extend(3i16.to_be_bytes());
    for value in [20i32, 1259, 23] {
        data.extend(4i32.to_be_bytes());
        data.extend(value.to_be_bytes());
    }
    data.extend((-1i16).to_be_bytes());
    data
}

fn script() -> Vec<Step> {
    vec![
        step("DROP TABLE IF EXISTS rc", b""),
        step("DROP TABLE IF EXISTS rt", b""),
        step("DROP TABLE IF EXISTS rs", b""),
        step("DROP TABLE IF EXISTS rs2", b""),
        step("DROP TABLE IF EXISTS rh", b""),
        step("CREATE TABLE rs (x int)", b""),
        step(&format!("CREATE TABLE rc (n int, {KINDS}){{with}}"), b""),
        // Names, the oids they are, 0 (`-`), oids of nothing, NULL.
        step(
            "INSERT INTO rc VALUES (1, 'pg_class', 'int4', 'now', 'pg_catalog', 'postgres', \
             'english', 'simple')",
            b"",
        ),
        step(
            "INSERT INTO rc VALUES (2, 1259, 23, 1299, 11, 10, 0, 0)",
            b"",
        ),
        step("INSERT INTO rc VALUES (3, 0, 0, 0, 0, 0, 0, 0)", b""),
        step(
            "INSERT INTO rc VALUES (4, 999999, 999999, 999999, 999999, 999999, 999999, 999999)",
            b"",
        ),
        step("INSERT INTO rc (n) VALUES (5)", b""),
        step("INSERT INTO rc (n, a) VALUES (6, 'rs')", b""),
        // A text's assignment to regclass only (text_regclass); an integer's, the oid's.
        step("INSERT INTO rc (n, a) SELECT 7, 'pg_type'::varchar", b""),
        step("INSERT INTO rc (n, b) SELECT 10, 'text'::text", b""),
        step("INSERT INTO rc (n, d) VALUES (10, 'public'::varchar)", b""),
        step(
            "INSERT INTO rc (n, a, b) SELECT 8, 1259::int8, 25::int2",
            b"",
        ),
        step(
            "INSERT INTO rc (n, a, b) VALUES (9, 'pg_class'::regclass, 'bool'::regtype)",
            b"",
        ),
        // Each type's refusal of a name that does not exist.
        step("INSERT INTO rc (n, a) VALUES (10, 'nope')", b""),
        step("INSERT INTO rc (n, b) VALUES (10, 'nope')", b""),
        step("INSERT INTO rc (n, c) VALUES (10, 'nope')", b""),
        step("INSERT INTO rc (n, d) VALUES (10, 'nope')", b""),
        step("INSERT INTO rc (n, e) VALUES (10, 'nope')", b""),
        step("INSERT INTO rc (n, f) VALUES (10, 'nope')", b""),
        step("INSERT INTO rc (n, g) VALUES (10, 'nope')", b""),
        step("INSERT INTO rc (n, a) VALUES (10, true)", b""),
        step(
            "COPY rc FROM STDIN",
            b"11\tpg_type\tint8\tnow\tpublic\tpostgres\tsimple\tsimple\n\
              12\t1259\t23\t1299\t11\t10\t\\N\t\\N\n\
              13\t-\t-\t-\t-\t-\t-\t-\n\
              14\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\n",
        ),
        step(
            "COPY rc (n, a) FROM STDIN (FORMAT csv)",
            b"15,rs\n16,\"pg_class\"\n",
        ),
        step(
            "COPY rc (n, a, b) FROM STDIN (FORMAT binary)",
            &binary_rows(),
        ),
        step("COPY rc (n, b) FROM STDIN", b"17\tint4\n18\tnope\n"),
        step("COPY rc (n, c) FROM STDIN", b"18\tnope\n"),
        // regclassin's digits, `-` and names; text_regclass's names only; an integer's bits.
        step("CREATE TABLE rh (n int, a regclass){with}", b""),
        step(
            "INSERT INTO rh VALUES (1, '1259'), (2, ' pg_type '), (3, '-'), (4, 4294967295), \
             (5, '4294967295'), (6, -1)",
            b"",
        ),
        step("INSERT INTO rh VALUES (7, '-1')", b""),
        step("INSERT INTO rh VALUES (7, 4294967296)", b""),
        step("INSERT INTO rh VALUES (7, '4294967296')", b""),
        step("INSERT INTO rh VALUES (7, '1259'::text)", b""),
        step(
            "UPDATE rh SET a = 'pg_proc' WHERE n = 1 RETURNING n, a",
            b"",
        ),
        // UPDATE's string literal by regclassin too, refused at it; a parameter's text by
        // text_regclass, refused nowhere, as has_table_privilege's text is.
        step("UPDATE rh SET a = '1259' WHERE n = 5 RETURNING n, a", b""),
        step("UPDATE rh SET a = '-' WHERE n = 6", b""),
        step("UPDATE rh SET a = '-1' WHERE n = 6", b""),
        step("UPDATE rh SET a = '4294967296' WHERE n = 6", b""),
        step("UPDATE rh SET a = 'nope' WHERE n = 6", b""),
        step("PREPARE rhi(text) AS INSERT INTO rh VALUES (8, $1)", b""),
        step("EXECUTE rhi('pg_namespace')", b""),
        step("EXECUTE rhi('nope')", b""),
        step("DEALLOCATE rhi", b""),
        step("SELECT has_table_privilege('nope', 'SELECT')", b""),
        step("SELECT has_table_privilege('1259', 'SELECT')", b""),
        step("SELECT pg_relation_size('nope')", b""),
        step(
            "DELETE FROM rh WHERE a = 'pg_type'::regclass RETURNING n, a",
            b"",
        ),
        step("flush rh", b""),
        step("SELECT n, a, a::oid FROM rh ORDER BY n", b""),
        step("DROP TABLE rh", b""),
        step("flush rc", b""),
        step("SELECT * FROM rc ORDER BY n", b""),
        step(
            "SELECT pg_typeof(a), pg_typeof(b), pg_typeof(c), pg_typeof(d), pg_typeof(e), \
             pg_typeof(f), pg_typeof(g) FROM rc WHERE n = 1",
            b"",
        ),
        step(
            "SELECT a::text, b::text, c::text, d::text, e::text, f::text, g::text, a::oid, \
             b::oid FROM rc WHERE n = 1",
            b"",
        ),
        step(
            "SELECT n FROM rc WHERE a = 'pg_class'::regclass ORDER BY n",
            b"",
        ),
        step("SELECT n FROM rc WHERE b = 'int4'::regtype ORDER BY n", b""),
        step("SELECT a, count(*) FROM rc GROUP BY a ORDER BY a", b""),
        step("SELECT n, a FROM rc ORDER BY a, n", b""),
        step("UPDATE rc SET a = 'pg_type', b = 'text' WHERE n = 1", b""),
        step("UPDATE rc SET c = 'nope' WHERE n = 1", b""),
        step("SELECT n, a, b FROM rc WHERE n < 3 ORDER BY n", b""),
        step("COPY (SELECT * FROM rc ORDER BY n) TO STDOUT", b""),
        step(
            "COPY (SELECT * FROM rc ORDER BY n) TO STDOUT (FORMAT csv)",
            b"",
        ),
        // A relation's oid prints its name now; once it is dropped, its number.
        step("ALTER TABLE rs RENAME TO rs2", b""),
        step("SELECT n, a FROM rc WHERE n IN (6, 15) ORDER BY n", b""),
        step("DROP TABLE rs2", b""),
        step(
            "SELECT n, a::text ~ '^[0-9]+$', a::oid > 16384 FROM rc WHERE n IN (6, 15) \
             ORDER BY n",
            b"",
        ),
        step("DELETE FROM rc WHERE a = 'pg_type'::regclass", b""),
        step("SELECT count(*) FROM rc", b""),
        // CREATE TABLE AS keeps the type of each value, pg_typeof's a regtype.
        step(
            "CREATE TABLE rt{with} AS SELECT 'pg_class'::regclass AS a, 'int4'::regtype AS b, \
             'now'::regproc AS c, 'public'::regnamespace AS d, 'postgres'::regrole AS e, \
             'english'::regconfig AS f, 'simple'::regdictionary AS g, pg_typeof(1) AS t",
            b"",
        ),
        step("INSERT INTO rt SELECT * FROM rt", b""),
        step("flush rt", b""),
        step("SELECT * FROM rt", b""),
        step(
            "SELECT pg_typeof(a), pg_typeof(b), pg_typeof(c), pg_typeof(d), pg_typeof(e), \
             pg_typeof(f), pg_typeof(g), pg_typeof(t) FROM rt LIMIT 1",
            b"",
        ),
        step(
            "SELECT attname, format_type(atttypid, atttypmod), atttypid FROM pg_attribute \
             WHERE attrelid = 'rt'::regclass AND attnum > 0 ORDER BY attnum",
            b"",
        ),
        step(
            "SELECT column_name, data_type, udt_name FROM information_schema.columns \
             WHERE table_name = 'rt' ORDER BY ordinal_position",
            b"",
        ),
        step("DROP TABLE rt", b""),
        step("DROP TABLE rc", b""),
    ]
}

pub(crate) async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    ctx.meta
        .batch_execute(&format!(
            "DROP SCHEMA IF EXISTS {SCHEMA} CASCADE; CREATE SCHEMA {SCHEMA}"
        ))
        .await?;
    report.check(
        "columns of oid alias types, declared and by CREATE TABLE AS, rowstore and columnstore, \
         segments too: their type, pg_typeof, names written by INSERT, UPDATE and COPY (text, \
         csv, binary) and printed, each type's refusal of an unknown name, a renamed relation's \
         new name and a dropped one's number, as Postgres has them",
        alike(&script()).await,
    );
    report.check(
        "an oid alias type's column: the binary format's types and a regtype's oid as \
         Postgres sends them",
        described().await,
    );
    let _ = ctx
        .meta
        .batch_execute(&format!("DROP SCHEMA {SCHEMA} CASCADE"))
        .await;
    Ok(())
}

/// `script` on strata into a rowstore and a columnstore, and on Postgres: the first statement
/// that answers otherwise, with both answers.
async fn alike(script: &[Step]) -> Result<()> {
    let options = format!("-c search_path={SCHEMA}");
    let postgres = transcript(&meta()?, &[("options", &options)], script, "").await?;
    for with in ["", " WITH (storage = 'columnstore')"] {
        let strata = transcript(&aggregator()?, &[], script, with).await?;
        if let Some(i) =
            (0..strata.len().max(postgres.len())).find(|&i| strata.get(i) != postgres.get(i))
        {
            let from = strata[..i.min(strata.len())]
                .iter()
                .rposition(|l| l.starts_with("> "))
                .unwrap_or(0);
            let shown = |t: &[String]| t[from.min(t.len())..(i + 1).min(t.len())].join("\n    ");
            bail!(
                "{}:\n  strata:\n    {}\n  Postgres:\n    {}",
                if with.is_empty() {
                    "rowstore"
                } else {
                    "columnstore"
                },
                shown(&strata),
                shown(&postgres)
            );
        }
    }
    Ok(())
}

/// The prepared query's column types, and its regtype in binary.
async fn described() -> Result<()> {
    let strata = connect(&aggregator()?).await?;
    let postgres = connect(&meta()?).await?;
    exec(&postgres, &format!("SET search_path = {SCHEMA}")).await?;
    let mut seen = Vec::new();
    for client in [&strata, &postgres] {
        exec(client, &format!("CREATE TABLE rd (n int, {KINDS})")).await?;
        exec(
            client,
            "INSERT INTO rd VALUES (1, 'pg_class', 'int4', 'now', 'pg_catalog', 'postgres', \
             'english', 'simple')",
        )
        .await?;
        let statement = client.prepare("SELECT a, b, c, d, e, f, g FROM rd").await?;
        let types: Vec<Type> = statement
            .columns()
            .iter()
            .map(|c| c.type_().clone())
            .collect();
        let row = client.query_one(&statement, &[]).await?;
        let regtype: Raw = row.get(1);
        seen.push((types, regtype.0));
        exec(client, "DROP TABLE rd").await?;
    }
    ensure!(
        seen[0] == seen[1],
        "strata {:?}\n  Postgres {:?}",
        seen[0],
        seen[1]
    );
    Ok(())
}
