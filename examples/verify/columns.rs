//! Column privileges (design.md D84), part of T4: the script runs on strata and on meta's Postgres
//! and must answer alike, statement by statement: GRANT and REVOKE of columns with their checks
//! and warnings (a table's REVOKE going through its system columns too), attacl,
//! has_column_privilege and has_any_column_privilege; statements a role runs on what it holds of
//! some columns only, as ExecCheckOneRelPerms falls back to them (what a statement reads, gives
//! and sets, a whole row, EXCLUDED, a view and its base); and DROP ROLE, DROP OWNED, OWNER TO,
//! RENAME and DROP COLUMN of the columns' grants.

use std::time::Duration;

use anyhow::Result;
use tokio_postgres::Client;

use crate::common::*;
use crate::roles::{answer, connect_noticed};

/// The relations and roles the script makes, all `vk`-prefixed.
const CLEANUP: &[&str] = &[
    "DROP VIEW IF EXISTS vk_v, vk_u",
    "DROP TABLE IF EXISTS vk_t, vk_w",
    "DROP OWNED BY vk_a, vk_b, vk_c",
    "DROP ROLE IF EXISTS vk_a, vk_b, vk_c",
];

const T: &str = "SELECT attname, attacl FROM pg_attribute WHERE attrelid = 'vk_t'::regclass \
                 AND attnum > 0 AND NOT attisdropped ORDER BY attnum";
const V: &str = "SELECT attname, attacl FROM pg_attribute WHERE attrelid = 'vk_v'::regclass \
                 AND attnum > 0 ORDER BY attnum";
const W: &str = "SELECT attname, attacl FROM pg_attribute WHERE attrelid = 'vk_w'::regclass \
                 AND attnum > 0 ORDER BY attnum";
/// psql's `\dp vk*`, as `transcript` writes it out.
const DP: &str = "\\dp";
const CLASSES: &str = "SELECT relname, pg_get_userbyid(relowner), relacl FROM pg_class \
                       WHERE relname LIKE 'vk\\_%' ORDER BY 1";

const SCRIPT: &[&str] = &[
    "CREATE ROLE vk_a",
    "CREATE ROLE vk_b",
    "CREATE ROLE vk_c",
    "CREATE TABLE vk_t (id int PRIMARY KEY, a int, b text, c int)",
    "INSERT INTO vk_t VALUES (1, 10, 'x', 100)",
    "CREATE VIEW vk_v AS SELECT id, a, b FROM vk_t",
    // GRANT of columns: their own ACLs, none of the table's.
    "GRANT SELECT (id, a), UPDATE (a), INSERT (id, a), REFERENCES (id) ON vk_t TO vk_a",
    "GRANT SELECT (b) ON vk_t TO vk_a WITH GRANT OPTION",
    CLASSES,
    T,
    "GRANT DELETE (a) ON vk_t TO vk_a",
    "GRANT TRUNCATE (a), SELECT ON vk_t TO vk_a",
    "GRANT SELECT (nosuch) ON vk_t TO vk_a",
    "GRANT SELECT (\"A\") ON vk_t TO vk_a",
    "GRANT SELECT (a) ON SCHEMA public TO vk_a",
    "GRANT ALL (a) ON vk_t TO vk_b",
    T,
    DP,
    // A role that reads no column needs to read any one.
    "GRANT UPDATE (c) ON vk_t TO vk_c",
    "SET ROLE vk_c",
    "SELECT count(*) FROM vk_t",
    "UPDATE vk_t SET c = 100",
    "RESET ROLE",
    "REVOKE UPDATE (c) ON vk_t FROM vk_c",
    // What vk_a runs: the table's ACL gives it nothing, its columns' some.
    "SET ROLE vk_a",
    "SELECT id, a FROM vk_t ORDER BY id",
    "SELECT * FROM vk_t",
    "SELECT count(*) FROM vk_t",
    "SELECT 1 FROM vk_t",
    "SELECT c FROM vk_t",
    "SELECT id FROM vk_t WHERE c = 1",
    "SELECT vk_t FROM vk_t",
    "SELECT count(t) FROM vk_t t",
    "SELECT row_to_json(t.*) FROM vk_t t",
    "SELECT t.* FROM vk_t t",
    "SELECT t.id FROM vk_t t JOIN vk_t u ON t.id = u.id",
    "SELECT t.id FROM vk_t t JOIN vk_t u USING (id)",
    "SELECT t.id FROM vk_t t JOIN vk_t u USING (c)",
    "SELECT id FROM vk_t NATURAL JOIN vk_v",
    "SELECT 1 FROM vk_t NATURAL JOIN (SELECT 1 AS c) s",
    "SELECT x.p FROM vk_t AS x (p, q, r, s) ORDER BY 1",
    "SELECT x.s FROM vk_t AS x (p, q, r, s)",
    "SELECT x.q FROM vk_t AS x (p, q, r, s)",
    "SELECT p FROM (SELECT id AS p FROM vk_t) s ORDER BY 1",
    "SELECT * FROM (SELECT c FROM vk_t) s",
    "WITH w AS (SELECT a FROM vk_t) SELECT * FROM w ORDER BY 1",
    "SELECT id FROM vk_t WHERE id IN (SELECT id FROM vk_t WHERE c > 0)",
    "SELECT id FROM vk_t ORDER BY id FOR UPDATE",
    "UPDATE vk_t SET a = 11",
    "UPDATE vk_t SET a = 12 WHERE id = 1",
    "UPDATE vk_t SET a = 13 WHERE c = 1",
    "UPDATE vk_t SET b = 'y'",
    "UPDATE vk_t SET a = a + 1 RETURNING id, a",
    "UPDATE vk_t SET a = 1 RETURNING *",
    "INSERT INTO vk_t (id, a) VALUES (2, 20)",
    "INSERT INTO vk_t VALUES (3, 30)",
    "INSERT INTO vk_t VALUES (4, 40, 'z')",
    "INSERT INTO vk_t (id, b) VALUES (4, 'z')",
    "INSERT INTO vk_t (id, a) SELECT id + 10, a FROM vk_t WHERE id = 1",
    "INSERT INTO vk_t SELECT id + 30, a, b FROM vk_t WHERE id = 1",
    "INSERT INTO vk_t (id, a) VALUES (5, 50) RETURNING id",
    "INSERT INTO vk_t (id, a) VALUES (6, 60) RETURNING c",
    "INSERT INTO vk_t (id, a) VALUES (2, 21) ON CONFLICT (id) DO UPDATE SET a = excluded.a",
    "INSERT INTO vk_t (id, a) VALUES (2, 21) ON CONFLICT (id) DO NOTHING",
    "INSERT INTO vk_t (id, a) VALUES (2, 21) ON CONFLICT ON CONSTRAINT vk_t_pkey DO NOTHING",
    "INSERT INTO vk_t (id, a) VALUES (2, 22) ON CONFLICT (id) DO UPDATE SET a = vk_t.c",
    "INSERT INTO vk_t (id, a) VALUES (2, 22) ON CONFLICT (id) DO UPDATE SET a = 5 \
     WHERE excluded.c > 1",
    "DELETE FROM vk_t WHERE id = 5",
    // COPY reads or gives its list's columns, every column without one.
    "COPY vk_t TO STDOUT",
    "COPY vk_t (id, a) TO STDOUT",
    "COPY vk_t (id, c) TO STDOUT",
    "COPY vk_t FROM STDIN",
    "COPY vk_t (id, a) FROM STDIN",
    "COPY vk_t (id, b) FROM STDIN",
    "SELECT has_table_privilege('vk_t', 'SELECT'), has_column_privilege('vk_t', 'a', 'SELECT'), \
     has_column_privilege('vk_t', 'c', 'SELECT'), has_any_column_privilege('vk_t', 'SELECT'), \
     has_any_column_privilege('vk_t', 'INSERT'), has_any_column_privilege('vk_v', 'SELECT')",
    "SELECT has_any_column_privilege('vk_t', 'DELETE')",
    "SELECT has_column_privilege('vk_a', 'vk_t', 'a', 'UPDATE'), \
     has_column_privilege('vk_t', 2::int2, 'UPDATE'), \
     has_column_privilege('vk_t', 3::int2, 'UPDATE'), \
     has_column_privilege('vk_t', 99::int2, 'SELECT'), \
     has_column_privilege('vk_t'::regclass, 'b', 'SELECT WITH GRANT OPTION'), \
     has_column_privilege('vk_t', 'ctid', 'SELECT'), \
     has_column_privilege(99999, 'a', 'SELECT')",
    "SELECT has_column_privilege('vk_t', 'nosuch', 'SELECT')",
    "SELECT has_column_privilege('vk_v', 'ctid', 'SELECT')",
    "SELECT has_column_privilege('vk_t', 'a', 'DELETE')",
    "SELECT has_column_privilege('pg_class', 'relname', 'SELECT'), \
     has_column_privilege('vk_c', 'pg_class', 'relacl', 'UPDATE')",
    // vk_a grants what it holds the option of, and warns of the rest.
    "GRANT SELECT (b) ON vk_t TO vk_b",
    "GRANT SELECT (a) ON vk_t TO vk_b",
    "GRANT SELECT (a, b) ON vk_t TO vk_b",
    "GRANT SELECT (id) ON vk_v TO vk_b",
    "RESET ROLE",
    T,
    "DROP ROLE vk_a",
    // A REVOKE of the table's takes the same of every column.
    "REVOKE SELECT ON vk_t FROM vk_a CASCADE",
    T,
    "REVOKE ALL ON vk_t FROM vk_a",
    T,
    // vk_a again: what it inserts and sets, and what it reads of EXCLUDED.
    "GRANT INSERT (id, a), UPDATE (a), SELECT (id) ON vk_t TO vk_a",
    "SET ROLE vk_a",
    "INSERT INTO vk_t (id, a) VALUES (2, 21) ON CONFLICT (id) DO UPDATE SET a = excluded.a",
    "INSERT INTO vk_t (id, a) VALUES (2, 21) ON CONFLICT (id) DO UPDATE SET a = 5",
    "INSERT INTO vk_t (id, a) VALUES (2, 21) ON CONFLICT (id) DO UPDATE SET a = 5 \
     WHERE excluded.a > 1",
    "INSERT INTO vk_t (id, a) VALUES (2, 21) ON CONFLICT (id) DO UPDATE SET a = 5 \
     WHERE vk_t.a > 1",
    "INSERT INTO vk_t (id, a) VALUES (2, 21) ON CONFLICT ON CONSTRAINT vk_t_pkey \
     DO UPDATE SET a = 6",
    "UPDATE vk_t SET a = 1 WHERE id = 1",
    "SELECT count(a) FROM vk_t",
    "SELECT count(id) FROM vk_t",
    "SELECT has_table_privilege('vk_t', 'INSERT'), has_column_privilege('vk_t', 'a', 'INSERT'), \
     has_column_privilege('vk_t', 'c', 'INSERT'), \
     has_any_column_privilege('vk_t', 'UPDATE, REFERENCES')",
    "RESET ROLE",
    // The arbiter's columns are read, a constraint's too.
    "REVOKE INSERT (id, a), UPDATE (a), SELECT (id) ON vk_t FROM vk_a",
    "GRANT SELECT (a), INSERT (id, a) ON vk_t TO vk_a",
    "SET ROLE vk_a",
    "INSERT INTO vk_t (id, a) VALUES (2, 21) ON CONFLICT (id) DO NOTHING",
    "INSERT INTO vk_t (id, a) VALUES (2, 21) ON CONFLICT ON CONSTRAINT vk_t_pkey DO NOTHING",
    "INSERT INTO vk_t (id, a) VALUES (2, 21) ON CONFLICT DO NOTHING",
    "RESET ROLE",
    "REVOKE SELECT (a), INSERT (id, a) ON vk_t FROM vk_a",
    // Grants of columns made with the table's grant option: a REVOKE of it leaves them.
    "GRANT SELECT ON vk_t TO vk_b WITH GRANT OPTION",
    "SET ROLE vk_b",
    "GRANT SELECT (a, b) ON vk_t TO vk_c",
    "GRANT UPDATE (a) ON vk_t TO vk_c",
    "GRANT SELECT (a) ON vk_v TO vk_c",
    "RESET ROLE",
    T,
    "GRANT SELECT (a) ON vk_v TO vk_c",
    "GRANT UPDATE (a) ON vk_v TO vk_c",
    V,
    DP,
    // An updatable view's columns are its base's, of another name, to the view's owner.
    "CREATE VIEW vk_u AS SELECT a AS ua FROM vk_t",
    "ALTER VIEW vk_u OWNER TO vk_b",
    "GRANT SELECT (ua), UPDATE (ua) ON vk_u TO vk_c",
    "SET ROLE vk_c",
    "SELECT a FROM vk_v ORDER BY 1",
    "SELECT b FROM vk_v",
    "SELECT a, b FROM vk_t ORDER BY 1, 2",
    "UPDATE vk_v SET a = 3 WHERE a = 4",
    "UPDATE vk_u SET ua = 9 WHERE ua = 99",
    "SELECT ua FROM vk_u WHERE ua = 99",
    "UPDATE vk_v SET b = 'q'",
    "INSERT INTO vk_v (a) VALUES (1)",
    "RESET ROLE",
    "REVOKE SELECT ON vk_t FROM vk_b",
    T,
    CLASSES,
    "GRANT SELECT (b) ON vk_t TO vk_c",
    // DROP OWNED revokes as the current user: vk_b's grants on vk_t stay.
    "SET ROLE vk_a",
    "DROP OWNED BY vk_c",
    "RESET ROLE",
    "DROP OWNED BY vk_c",
    T,
    V,
    // A column renamed keeps its grants, one dropped loses them; OWNER TO rewrites them.
    "GRANT SELECT (c), UPDATE (b) ON vk_t TO vk_a",
    "ALTER TABLE vk_t RENAME COLUMN a TO aa",
    "ALTER TABLE vk_t DROP COLUMN c",
    "ALTER TABLE vk_t ADD COLUMN c int",
    "ALTER TABLE vk_t OWNER TO vk_b",
    T,
    CLASSES,
    "SELECT has_column_privilege('vk_a', 'vk_t', 'c', 'SELECT'), \
     has_column_privilege('vk_a', 'vk_t', 'b', 'UPDATE')",
    "REASSIGN OWNED BY vk_b TO postgres",
    "ALTER TABLE vk_t RENAME COLUMN aa TO a",
    T,
    "DROP OWNED BY vk_a",
    T,
    // Grant options of columns; the system columns REVOKE goes through.
    "CREATE TABLE vk_w (id int, a int)",
    "GRANT SELECT ON vk_w TO vk_b WITH GRANT OPTION",
    "GRANT INSERT ON vk_w TO vk_b",
    "SET ROLE vk_b",
    "GRANT SELECT ON vk_w TO vk_c",
    "GRANT SELECT (a) ON vk_w TO vk_c",
    "REVOKE SELECT, INSERT ON vk_w FROM vk_c",
    "GRANT SELECT, INSERT (a) ON vk_w TO vk_c",
    "GRANT INSERT (a), SELECT (id) ON vk_w TO vk_c",
    "REVOKE INSERT (a) ON vk_w FROM vk_c",
    "RESET ROLE",
    W,
    "GRANT DELETE (a), SELECT ON vk_w TO vk_c",
    "GRANT SELECT (a), DELETE ON vk_w TO vk_c",
    "GRANT SELECT (a, a, id) ON vk_w TO vk_c",
    "GRANT ALL PRIVILEGES (a) ON vk_w TO vk_c WITH GRANT OPTION",
    "GRANT SELECT (ctid, xmin) ON vk_w TO vk_c",
    W,
    "SELECT has_column_privilege('vk_c', 'vk_w', 'ctid', 'SELECT'), \
     has_column_privilege('vk_c', 'vk_w', -1::int2, 'SELECT'), \
     has_column_privilege('vk_c', 'vk_w', 'cmin', 'SELECT')",
    "REVOKE GRANT OPTION FOR SELECT (a) ON vk_w FROM vk_c",
    W,
    "DROP ROLE vk_c",
    "BEGIN",
    "DROP OWNED BY vk_b",
    W,
    "ROLLBACK",
    W,
    "DROP VIEW vk_v, vk_u",
    "DROP TABLE vk_t, vk_w",
    "DROP ROLE vk_a, vk_b, vk_c",
];

/// What a COPY sent, its lines sorted (a distributed table's come in any order), or took (one
/// row, `7, 70`); or its error. On a connection of its own, as `client`'s current role:
/// tokio-postgres loses its place in the protocol after a COPY FROM refused, on Postgres too.
async fn copied(dsn: &str, client: &Client, sql: &str) -> String {
    let result: Result<String> = async {
        let role = scalar(client, "SELECT current_user").await?;
        let (client, _) = connect_noticed(dsn).await?;
        client.simple_query(&format!("SET ROLE {role}")).await?;
        if sql.ends_with("TO STDOUT") {
            let stream = client.copy_out(sql).await?;
            let pieces: Vec<bytes::Bytes> = futures::TryStreamExt::try_collect(stream).await?;
            let text = String::from_utf8_lossy(&pieces.concat()).into_owned();
            let mut lines: Vec<&str> = text.lines().collect();
            lines.sort();
            return Ok(lines.join("; "));
        }
        let sink = client.copy_in(sql).await?;
        futures::pin_mut!(sink);
        futures::SinkExt::send(&mut sink, bytes::Bytes::from_static(b"7\t70\n")).await?;
        Ok(format!("{} rows", sink.finish().await?))
    }
    .await;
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

/// The script's answers on the server at `dsn`.
async fn transcript(dsn: &str) -> Result<Vec<String>> {
    let (client, notices) = connect_noticed(dsn).await?;
    for sql in CLEANUP {
        let _ = client.simple_query(sql).await;
    }
    notices.lock().expect("notices").clear();
    let mut out = Vec::new();
    let dp = crate::privileges::DP.replace("^(vp.*)$", "^(vk.*)$");
    for &sql in SCRIPT {
        let sql = if sql == DP { dp.as_str() } else { sql };
        let answered = async {
            match sql.starts_with("COPY") {
                true => copied(dsn, &client, sql).await,
                false => answer(&client, &notices, sql).await,
            }
        };
        let answered = tokio::time::timeout(Duration::from_secs(20), answered).await;
        let Ok(answered) = answered else {
            anyhow::bail!("no answer within 20 s to {sql}");
        };
        out.push(format!("{sql}\n  {answered}"));
    }
    Ok(out)
}

pub async fn checks(report: &mut Report) {
    let result = async {
        let strata = transcript(&aggregator()?).await?;
        let postgres = transcript(&meta()?).await?;
        // Both sides refusing alike, or letting everything through, would hide the checks.
        let all = strata.join("\n");
        anyhow::ensure!(
            all.contains("SELECT id, a FROM vk_t ORDER BY id\n  ok 1|10")
                && all.contains("SELECT * FROM vk_t\n  42501 permission denied for table vk_t")
                && all.contains("SELECT vk_t FROM vk_t\n  42501")
                && all.contains("SET a = excluded.a\n  ok")
                && all.contains("SET a = excluded.a\n  42501")
                && all.contains("UPDATE vk_v SET a = 3 WHERE a = 4\n  ok")
                && all.contains("privileges for column a of table vk_t")
                && all.contains("no privileges were granted for column \"a\" of relation")
                && all.contains("COPY vk_t FROM STDIN\n  42501")
                && all.contains("COPY vk_t (id, a) FROM STDIN\n  ok 1 rows")
                && all.contains("\na:\n  vk_a=arw/postgres\n  vk_b=arwx/postgres\nb:"),
            "the script did not run as it means to:\n{all}"
        );
        let differs: Vec<String> = strata
            .iter()
            .zip(&postgres)
            .filter(|(s, p)| s != p)
            .map(|(s, p)| format!("strata:   {s}\n  Postgres: {p}"))
            .collect();
        anyhow::ensure!(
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
        "Column privileges as Postgres keeps and checks them: GRANT and REVOKE of columns, \
         attacl, has_column_privilege, the fallback to columns' grants of what a statement \
         reads, gives and sets, views, and DROP ROLE, DROP OWNED, OWNER TO, RENAME and DROP \
         COLUMN",
        result,
    );
}
