//! Privileges checked as statements run (design.md D81), part of T4: one script runs on strata and
//! on meta's Postgres as roles without the privileges, then with them, and each statement must
//! answer alike: 42501 for the same relation (a view's reads checked as its owner, a write's
//! target needing SELECT only when a column of it is read), `must be owner of …` for DDL, CREATE on
//! public, USAGE of public, pg_read_all_data and pg_write_all_data, pg_authid kept from all but
//! superusers, and TRUNCATE with its FOREIGN KEY rules, CASCADE, RESTART IDENTITY and rollback.

use anyhow::Result;

use crate::common::*;
use crate::roles::{answer, connect_noticed};

/// The relations and roles the script makes, all `va`-prefixed.
const CLEANUP: &[&str] = &[
    "DROP VIEW IF EXISTS va_pw",
    "DROP VIEW IF EXISTS va_pv",
    "DROP TABLE IF EXISTS va_c",
    "DROP TABLE IF EXISTS va_p, va_t, va_u, va_s, va_n",
    "GRANT USAGE ON SCHEMA public TO PUBLIC",
    "REVOKE ALL ON SCHEMA public FROM va_owner CASCADE",
    "REVOKE ALL ON SCHEMA public FROM va_v CASCADE",
    "DROP ROLE IF EXISTS va_owner, va_a, va_v, va_r, va_w, va_e",
];

const SCRIPT: &[&str] = &[
    "CREATE ROLE va_owner",
    "CREATE ROLE va_a",
    "CREATE ROLE va_v",
    "CREATE ROLE va_r IN ROLE pg_read_all_data",
    "CREATE ROLE va_w IN ROLE pg_write_all_data",
    "GRANT CREATE ON SCHEMA public TO va_owner, va_v",
    "SET ROLE va_owner",
    "CREATE TABLE va_t (id int PRIMARY KEY, a int, b int)",
    "CREATE TABLE va_u (x int PRIMARY KEY)",
    "CREATE TABLE va_p (id int PRIMARY KEY)",
    "CREATE TABLE va_c (p int PRIMARY KEY REFERENCES va_p)",
    "CREATE TABLE va_s (id serial PRIMARY KEY, v int)",
    "INSERT INTO va_t VALUES (1, 1, 1), (2, 2, 2)",
    "INSERT INTO va_p VALUES (1)",
    "INSERT INTO va_c VALUES (1)",
    "INSERT INTO va_s (v) VALUES (1), (2)",
    "RESET ROLE",
    "SET ROLE va_v",
    "CREATE VIEW va_pv AS SELECT id, a FROM va_t WHERE a > 0",
    "CREATE VIEW va_pw AS SELECT * FROM va_pv",
    "RESET ROLE",
    // No privileges: each relation named, and the catalogs, which all may read but pg_authid.
    "SET ROLE va_a",
    "SELECT * FROM va_t",
    "SELECT * FROM va_pv",
    "SELECT * FROM va_u, va_t",
    "SELECT * FROM va_t, va_nosuch",
    "WITH va_t AS (SELECT 1 AS one) SELECT * FROM va_t",
    "SELECT 1 FROM va_t LIMIT 0",
    "SELECT 1 WHERE EXISTS (SELECT 1 FROM va_t)",
    "EXPLAIN SELECT * FROM va_t",
    "COPY va_t TO STDOUT",
    "COPY va_t FROM STDIN",
    "COPY (SELECT * FROM va_t) TO STDOUT",
    "BEGIN",
    "DECLARE va_cur CURSOR FOR SELECT * FROM va_t",
    "ROLLBACK",
    "SELECT rolname FROM pg_authid WHERE rolname = 'va_a'",
    "SELECT relname FROM pg_class WHERE relname = 'va_t'",
    "SELECT has_table_privilege('va_t', 'SELECT')",
    "TRUNCATE va_t",
    "DROP TABLE va_t",
    "DROP TABLE IF EXISTS va_nosuch, va_t",
    "DROP TABLE va_pv",
    "DROP VIEW va_t",
    "ALTER TABLE va_t ADD COLUMN c int",
    "ALTER TABLE va_t RENAME TO va_t2",
    "CREATE INDEX va_ti ON va_t (a)",
    "DROP INDEX va_t_pkey",
    "DROP VIEW va_pv",
    "ALTER VIEW va_pv RENAME TO va_pv2",
    "CREATE TABLE va_n (x int)",
    "CREATE TABLE va_n AS SELECT 1 AS x",
    "SELECT 1 AS x INTO va_n",
    "CREATE VIEW va_n AS SELECT 1 AS x",
    "CREATE OR REPLACE VIEW va_pv AS SELECT id, a FROM va_t",
    "RESET ROLE",
    // A view's reads are its owner's: va_v may not read va_t yet.
    "GRANT SELECT ON va_pv, va_pw TO va_a",
    "SET ROLE va_a",
    "SELECT * FROM va_pv",
    "SELECT * FROM va_pw",
    "RESET ROLE",
    "GRANT SELECT ON va_t TO va_v",
    "SET ROLE va_a",
    "SELECT * FROM va_pw ORDER BY id",
    "SELECT * FROM va_pv, va_u",
    "SELECT * FROM va_pv FOR UPDATE",
    "RESET ROLE",
    // Writes without SELECT on the target: allowed while no column of it is read.
    "GRANT INSERT, UPDATE, DELETE ON va_t TO va_a",
    "GRANT SELECT ON va_u TO va_a",
    "SET ROLE va_a",
    // FOR UPDATE and FOR SHARE need UPDATE of what they lock.
    "SELECT * FROM va_u FOR UPDATE",
    "SELECT * FROM va_u FOR SHARE",
    "SELECT 1 FROM va_u, va_p FOR UPDATE OF va_p",
    "SELECT * FROM (SELECT * FROM va_u) s FOR UPDATE",
    "SELECT * FROM va_u WHERE x IN (SELECT x FROM va_u) FOR UPDATE",
    "RESET ROLE",
    "GRANT UPDATE ON va_u TO va_a",
    "SET ROLE va_a",
    "SELECT * FROM va_u FOR UPDATE",
    "SELECT 1 FROM va_u, va_t FOR UPDATE OF va_u",
    "UPDATE va_t SET b = 5",
    "UPDATE va_t SET a = a + 1",
    "UPDATE va_t SET b = 6 WHERE true",
    "UPDATE va_t SET b = 1 WHERE id = 1",
    "UPDATE va_t SET b = x FROM va_u",
    "UPDATE va_t SET b = 1 FROM va_u WHERE va_u.x = va_t.id",
    "UPDATE va_t SET b = (SELECT max(x) FROM va_u)",
    "UPDATE va_t SET b = 7 RETURNING 2",
    "UPDATE va_t SET b = 1 RETURNING b",
    "DELETE FROM va_t WHERE 1 = 0",
    "DELETE FROM va_t WHERE id = 1",
    "DELETE FROM va_t WHERE EXISTS (SELECT 1 FROM va_u WHERE x = id)",
    "DELETE FROM va_t WHERE EXISTS (SELECT 1 FROM va_u WHERE va_u.x = va_t.id)",
    "DELETE FROM va_t WHERE EXISTS (SELECT 1 FROM va_u WHERE x = 1)",
    "DELETE FROM va_t USING va_u WHERE va_u.x = 1",
    "DELETE FROM va_t RETURNING *",
    "INSERT INTO va_t VALUES (3, 3, 3)",
    "INSERT INTO va_t VALUES (4, 4, 4) RETURNING id",
    "INSERT INTO va_t VALUES (4, 4, 4) RETURNING 1",
    "INSERT INTO va_t VALUES (5, 5, 5) ON CONFLICT DO NOTHING",
    "INSERT INTO va_t VALUES (5, 5, 5) ON CONFLICT (id) DO NOTHING",
    "INSERT INTO va_t VALUES (5, 5, 5) ON CONFLICT (id) DO UPDATE SET b = 9",
    "INSERT INTO va_t SELECT x, x, x FROM va_u",
    "INSERT INTO va_t (id) SELECT id FROM va_p",
    "COPY va_t TO STDOUT",
    "TRUNCATE va_u",
    "RESET ROLE",
    "SELECT * FROM va_t ORDER BY id",
    // Writes through a view: the view's request passes to its base, of the view's owner.
    "GRANT INSERT, UPDATE, DELETE ON va_pv TO va_a",
    "SET ROLE va_a",
    "SELECT * FROM va_pv FOR UPDATE",
    "INSERT INTO va_pv VALUES (9, 9)",
    "UPDATE va_pv SET a = 1",
    "DELETE FROM va_pv",
    "RESET ROLE",
    "GRANT INSERT, UPDATE, DELETE ON va_t TO va_v",
    "SET ROLE va_a",
    "INSERT INTO va_pv VALUES (9, 9)",
    "UPDATE va_pv SET a = 7 WHERE id = 9",
    "UPDATE va_pv SET a = 8",
    "DELETE FROM va_pv WHERE id = 3",
    "RESET ROLE",
    "SELECT * FROM va_t ORDER BY id",
    "REVOKE SELECT ON va_pv FROM va_a",
    "SET ROLE va_a",
    "UPDATE va_pv SET a = 1 WHERE id = 9",
    "UPDATE va_pv SET a = 2",
    "RESET ROLE",
    // TRUNCATE.
    "SET ROLE va_owner",
    "TRUNCATE va_pv",
    "TRUNCATE va_nosuch",
    "TRUNCATE va_p",
    "TRUNCATE va_p, va_c",
    "INSERT INTO va_p VALUES (1)",
    "INSERT INTO va_c VALUES (1)",
    "TRUNCATE va_p CASCADE",
    "SELECT (SELECT count(*) FROM va_p), (SELECT count(*) FROM va_c)",
    "TRUNCATE va_s RESTART IDENTITY",
    "INSERT INTO va_s (v) VALUES (3) RETURNING id",
    "TRUNCATE TABLE ONLY va_s CONTINUE IDENTITY RESTRICT",
    "INSERT INTO va_s (v) VALUES (4) RETURNING id",
    "TRUNCATE va_s, va_s",
    "BEGIN",
    "INSERT INTO va_s (v) VALUES (5)",
    "TRUNCATE va_s",
    "SELECT count(*) FROM va_s",
    "ROLLBACK",
    "SELECT v FROM va_s ORDER BY v",
    "RESET ROLE",
    "GRANT TRUNCATE ON va_u TO va_a",
    "SET ROLE va_a",
    "TRUNCATE va_u",
    "TRUNCATE va_u, va_t",
    "RESET ROLE",
    // Without USAGE on public its relations are not found, and naming it is refused.
    "REVOKE USAGE ON SCHEMA public FROM PUBLIC",
    "SET ROLE va_a",
    "SELECT * FROM public.va_u",
    "SELECT * FROM va_u",
    "INSERT INTO va_u VALUES (1)",
    "RESET ROLE",
    "GRANT USAGE ON SCHEMA public TO PUBLIC",
    // The predefined roles.
    "SET ROLE va_r",
    "SELECT count(*) FROM va_t",
    "SELECT count(*) FROM va_pv",
    "DELETE FROM va_t",
    "RESET ROLE",
    "SET ROLE va_w",
    "DELETE FROM va_t WHERE id = 100",
    "INSERT INTO va_t VALUES (7, 7, 7)",
    "DELETE FROM va_s",
    "TRUNCATE va_t",
    "DROP TABLE va_u",
    "RESET ROLE",
    // The owner's privileges come with membership in it.
    "GRANT va_owner TO va_a",
    "SET ROLE va_a",
    "CREATE OR REPLACE VIEW va_pv AS SELECT id, a FROM va_t",
    "ALTER TABLE va_u ADD COLUMN y int",
    "CREATE INDEX va_ui ON va_u (y)",
    "DROP INDEX va_ui",
    "TRUNCATE va_u",
    "DROP TABLE va_u",
    "RESET ROLE",
    "SELECT * FROM va_t ORDER BY id",
];

/// The script's answers on the server at `dsn`.
async fn transcript(dsn: &str) -> Result<Vec<String>> {
    let (client, notices) = connect_noticed(dsn).await?;
    for sql in CLEANUP {
        let _ = client.simple_query(sql).await;
    }
    notices.lock().expect("notices").clear();
    let mut out = Vec::new();
    for sql in SCRIPT {
        // A statement let through that should not be (COPY FROM STDIN) waits for data forever.
        let answered = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            answer(&client, &notices, sql),
        )
        .await;
        // Its connection is lost to the script: the transcript ends there, a difference.
        let Ok(answered) = answered else {
            anyhow::bail!("no answer within 20 s to {sql}");
        };
        out.push(format!("{sql}\n  {answered}"));
    }
    out.extend(extended(&client).await);
    for sql in CLEANUP {
        out.push(format!("{sql}\n  {}", answer(&client, &notices, sql).await));
    }
    Ok(out)
}

fn rows(result: Result<Vec<tokio_postgres::Row>, tokio_postgres::Error>) -> String {
    match result {
        Ok(rows) => format!("ok {} rows", rows.len()),
        Err(e) => match e.as_db_error() {
            Some(db) => format!("{} {}", db.code().code(), db.message()),
            None => format!("? {e}"),
        },
    }
}

/// The extended protocol: a statement prepared, and its plan cached, by a superuser is checked
/// again when another role executes it; Parse checks nothing, Execute does.
async fn extended(client: &tokio_postgres::Client) -> Vec<String> {
    let mut out = Vec::new();
    let _ = client.simple_query("CREATE ROLE va_e").await;
    let sql = "SELECT count(*) FROM va_t WHERE id > $1";
    match client.prepare(sql).await {
        Ok(statement) => {
            out.push(format!(
                "{sql} as postgres: {}",
                rows(client.query(&statement, &[&0i32]).await)
            ));
            let _ = client.simple_query("SET ROLE va_e").await;
            out.push(format!(
                "{sql} as va_e: {}",
                rows(client.query(&statement, &[&0i32]).await)
            ));
            match client.prepare("SELECT a FROM va_t").await {
                Ok(parsed) => out.push(format!(
                    "Parse as va_e: ok; Execute: {}",
                    rows(client.query(&parsed, &[]).await)
                )),
                Err(e) => out.push(format!("Parse as va_e: {}", rows(Err(e)))),
            }
            let _ = client.simple_query("RESET ROLE").await;
        }
        Err(e) => out.push(format!("{sql}: {e}")),
    }
    let _ = client.simple_query("DROP ROLE va_e").await;
    out
}

/// strata's own statements, which Postgres does not have, are superusers'.
async fn cluster_statements() -> Result<()> {
    let (client, notices) = connect_noticed(&aggregator()?).await?;
    let _ = client.simple_query("DROP ROLE IF EXISTS va_x").await;
    for sql in ["CREATE ROLE va_x", "SET ROLE va_x"] {
        client.simple_query(sql).await?;
    }
    let refused = answer(&client, &notices, "REBALANCE PARTITIONS").await;
    for sql in ["RESET ROLE", "DROP ROLE va_x"] {
        client.simple_query(sql).await?;
    }
    anyhow::ensure!(
        refused.starts_with(
            "42501 permission denied to run REBALANCE PARTITIONS | Only roles with the SUPERUSER \
             attribute may run REBALANCE PARTITIONS."
        ),
        "REBALANCE PARTITIONS by a role without SUPERUSER: {refused}"
    );
    Ok(())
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
        // Both sides letting everything through, or refusing everything, would hide the checks.
        let all = strata.join("\n");
        anyhow::ensure!(
            all.contains("42501 permission denied for table va_t")
                && all.contains("42501 permission denied for view va_pv")
                && all.contains("42501 must be owner of table va_t")
                && all.contains("RESTART IDENTITY\n  ok \nINSERT INTO va_s (v) VALUES (3) RETURNING id\n  ok 1\n"),
            "the script did not run as it means to:\n{all}"
        );
        anyhow::ensure!(
            differs.is_empty() && strata.len() == postgres.len(),
            "{} of {} statements differ:\n{}",
            differs.len(),
            strata.len(),
            differs.join("\n")
        );
        cluster_statements().await?;
        Ok(format!("{} statements", strata.len()))
    }
    .await;
    report.detail(
        "privileges checked as statements run, as Postgres checks them: SELECT, INSERT, UPDATE, \
         DELETE, COPY and TRUNCATE on tables and views (a view's reads as its owner), owners' DDL, \
         CREATE and USAGE on public, pg_read_all_data, pg_write_all_data, pg_authid; TRUNCATE's \
         FOREIGN KEYs, CASCADE and RESTART IDENTITY; REBALANCE by superusers only",
        result,
    );
}

/// TRUNCATE of a columnstore table (sql suite: its aggregator flushes every row): the rows in its
/// segments and its key tables go too, so the same keys go in again; the leaves list no segment
/// of it after.
pub async fn truncate_columnstore(report: &mut Report) {
    let result = async {
        let client = connect(&aggregator()?).await?;
        client
            .batch_execute(
                "DROP TABLE IF EXISTS va_cs; \
                 CREATE TABLE va_cs (k int PRIMARY KEY, n int) WITH (storage = 'columnstore'); \
                 INSERT INTO va_cs SELECT g, g FROM generate_series(1, 40) g",
            )
            .await?;
        flushed("va_cs", std::time::Duration::from_secs(60)).await?;
        let segments = || async {
            let mut n = 0;
            for leaf in connect_leaves().await? {
                let sql = "SELECT count(*) FROM strata.segments WHERE table_name = 'va_cs'";
                n += parse::<i64>(&scalar(&leaf, sql).await?)?;
            }
            anyhow::Ok(n)
        };
        anyhow::ensure!(segments().await? > 0, "va_cs was not flushed into segments");
        client.batch_execute("TRUNCATE va_cs").await?;
        let left = scalar(&client, "SELECT count(*) FROM va_cs").await?;
        anyhow::ensure!(left == "0", "{left} rows of va_cs after TRUNCATE");
        anyhow::ensure!(
            segments().await? == 0,
            "segments of va_cs listed after TRUNCATE"
        );
        client
            .batch_execute("INSERT INTO va_cs SELECT g, g FROM generate_series(1, 40) g")
            .await?;
        let sum = scalar(&client, "SELECT sum(n) FROM va_cs").await?;
        anyhow::ensure!(
            sum == "820",
            "va_cs holds {sum} after the same keys went in again"
        );
        client.batch_execute("DROP TABLE va_cs").await?;
        Ok(String::new())
    }
    .await;
    report.detail(
        "TRUNCATE of a columnstore table empties its segments and key tables",
        result,
    );
}
