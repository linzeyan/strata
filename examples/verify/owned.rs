//! REASSIGN OWNED, DROP OWNED and signalling sessions (design.md D82), part of T4: each script runs
//! on strata and on meta's Postgres and must answer alike, statement by statement: who may run
//! them, the built-in roles they refuse, the owners and ACLs after a REASSIGN, what a DROP OWNED
//! revokes (as the current user, so a grant another grantor made stays), the memberships and
//! relations it drops and how it lists their dependents, both inside a block that rolls back; and
//! pg_cancel_backend and pg_terminate_backend between sessions of different roles.

use std::time::Duration;

use anyhow::Result;
use tokio_postgres::NoTls;

use crate::common::*;
use crate::roles::{answer, connect_noticed};

/// The relations and roles the script makes, all `vo`-prefixed.
const CLEANUP: &[&str] = &[
    "DROP VIEW IF EXISTS vo_o2, vo_o1, vo_v1, vo_v4, vo_v",
    "DROP TABLE IF EXISTS vo_f, vo_t5, vo_t4, vo_t2, vo_t1, vo_t0, vo_t, vo_u, vo_w",
    "REVOKE ALL ON SCHEMA public FROM vo_a, vo_b, vo_c CASCADE",
    "DROP ROLE IF EXISTS vo_a, vo_b, vo_c, vo_d, vo_m",
];

const CLASSES: &str = "SELECT relname, pg_get_userbyid(relowner), relacl FROM pg_class \
                       WHERE relname LIKE 'vo\\_%' ORDER BY 1";
const MEMBERS: &str = "SELECT r.rolname, m.rolname, g.rolname FROM pg_auth_members a \
                       JOIN pg_roles r ON r.oid = a.roleid JOIN pg_roles m ON m.oid = a.member \
                       JOIN pg_roles g ON g.oid = a.grantor WHERE m.rolname LIKE 'vo\\_%' \
                       ORDER BY 1, 2";
const NAMESPACE: &str = "SELECT nspacl FROM pg_namespace WHERE nspname = 'public'";

const SCRIPT: &[&str] = &[
    "CREATE ROLE vo_a",
    "CREATE ROLE vo_b",
    "CREATE ROLE vo_c",
    "CREATE ROLE vo_d",
    "CREATE ROLE vo_m",
    "GRANT CREATE ON SCHEMA public TO vo_a, vo_b, vo_c",
    "GRANT vo_a TO vo_m",
    "SET ROLE vo_a",
    "CREATE TABLE vo_t (id int PRIMARY KEY)",
    "CREATE VIEW vo_v AS SELECT id FROM vo_t",
    "GRANT SELECT ON vo_t TO vo_c",
    "RESET ROLE",
    "SET ROLE vo_b",
    "CREATE TABLE vo_u (id int PRIMARY KEY)",
    "GRANT SELECT ON vo_u TO vo_a",
    "RESET ROLE",
    "CREATE TABLE vo_w (id int PRIMARY KEY)",
    "GRANT SELECT, INSERT ON vo_w TO vo_a WITH GRANT OPTION",
    "GRANT UPDATE ON vo_w TO vo_a",
    "SET ROLE vo_a",
    "GRANT SELECT ON vo_w TO vo_c",
    "RESET ROLE",
    CLASSES,
    // Only roles with the privileges of every role named, and of the new owner, run them.
    "SET ROLE vo_c",
    "REASSIGN OWNED BY vo_a TO vo_b",
    "DROP OWNED BY vo_a",
    "RESET ROLE",
    "SET ROLE vo_m",
    "REASSIGN OWNED BY vo_a TO vo_b",
    "DROP OWNED BY vo_b",
    "DROP OWNED BY SESSION_USER",
    "RESET ROLE",
    // Built-in roles are pinned; names that are no role.
    "REASSIGN OWNED BY postgres TO vo_a",
    "REASSIGN OWNED BY CURRENT_USER TO vo_a",
    "REASSIGN OWNED BY pg_database_owner TO vo_a",
    "REASSIGN OWNED BY vo_a TO nosuch",
    "REASSIGN OWNED BY nosuch TO vo_a",
    "REASSIGN OWNED BY public TO vo_a",
    "REASSIGN OWNED BY vo_a TO public",
    "DROP OWNED BY public",
    "DROP OWNED BY vo_a, nosuch",
    "DROP OWNED BY postgres",
    "DROP OWNED BY pg_read_all_data",
    // The owners change, the ACLs with them; a grant of vo_a's on vo_w (not vo_a's) stays.
    "REASSIGN OWNED BY vo_a TO vo_b",
    CLASSES,
    "REASSIGN OWNED BY vo_b TO vo_a",
    CLASSES,
    "REASSIGN OWNED BY vo_a, vo_b TO vo_c",
    CLASSES,
    "REASSIGN OWNED BY vo_c TO vo_c",
    // To a built-in role, which nothing then takes them from.
    "BEGIN",
    "REASSIGN OWNED BY vo_c TO pg_read_all_data",
    CLASSES,
    "REASSIGN OWNED BY pg_read_all_data TO vo_c",
    "ROLLBACK",
    // A member of every role involved, without SUPERUSER.
    "GRANT vo_c, vo_b TO vo_m",
    "SET ROLE vo_m",
    "REASSIGN OWNED BY vo_c TO vo_b",
    "RESET ROLE",
    CLASSES,
    // Inside a block: what the block's statements see, then nothing after ROLLBACK.
    "BEGIN",
    "SET ROLE vo_a",
    "CREATE TABLE vo_t1 (id int PRIMARY KEY)",
    "RESET ROLE",
    "REASSIGN OWNED BY vo_b TO vo_a",
    CLASSES,
    "DROP OWNED BY vo_a",
    CLASSES,
    "ROLLBACK",
    CLASSES,
    // DROP OWNED as a member: the REVOKE is the current user's, which revokes nothing here (and
    // warns for public, whose CREATE the schema's owner granted).
    "REVOKE vo_c, vo_b FROM vo_m",
    "SET ROLE vo_m",
    "DROP OWNED BY vo_a",
    "RESET ROLE",
    CLASSES,
    NAMESPACE,
    // As a superuser: the owner's grant goes; vo_a's to vo_c (by another grantor) stays.
    "GRANT SELECT ON vo_w TO vo_c",
    CLASSES,
    "DROP OWNED BY vo_c",
    CLASSES,
    NAMESPACE,
    // The memberships a role granted go with DROP OWNED.
    "GRANT vo_a TO vo_b WITH ADMIN OPTION",
    "SET ROLE vo_b",
    "GRANT vo_a TO vo_d",
    "RESET ROLE",
    MEMBERS,
    // vo_b's relations go too, vo_v with vo_t without a word: both are vo_b's.
    "DROP OWNED BY vo_b",
    MEMBERS,
    CLASSES,
    "GRANT CREATE ON SCHEMA public TO vo_a",
    // What depends on what is dropped: one object, then several, refused, then with CASCADE.
    "SET ROLE vo_a",
    "CREATE TABLE vo_t0 (id int PRIMARY KEY)",
    "RESET ROLE",
    "CREATE VIEW vo_o1 AS SELECT id FROM vo_t0",
    "DROP OWNED BY vo_a",
    "DROP VIEW vo_o1",
    "SET ROLE vo_a",
    "CREATE TABLE vo_t1 (id int PRIMARY KEY)",
    "CREATE TABLE vo_t2 (id int PRIMARY KEY)",
    "CREATE VIEW vo_v1 AS SELECT id FROM vo_t1",
    "CREATE TABLE vo_t4 (id int PRIMARY KEY)",
    "CREATE TABLE vo_t5 (id int PRIMARY KEY REFERENCES vo_t4)",
    "CREATE VIEW vo_v4 AS SELECT vo_t4.id FROM vo_t4 JOIN vo_t5 USING (id)",
    "RESET ROLE",
    "CREATE VIEW vo_o1 AS SELECT id FROM vo_t1",
    "CREATE VIEW vo_o2 AS SELECT id FROM vo_v1",
    "CREATE TABLE vo_f (id int PRIMARY KEY REFERENCES vo_t2)",
    "DROP OWNED BY vo_a",
    "DROP OWNED BY vo_a RESTRICT",
    "DROP OWNED BY vo_a CASCADE",
    CLASSES,
    "INSERT INTO vo_f VALUES (1)",
    NAMESPACE,
    "DROP OWNED BY vo_a, vo_a",
    "DROP TABLE vo_f",
    "DROP ROLE vo_a, vo_b, vo_c, vo_d, vo_m",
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
        // A statement that hangs (a lock never granted) ends the transcript, a difference.
        let answered =
            tokio::time::timeout(Duration::from_secs(20), answer(&client, &notices, sql)).await;
        let Ok(answered) = answered else {
            anyhow::bail!("no answer within 20 s to {sql}");
        };
        out.push(format!("{sql}\n  {answered}"));
    }
    Ok(out)
}

/// The roles the signal script logs in as, all `vs`-prefixed.
const SIGNAL_ROLES: &str = "vs_a, vs_b";

/// pg_cancel_backend and pg_terminate_backend from vs_a's session to vs_b's and to the superuser's
/// on the server at `dsn`, with each pid written as whose it is.
async fn signal_transcript(dsn: &str) -> Result<Vec<String>> {
    let (admin, notices) = connect_noticed(dsn).await?;
    let _ = admin
        .simple_query(&format!("DROP ROLE IF EXISTS {SIGNAL_ROLES}"))
        .await;
    admin
        .batch_execute("CREATE ROLE vs_a LOGIN; CREATE ROLE vs_b LOGIN")
        .await?;
    let db = scalar(&admin, "SELECT current_database()").await?;
    // vs_b's connection reports how it ended.
    let (b, connection) =
        tokio_postgres::connect(&format!("{dsn} user=vs_b dbname={db}"), NoTls).await?;
    let (sender, b_closed) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let _ = sender.send(connection.await.err().map(|e| match e.as_db_error() {
            Some(db) => format!("{} {}", db.code().code(), db.message()),
            None => e.to_string(),
        }));
    });
    let (a, a_notices) = connect_noticed(&format!("{dsn} user=vs_a dbname={db}")).await?;
    let pids = [
        ("<vs_b>", scalar(&b, "SELECT pg_backend_pid()").await?),
        (
            "<postgres>",
            scalar(&admin, "SELECT pg_backend_pid()").await?,
        ),
    ];
    // Whole numbers only: a pid of 474 is not in pg_cancel_backend(2147483000).
    let shown = |sql: &str| {
        let mut out = String::new();
        let mut digits = String::new();
        for c in sql.chars().chain(std::iter::once('\0')) {
            if c.is_ascii_digit() {
                digits.push(c);
                continue;
            }
            let name = pids.iter().find(|(_, pid)| *pid == digits).map(|(n, _)| *n);
            out.push_str(name.unwrap_or(&digits));
            digits.clear();
            if c != '\0' {
                out.push(c);
            }
        }
        out
    };
    let mut out = Vec::new();
    let steps: &[(bool, &str)] = &[
        (false, "SELECT pg_cancel_backend({vs_b})"),
        (false, "SELECT pg_terminate_backend({vs_b})"),
        (false, "SELECT pg_terminate_backend({vs_b}, -1)"),
        (
            false,
            "SELECT pg_cancel_backend(NULL), pg_terminate_backend({vs_b}, NULL)",
        ),
        (false, "SELECT pg_cancel_backend(2147483000)"),
        (false, "SELECT pg_terminate_backend(-5)"),
        (true, "GRANT vs_b TO vs_a"),
        (false, "SELECT pg_cancel_backend({vs_b})"),
        (true, "REVOKE vs_b FROM vs_a"),
        (false, "SELECT pg_cancel_backend({vs_b})"),
        (true, "GRANT pg_signal_backend TO vs_a"),
        (false, "SELECT pg_cancel_backend({vs_b})"),
        (false, "SELECT pg_cancel_backend({postgres})"),
        (false, "SELECT pg_terminate_backend({postgres})"),
        (false, "SELECT pg_terminate_backend({vs_b}, 10000)"),
    ];
    for (as_admin, step) in steps {
        let sql = step
            .replace("{vs_b}", &pids[0].1)
            .replace("{postgres}", &pids[1].1);
        let answered = if *as_admin {
            answer(&admin, &notices, &sql).await
        } else {
            answer(&a, &a_notices, &sql).await
        };
        out.push(format!("{}\n  {}", shown(&sql), shown(&answered)));
    }
    // vs_b's connection ended with Postgres's FATAL.
    let ended = tokio::time::timeout(Duration::from_secs(10), b_closed).await;
    out.push(format!(
        "vs_b's connection: {}",
        match ended {
            Ok(Ok(Some(error))) => error,
            Ok(Ok(None)) => "closed without an error".to_owned(),
            Ok(Err(_)) => "lost".to_owned(),
            Err(_) => "still open".to_owned(),
        }
    ));
    drop(a);
    // The sessions logged out before their roles go.
    tokio::time::sleep(Duration::from_millis(200)).await;
    out.push(format!(
        "DROP ROLE {SIGNAL_ROLES}\n  {}",
        answer(&admin, &notices, &format!("DROP ROLE {SIGNAL_ROLES}")).await
    ));
    Ok(out)
}

/// The two transcripts must be alike, statement by statement.
fn compare(strata: &[String], postgres: &[String]) -> Result<()> {
    let differs: Vec<String> = strata
        .iter()
        .zip(postgres)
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
    Ok(())
}

pub async fn checks(report: &mut Report) {
    let result = async {
        let strata = transcript(&aggregator()?).await?;
        let postgres = transcript(&meta()?).await?;
        // Both sides refusing everything would hide the checks.
        let all = strata.join("\n");
        anyhow::ensure!(
            all.contains("REASSIGN OWNED BY vo_a TO vo_b\n  ok \n")
                && all.contains("cannot drop table vo_t0 because other objects depend on it")
                && all.contains("drop cascades to 3 other objects")
                && all.contains("INSERT INTO vo_f VALUES (1)\n  ok")
                && all.contains(
                    "vo_w|postgres|{postgres=arwdDxtm/postgres,vo_a=a*r*w/postgres,vo_c=r/vo_a}"
                ),
            "the script did not run as it means to:\n{all}"
        );
        compare(&strata, &postgres)?;
        Ok(format!("{} statements", strata.len()))
    }
    .await;
    report.detail(
        "REASSIGN OWNED and DROP OWNED as Postgres runs them: who may, pinned roles, owners and \
         ACLs moved, grants revoked as the current user, memberships and relations dropped with \
         their dependents listed, CASCADE, inside a block",
        result,
    );
    let result = async {
        let strata = signal_transcript(&aggregator()?).await?;
        let postgres = signal_transcript(&meta()?).await?;
        let all = strata.join("\n");
        anyhow::ensure!(
            all.contains("permission denied to cancel query")
                && all.contains("vs_b's connection: 57P01"),
            "the signal script did not run as it means to:\n{all}"
        );
        compare(&strata, &postgres)?;
        Ok(format!("{} statements", strata.len()))
    }
    .await;
    report.detail(
        "pg_cancel_backend and pg_terminate_backend as Postgres answers them: only the roles with \
         the session's role's privileges or pg_signal_backend's, a superuser's session only by a \
         superuser, unknown pids, NULL, a timeout",
        result,
    );
}
