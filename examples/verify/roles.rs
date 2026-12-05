//! Roles (design.md D78), part of T4: one script of role statements runs on strata and on meta's
//! Postgres, and each statement must answer alike: its SQLSTATE, message, DETAIL, HINT and
//! position, the NOTICEs and WARNINGs it raises, and the rows of the queries between (pg_roles,
//! pg_auth_members, pg_user, psql's \du and \drg, current_user and session_user). Then logging in
//! as those roles fails or succeeds, with the role's settings, as on Postgres.

use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use tokio_postgres::{AsyncMessage, Client, NoTls, SimpleQueryMessage};

use crate::common::*;

/// The roles the script creates, all `vr`-prefixed but Postgres's reserved and special names.
const ROLES: &str = "vr_x, vr_r1, vr_r2, vr_alice, vr_alicia, vr_bob, vr_carol, vr_dave, \
                     \"vr_Mixed\", vr_block, vr_nl, vr_lim";

/// psql 17's \du and \drg.
const DU: &str = "SELECT r.rolname, r.rolsuper, r.rolinherit, r.rolcreaterole, r.rolcreatedb, \
                  r.rolcanlogin, r.rolconnlimit, r.rolvaliduntil, r.rolreplication, r.rolbypassrls \
                  FROM pg_catalog.pg_roles r WHERE r.rolname !~ '^pg_' ORDER BY 1";
const DRG: &str = "SELECT m.rolname AS \"Role name\", r.rolname AS \"Member of\", \
                   pg_catalog.concat_ws(', ', CASE WHEN pam.admin_option THEN 'ADMIN' END, \
                   CASE WHEN pam.inherit_option THEN 'INHERIT' END, \
                   CASE WHEN pam.set_option THEN 'SET' END) AS \"Options\", g.rolname AS \"Grantor\" \
                   FROM pg_catalog.pg_roles m \
                   JOIN pg_catalog.pg_auth_members pam ON (pam.member = m.oid) \
                   LEFT JOIN pg_catalog.pg_roles r ON (pam.roleid = r.oid) \
                   LEFT JOIN pg_catalog.pg_roles g ON (pam.grantor = g.oid) \
                   WHERE m.rolname !~ '^pg_' ORDER BY 1, 2, 4";
const ROLE_ROWS: &str = "SELECT rolname, rolsuper, rolinherit, rolcreaterole, rolcreatedb, \
                         rolcanlogin, rolconnlimit, rolvaliduntil, rolreplication, rolbypassrls, \
                         rolpassword, rolconfig FROM pg_roles WHERE rolname LIKE 'vr%' ORDER BY 1";
const MEMBERS: &str = "SELECT r.rolname, m.rolname, g.rolname, admin_option, inherit_option, \
                       set_option FROM pg_auth_members a JOIN pg_roles r ON r.oid = a.roleid \
                       JOIN pg_roles m ON m.oid = a.member JOIN pg_roles g ON g.oid = a.grantor \
                       WHERE m.rolname LIKE 'vr%' ORDER BY 1, 2, 3";
const USERS: &str = "SELECT usename, usecreatedb, usesuper, userepl, passwd, valuntil, useconfig \
                     FROM pg_user WHERE usename LIKE 'vr%' ORDER BY 1";
const SETTINGS: &str = "SELECT setdatabase <> 0, setconfig FROM pg_db_role_setting s \
                        JOIN pg_roles r ON r.oid = s.setrole WHERE rolname LIKE 'vr%' ORDER BY 1";
const WHO: &str = "SELECT current_user, session_user, current_role, user";

/// The script; `{db}` is the session's database.
const SCRIPT: &[&str] = &[
    "SET TimeZone = 'UTC'",
    // What the grammar refuses, where Postgres points.
    "CREATE ROLE \"none\"",
    "CREATE ROLE public",
    "CREATE ROLE current_user",
    "CREATE ROLE user",
    "CREATE ROLE IF NOT EXISTS vr_x",
    "CREATE ROLE vr_x WITH LOGIN NOLOGIN",
    "CREATE ROLE vr_x FOO",
    "CREATE ROLE vr_x UNENCRYPTED PASSWORD 'a'",
    "CREATE ROLE vr_x CONNECTION LIMIT -2",
    "CREATE ROLE vr_x VALID UNTIL 'never'",
    "CREATE ROLE pg_vr",
    "CREATE ROLE postgres",
    // Roles, members and their options.
    "CREATE ROLE vr_r1",
    "CREATE USER vr_alice PASSWORD 'secret' IN ROLE vr_r1 VALID UNTIL '2030-01-02 03:04:05+00'",
    "CREATE ROLE vr_bob LOGIN CREATEROLE",
    "CREATE ROLE \"vr_Mixed\" SYSID 5 PASSWORD ''",
    "CREATE ROLE vr_r2 ADMIN vr_bob ROLE vr_alice",
    "GRANT vr_r1 TO vr_bob WITH ADMIN OPTION",
    "GRANT vr_r1 TO vr_bob WITH ADMIN TRUE",
    "GRANT vr_r1 TO vr_bob WITH INHERIT FALSE",
    "GRANT vr_r1 TO vr_bob WITH FOO TRUE",
    "GRANT vr_r1 TO vr_bob WITH ADMIN MAYBE",
    "GRANT vr_r1(a) TO vr_nosuch",
    "GRANT vr_r1(a) TO vr_bob",
    "GRANT vr_r1 TO vr_r1",
    "GRANT vr_r2 TO vr_r1",
    "GRANT vr_r1 TO vr_r2",
    "GRANT pg_database_owner TO vr_alice",
    "GRANT vr_nosuch TO vr_alice",
    "GRANT vr_r1 TO vr_alice GRANTED BY vr_nosuch",
    // What a CREATEROLE role may do, and may not.
    "SET ROLE vr_bob",
    "SHOW role",
    "SHOW is_superuser",
    WHO,
    "CREATE ROLE vr_carol",
    "CREATE ROLE vr_dave SUPERUSER",
    "CREATE ROLE vr_dave CREATEDB",
    "GRANT vr_r1 TO vr_carol",
    "GRANT vr_r2 TO vr_carol",
    "GRANT postgres TO vr_carol",
    "ALTER ROLE vr_alice NOLOGIN",
    "DROP ROLE vr_alice",
    "RESET ROLE",
    WHO,
    "SHOW is_superuser",
    ROLE_ROWS,
    MEMBERS,
    USERS,
    "SELECT rolname, left(rolpassword, 14) FROM pg_authid WHERE rolname LIKE 'vr%' ORDER BY 1",
    "SELECT pg_get_userbyid(10)",
    DU,
    DRG,
    // Dependencies, reserved roles, settings, renames.
    "DROP ROLE vr_bob",
    "ALTER ROLE pg_monitor LOGIN",
    "ALTER ROLE public LOGIN",
    "ALTER ROLE vr_nosuch LOGIN",
    "ALTER ROLE vr_alice CONNECTION LIMIT 2 VALID UNTIL '2031-01-01 00:00:00+00'",
    "ALTER ROLE vr_alice SET search_path TO \"$user\", public",
    "ALTER ROLE vr_alice SET statement_timeout = '5s'",
    "ALTER ROLE vr_alice SET TimeZone TO 'Asia/Taipei'",
    "ALTER ROLE vr_alice SET nosuch_param = 1",
    "ALTER ROLE vr_alice SET myapp.x = 'y'",
    "ALTER ROLE ALL IN DATABASE vr_nosuch SET statement_timeout = 1",
    "ALTER ROLE vr_alice IN DATABASE {db} SET extra_float_digits = 2",
    ROLE_ROWS,
    SETTINGS,
    "ALTER ROLE vr_alice RESET statement_timeout",
    SETTINGS,
    "ALTER ROLE vr_alice RESET ALL",
    "ALTER ROLE vr_alice IN DATABASE {db} RESET ALL",
    SETTINGS,
    "ALTER ROLE vr_alice RENAME TO vr_alicia",
    "ALTER ROLE current_user RENAME TO vr_z",
    "ALTER ROLE postgres RENAME TO vr_z",
    "ALTER ROLE vr_alicia RENAME TO pg_alice",
    "ALTER ROLE vr_alicia RENAME TO vr_bob",
    "ALTER GROUP vr_r1 ADD USER vr_carol",
    "ALTER GROUP vr_r1 DROP USER vr_carol",
    "REVOKE ADMIN OPTION FOR vr_r1 FROM vr_bob",
    "REVOKE ADMIN OPTION FOR vr_r1 FROM vr_bob CASCADE",
    "REVOKE vr_r1 FROM vr_nosuch",
    "REVOKE vr_r2 FROM vr_carol",
    "REVOKE INHERIT OPTION FOR vr_r2 FROM vr_alicia",
    MEMBERS,
    // SET SESSION AUTHORIZATION and SET ROLE, in a block and out of one.
    "SET SESSION AUTHORIZATION vr_alicia",
    WHO,
    "SHOW session_authorization",
    "SET ROLE vr_r1",
    WHO,
    "SET ROLE vr_r2",
    "SET ROLE postgres",
    "SET ROLE vr_nosuch",
    "SET ROLE public",
    "SET SESSION AUTHORIZATION vr_bob",
    "RESET SESSION AUTHORIZATION",
    WHO,
    "SET SESSION AUTHORIZATION vr_alicia",
    "SET SESSION AUTHORIZATION DEFAULT",
    WHO,
    "BEGIN",
    "SET LOCAL ROLE vr_r1",
    WHO,
    "COMMIT",
    WHO,
    "BEGIN",
    "SET ROLE vr_r1",
    "ROLLBACK",
    WHO,
    "SET LOCAL ROLE vr_r1",
    "SELECT set_config('role', 'vr_r1', false)",
    WHO,
    "SET role = 'none'",
    WHO,
    "SET ROLE vr_r1",
    "RESET ALL",
    "SHOW role",
    "DISCARD ALL",
    "SHOW role",
    "SELECT name FROM pg_settings WHERE name IN ('role', 'session_authorization', 'is_superuser')",
    "BEGIN",
    "CREATE ROLE vr_block",
    "SELECT rolname FROM pg_roles WHERE rolname = 'vr_block'",
    "SET ROLE vr_block",
    WHO,
    "ROLLBACK",
    "SELECT count(*) FROM pg_roles WHERE rolname = 'vr_block'",
    // For the logins.
    "CREATE ROLE vr_nl",
    "CREATE ROLE vr_lim LOGIN CONNECTION LIMIT 1",
    "ALTER ROLE vr_alicia SET statement_timeout = '7s'",
];

/// The end of the script, after the logins.
const DROPS: &[&str] = &[
    "DROP ROLE IF EXISTS vr_nosuch, vr_carol",
    "DROP ROLE current_user",
    "DROP ROLE postgres",
    "DROP ROLE pg_monitor",
    "DROP ROLE vr_alicia, vr_r1, vr_r2, vr_bob, \"vr_Mixed\", vr_nl, vr_lim",
    "SELECT count(*) FROM pg_roles WHERE rolname LIKE 'vr%'",
];

/// A connection whose NOTICEs and WARNINGs are kept, as `severity code message`.
pub(crate) async fn connect_noticed(dsn: &str) -> Result<(Client, Arc<Mutex<Vec<String>>>)> {
    let (client, mut connection) = tokio_postgres::connect(dsn, NoTls)
        .await
        .with_context(|| format!("connect {dsn}"))?;
    let notices = Arc::new(Mutex::new(Vec::new()));
    let kept = notices.clone();
    tokio::spawn(async move {
        while let Some(Ok(message)) = std::future::poll_fn(|cx| connection.poll_message(cx)).await {
            if let AsyncMessage::Notice(n) = message {
                kept.lock().expect("notices").push(format!(
                    "{} {} {}",
                    n.severity(),
                    n.code().code(),
                    n.message()
                ));
            }
        }
    });
    Ok((client, notices))
}

/// What `sql` answered: its rows, or its error with every field a client shows, then the NOTICEs
/// it raised. The connection task has queued them before the reply reached the client.
pub(crate) async fn answer(client: &Client, notices: &Mutex<Vec<String>>, sql: &str) -> String {
    let mut out = match client.simple_query(sql).await {
        Ok(messages) => {
            let rows: Vec<String> = messages
                .iter()
                .filter_map(|m| match m {
                    SimpleQueryMessage::Row(r) => Some(
                        (0..r.len())
                            .map(|i| r.get(i).unwrap_or("NULL"))
                            .collect::<Vec<_>>()
                            .join("|"),
                    ),
                    _ => None,
                })
                .collect();
            format!("ok {}", rows.join("; "))
        }
        Err(e) => match e.as_db_error() {
            Some(db) => format!(
                "{} {} | {} | {} | {:?}",
                db.code().code(),
                db.message(),
                db.detail().unwrap_or(""),
                db.hint().unwrap_or(""),
                db.position()
            ),
            None => format!("? {e}"),
        },
    };
    for notice in notices.lock().expect("notices").drain(..) {
        out.push_str("\n    ");
        out.push_str(&notice);
    }
    out
}

/// Logging in as `user` to database `db` through `dsn`: "ok" and `sql`'s answer, or the FATAL's
/// SQLSTATE and message. The database defaults to the user's name, which no database has.
async fn login(dsn: &str, db: &str, user: &str, sql: &str) -> (String, Option<Client>) {
    match tokio_postgres::connect(&format!("{dsn} user={user} dbname={db}"), NoTls).await {
        Ok((client, connection)) => {
            tokio::spawn(connection);
            let answer = match client.simple_query(sql).await {
                Ok(messages) => messages
                    .iter()
                    .filter_map(|m| match m {
                        SimpleQueryMessage::Row(r) => Some(
                            (0..r.len())
                                .map(|i| r.get(i).unwrap_or("NULL"))
                                .collect::<Vec<_>>()
                                .join("|"),
                        ),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join("; "),
                Err(e) => format!("{e}"),
            };
            (format!("ok {answer}"), Some(client))
        }
        Err(e) => match e.as_db_error() {
            Some(db) => (format!("{} {}", db.code().code(), db.message()), None),
            None => (format!("? {e}"), None),
        },
    }
}

/// The script's answers, then the logins', on the server at `dsn`.
async fn transcript(dsn: &str) -> Result<Vec<String>> {
    let (client, notices) = connect_noticed(dsn).await?;
    let _ = client
        .simple_query(&format!("DROP ROLE IF EXISTS {ROLES}"))
        .await;
    notices.lock().expect("notices").clear();
    let db = scalar(&client, "SELECT current_database()").await?;
    let mut out = Vec::new();
    for sql in SCRIPT {
        let sql = sql.replace("{db}", &db);
        out.push(format!(
            "{sql}\n  {}",
            answer(&client, &notices, &sql).await
        ));
    }
    let who = "SELECT current_user, session_user, current_setting('is_superuser'), \
               current_setting('statement_timeout')";
    for user in ["vr_nosuch", "vr_nl", "vr_r1", "vr_alicia", "postgres"] {
        let (answer, _) = login(dsn, &db, user, who).await;
        out.push(format!("login {user}\n  {answer}"));
    }
    // CONNECTION LIMIT 1: the second session is one too many.
    let (first, held) = login(dsn, &db, "vr_lim", "SELECT 1").await;
    let (second, _) = login(dsn, &db, "vr_lim", "SELECT 1").await;
    out.push(format!("login vr_lim twice\n  {first}\n  {second}"));
    drop(held);
    for sql in DROPS {
        out.push(format!("{sql}\n  {}", answer(&client, &notices, sql).await));
    }
    Ok(out)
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
        // Both sides failing alike would hide the logins: one must log in with its settings, the
        // other be one session too many.
        let logins = strata.join("\n");
        anyhow::ensure!(
            logins.contains("login vr_alicia\n  ok vr_alicia|vr_alicia|off|7s")
                && logins.contains("53300 too many connections for role \"vr_lim\""),
            "the logins did not run as the script means them:\n{logins}"
        );
        anyhow::ensure!(
            differs.is_empty() && strata.len() == postgres.len(),
            "{} of {} statements differ:\n{}",
            differs.len(),
            strata.len(),
            differs.join("\n")
        );
        Ok(format!("{} statements and logins", strata.len()))
    }
    .await;
    report.detail(
        "roles as Postgres has them: CREATE, ALTER, DROP ROLE, GRANT and REVOKE of roles, their \
         errors, positions, NOTICEs and WARNINGs; pg_roles, pg_auth_members, pg_user, \\du, \\drg; \
         SET ROLE and SET SESSION AUTHORIZATION, in blocks too; logins refused, limited and with \
         the role's settings",
        result,
    );
}
