//! The database's privileges and owner (design.md D83), part of T4: the script runs on strata and
//! on meta's Postgres and must answer alike, statement by statement: GRANT and REVOKE ON DATABASE,
//! datacl, has_database_privilege, ALTER DATABASE … OWNER TO, SET and RENAME, pg_database_owner
//! following the owner, DROP ROLE, REASSIGN OWNED and DROP OWNED of what the database depends on;
//! ALTER DATABASE's options (D87), SET TABLESPACE and REFRESH COLLATION VERSION; then logins,
//! which need CONNECT, and a room under the database's CONNECTION LIMIT.

use anyhow::Result;
use tokio_postgres::NoTls;

use crate::common::*;
use crate::roles::{answer, connect_noticed};

const ROLES: [&str; 4] = ["vd_a", "vd_b", "vd_c", "vd_m"];

/// Leaves the database as initdb made it, a run that failed half way included: meta's Postgres
/// is strata's own meta, whose sessions must keep connecting.
const CLEANUP: &[&str] = &[
    "ALTER DATABASE {db} OWNER TO postgres",
    "ALTER DATABASE {db} CONNECTION LIMIT -1 IS_TEMPLATE false",
    // The owner's item without grant options, as acldefault has it.
    "REVOKE ALL ON DATABASE {db} FROM postgres",
    "GRANT ALL ON DATABASE {db} TO postgres",
    "GRANT CONNECT, TEMP ON DATABASE {db} TO PUBLIC",
    "ALTER DATABASE {db} RESET vd.flag",
    "ALTER DATABASE {db} RESET extra_float_digits",
    "DROP OWNED BY vd_a, vd_b, vd_c, vd_m",
    "DROP ROLE IF EXISTS vd_a, vd_b, vd_c, vd_m",
];

const DATABASES: &str = "SELECT datname, pg_get_userbyid(datdba), datacl FROM pg_database \
                         WHERE datname = current_database()";
const FLAGS: &str = "SELECT datconnlimit, datistemplate, datallowconn FROM pg_database \
                     WHERE datname = current_database()";
const SETTINGS: &str = "SELECT setconfig FROM pg_db_role_setting \
                        WHERE setdatabase = 5 AND setrole = 0";

const SCRIPT: &[&str] = &[
    "CREATE ROLE vd_a LOGIN",
    "CREATE ROLE vd_b LOGIN CREATEDB",
    "CREATE ROLE vd_c LOGIN SUPERUSER",
    "CREATE ROLE vd_m LOGIN",
    "GRANT vd_b TO vd_m",
    DATABASES,
    "GRANT CONNECT ON DATABASE {db} TO vd_a",
    DATABASES,
    "REVOKE CONNECT ON DATABASE {db} FROM PUBLIC",
    "GRANT ALL ON DATABASE {db} TO vd_b WITH GRANT OPTION",
    DATABASES,
    "GRANT SELECT ON DATABASE {db} TO vd_a",
    "GRANT USAGE ON DATABASE {db} TO vd_a",
    "GRANT CONNECT ON DATABASE nosuch TO vd_a",
    "GRANT CONNECT (x) ON DATABASE {db} TO vd_a",
    "GRANT TEMP, TEMPORARY, CREATE ON DATABASE {db} TO vd_a",
    "SELECT has_database_privilege('vd_a', '{db}', 'CONNECT'), \
     has_database_privilege('vd_b', '{db}', 'connect, temp'), \
     has_database_privilege('vd_b', 5, 'CREATE WITH GRANT OPTION'), \
     has_database_privilege('{db}', 'TEMPORARY'), has_database_privilege('vd_m', '{db}', 'CREATE'), \
     has_database_privilege('vd_c', '{db}', 'CONNECT WITH GRANT OPTION')",
    "SELECT has_database_privilege('vd_a', 'nosuch', 'CONNECT')",
    "SELECT has_database_privilege('vd_a', 99999, 'CONNECT')",
    "SELECT has_database_privilege('vd_a', '{db}', 'SELECT')",
    // vd_b grants as itself, the option's holder, and revokes only what it granted.
    "SET ROLE vd_b",
    "GRANT CONNECT ON DATABASE {db} TO vd_a",
    DATABASES,
    "REVOKE ALL ON DATABASE {db} FROM vd_a",
    "RESET ROLE",
    DATABASES,
    "SET ROLE vd_a",
    "GRANT CONNECT ON DATABASE {db} TO vd_m",
    "REVOKE CONNECT ON DATABASE {db} FROM vd_m",
    "RESET ROLE",
    "DROP ROLE vd_b",
    // The owner, and pg_database_owner's implicit member, change.
    "ALTER DATABASE {db} OWNER TO vd_a",
    DATABASES,
    // public is pg_database_owner's: the database's owner creates in it.
    "SELECT has_schema_privilege('vd_a', 'public', 'CREATE'), \
     has_schema_privilege('vd_m', 'public', 'CREATE')",
    "SET ROLE vd_a",
    "ALTER DATABASE {db} OWNER TO vd_a",
    "ALTER DATABASE {db} OWNER TO vd_b",
    // The owner's, but a custom parameter is a superuser's to store.
    "ALTER DATABASE {db} SET vd.flag = 'on'",
    "ALTER DATABASE {db} SET extra_float_digits = 2",
    SETTINGS,
    "ALTER DATABASE {db} RESET extra_float_digits",
    "ALTER DATABASE {db} RESET vd.flag",
    "ALTER ROLE ALL IN DATABASE {db} SET vd.flag = 'all'",
    "ALTER DATABASE {db} RESET vd.flag",
    "ALTER DATABASE {db} RENAME TO vd_db",
    "RESET ROLE",
    "GRANT vd_b TO vd_a",
    "SET ROLE vd_a",
    "ALTER DATABASE {db} OWNER TO vd_b",
    "RESET ROLE",
    "ALTER ROLE vd_a CREATEDB",
    "SET ROLE vd_a",
    "ALTER DATABASE {db} OWNER TO vd_b",
    "ALTER DATABASE {db} SET vd.flag = 'on'",
    "RESET ROLE",
    "REVOKE vd_b FROM vd_a",
    "SET ROLE vd_a",
    "ALTER DATABASE {db} SET vd.flag = 'on'",
    "ALTER DATABASE {db} OWNER TO vd_a",
    "ALTER DATABASE {db} RENAME TO vd_db",
    "RESET ROLE",
    "SET ROLE vd_m",
    "ALTER DATABASE {db} SET extra_float_digits = 3",
    SETTINGS,
    "ALTER DATABASE {db} RESET extra_float_digits",
    "RESET ROLE",
    "ALTER DATABASE {db} SET vd.flag = 'on'",
    SETTINGS,
    "SET ROLE vd_m",
    "ALTER DATABASE {db} RESET vd.flag",
    "RESET ROLE",
    "ALTER DATABASE {db} RESET vd.flag",
    "SET ROLE vd_b",
    "ALTER DATABASE {db} RENAME TO {db}",
    "ALTER DATABASE {db} RENAME TO vd_db",
    "RESET ROLE",
    DATABASES,
    "ALTER DATABASE nosuch OWNER TO vd_a",
    "ALTER DATABASE {db} OWNER TO nosuch",
    "ALTER DATABASE nosuch SET vd.flag = 'on'",
    "GRANT CREATE ON DATABASE {db} TO vd_c WITH GRANT OPTION",
    DATABASES,
    "DROP ROLE vd_c",
    "DROP ROLE vd_b",
    "SELECT has_database_privilege('vd_b', '{db}', 'CREATE WITH GRANT OPTION')",
    // REASSIGN moves the database with its ACL; DROP OWNED revokes, and leaves the database.
    "REASSIGN OWNED BY vd_b TO vd_a",
    DATABASES,
    "DROP OWNED BY vd_c",
    DATABASES,
    "DROP OWNED BY vd_a",
    DATABASES,
    "BEGIN",
    "ALTER DATABASE {db} OWNER TO vd_m",
    DATABASES,
    "ROLLBACK",
    DATABASES,
    "ALTER DATABASE {db} OWNER TO postgres",
    DATABASES,
];

/// ALTER DATABASE's options as AlterDatabase checks them: names, all of them, then values, then
/// the database, then its owner. Strata's database is the only one, every session's current one:
/// it neither refuses connections nor moves.
const OPTIONS: &[&str] = &[
    "ALTER DATABASE {db} CONNECTION LIMIT 5",
    "ALTER DATABASE {db} WITH CONNECTION LIMIT = 6 IS_TEMPLATE true",
    FLAGS,
    "ALTER DATABASE {db} connection_limit DEFAULT",
    FLAGS,
    "ALTER DATABASE {db} IS_TEMPLATE DEFAULT ALLOW_CONNECTIONS DEFAULT",
    FLAGS,
    "ALTER DATABASE {db} is_template = ON",
    "ALTER DATABASE {db} is_template 'off'",
    "ALTER DATABASE {db} is_template 1 CONNECTION LIMIT +3",
    FLAGS,
    "ALTER DATABASE {db} CONNECTION LIMIT 2147483647",
    FLAGS,
    "ALTER DATABASE {db} CONNECTION LIMIT -2",
    "ALTER DATABASE {db} CONNECTION LIMIT 'x'",
    "ALTER DATABASE {db} CONNECTION LIMIT 1.5",
    "ALTER DATABASE {db} CONNECTION LIMIT 99999999999",
    "ALTER DATABASE {db} ALLOW_CONNECTIONS false",
    "ALTER DATABASE {db} ALLOW_CONNECTIONS 0",
    "ALTER DATABASE {db} ALLOW_CONNECTIONS true",
    "ALTER DATABASE {db} ALLOW_CONNECTIONS 'yes'",
    "ALTER DATABASE {db} ALLOW_CONNECTIONS 2",
    "ALTER DATABASE {db} CONNECTION LIMIT 'x' ALLOW_CONNECTIONS 'y'",
    "ALTER DATABASE {db} IS_TEMPLATE 'y' CONNECTION LIMIT -5",
    "ALTER DATABASE nosuch IS_TEMPLATE 'y'",
    "ALTER DATABASE nosuch CONNECTION LIMIT -5",
    "ALTER DATABASE nosuch ALLOW_CONNECTIONS false",
    "ALTER DATABASE nosuch",
    "ALTER DATABASE {db}",
    "ALTER DATABASE {db} WITH",
    "ALTER DATABASE {db} IS_TEMPLATE",
    "ALTER DATABASE {db} CONNECTION LIMIT 1 CONNECTION LIMIT 2",
    "ALTER DATABASE {db} is_template true IS_TEMPLATE false",
    "ALTER DATABASE {db} \"IS_TEMPLATE\" true",
    "ALTER DATABASE {db} FOO 1",
    "ALTER DATABASE {db} OWNER = vd_a",
    "ALTER DATABASE {db} ENCODING 'UTF8'",
    "ALTER DATABASE {db} SELECT 1",
    "ALTER DATABASE {db} FOO 1 TABLESPACE",
    "ALTER DATABASE {db} is_template TRUE, connection_limit 1",
    "ALTER DATABASE {db} TABLESPACE pg_default CONNECTION LIMIT 1",
    "ALTER DATABASE {db} CONNECTION LIMIT 1 TABLESPACE pg_default TABLESPACE pg_default",
    "ALTER DATABASE {db} FOO 1 TABLESPACE pg_default",
    "ALTER DATABASE {db} WITH TABLESPACE pg_default",
    "ALTER DATABASE {db} TABLESPACE DEFAULT",
    "ALTER DATABASE {db} TABLESPACE 'pg_default'",
    "ALTER DATABASE {db} SET TABLESPACE pg_default",
    "ALTER DATABASE {db} SET TABLESPACE nosuch",
    "ALTER DATABASE {db} SET TABLESPACE 'pg_default'",
    "ALTER DATABASE {db} SET TABLESPACE DEFAULT",
    "ALTER DATABASE nosuch SET TABLESPACE pg_default",
    "ALTER DATABASE {db} REFRESH COLLATION VERSION",
    "ALTER DATABASE nosuch REFRESH COLLATION VERSION",
    "ALTER DATABASE {db} REFRESH COLLATION",
    "BEGIN",
    "ALTER DATABASE nosuch SET TABLESPACE pg_default",
    "ROLLBACK",
    "BEGIN",
    "ALTER DATABASE {db} CONNECTION LIMIT 4",
    FLAGS,
    "ROLLBACK",
    FLAGS,
    "BEGIN",
    "ALTER DATABASE {db} REFRESH COLLATION VERSION",
    "COMMIT",
    // A role that does not own the database, then one that does.
    "SET ROLE vd_a",
    "ALTER DATABASE {db}",
    "ALTER DATABASE {db} CONNECTION LIMIT 3",
    "ALTER DATABASE {db} ALLOW_CONNECTIONS false",
    "ALTER DATABASE {db} CONNECTION LIMIT -5",
    "ALTER DATABASE {db} SET TABLESPACE pg_default",
    "ALTER DATABASE {db} REFRESH COLLATION VERSION",
    "RESET ROLE",
    "ALTER DATABASE {db} OWNER TO vd_a",
    "SET ROLE vd_a",
    "ALTER DATABASE {db} CONNECTION LIMIT 3 IS_TEMPLATE true",
    "ALTER DATABASE {db} ALLOW_CONNECTIONS false",
    "ALTER DATABASE {db} SET TABLESPACE pg_default",
    "ALTER DATABASE {db} REFRESH COLLATION VERSION",
    "RESET ROLE",
    FLAGS,
    "ALTER DATABASE {db} OWNER TO postgres",
    "ALTER DATABASE {db} CONNECTION LIMIT -1 IS_TEMPLATE false",
    FLAGS,
];

/// Logs `user` in to `db` and asks who it is: the error as Postgres sends it otherwise.
async fn login(dsn: &str, db: &str, user: &str) -> String {
    match tokio_postgres::connect(&format!("{dsn} user={user} dbname={db}"), NoTls).await {
        Ok((client, connection)) => {
            tokio::spawn(connection);
            match scalar(&client, "SELECT current_user").await {
                Ok(user) => format!("ok {user}"),
                Err(e) => format!("? {e}"),
            }
        }
        Err(e) => match e.as_db_error() {
            Some(db) => format!(
                "{} {} {} / {}",
                db.severity(),
                db.code().code(),
                db.message(),
                db.detail().unwrap_or("")
            ),
            None => format!("? {e}"),
        },
    }
}

/// The script's answers, then the logins', on the server at `dsn`.
async fn transcript(dsn: &str) -> Result<Vec<String>> {
    let (client, notices) = connect_noticed(dsn).await?;
    let db = scalar(&client, "SELECT current_database()").await?;
    for sql in CLEANUP {
        let _ = client.simple_query(&sql.replace("{db}", &db)).await;
    }
    notices.lock().expect("notices").clear();
    let mut out = Vec::new();
    let mut step = async |sql: &str| {
        let sql = sql.replace("{db}", &db);
        let answered = answer(&client, &notices, &sql).await;
        out.push(format!("{sql}\n  {answered}"));
    };
    for sql in SCRIPT.iter().chain(OPTIONS) {
        step(sql).await;
    }
    step("REVOKE CONNECT ON DATABASE {db} FROM PUBLIC").await;
    step("GRANT CONNECT ON DATABASE {db} TO vd_b").await;
    let mut logins = Vec::new();
    for user in ["vd_a", "vd_b", "vd_c", "vd_m"] {
        logins.push((user, login(dsn, &db, user).await));
    }
    step("GRANT CONNECT ON DATABASE {db} TO PUBLIC").await;
    logins.push(("vd_a", login(dsn, &db, "vd_a").await));
    // No room for any role but a superuser, whatever else is connected.
    step("ALTER DATABASE {db} CONNECTION LIMIT 0").await;
    logins.push(("vd_a", login(dsn, &db, "vd_a").await));
    logins.push(("postgres", login(dsn, &db, "postgres").await));
    step("ALTER DATABASE {db} CONNECTION LIMIT -1").await;
    logins.push(("vd_a", login(dsn, &db, "vd_a").await));
    for (user, answered) in logins {
        out.push(format!("login {user}\n  {answered}"));
    }
    for sql in CLEANUP {
        let _ = client.simple_query(&sql.replace("{db}", &db)).await;
    }
    let left = scalar(
        &client,
        &format!(
            "SELECT count(*) FROM pg_roles WHERE rolname IN ('{}')",
            ROLES.join("', '")
        ),
    )
    .await?;
    out.push(format!("roles left: {left}"));
    Ok(out)
}

pub async fn checks(report: &mut Report) {
    let result = async {
        let strata = transcript(&aggregator()?).await?;
        let postgres = transcript(&meta()?).await?;
        // Both sides refusing alike would hide the checks.
        let all = strata.join("\n");
        anyhow::ensure!(
            all.contains("login vd_a\n  FATAL 42501 permission denied for database")
                && all.contains("login vd_m\n  ok vd_m")
                && all.contains("OWNER TO vd_b\n  ok")
                && all.contains("{=T/vd_a,vd_a=CTc/vd_a")
                && all.contains("FATAL 53300 too many connections for database")
                && all.contains("CONNECTION LIMIT 3 IS_TEMPLATE true\n  ok")
                && all.contains("login postgres\n  ok postgres")
                && all.contains("roles left: 0"),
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
        Ok(format!("{} statements and logins", strata.len()))
    }
    .await;
    report.detail(
        "The database's privileges and owner as Postgres keeps them: GRANT and REVOKE ON \
         DATABASE, datacl, has_database_privilege, ALTER DATABASE OWNER TO, SET and RENAME, \
         its options, SET TABLESPACE and REFRESH COLLATION VERSION, pg_database_owner, DROP \
         ROLE, REASSIGN and DROP OWNED; logins need CONNECT and room under CONNECTION LIMIT",
        result,
    );
}
