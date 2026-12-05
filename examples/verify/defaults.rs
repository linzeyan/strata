//! Default privileges (design.md D85), part of T4: the script runs on strata and on meta's
//! Postgres and must answer alike, statement by statement: ALTER DEFAULT PRIVILEGES for every
//! schema and IN SCHEMA, FOR ROLE, its errors, pg_default_acl and psql's `\ddp`; the ACLs new
//! tables and views take, and checks by them; DROP ROLE's lines, REASSIGN OWNED, which leaves
//! them, and DROP OWNED, which drops a role's and revokes from it in others'.

use anyhow::Result;

use crate::common::*;
use crate::roles::{answer, connect_noticed};

const ROLES: [&str; 4] = ["vf_a", "vf_b", "vf_c", "Vf Q"];

/// Leaves both servers as they were, a run that failed half way included. One role per DROP
/// OWNED: Postgres 17 fails one of several roles when one owns an entry that names another
/// ("could not find tuple for default ACL").
const CLEANUP: &[&str] = &[
    "DROP VIEW IF EXISTS vf_v1",
    "DROP TABLE IF EXISTS vf_t1, vf_t2, vf_t3, vf_t4, vf_t5, vf_t6, vf_t7, vf_t8",
    "DROP OWNED BY vf_a",
    "DROP OWNED BY vf_b",
    "DROP OWNED BY vf_c",
    "DROP OWNED BY \"Vf Q\"",
    "DROP ROLE IF EXISTS vf_a, vf_b, vf_c, \"Vf Q\"",
];

const DEFAULTS: &str = "SELECT pg_get_userbyid(defaclrole), defaclnamespace, defaclobjtype, \
                        defaclacl FROM pg_default_acl ORDER BY oid";
const RELATIONS: &str = "SELECT relname, pg_get_userbyid(relowner), relacl FROM pg_class \
                         WHERE relname LIKE 'vf\\_%' ORDER BY 1";
/// psql's `\ddp`.
const DDP: &str = "SELECT pg_catalog.pg_get_userbyid(d.defaclrole) AS \"Owner\", \
                   n.nspname AS \"Schema\", CASE d.defaclobjtype WHEN 'r' THEN 'table' \
                   WHEN 'S' THEN 'sequence' WHEN 'f' THEN 'function' WHEN 'T' THEN 'type' \
                   WHEN 'n' THEN 'schema' END AS \"Type\", \
                   pg_catalog.array_to_string(d.defaclacl, E'\\n') AS \"Access privileges\" \
                   FROM pg_catalog.pg_default_acl d \
                   LEFT JOIN pg_catalog.pg_namespace n ON n.oid = d.defaclnamespace \
                   ORDER BY 1, 2, 3";

const SCRIPT: &[&str] = &[
    "CREATE ROLE vf_a",
    "CREATE ROLE vf_b",
    "CREATE ROLE vf_c",
    "CREATE ROLE \"Vf Q\"",
    "GRANT CREATE ON SCHEMA public TO vf_a, vf_b, \"Vf Q\"",
    DEFAULTS,
    // Every schema's start from acldefault, and go when they are it again; IN SCHEMA's start
    // empty, and go when empty. The ACL is kept sorted, the grantor always the role.
    "ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO vf_c",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a GRANT SELECT, INSERT ON TABLES TO vf_c \
     WITH GRANT OPTION",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a IN SCHEMA public GRANT UPDATE ON TABLES TO vf_b",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a REVOKE DELETE ON TABLES FROM vf_a",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a GRANT USAGE ON SEQUENCES TO vf_c",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a GRANT EXECUTE ON FUNCTIONS TO vf_c",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a REVOKE EXECUTE ON ROUTINES FROM PUBLIC",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a GRANT USAGE ON TYPES TO vf_c",
    "ALTER DEFAULT PRIVILEGES FOR USER vf_a GRANT USAGE ON SCHEMAS TO GROUP vf_c",
    "ALTER DEFAULT PRIVILEGES FOR ROLE \"Vf Q\" GRANT SELECT ON TABLES TO vf_c",
    "ALTER DEFAULT PRIVILEGES FOR ROLE \"Vf Q\", vf_b IN SCHEMA public, public \
     GRANT SELECT ON TABLES TO vf_c",
    DEFAULTS,
    DDP,
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a IN SCHEMA public GRANT USAGE ON SCHEMAS TO vf_c",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a IN SCHEMA nosuch GRANT SELECT ON TABLES TO vf_c",
    "ALTER DEFAULT PRIVILEGES FOR ROLE nosuch GRANT SELECT ON TABLES TO vf_c",
    "ALTER DEFAULT PRIVILEGES FOR ROLE nosuch GRANT USAGE ON TABLES TO vf_c",
    "ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO nosuch",
    "ALTER DEFAULT PRIVILEGES GRANT USAGE ON TABLES TO nosuch",
    "ALTER DEFAULT PRIVILEGES GRANT SELECT ON FUNCTIONS TO vf_c",
    "ALTER DEFAULT PRIVILEGES GRANT SELECT ON TYPES TO vf_c",
    "ALTER DEFAULT PRIVILEGES GRANT SELECT ON SCHEMAS TO vf_c",
    "ALTER DEFAULT PRIVILEGES GRANT TRUNCATE ON SEQUENCES TO vf_c",
    "ALTER DEFAULT PRIVILEGES GRANT BOGUS ON TABLES TO vf_c",
    "ALTER DEFAULT PRIVILEGES GRANT SELECT (a) ON TABLES TO vf_c",
    "ALTER DEFAULT PRIVILEGES GRANT ALL (a) ON TABLES TO vf_c",
    "ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO PUBLIC WITH GRANT OPTION",
    "ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO vf_c GRANTED BY vf_a",
    "ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLE TO vf_c",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a FOR ROLE vf_b GRANT SELECT ON TABLES TO vf_c",
    "ALTER DEFAULT PRIVILEGES IN SCHEMA public IN SCHEMA public GRANT SELECT ON TABLES TO vf_c",
    "ALTER DEFAULT PRIVILEGES FOR ROLE public GRANT SELECT ON TABLES TO vf_c",
    "ALTER DEFAULT PRIVILEGES FOR ROLE CURRENT_USER REVOKE SELECT ON TABLES FROM vf_c CASCADE",
    "ALTER DEFAULT PRIVILEGES REVOKE SELECT ON TABLES FROM vf_c RESTRICT",
    "ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO vf_c",
    // FOR ROLE takes the role's privileges; a role's own, nothing.
    "SET ROLE vf_b",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a GRANT SELECT ON TABLES TO vf_c",
    "ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO vf_a",
    "CREATE TABLE vf_t3 (id int)",
    "RESET ROLE",
    "GRANT vf_a TO vf_b WITH INHERIT FALSE",
    "SET ROLE vf_b",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a GRANT SELECT ON TABLES TO vf_c",
    "RESET ROLE",
    "REVOKE vf_a FROM vf_b",
    "GRANT vf_a TO vf_b",
    "SET ROLE vf_b",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a GRANT TRUNCATE ON TABLES TO vf_c",
    "RESET ROLE",
    "REVOKE vf_a FROM vf_b",
    // New tables and views take every schema's merged with public's; columns none.
    "SET ROLE vf_a",
    "CREATE TABLE vf_t1 (id int, a int)",
    "CREATE VIEW vf_v1 AS SELECT id FROM vf_t1",
    "CREATE TABLE vf_t4 AS SELECT 1 AS id",
    "RESET ROLE",
    "CREATE TABLE vf_t2 (id int)",
    RELATIONS,
    "SELECT attname, attacl FROM pg_attribute WHERE attrelid = 'vf_t1'::regclass AND attnum > 0",
    "SET ROLE vf_c",
    "INSERT INTO vf_t1 VALUES (1, 2)",
    "SELECT * FROM vf_t1",
    "UPDATE vf_t1 SET a = 3",
    "SELECT * FROM vf_v1",
    "SELECT * FROM vf_t2",
    "SELECT * FROM vf_t3",
    "RESET ROLE",
    "SET ROLE vf_b",
    "UPDATE vf_t1 SET a = 3",
    "SELECT * FROM vf_t1",
    "RESET ROLE",
    // Every schema's emptied is kept, and leaves a new table nothing but public's.
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a REVOKE ALL ON TABLES FROM vf_a, vf_c",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a IN SCHEMA public REVOKE ALL ON TABLES FROM vf_b",
    DEFAULTS,
    "SET ROLE vf_a",
    "CREATE TABLE vf_t5 (id int)",
    "RESET ROLE",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a IN SCHEMA public GRANT SELECT ON TABLES TO vf_a \
     WITH GRANT OPTION",
    "SET ROLE vf_a",
    "CREATE TABLE vf_t6 (id int)",
    "RESET ROLE",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a GRANT ALL ON TABLES TO vf_a",
    "SET ROLE vf_a",
    "CREATE TABLE vf_t7 (id int)",
    "RESET ROLE",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a IN SCHEMA public REVOKE ALL ON TABLES FROM vf_a",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a IN SCHEMA public GRANT ALL ON TABLES TO vf_a",
    "SET ROLE vf_a",
    "CREATE TABLE vf_t8 (id int)",
    "RESET ROLE",
    RELATIONS,
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a GRANT SELECT ON TABLES TO PUBLIC, vf_c",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_a REVOKE GRANT OPTION FOR SELECT ON TABLES FROM vf_c",
    DEFAULTS,
    DDP,
    // DROP ROLE: by oid, the entries interleaved with the relations.
    "DROP ROLE vf_c",
    "DROP ROLE vf_b",
    "DROP ROLE vf_a",
    "DROP ROLE \"Vf Q\"",
    "REASSIGN OWNED BY vf_a TO vf_b",
    DEFAULTS,
    RELATIONS,
    // DROP OWNED revokes from a role in every entry, whoever runs it.
    "SET ROLE vf_c",
    "DROP OWNED BY vf_c",
    "RESET ROLE",
    "DROP OWNED BY vf_c",
    DEFAULTS,
    "DROP OWNED BY vf_a",
    DEFAULTS,
    "BEGIN",
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_b GRANT SELECT ON TABLES TO vf_c",
    DEFAULTS,
    "ROLLBACK",
    DEFAULTS,
    "ALTER DEFAULT PRIVILEGES FOR ROLE vf_b IN SCHEMA public GRANT SELECT ON TABLES TO vf_c",
    "DROP ROLE vf_c",
    "DROP OWNED BY vf_b",
    "DROP ROLE vf_c",
    DEFAULTS,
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
        let answered = answer(&client, &notices, sql).await;
        out.push(format!("{sql}\n  {answered}"));
    }
    for sql in CLEANUP {
        let _ = client.simple_query(sql).await;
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
    let entries = scalar(&client, "SELECT count(*) FROM pg_default_acl").await?;
    out.push(format!("default privileges left: {entries}"));
    Ok(out)
}

pub async fn checks(report: &mut Report) {
    let result = async {
        let strata = transcript(&aggregator()?).await?;
        let postgres = transcript(&meta()?).await?;
        // Both sides refusing alike would hide the checks.
        let all = strata.join("\n");
        anyhow::ensure!(
            all.contains("vf_t1|vf_a|{vf_a=arwDxtm/vf_a,vf_b=w/vf_a,vf_c=a*r*D/vf_a}")
                && all.contains(
                    "owner of default privileges on new relations belonging to role vf_a"
                )
                && all.contains("roles left: 0")
                && all.contains("default privileges left: 0"),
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
        "Default privileges as Postgres keeps them: ALTER DEFAULT PRIVILEGES, pg_default_acl, \
         \\ddp, the ACLs of new tables and views, DROP ROLE, REASSIGN and DROP OWNED",
        result,
    );
}
