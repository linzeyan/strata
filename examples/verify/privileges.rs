//! Object privileges (design.md D80), part of T4: one script of GRANT, REVOKE, ALTER … OWNER TO
//! and DROP ROLE runs on strata and on meta's Postgres, and each statement must answer alike: its
//! SQLSTATE, message, DETAIL, HINT, the WARNINGs and NOTICEs it raises, and the rows of the queries
//! between (pg_class's relowner and relacl, pg_namespace's, has_table_privilege,
//! has_schema_privilege, psql's \dp and \dn+).

use anyhow::Result;

use crate::common::*;
use crate::roles::{answer, connect_noticed};

/// The relations and roles the script makes, all `vp`-prefixed.
const CLEANUP: &[&str] = &[
    "DROP VIEW IF EXISTS vp_v",
    "DROP TABLE IF EXISTS vp_t, vp_u",
    "REVOKE ALL ON SCHEMA public FROM vp_owner CASCADE",
    "REVOKE ALL ON SCHEMA public FROM vp_a CASCADE",
    "DROP ROLE IF EXISTS vp_owner, vp_a, vp_b, vp_c, \"vp_Mixed\"",
];

const CLASSES: &str = "SELECT relname, pg_get_userbyid(relowner), relacl FROM pg_class \
                       WHERE relname LIKE 'vp%' ORDER BY 1";
const NAMESPACES: &str = "SELECT nspname, pg_get_userbyid(nspowner), nspacl FROM pg_namespace \
                          WHERE nspname = 'public'";

/// psql 17's `\dp vp*`.
pub(crate) const DP: &str = r#"SELECT n.nspname as "Schema",
  c.relname as "Name",
  CASE c.relkind WHEN 'r' THEN 'table' WHEN 'v' THEN 'view' WHEN 'm' THEN 'materialized view' WHEN 'S' THEN 'sequence' WHEN 'f' THEN 'foreign table' WHEN 'p' THEN 'partitioned table' END as "Type",
  CASE WHEN pg_catalog.array_length(c.relacl, 1) = 0 THEN '(none)' ELSE pg_catalog.array_to_string(c.relacl, E'\n') END AS "Access privileges",
  pg_catalog.array_to_string(ARRAY(
    SELECT attname || E':\n  ' || pg_catalog.array_to_string(attacl, E'\n  ')
    FROM pg_catalog.pg_attribute a
    WHERE attrelid = c.oid AND NOT attisdropped AND attacl IS NOT NULL
  ), E'\n') AS "Column privileges",
  pg_catalog.array_to_string(ARRAY(
    SELECT polname
    || CASE WHEN NOT polpermissive THEN
       E' (RESTRICTIVE)'
       ELSE '' END
    || CASE WHEN polcmd != '*' THEN
           E' (' || polcmd::pg_catalog.text || E'):'
       ELSE E':'
       END
    || CASE WHEN polqual IS NOT NULL THEN
           E'\n  (u): ' || pg_catalog.pg_get_expr(polqual, polrelid)
       ELSE E''
       END
    || CASE WHEN polwithcheck IS NOT NULL THEN
           E'\n  (c): ' || pg_catalog.pg_get_expr(polwithcheck, polrelid)
       ELSE E''
       END    || CASE WHEN polroles <> '{0}' THEN
           E'\n  to: ' || pg_catalog.array_to_string(
               ARRAY(
                   SELECT rolname
                   FROM pg_catalog.pg_roles
                   WHERE oid = ANY (polroles)
                   ORDER BY 1
               ), E', ')
       ELSE E''
       END
    FROM pg_catalog.pg_policy pol
    WHERE polrelid = c.oid), E'\n')
    AS "Policies"
FROM pg_catalog.pg_class c
     LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r','v','m','S','f','p')
  AND c.relname OPERATOR(pg_catalog.~) '^(vp.*)$' COLLATE pg_catalog.default
  AND pg_catalog.pg_table_is_visible(c.oid)
ORDER BY 1, 2;"#;

/// psql 17's `\dn+ public`.
const DN: &str = r#"SELECT n.nspname AS "Name",
  pg_catalog.pg_get_userbyid(n.nspowner) AS "Owner",
  CASE WHEN pg_catalog.array_length(n.nspacl, 1) = 0 THEN '(none)' ELSE pg_catalog.array_to_string(n.nspacl, E'\n') END AS "Access privileges",
  pg_catalog.obj_description(n.oid, 'pg_namespace') AS "Description"
FROM pg_catalog.pg_namespace n
WHERE n.nspname OPERATOR(pg_catalog.~) '^(public)$' COLLATE pg_catalog.default
ORDER BY 1;"#;

const SCRIPT: &[&str] = &[
    "CREATE ROLE vp_owner",
    "CREATE ROLE vp_a",
    "CREATE ROLE vp_b",
    "CREATE ROLE vp_c",
    "CREATE ROLE \"vp_Mixed\"",
    // PUBLIC creates nothing in public since Postgres 15.
    "GRANT CREATE ON SCHEMA public TO vp_owner",
    "SET ROLE vp_owner",
    "CREATE TABLE vp_t (a int)",
    "CREATE TABLE vp_u (a int PRIMARY KEY)",
    "CREATE INDEX vp_u_i ON vp_u (a)",
    "CREATE VIEW vp_v AS SELECT a FROM vp_t",
    "RESET ROLE",
    CLASSES,
    NAMESPACES,
    // GRANT, and what it refuses, in the order Postgres checks.
    "GRANT SELECT ON vp_t TO vp_a",
    "GRANT SELECT, INSERT ON TABLE vp_t TO vp_b WITH GRANT OPTION",
    "GRANT ALL ON vp_u TO PUBLIC",
    "GRANT ALL PRIVILEGES ON vp_v TO \"vp_Mixed\"",
    "GRANT RULE ON vp_t TO vp_a",
    "GRANT SELECT ON vp_nosuch TO vp_a",
    "GRANT SELECT ON public.vp_nosuch TO vp_a",
    "GRANT SELECT ON nosuch.vp_t TO vp_a",
    "GRANT SELECT ON vp_u_i TO vp_a",
    "GRANT SELECT ON vp_t TO vp_nosuch",
    "GRANT FOO ON vp_t TO vp_a",
    "GRANT USAGE ON vp_t TO vp_a",
    "GRANT CREATE ON vp_t TO vp_a",
    "GRANT SELECT ON SCHEMA public TO vp_a",
    "GRANT SELECT (a) ON SCHEMA public TO vp_a",
    "GRANT SELECT ON vp_t TO PUBLIC WITH GRANT OPTION",
    "GRANT SELECT ON vp_t TO vp_a GRANTED BY vp_b",
    "GRANT SELECT ON ALL TABLES IN SCHEMA nosuch TO vp_a",
    "GRANT SELECT ON ALL TABLES IN SCHEMA public TO vp_c",
    CLASSES,
    "REVOKE SELECT ON ALL TABLES IN SCHEMA public FROM vp_c",
    CLASSES,
    // A grantor with grant options, and without.
    "SET ROLE vp_b",
    "GRANT SELECT ON vp_t TO vp_c",
    "GRANT UPDATE ON vp_t TO vp_c",
    "GRANT SELECT, UPDATE ON vp_t TO vp_c",
    "GRANT ALL ON vp_t TO vp_c",
    "GRANT SELECT ON vp_u TO vp_c",
    "GRANT SELECT ON vp_v TO vp_c",
    "REVOKE SELECT ON vp_t FROM vp_a",
    "REVOKE DELETE ON vp_t FROM vp_c",
    "REVOKE SELECT ON vp_v FROM vp_c",
    "GRANT SELECT ON vp_t TO vp_owner",
    "GRANT SELECT ON vp_t TO vp_b WITH GRANT OPTION",
    "RESET ROLE",
    CLASSES,
    // REVOKE and what depends on a grant option.
    "REVOKE SELECT ON vp_t FROM vp_b",
    "REVOKE GRANT OPTION FOR INSERT ON vp_t FROM vp_b",
    "REVOKE GRANT OPTION FOR INSERT ON vp_t FROM vp_b CASCADE",
    CLASSES,
    "REVOKE SELECT ON vp_t FROM vp_b CASCADE",
    "REVOKE ALL ON vp_u FROM PUBLIC",
    "REVOKE SELECT ON vp_t FROM vp_nosuch",
    "REVOKE SELECT ON vp_t FROM vp_a GRANTED BY vp_a",
    CLASSES,
    // Checking privileges.
    "SELECT has_table_privilege('vp_a', 'vp_t', 'SELECT'), \
     has_table_privilege('vp_a', 'vp_t', 'INSERT'), \
     has_table_privilege('vp_c', 'vp_t', 'select, update'), \
     has_table_privilege('vp_b', 'vp_t', 'insert with grant option'), \
     has_table_privilege('vp_owner', 'vp_t', 'TRUNCATE WITH GRANT OPTION'), \
     has_table_privilege('public', 'vp_u', 'SELECT'), \
     has_table_privilege('vp_t', 'SELECT,INSERT'), \
     has_table_privilege('vp_a', 'vp_t', ' rule ')",
    "SELECT has_table_privilege('vp_a', 'pg_class', 'SELECT'), \
     has_table_privilege('vp_a', 'pg_class', 'UPDATE'), \
     has_table_privilege('vp_a', 'public.vp_v', 'SELECT'), \
     has_table_privilege('vp_a', 999999, 'SELECT'), \
     has_table_privilege('vp_a', 'vp_t', NULL)",
    "SELECT has_table_privilege('vp_a', 'vp_t', 'FOO')",
    "SELECT has_table_privilege('vp_a', 'vp_t', 'SELECT, USAGE')",
    "SELECT has_table_privilege('vp_nosuch', 'vp_t', 'SELECT')",
    "SELECT has_table_privilege('vp_a', 'vp_nosuch', 'SELECT')",
    "SELECT has_schema_privilege('vp_a', 'public', 'USAGE'), \
     has_schema_privilege('vp_a', 'public', 'CREATE'), \
     has_schema_privilege('vp_owner', 'public', 'create with grant option'), \
     has_schema_privilege('vp_owner', 'public', 'CREATE'), \
     has_schema_privilege('vp_a', 'pg_catalog', 'USAGE'), \
     has_schema_privilege('public', 'USAGE')",
    "SELECT has_schema_privilege('vp_a', 'nosuch', 'USAGE')",
    "SELECT has_schema_privilege('vp_a', 'public', 'SELECT')",
    "SET ROLE vp_a",
    "SELECT has_table_privilege('vp_t', 'SELECT'), has_table_privilege('vp_u', 'SELECT'), \
     has_schema_privilege('public', 'CREATE')",
    "RESET ROLE",
    // Postgres's roles that read or write every table.
    "GRANT pg_read_all_data TO vp_c",
    "SELECT has_table_privilege('vp_c', 'vp_v', 'SELECT'), \
     has_table_privilege('vp_c', 'vp_v', 'INSERT'), has_schema_privilege('vp_c', 'public', 'USAGE')",
    "REVOKE pg_read_all_data FROM vp_c",
    "GRANT pg_write_all_data TO vp_c",
    "SELECT has_table_privilege('vp_c', 'vp_v', 'INSERT, DELETE'), \
     has_table_privilege('vp_c', 'vp_v', 'SELECT'), has_table_privilege('vp_c', 'vp_v', 'TRUNCATE')",
    "REVOKE pg_write_all_data FROM vp_c",
    // The public schema.
    "GRANT CREATE ON SCHEMA public TO vp_a WITH GRANT OPTION",
    "GRANT USAGE ON SCHEMA nosuch TO vp_a",
    "SET ROLE vp_a",
    "GRANT CREATE ON SCHEMA public TO vp_b",
    "GRANT USAGE ON SCHEMA public TO vp_b",
    "RESET ROLE",
    NAMESPACES,
    DN,
    "REVOKE CREATE ON SCHEMA public FROM vp_a",
    "REVOKE CREATE ON SCHEMA public FROM vp_a CASCADE",
    NAMESPACES,
    // Owners.
    "ALTER TABLE vp_t OWNER TO vp_a",
    CLASSES,
    "SET ROLE vp_b",
    "ALTER TABLE vp_u OWNER TO vp_b",
    "RESET ROLE",
    "GRANT vp_owner TO vp_b",
    "SET ROLE vp_b",
    "ALTER TABLE vp_u OWNER TO vp_c",
    "RESET ROLE",
    "GRANT vp_c TO vp_b",
    "SET ROLE vp_b",
    "ALTER TABLE vp_u OWNER TO vp_c",
    "ALTER VIEW vp_t OWNER TO vp_b",
    "ALTER VIEW vp_u OWNER TO vp_b",
    "ALTER TABLE vp_u OWNER TO vp_b",
    "RESET ROLE",
    "ALTER TABLE vp_v OWNER TO vp_c",
    "ALTER TABLE vp_nosuch OWNER TO vp_a",
    "ALTER TABLE IF EXISTS vp_nosuch OWNER TO vp_a",
    "ALTER TABLE vp_t OWNER TO vp_nosuch",
    "ALTER TABLE vp_t OWNER TO public",
    "ALTER TABLE vp_t OWNER TO CURRENT_USER",
    "ALTER VIEW vp_v OWNER TO \"vp_Mixed\"",
    CLASSES,
    // A block's own grants, seen by its statements and gone with it.
    "BEGIN",
    "GRANT SELECT ON vp_u TO vp_a",
    "ALTER TABLE vp_u OWNER TO vp_c",
    CLASSES,
    "SELECT has_table_privilege('vp_a', 'vp_u', 'SELECT')",
    "ROLLBACK",
    CLASSES,
    "SELECT has_table_privilege('vp_a', 'vp_u', 'SELECT')",
    "BEGIN",
    "GRANT INSERT ON vp_t TO vp_a",
    "COMMIT",
    "SELECT has_table_privilege('vp_a', 'vp_t', 'INSERT')",
    DP,
    // What DROP ROLE finds depending on a role.
    "DROP ROLE vp_a",
    "DROP ROLE vp_b",
    "DROP ROLE vp_c",
    "DROP ROLE \"vp_Mixed\"",
    "DROP ROLE vp_owner",
    "DROP VIEW vp_v",
    "DROP ROLE \"vp_Mixed\"",
    "DROP TABLE vp_t",
    "DROP ROLE vp_a",
    "SELECT count(*) FROM pg_class WHERE relname LIKE 'vp%'",
];

/// The script's answers on the server at `dsn`.
async fn transcript(dsn: &str) -> Result<Vec<String>> {
    let (client, notices) = connect_noticed(dsn).await?;
    for sql in CLEANUP {
        let _ = client.simple_query(sql).await;
    }
    notices.lock().expect("notices").clear();
    let mut out = Vec::new();
    for sql in SCRIPT.iter().chain(CLEANUP) {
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
        // Both sides refusing alike would hide the privileges: the grants must have been made,
        // and DROP ROLE must have found them.
        let all = strata.join("\n");
        anyhow::ensure!(
            all.contains("vp_a=r/vp_owner")
                && all.contains("owner of table vp_u")
                && all.contains("privileges for schema public"),
            "the grants did not happen as the script means them:\n{all}"
        );
        anyhow::ensure!(
            differs.is_empty() && strata.len() == postgres.len(),
            "{} of {} statements differ:\n{}",
            differs.len(),
            strata.len(),
            differs.join("\n")
        );
        // Dropping a relation forgets its privileges: no row of meta's outlives its relation.
        let meta = connect(&meta()?).await?;
        let orphans = scalar(
            &meta,
            "SELECT count(*) FROM strata_privileges p WHERE class = 'r' AND NOT EXISTS \
             (SELECT FROM strata_tables WHERE created = p.id UNION ALL \
              SELECT FROM strata_views WHERE created = p.id)",
        )
        .await?;
        anyhow::ensure!(orphans == "0", "{orphans} privileges of relations gone");
        Ok(format!("{} statements", strata.len()))
    }
    .await;
    report.detail(
        "privileges as Postgres has them: GRANT and REVOKE on tables, views and schema public, \
         grant options and CASCADE, ALTER … OWNER TO, their errors and WARNINGs; relowner, relacl, \
         nspacl, has_table_privilege, has_schema_privilege, \\dp, \\dn+; DROP ROLE's dependencies",
        result,
    );
}
