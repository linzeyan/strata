//! information_schema (design.md D86, D89), part of T4: the script runs on strata and on meta's
//! Postgres and must answer alike, statement by statement: the views of roles and privileges,
//! enabled_roles, applicable_roles, administrable_role_authorizations, table_privileges,
//! role_table_grants, column_privileges and role_column_grants; those of schemas, relations and
//! constraints, schemata, tables, views, columns, table_constraints, key_column_usage,
//! referential_constraints, constraint_column_usage and check_constraints; each as every role
//! sees it, and pg_has_role, which they are defined by (D87). The same query as another role must
//! answer for that role: the plan cache keeps plans across roles.

use anyhow::Result;

use crate::common::*;
use crate::roles::{answer, connect_noticed};

const ROLES: [&str; 4] = ["vi_a", "vi_b", "vi_c", "vi_d"];

const CLEANUP: &[&str] = &[
    "DROP VIEW IF EXISTS vi_m, vi_n, vi_w, vi_s, vi_v",
    "DROP TABLE IF EXISTS vi_t, vi_u, vi_k, vi_p",
    "DROP OWNED BY vi_a",
    "DROP OWNED BY vi_b",
    "DROP OWNED BY vi_c",
    "DROP OWNED BY vi_d",
    "DROP ROLE IF EXISTS vi_a, vi_b, vi_c, vi_d",
];

const ENABLED: &str = "SELECT role_name FROM information_schema.enabled_roles \
                       WHERE role_name LIKE 'vi\\_%' ORDER BY 1";
const APPLICABLE: &str = "SELECT grantee, role_name, is_grantable \
                          FROM information_schema.applicable_roles \
                          WHERE grantee LIKE 'vi\\_%' OR role_name LIKE 'vi\\_%' \
                             OR role_name = 'pg_database_owner' ORDER BY 1, 2, 3";
const ADMINISTRABLE: &str = "SELECT grantee, role_name, is_grantable \
                             FROM information_schema.administrable_role_authorizations \
                             WHERE grantee LIKE 'vi\\_%' OR role_name LIKE 'vi\\_%' \
                             ORDER BY 1, 2, 3";
const TABLES: &str = "SELECT grantor, grantee, table_catalog = current_database(), table_schema, \
                      table_name, privilege_type, is_grantable, with_hierarchy \
                      FROM information_schema.table_privileges WHERE table_name LIKE 'vi\\_%' \
                      ORDER BY 5, 1, 2, 6";
const ROLE_TABLES: &str = "SELECT grantor, grantee, table_name, privilege_type, is_grantable \
                           FROM information_schema.role_table_grants \
                           WHERE table_name LIKE 'vi\\_%' ORDER BY 3, 1, 2, 4";
const COLUMNS: &str = "SELECT grantor, grantee, table_catalog = current_database(), \
                       table_schema, table_name, column_name, privilege_type, is_grantable \
                       FROM information_schema.column_privileges \
                       WHERE table_name LIKE 'vi\\_%' ORDER BY 5, 6, 1, 2, 7";
const ROLE_COLUMNS: &str = "SELECT grantor, grantee, table_name, column_name, privilege_type, \
                            is_grantable FROM information_schema.role_column_grants \
                            WHERE table_name LIKE 'vi\\_%' ORDER BY 3, 4, 1, 2, 5";

// Only the built-in schemas: the oracle's database also holds other suites' schemas.
const SCHEMATA: &str = "SELECT catalog_name = current_database(), schema_name, schema_owner, \
                        default_character_set_catalog, default_character_set_schema, \
                        default_character_set_name, sql_path FROM information_schema.schemata \
                        WHERE schema_name IN ('information_schema', 'pg_catalog', 'public') \
                        ORDER BY 2";
const RELATIONS: &str = "SELECT table_catalog = current_database(), table_schema, table_name, \
                         table_type, self_referencing_column_name, reference_generation, \
                         user_defined_type_catalog, user_defined_type_schema, \
                         user_defined_type_name, is_insertable_into, is_typed, commit_action \
                         FROM information_schema.tables WHERE table_name LIKE 'vi\\_%' \
                         ORDER BY 3";
const VIEW_RELATIONS: &str = "SELECT table_catalog = current_database(), table_schema, \
                              table_name, view_definition IS NULL, check_option, is_updatable, \
                              is_insertable_into, is_trigger_updatable, is_trigger_deletable, \
                              is_trigger_insertable_into FROM information_schema.views \
                              WHERE table_name LIKE 'vi\\_%' ORDER BY 3";
const RELATION_COLUMNS: &str = "SELECT table_catalog = current_database(), table_schema, \
                                table_name, column_name, ordinal_position, column_default, \
                                is_nullable, data_type, character_maximum_length, \
                                character_octet_length, numeric_precision, \
                                numeric_precision_radix, numeric_scale, datetime_precision, \
                                interval_type, interval_precision, character_set_catalog, \
                                character_set_schema, character_set_name, collation_catalog, \
                                collation_schema, collation_name, domain_catalog, domain_schema, \
                                domain_name, udt_catalog = current_database(), udt_schema, \
                                udt_name, scope_catalog, scope_schema, scope_name, \
                                maximum_cardinality, dtd_identifier, is_self_referencing, \
                                is_identity, identity_generation, identity_start, \
                                identity_increment, identity_maximum, identity_minimum, \
                                identity_cycle, is_generated, generation_expression, is_updatable \
                                FROM information_schema.columns WHERE table_name LIKE 'vi\\_%' \
                                ORDER BY 3, 5";
/// A NOT NULL's name holds its table's oid, which differs: `2200_16390_2_not_null`.
const TABLE_CONSTRAINTS: &str = "SELECT constraint_catalog = current_database(), \
                                 constraint_schema, \
                                 regexp_replace(constraint_name, '^2200_[0-9]+_', ''), \
                                 table_catalog = current_database(), table_schema, table_name, \
                                 constraint_type, is_deferrable, initially_deferred, enforced, \
                                 nulls_distinct FROM information_schema.table_constraints \
                                 WHERE table_name LIKE 'vi\\_%' ORDER BY 6, 3";
const KEY_COLUMNS: &str = "SELECT constraint_catalog = current_database(), constraint_schema, \
                           constraint_name, table_catalog = current_database(), table_schema, \
                           table_name, column_name, ordinal_position, \
                           position_in_unique_constraint FROM information_schema.key_column_usage \
                           WHERE table_name LIKE 'vi\\_%' ORDER BY 3, 8";
const REFERENTIAL: &str = "SELECT constraint_catalog = current_database(), constraint_schema, \
                           constraint_name, unique_constraint_catalog = current_database(), \
                           unique_constraint_schema, unique_constraint_name, match_option, \
                           update_rule, delete_rule FROM information_schema.referential_constraints \
                           WHERE constraint_name LIKE 'vi\\_%' ORDER BY 3";
const CONSTRAINT_COLUMNS: &str = "SELECT table_catalog = current_database(), table_schema, \
                                  table_name, column_name, \
                                  constraint_catalog = current_database(), constraint_schema, \
                                  constraint_name FROM information_schema.constraint_column_usage \
                                  WHERE table_name LIKE 'vi\\_%' ORDER BY 3, 4, 7";
const CHECKS: &str = "SELECT constraint_catalog = current_database(), constraint_schema, \
                      regexp_replace(constraint_name, '^2200_[0-9]+_', ''), check_clause \
                      FROM information_schema.check_constraints \
                      WHERE constraint_name LIKE 'vi\\_%' \
                         OR constraint_name LIKE '2200\\_' || 'vi_k'::regclass::oid || '\\_%' \
                         OR constraint_name LIKE '2200\\_' || 'vi_p'::regclass::oid || '\\_%' \
                      ORDER BY 3, 4";

const HAS_ROLE: &str = "SELECT pg_has_role('vi_a', 'USAGE'), \
                        pg_has_role('vi_a', 'USAGE WITH ADMIN OPTION'), \
                        pg_has_role('vi_b', 'member with grant option'), \
                        pg_has_role('vi_c', 'SET'), pg_has_role('vi_c', 'MEMBER')";

/// Every view, as the role the session is now.
const VIEWS: [&str; 16] = [
    ENABLED,
    APPLICABLE,
    ADMINISTRABLE,
    TABLES,
    ROLE_TABLES,
    COLUMNS,
    ROLE_COLUMNS,
    SCHEMATA,
    RELATIONS,
    VIEW_RELATIONS,
    RELATION_COLUMNS,
    TABLE_CONSTRAINTS,
    KEY_COLUMNS,
    REFERENTIAL,
    CONSTRAINT_COLUMNS,
    CHECKS,
];

const SETUP: &[&str] = &[
    "CREATE ROLE vi_a",
    "CREATE ROLE vi_b",
    "CREATE ROLE vi_c",
    "CREATE ROLE vi_d NOINHERIT",
    // vi_b has vi_a's privileges and may grant it; vi_d is a member without them.
    "GRANT vi_a TO vi_b WITH ADMIN OPTION",
    "GRANT vi_a TO vi_d",
    "GRANT vi_b TO vi_c",
    // A member that neither has vi_c's privileges nor may SET ROLE to it.
    "GRANT vi_c TO vi_d WITH INHERIT FALSE, SET FALSE",
    "GRANT CREATE ON SCHEMA public TO vi_a",
    "SET ROLE vi_a",
    "CREATE TABLE vi_t (id int, a int, b text)",
    "CREATE VIEW vi_v AS SELECT id, a FROM vi_t",
    "GRANT SELECT, UPDATE ON vi_t TO vi_c WITH GRANT OPTION",
    "GRANT INSERT (a), REFERENCES (b) ON vi_t TO vi_d",
    "GRANT SELECT (id) ON vi_t TO PUBLIC",
    "GRANT TRUNCATE, TRIGGER ON vi_v TO PUBLIC",
    // Keys, a foreign key, CHECKs, NOT NULLs, an identity, a default and a generated column; a
    // view on a view, one that is not updatable, one with a column that is not.
    "CREATE TABLE vi_p (id int PRIMARY KEY, code text, n numeric DEFAULT 1.5 CHECK (n > 0), \
     UNIQUE (id, code), UNIQUE NULLS NOT DISTINCT (id, n))",
    "CREATE TABLE vi_k (p int PRIMARY KEY REFERENCES vi_p (id) ON DELETE CASCADE \
     ON UPDATE SET NULL, t text NOT NULL, i bigint GENERATED BY DEFAULT AS IDENTITY, \
     f float8, s smallint DEFAULT 3, ts timestamptz, d date, b boolean, v int[], j jsonb, \
     r real, u uuid, g int GENERATED ALWAYS AS (p * 2) STORED, c varchar(10), \
     m numeric(8, 2), t3 timestamptz(3), t0 timestamp(0), CHECK (f > 0 AND s < 10))",
    "CREATE VIEW vi_s AS SELECT p, t AS tt, p + s AS q FROM vi_k WHERE p > 0",
    "CREATE VIEW vi_w AS SELECT * FROM vi_s",
    "GRANT SELECT ON vi_p TO vi_d",
    "GRANT UPDATE (t) ON vi_k TO vi_d",
    // A key's column seen through its own grant only.
    "GRANT REFERENCES (p) ON vi_k TO vi_d",
    "GRANT REFERENCES (q) ON vi_s TO vi_d",
    "RESET ROLE",
    "CREATE TABLE vi_u (id int)",
    "CREATE VIEW vi_n AS SELECT count(*) AS n FROM vi_u",
    // Updatable itself, but not its base.
    "CREATE VIEW vi_m AS SELECT n FROM vi_n",
    "GRANT SELECT ON vi_u TO vi_d",
    "GRANT UPDATE (id) ON vi_u TO vi_b",
    "SET ROLE vi_c",
    "GRANT SELECT ON vi_t TO vi_d",
    "GRANT UPDATE (a) ON vi_t TO vi_d WITH GRANT OPTION",
    "RESET ROLE",
];

/// The script's answers on the server at `dsn`.
async fn transcript(dsn: &str) -> Result<Vec<String>> {
    let (client, notices) = connect_noticed(dsn).await?;
    for sql in CLEANUP {
        let _ = client.simple_query(sql).await;
    }
    notices.lock().expect("notices").clear();
    let mut out = Vec::new();
    let mut step = async |sql: &str| {
        let answered = answer(&client, &notices, sql).await;
        out.push(format!("{sql}\n  {answered}"));
    };
    for sql in SETUP {
        step(sql).await;
    }
    // The same text as each role in turn.
    for role in ["postgres", "vi_a", "vi_b", "vi_c", "vi_d"] {
        step(&format!("SET ROLE {role}")).await;
        for sql in VIEWS {
            step(sql).await;
        }
        step(HAS_ROLE).await;
    }
    // Each privilege of each member in each role, by names and by oids.
    step(
        "SELECT r.rolname, m.rolname, pg_has_role(m.rolname, r.rolname, 'USAGE'), \
         pg_has_role(m.oid, r.oid, 'MEMBER'), pg_has_role(m.rolname, r.oid, 'SET'), \
         pg_has_role(m.oid, r.rolname, 'USAGE WITH ADMIN OPTION') \
         FROM pg_roles r, pg_roles m \
         WHERE r.rolname IN ('vi_a', 'vi_b', 'vi_c', 'vi_d', 'pg_database_owner', 'postgres') \
           AND m.rolname IN ('vi_a', 'vi_b', 'vi_c', 'vi_d', 'postgres') ORDER BY 1, 2",
    )
    .await;
    for sql in [
        "RESET ROLE",
        "SELECT pg_has_role('vi_a', 'MEMBER, SET'), pg_has_role('vi_a', ' usage , member ')",
        "SELECT rolname FROM pg_roles WHERE pg_has_role('vi_d', oid, 'MEMBER') ORDER BY 1",
        "SELECT pg_has_role('nosuch', 'USAGE')",
        "SELECT pg_has_role('nosuch', 'vi_a', 'USAGE')",
        "SELECT pg_has_role('public', 'vi_a', 'USAGE')",
        "SELECT pg_has_role('vi_a', 'public', 'USAGE')",
        "SELECT pg_has_role('vi_a', 'SELECT')",
        "SELECT pg_has_role('vi_a', 'USAGE WITH ADMIN')",
        "SELECT pg_has_role('vi_a', '')",
        "SELECT pg_has_role('vi_a', 'vi_a')",
        "SELECT pg_has_role('vi_a', NULL), pg_has_role(NULL, 'USAGE'), \
         pg_has_role('nosuch', 'vi_a', NULL)",
        "SELECT pg_has_role(99999, 'USAGE'), pg_has_role(99999, 'vi_a', 'USAGE'), \
         pg_has_role('vi_a', 99999, 'USAGE'), pg_has_role(10, 99999, 'USAGE')",
        "SELECT pg_has_role('vi_a', 'vi_a', 'USAGE WITH ADMIN OPTION'), \
         pg_has_role('vi_a', 'vi_a', 'MEMBER')",
    ] {
        step(sql).await;
    }
    step("RESET ROLE").await;
    step("REVOKE ALL ON vi_t FROM vi_c CASCADE").await;
    step("ALTER TABLE vi_t OWNER TO vi_d").await;
    step("REVOKE vi_a FROM vi_b").await;
    for sql in VIEWS {
        step(sql).await;
    }
    step("SET ROLE vi_d").await;
    step(TABLES).await;
    step(COLUMNS).await;
    step("RESET ROLE").await;
    step("SELECT count(*) > 0 FROM information_schema.table_privileges").await;
    // The leaves' types with their modifiers, the default collation of text, a generated
    // column's expression as Postgres prints it.
    step(
        "SELECT attname, atttypid, atttypmod, format_type(atttypid, atttypmod), attcollation \
         FROM pg_attribute WHERE attrelid = 'vi_k'::regclass AND attnum > 0 ORDER BY attnum",
    )
    .await;
    step(
        "SELECT adnum, pg_get_expr(adbin, adrelid) FROM pg_attrdef \
         WHERE adrelid = 'vi_k'::regclass ORDER BY adnum",
    )
    .await;
    step(
        "SELECT pg_get_viewdef('vi_s'::regclass) IS NOT NULL, pg_get_viewdef('vi_k'::regclass), \
         pg_get_viewdef(0)",
    )
    .await;
    step(
        "SELECT nspname, oid < 16384, has_schema_privilege(oid, 'USAGE') FROM pg_namespace \
         WHERE nspname IN ('information_schema', 'pg_catalog', 'public') ORDER BY 1",
    )
    .await;
    // A foreign key on a UNIQUE's columns in another order than its index's.
    step(
        "CREATE TABLE vi_q (id int PRIMARY KEY, c text, \
         FOREIGN KEY (c, id) REFERENCES vi_p (code, id) MATCH FULL)",
    )
    .await;
    step(KEY_COLUMNS).await;
    step(REFERENTIAL).await;
    step("DROP TABLE vi_q").await;
    step("SELECT * FROM information_schema.nosuch").await;
    // Its views and pg_catalog's relations are the system's, below the first user oid: a table
    // never shares an oid with one, nor its columns in pg_attribute.
    step(
        "SELECT n.nspname, count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname IN ('information_schema', 'pg_catalog') AND c.oid >= 16384 GROUP BY 1",
    )
    .await;
    step("SELECT attname FROM pg_attribute WHERE attrelid = 'vi_t'::regclass AND attnum > 0 ORDER BY attnum")
        .await;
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
    Ok(out)
}

pub async fn checks(report: &mut Report) {
    let result = async {
        let strata = transcript(&aggregator()?).await?;
        let postgres = transcript(&meta()?).await?;
        // Both sides answering nothing alike would hide the checks.
        let all = strata.join("\n");
        anyhow::ensure!(
            all.contains("vi_c|vi_d|t|public|vi_t|SELECT|NO|YES")
                && all.contains("vi_a|vi_d|vi_t|a|INSERT|NO")
                && all.contains("vi_b|vi_a|YES")
                && all.contains("vi_a|vi_d|f|t|t|t")
                && all.contains("t|public|vi_q_c_id_fkey|t|public|vi_q|c|1|2")
                && all.contains("t|public|vi_k_p_fkey|t|public|vi_p_pkey|NONE|SET NULL|CASCADE")
                && all.contains("t|public|vi_s|f|NONE|YES|YES|NO|NO|NO")
                && all.contains("t|public|vi_n|f|NONE|NO|NO|NO|NO|NO")
                && all.contains("t|public|vi_m|f|NONE|NO|NO|NO|NO|NO")
                && all.contains("t|public|vi_p_id_n_key|t|public|vi_p|UNIQUE|NO|NO|YES|NO")
                && all.contains("vi_k_check|((f > (0)::double precision) AND (s < 10))")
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
        Ok(format!("{} statements", strata.len()))
    }
    .await;
    report.detail(
        "information_schema as Postgres has it, as each role sees it: enabled_roles, \
         applicable_roles, administrable_role_authorizations, table_privileges, \
         role_table_grants, column_privileges, role_column_grants, schemata, tables, views, \
         columns, table_constraints, key_column_usage, referential_constraints, \
         constraint_column_usage and check_constraints; pg_has_role",
        result,
    );
}
