//! Set operations of a timetz beside a time (6h-6b-6), part of T4: Postgres casts the time to
//! timetz (time_timetz, the session zone's offset) and the column is a timetz, where DataFusion's
//! union refused an Int64 beside a Time64 (XX000). On strata and meta's Postgres 17 alike, in the
//! session zone UTC, of literals, NULLs and the rowstore's and the columnstore's columns.

use anyhow::{Result, ensure};

use crate::common::*;
use crate::sql::{Ctx, answered, wait_flushed};

const COLUMNS: &str = "k int PRIMARY KEY, t timetz NOT NULL, u time";

const ROWS: &str = "INSERT INTO {} VALUES (1, '12:00+02', '01:00'), (2, '13:00+01', NULL)";

/// Each of the rowstore's table and the columnstore's, `{}`.
const STATEMENTS: &[&str] = &[
    "SELECT t FROM {} UNION SELECT time '01:00' ORDER BY 1",
    "SELECT time '01:00' UNION SELECT t FROM {} ORDER BY 1",
    "SELECT t FROM {} UNION SELECT u FROM {} ORDER BY 1",
    "SELECT u FROM {} UNION ALL SELECT t FROM {} ORDER BY 1",
    "SELECT t FROM {} INTERSECT SELECT u FROM {} ORDER BY 1",
    "SELECT t FROM {} EXCEPT SELECT u FROM {} ORDER BY 1",
    "SELECT t FROM {} UNION SELECT NULL::time ORDER BY 1",
    "SELECT t FROM {} UNION SELECT NULL ORDER BY 1",
    "SELECT k, t FROM {} UNION SELECT 3, '01:00'::time ORDER BY 1",
    "SELECT pg_typeof(x) FROM (SELECT u FROM {} UNION SELECT t FROM {}) s(x) GROUP BY 1",
];

/// Of no table.
const LITERALS: &[&str] = &[
    "SELECT timetz '12:00+02' UNION SELECT time '01:00' ORDER BY 1",
    "SELECT time '01:00' UNION SELECT timetz '12:00+02' ORDER BY 1",
    "SELECT timetz '12:00+02' UNION ALL SELECT time '01:00' UNION SELECT NULL ORDER BY 1",
    "SELECT timetz '12:00+02' UNION SELECT NULL::time ORDER BY 1",
    "SELECT timetz '12:00+02' UNION SELECT '01:00' ORDER BY 1",
    "SELECT time '01:00' UNION SELECT 1",
];

pub(crate) async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    let tables = format!(
        "CREATE TABLE st_r ({COLUMNS}); CREATE TABLE st_c ({COLUMNS}) \
         WITH (storage = 'columnstore'); {}; {}",
        ROWS.replace("{}", "st_r"),
        ROWS.replace("{}", "st_c"),
    );
    exec(&ctx.agg, &tables).await?;
    let result = async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS set_types_oracle CASCADE; CREATE SCHEMA set_types_oracle; \
                 SET search_path = set_types_oracle; {}; RESET search_path",
                tables.replace(" WITH (storage = 'columnstore')", "")
            ))
            .await?;
        let strata_client = connect(&aggregator()?).await?;
        let oracle = connect(&meta()?).await?;
        exec(
            &oracle,
            "SET search_path = set_types_oracle; SET TimeZone = 'UTC'",
        )
        .await?;
        wait_flushed(ctx, "st_c").await?;
        let statements: Vec<String> = (["st_r", "st_c"].into_iter())
            .flat_map(|t| STATEMENTS.iter().map(move |s| s.replace("{}", t)))
            .chain(LITERALS.iter().map(|s| s.to_string()))
            .collect();
        let statements: Vec<&str> = statements.iter().map(String::as_str).collect();
        let strata = answered(&strata_client, &statements, true).await;
        let postgres = answered(&oracle, &statements, true).await;
        let differs: Vec<String> = (strata.iter().zip(&postgres))
            .filter(|(a, b)| a != b)
            .map(|(a, b)| format!("strata    {a}\n  postgres  {b}"))
            .collect();
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    }
    .await;
    report.check(
        "a set operation of a timetz beside a time is a timetz, the time cast in the session's \
         zone as Postgres's time_timetz, of literals, NULLs and the rowstore's and the \
         columnstore's columns",
        result,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA set_types_oracle CASCADE")
        .await;
    exec(&ctx.agg, "DROP TABLE st_r; DROP TABLE st_c").await?;
    Ok(())
}
