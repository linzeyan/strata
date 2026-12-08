//! The cluster's own statements through the extended protocol (6k), part of T4: REBALANCE
//! PARTITIONS, REMOVE LEAF, ADD LEAF, SPLIT PARTITIONS, BACKUP, RESTORE and CREATE MILESTONE
//! Parse, Describe and Execute as other statements do, each $n standing for a quoted string; and
//! REBALANCE PARTITIONS n TO 'host':port names where partitions go. Moves themselves are T11's
//! (verify-rebalance.sh): this cluster's partitions stay where they are.

use anyhow::{Result, bail, ensure};
use tokio_postgres::types::{ToSql, Type};

use crate::common::*;
use crate::sql::Ctx;

/// Statements Parse takes, and the types it describes their parameters with.
const DESCRIBED: &[(&str, &[Type])] = &[
    ("REBALANCE PARTITIONS", &[]),
    ("SPLIT PARTITIONS", &[]),
    ("REBALANCE PARTITIONS 0, 1 TO $1", &[Type::TEXT]),
    ("REMOVE LEAF $1", &[Type::TEXT]),
    ("REMOVE LEAF $1:5443", &[Type::TEXT]),
    (
        "ADD LEAF $1 PEER $2 WORKER $3",
        &[Type::TEXT, Type::TEXT, Type::TEXT],
    ),
    ("BACKUP DATABASE db TO S3 $1", &[Type::TEXT]),
    ("RESTORE db FROM S3 $1", &[Type::TEXT]),
    ("CREATE MILESTONE $1", &[Type::TEXT]),
    ("REMOVE LEAF '$1'", &[]),
    ("DROP LEAF $1", &[Type::TEXT]),
];

/// Statements Parse refuses, the types declared for their parameters, and the SQLSTATE.
const REFUSED_AT_PARSE: &[(&str, &[Type], &str)] = &[
    // A parameter stands for a quoted string, not a number or a name.
    ("REBALANCE PARTITIONS $1 TO 'leaf':5432", &[], "42601"),
    ("BACKUP DATABASE $1 TO S3 'b/p'", &[], "42601"),
    ("REMOVE LEAF $1 x", &[], "42601"),
    ("REBALANCE PARTITIONS 0 TO", &[], "42601"),
    ("REMOVE LEAF $1", &[Type::INT4], "42804"),
    ("REMOVE LEAF $0", &[], "42P02"),
];

pub async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    let client = &ctx.agg;
    let r = async {
        for (sql, types) in DESCRIBED {
            let statement = client.prepare(sql).await?;
            ensure!(
                statement.params() == *types && statement.columns().is_empty(),
                "{sql}: parameters {:?}, {} columns",
                statement.params(),
                statement.columns().len()
            );
        }
        let typed = client
            .prepare_typed("REMOVE LEAF $1", &[Type::VARCHAR])
            .await?;
        ensure!(
            typed.params() == [Type::VARCHAR],
            "REMOVE LEAF $1 declared varchar: {:?}",
            typed.params()
        );
        // pg_prepared_statements lists it with the type it was declared, as Describe gives it.
        let listed = rows(
            client,
            "SELECT array_to_string(parameter_types, ',') FROM pg_prepared_statements \
             WHERE statement = 'REMOVE LEAF $1'",
        )
        .await?;
        ensure!(
            listed == [["character varying"]],
            "REMOVE LEAF $1 declared varchar, listed {listed:?}"
        );
        for (sql, types, code) in REFUSED_AT_PARSE {
            let got = match client.prepare_typed(sql, types).await {
                Ok(_) => bail!("Parse took {sql}"),
                Err(e) => sqlstate(&e),
            };
            ensure!(got == *code, "{sql}: {got}, want {code}");
        }
        Ok(format!(
            "{} described, {} refused",
            DESCRIBED.len() + 1,
            REFUSED_AT_PARSE.len()
        ))
    }
    .await;
    report.detail(
        "the cluster's statements Parse and Describe with no columns, each $n a text standing for \
         a quoted string; elsewhere, or declared of another type, Parse refuses them",
        r,
    );

    let r = async {
        let home = home_of_first(ctx).await?;
        let moved = client.execute("REBALANCE PARTITIONS", &[]).await?;
        ensure!(moved == 0, "a balanced cluster moved {moved} partitions");
        let moved = client
            .execute("REBALANCE PARTITIONS 0 TO $1", &[&home])
            .await?;
        ensure!(moved == 0, "partition 0 moved {moved} times to where it is");
        let (host, port) = home.rsplit_once(':').expect("host:port");
        let moved = affected(
            client,
            &format!("REBALANCE PARTITIONS 0, 0 TO '{host}':{port}"),
        )
        .await?;
        ensure!(moved == 0, "the simple protocol moved {moved}");
        Ok(format!("partition 0 is on {home}"))
    }
    .await;
    report.detail(
        "REBALANCE PARTITIONS runs through Execute, and with TO moves nothing already there",
        r,
    );

    let r = async {
        let home = home_of_first(ctx).await?;
        let null: Option<&str> = None;
        let cases: [(&str, Vec<&(dyn ToSql + Sync)>, &str); 7] = [
            ("REBALANCE PARTITIONS 99999 TO $1", vec![&home], "22023"),
            ("REBALANCE PARTITIONS 0 TO $1", vec![&"nowhere:1"], "42704"),
            ("REMOVE LEAF $1", vec![&"nowhere:1"], "42704"),
            ("REMOVE LEAF $1", vec![&"x'y"], "42601"),
            ("REMOVE LEAF $1", vec![&null], "22004"),
            ("DROP LEAF $1", vec![&home], "55000"),
            ("DROP LEAF $1", vec![&"nowhere:1"], "42704"),
        ];
        let mut detail = Vec::new();
        for (sql, params, code) in cases {
            let got = match client.execute(sql, &params).await {
                Ok(n) => bail!("{sql} ran: {n}"),
                Err(e) => sqlstate(&e),
            };
            ensure!(got == code, "{sql}: {got}, want {code}");
            detail.push(code);
        }
        // Refused before anything connects: the password goes into the DSN as a bare word.
        let sql = "ADD LEAF app:'a b'@'nowhere':1";
        let got = match client.batch_execute(sql).await {
            Ok(()) => bail!("{sql} ran"),
            Err(e) => sqlstate(&e),
        };
        ensure!(got == "0A000", "{sql}: {got}, want 0A000");
        detail.push("0A000");
        // The session goes on after each, outside a block.
        scalar(client, "SELECT 1").await?;
        exec(client, "BEGIN").await?;
        let got = match client.execute("REBALANCE PARTITIONS", &[]).await {
            Ok(_) => bail!("REBALANCE PARTITIONS ran in a block"),
            Err(e) => sqlstate(&e),
        };
        exec(client, "ROLLBACK").await?;
        ensure!(got == "25001", "in a block: {got}");
        detail.push("25001");
        Ok(detail.join(" "))
    }
    .await;
    report.detail(
        "Execute refuses what the simple protocol does with the values bound: a partition or leaf \
         not there, a value quoted wrong, NULL, a block, DROP LEAF of a leaf not removed; ADD \
         LEAF refuses a password the DSN cannot hold",
        r,
    );
    Ok(())
}

/// host:port of the leaf meta's map puts partition 0 on, as the aggregator names it.
async fn home_of_first(ctx: &Ctx) -> Result<String> {
    let dsn = scalar(&ctx.meta, "SELECT leaf FROM strata_partitions WHERE id = 0").await?;
    let field = |key: &str| {
        dsn.split_whitespace()
            .find_map(|kv| kv.strip_prefix(key))
            .map(str::to_owned)
    };
    Ok(format!(
        "{}:{}",
        field("host=").unwrap_or_default(),
        field("port=").unwrap_or_else(|| "5432".to_owned())
    ))
}

fn sqlstate(e: &tokio_postgres::Error) -> String {
    e.code().map_or_else(|| message(e), |c| c.code().to_owned())
}
