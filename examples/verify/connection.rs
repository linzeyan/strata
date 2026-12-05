//! What a session reads of its connection (6h-6b-4), part of T4: inet_client_addr(),
//! inet_client_port(), inet_server_addr() and inet_server_port() answer the client's and the
//! aggregator's ends of the TCP socket, typed and catalogued as in Postgres 17, each session its
//! own, in reads and writes of the rowstore and the columnstore. client_encoding takes each name
//! Postgres reads as UTF8 (6h-6b-6): its alphanumerics, as asyncpg's startup `'utf-8'`.

use anyhow::{Result, ensure};
use tokio_postgres::{Client, NoTls};

use crate::common::*;
use crate::sql::{Ctx, answered, wait_flushed};

const COLUMNS: &str = "k int PRIMARY KEY, a inet, p int";

/// Statements whose answers do not depend on which host the client and the server are, run on
/// strata and on meta's Postgres 17 alike, both over TCP.
const ALIKE: &[&str] = &[
    "SELECT proname, provolatile, proparallel, prorettype::regtype, pronargs, proisstrict \
     FROM pg_proc WHERE proname IN ('inet_client_addr', 'inet_client_port', 'inet_server_addr', \
     'inet_server_port') ORDER BY 1",
    "SELECT pg_typeof(inet_client_addr()), pg_typeof(inet_client_port()), \
     pg_typeof(inet_server_addr()), pg_typeof(inet_server_port())",
    "SELECT inet_client_addr() IS NULL, inet_client_port() IS NULL, inet_server_addr() IS NULL, \
     inet_server_port() IS NULL, inet_client_port() > 0, inet_server_port() > 0",
    "SELECT masklen(inet_client_addr()), family(inet_server_addr()), \
     inet_client_addr()::text = host(inet_client_addr()) || '/32', \
     inet_client_addr() << '0.0.0.0/0'::cidr",
    "SELECT inet_client_port() = client_port, host(inet_client_addr()) = host(client_addr) \
     FROM pg_stat_activity WHERE pid = pg_backend_pid()",
    "SELECT inet_client_addr",
    "SELECT inet_client_addr(1)",
    "SELECT inet_server_port('x')",
    "INSERT INTO conn_r VALUES (1, inet_client_addr(), inet_client_port()), \
     (2, inet_server_addr(), inet_server_port()), (3, '10.0.0.1', 1)",
    "INSERT INTO conn_c SELECT * FROM conn_r",
    "SELECT k FROM conn_r WHERE a = inet_client_addr() AND p = inet_client_port() ORDER BY k",
    "SELECT k FROM conn_r WHERE a = inet_server_addr() AND p = inet_server_port() ORDER BY k",
    "UPDATE conn_r SET p = 0 WHERE p = inet_server_port() RETURNING k",
];

/// The columnstore copy once its rows are in segments.
const SEGMENTS: &[&str] = &[
    "SELECT k FROM conn_c WHERE a = inet_client_addr() AND p = inet_client_port() ORDER BY k",
    "SELECT k FROM conn_c WHERE a = inet_server_addr() AND p = inet_server_port() ORDER BY k",
];

/// client_encoding's names of UTF8, set and refused, as SET, set_config() and RESET take them.
const ENCODINGS: &[&str] = &[
    "SET client_encoding = 'utf-8'",
    "SHOW client_encoding",
    "SET client_encoding = 'UTF_8'",
    "SET client_encoding = 'Unicode'",
    "SET client_encoding = '''utf-8'''",
    "SET client_encoding = ' u t f 8 '",
    "SET NAMES 'utf-8'",
    "SHOW client_encoding",
    "SET client_encoding = 'utf8x'",
    "SET client_encoding = 'nosuch'",
    "SET client_encoding = ''",
    "SET client_encoding = 8",
    "SELECT set_config('client_encoding', '''utf-8''', false)",
    "SELECT set_config('client_encoding', 'nosuch', false)",
    "SET client_encoding TO DEFAULT",
    "RESET client_encoding",
    "SHOW client_encoding",
];

/// What a connection with startup option `options` answers SHOW client_encoding, or the code it
/// is refused with.
async fn started(dsn: &str, options: &str) -> Result<String> {
    let mut config: tokio_postgres::Config = dsn.parse()?;
    config.options(options);
    Ok(match config.connect(NoTls).await {
        Ok((client, connection)) => {
            tokio::spawn(connection);
            scalar(&client, "SHOW client_encoding").await?
        }
        Err(e) => format!("{:?}", e.code().map(|c| c.code().to_owned())),
    })
}

/// Strata's own: its client and its listening address, which `listen` gives.
async fn own_ends(client: &Client) -> Result<()> {
    let (host, port) = listen()?;
    let ends = rows(
        client,
        "SELECT host(inet_client_addr()), host(inet_server_addr()), \
         inet_server_port()::text",
    )
    .await?;
    ensure!(
        ends == [vec![host.clone(), host.clone(), port.clone()]],
        "not the client's and the listener's ends ({host}:{port}): {ends:?}"
    );
    Ok(())
}

pub(crate) async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    let tables = format!(
        "CREATE TABLE conn_r ({COLUMNS}); CREATE TABLE conn_c ({COLUMNS}) \
         WITH (storage = 'columnstore')"
    );
    exec(&ctx.agg, &tables).await?;
    let result = async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS connection_oracle CASCADE; CREATE SCHEMA connection_oracle; \
                 SET search_path = connection_oracle; {}; RESET search_path",
                tables.replace(" WITH (storage = 'columnstore')", "")
            ))
            .await?;
        let strata_client = connect(&aggregator()?).await?;
        let oracle = connect(&meta()?).await?;
        exec(&oracle, "SET search_path = connection_oracle").await?;
        let mut strata = answered(&strata_client, ALIKE, true).await;
        let mut postgres = answered(&oracle, ALIKE, true).await;
        wait_flushed(ctx, "conn_c").await?;
        strata.extend(answered(&strata_client, SEGMENTS, true).await);
        postgres.extend(answered(&oracle, SEGMENTS, true).await);
        let differs: Vec<String> = (strata.iter().zip(&postgres))
            .filter(|(a, b)| a != b)
            .map(|(a, b)| format!("strata    {a}\n  postgres  {b}"))
            .collect();
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        own_ends(&strata_client).await?;
        // Each session its own port, a prepared statement's plan included (Stable: folded into
        // the plan, which the plan cache does not keep).
        let other = connect(&aggregator()?).await?;
        let sql = "SELECT inet_client_port() = client_port FROM pg_stat_activity \
                   WHERE pid = pg_backend_pid()";
        for client in [&strata_client, &other, &strata_client, &other] {
            let statement = client.prepare(sql).await?;
            let same: bool = client.query_one(&statement, &[]).await?.get(0);
            ensure!(same, "inet_client_port() is another session's");
        }
        let ports = [
            scalar(&strata_client, "SELECT inet_client_port()").await?,
            scalar(&other, "SELECT inet_client_port()").await?,
        ];
        ensure!(ports[0] != ports[1], "two sessions share a port: {ports:?}");
        Ok(())
    }
    .await;
    report.check(
        "inet_client_addr(), inet_client_port(), inet_server_addr() and inet_server_port() \
         answer the client's and the aggregator's ends of the connection's TCP socket, inet and \
         integer, stable and parallel restricted in pg_proc as in Postgres; each session its own, \
         a prepared plan's too; written to and compared in the rowstore and the columnstore",
        result,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA connection_oracle CASCADE")
        .await;
    exec(&ctx.agg, "DROP TABLE conn_r; DROP TABLE conn_c").await?;
    let result = async {
        let (dsn, oracle_dsn) = (aggregator()?, meta()?);
        let mut strata = answered(&connect(&dsn).await?, ENCODINGS, true).await;
        let mut postgres = answered(&connect(&oracle_dsn).await?, ENCODINGS, true).await;
        // asyncpg's startup parameter, quotes and all, and a name of no encoding.
        for options in [
            "-c client_encoding='utf-8'",
            "-c client_encoding=unicode",
            "-c client_encoding=nosuch",
        ] {
            strata.push(format!("{options}: {}", started(&dsn, options).await?));
            postgres.push(format!(
                "{options}: {}",
                started(&oracle_dsn, options).await?
            ));
        }
        let differs: Vec<String> = (strata.iter().zip(&postgres))
            .filter(|(a, b)| a != b)
            .map(|(a, b)| format!("strata    {a}\n  postgres  {b}"))
            .collect();
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    }
    .await;
    report.check(
        "client_encoding takes UTF8 by any name Postgres reads as it, its alphanumerics \
         lowercased (asyncpg's startup 'utf-8' with its quotes), at startup and in SET, NAMES \
         and set_config(); a name of no encoding refused with Postgres's 22023",
        result,
    );
    Ok(())
}
