//! NOTICEs and WARNINGs where Postgres raises them (4b-2): a leaf's, of the statements the fast
//! path hands it, alike with Postgres's own.

use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, ensure};
use tokio_postgres::{AsyncMessage, Client, NoTls, SimpleQueryMessage};

use crate::common::*;

pub async fn checks(report: &mut Report) -> Result<()> {
    leaf_notices(report).await;
    set_returning(report).await;
    by_row(report).await;
    Ok(())
}

/// A connection whose NOTICEs and WARNINGs are kept as `severity code message | detail`.
async fn connect(dsn: &str) -> Result<(Client, Arc<Mutex<Vec<String>>>)> {
    let (client, mut connection) = tokio_postgres::connect(dsn, NoTls)
        .await
        .with_context(|| format!("connect {dsn}"))?;
    let notices = Arc::new(Mutex::new(Vec::new()));
    let kept = notices.clone();
    tokio::spawn(async move {
        while let Some(Ok(message)) = std::future::poll_fn(|cx| connection.poll_message(cx)).await {
            if let AsyncMessage::Notice(n) = message {
                kept.lock().expect("notices").push(format!(
                    "{} {} {} | {} at {:?}",
                    n.severity(),
                    n.code().code(),
                    n.message(),
                    n.detail().unwrap_or(""),
                    n.position()
                ));
            }
        }
    });
    Ok((client, notices))
}

fn drained(notices: &Mutex<Vec<String>>) -> Vec<String> {
    notices.lock().expect("notices").drain(..).collect()
}

/// What `sql` answered, its rows or its error, then what it raised.
async fn answer(client: &Client, notices: &Mutex<Vec<String>>, sql: &str) -> String {
    let answered = match client.simple_query(sql).await {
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
            Some(db) => format!("{} {}", db.code().code(), db.message()),
            None => format!("? {e}"),
        },
    };
    format!("{sql}\n  {answered}\n    {:?}", drained(notices))
}

/// Statements of the shapes the fast path takes (one rowstore partition, its functions and
/// casts), whose NOTICEs only the leaf raises: tsqueryin's for a query without lexemes, from a
/// constant and from a column, in a SELECT's list and WHERE, an INSERT's VALUES, an UPDATE's SET
/// and a DELETE's WHERE, outside a block and in one, and before an error.
const LEAF_NOTICES: &[&str] = &[
    "INSERT INTO lnq VALUES (1, ''::tsquery, 'a'), (2, 'b'::tsquery, '')",
    "INSERT INTO lnq VALUES (3, NULL, ' ')",
    "SELECT k, q, ''::tsquery AS e FROM lnq WHERE k = 1",
    "SELECT k FROM lnq WHERE k = 2 AND t::tsquery IS NOT NULL",
    "SELECT k FROM lnq WHERE k = 1 AND t::tsquery IS NOT NULL",
    "UPDATE lnq SET q = t::tsquery WHERE k = 3",
    "SELECT k, ''::tsquery, 1 / (k - 1) FROM lnq WHERE k = 1",
    "UPDATE lnq SET q = ''::tsquery, t = (1 / (k - 1))::text WHERE k = 1",
    "DELETE FROM lnq WHERE k = 2 AND q <> ''::tsquery",
    "BEGIN",
    "SELECT k, t::tsquery FROM lnq WHERE k = 3",
    "UPDATE lnq SET q = t::tsquery WHERE k = 2",
    "SELECT k FROM lnq WHERE k = 1",
    "INSERT INTO lnq VALUES (4, ''::tsquery, '')",
    "COMMIT",
    "BEGIN",
    "SELECT k, ''::tsquery, 1 / (k - 1) FROM lnq WHERE k = 1",
    "ROLLBACK",
    "SELECT k, q FROM lnq WHERE k = 4",
];

/// LEAF_NOTICES's on strata and on Postgres; a fast-path read of many rows over the simple and
/// the extended protocol, one NOTICE per row, all of them before the last row; and a session
/// whose statements raise none gets none of another session's on the same leaf connections.
async fn leaf_notices(report: &mut Report) {
    async fn transcript(dsn: &str, keyed: &str) -> Result<Vec<String>> {
        let (client, notices) = connect(dsn).await?;
        client
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS lnq, lnm; \
                 CREATE TABLE lnq (k int PRIMARY KEY, q tsquery, t text); \
                 CREATE TABLE lnm (a int NOT NULL, b int NOT NULL, t text){keyed}; \
                 INSERT INTO lnm SELECT 1, g, '' FROM generate_series(1, 9000) g; \
                 INSERT INTO lnm SELECT 2, g, 'x' FROM generate_series(1, 10) g"
            ))
            .await?;
        drained(&notices);
        let mut out = Vec::new();
        for sql in LEAF_NOTICES {
            out.push(answer(&client, &notices, sql).await);
        }
        let sql = "SELECT b, t::tsquery FROM lnm WHERE a = 1";
        let mut stream = std::pin::pin!(client.simple_query_raw(sql).await?);
        let (mut rows, mut by_last) = (0, 0);
        while let Some(message) = futures::StreamExt::next(&mut stream).await {
            if let SimpleQueryMessage::Row(_) = message? {
                (rows, by_last) = (rows + 1, notices.lock().expect("notices").len());
            }
        }
        let raised = drained(&notices);
        out.push(format!(
            "simple {sql}: {rows} rows, {by_last} by the last, {} {:?}",
            raised.len(),
            raised.first()
        ));
        let sql = "SELECT b, t::tsquery FROM lnm WHERE a = $1";
        let mut stream = std::pin::pin!(
            client
                .query_raw(sql, [&1i32 as &(dyn tokio_postgres::types::ToSql + Sync)])
                .await?
        );
        let (mut rows, mut by_last) = (0, 0);
        while let Some(row) = futures::StreamExt::next(&mut stream).await {
            row?;
            (rows, by_last) = (rows + 1, notices.lock().expect("notices").len());
        }
        let raised = drained(&notices);
        out.push(format!(
            "extended {sql}: {rows} rows, {by_last} by the last, {}",
            raised.len()
        ));
        // Another session's statements read lnm's partitions on the leaves (WHERE a > 0 is no
        // fast path) and raise there; this session's fast-path reads raise nothing.
        let (other, _) = connect(dsn).await?;
        for _ in 0..4 {
            other
                .simple_query("SELECT count(*) FROM lnm WHERE a > 0 AND t::tsquery IS NULL")
                .await?;
            let rows = client
                .simple_query("SELECT b FROM lnm WHERE a = 2 AND b = 3")
                .await?;
            out.push(format!(
                "quiet: {} messages, {:?}",
                rows.len(),
                drained(&notices)
            ));
        }
        // A block's read on the general path leaves what the leaves raised on the block's
        // connections (D248 sends the fast path's alone); a fast-path read after it in the block
        // raises none of that.
        client.batch_execute("BEGIN").await?;
        client
            .simple_query("SELECT count(*) FROM lnm WHERE a > 0 AND t::tsquery IS NULL")
            .await?;
        drained(&notices);
        let rows = client
            .simple_query("SELECT b FROM lnm WHERE a = 1 AND b = 3")
            .await?;
        out.push(format!(
            "after the general path: {} messages, {:?}",
            rows.len(),
            drained(&notices)
        ));
        client.batch_execute("ROLLBACK").await?;
        client.batch_execute("DROP TABLE lnq, lnm").await?;
        Ok(out)
    }
    report.check(
        "a leaf's NOTICEs of a statement the fast path hands it reach the client as Postgres's do, \
         over both protocols, and no other session's",
        async {
            let strata = transcript(&aggregator()?, " WITH (shard_key = 'a')").await?;
            let postgres = transcript(&meta()?, "").await?;
            let differs: Vec<String> = strata
                .iter()
                .zip(&postgres)
                .filter(|(s, p)| s != p)
                .map(|(s, p)| format!("strata:   {s}\n  Postgres: {p}"))
                .collect();
            ensure!(
                differs.is_empty() && strata.len() == postgres.len(),
                "{} of {} differ:\n{}",
                differs.len(),
                strata.len(),
                differs.join("\n")
            );
            Ok(())
        }
        .await,
    );
}

/// A set-returning function of constants raises its WARNINGs as its rows are read, which a
/// statement that reads none never does; once per row of the rows it is called for. A function
/// that returns one value is folded as the statement is planned, and raises anyway.
const SET_RETURNING: &[&str] = &[
    "SELECT * FROM jsonb_path_query('\"1:2:3\"', '$.time(8)') WHERE 1 = 2",
    "SELECT jsonb_path_query('\"1:2:3\"', '$.time(8)') WHERE 1 = 2",
    "SELECT * FROM jsonb_path_query('\"1:2:3\"', '$.time(8)') LIMIT 0",
    "SELECT jsonb_path_query('\"1:2:3\"', '$.time(8)') LIMIT 0",
    "SELECT * FROM jsonb_path_query_tz('\"1:2:3\"', '$.time(8)') WHERE false",
    "SELECT * FROM jsonb_path_query('\"1:2:3\"', '$.time(8)')",
    "SELECT jsonb_path_query('\"1:2:3\"', '$.time(9)') FROM generate_series(1, 3)",
    "SELECT count(*) FROM jsonb_path_query('\"1:2:3\"', '$.time(8)')",
    "SELECT jsonb_path_query_first('\"1:2:3\"', '$.time(8)') WHERE 1 = 2",
    "PREPARE lsp AS SELECT jsonb_path_query('\"1:2:3\"', '$.time(9)') WHERE $1::bool",
    "EXECUTE lsp(false)",
    "EXECUTE lsp(true)",
    "EXECUTE lsp(true)",
    "DEALLOCATE lsp",
];

async fn set_returning(report: &mut Report) {
    async fn transcript(dsn: &str) -> Result<Vec<String>> {
        let (client, notices) = connect(dsn).await?;
        let mut out = Vec::new();
        for sql in SET_RETURNING {
            out.push(answer(&client, &notices, sql).await);
        }
        Ok(out)
    }
    report.check(
        "a set-returning function of constants raises its WARNINGs when its rows are read, as \
         Postgres's does: not in a statement that reads none, once per row it is called for",
        async {
            let strata = transcript(&aggregator()?).await?;
            let postgres = transcript(&meta()?).await?;
            ensure!(
                strata == postgres,
                "strata:   {strata:#?}\nPostgres: {postgres:#?}"
            );
            Ok(())
        }
        .await,
    );
}

/// A cursor's rows raise what they raise with the FETCH or MOVE that first reaches them; one of
/// constants not before it reads a row.
const CURSOR_ROWS: &[&str] = &[
    "DROP TABLE IF EXISTS lcw",
    "CREATE TABLE lcw (k int PRIMARY KEY, j jsonb)",
    "INSERT INTO lcw SELECT g, '\"12:34:56.789\"' FROM generate_series(1, 12) g",
    "BEGIN",
    "DECLARE c CURSOR FOR SELECT k, jsonb_path_query_first(j, '$.time(8)') FROM lcw \
     WHERE k <= 5 ORDER BY k",
    "FETCH 2 FROM c",
    "FETCH 1 FROM c",
    "FETCH PRIOR FROM c",
    "FETCH ALL FROM c",
    "FETCH ALL FROM c",
    "DECLARE d CURSOR FOR SELECT g, jsonb_path_query_first('\"1:2:3\"', \
     ('$.time(' || greatest(8, g % 3 + 6) || ')')::jsonpath) FROM generate_series(1, 4) g",
    "FETCH 1 FROM d",
    "MOVE 2 IN d",
    "FETCH ABSOLUTE 1 FROM d",
    "FETCH ALL FROM d",
    "DECLARE e CURSOR FOR SELECT jsonb_path_query('\"1:2:3\"', '$.time(8)')",
    "FETCH 0 FROM e",
    "FETCH 1 FROM e",
    "COMMIT",
    "DROP TABLE lcw",
];

/// CURSOR_ROWS on strata and on Postgres; and a portal's rows read a few at a time over the
/// extended protocol, each Execute bringing what its rows raised.
async fn by_row(report: &mut Report) {
    async fn transcript(dsn: &str) -> Result<Vec<String>> {
        let (mut client, notices) = connect(dsn).await?;
        let mut out = Vec::new();
        for sql in CURSOR_ROWS {
            out.push(answer(&client, &notices, sql).await);
        }
        client
            .batch_execute(
                "DROP TABLE IF EXISTS lpw; CREATE TABLE lpw (k int PRIMARY KEY, j jsonb); \
                 INSERT INTO lpw SELECT g, '\"12:34:56.789\"' FROM generate_series(1, 12) g",
            )
            .await?;
        drained(&notices);
        for (sql, steps) in [
            (
                // No ORDER BY: Postgres would compute the list below its Sort, every row's before the first.
                "SELECT k, jsonb_path_query_first(j, '$.time(8)') FROM lpw WHERE k <= 5",
                &[2, 1, 0][..],
            ),
            (
                "SELECT jsonb_path_query('\"1:2:3\"', '$.time(8)') FROM generate_series(1, 3)",
                &[1, 0],
            ),
        ] {
            let tx = client.transaction().await?;
            let statement = tx.prepare(sql).await?;
            let portal = tx.bind(&statement, &[]).await?;
            for max in steps {
                let rows = tx.query_portal(&portal, *max).await?;
                out.push(format!(
                    "{sql} Execute({max}): {} rows, {:?}",
                    rows.len(),
                    drained(&notices)
                ));
            }
            tx.commit().await?;
        }
        client.batch_execute("DROP TABLE lpw").await?;
        Ok(out)
    }
    report.check(
        "what computing a row raises comes with the FETCH, MOVE or Execute that first reads it, \
         as Postgres's does",
        async {
            let strata = transcript(&aggregator()?).await?;
            let postgres = transcript(&meta()?).await?;
            ensure!(
                strata == postgres,
                "strata:   {strata:#?}\nPostgres: {postgres:#?}"
            );
            Ok(())
        }
        .await,
    );
}
