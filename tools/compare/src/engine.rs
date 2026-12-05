//! One connection to one of the compared engines, running SQL text and returning every value as
//! text, the form sqllogictest compares in. strata and Postgres share the Postgres protocol;
//! SingleStore speaks MySQL's; SQLite runs in this process.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use mysql_async::prelude::Queryable;
use tokio_postgres::{CancelToken, NoTls, SimpleQueryMessage};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Strata,
    Postgres,
    Sqlite,
    SingleStore,
}

impl Kind {
    pub fn parse(name: &str) -> Result<Kind> {
        Ok(match name {
            "strata" => Kind::Strata,
            "postgres" => Kind::Postgres,
            "sqlite" => Kind::Sqlite,
            "singlestore" => Kind::SingleStore,
            other => bail!("unknown engine {other}: strata, postgres, sqlite or singlestore"),
        })
    }

    pub fn name(self) -> &'static str {
        match self {
            Kind::Strata => "strata",
            Kind::Postgres => "postgres",
            Kind::Sqlite => "sqlite",
            Kind::SingleStore => "singlestore",
        }
    }

    /// The names `skipif`/`onlyif` match. SQLite's corpus marks where Postgres and MySQL differ
    /// from its answers as `postgresql` and `mysql`: strata claims Postgres' semantics and
    /// SingleStore MySQL's, so each inherits its family's marks, and the corpora here can still
    /// single out one engine by its own name.
    pub fn labels(self) -> &'static [&'static str] {
        match self {
            Kind::Strata => &["strata", "postgresql"],
            Kind::Postgres => &["postgres", "postgresql"],
            Kind::Sqlite => &["sqlite"],
            Kind::SingleStore => &["singlestore", "mysql"],
        }
    }
}

/// What a statement returned: rows of text values (NULL as None), or no rows (a statement that is not a query).
#[derive(Debug)]
pub enum Outcome {
    Rows(Vec<Vec<Option<String>>>),
    Done,
}

/// An error the engine reported for the statement; the connection is still usable.
#[derive(Debug)]
pub struct Failure {
    /// SQLSTATE on the Postgres protocol and MySQL's (with MySQL's own number after a slash),
    /// SQLite's primary result code otherwise.
    pub code: String,
    pub message: String,
}

pub enum Ran {
    Ok(Outcome),
    Failed(Failure),
    /// Cancelled after the timeout; the connection was replaced.
    Timeout,
}

pub struct Engine {
    pub kind: Kind,
    url: String,
    conn: Conn,
}

enum Conn {
    Pg(tokio_postgres::Client, CancelToken),
    Sqlite(rusqlite::Connection, Arc<AtomicU64>),
    My(mysql_async::Conn),
}

impl Engine {
    /// `url`: a libpq connection string for strata and Postgres, a mysql:// URL for SingleStore,
    /// a file path (or `:memory:`) for SQLite.
    pub async fn connect(kind: Kind, url: &str) -> Result<Engine> {
        let conn = open(kind, url).await?;
        Ok(Engine {
            kind,
            url: url.to_owned(),
            conn,
        })
    }

    /// A new, empty SQLite database in memory; a no-op for the others, whose tables the caller
    /// drops.
    pub async fn fresh(&mut self) -> Result<()> {
        if self.kind == Kind::Sqlite {
            self.conn = open(self.kind, ":memory:").await?;
        }
        Ok(())
    }

    pub async fn run(&mut self, sql: &str, timeout: Duration) -> Result<Ran> {
        let ran = match &mut self.conn {
            Conn::Pg(client, cancel) => {
                match tokio::time::timeout(timeout, client.simple_query(sql)).await {
                    Err(_) => {
                        // The query keeps running on the server until it sees the cancel; the
                        // next one would queue behind it on this connection.
                        let _ = cancel.cancel_query(NoTls).await;
                        None
                    }
                    Ok(Ok(messages)) => Some(Ran::Ok(pg_outcome(messages))),
                    Ok(Err(e)) => match e.as_db_error() {
                        Some(db) => Some(Ran::Failed(Failure {
                            code: db.code().code().to_owned(),
                            message: db.message().to_owned(),
                        })),
                        None => return Err(e).context("connection lost"),
                    },
                }
            }
            Conn::Sqlite(conn, deadline) => {
                deadline.store(millis_after(timeout), Ordering::Relaxed);
                let result = sqlite_run(conn, sql);
                deadline.store(u64::MAX, Ordering::Relaxed);
                match result {
                    Ok(outcome) => Some(Ran::Ok(outcome)),
                    Err(rusqlite::Error::SqliteFailure(e, _))
                        if e.code == rusqlite::ErrorCode::OperationInterrupted =>
                    {
                        Some(Ran::Timeout)
                    }
                    Err(rusqlite::Error::SqliteFailure(e, message)) => Some(Ran::Failed(Failure {
                        code: format!("{:?}", e.code),
                        message: message.unwrap_or_else(|| e.to_string()),
                    })),
                    Err(e) => Some(Ran::Failed(Failure {
                        code: "driver".to_owned(),
                        message: e.to_string(),
                    })),
                }
            }
            Conn::My(conn) => {
                let id = conn.id();
                match tokio::time::timeout(timeout, my_run(conn, sql)).await {
                    Err(_) => {
                        let mut killer = open(self.kind, &self.url).await?;
                        if let Conn::My(k) = &mut killer {
                            let _ = k.query_drop(format!("KILL QUERY {id}")).await;
                        }
                        None
                    }
                    Ok(Ok(outcome)) => Some(Ran::Ok(outcome)),
                    Ok(Err(mysql_async::Error::Server(e))) => Some(Ran::Failed(Failure {
                        code: format!("{}/{}", e.state, e.code),
                        message: e.message,
                    })),
                    Ok(Err(e)) => return Err(e).context("connection lost"),
                }
            }
        };
        match ran {
            Some(ran) => Ok(ran),
            None => {
                self.conn = open(self.kind, &self.url).await?;
                Ok(Ran::Timeout)
            }
        }
    }

    /// Runs `sql` and fails unless it succeeded: setup statements, not the statements compared.
    pub async fn must(&mut self, sql: &str) -> Result<Outcome> {
        match self.run(sql, Duration::from_secs(3600)).await? {
            Ran::Ok(outcome) => Ok(outcome),
            Ran::Failed(f) => bail!("{}: {} ({})", self.kind.name(), f.message, f.code),
            Ran::Timeout => bail!("{}: timed out: {sql}", self.kind.name()),
        }
    }

    pub fn postgres(&self) -> Option<&tokio_postgres::Client> {
        match &self.conn {
            Conn::Pg(client, _) => Some(client),
            _ => None,
        }
    }

    pub fn sqlite(&self) -> Option<&rusqlite::Connection> {
        match &self.conn {
            Conn::Sqlite(conn, _) => Some(conn),
            _ => None,
        }
    }

    pub fn mysql(&mut self) -> Option<&mut mysql_async::Conn> {
        match &mut self.conn {
            Conn::My(conn) => Some(conn),
            _ => None,
        }
    }
}

async fn open(kind: Kind, url: &str) -> Result<Conn> {
    Ok(match kind {
        Kind::Strata | Kind::Postgres => {
            let (client, connection) = tokio_postgres::connect(url, NoTls)
                .await
                .with_context(|| format!("connecting to {} at {url}", kind.name()))?;
            tokio::spawn(connection);
            let cancel = client.cancel_token();
            Conn::Pg(client, cancel)
        }
        Kind::Sqlite => {
            let conn = rusqlite::Connection::open(url)
                .with_context(|| format!("opening SQLite database {url}"))?;
            // A statement past its deadline is interrupted from inside SQLite's VM loop, so a
            // runaway query needs no second thread.
            let deadline = Arc::new(AtomicU64::new(u64::MAX));
            let watched = deadline.clone();
            conn.progress_handler(
                10_000,
                Some(move || now_millis() > watched.load(Ordering::Relaxed)),
            )?;
            Conn::Sqlite(conn, deadline)
        }
        Kind::SingleStore => {
            let opts = mysql_async::Opts::from_url(url).context("a mysql:// URL")?;
            let conn = mysql_async::Conn::new(opts)
                .await
                .with_context(|| format!("connecting to SingleStore at {url}"))?;
            Conn::My(conn)
        }
    })
}

fn pg_outcome(messages: Vec<SimpleQueryMessage>) -> Outcome {
    let mut rows = Vec::new();
    let mut described = false;
        for message in messages {
        match message {
            SimpleQueryMessage::RowDescription(_) => described = true,
            SimpleQueryMessage::Row(row) => {
                rows.push((0..row.len()).map(|i| row.get(i).map(str::to_owned)).collect());
            }
            _ => {}
        }
    }
    if described { Outcome::Rows(rows) } else { Outcome::Done }
}

fn sqlite_run(conn: &rusqlite::Connection, sql: &str) -> rusqlite::Result<Outcome> {
    // A record of several statements runs them all, as sqllogictest's sqlite3_exec does.
    let mut stmt = match conn.prepare(sql) {
        Err(rusqlite::Error::MultipleStatement) => {
            conn.execute_batch(sql)?;
            return Ok(Outcome::Done);
        }
        prepared => prepared?,
    };
    let columns = stmt.column_count();
    if columns == 0 {
        stmt.raw_execute()?;
        return Ok(Outcome::Done);
    }
    let mut rows = Vec::new();
    let mut cursor = stmt.raw_query();
    while let Some(row) = cursor.next()? {
        let mut values = Vec::with_capacity(columns);
        for i in 0..columns {
            use rusqlite::types::ValueRef;
            values.push(match row.get_ref(i)? {
                ValueRef::Null => None,
                ValueRef::Integer(i) => Some(i.to_string()),
                ValueRef::Real(f) => Some(f.to_string()),
                ValueRef::Text(t) | ValueRef::Blob(t) => Some(String::from_utf8_lossy(t).into()),
            });
        }
        rows.push(values);
    }
    Ok(Outcome::Rows(rows))
}

async fn my_run(conn: &mut mysql_async::Conn, sql: &str) -> mysql_async::Result<Outcome> {
    let mut result = conn.query_iter(sql).await?;
    let described = result.columns().is_some_and(|c| !c.is_empty());
    let rows: Vec<mysql_async::Row> = result.collect().await?;
    result.drop_result().await?;
    if !described {
        return Ok(Outcome::Done);
    }
    Ok(Outcome::Rows(
        rows.into_iter()
            .map(|row| row.unwrap().into_iter().map(my_text).collect())
            .collect(),
    ))
}

/// The text protocol sends every value as bytes; the other variants come from binary results.
fn my_text(value: mysql_async::Value) -> Option<String> {
    use mysql_async::Value;
    match value {
        Value::NULL => None,
        Value::Bytes(b) => Some(String::from_utf8_lossy(&b).into_owned()),
        Value::Int(i) => Some(i.to_string()),
        Value::UInt(u) => Some(u.to_string()),
        Value::Float(f) => Some(f.to_string()),
        Value::Double(f) => Some(f.to_string()),
        Value::Date(y, mo, d, h, mi, s, us) => Some(format!(
            "{y:04}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}.{us:06}"
        )),
        Value::Time(neg, d, h, mi, s, us) => Some(format!(
            "{}{}:{mi:02}:{s:02}.{us:06}",
            if neg { "-" } else { "" },
            d * 24 + h as u32
        )),
    }
}

fn now_millis() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

fn millis_after(timeout: Duration) -> u64 {
    now_millis() + timeout.as_millis() as u64
}

/// Elapsed milliseconds with a fraction, for the result files.
pub fn ms(since: Instant) -> f64 {
    since.elapsed().as_secs_f64() * 1000.0
}
