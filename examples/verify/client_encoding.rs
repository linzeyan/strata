//! A session's client_encoding (6i-4), part of T4: each script runs on strata, into a rowstore
//! and then a columnstore table, and on meta's Postgres 17, through the simple and the extended
//! protocol, and must answer alike, byte for byte: what SET takes and SHOW, ParameterStatus and
//! pg_client_encoding() say; queries, parameters and COPY data read from the client's encoding,
//! rows, column names, messages and COPY data written in it, text-format values and binary ones
//! of the types whose send and receive functions handle text; what does not convert refused with
//! Postgres's 22021 and 22P05, Bind's with its CONTEXT.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;

use crate::common::*;
use crate::sql::send;

/// The schema the scripts run in on Postgres; strata's tables are public's.
const SCHEMA: &str = "client_encoding_6i4";

enum Step {
    /// A simple query, with the data a COPY FROM STDIN in it reads.
    Query(Vec<u8>, Vec<u8>),
    /// Parse, Bind (each parameter's format and value), Describe, Execute and Sync, the results
    /// in the formats given.
    Extended(Vec<u8>, Vec<(i16, Option<Vec<u8>>)>, Vec<i16>),
    /// Waits until strata's columnstore table has no hot rows; nothing on Postgres.
    Flush(&'static str),
}

fn q(sql: &[u8]) -> Step {
    Step::Query(sql.to_vec(), Vec::new())
}

fn copy_in(sql: &[u8], data: &[u8]) -> Step {
    Step::Query(sql.to_vec(), data.to_vec())
}

fn x(sql: &[u8], params: &[(i16, &[u8])], results: &[i16]) -> Step {
    let params = (params.iter())
        .map(|(format, value)| (*format, Some(value.to_vec())))
        .collect();
    Step::Extended(sql.to_vec(), params, results.to_vec())
}

/// A server's answers to a connection with startup `params` that runs `script`, one line per
/// message, its bytes as they came: ParameterStatus of client_encoding only, errors and notices
/// with their SQLSTATE, message, DETAIL, HINT, CONTEXT and position. A connection refused at
/// startup shows its error only: strata reports the parameters before it checks them.
async fn transcript(
    dsn: &str,
    params: &[(&str, &[u8])],
    script: &[Step],
    with: &str,
) -> Result<Vec<String>> {
    let mut stream = connect_raw(dsn, params).await?;
    let mut seen = vec!["> startup".to_owned()];
    let ready = answers(&mut stream, &[], &mut seen).await?;
    // Strata sends ReadyForQuery after its FATAL, which Postgres closes the connection with.
    if !ready || seen.iter().any(|l| l.starts_with("error ")) {
        seen.retain(|l| l.starts_with("> ") || l.starts_with("error "));
        return Ok(seen);
    }
    for step in script {
        let mut dropped = Vec::new();
        let seen = match step {
            Step::Flush(table) => {
                if !with.is_empty() {
                    flushed(table, Duration::from_secs(20)).await?;
                }
                continue;
            }
            // A DROP's answer depends on what an earlier run left.
            Step::Query(sql, _) if sql.starts_with(b"DROP TABLE IF EXISTS ce_") => &mut dropped,
            Step::Query(sql, _) | Step::Extended(sql, ..) => {
                seen.push(format!("> {:?}", bytes::Bytes::from(sql.clone())));
                &mut seen
            }
        };
        let (sql, data) = match step {
            Step::Query(sql, data) => (sql, data.as_slice()),
            Step::Extended(sql, ..) => (sql, &[][..]),
            Step::Flush(_) => continue,
        };
        let with_bytes = with.as_bytes();
        let sql: Vec<u8> = match sql.windows(6).position(|w| w == b"{with}") {
            Some(at) => [&sql[..at], with_bytes, &sql[at + 6..]].concat(),
            None => sql.clone(),
        };
        match step {
            Step::Extended(_, params, results) => {
                send(&mut stream, b'P', &[b"\0", &sql[..], b"\0\0\0"].concat()).await?;
                let mut bind = b"\0\0".to_vec();
                bind.extend((params.len() as i16).to_be_bytes());
                for (format, _) in params {
                    bind.extend(format.to_be_bytes());
                }
                bind.extend((params.len() as i16).to_be_bytes());
                for (_, value) in params {
                    match value {
                        Some(value) => {
                            bind.extend((value.len() as i32).to_be_bytes());
                            bind.extend(value);
                        }
                        None => bind.extend((-1i32).to_be_bytes()),
                    }
                }
                bind.extend((results.len() as i16).to_be_bytes());
                for format in results {
                    bind.extend(format.to_be_bytes());
                }
                send(&mut stream, b'B', &bind).await?;
                send(&mut stream, b'D', b"P\0").await?;
                send(&mut stream, b'E', b"\0\0\0\0\0").await?;
                send(&mut stream, b'S', &[]).await?;
            }
            _ => send(&mut stream, b'Q', &[&sql[..], b"\0"].concat()).await?,
        }
        let ready = answers(&mut stream, data, seen)
            .await
            .with_context(|| String::from_utf8_lossy(&sql).into_owned())?;
        if !ready {
            break;
        }
    }
    Ok(seen)
}

/// A connection with startup parameters `params`, whose values are bytes.
async fn connect_raw(dsn: &str, params: &[(&str, &[u8])]) -> Result<TcpStream> {
    use tokio::io::AsyncWriteExt;
    let setting = |key: &str| {
        dsn.split_whitespace()
            .find_map(|kv| kv.strip_prefix(key)?.strip_prefix('='))
    };
    let host = setting("host").context("no host in the DSN")?;
    let port: u16 = setting("port").unwrap_or("5432").parse()?;
    let mut stream = TcpStream::connect((host, port)).await?;
    let mut startup = 196_608i32.to_be_bytes().to_vec();
    for (key, value) in [("user", &b"postgres"[..]), ("database", b"postgres")]
        .iter()
        .chain(params)
    {
        startup.extend([key.as_bytes(), b"\0", value, b"\0"].concat());
    }
    startup.push(0);
    let length = i32::try_from(startup.len() + 4)?;
    stream
        .write_all(&[&length.to_be_bytes()[..], &startup].concat())
        .await?;
    Ok(stream)
}

/// The messages up to ReadyForQuery (true) or the end of the connection (false).
async fn answers(stream: &mut TcpStream, data: &[u8], seen: &mut Vec<String>) -> Result<bool> {
    loop {
        let Ok(kind) = stream.read_u8().await else {
            return Ok(false);
        };
        let length = usize::try_from(stream.read_i32().await? - 4)?;
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await?;
        let bytes = |b: &[u8]| format!("{:?}", bytes::Bytes::from(b.to_vec()));
        let field = |name: u8| {
            (body.split(|&b| b == 0))
                .find_map(|f| f.strip_prefix(&[name]))
                .map(bytes)
        };
        match kind {
            b'G' => {
                send(stream, b'd', data).await?;
                send(stream, b'c', &[]).await?;
            }
            b'S' => {
                let mut parts = body.split(|&b| b == 0);
                let name = parts.next().unwrap_or_default();
                if name == b"client_encoding" {
                    seen.push(format!("param {}", bytes(parts.next().unwrap_or_default())));
                }
            }
            b'T' => {
                let count = u16::from_be_bytes([body[0], body[1]]);
                let (mut at, mut columns) = (2, Vec::new());
                for _ in 0..count {
                    let end = at + body[at..].iter().position(|&b| b == 0).unwrap_or(0);
                    let oid = u32::from_be_bytes(body[end + 7..end + 11].try_into()?);
                    columns.push(format!("{} {oid}", bytes(&body[at..end])));
                    at = end + 19;
                }
                seen.push(format!("columns {}", columns.join(", ")));
            }
            b'C' => seen.push(format!("tag {}", bytes(&body[..length - 1]))),
            b'E' | b'N' => seen.push(format!(
                "{} {} {} detail {:?} hint {:?} context {:?} at {:?}",
                if kind == b'E' { "error" } else { "notice" },
                field(b'C').unwrap_or_default(),
                field(b'M').unwrap_or_default(),
                field(b'D'),
                field(b'H'),
                field(b'W'),
                field(b'P'),
            )),
            b'D' => {
                let mut values = Vec::new();
                let mut at = 2;
                while at < length {
                    let n = i32::from_be_bytes(body[at..at + 4].try_into()?);
                    at += 4;
                    let Ok(n) = usize::try_from(n) else {
                        values.push("NULL".to_owned());
                        continue;
                    };
                    values.push(bytes(&body[at..at + n]));
                    at += n;
                }
                seen.push(format!("row {}", values.join(", ")));
            }
            b'd' => seen.push(format!("data {}", bytes(&body))),
            b'Z' => {
                seen.push(format!("ready {}", body[0] as char));
                return Ok(true);
            }
            _ => {}
        }
    }
}

/// `script` with startup `params` on strata into a rowstore and a columnstore, and on Postgres:
/// the first message that differs, with both answers up to it.
async fn alike(params: &[(&str, &[u8])], script: &[Step]) -> Result<()> {
    let given = (params.iter()).find(|(name, _)| *name == "options");
    let options = match given {
        Some((_, given)) => format!("-c search_path={SCHEMA} {}", String::from_utf8_lossy(given)),
        None => format!("-c search_path={SCHEMA}"),
    };
    let with_options: Vec<(&str, &[u8])> = [("options", options.as_bytes())]
        .into_iter()
        .chain(
            params
                .iter()
                .copied()
                .filter(|(name, _)| *name != "options"),
        )
        .collect();
    let postgres = transcript(&meta()?, &with_options, script, "").await?;
    for with in ["", " WITH (storage = 'columnstore')"] {
        let strata = transcript(&aggregator()?, params, script, with).await?;
        if let Some(i) =
            (0..strata.len().max(postgres.len())).find(|&i| strata.get(i) != postgres.get(i))
        {
            let from = strata[..i.min(strata.len())]
                .iter()
                .rposition(|l| l.starts_with("> "))
                .unwrap_or(0);
            let shown = |t: &[String]| t[from.min(t.len())..(i + 1).min(t.len())].join("\n    ");
            bail!(
                "{}:\n  strata:\n    {}\n  Postgres:\n    {}",
                if with.is_empty() {
                    "rowstore"
                } else {
                    "columnstore"
                },
                shown(&strata),
                shown(&postgres)
            );
        }
    }
    Ok(())
}

/// What SET, SET NAMES, set_config(), RESET and a block take and leave, by Postgres's names.
fn names_script() -> Vec<Step> {
    let mut script = Vec::new();
    for name in [
        "latin1",
        "ISO_8859_1",
        "win1252",
        "WIN",
        "koi8",
        "koi8-u",
        "Shift_JIS",
        "mskanji",
        "big5",
        "gbk",
        "uhc",
        "gb18030",
        "johab",
        "EUC-KR",
        "euc_tw",
        "euc_cn",
        "euc_jis_2004",
        "shift_jis_2004",
        "latin10",
        "iso_8859_5",
        "alt",
        "tcvn",
        "sql_ascii",
        "mule_internal",
        "nosuch",
        "UNICODE",
        "unicode",
    ] {
        script.push(q(format!("SET client_encoding = '{name}'").as_bytes()));
        script.push(q(b"SHOW client_encoding"));
    }
    script.extend([
        q(b"SELECT pg_client_encoding(), current_setting('client_encoding')"),
        q(b"RESET client_encoding"),
        q(b"SET NAMES 'LATIN1'"),
        q(b"SELECT set_config('client_encoding', 'sjis', false)"),
        q(b"SELECT pg_client_encoding(), pg_typeof(pg_client_encoding())"),
        q(b"BEGIN"),
        q(b"SET client_encoding = 'win1251'"),
        q(b"ROLLBACK"),
        q(b"SHOW client_encoding"),
        q(b"BEGIN"),
        q(b"SET LOCAL client_encoding = 'win1251'"),
        q(b"SHOW client_encoding"),
        q(b"COMMIT"),
        q(b"SET client_encoding TO DEFAULT"),
        q(b"SELECT setting, boot_val FROM pg_settings WHERE name = 'client_encoding'"),
    ]);
    script
}

/// LATIN1: text, names and messages both ways, in both formats, a rowstore's or columnstore's
/// rows, and COPY in the client's encoding without ENCODING.
fn latin1_script() -> Vec<Step> {
    // 日 has no LATIN1 character.
    vec![
        q(b"SELECT 'caf\xe9' AS \"\xe9t\xe9\", length('caf\xe9'), octet_length('caf\xe9')"),
        q(b"SELECT chr(233), chr(26085) IS NOT NULL"),
        q(b"SELECT chr(26085)"),
        q(b"SELECT * FROM (VALUES ('a'), (chr(26085)), ('b')) v(t)"),
        q(b"SELECT 1 AS U&\"\\65E5\""),
        q(b"SELECT chr(26085)::int"),
        q(b"SELECT ARRAY[chr(233), 'x'], ROW(chr(233), 1), '{\"a\": \"\xe9\"}'::json, \
            '{\"a\": \"\xe9\"}'::jsonb"),
        q(b"SELECT 'x' FROM \"no\xe9\""),
        q(b"DROP TABLE IF EXISTS \"t\xe9\""),
        x(
            b"SELECT $1::text || '\xe9', $2::varchar, $3::bpchar, $4::name, $5::\"char\"",
            &[(0, b"\xe9"), (0, b"\xe9"), (0, b"\xe9"), (0, b"\xe9"), (0, b"\xe9")],
            &[0],
        ),
        x(
            b"SELECT $1::text || '\xe9', $2::varchar, $3::bpchar(2), $4::name, $5::json, \
              $6::jsonb, ARRAY[$1::text], chr(233)::\"char\", ROW($1::text, 1)",
            &[
                (1, b"\xe9"),
                (1, b"\xe9"),
                (1, b"\xe9"),
                (1, b"\xe9"),
                (1, b"\"\xe9\""),
                (1, b"\x01\"\xe9\""),
            ],
            &[1],
        ),
        x(b"SELECT $1::text", &[(1, b"\xff\xfe")], &[1]),
        x(b"SELECT $1::text", &[(1, b"\xff\xfe")], &[0]),
        x(b"SELECT $1::bytea, $2::bytea", &[(0, b"\\xe9"), (1, b"\xe9")], &[0]),
        x(b"SELECT '\xe9'::xml, '<a>\xe9</a>'::xml", &[], &[0]),
        x(b"SELECT '<a>\xe9</a>'::xml", &[], &[1]),
        x(b"SELECT chr(26085)", &[], &[1]),
        q(b"DROP TABLE IF EXISTS ce_l"),
        q(b"CREATE TABLE ce_l (k int, t text, v varchar(4)){with}"),
        q(b"INSERT INTO ce_l VALUES (1, 'caf\xe9', '\xe9\xe9\xe9\xe9')"),
        q(b"INSERT INTO ce_l VALUES (9, 'x', '\xe9\xe9\xe9\xe9\xe9')"),
        copy_in(b"COPY ce_l (k, t) FROM STDIN", b"2\t\xff\n3\t\xe9\\n\xe9\n"),
        copy_in(
            b"COPY ce_l (k, t) FROM STDIN (ENCODING 'UTF8')",
            b"4\tcaf\xc3\xa9\n",
        ),
        copy_in(b"COPY ce_l (k, t) FROM STDIN (FORMAT csv)", b"5,\"\xe9,\xe9\"\n"),
        copy_in(
            b"COPY ce_l (k, t) FROM STDIN (FORMAT binary)",
            b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0\0\x02\0\0\0\x04\0\0\0\x06\0\0\0\x04caf\xe9\xff\xff",
        ),
        Step::Flush("ce_l"),
        q(b"SELECT k, t, octet_length(t), v FROM ce_l ORDER BY k"),
        q(b"SELECT k FROM ce_l WHERE t = 'caf\xe9' ORDER BY k"),
        x(b"SELECT k, t, v FROM ce_l WHERE t LIKE $1 ORDER BY k", &[(0, b"%\xe9")], &[1]),
        q(b"COPY (SELECT k, t FROM ce_l ORDER BY k) TO STDOUT"),
        q(b"COPY (SELECT k, t FROM ce_l ORDER BY k) TO STDOUT (ENCODING 'UTF8')"),
        q(b"COPY (SELECT k, t AS \"\xe9\" FROM ce_l ORDER BY k) TO STDOUT (FORMAT csv, HEADER)"),
        q(b"COPY (SELECT k, t, v FROM ce_l ORDER BY k) TO STDOUT (FORMAT binary)"),
        q(b"COPY (SELECT chr(26085)) TO STDOUT"),
        q(b"INSERT INTO ce_l VALUES (7, chr(26085))"),
        q(b"COPY (SELECT k, t FROM ce_l ORDER BY k) TO STDOUT"),
        q(b"SELECT k, t FROM ce_l ORDER BY k"),
        q(b"DROP TABLE IF EXISTS ce_l"),
    ]
}

/// SJIS and the others: a trail byte that is a backslash, what does not convert in a query, a
/// Parse or a Bind, a failed block, SQL_ASCII and UTF8 checked as UTF-8.
fn multibyte_script() -> Vec<Step> {
    vec![
        // 表 is 0x95 0x5c.
        q(b"SELECT '\x95\x5c', E'\x95\x5c', E'\x95\x5c\\n', '\x82\xa0' AS \"\x95\x5c\""),
        q(b"SELECT '\x81\x20'"),
        q(b"SELECT '\x85\x40'"),
        q(b"SELECT 1 -- \x82"),
        q(b"SELECT chr(128512)"),
        x(b"SELECT $1::text", &[(0, b"\x95\x5c")], &[0]),
        x(b"SELECT $1::text", &[(0, b"\x81\x20")], &[0]),
        x(b"SELECT $1::text", &[(0, b"\x85\x40")], &[0]),
        x(b"SELECT '\x81\x20'", &[], &[0]),
        x(b"SELECT $1::text", &[(1, b"\x95\x5c")], &[1]),
        x(b"SELECT $1::text", &[(1, b"\x81\x20")], &[1]),
        x(
            b"SELECT $1::int, $2::text",
            &[(0, b"1"), (1, b"\x85\x40")],
            &[0],
        ),
        q(b"BEGIN"),
        q(b"SELECT '\x81\x20'"),
        q(b"SELECT 1"),
        q(b"ROLLBACK"),
        q(b"SET client_encoding = 'big5'"),
        q(b"SELECT '\xb3\x5c', '\xa5\x5c'"),
        q(b"SET client_encoding = 'gb18030'"),
        q(b"SELECT '\x81\x30\x81\x30', chr(128512)"),
        q(b"SET client_encoding = 'euc_jis_2004'"),
        q(b"SELECT '\xa4\xf7', length('\xa4\xf7')"),
        q(b"SET client_encoding = 'sql_ascii'"),
        q(b"SELECT '\xe8\xa1\xa8', octet_length('\xe8\xa1\xa8')"),
        q(b"SELECT '\xff'"),
        q(b"SET client_encoding = 'koi8r'"),
        q(b"SELECT '\xc1', chr(1072), chr(233)"),
        q(b"SET client_encoding = 'utf8'"),
        q(b"SELECT '\xff'"),
        x(b"SELECT $1::text", &[(0, b"a\xffb")], &[0]),
        q(b"SELECT '\xe8\xa1\xa8'"),
    ]
}

async fn oracle_schema() -> Result<()> {
    let oracle = connect(&meta()?).await?;
    exec(
        &oracle,
        &format!("DROP SCHEMA IF EXISTS {SCHEMA} CASCADE; CREATE SCHEMA {SCHEMA}"),
    )
    .await
}

pub(crate) async fn checks(report: &mut Report) -> Result<()> {
    oracle_schema().await?;
    report.check(
        "SET, SET NAMES, set_config() and RESET take each client encoding Postgres has a \
         conversion of by any of its names, SHOW, pg_client_encoding() and ParameterStatus give \
         its own (UNICODE as written), a block's SET rolls back; MULE_INTERNAL is refused with \
         0A000, a name of none with 22023",
        alike(&[], &names_script()).await,
    );
    report.check(
        "a LATIN1 client's queries, text and binary parameters, rows, column names, messages \
         and COPY data (text, CSV and binary, without ENCODING) are in LATIN1, in the rowstore \
         and the columnstore; a character it has none of is refused with 22P05 where Postgres \
         refuses it, after the rows before it",
        alike(&[("client_encoding", b"LATIN1")], &latin1_script()).await,
    );
    report.check(
        "an SJIS client's backslash trail bytes are part of their character; bytes that are no \
         character (22021) or of none in Unicode (22P05) fail the query, Parse or Bind with \
         Postgres's message and Bind's CONTEXT, and the block; BIG5, GB18030, EUC_JIS_2004, \
         KOI8R convert as Postgres does, SQL_ASCII and UTF8 are checked as UTF-8",
        alike(&[("client_encoding", b"sjis")], &multibyte_script()).await,
    );
    let mut startup = Vec::new();
    for params in [
        &[("client_encoding", &b"'win1252'"[..])][..],
        &[
            ("options", b"-c client_encoding=koi8r"),
            ("client_encoding", b"euc_kr"),
        ],
        &[("options", b"-c client_encoding=koi8r")],
        &[("client_encoding", b"nosuch")],
        &[("client_encoding", b"mule_internal")],
    ] {
        startup.push(alike(params, &[q(b"SHOW client_encoding")]).await);
    }
    report.check(
        "client_encoding at startup is the session's, over the options' -c; a name of no \
         encoding is refused with 22023, MULE_INTERNAL with Postgres's 0A000",
        startup.into_iter().collect(),
    );
    Ok(())
}
