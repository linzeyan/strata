//! COPY as Postgres 17 reads and writes it (design.md D21, 6i), part of T4: each script runs on
//! strata, into a rowstore and then a columnstore table, and on meta's Postgres, through the
//! simple protocol, and must answer alike, message by message: errors with their SQLSTATE,
//! message, DETAIL, HINT and CONTEXT (`COPY t, line N, column c: "v"`), NOTICEs with theirs,
//! command tags, rows, COPY TO's data.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;

use crate::common::*;
use crate::sql::{send, startup};

/// The schema the scripts run in on Postgres; strata's tables are public's.
const SCHEMA: &str = "copy_6i";

/// A statement and the data a COPY FROM STDIN in it reads. `{with}` in a CREATE TABLE is the
/// columnstore's WITH on strata's second run (the transcript shows the statement as written);
///`flush <table>` waits until strata's columnstore
/// table has no hot rows (STRATA_FLUSH_ROWS=1), and is nothing on Postgres.
pub(crate) type Step = (String, Vec<u8>);

pub(crate) fn step(sql: &str, data: &[u8]) -> Step {
    (sql.to_owned(), data.to_vec())
}

/// What a server answers to `script`, one line per message. COPY data goes in pieces of 7 bytes,
/// so that rows and characters span CopyData messages.
pub(crate) async fn transcript(
    dsn: &str,
    params: &[(&str, &str)],
    script: &[Step],
    with: &str,
) -> Result<Vec<String>> {
    let mut stream = startup(dsn, params).await?;
    let mut seen = Vec::new();
    for (sql, data) in script {
        if let Some(table) = sql.strip_prefix("flush ") {
            if !with.is_empty() {
                flushed(table, Duration::from_secs(20)).await?;
            }
            continue;
        }
        // A DROP's answer depends on what an earlier run left, so it is not compared.
        let mut dropped = Vec::new();
        let seen = if sql.starts_with("DROP TABLE IF EXISTS") {
            &mut dropped
        } else {
            seen.push(format!("> {sql}"));
            &mut seen
        };
        let sql = sql.replace("{with}", with);
        send(&mut stream, b'Q', &[sql.as_bytes(), b"\0"].concat()).await?;
        answers(&mut stream, data, seen)
            .await
            .with_context(|| sql.clone())?;
    }
    Ok(seen)
}

async fn answers(stream: &mut TcpStream, data: &[u8], seen: &mut Vec<String>) -> Result<()> {
    loop {
        let kind = stream.read_u8().await?;
        let length = usize::try_from(stream.read_i32().await? - 4)?;
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await?;
        let field = |name: u8| {
            body.split(|&b| b == 0)
                .find_map(|f| f.strip_prefix(&[name]))
                .map(|f| String::from_utf8_lossy(f).into_owned())
        };
        match kind {
            b'G' => {
                for piece in data.chunks(7) {
                    send(stream, b'd', piece).await?;
                }
                send(stream, b'c', &[]).await?;
            }
            b'C' => seen.push(format!(
                "tag {}",
                String::from_utf8_lossy(&body[..length - 1])
            )),
            b'E' => seen.push(format!(
                "error {} {:?} detail {:?} hint {:?} context {:?} at {:?}",
                field(b'C').unwrap_or_default(),
                field(b'M').unwrap_or_default(),
                field(b'D'),
                field(b'H'),
                field(b'W'),
                field(b'P'),
            )),
            b'N' => seen.push(format!(
                "notice {:?} context {:?}",
                field(b'M').unwrap_or_default(),
                field(b'W')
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
                    values.push(format!("{:?}", String::from_utf8_lossy(&body[at..at + n])));
                    at += n;
                }
                seen.push(format!("row {}", values.join(",")));
            }
            // Bytes, which an ENCODING's need not be UTF-8.
            b'd' => seen.push(format!("data {:?}", bytes::Bytes::from(body))),
            b'Z' => {
                seen.push(format!("ready {}", body[0] as char));
                return Ok(());
            }
            _ => {}
        }
    }
}

/// `script` on strata into a rowstore and a columnstore, and on Postgres: the first statement
/// that answers otherwise, with both answers.
async fn alike(script: &[Step]) -> Result<()> {
    alike_in(script, &["", " WITH (storage = 'columnstore')"]).await
}

/// `alike`, on strata into the stores `withs` only.
async fn alike_in(script: &[Step], withs: &[&str]) -> Result<()> {
    let options = format!("-c search_path={SCHEMA}");
    let postgres = transcript(&meta()?, &[("options", &options)], script, "").await?;
    for &with in withs {
        let strata = transcript(&aggregator()?, &[], script, with).await?;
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

/// A column of each type and a value its input function refuses.
const REFUSED: &[(&str, &str, &str)] = &[
    ("i2", "int2", "70000"),
    ("i4", "int4", "1.5"),
    ("i8", "int8", "x"),
    ("f4", "float4", "1e99"),
    ("f8", "float8", "nan?"),
    ("n", "numeric", "abc"),
    ("n2", "numeric(5,2)", "1e9"),
    ("n3", "numeric(4,2)", "123.456"),
    ("n4", "numeric(3,1)", "1_000"),
    ("n5", "numeric(3,1)", "Infinity"),
    ("b", "bool", "maybe"),
    ("d", "date", "2020-13-01"),
    ("ts", "timestamp", "2020-01-01 25:00"),
    ("tz", "timestamptz", "2020-01-01 00:00 +99"),
    ("tm", "time", "24:00:01"),
    ("iv", "interval", "1 fortnight"),
    ("u", "uuid", "123"),
    ("j", "json", "[1,"),
    ("jb", "jsonb", "{\"a\"}"),
    ("by", "bytea", "\\\\xZZ"),
    ("ma", "macaddr", "01:02"),
    ("m8", "macaddr8", "zz"),
    ("bi", "bit(3)", "1x"),
    ("bj", "bit(3)", "1x1"),
    ("vb", "varbit(2)", "111"),
    ("mo", "money", "12abc"),
    ("tt", "timetz", "25:00+01"),
    ("x", "xml", "<a>"),
    ("ai", "int[]", "{1,x}"),
    ("at", "text[]", "{a"),
    ("o", "oid", "-1x"),
    ("v", "varchar(2)", "abc"),
    ("c", "char(2)", "abc"),
    ("jp", "jsonpath", "$$$"),
];

fn refused_table(name: &str) -> String {
    let columns: Vec<String> = REFUSED.iter().map(|(n, t, _)| format!("{n} {t}")).collect();
    format!(
        "CREATE TABLE {name} (k int, {}){{with}}",
        columns.join(", ")
    )
}

/// Each value refused in text and CSV, stopping the COPY, and skipped with ON_ERROR ignore.
fn refused_script() -> Vec<Step> {
    let mut script = vec![
        step("DROP TABLE IF EXISTS c6_types", b""),
        step(&refused_table("c6_types"), b""),
    ];
    for (name, _, value) in REFUSED {
        let text = format!("1\t\\N\n2\t{value}\n");
        let csv = format!("1,\n2,\"{}\"\n", value.replace("\\\\", "\\"));
        script.push(step(
            &format!("COPY c6_types (k, {name}) FROM STDIN"),
            text.as_bytes(),
        ));
        script.push(step(
            &format!("COPY c6_types (k, {name}) FROM STDIN (FORMAT csv)"),
            csv.as_bytes(),
        ));
        script.push(step(
            &format!(
                "COPY c6_types (k, {name}) FROM STDIN (ON_ERROR ignore, LOG_VERBOSITY verbose)"
            ),
            text.as_bytes(),
        ));
    }
    script.push(step("flush c6_types", b""));
    script.push(step(
        "SELECT count(*), count(DISTINCT k) FROM c6_types",
        b"",
    ));
    script
}

/// Mistakes in the data's form: the line they are in, and its text once it has been read.
const FORMAT_ERRORS: &[(&str, &[u8])] = &[
    ("COPY c6_t (a) FROM STDIN", b"1\nx\n"),
    ("COPY c6_t FROM STDIN", b"1\tok\n2\n"),
    ("COPY c6_t FROM STDIN", b"1\tok\n2\t3\t4\n"),
    (
        "COPY c6_t FROM STDIN (FORMAT csv)",
        b"1,ok\n2,\"open\n\\.\n",
    ),
    ("COPY c6_t FROM STDIN (FORMAT csv)", b"1,ok\n2,\"open"),
    ("COPY c6_t FROM STDIN", b"1\tab\\xffcd\n"),
    ("COPY c6_t FROM STDIN", b"1\tab\\0cd\n"),
    ("COPY c6_t FROM STDIN", b"1\tok\n2\tab\xe4\x41cd\n"),
    ("COPY c6_t FROM STDIN", b"1\tok\n2\tab\xe4"),
    ("COPY c6_t FROM STDIN", b"1\tok\n2\tab\0\n"),
    // The first 7-byte piece ends 3 bytes into a 4-byte sequence: Postgres waits for more before
    // it reports the sequence, and shows its 4 bytes.
    ("COPY c6_t FROM STDIN", b"1\tab\xf0\x41cd\n"),
    ("COPY c6_t FROM STDIN (FORMAT csv)", b"1,ok\n2,\xff\n"),
    ("COPY c6_t (a) FROM STDIN (HEADER true)", b"\xff\n1\n"),
    // Not read: after the end of the data.
    ("COPY c6_t (a) FROM STDIN", b"1\n\\.\n\xff\n"),
    // Cut at 100 bytes, between characters.
    (
        "COPY c6_t FROM STDIN",
        "1\téééééééééééééééééééééééééééééééééééééééééééééééééééééééééééé\t3\n".as_bytes(),
    ),
    (
        "COPY c6_t FROM STDIN",
        "xéééééééééééééééééééééééééééééééééééééééééééééééééééééééééééé\t3\n".as_bytes(),
    ),
    ("COPY c6_t (a) FROM STDIN", b"\n"),
    // Postgres converts each row before it reads the next, and a row's values before its missing
    // one.
    ("COPY c6_t FROM STDIN", b"x\tok\n2\t3\t4\n"),
    ("COPY c6_t FROM STDIN", b"1\tok\nx\n"),
    (
        "COPY c6_t FROM STDIN (FORMAT csv)",
        b"0,z\n1,\"a\nb\"\nx,2\n",
    ),
    (
        "COPY c6_t FROM STDIN (FORMAT csv)",
        b"0,z\r\n1,\"a\r\nb\"\r\nx,2\r\n",
    ),
    (
        "COPY c6_t FROM STDIN (ON_ERROR ignore, LOG_VERBOSITY verbose)",
        b"1\tok\nx\n2\n",
    ),
    // Skipped in the rows' order: the row before a short one is converted before it.
    (
        "COPY c6_t FROM STDIN (ON_ERROR ignore, LOG_VERBOSITY verbose)",
        b"y\tok\nx\n3\tok\n",
    ),
];

/// Line ends as the first line's, and `\.`, as Postgres 17 reads them.
const LINE_ENDS: &[(&str, &[u8])] = &[
    ("COPY c6_t FROM STDIN", b"1\tab\rcd\n"),
    ("COPY c6_t FROM STDIN", b"2\tab\r3\tcd\r"),
    ("COPY c6_t FROM STDIN", b"4\tab\r5\tcd\n"),
    ("COPY c6_t FROM STDIN", b"6\tab\r\n7\tcd\r8\tx\r\n"),
    ("COPY c6_t FROM STDIN", b"9\tab\n10\tc\\\rd\n"),
    ("COPY c6_t FROM STDIN", b"11\tab\\\n\n"),
    ("COPY c6_t FROM STDIN (FORMAT csv)", b"12,ab\rcd\n"),
    ("COPY c6_t FROM STDIN (FORMAT csv)", b"13,\"ab\rcd\"\n"),
    ("COPY c6_t FROM STDIN (FORMAT csv)", b"14,ab\r\n15,x\n"),
    ("COPY c6_t FROM STDIN (FORMAT csv)", b"16,ab\n17,x\r\n"),
    ("COPY c6_t FROM STDIN (FORMAT csv)", b"18,ab\r19,x\r"),
    ("COPY c6_t FROM STDIN (FORMAT csv)", b"20,ab\n\\.\n21,x\n"),
    ("COPY c6_t FROM STDIN (FORMAT csv)", b"22,ab\n\\.x\n"),
    ("COPY c6_t FROM STDIN", b"23\tab\n\\.x\n"),
    ("COPY c6_t FROM STDIN", b"24\tab\n\\.\r\n"),
    ("COPY c6_t FROM STDIN", b"25\tab\r\n\\.\n"),
    ("COPY c6_t FROM STDIN", b"26\tab\\.\n27\tx\n"),
    ("COPY c6_t FROM STDIN", b"28\tab\n\\."),
    ("COPY c6_t FROM STDIN", b"29\tab\\"),
    ("COPY c6_t FROM STDIN (FORMAT csv)", b"30,z\n\\."),
    ("COPY c6_t FROM STDIN (FORMAT csv)", b"31,z\r\n\\.\n"),
    ("COPY c6_t FROM STDIN (FORMAT csv)", b"32,z\n\\.\r\n"),
    ("COPY c6_t FROM STDIN (FORMAT csv)", b"33,\"z\n\\.\n\"\n"),
    ("COPY c6_t FROM STDIN (FORMAT csv)", b"34,z\n,\\.\n"),
    ("COPY c6_t FROM STDIN", b"35\tz\r\\.\r"),
    ("COPY c6_t FROM STDIN", b"36\tz\r\\.\n"),
    ("COPY c6_t FROM STDIN (FORMAT csv)", b"37,z\r\\.\n"),
    ("COPY c6_t (b) FROM STDIN (FORMAT csv)", b"\\.\n"),
    ("COPY c6_t FROM STDIN", b"38\ta\\\r\n"),
];

fn table_script(table_steps: &[(&str, &[u8])]) -> Vec<Step> {
    let mut script = vec![
        step("DROP TABLE IF EXISTS c6_t", b""),
        step("CREATE TABLE c6_t (a int, b text){with}", b""),
    ];
    script.extend(table_steps.iter().map(|(sql, data)| step(sql, data)));
    script.push(step("flush c6_t", b""));
    script.push(step("SELECT a, b FROM c6_t ORDER BY a, b", b""));
    script
}

/// Binary COPY's file header, a tuple of `fields` (None: NULL), and its trailer.
const HEADER: &[u8] = b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0";

fn tuple(fields: &[Option<&[u8]>]) -> Vec<u8> {
    let mut out = (fields.len() as i16).to_be_bytes().to_vec();
    for field in fields {
        match field {
            None => out.extend((-1i32).to_be_bytes()),
            Some(f) => {
                out.extend((f.len() as i32).to_be_bytes());
                out.extend(*f);
            }
        }
    }
    out
}

const TRAILER: &[u8] = &[0xff, 0xff];

fn binary_script() -> Vec<Step> {
    let one: &[u8] = &1i32.to_be_bytes();
    let row = |v: &[u8]| tuple(&[Some(one), Some(b"x"), Some(v)]);
    let sql = "COPY c6_b FROM STDIN (FORMAT binary)";
    let mut cases: Vec<Vec<u8>> = vec![
        [
            HEADER,
            &row(b"ab"),
            &tuple(&[Some(b"\0\0"), Some(b"y"), Some(b"a")]),
            TRAILER,
        ]
        .concat(),
        [
            HEADER,
            &row(b"ab"),
            &tuple(&[Some(one), Some(b"y\xff"), Some(b"a")]),
            TRAILER,
        ]
        .concat(),
        [HEADER, &row(b"abc"), TRAILER].concat(),
        [HEADER, &row(b"a  "), TRAILER].concat(),
        [HEADER, &tuple(&[Some(one), Some(b"x")]), TRAILER].concat(),
        [HEADER, &row(b"a"), &[0, 3, 0xff, 0xff, 0xff, 0xfe], TRAILER].concat(),
        // A bad first field fails before the bad size of the next.
        [HEADER, &[0, 3, 0, 0, 0, 2, 0, 0, 0xff, 0xff, 0xff, 0xfe]].concat(),
        b"not binary at all".to_vec(),
        b"PGCOPY\n".to_vec(),
        b"PGCOPY\n\xff\r\n\0\0\0".to_vec(),
        b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0".to_vec(),
        [&HEADER[..15], &(1i32 << 16).to_be_bytes()].concat(),
        [&HEADER[..11], &(1i32 << 16).to_be_bytes(), &[0; 4], TRAILER].concat(),
        [&HEADER[..11], &(1i32 << 17).to_be_bytes(), &[0; 4], TRAILER].concat(),
        [&HEADER[..15], &(-1i32).to_be_bytes(), TRAILER].concat(),
        // No trailer, a stray byte where the next field count would be: the end.
        [HEADER, &row(b"a")].concat(),
        [HEADER, &row(b"a"), &[0]].concat(),
        [HEADER, &row(b"a")[..10]].concat(),
        [HEADER, &row(b"a")[..4]].concat(),
        [HEADER, &row(b"a"), TRAILER, b"more"].concat(),
    ];
    // The third row's second field cut short.
    cases.push(
        [
            HEADER,
            &row(b"a"),
            &tuple(&[Some(one), None, Some(b"a")]),
            &row(b"a"),
            b"\0\x03\0\0\0\x04\0\0\0\x05",
            TRAILER,
        ]
        .concat(),
    );
    let mut script = vec![
        step("DROP TABLE IF EXISTS c6_b", b""),
        step("CREATE TABLE c6_b (a int, b text, v varchar(2)){with}", b""),
    ];
    script.extend(cases.iter().map(|data| step(sql, data)));
    // A bit(3) of the wrong length, a varbit(2) too long, a jsonb that is not JSON.
    script.push(step("DROP TABLE IF EXISTS c6_bb", b""));
    script.push(step(
        "CREATE TABLE c6_bb (k int, b bit(3), v varbit(2), j jsonb){with}",
        b"",
    ));
    let bits = |n: i32, byte: u8| [&n.to_be_bytes()[..], &[byte]].concat();
    for (b, v, j) in [
        (bits(3, 0xa0), bits(2, 0xc0), b"\x01{}".to_vec()),
        (bits(2, 0x80), bits(2, 0xc0), b"\x01{}".to_vec()),
        (bits(3, 0xa0), bits(3, 0xe0), b"\x01{}".to_vec()),
        (bits(3, 0xa0), bits(1, 0x80), b"\x01{".to_vec()),
    ] {
        let data = [
            HEADER,
            &tuple(&[Some(one), Some(&b), Some(&v), Some(&j)]),
            TRAILER,
        ]
        .concat();
        script.push(step("COPY c6_bb FROM STDIN (FORMAT binary)", &data));
    }
    script.push(step("flush c6_b", b""));
    script.push(step("flush c6_bb", b""));
    script.push(step(
        "SELECT a, b, v, length(v) FROM c6_b ORDER BY a, b, v",
        b"",
    ));
    script.push(step("SELECT k, b, v, j FROM c6_bb ORDER BY k", b""));
    script
}

/// Values the leaves would cut or refuse, as Postgres's input functions cut and refuse them in a
/// COPY; and the session's DateStyle and zone, which COPY reads its dates and times in.
fn stored_script() -> Vec<Step> {
    let mut script = vec![
        step("DROP TABLE IF EXISTS c6_s", b""),
        step(
            "CREATE TABLE c6_s (k int, v varchar(2), c char(2), b bit(3), vb varbit(2), \
             d date, ts timestamp, tz timestamptz){with}",
            b"",
        ),
        step(
            "COPY c6_s (k, v, c, b, vb) FROM STDIN",
            b"1\tab   \tab  \t101\t11\n2\tab\tab\t1x\t1\n",
        ),
        step(
            "COPY c6_s (k, v, c, b, vb) FROM STDIN",
            "3\téé \tx\t101\t11\n4\téé\u{3000}\tx\t101\t11\n".as_bytes(),
        ),
        step(
            "COPY c6_s (k, v, c, b, vb) FROM STDIN",
            "5\téé \tx\t101\t11\n".as_bytes(),
        ),
        step(
            "COPY c6_s (k, v, c, b, vb) FROM STDIN (FORMAT csv, ON_ERROR ignore, \
             LOG_VERBOSITY verbose)",
            b"6,abc,x,101,1\n7,a,abc,101,1\n8,a,x,1,1\n9,a,x,101,111\n10,a,x,x0,1\n11,a,x,b101,\
              x3\n12,a,x,b1x1,b1\n",
        ),
        step("SET datestyle = 'SQL, DMY'", b""),
        step("SET timezone = 'Asia/Taipei'", b""),
        step(
            "COPY c6_s (k, d, ts, tz) FROM STDIN",
            b"20\t01/02/2020\t03/04/2020 05:06\t2020-01-01 00:00\n",
        ),
        step(
            "COPY c6_s (k, d) FROM STDIN (FORMAT csv)",
            b"21,13/13/2020\n",
        ),
        step(
            "COPY c6_s (k, d) FROM STDIN (FORMAT csv, ON_ERROR ignore)",
            b"22,13/12/2020\n23,12/13/2020\n",
        ),
        step("RESET datestyle", b""),
        step("SET timezone = 'UTC'", b""),
        step("flush c6_s", b""),
        step("SELECT k, v, c, b, vb, d, ts, tz FROM c6_s ORDER BY k", b""),
    ];
    // A NOTICE of each row skipped, before the error a later row fails the COPY with.
    script.push(step(
        "COPY c6_s (k, v) FROM STDIN (ON_ERROR ignore, LOG_VERBOSITY verbose)",
        b"30\tabc\n31\n",
    ));
    script
}

/// COPY FROM's options, each list read as Postgres's grammar and ProcessCopyOptions read it:
/// in either syntax, with its errors in their order, at their places.
const FROM_OPTIONS: &[&str] = &[
    "(nope)",
    "(nope 1)",
    "(format csv, format text)",
    "(format 'CSV')",
    "(format \"csv\")",
    "(format csv, nope)",
    "(\"FORMAT\" csv)",
    "(format)",
    "(format 1)",
    "(format *)",
    "(freeze yes)",
    "(freeze 't')",
    "(freeze 2)",
    "(freeze 1.0)",
    "(freeze 0)",
    "(freeze off)",
    "(freeze 'False')",
    "(freeze maybe, nope)",
    "(nope, freeze maybe)",
    "(header 1)",
    "(header 0)",
    "(header 'off')",
    "(header)",
    "(header 1.0)",
    "(header (a))",
    "(header 2)",
    "(delimiter)",
    "(delimiter 1)",
    "(delimiter '|', delimiter '|')",
    "(delimiter *)",
    "(delimiter '')",
    "(delimiter 'ab')",
    "(delimiter 'é')",
    "(null)",
    "(null 1)",
    "(null *)",
    "(null 'a\tb')",
    "(null 'a\tb', delimiter 'a')",
    "(format csv, null 'x,y')",
    "(format csv, null '\"', default 'x')",
    "(default)",
    "(format binary, default 'x')",
    "(format binary, on_error ignore, default 'x')",
    "(default 'a\tb')",
    "(default 'x\ny')",
    "(null 'x\ny', default 'a\tb')",
    "(null '\\N', default '\\N')",
    "(default '\\N')",
    "(format csv, default '')",
    "(format csv, null 'a', default 'a')",
    "(format csv, default 'a\"')",
    "(default 'x', delimiter 'x')",
    "(default 'x', null 'x', delimiter 'ab')",
    "(null 'x', default 'xy')",
    "(encoding 'nope')",
    "(encoding '')",
    "(encoding 1)",
    "(encoding)",
    "(encoding 'utf8', encoding 'utf8')",
    "(encoding 'UTF-8')",
    "(encoding ' utf 8 ')",
    "(encoding unicode)",
    "(force_null)",
    "(force_null 'a')",
    "(force_null *)",
    "(force_null (a, b))",
    "(force_null ('a'))",
    "(format csv, force_null (a), force_null (b))",
    "(format csv, force_null (z))",
    "(format csv, force_null (A))",
    "(format csv, force_null (\"A\"))",
    "(format csv, force_null (a, a))",
    "(format csv, force_null (a, z))",
    "(format csv, force_null (z, a, a))",
    "(format csv, force_not_null *, force_not_null (a))",
    "(format csv, force_quote (a))",
    "(force_quote (a))",
    "(force_quote *, force_not_null *)",
    "(format csv, force_quote *, force_not_null *)",
    "(format csv, freeze, default 'x', force_quote (a))",
    "(on_error)",
    "(on_error nope)",
    "(on_error 1)",
    "(on_error ignore, on_error stop)",
    "(on_error 'IGNORE')",
    "(log_verbosity nope)",
    "(log_verbosity verbose, log_verbosity default)",
    "(log_verbosity 'Verbose')",
    "(on_error ignore, format binary)",
    "(format binary, delimiter ',', null 'x')",
    "(format binary, header, delimiter ',')",
    "(format binary, header, quote 'x')",
    "(format binary, on_error ignore, header)",
    "(format binary, header false)",
    "(format binary, quote 'x')",
    "(format binary, force_null (a))",
    "(quote 'x')",
    "(escape 'x')",
    "(quote 'x', delimiter 'a')",
    "(format csv, quote 'ab')",
    "(format csv, escape '')",
    "(format csv, escape 'ab', quote 'xy')",
    "(format csv, quote '\\', delimiter '\\')",
    "(format csv, delimiter '\"')",
    "(freeze, format text, delimiter 'ab')",
    "(freeze, nope)",
    "CSV FORCE NOT NULL a",
    "CSV FORCE NULL a, b",
    "CSV FORCE NOT NULL *",
    "CSV FORCE QUOTE a",
    "CSV FORCE QUOTE *",
    "CSV FORCE NULL z",
    "FORCE NULL a",
    "CSV FORCE NOT NULL a FORCE NOT NULL b",
    "CSV QUOTE AS 'x' ESCAPE 'y' HEADER",
    "ENCODING 'utf8'",
    "ENCODING utf8",
    "BINARY CSV",
    "CSV CSV",
    "DELIMITER 'ab'",
    "HEADER HEADER",
    "WITH DELIMITER AS '|' NULL AS 'nil'",
    "USING DELIMITERS '|'",
    "WITH (FORMAT csv)",
    "WITH",
    "(format csv,)",
    "(format csv",
    "(format csv) nope",
];

/// COPY TO's.
const TO_OPTIONS: &[&str] = &[
    "(format csv, force_null (a))",
    "(format csv, force_not_null (a))",
    "(force_quote (a))",
    "(format csv, force_quote (zz))",
    "(format csv, force_quote (b, b))",
    "(format csv, force_quote (a), force_quote (b))",
    "(format csv, force_null (a), force_not_null (a))",
    "(force_null (a), force_quote (a))",
    "(format csv, force_null *)",
    "(freeze)",
    "(freeze false)",
    "(format binary, freeze)",
    "(default 'x', freeze)",
    "(freeze, default 'x')",
    "(header match)",
    "(header match, format binary)",
    "(header 'Match')",
    "(default 'x')",
    "(on_error ignore)",
    "(on_error nope)",
    "CSV FORCE QUOTE a, b FREEZE",
];

fn options_script() -> Vec<Step> {
    let mut script = vec![
        step("DROP TABLE IF EXISTS c6_o", b""),
        step("CREATE TABLE c6_o (a int, b text, \"A\" int){with}", b""),
    ];
    for options in FROM_OPTIONS {
        script.push(step(&format!("COPY c6_o FROM STDIN {options}"), b""));
    }
    for options in TO_OPTIONS {
        script.push(step(&format!("COPY c6_o TO STDOUT {options}"), b""));
    }
    // FORCE_QUOTE's columns are the query's, which name no relation.
    for sql in [
        "COPY c6_o (a) FROM STDIN (format csv, force_null (b))",
        "COPY c6_o (a) FROM STDIN (format csv, force_not_null (b))",
        "COPY c6_o (a) FROM STDIN (format csv, force_null (a), force_not_null (b))",
        "COPY c6_o (a, a) FROM STDIN (format csv, force_not_null (b))",
        "COPY c6_o (a, zz) FROM STDIN (format csv, force_null (zz))",
        "COPY c6_o (a) TO STDOUT (format csv, force_quote (b))",
        "COPY c6_o (a) TO STDOUT (format csv, force_quote (a, a))",
        "COPY c6_o (a) TO STDOUT (format csv, force_quote (zz, b))",
        "COPY c6_o (a, zz) TO STDOUT (format csv, force_quote (zz))",
        "COPY c6_o (a, a) TO STDOUT",
        "COPY (SELECT 1 AS a, 'x' AS b) TO STDOUT (FORMAT csv, FORCE_QUOTE (b))",
        "COPY (SELECT 1 AS a, 'x' AS b) TO STDOUT (FORMAT csv, FORCE_QUOTE (z))",
        "COPY (SELECT 1 AS a, 'x' AS b) TO STDOUT (FORMAT csv, FORCE_QUOTE (b, b))",
        "COPY (SELECT 1 AS a, 'x' AS b, 2 AS a) TO STDOUT (FORMAT csv, FORCE_QUOTE (a))",
        "COPY (SELECT 1 AS a, NULL::text AS b, '' AS c) TO STDOUT (FORMAT csv, FORCE_QUOTE *, \
         HEADER)",
        "COPY (SELECT 1 AS a, NULL::text AS b, '' AS c) TO STDOUT (FORMAT csv, FORCE_QUOTE *, \
         NULL 'N')",
        "COPY (SELECT 1 AS a, 'a\"b' AS b) TO STDOUT (FORMAT csv, FORCE_QUOTE (a), QUOTE '''')",
        "COPY (SELECT 1 AS a, 'x' AS b) TO STDOUT CSV FORCE QUOTE *",
    ] {
        script.push(step(sql, b""));
    }
    script
}

/// HEADER MATCH: the header line holds the COPY's columns' names, decoded as a row's fields.
fn header_script() -> Vec<Step> {
    let mut script = vec![
        step("DROP TABLE IF EXISTS c6_h", b""),
        step("CREATE TABLE c6_h (a int, \"B\" text, c text){with}", b""),
        step("DROP TABLE IF EXISTS c6_h1", b""),
        step("CREATE TABLE c6_h1 (a int){with}", b""),
    ];
    for (options, data) in [
        ("header match", &b"a\tB\tc\n1\tx\ty\n"[..]),
        ("header match", b"a\tb\tc\n1\tx\ty\n"),
        ("header match", b"a\tB\n1\tx\ty\n"),
        ("header match", b"a\tB\tc\td\n"),
        ("header match", b"a\t\\N\tc\n"),
        ("header match", b"a\t\\x42\tc\n2\tx\ty\n"),
        ("header match, null 'c'", b"a\tB\tc\n"),
        ("header match", b""),
        ("header match", b"\\.\n"),
        ("format csv, header match", b""),
        ("format csv, header match", b"a,\"B\",c"),
        ("format csv, header match", b"a,B,\n"),
        ("format csv, header match", b"a,B,\"\"\n"),
        ("format csv, header match", b"A,B,c\n"),
        ("format csv, header 'MATCH', on_error ignore", b"a,B,x\n"),
        ("header match", b"a\tB\t\xff\n"),
        ("header match", b"a\tB\tc\r\n3\tx\ty\n"),
        ("format csv, header match", b"\"a\nb\",B,c\n"),
        ("header match, default 'c'", b"a\tB\tc\n"),
        ("header match", b"a\tB\tc\n4\tx\n"),
    ] {
        script.push(step(&format!("COPY c6_h FROM STDIN ({options})"), data));
    }
    for (sql, data) in [
        ("COPY c6_h1 FROM STDIN (header match)", &b""[..]),
        ("COPY c6_h1 FROM STDIN (format csv, header match)", b""),
        ("COPY c6_h1 FROM STDIN (format csv, header match)", b"a"),
        ("COPY c6_h1 FROM STDIN (header match)", b"A\n"),
        (
            "COPY c6_h (c, a) FROM STDIN (header match)",
            b"c\ta\nz\t5\n",
        ),
        ("COPY c6_h (c, a) FROM STDIN (header match)", b"a\tc\n"),
        ("flush c6_h", b""),
        ("SELECT * FROM c6_h ORDER BY a", b""),
    ] {
        script.push(step(sql, data));
    }
    script
}

/// FORCE_NOT_NULL, FORCE_NULL and FORCE_QUOTE, and DEFAULT, with data.
fn forced_script() -> Vec<Step> {
    let mut script = vec![
        step("DROP TABLE IF EXISTS c6_g", b""),
        step(
            "CREATE TABLE c6_g (k int, a text, b text, c int){with}",
            b"",
        ),
    ];
    for (options, data) in [
        (
            "FORMAT csv, FORCE_NOT_NULL (a), FORCE_NULL (b)",
            &b"1,,,\n2,\"\",\"\",\n3,x,x,\n"[..],
        ),
        ("FORMAT csv, FORCE_NOT_NULL *, NULL 'N'", b"4,N,N,\n"),
        (
            "FORMAT csv, FORCE_NOT_NULL (a, b), NULL 'N'",
            b"5,N,\"N\",N\n",
        ),
        ("FORMAT csv, FORCE_NULL *, NULL 'N'", b"6,N,\"N\",\"N\"\n"),
        (
            "FORMAT csv, FORCE_NULL (a), FORCE_NOT_NULL (a)",
            b"7,,x,\n8,\"\",x,\n",
        ),
        ("FORMAT csv, FORCE_NOT_NULL (c)", b"9,,,\n"),
        (
            "FORMAT csv, FORCE_NOT_NULL (c), ON_ERROR ignore",
            b"10,,,\n",
        ),
        ("FORMAT csv, FORCE_NULL (c)", b"11,,,\"\"\n"),
        (
            "FORMAT csv, FORCE_NOT_NULL (a), HEADER",
            b"k,a,b,c\n12,,,\n",
        ),
        ("FORMAT csv, FORCE_NOT_NULL (a)", b"13\n"),
    ] {
        script.push(step(&format!("COPY c6_g FROM STDIN ({options})"), data));
    }
    for sql in [
        "flush c6_g",
        "SELECT k, a, b, c, a IS NULL, b IS NULL FROM c6_g ORDER BY k",
        "COPY (SELECT * FROM c6_g ORDER BY k) TO STDOUT (FORMAT csv, FORCE_QUOTE (c, a))",
        "COPY (SELECT k, a FROM c6_g ORDER BY k) TO STDOUT (FORMAT csv, FORCE_QUOTE *, HEADER)",
        "DROP TABLE IF EXISTS c6_g1",
        "CREATE TABLE c6_g1 (k int, a text, g int GENERATED ALWAYS AS (k * 2) STORED){with}",
        "INSERT INTO c6_g1 VALUES (1, 'x\"y')",
        "flush c6_g1",
        "COPY c6_g1 TO STDOUT (FORMAT csv, FORCE_QUOTE (a))",
        "COPY c6_g1 TO STDOUT (FORMAT csv, FORCE_QUOTE *, QUOTE '|', ESCAPE '!')",
        "COPY c6_g1 (a, k) TO STDOUT (FORMAT csv, FORCE_QUOTE (k))",
        "COPY c6_g1 TO STDOUT (FORMAT csv, FORCE_QUOTE (g))",
        "COPY c6_g1 FROM STDIN (FORMAT csv, FORCE_NULL (g))",
        "COPY c6_g1 (g) TO STDOUT",
    ] {
        script.push(step(sql, b""));
    }
    script
}

fn default_script() -> Vec<Step> {
    let mut script = vec![
        step("SET timezone = 'UTC'", b""),
        step("DROP TABLE IF EXISTS c6_d", b""),
        step(
            "CREATE TABLE c6_d (k int, a int DEFAULT 7, b text DEFAULT 'dflt', c text, \
             n int NOT NULL DEFAULT 9, t timestamptz DEFAULT '2020-01-01'){with}",
            b"",
        ),
        // A serial's ids, which a failed COPY would leave a gap in on Postgres alone.
        step("DROP TABLE IF EXISTS c6_ds", b""),
        step("CREATE TABLE c6_ds (k int, s serial){with}", b""),
    ];
    for (sql, data) in [
        (
            "COPY c6_d (k, a, b, c, n) FROM STDIN (default 'D')",
            &b"1\tD\tD\tD\tD\n2\t\\N\tx\tD \t5\n"[..],
        ),
        (
            "COPY c6_d (k, b) FROM STDIN (default '\\D')",
            b"3\t\\D\n4\t\\\\D\n",
        ),
        (
            "COPY c6_d (k, a, b) FROM STDIN (format csv, default 'D')",
            b"5,D,\"D\"\n6,\"D\",D\n7,,\n",
        ),
        (
            "COPY c6_d (k, b) FROM STDIN (format csv, default '')",
            b"8,\n",
        ),
        (
            "COPY c6_d (k, b) FROM STDIN (format csv, null 'N', default '')",
            b"9,\n10,\"\"\n11,N\n",
        ),
        (
            "COPY c6_d (k, a) FROM STDIN (default 'D', on_error ignore)",
            b"12\tD\n13\tx\n14\tD\n",
        ),
        (
            "COPY c6_d (k, a) FROM STDIN (default 'D', header true)",
            b"k\tD\n15\tD\n",
        ),
        ("COPY c6_d (k, a, b) FROM STDIN (default 'D')", b"16\tD\n"),
        (
            "COPY c6_d (k, a, b) FROM STDIN (default 'D')",
            b"17\tD\tD\tD\n",
        ),
        ("COPY c6_d (k, n) FROM STDIN (default 'D')", b"18\tD\n"),
        ("COPY c6_d (k, c) FROM STDIN (default 'D')", b"19\tD\n"),
        (
            "COPY c6_d (k, a) FROM STDIN (default 'é')",
            "20\té\n".as_bytes(),
        ),
        (
            "COPY c6_d (k, t) FROM STDIN (default 'D')",
            b"21\tD\n22\t2021-01-01\n",
        ),
        (
            "COPY c6_ds (k, s) FROM STDIN (default 'D')",
            b"1\tD\n2\t100\n3\tD\n",
        ),
        ("COPY c6_d (k, a) FROM STDIN (default 'D')", b"x\tD\n"),
        (
            "COPY c6_d (k, a) FROM STDIN (default 'D')",
            b"24\tD\nx\tD\n",
        ),
        ("COPY c6_d (k, c, a) FROM STDIN (default 'D')", b"x\tD\tD\n"),
        (
            "COPY c6_d (k, a, b) FROM STDIN (format csv, force_not_null (b), default 'D')",
            b"25,D,\n",
        ),
        ("flush c6_d", b""),
        ("SELECT k, a, b, c, n, t FROM c6_d ORDER BY k", b""),
        ("flush c6_ds", b""),
        ("SELECT k, s FROM c6_ds ORDER BY k", b""),
    ] {
        script.push(step(sql, data));
    }
    script
}

/// FREEZE, which Postgres allows into a table created or truncated in the current
/// subtransaction, without cursors open.
fn freeze_script() -> Vec<Step> {
    let mut script = vec![
        step("DROP TABLE IF EXISTS c6_f1, c6_f2, c6_f3, c6_f4", b""),
        step("CREATE TABLE c6_f1 (a int){with}", b""),
    ];
    for (sql, data) in [
        (
            "CREATE TABLE c6_f2 (a int){with}; COPY c6_f2 FROM STDIN (FREEZE)",
            &b"1\n"[..],
        ),
        (
            "CREATE TABLE c6_f3 (a int){with}; SELECT 1; COPY c6_f3 FROM STDIN (FREEZE)",
            b"1\n",
        ),
        ("TRUNCATE c6_f1; COPY c6_f1 FROM STDIN (FREEZE)", b"2\n"),
        // Refused before the data is read: its mistakes, which fail the COPY as it reads them, do
        // not come first.
        ("COPY c6_f1 FROM STDIN (FREEZE)", b"1\t2\n"),
        ("COPY c6_f1 FROM STDIN (FREEZE)", b""),
        ("COPY c6_f1 FROM STDIN FREEZE CSV", b"1,2\n"),
        ("COPY c6_f1 FROM STDIN (FREEZE false)", b"3\n"),
        ("COPY c6_f1 FROM STDIN (FREEZE 'on')", b"1\t2\n"),
        ("BEGIN", b""),
        ("TRUNCATE c6_f1", b""),
        ("COPY c6_f1 FROM STDIN (FREEZE)", b"4\n"),
        ("SAVEPOINT s", b""),
        ("COPY c6_f1 FROM STDIN (FREEZE)", b"5\n"),
        ("ROLLBACK TO s", b""),
        ("TRUNCATE c6_f1", b""),
        ("COPY c6_f1 FROM STDIN (FREEZE)", b"6\n"),
        ("RELEASE s", b""),
        ("COPY c6_f1 FROM STDIN (FREEZE)", b"7\n"),
        ("SAVEPOINT t", b""),
        ("COPY c6_f1 FROM STDIN (FREEZE)", b"8\n"),
        ("ROLLBACK TO t", b""),
        ("COPY c6_f1 FROM STDIN (FREEZE)", b"9\n"),
        ("COMMIT", b""),
        ("BEGIN", b""),
        ("CREATE TABLE c6_f4 (a int){with}", b""),
        ("SAVEPOINT s", b""),
        ("COPY c6_f4 FROM STDIN (FREEZE)", b"10\n"),
        ("ROLLBACK", b""),
        ("BEGIN", b""),
        ("CREATE TABLE c6_f4 (a int){with}", b""),
        ("DECLARE c CURSOR FOR SELECT 1", b""),
        ("COPY c6_f4 FROM STDIN (FREEZE)", b"11\n"),
        ("ROLLBACK", b""),
        ("BEGIN", b""),
        ("CREATE TABLE c6_f4 (a int){with}", b""),
        ("DECLARE c CURSOR WITH HOLD FOR SELECT 1", b""),
        ("CLOSE c", b""),
        ("COPY c6_f4 FROM STDIN (FREEZE)", b"12\n"),
        ("COMMIT", b""),
        ("DECLARE h CURSOR WITH HOLD FOR SELECT 1", b""),
        ("BEGIN", b""),
        ("TRUNCATE c6_f4", b""),
        ("COPY c6_f4 FROM STDIN (FREEZE)", b"13\n"),
        ("ROLLBACK", b""),
        ("CLOSE h", b""),
        ("BEGIN", b""),
        ("TRUNCATE c6_f1", b""),
        ("COPY c6_f1 FROM STDIN (FREEZE, FORMAT csv, nope)", b"14\n"),
        ("ROLLBACK", b""),
        ("BEGIN", b""),
        ("TRUNCATE c6_f1", b""),
        ("COPY c6_f1 (zz) FROM STDIN (FREEZE)", b"15\n"),
        ("ROLLBACK", b""),
        ("BEGIN", b""),
        ("SELECT 1", b""),
        ("TRUNCATE c6_f1", b""),
        ("COPY c6_f1 FROM STDIN (FREEZE)", b"16\n"),
        ("COMMIT", b""),
        ("flush c6_f1", b""),
        ("flush c6_f2", b""),
        ("flush c6_f4", b""),
        ("SELECT a FROM c6_f1 ORDER BY a", b""),
        (
            "SELECT a FROM c6_f2 UNION ALL SELECT a FROM c6_f4 ORDER BY a",
            b"",
        ),
    ] {
        script.push(step(sql, data));
    }
    script
}

/// ENCODING: the data converted from and to Postgres's single-byte encodings, refused where a
/// byte or character has no equivalent, with the CONTEXT of its line.
fn encoding_script() -> Vec<Step> {
    let mut script = vec![
        step("DROP TABLE IF EXISTS c6_e", b""),
        step("CREATE TABLE c6_e (k int, t text){with}", b""),
    ];
    for (sql, data) in [
        (
            "COPY c6_e FROM STDIN (ENCODING 'latin1')",
            &b"1\t\xe9t\xe9\n"[..],
        ),
        (
            "COPY c6_e FROM STDIN (ENCODING 'win1252')",
            b"2\t\x80\x9f\n3\t\x81\n",
        ),
        (
            "COPY c6_e FROM STDIN (ENCODING 'win1252', FORMAT csv)",
            b"4,ok\n5,\"a\x81\"\n",
        ),
        (
            "COPY c6_e FROM STDIN (ENCODING 'win1252', ON_ERROR ignore)",
            b"6\tx\n7\t\x81\n",
        ),
        ("COPY c6_e FROM STDIN (ENCODING 'latin1')", b"8\t\\xe9\n"),
        ("COPY c6_e FROM STDIN (ENCODING 'latin1')", b"9\ta\x00b\n"),
        (
            "COPY c6_e FROM STDIN (ENCODING 'iso_8859_7')",
            b"10\t\xae\xd2\n",
        ),
        (
            "COPY c6_e FROM STDIN (ENCODING 'iso_8859_7')",
            b"11\t\xd2\n12\t\xc1\n",
        ),
        (
            "COPY c6_e FROM STDIN (ENCODING 'koi8r', HEADER match)",
            b"k\t\xd4\n",
        ),
        ("COPY c6_e FROM STDIN (ENCODING 'koi8u')", b"13\t\xa4\xd4\n"),
        (
            "COPY c6_e FROM STDIN (ENCODING 'windows866')",
            b"14\t\x80\xf0\n",
        ),
        ("COPY c6_e FROM STDIN (ENCODING 'Latin-9')", b"15\t\xa4\n"),
        (
            "COPY c6_e FROM STDIN (ENCODING 'win1258', DELIMITER '|')",
            b"16|\xd2\xec\n",
        ),
        (
            "COPY c6_e FROM STDIN (ENCODING 'win1253')",
            b"17\tok\n18\t\xaaxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\n",
        ),
        (
            "COPY c6_e FROM STDIN (ENCODING 'sql_ascii')",
            "19\t\u{e9}\n".as_bytes(),
        ),
        (
            "COPY c6_e FROM STDIN (ENCODING 'mule_internal')",
            b"20\tx\n",
        ),
        (
            "COPY c6_e FROM STDIN (ENCODING 'latin1', FORMAT binary)",
            b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0\0\x02\0\0\0\x04\0\0\0\x0d\0\0\0\x01\xe9\xff\xff",
        ),
        ("flush c6_e", b""),
        ("SELECT k, t FROM c6_e ORDER BY k", b""),
        (
            "INSERT INTO c6_e VALUES (30, 'é€'), (31, 'aé'), (32, NULL)",
            b"",
        ),
        ("flush c6_e", b""),
        (
            "COPY (SELECT * FROM c6_e WHERE k = 31) TO STDOUT (ENCODING 'latin1')",
            b"",
        ),
        (
            "COPY (SELECT * FROM c6_e WHERE k = 31) TO STDOUT (ENCODING 'latin1', FORMAT csv, \
             HEADER)",
            b"",
        ),
        (
            "COPY (SELECT * FROM c6_e WHERE k >= 30 ORDER BY k) TO STDOUT (ENCODING 'latin1')",
            b"",
        ),
        (
            "COPY (SELECT * FROM c6_e WHERE k = 30) TO STDOUT (ENCODING 'win1252')",
            b"",
        ),
        (
            "COPY (SELECT * FROM c6_e WHERE k = 30) TO STDOUT (ENCODING 'sql_ascii')",
            b"",
        ),
        (
            "COPY (SELECT * FROM c6_e WHERE k = 30) TO STDOUT (ENCODING 'mule_internal')",
            b"",
        ),
        (
            "COPY (SELECT * FROM c6_e WHERE k = 30) TO STDOUT (ENCODING 'latin1', FORMAT binary)",
            b"",
        ),
        (
            "COPY (SELECT 'é' AS \"é\") TO STDOUT (ENCODING 'latin1', HEADER)",
            b"",
        ),
        (
            "COPY (SELECT '€' AS \"€\") TO STDOUT (ENCODING 'latin1', HEADER)",
            b"",
        ),
        (
            "COPY (SELECT 'x' AS a) TO STDOUT (ENCODING 'latin1', NULL 'é')",
            b"",
        ),
        (
            "COPY (SELECT NULL AS a) TO STDOUT (ENCODING 'latin1', NULL 'é')",
            b"",
        ),
        (
            "COPY (SELECT 1 AS a) TO STDOUT (ENCODING 'latin1', DELIMITER 'é')",
            b"",
        ),
        (
            "COPY (SELECT 'ΩЖ' AS a) TO STDOUT (ENCODING 'win1251')",
            b"",
        ),
        ("COPY (SELECT 'Ж' AS a) TO STDOUT (ENCODING 'koi8r')", b""),
        (
            "COPY (SELECT * FROM c6_e WHERE k < 2) TO STDOUT (ENCODING 'latin1', FORMAT csv, \
             FORCE_QUOTE *)",
            b"",
        ),
    ] {
        script.push(step(sql, data));
    }
    script
}

/// ENCODING of Postgres's multibyte encodings (6i-2): each converted from and to as Postgres's
/// conversion maps convert it, trail bytes that are ASCII (`\`, `@`) inside their characters,
/// combined characters, GB18030's four-byte ranges, and the refusals of incomplete, invalid and
/// unmapped sequences with as many bytes as Postgres shows, at the line it reads. The data goes
/// in 7-byte pieces: characters span them, and `\x81` ends the first piece of one script, where
/// Postgres waits for 16 bytes before it refuses it.
fn multibyte_script() -> Vec<Step> {
    let mut script = vec![
        step("DROP TABLE IF EXISTS c6_m", b""),
        step("CREATE TABLE c6_m (k int, t text){with}", b""),
    ];
    for (sql, data) in [
        (
            "COPY c6_m FROM STDIN (ENCODING 'sjis')",
            &b"1\t\x82\xa0\x95\x5c\xb1\x81\x40\x95\x5c\x95\x5c\n2\t\x95\x5c\\n\x95\x5c\\\\\n"[..],
        ),
        (
            "COPY c6_m FROM STDIN (ENCODING 'sjis', FORMAT csv, QUOTE '@')",
            b"3,\x81\x40\x95\x5c@\x81\x40,@\n",
        ),
        (
            "COPY c6_m FROM STDIN (ENCODING 'Shift-JIS', FORMAT csv, QUOTE '@')",
            b"3,@\x81\x40\x95\x5c\x81\x40@\n",
        ),
        ("COPY c6_m FROM STDIN (ENCODING 'sjis')", b"4\tok\n5\t\x82"),
        (
            "COPY c6_m FROM STDIN (ENCODING 'sjis')",
            b"4\tokk\n\x81\x20xxxxxxxxxxxxxxxxxxxx\n",
        ),
        (
            "COPY c6_m FROM STDIN (ENCODING 'sjis')",
            b"4\tok\n5\t\x81\n6\tx\n",
        ),
        (
            "COPY c6_m FROM STDIN (ENCODING 'win932')",
            b"4\tok\n5\t\x85\x40\n",
        ),
        (
            "COPY c6_m FROM STDIN (ENCODING 'sjis', ON_ERROR ignore)",
            b"4\tok\n5\t\x85\x40\n",
        ),
        (
            "COPY c6_m FROM STDIN (ENCODING 'sjis')",
            b"4\tok\n5\t\x82\x00b\n",
        ),
        (
            "COPY c6_m FROM STDIN (ENCODING 'sjis')",
            b"4\tok\n\\.\n\x81\n",
        ),
        (
            "COPY c6_m FROM STDIN (ENCODING 'shift_jis_2004')",
            b"6\t\x82\xf5\x87\xa0\n",
        ),
        (
            "COPY c6_m FROM STDIN (ENCODING 'euc_jp')",
            b"7\t\x8f\xb0\xa1\x8e\xb1\xc9\xbd\n",
        ),
        ("COPY c6_m FROM STDIN (ENCODING 'eucjp')", b"7\t\x8f\xb0\n"),
        (
            "COPY c6_m FROM STDIN (ENCODING 'euc_jis_2004')",
            b"8\t\xa4\xf7\xae\xa2\n",
        ),
        ("COPY c6_m FROM STDIN (ENCODING 'euc_cn')", b"9\t\xd6\xd0\n"),
        (
            "COPY c6_m FROM STDIN (ENCODING 'euc_cn')",
            b"9\t\x8e\xa1\xa1xxxxxxxxxxxxxxxxx\n",
        ),
        (
            "COPY c6_m FROM STDIN (ENCODING 'euc_kr')",
            b"10\t\xc7\xd1\n",
        ),
        (
            "COPY c6_m FROM STDIN (ENCODING 'euc_tw')",
            b"11\t\xc4\xe3\x8e\xa2\xa1\xa1\n",
        ),
        (
            "COPY c6_m FROM STDIN (ENCODING 'euc_tw')",
            b"11\t\x8e\xa8\xa1\xa1xxxxxxxxxxxxxxxx\n",
        ),
        (
            "COPY c6_m FROM STDIN (ENCODING 'big5')",
            b"12\t\xb3\x5c\xa5\x5c\n",
        ),
        (
            "COPY c6_m FROM STDIN (ENCODING 'win950')",
            b"12\t\x8d\x20xxxxxxxxxxxxxxxxxxx\n",
        ),
        ("COPY c6_m FROM STDIN (ENCODING 'big5')", b"12\t\x8d\x21\n"),
        (
            "COPY c6_m FROM STDIN (ENCODING 'gbk')",
            b"13\t\xd6\xd0\x81\x5c\n",
        ),
        (
            "COPY c6_m FROM STDIN (ENCODING 'uhc')",
            b"14\t\xc7\xd1\x81\x41\n",
        ),
        ("COPY c6_m FROM STDIN (ENCODING 'johab')", b"15\t\xd0\x65\n"),
        (
            "COPY c6_m FROM STDIN (ENCODING 'gb18030')",
            b"16\t\x81\x30\x81\x30\x81\x30\xd3\x30\x90\x30\x81\x30\xa2\xe3\n",
        ),
        (
            "COPY c6_m FROM STDIN (ENCODING 'gb18030')",
            b"16\t\x81\x30\x81\x2fxxxxxxxxxxxxxxxx\n",
        ),
        (
            "COPY c6_m FROM STDIN (ENCODING 'gb18030')",
            b"16\t\x84\x31\xa5\x30\n",
        ),
        (
            "COPY c6_m FROM STDIN (ENCODING 'gb18030')",
            b"16\t\x81\x30\x81",
        ),
        ("COPY c6_m FROM STDIN (ENCODING 'gb18030')", b"16\t\x81"),
    ] {
        script.push(step(sql, data));
    }
    // Sequences each encoding's verifier refuses, which its map would not convert either: 22021,
    // not 22P05.
    for (encoding, bytes) in [
        ("euc_tw", &b"\x8f\xa1\xa1"[..]),
        ("euc_jp", b"\x8e\xe0"),
        ("euc_jp", b"\x80\xa1"),
        ("euc_kr", b"\xc7\x41"),
        ("sjis", b"\xa0\x40"),
        ("big5", b"\xa4\x00"),
        ("gb18030", b"\x81\x7f"),
        ("uhc", b"\x8d\x20"),
        ("gbk", b"\x81\x00"),
        ("sjis", b"\x00"),
    ] {
        script.push(step(
            &format!("COPY c6_m FROM STDIN (ENCODING '{encoding}')"),
            &[&b"17\t"[..], bytes, b"xxxxxxxxxxxxxxxx\n"].concat(),
        ));
    }
    for (sql, data) in [
        ("flush c6_m", &b""[..]),
        ("SELECT k, t, length(t) FROM c6_m ORDER BY k, t", b""),
        ("TRUNCATE c6_m", b""),
        (
            "INSERT INTO c6_m VALUES (1, '表\\'), (2, 'か゚か'), (3, '𐀀ђ€'), (4, NULL), \
             (5, '　表')",
            b"",
        ),
        ("flush c6_m", b""),
        (
            "COPY (SELECT * FROM c6_m WHERE k = 1) TO STDOUT (ENCODING 'sjis')",
            b"",
        ),
        (
            "COPY (SELECT * FROM c6_m WHERE k = 5) TO STDOUT (ENCODING 'sjis', FORMAT csv, \
             QUOTE '@')",
            b"",
        ),
        (
            "COPY (SELECT * FROM c6_m WHERE k = 5) TO STDOUT (ENCODING 'sjis', FORMAT csv, \
             DELIMITER '@')",
            b"",
        ),
        (
            "COPY (SELECT * FROM c6_m WHERE k = 2) TO STDOUT (ENCODING 'shift_jis_2004')",
            b"",
        ),
        (
            "COPY (SELECT * FROM c6_m WHERE k = 2) TO STDOUT (ENCODING 'euc_jis_2004', \
             FORMAT csv)",
            b"",
        ),
        (
            "COPY (SELECT * FROM c6_m WHERE k = 2) TO STDOUT (ENCODING 'sjis')",
            b"",
        ),
        (
            "COPY (SELECT * FROM c6_m WHERE k = 3) TO STDOUT (ENCODING 'gb18030')",
            b"",
        ),
        (
            "COPY (SELECT * FROM c6_m WHERE k = 3) TO STDOUT (ENCODING 'big5')",
            b"",
        ),
        (
            "COPY (SELECT * FROM c6_m WHERE k = 4) TO STDOUT (ENCODING 'euc_kr', NULL 'あ')",
            b"",
        ),
        (
            "COPY (SELECT * FROM c6_m WHERE k = 4) TO STDOUT (ENCODING 'euc_jp', NULL 'あ')",
            b"",
        ),
        (
            "COPY (SELECT k, t AS \"表\" FROM c6_m WHERE k = 1) TO STDOUT (ENCODING 'big5', \
             HEADER)",
            b"",
        ),
        (
            "COPY (SELECT k, t AS \"表\" FROM c6_m WHERE k = 1) TO STDOUT (ENCODING 'gbk', \
             HEADER, FORMAT csv, FORCE_QUOTE *)",
            b"",
        ),
        (
            "COPY (SELECT '한가' AS t) TO STDOUT (ENCODING 'johab')",
            b"",
        ),
        ("COPY (SELECT '한가' AS t) TO STDOUT (ENCODING 'uhc')", b""),
        (
            "COPY (SELECT '中' || chr(131074) AS t) TO STDOUT (ENCODING 'euc_tw')",
            b"",
        ),
        (
            "COPY (SELECT * FROM c6_m WHERE k = 1) TO STDOUT (ENCODING 'sjis', FORMAT binary)",
            b"",
        ),
    ] {
        script.push(step(sql, data));
    }
    script
}

/// NOT NULL and CHECK, which the leaves check, refusing a row of COPY FROM with Postgres's
/// CONTEXT of its line and text, in text, CSV and binary, rows skipped before it, rows past the
/// first batches.
fn constraint_script() -> Vec<Step> {
    let mut script = vec![
        step("DROP TABLE IF EXISTS c6_n", b""),
        step(
            "CREATE TABLE c6_n (a int NOT NULL, b text NOT NULL, c int CHECK (c > 0), \
             d int DEFAULT 5 NOT NULL, e int NOT NULL){with}",
            b"",
        ),
    ];
    for (sql, data) in [
        (
            "COPY c6_n FROM STDIN",
            &b"1\tx\t1\t1\t1\n2\t\\N\t1\t1\t1\n"[..],
        ),
        (
            "COPY c6_n FROM STDIN (FORMAT csv)",
            b"1,x,1,1,1\n2,,1,1,1\n",
        ),
        ("COPY c6_n FROM STDIN", b"1\tx\t1\t1\t1\n2\tx\t0\t1\t1\n"),
        (
            "COPY c6_n FROM STDIN",
            b"1\tx\t1\t1\t1\n2\tx\t1\tz\t1\n3\tx\t0\t1\t1\n",
        ),
        ("COPY c6_n (a, b, c) FROM STDIN", b"1\tx\t1\n"),
        (
            "COPY c6_n (a, b, c, e) FROM STDIN",
            b"1\tx\t1\t1\n2\tx\t1\t\\N\n",
        ),
        // ON_ERROR ignore skips what does not convert, not what violates a constraint.
        (
            "COPY c6_n FROM STDIN (ON_ERROR ignore)",
            b"1\tx\t1\t1\t1\n2\t\\N\t1\t1\t1\n",
        ),
        (
            "COPY c6_n FROM STDIN (ON_ERROR ignore, LOG_VERBOSITY verbose)",
            b"x\tx\t1\t1\t1\n2\tx\t1\t1\t1\n3\tx\ty\t1\t1\n4\tx\t0\t1\t1\n",
        ),
        // The line a quoted line break ends.
        (
            "COPY c6_n FROM STDIN (FORMAT csv)",
            b"1,x,1,1,1\n2,\"a\nb\",0,1,1\n",
        ),
        // A row the leaves refuse comes before a mistake in a later one: Postgres checks each
        // row as it reads it.
        (
            "COPY c6_n FROM STDIN",
            b"1\tx\t1\t1\t1\n2\tx\t0\t1\t1\n3\tx\t1\tz\t1\n",
        ),
        (
            "COPY c6_n FROM STDIN (FORMAT csv)",
            b"1,x,1,1,1\n2,,1,1,1\n3\n",
        ),
        (
            "COPY c6_n FROM STDIN (ON_ERROR ignore)",
            b"1\tx\t1\t1\t1\n2\tx\t0\t1\t1\n3\tx\t1\t1\t1\t1\n",
        ),
        (
            "COPY c6_n FROM STDIN (FORMAT csv, HEADER true)",
            b"a,b,c,d,e\n1,x,1,1,1\n2,\"\",-1,1,1\n",
        ),
    ] {
        script.push(step(sql, data));
    }
    let one: &[u8] = &1i32.to_be_bytes();
    let zero: &[u8] = &0i32.to_be_bytes();
    let good = tuple(&[Some(one), Some(b"x"), Some(one), Some(one), Some(one)]);
    for row in [
        tuple(&[Some(one), None, Some(one), Some(one), Some(one)]),
        tuple(&[Some(one), Some(b"x"), Some(zero), Some(one), Some(one)]),
    ] {
        script.push(step(
            "COPY c6_n FROM STDIN (FORMAT binary)",
            &[HEADER, &good, &row, TRAILER].concat(),
        ));
    }
    // Before a value that does not convert, and a field cut short.
    let bad = tuple(&[Some(b"\0\0"), Some(b"x"), Some(one), Some(one), Some(one)]);
    let checked = tuple(&[Some(one), Some(b"x"), Some(zero), Some(one), Some(one)]);
    script.push(step(
        "COPY c6_n FROM STDIN (FORMAT binary)",
        &[HEADER, &good, &checked, &bad, TRAILER].concat(),
    ));
    script.push(step(
        "COPY c6_n FROM STDIN (FORMAT binary)",
        &[HEADER, &checked, &good[..good.len() - 2]].concat(),
    ));
    // Past the first batches, after rows skipped.
    let mut many = String::new();
    for i in 1..=20000 {
        many.push_str(&match i {
            3 | 9000 => format!("{i}\tx\tbad\t1\t1\n"),
            17000 => format!("{i}\t\\N\t1\t1\t1\n"),
            _ => format!("{i}\tx\t1\t1\t1\n"),
        });
    }
    script.push(step(
        "COPY c6_n FROM STDIN (ON_ERROR ignore)",
        many.as_bytes(),
    ));
    script.push(step(
        "COPY c6_n FROM STDIN",
        many.replace("bad", "2").as_bytes(),
    ));
    // Past a chunk the INSERT has written (16 MiB): the line is counted from the rows handed
    // since.
    let wide: String = (1..=24000)
        .map(|i| match i {
            23000 => format!("{i}\t\\N\t1\t1\t1\n"),
            _ => format!("{i}\t{}\t1\t1\t1\n", "x".repeat(1000)),
        })
        .collect();
    script.push(step("COPY c6_n FROM STDIN", wide.as_bytes()));
    script.push(step("flush c6_n", b""));
    script.push(step("SELECT count(*) FROM c6_n", b""));
    script
}

/// Unique keys, which Postgres checks once a row is buffered: the CONTEXT has the line alone.
fn unique_script() -> Vec<Step> {
    let mut script = vec![
        step("DROP TABLE IF EXISTS c6_u", b""),
        step("CREATE TABLE c6_u (a int PRIMARY KEY, b text){with}", b""),
    ];
    let one: &[u8] = &1i32.to_be_bytes();
    for (sql, data) in [
        ("COPY c6_u FROM STDIN", b"1\tx\n2\ty\n1\tz\n".to_vec()),
        ("COPY c6_u FROM STDIN", b"1\tx\n2\ty\n".to_vec()),
        ("COPY c6_u FROM STDIN", b"3\tx\n2\ty\n".to_vec()),
        (
            "COPY c6_u FROM STDIN (FORMAT csv)",
            b"5,x\n6,\"a\nb\"\n5,z\n".to_vec(),
        ),
        (
            "COPY c6_u FROM STDIN (FORMAT binary)",
            [HEADER, &tuple(&[Some(one), Some(b"y")]), TRAILER].concat(),
        ),
        ("COPY c6_u FROM STDIN", b"\\N\tx\n".to_vec()),
        // Postgres checks a unique key once the row is buffered: a later mistake comes first.
        ("COPY c6_u FROM STDIN", b"7\tx\n7\ty\nz\tq\n".to_vec()),
        ("COPY c6_u FROM STDIN", b"8\tx\n\\N\ty\nz\tq\n".to_vec()),
    ] {
        script.push(step(sql, &data));
    }
    script.push(step("SELECT a, b FROM c6_u ORDER BY a", b""));
    script
}

/// varchar(n)[] and char(n)[] elements too long, refused as Postgres's array_in refuses them, with
/// the CONTEXT of the line, column and value, in text, CSV and binary, and skipped by ON_ERROR
/// ignore; jsonb's `\u0000`, in a jsonb[] too.
fn element_script() -> Vec<Step> {
    let mut script = vec![
        step("DROP TABLE IF EXISTS c6_a", b""),
        step(
            "CREATE TABLE c6_a (k int, v varchar(2)[], c char(2)[], j jsonb[], \
             w varchar(2)[][]){with}",
            b"",
        ),
    ];
    for (sql, data) in [
        (
            "COPY c6_a (k, v, c) FROM STDIN",
            &b"1\t{ab,cd}\t{ab}\n2\t{ab,cde}\t\\N\n"[..],
        ),
        (
            "COPY c6_a (k, v, c) FROM STDIN (FORMAT csv)",
            b"1,\"{ab,cd}\",\n2,\"{ab,cde}\",\n",
        ),
        (
            "COPY c6_a (k, v, c) FROM STDIN",
            b"1\t{ab,cd}\t{ab}\n2\t\\N\t{abc}\n",
        ),
        (
            "COPY c6_a (k, v, c) FROM STDIN",
            b"1\t{\"ab  \"}\t{\"ab  \"}\n",
        ),
        (
            "COPY c6_a (k, v, c) FROM STDIN (ON_ERROR ignore, LOG_VERBOSITY verbose)",
            b"3\t{ab,cde}\t\\N\n4\t{a}\t{abc}\n5\t{b}\t{x}\n6\t{NULL,\"\"}\t{NULL}\n",
        ),
        (
            "COPY c6_a (k, w) FROM STDIN",
            b"11\t{{a,b},{c,d}}\n12\t{{a,b},{c,ddd}}\n",
        ),
        (
            "COPY c6_a (k, w) FROM STDIN (ON_ERROR ignore, LOG_VERBOSITY verbose)",
            b"13\t{{a,b},{c,ddd}}\n14\t{{ab,NULL},{c,d}}\n15\t\\N\n16\t{}\n",
        ),
        (
            "COPY c6_a (k, j) FROM STDIN",
            b"8\t{\"\\\\\"\\\\\\\\u0000\\\\\"\"}\n",
        ),
        (
            "COPY c6_a (k, j) FROM STDIN (ON_ERROR ignore, LOG_VERBOSITY verbose)",
            b"9\t{\"\\\\\"\\\\\\\\u0000\\\\\"\"}\n10\t{\"\\\\\"\\\\\\\\\\\\\\\\u0000\\\\\"\"}\n",
        ),
    ] {
        script.push(step(sql, data));
    }
    // array_send's varchar[]: dimensions, no NULLs, element type, length and lower bound, each
    // element's length and bytes.
    let varchars = |items: &[&[u8]]| {
        let mut out = Vec::new();
        for n in [1, 0, 1043, items.len() as i32, 1] {
            out.extend(n.to_be_bytes());
        }
        for item in items {
            out.extend((item.len() as i32).to_be_bytes());
            out.extend(*item);
        }
        out
    };
    let one: &[u8] = &1i32.to_be_bytes();
    for items in [&[&b"ab"[..], b"c"][..], &[b"ab", b"cde"]] {
        let data = [
            HEADER,
            &tuple(&[Some(one), Some(&varchars(items))]),
            TRAILER,
        ]
        .concat();
        script.push(step("COPY c6_a (k, v) FROM STDIN (FORMAT binary)", &data));
    }
    script.push(step("flush c6_a", b""));
    script.push(step("SELECT k, v, c, j, w FROM c6_a ORDER BY k, v", b""));
    script
}

/// INSERT's and UPDATE's values past a numeric(p,s) column, refused in Postgres's words, as COPY's
/// are.
fn numeric_script() -> Vec<Step> {
    let mut script = vec![
        step("DROP TABLE IF EXISTS c6_num", b""),
        step(
            "CREATE TABLE c6_num (k int, n numeric(5,2), m numeric(3,0), z numeric(2,2), \
             big numeric(30,4)){with}",
            b"",
        ),
    ];
    for sql in [
        "INSERT INTO c6_num (k, n) VALUES (1, 1234.5)",
        "INSERT INTO c6_num (k, n) VALUES (1, '1234.5')",
        "INSERT INTO c6_num (k, m) VALUES (1, 999.5)",
        "INSERT INTO c6_num (k, n) VALUES (1, 999.994), (2, 999.995)",
        "INSERT INTO c6_num (k, n) SELECT 1, 1e10",
        "INSERT INTO c6_num (k, n) VALUES (1, 1.5::numeric(10,2) * 100000)",
        "INSERT INTO c6_num (k, n) VALUES (1, -1234.5)",
        "INSERT INTO c6_num (k, n) VALUES (1, 100000)",
        "INSERT INTO c6_num (k, n) VALUES (1, 100000::bigint)",
        "INSERT INTO c6_num (k, n) VALUES (1, 1e3::float8)",
        "INSERT INTO c6_num (k, z) VALUES (1, 1)",
        "INSERT INTO c6_num (k, z) VALUES (1, 0.995)",
        "INSERT INTO c6_num (k, big) VALUES (1, 1e30)",
        "INSERT INTO c6_num (k, n) SELECT 2, n * 10 FROM (VALUES (500.0)) v(n)",
        "INSERT INTO c6_num (k, n) VALUES (3, 1.5)",
        "UPDATE c6_num SET n = n * 1000",
        "flush c6_num",
        "SELECT k, n FROM c6_num ORDER BY k",
    ] {
        script.push(step(sql, b""));
    }
    script.push(step("COPY c6_num (k, z) FROM STDIN", b"1\t1\n"));
    script.push(step(
        "COPY c6_num (k, n, m) FROM STDIN",
        b"4\t1_0.5\t0x1F\n5\t-0o17\t0b1_1\n",
    ));
    script.push(step("flush c6_num", b""));
    script.push(step(
        "SELECT k, n, m FROM c6_num WHERE k >= 4 ORDER BY k",
        b"",
    ));
    script
}

async fn oracle_schema() -> Result<()> {
    let oracle = connect(&meta()?).await?;
    exec(
        &oracle,
        &format!("DROP SCHEMA IF EXISTS {SCHEMA} CASCADE; CREATE SCHEMA {SCHEMA}"),
    )
    .await
}

pub async fn checks(report: &mut Report) {
    if let Err(e) = oracle_schema().await {
        report.check("COPY's checks have their schema on Postgres", Err(e));
        return;
    }
    report.check(
        "COPY FROM fails on a value its type's input refuses, in text and CSV, with Postgres's \
         CONTEXT of the line, column and value; ON_ERROR ignore skips the same rows, varchar, \
         char, bit and varbit lengths and jsonb included",
        alike(&refused_script()).await,
    );
    report.check(
        "COPY FROM's mistakes in the data's form carry Postgres's CONTEXT of the line and its text; \
         invalid UTF-8 its bytes; the first mistake in the rows' order is the one reported",
        alike(&table_script(FORMAT_ERRORS)).await,
    );
    report.check(
        "COPY FROM reads line ends and `\\.` as Postgres 17 does: each line ends as the first, \
         its refusals and their HINTs, the end-of-copy marker's",
        alike(&table_script(LINE_ENDS)).await,
    );
    report.check(
        "binary COPY FROM's errors carry Postgres's CONTEXT of the line and column, its file \
         header's none; its checks of lengths, UTF-8 and data after the trailer",
        alike(&binary_script()).await,
    );
    report.check(
        "COPY FROM cuts and refuses what Postgres's input functions cut and refuse, and reads \
         dates and times in the session's DateStyle and zone",
        alike(&stored_script()).await,
    );
    report.check(
        "COPY's options are read as Postgres 17's grammar and ProcessCopyOptions read them, in \
         the parenthesized and the older syntax: each error in Postgres's order, words, SQLSTATE \
         and place; FORCE_QUOTE's, FORCE_NOT_NULL's and FORCE_NULL's columns checked against \
         the table's, the query's and the COPY's",
        alike(&options_script()).await,
    );
    report.check(
        "COPY FROM's HEADER MATCH checks the header line's fields against the COPY's column names \
         as Postgres does, an empty input's too, with its CONTEXT",
        alike(&header_script()).await,
    );
    report.check(
        "COPY FROM's FORCE_NOT_NULL and FORCE_NULL, and COPY TO's FORCE_QUOTE, read and write CSV \
         as Postgres does",
        alike(&forced_script()).await,
    );
    report.check(
        "COPY FROM's DEFAULT marker gives the column's default, a serial's next id, where its raw \
         text is the marker, and is refused for a column without one, as Postgres does",
        alike(&default_script()).await,
    );
    report.check(
        "COPY FREEZE is allowed into a table created or truncated in the current subtransaction \
         with no cursor open, as in Postgres, and refused otherwise in its words",
        alike(&freeze_script()).await,
    );
    report.check(
        "COPY's ENCODING converts the data from and to Postgres's single-byte encodings as \
         Postgres does, refusing bytes and characters without an equivalent in its words, at \
         the line it reads",
        alike(&encoding_script()).await,
    );
    report.check(
        "COPY's ENCODING converts the data from and to Postgres's multibyte encodings through \
         its conversion maps, refusing incomplete, invalid and unmapped sequences in its words, \
         at the line it reads",
        alike(&multibyte_script()).await,
    );
    report.check(
        "COPY FROM's row a leaf refuses for NOT NULL or CHECK carries Postgres's CONTEXT of its \
         line and text, in text, CSV and binary, past skipped rows and the first batches",
        alike(&constraint_script()).await,
    );
    report.check(
        "COPY FROM's row a rowstore's unique key refuses carries Postgres's CONTEXT of its line",
        alike_in(&unique_script(), &[""]).await,
    );
    report.check(
        "COPY FROM refuses a varchar(n)[] or char(n)[] element too long as Postgres's array_in \
         does, with the CONTEXT of its line, column and value, and ON_ERROR ignore skips its row; \
         jsonb's \\u0000 is refused, in a jsonb[] too",
        alike(&element_script()).await,
    );
    report.check(
        "INSERT and UPDATE refuse a value past a numeric(p,s) column as Postgres does, 22003 \
         numeric field overflow with apply_typmod's DETAIL, as COPY does; COPY reads a \
         numeric(p,s) field with numeric_in's _ separators and 0x/0o/0b integers",
        alike(&numeric_script()).await,
    );
}
