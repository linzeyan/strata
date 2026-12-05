//! sqllogictest: SQLite's format (https://sqlite.org/sqllogictest), whose corpus was checked
//! against Postgres and MySQL among others and marks with `skipif`/`onlyif` where they differ from
//! its answers. Every record runs on one engine and goes into a JSON line with the result
//! normalized as sqllogictest does, so `report` compares engines with each other as well as with
//! the corpus' answers.

use std::collections::BTreeSet;
use std::fs;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use md5::{Digest, Md5};
use serde::{Deserialize, Serialize};

use crate::engine::{self, Engine, Kind, Outcome, Ran};

#[derive(Debug)]
enum Expect {
    Ok,
    Error,
    Query {
        types: String,
        sort: Sort,
        label: Option<String>,
        /// None in the corpora written for this comparison: their answer is Postgres'.
        values: Option<Vec<String>>,
    },
}

#[derive(Debug, Clone, Copy)]
pub enum Sort {
    No,
    Row,
    Value,
}

#[derive(Debug)]
struct Record {
    line: usize,
    conditions: Vec<(bool, String)>,
    sql: String,
    expect: Expect,
}

enum Item {
    Record(Record),
    HashThreshold(usize),
    Halt(Vec<(bool, String)>),
}

/// One record's run on one engine: a line of the results file.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Line {
    /// file:line, or file:label for labels starting `cmp-`, which the corpora written for this
    /// comparison give the variants of one check for different dialects.
    pub key: String,
    pub file: String,
    pub line: usize,
    pub query: bool,
    pub sql: String,
    /// The SQL sent, when the engine needed it rewritten (strata's shard key).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub sent: Option<String>,
    /// ok, error or timeout.
    pub outcome: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub message: Option<String>,
    /// Normalized values, or "N values hashing to H" past the file's hash threshold.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub result: Option<String>,
    /// Whether it matched the corpus' expectation; None when the corpus gives no answer.
    pub pass: Option<bool>,
    pub ms: f64,
}

pub struct Options {
    pub timeout: Duration,
    pub root: PathBuf,
}

/// Runs every .test file under `paths` (sorted) on `engine`, appending results to `out`.
pub async fn run(engine: &mut Engine, paths: &[PathBuf], opts: &Options, out: &Path) -> Result<()> {
    let mut files = Vec::new();
    for path in paths {
        collect(path, &mut files)?;
    }
    files.sort();
    let mut writer = BufWriter::new(fs::File::create(out)?);
    let started = Instant::now();
    let mut totals = (0usize, 0usize, 0usize);
    for file in &files {
        let name = file
            .strip_prefix(&opts.root)
            .unwrap_or(file)
            .to_string_lossy()
            .into_owned();
        let t = Instant::now();
        let (ran, failed, timeouts) = run_file(engine, file, &name, opts, &mut writer).await?;
        writer.flush()?;
        totals = (totals.0 + ran, totals.1 + failed, totals.2 + timeouts);
        eprintln!(
            "{} {name}: {ran} records, {failed} not as expected, {timeouts} timeouts, {:.1}s",
            engine.kind.name(),
            t.elapsed().as_secs_f64()
        );
    }
    eprintln!(
        "{} total: {} records, {} not as expected, {} timeouts, {:.0}s",
        engine.kind.name(),
        totals.0,
        totals.1,
        totals.2,
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

fn collect(path: &Path, files: &mut Vec<PathBuf>) -> Result<()> {
    if path.is_dir() {
        for entry in fs::read_dir(path)? {
            collect(&entry?.path(), files)?;
        }
    } else if path.extension().is_some_and(|e| e == "test") {
        files.push(path.to_owned());
    } else if !path.exists() {
        bail!("{} does not exist", path.display());
    }
    Ok(())
}

async fn run_file(
    engine: &mut Engine,
    file: &Path,
    name: &str,
    opts: &Options,
    out: &mut impl Write,
) -> Result<(usize, usize, usize)> {
    let text = fs::read_to_string(file).with_context(|| format!("reading {}", file.display()))?;
    let items = parse(&text).with_context(|| format!("parsing {name}"))?;
    // Every file starts from no tables: the corpus reuses the names t1, tab0... in each file.
    let created = created_names(&items);
    engine.fresh().await?;
    drop_all(engine, &created).await?;

    let labels = engine.kind.labels();
    let applies = |conditions: &[(bool, String)]| {
        conditions.iter().all(|(only, db)| labels.contains(&db.as_str()) == *only)
    };
    // sqllogictest.c's DEFAULT_HASH_THRESHOLD, for files that do not set one.
    let mut threshold = 8;
    let (mut ran, mut failed, mut timeouts) = (0, 0, 0);
    for item in &items {
        let record = match item {
            Item::HashThreshold(n) => {
                threshold = *n;
                continue;
            }
            Item::Halt(conditions) if applies(conditions) => break,
            Item::Halt(_) => continue,
            Item::Record(r) => r,
        };
        if !applies(&record.conditions) {
            continue;
        }
        let sent = rewrite(engine.kind, &record.sql);
        let start = Instant::now();
        let ran_ = engine.run(sent.as_deref().unwrap_or(&record.sql), opts.timeout).await?;
        let ms = engine::ms(start);
        let mut result = Line {
            key: match &record.expect {
                Expect::Query { label: Some(l), .. } if l.starts_with("cmp-") => {
                    format!("{name}:{l}")
                }
                _ => format!("{name}:{}", record.line),
            },
            file: name.to_owned(),
            line: record.line,
            query: matches!(record.expect, Expect::Query { .. }),
            sql: record.sql.clone(),
            sent,
            outcome: String::new(),
            code: None,
            message: None,
            result: None,
            pass: None,
            ms,
        };
        match ran_ {
            Ran::Timeout => {
                result.outcome = "timeout".into();
                timeouts += 1;
            }
            Ran::Failed(f) => {
                result.outcome = "error".into();
                result.code = Some(f.code);
                result.message = Some(truncate(&f.message, 300));
            }
            Ran::Ok(outcome) => {
                result.outcome = "ok".into();
                if let Expect::Query { types, sort, .. } = &record.expect {
                    result.result = Some(match outcome {
                        Outcome::Rows(rows) => normalize(rows, types, *sort, threshold),
                        Outcome::Done => "(no rows returned: not a query)".into(),
                    });
                }
            }
        }
        result.pass = judge(&record.expect, &result, threshold);
        if result.pass == Some(false) {
            failed += 1;
        }
        ran += 1;
        serde_json::to_writer(&mut *out, &result)?;
        out.write_all(b"\n")?;
    }
    drop_all(engine, &created).await?;
    Ok((ran, failed, timeouts))
}

fn judge(expect: &Expect, result: &Line, threshold: usize) -> Option<bool> {
    let ok = result.outcome == "ok";
    match expect {
        Expect::Ok => Some(ok),
        Expect::Error => Some(result.outcome == "error"),
        Expect::Query { values: None, .. } => None,
        Expect::Query {
            values: Some(values),
            ..
        } => Some(ok && result.result.as_deref() == Some(&expected_text(values, threshold))),
    }
}

/// The corpus' answer in the form `normalize` produces: a hash line stays as it is.
fn expected_text(values: &[String], threshold: usize) -> String {
    if values.len() == 1 && values[0].contains(" values hashing to ") {
        return values[0].clone();
    }
    hashed(values, threshold)
}

/// sqllogictest's rendering: each value by its column's type letter (I integer, R real with three
/// decimals, T text), NULL as "NULL", the empty string as "(empty)", control and non-ASCII
/// characters as '@'; sorted by rows or by values; hashed past the threshold.
pub fn normalize(rows: Vec<Vec<Option<String>>>, types: &str, sort: Sort, threshold: usize) -> String {
    let types: Vec<char> = types.chars().collect();
    if rows.first().is_some_and(|r| r.len() != types.len()) {
        return format!(
            "(wrong column count: {} for types {})",
            rows[0].len(),
            types.iter().collect::<String>()
        );
    }
    let mut rows: Vec<Vec<String>> = rows
        .into_iter()
        .map(|row| {
            row.into_iter()
                .zip(&types)
                .map(|(v, t)| render(v.as_deref(), *t))
                .collect()
        })
        .collect();
    let values: Vec<String> = match sort {
        Sort::No => rows.into_iter().flatten().collect(),
        Sort::Row => {
            rows.sort();
            rows.into_iter().flatten().collect()
        }
        Sort::Value => {
            let mut v: Vec<String> = rows.into_iter().flatten().collect();
            v.sort();
            v
        }
    };
    hashed(&values, threshold)
}

fn hashed(values: &[String], threshold: usize) -> String {
    if threshold > 0 && values.len() > threshold {
        let mut md5 = Md5::new();
        for v in values {
            md5.update(v.as_bytes());
            md5.update(b"\n");
        }
        let digest: String = md5.finalize().iter().map(|b| format!("{b:02x}")).collect();
        format!("{} values hashing to {digest}", values.len())
    } else {
        values.join("\n")
    }
}

fn render(value: Option<&str>, ty: char) -> String {
    let Some(v) = value else {
        return "NULL".into();
    };
    match ty {
        // As SQLite's own driver reads an I column: sqlite3_column_int64 truncates a real.
        'I' => match v.trim().parse::<i64>() {
            Ok(i) => i.to_string(),
            Err(_) => format!("{}", number(v).unwrap_or(0.0).trunc() as i64),
        },
        'R' => fixed3(number(v).unwrap_or(0.0)),
        _ if v.is_empty() => "(empty)".into(),
        _ => v
            .chars()
            .map(|c| if (' '..='~').contains(&c) { c } else { '@' })
            .collect(),
    }
}

/// A value as a number the way SQLite converts text: exact integers first (so 2^53 + 1 is not
/// rounded), then reals, then the longest numeric prefix; Postgres' booleans (t, f in text) as 1 and 0.
fn number(v: &str) -> Option<f64> {
    let t = v.trim();
    match t {
        "t" => return Some(1.0),
        "f" => return Some(0.0),
        _ => {}
    }
    if let Ok(i) = t.parse::<i64>() {
        return Some(i as f64);
    }
    if let Ok(f) = t.parse::<f64>() {
        return Some(f);
    }
    let end = t
        .char_indices()
        .take_while(|(i, c)| c.is_ascii_digit() || *c == '.' || (*i == 0 && (*c == '-' || *c == '+')))
        .count();
    t[..end].parse::<f64>().ok().or(Some(0.0))
}

/// `%.3f` as sqllogictest prints an R value, through sqlite3_snprintf, which keeps 16 significant
/// digits: -2^63 is -9223372036854776000.000 in the corpus' answers.
fn fixed3(f: f64) -> String {
    let exact = format!("{f:.3}");
    let digits: String = exact.chars().filter(char::is_ascii_digit).collect();
    let significant = digits.trim_start_matches('0').len();
    if !f.is_finite() || significant <= 16 {
        return exact;
    }
    let sci = format!("{:.15e}", f.abs());
    let (mantissa, exp) = sci.split_once('e').unwrap();
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    let point = exp.parse::<i32>().unwrap() + 1;
    let (int, frac) = if point >= 16 {
        (format!("{digits}{}", "0".repeat(point as usize - 16)), String::new())
    } else {
        (digits[..point as usize].to_owned(), digits[point as usize..].to_owned())
    };
    let sign = if f < 0.0 { "-" } else { "" };
    format!("{sign}{int}.{:0<3}", &frac[..frac.len().min(3)])
}

fn truncate(s: &str, n: usize) -> String {
    match s.char_indices().nth(n) {
        Some((i, _)) => format!("{}…", &s[..i]),
        None => s.to_owned(),
    }
}

/// strata shards a table on its primary key or a NOT NULL shard key (design.md D3) and has no
/// keyless sharding, SingleStore's default for a table with neither; the corpus' tables without a
/// primary key, whose columns all take NULL, become reference tables. The ones with a primary key
/// (index/*) stay sharded tables. The others run the SQL as written.
fn rewrite(kind: Kind, sql: &str) -> Option<String> {
    if kind != Kind::Strata {
        return None;
    }
    let upper = sql.to_ascii_uppercase();
    let rest = upper.trim_start().strip_prefix("CREATE TABLE")?;
    if upper.contains("PRIMARY KEY") || upper.contains(" AS ") || !rest.starts_with([' ', '\t']) {
        return None;
    }
    let at = sql.len() - sql.trim_start().len() + "CREATE TABLE".len();
    Some(format!("CREATE REFERENCE TABLE{}", &sql[at..]))
}

/// Tables and views a file creates, dropped before and after it.
fn created_names(items: &[Item]) -> (BTreeSet<String>, BTreeSet<String>) {
    let (mut tables, mut views) = (BTreeSet::new(), BTreeSet::new());
    for item in items {
        let Item::Record(r) = item else { continue };
        let words: Vec<String> = r
            .sql
            .split(|c: char| c.is_whitespace() || c == '(')
            .filter(|w| !w.is_empty())
            .take(6)
            .map(|w| w.to_ascii_lowercase())
            .collect();
        let w: Vec<&str> = words.iter().map(String::as_str).collect();
        let name = |i: usize| w.get(i).map(|s| s.to_string());
        match w.as_slice() {
            ["create", "table", "if", "not", "exists", ..] => tables.extend(name(5)),
            ["create", "table", ..] => tables.extend(name(2)),
            ["create", "temp" | "temporary", "table", ..] => tables.extend(name(3)),
            ["create", "view", "if", "not", "exists", ..] => views.extend(name(5)),
            ["create", "view", ..] => views.extend(name(2)),
            ["create", "temp" | "temporary", "view", ..] => views.extend(name(3)),
            _ => {}
        }
    }
    (tables, views)
}

async fn drop_all(engine: &mut Engine, (tables, views): &(BTreeSet<String>, BTreeSet<String>)) -> Result<()> {
    if engine.kind == Kind::Sqlite {
        return Ok(());
    }
    // Errors are fine: strata has no views, and DROP VIEW of a name that is a table fails.
    for v in views {
        engine.run(&format!("DROP VIEW IF EXISTS {v}"), Duration::from_secs(60)).await?;
    }
    for t in tables {
        engine.run(&format!("DROP TABLE IF EXISTS {t}"), Duration::from_secs(60)).await?;
    }
    Ok(())
}

fn parse(text: &str) -> Result<Vec<Item>> {
    let lines: Vec<&str> = text.lines().collect();
    let mut items = Vec::new();
    let mut i = 0;
    let mut conditions = Vec::new();
    while i < lines.len() {
        let line = lines[i].trim_end();
        let words: Vec<&str> = line.split_whitespace().collect();
        i += 1;
        match words.as_slice() {
            [] => {
                conditions.clear();
                continue;
            }
            [w, ..] if w.starts_with('#') => continue,
            ["skipif", db, ..] => conditions.push((false, db.to_string())),
            ["onlyif", db, ..] => conditions.push((true, db.to_string())),
            ["hash-threshold", n] => items.push(Item::HashThreshold(n.parse()?)),
            ["halt"] => items.push(Item::Halt(std::mem::take(&mut conditions))),
            ["statement", kind, ..] => {
                let expect = match *kind {
                    "ok" => Expect::Ok,
                    "error" => Expect::Error,
                    other => bail!("line {i}: statement {other}"),
                };
                let start = i;
                let (sql, next) = sql_lines(&lines, i);
                i = next;
                items.push(Item::Record(Record {
                    line: start,
                    conditions: std::mem::take(&mut conditions),
                    sql,
                    expect,
                }));
            }
            ["query", types, rest @ ..] => {
                let sort = match rest.first().copied() {
                    None | Some("nosort") => Sort::No,
                    Some("rowsort") => Sort::Row,
                    Some("valuesort") => Sort::Value,
                    Some(other) => bail!("line {i}: sort mode {other}"),
                };
                let label = rest.get(1).map(|s| s.to_string());
                let start = i;
                let (sql, next) = sql_lines(&lines, i);
                i = next;
                let mut values = None;
                if lines.get(i).is_some_and(|l| l.trim_end() == "----") {
                    i += 1;
                    let mut v = Vec::new();
                    while i < lines.len() && !lines[i].trim().is_empty() {
                        v.push(lines[i].trim_end().to_owned());
                        i += 1;
                    }
                    values = Some(v);
                }
                items.push(Item::Record(Record {
                    line: start,
                    conditions: std::mem::take(&mut conditions),
                    sql,
                    expect: Expect::Query {
                        types: types.to_string(),
                        sort,
                        label,
                        values,
                    },
                }));
            }
            _ => bail!("line {i}: unexpected {line:?}"),
        }
    }
    Ok(items)
}

/// The SQL of a record: its lines up to a blank line or the `----` before the answer.
fn sql_lines(lines: &[&str], mut i: usize) -> (String, usize) {
    let mut sql = Vec::new();
    while i < lines.len() {
        let l = lines[i].trim_end();
        if l.is_empty() || l == "----" {
            break;
        }
        sql.push(l);
        i += 1;
    }
    (sql.join("\n"), i)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_as_sqllogictest() {
        assert_eq!(render(None, 'I'), "NULL");
        assert_eq!(render(Some("1.9"), 'I'), "1");
        assert_eq!(render(Some("-1.9"), 'I'), "-1");
        assert_eq!(render(Some("t"), 'I'), "1");
        assert_eq!(render(Some("2.5"), 'R'), "2.500");
        assert_eq!(render(Some(""), 'T'), "(empty)");
        assert_eq!(render(Some("a\tb"), 'T'), "a@b");
        assert_eq!(render(Some("9007199254740993"), 'I'), "9007199254740993");
        // evidence/slt_lang_aggfunc.test's answers for sum(DISTINCT x) and total(x).
        assert_eq!(render(Some("-9223372036854775808"), 'R'), "-9223372036854776000.000");
        assert_eq!(render(Some("-1.8446744073709552e19"), 'R'), "-18446744073709550000.000");
        assert_eq!(render(Some("12345678901234.5678"), 'R'), "12345678901234.570");
        assert_eq!(render(Some("-0.5"), 'R'), "-0.500");
        assert_eq!(render(Some("1234567890123.4567"), 'R'), "1234567890123.457");
    }

    #[test]
    fn hashes_past_the_threshold() {
        // From select1.test: `SELECT 1, 2, ...` style answers are hashed with a newline after
        // each value.
        let v: Vec<String> = ["a", "b", "c"].iter().map(|s| s.to_string()).collect();
        assert_eq!(hashed(&v, 0), "a\nb\nc");
        let mut md5 = Md5::new();
        md5.update(b"a\nb\nc\n");
        let digest: String = md5.finalize().iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hashed(&v, 2), format!("3 values hashing to {digest}"));
    }

    #[test]
    fn tables_without_a_primary_key_are_reference_tables_on_strata() {
        assert_eq!(
            rewrite(Kind::Strata, "CREATE TABLE t1(a INTEGER, b INTEGER)").as_deref(),
            Some("CREATE REFERENCE TABLE t1(a INTEGER, b INTEGER)")
        );
        assert_eq!(
            rewrite(Kind::Strata, "CREATE TABLE t4(a INTEGER UNIQUE)").as_deref(),
            Some("CREATE REFERENCE TABLE t4(a INTEGER UNIQUE)")
        );
        assert_eq!(rewrite(Kind::Strata, "CREATE TABLE t(pk INTEGER PRIMARY KEY, a TEXT)"), None);
        assert_eq!(rewrite(Kind::Postgres, "CREATE TABLE t1(a INTEGER)"), None);
    }

    #[test]
    fn parses_records_conditions_and_answers() {
        let items = parse(
            "hash-threshold 8\n\nstatement ok\nCREATE TABLE t1(a INTEGER)\n\nskipif mysql\n\
             query I rowsort label-1\nSELECT a\nFROM t1\n----\n1\n2\n\nonlyif mssql\nhalt\n",
        )
        .unwrap();
        assert!(matches!(items[0], Item::HashThreshold(8)));
        let Item::Record(q) = &items[2] else { panic!() };
        assert_eq!(q.sql, "SELECT a\nFROM t1");
        assert_eq!(q.conditions, vec![(false, "mysql".to_string())]);
        assert!(matches!(&q.expect, Expect::Query { values: Some(v), .. } if v == &["1", "2"]));
        assert!(matches!(&items[3], Item::Halt(c) if c == &vec![(true, "mssql".to_string())]));
    }
}
