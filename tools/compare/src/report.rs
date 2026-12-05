//! Compares the results files of `slt` runs: each engine against the corpus' answers, and each
//! against Postgres record by record, which is strata's reference semantics. Writes a Markdown
//! summary and, per engine, every disagreement with Postgres as JSON lines for triage.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;

use anyhow::{Context, Result, bail};

use crate::slt::Line;

const BASELINE: &str = "postgres";

pub fn report(inputs: &[(String, String)], out_dir: &Path) -> Result<()> {
    let mut runs: Vec<(String, Vec<Line>)> = Vec::new();
    for (engine, path) in inputs {
        let file = fs::File::open(path).with_context(|| format!("opening {path}"))?;
        let mut lines = Vec::new();
        for line in BufReader::new(file).lines() {
            lines.push(serde_json::from_str(&line?)?);
        }
        runs.push((engine.clone(), lines));
    }
    let Some(base) = runs.iter().position(|(e, _)| e == BASELINE) else {
        bail!("no {BASELINE} results to compare with");
    };
    fs::create_dir_all(out_dir)?;
    let mut md = String::new();

    writeln!(md, "## Against the corpus' answers\n")?;
    writeln!(
        md,
        "Records each engine ran (after skipif/onlyif), and how many gave the corpus' answer. \
         `no answer` counts records of corpora that give none (judged against Postgres below).\n"
    )?;
    writeln!(md, "| group | engine | ran | as expected | not | of which errors | timeouts | no answer |")?;
    writeln!(md, "|---|---|---:|---:|---:|---:|---:|---:|")?;
    let mut groups: BTreeMap<(String, String), [usize; 6]> = BTreeMap::new();
    for (engine, lines) in &runs {
        for l in lines {
            let g = groups.entry((group(&l.file), engine.clone())).or_default();
            g[0] += 1;
            match l.pass {
                Some(true) => g[1] += 1,
                Some(false) => {
                    g[2] += 1;
                    if l.outcome == "error" {
                        g[3] += 1;
                    }
                }
                None => g[5] += 1,
            }
            if l.outcome == "timeout" {
                g[4] += 1;
            }
        }
    }
    let mut totals: BTreeMap<String, [usize; 6]> = BTreeMap::new();
    for ((group, engine), c) in &groups {
        writeln!(
            md,
            "| {group} | {engine} | {} | {} | {} | {} | {} | {} |",
            c[0], c[1], c[2], c[3], c[4], c[5]
        )?;
        let t = totals.entry(engine.clone()).or_default();
        for i in 0..6 {
            t[i] += c[i];
        }
    }
    for (engine, c) in &totals {
        writeln!(
            md,
            "| **all** | **{engine}** | {} | {} ({:.2}%) | {} | {} | {} | {} |",
            c[0],
            c[1],
            pct(c[1], c[0] - c[5]),
            c[2],
            c[3],
            c[4],
            c[5]
        )?;
    }

    let baseline: HashMap<&str, &Line> = runs[base].1.iter().map(|l| (l.key.as_str(), l)).collect();
    writeln!(md, "\n## Against Postgres, record by record\n")?;
    writeln!(
        md,
        "Over the records both ran: the same outcome (both ok, both an error, both timed out) and, \
         for queries, the same normalized result.\n"
    )?;
    writeln!(md, "| engine | both ran | agree | errors where Postgres succeeds | succeeds where Postgres errors | different results | timeouts |")?;
    writeln!(md, "|---|---:|---:|---:|---:|---:|---:|")?;
    let mut details = String::new();
    for (engine, lines) in &runs {
        if engine == BASELINE {
            continue;
        }
        let mut c = [0usize; 6];
        let mut by_error: BTreeMap<String, (usize, &Line, &Line)> = BTreeMap::new();
        let mut by_result: BTreeMap<String, (usize, &Line, &Line)> = BTreeMap::new();
        let mut disagreements = fs::File::create(out_dir.join(format!("disagree-{engine}.jsonl")))?;
        for l in lines {
            let Some(p) = baseline.get(l.key.as_str()) else { continue };
            c[0] += 1;
            let agree = l.outcome == p.outcome && l.result == p.result;
            if agree {
                c[1] += 1;
                continue;
            }
            serde_json::to_writer(&mut disagreements, &(l, p))?;
            disagreements.write_all(b"\n")?;
            match (l.outcome.as_str(), p.outcome.as_str()) {
                ("error", "ok") => {
                    c[2] += 1;
                    let e = by_error
                        .entry(format!("{} {}", l.code.as_deref().unwrap_or(""), shape(l.message.as_deref().unwrap_or(""))))
                        .or_insert((0, l, p));
                    e.0 += 1;
                }
                ("ok", "error") => {
                    c[3] += 1;
                    let e = by_error
                        .entry(format!("(postgres) {} {}", p.code.as_deref().unwrap_or(""), shape(p.message.as_deref().unwrap_or(""))))
                        .or_insert((0, l, p));
                    e.0 += 1;
                }
                ("ok", "ok") => {
                    c[4] += 1;
                    let e = by_result.entry(group(&l.file)).or_insert((0, l, p));
                    e.0 += 1;
                }
                _ => c[5] += 1,
            }
        }
        writeln!(
            md,
            "| {engine} | {} | {} ({:.2}%) | {} | {} | {} | {} |",
            c[0],
            c[1],
            pct(c[1], c[0]),
            c[2],
            c[3],
            c[4],
            c[5]
        )?;
        writeln!(details, "\n### {engine}: errors, grouped by code and message shape\n")?;
        writeln!(details, "| count | error | example |")?;
        writeln!(details, "|---:|---|---|")?;
        let mut errors: Vec<_> = by_error.into_iter().collect();
        errors.sort_by(|a, b| b.1.0.cmp(&a.1.0));
        for (shape, (n, l, _)) in errors {
            writeln!(details, "| {n} | {} | `{}` ({}) |", cell(&shape), cell(&first_line(&l.sql)), l.key)?;
        }
        writeln!(details, "\n### {engine}: different results, by group\n")?;
        writeln!(details, "| count | group | example | {engine} | postgres |")?;
        writeln!(details, "|---:|---|---|---|---|")?;
        for (g, (n, l, p)) in by_result {
            writeln!(
                details,
                "| {n} | {g} | `{}` ({}) | {} | {} |",
                cell(&first_line(&l.sql)),
                l.key,
                cell(l.result.as_deref().unwrap_or("")),
                cell(p.result.as_deref().unwrap_or(""))
            )?;
        }
    }
    md.push_str(&details);
    fs::write(out_dir.join("slt.md"), md)?;
    Ok(())
}

const ENGINES: [&str; 4] = ["strata", "postgres", "sqlite", "singlestore"];

fn read_json(path: &Path) -> Option<serde_json::Value> {
    let text = fs::read_to_string(path).ok()?;
    // tpch-load prints its report as the last line of its output.
    serde_json::from_str(text.lines().last()?).ok().or_else(|| serde_json::from_str(&text).ok())
}

/// TPC-H and OLTP tables from `<res>/{tpch,oltp}/<engine>/` into `<out>/bench.md`.
pub fn bench(res: &Path, out_dir: &Path) -> Result<()> {
    let mut md = String::new();
    let engines: Vec<&str> = ENGINES
        .into_iter()
        .filter(|e| res.join("tpch").join(e).join(format!("tpch-{e}.json")).exists())
        .collect();
    let tpch: Vec<(&str, serde_json::Value)> = engines
        .iter()
        .filter_map(|e| Some((*e, read_json(&res.join(format!("tpch/{e}/tpch-{e}.json")))?)))
        .collect();
    if !tpch.is_empty() {
        writeln!(md, "## TPC-H\n")?;
        writeln!(md, "Median of three runs after a first run that checked the answer, in ms. ✗: \
                      not SF1's answer, or an error or timeout (the first run's time, if any).\n")?;
        writeln!(md, "| query | {} |", tpch.iter().map(|(e, _)| *e).collect::<Vec<_>>().join(" | "))?;
        writeln!(md, "|---|{}", "---:|".repeat(tpch.len()))?;
        let mut logs = vec![(0.0f64, 0usize); tpch.len()];
        let mut all_pass = vec![true; 23];
        for q in 1..=22 {
            for (_, v) in &tpch {
                let pass = v["queries"].as_array().into_iter().flatten().any(|r| {
                    r["query"].as_u64() == Some(q) && r["status"] == "pass"
                });
                all_pass[q as usize] &= pass;
            }
        }
        for q in 1..=22u64 {
            let mut cells = Vec::new();
            for (i, (_, v)) in tpch.iter().enumerate() {
                let r = v["queries"].as_array().into_iter().flatten().find(|r| r["query"].as_u64() == Some(q));
                cells.push(match r {
                    None => "–".to_owned(),
                    Some(r) => {
                        let status = r["status"].as_str().unwrap_or("");
                        let median = r["median_ms"].as_f64();
                        if let (true, Some(m)) = (all_pass[q as usize], median) {
                            logs[i].0 += m.ln();
                            logs[i].1 += 1;
                        }
                        match (status, median) {
                            ("pass", Some(m)) => format!("{m:.0}"),
                            (s, Some(m)) => format!("✗ {s} {m:.0}"),
                            (s, None) => format!("✗ {s}"),
                        }
                    }
                });
            }
            writeln!(md, "| Q{q} | {} |", cells.join(" | "))?;
        }
        let geo: Vec<String> = logs
            .iter()
            .map(|(sum, n)| if *n == 0 { "–".into() } else { format!("{:.0}", (sum / *n as f64).exp()) })
            .collect();
        let n = (1..=22).filter(|q| all_pass[*q]).count();
        writeln!(md, "| geometric mean ({n} queries every engine answered) | {} |", geo.join(" | "))?;

        writeln!(md, "\n| load (s) | {} |", tpch.iter().map(|(e, _)| *e).collect::<Vec<_>>().join(" | "))?;
        writeln!(md, "|---|{}", "---:|".repeat(tpch.len()))?;
        let loads: Vec<Option<serde_json::Value>> = tpch
            .iter()
            .map(|(e, _)| read_json(&res.join(format!("tpch/{e}/tpch-load-{e}.json"))))
            .collect();
        for (label, key) in [("rows in", "tables"), ("indexes, statistics, flush", "finish_secs"), ("total", "total_secs")] {
            let cells: Vec<String> = loads
                .iter()
                .map(|l| match l {
                    None => "–".into(),
                    Some(l) if key == "tables" => format!(
                        "{:.0}",
                        l["tables"].as_array().into_iter().flatten().filter_map(|t| t[1].as_f64()).sum::<f64>()
                    ),
                    Some(l) => format!("{:.0}", l[key].as_f64().unwrap_or(0.0)),
                })
                .collect();
            writeln!(md, "| {label} | {} |", cells.join(" | "))?;
        }
    }

    let oltp: Vec<(&str, serde_json::Value)> = ENGINES
        .iter()
        .filter_map(|e| Some((*e, read_json(&res.join(format!("oltp/{e}/oltp-{e}.json")))?)))
        .collect();
    if !oltp.is_empty() {
        writeln!(md, "\n## OLTP\n")?;
        writeln!(md, "Operations per second, p99 latency in µs in parentheses, errors after a /.\n")?;
        writeln!(md, "| work | clients | {} |", oltp.iter().map(|(e, _)| *e).collect::<Vec<_>>().join(" | "))?;
        writeln!(md, "|---|---:|{}", "---:|".repeat(oltp.len()))?;
        let first = oltp[0].1["results"].as_array().cloned().unwrap_or_default();
        for row in &first {
            let (work, clients) = (row["work"].as_str().unwrap_or(""), row["clients"].as_u64().unwrap_or(0));
            let cells: Vec<String> = oltp
                .iter()
                .map(|(_, v)| {
                    v["results"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|r| r["work"] == work && r["clients"].as_u64() == Some(clients))
                        .map(|r| {
                            let errors = r["errors"].as_u64().unwrap_or(0);
                            format!(
                                "{:.0} ({}){}",
                                r["qps"].as_f64().unwrap_or(0.0),
                                r["p99_us"],
                                if errors > 0 { format!(" / {errors}") } else { String::new() }
                            )
                        })
                        .unwrap_or_else(|| "–".into())
                })
                .collect();
            writeln!(md, "| {work} | {clients} | {} |", cells.join(" | "))?;
        }
        let loads: Vec<String> =
            oltp.iter().map(|(_, v)| format!("{:.0}", v["load_secs"].as_f64().unwrap_or(0.0))).collect();
        writeln!(md, "| load 1M rows (s) | | {} |", loads.join(" | "))?;
    }
    fs::create_dir_all(out_dir)?;
    fs::write(out_dir.join("bench.md"), md)?;
    Ok(())
}

/// The corpus a file belongs to: its directory, down to the kind of index or random test.
fn group(file: &str) -> String {
    let file = file.strip_prefix("slt/").unwrap_or(file);
    let parts: Vec<&str> = file.split('/').collect();
    match parts.as_slice() {
        [single] => single.trim_end_matches(".test").trim_end_matches(char::is_numeric).to_owned(),
        [top, kind, ..] if *top == "index" || *top == "random" => format!("{top}/{kind}"),
        [top, ..] => top.to_string(),
        [] => String::new(),
    }
}

/// An error message with its specifics (names, numbers, quoted text) blanked, so the same error
/// on different tables groups together.
fn shape(message: &str) -> String {
    let mut out = String::new();
    let mut quoted = None;
    for c in message.chars() {
        match quoted {
            Some(q) if c == q => {
                quoted = None;
                out.push(c);
            }
            Some(_) => {}
            None if c == '"' || c == '\'' || c == '`' => {
                quoted = Some(c);
                out.push(c);
                out.push('…');
            }
            None if c.is_ascii_digit() => {
                if !out.ends_with('N') {
                    out.push('N');
                }
            }
            None => out.push(c),
        }
    }
    out.chars().take(140).collect()
}

fn first_line(sql: &str) -> String {
    let flat: String = sql.split_whitespace().collect::<Vec<_>>().join(" ");
    flat.chars().take(120).collect()
}

fn cell(s: &str) -> String {
    let flat = s.replace('\n', " ⏎ ").replace('|', "\\|");
    flat.chars().take(160).collect()
}

fn pct(n: usize, d: usize) -> f64 {
    if d == 0 { 0.0 } else { 100.0 * n as f64 / d as f64 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn groups_by_corpus() {
        assert_eq!(group("select3.test"), "select");
        assert_eq!(group("index/between/10/slt_good_0.test"), "index/between");
        assert_eq!(group("evidence/in1.test"), "evidence");
        assert_eq!(group("slt/index/in/10/slt_good_0.test"), "index/in");
        assert_eq!(group("features/upsert.test"), "features");
    }

    #[test]
    fn shapes_messages() {
        assert_eq!(
            shape("relation \"t12\" does not exist at 3"),
            "relation \"…\" does not exist at N"
        );
    }
}
