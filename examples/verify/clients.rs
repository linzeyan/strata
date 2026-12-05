//! T9: clients. psql, psycopg2, psycopg 3, pgjdbc and tokio-postgres drive the aggregator as
//! applications do: psql scripts with blocks, errors and output formats, the meta-commands that
//! read the catalog, \copy and Ctrl-C; psycopg2's implicit transactions, adapters, error classes
//! and cancel (examples/verify/clients.py); psycopg 3's server-side binding in text and binary,
//! prepared statements, pipelines and copy() (clients_psycopg.py); pgjdbc's PreparedStatement,
//! batches, CopyManager, fetchSize and DatabaseMetaData (Clients.java); tokio-postgres pipelining,
//! cancel and COPY. Runs on strata-agg, where scripts/orb/agg-node.sh installs the clients, or on
//! the tart VM, where scripts/tart/node.sh does.

use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail, ensure};
use futures::future::join_all;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio_postgres::{NoTls, SimpleQueryMessage};

use crate::common::*;

/// Rows of `big`; clients.py relies on the same numbers.
const BIG: i64 = 200_000;
/// A self-join on `big`'s k (two values) whose count takes far longer than any check waits.
const LONG: &str = "SELECT count(*) FROM big a JOIN big b ON a.k = b.k";
/// A cancelled statement must end within this after the cancel.
const CANCELLED_WITHIN: Duration = Duration::from_secs(5);
/// Where Debian's libpostgresql-jdbc-java puts pgjdbc.
const PGJDBC: &str = "/usr/share/java/postgresql.jar";

pub async fn checks(bin: &str, out: &str) -> Result<()> {
    let out = PathBuf::from(out);
    let server = Aggregator::start(bin, out.join("aggregator.log"), &[]).await?;
    let agg = connect(&aggregator()?).await?;
    exec(
        &agg,
        "CREATE TABLE big (id bigint NOT NULL, k bigint NOT NULL) WITH (shard_key = 'id')",
    )
    .await?;
    exec(
        &agg,
        &format!("INSERT INTO big SELECT value, value % 2 FROM generate_series(1, {BIG}) AS value"),
    )
    .await?;
    let mut report = Report::default();
    psql(&mut report).await;
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/examples/verify");
    let dsn = format!("{} dbname=postgres", aggregator()?);
    let python = |file: &str| {
        let mut command = Command::new("python3");
        command.args(["-I", &format!("{dir}/{file}"), &dsn]);
        command
    };
    script(&mut report, "psycopg2: clients.py", python("clients.py")).await;
    script(
        &mut report,
        "psycopg 3: clients_psycopg.py",
        python("clients_psycopg.py"),
    )
    .await;
    let (host, port) = listen()?;
    let mut java = Command::new("java");
    // Not UTC: pgjdbc sends the JVM's zone as TimeZone, and every timestamp must still round-trip.
    java.args([
        "-Duser.timezone=Asia/Taipei",
        "-cp",
        PGJDBC,
        &format!("{dir}/Clients.java"),
    ])
    .arg(format!(
        "jdbc:postgresql://{host}:{port}/postgres?user=postgres"
    ));
    script(&mut report, "pgjdbc: Clients.java", java).await;
    tokio_postgres(&mut report, server.pid()).await;
    report.detail("no aggregator panicked", no_panics(&out));
    report.finish()
}

struct Output {
    code: i32,
    stdout: String,
    stderr: String,
}

/// psql on the aggregator with `args`, reading `input` on stdin.
async fn psql_run(args: &[&str], input: &str) -> Result<Output> {
    let mut child = Command::new("psql")
        .arg(aggregator()?)
        .args(["-X", "-q"])
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context("start psql")?;
    let mut stdin = child.stdin.take().context("psql stdin")?;
    stdin.write_all(input.as_bytes()).await?;
    drop(stdin);
    let output = tokio::time::timeout(Duration::from_secs(60), child.wait_with_output())
        .await
        .context("psql did not exit within 60 s")??;
    Ok(Output {
        code: output.status.code().unwrap_or(-1),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    })
}

fn first_line(s: &str) -> &str {
    s.lines().next().unwrap_or_default()
}

async fn psql(report: &mut Report) {
    let r = async {
        let out = psql_run(&["-At", "-c", "SELECT 1"], "").await?;
        ensure!(
            out.code == 0 && out.stdout == "1\n",
            "{}{}",
            out.stdout,
            out.stderr
        );
        Ok(String::new())
    }
    .await;
    report.detail("psql: connects and runs -c", r);

    let r = async {
        let script = "\\set ON_ERROR_STOP 1
CREATE TABLE ps (id bigint PRIMARY KEY, name text, score double precision, at timestamp)
  WITH (shard_key = 'id');
INSERT INTO ps VALUES (1, 'a', 1.5, '2024-01-02 03:04:05'), (2, NULL, NULL, NULL);
BEGIN;
UPDATE ps SET score = 2.5 WHERE id = 1;
INSERT INTO ps VALUES (3, 'ü😀 x', -0.25, '1999-12-31 23:59:59');
COMMIT;
BEGIN;
DELETE FROM ps;
ROLLBACK;
\\pset null (null)
SELECT id, name, score, at FROM ps ORDER BY id;
";
        let out = psql_run(&["-At"], script).await?;
        ensure!(out.code == 0, "exit {}: {}", out.code, out.stderr);
        let lines: Vec<&str> = out.stdout.lines().collect();
        let want = [
            "1|a|2.5|2024-01-02 03:04:05",
            "2|(null)|(null)|(null)",
            "3|ü😀 x|-0.25|1999-12-31 23:59:59",
        ];
        ensure!(
            lines.len() == want.len() && lines.iter().zip(want).all(|(l, w)| l.starts_with(w)),
            "{lines:?}"
        );
        Ok(String::new())
    }
    .await;
    report.detail("psql: a script with DDL, blocks, ROLLBACK and NULLs", r);

    let r = async {
        let script = "\\set ON_ERROR_STOP 1
\\set VERBOSITY verbose
SELECT * FROM no_such_table;
SELECT 'not reached';
";
        let out = psql_run(&["-At"], script).await?;
        ensure!(
            out.code == 3 && !out.stdout.contains("not reached"),
            "exit {}: {}",
            out.code,
            out.stdout
        );
        ensure!(out.stderr.contains("ERROR:  42P01"), "{}", out.stderr);
        Ok(first_line(&out.stderr).to_owned())
    }
    .await;
    report.detail("psql: an error stops the script with its SQLSTATE", r);

    let r = async {
        let out = psql_run(&["-At"], "\\set ON_ERROR_STOP 1\n\\dt ps\n\\d ps\n").await?;
        ensure!(out.code == 0, "exit {}: {}", out.code, out.stderr);
        let lines: Vec<&str> = out.stdout.lines().collect();
        let want = [
            "public|ps|table|postgres",
            "id|bigint||not null|",
            "name|text|||",
            "score|double precision|||",
            "at|timestamp without time zone|||",
        ];
        ensure!(lines == want, "{lines:?}");
        Ok(String::new())
    }
    .await;
    report.detail(
        "psql: \\dt and \\d list the table and its columns as Postgres would",
        r,
    );

    for (name, command, expected) in [(
        "psql: \\d+, which needs array(SELECT ...) (design.md T9), fails and the session goes on",
        "\\d+ ps",
        "ERROR",
    )] {
        let r = async {
            let out = psql_run(&["-At"], &format!("{command}\nSELECT 'still here';\n")).await?;
            ensure!(out.stderr.contains(expected), "stderr: {}", out.stderr);
            ensure!(out.stdout == "still here\n", "stdout: {}", out.stdout);
            Ok(first_line(&out.stderr).to_owned())
        }
        .await;
        report.detail(name, r);
    }

    let r = async {
        // \copy FROM STDIN reads the rows that follow it in the script, up to `\.`.
        let script = "\\set ON_ERROR_STOP 1
CREATE TABLE pcopy (id int NOT NULL, name text) WITH (shard_key = 'id');
\\copy pcopy FROM STDIN (FORMAT csv)
1,\"a, b\"
2,
3,\"two
lines\"
\\.
BEGIN;
\\copy pcopy FROM STDIN (FORMAT csv)
4,rolled back
\\.
ROLLBACK;
BEGIN;
\\copy pcopy FROM STDIN (FORMAT csv)
5,committed
\\.
COMMIT;
\\copy (SELECT * FROM pcopy ORDER BY id) TO STDOUT (FORMAT csv)
DROP TABLE pcopy;
";
        let out = psql_run(&[], script).await?;
        ensure!(out.code == 0, "exit {}: {}", out.code, out.stderr);
        let want = "1,\"a, b\"\n2,\n3,\"two\nlines\"\n5,committed\n";
        ensure!(out.stdout == want, "stdout: {}", out.stdout);
        let start = Instant::now();
        let out = psql_run(&[], "\\copy big TO STDOUT\n").await?;
        ensure!(out.code == 0, "exit {}: {}", out.code, out.stderr);
        let n = out.stdout.lines().count();
        ensure!(n == BIG as usize, "{n} rows");
        Ok(format!("{BIG} rows out in {}", secs(start.elapsed())))
    }
    .await;
    report.detail(
        "psql: \\copy FROM STDIN, in and out of blocks, and TO STDOUT",
        r,
    );

    let r = async {
        let out = psql_run(&["-At"], "\\set FETCH_COUNT 1000\nSELECT id FROM big;\n").await?;
        ensure!(out.code == 0, "exit {}: {}", out.code, out.stderr);
        let n = out.stdout.lines().count();
        ensure!(n == BIG as usize, "{n} rows");
        Ok(String::new())
    }
    .await;
    report.detail("psql: FETCH_COUNT reads a large result in chunks", r);

    let r = async {
        let out = psql_run(&["-At"], "SELECT 41 + 1 AS answer \\gset\n\\echo :answer\n").await?;
        ensure!(out.stdout == "42\n", "{}{}", out.stdout, out.stderr);
        let out = psql_run(
            &[
                "--csv",
                "-c",
                "SELECT 'a,b' AS x, 'say \"hi\"' AS y, CAST(NULL AS text) AS z",
            ],
            "",
        )
        .await?;
        ensure!(
            out.stdout == "x,y,z\n\"a,b\",\"say \"\"hi\"\"\",\n",
            "{}{}",
            out.stdout,
            out.stderr
        );
        Ok(String::new())
    }
    .await;
    report.detail("psql: \\gset variables and --csv output", r);

    // verify-ca checks the chain against the aggregator's own certificate (verify-clients.sh makes
    // it self-signed); disable asks for no TLS at all, which the aggregator still serves.
    for (mode, says) in [("verify-ca", "SSL connection"), ("disable", "")] {
        let r = async {
            let cert = std::env::var("STRATA_TLS_CERT").context("STRATA_TLS_CERT")?;
            let out = Command::new("psql")
                .arg(format!(
                    "{} sslmode={mode} sslrootcert={cert}",
                    aggregator()?
                ))
                .args(["-X", "-c", "\\conninfo", "-c", "SELECT 1"])
                .output()
                .await?;
            let stdout = String::from_utf8_lossy(&out.stdout);
            ensure!(
                out.status.success() && stdout.contains(says),
                "exit {:?}: {stdout}{}",
                out.status.code(),
                String::from_utf8_lossy(&out.stderr)
            );
            Ok(stdout
                .lines()
                .find(|l| l.contains("SSL"))
                .unwrap_or("plaintext")
                .to_owned())
        }
        .await;
        report.detail(&format!("psql: sslmode={mode} connects"), r);
    }

    let r = psql_ctrl_c().await;
    report.detail("psql: Ctrl-C cancels a running statement", r);
}

/// SIGINT makes psql send a cancel request for its running statement, as Ctrl-C does.
async fn psql_ctrl_c() -> Result<String> {
    let child = Command::new("psql")
        .arg(aggregator()?)
        .args(["-X", "-c", LONG])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let pid = child.id().context("psql exited early")?;
    let start = Instant::now();
    let kill = Command::new("kill")
        .args(["-INT", &pid.to_string()])
        .status()
        .await?;
    ensure!(kill.success(), "kill -INT {pid}");
    let out = tokio::time::timeout(CANCELLED_WITHIN, child.wait_with_output())
        .await
        .map_err(|_| anyhow!("psql still waits {CANCELLED_WITHIN:?} after Ctrl-C"))??;
    let stderr = String::from_utf8_lossy(&out.stderr);
    ensure!(
        stderr.contains("canceling statement due to user request"),
        "exit {:?}: {stderr}{}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout)
    );
    Ok(format!("{} after the cancel", secs(start.elapsed())))
}

/// clients.py prints a PASS or FAIL line per check; each becomes a check here.
/// Runs a client's script (`what` names it), which prints a PASS or FAIL line per check, and
/// reports each.
async fn script(report: &mut Report, what: &str, mut command: Command) {
    let runs = format!("{what} runs");
    let run = async {
        let out = command.kill_on_drop(true).output();
        let out = tokio::time::timeout(Duration::from_secs(300), out)
            .await
            .with_context(|| format!("{what} did not exit within 300 s"))??;
        anyhow::Ok(out)
    };
    let out = match run.await {
        Ok(out) => out,
        Err(e) => return report.check(&runs, Err(e)),
    };
    let stdout = String::from_utf8_lossy(&out.stdout);
    let mut checks = 0;
    for line in stdout.lines() {
        if let Some(name) = line.strip_prefix("PASS ") {
            report.check(name, Ok(()));
        } else if let Some(failed) = line.strip_prefix("FAIL ") {
            let (name, detail) = failed.split_once(": ").unwrap_or((failed, ""));
            report.check(name, Err(anyhow!("{detail}")));
        } else {
            continue;
        }
        checks += 1;
    }
    if checks == 0 || (!out.status.success() && !stdout.contains("FAIL ")) {
        let stderr = String::from_utf8_lossy(&out.stderr);
        report.check(
            &runs,
            Err(anyhow!("exit {:?}: {stdout}{stderr}", out.status.code())),
        );
    }
}

/// CPU seconds `pid` has used: utime and stime in /proc, in ticks of 1/100 s.
fn cpu_secs(pid: u32) -> Result<f64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let fields: Vec<&str> = stat
        .rsplit_once(')')
        .context("/proc stat")?
        .1
        .split_whitespace()
        .collect();
    Ok((fields[11].parse::<u64>()? + fields[12].parse::<u64>()?) as f64 / 100.0)
}

async fn tokio_postgres(report: &mut Report, pid: u32) {
    let r = async {
        let client = connect(&aggregator()?).await?;
        let sql: Vec<String> = (0..50).map(|i| format!("SELECT {i} + 0 AS n")).collect();
        let results = join_all(sql.iter().map(|s| client.simple_query(s))).await;
        for (i, result) in results.into_iter().enumerate() {
            let got = result?.into_iter().find_map(|m| match m {
                SimpleQueryMessage::Row(r) => r.get(0).map(str::to_owned),
                _ => None,
            });
            ensure!(got == Some(i.to_string()), "query {i} got {got:?}");
        }
        Ok(String::new())
    }
    .await;
    report.detail(
        "tokio-postgres: 50 pipelined queries get their own answers",
        r,
    );

    let r = async {
        let client = connect(&aggregator()?).await?;
        let token = client.cancel_token();
        let cancel = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            token.cancel_query(NoTls).await?;
            anyhow::Ok(Instant::now())
        };
        let long = tokio::time::timeout(
            Duration::from_secs(1) + CANCELLED_WITHIN,
            client.simple_query(LONG),
        );
        let (result, cancelled) = tokio::join!(long, cancel);
        let cancelled = cancelled?;
        let e = match result {
            Err(_) => bail!("still running {CANCELLED_WITHIN:?} after the cancel"),
            Ok(Ok(_)) => bail!("the statement ran to its end"),
            Ok(Err(e)) => e,
        };
        let took = cancelled.elapsed();
        ensure!(
            e.code().map(|c| c.code()) == Some("57014"),
            "{}",
            message(&e)
        );
        // The answer alone proves little: a cancelled join once kept every core busy for
        // seconds after its 57014, and cancel requests behind it went unanswered (T9).
        let before = cpu_secs(pid)?;
        tokio::time::sleep(Duration::from_secs(2)).await;
        let used = cpu_secs(pid)? - before;
        ensure!(
            used < 0.5,
            "the aggregator used {used:.2} s of CPU in the 2 s after the cancel"
        );
        ensure!(
            scalar(&client, "SELECT count(*) FROM big").await? == BIG.to_string(),
            "the connection is broken"
        );
        Ok(format!(
            "{}: {} after the cancel, then {used:.2} s of CPU in 2 s",
            message(&e),
            secs(took)
        ))
    }
    .await;
    report.detail(
        "tokio-postgres: cancel_token stops a running statement, CPU and all",
        r,
    );

    let r = async {
        // The sql suite checks COPY's values and errors; this times a large one on the VMs.
        let client = connect(&aggregator()?).await?;
        let start = Instant::now();
        let stream = client
            .copy_out("COPY big TO STDOUT (FORMAT binary)")
            .await?;
        let bytes =
            futures::TryStreamExt::try_fold(stream, 0, |n, piece: bytes::Bytes| async move {
                Ok(n + piece.len())
            })
            .await?;
        // Signature, flags, extension length and trailer; then per row a field count and two
        // bigints with their lengths.
        let want = 11 + 4 + 4 + 2 + BIG as usize * (2 + 2 * (4 + 8));
        ensure!(bytes == want, "{bytes} bytes, not {want}");
        Ok(format!("{BIG} rows out in {}", secs(start.elapsed())))
    }
    .await;
    report.detail("tokio-postgres: binary COPY TO of a large table", r);

    let r = async {
        let client = connect(&aggregator()?).await?;
        client
            .batch_execute(
                "CREATE TABLE tp (id bigint PRIMARY KEY, v text) WITH (shard_key = 'id');
                 BEGIN; INSERT INTO tp VALUES (1, 'a'); INSERT INTO tp VALUES (2, 'b'); COMMIT;",
            )
            .await?;
        let n = scalar(&client, "SELECT count(*) FROM tp").await?;
        ensure!(n == "2", "{n} rows");
        Ok(String::new())
    }
    .await;
    report.detail("tokio-postgres: batch_execute with DDL and a block", r);
}
