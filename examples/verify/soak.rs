//! T10: soak. A mixed load runs against one aggregator for 30 minutes (STRATA_SOAK_SECS) while a
//! fault hits the cluster every FAULT_EVERY: a leaf, meta or the S3 server stops or crashes, a node is
//! cut off, the aggregator is killed. Clients behave as applications do: after an error they back
//! off, reconnect if the connection is gone, and try again. Each fault must heal into a cluster
//! that serves every kind of statement again. At the end nothing may be left in doubt, and the
//! data must add up: transfers conserved the money, every acknowledged append is there exactly once
//! and every failed one entirely or not at all, every counter is within its acknowledged and failed
//! increments, and no read during the run saw a row twice or saw one vanish. The faults are those
//! of T5 (faults.rs), so the suite runs on the orb and tart clusters only.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use tokio::task::JoinSet;
use tokio_postgres::{Client, SimpleQueryMessage};

use crate::common::*;
use crate::faults::{
    S3, cut, heal, install_chain, machine, nodes, on, pg_start, pg_stop, resolved, s3_unit,
};

const ACCOUNTS: i64 = 100;
const BALANCE: i64 = 1000;
/// Enough counter rows that every partition crosses the flush threshold and starts in segments.
const COUNTERS: i64 = 8000;
/// Rows of each append, with ids of their own: the end check tells whole batches from partial ones.
const BATCH: i64 = 200;
const DEFAULT_SECS: u64 = 1800;
const FIRST_FAULT: Duration = Duration::from_secs(60);
const FAULT_EVERY: Duration = Duration::from_secs(150);
/// How long a node stays stopped or cut off.
const OUTAGE: Duration = Duration::from_secs(20);
/// Every kind of client must succeed again within this after a fault heals.
const RECOVER: Duration = Duration::from_secs(60);
/// A statement still running after this counts as hung.
const HANG: Duration = Duration::from_secs(150);
const BACKOFF: Duration = Duration::from_millis(200);
/// The most prepared transactions a leaf may hold at once: one per multi-leaf writer (4 transfers,
/// 2 appends) caught mid-commit by a fault, for this aggregator and for one it replaced.
const IN_DOUBT_BOUND: i64 = 12;
const KINDS: [&str; 4] = ["transfer", "append", "increment", "read"];

#[derive(Clone, Copy, Debug)]
enum Fault {
    LeafRestart,
    AggregatorKill,
    MetaRestart,
    LeafCut,
    S3Restart,
    LeafCrash,
    MetaCut,
}

const FAULTS: [Fault; 7] = [
    Fault::LeafRestart,
    Fault::AggregatorKill,
    Fault::MetaRestart,
    Fault::LeafCut,
    Fault::S3Restart,
    Fault::LeafCrash,
    Fault::MetaCut,
];

pub async fn checks(bin: &str, out: &str) -> Result<()> {
    ensure!(
        nodes(),
        "T10 injects faults into the nodes of the orb or tart cluster: run it with \
         scripts/orb/test.sh soak or scripts/tart/test.sh soak"
    );
    let soak_secs = match std::env::var("STRATA_SOAK_SECS") {
        Ok(s) => parse(&s)?,
        Err(_) => DEFAULT_SECS,
    };
    install_chain().await?;
    let leaves: Vec<String> = std::env::var("STRATA_LEAVES")?
        .split(',')
        .map(str::to_owned)
        .collect();
    let mut suite = Suite {
        bin: bin.to_owned(),
        out: PathBuf::from(out),
        agg: None,
        starts: 0,
        leaf: machine(&leaves[1])?,
        meta: machine(&meta()?)?,
        report: Report::default(),
    };
    suite.start().await?;
    setup().await?;

    let shared = Arc::new(Shared {
        last_ok: Mutex::new(BTreeMap::new()),
        anomalies: Mutex::new(Vec::new()),
        appends: Mutex::new(Vec::new()),
        increments: Mutex::new(vec![(0, 0); COUNTERS as usize]),
        prepared_peak: Mutex::new(0),
    });
    let begin = Instant::now();
    let end = begin + Duration::from_secs(soak_secs);
    let mut workers = JoinSet::new();
    for seed in 1..=4 {
        workers.spawn(transfers(seed, end, shared.clone()));
    }
    for w in 1..=2 {
        workers.spawn(appends(w, end, shared.clone()));
    }
    for seed in 5..=6 {
        workers.spawn(increments(seed, end, shared.clone()));
    }
    for _ in 0..2 {
        workers.spawn(reads(end, shared.clone()));
    }
    let watcher = tokio::spawn(watch_prepared(end, leaves.clone(), shared.clone()));

    let mut memory = Vec::new();
    let mut next = begin + FIRST_FAULT;
    for (i, fault) in FAULTS.iter().cycle().enumerate() {
        if next + OUTAGE + RECOVER > end {
            break;
        }
        tokio::time::sleep_until(next.into()).await;
        memory.push(suite.resident());
        let at = secs_since(begin);
        let r = async {
            suite.inject(*fault).await?;
            recovered(&shared, Instant::now()).await
        }
        .await;
        suite
            .report
            .detail(&format!("fault {}: {fault:?} at {at}", i + 1), r);
        next += FAULT_EVERY;
    }
    let mut tallies = Vec::new();
    while let Some(tally) = workers.join_next().await {
        tallies.push(tally?);
    }
    watcher.await?;
    println!(
        "aggregator resident memory before each fault: {}",
        memory.join(", ")
    );
    suite.finish(&shared, tallies).await?;
    suite.report.finish()
}

struct Suite {
    bin: String,
    out: PathBuf,
    agg: Option<Aggregator>,
    starts: usize,
    /// The machine of the second leaf, which the leaf faults hit.
    leaf: String,
    meta: String,
    report: Report,
}

impl Suite {
    async fn start(&mut self) -> Result<()> {
        self.starts += 1;
        let log = self.out.join(format!("{:02}-aggregator.log", self.starts));
        // GC every 30 s, so it runs through the faults too.
        let env = [("STRATA_GC_GRACE_MS", "60000")];
        self.agg = Some(Aggregator::start(&self.bin, log, &env).await?);
        Ok(())
    }

    fn resident(&self) -> String {
        let Some(agg) = &self.agg else {
            return "-".to_owned();
        };
        let path = format!("/proc/{}/status", agg.pid());
        std::fs::read_to_string(path)
            .ok()
            .and_then(|s| {
                let line = s.lines().find(|l| l.starts_with("VmRSS:"))?.to_owned();
                let kb: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
                Some(format!("{} MB", kb / 1024))
            })
            .unwrap_or_else(|| "-".to_owned())
    }

    /// Injects `fault`, keeps it OUTAGE long and heals it.
    async fn inject(&mut self, fault: Fault) -> Result<()> {
        match fault {
            Fault::LeafRestart | Fault::LeafCrash | Fault::MetaRestart => {
                let (node, mode) = match fault {
                    Fault::LeafRestart => (&self.leaf, "fast"),
                    Fault::LeafCrash => (&self.leaf, "immediate"),
                    _ => (&self.meta, "fast"),
                };
                pg_stop(node, mode).await?;
                tokio::time::sleep(OUTAGE).await;
                pg_start(node).await?;
            }
            Fault::LeafCut | Fault::MetaCut => {
                cut(match fault {
                    Fault::LeafCut => &self.leaf,
                    _ => &self.meta,
                })
                .await?;
                tokio::time::sleep(OUTAGE).await;
                heal().await?;
            }
            Fault::S3Restart => {
                on(S3, &["systemctl", "stop", &s3_unit()]).await?;
                tokio::time::sleep(OUTAGE).await;
                on(S3, &["systemctl", "start", &s3_unit()]).await?;
            }
            Fault::AggregatorKill => {
                if let Some(agg) = self.agg.take() {
                    agg.kill()?;
                }
                self.start().await?;
            }
        }
        Ok(())
    }

    async fn finish(&mut self, shared: &Shared, tallies: Vec<Tally>) -> Result<()> {
        heal().await?;
        for kind in KINDS {
            let r = load(kind, &tallies);
            self.report.detail(&format!("load: {kind}"), r);
        }
        let r = resolved().await;
        self.report.detail("nothing is left in doubt", r);
        let peak = *shared.prepared_peak.lock().expect("never poisoned");
        let r = if peak <= IN_DOUBT_BOUND {
            Ok(format!("at most {peak} prepared at once on a leaf"))
        } else {
            Err(anyhow::anyhow!(
                "{peak} prepared at once on a leaf, above {IN_DOUBT_BOUND}"
            ))
        };
        self.report.detail(
            "faults left no more in doubt than the commits they caught midway",
            r,
        );
        let agg = connect(&aggregator()?).await?;
        let r = conserved(&agg).await;
        self.report.detail("transfers conserved the money", r);
        let appends = shared.appends.lock().expect("never poisoned").clone();
        let r = appended(&agg, &appends).await;
        self.report.detail(
            "appends: acknowledged ones present once, failed ones whole or absent",
            r,
        );
        let increments = shared.increments.lock().expect("never poisoned").clone();
        let r = counted(&agg, &increments).await;
        self.report.detail(
            "increments: every counter within its acknowledged and failed ones",
            r,
        );
        let anomalies = shared.anomalies.lock().expect("never poisoned").clone();
        let reads = tallies
            .iter()
            .filter(|t| t.kind == "read")
            .map(|t| t.ok)
            .sum::<u64>();
        let r = if anomalies.is_empty() {
            Ok(format!("{reads} reads"))
        } else {
            Err(anyhow::anyhow!(
                "{} anomalies: {}",
                anomalies.len(),
                anomalies.join("; ")
            ))
        };
        self.report
            .detail("reads never saw a row twice or a row vanish", r);
        let r = segments_present().await;
        self.report.detail("every listed segment has its file", r);
        let r = no_panics(&self.out);
        self.report.detail("no aggregator panicked", r);
        Ok(())
    }
}

async fn setup() -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    for sql in [
        "CREATE TABLE acct (id bigint PRIMARY KEY, balance bigint NOT NULL) \
         WITH (shard_key = 'id')",
        &format!(
            "INSERT INTO acct SELECT value, {BALANCE} FROM generate_series(1, {ACCOUNTS}) AS value"
        ),
        "CREATE TABLE log (id bigint NOT NULL, w bigint NOT NULL) \
         WITH (shard_key = 'id', storage = 'columnstore')",
        "CREATE TABLE ctr (id bigint NOT NULL, v bigint NOT NULL) \
         WITH (shard_key = 'id', storage = 'columnstore')",
        &format!("INSERT INTO ctr SELECT value, 0 FROM generate_series(1, {COUNTERS}) AS value"),
    ] {
        exec(&agg, sql).await?;
    }
    // The counters start in segments, so increments go through deletion vectors (D11).
    flushed("ctr", Duration::from_secs(60)).await?;
    Ok(())
}

/// What the clients share with the fault loop and the end checks.
struct Shared {
    /// When each kind of client last succeeded.
    last_ok: Mutex<BTreeMap<&'static str, Instant>>,
    /// What a client saw that must never be seen.
    anomalies: Mutex<Vec<String>>,
    /// (first id, acknowledged) of every append sent.
    appends: Mutex<Vec<(i64, bool)>>,
    /// (acknowledged, failed) increments of each counter, by id - 1.
    increments: Mutex<Vec<(i64, i64)>>,
    /// The most prepared transactions seen at once on one leaf.
    prepared_peak: Mutex<i64>,
}

impl Shared {
    fn anomaly(&self, what: String) {
        self.anomalies.lock().expect("never poisoned").push(what);
    }
}

/// How one client fared.
struct Tally {
    kind: &'static str,
    ok: u64,
    failed: u64,
    hung: u64,
    slowest: Duration,
    /// The first few distinct error messages.
    samples: Vec<String>,
}

impl Tally {
    fn new(kind: &'static str) -> Self {
        Self {
            kind,
            ok: 0,
            failed: 0,
            hung: 0,
            slowest: Duration::ZERO,
            samples: Vec::new(),
        }
    }

    /// Counts `outcome`; true when it succeeded.
    fn record(&mut self, shared: &Shared, took: Duration, outcome: &Outcome) -> bool {
        self.slowest = self.slowest.max(took);
        match outcome {
            Outcome::Done(_) => {
                self.ok += 1;
                let mut last = shared.last_ok.lock().expect("never poisoned");
                last.insert(self.kind, Instant::now());
                true
            }
            Outcome::Failed(message) => {
                self.failed += 1;
                if self.samples.len() < 3 && !self.samples.contains(message) {
                    self.samples.push(message.clone());
                }
                false
            }
            Outcome::Hung => {
                self.hung += 1;
                false
            }
        }
    }
}

enum Outcome {
    Done(Vec<SimpleQueryMessage>),
    Failed(String),
    Hung,
}

/// A client's connection to the aggregator, made again once it breaks.
#[derive(Default)]
struct Session {
    client: Option<Client>,
}

impl Session {
    async fn run(&mut self, sql: &str) -> Outcome {
        if self.client.as_ref().is_none_or(Client::is_closed) {
            match aggregator() {
                Ok(dsn) => match connect(&dsn).await {
                    Ok(client) => self.client = Some(client),
                    Err(e) => return Outcome::Failed(format!("{e:#}")),
                },
                Err(e) => return Outcome::Failed(format!("{e:#}")),
            }
        }
        let client = self.client.as_ref().expect("connected above");
        match tokio::time::timeout(HANG, client.simple_query(sql)).await {
            Ok(Ok(messages)) => Outcome::Done(messages),
            Ok(Err(e)) => Outcome::Failed(message(&e)),
            Err(_) => {
                // The statement may still be running: a new one would queue behind it.
                self.client = None;
                Outcome::Hung
            }
        }
    }
}

/// xorshift64: the load needs variety, not quality.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: i64) -> i64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as i64
    }
}

/// Moves money between two accounts in a transaction block, one statement at a time; each
/// transfer keeps the total whether it commits or not.
async fn transfers(seed: u64, end: Instant, shared: Arc<Shared>) -> Tally {
    let mut tally = Tally::new("transfer");
    let mut session = Session::default();
    let mut rng = Rng(seed * 0x9E37_79B9_7F4A_7C15);
    while Instant::now() < end {
        let a = rng.below(ACCOUNTS) + 1;
        let b = (a + rng.below(ACCOUNTS - 1)) % ACCOUNTS + 1;
        let amount = rng.below(10) + 1;
        // Rows locked in id order: two transfers do not deadlock each other.
        let (low, high, delta) = if a < b {
            (a, b, -amount)
        } else {
            (b, a, amount)
        };
        let start = Instant::now();
        let mut outcome = Outcome::Done(Vec::new());
        for sql in [
            "BEGIN".to_owned(),
            format!("UPDATE acct SET balance = balance + {delta} WHERE id = {low}"),
            format!("UPDATE acct SET balance = balance - {delta} WHERE id = {high}"),
            "COMMIT".to_owned(),
        ] {
            outcome = session.run(&sql).await;
            if !matches!(outcome, Outcome::Done(_)) {
                break;
            }
        }
        if !tally.record(&shared, start.elapsed(), &outcome) {
            // A block that failed midway must end before the next BEGIN.
            let _ = session.run("ROLLBACK").await;
            tokio::time::sleep(BACKOFF).await;
        }
    }
    tally
}

/// Appends batches of BATCH rows with ids no other batch has, remembering which were acknowledged.
async fn appends(w: i64, end: Instant, shared: Arc<Shared>) -> Tally {
    let mut tally = Tally::new("append");
    let mut session = Session::default();
    let mut n = 0;
    while Instant::now() < end {
        let first = w * 1_000_000_000 + n * BATCH + 1;
        n += 1;
        let sql = format!(
            "INSERT INTO log SELECT value, {w} FROM generate_series({first}, {}) AS value",
            first + BATCH - 1
        );
        let start = Instant::now();
        let outcome = session.run(&sql).await;
        if let Outcome::Done(messages) = &outcome
            && command_count(messages) != Some(BATCH as u64)
        {
            shared.anomaly(format!("an append of {BATCH} rows reported {messages:?}"));
        }
        let ok = tally.record(&shared, start.elapsed(), &outcome);
        shared
            .appends
            .lock()
            .expect("never poisoned")
            .push((first, ok));
        // Paced: 30 minutes of unpaced appends would grow `log` past what the reads can scan.
        tokio::time::sleep(if ok {
            Duration::from_millis(250)
        } else {
            BACKOFF
        })
        .await;
    }
    tally
}

/// Increments random counters, most of them in segments.
async fn increments(seed: u64, end: Instant, shared: Arc<Shared>) -> Tally {
    let mut tally = Tally::new("increment");
    let mut session = Session::default();
    let mut rng = Rng(seed * 0x9E37_79B9_7F4A_7C15);
    while Instant::now() < end {
        let id = rng.below(COUNTERS) + 1;
        let start = Instant::now();
        let outcome = session
            .run(&format!("UPDATE ctr SET v = v + 1 WHERE id = {id}"))
            .await;
        let ok = tally.record(&shared, start.elapsed(), &outcome);
        if let Outcome::Done(messages) = &outcome
            && command_count(messages) != Some(1)
        {
            shared.anomaly(format!("incrementing counter {id} reported {messages:?}"));
        }
        {
            let mut increments = shared.increments.lock().expect("never poisoned");
            let entry = &mut increments[id as usize - 1];
            if ok {
                entry.0 += 1;
            } else {
                entry.1 += 1;
            }
        }
        tokio::time::sleep(if ok {
            Duration::from_millis(50)
        } else {
            BACKOFF
        })
        .await;
    }
    tally
}

/// Reads that must hold at any moment, whatever the faults: each partition is read in one
/// snapshot, so no row is counted twice or missed, and rows that only grow keep growing from one
/// read to the next.
async fn reads(end: Instant, shared: Arc<Shared>) -> Tally {
    let mut tally = Tally::new("read");
    let mut session = Session::default();
    let (mut appended, mut incremented) = (0, 0);
    let mut round = 0;
    while Instant::now() < end {
        round += 1;
        let sql = match round % 4 {
            0 => "SELECT count(*) FROM ctr",
            1 => "SELECT count(*), count(DISTINCT id) FROM log",
            2 => "SELECT sum(v) FROM ctr",
            _ => "SELECT id FROM acct",
        };
        let start = Instant::now();
        let outcome = session.run(sql).await;
        let ok = tally.record(&shared, start.elapsed(), &outcome);
        if let Outcome::Done(messages) = &outcome {
            let rows = values(messages);
            let first = |rows: &[Vec<i64>]| rows.first().map(|r| r[0]).unwrap_or(-1);
            match round % 4 {
                0 if first(&rows) != COUNTERS => {
                    shared.anomaly(format!("{sql}: {rows:?}"));
                }
                1 => {
                    let (n, distinct) = rows.first().map(|r| (r[0], r[1])).unwrap_or((-1, -1));
                    if n != distinct || n < appended {
                        shared.anomaly(format!("{sql}: {n}, {distinct} after {appended}"));
                    }
                    appended = appended.max(n);
                }
                2 => {
                    let sum = first(&rows);
                    if sum < incremented {
                        shared.anomaly(format!("{sql}: {sum} after {incremented}"));
                    }
                    incremented = incremented.max(sum);
                }
                3 => {
                    let ids: HashSet<i64> = rows.iter().map(|r| r[0]).collect();
                    if rows.len() != ACCOUNTS as usize || ids.len() != rows.len() {
                        shared.anomaly(format!("{sql}: {} rows, {} ids", rows.len(), ids.len()));
                    }
                }
                _ => {}
            }
        }
        tokio::time::sleep(if ok {
            Duration::from_millis(500)
        } else {
            BACKOFF
        })
        .await;
    }
    tally
}

fn command_count(messages: &[SimpleQueryMessage]) -> Option<u64> {
    messages.iter().find_map(|m| match m {
        SimpleQueryMessage::CommandComplete(n) => Some(*n),
        _ => None,
    })
}

/// The integer columns of every row.
fn values(messages: &[SimpleQueryMessage]) -> Vec<Vec<i64>> {
    messages
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(
                (0..r.len())
                    .map(|i| r.get(i).and_then(|v| v.parse().ok()).unwrap_or(-1))
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

/// Samples the prepared strata transactions of each leaf every second, keeping the most seen. Each
/// holds its rows locked and a slot of max_prepared_transactions until resolved: the soak once
/// found 64 piled up on each leaf during a meta restart, and commits failing for want of a slot.
async fn watch_prepared(end: Instant, leaves: Vec<String>, shared: Arc<Shared>) {
    while Instant::now() < end {
        for dsn in &leaves {
            // A leaf that is down or cut off cannot be sampled; it is sampled again once back.
            let held = tokio::time::timeout(Duration::from_secs(2), async {
                prepared(&connect(dsn).await?).await
            })
            .await;
            if let Ok(Ok(n)) = held {
                let mut peak = shared.prepared_peak.lock().expect("never poisoned");
                *peak = (*peak).max(n);
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Waits until every kind of client has succeeded after `healed`.
async fn recovered(shared: &Shared, healed: Instant) -> Result<String> {
    wait_until(RECOVER, "every kind of client to succeed again", || async {
        let last = shared.last_ok.lock().expect("never poisoned");
        Ok(KINDS
            .iter()
            .all(|k| last.get(k).is_some_and(|t| *t > healed)))
    })
    .await?;
    Ok(format!(
        "every client served again {} after it healed",
        secs(healed.elapsed())
    ))
}

/// Each kind of client succeeded, and no statement hung.
fn load(kind: &str, tallies: &[Tally]) -> Result<String> {
    let mine: Vec<&Tally> = tallies.iter().filter(|t| t.kind == kind).collect();
    let ok: u64 = mine.iter().map(|t| t.ok).sum();
    let failed: u64 = mine.iter().map(|t| t.failed).sum();
    let hung: u64 = mine.iter().map(|t| t.hung).sum();
    let slowest = mine.iter().map(|t| t.slowest).max().unwrap_or_default();
    let mut samples: Vec<&str> = mine
        .iter()
        .flat_map(|t| t.samples.iter().map(String::as_str))
        .collect();
    samples.dedup();
    samples.truncate(3);
    let detail = format!(
        "{ok} ok, {failed} failed, slowest {}; e.g. {}",
        secs(slowest),
        samples.join(" | ")
    );
    ensure!(ok > 0 && hung == 0, "{hung} hung: {detail}");
    Ok(detail)
}

/// The total balance, through the aggregator and on the leaves, is what setup inserted.
async fn conserved(agg: &Client) -> Result<String> {
    let want = (ACCOUNTS, ACCOUNTS * BALANCE);
    let row = first_row(agg, "SELECT count(*), sum(balance) FROM acct").await?;
    let got = (parse::<i64>(&row[0])?, parse::<i64>(&row[1])?);
    ensure!(
        got == want,
        "through the aggregator: {got:?}, want {want:?}"
    );
    let leaves = connect_leaves().await?;
    let mut direct = (0, 0);
    for p in 0..PARTITIONS {
        let sql = format!("SELECT count(*), coalesce(sum(balance), 0) FROM p{p}.acct");
        let row = first_row(leaf_of(&leaves, p), &sql).await?;
        direct.0 += parse::<i64>(&row[0])?;
        direct.1 += parse::<i64>(&row[1])?;
    }
    ensure!(direct == want, "on the leaves: {direct:?}, want {want:?}");
    Ok(String::new())
}

async fn appended(agg: &Client, appends: &[(i64, bool)]) -> Result<String> {
    let mut seen: HashMap<i64, u32> = HashMap::new();
    for id in column(agg, "SELECT id FROM log").await? {
        *seen.entry(parse(&id)?).or_default() += 1;
    }
    let twice = seen.values().filter(|&&n| n > 1).count();
    let (mut acked, mut missing, mut partial, mut applied, mut absent) = (0, 0, 0, 0, 0);
    for &(first, ok) in appends {
        let present = (first..first + BATCH)
            .filter(|id| seen.remove(id).is_some())
            .count() as i64;
        match (ok, present) {
            (_, p) if p != 0 && p != BATCH => partial += 1,
            (true, 0) => missing += 1,
            (true, _) => acked += 1,
            (false, 0) => absent += 1,
            (false, _) => applied += 1,
        }
    }
    let strays = seen.len();
    ensure!(
        twice == 0 && missing == 0 && partial == 0 && strays == 0,
        "{twice} ids twice, {missing} acknowledged batches missing, {partial} partial, \
         {strays} rows of no batch"
    );
    Ok(format!(
        "{acked} acknowledged; of {} failed, {applied} applied and {absent} not",
        applied + absent
    ))
}

async fn counted(agg: &Client, increments: &[(i64, i64)]) -> Result<String> {
    let rows = rows(agg, "SELECT id, v FROM ctr").await?;
    ensure!(
        rows.len() == COUNTERS as usize,
        "{} counter rows, want {COUNTERS}",
        rows.len()
    );
    let mut ids = HashSet::new();
    let mut outside = Vec::new();
    let (mut total, mut acked, mut failed) = (0, 0, 0);
    for row in &rows {
        let (id, v) = (parse::<i64>(&row[0])?, parse::<i64>(&row[1])?);
        ensure!(ids.insert(id), "counter {id} appears twice");
        let &(ok, failures) = increments
            .get(id as usize - 1)
            .with_context(|| format!("no counter {id}"))?;
        if v < ok || v > ok + failures {
            outside.push(format!(
                "{id}: {v} after {ok} acknowledged and {failures} failed"
            ));
        }
        total += v;
        acked += ok;
        failed += failures;
    }
    ensure!(outside.is_empty(), "{}", outside.join("; "));
    Ok(format!(
        "{acked} acknowledged; of {failed} failed, {} applied",
        total - acked
    ))
}

fn secs_since(begin: Instant) -> String {
    let s = begin.elapsed().as_secs();
    format!("{}:{:02}", s / 60, s % 60)
}
