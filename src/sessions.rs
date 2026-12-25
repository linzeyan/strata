//! The client connections of the cluster (D29): SHOW PROCESSLIST lists them, KILL and cancel
//! requests stop their statements. Each aggregator knows its own; it reaches those of the others
//! through meta, where every aggregator LISTENs for requests on a connection named after it.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::arrow::array::{AsArray, BooleanArray, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use pgwire::api::cancel::CancelHandler;
use pgwire::messages::cancel::CancelRequest;
use tokio::sync::{Notify, mpsc};
use tokio_postgres::AsyncMessage;
use tracing::{info, warn};

use crate::cluster::NodePool;
use crate::server::Refusal;

/// A session id is its aggregator's id times this, plus a number of the aggregator's own: given any
/// id, KILL knows which aggregator to ask.
const PER_AGGREGATOR: u64 = 1_000_000;
/// SHOW PROCESSLIST without FULL shows this much of a statement, as MySQL does.
const INFO_CHARS: usize = 100;
/// The NOTIFY channel on meta.
const CHANNEL: &str = "strata_control";
/// What an aggregator's control connection is called in meta's pg_stat_activity.
const CONTROL_NAME: &str = "strata control ";
/// How long a request waits for the aggregators it asks.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(5);
const RELISTEN_DELAY: Duration = Duration::from_secs(1);
/// How often a statement past its statement_timeout is woken again until it stops.
const TIMEOUT_REPEAT: Duration = Duration::from_millis(10);

pub struct Sessions {
    /// This aggregator's id (txn.rs, Coordinator).
    aggregator: u64,
    next: AtomicU64,
    live: Mutex<Live>,
    meta: NodePool,
    /// The control connection LISTENs: answers to requests sent now will come.
    listening: AtomicBool,
    requests: AtomicU64,
    /// This aggregator's requests waiting for answers, by request id.
    waiting: Mutex<HashMap<String, mpsc::UnboundedSender<String>>>,
}

#[derive(Default)]
struct Live {
    by_id: BTreeMap<u64, Arc<Session>>,
    /// The process id and secret key pgwire gave each connection at startup, which name it in
    /// cancel requests.
    by_key: HashMap<(i32, Bytes), u64>,
}

/// A client connection.
pub struct Session {
    pub id: u64,
    /// Woken by a cancel request or KILL: the statement running now stops (D19).
    pub cancel: Arc<Notify>,
    /// Woken by KILL CONNECTION: pgwire closes the connection when no statement runs.
    pub terminate: Arc<Notify>,
    /// The running statement's statement_timeout passed: its cancel says so (`time`).
    timed_out: AtomicBool,
    timer: Mutex<Option<tokio::task::AbortHandle>>,
    login: OnceLock<Login>,
    activity: Mutex<Activity>,
    /// When the client connected (pg_stat_activity's backend_start).
    started: SystemTime,
    /// Its application_name, as its startup or its last statement left it.
    application: Mutex<String>,
}

/// Who connected, from where, to which database.
struct Login {
    user: String,
    host: String,
    db: String,
}

struct Activity {
    /// The statement running, while something holds it (Busy).
    query: Option<Arc<str>>,
    holds: usize,
    /// When the statement began, or the connection went idle.
    /// Wall-clock, as pg_stat_activity shows it: one taken from an Instant drifts from the
    /// connection's start (`started`) as the system clock is slewed.
    since: SystemTime,
    /// What the connection is in between statements: idle, idle in transaction, ...
    idle: &'static str,
}

/// pg_signal_backend's role.
const PG_SIGNAL_BACKEND: i64 = 4200;

/// What signalling a session came to.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Signaled {
    Done,
    Missing,
    /// The session is a superuser's, the caller not one.
    NoSuperuser,
    NoPermission,
}

impl Signaled {
    fn encode(self) -> &'static str {
        match self {
            Signaled::Done => "done",
            Signaled::Missing => "missing",
            Signaled::NoSuperuser => "nosuperuser",
            Signaled::NoPermission => "nopermission",
        }
    }

    fn decode(text: &str) -> Option<Self> {
        [
            Signaled::Done,
            Signaled::Missing,
            Signaled::NoSuperuser,
            Signaled::NoPermission,
        ]
        .into_iter()
        .find(|s| s.encode() == text)
    }

    /// Postgres's errors for a signal refused: pg_cancel_backend's, or with `terminate`
    /// pg_terminate_backend's.
    fn refusal(self, terminate: bool) -> Option<Refusal> {
        let (message, detail) = match (self, terminate) {
            (Signaled::NoSuperuser, false) => (
                "permission denied to cancel query",
                "Only roles with the SUPERUSER attribute may cancel queries of roles with the \
                 SUPERUSER attribute.",
            ),
            (Signaled::NoSuperuser, true) => (
                "permission denied to terminate process",
                "Only roles with the SUPERUSER attribute may terminate processes of roles with the \
                 SUPERUSER attribute.",
            ),
            (Signaled::NoPermission, false) => (
                "permission denied to cancel query",
                "Only roles with privileges of the role whose query is being canceled or with \
                 privileges of the \"pg_signal_backend\" role may cancel this query.",
            ),
            (Signaled::NoPermission, true) => (
                "permission denied to terminate process",
                "Only roles with privileges of the role whose process is being terminated or with \
                 privileges of the \"pg_signal_backend\" role may terminate this process.",
            ),
            _ => return None,
        };
        Some(Refusal::new("42501", message).detail(detail))
    }
}

/// pg_cancel_backend(pid) and pg_terminate_backend(pid [, timeout]), as Postgres 17's
/// signalfuncs.c answers them. A pid is a session's id (pg_backend_pid, SHOW PROCESSLIST), on any
/// aggregator.
pub fn functions(sessions: &Arc<Sessions>) -> Vec<ScalarUDF> {
    [false, true]
        .into_iter()
        .map(|terminate| {
            let arguments = if terminate { 2 } else { 1 };
            AsyncScalarUDF::new(Arc::new(SignalFunction {
                terminate,
                signature: Signature::one_of(
                    (1..=arguments).map(TypeSignature::Any).collect(),
                    Volatility::Volatile,
                ),
                sessions: sessions.clone(),
            }))
            .into_scalar_udf()
        })
        .collect()
}

#[derive(Debug)]
struct SignalFunction {
    terminate: bool,
    signature: Signature,
    sessions: Arc<Sessions>,
}

impl PartialEq for SignalFunction {
    fn eq(&self, other: &Self) -> bool {
        self.terminate == other.terminate && Arc::ptr_eq(&self.sessions, &other.sessions)
    }
}

impl Eq for SignalFunction {}

impl std::hash::Hash for SignalFunction {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.terminate.hash(state);
    }
}

impl std::fmt::Debug for Sessions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sessions")
            .field("aggregator", &self.aggregator)
            .finish()
    }
}

/// How often pg_terminate_backend looks whether the session it ended is gone, as Postgres does.
const TERMINATION_POLL: Duration = Duration::from_millis(100);

impl SignalFunction {
    fn function_name(&self) -> &'static str {
        if self.terminate {
            "pg_terminate_backend"
        } else {
            "pg_cancel_backend"
        }
    }

    /// One call: Some(answer), or None for a NULL argument (the functions are strict).
    async fn call(
        &self,
        pid: Option<i64>,
        timeout: Option<i64>,
        caller: i64,
    ) -> Result<Option<bool>> {
        let (Some(pid), Some(timeout)) = (pid, timeout) else {
            return Ok(None);
        };
        ensure!(
            timeout >= 0,
            Refusal::new("22003", "\"timeout\" must not be negative")
        );
        let signaled = match u64::try_from(pid) {
            Ok(id) => self.sessions.signal(id, self.terminate, caller).await?,
            Err(_) => Signaled::Missing,
        };
        if let Some(refusal) = signaled.refusal(self.terminate) {
            bail!(refusal);
        }
        if signaled == Signaled::Missing {
            crate::server::raise_warning(format!("PID {pid} is not a PostgreSQL backend process"));
            return Ok(Some(false));
        }
        if !self.terminate || timeout == 0 {
            return Ok(Some(true));
        }
        // pg_wait_until_termination.
        let deadline = Instant::now() + Duration::from_millis(timeout as u64);
        while self.sessions.exists(pid as u64).await? {
            if Instant::now() >= deadline {
                crate::server::raise_warning(format!(
                    "backend with PID {pid} did not terminate within {timeout} milliseconds"
                ));
                return Ok(Some(false));
            }
            tokio::time::sleep(TERMINATION_POLL).await;
        }
        Ok(Some(true))
    }
}

impl ScalarUDFImpl for SignalFunction {
    fn name(&self) -> &str {
        self.function_name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        Err(DataFusionError::Internal(format!(
            "{} runs as an async function",
            self.function_name()
        )))
    }
}

#[async_trait]
impl AsyncScalarUDFImpl for SignalFunction {
    async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let rows = args.number_rows;
        let numbers = |i: usize| -> DfResult<Vec<Option<i64>>> {
            let Some(arg) = args.args.get(i) else {
                // pg_terminate_backend's timeout defaults to 0.
                return Ok(vec![Some(0); rows]);
            };
            let array = cast(&arg.to_array(rows)?, &DataType::Int64)?;
            Ok(array.as_primitive::<Int64Type>().iter().collect())
        };
        let (pids, timeouts) = (numbers(0)?, numbers(1)?);
        let user = (args.config_options.extensions)
            .get::<crate::settings::SessionValues>()
            .and_then(|v| v.0.get(crate::settings::CURRENT_USER).cloned())
            .ok_or_else(|| DataFusionError::Internal("no session settings".to_owned()))?;
        let caller = crate::roles::current().role(&user).map_or(-1, |r| r.oid);
        let mut answers = Vec::with_capacity(rows);
        for (pid, timeout) in pids.into_iter().zip(timeouts) {
            let answer = self.call(pid, timeout, caller).await.map_err(|e| {
                match e.downcast::<Refusal>() {
                    Ok(refusal) => DataFusionError::External(Box::new(refusal)),
                    Err(e) => DataFusionError::External(e.into()),
                }
            })?;
            answers.push(answer);
        }
        Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(answers))))
    }
}

/// A row of SHOW PROCESSLIST, and of pg_stat_activity (sysrel.rs).
pub struct Process {
    pub id: i64,
    pub user: String,
    pub host: String,
    pub db: String,
    pub command: String,
    /// When the statement began, or the connection went idle: microseconds since the epoch.
    pub since: i64,
    /// When the client connected, as `since`.
    pub started: i64,
    pub application: String,
    pub state: String,
    pub info: Option<String>,
}

/// `time` in microseconds since the epoch.
fn micros(time: SystemTime) -> i64 {
    let since = (time.duration_since(SystemTime::UNIX_EPOCH)).unwrap_or_default();
    i64::try_from(since.as_micros()).unwrap_or(i64::MAX)
}

impl Sessions {
    pub fn new(aggregator: i64, meta: NodePool) -> Arc<Self> {
        Arc::new(Self {
            aggregator: aggregator as u64,
            next: AtomicU64::new(0),
            live: Mutex::new(Live::default()),
            meta,
            listening: AtomicBool::new(false),
            requests: AtomicU64::new(0),
            waiting: Mutex::new(HashMap::new()),
        })
    }

    /// Starts answering the other aggregators' requests.
    pub fn start(self: &Arc<Self>) {
        tokio::spawn(self.clone().listen_forever());
    }

    /// A session for a new connection, with an id no listed session has.
    pub fn open(&self) -> Arc<Session> {
        let live = self.live();
        let id = loop {
            let n = self.next.fetch_add(1, Ordering::Relaxed) % (PER_AGGREGATOR - 1) + 1;
            let id = self.aggregator * PER_AGGREGATOR + n;
            if !live.by_id.contains_key(&id) {
                break id;
            }
        };
        let now = SystemTime::now();
        Arc::new(Session {
            id,
            cancel: Arc::new(Notify::new()),
            terminate: Arc::new(Notify::new()),
            timed_out: AtomicBool::new(false),
            timer: Mutex::new(None),
            login: OnceLock::new(),
            activity: Mutex::new(Activity {
                query: None,
                holds: 0,
                since: now,
                idle: "idle",
            }),
            started: now,
            application: Mutex::default(),
        })
    }

    /// Lists `session` once its client has logged in, until the registration is dropped with the
    /// connection.
    pub fn register(
        self: &Arc<Self>,
        session: &Arc<Session>,
        key: (i32, Bytes),
        user: &str,
        host: &str,
        db: &str,
    ) -> Registration {
        let _ = session.login.set(Login {
            user: user.to_owned(),
            host: host.to_owned(),
            db: db.to_owned(),
        });
        let mut live = self.live();
        live.by_key.insert(key.clone(), session.id);
        live.by_id.insert(session.id, session.clone());
        Registration {
            sessions: self.clone(),
            id: session.id,
            key,
        }
    }

    /// KILL QUERY `id`, or with `connection` KILL CONNECTION `id`, on whichever aggregator has it.
    pub async fn kill(&self, id: u64, connection: bool, caller: i64) -> Result<()> {
        let signaled = self.signal(id, connection, caller).await?;
        ensure!(
            signaled != Signaled::Missing,
            Refusal::new(
                "42704",
                format!("no session {id}: SHOW PROCESSLIST lists the sessions")
            )
        );
        match signaled.refusal(connection) {
            Some(refusal) => Err(anyhow::anyhow!(refusal)),
            None => Ok(()),
        }
    }

    /// Cancels the statement of session `id`, or with `connection` ends the session too, if the
    /// role `caller` may: the aggregator that has the session decides, by its roles.
    async fn signal(&self, id: u64, connection: bool, caller: i64) -> Result<Signaled> {
        let owner = id / PER_AGGREGATOR;
        if owner == self.aggregator {
            return Ok(self.kill_here(id, connection, caller));
        }
        if !self.up().await?.contains(&owner) {
            // Its sessions ended with it.
            return Ok(Signaled::Missing);
        }
        let kind = if connection { "connection" } else { "query" };
        let to = BTreeSet::from([owner]);
        let (_, answers) = self
            .ask(
                |request| format!("kill {request} {id} {kind} {caller}"),
                &to,
            )
            .await?;
        Ok(answers
            .values()
            .find_map(|a| Signaled::decode(a))
            .unwrap_or(Signaled::Missing))
    }

    /// Whether session `id` is listed on any aggregator.
    async fn exists(&self, id: u64) -> Result<bool> {
        if id / PER_AGGREGATOR == self.aggregator {
            return Ok(self.live().by_id.contains_key(&id));
        }
        let list = self.list(false).await?;
        let ids = list
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .context("SHOW PROCESSLIST's Id")?;
        Ok(ids.iter().any(|i| i == Some(id as i64)))
    }

    /// SHOW [FULL] PROCESSLIST: the sessions of every aggregator, by id.
    pub async fn list(&self, full: bool) -> Result<RecordBatch> {
        let processes = self.processes().await?;
        let info = |p: &Process| match (&p.info, full) {
            (Some(info), false) => Some(info.chars().take(INFO_CHARS).collect()),
            (info, _) => info.clone(),
        };
        let now = micros(SystemTime::now());
        let columns: Vec<Arc<dyn datafusion::arrow::array::Array>> = vec![
            Arc::new(Int64Array::from_iter_values(processes.iter().map(|p| p.id))),
            Arc::new(StringArray::from_iter_values(
                processes.iter().map(|p| &p.user),
            )),
            Arc::new(StringArray::from_iter_values(
                processes.iter().map(|p| &p.host),
            )),
            Arc::new(StringArray::from_iter_values(
                processes.iter().map(|p| &p.db),
            )),
            Arc::new(StringArray::from_iter_values(
                processes.iter().map(|p| &p.command),
            )),
            Arc::new(Int64Array::from_iter_values(
                (processes.iter()).map(|p| (now - p.since).max(0) / 1_000_000),
            )),
            Arc::new(StringArray::from_iter_values(
                processes.iter().map(|p| &p.state),
            )),
            Arc::new(processes.iter().map(info).collect::<StringArray>()),
        ];
        Ok(RecordBatch::try_new(schema(), columns)?)
    }

    /// The sessions of every aggregator, by id.
    pub async fn processes(&self) -> Result<Vec<Process>> {
        let mut processes = self.here();
        let mut others = self.up().await?;
        others.remove(&self.aggregator);
        if !others.is_empty() {
            let (request, _) = self
                .ask(|request| format!("list {request}"), &others)
                .await?;
            let client = self.meta.get().await?;
            let rows = client
                .query(
                    "SELECT id, \"user\", host, db, command, since, started, application, \
                     state, info \
                     FROM strata_processes WHERE request = $1",
                    &[&request],
                )
                .await?;
            // Rows of an asker that gave up before reading them go a minute later.
            client
                .execute(
                    "DELETE FROM strata_processes \
                     WHERE request = $1 OR created < now() - interval '1 minute'",
                    &[&request],
                )
                .await?;
            processes.extend(rows.iter().map(|row| Process {
                id: row.get(0),
                user: row.get(1),
                host: row.get(2),
                db: row.get(3),
                command: row.get(4),
                since: row.get(5),
                started: row.get(6),
                application: row.get(7),
                state: row.get(8),
                info: row.get(9),
            }));
        }
        processes.sort_by_key(|p| p.id);
        Ok(processes)
    }

    /// The sessions of `user`, or all of them, on every aggregator, for a role's or the
    /// database's CONNECTION LIMIT (roles.rs).
    pub async fn count(&self, user: Option<&str>) -> Result<usize> {
        let list = self.list(false).await?;
        let users = list
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .context("SHOW PROCESSLIST's User")?;
        Ok(users
            .iter()
            .filter(|u| user.is_none_or(|user| *u == Some(user)))
            .count())
    }

    /// A role statement committed: this aggregator reads the roles again, and has every other
    /// one do so before the statement returns, so a role created here logs in anywhere at once.
    /// One that does not answer reads them when its control connection comes back (`listen`).
    pub async fn auth_changed(&self) {
        if let Err(e) = crate::roles::reload(&self.meta).await {
            warn!(error = format!("{e:#}"), "could not read the roles again");
        }
        let asked = async {
            let mut others = self.up().await?;
            others.remove(&self.aggregator);
            if !others.is_empty() {
                self.ask(|request| format!("auth {request}"), &others)
                    .await?;
            }
            anyhow::Ok(())
        };
        if let Err(e) = asked.await {
            warn!(
                error = format!("{e:#}"),
                "the other aggregators may see the roles as they were for a while"
            );
        }
    }

    /// Postgres's pg_signal_backend: a superuser's session only by a superuser; another's only by
    /// a role with the privileges of its login role, or of pg_signal_backend.
    fn kill_here(&self, id: u64, connection: bool, caller: i64) -> Signaled {
        let Some(session) = self.live().by_id.get(&id).cloned() else {
            return Signaled::Missing;
        };
        let auth = crate::roles::current();
        // A role dropped since it logged in: one only superusers and pg_signal_backend's signal.
        let target = (session.login.get())
            .and_then(|login| auth.role(&login.user))
            .map_or(-1, |r| r.oid);
        if auth.superuser(target) && !auth.superuser(caller) {
            return Signaled::NoSuperuser;
        }
        if !auth.has_privs_of_role(caller, target)
            && !auth.has_privs_of_role(caller, PG_SIGNAL_BACKEND)
        {
            return Signaled::NoPermission;
        }
        session.cancel.notify_waiters();
        if connection {
            // A permit: the connection closes as soon as its statement, cancelled or not, ends.
            session.terminate.notify_one();
        }
        Signaled::Done
    }

    fn here(&self) -> Vec<Process> {
        let live = self.live();
        live.by_id.values().filter_map(|s| s.process()).collect()
    }

    /// The aggregators whose control connection LISTENs on meta.
    async fn up(&self) -> Result<BTreeSet<u64>> {
        let rows = self
            .meta
            .get()
            .await?
            .query(
                &format!(
                    "SELECT application_name FROM pg_stat_activity \
                     WHERE starts_with(application_name, '{CONTROL_NAME}') \
                     AND query = 'LISTEN {CHANNEL}'"
                ),
                &[],
            )
            .await?;
        Ok(rows
            .iter()
            .filter_map(|row| {
                let name: String = row.get(0);
                name.strip_prefix(CONTROL_NAME)?.parse().ok()
            })
            .collect())
    }

    /// Sends the request `message` makes of its id, and returns the id and each answer of the
    /// aggregators in `to`.
    async fn ask(
        &self,
        message: impl FnOnce(&str) -> String,
        to: &BTreeSet<u64>,
    ) -> Result<(String, HashMap<u64, String>)> {
        ensure!(
            self.listening.load(Ordering::SeqCst),
            "this aggregator's control connection to meta is down; retry"
        );
        let request = format!(
            "{}.{}",
            self.aggregator,
            self.requests.fetch_add(1, Ordering::Relaxed)
        );
        let (sender, mut answers) = mpsc::unbounded_channel();
        let _waiting = Waiting::new(self, &request, sender);
        notify(&self.meta, &message(&request)).await?;
        let mut got = HashMap::new();
        let deadline = tokio::time::sleep(ANSWER_TIMEOUT);
        tokio::pin!(deadline);
        while got.len() < to.len() {
            tokio::select! {
                answer = answers.recv() => {
                    let answer = answer.context("the control connection to meta closed")?;
                    if let Some((from, body)) = answer.split_once(' ')
                        && let Ok(from) = from.parse()
                        && to.contains(&from)
                    {
                        got.insert(from, body.to_owned());
                    }
                }
                () = &mut deadline => {
                    let missing: Vec<_> = to.iter().filter(|a| !got.contains_key(a)).collect();
                    bail!("aggregators {missing:?} did not answer within {ANSWER_TIMEOUT:?}");
                }
            }
        }
        Ok((request, got))
    }

    /// Keeps a connection to meta LISTENing for requests, and connects again when it is lost.
    async fn listen_forever(self: Arc<Self>) {
        loop {
            let e = self.listen().await;
            self.listening.store(false, Ordering::SeqCst);
            warn!(
                error = format!("{e:#}"),
                "control connection to meta lost; connecting again"
            );
            tokio::time::sleep(RELISTEN_DELAY).await;
        }
    }

    /// Runs until the control connection is lost.
    async fn listen(self: &Arc<Self>) -> anyhow::Error {
        let listened = async {
            let name = format!("{CONTROL_NAME}{}", self.aggregator);
            let (client, mut connection) = self.meta.connect_named(&name).await?;
            // Notifications come through the Connection, which tokio-postgres leaves to its owner
            // to poll.
            let (sender, mut payloads) = mpsc::unbounded_channel();
            let polled = tokio::spawn(async move {
                while let Some(message) = poll_fn(|cx| connection.poll_message(cx)).await {
                    if let AsyncMessage::Notification(n) = message?
                        && sender.send(n.payload().to_owned()).is_err()
                    {
                        break;
                    }
                }
                anyhow::Ok(())
            });
            client.batch_execute(&format!("LISTEN {CHANNEL}")).await?;
            // Role changes notified while this connection was down went unheard.
            crate::roles::reload(&self.meta).await?;
            self.listening.store(true, Ordering::SeqCst);
            info!("listening on meta for KILL and SHOW PROCESSLIST of other aggregators");
            while let Some(payload) = payloads.recv().await {
                self.received(&payload);
            }
            polled.await??;
            anyhow::Ok(())
        };
        match listened.await {
            Ok(()) => anyhow::anyhow!("the control connection closed"),
            Err(e) => e,
        }
    }

    /// A payload on the channel: a request of another aggregator, or an answer to one of ours.
    fn received(self: &Arc<Self>, payload: &str) {
        let words: Vec<&str> = payload.splitn(3, ' ').collect();
        match words[..] {
            ["answer", request, body] => {
                if let Some(waiting) = self.waiting().get(request) {
                    let _ = waiting.send(body.to_owned());
                }
            }
            ["kill", request, rest] => {
                let parsed = match rest.split(' ').collect::<Vec<_>>()[..] {
                    [id, kind, caller] => id
                        .parse::<u64>()
                        .ok()
                        .zip(caller.parse::<i64>().ok())
                        .map(|(id, caller)| (id, kind, caller)),
                    _ => None,
                };
                let Some((id, kind, caller)) = parsed else {
                    return warn!(payload, "malformed control request");
                };
                if id / PER_AGGREGATOR == self.aggregator {
                    let signaled = self.kill_here(id, kind == "connection", caller).encode();
                    let answer = format!("answer {request} {} {signaled}", self.aggregator);
                    let meta = self.meta.clone();
                    tokio::spawn(async move {
                        if let Err(e) = notify(&meta, &answer).await {
                            warn!(error = format!("{e:#}"), "could not answer a KILL");
                        }
                    });
                }
            }
            ["list", request] => {
                // Each aggregator lists its own sessions; the asker reads them from meta.
                if !request.starts_with(&format!("{}.", self.aggregator)) {
                    let (sessions, request) = (self.clone(), request.to_owned());
                    tokio::spawn(async move {
                        if let Err(e) = sessions.publish(&request).await {
                            warn!(
                                error = format!("{e:#}"),
                                "could not answer a SHOW PROCESSLIST"
                            );
                        }
                    });
                }
            }
            ["auth", request] => {
                if !request.starts_with(&format!("{}.", self.aggregator)) {
                    let (meta, request) = (self.meta.clone(), request.to_owned());
                    let answer = format!("answer {request} {} reloaded", self.aggregator);
                    tokio::spawn(async move {
                        let reloaded = async {
                            crate::roles::reload(&meta).await?;
                            notify(&meta, &answer).await
                        };
                        if let Err(e) = reloaded.await {
                            warn!(error = format!("{e:#}"), "could not read the roles again");
                        }
                    });
                }
            }
            _ => warn!(payload, "malformed control request"),
        }
    }

    /// Writes this aggregator's sessions to meta for the list request `request`, and answers. The
    /// NOTIFY goes out when the INSERT commits, so the asker reads every row.
    async fn publish(&self, request: &str) -> Result<()> {
        let processes = self.here();
        let column = |f: fn(&Process) -> &String| -> Vec<&str> {
            processes.iter().map(|p| f(p).as_str()).collect()
        };
        let ids: Vec<i64> = processes.iter().map(|p| p.id).collect();
        let since: Vec<i64> = processes.iter().map(|p| p.since).collect();
        let started: Vec<i64> = processes.iter().map(|p| p.started).collect();
        let infos: Vec<Option<&str>> = processes.iter().map(|p| p.info.as_deref()).collect();
        let mut client = self.meta.get().await?;
        let tx = client.transaction().await?;
        tx.execute(
            "INSERT INTO strata_processes \
             (request, id, \"user\", host, db, command, since, started, application, state, \
             info) \
             SELECT $1, * FROM unnest($2::bigint[], $3::text[], $4::text[], $5::text[], \
             $6::text[], $7::bigint[], $8::bigint[], $9::text[], $10::text[], $11::text[])",
            &[
                &request,
                &ids,
                &column(|p| &p.user),
                &column(|p| &p.host),
                &column(|p| &p.db),
                &column(|p| &p.command),
                &since,
                &started,
                &column(|p| &p.application),
                &column(|p| &p.state),
                &infos,
            ],
        )
        .await?;
        let answer = format!("answer {request} {} listed", self.aggregator);
        tx.execute("SELECT pg_notify($1, $2)", &[&CHANNEL, &answer])
            .await?;
        tx.commit().await?;
        Ok(())
    }

    fn live(&self) -> MutexGuard<'_, Live> {
        self.live.lock().expect("sessions are never poisoned")
    }

    fn waiting(&self) -> MutexGuard<'_, HashMap<String, mpsc::UnboundedSender<String>>> {
        self.waiting.lock().expect("waiting is never poisoned")
    }
}

async fn notify(meta: &NodePool, payload: &str) -> Result<()> {
    meta.get()
        .await?
        .execute("SELECT pg_notify($1, $2)", &[&CHANNEL, &payload])
        .await?;
    Ok(())
}

/// The columns of SHOW PROCESSLIST, MySQL's.
pub fn schema() -> SchemaRef {
    let text = |name| Field::new(name, DataType::Utf8, false);
    Arc::new(Schema::new(vec![
        Field::new("Id", DataType::Int64, false),
        text("User"),
        text("Host"),
        text("db"),
        text("Command"),
        Field::new("Time", DataType::Int64, false),
        text("State"),
        Field::new("Info", DataType::Utf8, true),
    ]))
}

/// A request of this aggregator, waiting for its answers.
struct Waiting<'a> {
    sessions: &'a Sessions,
    request: String,
}

impl<'a> Waiting<'a> {
    fn new(sessions: &'a Sessions, request: &str, sender: mpsc::UnboundedSender<String>) -> Self {
        sessions.waiting().insert(request.to_owned(), sender);
        Self {
            sessions,
            request: request.to_owned(),
        }
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.sessions.waiting().remove(&self.request);
    }
}

#[async_trait]
impl CancelHandler for Sessions {
    async fn on_cancel_request(&self, request: CancelRequest) {
        let key = (request.pid, request.secret_key.to_bytes());
        let live = self.live();
        if let Some(session) = live.by_key.get(&key).and_then(|id| live.by_id.get(id)) {
            // Wakes the statement running now, if there is one: a cancel never carries over to
            // the connection's next statement, as in Postgres.
            session.cancel.notify_waiters();
        }
    }
}

/// Keeps a session listed while its connection is open.
pub struct Registration {
    sessions: Arc<Sessions>,
    id: u64,
    key: (i32, Bytes),
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut live = self.sessions.live();
        live.by_id.remove(&self.id);
        live.by_key.remove(&self.key);
    }
}

impl Session {
    /// Shows `query` running until the returned Busy, and every hold taken meanwhile, is dropped.
    pub fn busy(self: &Arc<Self>, query: &str) -> Busy {
        let mut activity = self.activity();
        activity.query = Some(query.into());
        activity.holds += 1;
        activity.since = SystemTime::now();
        Busy(self.clone())
    }

    /// The query string running, as Busy shows it.
    pub fn query(&self) -> Option<Arc<str>> {
        self.activity().query.clone()
    }

    /// Keeps the running statement shown after it returned: its rows are still being sent, or a
    /// COPY's data is still coming.
    pub fn hold(self: &Arc<Self>) -> Busy {
        self.activity().holds += 1;
        Busy(self.clone())
    }

    /// Starts the statement_timeout of a statement beginning now (Postgres times each statement of
    /// a string): when it passes, the statement is cancelled as by a cancel request. Its rows
    /// count too: the timer stops when the statement's last hold goes.
    pub fn time(self: &Arc<Self>, timeout: Option<Duration>) {
        let mut timer = self.timer.lock().expect("the timer is never poisoned");
        if let Some(running) = timer.take() {
            running.abort();
        }
        self.timed_out.store(false, Ordering::SeqCst);
        let Some(timeout) = timeout else {
            return;
        };
        let session = Arc::downgrade(self);
        let task = tokio::spawn(async move {
            tokio::time::sleep(timeout).await;
            let Some(session) = session.upgrade() else {
                return;
            };
            session.timed_out.store(true, Ordering::SeqCst);
            // notify_waiters wakes only what waits now: a statement between two waits (planning,
            // a leaf round trip without a cancel arm) is woken at its next one.
            while session.activity().holds > 0 {
                session.cancel.notify_waiters();
                tokio::time::sleep(TIMEOUT_REPEAT).await;
            }
        });
        *timer = Some(task.abort_handle());
    }

    /// Whether the last statement was cancelled by its statement_timeout.
    pub fn timed_out(&self) -> bool {
        self.timed_out.load(Ordering::SeqCst)
    }

    /// What the connection is in between statements, once the running one ends.
    pub fn idle_in(&self, state: &'static str) {
        self.activity().idle = state;
    }

    /// The connection's application_name is `name` now.
    pub fn name_application(&self, name: &str) {
        let mut application = self.application();
        if *application != name {
            name.clone_into(&mut application);
        }
    }

    fn application(&self) -> MutexGuard<'_, String> {
        self.application
            .lock()
            .expect("the application name is never poisoned")
    }

    fn process(&self) -> Option<Process> {
        let login = self.login.get()?;
        let activity = self.activity();
        let (command, state) = match activity.query {
            Some(_) => ("Query", "active"),
            None => ("Sleep", activity.idle),
        };
        Some(Process {
            id: self.id as i64,
            user: login.user.clone(),
            host: login.host.clone(),
            db: login.db.clone(),
            command: command.to_owned(),
            since: micros(activity.since),
            started: micros(self.started),
            application: self.application().clone(),
            state: state.to_owned(),
            info: activity.query.as_deref().map(str::to_owned),
        })
    }

    fn activity(&self) -> MutexGuard<'_, Activity> {
        self.activity.lock().expect("activity is never poisoned")
    }
}

/// Shows the session's statement running while it lasts.
pub struct Busy(Arc<Session>);

impl Busy {
    pub fn timed_out(&self) -> bool {
        self.0.timed_out()
    }
}

impl Drop for Busy {
    fn drop(&mut self) {
        let mut activity = self.0.activity();
        activity.holds -= 1;
        if activity.holds == 0 {
            activity.query = None;
            activity.since = SystemTime::now();
            if let Some(timer) = self
                .0
                .timer
                .lock()
                .expect("the timer is never poisoned")
                .take()
            {
                timer.abort();
            }
        }
    }
}
