//! Session parameters: SET, SHOW and RESET (design.md D22, D60). Those strata keeps per connection
//! (application_name, extra_float_digits, TimeZone, DateStyle, IntervalStyle, statement_timeout,
//! pgvector's and custom ones) behave as in Postgres, a block's changes rolling back with it. What
//! strata does not implement (search_path, the isolation level, ...) is fixed: SET accepts the value
//! strata has and refuses any other.

use std::any::Any;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, LazyLock, OnceLock};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use datafusion::arrow::array::{Array, ArrayRef, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::cast::{as_boolean_array, as_string_array};
use datafusion::common::config::ConfigOptions;
use datafusion::common::config::{ConfigEntry, ConfigExtension, ExtensionOptions};
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    TypeSignature, Volatility,
};
use datafusion::sql::sqlparser::ast::{
    ContextModifier, Expr, Ident, ObjectName, Reset, Set, Statement, TransactionAccessMode,
    TransactionIsolationLevel, TransactionMode, Value,
};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;
use pgwire::api::auth::DefaultServerParameterProvider;
use pgwire::types::format::FormatOptions;

use crate::server::Refusal;

/// A parameter strata does not let a client change, and whether a value means what it holds.
struct Fixed {
    /// As SHOW names its column.
    name: &'static str,
    value: String,
    /// None: read-only in Postgres too.
    accepts: Option<fn(&str) -> bool>,
}

/// The values pgwire reports when a client connects (server_version, TimeZone, ...), so SHOW
/// agrees with them.
static FIXED: LazyLock<Vec<Fixed>> = LazyLock::new(|| {
    let server = DefaultServerParameterProvider::default();
    let fixed = |name, value: &str, accepts| Fixed {
        name,
        value: value.to_owned(),
        accepts,
    };
    let off: fn(&str) -> bool = |v| matches!(v, "off" | "false" | "no" | "0");
    let repeatable_read: fn(&str) -> bool = |v| v == "repeatableread";
    vec![
        fixed("server_version", &server.server_version, None),
        fixed(
            "server_version_num",
            &version_num(&server.server_version),
            None,
        ),
        fixed("server_encoding", &server.server_encoding, None),
        fixed("integer_datetimes", on_off(server.integer_datetimes), None),
        fixed("in_hot_standby", on_off(server.in_hot_standby), None),
        fixed("max_identifier_length", "63", None),
        fixed(
            "standard_conforming_strings",
            "on",
            Some(|v| matches!(v, "on" | "true" | "yes" | "1")),
        ),
        // Every table is in public.
        fixed(
            "search_path",
            &server.search_path,
            Some(|v| {
                v.split(',')
                    .all(|s| matches!(s, "public" | "$user" | "pg_catalog"))
                    && v.split(',').any(|s| s == "public")
            }),
        ),
        // Postgres's REPEATABLE READ: a block reads one snapshot across the leaves and fails a
        // write that conflicts with 40001 (D13, D25); a statement outside a block is a transaction
        // of its own. Saying READ COMMITTED would promise a block fresh rows at every statement
        // and no 40001.
        fixed(
            "transaction_isolation",
            "repeatable read",
            Some(repeatable_read),
        ),
        fixed(
            "default_transaction_isolation",
            "repeatable read",
            Some(repeatable_read),
        ),
        fixed("transaction_read_only", "off", Some(off)),
        fixed("default_transaction_read_only", "off", Some(off)),
        fixed(
            "lock_timeout",
            &show_ms(timeouts().lock),
            Some(|v| ms(v) == Some(timeouts().lock.as_millis())),
        ),
        fixed(
            "idle_in_transaction_session_timeout",
            &show_ms(timeouts().idle_in_transaction),
            Some(|v| ms(v) == Some(timeouts().idle_in_transaction.as_millis())),
        ),
    ]
});

/// What the aggregator bounds for every session, as SingleStore does with lock_wait_timeout and
/// multi_statement_xact_idle_timeout, and Postgres does not by default. Zero waits forever.
#[derive(Clone, Copy, Debug)]
pub struct Timeouts {
    /// A client statement's wait for a lock on a leaf (Postgres' lock_timeout): a block left
    /// open by a client holds its row locks, and without it the next writer of those rows waits
    /// for as long as the block stays open.
    pub lock: Duration,
    /// A transaction block's wait for the client's next statement (Postgres'
    /// idle_in_transaction_session_timeout): the block holds a connection on every leaf, and
    /// its locks.
    pub idle_in_transaction: Duration,
}

impl Default for Timeouts {
    /// SingleStore's defaults.
    fn default() -> Self {
        Self {
            lock: Duration::from_secs(30),
            idle_in_transaction: Duration::from_secs(300),
        }
    }
}

static TIMEOUTS: OnceLock<Timeouts> = OnceLock::new();

/// Before the aggregator serves anyone: SHOW and SET read them from then on.
pub fn set_timeouts(timeouts: Timeouts) -> Result<()> {
    TIMEOUTS
        .set(timeouts)
        .map_err(|_| anyhow!("the timeouts were read before they were set"))
}

pub fn timeouts() -> Timeouts {
    *TIMEOUTS.get_or_init(Timeouts::default)
}

/// As Postgres shows a time it keeps in milliseconds: in the largest unit that holds it whole.
fn show_ms(d: Duration) -> String {
    let ms = d.as_millis();
    if ms == 0 {
        return "0".to_owned();
    }
    for (unit, size) in [
        ("d", 86_400_000),
        ("h", 3_600_000),
        ("min", 60_000),
        ("s", 1_000),
    ] {
        if ms.is_multiple_of(size) {
            return format!("{}{unit}", ms / size);
        }
    }
    format!("{ms}ms")
}

/// A SET value of a time in milliseconds, normalized: `30s`, `30000`, `30000ms`.
fn ms(value: &str) -> Option<u128> {
    let digits = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    let n: u128 = value[..digits].parse().ok()?;
    let size = match &value[digits..] {
        "" | "ms" => 1,
        "s" => 1_000,
        "min" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => return None,
    };
    Some(n * size)
}

fn on_off(value: bool) -> &'static str {
    if value { "on" } else { "off" }
}

/// `16.6-pgwire-0.40.7` → `160006`, as Postgres spells its version for comparison.
fn version_num(version: &str) -> String {
    let mut parts = version
        .split(|c: char| !c.is_ascii_digit())
        .map(|p| p.parse::<u32>().unwrap_or(0));
    let major = parts.next().unwrap_or(0);
    let minor = parts.next().unwrap_or(0);
    (major * 10_000 + minor).to_string()
}

const APPLICATION_NAME: &str = "application_name";
/// session_user: the role the client connected as, or SET SESSION AUTHORIZATION's (roles.rs).
const SESSION_AUTHORIZATION: &str = "session_authorization";
/// SET ROLE's role, `none` without one: current_user is it, or else session_user.
const ROLE: &str = "role";
/// Whether current_user is a superuser.
const IS_SUPERUSER: &str = "is_superuser";
/// current_user, in a statement's SessionValues only (`snapshot`).
pub(crate) const CURRENT_USER: &str = "strata.current_user";
/// What SET, RESET and set_config() change only as roles.rs checks it, and RESET ALL and SHOW ALL
/// leave out, as Postgres does.
const IDENTITY: [&str; 3] = [SESSION_AUTHORIZATION, ROLE, IS_SUPERUSER];
/// What CONNECTION_ID() and pg_backend_pid() answer, in a statement's SessionValues only: no SET
/// reaches them.
const CONNECTION_ID: &str = "strata.connection_id";
const BACKEND_PID: &str = "strata.backend_pid";
/// What inet_client_addr() and the others answer, likewise; none of a connection without a TCP
/// socket, whose calls are NULL, as Postgres's of a Unix socket.
const CLIENT_ADDR: &str = "strata.client_addr";
const CLIENT_PORT: &str = "strata.client_port";
const SERVER_ADDR: &str = "strata.server_addr";
const SERVER_PORT: &str = "strata.server_port";
/// What pg_client_encoding() answers, in a statement's SessionValues only: the encoding's name,
/// where client_encoding may be `UNICODE`.
const CLIENT_ENCODING_NAME: &str = "strata.client_encoding";
/// Kept per session (timezone.rs, D61).
const TIME_ZONE: &str = "TimeZone";
const EXTRA_FLOAT_DIGITS: &str = "extra_float_digits";
/// Kept per session; the aggregator cancels a statement that runs longer (sessions.rs, time).
const STATEMENT_TIMEOUT: &str = "statement_timeout";
/// Kept per session: how rows and text casts write dates, times and intervals, and how the leaves
/// read them (D61).
const DATE_STYLE: &str = "DateStyle";
const INTERVAL_STYLE: &str = "IntervalStyle";
/// Kept per session: whether xml_in takes content or a document only (xml.rs).
const XML_OPTION: &str = "xmloption";
/// Kept per session: the configuration of to_tsvector and the others called without one, which
/// the plan writes into each call (tsfns.rs), the leaves' and the workers' too.
const TEXT_SEARCH_CONFIG: &str = "default_text_search_config";
/// Kept per session: what the client's text is converted from and rows, messages and COPY's
/// data to (conversion::Client); the server's encoding is UTF8.
const CLIENT_ENCODING: &str = "client_encoding";
/// Postgres's defaults.
const DEFAULT_DATE_STYLE: &str = "ISO, MDY";
const DEFAULT_XML_OPTION: &str = "content";
/// initdb's postgresql.conf of an English locale (the leaves' and meta's).
const DEFAULT_TEXT_SEARCH_CONFIG: &str = "pg_catalog.english";
/// Postgres's own default, which initdb's postgresql.conf overrides with the locale's.
const BOOT_TEXT_SEARCH_CONFIG: &str = "pg_catalog.simple";
const DEFAULT_INTERVAL_STYLE: &str = "postgres";

/// pgvector's parameters and their defaults (pgvector 0.8.1): kept per connection and set on the
/// leaves for its reads (`LeafSettings`, design.md D48).
const PGVECTOR: [(&str, &str); 7] = [
    ("hnsw.ef_search", "40"),
    ("hnsw.iterative_scan", "off"),
    ("hnsw.max_scan_tuples", "20000"),
    ("hnsw.scan_mem_multiplier", "1"),
    ("ivfflat.iterative_scan", "off"),
    ("ivfflat.max_probes", "32768"),
    ("ivfflat.probes", "1"),
];

/// The value pgvector takes for `name`, as SHOW gives it; its error otherwise.
fn pgvector_value(name: &str, value: &str) -> Result<String> {
    let invalid = || {
        anyhow!(Refusal::new(
            "22023",
            format!("invalid value for parameter \"{name}\": \"{value}\""),
        ))
    };
    let enumerated = |values: &[&str]| {
        let value = value.to_ascii_lowercase();
        values
            .contains(&value.as_str())
            .then_some(value)
            .ok_or_else(invalid)
    };
    let (min, max, integer) = match name {
        "hnsw.iterative_scan" => return enumerated(&["off", "relaxed_order", "strict_order"]),
        "ivfflat.iterative_scan" => return enumerated(&["off", "relaxed_order"]),
        "hnsw.ef_search" => (1.0, 1000.0, true),
        "hnsw.max_scan_tuples" => (1.0, f64::from(i32::MAX), true),
        "hnsw.scan_mem_multiplier" => (1.0, 1000.0, false),
        _ => (1.0, 32768.0, true),
    };
    let number: f64 = value.trim().parse().map_err(|_| invalid())?;
    // Postgres rounds a fraction given for an integer parameter.
    let number = if integer { number.round() } else { number };
    ensure!(
        (min..=max).contains(&number),
        Refusal::new(
            "22023",
            format!("{value} is outside the valid range for parameter \"{name}\" ({min} .. {max})"),
        )
    );
    Ok(number.to_string())
}

/// The pgvector parameters a statement's leaf reads set for their transaction: none until the
/// connection sets one, then every one, so that the leaf transactions of a block, where a value
/// set lasts to its end, also see one set back.
#[derive(Clone, Debug, Default)]
pub struct LeafSettings(pub Vec<(&'static str, String)>);

impl LeafSettings {
    /// The value the leaves have of pgvector parameter `name`.
    pub fn get(&self, name: &str) -> &str {
        let set = self
            .0
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, v)| v.as_str());
        set.or_else(|| PGVECTOR.iter().find(|(n, _)| *n == name).map(|(_, v)| *v))
            .expect("a pgvector parameter")
    }

    /// The statement that sets them, if any.
    pub fn sql(&self) -> Option<String> {
        if self.0.is_empty() {
            return None;
        }
        let calls: Vec<String> = self
            .0
            .iter()
            .map(|(name, value)| format!("set_config('{name}', '{value}', true)"))
            .collect();
        Some(format!("SELECT {}", calls.join(", ")))
    }
}

/// Postgres's GUC_REPORT parameters among those a session changes: as Postgres does, a change
/// reaches the client as ParameterStatus before ReadyForQuery (pgjdbc's getClientInfo reads it).
const REPORTED: &[&str] = &[
    APPLICATION_NAME,
    CLIENT_ENCODING,
    TIME_ZONE,
    DATE_STYLE,
    INTERVAL_STYLE,
    SESSION_AUTHORIZATION,
    IS_SUPERUSER,
];

/// Startup parameters that are no settings: the role, the database, and the `options` string,
/// whose `-c name=value` are (Settings::new).
const NOT_SETTINGS: &[&str] = &["user", "database", "options", "replication"];

/// The prefixes pgvector reserves: a name under them it does not define is an error, as in
/// Postgres with pgvector loaded, rather than a custom parameter.
const RESERVED: &[&str] = &["hnsw", "ivfflat"];

/// Postgres's GUC_LIST_INPUT parameters (guc_tables.c): SET of any other takes one value
/// (flatten_set_variable_args), an unknown one's included.
const LIST_INPUT: &[&str] = &[
    DATE_STYLE,
    "search_path",
    "temp_tablespaces",
    "session_preload_libraries",
    "shared_preload_libraries",
    "local_preload_libraries",
    "log_destination",
    "unix_socket_directories",
    "wal_consistency_checking",
    "debug_io_direct",
    "createrole_self_grant",
    "restrict_nonsystem_relation_kind",
];

type Values = HashMap<String, String>;

/// The parameters one connection keeps. As in Postgres, a block's SET and RESET roll back with it
/// and with ROLLBACK TO, and SET LOCAL lasts to the block's end (D60).
#[derive(Debug)]
pub struct Settings {
    /// What the client gave when it connected; RESET goes back to it. A custom parameter joins
    /// with '' once set: Postgres keeps its placeholder after a rollback.
    startup: Values,
    /// What statements read.
    current: Values,
    /// What lasts past the block: SET's values, not SET LOCAL's. Outside a block, `current`.
    session: Values,
    /// `session` when the block began, once a statement in it changed something.
    begun: Option<Values>,
    /// (current, session) at each of the block's savepoints, as the block numbers them.
    savepoints: Vec<(Values, Values)>,
    /// The values of REPORTED the client was told last.
    reported: Values,
    /// Whether a pgvector parameter was ever set or reset (`LeafSettings`).
    pgvector: bool,
    /// The connection's SHOW PROCESSLIST id and its cancel key's process id.
    ids: (u64, i32),
    /// The client's and the aggregator's addresses, once the client logged in.
    ends: Option<(SocketAddr, SocketAddr)>,
    /// The role the client logged in as, which SET SESSION AUTHORIZATION DEFAULT goes back to.
    login: String,
    /// What pg_settings shows of the values besides the current ones.
    origins: Arc<Origins>,
}

/// pg_settings's boot_val and reset_val of the parameters a connection keeps, and the source of
/// each value not SET since it connected, by name in lower case.
#[derive(Clone, Debug, Default)]
pub struct Origins {
    boot: Values,
    reset: Values,
    /// `user` of a role's ALTER ROLE … SET, `client` of the client's; none of a default.
    sources: HashMap<String, &'static str>,
}

impl Settings {
    /// A session with the parameters the client connected with, which, as in Postgres, are
    /// SET's to take: one strata cannot take fails the connection. `defaults`: those of the
    /// role's ALTER ROLE … SET, weakest first, which the client's override; `superuser`: whether
    /// the role is one.
    pub fn new(
        startup: &HashMap<String, String>,
        defaults: &[(String, String)],
        superuser: bool,
    ) -> Result<Self> {
        let user = startup.get("user").map(String::as_str).unwrap_or_default();
        let initial: Values = [
            (SESSION_AUTHORIZATION, user),
            (ROLE, "none"),
            (IS_SUPERUSER, on_off(superuser)),
            (APPLICATION_NAME, ""),
            (CLIENT_ENCODING, "UTF8"),
            (EXTRA_FLOAT_DIGITS, "1"),
            (TIME_ZONE, crate::timezone::UTC),
            (STATEMENT_TIMEOUT, "0"),
            (DATE_STYLE, DEFAULT_DATE_STYLE),
            (INTERVAL_STYLE, DEFAULT_INTERVAL_STYLE),
            (XML_OPTION, DEFAULT_XML_OPTION),
            (TEXT_SEARCH_CONFIG, DEFAULT_TEXT_SEARCH_CONFIG),
        ]
        .into_iter()
        .chain(PGVECTOR)
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect();
        let mut boot = initial.clone();
        // What Postgres starts with, before a session takes its database's encoding.
        boot.insert(CLIENT_ENCODING.to_owned(), "SQL_ASCII".to_owned());
        boot.insert(
            TEXT_SEARCH_CONFIG.to_owned(),
            BOOT_TEXT_SEARCH_CONFIG.to_owned(),
        );
        let mut settings = Self {
            current: initial.clone(),
            session: initial.clone(),
            begun: None,
            savepoints: Vec::new(),
            reported: Values::new(),
            startup: initial,
            pgvector: false,
            ids: (0, 0),
            ends: None,
            login: user.to_owned(),
            origins: Arc::default(),
        };
        // pg_settings.source: the last that gave a parameter its value, by name. initdb writes
        // DateStyle and default_text_search_config into postgresql.conf.
        let mut sources: HashMap<String, &'static str> = [DATE_STYLE, TEXT_SEARCH_CONFIG]
            .map(|name| (name.to_ascii_lowercase(), "configuration file"))
            .into();
        // Checked when ALTER ROLE stored them; one a later strata refuses is left out, as Postgres
        // warns of one and goes on.
        for (name, value) in defaults {
            let name = name.to_ascii_lowercase();
            match settings.assign(&name, Some(value), false, false) {
                Ok(_) => _ = sources.insert(name, "user"),
                Err(e) => tracing::warn!(name, value, "a role's setting left out: {e:#}"),
            }
        }
        let options = startup.get("options").map(String::as_str).unwrap_or("");
        // As Postgres's process_startup_options: the options' settings, then the startup
        // packet's own, which win.
        let given = command_line(options)?.into_iter().chain(
            startup
                .iter()
                .filter(|(name, _)| {
                    !NOT_SETTINGS.contains(&name.as_str()) && !name.starts_with("_pq_.")
                })
                .map(|(name, value)| (name.clone(), value.clone())),
        );
        for (name, value) in given {
            let name = name.to_ascii_lowercase();
            // As Postgres, which checks the conversion only as it starts using the encoding.
            if name == CLIENT_ENCODING
                && let Some(encoding) = crate::copy::encoding(&value)
                && crate::conversion::Client::of(encoding).is_none()
            {
                bail!(Refusal::new(
                    "0A000",
                    format!("conversion between {encoding} and UTF8 is not supported")
                ));
            }
            settings.assign(&name, Some(&value), false, false)?;
            sources.insert(name, "client");
        }
        settings.startup.clone_from(&settings.current);
        let lower = |values: &Values| -> Values {
            (values.iter())
                .map(|(name, value)| (name.to_ascii_lowercase(), value.clone()))
                .collect()
        };
        settings.origins = Arc::new(Origins {
            boot: lower(&boot),
            reset: lower(&settings.startup),
            sources,
        });
        // What pgwire reported when the client connected (DefaultServerParameterProvider).
        settings.reported = REPORTED
            .iter()
            .map(|name| (name.to_string(), defaults_reported(name, startup)))
            .collect();
        Ok(settings)
    }

    /// The connection's SHOW PROCESSLIST id, its cancel key's process id, and the client's and
    /// the aggregator's ends of its TCP socket.
    pub fn identify(
        &mut self,
        connection_id: u64,
        backend_pid: i32,
        client: SocketAddr,
        server: Option<SocketAddr>,
    ) {
        self.ids = (connection_id, backend_pid);
        self.ends = server.map(|server| (client, server));
    }

    /// The role the client logged in as.
    pub fn login(&self) -> &str {
        &self.login
    }

    pub fn session_user(&self) -> &str {
        &self.current[SESSION_AUTHORIZATION]
    }

    pub fn current_user(&self) -> &str {
        match self.current[ROLE].as_str() {
            "none" => self.session_user(),
            role => role,
        }
    }

    /// SET SESSION AUTHORIZATION (`session` Some) or SET ROLE, as roles.rs allowed it: the role
    /// (`none`) and whether current_user is now a superuser. Rolls back as SET does; returns true
    /// for LOCAL outside a block, which Postgres warns of and does not apply.
    pub fn set_identity(
        &mut self,
        session: Option<&str>,
        role: &str,
        superuser: bool,
        local: bool,
        block: bool,
    ) -> bool {
        if local && !block {
            return true;
        }
        if let Some(session) = session {
            self.write(
                SESSION_AUTHORIZATION.to_owned(),
                session.to_owned(),
                local,
                block,
            );
        }
        self.write(ROLE.to_owned(), role.to_owned(), local, block);
        self.write(
            IS_SUPERUSER.to_owned(),
            on_off(superuser).to_owned(),
            local,
            block,
        );
        false
    }

    /// How long a statement may run; None: as long as it takes.
    pub fn statement_timeout(&self) -> Option<Duration> {
        let ms = ms(&self.current[STATEMENT_TIMEOUT])?;
        (ms > 0).then(|| Duration::from_millis(ms as u64))
    }

    /// How rows are written: None when as pgwire writes them by default, in UTC and ISO, floats
    /// in their shortest digits.
    pub fn format_options(&self) -> Option<FormatOptions> {
        let zone = self.zone();
        let (date, interval) = (&self.current[DATE_STYLE], &self.current[INTERVAL_STYLE]);
        let digits = float_digits(&self.current[EXTRA_FLOAT_DIGITS]);
        let encoding = self.client_encoding();
        // ISO writes the same whatever the field order.
        if crate::timezone::is_utc(&zone)
            && date.starts_with("ISO,")
            && interval == DEFAULT_INTERVAL_STYLE
            && digits == 1
            && encoding.is_utf8()
        {
            return None;
        }
        let mut options = FormatOptions::default();
        options.time_zone = zone;
        options.date_style.clone_from(date);
        options.interval_style.clone_from(interval);
        options.extra_float_digits = digits;
        encoding.name().clone_into(&mut options.client_encoding);
        Some(options)
    }

    /// The session's client_encoding.
    pub fn client_encoding(&self) -> crate::conversion::Client {
        crate::copy::encoding(&self.current[CLIENT_ENCODING])
            .and_then(crate::conversion::Client::of)
            .expect("SET takes only a client encoding")
    }

    /// The session's TimeZone.
    pub fn zone(&self) -> String {
        self.current[TIME_ZONE].clone()
    }

    /// The settings plans depend on: the zone (D61) and the styles a cast reads text in, DateStyle's
    /// field order and IntervalStyle (D93). None in UTC with the default styles, which most
    /// sessions' plans share.
    pub fn plan_settings(&self) -> Option<String> {
        let zone = self.zone();
        let mut key = (!crate::timezone::is_utc(&zone)).then_some(zone);
        for (name, default) in [
            (DATE_STYLE, DEFAULT_DATE_STYLE),
            (INTERVAL_STYLE, DEFAULT_INTERVAL_STYLE),
            // A cast of a literal to xml is checked as the plan folds it.
            (XML_OPTION, DEFAULT_XML_OPTION),
            // A float's or a geometric value's text, as a plan's cast of a constant folds it.
            (EXTRA_FLOAT_DIGITS, "1"),
            // `to_tsvector('…')` is folded in the configuration.
            (TEXT_SEARCH_CONFIG, DEFAULT_TEXT_SEARCH_CONFIG),
        ] {
            if self.current[name] != default {
                let key = key.get_or_insert_with(String::new);
                key.push('\0');
                key.push_str(&self.current[name]);
            }
        }
        key
    }

    /// What text input reads in for this session: DateStyle's order, IntervalStyle, the zone.
    pub fn input_context(&self) -> crate::datetime::Context {
        let zone = self.zone();
        crate::datetime::Context {
            order: crate::datetime::Order::of(&self.current[DATE_STYLE]),
            zone: (!crate::timezone::is_utc(&zone))
                .then(|| zone.parse().ok())
                .flatten(),
            now: None,
            sql_standard: self.current[INTERVAL_STYLE].eq_ignore_ascii_case("sql_standard"),
            xml_document: self.current[XML_OPTION] == "document",
        }
    }

    /// The leaves compute in the session's zone and styles what a statement sends them (D61), and
    /// read an xml it writes (the fast path's INSERT) as its xmloption takes it.
    pub fn leaf(&self) -> LeafSettings {
        let zone = self.zone();
        let zone = (!crate::timezone::is_utc(&zone)).then_some((TIME_ZONE, zone));
        let styles = [
            (DATE_STYLE, DEFAULT_DATE_STYLE),
            (INTERVAL_STYLE, DEFAULT_INTERVAL_STYLE),
            (XML_OPTION, DEFAULT_XML_OPTION),
            // A float's or a geometric value's text a leaf writes (`f::text` in a WHERE it is
            // sent); the rows it returns are binary, which the digits do not touch.
            (EXTRA_FLOAT_DIGITS, "1"),
        ]
        .into_iter()
        .filter(|(name, default)| self.current[*name] != *default)
        .map(|(name, _)| (name, self.current[name].clone()));
        let pgvector = PGVECTOR
            .iter()
            .filter(|_| self.pgvector)
            .map(|(name, _)| (*name, self.current[*name].clone()));
        LeafSettings(pgvector.chain(zone).chain(styles).collect())
    }

    /// The canonical name and value of `name`.
    fn get(&self, name: &str) -> Result<(String, String)> {
        if let Some((name, value)) = self.current.get_key_value(key(name)) {
            return Ok((name.clone(), value.clone()));
        }
        let fixed = fixed(name)?;
        Ok((fixed.name.to_owned(), fixed.value.clone()))
    }

    /// The value SHOW gives `name`.
    pub fn value_of(&self, name: &str) -> Result<String> {
        Ok(self.get(name)?.1)
    }

    /// What a statement reads of the session's parameters.
    pub fn snapshot(&self) -> Snapshot {
        let fixed = FIXED
            .iter()
            .map(|f| (f.name.to_ascii_lowercase(), f.value.clone()));
        let current = self
            .current
            .iter()
            .map(|(name, value)| (name.to_ascii_lowercase(), value.clone()));
        let ids = [
            (CONNECTION_ID.to_owned(), self.ids.0.to_string()),
            (BACKEND_PID.to_owned(), self.ids.1.to_string()),
            (CURRENT_USER.to_owned(), self.current_user().to_owned()),
            (
                CLIENT_ENCODING_NAME.to_owned(),
                self.client_encoding().name().to_owned(),
            ),
        ];
        let ends = self.ends.iter().flat_map(|(client, server)| {
            let addr = |end: &SocketAddr| {
                crate::inet::canonical(&end.ip().to_string(), false)
                    .expect("a socket's address is an inet")
            };
            [
                (CLIENT_ADDR.to_owned(), addr(client)),
                (CLIENT_PORT.to_owned(), client.port().to_string()),
                (SERVER_ADDR.to_owned(), addr(server)),
                (SERVER_PORT.to_owned(), server.port().to_string()),
            ]
        });
        Snapshot {
            leaf: self.leaf(),
            values: SessionValues(
                Arc::new(fixed.chain(current).chain(ids).chain(ends).collect()),
                self.origins.clone(),
            ),
            zone: self.zone(),
        }
    }

    /// `block`: a transaction block is open, an implicit one included. Returns true for SET LOCAL
    /// outside one, which Postgres warns of and does not apply.
    pub fn set(&mut self, set: &Set, block: bool) -> Result<bool> {
        let (name, values, local) = match set {
            Set::SingleAssignment {
                scope,
                variable,
                values,
                ..
            } => (
                parameter(variable),
                values.as_slice(),
                matches!(scope, Some(ContextModifier::Local)),
            ),
            Set::SetTimeZone { local, value } => {
                // SET TIME ZONE LOCAL is the default too.
                let default = keyword(value, "local") || keyword(value, "default");
                let value = (!default).then(|| text(value));
                return self.assign("timezone", value.as_deref(), *local, block);
            }
            Set::SetNames { charset_name, .. } => {
                let value = Expr::Identifier(charset_name.clone());
                return self.assign("client_encoding", Some(&text(&value)), false, block);
            }
            Set::SetTransaction {
                modes,
                snapshot: None,
                ..
            } => return transaction_modes(modes).map(|()| false),
            other => bail!(Refusal::unsupported(format!("{other} is not supported"))),
        };
        if values.len() > 1 && !LIST_INPUT.contains(&key(&name)) {
            bail!(Refusal::new(
                "22023",
                format!("SET {name} takes only one argument"),
            ));
        }
        if let [value] = values
            && keyword(value, "default")
        {
            return self.assign(&name, None, local, block);
        }
        let value = values.iter().map(text).collect::<Vec<_>>().join(", ");
        self.assign(&name, Some(&value), local, block)
    }

    /// SET, SET LOCAL and set_config() of `name` to `value` as text; None: to its default.
    pub fn assign(
        &mut self,
        name: &str,
        value: Option<&str>,
        local: bool,
        block: bool,
    ) -> Result<bool> {
        let given = name;
        let name = key(name);
        let value = match value {
            None => self.reset_value(name)?,
            Some(value) => self.checked(name, given, value)?,
        };
        if local && !block {
            return Ok(true);
        }
        if let Some((name, value)) = value {
            self.write(name, value, local, block);
        }
        Ok(false)
    }

    /// The parameter and value SET writes, or None for one strata fixes, which takes only the
    /// value it has. `given`: the name as the statement gave it, which an enum parameter's
    /// refusal names (invalid_enum).
    fn checked(&self, name: &str, given: &str, value: &str) -> Result<Option<(String, String)>> {
        if IDENTITY.contains(&name) {
            return Err(identity_refused(name));
        }
        if self.current.contains_key(name) || custom(name)? {
            let value = if PGVECTOR.iter().any(|(n, _)| *n == name) {
                pgvector_value(name, value)?
            } else if name == TIME_ZONE {
                crate::timezone::canonical(value)
                    .ok_or_else(|| invalid(name, value))?
                    .to_owned()
            } else if name == DATE_STYLE {
                date_style(&self.current[DATE_STYLE], value).map_err(|detail| {
                    anyhow!(
                        Refusal::new(
                            "22023",
                            format!("invalid value for parameter \"{name}\": \"{value}\""),
                        )
                        .detail(detail)
                    )
                })?
            } else if name == INTERVAL_STYLE {
                let style = value.trim().to_ascii_lowercase();
                ensure!(
                    INTERVAL_STYLES.contains(&style.as_str()),
                    invalid_enum(given, value, INTERVAL_STYLES)
                );
                style
            } else if name == XML_OPTION {
                let option = value.trim().to_ascii_lowercase();
                ensure!(
                    XML_OPTIONS.contains(&option.as_str()),
                    invalid_enum(given, value, XML_OPTIONS)
                );
                option
            } else if name == TEXT_SEARCH_CONFIG {
                // As check_default_text_search_config writes it: schema-qualified.
                let config = crate::tsparser::Config::of_name(value).map_err(|e| match e.code {
                    "42704" => invalid(name, value),
                    _ => anyhow!(e),
                })?;
                format!("pg_catalog.{}", config.name())
            } else if name == CLIENT_ENCODING {
                // As check_client_encoding: the encoding's name, which a client is told; one
                // without a conversion to and from UTF8 is not supported.
                let encoding = crate::copy::encoding(value).ok_or_else(|| invalid(name, value))?;
                ensure!(
                    crate::conversion::Client::of(encoding).is_some(),
                    Refusal::new(
                        "0A000",
                        format!("invalid value for parameter \"{name}\": \"{value}\""),
                    )
                    .detail(format!(
                        "Conversion between {encoding} and UTF8 is not supported."
                    ))
                );
                // Kept as written for old JDBC drivers, as Postgres keeps it.
                match value {
                    "UNICODE" => value.to_owned(),
                    _ => encoding.to_owned(),
                }
            } else if name == STATEMENT_TIMEOUT {
                let timeout = ms(value.trim())
                    .filter(|&ms| ms <= i32::MAX as u128)
                    .ok_or_else(|| invalid(name, value))?;
                show_ms(Duration::from_millis(timeout as u64))
            } else {
                if name == EXTRA_FLOAT_DIGITS {
                    ensure!(
                        value.parse::<i32>().is_ok_and(|v| (-15..=3).contains(&v)),
                        Refusal::new(
                            "22023",
                            format!(
                                "{value} is outside the valid range for parameter \"{name}\" \
                                 (-15 .. 3)"
                            )
                        )
                    );
                }
                value.to_owned()
            };
            return Ok(Some((name.to_owned(), value)));
        }
        let fixed = fixed(name)?;
        let accepts = fixed.accepts.ok_or_else(|| {
            anyhow!(Refusal::new(
                "55P02",
                format!("parameter \"{}\" cannot be changed", fixed.name),
            ))
        })?;
        let normalized: String = value
            .to_ascii_lowercase()
            .chars()
            .filter(|c| !c.is_whitespace() && *c != '"')
            .collect();
        ensure!(
            accepts(&normalized),
            Refusal::unsupported(format!(
                "{} can only be {} in strata, not {value}",
                fixed.name, fixed.value
            ))
        );
        Ok(None)
    }

    /// What RESET gives `name`: None for a parameter strata fixes.
    fn reset_value(&self, name: &str) -> Result<Option<(String, String)>> {
        if IDENTITY.contains(&name) {
            return Err(identity_refused(name));
        }
        if let Some(value) = self.startup.get(name) {
            return Ok(Some((name.to_owned(), value.clone())));
        }
        if custom(name)? {
            return Ok(Some((name.to_owned(), String::new())));
        }
        fixed(name)?;
        Ok(None)
    }

    fn write(&mut self, name: String, value: String, local: bool, block: bool) {
        if block && self.begun.is_none() {
            self.begun = Some(self.session.clone());
        }
        if !self.startup.contains_key(&name) {
            // A custom parameter's placeholder: '' wherever a rollback may take the session.
            let maps = [&mut self.startup, &mut self.current, &mut self.session]
                .into_iter()
                .chain(self.begun.as_mut())
                .chain(self.savepoints.iter_mut().flat_map(|(c, s)| [c, s]));
            for map in maps {
                map.insert(name.clone(), String::new());
            }
        }
        self.pgvector |= PGVECTOR.iter().any(|(n, _)| *n == name);
        if !local {
            self.session.insert(name.clone(), value.clone());
        }
        self.current.insert(name, value);
    }

    pub fn reset_statement(&mut self, reset: &Reset, block: bool) -> Result<()> {
        match reset {
            Reset::ALL => {
                let startup: Vec<(String, String)> = (self.startup.clone().into_iter())
                    .filter(|(name, _)| !IDENTITY.contains(&name.as_str()))
                    .collect();
                for (name, value) in startup {
                    self.write(name, value, false, block);
                }
            }
            Reset::ConfigurationParameter(name) => {
                if let Some((name, value)) = self.reset_value(key(&parameter(name)))? {
                    self.write(name, value, false, block);
                }
            }
        }
        Ok(())
    }

    /// SAVEPOINT, after the block set it.
    pub fn savepoint(&mut self) {
        self.savepoints
            .push((self.current.clone(), self.session.clone()));
    }

    /// ROLLBACK TO the block's savepoint `i`, which stays.
    pub fn rollback_to(&mut self, i: usize) {
        (self.current, self.session) = self.savepoints[i].clone();
        self.savepoints.truncate(i + 1);
    }

    /// RELEASE of the block's savepoint `i` and those after it.
    pub fn release(&mut self, i: usize) {
        self.savepoints.truncate(i);
    }

    /// The block ended: SET LOCAL's values go, and on rollback SET's too.
    pub fn end(&mut self, committed: bool) {
        if let Some(begun) = self.begun.take()
            && !committed
        {
            self.session = begun;
        }
        self.current.clone_from(&self.session);
        self.savepoints.clear();
    }

    /// The REPORTED parameters whose value the client has not been told, now told.
    pub fn reports(&mut self) -> Vec<(String, String)> {
        let mut changed = Vec::new();
        for name in REPORTED {
            let value = &self.current[*name];
            if self.reported.get(*name) != Some(value) {
                self.reported.insert(name.to_string(), value.clone());
                changed.push((name.to_string(), value.clone()));
            }
        }
        changed
    }

    /// SHOW as the query that returns the value: one text column named after the parameter.
    pub fn show(&self, variable: &[Ident]) -> Result<Statement> {
        let words: Vec<String> = variable
            .iter()
            .map(|i| i.value.to_ascii_lowercase())
            .collect();
        let name = match words.join(" ").as_str() {
            "transaction isolation level" => "transaction_isolation".to_owned(),
            "time zone" => "timezone".to_owned(),
            "session authorization" => "session_authorization".to_owned(),
            "all" => return self.show_all(),
            // sqlparser splits `hnsw.ef_search` and `myapp.x` at the dot.
            _ => words.join("."),
        };
        let (name, value) = self.get(&name)?;
        let sql = format!("SELECT {} AS \"{name}\"", quote(&value));
        Parser::parse_sql(&PostgreSqlDialect {}, &sql)?
            .pop()
            .context("SHOW's query")
    }

    /// SHOW ALL: Postgres's columns, a row for each parameter strata knows.
    fn show_all(&self) -> Result<Statement> {
        let mut rows: Vec<(String, String)> = FIXED
            .iter()
            .map(|f| (f.name.to_owned(), f.value.clone()))
            .chain(self.current.clone())
            .filter(|(name, _)| !IDENTITY.contains(&name.as_str()))
            .collect();
        rows.sort_by_key(|(name, _)| name.to_ascii_lowercase());
        let rows: Vec<String> = rows
            .iter()
            .map(|(name, value)| format!("({}, {}, '')", quote(name), quote(value)))
            .collect();
        let sql = format!(
            "SELECT name, setting, description FROM (VALUES {}) AS t (name, setting, description)",
            rows.join(", ")
        );
        Parser::parse_sql(&PostgreSqlDialect {}, &sql)?
            .pop()
            .context("SHOW ALL's query")
    }
}

/// The name a parameter is kept under: Postgres's names do not depend on case, and strata keeps
/// TimeZone as SHOW names it.
fn key(name: &str) -> &str {
    [TIME_ZONE, DATE_STYLE, INTERVAL_STYLE]
        .into_iter()
        .find(|k| name.eq_ignore_ascii_case(k))
        .unwrap_or(name)
}

/// What pgwire told the client of a REPORTED parameter as it connected.
fn defaults_reported(name: &str, startup: &HashMap<String, String>) -> String {
    let server = DefaultServerParameterProvider::default();
    match name {
        APPLICATION_NAME => startup.get(name).cloned().unwrap_or_default(),
        CLIENT_ENCODING => startup_encoding(startup).to_owned(),
        // pgwire reports none; Postgres reports the role.
        SESSION_AUTHORIZATION => String::new(),
        IS_SUPERUSER => on_off(server.is_superuser).to_owned(),
        DATE_STYLE => server.date_style,
        INTERVAL_STYLE => server.interval_style,
        _ => crate::timezone::UTC.to_owned(),
    }
}

/// The client_encoding the client connected with, its startup parameter's or else its options',
/// as pgwire reports it before the session checks it: UTF8 without one, or one of no encoding,
/// which fails the connection then.
pub fn startup_encoding(startup: &HashMap<String, String>) -> &'static str {
    let options = startup.get("options").map(String::as_str).unwrap_or("");
    let given = startup.get(CLIENT_ENCODING).cloned().or_else(|| {
        let options = command_line(options).ok()?;
        (options.into_iter().rev())
            .find(|(name, _)| name.eq_ignore_ascii_case(CLIENT_ENCODING))
            .map(|(_, value)| value)
    });
    given
        .and_then(|e| crate::copy::encoding(&e))
        .unwrap_or("UTF8")
}

/// SET, RESET or set_config() of an identity parameter roles.rs did not take: is_superuser, which
/// Postgres keeps read-only.
fn identity_refused(name: &str) -> anyhow::Error {
    if name == IS_SUPERUSER {
        return anyhow!(Refusal::new(
            "55P02",
            format!("parameter \"{name}\" cannot be changed")
        ));
    }
    anyhow!("{name} is set through roles.rs")
}

/// The name ALTER ROLE … SET stores `name` under, once it checked `value` as SET does; RESET
/// (`value` None) checks the name alone. SET ROLE and SET SESSION AUTHORIZATION as a role's
/// default are not supported (D78). Only a `superuser` stores a custom parameter, as Postgres's
/// validate_option_array_item: a placeholder may turn out to be a superuser's parameter.
pub fn validate(name: &str, value: Option<&str>, superuser: bool) -> Result<String> {
    let given = name;
    let name = key(name);
    ensure!(
        name != ROLE && name != SESSION_AUTHORIZATION,
        Refusal::unsupported(format!("{name} as a role's setting is not supported"))
    );
    let settings = Settings::new(&HashMap::new(), &[], true)?;
    ensure!(
        superuser || settings.current.contains_key(name) || !custom(name)?,
        Refusal::new(
            "42501",
            format!("permission denied to set parameter \"{name}\"")
        )
    );
    let checked = match value {
        Some(value) => settings.checked(name, given, value)?,
        None => settings.reset_value(name)?,
    };
    Ok(match checked {
        Some((name, _)) => name,
        None => fixed(name)?.name.to_owned(),
    })
}

fn invalid(name: &str, value: &str) -> anyhow::Error {
    anyhow!(Refusal::new(
        "22023",
        format!("invalid value for parameter \"{name}\": \"{value}\""),
    ))
}

/// The values IntervalStyle and xmloption take, in the order Postgres lists them.
const INTERVAL_STYLES: &[&str] = &["postgres", "postgres_verbose", "sql_standard", "iso_8601"];
const XML_OPTIONS: &[&str] = &["content", "document"];

/// An enum parameter's refusal of `value`, as Postgres's parse_and_validate_value words it: the
/// name it was called with (`given`: a SET's lowercased, set_config's as written), where a string
/// parameter's check names the parameter itself, and the values it takes.
fn invalid_enum(given: &str, value: &str, values: &[&str]) -> anyhow::Error {
    anyhow!(
        Refusal::new(
            "22023",
            format!("invalid value for parameter \"{given}\": \"{value}\""),
        )
        .hint(format!("Available values: {}.", values.join(", ")))
    )
}

/// DateStyle as SET leaves it from `current`: each word sets the output style or the field order,
/// the other kept, as Postgres's check_datestyle does; `GERMAN` alone also orders DMY. Refused
/// with check_datestyle's DETAIL: the word it does not know, lowercased unless quoted as
/// SplitIdentifierString leaves it, or two words of one kind that differ.
fn date_style(current: &str, value: &str) -> Result<String, String> {
    const CONFLICT: &str = "Conflicting \"datestyle\" specifications.";
    let (mut style, mut order) = current.split_once(", ").ok_or(CONFLICT)?;
    let (mut have_style, mut have_order) = (false, false);
    for written in value.split(|c: char| c == ',' || c.is_whitespace()) {
        let word = written.trim_matches('"').to_ascii_uppercase();
        let (new_style, new_order) = match word.as_str() {
            "" => continue,
            "ISO" => (Some("ISO"), None),
            "SQL" => (Some("SQL"), None),
            "POSTGRES" => (Some("Postgres"), None),
            "GERMAN" => (Some("German"), None),
            "YMD" => (None, Some("YMD")),
            "DMY" | "EURO" | "EUROPEAN" => (None, Some("DMY")),
            "MDY" | "US" | "NONEURO" | "NONEUROPEAN" => (None, Some("MDY")),
            "DEFAULT" => {
                let (s, o) = DEFAULT_DATE_STYLE.split_once(", ").ok_or(CONFLICT)?;
                (Some(s), Some(o))
            }
            _ => {
                let word = match written.strip_prefix('"') {
                    Some(quoted) => quoted.trim_end_matches('"').to_owned(),
                    None => written.to_lowercase(),
                };
                return Err(format!("Unrecognized key word: \"{word}\"."));
            }
        };
        if let Some(new) = new_style {
            if have_style && new != style {
                return Err(CONFLICT.to_owned());
            }
            (style, have_style) = (new, true);
            if new == "German" && !have_order {
                order = "DMY";
            }
        }
        if let Some(new) = new_order {
            if have_order && new != order {
                return Err(CONFLICT.to_owned());
            }
            (order, have_order) = (new, true);
        }
    }
    Ok(format!("{style}, {order}"))
}

/// The settings in a startup `options` string, as Postgres reads it: `-c name=value` or
/// `--name=value`, separated by spaces, a backslash keeping the next character.
fn command_line(options: &str) -> Result<Vec<(String, String)>> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut chars = options.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => word.extend(chars.next()),
            c if c.is_whitespace() => {
                if !word.is_empty() {
                    words.push(std::mem::take(&mut word));
                }
            }
            c => word.push(c),
        }
    }
    if !word.is_empty() {
        words.push(word);
    }
    let mut settings = Vec::new();
    let mut words = words.into_iter();
    while let Some(word) = words.next() {
        let setting = match word.strip_prefix("--") {
            Some(setting) => setting.to_owned(),
            None if word == "-c" => words.next().unwrap_or_default(),
            None => match word.strip_prefix("-c") {
                Some(setting) => setting.to_owned(),
                None => bail!(Refusal::new(
                    "42601",
                    format!("invalid command-line argument for server process: {word}"),
                )),
            },
        };
        let (name, value) = setting.split_once('=').ok_or_else(|| {
            anyhow!(Refusal::new(
                "42601",
                format!("-c {setting} requires a value"),
            ))
        })?;
        settings.push((name.replace('-', "_"), value.to_owned()));
    }
    Ok(settings)
}

/// Whether `expr` is the unquoted word `word` (DEFAULT, LOCAL), not a string spelling it.
fn keyword(expr: &Expr, word: &str) -> bool {
    matches!(expr, Expr::Identifier(i) if i.quote_style.is_none() && i.value.eq_ignore_ascii_case(word))
}

/// Whether `name` is a custom parameter (`myapp.x`), which Postgres takes with any value.
fn custom(name: &str) -> Result<bool> {
    let Some((prefix, _)) = name.split_once('.') else {
        return Ok(false);
    };
    ensure!(
        !RESERVED.contains(&prefix),
        Refusal::new(
            "42602",
            format!("invalid configuration parameter name \"{name}\""),
        )
    );
    Ok(true)
}

fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// current_user, session_user, user, current_role (the role the client connected as), CONNECTION_ID()
/// (its SHOW PROCESSLIST id, as in SingleStore) and pg_backend_pid() (its cancel key's process
/// id, as in Postgres), inet_client_addr() and inet_server_addr() (the client's and the
/// aggregator's end of the connection's socket, the aggregator being the server a client talks
/// to) and their ports, from the statement's SessionValues. Stable: folded into the plan, which
/// the plan cache then does not keep (CachedPlan), and never sent to a leaf or worker.
pub fn identity() -> Vec<ScalarUDF> {
    let udf = |name, aliases: &[&str], key, ty, mark| {
        ScalarUDF::new_from_impl(Identity {
            name,
            aliases: aliases.iter().map(|a| a.to_string()).collect(),
            key,
            ty,
            mark,
            signature: Signature::nullary(Volatility::Stable),
        })
    };
    vec![
        udf(
            "current_user",
            &["user", "current_role"],
            CURRENT_USER,
            DataType::Utf8,
            None,
        ),
        udf(
            "session_user",
            &[],
            SESSION_AUTHORIZATION,
            DataType::Utf8,
            None,
        ),
        udf("connection_id", &[], CONNECTION_ID, DataType::Int64, None),
        udf("pg_backend_pid", &[], BACKEND_PID, DataType::Int32, None),
        udf(
            "inet_client_addr",
            &[],
            CLIENT_ADDR,
            DataType::Utf8,
            Some(Mark::Inet),
        ),
        udf("inet_client_port", &[], CLIENT_PORT, DataType::Int32, None),
        udf(
            "inet_server_addr",
            &[],
            SERVER_ADDR,
            DataType::Utf8,
            Some(Mark::Inet),
        ),
        udf("inet_server_port", &[], SERVER_PORT, DataType::Int32, None),
        udf(
            "pg_client_encoding",
            &[],
            CLIENT_ENCODING_NAME,
            DataType::Utf8,
            Some(Mark::Name),
        ),
    ]
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Identity {
    name: &'static str,
    aliases: Vec<String>,
    key: &'static str,
    ty: DataType,
    /// The type it is marked as.
    mark: Option<Mark>,
    signature: Signature,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Mark {
    /// An inet's key (inet.rs).
    Inet,
    Name,
}

impl ScalarUDFImpl for Identity {
    fn name(&self) -> &str {
        self.name
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(self.ty.clone())
    }

    fn return_field_from_args(&self, _: ReturnFieldArgs) -> DfResult<FieldRef> {
        Ok(Arc::new(match self.mark {
            Some(Mark::Inet) => crate::types::PgType::Inet.field(self.name, true),
            Some(Mark::Name) => crate::types::PgType::Name.field(self.name, true),
            None => Field::new(self.name, self.ty.clone(), true),
        }))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let values = args
            .config_options
            .extensions
            .get::<SessionValues>()
            .ok_or_else(|| DataFusionError::Internal("no session settings".to_owned()))?;
        let value = match values.0.get(self.key) {
            Some(value) => ScalarValue::from(value.as_str()).cast_to(&self.ty)?,
            None => ScalarValue::try_from(&self.ty)?,
        };
        Ok(ColumnarValue::Scalar(value))
    }
}

/// current_setting(name [, missing_ok]) as Postgres answers it, from the statement's session
/// (SessionValues). Stable: the plan cache keeps no plan calling it (CachedPlan).
pub fn current_setting() -> ScalarUDF {
    ScalarUDF::new_from_impl(CurrentSetting {
        signature: Signature::one_of(
            vec![
                TypeSignature::Exact(vec![DataType::Utf8]),
                TypeSignature::Exact(vec![DataType::Utf8, DataType::Boolean]),
            ],
            Volatility::Stable,
        ),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct CurrentSetting {
    signature: Signature,
}

impl ScalarUDFImpl for CurrentSetting {
    fn name(&self) -> &str {
        "current_setting"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let values = args
            .config_options
            .extensions
            .get::<SessionValues>()
            .ok_or_else(|| DataFusionError::Internal("no session settings".to_owned()))?;
        let rows = args.number_rows;
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let names = as_string_array(&arrays[0])?;
        let missing_ok = arrays.get(1).map(|a| as_boolean_array(a)).transpose()?;
        let mut out = StringBuilder::with_capacity(rows, 0);
        for i in 0..rows {
            if names.is_null(i) {
                out.append_null();
                continue;
            }
            let name = names.value(i);
            match values.0.get(&name.to_ascii_lowercase()) {
                Some(value) => out.append_value(value),
                None if missing_ok.is_some_and(|m| m.is_valid(i) && m.value(i)) => {
                    out.append_null()
                }
                None => {
                    return Err(DataFusionError::External(Box::new(Refusal::new(
                        "42704",
                        format!("unrecognized configuration parameter \"{name}\""),
                    ))));
                }
            }
        }
        let array: ArrayRef = Arc::new(out.finish());
        Ok(
            if args
                .args
                .iter()
                .all(|a| matches!(a, ColumnarValue::Scalar(_)))
            {
                ColumnarValue::Scalar(ScalarValue::try_from_array(&array, 0)?)
            } else {
                ColumnarValue::Array(array)
            },
        )
    }
}

/// What a statement reads of its session's parameters: its leaf reads set `leaf`, and
/// current_setting() answers from `values`, by name in lower case.
#[derive(Clone, Debug)]
pub struct Snapshot {
    pub leaf: LeafSettings,
    pub values: SessionValues,
    /// TimeZone (D61).
    pub zone: String,
}

/// The styles text casts write with (timezone.rs, strata_text), from a statement's config.
pub fn styles(config: &ConfigOptions) -> FormatOptions {
    let mut options = FormatOptions::default();
    if let Some(values) = config.extensions.get::<SessionValues>() {
        let style = |name: &str| values.0.get(&name.to_ascii_lowercase()).cloned();
        options.date_style = style(DATE_STYLE).unwrap_or(options.date_style);
        options.interval_style = style(INTERVAL_STYLE).unwrap_or(options.interval_style);
        if let Some(digits) = style(EXTRA_FLOAT_DIGITS) {
            options.extra_float_digits = float_digits(&digits);
        }
    }
    options
}

/// extra_float_digits as its setting holds it, checked to be -15 to 3 as it was set.
fn float_digits(value: &str) -> i8 {
    value.trim().parse().unwrap_or(1)
}

/// The configuration of a statement's session's text search functions called without one.
pub fn text_search_config(config: &ConfigOptions) -> String {
    (config.extensions.get::<SessionValues>())
        .and_then(|values| values.0.get(TEXT_SEARCH_CONFIG).cloned())
        .unwrap_or_else(|| DEFAULT_TEXT_SEARCH_CONFIG.to_owned())
}

/// Whether a statement's session has xmloption document (xml.rs).
pub fn xml_document(config: &ConfigOptions) -> bool {
    (config.extensions.get::<SessionValues>())
        .is_some_and(|values| values.0.get(XML_OPTION).is_some_and(|v| v == "document"))
}

/// The session's parameters in a statement's config, where current_setting() reads them, and
/// where pg_settings finds what it shows besides.
#[derive(Clone, Debug, Default)]
pub struct SessionValues(pub Arc<Values>, Arc<Origins>);

/// Postgres 17's metadata of the parameters strata knows, in Postgres's order (by name, case
/// aside): name, unit, category, short_desc, extra_desc, context, vartype, min_val, max_val,
/// enumvals.
static CATALOG: LazyLock<Vec<[Option<&'static str>; 10]>> = LazyLock::new(|| {
    (include_str!("pg_settings.tsv").lines())
        .filter(|line| !line.starts_with('#') && !line.is_empty())
        .map(|line| {
            let mut fields = line.split('\t').map(|f| (f != "\\N").then_some(f));
            std::array::from_fn(|_| fields.next().flatten())
        })
        .collect()
});

/// pg_settings of the session in `values`: a row for each parameter strata knows, its columns by
/// name. Of one strata fixes (lock_timeout, search_path) Postgres's metadata stands, a `user`
/// context included, though SET refuses any other value. A custom parameter has no row, as in
/// Postgres. The number of rows, and the columns.
pub fn catalog_table(values: &SessionValues) -> crate::sysrel::Listing {
    use datafusion::arrow::array::{BooleanArray, ListBuilder, StringArray};
    let SessionValues(current, origins) = values;
    let rows: Vec<_> = (CATALOG.iter())
        .filter_map(|row| {
            let name = row[0]?;
            let lower = name.to_ascii_lowercase();
            let setting = current.get(&lower)?;
            let fixed = FIXED.iter().find(|f| f.name.eq_ignore_ascii_case(name));
            let boot = (origins.boot.get(&lower)).or(fixed.map(|f| &f.value));
            let reset = (origins.reset.get(&lower)).or(fixed.map(|f| &f.value));
            // Postgres's transaction_* are set by each transaction's start.
            let source = if matches!(name, "transaction_isolation" | "transaction_read_only") {
                "override"
            } else if reset.is_some_and(|r| r != setting) {
                "session"
            } else {
                origins.sources.get(&lower).copied().unwrap_or("default")
            };
            // A time is shown in the parameter's unit, as a number.
            let unit = row[1];
            let shown = |v: &String| match unit {
                Some("ms") => ms(v).map_or_else(|| v.clone(), |n| n.to_string()),
                _ => v.clone(),
            };
            // Postgres bounds a read-only number by itself: server_version_num's is strata's.
            let bound = |pg: Option<&str>| match (row[5], row[6]) {
                (Some("internal"), Some("integer")) => Some(shown(setting)),
                _ => pg.map(str::to_owned),
            };
            Some((
                row,
                shown(setting),
                source,
                bound(row[7]),
                bound(row[8]),
                boot.map(shown),
                reset.map(shown),
            ))
        })
        .collect();
    let text = |f: &dyn Fn(usize) -> Option<String>| -> ArrayRef {
        Arc::new((0..rows.len()).map(f).collect::<StringArray>())
    };
    let pg = |i: usize| -> ArrayRef { text(&|r| rows[r].0[i].map(str::to_owned)) };
    let mut enumvals = ListBuilder::new(StringBuilder::new());
    for (row, ..) in &rows {
        match row[9] {
            Some(list) => {
                let inner = list.trim_start_matches('{').trim_end_matches('}');
                for value in inner.split(',') {
                    enumvals.values().append_value(value.trim_matches('"'));
                }
                enumvals.append(true);
            }
            None => enumvals.append_null(),
        }
    }
    let columns = vec![
        ("name", pg(0)),
        ("setting", text(&|r| Some(rows[r].1.clone()))),
        ("unit", pg(1)),
        ("category", pg(2)),
        ("short_desc", pg(3)),
        ("extra_desc", pg(4)),
        ("context", pg(5)),
        ("vartype", pg(6)),
        ("source", text(&|r| Some(rows[r].2.to_owned()))),
        ("min_val", text(&|r| rows[r].3.clone())),
        ("max_val", text(&|r| rows[r].4.clone())),
        ("enumvals", Arc::new(enumvals.finish()) as ArrayRef),
        ("boot_val", text(&|r| rows[r].5.clone())),
        ("reset_val", text(&|r| rows[r].6.clone())),
        (
            "pending_restart",
            Arc::new(BooleanArray::from(vec![false; rows.len()])) as ArrayRef,
        ),
    ];
    (rows.len(), columns)
}

impl SessionValues {
    /// A worker's, of the statement it reads for (worker.rs): the session's values without the
    /// origins, which only pg_settings reads, on the aggregator.
    pub fn of(values: HashMap<String, String>) -> Self {
        Self(Arc::new(values), Arc::default())
    }
}

/// The session's parameters of a statement's config, as a worker's request carries them.
pub fn worker_settings(config: &ConfigOptions) -> HashMap<String, String> {
    (config.extensions.get::<SessionValues>())
        .map(|values| (*values.0).clone())
        .unwrap_or_default()
}

impl ConfigExtension for SessionValues {
    const PREFIX: &'static str = "strata_session";
}

impl ExtensionOptions for SessionValues {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(self.clone())
    }

    fn set(&mut self, key: &str, _: &str) -> DfResult<()> {
        Err(DataFusionError::Configuration(format!(
            "{key} is set by SET, not as a DataFusion option"
        )))
    }

    fn entries(&self) -> Vec<ConfigEntry> {
        Vec::new()
    }
}

/// The modes BEGIN and SET TRANSACTION may ask for: what strata's transactions already are.
pub fn transaction_modes(modes: &[TransactionMode]) -> Result<()> {
    for mode in modes {
        ensure!(
            matches!(
                mode,
                TransactionMode::IsolationLevel(TransactionIsolationLevel::RepeatableRead)
                    | TransactionMode::AccessMode(TransactionAccessMode::ReadWrite)
            ),
            Refusal::unsupported(format!(
                "{mode} is not supported: strata's transactions are REPEATABLE READ, READ WRITE \
                 (a transaction block reads one snapshot across the leaves)"
            ))
        );
    }
    Ok(())
}

fn fixed(name: &str) -> Result<&'static Fixed> {
    FIXED
        .iter()
        .find(|f| f.name.eq_ignore_ascii_case(name))
        .ok_or_else(|| {
            anyhow!(Refusal::new(
                "42704",
                format!("unrecognized configuration parameter \"{name}\""),
            ))
        })
}

/// A parameter's name as Postgres folds it.
fn parameter(name: &ObjectName) -> String {
    name.to_string().trim_matches('"').to_ascii_lowercase()
}

/// A SET value as text: `'UTC'`, `UTC`, `"$user"` and `3` all as written inside the quotes.
fn text(expr: &Expr) -> String {
    match expr {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => s.clone(),
            Value::Number(n, _) => n.clone(),
            Value::Boolean(b) => if *b { "on" } else { "off" }.to_owned(),
            other => other.to_string(),
        },
        Expr::Identifier(i) => i.value.clone(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn statement(sql: &str) -> Statement {
        Parser::parse_sql(&PostgreSqlDialect {}, sql)
            .unwrap()
            .remove(0)
    }

    fn set(settings: &mut Settings, sql: &str) -> Result<()> {
        match statement(sql) {
            Statement::Set(set) => settings.set(&set, false).map(|_| ()),
            other => panic!("{other}"),
        }
    }

    fn show(settings: &Settings, sql: &str) -> String {
        match statement(sql) {
            Statement::ShowVariable { variable } => settings.show(&variable).unwrap().to_string(),
            other => panic!("{other}"),
        }
    }

    fn code(e: anyhow::Error) -> String {
        crate::server::error_info(&e).code
    }

    #[test]
    fn set_takes_what_strata_does_and_refuses_the_rest() {
        let startup = HashMap::from([(APPLICATION_NAME.to_owned(), "psql".to_owned())]);
        let mut s = Settings::new(&startup, &[], true).unwrap();
        for sql in [
            "SET TIME ZONE 'UTC'",
            "SET SESSION TimeZone TO 'Etc/UTC'",
            "SET client_encoding = 'UTF8'",
            "SET NAMES 'utf8'",
            // asyncpg's, quotes and all: Postgres reads an encoding's name by its alphanumerics.
            "SET client_encoding = '''utf-8'''",
            "SET client_encoding = 'UTF_8'",
            "SET client_encoding = 'Unicode'",
            "SET client_encoding = 'LATIN1'",
            "SET NAMES 'sjis'",
            "SET client_encoding = 'sql_ascii'",
            "SET DateStyle = ISO, MDY",
            "SET search_path TO \"$user\", public",
            "SET extra_float_digits = 3",
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ",
            "SET default_transaction_isolation = 'repeatable read'",
            "SET statement_timeout = 0",
            "SET LOCAL lock_timeout = '30s'",
            "SET idle_in_transaction_session_timeout = 300000",
            "SET idle_in_transaction_session_timeout = '5 min'",
            "SET standard_conforming_strings = on",
        ] {
            set(&mut s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        for (sql, want) in [
            ("SET TIME ZONE 'Mars/Olympus'", "22023"),
            ("SET DateStyle = 'ISO, SQL'", "22023"),
            ("SET search_path = myschema", "0A000"),
            ("SET statement_timeout = 'soon'", "22023"),
            ("SET statement_timeout = -1", "22023"),
            ("SET lock_timeout = 0", "0A000"),
            ("SET idle_in_transaction_session_timeout = '5s'", "0A000"),
            ("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", "0A000"),
            // What JDBC pools commonly ask for: a block would then expect fresh rows at every
            // statement and no 40001.
            (
                "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED",
                "0A000",
            ),
            (
                "SET default_transaction_isolation = 'read committed'",
                "0A000",
            ),
            ("SET TRANSACTION READ ONLY", "0A000"),
            ("SET extra_float_digits = 4", "22023"),
            ("SET server_version = '1'", "55P02"),
            ("SET client_encoding = 'utf8x'", "22023"),
            // Postgres has no conversion between it and UTF8.
            ("SET client_encoding = 'mule_internal'", "0A000"),
            ("SET no_such_thing = 1", "42704"),
        ] {
            assert_eq!(code(set(&mut s, sql).unwrap_err()), want, "{sql}");
        }
    }

    #[test]
    fn date_style_words_set_style_or_order_as_postgres_does() {
        for (current, value, want) in [
            ("ISO, MDY", "SQL", Some("SQL, MDY")),
            ("ISO, MDY", "dmy", Some("ISO, DMY")),
            ("ISO, MDY", "SQL, DMY", Some("SQL, DMY")),
            ("ISO, MDY", "German", Some("German, DMY")),
            ("ISO, MDY", "German, YMD", Some("German, YMD")),
            ("SQL, DMY", "European", Some("SQL, DMY")),
            ("SQL, DMY", "US", Some("SQL, MDY")),
            ("SQL, DMY", "DEFAULT", Some("ISO, MDY")),
            ("ISO, MDY", "ISO, SQL", None),
            ("ISO, MDY", "DMY, MDY", None),
            ("ISO, MDY", "Klingon", None),
        ] {
            assert_eq!(
                date_style(current, value).ok().as_deref(),
                want,
                "{current} + {value}"
            );
        }
        // Refused with check_datestyle's DETAIL, which psql shows under the error: the word it
        // does not know as SplitIdentifierString left it, or that two words set one thing.
        for (value, detail) in [
            ("ISO, SQL", "Conflicting \"datestyle\" specifications."),
            ("DMY, MDY", "Conflicting \"datestyle\" specifications."),
            ("ISO, Klingon", "Unrecognized key word: \"klingon\"."),
            ("\"Klingon\", ISO", "Unrecognized key word: \"Klingon\"."),
        ] {
            assert_eq!(
                date_style("ISO, MDY", value).as_deref(),
                Err(&detail.to_owned()),
                "{value}"
            );
        }
        let mut s = Settings::new(&HashMap::new(), &[], true).unwrap();
        assert_eq!(s.format_options(), None);
        set(&mut s, "SET DateStyle = 'SQL, DMY'").unwrap();
        set(&mut s, "SET IntervalStyle = ISO_8601").unwrap();
        assert_eq!(s.value_of("intervalstyle").unwrap(), "iso_8601");
        let options = s.format_options().unwrap();
        assert_eq!(
            (options.date_style.as_str(), options.interval_style.as_str()),
            ("SQL, DMY", "iso_8601")
        );
        assert_eq!(
            code(set(&mut s, "SET IntervalStyle = 'nice'").unwrap_err()),
            "22023"
        );
        // Reported, as Postgres reports both.
        let reported: Vec<String> = s.reports().into_iter().map(|(name, _)| name).collect();
        assert!(reported.contains(&"DateStyle".to_owned()), "{reported:?}");
    }

    #[test]
    fn statement_timeout_is_kept_as_postgres_shows_it() {
        let mut s = Settings::new(&HashMap::new(), &[], true).unwrap();
        assert_eq!(s.statement_timeout(), None);
        for (sql, shown, timeout) in [
            ("SET statement_timeout = '5s'", "5s", 5_000),
            ("SET statement_timeout = 1500", "1500ms", 1_500),
            ("SET statement_timeout = '2min'", "2min", 120_000),
        ] {
            set(&mut s, sql).unwrap();
            assert_eq!(s.value_of("statement_timeout").unwrap(), shown, "{sql}");
            assert_eq!(s.statement_timeout(), Some(Duration::from_millis(timeout)));
        }
        set(&mut s, "SET statement_timeout = 0").unwrap();
        assert_eq!(s.statement_timeout(), None);
    }

    #[test]
    fn show_reports_the_session_and_what_the_client_was_told() {
        let startup = HashMap::from([(APPLICATION_NAME.to_owned(), "psql".to_owned())]);
        let mut s = Settings::new(&startup, &[], true).unwrap();
        assert_eq!(
            show(&s, "SHOW application_name"),
            "SELECT 'psql' AS \"application_name\""
        );
        set(&mut s, "SET application_name = 'it''s mine'").unwrap();
        assert_eq!(
            show(&s, "SHOW application_name"),
            "SELECT 'it''s mine' AS \"application_name\""
        );
        let reset =
            Reset::ConfigurationParameter(ObjectName::from(vec![Ident::new("application_name")]));
        s.reset_statement(&reset, false).unwrap();
        assert_eq!(
            show(&s, "SHOW application_name"),
            "SELECT 'psql' AS \"application_name\""
        );
        let server = DefaultServerParameterProvider::default();
        assert_eq!(
            show(&s, "SHOW server_version"),
            format!("SELECT '{}' AS \"server_version\"", server.server_version)
        );
        assert_eq!(
            show(&s, "SHOW TIME ZONE"),
            format!("SELECT '{}' AS \"TimeZone\"", server.time_zone)
        );
        set(&mut s, "SET TIME ZONE 'asia/taipei'").unwrap();
        assert_eq!(
            show(&s, "SHOW timezone"),
            "SELECT 'Asia/Taipei' AS \"TimeZone\""
        );
        // DateStyle too: pgwire reported its own default, ISO, YMD, as the client connected.
        assert_eq!(
            s.reports(),
            [
                ("TimeZone".to_owned(), "Asia/Taipei".to_owned()),
                ("DateStyle".to_owned(), "ISO, MDY".to_owned())
            ]
        );
        assert_eq!(
            show(&s, "SHOW TRANSACTION ISOLATION LEVEL"),
            "SELECT 'repeatable read' AS \"transaction_isolation\""
        );
        // As Postgres spells them; the unit tests run with the default timeouts.
        assert_eq!(
            show(&s, "SHOW lock_timeout"),
            "SELECT '30s' AS \"lock_timeout\""
        );
        assert_eq!(
            show(&s, "SHOW idle_in_transaction_session_timeout"),
            "SELECT '5min' AS \"idle_in_transaction_session_timeout\""
        );
        assert_eq!(show_ms(Duration::from_millis(1500)), "1500ms");
        assert_eq!(show_ms(Duration::ZERO), "0");
        assert_eq!(version_num("16.6-pgwire-0.40.7"), "160006");
    }
}
