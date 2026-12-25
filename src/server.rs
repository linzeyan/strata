//! Postgres wire front end: parses each statement and routes it to DDL handling or DataFusion.

use std::any::Any;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Debug;
use std::future::Future;
use std::mem;
use std::net::SocketAddr;
use std::ops::ControlFlow;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, anyhow, bail, ensure};
use arrow_pg::datatypes::arrow_schema_to_pg_fields;
use async_trait::async_trait;
use datafusion::arrow::array::AsArray;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, SchemaRef, UInt64Type};
use datafusion::arrow::error::ArrowError;
use datafusion::catalog::TableProvider;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::catalog::view::ViewTable;
use datafusion::common::metadata::ScalarAndMetadata;
use datafusion::common::runtime::{JoinSetTracer, set_join_set_tracer};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{
    Column as PlanColumn, ParamValues, ScalarValue, SchemaError, TableReference,
};
use datafusion::dataframe::DataFrame;
use datafusion::datasource::{TableType, provider_as_source, source_as_provider};
use datafusion::error::DataFusionError;
use datafusion::execution::FunctionRegistry;
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::{
    SendableRecordBatchStream, SessionState, SessionStateBuilder, TaskContext,
};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{
    ColumnarValue, Expr as PlanExpr, LogicalPlan, LogicalPlanBuilder, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility, cast, lit, when,
};
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{collect, execute_stream, execute_stream_partitioned};
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::planner::{IdentNormalizer, object_name_to_table_reference};
use datafusion::sql::sqlparser::ast::{
    AccessExpr, AlterTableOperation, AlterTypeOperation, Assignment, AssignmentTarget,
    CascadeOption, CastKind, CloseCursor, CopySource, CopyTarget, CreateTable, CreateView, Declare,
    DeclareType, Delete, DiscardObject, Expr, FromTable, FunctionArg, FunctionArgExpr,
    FunctionArguments, Ident, Insert, KillType, ObjectName, ObjectType, Owner, Reset, SelectItem,
    SetExpr, Statement, TableFactor, TableObject, TruncateIdentityOption, Update,
    UpdateTableFromKind, UserDefinedTypeRepresentation, Value as SqlValue, visit_expressions,
    visit_expressions_mut,
};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::{Parser, ParserError};
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use futures::future::BoxFuture;
use futures::{Sink, SinkExt, StreamExt, stream};
use pgwire::api::auth::sasl::SASLState;
use pgwire::api::auth::{
    DefaultServerParameterProvider, StartupHandler, finish_authentication0, protocol_negotiation,
    save_startup_parameters_to_metadata,
};
use pgwire::api::cancel::CancelHandler;
use pgwire::api::copy::CopyHandler;
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler, send_describe_response};
use pgwire::api::results::{
    CopyResponse, DescribePortalResponse, FieldFormat, FieldInfo, QueryResponse, Response, Tag,
};
use pgwire::api::stmt::{QueryParser, StoredStatement};
use pgwire::api::store::PortalStore;
use pgwire::api::{
    ClientInfo, ClientPortalStore, DEFAULT_NAME, PgWireConnectionState, PgWireServerHandlers,
    PidSecretKeyGenerator, RandomPidSecretKeyGenerator, Type,
};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::copy::{CopyData, CopyDone, CopyFail, CopyOutResponse};
use pgwire::messages::data::DataRow;
use pgwire::messages::extendedquery::{
    Bind, BindComplete, Describe, Parse, ParseComplete, Sync as PgSync, TARGET_TYPE_BYTE_PORTAL,
};
use pgwire::messages::response::{ReadyForQuery, TransactionStatus};
use pgwire::messages::simplequery::Query;
use pgwire::messages::startup::{Authentication, ParameterStatus};
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage};
use tokio::sync::futures::OwnedNotified;
use tokio::sync::{Mutex, Notify, mpsc};
use tokio::task::JoinHandle;

use tokio_postgres::error::{DbError, ErrorPosition, SqlState};
use tracing::{info, warn};

use crate::cluster::{CatalogChanged, PartitionMoved};
use crate::cursor::{self, Cursors};
use crate::login::{Login, Start};
use crate::memory::{QueryLimit, QueryPool};
use crate::prepare::Prepares;
use crate::returning::{Returned, Returning};
use crate::roles::Identity;
use crate::sessions::{Busy, Session, Sessions};
use crate::settings::{LeafSettings, Settings, Snapshot};
use crate::table::{DistributedTable, ExplainDml, NotOnLeaves, Upsert, normalized};
use crate::txn::{Interrupt, Snapshots, TxBlock};
use crate::{State, copy, ddl, fast, pgcatalog, plancache, rebalance, updatable};

const SORT_MERGE: &str = "a hash join ran out of memory; planning the query with sort-merge joins";

/// A statement strata refuses, with the SQLSTATE Postgres reports for the same refusal.
#[derive(Debug)]
pub struct Refusal {
    pub(crate) code: &'static str,
    message: String,
    /// Postgres's DETAIL and HINT, which psql prints under the message.
    pub(crate) detail: Option<String>,
    hint: Option<Box<str>>,
    /// The text of the literal an input function refused, whose place in the statement Postgres
    /// reports.
    literal: Option<Box<str>>,
    /// Where in the statement Postgres points (resolution.rs).
    at: Option<Box<(Location, Point)>>,
    /// Postgres's CONTEXT: where in a json value its parser stopped (jsonb.rs). This, `hint` and
    /// `literal` are boxed strs, rare as they are, to keep every Result of a Refusal under
    /// clippy's large error.
    context: Option<Box<str>>,
}

/// What a refusal points at from a place in the statement: the place itself, or the nearest word
/// after it (an operator after its left operand; `<>` written `!=` too) or before it (EXTRACT
/// before its operand), or the nearest second word after the first (a GROUP BY item, which the
/// plan keeps no place of).
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Point {
    At,
    After(String),
    Before(String),
    Past(String, String),
    /// The word `skip` words on from the nearest after the place, or before it (`back`): a
    /// cast's `::` or CAST, past those of the casts in its operand (resolution.rs).
    Nth {
        word: String,
        skip: usize,
        back: bool,
    },
}

/// The statement as the client wrote it, which plan_statement leaves in the session: what an
/// error raised later, once DataFusion's analyzer checks the plan, is explained by (resolution.rs).
pub(crate) struct Written(pub(crate) Statement);

impl Refusal {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            detail: None,
            hint: None,
            literal: None,
            at: None,
            context: None,
        }
    }

    pub(crate) fn at(mut self, place: Location, point: Point) -> Self {
        self.at = Some(Box::new((place, point)));
        self
    }

    /// The same refusal pointing from `place`: a type the planner refused without its place,
    /// from its column's name.
    pub(crate) fn from(mut self, place: Location) -> Self {
        if let Some(at) = &mut self.at {
            at.0 = place;
        }
        self
    }

    /// The same refusal, to point somewhere else.
    pub(crate) fn copy(&self) -> Self {
        Self {
            code: self.code,
            message: self.message.clone(),
            detail: self.detail.clone(),
            hint: self.hint.clone(),
            literal: self.literal.clone(),
            at: self.at.clone(),
            context: self.context.clone(),
        }
    }

    pub fn literal(mut self, text: &str) -> Self {
        self.literal = Some(text.into());
        self
    }

    pub fn detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    pub fn hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into().into());
        self
    }

    /// The refusal with the CONTEXT `context`, unless it has one: the innermost is Postgres's.
    pub fn context(mut self, context: impl FnOnce() -> String) -> Self {
        self.context.get_or_insert_with(|| context().into());
        self
    }

    /// The refusal with `outer` after its CONTEXT, the line of what it happened in.
    pub fn within(mut self, outer: String) -> Self {
        self.context = Some(match self.context.take() {
            Some(inner) => format!("{inner}\n{outer}").into(),
            None => outer.into(),
        });
        self
    }

    /// check_stack_depth's: a value nested deeper than its parser reads.
    pub(crate) fn too_deep() -> Self {
        Self::new("54001", "stack depth limit exceeded").hint(
            "Increase the configuration parameter \"max_stack_depth\" (currently 2048kB), after \
             ensuring the platform's stack depth limit is adequate.",
        )
    }

    /// 0A000, as Postgres reports a feature it lacks: psycopg2 raises NotSupportedError, not the
    /// InternalError of a server fault.
    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::new("0A000", message)
    }

    /// 42P01: psycopg2 raises UndefinedTable. Postgres's words, but DROP TABLE's (`table "x"`).
    pub fn undefined_table(name: &str) -> Self {
        Self::new("42P01", format!("relation \"{name}\" does not exist"))
    }

    /// 42P07: psycopg2 raises DuplicateTable.
    pub fn duplicate_table(name: &str) -> Self {
        Self::new("42P07", format!("relation \"{name}\" already exists"))
    }
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Refusal {}

/// One per connection: the simple and the extended protocol handler are the same Handler, so
/// both see the connection's transaction block.
pub struct Factory {
    handler: Arc<Handler>,
    startup: Arc<Startup>,
    sessions: Arc<Sessions>,
    terminate: Arc<Notify>,
}

impl Factory {
    /// `server`: the aggregator's end of the client's socket.
    pub fn new(state: Arc<State>, login: Arc<Login>, server: Option<SocketAddr>) -> Self {
        let sessions = state.sessions.clone();
        let session = sessions.open();
        let state_database = state
            .ctx
            .state()
            .config()
            .options()
            .catalog
            .default_catalog
            .clone();
        let defaults =
            Settings::new(&HashMap::new(), &[], false).expect("the defaults are settings");
        let settings = Arc::new(std::sync::Mutex::new(defaults));
        let block = Arc::new(Mutex::new(Block::None));
        let cursors = Arc::new(std::sync::Mutex::new(Cursors::default()));
        let prepares = Arc::new(std::sync::Mutex::new(Prepares::default()));
        Self {
            terminate: session.terminate.clone(),
            handler: Arc::new(Handler {
                preparer: Arc::new(Preparer {
                    state: state.clone(),
                    settings: settings.clone(),
                    cursors: cursors.clone(),
                    prepares: prepares.clone(),
                    block: block.clone(),
                }),
                state,
                settings: settings.clone(),
                block,
                cursors,
                prepares,
                copy: Mutex::new(None),
                session: session.clone(),
            }),
            startup: Arc::new(Startup {
                sessions: sessions.clone(),
                session,
                settings,
                database: state_database,
                login,
                sasl: Mutex::new(SASLState::Initial),
                server,
            }),
            sessions,
        }
    }
}

impl PgWireServerHandlers for Factory {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.handler.clone()
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        self.handler.clone()
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        self.startup.clone()
    }

    fn copy_handler(&self) -> Arc<impl CopyHandler> {
        self.handler.clone()
    }

    fn cancel_handler(&self) -> Arc<impl CancelHandler> {
        self.sessions.clone()
    }

    /// Closing the connection drops the block, which rolls back its leaf transactions (Block).
    fn idle_in_transaction_timeout(&self) -> Option<Duration> {
        Some(crate::settings::timeouts().idle_in_transaction).filter(|d| !d.is_zero())
    }

    fn terminate_signal(&self) -> Option<Arc<Notify>> {
        Some(self.terminate.clone())
    }
}

struct Startup {
    sessions: Arc<Sessions>,
    session: Arc<Session>,
    settings: Arc<std::sync::Mutex<Settings>>,
    /// The one database there is (STRATA_DATABASE).
    database: String,
    login: Arc<Login>,
    /// Where the connection's SASL exchange is (login.rs).
    sasl: Mutex<SASLState>,
    /// The aggregator's end of the connection's socket.
    server: Option<SocketAddr>,
}

/// Numbers the connections of the aggregator, as pgwire's own startup handlers do.
static PIDS: LazyLock<RandomPidSecretKeyGenerator> = LazyLock::new(Default::default);

#[async_trait]
impl StartupHandler for Startup {
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        match message {
            PgWireFrontendMessage::Startup(ref startup) => {
                protocol_negotiation(client, startup).await?;
                save_startup_parameters_to_metadata(client, startup);
                match self.login.start(client)? {
                    Start::Trusted => self.logged_in(client).await,
                    Start::Sasl(mechanisms) => {
                        client.set_state(PgWireConnectionState::AuthenticationInProgress);
                        client
                            .send(PgWireBackendMessage::Authentication(Authentication::SASL(
                                mechanisms,
                            )))
                            .await?;
                        Ok(())
                    }
                }
            }
            PgWireFrontendMessage::PasswordMessageFamily(message)
                if matches!(
                    client.state(),
                    PgWireConnectionState::AuthenticationInProgress
                ) =>
            {
                let mut state = self.sasl.lock().await;
                let (answer, done) = self.login.exchange(client, message, &mut state).await?;
                client
                    .send(PgWireBackendMessage::Authentication(answer))
                    .await?;
                if done {
                    self.logged_in(client).await?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

impl Startup {
    /// The client proved its role (login.rs): as pgwire's NoopStartupHandler from here, with
    /// Postgres's checks of the role and the database before ReadyForQuery.
    async fn logged_in<C>(&self, client: &mut C) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        // The process id is the session's id (SHOW PROCESSLIST, CONNECTION_ID()): what
        // pg_backend_pid() answers is what pg_terminate_backend and KILL take, on any aggregator.
        let (_, secret) = PIDS.generate(client);
        let pid = i32::try_from(self.session.id).map_err(|_| {
            PgWireError::ApiError(format!("session id {} is no process id", self.session.id).into())
        })?;
        client.set_pid_and_secret_key(pid, secret.clone());
        let mut parameters = DefaultServerParameterProvider::default();
        parameters.client_encoding =
            Some(crate::settings::startup_encoding(client.metadata()).to_owned());
        finish_authentication0(client, &parameters).await?;
        let metadata = client.metadata();
        let user = metadata.get("user").cloned().unwrap_or_default();
        let fatal = |e: anyhow::Error| {
            let info = error_info(&e);
            let mut fatal = ErrorInfo::new("FATAL".to_owned(), info.code, info.message);
            fatal.detail = info.detail;
            PgWireError::UserError(Box::new(fatal))
        };
        // As in Postgres, the role before the database.
        let auth = crate::roles::current();
        let role = crate::roles::login(&auth, &user).map_err(fatal)?;
        // As in Postgres, the database defaults to the user's name.
        let db = metadata.get("database").unwrap_or(&user);
        if *db != self.database {
            return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                "FATAL".to_owned(),
                "3D000".to_owned(),
                format!("database \"{db}\" does not exist"),
            ))));
        }
        let registration = self.sessions.register(
            &self.session,
            (pid, secret.to_bytes()),
            &user,
            &client.socket_addr().to_string(),
            db,
        );
        self.session
            .name_application(metadata.get("application_name").map_or("", String::as_str));
        // The session extensions, and the registration with them, go when the connection does.
        client.session_extensions().insert(registration);
        // Counted on every aggregator, this connection included, as Postgres counts its backends.
        if role.connlimit >= 0 && !role.superuser {
            let count = self.sessions.count(Some(&user)).await.map_err(fatal)?;
            if count > role.connlimit as usize {
                return Err(fatal(anyhow!(Refusal::new(
                    "53300",
                    format!("too many connections for role \"{user}\"")
                ))));
            }
        }
        // As Postgres's CheckMyDatabase, after the role's limit: CONNECT, which a superuser holds.
        {
            use crate::privileges::{CONNECT, Class, DATABASE, object_mask};
            let database = auth.object(Class::Database, DATABASE);
            if object_mask(&auth, role.oid, Class::Database, &database, CONNECT, false) == 0 {
                return Err(fatal(anyhow!(
                    Refusal::new("42501", format!("permission denied for database \"{db}\""))
                        .detail("User does not have CONNECT privilege.")
                )));
            }
            // Every session counts, a superuser's too, but a superuser is let in.
            let limit = auth.database().connlimit;
            if limit >= 0 && !role.superuser {
                let count = self.sessions.count(None).await.map_err(fatal)?;
                if count > limit as usize {
                    return Err(fatal(anyhow!(Refusal::new(
                        "53300",
                        format!("too many connections for database \"{db}\"")
                    ))));
                }
            }
        }
        // As Postgres, a startup parameter SET would refuse fails the connection.
        let mut settings =
            Settings::new(client.metadata(), &auth.defaults(role.oid), role.superuser)
                .map_err(fatal)?;
        settings.identify(self.session.id, pid, client.socket_addr(), self.server);
        client.set_client_encoding(Some(Arc::new(settings.client_encoding())));
        let reports = {
            let mut session = lock(&self.settings);
            *session = settings;
            session.reports()
        };
        // pgwire reported its defaults; the session's own values follow, which the client keeps.
        for (name, value) in reports {
            client
                .feed(PgWireBackendMessage::ParameterStatus(ParameterStatus::new(
                    name, value,
                )))
                .await?;
        }
        client
            .send(PgWireBackendMessage::ReadyForQuery(ReadyForQuery::new(
                TransactionStatus::Idle,
            )))
            .await?;
        client.set_state(PgWireConnectionState::ReadyForQuery);
        Ok(())
    }
}

pub struct Handler {
    state: Arc<State>,
    preparer: Arc<Preparer>,
    block: Arc<Mutex<Block>>,
    /// DECLARE's cursors (D62).
    cursors: Arc<std::sync::Mutex<Cursors>>,
    /// PREPARE's statements (D110).
    prepares: Arc<std::sync::Mutex<Prepares>>,
    /// The COPY FROM STDIN whose data the client is sending.
    copy: Mutex<Option<CopyIn>>,
    settings: Arc<std::sync::Mutex<Settings>>,
    /// Its cancel is notified by a cancel request or KILL for this connection.
    session: Arc<Session>,
}

/// The connection's outgoing messages, for a statement that sends its own (COPY TO STDOUT).
type Out<'a> = dyn Sink<PgWireBackendMessage, Error = PgWireError> + Send + Unpin + 'a;

/// The connection's transaction state. Dropping the handler with a block open (the client
/// disconnected) drops its leaf transactions, which closes their connections and rolls back.
enum Block {
    /// Every statement commits on its own.
    None,
    /// Inside BEGIN ... COMMIT.
    Open(Arc<TxBlock>),
    /// A statement in the block failed; only COMMIT, ROLLBACK or ROLLBACK TO SAVEPOINT is
    /// accepted. The block is kept, its leaf transactions open, while it has a savepoint to
    /// roll back to; else it was rolled back.
    Failed(Option<Arc<TxBlock>>),
}

impl Block {
    /// The block, or None for an implicit one, which SAVEPOINT does not count (D59).
    fn explicit(&self) -> &Block {
        match self {
            Block::Open(open) if open.is_implicit() => &Block::None,
            block => block,
        }
    }
}

#[async_trait]
impl SimpleQueryHandler for Handler {
    /// A query whose text does not convert from the client's encoding fails as a statement of
    /// it would, as Postgres converts it as it reads the message.
    async fn on_query<C>(&self, client: &mut C, query: Query) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let Some(invalid) = query.invalid else {
            return self._on_query(client, query).await;
        };
        self.fail(&mut *self.lock_block().await).await;
        let status = client.transaction_status().to_error_state();
        client.set_transaction_status(status);
        client
            .feed(PgWireBackendMessage::ErrorResponse(
                ErrorInfo::from(invalid).into(),
            ))
            .await?;
        client
            .send(PgWireBackendMessage::ReadyForQuery(ReadyForQuery::new(
                status,
            )))
            .await?;
        Ok(())
    }

    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        // One query at a time per connection; the lock only gives `do_query` mutable access.
        let mut block = self.lock_block().await;
        let _busy = self.session.busy(query);
        if let Some(statement) = rebalance::parse(query) {
            let ran = self.cluster_statement(statement, &block).await;
            return Ok(vec![match ran {
                Ok(response) => response,
                Err(e) => {
                    self.fail(&mut block).await;
                    error_response(&e)
                }
            }]);
        }
        let statements = match pgcatalog::parse(query) {
            Ok(statements) => statements,
            Err(e) => {
                self.fail(&mut block).await;
                let info = positioned(error_info(&e), &e, query);
                return Ok(vec![Response::Error(Box::new(info))]);
            }
        };
        let protocol = protocol_statements(client.portal_store().as_any());
        let mut out = client.sink_map_err(PgWireError::from);
        let mut responses = Vec::with_capacity(statements.len());
        let count = statements.len();
        for (i, statement) in statements.into_iter().enumerate() {
            // As in Postgres, the statements of a query string commit together, unless they
            // end or begin a block themselves; after a COMMIT the rest commit together (D59).
            if i + 1 < count && matches!(*block, Block::None) {
                *block = Block::Open(Arc::new(self.new_block().implicitly()));
            }
            // COPY TO sends its rows while it runs, and pgwire sends the responses of the
            // statements before it only once the whole string has run.
            let ran = if i > 0 && matches!(statement, Statement::Copy { to: true, .. }) {
                Err(anyhow!(Refusal::unsupported(
                    "COPY TO STDOUT must be the first statement of a query string"
                )))
            } else {
                // Boxed, as run is: a debug build's stack has no room for it inline.
                Box::pin(crate::cursor::scoped(
                    self.cursors.clone(),
                    crate::prepare::scoped(
                        self.prepares.clone(),
                        protocol.clone(),
                        self.run(
                            &mut out,
                            &mut responses,
                            &mut block,
                            statement,
                            i + 1 == count,
                            None,
                        ),
                    ),
                ))
                .await
            };
            match ran {
                Ok(response) => responses.push(response),
                Err(e) => {
                    // An implicit block rolls back, the statements before the error with it.
                    self.fail(&mut block).await;
                    let info = positioned(self.error_info(&e), &e, query);
                    responses.push(Response::Error(Box::new(info)));
                    break;
                }
            }
        }
        // A COPY FROM STDIN ends with its data, which comes after (on_copy_done).
        if !matches!(responses.last(), Some(Response::CopyIn(_)))
            && let Err(e) = self.end_implicit(&mut block).await
        {
            responses.push(error_response(&e));
        }
        // A COMMIT or ROLLBACK in the string closed the block's portals, as in Postgres.
        if matches!(*block, Block::None) {
            client.portal_store().clear_portals();
        }
        if prepares(&self.prepares).take_all() {
            client.portal_store().clear_statements();
        }
        responses.extend(self.reports());
        self.use_encoding(client);
        Ok(responses)
    }
}

// The extended protocol runs the statement the simple protocol would, with the client's values in
// its placeholders. As in Postgres, an error in any of its messages fails an open block, and
// pgwire skips the messages that follow until Sync.
#[async_trait]
impl ExtendedQueryHandler for Handler {
    type Statement = Prepared;
    type QueryParser = Preparer;

    fn query_parser(&self) -> Arc<Preparer> {
        self.preparer.clone()
    }

    async fn on_parse<C>(&self, client: &mut C, message: Parse) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if let Some(invalid) = message.invalid {
            let invalid = PgWireError::UserError(Box::new(invalid.into()));
            return self.failing(Err(invalid)).await;
        }
        let parsed = StoredStatement::parse(client, &message, self.preparer.clone()).await;
        let statement = self.failing(parsed).await?;
        client.portal_store().put_statement(Arc::new(statement));
        client
            .send(PgWireBackendMessage::ParseComplete(ParseComplete::new()))
            .await?;
        Ok(())
    }

    async fn on_bind<C>(&self, client: &mut C, message: Bind) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let encoding = lock(&self.settings).client_encoding();
        let portal = self.failing(portal(client, &message, encoding)).await?;
        let refused = self.bind_refusal(&portal).await;
        self.failing(refused.map_or(Ok(()), |e| {
            Err(PgWireError::UserError(Box::new(error_info(&e))))
        }))
        .await?;
        client.portal_store().put_portal(Arc::new(portal));
        client
            .send(PgWireBackendMessage::BindComplete(BindComplete::new()))
            .await?;
        Ok(())
    }

    /// Sync ends the implicit block of the statements since the last one (D59): an error
    /// committing it comes before ReadyForQuery.
    async fn on_sync<C>(&self, client: &mut C, _message: PgSync) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        client.portal_store().rm_portal(DEFAULT_NAME);
        let mut block = self.lock_block().await;
        let ended = self.end_implicit(&mut block).await;
        // As in Postgres, a transaction's end closes its portals: outside a block, every Sync.
        if matches!(*block, Block::None) {
            client.portal_store().clear_portals();
        }
        drop(block);
        self.use_encoding(client);
        if let Err(e) = ended {
            client
                .send(PgWireBackendMessage::ErrorResponse(error_info(&e).into()))
                .await?;
        }
        let reports = lock(&self.settings).reports();
        for (name, value) in reports {
            client
                .feed(PgWireBackendMessage::ParameterStatus(ParameterStatus::new(
                    name, value,
                )))
                .await?;
        }
        client
            .send(PgWireBackendMessage::ReadyForQuery(ReadyForQuery::new(
                client.transaction_status(),
            )))
            .await?;
        client.flush().await?;
        Ok(())
    }

    async fn on_describe<C>(&self, client: &mut C, message: Describe) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        // A cursor is a portal in Postgres, and psycopg 3 describes its server-side cursor as one
        // (D62).
        let cursor = match (message.target_type, message.name.as_deref()) {
            (TARGET_TYPE_BYTE_PORTAL, Some(name))
                if client.portal_store().get_portal(name).is_none() =>
            {
                cursors(&self.cursors).schema(name)
            }
            _ => None,
        };
        if let Some(schema) = cursor {
            let described = async {
                let fields = pg_fields(&schema, &Format::UnifiedText, self.format_options())?;
                send_describe_response(client, &DescribePortalResponse::new(fields)).await
            }
            .await;
            return self.failing(described).await;
        }
        let described = self._on_describe(client, message).await;
        self.failing(described).await
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Prepared>,
        max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if portal.statement.statement.cluster {
            return self.execute_cluster_statement(portal).await;
        }
        let Some(statement) = portal.statement.statement.statement.clone() else {
            return Ok(Response::EmptyQuery);
        };
        let mut block = self.lock_block().await;
        let _busy = self.session.busy(&statement.to_string());
        // Statements up to Sync commit together, as in Postgres (D59). A lone one (Sync next)
        // needs no block: the fast path writes without one.
        if matches!(*block, Block::None) && !client.sync_follows() {
            *block = Block::Open(Arc::new(self.new_block().implicitly()));
        }
        let protocol = protocol_statements(client.portal_store().as_any());
        let mut out = client.sink_map_err(PgWireError::from);
        let mut notices = Vec::new();
        let ran = Box::pin(IN_ORDER.scope(
            max_rows > 0,
            crate::cursor::scoped(
                self.cursors.clone(),
                crate::prepare::scoped(
                    self.prepares.clone(),
                    protocol,
                    self.run(
                        &mut out,
                        &mut notices,
                        &mut block,
                        statement,
                        true,
                        Some(portal),
                    ),
                ),
            ),
        ))
        .await;
        for notice in notices {
            if let Response::Notice(notice) = notice {
                out.send(PgWireBackendMessage::NoticeResponse((*notice).into()))
                    .await?;
            }
        }
        drop(out);
        if prepares(&self.prepares).take_all() {
            client.portal_store().clear_statements();
        }
        self.use_encoding(client);
        match ran {
            Ok(response) => Ok(response),
            Err(e) => {
                self.fail(&mut block).await;
                let info = self.error_info(&e);
                let info = match &portal.statement.statement.sql {
                    Some(sql) => positioned(info, &e, sql),
                    None => info,
                };
                Err(PgWireError::UserError(Box::new(info)))
            }
        }
    }
}

impl Handler {
    /// Runs one of rebalance.rs's statements, outside any block: it commits each move itself, as
    /// DDL does.
    async fn cluster_statement(
        &self,
        statement: Result<rebalance::Statement>,
        block: &Block,
    ) -> Result<Response> {
        let statement = statement?;
        let user = lock(&self.settings).current_user().to_owned();
        crate::access::superuser_only(&user, statement.name())?;
        ensure!(
            matches!(block, Block::None),
            Refusal::new(
                "25001",
                format!("{} cannot run inside a transaction block", statement.name())
            )
        );
        let moved = rebalance::run(&self.state, &statement).await?;
        Ok(Response::Execution(match statement {
            rebalance::Statement::Rebalance | rebalance::Statement::RebalanceTo { .. } => {
                Tag::new("REBALANCE").with_rows(moved)
            }
            rebalance::Statement::RemoveLeaf(_) => Tag::new("REMOVE LEAF").with_rows(moved),
            rebalance::Statement::AddLeaf(_) => Tag::new("ADD LEAF"),
            rebalance::Statement::DropLeaf(_) => Tag::new("DROP LEAF"),
            rebalance::Statement::Split => Tag::new("SPLIT PARTITIONS").with_rows(moved),
            rebalance::Statement::Backup(_) => Tag::new("BACKUP DATABASE"),
            rebalance::Statement::Restore(_) => Tag::new("RESTORE DATABASE"),
            rebalance::Statement::Milestone(_) => Tag::new("CREATE MILESTONE"),
        }))
    }

    /// Execute of one of rebalance.rs's statements: its text with the values bound in place of
    /// $1, $2, ..., each as a quoted string.
    async fn execute_cluster_statement(&self, portal: &Portal<Prepared>) -> PgWireResult<Response> {
        let sql = portal
            .statement
            .statement
            .sql
            .as_deref()
            .expect("Parse keeps a cluster statement's text");
        let mut block = self.lock_block().await;
        let _busy = self.session.busy(sql);
        let values: Result<Vec<&str>> = (portal.parameters.iter().enumerate())
            .map(|(i, value)| {
                let value = value.as_deref().ok_or_else(|| {
                    Refusal::new(
                        "22004",
                        format!(
                            "parameter ${} is null; it stands for a quoted string",
                            i + 1
                        ),
                    )
                })?;
                std::str::from_utf8(value).map_err(|_| {
                    anyhow!(Refusal::new(
                        "22021",
                        format!("parameter ${} is not valid UTF8", i + 1)
                    ))
                })
            })
            .collect();
        let ran = match values {
            Ok(values) => {
                let statement = rebalance::parse(&rebalance::bind(sql, &values))
                    .expect("bound, it is the statement Parse found");
                self.cluster_statement(statement, &block).await
            }
            Err(e) => Err(e),
        };
        match ran {
            Ok(response) => Ok(response),
            Err(e) => {
                self.fail(&mut block).await;
                Err(PgWireError::UserError(Box::new(self.error_info(&e))))
            }
        }
    }

    /// After an error inside a block, as in Postgres, only COMMIT (which then rolls back),
    /// ROLLBACK or ROLLBACK TO SAVEPOINT is accepted.
    async fn fail(&self, block: &mut Block) {
        *block = match mem::replace(block, Block::None) {
            // Postgres rolls an implicit block back and goes on outside any (D59).
            Block::Open(open) if open.is_implicit() => {
                self.abandon(open).await;
                Block::None
            }
            // Its leaf transactions stay open, some perhaps aborted, for ROLLBACK TO to recover.
            Block::Open(open) if open.has_savepoints() => Block::Failed(Some(open)),
            // Rolled back now; the session's SETs too, which no statement reads before the
            // client's ROLLBACK.
            Block::Open(open) => {
                self.abandon(open).await;
                Block::Failed(None)
            }
            other => other,
        };
    }

    /// Ends a block without committing, its SETs with it (D60).
    async fn abandon(&self, open: Arc<TxBlock>) {
        abandon(open).await;
        lock(&self.settings).end(false);
        cursors(&self.cursors).end(false);
    }

    /// Commits a block, returning its DDL's catalog changes, published by the caller once the
    /// block is gone (D58). Its SETs last, unless the commit fails, which rolls them back (D60).
    async fn commit_block(&self, open: Arc<TxBlock>) -> Result<Vec<crate::ddl::Change>> {
        let committed = commit_block(&self.state, open).await;
        lock(&self.settings).end(committed.is_ok());
        cursors(&self.cursors).end(committed.is_ok());
        committed
    }

    /// CREATE [OR REPLACE] VIEW (D63): the query planned in the client's session names and types
    /// the columns, as Postgres fixes them at CREATE VIEW.
    async fn create_view(
        &self,
        create: CreateView,
        block: Option<&Arc<TxBlock>>,
        portal: Option<&Portal<Prepared>>,
    ) -> Result<Response> {
        ensure!(
            !create.materialized && !create.temporary,
            Refusal::unsupported("materialized and temporary views are not supported")
        );
        let planned = self
            .plan(Statement::Query(create.query.clone()), block, portal)
            .await?;
        let fields = planned.schema().fields();
        ensure!(
            create.columns.len() <= fields.len(),
            Refusal::new(
                "42601",
                "CREATE VIEW specifies more column names than columns"
            )
        );
        let columns: Vec<String> = fields
            .iter()
            .enumerate()
            .map(|(i, f)| {
                create.columns.get(i).map_or_else(
                    || crate::names::display(f.name()).to_owned(),
                    |c| ddl::column_name(&c.name),
                )
            })
            .collect();
        for (i, c) in columns.iter().enumerate() {
            ensure!(
                !columns[..i].contains(c),
                Refusal::new("42701", format!("column \"{c}\" specified more than once"))
            );
        }
        let ctes: Vec<String> = create
            .query
            .with
            .iter()
            .flat_map(|w| w.cte_tables.iter().map(|c| ddl::column_name(&c.alias.name)))
            .collect();
        let depends = ddl::view_depends(&create.query, &ctes);
        let (session, _) = planned.into_parts();
        ddl::create_view(
            &self.state,
            block.map(|b| &**b),
            &session,
            create.name,
            columns,
            create.query.to_string(),
            depends,
            create.or_replace,
        )
        .await?;
        Ok(Response::Execution(Tag::new("CREATE VIEW")))
    }

    /// CREATE TABLE … AS and SELECT … INTO: the table, then the query's rows, which commit
    /// together as in Postgres: in the client's block, or in one of their own.
    async fn create_table_as(
        &self,
        mut create: CreateTable,
        block: Option<&Arc<TxBlock>>,
        portal: Option<&Portal<Prepared>>,
    ) -> Result<Response> {
        let query = create.query.take().expect("CREATE TABLE AS has a query");
        let no_data = ddl::take_mark(&mut create, ddl::NO_DATA);
        let own = block.is_none().then(|| Arc::new(self.new_block()));
        let block = block.or(own.as_ref());
        let ran = async {
            let planned = self
                .plan(Statement::Query(query.clone()), block, portal)
                .await?;
            let typmods =
                crate::pgcatalog::column_typmods(&self.state.ctx, planned.logical_plan()).await?;
            ddl::query_columns(&mut create, planned.schema().as_arrow(), &typmods)?;
            let name = create.name.clone();
            if !ddl::create_table(&self.state, block.map(|b| &**b), create).await? || no_data {
                return Ok(None);
            }
            let mut insert = Parser::parse_sql(
                &PostgreSqlDialect {},
                &format!("INSERT INTO {name} SELECT 1"),
            )?
            .pop()
            .context("CREATE TABLE AS's INSERT")?;
            if let Statement::Insert(insert) = &mut insert {
                insert.source = Some(query);
            }
            Ok(Some(self.modify(insert, block, portal, None).await?))
        }
        .await;
        let rows = match (own, ran) {
            (Some(own), Ok(rows)) => {
                let changes = commit_block(&self.state, own).await?;
                publish(&self.state, changes).await?;
                rows
            }
            (Some(own), Err(e)) => {
                abandon(own).await;
                return Err(e);
            }
            (None, ran) => ran?,
        };
        Ok(Response::Execution(match rows {
            Some(rows) => Tag::new("SELECT").with_rows(rows),
            None => Tag::new("CREATE TABLE AS"),
        }))
    }

    /// access::check, in a session of the client's: a superuser needs none.
    async fn check_access(
        &self,
        statement: &Statement,
        block: Option<&Arc<TxBlock>>,
    ) -> Result<()> {
        if crate::access::exempt()? {
            return Ok(());
        }
        let session = session(&self.state, block, snapshot(&self.settings)).await;
        crate::access::check(&self.state, block, &session, statement).await
    }

    /// DECLARE: the query runs to its end now, its rows kept for FETCH (cursor.rs).
    async fn declare(
        &self,
        stmts: Vec<Declare>,
        block: &Block,
        portal: Option<&Portal<Prepared>>,
    ) -> Result<Response> {
        let [declare] = &stmts[..] else {
            bail!(Refusal::unsupported("DECLARE takes one cursor"));
        };
        let (Some(DeclareType::Cursor), Some(query), [name]) = (
            &declare.declare_type,
            &declare.for_query,
            &declare.names[..],
        ) else {
            bail!(Refusal::unsupported(
                "DECLARE declares a cursor: DECLARE name CURSOR FOR query"
            ));
        };
        ensure!(
            declare.binary != Some(true),
            Refusal::unsupported("BINARY cursors are not supported")
        );
        let hold = declare.hold == Some(true);
        let open = match block {
            Block::Open(open) => Some(open),
            _ => None,
        };
        // As in Postgres, an implicit block counts; WITH HOLD is a transaction of its own.
        ensure!(
            open.is_some() || hold,
            Refusal::new(
                "25P01",
                "DECLARE CURSOR can only be used in transaction blocks"
            )
        );
        let name = cursor::name(name);
        if cursors(&self.cursors).schema(&name).is_some() {
            bail!(Refusal::new(
                "42P03",
                format!("cursor \"{name}\" already exists")
            ));
        }
        // DECLARE runs outside `execute`'s scope of the client's roles.
        let user = lock(&self.settings).current_user().to_owned();
        let auth = crate::roles::of_block(open.map(|o| &**o));
        let statement = Statement::Query(query.clone());
        crate::roles::scoped(auth, user, self.check_access(&statement, open)).await?;
        // pg_cursors': the query string that declared it, and when.
        let declared = (
            (self.session.query()).unwrap_or_else(|| query.to_string().into()),
            SystemTime::now(),
        );
        let mut cancelled = Box::pin(self.session.cancel.clone().notified_owned());
        let started = async {
            let df = self
                .plan(Statement::Query(query.clone()), open, portal)
                .await?;
            let schema = Arc::new(df.schema().as_arrow().clone());
            let (session, plan) = df.into_parts();
            let (first, rest) = start_query(session, &plan, true, false).await?;
            anyhow::Ok((schema, first, rest))
        };
        let (schema, first, rest) = tokio::select! {
            biased;
            () = &mut cancelled => bail!(PgWireError::QueryCanceled),
            started = started => started?,
        };
        // What computing a row raises goes out with the FETCH that reads it, as Postgres's.
        let mut writer = cursor::Writer::new(&schema)?;
        let mut executed = take_executed();
        for batch in first {
            write_noticed(&mut writer, &batch, mem::take(&mut executed))?;
        }
        let mut batches = stream::iter(rest).flatten();
        loop {
            let at = raised_count();
            let batch = tokio::select! {
                biased;
                () = &mut cancelled => bail!(PgWireError::QueryCanceled),
                batch = batches.next() => batch,
            };
            let raised = take_raised_since(at);
            let Some(batch) = batch else {
                writer.raised(writer.rows(), raised);
                break;
            };
            match batch {
                Ok(batch) => write_noticed(&mut writer, &batch, raised)?,
                Err(e) => {
                    raise_infos(raised);
                    return Err(e.into());
                }
            }
        }
        let depth = open.map_or(0, |open| open.depth());
        let cursor = writer.finish(declare.scroll, hold, depth, open.is_some(), declared)?;
        cursors(&self.cursors).declare(name, cursor);
        Ok(Response::Execution(Tag::new("DECLARE CURSOR")))
    }

    /// Applies set_config() calls, returning the query that answers them: each call's value,
    /// in a column named as Postgres names it.
    fn set_config(&self, calls: Vec<SetConfig>, block: &Block) -> Result<Statement> {
        let open = matches!(block, Block::Open(_));
        let mut columns = Vec::with_capacity(calls.len());
        for call in calls {
            if let Some(identity) = crate::roles::identity_config(&call.name, &call.value) {
                self.set_identity(identity, call.local, block)?;
                let value = lock(&self.settings).value_of(&call.name)?;
                columns.push((value, call.column));
                continue;
            }
            let mut settings = lock(&self.settings);
            // As Postgres, without the WARNING SET LOCAL gets outside a block.
            let skipped = settings.assign(&call.name, Some(&call.value), call.local, open)?;
            let value = match skipped {
                true => call.value,
                false => settings.value_of(&call.name)?,
            };
            columns.push((value, call.column));
        }
        set_config_query(columns)
    }

    /// SET ROLE or SET SESSION AUTHORIZATION, if roles.rs allows it. Returns true for LOCAL
    /// outside a block, which Postgres warns of and does not apply.
    fn set_identity(&self, identity: Identity, local: bool, block: &Block) -> Result<bool> {
        let open = match block {
            Block::Open(open) => Some(&**open),
            _ => None,
        };
        let auth = crate::roles::of_block(open);
        let mut settings = lock(&self.settings);
        let (session, role, superuser) =
            crate::roles::switch(&auth, identity, settings.login(), settings.session_user())?;
        Ok(settings.set_identity(session.as_deref(), &role, superuser, local, open.is_some()))
    }

    /// Who runs a role statement (roles.rs).
    fn who(&self) -> crate::roles::Who {
        let settings = lock(&self.settings);
        let state = self.state.ctx.state();
        let catalog = &state.config().options().catalog;
        crate::roles::Who {
            current: settings.current_user().to_owned(),
            session: settings.session_user().to_owned(),
            zone: settings.zone(),
            date_style: settings.value_of("DateStyle").unwrap_or_default(),
            values: settings.snapshot().values.0,
            database: catalog.default_catalog.clone(),
        }
    }

    /// The options rows are encoded with: the session's zone, which encode_rows writes
    /// timestamptz values in, and its DateStyle and IntervalStyle (D61). None when they are the
    /// encoders' defaults.
    fn format_options(&self) -> Option<Arc<pgwire::types::format::FormatOptions>> {
        lock(&self.settings).format_options().map(Arc::new)
    }

    /// ParameterStatus for each reported parameter whose value changed since the client was
    /// told, as Postgres sends before ReadyForQuery.
    fn reports(&self) -> Vec<Response> {
        let reports = lock(&self.settings).reports();
        reports
            .into_iter()
            .map(|(name, value)| Response::ParameterStatus(name, value))
            .collect()
    }

    /// Commits the implicit block, if one is open (D59), publishing its DDL.
    async fn end_implicit(&self, block: &mut Block) -> Result<()> {
        if !matches!(&*block, Block::Open(open) if open.is_implicit()) {
            return Ok(());
        }
        let Block::Open(open) = mem::replace(block, Block::None) else {
            unreachable!("matched above");
        };
        let changes = self.commit_block(open).await?;
        publish(&self.state, changes).await
    }

    /// The response of a COMMIT or ROLLBACK that ended the block; AND CHAIN begins the next one
    /// at once, which keeps the client in a block. strata's blocks have no characteristics to
    /// carry over: every one is REPEATABLE READ, READ WRITE.
    fn ended(&self, block: &mut Block, chain: bool, tag: &str) -> Response {
        if chain {
            *block = Block::Open(Arc::new(self.new_block()));
            Response::TransactionStart(Tag::new(tag))
        } else {
            Response::TransactionEnd(Tag::new(tag))
        }
    }

    fn new_block(&self) -> TxBlock {
        let pools = self.state.cluster.all_leaves().map(|l| l.pool.clone());
        TxBlock::new(
            pools.collect(),
            self.state.coordinator.fence().clone(),
            self.state.coordinator.tag(),
            self.state.cluster.map(),
        )
    }
}

/// Commits a block, returning its DDL's catalog changes, published by the caller once the block is
/// gone (D58).
async fn commit_block(state: &State, open: Arc<TxBlock>) -> Result<Vec<crate::ddl::Change>> {
    let open =
        Arc::try_unwrap(open).map_err(|_| anyhow!("the transaction block is still in use"))?;
    open.commit(&state.coordinator).await
}

/// Committed: the block's tables are every session's now.
async fn publish(state: &State, changes: Vec<crate::ddl::Change>) -> Result<()> {
    state.catalog_apply(changes).await
}

/// As in Postgres, AND CHAIN outside a block, or in an implicit one, is an error rather than
/// the WARNING the plain statement gets.
fn chained(block: &Block, statement: &str) -> Result<()> {
    ensure!(
        !matches!(block, Block::None),
        Refusal::new(
            "25P01",
            format!("{statement} AND CHAIN can only be used in transaction blocks")
        )
    );
    Ok(())
}

/// One call of `SELECT set_config(name, value, is_local), ...`.
struct SetConfig {
    name: String,
    value: String,
    local: bool,
    column: String,
}

/// The query that answers set_config() calls with `(value, column)`.
fn set_config_query(columns: Vec<(String, String)>) -> Result<Statement> {
    let columns: Vec<String> = columns
        .iter()
        .map(|(value, column)| {
            format!(
                "'{}' AS \"{}\"",
                value.replace('\'', "''"),
                column.replace('"', "\"\"")
            )
        })
        .collect();
    let sql = format!("SELECT {}", columns.join(", "));
    Parser::parse_sql(&PostgreSqlDialect {}, &sql)?
        .pop()
        .context("set_config's query")
}

/// `SELECT set_config(...), ...` with constant arguments and nothing else, the form PostgREST and
/// row-level-security setups send. set_config() changes the session, which no DataFusion function
/// can; elsewhere strata does not know it.
fn set_config_calls(statement: &Statement) -> Option<Vec<SetConfig>> {
    let Statement::Query(query) = statement else {
        return None;
    };
    let SetExpr::Select(select) = &*query.body else {
        return None;
    };
    if !select.from.is_empty() || select.selection.is_some() || query.order_by.is_some() {
        return None;
    }
    let text = |arg: &FunctionArg| match arg {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(v))) => match &v.value {
            SqlValue::SingleQuotedString(s) => Some(s.clone()),
            SqlValue::Boolean(b) => Some(b.to_string()),
            _ => None,
        },
        _ => None,
    };
    select
        .projection
        .iter()
        .map(|item| {
            let (expr, alias) = match item {
                SelectItem::UnnamedExpr(expr) => (expr, None),
                SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias.value.clone())),
                _ => return None,
            };
            let Expr::Function(f) = expr else {
                return None;
            };
            let FunctionArguments::List(list) = &f.args else {
                return None;
            };
            if !f.name.to_string().eq_ignore_ascii_case("set_config") || list.args.len() != 3 {
                return None;
            }
            let [name, value, local] = [0, 1, 2].map(|i| text(&list.args[i]));
            Some(SetConfig {
                name: name?.to_ascii_lowercase(),
                value: value?,
                local: local?.parse().ok()?,
                column: alias.unwrap_or_else(|| "set_config".to_owned()),
            })
        })
        .collect()
}

/// What the statement running raised and has not sent yet. Shared, not the task's own: DataFusion
/// runs a plan's partitions in tasks it spawns (`NoticeTracer`), and a streamed result's rows are
/// read after the statement's task has returned its response.
#[derive(Clone, Debug, Default)]
pub(crate) struct Raised {
    notices: Vec<ErrorInfo>,
    /// The keys of the WARNINGs raised once (`raise_warning_once`).
    once: HashSet<String>,
    /// Where the notices of the statement's rows begin (`executing`).
    executing: Option<usize>,
    /// What computing the rows of a result read to its end raised (`start`).
    held: ByRow,
    /// The query string running, where `raise_literal_notice` finds its literals.
    sql: Option<Arc<str>>,
}

impl Raised {
    fn add(&mut self, other: Raised) {
        self.notices.extend(other.notices);
        self.once.extend(other.once);
    }
}

type Notices = Arc<std::sync::Mutex<Raised>>;

tokio::task_local! {
    /// The NOTICEs of the statement running in this task (`raise_notice`).
    static NOTICES: Notices;
    /// Set for an Execute of a portal's first rows (a row limit): its result's partitions are
    /// computed one after another in the statement's task, so that what computing a batch
    /// raised is that batch's, not what the other partitions' tasks raised meanwhile.
    static IN_ORDER: bool;
}

fn raised(notices: &Notices) -> std::sync::MutexGuard<'_, Raised> {
    notices.lock().unwrap_or_else(|e| e.into_inner())
}

fn take_notices(notices: &Notices) -> Vec<ErrorInfo> {
    mem::take(&mut raised(notices).notices)
}

/// Runs a statement's `f` of the query string `sql` with NOTICES of its own, which go out before
/// its response.
async fn noticed<T>(
    notices: &mut Vec<Response>,
    sql: Option<Arc<str>>,
    f: impl Future<Output = T>,
) -> T {
    let raised = Notices::new(std::sync::Mutex::new(Raised {
        sql,
        ..Raised::default()
    }));
    let value = NOTICES.scope(raised.clone(), f).await;
    let raised = take_notices(&raised).into_iter();
    notices.extend(raised.map(|n| Response::Notice(Box::new(n))));
    value
}

/// Marks where the statement begins computing its rows: what it raises from here comes with them
/// (`take_executed`).
fn executing() {
    let _ = NOTICES.try_with(|n| {
        let mut raised = raised(n);
        raised.executing = Some(raised.notices.len());
    });
}

/// What the statement raised since `executing`, taken from its NOTICES.
fn take_executed() -> Vec<ErrorInfo> {
    NOTICES
        .try_with(|n| {
            let mut raised = raised(n);
            let at = raised
                .executing
                .take()
                .map_or(raised.notices.len(), |at| at.min(raised.notices.len()));
            raised.notices.split_off(at)
        })
        .unwrap_or_default()
}

/// What computing each row of a result read to its end raised, taken from the statement's NOTICES.
fn take_held() -> ByRow {
    NOTICES
        .try_with(|n| mem::take(&mut raised(n).held))
        .unwrap_or_default()
}

/// Notes what computing a batch of `rows` read to its end raised, by row.
fn hold_raised(notices: Vec<ErrorInfo>, rows: usize) {
    let _ = NOTICES.try_with(|n| raised(n).held.add(notices, rows));
}

/// How many notices the statement has raised and not sent.
fn raised_count() -> usize {
    NOTICES.try_with(|n| raised(n).notices.len()).unwrap_or(0)
}

/// What the statement raised since it had raised `at`, taken from its NOTICES.
fn take_raised_since(at: usize) -> Vec<ErrorInfo> {
    NOTICES
        .try_with(|n| {
            let mut raised = raised(n);
            let at = at.min(raised.notices.len());
            raised.notices.split_off(at)
        })
        .unwrap_or_default()
}

/// Raises `notices` again, taken from the statement's NOTICES to go out with a row.
fn raise_infos(notices: Vec<ErrorInfo>) {
    if !notices.is_empty() {
        let _ = NOTICES.try_with(|n| raised(n).notices.extend(notices));
    }
}

/// What computing rows raised, by the row each goes before: runs of rows, each with what its
/// first raised, as the rows of most results raise nothing.
#[derive(Clone, Debug, Default)]
struct ByRow(VecDeque<(usize, Vec<ErrorInfo>)>);

impl ByRow {
    /// The next `rows` rows, which raised `raised`: one each when there are as many, else all
    /// before the first. Postgres raises a row's as it computes that row; DataFusion computes a
    /// batch of rows at once.
    fn add(&mut self, raised: Vec<ErrorInfo>, rows: usize) {
        if rows == 0 {
        } else if raised.is_empty()
            && let Some((run, _)) = self.0.back_mut()
        {
            *run += rows;
        } else if raised.len() == rows {
            self.0.extend(raised.into_iter().map(|n| (1, vec![n])));
        } else {
            self.0.push_back((rows, raised));
        }
    }

    /// What the next row raised, that row gone.
    fn next(&mut self) -> Vec<ErrorInfo> {
        let Some((run, raised)) = self.0.front_mut() else {
            return Vec::new();
        };
        let raised = mem::take(raised);
        *run -= 1;
        if *run == 0 {
            self.0.pop_front();
        }
        raised
    }
}

/// What the rows to come raised as they were computed.
type Queued = Arc<std::sync::Mutex<ByRow>>;

fn queue(queued: &Queued) -> std::sync::MutexGuard<'_, ByRow> {
    queued.lock().unwrap_or_else(|e| e.into_inner())
}

/// Adds `notices` to the statement's `sink`.
fn raise_into(sink: &Notices, notices: Vec<ErrorInfo>) {
    if !notices.is_empty() {
        raised(sink).notices.extend(notices);
    }
}

/// The rows of `batch`, each raising the next of `queued` into `sink` as it is read: pgwire sends
/// what they raised before each.
fn noticed_rows(
    fields: Arc<Vec<FieldInfo>>,
    batch: RecordBatch,
    queued: Queued,
    sink: Notices,
) -> Box<dyn Iterator<Item = PgWireResult<DataRow>> + Send + Sync> {
    Box::new(encode_rows(fields, batch).inspect(move |_row| {
        raise_into(&sink, queue(&queued).next());
    }))
}

/// The batches of `rest`, each with what computing it raised.
fn noticed_batches(
    rest: SendableRecordBatchStream,
) -> impl futures::Stream<Item = (datafusion::error::Result<RecordBatch>, Vec<ErrorInfo>)> + Send {
    stream::unfold(rest, |mut rest| async move {
        let at = raised_count();
        let batch = rest.next().await?;
        Some(((batch, take_raised_since(at)), rest))
    })
}

/// Raises again what planning raised, for a statement that runs the plan it made; what it raised
/// once is raised, so running a call it could not fold raises no more.
/// Not one the statement has raised already: planning the shape that keeps the plan folds the
/// constant calls it optimizes again.
fn raise_again(planned: &Raised) {
    let _ = NOTICES.try_with(|n| {
        let mut raised = raised(n);
        let same = |a: &ErrorInfo, b: &ErrorInfo| {
            (a.severity == b.severity && a.code == b.code && a.message == b.message)
                && a.position == b.position
        };
        let mut planned = planned.clone();
        (planned.notices).retain(|p| !raised.notices.iter().any(|r| same(r, p)));
        raised.add(planned);
    });
}

/// Hands the statement's NOTICES to the tasks DataFusion spawns for it: a partition's WARNINGs
/// (xpath's on a column, jsonpath's precision) were lost with the task.
struct NoticeTracer;

impl JoinSetTracer for NoticeTracer {
    fn trace_future(
        &self,
        future: BoxFuture<'static, Box<dyn Any + Send>>,
    ) -> BoxFuture<'static, Box<dyn Any + Send>> {
        match NOTICES.try_with(Arc::clone) {
            Ok(notices) => Box::pin(NOTICES.scope(notices, future)),
            Err(_) => future,
        }
    }

    /// DataFusion's blocking closures read spill files and JSON files: none evaluates an
    /// expression, so none raises.
    fn trace_block(
        &self,
        f: Box<dyn FnOnce() -> Box<dyn Any + Send> + Send>,
    ) -> Box<dyn FnOnce() -> Box<dyn Any + Send> + Send> {
        f
    }
}

/// Installs `NoticeTracer`, once, before any statement runs.
pub fn trace_notices() {
    let _ = set_join_set_tracer(&NoticeTracer);
}

/// Sends Postgres's NOTICE `message` before the response of the statement running, as DDL does
/// for `IF EXISTS` and `CASCADE`. Outside a client's statement (a rebalance's DDL), nothing.
pub fn raise_notice(message: impl Into<String>, detail: Option<String>) {
    let mut notice = ErrorInfo::new("NOTICE".to_owned(), "00000".to_owned(), message.into());
    notice.detail = detail;
    let _ = NOTICES.try_with(|n| raised(n).notices.push(notice));
}

/// `raise_notice` with the SQLSTATE `code`.
pub fn raise_notice_code(code: &str, message: impl Into<String>, detail: Option<String>) {
    let mut notice = ErrorInfo::new("NOTICE".to_owned(), code.to_owned(), message.into());
    notice.detail = detail;
    let _ = NOTICES.try_with(|n| raised(n).notices.push(notice));
}

/// Sends Postgres's WARNING `message`, as `raise_notice` does a NOTICE.
pub fn raise_warning(message: impl Into<String>) {
    raise_warning_code("01000", message);
}

/// `raise_warning`, unless the statement raised `key`'s already: a call of constants Postgres
/// evaluates once, which DataFusion's simplifier evaluates again on each pass where it fails.
pub fn raise_warning_once(key: String, message: impl Into<String>) {
    if NOTICES
        .try_with(|n| raised(n).once.insert(key))
        .unwrap_or(true)
    {
        raise_warning(message);
    }
}

/// `raise_notice` of type `ty`'s input function reading the string literal `literal`, once for
/// the statement: Postgres's parser reads each literal once, pointing at it. One for each place
/// the query string has the literal (`literal_places`), each pointing there; where it has none (a
/// bound parameter's) or types it text first (`texted_literals`), one pointing nowhere if
/// `placeless`. `nth` tells an array literal's elements apart, each read by the input.
pub fn raise_literal_notice(
    ty: &str,
    literal: &str,
    nth: usize,
    message: impl Into<String>,
    placeless: bool,
) {
    let message = message.into();
    let _ = NOTICES.try_with(|n| {
        let mut raised = raised(n);
        if !raised
            .once
            .insert(format!("literal {literal}\n{nth}\n{message}"))
        {
            return;
        }
        let places = (raised.sql.as_deref())
            .map(|sql| literal_places(sql, literal, ty))
            .unwrap_or_default();
        let notice = |position: Option<usize>| {
            let mut notice =
                ErrorInfo::new("NOTICE".to_owned(), "00000".to_owned(), message.clone());
            notice.position = position.map(|p| p.to_string());
            notice
        };
        match places.is_empty() {
            true if placeless => raised.notices.push(notice(None)),
            true => {}
            false => (raised.notices).extend(places.into_iter().map(|p| notice(Some(p)))),
        }
    });
}

/// The positions of the string literals of `sql` whose text is `literal`, however quoted, as
/// Postgres counts them, but those the statement types text first or casts to another type than
/// `ty`; only those it casts to `ty` where it has any (`'', ''::tsquery`: the first is text).
fn literal_places(sql: &str, literal: &str, ty: &str) -> Vec<usize> {
    let texted = texted_places(sql);
    let (cast, other) = cast_places(sql, literal, ty);
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize_with_location();
    let lines = Lines::of(sql);
    (tokens.iter().flatten())
        .filter(|t| match &t.token {
            Token::SingleQuotedString(s) | Token::EscapedStringLiteral(s) => s == literal,
            Token::DollarQuotedString(d) => d.value == literal,
            _ => false,
        })
        .map(|t| (t.span.start.line, t.span.start.column))
        .filter(|at| !texted.contains(&(literal.to_owned(), *at)) && !other.contains(at))
        .filter(|at| cast.is_empty() || cast.contains(at))
        .filter_map(|at| lines.offset(at))
        .collect()
}

/// The places of the string literals `literal` of `sql` cast to type `ty`, and of those cast to
/// another type.
fn cast_places(sql: &str, literal: &str, ty: &str) -> (HashSet<Location>, HashSet<Location>) {
    use datafusion::sql::sqlparser::ast::{Visit, Visitor};
    struct Casts<'a> {
        literal: &'a str,
        ty: &'a str,
        cast: HashSet<Location>,
        other: HashSet<Location>,
    }
    impl Visitor for Casts<'_> {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            if let Expr::Cast {
                expr, data_type, ..
            } = expr
                && let Expr::Value(v) = expr.as_ref()
                && let SqlValue::SingleQuotedString(s)
                | SqlValue::EscapedStringLiteral(s)
                | SqlValue::DollarQuotedString(
                    datafusion::sql::sqlparser::ast::DollarQuotedString { value: s, .. },
                ) = &v.value
                && s == self.literal
            {
                let name = data_type.to_string().to_lowercase().replace('"', "");
                let at = (v.span.start.line, v.span.start.column);
                match name.strip_prefix("pg_catalog.").unwrap_or(&name) == self.ty {
                    true => self.cast.insert(at),
                    false => self.other.insert(at),
                };
            }
            ControlFlow::Continue(())
        }
    }
    let mut casts = Casts {
        literal,
        ty,
        cast: HashSet::new(),
        other: HashSet::new(),
    };
    if let Ok(statements) = Parser::parse_sql(&PostgreSqlDialect {}, sql) {
        let _ = statements.visit(&mut casts);
    }
    (casts.cast, casts.other)
}

/// `raise_warning` with the SQLSTATE `code`.
pub fn raise_warning_code(code: &str, message: impl Into<String>) {
    let warning = ErrorInfo::new("WARNING".to_owned(), code.to_owned(), message.into());
    let _ = NOTICES.try_with(|n| raised(n).notices.push(warning));
}

/// Postgres's WARNING for COMMIT or ROLLBACK outside a block, an implicit one included.
fn no_transaction() -> Response {
    notice_25p01("there is no transaction in progress")
}

fn notice_25p01(message: &str) -> Response {
    Response::Notice(Box::new(ErrorInfo::new(
        "WARNING".to_owned(),
        "25P01".to_owned(),
        message.to_owned(),
    )))
}

/// The values `portal` binds, as the fast path passes them to the leaf.
fn fast_params(portal: &Portal<Prepared>) -> fast::Params<'_> {
    fast::Params {
        types: &portal.statement.statement.parameters,
        values: &portal.parameters,
        format: &portal.parameter_format,
    }
}

/// The portal `message` binds; as in Postgres, the parameter count is checked here, and its
/// values are converted from the client's encoding.
fn portal<C>(
    client: &C,
    message: &Bind,
    encoding: crate::conversion::Client,
) -> PgWireResult<Portal<Prepared>>
where
    C: ClientPortalStore,
    C::PortalStore: PortalStore<Statement = Prepared>,
{
    let name = message.statement_name.as_deref().unwrap_or(DEFAULT_NAME);
    let statement = client
        .portal_store()
        .get_statement(name)
        .ok_or_else(|| PgWireError::StatementNotFound(name.to_owned()))?;
    let (given, wanted) = (
        message.parameters.len(),
        statement.statement.parameters.len(),
    );
    if given != wanted {
        return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".to_owned(),
            "08P01".to_owned(),
            format!(
                "bind message supplies {given} parameters, but the statement requires {wanted}"
            ),
        ))));
    }
    let mut portal = Portal::try_new(message, statement)?;
    crate::client_encoding::params_to_server(
        &mut portal.parameters,
        &portal.parameter_format,
        &portal.statement.statement.parameters,
        match portal.name.as_str() {
            DEFAULT_NAME => "",
            name => name,
        },
        encoding,
    )?;
    Ok(portal)
}

/// Parses and plans the statements of the extended protocol, for Describe. Execute plans them
/// again: a plan holds the catalog and the transaction block of the moment it was made.
pub struct Preparer {
    state: Arc<State>,
    settings: Arc<std::sync::Mutex<Settings>>,
    /// Describe of a FETCH gives its cursor's columns.
    cursors: Arc<std::sync::Mutex<Cursors>>,
    /// An EXECUTE is planned as the statement it runs.
    prepares: Arc<std::sync::Mutex<Prepares>>,
    /// The connection's block: Parse in a block with DDL plans against the block's tables (D58).
    block: Arc<Mutex<Block>>,
}

/// A statement of the extended protocol.
#[derive(Clone, Debug, Default)]
pub struct Prepared {
    /// None for an empty query string.
    statement: Option<Statement>,
    /// The types of $1, $2, ...: the client's own, else what the plan gives each placeholder,
    /// else text, as Postgres does for a placeholder nothing types.
    parameters: Vec<Type>,
    /// The columns the statement returns; None when it returns no rows.
    columns: Option<SchemaRef>,
    /// A SELECT's optimized plan, for Execute to reuse.
    plan: Option<Arc<CachedPlan>>,
    /// The text it was parsed from, which places an error Execute finds (DataFusion's analyzer
    /// checks the plan's types only then; Postgres refuses at Parse, with the place).
    sql: Option<Arc<str>>,
    /// When it was parsed: pg_prepared_statements's prepare_time. None only of pgwire's
    /// default, which nothing lists.
    time: Option<std::time::SystemTime>,
    /// One of rebalance.rs's statements, which `sql` holds: Execute binds its parameters into
    /// the text and runs it as the simple protocol does.
    cluster: bool,
}

impl Prepared {
    /// As pg_prepared_statements describes it, prepared by `text`.
    fn description(&self, text: Arc<str>) -> crate::prepare::Description {
        crate::prepare::Description {
            text,
            time: self.time.unwrap_or(std::time::UNIX_EPOCH),
            parameters: self.parameters.clone(),
            results: (self.columns.as_ref()).map(|s| {
                s.fields()
                    .iter()
                    .map(|f| crate::prepare::type_of(f))
                    .collect()
            }),
        }
    }

    pub fn has_plan(&self) -> bool {
        self.plan.is_some()
    }
}

/// A prepared SELECT's optimized plan, its placeholders still in it. Execute puts the bound values
/// in and plans the physical plan from it, skipping SQL planning and the logical optimizer, which
/// took most of a point SELECT's CPU in the aggregator (T14). Kept while the catalog stays the
/// same: the plan holds the table providers it was planned with.
#[derive(Debug)]
pub struct CachedPlan {
    /// `State::catalog_version` when the statement was planned.
    pub(crate) version: u64,
    pub(crate) plan: LogicalPlan,
    /// The type of each placeholder, $1 first.
    pub(crate) types: Vec<DataType>,
    /// The session's zone, which the plan's casts of local times went through (D61).
    pub(crate) zone: Option<String>,
    /// What planning raised, as folding a constant call (xpath's WARNINGs, a precision past 6):
    /// Postgres plans each statement it runs, raising them each time; this plan folded them
    /// once.
    pub(crate) raised: Raised,
}

impl CachedPlan {
    /// `plan` optimized, when values can go into its placeholders afterwards: it is `reusable`
    /// before and after the optimizer, every parameter has a typed placeholder, and the client
    /// declared no parameter of another type, whose value the coercion of a fresh plan converts.
    pub(crate) fn new(
        version: u64,
        session: &SessionState,
        plan: &LogicalPlan,
        declared: &[Option<Type>],
        parameters: usize,
    ) -> Option<Self> {
        if !reusable(plan) {
            return None;
        }
        // Optimizing folds constant calls; what they raise is the plan's (`raised`), pointing
        // into the statement's text.
        let optimized = Notices::new(std::sync::Mutex::new(Raised {
            sql: NOTICES.try_with(|n| raised(n).sql.clone()).ok().flatten(),
            ..Raised::default()
        }));
        let plan = NOTICES.sync_scope(optimized.clone(), || session.optimize(plan));
        let planned = mem::take(&mut *raised(&optimized));
        let plan = plan.ok()?;
        if !reusable(&plan) {
            return None;
        }
        let mut found = placeholder_types(&plan).ok()?;
        let types = (1..=parameters)
            .map(|i| found.remove(&format!("${i}")).flatten())
            .collect::<Option<Vec<DataType>>>()?;
        if !found.is_empty() {
            return None;
        }
        // A "char" placeholder: charin reads the literal it stands for (`c = 'abc'` compares
        // with 'a'), which a value put into it afterwards would skip.
        let fields = plan.get_parameter_fields().ok()?;
        if (fields.values().flatten()).any(|f| crate::pgcatalog::is_char(f)) {
            return None;
        }
        for (declared, ty) in declared.iter().zip(&types) {
            if let Some(declared) = declared
                && crate::vector::pg_type(ty).ok().as_ref() != Some(declared)
            {
                return None;
            }
        }
        Some(Self {
            version,
            plan,
            types,
            zone: session.config().options().execution.time_zone.clone(),
            raised: planned,
        })
    }
}

/// Whether `plan` means the same with values put into its placeholders after it is optimized:
/// - it reads strata tables only, through no node a strata rule made: the join and aggregate
///   pushdowns keep the filters they send to the leaves in nodes of their own, which the values
///   would not reach;
/// - each function it calls returns what its arguments alone decide: the optimizer folds `now()`
///   into the time it runs;
/// - no LIMIT or OFFSET takes a parameter: the physical planner wants a literal there, which the
///   optimizer makes of the casts around a value, not of those around a placeholder.
fn reusable(plan: &LogicalPlan) -> bool {
    let mut reusable = true;
    let visited = plan.apply_with_subqueries(|node| {
        reusable = match node {
            LogicalPlan::Extension(_) => false,
            LogicalPlan::TableScan(scan) => source_as_provider(&scan.source)
                .is_ok_and(|provider| provider.downcast_ref::<DistributedTable>().is_some()),
            LogicalPlan::Limit(limit) => [&limit.skip, &limit.fetch]
                .into_iter()
                .flatten()
                .all(|e| !has_placeholder(e)),
            _ => true,
        };
        if reusable {
            node.apply_expressions(|expr| {
                expr.apply(|e| {
                    reusable = match e {
                        PlanExpr::ScalarFunction(f) => {
                            f.func.signature().volatility == Volatility::Immutable
                        }
                        PlanExpr::ScalarVariable(..) => false,
                        _ => true,
                    };
                    Ok(stop_unless(reusable))
                })
            })?;
        }
        Ok(stop_unless(reusable))
    });
    visited.is_ok() && reusable
}

/// Parse of one of rebalance.rs's statements: checked with a string in place of each parameter,
/// as Postgres checks a statement's syntax at Parse; each parameter is text.
fn cluster_statement(sql: &str, declared: &[Option<Type>]) -> Result<Prepared> {
    let count = rebalance::parameters(sql)?.max(declared.len());
    rebalance::parse(&rebalance::bind(sql, &vec!["0"; count]))
        .expect("bound, it is still one of rebalance.rs's")?;
    let parameters = (0..count)
        .map(|i| match declared.get(i).cloned().flatten() {
            None => Ok(Type::TEXT),
            Some(Type::UNKNOWN) => Ok(Type::TEXT),
            Some(ty) if ty == Type::TEXT || ty == Type::VARCHAR => Ok(ty),
            Some(ty) => Err(anyhow!(Refusal::new(
                "42804",
                format!(
                    "parameter ${} is of type {}, but it stands for a quoted string",
                    i + 1,
                    ty.name()
                )
            ))),
        })
        .collect::<Result<_>>()?;
    Ok(Prepared {
        time: Some(std::time::SystemTime::now()),
        statement: None,
        parameters,
        columns: None,
        plan: None,
        sql: Some(sql.into()),
        cluster: true,
    })
}

fn has_placeholder(expr: &PlanExpr) -> bool {
    expr.exists(|e| Ok(matches!(e, PlanExpr::Placeholder(_))))
        .unwrap_or(true)
}

fn stop_unless(go_on: bool) -> TreeNodeRecursion {
    if go_on {
        TreeNodeRecursion::Continue
    } else {
        TreeNodeRecursion::Stop
    }
}

impl Preparer {
    async fn prepare(&self, sql: &str, declared: &[Option<Type>]) -> Result<Prepared> {
        let ddl = with_ddl(&*self.block.lock().await);
        self.prepare_in(sql, declared, ddl).await
    }

    /// `prepare` in the block whose DDL `ddl` is, which the caller holds.
    async fn prepare_in(
        &self,
        sql: &str,
        declared: &[Option<Type>],
        ddl: Option<Arc<TxBlock>>,
    ) -> Result<Prepared> {
        // Clients that prepare no statement of their own (psycopg, node-postgres, pgbench -M
        // extended) send the same text in a Parse each time (D44).
        let cache = &self.state.plans;
        if ddl.is_none()
            && let Some(prepared) = cache.parsed(
                sql,
                declared,
                lock(&self.settings).plan_settings(),
                self.state.catalog_version(),
            )
        {
            return Ok(prepared);
        }
        if rebalance::parse(sql).is_some() {
            return cluster_statement(sql, declared);
        }
        let mut statements = pgcatalog::parse(sql)?;
        ensure!(
            statements.len() <= 1,
            Refusal::new(
                "42601",
                "cannot insert multiple commands into a prepared statement"
            )
        );
        let Some(statement) = statements.pop() else {
            return Ok(Prepared {
                time: Some(std::time::SystemTime::now()),
                statement: None,
                parameters: Vec::new(),
                columns: None,
                plan: None,
                sql: None,
                cluster: false,
            });
        };
        self.prepare_parsed(statement, declared, ddl, Some(sql))
            .await
    }

    /// `prepare_in` of a statement parsed: kept by its text `sql` if it has one.
    async fn prepare_parsed(
        &self,
        mut statement: Statement,
        declared: &[Option<Type>],
        ddl: Option<Arc<TxBlock>>,
        sql: Option<&str>,
    ) -> Result<Prepared> {
        let cache = &self.state.plans;
        // Planned as the statement it runs, and kept by no other connection, which has statements
        // of its own by the name.
        let executes = matches!(statement, Statement::Execute { .. });
        if let Statement::Execute {
            name: Some(name),
            parameters,
            ..
        } = &statement
        {
            statement = prepares(&self.prepares).execute(name, parameters)?;
        }
        if let Statement::Update(update) = &mut statement {
            split_assignments(update)?;
        }
        let statement = through_views(
            &self.state,
            ddl.as_ref(),
            snapshot(&self.settings),
            statement,
        )
        .await?;
        if let Statement::Fetch { name, into, .. } = &statement {
            let columns = match cursor::is_move(into) {
                true => None,
                false => cursors(&self.cursors).schema(&cursor::name(name)),
            };
            return Ok(Prepared {
                time: Some(std::time::SystemTime::now()),
                statement: Some(statement),
                parameters: Vec::new(),
                columns,
                plan: None,
                sql: None,
                cluster: false,
            });
        }
        if let Statement::ShowProcessList { .. } = statement {
            return Ok(Prepared {
                time: Some(std::time::SystemTime::now()),
                statement: Some(statement),
                parameters: Vec::new(),
                columns: Some(crate::sessions::schema()),
                plan: None,
                sql: None,
                cluster: false,
            });
        }
        if let Statement::ShowVariable { variable } = &statement
            && plancache::is_show(variable)
        {
            return Ok(Prepared {
                time: Some(std::time::SystemTime::now()),
                statement: Some(statement),
                parameters: Vec::new(),
                columns: Some(plancache::schema()),
                plan: None,
                sql: None,
                cluster: false,
            });
        }
        // A DML statement is planned without its RETURNING list, which DataFusion does not plan;
        // the list's columns are those of a SELECT over the table (D57).
        let mut without_returning = statement.clone();
        let returning = Returning::take(&mut without_returning)?;
        let returns_rows = matches!(
            statement,
            Statement::Query(_) | Statement::Explain { .. } | Statement::ShowVariable { .. }
        );
        let planned = returns_rows
            || matches!(
                statement,
                Statement::Insert(_)
                    | Statement::Update(_)
                    | Statement::Delete(_)
                    | Statement::Declare { .. }
            );
        // Read before planning: a change meanwhile makes Execute plan again.
        let version = self.state.catalog_version();
        let mut query = None;
        // Other statements (BEGIN, DDL, ...) have neither placeholders nor rows.
        let (typed, columns) = if planned {
            let settings = snapshot(&self.settings);
            // An UPDATE's RETURNING types its parameters before SET does, after FROM and WHERE,
            // as Postgres analyzes the statement (transformUpdateStmt): their SELECT types them
            // first, and SET reads them as the client's.
            let typing = match (&returning, &without_returning) {
                (Some(returning), Statement::Update(update)) => match returning.typing(update)? {
                    Some([clauses, list]) => {
                        let df = plan_statement(
                            &self.state,
                            clauses,
                            declared,
                            ddl.as_ref(),
                            settings.clone(),
                        )
                        .await?;
                        let clauses = described_types(df.logical_plan(), declared)?;
                        let df = plan_statement(
                            &self.state,
                            list,
                            &clauses,
                            ddl.as_ref(),
                            settings.clone(),
                        )
                        .await?;
                        // Of the list's parameters, those no clause typed are text, as Postgres
                        // resolves the list's unknowns (resolveTargetListUnknowns) before SET.
                        let read = placeholder_types(df.logical_plan())?;
                        (described_types(df.logical_plan(), &clauses)?.into_iter())
                            .enumerate()
                            .map(|(i, ty)| {
                                ty.or_else(|| {
                                    read.contains_key(&format!("${}", i + 1))
                                        .then_some(Type::TEXT)
                                })
                            })
                            .collect()
                    }
                    None => declared.to_vec(),
                },
                _ => declared.to_vec(),
            };
            // SHOW runs as the query that returns the value (Settings::show), an UPDATE or DELETE
            // that reads other tables as its SELECT (general_dml), which DataFusion can plan.
            let planned = match &statement {
                Statement::ShowVariable { variable } => lock(&self.settings).show(variable)?,
                // Its query's placeholders are DECLARE's: psycopg 3 binds them.
                Statement::Declare { stmts } => {
                    match stmts.first().and_then(|d| d.for_query.clone()) {
                        Some(query) => Statement::Query(query),
                        None => bail!(Refusal::unsupported(
                            "DECLARE declares a cursor: DECLARE name CURSOR FOR query"
                        )),
                    }
                }
                // Described only: Execute applies the calls.
                _ if set_config_calls(&statement).is_some() => {
                    let calls = set_config_calls(&statement).unwrap_or_default();
                    set_config_query(calls.into_iter().map(|c| (c.value, c.column)).collect())?
                }
                _ if reads_other_tables(&statement) => general_select(&without_returning, &[])?.0,
                _ => without_returning,
            };
            let df = plan_statement(&self.state, planned, &typing, ddl.as_ref(), settings).await?;
            let (session, plan) = df.into_parts();
            let mut typed = described_types(&plan, &typing)?;
            let columns = match &returning {
                Some(returning) => {
                    let target = TableReference::bare(returning.table());
                    let provider = table(&session, &target)
                        .await?
                        .ok_or_else(|| Refusal::undefined_table(returning.table()))?;
                    // Its parameters of the types the statement gave them, as Postgres analyzes
                    // an INSERT's or a DELETE's RETURNING last; the others of its own.
                    let mut session = session.clone();
                    declare(&mut session, &typed)?;
                    let df = returning.planned(&session, provider.schema()).await?;
                    typed = described_types(df.logical_plan(), &typed)?;
                    Some(Arc::new(df.schema().as_arrow().clone()))
                }
                None => returns_rows.then(|| Arc::new(plan.schema().as_arrow().clone())),
            };
            if matches!(statement, Statement::Query(_)) && ddl.is_none() {
                query = Some((session, plan));
            }
            (typed, columns)
        } else {
            (declared.to_vec(), None)
        };
        let parameters: Vec<Type> = (typed.into_iter())
            .map(|ty| ty.unwrap_or(Type::TEXT))
            .collect();
        let plan = query.and_then(|(session, plan)| {
            CachedPlan::new(version, &session, &plan, declared, parameters.len()).map(Arc::new)
        });
        // Not SHOW: its query holds the session's value of the setting.
        let shared = matches!(
            statement,
            Statement::Query(_)
                | Statement::Insert(_)
                | Statement::Update(_)
                | Statement::Delete(_)
        );
        let prepared = Prepared {
            time: Some(std::time::SystemTime::now()),
            statement: Some(statement),
            parameters,
            columns,
            plan,
            sql: sql.map(Into::into),
            cluster: false,
        };
        if shared
            && !executes
            && ddl.is_none()
            && let Some(sql) = sql
        {
            let zone = lock(&self.settings).plan_settings();
            cache.keep_parsed(sql, declared, zone, version, &prepared);
        }
        Ok(prepared)
    }
}

#[async_trait]
impl QueryParser for Preparer {
    type Statement = Prepared;

    async fn parse_sql<C>(
        &self,
        _client: &C,
        sql: &str,
        types: &[Option<Type>],
    ) -> PgWireResult<Prepared>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        self.prepare(sql, types)
            .await
            .map_err(|e| PgWireError::UserError(Box::new(positioned(error_info(&e), &e, sql))))
    }

    fn get_parameter_types(&self, statement: &Prepared) -> PgWireResult<Vec<Type>> {
        Ok(statement.parameters.clone())
    }

    fn get_result_schema(
        &self,
        statement: &Prepared,
        format: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        match &statement.columns {
            Some(columns) => pg_fields(columns, format.unwrap_or(&Format::UnifiedText), None),
            None => Ok(Vec::new()),
        }
    }
}

impl Handler {
    /// Runs one statement, tracking the transaction block. pgwire derives the ReadyForQuery
    /// status from the responses (TransactionStart, TransactionEnd, Error), so `block` must
    /// change exactly when those responses say it does. `last`: no statement follows in the
    /// query string. `notices` go out before the statement's response, in its place among
    /// the query string's responses.
    async fn run(
        &self,
        out: &mut Out<'_>,
        notices: &mut Vec<Response>,
        block: &mut Block,
        statement: Statement,
        last: bool,
        portal: Option<&Portal<Prepared>>,
    ) -> Result<Response> {
        let timeout = lock(&self.settings).statement_timeout();
        self.session.time(timeout);
        match statement {
            Statement::Commit { chain, .. } => {
                if chain {
                    chained(block.explicit(), "COMMIT")?;
                }
                let tag = match mem::replace(block, Block::None) {
                    Block::Open(open) => {
                        let implicit = open.is_implicit();
                        if implicit {
                            notices.push(no_transaction());
                        } else {
                            // A failed COMMIT reaches the client as an error inside the block,
                            // which the client then ends with ROLLBACK.
                            *block = Block::Failed(None);
                        }
                        let changes = self.commit_block(open).await?;
                        *block = Block::None;
                        publish(&self.state, changes).await?;
                        "COMMIT"
                    }
                    // As in Postgres, COMMIT of a failed block reports the rollback.
                    Block::Failed(open) => {
                        if let Some(open) = open {
                            self.abandon(open).await;
                        }
                        "ROLLBACK"
                    }
                    Block::None => {
                        notices.push(no_transaction());
                        "COMMIT"
                    }
                };
                Ok(self.ended(block, chain, tag))
            }
            Statement::Rollback {
                chain,
                savepoint: None,
            } => {
                if chain {
                    chained(block.explicit(), "ROLLBACK")?;
                }
                let outside = match &*block {
                    Block::None => true,
                    Block::Open(open) => open.is_implicit(),
                    Block::Failed(_) => false,
                };
                if outside {
                    notices.push(no_transaction());
                }
                if let Block::Open(open) | Block::Failed(Some(open)) =
                    mem::replace(block, Block::None)
                {
                    self.abandon(open).await;
                }
                Ok(self.ended(block, chain, "ROLLBACK"))
            }
            Statement::Rollback {
                savepoint: Some(name),
                ..
            } => {
                let name = normalized(&name);
                let (open, failed) = match block {
                    Block::None => bail!(Refusal::new(
                        "25P01",
                        "ROLLBACK TO SAVEPOINT can only be used in transaction blocks"
                    )),
                    Block::Open(open) if open.is_implicit() => bail!(Refusal::new(
                        "25P01",
                        "ROLLBACK TO SAVEPOINT can only be used in transaction blocks"
                    )),
                    Block::Open(open) => (open.clone(), false),
                    Block::Failed(Some(open)) => (open.clone(), true),
                    Block::Failed(None) => bail!(Refusal::new(
                        "3B001",
                        format!("savepoint \"{name}\" does not exist")
                    )),
                };
                // An error leaves `block` as it is: the caller fails an open block, and a failed
                // one stays failed, its savepoints kept, as in Postgres.
                let i = open.rollback_to(&name).await?;
                lock(&self.settings).rollback_to(i);
                cursors(&self.cursors).rollback_to(i);
                *block = Block::Open(open);
                // pgwire takes the block's status from the response: a failed block is in one
                // again.
                Ok(if failed {
                    Response::TransactionStart(Tag::new("ROLLBACK"))
                } else {
                    Response::Execution(Tag::new("ROLLBACK"))
                })
            }
            // psycopg2 raises InFailedSqlTransaction by the code, the cue to roll back.
            _ if matches!(block, Block::Failed(_)) => bail!(Refusal::new(
                "25P02",
                "current transaction is aborted, commands ignored until end of transaction block"
            )),
            Statement::Savepoint { name } => {
                let Block::Open(open) = block.explicit() else {
                    bail!(Refusal::new(
                        "25P01",
                        "SAVEPOINT can only be used in transaction blocks"
                    ));
                };
                open.savepoint(normalized(&name)).await?;
                lock(&self.settings).savepoint();
                Ok(Response::Execution(Tag::new("SAVEPOINT")))
            }
            Statement::ReleaseSavepoint { name } => {
                let Block::Open(open) = block.explicit() else {
                    bail!(Refusal::new(
                        "25P01",
                        "RELEASE SAVEPOINT can only be used in transaction blocks"
                    ));
                };
                let i = open.release(&normalized(&name)).await?;
                lock(&self.settings).release(i);
                cursors(&self.cursors).release(i);
                Ok(Response::Execution(Tag::new("RELEASE")))
            }
            // As in Postgres, a block's SET and RESET roll back with it, SET LOCAL lasts to its
            // end, and an implicit block counts (D60).
            Statement::Set(set) if crate::roles::command_text(&set).is_none() => {
                let open = matches!(block, Block::Open(_));
                if let Some((identity, local)) = crate::roles::identity(&set) {
                    if self.set_identity(identity, local, block)? {
                        notices.push(notice_25p01(
                            "SET LOCAL can only be used in transaction blocks",
                        ));
                    }
                    return Ok(Response::Execution(Tag::new("SET")));
                }
                if lock(&self.settings).set(&set, open)? {
                    notices.push(notice_25p01(
                        "SET LOCAL can only be used in transaction blocks",
                    ));
                }
                Ok(Response::Execution(Tag::new("SET")))
            }
            Statement::Reset(reset) => {
                let open = matches!(block, Block::Open(_));
                if let Some(identity) = crate::roles::identity_reset(&reset.reset) {
                    self.set_identity(identity, false, block)?;
                    return Ok(Response::Execution(Tag::new("RESET")));
                }
                lock(&self.settings).reset_statement(&reset.reset, open)?;
                Ok(Response::Execution(Tag::new("RESET")))
            }
            Statement::Prepare {
                name,
                data_types,
                statement,
            } => {
                if !crate::prepare::preparable(&statement) {
                    let word = statement.to_string();
                    let word = word
                        .split_whitespace()
                        .next()
                        .unwrap_or_default()
                        .to_owned();
                    bail!(
                        Refusal::new("42601", format!("syntax error at or near \"{word}\"")).at(
                            (name.span.start.line, name.span.start.column),
                            Point::After(word)
                        )
                    );
                }
                // A parameter declared unknown is one whose type the statement gives it, as one
                // not declared (text where only the result reads it, resolveTargetListUnknowns),
                // and of none where the statement does not read it.
                let unknown = |ty: &datafusion::sql::sqlparser::ast::DataType| {
                    matches!(ty, datafusion::sql::sqlparser::ast::DataType::Custom(name, modifiers)
                        if modifiers.is_empty() && name.to_string().eq_ignore_ascii_case("unknown"))
                };
                // Every declared type, used or not, as Postgres looks them all up
                // (`PREPARE p(int, nosuch.t) AS SELECT $1`).
                for ty in data_types.iter().filter(|ty| !unknown(ty)) {
                    datafusion::logical_expr::planner::TypePlanner::plan_type_field(
                        &crate::types::PgTypePlanner,
                        ty,
                    )?;
                }
                let data_types: Vec<_> = (data_types.iter())
                    .map(crate::prepare::without_typmod)
                    .collect();
                // Planned now, as Postgres plans it: a parameter not declared has the type the
                // plan gives it. Planned as parsed, not as its text, whose places in the query
                // its errors are placed by.
                let mut planned = (*statement).clone();
                let declared: Vec<Expr> = (data_types.iter().enumerate())
                    .map(|(i, ty)| {
                        let placeholder = Expr::value(SqlValue::Placeholder(format!("${}", i + 1)));
                        if unknown(ty) {
                            return placeholder;
                        }
                        Expr::Cast {
                            kind: CastKind::Cast,
                            expr: Box::new(placeholder),
                            data_type: ty.clone(),
                            array: false,
                            format: None,
                        }
                    })
                    .collect();
                crate::prepare::put(&mut planned, &declared);
                let prepared = self
                    .preparer
                    .prepare_parsed(planned, &[], with_ddl(block), None)
                    .await?;
                let types = (0..prepared.parameters.len().max(data_types.len()))
                    .map(|i| match data_types.get(i) {
                        Some(ty) if !unknown(ty) => Ok(ty.clone()),
                        _ => match prepared.parameters.get(i) {
                            Some(ty) => crate::prepare::sql_type(ty),
                            // Declared unknown and unused: no type to give it.
                            None => Err(Refusal::new(
                                "42P18",
                                format!("could not determine data type of parameter ${}", i + 1),
                            )
                            .into()),
                        },
                    })
                    .collect::<Result<_>>()?;
                let text = self.session.query().unwrap_or_default();
                let description = prepared.description(text);
                prepares(&self.prepares).add(&name, *statement, types, description)?;
                Ok(Response::Execution(Tag::new("PREPARE")))
            }
            Statement::Execute {
                name: Some(name),
                parameters,
                immediate: false,
                into,
                using,
                ..
            } if into.is_empty() && using.is_empty() => {
                let statement = prepares(&self.prepares).execute(&name, &parameters)?;
                Box::pin(self.run(out, notices, block, statement, last, portal)).await
            }
            Statement::Deallocate { name, .. } => {
                let tag = prepares(&self.prepares).deallocate(&name)?;
                Ok(Response::Execution(Tag::new(tag)))
            }
            // It reads its query's rows to the end, raising what they raise.
            Statement::Declare { stmts } => {
                noticed(
                    notices,
                    self.session.query(),
                    self.declare(stmts, block, portal),
                )
                .await
            }
            Statement::Fetch {
                name,
                direction,
                into,
                ..
            } => {
                let text = Format::UnifiedText;
                let format = portal.map_or(&text, |p| &p.result_column_format);
                let mut cursors = cursors(&self.cursors);
                let cursor = cursors.get(&cursor::name(&name))?;
                let moving = cursor::is_move(&into);
                let (batches, count) =
                    tokio::task::block_in_place(|| cursor.fetch(&direction, moving))?;
                let raised = cursor.raised().into_iter();
                notices.extend(raised.map(|n| Response::Notice(Box::new(n))));
                if moving {
                    return Ok(Response::Execution(Tag::new("MOVE").with_rows(count)));
                }
                let fields = Arc::new(pg_fields(&cursor.schema(), format, self.format_options())?);
                let rows: Vec<_> = batches
                    .into_iter()
                    .flat_map(|batch| encode_rows(fields.clone(), batch))
                    .collect();
                let mut rows = QueryResponse::new(fields, stream::iter(rows));
                rows.set_command_tag("FETCH");
                Ok(Response::Query(rows))
            }
            Statement::Close { cursor } => {
                let mut cursors = cursors(&self.cursors);
                Ok(Response::Execution(Tag::new(match cursor {
                    CloseCursor::All => {
                        cursors.close_all();
                        "CLOSE CURSOR ALL"
                    }
                    CloseCursor::Specific { name } => {
                        cursors.close(&cursor::name(&name))?;
                        "CLOSE CURSOR"
                    }
                })))
            }
            Statement::Discard { object_type } => {
                if object_type == DiscardObject::ALL {
                    ensure!(
                        matches!(block, Block::None),
                        Refusal::new("25001", "DISCARD ALL cannot run inside a transaction block")
                    );
                    // As SET SESSION AUTHORIZATION DEFAULT, then RESET ALL.
                    self.set_identity(Identity::Session(None), false, block)?;
                    lock(&self.settings).reset_statement(&Reset::ALL, false)?;
                    cursors(&self.cursors).close_all();
                    prepares(&self.prepares).deallocate_all();
                }
                // strata keeps no temporary tables or sequences, and its cached plans are
                // re-planned whenever what they read changes.
                Ok(Response::Execution(Tag::new(&format!(
                    "DISCARD {object_type}"
                ))))
            }
            Statement::StartTransaction {
                ref modes,
                ref statements,
                ..
            } => {
                ensure!(
                    statements.is_empty(),
                    Refusal::unsupported("BEGIN options are not supported")
                );
                crate::settings::transaction_modes(modes)?;
                // As in Postgres, BEGIN inside a block leaves the block as it is, and makes an
                // implicit one the client's to end (D59).
                // The block's now() is BEGIN's time, unless an implicit one already began.
                match block {
                    Block::None => {
                        let open = self.new_block();
                        open.started(crate::clock::now());
                        *block = Block::Open(Arc::new(open));
                    }
                    Block::Open(open) => {
                        open.started(crate::clock::now());
                        open.make_explicit();
                    }
                    Block::Failed(_) => {}
                }
                Ok(Response::TransactionStart(Tag::new("BEGIN")))
            }
            statement => {
                let statement = match set_config_calls(&statement) {
                    Some(calls) => self.set_config(calls, block)?,
                    None => statement,
                };
                let open = match block {
                    Block::Open(open) => Some(open.clone()),
                    _ => None,
                };
                // The roles as the block's own role statements left them (pg_roles, D58).
                let auth = crate::roles::of_block(open.as_deref());
                // pgwire sends the responses after the whole query string has run, so a SELECT
                // whose rows are read while its response is sent would read after the statements
                // that follow it. In a block, a statement must also finish inside it: its errors
                // fail the block, and COMMIT needs the block to itself.
                let streamed = last && open.is_none();
                // Boxed: its future is larger than a debug build's stack has room for.
                let user = lock(&self.settings).current_user().to_owned();
                // Its catalogs show the block's DDL (pg_class), as its roles do (pg_roles).
                let executed = Box::pin(crate::roles::scoped(
                    auth,
                    user,
                    crate::relations::scoped(
                        open.clone(),
                        self.execute(out, statement, open.as_ref(), streamed, portal),
                    ),
                ));
                noticed(notices, self.session.query(), executed).await
            }
        }
    }

    async fn execute(
        &self,
        out: &mut Out<'_>,
        statement: Statement,
        block: Option<&Arc<TxBlock>>,
        streamed: bool,
        portal: Option<&Portal<Prepared>>,
    ) -> Result<Response> {
        if let Statement::Set(set) = &statement
            && let Some(text) = crate::roles::command_text(set)
        {
            let who = self.who();
            let tag = crate::roles::run(&self.state, block.map(|b| &**b), &who, text).await?;
            return Ok(Response::Execution(Tag::new(tag)));
        }
        let statement = ddl::select_into(statement)?;
        // Before the views are rewritten away: what a view reads is checked as its owner (D81).
        self.check_access(&statement, block).await?;
        let statement =
            through_views(&self.state, block, snapshot(&self.settings), statement).await?;
        match statement {
            Statement::CreateTable(create) if create.query.is_some() => {
                Box::pin(self.create_table_as(create, block, portal)).await
            }
            Statement::Copy {
                source,
                to,
                target,
                options,
                legacy_options,
                values,
            } => {
                let client = lock(&self.settings).client_encoding();
                let options = copy::Options::new(&options, &legacy_options, to, client)?;
                match (to, target, source) {
                    (true, CopyTarget::Stdout, source) => {
                        self.copy_to(out, source, options, block).await
                    }
                    (
                        false,
                        CopyTarget::Stdin,
                        CopySource::Table {
                            table_name,
                            columns,
                        },
                    ) => {
                        // sqlparser reads what follows `FROM STDIN;` as the data, as psql
                        // scripts hold it; the protocol sends it in CopyData messages instead.
                        ensure!(
                            values.is_empty(),
                            Refusal::unsupported(
                                "COPY FROM STDIN must be the last statement of a query string"
                            )
                        );
                        self.copy_from(table_name, columns, options, block).await
                    }
                    (_, CopyTarget::File { .. } | CopyTarget::Program { .. }, _) => {
                        bail!(Refusal::unsupported(
                            "COPY to or from a file or program is not supported; use COPY FROM \
                             STDIN or COPY TO STDOUT (psql's \\copy)"
                        ))
                    }
                    _ => bail!(Refusal::new(
                        "42601",
                        "COPY reads FROM STDIN into a table, or writes a table or query TO STDOUT"
                    )),
                }
            }
            Statement::CreateTable(create) => {
                ddl::create_table(&self.state, block.map(|b| &**b), create).await?;
                Ok(Response::Execution(Tag::new("CREATE TABLE")))
            }
            Statement::AlterTable(mut alter)
                if matches!(
                    alter.operations.as_slice(),
                    [AlterTableOperation::OwnerTo { .. }]
                ) =>
            {
                let Some(AlterTableOperation::OwnerTo { new_owner }) = alter.operations.pop()
                else {
                    unreachable!("matched above")
                };
                let owner = match new_owner {
                    Owner::Ident(ident) => {
                        crate::roles::Spec::Name(crate::roles::ident_name(&ident))
                    }
                    Owner::CurrentRole => crate::roles::Spec::CurrentRole,
                    Owner::CurrentUser => crate::roles::Spec::CurrentUser,
                    Owner::SessionUser => crate::roles::Spec::SessionUser,
                };
                let change = crate::privileges::OwnerChange {
                    relation: ddl::simple_name(&mut alter.name)?,
                    view: ddl::is_alter_view(&alter),
                    if_exists: alter.if_exists,
                    owner,
                };
                let who = self.who();
                let block = block.map(|b| &**b);
                let tag = crate::roles::alter_owner(&self.state, block, &who, change).await?;
                Ok(Response::Execution(Tag::new(tag)))
            }
            Statement::AlterTable(alter) => {
                let tag = match ddl::is_alter_view(&alter) {
                    true => "ALTER VIEW",
                    false => "ALTER TABLE",
                };
                ddl::alter_table(&self.state, block.map(|b| &**b), alter).await?;
                Ok(Response::Execution(Tag::new(tag)))
            }
            Statement::Drop {
                object_type: ObjectType::Table,
                if_exists,
                names,
                cascade,
                ..
            } => {
                ddl::drop_tables(&self.state, block.map(|b| &**b), &names, if_exists, cascade)
                    .await?;
                Ok(Response::Execution(Tag::new("DROP TABLE")))
            }
            Statement::CreateView(create) => self.create_view(create, block, portal).await,
            Statement::Drop {
                object_type: ObjectType::View,
                if_exists,
                names,
                cascade,
                ..
            } => {
                ddl::drop_views(&self.state, block.map(|b| &**b), &names, if_exists, cascade)
                    .await?;
                Ok(Response::Execution(Tag::new("DROP VIEW")))
            }
            Statement::CreateIndex(create) => {
                ddl::create_index(&self.state, block.map(|b| &**b), create).await?;
                Ok(Response::Execution(Tag::new("CREATE INDEX")))
            }
            Statement::CreateType {
                name,
                representation,
            } => {
                let block = block.map(|b| &**b);
                match representation {
                    Some(UserDefinedTypeRepresentation::Enum { labels }) => {
                        crate::udt::create_enum(&self.state, block, &name, &labels).await?;
                    }
                    Some(UserDefinedTypeRepresentation::Composite { attributes }) => {
                        crate::composite::create(&self.state, block, &name, &attributes).await?;
                    }
                    _ => bail!(Refusal::unsupported(
                        "only enum and composite types are supported: CREATE TYPE name AS ENUM \
                         (labels), CREATE TYPE name AS (attributes)"
                    )),
                }
                Ok(Response::Execution(Tag::new("CREATE TYPE")))
            }
            Statement::AlterType(alter) => {
                let block = block.map(|b| &**b);
                if let AlterTypeOperation::OwnerTo(owner) = alter.operation {
                    let owner = match owner {
                        Owner::Ident(ident) => {
                            crate::roles::Spec::Name(crate::roles::ident_name(&ident))
                        }
                        Owner::CurrentRole => crate::roles::Spec::CurrentRole,
                        Owner::CurrentUser => crate::roles::Spec::CurrentUser,
                        Owner::SessionUser => crate::roles::Spec::SessionUser,
                    };
                    let who = self.who();
                    let state = &self.state;
                    crate::roles::alter_type_owner(state, block, &who, alter.name, owner).await?;
                } else {
                    crate::udt::alter(&self.state, block, &alter).await?;
                }
                Ok(Response::Execution(Tag::new("ALTER TYPE")))
            }
            Statement::Drop {
                object_type: ObjectType::Type,
                if_exists,
                names,
                cascade,
                ..
            } => {
                let block = block.map(|b| &**b);
                let state = &self.state;
                crate::udt::drop_types(state, block, &names, if_exists, cascade, false).await?;
                Ok(Response::Execution(Tag::new("DROP TYPE")))
            }
            Statement::CreateDomain(create) => {
                let block = block.map(|b| &**b);
                crate::udt::create_domain(&self.state, block, &create).await?;
                Ok(Response::Execution(Tag::new("CREATE DOMAIN")))
            }
            Statement::AlterDomain(alter) => {
                use datafusion::sql::sqlparser::ast::{AlterDomainOperation, AlterType};
                let block = block.map(|b| &**b);
                // RENAME TO, OWNER TO and SET SCHEMA are ALTER TYPE's, of a domain.
                let as_type = |operation| AlterType {
                    name: alter.name.clone(),
                    operation,
                };
                let of_type = match &alter.operation {
                    AlterDomainOperation::RenameTo(to) => {
                        Some(as_type(AlterTypeOperation::Rename(
                            datafusion::sql::sqlparser::ast::AlterTypeRename {
                                new_name: to.clone(),
                            },
                        )))
                    }
                    AlterDomainOperation::SetSchema(s) => {
                        Some(as_type(AlterTypeOperation::SetSchema(s.clone())))
                    }
                    _ => None,
                };
                let database = self.state.database();
                match (&alter.operation, of_type) {
                    (AlterDomainOperation::OwnerTo(owner), _) => {
                        let types = crate::roles::current().types.clone();
                        crate::udt::check_domain(&types, &[], &alter.name, &database)?;
                        let owner = match owner.clone() {
                            Owner::Ident(ident) => {
                                crate::roles::Spec::Name(crate::roles::ident_name(&ident))
                            }
                            Owner::CurrentRole => crate::roles::Spec::CurrentRole,
                            Owner::CurrentUser => crate::roles::Spec::CurrentUser,
                            Owner::SessionUser => crate::roles::Spec::SessionUser,
                        };
                        let (who, state, name) = (self.who(), &self.state, alter.name.clone());
                        crate::roles::alter_type_owner(state, block, &who, name, owner).await?;
                    }
                    (_, Some(alter_type)) => {
                        let types = crate::roles::current().types.clone();
                        crate::udt::check_domain(&types, &[], &alter.name, &database)?;
                        crate::udt::alter(&self.state, block, &alter_type).await?;
                    }
                    (_, None) => crate::udt::alter_domain(&self.state, block, &alter).await?,
                }
                Ok(Response::Execution(Tag::new("ALTER DOMAIN")))
            }
            Statement::DropDomain(drop) => {
                let block = block.map(|b| &**b);
                let cascade = matches!(
                    drop.drop_behavior,
                    Some(datafusion::sql::sqlparser::ast::DropBehavior::Cascade)
                );
                let (state, names) = (&self.state, &drop.names);
                crate::udt::drop_types(state, block, names, drop.if_exists, cascade, true).await?;
                Ok(Response::Execution(Tag::new("DROP DOMAIN")))
            }
            Statement::Drop {
                object_type: ObjectType::Index,
                if_exists,
                names,
                cascade,
                ..
            } => {
                let block = block.map(|b| &**b);
                ddl::drop_indexes(&self.state, block, &names, if_exists, cascade).await?;
                Ok(Response::Execution(Tag::new("DROP INDEX")))
            }
            Statement::Query(_) => self.query(statement, block, streamed, portal).await,
            Statement::Truncate(truncate) => {
                ensure!(
                    truncate.partitions.is_none() && !truncate.if_exists,
                    Refusal::unsupported(format!("unsupported TRUNCATE: {truncate}"))
                );
                let names: Vec<ObjectName> = (truncate.table_names.iter())
                    .map(|t| t.name.clone())
                    .collect();
                let restart = matches!(truncate.identity, Some(TruncateIdentityOption::Restart));
                let cascade = matches!(truncate.cascade, Some(CascadeOption::Cascade));
                let block = block.map(|b| &**b);
                ddl::truncate(&self.state, block, &names, restart, cascade).await?;
                Ok(Response::Execution(Tag::new("TRUNCATE TABLE")))
            }
            Statement::ShowVariable { variable } if plancache::is_show(&variable) => {
                let batch = self.state.plans.list()?;
                let text = Format::UnifiedText;
                let format = portal.map_or(&text, |p| &p.result_column_format);
                let fields = Arc::new(pg_fields(&batch.schema(), format, self.format_options())?);
                let rows: Vec<_> = encode_rows(fields.clone(), batch).collect();
                Ok(Response::Query(QueryResponse::new(
                    fields,
                    stream::iter(rows),
                )))
            }
            Statement::ShowVariable { variable } => {
                let query = lock(&self.settings).show(&variable)?;
                let mut response = self.query(query, block, streamed, portal).await?;
                if let Response::Query(rows) = &mut response {
                    rows.set_command_tag("SHOW");
                }
                Ok(response)
            }
            Statement::Explain {
                statement: ref inner,
                ..
            } => match **inner {
                // DataFusion's EXPLAIN plans an INSERT without running it.
                Statement::Query(_) | Statement::Insert(_) => {
                    self.query(statement, block, streamed, portal).await
                }
                Statement::Update(_) | Statement::Delete(_) => {
                    Box::pin(self.explain_dml(statement, block, portal)).await
                }
                _ => bail!(Refusal::unsupported(
                    "EXPLAIN is only supported for SELECT, INSERT, UPDATE and DELETE"
                )),
            },
            Statement::Insert(_) => {
                let mut statement = statement;
                if let Some(returning) = Returning::take(&mut statement)? {
                    return Box::pin(
                        self.returning(statement, returning, "INSERT 0", block, portal),
                    )
                    .await;
                }
                let rows = self.modify(statement, block, portal, None).await?;
                Ok(Response::Execution(
                    Tag::new("INSERT").with_oid(0).with_rows(rows),
                ))
            }
            Statement::Update(_) => {
                let mut statement = statement;
                if let Statement::Update(update) = &mut statement {
                    self.volatile_rows(update, block).await?;
                    split_assignments(update)?;
                }
                if let Some(returning) = Returning::take(&mut statement)? {
                    return Box::pin(self.returning(statement, returning, "UPDATE", block, portal))
                        .await;
                }
                let rows = self.modify(statement, block, portal, None).await?;
                Ok(Response::Execution(Tag::new("UPDATE").with_rows(rows)))
            }
            Statement::Delete(ref delete) => {
                ensure!(
                    delete.tables.is_empty(),
                    Refusal::unsupported("multi-table DELETE is not supported")
                );
                let mut statement = statement;
                if let Some(returning) = Returning::take(&mut statement)? {
                    return Box::pin(self.returning(statement, returning, "DELETE", block, portal))
                        .await;
                }
                let rows = self.modify(statement, block, portal, None).await?;
                Ok(Response::Execution(Tag::new("DELETE").with_rows(rows)))
            }
            Statement::Kill { modifier, id } => {
                // MySQL's KILL id is KILL CONNECTION id.
                let connection = match modifier {
                    None | Some(KillType::Connection) => true,
                    Some(KillType::Query) => false,
                    Some(KillType::Mutation) => {
                        bail!(Refusal::unsupported("KILL MUTATION is not supported"))
                    }
                };
                let caller = crate::roles::current_user_oid(&crate::roles::current())?;
                self.state.sessions.kill(id, connection, caller).await?;
                Ok(Response::Execution(Tag::new("KILL")))
            }
            Statement::ShowProcessList { full } => {
                let batch = self.state.sessions.list(full).await?;
                let text = Format::UnifiedText;
                let format = portal.map_or(&text, |p| &p.result_column_format);
                let fields = Arc::new(pg_fields(&batch.schema(), format, self.format_options())?);
                let rows: Vec<_> = encode_rows(fields.clone(), batch).collect();
                Ok(Response::Query(QueryResponse::new(
                    fields,
                    stream::iter(rows),
                )))
            }
            other => bail!(Refusal::unsupported(format!(
                "statement not supported: {other}"
            ))),
        }
    }

    /// The plan Parse kept for `portal`'s statement (CachedPlan), the bound values in its
    /// placeholders. None without one, after the catalog changed, or when a value has another type
    /// than its placeholder: a fresh plan coerces it.
    async fn cached(
        &self,
        block: Option<&Arc<TxBlock>>,
        portal: Option<&Portal<Prepared>>,
    ) -> Result<Option<(SessionState, LogicalPlan)>> {
        let Some((portal, cached)) =
            portal.and_then(|p| Some((p, p.statement.statement.plan.as_ref()?)))
        else {
            return Ok(None);
        };
        // Planned before the block's DDL, against the tables every session sees (D58).
        if block.is_some_and(|b| b.has_ddl()) {
            return Ok(None);
        }
        if cached.version != self.state.catalog_version()
            || cached.zone != lock(&self.settings).plan_settings()
        {
            return Ok(None);
        }
        let types: Vec<Option<&DataType>> = cached.types.iter().map(Some).collect();
        let wire = &portal.statement.statement.parameters;
        let cx = lock(&self.settings).input_context();
        let values = crate::pgtypes::bound_values(portal, wire, &types, &cx)?;
        let ParamValues::List(values) = values else {
            return Ok(None);
        };
        if values
            .iter()
            .zip(&cached.types)
            .any(|(v, ty)| v.value.data_type() != *ty)
        {
            return Ok(None);
        }
        // As NormalizeFloatLiterals does to the literals of a fresh plan.
        let values = values
            .into_iter()
            .map(|v| ScalarAndMetadata {
                value: crate::types::normalize_float(v.value),
                metadata: v.metadata,
            })
            .collect();
        let values = marked_values(ParamValues::List(values), &cached.plan, portal)?;
        // A table found changed elsewhere reloads the catalog here (`session`).
        let session = session(&self.state, block, snapshot(&self.settings)).await;
        if cached.version != self.state.catalog_version() {
            return Ok(None);
        }
        let plan = cached.plan.clone().with_param_values(values)?;
        raise_again(&cached.raised);
        Ok(Some((session, plan)))
    }

    /// The plan cache's plan for a SELECT sent as text (D44), its literals in the placeholders.
    /// None to plan it afresh: it has no shape, the shape keeps no plan, or a literal does not fit
    /// its placeholder's type exactly.
    async fn shared(
        &self,
        statement: &Statement,
        block: Option<&Arc<TxBlock>>,
    ) -> Result<Option<(SessionState, LogicalPlan)>> {
        // The cache is every session's; a block with DDL sees tables of its own (D58).
        if block.is_some_and(|b| b.has_ddl()) {
            return Ok(None);
        }
        let Some(shape) = plancache::parameterize(statement) else {
            return Ok(None);
        };
        let shape = shape.in_zone(lock(&self.settings).plan_settings().as_deref());
        let cache = &self.state.plans;
        // Read before planning: a change meanwhile makes the next statement plan again.
        let version = self.state.catalog_version();
        let (session, cached) = match cache.plan(&shape, version) {
            Some(None) => return Ok(None),
            Some(Some(cached)) => (
                session(&self.state, block, snapshot(&self.settings)).await,
                cached,
            ),
            None => {
                // A shape that fails to plan keeps no plan; the statement itself, planned afresh,
                // reports what is wrong with it.
                let settings = snapshot(&self.settings);
                let kept =
                    plan_statement(&self.state, shape.statement.clone(), &[], block, settings)
                        .await
                        .ok()
                        .and_then(|df| {
                            let (session, plan) = df.into_parts();
                            let cached =
                                CachedPlan::new(version, &session, &plan, &[], shape.parameters())?;
                            shape
                                .fits(&cached.types)
                                .then(|| (session, Arc::new(cached)))
                        });
                cache.keep_plan(&shape, version, kept.as_ref().map(|(_, c)| c.clone()));
                match kept {
                    Some(kept) => kept,
                    None => return Ok(None),
                }
            }
        };
        if cached.version != self.state.catalog_version() {
            return Ok(None);
        }
        let cx = lock(&self.settings).input_context();
        let Some(values) = shape.values(&cached.types, &cx) else {
            return Ok(None);
        };
        cache.used(&shape);
        let values = values
            .into_iter()
            .map(|value| ScalarAndMetadata {
                value: crate::types::normalize_float(value),
                metadata: None,
            })
            .collect();
        let plan = cached
            .plan
            .clone()
            .with_param_values(ParamValues::List(values))?;
        raise_again(&cached.raised);
        Ok(Some((session, plan)))
    }

    /// Plans `statement`, with the values bound in `portal` in its placeholders.
    async fn plan(
        &self,
        statement: Statement,
        block: Option<&Arc<TxBlock>>,
        portal: Option<&Portal<Prepared>>,
    ) -> Result<DataFrame> {
        let settings = snapshot(&self.settings);
        let declared = portal.map_or(&[][..], |p| &p.statement.parameter_types[..]);
        let df = plan_statement(&self.state, statement, declared, block, settings).await?;
        match portal {
            Some(portal) => bind(df, portal).await,
            None => Ok(df),
        }
    }

    /// `streamed`: rows are read while the response is sent; otherwise all of them are read
    /// before this returns. A cancel request stops the query at any point until its last row, and
    /// a write until its commit begins (`until_cancelled`). DDL is not cancelled: it commits on the
    /// leaves and on meta as it goes. As in Postgres, a cancel that comes too late has no effect.
    async fn query(
        &self,
        statement: Statement,
        block: Option<&Arc<TxBlock>>,
        streamed: bool,
        portal: Option<&Portal<Prepared>>,
    ) -> Result<Response> {
        let mut cancelled = Box::pin(self.session.cancel.clone().notified_owned());
        let read = async {
            let params = portal.map(fast_params);
            let described = portal.and_then(|p| p.statement.statement.columns.as_ref());
            let batch_rows = self.state.ctx.state_ref().read().config().batch_size();
            let leaf = leaf_settings(&self.settings);
            // The fast path routes by the catalog every session shares; a block with DDL sees
            // tables of its own (D58).
            // What the leaf raises comes with the rows.
            executing();
            let fast = match block.is_some_and(|b| b.has_ddl()) {
                true => None,
                false => {
                    fast::query(
                        &self.state,
                        &statement,
                        block,
                        &leaf,
                        params.as_ref(),
                        described,
                        streamed,
                        batch_rows,
                    )
                    .await?
                }
            };
            let (schema, first, rest) = match fast {
                Some(started) => started,
                None => {
                    let cached = match portal {
                        Some(_) => self.cached(block, portal).await?,
                        None => self.shared(&statement, block).await?,
                    };
                    let (session, plan, optimized) = match cached {
                        Some((session, plan)) => (session, plan, true),
                        None => {
                            let df = self.plan(statement, block, portal).await?;
                            let (session, plan) = df.into_parts();
                            (session, plan, false)
                        }
                    };
                    let schema = Arc::new(plan.schema().as_arrow().clone());
                    // The columns as Describe told the client, whose types a binary row must be
                    // sent in: a cast folded to a constant has lost its type's mark since.
                    let schema = match described {
                        Some(described)
                            if described.fields().len() == schema.fields().len()
                                && (described.fields().iter().zip(schema.fields()))
                                    .all(|(d, s)| d.data_type() == s.data_type()) =>
                        {
                            described.clone()
                        }
                        _ => schema,
                    };
                    let (first, rest) = start_query(session, &plan, streamed, optimized).await?;
                    (schema, first, rest)
                }
            };
            let text = Format::UnifiedText;
            let format = portal.map_or(&text, |p| &p.result_column_format);
            let fields = Arc::new(pg_fields(&schema, format, self.format_options())?);
            // What computing a row raised goes out before it, not before the response: an Execute
            // of a portal's first rows sends theirs only, as Postgres's does.
            let sink = NOTICES.try_with(Arc::clone).unwrap_or_default();
            let rows: usize = first.iter().map(|batch| batch.num_rows()).sum();
            let queued = match streamed {
                true => match take_executed() {
                    executed if rows == 0 => {
                        raise_infos(executed);
                        ByRow::default()
                    }
                    executed => {
                        let mut queued = ByRow::default();
                        queued.add(executed, rows);
                        queued
                    }
                },
                // Read to the end already, each row's noted as it was read (`start`).
                false => take_held(),
            };
            let queued = Arc::new(std::sync::Mutex::new(queued));
            let rest = match rest {
                Some(rest) if streamed => noticed_batches(rest)
                    .map(|(batch, raised)| (batch, Some(raised)))
                    .boxed(),
                Some(rest) => rest.map(|batch| (batch, None)).boxed(),
                None => stream::empty().boxed(),
            };
            let (encode, into) = (fields.clone(), sink.clone());
            // `None`: what the batch raised is queued already.
            let rows = stream::iter(first.into_iter().map(|batch| (Ok(batch), None)))
                .chain(rest)
                .map(move |(batch, raised)| {
                    let rows: Box<dyn Iterator<Item = PgWireResult<DataRow>> + Send + Sync> =
                        match batch {
                            Ok(batch) => {
                                match (batch.num_rows(), raised) {
                                    (_, None) => {}
                                    (0, Some(raised)) => raise_into(&into, raised),
                                    (n, Some(raised)) => queue(&queued).add(raised, n),
                                }
                                noticed_rows(encode.clone(), batch, queued.clone(), into.clone())
                            }
                            Err(e) => {
                                raise_into(&into, raised.unwrap_or_default());
                                Box::new(std::iter::once(Err(PgWireError::ApiError(Box::new(e)))))
                            }
                        };
                    stream::iter(rows)
                })
                .flatten();
            let response = QueryResponse::new(fields, rows);
            // A streamed result's go out through streamed_rows, which takes them from `sink`.
            anyhow::Ok(match streamed {
                true => response,
                false => response.with_notices(Arc::new(move || take_notices(&sink))),
            })
        };
        let response = tokio::select! {
            biased;
            () = &mut cancelled => return Err(PgWireError::QueryCanceled.into()),
            response = read => response?,
        };
        Ok(Response::Query(if streamed {
            streamed_rows(response, cancelled, Some(self.session.hold()))
        } else {
            response
        }))
    }

    /// pgtypes::bind_refusal of `portal`, its enums as the client's block sees them.
    async fn bind_refusal(&self, portal: &Portal<Prepared>) -> Option<anyhow::Error> {
        let auth = match &*self.lock_block().await {
            Block::Open(open) => crate::roles::of_block(Some(&**open)),
            _ => crate::roles::of_block(None),
        };
        let user = lock(&self.settings).current_user().to_owned();
        let wire = &portal.statement.statement.parameters;
        crate::roles::scoped(auth, user, async {
            crate::pgtypes::bind_refusal(portal, wire)
        })
        .await
    }

    /// The session's client_encoding from now on, for the messages the client sends and those
    /// it is sent (pgwire's codec).
    fn use_encoding<C: ClientInfo>(&self, client: &mut C) {
        let encoding = lock(&self.settings).client_encoding();
        client.set_client_encoding(Some(Arc::new(encoding)));
    }

    /// As in Postgres, an error in any message of the extended protocol fails an open block.
    async fn failing<T>(&self, result: PgWireResult<T>) -> PgWireResult<T> {
        if result.is_err() {
            self.fail(&mut *self.lock_block().await).await;
        }
        result
    }

    /// EXPLAIN of an UPDATE or DELETE, which the table providers run while the physical plan is
    /// made: with ExplainDml in the session they record what the leaves would run instead. Its
    /// rows are DataFusion's EXPLAIN's: the logical plan, then the leaves' statements, or for one
    /// the aggregator evaluates (D36) the plan of the SELECT that finds its rows. ANALYZE then runs
    /// the statement, as Postgres does, and adds what it changed and how long it took.
    async fn explain_dml(
        &self,
        explain: Statement,
        block: Option<&Arc<TxBlock>>,
        portal: Option<&Portal<Prepared>>,
    ) -> Result<Response> {
        let Statement::Explain {
            statement, analyze, ..
        } = explain
        else {
            unreachable!("an EXPLAIN");
        };
        let mut inner = *statement;
        if let Statement::Update(update) = &mut inner {
            split_assignments(update)?;
        }
        // The rows it writes are the same with RETURNING or without.
        Returning::take(&mut inner)?;
        let mut rows: Vec<(&str, String)> = Vec::new();
        let mut general = reads_other_tables(&inner);
        if !general {
            let df = self.plan(inner.clone(), block, portal).await?;
            let (mut session, plan) = df.into_parts();
            let recorded = Arc::new(ExplainDml::default());
            session.config_mut().set_extension(recorded.clone());
            match session
                .create_physical_plan(&plan)
                .await
                .map_err(anyhow::Error::from)
            {
                Ok(_) => {
                    rows.push(("logical_plan", plan.display_indent().to_string()));
                    rows.push(("leaf_statements", recorded.take().join("\n")));
                }
                Err(e) if e.chain().any(|c| c.is::<NotOnLeaves>()) => general = true,
                Err(e) => return Err(e),
            }
        }
        if general {
            let (select, target, _) = general_select(&inner, &[])?;
            let df = self.plan(select, block, portal).await?;
            let plan = df.logical_plan();
            rows.push(("logical_plan", plan.display_indent().to_string()));
            rows.push((
                "leaf_statements",
                format!(
                    "the rows the plan finds change on the leaves where every column of {target} \
                     equals theirs (evaluated in the aggregator, design D36)"
                ),
            ));
        }
        if analyze {
            let started = std::time::Instant::now();
            let tag = if matches!(inner, Statement::Update(_)) {
                "UPDATE"
            } else {
                "DELETE"
            };
            let changed = Box::pin(self.modify(inner, block, portal, None)).await?;
            rows.push((
                "execution",
                format!(
                    "{tag} {changed} in {:.3} ms",
                    started.elapsed().as_secs_f64() * 1e3
                ),
            ));
        }
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new("plan_type", DataType::Utf8, false),
            datafusion::arrow::datatypes::Field::new("plan", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(datafusion::arrow::array::StringArray::from_iter_values(
                    rows.iter().map(|r| r.0),
                )),
                Arc::new(datafusion::arrow::array::StringArray::from_iter_values(
                    rows.iter().map(|r| r.1.as_str()),
                )),
            ],
        )?;
        let text = Format::UnifiedText;
        let format = portal.map_or(&text, |p| &p.result_column_format);
        let fields = Arc::new(pg_fields(&schema, format, self.format_options())?);
        let rows: Vec<_> = encode_rows(fields.clone(), batch).collect();
        Ok(Response::Query(QueryResponse::new(
            fields,
            stream::iter(rows),
        )))
    }

    /// Runs an INSERT, UPDATE or DELETE whose RETURNING list `returning` took out of it, and
    /// returns that list over the rows it wrote (D57). `tag`: the command tag before the count.
    async fn returning(
        &self,
        statement: Statement,
        returning: Returning,
        tag: &str,
        block: Option<&Arc<TxBlock>>,
        portal: Option<&Portal<Prepared>>,
    ) -> Result<Response> {
        let mut session = session(&self.state, block, snapshot(&self.settings)).await;
        // Its parameters of the types Describe gave them, their values bound below.
        if let Some(portal) = portal {
            let described = &portal.statement.statement.parameters;
            declare(
                &mut session,
                &described.iter().cloned().map(Some).collect::<Vec<_>>(),
            )?;
        }
        let target = TableReference::bare(returning.table());
        let provider = table(&session, &target)
            .await?
            .ok_or_else(|| Refusal::undefined_table(returning.table()))?;
        // A list Postgres refuses (an aggregate, another table) is refused before anything is
        // written, as Postgres refuses it when planning.
        returning.planned(&session, provider.schema()).await?;
        let others = returning.others();
        let df = if others.is_empty() {
            let returned = Arc::new(Returned::default());
            // Boxed: on the stack, modify's future (general_dml's within it) overflowed a runtime
            // thread's in debug builds.
            Box::pin(self.modify(statement, block, portal, Some(returned.clone()))).await?;
            returning
                .over(&session, provider.schema(), returned.take(), Vec::new())
                .await?
        } else {
            // With FROM or USING: the rows the SELECT finds (D36), each with the rows of the
            // other tables it was joined to, which the leaves do not have.
            let schemas = returning.other_schemas(&session).await?;
            let widths: Vec<usize> = schemas.iter().map(|s| s.fields().len()).collect();
            let others: Vec<(String, usize)> = others.into_iter().zip(widths).collect();
            let (_, kept) =
                Box::pin(self.general_dml(statement, block, portal, None, &others)).await?;
            let (table, written, joined) = match kept {
                Some((written, joined)) => (
                    written.schema(),
                    vec![written],
                    joined.into_iter().map(|b| (b.schema(), vec![b])).collect(),
                ),
                None => (
                    provider.schema(),
                    Vec::new(),
                    schemas.into_iter().map(|s| (s, Vec::new())).collect(),
                ),
            };
            returning.over(&session, table, written, joined).await?
        };
        let df = match portal {
            // The list's parameters only: the statement has read the others, which here, of no
            // type the list gives them, would be read as texts, as a binary uuid[] is not.
            Some(portal) => {
                let read = placeholder_types(df.logical_plan())?;
                let mut list: Portal<Prepared> = Portal::default();
                list.statement = portal.statement.clone();
                list.parameter_format = portal.parameter_format.clone();
                list.parameters = (portal.parameters.iter().enumerate())
                    .map(|(i, p)| {
                        p.clone()
                            .filter(|_| read.contains_key(&format!("${}", i + 1)))
                    })
                    .collect();
                bind(df, &list).await?
            }
            None => df,
        };
        let schema = Arc::new(df.schema().as_arrow().clone());
        let batches = df.collect().await?;
        let text = Format::UnifiedText;
        let format = portal.map_or(&text, |p| &p.result_column_format);
        let fields = Arc::new(pg_fields(&schema, format, self.format_options())?);
        let rows: Vec<_> = batches
            .into_iter()
            .flat_map(|batch| encode_rows(fields.clone(), batch))
            .collect();
        let mut response = QueryResponse::new(fields, stream::iter(rows));
        response.command_tag = tag.to_owned();
        Ok(Response::Query(response))
    }

    /// Runs INSERT / UPDATE / DELETE and returns the affected row count. UPDATE and DELETE run
    /// while the physical plan is made, inside `collect`. With `returned`, the table providers
    /// add each row they write to it (D57).
    async fn modify(
        &self,
        statement: Statement,
        block: Option<&Arc<TxBlock>>,
        portal: Option<&Portal<Prepared>>,
        returned: Option<Arc<Returned>>,
    ) -> Result<usize> {
        let params = portal.map(fast_params);
        let cancel = &self.session.cancel;
        let leaf = leaf_settings(&self.settings);
        // The leaf would return its rows itself, but as Postgres types them, not strata. A block
        // with DDL sees tables of its own, which the fast path does not know (D58).
        if returned.is_none()
            && !block.is_some_and(|b| b.has_ddl())
            && let Some(rows) = fast::modify(
                &self.state,
                &statement,
                block,
                &leaf,
                params.as_ref(),
                cancel,
            )
            .await?
        {
            return Ok(rows as usize);
        }
        if reads_other_tables(&statement) {
            // Boxed, as are the large futures below: in debug builds their state on a runtime
            // thread's stack overflowed it.
            let general = self.general_dml(statement, block, portal, returned, &[]);
            return Ok(Box::pin(general).await?.0);
        }
        let dml = matches!(statement, Statement::Update(_) | Statement::Delete(_))
            .then(|| statement.clone());
        let df = self.plan(statement, block, portal).await?;
        let (mut session, plan) = df.into_parts();
        if let Some(returned) = &returned {
            session.config_mut().set_extension(returned.clone());
        }
        let df = DataFrame::new(session, plan);
        let interrupt = interrupt(&df.task_ctx())?;
        let collected = async { anyhow::Ok(df.collect().await?) };
        let e = match until_cancelled(&self.session.cancel, &interrupt, collected).await {
            Ok(batches) => return Ok(affected_rows(&batches) as usize),
            Err(e) => e,
        };
        // The table refused before any leaf ran the statement.
        match dml {
            Some(dml) if e.chain().any(|c| c.is::<NotOnLeaves>()) => {
                let general = self.general_dml(dml, block, portal, returned, &[]);
                Ok(Box::pin(general).await?.0)
            }
            _ => Err(e),
        }
    }

    /// Runs an UPDATE or DELETE in two steps (D36): a SELECT finds every column of the rows to
    /// change, and for UPDATE their new values, as any query, subqueries, FROM, USING and jsonb
    /// included, in the block's snapshot when there is one; then the leaves change the rows equal
    /// to those (DistributedTable::apply). With `others`, the tables of FROM or USING by the name
    /// RETURNING gives them and their number of columns: also each row written, with the rows of
    /// those tables it was joined to, one batch each, in the same order.
    async fn general_dml(
        &self,
        statement: Statement,
        block: Option<&Arc<TxBlock>>,
        portal: Option<&Portal<Prepared>>,
        returned: Option<Arc<Returned>>,
        others: &[(String, usize)],
    ) -> Result<(usize, Option<(RecordBatch, Vec<RecordBatch>)>)> {
        // The assignments' types as the UPDATE's own plan checks them (vendor's assigned), where
        // Postgres refuses one (`SET m = s.t`, a text to a money: 42804): the SELECT below reads
        // the new values as items of its own, which nothing assigns. Its other errors are the
        // SELECT's to give.
        if let Statement::Update(_) = &statement
            && let Err(e) = self.plan(statement.clone(), block, portal).await
            && e.chain().any(|c| {
                c.downcast_ref::<Refusal>()
                    .is_some_and(|r| r.code == "42804")
            })
        {
            return Err(e);
        }
        let names: Vec<String> = others.iter().map(|(name, _)| name.clone()).collect();
        let (select, target, set) = general_select(&statement, &names)?;
        let declared = portal.map_or(&[][..], |p| &p.statement.parameter_types[..]);
        let settings = snapshot(&self.settings);
        let df = plan_named(&self.state, select, declared, block, settings, false).await?;
        let df = match portal {
            Some(portal) => bind(df, portal).await?,
            None => df,
        };
        let interrupt = interrupt(&df.task_ctx())?;
        let (mut session, plan) = df.into_parts();
        if let Some(returned) = returned {
            session.config_mut().set_extension(returned);
        }
        let provider = table(&session, &target)
            .await?
            .ok_or_else(|| Refusal::undefined_table(&target.to_string()))?;
        let table = provider
            .downcast_ref::<DistributedTable>()
            .context("an UPDATE or DELETE of a table strata does not store")?;
        let def = &table.def;
        let set = set
            .iter()
            .map(|name| {
                let i = def
                    .columns
                    .iter()
                    .position(|c| c.name == *name)
                    .ok_or_else(|| {
                        Refusal::new(
                            "42703",
                            format!(
                                "column \"{name}\" of relation \"{}\" does not exist",
                                def.name
                            ),
                        )
                    })?;
                ensure!(
                    !def.shard_key.contains(name),
                    Refusal::unsupported(format!(
                        "cannot update shard key {name}: the row would belong to another partition"
                    ))
                );
                Ok(i)
            })
            .collect::<Result<Vec<_>>>()?;
        let schema = provider.schema();
        let width = schema.fields().len();
        // An oid alias type's new value read by the type's input function (relations.rs
        // RegText): a relation's name only an async lookup reads, which new_value cannot run.
        let reg = |i: usize| matches!(def.columns[i].ty, crate::types::PgType::Reg(_));
        // A string literal's name refused at the literal, as regclass_values does for VALUES.
        // A regclass's is read by regclassin, as there (digits are the oid, `-` is 0): its
        // column takes that oid, not the text_regclass of the new value's text.
        let mut regclassin: HashMap<usize, ScalarValue> = HashMap::new();
        if let Statement::Update(update) = &statement {
            for (j, (assignment, &i)) in update.assignments.iter().zip(&set).enumerate() {
                if def.columns[i].ty == crate::types::PgType::Reg(crate::types::Reg::Class)
                    && let Expr::Value(datafusion::sql::sqlparser::ast::ValueWithSpan {
                        value: SqlValue::SingleQuotedString(text),
                        ..
                    }) = &assignment.value
                {
                    let read = (session.udf(crate::relations::REGCLASS_OID)?).call(vec![
                        PlanExpr::Literal(ScalarValue::Utf8(Some(text.clone())), None),
                    ]);
                    let projection = LogicalPlanBuilder::empty(true).project([read])?.build()?;
                    let batches = DataFrame::new(session.clone(), projection)
                        .collect()
                        .await?;
                    let batch = batches.first().context("a constant's row")?;
                    regclassin.insert(j, ScalarValue::try_from_array(batch.column(0), 0)?);
                }
                if let crate::types::PgType::Reg(kind) = def.columns[i].ty
                    && kind != crate::types::Reg::Class
                    && let Expr::Value(datafusion::sql::sqlparser::ast::ValueWithSpan {
                        value: SqlValue::SingleQuotedString(text),
                        ..
                    }) = &assignment.value
                    && text != "-"
                    && let Some(Err(refusal)) = crate::pgcatalog::element_oid(kind.name(), text)
                {
                    bail!(refusal.literal(text));
                }
            }
        }
        let plan = match set.iter().any(|&i| reg(i)) {
            false => plan,
            true => {
                let exprs = (plan.schema().columns().into_iter().enumerate()).map(|(k, c)| {
                    let column = PlanExpr::Column(c.clone());
                    let j = k.checked_sub(width);
                    match j.and_then(|j| set.get(j)) {
                        Some(&i) if reg(i) => {
                            let value = match j.and_then(|j| regclassin.get(&j)) {
                                Some(oid) => PlanExpr::Literal(oid.clone(), None),
                                None => column,
                            };
                            PlanExpr::Cast(datafusion::logical_expr::Cast::new_from_field(
                                Box::new(value),
                                Arc::clone(&schema.fields()[i]),
                            ))
                            .alias_qualified(c.relation.clone(), c.name.clone())
                        }
                        _ => column,
                    }
                });
                LogicalPlanBuilder::from(plan).project(exprs)?.build()?
            }
        };
        let write = async {
            let found = DataFrame::new(session.clone(), plan)
                .execute_stream()
                .await?;
            // The row written: the one found, with the new values of SET in place, each as apply
            // wrote it (a text's money by cash_in, a numeric's by its amount, not as cents).
            let cx = crate::datetime::Context::of(session.config_options());
            let written_schema = Arc::new(datafusion::arrow::datatypes::Schema::new(
                schema
                    .fields()
                    .iter()
                    .map(|f| f.as_ref().clone().with_nullable(true))
                    .collect::<Vec<_>>(),
            ));
            let written = |rows: &RecordBatch| -> Result<(RecordBatch, Vec<RecordBatch>)> {
                let mut columns = rows.columns()[..width].to_vec();
                for (j, &i) in set.iter().enumerate() {
                    columns[i] = crate::table::new_value(
                        rows.column(width + j),
                        rows.schema().field(width + j),
                        def.columns[i].ty,
                        &cx,
                    )?;
                }
                let written = RecordBatch::try_new_with_options(
                    written_schema.clone(),
                    columns,
                    &Default::default(),
                )?;
                let mut at = width + set.len();
                let mut joined = Vec::with_capacity(others.len());
                for (_, n) in others {
                    joined.push(rows.project(&(at..at + n).collect::<Vec<_>>())?);
                    at += n;
                }
                Ok((written, joined))
            };
            // The rows go to the leaves part by part (DistributedTable::apply_parts), a row
            // matched to many rows of FROM or USING as often: the leaves change it once, as
            // Postgres does. RETURNING of those rows' columns (`others`) keeps what it returns.
            let kept = std::sync::Mutex::new(Vec::new());
            let applied = (0..width + set.len()).collect::<Vec<_>>();
            let parts = parts(found).map(|part| {
                let part = part?;
                if !others.is_empty() {
                    kept.lock().expect("never poisoned").push(part.clone());
                }
                Ok(part.project(&applied)?)
            });
            let changed = table.apply_parts(&session, &set, parts.boxed()).await?;
            let kept = kept.into_inner().expect("never poisoned");
            let Some(first) = kept.first() else {
                return Ok((changed, None));
            };
            let rows = datafusion::arrow::compute::concat_batches(&first.schema(), &kept)?;
            drop(kept);
            let (written, joined) = written(&distinct_rows(&rows, width)?)?;
            anyhow::Ok((changed, Some((written, joined))))
        };
        let (changed, kept) = until_cancelled(&self.session.cancel, &interrupt, write).await?;
        Ok((changed as usize, kept))
    }

    /// Sends the rows as they are read, so a COPY of any size holds a batch at a time, in a block
    /// as well: the statement ends with its last row. As in Postgres, an error after the first
    /// row (a cancel request, a lost leaf) follows the rows already sent.
    async fn copy_to(
        &self,
        out: &mut Out<'_>,
        source: CopySource,
        mut options: copy::Options,
        block: Option<&Arc<TxBlock>>,
    ) -> Result<Response> {
        // FORCE_QUOTE's columns: those of the table, or of the query (None).
        let mut relation = None;
        let query = match source {
            CopySource::Query(query) => Statement::Query(query),
            CopySource::Table {
                table_name,
                columns,
            } => {
                let session = session(&self.state, block, snapshot(&self.settings)).await;
                let reference = object_name_to_table_reference(table_name.clone(), true)?;
                let provider = table(&session, &reference).await?;
                if let Some(provider) = &provider
                    && provider.table_type() == TableType::View
                {
                    bail!(
                        Refusal::new(
                            "42809",
                            format!("cannot copy from view \"{}\"", reference.table())
                        )
                        .hint("Try the COPY (SELECT ...) TO variant.")
                    );
                }
                let def = (provider.as_ref())
                    .and_then(|p| p.downcast_ref::<DistributedTable>())
                    .map(|t| t.def.clone());
                let copied = match &def {
                    Some(def) => Some(copied_columns(def, columns.clone())?),
                    None => None,
                };
                relation = Some((def.zip(copied), reference.table().to_owned()));
                // As Postgres, without a column list: all but the generated columns (D66).
                let stored = provider
                    .as_ref()
                    .and_then(|p| p.downcast_ref::<DistributedTable>())
                    .filter(|t| t.def.columns.iter().any(|c| c.generated.is_some()))
                    .map(|t| {
                        t.def
                            .columns
                            .iter()
                            .filter(|c| c.generated.is_none())
                            .map(|c| crate::cluster::quote_ident(&c.name))
                            .collect::<Vec<_>>()
                            .join(", ")
                    });
                let columns = match columns.is_empty() {
                    true => stored.unwrap_or_else(|| "*".to_owned()),
                    false => columns
                        .iter()
                        .map(Ident::to_string)
                        .collect::<Vec<_>>()
                        .join(", "),
                };
                let sql = format!("SELECT {columns} FROM {table_name}");
                let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, &sql)?;
                statements.pop().context("COPY's SELECT")?
            }
        };
        let mut cancelled = Box::pin(self.session.cancel.clone().notified_owned());
        let started = async {
            let df = self.plan(query, block, None).await?;
            let schema = Arc::new(df.schema().as_arrow().clone());
            let (session, plan) = df.into_parts();
            let (first, rest) = start_query(session, &plan, true, false).await?;
            anyhow::Ok((schema, first, rest))
        };
        let (schema, first, rest) = tokio::select! {
            biased;
            () = &mut cancelled => bail!(PgWireError::QueryCanceled),
            started = started => started?,
        };
        // As Postgres, once the table's columns or the query were found.
        let names: Vec<String> = (schema.fields().iter())
            .map(|f| crate::names::display(f.name()).to_string())
            .collect();
        let query_columns: Vec<(&str, bool)> = names.iter().map(|n| (n.as_str(), false)).collect();
        let every: Vec<usize> = (0..names.len()).collect();
        match relation {
            Some((Some((def, copied)), _)) => {
                let all: Vec<(&str, bool)> = (def.columns.iter())
                    .map(|c| (c.name.as_str(), c.generated.is_some()))
                    .collect();
                options.resolve(&all, Some(&def.name), &copied)?;
            }
            Some((None, table)) => options.resolve(&query_columns, Some(&table), &every)?,
            None => options.resolve(&query_columns, None, &every)?,
        }
        // Only the types matter here; the format code goes in CopyOutResponse.
        let fields = pg_fields(&schema, &Format::UnifiedText, self.format_options())?;
        // As Postgres, COPY writes timestamptz values in the session's zone (D61).
        let zone = lock(&self.settings).zone();
        let code = options.code();
        let response =
            CopyOutResponse::new(code, fields.len() as i16, vec![code.into(); fields.len()]);
        out.send(PgWireBackendMessage::CopyOutResponse(response))
            .await?;
        let binary = options.format == copy::Format::Binary;
        // uuids go as their 16 bytes in binary COPY, as in the extended protocol's binary format.
        let binary_fields = binary
            .then(|| pg_fields(&schema, &Format::UnifiedBinary, self.format_options()))
            .transpose()?;
        let mut rows = copy::Rows::new(options, fields.len());
        let names = schema
            .fields()
            .iter()
            .map(|f| crate::names::display(f.name()));
        let data = |bytes| PgWireBackendMessage::CopyData(CopyData::new(bytes));
        if let Some(header) = rows.header(names) {
            out.feed(data(rows.convert(header)?)).await?;
        }
        let mut batches =
            stream::iter(first.into_iter().map(Ok)).chain(stream::iter(rest).flatten());
        let mut sent = 0;
        loop {
            let batch = tokio::select! {
                biased;
                () = &mut cancelled => bail!(PgWireError::QueryCanceled),
                batch = batches.next() => batch,
            };
            let Some(batch) = batch else {
                break;
            };
            let batch = crate::vector::for_client(batch?, |_| binary)?;
            let batch = crate::timezone::localize(batch, &zone)?;
            // A `"char"` as charout writes it, or its byte in binary, as a query's rows send it.
            let batch =
                crate::pgcatalog::for_fields(batch, binary_fields.as_deref().unwrap_or(&fields))?;
            // In text, a money as cash_out writes it.
            let batch =
                crate::pgtypes::for_fields(batch, binary_fields.as_deref().unwrap_or(&fields))?;
            let batch =
                crate::multidim::for_fields(batch, binary_fields.as_deref().unwrap_or(&fields))?;
            let batch =
                crate::timezone::infinities(batch, binary_fields.as_deref().unwrap_or(&fields))?;
            // A record as record_out writes it, or record_send in binary.
            let batch = records(batch, binary_fields.as_deref().unwrap_or(&fields))?;
            for row in rows.encode(&batch, &fields)? {
                out.feed(data(rows.convert(row)?)).await?;
                sent += 1;
            }
        }
        if let Some(trailer) = rows.trailer() {
            out.feed(data(trailer)).await?;
        }
        out.send(PgWireBackendMessage::CopyDone(CopyDone::new()))
            .await?;
        Ok(Response::Execution(Tag::new("COPY").with_rows(sent)))
    }

    /// Starts an INSERT that reads the client's data as it comes (D21): CopyHandler feeds it, and
    /// the client's CopyDone waits for its count. Planned here, so that a mistake in the statement
    /// fails it before the client sends any data.
    async fn copy_from(
        &self,
        table_name: ObjectName,
        columns: Vec<Ident>,
        mut options: copy::Options,
        block: Option<&Arc<TxBlock>>,
    ) -> Result<Response> {
        let mut session = session(&self.state, block, snapshot(&self.settings)).await;
        let reference = object_name_to_table_reference(table_name, true)?;
        let provider = match table(&session, &reference).await? {
            Some(provider) => provider,
            // A table created through another aggregator since this one read the catalog.
            None => {
                self.state.sync_catalog().await?;
                table(&session, &reference)
                    .await?
                    .ok_or_else(|| Refusal::undefined_table(&reference.to_string()))?
            }
        };
        let def = provider
            .downcast_ref::<DistributedTable>()
            .context("COPY into a table strata does not store")?
            .def
            .clone();
        let positions = copied_columns(&def, columns)?;
        let all: Vec<(&str, bool)> = (def.columns.iter())
            .map(|c| (c.name.as_str(), c.generated.is_some()))
            .collect();
        options.resolve(&all, Some(&def.name), &positions)?;
        // FREEZE, which Postgres checks once it sent CopyInResponse, before it reads the data
        // (CopyFrom): the COPY fails at the client's first message. Rows are visible as they
        // are written either way here; the checks are what a client can tell.
        let refused = match options.freeze {
            false => None,
            true if !cursors(&self.cursors).is_empty() => Some(Refusal::new(
                "25000",
                "cannot perform COPY FREEZE because of prior transaction activity",
            )),
            true if block.is_some_and(|b| b.put_here(&def.name)) => None,
            true => Some(Refusal::new(
                "55000",
                "cannot perform COPY FREEZE because the table was not created or truncated in \
                 the current subtransaction",
            )),
        };
        let code = options.code();
        let handed = Arc::new(copy::Handed::new(reference.table()));
        session.config_mut().set_extension(handed.clone());
        let decoder = copy::Decoder::new(
            options,
            positions.iter().map(|&p| def.columns[p].clone()).collect(),
            reference.table(),
        )
        .read_in(lock(&self.settings).input_context())
        .handing(handed);
        let input = decoder.schema();
        let (batches, feed) = copy::feed(input.clone());
        let source = provider_as_source(Arc::new(StreamingTable::try_new(
            input.clone(),
            vec![feed],
        )?));
        // What an INSERT naming the COPY's columns plans: each column of the table cast from the
        // data's field, or its DEFAULT (NULL without one) when the COPY leaves it out, or where
        // the field was DEFAULT's marker.
        let target = provider.schema();
        let marked = decoder.has_marks();
        let mut values = Vec::with_capacity(target.fields().len());
        for (i, field) in target.fields().iter().enumerate() {
            let default = || {
                provider
                    .get_column_default(field.name())
                    .cloned()
                    .unwrap_or_else(|| lit(ScalarValue::Null))
            };
            let value = match positions.iter().position(|&p| p == i) {
                Some(at) if marked => {
                    let column =
                        |name: &str| PlanExpr::Column(PlanColumn::new(Some("stdin"), name));
                    when(
                        column(&copy::default_mark(at)),
                        cast(default(), input.field(at).data_type().clone()),
                    )
                    .otherwise(column(input.field(at).name()))?
                }
                Some(at) => {
                    PlanExpr::Column(PlanColumn::new(Some("stdin"), input.field(at).name()))
                }
                None => default(),
            };
            // A regclass's text (copy.rs Decoder), read as regclassin reads it: an oid's
            // digits or a relation's name, which only the async lookup knows.
            let value = match positions.iter().position(|&p| p == i) {
                Some(at)
                    if *input.field(at).data_type() == DataType::Utf8
                        && crate::pgcatalog::reg_of(field) == Some(crate::types::Reg::Class) =>
                {
                    session
                        .udf(crate::relations::REGCLASS_OID)?
                        .call(vec![value])
                }
                _ => value,
            };
            values.push(
                match crate::pgtypes::cast_by_field(field) {
                    true => PlanExpr::Cast(datafusion::logical_expr::Cast::new_from_field(
                        Box::new(value),
                        Arc::clone(field),
                    )),
                    false => cast(value, field.data_type().clone()),
                }
                .alias(field.name()),
            );
        }
        let plan = LogicalPlanBuilder::scan("stdin", source, None)?
            .project(values)?
            .build()?;
        let plan = LogicalPlanBuilder::insert_into(
            plan,
            reference,
            provider_as_source(provider),
            InsertOp::Append,
        )?
        .build()?;
        let df = DataFrame::new(session, plan);
        let task = Arc::new(df.task_ctx());
        let interrupt = interrupt(&task)?;
        let physical = df.create_physical_plan().await?;
        let cancel = self.session.cancel.clone();
        // A cancel while the client sends data ends the COPY at its next message.
        let insert = tokio::spawn(async move {
            let collected = async { anyhow::Ok(collect(physical, task).await?) };
            let batches = until_cancelled(&cancel, &interrupt, collected).await?;
            anyhow::Ok(affected_rows(&batches))
        });
        *self.copy.lock().await = Some(CopyIn {
            decoder,
            batches,
            insert,
            refused: refused.map(anyhow::Error::from),
            _busy: self.session.hold(),
        });
        Ok(Response::CopyIn(CopyResponse::new(
            code,
            positions.len(),
            stream::empty(),
        )))
    }
}

/// A COPY FROM STDIN between its CopyInResponse and the client's CopyDone or CopyFail.
struct CopyIn {
    decoder: copy::Decoder,
    batches: mpsc::Sender<copy::Input>,
    /// The INSERT reading the batches; its result is the row count.
    insert: JoinHandle<Result<u64>>,
    /// What fails the COPY before its data is read.
    refused: Option<anyhow::Error>,
    /// The COPY is shown running while the client sends its data.
    _busy: Busy,
}

/// The INSERT of a COPY stopped reading: its own error is the one to report.
#[derive(Debug)]
struct InsertEnded;

impl std::fmt::Display for InsertEnded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the COPY's insert ended early")
    }
}

impl std::error::Error for InsertEnded {}

impl CopyIn {
    async fn feed(&mut self, data: &[u8]) -> Result<()> {
        if let Some(e) = self.refused.take() {
            return Err(e);
        }
        for batch in self.decoder.feed(data)? {
            self.send(copy::Input::Batch(batch)).await?;
        }
        Ok(())
    }

    async fn send(&self, input: copy::Input) -> Result<()> {
        self.batches
            .send(input)
            .await
            .map_err(|_| InsertEnded.into())
    }

    /// After the client's CopyDone: the rows the INSERT wrote, once it committed, and the NOTICEs
    /// left for the client, which come before an error as well: the rows they skipped came first.
    async fn finish(mut self) -> (Result<u64>, Vec<(String, Option<String>)>) {
        let refused = self.refused.take();
        let sent = async {
            if let Some(e) = refused {
                return Err(e);
            }
            for batch in self.decoder.finish()? {
                self.send(copy::Input::Batch(batch)).await?;
            }
            self.send(copy::Input::End).await
        };
        if let Err(e) = sent.await {
            let notices = self.decoder.take_notices();
            return (Err(self.abandon(e).await), notices);
        }
        let mut notices = self.decoder.take_notices();
        let written = match self.insert.await {
            Ok(written) => written,
            Err(e) => Err(e.into()),
        };
        // A row the leaves refuse ends the COPY before Postgres's count of the rows skipped, the
        // one NOTICE without a CONTEXT.
        if written.is_err() {
            notices.retain(|(_, context)| context.is_some());
        }
        (written, notices)
    }

    /// Ends the COPY with `e`; the INSERT, its data cut short, rolls back. Returns the error to
    /// report: the INSERT's own, when it failed first.
    /// The rows decoded before the mistake go to the INSERT first, which writes them as the COPY
    /// ends: a row of theirs the leaves refuse is the error, as Postgres checks each row before
    /// it reads the next.
    async fn abandon(mut self, e: anyhow::Error) -> anyhow::Error {
        for batch in self.decoder.take_decoded() {
            if self.send(copy::Input::Batch(batch)).await.is_err() {
                break;
            }
        }
        drop(self.batches);
        match self.insert.await {
            Ok(Err(insert)) if e.is::<InsertEnded>() || copy::per_row(&insert) => insert,
            Err(panicked) if e.is::<InsertEnded>() => panicked.into(),
            _ => e,
        }
    }
}

// The client's data for a COPY FROM STDIN. An error ends the COPY: as in Postgres, it fails an
// open block, and pgwire ignores the client's remaining data (simple protocol) or the messages up
// to Sync (extended).
#[async_trait]
impl CopyHandler for Handler {
    async fn on_copy_data<C>(&self, client: &mut C, data: CopyData) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let mut copy = self.copy.lock().await;
        let Some(running) = copy.as_mut() else {
            return Ok(());
        };
        let e = match running.feed(&data.data).await {
            Ok(()) => {
                for message in running.decoder.take_notices() {
                    client.send(notice(message)).await?;
                }
                return Ok(());
            }
            Err(e) => e,
        };
        // As Postgres, which raises them as it reads the rows: those of the rows the error came
        // after.
        for message in running.decoder.take_notices() {
            client.send(notice(message)).await?;
        }
        let running = copy.take().expect("checked above");
        drop(copy);
        let e = running.abandon(e).await;
        Err(self.copy_failed(&e).await)
    }

    async fn on_copy_done<C>(&self, client: &mut C, _done: CopyDone) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let Some(running) = self.copy.lock().await.take() else {
            return Ok(());
        };
        let (written, notices) = running.finish().await;
        for message in notices {
            client.send(notice(message)).await?;
        }
        match written {
            Ok(rows) => {
                // The last statement of a query string that began an implicit block (D59).
                let ended = self.end_implicit(&mut *self.lock_block().await).await;
                if let Err(e) = ended {
                    return Err(self.copy_failed(&e).await);
                }
                let tag = Tag::new("COPY").with_rows(rows as usize);
                client
                    .send(PgWireBackendMessage::CommandComplete(tag.into()))
                    .await?;
                Ok(())
            }
            Err(e) => Err(self.copy_failed(&e).await),
        }
    }

    async fn on_copy_fail<C>(&self, _client: &mut C, message: CopyFail) -> PgWireError
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let e = anyhow!(Refusal::new(
            "57014",
            format!("COPY from stdin failed: {}", message.message)
        ));
        let e = match self.copy.lock().await.take() {
            Some(running) => running.abandon(e).await,
            None => e,
        };
        self.copy_failed(&e).await
    }
}

impl Handler {
    async fn lock_block(&self) -> Locked<'_> {
        Locked {
            block: self.block.lock().await,
            session: &self.session,
            settings: &self.settings,
        }
    }

    async fn copy_failed(&self, e: &anyhow::Error) -> PgWireError {
        self.fail(&mut *self.lock_block().await).await;
        PgWireError::UserError(Box::new(self.error_info(e)))
    }

    /// `error_info`, a cancel worded as Postgres words its cause.
    fn error_info(&self, e: &anyhow::Error) -> ErrorInfo {
        let mut info = error_info(e);
        if info.code == "57014" && self.session.timed_out() {
            info.message = STATEMENT_TIMEOUT.to_owned();
        }
        info
    }
}

/// The columns of `def`, by position, that a COPY's column list names, or all but the generated
/// ones without one, as Postgres's CopyGetAttnums finds them.
fn copied_columns(def: &crate::types::TableDef, columns: Vec<Ident>) -> Result<Vec<usize>> {
    // As Postgres: generated columns are computed, never copied (D66).
    let positions: Vec<usize> = if columns.is_empty() {
        (0..def.columns.len())
            .filter(|&i| def.columns[i].generated.is_none())
            .collect()
    } else {
        let mut positions = Vec::with_capacity(columns.len());
        for column in columns {
            let name = IdentNormalizer::default().normalize(column);
            let position = def
                .columns
                .iter()
                .position(|c| c.name == name)
                .ok_or_else(|| {
                    Refusal::new(
                        "42703",
                        format!(
                            "column \"{name}\" of relation \"{}\" does not exist",
                            def.name
                        ),
                    )
                })?;
            ensure!(
                !positions.contains(&position),
                Refusal::new(
                    "42701",
                    format!("column \"{name}\" specified more than once")
                )
            );
            ensure!(
                def.columns[position].generated.is_none(),
                Refusal::new("42P10", format!("column \"{name}\" is a generated column"))
                    .detail("Generated columns cannot be used in COPY.")
            );
            positions.push(position);
        }
        positions
    };
    Ok(positions)
}

fn notice((message, context): (String, Option<String>)) -> PgWireBackendMessage {
    let mut info = ErrorInfo::new("NOTICE".to_owned(), "00000".to_owned(), message);
    info.where_context = context;
    PgWireBackendMessage::NoticeResponse(info.into())
}

/// The row count of an INSERT's result.
fn affected_rows(batches: &[RecordBatch]) -> u64 {
    batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<UInt64Type>().iter().flatten())
        .sum()
}

/// `DELETE FROM t AS x WHERE x.n = 1` as `DELETE FROM t WHERE t.n = 1`: DataFusion plans a
/// DELETE's WHERE without the table's alias. With USING, general_dml plans the statement as a
/// SELECT, which keeps aliases.
fn dealias(delete: &mut Delete) {
    let (FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from)) = &mut delete.from;
    let ([only], None) = (from.as_mut_slice(), &delete.using) else {
        return;
    };
    let TableFactor::Table { name, alias, .. } = &mut only.relation else {
        return;
    };
    let (Some(taken), Some(table)) = (alias.take(), name.0.last().and_then(|p| p.as_ident()))
    else {
        return;
    };
    let alias = ddl::column_name(&taken.name);
    let table = table.clone();
    let mut requalify = |e: &mut Expr| {
        if let Expr::CompoundIdentifier(parts) = e
            && parts.len() == 2
            && ddl::column_name(&parts[0]) == alias
        {
            parts[0] = table.clone();
        }
        std::ops::ControlFlow::<()>::Continue(())
    };
    let _ = visit_expressions_mut(&mut delete.selection, &mut requalify);
    let _ = visit_expressions_mut(&mut delete.returning, &mut requalify);
}

/// An INSERT, UPDATE or DELETE on an automatically updatable view as it runs on what the view
/// reads (updatable.rs, D63), through views of views until it reaches a table; other statements
/// as they are.
async fn through_views(
    state: &State,
    block: Option<&Arc<TxBlock>>,
    settings: Snapshot,
    mut statement: Statement,
) -> Result<Statement> {
    if updatable::target(&statement).is_none() {
        return Ok(statement);
    }
    let session = session(state, block, settings).await;
    while let Some(name) = updatable::target(&statement) {
        let reference = object_name_to_table_reference(name, true)?;
        let Some(provider) = table(&session, &reference).await? else {
            break;
        };
        let Some(view) = provider.downcast_ref::<ViewTable>() else {
            break;
        };
        let columns: Vec<String> = provider
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let query = view.definition().context("a view without its query")?;
        let mut view = updatable::View::parse(reference.table(), &columns, query)?;
        if let Some((base, true)) = view.base() {
            let base = object_name_to_table_reference(base.clone(), true)?;
            let base_columns = match table(&session, &base).await? {
                Some(p) => p
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect(),
                None => Vec::new(),
            };
            view.expand(&base_columns);
        }
        statement = view.rewrite(statement)?;
    }
    Ok(statement)
}

async fn table(
    session: &SessionState,
    reference: &TableReference,
) -> Result<Option<Arc<dyn TableProvider>>> {
    let schema = session.schema_for_ref(reference.clone())?;
    Ok(schema.table(reference.table()).await?)
}

/// Plans `statement` against the catalog every connection shares; in `block`, its table providers
/// join the client's transaction block.
async fn plan_statement(
    state: &State,
    statement: Statement,
    declared: &[Option<Type>],
    block: Option<&Arc<TxBlock>>,
    settings: Snapshot,
) -> Result<DataFrame> {
    plan_named(state, statement, declared, block, settings, true).await
}

/// `names`: oid alias columns read as names (relations.rs reg_names); without, as the oids the
/// leaves store, which the rows an UPDATE or DELETE finds must match (general_dml).
async fn plan_named(
    state: &State,
    statement: Statement,
    declared: &[Option<Type>],
    block: Option<&Arc<TxBlock>>,
    settings: Snapshot,
    names: bool,
) -> Result<DataFrame> {
    let mut session = session(state, block, settings).await;
    declare(&mut session, declared)?;
    let mut statement = statement;
    if let Statement::Insert(insert) = &mut statement {
        fill_defaults(&session, insert).await?;
    }
    if let Statement::Update(update) = &mut statement {
        update_defaults(&session, update).await?;
    }
    if let Statement::Delete(delete) = &mut statement {
        dealias(delete);
    }
    if let Statement::Insert(insert) = &mut statement
        && let Some(clause) = insert.on.take()
    {
        let alias = insert.table_alias.take().map(|a| a.alias);
        let upsert = Upsert::new(clause, alias)?;
        session.config_mut().set_extension(Arc::new(upsert));
    }
    if let Statement::Update(update) = &statement {
        // DataFusion lets the last assignment win; Postgres refuses the statement.
        let mut set = Vec::new();
        for assignment in &update.assignments {
            if let AssignmentTarget::ColumnName(name) = &assignment.target
                && let Some(column) = name.0.last().and_then(|part| part.as_ident())
            {
                let column = IdentNormalizer::default().normalize(column.clone());
                ensure!(
                    !set.contains(&column),
                    Refusal::new(
                        "42601",
                        format!("multiple assignments to same column \"{column}\"")
                    )
                );
                set.push(column);
            }
        }
    }
    if matches!(statement, Statement::Update(_) | Statement::Delete(_)) {
        session = dml_session(session);
    }
    subscripted_calls(&statement)?;
    mixed_sub_arrays(&statement)?;
    bare_arrays(&statement)?;
    crate::names::name_columns(&mut statement)?;
    crate::pgcatalog::resolve_regclass(state, &mut statement).await?;
    let written = statement.clone();
    let statement = DfStatement::Statement(Box::new(statement));
    let planned = match session.statement_to_plan(statement.clone()).await {
        Ok(plan) => Ok(plan),
        Err(e) => {
            let e = anyhow::Error::from(e);
            if !e.chain().any(table_not_found) {
                Err(e)
            } else {
                // A table created through another aggregator since this one read the catalog.
                // The session shares the context's catalog, so it sees the tables just loaded.
                state.sync_catalog().await?;
                session
                    .statement_to_plan(statement)
                    .await
                    .map_err(anyhow::Error::from)
            }
        }
    };
    let plan = match planned.and_then(|plan| Ok(postgres_semantics(plan)?)) {
        Ok(plan) => plan,
        Err(e) => return Err(crate::resolution::explained(e, &session, &written).await),
    };
    session
        .config_mut()
        .set_extension(Arc::new(Written(written)));
    let plan = match names {
        true => crate::relations::reg_names(plan, &session)?,
        false => plan,
    };
    let plan = nullable_values(plan)?;
    let plan = regclass_values(&session, plan).await?;
    read_literals(&session, &plan).await?;
    Ok(DataFrame::new(session, plan))
}

/// Postgres reads a string literal by its type's input function as it analyzes the statement
/// (coerce_type of an unknown Const), so Parse refuses `SELECT 'x'::inet`, and so does any
/// statement whose plan never evaluates one (`WHERE false AND 'x'::inet IS NULL`). The casts of
/// string literals in `plan`, run as one projection: DataFusion's simplifier leaves a constant
/// it fails to fold to the run. An input function's refusal (a data exception, class 22) is the
/// statement's; other errors are left to the statement's own run, which may not evaluate the
/// cast where this would (a leaf's).
async fn read_literals(session: &SessionState, plan: &LogicalPlan) -> Result<()> {
    use datafusion::logical_expr::Cast;
    let mut casts = Vec::new();
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|e| {
                if let PlanExpr::Cast(Cast { expr, .. }) = e
                    && let PlanExpr::Literal(ScalarValue::Utf8(Some(_)), _) = expr.as_ref()
                {
                    casts.push(e.clone().alias(casts.len().to_string()));
                    return Ok(TreeNodeRecursion::Jump);
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })?;
    if casts.is_empty() {
        return Ok(());
    }
    let projection = LogicalPlanBuilder::empty(true).project(casts)?.build()?;
    let Err(e) = DataFrame::new(session.clone(), projection).collect().await else {
        return Ok(());
    };
    let e = anyhow::Error::from(e);
    match error_info(&e).code.starts_with("22") {
        true => Err(e),
        false => Ok(()),
    }
}

/// A VALUES's constant cast to a regclass column (`INSERT … VALUES ('t')`), read before the
/// statement runs: a relation's name is read by an async function (relations.rs RegText), which
/// DataFusion runs in projections and filters, not in a VALUES's rows.
async fn regclass_values(session: &SessionState, plan: LogicalPlan) -> Result<LogicalPlan> {
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::{Cast, ExprSchemable};
    let regclass = |e: &PlanExpr| {
        matches!(e, PlanExpr::Cast(Cast { expr, field })
        if crate::pgcatalog::reg_of(field) == Some(crate::types::Reg::Class)
            && expr.column_refs().is_empty()
            && !expr.exists(|e| Ok(matches!(e, PlanExpr::Placeholder(_)))).unwrap_or(true)
            && expr.get_type(&DFSchema::empty()).is_ok_and(|t| {
                matches!(t, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8)
            }))
    };
    let mut casts: Vec<PlanExpr> = Vec::new();
    // The other alias types' string literals, read by their input functions here to refuse a
    // name at the literal: a parameter's text (`EXECUTE p('x')`) is placed nowhere.
    let mut refused = None;
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Values(values) = node {
            for e in values.values.iter().flatten() {
                if regclass(e) && !casts.contains(e) {
                    casts.push(e.clone());
                }
                if let PlanExpr::Cast(Cast { expr, field }) = e
                    && let Some(reg) = crate::pgcatalog::reg_of(field)
                    && reg != crate::types::Reg::Class
                    && let PlanExpr::Literal(ScalarValue::Utf8(Some(text)), _) = expr.as_ref()
                    && text != "-"
                    && let Some(Err(refusal)) = crate::pgcatalog::element_oid(reg.name(), text)
                {
                    refused = Some(refusal.literal(text));
                    return Ok(TreeNodeRecursion::Stop);
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if let Some(refusal) = refused {
        bail!(refusal);
    }
    if casts.is_empty() {
        return Ok(plan);
    }
    // A string literal is read by regclassin, which takes digits for the oid; a text's cast is
    // text_regclass (relations.rs TextClassOid), which never does.
    let regclassin = session.udf(crate::relations::REGCLASS_OID)?;
    let read = (casts.iter().enumerate()).map(|(i, c)| {
        let read = match c {
            PlanExpr::Cast(Cast { expr, .. }) if matches!(**expr, PlanExpr::Literal(..)) => {
                regclassin.call(vec![expr.as_ref().clone()])
            }
            c => c.clone(),
        };
        read.alias(i.to_string())
    });
    let projection = LogicalPlanBuilder::empty(true).project(read)?.build()?;
    let batches = DataFrame::new(session.clone(), projection)
        .collect()
        .await?;
    let batch = batches.first().context("a constant's row")?;
    let oids = (0..casts.len())
        .map(|i| ScalarValue::try_from_array(batch.column(i), 0))
        .collect::<datafusion::error::Result<Vec<_>>>()?;
    Ok(plan
        .transform_up_with_subqueries(|node| match node {
            LogicalPlan::Values(mut values) => {
                for e in values.values.iter_mut().flatten() {
                    if let Some(i) = casts.iter().position(|c| c == e)
                        && let PlanExpr::Cast(Cast { field, .. }) = e
                    {
                        let oid = PlanExpr::Literal(oids[i].clone(), None);
                        *e = PlanExpr::Cast(Cast::new_from_field(Box::new(oid), field.clone()));
                    }
                }
                Ok(Transformed::yes(LogicalPlan::Values(values)))
            }
            node => Ok(Transformed::no(node)),
        })?
        .data)
}

/// A planned query with Postgres's semantics where DataFusion's planner has others: subqueries,
/// int4 literals, numeric and float coercions, numeric and jsonb operators. Before type coercion,
/// so that the types described to the client are Postgres's too. A view's query takes them as
/// well (ddl::view_provider): its plan is inlined into a statement's only after these run.
pub fn postgres_semantics(plan: LogicalPlan) -> datafusion::error::Result<LogicalPlan> {
    let plan = crate::subquery::computed_values(plan)?;
    let plan = crate::subquery::set_comparisons(plan)?;
    let plan = crate::lateral::rewrite_plan(plan)?;
    let plan = crate::subquery::rewrite_plan(plan)?;
    let plan = crate::types::pg_int_literals(plan)?;
    let plan = crate::resolution::pg_operands(plan)?;
    let plan = crate::types::pg_numeric_coercion(plan)?;
    let plan = crate::types::pg_float_comparisons(plan)?;
    let plan = crate::types::pg_datetime_literals(plan)?;
    let plan = crate::intervals::pg_interval_comparisons(plan)?;
    let plan = crate::pgtypes::pg_string_elements(plan)?;
    let plan = crate::pgtypes::typed_subqueries(plan)?;
    let plan = crate::bpchar::pg_bpchar_comparisons(plan)?;
    let plan = crate::windows::pg_windows(plan)?;
    let plan = crate::json::pg_jsonb_casts(plan)?;
    let plan = crate::numeric::rewrite_plan(plan)?;
    let plan = crate::json::rewrite_plan(plan)?;
    datafusion::sql::utils::with_cast_marks(plan)
}

/// An INSERT's VALUES with its columns nullable. DataFusion gives them the table's NOT NULL, and
/// building the rows then fails in arrow's words, naming no table ("Column 'column2' is declared
/// as non-nullable"). The leaves check NOT NULL as Postgres words it, the failing row in the DETAIL
/// (ShardedSink's schema is nullable for the same reason).
fn nullable_values(plan: LogicalPlan) -> Result<LogicalPlan> {
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::{Values, WriteOp};
    if !matches!(&plan, LogicalPlan::Dml(dml) if matches!(dml.op, WriteOp::Insert(_))) {
        return Ok(plan);
    }
    let plan = plan.transform_up(|node| match node {
        LogicalPlan::Values(values) => {
            let fields = (values.schema.iter())
                .map(|(q, f)| (q.cloned(), Arc::new(f.as_ref().clone().with_nullable(true))))
                .collect();
            let schema = DFSchema::new_with_metadata(fields, values.schema.metadata().clone())?;
            Ok(Transformed::yes(LogicalPlan::Values(Values {
                schema: Arc::new(schema),
                values: values.values,
            })))
        }
        node => node.recompute_schema().map(Transformed::yes),
    })?;
    Ok(plan.data)
}

/// `session` without the optimizer rules that break DataFusion's DML planning, which hands
/// delete_from / update the filters it finds left in the optimized input:
/// - common subexpression elimination moves a repeated expression into a Projection column
///   (`__common_expr_N`, e.g. the cast in `real_col BETWEEN -1.5 AND 0.5`) that the filters then
///   read, yet the table has no such column;
/// - a WHERE that simplifies to false or NULL (`a = 1 AND a = 2`, `pk IS NULL`, `1 = 0`) becomes
///   an empty relation, which leaves no filter: the statement changed every row. Kept as
///   `Filter: false`, it reaches the leaves as `WHERE false`.
fn dml_session(session: SessionState) -> SessionState {
    const BREAK_DML: [&str; 3] = [
        "common_sub_expression_eliminate",
        "eliminate_filter",
        "propagate_empty_relation",
    ];
    let rules = session
        .optimizers()
        .iter()
        .filter(|rule| !BREAK_DML.contains(&rule.name()))
        .cloned()
        .collect();
    SessionStateBuilder::new_from_existing(session)
        .with_optimizer_rules(rules)
        .build()
}

/// Reloads the catalog or the partition map when a statement found it stale.
pub(crate) async fn refresh(state: &State) {
    // A statement failed on a table changed through another aggregator (D16). Should meta not
    // answer, the leaves keep refusing statements on the old definition and set the flag again.
    if state.cluster.take_catalog_stale()
        && let Err(e) = state.sync_catalog().await
    {
        warn!(error = format!("{e:#}"), "catalog reload failed");
    }
    // Likewise for a partition a rebalance moved.
    if state.cluster.take_map_stale()
        && let Err(e) = state.sync_map().await
    {
        warn!(error = format!("{e:#}"), "partition map reload failed");
    }
}

/// A session over the catalog every connection shares, in `block` if there is one, its reads
/// setting the connection's pgvector parameters (`leaf`).
async fn session(state: &State, block: Option<&Arc<TxBlock>>, settings: Snapshot) -> SessionState {
    refresh(state).await;
    let mut session = state.ctx.state();
    if let Some(limit) = session.config().get_extension::<QueryLimit>() {
        let pool = QueryPool::new(session.runtime_env().memory_pool.clone(), &limit);
        let runtime = RuntimeEnvBuilder::from_runtime_env(session.runtime_env())
            .with_memory_pool(Arc::new(pool))
            .build_arc()
            .expect("the shared runtime's settings build again");
        session = SessionStateBuilder::new_from_existing(session)
            .with_runtime_env(runtime)
            .build();
    }
    // Table providers look for the client's transaction block in the session config;
    // without one, each statement runs in transactions of its own, and its scans read with
    // snapshots of its own (D25).
    // A block's DDL: its statements see its tables, which no other session does (D58).
    if let Some(block) = block.filter(|b| b.has_ddl()) {
        let options = &session.config().options().catalog;
        let default = (
            options.default_catalog.clone(),
            options.default_schema.clone(),
        );
        let catalogs = crate::ddl::overlay(
            session.catalog_list().clone(),
            block.changed(),
            (&default.0, &default.1),
        );
        session = SessionStateBuilder::new_from_existing(session)
            .with_catalog_list(catalogs)
            .build();
    }
    match block {
        Some(block) => session.config_mut().set_extension(block.clone()),
        None => session.config_mut().set_extension(Arc::new(Snapshots::new(
            state.cluster.clone(),
            state.coordinator.fence().clone(),
            state.coordinator.tag(),
        ))),
    }
    session
        .config_mut()
        .set_extension(Arc::new(Interrupt::default()));
    session.config_mut().set_extension(Arc::new(settings.leaf));
    // current_date and the zone the SessionTimeZone rule reads (D61).
    if !crate::timezone::is_utc(&settings.zone) {
        session.config_mut().options_mut().execution.time_zone = Some(settings.zone);
    }
    session
        .config_mut()
        .options_mut()
        .extensions
        .insert(settings.values);
    let statement = crate::clock::now();
    session
        .config_mut()
        .options_mut()
        .extensions
        .insert(crate::clock::StatementStart(statement));
    // The physical planner gives functions the options marked here, else defaults without the
    // session's values (current_setting).
    session.mark_start_execution();
    // now() and its kin read the execution start: the transaction's, as in Postgres (clock.rs).
    session.execution_props_mut().query_execution_start_time =
        Some(block.map_or(statement, |b| b.started(statement)));
    session
}

/// The statement's Interrupt, which `session` gave it.
fn interrupt(task: &TaskContext) -> Result<Arc<Interrupt>> {
    task.session_config()
        .get_extension()
        .context("a session without an Interrupt")
}

/// Runs `write` to its end, or until a cancel request for the connection stops it before its
/// commit begins (D29); a cancel after that has no effect.
async fn until_cancelled<T>(
    cancel: &Notify,
    interrupt: &Interrupt,
    write: impl Future<Output = Result<T>>,
) -> Result<T> {
    let mut write = Box::pin(write);
    tokio::select! {
        biased;
        written = &mut write => return written,
        () = cancel.notified() => {}
    }
    if !interrupt.cancel().await {
        return write.await;
    }
    Err(PgWireError::QueryCanceled.into())
}

/// The types of the parameters of `plan`, as Describe reports them: `declared`'s (the client's,
/// or those of a clause Postgres analyzes first), else an oid's, the wire's, the plan's; none
/// where the plan gives none (Describe's text).
fn described_types(plan: &LogicalPlan, declared: &[Option<Type>]) -> Result<Vec<Option<Type>>> {
    let placeholders = placeholder_types(plan)?;
    let oids = crate::pgcatalog::oid_placeholders(plan)?;
    let wire = crate::pgtypes::placeholder_types(plan)?;
    let count = (placeholders.keys())
        .filter_map(|id| id.strip_prefix('$')?.parse::<usize>().ok())
        .max()
        .unwrap_or(0)
        .max(declared.len());
    (1..=count)
        .map(|i| {
            let id = format!("${i}");
            Ok(match declared.get(i - 1).cloned().flatten() {
                Some(ty) => Some(ty),
                None if oids.contains(&id) => Some(Type::OID),
                None if let Some(ty) = wire.get(&id) => Some(ty.clone()),
                None => match placeholders.get(&id).cloned().flatten() {
                    Some(ty) => Some(crate::vector::pg_type(&ty)?),
                    None => None,
                },
            })
        })
        .collect()
}

/// Puts the values bound in `portal` into the plan's placeholders. Each is decoded as the type the
/// client declared, which the plan gives its placeholder (strata_declared), else as the type the
/// plan gives it, else as text, which is what Describe reported.
async fn bind(df: DataFrame, portal: &Portal<Prepared>) -> Result<DataFrame> {
    let (session, plan) = df.into_parts();
    let wire = &portal.statement.statement.parameters;
    let types = placeholder_types(&plan)?;
    let types: Vec<DataType> = (1..=portal.parameter_len())
        .map(|i| {
            let ty = types.get(&format!("${i}")).cloned().flatten();
            ty.unwrap_or(DataType::Utf8)
        })
        .collect();
    let types: Vec<Option<&DataType>> = types.iter().map(Some).collect();
    let cx = crate::datetime::Context::of(session.config().options());
    let values = crate::pgtypes::bound_values(portal, wire, &types, &cx)?;
    let values = marked_values(values, &plan, portal)?;
    match plan.with_param_values(values) {
        Ok(plan) => Ok(DataFrame::new(session, plan)),
        // The values' types checked in the plan (`$1 + $2`, two texts): Postgres's refusal of
        // the statement, as for its literals (`'1' + '2'`).
        Err(e) => match session.config().get_extension::<Written>() {
            Some(written) => {
                Err(crate::resolution::explained(e.into(), &session, &written.0).await)
            }
            None => Err(e.into()),
        },
    }
}

/// `values` with their placeholders' marks in `plan`, which the values lack: `pg_typeof($1)` of a
/// jsonb is jsonb, of `$1 + 1.5`'s a numeric.
fn marked_values(
    values: ParamValues,
    plan: &LogicalPlan,
    portal: &Portal<Prepared>,
) -> Result<ParamValues> {
    let fields = plan.get_parameter_fields()?;
    Ok(match values {
        ParamValues::List(values) => ParamValues::List(
            (values.into_iter().enumerate())
                .map(|(i, v)| match fields.get(&format!("${}", i + 1)) {
                    Some(Some(field))
                        if v.metadata.is_none()
                            && !field.metadata().is_empty()
                            && v.value.data_type() == *field.data_type() =>
                    {
                        // An enum's label, in text or binary (enum_recv's), read by enum_in:
                        // its value is the label's key and the label (enums.rs).
                        let value = match (crate::enums::of_field(field), v.value) {
                            (Some(oid), ScalarValue::Utf8(Some(label))) => {
                                let ty = crate::enums::current(oid)?;
                                let key = crate::enums::input(&ty, &label).map_err(|e| {
                                    crate::pgtypes::at_parameter(e.into(), portal, i)
                                })?;
                                ScalarValue::Utf8(Some(key))
                            }
                            (_, value) => value,
                        };
                        Ok(ScalarAndMetadata::new(value, Some(field.as_ref().into())))
                    }
                    _ => Ok(v),
                })
                .collect::<Result<_>>()?,
        ),
        values => values,
    })
}

/// The type each placeholder of `plan` takes, where it can be told: DataFusion's inference, plus
/// two places it leaves untyped and Postgres does not, a LIMIT or OFFSET (bigint) and the operand
/// of a cast (the cast's type).
fn placeholder_types(plan: &LogicalPlan) -> Result<HashMap<String, Option<DataType>>> {
    let mut types = plan.get_parameter_types()?;
    let mut infer = |expr: &PlanExpr, ty: &DataType| {
        if let PlanExpr::Placeholder(placeholder) = expr
            && let Some(slot @ None) = types.get_mut(&placeholder.id)
        {
            *slot = Some(ty.clone());
        }
    };
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Limit(limit) = node {
            for expr in [&limit.skip, &limit.fetch].into_iter().flatten() {
                infer(expr, &DataType::Int64);
            }
        }
        node.apply_expressions(|expr| {
            expr.apply(|expr| {
                match expr {
                    // One DataFusion typed in a subquery, whose placeholders its inference does
                    // not read: `(SELECT v FROM t WHERE id = $1), $1 IN (…)` takes an integer.
                    PlanExpr::Placeholder(placeholder) => {
                        if let Some(field) = &placeholder.field {
                            infer(expr, field.data_type());
                        }
                    }
                    PlanExpr::Cast(cast) => infer(&cast.expr, cast.field.data_type()),
                    PlanExpr::TryCast(cast) => infer(&cast.expr, cast.field.data_type()),
                    // `ORDER BY v <-> $1`: pgvector's clients bind the vector undeclared.
                    PlanExpr::ScalarFunction(f) if crate::vector::takes_vectors(f.name()) => {
                        for arg in &f.args {
                            infer(arg, &crate::vector::data_type());
                        }
                    }
                    _ => {}
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })?;
    Ok(types)
}

/// Gives `session`'s planner the types the client declared its parameters in Parse.
fn declare(session: &mut SessionState, declared: &[Option<Type>]) -> Result<()> {
    let fields: Vec<Option<FieldRef>> = (declared.iter())
        .map(|ty| {
            Some(Arc::new(
                crate::fast::pg_type(ty.as_ref()?, -1)?.field("", true),
            ))
        })
        .collect();
    if fields.iter().any(Option::is_some) {
        session.register_udf(Arc::new(ScalarUDF::new_from_impl(DeclaredUdf {
            fields,
            signature: Signature::user_defined(Volatility::Immutable),
        })))?;
    }
    Ok(())
}

/// strata_declared(id): the field of the type the client declared parameter `id` in Parse, which
/// the planner gives its placeholder (vendor's parse_value); of no type where it declared none.
/// Registered for the statement's planning only. Never called.
#[derive(Debug, PartialEq, Eq, Hash)]
struct DeclaredUdf {
    fields: Vec<Option<FieldRef>>,
    signature: Signature,
}

impl ScalarUDFImpl for DeclaredUdf {
    fn name(&self) -> &str {
        "strata_declared"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> datafusion::error::Result<DataType> {
        Ok(DataType::Null)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> datafusion::error::Result<FieldRef> {
        let declared = match args.scalar_arguments.first() {
            Some(Some(ScalarValue::Utf8(Some(id)))) => (id.strip_prefix('$'))
                .and_then(|n| n.parse::<usize>().ok()?.checked_sub(1))
                .and_then(|i| self.fields.get(i).cloned().flatten()),
            _ => None,
        };
        Ok(declared.unwrap_or_else(|| Arc::new(Field::new("", DataType::Null, true))))
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> datafusion::error::Result<ColumnarValue> {
        datafusion::common::not_impl_err!("strata_declared only plans")
    }
}

/// Plans `plan` and reads its first batch, or all of them when not `streamed` (`Spilling`); returns
/// them and the stream of the rest: streamed, or reading back what was held in a file. DataFusion's hash join holds its whole build side and cannot
/// spill. A sort-merge join sorts both sides and buffers through spill files instead, which costs
/// more when the build side fits: it is planned only once a hash join ran out of memory, before
/// any row went out (D18). `optimized`: the logical optimizer has had `plan` already (CachedPlan).
pub(crate) async fn start_query(
    mut session: SessionState,
    plan: &LogicalPlan,
    streamed: bool,
    optimized: bool,
) -> Result<(Vec<RecordBatch>, Option<SendableRecordBatchStream>)> {
    match start(&session, plan, streamed, optimized).await {
        Err(e) if e.is::<HashJoinOutOfMemory>() => {
            info!("{SORT_MERGE}");
            session
                .config_mut()
                .options_mut()
                .optimizer
                .prefer_hash_join = false;
            start(&session, plan, streamed, optimized).await
        }
        started => started,
    }
}

/// `start_query` with the planner's choice of join.
async fn start(
    session: &SessionState,
    plan: &LogicalPlan,
    streamed: bool,
    optimized: bool,
) -> Result<(Vec<RecordBatch>, Option<SendableRecordBatchStream>)> {
    let physical = match optimized {
        true => {
            let planner = session.query_planner();
            planner.create_physical_plan(plan, session).await
        }
        false => session.create_physical_plan(plan).await,
    };
    let physical = match (physical, session.config().get_extension::<Written>()) {
        (Ok(physical), _) => physical,
        (Err(e), None) => return Err(e.into()),
        (Err(e), Some(written)) => {
            return Err(crate::resolution::explained(e.into(), session, &written.0).await);
        }
    };
    // A sort-merge join ignores null awareness: NOT IN over a subquery with a NULL would return
    // rows. Such a plan keeps its hash join and fails.
    let mut hash_join = false;
    let mut null_aware = false;
    physical.apply(|node| {
        if let Some(join) = node.downcast_ref::<HashJoinExec>() {
            hash_join = true;
            null_aware |= join.null_aware;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let attempt = (hash_join && !null_aware).then(|| Attempt::new(session));
    let runtime = match &attempt {
        Some(attempt) => RuntimeEnvBuilder::from_runtime_env(session.runtime_env())
            .with_memory_pool(attempt.clone())
            .build_arc()?,
        None => session.runtime_env().clone(),
    };
    // Without the session's functions, which DataFusion's own task context copies: a physical
    // plan holds the functions it calls and never looks one up by name. Copying and freeing the
    // maps, some 350 names with pg_catalog's and jsonb's, took a sixth of a point SELECT's CPU in
    // the aggregator (T14).
    let task = Arc::new(TaskContext::new(
        None,
        session.session_id().to_owned(),
        session.config().clone(),
        HashMap::new(),
        HashMap::new(),
        HashMap::new(),
        HashMap::new(),
        runtime,
    ));
    let in_order = IN_ORDER.try_with(|in_order| *in_order).unwrap_or(false)
        && physical
            .properties()
            .output_partitioning()
            .partition_count()
            > 1;
    let mut stream: SendableRecordBatchStream = match in_order {
        true => {
            let schema = physical.schema();
            let partitions = execute_stream_partitioned(physical, task)?;
            Box::pin(RecordBatchStreamAdapter::new(
                schema,
                stream::iter(partitions).flatten(),
            ))
        }
        false => execute_stream(physical, task)?,
    };
    stream = caught(stream);
    executing();
    let _ = NOTICES.try_with(|n| raised(n).held = ByRow::default());
    let mut held = Spilling::new(stream.schema());
    loop {
        let at = raised_count();
        let Some(batch) = stream.next().await else {
            break;
        };
        match batch {
            Ok(batch) if streamed => return Ok((vec![batch], Some(stream))),
            Ok(batch) => {
                // Each row's goes out with it, as the client reads the rows (Session::query).
                match batch.num_rows() {
                    0 => {}
                    rows => hold_raised(take_raised_since(at), rows),
                }
                held.push(batch)?
            }
            Err(e) => {
                let e = anyhow::Error::from(e);
                let out_of_memory = e.chain().any(|c| {
                    matches!(
                        c.downcast_ref(),
                        Some(DataFusionError::ResourcesExhausted(_))
                    )
                });
                if let Some(attempt) = attempt.filter(|_| out_of_memory) {
                    drop(stream);
                    if attempt.released().await {
                        return Err(e.context(HashJoinOutOfMemory));
                    }
                }
                return Err(e);
            }
        }
    }
    held.finish()
}

/// `stream`, a panic in it an error of the query rather than the end of the connection: Arrow
/// panics where the strings of one batch pass what an i32 offset reaches, which a query of long
/// strings gets to.
fn caught(stream: SendableRecordBatchStream) -> SendableRecordBatchStream {
    let schema = stream.schema();
    let batches = AssertUnwindSafe(stream).catch_unwind().map(|polled| {
        let (e, words) = match polled {
            Ok(Err(DataFusionError::Execution(words))) => (None, words),
            Ok(batch) => return batch,
            Err(panicked) => {
                let words = (panicked.downcast_ref::<String>().cloned())
                    .or_else(|| panicked.downcast_ref::<&str>().map(|&s| s.to_owned()))
                    .unwrap_or_default();
                (Some(DataFusionError::Internal(words.clone())), words)
            }
        };
        Err(match words.contains("offset overflow") {
            true => DataFusionError::External(Box::new(crate::padding::too_long())),
            false => e.unwrap_or(DataFusionError::Execution(words)),
        })
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, batches))
}

/// The bytes of a result read in full that stay in memory; past them its rows go to a file.
const HELD: usize = 8 << 20;

/// A result read in full before its response goes out, as a statement's in a block is: in memory
/// up to HELD bytes, past them in a file, read back a batch at a time as the rows go out. An
/// Execute with a row limit (JDBC's fetchSize) leaves the rest in its portal, so the rows a
/// block's client has yet to take hold no memory.
struct Spilling {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    bytes: usize,
    file: Option<cursor::Writer>,
}

impl Spilling {
    fn new(schema: SchemaRef) -> Self {
        Self {
            schema,
            batches: Vec::new(),
            bytes: 0,
            file: None,
        }
    }

    fn push(&mut self, batch: RecordBatch) -> Result<()> {
        if let Some(file) = &mut self.file {
            return file.write(&batch);
        }
        self.bytes += batch.get_array_memory_size();
        self.batches.push(batch);
        if self.bytes > HELD {
            let mut file = cursor::Writer::new(&self.schema)?;
            for batch in self.batches.drain(..) {
                file.write(&batch)?;
            }
            self.file = Some(file);
        }
        Ok(())
    }

    /// The batches in memory, or the stream that reads them back from the file.
    fn finish(self) -> Result<(Vec<RecordBatch>, Option<SendableRecordBatchStream>)> {
        let Some(file) = self.file else {
            return Ok((self.batches, None));
        };
        let batches = file.batches()?.map(|b| b.map_err(DataFusionError::from));
        let stream = RecordBatchStreamAdapter::new(self.schema, stream::iter(batches));
        Ok((Vec::new(), Some(Box::pin(stream))))
    }
}

/// A query with a hash join ran out of memory before it sent anything, and let go of what it held.
#[derive(Debug)]
struct HashJoinOutOfMemory;

/// The part of the shared memory pool one run of a query holds. Dropping a failed run's stream
/// only aborts the tasks DataFusion spawned for it; they free their memory once the runtime next
/// gets to them, and a retry started before then finds the pool still full.
#[derive(Debug)]
struct Attempt {
    pool: Arc<dyn MemoryPool>,
    held: AtomicUsize,
}

impl Attempt {
    fn new(session: &SessionState) -> Arc<Self> {
        Arc::new(Self {
            pool: session.runtime_env().memory_pool.clone(),
            held: AtomicUsize::new(0),
        })
    }

    /// Waits for the run to free all it held; false if that takes longer than a retry is worth.
    async fn released(&self) -> bool {
        let freed = async {
            while self.held.load(Ordering::Acquire) > 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(5), freed)
            .await
            .is_ok()
    }
}

impl std::fmt::Display for Attempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.pool, f)
    }
}

impl MemoryPool for Attempt {
    fn name(&self) -> &str {
        self.pool.name()
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.pool.register(consumer)
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.pool.unregister(consumer)
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.pool.grow(reservation, additional);
        self.held.fetch_add(additional, Ordering::AcqRel);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.pool.shrink(reservation, shrink);
        self.held.fetch_sub(shrink, Ordering::AcqRel);
    }

    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> datafusion::error::Result<()> {
        self.pool.try_grow(reservation, additional)?;
        self.held.fetch_add(additional, Ordering::AcqRel);
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.pool.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.pool.memory_limit()
    }
}

impl std::fmt::Display for HashJoinOutOfMemory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a hash join ran out of memory")
    }
}

/// DataFusion keeps only the DML predicates that reference the target table alone: a subquery's,
/// rewritten into a join, or one on a FROM or USING table would vanish, turning the statement into
/// a full-table UPDATE or DELETE. Those statements run as `general_dml` instead.
fn reads_other_tables(statement: &Statement) -> bool {
    match statement {
        Statement::Update(update) => update.from.is_some() || has_subquery(statement),
        Statement::Delete(delete) => delete.using.is_some() || has_subquery(statement),
        _ => false,
    }
}

/// `general_dml`'s SELECT: every column of the target, as `alias.*`, then for UPDATE each SET
/// value. Also the target, and the columns SET assigns.
fn general_select(
    statement: &Statement,
    others: &[String],
) -> Result<(Statement, TableReference, Vec<String>)> {
    let refuse = |what: &str| Refusal::unsupported(format!("{what} is not supported"));
    let (target, from, selection, values, set) = match statement {
        Statement::Update(update) => {
            ensure!(
                update.order_by.is_empty() && update.limit.is_none(),
                refuse("UPDATE ... ORDER BY / LIMIT")
            );
            ensure!(update.table.joins.is_empty(), refuse("UPDATE of a join"));
            let from = match &update.from {
                None => Vec::new(),
                Some(UpdateTableFromKind::AfterSet(from)) => from.clone(),
                Some(UpdateTableFromKind::BeforeSet(_)) => bail!(refuse("UPDATE FROM ... SET")),
            };
            let mut values = Vec::new();
            let mut set = Vec::new();
            for (n, assignment) in update.assignments.iter().enumerate() {
                let AssignmentTarget::ColumnName(name) = &assignment.target else {
                    bail!(refuse("SET (column, ...) = ..."));
                };
                let column = name.0.last().and_then(|part| part.as_ident());
                let column = column.context("a SET target without a column name")?;
                set.push(IdentNormalizer::default().normalize(column.clone()));
                let value = match &assignment.value {
                    // A parameter alone is the column's type, as Postgres's assignment types it
                    // (`SET v = $1` an int4): the common type with the column's, which is the
                    // value still. Not an item of the SELECT's own, which Postgres types text.
                    Expr::Value(datafusion::sql::sqlparser::ast::ValueWithSpan {
                        value: SqlValue::Placeholder(_),
                        ..
                    }) => (
                        format!(
                            "CASE WHEN false THEN {}.{column} ELSE {} END",
                            target_qualifier(&update.table.relation)?,
                            assignment.value
                        ),
                        None,
                    ),
                    value => (value.to_string(), Some(value.clone())),
                };
                values.push((format!("{} AS {SET_ITEM}{}", value.0, n + 1), value.1));
            }
            (&update.table.relation, from, &update.selection, values, set)
        }
        Statement::Delete(delete) => {
            ensure!(
                delete.order_by.is_empty() && delete.limit.is_none(),
                refuse("DELETE ... ORDER BY / LIMIT")
            );
            let (FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables)) =
                &delete.from;
            let [target] = tables.as_slice() else {
                bail!(refuse("DELETE of several tables"));
            };
            ensure!(target.joins.is_empty(), refuse("DELETE of a join"));
            let using = delete.using.clone().unwrap_or_default();
            (
                &target.relation,
                using,
                &delete.selection,
                Vec::new(),
                Vec::new(),
            )
        }
        _ => bail!("not an UPDATE or DELETE: {statement}"),
    };
    let TableFactor::Table { name, .. } = target else {
        bail!(refuse("UPDATE or DELETE of anything but a table"));
    };
    let qualifier = target_qualifier(target)?;
    let mut items = vec![format!("{qualifier}.*")];
    items.extend(values.iter().map(|(item, _)| item.clone()));
    items.extend(
        others
            .iter()
            .map(|o| format!("{}.*", Ident::with_quote('"', o))),
    );
    let mut sql = format!("SELECT {} FROM {target}", items.join(", "));
    for table in &from {
        sql.push_str(&format!(", {table}"));
    }
    if let Some(selection) = selection {
        sql.push_str(&format!(" WHERE {selection}"));
    }
    let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, &sql)?;
    ensure!(statements.len() == 1, "{sql} is not one statement");
    let mut select = statements.remove(0);
    // The client's own expressions and tables again, whose spans are where its statement has
    // them, where Postgres places its refusals; this SELECT's text has them elsewhere.
    if let Statement::Query(query) = &mut select
        && let SetExpr::Select(parsed) = query.body.as_mut()
    {
        for (item, (_, value)) in parsed.projection.iter_mut().skip(1).zip(&values) {
            if let (SelectItem::ExprWithAlias { expr, .. }, Some(value)) = (item, value) {
                *expr = value.clone();
            }
        }
        if selection.is_some() {
            parsed.selection = selection.clone();
        }
        for (table, written) in parsed.from.iter_mut().skip(1).zip(&from) {
            *table = written.clone();
        }
    }
    let reference = object_name_to_table_reference(name.clone(), true)?;
    Ok((select, reference, set))
}

/// The start of the names `general_select` gives an UPDATE's SET values, by which the planner
/// knows them for the UPDATE's (vendor's select.rs SET_ITEM): its aggregates are refused there.
const SET_ITEM: &str = "__strata_set";

/// What `general_select`'s SELECT names the target by: its alias, else its name.
fn target_qualifier(target: &TableFactor) -> Result<String> {
    let TableFactor::Table { name, alias, .. } = target else {
        bail!(Refusal::unsupported(
            "UPDATE or DELETE of anything but a table is not supported"
        ));
    };
    Ok(match alias {
        Some(alias) => alias.name.to_string(),
        None => name.0.last().context("a table without a name")?.to_string(),
    })
}

/// The rows `general_select` finds, in parts of about crate::table::APPLY_PART bytes.
fn parts(found: SendableRecordBatchStream) -> impl futures::Stream<Item = Result<RecordBatch>> {
    let schema = found.schema();
    stream::try_unfold(found, move |mut found| {
        let schema = schema.clone();
        async move {
            let mut part = Vec::new();
            let mut bytes = 0;
            while bytes < crate::table::APPLY_PART {
                let Some(batch) = found.next().await else {
                    break;
                };
                let batch = batch?;
                // Of the rows themselves: a batch may be a slice of a larger one.
                for column in batch.columns() {
                    bytes += column.to_data().get_slice_memory_size()?;
                }
                part.push(batch);
            }
            let part = datafusion::arrow::compute::concat_batches(&schema, &part)?;
            anyhow::Ok((part.num_rows() > 0).then_some((part, found)))
        }
    })
}

/// Of `rows`, each row of the target, its first `width` columns, once: a FROM or USING may match a
/// row many times, which Postgres returns once. Rows compare as what they store, not by `=`, which
/// Postgres refuses of json (pgtypes::no_json_equality).
fn distinct_rows(rows: &RecordBatch, width: usize) -> Result<RecordBatch> {
    use datafusion::arrow::row::{RowConverter, SortField};
    let fields = (rows.schema().fields()[..width].iter())
        .map(|f| SortField::new(f.data_type().clone()))
        .collect();
    let converted = RowConverter::new(fields)?.convert_columns(&rows.columns()[..width])?;
    let mut seen = HashSet::new();
    let keep: datafusion::arrow::array::BooleanArray =
        converted.iter().map(|row| Some(seen.insert(row))).collect();
    Ok(datafusion::arrow::compute::filter_record_batch(
        rows, &keep,
    )?)
}

fn has_subquery(statement: &Statement) -> bool {
    visit_expressions(statement, |expr| match expr {
        Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

impl Handler {
    /// `SET (a, b) = (SELECT random(), random())`: Postgres runs a subquery that reads nothing of
    /// the row being updated once, before the UPDATE (an InitPlan), so both columns get values of
    /// one call. Run here the same way, its row becomes the values; split_assignments would run it
    /// once per column. A subquery that reads the row is refused there.
    async fn volatile_rows(&self, update: &mut Update, block: Option<&Arc<TxBlock>>) -> Result<()> {
        for assignment in &mut update.assignments {
            let (AssignmentTarget::Tuple(_), Expr::Subquery(query)) =
                (&assignment.target, &assignment.value)
            else {
                continue;
            };
            if !calls_volatile(query) {
                continue;
            }
            // Planned alone, a subquery that reads the updated row finds no such column.
            let Ok(df) = self
                .plan(Statement::Query(query.clone()), block, None)
                .await
            else {
                continue;
            };
            let batches = df.collect().await?;
            let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            ensure!(
                rows <= 1,
                Refusal::new(
                    "21000",
                    "more than one row returned by a subquery used as an expression"
                )
            );
            let width = batches.first().map_or(0, |b| b.num_columns());
            let values = match batches.iter().find(|b| b.num_rows() == 1) {
                Some(batch) => (0..width)
                    .map(|i| {
                        let value = ScalarValue::try_from_array(batch.column(i), 0)?;
                        Ok(datafusion::sql::unparser::Unparser::default()
                            .expr_to_sql(&PlanExpr::Literal(value, None))?)
                    })
                    .collect::<Result<Vec<_>>>()?,
                // No row: NULLs, as Postgres assigns.
                None => {
                    let SetExpr::Select(select) = query.body.as_ref() else {
                        continue;
                    };
                    vec![
                        Expr::value(datafusion::sql::sqlparser::ast::Value::Null);
                        select.projection.len()
                    ]
                }
            };
            assignment.value = Expr::Tuple(values);
        }
        Ok(())
    }
}

/// Whether `query` calls a function that gives another value each call.
fn calls_volatile(query: &datafusion::sql::sqlparser::ast::Query) -> bool {
    visit_expressions(query, |e| match e {
        Expr::Function(f) if VOLATILE.contains(&f.name.to_string().to_lowercase().as_str()) => {
            ControlFlow::Break(())
        }
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

/// `SET (a, b) = (x, y)` as `SET a = x, b = y`, and `SET (a, b) = (SELECT x, y …)` as
/// `SET a = (SELECT x …), b = (SELECT y …)`: DataFusion plans single columns only. The subquery then
/// runs once per column, which gives the same values unless it calls a volatile function.
fn split_assignments(update: &mut Update) -> Result<()> {
    let mismatch = || Refusal::new("42601", "number of columns does not match number of values");
    // Postgres's words for `SET (a, b) = (1)` and any other source.
    let source = || {
        Refusal::unsupported(
            "source for a multiple-column UPDATE item must be a sub-SELECT or ROW() expression",
        )
    };
    let mut split = Vec::with_capacity(update.assignments.len());
    for assignment in std::mem::take(&mut update.assignments) {
        let AssignmentTarget::Tuple(columns) = assignment.target else {
            split.push(assignment);
            continue;
        };
        let values = match assignment.value {
            Expr::Tuple(values) => values,
            Expr::Function(row) if row.name.to_string().eq_ignore_ascii_case("row") => {
                let FunctionArguments::List(list) = row.args else {
                    bail!(source());
                };
                list.args
                    .into_iter()
                    .map(|arg| match arg {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(value)) => Ok(value),
                        _ => Err(source()),
                    })
                    .collect::<Result<_, _>>()?
            }
            Expr::Subquery(query) => {
                let SetExpr::Select(select) = query.body.as_ref() else {
                    bail!(Refusal::unsupported(
                        "SET (...) = a subquery other than a SELECT"
                    ));
                };
                ensure!(
                    !calls_volatile(&query),
                    Refusal::unsupported(
                        "SET (...) = a subquery that reads the updated row and calls a volatile \
                         function: assign each column on its own"
                    )
                );
                select
                    .projection
                    .iter()
                    .map(|item| {
                        let mut one = query.clone();
                        let SetExpr::Select(select) = one.body.as_mut() else {
                            unreachable!("a SELECT above");
                        };
                        select.projection = vec![item.clone()];
                        Expr::Subquery(one)
                    })
                    .collect()
            }
            _ => bail!(source()),
        };
        ensure!(values.len() == columns.len(), mismatch());
        for (column, value) in columns.into_iter().zip(values) {
            split.push(Assignment {
                target: AssignmentTarget::ColumnName(column),
                value,
            });
        }
    }
    update.assignments = split;
    Ok(())
}

/// Functions that give another value each call.
const VOLATILE: &[&str] = &[
    "random",
    "clock_timestamp",
    "timeofday",
    "gen_random_uuid",
    "uuid",
];

/// Writes out what DataFusion does not plan in an INSERT: DEFAULT VALUES, DEFAULT in VALUES, and
/// rows shorter than the table without a column list, whose last columns Postgres fills with their
/// defaults. A default is the column's DEFAULT, or NULL: a serial's id comes from the sink, and a
/// column without one is NULL in Postgres too.
async fn fill_defaults(session: &SessionState, insert: &mut Insert) -> Result<()> {
    let width = match insert.source.as_ref().map(|q| q.body.as_ref()) {
        Some(SetExpr::Values(values)) => values.rows.iter().map(|r| r.content.len()).max(),
        _ => None,
    };
    let TableObject::TableName(name) = &insert.table else {
        return Ok(());
    };
    let reference = object_name_to_table_reference(name.clone(), true)?;
    let Some(provider) = table(session, &reference).await? else {
        return Ok(());
    };
    let Some(table) = provider.downcast_ref::<DistributedTable>() else {
        return Ok(());
    };
    let def = &table.def;
    let column = |name: &str| ObjectName::from(vec![Ident::new(name)]);
    if insert.source.is_none() {
        // DEFAULT VALUES: the first column's default given, DataFusion fills the others.
        let first = &def.columns[0];
        let sql = format!("VALUES ({})", column_default(first)?);
        insert.source = Some(
            Parser::new(&PostgreSqlDialect {})
                .try_with_sql(&sql)?
                .parse_query()?,
        );
        insert.columns = vec![column(&first.name)];
        return Ok(());
    }
    if insert.columns.is_empty()
        && let Some(width) = width
        && width < def.columns.len()
    {
        insert.columns = def.columns[..width]
            .iter()
            .map(|c| column(&c.name))
            .collect();
    }
    if !default_in_values(insert) {
        return Ok(());
    }
    let listed: Vec<String> = match insert.columns.is_empty() {
        true => def.columns.iter().map(|c| c.name.clone()).collect(),
        false => insert
            .columns
            .iter()
            .map(|c| c.0.last().and_then(|p| p.as_ident()).map(normalized))
            .collect::<Option<_>>()
            .context("a column list entry without a name")?,
    };
    let Some(SetExpr::Values(values)) = insert.source.as_mut().map(|q| q.body.as_mut()) else {
        return Ok(());
    };
    for row in &mut values.rows {
        for (i, expr) in row.content.iter_mut().enumerate() {
            if !is_default(expr) {
                continue;
            }
            let name = listed.get(i).context("more values than columns")?;
            let c = def
                .columns
                .iter()
                .find(|c| c.name == *name)
                .ok_or_else(|| {
                    Refusal::new("42703", format!("column \"{name}\" does not exist"))
                })?;
            *expr = column_default(c)?;
        }
    }
    Ok(())
}

/// The column's DEFAULT, or its domain's (typdefault), or NULL: a serial's id comes from the sink.
fn column_default(c: &crate::types::Column) -> Result<Expr> {
    let domain = (c.default.is_none())
        .then(|| {
            c.domain
                .and_then(|d| crate::domains::current(d).ok()?.default)
        })
        .flatten();
    Ok(
        match (c.default.as_ref().or(domain.as_ref()), c.auto_increment) {
            (Some(sql), false) => Parser::new(&PostgreSqlDialect {})
                .try_with_sql(sql)?
                .parse_expr()?,
            _ => Expr::value(SqlValue::Null),
        },
    )
}

fn is_default(expr: &Expr) -> bool {
    matches!(expr, Expr::Identifier(ident)
        if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("default"))
}

/// `SET c = DEFAULT` as the column's default, which DataFusion would read as a column named
/// default. A serial's next id is the sink's, which an UPDATE does not reach.
async fn update_defaults(session: &SessionState, update: &mut Update) -> Result<()> {
    if !update.assignments.iter().any(|a| is_default(&a.value)) {
        return Ok(());
    }
    let TableFactor::Table { name, .. } = &update.table.relation else {
        return Ok(());
    };
    let reference = object_name_to_table_reference(name.clone(), true)?;
    let Some(provider) = table(session, &reference).await? else {
        return Ok(());
    };
    let Some(table) = provider.downcast_ref::<DistributedTable>() else {
        return Ok(());
    };
    for assignment in &mut update.assignments {
        if !is_default(&assignment.value) {
            continue;
        }
        let AssignmentTarget::ColumnName(name) = &assignment.target else {
            continue;
        };
        let Some(name) = name.0.last().and_then(|p| p.as_ident()).map(normalized) else {
            continue;
        };
        let Some(c) = table.def.columns.iter().find(|c| c.name == name) else {
            continue;
        };
        ensure!(
            !c.auto_increment,
            Refusal::unsupported(format!(
                "SET {name} = DEFAULT of a column whose default is a sequence's next value"
            ))
        );
        assignment.value = column_default(c)?;
    }
    Ok(())
}

fn default_in_values(insert: &Insert) -> bool {
    let Some(SetExpr::Values(values)) = insert.source.as_ref().map(|q| q.body.as_ref()) else {
        return false;
    };
    values
        .rows
        .iter()
        .flat_map(|row| &row.content)
        .any(is_default)
}

/// The connection's block, locked while a statement runs. Unlocked, it tells SHOW PROCESSLIST what
/// the connection is in until its next statement.
struct Locked<'a> {
    block: tokio::sync::MutexGuard<'a, Block>,
    session: &'a Session,
    /// Whose application_name pg_stat_activity shows, as the statement left it.
    settings: &'a std::sync::Mutex<Settings>,
}

impl std::ops::Deref for Locked<'_> {
    type Target = Block;

    fn deref(&self) -> &Block {
        &self.block
    }
}

impl std::ops::DerefMut for Locked<'_> {
    fn deref_mut(&mut self) -> &mut Block {
        &mut self.block
    }
}

impl Drop for Locked<'_> {
    fn drop(&mut self) {
        // Postgres's names, as in pg_stat_activity.
        self.session.idle_in(match *self.block {
            Block::None => "idle",
            Block::Open(_) => "idle in transaction",
            Block::Failed(_) => "idle in transaction (aborted)",
        });
        // Not to wait on a settings guard of the statement's own still held: the name shown is
        // then the one before it, until the next statement ends.
        if let Ok(application) = (self.settings.try_lock()).map(|s| s.value_of("application_name"))
        {
            self.session
                .name_application(application.as_deref().unwrap_or(""));
        }
    }
}

/// arrow_pg::encode_recordbatch, with vectors in the form each column is sent in (vector.rs).
fn encode_rows(
    fields: Arc<Vec<FieldInfo>>,
    batch: RecordBatch,
) -> Box<dyn Iterator<Item = PgWireResult<DataRow>> + Send + Sync> {
    // The session's zone, which the rows' timestamptz values are written in (D61).
    let zone = fields.first().map(|f| f.format_options().time_zone.clone());
    let batch = records(batch, &fields)
        .and_then(|batch| crate::vector::for_fields(batch, &fields))
        .and_then(|batch| crate::pgcatalog::for_fields(batch, &fields))
        .and_then(|batch| crate::pgtypes::for_fields(batch, &fields))
        .and_then(|batch| match &zone {
            Some(zone) => Ok(crate::timezone::localize(batch, zone)?),
            None => Ok(batch),
        })
        .and_then(|batch| crate::multidim::for_fields(batch, &fields))
        .and_then(|batch| crate::timezone::infinities(batch, &fields));
    let rows: Box<dyn Iterator<Item = PgWireResult<DataRow>> + Send + Sync> = match batch {
        Ok(batch) => arrow_pg::encode_recordbatch(fields.clone(), batch),
        Err(e) => Box::new(std::iter::once(Err(PgWireError::ApiError(Box::new(e))))),
    };
    match crate::client_encoding::of_fields(&fields) {
        Some(client) => Box::new(
            rows.map(move |row| crate::client_encoding::row_to_client(row?, &fields, client)),
        ),
        None => rows,
    }
}

/// `batch`'s structs as Postgres sends records, which arrow-pg writes otherwise (`(c,"")` for a
/// NULL field, `\"` in a quoted one): each field as a column of its own is sent, in record_out's
/// text, quoted where Postgres quotes it, or record_send's binary, each field after its type's
/// oid. A batch without them is sent as it is.
fn records(batch: RecordBatch, fields: &[FieldInfo]) -> datafusion::common::Result<RecordBatch> {
    use datafusion::arrow::array::{Array, ArrayRef};
    use datafusion::arrow::datatypes::{Field, Schema};
    let is_struct = |c: &ArrayRef| matches!(c.data_type(), DataType::Struct(_));
    if !batch.columns().iter().any(is_struct) {
        return Ok(batch);
    }
    let schema = batch.schema();
    let mut new_fields: Vec<_> = schema.fields().iter().cloned().collect();
    let mut columns = batch.columns().to_vec();
    for (i, column) in columns.iter_mut().enumerate() {
        let Some(info) = fields.get(i).filter(|_| is_struct(column)) else {
            continue;
        };
        let binary = info.format() == FieldFormat::Binary;
        let array = record_values(column.as_struct(), binary, info.format_options().clone())?;
        new_fields[i] = Arc::new(Field::new(
            new_fields[i].name(),
            array.data_type().clone(),
            true,
        ));
        *column = array;
    }
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(new_fields)),
        columns,
    )?)
}

/// Each of `structs` as record_out's text (`binary`: record_send's bytes), its fields in
/// `options`' styles: records', and a cast of a record to text (pgtypes.rs).
pub(crate) fn record_values(
    structs: &datafusion::arrow::array::StructArray,
    binary: bool,
    options: Arc<pgwire::types::format::FormatOptions>,
) -> datafusion::common::Result<datafusion::arrow::array::ArrayRef> {
    use datafusion::arrow::array::{Array, ArrayRef, BinaryBuilder, StringBuilder};
    use datafusion::arrow::datatypes::Schema;
    use datafusion::common::DataFusionError;
    let external = |e: PgWireError| DataFusionError::External(Box::new(e));
    let inner = RecordBatch::try_new_with_options(
        Arc::new(Schema::new(structs.fields().clone())),
        structs.columns().to_vec(),
        &datafusion::arrow::record_batch::RecordBatchOptions::new()
            .with_row_count(Some(structs.len())),
    )?;
    let format = match binary {
        true => Format::UnifiedBinary,
        false => Format::UnifiedText,
    };
    // In UTF-8: the record's text or binary value is converted whole (client_encoding.rs).
    let mut options = options.as_ref().clone();
    "UTF8".clone_into(&mut options.client_encoding);
    let infos = pg_fields(&inner.schema(), &format, Some(Arc::new(options))).map_err(external)?;
    let oids: Vec<u32> = infos.iter().map(|f| f.datatype().oid()).collect();
    let (mut texts, mut binaries) = (StringBuilder::new(), BinaryBuilder::new());
    for (row, encoded) in encode_rows(Arc::new(infos), inner).enumerate() {
        let encoded = encoded.map_err(external)?;
        if structs.is_null(row) {
            texts.append_null();
            binaries.append_null();
            continue;
        }
        // A DataRow's fields: each a length, -1 for NULL, and its bytes.
        let mut data = &encoded.data[..];
        let mut values: Vec<Option<&[u8]>> = Vec::with_capacity(oids.len());
        for _ in &oids {
            let (length, rest) = data.split_at(4);
            let length = i32::from_be_bytes(length.try_into().expect("four bytes"));
            let (value, rest) = rest.split_at(length.max(0) as usize);
            values.push((length >= 0).then_some(value));
            data = rest;
        }
        if binary {
            let mut out = Vec::new();
            out.extend_from_slice(&(oids.len() as i32).to_be_bytes());
            for (oid, value) in oids.iter().zip(&values) {
                out.extend_from_slice(&oid.to_be_bytes());
                match value {
                    Some(value) => {
                        out.extend_from_slice(&(value.len() as i32).to_be_bytes());
                        out.extend_from_slice(value);
                    }
                    None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                }
            }
            binaries.append_value(out);
            continue;
        }
        let mut out = String::from("(");
        for (n, value) in values.iter().enumerate() {
            if n > 0 {
                out.push(',');
            }
            let Some(value) = value else { continue };
            let value = String::from_utf8_lossy(value);
            let quote = value.is_empty()
                || value
                    .chars()
                    .any(|c| matches!(c, '"' | '\\' | '(' | ')' | ',') || c.is_ascii_whitespace());
            if !quote {
                out.push_str(&value);
                continue;
            }
            out.push('"');
            for c in value.chars() {
                if matches!(c, '"' | '\\') {
                    out.push(c);
                }
                out.push(c);
            }
            out.push('"');
        }
        out.push(')');
        texts.append_value(out);
    }
    let array: ArrayRef = match binary {
        true => Arc::new(binaries.finish()),
        false => Arc::new(texts.finish()),
    };
    Ok(array)
}

/// The type of `field` where arrow-pg's is not Postgres's: jsonb for Arrow's JSON extension type,
/// which it would send as text: jsonb columns and what `->` returns (D35); vector for an
/// unmarked List<Float32>, which it would send as real[] (vector.rs); record for a struct; text
/// for no type; and strata's marked types.
pub(crate) fn pg_type(field: &datafusion::arrow::datatypes::Field) -> Option<Type> {
    // A multidimensional array is its elements' array type (multidim.rs).
    if crate::multidim::ndims(field.data_type()) > 1 {
        let flat = crate::multidim::flat_field(&Arc::new(field.clone()));
        return pg_type(&flat).or_else(|| arrow_pg::datatypes::field_into_pg_type(&flat).ok());
    }
    if crate::json::is_jsonb(field) {
        Some(Type::JSONB)
    } else if crate::vector::is_vector(field.data_type()) {
        Some(crate::vector::PG_TYPE.clone())
    } else if let Some(ty) = crate::pgcatalog::wire_type(field) {
        Some(ty)
    } else if let Some(oid) = crate::composite::of_field(field) {
        Some(crate::composite::wire_type(oid))
    } else if matches!(field.data_type(), DataType::Struct(_)) {
        // A record (records), which arrow-pg names by its fields: `(key, value)`.
        Some(Type::RECORD)
    } else if *field.data_type() == DataType::Null {
        // `SELECT NULL`, `SELECT $1`: Postgres resolves an output column of unknown type to text.
        Some(Type::TEXT)
    } else {
        crate::pgtypes::wire_type(field)
    }
}

/// arrow-pg's fields with Postgres's types (pg_type), and the names the client sees (names.rs).
fn pg_fields(
    schema: &datafusion::arrow::datatypes::Schema,
    format: &Format,
    options: Option<Arc<pgwire::types::format::FormatOptions>>,
) -> PgWireResult<Vec<FieldInfo>> {
    // A multidimensional array is its elements' array type, as one dimension's (multidim.rs).
    let schema = &crate::multidim::flat_schema(schema);
    let fields = arrow_schema_to_pg_fields(schema, format, options)?;
    let fields: Vec<FieldInfo> = fields
        .into_iter()
        .zip(schema.fields())
        .map(|(info, field)| {
            let mut ty = pg_type(field).unwrap_or_else(|| info.datatype().clone());
            // A relation's, namespace's or function's name, whose oid is not at hand
            // (relations.rs reg_names): text in binary is its bytes.
            if matches!(
                ty,
                Type::REGCLASS
                    | Type::REGNAMESPACE
                    | Type::REGPROC
                    | Type::REGROLE
                    | Type::REGCONFIG
            ) && info.format() == FieldFormat::Binary
            {
                ty = Type::TEXT;
            }
            // Arrays of them, and of regtype's names, are text's array in binary: arrow-pg
            // sends a list of text's elements.
            if matches!(
                ty,
                Type::REGCLASS_ARRAY
                    | Type::REGNAMESPACE_ARRAY
                    | Type::REGPROC_ARRAY
                    | Type::REGTYPE_ARRAY
                    | Type::REGROLE_ARRAY
                    | Type::REGCONFIG_ARRAY
            ) && info.format() == FieldFormat::Binary
            {
                ty = Type::TEXT_ARRAY;
            }
            FieldInfo::new(
                crate::names::display(info.name()).to_owned(),
                info.table_id(),
                info.column_id(),
                ty,
                info.format(),
            )
            .with_format_options(info.format_options().clone())
        })
        .collect();
    // As Postgres, which refuses to send a name the client's encoding has no character of.
    if let Some(client) = crate::client_encoding::of_fields(&fields) {
        for field in &fields {
            crate::client_encoding::check_name(field.name(), client)?;
        }
    }
    Ok(fields)
}

/// Writes `batch` to a cursor's rows, with what computing it raised by the rows it goes before.
fn write_noticed(
    writer: &mut cursor::Writer,
    batch: &RecordBatch,
    raised: Vec<ErrorInfo>,
) -> Result<()> {
    let start = writer.rows();
    match batch.num_rows() {
        0 => writer.raised(start, raised),
        rows => {
            let mut by_row = ByRow::default();
            by_row.add(raised, rows);
            let mut at = start;
            for (run, raised) in by_row.0 {
                writer.raised(at, raised);
                at += run;
            }
        }
    }
    writer.write(batch)
}

/// Ends a block without committing.
async fn abandon(open: Arc<TxBlock>) {
    // Nothing else holds the block between statements; if something did, dropping this
    // reference would still roll back once the last one goes.
    if let Ok(open) = Arc::try_unwrap(open) {
        open.rollback().await;
    }
}

/// The rows of a streamed result as they reach the client. A cancel request ends them with 57014;
/// DataFusion stops when the stream is dropped. An error raised while they are read gets its
/// SQLSTATE: pgwire would report it as XX000. `busy` shows the statement running until the rows
/// end. What reading them raises goes to the statement's NOTICES, which pgwire sends before the
/// rows that follow.
fn streamed_rows(
    response: QueryResponse,
    cancelled: Pin<Box<OwnedNotified>>,
    busy: Option<Busy>,
) -> QueryResponse {
    let fields = response.row_schema();
    let notices = NOTICES.try_with(Arc::clone).ok();
    let state = Some((response, cancelled, busy, notices.clone()));
    let rows = stream::unfold(state, |state| async move {
        let (mut response, mut cancelled, busy, notices) = state?;
        tokio::select! {
            biased;
            () = &mut cancelled => {
                let e = match &busy {
                    Some(busy) if busy.timed_out() => PgWireError::UserError(Box::new(
                        ErrorInfo::new("ERROR".to_owned(), "57014".to_owned(), STATEMENT_TIMEOUT.to_owned()),
                    )),
                    _ => PgWireError::QueryCanceled,
                };
                Some((Err(e), None))
            }
            row = in_scope(notices.as_ref(), response.data_rows().next()) => match row? {
                Err(PgWireError::ApiError(e)) => {
                    let info = error_info(&anyhow::Error::from_boxed(e));
                    Some((Err(PgWireError::UserError(Box::new(info))), None))
                }
                row => Some((row, Some((response, cancelled, busy, notices)))),
            },
        }
    });
    let response = QueryResponse::new(fields, rows);
    match notices {
        Some(notices) => response.with_notices(Arc::new(move || take_notices(&notices))),
        None => response,
    }
}

/// `f` with `notices` as its NOTICES, if any.
async fn in_scope<F: Future>(notices: Option<&Notices>, f: F) -> F::Output {
    match notices {
        Some(notices) => NOTICES.scope(notices.clone(), f).await,
        None => f.await,
    }
}

/// The connection's pgvector parameters, the lock released at once: a future holding it is not
/// Send.
/// The settings lock goes before the statement awaits anything.
fn snapshot(settings: &std::sync::Mutex<Settings>) -> Snapshot {
    lock(settings).snapshot()
}

fn leaf_settings(settings: &std::sync::Mutex<Settings>) -> LeafSettings {
    lock(settings).leaf()
}

fn cursors(cursors: &std::sync::Mutex<Cursors>) -> std::sync::MutexGuard<'_, Cursors> {
    cursors.lock().expect("cursors are never poisoned")
}

/// The protocol's named statements of `store`, as pg_prepared_statements lists them.
fn protocol_statements(
    store: &dyn std::any::Any,
) -> Arc<Vec<(String, crate::prepare::Description)>> {
    // The client's store is pgwire's (DefaultClient), whose type the simple protocol's handler
    // is not told.
    let store = (store.downcast_ref::<pgwire::api::store::MemPortalStore<Prepared>>())
        .expect("the portal store is pgwire's MemPortalStore");
    let listed = (store.statements().into_iter())
        .filter(|stored| stored.id != DEFAULT_NAME)
        .map(|stored| {
            let text = stored.statement.sql.clone().unwrap_or_default();
            (stored.id.clone(), stored.statement.description(text))
        })
        .collect();
    Arc::new(listed)
}

fn prepares(prepares: &std::sync::Mutex<Prepares>) -> std::sync::MutexGuard<'_, Prepares> {
    prepares
        .lock()
        .expect("prepared statements are never poisoned")
}

/// The block, if its DDL changes what its statements mean to it alone, until it commits: they are
/// planned against its tables, and their plans kept by none (D58).
fn with_ddl(block: &Block) -> Option<Arc<TxBlock>> {
    match block {
        Block::Open(open) if open.has_ddl() => Some(open.clone()),
        _ => None,
    }
}

fn lock(settings: &std::sync::Mutex<Settings>) -> std::sync::MutexGuard<'_, Settings> {
    settings.lock().expect("settings are never poisoned")
}

/// Postgres's message for a statement its statement_timeout cancelled.
const STATEMENT_TIMEOUT: &str = "canceling statement due to statement timeout";

fn error_response(e: &anyhow::Error) -> Response {
    Response::Error(Box::new(error_info(e)))
}

pub(crate) fn error_info(e: &anyhow::Error) -> ErrorInfo {
    // A role statement's error with Postgres's code (roles.rs).
    if let Some(failure) = e.chain().find_map(role_failure) {
        let mut info = ErrorInfo::new("ERROR".to_owned(), failure.code.to_owned(), failure.message);
        info.hint = failure.hint;
        return info;
    }
    // Raised by pgwire or arrow-pg with Postgres's code (a parameter that does not decode, ...).
    if let Some(PgWireError::UserError(info)) = e.chain().find_map(|c| c.downcast_ref()) {
        return ErrorInfo::new(
            info.severity.clone(),
            info.code.clone(),
            info.message.clone(),
        );
    }
    let message = crate::names::scrub(&pg_wording(e).unwrap_or_else(|| crate::table::message(e)));
    let (code, message) = match postgres_error(e) {
        // Of the leaf statements a client waits on, strata cancels one only to break a deadlock
        // across leaves (deadlock.rs); the scans it cancels once dropped (scan.rs) report to no
        // one. Clients retry on 40P01 as they would after a deadlock Postgres breaks.
        Some(db)
            if db.code() == &SqlState::QUERY_CANCELED
                && db.message() == "canceling statement due to user request" =>
        {
            (
                SqlState::T_R_DEADLOCK_DETECTED.code(),
                format!("deadlock across leaves, broken by cancelling this statement: {message}"),
            )
        }
        // Clients act on the code: retry on 40001, tell a unique violation from other failures.
        // The leaf's own words, as Postgres reports them: the chain around them ("db error:
        // ERROR: ...") names strata's internals, not the client's statement.
        Some(db) => {
            // Of the statement the fast path sent as the client wrote it, Postgres's CONTEXT too
            // (where in a json literal its parser stopped); another leaf statement's is of what
            // strata sent (an INSERT of two rows fails with `COPY ep, line 1`).
            let mut info = leaf_info("ERROR", db, e.downcast_ref::<fast::Sent>().is_some());
            // Of a COPY FROM's row, the line of the client's data it is in.
            if let Some(placed) = e.chain().find_map(|c| c.downcast_ref::<copy::Placed>()) {
                info.where_context = Some(placed.context.clone());
            }
            return info;
        }
        // A value strata refused as it sent it to a leaf (ToSql, numeric's text): Postgres's
        // words alone, as for any input it refuses.
        None if let Some(refusal) = e.chain().find_map(|c| {
            let sent = c.downcast_ref::<tokio_postgres::Error>()?;
            std::error::Error::source(sent)?.downcast_ref::<Refusal>()
        }) =>
        {
            (refusal.code, refusal.message.clone())
        }
        None => (e.chain().find_map(sqlstate).unwrap_or("XX000"), message),
    };
    let mut info = ErrorInfo::new("ERROR".to_owned(), code.to_owned(), message);
    if let Some(refusal) = e.chain().find_map(|c| c.downcast_ref::<Refusal>()) {
        info.detail = refusal.detail.clone();
        info.hint = refusal.hint.as_deref().map(str::to_owned);
        info.where_context = refusal.context.as_deref().map(str::to_owned);
    }
    // A value past a numeric(p,s), as an INSERT's or UPDATE's cast to the column refuses it.
    if let Some(refusal) = e.chain().find_map(|c| match c.downcast_ref() {
        Some(ArrowError::InvalidArgumentError(m)) => decimal_overflow(m),
        _ => None,
    }) {
        info.message = refusal.message;
        info.detail = refusal.detail;
    }
    // A column of the table an INSERT's VALUES names (vendor/datafusion-sql's mark).
    if let Some(desc) = e.chain().find_map(|c| match c.downcast_ref() {
        Some(DataFusionError::Context(desc, _)) => desc.strip_prefix("strata: column "),
        _ => None,
    }) && let Some((column, table)) = desc
        .strip_suffix(" out of reach")
        .and_then(|d| d.split_once(" of table "))
    {
        info.detail = Some(format!(
            "There is a column named {column} in table {table}, but it cannot be referenced \
             from this part of the query."
        ));
    }
    if let Some(table) = (info.code == "42P01")
        .then(|| info.message.strip_prefix(UNMARKED))
        .flatten()
    {
        info.detail = Some(format!(
            "There is an entry for table {table}, but it cannot be referenced from this part \
             of the query."
        ));
        info.hint =
            Some("To reference that table, you must mark this subquery with LATERAL.".to_owned());
    }
    if info.code == "42P18" && info.message == EMPTY_ARRAY {
        info.hint =
            Some("Explicitly cast to the desired type, for example ARRAY[]::integer[].".to_owned());
    }
    info
}

/// A leaf's error or notice `db` as the client gets it, its CONTEXT if `context`.
fn leaf_info(severity: &str, db: &DbError, context: bool) -> ErrorInfo {
    // A user type's leaf name (`"domain 16400"`) named as the client knows it.
    let mut info = ErrorInfo::new(
        severity.to_owned(),
        db.code().code().to_owned(),
        crate::domains::shown(db.message()),
    );
    info.detail = db.detail().map(crate::domains::shown);
    info.hint = db.hint().map(crate::domains::shown);
    // The object the error is about, which clients read (psycopg's diag, pgjdbc's
    // ServerErrorMessage): ORMs tell unique keys apart by the constraint. A partition's schema on
    // the leaf is public on the aggregator.
    let partition = |s: &str| {
        s.strip_prefix('p')
            .is_some_and(|n| n.parse::<u32>().is_ok())
    };
    info.schema = db
        .schema()
        .map(|s| if partition(s) { "public" } else { s }.to_owned());
    info.table = db.table().map(str::to_owned);
    info.column = db.column().map(str::to_owned);
    info.datatype = db.datatype().map(|d| {
        crate::domains::leaf_oid(d)
            .and_then(|oid| {
                crate::roles::current()
                    .types
                    .by_oid(i64::from(oid))
                    .cloned()
            })
            .map_or_else(|| d.to_owned(), |t| t.name)
    });
    info.constraint = db.constraint().map(str::to_owned);
    if context {
        info.where_context = db.where_().map(str::to_owned);
    }
    info
}

/// Sends what a leaf raised running the client's statement as the fast path sent it, as
/// `raise_notice` does.
pub(crate) fn raise_leaf_notices(leaf: Vec<DbError>) {
    for db in leaf {
        // tsqueryin's of a literal points into the leaf's text (at a parameter the fast path
        // made of it): at the client's literal instead, once, as the aggregator raises it.
        if db.position().is_some()
            && let Some(literal) = (db.message())
                .strip_prefix("text-search query doesn't contain lexemes: \"")
                .and_then(|rest| rest.strip_suffix('"'))
        {
            raise_literal_notice("tsquery", literal, 0, db.message(), true);
            continue;
        }
        let notice = leaf_info(db.severity(), &db, true);
        let _ = NOTICES.try_with(|n| raised(n).notices.push(notice));
    }
}

/// The SQLSTATE Postgres reports for the same mistake, for errors raised in the aggregator: clients
/// pick the exception they raise by it (psycopg2.errors.UndefinedTable, ...), and psql prints it.
pub(crate) fn sqlstate(cause: &(dyn std::error::Error + 'static)) -> Option<&'static str> {
    if let Some(refusal) = cause.downcast_ref::<Refusal>() {
        return Some(refusal.code);
    }
    // Postgres's limit is its stack's, max_stack_depth.
    if let Some(ParserError::RecursionLimitExceeded) = cause.downcast_ref() {
        return Some("54001");
    }
    if cause.is::<ParserError>() {
        return Some("42601");
    }
    match cause.downcast_ref() {
        Some(PgWireError::QueryCanceled) => return Some("57014"),
        Some(PgWireError::FailedToParseParameter(_)) => return Some("22P02"),
        Some(PgWireError::InvalidRustTypeForParameter(_)) => return Some("42804"),
        _ => {}
    }
    match cause.downcast_ref() {
        Some(ArrowError::DivideByZero) => return Some("22012"),
        // A number past the type it is cast to (arrow's message for a string is "Cannot cast").
        Some(ArrowError::CastError(m))
            if m.starts_with("Can't cast value") || int_out_of_range(m).is_some() =>
        {
            return Some("22003");
        }
        // A string that does not read as the type it is cast to: COPY's text fields, literals.
        Some(ArrowError::CastError(_)) => return Some("22P02"),
        // INSERT … VALUES builds its rows with the table's schema, NOT NULL included.
        Some(ArrowError::InvalidArgumentError(m))
            if m.ends_with("is declared as non-nullable but contains null values") =>
        {
            return Some("23502");
        }
        // A value past a numeric's precision, as cast, or as computed.
        Some(ArrowError::InvalidArgumentError(m)) if decimal_overflow(m).is_some() => {
            return Some("22003");
        }
        Some(ArrowError::ArithmeticOverflow(_)) => return Some("22003"),
        _ => {}
    }
    if ambiguous(cause).is_some() {
        return Some("42702");
    }
    if let Some(SchemaError::FieldNotFound { .. }) = cause.downcast_ref() {
        return Some("42703");
    }
    // Retried with the reloaded catalog or map, the statement no longer meets the old definition
    // or reaches the old leaf.
    if cause.is::<CatalogChanged>() || cause.is::<PartitionMoved>() {
        return Some("40001");
    }
    if table_not_found(cause) {
        return Some("42P01");
    }
    match cause.downcast_ref()? {
        DataFusionError::NotImplemented(_) => Some("0A000"),
        DataFusionError::ResourcesExhausted(_) => Some("53200"),
        // A function's own refusal of unknown literals (date_trunc, overlaps, to_char).
        DataFusionError::Plan(m)
            if coercion_refusal(m).is_some_and(|words| words.ends_with(" is not unique")) =>
        {
            Some("42725")
        }
        // Arguments of types no signature takes (`v <-> 1`): Postgres finds no such function or
        // operator.
        DataFusionError::Plan(m)
            if m.contains("No function matches the given name and argument types") =>
        {
            Some("42883")
        }
        // A name no function has: to Postgres, no function of that name takes those arguments.
        DataFusionError::Plan(m) if m.starts_with("Invalid function '") => Some("42883"),
        // A parameter a context typed after one of "any" read it unknown, placed there (vendor's
        // unknown_parameters_refused): to Postgres an ambiguous one.
        DataFusionError::Diagnostic(_, inner)
            if matches!(inner.as_ref(), DataFusionError::Plan(m)
                if m.starts_with("could not determine data type of parameter ")) =>
        {
            Some("42P08")
        }
        DataFusionError::Plan(m) if planner_code(m).is_some() => planner_code(m),
        DataFusionError::Plan(m) if negative_limit(m).is_some() => negative_limit(m).map(|n| n.0),
        // DataFusion checks the rows an INSERT or COPY writes against NOT NULL before any leaf
        // does; it has no error type for this either (check_not_null_constraints).
        DataFusionError::Execution(m)
            if m.ends_with("has null but schema specifies non-nullable") =>
        {
            Some("23502")
        }
        DataFusionError::Execution(m) if m.starts_with(SUBQUERY_ROWS) => Some("21000"),
        _ => None,
    }
}

/// DataFusion's check of an uncorrelated scalar subquery (ScalarSubqueryExec); a correlated one is
/// strata's (subquery.rs), in Postgres's words already.
const SUBQUERY_ROWS: &str = "Scalar subquery returned more than one row";

/// The integer type whose arithmetic Arrow found overflowing ("Overflow happened on:
/// 2147483647 + 1"), which its message does not name; the exact result does, as a sum,
/// difference, product or quotient of two of a type fits the next wider one: past an int8 a
/// bigint's, past an int4 an integer's, else a smallint's.
fn overflowed(m: &str) -> Option<&'static str> {
    let on = m.strip_prefix("Overflow happened on: ")?;
    let n = |s: &str| s.trim().parse::<i128>().ok();
    let exact = match on.strip_prefix("- ") {
        Some(x) => -n(x)?,
        None => {
            let (a, op, b) = [" + ", " - ", " * ", " / "]
                .into_iter()
                .find_map(|op| on.split_once(op).map(|(a, b)| (a, op.trim(), b)))?;
            let (a, b) = (n(a)?, n(b)?);
            match op {
                "+" => a + b,
                "-" => a - b,
                "*" => a.checked_mul(b)?,
                _ => a.checked_div(b)?,
            }
        }
    };
    Some(match exact {
        x if i64::try_from(x).is_err() => "bigint",
        x if i32::try_from(x).is_err() => "integer",
        _ => "smallint",
    })
}

/// Postgres's refusal of the value Arrow's cast found past a Decimal128 ("1234.50 is too large to
/// store in a Decimal128 of precision 5. Max is 999.99"): the scale is its limit's digits after
/// the point.
fn decimal_overflow(m: &str) -> Option<Refusal> {
    let (_, rest) = m.split_once(" to store in a Decimal128 of precision ")?;
    let (precision, limit) = rest.split_once(". ")?;
    let limit = (limit.strip_prefix("Max is ")).or_else(|| limit.strip_prefix("Min is "))?;
    let scale = limit.split_once('.').map_or(0, |(_, digits)| digits.len());
    Some(crate::numeric::field_overflow(
        precision.parse().ok()?,
        scale as u32,
    ))
}

/// The integer type Arrow's cast of a number past it names, as Postgres names it: of an integer
/// ("Can't cast value 3000000000 to type Int32"), of a decimal ("value of 1e19 is out of range
/// Int64").
fn int_out_of_range(m: &str) -> Option<&'static str> {
    let ty = if m.starts_with("Can't cast value ") {
        m.rsplit_once(" to type ")?.1
    } else if m.starts_with("value of ") {
        m.rsplit_once(" is out of range ")?.1
    } else {
        return None;
    };
    match ty {
        "Int16" => Some("smallint"),
        "Int32" => Some("integer"),
        "Int64" => Some("bigint"),
        _ => None,
    }
}

/// The code and Postgres's words for DataFusion's refusal of a negative LIMIT or OFFSET, which
/// Postgres refuses as it executes the query (ExecLimit's recompute_limits).
fn negative_limit(m: &str) -> Option<(&'static str, &'static str)> {
    if m.starts_with("LIMIT must be >= 0") {
        Some(("2201W", "LIMIT must not be negative"))
    } else if m.starts_with("OFFSET must be >=0") {
        Some(("2201X", "OFFSET must not be negative"))
    } else {
        None
    }
}

/// A subscript right after ARRAY[...] or a call, which Postgres's grammar refuses (42601 at the
/// `[`) and sqlparser reads: only a column or a parenthesized expression takes one there.
fn subscripted_calls(statement: &Statement) -> Result<()> {
    let found = visit_expressions(statement, |e| match e {
        Expr::CompoundFieldAccess { root, access_chain }
            if matches!(root.as_ref(), Expr::Array(_) | Expr::Function(_))
                && matches!(access_chain.first(), Some(AccessExpr::Subscript(_))) =>
        {
            ControlFlow::Break(datafusion::sql::sqlparser::ast::Spanned::span(root.as_ref()).end)
        }
        _ => ControlFlow::Continue(()),
    });
    if let ControlFlow::Break(end) = found {
        bail!(
            Refusal::new("42601", "syntax error at or near \"[\"")
                .at((end.line, end.column), Point::After("[".to_owned()))
        );
    }
    Ok(())
}

/// An ARRAY[...] or a sub-array of both sub-arrays (`[1]`) and other elements, which Postgres's
/// grammar refuses (42601) at the first element unlike the first one and sqlparser reads:
/// `ARRAY[[1], ARRAY[2]]` at ARRAY, `ARRAY[1, [2]]` at the `[`. Of other elements than literals,
/// names and arrays, whose first word the statement has no node of, the planner's refusal stands.
fn mixed_sub_arrays(statement: &Statement) -> Result<()> {
    use datafusion::sql::sqlparser::ast::Spanned;
    let bare = |e: &Expr| matches!(e, Expr::Array(a) if !a.named);
    let found = visit_expressions(statement, |e| match e {
        Expr::Array(array)
            if let Some(first) = array.elem.first()
                && let Some(other) = array.elem.iter().find(|x| bare(x) != bare(first)) =>
        {
            ControlFlow::Break(other.clone())
        }
        _ => ControlFlow::Continue(()),
    });
    let ControlFlow::Break(other) = found else {
        return Ok(());
    };
    let start = other.span().start;
    let (near, point) = match &other {
        Expr::Array(array) if !array.named => {
            // The `[`s before its first element, where its span starts: the first of them.
            let mut brackets = 0;
            let mut e = &other;
            while let Expr::Array(a) = e
                && !a.named
                && let Some(first) = a.elem.first()
            {
                (brackets, e) = (brackets + 1, first);
            }
            let point = Point::Nth {
                word: "[".to_owned(),
                skip: brackets.max(1) - 1,
                back: true,
            };
            ("[".to_owned(), point)
        }
        Expr::Array(_) => ("ARRAY".to_owned(), Point::Before("array".to_owned())),
        Expr::Value(_) | Expr::Identifier(_) => (other.to_string(), Point::At),
        _ => return Ok(()),
    };
    if start.line == 0 {
        return Ok(());
    }
    bail!(
        Refusal::new("42601", format!("syntax error at or near \"{near}\""))
            .at((start.line, start.column), point)
    );
}

/// A `[...]` that is no array's element, which sqlparser reads as an array (bare_arrays).
const BARE_ARRAY: &str = "syntax error at or near \"[\"";

/// `[...]` where it is not an element of an array, which Postgres's grammar refuses (42601) and
/// sqlparser reads as an array: `SELECT [1]`, `ARRAY[[1]::int[]]`. Placed from the statement's
/// text (bare_array).
fn bare_arrays(statement: &Statement) -> Result<()> {
    let bare = |e: &Expr| matches!(e, Expr::Array(a) if !a.named);
    let mut elements = HashSet::new();
    let _ = visit_expressions(statement, |e| {
        if let Expr::Array(array) = e {
            elements.extend(array.elem.iter().map(|x| x as *const Expr));
        }
        ControlFlow::<()>::Continue(())
    });
    let stray = visit_expressions(statement, |e| {
        match bare(e) && !elements.contains(&(e as *const Expr)) {
            true => ControlFlow::Break(()),
            false => ControlFlow::Continue(()),
        }
    });
    ensure!(
        stray.is_continue(),
        DataFusionError::Plan(BARE_ARRAY.to_owned())
    );
    Ok(())
}

/// A subquery in FROM reads an item before it without LATERAL (vendor/datafusion-sql).
const UNMARKED: &str = "invalid reference to FROM-clause entry for table ";

/// An array literal of no elements no cast types (vendor's sql_array_literal).
const EMPTY_ARRAY: &str = "cannot determine type of empty array";

/// The code of a planner error that already has Postgres's words (vendor/datafusion-sql,
/// `strata:`).
fn planner_code(m: &str) -> Option<&'static str> {
    if m.starts_with(UNMARKED) {
        return Some("42P01");
    }
    if m.contains(" columns available but ") {
        return Some("42P10");
    }
    if m == BARE_ARRAY {
        return Some("42601");
    }
    // A parameter no context typed (vendor's values::typed_parameter).
    if m.starts_with("could not determine data type of parameter ") || m == EMPTY_ARRAY {
        return Some("42P18");
    }
    // A name no parameter has: Postgres finds no function of that call's shape.
    if m.starts_with("Unknown parameter name ") {
        return Some("42883");
    }
    // A call the vendored planner makes without resolution (AT TIME ZONE, OVERLAPS) of types no
    // function of the name takes.
    if m.starts_with("function ") && m.ends_with(" does not exist") {
        return Some("42883");
    }
    if m.ends_with(" must appear in the GROUP BY clause or be used in an aggregate function") {
        return Some("42803");
    }
    if m.starts_with("set-returning functions are not allowed in ") {
        return Some("0A000");
    }
    if m == "cannot compare record types with different numbers of columns" {
        return Some("42804");
    }
    if m == "SELECT DISTINCT ON expressions must match initial ORDER BY expressions" {
        return Some("42P10");
    }
    if m.starts_with("window function ") && m.ends_with(" requires an OVER clause") {
        return Some("42809");
    }
    // A join USING's names (vendor's relation/join.rs using_key, merged_join).
    if m.starts_with("common column name ") {
        return Some("42702");
    }
    if m.contains(" specified in USING clause does not exist in ") {
        return Some("42703");
    }
    if m.ends_with(" appears more than once in USING clause") {
        return Some("42701");
    }
    (m.starts_with("INSERT has more ")
        || m == "VALUES lists must all be the same length"
        || m == "WITH TIES cannot be specified without ORDER BY clause"
        || m == "unequal number of entries in row expressions"
        || m.starts_with("wrong number of parameters on "))
    .then_some("42601")
}

/// The name a reference finds twice: DataFusion's ambiguous reference, or none where it finds none
/// of columns of one name told apart by a mark (names.rs, a partial alias list), which Postgres has
/// under the one name.
fn ambiguous<'a>(cause: &'a (dyn std::error::Error + 'static)) -> Option<&'a str> {
    if let Some(SchemaError::AmbiguousReference { field }) = cause.downcast_ref() {
        return Some(field.name.as_str());
    }
    let Some(SchemaError::FieldNotFound {
        field,
        valid_fields,
    }) = cause.downcast_ref()
    else {
        return None;
    };
    let alike = (valid_fields.iter())
        .filter(|c| {
            crate::names::marked(&c.name)
                && crate::names::display(&c.name) == field.name
                && (field.relation.is_none() || c.relation == field.relation)
        })
        .count();
    (alike > 1).then_some(field.name.as_str())
}

/// The words a function's coerce_types refused its arguments with, which DataFusion keeps as
/// text only, in its own: `Function 'f' user-defined coercion failed with: External error:
/// <words>. No function matches the given name and argument types …`.
/// coercion_refusal's words, owned.
pub(crate) fn coercion_words(m: &str) -> Option<String> {
    coercion_refusal(m).map(str::to_owned)
}

fn coercion_refusal(m: &str) -> Option<&str> {
    let (_, words) = m.split_once("user-defined coercion failed with: ")?;
    let words = words.split(". No function matches ").next()?;
    let error = ["External error: ", "Error during planning: "];
    Some(
        error
            .iter()
            .find_map(|e| words.strip_prefix(e))
            .unwrap_or(words),
    )
}

/// Postgres's words for the mistakes sqlparser and DataFusion word their own way: clients show
/// them to users, and tools match on them.
fn pg_wording(e: &anyhow::Error) -> Option<String> {
    for cause in e.chain() {
        if let Some(DataFusionError::Plan(m)) = cause.downcast_ref()
            && planner_code(m).is_some()
        {
            return Some(m.clone());
        }
        if let Some(DataFusionError::Plan(m)) = cause.downcast_ref()
            && let Some((_, words)) = negative_limit(m)
        {
            return Some(words.to_owned());
        }
        if let Some(DataFusionError::Plan(m)) = cause.downcast_ref()
            && let Some(words) = coercion_refusal(m)
        {
            return Some(words.to_owned());
        }
        if let Some(ParserError::ParserError(m)) = cause.downcast_ref() {
            return syntax_error(m).map(|(near, _)| match near {
                None => "syntax error at end of input".to_owned(),
                Some(near) => format!("syntax error at or near \"{near}\""),
            });
        }
        if let Some(ArrowError::DivideByZero) = cause.downcast_ref() {
            return Some("division by zero".to_owned());
        }
        if let Some(ArrowError::CastError(m)) = cause.downcast_ref()
            && let Some(ty) = int_out_of_range(m)
        {
            return Some(format!("{ty} out of range"));
        }
        if let Some(ArrowError::ArithmeticOverflow(m)) = cause.downcast_ref()
            && let Some(ty) = overflowed(m)
        {
            return Some(format!("{ty} out of range"));
        }
        if let Some(DataFusionError::Execution(m)) = cause.downcast_ref()
            && m.starts_with(SUBQUERY_ROWS)
        {
            return Some(crate::subquery::MORE_THAN_ONE_ROW.to_owned());
        }
        if let Some(name) = ambiguous(cause) {
            return Some(format!("column reference \"{name}\" is ambiguous"));
        }
        if let Some(SchemaError::FieldNotFound { field, .. }) = cause.downcast_ref() {
            return Some(match &field.relation {
                None => format!("column \"{}\" does not exist", field.name),
                Some(relation) => format!("column {relation}.{} does not exist", field.name),
            });
        }
        if table_not_found(cause) {
            let Some(DataFusionError::Plan(m)) = cause.downcast_ref() else {
                continue;
            };
            let name = &m["table '".len()..m.len() - "' not found".len()];
            // Resolved in the default catalog and schema, which the statement did not name.
            let name = name.rsplit('.').next().unwrap_or(name);
            return Some(format!("relation \"{name}\" does not exist"));
        }
        if let Some(DataFusionError::Plan(m)) = cause.downcast_ref()
            && let Some(name) = m
                .strip_prefix("Invalid function '")
                .and_then(|m| m.split('\'').next())
        {
            return Some(format!("function {name} does not exist"));
        }
    }
    None
}

/// A line and column of the statement's text, 1-based, as sqlparser gives them.
type Location = (u64, u64);

fn role_failure(cause: &(dyn std::error::Error + 'static)) -> Option<crate::roles::ParseFailure> {
    match cause.downcast_ref() {
        Some(ParserError::ParserError(m)) => crate::roles::decode(m),
        _ => None,
    }
}

/// What a sqlparser message says it found, None at the end of the input, and where:
/// "Expected: an expression, found: ; at Line: 1, Column: 23". At the end of the input sqlparser
/// gives no location ("found: EOF"): None, the end being where Postgres points too.
fn syntax_error(m: &str) -> Option<(Option<&str>, Option<Location>)> {
    let (_, found) = m.split_once(", found: ")?;
    if found == "EOF" {
        return Some((None, None));
    }
    let (token, at) = found.rsplit_once(" at Line: ")?;
    let (line, column) = at.split_once(", Column: ")?;
    let at = (line.parse().ok()?, column.trim().parse().ok()?);
    Some(((token != "EOF").then_some(token), Some(at)))
}

/// The string literals of `sql` Postgres types text before an input function reads them, and so
/// places the function's refusal nowhere: one cast to a string type (`'x'::text::uuid`), or in a
/// column of a VALUES other than INSERT's that has only them (or NULLs), which is text then
/// (`FROM (VALUES ('x')) t(p)`); next to a typed row's value it is read as that type.
fn texted_literals(sql: &str) -> HashSet<String> {
    texted_places(sql)
        .into_iter()
        .map(|(text, _)| text)
        .collect()
}

/// `texted_literals`, each with its place in `sql`.
fn texted_places(sql: &str) -> HashSet<(String, Location)> {
    use datafusion::sql::sqlparser::ast::{
        ArrayElemTypeDef, DataType as SqlType, Query, Visit, Visitor,
    };
    fn stringy(ty: &SqlType) -> bool {
        match ty {
            SqlType::Text
            | SqlType::Varchar(_)
            | SqlType::CharacterVarying(_)
            | SqlType::Char(_)
            | SqlType::Character(_) => true,
            SqlType::Custom(name, _) => {
                matches!(name.to_string().to_lowercase().as_str(), "bpchar" | "name")
            }
            SqlType::Array(
                ArrayElemTypeDef::SquareBracket(inner, _) | ArrayElemTypeDef::AngleBracket(inner),
            ) => stringy(inner),
            _ => false,
        }
    }
    fn text(e: &Expr) -> Option<(String, Location)> {
        let Expr::Value(v) = e else {
            return None;
        };
        let at = (v.span.start.line, v.span.start.column);
        match &v.value {
            SqlValue::SingleQuotedString(s) | SqlValue::EscapedStringLiteral(s) => {
                Some((s.clone(), at))
            }
            SqlValue::DollarQuotedString(d) => Some((d.value.clone(), at)),
            _ => None,
        }
    }
    struct Texted {
        insert_source: Option<*const Query>,
        found: HashSet<(String, Location)>,
    }
    impl Visitor for Texted {
        type Break = ();
        fn pre_visit_statement(&mut self, statement: &Statement) -> ControlFlow<()> {
            if let Statement::Insert(Insert {
                source: Some(source),
                ..
            }) = statement
            {
                self.insert_source = Some(std::ptr::from_ref(source.as_ref()));
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
            if let SetExpr::Values(values) = query.body.as_ref()
                && self.insert_source != Some(std::ptr::from_ref(query))
            {
                let null = |e: &Expr| matches!(e, Expr::Value(v) if v.value == SqlValue::Null);
                let width = values.rows.first().map_or(0, |row| row.content.len());
                for j in 0..width {
                    let column: Vec<&Expr> = (values.rows.iter())
                        .filter_map(|row| row.content.get(j))
                        .collect();
                    if column.iter().all(|e| text(e).is_some() || null(e)) {
                        self.found.extend(column.into_iter().filter_map(text));
                    }
                }
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
            if let Expr::Cast {
                expr, data_type, ..
            } = expr
                && stringy(data_type)
            {
                self.found.extend(text(expr));
            }
            ControlFlow::Continue(())
        }
    }
    let mut texted = Texted {
        insert_source: None,
        found: HashSet::new(),
    };
    if let Ok(statements) = Parser::parse_sql(&PostgreSqlDialect {}, sql) {
        let _ = statements.visit(&mut texted);
    }
    texted.found
}

/// The characters before each line of a text.
struct Lines(Vec<usize>);

impl Lines {
    fn of(text: &str) -> Self {
        let mut before = 0;
        let lines = text.split('\n').map(|line| {
            let start = before;
            before += line.chars().count() + 1;
            start
        });
        Self(lines.collect())
    }

    /// The position of `at`, as Postgres counts one: in characters, from 1.
    fn offset(&self, (line, column): Location) -> Option<usize> {
        let line = usize::try_from(line).ok()?.checked_sub(1)?;
        Some(self.0.get(line)? + usize::try_from(column).ok()?)
    }
}

fn offset_in(text: &str, at: Location) -> Option<usize> {
    Lines::of(text).offset(at)
}

/// Where in `sql` the token is that a leaf points at, `position` in `sent`, the statement the fast
/// path sent it: sqlparser's writing of `sql` with the partition's table in it, so the same token
/// as many of its like from the start (the second `=`, the first `'{bad'`), where both texts
/// have as many. None where they differ, as by a word sqlparser adds (an alias's AS).
fn same_token(sent: &str, position: usize, sql: &str) -> Option<usize> {
    let tokens = |text: &str| {
        let tokens = Tokenizer::new(&PostgreSqlDialect {}, text).tokenize_with_location();
        let lines = Lines::of(text);
        let placed = tokens.ok()?.into_iter().filter_map(|t| {
            let at = lines.offset((t.span.start.line, t.span.start.column))?;
            (!matches!(t.token, Token::Whitespace(_))).then_some((t.token, at))
        });
        Some(placed.collect::<Vec<_>>())
    };
    // A keyword as sqlparser writes it, in capitals; a name quoted or not, as the table's is.
    let alike = |a: &Token, b: &Token| match (a, b) {
        (Token::Word(a), Token::Word(b)) => a.value.eq_ignore_ascii_case(&b.value),
        (a, b) => a == b,
    };
    let (sent, written) = (tokens(sent)?, tokens(sql)?);
    let (pointed, _) = sent.iter().find(|(_, at)| *at == position)?;
    let like = |tokens: &[(Token, usize)]| -> Vec<usize> {
        let like = tokens.iter().filter(|(t, _)| alike(t, pointed));
        like.map(|(_, at)| *at).collect()
    };
    let (there, here) = (like(&sent), like(&written));
    let nth = there.iter().position(|at| *at == position)?;
    (there.len() == here.len()).then(|| here[nth])
}

/// `info` with the position of what `e` names in `sql`, as Postgres reports it (1-based, in
/// characters), psql drawing its `LINE 1: ... ^` from it: where sqlparser stopped, or the span of
/// DataFusion's diagnostic. Only when the text there is what the error names: a statement planned
/// from a rewritten text would point elsewhere, and no position is better than a wrong one.
fn positioned(mut info: ErrorInfo, e: &anyhow::Error, sql: &str) -> ErrorInfo {
    let offset = |at: Location| offset_in(sql, at);
    let at = |position: usize| sql.chars().skip(position - 1).collect::<String>();
    // A leaf's error of the statement the fast path sent it: the same token of the client's.
    if let Some(fast::Sent(sent)) = e.downcast_ref()
        && let Some(ErrorPosition::Original(position)) =
            postgres_error(e).and_then(|db| db.position())
        && let Some(found) = same_token(sent, *position as usize, sql)
    {
        info.position = Some(found.to_string());
        return info;
    }
    let mut found = None;
    for cause in e.chain() {
        // A call no function takes (resolution.rs): its name, or the word around a place.
        if let Some(Refusal { at: Some(at), .. }) = cause.downcast_ref() {
            let (place, point) = &**at;
            found = offset(*place).and_then(|position| {
                let chars: Vec<char> = sql.chars().collect();
                let lower: Vec<char> = sql.to_lowercase().chars().collect();
                let at_word = |i: usize, word: &str| {
                    let word: Vec<char> = word.to_lowercase().chars().collect();
                    lower.get(i..i + word.len()) == Some(&word[..])
                };
                (lower.len() == chars.len()).then_some(())?;
                match point {
                    Point::At => Some(position),
                    Point::After(word) => (position - 1..chars.len())
                        .find(|&i| at_word(i, word) || (word == "<>" && at_word(i, "!=")))
                        .map(|i| i + 1),
                    Point::Before(word) => (0..position)
                        .rev()
                        .find(|&i| at_word(i, word))
                        .map(|i| i + 1),
                    Point::Nth {
                        word,
                        skip,
                        back: false,
                    } => (position - 1..chars.len())
                        .filter(|&i| at_word(i, word))
                        .nth(*skip)
                        .map(|i| i + 1),
                    Point::Nth {
                        word,
                        skip,
                        back: true,
                    } => (0..position)
                        .rev()
                        .filter(|&i| at_word(i, word))
                        .nth(*skip)
                        .map(|i| i + 1),
                    Point::Past(first, word) => (position - 1..chars.len())
                        .find(|&i| at_word(i, first))
                        .and_then(|at| {
                            (at + first.chars().count()..chars.len()).find(|&i| at_word(i, word))
                        })
                        .map(|i| i + 1),
                }
            });
            break;
        }
        if let Some(failure) = role_failure(cause) {
            found = offset(failure.at);
            break;
        }
        // A literal an input function refused, if the statement quotes it once: text from a
        // table or a parameter has no place in it.
        // A leaf's, which it points at in the statement it was sent (an UPDATE's SET value).
        let leaf_literal = || {
            let db = cause.downcast_ref::<DbError>()?;
            let message = db.message();
            (db.position().is_some() && db.code().code().starts_with("22")).then_some(())?;
            let (start, end) = (message.find('"')?, message.rfind('"')?);
            (start < end).then(|| message[start + 1..end].to_owned())
        };
        let literal = match cause.downcast_ref() {
            Some(Refusal {
                literal: Some(text),
                ..
            }) => Some(text.to_string()),
            _ => leaf_literal(),
        };
        if let Some(text) = literal {
            // A text read at run time, not the literal itself, where the literal was typed text
            // first.
            if texted_literals(sql).contains(&text) {
                break;
            }
            // Its one string literal of that value, however quoted: Postgres points at an
            // E'…' string's E, whose escapes the text is read from.
            let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize_with_location();
            let mut places = tokens.iter().flatten().filter(|t| match &t.token {
                Token::SingleQuotedString(s) | Token::EscapedStringLiteral(s) => *s == text,
                Token::DollarQuotedString(d) => d.value == text,
                // A bit string constant, which the planner reads as its prefix and digits.
                Token::SingleQuotedByteStringLiteral(s) => format!("b{s}") == text,
                Token::HexStringLiteral(s) => format!("x{s}") == text,
                _ => false,
            });
            if let (Some(t), None) = (places.next(), places.next()) {
                found = offset((t.span.start.line, t.span.start.column));
            }
            break;
        }
        if let Some(ParserError::ParserError(m)) = cause.downcast_ref()
            && let Some((near, location)) = syntax_error(m)
        {
            let Some(location) = location else {
                found = Some(sql.chars().count() + 1);
                break;
            };
            let Some(position) = offset(location) else {
                continue;
            };
            let text = at(position);
            let matches = match near {
                None => text.trim().is_empty() || text.trim() == ";",
                Some(near) => text.to_lowercase().starts_with(&near.to_lowercase()),
            };
            found = matches.then_some(position);
            break;
        }
        if let Some(DataFusionError::Plan(m)) = cause.downcast_ref()
            && m == EMPTY_ARRAY
        {
            found = empty_array(sql).and_then(offset);
            break;
        }
        if let Some(DataFusionError::Plan(m)) = cause.downcast_ref()
            && m == BARE_ARRAY
            && let Some((place, near)) = bare_array(sql)
        {
            found = offset(place);
            info.message = format!("syntax error at or near \"{near}\"");
            break;
        }
        if let Some(DataFusionError::Diagnostic(diagnostic, _)) = cause.downcast_ref()
            && let Some(span) = diagnostic.span
            && let Some(position) = offset((span.start.line, span.start.column))
            && let Some(end) = offset((span.end.line, span.end.column))
        {
            // The span is the name the diagnostic is about, quoted or not, qualified or not.
            let text: String = sql
                .chars()
                .skip(position - 1)
                .take(end - position)
                .collect();
            // A span between two operands, from the left one's last token: the operator after it.
            let blanks = (text.chars())
                .take_while(|c| c.is_whitespace() || *c == ')')
                .count();
            let position = position + blanks;
            let text = (text.trim_start_matches(|c: char| c.is_whitespace() || c == ')'))
                .trim_end()
                .trim_end_matches('"')
                .to_lowercase();
            let named = match e.chain().find_map(|c| c.downcast_ref::<SchemaError>()) {
                Some(SchemaError::FieldNotFound { field, .. }) => Some(field.name.to_lowercase()),
                _ => None,
            };
            let matches = match named {
                Some(name) => text.ends_with(&name),
                None => !text.is_empty(),
            };
            found = matches.then_some(position);
            // Postgres names the relation as the statement wrote it, schema too.
            if found.is_some() && e.chain().any(table_not_found) {
                let written: String = sql
                    .chars()
                    .skip(position - 1)
                    .take(end - position)
                    .collect();
                info.message = format!("relation \"{}\" does not exist", written.replace('"', ""));
            }
            break;
        }
    }
    info.position = found.map(|p| p.to_string());
    info
}

/// Where Postgres points at the first empty array literal of `sql` no cast types: its ARRAY, or
/// a sub-array's `[`. sqlparser keeps no place for one, so the tokens are read. A cast to an
/// array type after an array literal types the empty ones it holds, through its sub-arrays but
/// not through calls or parentheses in it, as Postgres passes the type down (transformArrayExpr).
fn empty_array(sql: &str) -> Option<Location> {
    enum Open {
        Paren {
            cast: bool,
        },
        Bracket {
            constructor: bool,
            chained: bool,
            empties: Vec<Location>,
        },
    }
    let tokens: Vec<_> = (Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize_with_location())
        .ok()?
        .into_iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_)))
        .collect();
    let keyword = |i: usize, k: Keyword| matches!(tokens.get(i).map(|t| &t.token), Some(Token::Word(w)) if w.keyword == k);
    let place = |i: usize| (tokens[i].span.start.line, tokens[i].span.start.column);
    // From `::`, or CAST's AS, a type's words and modifiers, then `[`.
    let array_type = |mut i: usize| {
        let mut depth = 0;
        while let Some(t) = tokens.get(i) {
            match &t.token {
                Token::LParen => depth += 1,
                Token::RParen if depth > 0 => depth -= 1,
                Token::LBracket if depth == 0 => return true,
                Token::Word(_) => {}
                _ if depth > 0 => {}
                _ => return false,
            }
            i += 1;
        }
        false
    };
    let mut stack: Vec<Open> = vec![];
    let mut untyped = vec![];
    for i in 0..tokens.len() {
        let before = i.checked_sub(1).map(|b| &tokens[b].token);
        match tokens[i].token {
            Token::LParen => stack.push(Open::Paren {
                cast: i > 0 && keyword(i - 1, Keyword::CAST),
            }),
            Token::RParen => {
                stack.pop();
            }
            Token::LBracket => {
                let chained = matches!(
                    stack.last(),
                    Some(Open::Bracket {
                        constructor: true,
                        ..
                    })
                );
                let constructor = (i > 0 && keyword(i - 1, Keyword::ARRAY))
                    || (chained && matches!(before, Some(Token::LBracket | Token::Comma)));
                stack.push(Open::Bracket {
                    constructor,
                    chained,
                    empties: vec![],
                });
            }
            Token::RBracket => {
                let Some(Open::Bracket {
                    constructor: true,
                    chained,
                    mut empties,
                }) = stack.pop()
                else {
                    continue;
                };
                if matches!(before, Some(Token::LBracket)) {
                    let named = i >= 2 && keyword(i - 2, Keyword::ARRAY);
                    empties.push(place(if named { i - 2 } else { i - 1 }));
                }
                let cast = match tokens.get(i + 1).map(|t| &t.token) {
                    Some(Token::DoubleColon) => true,
                    Some(_) if keyword(i + 1, Keyword::AS) => {
                        matches!(stack.last(), Some(Open::Paren { cast: true }))
                    }
                    _ => false,
                };
                if cast && array_type(i + 2) {
                    empties.clear();
                }
                match stack.last_mut() {
                    Some(Open::Bracket { empties: outer, .. }) if chained => {
                        outer.append(&mut empties)
                    }
                    _ => untyped.append(&mut empties),
                }
            }
            _ => {}
        }
    }
    untyped.into_iter().min()
}

/// Where Postgres's grammar stops at the first `[...]` of `sql` that is not an element of an
/// array: at the token after one that begins an element and does not end it (`ARRAY[[1]::int[]]`
/// at `::`), else at its `[` (`SELECT [1]`), with that token. Read once bare_arrays found one, so
/// that a subscript or an array type taken for one cannot refuse a statement.
fn bare_array(sql: &str) -> Option<(Location, String)> {
    #[derive(PartialEq)]
    enum Open {
        Paren,
        Subscript,
        Named,
        Bare,
    }
    let tokens: Vec<_> = (Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize_with_location())
        .ok()?
        .into_iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_)))
        .collect();
    // What a subscript or an array type's `[` follows: a name, a type's word, a value.
    let subscripted = |t: &Token| match t {
        Token::Word(w) => {
            w.quote_style.is_some()
                || !matches!(
                    w.keyword,
                    Keyword::SELECT
                        | Keyword::WHERE
                        | Keyword::AND
                        | Keyword::OR
                        | Keyword::NOT
                        | Keyword::WHEN
                        | Keyword::THEN
                        | Keyword::ELSE
                        | Keyword::HAVING
                        | Keyword::ON
                        | Keyword::RETURNING
                )
        }
        Token::RBracket | Token::RParen | Token::Placeholder(_) => true,
        _ => false,
    };
    let at = |i: usize| {
        let t = &tokens[i];
        Some((
            (t.span.start.line, t.span.start.column),
            t.token.to_string(),
        ))
    };
    let mut stack = vec![];
    for i in 0..tokens.len() {
        let before = i.checked_sub(1).map(|b| &tokens[b].token);
        let array = |open: Option<&Open>| matches!(open, Some(Open::Named | Open::Bare));
        match &tokens[i].token {
            Token::LParen => stack.push(Open::Paren),
            Token::RParen => {
                stack.pop();
            }
            Token::LBracket => {
                let open = match before {
                    Some(Token::Word(w))
                        if w.keyword == Keyword::ARRAY && w.quote_style.is_none() =>
                    {
                        Open::Named
                    }
                    Some(Token::LBracket | Token::Comma) if array(stack.last()) => Open::Bare,
                    Some(t) if subscripted(t) => Open::Subscript,
                    _ => return at(i),
                };
                stack.push(open);
            }
            Token::RBracket => {
                let closed = stack.pop();
                if closed == Some(Open::Bare)
                    && array(stack.last())
                    && let Some(next) = tokens.get(i + 1)
                    && !matches!(next.token, Token::Comma | Token::RBracket)
                {
                    return at(i + 1);
                }
            }
            _ => {}
        }
    }
    None
}

fn table_not_found(cause: &(dyn std::error::Error + 'static)) -> bool {
    // DataFusion has no error type for this; the text is its own, from one place.
    matches!(
        cause.downcast_ref(),
        Some(DataFusionError::Plan(m)) if m.starts_with("table '") && m.ends_with("' not found")
    )
}

/// The error a Postgres instance raised behind `e`, if any. Looked up as the DbError itself: an
/// anyhow error boxed into DataFusion hides the tokio-postgres error around it, not its source.
fn postgres_error(e: &anyhow::Error) -> Option<&DbError> {
    e.chain().find_map(|c| c.downcast_ref::<DbError>())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema};
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;

    use super::*;

    /// A context without DataFusion's default functions (enough for these queries), holding
    /// `t (a bigint)` with 1, 2, 3.
    fn context() -> (SessionContext, RecordBatch) {
        let ctx = SessionContext::new_with_state(SessionStateBuilder::new().build());
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let table = MemTable::try_new(schema, vec![vec![batch.clone()]]).unwrap();
        ctx.register_table("t", Arc::new(table)).unwrap();
        (ctx, batch)
    }

    fn code(e: PgWireError) -> String {
        ErrorInfo::from(e).code
    }

    // A leaf answers about the statement the fast path sent it, which names the partition's table
    // and spells keywords as sqlparser does: psql draws its caret in what the client wrote.
    #[test]
    fn a_leafs_position_is_the_same_token_of_the_clients_text() {
        let at = |text: &str, token: &str| text[..text.find(token).unwrap()].chars().count() + 1;
        let sent = "SELECT t FROM public.ep_p3 WHERE id = 1 AND t = 5";
        let sql = "select  t\n  from ep -- é\n where id = 1 and t = 5";
        for token in ["= 5", "t = 5", "5"] {
            assert_eq!(
                same_token(sent, at(sent, token), sql),
                Some(at(sql, token)),
                "{token}"
            );
        }
        // A keyword in the client's case.
        assert_eq!(
            same_token(sent, at(sent, "WHERE"), sql),
            Some(at(sql, "where"))
        );
        // No place is better than a wrong one: the partition's name is no token of the client's,
        // nor is an AS sqlparser wrote, nor the middle of a token.
        assert_eq!(same_token(sent, at(sent, "ep_p3"), sql), None);
        assert_eq!(same_token(sent, at(sent, "HERE"), sql), None);
        let (sent, sql) = ("SELECT t AS a FROM ep_p3", "SELECT t a FROM ep");
        assert_eq!(same_token(sent, at(sent, "AS"), sql), None);
        assert_eq!(
            same_token(sent, at(sent, "a FROM"), sql),
            Some(at(sql, "a FROM"))
        );
    }

    // DataFusion turned a WHERE that simplifies to false or NULL into an empty relation, which
    // left delete_from / update no filter: each of these changed all three rows (MemTable
    // included), and `pk IS NULL` is a natural statement to send.
    #[tokio::test]
    async fn dml_whose_where_is_never_true_changes_no_row() {
        let names: Vec<_> = SessionStateBuilder::new()
            .with_default_features()
            .build()
            .optimizers()
            .iter()
            .map(|rule| rule.name().to_owned())
            .collect();
        for rule in [
            "common_sub_expression_eliminate",
            "eliminate_filter",
            "propagate_empty_relation",
        ] {
            assert!(
                names.iter().any(|n| n == rule),
                "DataFusion has no rule {rule} any more"
            );
        }
        let wheres = [
            "false",
            "NULL",
            "1 = 0",
            "a = 1 AND a = 2",
            "a = 1 AND false",
            "a IS NULL",
        ];
        for statement in ["DELETE FROM t", "UPDATE t SET a = 0"] {
            for w in wheres {
                let (_, batch) = context();
                let ctx = SessionContext::new();
                let table = MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap();
                ctx.register_table("t", Arc::new(table)).unwrap();
                let session = dml_session(ctx.state());
                let sql = format!("{statement} WHERE {w}");
                let plan = session.create_logical_plan(&sql).await.unwrap();
                let changed = DataFrame::new(session, plan).collect().await.unwrap();
                assert_eq!(affected_rows(&changed), 0, "{sql}");
                // Three rows summing to 6, as before.
                let check = ctx.sql("SELECT count(*) + sum(a) FROM t").await.unwrap();
                let check = check.collect().await.unwrap();
                let check = check[0].column(0).as_primitive::<Int64Type>().value(0);
                assert_eq!(check, 9, "{sql}");
            }
        }
    }

    // Clients pick the exception they raise by the SQLSTATE (psycopg2.errors.UndefinedTable,
    // ...); XX000 for every mistake made them all look like server faults.
    #[tokio::test]
    async fn errors_raised_in_the_aggregator_carry_postgres_sqlstates() {
        let (ctx, _) = context();
        for (sql, want) in [
            ("SELECT * FROM nope", "42P01"),
            ("SELECT nope FROM t", "42703"),
            ("SELECT 1 / 0", "22012"),
            ("INSERT INTO t VALUES (NULL)", "23502"),
            ("INSERT INTO t SELECT CAST(NULL AS bigint)", "23502"),
            ("SELECT CAST('1234.5' AS DECIMAL(3,1))", "22003"),
            // Integer arithmetic wrapped around (vendor/datafusion-physical-expr).
            ("SELECT a + 9223372036854775807 FROM t", "22003"),
            (
                "SELECT CAST(a AS INT) * CAST(2147483647 AS INT) FROM t",
                "22003",
            ),
            ("SELECT 9223372036854775807 + 1", "22003"),
            (
                "SELECT CAST(a AS DECIMAL(38,0)) * CAST('99999999999999999999' AS DECIMAL(38,0)) \
                 * CAST('99999999999999999999' AS DECIMAL(38,0)) FROM t",
                "22003",
            ),
        ] {
            let e = match ctx.sql(sql).await {
                Ok(df) => df.collect().await.unwrap_err(),
                Err(e) => e,
            };
            let info = error_info(&e.into());
            assert_eq!(info.code, want, "{sql}: {}", info.message);
        }
        let e = Parser::parse_sql(&PostgreSqlDialect {}, "SELEC 1").unwrap_err();
        assert_eq!(error_info(&e.into()).code, "42601");
        let e = anyhow::Error::from(PgWireError::QueryCanceled);
        assert_eq!(error_info(&e).code, "57014");
        // DDL refusals come up through the context of the transaction that read the definition.
        let e = anyhow::Error::from(Refusal::unsupported("FOREIGN KEY is not supported"))
            .context("partition p3");
        assert_eq!(error_info(&e).code, "0A000");
    }

    // A streamed result fails while pgwire sends it, past the point where error_response could
    // give the error its SQLSTATE.
    #[tokio::test]
    async fn errors_in_a_streamed_result_carry_their_sqlstate() {
        let (ctx, _) = context();
        let df = ctx.sql("SELECT a / (a - a) FROM t").await.unwrap();
        let response = arrow_pg::encode_dataframe(df, &Format::UnifiedText, None)
            .await
            .unwrap();
        let cancel = Arc::new(Notify::new());
        let mut response = streamed_rows(response, Box::pin(cancel.notified_owned()), None);
        let e = response.data_rows().next().await.unwrap().unwrap_err();
        assert_eq!(code(e), "22012");
    }

    fn encoded(batch: RecordBatch) -> QueryResponse {
        let fields = Arc::new(pg_fields(&batch.schema(), &Format::UnifiedText, None).unwrap());
        let rows: Vec<_> = arrow_pg::encode_recordbatch(fields.clone(), batch).collect();
        // Rows, then nothing more for as long as anyone waits, like a long query.
        QueryResponse::new(fields, stream::iter(rows).chain(stream::pending()))
    }

    #[tokio::test]
    async fn a_cancel_ends_a_streamed_result_with_57014() {
        let (_, batch) = context();
        let cancel = Arc::new(Notify::new());
        let notified = Box::pin(cancel.clone().notified_owned());
        let mut response = streamed_rows(encoded(batch), notified, None);
        for _ in 0..3 {
            response.data_rows().next().await.unwrap().unwrap();
        }
        cancel.notify_waiters();
        let e = response.data_rows().next().await.unwrap().unwrap_err();
        assert_eq!(code(e), "57014");
        assert!(response.data_rows().next().await.is_none());
    }

    // As in Postgres, a cancel that arrives while nothing runs is lost, not kept for the next
    // statement.
    #[tokio::test]
    async fn a_cancel_before_the_query_does_not_reach_it() {
        let (_, batch) = context();
        let cancel = Arc::new(Notify::new());
        cancel.notify_waiters();
        let notified = Box::pin(cancel.clone().notified_owned());
        let mut response = streamed_rows(encoded(batch), notified, None);
        for _ in 0..3 {
            response.data_rows().next().await.unwrap().unwrap();
        }
        let more = tokio::time::timeout(Duration::from_millis(100), response.data_rows().next());
        assert!(more.await.is_err(), "the result ended");
    }

    fn parse(sql: &str) -> Statement {
        Parser::parse_sql(&PostgreSqlDialect {}, sql)
            .unwrap()
            .remove(0)
    }

    #[test]
    fn decimal_overflows_are_postgres_numeric_field_overflows() {
        for (m, detail) in [
            (
                "1234.50 is too large to store in a Decimal128 of precision 5. Max is 999.99",
                "A field with precision 5, scale 2 must round to an absolute value less than 10^3.",
            ),
            (
                "-1000 is too small to store in a Decimal128 of precision 3. Min is -999",
                "A field with precision 3, scale 0 must round to an absolute value less than 10^3.",
            ),
            (
                "1.00 is too large to store in a Decimal128 of precision 2. Max is 0.99",
                "A field with precision 2, scale 2 must round to an absolute value less than 1.",
            ),
        ] {
            let refusal = decimal_overflow(m).expect(m);
            assert_eq!(
                (refusal.code, refusal.message.as_str()),
                ("22003", "numeric field overflow")
            );
            assert_eq!(refusal.detail.as_deref(), Some(detail));
        }
        assert!(
            decimal_overflow("Cannot cast string 'x' to value of Decimal128(5, 2) type").is_none()
        );
    }

    #[test]
    fn overflows_name_the_type_postgres_does() {
        // Arrow's message names no type: the exact result tells which one overflowed.
        for (on, ty) in [
            ("32767 + 1", Some("smallint")),
            ("2147483647 + 1", Some("integer")),
            ("-2147483648 - 1", Some("integer")),
            ("2147483647 * 2", Some("integer")),
            ("-2147483648 / -1", Some("integer")),
            ("- -2147483648", Some("integer")),
            ("9223372036854775807 + 1", Some("bigint")),
            ("2147483647 * 9223372036854775807", Some("bigint")),
            ("- -9223372036854775808", Some("bigint")),
            ("1 % 0", None),
        ] {
            assert_eq!(
                overflowed(&format!("Overflow happened on: {on}")),
                ty,
                "{on}"
            );
        }
    }

    #[test]
    fn subqueries_in_dml_are_detected() {
        for sql in [
            "DELETE FROM t WHERE id IN (SELECT id FROM u)",
            "DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id)",
            "UPDATE t SET v = (SELECT max(v) FROM u) WHERE id = 1",
            "UPDATE t SET v = 1 WHERE id = ANY (SELECT id FROM u)",
        ] {
            assert!(has_subquery(&parse(sql)), "{sql}");
        }
        assert!(!has_subquery(&parse(
            "DELETE FROM t WHERE id IN (1, 2) AND v > 3"
        )));
    }

    /// Runs `sql` with `values` bound to its placeholders, in `format` (0 text, 1 binary), as
    /// declared with `declared`.
    async fn bound(
        session: &SessionState,
        sql: &str,
        declared: Vec<Option<Type>>,
        format: i16,
        values: Vec<Option<Bytes>>,
    ) -> Result<Vec<RecordBatch>> {
        let statement = Parser::parse_sql(&PostgreSqlDialect {}, sql)?.remove(0);
        let mut session = session.clone();
        declare(&mut session, &declared)?;
        let plan = session
            .statement_to_plan(DfStatement::Statement(Box::new(statement)))
            .await?;
        let prepared = Prepared {
            time: Some(std::time::SystemTime::now()),
            statement: None,
            parameters: Vec::new(),
            columns: None,
            plan: None,
            sql: None,
            cluster: false,
        };
        let message = Bind::new(None, None, vec![format], values, Vec::new());
        let statement = StoredStatement::new(String::new(), prepared, declared);
        let portal = Portal::try_new(&message, Arc::new(statement))?;
        Ok(bind(DataFrame::new(session, plan), &portal)
            .await?
            .collect()
            .await?)
    }

    /// Plans types as strata does, over `t (a bigint)` holding 1, 2, 3.
    fn typed_session() -> SessionState {
        let (ctx, _) = context();
        SessionStateBuilder::new_from_existing(ctx.state())
            .with_default_features()
            .with_type_planner(Arc::new(crate::types::PgTypePlanner))
            .build()
    }

    fn first_bool(batches: &[RecordBatch]) -> bool {
        batches[0].column(0).as_boolean().value(0)
    }

    // psycopg 3, JDBC and psql's \bind send parameters as text: each must mean what the same text
    // means as a quoted literal of its type, which is how psycopg2 and psql send values.
    #[tokio::test]
    async fn a_text_parameter_reads_as_the_literal_would() {
        let session = typed_session();
        for (ty, text) in [
            ("smallint", "-32768"),
            ("int", "2147483647"),
            ("bigint", "-9223372036854775808"),
            ("real", "3.4028235e+38"),
            ("double precision", "1e-300"),
            ("double precision", "Infinity"),
            ("double precision", "-0"),
            ("double precision", "NaN"),
            ("text", "it's"),
            ("text", ""),
            ("boolean", "t"),
            ("boolean", "false"),
            ("date", "0001-01-01"),
            ("date", "2000-02-29"),
            ("timestamp", "0001-01-01 00:00:00"),
            ("timestamp", "2000-02-29 12:34:56.5"),
            ("timestamptz", "2024-03-10 02:30:00-08"),
            ("timestamptz", "1970-01-01 00:00:00+00"),
        ] {
            let literal = text.replace('\'', "''");
            let sql = format!("SELECT $1 = CAST('{literal}' AS {ty})");
            let value = Some(Bytes::from(text.to_owned()));
            let batches = bound(&session, &sql, vec![], 0, vec![value])
                .await
                .unwrap_or_else(|e| panic!("{ty} {text:?}: {e:#}"));
            assert!(first_bool(&batches), "{ty} {text:?}");
        }
        let null = bound(&session, "SELECT $1::int IS NULL", vec![], 0, vec![None]).await;
        assert!(first_bool(&null.unwrap()));
        // Of no type IS NULL gives it, as Postgres refuses it.
        let e = bound(&session, "SELECT $1 IS NULL", vec![], 0, vec![None])
            .await
            .unwrap_err();
        assert_eq!(error_info(&e).code, "42P18", "{e:#}");
    }

    // JDBC declares int4 for setInt: Postgres plans the parameter as declared, which compares
    // with the bigint column. Undeclared, the text reads as the column's type. (A varchar,
    // setString's, Postgres refuses: sql.rs's PARAMETER_TYPES.)
    #[tokio::test]
    async fn a_declared_type_is_planned() {
        let session = typed_session();
        let sql = "SELECT count(*) = 1 FROM t WHERE a = $1";
        let int4 = Some(Bytes::copy_from_slice(&2i32.to_be_bytes()));
        let batches = bound(&session, sql, vec![Some(Type::INT4)], 1, vec![int4]).await;
        assert!(first_bool(&batches.unwrap()));
        let text = Some(Bytes::from_static(b"02"));
        let batches = bound(&session, sql, vec![None], 0, vec![text]).await;
        assert!(first_bool(&batches.unwrap()));
        let bad = Some(Bytes::from_static(b"two"));
        let e = bound(&session, sql, vec![], 0, vec![bad])
            .await
            .unwrap_err();
        assert_eq!(error_info(&e).code, "22P02", "{e:#}");
    }

    // Postgres compares in the type the client declares: an int8 past int4 is in no int4 column,
    // and not an error.
    #[tokio::test]
    async fn a_wider_declared_type_compares_as_declared() {
        let session = typed_session();
        for (value, sql) in [
            (3_000_000_000i64, "SELECT count(*) = 0 FROM t WHERE a = $1"),
            (2, "SELECT count(*) = 1 FROM t WHERE a = $1"),
        ] {
            let int8 = Some(Bytes::copy_from_slice(&value.to_be_bytes()));
            let batches = bound(&session, sql, vec![Some(Type::INT8)], 1, vec![int8]).await;
            assert!(first_bool(&batches.unwrap()), "{value}");
        }
    }

    // Postgres types a LIMIT placeholder as bigint and a cast operand as the cast's type, and
    // clients encode the value as Describe says; DataFusion leaves both untyped.
    #[tokio::test]
    async fn limits_and_casts_type_their_placeholders() {
        let session = typed_session();
        let sql = "SELECT a, $1::int4, $2 FROM t LIMIT $3";
        let statement = Parser::parse_sql(&PostgreSqlDialect {}, sql)
            .unwrap()
            .remove(0);
        let plan = session
            .statement_to_plan(DfStatement::Statement(Box::new(statement)))
            .await
            .unwrap();
        let types = placeholder_types(&plan).unwrap();
        assert_eq!(types["$1"], Some(DataType::Int32));
        assert_eq!(types["$2"], None);
        assert_eq!(types["$3"], Some(DataType::Int64));
        let two = Some(Bytes::copy_from_slice(&2i64.to_be_bytes()));
        let sql = "SELECT a FROM t ORDER BY a LIMIT $1";
        let batches = bound(&session, sql, vec![], 1, vec![two]).await.unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    }

    const JOIN_ROWS: i64 = 1_000_000;

    /// `l (k bigint)` holding 0..JOIN_ROWS and `r (k bigint)` holding `r`, under an 8 MB memory
    /// pool: a hash join cannot hold a million rows, while a sort-merge join spills them. Each
    /// sort sets aside room for its final merge, 10 MB by default: shrunk to fit four sorts.
    fn join_tables(r: Vec<Option<i64>>) -> SessionState {
        let runtime = datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(
                datafusion::execution::memory_pool::FairSpillPool::new(8 << 20),
            ))
            .build_arc()
            .unwrap();
        let ctx = SessionContext::new_with_state(
            SessionStateBuilder::new()
                .with_config(
                    datafusion::prelude::SessionConfig::new()
                        .with_target_partitions(2)
                        .with_sort_spill_reservation_bytes(256 << 10),
                )
                .with_runtime_env(runtime)
                .with_default_features()
                .build(),
        );
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        let table = |keys: Vec<Option<i64>>| {
            let batches = keys
                .chunks(8000)
                .map(|keys| {
                    let keys = Int64Array::from(keys.to_vec());
                    RecordBatch::try_new(schema.clone(), vec![Arc::new(keys)]).unwrap()
                })
                .collect();
            Arc::new(MemTable::try_new(schema.clone(), vec![batches]).unwrap())
        };
        let l = (0..JOIN_ROWS).map(Some).collect();
        ctx.register_table("l", table(l)).unwrap();
        ctx.register_table("r", table(r)).unwrap();
        ctx.state()
    }

    async fn start_sql(
        session: &SessionState,
        sql: &str,
        fallback: bool,
    ) -> Result<Vec<RecordBatch>> {
        let plan = session.create_logical_plan(sql).await?;
        let (batches, _) = if fallback {
            start_query(session.clone(), &plan, false, false).await?
        } else {
            start(session, &plan, false, false).await?
        };
        Ok(batches)
    }

    // T8: a join whose build side outgrows the memory pool failed with Resources exhausted. It
    // must instead finish, as a sort-merge join that spills, with the same answer.
    #[tokio::test]
    async fn a_hash_join_out_of_memory_runs_again_as_a_sort_merge_join() {
        let session = join_tables((0..JOIN_ROWS).map(Some).collect());
        let sql = "SELECT count(*) FROM l JOIN r ON l.k = r.k";
        let e = start_sql(&session, sql, false).await.unwrap_err();
        assert!(e.is::<HashJoinOutOfMemory>(), "{e:#}");
        let batches = start_sql(&session, sql, true).await.unwrap();
        let count = batches[0]
            .column(0)
            .as_primitive::<datafusion::arrow::datatypes::Int64Type>();
        assert_eq!(count.value(0), JOIN_ROWS);
    }

    // No row passes NOT IN over a set holding NULL. A sort-merge join runs NOT IN as a plain anti
    // join, which ignores that rule and would count every row but 1: such a query keeps failing.
    #[tokio::test]
    async fn not_in_is_never_run_as_a_sort_merge_join() {
        let session = join_tables(vec![Some(1), None]);
        let sql = "SELECT count(*) FROM l WHERE k NOT IN (SELECT k FROM r)";
        let e = start_sql(&session, sql, true).await.unwrap_err();
        assert!(!e.is::<HashJoinOutOfMemory>(), "{e:#}");
        assert!(format!("{e:#}").contains("Resources exhausted"), "{e:#}");
    }
}
