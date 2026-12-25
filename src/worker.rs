//! Leaf workers (D50): a process beside each leaf that reads the segment files of the leaf's
//! partitions for the aggregator, as SingleStore's leaves read their own columnstore.
//!
//! The aggregator still reads hot rows and segment lists on the leaves, in the statement's
//! snapshots and transaction blocks, so nothing about consistency moves. It hands a partition's
//! segments to the worker beside the partition's leaf, along with what to make of them: the scan's
//! filters, and a partial aggregate or a top-k. The worker downloads them into its own segment
//! cache, decodes, filters and aggregates them with DataFusion, and streams the result back over
//! Arrow Flight. Expressions travel as DataFusion's protobuf (datafusion-proto), so the worker
//! evaluates what the aggregator planned, with the same functions.

use std::collections::HashMap;
use std::mem;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow};
use arrow_flight::decode::{DecodedPayload, FlightDataDecoder};
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use bytes::Bytes;
use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::common::{Column, JoinType};
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::functions_aggregate::count::count_all;
use datafusion::functions_aggregate::expr_fn::{bool_and, bool_or, count, max, min, sum};
use datafusion::logical_expr::{Expr, ExprSchemable, SortExpr, cast, lit};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::prelude::{DataFrame, SessionContext};
use datafusion_proto::logical_plan::DefaultLogicalExtensionCodec;
use datafusion_proto::logical_plan::from_proto::{parse_exprs, parse_sorts};
use datafusion_proto::logical_plan::to_proto::{serialize_expr, serialize_sorts};
use datafusion_proto::protobuf::{self, LogicalExprNode, SortExprNode};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt, stream};
use prost::Message;
use tokio::net::TcpListener;
use tonic::metadata::MetadataValue;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Code, Request, Response, Status, Streaming};
use tracing::{info, warn};

use crate::memory::StreamMemory;
use crate::pushdown::Item;
use crate::scan::{Ann, SegmentRead, SegmentScan, SegmentStats};
use crate::server::Refusal;
use crate::storage::{Segment, Storage};
use crate::table::{segment_predicate, unqualified};
use crate::types::{Column as TableColumn, PgType, TableDef};
use crate::vector::Metric;

/// What the aggregator asks of a worker: a table's segments (`Worker::read`), or a join of a
/// partition's tables (`Worker::join`).
#[derive(Clone, PartialEq, Message)]
pub struct WorkRequest {
    #[prost(oneof = "WorkKind", tags = "1, 2")]
    pub kind: Option<WorkKind>,
}

#[derive(Clone, PartialEq, prost::Oneof)]
pub enum WorkKind {
    #[prost(message, tag = "1")]
    Scan(Work),
    #[prost(message, tag = "2")]
    Join(JoinWork),
}

/// A co-located join of one partition's tables (D52): each table's rows, the hot ones the
/// aggregator read on the leaf and its segments, joined as `tree` says, then `outputs`.
#[derive(Clone, PartialEq, Message)]
pub struct JoinWork {
    /// For the worker's log: the table the aggregator's scan is named after.
    #[prost(string, tag = "1")]
    pub table: String,
    #[prost(uint32, tag = "2")]
    pub partition: u32,
    #[prost(message, repeated, tag = "3")]
    pub tables: Vec<JoinInput>,
    #[prost(message, optional, tag = "4")]
    pub tree: Option<JoinNode>,
    /// Over the tables' columns, each table qualified as `t<its index>`.
    #[prost(message, repeated, tag = "5")]
    pub outputs: Vec<LogicalExprNode>,
    /// The outputs the scan reads, in its order.
    #[prost(uint32, repeated, tag = "6")]
    pub selected: Vec<u32>,
    /// As `Work`'s, for the joins' conditions and the outputs.
    #[prost(map = "string, string", tag = "7")]
    pub settings: HashMap<String, String>,
}

/// A table of a join: its segments and filters as `Work` has them (every filter applies), and its
/// hot rows, of the projected columns, as an Arrow IPC stream.
#[derive(Clone, PartialEq, Message)]
pub struct JoinInput {
    #[prost(message, optional, tag = "1")]
    pub work: Option<Work>,
    #[prost(bytes = "vec", tag = "2")]
    pub hot: Vec<u8>,
}

/// A table of the join (`table`), or a join of two subtrees.
#[derive(Clone, PartialEq, Message)]
pub struct JoinNode {
    #[prost(uint32, optional, tag = "1")]
    pub table: Option<u32>,
    #[prost(message, optional, boxed, tag = "2")]
    pub left: Option<Box<JoinNode>>,
    #[prost(message, optional, boxed, tag = "3")]
    pub right: Option<Box<JoinNode>>,
    /// JOIN_INNER, JOIN_LEFT or JOIN_RIGHT.
    #[prost(uint32, tag = "4")]
    pub join_type: u32,
    #[prost(message, repeated, tag = "5")]
    pub conditions: Vec<LogicalExprNode>,
}

const JOIN_INNER: u32 = 0;
const JOIN_LEFT: u32 = 1;
const JOIN_RIGHT: u32 = 2;

/// What a worker makes of a partition's segments (`Worker::read`): the rows of `projection` that
/// the filters keep, then a partial aggregate of them (`partial`), or their first `fetch` in
/// `order`.
#[derive(Clone, PartialEq, Message)]
pub struct Work {
    #[prost(string, tag = "1")]
    pub table: String,
    /// For the worker's log.
    #[prost(uint32, tag = "2")]
    pub partition: u32,
    /// Every column of the table, in table order.
    #[prost(message, repeated, tag = "3")]
    pub columns: Vec<ColumnSpec>,
    #[prost(uint32, repeated, tag = "4")]
    pub projection: Vec<u32>,
    /// Over the columns, unqualified.
    #[prost(message, repeated, tag = "5")]
    pub filters: Vec<LogicalExprNode>,
    /// Every filter must apply: the rows become a partial aggregate or a top-k. Otherwise the
    /// aggregator applies every filter again, and the worker leaves out those it cannot apply.
    #[prost(bool, tag = "6")]
    pub exact: bool,
    #[prost(message, repeated, tag = "7")]
    pub order: Vec<SortExprNode>,
    #[prost(uint64, optional, tag = "8")]
    pub fetch: Option<u64>,
    #[prost(bool, tag = "9")]
    pub partial: bool,
    /// The partial aggregate's output columns, in order (pushdown.rs, Item).
    #[prost(message, repeated, tag = "10")]
    pub items: Vec<ItemSpec>,
    #[prost(message, optional, tag = "11")]
    pub ann: Option<AnnSpec>,
    #[prost(message, repeated, tag = "12")]
    pub segments: Vec<SegmentSpec>,
    #[prost(uint32, tag = "13")]
    pub batch_rows: u32,
    /// The statement's session parameters (SessionValues): the filters' text casts write in its
    /// styles, current_setting() answers from them.
    #[prost(map = "string, string", tag = "14")]
    pub settings: HashMap<String, String>,
    /// What the items read, over the columns, unqualified (pushdown.rs, Input).
    #[prost(message, repeated, tag = "15")]
    pub inputs: Vec<LogicalExprNode>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ColumnSpec {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(int32, tag = "2")]
    pub attnum: i32,
    /// PgType::name.
    #[prost(string, tag = "3")]
    pub typname: String,
    #[prost(bool, tag = "4")]
    pub not_null: bool,
    #[prost(bool, tag = "5")]
    pub auto_increment: bool,
    #[prost(message, optional, tag = "6")]
    pub missing: Option<protobuf::ScalarValue>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ItemSpec {
    /// Item::code.
    #[prost(uint32, tag = "1")]
    pub kind: u32,
    #[prost(uint32, tag = "2")]
    pub input: u32,
}

#[derive(Clone, PartialEq, Message)]
pub struct AnnSpec {
    #[prost(string, tag = "1")]
    pub key: String,
    /// Metric::opclass.
    #[prost(string, tag = "2")]
    pub opclass: String,
    #[prost(float, repeated, tag = "3")]
    pub query: Vec<f32>,
    #[prost(uint64, tag = "4")]
    pub ef: u64,
    #[prost(uint64, tag = "5")]
    pub fetch: u64,
    /// Ann::probes and Ann::max_probes.
    #[prost(uint64, tag = "6")]
    pub probes: u64,
    #[prost(uint64, tag = "7")]
    pub max_probes: u64,
}

#[derive(Clone, PartialEq, Message)]
pub struct SegmentSpec {
    #[prost(string, tag = "1")]
    pub path: String,
    #[prost(int64, tag = "2")]
    pub rows: i64,
    #[prost(int64, tag = "3")]
    pub bytes: i64,
    #[prost(bytes = "vec", tag = "4")]
    pub deleted: Vec<u8>,
    #[prost(string, repeated, tag = "5")]
    pub ann: Vec<String>,
}

impl SegmentSpec {
    fn of(s: &Segment) -> Self {
        Self {
            path: s.path.clone(),
            rows: s.rows,
            bytes: s.bytes,
            deleted: s.deleted.clone(),
            ann: s.ann.clone(),
        }
    }
}

/// `batches` as an Arrow IPC stream; none, as no bytes.
fn ipc(batches: &[RecordBatch]) -> anyhow::Result<Vec<u8>> {
    let Some(first) = batches.first() else {
        return Ok(Vec::new());
    };
    let mut writer = StreamWriter::try_new(Vec::new(), &first.schema())?;
    for batch in batches {
        writer.write(batch)?;
    }
    Ok(writer.into_inner()?)
}

/// A scan's segment work as workers take it, without the segments, which each partition read
/// adds (scan.rs).
pub struct Remote {
    work: Work,
}

impl Remote {
    /// For a scan of `def` decoding `projection`. `None` when an expression that must apply
    /// cannot travel; the aggregator then reads the segments itself.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        def: &TableDef,
        projection: &[usize],
        filters: &[Expr],
        exact: bool,
        order: &[SortExpr],
        fetch: Option<usize>,
        partial: Option<(&[Item], &[Expr])>,
        ann: Option<&Ann>,
    ) -> Option<Self> {
        // A segment holds an enum's keys (enums.rs): a worker would filter and order them against
        // labeled values, and return them unlabeled. A worker has no composite's attributes
        // (composite.rs register).
        if def.columns.iter().any(|c| {
            matches!(
                c.ty,
                PgType::Enum { .. }
                    | PgType::Composite { .. }
                    | PgType::Array(crate::types::Element::Enum { .. }, _)
            )
        }) {
            return None;
        }
        let codec = DefaultLogicalExtensionCodec {};
        let mut nodes = Vec::new();
        for filter in filters {
            match unqualified(filter)
                .and_then(crate::pgtypes::network_literals_as_inputs)
                .and_then(|f| Ok(serialize_expr(&f, &codec)?))
            {
                Ok(node) => nodes.push(node),
                Err(_) if !exact => {}
                Err(_) => return None,
            }
        }
        let order: Vec<SortExpr> = order
            .iter()
            .map(|s| {
                Some(SortExpr::new(
                    unqualified(&s.expr).ok()?,
                    s.asc,
                    s.nulls_first,
                ))
            })
            .collect::<Option<_>>()?;
        let columns = def
            .columns
            .iter()
            .map(|c| {
                Some(ColumnSpec {
                    name: c.name.clone(),
                    attnum: i32::from(c.attnum),
                    typname: c.ty.name(),
                    not_null: c.not_null,
                    // What arrow_schema makes of it: nullable, as auto_increment's.
                    auto_increment: c.auto_increment || c.generated.is_some(),
                    missing: match &c.missing {
                        Some(value) => Some(value.try_into().ok()?),
                        None => None,
                    },
                })
            })
            .collect::<Option<_>>()?;
        let mut inputs = Vec::new();
        for input in partial.map(|(_, inputs)| inputs).unwrap_or_default() {
            let input = crate::pgtypes::network_literals_as_inputs(input.clone()).ok()?;
            inputs.push(serialize_expr(&input, &codec).ok()?);
        }
        Some(Self {
            work: Work {
                table: def.name.clone(),
                partition: 0,
                columns,
                projection: projection.iter().map(|&i| i as u32).collect(),
                filters: nodes,
                exact,
                order: serialize_sorts(&order, &codec).ok()?,
                fetch: fetch.map(|n| n as u64),
                partial: partial.is_some(),
                items: partial
                    .map(|(items, _)| items)
                    .unwrap_or_default()
                    .iter()
                    .map(|item| {
                        let (kind, input) = item.code();
                        ItemSpec {
                            kind,
                            input: input as u32,
                        }
                    })
                    .collect(),
                ann: ann.map(|ann| AnnSpec {
                    key: ann.key.clone(),
                    opclass: ann.metric.opclass().unwrap_or_default().to_owned(),
                    query: ann.query.clone(),
                    ef: ann.ef as u64,
                    fetch: ann.fetch as u64,
                    probes: ann.probes as u64,
                    max_probes: ann.max_probes as u64,
                }),
                segments: Vec::new(),
                batch_rows: 0,
                settings: HashMap::new(),
                inputs,
            },
        })
    }
}

/// A join tree as `RemoteJoin::new` takes it: tables by their index in its `tables`.
pub enum JoinShape {
    Table(usize),
    Join {
        left: Box<JoinShape>,
        right: Box<JoinShape>,
        join_type: JoinType,
        /// Over columns qualified as `t<index>`.
        conditions: Vec<Expr>,
    },
}

/// A co-located join's work as workers take it (D52), without the rows, which each partition
/// read adds (scan.rs).
#[derive(Clone)]
pub struct RemoteJoin {
    work: JoinWork,
}

impl RemoteJoin {
    /// `tables` are each table's definition, the columns read of it and its filters, which must
    /// all apply before the join; `outputs` are over columns qualified as `t<index>`. `None` when
    /// an expression cannot travel; the join then runs on the aggregator.
    pub fn new(
        table: &str,
        tables: &[(&TableDef, Vec<usize>, Vec<Expr>)],
        tree: &JoinShape,
        outputs: &[Expr],
    ) -> Option<Self> {
        let codec = DefaultLogicalExtensionCodec {};
        let inputs = tables
            .iter()
            .map(|(def, projection, filters)| {
                let remote = Remote::new(def, projection, filters, true, &[], None, None, None)?;
                Some(JoinInput {
                    work: Some(remote.work),
                    hot: Vec::new(),
                })
            })
            .collect::<Option<_>>()?;
        fn node(shape: &JoinShape, codec: &DefaultLogicalExtensionCodec) -> Option<JoinNode> {
            Some(match shape {
                JoinShape::Table(k) => JoinNode {
                    table: Some(*k as u32),
                    left: None,
                    right: None,
                    join_type: JOIN_INNER,
                    conditions: Vec::new(),
                },
                JoinShape::Join {
                    left,
                    right,
                    join_type,
                    conditions,
                } => JoinNode {
                    table: None,
                    left: Some(Box::new(node(left, codec)?)),
                    right: Some(Box::new(node(right, codec)?)),
                    join_type: match join_type {
                        JoinType::Inner => JOIN_INNER,
                        JoinType::Left => JOIN_LEFT,
                        JoinType::Right => JOIN_RIGHT,
                        _ => return None,
                    },
                    conditions: conditions
                        .iter()
                        .map(|c| {
                            let c = crate::pgtypes::network_literals_as_inputs(c.clone());
                            serialize_expr(&c.ok()?, codec).ok()
                        })
                        .collect::<Option<_>>()?,
                },
            })
        }
        Some(Self {
            work: JoinWork {
                table: table.to_owned(),
                partition: 0,
                tables: inputs,
                tree: Some(node(tree, &codec)?),
                outputs: outputs
                    .iter()
                    .map(|e| {
                        let e = crate::pgtypes::network_literals_as_inputs(e.clone());
                        serialize_expr(&e.ok()?, &codec).ok()
                    })
                    .collect::<Option<_>>()?,
                selected: Vec::new(),
                settings: HashMap::new(),
            },
        })
    }
}

/// How long the aggregator reads a worker's partitions itself after the worker could not be
/// reached, before it tries the worker again (D55): a host that drops packets would otherwise
/// cost every partition read the connect timeout.
const RETRY: Duration = Duration::from_secs(5);

/// How long a worker has to answer a request, before any row: it plans the request and answers,
/// in milliseconds. One that does not, a stopped process or a host that stopped answering on a
/// connection still open, would otherwise hold the statement until HTTP/2's keepalive gives up
/// on the connection: 30 s on docker, for the request and its retry (D55).
const ANSWER: Duration = Duration::from_secs(3);

/// The aggregator's connection to one worker: one HTTP/2 connection, which every partition read
/// sent there shares, made at the first.
pub struct Worker {
    address: String,
    client: FlightServiceClient<Channel>,
    /// When to try the worker again, while it cannot be reached.
    down: Mutex<Option<Instant>>,
}

impl Worker {
    /// `address` is host:port.
    pub fn connect(address: &str) -> anyhow::Result<Self> {
        let channel = Endpoint::from_shared(format!("http://{address}"))
            .with_context(|| format!("worker address `{address}`"))?
            // As for leaves (cluster.rs): a worker that stops answering fails reads in bounded
            // time.
            .connect_timeout(Duration::from_secs(5))
            .tcp_keepalive(Some(Duration::from_secs(5)))
            .http2_keep_alive_interval(Duration::from_secs(5))
            .keep_alive_timeout(Duration::from_secs(10))
            .connect_lazy();
        // tonic refuses messages over 4 MB by default; a batch of vectors is larger.
        let client = FlightServiceClient::new(channel)
            .max_decoding_message_size(usize::MAX)
            .max_encoding_message_size(usize::MAX);
        Ok(Self {
            address: address.to_owned(),
            client,
            down: Mutex::new(None),
        })
    }

    /// Has the worker read `segments` of `partition` as `remote` says, in the statement's
    /// `settings`, or `local` while the worker cannot be reached; the rows come back as batches
    /// of `schema`.
    #[allow(clippy::too_many_arguments)]
    pub async fn read(
        &self,
        remote: &Remote,
        partition: usize,
        segments: &[Segment],
        batch_rows: usize,
        schema: SchemaRef,
        local: &Local,
        settings: &HashMap<String, String>,
    ) -> anyhow::Result<RemoteRead> {
        let mut work = remote.work.clone();
        work.settings.clone_from(settings);
        work.partition = partition as u32;
        work.batch_rows = batch_rows as u32;
        work.segments = segments.iter().map(SegmentSpec::of).collect();
        self.get(WorkKind::Scan(work), schema, local).await
    }

    /// Has the worker join the partition's tables as `join` says, in the statement's
    /// `settings`, or `local` while the worker cannot be reached, each table's hot rows and
    /// segments in `inputs`, in the order of the tables `join` was made with; the `selected`
    /// outputs come back as batches of `schema`.
    #[allow(clippy::too_many_arguments)]
    pub async fn join(
        &self,
        join: &RemoteJoin,
        partition: usize,
        inputs: Vec<(Vec<RecordBatch>, Vec<Segment>)>,
        selected: &[usize],
        batch_rows: usize,
        schema: SchemaRef,
        local: &Local,
        settings: &HashMap<String, String>,
    ) -> anyhow::Result<RemoteRead> {
        let mut work = join.work.clone();
        work.settings.clone_from(settings);
        work.partition = partition as u32;
        work.selected = selected.iter().map(|&i| i as u32).collect();
        for (input, (hot, segments)) in work.tables.iter_mut().zip(inputs) {
            let table = input
                .work
                .as_mut()
                .expect("RemoteJoin::new sets every table's");
            table.partition = partition as u32;
            table.batch_rows = batch_rows as u32;
            table.segments = segments.iter().map(SegmentSpec::of).collect();
            input.hot = ipc(&hot)?;
        }
        self.get(WorkKind::Join(work), schema, local).await
    }

    /// From the worker; from `local` when it cannot be reached or does not answer, before any of
    /// its rows reached the statement (D55). A worker that fails a request, or a read it streams,
    /// fails the statement, as a leaf would.
    async fn get(
        &self,
        kind: WorkKind,
        schema: SchemaRef,
        local: &Local,
    ) -> anyhow::Result<RemoteRead> {
        let request = WorkRequest { kind: Some(kind) };
        let retry = *self.down.lock().expect("never poisoned");
        if retry.is_none_or(|at| Instant::now() >= at) {
            let ticket = Ticket::new(request.encode_to_vec());
            let mut attempts = 0;
            loop {
                attempts += 1;
                // Dropping the request on the timeout resets its stream, as a LIMIT does (D50).
                let answer =
                    tokio::time::timeout(ANSWER, self.client.clone().do_get(ticket.clone()))
                        .await
                        .unwrap_or_else(|_| {
                            Err(Status::deadline_exceeded(format!(
                                "did not answer within {}s",
                                ANSWER.as_secs()
                            )))
                        });
                match answer {
                    Ok(response) => {
                        if self.down.lock().expect("never poisoned").take().is_some() {
                            info!(worker = %self.address, "worker reachable again");
                        }
                        let data = FlightDataDecoder::new(
                            response.into_inner().map_err(FlightError::from),
                        );
                        return Ok(RemoteRead {
                            rows: Rows::Flight {
                                address: self.address.clone(),
                                data,
                            },
                            schema,
                            stats: None,
                        });
                    }
                    // A failed connect is reported once more, to the next request after it: tonic
                    // keeps the error and reconnects only at the request after that (its
                    // Reconnect). A worker back since would fail that request too. Nothing ran yet.
                    Err(status) if status.code() == Code::Unavailable && attempts == 1 => {}
                    // Reading here is safe even if the worker began the request: it only reads,
                    // and none of its rows reached the statement.
                    Err(status)
                        if matches!(status.code(), Code::Unavailable | Code::DeadlineExceeded) =>
                    {
                        let mut down = self.down.lock().expect("never poisoned");
                        if down.is_none() {
                            warn!(
                                worker = %self.address,
                                error = status.message(),
                                "worker unreachable; the aggregator reads its partitions' \
                                 segments itself until it answers again"
                            );
                        }
                        *down = Some(Instant::now() + RETRY);
                        break;
                    }
                    Err(status) => return Err(failed(&self.address, &status)),
                }
            }
        }
        local.get(request.kind.expect("set above"), schema).await
    }
}

/// The aggregator reading a partition as a worker would (D55), with its own segment cache and
/// memory, for a worker it cannot reach: the same requests, so the same rows.
pub struct Local {
    service: Service,
}

impl Local {
    /// `state` as a worker's (main.rs), sharing the aggregator's memory pool.
    pub fn new(state: SessionState, storage: Arc<Storage>, memory: Arc<StreamMemory>) -> Self {
        Self {
            service: Service {
                state,
                storage,
                memory,
            },
        }
    }

    async fn get(&self, kind: WorkKind, schema: SchemaRef) -> anyhow::Result<RemoteRead> {
        let stats: Stats = Arc::default();
        let rows = match kind {
            WorkKind::Scan(work) => self.service.execute(work, &stats).await?,
            WorkKind::Join(work) => self.service.join(work, &stats).await?,
        };
        Ok(RemoteRead {
            rows: Rows::Local { rows, stats },
            schema,
            stats: None,
        })
    }
}

/// The gRPC metadata key of the SQLSTATE of a worker's error.
const SQLSTATE: &str = "x-sqlstate";

/// The gRPC metadata key marking a worker's error as a refusal of strata's (Refusal), whose
/// message is Postgres's words alone.
const REFUSED: &str = "x-refused";

/// A worker's error, naming the worker: the message is the worker's own, or why it could not be
/// reached. One the worker gave a SQLSTATE (`status`) keeps it, as the aggregator would have
/// reported the error had it read the segments itself; a refusal (`get_bit`'s index of a row) is
/// the statement's, in Postgres's words, not the worker's fault.
fn failed(address: &str, status: &Status) -> anyhow::Error {
    let message = format!("worker {address}: {}", status.message());
    match status
        .metadata()
        .get(SQLSTATE)
        .and_then(|c| c.to_str().ok())
    {
        Some(code) if status.metadata().contains_key(REFUSED) => {
            Refusal::new(interned(code), status.message()).into()
        }
        Some(code) => Refusal::new(interned(code), message).into(),
        None => anyhow!(message),
    }
}

/// `code` as the `&'static str` a Refusal holds: each distinct SQLSTATE is leaked once, and there
/// are a few dozen of them.
fn interned(code: &str) -> &'static str {
    static CODES: Mutex<Vec<&'static str>> = Mutex::new(Vec::new());
    let mut codes = CODES.lock().expect("never poisoned");
    match codes.iter().find(|c| **c == code) {
        Some(c) => c,
        None => {
            let c: &'static str = Box::leak(code.to_owned().into_boxed_str());
            codes.push(c);
            c
        }
    }
}

/// A worker's error as a gRPC status, with the SQLSTATE the aggregator gives it (server.rs) in the
/// metadata: a client tells an overflow in a filter from a server fault by it.
fn status(error: &(dyn std::error::Error + 'static), message: String) -> Status {
    let chain = || std::iter::successors(Some(error), |e| e.source());
    let refusal = chain().find_map(|e| e.downcast_ref::<Refusal>());
    let mut status = Status::internal(refusal.map_or(message, Refusal::to_string));
    if let Some(code) = chain().find_map(crate::server::sqlstate) {
        status
            .metadata_mut()
            .insert(SQLSTATE, MetadataValue::from_static(code));
    }
    if refusal.is_some() {
        status
            .metadata_mut()
            .insert(REFUSED, MetadataValue::from_static("1"));
    }
    status
}

/// The rows a worker streams back for one partition read, then what reading took; or the rows
/// the aggregator read itself in its place.
pub struct RemoteRead {
    rows: Rows,
    schema: SchemaRef,
    /// Once the worker sent them, after the last row; as reading goes, when read here.
    pub stats: Option<SegmentStats>,
}

enum Rows {
    Flight {
        address: String,
        data: FlightDataDecoder,
    },
    Local {
        rows: SendableRecordBatchStream,
        stats: Stats,
    },
}

impl RemoteRead {
    /// Whether a worker reads the partition, rather than the aggregator in its place.
    pub fn remote(&self) -> bool {
        matches!(self.rows, Rows::Flight { .. })
    }

    pub async fn next(&mut self) -> anyhow::Result<Option<RecordBatch>> {
        loop {
            let batch = match &mut self.rows {
                Rows::Flight { address, data } => {
                    let Some(data) = data.next().await else {
                        return Ok(None);
                    };
                    let data = data.map_err(|e| match e {
                        FlightError::Tonic(status) => failed(address, &status),
                        e => anyhow!("worker {address}: {e}"),
                    })?;
                    let metadata = data.app_metadata();
                    if !metadata.is_empty() {
                        self.stats = Some(SegmentStats::decode(metadata)?);
                    }
                    match data.payload {
                        DecodedPayload::RecordBatch(batch) => batch,
                        _ => continue,
                    }
                }
                Rows::Local { rows, stats } => {
                    let next = rows.next().await;
                    self.stats = Some(total(stats));
                    match next {
                        Some(batch) => batch?,
                        None => return Ok(None),
                    }
                }
            };
            if batch.num_rows() > 0 {
                // The scan's own schema: the worker's names its columns as its plan did.
                let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
                return Ok(Some(RecordBatch::try_new_with_options(
                    self.schema.clone(),
                    batch.columns().to_vec(),
                    &options,
                )?));
            }
        }
    }
}

/// How a worker runs, from the environment (scripts/lib.sh starts them for the test clusters).
pub struct WorkerConfig {
    pub listen: String,
    pub s3: crate::storage::S3Config,
    pub segment_cache: Option<(PathBuf, usize)>,
    pub stream_memory_mb: usize,
    pub query_memory_mb: usize,
    pub jit: bool,
}

struct Service {
    state: SessionState,
    storage: Arc<Storage>,
    memory: Arc<StreamMemory>,
}

/// Serves Flight requests until the process ends.
pub async fn serve(
    config: WorkerConfig,
    state: SessionState,
    storage: Storage,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(&config.listen)
        .await
        .with_context(|| format!("bind {}", config.listen))?;
    let address: SocketAddr = listener.local_addr()?;
    info!(
        listen = %address,
        segment_cache_mb = config.segment_cache.as_ref().map_or(0, |(_, mb)| *mb),
        segment_cache_dir = config
            .segment_cache
            .as_ref()
            .map(|(dir, _)| dir.display().to_string())
            .unwrap_or_default(),
        stream_memory_mb = config.stream_memory_mb,
        query_memory_mb = config.query_memory_mb,
        jit = config.jit,
        "worker listening"
    );
    let service = Service {
        state,
        storage: Arc::new(storage),
        memory: Arc::new(StreamMemory::new(config.stream_memory_mb)),
    };
    Server::builder()
        .add_service(
            FlightServiceServer::new(service)
                .max_decoding_message_size(usize::MAX)
                .max_encoding_message_size(usize::MAX),
        )
        .serve_with_incoming(TcpIncoming::from(listener).with_nodelay(Some(true)))
        .await?;
    Ok(())
}

/// What reading a request's segments took so far, a slot per table read (Source).
type Stats = Arc<Mutex<Vec<SegmentStats>>>;

fn total(stats: &Stats) -> SegmentStats {
    let mut total = SegmentStats::default();
    for slot in stats.lock().expect("never poisoned").iter() {
        total.add(slot);
    }
    total
}

impl Service {
    /// A context of the worker's state with the statement's `settings`: the worker's own config
    /// has no session's, so its text casts would write in the default styles and digits (a
    /// float's `f::text = '0.3'` under extra_float_digits 0 would keep no row).
    fn context(&self, settings: &HashMap<String, String>) -> SessionContext {
        let mut state = self.state.clone();
        (state.config_mut().options_mut().extensions)
            .insert(crate::settings::SessionValues::of(settings.clone()));
        SessionContext::new_with_state(state)
    }

    /// The rows `work` asks for.
    async fn execute(
        &self,
        work: Work,
        stats: &Stats,
    ) -> anyhow::Result<SendableRecordBatchStream> {
        let ctx = self.context(&work.settings);
        let (mut df, _) = self.frame(&ctx, &work, Vec::new(), stats)?;
        let task = ctx.task_ctx();
        let codec = DefaultLogicalExtensionCodec {};
        let order = parse_sorts(&work.order, &task, &codec)?;
        if work.partial {
            let inputs = parse_exprs(&work.inputs, &task, &codec)?;
            let input = |i: usize| -> anyhow::Result<Expr> {
                inputs
                    .get(i)
                    .cloned()
                    .with_context(|| format!("partial aggregate input {i} not sent"))
            };
            let schema = df.schema().clone();
            let mut groups = Vec::new();
            let mut aggregates = Vec::new();
            let mut outputs = Vec::new();
            for (k, spec) in work.items.iter().enumerate() {
                let item = Item::of_code(spec.kind, spec.input as usize)?;
                let name = format!("__strata_output_{k}");
                let value = match item.input() {
                    Some(i) => input(i)?,
                    None => lit(1),
                };
                let aggregate = match item {
                    Item::Group(_) => {
                        let key = format!("__strata_key_{k}");
                        groups.push(value.alias(&key));
                        outputs.push(Expr::Column(Column::new_unqualified(key)));
                        continue;
                    }
                    Item::CountStar => count_all(),
                    Item::Count(_) => count(value),
                    Item::Sum(_) => {
                        let to = match value.get_type(&schema)? {
                            DataType::Float32 | DataType::Float64 => DataType::Float64,
                            _ => DataType::Int64,
                        };
                        sum(cast(value, to))
                    }
                    Item::FloatSum(_) => sum(cast(value, DataType::Float64)),
                    Item::Min(_) => min(value),
                    Item::Max(_) => max(value),
                    // pushdown::sum_scale: a numeric(p, s)'s scale, an integer's 0.
                    Item::DecimalSum(_) => {
                        let scale = match value.get_type(&schema)? {
                            DataType::Decimal128(_, s) => s,
                            _ => 0,
                        };
                        sum(cast(value, DataType::Decimal128(38, scale)))
                    }
                    Item::BoolAnd(_) => bool_and(value),
                    Item::BoolOr(_) => bool_or(value),
                    Item::Var(..) => crate::variance::state_udaf().call(vec![value]),
                };
                aggregates.push(aggregate.alias(&name));
                outputs.push(Expr::Column(Column::new_unqualified(name)));
            }
            df = df.aggregate(groups, aggregates)?.select(outputs)?;
        } else {
            if !order.is_empty() {
                df = df.sort(order)?;
            }
            if let Some(fetch) = work.fetch {
                df = df.limit(0, Some(fetch as usize))?;
            }
        }
        Ok(df.execute_stream().await?)
    }

    /// The joined rows `work` asks for (D52): each table's rows that its filters keep, joined as
    /// the aggregator's plan joined them.
    async fn join(
        &self,
        work: JoinWork,
        stats: &Stats,
    ) -> anyhow::Result<SendableRecordBatchStream> {
        let ctx = self.context(&work.settings);
        let mut frames = Vec::with_capacity(work.tables.len());
        for (k, input) in work.tables.iter().enumerate() {
            let table = input
                .work
                .as_ref()
                .context("a join's table without its work")?;
            let mut hot = Vec::new();
            if !input.hot.is_empty() {
                for batch in StreamReader::try_new(input.hot.as_slice(), None)? {
                    hot.push(batch?);
                }
            }
            let (df, _) = self.frame(&ctx, table, hot, stats)?;
            frames.push(Some(df.alias(&format!("t{k}"))?));
        }
        let task = ctx.task_ctx();
        let codec = DefaultLogicalExtensionCodec {};
        fn build(
            node: &JoinNode,
            frames: &mut [Option<DataFrame>],
            task: &TaskContext,
            codec: &DefaultLogicalExtensionCodec,
        ) -> anyhow::Result<DataFrame> {
            if let Some(k) = node.table {
                return frames
                    .get_mut(k as usize)
                    .and_then(Option::take)
                    .with_context(|| format!("table {k} of a join, twice or not sent"));
            }
            let (Some(left), Some(right)) = (&node.left, &node.right) else {
                anyhow::bail!("a join without both sides");
            };
            let left = build(left, frames, task, codec)?;
            let right = build(right, frames, task, codec)?;
            let join_type = match node.join_type {
                JOIN_INNER => JoinType::Inner,
                JOIN_LEFT => JoinType::Left,
                JOIN_RIGHT => JoinType::Right,
                other => anyhow::bail!("join type {other}"),
            };
            let conditions = parse_exprs(&node.conditions, task, codec)?;
            Ok(left.join_on(right, join_type, conditions)?)
        }
        let tree = work.tree.as_ref().context("a join without its tree")?;
        let df = build(tree, &mut frames, &task, &codec)?;
        let outputs = parse_exprs(&work.outputs, &task, &codec)?;
        let selected = work
            .selected
            .iter()
            .map(|&i| outputs.get(i as usize).cloned())
            .collect::<Option<Vec<_>>>()
            .context("a selected output the join does not have")?;
        Ok(df.select(selected)?.execute_stream().await?)
    }

    /// A table's rows as `work` describes them, `hot` ones first, then its segments', which its
    /// filters keep: every filter when `work.exact`, those that compile otherwise. Reading the
    /// segments takes a slot of `stats`.
    fn frame(
        &self,
        ctx: &SessionContext,
        work: &Work,
        hot: Vec<RecordBatch>,
        stats: &Stats,
    ) -> anyhow::Result<(DataFrame, Arc<TableDef>)> {
        let def = Arc::new(table_def(work)?);
        let table_schema = def.arrow_schema();
        let projection: Vec<usize> = work.projection.iter().map(|&i| i as usize).collect();
        let schema = Arc::new(table_schema.project(&projection)?);
        let task = ctx.task_ctx();
        let codec = DefaultLogicalExtensionCodec {};
        let filters = parse_exprs(&work.filters, &task, &codec)?;
        let ann = match &work.ann {
            Some(ann) => Some(Ann {
                key: ann.key.clone(),
                metric: Metric::of_opclass(&ann.opclass)
                    .with_context(|| format!("operator class {}", ann.opclass))?,
                query: ann.query.clone(),
                ef: ann.ef as usize,
                probes: ann.probes as usize,
                max_probes: ann.max_probes as usize,
                fetch: ann.fetch as usize,
            }),
            None => None,
        };
        let segments = work
            .segments
            .iter()
            .map(|s| Segment {
                id: 0,
                path: s.path.clone(),
                bytes: s.bytes,
                rows: s.rows,
                min: Vec::new(),
                max: Vec::new(),
                deleted: s.deleted.clone(),
                ann: s.ann.clone(),
            })
            .collect();
        let scan = Arc::new(SegmentScan {
            predicate: segment_predicate(&ctx.state(), &table_schema, &filters)?,
            def: def.clone(),
            table_schema,
            projection,
            schema: schema.clone(),
            rows: None,
            ann,
            storage: self.storage.clone(),
        });
        let slot = {
            let mut slots = stats.lock().expect("never poisoned");
            slots.push(SegmentStats::default());
            slots.len() - 1
        };
        let read = SegmentRead::new(
            scan,
            segments,
            self.memory.clone(),
            work.batch_rows.max(1) as usize,
        );
        // Hot rows decoded from the aggregator's IPC carry its field names and nullability.
        let options = |n| RecordBatchOptions::new().with_row_count(Some(n));
        let hot = hot
            .into_iter()
            .map(|b| {
                RecordBatch::try_new_with_options(
                    schema.clone(),
                    b.columns().to_vec(),
                    &options(b.num_rows()),
                )
            })
            .collect::<Result<_, _>>()?;
        let source = Source {
            schema: schema.clone(),
            hot: Mutex::new(hot),
            read: Mutex::new(Some(read)),
            stats: stats.clone(),
            slot,
        };
        let table = StreamingTable::try_new(schema, vec![Arc::new(source)])?;
        let mut df = ctx.read_table(Arc::new(table))?;
        for filter in filters {
            match df.clone().filter(filter) {
                Ok(filtered) => df = filtered,
                Err(e) if work.exact => return Err(e.into()),
                Err(_) => {}
            }
        }
        Ok((df, def))
    }
}

/// The table as the aggregator described it: enough to decode and filter its segments.
fn table_def(work: &Work) -> anyhow::Result<TableDef> {
    let columns = work
        .columns
        .iter()
        .map(|c| {
            Ok(TableColumn {
                name: c.name.clone(),
                attnum: i16::try_from(c.attnum)?,
                ty: PgType::from_typname(&c.typname)
                    .with_context(|| format!("column {} of type {}", c.name, c.typname))?,
                not_null: c.not_null,
                default: None,
                auto_increment: c.auto_increment,
                missing: match &c.missing {
                    Some(value) => Some(value.try_into()?),
                    None => None,
                },
                generated: None,
                domain: None,
            })
        })
        .collect::<anyhow::Result<_>>()?;
    Ok(TableDef {
        name: work.table.clone(),
        shard_key: Vec::new(),
        keyless: false,
        columns,
        columnstore: true,
        sort_key: Vec::new(),
        incarnation: 0,
        created: 0,
    })
}

/// A table's rows in a request, hot ones then its segments', as the one partition of the
/// worker's plan.
struct Source {
    schema: SchemaRef,
    hot: Mutex<Vec<RecordBatch>>,
    read: Mutex<Option<SegmentRead>>,
    stats: Stats,
    slot: usize,
}

impl std::fmt::Debug for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Source").finish()
    }
}

impl PartitionStream for Source {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let hot = mem::take(&mut *self.hot.lock().expect("never poisoned"));
        let read = self.read.lock().expect("never poisoned").take();
        let (stats, slot) = (self.stats.clone(), self.slot);
        let segments = stream::try_unfold(read, move |read| {
            let stats = stats.clone();
            async move {
                let Some(mut read) = read else {
                    return Err(datafusion::error::DataFusionError::Internal(
                        "a worker's segments are read once".to_owned(),
                    ));
                };
                // As it goes: a LIMIT stops reading before the end.
                let next = read.next().await;
                stats.lock().expect("never poisoned")[slot] = read.stats.clone();
                match next {
                    Ok(Some(batch)) => Ok(Some((batch, Some(read)))),
                    Ok(None) => Ok(None),
                    Err(e) => Err(crate::table::external(e)),
                }
            }
        });
        let batches = stream::iter(hot.into_iter().map(Ok)).chain(segments);
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), batches))
    }
}

#[tonic::async_trait]
impl FlightService for Service {
    type HandshakeStream = BoxStream<'static, Result<HandshakeResponse, Status>>;
    type ListFlightsStream = BoxStream<'static, Result<FlightInfo, Status>>;
    type DoGetStream = BoxStream<'static, Result<FlightData, Status>>;
    type DoPutStream = BoxStream<'static, Result<PutResult, Status>>;
    type DoActionStream = BoxStream<'static, Result<arrow_flight::Result, Status>>;
    type ListActionsStream = BoxStream<'static, Result<ActionType, Status>>;
    type DoExchangeStream = BoxStream<'static, Result<FlightData, Status>>;

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        let started = Instant::now();
        let request = WorkRequest::decode(request.into_inner().ticket)
            .map_err(|e| Status::invalid_argument(format!("decode the request: {e}")))?;
        let stats: Stats = Arc::default();
        let (table, partition, segments, rows) = match request.kind {
            Some(WorkKind::Scan(work)) => (
                work.table.clone(),
                work.partition,
                work.segments.len(),
                self.execute(work, &stats).await,
            ),
            Some(WorkKind::Join(work)) => (
                work.table.clone(),
                work.partition,
                work.tables
                    .iter()
                    .filter_map(|t| t.work.as_ref())
                    .map(|w| w.segments.len())
                    .sum(),
                self.join(work, &stats).await,
            ),
            None => return Err(Status::invalid_argument("an empty request")),
        };
        let rows = rows.map_err(|e| status(e.as_ref(), format!("{e:#}")))?;
        let schema = rows.schema();
        let sent = Arc::new(Mutex::new(0_usize));
        let counted = sent.clone();
        let batches = rows
            .inspect_ok(move |batch| *counted.lock().expect("never poisoned") += batch.num_rows())
            .map_err(|e| FlightError::ExternalError(Box::new(e)));
        // Every message carries what reading took so far: a LIMIT on the aggregator drops the
        // stream once it has its rows, before the trailer.
        let so_far = stats.clone();
        let data = FlightDataEncoderBuilder::new()
            .with_schema(schema.clone())
            .build(batches)
            .map_ok(move |mut data| {
                data.app_metadata = Bytes::from(total(&so_far).encode_to_vec());
                data
            });
        // After the last row: what reading took, on an empty batch the aggregator reads only for
        // it (RemoteRead).
        let trailer = stream::once(async move {
            let stats = total(&stats);
            info!(
                table = %table,
                partition,
                segments,
                read = stats.read,
                cached = stats.cached,
                searched = stats.searched,
                row_groups = stats.row_groups,
                row_groups_skipped = stats.row_groups_skipped,
                rows = *sent.lock().expect("never poisoned"),
                ms = started.elapsed().as_millis() as u64,
                "segments"
            );
            let empty = RecordBatch::new_empty(schema.clone());
            let mut data = arrow_flight::utils::batches_to_flight_data(&schema, vec![empty])?;
            let mut last = data
                .pop()
                .ok_or_else(|| FlightError::protocol("an empty batch encodes to no message"))?;
            last.app_metadata = Bytes::from(stats.encode_to_vec());
            Ok(last)
        });
        Ok(Response::new(
            data.chain(trailer)
                .map_err(|e| {
                    let message = e.to_string();
                    status(&e, message)
                })
                .boxed(),
        ))
    }

    async fn handshake(
        &self,
        _: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        Err(Status::unimplemented("handshake"))
    }

    async fn list_flights(
        &self,
        _: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        Err(Status::unimplemented("list_flights"))
    }

    async fn get_flight_info(
        &self,
        _: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        Err(Status::unimplemented("get_flight_info"))
    }

    async fn poll_flight_info(
        &self,
        _: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("poll_flight_info"))
    }

    async fn get_schema(
        &self,
        _: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        Err(Status::unimplemented("get_schema"))
    }

    async fn do_put(
        &self,
        _: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        Err(Status::unimplemented("do_put"))
    }

    async fn do_action(
        &self,
        _: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        Err(Status::unimplemented("do_action"))
    }

    async fn list_actions(
        &self,
        _: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        Err(Status::unimplemented("list_actions"))
    }

    async fn do_exchange(
        &self,
        _: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("do_exchange"))
    }
}
