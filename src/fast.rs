//! The single-partition fast path (design.md D43). A statement on one rowstore table whose WHERE
//! pins the shard key to one value (or an INSERT whose rows all go to one partition) runs as it is
//! on the partition's leaf, its table name replaced with the partition's table, in one round trip
//! with its guard: no DataFusion planning, no snapshot of its own, and no separate BEGIN, guard and
//! COMMIT round trips, which took most of a point query's time (T14). Postgres plans and runs it
//! there, so what it means is what it means in Postgres.
//!
//! Anything else, and a statement whose result the aggregator cannot type, takes the general path
//! (`None`). A read may find that out only from its first row; it read nothing it cannot read
//! again.

use std::error::Error;
use std::future::Future;
use std::ops::ControlFlow;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use bytes::{Bytes, BytesMut};
use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::TableReference;
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::sql::planner::IdentNormalizer;
use datafusion::sql::sqlparser::ast::{
    AssignmentTarget, BinaryOperator, Expr, FromTable, FunctionArguments, Ident, ObjectName,
    ObjectNamePart, Query, Select, SelectItem, SetExpr, Statement, TableFactor, TableObject,
    TableWithJoins, UnaryOperator, Value, visit_expressions, visit_relations, visit_relations_mut,
};
use futures::{TryStreamExt, stream};
use pgwire::api::portal::Format;
use pgwire::error::PgWireError;
use tokio::sync::Notify;
use tokio_postgres::error::{DbError, SqlState};
use tokio_postgres::types::{Format as WireFormat, IsNull, Kind, ToSql, Type, to_sql_checked};
use tokio_postgres::{Client, Row};
use tracing::warn;

use crate::State;
use crate::cluster::{NodePool, PartitionMap, ShardValue, schema_name, take_notices};
use crate::scan::HotRows;
use crate::server::raise_leaf_notices;
use crate::settings::LeafSettings;
use crate::table::DistributedTable;
use crate::txn::{StatementTx, Tx, TxBlock, client_tagged, tagged};
use crate::types::{PgType, TableDef, rows_to_batch};

/// A leaf that does not take a cancel request within this is down; its statement ends with it.
const LEAF_CANCEL_TIMEOUT: Duration = Duration::from_secs(5);

/// The statement a leaf was sent, around the error it answered it with: the client's statement
/// with the partition's table in it, so the error's CONTEXT is the client's (server::error_info)
/// and its place one in this text, which server::positioned finds in the client's.
#[derive(Debug)]
pub(crate) struct Sent(pub(crate) String);

impl std::fmt::Display for Sent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the leaf ran: {}", self.0)
    }
}

/// `e` with the statement the leaf ran (Sent), when `e` is the leaf's answer to it. Any other
/// failure (a leaf that is down, a cancel) the client reads by its chain, where this statement
/// would be strata's own.
fn sent(e: anyhow::Error, sql: &str) -> anyhow::Error {
    match e.chain().any(|c| c.is::<DbError>()) {
        true => e.context(Sent(sql.to_owned())),
        false => e,
    }
}

/// The values a portal binds, passed to the leaf as the client sent them, with the types the
/// statement's Describe gave their placeholders: the leaf reads them as Postgres would.
pub struct Params<'a> {
    pub types: &'a [Type],
    pub values: &'a [Option<Bytes>],
    pub format: &'a Format,
}

/// A SELECT's result: its schema, the rows read so far, and the stream of the rest.
pub type Started = (
    SchemaRef,
    Vec<RecordBatch>,
    Option<SendableRecordBatchStream>,
);

/// Runs a SELECT on the fast path. `columns`: what Describe told the client the statement returns
/// (extended protocol), which the leaf's columns are cast to; otherwise the leaf's columns are the
/// result's, named as Postgres names them. `streamed`: rows after the first `batch_rows` are read
/// as the client takes them.
#[allow(clippy::too_many_arguments)]
pub async fn query(
    state: &State,
    statement: &Statement,
    block: Option<&Arc<TxBlock>>,
    leaf: &LeafSettings,
    params: Option<&Params<'_>>,
    columns: Option<&SchemaRef>,
    streamed: bool,
    batch_rows: usize,
) -> Result<Option<Started>> {
    let Some(routed) = route(state, statement, params).await? else {
        return Ok(None);
    };
    let settings = leaf;
    let leaf = routed.map[routed.partition];
    let node = &state.cluster.leaves[leaf].pool;
    let guard = state.cluster.guard(&routed.def, &routed.map);
    let p = routed.partition;
    let values = leaf_params(params);
    let values: Vec<(&(dyn ToSql + Sync), Type)> = values
        .iter()
        .map(|(v, ty)| (v as &(dyn ToSql + Sync), ty.clone()))
        .collect();
    if let Some(block) = block {
        let tx = block.leaf(leaf, &guard, &[p]).await?;
        if let Some(sql) = settings.sql() {
            tx.client()
                .batch_execute(&sql)
                .await
                .map_err(|e| node.blame(e.into()))?;
        }
        // The block's earlier statements may have read on this connection.
        take_notices(tx.client()).await;
        let rows = tx.client().query_typed(routed.sql.as_str(), &values).await;
        let raised = take_notices(tx.client()).await;
        let rows = rows.map_err(|e| {
            raise_leaf_notices(raised.clone());
            sent(node.blame(e.into()), &routed.sql)
        })?;
        // The general path runs the statement again, raising what it raises.
        let Some(result) = Decoded::new(&routed, columns, rows.first())? else {
            return Ok(None);
        };
        raise_leaf_notices(raised);
        let batches = rows
            .chunks(batch_rows)
            .map(|chunk| result.batch(chunk))
            .collect::<Result<Vec<_>>>()?;
        return Ok(Some((result.schema(), batches, None)));
    }
    // As a partition read of the general path begins: a read-only snapshot of its own, tagged
    // with the statement's tag (Tx::begin_snapshot).
    let tx = Tx::unbegun(node).await?;
    // The client's pgvector parameters in the same round trip (D48).
    let begin = format!(
        "{}; {}{}",
        tagged(
            "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
            state.coordinator.tag()
        ),
        guard.sql(false, &[p]),
        settings
            .sql()
            .map(|sql| format!("; {sql}"))
            .unwrap_or_default()
    );
    let (begun, rows) = futures::join!(
        tx.client().batch_execute(&begin),
        tx.client()
            .query_typed_raw(routed.sql.as_str(), values.iter().cloned())
    );
    begun.map_err(|e| guard.failed(node.blame(e.into())))?;
    let rows = match rows {
        Ok(rows) => rows,
        Err(e) => {
            raise_leaf_notices(take_notices(tx.client()).await);
            return Err(sent(node.blame(e.into()), &routed.sql));
        }
    };
    let mut hot = HotRows::new(rows, tx, node.clone());
    let mut first = Vec::with_capacity(batch_rows.min(1024));
    while first.len() < batch_rows {
        // What the leaf refuses of a row as it reads it (a text that is no json) comes here.
        match hot.next().await {
            Ok(Some(row)) => first.push(row),
            Ok(None) => break,
            Err(e) => {
                raise_leaf_notices(hot.notices().await);
                return Err(sent(e, &routed.sql));
            }
        }
    }
    let Some(result) = Decoded::new(&routed, columns, first.first())? else {
        return Ok(None);
    };
    raise_leaf_notices(hot.notices().await);
    let schema = result.schema();
    let mut batches = vec![result.batch(&first)?];
    if hot.ended() {
        return Ok(Some((schema, batches, None)));
    }
    let rest = stream::try_unfold((hot, result), move |(mut hot, result)| async move {
        // A finished query's stream must not be polled again (scan.rs HotRows).
        if hot.ended() {
            return Ok(None);
        }
        let mut chunk = Vec::new();
        let mut read = Ok(());
        while chunk.len() < batch_rows {
            match hot.next().await {
                Ok(Some(row)) => chunk.push(row),
                Ok(None) => break,
                Err(e) => {
                    read = Err(e);
                    break;
                }
            }
        }
        // Read in the statement's scope (server::streamed_rows): sent before the chunk's rows.
        raise_leaf_notices(hot.notices().await);
        read?;
        if chunk.is_empty() {
            return Ok(None);
        }
        let batch = result.batch(&chunk)?;
        anyhow::Ok(Some((batch, (hot, result))))
    })
    .map_err(|e| DataFusionError::External(e.into()));
    let rest = Box::pin(RecordBatchStreamAdapter::new(schema.clone(), rest));
    if streamed {
        return Ok(Some((schema, batches, Some(rest))));
    }
    batches.extend(rest.try_collect::<Vec<_>>().await?);
    Ok(Some((schema, batches, None)))
}

/// Runs an INSERT, UPDATE or DELETE on the fast path; returns the rows it changed. Outside a
/// block, BEGIN with the guard, the statement and COMMIT go in one round trip: a guard that does
/// not pass fails the statement, and COMMIT then rolls back. A cancel request for the connection
/// is passed to the leaf, which ends the statement unless its commit is under way, as in Postgres.
pub async fn modify(
    state: &State,
    statement: &Statement,
    block: Option<&Arc<TxBlock>>,
    leaf_settings: &LeafSettings,
    params: Option<&Params<'_>>,
    cancel: &Notify,
) -> Result<Option<u64>> {
    let Some(routed) = route(state, statement, params).await? else {
        return Ok(None);
    };
    let leaf = routed.map[routed.partition];
    let node = &state.cluster.leaves[leaf].pool;
    let guard = state.cluster.guard(&routed.def, &routed.map);
    let p = routed.partition;
    let values = leaf_params(params);
    let values: Vec<(&(dyn ToSql + Sync), Type)> = values
        .iter()
        .map(|(v, ty)| (v as &(dyn ToSql + Sync), ty.clone()))
        .collect();
    let tag = state.coordinator.tag();
    let sql = routed.sql.as_str();
    if let Some(block) = block {
        let tx = StatementTx::begin(Some(block), leaf, node, tag, &guard, &[p]).await?;
        // The session's TimeZone, which reads the statement's local times (D61).
        if let Some(sql) = leaf_settings.sql() {
            tx.client()
                .batch_execute(&sql)
                .await
                .map_err(|e| node.blame(e.into()))?;
        }
        take_notices(tx.client()).await;
        let (changed, cancelled) =
            cancellable(node, tx.client(), cancel, write(tx.client(), sql, &values)).await;
        raise_leaf_notices(take_notices(tx.client()).await);
        return Ok(Some(
            written(node, changed, cancelled).map_err(|e| sent(e, sql))?,
        ));
    }
    let tx = Tx::unbegun(node).await?;
    let client = tx.client();
    let begin = format!(
        "{}; {}{}",
        client_tagged("BEGIN", tag),
        guard.sql(true, &[p]),
        leaf_settings
            .sql()
            .map(|sql| format!("; {sql}"))
            .unwrap_or_default()
    );
    let all = async {
        futures::join!(
            client.batch_execute(&begin),
            write(client, sql, &values),
            client.batch_execute("COMMIT")
        )
    };
    let ((begun, changed, committed), cancelled) = cancellable(node, client, cancel, all).await;
    raise_leaf_notices(take_notices(client).await);
    // COMMIT of a transaction a failed statement aborted rolls it back without an error: the
    // connection is out of the transaction either way.
    let ended = committed.is_ok();
    let result = match begun {
        Err(e) => Err(guard.failed(node.blame(e.into()))),
        Ok(()) => written(node, changed, cancelled)
            .map_err(|e| sent(e, sql))
            .and_then(|changed| {
                committed.map_err(|e| node.blame(e.into()))?;
                Ok(changed)
            }),
    };
    if ended {
        tx.ended();
    }
    result.map(Some)
}

/// Runs a statement that returns no rows; the rows it changed. Sent on the first poll, so a
/// request polled after it goes out after it.
async fn write(
    client: &Client,
    sql: &str,
    values: &[(&(dyn ToSql + Sync), Type)],
) -> Result<u64, tokio_postgres::Error> {
    let rows = client.query_typed_raw(sql, values.iter().cloned()).await?;
    let mut rows = pin!(rows);
    while rows.try_next().await?.is_some() {}
    Ok(rows.rows_affected().unwrap_or(0))
}

/// The rows a statement changed; a statement the leaf cancelled at the client's request reports
/// the cancel, not the 57014 of a cancel strata sent to break a deadlock (server::error_info).
fn written(
    node: &NodePool,
    changed: Result<u64, tokio_postgres::Error>,
    cancelled: bool,
) -> Result<u64> {
    match changed {
        Err(e) if cancelled && e.code() == Some(&SqlState::QUERY_CANCELED) => {
            Err(PgWireError::QueryCanceled.into())
        }
        changed => changed.map_err(|e| node.blame(e.into())),
    }
}

/// Runs `work`, passing a cancel request for the connection on to the leaf statement running
/// through `client`; whether one came. Waits for `work` to end either way: the connection goes
/// back to the pool only once the cancel can no longer reach what runs on it next.
async fn cancellable<T>(
    node: &NodePool,
    client: &Client,
    cancel: &Notify,
    work: impl Future<Output = T>,
) -> (T, bool) {
    let mut work = pin!(work);
    tokio::select! {
        biased;
        done = &mut work => return (done, false),
        () = cancel.notified() => {}
    }
    match tokio::time::timeout(LEAF_CANCEL_TIMEOUT, node.cancel(&client.cancel_token())).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => warn!(
            node = &*node.name(),
            error = format!("{e:#}"),
            "could not cancel a leaf statement"
        ),
        Err(_) => warn!(node = &*node.name(), "a leaf did not take a cancel request"),
    }
    (work.await, true)
}

/// A statement the fast path runs, routed to its partition.
struct Routed {
    def: Arc<TableDef>,
    map: Arc<PartitionMap>,
    partition: usize,
    /// The statement with the partition's table in place of the table.
    sql: String,
    /// A SELECT's columns when each is a column of the table, named as Postgres names them: the
    /// schema of a result without rows, whose columns the leaf does not report here.
    plain: Option<Vec<(String, PgType)>>,
}

/// What the statement's parts are, once it is of a shape the fast path takes.
enum Shape<'a> {
    Select(&'a Select),
    Insert {
        columns: &'a [ObjectName],
        rows: Vec<&'a [Expr]>,
    },
    Update,
    Delete,
}

/// The table `statement` reads or writes, its alias, its WHERE and its shape; `None` for any
/// other statement than a SELECT, INSERT ... VALUES, UPDATE or DELETE of one table with nothing
/// else the leaf could not run as the aggregator would (WITH, locking, RETURNING, ON CONFLICT,
/// UPDATE ... FROM, DELETE ... USING, a join).
fn shape(statement: &Statement) -> Option<(&ObjectName, Option<&Ident>, Option<&Expr>, Shape<'_>)> {
    fn table(from: &TableWithJoins) -> Option<(&ObjectName, Option<&Ident>)> {
        let TableFactor::Table {
            name,
            alias,
            args: None,
            with_hints,
            version: None,
            with_ordinality: false,
            partitions,
            json_path: None,
            sample: None,
            index_hints,
        } = &from.relation
        else {
            return None;
        };
        let plain = from.joins.is_empty()
            && with_hints.is_empty()
            && partitions.is_empty()
            && index_hints.is_empty()
            && alias.as_ref().is_none_or(|a| a.columns.is_empty());
        plain.then_some((name, alias.as_ref().map(|a| &a.name)))
    }
    fn plain_query(query: &Query) -> bool {
        query.with.is_none()
            && query.locks.is_empty()
            && query.for_clause.is_none()
            && query.settings.is_none()
            && query.format_clause.is_none()
            && query.pipe_operators.is_empty()
    }
    match statement {
        Statement::Query(query) if plain_query(query) => {
            let SetExpr::Select(select) = query.body.as_ref() else {
                return None;
            };
            let [from] = select.from.as_slice() else {
                return None;
            };
            let plain = select.into.is_none()
                && select.top.is_none()
                && select.exclude.is_none()
                && select.prewhere.is_none()
                && select.lateral_views.is_empty()
                && select.connect_by.is_empty()
                && select.qualify.is_none();
            let (name, alias) = table(from).filter(|_| plain)?;
            Some((
                name,
                alias,
                select.selection.as_ref(),
                Shape::Select(select),
            ))
        }
        Statement::Insert(insert) => {
            let TableObject::TableName(name) = &insert.table else {
                return None;
            };
            let plain = insert.or.is_none()
                && !insert.ignore
                && !insert.overwrite
                && insert.table_alias.is_none()
                && insert.assignments.is_empty()
                && insert.partitioned.is_none()
                && insert.after_columns.is_empty()
                && insert.on.is_none()
                && insert.returning.is_none()
                && insert.output.is_none()
                && !insert.replace_into
                && insert.priority.is_none()
                && insert.insert_alias.is_none()
                && insert.settings.is_none()
                && insert.format_clause.is_none()
                && insert.multi_table_insert_type.is_none();
            let source = insert.source.as_ref().filter(|_| plain)?;
            let plain = plain_query(source)
                && source.order_by.is_none()
                && source.limit_clause.is_none()
                && source.fetch.is_none();
            let SetExpr::Values(values) = source.body.as_ref() else {
                return None;
            };
            let rows: Vec<&[Expr]> = values.rows.iter().map(|r| r.content.as_slice()).collect();
            (plain && !rows.is_empty()).then_some((
                name,
                None,
                None,
                Shape::Insert {
                    columns: &insert.columns,
                    rows,
                },
            ))
        }
        Statement::Update(update) => {
            let plain = update.from.is_none()
                && update.returning.is_none()
                && update.output.is_none()
                && update.or.is_none()
                && update.order_by.is_empty()
                && update.limit.is_none();
            let (name, alias) = table(&update.table).filter(|_| plain)?;
            Some((name, alias, update.selection.as_ref(), Shape::Update))
        }
        Statement::Delete(delete) => {
            let (FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables)) =
                &delete.from;
            let [from] = tables.as_slice() else {
                return None;
            };
            let plain = delete.tables.is_empty()
                && delete.using.is_none()
                && delete.returning.is_none()
                && delete.output.is_none()
                && delete.order_by.is_empty()
                && delete.limit.is_none();
            let (name, alias) = table(from).filter(|_| plain)?;
            Some((name, alias, delete.selection.as_ref(), Shape::Delete))
        }
        _ => None,
    }
}

/// Functions whose Postgres meaning the aggregator gives them too, and that read nothing but their
/// arguments and the transaction's time: unlike `current_user` or `current_setting`, the leaf
/// session answers them as the client's would. Aggregates whose Postgres type strata does not
/// return yet (sum, avg: numeric) take the general path.
const FUNCTIONS: &[&str] = &[
    "abs",
    "bool_and",
    "bool_or",
    "btrim",
    "ceil",
    "ceiling",
    "char_length",
    "character_length",
    "coalesce",
    "concat",
    "concat_ws",
    "count",
    "current_date",
    "current_timestamp",
    "date_part",
    "date_trunc",
    "floor",
    "greatest",
    "least",
    "left",
    "length",
    "lower",
    "lpad",
    "ltrim",
    "max",
    "md5",
    "min",
    "mod",
    "now",
    "nullif",
    "octet_length",
    "repeat",
    "replace",
    "reverse",
    "right",
    "round",
    "rpad",
    "rtrim",
    "sign",
    "split_part",
    "starts_with",
    "strpos",
    "substr",
    "trunc",
    "upper",
];

fn normalized(ident: &Ident) -> String {
    IdentNormalizer::default().normalize(ident.clone())
}

fn last_ident(name: &ObjectName) -> Option<&Ident> {
    match name.0.as_slice() {
        [.., ObjectNamePart::Identifier(ident)] => Some(ident),
        _ => None,
    }
}

/// The statement routed to one partition, or `None` when it does not take the fast path.
async fn route(
    state: &State,
    statement: &Statement,
    params: Option<&Params<'_>>,
) -> Result<Option<Routed>> {
    let Some((name, alias, selection, shape)) = shape(statement) else {
        return Ok(None);
    };
    // Every table is in public.
    let table = match name.0.as_slice() {
        [ObjectNamePart::Identifier(table)] => table,
        [
            ObjectNamePart::Identifier(schema),
            ObjectNamePart::Identifier(table),
        ] if normalized(schema) == "public" => table,
        _ => return Ok(None),
    };
    let table = normalized(table);
    // A table changed elsewhere reloads the catalog first, as `server::session` does.
    crate::server::refresh(state).await;
    let Ok(Some(provider)) = state
        .ctx
        .table_provider(TableReference::bare(table.as_str()))
        .await
        .map(Some)
    else {
        return Ok(None);
    };
    let Some(def) = provider
        .downcast_ref::<DistributedTable>()
        .map(|t| t.def.clone())
    else {
        return Ok(None);
    };
    let keys: Vec<(String, PgType)> = def
        .shard_indices()
        .into_iter()
        .map(|i| (def.columns[i].name.clone(), def.columns[i].ty))
        .collect();
    let routable = keys.iter().all(|(_, ty)| {
        matches!(
            ty,
            PgType::Int2
                | PgType::Int4
                | PgType::Int8
                | PgType::Text
                | PgType::Varchar { .. }
                | PgType::Bpchar { .. }
                | PgType::Uuid
                | PgType::Macaddr
                | PgType::Macaddr8
                | PgType::Bit { .. }
                | PgType::Varbit { .. }
                | PgType::Inet
                | PgType::Cidr
        )
    });
    if def.columnstore || def.reference() || def.keyless || !routable {
        return Ok(None);
    }
    // An enum column holds keys on the leaves, which report it as text (printtup sends a
    // domain's base type): only the aggregator reads labels for them and writes keys (enums.rs).
    // A composite's the leaves name by their type's name and oid, not the user's. An oid alias
    // type's they hold as an oid, whose name strata's catalog has (types.rs PgType::Reg).
    if def.columns.iter().any(|c| {
        matches!(
            c.ty,
            PgType::Enum { .. }
                | PgType::Composite { .. }
                | PgType::Reg(_)
                | PgType::Array(crate::types::Element::Enum { .. }, _)
        )
    }) {
        return Ok(None);
    }
    // The leaves would store a multidimensional array or an element -0, which strata refuses or
    // stores as 0 (pgtypes::list): arrays are written through the aggregator.
    let writes = matches!(shape, Shape::Insert { .. } | Shape::Update);
    if writes
        && def
            .columns
            .iter()
            .any(|c| matches!(c.ty, PgType::Array(..)))
    {
        return Ok(None);
    }
    let alias = alias.map(normalized);
    let column = |name: &str| def.columns.iter().find(|c| c.name == name);
    // Output names a SELECT's ORDER BY, GROUP BY or HAVING may use.
    let mut outputs = Vec::new();
    if let Shape::Select(select) = &shape {
        for item in &select.projection {
            if let SelectItem::ExprWithAlias { alias, .. } = item {
                outputs.push(normalized(alias));
            }
        }
    }
    // A column of the table named by `expr`, as an identifier or qualified with the table's name
    // or alias.
    let column_of = |expr: &Expr| -> Option<String> {
        let name = match expr {
            Expr::Identifier(ident) => normalized(ident),
            Expr::CompoundIdentifier(parts) => match parts.as_slice() {
                [qualifier, ident] => {
                    let qualifier = normalized(qualifier);
                    let qualified = match &alias {
                        Some(alias) => qualifier == *alias,
                        None => qualifier == table,
                    };
                    if !qualified {
                        return None;
                    }
                    normalized(ident)
                }
                _ => return None,
            },
            _ => return None,
        };
        column(&name).map(|c| c.name.clone())
    };
    let values = matches!(shape, Shape::Insert { .. });
    let fits = visit_expressions(statement, |expr| {
        let fits = match expr {
            Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => false,
            Expr::Function(f) => {
                let known = match f.name.0.as_slice() {
                    [ObjectNamePart::Identifier(name)] => {
                        FUNCTIONS.contains(&normalized(name).as_str())
                    }
                    _ => false,
                };
                known
                    && matches!(f.parameters, FunctionArguments::None)
                    && !matches!(f.args, FunctionArguments::Subquery(_))
            }
            // An INSERT's VALUES name no column (DEFAULT reads as one).
            Expr::Identifier(_) if values => false,
            Expr::Identifier(ident) => {
                column_of(expr).is_some() || outputs.contains(&normalized(ident))
            }
            Expr::CompoundIdentifier(_) => column_of(expr).is_some(),
            _ => true,
        };
        if fits {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    })
    .is_continue();
    let mut relations = 0;
    let _ = visit_relations(statement, |_| {
        relations += 1;
        ControlFlow::<()>::Continue(())
    });
    if !fits || relations != 1 {
        return Ok(None);
    }
    let map = state.cluster.map();
    let partition = match &shape {
        Shape::Insert { columns, rows } => {
            let listed: Vec<String> = match columns.is_empty() {
                true => def.columns.iter().map(|c| c.name.clone()).collect(),
                false => {
                    let names: Option<Vec<String>> = columns
                        .iter()
                        .map(|c| last_ident(c).map(normalized))
                        .collect();
                    let Some(names) = names else {
                        return Ok(None);
                    };
                    names
                }
            };
            // A column the INSERT leaves out gets its DEFAULT or a new id from the aggregator;
            // the leaves have neither (types.rs Column).
            let width = rows.iter().map(|r| r.len()).max().unwrap_or(0);
            let given = &listed[..width.min(listed.len())];
            let filled = def
                .columns
                .iter()
                .all(|c| given.contains(&c.name) || (c.default.is_none() && !c.auto_increment));
            if !filled {
                return Ok(None);
            }
            let mut partition = None;
            for row in rows {
                let mut key = Vec::with_capacity(keys.len());
                for (name, ty) in &keys {
                    let Some(at) = given.iter().position(|c| c == name) else {
                        return Ok(None);
                    };
                    let Some(value) = row.get(at).and_then(|e| key_value(e, *ty, params)) else {
                        return Ok(None);
                    };
                    key.push(value);
                }
                let p = map.route(&shard_values(&key));
                if partition.is_some_and(|q| q != p) {
                    return Ok(None);
                }
                partition = Some(p);
            }
            match partition {
                Some(p) => p,
                None => return Ok(None),
            }
        }
        _ => {
            // An UPDATE that moves a row to another partition cannot run on one.
            if let Statement::Update(update) = statement {
                for assignment in &update.assignments {
                    let AssignmentTarget::ColumnName(name) = &assignment.target else {
                        return Ok(None);
                    };
                    match last_ident(name).map(normalized) {
                        Some(set) if !keys.iter().any(|(k, _)| *k == set) => {}
                        _ => return Ok(None),
                    }
                }
            }
            let mut pinned = Vec::new();
            if let Some(selection) = selection {
                conjuncts(selection, &mut pinned);
            }
            let mut key = Vec::with_capacity(keys.len());
            for (name, ty) in &keys {
                let value = pinned.iter().find_map(|(left, right)| {
                    let (_, value) = [(left, right), (right, left)]
                        .into_iter()
                        .find(|(side, _)| column_of(side).as_deref() == Some(name.as_str()))?;
                    key_value(value, *ty, params)
                });
                let Some(value) = value else {
                    return Ok(None);
                };
                key.push(value);
            }
            map.route(&shard_values(&key))
        }
    };
    let plain = match &shape {
        Shape::Select(select) => plain_columns(select, &def, &column_of),
        _ => None,
    };
    let mut leaf = statement.clone();
    let _ = visit_relations_mut(&mut leaf, |name| {
        *name = ObjectName::from(vec![
            Ident::new(schema_name(partition)),
            Ident::with_quote('"', def.name.clone()),
        ]);
        ControlFlow::<()>::Continue(())
    });
    Ok(Some(Routed {
        def,
        map,
        partition,
        sql: leaf.to_string(),
        plain,
    }))
}

/// The `a = b` terms of `expr`'s top-level AND.
fn conjuncts<'a>(expr: &'a Expr, out: &mut Vec<(&'a Expr, &'a Expr)>) {
    match expr {
        Expr::Nested(inner) => conjuncts(inner, out),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            conjuncts(left, out);
            conjuncts(right, out);
        }
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } => out.push((left, right)),
        _ => {}
    }
}

/// A shard key value as `PartitionMap::route` takes it, owned.
enum Key {
    Int(i64),
    Text(String),
}

fn shard_values(key: &[Key]) -> Vec<ShardValue<'_>> {
    key.iter()
        .map(|k| match k {
            Key::Int(v) => ShardValue::Int(*v),
            Key::Text(s) => ShardValue::Text(s),
        })
        .collect()
}

/// The value `expr` gives a shard key column of type `ty`, when it is a literal or a bound
/// parameter that Postgres reads as exactly that value of the column's type: a value it would
/// round, or compare as another type, is left to the general path.
fn key_value(expr: &Expr, ty: PgType, params: Option<&Params<'_>>) -> Option<Key> {
    let int = matches!(ty, PgType::Int2 | PgType::Int4 | PgType::Int8);
    // A uuid is hashed as its canonical text; one that does not read as a uuid is left to the
    // general path, which refuses it.
    if ty == PgType::Uuid {
        return match key_value(expr, PgType::Text, params)? {
            Key::Text(text) => crate::pgtypes::canonical_uuid(&text).ok().map(Key::Text),
            Key::Int(_) => None,
        };
    }
    // A macaddr, a macaddr8, a bit and a bit varying too.
    if matches!(
        ty,
        PgType::Macaddr | PgType::Macaddr8 | PgType::Bit { .. } | PgType::Varbit { .. }
    ) {
        let canonical = match ty {
            PgType::Macaddr => crate::macaddr::canonical,
            PgType::Macaddr8 => crate::macaddr::canonical8,
            _ => crate::bits::parse,
        };
        return match key_value(expr, PgType::Text, params)? {
            Key::Text(text) => canonical(&text).ok().map(Key::Text),
            Key::Int(_) => None,
        };
    }
    // An inet and a cidr as strata holds them (inet.rs key). Text both inet_in and cidr_in read
    // they read as one value.
    if matches!(ty, PgType::Inet | PgType::Cidr) {
        return match key_value(expr, PgType::Text, params)? {
            Key::Text(text) => crate::inet::canonical(&text, ty == PgType::Cidr)
                .ok()
                .map(Key::Text),
            Key::Int(_) => None,
        };
    }
    // A char(n) is hashed without its trailing spaces, which its comparisons ignore.
    if let PgType::Bpchar { .. } = ty {
        return match key_value(expr, PgType::Text, params)? {
            Key::Text(text) => Some(Key::Text(text.trim_end_matches(' ').to_owned())),
            Key::Int(_) => None,
        };
    }
    match expr {
        Expr::Nested(inner) => key_value(inner, ty, params),
        Expr::Cast { expr, .. } => key_value(expr, ty, params),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } if int => match key_value(expr, ty, params)? {
            Key::Int(v) => v.checked_neg().map(Key::Int),
            Key::Text(_) => None,
        },
        Expr::Value(value) => match &value.value {
            Value::Number(n, _) if int => n.parse().ok().map(Key::Int),
            // Postgres reads an int from text with blanks around it.
            Value::SingleQuotedString(s) if int => s.trim().parse().ok().map(Key::Int),
            Value::SingleQuotedString(s) => Some(Key::Text(s.clone())),
            Value::Placeholder(p) => {
                let params = params?;
                let i = p.strip_prefix('$')?.parse::<usize>().ok()?.checked_sub(1)?;
                let bytes = params.values.get(i)?.as_ref()?;
                let binary = params.format.is_binary(i);
                match params.types.get(i)? {
                    t if int && *t == Type::INT2 && binary => Some(Key::Int(
                        i16::from_be_bytes(bytes.as_ref().try_into().ok()?).into(),
                    )),
                    t if int && *t == Type::INT4 && binary => Some(Key::Int(
                        i32::from_be_bytes(bytes.as_ref().try_into().ok()?).into(),
                    )),
                    t if int && *t == Type::INT8 && binary => Some(Key::Int(i64::from_be_bytes(
                        bytes.as_ref().try_into().ok()?,
                    ))),
                    t if int && [Type::INT2, Type::INT4, Type::INT8].contains(t) => {
                        let text = std::str::from_utf8(bytes).ok()?;
                        text.trim().parse().ok().map(Key::Int)
                    }
                    // A text value's binary form is its text.
                    t if !int && [Type::TEXT, Type::VARCHAR, Type::BPCHAR].contains(t) => {
                        Some(Key::Text(std::str::from_utf8(bytes).ok()?.to_owned()))
                    }
                    t if !int && *t == Type::UUID => Some(Key::Text(if binary {
                        crate::pgtypes::uuid_text(bytes.as_ref().try_into().ok()?)
                    } else {
                        std::str::from_utf8(bytes).ok()?.to_owned()
                    })),
                    t if !int && [Type::MACADDR, Type::MACADDR8].contains(t) => {
                        Some(Key::Text(match binary {
                            true => <crate::macaddr::MacText as tokio_postgres::types::FromSql>::from_sql(t, bytes).ok()?.0,
                            false => std::str::from_utf8(bytes).ok()?.to_owned(),
                        }))
                    }
                    t if !int && [Type::INET, Type::CIDR].contains(t) => {
                        Some(Key::Text(match binary {
                            true => crate::inet::show_key(
                                &crate::inet::recv(bytes, *t == Type::CIDR).ok()?,
                            )
                            .ok()?,
                            false => std::str::from_utf8(bytes).ok()?.to_owned(),
                        }))
                    }
                    t if !int && [Type::BIT, Type::VARBIT].contains(t) => {
                        Some(Key::Text(match binary {
                            true => crate::bits::recv(bytes).ok()?,
                            false => std::str::from_utf8(bytes).ok()?.to_owned(),
                        }))
                    }
                    _ => None,
                }
            }
            _ => None,
        },
        _ => None,
    }
}

/// A SELECT's columns, as Postgres names them, when each is one of the table's.
fn plain_columns(
    select: &Select,
    def: &TableDef,
    column_of: &impl Fn(&Expr) -> Option<String>,
) -> Option<Vec<(String, PgType)>> {
    let ty = |name: &str| def.columns.iter().find(|c| c.name == name).map(|c| c.ty);
    let mut columns = Vec::new();
    for item in &select.projection {
        match item {
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => {
                columns.extend(def.columns.iter().map(|c| (c.name.clone(), c.ty)));
            }
            SelectItem::UnnamedExpr(expr) => {
                let name = column_of(expr)?;
                columns.push((name.clone(), ty(&name)?));
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let name = column_of(expr)?;
                columns.push((normalized(alias), ty(&name)?));
            }
            SelectItem::ExprWithAliases { .. } => return None,
        }
    }
    Some(columns)
}

/// How the leaf's rows become the result's batches.
struct Decoded {
    /// The leaf's columns.
    leaf: SchemaRef,
    /// Their types; `None` when no row came to tell them, and the result is the empty one
    /// Describe announced.
    types: Option<Vec<PgType>>,
    /// What the client was told the statement returns, when it was (Describe).
    described: Option<SchemaRef>,
}

impl Decoded {
    /// From the leaf's columns, which `row` has: `None` when one is of a type strata does not
    /// return, or cannot be cast to what Describe said. Without a row, from the statement.
    fn new(
        routed: &Routed,
        described: Option<&SchemaRef>,
        row: Option<&Row>,
    ) -> Result<Option<Self>> {
        let columns: Vec<(String, PgType)> = match row {
            Some(row) => {
                let types: Option<Vec<PgType>> = row
                    .columns()
                    .iter()
                    .enumerate()
                    .map(|(i, c)| {
                        // An array column's dimensions are its declaration's, which the leaf's
                        // row type does not tell.
                        let declared = (c.column_id())
                            .and_then(|id| routed.def.columns.iter().find(|d| d.attnum == id));
                        Some(match (pg_type(c.type_(), c.type_modifier())?, declared) {
                            (PgType::Array(element, _), Some(column))
                                if let PgType::Array(_, ndims) = column.ty =>
                            {
                                PgType::Array(element, ndims)
                            }
                            // A computed array's are its value's (`ARRAY[a, a]` of an int[] has
                            // two), of the first row's where it has more than one.
                            (PgType::Array(element, ndims), None) => {
                                let value = row.try_get::<_, Option<crate::pgtypes::RawArray>>(i);
                                let dims = value.ok().flatten().map_or(0, |a| a.1.len());
                                let dims = u8::try_from(dims).ok().filter(|&d| d > 1);
                                PgType::Array(element, dims.unwrap_or(ndims))
                            }
                            (ty, _) => ty,
                        })
                    })
                    .collect();
                let Some(types) = types else {
                    return Ok(None);
                };
                row.columns()
                    .iter()
                    .map(|c| c.name().to_owned())
                    .zip(types)
                    .collect()
            }
            None => match (described, &routed.plain) {
                (Some(described), _) => {
                    return Ok(Some(Self {
                        leaf: described.clone(),
                        types: None,
                        described: Some(described.clone()),
                    }));
                }
                (None, Some(plain)) => plain.clone(),
                (None, None) => return Ok(None),
            },
        };
        let leaf = Arc::new(Schema::new(
            columns
                .iter()
                .map(|(name, ty)| ty.field(name, true))
                .collect::<Vec<_>>(),
        ));
        if let Some(described) = described {
            let castable = described.fields().len() == leaf.fields().len()
                && described.fields().iter().zip(leaf.fields()).all(|(d, l)| {
                    datafusion::arrow::compute::can_cast_types(l.data_type(), d.data_type())
                });
            if !castable {
                return Ok(None);
            }
        }
        Ok(Some(Self {
            leaf,
            types: Some(columns.into_iter().map(|(_, ty)| ty).collect()),
            described: described.cloned(),
        }))
    }

    fn schema(&self) -> SchemaRef {
        self.described.clone().unwrap_or_else(|| self.leaf.clone())
    }

    fn batch(&self, rows: &[Row]) -> Result<RecordBatch> {
        let Some(types) = &self.types else {
            return Ok(RecordBatch::new_empty(self.leaf.clone()));
        };
        let batch = rows_to_batch(self.leaf.clone(), types, rows)?;
        let Some(described) = &self.described else {
            return Ok(batch);
        };
        let columns = batch
            .columns()
            .iter()
            .zip(described.fields())
            .map(|(column, field)| cast(column, field.data_type()))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        Ok(RecordBatch::try_new_with_options(
            described.clone(),
            columns,
            &options,
        )?)
    }
}

/// The strata type of a leaf result column; `None` for a type strata does not return.
pub(crate) fn pg_type(ty: &Type, modifier: i32) -> Option<PgType> {
    Some(match *ty {
        Type::INT2 => PgType::Int2,
        Type::INT4 => PgType::Int4,
        Type::INT8 => PgType::Int8,
        Type::FLOAT4 => PgType::Float4,
        Type::FLOAT8 => PgType::Float8,
        Type::TEXT => PgType::Text,
        Type::NAME => PgType::Name,
        // atttypmod of varchar(n): n + 4.
        Type::VARCHAR => PgType::Varchar {
            len: u32::try_from(modifier - 4).ok().filter(|n| *n >= 1),
        },
        Type::BPCHAR => PgType::Bpchar {
            len: u32::try_from(modifier - 4).ok().filter(|n| *n >= 1),
        },
        Type::BOOL => PgType::Bool,
        Type::DATE => PgType::Date,
        Type::TIMESTAMP => PgType::Timestamp,
        Type::TIMESTAMPTZ => PgType::TimestampTz,
        Type::TIME => PgType::Time,
        Type::TIMETZ => PgType::Timetz,
        Type::INTERVAL => PgType::Interval,
        Type::JSONB => PgType::Jsonb,
        Type::UUID => PgType::Uuid,
        Type::MACADDR => PgType::Macaddr,
        Type::MACADDR8 => PgType::Macaddr8,
        Type::INET => PgType::Inet,
        Type::CIDR => PgType::Cidr,
        Type::MONEY => PgType::Money,
        // atttypmod of bit(n) and varbit(n): n.
        Type::BIT => PgType::Bit {
            len: u32::try_from(modifier).ok().filter(|n| *n >= 1),
        },
        Type::VARBIT => PgType::Varbit {
            len: u32::try_from(modifier).ok().filter(|n| *n >= 1),
        },
        Type::JSON => PgType::Json,
        Type::XML => PgType::Xml,
        Type::TS_VECTOR => PgType::Tsvector,
        Type::TSQUERY => PgType::Tsquery,
        ref ty if let Some(sub) = crate::range::Sub::of_wire(ty) => PgType::Range(sub),
        ref ty if let Some((g, false)) = crate::geo::Geo::of_wire(ty) => PgType::Geo(g),
        Type::JSONPATH => PgType::Jsonpath,
        Type::BYTEA => PgType::Bytea,
        // atttypmod of numeric(p, s): ((p << 16) | s) + 4.
        Type::NUMERIC if modifier >= 4 => {
            let m = modifier - 4;
            PgType::from_typname(&format!("numeric({},{})", m >> 16, m & 0xffff))?
        }
        // numeric without a precision (`avg`), as its text (numeric.rs).
        Type::NUMERIC => PgType::NumericText { typmod: None },
        // atttypmod of vector(n): n; -1 for what a function returns, whose dimensions each value
        // has, as the List it becomes.
        ref ty if crate::vector::is_pg_vector(ty) => PgType::Vector {
            dims: u16::try_from(modifier).unwrap_or(0),
        },
        // An array's atttypmod is its element's; its dimensions are the column's (Decoded::new).
        ref ty if let Kind::Array(element) = ty.kind() => {
            PgType::Array(crate::types::Element::of(pg_type(element, modifier)?)?, 1)
        }
        _ => return None,
    })
}

/// A bound value as the client sent it, for the leaf to read as the client's type.
#[derive(Debug)]
struct RawParam {
    value: Option<Bytes>,
    binary: bool,
}

impl ToSql for RawParam {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut BytesMut,
    ) -> std::result::Result<IsNull, Box<dyn Error + Sync + Send>> {
        match &self.value {
            Some(value) => {
                out.extend_from_slice(value);
                Ok(IsNull::No)
            }
            None => Ok(IsNull::Yes),
        }
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    to_sql_checked!();

    fn encode_format(&self, _: &Type) -> WireFormat {
        if self.binary {
            WireFormat::Binary
        } else {
            WireFormat::Text
        }
    }
}

fn leaf_params(params: Option<&Params<'_>>) -> Vec<(RawParam, Type)> {
    let Some(params) = params else {
        return Vec::new();
    };
    params
        .values
        .iter()
        .enumerate()
        .map(|(i, value)| {
            let ty = match params.types.get(i) {
                // strata's vector oid means nothing to the leaf, whose pgvector has its own: it
                // reads the value as the type the statement gives the parameter there.
                Some(ty) if crate::vector::is_pg_vector(ty) => Type::UNKNOWN,
                ty => ty.cloned().unwrap_or(Type::TEXT),
            };
            let raw = RawParam {
                value: value.clone(),
                binary: params.format.is_binary(i),
            };
            (raw, ty)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    // What a client reads of a failure that is no leaf's answer is the error's chain: the
    // statement strata sent the leaf, the partition's table in it, has no place there.
    #[test]
    fn only_a_leafs_answer_carries_the_statement_sent() {
        let e = sent(anyhow::anyhow!("leaf 2 is down"), "SELECT 1 FROM p3.t");
        assert!(e.downcast_ref::<Sent>().is_none());
        assert_eq!(format!("{e:#}"), "leaf 2 is down");
    }
}
