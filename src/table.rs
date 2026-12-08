//! `DistributedTable`: a DataFusion table whose rows live in partition schemas on the leaves.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::Context;
use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Int64Array, RecordBatch, UInt32Array,
    UInt64Array,
};
use datafusion::arrow::compute::{cast, concat_batches, filter_record_batch, take};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Field, Int16Type, Int32Type, Int64Type, Schema, SchemaRef, TimeUnit,
    TimestampMicrosecondType,
};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column as DfColumn, DFSchema, ScalarValue};
use datafusion::datasource::TableType;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::sink::{DataSink, DataSinkExec};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::expr::{InList, ScalarFunction};
use datafusion::logical_expr::{
    BinaryExpr, Cast, ColumnarValue, Expr, Operator, ScalarUDF, SortExpr,
    TableProviderFilterPushDown, Volatility, create_udf, lit,
};
use datafusion::physical_expr::{PhysicalExpr, conjunction};
use datafusion::physical_optimizer::pruning::PruningPredicate;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser;
use datafusion::sql::sqlparser::ast::{
    AssignmentTarget, Expr as SqlExpr, ExprWithAlias, Ident as SqlIdent, OnConflict,
    OnConflictAction, OnInsert, Value as SqlValue, visit_expressions,
};
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::unparser::Unparser;
use futures::future::try_join_all;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt, pin_mut};
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Client, Row};
use tracing::info;

use crate::cluster::{Cluster, PartitionMap, ShardValue, qualified, quote_ident, schema_name};
use crate::deadlock::Tag;
use crate::memory::{Held, StreamMemory};
use crate::meta::Ids;
use crate::returning::{self, Returned};
use crate::scan::{Ann, PartitionScanExec, RELATION, Scan, SegmentScan};
use crate::server::Refusal;
use crate::stats::keep;
use crate::storage::{
    Segment, Storage, decode, is_deleted, list_segments, lock_in_order, lock_segment_rows,
    lock_segments_shared, mark_deleted,
};
use crate::txn::{Coordinator, Interrupt, StatementTx, TxBlock};
use crate::types::{Cell, CellColumn, PgType, TableDef, rows_to_batch};
use crate::worker::Remote;

type PreparedRows = (Vec<ArrayRef>, Vec<CellColumn>, Vec<Vec<usize>>);

/// How long a statement of its own writing on several leaves waits for a lock before it starts
/// over in partition order (execute_per_partition).
const UNORDERED_WAIT: Duration = Duration::from_millis(200);

/// What of the rows an UPDATE or DELETE the aggregator evaluates (D36) goes to the leaves at a
/// time: about this many bytes of them (server::general_dml).
pub(crate) const APPLY_PART: usize = 16 << 20;

/// How a run of `execute_per_partition` takes its locks.
#[derive(Clone, Copy)]
enum Run {
    /// On one leaf, or in a block: as its statements come.
    Alone,
    /// On several leaves, each wait cut short at the duration: lock_not_available ends the run.
    Unordered(Duration),
    /// On several leaves, the partitions locked in partition order first (D17).
    Ordered,
}

fn lock_not_available(e: &anyhow::Error) -> bool {
    e.chain()
        .filter_map(|c| c.downcast_ref::<tokio_postgres::Error>())
        .any(|e| e.code() == Some(&tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE))
}

/// A generated column's expression as DataFusion planned it, or why it could not (D66).
type Generation = std::result::Result<Arc<dyn PhysicalExpr>, String>;

#[derive(Clone)]
pub struct DistributedTable {
    pub(crate) def: Arc<TableDef>,
    pub(crate) schema: SchemaRef,
    pub(crate) cluster: Arc<Cluster>,
    pub(crate) storage: Arc<Storage>,
    coordinator: Arc<Coordinator>,
    /// What plans a column's domain's DEFAULT, read when an INSERT leaves the column out: ALTER
    /// DOMAIN … SET DEFAULT changes it without a new incarnation of the table.
    ctx: SessionContext,
    /// Planned DEFAULTs by column, which DataFusion puts where an INSERT leaves a column out.
    defaults: HashMap<String, Expr>,
    /// Generated columns by place, planned over the table's schema: what RETURNING gives for
    /// the segment rows an UPDATE writes again, which the heap computes on its own (D66). `Err`:
    /// DataFusion cannot plan the expression Postgres printed.
    generated: Vec<(usize, Generation)>,
    ids: Arc<Ids>,
    /// Scans of a reference table so far, which pick its copies in turn (read_partitions).
    reads: Arc<AtomicUsize>,
    /// Rows written to a keyless table so far, which go to the partitions in turn.
    spread: Arc<AtomicUsize>,
    /// The views (name, incarnation) a query reads this table through, which its scans check
    /// on the leaves along with the table (D63).
    pub(crate) views: Vec<(String, i64)>,
}

impl fmt::Debug for DistributedTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DistributedTable")
            .field("table", &self.def.name)
            .finish()
    }
}

impl DistributedTable {
    pub fn new(
        ctx: &SessionContext,
        def: TableDef,
        cluster: Arc<Cluster>,
        storage: Arc<Storage>,
        coordinator: Arc<Coordinator>,
        ids: Arc<Ids>,
    ) -> anyhow::Result<Self> {
        let mut defaults = HashMap::new();
        for c in &def.columns {
            if let Some(sql) = &c.default {
                let expr = default_expr(ctx, sql)
                    .with_context(|| format!("DEFAULT {sql} of {}.{}", def.name, c.name))?;
                defaults.insert(c.name.clone(), expr);
            }
        }
        let schema = def.arrow_schema();
        let df_schema = DFSchema::try_from(schema.as_ref().clone())?;
        let generated = def
            .columns
            .iter()
            .enumerate()
            .filter_map(|(i, c)| Some((i, c.generated.as_ref()?)))
            .map(|(i, sql)| {
                let planned = ctx
                    .parse_sql_expr(sql, &df_schema)
                    .and_then(|e| ctx.create_physical_expr(e, &df_schema))
                    .map_err(|e| format!("{sql}: {e}"));
                (i, planned)
            })
            .collect();
        Ok(Self {
            def: Arc::new(def),
            schema,
            cluster,
            storage,
            coordinator,
            ctx: ctx.clone(),
            defaults,
            generated,
            ids,
            reads: Arc::default(),
            spread: Arc::default(),
            views: Vec::new(),
        })
    }

    /// This table as view `name`'s query reads it.
    pub fn through_view(&self, name: &str, incarnation: i64) -> Self {
        let mut table = self.clone();
        table.views.push((name.to_owned(), incarnation));
        table
    }

    /// The scan filters as a predicate over segment bounds, or `None` when no filter can rule
    /// out a segment.
    pub(crate) fn segment_predicate(
        &self,
        state: &dyn Session,
        filters: &[Expr],
    ) -> Result<Option<PruningPredicate>> {
        segment_predicate(state, &self.schema, filters)
    }

    /// What an UPDATE (`assignments` given) or DELETE does to segment rows; `None` for rowstore
    /// tables, which have no segments.
    fn segment_dml(
        &self,
        state: &dyn Session,
        filters: &[Expr],
        assignments: Option<&[(String, Expr)]>,
    ) -> Result<Option<SegmentDml>> {
        if !self.def.columnstore {
            return Ok(None);
        }
        let df_schema = DFSchema::try_from(self.schema.as_ref().clone())?;
        let compile = |expr: &Expr| state.create_physical_expr(unqualified(expr)?, &df_schema);
        // Unlike in a scan, every filter must compile: dropping one would change more rows.
        let filter = conjunction(filters.iter().map(compile).collect::<Result<Vec<_>>>()?);
        let new_values = match assignments {
            None => None,
            Some(assignments) => Some(
                self.def
                    .columns
                    .iter()
                    .map(
                        |c| match assignments.iter().find(|(name, _)| *name == c.name) {
                            Some((_, value)) => compile(value),
                            None => compile(&Expr::Column(DfColumn::new_unqualified(&c.name))),
                        },
                    )
                    .collect::<Result<Vec<_>>>()?,
            ),
        };
        Ok(Some(SegmentDml {
            filter,
            predicate: self.segment_predicate(state, filters)?,
            new_values,
            memory: StreamMemory::of(state.config()).map_err(external)?,
            enums: crate::roles::current().types.clone(),
        }))
    }

    /// Applies an UPDATE or DELETE the aggregator evaluated (server::general_dml, D36), its rows in
    /// `parts`. Each holds every column of each row to change, in table order, then for UPDATE the
    /// new value of each column of `set`, which is empty for DELETE. The leaves find the rows by
    /// all their columns: rows alike in every column change alike, as they would in Postgres.
    /// One part goes to the leaves with the statement that applies it (`apply`). More go to a
    /// table on each leaf part by part, and one statement per partition applies them all
    /// (`apply_staged`): one per part would change again a row an earlier part had changed into
    /// one a later part finds.
    pub async fn apply_parts(
        &self,
        state: &dyn Session,
        set: &[usize],
        mut parts: BoxStream<'_, anyhow::Result<RecordBatch>>,
    ) -> anyhow::Result<u64> {
        let Some(first) = parts.try_next().await? else {
            return Ok(0);
        };
        let Some(second) = parts.try_next().await? else {
            return self.apply(state, &first, set).await;
        };
        let parts = stream::iter([Ok(first), Ok(second)]).chain(parts);
        self.apply_staged(state, set, parts).await
    }

    /// `rows` as the leaves are sent them: every column of the table, cast to its type, then the
    /// new value of each column of `set`; those as cells; and the rows each partition holds.
    fn prepared(
        &self,
        state: &dyn Session,
        map: &PartitionMap,
        rows: &RecordBatch,
        set: &[usize],
    ) -> anyhow::Result<PreparedRows> {
        let n = self.def.columns.len();
        anyhow::ensure!(
            rows.num_columns() == n + set.len(),
            "{} columns to apply to {n} columns and {} new values",
            rows.num_columns(),
            set.len()
        );
        let mut columns = Vec::with_capacity(rows.num_columns());
        for (i, field) in self.schema.fields().iter().enumerate() {
            columns.push(cast(rows.column(i), field.data_type())?);
        }
        let cx = crate::datetime::Context::of(state.config().options());
        for (k, &i) in set.iter().enumerate() {
            columns.push(new_value(
                rows.column(n + k),
                rows.schema().field(n + k),
                self.def.columns[i].ty,
                &cx,
            )?);
        }
        let types = self
            .def
            .columns
            .iter()
            .map(|c| c.ty)
            .chain(set.iter().map(|&i| self.def.columns[i].ty));
        let cells = columns
            .iter()
            .zip(types)
            .map(|(array, ty)| transported_column(ty, array))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let targets = self.route(map, &columns[..n], rows.num_rows())?;
        Ok((columns, cells, targets))
    }

    /// `apply_parts` of one part.
    async fn apply(
        &self,
        state: &dyn Session,
        rows: &RecordBatch,
        set: &[usize],
    ) -> anyhow::Result<u64> {
        let n = self.def.columns.len();
        let map = self.cluster.map();
        let (columns, cells, targets) = self.prepared(state, &map, rows, set)?;
        let partitions: Vec<usize> = (0..targets.len())
            .filter(|&p| !targets[p].is_empty())
            .collect();
        if partitions.is_empty() {
            return Ok(0);
        }
        let segments = self.segment_set(state, &columns[..n], &columns[n..], set)?;
        info!(table = %self.def.name, ?partitions, rows = rows.num_rows(), "apply");
        let block = state.config().get_extension::<TxBlock>();
        let interrupt = state.config().get_extension::<Interrupt>();
        let returned = state.config().get_extension::<Returned>();
        let clause = match returned {
            Some(_) => returning::clause(&self.def.columns, Some("t")),
            None => String::new(),
        };
        let (cells, targets, clause) = (&cells, &targets, &clause);
        let source = self.unnested(set);
        self.execute_per_partition(
            &map,
            block.as_deref(),
            interrupt.as_deref(),
            returned.as_deref(),
            &partitions,
            |p| {
                let params = cells
                    .iter()
                    .map(|c| targets[p].iter().map(|&r| c.get(r)).collect())
                    .collect::<anyhow::Result<Vec<Vec<Cell>>>>()?;
                Ok((
                    format!("{}{clause}", self.apply_sql(p, set, &source)),
                    params,
                ))
            },
            segments.as_ref().map(Segments::Dml),
        )
        .await
    }

    /// `apply_parts` of more than one part. Each part goes, as it comes, to a table of the
    /// statement's on each leaf it has rows for, in the leaf transaction the statement writes in;
    /// the aggregator keeps none. After the last, each partition's rows change by one statement
    /// that reads that table, in partition order on several leaves (D17): the statement cannot
    /// start over once its parts are gone. Of a columnstore table, each row's every column and
    /// new values also go as Arrow rows (`StagedRows`), which the segments are compared with
    /// part by part, as `apply`'s are with its one.
    async fn apply_staged(
        &self,
        state: &dyn Session,
        set: &[usize],
        mut parts: impl futures::Stream<Item = anyhow::Result<RecordBatch>> + Unpin,
    ) -> anyhow::Result<u64> {
        let n = self.def.columns.len();
        let block = state.config().get_extension::<TxBlock>();
        let block = block.as_deref();
        let interrupt = state.config().get_extension::<Interrupt>();
        let interrupt = interrupt.as_deref();
        let returned = state.config().get_extension::<Returned>();
        let map = self.cluster.map();
        let tag = self.coordinator.tag();
        let guard = &self.cluster.guard(&self.def, &map);
        // A statement's own; unlogged, as nothing of it outlives the transaction. Not a
        // temporary table: PREPARE TRANSACTION refuses a transaction that used one.
        let relation = format!("strata.\"apply_{}_{}\"", tag.aggregator, tag.seq);
        let columns = &self.def.columns;
        let types: Vec<PgType> = (columns.iter().map(|c| c.ty))
            .chain(set.iter().map(|&i| columns[i].ty))
            .map(transported)
            .collect();
        let mut definition: Vec<String> = vec!["part int4".to_owned()];
        definition.extend(types.iter().enumerate().map(|(k, ty)| match k < n {
            true => format!("k{k} {}", ty.name()),
            false => format!("n{} {}", k - n, ty.name()),
        }));
        let mut arrays: Vec<String> = (types.iter().enumerate())
            .map(|(k, ty)| format!("${}::{}[]", k + 2, ty.name()))
            .collect();
        if self.def.columnstore {
            definition.extend(["kr bytea".to_owned(), "nr bytea".to_owned()]);
            arrays.extend((0..2).map(|k| format!("${}::bytea[]", types.len() + k + 2)));
        }
        let create = format!(
            "CREATE UNLOGGED TABLE {relation} ({})",
            definition.join(", ")
        );
        let insert = format!(
            "INSERT INTO {relation} SELECT $1::int4, * FROM unnest({})",
            arrays.join(", ")
        );
        let mut txs: BTreeMap<usize, StatementTx> = BTreeMap::new();
        let mut touched: BTreeSet<usize> = BTreeSet::new();
        let mut staged: Option<StagedRows> = None;
        let (mut rows, mut bytes) = (0, 0);
        while let Some(part) = parts.try_next().await? {
            let (values, cells, targets) = self.prepared(state, &map, &part, set)?;
            let partitions: Vec<usize> = (0..targets.len())
                .filter(|&p| !targets[p].is_empty())
                .collect();
            rows += part.num_rows();
            bytes += part.get_array_memory_size();
            let mut cells = cells;
            if self.def.columnstore {
                let staged = match &mut staged {
                    Some(staged) => staged,
                    None => staged.insert(StagedRows::new(&values[..n], &values[n..])?),
                };
                cells.extend(staged.encode(&values[..n], &values[n..])?);
            }
            let groups = map.group_by_leaf(partitions.iter().copied());
            let (create, touched_before) = (&create, &touched);
            let reached = groups
                .iter()
                .filter(|(leaf, _)| !txs.contains_key(leaf))
                .map(|(leaf, parts)| async move {
                    let pool = &self.cluster.leaves[*leaf].pool;
                    let begun = async {
                        let tx = StatementTx::begin(block, *leaf, pool, tag, guard, parts).await?;
                        if let Some(interrupt) = interrupt {
                            interrupt.track(pool, tx.client());
                        }
                        tx.client().batch_execute(create).await?;
                        anyhow::Ok(tx)
                    };
                    anyhow::Ok((*leaf, begun.await.map_err(|e| pool.blame(e))?))
                });
            let reached: Vec<_> = try_join_all(reached).await?;
            // A leaf reached before was guarded for the partitions of earlier parts only.
            try_join_all(groups.iter().filter_map(|(leaf, parts)| {
                let tx = txs.get(leaf)?;
                let new: Vec<usize> = (parts.iter().copied())
                    .filter(|p| !touched_before.contains(p))
                    .collect();
                let pool = &self.cluster.leaves[*leaf].pool;
                Some(async move {
                    if !new.is_empty() {
                        tx.guard(guard, &new).await.map_err(|e| pool.blame(e))?;
                    }
                    anyhow::Ok(())
                })
            }))
            .await?;
            txs.extend(reached);
            let (cells, targets, insert, txs) = (&cells, &targets, &insert, &txs);
            try_join_all(groups.iter().map(|(leaf, parts)| async move {
                let pool = &self.cluster.leaves[*leaf].pool;
                let staged = async {
                    for &p in parts {
                        let values = cells
                            .iter()
                            .map(|c| targets[p].iter().map(|&r| c.get(r)).collect())
                            .collect::<anyhow::Result<Vec<Vec<Cell>>>>()?;
                        let part = p as i32;
                        let params: Vec<&(dyn ToSql + Sync)> = std::iter::once(&part as _)
                            .chain(values.iter().map(|v| v as &(dyn ToSql + Sync)))
                            .collect();
                        txs[leaf].client().execute(insert.as_str(), &params).await?;
                    }
                    anyhow::Ok(())
                };
                staged.await.map_err(|e| pool.blame(e))
            }))
            .await?;
            touched.extend(partitions);
        }
        if touched.is_empty() {
            return Ok(0);
        }
        let partitions: Vec<usize> = touched.into_iter().collect();
        info!(table = %self.def.name, ?partitions, rows, staged = true, "apply");
        let groups = map.group_by_leaf(partitions.iter().copied());
        let txs: Vec<StatementTx> = groups
            .iter()
            .map(|(leaf, _)| txs.remove(leaf).context("a leaf with no transaction"))
            .collect::<anyhow::Result<_>>()?;
        let run = match block.is_none() && groups.len() > 1 {
            true => Run::Ordered,
            false => Run::Alone,
        };
        let clause = match returned {
            Some(_) => returning::clause(&self.def.columns, Some("t")),
            None => String::new(),
        };
        // The leaves read back their segment rows at once: a part among them all.
        let fetch = (rows * APPLY_PART / bytes.max(1) / groups.len()).max(1);
        let segments = staged.map(|rows| StagedSegments {
            state,
            set,
            relation: relation.clone(),
            rows,
            fetch,
        });
        let sql_for = |p: usize| {
            let source = format!("(SELECT * FROM {relation} WHERE part = {p}) AS v");
            Ok((
                format!("{}{clause}", self.apply_sql(p, set, &source)),
                Vec::new(),
            ))
        };
        let drop = format!("DROP TABLE {relation}");
        self.run_in(
            txs,
            block,
            interrupt,
            returned.as_deref(),
            &groups,
            run,
            &sql_for,
            segments.as_ref().map(Segments::Staged),
            Some(&drop),
        )
        .await
    }

    /// The rows of `columns` (every column, in table order) each partition holds: those whose
    /// shard key hashes to it, or all of them in each partition of a reference table, and of a
    /// keyless one, whose rows may be in any.
    fn route(
        &self,
        map: &PartitionMap,
        columns: &[ArrayRef],
        rows: usize,
    ) -> anyhow::Result<Vec<Vec<usize>>> {
        let partitions = map.len();
        if self.def.reference() || self.def.keyless {
            return Ok(vec![(0..rows).collect(); partitions]);
        }
        let shard: Vec<(&ArrayRef, PgType)> = self
            .def
            .shard_indices()
            .iter()
            .map(|&i| (&columns[i], self.def.columns[i].ty))
            .collect();
        let mut targets = vec![Vec::new(); partitions];
        let mut key = Vec::with_capacity(shard.len());
        for r in 0..rows {
            key.clear();
            for (column, ty) in &shard {
                key.push(shard_value_at(column, r, *ty).context("a NULL shard key")?);
            }
            targets[map.route(&key)].push(r);
        }
        Ok(targets)
    }

    /// `apply`'s source of the rows to change: the unnest of one array per column.
    fn unnested(&self, set: &[usize]) -> String {
        let columns = &self.def.columns;
        let arrays: Vec<String> = columns
            .iter()
            .map(|c| c.ty)
            .chain(set.iter().map(|&i| columns[i].ty))
            .enumerate()
            .map(|(k, ty)| format!("${}::{}[]", k + 1, transported(ty).name()))
            .collect();
        let names: Vec<String> = (0..columns.len())
            .map(|i| format!("k{i}"))
            .chain((0..set.len()).map(|k| format!("n{k}")))
            .collect();
        format!("unnest({}) AS v({})", arrays.join(", "), names.join(", "))
    }

    /// The statement for partition `p` of `apply` and `apply_staged`: it changes the rows equal
    /// in every column to a row of `source`, `v`, whose columns are k0… (the table's) and n0…
    /// (the new values). NOT NULL columns compare with `=`, which an index can serve.
    fn apply_sql(&self, p: usize, set: &[usize], source: &str) -> String {
        let columns = &self.def.columns;
        let on: Vec<String> = columns
            .iter()
            .enumerate()
            .map(|(i, c)| {
                let op = if c.not_null {
                    "="
                } else {
                    "IS NOT DISTINCT FROM"
                };
                // json, jsonpath and xml, and their arrays, have no equality: their text has.
                match c.ty {
                    PgType::Json
                    | PgType::Jsonpath
                    | PgType::Xml
                    | PgType::Array(
                        crate::types::Element::Json
                        | crate::types::Element::Jsonpath
                        | crate::types::Element::Xml,
                        _,
                    ) => format!("t.{}::text {op} v.k{i}", quote_ident(&c.name)),
                    // point and polygon have no `=`, box's and circle's compare areas, path's
                    // numbers of points: both sides as the leaf writes them, by one output
                    // function.
                    PgType::Geo(_) | PgType::Array(crate::types::Element::Geo(_), _) => format!(
                        "t.{}::text {op} ({})::text",
                        quote_ident(&c.name),
                        received(format!("v.k{i}"), c.ty, p)
                    ),
                    // An enum[]'s keys: an array of its domain has no equality with text[].
                    ty @ PgType::Array(crate::types::Element::Enum { .. }, _) => format!(
                        "t.{}::text[] {op} {}",
                        quote_ident(&c.name),
                        received(format!("v.k{i}"), ty, p)
                    ),
                    // A record's `=` is its attributes', which json and the geometric types
                    // have none of: both sides as the leaf writes them.
                    ty @ PgType::Composite { .. } => format!(
                        "t.{}::text {op} ({})::text",
                        quote_ident(&c.name),
                        received(format!("v.k{i}"), ty, p)
                    ),
                    ty => format!(
                        "t.{} {op} {}",
                        quote_ident(&c.name),
                        received(format!("v.k{i}"), ty, p)
                    ),
                }
            })
            .collect();
        let relation = qualified(p, &self.def.name);
        let on = on.join(" AND ");
        if set.is_empty() {
            return format!("DELETE FROM {relation} AS t USING {source} WHERE {on}");
        }
        let assignments: Vec<String> = set
            .iter()
            .enumerate()
            .map(|(k, &i)| {
                format!(
                    "{} = {}",
                    quote_ident(&columns[i].name),
                    received(format!("v.n{k}"), columns[i].ty, p)
                )
            })
            .collect();
        format!(
            "UPDATE {relation} AS t SET {} FROM {source} WHERE {on}",
            assignments.join(", ")
        )
    }

    /// `apply`'s segment side (D11): a row changes when it equals a row of `keys` in every column,
    /// and takes that row's `new` values. Every segment is a candidate: no statistics rule any out.
    fn segment_set(
        &self,
        state: &dyn Session,
        keys: &[ArrayRef],
        new: &[ArrayRef],
        set: &[usize],
    ) -> anyhow::Result<Option<SegmentDml>> {
        if !self.def.columnstore {
            return Ok(None);
        }
        let rows = Arc::new(KeyRows::new(keys)?);
        let types: Vec<DataType> = keys.iter().map(|k| k.data_type().clone()).collect();
        let df_schema = DFSchema::try_from(self.schema.as_ref().clone())?;
        let column = |c: &crate::types::Column| Expr::Column(DfColumn::new_unqualified(&c.name));
        let args: Vec<Expr> = self.def.columns.iter().map(column).collect();
        let compile = |udf: ScalarUDF| {
            let call = Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(udf), args.clone()));
            state.create_physical_expr(call, &df_schema)
        };
        let found = rows.clone();
        let filter = compile(create_udf(
            "strata_row_in",
            types.clone(),
            DataType::Boolean,
            Volatility::Immutable,
            Arc::new(move |columns: &[ColumnarValue]| {
                let found: BooleanArray = found
                    .find(columns)?
                    .into_iter()
                    .map(|i| Some(i.is_some()))
                    .collect();
                Ok(ColumnarValue::Array(Arc::new(found)))
            }),
        ))?;
        let new_values = match set {
            [] => None,
            _ => Some(
                self.def
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(i, c)| match set.iter().position(|&s| s == i) {
                        None => state.create_physical_expr(column(c), &df_schema),
                        Some(k) => {
                            let (found, values) = (rows.clone(), new[k].clone());
                            compile(create_udf(
                                &format!("strata_row_value_{k}"),
                                types.clone(),
                                values.data_type().clone(),
                                Volatility::Immutable,
                                Arc::new(move |columns: &[ColumnarValue]| {
                                    let at: UInt32Array = found
                                        .find(columns)?
                                        .into_iter()
                                        .map(|i| i.map(|i| i as u32))
                                        .collect();
                                    Ok(ColumnarValue::Array(take(&values, &at, None)?))
                                }),
                            ))
                        }
                    })
                    .collect::<Result<Vec<_>>>()?,
            ),
        };
        Ok(Some(SegmentDml {
            filter,
            predicate: None,
            new_values,
            memory: StreamMemory::of(state.config()).map_err(external)?,
            enums: crate::roles::current().types.clone(),
        }))
    }

    /// The segments of a partition whose statistics leave rows the statement may change.
    async fn candidates(
        &self,
        tx: &Client,
        partition: usize,
        predicate: Option<&PruningPredicate>,
    ) -> anyhow::Result<Vec<Segment>> {
        let segments = list_segments(tx, &self.def.name, partition).await?;
        let keep = match predicate {
            Some(predicate) => keep(predicate, &self.schema, &self.def.attnums(), &segments)?,
            None => vec![true; segments.len()],
        };
        Ok(segments
            .into_iter()
            .zip(keep)
            .filter_map(|(s, keep)| keep.then_some(s))
            .collect())
    }

    /// Applies an UPDATE or DELETE to the segment rows of one partition. Matched rows are marked
    /// in their segment's deletion vector; for UPDATE their new versions become hot rows. Runs
    /// in one leaf transaction, so readers see the old rows or the new ones, never both. Other
    /// UPDATEs and DELETEs share the partition's segment lock; a deletion vector's row lock keeps
    /// them from writing the same one from what each read before the other's commit.
    async fn rewrite_segments(
        &self,
        tx: &Client,
        partition: usize,
        dml: &SegmentDml,
        returned: Option<&Returned>,
    ) -> anyhow::Result<u64> {
        let segments = self
            .candidates(tx, partition, dml.predicate.as_ref())
            .await?;
        let all: Vec<_> = self.def.columns.iter().collect();
        let mut affected = 0;
        let mut moved = Vec::new();
        let mut keys = None;
        for segment in &segments {
            let rows = segment.rows as usize;
            let mut held = dml.memory.wait(segment.bytes as usize).await?;
            let (bytes, _) = self.storage.get(&segment.path).await?;
            // Deleted rows are read too: deletion vector positions are positions in the file.
            let batches = decode(
                bytes,
                &self.schema,
                &all,
                rows,
                Vec::new(),
                rows.max(1),
                None,
            )?;
            let batch =
                concat_batches(&self.schema, &batches.collect::<anyhow::Result<Vec<_>>>()?)?;
            let batch = crate::enums::labeled(batch, &dml.enums)?;
            let decoded = batch.get_array_memory_size();
            anyhow::ensure!(
                dml.memory.try_add(&mut held, decoded),
                dml.memory.exhausted(&format!(
                    "segment {} of partition {partition}, {} MB decoded for an UPDATE or DELETE",
                    segment.id,
                    decoded >> 20
                ))
            );
            let matched = dml.filter.evaluate(&batch)?.into_array(rows)?;
            let matched = matched.as_boolean();
            let mut deleted = segment.deleted.clone();
            let mut changed = vec![false; rows];
            for (row, changed) in changed.iter_mut().enumerate() {
                // NULL does not match, as in a SQL WHERE.
                if matched.is_valid(row) && matched.value(row) && !is_deleted(&deleted, row) {
                    mark_deleted(&mut deleted, rows, row);
                    *changed = true;
                }
            }
            let count = changed.iter().filter(|&&c| c).count();
            if count == 0 {
                continue;
            }
            tx.execute(
                "UPDATE strata.segments SET deleted = $1 \
                 WHERE table_name = $2 AND partition = $3 AND id = $4",
                &[&deleted, &self.def.name, &(partition as i32), &segment.id],
            )
            .await?;
            affected += count as u64;
            let old = filter_record_batch(&batch, &BooleanArray::from(changed))?;
            // Before an UPDATE's new versions are written: one keeping its key must not meet the
            // key of its old version.
            self.forget_keys(tx, partition, &old, &mut keys).await?;
            match &dml.new_values {
                Some(new_values) => {
                    let new = self.updated(&old, new_values)?;
                    if let Some(returned) = returned {
                        returned.push(self.regenerated(&new)?);
                    }
                    moved.push(new);
                }
                None => {
                    if let Some(returned) = returned {
                        returned.push(old);
                    }
                }
            }
        }
        if !moved.is_empty() {
            let copied = copyable(&self.def);
            let cells = moved
                .iter()
                .map(|b| cell_columns(&self.def, b, !copied))
                .collect::<anyhow::Result<Vec<_>>>()?;
            let rows: Vec<(usize, usize)> = moved
                .iter()
                .enumerate()
                .flat_map(|(b, batch)| (0..batch.num_rows()).map(move |r| (b, r)))
                .collect();
            match copied {
                true => copy_in(tx, partition, &self.def, &cells, &rows).await?,
                false => {
                    insert_in(tx, partition, &self.def, &cells, &rows, None, false).await?;
                }
            }
        }
        Ok(affected)
    }

    /// `rewrite_segments` of the rows `apply_staged` keeps for `partition`, read back part by
    /// part: a segment row one part marked deleted is not one a later part changes again.
    async fn rewrite_staged(
        &self,
        tx: &Client,
        partition: usize,
        staged: &StagedSegments<'_>,
        returned: Option<&Returned>,
    ) -> anyhow::Result<u64> {
        let cursor = format!("strata_apply_{partition}");
        tx.batch_execute(&format!(
            "DECLARE {cursor} NO SCROLL CURSOR FOR SELECT kr, nr FROM {} WHERE part = {partition}",
            staged.relation
        ))
        .await?;
        let fetch = format!("FETCH {} FROM {cursor}", staged.fetch);
        let mut affected = 0;
        loop {
            let rows = tx.query(fetch.as_str(), &[]).await?;
            if rows.is_empty() {
                break;
            }
            let (keys, new) = staged.rows.decode(&rows)?;
            drop(rows);
            let dml = (self.segment_set(staged.state, &keys, &new, staged.set)?)
                .context("the segments of a rowstore table")?;
            affected += self.rewrite_segments(tx, partition, &dml, returned).await?;
        }
        tx.batch_execute(&format!("CLOSE {cursor}")).await?;
        Ok(affected)
    }

    /// Deletes the keys of `rows`, segment rows just marked deleted, from the table's key tables
    /// (D8): the heap's triggers keep the keys of hot rows only. `tables` is read from the leaf
    /// the first time.
    async fn forget_keys(
        &self,
        tx: &Client,
        partition: usize,
        rows: &RecordBatch,
        tables: &mut Option<Vec<(String, Vec<String>)>>,
    ) -> anyhow::Result<()> {
        let tables = match tables {
            Some(tables) => tables,
            None => tables.insert(key_tables(tx, partition, &self.def.name).await?),
        };
        for (table, columns) in tables.iter() {
            let indices = columns
                .iter()
                .map(|c| {
                    self.def
                        .columns
                        .iter()
                        .position(|d| d.name == *c)
                        .with_context(|| format!("key table {table}: no column {c}"))
                })
                .collect::<anyhow::Result<Vec<usize>>>()?;
            // Keys holding NULL were never kept.
            let kept: Vec<usize> = (0..rows.num_rows())
                .filter(|&r| indices.iter().all(|&i| rows.column(i).is_valid(r)))
                .collect();
            if kept.is_empty() {
                continue;
            }
            let cells = indices
                .iter()
                .map(|&i| CellColumn::from_array(self.def.columns[i].ty, rows.column(i)))
                .collect::<anyhow::Result<Vec<_>>>()?;
            let values = cells
                .iter()
                .map(|c| kept.iter().map(|&r| c.get(r)).collect())
                .collect::<anyhow::Result<Vec<Vec<Cell>>>>()?;
            let params: Vec<&(dyn ToSql + Sync)> =
                values.iter().map(|v| v as &(dyn ToSql + Sync)).collect();
            let arrays: Vec<String> = indices
                .iter()
                .enumerate()
                .map(|(k, &i)| {
                    // An enum's keys as text, which its leaf domain compares with.
                    let ty = match self.def.columns[i].ty {
                        PgType::Enum { .. } => PgType::Text,
                        ty => ty,
                    };
                    format!("${}::{}[]", k + 1, ty.name())
                })
                .collect();
            let names: Vec<String> = (0..indices.len()).map(|k| format!("v{k}")).collect();
            let on: Vec<String> = columns
                .iter()
                .enumerate()
                .map(|(k, c)| format!("k.{} = v.v{k}", quote_ident(c)))
                .collect();
            let sql = format!(
                "DELETE FROM {}.{} k USING unnest({}) AS v({}) WHERE {}",
                quote_ident(&schema_name(partition)),
                quote_ident(table),
                arrays.join(", "),
                names.join(", "),
                on.join(" AND ")
            );
            tx.execute(sql.as_str(), &params).await?;
        }
        Ok(())
    }

    /// The updated version of `old`: every column evaluated from its new-value expression.
    fn updated(
        &self,
        old: &RecordBatch,
        new_values: &[Arc<dyn PhysicalExpr>],
    ) -> anyhow::Result<RecordBatch> {
        let columns = new_values
            .iter()
            .zip(self.schema.fields())
            .map(|(expr, field)| {
                let value = expr.evaluate(old)?.into_array(old.num_rows())?;
                Ok(cast(&value, field.data_type())?)
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        // Checks NOT NULL columns, as the heap would.
        Ok(RecordBatch::try_new(self.schema.clone(), columns)?)
    }

    /// `batch` with its generated columns computed from the others.
    fn regenerated(&self, batch: &RecordBatch) -> anyhow::Result<RecordBatch> {
        if self.generated.is_empty() {
            return Ok(batch.clone());
        }
        let mut columns = batch.columns().to_vec();
        for (i, planned) in &self.generated {
            let expr = planned.as_ref().map_err(|e| {
                Refusal::unsupported(format!(
                    "RETURNING cannot compute generated column {} of rows in segments: {e}",
                    self.def.columns[*i].name
                ))
            })?;
            let value = expr.evaluate(batch)?.into_array(batch.num_rows())?;
            columns[*i] = cast(&value, self.schema.field(*i).data_type())?;
        }
        Ok(RecordBatch::try_new(self.schema.clone(), columns)?)
    }

    /// The partitions an UPDATE or DELETE with `filters` changes: those rows matching them can be
    /// in, and every one for a reference table, whose copies all change alike.
    pub(crate) fn target_partitions(&self, map: &PartitionMap, filters: &[Expr]) -> Vec<usize> {
        let all = map.len();
        // A keyless table's rows may be in any partition.
        if self.def.reference() || self.def.keyless {
            return (0..all).collect();
        }
        let key: Vec<(&str, PgType)> = self
            .def
            .shard_indices()
            .into_iter()
            .map(|i| (self.def.columns[i].name.as_str(), self.def.columns[i].ty))
            .collect();
        match prune(filters, &key, map) {
            Some(set) => set.into_iter().collect(),
            None => (0..all).collect(),
        }
    }

    /// The partitions a scan with `filters` reads: for a reference table one copy, a different one
    /// each time, so that its readers spread over the leaves.
    pub(crate) fn read_partitions(&self, map: &PartitionMap, filters: &[Expr]) -> Vec<usize> {
        if self.def.reference() {
            let next = self.reads.fetch_add(1, Ordering::Relaxed);
            return vec![next % map.len()];
        }
        self.target_partitions(map, filters)
    }

    /// The WHERE clause the leaves run an UPDATE's or DELETE's `filters` as (D5), once `filters`
    /// and `values`, an UPDATE's new values, mean on the leaves what they mean in DataFusion.
    /// Otherwise `NotOnLeaves`, and the server evaluates the statement in the aggregator (D36): a
    /// function or subquery the leaves lack, a jsonb value they compare as jsonb (D35), or in a
    /// reference table a volatile function, which each copy would evaluate differently.
    fn on_leaves(&self, filters: &[Expr], values: &[&Expr]) -> Result<String> {
        let exprs = || filters.iter().chain(values.iter().copied());
        let reason = if let Some(e) = exprs().find(|e| reads_aggregator_only(&self.def, e)) {
            Some(format!(
                "{e} reads a {} column",
                aggregator_only_type(&self.def, e)
            ))
        } else if let Some(e) = exprs().find(|e| crate::enums::calls_io(e)) {
            Some(format!(
                "{e} calls an enum's input or output, which the leaves lack"
            ))
        } else if let Some(e) = values.iter().find(|e| crate::pgtypes::reads_array_text(e)) {
            Some(format!(
                "{e} reads an array's text, which the leaves' array_in reads differently"
            ))
        } else if self.def.reference()
            && let Some(e) = exprs().find(|e| e.is_volatile())
        {
            Some(format!(
                "{e} may differ in each copy of reference table {}",
                self.def.name
            ))
        } else {
            None
        };
        if let Some(reason) = reason {
            return Err(external(NotOnLeaves(reason)));
        }
        exact_where(filters).map_err(|e| external(NotOnLeaves(e.to_string())))
    }

    /// Runs one statement per partition with one transaction per leaf; returns rows affected.
    /// For columnstore tables, `segments` applies the same change to segment rows. With
    /// `returned`, each statement returns the rows it wrote (`returning::clause`), which go there.
    #[allow(clippy::too_many_arguments)]
    async fn execute_per_partition<'c>(
        &self,
        map: &PartitionMap,
        block: Option<&TxBlock>,
        interrupt: Option<&Interrupt>,
        returned: Option<&Returned>,
        partitions: &[usize],
        sql_for: impl Fn(usize) -> anyhow::Result<LeafStatement<'c>> + Sync,
        segments: Option<Segments<'_>>,
    ) -> anyhow::Result<u64> {
        let groups = map.group_by_leaf(partitions.iter().copied());
        // A statement of its own that writes on several leaves can deadlock with another across
        // them, a cycle no leaf sees. It first runs with every lock wait cut short: one that
        // writes other rows than the statements running never waits, and runs beside them. One
        // that waited runs again, its partitions locked first one at a time in partition order
        // (D17): two such statements then never hold rows on different leaves while each waits
        // for the other, so concurrent UPDATEs of the same rows queue up, as in Postgres, instead
        // of failing. The first run's waits being short, it cannot close a cycle with them for
        // long either. Deadlocks that involve transaction blocks are broken by deadlock.rs.
        let runs: &[Run] = match block.is_none() && groups.len() > 1 {
            true => &[Run::Unordered(UNORDERED_WAIT), Run::Ordered],
            false => &[Run::Alone],
        };
        for &run in runs {
            let txs = self
                .begin_per_leaf(map, block, interrupt, &groups, run)
                .await?;
            let done = self.run_in(
                txs, block, interrupt, returned, &groups, run, &sql_for, segments, None,
            );
            match done.await {
                Err(e) if matches!(run, Run::Unordered(_)) && lock_not_available(&e) => {
                    info!(table = %self.def.name, "write waited for a lock, again in partition order");
                }
                done => return done,
            }
        }
        unreachable!("the last run returns")
    }

    /// The transactions of a run of `execute_per_partition`: its own or the block's, one per leaf
    /// of `groups` (partitions by leaf).
    async fn begin_per_leaf<'b>(
        &self,
        map: &PartitionMap,
        block: Option<&'b TxBlock>,
        interrupt: Option<&Interrupt>,
        groups: &[(usize, Vec<usize>)],
        run: Run,
    ) -> anyhow::Result<Vec<StatementTx<'b>>> {
        let tag = self.coordinator.tag();
        let guard = &self.cluster.guard(&self.def, map);
        try_join_all(groups.iter().map(|(leaf, parts)| async move {
            let pool = &self.cluster.leaves[*leaf].pool;
            let tx = StatementTx::begin(block, *leaf, pool, tag, guard, parts)
                .await
                .map_err(|e| pool.blame(e))?;
            if let Some(interrupt) = interrupt {
                interrupt.track(pool, tx.client());
            }
            if let Run::Unordered(wait) = run {
                let sql = format!("SET LOCAL lock_timeout = {}", wait.as_millis());
                (tx.client().batch_execute(&sql).await).map_err(|e| pool.blame(e.into()))?;
            }
            anyhow::Ok(tx)
        }))
        .await
    }

    /// One run of `execute_per_partition` in `txs`, one per leaf of `groups`, then its commit;
    /// `last` runs in each before the commit.
    #[allow(clippy::too_many_arguments)]
    async fn run_in<'c>(
        &self,
        txs: Vec<StatementTx<'_>>,
        block: Option<&TxBlock>,
        interrupt: Option<&Interrupt>,
        returned: Option<&Returned>,
        groups: &[(usize, Vec<usize>)],
        run: Run,
        sql_for: &(impl Fn(usize) -> anyhow::Result<LeafStatement<'c>> + Sync),
        segments: Option<Segments<'_>>,
        last: Option<&str>,
    ) -> anyhow::Result<u64> {
        // Called while the statement is planned, in its own task (enums.rs).
        let enums = crate::roles::current().types.clone();
        if let Run::Ordered = run {
            let mut order: Vec<(usize, usize)> = groups
                .iter()
                .enumerate()
                .flat_map(|(i, (_, parts))| parts.iter().map(move |&p| (p, i)))
                .collect();
            order.sort_unstable();
            for (p, i) in order {
                let pool = &self.cluster.leaves[groups[i].0].pool;
                lock_in_order(txs[i].client(), &self.def.name, p)
                    .await
                    .map_err(|e| pool.blame(e))?;
            }
        }
        // What segment rows the run writes goes to `returned` once it commits: a run that
        // starts over must not leave its first rows there.
        let segment_rows = returned.map(|_| Returned::default());
        let segment_rows = segment_rows.as_ref();
        let per_leaf = groups
            .iter()
            .zip(txs)
            .map(|((leaf, parts), tx)| async move {
                let pool = &self.cluster.leaves[*leaf].pool;
                let written = async {
                    let mut affected = Vec::with_capacity(parts.len());
                    let mut wrote = Vec::new();
                    for &p in parts {
                        if let Some(segments) = segments {
                            lock_segments_shared(tx.client(), &self.def.name, p).await?;
                            // A statement of its own reads the heap with a snapshot of its own
                            // (READ COMMITTED). An UPDATE that moved a row of these segments into
                            // the heap must have committed by then: this statement would find the
                            // row neither in the heap, not yet visible, nor in its segment, marked
                            // once the lock is granted, and lose the row's update. A block's
                            // UPDATE of a deletion vector changed since its snapshot fails with
                            // 40001 instead (REPEATABLE READ).
                            if block.is_none() {
                                let ids: Vec<i64> = self
                                    .candidates(tx.client(), p, segments.predicate())
                                    .await?
                                    .iter()
                                    .map(|s| s.id)
                                    .collect();
                                lock_segment_rows(tx.client(), &self.def.name, p, &ids).await?;
                            }
                        }
                        // Hot rows first: an UPDATE moves segment rows into the heap, where a
                        // later UPDATE statement would change them a second time.
                        let (sql, params) = sql_for(p)?;
                        let params: Vec<&(dyn ToSql + Sync)> =
                            params.iter().map(|v| v as &(dyn ToSql + Sync)).collect();
                        let mut rows = match returned {
                            None => tx.client().execute(sql.as_str(), &params).await?,
                            Some(_) => {
                                let found = tx.client().query(sql.as_str(), &params).await?;
                                let types = returning::types(&self.def.columns);
                                wrote
                                    .push((p, rows_to_batch(self.schema.clone(), &types, &found)?));
                                found.len() as u64
                            }
                        };
                        rows += match segments {
                            None => 0,
                            Some(Segments::Dml(dml)) => {
                                (self.rewrite_segments(tx.client(), p, dml, segment_rows)).await?
                            }
                            Some(Segments::Staged(staged)) => {
                                (self.rewrite_staged(tx.client(), p, staged, segment_rows)).await?
                            }
                        };
                        affected.push(rows);
                    }
                    if let Some(last) = last {
                        tx.client().batch_execute(last).await?;
                    }
                    anyhow::Ok((tx, (affected, wrote)))
                };
                written.await.map_err(|e| pool.blame(e))
            });
        let (txs, results): (Vec<StatementTx>, Vec<(Vec<u64>, Written)>) =
            try_join_all(per_leaf).await?.into_iter().unzip();
        let (affected, wrote): (Vec<Vec<u64>>, Vec<Written>) = results.into_iter().unzip();
        let affected: Vec<u64> = affected.into_iter().flatten().collect();
        if let Some(returned) = returned {
            for batch in segment_rows.map(Returned::take).unwrap_or_default() {
                returned.push(batch);
            }
            push_written(
                returned,
                &self.def,
                wrote.into_iter().flatten().collect(),
                &enums,
            )?;
        }
        let rows = if self.def.reference() {
            // Each copy holds the same rows, so the statement changes as many in each. Other
            // counts mean the copies differ; committing would keep the difference.
            anyhow::ensure!(
                affected.windows(2).all(|w| w[0] == w[1]),
                "the copies of reference table {} differ: the statement changed {affected:?} rows \
                 in its partitions",
                self.def.name
            );
            affected.first().copied().unwrap_or(0)
        } else {
            affected.iter().sum()
        };
        let own = txs.into_iter().filter_map(StatementTx::into_own).collect();
        if let Some(interrupt) = interrupt {
            interrupt.commit_begins()?;
        }
        self.coordinator.commit(own).await?;
        Ok(rows)
    }

    /// The scan of each partition the `filters` leave: the hot rows the leaves return for
    /// `SELECT <projection> FROM <partition><clauses>`, and for a columnstore table the segment
    /// rows. `pushed` is what of `clauses` the log and EXPLAIN show. A worker that reads the
    /// segments (D50) applies `filters`, every one when `exact`, then returns the first `fetch`
    /// rows in `order`, as `clauses` has the leaves do.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn partition_scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        clauses: &str,
        pushed: String,
        exact: bool,
        order: &[SortExpr],
        fetch: Option<usize>,
        ann: Option<Ann>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let indices: Vec<usize> = match projection {
            Some(p) => p.clone(),
            None => (0..self.def.columns.len()).collect(),
        };
        let schema = Arc::new(self.schema.project(&indices)?);
        let types: Vec<PgType> = indices.iter().map(|&i| self.def.columns[i].ty).collect();
        let select = indices
            .iter()
            .map(|&i| leaf_column(&self.def.columns[i]))
            .collect::<Vec<_>>()
            .join(", ");
        let map = self.cluster.map();
        let partitions = self.read_partitions(&map, filters);
        if partitions.is_empty() {
            return Ok(Arc::new(EmptyExec::new(schema)));
        }
        let predicate = if self.def.columnstore {
            self.segment_predicate(state, filters)?
        } else {
            None
        };
        let remote = if self.def.columnstore && self.cluster.has_workers() {
            Remote::new(
                &self.def,
                &indices,
                filters,
                exact,
                order,
                fetch,
                None,
                ann.as_ref(),
            )
        } else {
            None
        };
        // Nothing is read here: PartitionScanExec reads when executed.
        Ok(Arc::new(PartitionScanExec::new(Scan {
            def: self.def.clone(),
            segments: Arc::new(SegmentScan {
                def: self.def.clone(),
                table_schema: self.schema.clone(),
                projection: indices,
                schema: schema.clone(),
                rows: None,
                predicate,
                ann,
                storage: self.storage.clone(),
            }),
            remote,
            schema,
            types,
            hot_sql: format!("SELECT {select} FROM {RELATION}{clauses}"),
            pushed,
            partial: false,
            partitions,
            map,
            snapshots: state.config().get_extension(),
            settings: state.config().get_extension(),
            cluster: self.cluster.clone(),
            joined: Vec::new(),
            views: self.views.clone(),
            join: None,
            enums: crate::roles::current().types.clone(),
        })))
    }

    fn sink(&self) -> ShardedSink {
        let nullable = (self.schema.fields().iter())
            .map(|f| f.as_ref().clone().with_nullable(true))
            .collect::<Vec<_>>();
        ShardedSink {
            def: self.def.clone(),
            table_schema: self.schema.clone(),
            schema: Arc::new(Schema::new_with_metadata(
                nullable,
                self.schema.metadata().clone(),
            )),
            cluster: self.cluster.clone(),
            coordinator: self.coordinator.clone(),
            ids: self.ids.clone(),
            spread: self.spread.clone(),
            upsert: None,
            returned: None,
            handed: None,
            enums: crate::roles::current().types.clone(),
        }
    }
}

/// `filters` as a predicate over the bounds of segments of a table of `schema`, or `None` when no
/// filter can rule out a segment. Also a worker's, for row groups (worker.rs).
pub(crate) fn segment_predicate(
    state: &dyn Session,
    schema: &SchemaRef,
    filters: &[Expr],
) -> Result<Option<PruningPredicate>> {
    let df_schema = DFSchema::try_from(schema.as_ref().clone())?;
    // A filter that does not compile is left out; the conjunction then only rules out fewer
    // segments.
    let mut exprs = Vec::new();
    for filter in filters {
        // Bounds of an enum column are keys: a filter compares them with its values' keys, and
        // one that reads the column otherwise cannot rule a segment out.
        let enumerated = filter.column_refs().iter().any(|c| {
            (schema.field_with_name(&c.name).ok())
                .is_some_and(|f| crate::enums::of_field(f).is_some())
        });
        if enumerated
            && crate::json::columns_off_leaf_operators(filter)
                .iter()
                .any(|c| {
                    (schema.field_with_name(&c.name).ok())
                        .is_some_and(|f| crate::enums::of_field(f).is_some())
                })
        {
            continue;
        }
        let filter = crate::enums::keyed(unqualified(filter)?)?;
        if let Ok(expr) = state.create_physical_expr(filter, &df_schema) {
            exprs.push(expr);
        }
    }
    if exprs.is_empty() {
        return Ok(None);
    }
    let predicate = PruningPredicate::try_new(conjunction(exprs), schema.clone())?;
    Ok((!predicate.always_true()).then_some(predicate))
}

/// A column's DEFAULT as DataFusion plans it, read as strata reads statements.
pub fn default_expr(ctx: &SessionContext, sql: &str) -> anyhow::Result<Expr> {
    let expr = Parser::new(&sqlparser::dialect::PostgreSqlDialect {})
        .try_with_sql(sql)?
        .parse_expr()?;
    let expr = ExprWithAlias { expr, alias: None };
    Ok(ctx
        .state()
        .create_logical_expr_from_sql_expr(expr, &DFSchema::empty())?)
}

#[async_trait]
impl TableProvider for DistributedTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn get_column_default(&self, column: &str) -> Option<&Expr> {
        if let Some(expr) = self.defaults.get(column) {
            return Some(expr);
        }
        // Without one of its own, a column of a domain takes the domain's (typdefault) as the
        // statement's types have it.
        let c = self.def.columns.iter().find(|c| c.name == column)?;
        let sql = crate::domains::current(c.domain?).ok()?.default?;
        crate::domains::default_expr(&self.ctx, &sql)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        // Inexact: DataFusion re-applies every filter, so pushdown can save work but never
        // change results, even when a filter cannot be translated for the leaves.
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let pushed: Vec<String> = filters
            .iter()
            .filter(|f| !reads_aggregator_only(&self.def, f))
            .filter_map(|f| to_pg_sql(f).ok())
            .collect();
        let where_clause = if pushed.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", pushed.join(" AND "))
        };
        // DataFusion only passes a limit when no filter is left above the scan.
        let limit_clause = limit.map(|n| format!(" LIMIT {n}")).unwrap_or_default();
        self.partition_scan(
            state,
            projection,
            filters,
            &format!("{where_clause}{limit_clause}"),
            where_clause,
            false,
            &[],
            limit,
            None,
        )
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if insert_op != InsertOp::Append {
            return Err(DataFusionError::NotImplemented(format!(
                "{insert_op:?} is not supported"
            )));
        }
        let mut sink = self.sink();
        if let Some(upsert) = state.config().get_extension::<Upsert>() {
            upsert
                .check(&self.def, state.scalar_functions())
                .map_err(external)?;
            sink.upsert = Some(upsert);
        }
        sink.returned = state.config().get_extension::<Returned>();
        sink.handed = state.config().get_extension::<crate::copy::Handed>();
        Ok(Arc::new(DataSinkExec::new(input, Arc::new(sink), None)))
    }

    // DataFusion's MemTable also deletes during planning; EXPLAIN DELETE is refused upstream.
    async fn delete_from(
        &self,
        state: &dyn Session,
        filters: Vec<Expr>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let where_clause = self.on_leaves(&filters, &[])?;
        let segments = self.segment_dml(state, &filters, None)?;
        let map = self.cluster.map();
        let partitions = self.target_partitions(&map, &filters);
        let table = &self.def.name;
        let template = format!("DELETE FROM pN.{}{where_clause}", quote_ident(table));
        if self.explained(state, &partitions, &template, segments.is_some()) {
            return count_exec(0);
        }
        info!(table = %self.def.name, ?partitions, "delete");
        let block = state.config().get_extension::<TxBlock>();
        let interrupt = state.config().get_extension::<Interrupt>();
        let returned = state.config().get_extension::<Returned>();
        let clause = match returned {
            Some(_) => returning::clause(&self.def.columns, None),
            None => String::new(),
        };
        let rows = self
            .execute_per_partition(
                &map,
                block.as_deref(),
                interrupt.as_deref(),
                returned.as_deref(),
                &partitions,
                |p| {
                    Ok((
                        format!("DELETE FROM {}{where_clause}{clause}", qualified(p, table)),
                        vec![],
                    ))
                },
                segments.as_ref().map(Segments::Dml),
            )
            .await
            .map_err(external)?;
        count_exec(rows)
    }

    async fn update(
        &self,
        state: &dyn Session,
        assignments: Vec<(String, Expr)>,
        filters: Vec<Expr>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // The leaves would refuse it for hot rows; a segment row's new version leaves it out.
        if let Some(c) = self
            .def
            .columns
            .iter()
            .find(|c| c.generated.is_some() && assignments.iter().any(|(a, _)| *a == c.name))
        {
            return Err(external(
                Refusal::new(
                    "428C9",
                    format!("column \"{}\" can only be updated to DEFAULT", c.name),
                )
                .detail(format!("Column \"{}\" is a generated column.", c.name)),
            ));
        }
        if let Some((column, _)) = assignments
            .iter()
            .find(|(c, _)| self.def.shard_key.contains(c))
        {
            return Err(external(Refusal::unsupported(format!(
                "cannot update shard key {column}: the row would belong to another partition"
            ))));
        }
        let values: Vec<&Expr> = assignments.iter().map(|(_, value)| value).collect();
        let where_clause = self.on_leaves(&filters, &values)?;
        let mut set = assignments
            .iter()
            .map(|(column, value)| {
                let sql = to_pg_sql(value).map_err(|e| external(NotOnLeaves(e.to_string())))?;
                // A float the leaf computes may be -0, which strata stores as 0 (normalize_f64),
                // as it does a value it writes: `-0 + 0` is 0.
                let float =
                    self.def.columns.iter().any(|c| {
                        c.name == *column && matches!(c.ty, PgType::Float4 | PgType::Float8)
                    });
                let computed = !matches!(value, Expr::Column(_) | Expr::Literal(..));
                let sql = match float && computed {
                    true => format!("{sql} + 0"),
                    false => sql,
                };
                Ok(format!("{} = {sql}", quote_ident(column)))
            })
            .collect::<Result<Vec<_>>>()?;
        if set.is_empty() {
            // Every assignment was an identity (`SET v = v`): still report matched rows.
            let first = self.def.shard_key.first();
            let key = quote_ident(first.unwrap_or(&self.def.columns[0].name));
            set.push(format!("{key} = {key}"));
        }
        let set = set.join(", ");
        let segments = self.segment_dml(state, &filters, Some(&assignments))?;
        let map = self.cluster.map();
        let partitions = self.target_partitions(&map, &filters);
        let table = &self.def.name;
        let template = format!("UPDATE pN.{} SET {set}{where_clause}", quote_ident(table));
        if self.explained(state, &partitions, &template, segments.is_some()) {
            return count_exec(0);
        }
        info!(table = %self.def.name, ?partitions, "update");
        let block = state.config().get_extension::<TxBlock>();
        let interrupt = state.config().get_extension::<Interrupt>();
        let returned = state.config().get_extension::<Returned>();
        let clause = match returned {
            Some(_) => returning::clause(&self.def.columns, None),
            None => String::new(),
        };
        let rows = self
            .execute_per_partition(
                &map,
                block.as_deref(),
                interrupt.as_deref(),
                returned.as_deref(),
                &partitions,
                |p| {
                    let sql = format!(
                        "UPDATE {} SET {set}{where_clause}{clause}",
                        qualified(p, table)
                    );
                    Ok((sql, vec![]))
                },
                segments.as_ref().map(Segments::Dml),
            )
            .await
            .map_err(external)?;
        count_exec(rows)
    }
}

/// EXPLAIN of an UPDATE or DELETE (server::explain_dml): the table providers record the statement
/// each partition would run, and run nothing.
#[derive(Debug, Default)]
pub struct ExplainDml(std::sync::Mutex<Vec<String>>);

impl ExplainDml {
    fn record(&self, line: String) {
        self.0.lock().expect("never poisoned").push(line);
    }

    pub fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().expect("never poisoned"))
    }
}

impl DistributedTable {
    /// With ExplainDml in the session, records what an UPDATE or DELETE of `partitions` would run,
    /// `sql` on each (`pN` its partition), and returns true: nothing is to run.
    fn explained(
        &self,
        state: &dyn Session,
        partitions: &[usize],
        sql: &str,
        segments: bool,
    ) -> bool {
        let Some(explain) = state.config().get_extension::<ExplainDml>() else {
            return false;
        };
        explain.record(format!("partitions {partitions:?}: {sql}"));
        if segments {
            explain.record(
                "segment rows matching the filters: marked in their deletion vector, an UPDATE's \
                 new versions written to the heap (design D11)"
                    .to_owned(),
            );
        }
        true
    }
}

/// The segment side of an UPDATE or DELETE (D11): one evaluated against every segment row, or
/// the rows `apply_staged` keeps on the leaves.
#[derive(Clone, Copy)]
enum Segments<'s> {
    Dml(&'s SegmentDml),
    Staged(&'s StagedSegments<'s>),
}

impl Segments<'_> {
    /// What rules out segments that cannot hold a row to change.
    fn predicate(&self) -> Option<&PruningPredicate> {
        match self {
            Segments::Dml(dml) => dml.predicate.as_ref(),
            Segments::Staged(_) => None,
        }
    }
}

/// The rows to change of a columnstore table, and their new values, as Arrow rows: what
/// `apply_staged` keeps of them on the leaves to compare segments with, as `apply` compares them
/// with its one part (`segment_set`). The bytes are the converters' own, read back by them.
struct StagedRows {
    keys: RowConverter,
    new: RowConverter,
    /// False for a DELETE.
    updates: bool,
}

impl StagedRows {
    fn new(keys: &[ArrayRef], new: &[ArrayRef]) -> anyhow::Result<Self> {
        let converter = |arrays: &[ArrayRef]| {
            RowConverter::new(
                (arrays.iter())
                    .map(|a| SortField::new(a.data_type().clone()))
                    .collect(),
            )
        };
        Ok(Self {
            keys: converter(keys)?,
            new: converter(new)?,
            updates: !new.is_empty(),
        })
    }

    /// The bytea cells of `keys` and `new`, one row each. A DELETE has no new values: empty.
    fn encode(&self, keys: &[ArrayRef], new: &[ArrayRef]) -> anyhow::Result<[CellColumn; 2]> {
        let rows = keys.first().map_or(0, |k| k.len());
        let cells = |converter: &RowConverter, arrays: &[ArrayRef]| -> anyhow::Result<CellColumn> {
            let bytes: ArrayRef = match arrays.is_empty() {
                true => Arc::new(BinaryArray::from_iter_values((0..rows).map(|_| []))),
                false => Arc::new(BinaryArray::from_iter_values(
                    (converter.convert_columns(arrays)?.iter()).map(|r| r.as_ref().to_vec()),
                )),
            };
            CellColumn::from_array(PgType::Bytea, &bytes)
        };
        Ok([cells(&self.keys, keys)?, cells(&self.new, new)?])
    }

    /// The arrays of `encode`'s bytes, read back.
    fn decode(&self, rows: &[Row]) -> anyhow::Result<(Vec<ArrayRef>, Vec<ArrayRef>)> {
        let arrays = |converter: &RowConverter, at: usize| -> anyhow::Result<Vec<ArrayRef>> {
            let parser = converter.parser();
            let bytes: Vec<&[u8]> = rows.iter().map(|r| r.get(at)).collect();
            Ok(converter.convert_rows(bytes.iter().map(|b| parser.parse(b)))?)
        };
        let new = match self.updates {
            true => arrays(&self.new, 1)?,
            false => Vec::new(),
        };
        Ok((arrays(&self.keys, 0)?, new))
    }
}

/// `apply_staged`'s segment side: the rows of `relation` on each leaf, read back `fetch` at a time.
struct StagedSegments<'s> {
    state: &'s dyn Session,
    set: &'s [usize],
    relation: String,
    rows: StagedRows,
    fetch: usize,
}

/// The part of an UPDATE or DELETE on a columnstore table that applies to segment rows.
struct SegmentDml {
    /// Every filter, compiled for the table schema; rows where it is true change.
    filter: Arc<dyn PhysicalExpr>,
    /// Rules out segments without matches, as in a scan.
    predicate: Option<PruningPredicate>,
    /// UPDATE only: the new value of every column, in table order.
    new_values: Option<Vec<Arc<dyn PhysicalExpr>>>,
    memory: Arc<StreamMemory>,
    /// The enum types the statement was planned with: segment rows hold keys, which the filter
    /// and new values see labeled, as a scan's rows are (enums.rs).
    enums: Arc<crate::udt::Types>,
}

/// A statement for one partition, and its parameters: arrays `unnest` reads (`apply`).
type LeafStatement<'c> = (String, Vec<Vec<Cell<'c>>>);

/// An UPDATE or DELETE whose conditions or new values the leaves cannot evaluate as DataFusion
/// does (`DistributedTable::on_leaves`): the server evaluates it in the aggregator instead (D36).
#[derive(Debug)]
pub struct NotOnLeaves(String);

impl fmt::Display for NotOnLeaves {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the leaves cannot run this UPDATE or DELETE: {}", self.0)
    }
}

impl std::error::Error for NotOnLeaves {}

/// Rows of every column of a table, found by their values: the rows `apply` changes, for the
/// segment side. Equal as `IS NOT DISTINCT FROM` is: NULL matches NULL.
struct KeyRows {
    converter: RowConverter,
    index: HashMap<Box<[u8]>, usize>,
}

impl KeyRows {
    fn new(keys: &[ArrayRef]) -> anyhow::Result<Self> {
        let fields = keys
            .iter()
            .map(|k| SortField::new(k.data_type().clone()))
            .collect();
        let converter = RowConverter::new(fields)?;
        let rows = converter.convert_columns(keys)?;
        let index = rows
            .iter()
            .enumerate()
            .map(|(i, row)| (Box::from(row.as_ref()), i))
            .collect();
        Ok(Self { converter, index })
    }

    /// For each row of `columns`, the key row equal to it, if any.
    fn find(&self, columns: &[ColumnarValue]) -> Result<Vec<Option<usize>>> {
        let arrays = ColumnarValue::values_to_arrays(columns)?;
        let rows = self.converter.convert_columns(&arrays)?;
        Ok(rows
            .iter()
            .map(|row| self.index.get(row.as_ref()).copied())
            .collect())
    }
}

/// A column as a scan selects it from the leaves: an xml, and the elements of an xml[], as its
/// text, which xml_send would give with its declaration rewritten (xml_out); `::text` keeps it
/// as stored.
pub(crate) fn leaf_column(c: &crate::types::Column) -> String {
    let name = quote_ident(&c.name);
    match c.ty {
        // record_out's text, which record_in reads (composite.rs).
        PgType::Xml | PgType::Composite { .. } => format!("{name}::text AS {name}"),
        PgType::Array(crate::types::Element::Xml, _) => format!("{name}::text[] AS {name}"),
        // An enum[]'s keys: an array of the leaf's domain is of no type a client decodes.
        PgType::Array(crate::types::Element::Enum { .. }, _) => {
            format!("{name}::text[] AS {name}")
        }
        _ => name,
    }
}

/// The type `apply` sends a column's values to the leaves as: an array of arrays would be a
/// two-dimensional array to unnest, and json, jsonpath and xml have no equality; a tsquery's
/// binary form the leaves refuse when empty (`copyable`); all go as their text.
fn transported(ty: PgType) -> PgType {
    match ty {
        // An enum's keys (enums.rs), which its leaf domain over text takes as they are.
        PgType::Array(..)
        | PgType::Json
        | PgType::Jsonpath
        | PgType::Xml
        | PgType::Tsquery
        | PgType::Composite { .. }
        | PgType::Enum { .. } => PgType::Text,
        // The oid, which the leaves' domain over oid takes by assignment.
        PgType::Reg(_) => PgType::Oid,
        ty => without_length(ty),
    }
}

/// `ty` without the length of its strings: a cast to varchar(n) or char(n) cuts a value too long,
/// which the column's assignment refuses (22001), as Postgres's does a new value.
fn without_length(ty: PgType) -> PgType {
    use crate::types::Element;
    match ty {
        PgType::Varchar { .. } => PgType::Varchar { len: None },
        PgType::Bpchar { .. } => PgType::Bpchar { len: None },
        PgType::Array(Element::Varchar { .. }, ndims) => {
            PgType::Array(Element::Varchar { len: None }, ndims)
        }
        PgType::Array(Element::Bpchar { .. }, ndims) => {
            PgType::Array(Element::Bpchar { len: None }, ndims)
        }
        ty => ty,
    }
}

/// `array`, a column of type `ty`, as cells of its `transported` type.
fn transported_column(ty: PgType, array: &ArrayRef) -> anyhow::Result<CellColumn> {
    match transported(ty) {
        // A money[]'s elements as amounts, which the leaf's cash_in reads, not as its cents.
        PgType::Text if matches!(ty, PgType::Array(crate::types::Element::Money, _)) => {
            let amounts = crate::pgtypes::money_lists(array, crate::money::format)?;
            CellColumn::from_array(PgType::Text, &crate::types::scalar_texts(&amounts)?)
        }
        // A timetz[]'s elements as timetz_in reads them, not as strata's Int64s.
        PgType::Text if matches!(ty, PgType::Array(crate::types::Element::Timetz, _)) => {
            let texts = crate::pgtypes::money_lists(array, crate::timetz::format)?;
            CellColumn::from_array(PgType::Text, &crate::types::scalar_texts(&texts)?)
        }
        // An inet[]'s and a cidr[]'s elements as their input reads them, not as strata's keys.
        PgType::Text
            if let PgType::Array(
                element @ (crate::types::Element::Inet | crate::types::Element::Cidr),
                _,
            ) = ty =>
        {
            let texts = crate::inet::texts(array, element == crate::types::Element::Cidr)?;
            CellColumn::from_array(PgType::Text, &crate::types::scalar_texts(&texts)?)
        }
        // Its keys, not its labeled values; an enum[]'s elements' keys.
        PgType::Text if matches!(ty, PgType::Enum { .. }) => CellColumn::from_array(ty, array),
        // record_out's text, which the leaves' record_in reads.
        PgType::Text if matches!(ty, PgType::Composite { .. }) => {
            CellColumn::from_array(PgType::Text, &crate::composite::texts(array)?)
        }
        PgType::Text if matches!(ty, PgType::Array(crate::types::Element::Enum { .. }, _)) => {
            let keys = crate::multidim::map_elements(array, &|a| {
                Ok(Arc::new(crate::enums::keys(a)) as ArrayRef)
            })?;
            CellColumn::from_array(PgType::Text, &crate::types::scalar_texts(&keys)?)
        }
        PgType::Text if ty != PgType::Text => {
            CellColumn::from_array(PgType::Text, &crate::types::scalar_texts(array)?)
        }
        _ => CellColumn::from_array(ty, array),
    }
}

/// The SQL that turns `name`, a value sent as its `transported` type, into a value of `ty` again,
/// in partition `p`.
fn received(name: String, ty: PgType, p: usize) -> String {
    match ty {
        // record_in, explicitly: text has no assignment cast to a composite. The type is the
        // partition schema's, which an UPDATE's search path need not have.
        PgType::Composite { oid } => format!(
            "{name}::{}.{}",
            schema_name(p),
            quote_ident(&crate::composite::leaf_name(i64::from(oid)))
        ),
        // Keys, which the column's array of its domain takes by assignment: the domain is the
        // partition schema's, which an UPDATE's search path need not have.
        PgType::Array(crate::types::Element::Enum { .. }, _) => format!("{name}::text[]"),
        PgType::Array(..) | PgType::Json | PgType::Jsonpath | PgType::Xml | PgType::Tsquery => {
            format!("{name}::{}", without_length(ty).name())
        }
        _ => name,
    }
}

/// `value` as a column of type `ty`: one the column cannot hold fails, as on the leaves, where
/// Arrow's cast would give NULL.
/// Text is read in the session's context `cx`: a timetz's without a zone has the session's.
pub(crate) fn new_value(
    value: &ArrayRef,
    field: &Field,
    ty: PgType,
    cx: &crate::datetime::Context,
) -> anyhow::Result<ArrayRef> {
    if ty == PgType::Money {
        return money_value(value, field);
    }
    // An enum's or an enum[]'s labels to a column of another type, enum_out as its assignment
    // cast through text reads it: the values are keys and labels.
    let labeled;
    let value = match crate::enums::of_column(field) {
        Some(_)
            if !matches!(
                ty,
                PgType::Enum { .. } | PgType::Array(crate::types::Element::Enum { .. }, _)
            ) =>
        {
            labeled = match value.data_type() {
                DataType::List(_) => crate::enums::list_labels(value)?,
                _ => Arc::new(crate::enums::labels(value)) as ArrayRef,
            };
            &labeled
        }
        _ => value,
    };
    // An inet's or a cidr's key as it is, an inet's made a cidr (its assignment cast,
    // inet_to_cidr); a text read by the column's input.
    if matches!(ty, PgType::Inet | PgType::Cidr) && crate::pgtypes::is_network(field) {
        return Ok(match ty == PgType::Cidr && crate::pgtypes::is_inet(field) {
            true => crate::inet::map_keys(value, crate::inet::to_cidr)?,
            false => Arc::clone(value),
        });
    }
    // Text for a vector, which the aggregator's SELECT of the new values leaves as written
    // (`SET v = '[1,2]'`): Arrow's cast would make a list of the one string.
    let text = matches!(
        value.data_type(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    );
    // The same for the types whose text their input function reads (pgtypes.rs); a uuid's text,
    // which is a uuid's type too, in canonical form.
    let cast_value = match ty {
        PgType::Vector { .. }
        | PgType::Array(..)
        | PgType::Bytea
        | PgType::Uuid
        | PgType::Macaddr
        | PgType::Macaddr8
        | PgType::Json
        | PgType::Xml
        | PgType::Tsvector
        | PgType::Tsquery
        | PgType::Range(_)
        | PgType::Timetz
        | PgType::Inet
        | PgType::Cidr
            if text =>
        {
            crate::types::cast_text(value, ty, false, cx)?
        }
        // An unknown's text, which enum_in reads; an enum's value is one already. A text's,
        // which record_in reads.
        PgType::Enum { .. } | PgType::Composite { .. }
            if text && crate::enums::of_field(field).is_none() =>
        {
            crate::types::cast_text(value, ty, false, cx)?
        }
        _ => cast(value, &ty.arrow())?,
    };
    anyhow::ensure!(
        cast_value.null_count() == value.null_count(),
        Refusal::new("22003", format!("{} out of range", ty.name()))
    );
    Ok(cast_value)
}

/// A SET value for a money column, as its assignment cast reads it: a money as it is, a text by
/// cash_in, an integer's dollars and a numeric's cents rounded. As an Int64, the last two would
/// be taken for cents, and a text refused.
fn money_value(value: &ArrayRef, field: &Field) -> anyhow::Result<ArrayRef> {
    if crate::pgtypes::is_money(field) {
        return Ok(Arc::clone(value));
    }
    let cents: Int64Array = match value.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            if !crate::pgtypes::is_numeric(field) =>
        {
            return crate::types::cast_text(value, PgType::Money, false, &Default::default());
        }
        ty if ty.is_integer() => (cast(value, &DataType::Int64)?.as_primitive::<Int64Type>())
            .iter()
            .map(|v| v.map(crate::money::from_int).transpose())
            .collect::<Result<_, _>>()?,
        _ => (crate::pgtypes::numbers(value)?.iter())
            .map(|v| v.as_ref().map(crate::money::from_numeric).transpose())
            .collect::<Result<_, _>>()?,
    };
    Ok(Arc::new(cents))
}

/// INSERT input buffered before it is copied to the leaves, in bytes of Arrow arrays and row
/// positions: rows are written as they arrive, so an INSERT … SELECT of any size holds about this
/// much (T8).
const INSERT_CHUNK_BYTES: usize = 16 << 20;

/// INSERT … ON CONFLICT (D33). plan_statement takes the clause and the target's alias out of the
/// statement, which DataFusion plans as a plain INSERT, and hands them to the sink in the session
/// config. The leaves run the clause as written, so its expressions mean what they mean in
/// Postgres.
#[derive(Debug)]
pub struct Upsert {
    pub clause: OnInsert,
    pub alias: Option<SqlIdent>,
}

impl Upsert {
    /// Refuses, while the statement is parsed, what no table can run: the statement's parameters,
    /// which the leaves would number otherwise and which a Describe of the plain INSERT would not
    /// list, and subqueries, which would read the leaf's partition only.
    pub fn new(clause: OnInsert, alias: Option<SqlIdent>) -> anyhow::Result<Self> {
        let OnInsert::OnConflict(on) = &clause else {
            anyhow::bail!(Refusal::unsupported(
                "ON DUPLICATE KEY UPDATE is not supported: write ON CONFLICT … DO UPDATE"
            ));
        };
        refuse_in(on, |e| match e {
            SqlExpr::Value(v) if matches!(v.value, SqlValue::Placeholder(_)) => Some(format!(
                "parameters ({e}) are not supported in ON CONFLICT: refer to the row being \
                 inserted as EXCLUDED.column"
            )),
            SqlExpr::Subquery(_) | SqlExpr::Exists { .. } | SqlExpr::InSubquery { .. } => {
                Some("subqueries are not supported in ON CONFLICT".to_owned())
            }
            _ => None,
        })?;
        Ok(Self { clause, alias })
    }

    /// Refuses what the leaves cannot run for the whole table: a unique key a heap does not
    /// enforce, a row moving to another partition, values that differ by copy.
    fn check(
        &self,
        def: &TableDef,
        functions: &HashMap<String, Arc<ScalarUDF>>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !def.columnstore,
            Refusal::unsupported(format!(
                "ON CONFLICT is not supported on columnstore table {}: its unique keys are kept \
                 in key tables, which the heap's ON CONFLICT does not see",
                def.name
            ))
        );
        let OnInsert::OnConflict(on) = &self.clause else {
            unreachable!("Upsert::new takes ON CONFLICT only");
        };
        if let OnConflictAction::DoUpdate(update) = &on.action {
            for assignment in &update.assignments {
                let targets = match &assignment.target {
                    AssignmentTarget::ColumnName(name) => std::slice::from_ref(name),
                    AssignmentTarget::Tuple(names) => names.as_slice(),
                };
                for name in targets {
                    let column = name
                        .0
                        .last()
                        .and_then(|part| part.as_ident())
                        .map(normalized)
                        .unwrap_or_default();
                    anyhow::ensure!(
                        !def.shard_key.contains(&column),
                        Refusal::unsupported(format!(
                            "cannot update shard key {column}: the row would belong to another \
                             partition"
                        ))
                    );
                }
            }
            // The leaves run the clause as written, on keys (enums.rs): an enum column is only
            // assigned another of its type as it is, and read nowhere else.
            let enum_type = |e: &SqlExpr| {
                let ident = match e {
                    SqlExpr::Identifier(i) => Some(i),
                    SqlExpr::CompoundIdentifier(parts) => parts.last(),
                    _ => None,
                }?;
                let column = def.columns.iter().find(|c| c.name == normalized(ident))?;
                matches!(column.ty, PgType::Enum { .. }).then_some(column.ty)
            };
            let reads_enum = |e: &SqlExpr| {
                visit_expressions(e, |e| match enum_type(e) {
                    Some(_) => ControlFlow::Break(()),
                    None => ControlFlow::Continue(()),
                })
                .is_break()
            };
            let refused = || {
                Refusal::unsupported(format!(
                    "ON CONFLICT DO UPDATE of table {} may only assign an enum column another of \
                     its type",
                    def.name
                ))
            };
            for assignment in &update.assignments {
                let target = match &assignment.target {
                    AssignmentTarget::ColumnName(name) => name.0.last().and_then(|p| p.as_ident()),
                    AssignmentTarget::Tuple(_) => None,
                };
                let target = target.and_then(|i| {
                    let column = def.columns.iter().find(|c| c.name == normalized(i))?;
                    matches!(column.ty, PgType::Enum { .. }).then_some(column.ty)
                });
                let ok = match target {
                    Some(ty) => enum_type(&assignment.value) == Some(ty),
                    None => !reads_enum(&assignment.value),
                };
                anyhow::ensure!(ok, refused());
            }
            anyhow::ensure!(
                !update.selection.as_ref().is_some_and(reads_enum),
                refused()
            );
        }
        if !def.reference() {
            return Ok(());
        }
        // Each leaf evaluates the clause in its own transaction: unlike an UPDATE's values, which
        // DataFusion folds before they are sent, even now() differs by copy. Functions DataFusion
        // does not know are Postgres' own, of unknown volatility.
        refuse_in(on, |e| match e {
            SqlExpr::Function(f) => {
                let name = f.name.to_string().to_lowercase();
                match functions.get(&name) {
                    Some(udf) if udf.signature().volatility == Volatility::Immutable => None,
                    _ => Some(format!(
                        "{name}() may differ in each copy of reference table {}",
                        def.name
                    )),
                }
            }
            _ => None,
        })
    }
}

/// The first refusal `refuse` returns for an expression of `on`.
fn refuse_in(
    on: &OnConflict,
    mut refuse: impl FnMut(&SqlExpr) -> Option<String>,
) -> anyhow::Result<()> {
    let found = visit_expressions(on, |e| match refuse(e) {
        Some(message) => ControlFlow::Break(message),
        None => ControlFlow::Continue(()),
    });
    match found {
        ControlFlow::Break(message) => Err(Refusal::unsupported(message).into()),
        ControlFlow::Continue(()) => Ok(()),
    }
}

/// An identifier as Postgres folds it: unquoted ones to lower case.
pub fn normalized(ident: &SqlIdent) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_lowercase(),
    }
}

/// Writes INSERT input to the partition each row hashes to.
struct ShardedSink {
    def: Arc<TableDef>,
    table_schema: SchemaRef,
    /// `table_schema` with every column nullable, what DataFusion is told: it checks NOT NULL
    /// against a sink's schema, in words of its own naming the column by position. The leaves
    /// check it as Postgres words it, the failing row in the DETAIL.
    schema: SchemaRef,
    cluster: Arc<Cluster>,
    coordinator: Arc<Coordinator>,
    ids: Arc<Ids>,
    spread: Arc<AtomicUsize>,
    /// INSERT … ON CONFLICT: rows go in by INSERT … SELECT rather than COPY.
    upsert: Option<Arc<Upsert>>,
    /// RETURNING: the rows written go here (D57).
    returned: Option<Arc<Returned>>,
    /// COPY FROM: the rows the decoder handed this sink, which place a leaf's error in one of
    /// them on its line.
    handed: Option<Arc<crate::copy::Handed>>,
    /// The enum types the statement was planned with, which label the keys RETURNING reads back
    /// (enums.rs): the sink runs in tasks roles::current does not reach.
    enums: Arc<crate::udt::Types>,
}

impl fmt::Debug for ShardedSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShardedSink")
            .field("table", &self.def.name)
            .finish()
    }
}

impl DisplayAs for ShardedSink {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ShardedSink: table={}", self.def.name)
    }
}

#[async_trait]
impl DataSink for ShardedSink {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> Result<u64> {
        let config = context.session_config();
        let block = config.get_extension::<TxBlock>();
        let interrupt = config.get_extension::<Interrupt>();
        let memory = StreamMemory::of(config).map_err(external)?;
        self.write(block.as_deref(), interrupt.as_deref(), data, &memory)
            .await
            .map_err(external)
    }
}

impl ShardedSink {
    /// Copies the input to the leaves a chunk at a time, in one transaction per leaf that lasts
    /// the whole statement, and commits those together.
    async fn write(
        &self,
        block: Option<&TxBlock>,
        interrupt: Option<&Interrupt>,
        mut data: SendableRecordBatchStream,
        memory: &StreamMemory,
    ) -> anyhow::Result<u64> {
        // In a block, a scan in the input reads through the block's leaf connections, which a COPY
        // occupies until it ends; DataFusion pulls the input in tasks of its own, so the input is
        // read to its end before the first COPY, as a scan in a block reads its hot rows (D13).
        let chunk_bytes = match block {
            Some(_) => usize::MAX,
            None => INSERT_CHUNK_BYTES,
        };
        let tag = self.coordinator.tag();
        let mut txs = BTreeMap::new();
        let mut written = 0;
        // The rows of the input before the chunk.
        let mut passed = 0;
        let mut chunk = Vec::new();
        let mut bytes = 0;
        let mut held = Held::default();
        loop {
            let batch = match data.next().await.transpose() {
                Ok(batch) => batch,
                // COPY FROM's data ended in a mistake: the rows before it are written first, as
                // Postgres checks their constraints before it reads the mistake.
                Err(e) if self.handed.is_some() && !chunk.is_empty() => {
                    self.copy_chunk(block, interrupt, tag, &mut txs, &chunk, passed)
                        .await?;
                    return Err(e.into());
                }
                Err(e) => return Err(e.into()),
            };
            let end = batch.is_none();
            if let Some(batch) = batch {
                // Before the rows are routed: an id may be the shard key, and so may a uuid, which
                // is hashed as its canonical text.
                let batch = self.fill_ids(batch).await?;
                let batch = crate::pgtypes::canonical_inputs(&self.def, batch)?;
                // What ON CONFLICT writes, and what the heap computes for generated columns, only
                // the leaves know: they return it (copy_chunk).
                if let Some(returned) = &self.returned
                    && !self.leaves_return()
                {
                    returned.push(batch.clone());
                }
                // copy_chunk also lists the chunk's rows by partition, a position per row: as
                // much again as a column of bigint.
                let size =
                    batch.get_array_memory_size() + batch.num_rows() * size_of::<(usize, usize)>();
                if !chunk.is_empty() && !memory.try_add(&mut held, size) {
                    // A block writes its input only at its end. Outside one, the chunk is written
                    // early, so that this batch waits for memory holding none.
                    anyhow::ensure!(
                        block.is_none(),
                        memory.exhausted(&format!(
                            "the input of an INSERT or COPY FROM in a transaction block ({} MB so \
                             far)",
                            bytes >> 20
                        ))
                    );
                    written += self
                        .copy_chunk(block, interrupt, tag, &mut txs, &chunk, passed)
                        .await?;
                    self.pass(&mut passed, &chunk);
                    chunk.clear();
                    bytes = 0;
                    held = Held::default();
                }
                if chunk.is_empty() {
                    held = memory.wait(size).await?;
                }
                bytes += size;
                chunk.push(batch);
            }
            if bytes >= chunk_bytes || (end && !chunk.is_empty()) {
                written += self
                    .copy_chunk(block, interrupt, tag, &mut txs, &chunk, passed)
                    .await?;
                self.pass(&mut passed, &chunk);
                chunk.clear();
                bytes = 0;
                held = Held::default();
            }
            if end {
                break;
            }
        }
        let own = txs
            .into_values()
            .filter_map(StatementTx::into_own)
            .collect();
        if let Some(interrupt) = interrupt {
            interrupt.commit_begins()?;
        }
        self.coordinator.commit(own).await?;
        Ok(written)
    }

    /// Counts the rows of `chunk`, which the leaves took, in `passed`: rows COPY FROM's decoder
    /// need keep no longer.
    fn pass(&self, passed: &mut u64, chunk: &[RecordBatch]) {
        *passed += chunk.iter().map(|b| b.num_rows() as u64).sum::<u64>();
        if let Some(handed) = &self.handed {
            handed.written(*passed);
        }
    }

    /// Gives the NULLs of serial and identity columns new ids. As with SingleStore's
    /// AUTO_INCREMENT, an explicit NULL gets one too, where Postgres would refuse it.
    /// Whether the leaves return the rows the sink writes, for RETURNING or ON CONFLICT: they
    /// alone know what an upsert wrote, and what the heap computed for generated columns.
    fn leaves_return(&self) -> bool {
        self.upsert.is_some()
            || (self.returned.is_some() && self.def.columns.iter().any(|c| c.generated.is_some()))
    }

    async fn fill_ids(&self, batch: RecordBatch) -> anyhow::Result<RecordBatch> {
        // What DataFusion leaves NULL for a generated column, or DEFAULT; writes leave it out, as
        // the heap computes it (D66). An explicit NULL passes, where Postgres would refuse it.
        for (i, column) in self.def.columns.iter().enumerate() {
            anyhow::ensure!(
                column.generated.is_none() || batch.column(i).null_count() == batch.num_rows(),
                Refusal::new(
                    "428C9",
                    format!(
                        "cannot insert a non-DEFAULT value into column \"{}\"",
                        column.name
                    )
                )
                .detail(format!("Column \"{}\" is a generated column.", column.name))
            );
        }
        let mut columns = batch.columns().to_vec();
        for (i, column) in self.def.columns.iter().enumerate() {
            let nulls = columns[i].null_count();
            if !column.auto_increment || nulls == 0 {
                continue;
            }
            let ids = self
                .ids
                .take(&self.def, &column.name, nulls)
                .await?
                .ok_or_else(|| self.cluster.catalog_changed(&self.def.name))?;
            let max = match column.ty {
                PgType::Int2 => i16::MAX.into(),
                PgType::Int4 => i32::MAX.into(),
                _ => i64::MAX,
            };
            let last = ids[ids.len() - 1];
            anyhow::ensure!(
                last <= max,
                Refusal::new(
                    "2200H",
                    format!(
                        "column {}: the next id, {last}, is past the largest {} ({max})",
                        column.name,
                        column.ty.name()
                    )
                )
            );
            let mut ids = ids.into_iter();
            let values = cast(&columns[i], &DataType::Int64)?;
            let filled: Int64Array = values
                .as_primitive::<Int64Type>()
                .iter()
                .map(|v| v.or_else(|| ids.next()))
                .collect();
            columns[i] = cast(&filled, &column.ty.arrow())?;
        }
        Ok(RecordBatch::try_new(batch.schema(), columns)?)
    }

    /// `e`, a leaf's error in its COPY of `rows` of `batches`, which follow `passed` rows of the
    /// input: for COPY FROM, placed on the line of the client's row it is in.
    fn placed(
        &self,
        e: anyhow::Error,
        rows: &[(usize, usize)],
        batches: &[RecordBatch],
        passed: u64,
    ) -> anyhow::Error {
        let Some(handed) = &self.handed else {
            return e;
        };
        let mut starts = Vec::with_capacity(batches.len());
        let mut start = passed;
        for batch in batches {
            starts.push(start);
            start += batch.num_rows() as u64;
        }
        let places: Vec<u64> = rows.iter().map(|&(b, r)| starts[b] + r as u64).collect();
        handed.place(e, &places)
    }

    /// Writes `batches` to the partitions their rows hash to, beginning the transaction of each
    /// leaf the statement reaches for the first time.
    async fn copy_chunk<'a>(
        &self,
        block: Option<&'a TxBlock>,
        interrupt: Option<&Interrupt>,
        tag: Tag,
        txs: &mut BTreeMap<usize, StatementTx<'a>>,
        batches: &[RecordBatch],
        passed: u64,
    ) -> anyhow::Result<u64> {
        let map = self.cluster.map();
        let partitions = map.len();
        let shard_indices = self.def.shard_indices();
        let first_chunk = txs.is_empty();
        // (batch, row) positions destined for each partition.
        let mut targets: Vec<Vec<(usize, usize)>> = vec![Vec::new(); partitions];
        let mut cells = Vec::with_capacity(batches.len());
        // insert_in writes the rows, which sends arrays and json as text.
        let transport = self.leaves_return() || !copyable(&self.def);
        for (b, batch) in batches.iter().enumerate() {
            if self.def.reference() {
                for target in &mut targets {
                    target.extend((0..batch.num_rows()).map(|r| (b, r)));
                }
                cells.push(cell_columns(&self.def, batch, transport)?);
                continue;
            }
            if self.def.keyless {
                let first = self.spread.fetch_add(batch.num_rows(), Ordering::Relaxed);
                for r in 0..batch.num_rows() {
                    targets[(first + r) % partitions].push((b, r));
                }
                cells.push(cell_columns(&self.def, batch, transport)?);
                continue;
            }
            let columns: Vec<(&ArrayRef, PgType)> = (shard_indices.iter())
                .map(|&i| (batch.column(i), self.def.columns[i].ty))
                .collect();
            let mut key = Vec::with_capacity(columns.len());
            for r in 0..batch.num_rows() {
                key.clear();
                key.extend(
                    columns
                        .iter()
                        .map_while(|(column, ty)| shard_value_at(column, r, *ty)),
                );
                // A shard key is NOT NULL (CREATE TABLE sees to it): any leaf refuses the row, as
                // Postgres words it, the row in the DETAIL.
                let p = match key.len() == columns.len() {
                    true => map.route(&key),
                    false => 0,
                };
                targets[p].push((b, r));
            }
            cells.push(cell_columns(&self.def, batch, transport)?);
        }

        let non_empty = (0..partitions).filter(|&p| !targets[p].is_empty());
        let groups = map.group_by_leaf(non_empty);
        let guard = &self.cluster.guard(&self.def, &map);
        let first_reached = groups
            .iter()
            .filter(|(leaf, _)| !txs.contains_key(leaf))
            .map(|(leaf, parts)| async move {
                let pool = &self.cluster.leaves[*leaf].pool;
                let tx = StatementTx::begin(block, *leaf, pool, tag, guard, parts)
                    .await
                    .map_err(|e| pool.blame(e))?;
                if let Some(interrupt) = interrupt {
                    interrupt.track(pool, tx.client());
                }
                anyhow::Ok((*leaf, tx))
            });
        let reached: Vec<_> = try_join_all(first_reached).await?;
        // A leaf reached before was guarded for the partitions of earlier chunks only.
        try_join_all(
            groups
                .iter()
                .filter_map(|(leaf, parts)| Some((txs.get(leaf)?, leaf, parts)))
                .map(|(tx, leaf, parts)| async move {
                    let pool = &self.cluster.leaves[*leaf].pool;
                    tx.guard(guard, parts).await.map_err(|e| pool.blame(e))
                }),
        )
        .await?;
        txs.extend(reached);
        // A reference table's INSERT writes every partition. Outside blocks it locks them in
        // partition order first, as execute_per_partition's ordered runs do: two INSERTs of one key would
        // otherwise each insert it on one leaf and wait on the next for the other's.
        if self.def.reference() && block.is_none() && first_chunk && groups.len() > 1 {
            let mut order: Vec<(usize, usize)> = groups
                .iter()
                .flat_map(|(leaf, parts)| parts.iter().map(move |&p| (p, *leaf)))
                .collect();
            order.sort_unstable();
            for (p, leaf) in order {
                let pool = &self.cluster.leaves[leaf].pool;
                lock_in_order(txs[&leaf].client(), &self.def.name, p)
                    .await
                    .map_err(|e| pool.blame(e))?;
            }
        }
        let (targets, cells, txs) = (&targets, &cells, &*txs);
        let per_leaf = groups.into_iter().map(|(leaf, parts)| async move {
            let pool = &self.cluster.leaves[leaf].pool;
            let written = async {
                let mut rows = Vec::with_capacity(parts.len());
                for p in parts {
                    let tx = txs[&leaf].client();
                    // Not for a tsquery's insert_in (`copyable`): the aggregator has its rows.
                    let returning = self.returned.is_some() && self.leaves_return();
                    let (n, wrote) = match &self.upsert {
                        upsert if transport => {
                            let (def, rows) = (&self.def, &targets[p]);
                            let found =
                                insert_in(tx, p, def, cells, rows, upsert.as_deref(), returning)
                                    .await?;
                            let wrote = match returning {
                                true => {
                                    let types = returning::types(&self.def.columns);
                                    Some(rows_to_batch(
                                        self.table_schema.clone(),
                                        &types,
                                        &found.1,
                                    )?)
                                }
                                false => None,
                            };
                            (found.0, wrote)
                        }
                        _ => {
                            copy_in(tx, p, &self.def, cells, &targets[p])
                                .await
                                .map_err(|e| self.placed(e, &targets[p], batches, passed))?;
                            (targets[p].len() as u64, None)
                        }
                    };
                    rows.push((p, n, wrote));
                }
                anyhow::Ok(rows)
            };
            written.await.map_err(|e| pool.blame(e))
        });
        let mut wrote = Vec::new();
        let rows: BTreeMap<usize, u64> = try_join_all(per_leaf)
            .await?
            .into_iter()
            .flatten()
            .map(|(p, n, batch)| {
                wrote.extend(batch.map(|b| (p, b)));
                (p, n)
            })
            .collect();
        if let Some(returned) = &self.returned {
            push_written(returned, &self.def, wrote, &self.enums)?;
        }
        // Every copy of a reference table takes the same rows: the count is one copy's.
        Ok(match self.def.reference() {
            true => rows.into_values().next().unwrap_or(0),
            false => rows.into_values().sum(),
        })
    }
}

/// The key tables of a columnstore table in one partition (D8, ddl::columnstore_keys): the name
/// and key columns of each. No other relation's name holds a colon: strata's table names are
/// unquoted identifiers.
pub(crate) async fn key_tables(
    tx: &Client,
    partition: usize,
    table: &str,
) -> anyhow::Result<Vec<(String, Vec<String>)>> {
    let rows = tx
        .query(
            "SELECT c.relname::text, array_agg(a.attname::text ORDER BY a.attnum) \
             FROM pg_class c \
             JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped \
             WHERE c.relnamespace = $1::text::regnamespace AND c.relkind = 'r' \
               AND starts_with(c.relname::text, $2) \
             GROUP BY c.relname ORDER BY c.relname",
            &[&schema_name(partition), &format!("{table}:")],
        )
        .await?;
    Ok(rows.iter().map(|r| (r.get(0), r.get(1))).collect())
}

/// The cells of `batch`'s rows; for `insert_in`, of their `transported` types.
fn cell_columns(
    def: &TableDef,
    batch: &RecordBatch,
    transport: bool,
) -> anyhow::Result<Vec<CellColumn>> {
    def.columns
        .iter()
        .zip(batch.columns())
        .map(|(c, a)| match transport {
            true => transported_column(c.ty, a),
            false => CellColumn::from_array(c.ty, a),
        })
        .collect()
}

/// The columns writes give the heap: all but generated ones, which it computes (D66).
fn written(def: &TableDef) -> Vec<usize> {
    (0..def.columns.len())
        .filter(|&i| def.columns[i].generated.is_none())
        .collect()
}

/// Whether a binary COPY can write the table's rows: not a tsquery's, of which Postgres 17.8's
/// tsqueryrecv refuses the empty one ("malformed tsquery: operand not found", measured), which
/// insert_in sends as text.
fn copyable(def: &TableDef) -> bool {
    !def.columns
        .iter()
        .any(|c| matches!(c.ty, PgType::Tsquery | PgType::Composite { .. }))
}

/// Writes `rows`, as (batch, row) positions into `cells`, to one partition with a binary COPY.
async fn copy_in(
    tx: &Client,
    partition: usize,
    def: &TableDef,
    cells: &[Vec<CellColumn>],
    rows: &[(usize, usize)],
) -> anyhow::Result<()> {
    let written = written(def);
    let columns = written
        .iter()
        .map(|&i| quote_ident(&def.columns[i].name))
        .collect::<Vec<_>>()
        .join(", ");
    let types: Vec<Type> = written.iter().map(|&i| def.columns[i].ty.wire()).collect();
    let copy = format!(
        "COPY {} ({columns}) FROM STDIN BINARY",
        qualified(partition, &def.name)
    );
    let sink = tx.copy_in(copy.as_str()).await?;
    let writer = BinaryCopyInWriter::new(sink, &types);
    pin_mut!(writer);
    for &(b, r) in rows {
        let values = written
            .iter()
            .map(|&i| cells[b][i].get(r))
            .collect::<anyhow::Result<Vec<_>>>()?;
        writer.as_mut().write_raw(&values).await?;
    }
    writer.finish().await?;
    Ok(())
}

/// Writes `rows` to one partition with INSERT [… ON CONFLICT], the rows as one array per column;
/// returns the rows Postgres inserted or updated: for RETURNING, the values of generated columns
/// too, which only Postgres has. A COPY into a temporary table would be one copy less, but a
/// transaction that touched one cannot be prepared (2PC, D6).
async fn insert_in(
    tx: &Client,
    partition: usize,
    def: &TableDef,
    cells: &[Vec<CellColumn>],
    rows: &[(usize, usize)],
    upsert: Option<&Upsert>,
    returning: bool,
) -> anyhow::Result<(u64, Vec<Row>)> {
    let written = written(def);
    let values = written
        .iter()
        .map(|&i| rows.iter().map(|&(b, r)| cells[b][i].get(r)).collect())
        .collect::<anyhow::Result<Vec<Vec<Cell>>>>()?;
    let params: Vec<&(dyn ToSql + Sync)> =
        values.iter().map(|v| v as &(dyn ToSql + Sync)).collect();
    let columns: Vec<String> = written
        .iter()
        .map(|&i| quote_ident(&def.columns[i].name))
        .collect();
    let types = || written.iter().map(|&i| def.columns[i].ty);
    let arrays: Vec<String> = types()
        .enumerate()
        .map(|(k, ty)| format!("${}::{}[]", k + 1, transported(ty).name()))
        .collect();
    let names: Vec<String> = (0..written.len()).map(|k| format!("c{k}")).collect();
    let values: Vec<String> = types()
        .enumerate()
        .map(|(k, ty)| received(format!("v.c{k}"), ty, partition))
        .collect();
    let (alias, clause) = match upsert {
        Some(Upsert {
            alias: Some(alias),
            clause,
        }) => (format!(" AS {alias}"), clause.to_string()),
        Some(Upsert { clause, .. }) => (String::new(), clause.to_string()),
        None => (String::new(), String::new()),
    };
    let mut sql = format!(
        "INSERT INTO {}{alias} ({}) SELECT {} FROM unnest({}) AS v({}){}",
        qualified(partition, &def.name),
        columns.join(", "),
        values.join(", "),
        arrays.join(", "),
        names.join(", "),
        if clause.is_empty() {
            String::new()
        } else {
            format!(" {clause}")
        }
    );
    if !returning {
        return Ok((tx.execute(sql.as_str(), &params).await?, Vec::new()));
    }
    // Inserted and updated rows only, as Postgres returns: DO NOTHING skips are not.
    sql.push_str(&returning::clause(&def.columns, None));
    let found = tx.query(sql.as_str(), &params).await?;
    Ok((found.len() as u64, found))
}

/// The rows a statement wrote on one leaf, by partition, for RETURNING (D57).
type Written = Vec<(usize, RecordBatch)>;

/// Adds the rows each partition's statement wrote to `returned`: one copy's for a reference
/// table, whose partitions all wrote the same rows. Enum columns come back as their keys.
fn push_written(
    returned: &Returned,
    def: &TableDef,
    mut wrote: Written,
    enums: &crate::udt::Types,
) -> anyhow::Result<()> {
    if def.reference() {
        let first = wrote.iter().map(|(p, _)| *p).min();
        wrote.retain(|(p, _)| Some(*p) == first);
    }
    for (_, batch) in wrote {
        returned.push(crate::enums::labeled(batch, enums)?);
    }
    Ok(())
}

/// Partitions that can hold rows matching every filter, or `None` when the filters leave a
/// column of the shard key (name and type, in key order) free.
fn prune(filters: &[Expr], key: &[(&str, PgType)], map: &PartitionMap) -> Option<BTreeSet<usize>> {
    // The values each key column can hold: those every filter that pins it allows.
    let mut pinned: Vec<Option<BTreeSet<ShardValue<'_>>>> = vec![None; key.len()];
    for filter in filters {
        for (&(column, ty), allowed) in key.iter().zip(&mut pinned) {
            let Some(values) = pinned_values(filter, column) else {
                continue;
            };
            let Some(values) = values
                .into_iter()
                .map(|v| shard_value(v, ty))
                .collect::<Option<BTreeSet<_>>>()
            else {
                continue;
            };
            *allowed = Some(match allowed.take() {
                Some(prev) => prev.intersection(&values).copied().collect(),
                None => values,
            });
        }
    }
    let pinned = pinned
        .into_iter()
        .map(|values| Some(values?.into_iter().collect()))
        .collect::<Option<Vec<Vec<_>>>>()?;
    if pinned.iter().any(Vec::is_empty) {
        return Some(BTreeSet::new());
    }
    // Every combination of the pinned values, odometer style. Once they reach every partition,
    // further ones cannot narrow the scan.
    let mut reached = BTreeSet::new();
    let mut at = vec![0; pinned.len()];
    loop {
        let combination: Vec<_> = at.iter().zip(&pinned).map(|(&i, v)| v[i]).collect();
        reached.insert(map.route(&combination));
        if reached.len() == map.len() {
            return None;
        }
        let Some(column) = (0..at.len()).find(|&c| at[c] + 1 < pinned[c].len()) else {
            return Some(reached);
        };
        at[column] += 1;
        at[..column].fill(0);
    }
}

/// Literals the shard key is compared to by `key = lit`, `key IN (lit, ...)`, or an OR of those.
fn pinned_values<'a>(filter: &'a Expr, key: &str) -> Option<Vec<&'a ScalarValue>> {
    match filter {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq,
            right,
        }) => match (
            keyed_column(left),
            right.as_ref(),
            keyed_column(right),
            left.as_ref(),
        ) {
            (Some(c), Expr::Literal(v, _), _, _) | (_, _, Some(c), Expr::Literal(v, _))
                if c.name == key =>
            {
                Some(vec![v])
            }
            _ => None,
        },
        // DataFusion rewrites short IN lists into OR chains of equalities. Both sides must pin
        // the key; otherwise a row matching the other side could live in any partition.
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Or,
            right,
        }) => {
            let mut values = pinned_values(left, key)?;
            values.extend(pinned_values(right, key)?);
            Some(values)
        }
        Expr::InList(InList {
            expr,
            list,
            negated: false,
        }) => match keyed_column(expr) {
            Some(c) if c.name == key => list
                .iter()
                .map(|e| match e {
                    Expr::Literal(v, _) => Some(v),
                    _ => None,
                })
                .collect(),
            _ => None,
        },
        _ => None,
    }
}

/// The column `e` reads, itself or a char(n)'s by its key (bpchar.rs), whose literal DataFusion
/// folded to its key, and shard_value hashes so.
fn keyed_column(e: &Expr) -> Option<&datafusion::common::Column> {
    match e {
        Expr::Column(c) => Some(c),
        Expr::ScalarFunction(f) if f.name() == crate::bpchar::BPCHAR_KEY => match f.args.as_slice()
        {
            [Expr::Column(c)] => Some(c),
            _ => None,
        },
        _ => None,
    }
}

/// Normalizes a literal the same way `shard_value_at` normalizes stored values. A literal of
/// another type family means the comparison goes through a cast, so hashing it is unsafe.
fn shard_value(value: &ScalarValue, key_type: PgType) -> Option<ShardValue<'_>> {
    match key_type {
        // A uuid literal is canonical: pgtypes::Casts reads one compared with a uuid as one. A
        // char key's literal is its key (bpchar.rs keys it, and the optimizer folds that), so
        // without trailing spaces; one compared as text with them matches no row anywhere.
        PgType::Text
        | PgType::Varchar { .. }
        | PgType::Bpchar { .. }
        | PgType::Uuid
        | PgType::Macaddr
        | PgType::Macaddr8
        | PgType::Bit { .. }
        | PgType::Varbit { .. }
        | PgType::Inet
        | PgType::Cidr => match value {
            ScalarValue::Utf8(Some(s))
            | ScalarValue::LargeUtf8(Some(s))
            | ScalarValue::Utf8View(Some(s)) => Some(ShardValue::Text(s)),
            _ => None,
        },
        PgType::Int2 | PgType::Int4 | PgType::Int8 => match value {
            ScalarValue::Int8(Some(n)) => Some(ShardValue::Int(i64::from(*n))),
            ScalarValue::Int16(Some(n)) => Some(ShardValue::Int(i64::from(*n))),
            ScalarValue::Int32(Some(n)) => Some(ShardValue::Int(i64::from(*n))),
            ScalarValue::Int64(Some(n)) => Some(ShardValue::Int(*n)),
            ScalarValue::UInt8(Some(n)) => Some(ShardValue::Int(i64::from(*n))),
            ScalarValue::UInt16(Some(n)) => Some(ShardValue::Int(i64::from(*n))),
            ScalarValue::UInt32(Some(n)) => Some(ShardValue::Int(i64::from(*n))),
            ScalarValue::UInt64(Some(n)) => i64::try_from(*n).ok().map(ShardValue::Int),
            _ => None,
        },
        PgType::Date => match value {
            ScalarValue::Date32(Some(days)) => Some(ShardValue::Int(i64::from(*days))),
            _ => None,
        },
        // Microseconds since 1970 in UTC whatever the zone a timestamptz literal names.
        PgType::Timestamp => match value {
            ScalarValue::TimestampMicrosecond(Some(us), None) => Some(ShardValue::Int(*us)),
            _ => None,
        },
        PgType::TimestampTz => match value {
            ScalarValue::TimestampMicrosecond(Some(us), Some(_)) => Some(ShardValue::Int(*us)),
            _ => None,
        },
        _ => None,
    }
}

/// A stored value as the column of type `ty` hashes it: a char(n) without its trailing spaces.
pub(crate) fn shard_value_at(array: &ArrayRef, row: usize, ty: PgType) -> Option<ShardValue<'_>> {
    if array.is_null(row) {
        return None;
    }
    Some(match array.data_type() {
        DataType::Utf8 if matches!(ty, PgType::Bpchar { .. }) => {
            ShardValue::Text(array.as_string::<i32>().value(row).trim_end_matches(' '))
        }
        DataType::Int16 => ShardValue::Int(array.as_primitive::<Int16Type>().value(row).into()),
        DataType::Int32 => ShardValue::Int(array.as_primitive::<Int32Type>().value(row).into()),
        DataType::Int64 => ShardValue::Int(array.as_primitive::<Int64Type>().value(row)),
        DataType::Utf8 => ShardValue::Text(array.as_string::<i32>().value(row)),
        DataType::LargeUtf8 => ShardValue::Text(array.as_string::<i64>().value(row)),
        DataType::Utf8View => ShardValue::Text(array.as_string_view().value(row)),
        DataType::Date32 => ShardValue::Int(array.as_primitive::<Date32Type>().value(row).into()),
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            ShardValue::Int(array.as_primitive::<TimestampMicrosecondType>().value(row))
        }
        _ => return None,
    })
}

/// Whether `expr` reads a column of `def` no expression on the leaves may read
/// (PgType::aggregator_only).
pub(crate) fn reads_aggregator_only(def: &TableDef, expr: &Expr) -> bool {
    crate::json::columns_off_leaf_operators(expr)
        .iter()
        .any(|c| def.aggregator_only(&c.name))
}

/// The type of the first such column `expr` reads, for a message.
fn aggregator_only_type(def: &TableDef, expr: &Expr) -> String {
    expr.column_refs()
        .iter()
        .find_map(|c| {
            def.columns
                .iter()
                .find(|col| col.name == c.name && col.ty.aggregator_only())
        })
        .map(|c| c.ty.name())
        .unwrap_or_default()
}

/// DML filters must all reach the leaves: dropping one would widen the UPDATE or DELETE.
pub(crate) fn exact_where(filters: &[Expr]) -> Result<String> {
    if filters.is_empty() {
        return Ok(String::new());
    }
    let parts = filters.iter().map(to_pg_sql).collect::<Result<Vec<_>>>()?;
    Ok(format!(" WHERE {}", parts.join(" AND ")))
}

/// Translates a DataFusion expression to Postgres SQL, parenthesized so that joining several
/// filters with AND cannot change their precedence.
pub(crate) fn to_pg_sql(expr: &Expr) -> Result<String> {
    leaf_sql(unqualified(expr)?)
}

/// `to_pg_sql` for an expression whose columns are already named as the leaf query names them:
/// a pushed-down join qualifies them by its aliases.
pub(crate) fn leaf_sql(expr: Expr) -> Result<String> {
    // The unparser renders subqueries too, but they read distributed tables, which a leaf does
    // not have; DataFusion evaluates them (an uncorrelated scalar subquery stays in its Filter).
    let subquery = expr.exists(|e| {
        Ok(matches!(
            e,
            Expr::ScalarSubquery(_)
                | Expr::Exists(_)
                | Expr::InSubquery(_)
                | Expr::SetComparison(_)
                | Expr::OuterReferenceColumn(..)
        ))
    })?;
    if subquery {
        return Err(DataFusionError::NotImplemented(format!(
            "subqueries cannot run on the leaves: {expr}"
        )));
    }
    let json = expr.exists(|e| {
        Ok(matches!(e, Expr::ScalarFunction(f)
            if crate::json::is_json_function(f.func.name())
                && !crate::json::runs_on_leaves(f.func.name())))
    })?;
    if json {
        return Err(DataFusionError::NotImplemented(format!(
            "json functions cannot run on the leaves: {expr}"
        )));
    }
    // money's numeric too: numeric is text here, so its `::text` is dropped, and the leaves would
    // compare it with a text literal as a numeric, and fail on `'x'`.
    let numeric = expr.exists(|e| {
        Ok(matches!(e, Expr::ScalarFunction(f)
            if crate::numeric::is_numeric_function(f.func.name())
                || f.func.name() == "strata_money_numeric"))
    })?;
    if numeric {
        return Err(DataFusionError::NotImplemented(format!(
            "numeric's functions cannot run on the leaves: {expr}"
        )));
    }
    if crate::tsfns::reads_key(&expr) {
        return Err(DataFusionError::NotImplemented(format!(
            "tsvector and tsquery keys cannot run on the leaves: {expr}"
        )));
    }
    // pg_collation_for's refusal of a type is the aggregator's (resolution.rs): the leaves have
    // no such function. strata's other functions the leaves are told as their own SQL.
    let collation_for = expr.exists(|e| {
        Ok(matches!(e, Expr::ScalarFunction(f) if f.func.name() == crate::resolution::COLLATION_FOR))
    })?;
    if collation_for {
        return Err(DataFusionError::NotImplemented(format!(
            "COLLATION FOR cannot run on the leaves: {expr}"
        )));
    }
    // A cast to a domain checks the domain's constraints as the statement planned them.
    let domain = expr.exists(|e| {
        Ok(matches!(e, Expr::ScalarFunction(f) if f.func.name() == crate::domains::CHECK))
    })?;
    if domain {
        return Err(DataFusionError::NotImplemented(format!(
            "casts to domains cannot run on the leaves: {expr}"
        )));
    }
    // The oid alias types' names and inputs read the aggregator's catalog (relations.rs):
    // `n::regclass` of a text column, `oid::regclass::text`.
    let catalog = expr.exists(|e| {
        Ok(matches!(e, Expr::ScalarFunction(f)
            if f.func.as_async().is_some()
                || crate::pgcatalog::is_reg_in(f.func.name())))
    })?;
    if catalog {
        return Err(DataFusionError::NotImplemented(format!(
            "the catalog's lookups cannot run on the leaves: {expr}"
        )));
    }
    // The leaves would read xmlparse's and xmlserialize's arguments as Postgres's syntax has none,
    // and have no constructors of xml (xmlbuild.rs) nor libxml2's XPath (xpath.rs).
    let xml = expr.exists(|e| {
        Ok(matches!(e, Expr::ScalarFunction(f)
            if crate::xml::Syntax::ALL.iter().any(|s| s.name() == f.func.name())
                || crate::xmlbuild::is_function(f.func.name())
                || crate::xpath::is_function(f.func.name())))
    })?;
    if xml {
        return Err(DataFusionError::NotImplemented(format!(
            "xml's functions cannot run on the leaves: {expr}"
        )));
    }
    // The unparser writes a record as a struct literal (`{"f1": f}`), which Postgres cannot read.
    let record = expr.exists(|e| {
        Ok(matches!(e, Expr::ScalarFunction(f) if matches!(
            f.func.name(),
            "strata_record_out" | "strata_record_as" | "strata_record_in" | "named_struct"
        )))
    })?;
    if record {
        return Err(DataFusionError::NotImplemented(format!(
            "records cannot run on the leaves: {expr}"
        )));
    }
    let expr = crate::vector::for_leaves(pg_timestamptz_literals(pg_float_literals(expr)?)?)?;
    let expr = crate::pgtypes::for_leaves(expr)?;
    let expr = crate::intervals::for_leaves(expr)?;
    let sql = Unparser::new(&crate::vector::LeafDialect).expr_to_sql(&expr)?;
    Ok(format!("({sql})"))
}

/// The unparser prints float literals with Rust's formatting: non-finite values come out as bare
/// `inf` / `NaN`, which Postgres reads as column names, so they become casts from text. Postgres
/// compares a real with a decimal as double precision, so a Float32 literal is printed as the
/// double of the same value; printed as itself, `0.1::real` would not equal its own literal.
fn pg_float_literals(expr: Expr) -> Result<Expr> {
    let pg_float = |v: f64| {
        if v.is_finite() {
            lit(v)
        } else {
            Expr::Cast(Cast::new(Box::new(lit(v.to_string())), DataType::Float64))
        }
    };
    Ok(expr
        .transform(|e| {
            Ok(match e {
                Expr::Literal(ScalarValue::Float32(Some(v)), _) => {
                    Transformed::yes(pg_float(f64::from(v)))
                }
                Expr::Literal(ScalarValue::Float64(Some(v)), _) if !v.is_finite() => {
                    Transformed::yes(pg_float(v))
                }
                e => Transformed::no(e),
            })
        })?
        .data)
}

/// The unparser writes every timestamp literal as `CAST('…' AS TIMESTAMP)`, which drops a
/// timestamptz's offset: a leaf whose TimeZone is the session's would read the instant in that
/// zone. A cast from its text to a zoned timestamp is written `AS TIMESTAMP WITH TIME ZONE`.
fn pg_timestamptz_literals(expr: Expr) -> Result<Expr> {
    Ok(expr
        .transform(|e| {
            Ok(match e {
                Expr::Literal(value, _)
                    if !value.is_null()
                        && matches!(value.data_type(), DataType::Timestamp(_, Some(_)))
                        // ±infinity: pgtypes::for_leaves writes them.
                        && !matches!(
                            value,
                            ScalarValue::TimestampMicrosecond(Some(i64::MAX | i64::MIN), _)
                        ) =>
                {
                    let to = value.data_type();
                    let text = value.cast_to(&DataType::Utf8)?;
                    Transformed::yes(Expr::Cast(Cast::new(Box::new(lit(text)), to)))
                }
                e => Transformed::no(e),
            })
        })?
        .data)
}

/// Strips table qualifiers: the leaf relation and the segment schema both use bare column names.
pub(crate) fn unqualified(expr: &Expr) -> Result<Expr> {
    Ok(expr
        .clone()
        .transform(|e| {
            Ok(match e {
                Expr::Column(c) if c.relation.is_some() => {
                    Transformed::yes(Expr::Column(DfColumn::new_unqualified(c.name)))
                }
                e => Transformed::no(e),
            })
        })?
        .data)
}

fn count_exec(rows: u64) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "count",
        DataType::UInt64,
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(UInt64Array::from(vec![rows]))],
    )?;
    Ok(MemorySourceConfig::try_new_exec(
        &[vec![batch]],
        schema,
        None,
    )?)
}

pub(crate) fn external(e: impl Into<anyhow::Error>) -> DataFusionError {
    let source = e.into();
    DataFusionError::External(Box::new(Failure {
        message: message(&source),
        source,
    }))
}

/// A strata error inside DataFusion. pgwire reports an error in a result stream by its Display
/// alone, so Display carries the whole chain; the source keeps the original error, so the
/// SQLSTATE of a leaf's error reaches the client (server.rs).
#[derive(Debug)]
struct Failure {
    message: String,
    source: anyhow::Error,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Failure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

/// The error and its sources, as `{:#}` writes them, but without a source whose message the text
/// already holds: tokio-postgres and deadpool errors include their source in their own message,
/// and `{:#}` would repeat it.
pub(crate) fn message(e: &anyhow::Error) -> String {
    let mut text = String::new();
    for cause in e.chain() {
        // DataFusion's name for what failed ("UPDATE operation on table 't'"), which Postgres
        // would not print; the cause follows.
        if let Some(DataFusionError::Context(..)) = cause.downcast_ref() {
            continue;
        }
        let cause = cause.to_string();
        // DataFusion's wrapper of strata's own errors (Refusal); its cause follows.
        let cause = cause.strip_prefix("External error: ").unwrap_or(&cause);
        if !text.contains(cause) {
            if !text.is_empty() {
                text.push_str(": ");
            }
            text.push_str(cause);
        }
    }
    text
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{
        Date32Array, Int32Array, StringArray, TimestampMicrosecondArray,
    };
    use datafusion::logical_expr::scalar_subquery;
    use datafusion::prelude::{col, lit};

    use super::*;

    const ID: &[(&str, PgType)] = &[("id", PgType::Int8)];

    /// `partitions` partitions on one leaf, none split.
    fn map(partitions: usize) -> PartitionMap {
        PartitionMap::new(vec![0; partitions], partitions)
    }

    fn one(value: i64) -> BTreeSet<usize> {
        BTreeSet::from([map(8).route(&[ShardValue::Int(value)])])
    }

    #[test]
    fn equality_on_shard_key_pins_one_partition() {
        let filters = [col("id").eq(lit(42_i64))];
        assert_eq!(prune(&filters, ID, &map(8)), Some(one(42)));
        let reversed = [lit(42_i64).eq(col("id"))];
        assert_eq!(prune(&reversed, ID, &map(8)), Some(one(42)));
    }

    // The insert path hashes the stored value and the read path hashes the literal; if the two
    // disagree, a point query silently misses its row.
    #[test]
    fn write_path_and_read_path_pick_the_same_partition() {
        let stored: ArrayRef = Arc::new(Int32Array::from(vec![42]));
        let written = map(8).route(&[shard_value_at(&stored, 0, PgType::Int4).unwrap()]);
        for literal in [lit(42_i32), lit(42_i64), lit(42_u8)] {
            let filters = [col("id").eq(literal)];
            assert_eq!(
                prune(&filters, &[("id", PgType::Int4)], &map(8)),
                Some(BTreeSet::from([written]))
            );
        }
    }

    // A char(n) is stored padded and compared by its key: `c = 'ab  '` reads as
    // `strata_bpchar_key(c) = 'ab'`, which must pick the partition of the row the leaves hold as
    // 'ab  ', written as 'ab' or 'ab  ' alike.
    #[test]
    fn a_char_key_picks_its_partition_without_trailing_spaces() {
        let ty = PgType::Bpchar { len: Some(4) };
        let route = |v: &str| {
            let stored: ArrayRef = Arc::new(StringArray::from(vec![v]));
            map(1 << 20).route(&[shard_value_at(&stored, 0, ty).unwrap()])
        };
        assert_eq!(route("ab  "), route("ab"));
        let filters = [crate::bpchar::bpchar_key()
            .call(vec![col("k")])
            .eq(lit("ab"))];
        assert_eq!(
            prune(&filters, &[("k", ty)], &map(1 << 20)),
            Some(BTreeSet::from([route("ab")]))
        );
    }

    // Dates and timestamps reach the sink as the table's Arrow types and the scan as literals
    // DataFusion folded to those types.
    #[test]
    fn dates_and_timestamps_pick_the_same_partition_both_ways() {
        let us = 951_827_696_500_000_i64;
        let utc = Some(Arc::from("UTC"));
        let cases: [(ArrayRef, PgType, ScalarValue); 3] = [
            (
                Arc::new(Date32Array::from(vec![11_016])),
                PgType::Date,
                ScalarValue::Date32(Some(11_016)),
            ),
            (
                Arc::new(TimestampMicrosecondArray::from(vec![us])),
                PgType::Timestamp,
                ScalarValue::TimestampMicrosecond(Some(us), None),
            ),
            (
                Arc::new(TimestampMicrosecondArray::from(vec![us]).with_timezone("UTC")),
                PgType::TimestampTz,
                ScalarValue::TimestampMicrosecond(Some(us), utc),
            ),
        ];
        for (stored, ty, literal) in cases {
            let written = map(1 << 20).route(&[shard_value_at(&stored, 0, ty).unwrap()]);
            let filters = [col("k").eq(lit(literal))];
            assert_eq!(
                prune(&filters, &[("k", ty)], &map(1 << 20)),
                Some(BTreeSet::from([written])),
                "{ty:?}"
            );
        }
    }

    // An inet or cidr is written, pruned on and moved (rebalance's move_rows, which reads the
    // leaf's text of it) by the key strata holds of it.
    #[test]
    fn inet_and_cidr_keys_pick_one_partition_written_read_and_moved() {
        for (text, ty) in [
            ("1.2.3.4", PgType::Inet),
            ("1.2.3.4/24", PgType::Inet),
            ("::ffff:1.2.3.4", PgType::Inet),
            ("10/8", PgType::Cidr),
            ("2001:db8::/32", PgType::Cidr),
        ] {
            let key = crate::inet::canonical(text, ty == PgType::Cidr).unwrap();
            let shown = crate::inet::show_key(&key).unwrap();
            assert_eq!(
                crate::inet::canonical(&shown, false).unwrap(),
                key,
                "{text}"
            );
            let stored: ArrayRef = Arc::new(StringArray::from(vec![key.as_str()]));
            let written = map(1 << 20).route(&[shard_value_at(&stored, 0, ty).unwrap()]);
            let filters = [col("k").eq(lit(key.as_str()))];
            assert_eq!(
                prune(&filters, &[("k", ty)], &map(1 << 20)),
                Some(BTreeSet::from([written])),
                "{text}"
            );
        }
    }

    #[test]
    fn in_list_and_conjunctions_intersect() {
        let filters = [
            col("id").in_list(vec![lit(1_i64), lit(2_i64)], false),
            col("id").eq(lit(2_i64)),
        ];
        assert_eq!(prune(&filters, ID, &map(8)), Some(one(2)));
        let disjoint = [col("id").eq(lit(1_i64)), col("id").eq(lit(2_i64))];
        assert_eq!(prune(&disjoint, ID, &map(8)), Some(BTreeSet::new()));
    }

    // A row's partition depends on every key column: pinning some of them pins nothing.
    #[test]
    fn a_composite_key_prunes_only_when_every_column_is_pinned() {
        const KEY: &[(&str, PgType)] = &[("a", PgType::Int4), ("b", PgType::Text)];
        let at = |a: i64, b: &str| map(64).route(&[ShardValue::Int(a), ShardValue::Text(b)]);
        let both = [col("b").eq(lit("x")), col("a").eq(lit(1_i32))];
        assert_eq!(
            prune(&both, KEY, &map(64)),
            Some(BTreeSet::from([at(1, "x")]))
        );
        let only_a = [col("a").eq(lit(1_i32))];
        assert_eq!(prune(&only_a, KEY, &map(64)), None);
        let only_b = [col("b").eq(lit("x"))];
        assert_eq!(prune(&only_b, KEY, &map(64)), None);
        // An IN list on one column and an equality on the other: one partition per pair.
        let lists = [
            col("a").in_list(vec![lit(1_i32), lit(2_i32)], false),
            col("b").in_list(vec![lit("x"), lit("y")], false),
        ];
        let want = BTreeSet::from([at(1, "x"), at(1, "y"), at(2, "x"), at(2, "y")]);
        assert_eq!(prune(&lists, KEY, &map(64)), Some(want));
    }

    // Combinations that reach every partition cannot narrow the scan; enumerating the rest of a
    // large product would only cost time.
    #[test]
    fn combinations_stop_once_every_partition_is_reached() {
        const KEY: &[(&str, PgType)] = &[("a", PgType::Int8), ("b", PgType::Int8)];
        let many = |column| col(column).in_list((0..100_000_i64).map(lit).collect(), false);
        assert_eq!(prune(&[many("a"), many("b")], KEY, &map(8)), None);
    }

    // `id IN (1, 2, 3)` reaches the scan as `id = 1 OR id = 2 OR id = 3`.
    #[test]
    fn or_of_key_equalities_unions_partitions() {
        let chain = [col("id")
            .eq(lit(1_i64))
            .or(col("id").eq(lit(2_i64)))
            .or(col("id").eq(lit(3_i64)))];
        let want: BTreeSet<usize> = [1, 2, 3].into_iter().flat_map(one).collect();
        assert_eq!(prune(&chain, ID, &map(8)), Some(want));
        let mixed = [col("id").eq(lit(1_i64)).or(col("user_id").eq(lit(2_i64)))];
        assert_eq!(prune(&mixed, ID, &map(8)), None);
    }

    #[test]
    fn filters_that_do_not_pin_the_key_scan_everything() {
        let other_column = [col("user_id").eq(lit(1_i64))];
        assert_eq!(prune(&other_column, ID, &map(8)), None);
        let range = [col("id").gt(lit(1_i64))];
        assert_eq!(prune(&range, ID, &map(8)), None);
        let negated = [col("id").in_list(vec![lit(1_i64)], true)];
        assert_eq!(prune(&negated, ID, &map(8)), None);
        let wrong_family = [col("id").eq(lit("42"))];
        assert_eq!(prune(&wrong_family, ID, &map(8)), None);
    }

    #[test]
    fn pushed_filters_keep_their_precedence() {
        let filters = [
            col("a").eq(lit(1_i64)).or(col("b").eq(lit(2_i64))),
            col("c").eq(lit(3_i64)),
        ];
        // Without the outer parentheses per filter, `a OR b AND c` would bind as `a OR (b AND c)`.
        let sql = exact_where(&filters).unwrap();
        assert_eq!(sql, r#" WHERE ((("a" = 1) OR ("b" = 2))) AND (("c" = 3))"#);
    }

    // Unparsed as is, these are the bare words `inf` and `NaN`: column names to Postgres.
    #[test]
    fn non_finite_floats_reach_postgres_as_values() {
        let sql = |v: f64| to_pg_sql(&col("v").eq(lit(v))).unwrap();
        assert_eq!(
            sql(f64::INFINITY),
            r#"(("v" = CAST('inf' AS DOUBLE PRECISION)))"#
        );
        assert_eq!(
            sql(f64::NEG_INFINITY),
            r#"(("v" = CAST('-inf' AS DOUBLE PRECISION)))"#
        );
        assert_eq!(
            sql(f64::NAN),
            r#"(("v" = CAST('NaN' AS DOUBLE PRECISION)))"#
        );
        let real = to_pg_sql(&col("v").eq(lit(f32::NAN))).unwrap();
        assert_eq!(real, r#"(("v" = CAST('NaN' AS DOUBLE PRECISION)))"#);
    }

    // A scalar subquery reaching the aggregation pushdown was swallowed with its Filter, and the
    // partial aggregate could not evaluate it.
    #[test]
    fn subqueries_are_not_translated() {
        let subquery = scalar_subquery(Arc::new(
            datafusion::logical_expr::LogicalPlanBuilder::empty(true)
                .project(vec![lit(1_i64)])
                .unwrap()
                .build()
                .unwrap(),
        ));
        assert!(to_pg_sql(&col("v").gt(subquery)).is_err());
    }

    // Postgres widens the real column to double precision for the comparison; the literal must
    // be that double, or a stored 0.1::real matches nothing.
    #[test]
    fn real_literals_keep_their_exact_value() {
        let sql = to_pg_sql(&col("v").eq(lit(0.1_f32))).unwrap();
        assert_eq!(sql, r#"(("v" = 0.10000000149011612))"#);
    }

    // An error in a result stream reaches the client as the DataFusion error's Display alone, so
    // it must name the cause, not just the node (T6: "External error: leaf …" and nothing more);
    // and the original error must stay reachable, for server.rs to send a leaf's SQLSTATE.
    #[test]
    fn errors_inside_datafusion_keep_message_and_source() {
        let cause = std::io::Error::other("no free connection");
        let e = external(anyhow::Error::new(cause).context("leaf strata-leaf1:5432"));
        assert_eq!(
            e.to_string(),
            "External error: leaf strata-leaf1:5432: no free connection"
        );
        let e = anyhow::Error::from(e);
        assert!(
            e.chain()
                .any(|c| c.downcast_ref::<std::io::Error>().is_some())
        );
        let plain = external(anyhow::Error::new(std::io::Error::other("refused")));
        assert!(
            anyhow::Error::from(plain)
                .chain()
                .any(|c| c.downcast_ref::<std::io::Error>().is_some())
        );
    }

    // tokio-postgres errors write their source into their own message and also return it as the
    // source, so `{:#}` told clients "Connection refused" twice.
    #[test]
    fn messages_do_not_repeat_sources() {
        #[derive(Debug)]
        struct Connect(std::io::Error);
        impl fmt::Display for Connect {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "error connecting to server: {}", self.0)
            }
        }
        impl std::error::Error for Connect {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        let refused =
            std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "Connection refused");
        let e = anyhow::Error::new(Connect(refused)).context("leaf strata-leaf2:5432");
        assert_eq!(
            format!("{e:#}"),
            "leaf strata-leaf2:5432: error connecting to server: Connection refused: \
             Connection refused"
        );
        assert_eq!(
            message(&e),
            "leaf strata-leaf2:5432: error connecting to server: Connection refused"
        );
    }

    fn upsert(sql: &str) -> anyhow::Result<Upsert> {
        let dialect = sqlparser::dialect::PostgreSqlDialect {};
        let sqlparser::ast::Statement::Insert(insert) = Parser::parse_sql(&dialect, sql)?.remove(0)
        else {
            panic!("not an INSERT: {sql}");
        };
        Upsert::new(
            insert.on.expect("ON CONFLICT"),
            insert.table_alias.map(|a| a.alias),
        )
    }

    // The leaves run the clause as written: whatever would mean something else there, or differ
    // between the leaves that run it, must be refused before any of them does.
    #[test]
    fn on_conflict_is_refused_where_the_leaves_would_run_it_otherwise() {
        let table = |shard_key: &[&str], columnstore| TableDef {
            name: "t".to_owned(),
            shard_key: shard_key.iter().map(|k| k.to_string()).collect(),
            keyless: false,
            columns: Vec::new(),
            columnstore,
            sort_key: Vec::new(),
            incarnation: 1,
            created: 1,
        };
        let (sharded, reference) = (table(&["k"], false), table(&[], false));
        let functions = SessionContext::new().state().scalar_functions().clone();
        let check = |sql: &str, def: &TableDef| {
            upsert(sql)
                .and_then(|u| u.check(def, &functions))
                .map_err(|e| e.to_string())
        };
        let refused = |sql: &str, def: &TableDef, why: &str| match check(sql, def) {
            Ok(()) => panic!("took {sql}"),
            Err(e) => assert!(e.contains(why), "{sql}: {e}"),
        };
        let base = "INSERT INTO t AS u VALUES (1, 2) ON CONFLICT (k) DO ";
        for def in [&sharded, &reference] {
            check(&format!("{base}NOTHING"), def).unwrap();
            check(
                &format!("{base}UPDATE SET n = upper(u.v) || EXCLUDED.v"),
                def,
            )
            .unwrap();
            refused(&format!("{base}UPDATE SET n = $1"), def, "parameters ($1)");
            refused(
                &format!("{base}UPDATE SET n = EXCLUDED.n WHERE u.n IN (SELECT 1)"),
                def,
                "subqueries",
            );
        }
        refused(&format!("{base}UPDATE SET K = 1"), &sharded, "shard key k");
        refused(
            &format!("{base}UPDATE SET (n, k) = (1, 2)"),
            &sharded,
            "shard key k",
        );
        check(&format!("{base}UPDATE SET \"K\" = 1"), &sharded).unwrap();
        // A sharded row is written by one leaf; a reference row by all of them.
        check(&format!("{base}UPDATE SET n = now()"), &sharded).unwrap();
        for f in ["now()", "random()", "pg_backend_pid()"] {
            refused(
                &format!("{base}UPDATE SET n = {f}"),
                &reference,
                "may differ in each copy",
            );
        }
        refused(
            &format!("{base}NOTHING"),
            &table(&["k"], true),
            "columnstore table t",
        );
    }
}
