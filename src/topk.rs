//! Top-k pushdown (design.md D48): `ORDER BY … LIMIT n` over one distributed table. Each
//! partition's leaf returns its first n hot rows in that order, not all of them, and DataFusion's
//! sort keeps the first n of what the partitions return. On a leaf with an HNSW or IVFFlat index,
//! pgvector answers `ORDER BY v <-> '[…]' LIMIT n` from it, and with an HNSW index, so do the
//! segments of a columnstore table, from graphs of their own (D49); other segment rows are read as
//! before.
//!
//! A filtered `LIMIT n` without ORDER BY over a columnstore table is the same with no order: the
//! leaves and workers return the first n rows the filters keep (D50).

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::{TableType, provider_as_source, source_as_provider};
use datafusion::error::Result;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{
    Expr, FetchType, Limit, LogicalPlan, Projection, SkipType, Sort, SortExpr,
    TableProviderFilterPushDown, TableScan,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::physical_plan::ExecutionPlan;

use crate::hnsw;
use crate::scan::Ann;
use crate::settings::LeafSettings;
use crate::table::{DistributedTable, exact_where, reads_aggregator_only, to_pg_sql, unqualified};
use crate::types::{PgType, TableDef};
use crate::vector::Metric;

#[derive(Debug)]
pub struct TopKPushdown;

impl OptimizerRule for TopKPushdown {
    fn name(&self) -> &str {
        "strata_top_k_pushdown"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let rewritten = match &plan {
            LogicalPlan::Sort(sort) => match sort.fetch {
                Some(fetch) => pushdown(&sort.input, &sort.expr, fetch, false)?.map(|input| {
                    LogicalPlan::Sort(Sort {
                        input: Arc::new(input),
                        ..sort.clone()
                    })
                }),
                None => None,
            },
            // A worker reads segments ahead of the aggregator's pulls, by as much as gRPC's flow
            // control lets small filtered batches through: half a table before a LIMIT met
            // elsewhere cancels it. Leaf queries of a rowstore table stream until cancelled, as
            // D14 has them.
            LogicalPlan::Limit(limit) if matches!(*limit.input, LogicalPlan::Filter(_)) => {
                match (limit.get_skip_type()?, limit.get_fetch_type()?) {
                    (SkipType::Literal(skip), FetchType::Literal(Some(fetch))) => {
                        pushdown(&limit.input, &[], skip + fetch, true)?.map(|input| {
                            LogicalPlan::Limit(Limit {
                                input: Arc::new(input),
                                ..limit.clone()
                            })
                        })
                    }
                    _ => None,
                }
            }
            _ => None,
        };
        Ok(match rewritten {
            Some(plan) => Transformed::yes(plan),
            None => Transformed::no(plan),
        })
    }
}

/// `plan` with the leaves taking its top `fetch` in `keys`, or `None` when they cannot: `plan` is
/// `[Projection] → [Filter] → TableScan(DistributedTable)`, every key of an order the leaves and
/// DataFusion agree on, and every filter one the leaves apply, which they must before their LIMIT.
fn pushdown(
    plan: &LogicalPlan,
    keys: &[SortExpr],
    fetch: usize,
    columnstore_only: bool,
) -> Result<Option<LogicalPlan>> {
    let mut input = plan;
    let mut projection = None;
    if let LogicalPlan::Projection(p) = input {
        projection = Some(p);
        input = p.input.as_ref();
    }
    let mut predicate = None;
    if let LogicalPlan::Filter(filter) = input {
        predicate = Some(&filter.predicate);
        input = filter.input.as_ref();
    }
    let LogicalPlan::TableScan(scan) = input else {
        return Ok(None);
    };
    if scan.fetch.is_some() {
        return Ok(None);
    }
    let provider = source_as_provider(&scan.source)?;
    let Some(table) = provider.downcast_ref::<DistributedTable>() else {
        return Ok(None);
    };
    if columnstore_only && !table.def.columnstore {
        return Ok(None);
    }

    let mut order = Vec::with_capacity(keys.len());
    for key in keys {
        let expr = match projection {
            Some(p) => below(&key.expr, p)?,
            None => key.expr.clone(),
        };
        let expr = unqualified(&expr.unalias_nested().data)?;
        if !orderable(&expr, &table.def) {
            return Ok(None);
        }
        order.push(SortExpr { expr, ..*key });
    }
    // Unqualified, as the physical planner passes them to `TopK::scan`.
    let mut filters = Vec::new();
    for filter in predicate
        .into_iter()
        .flat_map(|p| split_conjunction(p))
        .chain(&scan.filters)
    {
        let filter = unqualified(filter)?;
        if !filters.contains(&filter) {
            filters.push(filter);
        }
    }
    if filters
        .iter()
        .any(|f| reads_aggregator_only(&table.def, f) || to_pg_sql(f).is_err())
    {
        return Ok(None);
    }

    let source = provider_as_source(Arc::new(TopK {
        table: table.clone(),
        order,
        fetch,
        filters,
    }));
    let rewritten = plan.clone().transform_down(|node| {
        Ok(match node {
            LogicalPlan::TableScan(scan) => Transformed::new(
                LogicalPlan::TableScan(TableScan {
                    source: source.clone(),
                    ..scan
                }),
                true,
                TreeNodeRecursion::Stop,
            ),
            node => Transformed::no(node),
        })
    })?;
    Ok(Some(rewritten.data))
}

/// `expr`, over the outputs of `projection`, as the expressions they are of its input.
fn below(expr: &Expr, projection: &Projection) -> Result<Expr> {
    Ok(expr
        .clone()
        .transform(|e| {
            Ok(match e {
                Expr::Column(c) => match projection.schema.maybe_index_of_column(&c) {
                    Some(i) => Transformed::yes(projection.expr[i].clone().unalias()),
                    None => Transformed::no(Expr::Column(c)),
                },
                e => Transformed::no(e),
            })
        })?
        .data)
}

/// Whether the leaves order rows by `expr` as DataFusion does: a column of a type both compare
/// alike (text bytewise, as the leaves' pg_c_utf8 collation does; NaN after every other float), or
/// a distance between vectors, which strata computes bit for bit as the leaves' pgvector does
/// (vector.rs). Other expressions could compute to other values on the leaves.
fn orderable(expr: &Expr, def: &TableDef) -> bool {
    let column = |e: &Expr| match e {
        Expr::Column(c) => def.columns.iter().find(|col| col.name == c.name),
        _ => None,
    };
    match expr {
        Expr::ScalarFunction(f) if crate::vector::is_distance(f.func.name()) => {
            f.args.iter().all(|arg| match arg {
                Expr::Literal(value, _) => crate::vector::is_vector(&value.data_type()),
                arg => column(arg).is_some_and(|c| matches!(c.ty, PgType::Vector { .. })),
            })
        }
        // An enum's keys order as its labels do (enums.rs).
        expr => column(expr).is_some_and(|c| {
            matches!(c.ty, PgType::Enum { .. })
                || (!c.ty.aggregator_only() && !matches!(c.ty, PgType::Vector { .. }))
        }),
    }
}

/// A distributed table read for a top-k: each partition's hot rows are its first `fetch` in
/// `order` among those the `filters` keep.
struct TopK {
    table: DistributedTable,
    order: Vec<SortExpr>,
    fetch: usize,
    filters: Vec<Expr>,
}

impl fmt::Debug for TopK {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TopK")
            .field("table", &self.table.def.name)
            .field("fetch", &self.fetch)
            .finish()
    }
}

#[async_trait]
impl TableProvider for TopK {
    fn schema(&self) -> SchemaRef {
        self.table.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // A filter pushed in after the rule ran: the leaves' first n rows might not be the first
        // n that pass it.
        let mut pushed_in = filters.iter().map(unqualified);
        if pushed_in.any(|f| f.map_or(true, |f| !self.filters.contains(&f))) {
            return self.table.scan(state, projection, filters, limit).await;
        }
        let keys = self
            .order
            .iter()
            .map(|key| {
                Ok(format!(
                    "{} {} NULLS {}",
                    to_pg_sql(&key.expr)?,
                    if key.asc { "ASC" } else { "DESC" },
                    if key.nulls_first { "FIRST" } else { "LAST" }
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let order = if keys.is_empty() {
            String::new()
        } else {
            format!(" ORDER BY {}", keys.join(", "))
        };
        let clauses = format!(
            "{}{order} LIMIT {}",
            exact_where(&self.filters)?,
            self.fetch
        );
        self.table.partition_scan(
            state,
            projection,
            &self.filters,
            &clauses,
            clauses.clone(),
            true,
            &self.order,
            Some(self.fetch),
            self.ann(state),
        )
    }
}

impl TopK {
    /// What segment graphs and lists answer, for a columnstore table ordered as an HNSW or
    /// IVFFlat index orders: by one ascending distance from a vector column to a vector
    /// (`v <-> '[…]'`; pgvector's indexes do not answer `'[…]' <-> v`). Whether the index exists
    /// is up to each partition's leaf (scan.rs). pgvector's iterative scans go on until the LIMIT
    /// is met among the rows the filters keep; a graph or lists meet it without filters by
    /// searching for that many rows, and with them are not used.
    fn ann(&self, state: &dyn Session) -> Option<Ann> {
        if !self.table.def.columnstore {
            return None;
        }
        let [key] = &self.order[..] else {
            return None;
        };
        if !key.asc || key.nulls_first {
            return None;
        }
        let Expr::ScalarFunction(f) = &key.expr else {
            return None;
        };
        let metric = Metric::of_function(f.func.name()).filter(|m| m.opclass().is_some())?;
        let [Expr::Column(column), Expr::Literal(value, _)] = &f.args[..] else {
            return None;
        };
        let column = self
            .table
            .def
            .columns
            .iter()
            .find(|c| c.name == column.name)?;
        let query = crate::vector::literal(value)?;
        let settings: Arc<LeafSettings> = state.config().get_extension().unwrap_or_default();
        let filtered = !self.filters.is_empty();
        let iterative = settings.get("hnsw.iterative_scan") != "off";
        let ef = match iterative && filtered {
            true => 0,
            false => {
                let ef: usize = settings.get("hnsw.ef_search").parse().ok()?;
                if iterative { ef.max(self.fetch) } else { ef }
            }
        };
        let iterative = settings.get("ivfflat.iterative_scan") != "off";
        let (probes, max_probes) = match iterative && filtered {
            true => (0, 0),
            false => (
                settings.get("ivfflat.probes").parse().ok()?,
                match iterative {
                    true => settings.get("ivfflat.max_probes").parse().ok()?,
                    false => 0,
                },
            ),
        };
        if ef == 0 && probes == 0 {
            return None;
        }
        Some(Ann {
            key: hnsw::key(column.attnum, metric),
            metric,
            query,
            ef,
            probes,
            max_probes,
            fetch: self.fetch,
        })
    }
}
