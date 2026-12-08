//! Join pushdown (D30): a join of sharded rowstore tables and reference tables runs on the leaves.
//! Every partition holds a copy of each reference table, and the sharded tables are joined on their
//! shard keys (co-located, D51), so rows that join are in the same partition: each partition joins
//! its own rows, and the aggregator only gathers the joined rows.
//!
//! A tree of inner, left and right joins becomes `Projection → TableScan(JoinedTable)`. Each table
//! of the tree is read through a subquery that applies its filters, so that a filter on the
//! nullable side of an outer join stays with that side; join conditions go in ON.
//!
//! A tree with columnstore tables, whose segments are not on the leaves, is joined by the worker
//! beside each partition's leaf instead (D52): the aggregator reads each table's hot rows and
//! segment list there and sends them along.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, JoinType, NullEquality, TableReference};
use datafusion::datasource::{TableType, provider_as_source, source_as_provider};
use datafusion::error::Result;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{
    BinaryExpr, Expr, Join, LogicalPlan, LogicalPlanBuilder, Operator, TableProviderFilterPushDown,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;

use crate::cluster::quote_ident;
use crate::scan::{JoinRead, JoinTable, PartitionScanExec, SCHEMA, Scan, SegmentScan};
use crate::table::{
    DistributedTable, exact_where, leaf_sql, reads_aggregator_only, segment_predicate, to_pg_sql,
    unqualified,
};
use crate::types::{PgType, TableDef};
use crate::worker::{JoinShape, RemoteJoin};

#[derive(Debug)]
pub struct JoinPushdown;

impl OptimizerRule for JoinPushdown {
    fn name(&self) -> &str {
        "strata_join_pushdown"
    }

    // The whole tree at once, from its top join: the tree must hold the sharded table exactly once.
    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Join(join) = &plan else {
            return Ok(Transformed::no(plan));
        };
        Ok(match pushdown(join)? {
            Some(rewritten) => Transformed::yes(rewritten),
            None => Transformed::no(plan),
        })
    }
}

/// A join tree as the leaves run it.
enum Tree {
    Table {
        table: Box<DistributedTable>,
        /// How the plan above the table names it: the table, or its alias.
        qualifier: TableReference,
        filters: Vec<Expr>,
    },
    Join {
        left: Box<Tree>,
        right: Box<Tree>,
        join_type: JoinType,
        conditions: Vec<Expr>,
    },
}

impl Tree {
    /// The tree under `plan`, or `None` when part of it cannot run on the leaves.
    fn of(plan: &LogicalPlan) -> Option<Tree> {
        match plan {
            // Projection pruning leaves these between the joins; they only drop columns, which the
            // top join's schema has dropped too.
            LogicalPlan::Projection(projection)
                if projection.expr.iter().all(|e| matches!(e, Expr::Column(_))) =>
            {
                Tree::of(&projection.input)
            }
            LogicalPlan::Filter(filter) => match Tree::of(&filter.input)? {
                Tree::Table {
                    table,
                    qualifier,
                    mut filters,
                } => {
                    for predicate in split_conjunction(&filter.predicate) {
                        if !filters.contains(predicate) {
                            filters.push(predicate.clone());
                        }
                    }
                    Some(Tree::Table {
                        table,
                        qualifier,
                        filters,
                    })
                }
                // Filters above a join inside the tree are merged into it by the time this rule
                // runs; one that is not would need a subquery over the join.
                Tree::Join { .. } => None,
            },
            LogicalPlan::SubqueryAlias(alias) => match Tree::of(&alias.input)? {
                Tree::Table { table, filters, .. } => Some(Tree::Table {
                    table,
                    qualifier: alias.alias.clone(),
                    filters,
                }),
                Tree::Join { .. } => None,
            },
            LogicalPlan::TableScan(scan) => {
                if scan.fetch.is_some() {
                    return None;
                }
                let provider = source_as_provider(&scan.source).ok()?;
                let table = provider.downcast_ref::<DistributedTable>()?;
                if table.def.columnstore && !table.cluster.has_workers() {
                    // Segment rows are read by the aggregator alone.
                    return None;
                }
                Some(Tree::Table {
                    table: Box::new(table.clone()),
                    qualifier: scan.table_name.clone(),
                    filters: scan.filters.clone(),
                })
            }
            LogicalPlan::Join(join) => {
                if !matches!(
                    join.join_type,
                    JoinType::Inner | JoinType::Left | JoinType::Right
                ) || join.null_equality != NullEquality::NullEqualsNothing
                {
                    return None;
                }
                let left = Tree::of(&join.left)?;
                let right = Tree::of(&join.right)?;
                // Rows of reference tables only, which every partition has, that an outer join
                // keeps unmatched with rows of a sharded table, which each partition has its own
                // of, would come back once per partition: the kept side must hold a sharded table
                // when the other side does.
                let keeps_sharded = match join.join_type {
                    JoinType::Left => right.sharded() == 0 || left.sharded() > 0,
                    JoinType::Right => left.sharded() == 0 || right.sharded() > 0,
                    _ => true,
                };
                if !keeps_sharded {
                    return None;
                }
                let mut conditions: Vec<Expr> = join
                    .on
                    .iter()
                    .map(|(l, r)| l.clone().eq(r.clone()))
                    .collect();
                if let Some(filter) = &join.filter {
                    conditions.extend(split_conjunction(filter).into_iter().cloned());
                }
                Some(Tree::Join {
                    left: Box::new(left),
                    right: Box::new(right),
                    join_type: join.join_type,
                    conditions,
                })
            }
            _ => None,
        }
    }

    fn sharded(&self) -> usize {
        match self {
            Tree::Table { table, .. } => usize::from(!table.def.reference()),
            Tree::Join { left, right, .. } => left.sharded() + right.sharded(),
        }
    }

    /// Whether `expr` reads a column of a table of the tree no expression on the leaves may read
    /// (table::reads_aggregator_only).
    fn reads_aggregator_only(&self, expr: &Expr) -> bool {
        let mut tables = Vec::new();
        self.tables(&mut tables);
        crate::json::columns_off_leaf_operators(expr)
            .iter()
            .any(|c| {
                tables.iter().any(|t| {
                    matches!(t, Tree::Table { table, qualifier, .. }
                    if c.relation.as_ref() == Some(qualifier) && table.def.aggregator_only(&c.name))
                })
            })
    }

    fn tables<'a>(&'a self, out: &mut Vec<&'a Tree>) {
        match self {
            Tree::Table { .. } => out.push(self),
            Tree::Join { left, right, .. } => {
                left.tables(out);
                right.tables(out);
            }
        }
    }

    /// The tables whose rows every row of the join has: those not on the side of an outer join
    /// that may be NULL. A partition where one of them has no row joins to nothing.
    fn required<'a>(&'a self, out: &mut Vec<&'a Tree>) {
        match self {
            Tree::Table { .. } => out.push(self),
            Tree::Join {
                left,
                right,
                join_type,
                ..
            } => {
                if *join_type != JoinType::Right {
                    left.required(out);
                }
                if *join_type != JoinType::Left {
                    right.required(out);
                }
            }
        }
    }

    /// Every join condition of the tree.
    fn conditions<'a>(&'a self, out: &mut Vec<&'a Expr>) {
        if let Tree::Join {
            left,
            right,
            conditions,
            ..
        } = self
        {
            out.extend(conditions);
            left.conditions(out);
            right.conditions(out);
        }
    }

    /// The tree as the workers join it: tables by their index in `tables`, conditions over
    /// columns qualified by alias.
    fn shape(&self, tables: &[&Tree], aliases: &Aliases) -> Option<JoinShape> {
        Some(match self {
            Tree::Table { .. } => {
                JoinShape::Table(tables.iter().position(|t| std::ptr::eq(*t, self))?)
            }
            Tree::Join {
                left,
                right,
                join_type,
                conditions,
            } => JoinShape::Join {
                left: Box::new(left.shape(tables, aliases)?),
                right: Box::new(right.shape(tables, aliases)?),
                join_type: *join_type,
                conditions: conditions
                    .iter()
                    .map(|c| aliases.rename(c))
                    .collect::<Option<_>>()?,
            },
        })
    }

    /// The equalities between two columns in the join conditions, as (qualifier, column) pairs.
    fn equalities<'a>(&'a self, out: &mut Vec<(&'a Column, &'a Column)>) {
        if let Tree::Join {
            left,
            right,
            conditions,
            ..
        } = self
        {
            for condition in conditions {
                if let Expr::BinaryExpr(BinaryExpr {
                    left,
                    op: Operator::Eq,
                    right,
                }) = condition
                    && let (Expr::Column(l), Expr::Column(r)) = (left.as_ref(), right.as_ref())
                {
                    out.push((l, r));
                }
            }
            left.equalities(out);
            right.equalities(out);
        }
    }

    /// The FROM clause, with SCHEMA for the partition's schema; tables are named by `aliases`.
    fn from(&self, aliases: &Aliases) -> Option<String> {
        match self {
            Tree::Table {
                table,
                qualifier,
                filters,
            } => {
                // Every filter: the subquery is all that applies them now.
                if filters.iter().any(|f| reads_aggregator_only(&table.def, f)) {
                    return None;
                }
                let where_clause = exact_where(filters).ok()?;
                Some(format!(
                    "(SELECT * FROM {SCHEMA}.{}{where_clause}) AS {}",
                    quote_ident(&table.def.name),
                    quote_ident(aliases.get(qualifier)?)
                ))
            }
            Tree::Join {
                left,
                right,
                join_type,
                conditions,
            } => {
                let kind = match join_type {
                    JoinType::Inner => "JOIN",
                    JoinType::Left => "LEFT JOIN",
                    _ => "RIGHT JOIN",
                };
                if conditions.iter().any(|c| self.reads_aggregator_only(c)) {
                    return None;
                }
                let on = match conditions.as_slice() {
                    [] => "true".to_owned(),
                    _ => conditions
                        .iter()
                        .map(|c| aliases.sql(c))
                        .collect::<Option<Vec<_>>>()?
                        .join(" AND "),
                };
                Some(format!(
                    "({} {kind} {} ON {on})",
                    left.from(aliases)?,
                    right.from(aliases)?
                ))
            }
        }
    }
}

/// The leaf query's name for each table of the tree, by the plan's qualifier: `t0`, `t1`, ….
struct Aliases(HashMap<TableReference, String>);

impl Aliases {
    fn get(&self, qualifier: &TableReference) -> Option<&String> {
        self.0.get(qualifier)
    }

    /// `expr` as leaf SQL, its columns named by alias.
    fn sql(&self, expr: &Expr) -> Option<String> {
        leaf_sql(self.rename(expr)?).ok()
    }

    /// `expr`, its columns qualified by alias.
    fn rename(&self, expr: &Expr) -> Option<Expr> {
        let mut known = true;
        let renamed = expr
            .clone()
            .transform(|e| {
                Ok(match e {
                    Expr::Column(c) => match c.relation.as_ref().and_then(|r| self.get(r)) {
                        Some(alias) => Transformed::yes(Expr::Column(Column::new(
                            Some(TableReference::bare(alias.as_str())),
                            c.name,
                        ))),
                        None => {
                            known = false;
                            Transformed::no(Expr::Column(c))
                        }
                    },
                    e => Transformed::no(e),
                })
            })
            .ok()?
            .data;
        known.then_some(renamed)
    }
}

/// Whether the join conditions join every sharded table of `tables` to the others on its whole
/// shard key (D51): `a.k1 = b.k1 AND a.k2 = b.k2`, directly or through other sharded tables, the
/// columns of each place in the keys of one type. Equal values of one type hash alike (D3), so
/// rows that join are in one partition.
fn co_located(tree: &Tree, tables: &[&Tree]) -> bool {
    let sharded: Vec<(&TableReference, &TableDef)> = tables
        .iter()
        .filter_map(|t| match t {
            Tree::Table {
                table, qualifier, ..
            } if !table.def.reference() => Some((qualifier, table.def.as_ref())),
            _ => None,
        })
        .collect();
    if sharded.len() < 2 {
        return true;
    }
    // A keyless table's rows are anywhere: no key brings two tables' rows together.
    if sharded.iter().any(|(_, d)| d.keyless) {
        return false;
    }
    let keys: Vec<Vec<usize>> = sharded.iter().map(|(_, d)| d.shard_indices()).collect();
    let width = keys[0].len();
    let ty = |t: usize, place: usize| sharded[t].1.columns[keys[t][place]].ty;
    if keys.iter().any(|k| k.len() != width)
        || (0..width).any(|place| (1..sharded.len()).any(|t| ty(t, place) != ty(0, place)))
    {
        return false;
    }
    // Where `column` is in a sharded table's key: (table, place).
    let place_of = |column: &Column| {
        let t = sharded
            .iter()
            .position(|(q, _)| column.relation.as_ref() == Some(*q))?;
        let place = keys[t]
            .iter()
            .position(|&i| sharded[t].1.columns[i].name == column.name)?;
        Some((t, place))
    };
    let mut equalities = Vec::new();
    tree.equalities(&mut equalities);
    // Per key place, which tables the equalities connect: each must reach every other.
    (0..width).all(|place| {
        let mut group: Vec<usize> = (0..sharded.len()).collect();
        fn root(group: &mut [usize], t: usize) -> usize {
            if group[t] == t {
                t
            } else {
                let r = root(group, group[t]);
                group[t] = r;
                r
            }
        }
        for (l, r) in &equalities {
            if let (Some((a, pa)), Some((b, pb))) = (place_of(l), place_of(r))
                && pa == place
                && pb == place
            {
                let (ra, rb) = (root(&mut group, a), root(&mut group, b));
                group[ra] = rb;
            }
        }
        let first = root(&mut group, 0);
        (1..sharded.len()).all(|t| root(&mut group, t) == first)
    })
}

/// The rewritten plan, or `None` when the join cannot run on the leaves as a whole.
fn pushdown(join: &Join) -> Result<Option<LogicalPlan>> {
    let Some(tree) = Tree::of(&LogicalPlan::Join(join.clone())) else {
        return Ok(None);
    };
    if tree.sharded() == 0 {
        return Ok(None);
    }
    let mut tables = Vec::new();
    tree.tables(&mut tables);
    if !co_located(&tree, &tables) {
        return Ok(None);
    }
    let mut aliases = HashMap::new();
    let mut base = None;
    let mut others = Vec::new();
    let mut views = Vec::new();
    for (k, t) in tables.iter().enumerate() {
        let Tree::Table {
            table, qualifier, ..
        } = t
        else {
            unreachable!("tables() lists tables");
        };
        if aliases.insert(qualifier.clone(), format!("t{k}")).is_some() {
            return Ok(None);
        }
        views.extend(table.views.iter().cloned());
        if base.is_none() && !table.def.reference() {
            base = Some(table);
        } else {
            others.push(table.def.clone());
        }
    }
    let aliases = Aliases(aliases);
    let workers = tables
        .iter()
        .any(|t| matches!(t, Tree::Table { table, .. } if table.def.columnstore));
    let from = if workers {
        String::new()
    } else {
        let Some(from) = tree.from(&aliases) else {
            return Ok(None);
        };
        from
    };
    let base = base.expect("the tree holds a sharded table");
    // The partitions are pruned by the filters of each sharded table every joined row has.
    let mut required = Vec::new();
    tree.required(&mut required);
    let pruning: Vec<(DistributedTable, Vec<Expr>)> = required
        .iter()
        .filter_map(|t| match t {
            Tree::Table { table, filters, .. } if !table.def.reference() => {
                Some(((**table).clone(), filters.clone()))
            }
            _ => None,
        })
        .collect();

    // One output column per field of the join, in its order; the column's table gives the type.
    let mut columns = Vec::new();
    let mut types = Vec::new();
    let mut fields = Vec::new();
    for (k, (qualifier, field)) in join.schema.iter().enumerate() {
        let Some(qualifier) = qualifier else {
            return Ok(None);
        };
        let Some(Tree::Table { table, .. }) = tables
            .iter()
            .find(|t| matches!(t, Tree::Table { qualifier: q, .. } if q == qualifier))
        else {
            return Ok(None);
        };
        let Some(column) = table.def.columns.iter().find(|c| c.name == *field.name()) else {
            return Ok(None);
        };
        columns.push(format!(
            "{}.{}",
            quote_ident(aliases.get(qualifier).expect("every table has an alias")),
            quote_ident(&column.name)
        ));
        types.push(column.ty);
        fields.push(Field::new(
            column_name(k),
            field.data_type().clone(),
            field.is_nullable(),
        ));
    }

    let workers = if workers {
        let Some(workers) = WorkerJoin::new(&tree, &tables, &aliases, join, base)? else {
            return Ok(None);
        };
        Some(workers)
    } else {
        None
    };

    let joined = Arc::new(JoinedTable {
        base: (**base).clone(),
        pruning,
        others,
        views,
        from,
        workers,
        columns,
        types,
        schema: Arc::new(Schema::new(fields)),
    });
    let qualifier = TableReference::bare("__strata_join");
    let scan =
        LogicalPlanBuilder::scan(qualifier.clone(), provider_as_source(joined), None)?.build()?;
    // Same names and types as the join, so nothing above it notices.
    let outputs: Vec<Expr> = join
        .schema
        .iter()
        .enumerate()
        .map(|(k, (output_qualifier, field))| {
            Expr::Column(Column::new(Some(qualifier.clone()), column_name(k)))
                .alias_qualified(output_qualifier.cloned(), field.name())
        })
        .collect();
    Ok(Some(
        LogicalPlanBuilder::from(scan).project(outputs)?.build()?,
    ))
}

fn column_name(k: usize) -> String {
    format!("__strata_join_{k}")
}

/// A join the workers run (D52): what each table's hot rows are read with, and what the workers
/// make of them.
struct WorkerJoin {
    tables: Vec<WorkerTable>,
    remote: RemoteJoin,
    /// The tables, for the log and EXPLAIN.
    names: String,
}

struct WorkerTable {
    table: DistributedTable,
    /// The columns read of it.
    columns: Vec<usize>,
    filters: Vec<Expr>,
    hot_sql: String,
}

impl WorkerJoin {
    /// For `tree`, its `tables` named by `aliases` (`t<index>`), as `join` outputs them. `None`
    /// when an expression cannot travel to the workers.
    fn new(
        tree: &Tree,
        tables: &[&Tree],
        aliases: &Aliases,
        join: &Join,
        base: &DistributedTable,
    ) -> Result<Option<Self>> {
        let mut conditions = Vec::new();
        tree.conditions(&mut conditions);
        let mut worker_tables = Vec::with_capacity(tables.len());
        for t in tables {
            let Tree::Table {
                table,
                qualifier,
                filters,
            } = t
            else {
                unreachable!("tables() lists tables");
            };
            // The columns the join outputs, joins on or filters by: no other is decoded.
            let mut names: Vec<&str> = join
                .schema
                .iter()
                .filter(|(q, _)| *q == Some(qualifier))
                .map(|(_, field)| field.name().as_str())
                .collect();
            for column in conditions.iter().flat_map(|c| c.column_refs()) {
                if column.relation.as_ref() == Some(qualifier) {
                    names.push(&column.name);
                }
            }
            let filters = filters
                .iter()
                .map(unqualified)
                .collect::<Result<Vec<_>>>()?;
            let referenced: Vec<String> = filters
                .iter()
                .flat_map(|f| f.column_refs())
                .map(|c| c.name.clone())
                .collect();
            names.extend(referenced.iter().map(String::as_str));
            let mut columns: Vec<usize> = (0..table.def.columns.len())
                .filter(|&i| names.contains(&table.def.columns[i].name.as_str()))
                .collect();
            if columns.is_empty() {
                // A row of no column still counts; Postgres selects one column at least.
                columns.push(0);
            }
            let select = columns
                .iter()
                .map(|&i| quote_ident(&table.def.columns[i].name))
                .collect::<Vec<_>>()
                .join(", ");
            // The worker applies every filter again; these spare sending what they rule out.
            let pushed: Vec<String> = filters
                .iter()
                .filter(|f| !reads_aggregator_only(&table.def, f))
                .filter_map(|f| to_pg_sql(f).ok())
                .collect();
            let where_clause = if pushed.is_empty() {
                String::new()
            } else {
                format!(" WHERE {}", pushed.join(" AND "))
            };
            worker_tables.push(WorkerTable {
                table: (**table).clone(),
                hot_sql: format!(
                    "SELECT {select} FROM {SCHEMA}.{}{where_clause}",
                    quote_ident(&table.def.name)
                ),
                columns,
                filters,
            });
        }
        let Some(shape) = tree.shape(tables, aliases) else {
            return Ok(None);
        };
        let mut outputs = Vec::with_capacity(join.schema.fields().len());
        for (qualifier, field) in join.schema.iter() {
            let Some(alias) = qualifier.and_then(|q| aliases.get(q)) else {
                return Ok(None);
            };
            outputs.push(Expr::Column(Column::new(
                Some(TableReference::bare(alias.as_str())),
                field.name(),
            )));
        }
        let specs: Vec<(&TableDef, Vec<usize>, Vec<Expr>)> = worker_tables
            .iter()
            .map(|t| (t.table.def.as_ref(), t.columns.clone(), t.filters.clone()))
            .collect();
        let Some(remote) = RemoteJoin::new(&base.def.name, &specs, &shape, &outputs) else {
            return Ok(None);
        };
        let names = worker_tables
            .iter()
            .map(|t| t.table.def.name.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        Ok(Some(Self {
            tables: worker_tables,
            remote,
            names,
        }))
    }

    fn read(&self, state: &dyn Session, selected: Vec<usize>) -> Result<JoinRead> {
        let tables = self
            .tables
            .iter()
            .map(|t| {
                let def = &t.table.def;
                Ok(JoinTable {
                    def: def.clone(),
                    hot_sql: t.hot_sql.clone(),
                    schema: Arc::new(t.table.schema.project(&t.columns)?),
                    types: t.columns.iter().map(|&i| def.columns[i].ty).collect(),
                    table_schema: t.table.schema.clone(),
                    predicate: if def.columnstore {
                        segment_predicate(state, &t.table.schema, &t.filters)?
                    } else {
                        None
                    },
                })
            })
            .collect::<Result<_>>()?;
        Ok(JoinRead {
            tables,
            remote: self.remote.clone(),
            selected,
        })
    }
}

/// The rows of a join tree, each partition's joined on its leaf.
struct JoinedTable {
    /// A sharded table of the tree, the one the scan is named after.
    base: DistributedTable,
    /// The sharded tables every joined row has, with their filters: a partition one of them
    /// rules out joins to nothing.
    pruning: Vec<(DistributedTable, Vec<Expr>)>,
    /// The tree's other tables, checked on the leaves along with `base` (Guard): a table dropped
    /// or recreated through another aggregator would be read by the old definition.
    others: Vec<Arc<TableDef>>,
    /// The views the tree's tables are read through, checked likewise.
    views: Vec<(String, i64)>,
    /// The leaf query's FROM clause; empty when the workers join.
    from: String,
    workers: Option<WorkerJoin>,
    /// Each output column as the leaf query selects it.
    columns: Vec<String>,
    types: Vec<PgType>,
    schema: SchemaRef,
}

impl fmt::Debug for JoinedTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinedTable")
            .field("from", &self.from)
            .finish()
    }
}

#[async_trait]
impl TableProvider for JoinedTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        // Filters above the join, over columns of several tables, stay on the aggregator.
        Ok(vec![
            TableProviderFilterPushDown::Unsupported;
            filters.len()
        ])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let selected: Vec<usize> = match projection {
            Some(p) => p.clone(),
            None => (0..self.columns.len()).collect(),
        };
        let schema = Arc::new(self.schema.project(&selected)?);
        let map = self.base.cluster.map();
        let mut partitions: Vec<usize> = (0..map.len()).collect();
        for (table, filters) in &self.pruning {
            let theirs = table.target_partitions(&map, filters);
            partitions.retain(|p| theirs.contains(p));
        }
        if partitions.is_empty() {
            return Ok(Arc::new(EmptyExec::new(schema)));
        }
        let select: Vec<&str> = selected.iter().map(|&k| self.columns[k].as_str()).collect();
        let types = selected.iter().map(|&k| self.types[k]).collect();
        let base = &self.base;
        let (pushed, join) = match &self.workers {
            Some(workers) => (
                format!(" FROM {} JOIN on the workers", workers.names),
                Some(workers.read(state, selected)?),
            ),
            None => (
                format!(" FROM {}", self.from.replace(SCHEMA, "{schema}")),
                None,
            ),
        };
        // Segments are read only by the workers, for `join`.
        Ok(Arc::new(PartitionScanExec::new(Scan {
            def: base.def.clone(),
            segments: Arc::new(SegmentScan {
                def: base.def.clone(),
                table_schema: base.schema.clone(),
                projection: Vec::new(),
                schema: schema.clone(),
                rows: None,
                predicate: None,
                ann: None,
                storage: base.storage.clone(),
            }),
            remote: None,
            schema,
            types,
            hot_sql: format!("SELECT {} FROM {}", select.join(", "), self.from),
            enums: crate::roles::current().types.clone(),
            pushed,
            partial: false,
            partitions,
            map,
            snapshots: state.config().get_extension(),
            settings: state.config().get_extension(),
            cluster: base.cluster.clone(),
            joined: self.others.clone(),
            views: self.views.clone(),
            join,
        })))
    }
}
