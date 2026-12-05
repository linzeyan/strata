//! Aggregation pushdown: count / sum / avg / min / max over a distributed table run as partial
//! aggregates on the leaves, and DataFusion only merges the partials.
//!
//! `Aggregate → [Projection of columns] → [Filter] → TableScan(DistributedTable)` becomes
//! `Projection → Aggregate(merge) → TableScan(PartialAggregate)`. A PartialAggregate scan reads
//! each partition like a normal scan (one snapshot for the heap and the segment list), but the
//! leaf runs the aggregate over its hot rows, and segment rows, which only the aggregator can
//! read, are filtered there and turned into one partial row each.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, AsArray, Int64Array, RecordBatch, RecordBatchOptions};
use datafusion::arrow::compute::{cast, filter_record_batch, is_not_null};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, DFSchema, ScalarValue};
use datafusion::datasource::{TableType, provider_as_source, source_as_provider};
use datafusion::error::Result;
use datafusion::functions::expr_fn::coalesce;
use datafusion::functions_aggregate::expr_fn::{bool_and, bool_or, max, min, sum};
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{
    Aggregate, Cast, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder,
    TableProviderFilterPushDown, lit,
};
use datafusion::optimizer::push_down_filter::replace_cols_by_name;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::physical_expr::{PhysicalExpr, conjunction};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;

use crate::cluster::quote_ident;
use crate::scan::{PartitionScanExec, RELATION, Scan, SegmentRows, SegmentScan};
use crate::table::{DistributedTable, exact_where, reads_aggregator_only, to_pg_sql, unqualified};
use crate::types::{PgType, TableDef};
use crate::variance::{self, Kind};
use crate::worker::Remote;

#[derive(Debug)]
pub struct AggregatePushdown;

impl OptimizerRule for AggregatePushdown {
    fn name(&self) -> &str {
        "strata_aggregate_pushdown"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Aggregate(aggregate) = &plan else {
            return Ok(Transformed::no(plan));
        };
        let rewritten = match pushdown(aggregate)? {
            Some(rewritten) => Some(rewritten),
            None => pushdown_distinct(aggregate)?,
        };
        Ok(match rewritten {
            Some(rewritten) => Transformed::yes(rewritten),
            None => Transformed::no(plan),
        })
    }
}

/// DISTINCT aggregates of one argument, with count, sum, min, max, bool_and and bool_or: grouped
/// by the argument too on the leaves, then by the group keys alone here, where each value of the
/// argument comes once. DataFusion's single_distinct_aggregation_to_group_by does the same, but
/// not with count, nor for an aggregate under an alias (strata's rewrites keep names so).
fn pushdown_distinct(aggregate: &Aggregate) -> Result<Option<LogicalPlan>> {
    let unaliased = |e: &Expr| match e {
        Expr::Alias(alias) => alias.expr.as_ref().clone(),
        e => e.clone(),
    };
    let mut argument: Option<Expr> = None;
    let mut functions = Vec::new();
    for e in &aggregate.aggr_expr {
        let Expr::AggregateFunction(f) = unaliased(e) else {
            return Ok(None);
        };
        if f.params.filter.is_some()
            || !f.params.order_by.is_empty()
            || f.params.null_treatment.is_some()
        {
            return Ok(None);
        }
        if f.params.distinct {
            // stddev and variance of DISTINCT floats add them in their order (variance.rs),
            // which the groups here do not keep.
            let [arg] = f.params.args.as_slice() else {
                return Ok(None);
            };
            if Kind::of_name(f.func.name()).is_some() {
                return Ok(None);
            }
            if argument.as_ref().is_some_and(|a| a != arg) {
                return Ok(None);
            }
            argument = Some(arg.clone());
        } else if !matches!(
            f.func.name(),
            "count" | "sum" | "min" | "max" | "bool_and" | "bool_or"
        ) {
            return Ok(None);
        }
        functions.push(f);
    }
    let Some(argument) = argument else {
        return Ok(None);
    };
    if matches!(aggregate.group_expr.first(), Some(Expr::GroupingSet(_))) {
        return Ok(None);
    }
    let inner_name = |k: usize| format!("__strata_inner_{k}");
    let distinct = "__strata_distinct";
    let mut group_expr = aggregate.group_expr.clone();
    group_expr.push(argument.alias(distinct));
    let inner_aggr: Vec<Expr> = (functions.iter().enumerate())
        .filter(|(_, f)| !f.params.distinct)
        .map(|(k, f)| Expr::AggregateFunction(f.clone()).alias(inner_name(k)))
        .collect();
    let inner = Aggregate::try_new(aggregate.input.clone(), group_expr, inner_aggr)?;
    let Some(pushed) = pushdown(&inner)? else {
        return Ok(None);
    };
    let groups = aggregate.group_expr.len();
    let inner_column = |name: &str| Expr::Column(Column::new_unqualified(name));
    let keys: Vec<Expr> = (0..groups)
        .map(|i| Expr::Column(Column::from(inner.schema.qualified_field(i))))
        .collect();
    let mut outer_aggr = Vec::new();
    for (k, f) in functions.iter().enumerate() {
        let merged = if f.params.distinct {
            let mut f = f.clone();
            f.params.distinct = false;
            f.params.args = vec![inner_column(distinct)];
            Expr::AggregateFunction(f)
        } else {
            let partial = inner_column(&inner_name(k));
            match f.func.name() {
                "count" | "sum" => sum(partial),
                "min" => min(partial),
                "max" => max(partial),
                "bool_and" => bool_and(partial),
                _ => bool_or(partial),
            }
        };
        outer_aggr.push(merged.alias(merge_name(k)));
    }
    let outer = LogicalPlanBuilder::from(pushed)
        .aggregate(keys, outer_aggr)?
        .build()?;
    // Same names and types as the original aggregate.
    let mut outputs = Vec::new();
    for (k, (qualifier, field)) in aggregate.schema.iter().enumerate() {
        let expr = if k < groups {
            Expr::Column(Column::from(outer.schema().qualified_field(k)))
        } else {
            let merged = Expr::Column(Column::new_unqualified(merge_name(k - groups)));
            let f = &functions[k - groups];
            match (f.func.name(), f.params.distinct) {
                // A count of no groups is 0.
                ("count", false) => coalesce(vec![merged, lit(0_i64)]),
                // As pushdown's min and max: a money, an oid or a "char" by its marks again.
                ("min" | "max", _) => match crate::pgtypes::typed_type(field) {
                    Some(ty) => crate::pgtypes::typed(merged, ty),
                    None => merged,
                },
                _ => merged,
            }
        };
        outputs.push(expr.alias_qualified(qualifier.cloned(), field.name()));
    }
    Ok(Some(
        LogicalPlanBuilder::from(outer).project(outputs)?.build()?,
    ))
}

/// One output column of a partial aggregate: a group key, or one aggregate's partial value. The
/// index is of the partial aggregate's inputs (Input).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Item {
    Group(usize),
    CountStar,
    Count(usize),
    Sum(usize),
    /// The sum as float8, for avg; the item after it is the count.
    FloatSum(usize),
    Min(usize),
    Max(usize),
    /// The sum as numeric(38, s) of an integer or numeric(p, s) column: Postgres's sum of int8 and
    /// of numeric, and its avg of either, are numerics (numeric::exact_aggregates).
    DecimalSum(usize),
    BoolAnd(usize),
    BoolOr(usize),
    /// A stddev's or variance's state (variance.rs), merged into its kind's result.
    Var(usize, Kind),
}

impl Item {
    /// The item as a worker request carries it (worker.rs): a kind and an input.
    pub(crate) fn code(self) -> (u32, usize) {
        match self {
            Item::Group(i) => (0, i),
            Item::CountStar => (1, 0),
            Item::Count(i) => (2, i),
            Item::Sum(i) => (3, i),
            Item::FloatSum(i) => (4, i),
            Item::Min(i) => (5, i),
            Item::Max(i) => (6, i),
            Item::DecimalSum(i) => (7, i),
            Item::BoolAnd(i) => (8, i),
            Item::BoolOr(i) => (9, i),
            Item::Var(i, kind) => (10 + kind.code(), i),
        }
    }

    pub(crate) fn of_code(kind: u32, input: usize) -> anyhow::Result<Self> {
        Ok(match kind {
            0 => Item::Group(input),
            1 => Item::CountStar,
            2 => Item::Count(input),
            3 => Item::Sum(input),
            4 => Item::FloatSum(input),
            5 => Item::Min(input),
            6 => Item::Max(input),
            7 => Item::DecimalSum(input),
            8 => Item::BoolAnd(input),
            9 => Item::BoolOr(input),
            _ => match kind.checked_sub(10).and_then(Kind::of_code) {
                Some(var) => Item::Var(input, var),
                None => anyhow::bail!("unknown partial aggregate item {kind}"),
            },
        })
    }

    pub(crate) fn input(self) -> Option<usize> {
        match self {
            Item::CountStar => None,
            Item::Group(i)
            | Item::Count(i)
            | Item::Sum(i)
            | Item::FloatSum(i)
            | Item::Min(i)
            | Item::Max(i)
            | Item::DecimalSum(i)
            | Item::BoolAnd(i)
            | Item::BoolOr(i)
            | Item::Var(i, _) => Some(i),
        }
    }
}

/// The scale of a DecimalSum of a column of type `ty`.
pub(crate) fn sum_scale(ty: PgType) -> i8 {
    match ty {
        PgType::Numeric { scale, .. } => scale as i8,
        _ => 0,
    }
}

/// The rewritten plan, or `None` when the aggregate cannot be pushed down as a whole.
fn pushdown(aggregate: &Aggregate) -> Result<Option<LogicalPlan>> {
    // Between the aggregate and the scan: Filters, the table's alias (`FROM t AS x`), and
    // Projections. Projection pruning drops filter-only columns with a Projection above a Filter,
    // and common subexpression elimination puts an expression there that two aggregates take
    // (sum and avg of a numeric both sum `CAST(v AS Decimal128(38, s))`). A Projection's
    // expressions take the places of its columns in what is above it, which then read the
    // scan's. One table below, so its columns are named apart without qualifiers.
    let unqualify =
        |exprs: &[Expr]| -> Result<Vec<Expr>> { exprs.iter().map(unqualified).collect() };
    // ROLLUP, CUBE and GROUPING SETS: the aggregate's output has a __grouping_id column the
    // partials do not make.
    if (aggregate.group_expr.iter()).any(|e| matches!(e, Expr::GroupingSet(_))) {
        return Ok(None);
    }
    let mut group_expr = unqualify(&aggregate.group_expr)?;
    let mut aggr_expr = unqualify(&aggregate.aggr_expr)?;
    let mut filters: Vec<Expr> = Vec::new();
    let mut input = aggregate.input.as_ref();
    let scan = loop {
        match input {
            LogicalPlan::Projection(projection) => {
                let columns: HashMap<String, Expr> = projection
                    .schema
                    .columns()
                    .into_iter()
                    .zip(&projection.expr)
                    .map(|(column, e)| Ok((column.name, unqualified(&e.clone().unalias())?)))
                    .collect::<Result<_>>()?;
                let inline = |exprs: Vec<Expr>| -> Result<Vec<Expr>> {
                    exprs
                        .into_iter()
                        .map(|e| replace_cols_by_name(e, &columns))
                        .collect()
                };
                group_expr = inline(group_expr)?;
                aggr_expr = inline(aggr_expr)?;
                filters = inline(filters)?;
                input = projection.input.as_ref();
            }
            LogicalPlan::Filter(filter) => {
                filters.extend(unqualify(
                    &split_conjunction(&filter.predicate)
                        .into_iter()
                        .cloned()
                        .collect::<Vec<_>>(),
                )?);
                input = filter.input.as_ref();
            }
            LogicalPlan::SubqueryAlias(subquery) => input = subquery.input.as_ref(),
            LogicalPlan::TableScan(scan) => break scan,
            _ => return Ok(None),
        }
    };
    // `SELECT DISTINCT a AS x, a AS y`: one column twice, which a grouping cannot name apart.
    if group_expr
        .iter()
        .enumerate()
        .any(|(i, e)| group_expr[..i].contains(e))
    {
        return Ok(None);
    }
    if scan.fetch.is_some() {
        return Ok(None);
    }
    let provider = source_as_provider(&scan.source)?;
    let Some(table) = provider.downcast_ref::<DistributedTable>() else {
        return Ok(None);
    };
    let mut inputs = Inputs::new(&table.def, table.schema.clone())?;

    let mut items = Vec::new();
    for expr in &group_expr {
        // The leaves would group jsonb values as jsonb, the merge as text (D35), and json has no
        // equality; vectors are grouped by the floats their text rounds to on the leaves, by
        // their bits here.
        // An enum's keys group as its labels do; the scan labels them (enums::labeled).
        let Some(i) = inputs.add(expr).filter(|&i| {
            let ty = inputs.ty(i);
            matches!(ty, PgType::Enum { .. })
                || (!ty.aggregator_only() && !matches!(ty, PgType::Vector { .. }))
        }) else {
            return Ok(None);
        };
        items.push(Item::Group(i));
    }
    let groups = items.len();
    // The first item of each aggregate: avg has two.
    let mut starts = Vec::new();
    for expr in &aggr_expr {
        let Some(partials) = partial_items(expr, &mut inputs) else {
            return Ok(None);
        };
        starts.push(items.len());
        items.extend(partials);
    }

    // The leaves apply the WHERE clause to hot rows, so all of it must translate. The Filter
    // re-applies the filters pushed into the scan; any the scan alone has are added.
    for filter in unqualify(&scan.filters)? {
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

    let partial = Arc::new(PartialAggregate::new(
        table.clone(),
        inputs.inputs,
        items.clone(),
        filters,
    ));
    let qualifier = scan.table_name.clone();
    let partial_column = |k: usize| {
        Expr::Column(Column::new(
            Some(qualifier.clone()),
            partial.schema.field(k).name(),
        ))
    };
    let merges: Vec<Expr> = items[groups..]
        .iter()
        .enumerate()
        .map(|(a, item)| {
            let value = partial_column(groups + a);
            let merged = match item {
                Item::CountStar
                | Item::Count(_)
                | Item::Sum(_)
                | Item::FloatSum(_)
                | Item::DecimalSum(_) => sum(value),
                Item::Min(_) => min(value),
                Item::Max(_) => max(value),
                Item::BoolAnd(_) => bool_and(value),
                Item::BoolOr(_) => bool_or(value),
                Item::Var(_, kind) => variance::merge_udaf(*kind).call(vec![value]),
                Item::Group(_) => unreachable!("aggregates follow the group keys"),
            };
            merged.alias(merge_name(a))
        })
        .collect();
    let keys: Vec<Expr> = (0..groups).map(partial_column).collect();
    let merged = LogicalPlanBuilder::scan(qualifier.clone(), provider_as_source(partial), None)?
        .aggregate(keys, merges)?
        .build()?;

    // Same names and types as the original aggregate, so nothing above it notices.
    let mut outputs = Vec::new();
    for (k, (output_qualifier, field)) in aggregate.schema.iter().enumerate() {
        let expr = if k < groups {
            Expr::Column(Column::from(merged.schema().qualified_field(k)))
        } else {
            let start = starts[k - groups];
            let merged_value =
                |item: usize| Expr::Column(Column::new_unqualified(merge_name(item - groups)));
            match items[start] {
                // count over no rows (every partition pruned) is 0, not NULL.
                Item::CountStar | Item::Count(_) => coalesce(vec![merged_value(start), lit(0_i64)]),
                // As DataFusion's avg computes it. Over no rows the sum is NULL, and so is the
                // average.
                Item::FloatSum(_) => {
                    merged_value(start)
                        / Expr::Cast(Cast::new(
                            Box::new(merged_value(start + 1)),
                            DataType::Float64,
                        ))
                }
                // DataFusion's min and max of the partials give the Arrow type alone: a money,
                // an oid or a "char" by its marks again, as the aggregate it replaces had it.
                Item::Min(_) | Item::Max(_) => match crate::pgtypes::typed_type(field) {
                    Some(ty) => crate::pgtypes::typed(merged_value(start), ty),
                    None => merged_value(start),
                },
                _ => merged_value(start),
            }
        };
        outputs.push(expr.alias_qualified(output_qualifier.cloned(), field.name()));
    }
    Ok(Some(
        LogicalPlanBuilder::from(merged).project(outputs)?.build()?,
    ))
}

fn merge_name(aggregate: usize) -> String {
    format!("__strata_merge_{aggregate}")
}

/// What an item reads: a column of the table, or an expression over its columns (unqualified),
/// which the leaves compute in their query and the aggregator and workers over segment rows.
#[derive(Clone, Debug)]
pub(crate) struct Input {
    pub(crate) expr: Expr,
    pub(crate) ty: PgType,
    field: Field,
}

impl Input {
    /// The input as the leaf query reads it.
    fn leaf_sql(&self) -> Result<String> {
        Ok(match &self.expr {
            Expr::Column(c) => quote_ident(&c.name),
            // The type the aggregator decodes and merges, whatever Postgres would infer.
            e => format!("{}::{}", to_pg_sql(e)?, self.ty.name()),
        })
    }
}

/// The inputs of a partial aggregate's items, each once.
struct Inputs<'a> {
    def: &'a TableDef,
    fields: SchemaRef,
    schema: DFSchema,
    inputs: Vec<Input>,
}

impl<'a> Inputs<'a> {
    fn new(def: &'a TableDef, fields: SchemaRef) -> Result<Self> {
        Ok(Self {
            def,
            schema: DFSchema::try_from(fields.as_ref().clone())?,
            fields,
            inputs: Vec::new(),
        })
    }

    /// The index of `expr` as an input, or None where the leaves cannot compute it as the
    /// aggregator does.
    fn add(&mut self, expr: &Expr) -> Option<usize> {
        let expr = unqualified(&expr.clone().unalias()).ok()?;
        if let Some(i) = self.inputs.iter().position(|input| input.expr == expr) {
            return Some(i);
        }
        let def = self.def;
        let input = match &expr {
            Expr::Column(c) => {
                let i = def.columns.iter().position(|d| d.name == c.name)?;
                Input {
                    expr: expr.clone(),
                    ty: def.columns[i].ty,
                    field: self.fields.field(i).clone(),
                }
            }
            e => {
                // The filters' condition (exact_where): what the leaves compute as the aggregator
                // does. A volatile function would give the leaves' rows other values, and the
                // cast in leaf_sql is to a type both sides represent alike.
                if e.is_volatile() || reads_aggregator_only(def, e) || to_pg_sql(e).is_err() {
                    return None;
                }
                let field = e.unnamed_field(&self.schema).ok()?;
                let ty = PgType::of_field(&field).filter(|ty| {
                    matches!(
                        ty,
                        PgType::Int2
                            | PgType::Int4
                            | PgType::Int8
                            | PgType::Float4
                            | PgType::Float8
                            | PgType::Numeric { .. }
                            | PgType::Bool
                            | PgType::Text
                            | PgType::Date
                    )
                })?;
                Input {
                    expr: expr.clone(),
                    ty,
                    field: field.as_ref().clone(),
                }
            }
        };
        self.inputs.push(input);
        Some(self.inputs.len() - 1)
    }

    fn ty(&self, i: usize) -> PgType {
        self.inputs[i].ty
    }

    fn is_column(&self, i: usize) -> bool {
        matches!(self.inputs[i].expr, Expr::Column(_))
    }
}

/// The partials of count, sum, avg, min, max, bool_and and bool_or of a column or an expression,
/// with nothing else attached.
fn partial_items(expr: &Expr, inputs: &mut Inputs) -> Option<Vec<Item>> {
    let expr = match expr {
        Expr::Alias(alias) => alias.expr.as_ref(),
        expr => expr,
    };
    let Expr::AggregateFunction(AggregateFunction { func, params }) = expr else {
        return None;
    };
    if params.distinct
        || params.filter.is_some()
        || !params.order_by.is_empty()
        || params.null_treatment.is_some()
    {
        return None;
    }
    // DataFusion casts sum's integer and float arguments to Int64 / Float64, and avg's to Float64;
    // the leaf query does the same. A cast that is not this one may change the values
    // (sum(real_col::int8) sums rounded values): the argument is then the cast as a whole. avg of
    // integers is a numeric's (decimal_sum below).
    let mut coerced = |arg: &Expr, avg: bool| {
        let fits = |inputs: &Inputs, i: usize, to: Option<&DataType>| {
            let ty = inputs.ty(i);
            let coercion = if avg || float(ty) {
                DataType::Float64
            } else {
                DataType::Int64
            };
            summable(ty) && (!avg || float(ty)) && to.is_none_or(|to| *to == coercion)
        };
        if let Expr::Cast(Cast { expr, field }) = arg
            && let Some(i) = inputs.add(expr)
            && fits(inputs, i, Some(field.data_type()))
        {
            return Some(i);
        }
        inputs.add(arg).filter(|&i| fits(inputs, i, None))
    };
    let item = match (func.name(), params.args.as_slice()) {
        ("count", [Expr::Literal(value, _)]) if !value.is_null() => Item::CountStar,
        // numeric::exact_aggregates's sum: of the argument as numeric(38, s), which the leaf
        // sums.
        ("sum", [Expr::Cast(Cast { expr, field })])
            if matches!(field.data_type(), DataType::Decimal128(38, _)) =>
        {
            let &DataType::Decimal128(38, scale) = field.data_type() else {
                unreachable!("matched above");
            };
            let i = inputs.add(expr).filter(|&i| {
                let ty = inputs.ty(i);
                matches!(
                    ty,
                    PgType::Int2 | PgType::Int4 | PgType::Int8 | PgType::Numeric { .. }
                ) && sum_scale(ty) == scale
            })?;
            Item::DecimalSum(i)
        }
        ("count", [arg]) => Item::Count(inputs.add(arg)?),
        ("sum", [arg]) => Item::Sum(coerced(arg, false)?),
        ("avg", [arg]) => {
            let i = coerced(arg, true)?;
            return Some(vec![Item::FloatSum(i), Item::Count(i)]);
        }
        // Postgres has no min / max for bool, jsonb, json, uuid or bytea. A text expression's
        // collation on the leaves could be the database's rather than its column's.
        ("min" | "max", [arg]) => {
            // min(cidr) and max(cidr) are min(inet) and max(inet), cidr binary coercible to inet
            // (pg_cast): of the column marked an inet, which the leaf's min(c) is too.
            let i = match marked_inet(arg) {
                Some(arg) => inputs
                    .add(arg)
                    .filter(|&i| inputs.is_column(i) && inputs.ty(i) == PgType::Cidr)?,
                None => inputs
                    .add(arg)
                    .filter(|&i| ordered(inputs.ty(i)))
                    .filter(|&i| inputs.is_column(i) || inputs.ty(i) != PgType::Text)?,
            };
            match func.name() {
                "min" => Item::Min(i),
                _ => Item::Max(i),
            }
        }
        (name, [arg]) if Kind::of_name(name).is_some() => {
            let i = inputs.add(arg).filter(|&i| {
                matches!(
                    inputs.ty(i),
                    PgType::Int2
                        | PgType::Int4
                        | PgType::Int8
                        | PgType::Numeric { .. }
                        | PgType::Float4
                        | PgType::Float8
                )
            })?;
            Item::Var(i, Kind::of_name(name)?)
        }
        ("bool_and" | "bool_or", [arg]) => {
            let i = inputs.add(arg).filter(|&i| inputs.ty(i) == PgType::Bool)?;
            match func.name() {
                "bool_and" => Item::BoolAnd(i),
                _ => Item::BoolOr(i),
            }
        }
        _ => return None,
    };
    Some(vec![item])
}

/// The operand of `strata_typed(e, 'inet')`, as a cidr is read where an inet is taken.
fn marked_inet(e: &Expr) -> Option<&Expr> {
    match e {
        Expr::ScalarFunction(f) if f.name() == "strata_typed" => match f.args.as_slice() {
            [e, Expr::Literal(ScalarValue::Utf8(Some(t)), _)] if t == "inet" => Some(e),
            _ => None,
        },
        _ => None,
    }
}

fn ordered(ty: PgType) -> bool {
    !ty.aggregator_only()
        && !matches!(
            ty,
            PgType::Bool
                | PgType::Vector { .. }
                | PgType::Uuid
                | PgType::Macaddr
                | PgType::Macaddr8
                | PgType::Bytea
        )
}

fn summable(ty: PgType) -> bool {
    matches!(
        ty,
        PgType::Int2 | PgType::Int4 | PgType::Int8 | PgType::Float4 | PgType::Float8
    )
}

fn float(ty: PgType) -> bool {
    matches!(ty, PgType::Float4 | PgType::Float8)
}

/// A table whose rows are the partial aggregates of a DistributedTable: per partition, one row per
/// group from the hot rows, plus one row per matching segment row.
struct PartialAggregate {
    table: DistributedTable,
    inputs: Vec<Input>,
    items: Vec<Item>,
    filters: Vec<Expr>,
    schema: SchemaRef,
}

impl fmt::Debug for PartialAggregate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PartialAggregate")
            .field("table", &self.table.def.name)
            .field("items", &self.items)
            .finish()
    }
}

impl PartialAggregate {
    fn new(
        table: DistributedTable,
        inputs: Vec<Input>,
        items: Vec<Item>,
        filters: Vec<Expr>,
    ) -> Self {
        let fields: Vec<Field> = items
            .iter()
            .enumerate()
            .map(|(k, &item)| {
                let name = format!("__strata_partial_{k}");
                match item {
                    // A column's key keeps the column's name.
                    Item::Group(i) => match &inputs[i].expr {
                        Expr::Column(_) => inputs[i].field.clone(),
                        _ => inputs[i].field.clone().with_name(name),
                    },
                    Item::CountStar | Item::Count(_) => Field::new(name, DataType::Int64, false),
                    Item::FloatSum(_) => Field::new(name, DataType::Float64, true),
                    Item::Sum(i) => {
                        let ty = if float(inputs[i].ty) {
                            DataType::Float64
                        } else {
                            DataType::Int64
                        };
                        Field::new(name, ty, true)
                    }
                    Item::Min(i) | Item::Max(i) => {
                        Field::new(name, inputs[i].field.data_type().clone(), true)
                    }
                    Item::DecimalSum(i) => Field::new(
                        name,
                        DataType::Decimal128(38, sum_scale(inputs[i].ty)),
                        true,
                    ),
                    Item::BoolAnd(_) | Item::BoolOr(_) => Field::new(name, DataType::Boolean, true),
                    Item::Var(i, _) => variance::state_type(float(inputs[i].ty)).field(&name, true),
                }
            })
            .collect();
        Self {
            schema: Arc::new(Schema::new(fields)),
            table,
            inputs,
            items,
            filters,
        }
    }

    /// The item as a leaf SQL expression, and the Postgres type it returns.
    fn leaf_sql(&self, item: Item) -> Result<(String, PgType)> {
        let input = |i: usize| self.inputs[i].leaf_sql();
        let ty = |i: usize| self.inputs[i].ty;
        Ok(match item {
            Item::Group(i) => (input(i)?, ty(i)),
            Item::CountStar => ("count(*)".to_owned(), PgType::Int8),
            Item::Count(i) => (format!("count({})", input(i)?), PgType::Int8),
            // sum(int8) is numeric in Postgres; strata reads no numeric.
            Item::Sum(i) if float(ty(i)) => (format!("sum({}::float8)", input(i)?), PgType::Float8),
            Item::FloatSum(i) => (format!("sum({}::float8)", input(i)?), PgType::Float8),
            Item::Sum(i) => (format!("sum({})::int8", input(i)?), PgType::Int8),
            Item::DecimalSum(i) => {
                let scale = sum_scale(ty(i));
                let numeric = PgType::Numeric {
                    precision: 38,
                    scale: scale as u8,
                };
                (format!("sum({})::numeric(38,{scale})", input(i)?), numeric)
            }
            Item::Min(i) => (format!("min({})", input(i)?), ty(i)),
            Item::Max(i) => (format!("max({})", input(i)?), ty(i)),
            Item::BoolAnd(i) => (format!("bool_and({})", input(i)?), PgType::Bool),
            Item::BoolOr(i) => (format!("bool_or({})", input(i)?), PgType::Bool),
            Item::Var(i, _) if float(ty(i)) => (
                format!("strata.float8_state({}::float8)", input(i)?),
                variance::state_type(true),
            ),
            // The count, the sum and the sum of squares, which numeric_stddev_internal reads.
            Item::Var(i, _) => {
                let x = format!("{}::numeric", input(i)?);
                (
                    format!("ARRAY[count({x})::numeric, sum({x}), sum({x} * {x})]"),
                    variance::state_type(false),
                )
            }
        })
    }
}

#[async_trait]
impl TableProvider for PartialAggregate {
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
        // A filter above the merge (HAVING on a group key) stays there.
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
        let table = &self.table;
        let selected: Vec<usize> = match projection {
            Some(p) => p.clone(),
            None => (0..self.items.len()).collect(),
        };
        let schema = Arc::new(self.schema.project(&selected)?);
        let map = table.cluster.map();
        let partitions = table.read_partitions(&map, &self.filters);
        if partitions.is_empty() {
            return Ok(Arc::new(EmptyExec::new(schema)));
        }

        let (select, types): (Vec<String>, Vec<PgType>) = selected
            .iter()
            .map(|&k| self.leaf_sql(self.items[k]))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .unzip();
        let keys: Vec<String> = self
            .items
            .iter()
            .filter_map(|&item| match item {
                Item::Group(i) => Some(self.inputs[i].leaf_sql()),
                _ => None,
            })
            .collect::<Result<_>>()?;
        let group_by = if keys.is_empty() {
            String::new()
        } else {
            format!(" GROUP BY {}", keys.join(", "))
        };
        let where_clause = exact_where(&self.filters)?;
        let hot_sql = format!(
            "SELECT {} FROM {RELATION}{where_clause}{group_by}",
            select.join(", ")
        );

        // Segment rows: decode what the items and filters read.
        let read: Vec<usize> = selected
            .iter()
            .filter_map(|&k| self.items[k].input())
            .collect();
        let mut columns: Vec<usize> = Vec::new();
        for expr in (read.iter().map(|&i| &self.inputs[i].expr)).chain(&self.filters) {
            for column in expr.column_refs() {
                if let Some(i) = table.def.columns.iter().position(|c| c.name == column.name) {
                    columns.push(i);
                }
            }
        }
        columns.sort_unstable();
        columns.dedup();
        let segment_schema = Arc::new(table.schema.project(&columns)?);
        let df_schema = DFSchema::try_from(segment_schema.as_ref().clone())?;
        let filter = if self.filters.is_empty() {
            None
        } else {
            let exprs = self
                .filters
                .iter()
                .map(|f| {
                    state.create_physical_expr(crate::enums::keyed(unqualified(f)?)?, &df_schema)
                })
                .collect::<Result<Vec<_>>>()?;
            Some(conjunction(exprs))
        };
        let outputs: Vec<(Item, Option<Arc<dyn PhysicalExpr>>)> = selected
            .iter()
            .map(|&k| {
                let item = self.items[k];
                let value = match item.input() {
                    Some(i) => {
                        Some(state.create_physical_expr(self.inputs[i].expr.clone(), &df_schema)?)
                    }
                    None => None,
                };
                Ok((item, value))
            })
            .collect::<Result<_>>()?;
        let output_schema = schema.clone();
        let segment_rows: SegmentRows = Box::new(move |batch: RecordBatch| {
            let batch = match &filter {
                Some(filter) => {
                    let keep = filter.evaluate(&batch)?.into_array(batch.num_rows())?;
                    filter_record_batch(&batch, keep.as_boolean())?
                }
                None => batch,
            };
            let rows = batch.num_rows();
            let arrays = outputs
                .iter()
                .zip(output_schema.fields())
                .map(|((item, value), field)| {
                    let value = || -> anyhow::Result<ArrayRef> {
                        let value = value.as_ref().expect("item reads an input");
                        Ok(value.evaluate(&batch)?.into_array(rows)?)
                    };
                    Ok(match item {
                        // Each segment row is its own partial: it counts once, sums to itself.
                        Item::CountStar => {
                            Arc::new(Int64Array::from(vec![1_i64; rows])) as ArrayRef
                        }
                        Item::Count(_) => cast(&is_not_null(&value()?)?, &DataType::Int64)?,
                        Item::Sum(_) | Item::FloatSum(_) | Item::DecimalSum(_) => {
                            cast(&value()?, field.data_type())?
                        }
                        Item::Group(_)
                        | Item::Min(_)
                        | Item::Max(_)
                        | Item::BoolAnd(_)
                        | Item::BoolOr(_) => value()?,
                        Item::Var(..) => {
                            let value = value()?;
                            let float =
                                matches!(value.data_type(), DataType::Float32 | DataType::Float64);
                            variance::row_states(&value, float)?
                        }
                    })
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
            let options = RecordBatchOptions::new().with_row_count(Some(rows));
            Ok(RecordBatch::try_new_with_options(
                output_schema.clone(),
                arrays,
                &options,
            )?)
        });

        let predicate = if table.def.columnstore {
            table.segment_predicate(state, &self.filters)?
        } else {
            None
        };
        let remote = if table.def.columnstore && table.cluster.has_workers() {
            let items: Vec<Item> = selected.iter().map(|&k| self.items[k]).collect();
            let inputs: Vec<Expr> = self.inputs.iter().map(|i| i.expr.clone()).collect();
            Remote::new(
                &table.def,
                &columns,
                &self.filters,
                true,
                &[],
                None,
                Some((&items, &inputs)),
                None,
            )
        } else {
            None
        };
        Ok(Arc::new(PartitionScanExec::new(Scan {
            def: table.def.clone(),
            schema,
            types,
            segments: Arc::new(SegmentScan {
                def: table.def.clone(),
                table_schema: table.schema.clone(),
                projection: columns,
                schema: segment_schema,
                rows: Some(segment_rows),
                predicate,
                ann: None,
                storage: table.storage.clone(),
            }),
            remote,
            hot_sql,
            pushed: format!("{where_clause}{group_by}"),
            partial: true,
            partitions,
            map,
            snapshots: state.config().get_extension(),
            settings: state.config().get_extension(),
            cluster: table.cluster.clone(),
            joined: Vec::new(),
            views: table.views.clone(),
            join: None,
            enums: crate::roles::current().types.clone(),
        })))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::functions_aggregate::expr_fn::avg;
    use datafusion::logical_expr::{cast as cast_to, col};

    use super::*;

    /// The partials of `expr` over `i int4, f real, b bool, c cidr`.
    fn items(expr: Expr) -> Option<Vec<Item>> {
        let columns = [
            ("i", PgType::Int4),
            ("f", PgType::Float4),
            ("b", PgType::Bool),
            ("c", PgType::Cidr),
        ];
        let def = TableDef {
            name: "t".to_owned(),
            shard_key: Vec::new(),
            keyless: true,
            columns: (columns.iter().enumerate())
                .map(|(k, &(name, ty))| crate::types::Column {
                    name: name.to_owned(),
                    attnum: k as i16 + 1,
                    ty,
                    not_null: false,
                    default: None,
                    auto_increment: false,
                    missing: None,
                    generated: None,
                    domain: None,
                })
                .collect(),
            columnstore: false,
            sort_key: Vec::new(),
            incarnation: 1,
            created: 1,
        };
        let mut inputs = Inputs::new(&def, def.arrow_schema()).unwrap();
        let items = partial_items(&expr, &mut inputs)?;
        // By the column each item reads; EXPR for an expression of the columns.
        Some(
            items
                .into_iter()
                .map(|item| {
                    let (kind, i) = item.code();
                    let column = match &inputs.inputs[i].expr {
                        Expr::Column(c) if item.input().is_some() => {
                            def.columns.iter().position(|d| d.name == c.name).unwrap()
                        }
                        _ if item.input().is_some() => EXPR,
                        _ => i,
                    };
                    Item::of_code(kind, column).unwrap()
                })
                .collect(),
        )
    }

    const EXPR: usize = usize::MAX;

    // The arguments as DataFusion's type coercion leaves them.
    #[test]
    fn avg_runs_on_the_leaves_as_a_float_sum_and_a_count() {
        assert_eq!(
            items(avg(cast_to(col("f"), DataType::Float64))),
            Some(vec![Item::FloatSum(1), Item::Count(1)])
        );
        // avg of integers is a numeric, which numeric::exact_aggregates makes a DecimalSum and a
        // count before it gets here: the float8 average is of `i::float8`, written so.
        assert_eq!(
            items(avg(cast_to(col("i"), DataType::Float64))),
            Some(vec![Item::FloatSum(EXPR), Item::Count(EXPR)])
        );
        assert_eq!(items(avg(col("b"))), None);
    }

    // What Postgres computes alike on the leaves: bool_and and bool_or of booleans, aggregates of
    // expressions; min and max of a text expression, which could take the database's collation
    // there, are not.
    #[test]
    fn expressions_and_booleans_run_on_the_leaves() {
        use datafusion::functions_aggregate::expr_fn::{bool_and, bool_or, count, max};
        assert_eq!(items(bool_and(col("b"))), Some(vec![Item::BoolAnd(2)]));
        assert_eq!(items(bool_or(col("b"))), Some(vec![Item::BoolOr(2)]));
        assert_eq!(items(bool_and(col("i"))), None);
        assert_eq!(items(max(col("i") * lit(2))), Some(vec![Item::Max(EXPR)]));
        assert_eq!(
            items(count(col("i").gt(lit(3)))),
            Some(vec![Item::Count(EXPR)])
        );
        let text = cast_to(col("i"), DataType::Utf8);
        assert_eq!(items(max(text.clone())), None);
        assert_eq!(items(count(text)), Some(vec![Item::Count(EXPR)]));
        // random() is not the leaves' value.
        let random = datafusion::functions::math::expr_fn::random();
        assert_eq!(items(max(col("f") * random)), None);
    }

    // The leaf sums the column as numeric(38, s) where the cast keeps its values.
    #[test]
    fn exact_sums_run_on_the_leaves_as_numerics() {
        assert_eq!(
            items(sum(cast_to(col("i"), DataType::Decimal128(38, 0)))),
            Some(vec![Item::DecimalSum(0)])
        );
        // A cast to numeric(38, s) is no value strata has (D69: above 28 digits, numeric's text).
        assert_eq!(
            items(sum(cast_to(col("i"), DataType::Decimal128(38, 2)))),
            None
        );
        assert_eq!(
            items(sum(cast_to(col("f"), DataType::Decimal128(38, 0)))),
            None
        );
    }

    // The leaf sums the column itself only where the cast is the coercion's: other casts change
    // the values, and the leaf sums them as cast.
    #[test]
    fn only_the_coercion_cast_is_left_to_the_leaves() {
        assert_eq!(
            items(sum(cast_to(col("i"), DataType::Int64))),
            Some(vec![Item::Sum(0)])
        );
        assert_eq!(
            items(sum(cast_to(col("f"), DataType::Float64))),
            Some(vec![Item::Sum(1)])
        );
        // sum(f::int8) sums rounded values, sum(i::float8) floats: the leaves compute the cast.
        assert_eq!(
            items(sum(cast_to(col("f"), DataType::Int64))),
            Some(vec![Item::Sum(EXPR)])
        );
        assert_eq!(
            items(sum(cast_to(col("i"), DataType::Float64))),
            Some(vec![Item::Sum(EXPR)])
        );
        assert_eq!(items(avg(cast_to(col("f"), DataType::Int64))), None);
    }

    // min(cidr) is min(inet) of the cidr marked an inet, whose values the leaf's min(c) has.
    #[test]
    fn min_and_max_of_a_cidr_run_on_the_leaves() {
        use datafusion::functions_aggregate::expr_fn::{max, min};
        let inet = |e| crate::pgtypes::typed(e, "inet");
        assert_eq!(items(min(inet(col("c")))), Some(vec![Item::Min(3)]));
        assert_eq!(items(max(inet(col("c")))), Some(vec![Item::Max(3)]));
        assert_eq!(items(max(inet(col("i")))), None);
        assert_eq!(items(max(crate::pgtypes::typed(col("c"), "json"))), None);
    }
}
