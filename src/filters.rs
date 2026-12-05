//! Filters stay below the projections that compute on their rows, and stop at a qual that is false
//! or NULL as Postgres's do.

use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::Result;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::joins::{
    HashJoinExec, NestedLoopJoinExec, NestedLoopJoinExecBuilder,
};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::scalar::ScalarValue;

/// DataFusion's projection pushdown moves any projection that narrows the schema below the filter
/// above it, computed expressions included: `SELECT i * 2 FROM t WHERE k > 8` then computed
/// `i * 2` for every row and failed on an overflow in a row the WHERE drops, which Postgres never
/// evaluates (T14 compiled checks). This puts such a filter back below the projection. Runs after
/// DataFusion's rules and before the yield points go in between operators.
#[derive(Debug)]
pub struct FilterFirst;

impl PhysicalOptimizerRule for FilterFirst {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let Some(filter) = node.downcast_ref::<FilterExec>() else {
                return Ok(Transformed::no(node));
            };
            let Some(projection) = filter.input().downcast_ref::<ProjectionExec>() else {
                return Ok(Transformed::no(node));
            };
            let computes = projection
                .expr()
                .iter()
                .any(|p| p.expr.downcast_ref::<Column>().is_none());
            if !computes || filter.projection().is_some() {
                return Ok(Transformed::no(node));
            }
            // The predicate reads the projection's output; below it, the columns those pass on.
            let mut passed_through = true;
            let predicate = filter.predicate().clone().transform(|e| {
                let Some(column) = e.downcast_ref::<Column>() else {
                    return Ok(Transformed::no(e));
                };
                match projection.expr()[column.index()]
                    .expr
                    .downcast_ref::<Column>()
                {
                    Some(source) => Ok(Transformed::yes(
                        Arc::new(source.clone()) as Arc<dyn PhysicalExpr>
                    )),
                    None => {
                        passed_through = false;
                        Ok(Transformed::no(e))
                    }
                }
            })?;
            if !passed_through {
                return Ok(Transformed::no(node));
            }
            let below = FilterExecBuilder::from(filter)
                .with_input(projection.input().clone())
                .with_predicate(predicate.data)
                .build()?;
            let above = ProjectionExec::try_new(projection.expr().to_vec(), Arc::new(below))?;
            Ok(Transformed::yes(Arc::new(above) as Arc<dyn ExecutionPlan>))
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "strata_filter_first"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Postgres runs a WHERE's (and HAVING's) top-level ANDs as a list of quals that stops at the
/// first one false or NULL (ExecQual); an AND in a value goes on past a NULL, which `NULL AND
/// false` needs. So `WHERE c <> 0 AND 10 / d > 1` drops a row whose c is NULL without dividing
/// by its d, where `SELECT c <> 0 AND 10 / d > 1` fails. Each top-level AND's left side that may
/// be NULL is read as `IS NOT DISTINCT FROM true`: the AND (vendor BinaryExpr) evaluates its right
/// side only for the rows its left side leaves open, here the true ones. Runs last, after the
/// compiled expressions (jit.rs) went in; a compiled filter's own fallback is read alike.
#[derive(Debug)]
pub struct Quals;

impl PhysicalOptimizerRule for Quals {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let Some(filter) = node.downcast_ref::<FilterExec>() else {
                return Ok(Transformed::no(node));
            };
            let predicate = quals(filter.predicate(), &filter.input().schema());
            if Arc::ptr_eq(&predicate, filter.predicate()) {
                return Ok(Transformed::no(node));
            }
            let filter = FilterExecBuilder::from(filter)
                .with_predicate(predicate)
                .build()?;
            Ok(Transformed::yes(Arc::new(filter) as Arc<dyn ExecutionPlan>))
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "strata_quals"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `predicate` with the left side of each of its top-level ANDs that may be NULL read as true or
/// not; `predicate` itself when none is.
pub(crate) fn quals(predicate: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Arc<dyn PhysicalExpr> {
    let Some(and) = predicate
        .downcast_ref::<BinaryExpr>()
        .filter(|b| *b.op() == Operator::And)
    else {
        return predicate.clone();
    };
    let left = quals(and.left(), schema);
    let right = quals(and.right(), schema);
    let left = if and.left().nullable(schema).unwrap_or(true) {
        Arc::new(BinaryExpr::new(
            left,
            Operator::IsNotDistinctFrom,
            Arc::new(Literal::new(ScalarValue::Boolean(Some(true)))),
        ))
    } else if Arc::ptr_eq(&left, and.left()) && Arc::ptr_eq(&right, and.right()) {
        return predicate.clone();
    } else {
        left
    };
    Arc::new(BinaryExpr::new(left, Operator::And, right))
}

/// Postgres orders a scan's, a join's and a HAVING's quals by their cost before it runs them
/// (createplan.c order_qual_clauses: a stable sort by cost_qual_eval's per-tuple cost), so
/// `WHERE f * 2 + 1 > 100 AND i - 3 < 20` runs `i - 3 < 20` first and stops at its overflow,
/// and `WHERE 1 / i > 1 AND i <> 0` never divides by zero. The top-level ANDs of a filter's and
/// a join filter's predicate in that order, before the compiled expressions (jit.rs) and the
/// quals' NULL reading (Quals) go in; the leaves order their own SQL's.
#[derive(Debug)]
pub struct QualOrder;

impl PhysicalOptimizerRule for QualOrder {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            if let Some(filter) = node.downcast_ref::<FilterExec>() {
                let Some(predicate) = ordered(filter.predicate(), &filter.input().schema()) else {
                    return Ok(Transformed::no(node));
                };
                let filter = FilterExecBuilder::from(filter)
                    .with_predicate(predicate)
                    .build()?;
                return Ok(Transformed::yes(Arc::new(filter) as Arc<dyn ExecutionPlan>));
            }
            let reordered = |filter: Option<&JoinFilter>| {
                let filter = filter?;
                let expression = ordered(filter.expression(), filter.schema())?;
                Some(JoinFilter::new(
                    expression,
                    filter.column_indices().to_vec(),
                    filter.schema().clone(),
                ))
            };
            if let Some(join) = node.downcast_ref::<HashJoinExec>()
                && let Some(filter) = reordered(join.filter())
            {
                let join = join.builder().with_filter(Some(filter)).build()?;
                return Ok(Transformed::yes(Arc::new(join) as Arc<dyn ExecutionPlan>));
            }
            if let Some(join) = node.downcast_ref::<NestedLoopJoinExec>()
                && let Some(filter) = reordered(join.filter())
            {
                let join = NestedLoopJoinExecBuilder::from(join)
                    .with_filter(Some(filter))
                    .build()?;
                return Ok(Transformed::yes(Arc::new(join) as Arc<dyn ExecutionPlan>));
            }
            Ok(Transformed::no(node))
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "strata_qual_order"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `predicate`'s top-level ANDs stably sorted by cost; None where they are in that order already.
fn ordered(predicate: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Option<Arc<dyn PhysicalExpr>> {
    fn conjuncts(e: &Arc<dyn PhysicalExpr>, into: &mut Vec<Arc<dyn PhysicalExpr>>) {
        match e.downcast_ref::<BinaryExpr>() {
            Some(and) if *and.op() == Operator::And => {
                conjuncts(and.left(), into);
                conjuncts(and.right(), into);
            }
            _ => into.push(e.clone()),
        }
    }
    let mut quals = Vec::new();
    conjuncts(predicate, &mut quals);
    let costs: Vec<f64> = quals.iter().map(|q| cost(q, schema)).collect();
    if costs.is_sorted() {
        return None;
    }
    let mut order: Vec<usize> = (0..quals.len()).collect();
    order.sort_by(|&a, &b| costs[a].total_cmp(&costs[b]));
    let quals: Vec<_> = order.into_iter().map(|k| quals[k].clone()).collect();
    Some(and_of(&quals))
}

/// The AND of `quals` in their order: left-deep as the planner writes a few, of halves past 64 as
/// the parser writes a long chain (the vendored sqlparser's AND trees), within the stack.
fn and_of(quals: &[Arc<dyn PhysicalExpr>]) -> Arc<dyn PhysicalExpr> {
    let and = |l, r| Arc::new(BinaryExpr::new(l, Operator::And, r)) as Arc<dyn PhysicalExpr>;
    if quals.len() > 64 {
        let (left, right) = quals.split_at(quals.len() / 2);
        return and(and_of(left), and_of(right));
    }
    let mut quals = quals.iter().cloned();
    let first = quals.next().expect("a predicate has a qual");
    quals.fold(first, and)
}

/// cost_qual_eval's per-tuple cost of `e`, in units of cpu_operator_cost: each operator's and
/// function's procost (1 but for the few pg_proc prices higher, to_tsvector's 100); none for
/// columns, constants, AND, OR, NOT, IS [NOT] NULL, CASE and COALESCE. `x IN (…)` is Postgres's
/// `x = ANY (…)`: half its items' comparisons, or one hash and one comparison from 9 constants
/// on (MIN_ARRAY_SIZE_FOR_HASHED_SAOP). The `strata_*_key` wrappers are part of the comparison
/// they order by Postgres rules, so free like its own operator. A cast is a function, but none between integers, where
/// Postgres has a cross-type operator (`int4 < int8`) that DataFusion casts for.
fn cost(e: &Arc<dyn PhysicalExpr>, schema: &Schema) -> f64 {
    use datafusion::physical_expr::ScalarFunctionExpr;
    use datafusion::physical_expr::expressions::{
        CastExpr, InListExpr, LikeExpr, NegativeExpr, TryCastExpr,
    };
    let children: f64 = e.children().into_iter().map(|c| cost(c, schema)).sum();
    let own = if let Some(b) = e.downcast_ref::<BinaryExpr>() {
        match b.op() {
            Operator::And | Operator::Or => 0.0,
            _ => 1.0,
        }
    } else if let Some(cast) = e.downcast_ref::<CastExpr>() {
        let widened = cast.cast_type().is_integer()
            && cast.expr().data_type(schema).is_ok_and(|t| t.is_integer());
        if widened { 0.0 } else { 1.0 }
    } else if let Some(list) = e.downcast_ref::<InListExpr>() {
        let constants = list
            .list()
            .iter()
            .all(|i| i.downcast_ref::<Literal>().is_some());
        match list.list().len() {
            n if n >= 9 && constants => 2.0,
            n => 0.5 * n as f64,
        }
    } else if let Some(f) = e.downcast_ref::<ScalarFunctionExpr>() {
        match f.name() {
            "coalesce" | "make_array" => 0.0,
            name if name.starts_with("strata_") && name.ends_with("_key") => 0.0,
            name => (crate::describe::builtins().ok())
                .and_then(|b| b.procost(name))
                .unwrap_or(1) as f64,
        }
    } else if e.downcast_ref::<TryCastExpr>().is_some()
        || e.downcast_ref::<NegativeExpr>().is_some()
        || e.downcast_ref::<LikeExpr>().is_some()
    {
        1.0
    } else {
        // Columns, literals, NOT, IS [NOT] NULL, CASE, and what else Postgres charges nothing.
        0.0
    };
    own + children
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field};

    use super::*;

    fn schema() -> Schema {
        Schema::new(vec![
            Field::new("i", DataType::Int32, true),
            Field::new("k", DataType::Int32, true),
        ])
    }

    fn col(name: &str) -> Arc<dyn PhysicalExpr> {
        Arc::new(Column::new_with_schema(name, &schema()).unwrap())
    }

    fn int(v: i32) -> Arc<dyn PhysicalExpr> {
        Arc::new(Literal::new(ScalarValue::Int32(Some(v))))
    }

    fn op(
        l: Arc<dyn PhysicalExpr>,
        o: Operator,
        r: Arc<dyn PhysicalExpr>,
    ) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(l, o, r))
    }

    fn order_of(quals: Vec<Arc<dyn PhysicalExpr>>) -> Option<String> {
        ordered(&and_of(&quals), &schema()).map(|p| p.to_string())
    }

    /// `1 / i > 1 AND i <> 0` must test `i <> 0` before it divides, as Postgres does whatever
    /// the written order, so the zero it rejects is never divided by.
    #[test]
    fn cheaper_quals_go_first() {
        let divide = op(op(int(1), Operator::Divide, col("i")), Operator::Gt, int(1));
        let nonzero = op(col("i"), Operator::NotEq, int(0));
        assert_eq!(
            order_of(vec![divide.clone(), nonzero.clone()]).as_deref(),
            Some("i@0 != 0 AND 1 / i@0 > 1")
        );
        assert_eq!(order_of(vec![nonzero, divide]), None);
    }

    /// Equal costs keep the written order (a stable sort): `i + 1 > 2 AND k + 1 > 2 AND i > 0`
    /// runs `i > 0` first and the two others as written, as Postgres's EXPLAIN shows.
    #[test]
    fn equal_costs_keep_their_order() {
        let plus = |c| op(op(col(c), Operator::Plus, int(1)), Operator::Gt, int(2));
        let positive = op(col("i"), Operator::Gt, int(0));
        assert_eq!(
            order_of(vec![plus("i"), plus("k"), positive]).as_deref(),
            Some("i@0 > 0 AND i@0 + 1 > 2 AND k@1 + 1 > 2")
        );
    }

    /// A long chain stays a tree of halves, not one as deep as its quals (D214).
    #[test]
    fn long_chains_stay_shallow() {
        let mut quals: Vec<_> = (0..1000)
            .map(|v| op(op(col("i"), Operator::Plus, int(v)), Operator::Gt, int(0)))
            .collect();
        quals.push(op(col("k"), Operator::Gt, int(0)));
        let p = ordered(&and_of(&quals), &schema()).unwrap();
        fn depth(e: &Arc<dyn PhysicalExpr>) -> usize {
            match e.downcast_ref::<BinaryExpr>() {
                Some(b) if *b.op() == Operator::And => 1 + depth(b.left()).max(depth(b.right())),
                _ => 0,
            }
        }
        assert!(depth(&p) < 100, "depth {}", depth(&p));
        assert!(p.to_string().starts_with("k@1 > 0 AND"));
    }
}
