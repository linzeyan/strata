//! Sorts of rows that have no columns.

use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::Result;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Literal;
use datafusion::physical_expr::projection::ProjectionExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::output_requirements::OutputRequirements;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::scalar_subquery::ScalarSubqueryExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;

/// `SELECT FROM t ORDER BY random()` sorts rows of no columns, which Postgres returns (one empty
/// row each); DataFusion's SortExec and SortPreservingMergeExec build their output batches from
/// the input's columns, and of none Arrow refuses the batch ("must either specify a row count or
/// at least one column"). A sort is given a constant column to carry the rows, which a
/// projection of no columns drops again above it (as DataFusion's own `ProjectionExec: expr=[]`
/// over `ORDER BY k` does). The keys are evaluated as before, volatile ones included.
#[derive(Debug)]
pub struct ColumnlessSorts;

impl PhysicalOptimizerRule for ColumnlessSorts {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let sorts = node.downcast_ref::<SortExec>().is_some()
                || node.downcast_ref::<SortPreservingMergeExec>().is_some();
            let [input] = node.children()[..] else {
                return Ok(Transformed::no(node));
            };
            if !sorts || !input.schema().fields().is_empty() {
                return Ok(Transformed::no(node));
            }
            let carrier = Arc::new(Literal::new(ScalarValue::Boolean(Some(true))));
            let carried = ProjectionExec::try_new(
                [ProjectionExpr::new(
                    carrier as Arc<dyn PhysicalExpr>,
                    "?column?",
                )],
                Arc::clone(input),
            )?;
            let sorted = Arc::clone(&node).with_new_children(vec![Arc::new(carried)])?;
            let none: [ProjectionExpr; 0] = [];
            let above = ProjectionExec::try_new(none, sorted)?;
            Ok(Transformed::yes(Arc::new(above) as Arc<dyn ExecutionPlan>))
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "strata_columnless_sorts"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `ORDER BY (SELECT v FROM t WHERE …), k`: an uncorrelated scalar subquery puts DataFusion's
/// ScalarSubqueryExec above the plan, and OutputRequirements looks for the query's ORDER BY only
/// through nodes of one child, so that EnforceSorting found no ordering asked of the result and
/// dropped the sort. Ahead of DataFusion's rules, the requirement is taken of the
/// ScalarSubqueryExec's main input (its first child), as OutputRequirements takes it of a plan's
/// top; OutputRequirements' Remove mode takes it away again.
#[derive(Debug)]
pub struct SubqueryOrder;

impl SubqueryOrder {
    /// DataFusion's physical optimizer rules, this one first.
    pub fn with_default_rules() -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
        std::iter::once(Arc::new(SubqueryOrder) as Arc<dyn PhysicalOptimizerRule + Send + Sync>)
            .chain(datafusion::physical_optimizer::optimizer::PhysicalOptimizer::new().rules)
            .collect()
    }
}

impl PhysicalOptimizerRule for SubqueryOrder {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(subqueries) = plan.downcast_ref::<ScalarSubqueryExec>() else {
            return Ok(plan);
        };
        let mut children: Vec<Arc<dyn ExecutionPlan>> =
            subqueries.children().into_iter().cloned().collect();
        children[0] = match children[0].downcast_ref::<ScalarSubqueryExec>() {
            Some(_) => self.optimize(Arc::clone(&children[0]), config)?,
            None => {
                OutputRequirements::new_add_mode().optimize(Arc::clone(&children[0]), config)?
            }
        };
        Arc::clone(&plan).with_new_children(children)
    }

    fn name(&self) -> &str {
        "strata_subquery_order"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
