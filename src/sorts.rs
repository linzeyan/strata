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
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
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
