//! An aggregate's limit hint no input can reach goes.

use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::Result;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;

/// DataFusion's TopK aggregation sizes its hash table at ten times the limit it is given:
/// `SELECT DISTINCT a … ORDER BY a LIMIT 9223372036854775807`, all rows to Postgres, overflowed
/// that and panicked, dropping the session. A limit past a tenth of usize is no limit any input
/// reaches, and the hint only saves work, so it is taken off. Runs after DataFusion's rules.
#[derive(Debug)]
pub struct ReachableLimits;

impl PhysicalOptimizerRule for ReachableLimits {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let Some(aggregate) = node.downcast_ref::<AggregateExec>() else {
                return Ok(Transformed::no(node));
            };
            match aggregate.limit_options() {
                Some(options) if options.limit() > usize::MAX / 10 => {
                    let unlimited = aggregate.with_new_limit_options(None);
                    Ok(Transformed::yes(
                        Arc::new(unlimited) as Arc<dyn ExecutionPlan>
                    ))
                }
                _ => Ok(Transformed::no(node)),
            }
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "strata_reachable_limits"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
