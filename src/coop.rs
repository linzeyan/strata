//! Yield points above every operator, so a cancelled query stops and a heavy one shares the runtime.

use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::Result;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::execution_plan::SchedulingType;

/// DataFusion's own EnsureCooperative puts yield points above scans and exchanges only, enough
/// while every operator must poll its input to produce output. A join need not: one probe batch
/// matched against a large build side comes out as batch after batch from memory, and a sort or
/// an aggregation emits its whole result the same way. A tokio task stops only where it yields:
/// a cancelled self-join answered 57014 at once and then kept every core busy for seconds, and new
/// connections, cancel requests among them, waited behind it (T9). Wrapped, each operator spends
/// a unit of the task's budget per batch, and the task yields when the budget runs out.
#[derive(Debug)]
pub struct YieldEverywhere;

impl PhysicalOptimizerRule for YieldEverywhere {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Leaves are EnsureCooperative's, which runs first; exchanges already yield on their
        // channels, and a CooperativeExec is one.
        plan.transform_up(|plan| {
            Ok(
                if plan.children().is_empty()
                    || plan.properties().scheduling_type == SchedulingType::Cooperative
                {
                    Transformed::no(plan)
                } else {
                    Transformed::yes(Arc::new(CooperativeExec::new(plan)) as Arc<dyn ExecutionPlan>)
                },
            )
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "yield_everywhere"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::functions_aggregate::count::count_udaf;
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// Spawns a join that emits 512 batches from memory and aborts it as soon as it gives the
    /// (single-threaded) runtime back. Some(count) if it ran to the end first.
    async fn abort_join(rule: bool) -> Option<i64> {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let keys = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![0; 2048]))],
        )
        .unwrap();
        let mut state = SessionStateBuilder::new()
            .with_config(SessionConfig::new().with_target_partitions(1))
            .with_aggregate_functions(vec![count_udaf()]);
        if rule {
            state = state.with_physical_optimizer_rule(Arc::new(YieldEverywhere));
        }
        let ctx = SessionContext::new_with_state(state.build());
        let t = MemTable::try_new(schema, vec![vec![keys]]).unwrap();
        ctx.register_table("t", Arc::new(t)).unwrap();
        let df = ctx
            .sql("SELECT count(a.k) FROM t a JOIN t b ON a.k = b.k")
            .await
            .unwrap();
        let query = tokio::spawn(async move {
            let batches = df.collect().await.unwrap();
            let counts = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            counts.value(0)
        });
        tokio::task::yield_now().await;
        query.abort();
        match query.await {
            Ok(count) => Some(count),
            Err(e) => {
                assert!(e.is_cancelled());
                None
            }
        }
    }

    #[tokio::test]
    async fn a_cancelled_join_stops_where_it_would_have_run_on() {
        assert_eq!(
            abort_join(false).await,
            Some(2048 * 2048),
            "without the rule the join never yields, so the abort cannot land before it is done"
        );
        assert_eq!(abort_join(true).await, None);
    }
}
