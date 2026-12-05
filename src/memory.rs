//! Memory for data on its way through the aggregator, which no operator keeps (design.md D18): an
//! INSERT's input waiting to be copied to the leaves, a segment file being decoded. DataFusion's
//! pool covers the operators; without a bound of their own, these grew with the number of
//! statements running at once (T8).
//!
//! A budget of its own rather than a share of the pool: a sort past its share holds what the pool
//! has left, and the scan beneath it could then not take its next segment.
//!
//! A holder that holds nothing waits for what it asks; one that holds some only takes more if it
//! is free now. No holder then waits while keeping memory another one waits for.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation, human_readable_size,
};
use datafusion::prelude::SessionConfig;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::server::Refusal;

/// As long as a statement waits for a leaf connection (cluster.rs).
const WAIT: Duration = Duration::from_secs(30);

#[derive(Debug)]
pub struct StreamMemory {
    /// In KiB.
    free: Arc<Semaphore>,
    total: u32,
}

/// Memory taken from a `StreamMemory`, given back when dropped.
#[derive(Debug, Default)]
pub struct Held(Option<OwnedSemaphorePermit>);

impl StreamMemory {
    pub fn new(mb: usize) -> Self {
        let total = u32::try_from(mb << 10).unwrap_or(u32::MAX);
        Self {
            free: Arc::new(Semaphore::new(total as usize)),
            total,
        }
    }

    /// The aggregator's, which main.rs puts in the session config.
    pub fn of(config: &SessionConfig) -> Result<Arc<Self>> {
        config
            .get_extension()
            .context("the session config has no StreamMemory")
    }

    /// `bytes`, for a holder that holds nothing, once they are free.
    pub async fn wait(&self, bytes: usize) -> Result<Held> {
        let kib = kib(bytes);
        ensure!(
            kib <= self.total,
            self.exhausted(&format!("{} MB at once", bytes >> 20))
        );
        let permit = tokio::time::timeout(WAIT, self.free.clone().acquire_many_owned(kib))
            .await
            .map_err(|_| {
                anyhow!(Refusal::new(
                    "53200",
                    format!(
                        "no streaming memory free within {}s: all of STRATA_STREAM_MEMORY_MB ({} \
                         MB) is in use",
                        WAIT.as_secs(),
                        self.total >> 10
                    )
                ))
            })?
            .expect("the semaphore is never closed");
        Ok(Held(Some(permit)))
    }

    /// Adds `bytes` to `held` if they are free now.
    pub fn try_add(&self, held: &mut Held, bytes: usize) -> bool {
        let Ok(permit) = self.free.clone().try_acquire_many_owned(kib(bytes)) else {
            return false;
        };
        match &mut held.0 {
            Some(held) => held.merge(permit),
            None => held.0 = Some(permit),
        }
        true
    }

    /// 53200, as for DataFusion's pool: `what` did not fit.
    pub fn exhausted(&self, what: &str) -> Refusal {
        Refusal::new(
            "53200",
            format!(
                "{what}: STRATA_STREAM_MEMORY_MB ({} MB) has no room for it",
                self.total >> 10
            ),
        )
    }
}

fn kib(bytes: usize) -> u32 {
    u32::try_from(bytes.div_ceil(1024)).unwrap_or(u32::MAX)
}

/// The most of the operator pool one statement may hold (STRATA_QUERY_MEMORY_PERCENT, in bytes),
/// which main.rs puts in the session config when it is under the whole pool.
#[derive(Debug)]
pub struct QueryLimit {
    pub bytes: usize,
    pub percent: usize,
}

/// One statement's view of the operator pool every statement shares, as SingleStore's resource
/// pools have QUERY_MEMORY_PERCENTAGE: past its limit the statement's sorts and aggregations
/// spill and its other operators fail, as they would at the pool's end, while the rest of the pool
/// stays for other statements. The shared pool still divides what it has among them.
#[derive(Debug)]
pub struct QueryPool {
    pool: Arc<dyn MemoryPool>,
    limit: QueryLimit,
    held: AtomicUsize,
}

impl QueryPool {
    pub fn new(pool: Arc<dyn MemoryPool>, limit: &QueryLimit) -> Self {
        Self {
            pool,
            limit: QueryLimit {
                bytes: limit.bytes,
                percent: limit.percent,
            },
            held: AtomicUsize::new(0),
        }
    }
}

impl std::fmt::Display for QueryPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.pool, f)
    }
}

impl MemoryPool for QueryPool {
    fn name(&self) -> &str {
        self.pool.name()
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.pool.register(consumer)
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.pool.unregister(consumer)
    }

    // What operators must have, as the shared pool grants it.
    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.pool.grow(reservation, additional);
        self.held.fetch_add(additional, Ordering::AcqRel);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.pool.shrink(reservation, shrink);
        self.held.fetch_sub(shrink, Ordering::AcqRel);
    }

    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> datafusion::error::Result<()> {
        let limit = self.limit.bytes;
        self.held
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                (held + additional <= limit).then_some(held + additional)
            })
            .map_err(|held| {
                DataFusionError::ResourcesExhausted(format!(
                    "Failed to allocate additional {} for {} with {} already allocated for this \
                     query - a query may hold {} (STRATA_QUERY_MEMORY_PERCENT={}% of the pool)",
                    human_readable_size(additional),
                    reservation.consumer().name(),
                    human_readable_size(held),
                    human_readable_size(limit),
                    self.limit.percent
                ))
            })?;
        if let Err(e) = self.pool.try_grow(reservation, additional) {
            self.held.fetch_sub(additional, Ordering::AcqRel);
            return Err(e);
        }
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.pool.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        match self.pool.memory_limit() {
            MemoryLimit::Finite(pool) => MemoryLimit::Finite(pool.min(self.limit.bytes)),
            _ => MemoryLimit::Finite(self.limit.bytes),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn free(memory: &StreamMemory) -> usize {
        memory.free.available_permits()
    }

    #[tokio::test]
    async fn a_holder_waits_for_memory_others_give_back() {
        let memory = Arc::new(StreamMemory::new(1));
        let first = memory.wait(1 << 20).await.unwrap();
        let waiting = tokio::spawn({
            let memory = memory.clone();
            async move { memory.wait(512 << 10).await.map(drop) }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished(), "took memory that was held");
        drop(first);
        waiting.await.unwrap().unwrap();
        assert_eq!(free(&memory), 1024);
    }

    #[tokio::test]
    async fn more_than_the_budget_fails_at_once() {
        let memory = StreamMemory::new(1);
        let e = memory.wait((1 << 20) + 1).await.unwrap_err();
        assert_eq!(crate::server::error_info(&e).code, "53200");
    }

    // Two statements under a limit of half the pool: neither may take more than its half, and what
    // one gives back is its own to take again.
    #[test]
    fn a_query_holds_at_most_its_part_of_the_pool() {
        use datafusion::execution::memory_pool::FairSpillPool;
        let shared: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(100));
        let limit = QueryLimit {
            bytes: 50,
            percent: 50,
        };
        let (a, b): (Arc<dyn MemoryPool>, Arc<dyn MemoryPool>) = (
            Arc::new(QueryPool::new(shared.clone(), &limit)),
            Arc::new(QueryPool::new(shared.clone(), &limit)),
        );
        let ra = MemoryConsumer::new("a").register(&a);
        let rb = MemoryConsumer::new("b").register(&b);
        ra.try_grow(40).unwrap();
        let e = ra.try_grow(11).unwrap_err().to_string();
        assert!(e.contains("STRATA_QUERY_MEMORY_PERCENT=50%"), "{e}");
        rb.try_grow(50).unwrap();
        assert_eq!(shared.reserved(), 90);
        ra.shrink(30);
        ra.try_grow(40).unwrap();
        assert!(ra.try_grow(1).is_err());
        assert_eq!(shared.reserved(), 100);
    }

    #[tokio::test]
    async fn a_holder_takes_more_only_if_it_is_free() {
        let memory = StreamMemory::new(1);
        let mut held = memory.wait(600 << 10).await.unwrap();
        assert!(!memory.try_add(&mut held, 600 << 10));
        assert!(memory.try_add(&mut held, 424 << 10));
        assert_eq!(free(&memory), 0);
        drop(held);
        assert_eq!(free(&memory), 1024);
    }
}
