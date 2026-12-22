use crate::{Event, FinalityBuffer, Publisher};
use std::sync::Arc;
use tracing::{info, warn};

/// Owns the buffer-then-publish boundary shared by both ingesters: everything that
/// touches the finality buffer or the publisher goes through here, so the stream loops
/// stay about streaming.
pub struct EventProcessor {
    buffer: Arc<FinalityBuffer>,
    publisher: Arc<Publisher>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProcessOutcome {
    pub published: usize,
    pub dead_lettered: usize,
}

impl EventProcessor {
    pub fn new(buffer: Arc<FinalityBuffer>, publisher: Arc<Publisher>) -> Self {
        Self { buffer, publisher }
    }

    /// Buffers `event`, publishing whatever it confirms and dead-lettering whatever it evicts.
    /// `publish` already dead-letters its own failures, so a broken sidecar costs events but
    /// never stalls the stream.
    pub async fn process(
        &self,
        event: Event,
        finalized_slot: Option<u64>,
        pool_name: &str,
    ) -> ProcessOutcome {
        let result = self.buffer.add(event, finalized_slot);

        let mut published = 0;
        let mut dead_lettered = 0;

        for confirmed in &result.confirmed {
            use crate::publisher::Outcome;
            let outcome = self.publisher.publish(confirmed).await;
            match outcome {
                Outcome::Published => {
                    info!(pool = %pool_name, event_type = confirmed.event_type(), "Published confirmed event");
                    published += 1;
                }
                Outcome::DeadLettered => {
                    dead_lettered += 1;
                }
                Outcome::Lost => {
                    warn!(pool = %pool_name, event_id = %confirmed.meta().event_id, "Event lost after publish failure");
                }
            }
        }

        if !result.evicted.is_empty() {
            warn!(
                pool = %pool_name,
                evicted = result.evicted.len(),
                "Finality buffer overflow, dead-lettering events"
            );
            for evicted in &result.evicted {
                use crate::publisher::Outcome;
                let outcome = self
                    .publisher
                    .dead_letter(evicted, "finality buffer overflow")
                    .await;
                if outcome == Outcome::DeadLettered {
                    dead_lettered += 1;
                }
            }
        }

        ProcessOutcome {
            published,
            dead_lettered,
        }
    }

    /// Releases everything at or below `finalized_slot`. `Err` means the buffer is not in
    /// external-finality mode, which is a configuration error rather than a data error.
    pub async fn advance_finalized(
        &self,
        finalized_slot: u64,
        pool_name: &str,
    ) -> Result<ProcessOutcome, String> {
        let released = self.buffer.advance_finalized(finalized_slot)?;

        if released.is_empty() {
            return Ok(ProcessOutcome::default());
        }

        info!(
            pool = %pool_name,
            released = released.len(),
            slot = finalized_slot,
            "Finality poll released events"
        );

        let mut published = 0;
        let mut dead_lettered = 0;

        for event in &released {
            use crate::publisher::Outcome;
            let outcome = self.publisher.publish(event).await;
            match outcome {
                Outcome::Published => published += 1,
                Outcome::DeadLettered => dead_lettered += 1,
                Outcome::Lost => {
                    warn!(pool = %pool_name, event_id = %event.meta().event_id, "Event lost");
                }
            }
        }

        Ok(ProcessOutcome {
            published,
            dead_lettered,
        })
    }

    /// Publishes everything still buffered, for shutdown.
    pub async fn flush(&self, pool_name: &str) -> ProcessOutcome {
        let pending = self.buffer.flush();
        info!(pool = %pool_name, pending = pending.len(), "Flushing pending events");

        let mut published = 0;
        let mut dead_lettered = 0;

        for event in &pending {
            use crate::publisher::Outcome;
            let outcome = self.publisher.publish(event).await;
            match outcome {
                Outcome::Published => published += 1,
                Outcome::DeadLettered => dead_lettered += 1,
                Outcome::Lost => {
                    warn!(pool = %pool_name, event_id = %event.meta().event_id, "Event lost during flush");
                }
            }
        }

        ProcessOutcome {
            published,
            dead_lettered,
        }
    }
}
