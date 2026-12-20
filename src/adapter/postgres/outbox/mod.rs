mod relay;
mod store;

#[cfg(test)]
mod tests;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::FromRow;
use uuid::Uuid;

use crate::domain::errors::DomainError;

pub use relay::{backoff_duration, OutboxRelay, OutboxRelayConfig};
pub use store::PostgresOutboxStore;

#[derive(Debug, Clone, FromRow)]
pub struct OutboxRecord {
    pub id: i64,
    pub event_id: Uuid,
    pub subject: String,
    pub correlation_id: String,
    pub payload: Vec<u8>,
    pub traceparent: String,
    pub tracestate: String,
    pub attempts: i32,
}

#[async_trait]
pub trait OutboxBatchTx: Send {
    fn records(&self) -> &[OutboxRecord];
    async fn mark_published(
        &mut self,
        id: i64,
        published_at: DateTime<Utc>,
    ) -> Result<(), DomainError>;
    async fn mark_failed(
        &mut self,
        id: i64,
        last_error: &str,
        next_attempt_at: DateTime<Utc>,
    ) -> Result<(), DomainError>;
    async fn commit(self: Box<Self>) -> Result<(), DomainError>;
}

#[async_trait]
pub trait OutboxStore: Send + Sync {
    async fn claim_pending(
        &self,
        now: DateTime<Utc>,
        limit: i64,
    ) -> Result<Option<Box<dyn OutboxBatchTx>>, DomainError>;
}
