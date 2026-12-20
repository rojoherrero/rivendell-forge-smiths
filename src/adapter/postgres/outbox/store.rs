use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::PgPool;

use super::{OutboxBatchTx, OutboxRecord, OutboxStore};
use crate::domain::errors::DomainError;

pub struct PostgresOutboxStore {
    pool: PgPool,
}

impl PostgresOutboxStore {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

struct PostgresOutboxBatchTx {
    tx: sqlx::Transaction<'static, sqlx::Postgres>,
    records: Vec<OutboxRecord>,
}

#[async_trait]
impl OutboxBatchTx for PostgresOutboxBatchTx {
    fn records(&self) -> &[OutboxRecord] {
        &self.records
    }

    async fn mark_published(
        &mut self,
        id: i64,
        published_at: DateTime<Utc>,
    ) -> Result<(), DomainError> {
        sqlx::query(
            "UPDATE outbox_events
             SET published_at = $2,
                 last_error = NULL
             WHERE id = $1",
        )
        .bind(id)
        .bind(published_at)
        .execute(&mut *self.tx)
        .await
        .map_err(|e| DomainError::Internal(format!("mark outbox {id} published: {e}")))?;
        Ok(())
    }

    async fn mark_failed(
        &mut self,
        id: i64,
        last_error: &str,
        next_attempt_at: DateTime<Utc>,
    ) -> Result<(), DomainError> {
        sqlx::query(
            "UPDATE outbox_events
             SET attempts = attempts + 1,
                 last_error = $2,
                 next_attempt_at = $3
             WHERE id = $1",
        )
        .bind(id)
        .bind(last_error)
        .bind(next_attempt_at)
        .execute(&mut *self.tx)
        .await
        .map_err(|e| DomainError::Internal(format!("mark outbox {id} failed: {e}")))?;
        Ok(())
    }

    async fn commit(self: Box<Self>) -> Result<(), DomainError> {
        self.tx
            .commit()
            .await
            .map_err(|e| DomainError::Internal(format!("commit outbox relay tx: {e}")))
    }
}

#[async_trait]
impl OutboxStore for PostgresOutboxStore {
    async fn claim_pending(
        &self,
        now: DateTime<Utc>,
        limit: i64,
    ) -> Result<Option<Box<dyn OutboxBatchTx>>, DomainError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| DomainError::Internal(format!("begin outbox relay tx: {e}")))?;

        let records: Vec<OutboxRecord> = sqlx::query_as(
            "SELECT id, event_id, subject, correlation_id, payload, traceparent, tracestate, attempts
             FROM outbox_events
             WHERE published_at IS NULL
               AND next_attempt_at <= $1
             ORDER BY id ASC
             LIMIT $2
             FOR UPDATE SKIP LOCKED",
        )
        .bind(now)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| DomainError::Internal(format!("claim pending outbox events: {e}")))?;

        if records.is_empty() {
            return Ok(None);
        }

        Ok(Some(Box::new(PostgresOutboxBatchTx { tx, records })))
    }
}
