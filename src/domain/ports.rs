use async_trait::async_trait;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::domain::errors::DomainError;
use crate::domain::events::OutboundSmithEvent;
use crate::domain::model::{ListSmithsFilter, Smith, SmithPage, Specialty};

/// Scoped database transaction handle (`TxScope` per ADR 0005).
/// Dropping a `SmithTx` without calling `.commit().await` rolls back automatically.
#[async_trait]
pub trait SmithTx: Send {
    /// Atomically records an inbound `event_id` in `processed_events` (`ON CONFLICT DO NOTHING`).
    /// Returns `true` if inserted (caller should process), or `false` if already processed.
    async fn mark_event_processed(
        &mut self,
        event_id: Uuid,
        event_type: &str,
        processed_at: DateTime<Utc>,
    ) -> Result<bool, DomainError>;

    async fn find_by_id(&mut self, identity_id: Uuid) -> Result<Option<Smith>, DomainError>;

    async fn list(&mut self, filter: &ListSmithsFilter) -> Result<SmithPage, DomainError>;

    async fn upsert_smith(&mut self, smith: &Smith) -> Result<(), DomainError>;

    async fn replace_specialties(
        &mut self,
        identity_id: Uuid,
        specialties: &[Specialty],
    ) -> Result<(), DomainError>;

    /// Atomically enqueues an outbound domain event in `outbox_events` inside
    /// the current database transaction.
    async fn enqueue_event(&mut self, event: OutboundSmithEvent) -> Result<(), DomainError>;

    async fn commit(self: Box<Self>) -> Result<(), DomainError>;
}

/// Outbound UnitOfWork port creating scoped transactional handles.
#[async_trait]
pub trait UnitOfWork: Send + Sync {
    async fn begin_tx(&self) -> Result<Box<dyn SmithTx>, DomainError>;
}

/// Outbound stateless token verifier port (implemented via cached Ed25519 JWKS).
#[async_trait]
pub trait TokenVerifier: Send + Sync {
    async fn verify(&self, token: &str) -> Result<crate::domain::model::Claims, DomainError>;
}

/// Outbound dependency readiness checker for `/readyz`.
#[async_trait]
pub trait ReadinessChecker: Send + Sync {
    async fn check_ready(&self) -> Result<(), DomainError>;
}
