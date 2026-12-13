use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::{FromRow, PgPool};
use tokio::sync::{watch, Notify};
use uuid::Uuid;

use crate::adapter::nats::publisher::RawEventPublisher;
use crate::domain::errors::DomainError;

#[derive(Debug, Clone, FromRow)]
pub struct OutboxRecord {
    pub id: i64,
    pub event_id: Uuid,
    pub subject: String,
    pub correlation_id: String,
    pub payload: Vec<u8>,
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
            "SELECT id, event_id, subject, correlation_id, payload, attempts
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

pub struct OutboxRelayConfig {
    pub poll_interval: Duration,
    pub batch_size: i64,
    pub publish_timeout: Duration,
    pub base_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for OutboxRelayConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_millis(250),
            batch_size: 50,
            publish_timeout: Duration::from_secs(5),
            base_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(30),
        }
    }
}

type ClockFn = Box<dyn Fn() -> DateTime<Utc> + Send + Sync>;

pub struct OutboxRelay {
    store: Arc<dyn OutboxStore>,
    publisher: Arc<dyn RawEventPublisher>,
    notify: Arc<Notify>,
    cfg: OutboxRelayConfig,
    clock: ClockFn,
}

impl OutboxRelay {
    pub fn new(
        pool: PgPool,
        publisher: Arc<dyn RawEventPublisher>,
        notify: Arc<Notify>,
        cfg: OutboxRelayConfig,
    ) -> Self {
        Self::with_store(
            Arc::new(PostgresOutboxStore::new(pool)),
            publisher,
            notify,
            cfg,
        )
    }

    pub fn with_store(
        store: Arc<dyn OutboxStore>,
        publisher: Arc<dyn RawEventPublisher>,
        notify: Arc<Notify>,
        cfg: OutboxRelayConfig,
    ) -> Self {
        Self {
            store,
            publisher,
            notify,
            cfg,
            clock: Box::new(Utc::now),
        }
    }

    pub async fn run(self, mut shutdown_rx: watch::Receiver<bool>) {
        let mut ticker = tokio::time::interval(self.cfg.poll_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        self.drain(&shutdown_rx).await;

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    tracing::info!("outbox relay stopped gracefully");
                    return;
                }
                _ = self.notify.notified() => {
                    self.drain(&shutdown_rx).await;
                }
                _ = ticker.tick() => {
                    self.drain(&shutdown_rx).await;
                }
            }
        }
    }

    async fn drain(&self, shutdown_rx: &watch::Receiver<bool>) {
        while !*shutdown_rx.borrow() {
            match self.process_batch().await {
                Ok(processed) if (processed as i64) >= self.cfg.batch_size => continue,
                Ok(_) => return,
                Err(err) => {
                    tracing::error!(error = %err, "outbox relay batch error");
                    return;
                }
            }
        }
    }

    pub async fn process_batch(&self) -> Result<usize, DomainError> {
        let now = (self.clock)();
        let Some(mut batch) = self.store.claim_pending(now, self.cfg.batch_size).await? else {
            return Ok(0);
        };

        let records = batch.records().to_vec();
        let count = records.len();

        for rec in records {
            let pub_result = tokio::time::timeout(
                self.cfg.publish_timeout,
                self.publisher.publish_raw(
                    &rec.subject,
                    rec.event_id,
                    &rec.correlation_id,
                    rec.payload,
                ),
            )
            .await;

            match pub_result {
                Ok(Ok(())) => {
                    batch.mark_published(rec.id, (self.clock)()).await?;
                }
                Ok(Err(err)) => {
                    let backoff =
                        backoff_duration(rec.attempts, self.cfg.base_backoff, self.cfg.max_backoff);
                    let next_attempt = (self.clock)()
                        + chrono::Duration::from_std(backoff)
                            .unwrap_or_else(|_| chrono::Duration::seconds(30));
                    tracing::warn!(
                        outbox_id = rec.id,
                        event_id = %rec.event_id,
                        subject = %rec.subject,
                        attempts = rec.attempts + 1,
                        next_attempt_at = %next_attempt,
                        error = %err,
                        "failed to publish outbox event; scheduled retry"
                    );
                    batch
                        .mark_failed(rec.id, &err.to_string(), next_attempt)
                        .await?;
                }
                Err(_) => {
                    let backoff =
                        backoff_duration(rec.attempts, self.cfg.base_backoff, self.cfg.max_backoff);
                    let next_attempt = (self.clock)()
                        + chrono::Duration::from_std(backoff)
                            .unwrap_or_else(|_| chrono::Duration::seconds(30));
                    let msg = format!("publish timeout after {:?}", self.cfg.publish_timeout);
                    tracing::warn!(
                        outbox_id = rec.id,
                        event_id = %rec.event_id,
                        subject = %rec.subject,
                        attempts = rec.attempts + 1,
                        next_attempt_at = %next_attempt,
                        error = %msg,
                        "timed out publishing outbox event; scheduled retry"
                    );
                    batch.mark_failed(rec.id, &msg, next_attempt).await?;
                }
            }
        }

        batch.commit().await?;
        Ok(count)
    }
}

pub fn backoff_duration(attempts: i32, base: Duration, max: Duration) -> Duration {
    let shift = attempts.clamp(0, 10) as u32;
    let multiplier = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
    base.saturating_mul(multiplier).min(max)
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Mutex;

    use super::*;

    #[derive(Clone)]
    struct FakeRow {
        rec: OutboxRecord,
        published_at: Option<DateTime<Utc>>,
        last_error: Option<String>,
        next_attempt_at: DateTime<Utc>,
    }

    struct FakeStore {
        rows: Arc<Mutex<Vec<FakeRow>>>,
    }

    enum FakeOutboxOutcome {
        Published(DateTime<Utc>),
        Failed(String, DateTime<Utc>),
    }

    struct FakeBatchTx {
        rows: Arc<Mutex<Vec<FakeRow>>>,
        records: Vec<OutboxRecord>,
        updates: Vec<(i64, FakeOutboxOutcome)>,
    }

    #[async_trait]
    impl OutboxBatchTx for FakeBatchTx {
        fn records(&self) -> &[OutboxRecord] {
            &self.records
        }

        async fn mark_published(
            &mut self,
            id: i64,
            published_at: DateTime<Utc>,
        ) -> Result<(), DomainError> {
            self.updates
                .push((id, FakeOutboxOutcome::Published(published_at)));
            Ok(())
        }

        async fn mark_failed(
            &mut self,
            id: i64,
            last_error: &str,
            next_attempt_at: DateTime<Utc>,
        ) -> Result<(), DomainError> {
            self.updates.push((
                id,
                FakeOutboxOutcome::Failed(last_error.to_string(), next_attempt_at),
            ));
            Ok(())
        }

        async fn commit(self: Box<Self>) -> Result<(), DomainError> {
            let mut rows = self.rows.lock().unwrap();
            for (id, outcome) in self.updates {
                if let Some(row) = rows.iter_mut().find(|r| r.rec.id == id) {
                    match outcome {
                        FakeOutboxOutcome::Published(ts) => {
                            row.published_at = Some(ts);
                            row.last_error = None;
                        }
                        FakeOutboxOutcome::Failed(err, next) => {
                            row.rec.attempts += 1;
                            row.last_error = Some(err);
                            row.next_attempt_at = next;
                        }
                    }
                }
            }
            Ok(())
        }
    }

    #[async_trait]
    impl OutboxStore for FakeStore {
        async fn claim_pending(
            &self,
            now: DateTime<Utc>,
            limit: i64,
        ) -> Result<Option<Box<dyn OutboxBatchTx>>, DomainError> {
            let rows = self.rows.lock().unwrap();
            let ready: Vec<OutboxRecord> = rows
                .iter()
                .filter(|r| r.published_at.is_none() && r.next_attempt_at <= now)
                .take(limit as usize)
                .map(|r| r.rec.clone())
                .collect();
            if ready.is_empty() {
                return Ok(None);
            }
            Ok(Some(Box::new(FakeBatchTx {
                rows: Arc::clone(&self.rows),
                records: ready,
                updates: Vec::new(),
            })))
        }
    }

    struct FakePublisher {
        fail_ids: Mutex<HashSet<Uuid>>,
        published: Mutex<Vec<Uuid>>,
    }

    #[async_trait]
    impl RawEventPublisher for FakePublisher {
        async fn publish_raw(
            &self,
            _subject: &str,
            event_id: Uuid,
            _correlation_id: &str,
            _payload: Vec<u8>,
        ) -> Result<(), DomainError> {
            if self.fail_ids.lock().unwrap().contains(&event_id) {
                return Err(DomainError::Unavailable("nats unreachable".to_string()));
            }
            self.published.lock().unwrap().push(event_id);
            Ok(())
        }
    }

    #[test]
    fn backoff_is_exponential_and_capped() {
        let base = Duration::from_secs(1);
        let max = Duration::from_secs(30);
        assert_eq!(backoff_duration(0, base, max), Duration::from_secs(1));
        assert_eq!(backoff_duration(1, base, max), Duration::from_secs(2));
        assert_eq!(backoff_duration(2, base, max), Duration::from_secs(4));
        assert_eq!(backoff_duration(3, base, max), Duration::from_secs(8));
        assert_eq!(backoff_duration(4, base, max), Duration::from_secs(16));
        assert_eq!(backoff_duration(5, base, max), Duration::from_secs(30));
        assert_eq!(backoff_duration(20, base, max), Duration::from_secs(30));
    }

    #[tokio::test]
    async fn relay_publishes_and_retries_failed_events_after_backoff() {
        let base_time = DateTime::parse_from_rfc3339("2026-12-13T18:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let clock_state = Arc::new(Mutex::new(base_time));
        let ev1 = Uuid::new_v4();
        let ev2 = Uuid::new_v4();

        let rows = Arc::new(Mutex::new(vec![
            FakeRow {
                rec: OutboxRecord {
                    id: 1,
                    event_id: ev1,
                    subject: "forge.smiths.v1.onboarded".to_string(),
                    correlation_id: "c1".to_string(),
                    payload: vec![1, 2],
                    attempts: 0,
                },
                published_at: None,
                last_error: None,
                next_attempt_at: base_time,
            },
            FakeRow {
                rec: OutboxRecord {
                    id: 2,
                    event_id: ev2,
                    subject: "forge.smiths.v1.deactivated".to_string(),
                    correlation_id: "c2".to_string(),
                    payload: vec![3, 4],
                    attempts: 0,
                },
                published_at: None,
                last_error: None,
                next_attempt_at: base_time,
            },
        ]));

        let store = Arc::new(FakeStore {
            rows: Arc::clone(&rows),
        });
        let publisher = Arc::new(FakePublisher {
            fail_ids: Mutex::new(HashSet::from([ev2])),
            published: Mutex::new(Vec::new()),
        });

        let clock_clone = Arc::clone(&clock_state);
        let mut relay = OutboxRelay::with_store(
            store,
            publisher.clone(),
            Arc::new(Notify::new()),
            OutboxRelayConfig::default(),
        );
        relay.clock = Box::new(move || *clock_clone.lock().unwrap());

        // First batch: ev1 succeeds, ev2 fails and is backed off by 1s.
        assert_eq!(relay.process_batch().await.unwrap(), 2);
        {
            let guard = rows.lock().unwrap();
            assert!(guard[0].published_at.is_some());
            assert!(guard[1].published_at.is_none());
            assert_eq!(guard[1].rec.attempts, 1);
            assert_eq!(
                guard[1].next_attempt_at,
                base_time + chrono::Duration::seconds(1)
            );
        }

        // Before backoff elapses, nothing is claimed.
        assert_eq!(relay.process_batch().await.unwrap(), 0);

        // Advance clock and heal NATS -> ev2 succeeds.
        *clock_state.lock().unwrap() = base_time + chrono::Duration::seconds(2);
        publisher.fail_ids.lock().unwrap().remove(&ev2);
        assert_eq!(relay.process_batch().await.unwrap(), 1);
        assert!(rows.lock().unwrap()[1].published_at.is_some());
        assert_eq!(publisher.published.lock().unwrap().len(), 2);
    }
}
