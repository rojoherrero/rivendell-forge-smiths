use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use opentelemetry::trace::Status;
use sqlx::PgPool;
use tokio::sync::{watch, Notify};
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use super::{OutboxBatchTx, OutboxRecord, OutboxStore, PostgresOutboxStore};
use crate::adapter::nats::publisher::RawEventPublisher;
use crate::domain::errors::DomainError;
use crate::observability::extract_trace_context;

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

pub(super) type ClockFn = Box<dyn Fn() -> DateTime<Utc> + Send + Sync>;

enum RecordOutcome {
    Published,
    Failed,
}

struct BatchOutcome {
    processed: usize,
    stopped_early: bool,
}

pub struct OutboxRelay {
    store: Arc<dyn OutboxStore>,
    publisher: Arc<dyn RawEventPublisher>,
    notify: Arc<Notify>,
    cfg: OutboxRelayConfig,
    pub(super) clock: ClockFn,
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
            match self.process_batch_inner(shutdown_rx).await {
                Ok(outcome)
                    if !outcome.stopped_early
                        && (outcome.processed as i64) >= self.cfg.batch_size =>
                {
                    continue
                }
                Ok(_) => return,
                Err(err) => {
                    tracing::error!(error = %err, "outbox relay batch error");
                    return;
                }
            }
        }
    }

    pub async fn process_batch(&self) -> Result<usize, DomainError> {
        let (_tx, shutdown_rx) = watch::channel(false);
        self.process_batch_with_shutdown(&shutdown_rx).await
    }

    pub async fn process_batch_with_shutdown(
        &self,
        shutdown_rx: &watch::Receiver<bool>,
    ) -> Result<usize, DomainError> {
        Ok(self.process_batch_inner(shutdown_rx).await?.processed)
    }

    async fn process_batch_inner(
        &self,
        shutdown_rx: &watch::Receiver<bool>,
    ) -> Result<BatchOutcome, DomainError> {
        let now = (self.clock)();
        let Some(mut batch) = self.store.claim_pending(now, self.cfg.batch_size).await? else {
            return Ok(BatchOutcome {
                processed: 0,
                stopped_early: false,
            });
        };

        let records = batch.records().to_vec();
        let total = records.len();
        let mut processed = 0usize;
        let mut stopped_early = false;

        for rec in records {
            if *shutdown_rx.borrow() {
                tracing::info!(
                    processed,
                    remaining = total - processed,
                    "shutdown signaled mid-batch; committing processed outbox records"
                );
                stopped_early = true;
                break;
            }

            let outcome = self.process_record(batch.as_mut(), rec).await?;
            processed += 1;

            if matches!(outcome, RecordOutcome::Failed) {
                tracing::warn!(
                    processed,
                    remaining = total - processed,
                    "short-circuiting remaining outbox batch after publish failure"
                );
                stopped_early = true;
                break;
            }
        }

        batch.commit().await?;
        Ok(BatchOutcome {
            processed,
            stopped_early,
        })
    }

    async fn process_record(
        &self,
        batch: &mut dyn OutboxBatchTx,
        mut rec: OutboxRecord,
    ) -> Result<RecordOutcome, DomainError> {
        let payload = std::mem::take(&mut rec.payload);
        let parent_cx = extract_trace_context(&rec.traceparent, &rec.tracestate);
        let span_name = format!("{} publish", rec.subject);
        let span = tracing::info_span!(
            "nats.publish",
            otel.name = %span_name,
            otel.kind = "producer",
            messaging.system = "nats",
            messaging.destination.name = %rec.subject,
            messaging.message.id = %rec.event_id,
            forge.correlation_id = %rec.correlation_id,
            otel.status_code = tracing::field::Empty,
        );
        let _ = span.set_parent(parent_cx);

        let span_inner = span.clone();
        async move {
            let pub_result = tokio::time::timeout(
                self.cfg.publish_timeout,
                self.publisher.publish_raw(
                    &rec.subject,
                    rec.event_id,
                    &rec.correlation_id,
                    payload,
                ),
            )
            .await;

            match pub_result {
                Ok(Ok(())) => {
                    batch.mark_published(rec.id, (self.clock)()).await?;
                    Ok(RecordOutcome::Published)
                }
                Ok(Err(err)) => {
                    let err_msg = err.to_string();
                    span_inner.record("otel.status_code", "ERROR");
                    span_inner.set_status(Status::error(err_msg.clone()));
                    self.schedule_retry(batch, &rec, &err_msg, "failed to publish")
                        .await?;
                    Ok(RecordOutcome::Failed)
                }
                Err(_) => {
                    let msg = format!("publish timeout after {:?}", self.cfg.publish_timeout);
                    span_inner.record("otel.status_code", "ERROR");
                    span_inner.set_status(Status::error(msg.clone()));
                    self.schedule_retry(batch, &rec, &msg, "timed out publishing")
                        .await?;
                    Ok(RecordOutcome::Failed)
                }
            }
        }
        .instrument(span)
        .await
    }

    async fn schedule_retry(
        &self,
        batch: &mut dyn OutboxBatchTx,
        rec: &OutboxRecord,
        error_msg: &str,
        reason_label: &str,
    ) -> Result<(), DomainError> {
        let backoff = backoff_duration(rec.attempts, self.cfg.base_backoff, self.cfg.max_backoff);
        let next_attempt = (self.clock)()
            + chrono::Duration::from_std(backoff).unwrap_or_else(|_| chrono::Duration::seconds(30));
        tracing::warn!(
            outbox_id = rec.id,
            event_id = %rec.event_id,
            subject = %rec.subject,
            attempts = rec.attempts + 1,
            next_attempt_at = %next_attempt,
            error = %error_msg,
            "{reason_label} outbox event; scheduled retry"
        );
        batch.mark_failed(rec.id, error_msg, next_attempt).await
    }
}

pub fn backoff_duration(attempts: i32, base: Duration, max: Duration) -> Duration {
    let shift = attempts.clamp(0, 10) as u32;
    let multiplier = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
    base.saturating_mul(multiplier).min(max)
}
