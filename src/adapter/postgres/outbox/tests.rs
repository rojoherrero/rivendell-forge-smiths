use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::{watch, Notify};
use uuid::Uuid;

use super::*;
use crate::adapter::nats::publisher::RawEventPublisher;
use crate::domain::errors::DomainError;

#[derive(Clone)]
struct FakeRow {
    rec: OutboxRecord,
    published_at: Option<DateTime<Utc>>,
    last_error: Option<String>,
    next_attempt_at: DateTime<Utc>,
}

struct FakeStore {
    rows: Arc<Mutex<Vec<FakeRow>>>,
    fail_claim: bool,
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
        if self.fail_claim {
            return Err(DomainError::Internal("db error".to_string()));
        }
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
    delay: Duration,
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
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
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
    assert_eq!(backoff_duration(-5, base, max), Duration::from_secs(1));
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
        fail_claim: false,
    });
    let publisher = Arc::new(FakePublisher {
        fail_ids: Mutex::new(HashSet::from([ev2])),
        delay: Duration::ZERO,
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

    assert_eq!(relay.process_batch().await.unwrap(), 0);

    *clock_state.lock().unwrap() = base_time + chrono::Duration::seconds(2);
    publisher.fail_ids.lock().unwrap().remove(&ev2);
    assert_eq!(relay.process_batch().await.unwrap(), 1);
    assert!(rows.lock().unwrap()[1].published_at.is_some());
    assert_eq!(publisher.published.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn relay_schedules_retry_on_publish_timeout() {
    let now = Utc::now();
    let ev = Uuid::new_v4();
    let rows = Arc::new(Mutex::new(vec![FakeRow {
        rec: OutboxRecord {
            id: 10,
            event_id: ev,
            subject: "forge.smiths.v1.onboarded".to_string(),
            correlation_id: "c-timeout".to_string(),
            payload: vec![9],
            attempts: 0,
        },
        published_at: None,
        last_error: None,
        next_attempt_at: now,
    }]));

    let store = Arc::new(FakeStore {
        rows: Arc::clone(&rows),
        fail_claim: false,
    });
    let publisher = Arc::new(FakePublisher {
        fail_ids: Mutex::new(HashSet::new()),
        delay: Duration::from_millis(80),
        published: Mutex::new(Vec::new()),
    });

    let relay = OutboxRelay::with_store(
        store,
        publisher,
        Arc::new(Notify::new()),
        OutboxRelayConfig {
            publish_timeout: Duration::from_millis(15),
            ..OutboxRelayConfig::default()
        },
    );

    assert_eq!(relay.process_batch().await.unwrap(), 1);
    let guard = rows.lock().unwrap();
    assert!(guard[0].published_at.is_none());
    assert_eq!(guard[0].rec.attempts, 1);
    assert!(guard[0]
        .last_error
        .as_deref()
        .unwrap()
        .contains("publish timeout"));
}

#[tokio::test]
async fn relay_run_handles_notify_poll_store_error_and_shutdown() {
    let now = Utc::now();
    let rows = Arc::new(Mutex::new(Vec::new()));
    let store = Arc::new(FakeStore {
        rows: Arc::clone(&rows),
        fail_claim: false,
    });
    let publisher = Arc::new(FakePublisher {
        fail_ids: Mutex::new(HashSet::new()),
        delay: Duration::ZERO,
        published: Mutex::new(Vec::new()),
    });
    let notify = Arc::new(Notify::new());
    let relay = OutboxRelay::with_store(
        store,
        publisher.clone(),
        notify.clone(),
        OutboxRelayConfig {
            poll_interval: Duration::from_millis(25),
            batch_size: 1,
            ..OutboxRelayConfig::default()
        },
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(relay.run(shutdown_rx));

    // Enqueue 2 records so drain loops across batch_size == 1 via notify wakeup
    let ev1 = Uuid::new_v4();
    let ev2 = Uuid::new_v4();
    {
        let mut guard = rows.lock().unwrap();
        for (id, ev) in [(1, ev1), (2, ev2)] {
            guard.push(FakeRow {
                rec: OutboxRecord {
                    id,
                    event_id: ev,
                    subject: "forge.smiths.v1.onboarded".to_string(),
                    correlation_id: "c-run".to_string(),
                    payload: vec![1],
                    attempts: 0,
                },
                published_at: None,
                last_error: None,
                next_attempt_at: now - chrono::Duration::seconds(1),
            });
        }
    }
    notify.notify_one();

    // Let notify + poll tick run
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(publisher.published.lock().unwrap().len(), 2);

    shutdown_tx.send(true).unwrap();
    handle.await.unwrap();

    // Also verify drain logs and returns cleanly on store error
    let failing_store = Arc::new(FakeStore {
        rows: Arc::new(Mutex::new(Vec::new())),
        fail_claim: true,
    });
    let err_relay = OutboxRelay::with_store(
        failing_store,
        publisher,
        Arc::new(Notify::new()),
        OutboxRelayConfig {
            poll_interval: Duration::from_millis(20),
            ..OutboxRelayConfig::default()
        },
    );
    let (tx2, rx2) = watch::channel(false);
    let handle2 = tokio::spawn(err_relay.run(rx2));
    tokio::time::sleep(Duration::from_millis(35)).await;
    tx2.send(true).unwrap();
    handle2.await.unwrap();
}
