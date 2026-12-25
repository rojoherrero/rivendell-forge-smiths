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
                traceparent: String::new(),
                tracestate: String::new(),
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
                traceparent: String::new(),
                tracestate: String::new(),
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
            traceparent: String::new(),
            tracestate: String::new(),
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
                    traceparent: String::new(),
                    tracestate: String::new(),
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

struct TraceCapturingPublisher {
    captured_traceparent: Mutex<Option<String>>,
    captured_tracestate: Mutex<Option<String>>,
}

#[async_trait]
impl RawEventPublisher for TraceCapturingPublisher {
    async fn publish_raw(
        &self,
        _subject: &str,
        _event_id: Uuid,
        _correlation_id: &str,
        _payload: Vec<u8>,
    ) -> Result<(), DomainError> {
        let carrier = crate::observability::capture_current_trace_context();
        *self.captured_traceparent.lock().unwrap() = Some(carrier.traceparent);
        *self.captured_tracestate.lock().unwrap() = Some(carrier.tracestate);
        Ok(())
    }
}

#[tokio::test]
async fn relay_reconstructs_parent_context_and_emits_producer_span() {
    use opentelemetry::trace::{SpanKind, TracerProvider as _};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::Registry;

    crate::observability::tests::init_test_tracing();
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let tracer = provider.tracer("outbox-relay-test");
    let subscriber = Registry::default().with(tracing_opentelemetry::layer().with_tracer(tracer));

    let trace_hex = "0af7651916cd43dd8448eb211c80319c";
    let parent_span_hex = "b7ad6b7169203331";
    let ev = Uuid::new_v4();
    let rows = Arc::new(Mutex::new(vec![FakeRow {
        rec: OutboxRecord {
            id: 42,
            event_id: ev,
            subject: "forge.smiths.v1.profile_updated".to_string(),
            correlation_id: "corr-outbox-42".to_string(),
            payload: vec![1, 2, 3],
            traceparent: format!("00-{trace_hex}-{parent_span_hex}-01"),
            tracestate: "forge=smiths".to_string(),
            attempts: 0,
        },
        published_at: None,
        last_error: None,
        next_attempt_at: Utc::now() - chrono::Duration::seconds(1),
    }]));

    let store = Arc::new(FakeStore {
        rows: Arc::clone(&rows),
        fail_claim: false,
    });
    let publisher = Arc::new(TraceCapturingPublisher {
        captured_traceparent: Mutex::new(None),
        captured_tracestate: Mutex::new(None),
    });

    let relay = OutboxRelay::with_store(
        store,
        publisher.clone(),
        Arc::new(Notify::new()),
        OutboxRelayConfig::default(),
    );

    let count = relay
        .process_batch()
        .with_subscriber(subscriber)
        .await
        .unwrap();
    assert_eq!(count, 1);

    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    let span = &spans[0];
    assert_eq!(
        span.name.as_ref(),
        "forge.smiths.v1.profile_updated publish"
    );
    assert_eq!(span.span_kind, SpanKind::Producer);
    assert_eq!(span.span_context.trace_id().to_string(), trace_hex);
    assert_eq!(span.parent_span_id.to_string(), parent_span_hex);

    let has_attr = |key: &str, expected: &str| {
        span.attributes
            .iter()
            .any(|kv| kv.key.as_str() == key && kv.value.as_str() == expected)
    };
    assert!(has_attr("messaging.system", "nats"));
    assert!(has_attr(
        "messaging.destination.name",
        "forge.smiths.v1.profile_updated"
    ));
    assert!(has_attr("messaging.message.id", &ev.to_string()));
    assert!(has_attr("forge.correlation_id", "corr-outbox-42"));

    // Publisher received the PRODUCER span's active context so NATS headers link downstream
    let pub_tp = publisher
        .captured_traceparent
        .lock()
        .unwrap()
        .clone()
        .expect("publisher should observe producer span traceparent");
    assert_eq!(
        pub_tp,
        format!("00-{trace_hex}-{}-01", span.span_context.span_id())
    );
    assert_eq!(
        publisher.captured_tracestate.lock().unwrap().as_deref(),
        Some("forge=smiths")
    );

    // Also verify publish error and timeout mark the PRODUCER span with ERROR status
    let err_exporter = InMemorySpanExporter::default();
    let err_provider = SdkTracerProvider::builder()
        .with_simple_exporter(err_exporter.clone())
        .build();
    let err_sub = Registry::default()
        .with(tracing_opentelemetry::layer().with_tracer(err_provider.tracer("outbox-err-test")))
        .with(tracing_subscriber::fmt::layer().with_writer(std::io::sink));

    let ev_fail = Uuid::new_v4();
    let ev_timeout = Uuid::new_v4();
    let err_rows = Arc::new(Mutex::new(vec![
        FakeRow {
            rec: OutboxRecord {
                id: 50,
                event_id: ev_fail,
                subject: "forge.smiths.v1.onboarded".to_string(),
                correlation_id: "corr-fail".to_string(),
                payload: vec![1],
                traceparent: format!("00-{trace_hex}-{parent_span_hex}-01"),
                tracestate: String::new(),
                attempts: 0,
            },
            published_at: None,
            last_error: None,
            next_attempt_at: Utc::now() - chrono::Duration::seconds(1),
        },
        FakeRow {
            rec: OutboxRecord {
                id: 51,
                event_id: ev_timeout,
                subject: "forge.smiths.v1.onboarded".to_string(),
                correlation_id: "corr-timeout".to_string(),
                payload: vec![2],
                traceparent: format!("00-{trace_hex}-{parent_span_hex}-01"),
                tracestate: String::new(),
                attempts: 0,
            },
            published_at: None,
            last_error: None,
            next_attempt_at: Utc::now() - chrono::Duration::seconds(1),
        },
    ]));

    let err_relay = OutboxRelay::with_store(
        Arc::new(FakeStore {
            rows: Arc::clone(&err_rows),
            fail_claim: false,
        }),
        Arc::new(FakePublisher {
            fail_ids: Mutex::new(HashSet::from([ev_fail])),
            delay: Duration::ZERO,
            published: Mutex::new(Vec::new()),
        }),
        Arc::new(Notify::new()),
        OutboxRelayConfig::default(),
    );

    let timeout_relay = OutboxRelay::with_store(
        Arc::new(FakeStore {
            rows: err_rows,
            fail_claim: false,
        }),
        Arc::new(FakePublisher {
            fail_ids: Mutex::new(HashSet::new()),
            delay: Duration::from_millis(50),
            published: Mutex::new(Vec::new()),
        }),
        Arc::new(Notify::new()),
        OutboxRelayConfig {
            publish_timeout: Duration::from_millis(15),
            ..OutboxRelayConfig::default()
        },
    );

    let (err_count, timeout_count) = async {
        // Record 1 fails with transport error and short-circuits record 2 in this batch.
        let err_count = err_relay.process_batch().await.unwrap();
        // Record 2 is claimed in the next batch and hits publish timeout.
        let timeout_count = timeout_relay.process_batch().await.unwrap();
        (err_count, timeout_count)
    }
    .with_subscriber(err_sub)
    .await;
    assert_eq!(err_count, 1);
    assert_eq!(timeout_count, 1);

    let err_spans = err_exporter.get_finished_spans().unwrap();
    assert_eq!(err_spans.len(), 2);
    assert!(matches!(
        err_spans[0].status,
        opentelemetry::trace::Status::Error { .. }
    ));
    assert!(matches!(
        err_spans[1].status,
        opentelemetry::trace::Status::Error { .. }
    ));

    // Exercise OutboxRelay::new / PostgresOutboxStore::new lazy-pool constructor wiring
    let lazy_pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://smiths:pw@127.0.0.1:5432/rivendell_forge")
        .expect("lazy pool");
    let _relay_from_pool = OutboxRelay::new(
        lazy_pool,
        publisher,
        Arc::new(Notify::new()),
        OutboxRelayConfig::default(),
    );

    let _ = err_provider.shutdown();
    let _ = provider.shutdown();
}

struct ShutdownTriggerPublisher {
    shutdown_tx: watch::Sender<bool>,
    published: Mutex<Vec<Uuid>>,
}

#[async_trait]
impl RawEventPublisher for ShutdownTriggerPublisher {
    async fn publish_raw(
        &self,
        _subject: &str,
        event_id: Uuid,
        _correlation_id: &str,
        _payload: Vec<u8>,
    ) -> Result<(), DomainError> {
        self.published.lock().unwrap().push(event_id);
        let _ = self.shutdown_tx.send(true);
        Ok(())
    }
}

#[tokio::test]
async fn relay_stops_mid_batch_on_shutdown_and_commits_completed_records() {
    let now = Utc::now();
    let (ev1, ev2, ev3) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    let rows = Arc::new(Mutex::new(
        [(1, ev1), (2, ev2), (3, ev3)]
            .into_iter()
            .map(|(id, event_id)| FakeRow {
                rec: OutboxRecord {
                    id,
                    event_id,
                    subject: "forge.smiths.v1.onboarded".to_string(),
                    correlation_id: format!("c-sd-{id}"),
                    payload: vec![id as u8],
                    traceparent: String::new(),
                    tracestate: String::new(),
                    attempts: 0,
                },
                published_at: None,
                last_error: None,
                next_attempt_at: now - chrono::Duration::seconds(1),
            })
            .collect::<Vec<_>>(),
    ));

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let publisher = Arc::new(ShutdownTriggerPublisher {
        shutdown_tx,
        published: Mutex::new(Vec::new()),
    });
    let relay = OutboxRelay::with_store(
        Arc::new(FakeStore {
            rows: Arc::clone(&rows),
            fail_claim: false,
        }),
        publisher.clone(),
        Arc::new(Notify::new()),
        OutboxRelayConfig::default(),
    );

    let processed = relay
        .process_batch_with_shutdown(&shutdown_rx)
        .await
        .unwrap();
    assert_eq!(processed, 1);
    assert_eq!(publisher.published.lock().unwrap().as_slice(), &[ev1]);

    let guard = rows.lock().unwrap();
    assert!(guard[0].published_at.is_some());
    assert!(guard[1].published_at.is_none());
    assert_eq!(guard[1].rec.attempts, 0);
    assert!(guard[2].published_at.is_none());
    assert_eq!(guard[2].rec.attempts, 0);
}

#[tokio::test]
async fn relay_short_circuits_remaining_batch_on_transport_error_and_timeout() {
    let now = Utc::now();

    // 1. Transport error on record 1 short-circuits records 2 & 3.
    let (ev1, ev2, ev3) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    let rows = Arc::new(Mutex::new(
        [(1, ev1), (2, ev2), (3, ev3)]
            .into_iter()
            .map(|(id, event_id)| FakeRow {
                rec: OutboxRecord {
                    id,
                    event_id,
                    subject: "forge.smiths.v1.onboarded".to_string(),
                    correlation_id: format!("c-sc-{id}"),
                    payload: vec![id as u8],
                    traceparent: String::new(),
                    tracestate: String::new(),
                    attempts: 0,
                },
                published_at: None,
                last_error: None,
                next_attempt_at: now - chrono::Duration::seconds(1),
            })
            .collect::<Vec<_>>(),
    ));

    let publisher = Arc::new(FakePublisher {
        fail_ids: Mutex::new(HashSet::from([ev1])),
        delay: Duration::ZERO,
        published: Mutex::new(Vec::new()),
    });
    let relay = OutboxRelay::with_store(
        Arc::new(FakeStore {
            rows: Arc::clone(&rows),
            fail_claim: false,
        }),
        publisher.clone(),
        Arc::new(Notify::new()),
        OutboxRelayConfig::default(),
    );

    assert_eq!(relay.process_batch().await.unwrap(), 1);
    assert!(publisher.published.lock().unwrap().is_empty());
    {
        let guard = rows.lock().unwrap();
        assert!(guard[0].published_at.is_none());
        assert_eq!(guard[0].rec.attempts, 1);
        assert!(guard[0].last_error.is_some());
        assert_eq!(guard[1].rec.attempts, 0);
        assert!(guard[1].published_at.is_none());
        assert_eq!(guard[2].rec.attempts, 0);
        assert!(guard[2].published_at.is_none());
    }

    // 2. Publish timeout on record 1 short-circuits records 2 & 3 immediately.
    let (t1, t2, t3) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    let timeout_rows = Arc::new(Mutex::new(
        [(10, t1), (11, t2), (12, t3)]
            .into_iter()
            .map(|(id, event_id)| FakeRow {
                rec: OutboxRecord {
                    id,
                    event_id,
                    subject: "forge.smiths.v1.onboarded".to_string(),
                    correlation_id: format!("c-to-{id}"),
                    payload: vec![1],
                    traceparent: String::new(),
                    tracestate: String::new(),
                    attempts: 0,
                },
                published_at: None,
                last_error: None,
                next_attempt_at: now - chrono::Duration::seconds(1),
            })
            .collect::<Vec<_>>(),
    ));

    let timeout_publisher = Arc::new(FakePublisher {
        fail_ids: Mutex::new(HashSet::new()),
        delay: Duration::from_millis(80),
        published: Mutex::new(Vec::new()),
    });
    let timeout_relay = OutboxRelay::with_store(
        Arc::new(FakeStore {
            rows: Arc::clone(&timeout_rows),
            fail_claim: false,
        }),
        timeout_publisher.clone(),
        Arc::new(Notify::new()),
        OutboxRelayConfig {
            publish_timeout: Duration::from_millis(15),
            ..OutboxRelayConfig::default()
        },
    );

    assert_eq!(timeout_relay.process_batch().await.unwrap(), 1);
    let guard = timeout_rows.lock().unwrap();
    assert_eq!(guard[0].rec.attempts, 1);
    assert!(guard[0]
        .last_error
        .as_deref()
        .unwrap()
        .contains("publish timeout"));
    assert_eq!(guard[1].rec.attempts, 0);
    assert_eq!(guard[2].rec.attempts, 0);
}

#[tokio::test]
async fn relay_run_loop_handles_notify_poll_claim_error_and_graceful_shutdown() {
    let now = Utc::now();
    let ev1 = Uuid::new_v4();
    let rows = Arc::new(Mutex::new(vec![FakeRow {
        rec: OutboxRecord {
            id: 90,
            event_id: ev1,
            subject: "forge.smiths.v1.onboarded".to_string(),
            correlation_id: "corr-run".to_string(),
            payload: vec![7],
            traceparent: String::new(),
            tracestate: String::new(),
            attempts: 0,
        },
        published_at: None,
        last_error: None,
        next_attempt_at: now - chrono::Duration::seconds(1),
    }]));

    let publisher = Arc::new(FakePublisher {
        fail_ids: Mutex::new(HashSet::new()),
        delay: Duration::ZERO,
        published: Mutex::new(Vec::new()),
    });
    let notify = Arc::new(Notify::new());
    let relay = OutboxRelay::with_store(
        Arc::new(FakeStore {
            rows: Arc::clone(&rows),
            fail_claim: false,
        }),
        publisher.clone(),
        notify.clone(),
        OutboxRelayConfig {
            poll_interval: Duration::from_millis(15),
            batch_size: 1,
            ..OutboxRelayConfig::default()
        },
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(relay.run(shutdown_rx));

    // Enqueue a second row and trigger notify_one + periodic tick
    let ev2 = Uuid::new_v4();
    rows.lock().unwrap().push(FakeRow {
        rec: OutboxRecord {
            id: 91,
            event_id: ev2,
            subject: "forge.smiths.v1.updated".to_string(),
            correlation_id: "corr-run-2".to_string(),
            payload: vec![8],
            traceparent: String::new(),
            tracestate: String::new(),
            attempts: 0,
        },
        published_at: None,
        last_error: None,
        next_attempt_at: now - chrono::Duration::seconds(1),
    });
    notify.notify_one();

    for _ in 0..50 {
        if publisher.published.lock().unwrap().len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let _ = shutdown_tx.send(true);
    handle.await.unwrap();

    assert_eq!(publisher.published.lock().unwrap().len(), 2);

    // Also verify claim_pending error inside drain is logged without panicking
    let err_relay = OutboxRelay::with_store(
        Arc::new(FakeStore {
            rows: Arc::new(Mutex::new(Vec::new())),
            fail_claim: true,
        }),
        publisher,
        Arc::new(Notify::new()),
        OutboxRelayConfig {
            poll_interval: Duration::from_millis(10),
            ..OutboxRelayConfig::default()
        },
    );
    let (err_tx, err_rx) = watch::channel(false);
    let err_handle = tokio::spawn(err_relay.run(err_rx));
    tokio::time::sleep(Duration::from_millis(25)).await;
    let _ = err_tx.send(true);
    err_handle.await.unwrap();
}
