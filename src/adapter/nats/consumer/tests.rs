use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use prost::Message;
use prost_types::Timestamp;
use uuid::Uuid;

use super::*;
use crate::adapter::nats::dlq::{DeadLetterMessage, DeadLetterPublisher};
use crate::app::identity_sync::IdentitySyncService;
use crate::app::test_fakes::InMemoryUnitOfWork;
use crate::domain::errors::DomainError;
use crate::domain::events::InboundIdentityEvent;
use crate::domain::ports::{SmithTx, UnitOfWork};
use crate::gen::forge::common::v1::EventMetadata;
use crate::gen::forge::identity::v1 as id_pb;

#[derive(Default)]
struct RecordingDlq {
    messages: Mutex<Vec<DeadLetterMessage>>,
    fail: bool,
}

#[async_trait]
impl DeadLetterPublisher for RecordingDlq {
    async fn publish_dead_letter(&self, msg: DeadLetterMessage) -> Result<(), DomainError> {
        if self.fail {
            return Err(DomainError::Unavailable("dlq unavailable".to_string()));
        }
        self.messages.lock().unwrap().push(msg);
        Ok(())
    }
}

struct FailingUoW;

#[async_trait]
impl UnitOfWork for FailingUoW {
    async fn begin_tx(&self) -> Result<Box<dyn SmithTx>, DomainError> {
        Err(DomainError::Unavailable("postgres down".to_string()))
    }
}

struct StubHandler(Result<bool, DomainError>);

#[async_trait]
impl IdentityEventHandler for StubHandler {
    async fn handle_event(&self, _event: InboundIdentityEvent) -> Result<bool, DomainError> {
        match &self.0 {
            Ok(v) => Ok(*v),
            Err(DomainError::Unavailable(m)) => Err(DomainError::Unavailable(m.clone())),
            Err(other) => Err(DomainError::Internal(other.to_string())),
        }
    }
}

fn test_cfg() -> IdentityConsumerConfig {
    IdentityConsumerConfig {
        stream_name: "FORGE_IDENTITY".to_string(),
        consumer_name: "smiths-test".to_string(),
        max_deliver: 3,
        nak_delay: Duration::from_millis(250),
    }
}

fn sample_identity_created_bytes() -> Vec<u8> {
    let msg = id_pb::IdentityCreated {
        metadata: Some(EventMetadata {
            event_id: Uuid::new_v4().to_string(),
            event_type: "forge.identity.v1.created".to_string(),
            occurred_at: Some(Timestamp {
                seconds: Utc::now().timestamp(),
                nanos: 0,
            }),
            producer: "rivendell-forge-identity".to_string(),
            correlation_id: "corr-dlq".to_string(),
            causation_id: String::new(),
        }),
        identity_id: Uuid::new_v4().to_string(),
        email: "celebrimbor@rivendell.elf".to_string(),
        display_name: "Celebrimbor".to_string(),
        roles: vec![id_pb::Role::Smith as i32],
    };
    msg.encode_to_vec()
}

#[tokio::test]
async fn valid_event_and_duplicate_both_ack() {
    let sync = IdentitySyncService::new(Arc::new(InMemoryUnitOfWork::default()));
    let dlq = RecordingDlq::default();
    let cfg = test_cfg();
    let payload = sample_identity_created_bytes();

    let first = process_identity_message(
        IncomingMessage {
            subject: "forge.identity.v1.created",
            payload: &payload,
            original_msg_id: Some("msg-ok".to_string()),
            correlation_id: Some("corr-ok".to_string()),
            traceparent: None,
            tracestate: None,
            delivery_count: 1,
        },
        &cfg,
        &sync,
        &dlq,
    )
    .await;
    assert_eq!(first, MessageDisposition::Ack);

    let duplicate = process_identity_message(
        IncomingMessage {
            subject: "forge.identity.v1.created",
            payload: &payload,
            original_msg_id: Some("msg-ok".to_string()),
            correlation_id: Some("corr-ok".to_string()),
            traceparent: None,
            tracestate: None,
            delivery_count: 2,
        },
        &cfg,
        &sync,
        &dlq,
    )
    .await;
    assert_eq!(duplicate, MessageDisposition::Ack);
    assert!(dlq.messages.lock().unwrap().is_empty());
}

#[tokio::test]
async fn poison_pill_routes_to_dlq_and_terminates() {
    let sync = IdentitySyncService::new(Arc::new(InMemoryUnitOfWork::default()));
    let dlq = RecordingDlq::default();
    let cfg = test_cfg();

    let disp = process_identity_message(
        IncomingMessage {
            subject: "forge.identity.v1.created",
            payload: b"not-valid-protobuf!!!",
            original_msg_id: Some("msg-poison-1".to_string()),
            correlation_id: Some("corr-1".to_string()),
            traceparent: None,
            tracestate: None,
            delivery_count: 1,
        },
        &cfg,
        &sync,
        &dlq,
    )
    .await;

    assert_eq!(disp, MessageDisposition::Term);
    let records = dlq.messages.lock().unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].reason, "decode_error");
    assert_eq!(records[0].original_subject, "forge.identity.v1.created");
    assert_eq!(records[0].payload, b"not-valid-protobuf!!!");
}

#[tokio::test]
async fn poison_pill_naks_if_dlq_publish_fails() {
    let sync = IdentitySyncService::new(Arc::new(InMemoryUnitOfWork::default()));
    let dlq = RecordingDlq {
        fail: true,
        ..Default::default()
    };
    let cfg = test_cfg();

    let disp = process_identity_message(
        IncomingMessage {
            subject: "forge.identity.v1.created",
            payload: b"corrupt",
            original_msg_id: None,
            correlation_id: None,
            traceparent: None,
            tracestate: None,
            delivery_count: 1,
        },
        &cfg,
        &sync,
        &dlq,
    )
    .await;

    assert_eq!(disp, MessageDisposition::Nak(cfg.nak_delay));
}

#[tokio::test]
async fn transient_error_naks_until_max_deliver_then_routes_to_dlq() {
    let sync = IdentitySyncService::new(Arc::new(FailingUoW));
    let dlq = RecordingDlq::default();
    let cfg = test_cfg();
    let payload = sample_identity_created_bytes();

    let disp1 = process_identity_message(
        IncomingMessage {
            subject: "forge.identity.v1.created",
            payload: &payload,
            original_msg_id: Some("msg-1".to_string()),
            correlation_id: Some("corr-dlq".to_string()),
            traceparent: None,
            tracestate: None,
            delivery_count: 1,
        },
        &cfg,
        &sync,
        &dlq,
    )
    .await;
    assert_eq!(disp1, MessageDisposition::Nak(cfg.nak_delay));
    assert!(dlq.messages.lock().unwrap().is_empty());

    let disp3 = process_identity_message(
        IncomingMessage {
            subject: "forge.identity.v1.created",
            payload: &payload,
            original_msg_id: Some("msg-1".to_string()),
            correlation_id: Some("corr-dlq".to_string()),
            traceparent: None,
            tracestate: None,
            delivery_count: 3,
        },
        &cfg,
        &sync,
        &dlq,
    )
    .await;
    assert_eq!(disp3, MessageDisposition::Term);
    let records = dlq.messages.lock().unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].reason, "max_deliver_exceeded");
    assert_eq!(records[0].delivery_count, 3);
}

#[tokio::test]
async fn exhausted_event_naks_if_dlq_fails_and_zero_max_deliver_never_dlqs() {
    let handler = StubHandler(Err(DomainError::Unavailable("db busy".to_string())));
    let failing_dlq = RecordingDlq {
        fail: true,
        ..Default::default()
    };
    let payload = sample_identity_created_bytes();

    // Exhausted delivery with failing DLQ -> Nak so message is not lost
    let cfg = test_cfg();
    let disp = process_identity_message(
        IncomingMessage {
            subject: "forge.identity.v1.created",
            payload: &payload,
            original_msg_id: Some("msg-2".to_string()),
            correlation_id: None,
            traceparent: None,
            tracestate: None,
            delivery_count: 5,
        },
        &cfg,
        &handler,
        &failing_dlq,
    )
    .await;
    assert_eq!(disp, MessageDisposition::Nak(cfg.nak_delay));

    // max_deliver == 0 disables DLQ routing and always Naks
    let unlimited_cfg = IdentityConsumerConfig {
        max_deliver: 0,
        ..cfg
    };
    let ok_dlq = RecordingDlq::default();
    let disp = process_identity_message(
        IncomingMessage {
            subject: "forge.identity.v1.created",
            payload: &payload,
            original_msg_id: None,
            correlation_id: None,
            traceparent: None,
            tracestate: None,
            delivery_count: 99,
        },
        &unlimited_cfg,
        &handler,
        &ok_dlq,
    )
    .await;
    assert_eq!(disp, MessageDisposition::Nak(unlimited_cfg.nak_delay));
    assert!(ok_dlq.messages.lock().unwrap().is_empty());
}

#[tokio::test]
async fn pull_consumer_config_and_sleep_or_shutdown_behave_as_expected() {
    let cfg = test_cfg();
    let pull_cfg = pull_consumer_config(&cfg);
    assert_eq!(pull_cfg.durable_name.as_deref(), Some("smiths-test"));
    assert_eq!(pull_cfg.filter_subject, "forge.identity.v1.>");
    assert_eq!(pull_cfg.ack_policy, consumer::AckPolicy::Explicit);
    assert_eq!(pull_cfg.deliver_policy, consumer::DeliverPolicy::All);
    assert_eq!(pull_cfg.max_deliver, 3);

    // Timer elapses before shutdown -> returns false
    let (tx, mut rx) = watch::channel(false);
    assert!(!sleep_or_shutdown(Duration::from_millis(5), &mut rx).await);

    // Shutdown signaled while sleeping -> returns true promptly
    let tx_clone = tx.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        let _ = tx_clone.send(true);
    });
    assert!(sleep_or_shutdown(Duration::from_secs(5), &mut rx).await);

    // Header extraction helper
    assert_eq!(extract_header(None, "X-Correlation-Id"), None);
    let mut headers = async_nats::HeaderMap::new();
    headers.insert(NATS_MESSAGE_ID, "msg-42");
    headers.insert("X-Correlation-Id", "corr-42");
    assert_eq!(
        extract_header(Some(&headers), NATS_MESSAGE_ID).as_deref(),
        Some("msg-42")
    );
    assert_eq!(
        extract_header(Some(&headers), "X-Correlation-Id").as_deref(),
        Some("corr-42")
    );
    assert_eq!(extract_header(Some(&headers), "X-Missing"), None);

    // Case-insensitive header extraction for W3C trace headers
    headers.insert(
        "Traceparent",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    );
    headers.insert("TRACESTATE", "  ");
    assert_eq!(
        extract_header_case_insensitive(Some(&headers), "traceparent").as_deref(),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    );
    assert_eq!(
        extract_header_case_insensitive(Some(&headers), "tracestate"),
        None
    );
    assert_eq!(extract_header_case_insensitive(None, "traceparent"), None);

    let incoming =
        build_incoming_message("forge.identity.v1.created", b"payload", Some(&headers), 2);
    assert_eq!(incoming.subject, "forge.identity.v1.created");
    assert_eq!(incoming.original_msg_id.as_deref(), Some("msg-42"));
    assert_eq!(incoming.correlation_id.as_deref(), Some("corr-42"));
    assert_eq!(
        incoming.traceparent.as_deref(),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    );
    assert_eq!(incoming.tracestate, None);
    assert_eq!(incoming.delivery_count, 2);
}

struct TraceCapturingHandler {
    captured_traceparent: Mutex<Option<String>>,
}

#[async_trait]
impl IdentityEventHandler for TraceCapturingHandler {
    async fn handle_event(&self, _event: InboundIdentityEvent) -> Result<bool, DomainError> {
        let carrier = crate::observability::capture_current_trace_context();
        *self.captured_traceparent.lock().unwrap() = Some(carrier.traceparent);
        Ok(true)
    }
}

#[tokio::test]
async fn consumer_creates_child_of_span_from_nats_w3c_headers_and_propagates_to_handler() {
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
    let tracer = provider.tracer("consumer-otel-test");
    let subscriber = Registry::default()
        .with(tracing_opentelemetry::layer().with_tracer(tracer))
        .with(tracing_subscriber::fmt::layer().with_writer(std::io::sink));

    let handler = TraceCapturingHandler {
        captured_traceparent: Mutex::new(None),
    };
    let dlq = RecordingDlq::default();
    let cfg = test_cfg();
    let payload = sample_identity_created_bytes();

    let trace_hex = "4bf92f3577b34da6a3ce929d0e0e4736";
    let remote_producer_span = "00f067aa0ba902b7";

    let disp = process_identity_message(
        IncomingMessage {
            subject: "forge.identity.v1.created",
            payload: &payload,
            original_msg_id: None,
            correlation_id: None,
            traceparent: Some(format!("00-{trace_hex}-{remote_producer_span}-01")),
            tracestate: Some("id=1".to_string()),
            delivery_count: 1,
        },
        &cfg,
        &handler,
        &dlq,
    )
    .with_subscriber(subscriber)
    .await;

    assert_eq!(disp, MessageDisposition::Ack);

    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    let span = &spans[0];
    assert_eq!(span.name.as_ref(), "forge.identity.v1.created process");
    assert_eq!(span.span_kind, SpanKind::Consumer);
    assert_eq!(span.span_context.trace_id().to_string(), trace_hex);
    assert_eq!(span.parent_span_id.to_string(), remote_producer_span);

    let has_attr = |key: &str, expected: &str| {
        span.attributes
            .iter()
            .any(|kv| kv.key.as_str() == key && kv.value.as_str() == expected)
    };
    assert!(has_attr("messaging.system", "nats"));
    assert!(has_attr(
        "messaging.destination.name",
        "forge.identity.v1.created"
    ));
    assert!(has_attr("forge.correlation_id", "corr-dlq"));

    // Downstream handler observed the consumer span's active trace context!
    let downstream_tp = handler
        .captured_traceparent
        .lock()
        .unwrap()
        .clone()
        .expect("handler should capture active traceparent");
    assert_eq!(
        downstream_tp,
        format!("00-{trace_hex}-{}-01", span.span_context.span_id())
    );

    // Also verify decode error and handler error mark the CONSUMER span as ERROR
    let err_exporter = InMemorySpanExporter::default();
    let err_provider = SdkTracerProvider::builder()
        .with_simple_exporter(err_exporter.clone())
        .build();
    let err_sub = Registry::default()
        .with(tracing_opentelemetry::layer().with_tracer(err_provider.tracer("consumer-err-test")))
        .with(tracing_subscriber::fmt::layer().with_writer(std::io::sink));

    let failing_handler = StubHandler(Err(DomainError::Unavailable("db busy".to_string())));
    let failing_dlq = RecordingDlq {
        fail: true,
        ..Default::default()
    };
    async {
        let disp_decode = process_identity_message(
            IncomingMessage {
                subject: "forge.identity.v1.created",
                payload: b"corrupt",
                original_msg_id: Some("msg-bad".to_string()),
                correlation_id: Some("corr-bad".to_string()),
                traceparent: Some(format!("00-{trace_hex}-{remote_producer_span}-01")),
                tracestate: None,
                delivery_count: 1,
            },
            &cfg,
            &failing_handler,
            &dlq,
        )
        .await;
        assert_eq!(disp_decode, MessageDisposition::Term);

        let disp_err = process_identity_message(
            IncomingMessage {
                subject: "forge.identity.v1.created",
                payload: &payload,
                original_msg_id: Some("msg-err".to_string()),
                correlation_id: Some("corr-err".to_string()),
                traceparent: Some(format!("00-{trace_hex}-{remote_producer_span}-01")),
                tracestate: None,
                delivery_count: 1,
            },
            &cfg,
            &failing_handler,
            &dlq,
        )
        .await;
        assert_eq!(disp_err, MessageDisposition::Nak(cfg.nak_delay));

        let disp_exhausted = process_identity_message(
            IncomingMessage {
                subject: "forge.identity.v1.created",
                payload: &payload,
                original_msg_id: Some("msg-exhausted".to_string()),
                correlation_id: Some("corr-ex".to_string()),
                traceparent: Some(format!("00-{trace_hex}-{remote_producer_span}-01")),
                tracestate: None,
                delivery_count: 3,
            },
            &cfg,
            &failing_handler,
            &failing_dlq,
        )
        .await;
        assert_eq!(disp_exhausted, MessageDisposition::Nak(cfg.nak_delay));
    }
    .with_subscriber(err_sub)
    .await;

    let err_spans = err_exporter.get_finished_spans().unwrap();
    assert_eq!(err_spans.len(), 3);
    for s in &err_spans {
        assert!(matches!(
            s.status,
            opentelemetry::trace::Status::Error { .. }
        ));
    }

    let _ = err_provider.shutdown();
    let _ = provider.shutdown();
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum FakeAck {
    Ack,
    Nak(Duration),
    Term,
}

struct FakePullMessage {
    subject: String,
    payload: Vec<u8>,
    headers: Option<async_nats::HeaderMap>,
    delivery_count: i64,
    fail_ack: bool,
    recorded: Arc<Mutex<Vec<FakeAck>>>,
}

#[async_trait]
impl PullMessage for FakePullMessage {
    fn subject(&self) -> &str {
        &self.subject
    }

    fn payload(&self) -> &[u8] {
        &self.payload
    }

    fn headers(&self) -> Option<&async_nats::HeaderMap> {
        self.headers.as_ref()
    }

    fn delivery_count(&self) -> i64 {
        self.delivery_count
    }

    async fn ack(&self) -> Result<(), String> {
        self.recorded.lock().unwrap().push(FakeAck::Ack);
        if self.fail_ack {
            Err("ack transport error".to_string())
        } else {
            Ok(())
        }
    }

    async fn nak(&self, delay: Duration) -> Result<(), String> {
        self.recorded.lock().unwrap().push(FakeAck::Nak(delay));
        if self.fail_ack {
            Err("nak transport error".to_string())
        } else {
            Ok(())
        }
    }

    async fn term(&self) -> Result<(), String> {
        self.recorded.lock().unwrap().push(FakeAck::Term);
        if self.fail_ack {
            Err("term transport error".to_string())
        } else {
            Ok(())
        }
    }
}

struct FakeStream {
    items: std::collections::VecDeque<Result<Box<dyn PullMessage>, String>>,
    hang_when_empty: bool,
}

#[async_trait]
impl PullMessageStream for FakeStream {
    async fn next_message(&mut self) -> Option<Result<Box<dyn PullMessage>, String>> {
        if let Some(item) = self.items.pop_front() {
            return Some(item);
        }
        if self.hang_when_empty {
            std::future::pending::<()>().await;
        }
        None
    }
}

struct SequenceClient {
    outcomes: Mutex<std::collections::VecDeque<Result<Box<dyn PullMessageStream>, BindError>>>,
    shutdown_on_empty: Option<watch::Sender<bool>>,
}

#[async_trait]
impl PullConsumerClient for SequenceClient {
    async fn connect(
        &self,
        _stream_name: &str,
        _consumer_name: &str,
        _pull_cfg: consumer::pull::Config,
    ) -> Result<Box<dyn PullMessageStream>, BindError> {
        if let Some(outcome) = self.outcomes.lock().unwrap().pop_front() {
            return outcome;
        }
        if let Some(tx) = &self.shutdown_on_empty {
            let _ = tx.send(true);
        }
        Err(BindError::StreamMissing("shutdown".to_string()))
    }
}

#[tokio::test]
async fn consumer_retries_connect_processes_ack_nak_term_and_reconnects_until_shutdown() {
    let acks = Arc::new(Mutex::new(Vec::new()));
    let valid_payload = sample_identity_created_bytes();

    // Stream 1: valid event (Ack ok), corrupt poison pill (Term ok), then stream error -> reconnect
    let stream_1 = FakeStream {
        items: std::collections::VecDeque::from([
            Ok(Box::new(FakePullMessage {
                subject: "forge.identity.v1.created".to_string(),
                payload: valid_payload.clone(),
                headers: None,
                delivery_count: 1,
                fail_ack: false,
                recorded: Arc::clone(&acks),
            }) as Box<dyn PullMessage>),
            Ok(Box::new(FakePullMessage {
                subject: "forge.identity.v1.created".to_string(),
                payload: b"not-protobuf".to_vec(),
                headers: None,
                delivery_count: 1,
                fail_ack: false,
                recorded: Arc::clone(&acks),
            }) as Box<dyn PullMessage>),
            Err("simulated pull error".to_string()),
        ]),
        hang_when_empty: false,
    };

    // Stream 2: valid event with failing ack (Ack err logged), then EOF -> reconnect
    let stream_2 = FakeStream {
        items: std::collections::VecDeque::from([Ok(Box::new(FakePullMessage {
            subject: "forge.identity.v1.created".to_string(),
            payload: valid_payload.clone(),
            headers: None,
            delivery_count: 1,
            fail_ack: true,
            recorded: Arc::clone(&acks),
        }) as Box<dyn PullMessage>)]),
        hang_when_empty: false,
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let client = Arc::new(SequenceClient {
        outcomes: Mutex::new(std::collections::VecDeque::from([
            Err(BindError::StreamMissing("not created yet".to_string())),
            Err(BindError::ConsumerBind("transient bind err".to_string())),
            Err(BindError::StreamOpen("transient open err".to_string())),
            Ok(Box::new(stream_1) as Box<dyn PullMessageStream>),
            Ok(Box::new(stream_2) as Box<dyn PullMessageStream>),
        ])),
        shutdown_on_empty: Some(shutdown_tx),
    });

    let uow = Arc::new(InMemoryUnitOfWork::default());
    let sync = Arc::new(IdentitySyncService::new(uow));
    let dlq = Arc::new(RecordingDlq::default());

    run_identity_consumer_with_client(
        client,
        test_cfg(),
        sync,
        dlq.clone(),
        shutdown_rx,
        Duration::from_millis(1),
        Duration::from_millis(4),
    )
    .await;

    assert_eq!(
        *acks.lock().unwrap(),
        vec![FakeAck::Ack, FakeAck::Term, FakeAck::Ack]
    );
    assert_eq!(dlq.messages.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn consumer_handles_nak_term_ack_errors_and_graceful_shutdown_states() {
    // 1. Pre-signaled shutdown exits immediately without connecting
    let (_tx0, rx0) = watch::channel(true);
    let empty_client = Arc::new(SequenceClient {
        outcomes: Mutex::new(std::collections::VecDeque::new()),
        shutdown_on_empty: None,
    });
    run_identity_consumer_with_client(
        empty_client,
        test_cfg(),
        Arc::new(StubHandler(Ok(true))),
        Arc::new(RecordingDlq::default()),
        rx0,
        Duration::from_millis(1),
        Duration::from_millis(2),
    )
    .await;

    // 2. Failing handler triggers Nak (with nak error logged); corrupt triggers Term (with term error logged);
    //    then stream hangs until shutdown_tx fires mid-stream.
    let acks = Arc::new(Mutex::new(Vec::new()));
    let valid_payload = sample_identity_created_bytes();
    let stream = FakeStream {
        items: std::collections::VecDeque::from([
            Ok(Box::new(FakePullMessage {
                subject: "forge.identity.v1.created".to_string(),
                payload: valid_payload,
                headers: None,
                delivery_count: 1,
                fail_ack: true,
                recorded: Arc::clone(&acks),
            }) as Box<dyn PullMessage>),
            Ok(Box::new(FakePullMessage {
                subject: "forge.identity.v1.created".to_string(),
                payload: b"bad-bytes".to_vec(),
                headers: None,
                delivery_count: 1,
                fail_ack: true,
                recorded: Arc::clone(&acks),
            }) as Box<dyn PullMessage>),
        ]),
        hang_when_empty: true,
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let client = Arc::new(SequenceClient {
        outcomes: Mutex::new(std::collections::VecDeque::from([Ok(
            Box::new(stream) as Box<dyn PullMessageStream>
        )])),
        shutdown_on_empty: None,
    });

    let cfg = test_cfg();
    let expected_delay = cfg.nak_delay;
    let task = tokio::spawn(run_identity_consumer_with_client(
        client,
        cfg,
        Arc::new(StubHandler(Err(DomainError::Unavailable(
            "db down".to_string(),
        )))),
        Arc::new(RecordingDlq::default()),
        shutdown_rx,
        Duration::from_millis(1),
        Duration::from_millis(2),
    ));

    // Wait briefly for the 2 queued messages to be processed, then signal mid-stream shutdown.
    for _ in 0..50 {
        if acks.lock().unwrap().len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let _ = shutdown_tx.send(true);
    task.await.unwrap();

    assert_eq!(
        *acks.lock().unwrap(),
        vec![FakeAck::Nak(expected_delay), FakeAck::Term]
    );
}

#[tokio::test]
async fn processor_fills_missing_msg_and_correlation_ids_from_decoded_event() {
    let sync = IdentitySyncService::new(Arc::new(InMemoryUnitOfWork::default()));
    let dlq = RecordingDlq::default();
    let cfg = test_cfg();
    let payload = sample_identity_created_bytes();

    let disp = process_identity_message(
        IncomingMessage {
            subject: "forge.identity.v1.created",
            payload: &payload,
            original_msg_id: None,
            correlation_id: Some("   ".to_string()),
            traceparent: None,
            tracestate: None,
            delivery_count: 1,
        },
        &cfg,
        &sync,
        &dlq,
    )
    .await;
    assert_eq!(disp, MessageDisposition::Ack);
}

#[tokio::test]
async fn processor_preserves_header_correlation_id_over_payload_fallback() {
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::Registry;

    crate::observability::tests::init_test_tracing();
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let subscriber = Registry::default()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("consumer-corr-test")))
        .with(tracing_subscriber::fmt::layer().with_writer(std::io::sink));

    let sync = IdentitySyncService::new(Arc::new(InMemoryUnitOfWork::default()));
    let dlq = RecordingDlq::default();
    let cfg = test_cfg();
    let payload = sample_identity_created_bytes(); // payload metadata.correlation_id = "corr-dlq"

    let disp = process_identity_message(
        IncomingMessage {
            subject: "forge.identity.v1.created",
            payload: &payload,
            original_msg_id: Some("msg-header-42".to_string()),
            correlation_id: Some("header-corr-99".to_string()),
            traceparent: None,
            tracestate: None,
            delivery_count: 1,
        },
        &cfg,
        &sync,
        &dlq,
    )
    .with_subscriber(subscriber)
    .await;

    assert_eq!(disp, MessageDisposition::Ack);

    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    let attrs = &spans[0].attributes;
    let corr_values: Vec<String> = attrs
        .iter()
        .filter(|kv| kv.key.as_str() == "forge.correlation_id")
        .map(|kv| kv.value.as_str().into_owned())
        .collect();
    assert_eq!(
        corr_values,
        vec!["header-corr-99".to_string()],
        "non-empty NATS correlation_id header must not be overwritten by payload fallback"
    );
    let msg_id_values: Vec<String> = attrs
        .iter()
        .filter(|kv| kv.key.as_str() == "messaging.message.id")
        .map(|kv| kv.value.as_str().into_owned())
        .collect();
    assert_eq!(
        msg_id_values,
        vec!["msg-header-42".to_string()],
        "non-empty NATS message id header must not be overwritten by payload fallback"
    );

    let _ = provider.shutdown();
}
