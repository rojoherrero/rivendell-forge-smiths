use std::sync::Arc;
use std::time::Duration;

use async_nats::header::NATS_MESSAGE_ID;
use async_nats::jetstream::{self, consumer, AckKind};
use futures::StreamExt;
use tokio::sync::watch;

use crate::adapter::nats::codec::decode_identity_event;
use crate::adapter::nats::dlq::{DeadLetterMessage, DeadLetterPublisher};
use crate::app::identity_sync::IdentitySyncService;

#[derive(Debug, Clone)]
pub struct IdentityConsumerConfig {
    pub stream_name: String,
    pub consumer_name: String,
    pub max_deliver: i64,
    pub nak_delay: Duration,
}

#[derive(Debug, PartialEq, Eq)]
pub enum MessageDisposition {
    Ack,
    Nak(Duration),
    Term,
}

#[allow(clippy::too_many_arguments)]
pub async fn process_identity_message(
    subject: &str,
    payload: &[u8],
    original_msg_id: Option<String>,
    correlation_id: Option<String>,
    delivery_count: i64,
    cfg: &IdentityConsumerConfig,
    sync_service: &IdentitySyncService,
    dlq_publisher: &dyn DeadLetterPublisher,
) -> MessageDisposition {
    match decode_identity_event(subject, payload) {
        Ok(event) => {
            let event_id = event.ctx().event_id;
            match sync_service.handle_event(event).await {
                Ok(processed) => {
                    tracing::info!(%event_id, %subject, processed, "handled identity event");
                    MessageDisposition::Ack
                }
                Err(err) => {
                    if cfg.max_deliver > 0 && delivery_count >= cfg.max_deliver {
                        tracing::error!(
                            %event_id,
                            %subject,
                            delivery_count,
                            max_deliver = cfg.max_deliver,
                            error = %err,
                            "max deliveries reached; routing identity event to DLQ"
                        );
                        let dlq_msg = DeadLetterMessage {
                            original_subject: subject.to_string(),
                            consumer_name: cfg.consumer_name.clone(),
                            reason: "max_deliver_exceeded".to_string(),
                            error: err.to_string(),
                            delivery_count,
                            original_msg_id,
                            correlation_id,
                            payload: payload.to_vec(),
                        };
                        match dlq_publisher.publish_dead_letter(dlq_msg).await {
                            Ok(()) => MessageDisposition::Term,
                            Err(dlq_err) => {
                                tracing::error!(
                                    %event_id,
                                    %subject,
                                    error = %dlq_err,
                                    "failed to publish exhausted event to DLQ; naking"
                                );
                                MessageDisposition::Nak(cfg.nak_delay)
                            }
                        }
                    } else {
                        tracing::error!(
                            %event_id,
                            %subject,
                            delivery_count,
                            max_deliver = cfg.max_deliver,
                            error = %err,
                            "transient error handling identity event; naking"
                        );
                        MessageDisposition::Nak(cfg.nak_delay)
                    }
                }
            }
        }
        Err(err) => {
            tracing::error!(
                %subject,
                delivery_count,
                error = %err,
                "poison-pill identity event; routing to DLQ"
            );
            let dlq_msg = DeadLetterMessage {
                original_subject: subject.to_string(),
                consumer_name: cfg.consumer_name.clone(),
                reason: "decode_error".to_string(),
                error: err.to_string(),
                delivery_count,
                original_msg_id,
                correlation_id,
                payload: payload.to_vec(),
            };
            match dlq_publisher.publish_dead_letter(dlq_msg).await {
                Ok(()) => MessageDisposition::Term,
                Err(dlq_err) => {
                    tracing::error!(
                        %subject,
                        error = %dlq_err,
                        "failed to publish poison-pill event to DLQ; naking"
                    );
                    MessageDisposition::Nak(cfg.nak_delay)
                }
            }
        }
    }
}

/// Runs the durable JetStream pull consumer for `FORGE_IDENTITY` until shutdown is signaled.
/// Retries with backoff if the `FORGE_IDENTITY` stream does not exist yet on startup.
pub async fn run_identity_consumer(
    jetstream: jetstream::Context,
    cfg: IdentityConsumerConfig,
    sync_service: Arc<IdentitySyncService>,
    dlq_publisher: Arc<dyn DeadLetterPublisher>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut backoff = Duration::from_secs(1);

    loop {
        if *shutdown_rx.borrow() {
            tracing::info!("identity consumer shutting down");
            return;
        }

        let stream = match jetstream.get_stream(&cfg.stream_name).await {
            Ok(s) => {
                backoff = Duration::from_secs(1);
                s
            }
            Err(err) => {
                tracing::warn!(
                    stream = %cfg.stream_name,
                    error = %err,
                    retry_in_secs = backoff.as_secs(),
                    "waiting for FORGE_IDENTITY stream"
                );
                tokio::select! {
                    _ = tokio::time::sleep(backoff) => {}
                    _ = shutdown_rx.changed() => return,
                }
                backoff = (backoff * 2).min(Duration::from_secs(5));
                continue;
            }
        };

        let consumer = match stream
            .get_or_create_consumer(
                &cfg.consumer_name,
                consumer::pull::Config {
                    durable_name: Some(cfg.consumer_name.clone()),
                    filter_subject: "forge.identity.v1.>".to_string(),
                    ack_policy: consumer::AckPolicy::Explicit,
                    deliver_policy: consumer::DeliverPolicy::All,
                    max_deliver: cfg.max_deliver,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(c) => c,
            Err(err) => {
                tracing::error!(
                    consumer = %cfg.consumer_name,
                    error = %err,
                    "failed to bind durable JetStream consumer"
                );
                tokio::select! {
                    _ = tokio::time::sleep(backoff) => {}
                    _ = shutdown_rx.changed() => return,
                }
                backoff = (backoff * 2).min(Duration::from_secs(5));
                continue;
            }
        };

        tracing::info!(
            stream = %cfg.stream_name,
            consumer = %cfg.consumer_name,
            max_deliver = cfg.max_deliver,
            "subscribed to FORGE_IDENTITY JetStream events"
        );

        let mut messages = match consumer.messages().await {
            Ok(m) => m,
            Err(err) => {
                tracing::error!(error = %err, "failed to open JetStream message stream");
                tokio::select! {
                    _ = tokio::time::sleep(backoff) => {}
                    _ = shutdown_rx.changed() => return,
                }
                continue;
            }
        };

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    tracing::info!("identity consumer stopped gracefully");
                    return;
                }
                maybe_msg = messages.next() => {
                    let Some(msg_result) = maybe_msg else {
                        tracing::warn!("JetStream message stream ended; reconnecting consumer");
                        break;
                    };

                    let msg = match msg_result {
                        Ok(m) => m,
                        Err(err) => {
                            tracing::error!(error = %err, "error receiving JetStream message");
                            break;
                        }
                    };

                    let subject = msg.subject.to_string();
                    let delivery_count = msg.info().map(|info| info.delivered).unwrap_or(1);
                    let original_msg_id = msg
                        .headers
                        .as_ref()
                        .and_then(|h| h.get(NATS_MESSAGE_ID))
                        .map(|v| v.to_string());
                    let correlation_id = msg
                        .headers
                        .as_ref()
                        .and_then(|h| h.get("X-Correlation-Id"))
                        .map(|v| v.to_string());

                    let disposition = process_identity_message(
                        &subject,
                        &msg.payload,
                        original_msg_id,
                        correlation_id,
                        delivery_count,
                        &cfg,
                        &sync_service,
                        dlq_publisher.as_ref(),
                    )
                    .await;

                    match disposition {
                        MessageDisposition::Ack => {
                            if let Err(err) = msg.ack().await {
                                tracing::error!(%subject, error = %err, "failed to ack JetStream message");
                            }
                        }
                        MessageDisposition::Nak(delay) => {
                            let _ = msg.ack_with(AckKind::Nak(Some(delay))).await;
                        }
                        MessageDisposition::Term => {
                            let _ = msg.ack_with(AckKind::Term).await;
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;
    use chrono::Utc;
    use prost::Message;
    use prost_types::Timestamp;
    use uuid::Uuid;

    use super::*;
    use crate::app::test_fakes::InMemoryUnitOfWork;
    use crate::domain::errors::DomainError;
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
    async fn poison_pill_routes_to_dlq_and_terminates() {
        let sync = IdentitySyncService::new(Arc::new(InMemoryUnitOfWork::default()));
        let dlq = RecordingDlq::default();
        let cfg = test_cfg();

        let disp = process_identity_message(
            "forge.identity.v1.created",
            b"not-valid-protobuf!!!",
            Some("msg-poison-1".to_string()),
            Some("corr-1".to_string()),
            1,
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
            "forge.identity.v1.created",
            b"corrupt",
            None,
            None,
            1,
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

        // Delivery 1 & 2 (< max_deliver=3) -> Nak without DLQ
        let disp1 = process_identity_message(
            "forge.identity.v1.created",
            &payload,
            Some("msg-1".to_string()),
            Some("corr-dlq".to_string()),
            1,
            &cfg,
            &sync,
            &dlq,
        )
        .await;
        assert_eq!(disp1, MessageDisposition::Nak(cfg.nak_delay));
        assert!(dlq.messages.lock().unwrap().is_empty());

        // Delivery 3 (== max_deliver) -> DLQ + Term
        let disp3 = process_identity_message(
            "forge.identity.v1.created",
            &payload,
            Some("msg-1".to_string()),
            Some("corr-dlq".to_string()),
            3,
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
}
