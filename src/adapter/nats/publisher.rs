use async_nats::header::{HeaderMap, NATS_MESSAGE_ID};
use async_nats::jetstream::{self, stream};
use async_trait::async_trait;
use tracing_opentelemetry::OpenTelemetrySpanExt;
use uuid::Uuid;

use crate::domain::errors::DomainError;
use crate::observability::inject_nats_headers;

pub(crate) fn smiths_stream_config(stream_name: &str) -> stream::Config {
    stream::Config {
        name: stream_name.to_string(),
        subjects: vec!["forge.smiths.v1.>".to_string()],
        ..Default::default()
    }
}

pub async fn ensure_smiths_stream(
    jetstream: &jetstream::Context,
    stream_name: &str,
) -> Result<(), anyhow::Error> {
    jetstream
        .get_or_create_stream(smiths_stream_config(stream_name))
        .await?;
    Ok(())
}

pub(crate) fn build_publish_headers(
    subject: &str,
    event_id: Uuid,
    correlation_id: &str,
) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(NATS_MESSAGE_ID, event_id.to_string().as_str());
    headers.insert("X-Event-Type", subject);
    if !correlation_id.is_empty() {
        headers.insert("X-Correlation-Id", correlation_id);
    }
    let cx = tracing::Span::current().context();
    inject_nats_headers(&cx, &mut headers);
    headers
}

/// Low-level publisher used by the Transactional Outbox relay to emit
/// pre-encoded Protobuf payloads to NATS JetStream with `Nats-Msg-Id` dedup.
#[async_trait]
pub trait RawEventPublisher: Send + Sync {
    async fn publish_raw(
        &self,
        subject: &str,
        event_id: Uuid,
        correlation_id: &str,
        payload: Vec<u8>,
    ) -> Result<(), DomainError>;
}

pub struct NatsEventPublisher {
    jetstream: jetstream::Context,
}

impl NatsEventPublisher {
    pub fn new(jetstream: jetstream::Context) -> Self {
        Self { jetstream }
    }
}

#[async_trait]
impl RawEventPublisher for NatsEventPublisher {
    async fn publish_raw(
        &self,
        subject: &str,
        event_id: Uuid,
        correlation_id: &str,
        payload: Vec<u8>,
    ) -> Result<(), DomainError> {
        let headers = build_publish_headers(subject, event_id, correlation_id);

        let ack_future = self
            .jetstream
            .publish_with_headers(subject.to_string(), headers, payload.into())
            .await
            .map_err(|e| DomainError::Unavailable(format!("nats jetstream publish: {e}")))?;

        ack_future
            .await
            .map_err(|e| DomainError::Unavailable(format!("nats jetstream publish ack: {e}")))?;

        Ok(())
    }
}
