use async_nats::header::{HeaderMap, NATS_MESSAGE_ID};
use async_nats::jetstream::{self, stream};
use async_trait::async_trait;

use crate::adapter::nats::codec::encode_smith_event;
use crate::domain::errors::DomainError;
use crate::domain::events::OutboundSmithEvent;
use crate::domain::ports::EventPublisher;

pub async fn ensure_smiths_stream(
    jetstream: &jetstream::Context,
    stream_name: &str,
) -> Result<(), anyhow::Error> {
    let config = stream::Config {
        name: stream_name.to_string(),
        subjects: vec!["forge.smiths.v1.>".to_string()],
        ..Default::default()
    };

    jetstream.get_or_create_stream(config).await?;
    Ok(())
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
impl EventPublisher for NatsEventPublisher {
    async fn publish(&self, event: OutboundSmithEvent) -> Result<(), DomainError> {
        let subject = event.subject();
        let ctx = event.ctx();
        let payload = encode_smith_event(&event);

        let mut headers = HeaderMap::new();
        headers.insert(NATS_MESSAGE_ID, ctx.event_id.to_string().as_str());
        headers.insert("X-Event-Type", subject);
        if !ctx.correlation_id.is_empty() {
            headers.insert("X-Correlation-Id", ctx.correlation_id.as_str());
        }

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
