use async_nats::header::{HeaderMap, NATS_MESSAGE_ID};
use async_nats::jetstream::{self, stream};
use async_trait::async_trait;
use uuid::Uuid;

use crate::domain::errors::DomainError;

pub const DEFAULT_DLQ_STREAM_NAME: &str = "FORGE_DLQ";

pub(crate) fn dlq_stream_config(stream_name: &str) -> stream::Config {
    stream::Config {
        name: stream_name.to_string(),
        subjects: vec!["forge.dlq.>".to_string()],
        ..Default::default()
    }
}

pub async fn ensure_dlq_stream(
    jetstream: &jetstream::Context,
    stream_name: &str,
) -> Result<(), anyhow::Error> {
    jetstream
        .get_or_create_stream(dlq_stream_config(stream_name))
        .await?;
    Ok(())
}

pub fn dlq_subject(service: &str, original_subject: &str) -> String {
    format!("forge.dlq.{service}.{original_subject}")
}

#[derive(Debug, Clone)]
pub struct DeadLetterMessage {
    pub original_subject: String,
    pub consumer_name: String,
    pub reason: String,
    pub error: String,
    pub delivery_count: i64,
    pub original_msg_id: Option<String>,
    pub correlation_id: Option<String>,
    pub payload: Vec<u8>,
}

pub(crate) fn build_dlq_headers(msg: &DeadLetterMessage) -> HeaderMap {
    let dedup_id = match &msg.original_msg_id {
        Some(id) if !id.is_empty() => format!("dlq-{}-{id}", msg.consumer_name),
        _ => format!("dlq-{}-{}", msg.consumer_name, Uuid::now_v7()),
    };

    let mut headers = HeaderMap::new();
    headers.insert(NATS_MESSAGE_ID, dedup_id.as_str());
    headers.insert("X-DLQ-Original-Subject", msg.original_subject.as_str());
    headers.insert("X-DLQ-Consumer", msg.consumer_name.as_str());
    headers.insert("X-DLQ-Reason", msg.reason.as_str());
    headers.insert("X-DLQ-Error", msg.error.as_str());
    let delivery_str = msg.delivery_count.to_string();
    headers.insert("X-DLQ-Delivery-Count", delivery_str.as_str());
    if let Some(corr) = &msg.correlation_id {
        if !corr.is_empty() {
            headers.insert("X-Correlation-Id", corr.as_str());
        }
    }
    headers
}

#[async_trait]
pub trait DeadLetterPublisher: Send + Sync {
    async fn publish_dead_letter(&self, msg: DeadLetterMessage) -> Result<(), DomainError>;
}

pub struct NatsDeadLetterPublisher {
    jetstream: jetstream::Context,
    service_name: String,
}

impl NatsDeadLetterPublisher {
    pub fn new(jetstream: jetstream::Context, service_name: impl Into<String>) -> Self {
        Self {
            jetstream,
            service_name: service_name.into(),
        }
    }
}

#[async_trait]
impl DeadLetterPublisher for NatsDeadLetterPublisher {
    async fn publish_dead_letter(&self, msg: DeadLetterMessage) -> Result<(), DomainError> {
        let subject = dlq_subject(&self.service_name, &msg.original_subject);
        let headers = build_dlq_headers(&msg);

        let ack_future = self
            .jetstream
            .publish_with_headers(subject, headers, msg.payload.into())
            .await
            .map_err(|e| DomainError::Unavailable(format!("nats dlq publish: {e}")))?;

        ack_future
            .await
            .map_err(|e| DomainError::Unavailable(format!("nats dlq publish ack: {e}")))?;

        Ok(())
    }
}
