use std::time::Duration;

use super::{IdentityConsumerConfig, IdentityEventHandler};
use crate::adapter::nats::codec::decode_identity_event;
use crate::adapter::nats::dlq::{DeadLetterMessage, DeadLetterPublisher};
use crate::domain::errors::DomainError;
use crate::domain::events::InboundIdentityEvent;

#[derive(Debug, PartialEq, Eq)]
pub enum MessageDisposition {
    Ack,
    Nak(Duration),
    Term,
}

#[derive(Debug, Clone)]
pub struct IncomingMessage<'a> {
    pub subject: &'a str,
    pub payload: &'a [u8],
    pub original_msg_id: Option<String>,
    pub correlation_id: Option<String>,
    pub delivery_count: i64,
}

pub async fn process_identity_message(
    msg: IncomingMessage<'_>,
    cfg: &IdentityConsumerConfig,
    sync_service: &dyn IdentityEventHandler,
    dlq_publisher: &dyn DeadLetterPublisher,
) -> MessageDisposition {
    let event = match decode_identity_event(msg.subject, msg.payload) {
        Ok(event) => event,
        Err(err) => {
            tracing::error!(
                subject = %msg.subject,
                delivery_count = msg.delivery_count,
                error = %err,
                "poison-pill identity event; routing to DLQ"
            );
            return route_to_dlq(msg, cfg, dlq_publisher, "decode_error", &err.to_string()).await;
        }
    };

    dispatch_event(event, msg, cfg, sync_service, dlq_publisher).await
}

async fn dispatch_event(
    event: InboundIdentityEvent,
    msg: IncomingMessage<'_>,
    cfg: &IdentityConsumerConfig,
    sync_service: &dyn IdentityEventHandler,
    dlq_publisher: &dyn DeadLetterPublisher,
) -> MessageDisposition {
    let event_id = event.ctx().event_id;
    match sync_service.handle_event(event).await {
        Ok(processed) => {
            tracing::info!(
                %event_id,
                subject = %msg.subject,
                processed,
                "handled identity event"
            );
            MessageDisposition::Ack
        }
        Err(err) => handle_processing_error(event_id, err, msg, cfg, dlq_publisher).await,
    }
}

async fn handle_processing_error(
    event_id: uuid::Uuid,
    err: DomainError,
    msg: IncomingMessage<'_>,
    cfg: &IdentityConsumerConfig,
    dlq_publisher: &dyn DeadLetterPublisher,
) -> MessageDisposition {
    if cfg.max_deliver > 0 && msg.delivery_count >= cfg.max_deliver {
        tracing::error!(
            %event_id,
            subject = %msg.subject,
            delivery_count = msg.delivery_count,
            max_deliver = cfg.max_deliver,
            error = %err,
            "max deliveries reached; routing identity event to DLQ"
        );
        return route_to_dlq(
            msg,
            cfg,
            dlq_publisher,
            "max_deliver_exceeded",
            &err.to_string(),
        )
        .await;
    }

    tracing::error!(
        %event_id,
        subject = %msg.subject,
        delivery_count = msg.delivery_count,
        max_deliver = cfg.max_deliver,
        error = %err,
        "transient error handling identity event; naking"
    );
    MessageDisposition::Nak(cfg.nak_delay)
}

async fn route_to_dlq(
    msg: IncomingMessage<'_>,
    cfg: &IdentityConsumerConfig,
    dlq_publisher: &dyn DeadLetterPublisher,
    reason: &str,
    error: &str,
) -> MessageDisposition {
    let subject = msg.subject.to_string();
    let dlq_msg = DeadLetterMessage {
        original_subject: subject.clone(),
        consumer_name: cfg.consumer_name.clone(),
        reason: reason.to_string(),
        error: error.to_string(),
        delivery_count: msg.delivery_count,
        original_msg_id: msg.original_msg_id,
        correlation_id: msg.correlation_id,
        payload: msg.payload.to_vec(),
    };

    match dlq_publisher.publish_dead_letter(dlq_msg).await {
        Ok(()) => MessageDisposition::Term,
        Err(dlq_err) => {
            tracing::error!(
                %subject,
                reason,
                error = %dlq_err,
                "failed to publish event to DLQ; naking"
            );
            MessageDisposition::Nak(cfg.nak_delay)
        }
    }
}
