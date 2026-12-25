mod jetstream;
mod processor;

#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::time::Duration;

use async_nats::header::NATS_MESSAGE_ID;
use async_nats::jetstream::{self as nats_js, consumer};
use async_trait::async_trait;
use tokio::sync::watch;

use crate::adapter::nats::dlq::DeadLetterPublisher;
use crate::app::identity_sync::IdentitySyncService;
use crate::domain::errors::DomainError;
use crate::domain::events::InboundIdentityEvent;
use crate::observability::propagation::{TRACEPARENT_HEADER, TRACESTATE_HEADER};

pub use processor::{process_identity_message, IncomingMessage, MessageDisposition};

const INITIAL_RETRY_BACKOFF: Duration = Duration::from_secs(1);
const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub struct IdentityConsumerConfig {
    pub stream_name: String,
    pub consumer_name: String,
    pub max_deliver: i64,
    pub nak_delay: Duration,
}

/// Narrow DIP port consumed by the NATS JetStream consumer.
#[async_trait]
pub trait IdentityEventHandler: Send + Sync {
    async fn handle_event(&self, event: InboundIdentityEvent) -> Result<bool, DomainError>;
}

#[async_trait]
impl IdentityEventHandler for IdentitySyncService {
    async fn handle_event(&self, event: InboundIdentityEvent) -> Result<bool, DomainError> {
        IdentitySyncService::handle_event(self, event).await
    }
}

#[derive(Debug)]
pub(crate) enum BindError {
    StreamMissing(String),
    ConsumerBind(String),
    StreamOpen(String),
}

#[async_trait]
pub(crate) trait PullMessage: Send + Sync {
    fn subject(&self) -> &str;
    fn payload(&self) -> &[u8];
    fn headers(&self) -> Option<&async_nats::HeaderMap>;
    fn delivery_count(&self) -> i64;
    async fn ack(&self) -> Result<(), String>;
    async fn nak(&self, delay: Duration) -> Result<(), String>;
    async fn term(&self) -> Result<(), String>;
}

#[async_trait]
pub(crate) trait PullMessageStream: Send {
    async fn next_message(&mut self) -> Option<Result<Box<dyn PullMessage>, String>>;
}

#[async_trait]
pub(crate) trait PullConsumerClient: Send + Sync {
    async fn connect(
        &self,
        stream_name: &str,
        consumer_name: &str,
        pull_cfg: consumer::pull::Config,
    ) -> Result<Box<dyn PullMessageStream>, BindError>;
}

/// Runs the durable JetStream pull consumer for `FORGE_IDENTITY` until shutdown is signaled.
/// Retries with backoff if the `FORGE_IDENTITY` stream does not exist yet on startup.
pub async fn run_identity_consumer(
    jetstream: nats_js::Context,
    cfg: IdentityConsumerConfig,
    sync_service: Arc<dyn IdentityEventHandler>,
    dlq_publisher: Arc<dyn DeadLetterPublisher>,
    shutdown_rx: watch::Receiver<bool>,
) {
    run_identity_consumer_with_client(
        Arc::new(jetstream::JetStreamPullClient::new(jetstream)),
        cfg,
        sync_service,
        dlq_publisher,
        shutdown_rx,
        INITIAL_RETRY_BACKOFF,
        MAX_RETRY_BACKOFF,
    )
    .await;
}

pub(crate) async fn run_identity_consumer_with_client(
    client: Arc<dyn PullConsumerClient>,
    cfg: IdentityConsumerConfig,
    sync_service: Arc<dyn IdentityEventHandler>,
    dlq_publisher: Arc<dyn DeadLetterPublisher>,
    mut shutdown_rx: watch::Receiver<bool>,
    initial_backoff: Duration,
    max_backoff: Duration,
) {
    let mut backoff = initial_backoff;

    loop {
        if *shutdown_rx.borrow() {
            tracing::info!("identity consumer shutting down");
            return;
        }

        let Some(mut messages) = connect_with_backoff(
            client.as_ref(),
            &cfg,
            &mut backoff,
            initial_backoff,
            max_backoff,
            &mut shutdown_rx,
        )
        .await
        else {
            return;
        };

        tracing::info!(
            stream = %cfg.stream_name,
            consumer = %cfg.consumer_name,
            max_deliver = cfg.max_deliver,
            "subscribed to FORGE_IDENTITY JetStream events"
        );

        if !consume_stream(
            messages.as_mut(),
            &cfg,
            sync_service.as_ref(),
            dlq_publisher.as_ref(),
            &mut shutdown_rx,
        )
        .await
        {
            return;
        }
    }
}

async fn connect_with_backoff(
    client: &dyn PullConsumerClient,
    cfg: &IdentityConsumerConfig,
    backoff: &mut Duration,
    initial_backoff: Duration,
    max_backoff: Duration,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Option<Box<dyn PullMessageStream>> {
    loop {
        let pull_cfg = pull_consumer_config(cfg);
        match client
            .connect(&cfg.stream_name, &cfg.consumer_name, pull_cfg)
            .await
        {
            Ok(messages) => {
                *backoff = initial_backoff;
                return Some(messages);
            }
            Err(BindError::StreamMissing(err)) => {
                tracing::warn!(
                    stream = %cfg.stream_name,
                    error = %err,
                    retry_in_ms = backoff.as_millis(),
                    "waiting for FORGE_IDENTITY stream"
                );
            }
            Err(BindError::ConsumerBind(err)) => {
                tracing::error!(
                    consumer = %cfg.consumer_name,
                    error = %err,
                    "failed to bind durable JetStream consumer"
                );
            }
            Err(BindError::StreamOpen(err)) => {
                tracing::error!(
                    consumer = %cfg.consumer_name,
                    error = %err,
                    "failed to open JetStream message stream"
                );
            }
        }

        if sleep_or_shutdown(*backoff, shutdown_rx).await {
            return None;
        }
        *backoff = (*backoff * 2).min(max_backoff);
    }
}

async fn consume_stream(
    messages: &mut dyn PullMessageStream,
    cfg: &IdentityConsumerConfig,
    sync_service: &dyn IdentityEventHandler,
    dlq_publisher: &dyn DeadLetterPublisher,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                tracing::info!("identity consumer stopped gracefully");
                return false;
            }
            maybe_msg = messages.next_message() => {
                let Some(msg_result) = maybe_msg else {
                    tracing::warn!("JetStream message stream ended; reconnecting consumer");
                    return true;
                };

                let msg = match msg_result {
                    Ok(m) => m,
                    Err(err) => {
                        tracing::error!(error = %err, "error receiving JetStream message");
                        return true;
                    }
                };

                let subject = msg.subject().to_string();
                let incoming = build_incoming_message(
                    &subject,
                    msg.payload(),
                    msg.headers(),
                    msg.delivery_count(),
                );

                let disposition =
                    process_identity_message(incoming, cfg, sync_service, dlq_publisher).await;
                apply_disposition(msg.as_ref(), &subject, disposition).await;
            }
        }
    }
}

pub(crate) fn build_incoming_message<'a>(
    subject: &'a str,
    payload: &'a [u8],
    headers: Option<&async_nats::HeaderMap>,
    delivery_count: i64,
) -> IncomingMessage<'a> {
    IncomingMessage {
        subject,
        payload,
        original_msg_id: extract_header(headers, NATS_MESSAGE_ID),
        correlation_id: extract_header(headers, "X-Correlation-Id"),
        traceparent: extract_header_case_insensitive(headers, TRACEPARENT_HEADER),
        tracestate: extract_header_case_insensitive(headers, TRACESTATE_HEADER),
        delivery_count,
    }
}

pub(crate) fn extract_header<N: async_nats::header::IntoHeaderName>(
    headers: Option<&async_nats::HeaderMap>,
    name: N,
) -> Option<String> {
    headers.and_then(|h| h.get(name)).map(ToString::to_string)
}

pub(crate) fn extract_header_case_insensitive(
    headers: Option<&async_nats::HeaderMap>,
    name: &str,
) -> Option<String> {
    headers.and_then(|map| {
        map.iter().find_map(|(k, values)| {
            if AsRef::<str>::as_ref(k).eq_ignore_ascii_case(name) {
                values
                    .first()
                    .map(|v| v.as_str().trim().to_string())
                    .filter(|v| !v.is_empty())
            } else {
                None
            }
        })
    })
}

async fn apply_disposition(msg: &dyn PullMessage, subject: &str, disposition: MessageDisposition) {
    match disposition {
        MessageDisposition::Ack => {
            if let Err(err) = msg.ack().await {
                tracing::error!(%subject, error = %err, "failed to ack JetStream message");
            }
        }
        MessageDisposition::Nak(delay) => {
            if let Err(err) = msg.nak(delay).await {
                tracing::warn!(%subject, error = %err, "failed to nak JetStream message");
            }
        }
        MessageDisposition::Term => {
            if let Err(err) = msg.term().await {
                tracing::warn!(%subject, error = %err, "failed to term JetStream message");
            }
        }
    }
}

pub(crate) fn pull_consumer_config(cfg: &IdentityConsumerConfig) -> consumer::pull::Config {
    consumer::pull::Config {
        durable_name: Some(cfg.consumer_name.clone()),
        filter_subject: "forge.identity.v1.>".to_string(),
        ack_policy: consumer::AckPolicy::Explicit,
        deliver_policy: consumer::DeliverPolicy::All,
        max_deliver: cfg.max_deliver,
        ..Default::default()
    }
}

pub(crate) async fn sleep_or_shutdown(
    delay: Duration,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(delay) => false,
        _ = shutdown_rx.changed() => true,
    }
}
