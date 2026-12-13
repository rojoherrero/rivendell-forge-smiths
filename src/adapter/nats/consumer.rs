use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream::{self, consumer, AckKind};
use futures::StreamExt;
use tokio::sync::watch;

use crate::adapter::nats::codec::decode_identity_event;
use crate::app::identity_sync::IdentitySyncService;

/// Runs the durable JetStream pull consumer for `FORGE_IDENTITY` until shutdown is signaled.
/// Retries with backoff if the `FORGE_IDENTITY` stream does not exist yet on startup.
pub async fn run_identity_consumer(
    jetstream: jetstream::Context,
    stream_name: String,
    consumer_name: String,
    sync_service: Arc<IdentitySyncService>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut backoff = Duration::from_secs(1);

    loop {
        if *shutdown_rx.borrow() {
            tracing::info!("identity consumer shutting down");
            return;
        }

        let stream = match jetstream.get_stream(&stream_name).await {
            Ok(s) => {
                backoff = Duration::from_secs(1);
                s
            }
            Err(err) => {
                tracing::warn!(
                    stream = %stream_name,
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
                &consumer_name,
                consumer::pull::Config {
                    durable_name: Some(consumer_name.clone()),
                    filter_subject: "forge.identity.v1.>".to_string(),
                    ack_policy: consumer::AckPolicy::Explicit,
                    deliver_policy: consumer::DeliverPolicy::All,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(c) => c,
            Err(err) => {
                tracing::error!(
                    consumer = %consumer_name,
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
            stream = %stream_name,
            consumer = %consumer_name,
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
                    match decode_identity_event(&subject, &msg.payload) {
                        Ok(event) => {
                            let event_id = event.ctx().event_id;
                            match sync_service.handle_event(event).await {
                                Ok(processed) => {
                                    if let Err(err) = msg.ack().await {
                                        tracing::error!(%event_id, error = %err, "failed to ack JetStream message");
                                    } else {
                                        tracing::info!(%event_id, %subject, processed, "handled identity event");
                                    }
                                }
                                Err(err) => {
                                    tracing::error!(%event_id, %subject, error = %err, "transient error handling identity event; naking");
                                    let _ = msg.ack_with(AckKind::Nak(Some(Duration::from_secs(2)))).await;
                                }
                            }
                        }
                        Err(err) => {
                            tracing::error!(%subject, error = %err, "poison-pill identity event; terminating delivery");
                            let _ = msg.ack_with(AckKind::Term).await;
                        }
                    }
                }
            }
        }
    }
}
