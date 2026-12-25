use std::time::Duration;

use async_nats::jetstream::{self, consumer, AckKind};
use async_trait::async_trait;
use futures::StreamExt;

use super::{BindError, PullConsumerClient, PullMessage, PullMessageStream};

pub(crate) struct JetStreamPullClient {
    jetstream: jetstream::Context,
}

impl JetStreamPullClient {
    pub(crate) fn new(jetstream: jetstream::Context) -> Self {
        Self { jetstream }
    }
}

#[async_trait]
impl PullConsumerClient for JetStreamPullClient {
    async fn connect(
        &self,
        stream_name: &str,
        consumer_name: &str,
        pull_cfg: consumer::pull::Config,
    ) -> Result<Box<dyn PullMessageStream>, BindError> {
        let stream = self
            .jetstream
            .get_stream(stream_name)
            .await
            .map_err(|err| BindError::StreamMissing(err.to_string()))?;

        let pull_consumer = stream
            .get_or_create_consumer(consumer_name, pull_cfg)
            .await
            .map_err(|err| BindError::ConsumerBind(err.to_string()))?;

        let messages = pull_consumer
            .messages()
            .await
            .map_err(|err| BindError::StreamOpen(err.to_string()))?;

        Ok(Box::new(JetStreamMessageStream(messages)))
    }
}

struct JetStreamMessageStream(consumer::pull::Stream);

#[async_trait]
impl PullMessageStream for JetStreamMessageStream {
    async fn next_message(&mut self) -> Option<Result<Box<dyn PullMessage>, String>> {
        match self.0.next().await? {
            Ok(msg) => {
                let subject = msg.subject.to_string();
                let delivery_count = msg.info().map(|info| info.delivered).unwrap_or(1);
                Some(Ok(Box::new(JetStreamPullMessage {
                    msg,
                    subject,
                    delivery_count,
                })))
            }
            Err(err) => Some(Err(err.to_string())),
        }
    }
}

struct JetStreamPullMessage {
    msg: jetstream::Message,
    subject: String,
    delivery_count: i64,
}

#[async_trait]
impl PullMessage for JetStreamPullMessage {
    fn subject(&self) -> &str {
        &self.subject
    }

    fn payload(&self) -> &[u8] {
        &self.msg.payload
    }

    fn headers(&self) -> Option<&async_nats::HeaderMap> {
        self.msg.headers.as_ref()
    }

    fn delivery_count(&self) -> i64 {
        self.delivery_count
    }

    async fn ack(&self) -> Result<(), String> {
        self.msg.ack().await.map_err(|e| e.to_string())
    }

    async fn nak(&self, delay: Duration) -> Result<(), String> {
        self.msg
            .ack_with(AckKind::Nak(Some(delay)))
            .await
            .map_err(|e| e.to_string())
    }

    async fn term(&self) -> Result<(), String> {
        self.msg
            .ack_with(AckKind::Term)
            .await
            .map_err(|e| e.to_string())
    }
}
