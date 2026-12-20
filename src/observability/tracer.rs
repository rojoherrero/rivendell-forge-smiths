use std::time::Duration;

use anyhow::{bail, Context};
use async_trait::async_trait;
use opentelemetry::global;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_http::{Bytes, HttpClient, HttpError, Request, Response, ResponseBodyTooLarge};
use opentelemetry_otlp::{Protocol, SpanExporter, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
use opentelemetry_sdk::Resource;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer, Registry};

use crate::config::{LoggingConfig, ObservabilityConfig};
use crate::logging::{DailyFileWriter, StdoutAndDailyFile};

use super::log_format::otel_json_fmt_layer;
use super::otlp_logs::{build_logger_provider, otel_log_layer};

pub(crate) const OTLP_HTTP_TIMEOUT: Duration = Duration::from_secs(10);
const OTLP_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_OTLP_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

pub(crate) fn service_resource(service_name: &str) -> Resource {
    Resource::builder()
        .with_service_name(service_name.to_string())
        .build()
}

/// Lifecycle guard for OpenTelemetry `SdkTracerProvider` and `SdkLoggerProvider`.
/// Call [`TracerGuard::shutdown`] during graceful server exit to flush buffered
/// spans and OTLP log records.
pub struct TracerGuard {
    tracer_provider: Option<SdkTracerProvider>,
    logger_provider: Option<SdkLoggerProvider>,
}

impl TracerGuard {
    pub fn noop() -> Self {
        Self {
            tracer_provider: None,
            logger_provider: None,
        }
    }

    pub(crate) fn from_providers(
        tracer_provider: Option<SdkTracerProvider>,
        logger_provider: Option<SdkLoggerProvider>,
    ) -> Self {
        Self {
            tracer_provider,
            logger_provider,
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.tracer_provider.is_some() || self.logger_provider.is_some()
    }

    /// Flushes and shuts down OTLP trace and log exporters without blocking the async runtime.
    pub async fn shutdown(mut self) {
        let tracer_provider = self.tracer_provider.take();
        let logger_provider = self.logger_provider.take();
        if tracer_provider.is_none() && logger_provider.is_none() {
            return;
        }

        let result = tokio::time::timeout(
            OTLP_SHUTDOWN_TIMEOUT,
            tokio::task::spawn_blocking(move || {
                let log_res = logger_provider.map(|p| p.shutdown());
                let trace_res = tracer_provider.map(|p| p.shutdown());
                (log_res, trace_res)
            }),
        )
        .await;

        match result {
            Ok(Ok((log_res, trace_res))) => {
                if let Some(Err(err)) = log_res {
                    tracing::warn!(error = %err, "failed to shut down OpenTelemetry logger provider");
                }
                if let Some(Err(err)) = trace_res {
                    tracing::warn!(error = %err, "failed to shut down OpenTelemetry tracer provider");
                }
            }
            Ok(Err(err)) => {
                tracing::warn!(error = %err, "OpenTelemetry shutdown task panicked");
            }
            Err(_) => {
                tracing::warn!(
                    timeout = ?OTLP_SHUTDOWN_TIMEOUT,
                    "timed out flushing OpenTelemetry telemetry on shutdown"
                );
            }
        }
    }
}

/// Maps a standard OpenTelemetry `OTEL_TRACES_SAMPLER` name and ratio argument
/// into an SDK [`Sampler`].
pub fn build_sampler(name: &str, arg: f64) -> anyhow::Result<Sampler> {
    if !arg.is_finite() || !(0.0..=1.0).contains(&arg) {
        bail!("invalid observability.sampler_arg {arg} (expected value in 0.0..=1.0)");
    }

    match name.trim().to_ascii_lowercase().as_str() {
        "always_on" => Ok(Sampler::AlwaysOn),
        "always_off" => Ok(Sampler::AlwaysOff),
        "traceidratio" => Ok(Sampler::TraceIdRatioBased(arg)),
        "parentbased_always_on" => Ok(Sampler::ParentBased(Box::new(Sampler::AlwaysOn))),
        "parentbased_always_off" => Ok(Sampler::ParentBased(Box::new(Sampler::AlwaysOff))),
        "parentbased_traceidratio" => Ok(Sampler::ParentBased(Box::new(
            Sampler::TraceIdRatioBased(arg),
        ))),
        other => bail!("unsupported observability.sampler {other:?}"),
    }
}

/// Normalizes an OTLP base URL (e.g. `http://jaeger:4318` or `http://jaeger:4318/`)
/// into the standard OTLP/HTTP trace signal endpoint (`<base>/v1/traces`).
pub fn traces_endpoint(base_endpoint: &str) -> String {
    let trimmed = base_endpoint.trim().trim_end_matches('/');
    if trimmed.ends_with("/v1/traces") {
        trimmed.to_string()
    } else {
        format!("{trimmed}/v1/traces")
    }
}

/// Pure-Rust `reqwest` (`rustls-tls`) adapter implementing [`HttpClient`] so
/// `opentelemetry-otlp` reuses the service's existing TLS stack with zero OpenSSL,
/// zero `aws-lc-sys`, and zero `tonic` dependencies.
#[derive(Debug, Clone)]
pub(crate) struct ReqwestOtlpHttpClient {
    client: reqwest::Client,
    runtime: Option<tokio::runtime::Handle>,
}

impl ReqwestOtlpHttpClient {
    pub(crate) fn new(timeout: Duration) -> anyhow::Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .context("build reqwest OTLP HTTP client")?;
        Ok(Self {
            client,
            runtime: tokio::runtime::Handle::try_current().ok(),
        })
    }

    async fn execute(
        client: reqwest::Client,
        request: Request<Bytes>,
    ) -> Result<Response<Bytes>, HttpError> {
        let (parts, body) = request.into_parts();
        let req_builder = client
            .request(parts.method, parts.uri.to_string())
            .headers(parts.headers)
            .body(body);

        let mut resp = req_builder.send().await?;
        let status = resp.status();
        let headers = resp.headers().clone();

        let mut buf = Vec::new();
        while let Some(chunk) = resp.chunk().await? {
            if buf.len().saturating_add(chunk.len()) > MAX_OTLP_RESPONSE_BYTES {
                return Err(Box::new(ResponseBodyTooLarge::new()));
            }
            buf.extend_from_slice(&chunk);
        }

        let mut response_builder = http::Response::builder().status(status);
        if let Some(resp_headers) = response_builder.headers_mut() {
            *resp_headers = headers;
        }
        response_builder
            .body(Bytes::from(buf))
            .map_err(|err| Box::new(err) as HttpError)
    }
}

#[async_trait]
impl HttpClient for ReqwestOtlpHttpClient {
    async fn send_bytes(&self, request: Request<Bytes>) -> Result<Response<Bytes>, HttpError> {
        let client = self.client.clone();
        if let Some(handle) = &self.runtime {
            let join = handle.spawn(Self::execute(client, request));
            join.await.map_err(|err| Box::new(err) as HttpError)?
        } else {
            Self::execute(client, request).await
        }
    }
}

/// Registers the global W3C `TraceContextPropagator` and builds an OTLP/HTTP
/// `SdkTracerProvider` when `observability.otlp_endpoint` is non-empty.
/// Returns `Ok(None)` in silent no-op mode when `otlp_endpoint` is empty.
pub fn build_tracer_provider(
    cfg: &ObservabilityConfig,
) -> anyhow::Result<Option<SdkTracerProvider>> {
    global::set_text_map_propagator(TraceContextPropagator::new());

    let Some(base_endpoint) = cfg.otlp_endpoint() else {
        return Ok(None);
    };

    let sampler = build_sampler(&cfg.sampler, cfg.sampler_arg)?;
    let http_client = ReqwestOtlpHttpClient::new(OTLP_HTTP_TIMEOUT)?;
    let endpoint = traces_endpoint(base_endpoint);

    let exporter = SpanExporter::builder()
        .with_http()
        .with_protocol(Protocol::HttpBinary)
        .with_endpoint(endpoint)
        .with_http_client(http_client)
        .build()
        .context("build OTLP/HTTP span exporter")?;

    let resource = service_resource(&cfg.service_name);

    let provider = SdkTracerProvider::builder()
        .with_resource(resource)
        .with_sampler(sampler)
        .with_batch_exporter(exporter)
        .build();

    global::set_tracer_provider(provider.clone());
    Ok(Some(provider))
}

fn build_env_filter(default_directive: &str) -> EnvFilter {
    EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_directive))
}

/// Builds the configured `tracing` subscriber (with JSONL logging to `stdout` +
/// optional daily rolling file in `LOG_DIR`, top-level `trace_id`/`span_id`
/// correlation, and optional OTLP trace + structured log export) without
/// installing it globally.
pub fn build_tracing_subscriber(
    obs_cfg: &ObservabilityConfig,
    log_cfg: &LoggingConfig,
) -> anyhow::Result<(Box<dyn tracing::Subscriber + Send + Sync>, TracerGuard)> {
    let default_directive = log_cfg.tracing_filter_directive()?;
    let fmt_filter = build_env_filter(&default_directive);

    let tracer_provider = build_tracer_provider(obs_cfg)?;
    let logger_provider = build_logger_provider(obs_cfg)?;

    let otel_trace_layer = tracer_provider.as_ref().map(|p| {
        let tracer = p.tracer(obs_cfg.service_name.clone());
        tracing_opentelemetry::layer()
            .with_tracer(tracer)
            .with_filter(LevelFilter::INFO)
    });

    let otel_logs_layer = logger_provider
        .as_ref()
        .map(|p| otel_log_layer(p).with_filter(build_env_filter(&default_directive)));

    let fmt_layer = if let Some(log_dir) = log_cfg.log_dir() {
        let daily_writer = DailyFileWriter::new(log_dir, "smiths")
            .with_context(|| format!("initialize daily file logger in {log_dir}"))?;
        otel_json_fmt_layer()
            .with_writer(StdoutAndDailyFile::new(daily_writer))
            .with_filter(fmt_filter)
            .boxed()
    } else {
        otel_json_fmt_layer().with_filter(fmt_filter).boxed()
    };

    let subscriber = Registry::default()
        .with(otel_trace_layer)
        .with(otel_logs_layer)
        .with(fmt_layer);
    Ok((
        Box::new(subscriber),
        TracerGuard::from_providers(tracer_provider, logger_provider),
    ))
}

/// Initializes the global `tracing` subscriber with JSONL logging (`stdout` + optional
/// daily rolling file in `LOG_DIR`), top-level `trace_id`/`span_id` log correlation,
/// and optional OTLP trace export.
pub fn init_tracing(
    obs_cfg: &ObservabilityConfig,
    log_cfg: &LoggingConfig,
) -> anyhow::Result<TracerGuard> {
    let (subscriber, guard) = build_tracing_subscriber(obs_cfg, log_cfg)?;
    subscriber
        .try_init()
        .context("install global tracing subscriber")?;
    Ok(guard)
}
