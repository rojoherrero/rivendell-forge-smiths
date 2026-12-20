use anyhow::Context;
use opentelemetry::trace::TraceContextExt;
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_otlp::{LogExporter, Protocol, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::logs::SdkLoggerProvider;
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::Layer;

use crate::config::ObservabilityConfig;

use super::tracer::{service_resource, ReqwestOtlpHttpClient, OTLP_HTTP_TIMEOUT};

/// Normalizes an OTLP base URL (e.g. `http://aspire-dashboard:18890` or
/// `http://aspire-dashboard:18890/`) into the standard OTLP/HTTP log signal
/// endpoint (`<base>/v1/logs`).
pub fn logs_endpoint(base_endpoint: &str) -> String {
    let trimmed = base_endpoint.trim().trim_end_matches('/');
    if trimmed.ends_with("/v1/logs") {
        trimmed.to_string()
    } else {
        format!("{trimmed}/v1/logs")
    }
}

/// Builds an OTLP/HTTP Protobuf [`SdkLoggerProvider`] targeting `<otlp_endpoint>/v1/logs`
/// when `observability.otlp_endpoint` is non-empty.
/// Returns `Ok(None)` in silent no-op mode when `otlp_endpoint` is empty.
pub fn build_logger_provider(
    cfg: &ObservabilityConfig,
) -> anyhow::Result<Option<SdkLoggerProvider>> {
    let Some(base_endpoint) = cfg.otlp_endpoint() else {
        return Ok(None);
    };

    let http_client = ReqwestOtlpHttpClient::new(OTLP_HTTP_TIMEOUT)?;
    let endpoint = logs_endpoint(base_endpoint);

    let exporter = LogExporter::builder()
        .with_http()
        .with_protocol(Protocol::HttpBinary)
        .with_endpoint(endpoint)
        .with_http_client(http_client)
        .build()
        .context("build OTLP/HTTP log exporter")?;

    let provider = SdkLoggerProvider::builder()
        .with_resource(service_resource(&cfg.service_name))
        .with_batch_exporter(exporter)
        .build();

    Ok(Some(provider))
}

/// Bridges `tracing` events to an OpenTelemetry [`SdkLoggerProvider`] while attaching
/// the active `tracing-opentelemetry` span context so exported OTLP log records carry
/// matching `trace_id` and `span_id` for Trace <-> Log correlation.
pub(crate) fn otel_log_layer<S>(provider: &SdkLoggerProvider) -> impl Layer<S>
where
    S: tracing::Subscriber + for<'a> LookupSpan<'a>,
{
    TraceCorrelatedOtelLogLayer {
        inner: OpenTelemetryTracingBridge::new(provider),
    }
}

struct TraceCorrelatedOtelLogLayer<L> {
    inner: L,
}

impl<S, L> Layer<S> for TraceCorrelatedOtelLogLayer<L>
where
    S: tracing::Subscriber + for<'a> LookupSpan<'a>,
    L: Layer<S>,
{
    fn on_event(&self, event: &tracing::Event<'_>, ctx: tracing_subscriber::layer::Context<'_, S>) {
        if is_internal_telemetry_target(event.metadata().target()) {
            return;
        }

        let otel_cx = tracing::Span::current().context();
        if otel_cx.span().span_context().is_valid() {
            let _guard = otel_cx.attach();
            self.inner.on_event(event, ctx);
        } else {
            self.inner.on_event(event, ctx);
        }
    }
}

/// Prevents recursive export feedback loops from OTel SDK / HTTP transport internals.
pub(crate) fn is_internal_telemetry_target(target: &str) -> bool {
    target.starts_with("opentelemetry")
        || target.starts_with("hyper")
        || target.starts_with("reqwest")
        || target.starts_with("h2")
}
