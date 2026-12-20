use axum::extract::Request;
use axum::middleware::Next;
use axum::response::Response;
use opentelemetry::trace::Status;
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::observability::extract_http_headers;

/// Axum middleware that extracts W3C Trace Context (`traceparent`/`tracestate`),
/// skips health/readiness probes (`/healthz`, `/readyz`), creates an OpenTelemetry
/// `SERVER` span with semantic HTTP attributes + `forge.request_id`, and marks
/// `5xx` responses as errors.
pub async fn trace_http_request(req: Request, next: Next) -> Response {
    let path = req.uri().path().to_string();
    if is_excluded_probe_path(&path) {
        return next.run(req).await;
    }

    let method = req.method().as_str().to_string();
    let request_id = req
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let parent_cx = extract_http_headers(req.headers());
    let span_name = format!("{method} {path}");

    let span = tracing::info_span!(
        "http.server.request",
        otel.name = %span_name,
        otel.kind = "server",
        http.request.method = %method,
        url.path = %path,
        http.response.status_code = tracing::field::Empty,
        forge.request_id = %request_id,
        otel.status_code = tracing::field::Empty,
    );
    let _ = span.set_parent(parent_cx);

    let response = next.run(req).instrument(span.clone()).await;

    let status = response.status();
    span.record("http.response.status_code", i64::from(status.as_u16()));
    if status.is_server_error() {
        span.record("otel.status_code", "ERROR");
        span.set_status(Status::error(
            status
                .canonical_reason()
                .unwrap_or("internal server error")
                .to_string(),
        ));
    }

    response
}

fn is_excluded_probe_path(path: &str) -> bool {
    matches!(path, "/healthz" | "/readyz")
}
