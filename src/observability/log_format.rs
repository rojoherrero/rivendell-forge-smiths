use std::fmt;

use tracing::{Event, Subscriber};
use tracing_subscriber::fmt::format::{
    Format, FormatEvent, FormatFields, Json, JsonFields, Writer,
};
use tracing_subscriber::fmt::FmtContext;
use tracing_subscriber::registry::LookupSpan;

use super::propagation::current_trace_and_span_ids;

/// JSONL event formatter that preserves `tracing_subscriber::fmt::format::Json`
/// output and injects top-level `"trace_id"` (32-char lowercase hex) and
/// `"span_id"` (16-char lowercase hex) whenever an active valid OpenTelemetry
/// span exists. Omits both fields when tracing is inactive or no-op.
pub struct OtelJsonFormat {
    inner: Format<Json>,
}

impl Default for OtelJsonFormat {
    fn default() -> Self {
        Self {
            inner: Format::default().json(),
        }
    }
}

/// Builds a `tracing_subscriber::fmt::Layer` configured with [`JsonFields`] and
/// [`OtelJsonFormat`] so span fields and events serialize consistently as JSONL.
pub fn otel_json_fmt_layer<S>() -> tracing_subscriber::fmt::Layer<S, JsonFields, OtelJsonFormat>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    tracing_subscriber::fmt::layer()
        .fmt_fields(JsonFields::new())
        .event_format(OtelJsonFormat::default())
}

impl<S, N> FormatEvent<S, N> for OtelJsonFormat
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let mut buf = String::with_capacity(256);
        self.inner.format_event(ctx, Writer::new(&mut buf), event)?;

        if let Some((trace_id, span_id)) = current_trace_and_span_ids() {
            if let Some(prefix) = buf.trim_end().strip_suffix('}') {
                let sep = if prefix.trim_end().ends_with('{') {
                    ""
                } else {
                    ","
                };
                return writeln!(
                    writer,
                    "{prefix}{sep}\"trace_id\":\"{trace_id}\",\"span_id\":\"{span_id}\"}}"
                );
            }
        }

        writer.write_str(&buf)
    }
}
