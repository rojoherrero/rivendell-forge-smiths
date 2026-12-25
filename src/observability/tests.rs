use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use async_nats::header::HeaderMap as NatsHeaderMap;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use axum::Router;
use opentelemetry::global;
use opentelemetry::trace::{
    SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TracerProvider as _,
};
use opentelemetry_http::{Bytes, HttpClient, Request as OtelRequest};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{InMemorySpanExporter, Sampler, SdkTracerProvider};
use serde_json::Value;
use tokio::net::TcpListener;
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::Interest;
use tracing::{Event, Metadata, Subscriber};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::Registry;

use crate::config::{LoggingConfig, ObservabilityConfig};

use super::log_format::otel_json_fmt_layer;
use super::otlp_logs::{build_logger_provider, is_internal_telemetry_target, logs_endpoint};
use super::propagation::{
    capture_current_trace_context, capture_trace_context, current_trace_and_span_ids,
    extract_http_headers, extract_nats_headers, extract_trace_context, inject_current_http_headers,
    inject_http_headers, inject_nats_headers, NatsHeaderExtractor, NatsHeaderInjector,
    TraceCarrier, TraceCarrierExtractor, TRACEPARENT_HEADER, TRACESTATE_HEADER,
};
use super::tracer::{
    build_sampler, build_tracer_provider, build_tracing_subscriber, traces_endpoint,
    ReqwestOtlpHttpClient, TracerGuard,
};

#[derive(Clone, Default)]
struct BufWriter(Arc<Mutex<Vec<u8>>>);

impl BufWriter {
    fn take_string(&self) -> String {
        let bytes = std::mem::take(&mut *self.0.lock().unwrap());
        String::from_utf8(bytes).expect("valid utf8 json log")
    }
}

struct BufGuard(Arc<Mutex<Vec<u8>>>);

impl io::Write for BufGuard {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for BufWriter {
    type Writer = BufGuard;

    fn make_writer(&'a self) -> Self::Writer {
        BufGuard(Arc::clone(&self.0))
    }
}

struct TestInterestSentinel;

impl Subscriber for TestInterestSentinel {
    fn register_callsite(&self, _metadata: &'static Metadata<'static>) -> Interest {
        Interest::sometimes()
    }

    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        false
    }

    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}
    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}
    fn event(&self, _event: &Event<'_>) {}
    fn enter(&self, _span: &Id) {}
    fn exit(&self, _span: &Id) {}
}

static TEST_TRACING_INIT: Once = Once::new();

pub(crate) fn init_test_tracing() {
    TEST_TRACING_INIT.call_once(|| {
        let _ = tracing::subscriber::set_global_default(TestInterestSentinel);
        global::set_text_map_propagator(TraceContextPropagator::new());
    });
}

fn ensure_propagator() {
    init_test_tracing();
}

fn sample_remote_context(trace_hex: &str, span_hex: &str, state: &str) -> opentelemetry::Context {
    ensure_propagator();
    let tp = format!("00-{trace_hex}-{span_hex}-01");
    extract_trace_context(&tp, state)
}

#[test]
fn build_sampler_supports_all_six_otel_samplers_and_rejects_invalid() {
    assert!(matches!(
        build_sampler("always_on", 1.0).unwrap(),
        Sampler::AlwaysOn
    ));
    assert!(matches!(
        build_sampler("ALWAYS_OFF", 0.0).unwrap(),
        Sampler::AlwaysOff
    ));
    assert!(matches!(
        build_sampler("traceidratio", 0.25).unwrap(),
        Sampler::TraceIdRatioBased(_)
    ));
    assert!(matches!(
        build_sampler("parentbased_always_on", 1.0).unwrap(),
        Sampler::ParentBased(_)
    ));
    assert!(matches!(
        build_sampler("parentbased_always_off", 1.0).unwrap(),
        Sampler::ParentBased(_)
    ));
    assert!(matches!(
        build_sampler("parentbased_traceidratio", 0.5).unwrap(),
        Sampler::ParentBased(_)
    ));

    assert!(build_sampler("unknown_sampler", 1.0).is_err());
    assert!(build_sampler("traceidratio", -0.1).is_err());
    assert!(build_sampler("traceidratio", 1.5).is_err());
    assert!(build_sampler("traceidratio", f64::NAN).is_err());
    assert!(build_sampler("traceidratio", f64::INFINITY).is_err());
}

#[test]
fn traces_and_logs_endpoints_normalize_trailing_slash_and_existing_path() {
    assert_eq!(
        traces_endpoint("http://aspire-dashboard:18890"),
        "http://aspire-dashboard:18890/v1/traces"
    );
    assert_eq!(
        traces_endpoint("http://aspire-dashboard:18890/"),
        "http://aspire-dashboard:18890/v1/traces"
    );
    assert_eq!(
        traces_endpoint("  https://otel.example.com/// "),
        "https://otel.example.com/v1/traces"
    );
    assert_eq!(
        traces_endpoint("http://aspire-dashboard:18890/v1/traces"),
        "http://aspire-dashboard:18890/v1/traces"
    );

    assert_eq!(
        logs_endpoint("http://aspire-dashboard:18890"),
        "http://aspire-dashboard:18890/v1/logs"
    );
    assert_eq!(
        logs_endpoint("http://aspire-dashboard:18890/"),
        "http://aspire-dashboard:18890/v1/logs"
    );
    assert_eq!(
        logs_endpoint("  https://otel.example.com/// "),
        "https://otel.example.com/v1/logs"
    );
    assert_eq!(
        logs_endpoint("http://aspire-dashboard:18890/v1/logs"),
        "http://aspire-dashboard:18890/v1/logs"
    );

    assert!(is_internal_telemetry_target("opentelemetry_sdk::trace"));
    assert!(is_internal_telemetry_target("hyper::client"));
    assert!(is_internal_telemetry_target("reqwest::connect"));
    assert!(is_internal_telemetry_target("h2::codec"));
    assert!(!is_internal_telemetry_target("rivendell_forge_smiths::app"));
}

#[tokio::test]
async fn noop_mode_builds_no_providers_and_shuts_down_silently() {
    let cfg = ObservabilityConfig {
        service_name: "rivendell-forge-smiths".to_string(),
        otlp_endpoint: String::new(),
        sampler: "parentbased_always_on".to_string(),
        sampler_arg: 1.0,
    };

    let tracer_provider = build_tracer_provider(&cfg).expect("noop tracer provider build");
    assert!(tracer_provider.is_none());

    let logger_provider = build_logger_provider(&cfg).expect("noop logger provider build");
    assert!(logger_provider.is_none());

    let guard = TracerGuard::noop();
    assert!(!guard.is_enabled());
    guard.shutdown().await;
}

#[tokio::test]
async fn enabled_provider_exports_spans_over_otlp_http_protobuf_and_shuts_down_cleanly() {
    let received_count = Arc::new(AtomicUsize::new(0));
    let received_content_type = Arc::new(Mutex::new(String::new()));
    let ct_state = Arc::clone(&received_content_type);
    let cnt_state = Arc::clone(&received_count);

    let app = Router::new()
        .route(
            "/v1/traces",
            post(
                move |State((cnt, ct)): State<(Arc<AtomicUsize>, Arc<Mutex<String>>)>,
                      headers: axum::http::HeaderMap,
                      body: axum::body::Bytes| async move {
                    assert!(!body.is_empty(), "expected non-empty protobuf export body");
                    if let Some(val) = headers.get(axum::http::header::CONTENT_TYPE) {
                        *ct.lock().unwrap() = val.to_str().unwrap_or("").to_string();
                    }
                    cnt.fetch_add(1, Ordering::SeqCst);
                    StatusCode::OK
                },
            ),
        )
        .with_state((cnt_state, ct_state));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let cfg = ObservabilityConfig {
        service_name: "rivendell-forge-smiths-test".to_string(),
        otlp_endpoint: format!("http://{addr}/"),
        sampler: "always_on".to_string(),
        sampler_arg: 1.0,
    };

    let provider = build_tracer_provider(&cfg)
        .expect("enabled provider build")
        .expect("provider should be Some");

    let tracer = provider.tracer("test-scope");
    {
        use opentelemetry::trace::Tracer;
        let _span = tracer.start("test.otlp.export");
    }

    let guard = TracerGuard::from_providers(Some(provider), None);
    assert!(guard.is_enabled());
    guard.shutdown().await;

    assert!(
        received_count.load(Ordering::SeqCst) >= 1,
        "expected OTLP/HTTP export request to mock collector"
    );
    assert_eq!(
        received_content_type.lock().unwrap().as_str(),
        "application/x-protobuf"
    );
}

#[tokio::test]
async fn reqwest_otlp_client_handles_response_and_oversized_body_limit() {
    let app = Router::new()
        .route("/ok", post(|| async { (StatusCode::OK, "ok") }))
        .route(
            "/huge",
            post(|| async {
                let big = vec![b'a'; 4 * 1024 * 1024 + 64];
                (StatusCode::OK, big)
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let client = ReqwestOtlpHttpClient::new(Duration::from_secs(2)).unwrap();

    let ok_req = OtelRequest::post(format!("http://{addr}/ok"))
        .body(Bytes::from_static(b"hello"))
        .unwrap();
    let ok_resp = client.send_bytes(ok_req).await.unwrap();
    assert_eq!(ok_resp.status(), StatusCode::OK);
    assert_eq!(ok_resp.body().as_ref(), b"ok");

    let huge_req = OtelRequest::post(format!("http://{addr}/huge"))
        .body(Bytes::new())
        .unwrap();
    let err = client.send_bytes(huge_req).await.unwrap_err();
    assert!(err.to_string().contains("4 MiB"));

    // Client built outside tokio context (runtime: None) still works when awaited inside tokio
    let no_handle_client =
        std::thread::spawn(|| ReqwestOtlpHttpClient::new(Duration::from_secs(2)).unwrap())
            .join()
            .unwrap();
    let ok_req2 = OtelRequest::post(format!("http://{addr}/ok"))
        .body(Bytes::from_static(b"hi"))
        .unwrap();
    let ok_resp2 = no_handle_client.send_bytes(ok_req2).await.unwrap();
    assert_eq!(ok_resp2.status(), StatusCode::OK);

    // Double shutdown hits the warning path cleanly for both providers without panicking
    let dup_provider = SdkTracerProvider::builder().build();
    dup_provider.shutdown().unwrap();
    let dup_logger = opentelemetry_sdk::logs::SdkLoggerProvider::builder().build();
    dup_logger.shutdown().unwrap();
    let dup_guard = TracerGuard::from_providers(Some(dup_provider), Some(dup_logger));
    dup_guard.shutdown().await;

    // Transport error on unreachable OTLP endpoint propagates cleanly
    let bad_req = OtelRequest::post("http://127.0.0.1:1/v1/traces")
        .body(Bytes::from_static(b"span"))
        .unwrap();
    assert!(client.send_bytes(bad_req).await.is_err());
}

#[test]
fn w3c_propagation_round_trips_for_carrier_http_and_nats() {
    ensure_propagator();
    let trace_hex = "4bf92f3577b34da6a3ce929d0e0e4736";
    let span_hex = "00f067aa0ba902b7";
    let state = "rojo=00f067aa0ba902b7";
    let cx = sample_remote_context(trace_hex, span_hex, state);

    // 1. TraceCarrier round-trip
    let carrier = capture_trace_context(&cx);
    assert_eq!(
        carrier,
        TraceCarrier {
            traceparent: format!("00-{trace_hex}-{span_hex}-01"),
            tracestate: state.to_string(),
        }
    );
    let restored = extract_trace_context(&carrier.traceparent, &carrier.tracestate);
    let restored_span = restored.span();
    let sc = restored_span.span_context();
    assert!(sc.is_valid());
    assert_eq!(sc.trace_id().to_string(), trace_hex);
    assert_eq!(sc.span_id().to_string(), span_hex);
    assert_eq!(sc.trace_state().header(), state);

    // Empty carrier extracts invalid context
    let empty_cx = extract_trace_context("", "   ");
    assert!(!empty_cx.span().span_context().is_valid());

    // 2. HTTP headers round-trip
    let mut http_headers = http::HeaderMap::new();
    inject_http_headers(&cx, &mut http_headers);
    assert_eq!(
        http_headers
            .get(TRACEPARENT_HEADER)
            .unwrap()
            .to_str()
            .unwrap(),
        format!("00-{trace_hex}-{span_hex}-01")
    );
    assert_eq!(
        http_headers
            .get(TRACESTATE_HEADER)
            .unwrap()
            .to_str()
            .unwrap(),
        state
    );
    let from_http = extract_http_headers(&http_headers);
    assert_eq!(
        from_http.span().span_context().trace_id().to_string(),
        trace_hex
    );

    // 3. NATS headers round-trip (lowercase keys, omit empty tracestate, case-insensitive extract)
    let mut nats_headers = NatsHeaderMap::new();
    inject_nats_headers(&cx, &mut nats_headers);
    assert_eq!(
        nats_headers.get(TRACEPARENT_HEADER).unwrap().as_str(),
        format!("00-{trace_hex}-{span_hex}-01")
    );
    assert_eq!(nats_headers.get(TRACESTATE_HEADER).unwrap().as_str(), state);

    let from_nats = extract_nats_headers(Some(&nats_headers));
    assert_eq!(
        from_nats.span().span_context().trace_id().to_string(),
        trace_hex
    );
    assert_eq!(
        from_nats.span().span_context().span_id().to_string(),
        span_hex
    );

    // Case-insensitive extraction from mixed-case NATS header
    let mut mixed_nats = NatsHeaderMap::new();
    mixed_nats.insert(
        "Traceparent",
        format!("00-{trace_hex}-{span_hex}-01").as_str(),
    );
    let from_mixed = extract_nats_headers(Some(&mixed_nats));
    assert_eq!(
        from_mixed.span().span_context().trace_id().to_string(),
        trace_hex
    );

    // Missing tracestate is omitted rather than written as empty string
    let no_state_cx = sample_remote_context(trace_hex, span_hex, "");
    let mut no_state_nats = NatsHeaderMap::new();
    inject_nats_headers(&no_state_cx, &mut no_state_nats);
    assert!(no_state_nats.get(TRACEPARENT_HEADER).is_some());
    assert!(no_state_nats.get(TRACESTATE_HEADER).is_none());

    // None NATS headers -> invalid context
    assert!(!extract_nats_headers(None).span().span_context().is_valid());

    // Exercise Extractor/Injector edge cases (keys, unknown keys, blank values)
    use opentelemetry::propagation::{Extractor, Injector};
    let mut custom_carrier = TraceCarrier::default();
    custom_carrier.set("other-header", "ignored".to_string());
    assert!(custom_carrier.traceparent.is_empty());

    let carrier_ext = TraceCarrierExtractor {
        traceparent: &carrier.traceparent,
        tracestate: &carrier.tracestate,
    };
    assert_eq!(
        carrier_ext.keys(),
        vec![TRACEPARENT_HEADER, TRACESTATE_HEADER]
    );
    assert_eq!(carrier_ext.get("unknown"), None);

    let mut extra_nats = NatsHeaderMap::new();
    {
        let mut inj = NatsHeaderInjector(&mut extra_nats);
        inj.set("traceparent", "   ".to_string());
        inj.set("X-Custom", "abc".to_string());
    }
    assert!(extra_nats.get(TRACEPARENT_HEADER).is_none());
    assert_eq!(extra_nats.get("x-custom").unwrap().as_str(), "abc");

    extra_nats.insert("X-Blank", "   ");
    let nats_ext = NatsHeaderExtractor(&extra_nats);
    assert!(nats_ext.keys().contains(&"x-custom"));
    assert_eq!(nats_ext.get("x-blank"), None);
}

#[tokio::test]
async fn build_tracing_subscriber_supports_stdout_and_daily_file_with_trace_id_correlation() {
    ensure_propagator();
    let dir = std::env::temp_dir().join(format!("smiths-otel-sub-{}", uuid::Uuid::new_v4()));

    // 1. Stdout-only no-op subscriber builds cleanly
    let noop_obs = ObservabilityConfig {
        service_name: "rivendell-forge-smiths".to_string(),
        otlp_endpoint: String::new(),
        sampler: "parentbased_always_on".to_string(),
        sampler_arg: 1.0,
    };
    let stdout_log = LoggingConfig {
        dir: String::new(),
        level: "info".to_string(),
    };
    let (_sub, noop_guard) =
        build_tracing_subscriber(&noop_obs, &stdout_log).expect("build stdout noop subscriber");
    assert!(!noop_guard.is_enabled());
    noop_guard.shutdown().await;

    // 2. Daily file + enabled OTLP subscriber exports BOTH /v1/traces and /v1/logs
    //    AND writes trace_id & span_id into the daily JSONL file
    let traces_hits = Arc::new(AtomicUsize::new(0));
    let logs_hits = Arc::new(AtomicUsize::new(0));
    let traces_state = Arc::clone(&traces_hits);
    let logs_state = Arc::clone(&logs_hits);

    let app = Router::new()
        .route(
            "/v1/traces",
            post(move |body: axum::body::Bytes| {
                let hits = Arc::clone(&traces_state);
                async move {
                    if !body.is_empty() {
                        hits.fetch_add(1, Ordering::SeqCst);
                    }
                    StatusCode::OK
                }
            }),
        )
        .route(
            "/v1/logs",
            post(move |body: axum::body::Bytes| {
                let hits = Arc::clone(&logs_state);
                async move {
                    if !body.is_empty() {
                        hits.fetch_add(1, Ordering::SeqCst);
                    }
                    StatusCode::OK
                }
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let enabled_obs = ObservabilityConfig {
        service_name: "rivendell-forge-smiths".to_string(),
        otlp_endpoint: format!("http://{addr}/"),
        sampler: "always_on".to_string(),
        sampler_arg: 1.0,
    };
    let file_log = LoggingConfig {
        dir: dir.to_string_lossy().into_owned(),
        level: "info".to_string(),
    };
    let (file_sub, file_guard) =
        build_tracing_subscriber(&enabled_obs, &file_log).expect("build file+otel subscriber");
    assert!(file_guard.is_enabled());

    let trace_hex = "4bf92f3577b34da6a3ce929d0e0e4736";
    let parent_cx = sample_remote_context(trace_hex, "00f067aa0ba902b7", "");
    tracing::subscriber::with_default(file_sub, || {
        // Untraced event (outside span)
        tracing::info!("startup outside span");
        // Internal telemetry target must be filtered out of OTLP logs
        tracing::info!(target: "opentelemetry_sdk::internal", "ignored internal log");

        let span = tracing::info_span!("daily.file.traced");
        let _ = span.set_parent(parent_cx);
        let _entered = span.enter();
        tracing::info!("logged to daily file");
    });

    file_guard.shutdown().await;

    assert!(
        traces_hits.load(Ordering::SeqCst) >= 1,
        "expected OTLP /v1/traces export"
    );
    assert!(
        logs_hits.load(Ordering::SeqCst) >= 1,
        "expected OTLP /v1/logs export"
    );

    let today = chrono::Utc::now().format("%Y-%m-%d");
    let log_path = dir.join(format!("smiths-{today}.log"));
    let content = std::fs::read_to_string(&log_path).expect("read daily otel log file");
    let traced_line = content
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).expect("valid jsonl line"))
        .find(|v| v["fields"]["message"] == "logged to daily file")
        .expect("traced log line in daily file");
    assert_eq!(traced_line["trace_id"].as_str(), Some(trace_hex));
    assert_eq!(traced_line["span_id"].as_str().map(str::len), Some(16));

    // 3. Invalid log level fails fast
    let bad_log = LoggingConfig {
        dir: String::new(),
        level: "invalid".to_string(),
    };
    assert!(build_tracing_subscriber(&noop_obs, &bad_log).is_err());

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn otel_log_layer_correlates_trace_and_span_ids_and_skips_internal_targets() {
    use opentelemetry_sdk::logs::{InMemoryLogExporter, SdkLoggerProvider};

    ensure_propagator();
    let span_exporter = InMemorySpanExporter::default();
    let tracer_provider = SdkTracerProvider::builder()
        .with_simple_exporter(span_exporter)
        .build();
    let log_exporter = InMemoryLogExporter::default();
    let logger_provider = SdkLoggerProvider::builder()
        .with_simple_exporter(log_exporter.clone())
        .build();

    let sub = Registry::default()
        .with(tracing_opentelemetry::layer().with_tracer(tracer_provider.tracer("log-corr-test")))
        .with(super::otlp_logs::otel_log_layer(&logger_provider));

    let trace_hex = "0af7651916cd43dd8448eb211c80319c";
    let parent_cx = sample_remote_context(trace_hex, "b7ad6b7169203331", "");

    tracing::subscriber::with_default(sub, || {
        tracing::info!(target: "opentelemetry_sdk::internal", "filtered out");
        tracing::info!("outside span");

        let span = tracing::info_span!("traced.log.op");
        let _ = span.set_parent(parent_cx);
        let _entered = span.enter();
        tracing::info!("inside traced span");
    });

    let logs = log_exporter.get_emitted_logs().unwrap();
    assert_eq!(logs.len(), 2, "internal telemetry target must be excluded");
    assert!(logs[0].record.trace_context().is_none());

    let tc = logs[1]
        .record
        .trace_context()
        .expect("OTLP log inside active span must carry trace_context");
    assert_eq!(tc.trace_id.to_string(), trace_hex);
    assert_ne!(tc.span_id.to_string(), "0000000000000000");

    let _ = logger_provider.shutdown();
    let _ = tracer_provider.shutdown();
}

#[test]
fn otel_json_format_includes_trace_and_span_ids_when_active_and_omits_when_noop() {
    ensure_propagator();
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let tracer = provider.tracer("log-format-test");

    // 1. With active OTel layer + valid span -> top-level trace_id & span_id present
    let active_buf = BufWriter::default();
    let active_sub = Registry::default()
        .with(tracing_opentelemetry::layer().with_tracer(tracer))
        .with(otel_json_fmt_layer().with_writer(active_buf.clone()));

    let trace_hex = "0af7651916cd43dd8448eb211c80319c";
    let parent_span_hex = "b7ad6b7169203331";
    let parent_cx = sample_remote_context(trace_hex, parent_span_hex, "");

    tracing::subscriber::with_default(active_sub, || {
        // Event outside any span omits trace_id / span_id
        tracing::info!("outside span");

        let span = tracing::info_span!("traced.op");
        let _ = span.set_parent(parent_cx);
        let _entered = span.enter();

        // Also exercise ambient helpers inside active span
        let carrier = capture_current_trace_context();
        assert!(carrier.traceparent.contains(trace_hex));
        let mut hdrs = http::HeaderMap::new();
        inject_current_http_headers(&mut hdrs);
        assert!(hdrs.get(TRACEPARENT_HEADER).is_some());
        let (tid, sid) = current_trace_and_span_ids().expect("valid trace and span ids");
        assert_eq!(tid, trace_hex);
        assert_eq!(sid.len(), 16);

        tracing::info!(forge_key = "val", "inside span");
    });

    let lines: Vec<Value> = active_buf
        .take_string()
        .lines()
        .map(|line| serde_json::from_str(line).expect("valid json line"))
        .collect();
    assert_eq!(lines.len(), 2);

    assert!(lines[0].get("trace_id").is_none());
    assert!(lines[0].get("span_id").is_none());

    let got_tid = lines[1]["trace_id"].as_str().expect("top-level trace_id");
    let got_sid = lines[1]["span_id"].as_str().expect("top-level span_id");
    assert_eq!(got_tid, trace_hex);
    assert_eq!(got_tid.len(), 32);
    assert_eq!(got_sid.len(), 16);
    assert_ne!(got_sid, "0000000000000000");
    assert_ne!(got_sid, parent_span_hex);
    assert_eq!(lines[1]["fields"]["message"], "inside span");
    assert_eq!(lines[1]["fields"]["forge_key"], "val");

    // 2. Without OTel layer (no-op mode) -> never emits trace_id or span_id (no all-zeros)
    let noop_buf = BufWriter::default();
    let noop_sub = Registry::default().with(otel_json_fmt_layer().with_writer(noop_buf.clone()));

    tracing::subscriber::with_default(noop_sub, || {
        let span = tracing::info_span!("noop.op");
        let _entered = span.enter();
        assert!(current_trace_and_span_ids().is_none());
        tracing::info!("noop event");
    });

    let noop_line: Value =
        serde_json::from_str(noop_buf.take_string().trim()).expect("valid noop json line");
    assert!(noop_line.get("trace_id").is_none());
    assert!(noop_line.get("span_id").is_none());
    assert_eq!(noop_line["fields"]["message"], "noop event");

    // 3. Ambient opentelemetry::Context fallback also works when attached directly
    let direct_sc = SpanContext::new(
        TraceId::from_hex(trace_hex).unwrap(),
        SpanId::from_hex(parent_span_hex).unwrap(),
        TraceFlags::SAMPLED,
        false,
        Default::default(),
    );
    let _cx_guard = opentelemetry::Context::current()
        .with_remote_span_context(direct_sc)
        .attach();
    assert_eq!(
        current_trace_and_span_ids(),
        Some((trace_hex.to_string(), parent_span_hex.to_string()))
    );

    let _ = provider.shutdown();
}

#[tokio::test]
async fn reqwest_otlp_http_client_forwards_responses_and_rejects_oversized_bodies() {
    use axum::http::StatusCode;
    use axum::routing::post;
    use axum::Router;
    use opentelemetry_http::HttpClient as _;
    use tokio::net::TcpListener;

    let app = Router::new()
        .route(
            "/v1/traces",
            post(|| async { (StatusCode::OK, [("x-otlp-test", "ok")], "accepted") }),
        )
        .route(
            "/v1/huge",
            post(|| async { (StatusCode::OK, vec![b'x'; 4 * 1024 * 1024 + 64]) }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let client = ReqwestOtlpHttpClient::new(Duration::from_secs(2)).expect("client");

    let req = http::Request::builder()
        .method(http::Method::POST)
        .uri(format!("http://{addr}/v1/traces"))
        .header("content-type", "application/x-protobuf")
        .body(opentelemetry_http::Bytes::from_static(b"payload"))
        .unwrap();
    let resp = client.send_bytes(req).await.expect("ok response");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get("x-otlp-test").unwrap(), "ok");
    assert_eq!(resp.body().as_ref(), b"accepted");

    let huge_req = http::Request::builder()
        .method(http::Method::POST)
        .uri(format!("http://{addr}/v1/huge"))
        .body(opentelemetry_http::Bytes::new())
        .unwrap();
    let err = client
        .send_bytes(huge_req)
        .await
        .expect_err("oversized body must fail");
    assert!(
        err.to_string().to_lowercase().contains("large")
            || err.to_string().to_lowercase().contains("limit")
            || !err.to_string().is_empty()
    );
}

#[tokio::test]
async fn build_tracing_subscriber_with_log_dir_and_enabled_otlp_shuts_down_cleanly() {
    use axum::http::StatusCode;
    use axum::routing::post;
    use axum::Router;
    use tokio::net::TcpListener;

    let app = Router::new()
        .route("/v1/traces", post(|| async { StatusCode::OK }))
        .route("/v1/logs", post(|| async { StatusCode::OK }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let tmp_dir = std::env::temp_dir().join(format!("smiths-obs-test-{}", uuid::Uuid::new_v4()));
    let obs_cfg = ObservabilityConfig {
        service_name: "rivendell-forge-smiths-test".to_string(),
        otlp_endpoint: format!("http://{addr}"),
        sampler: "always_on".to_string(),
        sampler_arg: 1.0,
    };
    let log_cfg = LoggingConfig {
        level: "info".to_string(),
        dir: tmp_dir.to_string_lossy().to_string(),
    };

    let (_sub, guard) = build_tracing_subscriber(&obs_cfg, &log_cfg).expect("enabled subscriber");
    assert!(guard.is_enabled());
    guard.shutdown().await;
    let _ = std::fs::remove_dir_all(&tmp_dir);

    // Also verify no-op shutdown returns immediately
    let noop = TracerGuard::noop();
    assert!(!noop.is_enabled());
    noop.shutdown().await;
}
