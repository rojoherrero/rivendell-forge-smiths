# Work Log — `rivendell-forge-smiths`

Chronological record of completed slices, refactors, verification results, and metrics for the Smiths / Workforce Service (Rust).

---

## 2026-12-18 — Slice 4.4: Structural Refactoring, JWKS Hardening & Unit Test Coverage

### Summary of Changes
- **Coverage Tooling & Quality Gates (`Makefile`):** Installed native host `llvm-tools-preview` and `cargo-llvm-cov`, added `make coverage` (excluding `src/gen/`, `tests/`, `*/tests.rs`, and `test_fakes.rs`; emitting terminal table, `coverage/lcov.info`, and `coverage/index.html`), and added `coverage/` to `.gitignore` and `.containerignore`.
- **JWKS Hardening (`src/adapter/jwks/`):** Added rate-limited JWKS refresh-on-`ErrorKind::InvalidSignature` matching `rivendell-forge-materials` (handles `identity` key rotation under the same `kid`; swallows refresh errors/throttling to return `401 Unauthorized` without `503` DoS amplification).
- **SOLID / SRP & DIP Splits (zero wire-contract or DB-schema changes):**
  - `src/adapter/postgres/outbox.rs` (**544 LOC**) → directory module `outbox/{mod.rs (51), store.rs (112), relay.rs (178), tests.rs}` with deduplicated retry scheduling.
  - `src/adapter/postgres/uow.rs` (**367 LOC**) → renamed to **`unit_of_work.rs`** (267 LOC) + extracted pure **`mapping.rs`** (124 LOC) for row/specialty decoding and SQL filter building.
  - `src/adapter/nats/consumer.rs` (**439 LOC**) → directory module `consumer/{mod.rs (234), processor.rs (137), tests.rs}` with narrow **`IdentityEventHandler`** DIP trait and extracted `pull_consumer_config`, `extract_header`, and `sleep_or_shutdown` helpers; extracted pure stream/header builders in `dlq.rs` (103) and `publisher.rs` (86); moved `codec.rs` (232) tests to `adapter/nats/tests.rs`.
  - `src/adapter/http/` (`handlers.rs` **222 LOC**, `router.rs` **168 LOC**) → introduced narrow **`SmithUseCases`** DIP trait in `router.rs` (116), extracted `dto.rs` (107), kept `handlers.rs` thin (135), and moved tests to `http/tests.rs`.
  - `src/app/identity_sync.rs` (**423 LOC**) & `src/app/smith_service.rs` (**404 LOC**) → directory modules `identity_sync/{mod.rs (306), tests.rs}` and `smith_service/{mod.rs (231), tests.rs}` with flat per-event / patch / filter helpers.
  - `src/config.rs` (99 LOC) & `src/main.rs` (250 LOC) → extracted pure `Config::from_lookup` and `run_healthcheck_url` helpers; moved `logging.rs` (127 LOC) tests to `src/tests.rs`.
- **Unit Test Expansion:** Grew unit suite from **20 → 42 tests** (41 lib + 1 bin), including real in-process Axum `127.0.0.1:0` JWKS HTTP/rotation/failure tests, full Axum `oneshot` HTTP + error-mapping tests, NATS codec/consumer/header/stream-config tests, Postgres row/filter/outbox-relay tests, full `app` + `domain` + `config` + `logging` + `healthcheck` suites.
- **Docs Updated:** Refreshed `AGENTS.md`, `README.md`, and sibling `../rivendell-forge-docs/` (`specs/002-smiths-service.md`, `dev/roadmap.md`, `dev/slice-4-refactoring-plan.md`).

### Metrics & Verification
- **Max non-test, non-generated source file:** **544 LOC → 321 LOC** (`src/adapter/jwks/mod.rs`); all 32 source files strictly ≤ 350 LOC.
- **Unit test count:** **20 → 42** (+22 tests, all passing in ~0.15s).
- **Whole-repo pure production line coverage (`make coverage`):** **58.37% (incl. inline tests) → 80.44% (pure prod lines)** (75.19% regions, 75.50% functions).
- **Key module line coverage:**
  - `domain/model.rs`, `domain/events.rs`, `config.rs`: **100.00%**
  - `adapter/http/{auth,dto,error,handlers,router}.rs`: **100.00%** (all 5 files)
  - `adapter/nats/codec.rs`, `adapter/postgres/mapping.rs`: **100.00%**
  - `app/identity_sync/mod.rs`: **99.14%**
  - `adapter/jwks/mod.rs`: **97.79%**
  - `app/smith_service/mod.rs`: **97.24%**
  - `logging.rs`: **94.44%**
  - `adapter/postgres/outbox/relay.rs`: **82.35%**
  - `adapter/nats/consumer/processor.rs`: **80.22%**
- **Verification:** `make fmt` clean, `make lint` (`clippy --all-targets -- -D warnings`) clean, `make test` & `make coverage` green (`coverage/index.html` + `coverage/lcov.info`), `cargo test --test integration_test --no-run` clean, `make build-image` (`localhost/rivendell-forge-smiths:local`). *(Live Postgres/NATS `make test-integration` scheduled for isolated ephemeral execution in Slice 4.5.)*


---

## 2026-12-18 — Slice 4.5: Ephemeral Integration Test Stack

- Wired `make test-integration` in `Makefile` to run `cargo test -- --ignored --test-threads=1 --nocapture` via `../rivendell-forge-docs/infra/run-with-test-infra.sh` against the RAM-backed `tmpfs` test stack (`127.0.0.1:5433` Postgres + `127.0.0.1:4223` NATS JetStream).
- Verified both integration tests (`smiths_end_to_end_postgres_nats_and_http`, `smiths_poison_pill_and_max_deliver_route_to_dlq`) pass cleanly in `0.61s` with automatic teardown.

---

## 2026-12-19 — Slice 5.3: Externalized YAML Configuration & `*_FILE` Secrets

### Summary of Changes
- **Baseline YAML & Container (`config/default.yaml`, `Containerfile`, `Cargo.toml`):**
  - Added `serde_yaml_ng = "0.10"` and `url = "2"` to `Cargo.toml` / `Cargo.lock`.
  - Created checked-in non-secret `config/default.yaml` (`server`, `database`, `nats`, `outbox`, `auth`, `logging`), baked into `/etc/forge/default.yaml` in the distroless `Containerfile`.
- **Modular `src/config/` Package (SRP + DIP, all production files ≤ 186 LOC):**
  - `duration.rs` (81 LOC): Zero-dep Go-style duration parser (`ms`/`s`/`m`/`h`) and Serde deserializers.
  - `schema.rs` (186 LOC): Typed structs with `#[serde(deny_unknown_fields)]` (secret fields omitted from YAML), `LoggingConfig::tracing_filter_directive()`, and credential-redacting `Debug`/`Display`.
  - `overlay.rs` (143 LOC): Sparse `PartialConfig` structs (`#[serde(deny_unknown_fields)]`) for safe `CONFIG_FILE` layering.
  - `env.rs` (121 LOC): Layer-3 strict operational/secret env var overrides (standardized duration env vars `JWKS_CACHE_TTL`, `JWKS_MIN_REFRESH_INTERVAL`, `JWKS_HTTP_TIMEOUT`, `JWT_LEEWAY`, `NATS_NAK_DELAY`) and trimmed layer-4 `DATABASE_PASSWORD_FILE` reader.
  - `validate.rs` (168 LOC): Bounds/allowlist/URL validation and percent-encoded Postgres DSN assembly via `url::Url` (`DATABASE_URL` wins over `database.*` + `DATABASE_PASSWORD[_FILE]`, preserving `database.max_connections`).
  - `mod.rs` (155 LOC): Strict disk-only lookup (`/etc/forge/default.yaml` → `./config/default.yaml`), single-doc YAML decoding, and secret-free `load_healthcheck_port()`.
  - Split unit tests in `src/config/tests/{mod,loader,env,validate,schema}.rs` (54 total unit tests passing).
- **Adapter & Entrypoint Wiring:**
  - `src/adapter/postgres/mod.rs`: Wired `database.max_connections` into `connect_and_migrate`.
  - `src/adapter/jwks/`: Split into `cache.rs` (202 LOC, JWKS HTTP fetch & `RwLock<KeyCache>`) and `mod.rs` (197 LOC, `JwksVerifierConfig` + JWT claim verification) to wire `jwt_leeway` and `jwks_http_timeout` while keeping both files comfortably under ~205 LOC (+ custom leeway unit test).
  - `src/main.rs`: Wired secret-free `--healthcheck`, `RUST_LOG` fallback to `logging.level`/`LOG_LEVEL`, redacted startup config log, `database.max_connections`, `JwksVerifierConfig`, all 5 `OutboxRelayConfig` fields, and `server.shutdown_timeout` bounded background-task drain.
  - Updated `tests/integration_test.rs` (`Config::load()` with zero hardcoded fallback password) and `README.md`.

### Metrics & Verification
- **Formatting & lint:** `make fmt` (`cargo fmt --check`) and `make lint` (`cargo clippy --all-targets -- -D warnings`) clean.
- **Unit tests & coverage (`make coverage`):** 54 unit tests green; **82.32%** whole-repo pure production line coverage (up from 80.44%; `config/{env,overlay,schema}.rs` 100%, `config/{mod,validate}.rs` ~94.3%).
- **Integration tests (Vault-free):** `make test-integration` passed 2/2 in `0.60s` against ephemeral `infra/compose.test.yml`.
- **Container & OpenBao smoke test:** Built static musl + distroless `localhost/rivendell-forge-smiths:local`; booted via `../rivendell-forge-docs/infra/up.sh --reset smiths` with OpenBao + `identity`; verified `--healthcheck`, `/readyz`, redacted logs, initial JWKS fetch, `forge.identity.v1.created` consumption, authenticated `GET /v1/smiths` with `identity` steward JWT, and read-only `secrets_smiths`-only mount isolation.

---

## 2026-12-20 — Slice 6.3: OpenTelemetry Distributed Tracing & OTLP Structured Logs

### Summary of Changes
- **Configuration (`config/default.yaml`, `src/config/`):**
  - Added `observability:` block (`service_name: rivendell-forge-smiths`, `otlp_endpoint: ""`, `sampler: parentbased_always_on`, `sampler_arg: 1.0`) across `config/default.yaml`, `schema.rs`, `overlay.rs`, `env.rs` (`OTEL_SERVICE_NAME`, `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG`), `validate.rs`, and `src/config/tests/`.
- **Observability Module (`src/observability/`, `Cargo.toml`):**
  - Added `opentelemetry 0.33`, `opentelemetry_sdk 0.33`, `opentelemetry-otlp 0.33` (`http-proto`, `default-features = false`), `opentelemetry-http 0.33`, `opentelemetry-appender-tracing 0.33`, and `tracing-opentelemetry 0.34`. Implemented `opentelemetry_http::HttpClient` over existing pure-Rust `reqwest 0.12` (`rustls-tls` + `ring`) — zero OpenSSL, zero `aws-lc-sys`, zero `tonic` in the static `musl` dependency graph.
  - Added `tracer.rs` (299 LOC: sampler factory, `/v1/traces` normalization, silent no-op when disabled, `TracerGuard` graceful shutdown), `otlp_logs.rs` (104 LOC: `/v1/logs` OTLP/HTTP Protobuf exporter + `OpenTelemetryTracingBridge` with active span context attachment and internal-target recursion filter), `propagation.rs` (179 LOC: W3C carriers for outbox, `http::HeaderMap`, and `async_nats::HeaderMap`), `log_format.rs` (69 LOC: `OtelJsonFormat` adding top-level `trace_id`/`span_id` on active spans), and `tests.rs`.
- **Adapter Instrumentation & Wiring (Zero OTel Imports in `src/domain/` or `src/app/`):**
  - `src/adapter/http/{tracing_mw.rs,mod.rs,router.rs}`: Axum middleware extracting W3C headers, excluding `/healthz` & `/readyz`, recording HTTP attributes + `forge.request_id` + `5xx` error status.
  - `src/adapter/jwks/cache.rs`: Outbound JWKS `CLIENT` span + W3C `traceparent`/`tracestate` header injection.
  - `migrations/0003_outbox_trace_context.sql`, `src/adapter/postgres/{unit_of_work.rs,outbox/{mod,store,relay}.rs}`: Captured `traceparent`/`tracestate` on outbox enqueue and emitted `PRODUCER` spans (`<subject> publish`) in the relay.
  - `src/adapter/nats/{publisher.rs,consumer/{mod,processor}.rs}`: Injected lowercase W3C headers on publish alongside `Nats-Msg-Id`; extracted incoming headers (case-insensitive) and wrapped consumer processing in `child-of` `CONSUMER` spans (`<subject> process`).
  - `src/main.rs`: Wired `init_tracing` and bounded `tracer_guard.shutdown().await`.

### Metrics & Verification
- **Formatting, lint & unit tests:** `make fmt` clean; `make lint` (`clippy --all-targets -- -D warnings`) clean (0 warnings); `make test` **69/69** unit tests green.
- **Line coverage (`make coverage`):** **81.04%** pure production lines (`3668/4526` lines; 77.58% regions; 76.45% functions).
- **Max modified/new non-test file:** **299 LOC** (`src/observability/tracer.rs`, ≤ 350 LOC; zero OTel imports in `src/domain/` or `src/app/`; verified zero OpenSSL/`aws-lc`/`tonic` via `cargo tree`).
- **Integration (Vault-free & LGTM-free):** `make test-integration` passed **2/2** in `0.64s` against ephemeral `infra/compose.test.yml`.
- **Full-stack E2E (`infra/up.sh --observability` & default no-op):** Verified unified Tempo trace (`rivendell-forge-gateway` → `rivendell-forge-identity` → `rivendell-forge-smiths` `forge.identity.v1.created process` + `forge.smiths.v1.onboarded publish`), correlated Loki OTLP logs, matching `trace_id`/`span_id` in `infra/logs/smiths-2026-12-20.log`, `lgtm_data` persistence across restarts, and zero OTLP errors in default no-op mode.
