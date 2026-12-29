# Changelog — `rivendell-forge-smiths`

Reverse-chronological record of completed slices, refactors, verification results, and metrics for the Smiths / Workforce Service (Rust).

---

## 2026-12-29 — Slice 21 Wave 4: Local Host Run Target (`make run-local`) & Dev-Loop Docs

### Summary of Changes
- **Local Run Target (`Makefile`):** Added `LOCAL_DATABASE_PASSWORD ?= smiths_dev_pass` and phony target `run-local` executing `DATABASE_PASSWORD="$(LOCAL_DATABASE_PASSWORD)" cargo run` against local `config/default.yaml` defaults (`localhost:5432` Postgres, `nats://localhost:4222`, and `http://localhost:8081/.well-known/jwks.json`).
- **Local Dev-Loop Documentation (`README.md`):** Added a **Run Natively Against Shared Dependencies** guide under **Quick Start (Local)** covering `../rivendell-forge-docs/infra/up.sh --deps-only` + `make run-local`, and added `make run-local` to **Quality Gates & Commands**.

### Metrics & Verification
- `make -n run-local`: verified expanded command `DATABASE_PASSWORD="smiths_dev_pass" cargo run`.
- `make fmt` (`cargo fmt --check`) & `make lint` (`cargo clippy --all-targets -- -D warnings`): clean (0 diffs, 0 warnings).
- `make test`: **83/83** unit tests passing (`82 lib + 1 bin`, `2` integration tests ignored).

---

## 2026-12-27 — Slice 11 Wave 1: Mutation Testing (`cargo-mutants`) & Test Suite Hardening

### Summary of Changes
- **Mutation Testing Configuration (`.cargo/mutants.toml`):** Added `cargo-mutants 27.1.0` configuration scoped via `examine_globs` to 11 high-leverage domain, application, JWKS/JWT auth, NATS consumer processing, and config validation/parsing modules (`src/domain/{model,events,errors}.rs`, `src/app/{smith_service,identity_sync}/mod.rs`, `src/adapter/jwks/{mod,cache}.rs`, `src/adapter/http/auth.rs`, `src/adapter/nats/consumer/processor.rs`, `src/config/{validate,duration}.rs`), running unit tests via `additional_cargo_args = ["--lib"]` with zero `exclude_re` suppressions.
- **Quality Gates & Hygiene (`Makefile`, `.gitignore`, `.containerignore`, `README.md`):**
  - Added `make mutants` (enforcing ≥ 85% minimum score via `../rivendell-forge-docs/scripts/update-mutation-badge.sh`, failing immediately on timeouts/build errors, and updating the README mutation badge) and `make mutants-diff` (fast diff-scoped mutation check against `DIFF_BASE ?= HEAD`).
  - Added `mutants/` and `mutants.out/` to `.gitignore` and `.containerignore`.
  - Added `![Mutation]` shields.io badge beside `![Coverage]` and documented `make mutants` / `make mutants-diff` in `README.md`.
- **Timeout Elimination & Weak-Assertion Hardening:**
  - `src/config/duration.rs` (79 LOC): Replaced manual `idx += 1` `while` loops in `parse_duration` with idiomatic slice scanning (`take_while(...).count()` + `split_at`), eliminating both baseline infinite-loop (`+=` → `*=`) timeout mutants.
  - `src/adapter/jwks/tests.rs`: Closed a real security test gap in `live_jwks_filters_entries_and_handles_http_and_json_errors` by adding a wrong-curve (`X25519`) entry and explicitly asserting that filtered `kid`s (`rsa-1`, `wrong-crv`, `wrong-alg`, `bad-x`) are rejected (`401 Unauthorized`); added deterministic `Notify`-barrier concurrency test `fresh_cached_key_does_not_block_on_in_flight_unknown_kid_refresh` verifying the lock-free fast path in `JwksKeyStore::get_key` does not stall behind an in-flight unknown-`kid` refresh.
  - `src/config/tests/validate.rs`: Added exact-boundary validation test verifying `outbox.base_backoff == outbox.max_backoff` (`5s == 5s`) is accepted.
  - `src/adapter/nats/consumer/tests.rs`: Added `processor_preserves_header_correlation_id_over_payload_fallback` asserting exact OTel span attribute lists so non-empty NATS `X-Correlation-Id` / `Nats-Msg-Id` headers are never overwritten or duplicated by Protobuf payload fallbacks.

### Metrics & Verification
- **Mutation Testing (`make mutants`):**
  - Baseline: `196 caught`, `4 missed`, `2 timeout`, `42 unviable` (**97.0%**, failed gate due to 2 timeouts).
  - Final: **`188 caught`, `0 missed`, `0 timeout`, `42 unviable` — `100.0%`** (exit `0`, zero `exclude_re`, `README.md` badge updated to `100.0% brightgreen`).
- **Diff Mutation Smoke Test (`make mutants-diff`):** `3 caught`, `0 missed`, `0 timeout` (exit `0` in 27s).
- **Formatting, Lint, Unit Tests & Coverage:**
  - `make fmt` clean; `make lint` (`clippy --all-targets -- -D warnings`) clean (0 warnings).
  - `make test`: **83/83** unit tests passing (`82 lib + 1 bin`, +2 new unit tests).
  - `make coverage`: **87.08%** (`87.1%` badge) pure production line coverage (`3306` lines, `427` missed).
  - Modified production file LOC: `src/config/duration.rs` = **79 LOC** (≤ 350 LOC).

---

## 2026-12-25 — Slice 10 Wave 1: JWKS Hardening, Outbox Resilience, Uniform Error JSON & Hygiene

### Summary of Changes
- **H3 — `JwksKeyStore` Revoked-Key Rejection & Single-Flight Refresh (`src/adapter/jwks/cache.rs`, `tests.rs`):**
  - Added `refresh_lock: tokio::sync::Mutex<()>` and `last_attempt: Option<Instant>` on `KeyCache` with double-checked locking across `get_key`, `refresh`, and `try_refresh_after_signature_mismatch`.
  - Removed stale `.or(Some(key))` fallback after a **successful** TTL-expired refresh so revoked/rotated-out `kid`s return `Ok(None)` (`401 Unauthorized`); preserved cached-key fallback strictly on refresh errors with `min_refresh_interval` retry throttling.
  - Added 3 unit regression tests covering revoked-`kid` rejection, failed-refresh fallback & throttling, and concurrent unknown-`kid` / expired-TTL single-flight coalescing.
- **Outbox Relay Shutdown & Outage Short-Circuit (`src/adapter/postgres/outbox/relay.rs`, `tests.rs`):**
  - Added `process_batch_with_shutdown(&self, shutdown_rx: &watch::Receiver<bool>)` (keeping `process_batch()` as a thin helper) and checked `*shutdown_rx.borrow()` before each record in the batch loop so `SIGTERM` commits already-processed records and exits promptly.
  - Short-circuited remaining records in a batch (and stopped `drain` loop) on publish transport or timeout failure after calling `mark_failed`, preventing `batch_size * publish_timeout` stalls during NATS outages.
  - Added unit tests for mid-batch shutdown commit and transport/timeout batch short-circuit; updated OTel error-span test to exercise both transport-error and timeout branches explicitly.
- **Uniform `ApiError` JSON on Query Rejection (`src/adapter/http/handlers.rs`, `tests.rs`):**
  - Switched `list_smiths` extractor to `Result<Query<ListSmithsQuery>, QueryRejection>`, mapping rejections to `ApiError::new(DomainError::Validation(rejection.body_text()), req_id)` (`400` `{code, message, request_id}` JSON), with unit tests for `?limit=abc` and `?offset=notanumber`.
- **Domain, App, Adapter & Dependency Hygiene:**
  - `src/domain/model.rs` & `tests.rs`: Switched `display_name` max-length validation from byte length to Unicode scalar count (`trimmed.chars().count() > 120`) with multi-byte UTF-8 unit tests (120 chars accepted, 121 rejected).
  - `src/app/identity_sync/mod.rs`: Introduced internal `EventExecContext` struct, dropping `#[allow(clippy::too_many_arguments)]` and trimming the file from 306 → 263 LOC.
  - `src/adapter/nats/consumer/mod.rs`: Logged `tracing::warn!` on `AckKind::Nak` and `AckKind::Term` failures instead of discarding errors.
  - `Cargo.toml`: Moved `tower` from `[dependencies]` to `[dev-dependencies]`.
  - `src/observability/otlp_logs.rs`: Updated stale `aspire-dashboard:18890` doc comment to `otel-lgtm:4318`.
- **Consumer DIP & Coverage Hardening (`src/adapter/nats/consumer/{mod,jetstream,tests}.rs`, `observability/tests.rs`, `outbox/tests.rs`, `Makefile`):**
  - Extracted internal DIP traits (`PullConsumerClient`, `PullMessageStream`, `PullMessage`) in `adapter/nats/consumer/mod.rs` with concrete `JetStreamPullClient` in `jetstream.rs` (108 LOC), enabling fast deterministic unit tests of stream-missing backoff retries, bind/open error retries, `Ack`/`Nak`/`Term` error logging, stream EOF/error reconnection, and graceful shutdown.
  - Added unit tests for `processor.rs` missing `original_msg_id`/`correlation_id` span fallback, `ReqwestOtlpHttpClient` response forwarding & >4 MiB `ResponseBodyTooLarge` rejection, `build_tracing_subscriber` with `LOG_DIR` + OTLP shutdown, and `OutboxRelay::run` notify/poll/error/shutdown loop.
  - Added `cargo llvm-cov clean --workspace` to `Makefile` `coverage` target to eliminate stale `.profraw` skew.
- **Local Repo Docs (`README.md`, `AGENTS.md`):**
  - Updated `README.md` Mermaid architecture diagram (`outbox_events`, `OutboxRelay`, `FORGE_DLQ`) and added ADR 0011 & ADR 0012 links; refreshed `AGENTS.md` Module Layout (`src/config/`, `src/observability/`, `src/adapter/http/tracing_mw.rs`, `src/adapter/jwks/cache.rs`).

### Metrics & Verification
- **Formatting & lint:** `cargo fmt --check` clean (0 diffs); `cargo clippy --all-targets -- -D warnings` clean (0 warnings).
- **Unit tests:** **81/81** passing (`80 lib + 1 bin`, +12 new unit tests).
- **Max non-test, non-generated file LOC:** **325 LOC** (`src/adapter/nats/consumer/mod.rs`, ≤ 350 LOC); hexagonal boundary check clean; zero OpenSSL / `libpq` / `aws-lc`.
- **Coverage, Integration & OCI Build:** `make coverage` **87.1%** pure prod lines (up from 81.0%, exceeding the ≥ 85% platform floor); `make test-integration` **2/2** passed in `0.60s` against ephemeral `infra/compose.test.yml`; `make build-image` **9.85 MB** `distroless/static-debian12:nonroot` OCI image verified.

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

## 2026-12-18 — Slice 4.5: Ephemeral Integration Test Stack

- Wired `make test-integration` in `Makefile` to run `cargo test -- --ignored --test-threads=1 --nocapture` via `../rivendell-forge-docs/infra/run-with-test-infra.sh` against the RAM-backed `tmpfs` test stack (`127.0.0.1:5433` Postgres + `127.0.0.1:4223` NATS JetStream).
- Verified both integration tests (`smiths_end_to_end_postgres_nats_and_http`, `smiths_poison_pill_and_max_deliver_route_to_dlq`) pass cleanly in `0.61s` with automatic teardown.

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
