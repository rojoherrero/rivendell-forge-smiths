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
