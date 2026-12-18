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
