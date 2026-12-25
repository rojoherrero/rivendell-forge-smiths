# `rivendell-forge-smiths` Agent Guidelines

Follow the shared engineering playbook and accepted ADRs in `../rivendell-forge-docs/`:
- Playbook: `../rivendell-forge-docs/AGENTS.md`
- Slice Spec: `../rivendell-forge-docs/specs/002-smiths-service.md` *(Slice 2)*
- OpenAPI Contract: `../rivendell-forge-docs/openapi/smiths-v1.yaml` *(Slice 2)*
- Protobuf Contracts: `../rivendell-forge-docs/proto/`
- ADRs: `../rivendell-forge-docs/docs/adr/` (especially ADR 0003, ADR 0005, ADR 0007, ADR 0011, ADR 0012)

## Module Layout

- `src/domain/` — Pure domain models (`model.rs`), errors (`errors.rs`), events (`events.rs`), and outbound ports (`ports.rs`).
- `src/app/` — Application use-case services:
  - `smith_service/` (`mod.rs`, `tests.rs`) — REST workforce queries/enrichment/availability use cases.
  - `identity_sync/` (`mod.rs`, `tests.rs`) — idempotent `FORGE_IDENTITY` event projection.
  - `test_fakes.rs` — in-memory transactional `UnitOfWork` fake (`#[cfg(test)]`).
- `src/adapter/http/` — Axum HTTP adapter (`router.rs` + narrow `SmithUseCases` DIP trait, `dto.rs`, `handlers.rs`, `auth.rs`, `error.rs`, `tracing_mw.rs`, `tests.rs`).
- `src/adapter/jwks/` — Stateless Ed25519 JWKS verifier (`mod.rs`, `cache.rs`, `tests.rs`) with TTL caching, revoked-`kid` rejection on refresh, single-flight unknown-`kid` refresh, and rate-limited refresh-on-signature-mismatch.
- `src/adapter/nats/` — Protobuf codec (`codec.rs`), JetStream publisher (`publisher.rs`), DLQ publisher (`dlq.rs`), and pull consumer (`consumer/{mod,processor,tests}.rs` + narrow `IdentityEventHandler` DIP trait).
- `src/adapter/postgres/` — `sqlx` transactional `UnitOfWork` (`unit_of_work.rs`), pure row/filter mappers (`mapping.rs`), and Transactional Outbox (`outbox/{mod,store,relay,tests}.rs`).
- `src/config/` — Layered YAML + overlay + env + `*_FILE` configuration (`mod.rs`, `schema.rs`, `overlay.rs`, `env.rs`, `validate.rs`, `duration.rs`, `tests/`).
- `src/observability/` — OpenTelemetry OTLP/HTTP traces, logs, and W3C propagation (`mod.rs`, `tracer.rs`, `otlp_logs.rs`, `propagation.rs`, `log_format.rs`, `tests.rs`).
- `src/logging.rs`, `src/main.rs` — Daily-rolling JSONL logger and process entrypoint / `--healthcheck`.

## Local Rules

- Keep `src/domain/` and `src/app/` free of `axum`, `sqlx`, `async-nats`, `reqwest`, and generated Protobuf imports.
- Keep non-test, non-generated source files cohesive and **≤ 350 LOC** (SOLID SRP/DIP).
- Use the scoped `UnitOfWork` (`begin_tx() -> TxScope` with `.commit().await` / drop-to-rollback) per ADR 0005.
- Record consumed NATS `event_id` values in `smiths.processed_events` inside the same database transaction as domain updates.
- Never hand-edit generated files under `src/gen/proto/` — regenerate via `buf generate`.
- Keep all dependencies pure-Rust TLS (`rustls`, zero OpenSSL / `libpq`) so static `musl` container builds stay slim.
- Before finishing any change, verify `make fmt` (`cargo fmt --check`), `make lint` (`cargo clippy --all-targets -- -D warnings`), `make test`, and `make coverage` (generates `coverage/index.html` and `coverage/lcov.info`).
