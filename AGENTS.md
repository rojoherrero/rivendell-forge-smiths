# `rivendell-forge-smiths` Agent Guidelines

Follow the shared engineering playbook and accepted ADRs in `../rivendell-forge-docs/`:
- Playbook: `../rivendell-forge-docs/AGENTS.md`
- Slice Spec: `../rivendell-forge-docs/specs/002-smiths-service.md` *(Slice 2)*
- OpenAPI Contract: `../rivendell-forge-docs/openapi/smiths-v1.yaml` *(Slice 2)*
- Protobuf Contracts: `../rivendell-forge-docs/proto/`
- ADRs: `../rivendell-forge-docs/docs/adr/` (especially ADR 0003, ADR 0005, ADR 0007)

## Local Rules

- Keep `src/domain/` and `src/app/` free of `axum`, `sqlx`, `async-nats`, `reqwest`, and generated Protobuf imports.
- Use the scoped `UnitOfWork` (`begin_tx() -> TxScope` with `.commit().await` / drop-to-rollback) per ADR 0005.
- Record consumed NATS `event_id` values in `smiths.processed_events` inside the same database transaction as domain updates.
- Never hand-edit generated files under `src/gen/proto/` — regenerate via `buf generate`.
- Keep all dependencies pure-Rust TLS (`rustls`, zero OpenSSL / `libpq`) so static `musl` container builds stay slim.
- Before finishing any change, verify `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test`.
