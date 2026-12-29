# `rivendell-forge-smiths` (Rust — Slice 2)

![Rust](https://img.shields.io/badge/Rust-Axum%20%2B%20SQLx-CE422B?logo=rust&logoColor=white) ![Coverage](https://img.shields.io/badge/coverage-87.1%25-brightgreen) ![Mutation](https://img.shields.io/badge/mutation-100.0%25-brightgreen) ![Interface](https://img.shields.io/badge/interface-REST%20%C2%B7%20NATS%20%C2%B7%20OTel-6E56CF) ![License](https://img.shields.io/badge/license-MIT-blue)

Forge workforce management microservice for **The Forge of Rivendell** — manages smith profiles (craft specialties, forge rank, availability, active status), authenticates callers statelessly via `identity`'s Ed25519 JWKS, and reacts idempotently to identity lifecycle events over NATS JetStream.

## Architecture & Flow

```mermaid
flowchart LR
    Client["Client / Bruno"] -->|"Bearer Ed25519 JWT"| HTTP["HTTP Adapter (Axum :8082)"]
    Identity["rivendell-forge-identity (Go :8081)"] -. "GET /.well-known/jwks.json (cached)" .-> JWKS["JWKS Verifier (reqwest + rustls)"]
    HTTP --> JWKS
    HTTP --> App["Application Services (SmithService / IdentitySyncService)"]

    NATS["NATS JetStream"] -. "FORGE_IDENTITY (Protobuf pull consumer)" .-> Consumer["NATS Consumer Adapter"]
    Consumer --> App
    Consumer -->|"Poison pills / max_deliver"| DLQ["FORGE_DLQ Publisher"]
    DLQ --> NATS

    App -->|"UnitOfWork (TxScope)"| PG["Postgres Adapter (sqlx runtime + embedded migrations)"]
    PG --> DB[("PostgreSQL (smiths schema + outbox_events)")]
    DB -. "FOR UPDATE SKIP LOCKED" .-> Relay["OutboxRelay"]
    Relay -->|"FORGE_SMITHS (Protobuf)"| Pub["NATS Publisher Adapter"]
    Pub --> NATS
```

### Contracts & ADRs
- **Architecture & ADRs:** [rivendell-forge-docs](https://github.com/rojoherrero/rivendell-forge-docs)
  - [Spec 002 — Smiths Service](https://github.com/rojoherrero/rivendell-forge-docs/blob/main/specs/002-smiths-service.md)
  - [OpenAPI v1 (`smiths-v1.yaml`)](https://github.com/rojoherrero/rivendell-forge-docs/blob/main/openapi/smiths-v1.yaml)
  - [Bruno Manual Test Guide (`bruno/smiths-v1`)](https://github.com/rojoherrero/rivendell-forge-docs/blob/main/bruno/README.md)
  - [Protobuf Events (`forge/smiths/v1/events.proto`)](https://github.com/rojoherrero/rivendell-forge-docs/blob/main/proto/forge/smiths/v1/events.proto)
  - [ADR 0003 — Identity & Smiths Boundary](https://github.com/rojoherrero/rivendell-forge-docs/blob/main/adr/0003-auth-and-workforce-boundary.md)
  - [ADR 0005 — Pragmatic Hexagonal Architecture & Unit of Work](https://github.com/rojoherrero/rivendell-forge-docs/blob/main/adr/0005-service-internal-architecture.md)
  - [ADR 0007 — Rust Service Baseline & Testing](https://github.com/rojoherrero/rivendell-forge-docs/blob/main/adr/0007-rust-service-stack-and-testing.md)
  - [ADR 0011 — Externalized Configuration & Secrets Vault](https://github.com/rojoherrero/rivendell-forge-docs/blob/main/adr/0011-config-and-secrets-vault.md)
  - [ADR 0012 — OpenTelemetry & Distributed Observability](https://github.com/rojoherrero/rivendell-forge-docs/blob/main/adr/0012-opentelemetry-and-distributed-observability.md)

## Quick Start (Local)

1. Boot the full stack (OpenBao, Postgres, NATS, `identity`, and `smiths`) from `../rivendell-forge-docs/infra/`:
   ```bash
   cd ../rivendell-forge-docs/infra
   ./up.sh --reset
   ```
2. Run manual end-to-end tests using the native **Bruno** collection in `../rivendell-forge-docs/bruno/smiths-v1/` (see the full [Bruno guide](https://github.com/rojoherrero/rivendell-forge-docs/blob/main/bruno/README.md)).

### Run Natively Against Shared Dependencies

To iterate on `smiths` on the host without rebuilding container images, start only the shared infrastructure dependencies (`--deps-only`) and run the service locally on `:8082`:

```bash
../rivendell-forge-docs/infra/up.sh --deps-only
make run-local
```

`make run-local` uses the local defaults from `config/default.yaml` (`localhost:5432` Postgres, `nats://localhost:4222`, and `http://localhost:8081/.well-known/jwks.json`) and passes `DATABASE_PASSWORD` via `LOCAL_DATABASE_PASSWORD` (default `smiths_dev_pass`, overrideable per [ADR 0011](https://github.com/rojoherrero/rivendell-forge-docs/blob/main/adr/0011-config-and-secrets-vault.md)).

## Quality Gates & Commands

```bash
make gen-proto         # Regenerate Rust Protobuf types via Buf container
make fmt               # cargo fmt --check
make lint              # cargo clippy --all-targets -- -D warnings
make test              # Fast unit tests (in-memory fakes)
make coverage          # Unit coverage report (terminal + coverage/index.html + coverage/lcov.info)
make mutants           # Mutation testing via cargo-mutants (≥ 85% gate + README badge)
make mutants-diff      # Fast diff-scoped mutation testing against DIFF_BASE (default: HEAD)
make test-integration  # End-to-end Postgres + NATS tests (requires Compose infra)
make build-image       # Build slim static musl + distroless OCI container
make run-local         # Run natively on :8082 against --deps-only infra
```
