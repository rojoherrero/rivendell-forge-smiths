# Slice 2 Implementation Plan — `rivendell-forge-smiths` (Rust)

- **Spec:** [specs/002-smiths-service.md](../../rivendell-forge-docs/specs/002-smiths-service.md)
- **OpenAPI:** [openapi/smiths-v1.yaml](../../rivendell-forge-docs/openapi/smiths-v1.yaml)
- **Protobuf:** [proto/forge/smiths/v1/events.proto](../../rivendell-forge-docs/proto/forge/smiths/v1/events.proto) & [proto/forge/identity/v1/events.proto](../../rivendell-forge-docs/proto/forge/identity/v1/events.proto)
- **ADRs:** ADR 0003, ADR 0004, ADR 0005 (Hexagonal + `UnitOfWork`/`TxScope`), ADR 0007 (Rust Baseline Stack)

## Package Architecture (Pragmatic Hexagonal)

```text
rivendell-forge-smiths/
├── migrations/
│   └── 0001_init_smiths.sql          # smiths, smith_specialties, processed_events
├── src/
│   ├── main.rs                       # Composition root, --healthcheck CLI mode, graceful shutdown
│   ├── lib.rs                        # Module exports for unit & integration tests
│   ├── config.rs                     # Env config loader (PORT, DATABASE_URL, NATS_URL, IDENTITY_JWKS_URL, ...)
│   ├── domain/
│   │   ├── mod.rs
│   │   ├── model.rs                  # Smith, Rank, Availability, Specialty, Role, Claims, ListFilter
│   │   ├── errors.rs                 # DomainError (thiserror)
│   │   ├── events.rs                 # Pure domain inbound/outbound event structs (no prost types)
│   │   └── ports.rs                  # SmithTx, UnitOfWork, EventPublisher, TokenVerifier, HealthChecker
│   ├── app/
│   │   ├── mod.rs
│   │   ├── smith_service.rs          # REST use cases (list, get, get_me, update_profile, update_availability)
│   │   └── identity_sync.rs          # Idempotent NATS event handler use cases (created, roles_updated, deactivated)
│   ├── adapter/
│   │   ├── mod.rs
│   │   ├── postgres/
│   │   │   ├── mod.rs
│   │   │   └── uow.rs                # PostgresUnitOfWork & PostgresTxScope (sqlx runtime queries + migrations)
│   │   ├── jwks/
│   │   │   ├── mod.rs                # Cached Ed25519 JWKS verifier (reqwest rustls + jsonwebtoken)
│   │   ├── nats/
│   │   │   ├── mod.rs
│   │   │   ├── codec.rs              # Pure conversions between domain::events and gen::proto
│   │   │   ├── publisher.rs          # JetStream publisher for FORGE_SMITHS
│   │   │   └── consumer.rs           # Durable pull consumer (smiths-identity-sync) on FORGE_IDENTITY
│   │   └── http/
│   │       ├── mod.rs
│   │       ├── router.rs             # Axum router, X-Request-Id, tracing middleware
│   │       ├── auth.rs               # Axum AuthenticatedUser extractor (stateless Bearer JWT)
│   │       ├── handlers.rs           # OpenAPI handlers (/healthz, /readyz, /v1/smiths/*)
│   │       └── error.rs              # Exhaustive DomainError -> HTTP status + ErrorResponse JSON
│   └── gen/
│       └── proto/                    # Generated via `buf generate` (never hand-edit)
├── tests/
│   └── integration_test.rs           # #[ignore] end-to-end tests against Postgres + NATS (+ JWT verification)
├── buf.gen.yaml
├── Cargo.toml
├── Containerfile
├── .containerignore
├── Makefile
└── README.md
```

## Checklist

- [x] Scaffold Cargo project, `buf.gen.yaml`, `Makefile`, and `migrations/0001_init_smiths.sql`
- [x] Generate Rust Protobuf bindings via `make gen-proto` (`docker.io/bufbuild/buf:latest`)
- [x] Implement `src/domain/` (models, errors, domain events, port traits)
- [x] Implement `src/app/` (`SmithService` + `IdentitySyncService`) + fast in-memory fake unit tests
- [x] Implement `src/adapter/postgres/`, `src/adapter/jwks/`, `src/adapter/nats/`, `src/adapter/http/`
- [x] Implement `src/main.rs` (`--healthcheck`, migrations, JetStream stream + consumer loop, HTTP server, graceful shutdown)
- [x] Pass `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test`
- [x] Write & pass `tests/integration_test.rs` (`cargo test -- --ignored`) against real Postgres + NATS
- [x] Build slim `Containerfile` (`rust:alpine` `musl` → `distroless/static-debian12:nonroot`, < 25 MB) — **9.03 MB**
- [x] Wire `smiths` into `rivendell-forge-docs/infra/compose.yml` and update `README.md` with Mermaid flow diagram
