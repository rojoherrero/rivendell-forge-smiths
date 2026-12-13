# `rivendell-forge-smiths` (Rust — Slice 2)

Forge workforce management microservice for **The Forge of Rivendell** — manages smith profiles (craft specialties, forge rank, availability, active assignments), authenticates callers statelessly via `identity`'s Ed25519 JWKS, and reacts idempotently to identity lifecycle events over NATS JetStream.

- **Architecture & ADRs:** [rivendell-forge-docs](https://github.com/rojoherrero/rivendell-forge-docs)
  - [ADR 0003 — Identity & Smiths Boundary](https://github.com/rojoherrero/rivendell-forge-docs/blob/main/docs/adr/0003-auth-and-workforce-boundary.md)
  - [ADR 0005 — Pragmatic Hexagonal Architecture & Unit of Work](https://github.com/rojoherrero/rivendell-forge-docs/blob/main/docs/adr/0005-service-internal-architecture.md)
  - [ADR 0007 — Rust Service Baseline & Testing](https://github.com/rojoherrero/rivendell-forge-docs/blob/main/docs/adr/0007-rust-service-stack-and-testing.md)
- **Status:** Initialized (pending Slice 2 specification & contracts).
