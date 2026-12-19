# syntax=docker/dockerfile:1

FROM docker.io/library/rust:alpine AS builder

RUN apk add --no-cache musl-dev

WORKDIR /src

# Compile proc-macros for host while statically linking the musl target binary.
ENV CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_RUSTFLAGS="-C target-feature=+crt-static"

# Cache dependency compilation separately from application source.
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src && \
    echo "fn main() {}" > src/main.rs && \
    echo "" > src/lib.rs && \
    cargo build --release --locked --target x86_64-unknown-linux-musl && \
    rm -rf src

COPY migrations ./migrations
COPY src ./src
RUN touch src/main.rs src/lib.rs && \
    cargo build --release --locked --target x86_64-unknown-linux-musl && \
    cp /src/target/x86_64-unknown-linux-musl/release/smiths /out-smiths

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=builder /out-smiths /smiths
COPY config/default.yaml /etc/forge/default.yaml

EXPOSE 8082
USER nonroot:nonroot

ENTRYPOINT ["/smiths"]
