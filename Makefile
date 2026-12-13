PROTO_SRC := ../rivendell-forge-docs/proto

.PHONY: gen-proto fmt lint test test-integration build-image

gen-proto:
	podman run --rm --network=host \
		-v "$(CURDIR):/service:Z" \
		-v "$(abspath $(PROTO_SRC)):/proto:ro,Z" \
		-w /service \
		docker.io/bufbuild/buf:latest generate /proto

fmt:
	cargo fmt --check

lint:
	cargo clippy --all-targets -- -D warnings

test:
	cargo test

test-integration:
	cargo test -- --ignored --nocapture

build-image:
	podman build --network=host -t rivendell-forge-smiths:local -f Containerfile .
