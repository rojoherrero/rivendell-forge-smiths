PROTO_SRC := ../rivendell-forge-docs/proto
COVERAGE_IGNORE := (src/gen/|tests/|/tests\.rs$$|test_fakes\.rs$$)

.PHONY: gen-proto fmt lint test coverage test-integration build-image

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

coverage:
	rm -rf coverage && mkdir -p coverage
	cargo llvm-cov --no-report --lib --bins
	cargo llvm-cov report --ignore-filename-regex '$(COVERAGE_IGNORE)'
	cargo llvm-cov report --ignore-filename-regex '$(COVERAGE_IGNORE)' --lcov --output-path coverage/lcov.info
	cargo llvm-cov report --ignore-filename-regex '$(COVERAGE_IGNORE)' --html --output-dir coverage/.html-tmp
	cp -R coverage/.html-tmp/html/. coverage/
	rm -rf coverage/.html-tmp
	@echo "HTML report: coverage/index.html"
	@echo "LCOV report: coverage/lcov.info"

test-integration:
	cargo test -- --ignored --nocapture

build-image:
	podman build --network=host -t rivendell-forge-smiths:local -f Containerfile .
