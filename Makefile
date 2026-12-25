PROTO_SRC := ../rivendell-forge-docs/proto
BADGE_SCRIPT := ../rivendell-forge-docs/scripts/update-coverage-badge.sh
COVERAGE_IGNORE := (src/gen/|tests/|/tests\.rs$$|test_fakes\.rs$$)
TEST_INFRA := ../rivendell-forge-docs/infra/run-with-test-infra.sh
TEST_DATABASE_URL ?= postgres://smiths_user:smiths_dev_pass@127.0.0.1:5433/rivendell_forge?sslmode=disable
TEST_NATS_URL ?= nats://127.0.0.1:4223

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
	cargo llvm-cov clean --workspace
	cargo llvm-cov --no-report --lib --bins
	cargo llvm-cov report --ignore-filename-regex '$(COVERAGE_IGNORE)'
	cargo llvm-cov report --ignore-filename-regex '$(COVERAGE_IGNORE)' --lcov --output-path coverage/lcov.info
	cargo llvm-cov report --ignore-filename-regex '$(COVERAGE_IGNORE)' --html --output-dir coverage/.html-tmp
	cp -R coverage/.html-tmp/html/. coverage/
	rm -rf coverage/.html-tmp
	@test -x $(BADGE_SCRIPT) && $(BADGE_SCRIPT) README.md --from-lcov coverage/lcov.info || true
	@echo "HTML report: coverage/index.html"
	@echo "LCOV report: coverage/lcov.info"

test-integration:
	DATABASE_URL="$(TEST_DATABASE_URL)" NATS_URL="$(TEST_NATS_URL)" $(TEST_INFRA) cargo test -- --ignored --test-threads=1 --nocapture

build-image:
	podman build --network=host -t rivendell-forge-smiths:local -f Containerfile .
