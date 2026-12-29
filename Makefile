PROTO_SRC := ../rivendell-forge-docs/proto
BADGE_SCRIPT := ../rivendell-forge-docs/scripts/update-coverage-badge.sh
MUTATION_BADGE_SCRIPT := ../rivendell-forge-docs/scripts/update-mutation-badge.sh
MUTATION_MIN_SCORE ?= 85
DIFF_BASE ?= HEAD
COVERAGE_IGNORE := (src/gen/|tests/|/tests\.rs$$|test_fakes\.rs$$)
TEST_INFRA := ../rivendell-forge-docs/infra/run-with-test-infra.sh
TEST_DATABASE_URL ?= postgres://smiths_user:smiths_dev_pass@127.0.0.1:5433/rivendell_forge?sslmode=disable
TEST_NATS_URL ?= nats://127.0.0.1:4223
LOCAL_DATABASE_PASSWORD ?= smiths_dev_pass

.PHONY: gen-proto fmt lint test coverage mutants mutants-diff test-integration build-image run-local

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

mutants:
	rm -rf mutants && mkdir -p mutants
	@status=0; cargo mutants --output mutants || status=$$?; \
	if [ $$status -ne 0 ] && [ $$status -ne 2 ]; then \
		echo "ERROR: cargo mutants failed with exit code $$status" >&2; \
		exit $$status; \
	fi
	$(MUTATION_BADGE_SCRIPT) README.md --from-cargo-mutants mutants/mutants.out/outcomes.json --min-score $(MUTATION_MIN_SCORE)
	@echo "Missed mutants: mutants/mutants.out/missed.txt"
	@echo "Outcomes JSON:  mutants/mutants.out/outcomes.json"

mutants-diff:
	@TMP="$$(mktemp)"; \
	trap 'rm -f "$$TMP"' EXIT; \
	git diff $(DIFF_BASE) > "$$TMP"; \
	if [ ! -s "$$TMP" ]; then \
		echo "No diff against $(DIFF_BASE); skipping mutation testing."; \
		exit 0; \
	fi; \
	rm -rf mutants && mkdir -p mutants; \
	status=0; cargo mutants --output mutants --in-diff "$$TMP" || status=$$?; \
	if [ $$status -ne 0 ] && [ $$status -ne 2 ]; then \
		echo "ERROR: cargo mutants --in-diff failed with exit code $$status" >&2; \
		exit $$status; \
	fi; \
	echo "Diff mutation report: mutants/mutants.out/outcomes.json"; \
	echo "Missed mutants:       mutants/mutants.out/missed.txt"

test-integration:
	DATABASE_URL="$(TEST_DATABASE_URL)" NATS_URL="$(TEST_NATS_URL)" $(TEST_INFRA) cargo test -- --ignored --test-threads=1 --nocapture

build-image:
	podman build --network=host -t rivendell-forge-smiths:local -f Containerfile .

run-local:
	DATABASE_PASSWORD="$(LOCAL_DATABASE_PASSWORD)" cargo run
