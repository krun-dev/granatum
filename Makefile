CARGO ?= cargo

.PHONY: build test test-all test-full test-chaos test-failpoints test-sqltests test-upstream-sqlite test-minio fmt clippy clean

build:
	$(CARGO) build --locked

test:
	$(CARGO) test --locked
	$(CARGO) build --locked --features test-failpoints
	./scripts/test-integration.sh
	./scripts/test-failpoints.sh
	$(MAKE) test-chaos

test-all: test fmt clippy

test-full: test-all test-sqltests test-upstream-sqlite

test-chaos:
	$(CARGO) build --locked --features test-failpoints
	python3 tests/chaos_workload.py $(CURDIR)/target/debug/granatum $(CURDIR)/.chaos-state

test-failpoints:
	$(CARGO) build --locked --features test-failpoints
	./scripts/test-failpoints.sh

test-sqltests:
	$(CARGO) build --locked
	./scripts/test-sqltests.sh

test-upstream-sqlite:
	./scripts/test-upstream-sqlite.sh

test-minio:
	$(CARGO) build --locked --features test-failpoints
	./scripts/test-minio.sh

fmt:
	$(CARGO) fmt --check

clippy:
	$(CARGO) clippy --all-targets --all-features -- -D warnings

clean:
	$(CARGO) clean
	rm -rf .test-state .test-state.wal-limit .chaos-state .failpoint-state .minio-test .upstream-sqlite-test
