CARGO ?= cargo

.PHONY: build test test-all test-full test-chaos test-sqltests test-upstream-sqlite test-minio fmt clippy clean

build:
	$(CARGO) build --locked

test:
	$(CARGO) build --locked
	$(CARGO) test --locked
	./scripts/test-integration.sh
	$(MAKE) test-chaos

test-all: test fmt clippy

test-full: test-all test-sqltests test-upstream-sqlite

test-chaos:
	$(CARGO) build --locked
	python3 tests/chaos_workload.py $(CURDIR)/target/debug/granatum $(CURDIR)/.chaos-state

test-sqltests:
	$(CARGO) build --locked
	./scripts/test-sqltests.sh

test-upstream-sqlite:
	./scripts/test-upstream-sqlite.sh

test-minio:
	$(CARGO) build --locked
	./scripts/test-minio.sh

fmt:
	$(CARGO) fmt --check

clippy:
	$(CARGO) clippy --all-targets -- -D warnings

clean:
	$(CARGO) clean
	rm -rf .test-state .test-state.wal-limit .chaos-state .minio-test .upstream-sqlite-test
