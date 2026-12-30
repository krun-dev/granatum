CARGO ?= cargo
export GRANATUM_BASE_DISK_CACHE_BYTES ?= 1073741824

.PHONY: build check-structure test test-all test-full test-chaos test-failpoints test-sqltests test-upstream-sqlite test-minio test-journal-s3 test-journal-failpoints test-journal-cumulative test-compaction-failpoints fmt clippy clean

build:
	$(CARGO) build --locked

test: check-structure
	python3 scripts/reset-test-root.py --self-test
	$(CARGO) test --locked
	$(CARGO) build --locked --features test-failpoints
	./scripts/test-integration.sh
	python3 tests/sql_http.py target/debug/granatum
	python3 tests/d1_management.py target/debug/granatum --failpoints
	./scripts/test-failpoints.sh
	./scripts/test-native-checkpoint-failpoints.sh
	python3 tests/multinode_process.py target/debug/granatum
	python3 tests/writer_session_faults.py target/debug/granatum
	$(MAKE) test-chaos

test-all: test fmt clippy

test-full: test-all test-sqltests test-upstream-sqlite

test-chaos:
	$(CARGO) build --locked --features test-failpoints
	python3 scripts/reset-test-root.py --project "$(CURDIR)" --default "$(CURDIR)/.chaos-state" --purpose chaos "$(CURDIR)/.chaos-state"
	python3 tests/chaos_workload.py $(CURDIR)/target/debug/granatum $(CURDIR)/.chaos-state

test-failpoints:
	$(CARGO) build --locked --features test-failpoints
	./scripts/test-failpoints.sh

test-sqltests:
	python3 tests/test_sqltest_gate.py
	$(CARGO) build --locked --example sqlite-shell
	./scripts/test-sqltests.sh

test-upstream-sqlite:
	./scripts/test-upstream-sqlite.sh

test-minio:
	$(CARGO) build --locked --features test-failpoints
	./scripts/test-minio.sh

test-journal-s3:
	$(CARGO) test --locked app::manager::tests::region_journal_s3_roundtrip_ -- --ignored

test-journal-failpoints:
	$(CARGO) build --locked --features test-failpoints
	./scripts/test-journal-failpoints.sh

test-journal-cumulative:
	$(CARGO) --config 'profile.test.package.granatum.opt-level=2' test --locked keeper::state::tests::journal_cumulative_archived_bytes_can_exceed_backlog_budget -- --ignored --exact --nocapture

fmt:
	$(CARGO) fmt --check

clippy:
	$(CARGO) clippy --locked --all-targets --all-features -- -D warnings

clean:
	$(CARGO) clean
	rm -rf .test-state .test-state.wal-limit .test-state.wal-session .journal-failpoint-state .chaos-state .failpoint-state .minio-test .upstream-sqlite-test

test-compaction-failpoints:
	$(CARGO) build --locked --features test-failpoints
	./scripts/test-compaction-failpoints.sh

check-structure:
	python3 scripts/check-module-boundaries.py

.PHONY: test-recovery-failpoints
test-recovery-failpoints:
	$(CARGO) build --locked --features test-failpoints
	python3 tests/recovery_failpoints.py target/debug/granatum

.PHONY: test-multinode
test-multinode:
	$(CARGO) build --locked
	python3 tests/multinode_process.py target/debug/granatum
	python3 tests/writer_session_faults.py target/debug/granatum
