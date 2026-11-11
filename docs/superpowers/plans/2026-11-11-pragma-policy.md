# PRAGMA compatibility and explicit rejection

User-approved scope: inventory PRAGMA support, verify supported operations, mark restrictions and return actionable errors. ATTACH remains unsupported. Implementation stays in the current checkout and does not commit unrelated changes.

1. Add real VFS tests for unknown/forbidden PRAGMAs, detailed errors, metadata queries and table functions, transactional metadata persistence/rollback, and request replay/rollback. Run remotely and observe missing behavior.
2. Replace the denylist with a semantic allowlist. Preserve SQLite parsing; carry authorizer diagnostics through exec/query/request errors. Allow read-only metadata in requests; prohibit connection-state changes there. Preserve storage-owned settings and bounded TEMP cache configuration.
3. Document all groups, reasons, alternatives, scope and actual test evidence. Run focused tests, full Rust suite, SQL integration and relevant SQL compatibility checks remotely with explicit cache budgets. Review the scoped diff independently before completion.

Policy: unknown names fail closed. Read-only PRAGMA arguments are selectors, not writes. `optimize`, checkpoint and vacuum are commands even without arguments. Connection settings are not transactional; request API owns transaction boundaries. Busy timeout remains platform-owned until maintenance can preserve per-connection values. Metadata setters accept signed 32-bit integers, avoiding SQLite's silent overflow conversion. No changes to SQLite defaults, durable commit protocol or vendored SQLite.

Validation host: 10.132.0.5, isolated task directory. Keeper disk cache 1073741824 bytes; Compute cache enabled. Tests using UnsafeLocal validate SQL/VFS integration, not a new claim of S3 crash durability.

## Execution evidence

- Three regression failures observed on the old implementation; connection suite then passed 11/11. Final full-feature suite passed 279 library + CLI + shell tests; default suite passed 272 library + CLI + shell tests.
- Read-only independent review found no Critical, Important or Minor issues. Empirical performance and remote completion were explicitly left to the executor's recorded evidence; no performance claim is made.
- Strict Clippy passes on clean HEAD plus this change. The existing working-checkout Keeper trace lint failure is recorded separately, without editing those files.
- Detailed scope, initial environment/test-fixture failures and validation evidence: `benchmarks/2026-11-11-pragma-policy/README.md`.

- SQLTest policy adaptation: six exact unsupported cases (five CHECK-disable, one Turso-only CDC) are now explicitly skipped; one was previously a false pass because expect-error matched the early authorization rejection. Finite reason labels and required-operation checks preserve fail-closed corpus adaptation. Eight adapter tests passed after observed RED. Product policy remains unchanged.

- Final SQLTest: 2024 passed, 0 failed/errors, 27 skipped (12 existing ATTACH + 6 explicit PRAGMA boundaries + 9 upstream skips). New adapter scope independently reviewed without findings. SQL/VFS integration, scoped strict Clippy and source-hash verification passed.

- Final user scope: native SQLite PRAGMAs only. Remove proprietary CDC from the support matrix and product tests; retain common SQLite corpus cases and classify the extension case solely as outside SQLite compatibility scope. Commit only the PRAGMA paths and validation evidence.
