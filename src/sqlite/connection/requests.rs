//! 服务拥有事务边界，查重覆盖全部 SQL 及类型化参数。
use super::pragmas::{describe_authorizer, request_authorizer};
use super::*;
use crate::model::request::{
    RequestOutcome, RequestToken, SqlRequest, SqlStatement, SqlValue, StatementResult,
};

struct Context<'a>(&'a Runtime);
impl Drop for Context<'_> {
    fn drop(&mut self) {
        *self
            .0
            .request_context
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
    }
}
struct Statement(*mut ffi::sqlite3_stmt);
impl Statement {
    fn parameter_count(&self) -> usize {
        unsafe { ffi::sqlite3_bind_parameter_count(self.0) as usize }
    }
}
impl Drop for Statement {
    fn drop(&mut self) {
        unsafe {
            ffi::sqlite3_finalize(self.0);
        }
    }
}
struct Authorizer<'a>(&'a Database);
impl Drop for Authorizer<'_> {
    fn drop(&mut self) {
        unsafe {
            ffi::sqlite3_set_authorizer(
                self.0.raw,
                Some(storage_pragma_authorizer),
                self.0.authorization_context(),
            );
        }
    }
}
// Capture the original return code before finalize, authorizer teardown or
// rollback can replace sqlite3_extended_errcode. Unknown failures are retryable.
fn deterministic_sql_error(rc: c_int) -> bool {
    matches!(
        rc & 0xff,
        ffi::SQLITE_ERROR
            | ffi::SQLITE_CONSTRAINT
            | ffi::SQLITE_AUTH
            | ffi::SQLITE_MISMATCH
            | ffi::SQLITE_RANGE
            | ffi::SQLITE_TOOBIG
    )
}

impl Database {
    pub(super) fn check_request_session(&self) -> Result<(), String> {
        self._runtime
            .check_session()
            .inspect_err(|_| self.retryable_failure.set(true))
    }

    fn statement_error(&self, rc: c_int) -> String {
        if !deterministic_sql_error(rc) {
            self.retryable_failure.set(true);
        }
        self.authorized_message(sqlite_message(self.raw, rc))
    }

    pub fn execute_request(&self, request: &SqlRequest) -> Result<RequestOutcome, String> {
        self.execute_once(request.token()?, || self.request_statements(request))
    }

    pub(crate) fn execute_d1_once(
        &self,
        token: RequestToken,
        inputs: &[SqlStatement],
        object_rows: bool,
    ) -> Result<(RequestOutcome<QueryResult>, bool), String> {
        let mut reusable = false;
        self.reset_d1_counters()?;
        let outcome = self.execute_once(token, || {
            if let [input] = inputs {
                if let Some(results) = self.stateless_d1(input, object_rows, true)? {
                    reusable = true;
                    return Ok(results);
                }
            }
            self.http_batch_statements(inputs, object_rows)
        })?;
        // A replay ran no SQL. Never cache a connection after arbitrary
        // session SQL, failed execution, or a rejected deferred constraint.
        let park = (reusable || outcome.replayed)
            && outcome.receipt.error.is_none()
            && self.is_autocommit();
        Ok((outcome, park))
    }

    fn execute_once<T>(
        &self,
        token: RequestToken,
        run: impl FnOnce() -> Result<Vec<T>, String>,
    ) -> Result<RequestOutcome<T>, String> {
        let runtime = &*self._runtime;
        let _gate = runtime
            .request_gate
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(receipt) = runtime.client_request_rpc(token.clone(), None)? {
            return Ok(RequestOutcome {
                replayed: true,
                receipt,
                results: Vec::new(),
            });
        }
        self.exec("BEGIN IMMEDIATE")?;
        *runtime
            .request_context
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(crate::runtime::engine::RequestContext {
            owner: std::thread::current().id(),
            token: token.clone(),
            committed: None,
        });
        let _context = Context(runtime);
        self.retryable_failure.set(false);
        let results = match run() {
            Ok(results) => results,
            Err(error) if self.retryable_failure.get() || runtime.check_session().is_err() => {
                if !self.is_autocommit() {
                    let _ = self.exec("ROLLBACK");
                }
                return Err(format!("OutcomeUnknown: retry the same key: {error}"));
            }
            Err(error) => return self.reject_request(token, &error),
        };
        if let Err(error) = self.exec("COMMIT") {
            // A deferred foreign-key violation leaves the transaction open.
            // Only record rejection when SQLite definitively refused COMMIT.
            if !self.is_autocommit() && self.http_error_code() == "SQLITE_CONSTRAINT_FOREIGNKEY" {
                return self.reject_request(token, &error);
            }
            let _ = self.exec("ROLLBACK");
            return Err(format!(
                "OutcomeUnknown: commit failed; retry the same key: {error}"
            ));
        }
        crate::support::failpoint::crash("request-after-commit");
        let committed = runtime
            .request_context
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
            .and_then(|ctx| ctx.committed.take());
        let receipt = match committed {
            Some(r) => r,
            None => runtime
                .client_request_rpc(token, Some(None))?
                .ok_or("missing request receipt")?,
        };
        crate::support::failpoint::crash("request-after-receipt");
        Ok(RequestOutcome {
            replayed: false,
            receipt,
            results,
        })
    }

    fn reject_request<T>(
        &self,
        token: RequestToken,
        error: &str,
    ) -> Result<RequestOutcome<T>, String> {
        // A ROLLBACK conflict policy may already have ended the transaction.
        if !self.is_autocommit() {
            self.exec("ROLLBACK")
                .map_err(|e| format!("OutcomeUnknown: rollback failed: {e}"))?;
        }
        let mut end = error.len().min(2048);
        while !error.is_char_boundary(end) {
            end -= 1;
        }
        let receipt = self
            ._runtime
            .client_request_rpc(token, Some(Some(error[..end].to_owned())))?
            .ok_or("missing rejected request receipt")?;
        crate::support::failpoint::crash("request-after-receipt");
        Ok(RequestOutcome {
            replayed: false,
            receipt,
            results: Vec::new(),
        })
    }

    fn request_statements(&self, request: &SqlRequest) -> Result<Vec<StatementResult>, String> {
        let sql_text = request
            .statements
            .iter()
            .map(|s| s.sql.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        let _execution = self.execution_guard(&sql_text)?;
        let _authorizer = self.with_authorizer(request_authorizer);
        let mut budget = ResultBudget::default();
        let results = request
            .statements
            .iter()
            .map(|input| {
                let result = self.run_single(&input.sql, &input.params, &[], true, &mut budget)?;
                Ok(StatementResult {
                    columns: result.cols.into_iter().map(|col| col.name).collect(),
                    rows: result.rows,
                    changed_rows: result.changed_rows,
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        if serde_json::to_vec(&results)
            .map_err(|e| e.to_string())?
            .len()
            > 8 * 1024 * 1024
        {
            return Err("request result exceeds 8 MiB".into());
        }
        Ok(results)
    }

    fn with_authorizer(
        &self,
        callback: unsafe extern "C" fn(
            *mut c_void,
            c_int,
            *const c_char,
            *const c_char,
            *const c_char,
            *const c_char,
        ) -> c_int,
    ) -> Authorizer<'_> {
        unsafe {
            ffi::sqlite3_set_authorizer(self.raw, Some(callback), self.authorization_context());
        }
        Authorizer(self)
    }

    fn prepare_at(&self, sql: *const c_char) -> Result<(Statement, *const c_char), String> {
        let mut raw = ptr::null_mut();
        let mut tail = ptr::null();
        let rc = unsafe { ffi::sqlite3_prepare_v2(self.raw, sql, -1, &mut raw, &mut tail) };
        let statement = Statement(raw);
        if rc != ffi::SQLITE_OK {
            return Err(self.statement_error(rc));
        }
        Ok((statement, tail))
    }

    fn prepare_single(&self, sql: &CStr) -> Result<Statement, String> {
        let (statement, tail) = self.prepare_at(sql.as_ptr())?;
        if statement.0.is_null() {
            return Err("request statement is empty".into());
        }
        if has_sql_tail(unsafe { CStr::from_ptr(tail) }.to_bytes()) {
            return Err("each request statement must contain exactly one SQL statement".into());
        }
        Ok(statement)
    }

    pub(crate) fn http_describe(&self, sql: &str) -> Result<Description, String> {
        let _execution = self.execution_guard(sql)?;
        let _authorizer = self.with_authorizer(describe_authorizer);
        let sql = CString::new(sql).map_err(|_| "SQL contains NUL")?;
        let statement = self.prepare_single(&sql)?;
        let raw = statement.0;
        let params = (1..=unsafe { ffi::sqlite3_bind_parameter_count(raw) })
            .map(|index| string_at(unsafe { ffi::sqlite3_bind_parameter_name(raw, index) }))
            .collect();
        Ok(Description {
            params,
            cols: column_info(raw),
            is_explain: unsafe { ffi::sqlite3_stmt_isexplain(raw) != 0 },
            is_readonly: unsafe { ffi::sqlite3_stmt_readonly(raw) != 0 },
        })
    }

    pub(crate) fn http_statement(
        &self,
        sql: &str,
        params: &[SqlValue],
        named: &[(String, SqlValue)],
        want_rows: bool,
        budget: &mut ResultBudget,
    ) -> Result<QueryResult, (&'static str, String)> {
        let with_code = |error| (self.http_error_code(), error);
        let execution = self.execution_guard(sql).map_err(with_code)?;
        let sql = CString::new(sql).map_err(|_| ("INVALID_ARGUMENT", "SQL contains NUL".into()))?;
        let statement = self.prepare_single(&sql).map_err(with_code)?;
        let returning_write = want_rows
            && unsafe {
                ffi::sqlite3_stmt_readonly(statement.0) == 0
                    && ffi::sqlite3_stmt_isexplain(statement.0) == 0
                    && ffi::sqlite3_column_count(statement.0) > 0
            };
        if !returning_write {
            return self
                .run_prepared(&statement, params, named, want_rows, budget)
                .map_err(with_code);
        }

        // SQLite may commit a write with RETURNING when its statement is
        // finalized, even if converting the returned rows failed. Keep the
        // write inside a savepoint until the complete result has been checked.
        self.exec_cstr(c"SAVEPOINT granatum_http_result", None)
            .map_err(with_code)?;
        let result = self
            .run_prepared(&statement, params, named, want_rows, budget)
            .map_err(with_code);
        drop(statement);
        drop(execution);
        let result = result.and_then(|result| {
            self.exec_cstr(c"RELEASE granatum_http_result", None)
                .map_err(with_code)?;
            Ok(result)
        });
        if result.is_err()
            && !self.is_autocommit()
            && self
                .exec_cstr(c"ROLLBACK TO granatum_http_result", None)
                .is_ok()
        {
            let _ = self.exec_cstr(c"RELEASE granatum_http_result", None);
        }
        result
    }

    fn run_single(
        &self,
        sql: &str,
        params: &[SqlValue],
        named: &[(String, SqlValue)],
        want_rows: bool,
        budget: &mut ResultBudget,
    ) -> Result<QueryResult, String> {
        let sql = CString::new(sql).map_err(|_| "SQL contains NUL")?;
        let statement = self.prepare_single(&sql)?;
        self.run_prepared(&statement, params, named, want_rows, budget)
    }

    /// A single statement on a clean writer connection. A fallback is possible
    /// before execution, including a schema-driven reprepare at first step.
    /// Arbitrary session SQL keeps its fresh-connection semantics.
    pub(crate) fn try_stateless_d1(
        &self,
        input: &crate::model::request::SqlStatement,
        object_rows: bool,
    ) -> Result<Option<Vec<QueryResult>>, String> {
        self.reset_d1_counters()?;
        self.stateless_d1(input, object_rows, false)
    }

    fn reset_d1_counters(&self) -> Result<(), String> {
        unsafe extern "C" {
            fn granatum_reset_d1_counters(db: *mut ffi::sqlite3) -> c_int;
        }
        check(
            self.raw,
            unsafe { granatum_reset_d1_counters(self.raw) },
            "reset idle D1 counters",
        )
    }

    fn stateless_d1(
        &self,
        input: &SqlStatement,
        object_rows: bool,
        in_request: bool,
    ) -> Result<Option<Vec<QueryResult>>, String> {
        const MAX_CACHED_STMTS: usize = 16;
        let (stmt, cached) = {
            let _execution = self.execution_guard(&input.sql)?;
            let _authorization = self.with_authorizer(stateless_authorizer);
            let cached = {
                let mut cache = self.d1_stmt_cache.borrow_mut();
                cache
                    .iter()
                    .position(|(sql, _)| sql == &input.sql)
                    .and_then(|pos| cache.remove(pos))
                    .map(|(_, stmt)| stmt)
            };
            if let Some(raw) = cached {
                unsafe {
                    ffi::sqlite3_reset(raw);
                    ffi::sqlite3_clear_bindings(raw);
                }
                (Statement(raw), true)
            } else {
                let sql = CString::new(input.sql.as_str()).map_err(|_| "SQL contains NUL")?;
                let mut raw = ptr::null_mut();
                let mut tail = ptr::null();
                let rc = unsafe {
                    ffi::sqlite3_prepare_v3(
                        self.raw,
                        sql.as_ptr(),
                        -1,
                        ffi::SQLITE_PREPARE_NO_VTAB | ffi::SQLITE_PREPARE_PERSISTENT,
                        &mut raw,
                        &mut tail,
                    )
                };
                let stmt = Statement(raw);
                if rc != ffi::SQLITE_OK && !deterministic_sql_error(rc) {
                    return Err(self.statement_error(rc));
                }
                if rc != ffi::SQLITE_OK
                    || raw.is_null()
                    || has_sql_tail(unsafe { CStr::from_ptr(tail) }.to_bytes())
                {
                    return Ok(None);
                }
                (stmt, false)
            }
        };
        let readonly = unsafe { ffi::sqlite3_stmt_readonly(stmt.0) != 0 };
        let mut budget = ResultBudget {
            object_rows,
            ..ResultBudget::default()
        };
        let own_transaction = !readonly && !in_request;
        if own_transaction {
            self.exec("BEGIN")?;
        }
        let result = (|| {
            let _execution = self.execution_guard(&input.sql)?;
            let _authorization = self.with_authorizer(stateless_authorizer);
            let before = unsafe { ffi::sqlite3_total_changes64(self.raw) };
            let result = self.run_prepared(&stmt, &input.params, &[], true, &mut budget);
            // sqlite3_step can recompile a cached statement after schema
            // changes. A trigger/view denied by the pool policy must be
            // compiled under the normal batch policy, never recorded as a
            // client rejection. Check before authorizer teardown or rollback.
            if cached
                && result.is_err()
                && self.http_error_code() == "SQLITE_AUTH"
                && budget.rows == 0
                && unsafe { ffi::sqlite3_total_changes64(self.raw) } == before
                && (!in_request || !self.is_autocommit())
            {
                return Ok(None);
            }
            result.map(Some)
        })();
        if own_transaction {
            if matches!(result, Ok(Some(_))) {
                self.exec("COMMIT")?;
            } else if !self.is_autocommit() {
                self.exec("ROLLBACK")?;
            }
        }
        let Some(result) = result? else {
            // Drop the old statement. The caller owns the one batch retry.
            return Ok(None);
        };
        // Keep the statement cached for reuse only when execution completed cleanly.
        unsafe {
            ffi::sqlite3_reset(stmt.0);
            ffi::sqlite3_clear_bindings(stmt.0);
        }
        let raw = stmt.0;
        std::mem::forget(stmt);
        let mut cache = self.d1_stmt_cache.borrow_mut();
        while cache.len() >= MAX_CACHED_STMTS {
            if let Some((_, old)) = cache.pop_front() {
                unsafe {
                    ffi::sqlite3_finalize(old);
                }
            }
        }
        cache.push_back((input.sql.clone(), raw));
        Ok(Some(vec![result]))
    }

    pub(crate) fn http_atomic_batch(
        &self,
        inputs: &[crate::model::request::SqlStatement],
        object_rows: bool,
    ) -> Result<Vec<QueryResult>, String> {
        self.exec("BEGIN")?;
        let results = self.http_batch_statements(inputs, object_rows);
        match results.and_then(|results| {
            self.exec("COMMIT")?;
            Ok(results)
        }) {
            Ok(results) => Ok(results),
            Err(error) => {
                if !self.is_autocommit() {
                    let _ = self.exec("ROLLBACK");
                }
                Err(error)
            }
        }
    }

    fn http_batch_statements(
        &self,
        inputs: &[SqlStatement],
        object_rows: bool,
    ) -> Result<Vec<QueryResult>, String> {
        let _authorizer = self.with_authorizer(batch_authorizer);
        let mut budget = ResultBudget {
            object_rows,
            ..ResultBudget::default()
        };
        let mut results = Vec::new();
        for input in inputs {
            let _execution = self.execution_guard(&input.sql)?;
            let sql = CString::new(input.sql.as_str()).map_err(|_| "SQL contains NUL")?;
            let mut tail = sql.as_ptr();
            let mut bound = 0;
            while unsafe { *tail } != 0 {
                let (statement, next) = self.prepare_at(tail)?;
                tail = next;
                if !statement.0.is_null() {
                    if results.len() >= 1024 {
                        return Err("request exceeds 1024 SQL statements".into());
                    }
                    let end = bound + statement.parameter_count();
                    let params = input
                        .params
                        .get(bound..end)
                        .ok_or("SQL parameter count mismatch")?;
                    results.push(self.run_prepared(&statement, params, &[], true, &mut budget)?);
                    bound = end;
                }
            }
            if bound != input.params.len() {
                return Err("SQL parameter count mismatch".into());
            }
        }
        if results.is_empty() {
            return Err("request contains no SQL statements".into());
        }
        Ok(results)
    }

    fn run_prepared(
        &self,
        statement: &Statement,
        params: &[SqlValue],
        named: &[(String, SqlValue)],
        want_rows: bool,
        budget: &mut ResultBudget,
    ) -> Result<QueryResult, String> {
        let raw = statement.0;
        let count = statement.parameter_count();
        if params.len() > count {
            return Err("SQL parameter count mismatch".into());
        }
        let mut values = vec![None; count];
        for (slot, value) in values.iter_mut().zip(params) {
            *slot = Some(value);
        }
        for (name, value) in named {
            let index = bind_index(raw, name)?;
            values[index - 1] = Some(value);
        }
        let started = std::time::Instant::now();
        for (index, value) in values.into_iter().enumerate() {
            let i = (index + 1) as c_int;
            let value = value.ok_or("SQL parameter count mismatch")?;
            // SQLITE_STATIC: input owns bytes until this statement is finalized.
            let rc = unsafe {
                match value {
                    SqlValue::Null => ffi::sqlite3_bind_null(raw, i),
                    SqlValue::Integer(v) => ffi::sqlite3_bind_int64(raw, i, *v),
                    SqlValue::Real(v) => ffi::sqlite3_bind_double(raw, i, *v),
                    SqlValue::Text(v) => ffi::sqlite3_bind_text(
                        raw,
                        i,
                        v.as_ptr().cast(),
                        c_int::try_from(v.len()).map_err(|_| "SQL parameter too large")?,
                        ffi::SQLITE_STATIC(),
                    ),
                    SqlValue::Blob(v) => ffi::sqlite3_bind_blob(
                        raw,
                        i,
                        v.as_ptr().cast(),
                        c_int::try_from(v.len()).map_err(|_| "SQL parameter too large")?,
                        ffi::SQLITE_STATIC(),
                    ),
                }
            };
            if rc != ffi::SQLITE_OK {
                return Err(self.statement_error(rc));
            }
        }
        let columns = unsafe { ffi::sqlite3_column_count(raw) };
        let cols = column_info(raw);
        budget.add_bytes(
            cols.iter()
                .map(|c| c.name.len() + c.decltype.as_ref().map_or(0, String::len))
                .sum(),
        )?;
        let row_keys = if budget.object_rows {
            cols.iter()
                .map(|col| json_str_byte_len(&col.name) + 2)
                .sum()
        } else {
            0
        };
        let mut rows = Vec::new();
        let changes_before = unsafe { ffi::sqlite3_total_changes64(self.raw) };
        let durable = crate::sqlite::durable_statement::Execution::begin(&self._runtime);
        loop {
            let rc = unsafe { ffi::sqlite3_step(raw) };
            if rc == ffi::SQLITE_DONE {
                break;
            }
            if rc != ffi::SQLITE_ROW {
                return Err(self.statement_error(rc));
            }
            if !want_rows {
                continue;
            }
            budget.rows += 1;
            if budget.rows > 10_000 {
                return Err("request result exceeds 10000 rows".into());
            }
            budget.add_bytes(row_keys)?;
            let mut row = Vec::new();
            for i in 0..columns {
                let value = unsafe {
                    match ffi::sqlite3_column_type(raw, i) {
                        ffi::SQLITE_INTEGER => SqlValue::Integer(ffi::sqlite3_column_int64(raw, i)),
                        ffi::SQLITE_FLOAT => {
                            let v = ffi::sqlite3_column_double(raw, i);
                            if !v.is_finite() {
                                return Err("non-finite result".into());
                            }
                            SqlValue::Real(v)
                        }
                        kind @ (ffi::SQLITE_TEXT | ffi::SQLITE_BLOB) => {
                            let pointer = if kind == ffi::SQLITE_TEXT {
                                ffi::sqlite3_column_text(raw, i).cast::<u8>()
                            } else {
                                ffi::sqlite3_column_blob(raw, i).cast::<u8>()
                            };
                            let len = ffi::sqlite3_column_bytes(raw, i) as usize;
                            if len > 8 * 1024 * 1024 {
                                return Err("request result value exceeds 8 MiB".into());
                            }
                            if pointer.is_null()
                                && (len != 0 || ffi::sqlite3_errcode(self.raw) == ffi::SQLITE_NOMEM)
                            {
                                self.retryable_failure.set(true);
                                return Err("SQLite result allocation failed".into());
                            }
                            let bytes = if len == 0 {
                                &[][..]
                            } else {
                                std::slice::from_raw_parts(pointer, len)
                            };
                            if kind == ffi::SQLITE_TEXT {
                                SqlValue::Text(
                                    std::str::from_utf8(bytes)
                                        .map_err(|_| {
                                            "SQL text result is not UTF-8; cast it to BLOB"
                                        })?
                                        .to_owned(),
                                )
                            } else {
                                SqlValue::Blob(bytes.to_vec())
                            }
                        }
                        ffi::SQLITE_NULL => SqlValue::Null,
                        _ => return Err("invalid SQL value type".into()),
                    }
                };
                budget.add_bytes(json_value_byte_len(&value))?;
                row.push(value);
            }
            rows.push(row);
        }

        if !durable.confirmed() {
            self.check_request_session()?;
        }
        let changed_rows = unsafe { ffi::sqlite3_total_changes64(self.raw) } - changes_before;
        Ok(QueryResult {
            cols,
            rows,
            changed_rows,
            last_insert_rowid: (changed_rows > 0)
                .then(|| unsafe { ffi::sqlite3_last_insert_rowid(self.raw) }),
            duration_ms: started.elapsed().as_secs_f64() * 1000.0,
        })
    }

    pub(crate) fn http_error_code(&self) -> &'static str {
        match unsafe { ffi::sqlite3_extended_errcode(self.raw) } {
            ffi::SQLITE_CONSTRAINT_UNIQUE => "SQLITE_CONSTRAINT_UNIQUE",
            ffi::SQLITE_CONSTRAINT_PRIMARYKEY => "SQLITE_CONSTRAINT_PRIMARYKEY",
            ffi::SQLITE_CONSTRAINT_FOREIGNKEY => "SQLITE_CONSTRAINT_FOREIGNKEY",
            ffi::SQLITE_CONSTRAINT_NOTNULL => "SQLITE_CONSTRAINT_NOTNULL",
            rc => match rc & 255 {
                ffi::SQLITE_BUSY => "SQLITE_BUSY",
                ffi::SQLITE_LOCKED => "SQLITE_LOCKED",
                ffi::SQLITE_CONSTRAINT => "SQLITE_CONSTRAINT",
                ffi::SQLITE_INTERRUPT => "SQLITE_INTERRUPT",
                ffi::SQLITE_AUTH => "SQLITE_AUTH",
                ffi::SQLITE_READONLY => "SQLITE_READONLY",
                ffi::SQLITE_IOERR => "SQLITE_IOERR",
                _ => "SQLITE_ERROR",
            },
        }
    }
}

// Do not prepare a second statement just to check for trailing SQL: some
// SQLite PRAGMA setters take effect during preparation.
fn has_sql_tail(tail: &[u8]) -> bool {
    !skip_sql_trivia(tail).is_empty()
}

// Scheduling hint only. SQLite still parses, authorizes and locks every statement.
pub(crate) fn starts_with_dml(sql: &str) -> bool {
    let sql = skip_sql_trivia(sql.as_bytes());
    let end = sql
        .iter()
        .position(|b| !b.is_ascii_alphabetic())
        .unwrap_or(sql.len());
    [b"insert".as_slice(), b"update", b"delete", b"replace"]
        .iter()
        .any(|word| sql[..end].eq_ignore_ascii_case(word))
}

fn skip_sql_trivia(mut tail: &[u8]) -> &[u8] {
    loop {
        match tail {
            [] => return tail,
            [byte, rest @ ..] if byte.is_ascii_whitespace() || *byte == b';' => tail = rest,
            [b'-', b'-', rest @ ..] => {
                tail = rest
                    .iter()
                    .position(|byte| *byte == b'\n')
                    .map_or(&[], |i| &rest[i + 1..]);
            }
            [b'/', b'*', rest @ ..] => {
                tail = rest
                    .windows(2)
                    .position(|bytes| bytes == b"*/")
                    .map_or(&[], |i| &rest[i + 2..]);
            }
            _ => return tail,
        }
    }
}

unsafe extern "C" fn stateless_authorizer(
    _: *mut c_void,
    action: c_int,
    _: *const c_char,
    _: *const c_char,
    db: *const c_char,
    source: *const c_char,
) -> c_int {
    if !source.is_null() {
        return ffi::SQLITE_DENY;
    }
    match action {
        ffi::SQLITE_SELECT => ffi::SQLITE_OK,
        ffi::SQLITE_READ | ffi::SQLITE_INSERT | ffi::SQLITE_UPDATE | ffi::SQLITE_DELETE
            if !db.is_null() && unsafe { CStr::from_ptr(db) }.to_bytes() == b"main" =>
        {
            ffi::SQLITE_OK
        }
        _ => ffi::SQLITE_DENY,
    }
}

unsafe extern "C" fn batch_authorizer(
    context: *mut c_void,
    action: c_int,
    a: *const c_char,
    b: *const c_char,
    db: *const c_char,
    source: *const c_char,
) -> c_int {
    if matches!(action, ffi::SQLITE_TRANSACTION | ffi::SQLITE_SAVEPOINT) {
        return ffi::SQLITE_DENY;
    }
    unsafe { storage_pragma_authorizer(context, action, a, b, db, source) }
}

fn bind_index(raw: *mut ffi::sqlite3_stmt, name: &str) -> Result<usize, String> {
    let prefixed = name.starts_with([':', '@', '$', '?']);
    for prefix in if prefixed {
        &[""][..]
    } else {
        &[":", "@", "$"][..]
    } {
        let name =
            CString::new(format!("{prefix}{name}")).map_err(|_| "parameter name contains NUL")?;
        let index = unsafe { ffi::sqlite3_bind_parameter_index(raw, name.as_ptr()) };
        if index != 0 {
            return Ok(index as usize);
        }
    }
    Err(format!("unknown SQL parameter {name}"))
}

fn string_at(pointer: *const c_char) -> Option<String> {
    (!pointer.is_null()).then(|| {
        unsafe { CStr::from_ptr(pointer) }
            .to_string_lossy()
            .into_owned()
    })
}

fn column_info(raw: *mut ffi::sqlite3_stmt) -> Vec<Column> {
    (0..unsafe { ffi::sqlite3_column_count(raw) })
        .map(|index| Column {
            name: string_at(unsafe { ffi::sqlite3_column_name(raw, index) }).unwrap_or_default(),
            decltype: string_at(unsafe { ffi::sqlite3_column_decltype(raw, index) }),
        })
        .collect()
}

#[derive(serde::Serialize)]
pub(crate) struct Column {
    pub name: String,
    pub decltype: Option<String>,
}

pub(crate) struct Description {
    pub params: Vec<Option<String>>,
    pub cols: Vec<Column>,
    pub is_explain: bool,
    pub is_readonly: bool,
}

pub(crate) struct QueryResult {
    pub cols: Vec<Column>,
    pub rows: Vec<Vec<SqlValue>>,
    pub changed_rows: i64,
    pub last_insert_rowid: Option<i64>,
    pub duration_ms: f64,
}

#[derive(Default)]
pub(crate) struct ResultBudget {
    bytes: usize,
    rows: usize,
    object_rows: bool,
}
impl ResultBudget {
    pub(crate) fn add_bytes(&mut self, bytes: usize) -> Result<(), String> {
        if self.bytes.saturating_add(bytes) > 8 * 1024 * 1024 {
            return Err("request result exceeds 8 MiB".into());
        }
        self.bytes += bytes;
        Ok(())
    }
}

#[inline]
fn json_str_byte_len(s: &str) -> usize {
    let mut len = 2 + s.len();
    for b in s.bytes() {
        match b {
            b'"' | b'\\' | b'\x08' | b'\x0c' | b'\n' | b'\r' | b'\t' => len += 1,
            0..=0x1f => len += 5,
            _ => {}
        }
    }
    len
}

#[inline]
fn json_value_byte_len(value: &SqlValue) -> usize {
    match value {
        SqlValue::Null => 4,
        SqlValue::Integer(n) => {
            let mut v = n.unsigned_abs();
            let mut digits = usize::from(*n < 0) + 1;
            while v >= 10 {
                v /= 10;
                digits += 1;
            }
            digits
        }
        SqlValue::Real(v) => {
            let mut buf = [0u8; 32];
            let mut cursor = std::io::Cursor::new(&mut buf[..]);
            if serde_json::to_writer(&mut cursor, v).is_ok() {
                cursor.position() as usize
            } else {
                24
            }
        }
        SqlValue::Text(s) => json_str_byte_len(s),
        SqlValue::Blob(bytes) => {
            if bytes.is_empty() {
                2
            } else {
                let mut len = 1; // '['
                for &b in bytes {
                    len += if b >= 100 {
                        4
                    } else if b >= 10 {
                        3
                    } else {
                        2
                    };
                }
                len // trailing comma slot equals ']'
            }
        }
    }
}

#[test]
fn only_deterministic_sqlite_failures_are_replayable() {
    for rc in [
        ffi::SQLITE_IOERR_READ,
        ffi::SQLITE_FULL,
        ffi::SQLITE_BUSY,
        ffi::SQLITE_LOCKED,
        ffi::SQLITE_INTERRUPT,
        ffi::SQLITE_NOMEM,
        ffi::SQLITE_READONLY,
        ffi::SQLITE_PROTOCOL,
    ] {
        assert!(!deterministic_sql_error(rc), "{rc}");
    }
    for rc in [
        ffi::SQLITE_ERROR,
        ffi::SQLITE_AUTH,
        ffi::SQLITE_CONSTRAINT_FOREIGNKEY,
        ffi::SQLITE_TOOBIG,
    ] {
        assert!(deterministic_sql_error(rc), "{rc}");
    }
}
