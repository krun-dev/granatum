//! 服务拥有事务边界，查重覆盖全部 SQL 及类型化参数。
use super::*;
use crate::model::request::{RequestOutcome, SqlRequest, SqlValue, StatementResult};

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
impl Drop for Statement {
    fn drop(&mut self) {
        unsafe {
            ffi::sqlite3_finalize(self.0);
        }
    }
}
struct Authorizer(*mut ffi::sqlite3);
impl Drop for Authorizer {
    fn drop(&mut self) {
        unsafe {
            ffi::sqlite3_set_authorizer(self.0, Some(storage_pragma_authorizer), ptr::null_mut());
        }
    }
}
unsafe extern "C" fn request_authorizer(
    context: *mut c_void,
    action: c_int,
    a: *const c_char,
    b: *const c_char,
    db: *const c_char,
    source: *const c_char,
) -> c_int {
    if matches!(
        action,
        ffi::SQLITE_TRANSACTION | ffi::SQLITE_SAVEPOINT | ffi::SQLITE_PRAGMA
    ) {
        return ffi::SQLITE_DENY;
    }
    unsafe { storage_pragma_authorizer(context, action, a, b, db, source) }
}
impl Database {
    pub fn execute_request(&self, request: &SqlRequest) -> Result<RequestOutcome, String> {
        let token = request.token()?;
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
            .unwrap_or_else(|e| e.into_inner()) =
            Some((std::thread::current().id(), token.clone()));
        let _context = Context(runtime);
        let results = match self.request_statements(request) {
            Ok(results) => results,
            Err(error) => {
                self.exec("ROLLBACK")
                    .map_err(|e| format!("OutcomeUnknown: rollback failed: {e}"))?;
                let mut end = error.len().min(2048);
                while !error.is_char_boundary(end) {
                    end -= 1;
                }
                let receipt = runtime
                    .client_request_rpc(token, Some(Some(error[..end].to_owned())))?
                    .ok_or("missing rejected request receipt")?;
                crate::support::failpoint::crash("request-after-receipt");
                return Ok(RequestOutcome {
                    replayed: false,
                    receipt,
                    results: Vec::new(),
                });
            }
        };
        if let Err(error) = self.exec("COMMIT") {
            let _ = self.exec("ROLLBACK");
            return Err(format!(
                "OutcomeUnknown: commit failed; retry the same key: {error}"
            ));
        }
        crate::support::failpoint::crash("request-after-commit");
        let receipt = match runtime.client_request_rpc(token.clone(), None)? {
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
    fn request_statements(&self, request: &SqlRequest) -> Result<Vec<StatementResult>, String> {
        let sql_text = request
            .statements
            .iter()
            .map(|s| s.sql.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        let _execution = self.execution_guard(&sql_text)?;
        unsafe {
            ffi::sqlite3_set_authorizer(self.raw, Some(request_authorizer), ptr::null_mut());
        }
        let _authorizer = Authorizer(self.raw);
        let mut results = Vec::new();
        let mut total_rows = 0usize;
        let mut total_bytes = 0usize;
        for input in &request.statements {
            let sql = CString::new(input.sql.as_str()).map_err(|_| "SQL contains NUL")?;
            let mut raw = ptr::null_mut();
            let mut tail = ptr::null();
            let rc =
                unsafe { ffi::sqlite3_prepare_v2(self.raw, sql.as_ptr(), -1, &mut raw, &mut tail) };
            let statement = Statement(raw);
            if rc != ffi::SQLITE_OK {
                return Err(sqlite_message(self.raw, rc));
            }
            if raw.is_null() {
                return Err("request statement is empty".into());
            }
            if !unsafe { CStr::from_ptr(tail) }
                .to_bytes()
                .iter()
                .all(u8::is_ascii_whitespace)
            {
                let mut extra = ptr::null_mut();
                let rc = unsafe {
                    ffi::sqlite3_prepare_v2(self.raw, tail, -1, &mut extra, ptr::null_mut())
                };
                let _extra = Statement(extra);
                if rc != ffi::SQLITE_OK {
                    return Err(sqlite_message(self.raw, rc));
                }
                if !extra.is_null() {
                    return Err(
                        "each request statement must contain exactly one SQL statement".into(),
                    );
                }
            }
            if unsafe { ffi::sqlite3_bind_parameter_count(raw) } as usize != input.params.len() {
                return Err("SQL parameter count mismatch".into());
            }
            for (index, value) in input.params.iter().enumerate() {
                let i = (index + 1) as c_int;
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
                            v.len() as c_int,
                            ffi::SQLITE_STATIC(),
                        ),
                        SqlValue::Blob(v) => ffi::sqlite3_bind_blob(
                            raw,
                            i,
                            v.as_ptr().cast(),
                            v.len() as c_int,
                            ffi::SQLITE_STATIC(),
                        ),
                    }
                };
                if rc != ffi::SQLITE_OK {
                    return Err(sqlite_message(self.raw, rc));
                }
            }
            let columns = unsafe { ffi::sqlite3_column_count(raw) };
            let mut names = Vec::new();
            for i in 0..columns {
                let name = unsafe { CStr::from_ptr(ffi::sqlite3_column_name(raw, i)) }
                    .to_string_lossy()
                    .into_owned();
                total_bytes += name.len();
                names.push(name);
            }
            let mut rows = Vec::new();
            let changes_before = unsafe { ffi::sqlite3_total_changes64(self.raw) };
            loop {
                let rc = unsafe { ffi::sqlite3_step(raw) };
                if rc == ffi::SQLITE_DONE {
                    break;
                }
                if rc != ffi::SQLITE_ROW {
                    return Err(sqlite_message(self.raw, rc));
                }
                total_rows += 1;
                if total_rows > 10_000 {
                    return Err("request result exceeds 10000 rows".into());
                }
                let mut row = Vec::new();
                for i in 0..columns {
                    let value = unsafe {
                        match ffi::sqlite3_column_type(raw, i) {
                            ffi::SQLITE_INTEGER => {
                                SqlValue::Integer(ffi::sqlite3_column_int64(raw, i))
                            }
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
                                if pointer.is_null() && len != 0 {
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
                    total_bytes += serde_json::to_vec(&value).map_err(|e| e.to_string())?.len();
                    if total_bytes > 8 * 1024 * 1024 {
                        return Err("request result exceeds 8 MiB".into());
                    }
                    row.push(value);
                }
                rows.push(row);
            }
            let changed_rows = unsafe { ffi::sqlite3_total_changes64(self.raw) } - changes_before;
            results.push(StatementResult {
                columns: names,
                rows,
                changed_rows,
            });
            drop(statement);
        }
        // Serialization is checked before COMMIT; response encoding cannot fail after ACK.
        if serde_json::to_vec(&results)
            .map_err(|e| e.to_string())?
            .len()
            > 8 * 1024 * 1024
        {
            return Err("request result exceeds 8 MiB".into());
        }
        Ok(results)
    }
}
