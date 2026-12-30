mod pragmas;
mod requests;
use crate::runtime::engine::Runtime;
use crate::sqlite::ffi;
use crate::sqlite::vfs::RegisteredVfs;
use pragmas::{storage_pragma_authorizer, AuthorizationState};
pub(crate) use requests::{starts_with_dml, Column, QueryResult, ResultBudget};
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionLimits {
    pub max_value_bytes: u32,
    pub max_sql_bytes: u32,
    pub max_columns: u32,
    pub max_expression_depth: u32,
    pub max_compound_selects: u32,
    pub max_vdbe_ops: u32,
    pub max_function_args: u32,
    pub max_like_pattern_bytes: u32,
    pub max_variable_number: u32,
    pub max_trigger_depth: u32,
    pub max_vm_steps: u64,
    pub max_execution_time: Duration,
    pub progress_interval_ops: u32,
}

impl Default for ExecutionLimits {
    fn default() -> Self {
        Self {
            max_value_bytes: 64 * 1024 * 1024,
            max_sql_bytes: 4 * 1024 * 1024,
            max_columns: 2_000,
            max_expression_depth: 1_000,
            max_compound_selects: 500,
            max_vdbe_ops: 50_000_000,
            max_function_args: 1_000,
            max_like_pattern_bytes: 50_000,
            max_variable_number: 32_766,
            max_trigger_depth: 1_000,
            max_vm_steps: 100_000_000,
            max_execution_time: Duration::from_secs(60),
            progress_interval_ops: 1_000,
        }
    }
}

impl ExecutionLimits {
    fn validate(&self) -> Result<(), String> {
        let integer_limits = [
            ("max_value_bytes", self.max_value_bytes),
            ("max_sql_bytes", self.max_sql_bytes),
            ("max_columns", self.max_columns),
            ("max_expression_depth", self.max_expression_depth),
            ("max_compound_selects", self.max_compound_selects),
            ("max_vdbe_ops", self.max_vdbe_ops),
            ("max_function_args", self.max_function_args),
            ("max_like_pattern_bytes", self.max_like_pattern_bytes),
            ("max_variable_number", self.max_variable_number),
            ("max_trigger_depth", self.max_trigger_depth),
            ("progress_interval_ops", self.progress_interval_ops),
        ];
        for (name, value) in integer_limits {
            if value == 0 || value > c_int::MAX as u32 {
                return Err(format!("execution limit {name} must fit a positive c_int"));
            }
        }
        if self.max_vm_steps == 0 || self.max_execution_time.is_zero() {
            return Err("VM step and execution-time limits must be positive".to_string());
        }
        if self.max_vm_steps < u64::from(self.progress_interval_ops) {
            return Err("VM step limit must be at least one progress-handler interval".to_string());
        }
        Ok(())
    }

    fn callback_budget(&self) -> u64 {
        let interval = u64::from(self.progress_interval_ops);
        self.max_vm_steps / interval + u64::from(!self.max_vm_steps.is_multiple_of(interval))
    }
}

#[derive(Debug)]
struct ActiveExecution {
    callbacks_remaining: u64,
    deadline: Instant,
}

#[derive(Debug)]
struct ProgressState {
    session: Arc<crate::runtime::engine::session::SessionClock>,
    active: Mutex<Option<ActiveExecution>>,
    interrupt_reason: AtomicU8,
}

impl ProgressState {
    fn arm(&self, limits: &ExecutionLimits) -> Result<ExecutionGuard<'_>, String> {
        let deadline = Instant::now()
            .checked_add(limits.max_execution_time)
            .ok_or_else(|| "execution deadline overflow".to_string())?;
        let mut active = self
            .active
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if active.is_some() {
            return Err("concurrent use of one SQLite connection is forbidden".to_string());
        }
        self.interrupt_reason.store(0, Ordering::Relaxed);
        *active = Some(ActiveExecution {
            callbacks_remaining: limits.callback_budget(),
            deadline,
        });
        drop(active);
        Ok(ExecutionGuard { state: self })
    }

    fn interrupt_now(&self) -> bool {
        if !self.session.valid() {
            self.interrupt_reason.store(1, Ordering::Relaxed);
            return true;
        }
        let mut active = self
            .active
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(budget) = active.as_mut() else {
            self.interrupt_reason.store(2, Ordering::Relaxed);
            return true;
        };
        if Instant::now() >= budget.deadline {
            self.interrupt_reason.store(3, Ordering::Relaxed);
            return true;
        }
        if budget.callbacks_remaining <= 1 {
            self.interrupt_reason.store(4, Ordering::Relaxed);
            return true;
        }
        budget.callbacks_remaining -= 1;
        false
    }

    fn reason(&self) -> &'static str {
        match self.interrupt_reason.load(Ordering::Relaxed) {
            1 => "WriterSession lease expired or fenced",
            2 => "execution budget was not armed",
            3 => "SQL execution deadline exceeded",
            4 => "SQL VM step budget exhausted",
            _ => "SQLite interruption",
        }
    }

    fn clear(&self) {
        *self
            .active
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    }
}

struct ExecutionGuard<'a> {
    state: &'a ProgressState,
}

impl Drop for ExecutionGuard<'_> {
    fn drop(&mut self) {
        self.state.clear();
    }
}

unsafe extern "C" fn progress_callback(context: *mut c_void) -> c_int {
    if context.is_null() {
        return 1;
    }
    let interrupted = catch_unwind(AssertUnwindSafe(|| {
        unsafe { &*context.cast::<ProgressState>() }.interrupt_now()
    }))
    .unwrap_or(true);
    c_int::from(interrupted)
}

pub struct Database {
    raw: *mut ffi::sqlite3,
    // These ownership edges make every callback user-data/context pointer
    // valid until sqlite3_close() has closed the last VFS file.
    _runtime: Arc<Runtime>,
    _vfs: Arc<RegisteredVfs>,
    limits: ExecutionLimits,
    progress: Box<ProgressState>,
    authorization: Box<AuthorizationState>,
    limits_enabled: bool,
    retryable_failure: Cell<bool>,
    d1_stmt_cache: RefCell<VecDeque<(String, *mut ffi::sqlite3_stmt)>>,
}

fn sqlite_message(db: *mut ffi::sqlite3, rc: c_int) -> String {
    unsafe {
        if db.is_null() {
            let text = ffi::sqlite3_errstr(rc);
            if text.is_null() {
                format!("SQLite error {rc}")
            } else {
                CStr::from_ptr(text).to_string_lossy().into_owned()
            }
        } else {
            CStr::from_ptr(ffi::sqlite3_errmsg(db))
                .to_string_lossy()
                .into_owned()
        }
    }
}

fn check(db: *mut ffi::sqlite3, rc: c_int, operation: &str) -> Result<(), String> {
    if rc == ffi::SQLITE_OK {
        Ok(())
    } else {
        Err(format!("{operation}: rc={rc}: {}", sqlite_message(db, rc)))
    }
}

unsafe extern "C" fn assert_function(
    context: *mut ffi::sqlite3_context,
    argc: c_int,
    argv: *mut *mut ffi::sqlite3_value,
) {
    if argc != 2 {
        unsafe {
            ffi::sqlite3_result_error(context, c"granatum_assert expects 2 arguments".as_ptr(), -1)
        };
        return;
    }
    let values = unsafe { std::slice::from_raw_parts(argv, 2) };
    if unsafe { ffi::sqlite3_value_int(values[0]) } == 0 {
        let message = unsafe { ffi::sqlite3_value_text(values[1]) };
        if message.is_null() {
            unsafe { ffi::sqlite3_result_error(context, c"assertion failed".as_ptr(), -1) };
        } else {
            unsafe { ffi::sqlite3_result_error(context, message.cast(), -1) };
        }
    } else {
        unsafe { ffi::sqlite3_result_int(context, 1) };
    }
}

unsafe extern "C" fn commit_lsn_function(
    context: *mut ffi::sqlite3_context,
    _: c_int,
    _: *mut *mut ffi::sqlite3_value,
) {
    let runtime = unsafe { &*(ffi::sqlite3_user_data(context).cast::<Runtime>()) };
    unsafe { ffi::sqlite3_result_int64(context, runtime.lock_state().commit_lsn as i64) };
}

unsafe extern "C" fn storage_stat_function(
    context: *mut ffi::sqlite3_context,
    argc: c_int,
    argv: *mut *mut ffi::sqlite3_value,
) {
    if argc != 1 {
        unsafe {
            ffi::sqlite3_result_error(
                context,
                c"granatum_storage_stat expects 1 argument".as_ptr(),
                -1,
            )
        };
        return;
    }
    let value = unsafe { *argv };
    let name = unsafe { ffi::sqlite3_value_text(value) };
    if name.is_null() {
        unsafe { ffi::sqlite3_result_error(context, c"unknown storage statistic".as_ptr(), -1) };
        return;
    }
    let Ok(name) = unsafe { CStr::from_ptr(name.cast()) }.to_str() else {
        unsafe { ffi::sqlite3_result_error(context, c"invalid storage statistic".as_ptr(), -1) };
        return;
    };
    let runtime = unsafe { &*(ffi::sqlite3_user_data(context).cast::<Runtime>()) };
    let Some(value) = runtime.storage_stat(name) else {
        unsafe { ffi::sqlite3_result_error(context, c"unknown storage statistic".as_ptr(), -1) };
        return;
    };
    unsafe {
        ffi::sqlite3_result_int64(context, i64::try_from(value).unwrap_or(i64::MAX));
    }
}

fn set_db_config(
    database: *mut ffi::sqlite3,
    option: c_int,
    enabled: bool,
    operation: &str,
) -> Result<(), String> {
    let expected = c_int::from(enabled);
    let mut actual: c_int = -1;
    let rc =
        unsafe { ffi::sqlite3_db_config(database, option, expected, &mut actual as *mut c_int) };
    check(database, rc, operation)?;
    if actual != expected {
        return Err(format!(
            "{operation}: SQLite reported state {actual}, expected {expected}"
        ));
    }
    Ok(())
}

fn set_sqlite_limit(
    database: *mut ffi::sqlite3,
    category: c_int,
    requested: u32,
    name: &str,
) -> Result<(), String> {
    let requested = c_int::try_from(requested)
        .map_err(|_| format!("SQLite limit {name} does not fit c_int"))?;
    unsafe { ffi::sqlite3_limit(database, category, requested) };
    let actual = unsafe { ffi::sqlite3_limit(database, category, -1) };
    if actual < 0 || actual > requested {
        return Err(format!(
            "SQLite limit {name} was not enforced: requested {requested}, actual {actual}"
        ));
    }
    Ok(())
}

fn apply_execution_limits(
    database: *mut ffi::sqlite3,
    limits: &ExecutionLimits,
) -> Result<(), String> {
    limits.validate()?;
    for (category, value, name) in [
        (
            ffi::SQLITE_LIMIT_LENGTH,
            limits.max_value_bytes,
            "value bytes",
        ),
        (
            ffi::SQLITE_LIMIT_SQL_LENGTH,
            limits.max_sql_bytes,
            "SQL bytes",
        ),
        (ffi::SQLITE_LIMIT_COLUMN, limits.max_columns, "columns"),
        (
            ffi::SQLITE_LIMIT_EXPR_DEPTH,
            limits.max_expression_depth,
            "expression depth",
        ),
        (
            ffi::SQLITE_LIMIT_COMPOUND_SELECT,
            limits.max_compound_selects,
            "compound selects",
        ),
        (
            ffi::SQLITE_LIMIT_VDBE_OP,
            limits.max_vdbe_ops,
            "VDBE operations",
        ),
        (
            ffi::SQLITE_LIMIT_FUNCTION_ARG,
            limits.max_function_args,
            "function arguments",
        ),
        (
            ffi::SQLITE_LIMIT_LIKE_PATTERN_LENGTH,
            limits.max_like_pattern_bytes,
            "LIKE pattern bytes",
        ),
        (
            ffi::SQLITE_LIMIT_VARIABLE_NUMBER,
            limits.max_variable_number,
            "bound variables",
        ),
        (
            ffi::SQLITE_LIMIT_TRIGGER_DEPTH,
            limits.max_trigger_depth,
            "trigger depth",
        ),
    ] {
        set_sqlite_limit(database, category, value, name)?;
    }
    set_sqlite_limit(
        database,
        ffi::SQLITE_LIMIT_ATTACHED,
        0,
        "attached databases",
    )?;
    set_sqlite_limit(
        database,
        ffi::SQLITE_LIMIT_WORKER_THREADS,
        0,
        "worker threads",
    )?;
    Ok(())
}

unsafe extern "C" fn capture_text(
    context: *mut c_void,
    count: c_int,
    values: *mut *mut c_char,
    _: *mut *mut c_char,
) -> c_int {
    if count > 0 {
        let value = unsafe { *values };
        if !value.is_null() {
            let output = unsafe { &mut *(context.cast::<Option<String>>()) };
            *output = Some(
                unsafe { CStr::from_ptr(value) }
                    .to_string_lossy()
                    .into_owned(),
            );
        }
    }
    0
}

unsafe extern "C" fn print_rows(
    _: *mut c_void,
    count: c_int,
    values: *mut *mut c_char,
    _: *mut *mut c_char,
) -> c_int {
    let result = std::panic::catch_unwind(|| {
        let values = unsafe { std::slice::from_raw_parts(values, count as usize) };
        let mut columns = Vec::with_capacity(values.len());
        for value in values {
            if value.is_null() {
                columns.push(String::new());
            } else {
                columns.push(
                    unsafe { CStr::from_ptr(*value) }
                        .to_string_lossy()
                        .into_owned(),
                );
            }
        }
        println!("{}", columns.join("|"));
    });
    c_int::from(result.is_err())
}

impl Database {
    pub fn open(vfs: &Arc<RegisteredVfs>) -> Result<Self, String> {
        Self::open_with_limits(vfs, ExecutionLimits::default())
    }

    pub fn open_with_limits(
        vfs: &Arc<RegisteredVfs>,
        limits: ExecutionLimits,
    ) -> Result<Self, String> {
        limits.validate()?;
        // The Runtime is derived from the VFS instead of accepted as an
        // independent argument. This makes a mismatched Runtime/VFS pair
        // impossible to construct and keeps both callback owners alive.
        let runtime = vfs.runtime().clone();
        let path = CString::new(runtime.anchor_path.as_os_str().as_bytes())
            .map_err(|_| "database path contains NUL".to_string())?;
        let mut raw = ptr::null_mut();
        let rc = unsafe {
            ffi::sqlite3_open_v2(
                path.as_ptr(),
                &mut raw,
                ffi::SQLITE_OPEN_READWRITE | ffi::SQLITE_OPEN_CREATE | ffi::SQLITE_OPEN_NOMUTEX,
                vfs.name().as_ptr(),
            )
        };
        if let Err(error) = check(raw, rc, "open database") {
            if !raw.is_null() {
                unsafe { ffi::sqlite3_close(raw) };
            }
            return Err(error);
        }
        let mut database = Self {
            raw,
            _runtime: runtime.clone(),
            _vfs: vfs.clone(),
            limits,
            progress: Box::new(ProgressState {
                session: runtime.session_clock(),
                active: Mutex::new(None),
                interrupt_reason: AtomicU8::new(0),
            }),
            authorization: Box::new(AuthorizationState::new(raw)),
            limits_enabled: false,
            retryable_failure: Cell::new(false),
            d1_stmt_cache: RefCell::new(VecDeque::new()),
        };
        check(
            raw,
            unsafe { super::durable_statement::install(raw, &runtime) },
            "install durable statement tracking",
        )?;
        // Concurrent connections may contend while their first PRAGMA opens the WAL.
        check(
            raw,
            unsafe { ffi::sqlite3_busy_timeout(raw, 5_000) },
            "busy timeout",
        )?;
        set_db_config(
            raw,
            ffi::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
            true,
            "disable checkpoint on close",
        )?;
        set_db_config(
            raw,
            ffi::SQLITE_DBCONFIG_DEFENSIVE,
            true,
            "enable defensive mode",
        )?;
        set_db_config(
            raw,
            ffi::SQLITE_DBCONFIG_TRUSTED_SCHEMA,
            false,
            "disable trusted schema",
        )?;
        set_db_config(
            raw,
            ffi::SQLITE_DBCONFIG_ENABLE_LOAD_EXTENSION,
            false,
            "disable extension loading",
        )?;
        set_db_config(
            raw,
            ffi::SQLITE_DBCONFIG_ENABLE_ATTACH_CREATE,
            false,
            "disable attached database creation",
        )?;
        set_db_config(
            raw,
            ffi::SQLITE_DBCONFIG_ENABLE_ATTACH_WRITE,
            false,
            "disable attached database writes",
        )?;
        let mut persist_wal = 1 as c_int;
        let rc = unsafe {
            ffi::sqlite3_file_control(
                raw,
                c"main".as_ptr(),
                ffi::SQLITE_FCNTL_PERSIST_WAL,
                (&mut persist_wal as *mut c_int).cast::<c_void>(),
            )
        };
        check(raw, rc, "enable persistent WAL")?;

        if runtime.lock_state().bootstrapping {
            database.exec("PRAGMA page_size=4096; PRAGMA journal_mode=WAL;")?;
            runtime.lock_state().bootstrapping = false;
        }
        let journal_mode = database.query_text("PRAGMA journal_mode")?;
        if journal_mode.as_deref() != Some("wal") {
            return Err(format!("database is not in WAL mode: {journal_mode:?}"));
        }
        database.exec(
            "PRAGMA synchronous=FULL;\
             PRAGMA wal_autocheckpoint=0;\
             PRAGMA mmap_size=0;\
             PRAGMA temp_store=FILE;",
        )?;
        for (pragma, expected) in [
            ("PRAGMA page_size", "4096"),
            ("PRAGMA synchronous", "2"),
            ("PRAGMA wal_autocheckpoint", "0"),
            ("PRAGMA mmap_size", "0"),
            ("PRAGMA temp_store", "1"),
        ] {
            let actual = database.query_text(pragma)?;
            if actual.as_deref() != Some(expected) {
                return Err(format!(
                    "storage pragma {pragma} is {actual:?}, expected {expected}"
                ));
            }
        }
        let mmap_bytes = std::env::var("GRANATUM_COMPUTE_MMAP_BYTES")
            .map_or(Ok(0), |v| v.parse::<u64>().map_err(|e| e.to_string()))?;
        if mmap_bytes > i64::MAX as u64 {
            return Err("Compute mmap limit overflows SQLite".into());
        }
        if mmap_bytes > 0 {
            database.exec(&format!("PRAGMA mmap_size={mmap_bytes}"))?;
        }
        check(
            raw,
            unsafe {
                ffi::sqlite3_set_authorizer(
                    raw,
                    Some(storage_pragma_authorizer),
                    database.authorization_context(),
                )
            },
            "lock storage-critical pragmas",
        )?;
        check(
            raw,
            unsafe {
                ffi::sqlite3_create_function_v2(
                    raw,
                    c"granatum_assert".as_ptr(),
                    2,
                    ffi::SQLITE_UTF8 | ffi::SQLITE_DETERMINISTIC,
                    ptr::null_mut(),
                    Some(assert_function),
                    None,
                    None,
                    None,
                )
            },
            "register granatum_assert",
        )?;
        check(
            raw,
            unsafe {
                ffi::sqlite3_create_function_v2(
                    raw,
                    c"granatum_commit_lsn".as_ptr(),
                    0,
                    ffi::SQLITE_UTF8,
                    Arc::as_ptr(&runtime).cast_mut().cast::<c_void>(),
                    Some(commit_lsn_function),
                    None,
                    None,
                    None,
                )
            },
            "register granatum_commit_lsn",
        )?;
        check(
            raw,
            unsafe {
                ffi::sqlite3_create_function_v2(
                    raw,
                    c"granatum_storage_stat".as_ptr(),
                    1,
                    ffi::SQLITE_UTF8,
                    Arc::as_ptr(&runtime).cast_mut().cast::<c_void>(),
                    Some(storage_stat_function),
                    None,
                    None,
                    None,
                )
            },
            "register granatum_storage_stat",
        )?;
        apply_execution_limits(raw, &database.limits)?;
        unsafe {
            ffi::sqlite3_progress_handler(
                raw,
                database.limits.progress_interval_ops as c_int,
                Some(progress_callback),
                (&*database.progress as *const ProgressState)
                    .cast_mut()
                    .cast::<c_void>(),
            );
        }
        database.limits_enabled = true;
        if runtime
            .wal_rotation_due(std::time::Duration::ZERO)
            .is_some()
        {
            runtime.try_wal_maintenance(|| database.checkpoint_and_reset())?;
        }
        Ok(database)
    }

    /// Maintenance must never discard an explicit transaction.
    /// Internal maintenance bypasses the SQL authorizer, preserving business PRAGMA guards.
    #[cfg(test)]
    pub(crate) fn storage_test_sql(&self, sql: &str) -> Result<(), String> {
        let attached = unsafe { ffi::sqlite3_limit(self.raw, ffi::SQLITE_LIMIT_ATTACHED, 1) };
        unsafe { ffi::sqlite3_set_authorizer(self.raw, None, ptr::null_mut()) };
        let result = self.exec(sql);
        unsafe {
            ffi::sqlite3_limit(self.raw, ffi::SQLITE_LIMIT_ATTACHED, attached);
        }
        unsafe {
            ffi::sqlite3_set_authorizer(
                self.raw,
                Some(storage_pragma_authorizer),
                self.authorization_context(),
            )
        };
        result
    }

    #[cfg(test)]
    pub(crate) fn release_pager(&self) {
        assert_eq!(
            unsafe { ffi::sqlite3_db_release_memory(self.raw) },
            ffi::SQLITE_OK
        );
    }

    /// A reused D1 handle can outpace the shared background checkpoint sweep.
    /// Try before starting the next request, while this handle is in autocommit.
    /// Readers and another checkpointer may keep the current WAL generation live.
    pub(crate) fn relieve_wal_pressure(&self) -> Result<(), String> {
        if !self._runtime.wal_headroom_is_low() {
            return Ok(());
        }
        self._runtime
            .try_wal_maintenance(|| self.checkpoint_and_reset())?;
        Ok(())
    }

    pub(crate) fn checkpoint_and_reset(&self) -> Result<bool, String> {
        let (rc, log, backfill) = {
            let _stage =
                crate::support::rotation::stage(crate::support::rotation::Stage::Checkpoint);
            self.passive_checkpoint()
        };
        if rc & 0xff == ffi::SQLITE_BUSY {
            return Ok(false);
        }
        check(self.raw, rc, "native WAL checkpoint")?;
        if log < 0 || log != backfill {
            return Ok(false);
        }
        self.try_reset_wal()
    }

    pub fn checkpoint(&self) -> Result<(i32, i32), String> {
        let (rc, log, backfill) = self.passive_checkpoint();
        check(self.raw, rc, "native WAL checkpoint")?;
        Ok((log, backfill))
    }

    fn passive_checkpoint(&self) -> (c_int, i32, i32) {
        let salt = self._runtime.lock_state().wal_salt;
        let mut log = 0;
        let mut backfill = 0;
        let rc = unsafe {
            ffi::sqlite3_wal_checkpoint_v2(
                self.raw,
                c"main".as_ptr(),
                ffi::SQLITE_CHECKPOINT_PASSIVE,
                &mut log,
                &mut backfill,
            )
        };
        if rc == ffi::SQLITE_OK {
            self._runtime.checkpoint_progress(salt, log, backfill);
        }
        (rc, log, backfill)
    }

    /// Try native TRUNCATE without waiting for readers or closing connections.
    /// SQLITE_BUSY is normal: a pinned reader can still need the WAL read marks.
    pub(crate) fn try_reset_wal(&self) -> Result<bool, String> {
        unsafe {
            ffi::sqlite3_busy_timeout(self.raw, 0);
        }
        let rc = unsafe {
            ffi::sqlite3_wal_checkpoint_v2(
                self.raw,
                c"main".as_ptr(),
                3,
                ptr::null_mut(),
                ptr::null_mut(),
            )
        };
        unsafe {
            ffi::sqlite3_busy_timeout(self.raw, 5_000);
        }
        if rc == ffi::SQLITE_BUSY {
            return Ok(false);
        }
        check(self.raw, rc, "native WAL reset")?;
        Ok(true)
    }

    pub fn is_autocommit(&self) -> bool {
        unsafe { ffi::sqlite3_get_autocommit(self.raw) != 0 }
    }

    pub fn exec(&self, sql: &str) -> Result<(), String> {
        self.exec_with_callback(sql, None)
    }

    fn authorization_context(&self) -> *mut c_void {
        (&*self.authorization as *const AuthorizationState)
            .cast_mut()
            .cast()
    }

    fn authorized_message(&self, fallback: String) -> String {
        self.authorization.take_error().unwrap_or(fallback)
    }

    fn execution_guard(&self, sql: &str) -> Result<Option<ExecutionGuard<'_>>, String> {
        self.check_request_session()?;
        self.authorization.take_error();
        if !self.limits_enabled {
            return Ok(None);
        }
        if sql.len() > self.limits.max_sql_bytes as usize {
            return Err(format!(
                "SQL text exceeds the {} byte request limit",
                self.limits.max_sql_bytes
            ));
        }
        self.progress.arm(&self.limits).map(Some)
    }

    fn exec_with_callback(
        &self,
        sql: &str,
        callback: Option<
            unsafe extern "C" fn(*mut c_void, c_int, *mut *mut c_char, *mut *mut c_char) -> c_int,
        >,
    ) -> Result<(), String> {
        let _execution = self.execution_guard(sql)?;
        let sql = CString::new(sql).map_err(|_| "SQL contains NUL".to_string())?;
        self.exec_cstr(&sql, callback)
    }

    fn exec_cstr(
        &self,
        sql: &CStr,
        callback: Option<
            unsafe extern "C" fn(*mut c_void, c_int, *mut *mut c_char, *mut *mut c_char) -> c_int,
        >,
    ) -> Result<(), String> {
        let durable = super::durable_statement::Execution::begin(&self._runtime);
        let mut error = ptr::null_mut();
        let rc = unsafe {
            ffi::sqlite3_exec(
                self.raw,
                sql.as_ptr(),
                callback,
                ptr::null_mut(),
                &mut error,
            )
        };
        if rc == ffi::SQLITE_OK {
            if !durable.confirmed() {
                self._runtime.check_session()?;
            }
            return Ok(());
        }
        let message = if error.is_null() {
            sqlite_message(self.raw, rc)
        } else {
            let message = unsafe { CStr::from_ptr(error) }
                .to_string_lossy()
                .into_owned();
            unsafe { ffi::sqlite3_free(error.cast::<c_void>()) };
            message
        };
        let message = if rc == ffi::SQLITE_INTERRUPT {
            format!("{message} ({})", self.progress.reason())
        } else {
            message
        };
        let message = self.authorized_message(message);
        Err(format!("execute SQL: rc={rc}: {message}"))
    }

    pub fn exec_printing(&self, sql: &str) -> Result<(), String> {
        self.exec_with_callback(sql, Some(print_rows))
    }

    pub fn query_text(&self, sql: &str) -> Result<Option<String>, String> {
        let _execution = self.execution_guard(sql)?;
        let sql = CString::new(sql).map_err(|_| "SQL contains NUL".to_string())?;
        let mut value = None;
        let mut error = ptr::null_mut();
        let rc = unsafe {
            ffi::sqlite3_exec(
                self.raw,
                sql.as_ptr(),
                Some(capture_text),
                (&mut value as *mut Option<String>).cast::<c_void>(),
                &mut error,
            )
        };
        if rc != ffi::SQLITE_OK {
            let message = if error.is_null() {
                sqlite_message(self.raw, rc)
            } else {
                let message = unsafe { CStr::from_ptr(error) }
                    .to_string_lossy()
                    .into_owned();
                unsafe { ffi::sqlite3_free(error.cast::<c_void>()) };
                message
            };
            let message = if rc == ffi::SQLITE_INTERRUPT {
                format!("{message} ({})", self.progress.reason())
            } else {
                message
            };
            let message = self.authorized_message(message);
            return Err(format!("query SQL: rc={rc}: {message}"));
        }
        self._runtime.check_session()?;
        Ok(value)
    }

    pub fn verify_parameter_binding(&self) -> Result<(), String> {
        let _execution = self.execution_guard("SELECT ?1 + ?2")?;
        let mut statement = ptr::null_mut();
        let rc = unsafe {
            ffi::sqlite3_prepare_v2(
                self.raw,
                c"SELECT ?1 + ?2".as_ptr(),
                -1,
                &mut statement,
                ptr::null_mut(),
            )
        };
        check(self.raw, rc, "prepare parameter probe")?;
        let result = (|| {
            check(
                self.raw,
                unsafe { ffi::sqlite3_bind_int(statement, 1, 20) },
                "bind parameter 1",
            )?;
            check(
                self.raw,
                unsafe { ffi::sqlite3_bind_int(statement, 2, 22) },
                "bind parameter 2",
            )?;
            if unsafe { ffi::sqlite3_step(statement) } != ffi::SQLITE_ROW
                || unsafe { ffi::sqlite3_column_int(statement, 0) } != 42
            {
                return Err("parameter binding probe failed".to_string());
            }
            Ok(())
        })();
        let finalize = unsafe { ffi::sqlite3_finalize(statement) };
        result?;
        check(self.raw, finalize, "finalize parameter probe")
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        if !self.raw.is_null() {
            for (_, stmt) in self.d1_stmt_cache.get_mut().drain(..) {
                unsafe {
                    ffi::sqlite3_finalize(stmt);
                }
            }
            self.progress.clear();
            unsafe {
                ffi::sqlite3_progress_handler(self.raw, 0, None, ptr::null_mut());
                ffi::sqlite3_set_authorizer(self.raw, None, ptr::null_mut());
            }
            let rc = unsafe { ffi::sqlite3_close(self.raw) };
            if rc != ffi::SQLITE_OK {
                // sqlite3_close() leaves the handle and all open VFS files
                // alive when a statement escaped. Drop cannot report that
                // error, so retain one owner of every callback target. A
                // bounded leak on an internal lifetime bug is preferable to
                // freeing Runtime/VFS memory that SQLite may still call.
                std::mem::forget(self._runtime.clone());
                std::mem::forget(self._vfs.clone());
            }
            self.raw = ptr::null_mut();
        }
    }
}

pub fn run_script(vfs: &Arc<RegisteredVfs>, path: &str) -> Result<(), String> {
    let database = Database::open(vfs)?;
    let sql = fs::read_to_string(path).map_err(|error| format!("read {path}: {error}"))?;
    database.exec(&sql)?;
    database.verify_parameter_binding()?;
    if database.query_text("PRAGMA quick_check")?.as_deref() != Some("ok") {
        return Err("quick_check failed".to_string());
    }
    drop(database);
    Ok(())
}

#[cfg(test)]
mod tests;
