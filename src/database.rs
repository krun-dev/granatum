use crate::ffi;
use crate::store::Runtime;
use crate::vfs::RegisteredVfs;
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::fs;
use std::io::{self, Read};
use std::os::unix::ffi::OsStrExt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;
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

#[derive(Debug, Default)]
struct ProgressState {
    active: Mutex<Option<ActiveExecution>>,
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
        *active = Some(ActiveExecution {
            callbacks_remaining: limits.callback_budget(),
            deadline,
        });
        drop(active);
        Ok(ExecutionGuard { state: self })
    }

    fn interrupt_now(&self) -> bool {
        let mut active = self
            .active
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(budget) = active.as_mut() else {
            return true;
        };
        if Instant::now() >= budget.deadline || budget.callbacks_remaining <= 1 {
            return true;
        }
        budget.callbacks_remaining -= 1;
        false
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
    limits_enabled: bool,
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

unsafe extern "C" fn storage_pragma_authorizer(
    _: *mut c_void,
    action: c_int,
    argument_one: *const c_char,
    argument_two: *const c_char,
    database_name: *const c_char,
    _: *const c_char,
) -> c_int {
    // A Runtime represents exactly one database stream. ATTACH (and VACUUM,
    // which SQLite implements using an internal attached database) must not
    // open a second MAIN_DB through the same storage context.
    if matches!(action, ffi::SQLITE_ATTACH | ffi::SQLITE_DETACH) {
        return ffi::SQLITE_DENY;
    }
    if action != ffi::SQLITE_PRAGMA || argument_one.is_null() {
        return ffi::SQLITE_OK;
    }
    let name = unsafe { CStr::from_ptr(argument_one) }.to_bytes();
    let mutating = !argument_two.is_null();
    // TEMP cache tuning is not part of the durable database format and the
    // integration gate deliberately forces a small cache to exercise spill.
    // Keep it user-configurable only within a tiny hard bound: otherwise a
    // tenant could bypass the TEMP-file quota by requesting an enormous
    // in-memory temp pager. Main-database cache tuning remains server-owned.
    if mutating && name.eq_ignore_ascii_case(b"cache_size") {
        let is_temp = !database_name.is_null()
            && unsafe { CStr::from_ptr(database_name) }
                .to_bytes()
                .eq_ignore_ascii_case(b"temp");
        let value = unsafe { CStr::from_ptr(argument_two) }
            .to_str()
            .ok()
            .and_then(|value| value.parse::<i64>().ok());
        let bounded = matches!(value, Some(-64..=-1) | Some(0..=16));
        return if is_temp && bounded {
            ffi::SQLITE_OK
        } else {
            ffi::SQLITE_DENY
        };
    }
    let always_forbidden = name.eq_ignore_ascii_case(b"wal_checkpoint");
    let storage_setting = [
        b"synchronous".as_slice(),
        b"journal_mode".as_slice(),
        b"wal_autocheckpoint".as_slice(),
        b"locking_mode".as_slice(),
        b"page_size".as_slice(),
        b"auto_vacuum".as_slice(),
        b"mmap_size".as_slice(),
        b"journal_size_limit".as_slice(),
        b"checkpoint_fullfsync".as_slice(),
        b"fullfsync".as_slice(),
        b"temp_store".as_slice(),
        b"temp_store_directory".as_slice(),
        b"data_store_directory".as_slice(),
        b"writable_schema".as_slice(),
        b"trusted_schema".as_slice(),
        b"legacy_file_format".as_slice(),
        b"cache_size".as_slice(),
        b"soft_heap_limit".as_slice(),
        b"hard_heap_limit".as_slice(),
        b"threads".as_slice(),
    ]
    .iter()
    .any(|candidate| name.eq_ignore_ascii_case(candidate));
    if always_forbidden || (mutating && storage_setting) {
        ffi::SQLITE_DENY
    } else {
        ffi::SQLITE_OK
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
        runtime.prepare_database_session()?;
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
            progress: Box::new(ProgressState::default()),
            limits_enabled: false,
        };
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
        check(
            raw,
            unsafe { ffi::sqlite3_busy_timeout(raw, 5_000) },
            "busy timeout",
        )?;
        check(
            raw,
            unsafe {
                ffi::sqlite3_set_authorizer(raw, Some(storage_pragma_authorizer), ptr::null_mut())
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
        Ok(database)
    }

    pub fn exec(&self, sql: &str) -> Result<(), String> {
        self.exec_with_callback(sql, None)
    }

    fn execution_guard(&self, sql: &str) -> Result<Option<ExecutionGuard<'_>>, String> {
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
            return Err(format!("query SQL: rc={rc}: {message}"));
        }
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
            self.progress.clear();
            unsafe {
                ffi::sqlite3_progress_handler(self.raw, 0, None, ptr::null_mut());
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

pub fn run_stdin(vfs: &Arc<RegisteredVfs>) -> Result<(), String> {
    let database = Database::open(vfs)?;
    let mut sql = String::new();
    io::stdin()
        .read_to_string(&mut sql)
        .map_err(|error| error.to_string())?;
    database.exec_printing(&sql)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::WalIdentityV1;
    use crate::store::RuntimeConfig;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::mpsc;
    use std::thread;

    struct TestRoots(PathBuf);

    impl TestRoots {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(1);
            let path = std::env::temp_dir().join(format!(
                "granatum-multi-vfs-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestRoots {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn runtime_config(db_id: &str, storage_shard_id: u64) -> RuntimeConfig {
        RuntimeConfig::new_unsafe_local(
            WalIdentityV1 {
                tenant_id: "vfs-test-tenant".to_string(),
                db_id: db_id.to_string(),
                timeline_id: "main".to_string(),
                storage_shard_id,
                shard_incarnation: 1,
                placement_epoch: 1,
            },
            "vfs-test-cluster".to_string(),
        )
        .unwrap()
    }

    #[test]
    fn temp_cache_pragma_is_allowed_only_within_the_platform_bound() {
        let authorize = |database: &CStr, value: &CStr| unsafe {
            storage_pragma_authorizer(
                ptr::null_mut(),
                ffi::SQLITE_PRAGMA,
                c"cache_size".as_ptr(),
                value.as_ptr(),
                database.as_ptr(),
                ptr::null(),
            )
        };
        assert_eq!(authorize(c"temp", c"-64"), ffi::SQLITE_OK);
        assert_eq!(authorize(c"temp", c"16"), ffi::SQLITE_OK);
        assert_eq!(authorize(c"temp", c"-65"), ffi::SQLITE_DENY);
        assert_eq!(authorize(c"temp", c"17"), ffi::SQLITE_DENY);
        assert_eq!(authorize(c"main", c"16"), ffi::SQLITE_DENY);
    }

    #[test]
    fn two_registered_vfs_instances_do_not_cross_route_or_dangle() {
        let roots = TestRoots::new();
        let runtime_one =
            Arc::new(Runtime::open(roots.0.join("one"), runtime_config("db-one", 101)).unwrap());
        let runtime_two =
            Arc::new(Runtime::open(roots.0.join("two"), runtime_config("db-two", 102)).unwrap());
        let vfs_one = Arc::new(RegisteredVfs::new(runtime_one.clone()).unwrap());
        let vfs_two = Arc::new(RegisteredVfs::new(runtime_two.clone()).unwrap());
        assert_ne!(vfs_one.name(), vfs_two.name());

        let (writer_one_ready, wait_for_writer_one) = mpsc::channel();
        let (start_writer_one, writer_one_start) = mpsc::channel();
        let writer_one_vfs = vfs_one.clone();
        let writer_one = thread::spawn(move || -> Result<(), String> {
            let database = Database::open(&writer_one_vfs)?;
            writer_one_ready
                .send(())
                .map_err(|error| error.to_string())?;
            writer_one_start.recv().map_err(|error| error.to_string())?;
            database.exec("CREATE TABLE isolated(value TEXT); INSERT INTO isolated VALUES('one');")
        });
        let (writer_two_ready, wait_for_writer_two) = mpsc::channel();
        let (start_writer_two, writer_two_start) = mpsc::channel();
        let writer_two_vfs = vfs_two.clone();
        let writer_two = thread::spawn(move || -> Result<(), String> {
            let database = Database::open(&writer_two_vfs)?;
            writer_two_ready
                .send(())
                .map_err(|error| error.to_string())?;
            writer_two_start.recv().map_err(|error| error.to_string())?;
            database.exec("CREATE TABLE isolated(value TEXT); INSERT INTO isolated VALUES('two');")
        });
        let one_is_ready = wait_for_writer_one.recv();
        let two_is_ready = wait_for_writer_two.recv();
        let _ = start_writer_one.send(());
        let _ = start_writer_two.send(());
        one_is_ready.unwrap();
        two_is_ready.unwrap();
        let writer_one_result = writer_one.join().unwrap();
        let writer_two_result = writer_two.join().unwrap();
        assert!(
            writer_one_result.is_ok(),
            "writer one failed: {writer_one_result:?}; state={:?}",
            runtime_one.lock_state()
        );
        assert!(
            writer_two_result.is_ok(),
            "writer two failed: {writer_two_result:?}; state={:?}",
            runtime_two.lock_state()
        );

        let database_one = Database::open(&vfs_one).unwrap();
        let database_two = Database::open(&vfs_two).unwrap();
        assert_eq!(
            database_one
                .query_text("SELECT value FROM isolated")
                .unwrap(),
            Some("one".to_string())
        );
        assert_eq!(
            database_two
                .query_text("SELECT value FROM isolated")
                .unwrap(),
            Some("two".to_string())
        );
        assert_eq!(
            database_one.query_text("PRAGMA trusted_schema").unwrap(),
            Some("0".to_string())
        );
        assert!(database_one.exec("PRAGMA trusted_schema=ON").is_err());
        assert!(database_one
            .exec("ATTACH DATABASE ':memory:' AS forbidden")
            .is_err());
        assert!(database_one
            .exec("SELECT load_extension('forbidden')")
            .is_err());

        // Database owns both dependencies. Dropping the caller's handles in
        // the adversarial order cannot invalidate UDF or VFS callback data.
        drop(vfs_one);
        drop(runtime_one);
        database_one
            .exec("INSERT INTO isolated VALUES('still-alive')")
            .unwrap();
        assert_eq!(
            database_one
                .query_text("SELECT count(*) FROM isolated")
                .unwrap(),
            Some("2".to_string())
        );
        assert!(database_one
            .query_text("SELECT granatum_commit_lsn()")
            .unwrap()
            .is_some_and(|lsn| lsn.parse::<u64>().is_ok_and(|lsn| lsn > 0)));
        drop(database_one);
        drop(database_two);
        drop(vfs_two);
        drop(runtime_two);
    }

    #[test]
    fn execution_limits_bound_sql_values_and_vm_work() {
        let roots = TestRoots::new();
        let runtime = Arc::new(
            Runtime::open(roots.0.join("limits"), runtime_config("db-limits", 103)).unwrap(),
        );
        let vfs = Arc::new(RegisteredVfs::new(runtime).unwrap());
        let limits = ExecutionLimits {
            max_value_bytes: 1_024,
            max_sql_bytes: 512,
            max_vm_steps: 1_000,
            progress_interval_ops: 1,
            max_execution_time: Duration::from_secs(10),
            ..ExecutionLimits::default()
        };
        let database = Database::open_with_limits(&vfs, limits).unwrap();

        assert_eq!(
            database.query_text("SELECT 42").unwrap(),
            Some("42".to_string())
        );
        let oversized_value = database
            .query_text("SELECT length(randomblob(2048))")
            .unwrap_err();
        assert!(
            oversized_value.contains("too big") || oversized_value.contains("rc=18"),
            "unexpected oversized-value error: {oversized_value}"
        );
        let oversized_sql = format!("SELECT 1 /*{}*/", "x".repeat(600));
        assert!(database
            .query_text(&oversized_sql)
            .unwrap_err()
            .contains("SQL text exceeds"));

        let interrupted = database
            .query_text(
                "WITH RECURSIVE count(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM count WHERE x<1000000) SELECT sum(x) FROM count",
            )
            .unwrap_err();
        assert!(
            interrupted.contains("interrupted")
                || interrupted.contains(&format!("rc={}", ffi::SQLITE_INTERRUPT)),
            "unexpected VM-budget error: {interrupted}"
        );
        // An interrupted request must not poison the next request's budget.
        assert_eq!(
            database.query_text("SELECT 7").unwrap(),
            Some("7".to_string())
        );
    }

    #[test]
    fn progress_deadline_is_fail_closed_and_context_is_stable() {
        let limits = ExecutionLimits {
            max_execution_time: Duration::from_nanos(1),
            max_vm_steps: u64::MAX,
            progress_interval_ops: 1,
            ..ExecutionLimits::default()
        };
        let progress = Box::new(ProgressState::default());
        let guard = progress.arm(&limits).unwrap();
        std::thread::sleep(Duration::from_millis(1));
        let context = (&*progress as *const ProgressState)
            .cast_mut()
            .cast::<c_void>();
        assert_eq!(unsafe { progress_callback(context) }, 1);
        drop(guard);
        assert_eq!(unsafe { progress_callback(context) }, 1);
    }
}
