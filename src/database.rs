use crate::ffi;
use crate::store::Runtime;
use crate::vfs::VFS_NAME;
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::fs;
use std::io::{self, Read};
use std::ptr;
use std::sync::Arc;

pub struct Database {
    raw: *mut ffi::sqlite3,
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
            ffi::sqlite3_result_error(context, c"poc_assert expects 2 arguments".as_ptr(), -1)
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
            ffi::sqlite3_result_error(context, c"poc_storage_stat expects 1 argument".as_ptr(), -1)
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
    _: *const c_char,
    _: *const c_char,
) -> c_int {
    if action != ffi::SQLITE_PRAGMA || argument_one.is_null() {
        return ffi::SQLITE_OK;
    }
    let name = unsafe { CStr::from_ptr(argument_one) }.to_bytes();
    let mutating = !argument_two.is_null();
    let always_forbidden = name.eq_ignore_ascii_case(b"wal_checkpoint");
    let storage_setting = [
        b"synchronous".as_slice(),
        b"journal_mode".as_slice(),
        b"wal_autocheckpoint".as_slice(),
        b"locking_mode".as_slice(),
        b"page_size".as_slice(),
        b"auto_vacuum".as_slice(),
        b"mmap_size".as_slice(),
    ]
    .iter()
    .any(|candidate| name.eq_ignore_ascii_case(candidate));
    if always_forbidden || (mutating && storage_setting) {
        ffi::SQLITE_DENY
    } else {
        ffi::SQLITE_OK
    }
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
    pub fn open(runtime: &Arc<Runtime>) -> Result<Self, String> {
        let path = CString::new(runtime.anchor_path.to_string_lossy().as_bytes())
            .map_err(|_| "database path contains NUL".to_string())?;
        let mut raw = ptr::null_mut();
        let rc = unsafe {
            ffi::sqlite3_open_v2(
                path.as_ptr(),
                &mut raw,
                ffi::SQLITE_OPEN_READWRITE | ffi::SQLITE_OPEN_CREATE | ffi::SQLITE_OPEN_NOMUTEX,
                VFS_NAME.as_ptr(),
            )
        };
        check(raw, rc, "open database")?;
        let database = Self { raw };
        let rc = unsafe {
            ffi::sqlite3_db_config(
                raw,
                ffi::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
                1 as c_int,
                ptr::null_mut::<c_int>(),
            )
        };
        check(raw, rc, "disable checkpoint on close")?;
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
                    c"poc_assert".as_ptr(),
                    2,
                    ffi::SQLITE_UTF8 | ffi::SQLITE_DETERMINISTIC,
                    ptr::null_mut(),
                    Some(assert_function),
                    None,
                    None,
                    None,
                )
            },
            "register poc_assert",
        )?;
        check(
            raw,
            unsafe {
                ffi::sqlite3_create_function_v2(
                    raw,
                    c"poc_commit_lsn".as_ptr(),
                    0,
                    ffi::SQLITE_UTF8,
                    Arc::as_ptr(runtime).cast_mut().cast::<c_void>(),
                    Some(commit_lsn_function),
                    None,
                    None,
                    None,
                )
            },
            "register poc_commit_lsn",
        )?;
        check(
            raw,
            unsafe {
                ffi::sqlite3_create_function_v2(
                    raw,
                    c"poc_storage_stat".as_ptr(),
                    1,
                    ffi::SQLITE_UTF8,
                    Arc::as_ptr(runtime).cast_mut().cast::<c_void>(),
                    Some(storage_stat_function),
                    None,
                    None,
                    None,
                )
            },
            "register poc_storage_stat",
        )?;
        Ok(database)
    }

    pub fn exec(&self, sql: &str) -> Result<(), String> {
        self.exec_with_callback(sql, None)
    }

    fn exec_with_callback(
        &self,
        sql: &str,
        callback: Option<
            unsafe extern "C" fn(*mut c_void, c_int, *mut *mut c_char, *mut *mut c_char) -> c_int,
        >,
    ) -> Result<(), String> {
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
            unsafe {
                ffi::sqlite3_close(self.raw);
            }
            self.raw = ptr::null_mut();
        }
    }
}

pub fn run_script(runtime: &Arc<Runtime>, path: &str) -> Result<(), String> {
    let database = Database::open(runtime)?;
    let sql = fs::read_to_string(path).map_err(|error| format!("read {path}: {error}"))?;
    database.exec(&sql)?;
    database.verify_parameter_binding()?;
    if database.query_text("PRAGMA quick_check")?.as_deref() != Some("ok") {
        return Err("quick_check failed".to_string());
    }
    drop(database);
    Ok(())
}

pub fn run_stdin(runtime: &Arc<Runtime>) -> Result<(), String> {
    let database = Database::open(runtime)?;
    let mut sql = String::new();
    io::stdin()
        .read_to_string(&mut sql)
        .map_err(|error| error.to_string())?;
    database.exec_printing(&sql)
}
