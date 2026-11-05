#![allow(non_camel_case_types, non_snake_case)]

use std::ffi::{c_char, c_int, c_uchar, c_void};

pub type sqlite3_int64 = i64;
pub type sqlite3_uint64 = u64;
pub type sqlite3_filename = *const c_char;
pub type sqlite3_syscall_ptr = Option<unsafe extern "C" fn()>;

#[repr(C)]
pub struct sqlite3 {
    _unused: [u8; 0],
}

#[repr(C)]
pub struct sqlite3_stmt {
    _unused: [u8; 0],
}

#[repr(C)]
pub struct sqlite3_context {
    _unused: [u8; 0],
}

#[repr(C)]
pub struct sqlite3_value {
    _unused: [u8; 0],
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct sqlite3_file {
    pub pMethods: *const sqlite3_io_methods,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct sqlite3_io_methods {
    pub iVersion: c_int,
    pub xClose: Option<unsafe extern "C" fn(*mut sqlite3_file) -> c_int>,
    pub xRead:
        Option<unsafe extern "C" fn(*mut sqlite3_file, *mut c_void, c_int, sqlite3_int64) -> c_int>,
    pub xWrite: Option<
        unsafe extern "C" fn(*mut sqlite3_file, *const c_void, c_int, sqlite3_int64) -> c_int,
    >,
    pub xTruncate: Option<unsafe extern "C" fn(*mut sqlite3_file, sqlite3_int64) -> c_int>,
    pub xSync: Option<unsafe extern "C" fn(*mut sqlite3_file, c_int) -> c_int>,
    pub xFileSize: Option<unsafe extern "C" fn(*mut sqlite3_file, *mut sqlite3_int64) -> c_int>,
    pub xLock: Option<unsafe extern "C" fn(*mut sqlite3_file, c_int) -> c_int>,
    pub xUnlock: Option<unsafe extern "C" fn(*mut sqlite3_file, c_int) -> c_int>,
    pub xCheckReservedLock: Option<unsafe extern "C" fn(*mut sqlite3_file, *mut c_int) -> c_int>,
    pub xFileControl: Option<unsafe extern "C" fn(*mut sqlite3_file, c_int, *mut c_void) -> c_int>,
    pub xSectorSize: Option<unsafe extern "C" fn(*mut sqlite3_file) -> c_int>,
    pub xDeviceCharacteristics: Option<unsafe extern "C" fn(*mut sqlite3_file) -> c_int>,
    pub xShmMap: Option<
        unsafe extern "C" fn(*mut sqlite3_file, c_int, c_int, c_int, *mut *mut c_void) -> c_int,
    >,
    pub xShmLock: Option<unsafe extern "C" fn(*mut sqlite3_file, c_int, c_int, c_int) -> c_int>,
    pub xShmBarrier: Option<unsafe extern "C" fn(*mut sqlite3_file)>,
    pub xShmUnmap: Option<unsafe extern "C" fn(*mut sqlite3_file, c_int) -> c_int>,
    pub xFetch: Option<
        unsafe extern "C" fn(*mut sqlite3_file, sqlite3_int64, c_int, *mut *mut c_void) -> c_int,
    >,
    pub xUnfetch:
        Option<unsafe extern "C" fn(*mut sqlite3_file, sqlite3_int64, *mut c_void) -> c_int>,
}

#[repr(C)]
#[derive(Copy, Clone)]
pub struct sqlite3_vfs {
    pub iVersion: c_int,
    pub szOsFile: c_int,
    pub mxPathname: c_int,
    pub pNext: *mut sqlite3_vfs,
    pub zName: *const c_char,
    pub pAppData: *mut c_void,
    pub xOpen: Option<
        unsafe extern "C" fn(
            *mut sqlite3_vfs,
            sqlite3_filename,
            *mut sqlite3_file,
            c_int,
            *mut c_int,
        ) -> c_int,
    >,
    pub xDelete: Option<unsafe extern "C" fn(*mut sqlite3_vfs, *const c_char, c_int) -> c_int>,
    pub xAccess:
        Option<unsafe extern "C" fn(*mut sqlite3_vfs, *const c_char, c_int, *mut c_int) -> c_int>,
    pub xFullPathname:
        Option<unsafe extern "C" fn(*mut sqlite3_vfs, *const c_char, c_int, *mut c_char) -> c_int>,
    pub xDlOpen: Option<unsafe extern "C" fn(*mut sqlite3_vfs, *const c_char) -> *mut c_void>,
    pub xDlError: Option<unsafe extern "C" fn(*mut sqlite3_vfs, c_int, *mut c_char)>,
    pub xDlSym: Option<
        unsafe extern "C" fn(*mut sqlite3_vfs, *mut c_void, *const c_char) -> sqlite3_syscall_ptr,
    >,
    pub xDlClose: Option<unsafe extern "C" fn(*mut sqlite3_vfs, *mut c_void)>,
    pub xRandomness: Option<unsafe extern "C" fn(*mut sqlite3_vfs, c_int, *mut c_char) -> c_int>,
    pub xSleep: Option<unsafe extern "C" fn(*mut sqlite3_vfs, c_int) -> c_int>,
    pub xCurrentTime: Option<unsafe extern "C" fn(*mut sqlite3_vfs, *mut f64) -> c_int>,
    pub xGetLastError: Option<unsafe extern "C" fn(*mut sqlite3_vfs, c_int, *mut c_char) -> c_int>,
    pub xCurrentTimeInt64:
        Option<unsafe extern "C" fn(*mut sqlite3_vfs, *mut sqlite3_int64) -> c_int>,
    pub xSetSystemCall:
        Option<unsafe extern "C" fn(*mut sqlite3_vfs, *const c_char, sqlite3_syscall_ptr) -> c_int>,
    pub xGetSystemCall:
        Option<unsafe extern "C" fn(*mut sqlite3_vfs, *const c_char) -> sqlite3_syscall_ptr>,
    pub xNextSystemCall:
        Option<unsafe extern "C" fn(*mut sqlite3_vfs, *const c_char) -> *const c_char>,
}

pub const SQLITE_OK: c_int = 0;
pub const SQLITE_NOMEM: c_int = 7;
pub const SQLITE_READONLY: c_int = 8;
#[cfg(test)]
pub const SQLITE_INTERRUPT: c_int = 9;
pub const SQLITE_IOERR: c_int = 10;
pub const SQLITE_CORRUPT: c_int = 11;
pub const SQLITE_NOTFOUND: c_int = 12;
pub const SQLITE_FULL: c_int = 13;
pub const SQLITE_CANTOPEN: c_int = 14;
pub const SQLITE_ROW: c_int = 100;
pub const SQLITE_DONE: c_int = 101;
pub const SQLITE_DENY: c_int = 1;
pub const SQLITE_BUSY: c_int = 5;
pub const SQLITE_PRAGMA: c_int = 19;

pub const SQLITE_IOERR_READ: c_int = 266;
pub const SQLITE_IOERR_SHORT_READ: c_int = 522;
pub const SQLITE_IOERR_WRITE: c_int = 778;
pub const SQLITE_IOERR_FSYNC: c_int = 1034;
pub const SQLITE_IOERR_TRUNCATE: c_int = 1546;
pub const SQLITE_IOERR_FSTAT: c_int = 1802;
pub const SQLITE_IOERR_UNLOCK: c_int = 2058;
pub const SQLITE_IOERR_DELETE: c_int = 2570;
pub const SQLITE_IOERR_ACCESS: c_int = 3338;
pub const SQLITE_IOERR_CHECKRESERVEDLOCK: c_int = 3594;
pub const SQLITE_IOERR_LOCK: c_int = 3850;
pub const SQLITE_IOERR_CLOSE: c_int = 4106;
pub const SQLITE_IOERR_SHMLOCK: c_int = 5130;
pub const SQLITE_IOERR_SHMMAP: c_int = 5386;
pub const SQLITE_IOERR_DATA: c_int = 8202;

pub const SQLITE_OPEN_READWRITE: c_int = 2;
pub const SQLITE_OPEN_CREATE: c_int = 4;
pub const SQLITE_OPEN_MAIN_DB: c_int = 256;
pub const SQLITE_OPEN_TEMP_DB: c_int = 512;
pub const SQLITE_OPEN_TRANSIENT_DB: c_int = 1024;
pub const SQLITE_OPEN_MAIN_JOURNAL: c_int = 2048;
pub const SQLITE_OPEN_TEMP_JOURNAL: c_int = 4096;
pub const SQLITE_OPEN_SUBJOURNAL: c_int = 8192;
pub const SQLITE_OPEN_SUPER_JOURNAL: c_int = 16384;
pub const SQLITE_OPEN_NOMUTEX: c_int = 32768;
pub const SQLITE_OPEN_WAL: c_int = 524288;

pub const SQLITE_IOCAP_POWERSAFE_OVERWRITE: c_int = 0x0000_1000;

pub const SQLITE_ATTACH: c_int = 24;
pub const SQLITE_DETACH: c_int = 25;

pub const SQLITE_FCNTL_SIZE_HINT: c_int = 5;
pub const SQLITE_FCNTL_CHUNK_SIZE: c_int = 6;
pub const SQLITE_FCNTL_PERSIST_WAL: c_int = 10;
pub const SQLITE_FCNTL_MMAP_SIZE: c_int = 18;
pub const SQLITE_DBCONFIG_ENABLE_LOAD_EXTENSION: c_int = 1005;
pub const SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE: c_int = 1006;
pub const SQLITE_DBCONFIG_DEFENSIVE: c_int = 1010;
pub const SQLITE_DBCONFIG_TRUSTED_SCHEMA: c_int = 1017;
pub const SQLITE_DBCONFIG_ENABLE_ATTACH_CREATE: c_int = 1020;
pub const SQLITE_DBCONFIG_ENABLE_ATTACH_WRITE: c_int = 1021;
pub const SQLITE_UTF8: c_int = 1;
pub const SQLITE_DETERMINISTIC: c_int = 2048;

pub const SQLITE_LIMIT_LENGTH: c_int = 0;
pub const SQLITE_LIMIT_SQL_LENGTH: c_int = 1;
pub const SQLITE_LIMIT_COLUMN: c_int = 2;
pub const SQLITE_LIMIT_EXPR_DEPTH: c_int = 3;
pub const SQLITE_LIMIT_COMPOUND_SELECT: c_int = 4;
pub const SQLITE_LIMIT_VDBE_OP: c_int = 5;
pub const SQLITE_LIMIT_FUNCTION_ARG: c_int = 6;
pub const SQLITE_LIMIT_ATTACHED: c_int = 7;
pub const SQLITE_LIMIT_LIKE_PATTERN_LENGTH: c_int = 8;
pub const SQLITE_LIMIT_VARIABLE_NUMBER: c_int = 9;
pub const SQLITE_LIMIT_TRIGGER_DEPTH: c_int = 10;
pub const SQLITE_LIMIT_WORKER_THREADS: c_int = 11;

#[link(name = "granatum_sqlite3", kind = "static")]
unsafe extern "C" {
    pub fn sqlite3_vfs_find(name: *const c_char) -> *mut sqlite3_vfs;
    pub fn sqlite3_vfs_register(vfs: *mut sqlite3_vfs, make_default: c_int) -> c_int;
    pub fn sqlite3_vfs_unregister(vfs: *mut sqlite3_vfs) -> c_int;
    pub fn sqlite3_malloc64(size: sqlite3_uint64) -> *mut c_void;
    pub fn sqlite3_free(pointer: *mut c_void);
    pub fn sqlite3_open_v2(
        filename: *const c_char,
        database: *mut *mut sqlite3,
        flags: c_int,
        vfs: *const c_char,
    ) -> c_int;
    pub fn sqlite3_get_autocommit(database: *mut sqlite3) -> c_int;
    pub fn sqlite3_close(database: *mut sqlite3) -> c_int;
    pub fn sqlite3_errmsg(database: *mut sqlite3) -> *const c_char;
    pub fn sqlite3_errstr(code: c_int) -> *const c_char;
    pub fn sqlite3_db_config(database: *mut sqlite3, op: c_int, ...) -> c_int;
    pub fn sqlite3_file_control(
        database: *mut sqlite3,
        name: *const c_char,
        op: c_int,
        argument: *mut c_void,
    ) -> c_int;
    pub fn sqlite3_busy_timeout(database: *mut sqlite3, milliseconds: c_int) -> c_int;
    pub fn sqlite3_limit(database: *mut sqlite3, category: c_int, new_limit: c_int) -> c_int;
    pub fn sqlite3_progress_handler(
        database: *mut sqlite3,
        instruction_interval: c_int,
        callback: Option<unsafe extern "C" fn(*mut c_void) -> c_int>,
        context: *mut c_void,
    );
    pub fn sqlite3_set_authorizer(
        database: *mut sqlite3,
        authorizer: Option<
            unsafe extern "C" fn(
                *mut c_void,
                c_int,
                *const c_char,
                *const c_char,
                *const c_char,
                *const c_char,
            ) -> c_int,
        >,
        context: *mut c_void,
    ) -> c_int;
    pub fn sqlite3_exec(
        database: *mut sqlite3,
        sql: *const c_char,
        callback: Option<
            unsafe extern "C" fn(*mut c_void, c_int, *mut *mut c_char, *mut *mut c_char) -> c_int,
        >,
        context: *mut c_void,
        error: *mut *mut c_char,
    ) -> c_int;
    pub fn sqlite3_create_function_v2(
        database: *mut sqlite3,
        name: *const c_char,
        arguments: c_int,
        encoding: c_int,
        application: *mut c_void,
        function: Option<
            unsafe extern "C" fn(*mut sqlite3_context, c_int, *mut *mut sqlite3_value),
        >,
        step: Option<unsafe extern "C" fn(*mut sqlite3_context, c_int, *mut *mut sqlite3_value)>,
        finalizer: Option<unsafe extern "C" fn(*mut sqlite3_context)>,
        destroy: Option<unsafe extern "C" fn(*mut c_void)>,
    ) -> c_int;
    pub fn sqlite3_value_int(value: *mut sqlite3_value) -> c_int;
    pub fn sqlite3_value_text(value: *mut sqlite3_value) -> *const c_uchar;
    pub fn sqlite3_result_error(
        context: *mut sqlite3_context,
        message: *const c_char,
        length: c_int,
    );
    pub fn sqlite3_result_int(context: *mut sqlite3_context, value: c_int);
    pub fn sqlite3_result_int64(context: *mut sqlite3_context, value: sqlite3_int64);
    pub fn sqlite3_user_data(context: *mut sqlite3_context) -> *mut c_void;
    pub fn sqlite3_prepare_v2(
        database: *mut sqlite3,
        sql: *const c_char,
        bytes: c_int,
        statement: *mut *mut sqlite3_stmt,
        tail: *mut *const c_char,
    ) -> c_int;
    pub fn sqlite3_bind_null(s: *mut sqlite3_stmt, i: c_int) -> c_int;
    pub fn sqlite3_bind_int64(s: *mut sqlite3_stmt, i: c_int, v: i64) -> c_int;
    pub fn sqlite3_bind_double(s: *mut sqlite3_stmt, i: c_int, v: f64) -> c_int;
    pub fn sqlite3_bind_text(
        s: *mut sqlite3_stmt,
        i: c_int,
        v: *const c_char,
        n: c_int,
        d: Option<unsafe extern "C" fn(*mut c_void)>,
    ) -> c_int;
    pub fn sqlite3_bind_blob(
        s: *mut sqlite3_stmt,
        i: c_int,
        v: *const c_void,
        n: c_int,
        d: Option<unsafe extern "C" fn(*mut c_void)>,
    ) -> c_int;
    pub fn sqlite3_bind_parameter_count(s: *mut sqlite3_stmt) -> c_int;
    pub fn sqlite3_column_count(s: *mut sqlite3_stmt) -> c_int;
    pub fn sqlite3_column_name(s: *mut sqlite3_stmt, c: c_int) -> *const c_char;
    pub fn sqlite3_column_type(s: *mut sqlite3_stmt, c: c_int) -> c_int;
    pub fn sqlite3_column_int64(s: *mut sqlite3_stmt, c: c_int) -> i64;
    pub fn sqlite3_column_double(s: *mut sqlite3_stmt, c: c_int) -> f64;
    pub fn sqlite3_column_text(s: *mut sqlite3_stmt, c: c_int) -> *const c_uchar;
    pub fn sqlite3_column_blob(s: *mut sqlite3_stmt, c: c_int) -> *const c_void;
    pub fn sqlite3_column_bytes(s: *mut sqlite3_stmt, c: c_int) -> c_int;
    pub fn sqlite3_total_changes64(db: *mut sqlite3) -> i64;
    pub fn sqlite3_bind_int(statement: *mut sqlite3_stmt, index: c_int, value: c_int) -> c_int;
    pub fn sqlite3_step(statement: *mut sqlite3_stmt) -> c_int;
    pub fn sqlite3_column_int(statement: *mut sqlite3_stmt, column: c_int) -> c_int;
    pub fn sqlite3_finalize(statement: *mut sqlite3_stmt) -> c_int;
}

pub const SQLITE_FCNTL_CKPT_DONE: c_int = 37;
pub const SQLITE_FCNTL_CKPT_START: c_int = 39;
pub const SQLITE_CHECKPOINT_PASSIVE: c_int = 0;
unsafe extern "C" {
    pub fn sqlite3_wal_checkpoint_v2(
        db: *mut sqlite3,
        name: *const c_char,
        mode: c_int,
        log: *mut c_int,
        checkpointed: *mut c_int,
    ) -> c_int;
}

#[cfg(test)]
unsafe extern "C" {
    pub fn sqlite3_db_release_memory(db: *mut sqlite3) -> c_int;
}
