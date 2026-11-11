//! The SQL surface is an allowlist, independent of SQLite's silent handling of
//! unknown PRAGMAs. Arguments can be selectors; no-argument commands can write.
use super::*;

pub(super) struct AuthorizationState {
    database: *mut ffi::sqlite3,
    error: Mutex<Option<String>>,
}

impl AuthorizationState {
    pub(super) fn new(database: *mut ffi::sqlite3) -> Self {
        Self {
            database,
            error: Mutex::new(None),
        }
    }

    pub(super) fn take_error(&self) -> Option<String> {
        self.error.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
}

fn deny(context: *mut c_void, message: String) -> c_int {
    if !context.is_null() {
        let state = unsafe { &*context.cast::<AuthorizationState>() };
        *state.error.lock().unwrap_or_else(|e| e.into_inner()) = Some(message);
    }
    ffi::SQLITE_DENY
}

fn pragma_denied(context: *mut c_void, name: &str, reason: &str, hint: &str) -> c_int {
    deny(
        context,
        format!("GranatumPragmaDenied: PRAGMA {name}: {reason}. Hint: {hint}"),
    )
}

unsafe fn text<'a>(value: *const c_char) -> Option<&'a str> {
    if value.is_null() {
        None
    } else {
        unsafe { CStr::from_ptr(value) }.to_str().ok()
    }
}

pub(super) unsafe extern "C" fn storage_pragma_authorizer(
    context: *mut c_void,
    action: c_int,
    a: *const c_char,
    b: *const c_char,
    db: *const c_char,
    _: *const c_char,
) -> c_int {
    unsafe { authorize(context, action, a, b, db, false) }
}

pub(super) unsafe extern "C" fn request_authorizer(
    context: *mut c_void,
    action: c_int,
    a: *const c_char,
    b: *const c_char,
    db: *const c_char,
    _: *const c_char,
) -> c_int {
    unsafe { authorize(context, action, a, b, db, true) }
}

pub(super) unsafe extern "C" fn describe_authorizer(
    context: *mut c_void,
    action: c_int,
    a: *const c_char,
    b: *const c_char,
    db: *const c_char,
    source: *const c_char,
) -> c_int {
    if action == ffi::SQLITE_PRAGMA && !b.is_null() {
        let name = unsafe { text(a) }.unwrap_or_default().to_ascii_lowercase();
        if !pragma_has_selector(&name) {
            return pragma_denied(
                context,
                &name,
                "describing a setter could change the connection",
                "execute the PRAGMA directly",
            );
        }
    }
    unsafe { storage_pragma_authorizer(context, action, a, b, db, source) }
}

fn pragma_has_selector(name: &str) -> bool {
    matches!(
        name,
        "table_info"
            | "table_xinfo"
            | "table_list"
            | "index_info"
            | "index_xinfo"
            | "index_list"
            | "foreign_key_list"
            | "foreign_key_check"
            | "quick_check"
            | "integrity_check"
    )
}

unsafe fn authorize(
    context: *mut c_void,
    action: c_int,
    a: *const c_char,
    b: *const c_char,
    db: *const c_char,
    request: bool,
) -> c_int {
    // VACUUM also uses an internal ATTACH. One Runtime owns one database stream.
    if matches!(action, ffi::SQLITE_ATTACH | ffi::SQLITE_DETACH) {
        return deny(context, "GranatumSqlDenied: ATTACH/DETACH and VACUUM are not authorized for a single database stream. Hint: access databases separately; use platform storage maintenance.".into());
    }
    if request && matches!(action, ffi::SQLITE_TRANSACTION | ffi::SQLITE_SAVEPOINT) {
        return deny(context, "GranatumSqlDenied: request transaction control is not authorized. Hint: submit statements without BEGIN/COMMIT/SAVEPOINT; the request owns the transaction.".into());
    }
    if action != ffi::SQLITE_PRAGMA {
        return ffi::SQLITE_OK;
    }
    let name = unsafe { text(a) }
        .unwrap_or("<invalid-name>")
        .to_ascii_lowercase();
    let value = unsafe { text(b) };
    let has_argument = !b.is_null();
    let schema = unsafe { text(db) };
    let reject = |reason, hint| pragma_denied(context, &name, reason, hint);
    let read_only = || {
        if has_argument {
            reject("setting is managed by Granatum", "query the current value without an argument; use platform configuration for storage and resource settings (docs/sqlite-pragma-support.md)")
        } else {
            ffi::SQLITE_OK
        }
    };
    let connection_change = || {
        reject("connection settings cannot be changed inside an idempotent request", "initialize the connection before execute_request; for deferred foreign keys use DEFERRABLE INITIALLY DEFERRED in the table definition")
    };
    match name.as_str() {
        // Parameters name objects or bound the check; they do not set state.
        name if pragma_has_selector(name) => ffi::SQLITE_OK,
        "database_list" | "collation_list" | "compile_options" | "function_list"
        | "module_list" | "pragma_list" | "page_count" | "freelist_count" | "data_version"
        | "journal_mode" | "synchronous" | "wal_autocheckpoint" | "locking_mode"
        | "page_size" | "auto_vacuum" | "mmap_size" | "journal_size_limit" | "max_page_count"
        | "cache_spill" | "temp_store" | "threads" | "soft_heap_limit" | "hard_heap_limit"
        | "busy_timeout" | "checkpoint_fullfsync" | "fullfsync" | "trusted_schema"
        | "writable_schema" | "encoding" | "read_uncommitted" | "ignore_check_constraints"
        | "secure_delete" | "analysis_limit" | "count_changes" | "empty_result_callbacks"
        | "full_column_names" | "short_column_names" => read_only(),
        "schema_version" => {
            if has_argument {
                reject("schema version is maintained by SQLite", "use DDL to change the schema; use PRAGMA user_version for application migrations")
            } else { ffi::SQLITE_OK }
        }
        "user_version" | "application_id" => {
            if !has_argument { return ffi::SQLITE_OK; }
            if schema.is_some_and(|s| !s.eq_ignore_ascii_case("main")) {
                return reject("metadata writes are supported only for main", "set PRAGMA main.user_version or main.application_id on the durable database");
            }
            if value.and_then(|v| v.parse::<i32>().ok()).is_none() {
                return reject("value must be a signed 32-bit decimal integer", "use a value between -2147483648 and 2147483647");
            }
            ffi::SQLITE_OK
        }
        "foreign_keys" | "defer_foreign_keys" | "recursive_triggers" | "query_only"
        | "automatic_index" | "legacy_alter_table" | "reverse_unordered_selects"
        | "cell_size_check" => {
            if !has_argument { return ffi::SQLITE_OK; }
            if request { return connection_change(); }
            if name == "foreign_keys" && !context.is_null() {
                let state = unsafe { &*context.cast::<AuthorizationState>() };
                if unsafe { ffi::sqlite3_get_autocommit(state.database) } == 0 {
                    return reject("foreign_keys cannot change within a transaction", "set PRAGMA foreign_keys before BEGIN or execute_request");
                }
            }
            if !value.is_some_and(|v| ["0", "1", "on", "off", "yes", "no", "true", "false"].iter().any(|b| v.eq_ignore_ascii_case(b))) {
                return reject("invalid boolean value", "use 0/1, ON/OFF, YES/NO or TRUE/FALSE");
            }
            ffi::SQLITE_OK
        }
        "cache_size" => {
            if !has_argument { return ffi::SQLITE_OK; }
            if request { return connection_change(); }
            if schema.is_some_and(|s| s.eq_ignore_ascii_case("temp"))
                && matches!(value.and_then(|v| v.parse::<i64>().ok()), Some(-64..=-1) | Some(0..=16)) {
                ffi::SQLITE_OK
            } else {
                reject("main cache is platform-owned; TEMP cache must remain bounded", "use PRAGMA temp.cache_size with -64..-1 KiB or 0..16 pages; configure main cache through the platform")
            }
        }
        "wal_checkpoint" => reject("WAL checkpoint is platform-owned", "use the platform checkpoint/archival maintenance entry point"),
        "optimize" | "incremental_vacuum" | "shrink_memory" => reject("maintenance PRAGMA is not enabled", "use platform maintenance; for planner statistics use ANALYZE under normal SQL execution limits"),
        "default_cache_size" => reject("deprecated persistent cache setting is not supported", "query PRAGMA cache_size; configure main cache through the platform"),
        "case_sensitive_like" => reject("deprecated LIKE override is not supported", "use explicit comparison semantics, such as GLOB where appropriate"),
        "temp_store_directory" | "data_store_directory" => reject("process-global directories are platform-owned", "configure storage and temporary directories through the platform"),
        _ => reject("unknown or unsupported PRAGMA", "check the name and docs/sqlite-pragma-support.md; unsupported PRAGMAs are not silently ignored"),
    }
}
