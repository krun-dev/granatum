pub mod connection;
mod durable_statement;
pub mod vfs;

pub(crate) use libsqlite3_sys as ffi;

/// Configure the standalone HTTP Compute before any threads open SQLite.
pub(crate) fn configure_http_process() -> Result<(), String> {
    // SQLite's process-wide malloc counters serialize allocations across independent
    // database connections. HTTP Compute enforces its own cache and result budgets.
    let rc = unsafe { ffi::sqlite3_config(ffi::SQLITE_CONFIG_MEMSTATUS, 0i32) };
    if rc != ffi::SQLITE_OK {
        return Err(format!(
            "configure SQLite memory accounting before initialization: {rc}"
        ));
    }
    Ok(())
}
