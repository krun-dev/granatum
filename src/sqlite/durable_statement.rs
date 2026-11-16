use super::ffi;
use crate::runtime::engine::Runtime;
use std::cell::Cell;
use std::ffi::{c_int, c_uint, c_void};

#[derive(Clone, Copy)]
struct Statement {
    runtime: *const Runtime,
    confirmed: bool,
}

thread_local! {
    static STATEMENT: Cell<Option<Statement>> = const { Cell::new(None) };
}

/// Limits the Keeper receipt to the SQLite operation that received it.
pub(super) struct Execution(Option<Statement>);

impl Execution {
    pub(super) fn begin(runtime: &Runtime) -> Self {
        Self(STATEMENT.replace(Some(Statement {
            runtime,
            confirmed: false,
        })))
    }

    pub(super) fn confirmed(&self) -> bool {
        STATEMENT.get().is_some_and(|statement| statement.confirmed)
    }
}

impl Drop for Execution {
    fn drop(&mut self) {
        STATEMENT.set(self.0);
    }
}

pub(super) fn confirm(runtime: &Runtime) {
    mark(runtime, true);
}

fn mark(runtime: *const Runtime, confirmed: bool) {
    if let Some(mut statement) = STATEMENT.get() {
        if statement.runtime == runtime {
            statement.confirmed = confirmed;
            STATEMENT.set(Some(statement));
        }
    }
}

pub(super) unsafe fn install(db: *mut ffi::sqlite3, runtime: &Runtime) -> c_int {
    unsafe {
        ffi::sqlite3_trace_v2(
            db,
            ffi::SQLITE_TRACE_STMT as c_uint,
            Some(start_statement),
            (runtime as *const Runtime).cast_mut().cast(),
        )
    }
}

unsafe extern "C" fn start_statement(
    _: c_uint,
    runtime: *mut c_void,
    _: *mut c_void,
    _: *mut c_void,
) -> c_int {
    // sqlite3_exec may execute a script. Its next statement must establish its
    // own receipt, even when the previous statement committed successfully.
    mark(runtime.cast::<Runtime>(), false);
    0
}
