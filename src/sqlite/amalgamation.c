#include "sqlite3.c"

/* SQLite exposes setters for rowid but not for the two changes() counters.
 * DEFAULT and CHECK expressions can read these counters without authorizer
 * callbacks. Only the exclusive, idle D1 writer path resets them. */
int granatum_reset_d1_counters(sqlite3 *db) {
    if (!sqlite3_get_autocommit(db)) {
        return SQLITE_MISUSE;
    }
    for (sqlite3_stmt *stmt = sqlite3_next_stmt(db, 0); stmt != 0;
         stmt = sqlite3_next_stmt(db, stmt)) {
        if (sqlite3_stmt_busy(stmt)) {
            return SQLITE_MISUSE;
        }
    }
    db->lastRowid = 0;
    db->nChange = 0;
    db->nTotalChange = 0;
    return SQLITE_OK;
}
