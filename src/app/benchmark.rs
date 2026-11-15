//! Opt-in performance runner. Both backends use the same linked SQLite and SQL trace.
mod multidb;
mod remote;
use super::manager::{ManagedDatabase, RuntimeLease, RuntimeManager, RuntimeManagerConfig};
use crate::model::protocol::WalIdentityV1;
use crate::runtime::engine::StoragePolicy;
use crate::sqlite::ffi;
use remote::RemoteControl;
use serde_json::{json, Value};
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::fs;
use std::path::{Path, PathBuf};
use std::ptr;
use std::time::{Duration, Instant};

// Read only at timed-loop boundaries. Unlike process-wide CPU counters, this
// excludes Keeper, prefetch and L2 worker threads as well as blocked I/O time.
fn frontend_cpu_ns() -> Option<u64> {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) } != 0 {
        return None;
    }
    u64::try_from(time.tv_sec)
        .ok()?
        .checked_mul(1_000_000_000)?
        .checked_add(u64::try_from(time.tv_nsec).ok()?)
}

struct Native(*mut ffi::sqlite3);
impl Drop for Native {
    fn drop(&mut self) {
        unsafe { ffi::sqlite3_close(self.0) };
    }
}
unsafe extern "C" fn capture(
    target: *mut c_void,
    count: c_int,
    values: *mut *mut c_char,
    _: *mut *mut c_char,
) -> c_int {
    if count > 0 && !unsafe { *values }.is_null() {
        let value = unsafe { CStr::from_ptr(*values) }
            .to_string_lossy()
            .into_owned();
        unsafe { *target.cast::<Option<String>>() = Some(value) };
    }
    0
}
impl Native {
    fn open(path: &Path) -> Result<Self, String> {
        let path = CString::new(path.to_str().ok_or("non-UTF8 benchmark path")?).unwrap();
        let mut raw = ptr::null_mut();
        let rc = unsafe {
            ffi::sqlite3_open_v2(
                path.as_ptr(),
                &mut raw,
                ffi::SQLITE_OPEN_READWRITE | ffi::SQLITE_OPEN_CREATE | ffi::SQLITE_OPEN_NOMUTEX,
                ptr::null(),
            )
        };
        let db = Self(raw);
        if rc != ffi::SQLITE_OK {
            return Err("open native SQLite failed".into());
        }
        unsafe {
            ffi::sqlite3_busy_timeout(raw, 5000);
            ffi::sqlite3_db_config(
                raw,
                ffi::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
                1,
                ptr::null_mut::<c_int>(),
            );
        }
        db.query("PRAGMA page_size=4096; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA wal_autocheckpoint=0; PRAGMA mmap_size=0; PRAGMA temp_store=FILE; PRAGMA cache_size=-2000;")?;
        Ok(db)
    }
    fn query(&self, sql: &str) -> Result<Option<String>, String> {
        let sql = CString::new(sql).map_err(|_| "NUL in SQL")?;
        let mut value: Option<String> = None;
        let mut error = ptr::null_mut();
        let rc = unsafe {
            ffi::sqlite3_exec(
                self.0,
                sql.as_ptr(),
                Some(capture),
                (&mut value as *mut Option<String>).cast(),
                &mut error,
            )
        };
        if rc != ffi::SQLITE_OK {
            let message = unsafe { CStr::from_ptr(ffi::sqlite3_errmsg(self.0)) }
                .to_string_lossy()
                .into_owned();
            if !error.is_null() {
                unsafe { ffi::sqlite3_free(error.cast()) };
            }
            return Err(format!("native SQLite rc={rc}: {message}"));
        }
        Ok(value)
    }
}

enum Connection {
    Native(Native),
    Granatum(Option<ManagedDatabase>),
}
impl Connection {
    fn query(&self, sql: &str) -> Result<Option<String>, String> {
        match self {
            Self::Native(db) => db.query(sql),
            Self::Granatum(db) => db
                .as_ref()
                .ok_or("closed benchmark connection")?
                .query_text(sql),
        }
    }
    fn exec(&self, sql: &str) -> Result<(), String> {
        match self {
            Self::Native(db) => db.query(sql).map(|_| ()),
            Self::Granatum(db) => db.as_ref().ok_or("closed benchmark connection")?.exec(sql),
        }
    }
}

#[derive(Default, serde::Serialize)]
struct Maintenance {
    close_ms: f64,
    open_ms: f64,
    archive_work_ms: f64,
    gc_wait_ms: f64,
    reopens: u64,
    wal_rotations: u64,
    wal_rotation_ms: f64,
    wal_rotation_max_ms: f64,
}
struct Session {
    maintenance: Maintenance,
    remote: Option<RemoteControl>,
    connection: Option<Connection>,
    lease: Option<RuntimeLease>,
    manager: Option<RuntimeManager>,
    root: PathBuf,
}
impl Session {
    fn open(backend: &str, root: &Path) -> Result<Self, String> {
        Self::open_with_db(backend, root, None)
    }
    fn open_with_db(backend: &str, root: &Path, db_override: Option<&str>) -> Result<Self, String> {
        fs::create_dir_all(root).map_err(|e| e.to_string())?;
        if backend == "native" {
            return Ok(Self {
                maintenance: Maintenance::default(),
                remote: None,
                connection: Some(Connection::Native(Native::open(
                    &root.join("native.sqlite"),
                )?)),
                lease: None,
                manager: None,
                root: root.into(),
            });
        }
        if backend != "granatum" {
            return Err("backend must be native or granatum".into());
        }
        let identity = WalIdentityV1 {
            tenant_id: "benchmark".into(),
            db_id: db_override
                .map(str::to_string)
                .unwrap_or_else(|| std::env::var("BENCH_DB_ID").unwrap_or_else(|_| "kv".into())),
            timeline_id: "main".into(),
            storage_shard_id: 1,
            shard_incarnation: 1,
            placement_epoch: 1,
        };
        let mut config = RuntimeManagerConfig::production_defaults(
            std::env::var("BENCH_CLUSTER_ID").map_err(|_| "BENCH_CLUSTER_ID is required")?,
        );
        if std::env::var("GRANATUM_UNSAFE_LOCAL_NO_S3").as_deref() == Ok("1") {
            config.storage_policy = StoragePolicy::UnsafeLocal;
        }
        config.max_active_runtimes = 1;
        config.node_page_cache_bytes = number("BENCH_CACHE_BYTES", 4 * 1024 * 1024)? as u64;
        config.node_page_cache_pages = (config.node_page_cache_bytes / 4096) as usize;
        config.node_compute_wal_bytes =
            number("GRANATUM_MAX_COMPUTE_WAL_BYTES", 128 * 1024 * 1024)? as u64;
        config.wal_session_rotation_bytes = number(
            "GRANATUM_WAL_SESSION_ROTATION_BYTES",
            number("BENCH_ROTATE_BYTES", 64 * 1024 * 1024)?,
        )? as u64;
        config.wal_idle_rotation_bytes = number(
            "GRANATUM_WAL_IDLE_ROTATION_BYTES",
            (16 * 1024 * 1024).min(config.wal_session_rotation_bytes as usize),
        )? as u64;
        config.wal_idle_rotation_ms = number("GRANATUM_WAL_IDLE_ROTATION_MS", 1000)? as u64;
        config.archive.compaction_interval = Duration::ZERO;
        config.archive.target_bytes = number(
            "GRANATUM_ARCHIVE_TARGET_BYTES",
            crate::formats::journal::TARGET_SEGMENT_BYTES,
        )? as u64;
        config.archive.interval = if std::env::var("BENCH_BACKGROUND").as_deref() != Ok("false") {
            Duration::from_millis(number("BENCH_ARCHIVE_INTERVAL_MS", 10_000)? as u64)
        } else {
            Duration::ZERO
        };
        let remote = RemoteControl::from_env()?;
        let manager = match &remote {
            Some(remote) => RuntimeManager::open_remote(
                root,
                config,
                identity.clone(),
                remote.endpoints.clone(),
            ),
            None => RuntimeManager::open(root, config, identity.clone()),
        }
        .map_err(|e| e.to_string())?;
        let lease = manager.acquire(identity).map_err(|e| e.to_string())?;
        let connection = lease.open_database()?;
        Ok(Self {
            maintenance: Maintenance::default(),
            remote,
            connection: Some(Connection::Granatum(Some(connection))),
            lease: Some(lease),
            manager: Some(manager),
            root: root.into(),
        })
    }
    fn db(&self) -> &Connection {
        self.connection.as_ref().unwrap()
    }
    fn close(&mut self) {
        let started = Instant::now();
        self.connection.take();
        self.maintenance.close_ms += started.elapsed().as_secs_f64() * 1000.0;
    }
    fn reopen(&mut self) -> Result<(), String> {
        // Native SQLite does not require connection churn for Granatum's WAL
        // session rotation. New topology comparisons opt into a persistent baseline.
        if self.lease.is_none()
            && self.connection.is_some()
            && std::env::var("BENCH_NATIVE_PERSISTENT").as_deref() == Ok("true")
        {
            return Ok(());
        }
        self.close();
        let started = Instant::now();
        self.connection = Some(match &self.lease {
            Some(lease) => Connection::Granatum(Some(lease.open_database()?)),
            None => Connection::Native(Native::open(&self.root.join("native.sqlite"))?),
        });
        self.maintenance.open_ms += started.elapsed().as_secs_f64() * 1000.0;
        self.maintenance.reopens += 1;
        Ok(())
    }
    fn maintain_wal(&mut self) -> Result<(), String> {
        if let Some(Connection::Native(db)) = &self.connection {
            let threshold = number("BENCH_ROTATE_BYTES", 64 * 1024 * 1024)? as u64;
            if fs::metadata(self.root.join("native.sqlite-wal")).is_ok_and(|m| m.len() >= threshold)
            {
                let started = Instant::now();
                let (mut log, mut backfill) = (0, 0);
                let rc = unsafe {
                    ffi::sqlite3_wal_checkpoint_v2(
                        db.0,
                        c"main".as_ptr(),
                        ffi::SQLITE_CHECKPOINT_PASSIVE,
                        &mut log,
                        &mut backfill,
                    )
                };
                if rc != ffi::SQLITE_OK {
                    return Err(format!("native maintenance checkpoint rc={rc}"));
                }
                if log >= 0 && log == backfill {
                    unsafe {
                        ffi::sqlite3_busy_timeout(db.0, 0);
                    }
                    let rc = unsafe {
                        ffi::sqlite3_wal_checkpoint_v2(
                            db.0,
                            c"main".as_ptr(),
                            3,
                            ptr::null_mut(),
                            ptr::null_mut(),
                        )
                    };
                    unsafe {
                        ffi::sqlite3_busy_timeout(db.0, 5000);
                    }
                    if rc != ffi::SQLITE_OK && rc != ffi::SQLITE_BUSY {
                        return Err(format!("native maintenance reset rc={rc}"));
                    }
                    if rc == ffi::SQLITE_OK {
                        self.maintenance.wal_rotations += 1;
                    }
                }
                let ms = started.elapsed().as_secs_f64() * 1000.0;
                self.maintenance.wal_rotation_ms += ms;
                self.maintenance.wal_rotation_max_ms = self.maintenance.wal_rotation_max_ms.max(ms);
            }
        }
        if let (Some(lease), Some(Connection::Granatum(connection))) =
            (&self.lease, &mut self.connection)
        {
            let started = Instant::now();
            if lease.maintain_wal(connection, Duration::ZERO)? {
                let ms = started.elapsed().as_secs_f64() * 1000.0;
                self.maintenance.wal_rotations += 1;
                self.maintenance.wal_rotation_ms += ms;
                self.maintenance.wal_rotation_max_ms = self.maintenance.wal_rotation_max_ms.max(ms);
            }
        }
        Ok(())
    }

    fn archive(&mut self) -> Result<Value, String> {
        self.close();
        let started = Instant::now();
        let mut batches = 0;
        if let Some(manager) = &self.manager {
            if let Some(remote) = &self.remote {
                batches = remote.op("archive")?["batches"]
                    .as_u64()
                    .ok_or("missing archive batch count")?;
            } else {
                while manager.archive_journal(1)?.is_some() {
                    batches += 1;
                }
            }
            self.maintenance.archive_work_ms += started.elapsed().as_secs_f64() * 1000.0;
            let wait_started = Instant::now();
            let deadline = Instant::now() + Duration::from_secs(30);
            while self.journal_local_bytes()? != 0 {
                if Instant::now() >= deadline {
                    return Err("local journal pruning timed out".into());
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            self.maintenance.gc_wait_ms += wait_started.elapsed().as_secs_f64() * 1000.0;
        }
        Ok(json!({"batches":batches,"wall_ms":started.elapsed().as_secs_f64()*1000.0}))
    }
    fn journal_local_bytes(&self) -> Result<u64, String> {
        if let Some(remote) = &self.remote {
            let nodes = remote.nodes()?;
            return nodes
                .iter()
                .find(|n| n["leader"] == n["node_id"])
                .and_then(|n| n["journal_local_bytes"].as_u64())
                .ok_or("missing leader local journal bytes".into());
        }
        self.lease
            .as_ref()
            .ok_or("native has no journal")?
            .runtime()
            .journal_local_bytes()
    }
    fn stats(&self) -> Result<Value, String> {
        let mut stats = self.local_stats();
        stats["process_usage"] = crate::support::timing::process_usage();
        if let Some(remote) = &self.remote {
            let nodes = remote.nodes()?;
            for node in &nodes {
                remote::add(&mut stats["s3_http"], &node["s3_http"]);
                remote::add(&mut stats["archive_reads"], &node["archive_reads"]);
                if node["leader"] == node["node_id"] {
                    for key in ["journal", "journal_local_bytes", "archiver"] {
                        stats[key] = node[key].clone();
                    }
                }
            }
            stats["keeper_nodes"] = json!(nodes);
        }
        Ok(stats)
    }
    fn local_stats(&self) -> Value {
        match &self.lease {
            Some(lease) => {
                let runtime = lease.runtime();
                let status = runtime.status();
                json!({"vfs":{"commit_lsn":status.commit_lsn,"logical_db_bytes":status.logical_db_bytes,
                    "remote_reads":status.remote_reads,"remote_read_bytes":status.remote_read_bytes,
                    "page_cache_hits":status.page_cache_hits,"page_cache_misses":status.page_cache_misses,
                    "page_cache_bytes":status.page_cache_bytes,"page_cache_max_bytes":status.page_cache_max_bytes,
                    "wal_syncs":status.wal_syncs,"wal_write_bytes":status.wal_write_bytes},
                    "timing":crate::support::timing::snapshot(),"wal_rotation_traces":crate::support::rotation::snapshot(),"rpc":runtime.rpc_stats(),"page_cache":runtime.cache_stats(),"main_directory":runtime.directory_usage(),"page_rpc_calls":runtime.page_rpc_calls(),"connection_maintenance":self.maintenance,
                    "archive_reads":runtime.archive_read_stats(),
                    "s3_http":crate::storage::s3::S3Store::benchmark_http_stats(),
                    "journal":runtime.journal_state().ok(),"journal_local_bytes":runtime.journal_local_bytes().ok(),
                    "files":runtime.local_file_sizes(),"region":runtime.region_view().ok(),
                    "archiver":runtime.archive_status().ok()})
            }
            None => {
                json!({"connection_maintenance":self.maintenance,"db_bytes":fs::metadata(self.root.join("native.sqlite")).map(|m|m.len()).unwrap_or(0),
                "wal_bytes":fs::metadata(self.root.join("native.sqlite-wal")).map(|m|m.len()).unwrap_or(0)})
            }
        }
    }
}

fn number(name: &str, default: usize) -> Result<usize, String> {
    match std::env::var(name) {
        Ok(s) => s
            .parse()
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| format!("invalid {name}")),
        Err(_) => Ok(default),
    }
}
fn next(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}
fn payload(id: usize) -> Vec<u8> {
    let mut state = id as u64 ^ 0x5a17_9274_39af_8bc1;
    (0..128)
        .flat_map(|_| next(&mut state).to_le_bytes())
        .collect()
}
fn emit(mut output: Value, session: &Session, backend: &str, action: &str) -> Result<(), String> {
    output["backend"] = json!(backend);
    output["action"] = json!(action);
    output["after"] = session.stats()?;
    println!("{output}");
    Ok(())
}
fn latency(samples: &[f64], wall: Duration) -> Value {
    let mut ordered = samples.to_vec();
    ordered.sort_by(f64::total_cmp);
    let at = |q: f64| ordered[((q * ordered.len() as f64).ceil() as usize).saturating_sub(1)];
    json!({"count":samples.len(),"p50_ms":at(0.5),"p95_ms":at(0.95),"p99_ms":at(0.99),
        "max_ms":ordered.last(),"samples_ms":samples,"wall_seconds":wall.as_secs_f64(),
        "wall_ops_per_second":samples.len() as f64/wall.as_secs_f64()})
}

pub(super) fn run(args: &[String]) -> Result<(), String> {
    if args.len() != 3 {
        return Err("benchmark BACKEND ACTION ROOT".into());
    }
    let (backend, action, root) = (&args[0], args[1].as_str(), Path::new(&args[2]));
    let rows = number("BENCH_ROWS", 65536)?;
    let samples = number("BENCH_SAMPLES", 500)?;
    if action == "multidb" {
        return multidb::run(backend, root);
    }
    let batch = number("BENCH_BATCH", 1)?;
    let write_pct = number("BENCH_WRITE_PCT", 10)?;
    let minimum_seconds = number("BENCH_SECONDS", 0)?;
    let reader_seconds = number("BENCH_LONG_READER_SECONDS", 0)?;
    let hot_rows = number("BENCH_HOT_ROWS", rows.min(1024))?.clamp(1, rows);
    if minimum_seconds > 600 || reader_seconds > 120 {
        return Err("benchmark duration exceeds bounded acceptance window".into());
    }
    if write_pct > 100 || !write_pct.is_multiple_of(10) {
        return Err("BENCH_WRITE_PCT must be 10,20,...,100".into());
    }
    if action == "preflight" {
        use crate::storage::objects::ObjectStore;
        let store = crate::storage::s3::S3Store::from_env()?;
        let key = "benchmark-probe/immutable";
        store.put_immutable(key, b"abcdef", "application/octet-stream")?;
        store.put_immutable(key, b"abcdef", "application/octet-stream")?;
        if store
            .put_immutable(key, b"collision", "application/octet-stream")
            .is_ok()
        {
            return Err("immutable collision was accepted".into());
        }
        let range = store.read_range(key, 6, 1, 3)?;
        let initial = store.compare_and_swap("benchmark-probe/pointer", None, b"A")?;
        let update = store.compare_and_swap("benchmark-probe/pointer", Some(b"A"), b"B")?;
        let stale = store.compare_and_swap("benchmark-probe/pointer", Some(b"A"), b"C")?;
        let final_value = store.read_optional("benchmark-probe/pointer", 8192)?;
        if range != b"bcd" || !initial || !update || stale || final_value.as_deref() != Some(b"B") {
            return Err("S3 protocol preflight failed".into());
        }
        println!(
            "{}",
            json!({"action":"preflight","backend":"granatum","ok":true})
        );
        return Ok(());
    }
    let started = Instant::now();
    let mut session = Session::open(backend, root)?;
    let startup_ms = started.elapsed().as_secs_f64() * 1000.0;
    let before = session.stats()?;
    if action == "init" {
        if session
            .db()
            .query("SELECT count(*) FROM sqlite_schema WHERE name='kv'")?
            .as_deref()
            != Some("0")
        {
            return Err("init requires an empty benchmark database".into());
        }
        session.db().exec("CREATE TABLE kv(id INTEGER PRIMARY KEY,n INTEGER NOT NULL,payload BLOB NOT NULL); CREATE INDEX kv_n ON kv(n)")?;
        let loading = Instant::now();
        for first in (1..=rows).step_by(100) {
            let mut sql = "BEGIN IMMEDIATE; INSERT INTO kv VALUES ".to_string();
            for id in first..=(first + 99).min(rows) {
                if id != first {
                    sql.push(',');
                }
                sql.push_str(&format!("({id},{id},X'{}')", hex::encode(payload(id))));
            }
            sql.push_str(";COMMIT;");
            session.maintain_wal()?;
            session.db().exec(&sql)?;
            if first % 10_000 == 1 {
                eprintln!("benchmark load: {}/{} rows", (first + 99).min(rows), rows);
            }
        }
        let check = session.db().query("SELECT count(*)||':'||sum(n) FROM kv")?;
        if check.as_deref() != Some(&format!("{rows}:{}", rows as u64 * (rows as u64 + 1) / 2)) {
            return Err("load validation mismatch".into());
        }
        emit(
            json!({"rows":rows,"payload_bytes":rows*1024,"startup_ms":startup_ms,
            "load_wall_seconds":loading.elapsed().as_secs_f64(),"manual_archive_ms":0.0,"before":before,
            "validation":check,"sqlite_sourceid":session.db().query("SELECT sqlite_source_id()")?,
            "pager_cache_size":session.db().query("PRAGMA cache_size")?}),
            &session,
            backend,
            action,
        )?;
        return Ok(());
    }
    if action == "archive" {
        let result = session.archive()?;
        if backend == "native" {
            session.reopen()?;
            session.db().query("PRAGMA wal_checkpoint(TRUNCATE)")?;
        }
        emit(
            json!({"startup_ms":startup_ms,"archive":result,"before":before}),
            &session,
            backend,
            action,
        )?;
        return Ok(());
    }
    if action == "compact" {
        session.connection.take();
        let compact = Instant::now();
        let result = match &session.manager {
            Some(manager) => match &session.remote {
                Some(remote) => remote.op("compact")?,
                None => serde_json::to_value(
                    manager.compact(session.lease.as_ref().unwrap().identity())?,
                )
                .map_err(|e| e.to_string())?,
            },
            None => Value::Null,
        };
        emit(
            json!({"startup_ms":startup_ms,"compaction_ms":compact.elapsed().as_secs_f64()*1000.0,"compaction":result,"before":before}),
            &session,
            backend,
            action,
        )?;
        return Ok(());
    }
    if action == "cwrites" {
        return concurrent_writes(backend, root, rows, samples, batch, hot_rows);
    }
    let preparation = Instant::now();
    if action == "mixed" {
        // Populate the archiver's incremental projection before timing either
        // mixed case; otherwise process restart adds historical replay only to
        // the background-enabled variant.
        session.archive()?;
        session.reopen()?;
    }
    let preparation_ms = preparation.elapsed().as_secs_f64() * 1000.0;
    if action == "hot" {
        for id in 1..=rows.min(128) {
            session
                .db()
                .query(&format!("SELECT length(payload) FROM kv WHERE id={id}"))?;
        }
    }
    // Explicitly separate a resident-working-set gate from restart/cold reads.
    // Both engines execute the same scan outside the measured interval.
    let warmup_started = Instant::now();
    let warm_scan = std::env::var("BENCH_WARM_SCAN").as_deref() == Ok("true");
    if warm_scan {
        if let Some(Connection::Granatum(Some(db))) = &session.connection {
            db.checkpoint()?;
        }
        if let Some(Connection::Native(db)) = &session.connection {
            db.query("PRAGMA wal_checkpoint(PASSIVE)")?;
        }
        session
            .db()
            .query("SELECT sum(length(payload)) FROM kv")
            .map_err(|e| format!("warm scan: {e}"))?;
        if let Some(lease) = &session.lease {
            lease.runtime().drain_page_cache()?;
        }
    }
    let warmup_ms = warmup_started.elapsed().as_secs_f64() * 1000.0;
    let measured_before = session.stats()?;
    let delay = number("BENCH_START_DELAY_MS", 0)?;
    if delay > 30_000 {
        return Err("benchmark start delay exceeds 30 seconds".into());
    }
    std::thread::sleep(Duration::from_millis(delay as u64));
    let mut rng = number("BENCH_SEED", 0xf637_1aab_6c92_041d)? as u64;
    let mut durations = Vec::with_capacity(samples);
    let mut read_durations = Vec::new();
    let mut write_durations = Vec::new();
    let mut expected_updates = 0u64;
    // Hold a real second SQLite connection at a fixed snapshot across writes
    // and PASSIVE checkpoints. Releasing it permits native reset without
    // closing the writer; every iteration verifies snapshot isolation.
    let mut reader = None;
    let mut reader_value = None;
    let mut reader_since = Instant::now();
    let mut reader_cycles = 0;
    let mut partial_checkpoints = 0;
    let cpu_before = frontend_cpu_ns();
    let wall = Instant::now();
    let mut index = 0;
    while index < samples || wall.elapsed().as_secs() < minimum_seconds as u64 {
        if reader_seconds > 0 && index % 100 == 0 {
            if let Some(connection) = &reader {
                let connection: &Connection = connection;
                if connection
                    .query("SELECT sum(n) FROM kv WHERE id<=1024")
                    .map_err(|e| format!("long reader snapshot: {e}"))?
                    != reader_value
                {
                    return Err("long reader observed a newer commit".into());
                }
                match session.db() {
                    Connection::Native(db) => {
                        db.query("PRAGMA wal_checkpoint(PASSIVE)")?;
                    }
                    Connection::Granatum(Some(db)) => {
                        db.checkpoint()?;
                    }
                    _ => unreachable!(),
                }
                partial_checkpoints += 1;
                if reader_since.elapsed().as_secs() >= reader_seconds as u64 {
                    connection.exec("COMMIT")?;
                    reader = None;
                    session.maintain_wal()?;
                    reader_cycles += 1;
                }
            }
            if reader.is_none() {
                let connection = match &session.lease {
                    Some(lease) => Connection::Granatum(Some(lease.open_database()?)),
                    None => Connection::Native(Native::open(&root.join("native.sqlite"))?),
                };
                connection.exec("BEGIN")?;
                reader_value = connection
                    .query("SELECT sum(n) FROM kv WHERE id<=1024")
                    .map_err(|e| format!("long reader snapshot: {e}"))?;
                reader_since = Instant::now();
                reader = Some(connection);
            }
        }
        let random = next(&mut rng) as usize;
        let is_write = action == "writes" || (action == "mixed" && index % 10 < write_pct / 10);
        let (sql, expected) = if is_write {
            let hot = hot_rows;
            let mut sql = "BEGIN IMMEDIATE;".to_string();
            for offset in 0..batch {
                let id = 1 + (index * batch + offset) % hot;
                sql.push_str(&format!("UPDATE kv SET n=n+1 WHERE id={id};"));
            }
            sql.push_str("COMMIT;");
            expected_updates += batch as u64;
            (sql, None)
        } else if action == "range" {
            let length = number("BENCH_RANGE", 100)?.min(rows);
            let low = 1 + random % (rows - length + 1);
            let high = low + length - 1;
            (
                format!("SELECT sum(length(payload)) FROM kv WHERE id BETWEEN {low} AND {high}"),
                Some((length * 1024).to_string()),
            )
        } else if matches!(action, "hot" | "random" | "tail" | "mixed") {
            let id = match action {
                "hot" => 1 + random % rows.min(128),
                "tail" => rows - random % rows.min(32),
                _ => 1 + random % rows,
            };
            (
                format!(
                    "SELECT length(payload)||':'||hex(substr(payload,1,8)) FROM kv WHERE id={id}"
                ),
                Some(format!("1024:{}", hex::encode_upper(&payload(id)[..8]))),
            )
        } else {
            return Err("unknown benchmark action".into());
        };
        let start = Instant::now();
        let result = if is_write {
            session.maintain_wal()?;
            session.db().exec(&sql)?;
            None
        } else {
            session
                .db()
                .query(&sql)
                .map_err(|e| format!("sample {index}: {e}"))?
        };
        let elapsed = start.elapsed().as_secs_f64() * 1000.0;
        if result != expected {
            return Err(format!("query result mismatch at sample {index}"));
        }
        durations.push(elapsed);
        if is_write {
            write_durations.push(elapsed);
        } else {
            read_durations.push(elapsed);
        }
        index += 1;
    }
    let wall = wall.elapsed();
    let frontend_cpu_ns = frontend_cpu_ns()
        .zip(cpu_before)
        .and_then(|(end, start)| end.checked_sub(start));
    if let Some(connection) = reader {
        if connection
            .query("SELECT sum(n) FROM kv WHERE id<=1024")
            .map_err(|e| format!("long reader snapshot: {e}"))?
            != reader_value
        {
            return Err("long reader final snapshot changed".into());
        }
        connection.exec("COMMIT")?;
        session.maintain_wal()?;
    }
    let measured_after = session.stats()?;
    // RuntimeManager owns a strict root; benchmark bookkeeping is its sibling.
    let state_path = root.with_extension("benchmark-increments.json");
    let previous = if state_path.exists() {
        serde_json::from_slice::<u64>(&fs::read(&state_path).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?
    } else {
        0
    };
    let total = previous + expected_updates;
    // Reads validate their result at every sample. Only writes need an extra
    // aggregate: they exclusively modify the first min(rows, 1024) records.
    // The load phase already validated the full database's count and sum.
    let validation = if expected_updates > 0 {
        // Previous stages may have used a different hot set. Validate the
        // whole aggregate when changing it, not only the current hot rows.
        let hot = rows as u64;
        let value = session
            .db()
            .query(&format!(
                "SELECT count(*)||':'||sum(n) FROM kv WHERE id<={hot}"
            ))
            .map_err(|e| format!("final aggregate: {e}"))?;
        let expected = format!("{hot}:{}", hot * (hot + 1) / 2 + total);
        if value.as_deref() != Some(expected.as_str()) {
            return Err(format!(
                "updated-row aggregate mismatch: {value:?}, expected {expected}"
            ));
        }
        value
    } else {
        Some("each query result verified".into())
    };
    fs::write(state_path, serde_json::to_vec(&total).unwrap()).map_err(|e| e.to_string())?;
    emit(
        json!({"rows":rows,"batch":batch,"write_pct":write_pct,"startup_ms":startup_ms,"before":before,
        "measured_before":measured_before,"measured_after":measured_after,
        "frontend_cpu_ns":frontend_cpu_ns,
        "latency":latency(&durations,wall),"read_samples_ms":read_durations,"write_samples_ms":write_durations,
        "hot_rows":hot_rows,"minimum_seconds":minimum_seconds,"long_reader_seconds":reader_seconds,
        "long_reader_cycles":reader_cycles,"partial_checkpoint_attempts":partial_checkpoints,
        "maintenance_ms":0.0,"preparation_ms":preparation_ms,"warmup_ms":warmup_ms,"warm_scan":warm_scan,"validation":validation,"expected_updates":expected_updates}),
        &session,
        backend,
        action,
    )?;
    Ok(())
}

/// Concurrent write matrix: BENCH_WRITERS independent streams (or SQLite files)
/// share one Keeper. Each writer runs its own serial transaction loop; the
/// aggregate isolates Raft group-commit and tick interference from single-
/// stream serialization.
fn concurrent_writes(
    backend: &str,
    root: &Path,
    rows: usize,
    samples: usize,
    batch: usize,
    hot_rows: usize,
) -> Result<(), String> {
    let writers = number("BENCH_WRITERS", 4)?.clamp(1, 16);
    let per_writer = (samples / writers).max(1);
    let loads = number("BENCH_LOAD_ROWS", 1024)?.min(rows);
    let mut handles = Vec::new();
    let wall = Instant::now();
    for worker in 0..writers {
        let backend = backend.to_string();
        let root = root.join(format!("w{worker}"));
        handles.push(std::thread::spawn(move || {
            let mut session = Session::open_with_db(
                &backend,
                &root,
                Some(&format!("kv-w{worker}")),
            )?;
            session
                .db()
                .exec("CREATE TABLE IF NOT EXISTS kv(id INTEGER PRIMARY KEY,n INTEGER NOT NULL,payload BLOB NOT NULL); CREATE INDEX IF NOT EXISTS kv_n ON kv(n)")?;
            for first in (1..=loads).step_by(100) {
                let mut sql = "BEGIN IMMEDIATE; INSERT INTO kv VALUES ".to_string();
                for id in first..=(first + 99).min(loads) {
                    if id != first {
                        sql.push(',');
                    }
                    sql.push_str(&format!("({id},{id},X'{}')", hex::encode(payload(id))));
                }
                sql.push_str(";COMMIT;");
                session.maintain_wal()?;
                session.db().exec(&sql)?;
            }
            let check = session.db().query("SELECT count(*) FROM kv")?;
            if check.as_deref() != Some(&loads.to_string()) {
                return Err("cwrites load mismatch".into());
            }
            let mut durations = Vec::with_capacity(per_writer);
            let mut expected_updates = 0u64;
            for index in 0..per_writer {
                let mut sql = "BEGIN IMMEDIATE;".to_string();
                for offset in 0..batch {
                    let id = 1 + (index * batch + offset) % hot_rows.min(loads);
                    sql.push_str(&format!("UPDATE kv SET n=n+1 WHERE id={id};"));
                }
                sql.push_str("COMMIT;");
                expected_updates += batch as u64;
                session.maintain_wal()?;
                let start = Instant::now();
                session.db().exec(&sql)?;
                durations.push(start.elapsed().as_secs_f64() * 1000.0);
            }
            let value = session.db().query(&format!(
                "SELECT sum(n) FROM kv WHERE id<={}",
                hot_rows.min(loads)
            ))?;
            let expected = format!("{}", loads * (loads + 1) / 2 + expected_updates as usize);
            if value.as_deref() != Some(expected.as_str()) {
                return Err(format!("cwrites validation mismatch: {value:?} != {expected}"));
            }
            Ok((durations, session.stats()?))
        }));
    }
    let mut all_durations = Vec::new();
    let mut stats = Vec::new();
    for handle in handles {
        let (durations, stat) = handle.join().map_err(|_| "cwrites worker panicked")??;
        all_durations.extend(durations);
        stats.push(stat);
    }
    let wall_seconds = wall.elapsed().as_secs_f64();
    let tps = all_durations.len() as f64 / wall_seconds;
    println!(
        "{}",
        serde_json::json!({
            "action":"cwrites","backend":backend,"writers":writers,
            "batch":batch,"per_writer":per_writer,"load_rows":loads,
            "wall_seconds":wall_seconds,"transactions":all_durations.len(),
            "tps":tps,
            "latency":latency(&all_durations, wall.elapsed()),
            "validation":"aggregate verified per writer",
            "keeper_stats":stats,
        })
    );
    Ok(())
}
