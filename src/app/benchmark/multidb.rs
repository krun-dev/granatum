use super::*;
use std::sync::{Arc, Condvar, Mutex};

struct Gate(Mutex<Option<(Instant, Instant)>>, Condvar);

impl Gate {
    fn new() -> Self {
        Self(Mutex::new(None), Condvar::new())
    }
    fn schedule(&self, seconds: u64) -> (Instant, Instant) {
        let start = Instant::now() + Duration::from_millis(200);
        let times = (start, start + Duration::from_secs(seconds));
        *self.0.lock().unwrap() = Some(times);
        self.1.notify_all();
        times
    }
    fn wait(&self) -> (Instant, Instant) {
        let times = self
            .1
            .wait_while(self.0.lock().unwrap(), |times| times.is_none())
            .unwrap()
            .unwrap();
        std::thread::sleep(times.0.saturating_duration_since(Instant::now()));
        times
    }
}

fn identity(slot: usize, regions: usize) -> WalIdentityV1 {
    WalIdentityV1 {
        tenant_id: "benchmark".into(),
        db_id: if slot == 0 {
            "kv".into()
        } else {
            format!("kv-w{slot}")
        },
        timeline_id: "main".into(),
        storage_shard_id: (slot % regions + 1) as u64,
        shard_incarnation: 1,
        placement_epoch: 1,
    }
}

fn session(
    backend: &str,
    root: &Path,
    manager: Option<&RuntimeManager>,
    slot: usize,
    regions: usize,
) -> Result<Session, String> {
    if let Some(manager) = manager {
        let lease = manager
            .acquire(identity(slot, regions))
            .map_err(|e| e.to_string())?;
        Ok(Session {
            maintenance: Maintenance::default(),
            remote: None,
            root: root.into(),
            connection: Some(Connection::Granatum(Some(lease.open_database()?))),
            lease: Some(lease),
            manager: None,
        })
    } else {
        Session::open(backend, &root.join(format!("w{slot}")))
    }
}

#[derive(Clone)]
struct Workload {
    rows: usize,
    batch: usize,
    blob_bytes: usize,
    mutation: String,
    values: [String; 2],
}
impl Workload {
    fn from_env(rows: usize) -> Result<Self, String> {
        let batch = number("BENCH_BATCH", 1)?;
        let blob_bytes = number("BENCH_BLOB_BYTES", 1024)?;
        let mutation = std::env::var("BENCH_MUTATION").unwrap_or_else(|_| "counter".into());
        if rows == 0
            || batch == 0
            || batch > rows
            || !(32..=1024 * 1024).contains(&blob_bytes)
            || !["counter", "partial", "replace", "compressible"].contains(&mutation.as_str())
            || (mutation != "counter" && batch != 1)
        {
            return Err("invalid write workload geometry".into());
        }
        let noise = |mut seed: u64| -> Vec<u8> {
            (0..blob_bytes)
                .map(|_| {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    seed as u8
                })
                .collect()
        };
        let first = if mutation == "compressible" {
            vec![0x55; blob_bytes]
        } else {
            noise(31031)
        };
        let second = match mutation.as_str() {
            "counter" => first.clone(),
            "partial" => {
                let mut bytes = first.clone();
                for byte in &mut bytes[..32] {
                    *byte ^= 0x55;
                }
                bytes
            }
            "compressible" => vec![0xaa; blob_bytes],
            _ => noise(99871),
        };
        Ok(Self {
            rows,
            batch,
            blob_bytes,
            mutation,
            values: [hex::encode(first), hex::encode(second)],
        })
    }
    fn sql(&self, index: usize) -> String {
        let mut sql = String::new();
        for offset in 0..self.batch {
            let id = 1 + (index * self.batch + offset) % self.rows;
            if self.mutation == "counter" {
                sql.push_str(&format!("UPDATE kv SET n=n+1 WHERE id={id};"));
            } else {
                // n is the previous value inside UPDATE. Partial writes retain
                // the unchanged BLOB suffix; replacements bind a complete value.
                let payload = if self.mutation == "partial" {
                    format!("CAST((CASE ((n-id)%2) WHEN 0 THEN X'{}' ELSE X'{}' END)||substr(payload,33) AS BLOB)", &self.values[1][..64], &self.values[0][..64])
                } else {
                    format!("X'{}'", self.values[(index / self.rows + 1) % 2])
                };
                sql.push_str(&format!(
                    "UPDATE kv SET n=n+1,payload={payload} WHERE id={id};"
                ));
            }
        }
        sql
    }
}
fn txn(session: &mut Session, index: usize, workload: &Workload) -> Result<[f64; 4], String> {
    let sql = workload.sql(index);
    let started = Instant::now();
    session.maintain_wal()?;
    let maintained = started.elapsed();
    session.db().exec("BEGIN IMMEDIATE;")?;
    let update = Instant::now();
    session.db().exec(&sql)?;
    let updated = update.elapsed();
    let commit = Instant::now();
    let trace_start = crate::support::commit_trace::sql_begin();
    session.db().exec("COMMIT;")?;
    crate::support::commit_trace::sql_end(trace_start);
    Ok([started.elapsed(), maintained, updated, commit.elapsed()]
        .map(|time| time.as_secs_f64() * 1000.0))
}

fn summarize(mut data: Vec<f64>) -> Value {
    data.sort_unstable_by(f64::total_cmp);
    if data.is_empty() {
        return Value::Null;
    }
    let q = |p: f64| data[((data.len() as f64 * p).ceil() as usize).saturating_sub(1)];
    json!({"count":data.len(),"mean":data.iter().sum::<f64>()/data.len() as f64,
        "p50":q(0.50),"p95":q(0.95),"p99":q(0.99),"p999":q(0.999),"max":data[data.len()-1]})
}

fn region_stats(
    remote: Option<&RemoteControl>,
    regions: usize,
) -> Result<Option<Vec<Value>>, String> {
    remote
        .map(|remote| {
            (1..=regions)
                .map(|region| remote.op_region(region as u64, "stats"))
                .collect()
        })
        .transpose()
}

pub(super) fn run(backend: &str, root: &Path) -> Result<(), String> {
    let writers = number("BENCH_WRITERS", 1)?;
    let regions = number("BENCH_REGIONS", 1)?;
    if regions == 0 || regions > writers {
        return Err("invalid Region count".into());
    }
    let rows = number("BENCH_ROWS", 1024)?;
    let workload = Workload::from_env(rows)?;
    let warmup = number("BENCH_WARM_SECONDS", 5)? as u64;
    let seconds = number("BENCH_SECONDS", 25)? as u64;
    let remote = RemoteControl::from_env()?;
    let manager = if backend == "granatum" {
        let endpoints = remote
            .as_ref()
            .ok_or("multidb requires Keeper seeds")?
            .endpoints
            .clone();
        let mut config = RuntimeManagerConfig::production_defaults(
            std::env::var("BENCH_CLUSTER_ID").map_err(|_| "BENCH_CLUSTER_ID is required")?,
        );
        config.max_active_runtimes = writers;
        config.node_page_cache_bytes =
            number("BENCH_CACHE_BYTES", writers * 4 * 1024 * 1024)? as u64;
        config.node_page_cache_pages = (config.node_page_cache_bytes / 4096) as usize;
        config.node_compute_wal_bytes = writers as u64 * 128 * 1024 * 1024;
        config.archive.compaction_interval = Duration::ZERO;
        Some(
            RuntimeManager::open_remote(root, config, identity(0, regions), endpoints)
                .map_err(|e| e.to_string())?,
        )
    } else {
        None
    };
    let mut sqlite_sourceid = None;
    // Load all databases before the synchronized write window.
    for slot in 0..writers {
        let mut session = session(backend, root, manager.as_ref(), slot, regions)?;
        if sqlite_sourceid.is_none() {
            sqlite_sourceid = session.db().query("SELECT sqlite_source_id()")?;
        }
        session.db().exec("CREATE TABLE kv(id INTEGER PRIMARY KEY,n INTEGER NOT NULL,payload BLOB NOT NULL); CREATE INDEX kv_n ON kv(n);")?;
        let load_batch = (1024 * 1024 / workload.blob_bytes).clamp(1, 100);
        for first in (1..=rows).step_by(load_batch) {
            let mut sql = "BEGIN IMMEDIATE; INSERT INTO kv VALUES ".to_string();
            for id in first..=(first + load_batch - 1).min(rows) {
                if id != first {
                    sql.push(',');
                }
                let initial = if workload.mutation == "counter" {
                    hex::encode(payload(id))
                } else {
                    workload.values[0].clone()
                };
                sql.push_str(&format!("({id},{id},X'{initial}')"));
            }
            sql.push_str("; COMMIT;");
            session.maintain_wal()?;
            session.db().exec(&sql)?;
        }
    }
    if let Some(remote) = &remote {
        for region in 1..=regions {
            remote.op_region(region as u64, "archive")?;
        }
    }
    let warm = Arc::new(Gate::new());
    let measure = Arc::new(Gate::new());
    let (ready, opened) = std::sync::mpsc::channel::<Result<(), String>>();
    let (warmed, ready_to_measure) = std::sync::mpsc::channel::<Result<(), String>>();
    let (last, arrived) = std::sync::mpsc::channel();
    let validation = Arc::new(std::sync::Barrier::new(writers + 1));
    let mut workers = Vec::new();
    for slot in 0..writers {
        let (ready, warmed, last) = (ready.clone(), warmed.clone(), last.clone());
        let (warm, measure, manager) = (warm.clone(), measure.clone(), manager.clone());
        let validation = validation.clone();
        let (backend, root) = (backend.to_owned(), root.to_owned());
        let workload = workload.clone();
        workers.push(std::thread::spawn(move || {
            let opened = session(&backend, &root, manager.as_ref(), slot, regions);
            let _ = ready.send(opened.as_ref().map(|_| ()).map_err(Clone::clone));
            let mut session = opened?;
            let (_, end) = warm.wait();
            let mut total = 0;
            while Instant::now() < end {
                if let Err(error) = txn(&mut session, total, &workload) {
                    let _ = warmed.send(Err(error.clone()));
                    return Err(error);
                }
                total += 1;
            }
            warmed.send(Ok(())).map_err(|e| e.to_string())?;
            let (start, end) = measure.wait();
            let begin_cpu = frontend_cpu_ns();
            let begin_pages = session.lease.as_ref().map(|l| l.runtime().page_rpc_calls());
            let before_rotations = session.maintenance.wal_rotations;
            let mut samples = Vec::new();
            let mut buckets = vec![0u64; seconds as usize + 1];
            let mut phase_tail = Vec::new();
            let mut error = None;
            while Instant::now() < end {
                let phase = match txn(&mut session, total, &workload) {
                    Ok(phase) => phase,
                    Err(value) => {
                        error = Some(value);
                        break;
                    }
                };
                let elapsed = start.elapsed();
                if phase[0] >= 5.0 {
                    phase_tail.push(
                        json!({"end_ms":elapsed.as_secs_f64()*1000.,"phases":phase,"writer":slot}),
                    );
                }
                let second = elapsed.as_secs().min(seconds) as usize;
                buckets[second] += 1;
                samples.push(phase);
                total += 1;
            }
            let finish = start.elapsed();
            let cpu = frontend_cpu_ns()
                .zip(begin_cpu)
                .map(|(a, b)| a.saturating_sub(b))
                .unwrap_or(0);
            let page_rpcs = begin_pages
                .zip(session.lease.as_ref())
                .map(|(b, l)| l.runtime().page_rpc_calls() - b)
                .unwrap_or(0);
            let rotations = session.maintenance.wal_rotations - before_rotations;
            last.send(()).map_err(|e| e.to_string())?;
            // Fast writers must not validate whole databases while another
            // writer is still contributing measured CPU / I/O / TOS counters.
            validation.wait();
            if let Some(error) = error {
                return Err(error);
            }
            let expected = format!("{rows}:{}", rows * (rows + 1) / 2 + total * workload.batch);
            let observed = session.db().query("SELECT count(*)||':'||sum(n) FROM kv")?;
            if observed.as_deref() != Some(&expected) {
                return Err(format!(
                    "database {slot} checksum disagrees: {observed:?} vs {expected}"
                ));
            }
            if workload.mutation == "counter" {
                for id in 1..=rows {
                    let observed = session
                        .db()
                        .query(&format!("SELECT hex(payload) FROM kv WHERE id={id}"))?;
                    if observed.as_deref() != Some(hex::encode_upper(payload(id)).as_str()) {
                        return Err(format!("database {slot}, row {id} payload mismatch"));
                    }
                }
            } else {
                for parity in 0..2 {
                    let mismatches = session.db().query(&format!(
                        "SELECT count(*) FROM kv WHERE ((n-id)%2)={parity} AND payload <> X'{}'",
                        workload.values[parity]
                    ))?;
                    if mismatches.as_deref() != Some("0") {
                        return Err(format!("database {slot} BLOB mismatch: {mismatches:?}"));
                    }
                }
            }
            Ok((
                samples, buckets, finish, cpu, page_rpcs, rotations, phase_tail,
            ))
        }));
    }
    drop((ready, warmed, last));
    for _ in 0..writers {
        opened
            .recv_timeout(Duration::from_secs(120))
            .map_err(|e| e.to_string())??;
    }
    eprintln!("ready {writers} resident databases");
    warm.schedule(warmup);
    for _ in 0..writers {
        ready_to_measure
            .recv_timeout(Duration::from_secs(warmup + 120))
            .map_err(|e| e.to_string())??;
    }
    let before = region_stats(remote.as_ref(), regions)?;
    let before_cpu = crate::support::timing::process_usage();
    let timing_before = crate::support::timing::snapshot();
    let trace_window_start = crate::support::commit_trace::now();
    let archive_window_start = crate::support::archive_trace::now().map(|ns| ns + 200_000_000);
    measure.schedule(seconds);
    for _ in 0..writers {
        arrived
            .recv_timeout(Duration::from_secs(seconds + 120))
            .map_err(|e| e.to_string())?;
    }
    let timing_after = crate::support::timing::snapshot();
    let trace_window_end = crate::support::commit_trace::now();
    let after_cpu = crate::support::timing::process_usage();
    let after = region_stats(remote.as_ref(), regions)?;
    validation.wait();

    let mut samples = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
    let mut seconds_counts = vec![0; seconds as usize + 1];
    let mut finish = Duration::ZERO;
    let mut cpu = 0;
    let mut rpcs = 0;
    let mut rotations = 0;
    let mut tail = Vec::new();
    let mut writer_tps = Vec::new();
    for worker in workers {
        let (times, buckets, end, thread_cpu, page_rpcs, writer_rotations, slow) =
            worker.join().map_err(|_| "benchmark writer panicked")??;
        writer_tps.push(times.len() as f64 / end.as_secs_f64());
        finish = finish.max(end);
        cpu += thread_cpu;
        rpcs += page_rpcs;
        rotations += writer_rotations;
        for phase in times {
            for (series, value) in samples.iter_mut().zip(phase) {
                series.push(value);
            }
        }
        for (a, b) in seconds_counts.iter_mut().zip(buckets) {
            *a += b;
        }
        tail.extend(slow);
    }
    let count = samples[0].len();
    tail.sort_unstable_by(|a, b| {
        b["phases"][0]
            .as_f64()
            .unwrap()
            .total_cmp(&a["phases"][0].as_f64().unwrap())
    });
    let [latency, maintenance, update, commit] = samples.map(summarize);
    println!(
        "{}",
        json!({"backend":backend,"writers":writers,"regions":regions,"rows":rows,"batch":workload.batch,"blob_bytes":workload.blob_bytes,"mutation":workload.mutation,"warm_seconds":warmup,
        "sqlite_sourceid":sqlite_sourceid,"seconds":finish.as_secs_f64(),"txns":count,
        "tps":count as f64/finish.as_secs_f64(),"latency_ms":latency,"maintenance_ms":maintenance,
        "update_ms":update,"commit_ms":commit,"writer_tps":summarize(writer_tps.clone()),"writer_tps_by_slot":writer_tps,
        "frontend_cpu_ns":cpu,"client_process_before":before_cpu,"client_process_after":after_cpu,
        "page_rpcs":rpcs,"rotations":rotations,"txns_by_second":seconds_counts,"worst_txns":tail,
        "keeper_before":before,"keeper_after":after,
        "compute_timing_before":timing_before,"compute_timing_after":timing_after,"validation":true,
        "commit_trace":crate::support::commit_trace::snapshot((1,1)),
        "archive_window_ns":archive_window_start.map(|ns| [ns,ns+seconds*1_000_000_000]),
        "trace_window_ns":[trace_window_start,trace_window_end]})
    );
    Ok(())
}
