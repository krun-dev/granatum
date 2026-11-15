//! Independently cancellable/joinable archive and compaction schedulers.
use super::*;
pub(super) type WorkerSignal = Arc<(Mutex<bool>, Condvar)>;
pub(super) struct BackgroundWorker {
    pub(super) stop: Arc<(Mutex<bool>, Condvar)>,
    pub(super) worker: Option<std::thread::JoinHandle<()>>,
}

impl Drop for BackgroundWorker {
    fn drop(&mut self) {
        let (lock, changed) = &*self.stop;
        *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
        changed.notify_all();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

pub(super) fn start_compactor(
    service: Arc<KeeperService>,
    handle: Handle,
    store: Arc<dyn crate::storage::objects::ObjectStore>,
    interval: Duration,
) -> BackgroundWorker {
    let stop: WorkerSignal = Arc::new((Mutex::new(false), Condvar::new()));
    let signal = stop.clone();
    let worker = std::thread::spawn(move || {
        let mut due = BTreeMap::<u64, Instant>::new();
        let mut cursor = BTreeMap::<u64, WalIdentityV1>::new();
        loop {
            if *signal.0.lock().unwrap_or_else(|e| e.into_inner()) {
                return;
            }
            let regions = service
                .regions
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .values()
                .cloned()
                .collect::<Vec<_>>();
            for region in regions {
                if !region.ready.load(Ordering::Acquire)
                    || region.region_raft.metrics().borrow_watched().current_leader
                        != Some(service.node_id)
                {
                    continue;
                }
                let last = due.entry(region.region_id).or_insert_with(Instant::now);
                if last.elapsed() < interval {
                    continue;
                }
                *last = Instant::now();
                match handle.block_on(
                    region
                        .region_state
                        .compaction_candidate(cursor.get(&region.region_id)),
                ) {
                    Ok(Some(identity)) => {
                        cursor.insert(region.region_id, identity.clone());
                        let result = compact_database(
                            &service,
                            &handle,
                            &identity,
                            store.clone(),
                            Some(signal.clone()),
                        );
                        if let Err(error) = result {
                            eprintln!("granatum: Region {} compaction: {error}", region.region_id);
                        }
                    }
                    Ok(None) => {}
                    Err(error) => eprintln!(
                        "granatum: Region {} compaction scan: {error}",
                        region.region_id
                    ),
                }
            }
            let guard = signal.0.lock().unwrap_or_else(|e| e.into_inner());
            if *guard {
                return;
            }
            let _guard = signal
                .1
                .wait_timeout(guard, interval.min(Duration::from_millis(250)))
                .unwrap_or_else(|e| e.into_inner());
        }
    });

    BackgroundWorker {
        stop,
        worker: Some(worker),
    }
}
pub(super) fn start_archiver(
    service: Arc<KeeperService>,
    handle: Handle,
    store: Arc<dyn crate::storage::objects::ObjectStore>,
    config: ArchiveConfig,
) -> BackgroundWorker {
    let stop = Arc::new((Mutex::new(false), Condvar::new()));
    let signal = stop.clone();
    let worker = std::thread::spawn(move || {
        // Each active Region stages at most two segments.
        const MAX_ACTIVE_ARCHIVES: usize = 2;
        let mut pending: BTreeMap<u64, (Instant, Instant, u32)> = BTreeMap::new();
        let mut active: BTreeMap<_, tokio::task::JoinHandle<_>> = BTreeMap::new();
        let mut last_scheduled = 0;
        let poll = config
            .interval
            .clamp(Duration::from_millis(10), Duration::from_millis(250));
        loop {
            if *signal.0.lock().unwrap_or_else(|e| e.into_inner()) {
                for (_, job) in active {
                    let _ = handle.block_on(job);
                }
                return;
            }
            for (region_id, job) in active.extract_if(.., |_, job| job.is_finished()) {
                let entry = pending
                    .get_mut(&region_id)
                    .expect("active archive has a schedule");
                let now = Instant::now();
                match handle.block_on(job) {
                    Ok((archived_seq, observed_seq, true)) => {
                        if archived_seq >= observed_seq {
                            entry.0 = now;
                        }
                        entry.1 = now;
                        entry.2 = 0;
                    }
                    _ => {
                        entry.2 = entry.2.saturating_add(1);
                        entry.1 = now + Duration::from_millis(250u64 << entry.2.min(7));
                    }
                }
            }
            let regions = service
                .regions
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .values()
                .cloned()
                .collect::<Vec<_>>();
            let first = regions.partition_point(|region| region.region_id <= last_scheduled);
            for region in regions[first..].iter().chain(&regions[..first]) {
                if active.len() >= MAX_ACTIVE_ARCHIVES {
                    break;
                }
                let region_id = region.region_id;
                if active.contains_key(&region_id)
                    || !region.ready.load(Ordering::Acquire)
                    || region.region_raft.metrics().borrow_watched().current_leader
                        != Some(service.node_id)
                {
                    continue;
                }
                region
                    .archive_status
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .enabled = true;
                let Ok(state) = handle.block_on(region.region_state.journal_state()) else {
                    continue;
                };
                if state.unarchived_bytes == 0 && state.pending.is_none() {
                    pending.remove(&region_id);
                    continue;
                }
                let now = Instant::now();
                let entry = pending.entry(region_id).or_insert((now, now, 0));
                if now < entry.1
                    || (state.pending.is_none()
                        && state.unarchived_bytes < config.target_bytes
                        && now.duration_since(entry.0) < config.interval)
                {
                    continue;
                }
                let namespace = crate::formats::journal::Namespace {
                    cluster_id: service.cluster_id.clone(),
                    region_id,
                    incarnation: region.incarnation,
                };
                let (service, store, region, runtime) = (
                    service.clone(),
                    store.clone(),
                    region.clone(),
                    handle.clone(),
                );
                use crate::support::archive_trace as trace;
                trace::record(
                    "schedule",
                    region_id,
                    state.archive_revision + 1,
                    trace::now(),
                    state.unarchived_bytes,
                    state.region_seq,
                );
                let job = handle.spawn_blocking(move || {
                    region
                        .archive_status
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .attempts += 1;
                    let result = archive_region(
                        &service,
                        &runtime,
                        namespace,
                        store.as_ref(),
                        archive::ArchiveMode::Pipeline,
                    );
                    let mut stats = region
                        .archive_status
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    let (archived_seq, success) = match result {
                        Ok(done) => {
                            stats.last_error = None;
                            (done.map_or(0, |done| done.archived_region_seq), true)
                        }
                        Err(error) => {
                            stats.failures += 1;
                            stats.last_error = Some(error);
                            (0, false)
                        }
                    };
                    (archived_seq, state.region_seq, success)
                });
                active.insert(region_id, job);
                last_scheduled = region_id;
            }
            let guard = signal.0.lock().unwrap_or_else(|e| e.into_inner());
            if *guard {
                continue;
            }
            let _guard = signal
                .1
                .wait_timeout(guard, poll)
                .unwrap_or_else(|e| e.into_inner());
        }
    });

    BackgroundWorker {
        stop,
        worker: Some(worker),
    }
}

/// Recovery never holds the archive lock during object I/O or replay.
pub(super) fn start_recovery(
    service: Arc<KeeperService>,
    handle: Handle,
    store: Arc<dyn crate::storage::objects::ObjectStore>,
) -> BackgroundWorker {
    let stop: WorkerSignal = Arc::new((Mutex::new(false), Condvar::new()));
    let signal = stop.clone();
    let worker = std::thread::spawn(move || {
        let mut due = BTreeMap::<u64, Instant>::new();
        let mut gc_due = BTreeMap::<u64, Instant>::new();
        loop {
            let regions = service
                .regions
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .values()
                .cloned()
                .collect::<Vec<_>>();
            for region in regions {
                if *signal.0.lock().unwrap_or_else(|e| e.into_inner()) {
                    return;
                }
                if !region.ready.load(Ordering::Acquire)
                    || region.region_raft.metrics().borrow_watched().current_leader
                        != Some(service.node_id)
                {
                    continue;
                }
                let next_gc = gc_due
                    .entry(region.region_id)
                    .or_insert_with(|| Instant::now() + Duration::from_secs(60));
                if Instant::now() >= *next_gc {
                    *next_gc = Instant::now() + Duration::from_secs(60);
                    let namespace = crate::formats::journal::Namespace {
                        cluster_id: service.cluster_id.clone(),
                        region_id: region.region_id,
                        incarnation: region.incarnation,
                    };
                    let now = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_micros() as i64);
                    if let (Ok(now), Ok(retention)) =
                        (now, crate::storage::recovery::retention_secs_from_env())
                    {
                        match history_gc::collect_history(
                            &service,
                            &handle,
                            &namespace,
                            store.as_ref(),
                            now,
                            retention,
                        ) {
                            Ok((_, false)) => {
                                *next_gc = Instant::now() + Duration::from_millis(100)
                            }
                            Ok((_, true)) => (),
                            Err(error) => eprintln!(
                                "granatum: Region {} history GC: {error}",
                                region.region_id
                            ),
                        }
                    }
                }
                if due
                    .get(&region.region_id)
                    .is_some_and(|t| *t > Instant::now())
                {
                    continue;
                }
                due.insert(
                    region.region_id,
                    Instant::now() + region.journal_maintenance.recovery_interval,
                );
                let journal = match handle.block_on(region.region_state.journal_state()) {
                    Ok(j) if j.archive_revision > 0 => j,
                    _ => continue,
                };
                let behind = match region.recovery_cache.try_lock() {
                    Ok(cache) => cache
                        .as_ref()
                        .is_none_or(|s| s.cursor.revision < journal.archive_revision),
                    Err(_) => continue,
                };
                if !behind
                    && !handle.block_on(
                        region.region_state.recovery_needs_work(
                            journal.archived_seq,
                            journal.committed_at_micros,
                            region
                                .journal_maintenance
                                .recovery_checkpoint_interval
                                .as_micros() as i64,
                        ),
                    )
                {
                    continue;
                }
                let namespace = crate::formats::journal::Namespace {
                    cluster_id: service.cluster_id.clone(),
                    region_id: region.region_id,
                    incarnation: region.incarnation,
                };
                if let Err(error) = recovery::update_recovery_root(
                    &region,
                    &handle,
                    store.as_ref(),
                    &namespace,
                    false,
                ) {
                    eprintln!("granatum: Region {} recovery: {error}", region.region_id);
                    due.insert(
                        region.region_id,
                        Instant::now()
                            + region
                                .journal_maintenance
                                .recovery_interval
                                .max(Duration::from_secs(1)),
                    );
                }
            }
            let lock = signal.0.lock().unwrap_or_else(|e| e.into_inner());
            if *lock {
                return;
            }
            let _ = signal
                .1
                .wait_timeout(lock, Duration::from_millis(10))
                .unwrap_or_else(|e| e.into_inner());
        }
    });
    BackgroundWorker {
        stop,
        worker: Some(worker),
    }
}
