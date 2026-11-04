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
                    || region.region_raft.metrics().borrow().current_leader != Some(service.node_id)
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
        let mut pending: BTreeMap<u64, (Instant, Instant, u32)> = BTreeMap::new();
        let poll = config
            .interval
            .min(Duration::from_millis(250))
            .max(Duration::from_millis(10));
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
                    || region.region_raft.metrics().borrow().current_leader != Some(service.node_id)
                {
                    continue;
                }
                region
                    .archive_status
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .enabled = true;
                let state = match handle.block_on(region.region_state.journal_state()) {
                    Ok(state) if !state.checkpoint_used => state,
                    _ => continue,
                };
                // Finish bounded recovery work even if no new transaction
                // advances the checkpoint's time threshold. try_lock avoids
                // blocking scheduling behind an explicit recovery checkpoint.
                let idle_catchup = state.unarchived_bytes == 0
                    && state.archive_revision > 0
                    && region.recovery_cache.try_lock().is_ok_and(|cache| {
                        cache.as_ref().is_none_or(|projection| {
                            projection.cursor.revision < state.archive_revision
                        })
                    });
                if state.unarchived_bytes == 0
                    && state.pending.is_none()
                    && !idle_catchup
                    && !handle.block_on(
                        region
                            .region_state
                            .recovery_needs_work(state.archived_seq, state.committed_at_micros),
                    )
                {
                    pending.remove(&region.region_id);
                    continue;
                }
                let now = Instant::now();
                let entry = pending.entry(region.region_id).or_insert((now, now, 0));
                if now < entry.1
                    || (state.pending.is_none()
                        && !idle_catchup
                        && state.unarchived_bytes < config.target_bytes
                        && now.duration_since(entry.0) < config.interval)
                {
                    continue;
                }
                let namespace = crate::formats::journal::Namespace {
                    cluster_id: service.cluster_id.clone(),
                    region_id: region.region_id,
                    incarnation: region.incarnation,
                };
                region
                    .archive_status
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .attempts += 1;
                match archive_region(&service, &handle, namespace, store.as_ref()) {
                    Ok(result) => {
                        // Only a prefix of an already observed backlog should
                        // drain immediately; newly arrived tail gets a fresh interval.
                        if result
                            .as_ref()
                            .is_some_and(|done| done.archived_region_seq >= state.region_seq)
                        {
                            entry.0 = Instant::now();
                        }
                        entry.2 = 0;
                        entry.1 = Instant::now();
                        let mut stats = region
                            .archive_status
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        stats.completed_batches += u64::from(result.is_some());
                        stats.last_error = None;
                    }
                    Err(error) => {
                        entry.2 = entry.2.saturating_add(1);
                        entry.1 = Instant::now()
                            + Duration::from_millis(250u64.saturating_mul(1u64 << entry.2.min(7)));
                        let mut stats = region
                            .archive_status
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        stats.failures += 1;
                        stats.last_error = Some(error);
                    }
                }
            }
            let lock = signal.0.lock().unwrap_or_else(|e| e.into_inner());
            if *lock {
                return;
            }
            let _ = signal
                .1
                .wait_timeout(lock, poll)
                .unwrap_or_else(|e| e.into_inner());
        }
    });

    BackgroundWorker {
        stop,
        worker: Some(worker),
    }
}
