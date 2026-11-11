//! A stable logical MAIN. Only SQLite's checkpoint may change its page references.
//! Every reference resolves against committed Keeper history, independently of cache residency.
use super::*;
use crate::storage::page_directory::PageDirectory;
pub(super) use crate::storage::page_directory::PageRef;
use std::collections::HashMap;
use std::thread::ThreadId;

#[derive(Debug)]
pub(super) struct MainDirectory {
    pub base: Option<Arc<BaseImage>>,
    pub retained: Option<Arc<session::ReadView>>,
    pub logical_size: u64,
    pub view_lsn: Option<u64>,
    // Truncation permanently hides the old baseline's suffix, including after regrowth.
    pub base_limit: u64,
    pub pages: PageDirectory,
}

impl MainDirectory {
    pub(super) fn new(pages: PageDirectory) -> Self {
        Self {
            base: None,
            retained: None,
            logical_size: 0,
            view_lsn: None,
            base_limit: 0,
            pages,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct FrameRef {
    page: PageRef,
    salt: [u8; 8],
}

#[derive(Debug, Default)]
struct Checkpoint {
    copying: bool,
    pending: Option<FrameRef>,
}

#[derive(Debug, Default)]
pub(super) struct FrameDirectory {
    frames: HashMap<u32, FrameRef>,
    checkpoints: HashMap<ThreadId, Checkpoint>,
    #[cfg(test)]
    fail_after: Option<usize>,
}

impl FrameDirectory {
    pub(super) fn clear_frames(&mut self) {
        self.frames.clear();
    }
}

impl Runtime {
    pub(super) fn reset_main(&self, base: BaseImage) -> Result<(), String> {
        let size = base.logical_size();
        let view_lsn = Some(base.version());
        self.page_cache
            .begin_view(base.version(), (size / SQLITE_PAGE_SIZE as u64) as u32);
        let initial = self
            .main
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .retained
            .is_none();
        let retained = self
            .session
            .as_ref()
            .ok_or("missing WriterSession")?
            .retain_view(base.version(), initial)?;
        let mut main = self.main.write().unwrap_or_else(|e| e.into_inner());
        main.pages.clear()?;
        main.retained = Some(retained);
        main.base = Some(Arc::new(base));
        main.logical_size = size;
        main.view_lsn = view_lsn;
        main.base_limit = size;
        drop(main);
        *self.frames.lock().unwrap_or_else(|e| e.into_inner()) = FrameDirectory::default();
        Ok(())
    }

    pub(super) fn register_committed_frames<P: AsRef<[u8]>>(&self, record: &WalTxnRecordV1<P>) {
        // Benchmark ablation disables only optional cache admission. Frame
        // provenance, durable ACKs and all checkpoint invariants stay active.
        #[cfg(feature = "benchmarks")]
        let admit = {
            static ADMIT: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
            *ADMIT.get_or_init(|| std::env::var("BENCH_COMMIT_CACHE").as_deref() != Ok("false"))
        };
        #[cfg(not(feature = "benchmarks"))]
        let admit = true;
        let mut frames = self.frames.lock().unwrap_or_else(|e| e.into_inner());
        // Nonfinal occurrences of a page within a transaction are never shared versions.
        let mut final_frames = HashMap::new();
        for frame in &record.frames {
            final_frames.insert(frame.page_no, frame.frame_no);
        }
        for frame in &record.frames {
            if final_frames.get(&frame.page_no) != Some(&frame.frame_no) {
                continue;
            }
            let key = PageKey {
                version: record.commit_lsn,
                page_no: u64::from(frame.page_no),
            };
            let page = PageRef {
                key,
                checksum: crate::model::objects::checksum(frame.page_bytes.as_ref()),
                read_lsn: record.commit_lsn,
            };
            frames.frames.insert(
                frame.frame_no,
                FrameRef {
                    page,
                    salt: record.wal_salt,
                },
            );
            // Cache admission is optional after ACK. It cannot turn a durable commit into a failure.
            if admit && frame.page_no <= record.db_size_after_commit {
                let _ =
                    self.page_cache
                        .admit_committed(key, frame.page_bytes.as_ref(), page.checksum);
            }
        }
        self.page_cache.advance_view(
            record.previous_lsn,
            record.commit_lsn,
            record.db_size_after_commit,
            final_frames.keys().copied(),
        );
    }

    pub(crate) fn checkpoint_progress(&self, salt: [u8; 8], log: i32, backfill: i32) {
        let cut = {
            let mut state = self.lock_state();
            if salt != state.wal_salt || backfill < 0 {
                return;
            }
            state.checkpointed_frame = state.checkpointed_frame.max(backfill as u32);
            if log != backfill || log as u32 != state.last_frame {
                return;
            }
            state.commit_lsn
        };
        {
            let main = self.main.read().unwrap_or_else(|e| e.into_inner());
            if main.retained.as_ref().is_some_and(|v| v.floor >= cut) {
                return;
            }
        }
        // Publication is optional maintenance. Failure retains the older, safe
        // history floor; a successful SQLite checkpoint never becomes an error.
        let Some(session) = self.session.as_ref() else {
            return;
        };
        let Ok(retained) = session.retain_view(cut, false) else {
            return;
        };
        let state = self.lock_state();
        if state.wal_salt != salt || state.last_frame != log as u32 || state.commit_lsn != cut {
            return;
        }
        let mut main = self.main.write().unwrap_or_else(|e| e.into_inner());
        if main.retained.as_ref().is_some_and(|v| v.floor >= cut) {
            return;
        }
        let (fallback, base_lsn) = match main.base.as_deref() {
            Some(BaseImage::Remote(snapshot)) => {
                (Some(snapshot.clone()), snapshot.manifest().head_lsn)
            }
            Some(BaseImage::RegionOverlay { base, base_lsn, .. }) => (base.clone(), *base_lsn),
            _ => (None, 0),
        };
        main.base = Some(Arc::new(BaseImage::RegionOverlay {
            base: fallback,
            base_lsn,
            head_lsn: cut,
            page_size: SQLITE_PAGE_SIZE as u32,
            logical_page_count: (main.logical_size / SQLITE_PAGE_SIZE as u64) as u32,
        }));
        main.base_limit = main.logical_size;
        main.view_lsn = Some(cut);
        main.retained = Some(retained);
    }

    pub(crate) fn checkpoint_start(&self) -> Result<(), String> {
        let mut frames = self.frames.lock().unwrap_or_else(|e| e.into_inner());
        let cp = frames
            .checkpoints
            .entry(std::thread::current().id())
            .or_default();
        if cp.copying {
            return Err("nested SQLite checkpoint".into());
        }
        *cp = Checkpoint {
            copying: true,
            pending: None,
        };
        Ok(())
    }

    pub(crate) fn checkpoint_done(&self) {
        let mut frames = self.frames.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(cp) = frames.checkpoints.get_mut(&std::thread::current().id()) {
            cp.copying = false;
            cp.pending = None;
        }
    }

    pub(crate) fn checkpoint_wal_read(&self, offset: u64, bytes: &[u8]) -> Result<(), String> {
        let mut frames = self.frames.lock().unwrap_or_else(|e| e.into_inner());
        let thread = std::thread::current().id();
        if !frames.checkpoints.get(&thread).is_some_and(|c| c.copying) {
            return Ok(());
        }
        if offset < 56 || !(offset - 56).is_multiple_of(4120) || bytes.len() != SQLITE_PAGE_SIZE {
            return Err("unexpected WAL read during SQLite checkpoint".into());
        }
        let number = u32::try_from((offset - 56) / 4120 + 1).map_err(|_| "WAL frame overflow")?;
        let frame = *frames
            .frames
            .get(&number)
            .ok_or("checkpoint read is not an acknowledged final WAL frame")?;
        if frame.salt != self.lock_state().wal_salt || crate::model::objects::checksum(bytes) != frame.page.checksum
        {
            return Err("checkpoint WAL frame identity/checksum mismatch".into());
        }
        frames.checkpoints.get_mut(&thread).unwrap().pending = Some(frame);
        Ok(())
    }

    pub(crate) fn checkpoint_main_write(&self, offset: u64, bytes: &[u8]) -> Result<(), String> {
        if !offset.is_multiple_of(SQLITE_PAGE_SIZE as u64) || bytes.len() != SQLITE_PAGE_SIZE {
            return Err("unaligned checkpoint MAIN write".into());
        }
        let page = {
            let mut frames = self.frames.lock().unwrap_or_else(|e| e.into_inner());
            #[cfg(test)]
            if let Some(remaining) = frames.fail_after.as_mut() {
                if *remaining == 0 {
                    frames.fail_after = None;
                    return Err("injected checkpoint write failure".into());
                }
                *remaining -= 1;
            }
            let cp = frames
                .checkpoints
                .get_mut(&std::thread::current().id())
                .filter(|c| c.copying)
                .ok_or("MAIN write outside SQLite checkpoint")?;
            cp.pending
                .take()
                .ok_or("MAIN write without preceding WAL read")?
                .page
        };
        if page.key.page_no != offset / SQLITE_PAGE_SIZE as u64 + 1
            || page.checksum != crate::model::objects::checksum(bytes)
        {
            return Err("checkpoint MAIN write does not match WAL read".into());
        }
        crate::support::failpoint::crash("compute-before-main-publish");
        let _ = self.page_cache.try_put(page.key, bytes);
        let mut main = self.main.write().unwrap_or_else(|e| e.into_inner());
        main.view_lsn = None;
        main.pages.insert(page)?;
        main.logical_size = main.logical_size.max(offset + bytes.len() as u64);
        crate::support::failpoint::crash("compute-after-main-publish");
        Ok(())
    }

    pub(crate) fn checkpoint_main_truncate(&self, size: u64) -> Result<(), String> {
        if !size.is_multiple_of(SQLITE_PAGE_SIZE as u64) {
            return Err("unaligned MAIN truncate".into());
        }
        if !self
            .frames
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .checkpoints
            .contains_key(&std::thread::current().id())
        {
            return Err("MAIN truncate outside SQLite checkpoint".into());
        }
        let mut main = self.main.write().unwrap_or_else(|e| e.into_inner());
        main.logical_size = size;
        main.base_limit = main.base_limit.min(size);
        main.pages.truncate(size / SQLITE_PAGE_SIZE as u64)?;
        Ok(())
    }

    pub(super) fn read_virtual_main(
        &self,
        pinned: &MainHandle,
        offset: u64,
        output: &mut [u8],
    ) -> Result<ReadOutcome, String> {
        let mut result = ReadOutcome {
            short_read: false,
            cache_hits: 0,
            cache_misses: 0,
        };
        let mut done = 0;
        while done < output.len() {
            let absolute = offset
                .checked_add(done as u64)
                .ok_or("MAIN read offset overflow")?;
            let page_no = absolute / SQLITE_PAGE_SIZE as u64 + 1;
            let (page, base, size, base_limit, view_lsn, retained) = {
                let main = pinned.main.read().unwrap_or_else(|e| e.into_inner());
                (
                    main.pages.get(page_no)?,
                    main.base.clone(),
                    main.logical_size,
                    main.base_limit,
                    main.view_lsn,
                    main.retained
                        .clone()
                        .ok_or("MAIN has no retained ReadView")?,
                )
            };
            if absolute >= size {
                output[done..].fill(0);
                result.short_read = true;
                break;
            }
            let start = absolute as usize % SQLITE_PAGE_SIZE;
            let count = (SQLITE_PAGE_SIZE - start)
                .min(output.len() - done)
                .min((size - absolute) as usize);
            if page.is_none() && (page_no - 1) * SQLITE_PAGE_SIZE as u64 >= base_limit {
                output[done..done + count].fill(0);
                done += count;
                continue;
            }
            let metadata_miss = page.is_none();
            let mut page = match page {
                Some(page) => page,
                None => self.resolve_baseline(
                    pinned,
                    base.as_ref().ok_or("MAIN is not initialized")?,
                    page_no,
                    &retained,
                )?,
            };
            if let Some(base) = base.as_ref() {
                page.read_lsn = page.read_lsn.max(base.version());
            }
            if let Some(cut) = view_lsn {
                let _ = self.page_cache.confirm_visible(page.key, cut);
            }
            let hit = self.page_cache.read_into(
                page.key,
                start,
                &mut output[done..done + count],
                |_| self.read_references(pinned, base.as_deref(), page, &retained),
            )? && !metadata_miss;
            result.cache_hits += u64::from(hit);
            result.cache_misses += u64::from(!hit);
            done += count;
        }
        let mut state = self.lock_state();
        state.page_cache_hits += result.cache_hits;
        state.page_cache_misses += result.cache_misses;
        Ok(result)
    }

    fn read_references(
        &self,
        pinned: &MainHandle,
        base: Option<&BaseImage>,
        requested: PageRef,
        retained: &Arc<session::ReadView>,
    ) -> Result<Vec<u8>, String> {
        let page_no = requested.key.page_no;
        if requested.read_lsn == 0 && page_no == 1 {
            return Ok(empty_sqlite_page());
        }
        let count = pinned
            .readahead
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .count(page_no, self.page_cache.capacity());
        let mut pages = vec![requested];
        {
            let main = pinned.main.read().unwrap_or_else(|e| e.into_inner());
            for number in page_no + 1..page_no + count as u64 {
                if let Some(mut page) = main.pages.get(number)? {
                    if let Some(base) = base {
                        page.read_lsn = page.read_lsn.max(base.version());
                    }
                    if page.read_lsn == requested.read_lsn && !self.page_cache.contains(page.key) {
                        pages.push(page);
                    }
                }
            }
        }
        let base_lsn = match base {
            Some(BaseImage::Remote(snapshot)) => snapshot.manifest().head_lsn,
            Some(BaseImage::RegionOverlay { base_lsn, .. }) => *base_lsn,
            _ => 0,
        };
        let entries = self.read_keeper_pages(
            pages.iter().map(|p| p.key.page_no as u32).collect(),
            base_lsn.min(requested.read_lsn),
            requested.read_lsn,
            retained,
        )?;
        let mut result = None;
        for (entry, expected) in entries.into_iter().zip(pages) {
            let bytes = match entry.result {
                ReadPageResult::Found {
                    page: bytes,
                    source_lsn,
                } if source_lsn == expected.key.version => bytes,
                ReadPageResult::NotInTail => match base {
                    Some(BaseImage::Remote(snapshot))
                    | Some(BaseImage::RegionOverlay {
                        base: Some(snapshot),
                        ..
                    }) => self.read_snapshot_page(snapshot, expected.key)?,
                    _ => return Err("checkpoint page missing from retained history".into()),
                },
                ReadPageResult::PageAbsent => vec![0; SQLITE_PAGE_SIZE],
                _ => return Err("Keeper returned a different page version".into()),
            };
            if crate::model::objects::checksum(&bytes) != expected.checksum {
                return Err("Keeper page checksum differs from MAIN reference".into());
            }
            if expected.key == requested.key {
                result = Some(bytes);
            } else {
                let _ = self.page_cache.try_put(expected.key, &bytes);
            }
        }
        result.ok_or_else(|| "Keeper omitted requested checkpoint page".into())
    }

    fn read_keeper_pages(
        &self,
        pages: Vec<u32>,
        base_lsn: u64,
        at_lsn: u64,
        retained: &Arc<session::ReadView>,
    ) -> Result<Vec<crate::keeper::rpc::ReadPageEntry>, String> {
        self.page_rpc_calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        crate::support::rotation::measure_read(
            crate::support::rotation::Read::KeeperPages,
            || {
                self.keeper_rpc
                    .read_pages(
                        &self.keeper_endpoint,
                        &self.identity,
                        pages,
                        base_lsn,
                        at_lsn,
                        retained.token,
                    )
                    .map_err(|e| e.to_string())
            },
            |entries| {
                entries
                    .iter()
                    .map(|entry| match &entry.result {
                        ReadPageResult::Found { page, .. } => page.len(),
                        _ => 0,
                    })
                    .sum()
            },
        )
    }

    fn resolve_baseline(
        &self,
        pinned: &MainHandle,
        base: &Arc<BaseImage>,
        page_no: u64,
        retained: &Arc<session::ReadView>,
    ) -> Result<PageRef, String> {
        if let Some((key, checksum)) = self.page_cache.known_at(base.version(), page_no) {
            let page = PageRef {
                key,
                checksum,
                read_lsn: base.version(),
            };
            let main = pinned.main.read().unwrap_or_else(|e| e.into_inner());
            if main
                .base
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, base))
                && (page_no - 1) * (SQLITE_PAGE_SIZE as u64) < main.base_limit
            {
                return main.pages.get_or_insert(page);
            }
            return Ok(page);
        }
        let mut resolved = Vec::new();
        match base.as_ref() {
            BaseImage::Empty => resolved.push((1, 0, empty_sqlite_page())),
            BaseImage::Remote(snapshot) => {
                let key = PageKey {
                    version: base.version(),
                    page_no,
                };
                let (bytes, _) = self
                    .page_cache
                    .read_through(key, |key| self.read_snapshot_page(snapshot, key))?;
                resolved.push((page_no, base.version(), bytes));
            }
            BaseImage::RegionOverlay {
                base: fallback,
                base_lsn,
                head_lsn,
                logical_page_count,
                ..
            } => {
                let count = pinned
                    .readahead
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .count(page_no, self.page_cache.capacity());
                let end = (page_no + count as u64).min(u64::from(*logical_page_count) + 1);
                let pages = {
                    let main = pinned.main.read().unwrap_or_else(|e| e.into_inner());
                    let mut pages = Vec::new();
                    for number in page_no..end {
                        if number == page_no || main.pages.get(number)?.is_none() {
                            pages.push(number as u32);
                        }
                    }
                    pages
                };
                let entries = self
                    .read_keeper_pages(pages, *base_lsn, *head_lsn, retained)
                    .map_err(|e| e.to_string())?;
                if count > 1 {
                    let next_end = (end + count as u64).min(u64::from(*logical_page_count) + 1);
                    self.prefetch_baseline(
                        *base_lsn,
                        *head_lsn,
                        (end..next_end).map(|n| n as u32).collect(),
                        retained.clone(),
                    );
                }
                for entry in entries {
                    let (version, bytes) = match entry.result {
                        ReadPageResult::Found { page, source_lsn } => (source_lsn, page),
                        ReadPageResult::PageAbsent => (0, vec![0; SQLITE_PAGE_SIZE]),
                        ReadPageResult::NotInTail => match fallback {
                            Some(snapshot) => (
                                *base_lsn,
                                self.read_snapshot_page(
                                    snapshot,
                                    PageKey {
                                        version: *base_lsn,
                                        page_no: u64::from(entry.page_no),
                                    },
                                )?,
                            ),
                            None if entry.page_no == 1 => (0, empty_sqlite_page()),
                            None => return Err("baseline page missing".into()),
                        },
                    };
                    resolved.push((u64::from(entry.page_no), version, bytes));
                }
            }
        }
        let mut requested = None;
        for (number, version, bytes) in resolved {
            let key = PageKey {
                version,
                page_no: number,
            };
            let page = PageRef {
                key,
                checksum: crate::model::objects::checksum(&bytes),
                read_lsn: base.version(),
            };
            let _ = self.page_cache.try_put(key, &bytes);
            // A cache failure loses the optimization, never the committed bytes.
            let _ = self.page_cache.confirm_visible(key, base.version());
            let main = pinned.main.read().unwrap_or_else(|e| e.into_inner());
            // A late baseline response never overwrites a checkpoint update.
            if main
                .base
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, base))
                && (number - 1) * (SQLITE_PAGE_SIZE as u64) < main.base_limit
            {
                main.pages.get_or_insert(page)?;
            }
            if number == page_no {
                requested = Some(main.pages.get(number)?.unwrap_or(page));
            }
        }
        requested.ok_or_else(|| "Keeper batch omitted requested page".into())
    }
}

#[cfg(test)]
mod tests;
