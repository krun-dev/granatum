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

/// Decode the whole batch before publishing any bytes or directory references.
/// RPC has already checked request ordering and cut; known MAIN references add
/// exact version/checksum constraints that an unknown baseline cannot supply.
pub(super) fn decode_pages(
    entries: Vec<crate::keeper::rpc::ReadPageEntry>,
    cut: u64,
    expected: Option<&[PageRef]>,
) -> Result<Vec<(PageRef, Vec<u8>)>, String> {
    if expected.is_some_and(|pages| pages.len() != entries.len()) {
        return Err("Keeper batch omitted MAIN references".into());
    }
    entries
        .into_iter()
        .enumerate()
        .map(|(index, entry)| {
            let (version, bytes) = match entry.result {
                ReadPageResult::Found { source_lsn, page }
                    if source_lsn <= cut && page.len() == SQLITE_PAGE_SIZE =>
                {
                    (source_lsn, page)
                }
                ReadPageResult::PageAbsent => (0, vec![0; SQLITE_PAGE_SIZE]),
                ReadPageResult::NotInTail if entry.page_no == 1 => (0, empty_sqlite_page()),
                _ => return Err("Keeper page missing or invalid at retained cut".into()),
            };
            let page = PageRef {
                key: PageKey {
                    version,
                    page_no: u64::from(entry.page_no),
                },
                checksum: crate::model::objects::checksum(&bytes),
                read_lsn: cut,
            };
            if expected.is_some_and(|pages| {
                pages[index].key != page.key || pages[index].checksum != page.checksum
            }) {
                return Err("Keeper page differs from MAIN reference".into());
            }
            Ok((page, bytes))
        })
        .collect()
}

pub(super) fn cache_page(cache: &PageCache, page: PageRef, bytes: &[u8], visible_at: Option<u64>) {
    // Admission is optional: failure loses an optimization, not committed data.
    let _ = cache.try_put(page.key, bytes);
    if let Some(cut) = visible_at {
        let _ = cache.confirm_visible(page.key, cut);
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
        let mut admitted: Vec<(u32, &[u8], [u8; 16])> = Vec::with_capacity(record.frames.len());
        let mut all_changed: Vec<u32> = Vec::with_capacity(record.frames.len());
        if record.frames.len() <= 16 {
            for (idx, frame) in record.frames.iter().enumerate() {
                let is_final = !record.frames[idx + 1..]
                    .iter()
                    .any(|later| later.page_no == frame.page_no);
                if !is_final {
                    continue;
                }
                all_changed.push(frame.page_no);
                let key = PageKey {
                    version: record.commit_lsn,
                    page_no: u64::from(frame.page_no),
                };
                let checksum = crate::model::objects::checksum(frame.page_bytes.as_ref());
                let page = PageRef {
                    key,
                    checksum,
                    read_lsn: record.commit_lsn,
                };
                frames.frames.insert(
                    frame.frame_no,
                    FrameRef {
                        page,
                        salt: record.wal_salt,
                    },
                );
                if admit && frame.page_no <= record.db_size_after_commit {
                    admitted.push((frame.page_no, frame.page_bytes.as_ref(), checksum));
                }
            }
        } else {
            let mut final_frames = HashMap::with_capacity(record.frames.len());
            for frame in &record.frames {
                final_frames.insert(frame.page_no, frame.frame_no);
            }
            for frame in &record.frames {
                if final_frames.get(&frame.page_no) != Some(&frame.frame_no) {
                    continue;
                }
                all_changed.push(frame.page_no);
                let key = PageKey {
                    version: record.commit_lsn,
                    page_no: u64::from(frame.page_no),
                };
                let checksum = crate::model::objects::checksum(frame.page_bytes.as_ref());
                let page = PageRef {
                    key,
                    checksum,
                    read_lsn: record.commit_lsn,
                };
                frames.frames.insert(
                    frame.frame_no,
                    FrameRef {
                        page,
                        salt: record.wal_salt,
                    },
                );
                if admit && frame.page_no <= record.db_size_after_commit {
                    admitted.push((frame.page_no, frame.page_bytes.as_ref(), checksum));
                }
            }
        }
        drop(frames);
        self.page_cache.admit_committed_and_advance_view(
            record.previous_lsn,
            record.commit_lsn,
            record.db_size_after_commit,
            &admitted,
            &all_changed,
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
        main.base = Some(Arc::new(BaseImage {
            head_lsn: cut,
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
        self.active_checkpoints
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    pub(crate) fn checkpoint_done(&self) {
        let mut frames = self.frames.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(cp) = frames.checkpoints.get_mut(&std::thread::current().id()) {
            if cp.copying {
                cp.copying = false;
                cp.pending = None;
                self.active_checkpoints
                    .fetch_sub(1, std::sync::atomic::Ordering::Release);
            }
        }
    }

    pub(crate) fn checkpoint_wal_read(&self, offset: u64, bytes: &[u8]) -> Result<(), String> {
        if self
            .active_checkpoints
            .load(std::sync::atomic::Ordering::Acquire)
            == 0
        {
            return Ok(());
        }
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
        if frame.salt != self.lock_state().wal_salt
            || crate::model::objects::checksum(bytes) != frame.page.checksum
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
            let hit = self.page_cache.read_into_visible(
                page.key,
                view_lsn,
                start,
                &mut output[done..done + count],
                |_| self.read_references(pinned, base.as_deref(), page, &retained),
            )? && !metadata_miss;
            result.cache_hits += u64::from(hit);
            result.cache_misses += u64::from(!hit);
            done += count;
        }
        if result.cache_hits > 0 {
            self.page_cache_hits
                .fetch_add(result.cache_hits, std::sync::atomic::Ordering::Relaxed);
        }
        if result.cache_misses > 0 {
            self.page_cache_misses
                .fetch_add(result.cache_misses, std::sync::atomic::Ordering::Relaxed);
        }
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
        let entries = self.read_keeper_pages(
            pages.iter().map(|p| p.key.page_no as u32).collect(),
            0,
            requested.read_lsn,
            retained,
        )?;
        let mut result = None;
        for (page, bytes) in decode_pages(entries, requested.read_lsn, Some(&pages))? {
            // read_into owns admission of its requested key. Re-entering that
            // same single-flight loader here would deadlock.
            if page.key == requested.key {
                result = Some(bytes);
            } else {
                cache_page(&self.page_cache, page, &bytes, None);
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
        let resolved = if base.head_lsn == 0 {
            decode_pages(
                vec![crate::keeper::rpc::ReadPageEntry {
                    page_no: 1,
                    result: ReadPageResult::NotInTail,
                }],
                0,
                None,
            )?
        } else {
            let count = pinned
                .readahead
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .count(page_no, self.page_cache.capacity());
            // On page 1 of small DBs (<= 256 pages), co-fetch up to 32 pages in
            // one RPC so cold DB opens warm the root/schema/leaf set in 1 RTT.
            // Keep random single-page misses narrow so point-read latency stays low.
            let max_page = u64::from(base.logical_page_count) + 1;
            let budget = (self.page_cache.capacity() / 2).max(1) as u64;
            let (fetch_start, fetch_end) = if count > 1 {
                (page_no, (page_no + count as u64).min(max_page))
            } else if page_no == 1 && base.logical_page_count <= 256 && budget >= 16 {
                (1, (1 + budget.min(32)).min(max_page))
            } else if page_no == 1 && budget >= 16 {
                // PageBase stores pages 1..=16 in a single chunk; co-fetching them
                // warms the SQLite header, schema, and B-tree root in 1 RPC with 0 extra OSS GETs.
                (1, 17u64.min(max_page))
            } else {
                (page_no, (page_no + 1).min(max_page))
            };
            let pages = {
                let main = pinned.main.read().unwrap_or_else(|e| e.into_inner());
                let mut pages = Vec::with_capacity((fetch_end - fetch_start) as usize);
                for number in fetch_start..fetch_end {
                    if number == page_no || main.pages.get(number)?.is_none() {
                        pages.push(number as u32);
                    }
                }
                pages
            };
            let entries = self.read_keeper_pages(pages, 0, base.head_lsn, retained)?;
            let resolved = decode_pages(entries, base.head_lsn, None)?;
            if count > 1 {
                let next_end = (fetch_end + count as u64).min(max_page);
                self.prefetch_baseline(
                    0,
                    base.head_lsn,
                    (fetch_end..next_end).map(|n| n as u32).collect(),
                    retained.clone(),
                );
            }
            resolved
        };
        let mut requested = None;
        for (page, bytes) in resolved {
            let number = page.key.page_no;
            cache_page(&self.page_cache, page, &bytes, Some(base.version()));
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
