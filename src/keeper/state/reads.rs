//! Fixed-view reads and lock-free immutable archive-directory cursors.
use super::*;

/// One immutable directory snapshot captured in microseconds under MemStore::read(),
/// then traversed in bounded batches without holding ANY lock during S3 I/O.
pub struct ArchiveExtentCursor {
    extents: Vec<Arc<journal::ArchiveExtent>>,
    index: usize,
    expected_cut: u64,
    base_lsn: u64,
    initial: bool,
    finished: bool,
}

impl crate::storage::reader::ExtentCursor for ArchiveExtentCursor {
    fn next_batch(&mut self) -> Result<Vec<journal::ArchiveExtent>, String> {
        const BATCH_SIZE: usize = 128;
        if self.finished {
            return Ok(Vec::new());
        }
        let mut batch = Vec::with_capacity(BATCH_SIZE.min(self.extents.len() - self.index));
        while self.index < self.extents.len() {
            let extent = &self.extents[self.index];
            self.index += 1;
            if extent.first_lsn == 0
                || !extent.pages.is_valid()
                || extent.first_lsn > self.expected_cut
                || extent.last_lsn < self.expected_cut
                || (!self.initial && extent.last_lsn != self.expected_cut)
            {
                return Err("archive extent directory has a gap/overlap".into());
            }
            self.initial = false;
            self.expected_cut = extent.first_lsn - 1;
            batch.push(extent.as_ref().clone());
            if self.expected_cut <= self.base_lsn {
                self.finished = true;
                break;
            }
            if batch.len() == BATCH_SIZE {
                break;
            }
        }
        if !self.finished && batch.len() < BATCH_SIZE {
            return Err("archived page range has no complete extent directory".into());
        }
        Ok(batch)
    }
}

impl PersistentStateMachine {
    pub fn retained_memory_bytes_fast(&self) -> u64 {
        self.retained_memory_bytes.load(Ordering::Relaxed)
    }

    pub fn memory_usage(&self) -> (u64, u64, u64) {
        // Readers can populate decoded anchors. Exclude them as well as apply/GC
        // while replacing the estimate, so the census cannot erase a newer delta.
        let store = self.database.write();
        let (metadata, payload) = store.memory_bytes();
        let pages = self
            .page_indexes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .memory_bytes();
        self.retained_memory_bytes.store(
            metadata
                .saturating_add(payload as u64)
                .saturating_add(pages as u64),
            Ordering::Relaxed,
        );
        (metadata, payload as u64, pages as u64)
    }

    pub async fn check_writer_renewals(
        &self,
        sessions: &[crate::keeper::rpc::WriterRenewal],
    ) -> Vec<Result<(), RpcError>> {
        let state = self.state.read().await;
        let GroupState::Region(region) = &state.group else {
            return vec![
                Err(RpcError::Protocol(
                    "Meta state machine has no Region state".to_string(),
                ));
                sessions.len()
            ];
        };
        let mut results = Vec::with_capacity(sessions.len());
        for renewal in sessions {
            let checked =
                Self::validate_region_identity(region, &renewal.identity).and_then(|stream| {
                    let head = self.load_head(&stream)?.ok_or(RpcError::StreamNotFound)?;
                    validate_stream_placement(&head, &renewal.identity)?;
                    if head.base_manifest_digest == [0; 32] {
                        return Err(RpcError::StreamNotFound);
                    }
                    if head.writer_owner == renewal.owner && head.writer_epoch == renewal.epoch {
                        Ok(())
                    } else {
                        Err(RpcError::Fenced {
                            current_writer_epoch: head.writer_epoch,
                        })
                    }
                });
            results.push(checked);
        }
        results
    }

    pub async fn region_view(&self, identity: &WalIdentityV1) -> Result<RegionView, RpcError> {
        let state = self.state.read().await;
        let GroupState::Region(region) = &state.group else {
            return Err(RpcError::Protocol(
                "Meta state machine has no Region state".to_string(),
            ));
        };
        let stream = Self::validate_region_identity(region, identity)?;
        let head = self.load_head(&stream)?.ok_or(RpcError::StreamNotFound)?;
        validate_stream_placement(&head, identity)?;
        if head.base_manifest_digest == [0; 32] {
            return Err(RpcError::StreamNotFound);
        }
        Ok(RegionView {
            identity: head.identity,
            base_lsn: head.base_lsn,
            base_manifest_digest: head.base_manifest_digest,
            archived_lsn: head.archived_lsn,
            commit_lsn: head.commit_lsn,
            writer_epoch: head.writer_epoch,
            writer_owner: head.writer_owner,
            wal_generation: head.wal_generation,
            generation_start_lsn: head.generation_start_lsn,
            generation_start_page_count: head.generation_start_page_count,
            wal_session_command_bytes: head.wal_session_command_bytes,
            page_size: head.page_size,
            logical_page_count: head.logical_page_count,
            commit_digest: head.commit_digest,
            last_applied_index: state
                .last_applied_log
                .map(|log_id| log_id.index)
                .unwrap_or(0),
        })
    }

    #[cfg(test)]
    pub async fn read_page(
        &self,
        identity: &WalIdentityV1,
        page_no: u32,
        base_lsn: u64,
        at_lsn: u64,
    ) -> Result<PageLookup, RpcError> {
        self.read_pages(identity, &[page_no], base_lsn, at_lsn)
            .await
            .map(|mut pages| pages.remove(0))
    }

    pub(super) async fn read_plan(
        &self,
        identity: &WalIdentityV1,
        page_nos: &[u32],
        mut base_lsn: u64,
        at_lsn: u64,
        use_archive: bool,
    ) -> Result<crate::storage::reader::PageReadPlan, RpcError> {
        if page_nos.is_empty() {
            return Err(RpcError::Protocol(
                "Region page batch must not be empty".to_string(),
            ));
        }
        if page_nos.len() > MAX_REGION_READ_PAGES {
            return Err(RpcError::Protocol(format!(
                "Region page batch exceeds {MAX_REGION_READ_PAGES} pages"
            )));
        }
        let mut unresolved = BTreeMap::new();
        for (index, page_no) in page_nos.iter().copied().enumerate() {
            if page_no == 0 {
                return Err(RpcError::Protocol(
                    "SQLite page numbers start at one".to_string(),
                ));
            }
            if unresolved.insert(page_no, index).is_some() {
                return Err(RpcError::Protocol(
                    "Region page batch contains a duplicate page number".to_string(),
                ));
            }
        }
        let state_guard = self.state.read().await;
        let GroupState::Region(region) = &state_guard.group else {
            return Err(RpcError::Protocol(
                "Meta state machine has no Region pages".to_string(),
            ));
        };
        let stream = Self::validate_region_identity(region, identity)?;
        let store = self.database.read();
        let head = store
            .heads
            .get(&stream)
            .cloned()
            .ok_or(RpcError::StreamNotFound)?;
        validate_stream_placement(&head, identity)?;
        let compacted_lsn = if use_archive { 0 } else { head.base_lsn };
        let commit_lsn = head.commit_lsn;
        if at_lsn < head.retention.gc_floor {
            return Err(RpcError::HistoryCompacted {
                compacted_lsn: head.retention.gc_floor,
            });
        }
        if base_lsn < compacted_lsn {
            return Err(RpcError::HistoryCompacted { compacted_lsn });
        }
        if base_lsn > at_lsn || at_lsn > commit_lsn {
            return Err(RpcError::Protocol(format!(
                "page read range {base_lsn}..={at_lsn} is outside Region head {commit_lsn}"
            )));
        }
        if base_lsn == at_lsn {
            return Ok(crate::storage::reader::PageReadPlan {
                identity: identity.clone(),
                base_lsn,
                at_lsn,
                page_nos: page_nos.to_vec(),
                local: vec![None; page_nos.len()],
                extents: Vec::new(),
                archive_cursor: None,
                page_base: None,
            });
        }
        let page_base_entry = if use_archive {
            Self::base_at(&store, &stream, at_lsn)
                .filter(|entry| entry.manifest.position.lsn > base_lsn)
        } else {
            None
        };
        if let Some(entry) = &page_base_entry {
            base_lsn = entry.manifest.position.lsn;
        }
        let archive_cut = if use_archive {
            head.archived_lsn.min(at_lsn).max(base_lsn)
        } else {
            base_lsn
        };
        let mut results = vec![None; page_nos.len()];
        let stream_digest = stream.digest();
        if let Some(stream_records) = store.records.get(&stream) {
            let start = archive_cut.saturating_add(1);
            if start <= at_lsn {
                for (&source_lsn, slice) in stream_records.range(start..=at_lsn).rev() {
                    let index = self.record_index(slice)?;
                    let pending = unresolved.keys().copied().collect::<Vec<_>>();
                    let wal_bytes = slice.as_slice();
                    for page_no in pending {
                        let result = if index.db_size < page_no {
                            Some(PageLookup::PageAbsent)
                        } else {
                            match index.offset(page_no) {
                                Some(location) => {
                                    let off = location.offset as usize;
                                    let len = location.length as usize;
                                    let block_bytes =
                                        wal_bytes.get(off..off + len).ok_or_else(|| {
                                            RpcError::Protocol(
                                                "WAL frame slice out of bounds".into(),
                                            )
                                        })?;
                                    let block =
                                        crate::model::page_codec::PageBlock::parse(block_bytes)
                                            .map_err(RpcError::Protocol)?;
                                    let base = if block.base_seq == 0 {
                                        None
                                    } else {
                                        Some(
                                            self.anchor_decoded_on(
                                                &store,
                                                block.base_seq,
                                                page_no,
                                                stream_digest,
                                            )
                                            .map_err(RpcError::Protocol)?,
                                        )
                                    };
                                    let page = block
                                        .decode(base.as_deref())
                                        .map_err(RpcError::Protocol)?;
                                    Some(PageLookup::Found { page, source_lsn })
                                }
                                None => None,
                            }
                        };
                        if let Some(result) = result {
                            let idx = unresolved.remove(&page_no).expect("pending page exists");
                            results[idx] = Some(result);
                        }
                    }
                    if unresolved.is_empty() {
                        break;
                    }
                }
            }
        }
        let archive_cursor: Option<Box<dyn crate::storage::reader::ExtentCursor>> =
            if use_archive && !unresolved.is_empty() && archive_cut > base_lsn {
                let mut extents = Vec::new();
                if let Some(stream_extents) = store.archive_extents.get(&stream) {
                    for (_, ext) in stream_extents.range(..=archive_cut).rev() {
                        extents.push(Arc::clone(ext));
                        if ext.first_lsn <= base_lsn.saturating_add(1) {
                            break;
                        }
                    }
                }
                Some(Box::new(ArchiveExtentCursor {
                    extents,
                    index: 0,
                    expected_cut: archive_cut,
                    base_lsn,
                    initial: true,
                    finished: false,
                }))
            } else {
                None
            };
        drop(store);
        drop(state_guard);
        Ok(crate::storage::reader::PageReadPlan {
            identity: identity.clone(),
            base_lsn,
            at_lsn,
            page_nos: page_nos.to_vec(),
            local: results,
            extents: Vec::new(),
            archive_cursor,
            page_base: page_base_entry.map(|e| e.installed.clone()),
        })
    }

    pub async fn validate_read_view(
        &self,
        identity: &WalIdentityV1,
        token: &[u8; 32],
        at_lsn: u64,
    ) -> Result<(), RpcError> {
        let state = self.state.read().await;
        let GroupState::Region(region) = &state.group else {
            return Err(RpcError::Protocol("Meta has no ReadView".into()));
        };
        let stream = Self::validate_region_identity(region, identity)?;
        let head = self.load_head(&stream)?.ok_or(RpcError::StreamNotFound)?;
        validate_stream_placement(&head, identity)?;
        if at_lsn > head.commit_lsn || !head.retention.permits(token, at_lsn) {
            return Err(RpcError::Rejected(
                "ReadView token expired, unknown, or outside its retained cut".into(),
            ));
        }
        Ok(())
    }

    pub async fn page_read_plan(
        &self,
        identity: &WalIdentityV1,
        page_nos: &[u32],
        base_lsn: u64,
        at_lsn: u64,
    ) -> Result<crate::storage::reader::PageReadPlan, RpcError> {
        self.read_plan(identity, page_nos, base_lsn, at_lsn, true)
            .await
    }

    #[cfg(test)]
    pub async fn read_pages(
        &self,
        identity: &WalIdentityV1,
        page_nos: &[u32],
        base_lsn: u64,
        at_lsn: u64,
    ) -> Result<Vec<PageLookup>, RpcError> {
        Ok(self
            .read_plan(identity, page_nos, base_lsn, at_lsn, false)
            .await?
            .local
            .into_iter()
            .map(|page| page.unwrap_or(PageLookup::NotInTail))
            .collect())
    }

    pub async fn storage_stats(
        &self,
        identity: &WalIdentityV1,
    ) -> Result<RegionStorageStats, RpcError> {
        let state_guard = self.state.read().await;
        let GroupState::Region(region) = &state_guard.group else {
            return Err(RpcError::Protocol(
                "Meta state machine has no Region storage stats".to_string(),
            ));
        };
        let stream = Self::validate_region_identity(region, identity)?;
        let store = self.database.read();
        let head = store
            .heads
            .get(&stream)
            .cloned()
            .ok_or(RpcError::StreamNotFound)?;
        validate_stream_placement(&head, identity)?;
        let compacted_lsn = head.base_lsn;
        let commit_lsn = head.commit_lsn;
        let mut retained_records = 0_u64;
        let mut retained_bytes = 0_u64;
        let mut oldest_lsn = None;
        if compacted_lsn < commit_lsn {
            if let Some(stream_records) = store.records.get(&stream) {
                for (&lsn, slice) in
                    stream_records.range(compacted_lsn.saturating_add(1)..=commit_lsn)
                {
                    oldest_lsn.get_or_insert(lsn);
                    retained_records = retained_records.saturating_add(1);
                    retained_bytes = retained_bytes.saturating_add(slice.len as u64);
                }
            }
        }
        drop(store);
        drop(state_guard);
        Ok(RegionStorageStats {
            compacted_lsn,
            retained_records,
            retained_bytes,
            oldest_lsn,
        })
    }

    pub async fn commit_status(
        &self,
        request: &AppendCommitRequest,
        expected_identity: &WalIdentityV1,
        term: u64,
    ) -> Result<CommitStatus, RpcError> {
        let validated = request.validated_command().map_err(RpcError::Protocol)?;
        let record = validated.record();
        if &record.identity != expected_identity {
            return Err(RpcError::Protocol(
                "GetCommitStatus stream identity disagrees with its command".into(),
            ));
        }
        let state_guard = self.state.read().await;
        let GroupState::Region(region) = &state_guard.group else {
            return Err(RpcError::Protocol(
                "Meta state machine has no commit status".to_string(),
            ));
        };
        let stream = Self::validate_region_identity(region, &record.identity)?;
        let store = self.database.read();
        let head = store
            .heads
            .get(&stream)
            .cloned()
            .ok_or(RpcError::StreamNotFound)?;
        validate_stream_placement(&head, &record.identity)?;
        let floor = store.receipt_floors.get(&stream).copied().unwrap_or(0);
        let receipt = if request.commit_lsn <= floor {
            None
        } else {
            store
                .receipts
                .get(&stream)
                .and_then(|map| map.get(&request.commit_lsn))
                .filter(|receipt| receipt.request_id == request.request_id)
                .cloned()
        };
        drop(store);
        drop(state_guard);
        match receipt {
            Some(receipt) if receipt.request_digest == request.request_digest => {
                Ok(CommitStatus::Committed(receipt))
            }
            Some(_) => Err(RpcError::RequestConflict),
            None if request.commit_lsn <= floor => Ok(CommitStatus::Expired {
                receipt_floor_lsn: floor,
            }),
            None => Ok(CommitStatus::Absent {
                leader_id: self.node_id,
                term: term.max(1),
            }),
        }
    }

    pub async fn last_applied_index(&self) -> u64 {
        self.state
            .read()
            .await
            .last_applied_log
            .map(|log_id| log_id.index)
            .unwrap_or(0)
    }
}
