//! Fixed-view reads and immutable archive-directory cursors.
use super::*;
/// One immutable directory snapshot, traversed in bounded batches without a
/// total history limit. It does not hold the Region state lock during S3 I/O.
pub struct ArchiveExtentCursor {
    transaction: redb::ReadTransaction,
    stream: StreamKeyV1,
    before_lsn: u64,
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
        let table = self
            .transaction
            .open_table(ARCHIVE_EXTENT_TABLE)
            .map_err(|e| e.to_string())?;
        let (first, last) = stream_key_range(&self.stream, 0, self.before_lsn)?;
        let mut extents = Vec::with_capacity(BATCH_SIZE);
        for row in table
            .range(first.as_slice()..=last.as_slice())
            .map_err(|e| e.to_string())?
            .rev()
        {
            let (key, bytes) = row.map_err(|e| e.to_string())?;
            let extent: journal::ArchiveExtent =
                bincode::deserialize(bytes.value()).map_err(|e| e.to_string())?;
            if extent.first_lsn == 0
                || !extent.pages.is_valid()
                || extent.first_lsn > self.expected_cut
                || extent.last_lsn < self.expected_cut
                || (!self.initial && extent.last_lsn != self.expected_cut)
                || record_key_lsn(&self.stream, key.value())? != extent.first_lsn
            {
                return Err("archive extent directory has a gap/overlap".into());
            }
            self.initial = false;
            self.expected_cut = extent.first_lsn - 1;
            extents.push(extent);
            if self.expected_cut <= self.base_lsn {
                self.finished = true;
                break;
            }
            if extents.len() == BATCH_SIZE {
                break;
            }
        }
        if !self.finished && extents.len() < BATCH_SIZE {
            return Err("archived page range has no complete extent directory".into());
        }
        self.before_lsn = self.expected_cut;
        Ok(extents)
    }
}

impl PersistentStateMachine {
    pub fn memory_usage(&self) -> (u64, u64, u64) {
        let (metadata, payload) = self.database.memory_bytes();
        let pages = self
            .page_indexes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .memory_bytes();
        (metadata, payload as u64, pages as u64)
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
        let catalog = match self.load_catalog(&stream)? {
            Some(catalog) => catalog,
            None if head.base_manifest_digest == [0; 32] && head.commit_lsn == 0 => {
                // A newly created Region may contain only its creation-time
                // routing seed. It is not a database stream until EmptyBase
                // and its revision-1 catalog decision are applied together.
                return Err(RpcError::StreamNotFound);
            }
            None => {
                return Err(RpcError::Protocol(
                    "initialized database head has no catalog state".into(),
                ));
            }
        };
        validate_catalog_state(&head, &catalog).map_err(RpcError::Protocol)?;
        Ok(RegionView {
            identity: head.identity,
            catalog,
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
            generation_command_bytes: head.generation_command_bytes,
            frozen_generation: head.frozen_generation.clone(),
            page_size: head.page_size,
            logical_page_count: head.logical_page_count,
            commit_digest: head.commit_digest,
            last_applied_index: state
                .last_applied_log
                .map(|log_id| log_id.index)
                .unwrap_or(0),
        })
    }

    pub async fn records_page(
        &self,
        identity: &WalIdentityV1,
        after_lsn: u64,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<RegionRecordsPage, RpcError> {
        if max_records == 0 || max_bytes == 0 {
            return Err(RpcError::Protocol(
                "Region record page limits must be positive".to_string(),
            ));
        }
        let state_guard = self.state.read().await;
        let GroupState::Region(region) = &state_guard.group else {
            return Err(RpcError::Protocol(
                "Meta state machine has no Region records".to_string(),
            ));
        };
        let stream = Self::validate_region_identity(region, identity)?;
        let head = self.load_head(&stream)?.ok_or(RpcError::StreamNotFound)?;
        validate_stream_placement(&head, identity)?;
        let compacted_lsn = head.retained_floor_lsn();
        let commit_lsn = head.commit_lsn;
        if after_lsn < compacted_lsn {
            return Err(RpcError::HistoryCompacted { compacted_lsn });
        }
        if after_lsn > commit_lsn {
            return Err(RpcError::Protocol(format!(
                "Region fetch starts after head LSN {commit_lsn}"
            )));
        }
        if after_lsn == commit_lsn {
            return Ok(RegionRecordsPage {
                commands: Vec::new(),
                next_lsn: after_lsn,
                has_more: false,
                compacted_lsn,
            });
        }
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| RpcError::Protocol(format!("begin Region record read: {error}")))?;
        let table = transaction
            .open_table(REGION_RECORD_TABLE)
            .map_err(|error| RpcError::Protocol(format!("open Region record table: {error}")))?;
        let mut commands = Vec::new();
        let mut total_bytes = 0_usize;
        let mut next_lsn = after_lsn;
        let mut has_more = false;
        let (first, last) = stream_key_range(&stream, after_lsn.saturating_add(1), commit_lsn)
            .map_err(RpcError::Protocol)?;
        let records = table
            .range(first.as_slice()..=last.as_slice())
            .map_err(|error| RpcError::Protocol(format!("scan Region records: {error}")))?;
        for record in records {
            let (lsn, command) = record
                .map_err(|error| RpcError::Protocol(format!("read Region record: {error}")))?;
            let lsn = record_key_lsn(&stream, lsn.value()).map_err(RpcError::Protocol)?;
            let length = FileRef::decode(command.value())
                .map_err(RpcError::Protocol)?
                .length as usize;
            if commands.len() == max_records
                || (!commands.is_empty() && total_bytes.saturating_add(length) > max_bytes)
            {
                has_more = true;
                break;
            }
            // max_bytes is a pagination target, not a per-record admission
            // limit. The first record may be larger, but remains bounded by
            // the protocol-wide command/RPC limits. Otherwise lowering the
            // client target could make committed history impossible to fetch.
            total_bytes += length;
            commands.push(
                self.database
                    .files
                    .read(command.value())
                    .map_err(RpcError::Protocol)?,
            );
            next_lsn = lsn;
        }
        if next_lsn < commit_lsn && !has_more {
            return Err(RpcError::Protocol(format!(
                "Region record table stops at LSN {next_lsn}, head is {commit_lsn}"
            )));
        }
        let result = RegionRecordsPage {
            commands,
            next_lsn,
            has_more,
            compacted_lsn,
        };
        drop(state_guard);
        Ok(result)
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
        let head = self.load_head(&stream)?.ok_or(RpcError::StreamNotFound)?;
        validate_stream_placement(&head, identity)?;
        let compacted_lsn = if use_archive && !region.journal.checkpoint_used {
            0
        } else {
            head.base_lsn
        };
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
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| RpcError::Protocol(format!("begin Region page read: {error}")))?;
        let page_base = if use_archive {
            Self::base_at(&transaction, &stream, at_lsn).map_err(RpcError::Protocol)?
        } else {
            None
        };
        let page_base = page_base.filter(|base| {
            base.manifest()
                .is_ok_and(|manifest| manifest.position.lsn > base_lsn)
        });
        if let Some(base) = &page_base {
            base_lsn = base.manifest().map_err(RpcError::Protocol)?.position.lsn;
        }
        let records = transaction
            .open_table(REGION_RECORD_TABLE)
            .map_err(|error| RpcError::Protocol(format!("open Region record table: {error}")))?;
        let archive_cut = if use_archive {
            head.archived_lsn.min(at_lsn).max(base_lsn)
        } else {
            base_lsn
        };
        let (first, last) = stream_key_range(
            &stream,
            archive_cut.saturating_add(1),
            at_lsn.max(archive_cut.saturating_add(1)),
        )
        .map_err(RpcError::Protocol)?;
        let range = records
            .range(first.as_slice()..=last.as_slice())
            .map_err(|error| RpcError::Protocol(format!("scan Region page history: {error}")))?;
        let mut results = vec![None; page_nos.len()];
        for record in range.rev() {
            let (lsn, command) = record
                .map_err(|error| RpcError::Protocol(format!("read Region page record: {error}")))?;
            let source_lsn = record_key_lsn(&stream, lsn.value()).map_err(RpcError::Protocol)?;
            if source_lsn > at_lsn || source_lsn <= archive_cut {
                continue;
            }
            let index = self.record_index(command.value())?;
            let pending = unresolved.keys().copied().collect::<Vec<_>>();
            for page_no in pending {
                let result = if index.db_size < page_no {
                    Some(PageLookup::PageAbsent)
                } else {
                    match index.offset(page_no) {
                        Some(offset) => Some(PageLookup::Found {
                            page: self
                                .database
                                .files
                                .read_range(command.value(), offset, head.page_size as usize)
                                .map_err(RpcError::Protocol)?,
                            source_lsn,
                        }),
                        None => None,
                    }
                };
                if let Some(result) = result {
                    let index = unresolved.remove(&page_no).expect("pending page exists");
                    results[index] = Some(result);
                }
            }
            if unresolved.is_empty() {
                break;
            }
        }
        drop(records);
        let archive_cursor: Option<Box<dyn crate::storage::reader::ExtentCursor>> =
            if use_archive && !unresolved.is_empty() && archive_cut > base_lsn {
                Some(Box::new(ArchiveExtentCursor {
                    transaction: transaction.into_metadata(),
                    stream,
                    before_lsn: archive_cut,
                    expected_cut: archive_cut,
                    base_lsn,
                    initial: true,
                    finished: false,
                }))
            } else {
                None
            };
        drop(state_guard);
        Ok(crate::storage::reader::PageReadPlan {
            identity: identity.clone(),
            base_lsn,
            at_lsn,
            page_nos: page_nos.to_vec(),
            local: results,
            extents: Vec::new(),
            archive_cursor,
            page_base,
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
        let head = self.load_head(&stream)?.ok_or(RpcError::StreamNotFound)?;
        validate_stream_placement(&head, identity)?;
        let compacted_lsn = head.base_lsn;
        let commit_lsn = head.commit_lsn;
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| RpcError::Protocol(format!("begin Region stats read: {error}")))?;
        let records = transaction
            .open_table(REGION_RECORD_TABLE)
            .map_err(|error| RpcError::Protocol(format!("open Region record table: {error}")))?;
        let mut retained_records = 0_u64;
        let mut retained_bytes = 0_u64;
        let mut oldest_lsn = None;
        if compacted_lsn == commit_lsn {
            return Ok(RegionStorageStats {
                compacted_lsn,
                retained_records,
                retained_bytes,
                oldest_lsn,
            });
        }
        let (first, last) = stream_key_range(&stream, compacted_lsn.saturating_add(1), commit_lsn)
            .map_err(RpcError::Protocol)?;
        for record in records
            .range(first.as_slice()..=last.as_slice())
            .map_err(|error| RpcError::Protocol(format!("scan Region records: {error}")))?
        {
            let (lsn, command) = record
                .map_err(|error| RpcError::Protocol(format!("read Region record: {error}")))?;
            oldest_lsn
                .get_or_insert(record_key_lsn(&stream, lsn.value()).map_err(RpcError::Protocol)?);
            retained_records = retained_records.saturating_add(1);
            retained_bytes = retained_bytes.saturating_add(
                FileRef::decode(command.value())
                    .map_err(RpcError::Protocol)?
                    .length,
            );
        }
        let result = RegionStorageStats {
            compacted_lsn,
            retained_records,
            retained_bytes,
            oldest_lsn,
        };
        drop(state_guard);
        Ok(result)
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
        let head = self.load_head(&stream)?.ok_or(RpcError::StreamNotFound)?;
        validate_stream_placement(&head, &record.identity)?;
        let stream_key = encode_stream_key(&stream).map_err(RpcError::Protocol)?;
        let request_key =
            stream_request_key(&stream, request.request_id).map_err(RpcError::Protocol)?;
        // Floor, request index and receipt must come from one redb snapshot:
        // otherwise GC could expose an old floor with an already-deleted
        // receipt and incorrectly report Absent for a committed request.
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| RpcError::Protocol(format!("begin commit-status read: {error}")))?;
        let floors = transaction
            .open_table(DB_RECEIPT_FLOOR_TABLE)
            .map_err(|error| RpcError::Protocol(format!("open receipt floor table: {error}")))?;
        let floor = floors
            .get(stream_key.as_slice())
            .map_err(|error| RpcError::Protocol(format!("read receipt floor: {error}")))?
            .map_or(0, |value| value.value());
        let requests = transaction
            .open_table(REGION_REQUEST_TABLE)
            .map_err(|error| RpcError::Protocol(format!("open request table: {error}")))?;
        let commit_lsn = requests
            .get(request_key.as_slice())
            .map_err(|error| RpcError::Protocol(format!("read request index: {error}")))?
            .map(|value| value.value());
        if commit_lsn.is_some_and(|commit_lsn| commit_lsn <= floor) {
            return Ok(CommitStatus::Expired {
                receipt_floor_lsn: floor,
            });
        }
        let receipt = if let Some(commit_lsn) = commit_lsn {
            let receipts = transaction
                .open_table(REGION_RECEIPT_TABLE)
                .map_err(|error| RpcError::Protocol(format!("open receipt table: {error}")))?;
            let receipt_key = stream_record_key(&stream, commit_lsn).map_err(RpcError::Protocol)?;
            let bytes = receipts
                .get(receipt_key.as_slice())
                .map_err(|error| RpcError::Protocol(format!("read receipt: {error}")))?
                .ok_or_else(|| {
                    RpcError::Protocol(format!(
                        "request index references missing receipt LSN {commit_lsn}"
                    ))
                })?;
            let receipt: CommitReceipt = bincode::deserialize(bytes.value())
                .map_err(|error| RpcError::Protocol(format!("decode receipt: {error}")))?;
            if receipt.request_id != request.request_id || receipt.commit_lsn != commit_lsn {
                return Err(RpcError::Protocol(
                    "request index disagrees with receipt".into(),
                ));
            }
            Some(receipt)
        } else {
            None
        };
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
