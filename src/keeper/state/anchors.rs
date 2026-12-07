//! Bounded, Raft-derived full-image dictionaries. Journal references pin an
//! image until every valid user is archived; the archive carries its own copy.
use super::*;
use crate::model::page_codec::{PageBlock, ANCHOR_SPAN, BASE_EXPIRED, MAX_ANCHOR_TXN_BYTES};

pub(super) fn key(seq: u64, page: u32) -> [u8; 12] {
    let mut key = [0; 12];
    key[..8].copy_from_slice(&seq.to_be_bytes());
    key[8..].copy_from_slice(&page.to_be_bytes());
    key
}

#[derive(Debug, Clone)]
pub(super) struct Change {
    pub stream: [u8; 32],
    pub seq: u64,
    pub offset: usize,
    pub length: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct SnapshotAnchor {
    pub key: [u8; 12],
    pub stream: [u8; 32],
    pub block: Vec<u8>,
}

impl PersistentStateMachine {
    pub(super) fn prune_anchors_on(
        database: &LocalStore,
        retained: &AtomicU64,
        limit: usize,
    ) -> Result<bool, String> {
        let mut store = database.write();
        // Until local Journal pruning completes, readers can still select
        // an archived record from the local index in the same read snapshot.
        if store.journal_gc_through.is_some() {
            return Ok(false);
        }
        let archived = store.anchor_watermark;
        if archived == 0 {
            return Ok(false);
        }
        // A reference can never outlive source + ANCHOR_SPAN. Once that
        // entire interval is archived and locally pruned, the image is dead.
        let end = (archived.saturating_sub(ANCHOR_SPAN), u32::MAX);
        let remove: Vec<_> = store
            .anchors
            .range(..=end)
            .take(limit)
            .map(|(k, _)| *k)
            .collect();
        if remove.is_empty() {
            return Ok(false);
        }
        let mut released = 0;
        for k in remove {
            let anchor = store.anchors.remove(&k).expect("selected anchor");
            released += crate::keeper::files::ANCHOR_ROW_BYTES + anchor.decoded_bytes();
            if Arc::strong_count(&anchor.event) == 1 {
                released += anchor.event.capacity();
            }
        }
        retained.fetch_sub(released as u64, Ordering::Relaxed);
        Ok(true)
    }

    pub(super) fn anchor_decoded_on(
        &self,
        store: &MemStore,
        source_seq: u64,
        page: u32,
        stream: [u8; 32],
    ) -> Result<Arc<[u8]>, String> {
        let anchor = store.anchors.get(&(source_seq, page)).ok_or(BASE_EXPIRED)?;
        if anchor.stream != stream {
            return Err("page delta base belongs to another stream".into());
        }
        anchor.decoded_image(&self.retained_memory_bytes)
    }

    pub(super) fn archive_anchors_on(
        store: &MemStore,
        events: &[Vec<u8>],
    ) -> Result<journal::AnchorMap, String> {
        let mut result = journal::AnchorMap::new();
        for event in events {
            if let Some(range) = RegionEvent::encoded_wal_range(event)? {
                let record = WalTxnRecordV1::inspect(&event[range])?;
                let stream = StreamKeyV1::from(&record.identity).digest();
                for frame in &record.frames {
                    let block = PageBlock::parse(frame.page_bytes)?;
                    let k = (block.base_seq, frame.page_no);
                    if block.base_seq != 0 && !result.contains_key(&k) {
                        let anchor = store.anchors.get(&k).ok_or(BASE_EXPIRED)?;
                        if anchor.stream != stream {
                            return Err("page delta base belongs to another stream".into());
                        }
                        result.insert(k, (stream, anchor.as_slice().to_vec()));
                    }
                }
            }
        }
        Ok(result)
    }

    pub(super) fn validate_commit_pages(
        &self,
        store: &MemStore,
        wal: &crate::model::protocol::ValidatedWalTxn<'_>,
        seq: u64,
        changes: &StateChanges,
    ) -> Result<(), RpcError> {
        let _timer =
            crate::support::timing::Timer::start(crate::support::timing::Phase::WalVerifyBases);
        let frames = &wal.record().frames;
        let stream = StreamKeyV1::from(&wal.record().identity).digest();
        type AnchorImageEntry = ((u64, u32), Arc<[u8]>);
        let mut images: Vec<AnchorImageEntry> = Vec::with_capacity(frames.len().min(16));
        for frame in frames {
            let block = PageBlock::parse(frame.page_bytes).map_err(RpcError::Protocol)?;
            if block.base_seq == 0 {
                continue;
            }
            if block.base_seq >= seq {
                return Err(RpcError::Protocol("page delta has a future base".into()));
            }
            if seq - block.base_seq > ANCHOR_SPAN {
                return Err(RpcError::Rejected(BASE_EXPIRED.into()));
            }
            let k = (block.base_seq, frame.page_no);
            if images.iter().any(|(existing, _)| *existing == k) {
                continue;
            }
            if (images.len() + 1) * wal.record().page_size as usize > MAX_ANCHOR_TXN_BYTES {
                return Err(RpcError::Protocol(
                    "page delta bases exceed transaction budget".into(),
                ));
            }
            let image: Arc<[u8]> = if let Some(pending) = changes.anchors.get(&k) {
                if pending.stream != stream {
                    return Err(RpcError::Protocol(
                        "page delta base belongs to another stream".into(),
                    ));
                }
                let event = changes
                    .events
                    .get(&pending.seq)
                    .ok_or_else(|| RpcError::Protocol("base event missing".into()))?;
                let bytes = &event.bytes[pending.offset..pending.offset + pending.length];
                Arc::from(
                    PageBlock::parse(bytes)
                        .and_then(|b| b.decode_image())
                        .map_err(RpcError::Protocol)?,
                )
            } else {
                self.anchor_decoded_on(store, block.base_seq, frame.page_no, stream)
                    .map_err(|e| {
                        if e == BASE_EXPIRED {
                            RpcError::Rejected(e)
                        } else {
                            RpcError::Protocol(e)
                        }
                    })?
            };
            images.push((k, image));
        }
        wal.validate_pages_with(|seq, page| {
            images
                .iter()
                .find(|(k, _)| *k == (seq, page))
                .map(|(_, img)| Arc::clone(img))
                .ok_or_else(|| BASE_EXPIRED.into())
        })
        .map_err(RpcError::Protocol)?;
        Ok(())
    }

    pub(super) fn stage_commit_anchors(
        wal: &crate::model::protocol::ValidatedWalTxn<'_>,
        seq: u64,
        changes: &mut StateChanges,
    ) -> Result<(), RpcError> {
        let _timer =
            crate::support::timing::Timer::start(crate::support::timing::Phase::WalIndexBases);
        let record = wal.record();
        if record.frames.len() * record.page_size as usize > MAX_ANCHOR_TXN_BYTES {
            return Ok(());
        }
        let event = changes.events.get(&seq).expect("admitted Journal event");
        let encoded = wal.encoded();
        let command_offset = event.bytes.len() - encoded.len();
        let base_ptr = encoded.as_ptr() as usize;
        // Only the final occurrence of a page is a shared committed image.
        let mut final_pages = BTreeMap::new();
        for frame in &record.frames {
            final_pages.insert(frame.page_no, frame.page_bytes);
        }
        let stream_digest = StreamKeyV1::from(&record.identity).digest();
        for (page_no, page_bytes) in final_pages {
            let block = PageBlock::parse(page_bytes).map_err(RpcError::Protocol)?;
            if block.base_seq != 0 || page_no > record.db_size_after_commit {
                continue;
            }
            let page_offset = page_bytes.as_ptr() as usize - base_ptr;
            changes.anchors.insert(
                (seq, page_no),
                Change {
                    stream: stream_digest,
                    seq,
                    offset: command_offset + page_offset,
                    length: page_bytes.len(),
                },
            );
        }
        Ok(())
    }
}
