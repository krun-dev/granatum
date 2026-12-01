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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct Anchor {
    pub stream: [u8; 32],
    pub reference: Vec<u8>,
}

#[derive(Debug, Clone)]
pub(super) struct Change {
    pub stream: [u8; 32],
    pub seq: u64,
    pub offset: u64,
    pub length: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct SnapshotAnchor {
    pub key: [u8; 12],
    pub stream: [u8; 32],
    pub block: Vec<u8>,
}

impl PersistentStateMachine {
    pub(super) fn prune_anchors_on(database: &LocalStore, limit: usize) -> Result<bool, String> {
        let mut tx = database.begin_write().map_err(|e| e.to_string())?;
        tx.set_durability(Durability::Immediate)
            .map_err(|e| e.to_string())?;
        let archived = {
            let state = tx.open_table(STATE_TABLE).map_err(|e| e.to_string())?;
            // Until local Journal pruning completes, readers can still select
            // an archived record from the local index in the same read snapshot.
            if state
                .get(JOURNAL_GC_KEY)
                .map_err(|e| e.to_string())?
                .is_some()
            {
                return Ok(false);
            }
            let Some(value) = state.get(ANCHOR_WATERMARK_KEY).map_err(|e| e.to_string())? else {
                return Ok(false);
            };
            let bytes = value.value();
            if bytes.len() != 8 {
                return Err("invalid anchor watermark".into());
            }
            u64::from_be_bytes(bytes.try_into().unwrap())
        };
        // A reference can never outlive source + ANCHOR_SPAN. Once that
        // entire interval is archived and locally pruned, the image is dead.
        // This ordered prefix needs no per-commit last-use updates or scans
        // over dictionaries that still belong to the unarchived backlog.
        let end = key(archived.saturating_sub(ANCHOR_SPAN), u32::MAX);
        let mut table = tx
            .open_table(PAGE_ANCHOR_TABLE)
            .map_err(|e| e.to_string())?;
        let mut remove = Vec::new();
        for row in table.range(..=end.as_slice()).map_err(|e| e.to_string())? {
            let (key, _) = row.map_err(|e| e.to_string())?;
            remove.push(key.value().to_vec());
            if remove.len() == limit {
                break;
            }
        }
        if remove.is_empty() {
            return Ok(false);
        }
        for key in remove {
            table.remove(key.as_slice()).map_err(|e| e.to_string())?;
        }
        drop(table);
        tx.commit().map_err(|e| e.to_string())?;
        database.files.request_gc();
        Ok(true)
    }
    pub(super) fn anchor_on(
        &self,
        tx: &redb::ReadTransaction,
        source_seq: u64,
        page: u32,
        stream: [u8; 32],
    ) -> Result<Vec<u8>, String> {
        let table = tx
            .open_table(PAGE_ANCHOR_TABLE)
            .map_err(|e| e.to_string())?;
        let row = table
            .get(key(source_seq, page).as_slice())
            .map_err(|e| e.to_string())?
            .ok_or(BASE_EXPIRED)?;
        let anchor: Anchor = bincode::deserialize(row.value()).map_err(|e| e.to_string())?;
        if anchor.stream != stream {
            return Err("page delta base belongs to another stream".into());
        }
        self.database.files.read(&anchor.reference)
    }

    pub(super) fn archive_anchors_on(
        &self,
        tx: &redb::ReadTransaction,
        events: &[Vec<u8>],
    ) -> Result<journal::AnchorMap, String> {
        let mut result = journal::AnchorMap::new();
        for event in events {
            if let Some(range) = RegionEvent::encoded_wal_range(event)? {
                let record = WalTxnRecordV1::inspect(&event[range])?;
                let stream = StreamKeyV1::from(&record.identity).digest();
                for frame in &record.frames {
                    let block = PageBlock::parse(frame.page_bytes)?;
                    let key = (block.base_seq, frame.page_no);
                    if block.base_seq != 0 && !result.contains_key(&key) {
                        let image = self.anchor_on(tx, block.base_seq, frame.page_no, stream)?;
                        result.insert(key, (stream, image));
                    }
                }
            }
        }
        Ok(result)
    }

    pub(super) fn validate_commit_pages(
        &self,
        wal: &crate::model::protocol::ValidatedWalTxn<'_>,
        seq: u64,
        changes: &StateChanges,
    ) -> Result<(), RpcError> {
        let _timer =
            crate::support::timing::Timer::start(crate::support::timing::Phase::WalVerifyBases);
        let tx = self
            .database
            .begin_read()
            .map_err(|e| RpcError::Protocol(e.to_string()))?;
        let stream = StreamKeyV1::from(&wal.record().identity).digest();
        let mut images = BTreeMap::new();
        for frame in &wal.record().frames {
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
            let k = key(block.base_seq, frame.page_no);
            if images.contains_key(&k) {
                continue;
            }
            if (images.len() + 1) * wal.record().page_size as usize > MAX_ANCHOR_TXN_BYTES {
                return Err(RpcError::Protocol(
                    "page delta bases exceed transaction budget".into(),
                ));
            }
            let bytes = if let Some(pending) = changes.anchors.get(&k) {
                if pending.stream != stream {
                    return Err(RpcError::Protocol(
                        "page delta base belongs to another stream".into(),
                    ));
                }
                let event = changes
                    .events
                    .get(&pending.seq)
                    .ok_or_else(|| RpcError::Protocol("base event missing".into()))?;
                event.bytes[pending.offset as usize..(pending.offset + pending.length) as usize]
                    .to_vec()
            } else {
                self.anchor_on(&tx, block.base_seq, frame.page_no, stream)
                    .map_err(|e| {
                        if e == BASE_EXPIRED {
                            RpcError::Rejected(e)
                        } else {
                            RpcError::Protocol(e)
                        }
                    })?
            };
            let image = PageBlock::parse(&bytes)
                .and_then(|b| b.decode_image())
                .map_err(RpcError::Protocol)?;
            images.insert(k, image);
        }
        wal.validate_pages(|seq, page| {
            images
                .get(&key(seq, page))
                .cloned()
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
        let command_offset = event.bytes.len() - wal.encoded().len();
        // Only the final occurrence of a page is a shared committed image.
        let pages =
            crate::model::protocol::encoded_pages(wal.encoded()).map_err(RpcError::Protocol)?;
        let mut final_pages = BTreeMap::new();
        for page in pages {
            final_pages.insert(page.page_no, page);
        }
        for (page_no, page) in final_pages {
            let block = PageBlock::parse(
                &wal.encoded()[page.offset as usize..page.offset as usize + page.length as usize],
            )
            .map_err(RpcError::Protocol)?;
            if block.base_seq != 0 || page_no > record.db_size_after_commit {
                continue;
            }
            changes.anchors.insert(
                key(seq, page_no),
                Change {
                    stream: StreamKeyV1::from(&record.identity).digest(),
                    seq,
                    offset: command_offset as u64 + page.offset,
                    length: page.length as u64,
                },
            );
        }
        Ok(())
    }
}
