//! Disposable frame-position cache. File references and read transactions remain authoritative.
use super::*;
use std::collections::HashMap;
const MAX_BYTES: usize = 8 * 1024 * 1024;
const MAX_ENTRIES: usize = 4096;

#[derive(Debug)]
pub(super) struct RecordIndex {
    pub db_size: u32,
    pages: Vec<crate::model::protocol::EncodedPage>,
}
impl RecordIndex {
    pub fn offset(&self, page: u32) -> Option<&crate::model::protocol::EncodedPage> {
        self.pages
            .binary_search_by_key(&page, |p| p.page_no)
            .ok()
            .map(|i| &self.pages[i])
    }
    fn bytes(&self) -> usize {
        self.pages.capacity() * std::mem::size_of::<crate::model::protocol::EncodedPage>() + 128
    }
}
#[derive(Debug, Default)]
pub(super) struct PageIndexes {
    entries: HashMap<[u8; 48], (Arc<RecordIndex>, u64)>,
    used: usize,
    clock: u64,
}
impl PageIndexes {
    pub(super) fn memory_bytes(&self) -> usize {
        self.used
    }
}
impl PersistentStateMachine {
    pub(super) fn record_index(&self, reference: &[u8]) -> Result<Arc<RecordIndex>, RpcError> {
        let key: [u8; 48] = reference
            .try_into()
            .map_err(|_| RpcError::Protocol("invalid file reference".into()))?;
        {
            let mut cache = self.page_indexes.lock().unwrap_or_else(|e| e.into_inner());
            cache.clock = cache.clock.saturating_add(1);
            let clock = cache.clock;
            if let Some((index, used)) = cache.entries.get_mut(&key) {
                *used = clock;
                return Ok(index.clone());
            }
        }
        let bytes = self
            .database
            .files
            .read(reference)
            .map_err(RpcError::Protocol)?;
        let record = WalTxnRecordV1::inspect(&bytes).map_err(RpcError::Protocol)?;
        let locations =
            crate::model::protocol::encoded_pages(&bytes).map_err(RpcError::Protocol)?;
        let mut pages = BTreeMap::new();
        for page in locations {
            pages.insert(page.page_no, page);
        }
        let index = Arc::new(RecordIndex {
            db_size: record.db_size_after_commit,
            pages: pages.into_values().collect(),
        });
        let used = index.bytes();
        if used <= MAX_BYTES {
            let mut cache = self.page_indexes.lock().unwrap_or_else(|e| e.into_inner());
            if !cache.entries.contains_key(&key) {
                while cache.used + used > MAX_BYTES || cache.entries.len() >= MAX_ENTRIES {
                    let Some(oldest) = cache
                        .entries
                        .iter()
                        .min_by_key(|(_, (_, age))| *age)
                        .map(|(k, _)| *k)
                    else {
                        break;
                    };
                    let (old, _) = cache.entries.remove(&oldest).unwrap();
                    cache.used -= old.bytes();
                }
                cache.clock = cache.clock.saturating_add(1);
                let clock = cache.clock;
                cache.used += used;
                cache.entries.insert(key, (index.clone(), clock));
            }
        }
        Ok(index)
    }
}
