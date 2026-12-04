//! One candidate per history/page. Version remains an exact-match guard for
//! readers, queued writes and CLOCK tombstones, rather than a second index.
use super::{Entry, PageKey, ScopedKey};
use std::collections::{hash_map, HashMap};

#[derive(Debug, Default)]
pub(super) struct Candidates(HashMap<([u8; 32], u64), (u64, Entry)>);

impl Candidates {
    pub(super) fn len(&self) -> usize {
        self.0.len()
    }
    #[cfg(test)]
    pub(super) fn clear(&mut self) {
        self.0.clear();
    }
    pub(super) fn current(&self, history: [u8; 32], page: u64) -> Option<(u64, &Entry)> {
        self.0.get(&(history, page)).map(|(v, e)| (*v, e))
    }
    pub(super) fn current_mut(
        &mut self,
        history: [u8; 32],
        page: u64,
    ) -> Option<(u64, &mut Entry)> {
        self.0.get_mut(&(history, page)).map(|(v, e)| (*v, e))
    }
    pub(super) fn version(&self, key: ScopedKey) -> Option<u64> {
        self.current(key.history, key.key.page_no).map(|(v, _)| v)
    }
    pub(super) fn get(&self, key: &ScopedKey) -> Option<&Entry> {
        self.current(key.history, key.key.page_no)
            .filter(|(v, _)| *v == key.key.version)
            .map(|(_, e)| e)
    }
    pub(super) fn get_mut(&mut self, key: &ScopedKey) -> Option<&mut Entry> {
        self.current_mut(key.history, key.key.page_no)
            .filter(|(v, _)| *v == key.key.version)
            .map(|(_, e)| e)
    }
    pub(super) fn contains_key(&self, key: &ScopedKey) -> bool {
        self.get(key).is_some()
    }
    pub(super) fn insert(&mut self, key: ScopedKey, entry: Entry) {
        let previous = self
            .0
            .insert((key.history, key.key.page_no), (key.key.version, entry));
        debug_assert!(
            previous.is_none(),
            "candidate must be detached before replacement"
        );
    }
    pub(super) fn remove(&mut self, key: &ScopedKey) -> Option<Entry> {
        match self.0.entry((key.history, key.key.page_no)) {
            hash_map::Entry::Occupied(slot) if slot.get().0 == key.key.version => {
                Some(slot.remove().1)
            }
            _ => None,
        }
    }
    pub(super) fn iter(&self) -> impl Iterator<Item = (ScopedKey, &Entry)> {
        self.0
            .iter()
            .map(|(&(history, page_no), (version, entry))| {
                (
                    ScopedKey {
                        history,
                        key: PageKey {
                            version: *version,
                            page_no,
                        },
                    },
                    entry,
                )
            })
    }
    pub(super) fn iter_mut(&mut self) -> impl Iterator<Item = (ScopedKey, &mut Entry)> {
        self.0
            .iter_mut()
            .map(|(&(history, page_no), (version, entry))| {
                (
                    ScopedKey {
                        history,
                        key: PageKey {
                            version: *version,
                            page_no,
                        },
                    },
                    entry,
                )
            })
    }
    pub(super) fn keys(&self) -> impl Iterator<Item = ScopedKey> + '_ {
        self.iter().map(|(key, _)| key)
    }
    #[cfg(test)]
    pub(super) fn values(&self) -> impl Iterator<Item = &Entry> {
        self.0.values().map(|(_, entry)| entry)
    }
}

#[cfg(test)]
impl std::ops::Index<&ScopedKey> for Candidates {
    type Output = Entry;
    fn index(&self, key: &ScopedKey) -> &Entry {
        self.get(key).expect("candidate version missing")
    }
}
