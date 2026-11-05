//! Disposable paged radix directory. Only the bounded node cache lives in RAM.
//! References written by SQLite checkpoint cannot be evicted as ordinary cache
//! entries: dirty directory nodes are spilled before reuse, or publication fails.
use super::page_cache::PageKey;
use std::collections::{HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Mutex;

const FANOUT: usize = 256;
const ENTRY: usize = 32;
const BODY: usize = FANOUT * ENTRY;
const RECORD: usize = BODY + 16;
// Includes hash table/queue overhead and a temporary I/O buffer reservation.
const RESIDENT_CHARGE: usize = RECORD + 512;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageRef {
    pub key: PageKey,
    pub checksum: u32,
    pub read_lsn: u64,
}

#[derive(Debug)]
struct Node {
    bytes: Box<[u8; BODY]>,
    dirty: bool,
}

#[derive(Debug)]
struct Pager {
    file: File,
    nodes: HashMap<u64, Node>,
    clock: VecDeque<u64>,
    referenced: std::collections::HashSet<u64>,
    next: u64,
    free: u64,
    root: u64,
    capacity: usize,
    disk_limit: u64,
    reads: u64,
    writes: u64,
}

#[derive(Debug, Clone, Copy, serde::Serialize)]
pub struct DirectoryUsage {
    pub resident_bytes: u64,
    pub ram_limit: u64,
    pub file_bytes: u64,
    pub disk_limit: u64,
    pub reads: u64,
    pub writes: u64,
}

#[derive(Debug)]
pub struct PageDirectory(Mutex<Pager>);

impl PageDirectory {
    pub fn open(path: &Path, ram_bytes: u64, disk_bytes: u64) -> Result<Self, String> {
        // One working node plus one scratch record must fit even during eviction.
        if ram_bytes < (2 * RESIDENT_CHARGE) as u64 || disk_bytes < (4 * RECORD) as u64 {
            return Err("MAIN directory budget must hold four disk nodes and two RAM nodes".into());
        }
        crate::support::path_safety::reject_symlink_components(path, "MAIN directory", true)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(|e| e.to_string())?;
        file.try_lock()
            .map_err(|e| format!("MAIN directory is already owned: {e}"))?;
        // Never recover authority from this disposable metadata file.
        file.set_len(0).map_err(|e| e.to_string())?;
        Ok(Self(Mutex::new(Pager {
            file,
            nodes: HashMap::new(),
            clock: VecDeque::new(),
            referenced: Default::default(),
            next: 1,
            free: 0,
            root: 0,
            capacity: (ram_bytes / RESIDENT_CHARGE as u64 - 1) as usize,
            disk_limit: disk_bytes,
            reads: 0,
            writes: 0,
        })))
    }

    pub fn clear(&self) -> Result<(), String> {
        let mut p = self.0.lock().unwrap_or_else(|e| e.into_inner());
        p.file.set_len(0).map_err(|e| e.to_string())?;
        p.nodes.clear();
        p.clock.clear();
        p.referenced.clear();
        p.next = 1;
        p.free = 0;
        p.root = 0;
        Ok(())
    }

    pub fn get(&self, page: u64) -> Result<Option<PageRef>, String> {
        let mut p = self.0.lock().unwrap_or_else(|e| e.into_inner());
        p.get(page)
    }

    pub fn insert(&self, page: PageRef) -> Result<(), String> {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(page)
    }

    pub fn get_or_insert(&self, page: PageRef) -> Result<PageRef, String> {
        let mut p = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = p.get(page.key.page_no)? {
            return Ok(existing);
        }
        p.insert(page)?;
        Ok(page)
    }

    pub fn truncate(&self, page_count: u64) -> Result<(), String> {
        let mut p = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if page_count < u32::MAX as u64 && p.root != 0 {
            let root = p.root;
            p.truncate_node(root, 3, 0, page_count)?;
        }
        Ok(())
    }

    pub fn usage(&self) -> DirectoryUsage {
        let p = self.0.lock().unwrap_or_else(|e| e.into_inner());
        DirectoryUsage {
            resident_bytes: ((p.nodes.len() + 1) * RESIDENT_CHARGE) as u64,
            ram_limit: ((p.capacity + 1) * RESIDENT_CHARGE) as u64,
            file_bytes: (p.next - 1) * RECORD as u64,
            disk_limit: p.disk_limit,
            reads: p.reads,
            writes: p.writes,
        }
    }

    #[cfg(test)]
    pub fn collect(&self, through: u64) -> std::collections::BTreeMap<u64, PageRef> {
        (1..=through)
            .filter_map(|n| self.get(n).unwrap().map(|r| (n, r)))
            .collect()
    }
}

impl Pager {
    fn offset(id: u64) -> u64 {
        (id - 1) * RECORD as u64
    }

    fn save(&mut self, id: u64, node: &Node) -> Result<(), String> {
        let mut record = [0u8; RECORD];
        record[..4].copy_from_slice(b"GMD1");
        record[4..12].copy_from_slice(&id.to_le_bytes());
        record[16..].copy_from_slice(node.bytes.as_slice());
        let crc = crc32c::crc32c(&record[16..]);
        record[12..16].copy_from_slice(&crc.to_le_bytes());
        self.file
            .write_all_at(&record, Self::offset(id))
            .map_err(|e| e.to_string())?;
        self.writes += 1;
        Ok(())
    }

    fn make_room(&mut self) -> Result<(), String> {
        while self.nodes.len() >= self.capacity {
            let id = self.clock.pop_front().ok_or("directory CLOCK is empty")?;
            if self.referenced.remove(&id) {
                self.clock.push_back(id);
                continue;
            }
            let node = self.nodes.remove(&id).ok_or("directory CLOCK lost node")?;
            if node.dirty {
                if let Err(e) = self.save(id, &node) {
                    self.nodes.insert(id, node);
                    self.clock.push_front(id);
                    return Err(e);
                }
            }
        }
        Ok(())
    }

    fn node(&mut self, id: u64) -> Result<&mut Node, String> {
        if id == 0 || id >= self.next {
            return Err("invalid MAIN radix node reference".into());
        }
        if !self.nodes.contains_key(&id) {
            self.make_room()?;
            let mut record = [0u8; RECORD];
            self.file
                .read_exact_at(&mut record, Self::offset(id))
                .map_err(|e| e.to_string())?;
            if &record[..4] != b"GMD1"
                || u64::from_le_bytes(record[4..12].try_into().unwrap()) != id
                || u32::from_le_bytes(record[12..16].try_into().unwrap())
                    != crc32c::crc32c(&record[16..])
            {
                return Err("corrupt MAIN directory node; authoritative recovery required".into());
            }
            let mut bytes = Box::new([0; BODY]);
            bytes.copy_from_slice(&record[16..]);
            self.nodes.insert(
                id,
                Node {
                    bytes,
                    dirty: false,
                },
            );
            self.clock.push_back(id);
            self.reads += 1;
        }
        self.referenced.insert(id);
        Ok(self.nodes.get_mut(&id).unwrap())
    }

    fn allocate(&mut self) -> Result<u64, String> {
        self.make_room()?;
        let id = if self.free != 0 {
            let id = self.free;
            let mut next = [0u8; 8];
            self.file
                .read_exact_at(&mut next, Self::offset(id))
                .map_err(|e| e.to_string())?;
            self.free = u64::from_le_bytes(next);
            id
        } else {
            if self
                .next
                .checked_mul(RECORD as u64)
                .is_none_or(|n| n > self.disk_limit)
            {
                return Err("MAIN directory disk quota exhausted".into());
            }
            let id = self.next;
            self.next += 1;
            id
        };
        self.nodes.insert(
            id,
            Node {
                bytes: Box::new([0; BODY]),
                dirty: true,
            },
        );
        self.clock.push_back(id);
        Ok(id)
    }

    fn get(&mut self, page: u64) -> Result<Option<PageRef>, String> {
        if page == 0 || page > u32::MAX as u64 {
            return Err("invalid MAIN page number".into());
        }
        let mut id = self.root;
        for level in (1..=3).rev() {
            if id == 0 {
                return Ok(None);
            }
            let slot = ((page >> (level * 8)) & 255) as usize * ENTRY;
            id = u64::from_le_bytes(self.node(id)?.bytes[slot..slot + 8].try_into().unwrap());
        }
        if id == 0 {
            return Ok(None);
        }
        let slot = (page & 255) as usize * ENTRY;
        let bytes = &self.node(id)?.bytes[slot..slot + ENTRY];
        if bytes[28] == 0 {
            return Ok(None);
        }
        Ok(Some(PageRef {
            key: PageKey {
                page_no: page,
                version: u64::from_le_bytes(bytes[..8].try_into().unwrap()),
            },
            read_lsn: u64::from_le_bytes(bytes[8..16].try_into().unwrap()),
            checksum: u32::from_le_bytes(bytes[16..20].try_into().unwrap()),
        }))
    }

    fn insert(&mut self, page: PageRef) -> Result<(), String> {
        let number = page.key.page_no;
        if number == 0 || number > u32::MAX as u64 {
            return Err("invalid MAIN page number".into());
        }
        if self.root == 0 {
            self.root = self.allocate()?;
        }
        let mut id = self.root;
        for level in (1..=3).rev() {
            let slot = ((number >> (level * 8)) & 255) as usize * ENTRY;
            let mut child =
                u64::from_le_bytes(self.node(id)?.bytes[slot..slot + 8].try_into().unwrap());
            if child == 0 {
                child = self.allocate()?;
                let node = self.node(id)?;
                node.bytes[slot..slot + 8].copy_from_slice(&child.to_le_bytes());
                node.dirty = true;
            }
            id = child;
        }
        let slot = (number & 255) as usize * ENTRY;
        let node = self.node(id)?;
        node.bytes[slot..slot + 8].copy_from_slice(&page.key.version.to_le_bytes());
        node.bytes[slot + 8..slot + 16].copy_from_slice(&page.read_lsn.to_le_bytes());
        node.bytes[slot + 16..slot + 20].copy_from_slice(&page.checksum.to_le_bytes());
        node.bytes[slot + 28] = 1;
        node.dirty = true;
        Ok(())
    }

    fn truncate_node(
        &mut self,
        id: u64,
        level: u32,
        prefix: u64,
        limit: u64,
    ) -> Result<(), String> {
        for slot in 0..FANOUT {
            let first = prefix | ((slot as u64) << (8 * level));
            let last = first | ((1u64 << (8 * level)) - 1);
            if last <= limit {
                continue;
            }
            let offset = slot * ENTRY;
            if level == 0 {
                let node = self.node(id)?;
                node.bytes[offset..offset + ENTRY].fill(0);
                node.dirty = true;
            } else {
                let child = u64::from_le_bytes(
                    self.node(id)?.bytes[offset..offset + 8].try_into().unwrap(),
                );
                if child == 0 {
                    continue;
                }
                if first <= limit {
                    self.truncate_node(child, level - 1, first, limit)?;
                } else {
                    // Publish removal first. A failed reclamation leaks bounded
                    // scratch space but cannot resurrect a truncated reference.
                    let node = self.node(id)?;
                    node.bytes[offset..offset + 8].fill(0);
                    node.dirty = true;
                    self.free_subtree(child, level - 1)?;
                }
            }
        }
        Ok(())
    }

    fn free_subtree(&mut self, id: u64, level: u32) -> Result<(), String> {
        if level > 0 {
            for slot in 0..FANOUT {
                let offset = slot * ENTRY;
                let child = u64::from_le_bytes(
                    self.node(id)?.bytes[offset..offset + 8].try_into().unwrap(),
                );
                if child != 0 {
                    self.free_subtree(child, level - 1)?;
                }
            }
        }
        self.file
            .write_all_at(&self.free.to_le_bytes(), Self::offset(id))
            .map_err(|e| e.to_string())?;
        self.nodes.remove(&id);
        self.referenced.remove(&id);
        self.clock.retain(|n| *n != id);
        self.free = id;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
