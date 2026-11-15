//! One durable manifest owns immutable sealed segments and one append segment.
//! Publish the new file set before deleting its obsolete prefix. No live log
//! records are copied during rotation or reclamation.
use super::*;
use std::collections::BTreeSet;

pub(super) const MAGIC: &[u8] = b"granatum-raft-segments-v4\n";
pub(super) const SEGMENT_HEADER: u64 = 16;
const SEGMENT_MAGIC: &[u8; 8] = b"GRRSEG04";
#[cfg(not(test))]
const SEGMENT_BYTES: u64 = 16 * 1024 * 1024;
#[cfg(test)]
const SEGMENT_BYTES: u64 = 128 * 1024;

#[derive(Debug, Serialize, Deserialize)]
struct Manifest {
    ids: Vec<u64>,
    vote: Option<Vote>,
    purged: Option<LogId>,
}
#[derive(Debug)]
pub(super) struct Segments {
    path: PathBuf,
    root: PathBuf,
    owner: File,
    files: BTreeMap<u64, File>,
    manifest: Manifest,
}
impl Drop for Segments {
    fn drop(&mut self) {
        let _ = self.owner.unlock();
    }
}
impl Segments {
    pub fn open(path: PathBuf, metadata_exists: bool) -> Result<Self, String> {
        reject_symlink_components(&path, "Raft manifest", true)?;
        let exists = path.exists();
        if metadata_exists && !exists {
            return Err("Raft manifest is missing".into());
        }
        // The lock inode must survive manifest renames: locking the replaced
        // manifest lets a racing opener acquire an obsolete, unlinked inode.
        let lock_path = path.with_extension("raft.lock");
        reject_symlink_components(&lock_path, "Raft ownership lock", true)?;
        let owner = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)
            .map_err(|e| e.to_string())?;
        owner
            .try_lock()
            .map_err(|e| format!("lock Raft manifest: {e}"))?;
        let mut control = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(!exists)
            .open(&path)
            .map_err(|e| format!("open Raft manifest: {e}"))?;
        let root = path.with_extension("raft.d");
        reject_symlink_components(&root, "Raft segment directory", true)?;
        let size = control.metadata().map_err(|e| e.to_string())?.len();
        if size > 16 * 1024 * 1024 {
            return Err("Raft manifest exceeds limit".into());
        }
        let mut bytes = Vec::new();
        control.read_to_end(&mut bytes).map_err(|e| e.to_string())?;
        let fresh = !metadata_exists && bytes.len() <= MAGIC.len() && MAGIC.starts_with(&bytes);
        let manifest = if fresh {
            std::fs::create_dir_all(&root).map_err(|e| e.to_string())?;
            // An unpublished creation cannot own any acknowledged Raft state.
            Self::remove_unlisted(&root, &BTreeSet::new())?;
            let file = Self::create_segment(&root, 0)?;
            file.sync_all().map_err(|e| e.to_string())?;
            File::open(&root)
                .and_then(|f| f.sync_all())
                .map_err(|e| e.to_string())?;
            Manifest {
                ids: vec![0],
                vote: None,
                purged: None,
            }
        } else {
            if !bytes.starts_with(MAGIC) || bytes.len() < MAGIC.len() + 16 {
                return Err("unsupported Raft manifest format".into());
            }
            let payload = &bytes[MAGIC.len() + 16..];
            if frame_checksum(payload) != bytes[MAGIC.len()..MAGIC.len() + 16] {
                return Err("Raft manifest checksum mismatch".into());
            }
            bincode::deserialize::<Manifest>(payload).map_err(|e| e.to_string())?
        };
        if manifest.ids.is_empty()
            || manifest
                .ids
                .windows(2)
                .any(|ids| ids[0].checked_add(1) != Some(ids[1]))
        {
            return Err("invalid Raft segment sequence".into());
        }
        let mut files = BTreeMap::new();
        for &id in &manifest.ids {
            let p = Self::segment_path(&root, id);
            reject_symlink_components(&p, "Raft segment", false)?;
            let mut file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(p)
                .map_err(|e| format!("open Raft segment {id}: {e}"))?;
            let mut header = [0; SEGMENT_HEADER as usize];
            file.read_exact(&mut header).map_err(|e| e.to_string())?;
            if &header[..8] != SEGMENT_MAGIC || header[8..] != id.to_le_bytes() {
                return Err("Raft segment identity mismatch".into());
            }
            files.insert(id, file);
        }
        if fresh {
            control
                .seek(SeekFrom::Start(0))
                .map_err(|e| e.to_string())?;
            Self::write_manifest(&mut control, &manifest)?;
            control.sync_all().map_err(|e| e.to_string())?;
            sync_parent(&path)?;
        }
        // Staging files are never authoritative. A missing listed file is fatal.
        Self::remove_unlisted(&root, &manifest.ids.iter().copied().collect())?;
        Ok(Self {
            path,
            root,
            owner,
            files,
            manifest,
        })
    }
    fn segment_path(root: &Path, id: u64) -> PathBuf {
        root.join(format!("{id:016x}.segment"))
    }
    fn create_segment(root: &Path, id: u64) -> Result<File, String> {
        let path = Self::segment_path(root, id);
        reject_symlink_components(&path, "new Raft segment", true)?;
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(|e| e.to_string())?;
        file.write_all(SEGMENT_MAGIC)
            .and_then(|_| file.write_all(&id.to_le_bytes()))
            .map_err(|e| e.to_string())?;
        Ok(file)
    }
    fn write_manifest(file: &mut File, manifest: &Manifest) -> Result<(), String> {
        let bytes = bincode::serialize(manifest).map_err(|e| e.to_string())?;
        file.write_all(MAGIC)
            .and_then(|_| file.write_all(&frame_checksum(&bytes)))
            .and_then(|_| file.write_all(&bytes))
            .map_err(|e| e.to_string())
    }
    fn publish(&mut self, manifest: Manifest) -> Result<(), String> {
        let next = self.path.with_extension("raft.next");
        reject_symlink_components(&next, "Raft manifest staging", true)?;
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&next)
            .map_err(|e| e.to_string())?;
        Self::write_manifest(&mut file, &manifest)?;
        file.sync_all().map_err(|e| e.to_string())?;
        crate::support::failpoint::crash("raft-manifest-before-publish");
        std::fs::rename(next, &self.path).map_err(|e| e.to_string())?;
        sync_parent(&self.path)?;
        self.manifest = manifest;
        crate::support::failpoint::crash("raft-manifest-after-publish");
        Ok(())
    }
    #[cfg(test)]
    pub fn owner_clone(&self) -> File {
        self.owner.try_clone().unwrap()
    }
    pub fn ids(&self) -> Vec<u64> {
        self.manifest.ids.clone()
    }
    pub fn active(&self) -> u64 {
        *self.manifest.ids.last().unwrap()
    }
    pub fn baseline(&self) -> (Option<Vote>, Option<LogId>) {
        (self.manifest.vote, self.manifest.purged)
    }
    pub fn file(&mut self, id: u64) -> &mut File {
        self.files
            .get_mut(&id)
            .expect("indexed segment is retained")
    }
    pub fn rotate(&mut self, vote: Option<Vote>, purged: Option<LogId>) -> Result<(), String> {
        let active = self.active();
        if self
            .file(active)
            .metadata()
            .map_err(|e| e.to_string())?
            .len()
            < SEGMENT_BYTES
        {
            return Ok(());
        }
        // A multi-entry append may seal a segment before its final callback.
        self.file(active).sync_all().map_err(|e| e.to_string())?;
        let id = active.checked_add(1).ok_or("Raft segment id exhausted")?;
        let file = Self::create_segment(&self.root, id)?;
        file.sync_all().map_err(|e| e.to_string())?;
        File::open(&self.root)
            .and_then(|f| f.sync_all())
            .map_err(|e| e.to_string())?;
        crate::support::failpoint::crash("raft-segment-before-publish");
        let mut ids = self.ids();
        ids.push(id);
        self.publish(Manifest { ids, vote, purged })?;
        self.files.insert(id, file);
        Ok(())
    }
    pub fn reclaim(
        &mut self,
        first: u64,
        vote: Option<Vote>,
        purged: Option<LogId>,
    ) -> Result<(), String> {
        let ids: Vec<_> = self
            .manifest
            .ids
            .iter()
            .copied()
            .filter(|id| *id >= first)
            .collect();
        if ids == self.manifest.ids {
            return Ok(());
        }
        if ids.is_empty() {
            return Err("cannot reclaim active Raft segment".into());
        }
        let _timer =
            crate::support::timing::Timer::start(crate::support::timing::Phase::RaftReclaim);
        crate::support::failpoint::crash("raft-log-before-replace");
        self.publish(Manifest { ids, vote, purged })?;
        crate::support::failpoint::crash("raft-log-after-replace");
        self.files.retain(|id, _| *id >= first);
        Self::remove_unlisted(&self.root, &self.manifest.ids.iter().copied().collect())?;
        Ok(())
    }
    fn remove_unlisted(root: &Path, retained: &BTreeSet<u64>) -> Result<(), String> {
        for entry in std::fs::read_dir(root).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            let name = entry.file_name();
            let name = name.to_str().ok_or("invalid Raft segment filename")?;
            let id = name
                .strip_suffix(".segment")
                .filter(|s| s.len() == 16)
                .and_then(|s| u64::from_str_radix(s, 16).ok())
                .ok_or("unexpected file in Raft segment directory")?;
            if !retained.contains(&id) {
                reject_symlink_components(&entry.path(), "obsolete Raft segment", false)?;
                std::fs::remove_file(entry.path()).map_err(|e| e.to_string())?;
            }
        }
        File::open(root)
            .and_then(|f| f.sync_all())
            .map_err(|e| e.to_string())
    }
}
