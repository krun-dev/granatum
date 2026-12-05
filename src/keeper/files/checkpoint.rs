//! A checkpoint owns a small atomic manifest and immutable content-checked parts.
//! New parts become durable before publication; only then can old parts be
//! removed. Readers hold the same publication guard, so reclamation cannot race
//! a read. This is recovery storage, not a second disposable cache.
use crate::support::path_safety::reject_symlink_components;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

const MAGIC: &[u8] = b"granatum-checkpoint-parts-v2\n";
const MAX_BYTES: u64 = 512 * 1024 * 1024;
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct Part {
    hash: [u8; 16],
    bytes: u64,
}
#[derive(Serialize, Deserialize)]
struct Manifest {
    index: Option<u64>,
    #[serde(with = "serde_bytes")]
    metadata: Vec<u8>,
    parts: Vec<Part>,
}
#[derive(Debug, Default)]
struct Published {
    index: Option<Option<u64>>,
    parts: BTreeSet<Part>,
}
pub(crate) type CheckpointParts = (Vec<u8>, Vec<Vec<u8>>);
#[derive(Debug)]
pub(super) struct Checkpoint {
    path: PathBuf,
    root: PathBuf,
    published: Mutex<Published>,
}
impl Checkpoint {
    pub fn open(path: &Path) -> Result<Self, String> {
        reject_symlink_components(path, "state checkpoint", true)?;
        let root = path.with_extension("checkpoint.d");
        reject_symlink_components(&root, "checkpoint parts directory", true)?;
        if !path.exists() {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)
                .map_err(|e| e.to_string())?;
            file.write_all(MAGIC)
                .and_then(|_| file.sync_all())
                .map_err(|e| e.to_string())?;
            sync_parent(path)?;
        }
        let value = Self {
            path: path.into(),
            root,
            published: Mutex::default(),
        };
        if let Some(manifest) = value.manifest()? {
            // Validate every referenced part before trusting it for reuse.
            for part in &manifest.parts {
                value.read_part(part)?;
            }
            *value.published.lock().unwrap_or_else(|e| e.into_inner()) = Published {
                index: Some(manifest.index),
                parts: manifest.parts.into_iter().collect(),
            };
        }
        let guard = value.published.lock().unwrap_or_else(|e| e.into_inner());
        value.reclaim(&guard.parts)?;
        drop(guard);
        Ok(value)
    }
    fn manifest(&self) -> Result<Option<Manifest>, String> {
        let mut file = File::open(&self.path).map_err(|e| e.to_string())?;
        let size = file.metadata().map_err(|e| e.to_string())?.len();
        if size < MAGIC.len() as u64 || size > MAX_BYTES {
            return Err("invalid checkpoint size".into());
        }
        let mut bytes = Vec::with_capacity(size as usize);
        file.read_to_end(&mut bytes).map_err(|e| e.to_string())?;
        if !bytes.starts_with(MAGIC) {
            return Err("unsupported checkpoint format".into());
        }
        if bytes.len() == MAGIC.len() {
            return Ok(None);
        }
        let digest = bytes
            .get(MAGIC.len()..MAGIC.len() + 16)
            .ok_or("truncated checkpoint checksum")?;
        let payload = &bytes[MAGIC.len() + 16..];
        if crate::model::objects::checksum(payload) != digest {
            return Err("checkpoint checksum mismatch".into());
        }
        let manifest: Manifest = bincode::deserialize(payload).map_err(|e| e.to_string())?;
        Self::check_budget(&manifest.metadata, &manifest.parts)?;
        Ok(Some(manifest))
    }
    fn check_budget(metadata: &[u8], parts: &[Part]) -> Result<(), String> {
        let total = parts.iter().try_fold(metadata.len() as u64, |n, p| {
            n.checked_add(p.bytes).ok_or("checkpoint size overflow")
        })?;
        if total == 0
            || total > MAX_BYTES
            || parts.len() > 65536
            || parts.iter().any(|p| p.bytes == 0)
        {
            return Err("checkpoint exceeds size or part limit".into());
        }
        Ok(())
    }
    fn part_path(&self, part: &Part) -> PathBuf {
        self.root.join(format!("{}.part", hex::encode(part.hash)))
    }
    fn read_part(&self, part: &Part) -> Result<Vec<u8>, String> {
        let path = self.part_path(part);
        reject_symlink_components(&path, "checkpoint part", false)?;
        let mut file = File::open(path).map_err(|e| format!("open checkpoint part: {e}"))?;
        if file.metadata().map_err(|e| e.to_string())?.len() != part.bytes {
            return Err("checkpoint part size mismatch".into());
        }
        let mut bytes = Vec::with_capacity(part.bytes as usize);
        file.read_to_end(&mut bytes).map_err(|e| e.to_string())?;
        if crate::model::objects::checksum(&bytes) != part.hash {
            return Err("checkpoint part checksum mismatch".into());
        }
        Ok(bytes)
    }
    pub fn read(&self) -> Result<Option<CheckpointParts>, String> {
        let _guard = self.published.lock().unwrap_or_else(|e| e.into_inner());
        let Some(manifest) = self.manifest()? else {
            return Ok(None);
        };
        let parts = manifest
            .parts
            .iter()
            .map(|p| self.read_part(p))
            .collect::<Result<_, _>>()?;
        Ok(Some((manifest.metadata, parts)))
    }
    pub fn publish(
        &self,
        index: Option<u64>,
        metadata: &[u8],
        chunks: &[Vec<u8>],
    ) -> Result<bool, String> {
        use crate::support::timing::{self, Phase};
        let _timer = timing::Timer::start(Phase::CheckpointPublish);
        let parts: Vec<_> = chunks
            .iter()
            .map(|bytes| Part {
                hash: crate::model::objects::checksum(bytes),
                bytes: bytes.len() as u64,
            })
            .collect();
        Self::check_budget(metadata, &parts)?;
        let mut published = self.published.lock().unwrap_or_else(|e| e.into_inner());
        if published.index.is_some_and(|old| old > index) {
            return Ok(false);
        }
        let mut new_files = Vec::new();
        for (part, bytes) in parts.iter().zip(chunks) {
            if published.parts.contains(part) {
                timing::bytes(Phase::CheckpointReuse, bytes.len());
                continue;
            }
            if !self.root.exists() {
                std::fs::create_dir(&self.root).map_err(|e| e.to_string())?;
                sync_parent(&self.root)?;
            }
            let path = self.part_path(part);
            reject_symlink_components(&path, "new checkpoint part", true)?;
            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(mut file) => {
                    file.write_all(bytes).map_err(|e| e.to_string())?;
                    timing::bytes(Phase::CheckpointPublish, bytes.len());
                    crate::support::failpoint::crash("checkpoint-part-before-sync");
                    new_files.push(file);
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    // A failed earlier publication may have left an orphan.
                    self.read_part(part)?;
                    new_files.push(File::open(path).map_err(|e| e.to_string())?);
                }
                Err(e) => return Err(e.to_string()),
            }
        }
        if !new_files.is_empty() {
            for file in &new_files {
                file.sync_data().map_err(|e| e.to_string())?;
            }
            File::open(&self.root)
                .and_then(|f| f.sync_all())
                .map_err(|e| e.to_string())?;
        }
        crate::support::failpoint::crash("checkpoint-parts-durable");
        let manifest = Manifest {
            index,
            metadata: metadata.to_vec(),
            parts,
        };
        let bytes = bincode::serialize(&manifest).map_err(|e| e.to_string())?;
        if bytes.len() as u64 + MAGIC.len() as u64 + 16 > MAX_BYTES {
            return Err("checkpoint manifest exceeds limit".into());
        }
        let next = self.path.with_extension("checkpoint-next");
        reject_symlink_components(&next, "state checkpoint staging", true)?;
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&next)
            .map_err(|e| e.to_string())?;
        file.write_all(MAGIC)
            .and_then(|_| file.write_all(&crate::model::objects::checksum(&bytes)))
            .and_then(|_| file.write_all(&bytes))
            .map_err(|e| e.to_string())?;
        timing::bytes(Phase::CheckpointPublish, bytes.len() + MAGIC.len() + 16);
        crate::support::failpoint::crash("snapshot-before-sync");
        file.sync_all().map_err(|e| e.to_string())?;
        crate::support::failpoint::crash("snapshot-before-publish");
        std::fs::rename(next, &self.path).map_err(|e| e.to_string())?;
        sync_parent(&self.path)?;
        *published = Published {
            index: Some(index),
            parts: manifest.parts.into_iter().collect(),
        };
        crate::support::failpoint::crash("snapshot-after-publish");
        self.reclaim(&published.parts)?;
        Ok(true)
    }
    fn reclaim(&self, live: &BTreeSet<Part>) -> Result<(), String> {
        if !self.root.exists() {
            return Ok(());
        }
        let names: BTreeSet<_> = live.iter().map(|p| self.part_path(p)).collect();
        let mut removed = false;
        for entry in std::fs::read_dir(&self.root).map_err(|e| e.to_string())? {
            let path = entry.map_err(|e| e.to_string())?.path();
            let name = path
                .file_name()
                .and_then(|s| s.to_str())
                .ok_or("invalid checkpoint part filename")?;
            if !name
                .strip_suffix(".part")
                .is_some_and(|s| s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit()))
            {
                return Err("unexpected file in checkpoint parts directory".into());
            }
            if !names.contains(&path) {
                reject_symlink_components(&path, "obsolete checkpoint part", false)?;
                std::fs::remove_file(path).map_err(|e| e.to_string())?;
                removed = true;
                crate::support::failpoint::crash("checkpoint-during-reclaim");
            }
        }
        if removed {
            File::open(&self.root)
                .and_then(|f| f.sync_all())
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}
fn sync_parent(path: &Path) -> Result<(), String> {
    File::open(
        path.parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new(".")),
    )
    .and_then(|f| f.sync_all())
    .map_err(|e| e.to_string())
}
