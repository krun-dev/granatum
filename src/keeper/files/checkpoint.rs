//! Atomic publication of a self-contained state-machine snapshot.
use crate::support::path_safety::reject_symlink_components;
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

const MAGIC: &[u8] = b"granatum-memory-state-v1\n";
const MAX_BYTES: u64 = 512 * 1024 * 1024;

#[derive(Debug)]
pub(super) struct Checkpoint {
    path: PathBuf,
    published: Mutex<Option<Option<u64>>>,
}
impl Checkpoint {
    pub fn open(path: &Path) -> Result<Self, String> {
        reject_symlink_components(path, "state checkpoint", true)?;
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
            published: Mutex::new(None),
        };
        let file = File::open(&value.path).map_err(|e| e.to_string())?;
        let size = file.metadata().map_err(|e| e.to_string())?.len();
        if size > MAX_BYTES + MAGIC.len() as u64 {
            return Err("invalid checkpoint size".into());
        }
        let mut header = Vec::new();
        file.take(MAGIC.len() as u64)
            .read_to_end(&mut header)
            .map_err(|e| e.to_string())?;
        if header != MAGIC {
            return Err("unsupported state store; old disk KV formats are unsupported".into());
        }
        Ok(value)
    }
    pub fn note(&self, index: Option<u64>) {
        *self.published.lock().unwrap_or_else(|e| e.into_inner()) = Some(index);
    }
    pub fn read(&self) -> Result<Option<Vec<u8>>, String> {
        let mut file = File::open(&self.path).map_err(|e| e.to_string())?;
        let size = file.metadata().map_err(|e| e.to_string())?.len();
        if size < MAGIC.len() as u64 || size > MAX_BYTES + MAGIC.len() as u64 {
            return Err("invalid state checkpoint size".into());
        }
        let mut magic = vec![0; MAGIC.len()];
        file.read_exact(&mut magic).map_err(|e| e.to_string())?;
        if magic != MAGIC {
            return Err("unsupported state store; old disk KV formats are unsupported".into());
        }
        let mut bytes = Vec::with_capacity(size as usize - MAGIC.len());
        file.read_to_end(&mut bytes).map_err(|e| e.to_string())?;
        Ok((!bytes.is_empty()).then_some(bytes))
    }
    #[cfg(test)]
    pub fn publish(&self, index: Option<u64>, bytes: &[u8]) -> Result<bool, String> {
        self.publish_with(index, bytes.len() as u64, |file| {
            file.write_all(bytes).map_err(|e| e.to_string())
        })
    }
    pub fn publish_value(
        &self,
        index: Option<u64>,
        value: &impl serde::Serialize,
    ) -> Result<bool, String> {
        let size = bincode::serialized_size(value).map_err(|e| e.to_string())?;
        self.publish_with(index, size, |file| {
            let mut writer = std::io::BufWriter::new(file);
            bincode::serialize_into(&mut writer, value).map_err(|e| e.to_string())?;
            writer.flush().map_err(|e| e.to_string())
        })
    }
    fn publish_with(
        &self,
        index: Option<u64>,
        size: u64,
        write: impl FnOnce(&mut File) -> Result<(), String>,
    ) -> Result<bool, String> {
        if size == 0 || size > MAX_BYTES {
            return Err("invalid checkpoint size".into());
        }
        let mut published = self.published.lock().unwrap_or_else(|e| e.into_inner());
        if published.is_some_and(|old| old > index) {
            return Ok(false);
        }
        let next = self.path.with_extension("checkpoint-next");
        reject_symlink_components(&next, "state checkpoint staging", true)?;
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&next)
            .map_err(|e| e.to_string())?;
        file.write_all(MAGIC).map_err(|e| e.to_string())?;
        write(&mut file)?;
        if file.metadata().map_err(|e| e.to_string())?.len() != MAGIC.len() as u64 + size {
            return Err("checkpoint encoded size changed".into());
        }
        crate::support::failpoint::crash("snapshot-before-sync");
        file.sync_all().map_err(|e| e.to_string())?;
        crate::support::failpoint::crash("snapshot-before-publish");
        std::fs::rename(&next, &self.path).map_err(|e| e.to_string())?;
        sync_parent(&self.path)?;
        *published = Some(index);
        crate::support::failpoint::crash("snapshot-after-publish");
        Ok(true)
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
