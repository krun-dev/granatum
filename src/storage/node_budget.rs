//! Node-scoped credits shared by cooperating Compute processes. Hot accesses
//! use already granted credits; filesystem locking is restricted to admission,
//! reclamation and maintenance. Owner file locks make crash reclamation safe.
use serde::{Deserialize, Serialize};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Limits {
    pub ram: u64,
    pub metadata: u64,
    pub inflight: u64,
    pub disk: u64,
    pub page_size: usize,
}
impl Limits {
    fn memory(self) -> [u64; 3] {
        [self.ram, self.metadata, self.inflight]
    }
}
#[derive(Clone, Copy, Debug)]
pub enum Kind {
    Ram = 0,
    Metadata = 1,
    Inflight = 2,
}

#[derive(Default, Serialize, Deserialize)]
struct Owner {
    granted: [u64; 3],
}
#[derive(Debug)]
struct Local {
    control: File,
    owner: File,
    granted: [u64; 3],
    used: [u64; 3],
}

#[derive(Debug)]
pub struct NodeBudget {
    root: PathBuf,
    owner_path: PathBuf,
    pub limits: Limits,
    local: Mutex<Local>,
    #[cfg(test)]
    disk_control: Mutex<File>,
    retired: AtomicBool,
}
#[derive(Debug)]
pub struct Charge {
    budget: Arc<NodeBudget>,
    kind: Kind,
    bytes: u64,
}
impl Drop for Charge {
    fn drop(&mut self) {
        let mut local = self.budget.local.lock().unwrap_or_else(|e| e.into_inner());
        local.used[self.kind as usize] -= self.bytes;
        drop(local);
        // Once the pool is gone, surviving pins are the only users. Return
        // their credits as each pin dies; there is no worker left to do it.
        if self.budget.retired.load(Ordering::Acquire) {
            let _ = self.budget.reclaim_idle_credits();
        }
    }
}

struct Unlock<'a>(&'a File);
impl Drop for Unlock<'_> {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

impl NodeBudget {
    pub fn open(root: &Path, limits: Limits) -> Result<Arc<Self>, String> {
        use crate::support::path_safety::reject_symlink_components;
        reject_symlink_components(root, "node cache", true)?;
        fs::create_dir_all(root).map_err(|e| e.to_string())?;
        for entry in fs::read_dir(root).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if !matches!(
                name.as_ref(),
                "CONTROL" | "DISK" | "LIMITS" | "owners" | "extents"
            ) {
                return Err(format!("node cache contains an unknown entry: {name}"));
            }
            reject_symlink_components(&entry.path(), "node cache entry", false)?;
        }
        fs::create_dir_all(root.join("owners")).map_err(|e| e.to_string())?;
        fs::create_dir_all(root.join("extents")).map_err(|e| e.to_string())?;
        let control = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(root.join("CONTROL"))
            .map_err(|e| e.to_string())?;
        control.lock().map_err(|e| e.to_string())?;
        let unlock = Unlock(&control);
        let owners = Self::owners(root, None)?;
        let path = root.join("LIMITS");
        if let Ok(bytes) = fs::read(&path) {
            let previous: Limits = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
            if previous != limits && !owners.is_empty() {
                return Err("node cache budget differs from another live Compute".into());
            }
        }
        fs::write(
            path,
            serde_json::to_vec(&limits).map_err(|e| e.to_string())?,
        )
        .map_err(|e| e.to_string())?;
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_nanos();
        let owner_path = root.join("owners").join(format!(
            "{}-{stamp}-{}.owner",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let mut owner = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&owner_path)
            .map_err(|e| e.to_string())?;
        owner.try_lock().map_err(|e| e.to_string())?;
        owner
            .write_all(b"{\"granted\":[0,0,0]}")
            .map_err(|e| e.to_string())?;
        drop(unlock);
        Ok(Arc::new(Self {
            root: root.into(),
            owner_path,
            limits,
            retired: AtomicBool::new(false),
            #[cfg(test)]
            disk_control: Mutex::new(
                OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .read(true)
                    .write(true)
                    .open(root.join("DISK"))
                    .map_err(|e| e.to_string())?,
            ),
            local: Mutex::new(Local {
                control,
                owner,
                granted: [0; 3],
                used: [0; 3],
            }),
        }))
    }

    // Caller owns CONTROL. An unlocked owner is dead, even if its PID has been
    // reused. Never reclaim a live process based on heartbeat age or wall time.
    fn owners(root: &Path, exclude: Option<&Path>) -> Result<Vec<Owner>, String> {
        let mut result = Vec::new();
        for entry in fs::read_dir(root.join("owners")).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            if !entry.file_type().map_err(|e| e.to_string())?.is_file()
                || !valid_owner_name(&entry.file_name().to_string_lossy())
            {
                return Err("unknown node cache owner entry".into());
            }
            if exclude == Some(entry.path().as_path()) {
                continue;
            }
            let mut file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(entry.path())
                .map_err(|e| e.to_string())?;
            if file.try_lock().is_ok() {
                fs::remove_file(entry.path()).map_err(|e| e.to_string())?;
                continue;
            }
            let mut bytes = Vec::new();
            Read::by_ref(&mut file)
                .take(4096)
                .read_to_end(&mut bytes)
                .map_err(|e| e.to_string())?;
            if result.len() >= 1024 {
                return Err("node cache live owner limit exceeded".into());
            }
            result.push(serde_json::from_slice(&bytes).map_err(|e| e.to_string())?);
        }
        Ok(result)
    }

    fn publish(local: &mut Local) -> Result<(), String> {
        let bytes = serde_json::to_vec(&Owner {
            granted: local.granted,
        })
        .map_err(|e| e.to_string())?;
        local
            .owner
            .seek(SeekFrom::Start(0))
            .map_err(|e| e.to_string())?;
        local.owner.write_all(&bytes).map_err(|e| e.to_string())?;
        local
            .owner
            .set_len(bytes.len() as u64)
            .map_err(|e| e.to_string())
    }

    pub fn reserve(self: &Arc<Self>, kind: Kind, bytes: u64) -> Option<Charge> {
        let k = kind as usize;
        let mut local = self.local.lock().unwrap_or_else(|e| e.into_inner());
        let required = local.used[k].checked_add(bytes)?;
        if required > self.limits.memory()[k] {
            return None;
        }
        if required > local.granted[k] {
            // Only credit refill needs a cross-process lock, never cache hits.
            let control = local.control.try_clone().ok()?;
            control.lock().ok()?;
            let _unlock = Unlock(&control);
            let others = Self::owners(&self.root, Some(&self.owner_path)).ok()?;
            let occupied = others
                .iter()
                .try_fold(0u64, |sum, o| sum.checked_add(o.granted[k]))?;
            let available = self.limits.memory()[k].checked_sub(occupied)?;
            if required > available {
                if occupied > 0 {
                    Self::signal_pressure(&control, k);
                }
                return None;
            }
            let old = local.granted[k];
            local.granted[k] = required.saturating_add(64 * 1024).min(available);
            if Self::publish(&mut local).is_err() {
                local.granted[k] = old;
                return None;
            }
        }
        local.used[k] = required;
        Some(Charge {
            budget: self.clone(),
            kind,
            bytes,
        })
    }

    pub fn reclaim_idle_credits(&self) -> Result<(), String> {
        let mut local = self.local.lock().unwrap_or_else(|e| e.into_inner());
        if local.granted == local.used {
            return Ok(());
        }
        let control = local.control.try_clone().map_err(|e| e.to_string())?;
        control.lock().map_err(|e| e.to_string())?;
        let _unlock = Unlock(&control);
        local.granted = local.used;
        Self::publish(&mut local)
    }

    pub fn retire(&self) {
        self.retired.store(true, Ordering::Release);
        let _ = self.reclaim_idle_credits();
    }

    pub fn used(&self) -> [u64; 3] {
        self.local.lock().unwrap_or_else(|e| e.into_inner()).used
    }

    fn signal_pressure(control: &File, kind: usize) {
        let mut bytes = [0u8; 8];
        let offset = kind as u64 * 8;
        let _ = control.read_exact_at(&mut bytes, offset);
        let next = u64::from_le_bytes(bytes).wrapping_add(1);
        let _ = control.write_all_at(&next.to_le_bytes(), offset);
    }

    pub fn pressure(&self) -> [u64; 4] {
        let local = self.local.lock().unwrap_or_else(|e| e.into_inner());
        std::array::from_fn(|kind| {
            let mut bytes = [0u8; 8];
            let _ = local.control.read_exact_at(&mut bytes, kind as u64 * 8);
            u64::from_le_bytes(bytes)
        })
    }

    #[cfg(test)]
    pub fn with_disk_lock<T>(
        &self,
        work: impl FnOnce(&Path) -> Result<T, String>,
    ) -> Result<T, String> {
        // Disk I/O must never hold the memory credit mutex or CONTROL flock:
        // releasing a page and renewing admission must progress during a slow write.
        let result = {
            let disk = self.disk_control.lock().unwrap_or_else(|e| e.into_inner());
            disk.lock().map_err(|e| e.to_string())?;
            let _unlock = Unlock(&disk);
            work(&self.root.join("extents"))
        };
        if result.is_err() {
            let local = self.local.lock().unwrap_or_else(|e| e.into_inner());
            local.control.lock().map_err(|e| e.to_string())?;
            let _unlock = Unlock(&local.control);
            Self::signal_pressure(&local.control, 3);
        }
        result
    }
}

impl Drop for NodeBudget {
    fn drop(&mut self) {
        let local = self.local.get_mut().unwrap_or_else(|e| e.into_inner());
        if local.control.lock().is_ok() {
            let _ = fs::remove_file(&self.owner_path);
            let _ = local.control.unlock();
        }
    }
}

fn valid_owner_name(name: &str) -> bool {
    let Some(stem) = name.strip_suffix(".owner") else {
        return false;
    };
    let parts: Vec<_> = stem.split('-').collect();
    parts.len() == 3
        && parts
            .iter()
            .all(|p| !p.is_empty() && p.len() <= 39 && p.bytes().all(|c| c.is_ascii_digit()))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn limits() -> Limits {
        Limits {
            ram: 1024,
            metadata: 65536,
            inflight: 4096,
            disk: 4096,
            page_size: 512,
        }
    }
    #[test]
    fn locally_exhausted_budget_does_not_wait_for_other_owners() {
        let root = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("granatum-budget-full-{}", std::process::id()));
        let budget = NodeBudget::open(&root, limits()).unwrap();
        let held = budget.reserve(Kind::Ram, limits().ram).unwrap();
        let control = OpenOptions::new()
            .read(true)
            .write(true)
            .open(root.join("CONTROL"))
            .unwrap();
        control.lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let other = budget.clone();
        let worker = std::thread::spawn(move || {
            tx.send(other.reserve(Kind::Ram, 1).is_none()).unwrap();
        });
        let result = rx.recv_timeout(std::time::Duration::from_secs(2));
        control.unlock().unwrap();
        worker.join().unwrap();
        assert_eq!(result, Ok(true));
        drop((held, budget));
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn disk_publication_does_not_block_memory_credit_refill() {
        let root = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("granatum-budget-disk-{}", std::process::id()));
        let budget = NodeBudget::open(&root, limits()).unwrap();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let disk = budget.clone();
        let worker = std::thread::spawn(move || {
            disk.with_disk_lock(|_| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok(())
            })
        });
        entered_rx.recv().unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let memory = budget.clone();
        let refill = std::thread::spawn(move || {
            let charge = memory.reserve(Kind::Ram, 1024).unwrap();
            drop(charge);
            done_tx.send(()).unwrap();
        });
        let progressed = done_rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .is_ok();
        release_tx.send(()).unwrap();
        worker.join().unwrap().unwrap();
        refill.join().unwrap();
        assert!(progressed, "memory credits blocked behind disk publication");
        drop(budget);
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn budget_process_probe() {
        let Some(root) = std::env::var_os("GRANATUM_BUDGET_CRASH_ROOT") else {
            return;
        };
        let budget = NodeBudget::open(Path::new(&root), limits()).unwrap();
        let _held = budget.reserve(Kind::Ram, 1024).unwrap();
        // Exit without destructors: the next owner must recover kernel-unlocked
        // credits, rather than trusting stale PID or wall-clock heartbeat data.
        std::process::exit(0);
    }
    #[test]
    fn crashed_owner_credits_are_reclaimed_and_live_pins_are_not() {
        let root = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("granatum-budget-crash-{}", std::process::id()));
        fs::create_dir(&root).unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "storage::node_budget::tests::budget_process_probe",
            ])
            .env("GRANATUM_BUDGET_CRASH_ROOT", &root)
            .status()
            .unwrap();
        assert!(status.success());
        let a = NodeBudget::open(&root, limits()).unwrap();
        let held = a.reserve(Kind::Ram, 1024).unwrap();
        let b = NodeBudget::open(&root, limits()).unwrap();
        assert!(b.reserve(Kind::Ram, 1).is_none());
        assert!(a.pressure()[Kind::Ram as usize] > 0);
        drop(held);
        a.reclaim_idle_credits().unwrap();
        let borrowed = b.reserve(Kind::Ram, 1024).unwrap();
        assert!(a.reserve(Kind::Ram, 1).is_none());
        drop(borrowed);
        drop(a);
        drop(b);
        fs::remove_dir_all(root).unwrap();
    }
}
