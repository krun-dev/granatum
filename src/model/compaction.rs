//! Compaction contracts shared by the local worker and future remote executors.
use crate::model::objects::digest;
use crate::model::objects::ObjectRef;
use crate::model::protocol::{validate_logical_database_size, WalIdentityV1};

const MAX_INPUT_OBJECT_BYTES: usize = 128 * 1024 * 1024;
pub const MAX_TASKS: usize = 1024;
pub const MAX_MANIFEST_BYTES: u64 = 1024 * 1024;
pub const MAX_INDEX_BYTES: u64 = 8 * 1024 * 1024;
pub const PAGE_BYTES: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Position {
    pub lsn: u64,
    pub digest: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BaseVersion {
    pub lsn: u64,
    pub manifest_digest: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PageRange {
    pub first: u32,
    pub end_exclusive: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CompactionTask {
    pub output_id: [u8; 16],
    pub pages: PageRange,
    pub input_root: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CompactionPlan {
    pub plan_id: [u8; 16],
    pub identity: WalIdentityV1,
    pub timeline_epoch: u64,
    pub expected_base: BaseVersion,
    pub target: Position,
    pub archived_lsn: u64,
    pub archive_revision: u64,
    pub archive_commit_digest: [u8; 32],
    pub logical_page_count: u32,
    /// Exact, pinned base/index/journal refs. No mutable "latest" lookup in workers.
    pub inputs: Vec<ObjectRef>,
    pub tasks: Vec<CompactionTask>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TaskOutput {
    pub output_id: [u8; 16],
    pub pages: PageRange,
    pub input_root: [u8; 32],
    pub page_index: ObjectRef,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct InstallBaseRequest {
    pub plan_id: [u8; 16],
    pub identity: WalIdentityV1,
    pub timeline_epoch: u64,
    pub expected_base: BaseVersion,
    pub target: Position,
    pub logical_page_count: u32,
    pub manifest: ObjectRef,
    pub outputs: Vec<TaskOutput>,
}

fn validate_ref(reference: &ObjectRef, max: u64) -> Result<(), String> {
    if reference.key.len() > 1024
        || reference
            .key
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
        || reference.size == 0
        || reference.size > max
        || reference.digest == [0; 32]
    {
        return Err("invalid compaction object reference".into());
    }
    Ok(())
}

impl CompactionPlan {
    pub fn input_root(&self) -> Result<[u8; 32], String> {
        if self.inputs.is_empty() || self.inputs.len() > 4096 {
            return Err("invalid compaction input count".into());
        }
        let mut bytes = b"granatum-compaction-inputs-1".to_vec();
        bytes
            .extend_from_slice(&crate::model::protocol::StreamKeyV1::from(&self.identity).digest());
        bytes.extend_from_slice(&self.timeline_epoch.to_be_bytes());
        bytes.extend_from_slice(&self.expected_base.lsn.to_be_bytes());
        bytes.extend_from_slice(&self.expected_base.manifest_digest);
        bytes.extend_from_slice(&self.target.lsn.to_be_bytes());
        bytes.extend_from_slice(&self.target.digest);
        bytes.extend_from_slice(&self.archive_revision.to_be_bytes());
        bytes.extend_from_slice(&self.archive_commit_digest);
        for reference in &self.inputs {
            validate_ref(reference, MAX_INPUT_OBJECT_BYTES as u64)?;
            bytes.extend_from_slice(&(reference.key.len() as u32).to_be_bytes());
            bytes.extend_from_slice(reference.key.as_bytes());
            bytes.extend_from_slice(&reference.size.to_be_bytes());
            bytes.extend_from_slice(&reference.digest);
        }
        Ok(digest(&bytes))
    }

    pub fn validate(&self) -> Result<(), String> {
        self.identity.validate()?;
        validate_logical_database_size(PAGE_BYTES as u32, self.logical_page_count)?;
        if self.plan_id == [0; 16]
            || self.timeline_epoch == 0
            || self.target.lsn <= self.expected_base.lsn
            || self.target.lsn > self.archived_lsn
            || self.expected_base.manifest_digest == [0; 32]
            || self.target.digest == [0; 32]
            || self.archive_revision == 0
            || self.archive_commit_digest == [0; 32]
            || self.tasks.is_empty()
            || self.tasks.len() > MAX_TASKS
        {
            return Err("invalid compaction plan position or fence".into());
        }
        let root = self.input_root()?;
        let mut next = 1;
        let mut ids = std::collections::BTreeSet::new();
        for task in &self.tasks {
            if task.output_id == [0; 16]
                || !ids.insert(task.output_id)
                || task.pages.first != next
                || task.pages.end_exclusive <= next
                || task.input_root != root
            {
                return Err(
                    "compaction tasks overlap, have a hole or reuse an output identity".into(),
                );
            }
            next = task.pages.end_exclusive;
        }
        if next
            != self
                .logical_page_count
                .checked_add(1)
                .ok_or("compaction page count overflow")?
        {
            return Err("compaction tasks do not cover the database".into());
        }
        Ok(())
    }
}

impl InstallBaseRequest {
    /// Structural/CAS checks shared by a future finalizer and Region apply.
    /// The leader must additionally verify uploaded manifest/index bytes before proposing.
    pub fn validate(
        &self,
        plan: &CompactionPlan,
        current_base: BaseVersion,
        current_archived_lsn: u64,
    ) -> Result<(), String> {
        plan.validate()?;
        validate_ref(&self.manifest, MAX_MANIFEST_BYTES)?;
        if self.plan_id != plan.plan_id
            || self.identity != plan.identity
            || self.timeline_epoch != plan.timeline_epoch
            || self.expected_base != plan.expected_base
            || self.expected_base != current_base
            || self.target != plan.target
            || self.target.lsn > current_archived_lsn
            || self.logical_page_count != plan.logical_page_count
            || self.outputs.len() != plan.tasks.len()
        {
            return Err("InstallBase CAS or plan identity conflict".into());
        }
        for (task, output) in plan.tasks.iter().zip(&self.outputs) {
            validate_ref(&output.page_index, MAX_INDEX_BYTES)?;
            if output.output_id != task.output_id
                || output.pages != task.pages
                || output.input_root != task.input_root
            {
                return Err("InstallBase task output does not match the authoritative plan".into());
            }
        }
        Ok(())
    }
}

/// Implementations hold the plan's read pin for their entire lifetime.
pub trait CompactionPageSource {
    fn read_versioned_pages(
        &self,
        plan: &CompactionPlan,
        first: u32,
        count: u32,
    ) -> Result<(Vec<u8>, Vec<u64>), String>;
    fn dirty(&self, _first: u32, _end: u32) -> bool {
        true
    }
    fn read_pages(&self, plan: &CompactionPlan, first: u32, count: u32) -> Result<Vec<u8>, String> {
        let mut bytes = Vec::with_capacity(count as usize * PAGE_BYTES);
        for page in first..first + count {
            let mut buffer = [0; PAGE_BYTES];
            self.read_page(plan, page, &mut buffer)?;
            bytes.extend_from_slice(&buffer);
        }
        Ok(bytes)
    }
    fn read_page(
        &self,
        plan: &CompactionPlan,
        page_no: u32,
        output: &mut [u8; PAGE_BYTES],
    ) -> Result<(), String>;
}

/// Writes only new objects under task.output_id; has no delete or install capability.
pub trait CompactionOutputStore: Sync {
    fn put(
        &self,
        task: &CompactionTask,
        object_name: &str,
        bytes: &[u8],
    ) -> Result<ObjectRef, String>;
}

pub trait CompactionExecutor {
    fn execute(
        &self,
        plan: &CompactionPlan,
        task: &CompactionTask,
        source: &dyn CompactionPageSource,
        output: &dyn CompactionOutputStore,
    ) -> Result<TaskOutput, String>;
}

pub trait CompactionFinalizer {
    fn finalize(
        &self,
        plan: &CompactionPlan,
        outputs: Vec<TaskOutput>,
    ) -> Result<InstallBaseRequest, String>;
}

/// Installation belongs to Region/Raft. An executor/finalizer cannot advance base_lsn.
pub trait CompactionInstaller {
    fn install_base(&self, request: InstallBaseRequest) -> Result<BaseVersion, String>;
}

#[cfg(test)]
mod tests;
