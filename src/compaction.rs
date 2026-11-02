//! Contracts for a later compaction executor. Publishing a result never installs it.
use crate::journal::{digest, ObjectRef};
use crate::protocol::{validate_logical_database_size, WalIdentityV1};

pub const MAX_TASKS: usize = 1024;
pub const MAX_MANIFEST_BYTES: u64 = 1024 * 1024;
pub const MAX_INDEX_BYTES: u64 = 8 * 1024 * 1024;
pub const PAGE_BYTES: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Position {
    pub lsn: u64,
    pub digest: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BaseVersion {
    pub lsn: u64,
    pub manifest_digest: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageRange {
    pub first: u32,
    pub end_exclusive: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionTask {
    pub output_id: [u8; 16],
    pub pages: PageRange,
    pub input_root: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskOutput {
    pub output_id: [u8; 16],
    pub pages: PageRange,
    pub input_root: [u8; 32],
    pub page_index: ObjectRef,
}

#[derive(Debug, Clone, PartialEq, Eq)]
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
        bytes.extend_from_slice(&crate::protocol::StreamKeyV1::from(&self.identity).digest());
        bytes.extend_from_slice(&self.timeline_epoch.to_be_bytes());
        bytes.extend_from_slice(&self.expected_base.lsn.to_be_bytes());
        bytes.extend_from_slice(&self.expected_base.manifest_digest);
        bytes.extend_from_slice(&self.target.lsn.to_be_bytes());
        bytes.extend_from_slice(&self.target.digest);
        for reference in &self.inputs {
            validate_ref(reference, crate::journal::MAX_SEGMENT_BYTES as u64)?;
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
    fn read_page(
        &self,
        plan: &CompactionPlan,
        page_no: u32,
        output: &mut [u8; PAGE_BYTES],
    ) -> Result<(), String>;
}

/// Writes only new objects under task.output_id; has no delete or install capability.
pub trait CompactionOutputStore {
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
mod tests {
    use super::*;
    fn plan() -> CompactionPlan {
        let mut plan = CompactionPlan {
            plan_id: [1; 16],
            identity: WalIdentityV1 {
                tenant_id: "tenant".into(),
                db_id: "db".into(),
                timeline_id: "main".into(),
                storage_shard_id: 1,
                shard_incarnation: 1,
                placement_epoch: 1,
            },
            timeline_epoch: 1,
            expected_base: BaseVersion {
                lsn: 0,
                manifest_digest: [1; 32],
            },
            target: Position {
                lsn: 10,
                digest: [2; 32],
            },
            archived_lsn: 10,
            archive_revision: 1,
            archive_commit_digest: [3; 32],
            logical_page_count: 10,
            inputs: vec![ObjectRef {
                key: "databases/db/base".into(),
                size: 4096,
                digest: [4; 32],
            }],
            tasks: vec![],
        };
        let root = plan.input_root().unwrap();
        plan.tasks = vec![
            CompactionTask {
                output_id: [1; 16],
                pages: PageRange {
                    first: 1,
                    end_exclusive: 6,
                },
                input_root: root,
            },
            CompactionTask {
                output_id: [2; 16],
                pages: PageRange {
                    first: 6,
                    end_exclusive: 11,
                },
                input_root: root,
            },
        ];
        plan
    }
    #[test]
    fn installation_requires_complete_exact_outputs_and_current_base() {
        let plan = plan();
        plan.validate().unwrap();
        let request = InstallBaseRequest {
            plan_id: plan.plan_id,
            identity: plan.identity.clone(),
            timeline_epoch: 1,
            expected_base: plan.expected_base,
            target: plan.target,
            logical_page_count: 10,
            manifest: ObjectRef {
                key: "databases/db/manifest".into(),
                size: 1024,
                digest: [5; 32],
            },
            outputs: plan
                .tasks
                .iter()
                .map(|task| TaskOutput {
                    output_id: task.output_id,
                    pages: task.pages,
                    input_root: task.input_root,
                    page_index: ObjectRef {
                        key: format!("databases/db/index/{}", hex::encode(task.output_id)),
                        size: 1024,
                        digest: [6; 32],
                    },
                })
                .collect(),
        };
        request.validate(&plan, plan.expected_base, 10).unwrap();
        assert!(request
            .validate(
                &plan,
                BaseVersion {
                    lsn: plan.target.lsn,
                    manifest_digest: [9; 32]
                },
                10
            )
            .is_err());
        assert!(request.validate(&plan, plan.expected_base, 9).is_err());
        let mut partial = request.clone();
        partial.outputs.pop();
        assert!(partial.validate(&plan, plan.expected_base, 10).is_err());
        let mut stale = request;
        stale.outputs[0].output_id = [9; 16];
        assert!(stale.validate(&plan, plan.expected_base, 10).is_err());
        let mut hole = plan.clone();
        hole.tasks[1].pages.first = 7;
        assert!(hole.validate().is_err());
        let mut overlap = plan.clone();
        overlap.tasks[1].pages.first = 5;
        assert!(overlap.validate().is_err());
        let mut reused = plan;
        reused.tasks[1].output_id = reused.tasks[0].output_id;
        assert!(reused.validate().is_err());
    }
}
