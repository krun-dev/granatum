//! Raft application command/response wire types.
use super::*;
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum RaftAppRequest {
    AdvanceGc {
        identity: WalIdentityV1,
        floor: u64,
    },
    RetainView {
        identity: WalIdentityV1,
        token: [u8; 32],
        owner: [u8; 32],
        floor: Option<u64>,
    },
    ChangeWriter {
        identity: WalIdentityV1,
        expected_epoch: u64,
        owner: [u8; 32],
    },
    PrepareRecoveryRoot {
        bytes: Vec<u8>,
    },
    ConfirmRecoveryRoot {
        digest: [u8; 32],
    },
    CompleteRequest {
        identity: WalIdentityV1,
        token: RequestToken,
        now: i64,
        error: Option<String>,
    },
    ExpireRequests {
        identity: WalIdentityV1,
        cutoff: i64,
    },
    PlanCompaction {
        plan: CompactionPlan,
    },
    InstallBase {
        request: InstallBaseRequest,
        manifest_bytes: Vec<u8>,
    },
    RegisterRegion {
        identity: WalIdentityV1,
        map: ClusterMap,
    },
    DecideArchive {
        commit_bytes: Vec<u8>,
    },
    ConfirmArchiveCommit {
        decision_digest: [u8; 32],
    },
    SetClusterMap {
        map: ClusterMap,
    },
    Commit {
        request: AppendCommitRequest,
    },
    /// Multiple commits sharing one Raft append/fsync/replication. Apply keeps
    /// per-request semantics: each entry resolves exactly like `Commit`.
    CommitBatch {
        requests: Vec<AppendCommitRequest>,
    },
    FreezeGeneration {
        identity: WalIdentityV1,
        expected_writer_epoch: u64,
        expected_head_lsn: u64,
        expected_head_commit_digest: [u8; 32],
        new_generation: u64,
    },
    RotateWalSession {
        identity: WalIdentityV1,
        expected_writer_epoch: u64,
        expected_head_lsn: u64,
        expected_head_commit_digest: [u8; 32],
    },
    DecideCheckpoint {
        identity: WalIdentityV1,
        decision_id: [u8; 32],
        catalog_commit_bytes: Vec<u8>,
        revision: u64,
        head_lsn: u64,
        head_commit_digest: [u8; 32],
        manifest_digest: [u8; 32],
    },
    ConfirmPublished {
        identity: WalIdentityV1,
        decision_id: [u8; 32],
    },
    InitializeBase {
        created_at_micros: i64,
        identity: WalIdentityV1,
        decision_id: [u8; 32],
        catalog_commit_bytes: Vec<u8>,
        manifest_digest: [u8; 32],
        page_size: u32,
        logical_page_count: u32,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum RaftAppResponse {
    ReadView(Result<(), RpcError>),
    WriterChanged(Result<u64, RpcError>),
    RecoveryRoot(Result<[u8; 32], RpcError>),
    ClientRequest(Result<Option<RequestReceipt>, RpcError>),
    Compaction(Result<[u8; 32], RpcError>),
    ArchiveDecision(Result<[u8; 32], RpcError>),
    ArchiveConfirmed(Result<[u8; 32], RpcError>),
    Empty,
    MetaRevision(Result<u64, RpcError>),
    Commit(Result<CommitReceipt, RpcError>),
    CommitBatch(Vec<Result<CommitReceipt, RpcError>>),
    GenerationFrozen(Result<FrozenGenerationV1, RpcError>),
    WalSessionRotated(Result<u64, RpcError>),
    Decision(Result<[u8; 32], RpcError>),
    Published(Result<[u8; 32], RpcError>),
    Base(Result<[u8; 32], RpcError>),
}

impl RaftAppResponse {
    pub(crate) fn archive_backpressure(&self) -> Option<(u64, u64, u64)> {
        let error = match self {
            Self::ReadView(Err(e))
            | Self::WriterChanged(Err(e))
            | Self::RecoveryRoot(Err(e))
            | Self::ClientRequest(Err(e))
            | Self::Compaction(Err(e))
            | Self::ArchiveDecision(Err(e))
            | Self::ArchiveConfirmed(Err(e))
            | Self::MetaRevision(Err(e))
            | Self::Commit(Err(e))
            | Self::GenerationFrozen(Err(e))
            | Self::WalSessionRotated(Err(e))
            | Self::Decision(Err(e))
            | Self::Published(Err(e))
            | Self::Base(Err(e)) => e,
            _ => return None,
        };
        match error {
            RpcError::ArchiveBackpressure {
                unarchived_bytes,
                attempted_bytes,
                limit_bytes,
            } => Some((*unarchived_bytes, *attempted_bytes, *limit_bytes)),
            _ => None,
        }
    }
}

pub fn encode_request(request: &RaftAppRequest) -> Result<bytes::Bytes, String> {
    // Share the immutable encoding across Raft entry clones. Bytes also uses
    // Serde's bulk byte path when an entry is persisted or sent to a peer.
    bincode::serialize(request)
        .map(bytes::Bytes::from)
        .map_err(|error| format!("encode Raft application request: {error}"))
}

pub fn decode_response(bytes: &[u8]) -> Result<RaftAppResponse, String> {
    bincode::deserialize(bytes)
        .map_err(|error| format!("decode Raft application response: {error}"))
}

pub(super) fn encode_response(response: &RaftAppResponse) -> Result<Vec<u8>, String> {
    bincode::serialize(response)
        .map_err(|error| format!("encode Raft application response: {error}"))
}
