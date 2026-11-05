//! Isolated Region state-machine memory probe, using production retention limits.
//! Usage: GRANATUM_MEMORY_WRITES=10 cargo run --release --example region-memory
//! No S3 or Compute runtime is involved; WAL frames are validated synthetic data.
use granatum::keeper::client::AppendCommitRequest;
use granatum::keeper::files::LocalStore;
use granatum::keeper::log::RaftTypeConfig;
use granatum::keeper::state::{
    decode_response, encode_request, GroupState, PersistentStateMachine, RaftAppRequest,
    RaftAppResponse,
};
use granatum::model::objects::Fingerprint;
use granatum::model::protocol::*;
use granatum::model::request::RequestToken;
use openraft::storage::RaftStateMachine;
use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId, RaftSnapshotBuilder};
use std::sync::Arc;
// Requested Rust heap bytes are independent of macOS page compression and
// include the backend's Vec capacity, caches, and temporary snapshot buffers.
// Allocator metadata, OS stacks/mappings and transient realloc internals are
// excluded; RSS is reported separately.
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
struct CountingAllocator;
static HEAP: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
fn allocated(bytes: usize) {
    let live = HEAP.fetch_add(bytes, Ordering::Relaxed) + bytes;
    PEAK.fetch_max(live, Ordering::Relaxed);
}
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            allocated(layout.size());
        }
        pointer
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            allocated(layout.size());
        }
        pointer
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe {
            System.dealloc(pointer, layout);
        }
        HEAP.fetch_sub(layout.size(), Ordering::Relaxed);
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let result = unsafe { System.realloc(pointer, layout, size) };
        if !result.is_null() {
            if size >= layout.size() {
                allocated(size - layout.size());
            } else {
                HEAP.fetch_sub(layout.size() - size, Ordering::Relaxed);
            }
        }
        result
    }
}
#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

struct Cleanup(std::path::PathBuf);
impl Drop for Cleanup {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn entry(index: u64, request: RaftAppRequest) -> Entry<RaftTypeConfig> {
    Entry {
        log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
        payload: EntryPayload::Normal(encode_request(&request).unwrap()),
    }
}

fn request(mut record: granatum::model::protocol::WalTxnRecordV1) -> AppendCommitRequest {
    record.assign_request_identity().unwrap();
    let command = RaftCommandV1::CommitWal(Box::new(record.clone()))
        .encode()
        .unwrap();
    AppendCommitRequest::new(
        record.identity.storage_shard_id,
        record.identity.placement_epoch,
        record.writer_epoch,
        record.previous_lsn,
        record.commit_lsn,
        record.request_id,
        record.request_digest,
        command,
    )
    .unwrap()
}

fn catalog_commit_bytes(
    identity: &WalIdentityV1,
    revision: u64,
    previous_decision_id: Option<[u8; 32]>,
    head_lsn: u64,
    head_commit_digest: [u8; 32],
    manifest_digest: [u8; 32],
) -> ([u8; 32], Vec<u8>) {
    let commit = CatalogCommitV1 {
        format_version: CATALOG_FORMAT_VERSION,
        revision,
        previous_revision: previous_decision_id.map(|_| revision - 1),
        previous_commit_key: previous_decision_id
            .map(|_| catalog_commit_object_key(identity, revision - 1)),
        previous_commit_digest: previous_decision_id.map(hex::encode),
        manifest_key: manifest_object_key(identity, manifest_digest),
        manifest_digest: hex::encode(manifest_digest),
        archived_lsn: head_lsn,
        archived_commit_digest: hex::encode(head_commit_digest),
    };
    let bytes = serde_json::to_vec(&commit).unwrap();
    (Fingerprint::digest(&bytes), bytes)
}

fn initialize_base_request(
    identity: WalIdentityV1,
    manifest_digest: [u8; 32],
    page_size: u32,
    logical_page_count: u32,
) -> RaftAppRequest {
    let (decision_id, catalog_commit_bytes) =
        catalog_commit_bytes(&identity, 1, None, 0, [0; 32], manifest_digest);
    RaftAppRequest::InitializeBase {
        created_at_micros: 0,
        identity,
        decision_id,
        catalog_commit_bytes,
        manifest_digest,
        page_size,
        logical_page_count,
    }
}

fn identity() -> WalIdentityV1 {
    WalIdentityV1 {
        tenant_id: "tenant-a".to_string(),
        db_id: "db-1".to_string(),
        timeline_id: "main".to_string(),
        storage_shard_id: 7,
        shard_incarnation: 3,
        placement_epoch: 2,
    }
}

fn record(previous_lsn: u64, generation: u64, start_frame: u32) -> WalTxnRecordV1 {
    record_with_page_size(previous_lsn, generation, start_frame, 512)
}

fn record_with_page_size(
    previous_lsn: u64,
    generation: u64,
    start_frame: u32,
    page_size: u32,
) -> WalTxnRecordV1 {
    let end_frame = start_frame;
    let mut header = [0_u8; 32];
    header[0..4].copy_from_slice(&0x377f_0682_u32.to_be_bytes());
    header[8..12].copy_from_slice(&page_size.to_be_bytes());
    header[16..24].copy_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]);
    let mut checksum = (0_u32, 0_u32);
    wal_checksum_update(&header[..24], false, &mut checksum).unwrap();
    header[24..28].copy_from_slice(&checksum.0.to_be_bytes());
    header[28..32].copy_from_slice(&checksum.1.to_be_bytes());

    let mut checksum_start = checksum;
    let mut selected_header = [0_u8; 24];
    let mut selected_page = Vec::new();
    for frame_no in 1..=start_frame {
        let mut frame_header = [0_u8; 24];
        frame_header[0..4].copy_from_slice(&1_u32.to_be_bytes());
        frame_header[4..8].copy_from_slice(&1_u32.to_be_bytes());
        frame_header[8..16].copy_from_slice(&header[16..24]);
        // Incompressible deterministic pages avoid undercounting RSS when
        // macOS compresses idle memory. This is opaque WAL data, not SQL rows.
        let mut seed = u64::from(frame_no).wrapping_mul(0x9e3779b97f4a7c15);
        let page: Vec<u8> = (0..page_size)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed as u8
            })
            .collect();
        if frame_no == start_frame {
            checksum_start = checksum;
        }
        wal_checksum_update(&frame_header[..8], false, &mut checksum).unwrap();
        wal_checksum_update(&page, false, &mut checksum).unwrap();
        frame_header[16..20].copy_from_slice(&checksum.0.to_be_bytes());
        frame_header[20..24].copy_from_slice(&checksum.1.to_be_bytes());
        if frame_no == start_frame {
            selected_header = frame_header;
            selected_page = page;
        }
    }
    WalTxnRecordV1 {
        identity: identity(),
        writer_epoch: 1,
        wal_generation: generation,
        previous_lsn,
        commit_lsn: previous_lsn + 1,
        commit_timestamp_micros: 123_456,
        page_size,
        start_frame,
        end_frame,
        db_size_after_commit: 1,
        committed_wal_end_offset: 32 + u64::from(end_frame) * (24 + u64::from(page_size)),
        wal_magic: 0x377f_0682,
        wal_salt: [1, 2, 3, 4, 5, 6, 7, 8],
        checksum_start: [checksum_start.0, checksum_start.1],
        checksum_end: [checksum.0, checksum.1],
        wal_header: header,
        frames: vec![WalFrameV1 {
            frame_no: start_frame,
            page_no: 1,
            frame_header: selected_header,
            page_bytes: selected_page,
        }],
        request_id: [0; 16],
        request_digest: [0; 32],
        client_request: None,
    }
}

fn wal_checksum_update(
    bytes: &[u8],
    big_endian: bool,
    state: &mut (u32, u32),
) -> Result<(), String> {
    if !bytes.len().is_multiple_of(8) {
        return Err("SQLite WAL checksum input is not 8-byte aligned".to_string());
    }
    for chunk in bytes.as_chunks::<8>().0 {
        let first = if big_endian {
            u32::from_be_bytes(chunk[0..4].try_into().unwrap())
        } else {
            u32::from_le_bytes(chunk[0..4].try_into().unwrap())
        };
        let second = if big_endian {
            u32::from_be_bytes(chunk[4..8].try_into().unwrap())
        } else {
            u32::from_le_bytes(chunk[4..8].try_into().unwrap())
        };
        state.0 = state.0.wrapping_add(first).wrapping_add(state.1);
        state.1 = state.1.wrapping_add(second).wrapping_add(state.0);
    }
    Ok(())
}

fn rss_kib() -> u64 {
    let output = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .unwrap();
    String::from_utf8(output.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

fn report(stage: &str, machine: &PersistentStateMachine) {
    let (metadata, payload, pages) = machine.memory_usage();
    println!(
        "MEMORY {}",
        serde_json::json!({"stage": stage, "rss_kib": rss_kib(),
        "heap_live_bytes": HEAP.load(Ordering::Relaxed), "heap_peak_bytes": PEAK.load(Ordering::Relaxed),
        "metadata_image_bytes": metadata, "payload_bytes": payload, "page_index_bytes": pages})
    );
}
fn main() {
    let writes: u32 = std::env::var("GRANATUM_MEMORY_WRITES")
        .unwrap_or_else(|_| "10".into())
        .parse()
        .unwrap();
    let root = std::fs::canonicalize(std::env::temp_dir())
        .unwrap()
        .join(format!("granatum-memory-probe-{}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    let _cleanup = Cleanup(root.clone());
    let path = root.join("state.checkpoint");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    println!(
        "MEMORY {}",
        serde_json::json!({"stage": "process", "rss_kib": rss_kib(), "writes_per_db": writes})
    );
    let mut identity = record(0, 1, 1).identity;
    // Reuse the bootstrap head for the first initialized database, so this
    // probe contains exactly 500 heads rather than 500 plus an unused seed.
    identity.db_id = "database-0000".into();
    let mut state = PersistentStateMachine::create(
        Arc::new(LocalStore::open(&path).unwrap()),
        1,
        GroupState::region(identity.clone(), &[]).unwrap(),
    )
    .unwrap();
    report("bootstrap_region", &state);
    let bootstrap = std::fs::read(&path).unwrap();
    let mut index = 0;
    let identities: Vec<_> = (0..500)
        .map(|n| {
            let mut i = identity.clone();
            i.db_id = format!("database-{n:04}");
            i
        })
        .collect();
    for identity in &identities {
        index += 1;
        let result = runtime
            .block_on(state.apply(vec![entry(
                index,
                initialize_base_request(identity.clone(), [8; 32], 4096, 1),
            )]))
            .unwrap();
        assert!(matches!(
            decode_response(&result[0]).unwrap(),
            RaftAppResponse::Base(Ok(_))
        ));
    }
    report("500_initialized", &state);
    for frame in 1..=writes {
        for (db, identity) in identities.iter().enumerate() {
            let mut record = record_with_page_size(u64::from(frame - 1), 1, frame, 4096);
            record.identity = identity.clone();
            let mut id = [0u8; 16];
            id[..8].copy_from_slice(&record.commit_timestamp_micros.to_be_bytes());
            id[8..].copy_from_slice(&((db as u64) * 1_000_000 + u64::from(frame)).to_be_bytes());
            record.client_request = Some(RequestToken {
                id,
                digest: [9; 32],
            });
            index += 1;
            let result = runtime
                .block_on(state.apply(vec![entry(
                    index,
                    RaftAppRequest::Commit {
                        request: request(record),
                    },
                )]))
                .unwrap();
            assert!(matches!(
                decode_response(&result[0]).unwrap(),
                RaftAppResponse::Commit(Ok(_))
            ));
        }
    }
    assert_eq!(
        std::fs::read(&path).unwrap(),
        bootstrap,
        "apply must never rewrite the checkpoint"
    );
    report("after_writes", &state);
    let snapshot = runtime.block_on(state.build_snapshot()).unwrap();
    println!(
        "MEMORY {}",
        serde_json::json!({"stage":"snapshot_returned", "rss_kib":rss_kib(), "snapshot_bytes":snapshot.snapshot.get_ref().len(), "heap_live_bytes":HEAP.load(Ordering::Relaxed), "heap_peak_bytes":PEAK.load(Ordering::Relaxed)})
    );
    drop(snapshot);
    drop(state);
    let restored =
        PersistentStateMachine::open_existing(Arc::new(LocalStore::open(&path).unwrap()), 1)
            .unwrap();
    for identity in &identities {
        assert_eq!(
            runtime
                .block_on(restored.region_view(identity))
                .unwrap()
                .commit_lsn,
            u64::from(writes)
        );
    }
    report("restored", &restored);
    drop(restored);
    std::fs::remove_file(path).unwrap();
}
