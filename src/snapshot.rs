use crate::failpoint;
use crate::protocol::{
    stream_key_object_namespace, stream_object_namespace, validate_logical_database_size,
    CatalogCommitV1 as CatalogCommit, FrozenGenerationV1, RaftCommandV1, StreamKeyV1,
    WalIdentityV1, CATALOG_FORMAT_VERSION, MAX_CHECKPOINT_GENERATION_BYTES,
};
use crate::s3_store::S3Store;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex};

pub const SNAPSHOT_FORMAT_VERSION: u32 = CATALOG_FORMAT_VERSION;
pub const PACK_PAGES: u64 = 64;
pub const INDEX_PACKS: u64 = 1024;
const INDEX_CACHE_ENTRIES: usize = 16;
const MAX_CURRENT_BYTES: u64 = 16 * 1024;
const MAX_CATALOG_COMMIT_BYTES: u64 = 1024 * 1024;
const MAX_MANIFEST_BYTES: u64 = 32 * 1024 * 1024;
const MAX_PAGE_INDEX_BYTES: u64 = 1024 * 1024;
const MAX_PAGE_PACK_BYTES: u64 = PACK_PAGES * 65_536;
const MAX_CHECKPOINT_TAIL_BYTES: usize = MAX_CHECKPOINT_GENERATION_BYTES as usize;
const MAX_CHECKPOINT_MATERIALIZED_PAGE_BYTES: usize = MAX_CHECKPOINT_GENERATION_BYTES as usize;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ObjectRef {
    pub key: String,
    pub sha256: String,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PackRef {
    pub pack_no: u64,
    pub first_page: u64,
    pub page_count: u32,
    pub object: ObjectRef,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct PageIndex {
    format_version: u32,
    index_no: u64,
    first_pack: u64,
    packs: Vec<PackRef>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct IndexRef {
    pub index_no: u64,
    pub first_pack: u64,
    pub pack_count: u32,
    pub object: ObjectRef,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SnapshotManifest {
    pub format_version: u32,
    /// Stable database identity. Placement and shard fencing are deliberately
    /// excluded so an online move does not make an old base unreadable.
    pub stream: StreamIdentity,
    pub source_storage_shard_id: u64,
    pub source_shard_incarnation: u64,
    pub source_placement_epoch: u64,
    /// WAL generation whose committed pages were captured.
    pub checkpoint_generation: u64,
    /// A restore or successful seal starts this fresh WAL generation.
    pub restore_generation: u64,
    pub writer_epoch: u64,
    pub head_lsn: u64,
    pub head_commit_digest: String,
    pub page_size: u32,
    pub logical_page_count: u32,
    pub indexes: Vec<IndexRef>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StreamIdentity {
    pub tenant_id: String,
    pub db_id: String,
    pub timeline_id: String,
}

impl From<&WalIdentityV1> for StreamIdentity {
    fn from(identity: &WalIdentityV1) -> Self {
        Self {
            tenant_id: identity.tenant_id.clone(),
            db_id: identity.db_id.clone(),
            timeline_id: identity.timeline_id.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Current {
    format_version: u32,
    revision: u64,
    commit_key: String,
    commit_sha256: String,
}

type ResolvedCommit = (u64, String, Vec<u8>, CatalogCommit);

struct RemoteSnapshotInner {
    store: S3Store,
    manifest: SnapshotManifest,
    manifest_digest: [u8; 32],
    indexes: Mutex<VecDeque<(u64, Arc<PageIndex>)>>,
}

/// Immutable S3 base image. Page data is fetched by verified pack and never
/// materialized as a complete local SQLite file.
#[derive(Clone)]
pub struct RemoteSnapshot {
    inner: Arc<RemoteSnapshotInner>,
}

impl fmt::Debug for RemoteSnapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RemoteSnapshot")
            .field("head_lsn", &self.inner.manifest.head_lsn)
            .field("page_size", &self.inner.manifest.page_size)
            .field(
                "logical_page_count",
                &self.inner.manifest.logical_page_count,
            )
            .field("manifest_digest", &hex::encode(self.inner.manifest_digest))
            .finish()
    }
}

impl RemoteSnapshot {
    pub fn manifest(&self) -> &SnapshotManifest {
        &self.inner.manifest
    }

    pub fn manifest_digest(&self) -> [u8; 32] {
        self.inner.manifest_digest
    }

    pub fn logical_size(&self) -> u64 {
        u64::from(self.inner.manifest.page_size)
            .saturating_mul(u64::from(self.inner.manifest.logical_page_count))
    }

    fn index_ref(&self, index_no: u64) -> Result<&IndexRef, String> {
        self.inner
            .manifest
            .indexes
            .binary_search_by_key(&index_no, |entry| entry.index_no)
            .ok()
            .map(|position| &self.inner.manifest.indexes[position])
            .ok_or_else(|| format!("snapshot has no page index {index_no}"))
    }

    fn load_index(&self, index_no: u64) -> Result<Arc<PageIndex>, String> {
        {
            let mut cache = self
                .inner
                .indexes
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(position) = cache.iter().position(|(cached, _)| *cached == index_no) {
                let (_, index) = cache.remove(position).unwrap();
                cache.push_back((index_no, index.clone()));
                return Ok(index);
            }
        }
        let reference = self.index_ref(index_no)?;
        let bytes = self.inner.store.read_exact(
            &reference.object.key,
            reference.object.size,
            MAX_PAGE_INDEX_BYTES,
        )?;
        verify_object("page index", &bytes, &reference.object)?;
        let index: PageIndex =
            decode_canonical_json(&bytes, &format!("page index {}", reference.object.key))?;
        validate_index(&index, reference, &self.inner.manifest)?;
        let index = Arc::new(index);
        let mut cache = self
            .inner
            .indexes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if cache.len() == INDEX_CACHE_ENTRIES {
            cache.pop_front();
        }
        cache.push_back((index_no, index.clone()));
        Ok(index)
    }

    pub fn pack_ref(&self, pack_no: u64) -> Result<PackRef, String> {
        let index_no = pack_no / INDEX_PACKS;
        let index = self.load_index(index_no)?;
        index
            .packs
            .binary_search_by_key(&pack_no, |entry| entry.pack_no)
            .ok()
            .map(|position| index.packs[position].clone())
            .ok_or_else(|| format!("snapshot has no page pack {pack_no}"))
    }

    pub fn read_pack(&self, pack: &PackRef) -> Result<Vec<u8>, String> {
        let bytes =
            self.inner
                .store
                .read_exact(&pack.object.key, pack.object.size, MAX_PAGE_PACK_BYTES)?;
        verify_object("page pack", &bytes, &pack.object)?;
        let expected = u64::from(pack.page_count)
            .checked_mul(u64::from(self.inner.manifest.page_size))
            .ok_or_else(|| "page pack size overflow".to_string())?;
        if bytes.len() as u64 != expected {
            return Err(format!(
                "page pack {} has {} bytes, expected {expected}",
                pack.pack_no,
                bytes.len()
            ));
        }
        Ok(bytes)
    }

    pub fn read_page(&self, page_no: u64) -> Result<Vec<u8>, String> {
        if page_no == 0 || page_no > u64::from(self.inner.manifest.logical_page_count) {
            return Err(format!("page {page_no} is outside the snapshot"));
        }
        let pack_no = (page_no - 1) / PACK_PAGES;
        let pack = self.pack_ref(pack_no)?;
        let bytes = self.read_pack(&pack)?;
        let in_pack = page_no
            .checked_sub(pack.first_page)
            .ok_or_else(|| "page pack underflow".to_string())?;
        if in_pack >= u64::from(pack.page_count) {
            return Err("page pack does not cover requested page".to_string());
        }
        let page_size = self.inner.manifest.page_size as usize;
        let start = usize::try_from(in_pack)
            .ok()
            .and_then(|index| index.checked_mul(page_size))
            .ok_or_else(|| "page offset overflow".to_string())?;
        Ok(bytes[start..start + page_size].to_vec())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PageAtLsn {
    Found(Vec<u8>),
    NotInTail,
}

pub trait CheckpointReader: Send + Sync {
    /// Iterate the committed tail in ascending, contiguous LSN order without
    /// collecting it in memory. Implementations must pin the declared head.
    fn for_each_record(
        &self,
        visitor: &mut dyn FnMut(&[u8]) -> Result<(), String>,
    ) -> Result<(), String>;
}

pub struct CheckpointSource<'a> {
    pub identity: WalIdentityV1,
    /// Immutable Region descriptor captured by FreezeGeneration. The active
    /// generation may continue advancing while this source is archived; all
    /// duplicated fields below must remain an exact projection of `frozen`.
    pub frozen: FrozenGenerationV1,
    pub checkpoint_generation: u64,
    pub writer_epoch: u64,
    pub base_lsn: u64,
    pub base_manifest_digest: [u8; 32],
    pub head_lsn: u64,
    pub head_commit_digest: [u8; 32],
    pub page_size: u32,
    pub logical_page_count: u32,
    pub base: Option<RemoteSnapshot>,
    pub reader: &'a dyn CheckpointReader,
}

impl fmt::Debug for CheckpointSource<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CheckpointSource")
            .field("identity", &self.identity)
            .field("frozen", &self.frozen)
            .field("checkpoint_generation", &self.checkpoint_generation)
            .field("writer_epoch", &self.writer_epoch)
            .field("base_lsn", &self.base_lsn)
            .field("head_lsn", &self.head_lsn)
            .field("page_size", &self.page_size)
            .field("logical_page_count", &self.logical_page_count)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone)]
pub struct PublishResult {
    pub revision: u64,
    pub decision_id: [u8; 32],
    pub archived_lsn: u64,
    pub checkpoint_generation: u64,
    pub manifest_digest: [u8; 32],
    pub published: bool,
    pub snapshot: RemoteSnapshot,
}

pub struct PreparedCheckpoint {
    pub revision: u64,
    pub decision_id: [u8; 32],
    pub head_lsn: u64,
    pub head_commit_digest: [u8; 32],
    pub checkpoint_generation: u64,
    pub manifest_digest: [u8; 32],
    pub catalog_commit_bytes: Vec<u8>,
    store: S3Store,
    namespace: String,
    commit_key: String,
    newly_published: bool,
    snapshot: RemoteSnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmptyBaseMetadata {
    pub revision: u64,
    pub decision_id: [u8; 32],
    pub manifest_digest: [u8; 32],
    pub catalog_commit_bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedCatalogMetadata {
    pub revision: u64,
    /// SHA-256 of the exact serialized catalog commit selected for restore.
    pub decision_id: [u8; 32],
    /// SHA-256 of the previous exact catalog commit, or zero for revision 1.
    pub previous_catalog_commit_sha: [u8; 32],
    pub catalog_commit_bytes: Vec<u8>,
}

struct CanonicalEmptyBase {
    pack_object: ObjectRef,
    index_bytes: Vec<u8>,
    index_object: ObjectRef,
    manifest: SnapshotManifest,
    manifest_bytes: Vec<u8>,
    manifest_digest: [u8; 32],
    commit_bytes: Vec<u8>,
    decision_id: [u8; 32],
}

fn canonical_empty_base_manifest(
    identity: &WalIdentityV1,
    page: &[u8],
) -> Result<CanonicalEmptyBase, String> {
    identity.validate()?;
    if page.len() != 4096 || !page.starts_with(b"SQLite format 3\0") {
        return Err("empty base must be one valid 4096-byte SQLite page".to_string());
    }
    let namespace = namespace(identity);
    let pack_object = object_ref(
        format!("{namespace}/objects/packs/{}", sha256_hex(page)),
        page,
    );
    let index = PageIndex {
        format_version: SNAPSHOT_FORMAT_VERSION,
        index_no: 0,
        first_pack: 0,
        packs: vec![PackRef {
            pack_no: 0,
            first_page: 1,
            page_count: 1,
            object: pack_object.clone(),
        }],
    };
    let index_bytes = json_bytes(&index)?;
    let index_object = object_ref(
        format!("{namespace}/indexes/{}.json", sha256_hex(&index_bytes)),
        &index_bytes,
    );
    let manifest = SnapshotManifest {
        format_version: SNAPSHOT_FORMAT_VERSION,
        stream: StreamIdentity::from(identity),
        source_storage_shard_id: identity.storage_shard_id,
        source_shard_incarnation: identity.shard_incarnation,
        source_placement_epoch: identity.placement_epoch,
        checkpoint_generation: 0,
        restore_generation: 1,
        writer_epoch: 1,
        head_lsn: 0,
        head_commit_digest: hex::encode([0_u8; 32]),
        page_size: 4096,
        logical_page_count: 1,
        indexes: vec![IndexRef {
            index_no: 0,
            first_pack: 0,
            pack_count: 1,
            object: index_object.clone(),
        }],
    };
    validate_manifest(&manifest, identity)?;
    let manifest_bytes = json_bytes(&manifest)?;
    let manifest_digest = Sha256::digest(&manifest_bytes).into();
    let commit = CatalogCommit {
        format_version: SNAPSHOT_FORMAT_VERSION,
        revision: 1,
        previous_revision: None,
        previous_commit_key: None,
        previous_commit_sha256: None,
        manifest_key: format!(
            "{namespace}/manifests/{}.json",
            hex::encode(manifest_digest)
        ),
        manifest_sha256: hex::encode(manifest_digest),
        archived_lsn: 0,
        archived_commit_digest: hex::encode([0_u8; 32]),
    };
    let commit_bytes = json_bytes(&commit)?;
    let decision_id = Sha256::digest(&commit_bytes).into();
    Ok(CanonicalEmptyBase {
        pack_object,
        index_bytes,
        index_object,
        manifest,
        manifest_bytes,
        manifest_digest,
        commit_bytes,
        decision_id,
    })
}

/// Compute the exact immutable manifest digest used by `ensure_empty_base`
/// without opening an object store or performing I/O.
pub fn canonical_empty_base_manifest_digest(
    identity: &WalIdentityV1,
    page: &[u8],
) -> Result<[u8; 32], String> {
    Ok(canonical_empty_base_manifest(identity, page)?.manifest_digest)
}

pub fn canonical_empty_base_metadata(
    identity: &WalIdentityV1,
    page: &[u8],
) -> Result<EmptyBaseMetadata, String> {
    let canonical = canonical_empty_base_manifest(identity, page)?;
    Ok(EmptyBaseMetadata {
        revision: 1,
        decision_id: canonical.decision_id,
        manifest_digest: canonical.manifest_digest,
        catalog_commit_bytes: canonical.commit_bytes,
    })
}

/// Create or open the explicit immutable LSN-0 base for a new database. The
/// caller must replicate the returned manifest digest into Region metadata
/// before accepting the first transaction.
pub fn ensure_empty_base(
    identity: &WalIdentityV1,
    page: &[u8],
) -> Result<(EmptyBaseMetadata, RemoteSnapshot), String> {
    let canonical = canonical_empty_base_manifest(identity, page)?;
    let store = S3Store::from_env()?;
    let namespace = namespace(identity);
    if let Some((revision, _, commit_bytes, commit)) =
        resolve_latest_commit_optional(&store, &namespace)?
    {
        if revision != 1 {
            return Err("remote EmptyBase catalog revision is not r1".to_string());
        }
        if commit.archived_lsn != 0 || commit.archived_commit_digest != hex::encode([0_u8; 32]) {
            return Err(
                "remote database already contains data; use explicit restore instead".to_string(),
            );
        }
        let digest = parse_sha256(&commit.manifest_sha256, "empty manifest")?;
        if digest != canonical.manifest_digest {
            return Err("remote LSN-0 base is not the canonical EmptyBase manifest".to_string());
        }
        let snapshot = load_by_digest_with_store(store, &namespace, identity, digest)?;
        if snapshot.manifest().head_lsn != 0
            || snapshot.manifest().logical_page_count != 1
            || snapshot.read_page(1)? != page
        {
            return Err("remote LSN-0 base conflicts with the canonical empty DB".to_string());
        }
        let decision_id = Sha256::digest(&commit_bytes).into();
        if decision_id != canonical.decision_id {
            return Err("remote EmptyBase catalog decision is not canonical".to_string());
        }
        return Ok((
            EmptyBaseMetadata {
                revision,
                decision_id,
                manifest_digest: digest,
                catalog_commit_bytes: commit_bytes,
            },
            snapshot,
        ));
    }

    store.put_immutable(&canonical.pack_object.key, page, "application/octet-stream")?;
    store.put_immutable(
        &canonical.index_object.key,
        &canonical.index_bytes,
        "application/json",
    )?;
    let manifest_key = format!(
        "{namespace}/manifests/{}.json",
        hex::encode(canonical.manifest_digest)
    );
    store.put_immutable(&manifest_key, &canonical.manifest_bytes, "application/json")?;
    let commit_key = commit_key(&namespace, 1);
    store.put_immutable(&commit_key, &canonical.commit_bytes, "application/json")?;
    failpoint::crash("empty-base-after-commit");
    write_current(&store, &namespace, 1, &commit_key, &canonical.commit_bytes)?;
    failpoint::crash("empty-base-after-current");
    Ok((
        EmptyBaseMetadata {
            revision: 1,
            decision_id: canonical.decision_id,
            manifest_digest: canonical.manifest_digest,
            catalog_commit_bytes: canonical.commit_bytes.clone(),
        },
        RemoteSnapshot {
            inner: Arc::new(RemoteSnapshotInner {
                store,
                manifest: canonical.manifest,
                manifest_digest: canonical.manifest_digest,
                indexes: Mutex::new(VecDeque::new()),
            }),
        },
    ))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublicationDecision {
    Existing {
        revision: u64,
    },
    Publish {
        revision: u64,
        previous_revision: Option<u64>,
    },
}

pub fn prepare_next_checkpoint(
    source: &CheckpointSource<'_>,
) -> Result<PreparedCheckpoint, String> {
    validate_source(source)?;
    let store = S3Store::from_env()?;
    let namespace = namespace(&source.identity);
    let latest = resolve_latest_commit_optional(&store, &namespace)?;
    let latest_checkpoint = latest
        .as_ref()
        .map(|(revision, _, _, commit)| {
            Ok::<_, String>((
                *revision,
                commit.archived_lsn,
                parse_sha256(&commit.archived_commit_digest, "archived commit")?,
            ))
        })
        .transpose()?;
    match publication_decision(
        latest_checkpoint,
        source.head_lsn,
        source.head_commit_digest,
    )? {
        PublicationDecision::Existing { revision } => {
            let (_, commit_key, commit_bytes, commit) =
                latest.ok_or("missing existing catalog commit")?;
            let digest = parse_sha256(&commit.manifest_sha256, "manifest")?;
            let snapshot =
                load_by_digest_with_store(store.clone(), &namespace, &source.identity, digest)?;
            if snapshot.manifest().head_lsn != source.head_lsn
                || parse_sha256(
                    &snapshot.manifest().head_commit_digest,
                    "existing manifest commit",
                )? != source.head_commit_digest
                || snapshot.manifest().stream != StreamIdentity::from(&source.identity)
                || snapshot.manifest().page_size != source.page_size
                || snapshot.manifest().logical_page_count != source.logical_page_count
                || (source.base_lsn < source.head_lsn
                    && snapshot.manifest().checkpoint_generation != source.checkpoint_generation)
            {
                return Err("existing checkpoint does not match the pinned Region head".to_string());
            }
            let decision_id = Sha256::digest(&commit_bytes).into();
            Ok(PreparedCheckpoint {
                revision,
                decision_id,
                head_lsn: source.head_lsn,
                head_commit_digest: source.head_commit_digest,
                checkpoint_generation: snapshot.manifest().checkpoint_generation,
                manifest_digest: digest,
                catalog_commit_bytes: commit_bytes,
                store,
                namespace,
                commit_key,
                newly_published: false,
                snapshot,
            })
        }
        PublicationDecision::Publish {
            revision,
            previous_revision,
        } => prepare_checkpoint(&store, &namespace, source, revision, previous_revision),
    }
}

fn prepare_checkpoint(
    store: &S3Store,
    namespace: &str,
    source: &CheckpointSource<'_>,
    revision: u64,
    previous_revision: Option<u64>,
) -> Result<PreparedCheckpoint, String> {
    if revision == 0
        || (revision == 1 && previous_revision.is_some())
        || (revision > 1 && previous_revision != Some(revision - 1))
    {
        return Err("catalog revisions must form a contiguous rN -> rN+1 chain".to_string());
    }
    // Materialize the bounded WAL tail once. Calling Region ReadPages once per
    // pack would decode the same tail O(number_of_packs) times.
    let tail = materialize_checkpoint_tail(source)?;
    let total_packs = u64::from(source.logical_page_count).div_ceil(PACK_PAGES);
    let total_indexes = total_packs.div_ceil(INDEX_PACKS);
    let mut indexes = Vec::with_capacity(total_indexes as usize);
    for index_no in 0..total_indexes {
        let first_pack = index_no * INDEX_PACKS;
        let pack_count = (total_packs - first_pack).min(INDEX_PACKS);
        let has_dirty = tail
            .dirty_packs
            .range(first_pack..first_pack.saturating_add(pack_count))
            .next()
            .is_some();
        let base_ref = source
            .base
            .as_ref()
            .and_then(|base| base.inner.manifest.indexes.get(index_no as usize))
            .filter(|entry| {
                entry.index_no == index_no && u64::from(entry.pack_count) == pack_count
            });
        if let (false, Some(base_ref)) = (has_dirty, base_ref) {
            indexes.push(base_ref.clone());
            continue;
        }

        let base_index = source
            .base
            .as_ref()
            .and_then(|base| base.load_index(index_no).ok());
        let mut packs = Vec::with_capacity(pack_count as usize);
        for relative in 0..pack_count {
            let pack_no = first_pack + relative;
            let pack_first_page = pack_no * PACK_PAGES + 1;
            let page_count =
                (u64::from(source.logical_page_count) - pack_first_page + 1).min(PACK_PAGES) as u32;
            let dirty_pack = tail.dirty_packs.contains(&pack_no);
            let existing = base_index
                .as_ref()
                .and_then(|index| index.packs.iter().find(|entry| entry.pack_no == pack_no));
            if !dirty_pack && existing.is_some_and(|entry| entry.page_count == page_count) {
                packs.push(existing.unwrap().clone());
                continue;
            }

            let page_size = source.page_size as usize;
            let mut bytes;
            let existing_pages;
            if let (Some(base), Some(existing)) = (&source.base, existing) {
                bytes = base.read_pack(existing)?;
                existing_pages = existing.page_count;
                bytes.resize(page_count as usize * page_size, 0);
            } else {
                bytes = vec![0; page_count as usize * page_size];
                existing_pages = 0;
            }
            let page_nos = (0..page_count)
                .map(|index| {
                    u32::try_from(pack_first_page + u64::from(index))
                        .map_err(|_| "SQLite page number does not fit in u32".to_string())
                })
                .collect::<Result<Vec<_>, _>>()?;
            let lookups = page_nos
                .iter()
                .map(|page_no| tail.page_at(*page_no))
                .collect::<Result<Vec<_>, _>>()?;
            if lookups.len() != page_nos.len() {
                return Err("checkpoint page batch returned the wrong length".to_string());
            }
            for (index, lookup) in lookups.into_iter().enumerate() {
                let page_no = u64::from(page_nos[index]);
                let range = index * page_size..(index + 1) * page_size;
                match lookup {
                    PageAtLsn::Found(page) => {
                        if page.len() != page_size {
                            return Err(format!("page {page_no} has the wrong size"));
                        }
                        bytes[range].copy_from_slice(&page);
                    }
                    PageAtLsn::NotInTail if index < existing_pages as usize => {}
                    PageAtLsn::NotInTail => {
                        return Err(format!(
                            "checkpoint is missing new page {page_no} from the WAL tail"
                        ));
                    }
                }
            }
            let object = object_ref(
                format!("{namespace}/objects/packs/{}", sha256_hex(&bytes)),
                &bytes,
            );
            store.put_immutable(&object.key, &bytes, "application/octet-stream")?;
            packs.push(PackRef {
                pack_no,
                first_page: pack_first_page,
                page_count,
                object,
            });
        }
        let index = PageIndex {
            format_version: SNAPSHOT_FORMAT_VERSION,
            index_no,
            first_pack,
            packs,
        };
        let bytes = json_bytes(&index)?;
        let object = object_ref(
            format!("{namespace}/indexes/{}.json", sha256_hex(&bytes)),
            &bytes,
        );
        store.put_immutable(&object.key, &bytes, "application/json")?;
        indexes.push(IndexRef {
            index_no,
            first_pack,
            pack_count: pack_count as u32,
            object,
        });
    }
    failpoint::crash("archive-after-objects");

    let manifest = SnapshotManifest {
        format_version: SNAPSHOT_FORMAT_VERSION,
        stream: StreamIdentity::from(&source.identity),
        source_storage_shard_id: source.identity.storage_shard_id,
        source_shard_incarnation: source.identity.shard_incarnation,
        source_placement_epoch: source.identity.placement_epoch,
        checkpoint_generation: source.checkpoint_generation,
        restore_generation: source
            .checkpoint_generation
            .checked_add(1)
            .ok_or_else(|| "WAL generation overflow".to_string())?,
        writer_epoch: source.writer_epoch,
        head_lsn: source.head_lsn,
        head_commit_digest: hex::encode(source.head_commit_digest),
        page_size: source.page_size,
        logical_page_count: source.logical_page_count,
        indexes,
    };
    validate_manifest(&manifest, &source.identity)?;
    let manifest_bytes = json_bytes(&manifest)?;
    let manifest_digest: [u8; 32] = Sha256::digest(&manifest_bytes).into();
    let manifest_key = format!(
        "{namespace}/manifests/{}.json",
        hex::encode(manifest_digest)
    );
    store.put_immutable(&manifest_key, &manifest_bytes, "application/json")?;
    failpoint::crash("archive-after-manifest");

    let (previous_commit_key, previous_commit_sha256) = match previous_revision {
        Some(previous) => {
            let key = commit_key(namespace, previous);
            let bytes = store.read_bounded(&key, MAX_CATALOG_COMMIT_BYTES)?;
            let commit = parse_catalog_commit(&key, &bytes)?;
            validate_catalog_commit(namespace, previous, &key, &bytes, &commit)?;
            (Some(key), Some(sha256_hex(&bytes)))
        }
        None => (None, None),
    };
    failpoint::crash("archive-after-delta");
    let commit = CatalogCommit {
        format_version: SNAPSHOT_FORMAT_VERSION,
        revision,
        previous_revision,
        previous_commit_key,
        previous_commit_sha256,
        manifest_key: manifest_key.clone(),
        manifest_sha256: hex::encode(manifest_digest),
        archived_lsn: source.head_lsn,
        archived_commit_digest: hex::encode(source.head_commit_digest),
    };
    let commit_bytes = json_bytes(&commit)?;
    let commit_key = commit_key(namespace, revision);
    let decision_id = Sha256::digest(&commit_bytes).into();
    let snapshot = RemoteSnapshot {
        inner: Arc::new(RemoteSnapshotInner {
            store: store.clone(),
            manifest,
            manifest_digest,
            indexes: Mutex::new(VecDeque::new()),
        }),
    };
    Ok(PreparedCheckpoint {
        revision,
        decision_id,
        head_lsn: source.head_lsn,
        head_commit_digest: source.head_commit_digest,
        checkpoint_generation: source.checkpoint_generation,
        manifest_digest,
        catalog_commit_bytes: commit_bytes,
        store: store.clone(),
        namespace: namespace.to_string(),
        commit_key,
        newly_published: true,
        snapshot,
    })
}

/// Publish the exact catalog decision that was durably accepted by Region
/// Raft. Immutable pack/index/manifest objects may already exist, but neither
/// the catalog commit nor CURRENT is made visible before this call.
pub fn publish_prepared_checkpoint(prepared: PreparedCheckpoint) -> Result<PublishResult, String> {
    let observed_decision: [u8; 32] = Sha256::digest(&prepared.catalog_commit_bytes).into();
    if observed_decision != prepared.decision_id {
        return Err("prepared catalog decision digest changed".to_string());
    }
    prepared.store.put_immutable(
        &prepared.commit_key,
        &prepared.catalog_commit_bytes,
        "application/json",
    )?;
    failpoint::crash("archive-after-commit");
    write_current(
        &prepared.store,
        &prepared.namespace,
        prepared.revision,
        &prepared.commit_key,
        &prepared.catalog_commit_bytes,
    )?;
    failpoint::crash("archive-after-current");
    Ok(PublishResult {
        revision: prepared.revision,
        decision_id: prepared.decision_id,
        archived_lsn: prepared.head_lsn,
        checkpoint_generation: prepared.checkpoint_generation,
        manifest_digest: prepared.manifest_digest,
        published: prepared.newly_published,
        snapshot: prepared.snapshot,
    })
}

pub fn load_by_digest(
    identity: &WalIdentityV1,
    digest: [u8; 32],
) -> Result<RemoteSnapshot, String> {
    load_by_digest_with_store(S3Store::from_env()?, &namespace(identity), identity, digest)
}

fn load_by_digest_with_store(
    store: S3Store,
    namespace: &str,
    identity: &WalIdentityV1,
    digest: [u8; 32],
) -> Result<RemoteSnapshot, String> {
    if digest == [0; 32] {
        return Err("snapshot manifest digest must be non-zero".to_string());
    }
    let key = format!("{namespace}/manifests/{}.json", hex::encode(digest));
    let bytes = store.read_bounded(&key, MAX_MANIFEST_BYTES)?;
    if Sha256::digest(&bytes).as_slice() != digest {
        return Err(format!("snapshot manifest digest mismatch at {key}"));
    }
    let manifest: SnapshotManifest =
        decode_canonical_json(&bytes, &format!("snapshot manifest {key}"))?;
    validate_manifest(&manifest, identity)?;
    Ok(RemoteSnapshot {
        inner: Arc::new(RemoteSnapshotInner {
            store,
            manifest,
            manifest_digest: digest,
            indexes: Mutex::new(VecDeque::new()),
        }),
    })
}

pub fn resolve_latest_snapshot(
    identity: &WalIdentityV1,
) -> Result<(u64, ResolvedCatalogMetadata, RemoteSnapshot), String> {
    let store = S3Store::from_env()?;
    let namespace = namespace(identity);
    let hint_revision = store
        .read_optional_bounded(&current_key(&namespace), MAX_CURRENT_BYTES)
        .ok()
        .flatten()
        .and_then(|bytes| parse_current(&bytes).ok())
        .map(|current| current.revision)
        .unwrap_or(0);
    let (revision, _, commit_bytes, commit) =
        resolve_latest_commit_optional(&store, &namespace)?
            .ok_or_else(|| "database has no remote snapshot".to_string())?;
    let digest = parse_sha256(&commit.manifest_sha256, "manifest")?;
    let snapshot = load_by_digest_with_store(store, &namespace, identity, digest)?;
    if snapshot.inner.manifest.head_lsn != commit.archived_lsn
        || snapshot.inner.manifest.head_commit_digest != commit.archived_commit_digest
    {
        return Err("snapshot manifest and catalog commit disagree".to_string());
    }
    let previous_catalog_commit_sha = match commit.previous_commit_sha256.as_deref() {
        Some(value) => parse_sha256(value, "previous catalog commit")?,
        None if revision == 1 => [0; 32],
        None => return Err("catalog commit is missing its predecessor digest".to_string()),
    };
    Ok((
        hint_revision,
        ResolvedCatalogMetadata {
            revision,
            decision_id: Sha256::digest(&commit_bytes).into(),
            previous_catalog_commit_sha,
            catalog_commit_bytes: commit_bytes,
        },
        snapshot,
    ))
}

pub fn set_current(identity: &WalIdentityV1, revision: u64) -> Result<(), String> {
    if revision == 0 {
        return Err("catalog revision must be positive".to_string());
    }
    let store = S3Store::from_env()?;
    let namespace = namespace(identity);
    let key = commit_key(&namespace, revision);
    let bytes = store.read_bounded(&key, MAX_CATALOG_COMMIT_BYTES)?;
    let commit = parse_catalog_commit(&key, &bytes)?;
    validate_catalog_commit(&namespace, revision, &key, &bytes, &commit)?;
    write_current(&store, &namespace, revision, &key, &bytes)
}

#[derive(Debug)]
struct MaterializedTailPage {
    lsn: u64,
    bytes: Vec<u8>,
}

#[derive(Debug, Default)]
struct MaterializedCheckpointTail {
    dirty_packs: BTreeSet<u64>,
    pages: BTreeMap<u32, MaterializedTailPage>,
    /// Sorted by page count. Each LSN is the prefix maximum for all fences up
    /// to that page count, so resolving one page is O(log record count).
    size_fences: Vec<(u32, u64)>,
}

impl MaterializedCheckpointTail {
    fn page_at(&self, page_no: u32) -> Result<PageAtLsn, String> {
        let page = self.pages.get(&page_no);
        let fence_end = self
            .size_fences
            .partition_point(|(page_count, _)| *page_count < page_no);
        let last_truncation = fence_end
            .checked_sub(1)
            .map(|index| self.size_fences[index].1);
        if last_truncation
            .is_some_and(|truncation_lsn| page.is_none_or(|page| truncation_lsn >= page.lsn))
        {
            return Err(format!(
                "page {page_no} was truncated and not rewritten before checkpoint"
            ));
        }
        Ok(page.map_or(PageAtLsn::NotInTail, |page| {
            PageAtLsn::Found(page.bytes.clone())
        }))
    }
}

fn materialize_checkpoint_tail(
    source: &CheckpointSource<'_>,
) -> Result<MaterializedCheckpointTail, String> {
    let mut expected_lsn = source.base_lsn.saturating_add(1);
    let mut tail = MaterializedCheckpointTail::default();
    let mut scanned_tail_bytes = 0u64;
    let mut materialized_page_bytes = 0usize;
    let mut size_fences = BTreeMap::<u32, u64>::new();
    let mut final_page_count = source
        .base
        .as_ref()
        .map(|base| base.manifest().logical_page_count)
        .unwrap_or(0);
    let mut final_digest = source
        .base
        .as_ref()
        .map(|base| parse_sha256(&base.manifest().head_commit_digest, "base commit"))
        .transpose()?
        .unwrap_or([0; 32]);
    let mut visitor = |encoded: &[u8]| -> Result<(), String> {
        scanned_tail_bytes = scanned_tail_bytes
            .checked_add(
                u64::try_from(encoded.len())
                    .map_err(|_| "checkpoint WAL command size overflow".to_string())?,
            )
            .ok_or_else(|| "checkpoint WAL tail size overflow".to_string())?;
        if scanned_tail_bytes > MAX_CHECKPOINT_TAIL_BYTES as u64 {
            return Err(format!(
                "checkpoint WAL tail exceeds the {} byte scan limit",
                MAX_CHECKPOINT_TAIL_BYTES
            ));
        }
        let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(encoded)?;
        let record = *record;
        if record.identity != source.identity
            || record.writer_epoch != source.writer_epoch
            || record.wal_generation != source.checkpoint_generation
            || record.previous_lsn != expected_lsn.saturating_sub(1)
            || record.commit_lsn != expected_lsn
            || record.page_size != source.page_size
        {
            return Err(
                "checkpoint WAL tail is not contiguous or belongs to another fenced stream".into(),
            );
        }
        let record_digest = record.digest()?;
        let record_lsn = record.commit_lsn;
        let record_page_count = record.db_size_after_commit;
        for frame in record.frames {
            tail.dirty_packs
                .insert((u64::from(frame.page_no) - 1) / PACK_PAGES);
            if !tail.pages.contains_key(&frame.page_no) {
                materialized_page_bytes = materialized_page_bytes
                    .checked_add(frame.page_bytes.len())
                    .ok_or_else(|| "checkpoint page materialization size overflow".to_string())?;
                if materialized_page_bytes > MAX_CHECKPOINT_MATERIALIZED_PAGE_BYTES {
                    return Err(format!(
                        "checkpoint WAL pages exceed the {} byte materialization limit",
                        MAX_CHECKPOINT_MATERIALIZED_PAGE_BYTES
                    ));
                }
            }
            tail.pages.insert(
                frame.page_no,
                MaterializedTailPage {
                    lsn: record_lsn,
                    bytes: frame.page_bytes,
                },
            );
        }
        if record_page_count != final_page_count {
            let low = record_page_count.min(final_page_count);
            let high = record_page_count.max(final_page_count);
            if high > 0 {
                let first = low.saturating_sub(1) as u64 / PACK_PAGES;
                let last = u64::from(high - 1) / PACK_PAGES;
                tail.dirty_packs.extend(first..=last);
            }
        }
        final_page_count = record_page_count;
        final_digest = record_digest;
        size_fences
            .entry(record_page_count)
            .and_modify(|lsn| *lsn = (*lsn).max(record_lsn))
            .or_insert(record_lsn);
        expected_lsn = expected_lsn.saturating_add(1);
        Ok(())
    };
    source.reader.for_each_record(&mut visitor)?;
    drop(visitor);
    if scanned_tail_bytes != source.frozen.command_bytes {
        return Err("checkpoint WAL tail byte count disagrees with frozen generation".to_string());
    }
    if expected_lsn != source.head_lsn.saturating_add(1)
        || final_page_count != source.logical_page_count
        || final_digest != source.head_commit_digest
    {
        return Err("checkpoint WAL tail does not match the declared Region head".to_string());
    }
    let mut prefix_max_lsn = 0u64;
    tail.size_fences = size_fences
        .into_iter()
        .map(|(page_count, lsn)| {
            prefix_max_lsn = prefix_max_lsn.max(lsn);
            (page_count, prefix_max_lsn)
        })
        .collect();
    let total_packs = u64::from(source.logical_page_count).div_ceil(PACK_PAGES);
    tail.dirty_packs.retain(|pack_no| *pack_no < total_packs);
    if source.base.is_none() {
        tail.dirty_packs.extend(0..total_packs);
    } else if let Some(base) = &source.base {
        let base_packs = u64::from(base.manifest().logical_page_count).div_ceil(PACK_PAGES);
        tail.dirty_packs.extend(base_packs..total_packs);
    }
    Ok(tail)
}

fn validate_source(source: &CheckpointSource<'_>) -> Result<(), String> {
    source.identity.validate()?;
    source.frozen.validate()?;
    if source.checkpoint_generation == 0
        || source.writer_epoch == 0
        || source.head_lsn == 0
        || source.head_commit_digest == [0; 32]
        || !(512..=65_536).contains(&source.page_size)
        || !source.page_size.is_power_of_two()
        || source.logical_page_count == 0
        || source.base_lsn >= source.head_lsn
    {
        return Err("invalid checkpoint source metadata".to_string());
    }
    if source.checkpoint_generation != source.frozen.wal_generation
        || source.writer_epoch != source.frozen.writer_epoch
        || source.base_lsn != source.frozen.start_lsn
        || source.head_lsn != source.frozen.end_lsn
        || source.head_commit_digest != source.frozen.end_commit_digest
        || source.page_size != source.frozen.page_size
        || source.logical_page_count != source.frozen.logical_page_count
    {
        return Err("checkpoint source disagrees with its frozen WAL generation".to_string());
    }
    validate_logical_database_size(source.page_size, source.logical_page_count)?;
    match &source.base {
        Some(base)
            if base.manifest().stream == StreamIdentity::from(&source.identity)
                && base.manifest().head_lsn == source.base_lsn
                && base.manifest().page_size == source.page_size
                && base.manifest().restore_generation == source.checkpoint_generation
                && base.manifest_digest() == source.base_manifest_digest => {}
        Some(_) => return Err("checkpoint base does not match Region base".to_string()),
        None => return Err("checkpoint is missing its remote base".to_string()),
    }
    Ok(())
}

fn stable_stream_namespace(stream: &StreamIdentity) -> String {
    stream_key_object_namespace(&StreamKeyV1 {
        tenant_id: stream.tenant_id.clone(),
        db_id: stream.db_id.clone(),
        timeline_id: stream.timeline_id.clone(),
    })
}

fn validate_content_addressed_ref(
    object: &ObjectRef,
    expected_key: String,
    expected_size: Option<u64>,
) -> Result<(), String> {
    let digest = parse_sha256(&object.sha256, "object")?;
    if object.sha256 != hex::encode(digest)
        || object.key != expected_key
        || object.size == 0
        || expected_size.is_some_and(|size| object.size != size)
    {
        return Err("malformed content-addressed object reference".to_string());
    }
    Ok(())
}

fn validate_manifest(
    manifest: &SnapshotManifest,
    expected_identity: &WalIdentityV1,
) -> Result<(), String> {
    let empty = manifest.head_lsn == 0;
    if manifest.format_version != SNAPSHOT_FORMAT_VERSION
        || manifest.stream != StreamIdentity::from(expected_identity)
        || manifest.writer_epoch == 0
        || parse_sha256(&manifest.head_commit_digest, "manifest commit").is_err()
        || !(512..=65_536).contains(&manifest.page_size)
        || !manifest.page_size.is_power_of_two()
        || manifest.logical_page_count == 0
    {
        return Err("invalid snapshot manifest metadata".to_string());
    }
    validate_logical_database_size(manifest.page_size, manifest.logical_page_count)?;
    if empty {
        if manifest.checkpoint_generation != 0
            || manifest.restore_generation != 1
            || manifest.head_commit_digest != hex::encode([0_u8; 32])
            || manifest.logical_page_count != 1
        {
            return Err("invalid LSN-0 snapshot manifest".to_string());
        }
    } else if manifest.checkpoint_generation == 0
        || manifest.restore_generation != manifest.checkpoint_generation.saturating_add(1)
        || manifest.head_commit_digest == hex::encode([0_u8; 32])
    {
        return Err("invalid non-empty snapshot generation or digest".to_string());
    }
    let namespace = namespace(expected_identity);
    let expected_indexes = u64::from(manifest.logical_page_count)
        .div_ceil(PACK_PAGES)
        .div_ceil(INDEX_PACKS);
    if manifest.indexes.len() as u64 != expected_indexes {
        return Err("snapshot manifest page-index count mismatch".to_string());
    }
    let total_packs = u64::from(manifest.logical_page_count).div_ceil(PACK_PAGES);
    for (position, index) in manifest.indexes.iter().enumerate() {
        let expected_first_pack = position as u64 * INDEX_PACKS;
        let expected_pack_count = (total_packs - expected_first_pack).min(INDEX_PACKS) as u32;
        if index.index_no != position as u64
            || index.first_pack != expected_first_pack
            || index.pack_count != expected_pack_count
        {
            return Err("snapshot manifest has a malformed page-index reference".to_string());
        }
        validate_content_addressed_ref(
            &index.object,
            format!("{namespace}/indexes/{}.json", index.object.sha256),
            None,
        )?;
    }
    Ok(())
}

fn validate_index(
    index: &PageIndex,
    reference: &IndexRef,
    manifest: &SnapshotManifest,
) -> Result<(), String> {
    if index.format_version != SNAPSHOT_FORMAT_VERSION
        || index.index_no != reference.index_no
        || index.first_pack != reference.first_pack
        || index.packs.len() != reference.pack_count as usize
    {
        return Err("page index metadata mismatch".to_string());
    }
    let namespace = stable_stream_namespace(&manifest.stream);
    for (position, pack) in index.packs.iter().enumerate() {
        let expected_pack = reference.first_pack + position as u64;
        let expected_first_page = expected_pack * PACK_PAGES + 1;
        let expected_page_count = (u64::from(manifest.logical_page_count) - expected_first_page + 1)
            .min(PACK_PAGES) as u32;
        if pack.pack_no != expected_pack
            || pack.first_page != expected_first_page
            || pack.page_count != expected_page_count
        {
            return Err("page index has a malformed pack reference".to_string());
        }
        let expected_size = u64::from(expected_page_count)
            .checked_mul(u64::from(manifest.page_size))
            .ok_or_else(|| "page pack size overflow".to_string())?;
        validate_content_addressed_ref(
            &pack.object,
            format!("{namespace}/objects/packs/{}", pack.object.sha256),
            Some(expected_size),
        )?;
    }
    Ok(())
}

fn publication_decision(
    latest: Option<(u64, u64, [u8; 32])>,
    head_lsn: u64,
    head_digest: [u8; 32],
) -> Result<PublicationDecision, String> {
    match latest {
        Some((revision, lsn, digest)) if lsn == head_lsn && digest == head_digest => {
            Ok(PublicationDecision::Existing { revision })
        }
        Some((_, lsn, _)) if lsn == head_lsn => {
            Err("remote checkpoint reuses an LSN with a different digest".to_string())
        }
        Some((_, lsn, _)) if lsn > head_lsn => {
            Err("remote checkpoint is ahead of Region head".to_string())
        }
        Some((revision, _, _)) => Ok(PublicationDecision::Publish {
            revision: revision
                .checked_add(1)
                .ok_or_else(|| "catalog revision overflow".to_string())?,
            previous_revision: Some(revision),
        }),
        None => Ok(PublicationDecision::Publish {
            revision: 1,
            previous_revision: None,
        }),
    }
}

fn parse_catalog_commit(key: &str, bytes: &[u8]) -> Result<CatalogCommit, String> {
    serde_json::from_slice(bytes).map_err(|error| format!("parse {key}: {error}"))
}

fn decode_canonical_json<T>(bytes: &[u8], name: &str) -> Result<T, String>
where
    T: DeserializeOwned + Serialize,
{
    let value: T =
        serde_json::from_slice(bytes).map_err(|error| format!("decode {name}: {error}"))?;
    if json_bytes(&value)? != bytes {
        return Err(format!("{name} is not canonical JSON"));
    }
    Ok(value)
}

fn parse_current(bytes: &[u8]) -> Result<Current, String> {
    decode_canonical_json(bytes, "CURRENT")
}

fn validate_catalog_commit(
    namespace: &str,
    revision: u64,
    key: &str,
    bytes: &[u8],
    commit: &CatalogCommit,
) -> Result<(), String> {
    let canonical = json_bytes(commit)?;
    if canonical != bytes {
        return Err(format!("catalog commit {key} is not canonical JSON"));
    }
    if revision == 0
        || key != commit_key(namespace, revision)
        || commit.format_version != SNAPSHOT_FORMAT_VERSION
        || commit.revision != revision
    {
        return Err(format!("catalog commit metadata mismatch at {key}"));
    }
    let manifest_digest = parse_sha256(&commit.manifest_sha256, "manifest")?;
    if commit.manifest_sha256 != hex::encode(manifest_digest)
        || commit.manifest_key
            != format!(
                "{namespace}/manifests/{}.json",
                hex::encode(manifest_digest)
            )
    {
        return Err(format!(
            "catalog commit manifest reference mismatch at {key}"
        ));
    }
    let archived_digest = parse_sha256(&commit.archived_commit_digest, "archived commit")?;
    if commit.archived_commit_digest != hex::encode(archived_digest) {
        return Err(format!("catalog commit digest is not canonical at {key}"));
    }
    if revision == 1 {
        if commit.previous_revision.is_some()
            || commit.previous_commit_key.is_some()
            || commit.previous_commit_sha256.is_some()
        {
            return Err("catalog root commit is invalid".to_string());
        }
    } else {
        let previous_revision = revision - 1;
        let previous_digest = commit
            .previous_commit_sha256
            .as_deref()
            .ok_or_else(|| format!("catalog commit {key} has no predecessor digest"))?;
        let parsed = parse_sha256(previous_digest, "previous catalog commit")?;
        if commit.previous_revision != Some(previous_revision)
            || commit.previous_commit_key.as_deref()
                != Some(commit_key(namespace, previous_revision).as_str())
            || previous_digest != hex::encode(parsed)
        {
            return Err(format!("catalog predecessor metadata mismatch at {key}"));
        }
    }
    Ok(())
}

fn walk_commit_chain_with<F>(
    read_optional: &mut F,
    namespace: &str,
    mut revision: u64,
    mut key: String,
    mut bytes: Vec<u8>,
    mut commit: CatalogCommit,
) -> Result<ResolvedCommit, String>
where
    F: FnMut(&str) -> Result<Option<Vec<u8>>, String>,
{
    validate_catalog_commit(namespace, revision, &key, &bytes, &commit)?;
    loop {
        let next_revision = revision
            .checked_add(1)
            .ok_or_else(|| "catalog revision overflow".to_string())?;
        let next_key = commit_key(namespace, next_revision);
        let Some(next_bytes) = read_optional(&next_key)? else {
            break;
        };
        let next = parse_catalog_commit(&next_key, &next_bytes)?;
        validate_catalog_commit(namespace, next_revision, &next_key, &next_bytes, &next)?;
        if next.previous_commit_key.as_deref() != Some(&key)
            || next.previous_commit_sha256.as_deref() != Some(&sha256_hex(&bytes))
        {
            return Err(format!(
                "catalog successor {next_key} does not match predecessor"
            ));
        }
        revision = next_revision;
        key = next_key;
        bytes = next_bytes;
        commit = next;
    }
    Ok((revision, key, bytes, commit))
}

fn validate_predecessor_chain_with<F>(
    read_optional: &mut F,
    namespace: &str,
    mut revision: u64,
    mut key: String,
    mut bytes: Vec<u8>,
    mut commit: CatalogCommit,
) -> Result<(), String>
where
    F: FnMut(&str) -> Result<Option<Vec<u8>>, String>,
{
    loop {
        validate_catalog_commit(namespace, revision, &key, &bytes, &commit)?;
        if revision == 1 {
            return Ok(());
        }
        let previous_revision = revision - 1;
        let previous_key = commit_key(namespace, previous_revision);
        let expected_digest = commit
            .previous_commit_sha256
            .as_deref()
            .ok_or_else(|| format!("catalog commit {key} has no predecessor digest"))?;
        let previous_bytes = read_optional(&previous_key)?.ok_or_else(|| {
            format!("catalog predecessor {previous_key} is missing from the immutable chain")
        })?;
        if sha256_hex(&previous_bytes) != expected_digest {
            return Err(format!(
                "catalog predecessor digest mismatch for {previous_key}"
            ));
        }
        let previous = parse_catalog_commit(&previous_key, &previous_bytes)?;
        revision = previous_revision;
        key = previous_key;
        bytes = previous_bytes;
        commit = previous;
    }
}

fn resolve_from_current_with<F>(
    read_optional: &mut F,
    namespace: &str,
    current: Current,
) -> Result<ResolvedCommit, String>
where
    F: FnMut(&str) -> Result<Option<Vec<u8>>, String>,
{
    if current.format_version != SNAPSHOT_FORMAT_VERSION
        || current.revision == 0
        || current.commit_key != commit_key(namespace, current.revision)
    {
        return Err("CURRENT metadata is invalid".to_string());
    }
    let bytes = read_optional(&current.commit_key)?
        .ok_or_else(|| format!("CURRENT target {} is missing", current.commit_key))?;
    if sha256_hex(&bytes) != current.commit_sha256 {
        return Err("CURRENT target digest mismatch".to_string());
    }
    let commit = parse_catalog_commit(&current.commit_key, &bytes)?;
    if commit.revision != current.revision {
        return Err("CURRENT and catalog commit disagree".to_string());
    }
    validate_predecessor_chain_with(
        read_optional,
        namespace,
        current.revision,
        current.commit_key.clone(),
        bytes.clone(),
        commit.clone(),
    )?;
    walk_commit_chain_with(
        read_optional,
        namespace,
        current.revision,
        current.commit_key,
        bytes,
        commit,
    )
}

fn resolve_latest_commit_optional_with<F>(
    read_optional: &mut F,
    namespace: &str,
) -> Result<Option<ResolvedCommit>, String>
where
    F: FnMut(&str) -> Result<Option<Vec<u8>>, String>,
{
    if let Some(bytes) = read_optional(&current_key(namespace))? {
        // CURRENT is an overwriteable acceleration hint, never an authority.
        // A torn, stale or externally damaged hint must not make an otherwise
        // intact immutable catalog unrecoverable. The deterministic r1 chain
        // below remains the fail-closed authority and will surface corruption
        // in immutable commits themselves.
        if let Ok(current) = parse_current(&bytes) {
            if let Ok(resolved) = resolve_from_current_with(read_optional, namespace, current) {
                return Ok(Some(resolved));
            }
        }
    }
    let root_key = commit_key(namespace, 1);
    let Some(bytes) = read_optional(&root_key)? else {
        return Ok(None);
    };
    let root = parse_catalog_commit(&root_key, &bytes)?;
    walk_commit_chain_with(read_optional, namespace, 1, root_key, bytes, root).map(Some)
}

fn resolve_latest_commit_optional(
    store: &S3Store,
    namespace: &str,
) -> Result<Option<ResolvedCommit>, String> {
    let current = current_key(namespace);
    resolve_latest_commit_optional_with(
        &mut |key| {
            if key == current {
                // CURRENT is a mutable hint. An oversized/torn hint is
                // equivalent to a missing hint; immutable r1 remains the
                // recovery authority and will still surface S3 I/O failures.
                Ok(store
                    .read_optional_bounded(key, MAX_CURRENT_BYTES)
                    .ok()
                    .flatten())
            } else {
                store.read_optional_bounded(key, MAX_CATALOG_COMMIT_BYTES)
            }
        },
        namespace,
    )
}

fn write_current(
    store: &S3Store,
    namespace: &str,
    revision: u64,
    commit_key: &str,
    commit_bytes: &[u8],
) -> Result<(), String> {
    let current = Current {
        format_version: SNAPSHOT_FORMAT_VERSION,
        revision,
        commit_key: commit_key.to_string(),
        commit_sha256: sha256_hex(commit_bytes),
    };
    store.put(
        &current_key(namespace),
        &json_bytes(&current)?,
        "application/json",
    )
}

fn object_ref(key: String, bytes: &[u8]) -> ObjectRef {
    ObjectRef {
        key,
        sha256: sha256_hex(bytes),
        size: bytes.len() as u64,
    }
}

fn verify_object(name: &str, bytes: &[u8], object: &ObjectRef) -> Result<(), String> {
    if bytes.len() as u64 != object.size || sha256_hex(bytes) != object.sha256 {
        return Err(format!("{name} does not match its immutable reference"));
    }
    Ok(())
}

fn namespace(identity: &WalIdentityV1) -> String {
    stream_object_namespace(identity)
}

fn commit_key(namespace: &str, revision: u64) -> String {
    format!("{namespace}/catalog/commits/r{revision:020}.json")
}

fn current_key(namespace: &str) -> String {
    format!("{namespace}/refs/CURRENT.json")
}

fn json_bytes<T: Serialize>(value: &T) -> Result<Vec<u8>, String> {
    serde_json::to_vec(value).map_err(|error| format!("serialize object: {error}"))
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

pub fn parse_sha256(value: &str, name: &str) -> Result<[u8; 32], String> {
    let bytes = hex::decode(value).map_err(|error| format!("invalid {name} SHA-256: {error}"))?;
    bytes
        .try_into()
        .map_err(|_| format!("{name} SHA-256 is not 32 bytes"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn identity() -> WalIdentityV1 {
        WalIdentityV1 {
            tenant_id: "tenant".into(),
            db_id: "db".into(),
            timeline_id: "main".into(),
            storage_shard_id: 1,
            shard_incarnation: 1,
            placement_epoch: 1,
        }
    }

    fn catalog_commit_bytes(
        namespace: &str,
        revision: u64,
        previous: Option<(&str, &[u8])>,
    ) -> (String, Vec<u8>) {
        let revision_byte = u8::try_from(revision).unwrap();
        let manifest_digest = [revision_byte; 32];
        let (previous_revision, previous_commit_key, previous_commit_sha256) = match previous {
            Some((key, bytes)) => (
                Some(revision - 1),
                Some(key.to_string()),
                Some(sha256_hex(bytes)),
            ),
            None => (None, None, None),
        };
        let commit = CatalogCommit {
            format_version: SNAPSHOT_FORMAT_VERSION,
            revision,
            previous_revision,
            previous_commit_key,
            previous_commit_sha256,
            manifest_key: format!(
                "{namespace}/manifests/{}.json",
                hex::encode(manifest_digest)
            ),
            manifest_sha256: hex::encode(manifest_digest),
            archived_lsn: revision - 1,
            archived_commit_digest: hex::encode([revision_byte.checked_add(31).unwrap(); 32]),
        };
        (
            commit_key(namespace, revision),
            json_bytes(&commit).unwrap(),
        )
    }

    fn resolve_test_objects(
        namespace: &str,
        objects: &BTreeMap<String, Vec<u8>>,
    ) -> Result<Option<ResolvedCommit>, String> {
        resolve_latest_commit_optional_with(&mut |key| Ok(objects.get(key).cloned()), namespace)
    }

    struct CountingCheckpointReader {
        commands: Vec<Vec<u8>>,
        scans: AtomicUsize,
    }

    impl CheckpointReader for CountingCheckpointReader {
        fn for_each_record(
            &self,
            visitor: &mut dyn FnMut(&[u8]) -> Result<(), String>,
        ) -> Result<(), String> {
            self.scans.fetch_add(1, Ordering::Relaxed);
            for command in &self.commands {
                visitor(command)?;
            }
            Ok(())
        }
    }

    fn one_record_frozen_source<'a>(
        reader: &'a CountingCheckpointReader,
        command_bytes: u64,
    ) -> CheckpointSource<'a> {
        let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&reader.commands[0]).unwrap();
        let record = *record;
        let head_commit_digest = record.digest().unwrap();
        let frozen = FrozenGenerationV1 {
            wal_generation: record.wal_generation,
            start_lsn: record.previous_lsn,
            end_lsn: record.commit_lsn,
            end_commit_digest: head_commit_digest,
            writer_epoch: record.writer_epoch,
            page_size: record.page_size,
            logical_page_count: record.db_size_after_commit,
            command_bytes,
        };
        CheckpointSource {
            identity: record.identity,
            frozen: frozen.clone(),
            checkpoint_generation: frozen.wal_generation,
            writer_epoch: frozen.writer_epoch,
            base_lsn: frozen.start_lsn,
            base_manifest_digest: [0; 32],
            head_lsn: frozen.end_lsn,
            head_commit_digest: frozen.end_commit_digest,
            page_size: frozen.page_size,
            logical_page_count: frozen.logical_page_count,
            base: None,
            reader,
        }
    }

    #[test]
    fn namespace_is_path_safe_fixed_length_and_stream_scoped() {
        let mut value = identity();
        value.tenant_id = "../tenant/\0".into();
        let key = namespace(&value);
        assert!(!key.contains(".."));
        assert!(!key.contains('\0'));
        assert!(key.contains("/streams/"));
        assert!(key.len() < 256);
    }

    #[test]
    fn canonical_empty_manifest_digest_is_pure_and_stream_scoped() {
        let mut page = vec![0_u8; 4096];
        page[..16].copy_from_slice(b"SQLite format 3\0");
        let identity = identity();
        let first = canonical_empty_base_manifest(&identity, &page).unwrap();
        let second = canonical_empty_base_manifest(&identity, &page).unwrap();
        assert_eq!(first.manifest_bytes, second.manifest_bytes);
        assert_eq!(first.manifest_digest, second.manifest_digest);
        assert_eq!(first.commit_bytes, second.commit_bytes);
        assert_eq!(first.decision_id, second.decision_id);
        assert_eq!(
            first.decision_id,
            <[u8; 32]>::from(Sha256::digest(&first.commit_bytes))
        );
        assert_eq!(
            canonical_empty_base_metadata(&identity, &page).unwrap(),
            EmptyBaseMetadata {
                revision: 1,
                decision_id: first.decision_id,
                manifest_digest: first.manifest_digest,
                catalog_commit_bytes: first.commit_bytes.clone(),
            }
        );
        assert_eq!(
            canonical_empty_base_manifest_digest(&identity, &page).unwrap(),
            first.manifest_digest
        );

        let mut other = identity;
        other.db_id = "other-db".to_string();
        assert_ne!(
            canonical_empty_base_metadata(&other, &page)
                .unwrap()
                .decision_id,
            first.decision_id
        );
        assert_ne!(
            canonical_empty_base_manifest_digest(&other, &page).unwrap(),
            first.manifest_digest
        );
    }

    #[test]
    fn persisted_json_and_object_references_are_strictly_scoped() {
        let mut page = vec![0_u8; 4096];
        page[..16].copy_from_slice(b"SQLite format 3\0");
        let identity = identity();
        let canonical = canonical_empty_base_manifest(&identity, &page).unwrap();
        validate_manifest(&canonical.manifest, &identity).unwrap();

        let pretty = serde_json::to_vec_pretty(&canonical.manifest).unwrap();
        assert!(decode_canonical_json::<SnapshotManifest>(&pretty, "manifest").is_err());

        let mut unknown = serde_json::to_value(&canonical.manifest).unwrap();
        unknown
            .as_object_mut()
            .unwrap()
            .insert("ignored_legacy_field".to_string(), serde_json::json!(1));
        assert!(serde_json::from_value::<SnapshotManifest>(unknown).is_err());

        let mut foreign_manifest = canonical.manifest.clone();
        foreign_manifest.indexes[0].object.key =
            "tenants/other/databases/other/timelines/main/indexes/foreign.json".to_string();
        assert!(validate_manifest(&foreign_manifest, &identity).is_err());

        let mut oversized_manifest = canonical.manifest.clone();
        oversized_manifest.logical_page_count = (crate::protocol::MAX_LOGICAL_DATABASE_BYTES
            / u64::from(oversized_manifest.page_size))
            as u32
            + 1;
        assert!(validate_manifest(&oversized_manifest, &identity)
            .unwrap_err()
            .contains("product limit"));

        let reference = &canonical.manifest.indexes[0];
        let mut index: PageIndex =
            decode_canonical_json(&canonical.index_bytes, "page index").unwrap();
        validate_index(&index, reference, &canonical.manifest).unwrap();
        index.packs[0].object.key =
            "tenants/other/databases/other/timelines/main/objects/packs/foreign".to_string();
        assert!(validate_index(&index, reference, &canonical.manifest).is_err());

        let mut wrong_size: PageIndex =
            decode_canonical_json(&canonical.index_bytes, "page index").unwrap();
        wrong_size.packs[0].object.size += 1;
        assert!(validate_index(&wrong_size, reference, &canonical.manifest).is_err());
    }

    #[test]
    fn publication_decision_is_monotonic_and_digest_bound() {
        let digest = [7; 32];
        assert_eq!(
            publication_decision(None, 5, digest).unwrap(),
            PublicationDecision::Publish {
                revision: 1,
                previous_revision: None
            }
        );
        assert_eq!(
            publication_decision(Some((4, 5, digest)), 5, digest).unwrap(),
            PublicationDecision::Existing { revision: 4 }
        );
        assert!(publication_decision(Some((4, 5, [8; 32])), 5, digest).is_err());
        assert!(publication_decision(Some((4, 6, digest)), 5, digest).is_err());
    }

    #[test]
    fn materialized_tail_preserves_truncate_then_grow_semantics() {
        let mut tail = MaterializedCheckpointTail::default();
        tail.pages.insert(
            50,
            MaterializedTailPage {
                lsn: 2,
                bytes: vec![2; 4096],
            },
        );
        tail.size_fences = vec![(10, 3), (100, 4)];
        assert!(tail.page_at(50).unwrap_err().contains("truncated"));
        assert_eq!(tail.page_at(5).unwrap(), PageAtLsn::NotInTail);

        tail.pages.insert(
            50,
            MaterializedTailPage {
                lsn: 5,
                bytes: vec![5; 4096],
            },
        );
        assert_eq!(tail.page_at(50).unwrap(), PageAtLsn::Found(vec![5; 4096]));

        // A frame discarded by a truncate in the same transaction must not
        // reappear in the checkpoint.
        tail.size_fences = vec![(10, 6), (100, 6)];
        tail.pages.insert(
            50,
            MaterializedTailPage {
                lsn: 6,
                bytes: vec![6; 4096],
            },
        );
        assert!(tail.page_at(50).unwrap_err().contains("truncated"));
    }

    #[test]
    fn checkpoint_materializes_one_fixed_frozen_generation_in_one_scan() {
        let record = crate::protocol::tests::record_with_page_size(0, 1, 1, 512);
        let command = RaftCommandV1::CommitWal(Box::new(record)).encode().unwrap();
        let reader = CountingCheckpointReader {
            commands: vec![command.clone()],
            scans: AtomicUsize::new(0),
        };
        let source = one_record_frozen_source(&reader, command.len() as u64);

        let tail = materialize_checkpoint_tail(&source).unwrap();
        assert_eq!(reader.scans.load(Ordering::Relaxed), 1);
        assert!(matches!(tail.page_at(1).unwrap(), PageAtLsn::Found(page) if page == vec![1; 512]));

        // Region may already have a later active generation. It is not part
        // of this source: the frozen descriptor and reader define the exact
        // immutable prefix consumed by the checkpoint.
        assert_eq!(source.frozen.end_lsn, 1);
    }

    #[test]
    fn checkpoint_fails_closed_on_frozen_descriptor_or_byte_count_mismatch() {
        let record = crate::protocol::tests::record_with_page_size(0, 1, 1, 512);
        let command = RaftCommandV1::CommitWal(Box::new(record)).encode().unwrap();
        let reader = CountingCheckpointReader {
            commands: vec![command.clone()],
            scans: AtomicUsize::new(0),
        };

        let wrong_bytes = one_record_frozen_source(&reader, command.len() as u64 + 1);
        assert!(materialize_checkpoint_tail(&wrong_bytes)
            .unwrap_err()
            .contains("byte count"));

        let mut mismatched = one_record_frozen_source(&reader, command.len() as u64);
        mismatched.checkpoint_generation += 1;
        assert!(validate_source(&mismatched)
            .unwrap_err()
            .contains("disagrees with its frozen"));

        let matching = one_record_frozen_source(&reader, command.len() as u64);
        assert!(validate_source(&matching)
            .unwrap_err()
            .contains("missing its remote base"));
    }

    #[test]
    fn orphan_current_hint_falls_back_to_authoritative_root_chain() {
        let namespace = namespace(&identity());
        let (key_one, bytes_one) = catalog_commit_bytes(&namespace, 1, None);
        let (key_two, bytes_two) =
            catalog_commit_bytes(&namespace, 2, Some((&key_one, &bytes_one)));
        let missing_key = commit_key(&namespace, 8);
        let missing_bytes = b"missing predecessor".to_vec();
        let (orphan_key, orphan_bytes) =
            catalog_commit_bytes(&namespace, 9, Some((&missing_key, &missing_bytes)));
        let current = Current {
            format_version: SNAPSHOT_FORMAT_VERSION,
            revision: 9,
            commit_key: orphan_key.clone(),
            commit_sha256: sha256_hex(&orphan_bytes),
        };
        let mut objects = BTreeMap::from([
            (key_one, bytes_one),
            (key_two.clone(), bytes_two.clone()),
            (orphan_key, orphan_bytes),
            (current_key(&namespace), json_bytes(&current).unwrap()),
        ]);

        let resolved = resolve_test_objects(&namespace, &objects).unwrap().unwrap();
        assert_eq!(resolved.0, 2);
        assert_eq!(resolved.1, key_two);
        assert_eq!(resolved.2, bytes_two);

        objects.remove(&commit_key(&namespace, 1));
        assert!(resolve_test_objects(&namespace, &objects)
            .unwrap()
            .is_none());
    }

    #[test]
    fn current_hint_in_the_middle_finds_the_latest_successor() {
        let namespace = namespace(&identity());
        let (key_one, bytes_one) = catalog_commit_bytes(&namespace, 1, None);
        let (key_two, bytes_two) =
            catalog_commit_bytes(&namespace, 2, Some((&key_one, &bytes_one)));
        let (key_three, bytes_three) =
            catalog_commit_bytes(&namespace, 3, Some((&key_two, &bytes_two)));
        let current = Current {
            format_version: SNAPSHOT_FORMAT_VERSION,
            revision: 2,
            commit_key: key_two.clone(),
            commit_sha256: sha256_hex(&bytes_two),
        };
        let objects = BTreeMap::from([
            (key_one, bytes_one),
            (key_two, bytes_two),
            (key_three.clone(), bytes_three.clone()),
            (current_key(&namespace), json_bytes(&current).unwrap()),
        ]);

        let resolved = resolve_test_objects(&namespace, &objects).unwrap().unwrap();
        assert_eq!(resolved.0, 3);
        assert_eq!(resolved.1, key_three);
        assert_eq!(resolved.2, bytes_three);
    }

    #[test]
    fn corrupted_predecessor_digest_fails_closed() {
        let namespace = namespace(&identity());
        let (key_one, bytes_one) = catalog_commit_bytes(&namespace, 1, None);
        let (key_two, bytes_two) =
            catalog_commit_bytes(&namespace, 2, Some((&key_one, &bytes_one)));
        let (key_three, bytes_three) =
            catalog_commit_bytes(&namespace, 3, Some((&key_two, b"wrong predecessor")));
        let current = Current {
            format_version: SNAPSHOT_FORMAT_VERSION,
            revision: 3,
            commit_key: key_three.clone(),
            commit_sha256: sha256_hex(&bytes_three),
        };
        let objects = BTreeMap::from([
            (key_one, bytes_one),
            (key_two, bytes_two),
            (key_three, bytes_three),
            (current_key(&namespace), json_bytes(&current).unwrap()),
        ]);

        let error = resolve_test_objects(&namespace, &objects).unwrap_err();
        assert!(
            error.contains("successor") || error.contains("predecessor digest"),
            "unexpected chain-validation error: {error}"
        );
    }
}
