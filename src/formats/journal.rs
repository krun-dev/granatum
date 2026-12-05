//! Immutable Region journal. Long-lived bytes use this explicit codec, never bincode.
use crate::model::codec::{Reader, Writer};
use crate::model::objects::Fingerprint;
use crate::model::objects::{digest, ObjectRef};
use crate::model::protocol::{StreamKeyV1, ValidatedWalTxn, WalIdentityV1, WalTxnRecordV1};
use std::collections::BTreeMap;

pub const MAX_SEGMENT_BYTES: usize = 128 * 1024 * 1024;
pub const TARGET_SEGMENT_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_FOOTER_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_EVENTS: usize = 32_768;
pub type AnchorMap = BTreeMap<(u64, u32), ([u8; 32], Vec<u8>)>;
pub const MAX_ARCHIVE_ANCHOR_BYTES: usize = MAX_FOOTER_BYTES / 2;
pub const MAX_COMMIT_BYTES: usize = 1024 * 1024;
/// Durable, not-yet-archived backlog budget; confirmation releases this admission capacity.
pub const MAX_UNARCHIVED_JOURNAL_BYTES: u64 = 128 * 1024 * 1024;
const VERSION: u32 = 7;
const TRAILER_BYTES: usize = 8 + 8 + 8;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum EventPayload {
    GcAdvanced {
        identity: WalIdentityV1,
        head_lsn: u64,
        head_digest: [u8; 32],
        floor: u64,
    },
    RequestCompleted {
        identity: WalIdentityV1,
        receipt: Vec<u8>,
        now: i64,
    },
    ReceiptExpiryAdvanced {
        identity: WalIdentityV1,
        cutoff: i64,
        head_lsn: u64,
        head_digest: [u8; 32],
    },
    BaseInstalled {
        identity: WalIdentityV1,
        head_lsn: u64,
        head_digest: [u8; 32],
        reference: ObjectRef,
        manifest_bytes: Vec<u8>,
    },
    StreamCreated {
        created_at_micros: i64,
        identity: WalIdentityV1,
        manifest_digest: [u8; 32],
    },
    CommitWal {
        command: Vec<u8>,
    },
    ReadViewChanged {
        identity: WalIdentityV1,
        head_lsn: u64,
        head_digest: [u8; 32],
        token: [u8; 32],
        owner: [u8; 32],
        floor: Option<u64>,
    },
    WriterChanged {
        identity: WalIdentityV1,
        head_lsn: u64,
        head_digest: [u8; 32],
        expected_epoch: u64,
        owner: [u8; 32],
    },
    WalSessionRotated {
        identity: WalIdentityV1,
        head_lsn: u64,
        head_digest: [u8; 32],
    },
}

impl EventPayload {
    pub fn identity(&self) -> Result<WalIdentityV1, String> {
        match self {
            Self::RequestCompleted { identity, .. }
            | Self::ReceiptExpiryAdvanced { identity, .. }
            | Self::BaseInstalled { identity, .. }
            | Self::StreamCreated { identity, .. }
            | Self::GcAdvanced { identity, .. }
            | Self::ReadViewChanged { identity, .. }
            | Self::WriterChanged { identity, .. }
            | Self::WalSessionRotated { identity, .. } => Ok(identity.clone()),
            Self::CommitWal { command } => WalTxnRecordV1::encoded_identity(command),
        }
    }

    pub fn position(&self) -> Result<(u64, [u8; 32]), String> {
        match self {
            Self::RequestCompleted { receipt, .. } => {
                let r = crate::model::request::RequestReceipt::decode(receipt)?;
                Ok((r.commit_lsn, r.commit_digest))
            }
            Self::ReceiptExpiryAdvanced {
                head_lsn,
                head_digest,
                ..
            } => Ok((*head_lsn, *head_digest)),
            Self::StreamCreated { .. } => Ok((0, [0; 32])),
            Self::BaseInstalled {
                head_lsn,
                head_digest,
                ..
            }
            | Self::GcAdvanced {
                head_lsn,
                head_digest,
                ..
            }
            | Self::ReadViewChanged {
                head_lsn,
                head_digest,
                ..
            }
            | Self::WriterChanged {
                head_lsn,
                head_digest,
                ..
            }
            | Self::WalSessionRotated {
                head_lsn,
                head_digest,
                ..
            } => Ok((*head_lsn, *head_digest)),
            Self::CommitWal { command } => WalTxnRecordV1::encoded_position(command),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegionEvent {
    pub region_seq: u64,
    pub committed_at_micros: i64,
    pub previous_digest: [u8; 32],
    pub payload: EventPayload,
}

/// Binds immutable decoded metadata and WAL to the original event's digest.
/// WAL borrows the source bytes, so no encoded transaction is rebuilt for replay.
pub(crate) struct ValidatedRegionEvent<'a> {
    event: RegionEvent,
    wal: Option<ValidatedWalTxn<'a>>,
    digest: [u8; 32],
}

impl<'a> ValidatedRegionEvent<'a> {
    pub(crate) fn event(&self) -> &RegionEvent {
        &self.event
    }
    pub(crate) fn wal(&self) -> Option<&ValidatedWalTxn<'a>> {
        self.wal.as_ref()
    }
    pub(crate) fn digest(&self) -> [u8; 32] {
        self.digest
    }
}

impl RegionEvent {
    /// The command is a byte range of the immutable event, so local indexes
    /// can share one durable payload instead of copying its WAL again.
    pub(crate) fn encoded_wal_range(
        bytes: &[u8],
    ) -> Result<Option<std::ops::Range<usize>>, String> {
        let mut r = Reader::versioned(bytes, b"GREVENT1", MAX_SEGMENT_BYTES, VERSION)?;
        r.u64()?;
        r.array::<32>()?;
        r.u64()?;
        if r.u32()? != 2 {
            return Ok(None);
        }
        let size = r.blob(crate::model::protocol::MAX_RECORD_BYTES)?.len();
        let end = r.position();
        r.finish()?;
        Ok(Some(end - size..end))
    }
    pub(crate) fn encode_validated_wal(
        region_seq: u64,
        previous_digest: [u8; 32],
        committed_at_micros: i64,
        wal: &crate::model::protocol::ValidatedWalTxn<'_>,
    ) -> Result<Vec<u8>, String> {
        if region_seq == 0 {
            return Err("journal event sequence must be positive".into());
        }
        let mut w = Writer::versioned(b"GREVENT1", VERSION);
        w.0.reserve(56 + wal.encoded().len());
        w.u64(region_seq);
        w.raw(&previous_digest);
        w.u64(committed_at_micros as u64);
        w.u32(2);
        w.blob(wal.encoded())?;
        if w.0.len() > MAX_SEGMENT_BYTES {
            return Err("journal event exceeds segment limit".into());
        }
        Ok(w.0)
    }

    pub fn encode(&self) -> Result<Vec<u8>, String> {
        if self.region_seq == 0 {
            return Err("journal event sequence must be positive".into());
        }
        let mut w = Writer::versioned(b"GREVENT1", VERSION);
        w.u64(self.region_seq);
        w.raw(&self.previous_digest);
        w.u64(self.committed_at_micros as u64);
        match &self.payload {
            EventPayload::RequestCompleted {
                identity,
                receipt,
                now,
            } => {
                let r = crate::model::request::RequestReceipt::decode(receipt)?;
                if r.stream != StreamKeyV1::from(identity)
                    || r.completed_region_seq != self.region_seq
                    || r.had_wal
                {
                    return Err("invalid no-WAL request event".into());
                }
                w.u32(5);
                w.identity(identity)?;
                w.blob(receipt)?;
                w.u64(*now as u64);
            }
            EventPayload::ReceiptExpiryAdvanced {
                identity,
                cutoff,
                head_lsn,
                head_digest,
            } => {
                w.u32(6);
                w.identity(identity)?;
                w.u64(*cutoff as u64);
                w.u64(*head_lsn);
                w.raw(head_digest);
            }
            EventPayload::BaseInstalled {
                identity,
                head_lsn,
                head_digest,
                reference,
                manifest_bytes,
            } => {
                let base = crate::formats::page_base::InstalledBase {
                    reference: reference.clone(),
                    bytes: manifest_bytes.clone(),
                }
                .manifest()?;
                if base.identity != *identity
                    || base.position.lsn > *head_lsn
                    || *head_digest == [0; 32]
                {
                    return Err("invalid BaseInstalled event".into());
                }
                w.u32(4);
                w.identity(identity)?;
                w.u64(*head_lsn);
                w.raw(head_digest);
                w.text(&reference.key)?;
                w.u64(reference.size);
                w.raw(&reference.digest);
                w.blob(manifest_bytes)?;
            }
            EventPayload::StreamCreated {
                created_at_micros,
                identity,
                manifest_digest,
            } => {
                if *manifest_digest == [0; 32] {
                    return Err("journal EmptyBase digest is empty".into());
                }
                w.u32(1);
                w.identity(identity)?;
                w.raw(manifest_digest);
                w.u64(*created_at_micros as u64);
            }
            EventPayload::CommitWal { command } => {
                ValidatedWalTxn::from_bytes(command)?;
                w.u32(2);
                w.blob(command)?;
            }
            EventPayload::GcAdvanced {
                identity,
                head_lsn,
                head_digest,
                floor,
            } => {
                w.u32(9);
                w.identity(identity)?;
                w.u64(*head_lsn);
                w.raw(head_digest);
                w.u64(*floor);
            }
            EventPayload::ReadViewChanged {
                identity,
                head_lsn,
                head_digest,
                token,
                owner,
                floor,
            } => {
                w.u32(8);
                w.identity(identity)?;
                w.u64(*head_lsn);
                w.raw(head_digest);
                w.raw(token);
                w.raw(owner);
                w.u32(u32::from(floor.is_some()));
                if let Some(floor) = floor {
                    w.u64(*floor);
                }
            }
            EventPayload::WriterChanged {
                identity,
                head_lsn,
                head_digest,
                expected_epoch,
                owner,
            } => {
                w.u32(7);
                w.identity(identity)?;
                w.u64(*head_lsn);
                w.raw(head_digest);
                w.u64(*expected_epoch);
                w.raw(owner);
            }
            EventPayload::WalSessionRotated {
                identity,
                head_lsn,
                head_digest,
            } => {
                if *head_lsn == 0 || *head_digest == [0; 32] {
                    return Err("journal rotation head is empty".into());
                }
                w.u32(3);
                w.identity(identity)?;
                w.u64(*head_lsn);
                w.raw(head_digest);
            }
        }
        if w.0.len() > MAX_SEGMENT_BYTES {
            return Err("journal event exceeds segment limit".into());
        }
        Ok(w.0)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        ValidatedRegionEvent::decode(bytes).map(|validated| validated.event)
    }
}

impl<'a> ValidatedRegionEvent<'a> {
    pub(crate) fn decode(bytes: &'a [u8]) -> Result<Self, String> {
        let mut r = Reader::versioned(bytes, b"GREVENT1", MAX_SEGMENT_BYTES, VERSION)?;
        let region_seq = r.u64()?;
        let previous_digest = r.array()?;
        let committed_at_micros = r.u64()? as i64;
        let mut wal_bytes = None;
        let payload = match r.u32()? {
            5 => EventPayload::RequestCompleted {
                identity: r.identity()?,
                receipt: r.blob(8192)?.to_vec(),
                now: r.u64()? as i64,
            },
            6 => EventPayload::ReceiptExpiryAdvanced {
                identity: r.identity()?,
                cutoff: r.u64()? as i64,
                head_lsn: r.u64()?,
                head_digest: r.array()?,
            },
            4 => EventPayload::BaseInstalled {
                identity: r.identity()?,
                head_lsn: r.u64()?,
                head_digest: r.array()?,
                reference: ObjectRef {
                    key: r.text(1024)?,
                    size: r.u64()?,
                    digest: r.array()?,
                },
                manifest_bytes: r
                    .blob(crate::model::compaction::MAX_MANIFEST_BYTES as usize)?
                    .to_vec(),
            },
            1 => EventPayload::StreamCreated {
                identity: r.identity()?,
                manifest_digest: r.array()?,
                created_at_micros: r.u64()? as i64,
            },
            2 => {
                let command = r.blob(crate::model::protocol::MAX_RECORD_BYTES)?;
                wal_bytes = Some(command);
                EventPayload::CommitWal {
                    command: command.to_vec(),
                }
            }
            3 => EventPayload::WalSessionRotated {
                identity: r.identity()?,
                head_lsn: r.u64()?,
                head_digest: r.array()?,
            },
            7 => EventPayload::WriterChanged {
                identity: r.identity()?,
                head_lsn: r.u64()?,
                head_digest: r.array()?,
                expected_epoch: r.u64()?,
                owner: r.array()?,
            },
            9 => EventPayload::GcAdvanced {
                identity: r.identity()?,
                head_lsn: r.u64()?,
                head_digest: r.array()?,
                floor: r.u64()?,
            },
            8 => {
                let identity = r.identity()?;
                let head_lsn = r.u64()?;
                let head_digest = r.array()?;
                let token = r.array()?;
                let owner = r.array()?;
                let floor = match r.u32()? {
                    0 => None,
                    1 => Some(r.u64()?),
                    _ => return Err("invalid ReadView floor tag".into()),
                };
                EventPayload::ReadViewChanged {
                    identity,
                    head_lsn,
                    head_digest,
                    token,
                    owner,
                    floor,
                }
            }
            _ => return Err("unsupported journal event type".into()),
        };
        r.finish()?;
        let event = RegionEvent {
            region_seq,
            committed_at_micros,
            previous_digest,
            payload,
        };
        if event.region_seq == 0 {
            return Err("journal event sequence must be positive".into());
        }
        let wal = match wal_bytes {
            Some(command) => Some(ValidatedWalTxn::from_bytes(command)?),
            None => {
                if event.encode()? != bytes {
                    return Err("non-canonical journal event".into());
                }
                None
            }
        };
        Ok(Self {
            event,
            wal,
            digest: digest(bytes),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Namespace {
    pub cluster_id: String,
    pub region_id: u64,
    pub incarnation: u64,
}

impl Namespace {
    pub fn prefix(&self) -> Result<String, String> {
        if self.cluster_id.is_empty()
            || self.cluster_id.len() > 255
            || self.region_id == 0
            || self.incarnation == 0
        {
            return Err("invalid Region journal namespace".into());
        }
        Ok(format!(
            "granatum/v1/{}/regions/{}/{}/journal/default/g0",
            hex::encode(digest(self.cluster_id.as_bytes())),
            self.region_id,
            self.incarnation
        ))
    }
    pub fn commit_key(&self, revision: u64) -> Result<String, String> {
        if revision == 0 {
            return Err("archive revision must be positive".into());
        }
        Ok(format!(
            "{}/archive-commits/r{revision:020}.commit",
            self.prefix()?
        ))
    }
    pub fn segment_key(&self, first: u64, last: u64, hash: [u8; 32]) -> Result<String, String> {
        Ok(format!(
            "{}/segments/{first:020}-{last:020}-{}.segment",
            self.prefix()?,
            hex::encode(hash)
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ArchiveCommit {
    pub namespace: Namespace,
    pub revision: u64,
    pub previous_commit_digest: [u8; 32],
    pub previous_segment_digest: [u8; 32],
    pub first_seq: u64,
    pub last_seq: u64,
    pub first_previous_event_digest: [u8; 32],
    pub last_event_digest: [u8; 32],
    pub event_range_digest: [u8; 32],
    pub stream_summary_digest: [u8; 32],
    pub segment: ObjectRef,
}

impl ArchiveCommit {
    pub fn encode(&self) -> Result<Vec<u8>, String> {
        self.namespace.prefix()?;
        if self.revision == 0
            || self.first_seq == 0
            || self.last_seq < self.first_seq
            || self.last_seq - self.first_seq >= MAX_EVENTS as u64
            || self.segment.size == 0
            || self.segment.size > MAX_SEGMENT_BYTES as u64
            || self.segment.digest == [0; 32]
            || self.segment.key
                != self
                    .namespace
                    .segment_key(self.first_seq, self.last_seq, self.segment.digest)?
            || (self.revision == 1
                && (self.first_seq != 1
                    || self.previous_commit_digest != [0; 32]
                    || self.previous_segment_digest != [0; 32]
                    || self.first_previous_event_digest != [0; 32]))
        {
            return Err("invalid ArchiveCommit range, chain or Segment ref".into());
        }
        let mut w = Writer::versioned(b"GRARCH01", VERSION);
        w.text(&self.namespace.cluster_id)?;
        w.u64(self.namespace.region_id);
        w.u64(self.namespace.incarnation);
        w.u64(self.revision);
        w.raw(&self.previous_commit_digest);
        w.raw(&self.previous_segment_digest);
        w.u64(self.first_seq);
        w.u64(self.last_seq);
        w.raw(&self.first_previous_event_digest);
        w.raw(&self.last_event_digest);
        w.raw(&self.event_range_digest);
        w.raw(&self.stream_summary_digest);
        w.text(&self.segment.key)?;
        w.u64(self.segment.size);
        w.raw(&self.segment.digest);
        Ok(w.0)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut r = Reader::versioned(bytes, b"GRARCH01", MAX_COMMIT_BYTES, VERSION)?;
        let result = Self {
            namespace: Namespace {
                cluster_id: r.text(255)?,
                region_id: r.u64()?,
                incarnation: r.u64()?,
            },
            revision: r.u64()?,
            previous_commit_digest: r.array()?,
            previous_segment_digest: r.array()?,
            first_seq: r.u64()?,
            last_seq: r.u64()?,
            first_previous_event_digest: r.array()?,
            last_event_digest: r.array()?,
            event_range_digest: r.array()?,
            stream_summary_digest: r.array()?,
            segment: ObjectRef {
                key: r.text(1024)?,
                size: r.u64()?,
                digest: r.array()?,
            },
        };
        r.finish()?;
        if result.encode()? != bytes {
            return Err("non-canonical ArchiveCommit".into());
        }
        Ok(result)
    }
}

pub type StreamWatermarks = BTreeMap<StreamKeyV1, (u64, [u8; 32])>;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ArchiveProjection {
    pub watermarks: StreamWatermarks,
    pub extents: BTreeMap<StreamKeyV1, ArchiveExtent>,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct JournalState {
    pub committed_at_micros: i64,
    /// Exact number of retained encoded Journal event bytes.
    pub unarchived_bytes: u64,
    pub region_seq: u64,
    pub event_digest: [u8; 32],
    pub archived_seq: u64,
    pub archived_event_digest: [u8; 32],
    pub archive_revision: u64,
    pub archive_commit_digest: [u8; 32],
    pub segment_digest: [u8; 32],
    pub pending: Option<PendingArchive>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PendingArchive {
    pub bytes: Vec<u8>,
    pub event_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct JournalBatch {
    pub anchors: AnchorMap,
    pub state: JournalState,
    pub events: Vec<Vec<u8>>,
    /// True when this selection reached the captured journal head. A batch
    /// limited by index space is full even if its compressed payload is small.
    pub exhausted: bool,
}

/// A conservative format budget, independent of the compression ratio. Charge
/// each WAL its own stream header (even when streams repeat), and every frame
/// an index entry (even when a transaction overwrites a page more than once).
/// This bounds the footer without retaining another per-stream index builder.
pub(crate) struct SegmentBudget {
    pub event_bytes: usize,
    footer_bytes: usize,
    events: usize,
}

impl SegmentBudget {
    pub fn new() -> Self {
        Self {
            event_bytes: 0,
            footer_bytes: 12 + 4 + 4 + TRAILER_BYTES,
            events: 0,
        }
    }

    #[cfg(test)]
    pub fn push(&mut self, bytes: &[u8]) -> Result<bool, String> {
        self.push_with_anchors(bytes, 0)
    }
    pub fn push_with_anchors(
        &mut self,
        bytes: &[u8],
        anchor_footer: usize,
    ) -> Result<bool, String> {
        // Footer event: sequence, stream digest, LSN, offset, length, digest.
        let mut added = 8 + 32 + 8 + 8 + 8 + 32;
        if let Some(range) = RegionEvent::encoded_wal_range(bytes)? {
            let wal = WalTxnRecordV1::inspect(&bytes[range])?;
            let header = StreamPageIndex::header(&wal.identity, wal.page_size)?;
            // Footer stream range, index header, transaction header, frames.
            added += 32
                + 8
                + 8
                + 32
                + header.0.len()
                + 8
                + 8
                + 4
                + 4
                + wal.frames.len() * (4 + 8 + 4 + 16);
        }
        let footer = self.footer_bytes + added + anchor_footer;
        let events = self.event_bytes + bytes.len();
        let header = 12 + 8 + 8 + 32 + 8 + 8 + 4;
        if self.events == MAX_EVENTS
            || footer > MAX_FOOTER_BYTES
            || header + events + footer > MAX_SEGMENT_BYTES
        {
            return Ok(false);
        }
        self.events += 1;
        self.event_bytes = events;
        self.footer_bytes = footer;
        Ok(true)
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ArchiveResult {
    pub revision: u64,
    pub archived_region_seq: u64,
    pub commit_digest: [u8; 32],
    pub segment: ObjectRef,
}

pub fn summarize(
    events: &[Vec<u8>],
    first: u64,
    previous: [u8; 32],
) -> Result<([u8; 32], [u8; 32], StreamWatermarks), String> {
    if events.is_empty() || events.len() > MAX_EVENTS {
        return Err("invalid journal batch event count".into());
    }
    let mut chain = previous;
    let mut range = Fingerprint::new();
    range.update(b"granatum-event-range-1");
    let mut watermarks = BTreeMap::new();
    for (index, bytes) in events.iter().enumerate() {
        let validated = ValidatedRegionEvent::decode(bytes)?;
        let event = validated.event();
        if event.region_seq
            != first
                .checked_add(index as u64)
                .ok_or("journal sequence overflow")?
            || event.previous_digest != chain
        {
            return Err("journal sequence or event digest chain has a hole".into());
        }
        chain = validated.digest();
        range.update(chain);
        let (identity, position) = match validated.wal() {
            Some(wal) => (
                wal.record().identity.clone(),
                (wal.record().commit_lsn, wal.digest()),
            ),
            None => (event.payload.identity()?, event.payload.position()?),
        };
        watermarks.insert(StreamKeyV1::from(&identity), position);
    }
    Ok((range.finalize(), chain, watermarks))
}

pub fn summary_digest(watermarks: &StreamWatermarks) -> [u8; 32] {
    let mut hash = Fingerprint::new();
    hash.update(b"granatum-stream-summary-1");
    for (stream, (lsn, commit_digest)) in watermarks {
        hash.update(stream.digest());
        hash.update(lsn.to_be_bytes());
        hash.update(commit_digest);
    }
    hash.finalize()
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RangeRef {
    pub offset: u64,
    pub length: u64,
    pub digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ArchiveExtent {
    pub first_lsn: u64,
    pub last_lsn: u64,
    pub segment: ObjectRef,
    pub index: RangeRef,
    pub pages: PageSummary,
    pub logical_page_count: u32,
}

/// A bounded negative filter derived from the exact per-stream index. A
/// possible match still needs the index; a negative match never hides a frame
/// or a transaction that could truncate the requested page.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PageSummary {
    first_page: u32,
    last_page: u32,
    minimum_db_size: u32,
    bloom: [u64; 32],
}

impl PageSummary {
    fn positions(page: u32) -> [usize; 4] {
        // Fixed SplitMix64 finalizer: no process-specific hashing or seed.
        std::array::from_fn(|i| {
            let mut value =
                (page as u64).wrapping_add((i as u64 + 1).wrapping_mul(0x9e3779b97f4a7c15));
            value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
            value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
            ((value ^ (value >> 31)) & 2047) as usize
        })
    }

    pub fn is_valid(&self) -> bool {
        self.first_page > 0
            && self.first_page <= self.last_page
            && self.bloom.iter().any(|&word| word != 0)
    }

    pub fn may_affect(&self, page: u32) -> bool {
        // A smaller committed database size invalidates older copies even
        // without a frame. Including transactions after a historical read's
        // cut only causes safe false positives.
        page > self.minimum_db_size
            || ((self.first_page..=self.last_page).contains(&page)
                && Self::positions(page)
                    .into_iter()
                    .all(|bit| self.bloom[bit / 64] & (1u64 << (bit % 64)) != 0))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexedFrame {
    pub page_no: u32,
    pub offset: u64,
    pub length: u32,
    pub digest: [u8; 16],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexedTxn {
    pub lsn: u64,
    pub db_size: u32,
    pub frames: Vec<IndexedFrame>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamPageIndex {
    pub anchors: BTreeMap<(u64, u32), Vec<u8>>,
    pub identity: WalIdentityV1,
    pub page_size: u32,
    pub transactions: Vec<IndexedTxn>,
}

impl StreamPageIndex {
    fn page_summary(&self) -> PageSummary {
        let mut result = PageSummary {
            first_page: u32::MAX,
            last_page: 0,
            minimum_db_size: u32::MAX,
            bloom: [0; 32],
        };
        for tx in &self.transactions {
            result.minimum_db_size = result.minimum_db_size.min(tx.db_size);
            for frame in &tx.frames {
                result.first_page = result.first_page.min(frame.page_no);
                result.last_page = result.last_page.max(frame.page_no);
                for bit in PageSummary::positions(frame.page_no) {
                    result.bloom[bit / 64] |= 1u64 << (bit % 64);
                }
            }
        }
        result
    }

    fn header(identity: &WalIdentityV1, page_size: u32) -> Result<Writer, String> {
        let mut w = Writer::versioned(b"GRPIDX02", VERSION);
        w.identity(identity)?;
        w.u32(page_size);

        Ok(w)
    }

    fn encode(&self) -> Result<Vec<u8>, String> {
        let mut w = Self::header(&self.identity, self.page_size)?;
        w.u32(self.anchors.len() as u32);
        for ((seq, page), block) in &self.anchors {
            w.u64(*seq);
            w.u32(*page);
            w.blob(block)?;
        }
        w.u32(self.transactions.len() as u32);

        for tx in &self.transactions {
            w.u64(tx.lsn);
            w.u32(tx.db_size);
            w.u32(tx.frames.len() as u32);
            for frame in &tx.frames {
                w.u32(frame.page_no);
                w.u64(frame.offset);
                w.u32(frame.length);
                w.raw(&frame.digest);
            }
        }
        if w.0.len() > MAX_FOOTER_BYTES {
            return Err("stream page index exceeds limit".into());
        }
        Ok(w.0)
    }

    pub fn decode(
        bytes: &[u8],
        extent: &ArchiveExtent,
        identity: &WalIdentityV1,
    ) -> Result<Self, String> {
        if bytes.len() as u64 != extent.index.length || digest(bytes) != extent.index.digest {
            return Err("stream page index size/digest mismatch".into());
        }
        let mut r = Reader::versioned(bytes, b"GRPIDX02", MAX_FOOTER_BYTES, VERSION)?;
        let actual = r.identity()?;
        let page_size = r.u32()?;
        if actual != *identity
            || !(512..=65536).contains(&page_size)
            || !page_size.is_power_of_two()
        {
            return Err("stream page index identity/page size mismatch".into());
        }
        let anchors = read_index_anchors(&mut r, page_size)?;
        let count = r.u32()? as usize;
        if count == 0
            || count > MAX_EVENTS
            || count as u64
                != extent
                    .last_lsn
                    .checked_sub(extent.first_lsn)
                    .ok_or("invalid archive LSN range")?
                    + 1
        {
            return Err("invalid stream index transaction count".into());
        }
        let mut transactions = Vec::with_capacity(count);
        for index in 0..count {
            let lsn = r.u64()?;
            let db_size = r.u32()?;
            let frames = r.u32()? as usize;
            if lsn != extent.first_lsn + index as u64
                || frames == 0
                || frames > MAX_SEGMENT_BYTES / page_size as usize
            {
                return Err("invalid stream index transaction".into());
            }
            crate::model::protocol::validate_logical_database_size(page_size, db_size)?;
            let mut indexed = Vec::with_capacity(frames);
            let mut previous = 0;
            for _ in 0..frames {
                let page_no = r.u32()?;
                let offset = r.u64()?;
                let length = r.u32()?;
                let hash = r.array()?;
                if page_no <= previous
                    || length as usize <= crate::model::page_codec::HEADER_BYTES
                    || length as usize > crate::model::page_codec::HEADER_BYTES + page_size as usize
                    || offset
                        .checked_add(length as u64)
                        .is_none_or(|end| end > extent.index.offset)
                    || hash == [0; 16]
                {
                    return Err("invalid indexed page range/order".into());
                }
                previous = page_no;
                indexed.push(IndexedFrame {
                    page_no,
                    offset,
                    length,
                    digest: hash,
                });
            }
            transactions.push(IndexedTxn {
                lsn,
                db_size,
                frames: indexed,
            });
        }
        r.finish()?;
        let result = Self {
            anchors,
            identity: actual,
            page_size,
            transactions,
        };
        if result.page_summary() != extent.pages
            || result.transactions.last().unwrap().db_size != extent.logical_page_count
        {
            return Err("stream page summary disagrees with index".into());
        }
        Ok(result)
    }
}

struct StreamIndexLayout {
    bytes: Vec<u8>,
    range: RangeRef,
    first: u64,
    last: u64,
    pages: PageSummary,
    logical_page_count: u32,
}
pub type BatchSummary = ([u8; 32], [u8; 32], StreamWatermarks);

struct SegmentLayout {
    summary: BatchSummary,
    first_seq: u64,
    previous_event_digest: [u8; 32],
    header: Vec<u8>,
    event_end: u64,
    indexes: BTreeMap<StreamKeyV1, StreamIndexLayout>,
    footer: Vec<u8>,
    footer_offset: u64,
    total: u64,
}

fn segment_layout(
    namespace: &Namespace,
    previous_segment: [u8; 32],
    events: &[Vec<u8>],
    anchors: &AnchorMap,
) -> Result<SegmentLayout, String> {
    namespace.prefix()?;
    if events.is_empty() || events.len() > MAX_EVENTS {
        return Err("invalid Segment event count".into());
    }
    let first = ValidatedRegionEvent::decode(&events[0])?;
    let mut chain = first.event().previous_digest;
    let previous_event_digest = chain;
    let mut range = Fingerprint::new();
    range.update(b"granatum-event-range-1");
    let mut watermarks = BTreeMap::new();
    let first_seq = first.event().region_seq;
    let mut first_event = Some(first);
    let mut header = Writer::versioned(b"GRSEG002", VERSION);
    header.u64(namespace.region_id);
    header.u64(namespace.incarnation);
    header.raw(&previous_segment);
    header.u64(first_seq);
    header.u64(
        first_seq
            .checked_add(events.len() as u64 - 1)
            .ok_or("Segment sequence overflow")?,
    );
    header.u32(events.len() as u32);
    let mut offset = header.0.len() as u64;
    let mut footer = Writer::versioned(b"GRFOOT02", VERSION);
    footer.u32(events.len() as u32);
    let mut streams: BTreeMap<StreamKeyV1, StreamPageIndex> = BTreeMap::new();
    for (position, bytes) in events.iter().enumerate() {
        let validated = match first_event.take() {
            Some(first) => first,
            None => ValidatedRegionEvent::decode(bytes)?,
        };
        let event = validated.event();
        let wal = validated.wal();
        let record = wal.map(|wal| wal.record());
        if event.region_seq
            != first_seq
                .checked_add(position as u64)
                .ok_or("Segment sequence overflow")?
            || event.previous_digest != chain
        {
            return Err("journal sequence or event digest chain has a hole".into());
        }
        let identity = record
            .as_ref()
            .map_or_else(|| event.payload.identity(), |r| Ok(r.identity.clone()))?;
        let position = match &event.payload {
            EventPayload::CommitWal { .. } => {
                (record.as_ref().unwrap().commit_lsn, wal.unwrap().digest())
            }
            _ => event.payload.position()?,
        };
        chain = validated.digest();
        range.update(chain);
        watermarks.insert(StreamKeyV1::from(&identity), position);
        if identity.storage_shard_id != namespace.region_id
            || identity.shard_incarnation != namespace.incarnation
        {
            return Err("foreign Region in Segment".into());
        }
        footer.u64(event.region_seq);
        footer.raw(&StreamKeyV1::from(&identity).digest());
        footer.u64(position.0);
        footer.u64(offset);
        footer.u64(bytes.len() as u64);
        footer.raw(&chain);
        if let EventPayload::CommitWal { command } = &event.payload {
            let record = record.as_ref().unwrap();
            let command_offset = offset + (bytes.len() - command.len()) as u64;
            let entry = streams
                .entry(StreamKeyV1::from(&identity))
                .or_insert_with(|| StreamPageIndex {
                    anchors: BTreeMap::new(),
                    identity: identity.clone(),
                    page_size: record.page_size,
                    transactions: Vec::new(),
                });
            if entry.identity != identity
                || entry.page_size != record.page_size
                || entry
                    .transactions
                    .last()
                    .is_some_and(|tx| tx.lsn + 1 != record.commit_lsn)
            {
                return Err("Segment stream transaction continuity conflict".into());
            }
            let mut pages = BTreeMap::new();
            for page in crate::model::protocol::encoded_pages(command)? {
                let block = crate::model::page_codec::PageBlock::parse(
                    &command[page.offset as usize..page.offset as usize + page.length as usize],
                )?;
                if block.base_seq != 0 {
                    let key = (block.base_seq, page.page_no);
                    let (owner, image) =
                        anchors.get(&key).ok_or("archive page delta base missing")?;
                    if *owner != StreamKeyV1::from(&identity).digest() {
                        return Err("archive delta base belongs to another stream".into());
                    }
                    let full = crate::model::page_codec::PageBlock::parse(image)?;
                    if full.base_seq != 0 || full.page_size != record.page_size as usize {
                        return Err("archive delta base is not a full image".into());
                    }
                    entry.anchors.entry(key).or_insert_with(|| image.clone());
                }

                pages.insert(
                    page.page_no,
                    IndexedFrame {
                        page_no: page.page_no,
                        offset: command_offset + page.offset,
                        length: page.length,
                        digest: page.digest,
                    },
                );
            }
            entry.transactions.push(IndexedTxn {
                lsn: record.commit_lsn,
                db_size: record.db_size_after_commit,
                frames: pages.into_values().collect(),
            });
        }
        offset = offset
            .checked_add(bytes.len() as u64)
            .ok_or("Segment offset overflow")?;
    }
    let event_end = offset;
    let mut indexes = BTreeMap::new();
    footer.u32(streams.len() as u32);
    for (stream, index) in streams {
        let bytes = index.encode()?;
        let range = RangeRef {
            offset,
            length: bytes.len() as u64,
            digest: digest(&bytes),
        };
        footer.raw(&stream.digest());
        footer.u64(range.offset);
        footer.u64(range.length);
        footer.raw(&range.digest);
        offset = offset
            .checked_add(range.length)
            .ok_or("Segment index offset overflow")?;
        let first = index.transactions.first().ok_or("empty stream index")?.lsn;
        let last = index.transactions.last().ok_or("empty stream index")?.lsn;
        indexes.insert(
            stream,
            StreamIndexLayout {
                bytes,
                range,
                first,
                last,
                pages: index.page_summary(),
                logical_page_count: index.transactions.last().unwrap().db_size,
            },
        );
    }
    let total = offset
        .checked_add(footer.0.len() as u64 + TRAILER_BYTES as u64)
        .ok_or("Segment size overflow")?;
    if total > MAX_SEGMENT_BYTES as u64 || total - event_end > MAX_FOOTER_BYTES as u64 {
        return Err("Segment or footer exceeds limit".into());
    }
    Ok(SegmentLayout {
        summary: (range.finalize(), chain, watermarks),
        first_seq,
        previous_event_digest,
        header: header.0,
        event_end,
        indexes,
        footer: footer.0,
        footer_offset: offset,
        total,
    })
}

pub fn segment_extents(
    commit: &ArchiveCommit,
    events: &[Vec<u8>],
) -> Result<BTreeMap<StreamKeyV1, ArchiveExtent>, String> {
    analyze_segment(commit, events).map(|(extents, _)| extents)
}

pub fn analyze_segment(
    commit: &ArchiveCommit,
    events: &[Vec<u8>],
) -> Result<(BTreeMap<StreamKeyV1, ArchiveExtent>, BatchSummary), String> {
    analyze_segment_with_anchors(commit, events, &AnchorMap::new())
}

pub fn analyze_segment_with_anchors(
    commit: &ArchiveCommit,
    events: &[Vec<u8>],
    anchors: &AnchorMap,
) -> Result<(BTreeMap<StreamKeyV1, ArchiveExtent>, BatchSummary), String> {
    let layout = segment_layout(
        &commit.namespace,
        commit.previous_segment_digest,
        events,
        anchors,
    )?;
    if layout.total != commit.segment.size
        || layout.first_seq != commit.first_seq
        || layout.previous_event_digest != commit.first_previous_event_digest
        || commit
            .last_seq
            .checked_sub(commit.first_seq)
            .and_then(|n| n.checked_add(1))
            != Some(events.len() as u64)
    {
        return Err("archive Segment layout size mismatch".into());
    }
    let extents = layout.extents(&commit.segment);
    Ok((extents, layout.summary))
}

impl SegmentLayout {
    fn extents(&self, segment: &ObjectRef) -> BTreeMap<StreamKeyV1, ArchiveExtent> {
        self.indexes
            .iter()
            .map(|(key, layout)| {
                (
                    key.clone(),
                    ArchiveExtent {
                        first_lsn: layout.first,
                        last_lsn: layout.last,
                        segment: segment.clone(),
                        index: layout.range.clone(),
                        pages: layout.pages.clone(),
                        logical_page_count: layout.logical_page_count,
                    },
                )
            })
            .collect()
    }

    fn encode(&mut self, events: &[Vec<u8>]) -> Vec<u8> {
        let mut w = Writer(std::mem::take(&mut self.header));
        w.0.reserve(self.total as usize - w.0.len());
        for bytes in events {
            w.raw(bytes);
        }
        for index in self.indexes.values() {
            w.raw(&index.bytes);
        }
        w.raw(&self.footer);
        w.u64(self.footer_offset);
        w.u64(self.footer.len() as u64);
        w.raw(b"GRENDS02");
        w.0
    }
}

#[derive(Debug)]
pub(crate) struct PreparedArchive {
    pub(crate) commit: ArchiveCommit,
    pub(crate) projection: ArchiveProjection,
    pub(crate) event_bytes: u64,
}

#[cfg(test)]
pub(crate) fn prepare_archive(
    namespace: &Namespace,
    previous: &JournalState,
    events: &[Vec<u8>],
) -> Result<(Vec<u8>, PreparedArchive), String> {
    prepare_archive_with_anchors(namespace, previous, events, &AnchorMap::new())
}

pub(crate) fn prepare_archive_with_anchors(
    namespace: &Namespace,
    previous: &JournalState,
    events: &[Vec<u8>],
    anchors: &AnchorMap,
) -> Result<(Vec<u8>, PreparedArchive), String> {
    let mut layout = segment_layout(namespace, previous.segment_digest, events, anchors)?;
    if previous.archived_seq.checked_add(1) != Some(layout.first_seq)
        || previous.archived_event_digest != layout.previous_event_digest
    {
        return Err("archive does not start after the previous cursor".into());
    }
    let bytes = layout.encode(events);
    let digest = digest(&bytes);
    let first_seq = layout.first_seq;
    let last_seq = first_seq + (events.len() as u64 - 1);
    let segment = ObjectRef {
        key: namespace.segment_key(first_seq, last_seq, digest)?,
        size: bytes.len() as u64,
        digest,
    };
    let extents = layout.extents(&segment);
    let (event_range_digest, last_event_digest, watermarks) = layout.summary;
    let commit = ArchiveCommit {
        namespace: namespace.clone(),
        revision: previous
            .archive_revision
            .checked_add(1)
            .ok_or("archive revision overflow")?,
        previous_commit_digest: previous.archive_commit_digest,
        previous_segment_digest: previous.segment_digest,
        first_seq,
        last_seq,
        first_previous_event_digest: previous.archived_event_digest,
        last_event_digest,
        event_range_digest,
        stream_summary_digest: summary_digest(&watermarks),
        segment,
    };
    let event_bytes = events.iter().map(|event| event.len() as u64).sum();
    Ok((
        bytes,
        PreparedArchive {
            commit,
            projection: ArchiveProjection {
                watermarks,
                extents,
            },
            event_bytes,
        },
    ))
}

/// WAL bytes appear once. Each stream has its own independently readable page index.
pub fn build_segment(
    namespace: &Namespace,
    previous_segment: [u8; 32],
    events: &[Vec<u8>],
) -> Result<Vec<u8>, String> {
    build_segment_with_summary(namespace, previous_segment, events).map(|(bytes, _)| bytes)
}

pub fn build_segment_with_summary(
    namespace: &Namespace,
    previous_segment: [u8; 32],
    events: &[Vec<u8>],
) -> Result<(Vec<u8>, BatchSummary), String> {
    let mut layout = segment_layout(namespace, previous_segment, events, &AnchorMap::new())?;
    Ok((layout.encode(events), layout.summary))
}

fn read_index_anchors(
    r: &mut Reader<'_>,
    page_size: u32,
) -> Result<BTreeMap<(u64, u32), Vec<u8>>, String> {
    let count = r.u32()? as usize;
    if count > MAX_ARCHIVE_ANCHOR_BYTES / crate::model::page_codec::HEADER_BYTES {
        return Err("too many index page anchors".into());
    }
    let mut anchors = BTreeMap::new();
    let mut total = 0;
    let mut previous: Option<(u64, u32)> = None;
    for _ in 0..count {
        let seq = r.u64()?;
        let page = r.u32()?;
        if previous.is_some_and(|prev| (seq, page) <= prev) {
            return Err("non-canonical stream page index".into());
        }
        previous = Some((seq, page));
        let bytes = r.blob(
            crate::model::page_codec::MAX_PAGE_BYTES + crate::model::page_codec::HEADER_BYTES,
        )?;
        let block = crate::model::page_codec::PageBlock::parse(bytes)?;
        if seq == 0 || page == 0 || block.base_seq != 0 || block.page_size != page_size as usize {
            return Err("invalid index page anchor".into());
        }
        block.decode_image()?;
        total += bytes.len();
        if total > MAX_ARCHIVE_ANCHOR_BYTES || anchors.insert((seq, page), bytes.to_vec()).is_some()
        {
            return Err("duplicate or oversized page anchor set".into());
        }
    }
    Ok(anchors)
}

/// Extract dictionaries from the independently bounded, checksummed stream indexes.
/// Callers still validate the complete Segment against its published digest.
pub fn segment_anchors(bytes: &[u8], commit: &ArchiveCommit) -> Result<AnchorMap, String> {
    if bytes.len() < TRAILER_BYTES
        || bytes.len() as u64 != commit.segment.size
        || digest(bytes) != commit.segment.digest
    {
        return Err("Segment size/digest mismatch".into());
    }
    let trailer = &bytes[bytes.len() - TRAILER_BYTES..];
    let offset = u64::from_be_bytes(trailer[..8].try_into().unwrap()) as usize;
    let length = u64::from_be_bytes(trailer[8..16].try_into().unwrap()) as usize;
    if length > MAX_FOOTER_BYTES || offset.checked_add(length) != Some(bytes.len() - TRAILER_BYTES)
    {
        return Err("invalid Segment footer bounds".into());
    }
    let mut footer = Reader::versioned(
        &bytes[offset..offset + length],
        b"GRFOOT02",
        MAX_FOOTER_BYTES,
        VERSION,
    )?;
    let events = footer.u32()? as usize;
    if events > MAX_EVENTS {
        return Err("too many Segment events".into());
    }
    footer.take(events.checked_mul(96).ok_or("footer size overflow")?)?;
    let count = footer.u32()? as usize;
    if count > MAX_EVENTS {
        return Err("too many Segment indexes".into());
    }
    let mut result = AnchorMap::new();
    for _ in 0..count {
        let stream = footer.array::<32>()?;
        let start = footer.u64()? as usize;
        let len = footer.u64()? as usize;
        let hash = footer.array::<32>()?;
        if len > MAX_FOOTER_BYTES || start.checked_add(len).is_none_or(|end| end > offset) {
            return Err("invalid stream index bounds".into());
        }
        let encoded = &bytes[start..start + len];
        if digest(encoded) != hash {
            return Err("stream index checksum mismatch".into());
        }
        let mut index = Reader::versioned(encoded, b"GRPIDX02", MAX_FOOTER_BYTES, VERSION)?;
        let identity = index.identity()?;
        if StreamKeyV1::from(&identity).digest() != stream {
            return Err("foreign stream index".into());
        }
        let size = index.u32()?;
        for (key, block) in read_index_anchors(&mut index, size)? {
            if result.insert(key, (stream, block)).is_some() {
                return Err("duplicate Segment page anchor".into());
            }
        }
    }
    footer.finish()?;
    Ok(result)
}

pub fn build_segment_with_anchors(
    namespace: &Namespace,
    previous_segment: [u8; 32],
    events: &[Vec<u8>],
    anchors: &AnchorMap,
) -> Result<Vec<u8>, String> {
    let mut layout = segment_layout(namespace, previous_segment, events, anchors)?;
    Ok(layout.encode(events))
}

pub fn decode_segment(bytes: &[u8], commit: &ArchiveCommit) -> Result<Vec<Vec<u8>>, String> {
    if bytes.len() < TRAILER_BYTES
        || bytes.len() as u64 != commit.segment.size
        || digest(bytes) != commit.segment.digest
    {
        return Err("Segment size/digest mismatch".into());
    }
    let mut r = Reader::versioned(bytes, b"GRSEG002", MAX_SEGMENT_BYTES, VERSION)?;
    if r.u64()? != commit.namespace.region_id
        || r.u64()? != commit.namespace.incarnation
        || r.array::<32>()? != commit.previous_segment_digest
        || r.u64()? != commit.first_seq
        || r.u64()? != commit.last_seq
    {
        return Err("Segment header disagrees with ArchiveCommit".into());
    }
    let count = r.u32()? as usize;
    if count == 0 || count > MAX_EVENTS || count as u64 != commit.last_seq - commit.first_seq + 1 {
        return Err("invalid Segment count".into());
    }
    let trailer = &bytes[bytes.len() - TRAILER_BYTES..];
    if &trailer[16..] != b"GRENDS02" {
        return Err("invalid Segment trailer".into());
    }
    let footer_offset = u64::from_be_bytes(trailer[..8].try_into().unwrap()) as usize;
    let footer_len = u64::from_be_bytes(trailer[8..16].try_into().unwrap()) as usize;
    if footer_len > MAX_FOOTER_BYTES
        || footer_offset.checked_add(footer_len) != Some(bytes.len() - TRAILER_BYTES)
    {
        return Err("invalid Segment footer bounds".into());
    }
    let mut footer = Reader::versioned(
        &bytes[footer_offset..footer_offset + footer_len],
        b"GRFOOT02",
        MAX_FOOTER_BYTES,
        VERSION,
    )?;
    if footer.u32()? as usize != count {
        return Err("footer event count mismatch".into());
    }
    let mut events = Vec::with_capacity(count);
    for index in 0..count {
        let seq = footer.u64()?;
        let stream = footer.array::<32>()?;
        let lsn = footer.u64()?;
        let offset = footer.u64()? as usize;
        let len = footer.u64()? as usize;
        let hash = footer.array::<32>()?;
        if seq != commit.first_seq + index as u64
            || offset != r.position()
            || offset
                .checked_add(len)
                .is_none_or(|end| end > footer_offset)
        {
            return Err("invalid footer event extent".into());
        }
        let event_bytes = r.take(len)?.to_vec();
        let event = RegionEvent::decode(&event_bytes)?;
        if event.region_seq != seq
            || StreamKeyV1::from(&event.payload.identity()?).digest() != stream
            || event.payload.position()?.0 != lsn
            || digest(&event_bytes) != hash
        {
            return Err("footer disagrees with event".into());
        }
        events.push(event_bytes);
    }
    let anchors = segment_anchors(bytes, commit)?;
    let layout = segment_layout(
        &commit.namespace,
        commit.previous_segment_digest,
        &events,
        &anchors,
    )?;
    if layout.event_end != r.position() as u64
        || layout.total != bytes.len() as u64
        || layout.footer_offset != footer_offset as u64
        || layout.footer != bytes[footer_offset..footer_offset + footer_len]
    {
        return Err("Segment index layout mismatch".into());
    }
    for index in layout.indexes.values() {
        let start = index.range.offset as usize;
        if bytes.get(start..start + index.range.length as usize) != Some(index.bytes.as_slice()) {
            return Err("Segment page index disagrees with WAL".into());
        }
    }
    if layout.previous_event_digest != commit.first_previous_event_digest {
        return Err("Segment previous event digest mismatch".into());
    }
    let (range, last, watermarks) = layout.summary;
    if range != commit.event_range_digest
        || last != commit.last_event_digest
        || summary_digest(&watermarks) != commit.stream_summary_digest
    {
        return Err("Segment summary disagrees with ArchiveCommit".into());
    }
    Ok(events)
}

#[cfg(test)]
mod tests;

impl ArchiveExtent {
    pub fn encode_recovery(&self) -> Result<Vec<u8>, String> {
        let mut w = Writer::versioned(b"GREXTR01", 1);
        w.u64(self.first_lsn);
        w.u64(self.last_lsn);
        w.text(&self.segment.key)?;
        w.u64(self.segment.size);
        w.raw(&self.segment.digest);
        w.u64(self.index.offset);
        w.u64(self.index.length);
        w.raw(&self.index.digest);
        w.u32(self.pages.first_page);
        w.u32(self.pages.last_page);
        w.u32(self.pages.minimum_db_size);
        for word in self.pages.bloom {
            w.u64(word);
        }
        w.u32(self.logical_page_count);
        Ok(w.0)
    }
    pub fn decode_recovery(bytes: &[u8]) -> Result<Self, String> {
        let mut r = Reader::versioned(bytes, b"GREXTR01", 8192, 1)?;
        let first_lsn = r.u64()?;
        let last_lsn = r.u64()?;
        let segment = ObjectRef {
            key: r.text(1024)?,
            size: r.u64()?,
            digest: r.array()?,
        };
        let index = RangeRef {
            offset: r.u64()?,
            length: r.u64()?,
            digest: r.array()?,
        };
        let first_page = r.u32()?;
        let last_page = r.u32()?;
        let minimum_db_size = r.u32()?;
        let mut bloom = [0; 32];
        for word in &mut bloom {
            *word = r.u64()?;
        }
        let logical_page_count = r.u32()?;
        r.finish()?;
        let value = Self {
            first_lsn,
            last_lsn,
            segment,
            index,
            pages: PageSummary {
                first_page,
                last_page,
                minimum_db_size,
                bloom,
            },
            logical_page_count,
        };
        if !value.pages.is_valid()
            || value.first_lsn == 0
            || value.first_lsn > value.last_lsn
            || value.encode_recovery()? != bytes
        {
            return Err("invalid checkpoint extent".into());
        }
        Ok(value)
    }
}
