//! Immutable Region journal. Long-lived bytes use this explicit codec, never bincode.
use crate::protocol::{StreamKeyV1, WalIdentityV1, WalTxnRecordV1};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub const MAX_SEGMENT_BYTES: usize = 128 * 1024 * 1024;
pub const TARGET_SEGMENT_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_FOOTER_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_EVENTS: usize = 32_768;
pub const MAX_COMMIT_BYTES: usize = 1024 * 1024;
/// Durable, not-yet-archived backlog budget; confirmation releases this admission capacity.
pub const MAX_UNARCHIVED_JOURNAL_BYTES: u64 = 128 * 1024 * 1024;
const VERSION: u32 = 2;
const TRAILER_BYTES: usize = 8 + 8 + 8;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum EventPayload {
    StreamCreated {
        identity: WalIdentityV1,
        manifest_digest: [u8; 32],
    },
    CommitWal {
        command: Vec<u8>,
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
            Self::StreamCreated { identity, .. } | Self::WalSessionRotated { identity, .. } => {
                Ok(identity.clone())
            }
            Self::CommitWal { command } => Ok(WalTxnRecordV1::decode(command)?.identity),
        }
    }

    pub fn position(&self) -> Result<(u64, [u8; 32]), String> {
        match self {
            Self::StreamCreated { .. } => Ok((0, [0; 32])),
            Self::WalSessionRotated {
                head_lsn,
                head_digest,
                ..
            } => Ok((*head_lsn, *head_digest)),
            Self::CommitWal { command } => {
                let record = WalTxnRecordV1::decode(command)?;
                Ok((record.commit_lsn, record.digest()?))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegionEvent {
    pub region_seq: u64,
    pub previous_digest: [u8; 32],
    pub payload: EventPayload,
}

impl RegionEvent {
    pub fn encode(&self) -> Result<Vec<u8>, String> {
        if self.region_seq == 0 {
            return Err("journal event sequence must be positive".into());
        }
        let mut w = Writer::new(b"GREVENT1");
        w.u64(self.region_seq);
        w.raw(&self.previous_digest);
        match &self.payload {
            EventPayload::StreamCreated {
                identity,
                manifest_digest,
            } => {
                if *manifest_digest == [0; 32] {
                    return Err("journal EmptyBase digest is empty".into());
                }
                w.u32(1);
                w.identity(identity)?;
                w.raw(manifest_digest);
            }
            EventPayload::CommitWal { command } => {
                WalTxnRecordV1::decode(command)?;
                w.u32(2);
                w.blob(command)?;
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
        let mut r = Reader::new(bytes, b"GREVENT1", MAX_SEGMENT_BYTES)?;
        let region_seq = r.u64()?;
        let previous_digest = r.array()?;
        let payload = match r.u32()? {
            1 => EventPayload::StreamCreated {
                identity: r.identity()?,
                manifest_digest: r.array()?,
            },
            2 => EventPayload::CommitWal {
                command: r.blob(crate::protocol::MAX_RECORD_BYTES)?.to_vec(),
            },
            3 => EventPayload::WalSessionRotated {
                identity: r.identity()?,
                head_lsn: r.u64()?,
                head_digest: r.array()?,
            },
            _ => return Err("unsupported journal event type".into()),
        };
        r.finish()?;
        let event = Self {
            region_seq,
            previous_digest,
            payload,
        };
        if event.encode()? != bytes {
            return Err("non-canonical journal event".into());
        }
        Ok(event)
    }
}

pub fn digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ObjectRef {
    pub key: String,
    pub size: u64,
    pub digest: [u8; 32],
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
        let mut w = Writer::new(b"GRARCH01");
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
        let mut r = Reader::new(bytes, b"GRARCH01", MAX_COMMIT_BYTES)?;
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
    pub unarchived_bytes: u64,
    pub region_seq: u64,
    pub event_digest: [u8; 32],
    pub archived_seq: u64,
    pub archived_event_digest: [u8; 32],
    pub archive_revision: u64,
    pub archive_commit_digest: [u8; 32],
    pub segment_digest: [u8; 32],
    pub pending: Option<PendingArchive>,
    /// A frozen-generation checkpoint cannot be silently exported as the new journal.
    pub checkpoint_used: bool,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PendingArchive {
    pub bytes: Vec<u8>,
    pub event_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct JournalBatch {
    pub state: JournalState,
    pub events: Vec<Vec<u8>>,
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
    let mut range = Sha256::new();
    range.update(b"granatum-event-range-1");
    let mut watermarks = BTreeMap::new();
    for (index, bytes) in events.iter().enumerate() {
        let event = RegionEvent::decode(bytes)?;
        if event.region_seq
            != first
                .checked_add(index as u64)
                .ok_or("journal sequence overflow")?
            || event.previous_digest != chain
        {
            return Err("journal sequence or event digest chain has a hole".into());
        }
        chain = digest(bytes);
        range.update(chain);
        watermarks.insert(
            StreamKeyV1::from(&event.payload.identity()?),
            event.payload.position()?,
        );
    }
    Ok((range.finalize().into(), chain, watermarks))
}

pub fn summary_digest(watermarks: &StreamWatermarks) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"granatum-stream-summary-1");
    for (stream, (lsn, commit_digest)) in watermarks {
        hash.update(stream.digest());
        hash.update(lsn.to_be_bytes());
        hash.update(commit_digest);
    }
    hash.finalize().into()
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
    pub digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexedTxn {
    pub lsn: u64,
    pub db_size: u32,
    pub frames: Vec<IndexedFrame>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamPageIndex {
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

    fn encode(&self) -> Result<Vec<u8>, String> {
        let mut w = Writer::new(b"GRPIDX02");
        w.identity(&self.identity)?;
        w.u32(self.page_size);
        w.u32(self.transactions.len() as u32);
        for tx in &self.transactions {
            w.u64(tx.lsn);
            w.u32(tx.db_size);
            w.u32(tx.frames.len() as u32);
            for frame in &tx.frames {
                w.u32(frame.page_no);
                w.u64(frame.offset);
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
        let mut r = Reader::new(bytes, b"GRPIDX02", MAX_FOOTER_BYTES)?;
        let actual = r.identity()?;
        let page_size = r.u32()?;
        if actual != *identity
            || !(512..=65536).contains(&page_size)
            || !page_size.is_power_of_two()
        {
            return Err("stream page index identity/page size mismatch".into());
        }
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
            crate::protocol::validate_logical_database_size(page_size, db_size)?;
            let mut indexed = Vec::with_capacity(frames);
            let mut previous = 0;
            for _ in 0..frames {
                let page_no = r.u32()?;
                let offset = r.u64()?;
                let hash = r.array()?;
                if page_no <= previous
                    || offset
                        .checked_add(page_size as u64)
                        .is_none_or(|end| end > extent.index.offset)
                    || hash == [0; 32]
                {
                    return Err("invalid indexed page range/order".into());
                }
                previous = page_no;
                indexed.push(IndexedFrame {
                    page_no,
                    offset,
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
            identity: actual,
            page_size,
            transactions,
        };
        if result.encode()? != bytes {
            return Err("non-canonical stream page index".into());
        }
        if result.page_summary() != extent.pages {
            return Err("stream page summary disagrees with index".into());
        }
        Ok(result)
    }
}

struct SegmentLayout {
    header: Vec<u8>,
    event_end: u64,
    indexes: BTreeMap<StreamKeyV1, (Vec<u8>, RangeRef, u64, u64, PageSummary)>,
    footer: Vec<u8>,
    footer_offset: u64,
    total: u64,
}

fn segment_layout(
    namespace: &Namespace,
    previous_segment: [u8; 32],
    events: &[Vec<u8>],
) -> Result<SegmentLayout, String> {
    namespace.prefix()?;
    let first = RegionEvent::decode(events.first().ok_or("empty Segment")?)?;
    summarize(events, first.region_seq, first.previous_digest)?;
    let mut header = Writer::new(b"GRSEG002");
    header.u64(namespace.region_id);
    header.u64(namespace.incarnation);
    header.raw(&previous_segment);
    header.u64(first.region_seq);
    header.u64(first.region_seq + events.len() as u64 - 1);
    header.u32(events.len() as u32);
    let mut offset = header.0.len() as u64;
    let mut footer = Writer::new(b"GRFOOT02");
    footer.u32(events.len() as u32);
    let mut streams: BTreeMap<StreamKeyV1, StreamPageIndex> = BTreeMap::new();
    for bytes in events {
        let event = RegionEvent::decode(bytes)?;
        let identity = event.payload.identity()?;
        if identity.storage_shard_id != namespace.region_id
            || identity.shard_incarnation != namespace.incarnation
        {
            return Err("foreign Region in Segment".into());
        }
        footer.u64(event.region_seq);
        footer.raw(&StreamKeyV1::from(&identity).digest());
        footer.u64(event.payload.position()?.0);
        footer.u64(offset);
        footer.u64(bytes.len() as u64);
        footer.raw(&digest(bytes));
        if let EventPayload::CommitWal { command } = &event.payload {
            let record = WalTxnRecordV1::decode(command)?;
            let command_offset = offset + (bytes.len() - command.len()) as u64;
            let entry = streams
                .entry(StreamKeyV1::from(&identity))
                .or_insert_with(|| StreamPageIndex {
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
            for (frame, page_offset) in record.frames.iter().zip(record.encoded_page_offsets()?) {
                pages.insert(
                    frame.page_no,
                    IndexedFrame {
                        page_no: frame.page_no,
                        offset: command_offset + page_offset,
                        digest: digest(&frame.page_bytes),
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
        indexes.insert(stream, (bytes, range, first, last, index.page_summary()));
    }
    let total = offset
        .checked_add(footer.0.len() as u64 + TRAILER_BYTES as u64)
        .ok_or("Segment size overflow")?;
    if total > MAX_SEGMENT_BYTES as u64 || total - event_end > MAX_FOOTER_BYTES as u64 {
        return Err("Segment or footer exceeds limit".into());
    }
    Ok(SegmentLayout {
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
    let layout = segment_layout(&commit.namespace, commit.previous_segment_digest, events)?;
    if layout.total != commit.segment.size {
        return Err("archive Segment layout size mismatch".into());
    }
    Ok(layout
        .indexes
        .into_iter()
        .map(|(key, (_, index, first_lsn, last_lsn, pages))| {
            (
                key,
                ArchiveExtent {
                    first_lsn,
                    last_lsn,
                    segment: commit.segment.clone(),
                    index,
                    pages,
                },
            )
        })
        .collect())
}

/// WAL bytes appear once. Each stream has its own independently readable page index.
pub fn build_segment(
    namespace: &Namespace,
    previous_segment: [u8; 32],
    events: &[Vec<u8>],
) -> Result<Vec<u8>, String> {
    let layout = segment_layout(namespace, previous_segment, events)?;
    let mut w = Writer(layout.header);
    for bytes in events {
        w.raw(bytes);
    }
    for (bytes, _, _, _, _) in layout.indexes.values() {
        w.raw(bytes);
    }
    w.raw(&layout.footer);
    w.u64(layout.footer_offset);
    w.u64(layout.footer.len() as u64);
    w.raw(b"GRENDS02");
    Ok(w.0)
}

pub fn decode_segment(bytes: &[u8], commit: &ArchiveCommit) -> Result<Vec<Vec<u8>>, String> {
    if bytes.len() < TRAILER_BYTES
        || bytes.len() as u64 != commit.segment.size
        || digest(bytes) != commit.segment.digest
    {
        return Err("Segment size/digest mismatch".into());
    }
    let mut r = Reader::new(bytes, b"GRSEG002", MAX_SEGMENT_BYTES)?;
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
    let mut footer = Reader::new(
        &bytes[footer_offset..footer_offset + footer_len],
        b"GRFOOT02",
        MAX_FOOTER_BYTES,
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
            || offset != r.offset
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
    let layout = segment_layout(&commit.namespace, commit.previous_segment_digest, &events)?;
    if layout.event_end != r.offset as u64
        || layout.total != bytes.len() as u64
        || layout.footer_offset != footer_offset as u64
        || layout.footer != bytes[footer_offset..footer_offset + footer_len]
    {
        return Err("Segment index layout mismatch".into());
    }
    for (expected, range, _, _, _) in layout.indexes.values() {
        let start = range.offset as usize;
        if bytes.get(start..start + range.length as usize) != Some(expected.as_slice()) {
            return Err("Segment page index disagrees with WAL".into());
        }
    }
    let (range, last, watermarks) = summarize(
        &events,
        commit.first_seq,
        commit.first_previous_event_digest,
    )?;
    if range != commit.event_range_digest
        || last != commit.last_event_digest
        || summary_digest(&watermarks) != commit.stream_summary_digest
    {
        return Err("Segment summary disagrees with ArchiveCommit".into());
    }
    Ok(events)
}

pub trait JournalObjectStore: Send + Sync {
    fn read_range(
        &self,
        key: &str,
        object_size: u64,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, String>;
    fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String>;
    fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String>;
}

impl JournalObjectStore for crate::s3_store::S3Store {
    fn read_range(
        &self,
        key: &str,
        object_size: u64,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, String> {
        self.read_range_exact(key, object_size, offset, length)
    }
    fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
        self.put_immutable(key, bytes, "application/octet-stream")
    }
    fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
        self.read_optional_bounded(key, limit as u64)
    }
}

/// Read the complete g0 chain without LIST. Callers must fence before a writable disaster restore.
pub fn replay_archive(
    store: &dyn JournalObjectStore,
    namespace: &Namespace,
    mut visit: impl FnMut(RegionEvent) -> Result<(), String>,
) -> Result<(u64, u64), String> {
    let mut revision = 1u64;
    let mut seq = 0u64;
    let mut previous_commit = [0; 32];
    let mut previous_segment = [0; 32];
    let mut previous_event = [0; 32];
    while let Some(bytes) =
        store.read_optional(&namespace.commit_key(revision)?, MAX_COMMIT_BYTES)?
    {
        let commit = ArchiveCommit::decode(&bytes)?;
        if commit.namespace != *namespace
            || commit.revision != revision
            || commit.first_seq != seq.checked_add(1).ok_or("archive sequence overflow")?
            || commit.previous_commit_digest != previous_commit
            || commit.previous_segment_digest != previous_segment
            || commit.first_previous_event_digest != previous_event
        {
            return Err("archive chain has a revision, sequence or identity conflict".into());
        }
        let segment = store
            .read_optional(&commit.segment.key, MAX_SEGMENT_BYTES)?
            .ok_or("adopted Segment is missing")?;
        let events = decode_segment(&segment, &commit)?;
        for event in events {
            visit(RegionEvent::decode(&event)?)?;
        }
        seq = commit.last_seq;
        previous_commit = digest(&bytes);
        previous_segment = commit.segment.digest;
        previous_event = commit.last_event_digest;
        revision = revision.checked_add(1).ok_or("archive revision overflow")?;
    }
    Ok((revision - 1, seq))
}

struct Writer(Vec<u8>);
impl Writer {
    fn new(magic: &[u8; 8]) -> Self {
        let mut w = Self(magic.to_vec());
        w.u32(VERSION);
        w
    }
    fn raw(&mut self, bytes: &[u8]) {
        self.0.extend_from_slice(bytes);
    }
    fn u32(&mut self, value: u32) {
        self.raw(&value.to_be_bytes());
    }
    fn u64(&mut self, value: u64) {
        self.raw(&value.to_be_bytes());
    }
    fn blob(&mut self, bytes: &[u8]) -> Result<(), String> {
        self.u32(u32::try_from(bytes.len()).map_err(|_| "journal field too long")?);
        self.raw(bytes);
        Ok(())
    }
    fn text(&mut self, value: &str) -> Result<(), String> {
        self.blob(value.as_bytes())
    }
    fn identity(&mut self, id: &WalIdentityV1) -> Result<(), String> {
        id.validate()?;
        self.text(&id.tenant_id)?;
        self.text(&id.db_id)?;
        self.text(&id.timeline_id)?;
        self.u64(id.storage_shard_id);
        self.u64(id.shard_incarnation);
        self.u64(id.placement_epoch);
        Ok(())
    }
}
struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8], magic: &[u8; 8], limit: usize) -> Result<Self, String> {
        if bytes.len() > limit {
            return Err("journal object exceeds limit".into());
        }
        let mut r = Self { bytes, offset: 0 };
        if r.take(8)? != magic || r.u32()? != VERSION {
            return Err("unsupported journal object format".into());
        }
        Ok(r)
    }
    fn take(&mut self, len: usize) -> Result<&'a [u8], String> {
        let end = self
            .offset
            .checked_add(len)
            .ok_or("journal offset overflow")?;
        let bytes = self
            .bytes
            .get(self.offset..end)
            .ok_or("truncated journal object")?;
        self.offset = end;
        Ok(bytes)
    }
    fn array<const N: usize>(&mut self) -> Result<[u8; N], String> {
        Ok(self.take(N)?.try_into().unwrap())
    }
    fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_be_bytes(self.array()?))
    }
    fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_be_bytes(self.array()?))
    }
    fn blob(&mut self, max: usize) -> Result<&'a [u8], String> {
        let len = self.u32()? as usize;
        if len > max {
            return Err("journal field exceeds limit".into());
        }
        self.take(len)
    }
    fn text(&mut self, max: usize) -> Result<String, String> {
        String::from_utf8(self.blob(max)?.to_vec())
            .map_err(|_| "journal string is not UTF-8".into())
    }
    fn identity(&mut self) -> Result<WalIdentityV1, String> {
        let id = WalIdentityV1 {
            tenant_id: self.text(255)?,
            db_id: self.text(255)?,
            timeline_id: self.text(255)?,
            storage_shard_id: self.u64()?,
            shard_incarnation: self.u64()?,
            placement_epoch: self.u64()?,
        };
        id.validate()?;
        Ok(id)
    }
    fn finish(&self) -> Result<(), String> {
        if self.offset != self.bytes.len() {
            Err("journal object has trailing bytes".into())
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct TestStore(pub std::sync::Arc<std::sync::Mutex<BTreeMap<String, Vec<u8>>>>);

#[cfg(test)]
impl JournalObjectStore for TestStore {
    fn read_range(
        &self,
        key: &str,
        object_size: u64,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, String> {
        let objects = self.0.lock().unwrap();
        let bytes = objects.get(key).ok_or("missing test object")?;
        if bytes.len() as u64 != object_size {
            return Err("test object size mismatch".into());
        }
        Ok(bytes
            .get(offset as usize..(offset + length) as usize)
            .ok_or("invalid test range")?
            .to_vec())
    }
    fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
        let mut objects = self.0.lock().unwrap();
        match objects.get(key) {
            Some(existing) if existing != bytes => Err("immutable object collision".into()),
            Some(_) => Ok(()),
            None => {
                objects.insert(key.to_string(), bytes.to_vec());
                Ok(())
            }
        }
    }
    fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
        let result = self.0.lock().unwrap().get(key).cloned();
        if result.as_ref().is_some_and(|bytes| bytes.len() > limit) {
            return Err("test store response exceeds limit".into());
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_summaries_never_exclude_written_pages_or_truncation_fences() {
        let identity = crate::protocol::tests::record(0, 1, 1).identity;
        for count in [2, 64, 4096, 32768] {
            let frames = (0..count)
                .map(|i| IndexedFrame {
                    page_no: 1 + i * 31,
                    offset: 0,
                    digest: [1; 32],
                })
                .collect::<Vec<_>>();
            let mut index = StreamPageIndex {
                identity: identity.clone(),
                page_size: 4096,
                transactions: vec![IndexedTxn {
                    lsn: 1,
                    db_size: 2_000_000,
                    frames,
                }],
            };
            let summary = index.page_summary();
            assert!(summary.is_valid());
            for frame in &index.transactions[0].frames {
                assert!(summary.may_affect(frame.page_no));
            }
            if count == 64 {
                assert!((1..1954).filter(|&page| !summary.may_affect(page)).count() > 1800);
            }
            // A shrink followed by growth still invalidates old high pages.
            index.transactions.push(IndexedTxn {
                lsn: 2,
                db_size: 3,
                frames: vec![IndexedFrame {
                    page_no: 1,
                    offset: 0,
                    digest: [2; 32],
                }],
            });
            index.transactions.push(IndexedTxn {
                lsn: 3,
                db_size: 2_000_000,
                frames: vec![IndexedFrame {
                    page_no: 1,
                    offset: 0,
                    digest: [3; 32],
                }],
            });
            let summary = index.page_summary();
            for page in [4, 500, 1_000_000, u32::MAX] {
                assert!(summary.may_affect(page));
            }
        }
    }

    fn fixture() -> (Vec<Vec<u8>>, ArchiveCommit, Vec<u8>) {
        let mut record = crate::protocol::tests::record(0, 1, 1);
        record.assign_request_identity().unwrap();
        let created = RegionEvent {
            region_seq: 1,
            previous_digest: [0; 32],
            payload: EventPayload::StreamCreated {
                identity: record.identity.clone(),
                manifest_digest: [1; 32],
            },
        }
        .encode()
        .unwrap();
        let committed = RegionEvent {
            region_seq: 2,
            previous_digest: digest(&created),
            payload: EventPayload::CommitWal {
                command: record.encode().unwrap(),
            },
        }
        .encode()
        .unwrap();
        let events = vec![created, committed];
        let namespace = Namespace {
            cluster_id: "cluster".into(),
            region_id: 7,
            incarnation: 3,
        };
        let segment = build_segment(&namespace, [0; 32], &events).unwrap();
        let (event_range_digest, last_event_digest, watermarks) =
            summarize(&events, 1, [0; 32]).unwrap();
        let hash = digest(&segment);
        let commit = ArchiveCommit {
            namespace: namespace.clone(),
            revision: 1,
            previous_commit_digest: [0; 32],
            previous_segment_digest: [0; 32],
            first_seq: 1,
            last_seq: 2,
            first_previous_event_digest: [0; 32],
            last_event_digest,
            event_range_digest,
            stream_summary_digest: summary_digest(&watermarks),
            segment: ObjectRef {
                key: namespace.segment_key(1, 2, hash).unwrap(),
                size: segment.len() as u64,
                digest: hash,
            },
        };
        (events, commit, segment)
    }
    #[test]
    fn immutable_formats_round_trip_and_reject_invalid_extents_and_versions() {
        let (events, commit, segment) = fixture();
        assert_eq!(
            hex::encode(digest(&events[0])),
            "0d75cfc06b38ecd622855bf63d12b821c65fd2f63926337424f7a7dfe652804b"
        );
        assert_eq!(decode_segment(&segment, &commit).unwrap(), events);
        assert_eq!(
            ArchiveCommit::decode(&commit.encode().unwrap()).unwrap(),
            commit
        );
        let mut unknown = events[0].clone();
        unknown[11] = 3;
        assert!(RegionEvent::decode(&unknown).is_err());
        let mut trailing = commit.encode().unwrap();
        trailing.push(0);
        assert!(ArchiveCommit::decode(&trailing).is_err());
        let mut wrong_segment = segment.clone();
        let n = wrong_segment.len();
        wrong_segment[n - 24..n - 16].copy_from_slice(&u64::MAX.to_be_bytes());
        let mut wrong_commit = commit.clone();
        wrong_commit.segment.digest = digest(&wrong_segment);
        assert!(decode_segment(&wrong_segment, &wrong_commit).is_err());
        let mut bad = events.clone();
        bad[1][20] = 9;
        assert!(summarize(&bad, 1, [0; 32]).is_err());
        let mut foreign = commit;
        foreign.namespace.region_id += 1;
        assert!(decode_segment(&segment, &foreign).is_err());
    }
    #[test]
    fn replay_uses_only_adopted_objects_and_missing_segment_is_not_a_chain_end() {
        let (events, commit, segment) = fixture();
        let store = TestStore::default();
        store.put_immutable(&commit.segment.key, &segment).unwrap();
        assert_eq!(
            replay_archive(&store, &commit.namespace, |_| panic!(
                "orphan must not replay"
            ))
            .unwrap(),
            (0, 0)
        );
        let key = commit.namespace.commit_key(1).unwrap();
        store
            .put_immutable(&key, &commit.encode().unwrap())
            .unwrap();
        let mut replayed = Vec::new();
        assert_eq!(
            replay_archive(&store, &commit.namespace, |event| {
                replayed.push(event.encode()?);
                Ok(())
            })
            .unwrap(),
            (1, 2)
        );
        assert_eq!(replayed, events);
        store.0.lock().unwrap().remove(&commit.segment.key);
        assert!(replay_archive(&store, &commit.namespace, |_| Ok(()))
            .unwrap_err()
            .contains("missing"));
    }
}
