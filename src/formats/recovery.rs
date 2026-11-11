//! S3 灾备的显式、可独立解码格式；不依赖 Raft/redb 的内存布局。
use super::journal::{
    self, ArchiveCommit, ArchiveExtent, EventPayload, Namespace, RegionEvent, ValidatedRegionEvent,
};
use super::page_base::InstalledBase;
use crate::model::codec::{Reader, Writer};
use crate::model::objects::{digest, ObjectRef};
use crate::model::protocol::{ShardStateV1, StreamKeyV1};
use crate::model::request::{receipt_for, RequestReceipt, MAX_RECEIPTS, MAX_RECEIPT_BYTES};
use std::collections::BTreeMap;

pub const MAX_CHECKPOINT: usize = 256 * 1024 * 1024;
pub const DEFAULT_RETENTION_SECS: u64 = 30 * 24 * 60 * 60;
pub const MAX_ROOT: usize = 8192;
fn reference(w: &mut Writer, r: &ObjectRef) -> Result<(), String> {
    w.text(&r.key)?;
    w.u64(r.size);
    w.raw(&r.digest);
    Ok(())
}
fn read_reference(r: &mut Reader<'_>) -> Result<ObjectRef, String> {
    Ok(ObjectRef {
        key: r.text(1024)?,
        size: r.u64()?,
        digest: r.array()?,
    })
}
fn namespace(w: &mut Writer, n: &Namespace) -> Result<(), String> {
    n.prefix()?;
    w.text(&n.cluster_id)?;
    w.u64(n.region_id);
    w.u64(n.incarnation);
    Ok(())
}
fn read_namespace(r: &mut Reader<'_>) -> Result<Namespace, String> {
    let n = Namespace {
        cluster_id: r.text(255)?,
        region_id: r.u64()?,
        incarnation: r.u64()?,
    };
    n.prefix()?;
    Ok(n)
}
fn count(r: &mut Reader<'_>) -> Result<usize, String> {
    let n = r.u32()? as usize;
    if n > 2_000_000 {
        return Err("recovery row count exceeds limit".into());
    }
    Ok(n)
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ArchiveCursor {
    pub revision: u64,
    pub seq: u64,
    pub commit_digest: [u8; 32],
    pub segment_digest: [u8; 32],
    pub event_digest: [u8; 32],
    pub time: i64,
}
impl ArchiveCursor {
    fn encode(&self, w: &mut Writer) {
        w.u64(self.revision);
        w.u64(self.seq);
        w.raw(&self.commit_digest);
        w.raw(&self.segment_digest);
        w.raw(&self.event_digest);
        w.u64(self.time as u64);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, String> {
        Ok(Self {
            revision: r.u64()?,
            seq: r.u64()?,
            commit_digest: r.array()?,
            segment_digest: r.array()?,
            event_digest: r.array()?,
            time: r.u64()? as i64,
        })
    }
}
#[derive(Debug, Clone)]
pub struct RecoveredStream {
    pub head: ShardStateV1,
    pub empty_digest: [u8; 32],
    pub extents: Vec<ArchiveExtent>,
    pub bases: Vec<InstalledBase>,
}
#[derive(Debug, Clone)]
pub struct RecoveryState {
    pub namespace: Namespace,
    pub cursor: ArchiveCursor,
    pub streams: BTreeMap<StreamKeyV1, RecoveredStream>,
    pub receipts: BTreeMap<(StreamKeyV1, [u8; 16]), RequestReceipt>,
    pub expiry_cutoff: i64,
}
impl RecoveryState {
    pub fn empty(namespace: Namespace) -> Self {
        Self {
            namespace,
            cursor: ArchiveCursor::default(),
            streams: BTreeMap::new(),
            receipts: BTreeMap::new(),
            expiry_cutoff: 0,
        }
    }
    fn insert_receipt(&mut self, receipt: RequestReceipt) -> Result<(), String> {
        let key = (receipt.stream.clone(), receipt.token.id);
        if self.receipts.insert(key, receipt).is_some() {
            return Err("recovery duplicated a completed request".into());
        }
        Ok(())
    }
    pub fn apply_event(&mut self, event: &RegionEvent) -> Result<(), String> {
        let bytes = event.encode()?;
        self.apply_validated_event(&ValidatedRegionEvent::decode(&bytes)?)
    }

    fn apply_validated_event(
        &mut self,
        validated: &ValidatedRegionEvent<'_>,
    ) -> Result<(), String> {
        let event = validated.event();
        if event.region_seq != self.cursor.seq + 1
            || event.previous_digest != self.cursor.event_digest
            || event.committed_at_micros < self.cursor.time
        {
            return Err("recovery event sequence/time conflict".into());
        }
        let identity = event.payload.identity()?;
        if identity.storage_shard_id != self.namespace.region_id
            || identity.shard_incarnation != self.namespace.incarnation
        {
            return Err("foreign recovery Region".into());
        }
        let stream = StreamKeyV1::from(&identity);
        match &event.payload {
            EventPayload::StreamCreated {
                manifest_digest, ..
            } => {
                if self.streams.contains_key(&stream) {
                    return Err("duplicate recovered stream".into());
                }
                if *manifest_digest != crate::model::sqlite_image::empty_base_digest(&identity) {
                    return Err("recovered EmptyBase does not match stream identity".into());
                }
                let mut head = ShardStateV1::new(identity)?;
                head.initialize_base(*manifest_digest, 4096, 1)?;
                self.streams.insert(
                    stream,
                    RecoveredStream {
                        head,
                        empty_digest: *manifest_digest,
                        extents: vec![],
                        bases: vec![],
                    },
                );
            }
            EventPayload::CommitWal { .. } => {
                let wal = validated.wal().ok_or("validated WAL event has no record")?;
                let record = wal.record();
                let state = self
                    .streams
                    .get_mut(&stream)
                    .ok_or("WAL precedes StreamCreated")?;
                state.head.apply_validated_commit(wal)?;
                state.head.archived_lsn = state.head.commit_lsn;
                state.head.archived_commit_digest = state.head.commit_digest;
                if let Some(token) = &record.client_request {
                    self.insert_receipt(receipt_for(
                        &record.identity,
                        token.clone(),
                        event.region_seq,
                        record.commit_lsn,
                        wal.digest(),
                        record.writer_epoch,
                        true,
                    ))?;
                }
            }
            EventPayload::GcAdvanced {
                head_lsn,
                head_digest,
                floor,
                ..
            } => {
                let state = self.streams.get_mut(&stream).ok_or("GC has no stream")?;
                if state.head.commit_lsn != *head_lsn || state.head.commit_digest != *head_digest {
                    return Err("GC event head mismatch".into());
                }
                state
                    .head
                    .retention
                    .advance_gc(*floor, state.head.commit_lsn)?;
                state.extents.retain(|e| e.last_lsn > *floor);
                let mut bases = Vec::new();
                for base in std::mem::take(&mut state.bases) {
                    if base.manifest()?.position.lsn >= *floor {
                        bases.push(base);
                    }
                }
                state.bases = bases;
            }
            EventPayload::ReadViewChanged {
                head_lsn,
                head_digest,
                token,
                owner,
                floor,
                ..
            } => {
                let head = &mut self
                    .streams
                    .get_mut(&stream)
                    .ok_or("ReadView has no stream")?
                    .head;
                if head.commit_lsn != *head_lsn || head.commit_digest != *head_digest {
                    return Err("ReadView event head mismatch".into());
                }
                if let Some(floor) = floor {
                    head.retention
                        .pin(*token, *owner, *floor, head.commit_lsn)?;
                } else {
                    head.retention.release(*token, *owner)?;
                }
            }
            EventPayload::WriterChanged {
                expected_epoch,
                owner,
                head_lsn,
                head_digest,
                ..
            } => {
                let head = &mut self
                    .streams
                    .get_mut(&stream)
                    .ok_or("writer handoff has no stream")?
                    .head;
                if head.commit_lsn != *head_lsn || head.commit_digest != *head_digest {
                    return Err("writer handoff head mismatch".into());
                }
                head.change_writer(*expected_epoch, *owner)?;
            }
            EventPayload::WalSessionRotated {
                head_lsn,
                head_digest,
                ..
            } => {
                self.streams
                    .get_mut(&stream)
                    .ok_or("rotation has no stream")?
                    .head
                    .rotate_wal_session(*head_lsn, *head_digest)?;
            }
            EventPayload::BaseInstalled {
                reference,
                manifest_bytes,
                head_lsn,
                head_digest,
                ..
            } => {
                let state = self.streams.get_mut(&stream).ok_or("base has no stream")?;
                let base = InstalledBase {
                    reference: reference.clone(),
                    bytes: manifest_bytes.clone(),
                };
                let manifest = base.manifest()?;
                if state.head.commit_lsn != *head_lsn
                    || state.head.commit_digest != *head_digest
                    || manifest.identity != state.head.identity
                    || manifest.position.lsn > state.head.archived_lsn
                    || manifest.position.lsn <= state.head.base_lsn
                {
                    return Err("recovered base cut conflict".into());
                }
                state.head.base_lsn = manifest.position.lsn;
                state.head.base_manifest_digest = reference.digest;
                state.bases.push(base);
            }
            EventPayload::RequestCompleted { receipt, .. } => {
                let receipt = RequestReceipt::decode(receipt)?;
                let state = self.streams.get(&stream).ok_or("request has no stream")?;
                if receipt.commit_lsn != state.head.commit_lsn
                    || receipt.commit_digest != state.head.commit_digest
                    || receipt.writer_epoch != state.head.writer_epoch
                {
                    return Err("request receipt is not at replay cut".into());
                }
                self.insert_receipt(receipt)?;
            }
            EventPayload::ReceiptExpiryAdvanced { cutoff, .. } => {
                if *cutoff < self.expiry_cutoff {
                    return Err("recovery expiry cutoff regressed".into());
                }
                self.expiry_cutoff = *cutoff;
                self.receipts
                    .retain(|_, r| r.token.expires_at().is_ok_and(|expires| expires > *cutoff));
            }
        }
        self.cursor.seq = event.region_seq;
        self.cursor.event_digest = validated.digest();
        self.cursor.time = event.committed_at_micros;
        Ok(())
    }
    pub fn check_next(&self, commit: &ArchiveCommit) -> Result<(), String> {
        if commit.namespace != self.namespace
            || commit.revision != self.cursor.revision + 1
            || commit.first_seq != self.cursor.seq + 1
            || commit.previous_commit_digest != self.cursor.commit_digest
            || commit.previous_segment_digest != self.cursor.segment_digest
            || commit.first_previous_event_digest != self.cursor.event_digest
        {
            return Err("recovery archive chain conflict".into());
        }
        Ok(())
    }
    pub fn apply_archive(
        &mut self,
        commit: &ArchiveCommit,
        events: &[Vec<u8>],
    ) -> Result<(), String> {
        let _timing =
            crate::support::timing::Timer::start(crate::support::timing::Phase::RecoveryReplay);
        self.check_next(commit)?;
        // Derive the directory from exactly the same event prefix as heads/receipts.
        let extents = journal::segment_extents(commit, events)?;
        for bytes in events {
            self.apply_validated_event(&ValidatedRegionEvent::decode(bytes)?)?;
        }
        if self.cursor.seq != commit.last_seq
            || self.cursor.event_digest != commit.last_event_digest
        {
            return Err("recovery archive does not reach its declared cut".into());
        }
        for (stream, extent) in extents {
            let state = self
                .streams
                .get_mut(&stream)
                .ok_or("extent has no stream")?;
            if extent.last_lsn > state.head.retention.gc_floor {
                state.extents.push(extent);
            }
        }
        self.cursor.revision = commit.revision;
        self.cursor.commit_digest = digest(&commit.encode()?);
        self.cursor.segment_digest = commit.segment.digest;
        Ok(())
    }
    pub fn validate(&self) -> Result<(), String> {
        self.namespace.prefix()?;
        if self.cursor.time < 0
            || self.expiry_cutoff < 0
            || self.expiry_cutoff > self.cursor.time
            || (self.cursor.seq == 0) != (self.cursor.revision == 0)
            || (self.cursor.seq == 0) != self.streams.is_empty()
        {
            return Err("invalid recovery cut/counters".into());
        }
        for (stream, state) in &self.streams {
            let head = &state.head;
            head.validate()?;
            if StreamKeyV1::from(&head.identity) != *stream
                || head.identity.storage_shard_id != self.namespace.region_id
                || head.identity.shard_incarnation != self.namespace.incarnation
                || head.archived_lsn != head.commit_lsn
                || head.archived_commit_digest != head.commit_digest
                || state.empty_digest == [0; 32]
            {
                return Err("recovery stream identity/watermark mismatch".into());
            }
            let mut end = head.retention.gc_floor;
            for (index, extent) in state.extents.iter().enumerate() {
                if (if index == 0 {
                    extent.first_lsn > end.saturating_add(1) || extent.last_lsn <= end
                } else {
                    extent.first_lsn != end.saturating_add(1)
                }) || extent.last_lsn < extent.first_lsn
                    || extent.last_lsn > head.archived_lsn
                    || !extent.pages.is_valid()
                    || extent.index.length == 0
                    || extent.index.length > journal::MAX_FOOTER_BYTES as u64
                    || extent
                        .index
                        .offset
                        .checked_add(extent.index.length)
                        .is_none_or(|n| n > extent.segment.size)
                {
                    return Err("recovery extent coverage mismatch".into());
                }
                end = extent.last_lsn;
            }
            if end != head.archived_lsn {
                return Err("recovery extent directory stops before head".into());
            }
            let mut base_lsn = 0;
            let mut base_digest = state.empty_digest;
            for base in &state.bases {
                let manifest = base.manifest()?;
                if manifest.identity != head.identity
                    || manifest.position.lsn <= base_lsn
                    || manifest.position.lsn > head.base_lsn
                {
                    return Err("recovery base history conflict".into());
                }
                base_lsn = manifest.position.lsn;
                base_digest = base.reference.digest;
            }
            if base_lsn != head.base_lsn || base_digest != head.base_manifest_digest {
                return Err("recovery current base is missing".into());
            }
        }
        for receipt in self.receipts.values() {
            let head = &self
                .streams
                .get(&receipt.stream)
                .ok_or("recovery receipt has no stream")?
                .head;
            if receipt.commit_lsn > head.commit_lsn
                || receipt.writer_epoch > head.writer_epoch
                || receipt.completed_region_seq > self.cursor.seq
            {
                return Err("recovery receipt is ahead of head".into());
            }
        }
        Ok(())
    }
    pub fn encode(&self) -> Result<Vec<u8>, String> {
        self.validate()?;
        let mut w = Writer::versioned(b"GRREC002", 2);
        namespace(&mut w, &self.namespace)?;
        self.cursor.encode(&mut w);
        w.u64(self.expiry_cutoff as u64);
        w.u32(
            self.streams
                .len()
                .try_into()
                .map_err(|_| "too many recovery streams")?,
        );
        for (stream, state) in &self.streams {
            if StreamKeyV1::from(&state.head.identity) != *stream {
                return Err("recovery stream key mismatch".into());
            }
            w.blob(&state.head.encode_snapshot()?)?;
            w.raw(&state.empty_digest);
            w.u32(state.extents.len() as u32);
            for extent in &state.extents {
                w.blob(&extent.encode_recovery()?)?;
            }
            w.u32(state.bases.len() as u32);
            for base in &state.bases {
                reference(&mut w, &base.reference)?;
                w.blob(&base.bytes)?;
            }
            if w.0.len() > MAX_CHECKPOINT {
                return Err("recovery checkpoint exceeds limit".into());
            }
        }
        w.u32(self.receipts.len() as u32);
        let mut receipt_bytes = 0;
        for (key, receipt) in &self.receipts {
            if key != &(receipt.stream.clone(), receipt.token.id)
                || receipt.completed_region_seq > self.cursor.seq
                || receipt.token.expires_at()? <= self.expiry_cutoff
            {
                return Err("recovery receipt cut mismatch".into());
            }
            let bytes = receipt.encode()?;
            receipt_bytes += bytes.len() as u64;
            w.blob(&bytes)?;
        }
        if receipt_bytes > MAX_RECEIPT_BYTES
            || self.receipts.len() as u64 > MAX_RECEIPTS
            || w.0.len() > MAX_CHECKPOINT
        {
            return Err("recovery checkpoint exceeds budget".into());
        }
        Ok(w.0)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut r = Reader::versioned(bytes, b"GRREC002", MAX_CHECKPOINT, 2)?;
        let namespace = read_namespace(&mut r)?;
        let cursor = ArchiveCursor::decode(&mut r)?;
        let expiry_cutoff = r.u64()? as i64;
        let mut streams = BTreeMap::new();
        for _ in 0..count(&mut r)? {
            let head = ShardStateV1::decode_snapshot(r.blob(8192)?)?;
            let empty_digest = r.array()?;
            let mut extents = Vec::new();
            for _ in 0..count(&mut r)? {
                extents.push(ArchiveExtent::decode_recovery(r.blob(8192)?)?);
            }
            let mut bases = Vec::new();
            for _ in 0..count(&mut r)? {
                let reference = read_reference(&mut r)?;
                let bytes = r
                    .blob(crate::model::compaction::MAX_MANIFEST_BYTES as usize)?
                    .to_vec();
                let base = InstalledBase { reference, bytes };
                base.manifest()?;
                bases.push(base);
            }
            let stream = StreamKeyV1::from(&head.identity);
            if streams
                .insert(
                    stream,
                    RecoveredStream {
                        head,
                        empty_digest,
                        extents,
                        bases,
                    },
                )
                .is_some()
            {
                return Err("duplicate checkpoint stream".into());
            }
        }
        let mut receipts = BTreeMap::new();
        for _ in 0..count(&mut r)? {
            let receipt = RequestReceipt::decode(r.blob(8192)?)?;
            if receipts
                .insert((receipt.stream.clone(), receipt.token.id), receipt)
                .is_some()
            {
                return Err("duplicate checkpoint receipt".into());
            }
        }
        r.finish()?;
        let state = Self {
            namespace,
            cursor,
            streams,
            receipts,
            expiry_cutoff,
        };
        if state.encode()? != bytes {
            return Err("non-canonical recovery checkpoint".into());
        }
        Ok(state)
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryRoot {
    pub namespace: Namespace,
    pub generation: u64,
    pub checkpoint: ObjectRef,
    pub cursor: ArchiveCursor,
    pub previous: Option<ObjectRef>,
}
impl RecoveryRoot {
    pub fn encode(&self) -> Result<Vec<u8>, String> {
        if self.generation == 0 || self.cursor.seq == 0 {
            return Err("invalid RecoveryRoot cut".into());
        }
        let mut w = Writer::versioned(b"GRROOT02", 2);
        namespace(&mut w, &self.namespace)?;
        w.u64(self.generation);
        reference(&mut w, &self.checkpoint)?;
        self.cursor.encode(&mut w);
        match &self.previous {
            Some(r) => {
                w.u32(1);
                reference(&mut w, r)?;
            }
            None => w.u32(0),
        }
        if w.0.len() > MAX_ROOT {
            return Err("RecoveryRoot exceeds limit".into());
        }
        Ok(w.0)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut r = Reader::versioned(bytes, b"GRROOT02", MAX_ROOT, 2)?;
        let namespace = read_namespace(&mut r)?;
        let generation = r.u64()?;
        let checkpoint = read_reference(&mut r)?;
        let cursor = ArchiveCursor::decode(&mut r)?;
        let previous = match r.u32()? {
            0 => None,
            1 => Some(read_reference(&mut r)?),
            _ => return Err("invalid RecoveryRoot parent".into()),
        };
        r.finish()?;
        let v = Self {
            namespace,
            generation,
            checkpoint,
            cursor,
            previous,
        };
        if v.encode()? != bytes {
            return Err("non-canonical RecoveryRoot".into());
        }
        Ok(v)
    }
    pub fn reference(&self) -> Result<ObjectRef, String> {
        let bytes = self.encode()?;
        let fingerprint = digest(&bytes);
        Ok(ObjectRef {
            key: format!(
                "{}/recovery/roots/{}",
                self.namespace.prefix()?,
                hex::encode(fingerprint)
            ),
            size: bytes.len() as u64,
            digest: fingerprint,
        })
    }
}
pub fn pointer_key(namespace: &Namespace) -> Result<String, String> {
    Ok(format!("{}/refs/RECOVERY_ROOT", namespace.prefix()?))
}
pub fn encode_pointer(reference_: &ObjectRef) -> Result<Vec<u8>, String> {
    let mut w = Writer::versioned(b"GRRPTR02", 2);
    reference(&mut w, reference_)?;
    Ok(w.0)
}
pub fn decode_pointer(bytes: &[u8]) -> Result<ObjectRef, String> {
    let mut r = Reader::versioned(bytes, b"GRRPTR02", MAX_ROOT, 2)?;
    let v = read_reference(&mut r)?;
    r.finish()?;
    Ok(v)
}
pub fn checkpoint_reference(state: &RecoveryState, bytes: &[u8]) -> Result<ObjectRef, String> {
    let fingerprint = digest(bytes);
    Ok(ObjectRef {
        key: format!(
            "{}/recovery/checkpoints/{}",
            state.namespace.prefix()?,
            hex::encode(fingerprint)
        ),
        size: bytes.len() as u64,
        digest: fingerprint,
    })
}
