use sha2::{Digest, Sha256};

pub const ENVELOPE_SIZE: usize = 32;
const WAL_FRAME_HEADER_SIZE: usize = 24;
pub const MAX_RECORD_BYTES: usize = 64 * 1024 * 1024;
/// The hard bound keeps both the frozen checkpoint input and the active
/// generation finite when an operator delays an explicit checkpoint.
pub const MAX_CHECKPOINT_GENERATION_BYTES: u64 = 128 * 1024 * 1024;
/// Product limit for one logical SQLite database. The bound is evaluated from
/// the committed SQLite page size and page count, not from local sparse-file
/// allocation, so every protocol entry point enforces the same 100 GiB limit.
pub const MAX_LOGICAL_DATABASE_BYTES: u64 = 100 * 1024 * 1024 * 1024;
pub const CATALOG_FORMAT_VERSION: u32 = 3;
const WAL_RECORD_MAGIC: [u8; 8] = *b"WALTXN1\0";
const COMMAND_MAGIC: [u8; 8] = *b"RAFTCMD1";
const SNAPSHOT_MAGIC: [u8; 8] = *b"SHARDSN2";
const FORMAT_VERSION: u32 = 1;

pub fn validate_logical_database_size(page_size: u32, page_count: u32) -> Result<(), String> {
    if !(512..=65_536).contains(&page_size) || !page_size.is_power_of_two() {
        return Err("invalid SQLite page size".to_string());
    }
    if page_count == 0 {
        return Err("SQLite database must contain at least one page".to_string());
    }
    let logical_bytes = u64::from(page_size)
        .checked_mul(u64::from(page_count))
        .ok_or_else(|| "SQLite logical database size overflow".to_string())?;
    if logical_bytes > MAX_LOGICAL_DATABASE_BYTES {
        return Err(format!(
            "SQLite database exceeds the {} byte product limit",
            MAX_LOGICAL_DATABASE_BYTES
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WalIdentityV1 {
    pub tenant_id: String,
    pub db_id: String,
    pub timeline_id: String,
    pub storage_shard_id: u64,
    pub shard_incarnation: u64,
    pub placement_epoch: u64,
}

/// Stable logical stream identity. Routing fields deliberately do not belong
/// to this key: a placement move must not create another database state entry.
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct StreamKeyV1 {
    pub tenant_id: String,
    pub db_id: String,
    pub timeline_id: String,
}

/// Canonical immutable catalog commit persisted as `rN.json` in object
/// storage. Region Raft stores the exact serialized bytes and verifies this
/// schema so a decision id cannot be an opaque, caller-invented digest.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogCommitV1 {
    pub format_version: u32,
    pub revision: u64,
    pub previous_revision: Option<u64>,
    pub previous_commit_key: Option<String>,
    pub previous_commit_sha256: Option<String>,
    pub manifest_key: String,
    pub manifest_sha256: String,
    pub archived_lsn: u64,
    pub archived_commit_digest: String,
}

pub fn stream_object_namespace(identity: &WalIdentityV1) -> String {
    stream_key_object_namespace(&StreamKeyV1::from(identity))
}

pub fn stream_key_object_namespace(stream: &StreamKeyV1) -> String {
    let mut tenant_hasher = Sha256::new();
    tenant_hasher.update(b"granatum-tenant-namespace-v1\0");
    tenant_hasher.update((stream.tenant_id.len() as u64).to_be_bytes());
    tenant_hasher.update(stream.tenant_id.as_bytes());
    let tenant_digest: [u8; 32] = tenant_hasher.finalize().into();
    let stream_digest = stream.digest();
    format!(
        "tenants/{}/streams/{}",
        hex::encode(tenant_digest),
        hex::encode(stream_digest)
    )
}

pub fn catalog_commit_object_key(identity: &WalIdentityV1, revision: u64) -> String {
    format!(
        "{}/catalog/commits/r{revision:020}.json",
        stream_object_namespace(identity)
    )
}

pub fn manifest_object_key(identity: &WalIdentityV1, digest: [u8; 32]) -> String {
    format!(
        "{}/manifests/{}.json",
        stream_object_namespace(identity),
        hex::encode(digest)
    )
}

impl StreamKeyV1 {
    pub fn validate(&self) -> Result<(), String> {
        let mut total = 0usize;
        for (name, value) in [
            ("tenant_id", &self.tenant_id),
            ("db_id", &self.db_id),
            ("timeline_id", &self.timeline_id),
        ] {
            if value.is_empty() || value.len() > 255 {
                return Err(format!("invalid {name}"));
            }
            total = total.saturating_add(value.len());
        }
        if total > 1024 {
            return Err("stream key exceeds 1 KiB".to_string());
        }
        Ok(())
    }

    pub fn digest(&self) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(b"granatum-stream-key-v1\0");
        for value in [&self.tenant_id, &self.db_id, &self.timeline_id] {
            hasher.update((value.len() as u64).to_be_bytes());
            hasher.update(value.as_bytes());
        }
        hasher.finalize().into()
    }
}

impl From<&WalIdentityV1> for StreamKeyV1 {
    fn from(identity: &WalIdentityV1) -> Self {
        Self {
            tenant_id: identity.tenant_id.clone(),
            db_id: identity.db_id.clone(),
            timeline_id: identity.timeline_id.clone(),
        }
    }
}

impl WalIdentityV1 {
    pub fn validate(&self) -> Result<(), String> {
        StreamKeyV1::from(self).validate()?;
        if self.storage_shard_id == 0 || self.shard_incarnation == 0 || self.placement_epoch == 0 {
            return Err("identity epochs must be positive".to_string());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WalFrameV1 {
    pub frame_no: u32,
    pub page_no: u32,
    pub frame_header: [u8; 24],
    pub page_bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WalTxnRecordV1 {
    pub identity: WalIdentityV1,
    pub writer_epoch: u64,
    pub wal_generation: u64,
    pub previous_lsn: u64,
    pub commit_lsn: u64,
    pub commit_timestamp_micros: i64,
    pub page_size: u32,
    pub start_frame: u32,
    pub end_frame: u32,
    pub db_size_after_commit: u32,
    pub committed_wal_end_offset: u64,
    pub wal_magic: u32,
    pub wal_salt: [u8; 8],
    pub checksum_start: [u32; 2],
    pub checksum_end: [u32; 2],
    pub wal_header: [u8; 32],
    pub frames: Vec<WalFrameV1>,
    pub request_id: [u8; 16],
    pub request_digest: [u8; 32],
}

impl WalTxnRecordV1 {
    #[allow(clippy::too_many_arguments)]
    pub fn from_capture(
        identity: WalIdentityV1,
        writer_epoch: u64,
        wal_generation: u64,
        previous_lsn: u64,
        commit_lsn: u64,
        commit_timestamp_micros: i64,
        start_frame: u32,
        end_frame: u32,
        page_size: u32,
        db_size_after_commit: u32,
        checksum_start: [u32; 2],
        payload: &[u8],
    ) -> Result<Self, String> {
        if payload.len() < 32 {
            return Err("captured WAL is missing its header".to_string());
        }
        let mut wal_header = [0_u8; 32];
        wal_header.copy_from_slice(&payload[..32]);
        let wal_magic = u32::from_be_bytes(wal_header[0..4].try_into().unwrap());
        let mut wal_salt = [0_u8; 8];
        wal_salt.copy_from_slice(&wal_header[16..24]);
        let frame_size = 24_usize
            .checked_add(page_size as usize)
            .ok_or_else(|| "WAL frame size overflow".to_string())?;
        let frame_count = end_frame
            .checked_sub(start_frame)
            .and_then(|value| value.checked_add(1))
            .ok_or_else(|| "invalid WAL frame range".to_string())?
            as usize;
        let expected = 32_usize
            .checked_add(
                frame_count
                    .checked_mul(frame_size)
                    .ok_or_else(|| "captured WAL length overflow".to_string())?,
            )
            .ok_or_else(|| "captured WAL length overflow".to_string())?;
        if payload.len() != expected {
            return Err("captured WAL length does not match its frame range".to_string());
        }
        let mut frames = Vec::with_capacity(frame_count);
        for index in 0..frame_count {
            let offset = 32 + index * frame_size;
            let mut frame_header = [0_u8; 24];
            frame_header.copy_from_slice(&payload[offset..offset + 24]);
            frames.push(WalFrameV1 {
                frame_no: start_frame + index as u32,
                page_no: u32::from_be_bytes(frame_header[0..4].try_into().unwrap()),
                frame_header,
                page_bytes: payload[offset + 24..offset + frame_size].to_vec(),
            });
        }
        let last = frames
            .last()
            .ok_or_else(|| "WAL transaction contains no frames".to_string())?;
        let checksum_end = [
            u32::from_be_bytes(last.frame_header[16..20].try_into().unwrap()),
            u32::from_be_bytes(last.frame_header[20..24].try_into().unwrap()),
        ];
        let committed_wal_end_offset = 32_u64
            .checked_add(
                u64::from(end_frame)
                    .checked_mul(frame_size as u64)
                    .ok_or_else(|| "committed WAL offset overflow".to_string())?,
            )
            .ok_or_else(|| "committed WAL offset overflow".to_string())?;
        let record = Self {
            identity,
            writer_epoch,
            wal_generation,
            previous_lsn,
            commit_lsn,
            commit_timestamp_micros,
            page_size,
            start_frame,
            end_frame,
            db_size_after_commit,
            committed_wal_end_offset,
            wal_magic,
            wal_salt,
            checksum_start,
            checksum_end,
            wal_header,
            frames,
            request_id: [0; 16],
            request_digest: [0; 32],
        };
        record.validate()?;
        Ok(record)
    }

    pub fn validate(&self) -> Result<(), String> {
        self.identity.validate()?;
        if self.writer_epoch == 0 || self.wal_generation == 0 {
            return Err("writer and WAL generation must be positive".to_string());
        }
        if self.commit_lsn != self.previous_lsn.saturating_add(1) {
            return Err("WAL transaction LSN is not contiguous".to_string());
        }
        if !(512..=65_536).contains(&self.page_size) || !self.page_size.is_power_of_two() {
            return Err("invalid SQLite page size".to_string());
        }
        if !matches!(self.wal_magic, 0x377f_0682 | 0x377f_0683)
            || u32::from_be_bytes(self.wal_header[0..4].try_into().unwrap()) != self.wal_magic
        {
            return Err("invalid SQLite WAL magic".to_string());
        }
        let checksum_big_endian = self.wal_magic & 1 != 0;
        let mut header_checksum = (0_u32, 0_u32);
        wal_checksum_update(
            &self.wal_header[..24],
            checksum_big_endian,
            &mut header_checksum,
        )?;
        let declared_header_checksum = (
            u32::from_be_bytes(self.wal_header[24..28].try_into().unwrap()),
            u32::from_be_bytes(self.wal_header[28..32].try_into().unwrap()),
        );
        if header_checksum != declared_header_checksum {
            return Err("invalid SQLite WAL header checksum".to_string());
        }
        let header_page_size = u32::from_be_bytes(self.wal_header[8..12].try_into().unwrap());
        let header_page_size = if header_page_size == 1 {
            65_536
        } else {
            header_page_size
        };
        if header_page_size != self.page_size || self.wal_header[16..24] != self.wal_salt {
            return Err("WAL header disagrees with record metadata".to_string());
        }
        let frame_count =
            self.end_frame
                .checked_sub(self.start_frame)
                .and_then(|value| value.checked_add(1))
                .ok_or_else(|| "invalid WAL frame range".to_string())? as usize;
        if frame_count == 0 || frame_count != self.frames.len() {
            return Err("WAL frame count mismatch".to_string());
        }
        let mut rolling_checksum = (self.checksum_start[0], self.checksum_start[1]);
        for (index, frame) in self.frames.iter().enumerate() {
            if frame.frame_no != self.start_frame + index as u32
                || frame.page_no == 0
                || frame.page_bytes.len() != self.page_size as usize
                || frame.frame_header[8..16] != self.wal_salt
            {
                return Err("invalid WAL frame metadata".to_string());
            }
            if u32::from_be_bytes(frame.frame_header[0..4].try_into().unwrap()) != frame.page_no {
                return Err("WAL frame page number mismatch".to_string());
            }
            wal_checksum_update(
                &frame.frame_header[..8],
                checksum_big_endian,
                &mut rolling_checksum,
            )?;
            wal_checksum_update(
                &frame.page_bytes,
                checksum_big_endian,
                &mut rolling_checksum,
            )?;
            let declared_frame_checksum = (
                u32::from_be_bytes(frame.frame_header[16..20].try_into().unwrap()),
                u32::from_be_bytes(frame.frame_header[20..24].try_into().unwrap()),
            );
            if rolling_checksum != declared_frame_checksum {
                return Err("invalid SQLite WAL frame checksum chain".to_string());
            }
        }
        let last = self.frames.last().unwrap();
        let last_db_size = u32::from_be_bytes(last.frame_header[4..8].try_into().unwrap());
        if self.db_size_after_commit == 0 || last_db_size != self.db_size_after_commit {
            return Err("last WAL frame is not the declared commit frame".to_string());
        }
        validate_logical_database_size(self.page_size, self.db_size_after_commit)?;
        let expected_checksum_end = [
            u32::from_be_bytes(last.frame_header[16..20].try_into().unwrap()),
            u32::from_be_bytes(last.frame_header[20..24].try_into().unwrap()),
        ];
        if self.checksum_end != expected_checksum_end {
            return Err("WAL checksum endpoint mismatch".to_string());
        }
        if self.start_frame == 1 {
            let header_checksum = [
                u32::from_be_bytes(self.wal_header[24..28].try_into().unwrap()),
                u32::from_be_bytes(self.wal_header[28..32].try_into().unwrap()),
            ];
            if self.checksum_start != header_checksum {
                return Err("first WAL record has an invalid checksum start".to_string());
            }
        }
        let expected_end = 32_u64 + u64::from(self.end_frame) * (24 + u64::from(self.page_size));
        if self.committed_wal_end_offset != expected_end {
            return Err("committed WAL end offset mismatch".to_string());
        }
        match (self.request_id == [0; 16], self.request_digest == [0; 32]) {
            (true, true) => {}
            (true, false) | (false, true) => {
                return Err("incomplete WAL request identity".to_string())
            }
            (false, false) => {
                if self.request_id != self.expected_request_id()
                    || self.request_digest != self.content_digest()?
                {
                    return Err("invalid WAL request identity or digest".to_string());
                }
            }
        }
        Ok(())
    }

    pub fn assign_request_identity(&mut self) -> Result<(), String> {
        self.request_id = [0; 16];
        self.request_digest = [0; 32];
        self.request_id = self.expected_request_id();
        self.request_digest = self.content_digest()?;
        self.validate()
    }

    fn expected_request_id(&self) -> [u8; 16] {
        let mut hasher = Sha256::new();
        hasher.update(b"granatum-commit-request-v1\0");
        for value in [
            self.identity.tenant_id.as_str(),
            self.identity.db_id.as_str(),
            self.identity.timeline_id.as_str(),
        ] {
            hasher.update((value.len() as u64).to_be_bytes());
            hasher.update(value.as_bytes());
        }
        for value in [
            self.identity.storage_shard_id,
            self.identity.shard_incarnation,
            self.writer_epoch,
            self.wal_generation,
            self.commit_lsn,
        ] {
            hasher.update(value.to_be_bytes());
        }
        hasher.finalize()[..16].try_into().unwrap()
    }

    fn content_digest(&self) -> Result<[u8; 32], String> {
        let mut canonical = self.clone();
        // Routing placement and wall-clock observation may change while the
        // same logical WAL commit is retried. They must not change its
        // idempotency digest.
        canonical.identity.placement_epoch = 1;
        canonical.commit_timestamp_micros = 0;
        canonical.request_id = [0; 16];
        canonical.request_digest = [0; 32];
        Ok(Sha256::digest(canonical.encode()?).into())
    }

    fn encoded_prefix(&self) -> Result<Vec<u8>, String> {
        let mut body = Vec::new();
        put_identity(&mut body, &self.identity)?;
        put_u64(&mut body, self.writer_epoch);
        put_u64(&mut body, self.wal_generation);
        put_u64(&mut body, self.previous_lsn);
        put_u64(&mut body, self.commit_lsn);
        put_i64(&mut body, self.commit_timestamp_micros);
        put_u32(&mut body, self.page_size);
        put_u32(&mut body, self.start_frame);
        put_u32(&mut body, self.end_frame);
        put_u32(&mut body, self.db_size_after_commit);
        put_u64(&mut body, self.committed_wal_end_offset);
        put_u32(&mut body, self.wal_magic);
        body.extend_from_slice(&self.wal_salt);
        put_u32(&mut body, self.checksum_start[0]);
        put_u32(&mut body, self.checksum_start[1]);
        put_u32(&mut body, self.checksum_end[0]);
        put_u32(&mut body, self.checksum_end[1]);
        body.extend_from_slice(&self.wal_header);
        body.extend_from_slice(&self.request_id);
        body.extend_from_slice(&self.request_digest);
        put_u32(&mut body, self.frames.len() as u32);
        Ok(body)
    }

    /// Offsets point directly into encode() output; the prefix has one source of truth.
    pub fn encoded_page_offsets(&self) -> Result<Vec<u64>, String> {
        self.validate()?;
        let prefix = ENVELOPE_SIZE + self.encoded_prefix()?.len();
        let stride = 4 + WAL_FRAME_HEADER_SIZE + self.page_size as usize;
        Ok((0..self.frames.len())
            .map(|index| (prefix + index * stride + 4 + WAL_FRAME_HEADER_SIZE) as u64)
            .collect())
    }

    pub fn encode(&self) -> Result<Vec<u8>, String> {
        self.validate()?;
        let mut body = self.encoded_prefix()?;
        for frame in &self.frames {
            put_u32(&mut body, frame.frame_no);
            body.extend_from_slice(&frame.frame_header);
            body.extend_from_slice(&frame.page_bytes);
        }
        encode_envelope(WAL_RECORD_MAGIC, &body)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let body = decode_envelope(bytes, WAL_RECORD_MAGIC)?;
        let mut cursor = Cursor::new(body);
        let identity = read_identity(&mut cursor)?;
        let writer_epoch = cursor.u64()?;
        let wal_generation = cursor.u64()?;
        let previous_lsn = cursor.u64()?;
        let commit_lsn = cursor.u64()?;
        let commit_timestamp_micros = cursor.i64()?;
        let page_size = cursor.u32()?;
        let start_frame = cursor.u32()?;
        let end_frame = cursor.u32()?;
        let db_size_after_commit = cursor.u32()?;
        let committed_wal_end_offset = cursor.u64()?;
        let wal_magic = cursor.u32()?;
        let wal_salt = cursor.array()?;
        let checksum_start = [cursor.u32()?, cursor.u32()?];
        let checksum_end = [cursor.u32()?, cursor.u32()?];
        let wal_header = cursor.array()?;
        let request_id = cursor.array()?;
        let request_digest = cursor.array()?;
        let frame_count = cursor.u32()? as usize;
        if frame_count > MAX_RECORD_BYTES / 512 {
            return Err("WAL record declares too many frames".to_string());
        }
        let mut frames = Vec::with_capacity(frame_count);
        for _ in 0..frame_count {
            let frame_no = cursor.u32()?;
            let frame_header: [u8; 24] = cursor.array()?;
            let page_no = u32::from_be_bytes(frame_header[0..4].try_into().unwrap());
            let page_bytes = cursor.bytes(page_size as usize)?.to_vec();
            frames.push(WalFrameV1 {
                frame_no,
                page_no,
                frame_header,
                page_bytes,
            });
        }
        cursor.finish()?;
        let record = Self {
            identity,
            writer_epoch,
            wal_generation,
            previous_lsn,
            commit_lsn,
            commit_timestamp_micros,
            page_size,
            start_frame,
            end_frame,
            db_size_after_commit,
            committed_wal_end_offset,
            wal_magic,
            wal_salt,
            checksum_start,
            checksum_end,
            wal_header,
            frames,
            request_id,
            request_digest,
        };
        record.validate()?;
        Ok(record)
    }

    pub fn digest(&self) -> Result<[u8; 32], String> {
        Ok(Sha256::digest(self.encode()?).into())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RaftCommandV1 {
    CommitWal(Box<WalTxnRecordV1>),
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct FrozenGenerationV1 {
    pub wal_generation: u64,
    pub start_lsn: u64,
    pub end_lsn: u64,
    pub end_commit_digest: [u8; 32],
    pub writer_epoch: u64,
    pub page_size: u32,
    pub logical_page_count: u32,
    pub command_bytes: u64,
}

impl FrozenGenerationV1 {
    pub fn validate(&self) -> Result<(), String> {
        if self.wal_generation == 0
            || self.start_lsn >= self.end_lsn
            || self.end_commit_digest == [0; 32]
            || self.writer_epoch == 0
            || self.command_bytes == 0
            || self.command_bytes > MAX_CHECKPOINT_GENERATION_BYTES
        {
            return Err("frozen WAL generation contains invalid metadata".to_string());
        }
        validate_logical_database_size(self.page_size, self.logical_page_count)
    }
}

impl RaftCommandV1 {
    pub fn encode(&self) -> Result<Vec<u8>, String> {
        let mut body = Vec::new();
        match self {
            Self::CommitWal(record) => {
                put_u32(&mut body, 1);
                put_blob(&mut body, &record.encode()?)?;
            }
        }
        encode_envelope(COMMAND_MAGIC, &body)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let body = decode_envelope(bytes, COMMAND_MAGIC)?;
        let mut cursor = Cursor::new(body);
        let command = match cursor.u32()? {
            1 => Self::CommitWal(Box::new(WalTxnRecordV1::decode(cursor.blob()?)?)),
            value => return Err(format!("unknown Raft command type {value}")),
        };
        cursor.finish()?;
        Ok(command)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ShardStateV1 {
    pub identity: WalIdentityV1,
    pub base_lsn: u64,
    pub archived_lsn: u64,
    pub commit_lsn: u64,
    pub writer_epoch: u64,
    pub wal_generation: u64,
    pub generation_start_lsn: u64,
    pub generation_start_page_count: u32,
    pub wal_session_command_bytes: u64,
    pub generation_command_bytes: u64,
    pub frozen_generation: Option<FrozenGenerationV1>,
    pub last_frame: u32,
    pub wal_salt: [u8; 8],
    pub checksum_end: [u32; 2],
    pub page_size: u32,
    pub logical_page_count: u32,
    pub commit_digest: [u8; 32],
    pub archived_commit_digest: [u8; 32],
    pub base_manifest_digest: [u8; 32],
}

impl ShardStateV1 {
    pub fn new(identity: WalIdentityV1) -> Result<Self, String> {
        identity.validate()?;
        Ok(Self {
            identity,
            base_lsn: 0,
            archived_lsn: 0,
            commit_lsn: 0,
            writer_epoch: 1,
            wal_generation: 1,
            generation_start_lsn: 0,
            generation_start_page_count: 0,
            wal_session_command_bytes: 0,
            generation_command_bytes: 0,
            frozen_generation: None,
            last_frame: 0,
            wal_salt: [0; 8],
            checksum_end: [0; 2],
            page_size: 0,
            logical_page_count: 0,
            commit_digest: [0; 32],
            archived_commit_digest: [0; 32],
            base_manifest_digest: [0; 32],
        })
    }

    pub fn retained_floor_lsn(&self) -> u64 {
        self.base_lsn
            .max(self.archived_lsn.min(self.generation_start_lsn))
    }

    pub fn apply(&mut self, command: &RaftCommandV1) -> Result<(), String> {
        match command {
            RaftCommandV1::CommitWal(record) => {
                let command_bytes = command.encode()?.len();
                self.commit_wal(record, command_bytes)
            }
        }
    }

    pub(crate) fn apply_encoded_commit(
        &mut self,
        record: &WalTxnRecordV1,
        command_bytes: usize,
    ) -> Result<(), String> {
        self.commit_wal(record, command_bytes)
    }

    pub fn freeze_generation(
        &mut self,
        expected_head_lsn: u64,
        expected_head_commit_digest: [u8; 32],
        new_generation: u64,
    ) -> Result<FrozenGenerationV1, String> {
        if let Some(frozen) = &self.frozen_generation {
            if frozen.end_lsn == expected_head_lsn
                && frozen.end_commit_digest == expected_head_commit_digest
                && self.wal_generation == new_generation
            {
                return Ok(frozen.clone());
            }
            return Err("another WAL generation is already frozen".to_string());
        }
        if self.base_lsn != self.archived_lsn
            || self.commit_lsn == self.base_lsn
            || self.commit_lsn != expected_head_lsn
            || self.commit_digest != expected_head_commit_digest
            || new_generation != self.wal_generation.saturating_add(1)
            || self.generation_command_bytes == 0
        {
            return Err(
                "freeze requires the current unarchived generation head and next generation"
                    .to_string(),
            );
        }
        let frozen = FrozenGenerationV1 {
            wal_generation: self.wal_generation,
            // Storage compaction always consumes the complete interval since
            // the installed base. Local WAL session rotations are independent
            // and may have advanced generation_start_lsn many times.
            start_lsn: self.base_lsn,
            end_lsn: self.commit_lsn,
            end_commit_digest: self.commit_digest,
            writer_epoch: self.writer_epoch,
            page_size: self.page_size,
            logical_page_count: self.logical_page_count,
            command_bytes: self.generation_command_bytes,
        };
        frozen.validate()?;
        self.frozen_generation = Some(frozen.clone());
        self.wal_generation = new_generation;
        self.generation_start_lsn = self.commit_lsn;
        self.generation_start_page_count = self.logical_page_count;
        self.wal_session_command_bytes = 0;
        self.generation_command_bytes = 0;
        self.last_frame = 0;
        self.wal_salt = [0; 8];
        self.checksum_end = [0; 2];
        self.validate()?;
        Ok(frozen)
    }

    /// Start a fresh local SQLite WAL session without archiving or compacting
    /// the retained Region journal. This is a cheap metadata transition used
    /// only between SQLite connections, after the old WAL/SHM handles closed.
    pub fn rotate_wal_session(
        &mut self,
        expected_head_lsn: u64,
        expected_head_commit_digest: [u8; 32],
    ) -> Result<u64, String> {
        if self.frozen_generation.is_some() {
            return Err(
                "cannot rotate the active WAL while compaction publication is pending".to_string(),
            );
        }
        if self.commit_lsn == self.generation_start_lsn {
            if self.commit_lsn == expected_head_lsn
                && self.commit_digest == expected_head_commit_digest
            {
                return Ok(self.generation_start_lsn);
            }
            return Err("the active WAL session is already empty".to_string());
        }
        if self.commit_lsn != expected_head_lsn || self.commit_digest != expected_head_commit_digest
        {
            return Err("WAL session rotation does not match the current Region head".to_string());
        }
        self.generation_start_lsn = self.commit_lsn;
        self.generation_start_page_count = self.logical_page_count;
        self.wal_session_command_bytes = 0;
        self.last_frame = 0;
        self.wal_salt = [0; 8];
        self.checksum_end = [0; 2];
        self.validate()?;
        Ok(self.generation_start_lsn)
    }

    pub fn install_frozen_checkpoint(
        &mut self,
        manifest_digest: [u8; 32],
    ) -> Result<FrozenGenerationV1, String> {
        let frozen = self
            .frozen_generation
            .clone()
            .ok_or_else(|| "database has no frozen WAL generation".to_string())?;
        if manifest_digest == [0; 32]
            || frozen.start_lsn != self.base_lsn
            || frozen.end_lsn > self.generation_start_lsn
            || frozen.wal_generation >= self.wal_generation
        {
            return Err("frozen checkpoint does not match the active Region base".to_string());
        }
        self.base_lsn = frozen.end_lsn;
        self.archived_lsn = frozen.end_lsn;
        self.archived_commit_digest = frozen.end_commit_digest;
        self.base_manifest_digest = manifest_digest;
        self.frozen_generation = None;
        self.validate()?;
        Ok(frozen)
    }

    pub fn initialize_base(
        &mut self,
        manifest_digest: [u8; 32],
        page_size: u32,
        logical_page_count: u32,
    ) -> Result<(), String> {
        if manifest_digest == [0; 32]
            || !(512..=65_536).contains(&page_size)
            || !page_size.is_power_of_two()
            || logical_page_count != 1
        {
            return Err(
                "EmptyBase requires a digest, a valid SQLite page size, and one page".to_string(),
            );
        }
        if self.base_lsn != 0 || self.archived_lsn != 0 || self.commit_lsn != 0 {
            return Err("EmptyBase can only initialize a Region at LSN 0".to_string());
        }
        if self.base_manifest_digest == manifest_digest
            && self.page_size == page_size
            && self.logical_page_count == logical_page_count
        {
            return Ok(());
        }
        if self.base_manifest_digest != [0; 32]
            || self.page_size != 0
            || self.logical_page_count != 0
        {
            return Err("EmptyBase conflicts with the initialized Region base".to_string());
        }
        self.base_manifest_digest = manifest_digest;
        self.page_size = page_size;
        self.logical_page_count = logical_page_count;
        self.generation_start_page_count = logical_page_count;
        self.validate()
    }

    fn commit_wal(&mut self, record: &WalTxnRecordV1, command_bytes: usize) -> Result<(), String> {
        record.validate()?;
        let next_generation_bytes = self
            .generation_command_bytes
            .checked_add(command_bytes as u64)
            .ok_or_else(|| "WAL generation byte budget overflow".to_string())?;
        let next_session_bytes = self
            .wal_session_command_bytes
            .checked_add(command_bytes as u64)
            .ok_or_else(|| "WAL session byte budget overflow".to_string())?;
        if command_bytes == 0 || next_session_bytes > MAX_CHECKPOINT_GENERATION_BYTES {
            return Err(format!(
                "WAL session requires rotation before exceeding {} bytes",
                MAX_CHECKPOINT_GENERATION_BYTES
            ));
        }
        if self.commit_lsn == 0 && self.base_manifest_digest == [0; 32] {
            return Err("Region has no authoritative EmptyBase manifest".to_string());
        }
        if record.identity != self.identity {
            return Err("CommitWal stream identity mismatch".to_string());
        }
        if record.writer_epoch != self.writer_epoch {
            return Err(format!(
                "CommitWal writer epoch {} does not match {}",
                record.writer_epoch, self.writer_epoch
            ));
        }
        if record.wal_generation != self.wal_generation {
            return Err(format!(
                "CommitWal generation {} does not match {}",
                record.wal_generation, self.wal_generation
            ));
        }
        if record.previous_lsn != self.commit_lsn
            || record.commit_lsn != self.commit_lsn.saturating_add(1)
        {
            return Err(format!(
                "CommitWal LSN {} -> {} does not follow Region head {}",
                record.previous_lsn, record.commit_lsn, self.commit_lsn
            ));
        }
        if self.last_frame == 0 {
            if record.start_frame != 1 {
                return Err("first transaction in a generation must start at frame 1".to_string());
            }
        } else if record.start_frame != self.last_frame + 1
            || record.wal_salt != self.wal_salt
            || record.checksum_start != self.checksum_end
        {
            return Err("CommitWal does not continue the active WAL chain".to_string());
        }
        if self.page_size != 0 && record.page_size != self.page_size {
            return Err(format!(
                "CommitWal page size {} does not match Region page size {}",
                record.page_size, self.page_size
            ));
        }
        let digest = record.digest()?;
        self.commit_lsn = record.commit_lsn;
        self.commit_digest = digest;
        self.wal_session_command_bytes = next_session_bytes;
        self.generation_command_bytes = next_generation_bytes;
        self.last_frame = record.end_frame;
        self.wal_salt = record.wal_salt;
        self.checksum_end = record.checksum_end;
        self.page_size = record.page_size;
        self.logical_page_count = record.db_size_after_commit;
        self.validate()
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.page_size == 0 {
            if self.generation_start_page_count != 0 {
                return Err("uninitialized session has page geometry".into());
            }
        } else {
            validate_logical_database_size(self.page_size, self.generation_start_page_count)?;
        }

        self.identity.validate()?;
        if self.base_lsn > self.archived_lsn || self.archived_lsn > self.commit_lsn {
            return Err("three-watermark invariant violated".to_string());
        }
        if self.generation_start_lsn < self.base_lsn
            || self.generation_start_lsn > self.commit_lsn
            || self.wal_session_command_bytes > MAX_CHECKPOINT_GENERATION_BYTES
            || (self.generation_start_lsn == self.commit_lsn && self.wal_session_command_bytes != 0)
            || (self.generation_start_lsn < self.commit_lsn && self.wal_session_command_bytes == 0)
        {
            return Err("WAL generation byte budget disagrees with Region watermarks".to_string());
        }
        if let Some(frozen) = &self.frozen_generation {
            frozen.validate()?;
            if self.base_lsn != self.archived_lsn
                || frozen.start_lsn != self.base_lsn
                || frozen.end_lsn > self.generation_start_lsn
                || frozen.end_lsn > self.commit_lsn
                || frozen.end_commit_digest == [0; 32]
                || frozen.writer_epoch != self.writer_epoch
                || frozen.wal_generation >= self.wal_generation
                || frozen.page_size != self.page_size
                || (frozen.end_lsn == self.commit_lsn
                    && frozen.end_commit_digest != self.commit_digest)
            {
                return Err("frozen WAL generation disagrees with Region state".to_string());
            }
        }
        if self.commit_lsn == 0 {
            let uninitialized = self.page_size == 0
                && self.logical_page_count == 0
                && self.base_manifest_digest == [0; 32];
            let initialized = (512..=65_536).contains(&self.page_size)
                && self.page_size.is_power_of_two()
                && self.logical_page_count == 1
                && self.base_manifest_digest != [0; 32];
            if !uninitialized && !initialized {
                return Err("empty Region has invalid EmptyBase state".to_string());
            }
        } else {
            if self.page_size == 0 || self.logical_page_count == 0 {
                return Err("non-empty Region is missing page geometry".to_string());
            }
            validate_logical_database_size(self.page_size, self.logical_page_count)?;
        }
        Ok(())
    }

    pub fn encode_snapshot(&self) -> Result<Vec<u8>, String> {
        self.validate()?;
        let mut body = Vec::new();
        put_identity(&mut body, &self.identity)?;
        for value in [
            self.base_lsn,
            self.archived_lsn,
            self.commit_lsn,
            self.writer_epoch,
            self.wal_generation,
            self.generation_start_lsn,
            self.wal_session_command_bytes,
            self.generation_command_bytes,
        ] {
            put_u64(&mut body, value);
        }
        match &self.frozen_generation {
            Some(frozen) => {
                put_u32(&mut body, 1);
                put_u64(&mut body, frozen.wal_generation);
                put_u64(&mut body, frozen.start_lsn);
                put_u64(&mut body, frozen.end_lsn);
                body.extend_from_slice(&frozen.end_commit_digest);
                put_u64(&mut body, frozen.writer_epoch);
                put_u32(&mut body, frozen.page_size);
                put_u32(&mut body, frozen.logical_page_count);
                put_u64(&mut body, frozen.command_bytes);
            }
            None => put_u32(&mut body, 0),
        }
        put_u32(&mut body, self.last_frame);
        body.extend_from_slice(&self.wal_salt);
        put_u32(&mut body, self.checksum_end[0]);
        put_u32(&mut body, self.checksum_end[1]);
        put_u32(&mut body, self.page_size);
        put_u32(&mut body, self.logical_page_count);
        body.extend_from_slice(&self.commit_digest);
        body.extend_from_slice(&self.archived_commit_digest);
        body.extend_from_slice(&self.base_manifest_digest);
        encode_envelope(SNAPSHOT_MAGIC, &body)
    }

    pub fn decode_snapshot(bytes: &[u8]) -> Result<Self, String> {
        let body = decode_envelope(bytes, SNAPSHOT_MAGIC)?;
        let mut cursor = Cursor::new(body);
        let identity = read_identity(&mut cursor)?;
        let base_lsn = cursor.u64()?;
        let archived_lsn = cursor.u64()?;
        let commit_lsn = cursor.u64()?;
        let writer_epoch = cursor.u64()?;
        let wal_generation = cursor.u64()?;
        let generation_start_lsn = cursor.u64()?;
        let generation_start_page_count = cursor.u32()?;
        let wal_session_command_bytes = cursor.u64()?;
        let generation_command_bytes = cursor.u64()?;
        let frozen_generation = match cursor.u32()? {
            0 => None,
            1 => Some(FrozenGenerationV1 {
                wal_generation: cursor.u64()?,
                start_lsn: cursor.u64()?,
                end_lsn: cursor.u64()?,
                end_commit_digest: cursor.array()?,
                writer_epoch: cursor.u64()?,
                page_size: cursor.u32()?,
                logical_page_count: cursor.u32()?,
                command_bytes: cursor.u64()?,
            }),
            value => return Err(format!("unknown frozen generation marker {value}")),
        };
        let last_frame = cursor.u32()?;
        let wal_salt = cursor.array()?;
        let checksum_end = [cursor.u32()?, cursor.u32()?];
        let page_size = cursor.u32()?;
        let logical_page_count = cursor.u32()?;
        let commit_digest = cursor.array()?;
        let archived_commit_digest = cursor.array()?;
        let base_manifest_digest = cursor.array()?;
        cursor.finish()?;
        let state = Self {
            identity,
            base_lsn,
            archived_lsn,
            commit_lsn,
            writer_epoch,
            wal_generation,
            generation_start_lsn,
            generation_start_page_count,
            wal_session_command_bytes,
            generation_command_bytes,
            frozen_generation,
            last_frame,
            wal_salt,
            checksum_end,
            page_size,
            logical_page_count,
            commit_digest,
            archived_commit_digest,
            base_manifest_digest,
        };
        state.validate()?;
        Ok(state)
    }
}

pub fn framed_len(header: &[u8], expected_magic: [u8; 8]) -> Result<usize, String> {
    if header.len() < ENVELOPE_SIZE || header[..8] != expected_magic {
        return Err("invalid persistent record magic".to_string());
    }
    if u32::from_le_bytes(header[8..12].try_into().unwrap()) != FORMAT_VERSION
        || u32::from_le_bytes(header[12..16].try_into().unwrap()) != ENVELOPE_SIZE as u32
    {
        return Err("unsupported persistent record version".to_string());
    }
    let total = u64::from_le_bytes(header[16..24].try_into().unwrap());
    if total < ENVELOPE_SIZE as u64 || total > MAX_RECORD_BYTES as u64 {
        return Err("persistent record length is out of range".to_string());
    }
    usize::try_from(total).map_err(|_| "persistent record length overflow".to_string())
}

pub fn command_framed_len(header: &[u8]) -> Result<usize, String> {
    framed_len(header, COMMAND_MAGIC)
}

fn encode_envelope(magic: [u8; 8], body: &[u8]) -> Result<Vec<u8>, String> {
    let total = ENVELOPE_SIZE
        .checked_add(body.len())
        .ok_or_else(|| "persistent record length overflow".to_string())?;
    if total > MAX_RECORD_BYTES {
        return Err("persistent record exceeds maximum size".to_string());
    }
    let mut bytes = Vec::with_capacity(total);
    bytes.extend_from_slice(&magic);
    put_u32(&mut bytes, FORMAT_VERSION);
    put_u32(&mut bytes, ENVELOPE_SIZE as u32);
    put_u64(&mut bytes, total as u64);
    put_u32(&mut bytes, crc32(body));
    put_u32(&mut bytes, 0);
    bytes.extend_from_slice(body);
    Ok(bytes)
}

fn decode_envelope(bytes: &[u8], magic: [u8; 8]) -> Result<&[u8], String> {
    let total = framed_len(bytes, magic)?;
    if bytes.len() != total || bytes[28..32] != [0; 4] {
        return Err("persistent record envelope length or reserved bytes are invalid".to_string());
    }
    let body = &bytes[ENVELOPE_SIZE..];
    if crc32(body) != u32::from_le_bytes(bytes[24..28].try_into().unwrap()) {
        return Err("persistent record checksum mismatch".to_string());
    }
    Ok(body)
}

fn put_identity(bytes: &mut Vec<u8>, identity: &WalIdentityV1) -> Result<(), String> {
    identity.validate()?;
    put_string(bytes, &identity.tenant_id)?;
    put_string(bytes, &identity.db_id)?;
    put_string(bytes, &identity.timeline_id)?;
    put_u64(bytes, identity.storage_shard_id);
    put_u64(bytes, identity.shard_incarnation);
    put_u64(bytes, identity.placement_epoch);
    Ok(())
}

fn read_identity(cursor: &mut Cursor<'_>) -> Result<WalIdentityV1, String> {
    let identity = WalIdentityV1 {
        tenant_id: cursor.string()?,
        db_id: cursor.string()?,
        timeline_id: cursor.string()?,
        storage_shard_id: cursor.u64()?,
        shard_incarnation: cursor.u64()?,
        placement_epoch: cursor.u64()?,
    };
    identity.validate()?;
    Ok(identity)
}

fn put_string(bytes: &mut Vec<u8>, value: &str) -> Result<(), String> {
    let length = u16::try_from(value.len()).map_err(|_| "string field is too long".to_string())?;
    bytes.extend_from_slice(&length.to_le_bytes());
    bytes.extend_from_slice(value.as_bytes());
    Ok(())
}

fn put_blob(bytes: &mut Vec<u8>, value: &[u8]) -> Result<(), String> {
    let length = u32::try_from(value.len()).map_err(|_| "blob field is too long".to_string())?;
    put_u32(bytes, length);
    bytes.extend_from_slice(value);
    Ok(())
}

fn put_u32(bytes: &mut Vec<u8>, value: u32) {
    bytes.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(bytes: &mut Vec<u8>, value: u64) {
    bytes.extend_from_slice(&value.to_le_bytes());
}

fn put_i64(bytes: &mut Vec<u8>, value: i64) {
    bytes.extend_from_slice(&value.to_le_bytes());
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = 0xffff_ffff_u32;
    for byte in bytes {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xedb8_8320_u32 & (0_u32.wrapping_sub(crc & 1)));
        }
    }
    !crc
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

struct Cursor<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn bytes(&mut self, length: usize) -> Result<&'a [u8], String> {
        let end = self
            .offset
            .checked_add(length)
            .ok_or_else(|| "persistent field length overflow".to_string())?;
        let value = self
            .bytes
            .get(self.offset..end)
            .ok_or_else(|| "truncated persistent record".to_string())?;
        self.offset = end;
        Ok(value)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], String> {
        self.bytes(N)?
            .try_into()
            .map_err(|_| "invalid fixed-size field".to_string())
    }

    fn u32(&mut self) -> Result<u32, String> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    fn u64(&mut self) -> Result<u64, String> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    fn i64(&mut self) -> Result<i64, String> {
        Ok(i64::from_le_bytes(self.array()?))
    }

    fn string(&mut self) -> Result<String, String> {
        let length = u16::from_le_bytes(self.array()?) as usize;
        String::from_utf8(self.bytes(length)?.to_vec())
            .map_err(|_| "persistent string is not UTF-8".to_string())
    }

    fn blob(&mut self) -> Result<&'a [u8], String> {
        let length = self.u32()? as usize;
        self.bytes(length)
    }

    fn finish(&self) -> Result<(), String> {
        if self.offset == self.bytes.len() {
            Ok(())
        } else {
            Err("persistent record has trailing bytes".to_string())
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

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

    pub(crate) fn record(previous_lsn: u64, generation: u64, start_frame: u32) -> WalTxnRecordV1 {
        record_with_page_size(previous_lsn, generation, start_frame, 512)
    }

    pub(crate) fn record_with_page_size(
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
            let page = vec![frame_no as u8; page_size as usize];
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
        }
    }

    pub(crate) fn page_record(
        identity: WalIdentityV1,
        previous_lsn: u64,
        generation: u64,
        page_no: u32,
        db_size: u32,
        value: u8,
    ) -> WalTxnRecordV1 {
        let mut record = record_with_page_size(previous_lsn, generation, 1, 4096);
        record.identity = identity;
        record.db_size_after_commit = db_size;
        let frame = &mut record.frames[0];
        frame.page_no = page_no;
        frame.page_bytes = vec![value; 4096];
        frame.frame_header[0..4].copy_from_slice(&page_no.to_be_bytes());
        frame.frame_header[4..8].copy_from_slice(&db_size.to_be_bytes());
        let mut checksum = (record.checksum_start[0], record.checksum_start[1]);
        wal_checksum_update(&frame.frame_header[..8], false, &mut checksum).unwrap();
        wal_checksum_update(&frame.page_bytes, false, &mut checksum).unwrap();
        frame.frame_header[16..20].copy_from_slice(&checksum.0.to_be_bytes());
        frame.frame_header[20..24].copy_from_slice(&checksum.1.to_be_bytes());
        record.checksum_end = [checksum.0, checksum.1];
        record.assign_request_identity().unwrap();
        record
    }

    #[test]
    fn wal_record_and_command_round_trip_are_stable() {
        let record = record(0, 1, 1);
        let encoded = record.encode().unwrap();
        assert_eq!(
            hex::encode(Sha256::digest(&encoded)),
            "0e8221b0b2d87b5ea4e4f8b7493936157ce6ace833f9e065c8e25ea1a40856dc"
        );
        assert_eq!(WalTxnRecordV1::decode(&encoded).unwrap(), record);
        assert_eq!(
            WalTxnRecordV1::decode(&encoded).unwrap().encode().unwrap(),
            encoded
        );

        let command = RaftCommandV1::CommitWal(Box::new(record));
        let bytes = command.encode().unwrap();
        assert_eq!(RaftCommandV1::decode(&bytes).unwrap(), command);
        assert_eq!(
            command_framed_len(&bytes[..ENVELOPE_SIZE]).unwrap(),
            bytes.len()
        );
    }

    #[test]
    fn logical_database_size_is_capped_at_one_hundred_gibibytes() {
        let page_size = 4096_u32;
        let max_pages = (MAX_LOGICAL_DATABASE_BYTES / u64::from(page_size)) as u32;
        validate_logical_database_size(page_size, max_pages).unwrap();
        let error = validate_logical_database_size(page_size, max_pages + 1).unwrap_err();
        assert!(error.contains("product limit"), "unexpected error: {error}");
    }

    #[test]
    fn corruption_and_unknown_trailing_bytes_fail_closed() {
        let mut encoded = record(0, 1, 1).encode().unwrap();
        let last = encoded.len() - 1;
        encoded[last] ^= 0x80;
        assert!(WalTxnRecordV1::decode(&encoded).is_err());

        let mut encoded = record(0, 1, 1).encode().unwrap();
        encoded.push(0);
        assert!(WalTxnRecordV1::decode(&encoded).is_err());

        let mut invalid_chain = record(0, 1, 1);
        invalid_chain.frames[0].page_bytes[0] ^= 1;
        assert!(invalid_chain.validate().is_err());
        assert!(invalid_chain.encode().is_err());

        let mut identified = record(0, 1, 1);
        identified.assign_request_identity().unwrap();
        assert_ne!(identified.request_id, [0; 16]);
        assert_ne!(identified.request_digest, [0; 32]);
        assert_ne!(identified.request_digest, identified.digest().unwrap());
        assert!(identified.validate().is_ok());

        let mut retried = identified.clone();
        retried.identity.placement_epoch += 1;
        retried.commit_timestamp_micros += 10_000;
        retried.assign_request_identity().unwrap();
        assert_eq!(retried.request_id, identified.request_id);
        assert_eq!(retried.request_digest, identified.request_digest);

        let mut recreated = identified.clone();
        recreated.identity.shard_incarnation += 1;
        recreated.assign_request_identity().unwrap();
        assert_ne!(recreated.request_id, identified.request_id);

        identified.request_digest[0] ^= 1;
        assert!(identified.validate().is_err());
    }

    #[test]
    fn shard_state_requires_and_idempotently_initializes_empty_base() {
        let mut state = ShardStateV1::new(identity()).unwrap();
        assert!(state
            .apply(&RaftCommandV1::CommitWal(Box::new(record(0, 1, 1))))
            .unwrap_err()
            .contains("EmptyBase"));
        state.initialize_base([8; 32], 512, 1).unwrap();
        state.initialize_base([8; 32], 512, 1).unwrap();
        assert!(state.initialize_base([9; 32], 512, 1).is_err());
        assert_eq!(state.commit_lsn, 0);
        assert_eq!(state.wal_generation, 1);
        assert_eq!(state.page_size, 512);
    }

    #[test]
    fn wal_session_rotation_is_independent_from_archive_and_base_watermarks() {
        let mut state = ShardStateV1::new(identity()).unwrap();
        state.initialize_base([8; 32], 512, 1).unwrap();
        state
            .apply(&RaftCommandV1::CommitWal(Box::new(record(0, 1, 1))))
            .unwrap();
        let first_digest = state.commit_digest;

        assert_eq!(state.rotate_wal_session(1, first_digest).unwrap(), 1);
        assert_eq!(state.base_lsn, 0);
        assert_eq!(state.archived_lsn, 0);
        assert_eq!(state.commit_lsn, 1);
        assert_eq!(state.generation_start_lsn, 1);
        assert_eq!(state.last_frame, 0);

        state
            .apply(&RaftCommandV1::CommitWal(Box::new(record(1, 1, 1))))
            .unwrap();
        assert_eq!(state.commit_lsn, 2);
        assert_eq!(state.wal_generation, 1);
        assert!(state.generation_command_bytes > state.wal_session_command_bytes);
        assert_eq!(state.base_lsn, 0);
        assert_eq!(state.archived_lsn, 0);
        state.validate().unwrap();
    }

    #[test]
    fn shard_state_rejects_commit_before_checkpoint_budget_can_be_exceeded() {
        let mut state = ShardStateV1::new(identity()).unwrap();
        state.initialize_base([8; 32], 512, 1).unwrap();
        state
            .apply(&RaftCommandV1::CommitWal(Box::new(record(0, 1, 1))))
            .unwrap();

        let next = RaftCommandV1::CommitWal(Box::new(record(1, 1, 2)));
        let encoded_len = next.encode().unwrap().len() as u64;
        state.wal_session_command_bytes = MAX_CHECKPOINT_GENERATION_BYTES - encoded_len + 1;
        let before = state.clone();
        let error = state.apply(&next).unwrap_err();
        assert!(error.contains("session requires rotation"));
        assert_eq!(
            state, before,
            "rejected commit must not advance Region state"
        );

        state.wal_session_command_bytes = MAX_CHECKPOINT_GENERATION_BYTES - encoded_len;
        let prior_generation_bytes = state.generation_command_bytes;
        state.apply(&next).unwrap();
        assert_eq!(
            state.wal_session_command_bytes,
            MAX_CHECKPOINT_GENERATION_BYTES
        );
        assert_eq!(
            state.generation_command_bytes,
            prior_generation_bytes + encoded_len
        );
    }

    #[test]
    fn stream_key_components_are_bounded() {
        let valid = StreamKeyV1 {
            tenant_id: "t".repeat(255),
            db_id: "d".repeat(255),
            timeline_id: "l".repeat(255),
        };
        valid.validate().unwrap();
        let mut oversized = valid.clone();
        oversized.db_id.push('x');
        assert!(oversized.validate().unwrap_err().contains("db_id"));
        let mut empty = valid;
        empty.timeline_id.clear();
        assert!(empty.validate().unwrap_err().contains("timeline_id"));
    }

    #[test]
    fn object_namespace_is_fixed_length_and_isolates_every_stream_component() {
        let mut longest = identity();
        longest.tenant_id = "t".repeat(255);
        longest.db_id = "d".repeat(255);
        longest.timeline_id = "l".repeat(255);
        longest.validate().unwrap();
        let namespace = stream_object_namespace(&longest);
        assert!(namespace.len() < 256);
        assert!(catalog_commit_object_key(&longest, u64::MAX).len() < 512);
        assert!(manifest_object_key(&longest, [0xff; 32]).len() < 512);

        let mut changed_tenant = longest.clone();
        changed_tenant.tenant_id.replace_range(..1, "x");
        let mut changed_database = longest.clone();
        changed_database.db_id.replace_range(..1, "x");
        let mut changed_timeline = longest.clone();
        changed_timeline.timeline_id.replace_range(..1, "x");
        let namespaces = [
            namespace,
            stream_object_namespace(&changed_tenant),
            stream_object_namespace(&changed_database),
            stream_object_namespace(&changed_timeline),
        ];
        let unique = namespaces.iter().collect::<std::collections::BTreeSet<_>>();
        assert_eq!(unique.len(), namespaces.len());
    }
}
