use sha2::{Digest, Sha256};
use std::collections::VecDeque;

pub const ENVELOPE_SIZE: usize = 32;
pub const MAX_RECORD_BYTES: usize = 64 * 1024 * 1024;
const WAL_RECORD_MAGIC: [u8; 8] = *b"WALTXN1\0";
const COMMAND_MAGIC: [u8; 8] = *b"RAFTCMD1";
const SNAPSHOT_MAGIC: [u8; 8] = *b"SHARDSN1";
const FORMAT_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WalIdentityV1 {
    pub tenant_id: String,
    pub db_id: String,
    pub timeline_id: String,
    pub storage_shard_id: u64,
    pub shard_incarnation: u64,
    pub placement_epoch: u64,
}

impl WalIdentityV1 {
    pub fn validate(&self) -> Result<(), String> {
        for (name, value) in [
            ("tenant_id", &self.tenant_id),
            ("db_id", &self.db_id),
            ("timeline_id", &self.timeline_id),
        ] {
            if value.is_empty() || value.len() > u16::MAX as usize {
                return Err(format!("invalid {name}"));
            }
        }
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

    pub fn encode(&self) -> Result<Vec<u8>, String> {
        self.validate()?;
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
    ConfirmArchive {
        archived_lsn: u64,
        archived_commit_digest: [u8; 32],
    },
    SealAndOpenGeneration {
        new_generation: u64,
        base_lsn: u64,
        base_manifest_digest: [u8; 32],
    },
}

impl RaftCommandV1 {
    pub fn encode(&self) -> Result<Vec<u8>, String> {
        let mut body = Vec::new();
        match self {
            Self::CommitWal(record) => {
                put_u32(&mut body, 1);
                put_blob(&mut body, &record.encode()?)?;
            }
            Self::ConfirmArchive {
                archived_lsn,
                archived_commit_digest,
            } => {
                put_u32(&mut body, 2);
                put_u64(&mut body, *archived_lsn);
                body.extend_from_slice(archived_commit_digest);
            }
            Self::SealAndOpenGeneration {
                new_generation,
                base_lsn,
                base_manifest_digest,
            } => {
                put_u32(&mut body, 3);
                put_u64(&mut body, *new_generation);
                put_u64(&mut body, *base_lsn);
                body.extend_from_slice(base_manifest_digest);
            }
        }
        encode_envelope(COMMAND_MAGIC, &body)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let body = decode_envelope(bytes, COMMAND_MAGIC)?;
        let mut cursor = Cursor::new(body);
        let command = match cursor.u32()? {
            1 => Self::CommitWal(Box::new(WalTxnRecordV1::decode(cursor.blob()?)?)),
            2 => Self::ConfirmArchive {
                archived_lsn: cursor.u64()?,
                archived_commit_digest: cursor.array()?,
            },
            3 => Self::SealAndOpenGeneration {
                new_generation: cursor.u64()?,
                base_lsn: cursor.u64()?,
                base_manifest_digest: cursor.array()?,
            },
            value => return Err(format!("unknown Raft command type {value}")),
        };
        cursor.finish()?;
        Ok(command)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct UnarchivedRecordV1 {
    pub lsn: u64,
    pub record_digest: [u8; 32],
    pub logical_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ShardStateV1 {
    pub identity: WalIdentityV1,
    pub base_lsn: u64,
    pub archived_lsn: u64,
    pub commit_lsn: u64,
    pub writer_epoch: u64,
    pub wal_generation: u64,
    pub last_frame: u32,
    pub wal_salt: [u8; 8],
    pub checksum_end: [u32; 2],
    pub logical_page_count: u32,
    pub commit_digest: [u8; 32],
    pub archived_commit_digest: [u8; 32],
    pub base_manifest_digest: [u8; 32],
    pub unarchived_records: VecDeque<UnarchivedRecordV1>,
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
            last_frame: 0,
            wal_salt: [0; 8],
            checksum_end: [0; 2],
            logical_page_count: 0,
            commit_digest: [0; 32],
            archived_commit_digest: [0; 32],
            base_manifest_digest: [0; 32],
            unarchived_records: VecDeque::new(),
        })
    }

    pub fn apply(&mut self, command: &RaftCommandV1) -> Result<(), String> {
        match command {
            RaftCommandV1::CommitWal(record) => self.commit_wal(record),
            RaftCommandV1::ConfirmArchive {
                archived_lsn,
                archived_commit_digest,
            } => self.confirm_archive(*archived_lsn, *archived_commit_digest),
            RaftCommandV1::SealAndOpenGeneration {
                new_generation,
                base_lsn,
                base_manifest_digest,
            } => self.seal_generation(*new_generation, *base_lsn, *base_manifest_digest),
        }
    }

    fn commit_wal(&mut self, record: &WalTxnRecordV1) -> Result<(), String> {
        record.validate()?;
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
        let digest = record.digest()?;
        self.commit_lsn = record.commit_lsn;
        self.commit_digest = digest;
        self.last_frame = record.end_frame;
        self.wal_salt = record.wal_salt;
        self.checksum_end = record.checksum_end;
        self.logical_page_count = record.db_size_after_commit;
        self.unarchived_records.push_back(UnarchivedRecordV1 {
            lsn: record.commit_lsn,
            record_digest: digest,
            logical_bytes: record.committed_wal_end_offset,
        });
        self.validate()
    }

    fn confirm_archive(&mut self, lsn: u64, digest: [u8; 32]) -> Result<(), String> {
        if lsn < self.archived_lsn || lsn > self.commit_lsn {
            return Err("archive confirmation is outside the committed range".to_string());
        }
        if lsn == self.archived_lsn {
            if digest != self.archived_commit_digest {
                return Err("idempotent archive confirmation digest mismatch".to_string());
            }
            return Ok(());
        }
        let target = self
            .unarchived_records
            .iter()
            .find(|record| record.lsn == lsn)
            .ok_or_else(|| "archive confirmation skips or misses queue metadata".to_string())?;
        if target.record_digest != digest {
            return Err("archive confirmation digest mismatch".to_string());
        }
        while self
            .unarchived_records
            .front()
            .is_some_and(|record| record.lsn <= lsn)
        {
            self.unarchived_records.pop_front();
        }
        self.archived_lsn = lsn;
        self.archived_commit_digest = digest;
        self.validate()
    }

    fn seal_generation(
        &mut self,
        new_generation: u64,
        base_lsn: u64,
        base_manifest_digest: [u8; 32],
    ) -> Result<(), String> {
        if self.base_lsn > self.archived_lsn
            || self.archived_lsn != self.commit_lsn
            || base_lsn != self.commit_lsn
            || new_generation != self.wal_generation + 1
            || base_manifest_digest == [0; 32]
        {
            return Err(
                "generation seal requires an archived head and next generation".to_string(),
            );
        }
        self.base_lsn = base_lsn;
        self.base_manifest_digest = base_manifest_digest;
        self.wal_generation = new_generation;
        self.last_frame = 0;
        self.wal_salt = [0; 8];
        self.checksum_end = [0; 2];
        self.validate()
    }

    pub fn validate(&self) -> Result<(), String> {
        self.identity.validate()?;
        if self.base_lsn > self.archived_lsn || self.archived_lsn > self.commit_lsn {
            return Err("three-watermark invariant violated".to_string());
        }
        let mut expected = self.archived_lsn + 1;
        for record in &self.unarchived_records {
            if record.lsn != expected || record.logical_bytes == 0 {
                return Err("unarchived metadata queue is not a contiguous prefix".to_string());
            }
            expected += 1;
        }
        if expected != self.commit_lsn + 1 {
            return Err("unarchived metadata queue does not end at commit_lsn".to_string());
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
        ] {
            put_u64(&mut body, value);
        }
        put_u32(&mut body, self.last_frame);
        body.extend_from_slice(&self.wal_salt);
        put_u32(&mut body, self.checksum_end[0]);
        put_u32(&mut body, self.checksum_end[1]);
        put_u32(&mut body, self.logical_page_count);
        body.extend_from_slice(&self.commit_digest);
        body.extend_from_slice(&self.archived_commit_digest);
        body.extend_from_slice(&self.base_manifest_digest);
        put_u32(&mut body, self.unarchived_records.len() as u32);
        for record in &self.unarchived_records {
            put_u64(&mut body, record.lsn);
            body.extend_from_slice(&record.record_digest);
            put_u64(&mut body, record.logical_bytes);
        }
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
        let last_frame = cursor.u32()?;
        let wal_salt = cursor.array()?;
        let checksum_end = [cursor.u32()?, cursor.u32()?];
        let logical_page_count = cursor.u32()?;
        let commit_digest = cursor.array()?;
        let archived_commit_digest = cursor.array()?;
        let base_manifest_digest = cursor.array()?;
        let count = cursor.u32()? as usize;
        let mut unarchived_records = VecDeque::with_capacity(count);
        for _ in 0..count {
            unarchived_records.push_back(UnarchivedRecordV1 {
                lsn: cursor.u64()?,
                record_digest: cursor.array()?,
                logical_bytes: cursor.u64()?,
            });
        }
        cursor.finish()?;
        let state = Self {
            identity,
            base_lsn,
            archived_lsn,
            commit_lsn,
            writer_epoch,
            wal_generation,
            last_frame,
            wal_salt,
            checksum_end,
            logical_page_count,
            commit_digest,
            archived_commit_digest,
            base_manifest_digest,
            unarchived_records,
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
        let page_size = 512_u32;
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
    fn shard_state_enforces_archive_prefix_and_three_watermarks() {
        let mut state = ShardStateV1::new(identity()).unwrap();
        let first = record(0, 1, 1);
        state
            .apply(&RaftCommandV1::CommitWal(Box::new(first.clone())))
            .unwrap();
        let second = record(1, 1, 2);
        state
            .apply(&RaftCommandV1::CommitWal(Box::new(second.clone())))
            .unwrap();
        assert_eq!(
            (state.base_lsn, state.archived_lsn, state.commit_lsn),
            (0, 0, 2)
        );

        let second_digest = second.digest().unwrap();
        state
            .apply(&RaftCommandV1::ConfirmArchive {
                archived_lsn: 2,
                archived_commit_digest: second_digest,
            })
            .unwrap();
        assert_eq!(
            (state.base_lsn, state.archived_lsn, state.commit_lsn),
            (0, 2, 2)
        );
        assert!(state.unarchived_records.is_empty());

        state
            .apply(&RaftCommandV1::SealAndOpenGeneration {
                new_generation: 2,
                base_lsn: 2,
                base_manifest_digest: [9; 32],
            })
            .unwrap();
        assert_eq!(
            (state.base_lsn, state.archived_lsn, state.commit_lsn),
            (2, 2, 2)
        );
        assert_eq!(state.wal_generation, 2);

        let snapshot = state.encode_snapshot().unwrap();
        assert_eq!(ShardStateV1::decode_snapshot(&snapshot).unwrap(), state);
    }

    #[test]
    fn shard_state_rejects_generation_seal_before_archive() {
        let mut state = ShardStateV1::new(identity()).unwrap();
        state
            .apply(&RaftCommandV1::CommitWal(Box::new(record(0, 1, 1))))
            .unwrap();
        let error = state
            .apply(&RaftCommandV1::SealAndOpenGeneration {
                new_generation: 2,
                base_lsn: 1,
                base_manifest_digest: [1; 32],
            })
            .unwrap_err();
        assert!(error.contains("archived head"));
    }
}
