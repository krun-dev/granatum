//! 请求级幂等记录；与按 LSN 管理的内部 WAL 提交回执分开保留。
use super::codec::{Reader, Writer};
use super::objects::{digest, Fingerprint};
use super::protocol::{StreamKeyV1, WalIdentityV1};
use serde::{Deserialize, Serialize};

pub const RETRY_WINDOW_MICROS: i64 = 3_600_000_000;
pub const MAX_CLOCK_SKEW_MICROS: i64 = 5_000_000;
pub const MAX_RECEIPTS: u64 = 65_536;
pub const MAX_RECEIPT_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestToken {
    pub id: [u8; 16],
    pub digest: [u8; 32],
}
impl RequestToken {
    pub fn created_at(&self) -> i64 {
        i64::from_be_bytes(self.id[..8].try_into().unwrap())
    }
    pub fn expires_at(&self) -> Result<i64, String> {
        self.created_at()
            .checked_add(RETRY_WINDOW_MICROS)
            .ok_or("request expiry overflow".into())
    }
    pub fn validate(&self) -> Result<(), String> {
        if self.created_at() <= 0 || self.digest == [0; 32] || self.id[8..] == [0; 8] {
            return Err("invalid idempotency key/digest".into());
        }
        self.expires_at()?;
        Ok(())
    }
    pub fn validate_at(&self, now: i64, cutoff: i64) -> Result<(), String> {
        self.validate()?;
        if self.created_at() > now.saturating_add(MAX_CLOCK_SKEW_MICROS) {
            return Err("IdempotencyClockSkew".into());
        }
        if self.expires_at()? <= now.max(cutoff) {
            return Err("IdempotencyExpired".into());
        }
        Ok(())
    }
    pub fn encode(&self) -> Result<Vec<u8>, String> {
        self.validate()?;
        let mut w = Writer::versioned(b"GRREQ001", 1);
        w.raw(&self.id);
        w.raw(&self.digest);
        Ok(w.0)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut r = Reader::versioned(bytes, b"GRREQ001", 60, 1)?;
        let value = Self {
            id: r.array()?,
            digest: r.array()?,
        };
        r.finish()?;
        value.validate()?;
        Ok(value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestReceipt {
    pub stream: StreamKeyV1,
    pub token: RequestToken,
    pub completed_region_seq: u64,
    pub commit_lsn: u64,
    pub commit_digest: [u8; 32],
    pub writer_epoch: u64,
    pub had_wal: bool,
    pub error: Option<String>,
}
impl RequestReceipt {
    pub fn encode(&self) -> Result<Vec<u8>, String> {
        self.token.validate()?;
        self.stream.validate()?;
        if self.error.as_ref().is_some_and(|e| e.len() > 2048)
            || (self.had_wal && self.error.is_some())
        {
            return Err("invalid request outcome".into());
        }
        if self.completed_region_seq == 0 || self.writer_epoch == 0 {
            return Err("invalid request completion position".into());
        }
        let mut w = Writer::versioned(b"GRRCP001", 1);
        w.text(&self.stream.tenant_id)?;
        w.text(&self.stream.db_id)?;
        w.text(&self.stream.timeline_id)?;
        w.blob(&self.token.encode()?)?;
        w.u64(self.completed_region_seq);
        w.u64(self.commit_lsn);
        w.raw(&self.commit_digest);
        w.u64(self.writer_epoch);
        w.u32(u32::from(self.had_wal));
        match &self.error {
            Some(error) => {
                w.u32(1);
                w.text(error)?;
            }
            None => w.u32(0),
        }
        Ok(w.0)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        let mut r = Reader::versioned(bytes, b"GRRCP001", 8192, 1)?;
        let stream = StreamKeyV1 {
            tenant_id: r.text(255)?,
            db_id: r.text(255)?,
            timeline_id: r.text(255)?,
        };
        let token = RequestToken::decode(r.blob(60)?)?;
        let value = Self {
            stream,
            token,
            completed_region_seq: r.u64()?,
            commit_lsn: r.u64()?,
            commit_digest: r.array()?,
            writer_epoch: r.u64()?,
            had_wal: match r.u32()? {
                0 => false,
                1 => true,
                _ => return Err("invalid receipt status".into()),
            },
            error: match r.u32()? {
                0 => None,
                1 => Some(r.text(2048)?),
                _ => return Err("invalid outcome".into()),
            },
        };
        r.finish()?;
        if value.encode()? != bytes {
            return Err("non-canonical receipt".into());
        }
        Ok(value)
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReceiptState {
    pub count: u64,
    pub bytes: u64,
    pub expiry_cutoff: i64,
}

pub fn new_key(created_at: i64) -> Result<[u8; 16], String> {
    use std::io::Read;
    let mut id = [0; 16];
    id[..8].copy_from_slice(&created_at.to_be_bytes());
    std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut id[8..]))
        .map_err(|e| e.to_string())?;
    Ok(id)
}
pub fn now_micros() -> Result<i64, String> {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_micros(),
    )
    .map_err(|e| e.to_string())
}

pub fn receipt_for(
    identity: &WalIdentityV1,
    token: RequestToken,
    seq: u64,
    lsn: u64,
    head_digest: [u8; 32],
    writer_epoch: u64,
    had_wal: bool,
) -> RequestReceipt {
    RequestReceipt {
        stream: StreamKeyV1::from(identity),
        token,
        completed_region_seq: seq,
        commit_lsn: lsn,
        commit_digest: head_digest,
        writer_epoch,
        had_wal,
        error: None,
    }
}
pub fn request_digest(bytes: &[u8]) -> [u8; 32] {
    digest(bytes)
}

/// 显式区分整数、浮点数、文本与二进制数据；Blob 使用字节数组。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum SqlValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqlStatement {
    pub sql: String,
    #[serde(default)]
    pub params: Vec<SqlValue>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqlRequest {
    pub key: String,
    pub statements: Vec<SqlStatement>,
}
#[derive(Default)]
struct RequestDigestWriter {
    hash: Fingerprint,
    len: usize,
}

impl std::io::Write for RequestDigestWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > 4 * 1024 * 1024 - self.len {
            return Err(std::io::Error::other("SQL request exceeds 4 MiB"));
        }
        self.hash.update(bytes);
        self.len += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl SqlRequest {
    pub fn token(&self) -> Result<RequestToken, String> {
        if self.statements.is_empty() || self.statements.len() > 1024 {
            return Err("request requires 1..1024 statements".into());
        }
        for s in &self.statements {
            if s.params
                .iter()
                .any(|v| matches!(v,SqlValue::Real(x) if !x.is_finite()))
            {
                return Err("non-finite SQL parameter".into());
            }
        }
        let mut writer = RequestDigestWriter::default();
        serde_json::to_writer(&mut writer, &self.statements).map_err(|e| e.to_string())?;
        let token = RequestToken {
            id: hex::decode(&self.key)
                .map_err(|_| "invalid idempotency key")?
                .try_into()
                .map_err(|_| "idempotency key must be 16 bytes")?,
            digest: writer.hash.finalize(),
        };
        token.validate()?;
        Ok(token)
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatementResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<SqlValue>>,
    pub changed_rows: i64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestOutcome<T = StatementResult> {
    pub replayed: bool,
    pub receipt: RequestReceipt,
    pub results: Vec<T>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streamed_token_matches_existing_wire_format_and_enforces_inclusive_limit() {
        let mut request = SqlRequest {
            key: hex::encode(new_key(now_micros().unwrap()).unwrap()),
            statements: vec![SqlStatement {
                sql: "SELECT '中文', ?, ?, ?, ?, ?".into(),
                params: vec![
                    SqlValue::Null,
                    SqlValue::Integer(-42),
                    SqlValue::Real(0.125),
                    SqlValue::Text("a\n\"b".into()),
                    SqlValue::Blob(vec![0, 255]),
                ],
            }],
        };
        let wire = serde_json::to_vec(&request.statements).unwrap();
        assert_eq!(request.token().unwrap().digest, request_digest(&wire));
        request.statements[0]
            .sql
            .push_str(&" ".repeat(4 * 1024 * 1024 - wire.len()));
        request.token().unwrap();
        request.statements[0].sql.push(' ');
        assert_eq!(request.token().unwrap_err(), "SQL request exceeds 4 MiB");
    }
}
