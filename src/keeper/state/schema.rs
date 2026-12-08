//! Persisted format limits and ordered stream keys.
use super::*;

pub(super) const STATE_MACHINE_SNAPSHOT_MAGIC: [u8; 8] = *b"GRSM0022";
pub(super) const SNAPSHOT_DATA_MAGIC: [u8; 8] = *b"GRSD0022";
pub(super) const SNAPSHOT_DATA_HEADER_BYTES: usize = 8 + 4 + 8 + 32 + 16;
pub(super) const STATE_MACHINE_SNAPSHOT_VERSION: u32 = 1;
pub(super) const STATE_MACHINE_SNAPSHOT_MIN_VERSION: u32 = 1;
#[cfg(not(test))]
pub(super) const RECEIPT_RETENTION_LSNS: u64 = 4096;
#[cfg(test)]
pub(super) const RECEIPT_RETENTION_LSNS: u64 = 3;
pub(super) const PERSISTENT_STATE_MAGIC: [u8; 8] = *b"GRST0022";
pub(super) const MAX_SNAPSHOT_ROWS: usize = 2_000_000;
pub(super) const MAX_SNAPSHOT_BYTES: usize = 512 * 1024 * 1024;

pub(super) fn encode_stream_key(stream: &StreamKeyV1) -> Result<Vec<u8>, String> {
    stream.validate()?;
    let mut key = vec![1];
    for value in [&stream.tenant_id, &stream.db_id, &stream.timeline_id] {
        let length = u16::try_from(value.len())
            .map_err(|_| "stream key component is too long".to_string())?;
        key.extend_from_slice(&length.to_be_bytes());
        key.extend_from_slice(value.as_bytes());
    }
    Ok(key)
}

pub(super) fn decode_stream_key(key: &[u8]) -> Result<StreamKeyV1, String> {
    if key.first() != Some(&1) {
        return Err("unsupported stream key version".to_string());
    }
    let mut offset = 1usize;
    let mut components = Vec::with_capacity(3);
    for _ in 0..3 {
        let end = offset
            .checked_add(2)
            .ok_or_else(|| "stream key length overflow".to_string())?;
        let length_bytes: [u8; 2] = key
            .get(offset..end)
            .ok_or_else(|| "truncated stream key length".to_string())?
            .try_into()
            .unwrap();
        offset = end;
        let length = u16::from_be_bytes(length_bytes) as usize;
        let end = offset
            .checked_add(length)
            .ok_or_else(|| "stream key length overflow".to_string())?;
        let value = std::str::from_utf8(
            key.get(offset..end)
                .ok_or_else(|| "truncated stream key component".to_string())?,
        )
        .map_err(|_| "stream key component is not UTF-8".to_string())?;
        components.push(value.to_string());
        offset = end;
    }
    if offset != key.len() {
        return Err("stream key has trailing bytes".to_string());
    }
    let stream = StreamKeyV1 {
        tenant_id: components.remove(0),
        db_id: components.remove(0),
        timeline_id: components.remove(0),
    };
    stream.validate()?;
    Ok(stream)
}

pub(super) fn stream_record_key(stream: &StreamKeyV1, lsn: u64) -> Result<Vec<u8>, String> {
    let mut key = encode_stream_key(stream)?;
    key.extend_from_slice(&lsn.to_be_bytes());
    Ok(key)
}

pub(super) fn stream_request_key(
    stream: &StreamKeyV1,
    request_id: RequestId,
) -> Result<Vec<u8>, String> {
    let mut key = encode_stream_key(stream)?;
    key.extend_from_slice(&request_id);
    Ok(key)
}

pub(super) fn decode_stream_record_key(key: &[u8]) -> Result<(StreamKeyV1, u64), String> {
    if key.len() < 8 {
        return Err("invalid Region record key".to_string());
    }
    let (prefix, tail) = key.split_at(key.len() - 8);
    let stream = decode_stream_key(prefix)?;
    let lsn = u64::from_be_bytes(tail.try_into().unwrap());
    Ok((stream, lsn))
}
