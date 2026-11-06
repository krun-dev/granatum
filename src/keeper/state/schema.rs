//! Persisted table identities, format limits and ordered stream keys.
use super::*;
pub(super) const STATE_TABLE: TableDefinition<&str, &[u8]> =
    TableDefinition::new("raft_state_machine_v18");
pub(super) const REGION_RECORD_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("region_records_v18");
pub(super) const REGION_RECEIPT_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("region_receipts_v18");
pub(super) const REGION_REQUEST_TABLE: TableDefinition<&[u8], u64> =
    TableDefinition::new("region_request_index_v18");
pub(super) const DB_HEAD_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("db_heads_v18");
pub(super) const DB_CATALOG_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("db_catalog_v18");
pub(super) const DB_RECEIPT_FLOOR_TABLE: TableDefinition<&[u8], u64> =
    TableDefinition::new("db_receipt_floor_v18");
pub(super) const DB_RECORD_GC_TABLE: TableDefinition<&[u8], u64> =
    TableDefinition::new("db_record_gc_v18");
pub(super) const DB_RECEIPT_GC_TABLE: TableDefinition<&[u8], u64> =
    TableDefinition::new("db_receipt_gc_v18");
pub(super) const JOURNAL_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("region_journal_v18");
pub(super) const ARCHIVE_EXTENT_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("archive_extents_v18");
pub(super) const PAGE_BASE_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("page_bases_v18");
pub(super) const COMPACTION_PLAN_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("compaction_plans_v18");
pub(super) const STATE_KEY: &str = "state";
pub(super) const ARCHIVE_PROJECTION_KEY: &str = "pending_archive_projection";
pub(super) const JOURNAL_GC_KEY: &str = "journal_gc_through";
pub(super) const JOURNAL_LOCAL_BYTES_KEY: &str = "journal_local_bytes";
pub(super) const STATE_MACHINE_SNAPSHOT_MAGIC: [u8; 8] = *b"GRSM0018";
pub(super) const SNAPSHOT_DATA_MAGIC: [u8; 8] = *b"GRSD0018";
pub(super) const SNAPSHOT_DATA_HEADER_BYTES: usize = 8 + 4 + 8 + 32 + 32;
pub(super) const STATE_MACHINE_SNAPSHOT_VERSION: u32 = 18;
#[cfg(not(test))]
pub(super) const RECEIPT_RETENTION_LSNS: u64 = 4096;
#[cfg(test)]
pub(super) const RECEIPT_RETENTION_LSNS: u64 = 3;
pub(super) const PERSISTENT_STATE_MAGIC: [u8; 8] = *b"GRST0018";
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

pub(super) fn record_key_lsn(stream: &StreamKeyV1, key: &[u8]) -> Result<u64, String> {
    let prefix = encode_stream_key(stream)?;
    if key.len() != prefix.len() + 8 || !key.starts_with(&prefix) {
        return Err("invalid Region record key".to_string());
    }
    Ok(u64::from_be_bytes(key[prefix.len()..].try_into().unwrap()))
}

pub(super) fn stream_key_range(
    stream: &StreamKeyV1,
    first: u64,
    last: u64,
) -> Result<(Vec<u8>, Vec<u8>), String> {
    Ok((
        stream_record_key(stream, first)?,
        stream_record_key(stream, last)?,
    ))
}

pub(super) const CLIENT_RECEIPT_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("client_receipts_v18");

pub(super) const DB_HISTORY_GC_TABLE: TableDefinition<&[u8], u64> =
    TableDefinition::new("db_history_gc_v18");
