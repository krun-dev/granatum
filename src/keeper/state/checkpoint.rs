//! Local checkpoint layout. The wire snapshot remains self-contained; local
//! recovery shares unchanged immutable Journal parts across successive cuts.
use super::*;
const JOURNAL_PART_TARGET: usize = 4 * 1024 * 1024;
#[cfg(test)]
const JOURNAL_PART_ROWS: u64 = 256;
#[cfg(not(test))]
const JOURNAL_PART_ROWS: u64 = 4096;
impl PersistentStateMachine {
    pub(super) fn persist_snapshot(
        &self,
        meta: &SnapshotMeta,
        payload: &mut StateMachineSnapshot,
    ) -> Result<bool, StorageError<RaftTypeConfig>> {
        let subject = ErrorSubject::Snapshot(Some(meta.signature()));
        let save = |error| storage_error(subject.clone(), ErrorVerb::Write, error);
        if meta.last_log_id != payload.state.last_applied_log
            || meta.last_membership != payload.state.last_membership
        {
            return Err(save("checkpoint metadata differs from state".to_string()));
        }
        let measured = bincode::serialized_size(payload).map_err(|e| save(e.to_string()))?;
        let overhead = SNAPSHOT_DATA_HEADER_BYTES as u64
            + 8
            + bincode::serialized_size(meta).map_err(|e| save(e.to_string()))?;
        ensure_snapshot_budget(
            usize::try_from(measured.saturating_add(overhead)).map_err(|e| save(e.to_string()))?,
        )
        .map_err(save)?;
        let journal = std::mem::take(&mut payload.journal);
        let result = (|| {
            let metadata = bincode::serialize(&(meta, &*payload)).map_err(|e| e.to_string())?;
            let mut parts = Vec::new();
            let mut start = 0;
            while start < journal.len() {
                let seq = |i: usize| -> Result<u64, String> {
                    Ok(u64::from_be_bytes(
                        journal[i]
                            .0
                            .as_slice()
                            .try_into()
                            .map_err(|_| "invalid checkpoint Journal key")?,
                    ))
                };
                let group = seq(start)? / JOURNAL_PART_ROWS;
                let mut end = start + 1;
                let mut bytes = journal[start].1.len();
                while end < journal.len()
                    && seq(end)? / JOURNAL_PART_ROWS == group
                    && bytes < JOURNAL_PART_TARGET
                {
                    bytes += journal[end].1.len();
                    end += 1;
                }
                parts.push(
                    bincode::serialize(&snapshot_rows::Borrowed(&journal[start..end]))
                        .map_err(|e| e.to_string())?,
                );
                start = end;
            }
            self.database.publish_checkpoint_parts(
                meta.last_log_id.map(|id| id.index),
                &metadata,
                &parts,
            )
        })()
        .map_err(save);
        payload.journal = journal;
        result
    }
}
pub(super) fn read_snapshot(database: &LocalStore) -> Result<Option<StoredSnapshot>, String> {
    let Some((metadata, parts)) = database.read_checkpoint_parts()? else {
        return Ok(None);
    };
    let (meta, mut payload): (SnapshotMeta, StateMachineSnapshot) =
        bincode::deserialize(&metadata).map_err(|e| format!("decode local checkpoint: {e}"))?;
    if !payload.journal.is_empty() {
        return Err("checkpoint metadata embeds Journal payloads".into());
    }
    for part in parts {
        let rows: snapshot_rows::Owned = bincode::deserialize(&part).map_err(|e| e.to_string())?;
        payload.journal.extend(rows.0);
    }
    if meta.last_log_id != payload.state.last_applied_log
        || meta.last_membership != payload.state.last_membership
    {
        return Err("checkpoint metadata differs from the recovered state".into());
    }
    validate_snapshot_payload(&payload)?;
    let data = encode_snapshot_data(&meta, &payload)?;
    Ok(Some(StoredSnapshot { meta, data }))
}
