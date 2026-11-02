use crate::formats::journal::*;
use crate::model::objects::digest;
use crate::storage::objects::ObjectStore;
/// Read the complete g0 chain without LIST. Callers must fence before a writable disaster restore.
pub fn replay_archive(
    store: &dyn ObjectStore,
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
