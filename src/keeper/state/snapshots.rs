//! Raft snapshot codec, validation, construction and installation.
use super::*;
pub(super) fn snapshot_meta_digest(meta: &SnapshotMeta) -> Result<[u8; 32], String> {
    let bytes =
        bincode::serialize(meta).map_err(|error| format!("encode snapshot meta: {error}"))?;
    Ok(crate::model::objects::digest(&bytes))
}

pub(super) fn snapshot_data_payload(bytes: &[u8]) -> Result<(&[u8], [u8; 32]), String> {
    ensure_snapshot_budget(bytes.len())?;
    if bytes.len() < SNAPSHOT_DATA_HEADER_BYTES
        || bytes[..8] != SNAPSHOT_DATA_MAGIC
        || u32::from_be_bytes(bytes[8..12].try_into().unwrap()) != STATE_MACHINE_SNAPSHOT_VERSION
    {
        return Err("unsupported Raft snapshot data envelope".to_string());
    }
    let payload_len = usize::try_from(u64::from_be_bytes(bytes[12..20].try_into().unwrap()))
        .map_err(|_| "Raft snapshot payload length overflows usize".to_string())?;
    if payload_len != bytes.len() - SNAPSHOT_DATA_HEADER_BYTES {
        return Err("Raft snapshot payload length disagrees with its envelope".to_string());
    }
    let meta_digest: [u8; 32] = bytes[20..52].try_into().unwrap();
    let expected_payload_digest: [u8; 16] = bytes[52..68].try_into().unwrap();
    let payload = &bytes[SNAPSHOT_DATA_HEADER_BYTES..];
    let observed_payload_digest: [u8; 16] = crate::model::objects::checksum(payload);
    if observed_payload_digest != expected_payload_digest {
        return Err("Raft snapshot payload digest mismatch".to_string());
    }
    Ok((payload, meta_digest))
}

pub(super) fn validate_snapshot_data_for_meta(
    bytes: &[u8],
    meta: &SnapshotMeta,
) -> Result<(), String> {
    let (_, encoded_meta_digest) = snapshot_data_payload(bytes)?;
    if encoded_meta_digest != snapshot_meta_digest(meta)? {
        return Err("Raft snapshot meta digest mismatch".to_string());
    }
    Ok(())
}

pub(super) fn encode_snapshot_data(
    meta: &SnapshotMeta,
    payload: &StateMachineSnapshot,
) -> Result<Vec<u8>, String> {
    let payload_len = usize::try_from(
        bincode::serialized_size(payload)
            .map_err(|error| format!("measure Raft snapshot payload: {error}"))?,
    )
    .map_err(|_| "Raft snapshot payload length overflows usize".to_string())?;
    let total_len = SNAPSHOT_DATA_HEADER_BYTES
        .checked_add(payload_len)
        .ok_or_else(|| "Raft snapshot size overflow".to_string())?;
    ensure_snapshot_budget(total_len)?;
    let mut bytes = Vec::with_capacity(total_len);
    bytes.extend_from_slice(&SNAPSHOT_DATA_MAGIC);
    bytes.extend_from_slice(&STATE_MACHINE_SNAPSHOT_VERSION.to_be_bytes());
    bytes.extend_from_slice(&(payload_len as u64).to_be_bytes());
    bytes.extend_from_slice(&snapshot_meta_digest(meta)?);
    bytes.extend_from_slice(&[0; 16]);
    bincode::serialize_into(&mut bytes, payload)
        .map_err(|e| format!("encode Raft snapshot payload: {e}"))?;
    if bytes.len() != total_len {
        return Err("Raft snapshot measured size changed during serialization".into());
    }
    let digest = crate::model::objects::checksum(&bytes[SNAPSHOT_DATA_HEADER_BYTES..]);
    bytes[52..68].copy_from_slice(&digest);
    Ok(bytes)
}

pub(super) fn decode_snapshot_payload(bytes: &[u8]) -> Result<StateMachineSnapshot, String> {
    let (payload_bytes, _) = snapshot_data_payload(bytes)?;
    decode_checked_snapshot_payload(payload_bytes)
}

fn decode_checked_snapshot_payload(payload_bytes: &[u8]) -> Result<StateMachineSnapshot, String> {
    let payload: StateMachineSnapshot = bincode::deserialize(payload_bytes).map_err(|error| {
        format!("incompatible Raft snapshot format; clear the pre-release store: {error}")
    })?;
    validate_snapshot_payload(&payload)?;
    Ok(payload)
}

pub(super) fn ensure_log_not_ahead(
    older: &Option<LogId>,
    newer: &Option<LogId>,
    label: &str,
) -> Result<(), String> {
    match (older, newer) {
        (None, _) => Ok(()),
        (Some(_), None) => Err(format!("{label} is ahead of uninitialized state")),
        (Some(older), Some(newer)) if older.index < newer.index => Ok(()),
        (Some(older), Some(newer)) if older.index == newer.index && older == newer => Ok(()),
        _ => Err(format!(
            "{label} is ahead of or conflicts with persistent state"
        )),
    }
}

pub(super) fn validate_stored_snapshot_against_state(
    stored: &StoredSnapshot,
    state: &PersistentState,
) -> Result<(), String> {
    validate_snapshot_data_for_meta(&stored.data, &stored.meta)?;
    ensure_log_not_ahead(
        &stored.meta.last_log_id,
        &state.last_applied_log,
        "Raft snapshot last log",
    )?;
    ensure_log_not_ahead(
        stored.meta.last_membership.log_id(),
        &stored.meta.last_log_id,
        "Raft snapshot membership",
    )?;
    ensure_log_not_ahead(
        stored.meta.last_membership.log_id(),
        state.last_membership.log_id(),
        "Raft snapshot membership",
    )?;
    if stored.meta.last_membership.log_id() == state.last_membership.log_id()
        && stored.meta.last_membership != state.last_membership
    {
        return Err("Raft snapshot membership conflicts with persistent state".to_string());
    }
    if stored.meta.last_log_id == state.last_applied_log
        && stored.meta.last_membership != state.last_membership
    {
        return Err("Raft snapshot metadata conflicts at the current applied log".to_string());
    }
    Ok(())
}

pub(super) fn validate_region_registry(
    map: Option<&ClusterMap>,
    regions: &BTreeMap<u64, WalIdentityV1>,
) -> Result<(), String> {
    if regions.len() > crate::keeper::client::MAX_HOSTED_REGIONS {
        return Err("Region registry exceeds hosted Region limit".into());
    }
    for (&id, seed) in regions {
        seed.validate()?;
        if id != seed.storage_shard_id {
            return Err("Region registry key disagrees with bootstrap identity".into());
        }
    }
    if !regions.is_empty() {
        let map = map.ok_or("registered Regions have no ClusterMap")?;
        map.validate()?;
        let actual: std::collections::BTreeSet<_> =
            map.regions.iter().map(|r| r.region_id).collect();
        if actual != regions.keys().copied().collect() {
            return Err("ClusterMap disagrees with Region registry".into());
        }
    }
    Ok(())
}

pub(super) fn validate_snapshot_payload(payload: &StateMachineSnapshot) -> Result<(), String> {
    if payload.magic != STATE_MACHINE_SNAPSHOT_MAGIC
        || payload.format_version != STATE_MACHINE_SNAPSHOT_VERSION
        || payload.state.magic != PERSISTENT_STATE_MAGIC
        || payload.state.format_version != STATE_MACHINE_SNAPSHOT_VERSION
    {
        return Err("unsupported state-machine snapshot envelope".to_string());
    }
    if let GroupState::Meta {
        cluster_map,
        regions,
    } = &payload.state.group
    {
        validate_region_registry(cluster_map.as_ref(), regions)?;
    }
    let GroupState::Region(region) = &payload.state.group else {
        if !payload.anchors.is_empty()
            || !payload.heads.is_empty()
            || !payload.receipt_floors.is_empty()
            || !payload.receipts.is_empty()
            || !payload.journal.is_empty()
            || !payload.archive_extents.is_empty()
            || !payload.page_bases.is_empty()
            || !payload.compaction_plans.is_empty()
            || !payload.client_receipts.is_empty()
            || payload.archive_projection.is_some()
        {
            return Err("Meta snapshot contains Region data".to_string());
        }
        return Ok(());
    };
    super::requests::validate_receipt_rows(&region.requests, &payload.client_receipts)?;
    if region.region_id == 0 || region.shard_incarnation == 0 {
        return Err("snapshot contains invalid Region metadata".to_string());
    }
    if !region.streams.is_empty() {
        return Err("snapshot duplicated per-stream state inside Region metadata".to_string());
    }

    let mut anchor_images = BTreeMap::new();
    for anchor in &payload.anchors {
        let seq = u64::from_be_bytes(anchor.key[..8].try_into().unwrap());
        let page = u32::from_be_bytes(anchor.key[8..].try_into().unwrap());
        if seq == 0 || page == 0 || seq > region.journal.region_seq {
            return Err("snapshot page anchor is outside its Region cut".into());
        }
        let image = crate::model::page_codec::PageBlock::parse(&anchor.block)?.decode_image()?;
        if anchor_images
            .insert(anchor.key, (anchor.stream, image))
            .is_some()
        {
            return Err("duplicate snapshot page anchor".into());
        }
    }
    for (key, event) in &payload.journal {
        let event_seq = u64::from_be_bytes(
            key.as_slice()
                .try_into()
                .map_err(|_| "invalid Journal key")?,
        );
        if let Some(range) = RegionEvent::encoded_wal_range(event)? {
            let wal = crate::model::protocol::ValidatedWalTxn::from_bytes(&event[range])?;
            let stream = StreamKeyV1::from(&wal.record().identity).digest();
            wal.validate_pages_borrowed(|seq, page| {
                if seq >= event_seq || event_seq - seq > crate::model::page_codec::ANCHOR_SPAN {
                    return Err("snapshot page delta base outside its reference window".into());
                }
                let (owner, image) = anchor_images
                    .get(&anchors::key(seq, page))
                    .ok_or("snapshot delta base missing")?;
                if *owner != stream {
                    return Err("snapshot delta base belongs to another stream".into());
                }
                Ok(image.as_slice())
            })?;
        }
    }
    validate_journal_rows(
        &region.journal,
        &payload.journal,
        region.region_id,
        region.shard_incarnation,
        payload.archive_projection.as_ref(),
        &payload
            .anchors
            .iter()
            .map(|a| {
                (
                    (
                        u64::from_be_bytes(a.key[..8].try_into().unwrap()),
                        u32::from_be_bytes(a.key[8..].try_into().unwrap()),
                    ),
                    (a.stream, a.block.clone()),
                )
            })
            .collect(),
    )?;
    let mut heads = BTreeMap::<Vec<u8>, ShardStateV1>::new();
    for (key, value) in &payload.heads {
        let head: ShardStateV1 = bincode::deserialize(value)
            .map_err(|error| format!("decode snapshot database head: {error}"))?;
        head.validate()?;
        if head.identity.storage_shard_id != region.region_id
            || head.identity.shard_incarnation != region.shard_incarnation
            || *key != encode_stream_key(&StreamKeyV1::from(&head.identity))?
            || heads.insert(key.clone(), head).is_some()
        {
            return Err("snapshot contains an invalid or duplicate database head".to_string());
        }
    }
    if heads.is_empty() {
        return Err("Region snapshot contains no database heads".to_string());
    }
    for (_, bytes) in &payload.client_receipts {
        let receipt = RequestReceipt::decode(bytes)?;
        let key = encode_stream_key(&receipt.stream)?;
        let head = heads
            .get(&key)
            .ok_or("client receipt has no database head")?;
        if receipt.commit_lsn > head.commit_lsn
            || receipt.completed_region_seq > region.journal.region_seq
            || receipt.writer_epoch > head.writer_epoch
        {
            return Err("client receipt is ahead of snapshot cut".into());
        }
    }
    for bytes in [&region.recovery.current, &region.recovery.pending]
        .into_iter()
        .flatten()
    {
        let root = crate::formats::recovery::RecoveryRoot::decode(bytes)?;
        if root.namespace.region_id != region.region_id
            || root.namespace.incarnation != region.shard_incarnation
            || root.cursor.seq > region.journal.archived_seq
            || root.cursor.revision > region.journal.archive_revision
        {
            return Err("RecoveryRoot is ahead of snapshot archive cut".into());
        }
    }
    let mut latest_bases = BTreeMap::new();
    for (key, bytes) in &payload.page_bases {
        let installed: InstalledBase = bincode::deserialize(bytes).map_err(|e| e.to_string())?;
        let manifest = installed.manifest()?;
        let stream = StreamKeyV1::from(&manifest.identity);
        let head_key = encode_stream_key(&stream)?;
        let head = heads.get(&head_key).ok_or("base has no database head")?;
        if *key != stream_record_key(&stream, manifest.position.lsn)?
            || manifest.identity != head.identity
            || manifest.position.lsn > head.base_lsn
        {
            return Err("snapshot Page Base identity/cut mismatch".into());
        }
        latest_bases.insert(
            head_key,
            (manifest.position.lsn, installed.reference.digest),
        );
    }
    for (key, head) in &heads {
        if let Some((lsn, digest)) = latest_bases.get(key) {
            if *lsn != head.base_lsn || *digest != head.base_manifest_digest {
                return Err("snapshot current Page Base missing".into());
            }
        }
    }
    for (key, bytes) in &payload.compaction_plans {
        let plan: CompactionPlan = bincode::deserialize(bytes).map_err(|e| e.to_string())?;
        plan.validate()?;
        let head = heads
            .get(key)
            .ok_or("snapshot compaction plan has no head")?;
        if *key != encode_stream_key(&StreamKeyV1::from(&plan.identity))?
            || plan.identity != head.identity
            || plan.expected_base
                != (BaseVersion {
                    lsn: head.base_lsn,
                    manifest_digest: head.base_manifest_digest,
                })
            || plan.target.lsn > head.archived_lsn
            || plan.timeline_epoch != head.writer_epoch
        {
            return Err("snapshot compaction plan fence mismatch".into());
        }
    }
    let mut extent_ends = BTreeMap::new();
    for (key, bytes) in &payload.archive_extents {
        let extent: journal::ArchiveExtent =
            bincode::deserialize(bytes).map_err(|e| e.to_string())?;
        let head_key = key
            .get(..key.len().checked_sub(8).ok_or("short archive extent key")?)
            .ok_or("short archive extent key")?;
        let head = heads
            .get(head_key)
            .ok_or("snapshot archive extent has no matching database")?;
        let stream = StreamKeyV1::from(&head.identity);
        if *key != stream_record_key(&stream, extent.first_lsn)?
            || extent.first_lsn == 0
            || !extent.pages.is_valid()
            || extent.last_lsn < extent.first_lsn
            || extent.last_lsn > head.archived_lsn
            || extent.segment.size > journal::MAX_SEGMENT_BYTES as u64
            || extent.segment.digest == [0; 32]
            || extent.index.length == 0
            || extent.index.length > journal::MAX_FOOTER_BYTES as u64
            || extent.index.digest == [0; 32]
            || extent
                .index
                .offset
                .checked_add(extent.index.length)
                .is_none_or(|end| end > extent.segment.size)
            || match extent_ends.get(head_key).copied() {
                Some(end) => end + 1 != extent.first_lsn,
                None => extent.first_lsn > head.retention.gc_floor.saturating_add(1),
            }
        {
            return Err("snapshot archive extent range/coverage conflict".into());
        }
        extent_ends.insert(head_key.to_vec(), extent.last_lsn);
    }
    if region.journal.archive_revision > 0 {
        for (key, head) in &heads {
            if extent_ends
                .get(key)
                .copied()
                .unwrap_or(head.retention.gc_floor)
                != head.archived_lsn
            {
                return Err("snapshot archived database has incomplete extent coverage".into());
            }
        }
    }
    for (key, head) in &heads {
        if head.base_lsn != 0 && !latest_bases.contains_key(key) {
            return Err("snapshot compacted head has no Page Base".into());
        }
    }
    let mut floors = BTreeMap::<Vec<u8>, u64>::new();
    for (key, floor) in &payload.receipt_floors {
        let head = heads
            .get(key)
            .ok_or_else(|| "receipt floor has no database head".to_string())?;
        if *floor > head.commit_lsn || floors.insert(key.clone(), *floor).is_some() {
            return Err("snapshot contains an invalid receipt floor".to_string());
        }
    }

    // Keep encoded page slices; validation needs one decoded page at a time,
    // never an expanded copy of the entire compressed snapshot.
    let mut records_by_stream =
        BTreeMap::<Vec<u8>, Vec<crate::model::protocol::ValidatedWalTxn<'_>>>::new();
    let mut session_bytes_by_stream = BTreeMap::<Vec<u8>, u64>::new();
    // WAL has one owner: the unarchived journal. The record table is only a
    // derived page lookup index; archived pages are resolved through extents.
    for (_, event) in &payload.journal {
        let Some(range) = RegionEvent::encoded_wal_range(event)? else {
            continue;
        };
        let value = &event[range];
        let validated = crate::model::protocol::ValidatedWalTxn::from_bytes(value)
            .map_err(|error| format!("decode snapshot Region record: {error}"))?;
        let record = validated.record();
        let stream = StreamKeyV1::from(&record.identity);
        let head_key = encode_stream_key(&stream)?;
        let head = heads
            .get(&head_key)
            .ok_or_else(|| "snapshot Region record has no database head".to_string())?;
        if record.identity != head.identity
            || record.commit_lsn <= head.archived_lsn
            || record.commit_lsn > head.commit_lsn
            || record.writer_epoch > head.writer_epoch
            || record.wal_generation != head.wal_generation
            || record.page_size != head.page_size
        {
            return Err("snapshot Region record disagrees with database head".to_string());
        }
        if record.commit_lsn > head.generation_start_lsn {
            let session_bytes = session_bytes_by_stream.entry(head_key.clone()).or_default();
            *session_bytes = session_bytes
                .checked_add(record.logical_bytes()? as u64)
                .ok_or_else(|| "snapshot WAL session byte budget overflow".to_string())?;
        }
        records_by_stream
            .entry(head_key)
            .or_default()
            .push(validated);
    }
    for (key, head) in &heads {
        let mut expected = head.archived_lsn.saturating_add(1);
        let mut previous_frame = 0u32;
        let mut previous_salt = [0; 8];
        let mut previous_checksum = [0; 2];
        let mut last_digest = None;
        for validated in records_by_stream.get(key).into_iter().flatten() {
            let record = validated.record();
            if record.commit_lsn == head.generation_start_lsn
                && record.db_size_after_commit != head.generation_start_page_count
            {
                return Err("snapshot WAL session MAIN geometry disagrees with its cut".into());
            }
            if record.commit_lsn != expected
                || record.previous_lsn.saturating_add(1) != record.commit_lsn
            {
                return Err("snapshot Region tail is not contiguous".to_string());
            }
            if record.start_frame == 1 {
                previous_frame = 0;
                previous_salt = [0; 8];
                previous_checksum = [0; 2];
            }
            if previous_frame == 0 {
                if record.start_frame != 1 && expected != head.archived_lsn.saturating_add(1) {
                    return Err("snapshot WAL generation does not start at frame 1".into());
                }
            } else if record.start_frame != previous_frame.saturating_add(1)
                || record.wal_salt != previous_salt
                || record.checksum_start != previous_checksum
            {
                return Err("snapshot WAL checksum chain is discontinuous".into());
            }
            previous_frame = record.end_frame;
            previous_salt = record.wal_salt;
            previous_checksum = record.checksum_end;
            last_digest = Some(validated.digest());
            expected = expected.saturating_add(1);
        }
        if expected != head.commit_lsn.saturating_add(1) {
            return Err("snapshot Region tail stops before commit_lsn".to_string());
        }
        let tail_session_bytes = session_bytes_by_stream.get(key).copied().unwrap_or(0);
        // Once a prefix is archived its validated counters live in the head,
        // just like its commit digest. Do not retain page payloads to recount
        // that prefix. With a complete session in the journal, check equality.
        if tail_session_bytes > head.wal_session_command_bytes
            || (head.archived_lsn <= head.generation_start_lsn
                && tail_session_bytes != head.wal_session_command_bytes)
        {
            return Err("snapshot WAL session budget disagrees with journal tail".into());
        }
        if head.archived_lsn == head.commit_lsn && head.archived_commit_digest != head.commit_digest
        {
            return Err("snapshot archived head digest mismatch".into());
        }
        if head.commit_lsn > head.archived_lsn.max(head.generation_start_lsn)
            && (previous_frame != head.last_frame
                || previous_salt != head.wal_salt
                || previous_checksum != head.checksum_end
                || last_digest != Some(head.commit_digest))
        {
            return Err("snapshot Region tail does not reproduce database head".into());
        }
    }
    let mut receipt_ids = BTreeMap::<Vec<u8>, ()>::new();
    let mut receipts_by_record = BTreeMap::<(Vec<u8>, u64), CommitReceipt>::new();
    for (key, value) in &payload.receipts {
        let receipt: CommitReceipt = bincode::deserialize(value)
            .map_err(|error| format!("decode snapshot receipt: {error}"))?;
        let head_key = key
            .get(
                ..key.len().checked_sub(8).ok_or_else(|| {
                    "snapshot receipt key is shorter than its LSN suffix".to_string()
                })?,
            )
            .ok_or_else(|| "snapshot receipt key is malformed".to_string())?;
        let head = heads
            .get(head_key)
            .ok_or_else(|| "snapshot receipt has no database head".to_string())?;
        let floor = floors.get(head_key).copied().unwrap_or(0);
        if receipt.region_seq == 0
            || receipt.region_seq > region.journal.region_seq
            || receipt.region_id != region.region_id
            || receipt.commit_lsn <= floor
            || receipt.commit_lsn > head.commit_lsn
            || receipt.request_id == [0; 16]
            || receipt.leader_id == 0
            || receipt.term == 0
            || *key != stream_record_key(&StreamKeyV1::from(&head.identity), receipt.commit_lsn)?
        {
            return Err("snapshot contains an invalid receipt".to_string());
        }
        let request_key =
            stream_request_key(&StreamKeyV1::from(&head.identity), receipt.request_id)?;
        if receipt_ids.insert(request_key, ()).is_some() {
            return Err("snapshot contains a duplicate receipt request".to_string());
        }
        if receipt.commit_lsn > head.archived_lsn {
            let record = records_by_stream
                .get(head_key)
                .and_then(|records| {
                    records
                        .binary_search_by_key(&receipt.commit_lsn, |wal| wal.record().commit_lsn)
                        .ok()
                        .map(|index| records[index].record())
                })
                .ok_or_else(|| "snapshot receipt has no retained WAL record".to_string())?;
            if record.request_id != receipt.request_id
                || record.request_digest != receipt.request_digest
            {
                return Err("snapshot receipt disagrees with WAL request identity".into());
            }
        }
        receipts_by_record.insert((head_key.to_vec(), receipt.commit_lsn), receipt);
    }
    for (head_key, records) in &records_by_stream {
        let floor = floors.get(head_key).copied().unwrap_or(0);
        for validated in records {
            let record = validated.record();
            if record.commit_lsn > floor
                && !receipts_by_record.contains_key(&(head_key.clone(), record.commit_lsn))
            {
                return Err("snapshot retained WAL record has no request receipt".into());
            }
        }
    }
    Ok(())
}

impl PersistentStateMachine {
    pub(super) fn snapshot_payload(
        &self,
        state: &PersistentState,
        store: &MemStore,
        full_validate: bool,
    ) -> Result<StateMachineSnapshot, StorageError<RaftTypeConfig>> {
        let subject = ErrorSubject::StateMachine;
        macro_rules! r {
            ($expression:expr) => {
                $expression
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?
            };
        }
        let archive_projection = store.archive_projection.as_deref().cloned();
        let journal = match &state.group {
            GroupState::Region(region) => store
                .journal
                .range((
                    std::ops::Bound::Excluded(region.journal.archived_seq),
                    std::ops::Bound::Unbounded,
                ))
                .map(|(&seq, event)| (seq.to_be_bytes().to_vec(), event.bytes.as_ref().clone()))
                .collect::<Vec<_>>(),
            GroupState::Meta { .. } => store
                .journal
                .iter()
                .map(|(&seq, event)| (seq.to_be_bytes().to_vec(), event.bytes.as_ref().clone()))
                .collect::<Vec<_>>(),
        };
        let mut heads = Vec::with_capacity(store.heads.len());
        for (stream, head) in &store.heads {
            heads.push((r!(encode_stream_key(stream)), r!(bincode::serialize(head))));
        }
        heads.sort_by(|a, b| a.0.cmp(&b.0));

        let mut archive_extents = Vec::new();
        for (stream, map) in &store.archive_extents {
            for (&lsn, extent) in map {
                archive_extents.push((
                    r!(stream_record_key(stream, lsn)),
                    r!(bincode::serialize(extent.as_ref())),
                ));
            }
        }
        archive_extents.sort_by(|a, b| a.0.cmp(&b.0));

        let mut page_bases = Vec::new();
        for (stream, map) in &store.page_bases {
            for (&lsn, entry) in map {
                page_bases.push((
                    r!(stream_record_key(stream, lsn)),
                    r!(bincode::serialize(&entry.installed)),
                ));
            }
        }
        page_bases.sort_by(|a, b| a.0.cmp(&b.0));

        let mut compaction_plans = Vec::with_capacity(store.compaction_plans.len());
        for (stream, plan) in &store.compaction_plans {
            compaction_plans.push((r!(encode_stream_key(stream)), r!(bincode::serialize(plan))));
        }
        compaction_plans.sort_by(|a, b| a.0.cmp(&b.0));

        let client_receipts = store
            .client_receipts
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect::<Vec<_>>();

        let mut receipt_floors = Vec::with_capacity(store.receipt_floors.len());
        for (stream, &floor) in &store.receipt_floors {
            receipt_floors.push((r!(encode_stream_key(stream)), floor));
        }
        receipt_floors.sort_by(|a, b| a.0.cmp(&b.0));

        let mut receipts = Vec::new();
        let mut byte_count = 0usize;
        for (stream, map) in &store.receipts {
            let floor = store.receipt_floors.get(stream).copied().unwrap_or(0);
            for (&lsn, receipt) in
                map.range((std::ops::Bound::Excluded(floor), std::ops::Bound::Unbounded))
            {
                let key = r!(stream_record_key(stream, lsn));
                let value = r!(bincode::serialize(receipt));
                byte_count = byte_count
                    .checked_add(key.len().saturating_add(value.len()))
                    .ok_or_else(|| {
                        storage_error(subject.clone(), ErrorVerb::Read, "snapshot size overflow")
                    })?;
                if receipts.len() >= MAX_SNAPSHOT_ROWS || byte_count > MAX_SNAPSHOT_BYTES {
                    return Err(storage_error(
                        subject.clone(),
                        ErrorVerb::Read,
                        "Raft snapshot exceeds the in-memory safety limit",
                    ));
                }
                receipts.push((key, value));
            }
        }
        receipts.sort_by(|a, b| a.0.cmp(&b.0));

        let anchors = store
            .anchors
            .iter()
            .map(|(&(seq, page), anchor)| anchors::SnapshotAnchor {
                key: anchors::key(seq, page),
                stream: anchor.stream,
                block: anchor.as_slice().to_vec(),
            })
            .collect::<Vec<_>>();

        let payload = StateMachineSnapshot {
            anchors,
            magic: STATE_MACHINE_SNAPSHOT_MAGIC,
            format_version: STATE_MACHINE_SNAPSHOT_VERSION,
            state: state.clone(),
            heads,
            receipt_floors,
            receipts,
            journal,
            archive_projection,
            archive_extents,
            page_bases,
            compaction_plans,
            client_receipts,
        };
        if full_validate {
            validate_snapshot_payload(&payload)
                .map_err(|error| storage_error(subject, ErrorVerb::Read, error))?;
        }
        Ok(payload)
    }

    pub(super) fn install_snapshot_payload(
        &self,
        payload: &StateMachineSnapshot,
        stored: &StoredSnapshot,
    ) -> Result<(), StorageError<RaftTypeConfig>> {
        let subject = ErrorSubject::Snapshot(Some(stored.meta.signature()));
        validate_snapshot_payload(payload)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        validate_snapshot_data_for_meta(&stored.data, &stored.meta)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        macro_rules! w {
            ($expression:expr) => {
                $expression
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?
            };
        }

        let mut mem = MemStore::default();
        if let GroupState::Region(region) = &payload.state.group {
            mem.anchor_watermark = region.journal.archived_seq;
        }
        for anchor in &payload.anchors {
            let seq = u64::from_be_bytes(anchor.key[..8].try_into().unwrap());
            let page = u32::from_be_bytes(anchor.key[8..].try_into().unwrap());
            let block = Arc::new(anchor.block.clone());
            let value = w!(AnchorValue::new(
                anchor.stream,
                block,
                0,
                anchor.block.len()
            ));
            mem.anchors.insert((seq, page), value);
        }
        let mut local_bytes = 0u64;
        for (key, value) in &payload.journal {
            let seq = u64::from_be_bytes(w!(key
                .as_slice()
                .try_into()
                .map_err(|_| "invalid Journal key")));
            local_bytes = local_bytes.checked_add(value.len() as u64).ok_or_else(|| {
                storage_error(
                    subject.clone(),
                    ErrorVerb::Write,
                    "snapshot journal byte count overflow",
                )
            })?;
            let event_arc = Arc::new(value.clone());
            let record = if let Some(range) = w!(RegionEvent::encoded_wal_range(value)) {
                let command = &value[range.clone()];
                let identity = w!(WalTxnRecordV1::encoded_identity(command));
                let lsn = w!(WalTxnRecordV1::encoded_lsn(command));
                let stream = StreamKeyV1::from(&identity);
                let slice = w!(RecordSlice::new(
                    Arc::clone(&event_arc),
                    range.start,
                    range.len()
                ));
                mem.records
                    .entry(stream.clone())
                    .or_default()
                    .insert(lsn, slice);
                Some((stream, lsn, range.start))
            } else {
                None
            };
            mem.journal.insert(
                seq,
                EventBlob {
                    bytes: event_arc,
                    record,
                },
            );
        }
        mem.journal_local_bytes = local_bytes;
        mem.archive_projection = payload.archive_projection.clone().map(Arc::new);

        for (_, bytes) in &payload.heads {
            let head: ShardStateV1 = w!(bincode::deserialize(bytes));
            let stream = StreamKeyV1::from(&head.identity);
            if head.retention.gc_floor > 0 {
                mem.gc_history_through
                    .insert(stream.clone(), head.retention.gc_floor);
            }
            mem.heads.insert(stream, head);
        }
        for (key, bytes) in &payload.archive_extents {
            let (stream, first_lsn) = w!(decode_stream_record_key(key));
            let extent: journal::ArchiveExtent = w!(bincode::deserialize(bytes));
            mem.archive_extents
                .entry(stream)
                .or_default()
                .insert(first_lsn, Arc::new(extent));
        }
        for (_, bytes) in &payload.page_bases {
            let installed: InstalledBase = w!(bincode::deserialize(bytes));
            let entry = Arc::new(w!(BaseEntry::new(installed)));
            let stream = StreamKeyV1::from(&entry.manifest.identity);
            let lsn = entry.manifest.position.lsn;
            mem.page_bases.entry(stream).or_default().insert(lsn, entry);
        }
        for (_, bytes) in &payload.compaction_plans {
            let plan: CompactionPlan = w!(bincode::deserialize(bytes));
            let stream = StreamKeyV1::from(&plan.identity);
            mem.compaction_plans.insert(stream, plan);
        }
        for (key, value) in &payload.client_receipts {
            mem.client_receipts.insert(key.clone(), value.clone());
        }
        for (key, floor) in &payload.receipt_floors {
            let stream = w!(decode_stream_key(key));
            mem.receipt_floors.insert(stream, *floor);
        }
        for (key, bytes) in &payload.receipts {
            let (stream, lsn) = w!(decode_stream_record_key(key));
            let receipt: CommitReceipt = w!(bincode::deserialize(bytes));
            mem.receipts.entry(stream).or_default().insert(lsn, receipt);
        }
        let (metadata, payload) = mem.memory_bytes();
        let mut store = self.database.write();
        *store = mem;
        let pages = self
            .page_indexes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .memory_bytes();
        self.retained_memory_bytes
            .store(metadata + payload as u64 + pages as u64, Ordering::Relaxed);
        Ok(())
    }
}
impl RaftSnapshotBuilder<RaftTypeConfig> for PersistentStateMachine {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn build_snapshot(&mut self) -> Result<Snapshot, io::Error> {
        // Hold the state lock only long enough to clone metadata and Arc-backed
        // MemStore handles; serialization and disk checkpoint run in spawn_blocking.
        let state_guard = self.state.read().await;
        let state = state_guard.clone();
        let mem = self.database.read().clone();
        drop(state_guard);
        self.snapshot_index.fetch_add(1, Ordering::Relaxed);
        let this = self.clone();
        let (meta, data) = tokio::task::spawn_blocking(move || {
            let mut payload = this.snapshot_payload(&state, &mem, false)?;
            drop(mem);
            let meta = SnapshotMeta {
                last_log_id: state.last_applied_log,
                last_membership: state.last_membership,
            };
            this.persist_snapshot(&meta, &mut payload)?;
            let data = encode_snapshot_data(&meta, &payload)
                .map_err(|e| storage_error(ErrorSubject::StateMachine, ErrorVerb::Read, e))?;
            Ok::<_, StorageError<RaftTypeConfig>>((meta, data))
        })
        .await
        .map_err(|e| storage_error(ErrorSubject::StateMachine, ErrorVerb::Read, e))??;
        let mut latest = self.current_snapshot.write().await;
        if latest
            .as_ref()
            .is_none_or(|old| old.last_log_id <= meta.last_log_id)
        {
            *latest = Some(meta.clone());
        }
        Ok(Snapshot {
            meta,
            snapshot: Cursor::new(data),
        })
    }
}

impl RaftStateMachine<RaftTypeConfig> for PersistentStateMachine {
    type SnapshotBuilder = Self;
    type SnapshotData = Cursor<Vec<u8>>;

    async fn applied_state(&mut self) -> Result<(Option<LogId>, StoredMembership), io::Error> {
        let state = self.state.read().await;
        Ok((state.last_applied_log, state.last_membership.clone()))
    }

    async fn apply<S>(&mut self, mut entries: S) -> Result<(), io::Error>
    where
        S: futures_util::Stream<
                Item = Result<openraft::storage::EntryResponder<RaftTypeConfig>, io::Error>,
            > + Unpin
            + openraft::OptionalSend,
    {
        use futures_util::StreamExt;
        while let Some(entry) = entries.next().await {
            let (entry, responder) = entry?;
            let response = self.apply_entry(entry).await?;
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        snapshot: Cursor<Vec<u8>>,
    ) -> Result<(), io::Error> {
        self.install_snapshot_data(meta, snapshot).await?;
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot>, io::Error> {
        let database = self.database.clone();
        tokio::task::spawn_blocking(move || {
            let Some(stored) = read_snapshot(&database).map_err(io::Error::other)? else {
                return Ok(None);
            };
            if stored.meta.last_log_id.is_none() {
                return Ok(None);
            }
            Ok(Some(Snapshot {
                meta: stored.meta,
                snapshot: Cursor::new(stored.data),
            }))
        })
        .await
        .map_err(io::Error::other)?
    }
}

impl openraft_legacy::network_v1::SnapshotReceiverFactory<RaftTypeConfig>
    for PersistentStateMachine
{
    type SnapshotReceiver = Cursor<Vec<u8>>;

    async fn begin_receiving_snapshot(&mut self) -> Result<Self::SnapshotReceiver, io::Error> {
        Ok(Cursor::new(Vec::new()))
    }
}

impl PersistentStateMachine {
    async fn apply_entry(&self, entry: Entry) -> Result<Vec<u8>, StorageError<RaftTypeConfig>> {
        #[cfg(feature = "benchmarks")]
        let lock_start = crate::support::commit_trace::now();
        let mut current = self.state.write().await;
        #[cfg(feature = "benchmarks")]
        let trace = match &current.group {
            GroupState::Region(region) => crate::support::commit_trace::now()
                .map(|start| ((region.region_id, region.shard_incarnation), start)),
            GroupState::Meta { .. } => None,
        };
        #[cfg(feature = "benchmarks")]
        if let (Some(start), Some((region, end))) = (lock_start, trace) {
            crate::support::commit_trace::record(
                region,
                crate::support::commit_trace::Phase::ApplyLock,
                (entry.log_id.index, entry.log_id.index),
                start,
                end,
            );
        }
        // Each Raft entry is an atomic application transaction. Later
        // entries must observe all earlier table updates during replay.
        // Memory commits need no fsync, so there is no durability cost to
        // keeping the same order regardless of Raft's delivery batching.
        let mut state = current.clone();
        let mut changes = StateChanges::default();
        state.last_applied_log = Some(entry.log_id);
        let response = match entry.payload {
            EntryPayload::Blank => RaftAppResponse::Empty,
            EntryPayload::Membership(membership) => {
                state.last_membership = StoredMembership::new(Some(entry.log_id), membership);
                RaftAppResponse::Empty
            }
            EntryPayload::Normal(bytes) => match bincode::deserialize(&bytes) {
                Ok(request) => {
                    let store = self.database.read();
                    self.apply_request(&store, &mut state, request, entry.log_id, &mut changes)?
                }
                Err(error) => RaftAppResponse::Commit(Err(RpcError::Protocol(format!(
                    "decode Raft application request: {error}"
                )))),
            },
        };
        let encoded = encode_response(&response).map_err(|error| {
            storage_error(ErrorSubject::Apply(entry.log_id), ErrorVerb::Write, error)
        })?;
        #[cfg(feature = "benchmarks")]
        if let (Some((region, start)), Some(end)) = (trace, crate::support::commit_trace::now()) {
            crate::support::commit_trace::record(
                region,
                crate::support::commit_trace::Phase::ApplyCommand,
                (entry.log_id.index, entry.log_id.index),
                start,
                end,
            );
        }
        let gc_needed =
            !changes.gc_history_through.is_empty() || changes.gc_journal_through.is_some();
        self.persist_state_and_changes(&state, &changes)?;
        #[cfg(feature = "benchmarks")]
        let persisted_at = crate::support::commit_trace::now();
        *current = state;
        if let GroupState::Region(region) = &current.group {
            self.unarchived_bytes
                .store(region.journal.unarchived_bytes, Ordering::Release);
        }
        if changes.gc_journal_through.is_some() {
            crate::support::failpoint::crash("journal-confirm-before-local-prune");
        }
        if gc_needed {
            self.schedule_gc();
        }
        #[cfg(feature = "benchmarks")]
        if let Some((region, start)) = trace {
            use crate::support::commit_trace::{self, Phase};
            let end = commit_trace::now().unwrap_or(start);
            if let Some(persisted) = persisted_at {
                commit_trace::record(
                    region,
                    Phase::ApplyComplete,
                    (entry.log_id.index, entry.log_id.index),
                    persisted,
                    end,
                );
            }
            let phase = match response {
                RaftAppResponse::ArchiveDecision(_) => Phase::ArchiveDecision,
                RaftAppResponse::ArchiveConfirmed(_) => Phase::ArchiveConfirm,
                _ => Phase::Apply,
            };
            commit_trace::record(
                region,
                phase,
                (entry.log_id.index, entry.log_id.index),
                start,
                end,
            );
        }
        Ok(encoded)
    }

    #[cfg(test)]
    pub(super) async fn apply_for_test(
        &self,
        entries: impl IntoIterator<Item = Entry>,
    ) -> Result<Vec<Vec<u8>>, StorageError<RaftTypeConfig>> {
        let mut responses = Vec::new();
        for entry in entries {
            responses.push(self.apply_entry(entry).await?);
        }
        Ok(responses)
    }

    async fn install_snapshot_data(
        &mut self,
        meta: &SnapshotMeta,
        snapshot: Cursor<Vec<u8>>,
    ) -> Result<(), StorageError<RaftTypeConfig>> {
        // Block all Region reads before touching MemStore and keep the guard until
        // both memory tables and application metadata name the same snapshot.
        let mut current = self.state.write().await;
        let subject = ErrorSubject::Snapshot(Some(meta.signature()));
        let data = snapshot.into_inner();
        let (payload_bytes, meta_digest) = snapshot_data_payload(&data)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        if snapshot_meta_digest(meta)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?
            != meta_digest
        {
            return Err(storage_error(
                subject,
                ErrorVerb::Read,
                "Raft snapshot meta digest mismatch",
            ));
        }
        let mut payload = decode_checked_snapshot_payload(payload_bytes)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
        if payload.state.last_applied_log != meta.last_log_id
            || payload.state.last_membership != meta.last_membership
        {
            return Err(storage_error(
                subject,
                ErrorVerb::Read,
                "Raft snapshot payload metadata disagrees with its checked header",
            ));
        }
        let stored = StoredSnapshot {
            meta: meta.clone(),
            data,
        };
        // Publish the self-contained image before acknowledging installation.
        if !self.persist_snapshot(&stored.meta, &mut payload)? {
            return Err(storage_error(
                subject,
                ErrorVerb::Write,
                "snapshot is older than the published recovery checkpoint",
            ));
        }
        self.install_snapshot_payload(&payload, &stored)?;
        *current = payload.state;
        let bytes = match &current.group {
            GroupState::Region(region) => region.journal.unarchived_bytes,
            GroupState::Meta { .. } => 0,
        };
        self.unarchived_bytes.store(bytes, Ordering::Release);
        let mut latest = self.current_snapshot.write().await;
        if latest
            .as_ref()
            .is_none_or(|old| old.last_log_id <= stored.meta.last_log_id)
        {
            *latest = Some(stored.meta);
        }
        Ok(())
    }
}
