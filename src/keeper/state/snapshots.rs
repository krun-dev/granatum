//! Raft snapshot codec, validation, construction and installation.
use super::*;
pub(super) fn snapshot_meta_digest(
    meta: &SnapshotMeta<NodeId, BasicNode>,
) -> Result<[u8; 32], String> {
    let bytes =
        bincode::serialize(meta).map_err(|error| format!("encode snapshot meta: {error}"))?;
    Ok(Fingerprint::digest(bytes))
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
    let expected_payload_digest: [u8; 32] = bytes[52..84].try_into().unwrap();
    let payload = &bytes[SNAPSHOT_DATA_HEADER_BYTES..];
    let observed_payload_digest: [u8; 32] = crate::model::objects::checksum(payload);
    if observed_payload_digest != expected_payload_digest {
        return Err("Raft snapshot payload digest mismatch".to_string());
    }
    Ok((payload, meta_digest))
}

pub(super) fn validate_snapshot_data_for_meta(
    bytes: &[u8],
    meta: &SnapshotMeta<NodeId, BasicNode>,
) -> Result<(), String> {
    let (_, encoded_meta_digest) = snapshot_data_payload(bytes)?;
    if encoded_meta_digest != snapshot_meta_digest(meta)? {
        return Err("Raft snapshot meta digest mismatch".to_string());
    }
    Ok(())
}

pub(super) fn encode_snapshot_data(
    meta: &SnapshotMeta<NodeId, BasicNode>,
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
    bytes.extend_from_slice(&[0; 32]);
    bincode::serialize_into(&mut bytes, payload)
        .map_err(|e| format!("encode Raft snapshot payload: {e}"))?;
    if bytes.len() != total_len {
        return Err("Raft snapshot measured size changed during serialization".into());
    }
    let digest = crate::model::objects::checksum(&bytes[SNAPSHOT_DATA_HEADER_BYTES..]);
    bytes[52..84].copy_from_slice(&digest);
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
    older: &Option<LogId<NodeId>>,
    newer: &Option<LogId<NodeId>>,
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
        if !payload.heads.is_empty()
            || !payload.catalogs.is_empty()
            || !payload.receipt_floors.is_empty()
            || !payload.records.is_empty()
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
    if !region.streams.is_empty() || !region.catalogs.is_empty() {
        return Err("snapshot duplicated per-stream state inside Region metadata".to_string());
    }

    validate_journal_rows(
        &region.journal,
        &payload.journal,
        region.region_id,
        region.shard_incarnation,
        payload.archive_projection.as_ref(),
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
    let mut catalogs = BTreeMap::<Vec<u8>, CatalogStateV1>::new();
    for (key, value) in &payload.catalogs {
        let catalog_state: CatalogStateV1 = bincode::deserialize(value)
            .map_err(|error| format!("decode snapshot catalog state: {error}"))?;
        let head = heads
            .get(key)
            .ok_or_else(|| "catalog state has no database head".to_string())?;
        validate_catalog_state(head, &catalog_state)?;
        if head.base_lsn > catalog_state.sealed.head_lsn && !latest_bases.contains_key(key) {
            return Err("snapshot compacted head has no Page Base".into());
        }
        if catalogs.insert(key.clone(), catalog_state).is_some() {
            return Err("snapshot contains a duplicate catalog state".to_string());
        }
    }
    for (key, head) in &heads {
        if head.base_manifest_digest != [0; 32] && !catalogs.contains_key(key) {
            return Err("initialized database head has no catalog state".to_string());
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

    let mut records_by_stream = BTreeMap::<Vec<u8>, Vec<WalTxnRecordV1>>::new();
    let mut active_bytes_by_stream = BTreeMap::<Vec<u8>, u64>::new();
    let mut session_bytes_by_stream = BTreeMap::<Vec<u8>, u64>::new();
    let mut frozen_bytes_by_stream = BTreeMap::<Vec<u8>, u64>::new();
    for (key, value) in &payload.records {
        let command = RaftCommandV1::decode(value)
            .map_err(|error| format!("decode snapshot Region record: {error}"))?;
        let RaftCommandV1::CommitWal(record) = command;
        record.validate()?;
        let stream = StreamKeyV1::from(&record.identity);
        let head_key = encode_stream_key(&stream)?;
        let head = heads
            .get(&head_key)
            .ok_or_else(|| "snapshot Region record has no database head".to_string())?;
        let in_frozen_generation = head
            .frozen_generation
            .as_ref()
            .is_some_and(|frozen| record.commit_lsn <= frozen.end_lsn);
        let expected_generation = head
            .frozen_generation
            .as_ref()
            .filter(|_| in_frozen_generation)
            .map(|frozen| frozen.wal_generation)
            .unwrap_or(head.wal_generation);
        if record.identity != head.identity
            || record.commit_lsn <= head.retained_floor_lsn()
            || record.commit_lsn > head.commit_lsn
            || record.writer_epoch > head.writer_epoch
            || record.wal_generation != expected_generation
            || record.page_size != head.page_size
            || *key != stream_record_key(&stream, record.commit_lsn)?
        {
            return Err("snapshot Region record disagrees with database head".to_string());
        }
        let retained_bytes = if in_frozen_generation {
            frozen_bytes_by_stream.entry(head_key.clone()).or_default()
        } else {
            active_bytes_by_stream.entry(head_key.clone()).or_default()
        };
        *retained_bytes = retained_bytes
            .checked_add(value.len() as u64)
            .ok_or_else(|| "snapshot Region byte budget overflow".to_string())?;
        if record.commit_lsn > head.generation_start_lsn {
            let session_bytes = session_bytes_by_stream.entry(head_key.clone()).or_default();
            *session_bytes = session_bytes
                .checked_add(value.len() as u64)
                .ok_or_else(|| "snapshot WAL session byte budget overflow".to_string())?;
        }
        records_by_stream.entry(head_key).or_default().push(*record);
    }
    for (key, head) in &heads {
        let mut expected = head.retained_floor_lsn().saturating_add(1);
        let mut previous_frame = 0u32;
        let mut previous_salt = [0; 8];
        let mut previous_checksum = [0; 2];
        let mut last_digest = None;
        let mut frozen_end_record = None;
        for record in records_by_stream.get(key).into_iter().flatten() {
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
                if record.start_frame != 1
                    && expected != head.retained_floor_lsn().saturating_add(1)
                {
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
            last_digest = Some(record.digest()?);
            if head
                .frozen_generation
                .as_ref()
                .is_some_and(|frozen| record.commit_lsn == frozen.end_lsn)
            {
                frozen_end_record = Some(record);
            }
            expected = expected.saturating_add(1);
        }
        if expected != head.commit_lsn.saturating_add(1) {
            return Err("snapshot Region tail stops before commit_lsn".to_string());
        }
        if !latest_bases.contains_key(key)
            && head.retained_floor_lsn() == head.base_lsn
            && active_bytes_by_stream.get(key).copied().unwrap_or(0)
                != head.generation_command_bytes
        {
            return Err("snapshot Region byte budget disagrees with retained WAL".to_string());
        }
        if session_bytes_by_stream.get(key).copied().unwrap_or(0) != head.wal_session_command_bytes
        {
            return Err("snapshot WAL session budget disagrees with retained WAL".to_string());
        }
        match &head.frozen_generation {
            Some(frozen) => {
                let end = frozen_end_record.ok_or_else(|| {
                    "snapshot frozen generation has no final WAL record".to_string()
                })?;
                if frozen_bytes_by_stream.get(key).copied().unwrap_or(0) != frozen.command_bytes
                    || end.digest()? != frozen.end_commit_digest
                    || end.db_size_after_commit != frozen.logical_page_count
                {
                    return Err(
                        "snapshot frozen generation does not reproduce its descriptor".into(),
                    );
                }
            }
            None if frozen_bytes_by_stream.get(key).copied().unwrap_or(0) != 0 => {
                return Err("snapshot has frozen WAL without a frozen descriptor".into())
            }
            None => {}
        }
        if head.commit_lsn > head.generation_start_lsn
            && (previous_frame != head.last_frame
                || previous_salt != head.wal_salt
                || previous_checksum != head.checksum_end
                || last_digest != Some(head.commit_digest))
        {
            return Err("snapshot Region tail does not reproduce database head".into());
        }
        if let Some(catalog) = catalogs.get(key) {
            for decision in catalog.pending_decision.iter() {
                let record = records_by_stream
                    .get(key)
                    .and_then(|records| {
                        records
                            .iter()
                            .find(|record| record.commit_lsn == decision.head_lsn)
                    })
                    .ok_or_else(|| "catalog decision has no retained WAL record".to_string())?;
                if record.digest()? != decision.head_commit_digest {
                    return Err("catalog decision digest disagrees with WAL record".into());
                }
            }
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
        if receipt.region_id != region.region_id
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
        if receipt.commit_lsn > head.retained_floor_lsn() {
            let record = records_by_stream
                .get(head_key)
                .and_then(|records| {
                    records
                        .iter()
                        .find(|record| record.commit_lsn == receipt.commit_lsn)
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
        for record in records {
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
    pub(super) fn persist_snapshot(
        &self,
        snapshot: &StoredSnapshot,
    ) -> Result<bool, StorageError<NodeId>> {
        let subject = ErrorSubject::Snapshot(Some(snapshot.meta.signature()));
        validate_snapshot_data_for_meta(&snapshot.data, &snapshot.meta)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        let measured = bincode::serialized_size(snapshot)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        let measured = usize::try_from(measured)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        ensure_snapshot_budget(measured)
            .map_err(|error| storage_error(subject.clone(), ErrorVerb::Write, error))?;
        self.database
            .publish_checkpoint_value(snapshot.meta.last_log_id.map(|id| id.index), snapshot)
            .map_err(|e| storage_error(subject, ErrorVerb::Write, e))
    }

    pub(super) fn snapshot_payload(
        &self,
        state: &PersistentState,
        transaction: &crate::keeper::files::FileReadTransaction,
    ) -> Result<StateMachineSnapshot, StorageError<NodeId>> {
        let subject = ErrorSubject::StateMachine;
        macro_rules! r {
            ($expression:expr) => {
                $expression
                    .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?
            };
        }
        macro_rules! bytes_rows {
            ($definition:expr) => {{
                let table = r!(transaction.open_table($definition));
                r!(table.iter())
                    .map(|row| {
                        let (key, value) = row.map_err(|error| {
                            storage_error(subject.clone(), ErrorVerb::Read, error)
                        })?;
                        let bytes = if $definition.name() == JOURNAL_TABLE.name() {
                            r!(self.database.files.read(value.value()))
                        } else {
                            value.value().to_vec()
                        };
                        Ok((key.value().to_vec(), bytes))
                    })
                    .collect::<Result<Vec<_>, StorageError<NodeId>>>()?
            }};
        }
        let archive_projection = {
            let table = r!(transaction.open_table(STATE_TABLE));
            match r!(table.get(ARCHIVE_PROJECTION_KEY)) {
                Some(value) => Some(r!(bincode::deserialize(&r!(self
                    .database
                    .files
                    .read(value.value()))))),
                None => None,
            }
        };
        let journal = match &state.group {
            GroupState::Region(region) => {
                let table = r!(transaction.open_table(JOURNAL_TABLE));
                let first = region.journal.archived_seq.to_be_bytes();
                r!(table.range::<&[u8]>((
                    std::ops::Bound::Excluded(first.as_slice()),
                    std::ops::Bound::Unbounded
                )))
                .map(|row| {
                    let (key, value) =
                        row.map_err(|e| storage_error(subject.clone(), ErrorVerb::Read, e))?;
                    Ok((
                        key.value().to_vec(),
                        r!(self.database.files.read(value.value())),
                    ))
                })
                .collect::<Result<Vec<_>, StorageError<NodeId>>>()?
            }
            GroupState::Meta { .. } => bytes_rows!(JOURNAL_TABLE),
        };
        let heads = bytes_rows!(DB_HEAD_TABLE);
        let catalogs = bytes_rows!(DB_CATALOG_TABLE);
        let archive_extents = bytes_rows!(ARCHIVE_EXTENT_TABLE);
        let page_bases = bytes_rows!(PAGE_BASE_TABLE);
        let compaction_plans = bytes_rows!(COMPACTION_PLAN_TABLE);
        let client_receipts = bytes_rows!(CLIENT_RECEIPT_TABLE);
        let mut base_by_stream = BTreeMap::new();
        for (key, bytes) in &heads {
            let head: ShardStateV1 = r!(bincode::deserialize(bytes));
            base_by_stream.insert(key.clone(), head.retained_floor_lsn());
        }
        let receipt_floors = {
            let table = r!(transaction.open_table(DB_RECEIPT_FLOOR_TABLE));
            r!(table.iter())
                .map(|row| {
                    let (key, value) = row
                        .map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
                    Ok((key.value().to_vec(), value.value()))
                })
                .collect::<Result<Vec<_>, StorageError<NodeId>>>()?
        };
        let floor_by_stream = receipt_floors.iter().cloned().collect::<BTreeMap<_, _>>();
        let records = {
            let table = r!(transaction.open_table(REGION_RECORD_TABLE));
            let mut rows = Vec::new();
            let mut byte_count = 0usize;
            for row in r!(table.iter()) {
                let (key, value) =
                    row.map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
                let key = key.value();
                if key.len() < 8 {
                    return Err(storage_error(
                        subject.clone(),
                        ErrorVerb::Read,
                        "invalid record key",
                    ));
                }
                let prefix = &key[..key.len() - 8];
                let lsn = u64::from_be_bytes(key[key.len() - 8..].try_into().unwrap());
                let base_lsn = base_by_stream.get(prefix).ok_or_else(|| {
                    storage_error(
                        subject.clone(),
                        ErrorVerb::Read,
                        "record has no database head",
                    )
                })?;
                if lsn <= *base_lsn {
                    continue;
                }
                byte_count = byte_count
                    .checked_add(
                        key.len()
                            .saturating_add(r!(FileRef::decode(value.value())).length as usize),
                    )
                    .ok_or_else(|| {
                        storage_error(subject.clone(), ErrorVerb::Read, "snapshot size overflow")
                    })?;
                if rows.len() >= MAX_SNAPSHOT_ROWS || byte_count > MAX_SNAPSHOT_BYTES {
                    return Err(storage_error(
                        subject.clone(),
                        ErrorVerb::Read,
                        "Raft snapshot exceeds the in-memory safety limit",
                    ));
                }
                rows.push((key.to_vec(), r!(self.database.files.read(value.value()))));
            }
            rows
        };
        let receipts = {
            let table = r!(transaction.open_table(REGION_RECEIPT_TABLE));
            let mut rows = Vec::new();
            let mut byte_count = 0usize;
            for row in r!(table.iter()) {
                let (key, value) =
                    row.map_err(|error| storage_error(subject.clone(), ErrorVerb::Read, error))?;
                let key = key.value();
                if key.len() < 8 {
                    return Err(storage_error(
                        subject.clone(),
                        ErrorVerb::Read,
                        "invalid receipt key",
                    ));
                }
                let prefix = &key[..key.len() - 8];
                let lsn = u64::from_be_bytes(key[key.len() - 8..].try_into().unwrap());
                if lsn <= floor_by_stream.get(prefix).copied().unwrap_or(0) {
                    continue;
                }
                byte_count = byte_count
                    .checked_add(key.len().saturating_add(value.value().len()))
                    .ok_or_else(|| {
                        storage_error(subject.clone(), ErrorVerb::Read, "snapshot size overflow")
                    })?;
                if rows.len() >= MAX_SNAPSHOT_ROWS || byte_count > MAX_SNAPSHOT_BYTES {
                    return Err(storage_error(
                        subject.clone(),
                        ErrorVerb::Read,
                        "Raft snapshot exceeds the in-memory safety limit",
                    ));
                }
                rows.push((key.to_vec(), value.value().to_vec()));
            }
            rows
        };
        let payload = StateMachineSnapshot {
            magic: STATE_MACHINE_SNAPSHOT_MAGIC,
            format_version: STATE_MACHINE_SNAPSHOT_VERSION,
            state: state.clone(),
            heads,
            catalogs,
            receipt_floors,
            records,
            receipts,
            journal,
            archive_projection,
            archive_extents,
            page_bases,
            compaction_plans,
            client_receipts,
        };
        validate_snapshot_payload(&payload)
            .map_err(|error| storage_error(subject, ErrorVerb::Read, error))?;
        Ok(payload)
    }

    pub(super) fn install_snapshot_payload(
        &self,
        payload: &StateMachineSnapshot,
        stored: &StoredSnapshot,
    ) -> Result<(), StorageError<NodeId>> {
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
        let state_bytes = w!(bincode::serialize(&payload.state));
        let _pin = self.database.files.pin();
        let mut transaction = w!(self.database.begin_write());
        w!(transaction.set_durability(Durability::Immediate));
        let mut files = self.database.files.batch();
        let mut journal_commands = BTreeMap::<Vec<u8>, ([u8; 48], &[u8])>::new();
        macro_rules! replace_bytes {
            ($definition:expr, $rows:expr) => {{
                let keys = {
                    let table = w!(transaction.open_table($definition));
                    w!(table.iter())
                        .map(|row| {
                            row.map(|(key, _)| key.value().to_vec()).map_err(|error| {
                                storage_error(subject.clone(), ErrorVerb::Write, error)
                            })
                        })
                        .collect::<Result<Vec<_>, _>>()?
                };
                let mut table = w!(transaction.open_table($definition));
                for key in keys {
                    w!(table.remove(key.as_slice()));
                }
                for (key, value) in $rows {
                    let reference;
                    let bytes = if $definition.name() == JOURNAL_TABLE.name()
                        || $definition.name() == REGION_RECORD_TABLE.name()
                    {
                        reference = if $definition.name() == REGION_RECORD_TABLE.name() {
                            match journal_commands.get(key) {
                                Some((shared, command)) if *command == value.as_slice() => *shared,
                                Some(_) => {
                                    return Err(storage_error(
                                        subject.clone(),
                                        ErrorVerb::Write,
                                        "snapshot journal and record disagree",
                                    ))
                                }
                                None => w!(files.append(value)),
                            }
                        } else {
                            let reference = w!(files.append(value));
                            if let Some(range) = w!(RegionEvent::encoded_wal_range(value)) {
                                let command = &value[range.clone()];
                                let identity = w!(WalTxnRecordV1::encoded_identity(command));
                                let lsn = w!(WalTxnRecordV1::encoded_lsn(command));
                                let record_key =
                                    w!(stream_record_key(&StreamKeyV1::from(&identity), lsn));
                                let shared = w!(w!(FileRef::decode(&reference))
                                    .slice(range.start as u64, range.len() as u64));
                                journal_commands.insert(record_key, (shared, command));
                            }
                            reference
                        };
                        reference.as_slice()
                    } else {
                        value.as_slice()
                    };
                    w!(table.insert(key.as_slice(), bytes));
                }
            }};
        }
        replace_bytes!(JOURNAL_TABLE, &payload.journal);
        replace_bytes!(ARCHIVE_EXTENT_TABLE, &payload.archive_extents);
        replace_bytes!(PAGE_BASE_TABLE, &payload.page_bases);
        replace_bytes!(COMPACTION_PLAN_TABLE, &payload.compaction_plans);
        replace_bytes!(CLIENT_RECEIPT_TABLE, &payload.client_receipts);
        replace_bytes!(DB_HEAD_TABLE, &payload.heads);
        replace_bytes!(DB_CATALOG_TABLE, &payload.catalogs);
        replace_bytes!(REGION_RECORD_TABLE, &payload.records);
        replace_bytes!(REGION_RECEIPT_TABLE, &payload.receipts);
        for definition in [DB_RECORD_GC_TABLE, DB_RECEIPT_GC_TABLE, DB_HISTORY_GC_TABLE] {
            let keys = {
                let table = w!(transaction.open_table(definition));
                w!(table.iter())
                    .map(|row| {
                        row.map(|(key, _)| key.value().to_vec()).map_err(|error| {
                            storage_error(subject.clone(), ErrorVerb::Write, error)
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?
            };
            let mut table = w!(transaction.open_table(definition));
            for key in keys {
                w!(table.remove(key.as_slice()));
            }
        }
        {
            let mut gc = w!(transaction.open_table(DB_HISTORY_GC_TABLE));
            for (key, bytes) in &payload.heads {
                let head: ShardStateV1 = w!(bincode::deserialize(bytes));
                if head.retention.gc_floor > 0 {
                    w!(gc.insert(key.as_slice(), head.retention.gc_floor));
                }
            }
        }
        {
            let keys = {
                let table = w!(transaction.open_table(DB_RECEIPT_FLOOR_TABLE));
                w!(table.iter())
                    .map(|row| {
                        row.map(|(key, _)| key.value().to_vec()).map_err(|error| {
                            storage_error(subject.clone(), ErrorVerb::Write, error)
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?
            };
            let mut table = w!(transaction.open_table(DB_RECEIPT_FLOOR_TABLE));
            for key in keys {
                w!(table.remove(key.as_slice()));
            }
            for (key, floor) in &payload.receipt_floors {
                w!(table.insert(key.as_slice(), *floor));
            }
        }
        {
            let keys = {
                let table = w!(transaction.open_table(REGION_REQUEST_TABLE));
                w!(table.iter())
                    .map(|row| {
                        row.map(|(key, _)| key.value().to_vec()).map_err(|error| {
                            storage_error(subject.clone(), ErrorVerb::Write, error)
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?
            };
            let mut table = w!(transaction.open_table(REGION_REQUEST_TABLE));
            for key in keys {
                w!(table.remove(key.as_slice()));
            }
            for (receipt_key, bytes) in &payload.receipts {
                let receipt: CommitReceipt = w!(bincode::deserialize(bytes));
                if receipt_key.len() < 8 {
                    return Err(storage_error(
                        subject.clone(),
                        ErrorVerb::Write,
                        "invalid snapshot receipt key",
                    ));
                }
                let mut request_key = receipt_key[..receipt_key.len() - 8].to_vec();
                request_key.extend_from_slice(&receipt.request_id);
                w!(table.insert(request_key.as_slice(), receipt.commit_lsn));
            }
        }
        {
            let mut table = w!(transaction.open_table(STATE_TABLE));
            w!(table.insert(STATE_KEY, state_bytes.as_slice()));
            w!(table.remove(JOURNAL_GC_KEY));
            let local_bytes = payload.journal.iter().try_fold(0u64, |total, (_, bytes)| {
                total.checked_add(bytes.len() as u64).ok_or_else(|| {
                    storage_error(
                        subject.clone(),
                        ErrorVerb::Write,
                        "snapshot journal byte count overflow",
                    )
                })
            })?;
            w!(table.insert(
                JOURNAL_LOCAL_BYTES_KEY,
                local_bytes.to_be_bytes().as_slice()
            ));
            w!(table.remove(ARCHIVE_PROJECTION_KEY));
            if let Some(projection) = &payload.archive_projection {
                let bytes = w!(bincode::serialize(projection));
                let reference = w!(files.append(&bytes));
                w!(table.insert(ARCHIVE_PROJECTION_KEY, reference.as_slice()));
            }
        }
        drop(files);
        w!(transaction.commit());
        self.database.request_file_gc();
        Ok(())
    }
}
impl RaftSnapshotBuilder<RaftTypeConfig> for PersistentStateMachine {
    async fn build_snapshot(&mut self) -> Result<Snapshot<RaftTypeConfig>, StorageError<NodeId>> {
        // Hold the application lock only while capturing the matching state and
        // redb MVCC view. That view pins its memory payloads while apply continues.
        let state_guard = self.state.read().await;
        let state = state_guard.clone();
        let transaction = self
            .database
            .begin_read()
            .map_err(|e| storage_error(ErrorSubject::StateMachine, ErrorVerb::Read, e))?;
        drop(state_guard);
        let index = self.snapshot_index.fetch_add(1, Ordering::Relaxed) + 1;
        let this = self.clone();
        let (meta, data) = tokio::task::spawn_blocking(move || {
            let payload = this.snapshot_payload(&state, &transaction)?;
            drop(transaction);
            let snapshot_id = match state.last_applied_log {
                Some(log_id) => format!("{}-{}-{index}", log_id.leader_id, log_id.index),
                None => format!("--{index}"),
            };
            let meta = SnapshotMeta {
                last_log_id: state.last_applied_log,
                last_membership: state.last_membership,
                snapshot_id,
            };
            let data = encode_snapshot_data(&meta, &payload)
                .map_err(|e| storage_error(ErrorSubject::StateMachine, ErrorVerb::Read, e))?;
            drop(payload);
            let stored = StoredSnapshot {
                meta: meta.clone(),
                data,
            };
            this.persist_snapshot(&stored)?;
            Ok::<_, StorageError<NodeId>>((meta, stored.data))
        })
        .await
        .map_err(|e| storage_error(ErrorSubject::StateMachine, ErrorVerb::Read, e))??;
        self.database.request_file_gc();
        let mut latest = self.current_snapshot.write().await;
        if latest
            .as_ref()
            .is_none_or(|old| old.last_log_id <= meta.last_log_id)
        {
            *latest = Some(meta.clone());
        }
        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(data)),
        })
    }
}

impl RaftStateMachine<RaftTypeConfig> for PersistentStateMachine {
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<NodeId>>, StoredMembership<NodeId, BasicNode>), StorageError<NodeId>>
    {
        let state = self.state.read().await;
        Ok((state.last_applied_log, state.last_membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<Vec<u8>>, StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<RaftTypeConfig>> + openraft::OptionalSend,
        I::IntoIter: openraft::OptionalSend,
    {
        let mut current = self.state.write().await;
        let mut responses = Vec::new();
        for entry in entries {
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
                        self.apply_request(&mut state, request, entry.log_id, &mut changes)?
                    }
                    Err(error) => RaftAppResponse::Commit(Err(RpcError::Protocol(format!(
                        "decode Raft application request: {error}"
                    )))),
                },
            };
            responses.push(encode_response(&response).map_err(|error| {
                storage_error(ErrorSubject::Apply(entry.log_id), ErrorVerb::Write, error)
            })?);
            let gc_needed = !changes.gc_history_through.is_empty()
                || changes.gc_journal_through.is_some()
                || !changes.gc_records_through.is_empty()
                || !changes.gc_receipts_through.is_empty();
            self.persist_state_and_changes(&state, &changes)?;
            *current = state;
            if changes.gc_journal_through.is_some() {
                crate::support::failpoint::crash("journal-confirm-before-local-prune");
            }
            if gc_needed {
                self.schedule_gc();
            }
        }
        Ok(responses)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<Cursor<Vec<u8>>>, StorageError<NodeId>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<NodeId, BasicNode>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<NodeId>> {
        // Block all Region reads before touching redb and keep the guard until
        // both memory tables and application metadata name the same snapshot.
        let mut current = self.state.write().await;
        let subject = ErrorSubject::Snapshot(Some(meta.signature()));
        let data = (*snapshot).into_inner();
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
        let payload = decode_checked_snapshot_payload(payload_bytes)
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
        if !self.persist_snapshot(&stored)? {
            return Err(storage_error(
                subject,
                ErrorVerb::Write,
                "snapshot is older than the published recovery checkpoint",
            ));
        }
        self.install_snapshot_payload(&payload, &stored)?;
        *current = payload.state;
        let mut latest = self.current_snapshot.write().await;
        if latest
            .as_ref()
            .is_none_or(|old| old.last_log_id <= stored.meta.last_log_id)
        {
            *latest = Some(stored.meta);
        }
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<RaftTypeConfig>>, StorageError<NodeId>> {
        let database = self.database.clone();
        tokio::task::spawn_blocking(move || {
            let bytes = database
                .read_checkpoint()
                .map_err(|e| storage_error(ErrorSubject::StateMachine, ErrorVerb::Read, e))?;
            let Some(bytes) = bytes else { return Ok(None) };
            let stored: StoredSnapshot = bincode::deserialize(&bytes)
                .map_err(|e| storage_error(ErrorSubject::StateMachine, ErrorVerb::Read, e))?;
            validate_snapshot_data_for_meta(&stored.data, &stored.meta)
                .map_err(|e| storage_error(ErrorSubject::StateMachine, ErrorVerb::Read, e))?;
            // The bootstrap image is local recovery state, not a Raft snapshot
            // until an actual entry has been applied.
            if stored.meta.last_log_id.is_none() {
                return Ok(None);
            }
            Ok(Some(Snapshot {
                meta: stored.meta,
                snapshot: Box::new(Cursor::new(stored.data)),
            }))
        })
        .await
        .map_err(|e| storage_error(ErrorSubject::StateMachine, ErrorVerb::Read, e))?
    }
}
