//! Durable state-machine initialization, metadata lookup and Region registry recovery.
use super::*;
impl PersistentStateMachine {
    pub fn create(
        database: Arc<LocalStore>,
        node_id: NodeId,
        initial_group: GroupState,
    ) -> Result<Self, String> {
        Self::open_inner(database, node_id, Some(initial_group), None)
    }

    pub fn open_existing(database: Arc<LocalStore>, node_id: NodeId) -> Result<Self, String> {
        Self::open_inner(database, node_id, None, None)
    }

    pub(super) fn open_inner(
        database: Arc<LocalStore>,
        node_id: NodeId,
        initial_group: Option<GroupState>,
        recovered: Option<&crate::formats::recovery::RecoveryState>,
    ) -> Result<Self, String> {
        // The KV and payload arena always start empty. The checkpoint is the
        // only durable state-machine image; Raft replays its committed suffix.
        let stored = database.read_checkpoint()?;
        let (mut state, snapshot, restored) = match (stored, initial_group) {
            (Some(_), Some(_)) => return Err("Raft state machine is already initialized".into()),
            (None, None) => return Err("required Raft state checkpoint is missing".into()),
            (None, Some(group)) => (
                PersistentState {
                    magic: PERSISTENT_STATE_MAGIC,
                    format_version: STATE_MACHINE_SNAPSHOT_VERSION,
                    last_applied_log: None,
                    last_membership: StoredMembership::default(),
                    group,
                },
                None,
                None,
            ),
            (Some(bytes), None) => {
                let snapshot: StoredSnapshot = bincode::deserialize(&bytes)
                    .map_err(|e| format!("decode state checkpoint: {e}"))?;
                let payload = decode_snapshot_payload(&snapshot.data)?;
                validate_stored_snapshot_against_state(&snapshot, &payload.state)?;
                if snapshot.meta.last_log_id != payload.state.last_applied_log
                    || snapshot.meta.last_membership != payload.state.last_membership
                {
                    return Err("checkpoint metadata differs from the recovered state".into());
                }
                (payload.state.clone(), Some(snapshot), Some(payload))
            }
        };
        let transaction = database.begin_write().map_err(|e| e.to_string())?;
        transaction
            .open_table(CLIENT_RECEIPT_TABLE)
            .map_err(|e| e.to_string())?;
        let (initial_heads, initial_catalogs) = match &mut state.group {
            GroupState::Region(region) => (
                std::mem::take(&mut region.streams),
                std::mem::take(&mut region.catalogs),
            ),
            GroupState::Meta { .. } => (BTreeMap::new(), BTreeMap::new()),
        };
        transaction
            .open_table(PAGE_BASE_TABLE)
            .map_err(|e| e.to_string())?;
        transaction
            .open_table(COMPACTION_PLAN_TABLE)
            .map_err(|e| e.to_string())?;
        transaction
            .open_table(JOURNAL_TABLE)
            .map_err(|error| format!("open Region journal table: {error}"))?;
        transaction
            .open_table(REGION_RECORD_TABLE)
            .map_err(|error| format!("open Region record table: {error}"))?;
        transaction
            .open_table(REGION_RECEIPT_TABLE)
            .map_err(|error| format!("open Region receipt table: {error}"))?;
        transaction
            .open_table(REGION_REQUEST_TABLE)
            .map_err(|error| format!("open Region request table: {error}"))?;
        {
            let mut heads = transaction
                .open_table(DB_HEAD_TABLE)
                .map_err(|error| format!("open database head table: {error}"))?;
            for (stream, head) in initial_heads {
                let key = encode_stream_key(&stream)?;
                let value = bincode::serialize(&head)
                    .map_err(|error| format!("encode initial database head: {error}"))?;
                heads
                    .insert(key.as_slice(), value.as_slice())
                    .map_err(|error| format!("write initial database head: {error}"))?;
            }
        }
        {
            let mut catalog = transaction
                .open_table(DB_CATALOG_TABLE)
                .map_err(|error| format!("open database catalog table: {error}"))?;
            for (stream, catalog_state) in initial_catalogs {
                let key = encode_stream_key(&stream)?;
                let value = bincode::serialize(&catalog_state)
                    .map_err(|error| format!("encode initial catalog state: {error}"))?;
                catalog
                    .insert(key.as_slice(), value.as_slice())
                    .map_err(|error| format!("write initial catalog state: {error}"))?;
            }
        }
        transaction
            .open_table(ARCHIVE_EXTENT_TABLE)
            .map_err(|e| e.to_string())?;
        transaction
            .open_table(DB_RECEIPT_FLOOR_TABLE)
            .map_err(|error| format!("open receipt floor table: {error}"))?;
        transaction
            .open_table(DB_HISTORY_GC_TABLE)
            .map_err(|e| e.to_string())?;
        transaction
            .open_table(DB_RECORD_GC_TABLE)
            .map_err(|error| format!("open record GC table: {error}"))?;
        transaction
            .open_table(DB_RECEIPT_GC_TABLE)
            .map_err(|error| format!("open receipt GC table: {error}"))?;
        if let Some(stored) = &snapshot {
            validate_stored_snapshot_against_state(stored, &state)?;
        }
        if let Some(recovered) = recovered {
            Self::seed_recovery_tables(&transaction, recovered)?;
        }
        let encoded = bincode::serialize(&state)
            .map_err(|error| format!("encode initialized Raft state: {error}"))?;
        {
            let mut table = transaction
                .open_table(STATE_TABLE)
                .map_err(|error| format!("open Raft state table: {error}"))?;
            table
                .insert(JOURNAL_LOCAL_BYTES_KEY, 0u64.to_be_bytes().as_slice())
                .map_err(|e| e.to_string())?;
            table
                .insert(STATE_KEY, encoded.as_slice())
                .map_err(|error| format!("write initialized Raft state: {error}"))?;
        }
        transaction
            .commit()
            .map_err(|error| format!("commit Raft state initialization: {error}"))?;
        let validation_state = state.clone();
        let mut machine = Self {
            database,
            state: Arc::new(RwLock::new(state)),
            current_snapshot: Arc::new(RwLock::new(snapshot.as_ref().map(|s| s.meta.clone()))),
            snapshot_index: Arc::new(AtomicU64::new(0)),
            page_indexes: Arc::default(),
            gc: Arc::new(GcController::new()),
            node_id,
        };
        if let (Some(payload), Some(stored)) = (&restored, &snapshot) {
            machine
                .database
                .note_checkpoint(stored.meta.last_log_id.map(|id| id.index));
            machine
                .install_snapshot_payload(payload, stored)
                .map_err(|e| e.to_string())?;
        } else {
            // Publish a complete bootstrap baseline before Raft can accept any
            // entries. This also covers S3 recovery imports with no Raft prefix.
            let tx = machine.database.begin_read().map_err(|e| e.to_string())?;
            let payload = machine
                .snapshot_payload(&validation_state, &tx)
                .map_err(|e| e.to_string())?;
            let meta = SnapshotMeta {
                last_log_id: validation_state.last_applied_log,
                last_membership: validation_state.last_membership.clone(),
                snapshot_id: "bootstrap".into(),
            };
            let data = encode_snapshot_data(&meta, &payload)?;
            let stored = StoredSnapshot { meta, data };
            machine
                .persist_snapshot(&stored)
                .map_err(|e| e.to_string())?;
            machine.current_snapshot = Arc::new(RwLock::new(Some(stored.meta)));
        }
        machine.database.register_gc(&machine.gc);
        machine.validate_opened_state(&validation_state)?;
        let has_pending_gc = machine
            .next_gc_marker(DB_HISTORY_GC_TABLE)
            .map_err(|e| e.to_string())?
            .is_some()
            || Self::journal_gc_pending_on(&machine.database).map_err(|error| error.to_string())?
            || machine
                .next_gc_marker(DB_RECORD_GC_TABLE)
                .map_err(|error| format!("read pending record GC: {error}"))?
                .is_some()
            || machine
                .next_gc_marker(DB_RECEIPT_GC_TABLE)
                .map_err(|error| format!("read pending receipt GC: {error}"))?
                .is_some();
        if has_pending_gc || machine.database.files.dirty_for_gc() {
            machine.schedule_gc();
        }
        Ok(machine)
    }

    /// Startup validation is O(number of streams), not O(retained WAL). Full
    /// record/receipt validation is performed when snapshots are built or
    /// installed and can also be exposed as an offline scrub.
    pub(super) fn validate_opened_state(&self, state: &PersistentState) -> Result<(), String> {
        if let GroupState::Meta {
            cluster_map,
            regions,
        } = &state.group
        {
            validate_region_registry(cluster_map.as_ref(), regions)?;
        }

        let transaction = self
            .database
            .begin_read()
            .map_err(|error| format!("begin state validation: {error}"))?;
        {
            let table = transaction
                .open_table(STATE_TABLE)
                .map_err(|e| e.to_string())?;
            let local = table
                .get(JOURNAL_LOCAL_BYTES_KEY)
                .map_err(|e| e.to_string())?
                .ok_or("required journal local accounting is missing")?;
            let local = decode_journal_counter(local.value())?;
            let through = table
                .get(JOURNAL_GC_KEY)
                .map_err(|e| e.to_string())?
                .map(|value| decode_journal_counter(value.value()))
                .transpose()?;
            match &state.group {
                GroupState::Region(region)
                    if region.journal.unarchived_bytes <= journal::MAX_UNARCHIVED_JOURNAL_BYTES
                        && region.journal.unarchived_bytes <= local
                        && through
                            .is_none_or(|cut| cut > 0 && cut <= region.journal.archived_seq) => {}
                GroupState::Meta { .. } if local == 0 && through.is_none() => {}
                _ => {
                    return Err(
                        "journal local accounting/prune cursor conflicts with Raft state".into(),
                    )
                }
            }
        }
        let heads = transaction
            .open_table(DB_HEAD_TABLE)
            .map_err(|error| format!("open database heads for validation: {error}"))?;
        let catalogs = transaction
            .open_table(DB_CATALOG_TABLE)
            .map_err(|error| format!("open catalogs for validation: {error}"))?;
        let mut head_count = 0usize;
        for row in heads
            .iter()
            .map_err(|error| format!("scan database heads: {error}"))?
        {
            let (key, value) = row.map_err(|error| format!("read database head: {error}"))?;
            let stream = decode_stream_key(key.value())?;
            let head: ShardStateV1 = bincode::deserialize(value.value())
                .map_err(|error| format!("decode database head: {error}"))?;
            head.validate()?;
            if StreamKeyV1::from(&head.identity) != stream {
                return Err("database head key disagrees with identity".to_string());
            }
            match &state.group {
                GroupState::Region(region)
                    if head.identity.storage_shard_id == region.region_id
                        && head.identity.shard_incarnation == region.shard_incarnation => {}
                GroupState::Region(_) => {
                    return Err(
                        "database head does not belong to the persisted Region incarnation"
                            .to_string(),
                    )
                }
                GroupState::Meta { .. } => {
                    return Err("Meta group unexpectedly contains database heads".to_string())
                }
            }
            let catalog = catalogs
                .get(key.value())
                .map_err(|error| format!("read database catalog: {error}"))?;
            if head.base_manifest_digest == [0; 32] {
                if catalog.is_some() || head.commit_lsn != 0 || head.page_size != 0 {
                    return Err("uninitialized database head has persistent state".to_string());
                }
            } else {
                let catalog = catalog
                    .ok_or_else(|| "initialized database head has no catalog state".to_string())?;
                let catalog: CatalogStateV1 = bincode::deserialize(catalog.value())
                    .map_err(|error| format!("decode database catalog: {error}"))?;
                validate_catalog_state(&head, &catalog)?;
            }
            head_count = head_count.saturating_add(1);
        }
        for row in catalogs
            .iter()
            .map_err(|error| format!("scan database catalogs: {error}"))?
        {
            let (key, _) = row.map_err(|error| format!("read database catalog: {error}"))?;
            if heads
                .get(key.value())
                .map_err(|error| format!("read catalog database head: {error}"))?
                .is_none()
            {
                return Err("catalog state has no database head".to_string());
            }
        }
        match &state.group {
            GroupState::Region(_) if head_count == 0 => {
                Err("Region state has no database heads".to_string())
            }
            GroupState::Meta { .. } if head_count != 0 => {
                Err("Meta group unexpectedly contains database heads".to_string())
            }
            _ => Ok(()),
        }
    }

    pub async fn cluster_map(&self) -> Result<Option<ClusterMap>, String> {
        let state = self.state.read().await;
        match &state.group {
            GroupState::Meta { cluster_map, .. } => Ok(cluster_map.clone()),
            GroupState::Region(_) => Err("Region state machine has no ClusterMap".to_string()),
        }
    }

    pub async fn registered_regions(&self) -> Result<BTreeMap<u64, WalIdentityV1>, String> {
        let state = self.state.read().await;
        match &state.group {
            GroupState::Meta { regions, .. } => Ok(regions.clone()),
            _ => Err("Region state machine has no Region registry".into()),
        }
    }

    /// Only an unpublished, empty creation may be resumed without a Meta registration.
    pub async fn validate_unpublished_region(&self, seed: &WalIdentityV1) -> Result<(), String> {
        let state = self.state.read().await;
        let GroupState::Region(region) = &state.group else {
            return Err("Meta is not a Region".into());
        };
        region
            .validate_region_identity(seed)
            .map_err(|e| e.to_string())?;
        let head = self
            .load_head(&StreamKeyV1::from(seed))
            .map_err(|e| e.to_string())?
            .ok_or("unpublished Region seed is missing")?;
        if head.identity != *seed
            || head.commit_lsn != 0
            || head.base_lsn != 0
            || head.base_manifest_digest != [0; 32]
            || region.journal.region_seq != 0
            || region.journal.checkpoint_used
        {
            return Err("unregistered Region store contains committed data".into());
        }
        Ok(())
    }

    pub async fn region_identity(&self) -> Result<(u64, u64), String> {
        let state = self.state.read().await;
        match &state.group {
            GroupState::Region(region) => Ok((region.region_id, region.shard_incarnation)),
            _ => Err("Meta state machine has no Region identity".into()),
        }
    }

    pub(super) fn validate_region_identity(
        region: &RegionState,
        identity: &WalIdentityV1,
    ) -> Result<StreamKeyV1, RpcError> {
        region.validate_region_identity(identity)?;
        Ok(StreamKeyV1::from(identity))
    }

    pub(super) fn load_head(&self, stream: &StreamKeyV1) -> Result<Option<ShardStateV1>, RpcError> {
        let key = encode_stream_key(stream).map_err(RpcError::Protocol)?;
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| RpcError::Protocol(format!("begin database head read: {error}")))?;
        let table = transaction
            .open_table(DB_HEAD_TABLE)
            .map_err(|error| RpcError::Protocol(format!("open database head table: {error}")))?;
        let head: Option<ShardStateV1> = table
            .get(key.as_slice())
            .map_err(|error| RpcError::Protocol(format!("read database head: {error}")))?
            .map(|value| {
                bincode::deserialize(value.value())
                    .map_err(|error| RpcError::Protocol(format!("decode database head: {error}")))
            })
            .transpose()?;
        if let Some(head) = &head {
            head.validate().map_err(RpcError::Protocol)?;
            if StreamKeyV1::from(&head.identity) != *stream {
                return Err(RpcError::Protocol(
                    "database head key disagrees with identity".to_string(),
                ));
            }
        }
        Ok(head)
    }

    pub(super) fn load_catalog(
        &self,
        stream: &StreamKeyV1,
    ) -> Result<Option<CatalogStateV1>, RpcError> {
        let key = encode_stream_key(stream).map_err(RpcError::Protocol)?;
        let transaction = self
            .database
            .begin_read()
            .map_err(|error| RpcError::Protocol(format!("begin catalog state read: {error}")))?;
        let table = transaction
            .open_table(DB_CATALOG_TABLE)
            .map_err(|error| RpcError::Protocol(format!("open catalog state table: {error}")))?;
        table
            .get(key.as_slice())
            .map_err(|error| RpcError::Protocol(format!("read catalog state: {error}")))?
            .map(|value| {
                bincode::deserialize(value.value())
                    .map_err(|error| RpcError::Protocol(format!("decode catalog state: {error}")))
            })
            .transpose()
    }
}
