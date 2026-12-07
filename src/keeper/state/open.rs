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
        // The in-memory tables always start empty. The checkpoint is the
        // only durable state-machine image; Raft replays its committed suffix.
        let stored = read_snapshot(&database)?;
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
            (Some(snapshot), None) => {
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
        let initial_heads = match &mut state.group {
            GroupState::Region(region) => std::mem::take(&mut region.streams),
            GroupState::Meta { .. } => BTreeMap::new(),
        };
        if let Some(stored) = &snapshot {
            validate_stored_snapshot_against_state(stored, &state)?;
        }
        {
            let mut store = database.write();
            store.clear();
            for (stream, head) in initial_heads {
                store.heads.insert(stream, head);
            }
            if let Some(recovered) = recovered {
                Self::seed_recovery_tables(&mut store, recovered)?;
            }
            if let GroupState::Region(region) = &state.group {
                store.anchor_watermark = region.journal.archived_seq;
            }
        }
        let validation_state = state.clone();
        let initial_unarchived = match &state.group {
            GroupState::Region(region) => region.journal.unarchived_bytes,
            GroupState::Meta { .. } => 0,
        };
        let mut machine = Self {
            database,
            state: Arc::new(RwLock::new(state)),
            retained_memory_bytes: Arc::new(AtomicU64::new(0)),
            unarchived_bytes: Arc::new(AtomicU64::new(initial_unarchived)),
            current_snapshot: Arc::new(RwLock::new(snapshot.as_ref().map(|s| s.meta.clone()))),
            snapshot_index: Arc::new(AtomicU64::new(0)),
            staged_archive: Arc::default(),
            page_indexes: Arc::default(),
            gc: Arc::new(GcController::new()),
            node_id,
        };
        if let (Some(payload), Some(stored)) = (&restored, &snapshot) {
            machine
                .install_snapshot_payload(payload, stored)
                .map_err(|e| e.to_string())?;
        } else {
            // Publish a complete bootstrap baseline before Raft can accept any
            // entries. This also covers S3 recovery imports with no Raft prefix.
            let mem_snapshot = machine.database.read().clone();
            let mut payload = machine
                .snapshot_payload(&validation_state, &mem_snapshot, true)
                .map_err(|e| e.to_string())?;
            let meta = SnapshotMeta {
                last_log_id: validation_state.last_applied_log,
                last_membership: validation_state.last_membership.clone(),
            };
            machine
                .persist_snapshot(&meta, &mut payload)
                .map_err(|e| e.to_string())?;
            machine.memory_usage();
            machine.current_snapshot = Arc::new(RwLock::new(Some(meta)));
        }
        machine.validate_opened_state(&validation_state)?;
        let has_pending_gc = {
            let store = machine.database.read();
            !store.gc_history_through.is_empty()
                || store.journal_gc_through.is_some()
                || !store.gc_receipts_through.is_empty()
        };
        if has_pending_gc {
            machine.schedule_gc();
        }
        Ok(machine)
    }

    /// Startup validation is O(number of streams), not O(retained WAL).
    pub(super) fn validate_opened_state(&self, state: &PersistentState) -> Result<(), String> {
        if let GroupState::Meta {
            cluster_map,
            regions,
        } = &state.group
        {
            validate_region_registry(cluster_map.as_ref(), regions)?;
        }

        let store = self.database.read();
        let local = store.journal_local_bytes;
        let through = store.journal_gc_through;
        match &state.group {
            GroupState::Region(region)
                if region.journal.unarchived_bytes <= journal::MAX_UNARCHIVED_JOURNAL_BYTES
                    && through.is_none_or(|cut| cut > 0 && cut <= region.journal.archived_seq) => {}
            GroupState::Meta { .. } if local == 0 && through.is_none() => {}
            _ => {
                return Err(
                    "journal local accounting/prune cursor conflicts with Raft state".into(),
                )
            }
        }
        let mut head_count = 0usize;
        for (stream, head) in &store.heads {
            head.validate()?;
            if StreamKeyV1::from(&head.identity) != *stream {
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
            head_count = head_count.saturating_add(1);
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
        let store = self.database.read();
        Ok(store.heads.get(stream).cloned())
    }
}
