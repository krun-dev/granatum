//! Shared embedded Keeper connection and Region routing.
use super::*;
#[derive(Debug)]
pub(crate) struct KeeperConnection {
    pub(super) cluster_id: String,
    pub(super) region_id: u64,
    pub(super) shard_incarnation: u64,
    pub(super) endpoint: String,
    pub(super) rpc: RpcClient,
    pub(super) client: Arc<KeeperClient>,
    pub(super) _host: Arc<KeeperHost>,
}

impl KeeperConnection {
    #[cfg(test)]
    pub(crate) fn archive_journal_to(
        &self,
        store: &dyn crate::storage::objects::ObjectStore,
    ) -> Result<Option<crate::formats::journal::ArchiveResult>, String> {
        self._host.archive_journal(
            crate::formats::journal::Namespace {
                cluster_id: self.cluster_id.clone(),
                region_id: self.region_id,
                incarnation: self.shard_incarnation,
            },
            store,
        )
    }
    #[cfg(test)]
    pub(crate) fn replay_journal_event(
        &self,
        event: crate::formats::journal::RegionEvent,
    ) -> Result<(), String> {
        self._host.replay_journal_event(event)
    }
    pub(crate) fn archive_journal(
        &self,
    ) -> Result<Option<crate::formats::journal::ArchiveResult>, String> {
        let store = crate::storage::s3::S3Store::from_env()?;
        self._host.archive_journal(
            crate::formats::journal::Namespace {
                cluster_id: self.cluster_id.clone(),
                region_id: self.region_id,
                incarnation: self.shard_incarnation,
            },
            &store,
        )
    }
    pub(crate) fn start_embedded(
        root: &Path,
        cluster_id: String,
        identity: WalIdentityV1,
        initialization: KeeperInitialization,
        policy: StoragePolicy,
        archive_config: crate::keeper::node::ArchiveConfig,
    ) -> Result<Arc<Self>, String> {
        identity.validate()?;
        archive_config.validate()?;
        let mut host =
            KeeperHost::start(root, cluster_id.clone(), identity.clone(), initialization)?;
        if policy == StoragePolicy::S3Required {
            host.enable_archive(
                Arc::new(crate::storage::s3::S3Store::from_env()?),
                archive_config,
            );
        }
        let endpoint = host.endpoint().to_string();
        let transport = TcpKeeperTransport::default();
        let rpc = transport.rpc_client().clone();
        let client = Arc::new(KeeperClient::new(
            KeeperClientConfig {
                cluster_id: cluster_id.clone(),
                seed_keepers: vec![endpoint.clone()],
                max_route_refreshes: 3,
            },
            Arc::new(transport),
        )?);
        Ok(Arc::new(Self {
            cluster_id,
            region_id: identity.storage_shard_id,
            shard_incarnation: identity.shard_incarnation,
            endpoint,
            rpc,
            client,
            _host: Arc::new(host),
        }))
    }

    pub(crate) fn compact(
        &self,
        identity: &WalIdentityV1,
    ) -> Result<Option<crate::keeper::node::CompactionResult>, String> {
        self._host.compact(identity)
    }
    pub(crate) fn hosted_regions(&self) -> Vec<u64> {
        self._host.hosted_regions()
    }

    pub(crate) fn register_region(&self, identity: WalIdentityV1) -> Result<(), String> {
        self._host.register_region(identity)?;
        self.client
            .refresh_cluster_map()
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub(crate) fn for_region(&self, identity: &WalIdentityV1) -> Result<Arc<Self>, String> {
        identity.validate()?;
        self._host.validate_region(identity)?;
        Ok(Arc::new(Self {
            cluster_id: self.cluster_id.clone(),
            region_id: identity.storage_shard_id,
            shard_incarnation: identity.shard_incarnation,
            endpoint: self.endpoint.clone(),
            rpc: self.rpc.clone(),
            client: self.client.clone(),
            _host: self._host.clone(),
        }))
    }

    pub(crate) fn archive_region(
        &self,
        region_id: u64,
    ) -> Result<Option<crate::formats::journal::ArchiveResult>, String> {
        let store = crate::storage::s3::S3Store::from_env()?;
        self._host.archive_journal(
            crate::formats::journal::Namespace {
                cluster_id: self.cluster_id.clone(),
                region_id,
                incarnation: self._host.region_incarnation(region_id)?,
            },
            &store,
        )
    }

    pub(super) fn validate_runtime(&self, config: &RuntimeConfig) -> Result<(), String> {
        config.identity.validate()?;
        if config.cluster_id != self.cluster_id {
            return Err("Runtime cluster id does not match its Keeper connection".to_string());
        }
        if config.identity.storage_shard_id != self.region_id
            || config.identity.shard_incarnation != self.shard_incarnation
        {
            return Err("Runtime routing identity does not belong to this Keeper Region".into());
        }
        Ok(())
    }
}
