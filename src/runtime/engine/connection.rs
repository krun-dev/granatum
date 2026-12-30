//! Embedded or remote Keeper connection and Region routing.
use super::*;
use std::time::Duration;
#[derive(Debug)]
pub(crate) struct KeeperConnection {
    pub(super) cluster_id: String,
    storage_policy: StoragePolicy,
    pub(super) region_id: u64,
    pub(super) shard_incarnation: u64,
    pub(super) endpoint: String,
    pub(super) rpc: RpcClient,
    pub(super) client: Arc<KeeperClient>,
    pub(super) _host: Option<Arc<KeeperHost>>,
}

impl KeeperConnection {
    pub(super) fn local_host(&self) -> Result<&KeeperHost, String> {
        self._host
            .as_deref()
            .ok_or_else(|| "this operation belongs on the remote Keeper node".into())
    }
    pub(crate) fn connect_remote(
        cluster_id: String,
        identity: WalIdentityV1,
        policy: StoragePolicy,
        seeds: Vec<String>,
    ) -> Result<Arc<Self>, String> {
        identity.validate()?;
        let endpoint = seeds
            .first()
            .ok_or("at least one Keeper seed is required")?
            .clone();
        let transport = TcpKeeperTransport::for_remote_compute();
        let plain = transport.rpc_client().clone();
        let client = Arc::new(KeeperClient::new(
            KeeperClientConfig {
                cluster_id: cluster_id.clone(),
                seed_keepers: seeds,
                max_route_refreshes: 3,
            },
            Arc::new(transport),
        )?);
        // Discovery is read-only: allow the Meta election to settle during startup.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            match client.refresh_cluster_map() {
                Ok(_) => break,
                Err(crate::keeper::client::ClientError::Discovery(_))
                    if std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(100));
                }
                Err(error) => return Err(error.to_string()),
            }
        }
        Ok(Arc::new(Self {
            cluster_id,
            storage_policy: policy,
            region_id: identity.storage_shard_id,
            shard_incarnation: identity.shard_incarnation,
            endpoint,
            rpc: plain.routed(client.clone()),
            client,
            _host: None,
        }))
    }

    #[cfg(test)]
    pub(crate) fn bind_archive_store(
        &self,
        store: Arc<dyn crate::storage::objects::ObjectStore>,
    ) -> Result<(), String> {
        self.local_host()?.bind_archive_store(store)
    }

    #[cfg(test)]
    pub(crate) fn archive_journal_to(
        &self,
        store: &dyn crate::storage::objects::ObjectStore,
    ) -> Result<Option<crate::formats::journal::ArchiveResult>, String> {
        self.local_host()?.archive_journal(
            crate::formats::journal::Namespace {
                cluster_id: self.cluster_id.clone(),
                region_id: self.region_id,
                incarnation: self.shard_incarnation,
            },
            store,
        )
    }
    pub(crate) fn archive_journal(
        &self,
    ) -> Result<Option<crate::formats::journal::ArchiveResult>, String> {
        let store = crate::storage::s3::S3Store::from_env()?;
        self.local_host()?.archive_journal(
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
        if matches!(&initialization, KeeperInitialization::New)
            && policy == StoragePolicy::S3Required
        {
            Self::ensure_unused_s3_namespace(&cluster_id, &identity)?;
        }
        let mut host =
            KeeperHost::start(root, cluster_id.clone(), identity.clone(), initialization)?;
        if policy == StoragePolicy::S3Required {
            host.enable_archive(
                Arc::new(crate::storage::s3::S3Store::from_env()?),
                archive_config,
            )?;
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
            storage_policy: policy,
            region_id: identity.storage_shard_id,
            shard_incarnation: identity.shard_incarnation,
            endpoint,
            rpc,
            client,
            _host: Some(Arc::new(host)),
        }))
    }

    pub(crate) fn compact(
        &self,
        identity: &WalIdentityV1,
    ) -> Result<Option<crate::keeper::node::CompactionResult>, String> {
        self.local_host()?.compact(identity)
    }
    pub(crate) fn hosted_regions(&self) -> Vec<u64> {
        self._host.as_ref().map_or_else(
            || self.client.cached_region_ids(),
            |host| host.hosted_regions(),
        )
    }

    pub(crate) fn register_recovered_region(
        &self,
        state: crate::formats::recovery::RecoveryState,
        root: crate::formats::recovery::RecoveryRoot,
    ) -> Result<(), String> {
        self.local_host()?.register_recovered_region(state, root)?;
        self.client
            .refresh_cluster_map()
            .map_err(|e| e.to_string())?;
        Ok(())
    }
    fn ensure_unused_s3_namespace(cluster: &str, identity: &WalIdentityV1) -> Result<(), String> {
        use crate::storage::objects::ObjectStore;
        let store = crate::storage::s3::S3Store::from_env()?;
        let namespace = crate::formats::journal::Namespace {
            cluster_id: cluster.to_owned(),
            region_id: identity.storage_shard_id,
            incarnation: identity.shard_incarnation,
        };
        if crate::storage::recovery::current_root(&store, &namespace)?.is_some()
            || store
                .read_optional(
                    &namespace.commit_key(1)?,
                    crate::formats::journal::MAX_COMMIT_BYTES,
                )?
                .is_some()
        {
            return Err("Region already has S3 history; explicit S3-only restore into a fresh cluster is required".into());
        }
        Ok(())
    }
    pub(crate) fn register_region(&self, identity: WalIdentityV1) -> Result<(), String> {
        if self.storage_policy == StoragePolicy::S3Required
            && !self
                .local_host()?
                .hosted_regions()
                .contains(&identity.storage_shard_id)
        {
            Self::ensure_unused_s3_namespace(&self.cluster_id, &identity)?;
        }

        self.local_host()?.register_region(identity)?;
        self.client
            .refresh_cluster_map()
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    /// Check the routed stream directly without initializing a base or a writer.
    pub(crate) fn check_request(
        &self,
        identity: &WalIdentityV1,
        token: crate::model::request::RequestToken,
    ) -> Result<Option<crate::model::request::RequestReceipt>, String> {
        use crate::keeper::rpc::{RpcRequest, RpcResponse};
        let request = RpcRequest::CheckRequest {
            identity: identity.clone(),
            token,
        };
        match self.rpc.call(&self.endpoint, request) {
            Ok(RpcResponse::ClientRequest(receipt)) => Ok(receipt),
            Err(crate::keeper::client::RpcError::StreamNotFound) => Ok(None),
            Err(error) => Err(error.to_string()),
            _ => Err("invalid request response".into()),
        }
    }

    pub(crate) fn for_region(&self, identity: &WalIdentityV1) -> Result<Arc<Self>, String> {
        identity.validate()?;
        if let Some(host) = &self._host {
            host.validate_region(identity)?;
        } else {
            match self.rpc.region_view(&self.endpoint, identity) {
                Ok(_) | Err(crate::keeper::client::RpcError::StreamNotFound) => {}
                Err(e) => return Err(e.to_string()),
            }
        }
        Ok(Arc::new(Self {
            cluster_id: self.cluster_id.clone(),
            storage_policy: self.storage_policy,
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
        self.local_host()?.archive_journal(
            crate::formats::journal::Namespace {
                cluster_id: self.cluster_id.clone(),
                region_id,
                incarnation: self.local_host()?.region_incarnation(region_id)?,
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
