//! Reconcile registered groups and publish committed discovery routes.
use super::*;
impl KeeperService {
    pub(super) async fn reconcile_cluster(&self) -> Result<(), String> {
        let cluster = self.cluster.as_ref().ok_or("not a distributed node")?;
        if self.meta_raft.metrics().borrow_watched().current_leader == Some(self.node_id) {
            self.meta_raft
                .ensure_linearizable(ReadPolicy::ReadIndex)
                .await
                .map_err(|e| e.to_string())?;
        }
        let registered = self.meta_state.registered_regions().await?;
        for seed in registered.values() {
            let _management = cluster.management.lock().await;
            let present = self
                .regions
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&seed.storage_shard_id);
            if !present {
                let region = cluster.open_region(seed, self.meta_state.clone()).await?;
                self.regions
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(seed.storage_shard_id, region);
            }
        }
        for (&id, region) in self
            .regions
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            region
                .ready
                .store(registered.contains_key(&id), Ordering::Release);
        }
        if self.meta_raft.metrics().borrow_watched().current_leader != Some(self.node_id) {
            return Ok(());
        }
        self.meta_raft
            .ensure_linearizable(ReadPolicy::ReadIndex)
            .await
            .map_err(|e| e.to_string())?;
        for seed in &cluster.config.regions {
            if !registered.contains_key(&seed.storage_shard_id) {
                self.register_cluster_region(seed.clone()).await?;
            }
        }
        let _management = cluster.management.lock().await;
        self.publish_routes(None).await
    }
    pub(in crate::keeper::node) async fn register_cluster_region(
        &self,
        seed: WalIdentityV1,
    ) -> Result<(), String> {
        seed.validate()?;
        self.meta_raft
            .ensure_linearizable(ReadPolicy::ReadIndex)
            .await
            .map_err(|e| e.to_string())?;
        let cluster = self.cluster.as_ref().ok_or("not a distributed node")?;
        let _management = cluster.management.lock().await;
        if let Some(registered) = self
            .meta_state
            .registered_regions()
            .await?
            .get(&seed.storage_shard_id)
        {
            if registered.shard_incarnation != seed.shard_incarnation {
                return Err("Region incarnation mismatch".into());
            }
            return Ok(());
        }
        let reader = self
            .archive_reader
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(reader) = reader {
            let store = reader.object_store();
            let namespace = crate::formats::journal::Namespace {
                cluster_id: self.cluster_id.clone(),
                region_id: seed.storage_shard_id,
                incarnation: seed.shard_incarnation,
            };
            tokio::task::spawn_blocking(move || {
                if crate::storage::recovery::current_root(store.as_ref(),&namespace)?.is_some()
                    || store.read_optional(&namespace.commit_key(1)?,crate::formats::journal::MAX_COMMIT_BYTES)?.is_some() {
                    return Err("Region already has S3 history; explicit offline recovery into a fresh namespace is required".to_string());
                }
                Ok(())
            }).await.map_err(|e|e.to_string())??;
        }
        if !self
            .regions
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&seed.storage_shard_id)
        {
            if self.regions.read().unwrap_or_else(|e| e.into_inner()).len() >= MAX_HOSTED_REGIONS {
                return Err("hosted Region limit reached".into());
            }
            let region = cluster.open_region(&seed, self.meta_state.clone()).await?;
            self.regions
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .insert(seed.storage_shard_id, region);
        }
        let raft = self
            .raft_group(RaftGroup::Region {
                region_id: seed.storage_shard_id,
                incarnation: seed.shard_incarnation,
            })
            .map_err(|e| e.to_string())?;
        if !raft.is_initialized().await.map_err(|e| e.to_string())? {
            let m = self
                .meta_raft
                .metrics()
                .borrow_watched()
                .membership_config
                .clone();
            let members = m
                .membership()
                .voter_ids()
                .map(|id| (id, m.membership().get_node(&id).unwrap().clone()))
                .collect::<BTreeMap<_, _>>();
            raft.initialize(members).await.map_err(|e| e.to_string())?;
        }
        while raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .nodes()
            .next()
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.publish_routes(Some(seed)).await
    }
    async fn publish_routes(&self, registration: Option<WalIdentityV1>) -> Result<(), String> {
        let current = self.meta_state.cluster_map().await?;
        let mut registered = self.meta_state.registered_regions().await?;
        if let Some(seed) = &registration {
            registered.insert(seed.storage_shard_id, seed.clone());
        }
        let mut nodes = BTreeMap::new();
        let meta = self
            .meta_raft
            .metrics()
            .borrow_watched()
            .membership_config
            .clone();
        for (&id, node) in meta.membership().nodes() {
            nodes.insert(id, node.addr.clone());
        }
        // Probe one nonlocal group per pass. A down Region must not prevent
        // publishing unrelated routes or make work grow with every database.
        let nonlocal = self
            .regions
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .filter(|r| {
                registered.contains_key(&r.region_id)
                    && r.region_raft
                        .metrics()
                        .borrow_watched()
                        .membership_config
                        .membership()
                        .get_node(&self.node_id)
                        .is_none()
            })
            .map(|r| r.region_id)
            .collect::<Vec<_>>();
        let cluster = self.cluster.as_ref().ok_or("not a distributed node")?;
        let probe = if nonlocal.is_empty() {
            None
        } else {
            Some(
                nonlocal[(cluster.route_probe.fetch_add(1, Ordering::Relaxed)
                    % nonlocal.len() as u64) as usize],
            )
        };
        let mut routes = Vec::new();
        for &id in registered.keys() {
            let region = self
                .regions
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(&id)
                .cloned()
                .ok_or("registered Region not open")?;
            let m = region.region_raft.metrics().borrow_watched().clone();
            let mut region_nodes = m
                .membership_config
                .membership()
                .nodes()
                .map(|(&id, node)| (id, node.addr.clone()))
                .collect::<BTreeMap<_, _>>();
            let mut members = region_nodes.keys().copied().collect::<Vec<_>>();
            let old = current
                .as_ref()
                .and_then(|m| m.regions.iter().find(|r| r.region_id == id));
            let mut hint = m.current_leader.filter(|id| members.contains(id));
            // A Meta leader need not be a replica of every Region. Once removed,
            // its local Region log stops advancing; query a quorum-backed leader.
            if !members.contains(&self.node_id) {
                let mut candidates = old
                    .into_iter()
                    .flat_map(|r| r.members.iter().copied())
                    .collect::<Vec<_>>();
                candidates.extend(members.iter().copied());
                candidates.sort();
                candidates.dedup();
                let group = RaftGroup::Region {
                    region_id: id,
                    incarnation: region.incarnation,
                };
                let remote = if probe == Some(id) {
                    tokio::time::timeout(Duration::from_secs(1), async {
                        for node_id in candidates {
                            let endpoint = current
                                .as_ref()
                                .and_then(|m| m.keepers.iter().find(|n| n.node_id == node_id))
                                .map(|n| n.endpoint.clone())
                                .or_else(|| region_nodes.get(&node_id).cloned());
                            let Some(endpoint) = endpoint else {
                                continue;
                            };
                            let request = RpcRequest::RaftAdmin {
                                cluster_id: self.cluster_id.clone(),
                                group,
                                action: RaftAdminAction::ReadStatus,
                            };
                            let rpc = cluster.peer_rpc.with_timeout(Duration::from_millis(500));
                            let response =
                                tokio::task::spawn_blocking(move || rpc.call(&endpoint, request))
                                    .await;
                            if let Ok(Ok(RpcResponse::RaftStatus(status))) = response {
                                return Some(status);
                            }
                        }
                        None
                    })
                    .await
                    .ok()
                    .flatten()
                } else {
                    None
                };
                if let Some(status) = remote {
                    members = status.nodes.keys().copied().collect();
                    hint = status.leader;
                    region_nodes = status.nodes;
                } else if let Some(old) = old {
                    for member in &old.members {
                        if let Some(node) = current
                            .as_ref()
                            .and_then(|m| m.keepers.iter().find(|n| n.node_id == *member))
                        {
                            nodes.insert(*member, node.endpoint.clone());
                        }
                    }
                    routes.push(old.clone());
                    continue;
                } else {
                    continue;
                }
            }
            if members.is_empty() {
                return Ok(());
            }
            nodes.extend(region_nodes);
            let epoch = old.map_or(Ok(1), |old| {
                if old.members == members && old.leader_hint == hint {
                    Ok(old.route_epoch)
                } else {
                    old.route_epoch.checked_add(1).ok_or("route epoch overflow")
                }
            })?;
            routes.push(RegionRoute {
                region_id: id,
                members,
                leader_hint: hint,
                route_epoch: epoch,
            });
        }
        let keepers = nodes
            .into_iter()
            .map(|(node_id, endpoint)| KeeperNode { node_id, endpoint })
            .collect::<Vec<_>>();
        if registration.is_none()
            && current
                .as_ref()
                .is_some_and(|m| m.keepers == keepers && m.regions == routes)
        {
            return Ok(());
        }
        let revision = current.as_ref().map_or(Ok(1), |m| {
            m.meta_revision
                .checked_add(1)
                .ok_or("Meta revision overflow")
        })?;
        let map = ClusterMap {
            format_version: 1,
            cluster_id: self.cluster_id.clone(),
            meta_revision: revision,
            keepers,
            regions: routes,
        };
        map.validate()?;
        let request = match registration {
            Some(identity) => RaftAppRequest::RegisterRegion { identity, map },
            None => RaftAppRequest::SetClusterMap { map },
        };
        let response = self
            .meta_raft
            .client_write(encode_request(&request)?.into())
            .await
            .map_err(|e| e.to_string())?;
        match decode_response(&response.data)? {
            RaftAppResponse::MetaRevision(Ok(_)) => {
                for id in registered.keys() {
                    if let Some(region) = self
                        .regions
                        .read()
                        .unwrap_or_else(|e| e.into_inner())
                        .get(id)
                    {
                        region.ready.store(true, Ordering::Release);
                    }
                }
                Ok(())
            }
            other => Err(format!("publish routes: {other:?}")),
        }
    }
}
