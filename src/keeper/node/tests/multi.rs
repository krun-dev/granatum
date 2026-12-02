use super::*;
use std::collections::BTreeSet;
use std::net::TcpListener;

fn group() -> RaftGroup {
    RaftGroup::Region {
        region_id: 41,
        incarnation: 1,
    }
}
fn nodes(count: usize) -> (Vec<KeeperNodeConfig>, Vec<Option<KeeperHost>>, PathBuf) {
    let root = test_root();
    fs::create_dir(&root).unwrap();
    let guards = (0..count)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect::<Vec<_>>();
    let endpoints = guards
        .iter()
        .enumerate()
        .map(|(i, l)| ((i + 1) as u64, format!("tcp://{}", l.local_addr().unwrap())))
        .collect::<BTreeMap<_, _>>();
    let configs = (1..=count)
        .map(|i| KeeperNodeConfig {
            node_id: i as u64,
            listen: endpoints[&(i as u64)].trim_start_matches("tcp://").into(),
            advertise: endpoints[&(i as u64)].clone(),
            initial_members: endpoints.clone(),
            regions: vec![identity()],
            bootstrap: i == 1,
        })
        .collect::<Vec<_>>();
    let mut hosts = Vec::new();
    for (i, guard) in guards.into_iter().enumerate() {
        hosts.push(Some(
            KeeperHost::start_node_from_listener(
                &root.join(format!("node-{}", i + 1)),
                "multi-test".into(),
                configs[i].clone(),
                guard,
            )
            .unwrap(),
        ));
    }
    (configs, hosts, root)
}
#[track_caller]
fn leader(hosts: &[Option<KeeperHost>], group: RaftGroup) -> usize {
    let until = Instant::now() + Duration::from_secs(15);
    loop {
        for (i, host) in hosts.iter().enumerate() {
            if let Some(host) = host {
                if host
                    .raft_admin(group, RaftAdminAction::Status)
                    .is_ok_and(|m| {
                        m.leader == Some(host.node_id()) && m.voters.contains(&host.node_id())
                    })
                    && host.raft_admin(group, RaftAdminAction::ReadStatus).is_ok()
                {
                    return i;
                }
            }
        }
        assert!(
            Instant::now() < until,
            "no leader for {group:?}: {:?}",
            hosts
                .iter()
                .flatten()
                .map(|h| h.raft_admin(group, RaftAdminAction::Status))
                .collect::<Vec<_>>()
        );
        std::thread::sleep(Duration::from_millis(30));
    }
}
fn wait_map(hosts: &[Option<KeeperHost>]) {
    let until = Instant::now() + Duration::from_secs(15);
    let transport = TcpKeeperTransport::default();
    loop {
        if hosts.iter().flatten().all(|h| {
            h.service
                .regions
                .read()
                .unwrap()
                .values()
                .all(|r| r.ready.load(Ordering::Acquire))
        }) && hosts.iter().flatten().any(|h| {
            transport
                .get_cluster_map(h.endpoint(), "multi-test")
                .is_ok()
        }) {
            return;
        }
        assert!(Instant::now() < until, "no committed ClusterMap");
        std::thread::sleep(Duration::from_millis(30));
    }
}
#[test]
fn three_nodes_replicate_and_elect_after_leader_loss() {
    let (configs, mut hosts, root) = nodes(3);
    wait_map(&hosts);
    let first = leader(&hosts, group());
    initialize_indexed_stream(hosts[first].as_ref().unwrap(), &identity());
    let request = commit_request(&identity(), 0, 1, 1);
    let transport = TcpKeeperTransport::default();
    transport
        .append_commit(hosts[first].as_ref().unwrap().endpoint(), &request)
        .unwrap();
    let old_id = hosts[first].as_ref().unwrap().node_id();
    drop(hosts[first].take());
    let next = leader(&hosts, group());
    assert_ne!(hosts[next].as_ref().unwrap().node_id(), old_id);
    let view = RpcClient::default()
        .region_view(hosts[next].as_ref().unwrap().endpoint(), &identity())
        .unwrap();
    assert_eq!(view.commit_lsn, 1);
    assert!(
        matches!(transport.get_commit_status(hosts[next].as_ref().unwrap().endpoint(),&request).unwrap(),CommitStatus::Committed(r) if r.leader_id==hosts[next].as_ref().unwrap().node_id())
    );
    let request2 = commit_request(&identity(), 1, 1, 2);
    transport
        .append_commit(hosts[next].as_ref().unwrap().endpoint(), &request2)
        .unwrap();
    hosts[first] = Some(
        KeeperHost::start_node(
            &root.join(format!("node-{}", first + 1)),
            "multi-test".into(),
            configs[first].clone(),
        )
        .unwrap(),
    );
    let until = Instant::now() + Duration::from_secs(15);
    loop {
        let host = hosts[first].as_ref().unwrap();
        let applied = host.runtime.as_ref().unwrap().block_on(
            host.service
                .regions
                .read()
                .unwrap()
                .get(&41)
                .unwrap()
                .region_state
                .region_view(&identity()),
        );
        if applied.is_ok_and(|v| v.commit_lsn == 2) {
            break;
        }
        assert!(Instant::now() < until, "restarted replica did not catch up");
        std::thread::sleep(Duration::from_millis(30));
    }
    drop(hosts);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn remote_sql_keeps_its_connection_across_leader_change() {
    use crate::app::manager::{RuntimeManager, RuntimeManagerConfig};
    let (_configs, mut hosts, root) = nodes(3);
    wait_map(&hosts);
    leader(&hosts, group());
    let seeds = hosts
        .iter()
        .flatten()
        .map(|h| h.endpoint().to_owned())
        .collect::<Vec<_>>();
    let mut config = RuntimeManagerConfig::production_defaults("multi-test".into());
    config.storage_policy = crate::runtime::engine::StoragePolicy::UnsafeLocal;
    let manager = RuntimeManager::open_remote(
        root.join("compute"),
        config.clone(),
        identity(),
        seeds.clone(),
    )
    .unwrap();
    let lease = manager.acquire(identity()).unwrap();
    let db = lease.open_database().unwrap();
    db.exec("CREATE TABLE items(id INTEGER PRIMARY KEY,value TEXT);")
        .unwrap();
    let request = crate::model::request::SqlRequest {
        key: hex::encode(
            crate::model::request::new_key(crate::model::request::now_micros().unwrap()).unwrap(),
        ),
        statements: vec![crate::model::request::SqlStatement {
            sql: "INSERT INTO items VALUES(1,'before')".into(),
            params: vec![],
        }],
    };
    let receipt = db.execute_request(&request).unwrap();
    assert!(!receipt.replayed);
    assert_eq!(manager.hosted_regions(), vec![41]);
    let mut second = identity();
    second.storage_shard_id = 42;
    second.db_id = "second-sql".into();
    let meta = leader(&hosts, RaftGroup::Meta);
    hosts[meta]
        .as_ref()
        .unwrap()
        .register_region(second.clone())
        .unwrap();
    let until = Instant::now() + Duration::from_secs(15);
    while !hosts.iter().flatten().all(|h| {
        h.service
            .regions
            .read()
            .unwrap()
            .get(&42)
            .is_some_and(|r| r.ready.load(Ordering::Acquire))
    }) {
        assert!(Instant::now() < until, "second Region not ready");
        std::thread::sleep(Duration::from_millis(20));
    }
    let second_group = RaftGroup::Region {
        region_id: 42,
        incarnation: 1,
    };
    leader(&hosts, second_group);
    // This manager cached the map before Region 42 existed.
    let second_lease = manager.acquire(second).unwrap();
    let second_db = second_lease.open_database().unwrap();
    second_db
        .exec("CREATE TABLE isolated(value TEXT); INSERT INTO isolated VALUES ('second-region');")
        .unwrap();
    let previous = leader(&hosts, group());
    drop(hosts[previous].take());
    leader(&hosts, group());
    leader(&hosts, second_group);
    // A new Raft leader and a valid local writer lease are distinct. Wait for
    // background renewal with a read-only probe before issuing a new write.
    let query_after_renewal = |db: &crate::sqlite::connection::Database, sql: &str| {
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            match db.query_text(sql) {
                Err(error) if error == "WriterSession lease expired" && Instant::now() < until => {
                    std::thread::sleep(Duration::from_millis(25));
                }
                result => break result.unwrap(),
            }
        }
    };
    assert_eq!(
        query_after_renewal(&second_db, "SELECT value FROM isolated").as_deref(),
        Some("second-region")
    );
    assert_eq!(
        query_after_renewal(&db, "SELECT count(*) FROM items").as_deref(),
        Some("1")
    );
    let replay = db.execute_request(&request).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.receipt, receipt.receipt);
    db.exec("INSERT INTO items VALUES(2,'after');").unwrap();
    assert_eq!(
        db.query_text("SELECT group_concat(value,',') FROM (SELECT value FROM items ORDER BY id)")
            .unwrap()
            .as_deref(),
        Some("before,after")
    );
    drop(db);
    drop(lease);
    drop(second_db);
    drop(second_lease);
    drop(manager);
    let reopened =
        RuntimeManager::open_remote(root.join("fresh-compute"), config, identity(), seeds).unwrap();
    let lease = reopened.acquire(identity()).unwrap();
    let db = lease.open_database().unwrap();
    assert_eq!(
        db.query_text("SELECT count(*) FROM items")
            .unwrap()
            .as_deref(),
        Some("2")
    );
    assert_eq!(
        db.query_text("PRAGMA integrity_check").unwrap().as_deref(),
        Some("ok")
    );
    drop(db);
    drop(lease);
    drop(reopened);
    drop(hosts);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn minority_cannot_ack_and_unknown_write_resolves_once_after_quorum_returns() {
    let (configs, mut hosts, root) = nodes(3);
    wait_map(&hosts);
    let first = leader(&hosts, group());
    initialize_indexed_stream(hosts[first].as_ref().unwrap(), &identity());
    for (i, host) in hosts.iter_mut().enumerate() {
        if i != first {
            drop(host.take());
        }
    }
    let host = hosts[first].as_ref().unwrap();
    let request = commit_request(&identity(), 0, 1, 1);
    let error = RpcClient::new(Duration::from_millis(300))
        .call(
            host.endpoint(),
            RpcRequest::AppendCommit {
                identity: identity(),
                request: request.clone(),
            },
        )
        .unwrap_err();
    assert!(matches!(error, RpcError::OutcomeUnknown(_)), "{error:?}");
    let region = host.service.regions.read().unwrap()[&41].clone();
    let view = host
        .runtime
        .as_ref()
        .unwrap()
        .block_on(region.region_state.region_view(&identity()))
        .unwrap();
    assert_eq!(
        view.commit_lsn, 0,
        "minority must not apply an uncommitted write"
    );
    assert!(
        RpcClient::new(Duration::from_secs(4))
            .region_view(host.endpoint(), &identity())
            .is_err(),
        "minority cannot serve a linearizable read"
    );
    for i in 0..hosts.len() {
        if hosts[i].is_none() {
            hosts[i] = Some(
                KeeperHost::start_node(
                    &root.join(format!("node-{}", i + 1)),
                    "multi-test".into(),
                    configs[i].clone(),
                )
                .unwrap(),
            );
        }
    }
    let next = leader(&hosts, group());
    let host = hosts[next].as_ref().unwrap();
    let transport = TcpKeeperTransport::default();
    // Replaying the identical request is safe whether the timed-out attempt committed or not.
    transport.append_commit(host.endpoint(), &request).unwrap();
    transport.append_commit(host.endpoint(), &request).unwrap();
    assert!(matches!(
        transport
            .get_commit_status(host.endpoint(), &request)
            .unwrap(),
        CommitStatus::Committed(_)
    ));
    assert_eq!(
        RpcClient::default()
            .region_view(host.endpoint(), &identity())
            .unwrap()
            .commit_lsn,
        1
    );
    drop(hosts);
    fs::remove_dir_all(root).unwrap();
}

fn await_status(
    host: &KeeperHost,
    group: RaftGroup,
    predicate: impl Fn(&RaftGroupStatus) -> bool,
) -> RaftGroupStatus {
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        let status = host.raft_admin(group, RaftAdminAction::Status).unwrap();
        if predicate(&status) {
            return status;
        }
        assert!(
            Instant::now() < until,
            "Raft status did not converge: {status:?}"
        );
        std::thread::sleep(Duration::from_millis(30));
    }
}

#[test]
fn snapshot_learner_promotion_and_removal_replicate_both_groups() {
    let (configs, mut hosts, root) = nodes(3);
    wait_map(&hosts);
    let first = leader(&hosts, group());
    let host = hosts[first].as_ref().unwrap();
    initialize_indexed_stream(host, &identity());
    TcpKeeperTransport::default()
        .append_commit(host.endpoint(), &batch_request(512))
        .unwrap();
    for i in 1..40 {
        append_indexed(host, &identity(), i, 1, 512, (i + 1) as u8);
    }
    let index = host
        .raft_admin(group(), RaftAdminAction::Status)
        .unwrap()
        .applied_index
        .unwrap();
    host.raft_admin(group(), RaftAdminAction::Snapshot).unwrap();
    await_status(host, group(), |s| {
        s.snapshot_index.is_some_and(|n| n >= index)
    });
    let region = host.service.regions.read().unwrap()[&41].clone();
    use openraft::storage::RaftStateMachine;
    let mut snapshot_state = region.region_state.clone();
    let snapshot = host
        .runtime
        .as_ref()
        .unwrap()
        .block_on(snapshot_state.get_current_snapshot())
        .unwrap()
        .unwrap();
    assert!(
        snapshot.snapshot.get_ref().len() > 2 * 1024 * 1024,
        "exercise multiple snapshot chunks"
    );
    host.runtime
        .as_ref()
        .unwrap()
        .block_on(region.region_raft.trigger().purge_log(index))
        .unwrap();
    await_status(host, group(), |s| {
        s.purged_index.is_some_and(|n| n >= index)
    });
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    let mut config = configs[0].clone();
    config.node_id = 4;
    config.bootstrap = false;
    config.listen = address.to_string();
    config.advertise = format!("tcp://{address}");
    let new = KeeperHost::start_node_from_listener(
        &root.join("node-4"),
        "multi-test".into(),
        config,
        socket,
    )
    .unwrap();
    let endpoint = new.endpoint().to_owned();
    hosts.push(Some(new));
    let meta = leader(&hosts, RaftGroup::Meta);
    hosts[meta]
        .as_ref()
        .unwrap()
        .raft_admin(
            RaftGroup::Meta,
            RaftAdminAction::AddLearner {
                node_id: 4,
                endpoint: endpoint.clone(),
            },
        )
        .unwrap();
    for host in hosts.iter().flatten() {
        await_status(host, RaftGroup::Meta, |s| s.nodes.contains_key(&4));
    }
    wait_map(&hosts);
    let first = leader(&hosts, group());
    hosts[first]
        .as_ref()
        .unwrap()
        .raft_admin(
            group(),
            RaftAdminAction::AddLearner {
                node_id: 4,
                endpoint: endpoint.clone(),
            },
        )
        .unwrap();
    await_status(hosts[3].as_ref().unwrap(), group(), |s| {
        s.snapshot_index.is_some_and(|n| n >= index)
    });
    let new = hosts[3].as_ref().unwrap();
    let region = new.service.regions.read().unwrap()[&41].clone();
    assert_eq!(
        new.runtime
            .as_ref()
            .unwrap()
            .block_on(region.region_state.region_view(&identity()))
            .unwrap()
            .commit_lsn,
        40
    );
    let removed = hosts[first].as_ref().unwrap().node_id();
    let voters = [1, 2, 3, 4]
        .into_iter()
        .filter(|&n| n != removed)
        .collect::<BTreeSet<_>>();
    hosts[first]
        .as_ref()
        .unwrap()
        .raft_admin(
            group(),
            RaftAdminAction::ChangeMembership {
                voters: voters.clone(),
            },
        )
        .unwrap();
    await_status(hosts[first].as_ref().unwrap(), group(), |s| {
        !s.voters.contains(&removed)
    });
    let next = leader(&hosts, group());
    assert_ne!(hosts[next].as_ref().unwrap().node_id(), removed);
    await_status(hosts[next].as_ref().unwrap(), group(), |s| {
        s.voters.iter().copied().collect::<BTreeSet<_>>() == voters && s.joint.len() == 1
    });
    assert!(
        matches!(read_retained_page(&RpcClient::default(), hosts[next].as_ref().unwrap().endpoint(),&identity(),512,0,40).unwrap(),ReadPageResult::Found {page,source_lsn:1} if page==crate::model::protocol::tests::noise_page(0,4096))
    );
    append_indexed(hosts[next].as_ref().unwrap(), &identity(), 40, 1, 65536, 42);
    let meta = leader(&hosts, RaftGroup::Meta);
    let meta_removed = hosts[meta].as_ref().unwrap().node_id();
    let meta_voters = [1, 2, 3, 4]
        .into_iter()
        .filter(|&n| n != meta_removed)
        .collect::<BTreeSet<_>>();
    hosts[meta]
        .as_ref()
        .unwrap()
        .raft_admin(
            RaftGroup::Meta,
            RaftAdminAction::ChangeMembership {
                voters: meta_voters.clone(),
            },
        )
        .unwrap();
    await_status(hosts[meta].as_ref().unwrap(), RaftGroup::Meta, |s| {
        !s.voters.contains(&meta_removed)
    });
    let meta = leader(&hosts, RaftGroup::Meta);
    assert_ne!(hosts[meta].as_ref().unwrap().node_id(), meta_removed);
    await_status(hosts[meta].as_ref().unwrap(), RaftGroup::Meta, |s| {
        s.voters.iter().copied().collect::<BTreeSet<_>>() == meta_voters && s.joint.len() == 1
    });
    let transport = TcpKeeperTransport::default();
    let until = Instant::now() + Duration::from_secs(15);
    loop {
        let map = transport
            .get_cluster_map(hosts[meta].as_ref().unwrap().endpoint(), "multi-test")
            .unwrap();
        let route = map.regions.iter().find(|r| r.region_id == 41).unwrap();
        if route.members.iter().copied().collect::<BTreeSet<_>>() == voters {
            break;
        }
        assert!(Instant::now() < until, "membership routes stale: {map:?}");
        std::thread::sleep(Duration::from_millis(30));
    }
    // A retired Meta voter that still hosts Regions rejoins Meta as a learner.
    // Full removal first makes the former leader relinquish leadership.
    let retired_endpoint = configs[(meta_removed - 1) as usize].advertise.clone();
    hosts[meta]
        .as_ref()
        .unwrap()
        .raft_admin(
            RaftGroup::Meta,
            RaftAdminAction::AddLearner {
                node_id: meta_removed,
                endpoint: retired_endpoint,
            },
        )
        .unwrap();
    if !voters.contains(&meta_removed) {
        hosts[meta]
            .as_ref()
            .unwrap()
            .raft_admin(
                RaftGroup::Meta,
                RaftAdminAction::RemoveLearner {
                    node_id: meta_removed,
                },
            )
            .unwrap();
        await_status(hosts[meta].as_ref().unwrap(), RaftGroup::Meta, |s| {
            !s.nodes.contains_key(&meta_removed)
        });
    } else {
        assert!(matches!(
            hosts[meta].as_ref().unwrap().raft_admin(
                RaftGroup::Meta,
                RaftAdminAction::RemoveLearner {
                    node_id: meta_removed
                }
            ),
            Err(RpcError::Rejected(_))
        ));
    }
    // New Region groups use the committed Meta voters and become routable on all replicas.
    let mut second = identity();
    second.storage_shard_id = 42;
    second.db_id = "second".into();
    hosts[meta]
        .as_ref()
        .unwrap()
        .register_region(second.clone())
        .unwrap();
    let second_group = RaftGroup::Region {
        region_id: 42,
        incarnation: 1,
    };
    let second_leader = leader(&hosts, second_group);
    initialize_indexed_stream(hosts[second_leader].as_ref().unwrap(), &second);
    append_indexed(
        hosts[second_leader].as_ref().unwrap(),
        &second,
        0,
        1,
        4096,
        7,
    );
    drop(hosts);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn archive_publication_and_cold_pages_continue_after_failover() {
    use crate::storage::objects::{ObjectStore, TestStore};
    struct FailCommit(TestStore);
    impl ObjectStore for FailCommit {
        fn cache_namespace(&self) -> Option<String> {
            self.0.cache_namespace()
        }
        fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
            if key.contains("/archive-commits/") {
                return Err("injected failure after Raft archive decision".into());
            }
            self.0.put_immutable(key, bytes)
        }
        fn read_optional(&self, key: &str, max: usize) -> Result<Option<Vec<u8>>, String> {
            self.0.read_optional(key, max)
        }
        fn read_range(
            &self,
            key: &str,
            size: u64,
            offset: u64,
            len: u64,
        ) -> Result<Vec<u8>, String> {
            self.0.read_range(key, size, offset, len)
        }
    }
    let (_configs, mut hosts, root) = nodes(3);
    wait_map(&hosts);
    let store = Arc::new(TestStore::default());
    for host in hosts.iter().flatten() {
        host.bind_archive_store(store.clone()).unwrap();
    }
    let first = leader(&hosts, group());
    let host = hosts[first].as_ref().unwrap();
    initialize_indexed_stream(host, &identity());
    append_indexed(host, &identity(), 0, 1, 1, 7);
    let namespace = crate::formats::journal::Namespace {
        cluster_id: "multi-test".into(),
        region_id: 41,
        incarnation: 1,
    };
    host.archive_journal(namespace.clone(), store.as_ref())
        .unwrap();
    append_indexed(host, &identity(), 1, 1, 1, 8);
    let error = host
        .archive_journal(namespace.clone(), &FailCommit(store.as_ref().clone()))
        .unwrap_err();
    assert!(error.contains("injected failure"), "{error}");
    let pending = host.journal_state(41).unwrap().pending.unwrap();
    drop(hosts[first].take());
    let next = leader(&hosts, group());
    let host = hosts[next].as_ref().unwrap();
    assert_eq!(
        host.journal_state(41).unwrap().pending.unwrap().bytes,
        pending.bytes
    );
    for node in hosts.iter_mut().flatten() {
        node.enable_archive(
            store.clone(),
            ArchiveConfig {
                interval: Duration::from_millis(20),
                compaction_interval: Duration::ZERO,
                target_bytes: 1,
            },
        )
        .unwrap();
    }
    let host = hosts[next].as_ref().unwrap();
    let until = Instant::now() + Duration::from_secs(15);
    loop {
        let state = host.journal_state(41).unwrap();
        if state.archived_seq == state.region_seq && state.pending.is_none() {
            break;
        }
        assert!(
            Instant::now() < until,
            "new leader did not finish pending archive: {state:?}"
        );
        std::thread::sleep(Duration::from_millis(30));
    }
    let head = RpcClient::default()
        .region_view(host.endpoint(), &identity())
        .unwrap();
    RpcClient::default()
        .rotate_wal_session(
            host.endpoint(),
            &identity(),
            head.writer_epoch,
            head.commit_lsn,
            head.commit_digest,
        )
        .unwrap();
    wait_empty_records(host, &identity());
    // Pruning the old WAL records does not mean the rotation event itself has
    // been archived. Wait for that final event before requesting an exact cut;
    // otherwise the archiver can legitimately advance during checkpoint upload.
    let rotation_seq = host.journal_state(41).unwrap().region_seq;
    let until = Instant::now() + Duration::from_secs(15);
    loop {
        let state = host.journal_state(41).unwrap();
        if state.archived_seq >= rotation_seq && state.pending.is_none() {
            break;
        }
        assert!(
            Instant::now() < until,
            "new leader did not archive WAL rotation: {state:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let checkpoint = host
        .recovery_checkpoint(namespace.clone(), store.as_ref())
        .unwrap()
        .unwrap();
    assert_eq!(checkpoint.cursor.seq, rotation_seq);
    assert!(
        matches!(read_retained_page(&RpcClient::default(), host.endpoint(),&identity(),1,0,2).unwrap(),ReadPageResult::Found {page,source_lsn:2} if page==vec![8;4096])
    );
    let recovered = crate::storage::recovery::current_root(store.as_ref(), &namespace)
        .unwrap()
        .unwrap();
    assert!(recovered.cursor.seq > 1);
    for (i, node) in hosts.iter().enumerate() {
        if i != next {
            if let Some(node) = node {
                assert_eq!(node.archive_status(41).unwrap().attempts, 0);
            }
        }
    }
    drop(hosts);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn configured_node_identity_and_rpc_group_boundaries_are_enforced() {
    let (configs, mut hosts, root) = nodes(3);
    wait_map(&hosts);
    let rpc = RpcClient::default();
    let endpoint = hosts[0].as_ref().unwrap().endpoint();
    for (cluster, target, group) in [
        ("wrong", 1, RaftGroup::Meta),
        ("multi-test", 2, RaftGroup::Meta),
        (
            "multi-test",
            1,
            RaftGroup::Region {
                region_id: 41,
                incarnation: 2,
            },
        ),
    ] {
        assert!(rpc
            .call(
                endpoint,
                RpcRequest::RaftPeer {
                    cluster_id: cluster.into(),
                    target,
                    group,
                    payload: vec![]
                }
            )
            .is_err());
    }
    assert!(KeeperHost::start_node(
        &root.join("node-1"),
        "multi-test".into(),
        configs[0].clone()
    )
    .is_err());
    drop(hosts[0].take());
    let mut wrong = configs[0].clone();
    wrong.node_id = 9;
    wrong.bootstrap = false;
    assert!(KeeperHost::start_node(&root.join("node-1"), "multi-test".into(), wrong).is_err());
    assert!(KeeperHost::start(
        &root.join("node-1"),
        "multi-test".into(),
        identity(),
        KeeperInitialization::Existing
    )
    .is_err());
    fs::remove_file(root.join("node-1/keeper/regions/41/state.checkpoint")).unwrap();
    assert!(KeeperHost::start_node(
        &root.join("node-1"),
        "multi-test".into(),
        configs[0].clone()
    )
    .is_err());
    drop(hosts);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn large_transaction_replicates_across_heartbeat_deadlines() {
    let (_configs, mut hosts, root) = nodes(3);
    wait_map(&hosts);
    let first = leader(&hosts, group());
    let host = hosts[first].as_ref().unwrap();
    initialize_indexed_stream(host, &identity());
    let request = batch_request(2048);
    TcpKeeperTransport::default()
        .append_commit(host.endpoint(), &request)
        .unwrap();
    drop(hosts[first].take());
    let next = leader(&hosts, group());
    let host = hosts[next].as_ref().unwrap();
    assert_eq!(
        RpcClient::default()
            .region_view(host.endpoint(), &identity())
            .unwrap()
            .commit_lsn,
        1
    );
    assert!(
        matches!(read_retained_page(&RpcClient::default(), host.endpoint(),&identity(),2047,0,1).unwrap(),ReadPageResult::Found {page,source_lsn:1} if page==crate::model::protocol::tests::noise_page(255,4096))
    );
    drop(hosts);
    fs::remove_dir_all(root).unwrap();
}

fn batch_request(pages: u32) -> AppendCommitRequest {
    let record = crate::model::protocol::tests::randomize_record(
        crate::model::protocol::tests::page_batch_record(identity(), pages),
    );
    AppendCommitRequest::new(
        41,
        3,
        1,
        0,
        1,
        record.request_id,
        record.request_digest,
        record.encode().unwrap(),
    )
    .unwrap()
}

#[test]
fn lost_batch_reply_recovers_each_commit_after_election_and_full_restart() {
    use std::io::{Read, Write};
    use std::net::TcpStream;

    let (configs, mut hosts, root) = nodes(3);
    wait_map(&hosts);
    let first = leader(&hosts, group());
    let original = hosts[first].as_ref().unwrap();
    let a = identity();
    let b = WalIdentityV1 {
        db_id: "batch-second".into(),
        ..a.clone()
    };
    for id in [&a, &b] {
        initialize_indexed_stream(original, id);
    }
    let a_req = commit_request(&a, 0, 1, 1);
    let b_req = commit_request(&b, 0, 1, 1);
    let mut rejected = a_req.clone();
    rejected.command_digest[0] ^= 1;
    let batch = RpcRequest::AppendCommits {
        region_id: a.storage_shard_id,
        incarnation: a.shard_incarnation,
        placement_epoch: a.placement_epoch,
        requests: vec![a_req.clone(), rejected, b_req.clone()],
    };
    // Forward one entire frame and consume the durable reply without delivering it.
    let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy_addr = format!("tcp://{}", proxy.local_addr().unwrap());
    let target = original.endpoint().trim_start_matches("tcp://").to_owned();
    let drop_reply = std::thread::spawn(move || {
        fn frame(source: &mut TcpStream) -> Vec<u8> {
            let mut header = [0_u8; 4];
            source.read_exact(&mut header).unwrap();
            let mut bytes = vec![0; 4 + u32::from_be_bytes(header) as usize];
            bytes[..4].copy_from_slice(&header);
            source.read_exact(&mut bytes[4..]).unwrap();
            bytes
        }
        let (mut client, _) = proxy.accept().unwrap();
        let mut server = TcpStream::connect(target).unwrap();
        server.write_all(&frame(&mut client)).unwrap();
        assert!(frame(&mut server).len() > 4);
    });
    let rpc = RpcClient::default();
    assert!(matches!(
        rpc.call(&proxy_addr, batch.clone()),
        Err(RpcError::OutcomeUnknown(_))
    ));
    drop_reply.join().unwrap();
    drop(hosts[first].take());
    let check = |endpoint: &str| {
        let rpc = RpcClient::default();
        let transport = TcpKeeperTransport::default();
        let receipts = [&a_req, &b_req].map(|request| {
            match transport.get_commit_status(endpoint, request).unwrap() {
                CommitStatus::Committed(receipt) => receipt,
                status => panic!("lost an acknowledged commit: {status:?}"),
            }
        });
        let reply = rpc.call(endpoint, batch.clone());
        let Ok(RpcResponse::CommitReceipts(replayed)) = reply else {
            panic!("missing batch receipts: {reply:?}")
        };
        assert!(replayed[1].is_err());
        for ((id, original), current) in [&a, &b]
            .into_iter()
            .zip(&receipts)
            .zip([&replayed[0], &replayed[2]])
        {
            let current = current.as_ref().unwrap();
            assert_eq!(
                (original.region_seq, original.request_id),
                (current.region_seq, current.request_id)
            );
            assert_eq!(rpc.region_view(endpoint, id).unwrap().commit_lsn, 1);
        }
        receipts.map(|r| r.region_seq)
    };
    let next = leader(&hosts, group());
    let seqs = check(hosts[next].as_ref().unwrap().endpoint());
    for host in &mut hosts {
        drop(host.take());
    }
    for (i, config) in configs.into_iter().enumerate() {
        hosts[i] = Some(
            KeeperHost::start_node(
                &root.join(format!("node-{}", i + 1)),
                "multi-test".into(),
                config,
            )
            .unwrap(),
        );
    }
    wait_map(&hosts);
    let last = leader(&hosts, group());
    assert_eq!(seqs, check(hosts[last].as_ref().unwrap().endpoint()));
    drop(hosts);
    fs::remove_dir_all(root).unwrap();
}
