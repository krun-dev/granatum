use super::*;
use crate::model::protocol::RaftCommandV1;
use std::collections::VecDeque;

#[derive(Debug, Default)]
struct TestState {
    discovery: HashMap<String, VecDeque<Result<ClusterMap, RpcError>>>,
    appends: HashMap<String, VecDeque<Result<CommitReceipt, RpcError>>>,
    statuses: HashMap<String, VecDeque<Result<CommitStatus, RpcError>>>,
    calls: Vec<String>,
    requests: Vec<(String, AppendCommitRequest)>,
}

#[derive(Debug, Default)]
struct TestTransport {
    state: Mutex<TestState>,
}

impl TestTransport {
    fn push_map(&self, endpoint: &str, result: Result<ClusterMap, RpcError>) {
        self.state
            .lock()
            .unwrap()
            .discovery
            .entry(endpoint.to_string())
            .or_default()
            .push_back(result);
    }

    fn push_append(&self, endpoint: &str, result: Result<CommitReceipt, RpcError>) {
        self.state
            .lock()
            .unwrap()
            .appends
            .entry(endpoint.to_string())
            .or_default()
            .push_back(result);
    }

    fn push_status(&self, endpoint: &str, result: Result<CommitStatus, RpcError>) {
        self.state
            .lock()
            .unwrap()
            .statuses
            .entry(endpoint.to_string())
            .or_default()
            .push_back(result);
    }

    fn calls(&self) -> Vec<String> {
        self.state.lock().unwrap().calls.clone()
    }

    fn requests(&self) -> Vec<(String, AppendCommitRequest)> {
        self.state.lock().unwrap().requests.clone()
    }
}

impl KeeperTransport for TestTransport {
    fn get_cluster_map(&self, endpoint: &str, _: &str) -> Result<ClusterMap, RpcError> {
        let mut state = self.state.lock().unwrap();
        state.calls.push(format!("map:{endpoint}"));
        state
            .discovery
            .get_mut(endpoint)
            .and_then(VecDeque::pop_front)
            .unwrap_or_else(|| Err(RpcError::Unavailable(endpoint.to_string())))
    }

    fn append_commit(
        &self,
        endpoint: &str,
        request: &AppendCommitRequest,
    ) -> Result<CommitReceipt, RpcError> {
        let mut state = self.state.lock().unwrap();
        state.calls.push(format!("append:{endpoint}"));
        state
            .requests
            .push((format!("append:{endpoint}"), request.clone()));
        state
            .appends
            .get_mut(endpoint)
            .and_then(VecDeque::pop_front)
            .unwrap_or_else(|| Err(RpcError::Unavailable(endpoint.to_string())))
    }

    fn get_commit_status(
        &self,
        endpoint: &str,
        request: &AppendCommitRequest,
    ) -> Result<CommitStatus, RpcError> {
        let mut state = self.state.lock().unwrap();
        state.calls.push(format!("status:{endpoint}"));
        state
            .requests
            .push((format!("status:{endpoint}"), request.clone()));
        state
            .statuses
            .get_mut(endpoint)
            .and_then(VecDeque::pop_front)
            .unwrap_or(Ok(CommitStatus::Unknown))
    }
}

fn cluster_map(revision: u64, leader: NodeId, epoch: u64) -> ClusterMap {
    ClusterMap {
        format_version: 1,
        cluster_id: "test-cluster".to_string(),
        meta_revision: revision,
        keepers: vec![
            KeeperNode {
                node_id: 1,
                endpoint: "keeper-a:7000".to_string(),
            },
            KeeperNode {
                node_id: 2,
                endpoint: "keeper-b:7000".to_string(),
            },
            KeeperNode {
                node_id: 3,
                endpoint: "keeper-c:7000".to_string(),
            },
        ],
        regions: vec![RegionRoute {
            region_id: 17,
            members: vec![1, 2, 3],
            leader_hint: Some(leader),
            route_epoch: epoch,
        }],
    }
}

fn config() -> KeeperClientConfig {
    KeeperClientConfig {
        cluster_id: "test-cluster".to_string(),
        seed_keepers: vec!["seed-a:7000".to_string(), "seed-b:7000".to_string()],
        max_route_refreshes: 3,
    }
}

fn request(epoch: u64) -> AppendCommitRequest {
    // Routing tests use an opaque mock command; protocol tests below use WAL.
    AppendCommitRequest {
        region_id: 17,
        placement_epoch: epoch,
        writer_epoch: 3,
        previous_lsn: 8,
        commit_lsn: 9,
        request_id: [7; 16],
        request_digest: [8; 32],
        command_digest: [9; 32],
        command: b"command".to_vec(),
    }
}

fn valid_request() -> AppendCommitRequest {
    let mut record = crate::model::protocol::tests::record(0, 1, 1);
    record.identity.storage_shard_id = 17;
    record.identity.placement_epoch = 1;
    record.assign_request_identity().unwrap();
    let command = RaftCommandV1::CommitWal(Box::new(record.clone()))
        .encode()
        .unwrap();
    AppendCommitRequest::new(
        17,
        1,
        record.writer_epoch,
        record.previous_lsn,
        record.commit_lsn,
        record.request_id,
        record.request_digest,
        command,
    )
    .unwrap()
}

#[test]
fn decoded_commit_checks_transport_digest_and_all_wal_identity_fields() {
    let valid = valid_request();
    assert_eq!(
        valid.validated_command().unwrap().record().request_id,
        valid.request_id
    );
    for field in 0..8 {
        let mut wrong = valid.clone();
        match field {
            0 => wrong.region_id += 1,
            1 => wrong.placement_epoch += 1,
            2 => wrong.writer_epoch += 1,
            3 => {
                wrong.previous_lsn += 1;
                wrong.commit_lsn += 1;
            }
            4 => wrong.request_id[0] ^= 1,
            5 => wrong.request_digest[0] ^= 1,
            6 => wrong.command_digest[0] ^= 1,
            _ => {
                *wrong.command.last_mut().unwrap() ^= 1;
                wrong.command_digest =
                    crate::model::protocol::WalTxnRecordV1::encoded_position(&wrong.command)
                        .unwrap()
                        .1;
            }
        }
        assert!(
            wrong.validated_command().is_err(),
            "accepted invalid field {field}"
        );
    }
}

fn receipt(request: &AppendCommitRequest, leader: NodeId) -> CommitReceipt {
    CommitReceipt {
        region_id: request.region_id,
        commit_lsn: request.commit_lsn,
        request_id: request.request_id,
        request_digest: request.request_digest,
        leader_id: leader,
        term: 4,
    }
}

#[test]
fn cluster_map_validation_fails_closed() {
    let mut map = cluster_map(1, 1, 1);
    map.keepers.push(map.keepers[0].clone());
    assert!(map.validate().unwrap_err().contains("duplicate Keeper"));

    let mut map = cluster_map(1, 1, 1);
    map.regions[0].leader_hint = Some(99);
    assert!(map.validate().unwrap_err().contains("leader hint"));

    let mut map = cluster_map(1, 1, 1);
    map.regions[0].members.push(99);
    assert!(map.validate().unwrap_err().contains("unknown Keeper"));
}

#[test]
fn discovery_falls_through_to_second_seed_and_then_uses_cache() {
    let transport = Arc::new(TestTransport::default());
    transport.push_map(
        "seed-a:7000",
        Err(RpcError::Unavailable("down".to_string())),
    );
    transport.push_map("seed-b:7000", Ok(cluster_map(1, 1, 1)));
    let request = valid_request();
    transport.push_append("keeper-a:7000", Ok(receipt(&request, 1)));
    transport.push_append("keeper-a:7000", Ok(receipt(&request, 1)));
    let client = KeeperClient::new(config(), transport.clone()).unwrap();

    client.append_commit(&request).unwrap();
    client.append_commit(&request).unwrap();

    let calls = transport.calls();
    assert_eq!(
        calls.iter().filter(|call| call.starts_with("map:")).count(),
        2
    );
    assert_eq!(
        calls
            .iter()
            .filter(|call| call.starts_with("append:"))
            .count(),
        2
    );
}

#[test]
fn not_leader_redirect_stays_inside_region_membership() {
    let transport = Arc::new(TestTransport::default());
    transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
    let request = valid_request();
    transport.push_append(
        "keeper-a:7000",
        Err(RpcError::NotLeader {
            leader_hint: Some(2),
            term: 4,
        }),
    );
    transport.push_append("keeper-b:7000", Ok(receipt(&request, 2)));
    let client = KeeperClient::new(config(), transport.clone()).unwrap();

    assert_eq!(client.append_commit(&request).unwrap().leader_id, 2);
    assert_eq!(
        transport.calls(),
        vec![
            "map:seed-a:7000",
            "append:keeper-a:7000",
            "append:keeper-b:7000"
        ]
    );
    assert!(transport
        .requests()
        .iter()
        .filter(|(operation, _)| operation.starts_with("append:"))
        .all(|(_, observed)| observed == &request));
}

#[test]
fn untrusted_leader_hint_requires_fresh_cluster_map() {
    let transport = Arc::new(TestTransport::default());
    transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
    let request = request(1);
    transport.push_append(
        "keeper-a:7000",
        Err(RpcError::NotLeader {
            leader_hint: Some(99),
            term: 4,
        }),
    );
    transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
    transport.push_map("keeper-a:7000", Ok(cluster_map(2, 2, 1)));
    transport.push_append("keeper-b:7000", Ok(receipt(&request, 2)));
    let client = KeeperClient::new(config(), transport.clone()).unwrap();

    assert_eq!(client.append_commit(&request).unwrap().leader_id, 2);
    assert!(!transport
        .calls()
        .iter()
        .any(|call| call.contains("keeper-99")));
}

#[test]
fn stale_database_placement_terminates_without_route_refresh_or_replay() {
    let transport = Arc::new(TestTransport::default());
    transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
    let request = request(2);
    transport.push_append(
        "keeper-a:7000",
        Err(RpcError::StalePlacement { current_epoch: 7 }),
    );
    let client = KeeperClient::new(config(), transport.clone()).unwrap();

    assert_eq!(
        client.append_commit(&request),
        Err(ClientError::StalePlacement(7))
    );
    assert_eq!(request.placement_epoch, 2);
    assert_eq!(
        transport.calls(),
        vec![
            "map:seed-a:7000".to_string(),
            "append:keeper-a:7000".to_string()
        ]
    );
}

#[test]
fn region_route_epoch_is_independent_from_database_placement_epoch() {
    let transport = Arc::new(TestTransport::default());
    transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 99)));
    let request = request(7);
    transport.push_append("keeper-a:7000", Ok(receipt(&request, 1)));
    let client = KeeperClient::new(config(), transport.clone()).unwrap();

    assert_eq!(client.append_commit(&request).unwrap().leader_id, 1);
    assert_eq!(
        transport.calls(),
        vec![
            "map:seed-a:7000".to_string(),
            "append:keeper-a:7000".to_string()
        ]
    );
}

#[test]
fn older_cluster_map_does_not_replace_last_good_revision() {
    let transport = Arc::new(TestTransport::default());
    transport.push_map("seed-a:7000", Ok(cluster_map(10, 1, 1)));
    transport.push_map("seed-a:7000", Ok(cluster_map(9, 2, 1)));
    let client = KeeperClient::new(config(), transport).unwrap();

    assert_eq!(client.refresh_cluster_map().unwrap(), 10);
    assert_eq!(client.refresh_cluster_map().unwrap(), 10);
    assert_eq!(client.cached_meta_revision(), Some(10));
}

#[test]
fn refreshed_membership_evicts_removed_leader_override() {
    let transport = Arc::new(TestTransport::default());
    transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
    let request = request(1);
    transport.push_append(
        "keeper-a:7000",
        Err(RpcError::NotLeader {
            leader_hint: Some(2),
            term: 4,
        }),
    );
    transport.push_append("keeper-b:7000", Ok(receipt(&request, 2)));
    let client = KeeperClient::new(config(), transport.clone()).unwrap();
    client.append_commit(&request).unwrap();

    let mut updated = cluster_map(2, 1, 1);
    updated.regions[0].members = vec![1, 3];
    transport.push_map("seed-a:7000", Ok(updated));
    assert_eq!(client.refresh_cluster_map().unwrap(), 2);
    transport.push_append("keeper-a:7000", Ok(receipt(&request, 1)));
    let call_count = transport.calls().len();

    assert_eq!(client.append_commit(&request).unwrap().leader_id, 1);
    assert_eq!(
        &transport.calls()[call_count..],
        &["append:keeper-a:7000".to_string()]
    );
}

#[test]
fn multiple_regions_keep_independent_leader_routes() {
    let transport = Arc::new(TestTransport::default());
    let mut map = cluster_map(1, 1, 1);
    map.regions.push(RegionRoute {
        region_id: 18,
        members: vec![1, 2, 3],
        leader_hint: Some(2),
        route_epoch: 1,
    });
    transport.push_map("seed-a:7000", Ok(map));
    let first = request(1);
    let mut second = request(1);
    second.region_id = 18;
    second.request_id = [9; 16];
    transport.push_append("keeper-a:7000", Ok(receipt(&first, 1)));
    transport.push_append("keeper-b:7000", Ok(receipt(&second, 2)));
    transport.push_append("keeper-a:7000", Ok(receipt(&first, 1)));
    let client = KeeperClient::new(config(), transport.clone()).unwrap();

    assert_eq!(client.append_commit(&first).unwrap().leader_id, 1);
    assert_eq!(client.append_commit(&second).unwrap().leader_id, 2);
    assert_eq!(client.append_commit(&first).unwrap().leader_id, 1);
    assert_eq!(
        transport
            .calls()
            .into_iter()
            .filter(|call| call.starts_with("append:"))
            .collect::<Vec<_>>(),
        vec![
            "append:keeper-a:7000",
            "append:keeper-b:7000",
            "append:keeper-a:7000"
        ]
    );
}

#[test]
fn unknown_append_is_resolved_by_request_status() {
    let transport = Arc::new(TestTransport::default());
    transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
    let request = request(1);
    let committed = receipt(&request, 1);
    transport.push_append(
        "keeper-a:7000",
        Err(RpcError::OutcomeUnknown("response lost".to_string())),
    );
    transport.push_status(
        "keeper-a:7000",
        Ok(CommitStatus::Committed(committed.clone())),
    );
    let client = KeeperClient::new(config(), transport.clone()).unwrap();

    assert_eq!(client.append_commit(&request).unwrap(), committed);
    assert_eq!(
        transport.calls(),
        vec![
            "map:seed-a:7000",
            "append:keeper-a:7000",
            "status:keeper-a:7000"
        ]
    );
}

#[test]
fn unresolved_append_is_not_blindly_retried() {
    let transport = Arc::new(TestTransport::default());
    transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
    let request = request(1);
    transport.push_append(
        "keeper-a:7000",
        Err(RpcError::OutcomeUnknown("response lost".to_string())),
    );
    for endpoint in ["keeper-a:7000", "keeper-b:7000", "keeper-c:7000"] {
        transport.push_status(endpoint, Ok(CommitStatus::Unknown));
    }
    let client = KeeperClient::new(config(), transport.clone()).unwrap();

    let error = client.append_commit(&request).unwrap_err();
    assert!(matches!(error, ClientError::CommitOutcomeUnknown(_)));
    assert!(error.to_string().contains("response lost"));
    assert_eq!(
        transport
            .calls()
            .iter()
            .filter(|call| call.starts_with("append:"))
            .count(),
        1
    );
}

#[test]
fn authoritative_absence_retries_the_exact_same_request() {
    let transport = Arc::new(TestTransport::default());
    transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
    let request = request(1);
    let committed = receipt(&request, 1);
    transport.push_append(
        "keeper-a:7000",
        Err(RpcError::OutcomeUnknown("response lost".to_string())),
    );
    transport.push_status(
        "keeper-a:7000",
        Ok(CommitStatus::Absent {
            leader_id: 1,
            term: 4,
        }),
    );
    transport.push_append("keeper-a:7000", Ok(committed.clone()));
    let client = KeeperClient::new(config(), transport.clone()).unwrap();

    assert_eq!(client.append_commit(&request).unwrap(), committed);
    let observed: Vec<_> = transport
        .requests()
        .into_iter()
        .map(|(_, request)| request)
        .collect();
    assert_eq!(observed, vec![request.clone(), request.clone(), request]);
}

#[test]
fn unknown_retry_is_resolved_by_status_without_a_third_append() {
    let transport = Arc::new(TestTransport::default());
    transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
    let request = request(1);
    let committed = receipt(&request, 1);
    transport.push_append(
        "keeper-a:7000",
        Err(RpcError::OutcomeUnknown("first response lost".to_string())),
    );
    transport.push_status(
        "keeper-a:7000",
        Ok(CommitStatus::Absent {
            leader_id: 1,
            term: 4,
        }),
    );
    transport.push_append(
        "keeper-a:7000",
        Err(RpcError::OutcomeUnknown("retry response lost".to_string())),
    );
    transport.push_status(
        "keeper-a:7000",
        Ok(CommitStatus::Committed(committed.clone())),
    );
    let client = KeeperClient::new(config(), transport.clone()).unwrap();

    assert_eq!(client.append_commit(&request).unwrap(), committed);
    assert_eq!(
        transport.calls(),
        vec![
            "map:seed-a:7000",
            "append:keeper-a:7000",
            "status:keeper-a:7000",
            "append:keeper-a:7000",
            "status:keeper-a:7000",
        ]
    );
    let observed: Vec<_> = transport
        .requests()
        .into_iter()
        .map(|(_, request)| request)
        .collect();
    assert_eq!(observed, vec![request.clone(); 4]);
}

#[test]
fn follower_absence_is_rejected_without_retrying_append() {
    let transport = Arc::new(TestTransport::default());
    transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
    let request = request(1);
    transport.push_append(
        "keeper-a:7000",
        Err(RpcError::OutcomeUnknown("response lost".to_string())),
    );
    transport.push_status(
        "keeper-a:7000",
        Err(RpcError::NotLeader {
            leader_hint: Some(2),
            term: 4,
        }),
    );
    transport.push_status(
        "keeper-b:7000",
        Ok(CommitStatus::Absent {
            leader_id: 1,
            term: 4,
        }),
    );
    let client = KeeperClient::new(config(), transport.clone()).unwrap();

    assert!(matches!(
        client.append_commit(&request),
        Err(ClientError::Protocol(_))
    ));
    assert_eq!(
        transport
            .calls()
            .iter()
            .filter(|call| call.starts_with("append:"))
            .count(),
        1
    );
}

#[test]
fn admission_timeout_cannot_turn_an_unknown_commit_into_a_definite_rejection() {
    let transport = Arc::new(TestTransport::default());
    transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
    let request = request(1);
    transport.push_append(
        "keeper-a:7000",
        Err(RpcError::OutcomeUnknown("response lost".into())),
    );
    transport.push_status(
        "keeper-a:7000",
        Ok(CommitStatus::Absent {
            leader_id: 1,
            term: 4,
        }),
    );
    transport.push_append(
        "keeper-a:7000",
        Err(RpcError::ArchiveBackpressure {
            unarchived_bytes: 128 * 1024 * 1024,
            attempted_bytes: 4096,
            limit_bytes: 128 * 1024 * 1024,
        }),
    );
    let client = KeeperClient::new(config(), transport.clone()).unwrap();
    let error = client.append_commit(&request).unwrap_err();
    assert!(matches!(error, ClientError::CommitOutcomeUnknown(_)));
    assert!(error.to_string().contains("response lost"));
    assert!(transport
        .requests()
        .iter()
        .all(|(_, observed)| observed == &request));
}

#[test]
fn server_stale_database_placement_does_not_refresh_the_region_route() {
    let transport = Arc::new(TestTransport::default());
    transport.push_map("seed-a:7000", Ok(cluster_map(1, 1, 1)));
    let request = request(1);
    transport.push_append(
        "keeper-a:7000",
        Err(RpcError::StalePlacement { current_epoch: 2 }),
    );
    let client = KeeperClient::new(config(), transport.clone()).unwrap();

    assert_eq!(
        client.append_commit(&request),
        Err(ClientError::StalePlacement(2))
    );
    assert_eq!(
        transport.calls(),
        vec![
            "map:seed-a:7000".to_string(),
            "append:keeper-a:7000".to_string()
        ]
    );
}

#[test]
fn embedded_transport_deduplicates_and_rejects_digest_reuse() {
    let map = ClusterMap::single_node(
        "test-cluster".to_string(),
        1,
        "embedded://keeper-1".to_string(),
        17,
        1,
    )
    .unwrap();
    let applied = Arc::new(Mutex::new(0_u64));
    let applied_by_handler = applied.clone();
    let transport = Arc::new(
        EmbeddedKeeperTransport::new_with_history_and_status(
            map,
            Vec::new(),
            move |_| {
                *applied_by_handler.lock().unwrap() += 1;
                Ok(())
            },
            |_| Ok(CommitStatus::Unknown),
        )
        .unwrap(),
    );
    let client = KeeperClient::new(
        KeeperClientConfig {
            cluster_id: "test-cluster".to_string(),
            seed_keepers: vec!["embedded://keeper-1".to_string()],
            max_route_refreshes: 2,
        },
        transport,
    )
    .unwrap();
    let request = valid_request();

    let first = client.append_commit(&request).unwrap();
    assert_eq!(client.append_commit(&request).unwrap(), first);
    assert_eq!(*applied.lock().unwrap(), 1);

    let mut conflicting_record = crate::model::protocol::tests::record(0, 1, 1);
    conflicting_record.identity.db_id = "different-db".to_string();
    conflicting_record.identity.storage_shard_id = 17;
    conflicting_record.identity.placement_epoch = 1;
    conflicting_record.assign_request_identity().unwrap();
    let conflicting_command = RaftCommandV1::CommitWal(Box::new(conflicting_record.clone()))
        .encode()
        .unwrap();
    let conflicting = AppendCommitRequest::new(
        17,
        1,
        conflicting_record.writer_epoch,
        conflicting_record.previous_lsn,
        conflicting_record.commit_lsn,
        request.request_id,
        conflicting_record.request_digest,
        conflicting_command,
    )
    .unwrap();
    assert_eq!(
        client.append_commit(&conflicting),
        Err(ClientError::Protocol(
            "AppendCommit envelope disagrees with CommitWal".to_string()
        ))
    );
}

#[test]
fn embedded_transport_restores_deduplication_history() {
    let map = ClusterMap::single_node(
        "test-cluster".to_string(),
        1,
        "embedded://keeper-1".to_string(),
        17,
        1,
    )
    .unwrap();
    let request = valid_request();
    let committed = receipt(&request, 1);
    let applied = Arc::new(Mutex::new(0_u64));
    let applied_by_handler = applied.clone();
    let transport = Arc::new(
        EmbeddedKeeperTransport::new_with_history_and_status(
            map,
            vec![committed.clone()],
            move |_| {
                *applied_by_handler.lock().unwrap() += 1;
                Ok(())
            },
            |_| Ok(CommitStatus::Unknown),
        )
        .unwrap(),
    );
    let client = KeeperClient::new(
        KeeperClientConfig {
            cluster_id: "test-cluster".to_string(),
            seed_keepers: vec!["embedded://keeper-1".to_string()],
            max_route_refreshes: 2,
        },
        transport,
    )
    .unwrap();

    let restored = client.append_commit(&request).unwrap();
    assert_eq!(restored.request_id, committed.request_id);
    assert_eq!(restored.request_digest, committed.request_digest);
    assert_eq!(*applied.lock().unwrap(), 0);
}

#[test]
fn fenced_error_preserves_current_epoch() {
    assert!(RpcError::Fenced {
        current_writer_epoch: 8
    }
    .to_string()
    .contains("epoch 8"));
}
