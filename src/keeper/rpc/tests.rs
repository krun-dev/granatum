use super::*;
use crate::keeper::client::{KeeperNode, RegionRoute};
use crate::keeper::state::CheckpointDecisionV1;
use crate::model::protocol::RaftCommandV1;

fn catalog_state() -> CatalogStateV1 {
    CatalogStateV1 {
        sealed: CheckpointDecisionV1 {
            decision_id: [11; 32],
            catalog_commit_bytes: vec![1],
            revision: 1,
            previous_catalog_commit_digest: [0; 32],
            base_lsn: 0,
            base_manifest_digest: [6; 32],
            head_lsn: 3,
            head_commit_digest: [12; 32],
            writer_epoch: 1,
            wal_generation: 1,
            page_size: 4096,
            logical_page_count: 8,
            manifest_digest: [6; 32],
        },
        pending_decision: None,
    }
}

#[derive(Debug)]
struct LoopbackHandler {
    cluster_map: ClusterMap,
}

impl RpcHandler for LoopbackHandler {
    fn handle(&self, request: RpcRequest) -> Result<RpcResponse, RpcError> {
        match request {
            RpcRequest::RetainView { .. } | RpcRequest::WriterSession { .. } => Err(
                RpcError::Protocol("mock does not grant writer leases".into()),
            ),
            RpcRequest::RaftPeer { .. } | RpcRequest::RaftAdmin { .. } => Err(RpcError::Protocol(
                "peer traffic requires a real Raft host".into(),
            )),
            RpcRequest::CheckRequest { .. }
            | RpcRequest::CompleteRequest { .. }
            | RpcRequest::ExpireRequests { .. } => {
                Err(RpcError::Protocol("unsupported in test mock".into()))
            }
            RpcRequest::GetClusterMap { cluster_id }
                if cluster_id == self.cluster_map.cluster_id =>
            {
                Ok(RpcResponse::ClusterMap(self.cluster_map.clone()))
            }
            RpcRequest::GetClusterMap { .. } => {
                Err(RpcError::Protocol("cluster id mismatch".to_string()))
            }
            RpcRequest::AppendCommit { request, .. } => {
                Ok(RpcResponse::CommitReceipt(CommitReceipt {
                    region_id: request.region_id,
                    commit_lsn: request.commit_lsn,
                    request_id: request.request_id,
                    request_digest: request.request_digest,
                    leader_id: 1,
                    term: 2,
                }))
            }
            RpcRequest::GetCommitStatus { request, .. } => Ok(RpcResponse::CommitStatus(
                CommitStatus::Committed(CommitReceipt {
                    region_id: request.region_id,
                    commit_lsn: request.commit_lsn,
                    request_id: request.request_id,
                    request_digest: request.request_digest,
                    leader_id: 1,
                    term: 2,
                }),
            )),
            RpcRequest::FetchRegionRecords {
                identity,
                after_lsn,
                ..
            } => Ok(RpcResponse::RegionRecords(RegionRecordsPage {
                records: vec![CommittedRegionRecord {
                    identity,
                    commit_lsn: after_lsn + 1,
                    request_id: [3; 16],
                    request_digest: [4; 32],
                    command: vec![5, 6],
                }],
                next_lsn: after_lsn + 1,
                has_more: false,
                compacted_lsn: 3,
            })),
            RpcRequest::ReadPage { .. } => Ok(RpcResponse::Page(ReadPageResult::Found {
                page: vec![9; 4096],
                source_lsn: 5,
            })),
            RpcRequest::RegionView { identity } => {
                Ok(RpcResponse::RegionView(Box::new(RegionView {
                    identity,
                    leader_id: 1,
                    term: 2,
                    base_lsn: 3,
                    base_manifest_digest: [6; 32],
                    archived_lsn: 4,
                    commit_lsn: 5,
                    writer_epoch: 1,
                    writer_owner: [0; 32],
                    wal_generation: 2,
                    generation_start_lsn: 3,
                    generation_start_page_count: 1,
                    wal_session_command_bytes: 100,
                    generation_command_bytes: 100,
                    frozen_generation: None,
                    page_size: 4096,
                    logical_page_count: 8,
                    commit_digest: [7; 32],
                    catalog: catalog_state(),
                })))
            }
            RpcRequest::FreezeGeneration {
                expected_writer_epoch: _,
                identity,
                expected_head_lsn,
                expected_head_commit_digest,
                new_generation,
            } => Ok(RpcResponse::GenerationFrozen {
                identity,
                frozen: FrozenGenerationV1 {
                    wal_generation: new_generation.saturating_sub(1),
                    start_lsn: expected_head_lsn.saturating_sub(1),
                    end_lsn: expected_head_lsn,
                    end_commit_digest: expected_head_commit_digest,
                    writer_epoch: 1,
                    page_size: 4096,
                    logical_page_count: 8,
                    command_bytes: 100,
                },
            }),
            RpcRequest::RotateWalSession {
                identity,
                expected_head_lsn,
                ..
            } => Ok(RpcResponse::WalSessionRotated {
                identity,
                session_start_lsn: expected_head_lsn,
            }),
            RpcRequest::DecideCheckpoint {
                identity,
                decision_id,
                ..
            } => Ok(RpcResponse::CheckpointDecided {
                identity,
                decision_id,
            }),
            RpcRequest::ConfirmPublished {
                identity,
                decision_id,
            } => Ok(RpcResponse::CheckpointConfirmed {
                identity,
                decision_id,
            }),
            RpcRequest::Metrics { identity } => Ok(RpcResponse::Metrics(KeeperMetrics {
                identity,
                node_id: 1,
                current_leader: Some(1),
                term: 2,
                last_log_index: Some(8),
                committed_index: Some(8),
                applied_index: Some(8),
                meta_applied_index: Some(2),
                client_writes: 5,
                rpc_requests: 9,
                fetch_rpc_requests: 1,
                page_read_requests: 1,
                metadata_image_bytes: 1024,
                payload_memory_bytes: 200,
                page_index_bytes: 128,
                compacted_lsn: 3,
                retained_records: 2,
                retained_bytes: 200,
                oldest_retained_lsn: Some(4),
                embedded_transport: false,
            })),
            RpcRequest::InitializeBase {
                identity,
                decision_id,
                manifest_digest,
                ..
            } => Ok(RpcResponse::BaseInitialized {
                identity,
                decision_id,
                manifest_digest,
            }),
            RpcRequest::ReadPages { page_nos, .. } => Ok(RpcResponse::Pages(
                page_nos
                    .into_iter()
                    .map(|page_no| ReadPageEntry {
                        page_no,
                        result: ReadPageResult::Found {
                            page: vec![page_no as u8; 4096],
                            source_lsn: 5,
                        },
                    })
                    .collect(),
            )),
        }
    }
}

fn request() -> AppendCommitRequest {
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

fn rpc_identity() -> WalIdentityV1 {
    let mut identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    identity.storage_shard_id = 17;
    identity.placement_epoch = 1;
    identity
}

fn server() -> RpcServer {
    let map = ClusterMap {
        format_version: 1,
        cluster_id: "loopback-test".to_string(),
        meta_revision: 1,
        keepers: vec![KeeperNode {
            node_id: 1,
            endpoint: "tcp://127.0.0.1:1".to_string(),
        }],
        regions: vec![RegionRoute {
            region_id: 17,
            members: vec![1],
            leader_hint: Some(1),
            route_epoch: 1,
        }],
    };
    RpcServer::start(Arc::new(LoopbackHandler { cluster_map: map })).unwrap()
}

#[test]
fn keeper_transport_round_trips_over_tcp() {
    let server = server();
    let transport = TcpKeeperTransport::default();
    let map = transport
        .get_cluster_map(server.endpoint(), "loopback-test")
        .unwrap();
    assert_eq!(map.cluster_id, "loopback-test");

    let request = request();
    let receipt = transport
        .append_commit(server.endpoint(), &request)
        .unwrap();
    assert_eq!(receipt.commit_lsn, request.commit_lsn);
    assert!(matches!(
        transport
            .get_commit_status(server.endpoint(), &request)
            .unwrap(),
        CommitStatus::Committed(status) if status.request_id == request.request_id
    ));
}

#[test]
fn admin_calls_round_trip_over_tcp() {
    let server = server();
    let client = RpcClient::default();
    let identity = rpc_identity();
    assert_eq!(
        client
            .initialize_base(
                server.endpoint(),
                &identity,
                InitializeBaseParams {
                    decision_id: [7; 32],
                    catalog_commit_bytes: vec![1],
                    manifest_digest: [8; 32],
                    page_size: 4096,
                    logical_page_count: 1,
                },
            )
            .unwrap(),
        [8; 32]
    );
    let records = client
        .fetch_region_records_page(server.endpoint(), &identity, 5)
        .unwrap()
        .records;
    assert_eq!(records[0].commit_lsn, 6);
    let pages = client
        .read_pages(server.endpoint(), &identity, vec![1, 2], 3, 5, [0; 32])
        .unwrap();
    assert_eq!(
        pages.iter().map(|page| page.page_no).collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(
        client
            .region_view(server.endpoint(), &identity)
            .unwrap()
            .commit_lsn,
        5
    );
    let frozen = client
        .freeze_generation(server.endpoint(), &identity, 1, 5, [7; 32], 3)
        .unwrap();
    assert_eq!(frozen.wal_generation, 2);
    assert_eq!((frozen.start_lsn, frozen.end_lsn), (4, 5));
    assert_eq!(
        client
            .rotate_wal_session(server.endpoint(), &identity, 1, 5, [7; 32])
            .unwrap(),
        5
    );
    assert_eq!(
        client
            .decide_checkpoint(
                server.endpoint(),
                &identity,
                [6; 32],
                vec![2],
                2,
                5,
                [9; 32],
                [8; 32],
            )
            .unwrap(),
        [6; 32]
    );
    assert_eq!(
        client
            .confirm_published(server.endpoint(), &identity, [6; 32])
            .unwrap(),
        [6; 32]
    );
    assert_eq!(
        client
            .metrics(server.endpoint(), &identity)
            .unwrap()
            .node_id,
        1
    );
}

#[test]
fn oversized_frame_is_rejected_without_allocation() {
    let server = server();
    let address = server.endpoint().strip_prefix("tcp://").unwrap();
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .write_all(&((MAX_RPC_FRAME_BYTES as u32) + 1).to_be_bytes())
        .unwrap();
    let response = read_frame(&mut stream).unwrap();
    let envelope: ResponseEnvelope = decode(&response).unwrap();
    assert!(matches!(envelope.response, Err(RpcError::Protocol(_))));
}

#[test]
fn dropping_server_stops_the_listener() {
    let endpoint = {
        let server = server();
        server.endpoint().to_string()
    };
    assert!(connect(&endpoint, Duration::from_millis(100)).is_err());
}

#[test]
fn cloned_clients_reuse_connections_and_idle_connections_do_not_block_shutdown() {
    let server = server();
    let client = RpcClient::default();
    for _ in 0..20 {
        client
            .clone()
            .call(
                server.endpoint(),
                RpcRequest::GetClusterMap {
                    cluster_id: "loopback-test".into(),
                },
            )
            .unwrap();
    }
    assert_eq!(client.stats().connects, 1);
    assert_eq!(client.stats().reused, 19);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        drop(server);
        tx.send(()).unwrap();
    });
    rx.recv_timeout(Duration::from_secs(2))
        .expect("idle pooled sockets must be interrupted on shutdown");
}

#[test]
fn a_lost_mutation_response_is_not_retried_by_the_connection_pool() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("tcp://{}", listener.local_addr().unwrap());
    let worker = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let _ = read_frame(&mut stream).unwrap();
        write_response(
            &mut stream,
            Err(RpcError::Protocol("seed idle connection".into())),
        )
        .unwrap();
        let request: RequestEnvelope = decode(&read_frame(&mut stream).unwrap()).unwrap();
        assert!(request.request.may_have_mutated_remote_state());
        // Simulate a durable write whose ACK is lost. Dropping also closes the listener.
    });
    let client = RpcClient::default();
    let _ = client.call(
        &endpoint,
        RpcRequest::GetClusterMap {
            cluster_id: "test".into(),
        },
    );
    let result = client.call(
        &endpoint,
        RpcRequest::AppendCommit {
            identity: rpc_identity(),
            request: request(),
        },
    );
    assert!(matches!(result, Err(RpcError::OutcomeUnknown(_))));
    assert_eq!(client.stats().connects, 1);
    worker.join().unwrap();
}

#[test]
fn borrowed_commit_and_status_requests_preserve_wire_encoding() {
    let request = request();
    let identity = request_identity(&request).unwrap();
    for status in [false, true] {
        let owned = if status {
            RpcRequest::GetCommitStatus {
                identity: identity.clone(),
                request: request.clone(),
            }
        } else {
            RpcRequest::AppendCommit {
                identity: identity.clone(),
                request: request.clone(),
            }
        };
        let borrowed = if status {
            RpcRequest::GetCommitStatus {
                identity: identity.clone(),
                request: &request,
            }
        } else {
            RpcRequest::AppendCommit {
                identity: identity.clone(),
                request: &request,
            }
        };
        let expected = encode(&RequestEnvelope {
            version: RPC_PROTOCOL_VERSION,
            request: owned.clone(),
        })
        .unwrap();
        let actual = encode(&RequestEnvelope {
            version: RPC_PROTOCOL_VERSION,
            request: &borrowed,
        })
        .unwrap();
        assert_eq!(expected, actual);
        let decoded: RequestEnvelope = decode(&actual).unwrap();
        assert_eq!(decoded.request, owned);
        assert_eq!(borrowed.may_have_mutated_remote_state(), !status);
    }
}

#[test]
fn routing_reads_only_prefix_but_commit_validation_rejects_corrupt_wal() {
    let mut request = request();
    let identity = request_identity(&request).unwrap();
    *request.command.last_mut().unwrap() ^= 1;
    // Even a caller that recomputes the transport digest cannot bypass WAL validation.
    request.command_digest =
        crate::model::protocol::WalTxnRecordV1::encoded_position(&request.command)
            .unwrap()
            .1;
    request.inspect_command().unwrap();
    assert!(request.validate().is_err());
    assert_eq!(request_identity(&request).unwrap(), identity);
    assert!(request.validated_command().is_err());
    request.region_id += 1;
    assert!(request_identity(&request).is_err());
}

// Deliberately retain the pre-bulk representation as a compatibility oracle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct LegacyAppendCommitRequest {
    region_id: u64,
    placement_epoch: u64,
    writer_epoch: u64,
    previous_lsn: u64,
    commit_lsn: u64,
    request_id: RequestId,
    request_digest: RequestDigest,
    command_digest: RequestDigest,
    command: Vec<u8>,
}

#[test]
fn bulk_commit_payload_preserves_old_rpc_and_application_bytes() {
    for size in [0, 1, 20 * 1024, 143 * 1024, 1024 * 1024] {
        let mut current = request();
        current.command = (0..size).map(|i| i as u8).collect();
        let legacy = LegacyAppendCommitRequest {
            region_id: current.region_id,
            placement_epoch: current.placement_epoch,
            writer_epoch: current.writer_epoch,
            previous_lsn: current.previous_lsn,
            commit_lsn: current.commit_lsn,
            request_id: current.request_id,
            request_digest: current.request_digest,
            command_digest: current.command_digest,
            command: current.command.clone(),
        };
        // The same nested type is embedded in the Raft application command.
        let old_app = bincode::serialize(&legacy).unwrap();
        let new_app = bincode::serialize(&current).unwrap();
        assert_eq!(new_app, old_app);
        assert_eq!(
            bincode::deserialize::<AppendCommitRequest>(&old_app).unwrap(),
            current
        );
        assert_eq!(
            bincode::deserialize::<LegacyAppendCommitRequest>(&new_app).unwrap(),
            legacy
        );
        for status in [false, true] {
            let old = if status {
                RpcRequest::GetCommitStatus {
                    identity: rpc_identity(),
                    request: legacy.clone(),
                }
            } else {
                RpcRequest::AppendCommit {
                    identity: rpc_identity(),
                    request: legacy.clone(),
                }
            };
            let new = if status {
                RpcRequest::GetCommitStatus {
                    identity: rpc_identity(),
                    request: &current,
                }
            } else {
                RpcRequest::AppendCommit {
                    identity: rpc_identity(),
                    request: &current,
                }
            };
            let old_bytes = encode(&RequestEnvelope {
                version: RPC_PROTOCOL_VERSION,
                request: &old,
            })
            .unwrap();
            let new_bytes = encode(&RequestEnvelope {
                version: RPC_PROTOCOL_VERSION,
                request: &new,
            })
            .unwrap();
            assert_eq!(new_bytes, old_bytes);
            let decoded: RequestEnvelope = decode(&old_bytes).unwrap();
            let backwards: RequestEnvelope<RpcRequest<LegacyAppendCommitRequest>> =
                decode(&new_bytes).unwrap();
            assert_eq!(backwards.request, old);
            match decoded.request {
                RpcRequest::AppendCommit { request, .. }
                | RpcRequest::GetCommitStatus { request, .. } => assert_eq!(request, current),
                _ => panic!("unexpected request variant"),
            }
            assert!(decode::<RequestEnvelope>(&old_bytes[..old_bytes.len() - 1]).is_err());
            let mut trailing = old_bytes;
            trailing.push(0);
            assert!(decode::<RequestEnvelope>(&trailing).is_err());
        }
    }
}
