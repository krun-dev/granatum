use super::*;
use crate::keeper::client::{KeeperNode, RegionRoute};

#[derive(Debug)]
struct LoopbackHandler {
    cluster_map: ClusterMap,
}

impl RpcHandler for LoopbackHandler {
    fn handle(&self, request: RpcRequest) -> Result<RpcResponse, RpcError> {
        match request {
            RpcRequest::Hello { .. } | RpcRequest::Authenticate { .. } => {
                Err(RpcError::Rejected("unexpected authentication".into()))
            }
            RpcRequest::RetainView { .. }
            | RpcRequest::WriterSession { .. }
            | RpcRequest::RenewWriterSessions { .. } => Err(RpcError::Protocol(
                "mock does not grant writer leases".into(),
            )),
            RpcRequest::RaftPeer { .. }
            | RpcRequest::RaftAdmin { .. }
            | RpcRequest::Diagnostic { .. } => Err(RpcError::Protocol(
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
                    region_seq: 1,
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
                    region_seq: 1,
                    region_id: request.region_id,
                    commit_lsn: request.commit_lsn,
                    request_id: request.request_id,
                    request_digest: request.request_digest,
                    leader_id: 1,
                    term: 2,
                }),
            )),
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
                    page_size: 4096,
                    logical_page_count: 8,
                    commit_digest: [7; 32],
                })))
            }
            RpcRequest::RotateWalSession {
                identity,
                expected_head_lsn,
                ..
            } => Ok(RpcResponse::WalSessionRotated {
                identity,
                session_start_lsn: expected_head_lsn,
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
                page_read_requests: 1,
                metadata_image_bytes: 1024,
                payload_memory_bytes: 200,
                page_index_bytes: 128,
                compacted_lsn: 3,
                retained_records: 2,
                retained_bytes: 200,
                oldest_retained_lsn: Some(4),
            })),
            RpcRequest::InitializeBase { identity } => Ok(RpcResponse::BaseInitialized {
                manifest_digest: crate::model::sqlite_image::empty_base_digest(&identity),
                identity,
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
    let command = record.clone().encode().unwrap();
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
            .initialize_base(server.endpoint(), &identity)
            .unwrap(),
        crate::model::sqlite_image::empty_base_digest(&identity)
    );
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
    assert_eq!(
        client
            .rotate_wal_session(server.endpoint(), &identity, 1, 5, [7; 32])
            .unwrap(),
        5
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
    for mutation in [
        RpcRequest::AppendCommit {
            identity: rpc_identity(),
            request: request(),
        },
        RpcRequest::Diagnostic {
            cluster_id: "test".into(),
            group: crate::keeper::node::RaftGroup::Meta,
            operation: "archive".into(),
        },
        RpcRequest::Diagnostic {
            cluster_id: "test".into(),
            group: crate::keeper::node::RaftGroup::Meta,
            operation: "unknown-future-mutation".into(),
        },
    ] {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("tcp://{}", listener.local_addr().unwrap());
        let worker = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = read_frame(&mut stream).unwrap();
            let response = encode_response_framed(
                RPC_PROTOCOL_VERSION,
                Err(RpcError::Protocol("seed idle connection".into())),
            )
            .unwrap();
            stream.write_all(&response).unwrap();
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
        let result = client.call(&endpoint, mutation);
        assert!(matches!(result, Err(RpcError::OutcomeUnknown(_))));
        assert_eq!(client.stats().connects, 1);
        worker.join().unwrap();
    }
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
    assert!(crate::model::protocol::WalTxnRecordV1::encoded_position(&request.command).is_err());
    assert!(request.inspect_command().is_err());
    assert!(request.validate().is_err());
    assert_eq!(request_identity(&request).unwrap(), identity);
    assert!(request.validated_command().is_err());
    request.region_id += 1;
    assert!(request_identity(&request).is_err());
}

#[test]
fn borrowed_commit_payload_roundtrips_and_rejects_truncated_envelopes() {
    for size in [0, 1, 20 * 1024, 143 * 1024, 1024 * 1024] {
        let mut current = request();
        current.command = (0..size).map(|i| i as u8).collect();
        let application = bincode::serialize(&current).unwrap();
        assert_eq!(
            bincode::deserialize::<AppendCommitRequest>(&application).unwrap(),
            current
        );
        for status in [false, true] {
            let borrowed = if status {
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
            let bytes = encode(&RequestEnvelope {
                version: RPC_PROTOCOL_VERSION,
                request: borrowed,
            })
            .unwrap();
            let decoded: RequestEnvelope = decode(&bytes).unwrap();
            match decoded.request {
                RpcRequest::AppendCommit { request, .. }
                | RpcRequest::GetCommitStatus { request, .. } => assert_eq!(request, current),
                _ => panic!("unexpected request variant"),
            }
            assert!(decode::<RequestEnvelope>(&bytes[..bytes.len() - 1]).is_err());
            let mut trailing = bytes;
            trailing.push(0);
            assert!(decode::<RequestEnvelope>(&trailing).is_err());
        }
    }
}

#[test]
fn auth_scope_authorization_matrix() {
    use crate::keeper::node::{RaftAdminAction, RaftGroup};
    use auth::{authorize, RpcAuthScope};
    let mut a = rpc_identity();
    a.tenant_id = "a".into();
    let mut b = a.clone();
    b.tenant_id = "b".into();
    let data = |identity: WalIdentityV1| -> Vec<RpcRequest> {
        vec![
            RpcRequest::AppendCommit {
                identity: identity.clone(),
                request: request(),
            },
            RpcRequest::GetCommitStatus {
                identity: identity.clone(),
                request: request(),
            },
            RpcRequest::ReadPages {
                identity: identity.clone(),
                retention_token: [0; 32],
                page_nos: vec![1],
                base_lsn: 0,
                at_lsn: 0,
            },
            RpcRequest::RegionView {
                identity: identity.clone(),
            },
            RpcRequest::WriterSession {
                identity: identity.clone(),
                owner: [0; 32],
                release: false,
                expected_epoch: None,
            },
            RpcRequest::RetainView {
                identity: identity.clone(),
                token: [0; 32],
                owner: [0; 32],
                floor: None,
            },
            RpcRequest::RotateWalSession {
                identity: identity.clone(),
                expected_writer_epoch: 0,
                expected_head_lsn: 0,
                expected_head_commit_digest: [0; 32],
            },
            RpcRequest::Metrics {
                identity: identity.clone(),
            },
            RpcRequest::InitializeBase {
                identity: identity.clone(),
            },
            RpcRequest::CheckRequest {
                identity: identity.clone(),
                token: crate::model::request::RequestToken {
                    id: [0; 16],
                    digest: [0; 32],
                },
            },
            RpcRequest::CompleteRequest {
                identity: identity.clone(),
                token: crate::model::request::RequestToken {
                    id: [0; 16],
                    digest: [0; 32],
                },
                error: None,
            },
            RpcRequest::ExpireRequests { identity },
        ]
    };
    let tenant = RpcAuthScope::Tenant("a".into());
    for req in data(a.clone()) {
        assert!(authorize(&tenant, &req).is_ok());
        assert!(authorize(&RpcAuthScope::Cluster, &req).is_ok());
    }
    for req in data(b.clone()) {
        assert!(authorize(&tenant, &req).is_err());
        assert!(authorize(&RpcAuthScope::Cluster, &req).is_ok());
    }
    let renewal = |identity| WriterRenewal {
        identity,
        owner: [0; 32],
        epoch: 1,
    };
    let requests: Vec<RpcRequest> = vec![
        RpcRequest::RaftPeer {
            cluster_id: "c".into(),
            target: 1,
            group: RaftGroup::Meta,
            payload: vec![],
        },
        RpcRequest::RaftAdmin {
            cluster_id: "c".into(),
            group: RaftGroup::Meta,
            action: RaftAdminAction::Status,
        },
        RpcRequest::Diagnostic {
            cluster_id: "c".into(),
            group: RaftGroup::Meta,
            operation: "stats".into(),
        },
        RpcRequest::RenewWriterSessions {
            region_id: 1,
            incarnation: 1,
            sessions: vec![renewal(a.clone()), renewal(b)],
        },
    ];
    for req in requests {
        assert!(authorize(&tenant, &req).is_err());
        assert!(authorize(&RpcAuthScope::Cluster, &req).is_ok());
    }
    assert!(authorize(
        &tenant,
        &RpcRequest::<AppendCommitRequest>::GetClusterMap {
            cluster_id: "c".into()
        }
    )
    .is_ok());
    assert!(authorize(
        &tenant,
        &RpcRequest::<AppendCommitRequest>::RenewWriterSessions {
            region_id: 1,
            incarnation: 1,
            sessions: vec![renewal(a)]
        }
    )
    .is_ok());
}

#[test]
fn authenticated_tcp_reuses_connection_and_enforces_tenant() {
    use auth::{RpcAuthKeys, RpcAuthScope};
    let keys = Arc::new(RpcAuthKeys::parse("k:secret").unwrap().unwrap());
    let map = ClusterMap {
        format_version: 1,
        cluster_id: "c".into(),
        meta_revision: 1,
        keepers: vec![],
        regions: vec![],
    };
    let server = RpcServer::start_with_auth(
        Arc::new(LoopbackHandler { cluster_map: map }),
        Some(keys.clone()),
    )
    .unwrap();
    let mut a = rpc_identity();
    a.tenant_id = "a".into();
    let plain = RpcClient {
        auth_token: None,
        ..RpcClient::default()
    };
    assert!(
        matches!(plain.call(server.endpoint(), RpcRequest::RegionView { identity: a.clone() }), Err(RpcError::Rejected(ref s)) if s == "RPC authentication required")
    );
    let client = RpcClient::default()
        .with_auth_token(keys.mint(RpcAuthScope::Tenant("a".into()), None).unwrap());
    for _ in 0..2 {
        assert!(client
            .call(
                server.endpoint(),
                RpcRequest::RegionView {
                    identity: a.clone()
                }
            )
            .is_ok());
    }
    assert_eq!(client.stats().connects, 1);
    assert_eq!(client.stats().reused, 1);
    a.tenant_id = "b".into();
    assert!(
        matches!(client.call(server.endpoint(), RpcRequest::RegionView { identity: a }), Err(RpcError::Rejected(ref s)) if s == "RPC authorization denied")
    );
}

#[test]
fn version_negotiation_matrix() {
    for (client_min, client_max, server_min, server_max, expected) in [
        (1, 1, 1, 1, 1),
        (1, 1, 1, 2, 1),
        (1, 2, 1, 1, 1),
        (1, 2, 1, 2, 2),
    ] {
        assert_eq!(
            negotiate_version(client_min, client_max, server_min, server_max),
            Ok(expected)
        );
    }
    for (a, b, c, d) in [(3, 4, 1, 2), (2, 1, 1, 2), (1, 2, 2, 1)] {
        assert!(matches!(
            negotiate_version(a, b, c, d),
            Err(RpcError::Protocol(_))
        ));
    }
}

#[test]
fn rolling_upgrade_versions_reuse_tcp_connection() {
    for (client_max, server_max, expected) in [(2, 1, 1), (1, 2, 1), (2, 2, 2)] {
        let map = ClusterMap {
            format_version: 1,
            cluster_id: "c".into(),
            meta_revision: 1,
            keepers: vec![],
            regions: vec![],
        };
        let server = RpcServer::start_with_versions(
            Arc::new(LoopbackHandler { cluster_map: map }),
            1,
            server_max,
        )
        .unwrap();
        let mut client = RpcClient::default().with_version_range(1, client_max);
        client.auth_token = None;
        for _ in 0..2 {
            assert!(matches!(
                client.call(
                    server.endpoint(),
                    RpcRequest::GetClusterMap {
                        cluster_id: "c".into()
                    }
                ),
                Ok(RpcResponse::ClusterMap(_))
            ));
        }
        assert_eq!(client.stats().connects, 1);
        assert_eq!(client.stats().reused, 1);
        let (_, _, version) = client.pool.take(server.endpoint()).unwrap();
        assert_eq!(version, expected);
    }
}
