use super::*;
use openraft::network::RaftNetworkV2;
use openraft::vote::RaftLeaderId;

#[test]
fn oversized_catchup_batch_is_rejected_before_network_io() {
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let rpc = crate::keeper::rpc::RpcClient::new(Duration::from_millis(1));
        let mut factory = PeerNetworkFactory::new("batch-budget", RaftGroup::Meta, rpc.clone());
        let mut peer = factory
            .new_client(2, &BasicNode::new("tcp://127.0.0.1:1"))
            .await;
        let entries = (1..=2)
            .map(|index| openraft::Entry {
                log_id: openraft::LogId::new(
                    crate::keeper::log::CommittedLeaderId::new(1, 1),
                    index,
                ),
                payload: openraft::EntryPayload::Normal(
                    vec![0; crate::model::protocol::MAX_RECORD_BYTES / 2 + 1024 * 1024].into(),
                ),
            })
            .collect();
        let result = peer
            .append_entries(
                AppendEntriesRequest {
                    vote: crate::keeper::log::Vote::new_committed(1, 1),
                    prev_log_id: None,
                    leader_commit: None,
                    entries,
                },
                RPCOption::new(Duration::from_millis(300)),
            )
            .await;
        assert!(
            matches!(result, Err(RaftRpcError::Unreachable(_))),
            "{result:?}"
        );
        assert_eq!(
            rpc.stats().calls,
            0,
            "a rejected batch must not send a heartbeat or payload"
        );
    });
}

#[test]
fn stale_vote_on_intermediate_snapshot_chunk_keeps_transfer_open() {
    use crate::keeper::log::Vote;
    use crate::keeper::rpc::RpcHandler;
    use openraft_legacy::network_v1::SnapshotMeta;

    #[derive(Debug)]
    struct Follower;
    impl RpcHandler for Follower {
        fn handle(&self, request: RpcRequest) -> Result<RpcResponse, RpcError> {
            let RpcRequest::RaftPeer { payload, .. } = request else {
                panic!("unexpected Keeper request");
            };
            let PeerRequest::Snapshot(chunk) = decode(&payload).unwrap() else {
                panic!("unexpected Raft request");
            };
            let vote = match chunk.offset {
                0 | 1 => Vote::new_committed(1, 2),
                _ => Vote::new_committed(3, 2),
            };
            let response: Result<
                InstallSnapshotResponse<RaftTypeConfig>,
                RaftError<RaftTypeConfig, InstallSnapshotError>,
            > = Ok(InstallSnapshotResponse { vote });
            Ok(RpcResponse::RaftPeer(encode(&response).unwrap()))
        }
    }

    let server = RpcServer::start(Arc::new(Follower)).unwrap();
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let mut factory =
            PeerNetworkFactory::new("snapshot-vote", RaftGroup::Meta, Default::default());
        let mut peer = factory
            .new_client(2, &BasicNode::new(server.endpoint()))
            .await
            .legacy
            .into_inner();
        let vote = Vote::new_committed(2, 1);
        let meta = SnapshotMeta {
            last_log_id: None,
            last_membership: Default::default(),
            snapshot_id: "test-transfer".into(),
        };
        for (offset, done, expected) in [
            (0, false, vote),
            (1, true, Vote::new_committed(1, 2)),
            (2, false, Vote::new_committed(3, 2)),
        ] {
            let response = peer
                .install_snapshot(
                    InstallSnapshotRequest {
                        vote,
                        meta: meta.clone(),
                        offset,
                        data: vec![0],
                        done,
                    },
                    RPCOption::new(Duration::from_secs(1)),
                )
                .await
                .unwrap();
            assert_eq!(response.vote, expected);
        }
    });
}

#[test]
fn streaming_sends_next_batch_before_the_first_acknowledgement() {
    pipeline_roundtrip(true);
}

#[test]
fn streaming_reports_eof_with_an_unacknowledged_batch() {
    pipeline_roundtrip(false);
}

fn pipeline_roundtrip(send_last_reply: bool) {
    use crate::keeper::log::{CommittedLeaderId, LogId, Vote};
    use crate::keeper::rpc::{append_stream as wire, IncomingAppendStream};
    use futures_util::StreamExt;
    use openraft::raft::StreamAppendResult;

    #[derive(Debug)]
    struct Follower {
        runtime: Handle,
        send_last_reply: bool,
    }
    impl RpcHandler for Follower {
        fn handle(&self, _: RpcRequest) -> Result<RpcResponse, RpcError> {
            Err(RpcError::Protocol("expected a dedicated stream".into()))
        }

        fn handle_append_stream(
            &self,
            socket: IncomingAppendStream,
            _: &str,
            _: NodeId,
            _: RaftGroup,
        ) {
            self.runtime.block_on(async {
                let mut socket = socket.accept().unwrap();
                let mut acknowledgements = Vec::new();
                for expected in [1, 2] {
                    let length = wire::read_request_length(&mut socket).await.unwrap();
                    let bytes = wire::read_body(&mut socket, length).await.unwrap();
                    let request: AppendEntriesRequest<RaftTypeConfig> = decode(&bytes).unwrap();
                    let last = request.last_log_id().unwrap();
                    assert_eq!(last.index, expected);
                    acknowledgements.push(last);
                }
                let replies = if self.send_last_reply { 2 } else { 1 };
                for log_id in acknowledgements.into_iter().take(replies) {
                    let reply: Result<
                        StreamAppendResult<RaftTypeConfig>,
                        openraft::errors::Fatal<RaftTypeConfig>,
                    > = Ok(Ok(Some(log_id)));
                    wire::write(&mut socket, &encode(&reply).unwrap())
                        .await
                        .unwrap();
                }
            });
        }
    }

    let runtime = Builder::new_multi_thread()
        .enable_all()
        .worker_threads(2)
        .build()
        .unwrap();
    let server = RpcServer::start(Arc::new(Follower {
        runtime: runtime.handle().clone(),
        send_last_reply,
    }))
    .unwrap();
    runtime.block_on(async {
        let mut factory =
            PeerNetworkFactory::new("append-pipeline", RaftGroup::Meta, Default::default());
        factory.stream_append = true;
        let mut peer = factory
            .new_client(2, &BasicNode::new(server.endpoint()))
            .await;
        let log_id = |index| LogId::new(CommittedLeaderId::new(1, 1), index);
        let requests = futures_util::stream::iter([1, 2].map(|index| AppendEntriesRequest {
            vote: Vote::new_committed(1, 1),
            prev_log_id: (index == 2).then(|| log_id(1)),
            leader_commit: None,
            entries: vec![openraft::Entry {
                log_id: log_id(index),
                payload: openraft::EntryPayload::Blank,
            }],
        }));
        let mut replies = peer
            .stream_append(requests, RPCOption::new(Duration::from_secs(1)))
            .await
            .unwrap();
        assert_eq!(
            replies.next().await.unwrap().unwrap().unwrap(),
            Some(log_id(1))
        );
        let second = replies.next().await.unwrap();
        if send_last_reply {
            assert_eq!(second.unwrap().unwrap(), Some(log_id(2)));
        } else {
            assert!(matches!(second, Err(RaftRpcError::Unreachable(_))));
        }
        assert!(replies.next().await.is_none());
    });
}

#[test]
fn streaming_falls_back_when_the_peer_rejects_the_handshake() {
    use crate::keeper::log::{CommittedLeaderId, LogId, Vote};
    use futures_util::StreamExt;

    #[derive(Debug)]
    struct UnaryFollower;
    impl RpcHandler for UnaryFollower {
        fn handle(&self, request: RpcRequest) -> Result<RpcResponse, RpcError> {
            let RpcRequest::RaftPeer { payload, .. } = request else {
                panic!("expected unary Raft RPC after stream refusal");
            };
            let PeerRequest::Append(request) = decode(&payload).unwrap() else {
                panic!("expected unary AppendEntries");
            };
            assert_eq!(request.last_log_id().unwrap().index, 1);
            let reply: Result<AppendEntriesResponse<RaftTypeConfig>, RaftError<RaftTypeConfig>> =
                Ok(AppendEntriesResponse::Success);
            Ok(RpcResponse::RaftPeer(encode(&reply).unwrap()))
        }
    }

    let server = RpcServer::start(Arc::new(UnaryFollower)).unwrap();
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let mut factory =
            PeerNetworkFactory::new("unary-fallback", RaftGroup::Meta, Default::default());
        factory.stream_append = true;
        let mut peer = factory
            .new_client(2, &BasicNode::new(server.endpoint()))
            .await;
        let log_id = LogId::new(CommittedLeaderId::new(1, 1), 1);
        let request = AppendEntriesRequest {
            vote: Vote::new_committed(1, 1),
            prev_log_id: None,
            leader_commit: None,
            entries: vec![openraft::Entry {
                log_id,
                payload: openraft::EntryPayload::Blank,
            }],
        };
        let mut replies = peer
            .stream_append(
                futures_util::stream::iter([request]),
                RPCOption::new(Duration::from_secs(1)),
            )
            .await
            .unwrap();
        assert_eq!(
            replies.next().await.unwrap().unwrap().unwrap(),
            Some(log_id)
        );
        assert!(replies.next().await.is_none());
    });
}
