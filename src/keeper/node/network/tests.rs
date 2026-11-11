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
