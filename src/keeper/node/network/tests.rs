use super::*;

#[test]
fn oversized_catchup_batch_splits_before_serialization_or_network_io() {
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let rpc = crate::keeper::rpc::RpcClient::new(Duration::from_millis(1));
        let mut factory = PeerNetworkFactory::new("batch-budget", RaftGroup::Meta, rpc.clone());
        let mut peer = factory
            .new_client(2, &BasicNode::new("tcp://127.0.0.1:1"))
            .await;
        let entries = (1..=2)
            .map(|index| openraft::Entry {
                log_id: openraft::LogId::new(openraft::CommittedLeaderId::new(1, 1), index),
                payload: openraft::EntryPayload::Normal(vec![
                    0;
                    crate::model::protocol::MAX_RECORD_BYTES
                        / 2
                        + 1024 * 1024
                ]),
            })
            .collect();
        let result = peer
            .append_entries(
                AppendEntriesRequest {
                    vote: openraft::Vote::new_committed(1, 1),
                    prev_log_id: None,
                    leader_commit: None,
                    entries,
                },
                RPCOption::new(Duration::from_millis(300)),
            )
            .await;
        assert!(
            matches!(result, Err(RaftRpcError::PayloadTooLarge(_))),
            "{result:?}"
        );
        assert_eq!(
            rpc.stats().calls,
            0,
            "a batch split must precede any heartbeat or payload transfer"
        );
    });
}
