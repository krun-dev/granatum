use super::*;
use crate::keeper::rpc::WriterRenewal;

#[test]
fn renewals_progress_on_other_streams_while_a_release_fences_the_old_epoch() {
    let root = test_root();
    let first = identity();
    let second = WalIdentityV1 {
        db_id: "second".into(),
        ..first.clone()
    };
    let (meta_path, _) = prepare_keeper_paths(&root, first.storage_shard_id).unwrap();
    let meta_log = FileLogStore::open(&meta_path).unwrap();
    let meta =
        PersistentStateMachine::create(meta_log.database(), NODE_ID, GroupState::meta()).unwrap();
    let node = EmbeddedNode {
        root: &root,
        cluster_id: "lease-test",
        endpoint: "tcp://127.0.0.1:1",
    };

    // Poll on one thread so the release can be suspended at its first quorum
    // read while subsequent requests run to completion on the same Region.
    Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let region = open_region(node, &first, false, None, meta).await.unwrap();
            tokio::time::timeout(Duration::from_secs(5), async {
                let owner = [1; 32];
                let mut batch = Vec::new();
                for identity in [&first, &second] {
                    region
                        .dispatch(RpcRequest::InitializeBase {
                            identity: identity.clone(),
                        })
                        .await
                        .unwrap();
                    let RpcResponse::WriterSession { epoch, .. } = region
                        .writer_session(identity.clone(), owner, false, None)
                        .await
                        .unwrap()
                    else {
                        panic!("expected writer grant")
                    };
                    batch.push(WriterRenewal {
                        identity: identity.clone(),
                        owner,
                        epoch,
                    });
                }
                let old_epoch = batch[0].epoch;
                let renew = || {
                    region.renew_writer_sessions(
                        first.storage_shard_id,
                        first.shard_incarnation,
                        batch.clone(),
                    )
                };
                let release = region.writer_session(first.clone(), owner, true, Some(old_epoch));
                let stale = region.writer_session(first.clone(), owner, false, Some(old_epoch));
                tokio::pin!(release, stale);
                assert!(futures_util::poll!(&mut release).is_pending());
                assert!(futures_util::poll!(&mut stale).is_pending());

                let RpcResponse::WriterSessionsRenewed(results) = renew().await.unwrap() else {
                    panic!("expected renewal results")
                };
                assert!(
                    matches!(results.as_slice(), [Err(RpcError::Unavailable(_)), Ok(())]),
                    "{results:?}"
                );

                let RpcResponse::WriterSession { epoch, .. } = release.await.unwrap() else {
                    panic!("expected writer release")
                };
                assert!(epoch > old_epoch);
                let fenced = RpcError::Fenced {
                    current_writer_epoch: epoch,
                };
                assert_eq!(stale.await.unwrap_err(), fenced);
                let RpcResponse::WriterSessionsRenewed(results) = renew().await.unwrap() else {
                    panic!("expected renewal results")
                };
                assert_eq!(results, vec![Err(fenced), Ok(())]);
            })
            .await
            .expect("renewal or same-stream writer was blocked");
            region.region_raft.shutdown().await.unwrap();
        });
    drop(meta_log);
    fs::remove_dir_all(root).unwrap();
}
