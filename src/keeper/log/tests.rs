use super::*;
use openraft::EntryPayload;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_PATH: AtomicU64 = AtomicU64::new(1);

fn test_path(label: &str) -> std::path::PathBuf {
    let sequence = NEXT_PATH.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "granatum-raft-log-store-{label}-{}-{sequence}.redb",
        std::process::id()
    ))
}

fn log_id(index: u64) -> LogId {
    LogId::new(CommittedLeaderId::new(3, 1), index)
}

fn entry(index: u64) -> Entry {
    Entry {
        log_id: log_id(index),
        payload: EntryPayload::Normal(vec![index as u8].into()),
    }
}

#[cfg(unix)]
#[test]
fn raft_store_rejects_file_and_parent_symlinks() {
    use std::os::unix::fs::symlink;

    let target = test_path("symlink-target");
    std::fs::write(&target, b"sentinel").unwrap();
    let file_link = test_path("symlink-file");
    symlink(&target, &file_link).unwrap();
    assert!(FileLogStore::open(&file_link).is_err());
    assert_eq!(std::fs::read(&target).unwrap(), b"sentinel");

    let parent_target = std::env::temp_dir().join(format!(
        "granatum-raft-parent-target-{}-{}",
        std::process::id(),
        NEXT_PATH.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&parent_target).unwrap();
    let parent_link = std::env::temp_dir().join(format!(
        "granatum-raft-parent-link-{}-{}",
        std::process::id(),
        NEXT_PATH.fetch_add(1, Ordering::Relaxed)
    ));
    symlink(&parent_target, &parent_link).unwrap();
    assert!(FileLogStore::open(parent_link.join("state.checkpoint")).is_err());
    assert!(!parent_target.join("state.checkpoint").exists());

    std::fs::remove_file(file_link).unwrap();
    std::fs::remove_file(target).unwrap();
    std::fs::remove_file(parent_link).unwrap();
    std::fs::remove_dir(parent_target).unwrap();
}

#[test]
fn vote_is_durable_across_reopen() {
    let path = test_path("vote");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let vote = Vote::new_committed(7, 1);

    {
        let mut store = FileLogStore::open(&path).unwrap();
        runtime.block_on(store.save_vote(&vote)).unwrap();
    }
    {
        let mut reopened = FileLogStore::open(&path).unwrap();
        assert_eq!(runtime.block_on(reopened.read_vote()).unwrap(), Some(vote));
    }

    let _ = std::fs::remove_file(path);
}

#[test]
fn logs_truncate_and_purge_are_durable_without_a_separate_commit_marker() {
    let path = test_path("logs");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    {
        let mut store = FileLogStore::open(&path).unwrap();
        store
            .append_transaction(&[entry(1), entry(2), entry(3)])
            .unwrap();
        runtime
            .block_on(store.save_committed(Some(log_id(2))))
            .unwrap();
        runtime
            .block_on(store.truncate_after(Some(log_id(2))))
            .unwrap();
    }
    {
        let mut reopened = FileLogStore::open(&path).unwrap();
        assert_eq!(runtime.block_on(reopened.read_committed()).unwrap(), None);
        assert_eq!(
            runtime.block_on(reopened.try_get_log_entries(0..)).unwrap(),
            vec![entry(1), entry(2)]
        );
        runtime.block_on(reopened.purge(log_id(1))).unwrap();
    }
    {
        let mut reopened = FileLogStore::open(&path).unwrap();
        assert_eq!(
            runtime.block_on(reopened.get_log_state()).unwrap(),
            LogState {
                last_purged_log_id: Some(log_id(1)),
                last_log_id: Some(log_id(2)),
            }
        );
        assert_eq!(
            runtime.block_on(reopened.try_get_log_entries(0..)).unwrap(),
            vec![entry(2)]
        );
    }

    let _ = std::fs::remove_file(path);
}

#[test]
fn openraft_storage_contract_suite() {
    use crate::keeper::state::{GroupState, PersistentStateMachine};
    struct Guard(std::path::PathBuf);
    impl Drop for Guard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    struct Builder;
    impl
        openraft::testing::log::StoreBuilder<
            RaftTypeConfig,
            FileLogStore,
            PersistentStateMachine,
            Guard,
        > for Builder
    {
        async fn build(
            &self,
        ) -> Result<
            (Guard, FileLogStore, PersistentStateMachine),
            openraft::StorageError<RaftTypeConfig>,
        > {
            let root = test_path("contract-suite");
            std::fs::create_dir(&root).unwrap();
            let store = FileLogStore::open(root.join("state.redb")).unwrap();
            let state =
                PersistentStateMachine::create(store.database(), 1, GroupState::meta()).unwrap();
            Ok((Guard(root), store, state))
        }
    }
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(openraft::testing::log::Suite::<
            RaftTypeConfig,
            FileLogStore,
            PersistentStateMachine,
            Builder,
            Guard,
        >::test_all(Builder))
        .unwrap();
}

#[test]
fn pending_entries_are_readable_but_apply_waits_for_local_flush() {
    let root = test_path("apply-durability");
    std::fs::create_dir(&root).unwrap();
    let mut store = FileLogStore::open(root.join("state.redb")).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let slot = store.write_slot.clone().acquire_owned().await.unwrap();
        let pending = store
            .log
            .lock()
            .unwrap()
            .prepare_entries(vec![entry(1)])
            .unwrap();

        let mut reader = store.get_log_reader().await;
        assert_eq!(
            reader.try_get_log_entries(1..=1).await.unwrap(),
            vec![entry(1)]
        );
        {
            let commit = store.save_committed(Some(log_id(1)));
            tokio::pin!(commit);
            assert!(futures_util::poll!(&mut commit).is_pending());
            let outcome = pending.sync().unwrap();
            reader.log.lock().unwrap().finish_append(outcome);
            drop(slot);
            commit.await.unwrap();
        }

        let failed = store
            .log
            .lock()
            .unwrap()
            .prepare_entries(vec![entry(2)])
            .unwrap();
        drop(failed);
        assert!(store.save_committed(Some(log_id(2))).await.is_err());
    });
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}
