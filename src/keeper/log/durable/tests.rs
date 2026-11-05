use super::*;
use openraft::{CommittedLeaderId, EntryPayload};
use std::sync::atomic::{AtomicU64, Ordering};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Root(PathBuf);
impl Root {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "granatum-append-log-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&p).unwrap();
        Self(p)
    }
    fn path(&self) -> PathBuf {
        self.0.join("store.raft")
    }
}
impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn entry(index: u64) -> Entry<RaftTypeConfig> {
    Entry {
        log_id: LogId::new(CommittedLeaderId::new(3, 1), index),
        payload: EntryPayload::Normal(vec![index as u8; 1024].into()),
    }
}

#[test]
fn interrupted_initial_header_can_be_completed_only_before_metadata_exists() {
    for length in 0..MAGIC.len() {
        let root = Root::new();
        std::fs::write(root.path(), &MAGIC[..length]).unwrap();
        assert!(DurableLog::open(root.path(), true).is_err());
        let mut log = DurableLog::open(root.path(), false).unwrap();
        assert!(log.read(..).unwrap().is_empty());
        assert_eq!(std::fs::read(root.path()).unwrap(), MAGIC);
    }
    let root = Root::new();
    std::fs::write(root.path(), b"wrong").unwrap();
    assert!(DurableLog::open(root.path(), false).is_err());
}

#[test]
fn incomplete_unacknowledged_frames_are_discarded_without_losing_the_durable_prefix() {
    let root = Root::new();
    let mut log = DurableLog::open(root.path(), false).unwrap();
    log.append_entries(&[entry(1)]).unwrap();
    let valid_end = log.file.metadata().unwrap().len();
    let next = root.0.join("frame");
    let mut frame = File::create(&next).unwrap();
    DurableLog::write_frame(&mut frame, &Mutation::Entry(entry(2))).unwrap();
    let bytes = std::fs::read(next).unwrap();
    drop(log);
    for cut in [1, 7, 15, 47, 48, 49, bytes.len() - 1] {
        let mut file = OpenOptions::new().append(true).open(root.path()).unwrap();
        file.write_all(&bytes[..cut]).unwrap();
        drop(file);
        let mut reopened = DurableLog::open(root.path(), true).unwrap();
        assert_eq!(reopened.read(..).unwrap(), vec![entry(1)]);
        assert_eq!(reopened.file.metadata().unwrap().len(), valid_end);
    }
    let mut torn = bytes.clone();
    *torn.last_mut().unwrap() ^= 1;
    let mut file = OpenOptions::new().append(true).open(root.path()).unwrap();
    file.write_all(&torn).unwrap();
    drop(file);
    let mut reopened = DurableLog::open(root.path(), true).unwrap();
    assert_eq!(reopened.read(..).unwrap(), vec![entry(1)]);
    reopened.append_entries(&[entry(2)]).unwrap();
    drop(reopened);
    assert_eq!(
        DurableLog::open(root.path(), true)
            .unwrap()
            .read(..)
            .unwrap(),
        vec![entry(1), entry(2)]
    );
}
#[test]
fn truncation_and_replacement_do_not_resurrect_the_old_suffix() {
    let root = Root::new();
    let mut log = DurableLog::open(root.path(), false).unwrap();
    log.append_entries(&[entry(1), entry(2), entry(3)]).unwrap();
    log.truncate(entry(2).log_id).unwrap();
    let replacement = Entry {
        log_id: LogId::new(CommittedLeaderId::new(4, 2), 2),
        payload: EntryPayload::Normal(vec![99].into()),
    };
    log.append_entries(std::slice::from_ref(&replacement))
        .unwrap();
    drop(log);
    let mut log = DurableLog::open(root.path(), true).unwrap();
    assert_eq!(log.read(..).unwrap(), vec![entry(1), replacement.clone()]);
    log.purge(entry(1).log_id).unwrap();
    drop(log);
    let mut log = DurableLog::open(root.path(), true).unwrap();
    assert_eq!(log.read(..).unwrap(), vec![replacement]);
    assert_eq!(log.state().last_purged_log_id, Some(entry(1).log_id));
}
#[test]
fn purge_rewrites_a_bounded_log_and_preserves_vote_and_tail() {
    let root = Root::new();
    let mut log = DurableLog::open(root.path(), false).unwrap();
    let vote = Vote::new_committed(7, 2);
    log.save_vote(vote).unwrap();
    let entries = (1..=40)
        .map(|i| Entry {
            payload: EntryPayload::Normal(vec![0x42; 64 * 1024].into()),
            ..entry(i)
        })
        .collect::<Vec<_>>();
    log.append_entries(&entries).unwrap();
    log.purge(entry(38).log_id).unwrap();
    assert!(log.file.metadata().unwrap().len() < 256 * 1024);
    drop(log);
    // A leftover replacement is never authoritative before its atomic rename.
    std::fs::write(
        root.path().with_extension("raft.next"),
        b"incomplete replacement",
    )
    .unwrap();
    let mut log = DurableLog::open(root.path(), true).unwrap();
    assert_eq!(log.vote(), Some(vote));
    assert_eq!(log.state().last_purged_log_id, Some(entry(38).log_id));
    assert_eq!(log.read(..).unwrap(), entries[38..]);
    log.append_entries(&[entry(41)]).unwrap();
    drop(log);
    assert_eq!(
        DurableLog::open(root.path(), true)
            .unwrap()
            .read(41..)
            .unwrap(),
        vec![entry(41)]
    );
}
#[test]
fn missing_or_duplicate_owned_logs_fail_closed() {
    let root = Root::new();
    assert!(DurableLog::open(root.path(), true).is_err());
    let mut log = DurableLog::open(root.path(), false).unwrap();
    assert!(DurableLog::open(root.path(), true).is_err());
    log.append_entries(&[entry(1)]).unwrap();
    drop(log);
    assert!(DurableLog::open(root.path(), false).is_err());
}

// Spawn the actual test executable so simulated crashes run no destructors and
// never change process-global failpoint settings in the parallel test runner.
#[cfg(feature = "test-failpoints")]
#[test]
fn durable_log_crash_child() {
    let Ok(path) = std::env::var("GRANATUM_LOG_CRASH_TEST_PATH") else {
        return;
    };
    let mut log = DurableLog::open(PathBuf::from(path), true).unwrap();
    if std::env::var("GRANATUM_FAILPOINT")
        .unwrap()
        .ends_with("replace")
    {
        log.purge(entry(38).log_id).unwrap();
    } else {
        log.append_entries(&[entry(41)]).unwrap();
    }
    panic!("configured crash point was not reached");
}
#[cfg(feature = "test-failpoints")]
#[test]
fn process_crashes_at_append_and_replacement_boundaries_preserve_durable_state() {
    for point in [
        "raft-log-before-sync",
        "raft-log-after-sync",
        "raft-log-before-replace",
        "raft-log-after-replace",
    ] {
        let root = Root::new();
        let mut log = DurableLog::open(root.path(), false).unwrap();
        let vote = Vote::new_committed(7, 2);
        log.save_vote(vote).unwrap();
        let entries = (1..=40)
            .map(|i| Entry {
                payload: EntryPayload::Normal(vec![0x42; 64 * 1024].into()),
                ..entry(i)
            })
            .collect::<Vec<_>>();
        log.append_entries(&entries).unwrap();
        drop(log);
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "keeper::log::durable::tests::durable_log_crash_child",
                "--nocapture",
            ])
            .env("GRANATUM_LOG_CRASH_TEST_PATH", root.path())
            .env("GRANATUM_FAILPOINT", point)
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(crate::support::failpoint::EXIT_CODE),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let mut log = DurableLog::open(root.path(), true).unwrap();
        assert_eq!(log.vote(), Some(vote));
        let retained = log.read(..).unwrap();
        if point.ends_with("replace") {
            assert_eq!(log.state().last_purged_log_id, Some(entry(38).log_id));
            assert_eq!(retained, entries[38..]);
        } else {
            assert_eq!(&retained[..40], entries.as_slice());
            assert!((40..=41).contains(&retained.len()));
        }
        log.append_entries(&[entry(42)]).unwrap();
    }
}

openraft::declare_raft_types!(
    LegacyRaftConfig:
        D = Vec<u8>,
        R = Vec<u8>,
        NodeId = NodeId,
        Node = BasicNode,
);

#[derive(Debug, PartialEq, Serialize, Deserialize)]
enum LegacyMutation {
    Entry(Entry<LegacyRaftConfig>),
    Vote(Vote<NodeId>),
    Truncate(u64),
    Purge(LogId<NodeId>),
}

#[test]
fn bulk_entries_preserve_payload_bytes_in_crc_frames() {
    let root = Root::new();
    let mut file = File::create(root.path()).unwrap();
    file.write_all(MAGIC).unwrap();
    let mut expected = Vec::new();
    for (i, size) in [0, 1, 20 * 1024, 143 * 1024, 1024 * 1024]
        .into_iter()
        .enumerate()
    {
        let payload: Vec<u8> = (0..size).map(|i| i as u8).collect();
        let current = Entry::<RaftTypeConfig> {
            log_id: entry(i as u64 + 1).log_id,
            payload: EntryPayload::Normal(payload.clone().into()),
        };
        let old = LegacyMutation::Entry(Entry::<LegacyRaftConfig> {
            log_id: current.log_id,
            payload: EntryPayload::Normal(payload),
        });
        let old_bytes = bincode::serialize(&old).unwrap();
        let new_bytes = bincode::serialize(&Mutation::Entry(current.clone())).unwrap();
        assert_eq!(new_bytes, old_bytes);
        assert_eq!(
            bincode::deserialize::<LegacyMutation>(&new_bytes).unwrap(),
            old
        );
        // Produce a current CRC frame around a legacy-compatible payload.
        file.write_all(FRAME_MAGIC).unwrap();
        file.write_all(&(old_bytes.len() as u64).to_le_bytes())
            .unwrap();
        file.write_all(&frame_checksum(&old_bytes).to_le_bytes())
            .unwrap();
        file.write_all(&old_bytes).unwrap();
        expected.push(current);
    }
    file.sync_all().unwrap();
    drop(file);
    let mut log = DurableLog::open(root.path(), true).unwrap();
    assert_eq!(log.read(..).unwrap(), expected);
    let next = entry(6);
    log.append_entries(std::slice::from_ref(&next)).unwrap();
    expected.push(next);
    drop(log);
    assert_eq!(
        DurableLog::open(root.path(), true)
            .unwrap()
            .read(..)
            .unwrap(),
        expected
    );
}

#[test]
fn raft_entry_clones_share_the_encoded_payload() {
    let entry = entry(1);
    let cloned = entry.clone();
    let (EntryPayload::Normal(original), EntryPayload::Normal(copy)) =
        (entry.payload, cloned.payload)
    else {
        panic!("expected application entries");
    };
    assert_eq!(original.as_ptr(), copy.as_ptr());
    drop(original);
    assert_eq!(&copy[..], &[1; 1024]);
}

#[test]
fn closing_owner_releases_lock_even_while_a_duplicate_descriptor_exists() {
    let root = Root::new();
    let mut log = DurableLog::open(root.path(), false).unwrap();
    log.append_entries(&[entry(1)]).unwrap();
    assert!(DurableLog::open(root.path(), true).is_err());
    // Model the temporary inherited descriptor of another thread's child.
    let duplicate = log.file.try_clone().unwrap();
    drop(log);
    let mut reopened = DurableLog::open(root.path(), true).unwrap();
    assert_eq!(reopened.read(..).unwrap(), vec![entry(1)]);
    drop(duplicate);
    assert!(DurableLog::open(root.path(), true).is_err());
}
