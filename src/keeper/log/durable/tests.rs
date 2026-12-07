use super::*;
use crate::keeper::log::shared_wal::encode_shared_frame;
use openraft::EntryPayload;
use std::fs::OpenOptions;
use std::io::Write;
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
    fn segment(&self, id: u64) -> PathBuf {
        self.path()
            .with_extension("raft.d")
            .join(format!("{id:020}.swal"))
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
fn entry(index: u64) -> Entry {
    Entry {
        log_id: LogId::new(CommittedLeaderId::new(3, 1), index),
        payload: EntryPayload::Normal(vec![index as u8; 1024].into()),
    }
}

#[test]
fn incomplete_unacknowledged_frames_are_discarded_without_losing_the_durable_prefix() {
    let root = Root::new();
    let mut log = DurableLog::open(root.path(), false).unwrap();
    log.append_entries(&[entry(1)]).unwrap();
    let active = 1;
    let valid_end = std::fs::metadata(root.segment(active)).unwrap().len();
    let mut bytes = Vec::new();
    encode_shared_frame(&mut bytes, 0, &Mutation::Entry(entry(2))).unwrap();
    drop(log);
    for cut in [1, 7, 15, 47, 48, 49, bytes.len() - 1] {
        let mut file = OpenOptions::new()
            .append(true)
            .open(root.segment(active))
            .unwrap();
        file.write_all(&bytes[..cut]).unwrap();
        drop(file);
        let mut reopened = DurableLog::open(root.path(), true).unwrap();
        assert_eq!(reopened.read(..).unwrap(), vec![entry(1)]);
        assert_eq!(
            std::fs::metadata(root.segment(active)).unwrap().len(),
            valid_end
        );
    }
    let mut torn = bytes.clone();
    *torn.last_mut().unwrap() ^= 1;
    let mut file = OpenOptions::new()
        .append(true)
        .open(root.segment(active))
        .unwrap();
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
    log.truncate(entry(2).log_id.index).unwrap();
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
    for point in ["raft-log-before-sync", "raft-log-after-sync"] {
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
        for item in &entries {
            log.append_entries(std::slice::from_ref(item)).unwrap();
        }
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

#[test]
fn bulk_entries_preserve_payload_bytes_in_checked_frames() {
    let root = Root::new();
    let log = DurableLog::open(root.path(), false).unwrap();
    drop(log);
    let mut file = OpenOptions::new()
        .append(true)
        .open(root.segment(1))
        .unwrap();
    let mut expected = Vec::new();
    for (i, size) in [0, 1, 20 * 1024, 143 * 1024, 1024 * 1024]
        .into_iter()
        .enumerate()
    {
        let payload: Vec<u8> = (0..size).map(|i| i as u8).collect();
        let current = Entry {
            log_id: entry(i as u64 + 1).log_id,
            payload: EntryPayload::Normal(payload.clone().into()),
        };
        let mut frame = Vec::new();
        encode_shared_frame(&mut frame, 0, &Mutation::Entry(current.clone())).unwrap();
        file.write_all(&frame).unwrap();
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
fn repeated_rotation_truncation_and_prefix_reclamation_preserve_exact_state() {
    let root = Root::new();
    let mut expected = Vec::<Entry>::new();
    let mut floor = None;
    let mut vote = None;
    let mut log = DurableLog::open(root.path(), false).unwrap();
    for round in 0..24 {
        let next = expected
            .last()
            .map(|e| e.log_id.index + 1)
            .unwrap_or_else(|| floor.map_or(1, |id: LogId| id.index + 1));
        let added = (next..next + 6)
            .map(|i| Entry {
                payload: EntryPayload::Normal(vec![round as u8; 64 * 1024].into()),
                ..entry(i)
            })
            .collect::<Vec<_>>();
        log.append_entries(&added).unwrap();
        expected.extend(added);
        if round % 3 == 0 {
            let index = expected[expected.len() - 2].log_id.index;
            log.truncate(index).unwrap();
            expected.retain(|e| e.log_id.index < index);
        }
        if expected.len() > 10 {
            let id = expected[expected.len() - 5].log_id;
            log.purge(id).unwrap();
            expected.retain(|e| e.log_id.index > id.index);
            floor = Some(id);
        }
        if round % 4 == 0 {
            let v = Vote::new_committed(round + 10, 2);
            log.save_vote(v).unwrap();
            vote = Some(v);
        }
        drop(log);
        log = DurableLog::open(root.path(), true).unwrap();
        assert_eq!(log.read(..).unwrap(), expected);
        assert_eq!(log.vote(), vote);
        assert_eq!(log.state().last_purged_log_id, floor);
    }
}

#[test]
fn purge_reclaims_old_segments_and_preserves_retained_state() {
    let root = Root::new();
    let mut log = DurableLog::open(root.path(), false).unwrap();
    let vote = Vote::new_committed(7, 2);
    log.save_vote(vote).unwrap();
    let entries: Vec<_> = (1..=8)
        .map(|i| Entry {
            payload: EntryPayload::Normal(vec![i as u8; 64 * 1024].into()),
            ..entry(i)
        })
        .collect();
    for item in &entries {
        log.append_entries(std::slice::from_ref(item)).unwrap();
    }
    let retained = log.entries[&8].segment;
    let before = std::fs::read(root.segment(retained)).unwrap();
    log.purge(entry(7).log_id).unwrap();
    assert!(!root.segment(1).exists());
    assert_eq!(
        &std::fs::read(root.segment(retained)).unwrap()[..before.len()],
        &before
    );
    drop(log);
    let mut reopened = DurableLog::open(root.path(), true).unwrap();
    assert_eq!(reopened.vote(), Some(vote));
    assert_eq!(reopened.state().last_purged_log_id, Some(entry(7).log_id));
    assert_eq!(reopened.read(..).unwrap(), entries[7..]);
}

#[test]
fn missing_or_corrupt_sealed_segment_fails_closed() {
    for corrupt in [false, true] {
        let root = Root::new();
        let mut log = DurableLog::open(root.path(), false).unwrap();
        for i in 1..=6 {
            let e = Entry {
                payload: EntryPayload::Normal(vec![1; 64 * 1024].into()),
                ..entry(i)
            };
            log.append_entries(&[e]).unwrap();
        }
        drop(log);
        let part = root.segment(2);
        if corrupt {
            let mut bytes = std::fs::read(&part).unwrap();
            let last = bytes.len() - 1;
            bytes[last] ^= 1;
            std::fs::write(part, bytes).unwrap();
        } else {
            std::fs::remove_file(part).unwrap();
        }
        assert!(DurableLog::open(root.path(), true).is_err());
    }
}
