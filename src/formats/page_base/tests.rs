use super::*;
use crate::storage::base_reader::BaseReader;
use crate::storage::compaction::{finalize, verify, LocalExecutor, OutputStore};
use std::sync::Arc;
struct Pages {
    changed: bool,
}
impl CompactionPageSource for Pages {
    fn read_versioned_pages(
        &self,
        _plan: &CompactionPlan,
        first: u32,
        count: u32,
    ) -> Result<(Vec<u8>, Vec<u64>), String> {
        Ok((
            (first..first + count)
                .flat_map(|page| {
                    vec![
                        if self.changed && page == 2 {
                            99
                        } else {
                            (page % 251) as u8
                        };
                        PAGE_BYTES
                    ]
                })
                .collect(),
            (first..first + count)
                .map(|p| if self.changed && p == 2 { 2 } else { 1 })
                .collect(),
        ))
    }
    fn dirty(&self, first: u32, _end: u32) -> bool {
        first == 1
    }
}
fn plan(identity: WalIdentityV1, version: u8, base: BaseVersion) -> CompactionPlan {
    let mut plan = CompactionPlan {
        identity,
        timeline_epoch: 1,
        plan_id: [version; 16],
        expected_base: base,
        target: Position {
            lsn: version as u64,
            digest: [version; 32],
        },
        archived_lsn: version as u64,
        archive_revision: version as u64,
        archive_commit_digest: [version; 32],
        logical_page_count: 512,
        inputs: vec![ObjectRef {
            key: "archive/anchor".into(),
            size: 1,
            digest: [1; 32],
        }],
        tasks: Vec::new(),
    };
    plan.tasks.push(CompactionTask {
        output_id: [version; 16],
        pages: PageRange {
            first: 1,
            end_exclusive: 513,
        },
        input_root: plan.input_root().unwrap(),
    });
    plan
}
#[test]
fn canonical_bases_reuse_clean_chunks_and_reject_broken_coverage() {
    let store = Arc::new(crate::storage::objects::TestStore::default());
    let reader = BaseReader::new(store.clone());
    let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    let first = plan(
        identity.clone(),
        1,
        BaseVersion {
            lsn: 0,
            manifest_digest: [1; 32],
        },
    );
    let output = OutputStore {
        store: store.clone(),
        identity: identity.clone(),
    };
    let done = LocalExecutor {
        reader: &reader,
        previous: None,
    }
    .execute(&first, &first.tasks[0], &Pages { changed: false }, &output)
    .unwrap();
    let (request, bytes) = finalize(&first, vec![done], store.as_ref()).unwrap();
    verify(&first, &request, &bytes, &reader, None).unwrap();
    let base = BaseManifest::decode(&bytes).unwrap();
    let second = plan(
        identity.clone(),
        2,
        BaseVersion {
            lsn: 1,
            manifest_digest: request.manifest.digest,
        },
    );
    let done = LocalExecutor {
        reader: &reader,
        previous: Some(base.clone()),
    }
    .execute(&second, &second.tasks[0], &Pages { changed: true }, &output)
    .unwrap();
    let (request, bytes) = finalize(&second, vec![done], store.as_ref()).unwrap();
    verify(&second, &request, &bytes, &reader, Some(&base)).unwrap();
    let next = BaseManifest::decode(&bytes).unwrap();
    // Rewriting a dirty 16-page block changes only the modified page's identity.
    for page in 1..=512 {
        assert_eq!(reader.page_version(&base, page).unwrap(), 1);
        assert_eq!(
            reader.page_version(&next, page).unwrap(),
            if page == 2 { 2 } else { 1 }
        );
    }
    assert_eq!(
        reader.chunk(&base, 400).unwrap(),
        reader.chunk(&next, 400).unwrap()
    );
    assert_ne!(
        reader.chunk(&base, 2).unwrap().bundle,
        reader.chunk(&next, 2).unwrap().bundle
    );
    let batch = BaseReader::new(store.clone());
    // Batched chunk reads serve sequential runs without an in-memory LRU.
    let pages: Vec<u32> = (1..=256).collect();
    let resolved = batch.read_pages(&base, &pages).unwrap();
    for bytes in resolved.iter().flatten() {
        assert_eq!(bytes.len(), PAGE_BYTES);
    }
    // Coalesced uncached reads combine adjacent 64 KiB chunks (up to 1 MiB) plus the index.
    assert!(
        batch.stats().0 <= 2,
        "expected coalesced base read (<= 2 GETs), got {}",
        batch.stats().0
    );
    let random = BaseReader::new(store.clone());
    random.read_page(&next, 400).unwrap();
    assert!(
        random.stats().1 < 128 * 1024,
        "random reads must not fetch a 1 MiB chunk"
    );
    // Chunk merging existed for the in-memory block cache; with whole-object
    // residency as the only data plane, prefetch is a no-op without it and
    // plain reads carry the correct bytes.
    let gaps = BaseReader::new(store.clone());
    for page in [1, 17, 33] {
        assert_eq!(gaps.read_page(&base, page).unwrap()[0], (page % 251) as u8);
    }
    let cold = BaseReader::new(store);
    assert_eq!(cold.read_page(&next, 2).unwrap(), vec![99; PAGE_BYTES]);
    assert_eq!(
        cold.read_page(&next, 400).unwrap(),
        vec![(400 % 251) as u8; PAGE_BYTES]
    );
    assert_eq!(cold.read_page(&base, 2).unwrap(), vec![2; PAGE_BYTES]);
    let mut broken = next.clone();
    broken.indexes[0].pages.first = 2;
    assert!(BaseManifest::decode(&broken.encode().unwrap()).is_err());
    let mut bytes = bytes;
    bytes[11] = 1;
    assert!(BaseManifest::decode(&bytes).is_err());
}

#[test]
fn upload_failure_does_not_publish_an_index_or_leave_an_unjoined_upload() {
    struct Failed(std::sync::atomic::AtomicBool);
    impl CompactionOutputStore for Failed {
        fn put(&self, _: &CompactionTask, name: &str, _: &[u8]) -> Result<ObjectRef, String> {
            assert_eq!(name, "bundle", "failed bundle must never be indexed");
            self.0.store(true, std::sync::atomic::Ordering::Release);
            Err("injected upload failure".into())
        }
    }
    let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    let plan = plan(
        identity,
        1,
        BaseVersion {
            lsn: 0,
            manifest_digest: [1; 32],
        },
    );
    let reader = BaseReader::new(Arc::new(crate::storage::objects::TestStore::default()));
    let output = Failed(std::sync::atomic::AtomicBool::new(false));
    let error = LocalExecutor {
        reader: &reader,
        previous: None,
    }
    .execute(&plan, &plan.tasks[0], &Pages { changed: false }, &output)
    .unwrap_err();
    assert!(error.contains("injected upload failure"));
    assert!(output.0.load(std::sync::atomic::Ordering::Acquire));
}
