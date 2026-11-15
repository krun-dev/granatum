use super::*;
use crate::model::compaction::PAGE_BYTES;
use crate::model::compaction::{PageRange, Position};
use crate::storage::objects::TestStore;

#[test]
fn cached_base_index_hits_require_the_same_validation_context() {
    let store = Arc::new(TestStore::default());
    let reader = BaseReader::new(store.clone());
    let identity = crate::model::protocol::tests::record(0, 1, 1).identity;
    let pages = PageRange {
        first: 1,
        end_exclusive: 2,
    };
    let bytes = PageIndex {
        tenant_id: identity.tenant_id.clone(),
        db_id: identity.db_id.clone(),
        pages,
        chunks: vec![ChunkRef {
            length: 4096,
            first: 1,
            count: 1,
            bundle: ObjectRef {
                key: "base/bundle".into(),
                size: (HEADER_BYTES + PAGE_BYTES) as u64,
                digest: [1; 32],
            },
            offset: HEADER_BYTES as u64,
            checksum: [1; 16],
            source_lsns: vec![1],
        }],
    }
    .encode()
    .unwrap();
    let entry = IndexRef {
        pages,
        object: ObjectRef {
            key: "base/index".into(),
            size: bytes.len() as u64,
            digest: digest(&bytes),
        },
    };
    store.put_immutable(&entry.object.key, &bytes).unwrap();
    let manifest = BaseManifest {
        identity,
        timeline_epoch: 1,
        plan_id: [1; 16],
        position: Position {
            lsn: 1,
            digest: [1; 32],
        },
        logical_page_count: 1,
        indexes: vec![entry.clone()],
    };

    let original = reader.index(&manifest, &entry).unwrap();
    let mut other_manifest = manifest.clone();
    other_manifest.identity.db_id.push_str("-other");
    assert!(reader.index(&other_manifest, &entry).is_err());
    let mut other_entry = entry.clone();
    other_entry.pages.end_exclusive += 1;
    assert!(reader.index(&manifest, &other_entry).is_err());
    let mut other_entry = entry.clone();
    other_entry.object.digest[0] ^= 1;
    assert!(reader.index(&manifest, &other_entry).is_err());
    let mut other_entry = entry.clone();
    other_entry.object.size += 1;
    assert!(reader.index(&manifest, &other_entry).is_err());
    let cached = reader.index(&manifest, &entry).unwrap();
    assert!(Arc::ptr_eq(&original, &cached));
    assert_eq!(reader.stats().2, 1);
}
