use super::*;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

fn identity() -> WalIdentityV1 {
    WalIdentityV1 {
        tenant_id: "tenant".into(),
        db_id: "db".into(),
        timeline_id: "main".into(),
        storage_shard_id: 1,
        shard_incarnation: 1,
        placement_epoch: 1,
    }
}

fn catalog_commit_bytes(
    namespace: &str,
    revision: u64,
    previous: Option<(&str, &[u8])>,
) -> (String, Vec<u8>) {
    let revision_byte = u8::try_from(revision).unwrap();
    let manifest_digest = [revision_byte; 32];
    let (previous_revision, previous_commit_key, previous_commit_sha256) = match previous {
        Some((key, bytes)) => (
            Some(revision - 1),
            Some(key.to_string()),
            Some(sha256_hex(bytes)),
        ),
        None => (None, None, None),
    };
    let commit = CatalogCommit {
        format_version: SNAPSHOT_FORMAT_VERSION,
        revision,
        previous_revision,
        previous_commit_key,
        previous_commit_sha256,
        manifest_key: format!(
            "{namespace}/manifests/{}.json",
            hex::encode(manifest_digest)
        ),
        manifest_sha256: hex::encode(manifest_digest),
        archived_lsn: revision - 1,
        archived_commit_digest: hex::encode([revision_byte.checked_add(31).unwrap(); 32]),
    };
    (
        commit_key(namespace, revision),
        json_bytes(&commit).unwrap(),
    )
}

fn resolve_test_objects(
    namespace: &str,
    objects: &BTreeMap<String, Vec<u8>>,
) -> Result<Option<ResolvedCommit>, String> {
    resolve_latest_commit_optional_with(&mut |key| Ok(objects.get(key).cloned()), namespace)
}

struct CountingCheckpointReader {
    commands: Vec<Vec<u8>>,
    scans: AtomicUsize,
}

impl CheckpointReader for CountingCheckpointReader {
    fn for_each_record(
        &self,
        visitor: &mut dyn FnMut(&[u8]) -> Result<(), String>,
    ) -> Result<(), String> {
        self.scans.fetch_add(1, Ordering::Relaxed);
        for command in &self.commands {
            visitor(command)?;
        }
        Ok(())
    }
}

fn one_record_frozen_source<'a>(
    reader: &'a CountingCheckpointReader,
    command_bytes: u64,
) -> CheckpointSource<'a> {
    let RaftCommandV1::CommitWal(record) = RaftCommandV1::decode(&reader.commands[0]).unwrap();
    let record = *record;
    let head_commit_digest = record.digest().unwrap();
    let frozen = FrozenGenerationV1 {
        wal_generation: record.wal_generation,
        start_lsn: record.previous_lsn,
        end_lsn: record.commit_lsn,
        end_commit_digest: head_commit_digest,
        writer_epoch: record.writer_epoch,
        page_size: record.page_size,
        logical_page_count: record.db_size_after_commit,
        command_bytes,
    };
    CheckpointSource {
        identity: record.identity,
        frozen: frozen.clone(),
        checkpoint_generation: frozen.wal_generation,
        writer_epoch: frozen.writer_epoch,
        base_lsn: frozen.start_lsn,
        base_manifest_digest: [0; 32],
        head_lsn: frozen.end_lsn,
        head_commit_digest: frozen.end_commit_digest,
        page_size: frozen.page_size,
        logical_page_count: frozen.logical_page_count,
        base: None,
        reader,
    }
}

#[test]
fn namespace_is_path_safe_fixed_length_and_stream_scoped() {
    let mut value = identity();
    value.tenant_id = "../tenant/\0".into();
    let key = namespace(&value);
    assert!(!key.contains(".."));
    assert!(!key.contains('\0'));
    assert!(key.contains("/streams/"));
    assert!(key.len() < 256);
}

#[test]
fn canonical_empty_manifest_digest_is_pure_and_stream_scoped() {
    let mut page = vec![0_u8; 4096];
    page[..16].copy_from_slice(b"SQLite format 3\0");
    let identity = identity();
    let first = canonical_empty_base_manifest(&identity, &page).unwrap();
    let second = canonical_empty_base_manifest(&identity, &page).unwrap();
    assert_eq!(first.manifest_bytes, second.manifest_bytes);
    assert_eq!(first.manifest_digest, second.manifest_digest);
    assert_eq!(first.commit_bytes, second.commit_bytes);
    assert_eq!(first.decision_id, second.decision_id);
    assert_eq!(
        first.decision_id,
        <[u8; 32]>::from(Sha256::digest(&first.commit_bytes))
    );
    assert_eq!(
        canonical_empty_base_metadata(&identity, &page).unwrap(),
        EmptyBaseMetadata {
            revision: 1,
            decision_id: first.decision_id,
            manifest_digest: first.manifest_digest,
            catalog_commit_bytes: first.commit_bytes.clone(),
        }
    );
    assert_eq!(
        canonical_empty_base_manifest_digest(&identity, &page).unwrap(),
        first.manifest_digest
    );

    let mut other = identity;
    other.db_id = "other-db".to_string();
    assert_ne!(
        canonical_empty_base_metadata(&other, &page)
            .unwrap()
            .decision_id,
        first.decision_id
    );
    assert_ne!(
        canonical_empty_base_manifest_digest(&other, &page).unwrap(),
        first.manifest_digest
    );
}

#[test]
fn persisted_json_and_object_references_are_strictly_scoped() {
    let mut page = vec![0_u8; 4096];
    page[..16].copy_from_slice(b"SQLite format 3\0");
    let identity = identity();
    let canonical = canonical_empty_base_manifest(&identity, &page).unwrap();
    validate_manifest(&canonical.manifest, &identity).unwrap();

    let pretty = serde_json::to_vec_pretty(&canonical.manifest).unwrap();
    assert!(decode_canonical_json::<SnapshotManifest>(&pretty, "manifest").is_err());

    let mut unknown = serde_json::to_value(&canonical.manifest).unwrap();
    unknown
        .as_object_mut()
        .unwrap()
        .insert("ignored_legacy_field".to_string(), serde_json::json!(1));
    assert!(serde_json::from_value::<SnapshotManifest>(unknown).is_err());

    let mut foreign_manifest = canonical.manifest.clone();
    foreign_manifest.indexes[0].object.key =
        "tenants/other/databases/other/timelines/main/indexes/foreign.json".to_string();
    assert!(validate_manifest(&foreign_manifest, &identity).is_err());

    let mut oversized_manifest = canonical.manifest.clone();
    oversized_manifest.logical_page_count = (crate::model::protocol::MAX_LOGICAL_DATABASE_BYTES
        / u64::from(oversized_manifest.page_size))
        as u32
        + 1;
    assert!(validate_manifest(&oversized_manifest, &identity)
        .unwrap_err()
        .contains("product limit"));

    let reference = &canonical.manifest.indexes[0];
    let mut index: PageIndex = decode_canonical_json(&canonical.index_bytes, "page index").unwrap();
    validate_index(&index, reference, &canonical.manifest).unwrap();
    index.packs[0].object.key =
        "tenants/other/databases/other/timelines/main/objects/packs/foreign".to_string();
    assert!(validate_index(&index, reference, &canonical.manifest).is_err());

    let mut wrong_size: PageIndex =
        decode_canonical_json(&canonical.index_bytes, "page index").unwrap();
    wrong_size.packs[0].object.size += 1;
    assert!(validate_index(&wrong_size, reference, &canonical.manifest).is_err());
}

#[test]
fn publication_decision_is_monotonic_and_digest_bound() {
    let digest = [7; 32];
    assert_eq!(
        publication_decision(None, 5, digest).unwrap(),
        PublicationDecision::Publish {
            revision: 1,
            previous_revision: None
        }
    );
    assert_eq!(
        publication_decision(Some((4, 5, digest)), 5, digest).unwrap(),
        PublicationDecision::Existing { revision: 4 }
    );
    assert!(publication_decision(Some((4, 5, [8; 32])), 5, digest).is_err());
    assert!(publication_decision(Some((4, 6, digest)), 5, digest).is_err());
}

#[test]
fn materialized_tail_preserves_truncate_then_grow_semantics() {
    let mut tail = MaterializedCheckpointTail::default();
    tail.pages.insert(
        50,
        MaterializedTailPage {
            lsn: 2,
            bytes: vec![2; 4096],
        },
    );
    tail.size_fences = vec![(10, 3), (100, 4)];
    assert!(tail.page_at(50).unwrap_err().contains("truncated"));
    assert_eq!(tail.page_at(5).unwrap(), PageAtLsn::NotInTail);

    tail.pages.insert(
        50,
        MaterializedTailPage {
            lsn: 5,
            bytes: vec![5; 4096],
        },
    );
    assert_eq!(tail.page_at(50).unwrap(), PageAtLsn::Found(vec![5; 4096]));

    // A frame discarded by a truncate in the same transaction must not
    // reappear in the checkpoint.
    tail.size_fences = vec![(10, 6), (100, 6)];
    tail.pages.insert(
        50,
        MaterializedTailPage {
            lsn: 6,
            bytes: vec![6; 4096],
        },
    );
    assert!(tail.page_at(50).unwrap_err().contains("truncated"));
}

#[test]
fn checkpoint_materializes_one_fixed_frozen_generation_in_one_scan() {
    let record = crate::model::protocol::tests::record_with_page_size(0, 1, 1, 512);
    let command = RaftCommandV1::CommitWal(Box::new(record)).encode().unwrap();
    let reader = CountingCheckpointReader {
        commands: vec![command.clone()],
        scans: AtomicUsize::new(0),
    };
    let source = one_record_frozen_source(&reader, command.len() as u64);

    let tail = materialize_checkpoint_tail(&source).unwrap();
    assert_eq!(reader.scans.load(Ordering::Relaxed), 1);
    assert!(matches!(tail.page_at(1).unwrap(), PageAtLsn::Found(page) if page == vec![1; 512]));

    // Region may already have a later active generation. It is not part
    // of this source: the frozen descriptor and reader define the exact
    // immutable prefix consumed by the checkpoint.
    assert_eq!(source.frozen.end_lsn, 1);
}

#[test]
fn checkpoint_fails_closed_on_frozen_descriptor_or_byte_count_mismatch() {
    let record = crate::model::protocol::tests::record_with_page_size(0, 1, 1, 512);
    let command = RaftCommandV1::CommitWal(Box::new(record)).encode().unwrap();
    let reader = CountingCheckpointReader {
        commands: vec![command.clone()],
        scans: AtomicUsize::new(0),
    };

    let wrong_bytes = one_record_frozen_source(&reader, command.len() as u64 + 1);
    assert!(materialize_checkpoint_tail(&wrong_bytes)
        .unwrap_err()
        .contains("byte count"));

    let mut mismatched = one_record_frozen_source(&reader, command.len() as u64);
    mismatched.checkpoint_generation += 1;
    assert!(validate_source(&mismatched)
        .unwrap_err()
        .contains("disagrees with its frozen"));

    let matching = one_record_frozen_source(&reader, command.len() as u64);
    assert!(validate_source(&matching)
        .unwrap_err()
        .contains("missing its remote base"));
}

#[test]
fn orphan_current_hint_falls_back_to_authoritative_root_chain() {
    let namespace = namespace(&identity());
    let (key_one, bytes_one) = catalog_commit_bytes(&namespace, 1, None);
    let (key_two, bytes_two) = catalog_commit_bytes(&namespace, 2, Some((&key_one, &bytes_one)));
    let missing_key = commit_key(&namespace, 8);
    let missing_bytes = b"missing predecessor".to_vec();
    let (orphan_key, orphan_bytes) =
        catalog_commit_bytes(&namespace, 9, Some((&missing_key, &missing_bytes)));
    let current = Current {
        format_version: SNAPSHOT_FORMAT_VERSION,
        revision: 9,
        commit_key: orphan_key.clone(),
        commit_sha256: sha256_hex(&orphan_bytes),
    };
    let mut objects = BTreeMap::from([
        (key_one, bytes_one),
        (key_two.clone(), bytes_two.clone()),
        (orphan_key, orphan_bytes),
        (current_key(&namespace), json_bytes(&current).unwrap()),
    ]);

    let resolved = resolve_test_objects(&namespace, &objects).unwrap().unwrap();
    assert_eq!(resolved.0, 2);
    assert_eq!(resolved.1, key_two);
    assert_eq!(resolved.2, bytes_two);

    objects.remove(&commit_key(&namespace, 1));
    assert!(resolve_test_objects(&namespace, &objects)
        .unwrap()
        .is_none());
}

#[test]
fn current_hint_in_the_middle_finds_the_latest_successor() {
    let namespace = namespace(&identity());
    let (key_one, bytes_one) = catalog_commit_bytes(&namespace, 1, None);
    let (key_two, bytes_two) = catalog_commit_bytes(&namespace, 2, Some((&key_one, &bytes_one)));
    let (key_three, bytes_three) =
        catalog_commit_bytes(&namespace, 3, Some((&key_two, &bytes_two)));
    let current = Current {
        format_version: SNAPSHOT_FORMAT_VERSION,
        revision: 2,
        commit_key: key_two.clone(),
        commit_sha256: sha256_hex(&bytes_two),
    };
    let objects = BTreeMap::from([
        (key_one, bytes_one),
        (key_two, bytes_two),
        (key_three.clone(), bytes_three.clone()),
        (current_key(&namespace), json_bytes(&current).unwrap()),
    ]);

    let resolved = resolve_test_objects(&namespace, &objects).unwrap().unwrap();
    assert_eq!(resolved.0, 3);
    assert_eq!(resolved.1, key_three);
    assert_eq!(resolved.2, bytes_three);
}

#[test]
fn corrupted_predecessor_digest_fails_closed() {
    let namespace = namespace(&identity());
    let (key_one, bytes_one) = catalog_commit_bytes(&namespace, 1, None);
    let (key_two, bytes_two) = catalog_commit_bytes(&namespace, 2, Some((&key_one, &bytes_one)));
    let (key_three, bytes_three) =
        catalog_commit_bytes(&namespace, 3, Some((&key_two, b"wrong predecessor")));
    let current = Current {
        format_version: SNAPSHOT_FORMAT_VERSION,
        revision: 3,
        commit_key: key_three.clone(),
        commit_sha256: sha256_hex(&bytes_three),
    };
    let objects = BTreeMap::from([
        (key_one, bytes_one),
        (key_two, bytes_two),
        (key_three, bytes_three),
        (current_key(&namespace), json_bytes(&current).unwrap()),
    ]);

    let error = resolve_test_objects(&namespace, &objects).unwrap_err();
    assert!(
        error.contains("successor") || error.contains("predecessor digest"),
        "unexpected chain-validation error: {error}"
    );
}
