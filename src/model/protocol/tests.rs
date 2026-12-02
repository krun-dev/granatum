use super::*;

fn identity() -> WalIdentityV1 {
    WalIdentityV1 {
        tenant_id: "tenant-a".to_string(),
        db_id: "db-1".to_string(),
        timeline_id: "main".to_string(),
        storage_shard_id: 7,
        shard_incarnation: 3,
        placement_epoch: 2,
    }
}

pub(crate) fn record(previous_lsn: u64, generation: u64, start_frame: u32) -> WalTxnRecordV1 {
    record_with_page_size(previous_lsn, generation, start_frame, 512)
}

pub(crate) fn record_with_page_size(
    previous_lsn: u64,
    generation: u64,
    start_frame: u32,
    page_size: u32,
) -> WalTxnRecordV1 {
    let end_frame = start_frame;
    let mut header = [0_u8; 32];
    header[0..4].copy_from_slice(&0x377f_0682_u32.to_be_bytes());
    header[8..12].copy_from_slice(&page_size.to_be_bytes());
    header[16..24].copy_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]);
    let mut checksum = (0_u32, 0_u32);
    wal_checksum_update(&header[..24], false, &mut checksum).unwrap();
    header[24..28].copy_from_slice(&checksum.0.to_be_bytes());
    header[28..32].copy_from_slice(&checksum.1.to_be_bytes());

    let mut checksum_start = checksum;
    let mut selected_header = [0_u8; 24];
    let mut selected_page = Vec::new();
    for frame_no in 1..=start_frame {
        let mut frame_header = [0_u8; 24];
        frame_header[0..4].copy_from_slice(&1_u32.to_be_bytes());
        frame_header[4..8].copy_from_slice(&1_u32.to_be_bytes());
        frame_header[8..16].copy_from_slice(&header[16..24]);
        let page = vec![frame_no as u8; page_size as usize];
        if frame_no == start_frame {
            checksum_start = checksum;
        }
        wal_checksum_update(&frame_header[..8], false, &mut checksum).unwrap();
        wal_checksum_update(&page, false, &mut checksum).unwrap();
        frame_header[16..20].copy_from_slice(&checksum.0.to_be_bytes());
        frame_header[20..24].copy_from_slice(&checksum.1.to_be_bytes());
        if frame_no == start_frame {
            selected_header = frame_header;
            selected_page = page;
        }
    }
    WalTxnRecordV1 {
        identity: identity(),
        writer_epoch: 1,
        wal_generation: generation,
        previous_lsn,
        commit_lsn: previous_lsn + 1,
        commit_timestamp_micros: 123_456,
        page_size,
        start_frame,
        end_frame,
        db_size_after_commit: 1,
        committed_wal_end_offset: 32 + u64::from(end_frame) * (24 + u64::from(page_size)),
        wal_magic: 0x377f_0682,
        wal_salt: [1, 2, 3, 4, 5, 6, 7, 8],
        checksum_start: [checksum_start.0, checksum_start.1],
        checksum_end: [checksum.0, checksum.1],
        wal_header: header,
        frames: vec![WalFrameV1 {
            frame_no: start_frame,
            page_no: 1,
            frame_header: selected_header,
            page_bytes: selected_page,
        }],
        request_id: [0; 16],
        request_digest: [0; 32],
        client_request: None,
    }
}

pub(crate) fn page_record(
    identity: WalIdentityV1,
    previous_lsn: u64,
    generation: u64,
    page_no: u32,
    db_size: u32,
    value: u8,
) -> WalTxnRecordV1 {
    let mut record = record_with_page_size(previous_lsn, generation, 1, 4096);
    record.identity = identity;
    record.db_size_after_commit = db_size;
    let frame = &mut record.frames[0];
    frame.page_no = page_no;
    frame.page_bytes = vec![value; 4096];
    frame.frame_header[0..4].copy_from_slice(&page_no.to_be_bytes());
    frame.frame_header[4..8].copy_from_slice(&db_size.to_be_bytes());
    let mut checksum = (record.checksum_start[0], record.checksum_start[1]);
    wal_checksum_update(&frame.frame_header[..8], false, &mut checksum).unwrap();
    wal_checksum_update(&frame.page_bytes, false, &mut checksum).unwrap();
    frame.frame_header[16..20].copy_from_slice(&checksum.0.to_be_bytes());
    frame.frame_header[20..24].copy_from_slice(&checksum.1.to_be_bytes());
    record.checksum_end = [checksum.0, checksum.1];
    record.assign_request_identity().unwrap();
    record
}

pub(crate) fn page_batch_record(identity: WalIdentityV1, count: u32) -> WalTxnRecordV1 {
    page_batch_record_with_size(identity, count, 4096)
}

pub(crate) fn page_batch_record_with_size(
    identity: WalIdentityV1,
    count: u32,
    page_size: u32,
) -> WalTxnRecordV1 {
    let mut record = record_with_page_size(0, 1, 1, page_size);
    record.identity = identity;
    record.end_frame = count;
    record.db_size_after_commit = count;
    record.committed_wal_end_offset = 32 + count as u64 * (24 + page_size as u64);
    record.frames.clear();
    let mut checksum = (record.checksum_start[0], record.checksum_start[1]);
    for page in 1..=count {
        let mut header = [0; 24];
        header[..4].copy_from_slice(&page.to_be_bytes());
        header[4..8].copy_from_slice(&(if page == count { count } else { 0 }).to_be_bytes());
        header[8..16].copy_from_slice(&record.wal_salt);
        let bytes = vec![page as u8; page_size as usize];
        wal_checksum_update(&header[..8], false, &mut checksum).unwrap();
        wal_checksum_update(&bytes, false, &mut checksum).unwrap();
        header[16..20].copy_from_slice(&checksum.0.to_be_bytes());
        header[20..24].copy_from_slice(&checksum.1.to_be_bytes());
        record.frames.push(WalFrameV1 {
            frame_no: page,
            page_no: page,
            frame_header: header,
            page_bytes: bytes,
        });
    }
    record.checksum_end = [checksum.0, checksum.1];
    record.assign_request_identity().unwrap();
    record
}

#[test]
#[ignore = "manual release-mode codec throughput comparison"]
fn local_wal_codec_throughput() {
    use std::hint::black_box;
    use std::time::Instant;
    for (pages, iterations) in [(1, 10_000), (16, 1_000)] {
        let record = page_batch_record(identity(), pages);
        let command = record;
        let encoded = command.encode().unwrap();
        let started = Instant::now();
        for _ in 0..iterations {
            black_box(black_box(&command).encode().unwrap());
        }
        let encode_seconds = started.elapsed().as_secs_f64();
        let started = Instant::now();
        for _ in 0..iterations {
            black_box(WalTxnRecordV1::decode(black_box(&encoded)).unwrap());
        }
        let decode_seconds = started.elapsed().as_secs_f64();
        println!(
            "{}",
            serde_json::json!({"pages":pages,"iterations":iterations,
            "encoded_bytes":encoded.len(),"encode_seconds":encode_seconds,
            "decode_seconds":decode_seconds,"encode_ops_per_second":iterations as f64/encode_seconds,
            "decode_ops_per_second":iterations as f64/decode_seconds})
        );
    }
}

#[test]
fn wal_record_and_command_round_trip_are_stable() {
    let record = record(0, 1, 1);
    let encoded = record.encode().unwrap();
    assert_eq!(
        hex::encode(Fingerprint::digest(&encoded)),
        "1b53cd99109a49c7243edeb085aca55a47522d585848332d3132382d56310000"
    );
    assert_eq!(WalTxnRecordV1::decode(&encoded).unwrap(), record);
    assert_eq!(
        WalTxnRecordV1::decode(&encoded).unwrap().encode().unwrap(),
        encoded
    );

    let command = record;
    let bytes = command.encode().unwrap();
    assert_eq!(WalTxnRecordV1::decode(&bytes).unwrap(), command);
    assert_eq!(
        command_framed_len(&bytes[..ENVELOPE_SIZE]).unwrap(),
        bytes.len()
    );
}

#[test]
fn wal_envelope_rejects_corruption_and_preserves_page_offsets() {
    let record = page_batch_record(identity(), 16);
    let encoded = record.encode().unwrap();
    let command = record.clone();
    assert_eq!(command.encode().unwrap(), encoded);
    let mut damaged = encoded.clone();
    *damaged.last_mut().unwrap() ^= 1;
    assert!(WalTxnRecordV1::decode(&damaged).is_err());

    for offset in [0, 8, 12] {
        let mut invalid = encoded.clone();
        invalid[offset] ^= 0xff;
        assert!(WalTxnRecordV1::decode(&invalid).is_err());
    }

    // Each offset identifies an independently checked encoded page block.
    for (location, frame) in encoded_pages(&encoded).unwrap().iter().zip(&record.frames) {
        let block =
            &encoded[location.offset as usize..location.offset as usize + location.length as usize];
        assert_eq!(
            crate::model::page_codec::PageBlock::parse(block)
                .unwrap()
                .decode_image()
                .unwrap(),
            frame.page_bytes
        );
    }
}

#[test]
fn canonical_digest_matches_encoding_with_and_without_client_request() {
    for pages in [1, 16] {
        for with_client in [false, true] {
            let mut record = page_batch_record(identity(), pages);
            if with_client {
                record.client_request = Some(crate::model::request::RequestToken {
                    id: [1; 16],
                    digest: [2; 32],
                });
            }
            record.assign_request_identity().unwrap();
            let mut canonical = record.clone();
            canonical.identity.placement_epoch = 1;
            canonical.commit_timestamp_micros = 0;
            canonical.request_id = [0; 16];
            canonical.request_digest = [0; 32];
            assert_eq!(record.request_digest, canonical.digest().unwrap());
            assert_eq!(
                record.request_digest,
                WalTxnRecordV1::encoded_position(&record.encode().unwrap())
                    .unwrap()
                    .1
            );
            assert_eq!(
                WalTxnRecordV1::decode(&record.encode().unwrap()).unwrap(),
                record
            );
        }
    }
}

#[test]
fn logical_database_size_is_capped_at_one_hundred_gibibytes() {
    let page_size = 4096_u32;
    let max_pages = (MAX_LOGICAL_DATABASE_BYTES / u64::from(page_size)) as u32;
    validate_logical_database_size(page_size, max_pages).unwrap();
    let error = validate_logical_database_size(page_size, max_pages + 1).unwrap_err();
    assert!(error.contains("product limit"), "unexpected error: {error}");
}

#[test]
fn corruption_and_unknown_trailing_bytes_fail_closed() {
    let mut encoded = record(0, 1, 1).encode().unwrap();
    let last = encoded.len() - 1;
    encoded[last] ^= 0x80;
    assert!(WalTxnRecordV1::decode(&encoded).is_err());

    let mut encoded = record(0, 1, 1).encode().unwrap();
    encoded.push(0);
    assert!(WalTxnRecordV1::decode(&encoded).is_err());

    let mut invalid_chain = record(0, 1, 1);
    invalid_chain.frames[0].page_bytes[0] ^= 1;
    assert!(invalid_chain.validate().is_err());
    assert!(invalid_chain.encode().is_err());

    let mut identified = record(0, 1, 1);
    identified.assign_request_identity().unwrap();
    assert_ne!(identified.request_id, [0; 16]);
    assert_ne!(identified.request_digest, [0; 32]);
    // With the wire digest gone, both are the same canonical content
    // identity by construction.
    assert_eq!(identified.request_digest, identified.digest().unwrap());
    assert!(identified.validate().is_ok());

    let mut retried = identified.clone();
    retried.identity.placement_epoch += 1;
    retried.commit_timestamp_micros += 10_000;
    retried.assign_request_identity().unwrap();
    assert_eq!(retried.request_id, identified.request_id);
    assert_eq!(retried.request_digest, identified.request_digest);

    let mut recreated = identified.clone();
    recreated.identity.shard_incarnation += 1;
    recreated.assign_request_identity().unwrap();
    assert_ne!(recreated.request_id, identified.request_id);

    identified.request_digest[0] ^= 1;
    assert!(identified.validate().is_err());
}

#[test]
fn shard_state_requires_and_idempotently_initializes_empty_base() {
    let mut state = ShardStateV1::new(identity()).unwrap();
    assert!(state
        .apply_commit(&record(0, 1, 1))
        .unwrap_err()
        .contains("EmptyBase"));
    state.initialize_base([8; 32], 512, 1).unwrap();
    state.initialize_base([8; 32], 512, 1).unwrap();
    assert!(state.initialize_base([9; 32], 512, 1).is_err());
    assert_eq!(state.commit_lsn, 0);
    assert_eq!(state.wal_generation, 1);
    assert_eq!(state.page_size, 512);
}

#[test]
fn wal_session_rotation_is_independent_from_archive_and_base_watermarks() {
    let mut state = ShardStateV1::new(identity()).unwrap();
    state.initialize_base([8; 32], 512, 1).unwrap();
    state.apply_commit(&record(0, 1, 1)).unwrap();
    let first_digest = state.commit_digest;

    assert_eq!(state.rotate_wal_session(1, first_digest).unwrap(), 1);
    assert_eq!(state.base_lsn, 0);
    assert_eq!(state.archived_lsn, 0);
    assert_eq!(state.commit_lsn, 1);
    assert_eq!(state.generation_start_lsn, 1);
    assert_eq!(state.last_frame, 0);

    state.apply_commit(&record(1, 1, 1)).unwrap();
    assert_eq!(state.commit_lsn, 2);
    assert_eq!(state.wal_generation, 1);
    assert_eq!(state.base_lsn, 0);
    assert_eq!(state.archived_lsn, 0);
    state.validate().unwrap();
}

#[test]
fn shard_state_rejects_commit_before_checkpoint_budget_can_be_exceeded() {
    let mut state = ShardStateV1::new(identity()).unwrap();
    state.initialize_base([8; 32], 512, 1).unwrap();
    state.apply_commit(&record(0, 1, 1)).unwrap();

    let next = record(1, 1, 2);
    let encoded_len = next.logical_bytes().unwrap() as u64;
    state.wal_session_command_bytes = MAX_CHECKPOINT_GENERATION_BYTES - encoded_len + 1;
    let before = state.clone();
    let error = state.apply_commit(&next).unwrap_err();
    assert!(error.contains("session requires rotation"));
    assert_eq!(
        state, before,
        "rejected commit must not advance Region state"
    );

    state.wal_session_command_bytes = MAX_CHECKPOINT_GENERATION_BYTES - encoded_len;
    state.apply_commit(&next).unwrap();
    assert_eq!(
        state.wal_session_command_bytes,
        MAX_CHECKPOINT_GENERATION_BYTES
    );
}

#[test]
fn stream_key_components_are_bounded() {
    let valid = StreamKeyV1 {
        tenant_id: "t".repeat(255),
        db_id: "d".repeat(255),
        timeline_id: "l".repeat(255),
    };
    valid.validate().unwrap();
    let mut oversized = valid.clone();
    oversized.db_id.push('x');
    assert!(oversized.validate().unwrap_err().contains("db_id"));
    let mut empty = valid;
    empty.timeline_id.clear();
    assert!(empty.validate().unwrap_err().contains("timeline_id"));
}

#[test]
fn object_namespace_is_fixed_length_and_isolates_every_stream_component() {
    let mut longest = identity();
    longest.tenant_id = "t".repeat(255);
    longest.db_id = "d".repeat(255);
    longest.timeline_id = "l".repeat(255);
    longest.validate().unwrap();
    let namespace = stream_object_namespace(&longest);
    assert!(namespace.len() < 256);

    let mut changed_tenant = longest.clone();
    changed_tenant.tenant_id.replace_range(..1, "x");
    let mut changed_database = longest.clone();
    changed_database.db_id.replace_range(..1, "x");
    let mut changed_timeline = longest.clone();
    changed_timeline.timeline_id.replace_range(..1, "x");
    let namespaces = [
        namespace,
        stream_object_namespace(&changed_tenant),
        stream_object_namespace(&changed_database),
        stream_object_namespace(&changed_timeline),
    ];
    let unique = namespaces.iter().collect::<std::collections::BTreeSet<_>>();
    assert_eq!(unique.len(), namespaces.len());
}

#[test]
fn persistent_head_codec_preserves_wal_session_page_geometry() {
    let mut state = ShardStateV1::new(identity()).unwrap();
    state.initialize_base([1; 32], 4096, 1).unwrap();
    let encoded = state.encode_snapshot().unwrap();
    assert_eq!(ShardStateV1::decode_snapshot(&encoded).unwrap(), state);
}

#[test]
fn validated_wal_reuses_exact_wire_bytes_and_rejects_corruption() {
    use crate::formats::journal::{EventPayload, RegionEvent};
    for pages in [1, 16] {
        for with_client in [false, true] {
            let mut record = page_batch_record(identity(), pages);
            if with_client {
                record.client_request = Some(crate::model::request::RequestToken {
                    id: [1; 16],
                    digest: [2; 32],
                });
            }
            record.assign_request_identity().unwrap();
            let bytes = record.encode().unwrap();
            assert_eq!(WalTxnRecordV1::decode(&bytes).unwrap(), record);
            let digest = WalTxnRecordV1::encoded_position(&bytes).unwrap().1;
            let checked = ValidatedWalTxn::decode(&bytes, digest).unwrap();
            checked
                .validate_pages(|_, _| Err("unexpected delta".into()))
                .unwrap();
            assert_eq!(checked.record().commit_lsn, record.commit_lsn);
            assert_eq!(checked.encoded().as_ptr(), bytes.as_ptr());
            let event = RegionEvent {
                region_seq: 7,
                previous_digest: [3; 32],
                committed_at_micros: 123,
                payload: EventPayload::CommitWal {
                    command: bytes.clone(),
                },
            };
            assert_eq!(
                event.encode().unwrap(),
                RegionEvent::encode_validated_wal(7, [3; 32], 123, &checked).unwrap()
            );
            let mut old = ShardStateV1::new(record.identity.clone()).unwrap();
            old.initialize_base([9; 32], record.page_size, 1).unwrap();
            let mut fast = old.clone();
            old.apply_commit(&record.clone()).unwrap();
            fast.apply_validated_commit(&checked).unwrap();
            assert_eq!(old, fast);
            assert!(ValidatedWalTxn::decode(&bytes, [0; 32]).is_err());
            let mut corrupt = bytes.clone();
            *corrupt.last_mut().unwrap() ^= 1;
            assert!(ValidatedWalTxn::decode(&corrupt, digest).is_err());
            // Matching outer digest must not bypass the SQLite checksum checks.
            assert!(ValidatedWalTxn::decode(&corrupt, Fingerprint::digest(&corrupt)).is_err());
        }
    }
}

fn capture_bytes(record: &WalTxnRecordV1) -> Vec<u8> {
    let mut bytes = record.wal_header.to_vec();
    for frame in &record.frames {
        bytes.extend_from_slice(&frame.frame_header);
        bytes.extend_from_slice(&frame.page_bytes);
    }
    bytes
}

fn prepare_record<'a>(
    record: &WalTxnRecordV1,
    capture: &'a [u8],
) -> Result<PreparedWalTxn<'a>, String> {
    WalTxnRecordV1::prepare_capture(
        record.identity.clone(),
        record.writer_epoch,
        record.wal_generation,
        record.previous_lsn,
        record.commit_lsn,
        record.commit_timestamp_micros,
        record.start_frame,
        record.end_frame,
        record.page_size,
        record.db_size_after_commit,
        record.checksum_start,
        capture,
        record.client_request.clone(),
        &std::collections::BTreeMap::new(),
    )
}

#[test]
fn prepared_capture_matches_owned_wire_identity_and_borrows_pages() {
    let mut cases = vec![page_batch_record(identity(), 16)];
    for page_size in [512, 4096, 65536] {
        for start in [1, 3] {
            cases.push(record_with_page_size(start as u64 - 1, 2, start, page_size));
        }
    }
    for mut expected in cases {
        for with_client in [false, true] {
            expected.identity.placement_epoch = 7;
            expected.client_request = with_client.then_some(crate::model::request::RequestToken {
                id: [1; 16],
                digest: [2; 32],
            });
            expected.assign_request_identity().unwrap();
            let capture = capture_bytes(&expected);
            let (prepared, encoded) = prepare_record(&expected, &capture).unwrap().into_parts();
            assert_eq!(encoded, expected.encode().unwrap());
            assert_eq!(prepared.request_id, expected.request_id);
            assert_eq!(prepared.request_digest, expected.request_digest);
            assert_eq!(WalTxnRecordV1::decode(&encoded).unwrap(), expected);
            for (i, frame) in prepared.frames.iter().enumerate() {
                let offset = 32 + i * (24 + expected.page_size as usize) + 24;
                assert_eq!(frame.page_bytes.as_ptr(), capture[offset..].as_ptr());
            }
            let view = ValidatedWalTxn::decode(&encoded, expected.digest().unwrap()).unwrap();
            for (frame, offset) in view
                .record()
                .frames
                .iter()
                .zip(view.page_offsets().unwrap())
            {
                assert_eq!(
                    frame.page_bytes.as_ptr(),
                    encoded[offset as usize..].as_ptr()
                );
            }
            assert_eq!(
                WalTxnRecordV1::encoded_lsn(&encoded).unwrap(),
                expected.commit_lsn
            );
            assert_eq!(
                WalTxnRecordV1::encoded_position(&encoded).unwrap(),
                (expected.commit_lsn, expected.digest().unwrap())
            );
        }
    }
}

#[test]
fn prepared_and_borrowed_paths_reject_corruption_without_trusting_outer_digest() {
    let expected = page_batch_record(identity(), 16);
    let capture = capture_bytes(&expected);
    // Header checksum, frame checksum, page body, and final commit-size metadata.
    for offset in [
        24,
        32 + 16,
        32 + 24,
        capture.len() - (4096 + 24) + 4,
        capture.len() - 1,
    ] {
        let mut corrupt = capture.clone();
        corrupt[offset] ^= 1;
        // Compute checks structure only. Page corruption must be rejected by
        // the receiver even if Compute produced a new content fingerprint.
        if let Ok(prepared) = prepare_record(&expected, &corrupt) {
            let (_, bytes) = prepared.into_parts();
            assert!(
                ValidatedWalTxn::from_bytes(&bytes)
                    .and_then(|wal| wal.validate_pages(|_, _| Err("unexpected delta".into())))
                    .is_err(),
                "offset {offset}"
            );
        }
    }
    assert!(prepare_record(&expected, &capture[..capture.len() - 1]).is_err());
    let mut invalid_token = expected.clone();
    invalid_token.client_request = Some(crate::model::request::RequestToken {
        id: [0; 16],
        digest: [2; 32],
    });
    assert!(prepare_record(&invalid_token, &capture).is_err());
    let (_, encoded) = prepare_record(&expected, &capture).unwrap().into_parts();
    let first_page = expected.encoded_page_offsets().unwrap()[0] as usize;
    for offset in (first_page..encoded.len()).step_by(137) {
        let mut corrupt = encoded.clone();
        corrupt[offset] ^= 1;
        assert!(
            WalTxnRecordV1::decode(&corrupt).is_err(),
            "owned offset {offset}"
        );
        assert!(
            ValidatedWalTxn::decode(&corrupt, Fingerprint::digest(&corrupt)).is_err(),
            "borrowed offset {offset}"
        );
    }
    for cut in [0, 8, 24, encoded.len() - 1] {
        assert!(ValidatedWalTxn::from_bytes(&encoded[..cut]).is_err());
    }
    let mut trailing = encoded.clone();
    trailing.push(0);
    assert!(ValidatedWalTxn::from_bytes(&trailing).is_err());
    assert!(WalTxnRecordV1::encoded_lsn(&trailing).is_err());
    assert!(WalTxnRecordV1::encoded_lsn(&encoded[..24]).is_err());
    // Public mutable records must still validate on encode.
    let mut mutated = WalTxnRecordV1::decode(&encoded).unwrap();
    mutated.frames[0].page_bytes[0] ^= 1;
    assert!(mutated.encode().is_err());
}

// Physical I/O tests must use incompressible pages to retain their range and
// snapshot chunk geometry after introducing encoded page blocks.
pub(crate) fn noise_page(seed: u8, size: usize) -> Vec<u8> {
    let mut state = u64::from(seed) + 1;
    (0..size)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}
pub(crate) fn randomize_record(mut record: WalTxnRecordV1) -> WalTxnRecordV1 {
    let mut rolling = (record.checksum_start[0], record.checksum_start[1]);
    for frame in &mut record.frames {
        frame.page_bytes = noise_page(frame.page_bytes[0], record.page_size as usize);
        wal_checksum_update(&frame.frame_header[..8], false, &mut rolling).unwrap();
        wal_checksum_update(&frame.page_bytes, false, &mut rolling).unwrap();
        frame.frame_header[16..20].copy_from_slice(&rolling.0.to_be_bytes());
        frame.frame_header[20..24].copy_from_slice(&rolling.1.to_be_bytes());
    }
    record.checksum_end = [rolling.0, rolling.1];
    record.request_id = [0; 16];
    record.request_digest = [0; 32];
    record.assign_request_identity().unwrap();
    record
}
