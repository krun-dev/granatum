use super::*;

fn wal_header(page_size: u32) -> ([u8; 32], ParsedWalHeader) {
    let mut header = [0_u8; 32];
    header[0..4].copy_from_slice(&0x377f_0682_u32.to_be_bytes());
    header[4..8].copy_from_slice(&3_007_000_u32.to_be_bytes());
    header[8..12].copy_from_slice(&page_size.to_be_bytes());
    header[12..16].copy_from_slice(&1_u32.to_be_bytes());
    header[16..24].copy_from_slice(&[11, 12, 13, 14, 15, 16, 17, 18]);
    let mut checksum = (0, 0);
    wal_checksum(&header[..24], false, &mut checksum);
    header[24..28].copy_from_slice(&checksum.0.to_be_bytes());
    header[28..32].copy_from_slice(&checksum.1.to_be_bytes());
    let parsed = parse_wal_header(&header).unwrap();
    (header, parsed)
}

fn wal_frame(
    header: ParsedWalHeader,
    checksum: &mut (u32, u32),
    page_no: u32,
    db_pages: u32,
    fill: u8,
) -> Vec<u8> {
    let mut frame = vec![fill; header.frame_size];
    frame[0..4].copy_from_slice(&page_no.to_be_bytes());
    frame[4..8].copy_from_slice(&db_pages.to_be_bytes());
    frame[8..16].copy_from_slice(&header.salt);
    wal_checksum(&frame[0..8], header.big_endian, checksum);
    wal_checksum(&frame[24..], header.big_endian, checksum);
    frame[16..20].copy_from_slice(&checksum.0.to_be_bytes());
    frame[20..24].copy_from_slice(&checksum.1.to_be_bytes());
    frame
}

#[test]
fn vfs_open_only_allows_the_runtime_main_database() {
    let main = Path::new("/runtime/compute/main.anchor");
    let wal = Path::new("/runtime/compute/main.anchor-wal");
    assert!(open_path_allowed(
        ffi::SQLITE_OPEN_MAIN_DB,
        Some(main),
        main,
        wal,
    ));
    assert!(!open_path_allowed(
        ffi::SQLITE_OPEN_MAIN_DB,
        Some(Path::new("/attached/other.db")),
        main,
        wal,
    ));
    assert!(!open_path_allowed(
        ffi::SQLITE_OPEN_MAIN_DB,
        None,
        main,
        wal,
    ));
    assert!(open_path_allowed(
        ffi::SQLITE_OPEN_WAL,
        Some(wal),
        main,
        wal,
    ));
    assert!(!open_path_allowed(
        ffi::SQLITE_OPEN_WAL,
        Some(Path::new("/attached/other.db-wal")),
        main,
        wal,
    ));
    assert!(!open_path_allowed(
        ffi::SQLITE_OPEN_MAIN_JOURNAL,
        Some(Path::new("/tmp/not-even-a-wal")),
        main,
        wal,
    ));
    assert!(open_path_allowed(ffi::SQLITE_OPEN_TEMP_DB, None, main, wal,));
}

#[test]
fn authoritative_remote_recovery_makes_main_and_wal_power_safe() {
    assert_eq!(
        device_characteristics(ffi::SQLITE_OPEN_MAIN_DB),
        ffi::SQLITE_IOCAP_POWERSAFE_OVERWRITE
    );
    assert_eq!(
        device_characteristics(ffi::SQLITE_OPEN_WAL),
        ffi::SQLITE_IOCAP_POWERSAFE_OVERWRITE
    );
    assert_eq!(device_characteristics(ffi::SQLITE_OPEN_TEMP_DB), 0);
}

#[test]
fn later_commit_decodes_from_only_the_new_wal_frames() {
    let (header_bytes, header) = wal_header(4096);
    let mut checksum = header.checksum;
    let first = wal_frame(header, &mut checksum, 1, 1, 0x31);
    let first_end = [checksum.0, checksum.1];
    let second = wal_frame(header, &mut checksum, 2, 2, 0x32);

    let initial = decode_new_wal_frames(&header_bytes, header, &first, 0, [0; 8], [0; 2])
        .unwrap()
        .unwrap();
    assert_eq!((initial.start_frame, initial.end_frame), (1, 1));
    assert_eq!(initial.payload.len(), 32 + header.frame_size);

    // Frame 1 is intentionally absent here. The persisted checksum/salt
    // endpoint is sufficient to validate and capture frame 2.
    let incremental =
        decode_new_wal_frames(&header_bytes, header, &second, 1, header.salt, first_end)
            .unwrap()
            .unwrap();
    assert_eq!((incremental.start_frame, incremental.end_frame), (2, 2));
    assert_eq!(incremental.payload.len(), 32 + header.frame_size);
    assert_eq!(&incremental.payload[32..], second.as_slice());
}

#[test]
fn capture_checks_physical_size_before_reading_the_written_tail() {
    let (header_bytes, header) = wal_header(512);
    let mut checksum = header.checksum;
    let frame = wal_frame(header, &mut checksum, 1, 1, 7);
    let mut wal = header_bytes.to_vec();
    wal.extend_from_slice(&frame);
    let written_end = wal.len();
    wal.extend_from_slice(&[0xff; 32]); // Retained bytes from an older WAL.
    let capture = WalCapture {
        written_end: written_end as u64,
        max_size: wal.len() as u64,
        last_frame: 0,
        prior_salt: [0; 8],
        prior_checksum: [0; 2],
    };
    let no_read = |_, _| -> Result<&[u8], c_int> { panic!("unexpected WAL read") };
    assert_eq!(capture.capture_tail(0, no_read), Ok(None));
    for size in [31, capture.written_end - 1, capture.max_size + 1] {
        assert_eq!(
            capture.capture_tail(size, no_read),
            Err(ffi::SQLITE_IOERR_DATA)
        );
    }
    let (offset, commit) = capture
        .capture_tail(wal.len() as u64, |offset, length| {
            let start = offset as usize;
            Ok(&wal[start..start + length])
        })
        .unwrap()
        .unwrap();
    assert_eq!(offset, 32);
    assert_eq!(commit.payload, wal[..written_end]);
}

#[test]
fn capture_read_range_is_constant_when_the_old_wal_grows() {
    let frame_size = 24 + 4096;
    let one_old_frame = new_wal_tail_range(32 + 2 * frame_size as u64, frame_size, 1)
        .unwrap()
        .unwrap();
    let many_old_frames = new_wal_tail_range(32 + 10_001 * frame_size as u64, frame_size, 10_000)
        .unwrap()
        .unwrap();

    assert_eq!(one_old_frame.1, frame_size);
    assert_eq!(many_old_frames.1, frame_size);
    assert_eq!(one_old_frame.0, (32 + frame_size) as i64);
    assert_eq!(many_old_frames.0, (32 + 10_000 * frame_size) as i64);
}

#[test]
fn capture_range_includes_a_partial_physical_frame_for_validation() {
    let frame_size = 24 + 4096;
    let range = new_wal_tail_range(32 + 2 * frame_size as u64 + 17, frame_size, 1)
        .unwrap()
        .unwrap();
    assert_eq!(range.0, (32 + frame_size) as i64);
    assert_eq!(range.1, frame_size + 17);
}

#[test]
fn capture_rejects_an_invalid_partial_frame_at_sync() {
    let (header_bytes, header) = wal_header(4096);
    let mut checksum = header.checksum;
    let committed = wal_frame(header, &mut checksum, 1, 1, 7);
    let mut tail = committed;
    tail.extend_from_slice(&[0xff; 17]);
    assert_eq!(
        decode_new_wal_frames(&header_bytes, header, &tail, 0, [0; 8], [0; 2]),
        Err(ffi::SQLITE_IOERR_DATA)
    );
}

#[test]
fn capture_synthesizes_sqlite_full_sync_padding_frame() {
    let (header_bytes, header) = wal_header(4096);
    let mut checksum = header.checksum;
    let committed = wal_frame(header, &mut checksum, 1, 1, 7);
    let padding = wal_frame(header, &mut checksum, 1, 1, 7);
    let mut tail = committed.clone();
    tail.extend_from_slice(&padding[..17]);

    let captured = decode_new_wal_frames(&header_bytes, header, &tail, 0, [0; 8], [0; 2])
        .unwrap()
        .unwrap();
    assert_eq!((captured.start_frame, captured.end_frame), (1, 2));
    assert_eq!(captured.payload.len(), 32 + 2 * header.frame_size);
    assert_eq!(
        &captured.payload[32 + header.frame_size..],
        padding.as_slice()
    );

    // SQLite writes the rest of the padding frame after xSync returns.
    // The next transaction starts from the synthesized checksum endpoint.
    let next = wal_frame(header, &mut checksum, 2, 2, 9);
    // `wal_frame` advanced the helper checksum to the next frame; decode
    // starts at the padding endpoint persisted by the previous capture.
    let padding_checksum = [
        u32::from_be_bytes(padding[16..20].try_into().unwrap()),
        u32::from_be_bytes(padding[20..24].try_into().unwrap()),
    ];
    let incremental = decode_new_wal_frames(
        &header_bytes,
        header,
        &next,
        2,
        header.salt,
        padding_checksum,
    )
    .unwrap()
    .unwrap();
    assert_eq!((incremental.start_frame, incremental.end_frame), (3, 3));
}

#[test]
fn poisoned_or_durable_wal_cannot_be_truncated_or_deleted() {
    assert_eq!(
        validate_wal_truncate(0, 1024, true, 0),
        Err(ffi::SQLITE_IOERR_TRUNCATE)
    );
    assert_eq!(
        validate_wal_truncate(2048, 1024, false, 0),
        Err(ffi::SQLITE_FULL)
    );
    assert_eq!(
        validate_wal_truncate(0, 1024, false, 1),
        Err(ffi::SQLITE_IOERR_TRUNCATE)
    );
    assert!(!wal_delete_allowed(true, 0, 0, 0));
    assert!(!wal_delete_allowed(false, 1, 1, 1));
    assert!(!wal_delete_allowed(false, 0, 0, 1));
    assert!(wal_delete_allowed(false, 0, 1, 1));
}

#[test]
fn incremental_capture_rejects_a_changed_salt() {
    let (header_bytes, header) = wal_header(4096);
    let mut checksum = header.checksum;
    let frame = wal_frame(header, &mut checksum, 1, 1, 7);
    assert_eq!(
        decode_new_wal_frames(
            &header_bytes,
            header,
            &frame,
            1,
            [99; 8],
            [checksum.0, checksum.1],
        ),
        Err(ffi::SQLITE_IOERR_DATA)
    );
}

#[test]
fn incremental_capture_fails_closed_on_a_corrupt_complete_frame() {
    let (header_bytes, header) = wal_header(4096);
    let mut checksum = header.checksum;
    let mut frame = wal_frame(header, &mut checksum, 1, 1, 7);
    frame[16] ^= 0x80;

    assert_eq!(
        decode_new_wal_frames(&header_bytes, header, &frame, 0, [0; 8], [0; 2]),
        Err(ffi::SQLITE_IOERR_DATA)
    );
}

#[test]
fn incremental_capture_allows_uncommitted_frames_but_trims_stale_post_commit_tail() {
    let (header_bytes, header) = wal_header(4096);
    let mut checksum = header.checksum;
    let uncommitted = wal_frame(header, &mut checksum, 1, 0, 1);
    assert_eq!(
        decode_new_wal_frames(&header_bytes, header, &uncommitted, 0, [0; 8], [0; 2],),
        Ok(None)
    );

    let mut checksum = header.checksum;
    let committed = wal_frame(header, &mut checksum, 1, 1, 2);
    let mut stale = wal_frame(header, &mut checksum, 2, 0, 3);
    stale[16] ^= 0x80;
    let mut tail = committed.clone();
    tail.extend_from_slice(&stale);
    let captured = decode_new_wal_frames(&header_bytes, header, &tail, 0, [0; 8], [0; 2])
        .unwrap()
        .unwrap();
    assert_eq!((captured.start_frame, captured.end_frame), (1, 1));
    assert_eq!(&captured.payload[32..], committed.as_slice());
}

#[test]
fn capture_rejects_multiple_sqlite_commits_in_one_sync_tail() {
    let (header_bytes, header) = wal_header(4096);
    let mut checksum = header.checksum;
    let first = wal_frame(header, &mut checksum, 1, 1, 1);
    let second = wal_frame(header, &mut checksum, 2, 2, 2);
    let mut tail = first;
    tail.extend_from_slice(&second);

    assert_eq!(
        decode_new_wal_frames(&header_bytes, header, &tail, 0, [0; 8], [0; 2]),
        Err(ffi::SQLITE_IOERR_DATA)
    );
}

#[test]
fn capture_accepts_complete_sqlite_full_sync_padding_frames() {
    let (header_bytes, header) = wal_header(4096);
    let mut checksum = header.checksum;
    let first = wal_frame(header, &mut checksum, 1, 1, 4);
    let second = wal_frame(header, &mut checksum, 1, 1, 4);
    let mut tail = first;
    tail.extend_from_slice(&second);

    let captured = decode_new_wal_frames(&header_bytes, header, &tail, 0, [0; 8], [0; 2])
        .unwrap()
        .unwrap();
    assert_eq!((captured.start_frame, captured.end_frame), (1, 2));
}

#[test]
fn wal_sync_captures_without_parent_fsync_and_temp_still_delegates() {
    use crate::runtime::engine::RuntimeConfig;
    unsafe extern "C" fn failed_sync(_: *mut ffi::sqlite3_file, _: c_int) -> c_int {
        ffi::SQLITE_IOERR_FSYNC
    }
    unsafe extern "C" fn failed_size(_: *mut ffi::sqlite3_file, _: *mut i64) -> c_int {
        ffi::SQLITE_IOERR_FSTAT
    }
    let root = std::env::temp_dir().join(format!("granatum-sync-callback-{}", std::process::id()));
    let config = RuntimeConfig::new_unsafe_local(
        crate::model::protocol::tests::record(0, 1, 1).identity,
        "sync-callback".into(),
    )
    .unwrap();
    let runtime = Arc::new(Runtime::open(&root, config).unwrap());
    let vfs = RegisteredVfs::new(runtime.clone()).unwrap();
    let mut methods: ffi::sqlite3_io_methods = unsafe { std::mem::zeroed() };
    methods.xSync = Some(failed_sync);
    methods.xFileSize = Some(failed_size);
    let mut real = ffi::sqlite3_file { pMethods: &methods };
    let mut main: RemoteFile = unsafe { std::mem::zeroed() };
    main.holds_wal_write_lock = true;
    let mut file = RemoteFile {
        base: ffi::sqlite3_file {
            pMethods: ptr::null(),
        },
        real: &mut real,
        context: &*vfs.context,
        flags: ffi::SQLITE_OPEN_WAL,
        main_handle: ptr::null_mut(),
        temp_size: 0,
        main_file: &raw const main,
        holds_wal_write_lock: false,
        wal_header_only: false,
        mmap_limit: 0,
        wal_written_end: 32 + 4120,
    };
    // FSTAT is emitted by capture_commits. Delegating xSync would return FSYNC
    // first, and bypassing the commit hook would incorrectly return OK.
    assert_eq!(
        unsafe { remote_sync(&mut file.base, 0) },
        ffi::SQLITE_IOERR_FSTAT
    );
    assert_eq!(runtime.status().wal_syncs, 1);
    file.flags = ffi::SQLITE_OPEN_TEMP_DB;
    assert_eq!(
        unsafe { remote_sync(&mut file.base, 0) },
        ffi::SQLITE_IOERR_FSYNC
    );
    drop(vfs);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn reused_physical_wal_does_not_amplify_capture_reads() {
    use crate::runtime::engine::RuntimeConfig;
    #[repr(C)]
    struct TestFile {
        base: ffi::sqlite3_file,
        bytes: Vec<u8>,
        read_bytes: usize,
    }
    unsafe extern "C" fn size(file: *mut ffi::sqlite3_file, out: *mut i64) -> c_int {
        unsafe { *out = (*file.cast::<TestFile>()).bytes.len() as i64 };
        ffi::SQLITE_OK
    }
    unsafe extern "C" fn read(
        file: *mut ffi::sqlite3_file,
        out: *mut c_void,
        amount: c_int,
        offset: i64,
    ) -> c_int {
        let file = unsafe { &mut *file.cast::<TestFile>() };
        let Some(bytes) = file
            .bytes
            .get(offset as usize..offset as usize + amount as usize)
        else {
            return ffi::SQLITE_IOERR_SHORT_READ;
        };
        unsafe { ptr::copy_nonoverlapping(bytes.as_ptr(), out.cast::<u8>(), bytes.len()) };
        file.read_bytes += bytes.len();
        ffi::SQLITE_OK
    }
    unsafe extern "C" fn write(
        file: *mut ffi::sqlite3_file,
        input: *const c_void,
        amount: c_int,
        offset: i64,
    ) -> c_int {
        let file = unsafe { &mut *file.cast::<TestFile>() };
        let bytes = unsafe { slice::from_raw_parts(input.cast::<u8>(), amount as usize) };
        file.bytes[offset as usize..offset as usize + bytes.len()].copy_from_slice(bytes);
        ffi::SQLITE_OK
    }
    let root = std::env::temp_dir().join(format!("granatum-capture-reuse-{}", std::process::id()));
    let config = RuntimeConfig::new_unsafe_local(
        crate::model::protocol::tests::record(0, 1, 1).identity,
        "capture-reuse".into(),
    )
    .unwrap();
    let runtime = Arc::new(Runtime::open(&root, config).unwrap());
    let vfs = RegisteredVfs::new(runtime.clone()).unwrap();
    let mut methods: ffi::sqlite3_io_methods = unsafe { std::mem::zeroed() };
    methods.xFileSize = Some(size);
    methods.xRead = Some(read);
    methods.xWrite = Some(write);
    let mut real = TestFile {
        base: ffi::sqlite3_file { pMethods: &methods },
        bytes: vec![0xa5; 64 * 1024 * 1024],
        read_bytes: 0,
    };
    let mut main: RemoteFile = unsafe { std::mem::zeroed() };
    main.holds_wal_write_lock = true;
    let mut file = RemoteFile {
        base: ffi::sqlite3_file {
            pMethods: ptr::null(),
        },
        real: &mut real.base,
        context: &*vfs.context,
        flags: ffi::SQLITE_OPEN_WAL,
        main_handle: ptr::null_mut(),
        temp_size: 0,
        main_file: &raw const main,
        holds_wal_write_lock: false,
        wal_header_only: false,
        mmap_limit: 0,
        wal_written_end: 0,
    };
    let (header_bytes, header) = wal_header(4096);
    let mut checksum = header.checksum;
    // A new header must also discard the high-water mark of abandoned writes.
    file.wal_written_end = real.bytes.len() as u64;
    assert_eq!(
        unsafe { remote_write(&mut file.base, header_bytes.as_ptr().cast(), 32, 0) },
        ffi::SQLITE_OK
    );
    assert_eq!(file.wal_written_end, 32);
    assert_eq!(unsafe { remote_sync(&mut file.base, 0) }, ffi::SQLITE_OK);
    assert_eq!(real.read_bytes, 0);
    for number in 1..=3 {
        let frame = wal_frame(header, &mut checksum, 1, 1, number as u8);
        let offset = 32 + (number - 1) * header.frame_size;
        assert_eq!(
            unsafe {
                remote_write(
                    &mut file.base,
                    frame.as_ptr().cast(),
                    frame.len() as c_int,
                    offset as i64,
                )
            },
            ffi::SQLITE_OK
        );
        assert_eq!(unsafe { remote_sync(&mut file.base, 0) }, ffi::SQLITE_OK);
        assert_eq!(runtime.lock_state().last_frame, number as u32);
        assert_eq!(real.read_bytes, number * (32 + header.frame_size));
        assert_eq!(file.wal_written_end, 0);
        // Repeated sync must not reread the retained physical tail either.
        assert_eq!(unsafe { remote_sync(&mut file.base, 0) }, ffi::SQLITE_OK);
        assert_eq!(real.read_bytes, number * (32 + header.frame_size));
    }
    assert_eq!(real.bytes.len(), 64 * 1024 * 1024);
    drop(vfs);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn wal_lock_handoff_captures_the_new_writers_commit() {
    // Simulate the OS releasing A and scheduling B before A's xShmLock returns.
    // The two MAIN files share one runtime, as concurrent D1 connections do.
    #[repr(C)]
    struct ParentFile {
        base: ffi::sqlite3_file,
        next_main: *mut ffi::sqlite3_file,
    }
    unsafe extern "C" fn handoff(
        real: *mut ffi::sqlite3_file,
        offset: c_int,
        count: c_int,
        flags: c_int,
    ) -> c_int {
        let next = unsafe { (*real.cast::<ParentFile>()).next_main };
        if flags & ffi::SQLITE_SHM_UNLOCK != 0 && !next.is_null() {
            return unsafe {
                remote_shm_lock(
                    next,
                    offset,
                    count,
                    ffi::SQLITE_SHM_EXCLUSIVE | ffi::SQLITE_SHM_LOCK,
                )
            };
        }
        ffi::SQLITE_OK
    }
    unsafe extern "C" fn failed_size(_: *mut ffi::sqlite3_file, _: *mut i64) -> c_int {
        ffi::SQLITE_IOERR_FSTAT
    }
    let root = std::env::temp_dir()
        .canonicalize()
        .unwrap()
        .join(format!("granatum-lock-handoff-{}", std::process::id()));
    let config = crate::runtime::engine::RuntimeConfig::new_unsafe_local(
        crate::model::protocol::tests::record(0, 1, 1).identity,
        "lock-handoff".into(),
    )
    .unwrap();
    let runtime = Arc::new(Runtime::open(&root, config).unwrap());
    let vfs = RegisteredVfs::new(runtime).unwrap();
    let mut methods: ffi::sqlite3_io_methods = unsafe { std::mem::zeroed() };
    methods.xShmLock = Some(handoff);
    methods.xFileSize = Some(failed_size);
    let parent = || ParentFile {
        base: ffi::sqlite3_file { pMethods: &methods },
        next_main: ptr::null_mut(),
    };
    let mut pb = parent();
    let main = |real: *mut ffi::sqlite3_file| {
        let mut f: RemoteFile = unsafe { std::mem::zeroed() };
        f.context = &*vfs.context;
        f.real = real;
        f.flags = ffi::SQLITE_OPEN_MAIN_DB;
        f
    };
    let mut b = main(&raw mut pb.base);
    let mut pa = ParentFile {
        next_main: &raw mut b.base,
        ..parent()
    };
    let mut a = main(&raw mut pa.base);
    let mut wal = main(&raw mut pb.base);
    wal.main_file = &raw const b;
    wal.flags = ffi::SQLITE_OPEN_WAL;
    wal.wal_written_end = 32 + 4120;
    let lock = ffi::SQLITE_SHM_EXCLUSIVE | ffi::SQLITE_SHM_LOCK;
    let unlock = ffi::SQLITE_SHM_EXCLUSIVE | ffi::SQLITE_SHM_UNLOCK;
    unsafe {
        assert_eq!(remote_shm_lock(&mut a.base, 0, 1, lock), ffi::SQLITE_OK);
        assert_eq!(remote_shm_lock(&mut a.base, 0, 1, unlock), ffi::SQLITE_OK);
        // The new writer must enter capture and propagate its failure to SQLite.
        assert_eq!(remote_sync(&mut wal.base, 0), ffi::SQLITE_IOERR_FSTAT);
        assert_eq!(remote_shm_lock(&mut b.base, 0, 1, unlock), ffi::SQLITE_OK);
        assert_eq!(remote_sync(&mut wal.base, 0), ffi::SQLITE_OK);
    }
    drop(vfs);
    std::fs::remove_dir_all(root).unwrap();
}
