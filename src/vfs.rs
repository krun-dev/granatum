use crate::ffi;
use crate::store::{AppendRecordError, PinnedBase, Runtime};
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::ptr;
use std::slice;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static NEXT_VFS_ID: AtomicU64 = AtomicU64::new(1);

struct VfsContext {
    parent: *mut ffi::sqlite3_vfs,
    runtime: Arc<Runtime>,
    main_path: PathBuf,
    wal_path: PathBuf,
}

#[repr(C)]
struct RemoteFile {
    base: ffi::sqlite3_file,
    real: *mut ffi::sqlite3_file,
    context: *const VfsContext,
    flags: c_int,
    pinned_base: *mut PinnedBase,
    temp_size: u64,
}

impl RemoteFile {
    unsafe fn from_sqlite<'a>(file: *mut ffi::sqlite3_file) -> &'a mut Self {
        unsafe { &mut *file.cast::<Self>() }
    }

    unsafe fn methods(&self) -> &'static ffi::sqlite3_io_methods {
        unsafe { &*(*self.real).pMethods }
    }

    fn is_main(&self) -> bool {
        self.flags & ffi::SQLITE_OPEN_MAIN_DB != 0
    }

    fn is_wal(&self) -> bool {
        self.flags & ffi::SQLITE_OPEN_WAL != 0
    }

    fn is_temp(&self) -> bool {
        self.flags
            & (ffi::SQLITE_OPEN_TEMP_DB
                | ffi::SQLITE_OPEN_TRANSIENT_DB
                | ffi::SQLITE_OPEN_TEMP_JOURNAL
                | ffi::SQLITE_OPEN_SUBJOURNAL)
            != 0
    }

    unsafe fn runtime(&self) -> &Runtime {
        unsafe { &(*self.context).runtime }
    }
}

pub struct RegisteredVfs {
    vfs: Box<ffi::sqlite3_vfs>,
    context: Box<VfsContext>,
    name: CString,
}

// Application-owned VFS fields and its name are immutable after registration;
// SQLite serializes its own pNext registry updates. pAppData points at a boxed
// context kept alive until the last Arc is dropped, and callbacks only take
// shared references to it.
unsafe impl Send for RegisteredVfs {}
unsafe impl Sync for RegisteredVfs {}

fn guarded(default: c_int, body: impl FnOnce() -> c_int) -> c_int {
    catch_unwind(AssertUnwindSafe(body)).unwrap_or(default)
}

fn wal_word(bytes: &[u8], big_endian: bool) -> u32 {
    if big_endian {
        u32::from_be_bytes(bytes[0..4].try_into().unwrap())
    } else {
        u32::from_le_bytes(bytes[0..4].try_into().unwrap())
    }
}

fn wal_checksum(bytes: &[u8], big_endian: bool, state: &mut (u32, u32)) {
    for chunk in bytes.as_chunks::<8>().0 {
        state.0 = state
            .0
            .wrapping_add(wal_word(&chunk[0..4], big_endian))
            .wrapping_add(state.1);
        state.1 = state
            .1
            .wrapping_add(wal_word(&chunk[4..8], big_endian))
            .wrapping_add(state.0);
    }
}

#[derive(Debug, Clone, Copy)]
struct ParsedWalHeader {
    page_size: u32,
    frame_size: usize,
    big_endian: bool,
    checksum: (u32, u32),
    salt: [u8; 8],
}

#[derive(Debug, PartialEq, Eq)]
struct CapturedCommit {
    start_frame: u32,
    end_frame: u32,
    page_size: u32,
    db_pages: u32,
    payload: Vec<u8>,
}

fn parse_wal_header(header: &[u8; 32]) -> Result<ParsedWalHeader, c_int> {
    let magic = u32::from_be_bytes(header[0..4].try_into().unwrap());
    if magic != 0x377f_0682 && magic != 0x377f_0683 {
        return Err(ffi::SQLITE_CORRUPT);
    }
    if u32::from_be_bytes(header[4..8].try_into().unwrap()) != 3_007_000 {
        return Err(ffi::SQLITE_CORRUPT);
    }
    let mut page_size = u32::from_be_bytes(header[8..12].try_into().unwrap());
    if page_size == 1 {
        page_size = 65_536;
    }
    if !(512..=65_536).contains(&page_size) || !page_size.is_power_of_two() {
        return Err(ffi::SQLITE_CORRUPT);
    }
    let big_endian = magic & 1 != 0;
    let mut checksum = (0_u32, 0_u32);
    wal_checksum(&header[0..24], big_endian, &mut checksum);
    if checksum.0 != u32::from_be_bytes(header[24..28].try_into().unwrap())
        || checksum.1 != u32::from_be_bytes(header[28..32].try_into().unwrap())
    {
        return Err(ffi::SQLITE_CORRUPT);
    }
    Ok(ParsedWalHeader {
        page_size,
        frame_size: 24 + page_size as usize,
        big_endian,
        checksum,
        salt: header[16..24].try_into().unwrap(),
    })
}

fn decode_new_wal_frames(
    header_bytes: &[u8; 32],
    header: ParsedWalHeader,
    tail: &[u8],
    last_frame: u32,
    prior_salt: [u8; 8],
    prior_checksum: [u32; 2],
) -> Result<Option<CapturedCommit>, c_int> {
    if last_frame > 0 && prior_salt != header.salt {
        return Err(ffi::SQLITE_IOERR_DATA);
    }
    let mut checksum = if last_frame == 0 {
        header.checksum
    } else {
        (prior_checksum[0], prior_checksum[1])
    };
    let mut committed_new_frames = 0_usize;
    let mut last_db_pages = 0_u32;
    let mut commit_template: Option<Vec<u8>> = None;
    let full_bytes = tail.len() / header.frame_size * header.frame_size;
    let partial = &tail[full_bytes..];
    let mut stopped_at_stale_tail = false;
    for (index, frame) in tail[..full_bytes]
        .chunks_exact(header.frame_size)
        .enumerate()
    {
        if frame[8..16] != header.salt {
            if committed_new_frames == 0 {
                return Err(ffi::SQLITE_IOERR_DATA);
            }
            stopped_at_stale_tail = true;
            break;
        }
        let mut next_checksum = checksum;
        wal_checksum(&frame[0..8], header.big_endian, &mut next_checksum);
        wal_checksum(&frame[24..], header.big_endian, &mut next_checksum);
        let stored = (
            u32::from_be_bytes(frame[16..20].try_into().unwrap()),
            u32::from_be_bytes(frame[20..24].try_into().unwrap()),
        );
        if next_checksum != stored {
            if committed_new_frames == 0 {
                return Err(ffi::SQLITE_IOERR_DATA);
            }
            stopped_at_stale_tail = true;
            break;
        }
        checksum = next_checksum;
        let db_pages = u32::from_be_bytes(frame[4..8].try_into().unwrap());
        if db_pages != 0 {
            if let Some(template) = &commit_template {
                // FULL synchronous mode may repeat the final commit frame to
                // cross a sector boundary before xSync. Checksums differ along
                // the chain, but the logical frame and page must be identical.
                if frame[..16] != template[..16] || frame[24..] != template[24..] {
                    return Err(ffi::SQLITE_IOERR_DATA);
                }
            } else {
                commit_template = Some(frame.to_vec());
                last_db_pages = db_pages;
            }
            committed_new_frames = index + 1;
        } else if committed_new_frames != 0 {
            // A valid non-padding frame after a commit marker would merge two
            // SQLite transactions into one Granatum LSN.
            return Err(ffi::SQLITE_IOERR_DATA);
        }
    }
    let mut normalized_tail = tail[..full_bytes].to_vec();
    if !partial.is_empty() && !stopped_at_stale_tail {
        let template = commit_template.ok_or(ffi::SQLITE_IOERR_DATA)?;
        let mut padding = template;
        let mut padding_checksum = checksum;
        wal_checksum(&padding[0..8], header.big_endian, &mut padding_checksum);
        wal_checksum(&padding[24..], header.big_endian, &mut padding_checksum);
        padding[16..20].copy_from_slice(&padding_checksum.0.to_be_bytes());
        padding[20..24].copy_from_slice(&padding_checksum.1.to_be_bytes());
        if partial != &padding[..partial.len()] {
            return Err(ffi::SQLITE_IOERR_DATA);
        }
        normalized_tail.extend_from_slice(&padding);
        committed_new_frames = committed_new_frames
            .checked_add(1)
            .ok_or(ffi::SQLITE_IOERR_DATA)?;
    }
    if committed_new_frames == 0 {
        return Ok(None);
    }
    let end_frame = last_frame
        .checked_add(u32::try_from(committed_new_frames).map_err(|_| ffi::SQLITE_IOERR_DATA)?)
        .ok_or(ffi::SQLITE_IOERR_DATA)?;
    let committed_bytes = committed_new_frames
        .checked_mul(header.frame_size)
        .ok_or(ffi::SQLITE_IOERR_DATA)?;
    let mut payload = Vec::with_capacity(32 + committed_bytes);
    payload.extend_from_slice(header_bytes);
    payload.extend_from_slice(&normalized_tail[..committed_bytes]);
    Ok(Some(CapturedCommit {
        start_frame: last_frame.checked_add(1).ok_or(ffi::SQLITE_IOERR_DATA)?,
        end_frame,
        page_size: header.page_size,
        db_pages: last_db_pages,
        payload,
    }))
}

unsafe fn capture_commits(file: &mut RemoteFile) -> c_int {
    let methods = unsafe { file.methods() };
    let runtime = unsafe { file.runtime() };
    let mut sqlite_size = 0_i64;
    let Some(file_size) = methods.xFileSize else {
        return ffi::SQLITE_IOERR_FSTAT;
    };
    let rc = unsafe { file_size(file.real, &mut sqlite_size) };
    if rc != ffi::SQLITE_OK {
        return rc;
    }
    if sqlite_size == 0 {
        return ffi::SQLITE_OK;
    }
    if sqlite_size < 32 || sqlite_size as u64 > runtime.max_compute_wal_bytes() {
        return ffi::SQLITE_IOERR_DATA;
    }
    let Some(read) = methods.xRead else {
        return ffi::SQLITE_IOERR_READ;
    };
    let mut header = [0_u8; 32];
    let rc = unsafe {
        read(
            file.real,
            header.as_mut_ptr().cast::<c_void>(),
            header.len() as c_int,
            0,
        )
    };
    if rc != ffi::SQLITE_OK {
        return rc;
    }
    let parsed_header = match parse_wal_header(&header) {
        Ok(header) => header,
        Err(rc) => return rc,
    };
    let (last_frame, prior_salt, prior_checksum, poisoned) = {
        let state = runtime.lock_state();
        (
            state.last_frame,
            state.wal_salt,
            state.checksum_end,
            state.poisoned,
        )
    };
    if poisoned {
        return ffi::SQLITE_IOERR;
    }
    let Some((tail_offset, tail_len)) =
        (match new_wal_tail_range(sqlite_size as u64, parsed_header.frame_size, last_frame) {
            Ok(range) => range,
            Err(rc) => return rc,
        })
    else {
        return ffi::SQLITE_OK;
    };
    let mut tail = vec![0_u8; tail_len];
    let rc = unsafe {
        read(
            file.real,
            tail.as_mut_ptr().cast::<c_void>(),
            tail.len() as c_int,
            tail_offset,
        )
    };
    if rc != ffi::SQLITE_OK {
        return rc;
    }

    let captured = match decode_new_wal_frames(
        &header,
        parsed_header,
        &tail,
        last_frame,
        prior_salt,
        prior_checksum,
    ) {
        Ok(Some(captured)) => captured,
        Ok(None) => return ffi::SQLITE_OK,
        Err(rc) => return rc,
    };
    match runtime.append_record(
        captured.start_frame,
        captured.end_frame,
        captured.page_size,
        captured.db_pages,
        &captured.payload,
    ) {
        Ok(()) => ffi::SQLITE_OK,
        Err(error @ AppendRecordError::CheckpointRequired { .. }) => {
            eprintln!(
                "granatum: durable WAL append needs a management checkpoint for frames {}..={}: {error}",
                captured.start_frame, captured.end_frame
            );
            ffi::SQLITE_FULL
        }
        Err(error @ AppendRecordError::Fatal(_)) => {
            eprintln!(
                "granatum: durable WAL append failed for frames {}..={}: {error}",
                captured.start_frame, captured.end_frame
            );
            runtime.lock_state().poisoned = true;
            ffi::SQLITE_IOERR_FSYNC
        }
    }
}

fn new_wal_tail_range(
    sqlite_size: u64,
    frame_size: usize,
    last_frame: u32,
) -> Result<Option<(i64, usize)>, c_int> {
    if sqlite_size < 32 || frame_size == 0 {
        return Err(ffi::SQLITE_IOERR_DATA);
    }
    let wal_body = sqlite_size - 32;
    let physical_frames = wal_body / frame_size as u64;
    if u64::from(last_frame) > physical_frames {
        return Err(ffi::SQLITE_IOERR_DATA);
    }
    let offset = 32_u64
        .checked_add(
            u64::from(last_frame)
                .checked_mul(frame_size as u64)
                .ok_or(ffi::SQLITE_IOERR_DATA)?,
        )
        .ok_or(ffi::SQLITE_IOERR_DATA)?;
    let length = sqlite_size
        .checked_sub(offset)
        .and_then(|value| usize::try_from(value).ok())
        .ok_or(ffi::SQLITE_IOERR_DATA)?;
    if length == 0 {
        return Ok(None);
    }
    if length > c_int::MAX as usize {
        return Err(ffi::SQLITE_IOERR_DATA);
    }
    Ok(Some((
        i64::try_from(offset).map_err(|_| ffi::SQLITE_IOERR_DATA)?,
        length,
    )))
}

fn validate_wal_truncate(
    size: u64,
    max_size: u64,
    poisoned: bool,
    last_frame: u32,
) -> Result<(), c_int> {
    if size > max_size {
        return Err(ffi::SQLITE_FULL);
    }
    if poisoned || (size == 0 && last_frame > 0) {
        return Err(ffi::SQLITE_IOERR_TRUNCATE);
    }
    Ok(())
}

fn wal_delete_allowed(poisoned: bool, last_frame: u32, applied_lsn: u64, commit_lsn: u64) -> bool {
    !poisoned && last_frame == 0 && applied_lsn >= commit_lsn
}

unsafe extern "C" fn remote_close(file: *mut ffi::sqlite3_file) -> c_int {
    guarded(ffi::SQLITE_IOERR_CLOSE, || {
        let file = unsafe { RemoteFile::from_sqlite(file) };
        if file.real.is_null() {
            return ffi::SQLITE_OK;
        }
        let rc = unsafe {
            (*(*file.real).pMethods)
                .xClose
                .map(|close| close(file.real))
                .unwrap_or(ffi::SQLITE_IOERR_CLOSE)
        };
        if file.temp_size > 0 {
            unsafe { file.runtime() }.release_temp_file(file.temp_size);
            file.temp_size = 0;
        }
        unsafe { ffi::sqlite3_free(file.real.cast::<c_void>()) };
        file.real = ptr::null_mut();
        if !file.pinned_base.is_null() {
            unsafe { drop(Box::from_raw(file.pinned_base)) };
            file.pinned_base = ptr::null_mut();
            unsafe { file.runtime() }.release_main_base();
        }
        rc
    })
}

unsafe extern "C" fn remote_read(
    file: *mut ffi::sqlite3_file,
    buffer: *mut c_void,
    amount: c_int,
    offset: i64,
) -> c_int {
    guarded(ffi::SQLITE_IOERR_READ, || {
        let file = unsafe { RemoteFile::from_sqlite(file) };
        if !file.is_main() {
            let rc = unsafe {
                file.methods()
                    .xRead
                    .map(|read| read(file.real, buffer, amount, offset))
                    .unwrap_or(ffi::SQLITE_IOERR_READ)
            };
            if rc == ffi::SQLITE_OK && file.is_temp() {
                let mut state = unsafe { file.runtime() }.lock_state();
                state.temp_reads += 1;
                state.temp_read_bytes += amount as u64;
            }
            return rc;
        }
        if amount < 0
            || offset < 0
            || file.pinned_base.is_null()
            || (amount > 0 && buffer.is_null())
        {
            return ffi::SQLITE_IOERR_READ;
        }
        if amount == 0 {
            return ffi::SQLITE_OK;
        }
        let output = unsafe { slice::from_raw_parts_mut(buffer.cast::<u8>(), amount as usize) };
        match unsafe { file.runtime() }.read_main_at(
            unsafe { &*file.pinned_base },
            offset as u64,
            output,
        ) {
            Ok(outcome) if outcome.short_read => ffi::SQLITE_IOERR_SHORT_READ,
            Ok(_) => ffi::SQLITE_OK,
            Err(error) => {
                eprintln!(
                    "granatum: remote main read failed at offset {offset} for {amount} bytes: {error}"
                );
                ffi::SQLITE_IOERR_READ
            }
        }
    })
}

unsafe extern "C" fn remote_write(
    file: *mut ffi::sqlite3_file,
    buffer: *const c_void,
    amount: c_int,
    offset: i64,
) -> c_int {
    guarded(ffi::SQLITE_IOERR_WRITE, || {
        let file = unsafe { RemoteFile::from_sqlite(file) };
        if amount < 0 || offset < 0 || (amount > 0 && buffer.is_null()) {
            return ffi::SQLITE_IOERR_WRITE;
        }
        if file.is_main() {
            ffi::SQLITE_READONLY
        } else {
            let end = match (offset as u64).checked_add(amount as u64) {
                Some(end) => end,
                None => return ffi::SQLITE_FULL,
            };
            if file.is_wal() {
                let runtime = unsafe { file.runtime() };
                if runtime.lock_state().poisoned {
                    return ffi::SQLITE_IOERR_WRITE;
                }
                if end > runtime.max_compute_wal_bytes() {
                    return ffi::SQLITE_FULL;
                }
            }
            let temp_resize = if file.is_temp() {
                let old_size = file.temp_size;
                let new_size = old_size.max(end);
                if unsafe { file.runtime() }
                    .resize_temp_file(old_size, new_size)
                    .is_err()
                {
                    return ffi::SQLITE_FULL;
                }
                Some((old_size, new_size))
            } else {
                None
            };
            let rc = unsafe {
                file.methods()
                    .xWrite
                    .map(|write| write(file.real, buffer, amount, offset))
                    .unwrap_or(ffi::SQLITE_IOERR_WRITE)
            };
            if let Some((old_size, new_size)) = temp_resize {
                if rc == ffi::SQLITE_OK {
                    file.temp_size = new_size;
                } else {
                    let _ = unsafe { file.runtime() }.resize_temp_file(new_size, old_size);
                }
            }
            if rc == ffi::SQLITE_OK {
                let mut state = unsafe { file.runtime() }.lock_state();
                if file.is_wal() {
                    state.wal_writes += 1;
                    state.wal_write_bytes += amount as u64;
                } else if file.is_temp() {
                    state.temp_writes += 1;
                    state.temp_write_bytes += amount as u64;
                }
            }
            rc
        }
    })
}

unsafe extern "C" fn remote_truncate(file: *mut ffi::sqlite3_file, size: i64) -> c_int {
    guarded(ffi::SQLITE_IOERR_TRUNCATE, || {
        let file = unsafe { RemoteFile::from_sqlite(file) };
        if size < 0 {
            return ffi::SQLITE_IOERR_TRUNCATE;
        }
        if file.is_main() {
            return ffi::SQLITE_READONLY;
        }
        if file.is_wal() {
            let runtime = unsafe { file.runtime() };
            let state = runtime.lock_state();
            if let Err(rc) = validate_wal_truncate(
                size as u64,
                runtime.max_compute_wal_bytes(),
                state.poisoned,
                state.last_frame,
            ) {
                return rc;
            }
        }
        let temp_resize = if file.is_temp() {
            let old_size = file.temp_size;
            let new_size = size as u64;
            if unsafe { file.runtime() }
                .resize_temp_file(old_size, new_size)
                .is_err()
            {
                return ffi::SQLITE_FULL;
            }
            Some((old_size, new_size))
        } else {
            None
        };
        let rc = unsafe {
            file.methods()
                .xTruncate
                .map(|truncate| truncate(file.real, size))
                .unwrap_or(ffi::SQLITE_IOERR_TRUNCATE)
        };
        if let Some((old_size, new_size)) = temp_resize {
            if rc == ffi::SQLITE_OK {
                file.temp_size = new_size;
            } else {
                let _ = unsafe { file.runtime() }.resize_temp_file(new_size, old_size);
            }
        }
        if rc == ffi::SQLITE_OK && file.is_wal() {
            unsafe { file.runtime() }.lock_state().wal_truncates += 1;
        }
        rc
    })
}

unsafe extern "C" fn remote_sync(file: *mut ffi::sqlite3_file, flags: c_int) -> c_int {
    guarded(ffi::SQLITE_IOERR_FSYNC, || {
        let file = unsafe { RemoteFile::from_sqlite(file) };
        if file.is_main() {
            return ffi::SQLITE_OK;
        }
        let rc = unsafe {
            file.methods()
                .xSync
                .map(|sync| sync(file.real, flags))
                .unwrap_or(ffi::SQLITE_IOERR_FSYNC)
        };
        if rc != ffi::SQLITE_OK || !file.is_wal() {
            return rc;
        }
        unsafe { file.runtime() }.lock_state().wal_syncs += 1;
        unsafe { capture_commits(file) }
    })
}

unsafe extern "C" fn remote_file_size(file: *mut ffi::sqlite3_file, size: *mut i64) -> c_int {
    guarded(ffi::SQLITE_IOERR_FSTAT, || {
        let file = unsafe { RemoteFile::from_sqlite(file) };
        if file.is_main() {
            if file.pinned_base.is_null() {
                return ffi::SQLITE_IOERR_FSTAT;
            }
            match i64::try_from(Runtime::pinned_main_logical_size(unsafe {
                &*file.pinned_base
            })) {
                Ok(value) => {
                    unsafe { *size = value };
                    ffi::SQLITE_OK
                }
                Err(_) => ffi::SQLITE_IOERR_FSTAT,
            }
        } else {
            unsafe {
                file.methods()
                    .xFileSize
                    .map(|file_size| file_size(file.real, size))
                    .unwrap_or(ffi::SQLITE_IOERR_FSTAT)
            }
        }
    })
}

macro_rules! delegate_file_method {
    ($name:ident($($arg:ident: $ty:ty),*) -> $result:ty, $field:ident, $default:expr) => {
        unsafe extern "C" fn $name(file: *mut ffi::sqlite3_file, $($arg: $ty),*) -> $result {
            guarded($default, || {
                let file = unsafe { RemoteFile::from_sqlite(file) };
                unsafe { file.methods().$field.map(|method| method(file.real, $($arg),*)).unwrap_or($default) }
            })
        }
    };
}

delegate_file_method!(
    remote_lock(level: c_int) -> c_int,
    xLock,
    ffi::SQLITE_IOERR_LOCK
);
delegate_file_method!(
    remote_unlock(level: c_int) -> c_int,
    xUnlock,
    ffi::SQLITE_IOERR_UNLOCK
);
delegate_file_method!(
    remote_reserved(result: *mut c_int) -> c_int,
    xCheckReservedLock,
    ffi::SQLITE_IOERR_CHECKRESERVEDLOCK
);

unsafe extern "C" fn remote_file_control(
    file: *mut ffi::sqlite3_file,
    op: c_int,
    argument: *mut c_void,
) -> c_int {
    guarded(ffi::SQLITE_IOERR, || {
        let file = unsafe { RemoteFile::from_sqlite(file) };
        // SIZE_HINT is only an allocation hint. Ignoring it prevents the
        // parent VFS from preallocating disk outside Granatum's page/TEMP
        // accounting; real TEMP growth is charged by xWrite/xTruncate.
        if (file.is_main() || file.is_wal() || file.is_temp())
            && matches!(
                op,
                ffi::SQLITE_FCNTL_SIZE_HINT | ffi::SQLITE_FCNTL_CHUNK_SIZE
            )
        {
            return ffi::SQLITE_OK;
        }
        if file.is_main() && op == ffi::SQLITE_FCNTL_MMAP_SIZE {
            unsafe { *(argument.cast::<i64>()) = 0 };
            return ffi::SQLITE_OK;
        }
        unsafe {
            file.methods()
                .xFileControl
                .map(|method| method(file.real, op, argument))
                .unwrap_or(ffi::SQLITE_NOTFOUND)
        }
    })
}

unsafe extern "C" fn remote_sector_size(file: *mut ffi::sqlite3_file) -> c_int {
    guarded(0, || {
        let file = unsafe { RemoteFile::from_sqlite(file) };
        unsafe {
            file.methods()
                .xSectorSize
                .map(|method| method(file.real))
                .unwrap_or(0)
        }
    })
}

fn device_characteristics(flags: c_int) -> c_int {
    if flags & (ffi::SQLITE_OPEN_MAIN_DB | ffi::SQLITE_OPEN_WAL) != 0 {
        // The local main/WAL files are disposable scratch: after a crash they
        // are rebuilt from Region Raft plus S3 before SQLite opens them. This
        // makes power-safe overwrite a truthful property of the logical VFS
        // even if the local filesystem itself tears a sector, and prevents
        // SQLite FULL mode from inserting sector-padding commit frames.
        ffi::SQLITE_IOCAP_POWERSAFE_OVERWRITE
    } else {
        0
    }
}

unsafe extern "C" fn remote_device_characteristics(file: *mut ffi::sqlite3_file) -> c_int {
    guarded(0, || {
        let file = unsafe { RemoteFile::from_sqlite(file) };
        device_characteristics(file.flags)
    })
}

delegate_file_method!(
    remote_shm_map(region: c_int, size: c_int, extend: c_int, output: *mut *mut c_void) -> c_int,
    xShmMap,
    ffi::SQLITE_IOERR_SHMMAP
);
delegate_file_method!(
    remote_shm_lock(offset: c_int, count: c_int, flags: c_int) -> c_int,
    xShmLock,
    ffi::SQLITE_IOERR_SHMLOCK
);

unsafe extern "C" fn remote_shm_barrier(file: *mut ffi::sqlite3_file) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let file = unsafe { RemoteFile::from_sqlite(file) };
        if let Some(barrier) = unsafe { file.methods() }.xShmBarrier {
            unsafe { barrier(file.real) };
        }
    }));
}

delegate_file_method!(
    remote_shm_unmap(delete_flag: c_int) -> c_int,
    xShmUnmap,
    ffi::SQLITE_IOERR_SHMMAP
);

unsafe extern "C" fn remote_fetch(
    _: *mut ffi::sqlite3_file,
    _: i64,
    _: c_int,
    output: *mut *mut c_void,
) -> c_int {
    unsafe { *output = ptr::null_mut() };
    ffi::SQLITE_OK
}

unsafe extern "C" fn remote_unfetch(_: *mut ffi::sqlite3_file, _: i64, _: *mut c_void) -> c_int {
    ffi::SQLITE_OK
}

static IO_METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 3,
    xClose: Some(remote_close),
    xRead: Some(remote_read),
    xWrite: Some(remote_write),
    xTruncate: Some(remote_truncate),
    xSync: Some(remote_sync),
    xFileSize: Some(remote_file_size),
    xLock: Some(remote_lock),
    xUnlock: Some(remote_unlock),
    xCheckReservedLock: Some(remote_reserved),
    xFileControl: Some(remote_file_control),
    xSectorSize: Some(remote_sector_size),
    xDeviceCharacteristics: Some(remote_device_characteristics),
    xShmMap: Some(remote_shm_map),
    xShmLock: Some(remote_shm_lock),
    xShmBarrier: Some(remote_shm_barrier),
    xShmUnmap: Some(remote_shm_unmap),
    xFetch: Some(remote_fetch),
    xUnfetch: Some(remote_unfetch),
};

unsafe extern "C" fn vfs_full_pathname(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    output_len: c_int,
    output: *mut c_char,
) -> c_int {
    guarded(ffi::SQLITE_CANTOPEN, || {
        let context = unsafe { &*((*vfs).pAppData.cast::<VfsContext>()) };
        unsafe {
            (*context.parent)
                .xFullPathname
                .map(|full_path| full_path(context.parent, name, output_len, output))
                .unwrap_or(ffi::SQLITE_CANTOPEN)
        }
    })
}

unsafe fn vfs_context<'a>(vfs: *mut ffi::sqlite3_vfs) -> &'a VfsContext {
    unsafe { &*((*vfs).pAppData.cast::<VfsContext>()) }
}

unsafe extern "C" fn vfs_dl_open(vfs: *mut ffi::sqlite3_vfs, name: *const c_char) -> *mut c_void {
    catch_unwind(AssertUnwindSafe(|| {
        let context = unsafe { vfs_context(vfs) };
        unsafe { (*context.parent).xDlOpen }
            .map(|open| unsafe { open(context.parent, name) })
            .unwrap_or(ptr::null_mut())
    }))
    .unwrap_or(ptr::null_mut())
}

unsafe extern "C" fn vfs_dl_error(vfs: *mut ffi::sqlite3_vfs, length: c_int, output: *mut c_char) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let context = unsafe { vfs_context(vfs) };
        if let Some(error) = unsafe { (*context.parent).xDlError } {
            unsafe { error(context.parent, length, output) };
        }
    }));
}

unsafe extern "C" fn vfs_dl_sym(
    vfs: *mut ffi::sqlite3_vfs,
    handle: *mut c_void,
    symbol: *const c_char,
) -> ffi::sqlite3_syscall_ptr {
    catch_unwind(AssertUnwindSafe(|| {
        let context = unsafe { vfs_context(vfs) };
        unsafe { (*context.parent).xDlSym }
            .and_then(|lookup| unsafe { lookup(context.parent, handle, symbol) })
    }))
    .unwrap_or(None)
}

unsafe extern "C" fn vfs_dl_close(vfs: *mut ffi::sqlite3_vfs, handle: *mut c_void) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let context = unsafe { vfs_context(vfs) };
        if let Some(close) = unsafe { (*context.parent).xDlClose } {
            unsafe { close(context.parent, handle) };
        }
    }));
}

unsafe extern "C" fn vfs_randomness(
    vfs: *mut ffi::sqlite3_vfs,
    length: c_int,
    output: *mut c_char,
) -> c_int {
    guarded(0, || {
        let context = unsafe { vfs_context(vfs) };
        unsafe { (*context.parent).xRandomness }
            .map(|randomness| unsafe { randomness(context.parent, length, output) })
            .unwrap_or(0)
    })
}

unsafe extern "C" fn vfs_sleep(vfs: *mut ffi::sqlite3_vfs, micros: c_int) -> c_int {
    guarded(0, || {
        let context = unsafe { vfs_context(vfs) };
        unsafe { (*context.parent).xSleep }
            .map(|sleep| unsafe { sleep(context.parent, micros) })
            .unwrap_or(0)
    })
}

unsafe extern "C" fn vfs_current_time(vfs: *mut ffi::sqlite3_vfs, output: *mut f64) -> c_int {
    guarded(ffi::SQLITE_IOERR, || {
        let context = unsafe { vfs_context(vfs) };
        unsafe { (*context.parent).xCurrentTime }
            .map(|current_time| unsafe { current_time(context.parent, output) })
            .unwrap_or(ffi::SQLITE_IOERR)
    })
}

unsafe extern "C" fn vfs_get_last_error(
    vfs: *mut ffi::sqlite3_vfs,
    length: c_int,
    output: *mut c_char,
) -> c_int {
    guarded(0, || {
        let context = unsafe { vfs_context(vfs) };
        unsafe { (*context.parent).xGetLastError }
            .map(|get_error| unsafe { get_error(context.parent, length, output) })
            .unwrap_or(0)
    })
}

unsafe extern "C" fn vfs_current_time_i64(
    vfs: *mut ffi::sqlite3_vfs,
    output: *mut ffi::sqlite3_int64,
) -> c_int {
    guarded(ffi::SQLITE_IOERR, || {
        let context = unsafe { vfs_context(vfs) };
        unsafe { (*context.parent).xCurrentTimeInt64 }
            .map(|current_time| unsafe { current_time(context.parent, output) })
            .unwrap_or(ffi::SQLITE_IOERR)
    })
}

unsafe extern "C" fn vfs_set_system_call(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    function: ffi::sqlite3_syscall_ptr,
) -> c_int {
    guarded(ffi::SQLITE_NOTFOUND, || {
        let context = unsafe { vfs_context(vfs) };
        unsafe { (*context.parent).xSetSystemCall }
            .map(|set| unsafe { set(context.parent, name, function) })
            .unwrap_or(ffi::SQLITE_NOTFOUND)
    })
}

unsafe extern "C" fn vfs_get_system_call(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
) -> ffi::sqlite3_syscall_ptr {
    catch_unwind(AssertUnwindSafe(|| {
        let context = unsafe { vfs_context(vfs) };
        unsafe { (*context.parent).xGetSystemCall }
            .and_then(|get| unsafe { get(context.parent, name) })
    }))
    .unwrap_or(None)
}

unsafe extern "C" fn vfs_next_system_call(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
) -> *const c_char {
    catch_unwind(AssertUnwindSafe(|| {
        let context = unsafe { vfs_context(vfs) };
        unsafe { (*context.parent).xNextSystemCall }
            .map(|next| unsafe { next(context.parent, name) })
            .unwrap_or(ptr::null())
    }))
    .unwrap_or(ptr::null())
}

fn open_path_allowed(
    flags: c_int,
    candidate: Option<&Path>,
    main_path: &Path,
    wal_path: &Path,
) -> bool {
    if flags & (ffi::SQLITE_OPEN_MAIN_JOURNAL | ffi::SQLITE_OPEN_SUPER_JOURNAL) != 0 {
        return false;
    }
    if flags & ffi::SQLITE_OPEN_MAIN_DB != 0 && candidate != Some(main_path) {
        return false;
    }
    if flags & ffi::SQLITE_OPEN_WAL != 0 && candidate != Some(wal_path) {
        return false;
    }
    true
}

unsafe extern "C" fn vfs_open(
    vfs: *mut ffi::sqlite3_vfs,
    name: ffi::sqlite3_filename,
    output: *mut ffi::sqlite3_file,
    flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    guarded(ffi::SQLITE_CANTOPEN, || {
        let context = unsafe { &*((*vfs).pAppData.cast::<VfsContext>()) };
        let file = output.cast::<RemoteFile>();
        unsafe { ptr::write_bytes(file, 0, 1) };
        let path = unsafe { c_path_buf(name) };
        if !open_path_allowed(
            flags,
            path.as_deref(),
            &context.main_path,
            &context.wal_path,
        ) {
            return ffi::SQLITE_CANTOPEN;
        }
        unsafe {
            (*file).context = context;
            (*file).flags = flags;
        }
        let real = unsafe { ffi::sqlite3_malloc64((*context.parent).szOsFile as u64) }
            .cast::<ffi::sqlite3_file>();
        if real.is_null() {
            return ffi::SQLITE_NOMEM;
        }
        unsafe { ptr::write_bytes(real.cast::<u8>(), 0, (*context.parent).szOsFile as usize) };
        unsafe { (*file).real = real };
        let rc = unsafe {
            (*context.parent)
                .xOpen
                .map(|open| open(context.parent, name, real, flags, out_flags))
                .unwrap_or(ffi::SQLITE_CANTOPEN)
        };
        if rc != ffi::SQLITE_OK {
            unsafe { ffi::sqlite3_free(real.cast::<c_void>()) };
            unsafe { (*file).real = ptr::null_mut() };
            return rc;
        }
        if unsafe { (*file).is_temp() } {
            let mut size = 0_i64;
            let size_rc = unsafe {
                (*(*file).real)
                    .pMethods
                    .as_ref()
                    .and_then(|methods| methods.xFileSize)
            }
            .map(|file_size| unsafe { file_size((*file).real, &mut size) })
            .unwrap_or(ffi::SQLITE_IOERR_FSTAT);
            if size_rc != ffi::SQLITE_OK
                || size < 0
                || context.runtime.resize_temp_file(0, size as u64).is_err()
            {
                unsafe {
                    (*(*file).real)
                        .pMethods
                        .as_ref()
                        .and_then(|methods| methods.xClose)
                }
                .map(|close| unsafe { close((*file).real) });
                unsafe { ffi::sqlite3_free((*file).real.cast::<c_void>()) };
                unsafe { (*file).real = ptr::null_mut() };
                return if size_rc == ffi::SQLITE_OK {
                    ffi::SQLITE_FULL
                } else {
                    size_rc
                };
            }
            unsafe { (*file).temp_size = size as u64 };
            context.runtime.lock_state().temp_opens += 1;
        }
        if flags & ffi::SQLITE_OPEN_MAIN_DB != 0 {
            let pinned = context.runtime.pin_main_base();
            unsafe { (*file).pinned_base = Box::into_raw(Box::new(pinned)) };
        }
        unsafe { (*file).base.pMethods = &IO_METHODS };
        ffi::SQLITE_OK
    })
}

unsafe fn c_path_buf(path: *const c_char) -> Option<PathBuf> {
    if path.is_null() {
        return None;
    }
    let bytes = unsafe { CStr::from_ptr(path) }.to_bytes().to_vec();
    Some(PathBuf::from(std::ffi::OsString::from_vec(bytes)))
}

unsafe extern "C" fn vfs_delete(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    sync_dir: c_int,
) -> c_int {
    guarded(ffi::SQLITE_IOERR_DELETE, || {
        let context = unsafe { &*((*vfs).pAppData.cast::<VfsContext>()) };
        let Some(path) = (unsafe { c_path_buf(name) }) else {
            return ffi::SQLITE_IOERR_DELETE;
        };
        let path = match parent_full_path(context.parent, &path) {
            Ok(path) => path,
            Err(_) => return ffi::SQLITE_IOERR_DELETE,
        };
        if path == context.main_path {
            return ffi::SQLITE_READONLY;
        }
        if path == context.wal_path {
            let state = context.runtime.lock_state();
            if !wal_delete_allowed(
                state.poisoned,
                state.last_frame,
                state.applied_lsn,
                state.commit_lsn,
            ) {
                return ffi::SQLITE_IOERR_DELETE;
            }
        }
        unsafe {
            (*context.parent)
                .xDelete
                .map(|delete| delete(context.parent, name, sync_dir))
                .unwrap_or(ffi::SQLITE_IOERR_DELETE)
        }
    })
}

unsafe extern "C" fn vfs_access(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    flags: c_int,
    result: *mut c_int,
) -> c_int {
    guarded(ffi::SQLITE_IOERR_ACCESS, || {
        let context = unsafe { &*((*vfs).pAppData.cast::<VfsContext>()) };
        let Some(path) = (unsafe { c_path_buf(name) }) else {
            return ffi::SQLITE_IOERR_ACCESS;
        };
        let path = match parent_full_path(context.parent, &path) {
            Ok(path) => path,
            Err(_) => return ffi::SQLITE_IOERR_ACCESS,
        };
        if path == context.main_path {
            unsafe { *result = 1 };
            return ffi::SQLITE_OK;
        }
        unsafe {
            (*context.parent)
                .xAccess
                .map(|access| access(context.parent, name, flags, result))
                .unwrap_or(ffi::SQLITE_IOERR_ACCESS)
        }
    })
}

fn parent_full_path(parent: *mut ffi::sqlite3_vfs, path: &Path) -> Result<PathBuf, String> {
    let input = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| "database path contains NUL".to_string())?;
    let n_out = unsafe { (*parent).mxPathname }
        .checked_add(1)
        .filter(|length| *length > 1)
        .ok_or_else(|| "SQLite parent VFS has an invalid maximum pathname".to_string())?;
    let mut output = vec![0_u8; n_out as usize];
    let full_path = unsafe { (*parent).xFullPathname }
        .ok_or_else(|| "SQLite parent VFS has no xFullPathname".to_string())?;
    let rc = unsafe {
        full_path(
            parent,
            input.as_ptr(),
            n_out,
            output.as_mut_ptr().cast::<c_char>(),
        )
    };
    if rc != ffi::SQLITE_OK {
        return Err(format!("SQLite parent VFS xFullPathname failed: {rc}"));
    }
    // Keep the CStr construction bounded even if a non-conforming parent VFS
    // forgets to terminate a successful result.
    *output.last_mut().unwrap() = 0;
    let bytes = unsafe { CStr::from_ptr(output.as_ptr().cast::<c_char>()) }
        .to_bytes()
        .to_vec();
    if bytes.is_empty() {
        return Err("SQLite parent VFS returned an empty full pathname".to_string());
    }
    Ok(PathBuf::from(std::ffi::OsString::from_vec(bytes)))
}

fn path_with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut value = path.as_os_str().to_os_string();
    value.push(suffix);
    PathBuf::from(value)
}

impl RegisteredVfs {
    pub fn new(runtime: Arc<Runtime>) -> Result<Self, String> {
        let parent = unsafe { ffi::sqlite3_vfs_find(ptr::null()) };
        if parent.is_null() {
            return Err("SQLite default VFS not found".to_string());
        }
        let id = NEXT_VFS_ID
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .map_err(|_| "exhausted per-process SQLite VFS identifiers".to_string())?;
        let name = CString::new(format!("granatum-{}-{id}", std::process::id()))
            .map_err(|_| "generated VFS name contains NUL".to_string())?;
        // SQLite passes xOpen the canonical name produced by the selected
        // VFS's xFullPathname. Store the parent VFS's canonical spelling once
        // so a second MAIN_DB (for example through ATTACH) fails closed.
        let main_path = parent_full_path(parent, &runtime.anchor_path)?;
        let wal_path = path_with_suffix(&main_path, "-wal");
        let mut context = Box::new(VfsContext {
            parent,
            runtime,
            main_path,
            wal_path,
        });
        let mut vfs = Box::new(unsafe { *parent });
        vfs.zName = name.as_ptr();
        vfs.szOsFile = std::mem::size_of::<RemoteFile>() as c_int;
        vfs.pAppData = (&mut *context as *mut VfsContext).cast::<c_void>();
        vfs.xOpen = Some(vfs_open);
        vfs.xDelete = Some(vfs_delete);
        vfs.xAccess = Some(vfs_access);
        vfs.xFullPathname = Some(vfs_full_pathname);
        // Every inherited callback must receive the actual parent VFS, never
        // Granatum's wrapper/pAppData. This keeps the wrapper correct even if
        // the configured default VFS uses its application data.
        vfs.xDlOpen = Some(vfs_dl_open);
        vfs.xDlError = Some(vfs_dl_error);
        vfs.xDlSym = Some(vfs_dl_sym);
        vfs.xDlClose = Some(vfs_dl_close);
        vfs.xRandomness = Some(vfs_randomness);
        vfs.xSleep = Some(vfs_sleep);
        vfs.xCurrentTime = Some(vfs_current_time);
        vfs.xGetLastError = Some(vfs_get_last_error);
        vfs.xCurrentTimeInt64 = Some(vfs_current_time_i64);
        vfs.xSetSystemCall = Some(vfs_set_system_call);
        vfs.xGetSystemCall = Some(vfs_get_system_call);
        vfs.xNextSystemCall = Some(vfs_next_system_call);
        let rc = unsafe { ffi::sqlite3_vfs_register(&mut *vfs, 0) };
        if rc != ffi::SQLITE_OK {
            return Err(format!("sqlite3_vfs_register failed: {rc}"));
        }
        Ok(Self { vfs, context, name })
    }

    pub fn name(&self) -> &CStr {
        &self.name
    }

    pub fn runtime(&self) -> &Arc<Runtime> {
        &self.context.runtime
    }
}

impl Drop for RegisteredVfs {
    fn drop(&mut self) {
        unsafe {
            ffi::sqlite3_vfs_unregister(&mut *self.vfs);
        }
    }
}

#[cfg(test)]
mod tests {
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
    fn capture_read_range_is_constant_when_the_old_wal_grows() {
        let frame_size = 24 + 4096;
        let one_old_frame = new_wal_tail_range(32 + 2 * frame_size as u64, frame_size, 1)
            .unwrap()
            .unwrap();
        let many_old_frames =
            new_wal_tail_range(32 + 10_001 * frame_size as u64, frame_size, 10_000)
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
}
