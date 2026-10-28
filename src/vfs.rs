use crate::ffi;
use crate::store::{Runtime, MAX_WAL_BYTES};
use std::ffi::{c_char, c_int, c_void, CStr};
use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;
use std::ptr;
use std::slice;
use std::sync::Arc;

pub const VFS_NAME: &CStr = c"granatum";

struct VfsContext {
    parent: *mut ffi::sqlite3_vfs,
    runtime: Arc<Runtime>,
}

#[repr(C)]
struct RemoteFile {
    base: ffi::sqlite3_file,
    real: *mut ffi::sqlite3_file,
    context: *mut VfsContext,
    flags: c_int,
    page_file: *mut File,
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
    _context: Box<VfsContext>,
}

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

unsafe fn capture_commits(file: &mut RemoteFile) -> c_int {
    let methods = unsafe { file.methods() };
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
    if sqlite_size < 32 || sqlite_size as usize > MAX_WAL_BYTES {
        return ffi::SQLITE_IOERR_DATA;
    }
    let mut wal = vec![0_u8; sqlite_size as usize];
    let Some(read) = methods.xRead else {
        return ffi::SQLITE_IOERR_READ;
    };
    let rc = unsafe {
        read(
            file.real,
            wal.as_mut_ptr().cast::<c_void>(),
            wal.len() as c_int,
            0,
        )
    };
    if rc != ffi::SQLITE_OK {
        return rc;
    }
    let magic = u32::from_be_bytes(wal[0..4].try_into().unwrap());
    if magic != 0x377f_0682 && magic != 0x377f_0683 {
        return ffi::SQLITE_CORRUPT;
    }
    let mut page_size = u32::from_be_bytes(wal[8..12].try_into().unwrap());
    if page_size == 1 {
        page_size = 65_536;
    }
    if !(512..=65_536).contains(&page_size) || !page_size.is_power_of_two() {
        return ffi::SQLITE_CORRUPT;
    }
    let frame_size = 24_usize + page_size as usize;
    let frame_count = (wal.len() - 32) / frame_size;
    let big_endian = magic & 1 != 0;
    let mut checksum = (0_u32, 0_u32);
    wal_checksum(&wal[0..24], big_endian, &mut checksum);
    if checksum.0 != u32::from_be_bytes(wal[24..28].try_into().unwrap())
        || checksum.1 != u32::from_be_bytes(wal[28..32].try_into().unwrap())
    {
        return ffi::SQLITE_CORRUPT;
    }
    let runtime = unsafe { file.runtime() };
    let (last_frame, prior_salt, poisoned) = {
        let state = runtime.lock_state();
        (state.last_frame as usize, state.wal_salt, state.poisoned)
    };
    if poisoned {
        return ffi::SQLITE_IOERR;
    }
    if last_frame > frame_count {
        return ffi::SQLITE_IOERR_DATA;
    }
    if last_frame > 0 && prior_salt != wal[16..24] {
        return ffi::SQLITE_IOERR_DATA;
    }
    let start_frame = last_frame + 1;
    let mut last_commit = 0_usize;
    let mut last_db_pages = 0_u32;
    for index in 1..=frame_count {
        let offset = 32 + (index - 1) * frame_size;
        let frame = &wal[offset..offset + frame_size];
        if frame[8..16] != wal[16..24] {
            if index <= last_frame {
                return ffi::SQLITE_CORRUPT;
            }
            break;
        }
        wal_checksum(&frame[0..8], big_endian, &mut checksum);
        wal_checksum(&frame[24..], big_endian, &mut checksum);
        let frame_s1 = u32::from_be_bytes(frame[16..20].try_into().unwrap());
        let frame_s2 = u32::from_be_bytes(frame[20..24].try_into().unwrap());
        if checksum != (frame_s1, frame_s2) {
            if index <= last_frame {
                return ffi::SQLITE_CORRUPT;
            }
            break;
        }
        let db_pages = u32::from_be_bytes(frame[4..8].try_into().unwrap());
        if index >= start_frame && db_pages != 0 {
            last_commit = index;
            last_db_pages = db_pages;
        }
    }
    if last_commit == 0 {
        return ffi::SQLITE_OK;
    }
    let count = last_commit - start_frame + 1;
    let mut payload = Vec::with_capacity(32 + count * frame_size);
    payload.extend_from_slice(&wal[0..32]);
    payload.extend_from_slice(
        &wal[32 + (start_frame - 1) * frame_size..32 + last_commit * frame_size],
    );
    match runtime.append_record(
        start_frame as u32,
        last_commit as u32,
        page_size,
        last_db_pages,
        &payload,
    ) {
        Ok(()) => ffi::SQLITE_OK,
        Err(_) => {
            runtime.lock_state().poisoned = true;
            ffi::SQLITE_IOERR_FSYNC
        }
    }
}

unsafe extern "C" fn remote_close(file: *mut ffi::sqlite3_file) -> c_int {
    guarded(ffi::SQLITE_IOERR_CLOSE, || {
        let file = unsafe { RemoteFile::from_sqlite(file) };
        if !file.page_file.is_null() {
            unsafe { drop(Box::from_raw(file.page_file)) };
            file.page_file = ptr::null_mut();
        }
        if file.real.is_null() {
            return ffi::SQLITE_OK;
        }
        let rc = unsafe {
            (*(*file.real).pMethods)
                .xClose
                .map(|close| close(file.real))
                .unwrap_or(ffi::SQLITE_IOERR_CLOSE)
        };
        unsafe { ffi::sqlite3_free(file.real.cast::<c_void>()) };
        file.real = ptr::null_mut();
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
        if amount < 0 || offset < 0 || file.page_file.is_null() {
            return ffi::SQLITE_IOERR_READ;
        }
        let output = unsafe { slice::from_raw_parts_mut(buffer.cast::<u8>(), amount as usize) };
        let page = unsafe { &*file.page_file };
        let mut done = 0_usize;
        while done < output.len() {
            match page.read_at(&mut output[done..], offset as u64 + done as u64) {
                Ok(0) => {
                    output[done..].fill(0);
                    return ffi::SQLITE_IOERR_SHORT_READ;
                }
                Ok(read) => {
                    done += read;
                    let mut state = unsafe { file.runtime() }.lock_state();
                    state.remote_reads += 1;
                    state.remote_read_bytes += read as u64;
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => return ffi::SQLITE_IOERR_READ,
            }
        }
        ffi::SQLITE_OK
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
        if amount < 0 || offset < 0 {
            return ffi::SQLITE_IOERR_WRITE;
        }
        if file.is_main() {
            let runtime = unsafe { file.runtime() };
            if !runtime.lock_state().bootstrapping || file.page_file.is_null() {
                return ffi::SQLITE_IOERR_WRITE;
            }
            let input = unsafe { slice::from_raw_parts(buffer.cast::<u8>(), amount as usize) };
            match unsafe { &*file.page_file }.write_all_at(input, offset as u64) {
                Ok(()) => {
                    let mut state = runtime.lock_state();
                    state.bootstrap_main_writes += 1;
                    state.bootstrap_main_write_bytes += amount as u64;
                    ffi::SQLITE_OK
                }
                Err(_) => ffi::SQLITE_IOERR_WRITE,
            }
        } else {
            if file.is_wal() {
                let runtime = unsafe { file.runtime() };
                if runtime.lock_state().poisoned {
                    return ffi::SQLITE_IOERR_WRITE;
                }
                if offset as u64 + amount as u64 > MAX_WAL_BYTES as u64 {
                    return ffi::SQLITE_FULL;
                }
            }
            let rc = unsafe {
                file.methods()
                    .xWrite
                    .map(|write| write(file.real, buffer, amount, offset))
                    .unwrap_or(ffi::SQLITE_IOERR_WRITE)
            };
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
        if file.is_main() {
            if !unsafe { file.runtime() }.lock_state().bootstrapping || file.page_file.is_null() {
                return ffi::SQLITE_IOERR_TRUNCATE;
            }
            return unsafe { &*file.page_file }
                .set_len(size as u64)
                .map(|_| ffi::SQLITE_OK)
                .unwrap_or(ffi::SQLITE_IOERR_TRUNCATE);
        }
        if file.is_wal() && size == 0 && unsafe { file.runtime() }.lock_state().last_frame > 0 {
            return ffi::SQLITE_IOERR_TRUNCATE;
        }
        let rc = unsafe {
            file.methods()
                .xTruncate
                .map(|truncate| truncate(file.real, size))
                .unwrap_or(ffi::SQLITE_IOERR_TRUNCATE)
        };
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
            if !unsafe { file.runtime() }.lock_state().bootstrapping {
                return ffi::SQLITE_OK;
            }
            return unsafe { &*file.page_file }
                .sync_all()
                .map(|_| ffi::SQLITE_OK)
                .unwrap_or(ffi::SQLITE_IOERR_FSYNC);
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
            match unsafe { &*file.page_file }.metadata() {
                Ok(metadata) => {
                    unsafe { *size = metadata.len() as i64 };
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
        if file.is_main() && op == ffi::SQLITE_FCNTL_SIZE_HINT {
            let size = unsafe { *(argument.cast::<i64>()) };
            if unsafe { file.runtime() }.lock_state().bootstrapping {
                return unsafe { &*file.page_file }
                    .set_len(size as u64)
                    .map(|_| ffi::SQLITE_OK)
                    .unwrap_or(ffi::SQLITE_IOERR_TRUNCATE);
            }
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

unsafe extern "C" fn remote_device_characteristics(_: *mut ffi::sqlite3_file) -> c_int {
    0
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

unsafe extern "C" fn vfs_open(
    vfs: *mut ffi::sqlite3_vfs,
    name: ffi::sqlite3_filename,
    output: *mut ffi::sqlite3_file,
    flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    guarded(ffi::SQLITE_CANTOPEN, || {
        let context = unsafe { &mut *((*vfs).pAppData.cast::<VfsContext>()) };
        let file = output.cast::<RemoteFile>();
        unsafe { ptr::write_bytes(file, 0, 1) };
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
            context.runtime.lock_state().temp_opens += 1;
        }
        if flags & ffi::SQLITE_OPEN_MAIN_DB != 0 {
            let bootstrapping = context.runtime.lock_state().bootstrapping;
            let mut options = OpenOptions::new();
            options.read(true).write(true).create(bootstrapping);
            match options.open(&context.runtime.page_path) {
                Ok(page) => unsafe { (*file).page_file = Box::into_raw(Box::new(page)) },
                Err(_) => {
                    unsafe {
                        if let Some(close) = (*(*real).pMethods).xClose {
                            close(real);
                        }
                        ffi::sqlite3_free(real.cast::<c_void>());
                        (*file).real = ptr::null_mut();
                    }
                    return ffi::SQLITE_CANTOPEN;
                }
            }
        }
        unsafe { (*file).base.pMethods = &IO_METHODS };
        ffi::SQLITE_OK
    })
}

fn c_path(path: *const c_char) -> Option<&'static Path> {
    if path.is_null() {
        return None;
    }
    unsafe { CStr::from_ptr(path) }.to_str().ok().map(Path::new)
}

unsafe extern "C" fn vfs_delete(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    sync_dir: c_int,
) -> c_int {
    guarded(ffi::SQLITE_IOERR_DELETE, || {
        let context = unsafe { &mut *((*vfs).pAppData.cast::<VfsContext>()) };
        if let Some(path) = c_path(name) {
            if path == context.runtime.anchor_path {
                return ffi::SQLITE_READONLY;
            }
            if path.to_string_lossy().ends_with("-wal") {
                let state = context.runtime.lock_state();
                if state.applied_lsn < state.commit_lsn {
                    return ffi::SQLITE_IOERR_DELETE;
                }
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
        let context = unsafe { &mut *((*vfs).pAppData.cast::<VfsContext>()) };
        if c_path(name).is_some_and(|path| path == context.runtime.anchor_path) {
            unsafe { *result = c_int::from(context.runtime.page_path.exists()) };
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

impl RegisteredVfs {
    pub fn new(runtime: Arc<Runtime>) -> Result<Self, String> {
        let parent = unsafe { ffi::sqlite3_vfs_find(ptr::null()) };
        if parent.is_null() {
            return Err("SQLite default VFS not found".to_string());
        }
        let mut context = Box::new(VfsContext { parent, runtime });
        let mut vfs = Box::new(unsafe { *parent });
        vfs.zName = VFS_NAME.as_ptr();
        vfs.szOsFile = std::mem::size_of::<RemoteFile>() as c_int;
        vfs.pAppData = (&mut *context as *mut VfsContext).cast::<c_void>();
        vfs.xOpen = Some(vfs_open);
        vfs.xDelete = Some(vfs_delete);
        vfs.xAccess = Some(vfs_access);
        let rc = unsafe { ffi::sqlite3_vfs_register(&mut *vfs, 0) };
        if rc != ffi::SQLITE_OK {
            return Err(format!("sqlite3_vfs_register failed: {rc}"));
        }
        Ok(Self {
            vfs,
            _context: context,
        })
    }
}

impl Drop for RegisteredVfs {
    fn drop(&mut self) {
        unsafe {
            ffi::sqlite3_vfs_unregister(&mut *self.vfs);
        }
    }
}
