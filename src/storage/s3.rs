use crate::storage::objects::ObjectStore;
use opendal::blocking::Operator as BlockingOperator;
use opendal::options::WriteOptions;
use opendal::services::S3;
use opendal::{BytesRange, ErrorKind, Operator};
use std::collections::HashMap;
use std::env;
use std::fmt;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::thread;
use std::time::Duration;
mod transport;

const RETRY_DELAYS_MS: [u64; 5] = [50, 100, 200, 400, 800];
const MAX_READ_RACE_RETRIES: usize = 3;
const SMALL_DIRECT_GET_LIMIT: u64 = 1024 * 1024;
const MAX_CAS_ETAG_ENTRIES: usize = 1024;

struct StoreInner {
    namespace: String,
    // Drop the blocking operator before the runtime it uses.
    op: BlockingOperator,
    cas_etags: Mutex<HashMap<String, (Vec<u8>, String)>>,
    _runtime: tokio::runtime::Runtime,
}

static STORE_POOL: OnceLock<Mutex<HashMap<[u8; 32], Weak<StoreInner>>>> = OnceLock::new();

/// Cloneable OpenDAL S3 client used by immutable archives and recovery.
/// Credentials are never retained in Debug output or persisted in local state.
#[derive(Clone)]
pub struct S3Store {
    inner: Arc<StoreInner>,
}

impl fmt::Debug for S3Store {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("S3Store").finish_non_exhaustive()
    }
}

impl S3Store {
    #[cfg(feature = "benchmarks")]
    pub fn benchmark_http_stats() -> serde_json::Value {
        let counts = transport::counters();
        serde_json::json!({"get":counts[0],"head":counts[1],"put":counts[2],"post":counts[3],
            "delete":counts[4],"other":counts[5],"http_errors":counts[6],"transport_errors":counts[7]})
    }

    pub fn from_env() -> Result<Self, String> {
        opendal::install_default();
        let bucket = required_env("S3_BUCKET")?;
        let region = env::var("S3_REGION").unwrap_or_else(|_| "us-east-1".to_string());
        let object_root = env::var("S3_ROOT").unwrap_or_else(|_| "granatum".to_string());
        let endpoint = env::var("S3_ENDPOINT").ok();
        let virtual_host_style = match env::var("S3_VIRTUAL_HOST_STYLE").as_deref() {
            Ok("true") => true,
            Ok("false") | Err(env::VarError::NotPresent) => false,
            _ => return Err("S3_VIRTUAL_HOST_STYLE must be true or false".into()),
        };
        let credentials = match (
            env::var("S3_ACCESS_KEY_ID").ok(),
            env::var("S3_SECRET_ACCESS_KEY").ok(),
        ) {
            (Some(access_key), Some(secret_key)) => Some((access_key, secret_key)),
            (None, None) => None,
            _ => {
                return Err(
                    "S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY must be set together".to_string(),
                );
            }
        };
        let mut fingerprint = crate::model::objects::Fingerprint::new();
        for value in [
            bucket.as_bytes(),
            region.as_bytes(),
            object_root.as_bytes(),
            endpoint.as_deref().unwrap_or("").as_bytes(),
            if virtual_host_style {
                b"virtual".as_slice()
            } else {
                b"path".as_slice()
            },
            credentials
                .as_ref()
                .map(|value| value.0.as_str())
                .unwrap_or("")
                .as_bytes(),
            credentials
                .as_ref()
                .map(|value| value.1.as_str())
                .unwrap_or("")
                .as_bytes(),
        ] {
            fingerprint.update((value.len() as u64).to_be_bytes());
            fingerprint.update(value);
        }
        let fingerprint: [u8; 32] = fingerprint.finalize();
        let pool = STORE_POOL.get_or_init(|| Mutex::new(HashMap::new()));
        if let Some(inner) = pool
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&fingerprint)
            .and_then(Weak::upgrade)
        {
            return Ok(Self { inner });
        }
        let namespace = serde_json::to_string(&(&endpoint, &region, &bucket, &object_root))
            .map_err(|e| e.to_string())?;
        let mut builder = S3::default()
            .bucket(&bucket)
            .region(&region)
            .root(&object_root);
        if let Some(endpoint) = endpoint {
            builder = builder.endpoint(&endpoint);
        }
        if virtual_host_style {
            builder = builder.enable_virtual_host_style();
        }
        if let Some((access_key, secret_key)) = credentials {
            builder = builder
                .access_key_id(&access_key)
                .secret_access_key(&secret_key);
        }

        let workers =
            std::thread::available_parallelism().map_or(4, |count| count.get().clamp(4, 16));
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .thread_name("granatum-s3")
            .enable_all()
            .build()
            .map_err(|error| format!("create OpenDAL runtime: {error}"))?;
        let op = {
            let _guard = runtime.enter();
            let asynchronous = Operator::new(builder)
                .map_err(|error| format!("build OpenDAL S3 operator: {error}"))?
                .with_context(opendal::OperationContext::new().with_http_transport(
                    opendal::HttpTransporter::new(transport::ConditionalTransport::default()),
                ))
                .layer(opendal::layers::TimeoutLayer::new());
            BlockingOperator::new(asynchronous)
                .map_err(|error| format!("build blocking OpenDAL operator: {error}"))?
        };
        let capability = op.info().capability();
        if !capability.stat
            || !capability.read
            || !capability.write
            || !capability.write_with_if_match
            || !capability.read_with_if_match
            || !capability.write_with_if_not_exists
        {
            return Err(
                "configured OpenDAL backend must support stat, read, write, and write_with_if_not_exists"
                    .to_string(),
            );
        }
        let inner = Arc::new(StoreInner {
            namespace,
            op,
            cas_etags: Mutex::new(HashMap::new()),
            _runtime: runtime,
        });
        pool.lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(fingerprint, Arc::downgrade(&inner));
        Ok(Self { inner })
    }

    fn retry_temporary<T>(
        &self,
        mut operation: impl FnMut() -> Result<T, opendal::Error>,
    ) -> Result<T, opendal::Error> {
        let mut delays = RETRY_DELAYS_MS.into_iter();
        loop {
            match operation() {
                Err(error) if error.is_temporary() => match delays.next() {
                    Some(delay_ms) => thread::sleep(Duration::from_millis(delay_ms)),
                    None => return Err(error),
                },
                result => return result,
            }
        }
    }

    /// Read at most `max_bytes` with a bounded suffix GET. For larger limits,
    /// check the size with HEAD first to keep oversized objects off the data path.
    pub fn read_bounded(&self, key: &str, max_bytes: u64) -> Result<Vec<u8>, String> {
        self.read_bounded_inner(key, max_bytes, None, false)?
            .ok_or_else(|| format!("OpenDAL GET {key}: object disappeared"))
    }

    pub fn read_optional_bounded(
        &self,
        key: &str,
        max_bytes: u64,
    ) -> Result<Option<Vec<u8>>, String> {
        self.read_bounded_inner(key, max_bytes, None, true)
    }

    /// Read an immutable object whose exact content length is specified by
    /// its parent metadata. `max_bytes` is a schema limit, not merely a hint.
    pub fn read_exact(
        &self,
        key: &str,
        expected_bytes: u64,
        max_bytes: u64,
    ) -> Result<Vec<u8>, String> {
        if expected_bytes > max_bytes {
            return Err(format!(
                "OpenDAL GET {key}: declared object size {expected_bytes} exceeds limit {max_bytes}"
            ));
        }
        self.read_bounded_inner(key, max_bytes, Some(expected_bytes), false)?
            .ok_or_else(|| format!("OpenDAL GET {key}: object disappeared"))
    }

    /// A bounded stream prevents an ignored Range response from materializing a Segment.
    pub fn read_range_exact(
        &self,
        key: &str,
        object_size: u64,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, String> {
        crate::support::rotation::measure_read(
            crate::support::rotation::Read::S3Range,
            || self.read_range_untraced(key, object_size, offset, length),
            Vec::len,
        )
    }
    fn read_range_untraced(
        &self,
        key: &str,
        object_size: u64,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, String> {
        self.read_range_budget(
            key,
            object_size,
            offset,
            length,
            crate::formats::journal::MAX_FOOTER_BYTES as u64,
        )
    }
    fn read_range_budget(
        &self,
        key: &str,
        object_size: u64,
        offset: u64,
        length: u64,
        budget: u64,
    ) -> Result<Vec<u8>, String> {
        use std::io::Read;
        let end = offset.checked_add(length).ok_or("S3 range overflow")?;
        if length == 0 || end > object_size || length > budget {
            return Err("S3 range is outside its immutable object or read budget".into());
        }
        self.retry_temporary(|| {
            let reader = self.inner.op.reader(key)?;
            let mut stream = reader.into_std_read(offset..end)?;
            let mut bytes = Vec::with_capacity(length as usize);
            stream
                .by_ref()
                .take(length + 1)
                .read_to_end(&mut bytes)
                .map_err(buffered_read_error)?;
            if bytes.len() as u64 != length {
                return Err(opendal::Error::new(
                    ErrorKind::Unexpected,
                    "short/ignored S3 range response",
                ));
            }
            Ok(bytes)
        })
        .map_err(|e| format!("OpenDAL Range GET {key}: {e}"))
    }

    fn read_bounded_inner(
        &self,
        key: &str,
        max_bytes: u64,
        expected_bytes: Option<u64>,
        optional: bool,
    ) -> Result<Option<Vec<u8>>, String> {
        crate::support::rotation::measure_read(
            crate::support::rotation::Read::S3Object,
            || self.read_bounded_untraced(key, max_bytes, expected_bytes, optional),
            |bytes| bytes.as_ref().map_or(0, Vec::len),
        )
    }
    fn read_bounded_untraced(
        &self,
        key: &str,
        max_bytes: u64,
        expected_bytes: Option<u64>,
        optional: bool,
    ) -> Result<Option<Vec<u8>>, String> {
        // When the caller already knows the exact immutable length (> 0),
        // fetch directly with a single bounded suffix GET of expected + 1 bytes
        // instead of issuing a separate HEAD + GET pair.
        if let Some(expected) = expected_bytes.filter(|&size| size > 0 && size <= max_bytes) {
            let probe = checked_range_end(expected)?;
            let bytes = match self.retry_temporary(|| {
                let reader = self.inner.op.reader(key)?;
                reader.read(BytesRange::suffix(probe))
            }) {
                Ok(buffer) => buffer.to_vec(),
                Err(error) if optional_not_found(optional, &error) => return Ok(None),
                Err(error) => return Err(format!("OpenDAL bounded GET {key}: {error}")),
            };
            let observed = u64::try_from(bytes.len())
                .map_err(|_| format!("OpenDAL GET {key}: response length overflow"))?;
            validate_content_length(key, observed, max_bytes, Some(expected))?;
            return Ok(Some(bytes));
        }
        let range_end = checked_range_end(max_bytes)?;
        // For small bounded reads (<= 1 MiB, e.g. ArchiveCommit, RecoveryRoot,
        // pointers), skip HEAD and issue a single bounded suffix GET of
        // `max_bytes + 1` bytes. Only fall back to HEAD on RangeNotSatisfied
        // (empty 0-byte object).
        if expected_bytes.is_none() && max_bytes <= SMALL_DIRECT_GET_LIMIT {
            match self.retry_temporary(|| {
                let reader = self.inner.op.reader(key)?;
                reader.read(BytesRange::suffix(range_end))
            }) {
                Ok(buffer) => {
                    let bytes = buffer.to_vec();
                    let observed = u64::try_from(bytes.len())
                        .map_err(|_| format!("OpenDAL GET {key}: response length overflow"))?;
                    if observed > max_bytes {
                        return Err(format!(
                            "OpenDAL GET {key}: object exceeds read limit {max_bytes}"
                        ));
                    }
                    return Ok(Some(bytes));
                }
                Err(error) if optional_not_found(optional, &error) => return Ok(None),
                Err(error) if error.kind() == ErrorKind::RangeNotSatisfied => {
                    // Empty (0-byte) objects reject suffix ranges with 416;
                    // fall through to HEAD verification below.
                }
                Err(error) => return Err(format!("OpenDAL bounded GET {key}: {error}")),
            }
        }
        for attempt in 0..MAX_READ_RACE_RETRIES {
            let metadata = match self.retry_temporary(|| self.inner.op.stat(key)) {
                Ok(metadata) => metadata,
                Err(error) if optional_not_found(optional, &error) => return Ok(None),
                Err(error) => return Err(format!("OpenDAL HEAD {key}: {error}")),
            };
            let content_length = metadata.content_length();
            validate_content_length(key, content_length, max_bytes, expected_bytes)?;
            if content_length == 0 {
                // Length zero uniquely determines the complete object. Avoid
                // issuing `Range: bytes=0-0`, which S3 correctly rejects for
                // an empty object.
                return Ok(Some(Vec::new()));
            }

            // OpenDAL treats a forward bounded range as exact and rejects a
            // normal EOF before `range_end`. A suffix range is explicitly
            // `min(range_end, object_size)`: every accepted object is no
            // larger than max, while a concurrent oversized replacement
            // still returns max + 1 bytes and is rejected below.
            let bytes = match self.retry_temporary(|| {
                let reader = self.inner.op.reader(key)?;
                reader.read(BytesRange::suffix(range_end))
            }) {
                Ok(buffer) => buffer.to_vec(),
                Err(error) if optional_not_found(optional, &error) => return Ok(None),
                Err(error) => return Err(format!("OpenDAL bounded GET {key}: {error}")),
            };
            let observed = u64::try_from(bytes.len())
                .map_err(|_| format!("OpenDAL GET {key}: response length overflow"))?;
            if observed > max_bytes {
                return Err(format!(
                    "OpenDAL GET {key}: object exceeds read limit {max_bytes}"
                ));
            }
            if observed == content_length && expected_bytes.is_none_or(|size| size == observed) {
                return Ok(Some(bytes));
            }
            if attempt + 1 == MAX_READ_RACE_RETRIES {
                return Err(format!(
                    "OpenDAL GET {key}: object changed while it was being read"
                ));
            }
        }
        unreachable!("bounded read loop always returns")
    }

    pub fn put(&self, key: &str, bytes: &[u8], content_type: &str) -> Result<(), String> {
        let options = WriteOptions {
            content_type: Some(content_type.to_string()),
            ..WriteOptions::default()
        };
        self.retry_temporary(|| {
            self.inner
                .op
                .write_options(key, bytes.to_vec(), options.clone())
        })
        .map(|_| ())
        .map_err(|error| format!("OpenDAL PUT {key}: {error}"))
    }

    pub fn put_immutable(&self, key: &str, bytes: &[u8], content_type: &str) -> Result<(), String> {
        let options = WriteOptions {
            content_type: Some(content_type.to_string()),
            if_not_exists: true,
            ..WriteOptions::default()
        };
        match self.retry_temporary(|| {
            self.inner
                .op
                .write_options(key, bytes.to_vec(), options.clone())
        }) {
            Ok(_) => Ok(()),
            Err(error) if error.kind() == ErrorKind::ConditionNotMatch => {
                let expected_size = u64::try_from(bytes.len())
                    .map_err(|_| format!("immutable object at {key} is too large"))?;
                let existing = self.read_exact(key, expected_size, expected_size)?;
                if existing.as_slice() == bytes {
                    Ok(())
                } else {
                    Err(format!("immutable object collision at {key}"))
                }
            }
            Err(error) => Err(format!("OpenDAL conditional PUT {key}: {error}")),
        }
    }
}

fn buffered_read_error(error: std::io::Error) -> opendal::Error {
    // StdReader wraps the original OpenDAL error in io::Error. Preserve its
    // classification: this whole-range buffer is still private and can safely
    // be discarded before a bounded retry. Streaming consumers cannot retry.
    let (kind, temporary) = error
        .get_ref()
        .and_then(|source| source.downcast_ref::<opendal::Error>())
        .map(|source| (source.kind(), source.is_temporary()))
        .unwrap_or((ErrorKind::Unexpected, false));
    let result = opendal::Error::new(kind, "read buffered immutable range").set_source(error);
    if temporary {
        result.set_temporary()
    } else {
        result
    }
}

fn checked_range_end(max_bytes: u64) -> Result<u64, String> {
    let range_end = max_bytes
        .checked_add(1)
        .ok_or_else(|| "S3 read limit cannot be bounded by max + 1".to_string())?;
    usize::try_from(range_end)
        .map_err(|_| "S3 read limit does not fit address space".to_string())?;
    Ok(range_end)
}

fn optional_not_found(optional: bool, error: &opendal::Error) -> bool {
    optional && error.kind() == ErrorKind::NotFound
}

fn validate_content_length(
    key: &str,
    observed: u64,
    max_bytes: u64,
    expected_bytes: Option<u64>,
) -> Result<(), String> {
    if observed > max_bytes {
        return Err(format!(
            "OpenDAL HEAD {key}: object size {observed} exceeds limit {max_bytes}"
        ));
    }
    if let Some(expected) = expected_bytes {
        if observed != expected {
            return Err(format!(
                "OpenDAL HEAD {key}: object size {observed} differs from expected {expected}"
            ));
        }
    }
    Ok(())
}

fn required_env(name: &str) -> Result<String, String> {
    env::var(name).map_err(|_| format!("{name} is required"))
}

impl ObjectStore for crate::storage::s3::S3Store {
    fn exists(&self, key: &str) -> Result<bool, String> {
        match self.inner.op.stat(key) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == opendal::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e.to_string()),
        }
    }
    fn delete(&self, key: &str) -> Result<(), String> {
        self.inner.op.delete(key).map_err(|e| e.to_string())
    }
    fn stream_range(
        &self,
        key: &str,
        object_size: u64,
        offset: u64,
        length: u64,
        consume: &mut dyn FnMut(&[u8]) -> Result<(), String>,
    ) -> Result<(), String> {
        use std::io::Read;
        let end = offset.checked_add(length).ok_or("S3 range overflow")?;
        if length == 0 || end > object_size || length > 8 * 1024 * 1024 {
            return Err("stream range outside object/read budget".into());
        }
        // A known, bounded range avoids HEAD and OpenDAL's chunked-reader GETs.
        // No retry here: some verified bytes may already have reached a caller.
        let reader = self.inner.op.reader(key).map_err(|e| e.to_string())?;
        let mut stream = reader
            .into_std_read(offset..end)
            .map_err(|e| e.to_string())?;
        let mut remaining = length;
        let mut buffer = [0; 64 * 1024];
        while remaining > 0 {
            let size = remaining.min(buffer.len() as u64) as usize;
            let n = stream
                .read(&mut buffer[..size])
                .map_err(|e| e.to_string())?;
            if n == 0 {
                return Err("short S3 streamed range".into());
            }
            consume(&buffer[..n])?;
            remaining -= n as u64;
        }
        if stream.read(&mut buffer[..1]).map_err(|e| e.to_string())? != 0 {
            return Err("ignored S3 streamed range".into());
        }
        Ok(())
    }
    fn cache_namespace(&self) -> Option<String> {
        Some(self.inner.namespace.clone())
    }
    fn stream_immutable(
        &self,
        object: &crate::model::objects::ObjectRef,
        consume: &mut dyn FnMut(&[u8]) -> Result<(), String>,
    ) -> Result<(), String> {
        use std::io::Read;
        // No retry: verified bytes may already have reached the consumer.
        let reader = self
            .inner
            .op
            .reader(&object.key)
            .map_err(|e| e.to_string())?;
        let mut stream = reader
            .into_std_read(0..object.size)
            .map_err(|e| e.to_string())?;
        let mut remaining = object.size;
        let mut buffer = [0; 64 * 1024];
        while remaining > 0 {
            let size = remaining.min(buffer.len() as u64) as usize;
            let n = stream
                .read(&mut buffer[..size])
                .map_err(|e| e.to_string())?;
            if n == 0 {
                return Err("short immutable object stream".into());
            }
            consume(&buffer[..n])?;
            remaining -= n as u64;
        }
        Ok(())
    }
    fn read_immutable(&self, object: &crate::model::objects::ObjectRef) -> Result<Vec<u8>, String> {
        crate::support::rotation::measure_read(
            crate::support::rotation::Read::S3Range,
            || {
                self.read_range_budget(
                    &object.key,
                    object.size,
                    0,
                    object.size,
                    crate::storage::object_cache::MAX_OBJECT_BYTES,
                )
            },
            Vec::len,
        )
    }
    fn compare_and_swap(
        &self,
        key: &str,
        expected: Option<&[u8]>,
        bytes: &[u8],
    ) -> Result<bool, String> {
        use opendal::options::ReadOptions;
        if bytes.len() > (1024 * 1024) || expected.is_some_and(|v| v.len() > (1024 * 1024)) {
            return Err("conditional metadata exceeds 1 MiB".into());
        }
        let cache_etag = |value: &[u8], etag: Option<&str>| {
            let mut cache = self
                .inner
                .cas_etags
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(etag) = etag {
                if cache.len() >= MAX_CAS_ETAG_ENTRIES && !cache.contains_key(key) {
                    cache.clear();
                }
                cache.insert(key.to_owned(), (value.to_vec(), etag.to_owned()));
            } else {
                cache.remove(key);
            }
        };
        let conditional_put = |options| {
            match self.inner.op.write_options(key, bytes.to_vec(), options) {
                Ok(meta) => {
                    cache_etag(bytes, meta.etag());
                    Ok(true)
                }
                Err(e) if e.kind() == ErrorKind::ConditionNotMatch => {
                    cache_etag(bytes, None);
                    Ok(false)
                }
                Err(e) => {
                    // A timed-out PUT can have succeeded. Resolve its exact bytes.
                    cache_etag(bytes, None);
                    if self.read_optional_bounded(key, 1024 * 1024)?.as_deref() == Some(bytes) {
                        Ok(true)
                    } else {
                        Err(format!("write CAS pointer: {e}"))
                    }
                }
            }
        };
        let Some(expected) = expected else {
            return conditional_put(WriteOptions {
                if_not_exists: true,
                ..Default::default()
            });
        };
        // Release the cache lock before I/O and before updating the cache.
        let cached_etag = self
            .inner
            .cas_etags
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .and_then(|(value, etag)| (value == expected).then(|| etag.clone()));
        if let Some(etag) = cached_etag {
            if conditional_put(WriteOptions {
                if_match: Some(etag),
                ..Default::default()
            })? {
                return Ok(true);
            }
            // A stale ETag can still refer to the expected bytes. Verify afresh.
        }
        let options = match self.inner.op.stat(key) {
            Ok(metadata) => {
                if metadata.content_length() > (1024 * 1024) {
                    return Err("conditional metadata exceeds 1 MiB".into());
                }
                let etag = metadata.etag().ok_or("S3 pointer has no ETag")?.to_owned();
                let old = match self.inner.op.read_options(
                    key,
                    ReadOptions {
                        if_match: Some(etag.clone()),
                        ..Default::default()
                    },
                ) {
                    Ok(b) => b.to_vec(),
                    Err(e) if e.kind() == ErrorKind::ConditionNotMatch => return Ok(false),
                    Err(e) => return Err(format!("read CAS pointer: {e}")),
                };
                if old != expected {
                    cache_etag(&old, Some(&etag));
                    return Ok(false);
                }
                WriteOptions {
                    if_match: Some(etag),
                    ..Default::default()
                }
            }
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(format!("stat CAS pointer: {e}")),
        };
        conditional_put(options)
    }

    fn read_range(
        &self,
        key: &str,
        object_size: u64,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, String> {
        let _timing =
            crate::support::timing::Timer::start(crate::support::timing::Phase::RangeRead);
        let result = self.read_range_exact(key, object_size, offset, length);
        if let Ok(bytes) = &result {
            crate::support::timing::bytes(crate::support::timing::Phase::RangeRead, bytes.len());
        }
        result
    }
    fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), String> {
        let _timing =
            crate::support::timing::Timer::start(crate::support::timing::Phase::ObjectPut);
        crate::support::timing::bytes(crate::support::timing::Phase::ObjectPut, bytes.len());
        self.put_immutable(key, bytes, "application/octet-stream")
    }
    fn read_optional(&self, key: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
        let _timing =
            crate::support::timing::Timer::start(crate::support::timing::Phase::ObjectGet);
        let result = self.read_optional_bounded(key, limit as u64);
        if let Ok(Some(bytes)) = &result {
            crate::support::timing::bytes(crate::support::timing::Phase::ObjectGet, bytes.len());
        }
        result
    }
}

#[cfg(test)]
mod tests;
