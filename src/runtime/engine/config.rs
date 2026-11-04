//! Runtime storage policy and bounded resource configuration.
use super::*;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RuntimeResourceLimits {
    pub(crate) max_compute_wal_bytes: u64,
    pub(crate) wal_session_rotation_bytes: u64,
    pub(crate) wal_idle_rotation_bytes: u64,
    pub(crate) wal_idle_rotation_ms: u64,
    pub(crate) max_temp_file_bytes: u64,
    pub(crate) max_temp_bytes: u64,
    pub(crate) page_cache_bytes: u64,
    pub(crate) page_cache_pages: usize,
}

impl RuntimeResourceLimits {
    pub(crate) fn validate(self) -> Result<Self, String> {
        if !(MIN_COMPUTE_WAL_BYTES..=MAX_COMPUTE_WAL_BYTES).contains(&self.max_compute_wal_bytes) {
            return Err(format!(
                "per-database WAL budget must be between {MIN_COMPUTE_WAL_BYTES} and {MAX_COMPUTE_WAL_BYTES} bytes"
            ));
        }
        if !(1..=DEFAULT_WAL_SESSION_ROTATION_BYTES).contains(&self.wal_session_rotation_bytes) {
            return Err(format!(
                "WAL session rotation threshold must be between 1 and {DEFAULT_WAL_SESSION_ROTATION_BYTES} bytes"
            ));
        }
        if self.max_temp_file_bytes == 0
            || self.max_temp_bytes == 0
            || self.max_temp_file_bytes > self.max_temp_bytes
            || self.max_temp_bytes > MAX_CONFIGURED_TEMP_BYTES
        {
            return Err("invalid per-database temporary-file budget".to_string());
        }
        if !(SQLITE_PAGE_SIZE as u64..=MAX_PAGE_CACHE_BYTES).contains(&self.page_cache_bytes)
            || !(1..=MAX_PAGE_CACHE_PAGES).contains(&self.page_cache_pages)
        {
            return Err(format!(
                "per-database page cache must hold at least one page and may not exceed {MAX_PAGE_CACHE_BYTES} bytes or {MAX_PAGE_CACHE_PAGES} pages"
            ));
        }
        if self.wal_session_rotation_bytes > self.max_compute_wal_bytes / 2 {
            return Err("WAL capacity must be at least twice the rotation threshold".into());
        }
        if self.wal_idle_rotation_bytes == 0
            || self.wal_idle_rotation_bytes > self.wal_session_rotation_bytes
            || self.wal_idle_rotation_ms > 86_400_000
        {
            return Err("idle WAL threshold must be positive and <= forced threshold; idle delay <= one day".into());
        }
        Ok(self)
    }

    pub(super) fn page_cache_config(self) -> PageCacheConfig {
        PageCacheConfig {
            page_size: SQLITE_PAGE_SIZE,
            max_bytes: self.page_cache_bytes,
            max_pages: self.page_cache_pages,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeConfig {
    pub identity: WalIdentityV1,
    pub cluster_id: String,
    pub storage_policy: StoragePolicy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoragePolicy {
    /// Production policy. Starting or serving without a configured S3 bucket
    /// is a configuration error because object storage is authoritative.
    S3Required,
    /// Explicitly unsafe development mode. This mode never publishes a
    /// checkpoint and must not be inferred from missing environment values.
    UnsafeLocal,
}

impl RuntimeConfig {
    pub fn new(identity: WalIdentityV1, cluster_id: String) -> Result<Self, String> {
        Self::new_with_storage_policy(identity, cluster_id, StoragePolicy::S3Required)
    }

    pub fn new_unsafe_local(identity: WalIdentityV1, cluster_id: String) -> Result<Self, String> {
        Self::new_with_storage_policy(identity, cluster_id, StoragePolicy::UnsafeLocal)
    }

    pub(super) fn new_with_storage_policy(
        identity: WalIdentityV1,
        cluster_id: String,
        storage_policy: StoragePolicy,
    ) -> Result<Self, String> {
        identity.validate()?;
        if cluster_id.is_empty() || cluster_id.len() > u16::MAX as usize {
            return Err("invalid cluster_id".to_string());
        }
        Ok(Self {
            identity,
            cluster_id,
            storage_policy,
        })
    }
}

pub(super) fn validate_storage_policy(policy: StoragePolicy) -> Result<(), String> {
    validate_storage_policy_configuration(policy, std::env::var_os("S3_BUCKET").is_some())
}

pub(super) fn validate_storage_policy_configuration(
    policy: StoragePolicy,
    s3_configured: bool,
) -> Result<(), String> {
    match (policy, s3_configured) {
        (StoragePolicy::S3Required, true) | (StoragePolicy::UnsafeLocal, false) => Ok(()),
        (StoragePolicy::S3Required, false) => Err(
            "S3_BUCKET is required by the S3Required storage policy; refusing to start without the authoritative object store"
                .to_string(),
        ),
        (StoragePolicy::UnsafeLocal, true) => Err(
            "UnsafeLocal storage policy cannot be combined with S3_BUCKET; select S3Required"
                .to_string(),
        ),
    }
}

pub(super) fn env_quota_u64(name: &str, default: u64) -> Result<u64, String> {
    match std::env::var(name) {
        Ok(value) => value
            .parse::<u64>()
            .ok()
            .filter(|value| *value > 0)
            .ok_or_else(|| format!("{name} must be a positive integer")),
        Err(_) => Ok(default),
    }
}

pub(super) fn bounded_quota_u64(
    name: &str,
    configured: Option<&str>,
    default: u64,
    min: u64,
    max: u64,
) -> Result<u64, String> {
    let value = match configured {
        Some(value) => value
            .parse::<u64>()
            .map_err(|_| format!("{name} must be an integer between {min} and {max}"))?,
        None => default,
    };
    if !(min..=max).contains(&value) {
        return Err(format!("{name} must be between {min} and {max} bytes"));
    }
    Ok(value)
}

pub(super) fn env_bounded_quota_u64(
    name: &str,
    default: u64,
    min: u64,
    max: u64,
) -> Result<u64, String> {
    match std::env::var(name) {
        Ok(value) => bounded_quota_u64(name, Some(&value), default, min, max),
        Err(std::env::VarError::NotPresent) => bounded_quota_u64(name, None, default, min, max),
        Err(std::env::VarError::NotUnicode(_)) => Err(format!("{name} must contain valid UTF-8")),
    }
}

pub(super) fn runtime_resource_limits_from_env() -> Result<RuntimeResourceLimits, String> {
    let max_compute_wal_bytes = env_bounded_quota_u64(
        "GRANATUM_MAX_COMPUTE_WAL_BYTES",
        DEFAULT_MAX_COMPUTE_WAL_BYTES,
        MIN_COMPUTE_WAL_BYTES,
        MAX_COMPUTE_WAL_BYTES,
    )?;
    let wal_session_rotation_bytes = env_bounded_quota_u64(
        "GRANATUM_WAL_SESSION_ROTATION_BYTES",
        DEFAULT_WAL_SESSION_ROTATION_BYTES.min(max_compute_wal_bytes / 2),
        1,
        DEFAULT_WAL_SESSION_ROTATION_BYTES,
    )?;
    RuntimeResourceLimits {
        max_compute_wal_bytes,
        wal_session_rotation_bytes,
        wal_idle_rotation_bytes: env_bounded_quota_u64(
            "GRANATUM_WAL_IDLE_ROTATION_BYTES",
            (16 * 1024 * 1024).min(wal_session_rotation_bytes),
            1,
            DEFAULT_WAL_SESSION_ROTATION_BYTES,
        )?,
        wal_idle_rotation_ms: env_bounded_quota_u64(
            "GRANATUM_WAL_IDLE_ROTATION_MS",
            1000,
            0,
            86_400_000,
        )?,
        max_temp_file_bytes: env_bounded_quota_u64(
            "GRANATUM_MAX_TEMP_FILE_BYTES",
            DEFAULT_MAX_TEMP_FILE_BYTES,
            1,
            MAX_CONFIGURED_TEMP_BYTES,
        )?,
        max_temp_bytes: env_bounded_quota_u64(
            "GRANATUM_MAX_TEMP_BYTES",
            DEFAULT_MAX_TEMP_BYTES,
            1,
            MAX_CONFIGURED_TEMP_BYTES,
        )?,
        page_cache_bytes: env_quota_u64("GRANATUM_PAGE_CACHE_BYTES", DEFAULT_PAGE_CACHE_BYTES)?,
        page_cache_pages: usize::try_from(env_quota_u64(
            "GRANATUM_PAGE_CACHE_PAGES",
            DEFAULT_PAGE_CACHE_PAGES as u64,
        )?)
        .map_err(|_| "GRANATUM_PAGE_CACHE_PAGES does not fit usize".to_string())?,
    }
    .validate()
}
