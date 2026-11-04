//! Background maintenance settings and status values.
use std::time::Duration;

/// Admission waits retain the original RPC and transaction identity. Keep the
/// deadline below the transport deadline, so stalled storage fails explicitly.
#[derive(Debug, Clone)]
pub(super) struct JournalMaintenanceConfig {
    pub admission_wait: Duration,
    pub admission_poll: Duration,
    pub recovery_catchup_batches: usize,
}
impl Default for JournalMaintenanceConfig {
    fn default() -> Self {
        Self {
            admission_wait: Duration::from_secs(20),
            admission_poll: Duration::from_millis(25),
            recovery_catchup_batches: 2,
        }
    }
}
impl JournalMaintenanceConfig {
    pub fn from_env() -> Result<Self, String> {
        let parse = |name: &str, default| match std::env::var(name) {
            Ok(value) => value.parse::<u64>().map_err(|_| format!("invalid {name}")),
            Err(std::env::VarError::NotPresent) => Ok(default),
            Err(_) => Err(format!("invalid {name}")),
        };
        let wait = parse("GRANATUM_ARCHIVE_ADMISSION_WAIT_MS", 20_000)?;
        let poll = parse("GRANATUM_ARCHIVE_ADMISSION_POLL_MS", 25)?;
        let batches = parse("GRANATUM_RECOVERY_CATCHUP_BATCHES", 2)?;
        if !(1..=25_000).contains(&wait)
            || !(1..=1000).contains(&poll)
            || poll > wait
            || !(1..=16).contains(&batches)
        {
            return Err("invalid journal admission wait/poll or recovery catchup budget".into());
        }
        Ok(Self {
            admission_wait: Duration::from_millis(wait),
            admission_poll: Duration::from_millis(poll),
            recovery_catchup_batches: batches as usize,
        })
    }
}
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ArchiveStatus {
    pub enabled: bool,
    pub attempts: u64,
    pub completed_batches: u64,
    pub failures: u64,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveConfig {
    pub interval: Duration,
    pub compaction_interval: Duration,
    pub target_bytes: u64,
}
impl Default for ArchiveConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(10),
            compaction_interval: Duration::from_secs(60),
            target_bytes: crate::formats::journal::TARGET_SEGMENT_BYTES as u64,
        }
    }
}
impl ArchiveConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.compaction_interval > Duration::from_secs(3600)
            || self.interval > Duration::from_secs(3600)
            || self.target_bytes == 0
            || self.target_bytes > crate::formats::journal::TARGET_SEGMENT_BYTES as u64
        {
            return Err("invalid background archive interval/target".into());
        }
        Ok(())
    }
    pub fn from_env() -> Result<Self, String> {
        let parse = |name: &str, default: u64| -> Result<u64, String> {
            match std::env::var(name) {
                Ok(value) => value.parse().map_err(|_| format!("invalid {name}")),
                Err(std::env::VarError::NotPresent) => Ok(default),
                Err(_) => Err(format!("invalid {name}")),
            }
        };
        let millis = parse("GRANATUM_ARCHIVE_INTERVAL_MS", 10_000)?;
        let target = parse(
            "GRANATUM_ARCHIVE_TARGET_BYTES",
            crate::formats::journal::TARGET_SEGMENT_BYTES as u64,
        )?;
        if millis > 3_600_000
            || target == 0
            || target > crate::formats::journal::TARGET_SEGMENT_BYTES as u64
        {
            return Err("invalid background archive interval/target".into());
        }
        Ok(Self {
            interval: Duration::from_millis(millis),
            compaction_interval: Duration::from_millis(parse(
                "GRANATUM_COMPACTION_INTERVAL_MS",
                60_000,
            )?),
            target_bytes: target,
        })
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct CompactionResult {
    pub base_lsn: u64,
    pub manifest: crate::model::objects::ObjectRef,
    pub tasks: usize,
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct CompactionStatus {
    pub enabled: bool,
    pub attempts: u64,
    pub installed: u64,
    pub failures: u64,
    pub last_error: Option<String>,
}
