//! Background maintenance settings and status values.
use std::time::Duration;

const DEFAULT_MAX_REGION_MEMORY_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// Admission waits retain the original RPC and transaction identity. Keep the
/// deadline below the transport deadline, so stalled storage fails explicitly.
#[derive(Debug, Clone)]
pub(super) struct JournalMaintenanceConfig {
    pub admission_wait: Duration,
    pub admission_poll: Duration,
    pub recovery_catchup_batches: usize,
    pub backlog_bytes: u64,
    pub max_region_memory_bytes: u64,
    pub batch_bytes: usize,
    pub recovery_interval: Duration,
    pub recovery_checkpoint_interval: Duration,
    pub recovery_queue_bytes: usize,
}
impl Default for JournalMaintenanceConfig {
    fn default() -> Self {
        Self {
            admission_wait: Duration::from_secs(20),
            admission_poll: Duration::from_millis(25),
            recovery_catchup_batches: 2,
            max_region_memory_bytes: DEFAULT_MAX_REGION_MEMORY_BYTES,
            backlog_bytes: crate::formats::journal::MAX_UNARCHIVED_JOURNAL_BYTES,
            batch_bytes: crate::formats::journal::TARGET_SEGMENT_BYTES,
            recovery_interval: Duration::from_millis(250),
            recovery_checkpoint_interval: Duration::from_secs(60),
            recovery_queue_bytes: 64 * 1024 * 1024,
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
        Self::from_values(parse)
    }
    fn from_values(parse: impl Fn(&str, u64) -> Result<u64, String>) -> Result<Self, String> {
        let wait = parse("GRANATUM_ARCHIVE_ADMISSION_WAIT_MS", 20_000)?;
        let poll = parse("GRANATUM_ARCHIVE_ADMISSION_POLL_MS", 25)?;
        let batches = parse("GRANATUM_RECOVERY_CATCHUP_BATCHES", 2)?;
        let backlog = parse(
            "GRANATUM_JOURNAL_BACKLOG_BYTES",
            crate::formats::journal::MAX_UNARCHIVED_JOURNAL_BYTES,
        )?;
        let max_region_memory_bytes = parse(
            "GRANATUM_KEEPER_MAX_REGION_MEMORY_BYTES",
            DEFAULT_MAX_REGION_MEMORY_BYTES,
        )?;
        if max_region_memory_bytes < 1024 * 1024 {
            return Err("GRANATUM_KEEPER_MAX_REGION_MEMORY_BYTES must be at least 1 MiB".into());
        }
        let batch = parse(
            "GRANATUM_ARCHIVE_BATCH_BYTES",
            crate::formats::journal::TARGET_SEGMENT_BYTES as u64,
        )?;
        let interval = parse("GRANATUM_RECOVERY_INTERVAL_MS", 250)?;
        let checkpoint = parse("GRANATUM_RECOVERY_CHECKPOINT_INTERVAL_MS", 60_000)?;
        let queue = parse("GRANATUM_RECOVERY_QUEUE_BYTES", 64 * 1024 * 1024)?;
        if !(64 * 1024..=crate::formats::journal::MAX_UNARCHIVED_JOURNAL_BYTES).contains(&backlog)
            || !(1..=crate::formats::journal::TARGET_SEGMENT_BYTES as u64).contains(&batch)
            || batch > backlog
            || !(10..=3_600_000).contains(&interval)
            || !(1..=3_600_000).contains(&checkpoint)
            || queue > 256 * 1024 * 1024
            || !(1..=25_000).contains(&wait)
            || !(1..=1000).contains(&poll)
            || poll > wait
            || !(1..=16).contains(&batches)
        {
            return Err(
                "invalid journal backlog/batch, admission or recovery configuration".into(),
            );
        }
        Ok(Self {
            admission_wait: Duration::from_millis(wait),
            admission_poll: Duration::from_millis(poll),
            recovery_catchup_batches: batches as usize,
            backlog_bytes: backlog,
            max_region_memory_bytes,
            batch_bytes: batch as usize,
            recovery_interval: Duration::from_millis(interval),
            recovery_checkpoint_interval: Duration::from_millis(checkpoint),
            recovery_queue_bytes: queue as usize,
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
            // Start uploading before the Journal admission budget is exhausted.
            // This is a trigger; the Segment batch target is configured separately.
            target_bytes: (crate::formats::journal::TARGET_SEGMENT_BYTES / 2) as u64,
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
            Self::default().target_bytes,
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn recovery_and_backlog_configuration_rejects_invalid_budgets() {
        let parse = |key: &str, value: u64| {
            JournalMaintenanceConfig::from_values(|name, default| {
                Ok(if name == key { value } else { default })
            })
        };
        for (key, value) in [
            ("GRANATUM_JOURNAL_BACKLOG_BYTES", 129 * 1024 * 1024),
            ("GRANATUM_JOURNAL_BACKLOG_BYTES", 32 * 1024 * 1024),
            ("GRANATUM_ARCHIVE_BATCH_BYTES", 0),
            ("GRANATUM_KEEPER_MAX_REGION_MEMORY_BYTES", 1024 * 1024 - 1),
            ("GRANATUM_RECOVERY_INTERVAL_MS", 0),
            ("GRANATUM_RECOVERY_CHECKPOINT_INTERVAL_MS", 0),
            ("GRANATUM_RECOVERY_QUEUE_BYTES", 257 * 1024 * 1024),
            ("GRANATUM_RECOVERY_CATCHUP_BATCHES", 0),
            ("GRANATUM_ARCHIVE_ADMISSION_POLL_MS", 1001),
        ] {
            assert!(parse(key, value).is_err(), "{key}");
        }
        assert_eq!(
            parse("GRANATUM_RECOVERY_QUEUE_BYTES", 0)
                .unwrap()
                .recovery_queue_bytes,
            0
        );
        let config = JournalMaintenanceConfig::from_values(|name, default| {
            Ok(match name {
                "GRANATUM_JOURNAL_BACKLOG_BYTES" => 32 * 1024 * 1024,
                "GRANATUM_ARCHIVE_BATCH_BYTES" => 8 * 1024 * 1024,
                _ => default,
            })
        })
        .unwrap();
        assert_eq!(config.backlog_bytes, 32 * 1024 * 1024);
        assert_eq!(config.batch_bytes, 8 * 1024 * 1024);
        assert_eq!(config.max_region_memory_bytes, 2 * 1024 * 1024 * 1024);
        assert_eq!(
            parse("GRANATUM_KEEPER_MAX_REGION_MEMORY_BYTES", 1024 * 1024)
                .unwrap()
                .max_region_memory_bytes,
            1024 * 1024
        );
    }
}
