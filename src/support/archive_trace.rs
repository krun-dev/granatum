//! Opt-in archive timings. All timestamps belong to one host and boot.
#[inline]
pub(crate) fn now() -> Option<u64> {
    #[cfg(feature = "benchmarks")]
    {
        static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        if *ENABLED.get_or_init(|| {
            std::env::var_os("GRANATUM_BENCH_ARCHIVE_TRACE").as_deref() == Some("1".as_ref())
        }) {
            let mut ts = libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) } == 0 {
                return Some(ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64);
            }
        }
    }
    None
}

#[inline]
pub(crate) fn record(
    stage: &str,
    region: u64,
    revision: u64,
    start: Option<u64>,
    bytes: u64,
    seq: u64,
) {
    let _ = (stage, region, revision, start, bytes, seq);
    #[cfg(feature = "benchmarks")]
    if let (Some(start), Some(end)) = (start, now()) {
        eprintln!("archive-span {stage} {region} {revision} {start} {end} {bytes} {seq}");
    }
}
