//! Suspend-aware elapsed time. Leases never use wall time or NTP timestamps.
//! Compute uses 4 seconds; Keeper waits 5 seconds before handing ownership to
//! another Compute. This requires elapsed-clock drift below the 1-second margin.
pub const CLIENT_LEASE_NS: u64 = 4_000_000_000;
pub const KEEPER_LEASE_NS: u64 = 5_000_000_000;
pub fn now() -> Result<u64, String> {
    #[cfg(target_os = "linux")]
    let clock = libc::CLOCK_BOOTTIME;
    #[cfg(target_os = "macos")]
    let clock = libc::CLOCK_MONOTONIC;
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    compile_error!("WriterSession requires a suspend-aware elapsed clock on this platform");
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    if unsafe { libc::clock_gettime(clock, &mut ts) } != 0 {
        return Err(std::io::Error::last_os_error().to_string());
    }
    u64::try_from(ts.tv_sec)
        .ok()
        .and_then(|s| s.checked_mul(1_000_000_000))
        .and_then(|s| s.checked_add(ts.tv_nsec as u64))
        .ok_or_else(|| "lease clock overflow".into())
}
