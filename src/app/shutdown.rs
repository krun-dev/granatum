use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

static STOP: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_signal(_: libc::c_int) {
    STOP.store(true, Ordering::Relaxed);
}

pub(super) fn install() -> Result<(), String> {
    STOP.store(false, Ordering::Relaxed);
    // The handler only writes a lock-free atomic and is safe to call from a signal.
    unsafe {
        if libc::signal(
            libc::SIGTERM,
            handle_signal as *const () as libc::sighandler_t,
        ) == libc::SIG_ERR
            || libc::signal(
                libc::SIGINT,
                handle_signal as *const () as libc::sighandler_t,
            ) == libc::SIG_ERR
        {
            return Err(format!(
                "install signal handler: {}",
                std::io::Error::last_os_error()
            ));
        }
    }
    Ok(())
}

pub(super) async fn wait_async() {
    while !STOP.load(Ordering::Relaxed) {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

pub(super) fn wait() {
    while !STOP.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(100));
    }
}
