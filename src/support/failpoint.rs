//! Process-crash failpoints used by the storage durability tests.
//!
//! They are compiled out of normal builds. Tests opt in with the
//! `test-failpoints` feature and arm exactly one point through the process
//! environment. Exiting immediately is intentional: destructors must not run
//! across a simulated process failure.

pub const EXIT_CODE: i32 = 86;

#[cfg(feature = "test-failpoints")]
pub fn active(name: &str) -> bool {
    std::env::var("GRANATUM_FAILPOINT").is_ok_and(|configured| configured == name)
}

#[cfg(not(feature = "test-failpoints"))]
pub fn active(_: &str) -> bool {
    false
}

pub fn crash(name: &str) {
    if active(name) {
        eprintln!("granatum: crashing at failpoint {name}");
        std::process::exit(EXIT_CODE);
    }
}
