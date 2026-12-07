pub mod client;
pub mod files;
pub mod log;
pub mod node;
pub mod rpc;
pub mod state;

fn queue_limit(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}
