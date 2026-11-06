// Keep allocator retention from multiplying the bounded archive/snapshot
// buffers across RPC workers. Library embedders retain their allocator choice.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> std::process::ExitCode {
    granatum::app::cli::run()
}
