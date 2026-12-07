pub mod manager;
pub mod worker;

pub fn resolve_runtime_worker_threads(is_worker: bool) -> usize {
    let default_threads = if is_worker {
        std::thread::available_parallelism()
            .map(|n| n.get().clamp(2, 4))
            .unwrap_or(2)
    } else {
        4
    };
    if is_worker {
        std::env::var("RUSTCDC_WORKER_THREADS")
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
            .map(|n| n.clamp(1, 16))
            .unwrap_or(default_threads)
    } else {
        default_threads
    }
}
