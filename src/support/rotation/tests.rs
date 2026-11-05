use super::*;

#[test]
fn trace_excludes_other_threads_and_keeps_failed_reads_and_partial_rotations() {
    let threshold = 123;
    {
        let mut trace = begin(threshold, true);
        let _close = stage(Stage::Checkpoint);
        measure_read(
            Read::KeeperPages,
            || Ok::<_, ()>(vec![0_u8; 4096]),
            Vec::len,
        )
        .unwrap();
        std::thread::spawn(|| {
            measure_read(
                Read::KeeperPages,
                || Ok::<_, ()>(vec![0_u8; 8192]),
                Vec::len,
            )
            .unwrap();
        })
        .join()
        .unwrap();
        {
            let _nested = stage(Stage::InstallView);
            let failed: Result<Vec<u8>, ()> = measure_read(Read::S3Range, || Err(()), Vec::len);
            assert!(failed.is_err());
            std::thread::sleep(std::time::Duration::from_millis(3));
        }
        mark_switched();
        trace.set_rotated(true); // Simulate failure after Keeper switched, before reopen completed.
    }
    // An unrelated read after the guard drops must not alter the recorded trace.
    measure_read(
        Read::KeeperPages,
        || Ok::<_, ()>(vec![0_u8; 16384]),
        Vec::len,
    )
    .unwrap();
    let history = snapshot();
    let samples: Vec<_> = history["samples"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|s| s["threshold_bytes"] == threshold)
        .collect();
    assert_eq!(samples.len(), 1);
    let sample = samples[0];
    assert_eq!(sample["rotated"], true);
    assert_eq!(sample["completed"], false);
    assert_eq!(sample["keeper_switched"], true);
    assert_eq!(sample["checkpoint"]["keeper_pages"]["calls"], 1);
    assert_eq!(sample["checkpoint"]["keeper_pages"]["bytes"], 4096);
    assert_eq!(sample["install_view"]["s3_range"]["errors"], 1);
    let sum: f64 = [
        "checkpoint",
        "get_view",
        "switch_rpc",
        "install_view",
        "local_sync",
    ]
    .iter()
    .map(|stage| sample[*stage]["ms"].as_f64().unwrap())
    .sum();
    let total = sample["total_ms"].as_f64().unwrap();
    assert!(
        sum <= total,
        "nested stages double-counted: {sum} > {total}"
    );
    assert!((sum + sample["unaccounted_ms"].as_f64().unwrap() - total).abs() < 1e-6);
}
