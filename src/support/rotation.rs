//! Per-rotation foreground traces. Enabled only in benchmark builds.
#[derive(Clone, Copy)]
#[repr(usize)]
pub enum Stage {
    Close,
    GetView,
    SwitchRpc,
    InstallView,
    LocalSync,
    Reopen,
}
#[derive(Clone, Copy)]
#[repr(usize)]
pub enum Read {
    KeeperPages,
    RegionTail,
    S3Range,
    S3Object,
}

#[cfg(feature = "benchmarks")]
mod enabled {
    use super::*;
    use std::{cell::RefCell, collections::VecDeque, sync::Mutex, time::Instant};
    const LIMIT: usize = 256;
    #[derive(Clone, Default, serde::Serialize)]
    pub struct Reads {
        calls: u64,
        bytes: u64,
        errors: u64,
        ms: f64,
    }
    #[derive(Clone, Default, serde::Serialize)]
    pub struct Span {
        ms: f64,
        keeper_pages: Reads,
        region_tail: Reads,
        s3_range: Reads,
        s3_object: Reads,
    }
    #[derive(Default)]
    struct Active {
        stage: Option<usize>,
        keeper_switched: bool,
        spans: [Span; 6],
        started: Option<Instant>,
    }
    #[derive(serde::Serialize)]
    pub struct Sample {
        pub threshold_bytes: u64,
        pub forced: bool,
        pub rotated: bool,
        pub keeper_switched: bool,
        pub completed: bool,
        pub total_ms: f64,
        pub unaccounted_ms: f64,
        close: Span,
        get_view: Span,
        switch_rpc: Span,
        install_view: Span,
        local_sync: Span,
        reopen: Span,
    }
    #[derive(Default, serde::Serialize)]
    pub struct History {
        dropped: u64,
        samples: VecDeque<Sample>,
    }
    static HISTORY: Mutex<History> = Mutex::new(History {
        dropped: 0,
        samples: VecDeque::new(),
    });
    thread_local! { static ACTIVE: RefCell<Option<Active>> = const { RefCell::new(None) }; }
    pub struct Trace {
        start: Instant,
        threshold: u64,
        forced: bool,
        previous: Option<Active>,
        pub rotated: bool,
        pub completed: bool,
    }
    pub fn begin(threshold: u64, forced: bool) -> Trace {
        Trace {
            start: Instant::now(),
            threshold,
            forced,
            previous: ACTIVE.with(|a| a.replace(Some(Active::default()))),
            rotated: false,
            completed: false,
        }
    }
    impl Trace {
        pub fn set_rotated(&mut self, rotated: bool) {
            self.rotated = rotated;
        }
        pub fn complete(&mut self) {
            self.completed = true;
        }
    }
    impl Drop for Trace {
        fn drop(&mut self) {
            let active = ACTIVE.with(|a| a.replace(self.previous.take())).unwrap();
            let total_ms = self.start.elapsed().as_secs_f64() * 1000.0;
            let accounted: f64 = active.spans.iter().map(|s| s.ms).sum();
            let [close, get_view, switch_rpc, install_view, local_sync, reopen] = active.spans;
            let sample = Sample {
                threshold_bytes: self.threshold,
                forced: self.forced,
                rotated: self.rotated,
                keeper_switched: active.keeper_switched,
                completed: self.completed,
                total_ms,
                unaccounted_ms: (total_ms - accounted).max(0.0),
                close,
                get_view,
                switch_rpc,
                install_view,
                local_sync,
                reopen,
            };
            let mut history = HISTORY.lock().unwrap_or_else(|e| e.into_inner());
            if history.samples.len() == LIMIT {
                history.samples.pop_front();
                history.dropped += 1;
            }
            history.samples.push_back(sample);
        }
    }
    pub struct StageGuard {
        previous: Option<usize>,
    }
    pub fn stage(stage: Stage) -> Option<StageGuard> {
        ACTIVE.with(|a| {
            a.borrow_mut().as_mut().map(|a| {
                let now = Instant::now();
                if let (Some(current), Some(start)) = (a.stage, a.started) {
                    a.spans[current].ms += now.duration_since(start).as_secs_f64() * 1000.0;
                }
                let previous = a.stage.replace(stage as usize);
                a.started = Some(now);
                StageGuard { previous }
            })
        })
    }
    impl Drop for StageGuard {
        fn drop(&mut self) {
            ACTIVE.with(|a| {
                if let Some(a) = a.borrow_mut().as_mut() {
                    let now = Instant::now();
                    if let (Some(current), Some(start)) = (a.stage, a.started) {
                        a.spans[current].ms += now.duration_since(start).as_secs_f64() * 1000.0;
                    }
                    a.stage = self.previous;
                    a.started = self.previous.map(|_| now);
                }
            });
        }
    }
    pub fn measure_read<T, E>(
        kind: Read,
        operation: impl FnOnce() -> Result<T, E>,
        size: impl FnOnce(&T) -> usize,
    ) -> Result<T, E> {
        let stage = ACTIVE.with(|a| a.borrow().as_ref().and_then(|a| a.stage));
        let Some(stage) = stage else {
            return operation();
        };
        let start = Instant::now();
        let result = operation();
        let ms = start.elapsed().as_secs_f64() * 1000.0;
        let bytes = result.as_ref().map(size).unwrap_or(0) as u64;
        ACTIVE.with(|a| {
            if let Some(a) = a.borrow_mut().as_mut() {
                let s = &mut a.spans[stage];
                let r = match kind {
                    Read::KeeperPages => &mut s.keeper_pages,
                    Read::RegionTail => &mut s.region_tail,
                    Read::S3Range => &mut s.s3_range,
                    Read::S3Object => &mut s.s3_object,
                };
                r.calls += 1;
                r.bytes += bytes;
                r.errors += u64::from(result.is_err());
                r.ms += ms;
            }
        });
        result
    }
    pub fn mark_switched() {
        ACTIVE.with(|a| {
            if let Some(a) = a.borrow_mut().as_mut() {
                a.keeper_switched = true;
            }
        });
    }
    pub fn snapshot() -> serde_json::Value {
        serde_json::to_value(&*HISTORY.lock().unwrap_or_else(|e| e.into_inner())).unwrap()
    }
}
#[cfg(feature = "benchmarks")]
pub use enabled::*;
#[cfg(not(feature = "benchmarks"))]
mod disabled {
    use super::*;
    pub fn mark_switched() {}
    pub struct Trace;
    impl Trace {
        pub fn set_rotated(&mut self, _: bool) {}
        pub fn complete(&mut self) {}
    }
    pub fn begin(_: u64, _: bool) -> Trace {
        Trace
    }
    pub struct StageGuard;
    impl Drop for StageGuard {
        fn drop(&mut self) {}
    }
    pub fn stage(_: Stage) -> StageGuard {
        StageGuard
    }
    pub fn measure_read<T, E>(
        _: Read,
        operation: impl FnOnce() -> Result<T, E>,
        _: impl FnOnce(&T) -> usize,
    ) -> Result<T, E> {
        operation()
    }
}
#[cfg(not(feature = "benchmarks"))]
pub use disabled::*;

#[cfg(all(test, feature = "benchmarks"))]
mod tests;
