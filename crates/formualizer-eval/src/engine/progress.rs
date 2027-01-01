//! Progress reporting for a full evaluation.
//!
//! A [`ProgressReporter`] holds the host's callback. The engine and the
//! dependency graph hold an `Arc` of it for the length of one call. The hot
//! path is a few relaxed atomic operations; the clock is read every
//! [`LIGHT_STRIDE`] light calls, or on every heavy call (a unit that adds
//! [`HEAVY_STEPS`] or more); the callback runs at most every [`EMIT_INTERVAL`],
//! and only on the thread that created the reporter.
//!
//! The callback returns `Result`. The first `Err` (or panic) is stored and
//! the callback is never called again; the evaluation finishes and the caller
//! raises the stored error afterwards.

use crate::instant::FzInstant;
use formualizer_common::{ExcelError, ExcelErrorKind};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Weight per formula of parsing and family grouping (units of 0.1 us).
pub const WEIGHT_PREPARE: u64 = 7;
/// Weight per formula of ingest into the graph.
pub const WEIGHT_INGEST: u64 = 6;
/// Weight per formula of the sheet-index finalize.
pub const WEIGHT_FINALIZE: u64 = 4;
/// Weight per vertex of scheduling.
pub const WEIGHT_SCHEDULE: u64 = 5;
/// Weight per vertex of evaluation.
pub const WEIGHT_EVALUATE: u64 = 8;
/// Weight per formula of the whole graph build.
pub const WEIGHT_BUILD: u64 = WEIGHT_PREPARE + WEIGHT_INGEST + WEIGHT_FINALIZE;

/// The callback is called at most this often (about 8 calls a second).
pub const EMIT_INTERVAL: Duration = Duration::from_millis(125);
/// Light calls between clock reads.
pub const LIGHT_STRIDE: u32 = 256;
/// A single call that adds at least this many steps reads the clock at once.
pub const HEAVY_STEPS: u64 = 32;

/// The host's callback: `(done, total)`. `Err` stops further calls.
pub type ProgressCallback = Box<dyn FnMut(u64, u64) -> Result<(), ExcelError> + Send>;

struct Emitter {
    callback: ProgressCallback,
    last_emit: FzInstant,
    last_done: u64,
    failed: bool,
    error: Option<ExcelError>,
}

/// Shared progress state of one evaluation call.
pub struct ProgressReporter {
    owner: std::thread::ThreadId,
    interval: Duration,
    done: AtomicU64,
    total: AtomicU64,
    calls: AtomicU32,
    emitter: Mutex<Emitter>,
}

impl std::fmt::Debug for ProgressReporter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProgressReporter")
            .field("done", &self.done())
            .field("total", &self.total())
            .finish_non_exhaustive()
    }
}

impl ProgressReporter {
    /// Creates a reporter that calls `callback` on the current thread only.
    pub fn new(callback: ProgressCallback) -> Arc<Self> {
        Self::with_interval(callback, EMIT_INTERVAL)
    }

    /// As [`Self::new`], with another minimum time between calls (tests use zero).
    pub fn with_interval(callback: ProgressCallback, interval: Duration) -> Arc<Self> {
        Arc::new(Self {
            owner: std::thread::current().id(),
            interval,
            done: AtomicU64::new(0),
            total: AtomicU64::new(0),
            calls: AtomicU32::new(0),
            emitter: Mutex::new(Emitter {
                callback,
                last_emit: FzInstant::now(),
                last_done: 0,
                failed: false,
                error: None,
            }),
        })
    }

    /// Work done so far, in weighted units (not clamped to `total`).
    pub fn done(&self) -> u64 {
        self.done.load(Ordering::Relaxed)
    }

    /// Work expected in total, in weighted units.
    pub fn total(&self) -> u64 {
        self.total.load(Ordering::Relaxed)
    }

    /// Adds `units` to the expected work.
    pub fn add_total(&self, units: u64) {
        self.total.fetch_add(units, Ordering::Relaxed);
    }

    /// Raises the expected work to at least `floor`; never lowers it.
    pub fn raise_total_to(&self, floor: u64) {
        self.total.fetch_max(floor, Ordering::Relaxed);
    }

    /// Adds finished work. `heavy` reads the clock now; otherwise every
    /// [`LIGHT_STRIDE`]th call does.
    pub fn advance(&self, units: u64, heavy: bool) {
        if units != 0 {
            self.done.fetch_add(units, Ordering::Relaxed);
        }
        if heavy || self.calls.fetch_add(1, Ordering::Relaxed) % LIGHT_STRIDE == LIGHT_STRIDE - 1 {
            self.poll();
        }
    }

    /// Calls the host if [`EMIT_INTERVAL`] has passed since the last call and
    /// `done` moved. Reads the clock.
    pub fn poll(&self) {
        self.emit(false);
    }

    /// Calls the host now (once, even if `done` did not move).
    pub fn emit_now(&self) {
        self.emit(true);
    }

    fn emit(&self, force: bool) {
        if std::thread::current().id() != self.owner {
            return;
        }
        let Ok(mut emitter) = self.emitter.lock() else {
            return;
        };
        if emitter.failed {
            return;
        }
        if !force && emitter.last_emit.elapsed() < self.interval {
            return;
        }
        let total = self.total.load(Ordering::Relaxed);
        let done = self
            .done
            .load(Ordering::Relaxed)
            .min(total)
            .max(emitter.last_done);
        if !force && done == emitter.last_done {
            emitter.last_emit = FzInstant::now();
            return;
        }
        emitter.last_emit = FzInstant::now();
        emitter.last_done = done;
        let outcome = catch_unwind(AssertUnwindSafe(|| (emitter.callback)(done, total)));
        match outcome {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                emitter.failed = true;
                emitter.error = Some(error);
            }
            Err(_) => {
                emitter.failed = true;
                emitter.error = Some(
                    ExcelError::new(ExcelErrorKind::Value)
                        .with_message("progress callback panicked".to_string()),
                );
            }
        }
    }

    /// Ends a successful evaluation: reports `(total, total)` and returns the
    /// first error the callback raised, if any.
    pub fn finish_success(&self) -> Option<ExcelError> {
        self.done
            .store(self.total.load(Ordering::Relaxed), Ordering::Relaxed);
        self.emit(true);
        self.emitter
            .lock()
            .ok()
            .and_then(|mut emitter| emitter.error.take())
    }
}

/// Reads the clock and calls the host if due, without adding work. Use where
/// a stretch with no loop starts or ends.
pub fn heartbeat(reporter: Option<&Arc<ProgressReporter>>) {
    if let Some(reporter) = reporter {
        reporter.poll();
    }
}

/// A slice of the bar: `budget` weighted units spread over `steps_total` steps.
pub struct ProgressSpan {
    reporter: Option<Arc<ProgressReporter>>,
    budget: u64,
    steps_total: u64,
    steps_done: u64,
    credited: u64,
}

impl ProgressSpan {
    /// With `None`, every method does nothing.
    pub fn new(reporter: Option<&Arc<ProgressReporter>>, budget: u64, steps_total: u64) -> Self {
        Self {
            reporter: reporter.cloned(),
            budget,
            steps_total,
            steps_done: 0,
            credited: 0,
        }
    }

    /// `steps` more steps are done.
    pub fn step(&mut self, steps: u64) {
        let Some(reporter) = &self.reporter else {
            return;
        };
        self.steps_done = self.steps_done.saturating_add(steps).min(self.steps_total);
        let target = if self.steps_total == 0 {
            0
        } else {
            (u128::from(self.budget) * u128::from(self.steps_done) / u128::from(self.steps_total))
                as u64
        };
        let delta = target.saturating_sub(self.credited);
        self.credited += delta;
        reporter.advance(delta, steps >= HEAVY_STEPS);
    }

    /// `absolute` steps are done in total (no-op if fewer than already counted).
    pub fn set_steps(&mut self, absolute: u64) {
        self.step(absolute.saturating_sub(self.steps_done));
    }

    /// Credits what is left of the budget.
    pub fn finish(&mut self) {
        let Some(reporter) = &self.reporter else {
            return;
        };
        let delta = self.budget.saturating_sub(self.credited);
        self.credited = self.budget;
        self.steps_done = self.steps_total;
        reporter.advance(delta, true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex as StdMutex;

    type Calls = Arc<StdMutex<Vec<(u64, u64)>>>;

    fn recording_reporter() -> (Arc<ProgressReporter>, Calls) {
        let calls: Calls = Arc::new(StdMutex::new(Vec::new()));
        let sink = calls.clone();
        let reporter = ProgressReporter::new(Box::new(move |done, total| {
            sink.lock().unwrap().push((done, total));
            Ok(())
        }));
        (reporter, calls)
    }

    #[test]
    fn span_without_reporter_does_nothing() {
        let mut span = ProgressSpan::new(None, 100, 10);
        span.step(5);
        span.finish();
    }

    #[test]
    fn span_credits_proportionally_and_finish_credits_the_rest() {
        let (reporter, _calls) = recording_reporter();
        reporter.add_total(100);
        let mut span = ProgressSpan::new(Some(&reporter), 100, 10);
        span.step(4);
        assert_eq!(reporter.done(), 40);
        span.set_steps(5);
        assert_eq!(reporter.done(), 50);
        span.finish();
        assert_eq!(reporter.done(), 100);
    }

    #[test]
    fn done_never_exceeds_total_and_total_never_shrinks() {
        let (reporter, calls) = recording_reporter();
        reporter.add_total(10);
        reporter.advance(50, true);
        reporter.emit_now();
        reporter.raise_total_to(5);
        assert_eq!(reporter.total(), 10);
        let calls = calls.lock().unwrap();
        assert!(calls.iter().all(|&(done, total)| done <= total));
    }

    #[test]
    fn emit_interval_throttles_calls() {
        let (reporter, calls) = recording_reporter();
        reporter.add_total(1_000_000);
        for _ in 0..100_000 {
            reporter.advance(1, true);
        }
        // 100,000 heavy calls inside far less than 125 ms emit at most once.
        assert!(calls.lock().unwrap().len() <= 2);
    }

    #[test]
    fn first_error_is_kept_and_stops_further_calls() {
        let count = Arc::new(StdMutex::new(0_u32));
        let seen = count.clone();
        let reporter = ProgressReporter::new(Box::new(move |_, _| {
            *seen.lock().unwrap() += 1;
            Err(ExcelError::new(ExcelErrorKind::Value).with_message("first".to_string()))
        }));
        reporter.add_total(10);
        reporter.advance(1, true);
        reporter.emit_now();
        reporter.emit_now();
        assert_eq!(*count.lock().unwrap(), 1);
        let error = reporter.finish_success().expect("stored error");
        assert_eq!(error.message(), Some("first"));
    }

    #[test]
    fn a_panicking_callback_becomes_an_error() {
        let reporter = ProgressReporter::new(Box::new(|_, _| panic!("boom")));
        reporter.add_total(10);
        reporter.emit_now();
        let error = reporter.finish_success().expect("stored error");
        assert_eq!(error.message(), Some("progress callback panicked"));
    }

    #[test]
    fn other_threads_never_call_the_host() {
        let (reporter, calls) = recording_reporter();
        reporter.add_total(10);
        let shared = reporter.clone();
        std::thread::spawn(move || {
            shared.advance(5, true);
            shared.emit_now();
        })
        .join()
        .unwrap();
        assert!(calls.lock().unwrap().is_empty());
        assert_eq!(reporter.done(), 5);
    }

    #[test]
    fn finish_success_reports_total_total() {
        let (reporter, calls) = recording_reporter();
        reporter.add_total(30);
        reporter.advance(10, false);
        assert!(reporter.finish_success().is_none());
        assert_eq!(calls.lock().unwrap().last(), Some(&(30, 30)));
    }
}
