//! Progress callback of a full evaluation.
use crate::engine::{CancelToken, Engine, EvalConfig, ProgressCallback};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};
use std::sync::{Arc, Mutex};

type Calls = Arc<Mutex<Vec<(u64, u64)>>>;

fn recording_callback() -> (ProgressCallback, Calls) {
    let calls: Calls = Arc::new(Mutex::new(Vec::new()));
    let sink = calls.clone();
    (
        Box::new(move |done, total| {
            sink.lock().unwrap().push((done, total));
            Ok(())
        }),
        calls,
    )
}

/// A deferred-build engine with `rows` formulas in `Sheet1!B`, each reading `A`.
fn deferred_engine(rows: u32) -> Engine<TestWorkbook> {
    let config = EvalConfig {
        defer_graph_building: true,
        ..Default::default()
    };
    let mut engine = Engine::new(TestWorkbook::default(), config);
    engine.graph.add_sheet("Sheet1").unwrap();
    for row in 1..=rows {
        engine
            .set_cell_value("Sheet1", row, 1, LiteralValue::Number(f64::from(row)))
            .unwrap();
        engine.stage_formula_text("Sheet1", row, 2, format!("=A{row}*2"));
    }
    engine
}

#[test]
fn reports_monotonic_progress_ending_at_total() {
    let mut engine = deferred_engine(3_000);
    let (callback, calls) = recording_callback();
    engine
        .with_progress(Some(callback), |engine| {
            engine.evaluate_all_cancellable(CancelToken::new())
        })
        .unwrap();
    let calls = calls.lock().unwrap();
    assert!(calls.len() >= 2, "start and finish at least: {calls:?}");
    assert_eq!(calls.first().map(|call| call.0), Some(0));
    let last = calls.last().unwrap();
    assert_eq!(last.0, last.1, "ends at (total, total)");
    for pair in calls.windows(2) {
        assert!(pair[0].0 <= pair[1].0, "done decreased: {pair:?}");
        assert!(pair[0].1 <= pair[1].1, "total decreased: {pair:?}");
    }
    assert!(calls.iter().all(|&(done, total)| done <= total));
    assert_eq!(
        engine.get_cell_value("Sheet1", 3_000, 2),
        Some(LiteralValue::Number(6_000.0))
    );
}

#[test]
fn no_callback_changes_nothing() {
    let mut with_callback = deferred_engine(500);
    let mut without = deferred_engine(500);
    let (callback, _calls) = recording_callback();
    let first = with_callback
        .with_progress(Some(callback), |engine| engine.evaluate_all())
        .unwrap();
    let second = without
        .with_progress(None, |engine| engine.evaluate_all())
        .unwrap();
    assert_eq!(first.computed_vertices, second.computed_vertices);
    assert!(with_callback.progress_is_idle());
    assert!(without.progress_is_idle());
}

#[test]
fn a_throwing_callback_finishes_the_evaluation_then_raises_the_first_error() {
    let mut engine = deferred_engine(2_000);
    let callback: ProgressCallback = Box::new(|_, _| {
        Err(ExcelError::new(ExcelErrorKind::Value).with_message("host threw".to_string()))
    });
    let error = engine
        .with_progress(Some(callback), |engine| engine.evaluate_all())
        .unwrap_err();
    assert_eq!(error.message(), Some("host threw"));
    assert_eq!(
        engine.get_cell_value("Sheet1", 2_000, 2),
        Some(LiteralValue::Number(4_000.0)),
        "the evaluation finished"
    );
    assert!(engine.evaluate_all().is_ok(), "the engine stays usable");
    assert!(engine.progress_is_idle());
}

#[test]
fn an_engine_error_wins_over_a_callback_error() {
    let mut engine = deferred_engine(10);
    let token = CancelToken::new();
    token.cancel();
    let callback: ProgressCallback = Box::new(|_, _| {
        Err(ExcelError::new(ExcelErrorKind::Value).with_message("host threw".to_string()))
    });
    let error = engine
        .with_progress(Some(callback), |engine| {
            engine.evaluate_all_cancellable(token)
        })
        .unwrap_err();
    assert_eq!(error.kind, ExcelErrorKind::Cancelled);
}

#[test]
fn the_graph_build_moves_the_bar_before_evaluation_starts() {
    use crate::engine::ProgressReporter;
    use std::time::Duration;
    let mut engine = deferred_engine(20_000);
    let (callback, calls) = recording_callback();
    // Zero interval: every tick whose `done` moved calls the host.
    let reporter = ProgressReporter::with_interval(callback, Duration::ZERO);
    engine
        .with_progress_reporter(reporter, |engine| engine.build_graph_all())
        .unwrap();
    let calls = calls.lock().unwrap();
    let total = calls.last().unwrap().1;
    let build_share = total * 17 / 30;
    // `build_graph_all` alone: only the build's own ticks can produce a call
    // between the start and the finish, with done inside the build's share
    // (17 of 30 weight units per formula).
    assert!(
        calls[1..calls.len() - 1]
            .iter()
            .any(|&(done, _)| done > 0 && done <= build_share),
        "no call from inside the graph build: {calls:?}"
    );
}
