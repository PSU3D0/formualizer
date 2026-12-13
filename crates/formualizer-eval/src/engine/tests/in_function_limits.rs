//! Limits enforced while a single function runs (#619, #254, #621, #620).
//!
//! A request's deadline, `max_work_units` budget and cancellation token used
//! to be checked only between vertices, so one long-running builtin held the
//! worker for its whole run. Functions now poll one request-scoped token that
//! reports all three; the engine refuses the interrupted result and fails the
//! request with the real reason.

use std::time::{Duration, Instant};

use crate::engine::range_view::RangeView;
use crate::engine::{
    CancelToken, DateSystem, DeadlineResourceBudget, Engine, EvalConfig, EvaluationBudgets,
    EvaluationTarget, TargetEvalOptions, WorkResourceBudget,
};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{
    ExcelError, ExcelErrorExtra, ExcelErrorKind, LiteralValue, ResourceExhaustionReason,
};
use formualizer_parse::parser::parse;

/// Formulas that run for many seconds unbudgeted (minutes in a debug build):
/// each does `22,500 x 22,500` element work inside one call.
const LONG_RUNNING: &[&str] = &[
    "=SUMIF(SEQUENCE(150,150),SEQUENCE(150,150))",
    "=COUNTIFS(SEQUENCE(150,150),SEQUENCE(150,150))",
    "=MATCH(SEQUENCE(150,150),SEQUENCE(150,150))",
    "=MATCH(SEQUENCE(150,150),SEQUENCE(150,150),0)",
    "=VLOOKUP(SEQUENCE(150,150),SEQUENCE(150,150),1)",
];

/// Far below any of [`LONG_RUNNING`]'s unbudgeted run times, far above the
/// time a stopped one needs to unwind, on a loaded debug build.
const PROMPT: Duration = Duration::from_secs(20);

fn engine_with(budgets: EvaluationBudgets, formula: &str) -> Engine<TestWorkbook> {
    let mut engine = Engine::new(
        TestWorkbook::default(),
        EvalConfig::default().with_evaluation_budgets(budgets),
    );
    engine
        .set_cell_formula("Sheet1", 1, 1, parse(formula).unwrap())
        .unwrap();
    engine
}

fn eval_a1(formula: &str) -> LiteralValue {
    let mut engine = engine_with(EvaluationBudgets::default(), formula);
    engine.evaluate_all().unwrap();
    engine
        .get_cell_value("Sheet1", 1, 1)
        .unwrap_or(LiteralValue::Empty)
}

fn deadline(limit: Duration) -> EvaluationBudgets {
    EvaluationBudgets {
        deadline: DeadlineResourceBudget {
            max_elapsed: Some(limit),
        },
        ..EvaluationBudgets::default()
    }
}

fn work(units: u64) -> EvaluationBudgets {
    EvaluationBudgets {
        work: WorkResourceBudget {
            max_work_units: Some(units),
        },
        ..EvaluationBudgets::default()
    }
}

fn resource_reason(error: &ExcelError) -> Option<ResourceExhaustionReason> {
    match error.extra() {
        ExcelErrorExtra::Resource { detail } => Some(detail.reason),
        _ => None,
    }
}

fn is_error(value: &LiteralValue, kind: ExcelErrorKind) -> bool {
    matches!(value, LiteralValue::Error(e) if e.kind == kind)
}

#[test]
fn deadline_stops_a_long_running_builtin_and_reports_the_deadline() {
    for formula in LONG_RUNNING {
        let mut engine = engine_with(deadline(Duration::from_millis(150)), formula);
        let started = Instant::now();
        let error = engine
            .evaluate_all()
            .expect_err("a request past its deadline fails");
        let elapsed = started.elapsed();
        assert_eq!(
            resource_reason(&error),
            Some(ResourceExhaustionReason::Deadline),
            "{formula}: {error:?}"
        );
        assert!(
            elapsed < PROMPT,
            "{formula} ran {elapsed:?} past a 150 ms deadline"
        );
        // The interrupted result is not a result: nothing was committed.
        let value = engine.get_cell_value("Sheet1", 1, 1);
        assert!(
            !matches!(&value, Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Cancelled),
            "{formula}: #CANCELLED must not be committed, got {value:?}"
        );
    }
}

#[test]
fn work_budget_stops_a_long_running_builtin_and_reports_work_units() {
    for formula in LONG_RUNNING {
        let mut engine = engine_with(work(1_000_000), formula);
        let started = Instant::now();
        let error = engine
            .evaluate_all()
            .expect_err("a request over its work budget fails");
        let elapsed = started.elapsed();
        assert_eq!(
            resource_reason(&error),
            Some(ResourceExhaustionReason::WorkUnits),
            "{formula}: {error:?}"
        );
        assert!(
            elapsed < PROMPT,
            "{formula} ran {elapsed:?} on a 1M-unit budget"
        );
    }
}

#[test]
fn cancel_token_stops_array_lookups_mid_function() {
    for formula in [
        "=MATCH(SEQUENCE(150,150),SEQUENCE(150,150))",
        "=VLOOKUP(SEQUENCE(150,150),SEQUENCE(150,150),1)",
    ] {
        let mut engine = engine_with(EvaluationBudgets::default(), formula);
        let token = CancelToken::new();
        let remote = token.clone();
        let canceller = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            remote.cancel();
        });
        let started = Instant::now();
        let error = engine
            .evaluate_all_cancellable(token)
            .expect_err("a cancelled request fails");
        let elapsed = started.elapsed();
        canceller.join().unwrap();
        assert_eq!(error.kind, ExcelErrorKind::Cancelled, "{formula}");
        assert!(
            elapsed < PROMPT,
            "{formula} ran {elapsed:?} after cancellation"
        );
    }
}

#[test]
fn an_error_handler_cannot_swallow_an_in_function_stop() {
    // IFERROR turns the stopped MATCH's #CANCELLED into 0; that 0 was computed
    // across the stop and must not be reported as the request's result.
    let formula = "=IFERROR(MATCH(SEQUENCE(150,150),SEQUENCE(150,150)),0)";
    let mut engine = engine_with(deadline(Duration::from_millis(150)), formula);
    let error = engine.evaluate_all().expect_err("deadline, not Ok(0)");
    assert_eq!(
        resource_reason(&error),
        Some(ResourceExhaustionReason::Deadline)
    );
    assert_ne!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(0.0))
    );

    let mut engine = engine_with(work(1_000_000), formula);
    let error = engine.evaluate_all().expect_err("work budget, not Ok(0)");
    assert_eq!(
        resource_reason(&error),
        Some(ResourceExhaustionReason::WorkUnits)
    );
}

#[test]
fn a_stopped_request_leaves_the_engine_usable_and_the_next_request_clean() {
    let mut engine = engine_with(
        work(1_000_000),
        "=MATCH(SEQUENCE(150,150),SEQUENCE(150,150))",
    );
    assert!(engine.evaluate_all().is_err());
    // The trip is per request: a cheap formula in the same engine evaluates.
    engine
        .set_cell_formula(
            "Sheet1",
            1,
            1,
            parse("=SUM(MATCH({2,3},{1,2,3},0))").unwrap(),
        )
        .unwrap();
    engine
        .evaluate_all()
        .expect("the next request starts clean");
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(5.0))
    );
}

#[test]
fn budgets_that_are_not_reached_do_not_change_results() {
    for (formula, expected) in [
        ("=SUM(SUMIF(SEQUENCE(3,3),SEQUENCE(3,3)))", 45.0),
        ("=SUM(COUNTIFS(SEQUENCE(3,3),SEQUENCE(3,3)))", 9.0),
        ("=SUM(MATCH({2,3},{1,2,3},0))", 5.0),
        ("=SUM(VLOOKUP({1,3},{1,10;2,20;3,30},2))", 40.0),
    ] {
        let unbudgeted = eval_a1(formula);
        assert_eq!(unbudgeted, LiteralValue::Number(expected), "{formula}");
        let budgets = EvaluationBudgets {
            deadline: DeadlineResourceBudget {
                max_elapsed: Some(Duration::from_secs(600)),
            },
            work: WorkResourceBudget {
                max_work_units: Some(10_000),
            },
            ..EvaluationBudgets::default()
        };
        let mut engine = engine_with(budgets, formula);
        engine.evaluate_all().unwrap();
        assert_eq!(
            engine.get_cell_value("Sheet1", 1, 1),
            Some(unbudgeted),
            "{formula}"
        );
    }
}

// ---- DDB (#619) ----

fn number(value: LiteralValue) -> f64 {
    match value {
        LiteralValue::Number(n) => n,
        other => panic!("expected a number, got {other:?}"),
    }
}

#[test]
fn ddb_short_schedules_are_unchanged() {
    assert_eq!(number(eval_a1("=DDB(2400,300,10,1)")), 480.0);
    assert_eq!(number(eval_a1("=DDB(2400,300,10,2)")), 384.0);
    assert!((number(eval_a1("=DDB(2400,300,10,10)")) - 22.1225472).abs() < 1e-9);
    // factor > life: everything above salvage goes in period 1, nothing after.
    assert_eq!(number(eval_a1("=DDB(1000,100,2,1,3)")), 900.0);
    assert_eq!(number(eval_a1("=DDB(1000,100,2,2,3)")), 0.0);
}

#[test]
fn ddb_long_schedules_are_computed_without_iterating_every_period() {
    let started = Instant::now();
    let huge = number(eval_a1("=DDB(1000,0,1E10,1E10)"));
    assert!(started.elapsed() < PROMPT);
    // 1000 * (1 - 2e-10)^(1e10 - 1) * 2e-10 = 2e-7 * e^-2
    let expected = 2.0e-7 * (-2.0f64).exp();
    assert!(((huge - expected) / expected).abs() < 1e-9, "{huge}");

    // A period past i32::MAX is that period, not a saturated 2,147,483,647.
    let beyond = number(eval_a1("=DDB(1000,0,1E10,3E9)"));
    let saturated = number(eval_a1("=DDB(1000,0,1E10,2147483647)"));
    assert!(beyond < saturated, "{beyond} vs {saturated}");

    // The closed form continues the loop: just past the switch-over it agrees
    // with iterating, and it respects the salvage floor.
    let (cost, salvage, life, period) = (1.0e6f64, 10.0f64, 3.0e6f64, (1u32 << 20) + 1);
    let rate = 2.0 / life;
    let (mut value, mut expected) = (cost, 0.0);
    for _ in 1..=period {
        expected = value * rate;
        if value - expected < salvage {
            expected = (value - salvage).max(0.0);
        }
        value -= expected;
    }
    let closed = number(eval_a1("=DDB(1000000,10,3000000,1048577)"));
    assert!(
        ((closed - expected) / expected).abs() < 1e-9,
        "{closed} vs {expected}"
    );
    assert_eq!(number(eval_a1("=DDB(1000,999.9999,3000000,2999999)")), 0.0);
}

// ---- FREQUENCY (#619 catalog sweep) ----

#[test]
fn frequency_bins_by_search_with_unchanged_results() {
    // Unsorted bins, duplicates, values on a boundary, below and above.
    assert_eq!(
        eval_a1("=TEXTJOIN(\",\",TRUE,FREQUENCY({1,2,2,4,5,6,9,-3},{4,2,2}))"),
        LiteralValue::Text("4,0,1,3".into())
    );
    assert_eq!(
        eval_a1("=TEXTJOIN(\",\",TRUE,FREQUENCY({79,85,78,85,50,81,95,88,97},{70,79,89}))"),
        LiteralValue::Text("1,2,4,2".into())
    );
    // A million values into a million bins used to be 10^12 comparisons.
    let started = Instant::now();
    let total = eval_a1("=SUM(FREQUENCY(SEQUENCE(1000,1000),SEQUENCE(1000,1000)))");
    assert_eq!(total, LiteralValue::Number(1_000_000.0));
    assert!(started.elapsed() < PROMPT);
}

// ---- Wide arrays and LET (#621) ----

#[test]
fn an_array_wider_than_any_budget_is_num_before_it_is_stored() {
    // 1,048,576 columns: about 16 KB per column before the fix (17 GB).
    let started = Instant::now();
    assert!(is_error(&eval_a1("=TRANSPOSE(P:P)"), ExcelErrorKind::Num));
    assert!(is_error(
        &eval_a1("=TOROW(P1:P200000)"),
        ExcelErrorKind::Num
    ));
    assert!(is_error(
        &eval_a1("=SUM(TRANSPOSE(P:P))"),
        ExcelErrorKind::Num
    ));
    assert!(started.elapsed() < PROMPT);
    // An intermediate wider than the sheet but within budget still works.
    assert_eq!(
        eval_a1("=COLUMNS(TRANSPOSE(P1:P20000))"),
        LiteralValue::Number(20_000.0)
    );
}

#[test]
fn owned_views_reserve_by_row_count_and_refuse_unstorable_widths() {
    let wide = |cols: usize| vec![vec![LiteralValue::Number(1.0); cols]];
    let view = RangeView::try_from_owned_rows(wide(16_384), DateSystem::Excel1900, None).unwrap();
    assert_eq!(view.dims(), (1, 16_384));
    // One row per column is reserved, not a 1,024-row first chunk.
    assert_eq!(view.sheet().chunk_rows, 1);
    let error =
        RangeView::try_from_owned_rows(wide(131_073), DateSystem::Excel1900, None).unwrap_err();
    assert_eq!(error.kind, ExcelErrorKind::Num);
    // The infallible constructor degrades to a 1x1 #NUM! instead of panicking.
    let view = RangeView::from_owned_rows(wide(131_073), DateSystem::Excel1900);
    assert_eq!(view.dims(), (1, 1));
    assert!(is_error(&view.get_cell(0, 0), ExcelErrorKind::Num));
    // Tall arrays are charged by cell count alone, as before.
    let tall = vec![vec![LiteralValue::Number(1.0)]; 200_000];
    assert!(RangeView::try_from_owned_rows(tall, DateSystem::Excel1900, None).is_ok());
}

#[test]
fn let_holds_a_bound_range_to_the_materialisation_budget() {
    // 25M cells is over the 2^24 budget: the name binds #NUM! instead of
    // copying 800 MB, and the error surfaces only where the copy is used.
    let started = Instant::now();
    assert_eq!(eval_a1("=LET(v,B1:Z1000000,0)"), LiteralValue::Number(0.0));
    assert!(is_error(
        &eval_a1("=LET(v,B1:Z1000000,v+0)"),
        ExcelErrorKind::Num
    ));
    // 4.7 billion cells: aborted the process before the fix.
    assert_eq!(
        eval_a1("=LET(v,G36:UHB327676,0)"),
        LiteralValue::Number(0.0)
    );
    assert!(started.elapsed() < PROMPT);
    // By-reference uses of the name never needed the copy.
    assert_eq!(
        eval_a1("=LET(v,B1:Z1000000,ROWS(v))"),
        LiteralValue::Number(1_000_000.0)
    );
    // Within budget nothing changes.
    assert_eq!(
        eval_a1("=LET(v,SEQUENCE(2,3),SUM(v)+ROWS(v))"),
        LiteralValue::Number(23.0)
    );
}

// ---- One-row spills (#620) ----

#[test]
fn a_one_row_spill_commits_in_linear_time_with_correct_values() {
    let mut engine = engine_with(EvaluationBudgets::default(), "=SEQUENCE(1,9947)");
    let started = Instant::now();
    engine.evaluate_all().unwrap();
    // Quadratic in the width before the fix: 14 s in a release build.
    assert!(started.elapsed() < PROMPT, "{:?}", started.elapsed());
    for col in [1u32, 2, 4_000, 9_947] {
        assert_eq!(
            engine.get_cell_value("Sheet1", 1, col),
            Some(LiteralValue::Number(f64::from(col))),
            "column {col}"
        );
    }
    assert_eq!(engine.get_cell_value("Sheet1", 1, 9_948), None);
}

// ---- Row / column walks and literal conversion (#254) ----

fn grid(rows: usize, cols: usize) -> Vec<Vec<LiteralValue>> {
    (0..rows)
        .map(|r| {
            (0..cols)
                .map(|c| LiteralValue::Number((r * cols + c) as f64))
                .collect()
        })
        .collect()
}

fn view_with(rows: usize, cols: usize, token: &CancelToken) -> RangeView<'static> {
    RangeView::try_from_owned_rows(grid(rows, cols), DateSystem::Excel1900, None)
        .unwrap()
        .with_cancel_token(Some(token.clone()))
}

#[test]
fn row_and_column_walks_do_not_start_on_a_cancelled_token() {
    let token = CancelToken::new();
    let view = view_with(8, 8, &token);
    token.cancel();
    let mut visited = 0usize;
    let error = view
        .for_each_row(&mut |_| {
            visited += 1;
            Ok(())
        })
        .unwrap_err();
    assert_eq!(error.kind, ExcelErrorKind::Cancelled);
    let error = view
        .for_each_col(&mut |_| {
            visited += 1;
            Ok(())
        })
        .unwrap_err();
    assert_eq!(error.kind, ExcelErrorKind::Cancelled);
    assert_eq!(visited, 0, "the token is polled before the first cell");
}

#[test]
fn row_walk_stops_within_one_poll_interval_of_cancellation() {
    // 10 columns: the token is polled every ceil(4096 / 10) = 410 rows.
    let token = CancelToken::new();
    let view = view_with(2_000, 10, &token);
    let mut rows_seen = 0usize;
    let error = view
        .for_each_row(&mut |row| {
            assert_eq!(row.len(), 10);
            rows_seen += 1;
            if rows_seen == 5 {
                token.cancel();
            }
            Ok(())
        })
        .unwrap_err();
    assert_eq!(error.kind, ExcelErrorKind::Cancelled);
    assert_eq!(
        rows_seen, 410,
        "cancelled at row 5, observed at the next poll"
    );
}

#[test]
fn column_walk_polls_inside_a_tall_column_and_skips_the_unfinished_one() {
    // 5,000-row columns: the second poll falls inside the first column, so a
    // token cancelled by another thread stops the walk mid-column. Here the
    // visitor cancels after column 1; column 2's buffering observes it.
    let token = CancelToken::new();
    let view = view_with(5_000, 4, &token);
    let mut cols_seen = 0usize;
    let error = view
        .for_each_col(&mut |col| {
            assert_eq!(col.len(), 5_000);
            cols_seen += 1;
            token.cancel();
            Ok(())
        })
        .unwrap_err();
    assert_eq!(error.kind, ExcelErrorKind::Cancelled);
    assert_eq!(
        cols_seen, 1,
        "the unfinished column is never handed to the visitor"
    );
}

#[test]
fn a_visitor_error_stops_the_walk_and_is_returned_unchanged() {
    let token = CancelToken::new();
    let view = view_with(10, 3, &token);
    let mut rows_seen = 0usize;
    let error = view
        .for_each_row(&mut |_| {
            rows_seen += 1;
            Err(ExcelError::new(ExcelErrorKind::Div))
        })
        .unwrap_err();
    assert_eq!((error.kind, rows_seen), (ExcelErrorKind::Div, 1));
}

#[test]
fn literal_conversion_reports_cancellation_as_an_error_value() {
    use crate::traits::CalcValue;
    let token = CancelToken::new();
    // Uncancelled: the copy is the array.
    let array = CalcValue::Range(view_with(3, 2, &token)).into_literal();
    assert_eq!(array, LiteralValue::Array(grid(3, 2)));
    // Cancelled: #CANCELLED, never a partial array and never silently Empty.
    let view = view_with(3, 2, &token);
    token.cancel();
    assert!(is_error(
        &CalcValue::Range(view).into_literal(),
        ExcelErrorKind::Cancelled
    ));
    // A single cell is a read, not a walk: it has no checkpoint.
    let cell = CalcValue::Range(view_with(1, 1, &token)).into_literal();
    assert_eq!(cell, LiteralValue::Number(0.0));
}

// ---- Review regressions ----

#[test]
fn a_lowered_array_budget_applies_to_the_shape_being_built() {
    use crate::engine::ScratchResourceBudget;
    let budgets = EvaluationBudgets {
        scratch: ScratchResourceBudget {
            materialized_array_cells: Some(20_000),
            ..ScratchResourceBudget::default()
        },
        ..EvaluationBudgets::default()
    };
    let eval = |formula: &str| {
        let mut engine = engine_with(budgets.clone(), formula);
        engine.evaluate_all().unwrap();
        engine
            .get_cell_value("Sheet1", 1, 1)
            .unwrap_or(LiteralValue::Empty)
    };
    // 1 x 20,000 is wider than a sheet, so it is charged 128 rows per column:
    // far over a 20,000-cell budget, although it is only 20,000 cells.
    assert!(is_error(
        &eval("=SUM(TRANSPOSE(B1:B20000))"),
        ExcelErrorKind::Num
    ));
    // Up to sheet width the charge is the cell count, as before.
    assert_eq!(
        eval("=COLUMNS(TRANSPOSE(B1:B16384))"),
        LiteralValue::Number(16_384.0)
    );
}

#[test]
fn a_refused_wide_array_is_an_error_value_not_a_range() {
    // A refused array reaches its consumer as the `#NUM!` value itself, the
    // same way any other function error does (so ROWS/COLUMNS treat it as
    // they treat `FILTER`'s `#CALC!`), never as a 1x1 range holding it.
    for formula in [
        "=TRANSPOSE(B1:B131073)",
        "=TOROW(B1:B200000)",
        "=SUM(TRANSPOSE(B1:B131073))",
        "=ISERROR(TRANSPOSE(B1:B131073))+NA()",
    ] {
        let value = eval_a1(formula);
        assert!(
            matches!(value, LiteralValue::Error(_)),
            "{formula}: {value:?}"
        );
    }
    assert_eq!(
        eval_a1("=ISERROR(TRANSPOSE(B1:B131073))"),
        LiteralValue::Boolean(true)
    );
    assert_eq!(
        eval_a1("=COLUMNS(TRANSPOSE(B1:B131072))"),
        LiteralValue::Number(131_072.0)
    );
}

#[test]
fn a_formula_name_does_not_cache_a_value_computed_across_a_stop() {
    use crate::engine::named_range::{NameScope, NamedDefinition};
    let mut engine = engine_with(work(100), "=Expensive+1");
    let ast = parse("=IFERROR(SUM(MATCH(SEQUENCE(10),SEQUENCE(100))),987)").unwrap();
    engine
        .define_name(
            "Expensive",
            NamedDefinition::Formula {
                ast,
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            },
            NameScope::Workbook,
        )
        .unwrap();
    let error = engine.evaluate_all().expect_err("work budget");
    assert_eq!(
        resource_reason(&error),
        Some(ResourceExhaustionReason::WorkUnits)
    );
    let cached = engine.get_cell_value("Sheet1", 1, 1);
    assert!(
        !matches!(&cached, Some(LiteralValue::Number(n)) if *n == 988.0),
        "IFERROR's fallback over a stopped MATCH was published: {cached:?}"
    );
    assert!(
        !matches!(&cached, Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Cancelled),
        "#CANCELLED was published: {cached:?}"
    );
}

#[test]
fn a_token_kept_from_a_finished_request_does_not_affect_the_next() {
    // Each request has its own limits: tripping the first leaves the engine's
    // next request with a clean, independent mirror.
    let mut engine = engine_with(
        work(1_000_000),
        "=MATCH(SEQUENCE(150,150),SEQUENCE(150,150))",
    );
    assert!(engine.evaluate_all().is_err());
    let stale = engine.request_limits.clone().expect("armed request");
    assert!(stale.tripped().is_some());
    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=1+1").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    let current = engine.request_limits.as_ref().expect("armed request");
    assert!(!std::sync::Arc::ptr_eq(&stale, current));
    assert!(current.tripped().is_none());
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(2.0))
    );
}

#[test]
fn only_requests_with_a_stop_condition_need_a_limit_mirror() {
    // The common request: nothing to mirror, so nothing is allocated or
    // synchronised for it.
    let mut engine = engine_with(EvaluationBudgets::default(), "=SUM(MATCH({2,3},{1,2,3},0))");
    engine.evaluate_all().unwrap();
    assert!(engine.request_limits.is_none());
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(5.0))
    );

    // A token alone enables step admission and is still honoured
    // inside the function: IFERROR cannot turn the stop into a result.
    let mut engine = engine_with(
        EvaluationBudgets::default(),
        "=IFERROR(MATCH(SEQUENCE(150,150),SEQUENCE(150,150)),0)",
    );
    let token = CancelToken::new();
    let remote = token.clone();
    let canceller = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        remote.cancel();
    });
    let started = Instant::now();
    let error = engine
        .evaluate_all_cancellable(token)
        .expect_err("cancelled, not Ok(0)");
    canceller.join().unwrap();
    assert_eq!(error.kind, ExcelErrorKind::Cancelled);
    assert!(started.elapsed() < PROMPT);
    assert!(engine.request_limits.is_some());
    assert_ne!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(0.0))
    );
}

#[test]
fn a_deadline_composed_onto_an_unbudgeted_request_still_stops_a_function() {
    // The call's own deadline arrives after the request has begun; the mirror
    // is armed then, so the function stops and IFERROR cannot hide it.
    let mut engine = engine_with(
        EvaluationBudgets::default(),
        "=IFERROR(MATCH(SEQUENCE(150,150),SEQUENCE(150,150)),0)",
    );
    let started = Instant::now();
    let error = engine
        .evaluate_targets_with_options(
            &[EvaluationTarget::Cell {
                sheet: "Sheet1".to_string(),
                row: 1,
                col: 1,
            }],
            TargetEvalOptions {
                deadline: Some(Instant::now() + Duration::from_millis(150)),
                ..TargetEvalOptions::default()
            },
        )
        .expect_err("deadline, not Ok(0)");
    assert_eq!(
        resource_reason(&error),
        Some(ResourceExhaustionReason::Deadline)
    );
    assert!(started.elapsed() < PROMPT);
    assert!(engine.request_limits.is_some());
    assert_ne!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(0.0))
    );

    // The next, unlimited request drops the mirror again.
    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=1+1").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    assert!(engine.request_limits.is_none());
}

// ---- #676, #677, #680, #681, #682, #683, #684 ----

fn scratch_cells(cells: u64) -> EvaluationBudgets {
    EvaluationBudgets {
        scratch: crate::engine::ScratchResourceBudget {
            materialized_array_cells: Some(cells),
            ..Default::default()
        },
        ..EvaluationBudgets::default()
    }
}

fn eval_a1_with(budgets: EvaluationBudgets, formula: &str) -> LiteralValue {
    let mut engine = engine_with(budgets, formula);
    engine.evaluate_all().unwrap();
    engine
        .get_cell_value("Sheet1", 1, 1)
        .unwrap_or(LiteralValue::Empty)
}

/// The formula is in `Sheet1!A1` with `value` in `Sheet1!Z9`, so the sheet is
/// in use and an open range over an unused column has no rows.
fn eval_a1_on_used_sheet(formula: &str) -> LiteralValue {
    let mut engine = engine_with(EvaluationBudgets::default(), formula);
    engine
        .set_cell_value("Sheet1", 9, 26, LiteralValue::Number(1.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    engine
        .get_cell_value("Sheet1", 1, 1)
        .unwrap_or(LiteralValue::Empty)
}

#[test]
fn an_operand_with_no_cells_next_to_a_tailed_range_pads_to_na() {
    // #676: an operand with no rows or columns (an open range whose used
    // extent ends before it starts) met a range with a uniform tail and the
    // tail accessors reached `unreachable!`. A panic here fails the test.
    for formula in [
        "=SUM(-B3:B-B2:D2)",
        "=SUM(-C2:2-B1:B3)",
        "=SUM(-B:2-B1:D1)",
        "=SUM(IF(TRUE,-B:2)+B5:B9)",
        "=SUM(H3:H-H2:J2)",
        "=SUM(H2:J2-H3:H)",
        "=SUM(-B3:B*B2:D2)",
        "=SUM((-B3:B=B2:D2)*1)",
        "=SUM(POWER(-B3:B,B2:D2))",
        "=-B3:B-B2:D2",
        "=-B:2-2:4",
    ] {
        // Evaluating is the assertion; the values depend on the sheet.
        let _ = (eval_a1(formula), eval_a1_on_used_sheet(formula));
    }
    // With H2:J2 holding values, H3:H has no rows on either side of the
    // operator, and the result is `#N/A` at every position: what two arrays
    // of those shapes give when neither has a tail.
    for formula in [
        "=SUM(-H3:H-H2:J2)",
        "=SUM(H2:J2- -H3:H)",
        "=SUM(H3:H-H2:J2)",
    ] {
        let mut engine = engine_with(EvaluationBudgets::default(), formula);
        for (col, value) in [(8, 1.0), (9, 2.0), (10, 3.0)] {
            engine
                .set_cell_value("Sheet1", 2, col, LiteralValue::Number(value))
                .unwrap();
        }
        engine.evaluate_all().unwrap();
        let value = engine.get_cell_value("Sheet1", 1, 1);
        assert!(
            matches!(&value, Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Na),
            "{formula}: {value:?}"
        );
    }
    // Rows below the header are unaffected.
    let mut engine = engine_with(EvaluationBudgets::default(), "=SUM(-H3:H-H2:J2)");
    for (row, col, value) in [
        (2, 8, 1.0),
        (2, 9, 2.0),
        (2, 10, 3.0),
        (3, 8, 10.0),
        (4, 8, 20.0),
    ] {
        engine
            .set_cell_value("Sheet1", row, col, LiteralValue::Number(value))
            .unwrap();
    }
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(-102.0))
    );
}

/// The formula in `Sheet1!A1` with 1..5 in `Sheet1!B1:B5`, so `B6:B` and
/// `B8:B` have no rows.
fn eval_a1_over_b1_b5(formula: &str) -> LiteralValue {
    let mut engine = engine_with(EvaluationBudgets::default(), formula);
    for row in 1..=5 {
        engine
            .set_cell_value("Sheet1", row, 2, LiteralValue::Number(f64::from(row)))
            .unwrap();
    }
    engine.evaluate_all().unwrap();
    engine
        .get_cell_value("Sheet1", 1, 1)
        .unwrap_or(LiteralValue::Empty)
}

#[test]
fn a_one_cell_range_broadcasts_over_an_operand_with_no_cells() {
    // Follow-up to #676: a one-cell range is a single value, so next to an
    // open range with no rows it gives what the same cell written as `D1`
    // gives, not the `#N/A` padding of two arrays.
    for (one_cell, cell) in [("D1:D1", "D1"), ("B7:B7", "B7"), ("A9:A9", "A9")] {
        for op in ["*", "+", "-", "/", "^", "&", "=", "<"] {
            for open in ["B6:B", "B8:B"] {
                let range = format!("={open}{op}{one_cell}");
                let scalar = format!("={open}{op}{cell}");
                let got = eval_a1_over_b1_b5(&range);
                assert!(
                    !matches!(&got, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Na),
                    "{range}: {got:?}"
                );
                assert_eq!(got, eval_a1_over_b1_b5(&scalar), "{range} vs {scalar}");
            }
        }
    }
    for formula in [
        "=SUM(B6:B*D1:D1)",
        "=SUM(B6:B+D1:D1)",
        "=SUM(B8:B*B7:B7)",
        "=SUM(D1:D1*B6:B)",
    ] {
        assert_eq!(
            eval_a1_over_b1_b5(formula),
            LiteralValue::Number(0.0),
            "{formula}"
        );
    }
    assert_eq!(eval_a1("=C1:C1+C2:C"), LiteralValue::Number(0.0));
    // An operand with no cells next to more than one cell still pads to #N/A.
    assert!(matches!(
        eval_a1_over_b1_b5("=SUM(B8:B*B6:B7)"),
        LiteralValue::Error(e) if e.kind == ExcelErrorKind::Na
    ));
}

#[test]
fn criteria_aggregates_with_an_unpaired_range_are_value_errors_not_panics() {
    // #683: the pair loop indexed a criterion that was not there.
    for formula in [
        "=COUNTIFS(B1:D3,1,1)",
        "=COUNTIFS(B1:D3,1,B1:D3)",
        "=SUMIFS(B1:B3,C1:C3)",
        "=SUMIFS(B1:B3,C1:C3,1,D1:D3)",
        "=AVERAGEIFS(B1:B3,C1:C3,1,D1:D3)",
    ] {
        let value = eval_a1(formula);
        let LiteralValue::Error(error) = &value else {
            panic!("{formula}: {value:?}");
        };
        assert_eq!(error.kind, ExcelErrorKind::Value, "{formula}");
        assert!(
            !matches!(error.extra(), ExcelErrorExtra::FunctionPanicked { .. }),
            "{formula} panicked: {error:?}"
        );
    }
    assert_eq!(eval_a1("=COUNTIFS(B1:D3,1)"), LiteralValue::Number(0.0));
}

#[test]
fn deadline_stops_loops_that_walk_a_range_cell_by_cell() {
    // #677: each walks billions of cells of an empty sheet unbudgeted.
    for formula in [
        "=NPV(1,A1:XFD1048576)",
        "=MAXIFS(A1:XFD100000,A1:XFD100000,1)",
        "=MINIFS(A1:XFD100000,A1:XFD100000,1)",
        "=DSUM(A1:XFD1048576,1,A1:XFD1048576)",
        "=DCOUNT(A1:XFD100000,1,A1:XFD100000)",
        "=DGET(A1:XFD1048576,1,A1:XFD1048576)",
        "=DSTDEV(A1:XFD1048576,1,A1:XFD1048576)",
        "=DCOUNTA(A1:XFD1048576,1,A1:XFD1048576)",
    ] {
        let mut engine = engine_with(deadline(Duration::from_millis(150)), formula);
        // Values in the far corner, so the used region is the whole grid and
        // the walks cannot stop at it.
        for row in [100_000, 1_048_576] {
            engine
                .set_cell_value("Sheet1", row, 16_384, LiteralValue::Number(1.0))
                .unwrap();
        }
        let started = Instant::now();
        let error = engine
            .evaluate_all()
            .expect_err("a request past its deadline fails");
        let elapsed = started.elapsed();
        assert_eq!(
            resource_reason(&error),
            Some(ResourceExhaustionReason::Deadline),
            "{formula}: {error:?}"
        );
        assert!(
            elapsed < PROMPT,
            "{formula} ran {elapsed:?} past a 150 ms deadline"
        );
    }
}

/// An engine with `formula` in `Sheet1!A1` and `cells` on a `Data` sheet.
fn engine_with_data(
    budgets: EvaluationBudgets,
    formula: &str,
    cells: &[(u32, u32, LiteralValue)],
) -> Engine<TestWorkbook> {
    let mut engine = engine_with(budgets, formula);
    engine.add_sheet("Data").unwrap();
    for (row, col, value) in cells {
        engine
            .set_cell_value("Data", *row, *col, value.clone())
            .unwrap();
    }
    engine
}

#[test]
fn npv_and_maxifs_walk_only_the_used_region_of_a_reference() {
    // The walks charged one work unit per cell of the reference, used or
    // not: 1.6 to 17 billion here, for three values in the top-left corner.
    let cells = [
        (1, 1, LiteralValue::Number(100.0)),
        (1, 3, LiteralValue::Number(200.0)),
        (2, 2, LiteralValue::Number(-50.0)),
    ];
    let npv = 100.0 / 2.0 + 200.0 / 4.0 + -50.0 / 8.0;
    for (formula, expected) in [
        ("=NPV(1,Data!A1:XFD1048576)", npv),
        ("=NPV(1,Data!A1:XFD100000)", npv),
        ("=MAXIFS(Data!A1:XFD100000,Data!A1:XFD100000,\">0\")", 200.0),
        (
            "=MINIFS(Data!A1:XFD100000,Data!A1:XFD100000,\"<>7\")",
            -50.0,
        ),
    ] {
        let mut engine = engine_with_data(work(1_000_000), formula, &cells);
        engine.evaluate_all().unwrap();
        assert_eq!(
            engine.get_cell_value("Sheet1", 1, 1),
            Some(LiteralValue::Number(expected)),
            "{formula}"
        );
    }
}

#[test]
fn trimmed_walks_match_a_walk_over_the_exact_block() {
    // Regression guard (passes before and after the trim). Cells right of
    // column 64 and a formula cell, so the used region comes from the
    // sheet's column count rather than its chunk ends. NPV must take them in
    // row-major order: (3,70) before (40,90) before (50,100).
    let mut engine = engine_with_data(
        EvaluationBudgets::default(),
        "=NPV(1,Data!A1:CV100000)",
        &[
            (3, 70, LiteralValue::Number(8.0)),
            (50, 100, LiteralValue::Number(32.0)),
            (60, 2, LiteralValue::Text("ignored".into())),
        ],
    );
    engine
        .set_cell_formula("Data", 40, 90, parse("=2*8").unwrap())
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 2, 1, parse("=NPV(1,Data!A1:CV60)").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    let npv = 8.0 / 2.0 + 16.0 / 4.0 + 32.0 / 8.0;
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(npv))
    );
    assert_eq!(
        engine.get_cell_value("Sheet1", 2, 1),
        Some(LiteralValue::Number(npv))
    );

    // MAXIFS/MINIFS whose criteria match blanks, with criteria ranges whose
    // used region reaches past the target's (an error and text there must
    // not matter: the target is blank on those rows), and a target that
    // starts below row 1.
    let n = LiteralValue::Number;
    let cells = [
        (2, 1, n(4.0)),
        (3, 1, n(-3.0)),
        (5, 1, n(9.0)),
        (3, 2, LiteralValue::Text("x".into())),
        (
            900,
            2,
            LiteralValue::Error(ExcelError::new(ExcelErrorKind::Div)),
        ),
        (1_000, 3, LiteralValue::Text("y".into())),
    ];
    for (formula, expected) in [
        ("=MAXIFS(Data!A1:A100000,Data!B1:B100000,\"\")", 9.0),
        ("=MINIFS(Data!A1:A100000,Data!B1:B100000,\"\")", 4.0),
        ("=MINIFS(Data!A1:A100000,Data!B1:B100000,\"<>x\")", 4.0),
        (
            "=MAXIFS(Data!A1:A100000,Data!B1:B100000,\"\",Data!C1:C100000,\"\")",
            9.0,
        ),
        ("=MINIFS(Data!A3:A100000,Data!B3:B100000,\"x\")", -3.0),
        ("=MAXIFS(Data!A6:A100000,Data!B6:B100000,\"\")", 0.0),
        ("=MAXIFS(Data!D1:D100000,Data!B1:B100000,\"\")", 0.0),
    ] {
        let mut engine = engine_with_data(EvaluationBudgets::default(), formula, &cells);
        engine.evaluate_all().unwrap();
        assert_eq!(
            engine.get_cell_value("Sheet1", 1, 1),
            Some(n(expected)),
            "{formula}"
        );
    }
}

#[test]
fn workday_is_num_outside_the_date_range_without_stepping_to_it() {
    // #677: `WORKDAY(1,1E9)` stepped a day at a time to the end of the
    // calendar. `i64::MIN` days overflowed `abs`.
    for formula in [
        "=WORKDAY(1,1E9)",
        "=WORKDAY(1,-1E9)",
        "=WORKDAY(1,1E300)",
        "=WORKDAY(1,-1E300)",
        "=WORKDAY.INTL(1,1E9)",
        "=WORKDAY.INTL(1,-1E300,11)",
        // The last valid date is a Friday; the next workday is past it.
        "=WORKDAY(DATE(9999,12,31),1)",
        "=WORKDAY(10,-20)",
    ] {
        let started = Instant::now();
        let value = eval_a1(formula);
        assert!(
            is_error(&value, ExcelErrorKind::Num),
            "{formula}: {value:?}"
        );
        assert!(started.elapsed() < PROMPT, "{formula}");
    }
    for (formula, expected) in [
        ("=WORKDAY(45292,5)", 45299.0),
        ("=WORKDAY(45292,-5)", 45285.0),
        ("=WORKDAY(45292,0)", 45292.0),
        ("=WORKDAY.INTL(45292,5,11)", 45297.0),
        ("=WORKDAY(DATE(9999,12,24),5)", 2_958_465.0),
        ("=WORKDAY(8,-5)", 1.0),
    ] {
        assert_eq!(number(eval_a1(formula)), expected, "{formula}");
    }
}

#[test]
fn grouping_and_splitting_hold_their_inputs_and_results_to_the_array_budget() {
    // #680: none of these checked `materialized_array_cells`.
    let budget = || scratch_cells(1 << 20);
    for formula in [
        // 30,000 x 16,383 values read into the groups.
        "=GROUPBY(SEQUENCE(30000),B1:XFD30000,1)",
        // 1,500 distinct keys on each axis: a 1,500 x 1,500 grid.
        "=PIVOTBY(SEQUENCE(1500),SEQUENCE(1500),SEQUENCE(1500),1)",
        // 1,100 pieces in the first row, 1,100 rows: 1,101 x 1,101 padded.
        "=TEXTSPLIT(REPT(\",\",1100)&REPT(\";a\",1100),\",\",\";\")",
    ] {
        let value = eval_a1_with(budget(), &format!("=ROWS({})", &formula[1..]));
        // ROWS of an error is the error.
        let value = match value {
            LiteralValue::Number(_) => eval_a1_with(
                budget(),
                &format!("=IFERROR(INDEX({},1,1),\"refused\")", &formula[1..]),
            ),
            other => other,
        };
        assert!(
            is_error(&value, ExcelErrorKind::Num) || value == LiteralValue::Text("refused".into()),
            "{formula}: {value:?}"
        );
    }
    // Within the budget the results are unchanged.
    assert_eq!(
        eval_a1_with(
            budget(),
            "=ROWS(TEXTSPLIT(REPT(\",\",100)&REPT(\";a\",100),\",\",\";\"))"
        ),
        LiteralValue::Number(101.0)
    );
    assert_eq!(
        eval_a1_with(
            budget(),
            "=SUM(PIVOTBY(SEQUENCE(40),SEQUENCE(40),SEQUENCE(40),1,0))"
        ),
        LiteralValue::Number(820.0)
    );
    assert_eq!(
        eval_a1_with(
            budget(),
            "=ROWS(GROUPBY(MOD(SEQUENCE(40),4),SEQUENCE(40),1,0))"
        ),
        LiteralValue::Number(4.0)
    );
}

/// `Sheet1!B1:B{records+1}` = "Amt", 1, 2, ...; `D1` = "Calc" (not a database
/// label) and `D2` = `criterion`, a computed criterion relative to `B2`.
fn database_with_formula_criterion(
    budgets: EvaluationBudgets,
    records: u32,
    criterion: &str,
    formula: &str,
) -> Engine<TestWorkbook> {
    let mut engine = engine_with(budgets, formula);
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Text("Amt".into()))
        .unwrap();
    for row in 2..=records + 1 {
        engine
            .set_cell_value("Sheet1", row, 2, LiteralValue::Number(f64::from(row - 1)))
            .unwrap();
    }
    engine
        .set_cell_value("Sheet1", 1, 4, LiteralValue::Text("Calc".into()))
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 2, 4, parse(criterion).unwrap())
        .unwrap();
    engine
}

#[test]
fn every_formula_criterion_evaluation_is_a_stop_check() {
    // Draft 35: a D-function evaluates a computed criterion once per record
    // but polled once per 4,096 records. One work unit is charged per
    // evaluation: 100 records cannot finish on a budget of 10.
    let formula = "=DCOUNT(B1:B101,\"Amt\",D1:D2)";
    let mut engine = database_with_formula_criterion(work(10), 100, "=B2>0", formula);
    let error = engine
        .evaluate_all()
        .expect_err("a request over its work budget fails");
    assert_eq!(
        resource_reason(&error),
        Some(ResourceExhaustionReason::WorkUnits),
        "{error:?}"
    );
    // Unbudgeted, the same formula counts every record.
    let mut engine =
        database_with_formula_criterion(EvaluationBudgets::default(), 100, "=B2>0", formula);
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(100.0))
    );
}

#[test]
fn a_deadline_stops_between_expensive_formula_criteria() {
    // Draft 35: each CRITBINOM call takes a noticeable fraction of a second,
    // and 200 records were not interrupted because 200 is fewer than 4,096.
    // The criterion is cheap for the first record, so evaluating its own
    // cell does not reach the deadline.
    for function in ["DCOUNT", "DSUM", "DGET", "DSTDEV", "DCOUNTA"] {
        let formula = format!("={function}(B1:B201,\"Amt\",D1:D2)");
        let mut engine = database_with_formula_criterion(
            deadline(Duration::from_millis(150)),
            200,
            "=IF(B2>1,CRITBINOM(1E9,0.5,0.5)>B2,FALSE)",
            &formula,
        );
        let started = Instant::now();
        let error = engine
            .evaluate_all()
            .expect_err("a request past its deadline fails");
        let elapsed = started.elapsed();
        assert_eq!(
            resource_reason(&error),
            Some(ResourceExhaustionReason::Deadline),
            "{formula}: {error:?}"
        );
        assert!(
            elapsed < PROMPT,
            "{formula} ran {elapsed:?} past a 150 ms deadline"
        );
    }
}

#[test]
fn criteria_labels_map_to_database_columns_in_linear_work() {
    // Draft 37: each of 4,096 criteria labels was compared with every one of
    // 4,096 database headers, one work unit per comparison (16.8M units).
    let mut engine = engine_with(work(1_000_000), "=DSUM(B1:FAO2,1,B1:FAO2)");
    for col in 2..=4097 {
        engine
            .set_cell_value("Sheet1", 1, col, LiteralValue::Text(format!("Label{col}")))
            .unwrap();
    }
    engine
        .set_cell_value("Sheet1", 2, 2, LiteralValue::Number(5.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(5.0))
    );
}

#[test]
fn pivotby_holds_each_input_to_the_cell_budget_on_its_own() {
    // Draft 41: the column fields and the values were held to the budget as
    // one `rows x 2` array, so a PIVOTBY of more than half the budget in rows
    // was #NUM! although each input and the result are within it.
    let formula =
        "=SUM(PIVOTBY(MOD(SEQUENCE(600),10),MOD(SEQUENCE(600),7),SEQUENCE(600),\"SUM\",0))";
    assert_eq!(
        eval_a1_with(scratch_cells(1000), formula),
        LiteralValue::Number(180_300.0)
    );
    // An input over the budget is still refused.
    assert!(is_error(
        &eval_a1_with(
            scratch_cells(1000),
            "=SUM(PIVOTBY(SEQUENCE(1001),SEQUENCE(1001),SEQUENCE(1001),\"SUM\",0))"
        ),
        ExcelErrorKind::Num
    ));
}

#[test]
fn pivotby_charges_the_text_of_each_distinct_pair_of_keys_once() {
    // Draft 41: the key text was charged for every row, not for each pair of
    // keys the function holds: 3,000 rows of 70 pairs of short keys were more
    // than 2,000 bytes.
    let text_budget = || EvaluationBudgets {
        scratch: crate::engine::ScratchResourceBudget {
            materialized_array_text_bytes: Some(2_000),
            ..Default::default()
        },
        ..EvaluationBudgets::default()
    };
    let formula =
        "=SUM(PIVOTBY(MOD(SEQUENCE(3000),10),MOD(SEQUENCE(3000),7),SEQUENCE(3000),\"SUM\",0))";
    assert_eq!(
        eval_a1_with(text_budget(), formula),
        LiteralValue::Number(4_501_500.0)
    );
    // 1,000 distinct pairs are still more than 2,000 bytes of keys.
    let formula =
        "=SUM(PIVOTBY(MOD(SEQUENCE(3000),1000),MOD(SEQUENCE(3000),1),SEQUENCE(3000),\"SUM\",0))";
    assert!(is_error(
        &eval_a1_with(text_budget(), formula),
        ExcelErrorKind::Num
    ));
}

#[test]
fn textsplit_matches_case_insensitively_where_lowercasing_changes_length() {
    // Found with #680: offsets in the lowercased text were used to slice the
    // original, which panicked (or split in the wrong place) when a character
    // and its lowercase form differ in length.
    for (formula, expected) in [
        (
            "=TEXTJOIN(\"|\",FALSE,TEXTSPLIT(\"İİİ,a\",\",\",,,1))",
            "İİİ|a",
        ),
        (
            "=TEXTJOIN(\"|\",FALSE,TEXTSPLIT(\"İa,b,c,d\",\",\",,,1))",
            "İa|b|c|d",
        ),
        (
            "=TEXTJOIN(\"|\",FALSE,TEXTSPLIT(\"ẞẞẞẞ,b,c\",\",\",,,1))",
            "ẞẞẞẞ|b|c",
        ),
        (
            "=TEXTJOIN(\"|\",FALSE,TEXTSPLIT(\"aXbxc\",\"x\",,,1))",
            "a|b|c",
        ),
        (
            "=TEXTJOIN(\"|\",FALSE,TEXTSPLIT(\"aẞbßc\",\"ß\",,,1))",
            "a|b|c",
        ),
        ("=TEXTJOIN(\"|\",FALSE,TEXTSPLIT(\"aXbxc\",\"x\"))", "aXb|c"),
        (
            "=TEXTJOIN(\"|\",FALSE,TEXTSPLIT(\"a--b-c\",{\"-\",\"--\"}))",
            "a||b|c",
        ),
        (
            "=TEXTJOIN(\"|\",FALSE,TEXTSPLIT(\"a--b-c\",{\"--\",\"-\"}))",
            "a|b|c",
        ),
        ("=TEXTJOIN(\"|\",FALSE,TEXTSPLIT(\"a,b,\",\",\"))", "a|b|"),
    ] {
        assert_eq!(
            eval_a1(formula),
            LiteralValue::Text(expected.into()),
            "{formula}"
        );
    }
}

// ---- Array text budget: tails, lifted lookups and stack copies (#679) ----

fn text_budget(bytes: Option<u64>) -> EvaluationBudgets {
    use crate::engine::ScratchResourceBudget;
    EvaluationBudgets {
        scratch: ScratchResourceBudget {
            materialized_array_text_bytes: bytes,
            ..ScratchResourceBudget::default()
        },
        ..EvaluationBudgets::default()
    }
}

/// A1 after one evaluation, with column B (rows 1..=`b_rows`) holding numbers.
/// `None` is the default array text budget (256 MiB).
fn eval_with_text_budget(bytes: Option<u64>, b_rows: u32, formula: &str) -> LiteralValue {
    let mut engine = engine_with(text_budget(bytes), formula);
    for row in 1..=b_rows {
        engine
            .set_cell_value("Sheet1", row, 2, LiteralValue::Number(f64::from(row)))
            .unwrap();
    }
    engine.evaluate_all().unwrap();
    engine
        .get_cell_value("Sheet1", 1, 1)
        .unwrap_or(LiteralValue::Empty)
}

/// A whole-column result keeps one value per uniform tail, charged once when
/// it is built. A consumer that copies the view into a dense array writes the
/// tail into every cell it stands for: that copy is held to the same budget.
/// Column B holds 10 numbers, so the text is in a tail of 1,048,566 cells
/// (100 MB), not in the 10-cell core.
#[test]
fn an_expanded_tail_is_charged_to_the_array_text_budget() {
    const BUDGET: u64 = 1 << 20;
    for formula in [
        // `CalcValue::into_literal`.
        "=ROWS(B:B&REPT(\"x\",100))",
        "=ROWS(IF(B:B=\"\",REPT(\"x\",100)))",
        "=ROWS(CHOOSE(1,B:B&REPT(\"x\",100)))",
        "=ROWS(INDEX(B:B&REPT(\"x\",100),0,1))",
        // A FILTER result keeps the matched tail compact; copying it expands it.
        "=ROWS(FILTER(B:B&REPT(\"x\",100),TRUE))",
        // Functions that copy the whole view.
        "=LET(x,B:B&REPT(\"x\",100),ROWS(x))",
        "=ROWS(SORT(B:B&REPT(\"x\",100)))",
        "=ROWS(UNIQUE(B:B&REPT(\"x\",100)))",
        "=ROWS(TOCOL(B:B&REPT(\"x\",100)))",
        // A window of it: 1,048,566 tail cells, then 19,990.
        "=ROWS(DROP(B:B&REPT(\"x\",100),1))",
        "=ROWS(TAKE(B:B&REPT(\"x\",100),20000))",
    ] {
        // A refused copy is `#NUM!`, and `ROWS` of an error is the error.
        let value = eval_with_text_budget(Some(BUDGET), 10, formula);
        assert!(
            is_error(&value, ExcelErrorKind::Num),
            "{formula}: {value:?}"
        );
    }
    // Under the default budget the same copies fit (100 MB).
    for (formula, rows) in [
        ("=ROWS(B:B&REPT(\"x\",100))", 1_048_576.0),
        ("=ROWS(SORT(B:B&REPT(\"x\",100)))", 1_048_576.0),
        ("=ROWS(DROP(B:B&REPT(\"x\",100),1))", 1_048_575.0),
    ] {
        assert_eq!(
            eval_with_text_budget(None, 10, formula),
            LiteralValue::Number(rows),
            "{formula} under the default budget"
        );
    }
}

/// Reading a compact view without copying it is not charged per cell, and a
/// window that stays inside the budget is copied as before.
#[test]
fn a_tail_that_is_read_or_copied_within_the_budget_is_unchanged() {
    const BUDGET: u64 = 1 << 20;
    for budget in [None, Some(BUDGET)] {
        for (formula, expected) in [
            // 10 x (digits + 100) + 1,048,566 x 100 bytes.
            ("=SUM(LEN(B:B&REPT(\"x\",100)))", 104_857_611.0),
            ("=COUNTA(B:B&REPT(\"x\",100))", 1_048_576.0),
            ("=SUM(B:B&REPT(\"x\",100))", 0.0),
            ("=ROWS(TAKE(B:B&REPT(\"x\",100),5000))", 5_000.0),
            ("=ROWS(TAKE(B:B&REPT(\"x\",100),10))", 10.0),
            // 10 x (digits + 100) + 4,990 x 100 bytes.
            ("=SUM(LEN(TAKE(B:B&REPT(\"x\",100),5000)))", 500_011.0),
        ] {
            assert_eq!(
                eval_with_text_budget(budget, 10, formula),
                LiteralValue::Number(expected),
                "{formula} with text budget {budget:?}"
            );
        }
    }
    // GROUPBY reads each key and keeps one copy per distinct key, which is
    // what it charges: the tail's text (10 MB here) is not counted per cell.
    let formula = "=LEN(ARRAYTOTEXT(GROUPBY(B1:B100000&REPT(\"x\",100),B1:B100000,\"SUM\")))";
    assert_eq!(
        eval_with_text_budget(None, 10, formula),
        LiteralValue::Number(1_059.0)
    );
    assert_eq!(
        eval_with_text_budget(Some(BUDGET), 10, formula),
        LiteralValue::Number(1_059.0)
    );
}

/// A lookup lifted over an array of lookup values repeats the text each
/// lookup returns: 1,000 x 2,000 bytes is over a 1 MiB budget.
#[test]
fn lifted_lookups_stop_at_the_array_text_budget() {
    const BUDGET: u64 = 1 << 20;
    for formula in [
        "=SUM(LEN(XLOOKUP(SEQUENCE(1000)^0,1,REPT(\"x\",2000))))",
        "=SUM(LEN(VLOOKUP(SEQUENCE(1000)^0,HSTACK(1,REPT(\"x\",2000)),2,FALSE)))",
        "=SUM(LEN(HLOOKUP(SEQUENCE(1000)^0,VSTACK(1,REPT(\"x\",2000)),2,FALSE)))",
        "=SUM(LEN(LOOKUP(SEQUENCE(1000)^0,1,REPT(\"x\",2000))))",
    ] {
        assert!(
            is_error(
                &eval_with_text_budget(Some(BUDGET), 0, formula),
                ExcelErrorKind::Num
            ),
            "{formula}"
        );
        assert_eq!(
            eval_with_text_budget(None, 0, formula),
            LiteralValue::Number(2_000_000.0),
            "{formula} under the default budget"
        );
    }
    // XMATCH returns numbers: nothing to charge.
    assert_eq!(
        eval_with_text_budget(Some(0), 0, "=SUM(XMATCH(SEQUENCE(1000)^0,1))"),
        LiteralValue::Number(1_000.0)
    );
    // The budget is inclusive: four lookups of "ab" are 8 bytes.
    let formula = "=SUM(LEN(XLOOKUP(SEQUENCE(4)^0,1,\"ab\")))";
    assert_eq!(
        eval_with_text_budget(Some(8), 0, formula),
        LiteralValue::Number(8.0)
    );
    assert!(is_error(
        &eval_with_text_budget(Some(7), 0, formula),
        ExcelErrorKind::Num
    ));
}

/// Stacking or choosing an in-budget array several times copies its text
/// each time: three copies of 500 kB are over a 1 MiB budget, two are not.
#[test]
fn stack_and_choose_copies_stop_at_the_array_text_budget() {
    const BUDGET: u64 = 1 << 20;
    let column = "IF(SEQUENCE(100),REPT(\"a\",5000))";
    let row = "IF(SEQUENCE(1,100),REPT(\"a\",5000))";
    for (over, within) in [
        (
            format!("=LET(x,{column},SUM(LEN(VSTACK(x,x,x))))"),
            format!("=LET(x,{column},SUM(LEN(VSTACK(x,x))))"),
        ),
        (
            format!("=LET(x,{column},SUM(LEN(HSTACK(x,x,x))))"),
            format!("=LET(x,{column},SUM(LEN(HSTACK(x,x))))"),
        ),
        (
            format!("=LET(x,{row},SUM(LEN(CHOOSEROWS(x,1,1,1))))"),
            format!("=LET(x,{row},SUM(LEN(CHOOSEROWS(x,1,1))))"),
        ),
        (
            format!("=LET(x,{column},SUM(LEN(CHOOSECOLS(x,1,1,1))))"),
            format!("=LET(x,{column},SUM(LEN(CHOOSECOLS(x,1,1))))"),
        ),
        // A scalar argument is a copy too.
        (
            "=SUM(LEN(VSTACK(REPT(\"a\",30000),REPT(\"a\",30000))))".to_string(),
            "=SUM(LEN(VSTACK(REPT(\"a\",30000),REPT(\"a\",3000))))".to_string(),
        ),
        (
            "=SUM(LEN(HSTACK(REPT(\"a\",30000),REPT(\"a\",30000))))".to_string(),
            "=SUM(LEN(HSTACK(REPT(\"a\",30000),REPT(\"a\",3000))))".to_string(),
        ),
    ] {
        let budget = if over.contains("REPT(\"a\",30000),REPT") {
            50_000
        } else {
            BUDGET
        };
        assert!(
            is_error(
                &eval_with_text_budget(Some(budget), 0, &over),
                ExcelErrorKind::Num
            ),
            "{over}"
        );
        let expected = eval_with_text_budget(None, 0, &within);
        assert!(
            matches!(expected, LiteralValue::Number(n) if n > 0.0),
            "{within}: {expected:?}"
        );
        assert_eq!(
            eval_with_text_budget(Some(budget), 0, &within),
            expected,
            "{within}"
        );
    }
}

/// FILTER copies every cell across `array_cols` into dense rows (and expands
/// a wide corner tail across `bottom_tail`), so it must charge those copies
/// against `materialized_array_text_bytes` while keeping compact vertical tails
/// charged once.
#[test]
fn filter_dense_text_copies_stop_at_the_array_text_budget() {
    const BUDGET: u64 = 1 << 20;
    // Active row with a wide right tail (16,384 cols x 1,000 bytes = 16.38 MB)
    // and multi-row range with a wide corner tail both exceed a 1 MiB budget.
    for (formula, expected_default) in [
        ("=SUM(LEN(FILTER(2:2&REPT(\"x\",1000),TRUE)))", 16_384_000.0),
        ("=SUM(LEN(FILTER(2:5&REPT(\"x\",1000),TRUE)))", 65_536_000.0),
    ] {
        assert!(
            is_error(
                &eval_with_text_budget(Some(BUDGET), 1, formula),
                ExcelErrorKind::Num
            ),
            "{formula}"
        );
        assert_eq!(
            eval_with_text_budget(None, 1, formula),
            LiteralValue::Number(expected_default),
            "{formula} under the default budget"
        );
    }
    // A compact single-column vertical tail stays compact under FILTER and is
    // not charged per tail row when consumed without a dense copy.
    assert_eq!(
        eval_with_text_budget(
            Some(BUDGET),
            10,
            "=SUM(LEN(FILTER(B:B&REPT(\"x\",100),TRUE)))"
        ),
        LiteralValue::Number(104_857_611.0)
    );
}

#[test]
fn textsplit_searches_each_delimiter_about_once_whatever_their_order() {
    // Draft 40: a delimiter that is not in the text was searched for to the
    // end of the text again for every part when it came before the one that
    // matches: 4,000 parts x 200 delimiters x the text. Searched once each,
    // the split is about 4,000 x 200 steps of choosing between them.
    for formula in [
        "=ROWS(TEXTSPLIT(REPT(\"a;\",4000),\",\",VSTACK(\";\",SEQUENCE(200)&\"z\")))",
        "=ROWS(TEXTSPLIT(REPT(\"a;\",4000),\",\",VSTACK(SEQUENCE(200)&\"z\",\";\")))",
        "=ROWS(TEXTSPLIT(REPT(\"a;\",4000),\",\",VSTACK(SEQUENCE(200)&\"Z\",\";\"),,1))",
        "=COLUMNS(TEXTSPLIT(REPT(\";a\",4000),HSTACK(SEQUENCE(1,200)&\"z\",\";\")))",
    ] {
        let mut engine = engine_with(work(2_000_000), formula);
        engine
            .evaluate_all()
            .unwrap_or_else(|error| panic!("{formula}: {error:?}"));
        let expected = if formula.starts_with("=COLUMNS") {
            4001.0
        } else {
            4000.0
        };
        assert_eq!(
            engine.get_cell_value("Sheet1", 1, 1),
            Some(LiteralValue::Number(expected)),
            "{formula}"
        );
    }
}

#[test]
fn textsplit_finds_a_long_delimiter_in_time_linear_in_the_text() {
    // Draft 40 (and draft 51): the byte search compared up to the whole
    // delimiter at every position, text x delimiter length per delimiter:
    // about 2,000 x 32,767 x 16,000 byte comparisons here.
    let formula =
        "=LEN(CONCAT(TEXTSPLIT(REPT(\"a\",32767),REPT(\"a\",16000)&\"b\"&SEQUENCE(2000))))";
    let mut engine = engine_with(deadline(Duration::from_secs(3)), formula);
    engine
        .evaluate_all()
        .unwrap_or_else(|error| panic!("{formula}: {error:?}"));
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(32767.0))
    );
}

#[test]
fn regexextract_refuses_a_search_it_could_not_finish_within_the_limits() {
    // #704 review: `size_limit` bounds the compiled program, not the search,
    // and a search cannot be interrupted once it starts. A 20-character
    // pattern over a long text ran one search for seconds in a release build
    // (minutes in a debug build) for one work unit, past a deadline. A search
    // is now charged `program bytes x text bytes` before it runs, so the
    // request stops before the search instead of after it.
    const FORMULAS: &[&str] = &[
        "=REGEXEXTRACT(REPT(\"a\",32767),\"(?:a{1,100}){1,100}b\")",
        "=REGEXEXTRACT(REPT(\"01\",16000),\"[01]*1[01]{5000}\")",
        // Mode 1 runs one search per match.
        "=REGEXEXTRACT(REPT(\"01\",16000),\"1[01]{12000}0\",1)",
        // Mode 2 resolves the groups of the match in a second pass.
        "=REGEXEXTRACT(REPT(\"a\",32767),\"((?:a{1,100}){1,100})b\",2)",
    ];
    let limit = Duration::from_secs(1);
    for formula in FORMULAS {
        for (budgets, reason) in [
            (deadline(limit), ResourceExhaustionReason::Deadline),
            (work(10), ResourceExhaustionReason::WorkUnits),
            (work(1_000_000), ResourceExhaustionReason::WorkUnits),
        ] {
            let mut engine = engine_with(budgets, formula);
            let started = Instant::now();
            let error = engine
                .evaluate_all()
                .expect_err("the search is refused before it runs");
            let elapsed = started.elapsed();
            assert_eq!(
                resource_reason(&error),
                Some(reason),
                "{formula}: {error:?}"
            );
            // Only the pattern is compiled; the search never starts.
            assert!(
                elapsed < limit,
                "{formula} under {reason:?} stopped after {elapsed:?}"
            );
        }
    }
}

#[test]
fn regexextract_runs_an_ordinary_search_under_a_deadline_and_a_work_budget() {
    let formula = "=REGEXEXTRACT(REPT(\"word \",1000)&\"order 42\",\"\\d+\")";
    for budgets in [deadline(Duration::from_secs(5)), work(1_000_000)] {
        let mut engine = engine_with(budgets, formula);
        engine
            .evaluate_all()
            .unwrap_or_else(|error| panic!("{formula}: {error:?}"));
        assert_eq!(
            engine.get_cell_value("Sheet1", 1, 1),
            Some(LiteralValue::Text("42".into()))
        );
    }
}

#[test]
fn regexextract_mode_1_charges_overlapping_empty_match_searches() {
    // Mode 1 with `a.*b|` triggers repeated empty-match advances across `a`s.
    // Every internal `find` call must be charged against the work budget.
    let formula = "=REGEXEXTRACT(REPT(\"a\",2000),\"a.*b|\",1)";
    let mut engine = engine_with(work(100_000), formula);
    let error = engine
        .evaluate_all()
        .expect_err("repeated overlapping-empty searches must exhaust the work budget");
    assert_eq!(
        resource_reason(&error),
        Some(ResourceExhaustionReason::WorkUnits),
        "{formula}: {error:?}"
    );
}

#[test]
fn every_lambda_call_is_a_stop_check() {
    // #681: the helpers polled every 4,096 cells, so a small array of
    // expensive calls was never polled. One work unit is charged per call:
    // a 100-call MAP cannot finish on a budget of 10.
    for formula in [
        "=SUM(MAP(SEQUENCE(100),LAMBDA(x,x+1)))",
        "=SUM(BYROW(SEQUENCE(100),LAMBDA(r,SUM(r))))",
        "=SUM(BYCOL(SEQUENCE(1,100),LAMBDA(c,SUM(c))))",
        "=REDUCE(0,SEQUENCE(100),LAMBDA(a,x,a+x))",
        "=SUM(SCAN(0,SEQUENCE(100),LAMBDA(a,x,a+x)))",
        "=SUM(MAKEARRAY(10,10,LAMBDA(r,c,r*c)))",
        "=LET(f,LAMBDA(x,x+1),f(f(f(f(f(f(f(f(f(f(f(f(1)))))))))))))",
    ] {
        let mut engine = engine_with(work(10), formula);
        let error = engine
            .evaluate_all()
            .expect_err("a request over its work budget fails");
        assert_eq!(
            resource_reason(&error),
            Some(ResourceExhaustionReason::WorkUnits),
            "{formula}: {error:?}"
        );
        // Unbudgeted, the same formula evaluates.
        assert!(
            matches!(eval_a1(formula), LiteralValue::Number(_)),
            "{formula}"
        );
    }
}

/// `text` with its data-table calls named as the XLSX loader names them.
fn loader_ast(text: &str) -> formualizer_parse::ASTNode {
    use formualizer_parse::parser::ASTNodeType;
    fn rename(node: &mut formualizer_parse::ASTNode) {
        match &mut node.node_type {
            ASTNodeType::Function { name, args } => {
                if name == "_FZ_XLSX_DATA_TABLE" {
                    *name = crate::engine::arena::ast::XLSX_DATA_TABLE_NODE_NAME.to_owned();
                }
                args.iter_mut().for_each(rename);
            }
            ASTNodeType::BinaryOp { left, right, .. } => {
                rename(left);
                rename(right);
            }
            _ => {}
        }
    }
    let mut ast = parse(text).unwrap();
    rename(&mut ast);
    ast
}

#[test]
fn per_call_work_is_counted_the_same_with_or_without_a_work_budget() {
    // Without a work budget the per-call charges are batched; what is left
    // of a batch is charged when the interpreter or the lift is done, so the
    // request's work count matches the per-call count.
    for (formula, calls) in [
        ("=SUM(MAP(SEQUENCE(100),LAMBDA(x,x+1)))", 100),
        ("=SUM(SCAN(0,SEQUENCE(100),LAMBDA(a,x,a+x)))", 100),
        (
            "=SUM(MAP(SEQUENCE(10),LAMBDA(x,SUM(MAP(SEQUENCE(10),LAMBDA(y,x*y))))))",
            110,
        ),
        (
            "=LET(f,LAMBDA(x,x+1),f(f(f(f(f(f(f(f(f(f(f(f(1)))))))))))))",
            12,
        ),
        ("=SUM(LEN(SEQUENCE(100)))", 100),
    ] {
        let work_charged = |budgets: EvaluationBudgets| {
            let mut engine = engine_with(budgets, formula);
            engine.evaluate_all().unwrap();
            engine
                .last_evaluation_resource_request_stats()
                .unwrap()
                .ledger
                .work_charged
        };
        let batched = work_charged(deadline(Duration::from_secs(600)));
        let per_call = work_charged(EvaluationBudgets {
            deadline: DeadlineResourceBudget {
                max_elapsed: Some(Duration::from_secs(600)),
            },
            ..work(u64::MAX / 2)
        });
        assert_eq!(batched, per_call, "{formula}");
        assert!(batched >= calls, "{formula}: {batched}");
    }
}

#[test]
fn cancellation_stops_between_calls_while_a_deadline_is_armed() {
    // With a deadline set, the per-call work charge is batched but the
    // caller's cancel flag is still read before every call.
    for formula in [
        "=SUM(MAP(SEQUENCE(400),LAMBDA(x,CRITBINOM(1E9,0.5,0.5))))",
        "=SUM(CRITBINOM(1E9,0.5,SEQUENCE(400)/1000))",
    ] {
        let mut engine = engine_with(deadline(Duration::from_secs(600)), formula);
        let token = CancelToken::new();
        let remote = token.clone();
        let canceller = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            remote.cancel();
        });
        let started = Instant::now();
        let error = engine
            .evaluate_all_cancellable(token)
            .expect_err("a cancelled request fails");
        let elapsed = started.elapsed();
        canceller.join().unwrap();
        assert_eq!(
            error.kind,
            ExcelErrorKind::Cancelled,
            "{formula}: {error:?}"
        );
        assert!(
            elapsed < PROMPT,
            "{formula} ran {elapsed:?} after cancellation"
        );
    }
}

#[test]
fn the_data_table_function_is_a_name_error_until_a_loader_enables_it() {
    // #684: the name was matched in the interpreter for any formula.
    for formula in [
        "=_FZ_XLSX_DATA_TABLE(B1,C1,D1)",
        "=_FZ_XLSX_DATA_TABLE(B1,C1,D1)+_FZ_XLSX_DATA_TABLE(B1,C1,D1)",
        "=SUM(_FZ_XLSX_DATA_TABLE(B1,C1,D1,C2,D2))",
    ] {
        let value = eval_a1(formula);
        assert!(
            is_error(&value, ExcelErrorKind::Name),
            "{formula}: {value:?}"
        );
    }

    // Enabled, a table whose header is its own cell is circular at once: two
    // calls used to start 2^32 trials before the depth limit ended them.
    // Only calls the loader built evaluate, so build them as it does.
    let mut engine = engine_with(deadline(Duration::from_secs(60)), "=B1+1");
    engine.enable_what_if_tables();
    engine
        .set_cell_formula(
            "Sheet1",
            1,
            2,
            loader_ast("=_FZ_XLSX_DATA_TABLE(A1,C1,D1)+_FZ_XLSX_DATA_TABLE(A1,C1,D1)"),
        )
        .unwrap();
    let started = Instant::now();
    engine.evaluate_all().unwrap();
    assert!(started.elapsed() < PROMPT, "ran {:?}", started.elapsed());
    for (row, col) in [(1, 1), (1, 2)] {
        let value = engine.get_cell_value("Sheet1", row, col);
        assert!(
            matches!(&value, Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Circ),
            "{value:?}"
        );
    }

    // A table that reads another cell still evaluates: B1 is `2*D1` with D1
    // taking C1's value.
    let mut engine = Engine::new(TestWorkbook::default(), EvalConfig::default());
    engine
        .set_cell_formula("Sheet1", 1, 1, loader_ast("=_FZ_XLSX_DATA_TABLE(B1,C1,D1)"))
        .unwrap();
    engine.enable_what_if_tables();
    engine
        .set_cell_formula("Sheet1", 1, 2, parse("=2*D1").unwrap())
        .unwrap();
    engine
        .set_cell_value("Sheet1", 1, 3, LiteralValue::Number(21.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 1, 4, LiteralValue::Number(1.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(42.0))
    );
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 2),
        Some(LiteralValue::Number(2.0))
    );
}

/// 60,000 distinct formulas with their graph built: planning the first
/// evaluation takes seconds in a debug build.
const PLANNED_ROWS: u32 = 60_000;

fn planned_operands(row: u32) -> (u32, u32, u32) {
    (
        (row * 7) % PLANNED_ROWS + 1,
        (row * 13) % PLANNED_ROWS + 1,
        row % 23 + 1,
    )
}

fn planned_engine() -> Engine<TestWorkbook> {
    let config = EvalConfig {
        defer_graph_building: true,
        ..EvalConfig::default()
    };
    let mut engine = Engine::new(TestWorkbook::default(), config);
    for row in 1..=PLANNED_ROWS {
        engine
            .set_cell_value("Sheet1", row, 2, LiteralValue::Number(row as f64))
            .unwrap();
        let (b, c, k) = planned_operands(row);
        engine.stage_formula_text("Sheet1", row, 1, format!("=B{b}+B{c}*{k}"));
    }
    engine.build_graph_all().unwrap();
    engine
}

fn assert_planned_values(engine: &Engine<TestWorkbook>) {
    for row in (1..=PLANNED_ROWS).step_by(997).chain([PLANNED_ROWS]) {
        let (b, c, k) = planned_operands(row);
        assert_eq!(
            engine.get_cell_value("Sheet1", row, 1),
            Some(LiteralValue::Number((b + c * k) as f64)),
            "A{row}"
        );
    }
}

/// Far below the unchecked planning time of [`planned_engine`] (about 5 s
/// in a debug build), far above a 300 ms stop plus its unwinding.
const PLANNING_STOP: Duration = Duration::from_millis(2500);

#[test]
fn a_deadline_stops_authority_planning_part_way() {
    // The planner refined every owner and built the whole topology before
    // anything checked the deadline again.
    let mut engine = planned_engine();
    engine.set_evaluation_budgets_for_test(deadline(Duration::from_millis(300)));
    let started = Instant::now();
    let error = engine.evaluate_all().expect_err("deadline");
    let elapsed = started.elapsed();
    assert_eq!(
        resource_reason(&error),
        Some(ResourceExhaustionReason::Deadline),
        "{error:?}"
    );
    assert!(
        elapsed < PLANNING_STOP,
        "ran {elapsed:?} past a 300 ms deadline"
    );
    engine.set_evaluation_budgets_for_test(EvaluationBudgets::default());
    engine.evaluate_all().unwrap();
    assert_planned_values(&engine);
}

#[test]
fn a_cancel_token_stops_authority_planning_part_way() {
    let mut engine = planned_engine();
    let token = CancelToken::new();
    let remote = token.clone();
    let canceller = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        remote.cancel();
    });
    let started = Instant::now();
    let error = engine
        .evaluate_all_cancellable(token)
        .expect_err("cancelled");
    let elapsed = started.elapsed();
    canceller.join().unwrap();
    assert_eq!(error.kind, ExcelErrorKind::Cancelled, "{error:?}");
    assert!(
        elapsed < PLANNING_STOP,
        "ran {elapsed:?} after cancellation"
    );
    engine.evaluate_all().unwrap();
    assert_planned_values(&engine);
}

#[test]
fn a_deadline_stops_a_graph_build_while_it_parses_and_restores_the_staged_formulas() {
    // #682: parsing 100,000 staged formulas takes far longer than 20 ms, and
    // nothing checked the deadline until the whole graph was built.
    const FORMULAS: u32 = 100_000;
    let mut config =
        EvalConfig::default().with_evaluation_budgets(deadline(Duration::from_millis(20)));
    config.defer_graph_building = true;
    let mut engine = Engine::new(TestWorkbook::default(), config);
    let _ = engine.add_sheet("Sheet1");
    for row in 0..FORMULAS {
        // Distinct texts: none is answered from the parse cache.
        engine.stage_formula_text(
            "Sheet1",
            row + 1,
            1,
            format!(
                "=B{}+C{}*{}+D{}",
                row + 1,
                row % 977 + 1,
                row + 2,
                row % 13 + 1
            ),
        );
    }
    let before = engine.baseline_stats();
    let error = engine.evaluate_all().expect_err("deadline");
    assert_eq!(
        resource_reason(&error),
        Some(ResourceExhaustionReason::Deadline),
        "{error:?}"
    );
    // The build stopped: every formula is still staged and nothing was added.
    assert_eq!(engine.staged_formula_count(), FORMULAS as usize);
    let after = engine.baseline_stats();
    assert_eq!(after.graph_vertex_count, before.graph_vertex_count);
    assert_eq!(after.graph_edge_count, before.graph_edge_count);
}

#[test]
fn a_cancel_token_stops_a_graph_build_while_it_parses_and_restores_the_staged_formulas() {
    // Parsing checked the deadline but not the request's cancel token: a
    // cancelled request parsed and built the whole graph before it stopped.
    const FORMULAS: u32 = 100_000;
    let config = EvalConfig {
        defer_graph_building: true,
        ..EvalConfig::default()
    };
    let mut engine = Engine::new(TestWorkbook::default(), config);
    let _ = engine.add_sheet("Sheet1");
    for row in 0..FORMULAS {
        engine.stage_formula_text(
            "Sheet1",
            row + 1,
            1,
            format!(
                "=B{}+C{}*{}+D{}",
                row + 1,
                row % 977 + 1,
                row + 2,
                row % 13 + 1
            ),
        );
    }
    let before = engine.baseline_stats();
    let token = CancelToken::new();
    let remote = token.clone();
    let canceller = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(20));
        remote.cancel();
    });
    let error = engine
        .evaluate_all_cancellable(token)
        .expect_err("cancelled");
    canceller.join().unwrap();
    assert_eq!(error.kind, ExcelErrorKind::Cancelled, "{error:?}");
    // The build stopped: every formula is still staged and nothing was added.
    assert_eq!(engine.staged_formula_count(), FORMULAS as usize);
    let after = engine.baseline_stats();
    assert_eq!(after.graph_vertex_count, before.graph_vertex_count);
    assert_eq!(after.graph_edge_count, before.graph_edge_count);
    engine.evaluate_all().unwrap();
    assert_eq!(engine.staged_formula_count(), 0);
}

#[test]
fn a_deadline_stops_between_expensive_calls_whatever_the_array_size() {
    // #681, and the same for a scalar function lifted over an array: each
    // CRITBINOM call here takes a noticeable fraction of a second, and 400
    // of them were not interrupted because 400 is fewer than 4,096.
    for formula in [
        "=SUM(MAP(SEQUENCE(400),LAMBDA(x,CRITBINOM(1E9,0.5,0.5))))",
        "=SUM(BYROW(SEQUENCE(400),LAMBDA(r,CRITBINOM(1E9,0.5,0.5))))",
        "=REDUCE(0,SEQUENCE(400),LAMBDA(a,x,a+CRITBINOM(1E9,0.5,0.5)))",
        "=SUM(CRITBINOM(1E9,0.5,SEQUENCE(400)/1000))",
        "=IFERROR(SUM(CRITBINOM(1E9,0.5,SEQUENCE(400)/1000)),0)",
    ] {
        let mut engine = engine_with(deadline(Duration::from_millis(150)), formula);
        let started = Instant::now();
        let error = engine
            .evaluate_all()
            .expect_err("a request past its deadline fails");
        let elapsed = started.elapsed();
        assert_eq!(
            resource_reason(&error),
            Some(ResourceExhaustionReason::Deadline),
            "{formula}: {error:?}"
        );
        assert!(
            elapsed < PROMPT,
            "{formula} ran {elapsed:?} past a 150 ms deadline"
        );
    }
    // Lifting is unchanged when nothing stops it.
    assert_eq!(
        eval_a1("=SUM(ABS(SEQUENCE(100)-50))"),
        LiteralValue::Number(2500.0)
    );
    assert_eq!(
        eval_a1("=SUM(LEN(REPT(\"a\",SEQUENCE(10))))"),
        LiteralValue::Number(55.0)
    );
}

// A graph build stopped at its deadline keeps its progress (follow-up to
// #682). The stop restores every staged formula and leaves the graph
// untouched, but keeps what it parsed; the next request of the same staged
// formulas resumes there, so a caller that retries with the same deadline
// finishes the build instead of repeating its first part.

/// Staged formulas that take seconds to parse in a debug build and
/// milliseconds to plan and evaluate: each carries an untaken `IF` branch
/// of 40 terms.
const SLOW_ROWS: u32 = 10_000;

fn slow_staged_engine(budgets: EvaluationBudgets) -> Engine<TestWorkbook> {
    let config = EvalConfig {
        defer_graph_building: true,
        ..EvalConfig::default()
    }
    .with_evaluation_budgets(budgets);
    let mut engine = Engine::new(TestWorkbook::default(), config);
    let untaken = vec!["1"; 40].join("+");
    for row in 1..=SLOW_ROWS {
        engine
            .set_cell_value("Sheet1", row, 2, LiteralValue::Number(row as f64))
            .unwrap();
        let (b, k) = slow_operands(row);
        engine.stage_formula_text("Sheet1", row, 1, format!("=IF(TRUE,B{b}*{k},{untaken})"));
    }
    engine
}

fn slow_operands(row: u32) -> (u32, u32) {
    ((row * 7) % SLOW_ROWS + 1, row % 23 + 1)
}

fn assert_slow_values(engine: &Engine<TestWorkbook>) {
    for row in 1..=SLOW_ROWS {
        let (b, k) = slow_operands(row);
        assert_eq!(
            engine.get_cell_value("Sheet1", row, 1),
            Some(LiteralValue::Number((b * k) as f64)),
            "A{row}"
        );
    }
}

/// Requests that stop while preparing, at most: each one parses at least
/// one check interval (1,024 formulas) past its first check.
const MAX_PREPARING_STOPS: usize = (SLOW_ROWS as usize).div_ceil(1024);

/// Drives `request` until it succeeds. Every failure must be a deadline
/// stop that returned promptly, and at most [`MAX_PREPARING_STOPS`] of them
/// may leave formulas staged.
fn retry_until_built(
    engine: &mut Engine<TestWorkbook>,
    mut request: impl FnMut(&mut Engine<TestWorkbook>) -> Result<bool, ExcelError>,
) -> usize {
    let mut preparing_stops = 0;
    for _ in 0..MAX_PREPARING_STOPS + 20 {
        let started = Instant::now();
        let result = request(engine);
        let elapsed = started.elapsed();
        match result {
            Ok(true) => return preparing_stops,
            Ok(false) => {}
            Err(error) => {
                assert_eq!(
                    resource_reason(&error),
                    Some(ResourceExhaustionReason::Deadline),
                    "{error:?}"
                );
                assert!(elapsed < PROMPT, "ran {elapsed:?}");
            }
        }
        if engine.staged_formula_count() > 0 {
            assert_eq!(engine.graph.formula_vertex_count(), 0);
            preparing_stops += 1;
            assert!(
                preparing_stops <= MAX_PREPARING_STOPS,
                "{preparing_stops} requests stopped while preparing, \
                 {} formulas still staged",
                engine.staged_formula_count()
            );
        }
    }
    panic!("not complete after {} requests", MAX_PREPARING_STOPS + 20);
}

#[test]
fn repeated_requests_with_a_deadline_shorter_than_the_build_complete_it() {
    let mut engine = slow_staged_engine(deadline(Duration::from_secs(1)));
    let preparing_stops =
        retry_until_built(&mut engine, |engine| engine.evaluate_all().map(|_| true));
    // The deadline is shorter than the build: several requests stopped
    // while preparing, and the requests that followed continued from them.
    assert!(preparing_stops >= 2, "{preparing_stops}");
    assert_eq!(engine.staged_formula_count(), 0);
    assert_eq!(engine.kept_staged_preparation(), None);
    assert_slow_values(&engine);
}

#[test]
fn resumable_steps_with_a_deadline_shorter_than_the_build_complete_it() {
    use crate::engine::{EvaluationProgress, EvaluationStop};
    let mut engine = slow_staged_engine(deadline(Duration::from_secs(1)));
    let preparing_stops = retry_until_built(&mut engine, |engine| {
        engine
            .evaluate_all_until(EvaluationStop::after(Duration::from_millis(30)))
            .map(|progress| matches!(progress, EvaluationProgress::Complete(_)))
    });
    assert!(preparing_stops >= 2, "{preparing_stops}");
    assert_slow_values(&engine);
}

#[test]
fn explicit_recalc_jobs_with_a_deadline_shorter_than_the_build_complete_it() {
    use crate::engine::{EvaluationStop, RecalcJobOptions, StepPhase};
    let mut engine = slow_staged_engine(deadline(Duration::from_secs(1)));
    let preparing_stops = retry_until_built(&mut engine, |engine| {
        // A hard stop ends the job; the caller starts the next one.
        if !engine.has_active_recalc_job() {
            engine.begin_recalc(RecalcJobOptions::default()).unwrap();
        }
        match engine.step_recalc(EvaluationStop::after(Duration::from_millis(30))) {
            Ok(report) => Ok(report.phase == StepPhase::Finished),
            Err(crate::engine::RecalcJobError::Evaluation(error)) => Err(error),
            Err(other) => panic!("{other:?}"),
        }
    });
    assert!(preparing_stops >= 2, "{preparing_stops}");
    assert_slow_values(&engine);
}

/// Distinct formulas (no two are relative copies, so none share a family):
/// each reads one cell of column B and one of column C.
const STAGED_ROWS: u32 = 20_000;

fn staged_operands(row: u32) -> (u32, u32, u32) {
    (
        (row * 7) % STAGED_ROWS + 1,
        (row * 13) % STAGED_ROWS + 1,
        row % 23 + 1,
    )
}

fn staged_engine(budgets: EvaluationBudgets) -> Engine<TestWorkbook> {
    let config = EvalConfig {
        defer_graph_building: true,
        ..EvalConfig::default()
    }
    .with_evaluation_budgets(budgets);
    let mut engine = Engine::new(TestWorkbook::default(), config);
    for row in 1..=STAGED_ROWS {
        engine
            .set_cell_value("Sheet1", row, 2, LiteralValue::Number(row as f64))
            .unwrap();
        engine
            .set_cell_value("Sheet1", row, 3, LiteralValue::Number(2.0 * row as f64))
            .unwrap();
        let (b, c, k) = staged_operands(row);
        engine.stage_formula_text("Sheet1", row, 1, format!("=B{b}+C{c}*{k}"));
    }
    engine
}

/// Two engines over [`staged_engine`] with `setup` applied, each with 45
/// malformed formulas: the first after a 50 ms request that stopped while
/// preparing and kept what it prepared, the second never stopped.
fn stopped_and_unstopped(
    setup: impl Fn(&mut Engine<TestWorkbook>),
) -> (Engine<TestWorkbook>, Engine<TestWorkbook>) {
    let engines = [
        deadline(Duration::from_millis(50)),
        EvaluationBudgets::default(),
    ]
    .map(|budgets| {
        let mut engine = staged_engine(budgets);
        engine.config.formula_parse_policy = crate::engine::FormulaParsePolicy::CoerceToError;
        for row in (1..=STAGED_ROWS).step_by(450) {
            engine.stage_formula_text("Sheet1", row, 1, format!("=SUM(B{row}"));
        }
        setup(&mut engine);
        engine
    });
    let [mut stopped, unstopped] = engines;
    stopped
        .evaluate_all()
        .expect_err("a request past its deadline fails");
    assert_eq!(stopped.staged_formula_count(), STAGED_ROWS as usize);
    assert_eq!(stopped.graph.formula_vertex_count(), 0);
    let kept = stopped.kept_staged_preparation().expect("kept");
    assert!(kept < STAGED_ROWS as usize, "{kept}");
    stopped.set_evaluation_budgets_for_test(EvaluationBudgets::default());
    (stopped, unstopped)
}

fn assert_same_column_a(left: &Engine<TestWorkbook>, right: &Engine<TestWorkbook>) {
    for row in 1..=STAGED_ROWS {
        assert_eq!(
            left.get_cell_value("Sheet1", row, 1),
            right.get_cell_value("Sheet1", row, 1),
            "A{row}"
        );
    }
}

#[test]
fn a_resumed_graph_build_matches_one_that_never_stopped() {
    let (mut resumed, mut built) = stopped_and_unstopped(|_| {});
    resumed.evaluate_all().unwrap();
    built.evaluate_all().unwrap();
    assert_eq!(resumed.kept_staged_preparation(), None);
    // Each parse diagnostic once, in order, including those of the formulas
    // the stopped request prepared.
    assert_eq!(built.formula_parse_diagnostics().len(), 45);
    assert_eq!(
        resumed.formula_parse_diagnostics(),
        built.formula_parse_diagnostics()
    );
    assert_same_column_a(&resumed, &built);
    for engine in [&mut resumed, &mut built] {
        engine
            .set_cell_value("Sheet1", 7, 2, LiteralValue::Number(-3.0))
            .unwrap();
        engine.evaluate_all().unwrap();
    }
    assert_same_column_a(&resumed, &built);
}

#[test]
fn a_kept_graph_build_preparation_is_dropped_when_a_staged_formula_changes() {
    let (mut resumed, mut built) = stopped_and_unstopped(|_| {});
    // Row 5 was prepared by the stopped request.
    for engine in [&mut resumed, &mut built] {
        engine.stage_formula_text("Sheet1", 5, 1, "=B1*1000".to_string());
    }
    assert_eq!(resumed.kept_staged_preparation(), None);
    resumed.evaluate_all().unwrap();
    built.evaluate_all().unwrap();
    assert_eq!(
        resumed.get_cell_value("Sheet1", 5, 1),
        Some(LiteralValue::Number(1000.0))
    );
    assert_same_column_a(&resumed, &built);
}

#[test]
fn a_graph_build_resumed_after_sheets_change_matches_one_that_never_stopped() {
    // Row 3, prepared by the stopped request, reads a sheet that is renamed
    // after the stop, and row 4 one that is added after it.
    let (mut resumed, mut built) = stopped_and_unstopped(|engine| {
        engine.add_sheet("Old").unwrap();
        engine
            .set_cell_value("Old", 1, 1, LiteralValue::Number(7.0))
            .unwrap();
        engine.stage_formula_text("Sheet1", 3, 1, "=Old!A1".to_string());
        engine.stage_formula_text("Sheet1", 4, 1, "=Late!A1".to_string());
    });
    assert!(resumed.kept_staged_preparation().is_some());
    for engine in [&mut resumed, &mut built] {
        let old = engine.graph.sheet_id("Old").unwrap();
        engine.rename_sheet(old, "Renamed").unwrap();
        engine.add_sheet("Late").unwrap();
        engine
            .set_cell_value("Late", 1, 1, LiteralValue::Number(9.0))
            .unwrap();
    }
    resumed.evaluate_all().unwrap();
    built.evaluate_all().unwrap();
    assert_same_column_a(&resumed, &built);
}

#[test]
fn evaluate_cell_after_a_stopped_graph_build_then_evaluate_all_are_correct() {
    let (mut resumed, mut built) = stopped_and_unstopped(|_| {});
    let (b, c, k) = staged_operands(5);
    assert_eq!(
        resumed.evaluate_cell("Sheet1", 5, 1).unwrap(),
        Some(LiteralValue::Number(b as f64 + 2.0 * c as f64 * k as f64))
    );
    resumed.evaluate_all().unwrap();
    built.evaluate_all().unwrap();
    assert_same_column_a(&resumed, &built);
}

#[test]
fn a_kept_graph_build_preparation_is_not_used_after_its_parse_policy_changes() {
    use crate::engine::FormulaParsePolicy;
    // Row 2, prepared by the stopped request as an error value, is a parse
    // error once the policy is strict, as in a build that never stopped.
    let mut engine = staged_engine(deadline(Duration::from_millis(50)));
    engine.config.formula_parse_policy = FormulaParsePolicy::CoerceToError;
    engine.stage_formula_text("Sheet1", 2, 1, "=SUM(B2".to_string());
    engine
        .evaluate_all()
        .expect_err("a request past its deadline fails");
    assert!(engine.kept_staged_preparation().is_some());
    engine.set_evaluation_budgets_for_test(EvaluationBudgets::default());
    engine.config.formula_parse_policy = FormulaParsePolicy::Strict;
    let error = engine.evaluate_all().expect_err("strict parsing");
    assert!(error.to_string().contains("Sheet1!A2"), "{error:?}");
    assert_eq!(engine.staged_formula_count(), STAGED_ROWS as usize);
    assert_eq!(engine.graph.formula_vertex_count(), 0);
}

#[test]
fn cancelled_requests_keep_their_graph_build_progress() {
    // A request cancelled while it parses keeps what it parsed, as a
    // deadline stop does: retries cancelled at the same point complete.
    let mut engine = slow_staged_engine(EvaluationBudgets::default());
    let mut preparing_stops = 0;
    for _ in 0..MAX_PREPARING_STOPS + 20 {
        let token = CancelToken::new();
        let remote = token.clone();
        let canceller = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(1));
            remote.cancel();
        });
        let started = Instant::now();
        let result = engine.evaluate_all_cancellable(token);
        let elapsed = started.elapsed();
        canceller.join().unwrap();
        match result {
            Ok(_) => break,
            Err(error) => {
                assert_eq!(error.kind, ExcelErrorKind::Cancelled, "{error:?}");
                assert!(elapsed < PROMPT, "ran {elapsed:?}");
            }
        }
        if engine.staged_formula_count() > 0 {
            assert_eq!(engine.graph.formula_vertex_count(), 0);
            preparing_stops += 1;
            assert!(
                preparing_stops <= MAX_PREPARING_STOPS,
                "{preparing_stops} requests stopped while preparing"
            );
        }
    }
    assert!(preparing_stops >= 2, "{preparing_stops}");
    assert_eq!(engine.staged_formula_count(), 0);
    assert_slow_values(&engine);
}

#[test]
fn delimiter_search_charges_scans_in_both_modes() {
    for mode in [0, 1] {
        // The input arrays fit. Each of 1,000 numeric delimiters must scan
        // all 32,767 bytes before we can decide that none matches.
        let formula = format!(r#"=TEXTBEFORE(REPT("a",32767),SEQUENCE(1000),1,{mode},0,"miss")"#);
        let mut engine = engine_with(work(100_000), &formula);
        let error = engine
            .evaluate_all()
            .expect_err("search exceeded work budget");
        assert_eq!(
            resource_reason(&error),
            Some(ResourceExhaustionReason::WorkUnits)
        );
        assert_eq!(eval_a1(&formula), LiteralValue::Text("miss".into()));
    }
}

#[test]
fn delimiter_search_observes_deadlines_and_cancellation() {
    for mode in [0, 1] {
        // Many short matches force the next-match cache to advance on
        // each step. The arrays are cheap enough to reach the scan itself.
        let formula = format!(r#"=TEXTAFTER(REPT("xa",16383),IF(SEQUENCE(20000),"a"),-1,{mode})"#);
        let mut engine = engine_with(deadline(Duration::from_millis(150)), &formula);
        let started = Instant::now();
        let error = engine.evaluate_all().expect_err("deadline");
        assert_eq!(
            resource_reason(&error),
            Some(ResourceExhaustionReason::Deadline)
        );
        assert!(started.elapsed() < PROMPT, "{formula}");

        let mut engine = engine_with(EvaluationBudgets::default(), &formula);
        let token = CancelToken::new();
        let remote = token.clone();
        let canceller = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            remote.cancel();
        });
        let started = Instant::now();
        let error = engine
            .evaluate_all_cancellable(token)
            .expect_err("cancelled");
        canceller.join().unwrap();
        assert_eq!(error.kind, ExcelErrorKind::Cancelled, "{formula}");
        assert!(started.elapsed() < PROMPT, "{formula}");
    }
}

#[test]
fn delimiter_lists_respect_materialization_limits() {
    for (formula, expected) in [
        (r#"=TEXTBEFORE("a1",C1:C10)"#, "a"),
        (r#"=TEXTSPLIT("a1",C1:C10)"#, "a"),
        (r#"=TEXTJOIN(C1:C10,TRUE,"a","b")"#, "a1b"),
    ] {
        // The ten numeric cells use eleven bytes when converted to delimiters.
        let run = |bytes| {
            let mut engine = engine_with(text_budget(Some(bytes)), formula);
            for row in 1..=10 {
                engine
                    .set_cell_value("Sheet1", row, 3, LiteralValue::Number(f64::from(row)))
                    .unwrap();
            }
            engine.evaluate_all().unwrap();
            engine.get_cell_value("Sheet1", 1, 1).unwrap()
        };
        assert!(is_error(&run(9), ExcelErrorKind::Num), "{formula}");
        assert_eq!(run(11), LiteralValue::Text(expected.into()), "{formula}");
    }
    // This shape overflows usize on wasm32. Reject it before iterating.
    let formula = r#"=TEXTJOIN(B1:XFD1048576,TRUE,"a","b")"#;
    assert!(is_error(&eval_a1(formula), ExcelErrorKind::Num));
}

#[test]
fn unique_key_work_budget() {
    for formula in ["=UNIQUE(B1:B2)", "=UNIQUE(B1:C1,TRUE)"] {
        let mut engine = engine_with(work(10), formula);
        engine
            .set_cell_value("Sheet1", 1, 2, LiteralValue::Text("Σ".repeat(8192)))
            .unwrap();
        let error = engine.evaluate_all().expect_err("work budget on text keys");
        assert_eq!(
            resource_reason(&error),
            Some(ResourceExhaustionReason::WorkUnits)
        );
    }
}

#[test]
fn unique_key_text_budget() {
    for (formula, row, col) in [("=UNIQUE(B1:B2)", 2, 2), ("=UNIQUE(B1:C1,TRUE)", 1, 3)] {
        // A dotted capital I folds to i plus a combining dot (2 bytes to 3).
        // Repeated keys only count once against the retained text budget.
        for (first, second, fits) in [
            ("İ".repeat(8), String::new(), false),
            ("a".repeat(10), "b".repeat(10), false),
            ("a".repeat(10), "A".repeat(10), true),
        ] {
            let mut engine = engine_with(text_budget(Some(16)), formula);
            engine
                .set_cell_value("Sheet1", 1, 2, LiteralValue::Text(first.clone()))
                .unwrap();
            engine
                .set_cell_value("Sheet1", row, col, LiteralValue::Text(second))
                .unwrap();
            engine.evaluate_all().unwrap();
            let value = engine.get_cell_value("Sheet1", 1, 1).unwrap();
            if fits {
                assert_eq!(value, LiteralValue::Text(first));
            } else {
                assert!(
                    is_error(&value, ExcelErrorKind::Num),
                    "{formula}: {value:?}"
                );
            }
        }
    }
}

#[test]
fn regexextract_token_only_bounds_individual_searches() {
    let mut engine = engine_with(
        EvaluationBudgets::default(),
        r#"=REGEXEXTRACT(REPT("a",32767),"(?:a{1,100}){1,100}b")"#,
    );
    let token = CancelToken::new();
    let started = Instant::now();
    let error = engine
        .evaluate_all_cancellable(token.clone())
        .expect_err("oversized search must be refused before it starts");
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(
        resource_reason(&error),
        Some(ResourceExhaustionReason::WorkUnits)
    );
    assert!(!token.is_cancelled());
    assert!(engine.get_cell_value("Sheet1", 1, 1).is_none());

    for (formula, expected) in [
        (
            r#"=REGEXEXTRACT("date ٢٠٢٦-١٢-١٣","\d{4}-\d{2}-\d{2}")"#,
            "٢٠٢٦-١٢-١٣",
        ),
        (r#"=REGEXEXTRACT("東京 café","\w{1,20}")"#, "東京"),
        (
            r#"=REGEXEXTRACT(REPT("word ",1000)&"order 42","\d+")"#,
            "42",
        ),
    ] {
        engine
            .set_cell_formula("Sheet1", 1, 1, parse(formula).unwrap())
            .unwrap();
        engine.evaluate_all_cancellable(token.clone()).unwrap();
        assert_eq!(
            engine.get_cell_value("Sheet1", 1, 1),
            Some(LiteralValue::Text(expected.into()))
        );
    }
}

#[test]
fn regexextract_caller_step_bound_is_independent_of_explicit_limits() {
    for work in [None, Some(100_000_000)] {
        for elapsed in [None, Some(Duration::from_secs(120))] {
            for cancellable in [false, true] {
                let mut budgets = EvaluationBudgets::default();
                budgets.work.max_work_units = work;
                budgets.deadline.max_elapsed = elapsed;
                let mut engine = engine_with(
                    budgets,
                    r#"=REGEXEXTRACT(REPT("a",32767),"\d{4}-\d{2}-\d{2}")"#,
                );
                if cancellable {
                    let error = engine
                        .evaluate_all_cancellable(CancelToken::new())
                        .unwrap_err();
                    assert_eq!(
                        resource_reason(&error),
                        Some(ResourceExhaustionReason::WorkUnits)
                    );
                    assert!(engine.get_cell_value("Sheet1", 1, 1).is_none());
                } else {
                    engine.evaluate_all().unwrap();
                }
            }
        }
    }
}
