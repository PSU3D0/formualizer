//! With `EvalConfig::skip_unchanged_literal_writes`, rewriting a cell with the
//! literal it already holds must not dirty the cell's dependents. See `Engine::is_unchanged_literal_write`.

use crate::engine::{Engine, EvalConfig};
use crate::function::Function;
use crate::test_workbook::TestWorkbook;
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_common::{ExcelError, LiteralValue};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Debug)]
struct CountingPassthrough {
    calls: Arc<AtomicUsize>,
}

impl Function for CountingPassthrough {
    fn name(&self) -> &'static str {
        "MYFN"
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let value = args[0].value()?.into_owned();
        Ok(CalcValue::Scalar(value))
    }
}

fn engine_with_counter() -> (Engine<TestWorkbook>, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let workbook = TestWorkbook::new().with_function(Arc::new(CountingPassthrough {
        calls: Arc::clone(&calls),
    }));
    let config = EvalConfig {
        enable_parallel: false,
        skip_unchanged_literal_writes: true,
        ..Default::default()
    };
    (Engine::new(workbook, config), calls)
}

/// A1 literal, B1 `=A1*2`, C1 `=MYFN(B1)`.
#[test]
fn rewriting_a_cell_with_its_own_value_does_not_recompute_dependents() {
    let (mut engine, calls) = engine_with_counter();

    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(3.0))
        .unwrap();
    engine
        .set_cell_formula(
            "Sheet1",
            1,
            2,
            formualizer_parse::parser::parse("=A1*2").unwrap(),
        )
        .unwrap();
    engine
        .set_cell_formula(
            "Sheet1",
            1,
            3,
            formualizer_parse::parser::parse("=MYFN(B1)").unwrap(),
        )
        .unwrap();

    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 2),
        Some(LiteralValue::Number(6.0))
    );
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 3),
        Some(LiteralValue::Number(6.0))
    );
    let after_first = calls.load(Ordering::SeqCst);
    assert_eq!(after_first, 1);

    // Rewrite A1 with the value it already holds: nothing downstream re-runs.
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(3.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), after_first);
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 2),
        Some(LiteralValue::Number(6.0))
    );
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 3),
        Some(LiteralValue::Number(6.0))
    );

    // An Int that normalizes to the stored Number is still the same literal.
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Int(3))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), after_first);

    // A different value does re-run the dependents.
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(4.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), after_first + 1);
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 3),
        Some(LiteralValue::Number(8.0))
    );
}

/// The fast path keys on the vertex kind, so a formula cell overwritten with a
/// literal equal to its own cached result must still become a literal.
#[test]
fn overwriting_a_formula_with_its_cached_result_is_not_skipped() {
    let (mut engine, _calls) = engine_with_counter();

    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(3.0))
        .unwrap();
    engine
        .set_cell_formula(
            "Sheet1",
            1,
            2,
            formualizer_parse::parser::parse("=A1*2").unwrap(),
        )
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 2),
        Some(LiteralValue::Number(6.0))
    );
    assert!(
        engine
            .get_cell("Sheet1", 1, 2)
            .is_some_and(|(ast, _)| ast.is_some()),
        "B1 must be a formula before the overwrite"
    );

    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(6.0))
        .unwrap();

    assert!(
        engine
            .get_cell("Sheet1", 1, 2)
            .is_none_or(|(ast, _)| ast.is_none()),
        "writing a literal over a formula must drop the formula"
    );

    // And the cell now behaves as a literal: changing A1 leaves it at 6.
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(10.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 2),
        Some(LiteralValue::Number(6.0))
    );
}

/// NaN is never equal to itself, so a NaN rewrite cannot take the fast path.
#[test]
fn nan_rewrite_is_never_treated_as_unchanged() {
    let (mut engine, _calls) = engine_with_counter();
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(f64::NAN))
        .unwrap();
    assert!(!engine.is_unchanged_literal_write("Sheet1", 1, 1, &LiteralValue::Number(f64::NAN)));
}

/// An empty cell rewritten as empty keeps the full write path, because writing
/// `Empty` still has to create the vertex and stays undo-symmetric.
#[test]
fn empty_writes_are_never_skipped() {
    let (mut engine, _calls) = engine_with_counter();
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Empty)
        .unwrap();
    assert!(!engine.is_unchanged_literal_write("Sheet1", 1, 1, &LiteralValue::Empty));
}

fn set_formula(engine: &mut Engine<TestWorkbook>, row: u32, col: u32, text: &str) {
    engine
        .set_cell_formula(
            "Sheet1",
            row,
            col,
            formualizer_parse::parser::parse(text).unwrap(),
        )
        .unwrap();
}

/// A literal blocking a spill keeps the full write path (the write is what
/// retries the blocked spill); a literal outside the footprint still skips.
#[test]
fn blocked_spill_footprint_keeps_the_full_write_path() {
    let (mut engine, _calls) = engine_with_counter();
    set_formula(&mut engine, 1, 1, "={1,2,3}");
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(9.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 5, 5, LiteralValue::Number(1.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert!(matches!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Error(_))
    ));

    assert!(engine.is_unchanged_literal_write("Sheet1", 5, 5, &LiteralValue::Number(1.0)));
    assert!(!engine.is_unchanged_literal_write("Sheet1", 1, 2, &LiteralValue::Number(9.0)));
}

/// A cell showing a spilled value is not holding that value as a literal.
#[test]
fn spilled_values_are_not_unchanged_literals() {
    let (mut engine, _calls) = engine_with_counter();
    set_formula(&mut engine, 1, 1, "={1,2,3}");
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 2),
        Some(LiteralValue::Number(2.0))
    );
    assert!(!engine.is_unchanged_literal_write("Sheet1", 1, 2, &LiteralValue::Number(2.0)));
    assert!(!engine.is_unchanged_literal_write("Sheet1", 1, 1, &LiteralValue::Number(1.0)));
}

#[test]
fn the_other_signed_zero_is_a_change() {
    let (mut engine, _calls) = engine_with_counter();
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(0.0))
        .unwrap();
    assert!(engine.is_unchanged_literal_write("Sheet1", 1, 1, &LiteralValue::Number(0.0)));
    assert!(engine.is_unchanged_literal_write("Sheet1", 1, 1, &LiteralValue::Int(0)));
    assert!(!engine.is_unchanged_literal_write("Sheet1", 1, 1, &LiteralValue::Number(-0.0)));
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(-0.0))
        .unwrap();
    match engine.get_cell_value("Sheet1", 1, 1) {
        Some(LiteralValue::Number(n)) => assert!(n == 0.0 && n.is_sign_negative()),
        other => panic!("{other:?}"),
    }
}

/// The option is off by default, and a provider that cannot report function
/// changes never skips.
#[test]
fn skipping_needs_the_option_and_a_provider_revision() {
    let three = LiteralValue::Number(3.0);
    let on = EvalConfig {
        skip_unchanged_literal_writes: true,
        ..Default::default()
    };
    for (workbook, config, skips) in [
        (TestWorkbook::new(), EvalConfig::default(), false),
        (TestWorkbook::new(), on.clone(), true),
        (TestWorkbook::new().without_planning_revision(), on, false),
    ] {
        let mut engine = Engine::new(workbook, config);
        engine
            .set_cell_value("Sheet1", 1, 1, three.clone())
            .unwrap();
        assert_eq!(
            engine.is_unchanged_literal_write("Sheet1", 1, 1, &three),
            skips
        );
    }
}

/// Turning the option on after a function change still refreshes its callers.
#[test]
fn enabling_later_sees_earlier_function_changes() {
    let workbook = TestWorkbook::new();
    let revision = workbook.planning_revision_handle();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut engine = Engine::new(
        workbook.with_function(Arc::new(CountingPassthrough {
            calls: Arc::clone(&calls),
        })),
        EvalConfig::default(),
    );
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(3.0))
        .unwrap();
    set_formula(&mut engine, 1, 2, "=MYFN(A1)");
    engine.evaluate_all().unwrap();
    revision.fetch_add(1, Ordering::SeqCst);
    engine.evaluate_all().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    engine.config.skip_unchanged_literal_writes = true;
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(3.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}
