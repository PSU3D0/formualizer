//! LAMBDA arguments that are themselves LAMBDAs, and single evaluation of
//! reference-operator LET bindings and LAMBDA arguments, on both the tree
//! interpreter and the engine (arena) path.

use crate::args::ArgSchema;
use crate::engine::named_range::NameScope;
use crate::engine::{Engine, EvalConfig};
use crate::function::Function;
use crate::test_workbook::TestWorkbook;
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// `TICK(x)` returns `x` and counts how often it is evaluated.
struct Tick(Arc<AtomicUsize>);

impl Function for Tick {
    fn name(&self) -> &'static str {
        "TICK"
    }

    fn min_args(&self) -> usize {
        1
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        static SCHEMA: std::sync::LazyLock<Vec<ArgSchema>> =
            std::sync::LazyLock::new(|| vec![ArgSchema::any()]);
        &SCHEMA
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(CalcValue::Scalar(args[0].value()?.into_literal()))
    }
}

fn workbook(ticks: &Arc<AtomicUsize>) -> TestWorkbook {
    crate::builtins::load_builtins();
    TestWorkbook::new()
        .with_cell("Sheet1", 1, 1, LiteralValue::Number(1.0))
        .with_cell("Sheet1", 2, 1, LiteralValue::Number(2.0))
        .with_cell("Sheet1", 3, 1, LiteralValue::Number(3.0))
        .with_function(Arc::new(Tick(Arc::clone(ticks))))
}

fn normalize(value: LiteralValue) -> LiteralValue {
    match value {
        LiteralValue::Int(i) => LiteralValue::Number(i as f64),
        other => other,
    }
}

/// The tree interpreter's result for `formula`, and how often `TICK` ran.
fn eval_tree(formula: &str) -> (LiteralValue, usize) {
    let ticks = Arc::new(AtomicUsize::new(0));
    let wb = workbook(&ticks);
    let value = match wb.interpreter().evaluate_ast(&parse(formula).unwrap()) {
        Ok(value) => value.into_literal(),
        Err(error) => LiteralValue::Error(error),
    };
    (normalize(value), ticks.load(Ordering::SeqCst))
}

/// The engine's result for `formula` in `C1`, and how often `TICK` ran.
fn eval_engine(
    formula: &str,
    setup: impl FnOnce(&mut Engine<TestWorkbook>),
) -> (LiteralValue, usize) {
    let ticks = Arc::new(AtomicUsize::new(0));
    let mut engine = Engine::new(workbook(&ticks), EvalConfig::default());
    for row in 1..=3 {
        engine
            .set_cell_value("Sheet1", row, 1, LiteralValue::Number(f64::from(row)))
            .unwrap();
    }
    setup(&mut engine);
    engine
        .set_cell_formula("Sheet1", 1, 3, parse(formula).unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    let value = engine
        .get_cell_value("Sheet1", 1, 3)
        .unwrap_or(LiteralValue::Empty);
    (normalize(value), ticks.load(Ordering::SeqCst))
}

fn assert_both(formula: &str, want: f64) {
    let want = LiteralValue::Number(want);
    assert_eq!(eval_tree(formula).0, want, "tree: {formula}");
    assert_eq!(eval_engine(formula, |_| {}).0, want, "engine: {formula}");
}

/// Defines a Name Manager LAMBDA as workbook import registers one.
fn define_lambda(engine: &mut Engine<TestWorkbook>, name: &str, formula: &str) {
    engine
        .define_caller_relative_name(name, parse(formula).unwrap(), NameScope::Workbook)
        .unwrap();
}

#[test]
fn lambdas_accept_lambda_arguments() {
    for (formula, want) in [
        ("=LAMBDA(f,f(3))(LAMBDA(x,x*2))", 6.0),
        ("=LET(apply,LAMBDA(f,v,f(v)),apply(LAMBDA(x,x*2),3))", 6.0),
        ("=LET(g,LAMBDA(x,x+1),LAMBDA(f,f(1))(g))", 2.0),
        (
            "=LET(twice,LAMBDA(f,x,f(f(x))),twice(LAMBDA(y,y+10),1))",
            21.0,
        ),
        // A curried result passed on.
        (
            "=LET(add,LAMBDA(a,LAMBDA(b,a+b)),LAMBDA(f,f(5))(add(10)))",
            15.0,
        ),
        // Composition returns a closure over two callable parameters.
        (
            "=LET(compose,LAMBDA(f,g,LAMBDA(x,f(g(x)))),compose(LAMBDA(x,x*2),LAMBDA(x,x+1))(4))",
            10.0,
        ),
        // Passed through to a helper.
        ("=LAMBDA(f,SUM(MAP({1;2},f)))(LAMBDA(x,x*3))", 9.0),
        // A value argument beside a callable one still binds as a value,
        // and a range argument keeps its range.
        ("=LAMBDA(f,r,f(SUM(r)))(LAMBDA(x,x*10),A1:A3)", 60.0),
        ("=LAMBDA(f,r,ROWS(r)+f(1))(LAMBDA(x,x),A1:A3)", 4.0),
    ] {
        assert_both(formula, want);
    }
}

#[test]
fn an_uninvoked_lambda_argument_is_still_calc() {
    let formula = "=LAMBDA(f,f)(LAMBDA(x,x))";
    for value in [eval_tree(formula).0, eval_engine(formula, |_| {}).0] {
        assert!(
            matches!(&value, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Calc),
            "{value:?}"
        );
    }
}

#[test]
fn name_manager_lambdas_accept_and_are_lambda_arguments() {
    let setup = |engine: &mut Engine<TestWorkbook>| {
        define_lambda(engine, "APPLY", "=LAMBDA(f,v,f(v))");
        define_lambda(engine, "DOUBLE", "=LAMBDA(x,x*2)");
    };
    for (formula, want) in [
        // A defined LAMBDA called with a LAMBDA argument.
        ("=APPLY(LAMBDA(x,x+1),41)", 42.0),
        // A defined LAMBDA passed as an argument.
        ("=LAMBDA(f,f(21))(DOUBLE)", 42.0),
        ("=APPLY(DOUBLE,APPLY(DOUBLE,5))", 20.0),
    ] {
        assert_eq!(
            eval_engine(formula, setup).0,
            LiteralValue::Number(want),
            "{formula}"
        );
    }
}

#[test]
fn each_call_through_a_lambda_argument_runs_its_body() {
    let formula = "=LAMBDA(f,f(1)+f(2))(LAMBDA(x,TICK(x)))";
    assert_eq!(eval_tree(formula), (LiteralValue::Number(3.0), 2));
    assert_eq!(eval_engine(formula, |_| {}), (LiteralValue::Number(3.0), 2));
}

#[test]
fn reference_operator_bindings_are_evaluated_once() {
    // A LET binding or LAMBDA argument written as a reference operator was
    // evaluated once for its bound range and again for its value; the value
    // pass then failed with `#REF!` for a `:` range.
    for (formula, want) in [
        ("=LET(r,A1:INDEX(A1:A3,TICK(3)),ROWS(r))", 3.0),
        ("=LET(r,INDEX(A1:A3,TICK(2)):A3,SUM(r))", 5.0),
        ("=LAMBDA(r,ROWS(r))(A1:INDEX(A1:A3,TICK(3)))", 3.0),
        ("=LET(f,LAMBDA(r,SUM(r)),f(A1:INDEX(A1:A3,TICK(2))))", 3.0),
        ("=LET(r,A1:A3 INDEX(A1:A3,TICK(2)),r*10)", 20.0),
        ("=LET(x,TICK(4),x+1)", 5.0),
    ] {
        let want = (LiteralValue::Number(want), 1);
        assert_eq!(eval_tree(formula), want, "tree: {formula}");
        assert_eq!(eval_engine(formula, |_| {}), want, "engine: {formula}");
    }
}

#[test]
fn name_manager_lambda_arguments_are_evaluated_once() {
    let setup = |engine: &mut Engine<TestWorkbook>| {
        define_lambda(engine, "HEIGHT", "=LAMBDA(r,ROWS(r))");
    };
    assert_eq!(
        eval_engine("=HEIGHT(A1:INDEX(A1:A3,TICK(3)))", setup),
        (LiteralValue::Number(3.0), 1)
    );
}

#[test]
fn failed_reference_operators_do_not_replay_operands() {
    for (formula, kind) in [
        (
            "=LET(r,A1:INDEX(A1:A3,TICK(4)),ROWS(r))",
            ExcelErrorKind::Ref,
        ),
        (
            "=LAMBDA(r,ROWS(r))(A1:INDEX(A1:A3,TICK(4)))",
            ExcelErrorKind::Ref,
        ),
        (
            "=LET(r,A1:A1 INDEX(A1:A3,TICK(3)),ROWS(r))",
            ExcelErrorKind::Null,
        ),
        ("=LET(r,INDEX(A1:A3,TICK(4)):A3,7)", ExcelErrorKind::Ref),
    ] {
        for (value, calls) in [eval_tree(formula), eval_engine(formula, |_| {})] {
            assert_eq!(calls, 1, "{formula}");
            assert!(
                matches!(value, LiteralValue::Error(ref e) if e.kind == kind),
                "{formula}: {value:?}"
            );
        }
    }
}

#[test]
fn failed_range_combination_still_binds_an_error_value() {
    for formula in [
        "=LET(r,INDEX(A1:A3,TICK(2)):Other!A1,7)",
        "=LAMBDA(r,7)(INDEX(A1:A3,TICK(2)):Other!A1)",
    ] {
        let want = (LiteralValue::Number(7.0), 1);
        assert_eq!(eval_tree(formula), want, "{formula}");
        assert_eq!(
            eval_engine(formula, |engine| {
                engine.add_sheet("Other").unwrap();
            }),
            want,
            "{formula}"
        );
    }
}

#[test]
fn projected_target_tracks_interior_without_replaying_an_argument() {
    for defer_graph_building in [false, true] {
        for formula in [
            "=LET(keys,A1:A3,SUMIF(keys,TICK(1),B1))",
            "=SUMIF(A1:INDEX(A:A,TICK(3)),1,B1)",
            "=AVERAGEIF(A1:A3,1,B1:INDEX(B:B,TICK(3)))",
        ] {
            let ticks = Arc::new(AtomicUsize::new(0));
            let mut engine = Engine::new(
                workbook(&ticks),
                EvalConfig {
                    defer_graph_building,
                    ..Default::default()
                },
            );
            engine
                .set_cell_value("Sheet1", 3, 1, LiteralValue::Int(1))
                .unwrap();
            engine
                .set_cell_formula("Sheet1", 1, 3, parse(formula).unwrap())
                .unwrap();
            for (calls, value) in [(1, 2), (2, 9)] {
                engine
                    .set_cell_value("Sheet1", 3, 2, LiteralValue::Int(value))
                    .unwrap();
                engine.evaluate_all().unwrap();
                assert_eq!(
                    ticks.load(Ordering::SeqCst),
                    calls,
                    "{formula} deferred={defer_graph_building}"
                );
                assert_eq!(
                    normalize(engine.get_cell_value("Sheet1", 1, 3).unwrap()),
                    LiteralValue::Number(value as f64),
                    "{formula}"
                );
            }
        }
    }
}

#[test]
fn computed_range_records_interior_without_replaying_endpoint() {
    for defer_graph_building in [false, true] {
        let ticks = Arc::new(AtomicUsize::new(0));
        let mut engine = Engine::new(
            workbook(&ticks),
            EvalConfig {
                defer_graph_building,
                ..Default::default()
            },
        );
        engine
            .set_cell_value("Sheet1", 1, 1, LiteralValue::Int(1))
            .unwrap();
        engine
            .set_cell_value("Sheet1", 3, 2, LiteralValue::Int(3))
            .unwrap();
        engine
            .set_cell_formula(
                "Sheet1",
                1,
                3,
                parse("=LET(r,A1:INDEX(B1:B3,TICK(3)),SUM(r))").unwrap(),
            )
            .unwrap();
        for (calls, value) in [(1, 2), (2, 9)] {
            // A2 belongs to neither endpoint expression.
            engine
                .set_cell_value("Sheet1", 2, 1, LiteralValue::Int(value))
                .unwrap();
            engine.evaluate_all().unwrap();
            assert_eq!(
                ticks.load(Ordering::SeqCst),
                calls,
                "deferred={defer_graph_building}"
            );
            assert_eq!(
                normalize(engine.get_cell_value("Sheet1", 1, 3).unwrap()),
                LiteralValue::Number((value + 4) as f64)
            );
        }
    }
}

#[test]
fn xlookup_range_endpoint_evaluates_its_key_once() {
    assert_eq!(
        eval_engine("=SUM(A1:XLOOKUP(TICK(3),A1:A3,A1:A3))", |_| {}),
        (LiteralValue::Number(6.0), 1)
    );
}

#[test]
fn range_planning_does_not_replay_calls_in_defined_formulas() {
    for (definition, formula) in [
        ("=ROW()*0+TICK(2)", "=SUM(A1:INDEX(A1:A3,Pick))"),
        ("=INDEX($A$1:$A$3,TICK(2))", "=SUM(A1:Pick)"),
    ] {
        let result = eval_engine(formula, |engine| {
            engine
                .define_caller_relative_name(
                    "Pick",
                    parse(definition).unwrap(),
                    NameScope::Workbook,
                )
                .unwrap();
        });
        assert_eq!(result, (LiteralValue::Number(3.0), 1), "{definition}");
    }
}

#[test]
fn range_binding_tracks_interior_edits_without_speculative_calls() {
    for demand in [false, true] {
        let ticks = Arc::new(AtomicUsize::new(0));
        let mut engine = Engine::new(workbook(&ticks), EvalConfig::default());
        for (row, col, value) in [(1, 1, 1.), (1, 2, 10.), (2, 2, 20.)] {
            engine
                .set_cell_value("Sheet1", row, col, LiteralValue::Number(value))
                .unwrap();
        }
        let ast = parse("=LET(r,A1:INDEX(B1:B2,TICK(2)),SUM(r))").unwrap();
        engine.set_cell_formula("Sheet1", 1, 3, ast).unwrap();
        // Neither endpoint depends on A2. Only the resolved rectangle reads it.
        for (a2, expected) in [(2., 33.), (9., 40.)] {
            engine
                .set_cell_value("Sheet1", 2, 1, LiteralValue::Number(a2))
                .unwrap();
            let value = if demand {
                engine.evaluate_cell("Sheet1", 1, 3).unwrap()
            } else {
                engine.evaluate_all().unwrap();
                engine.get_cell_value("Sheet1", 1, 3)
            };
            assert_eq!(value.map(normalize), Some(LiteralValue::Number(expected)));
            assert_eq!(ticks.swap(0, Ordering::SeqCst), 1, "demand={demand}");
        }
    }
}

#[test]
fn parallel_range_planning_does_not_replay_endpoint() {
    use crate::engine::{FormulaIngestBatch, FormulaIngestRecord};

    let ticks = Arc::new(AtomicUsize::new(0));
    let mut engine = Engine::new(
        workbook(&ticks),
        EvalConfig {
            enable_parallel: true,
            max_threads: Some(2),
            enable_virtual_dep_telemetry: true,
            ..Default::default()
        },
    );
    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=1").unwrap())
        .unwrap();
    // Fill an entire parallel probe batch, then add a computed range. Both
    // must share the parallel builder while only INDIRECT needs a pre-probe.
    let template = engine.intern_formula_ast(&parse("=INDIRECT(\"$A$1\")").unwrap());
    let mut formulas = vec![FormulaIngestRecord::new(1, 2, template, None)];
    formulas.extend((2..=4096).map(|row| FormulaIngestRecord::member(row, 2, template, (0, 1))));
    engine
        .ingest_formula_batches(vec![FormulaIngestBatch::new("Sheet1", formulas)])
        .unwrap();
    engine
        .set_cell_formula(
            "Sheet1",
            1,
            3,
            parse("=SUM(A1:INDEX(A1:A3,TICK(1)))").unwrap(),
        )
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(ticks.load(Ordering::SeqCst), 1);
    assert_eq!(
        normalize(engine.get_cell_value("Sheet1", 1, 3).unwrap()),
        LiteralValue::Number(1.0)
    );
    assert_eq!(engine.last_virtual_dep_telemetry().vdeps_edges_total, 4096);
}
