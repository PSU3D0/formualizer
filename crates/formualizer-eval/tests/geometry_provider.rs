//! A separate test process so replacing a global builtin cannot affect other tests.
#![cfg(feature = "test-support")]

use formualizer_common::{CellAddress, ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_eval::args::ArgSchema;
use formualizer_eval::engine::inspect::DependentsOptions;
use formualizer_eval::engine::{Engine, EvalConfig};
use formualizer_eval::function::Function;
use formualizer_eval::function_registry;
use formualizer_eval::test_workbook::TestWorkbook;
use formualizer_eval::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_parse::parse;
use std::sync::{Arc, LazyLock, Mutex};

/// Serialize tests in this integration binary because global
/// `function_registry::register_function` calls trigger `load_builtins()`
/// reloading in concurrent `Engine::new` calls.
static REGISTRY_LOCK: Mutex<()> = Mutex::new(());

struct CustomRow;

impl Function for CustomRow {
    fn name(&self) -> &'static str {
        "ROW"
    }
    fn min_args(&self) -> usize {
        1
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        static ARGS: LazyLock<[ArgSchema; 1]> = LazyLock::new(|| [ArgSchema::any()]);
        &*ARGS
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let value = match args[0].value()?.into_literal() {
            LiteralValue::Number(n) => n,
            LiteralValue::Int(n) => n as f64,
            _ => 0.0,
        };
        Ok(CalcValue::Scalar(LiteralValue::Number(value + 1.0)))
    }
}

#[test]
fn row_edges_survive_local_overrides_and_registry_replacement() {
    let _guard = REGISTRY_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    for local in [true, false] {
        let mut book = TestWorkbook::new();
        if local {
            book = book.with_function(Arc::new(CustomRow));
        }
        let mut engine = Engine::new(book, EvalConfig::default());
        engine
            .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(4.0))
            .unwrap();
        engine
            .set_cell_formula("Sheet1", 1, 2, parse("=ROW(A1)").unwrap())
            .unwrap();
        engine
            .bulk_set_formulas("Sheet1", [(1, 3, parse("=ROW(A1)").unwrap())])
            .unwrap();
        engine.evaluate_all().unwrap();
        for col in [2, 3] {
            assert_eq!(
                engine.get_cell_value("Sheet1", 1, col),
                Some(LiteralValue::Number(if local { 5.0 } else { 1.0 }))
            );
        }
        if !local {
            function_registry::register_function(Arc::new(CustomRow));
        }
        let deps = engine
            .dependents(
                &CellAddress::new("Sheet1", 1, 1).unwrap(),
                &DependentsOptions::default(),
            )
            .unwrap();
        assert_eq!(deps.dependents.len(), 2);
        engine
            .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(5.0))
            .unwrap();
        engine.evaluate_all().unwrap();
        for col in [2, 3] {
            assert_eq!(
                engine.get_cell_value("Sheet1", 1, col),
                Some(LiteralValue::Number(6.0))
            );
        }
        engine.mark_all_formulas_dirty_for_test();
        engine.evaluate_all().unwrap();
        for col in [2, 3] {
            assert_eq!(
                engine.get_cell_value("Sheet1", 1, col),
                Some(LiteralValue::Number(6.0))
            );
        }
        assert_eq!(
            engine
                .set_cell_formula("Sheet1", 2, 1, parse("=ROW(A2)").unwrap())
                .unwrap_err()
                .kind,
            ExcelErrorKind::Circ
        );
        engine
            .bulk_set_formulas("Sheet1", [(3, 1, parse("=ROW(A3)").unwrap())])
            .unwrap();
        let self_deps = engine
            .dependents(
                &CellAddress::new("Sheet1", 3, 1).unwrap(),
                &DependentsOptions::default(),
            )
            .unwrap();
        assert!(
            self_deps
                .dependents
                .iter()
                .any(|d| (d.cell.row, d.cell.column) == (3, 1))
        );
        engine.evaluate_all().unwrap();
        assert!(matches!(engine.get_cell_value("Sheet1", 3, 1),
            Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Circ));
    }
}

struct CustomGeometryReader(&'static str);

impl Function for CustomGeometryReader {
    fn name(&self) -> &'static str {
        self.0
    }
    fn min_args(&self) -> usize {
        1
    }
    fn arg_schema(&self) -> &'static [ArgSchema] {
        static ARGS: LazyLock<[ArgSchema; 1]> = LazyLock::new(|| [ArgSchema::any()]);
        &*ARGS
    }
    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let mut sum = 0.0;
        if let Ok(view) = args[0].range_view() {
            let (rows, cols) = view.dims();
            for r in 0..rows {
                for c in 0..cols {
                    match view.get_cell(r, c) {
                        LiteralValue::Number(n) => sum += n,
                        LiteralValue::Int(i) => sum += i as f64,
                        _ => {}
                    }
                }
            }
        }
        Ok(CalcValue::Scalar(LiteralValue::Number(sum + 1.0)))
    }
}

#[test]
fn rows_and_columns_overrides_bypass_geometry_shortcut_locally_and_globally() {
    let _guard = REGISTRY_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let build_engine = |local: bool, family_execution: bool| {
        let mut book = TestWorkbook::new();
        if local {
            book = book
                .with_function(Arc::new(CustomGeometryReader("ROWS")))
                .with_function(Arc::new(CustomGeometryReader("COLUMNS")));
        }
        let mut engine = Engine::new(
            book,
            EvalConfig {
                family_execution,
                ..EvalConfig::default()
            },
        );
        engine
            .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(40.0))
            .unwrap();
        // Place non-self override formulas in rows 6..7, cols D..E (outside both
        // 1:5 and A:C) so they neither self-intersect nor mutually intersect.
        engine
            .set_cell_formula("Sheet1", 6, 4, parse("=ROWS(1:5)").unwrap())
            .unwrap();
        engine
            .bulk_set_formulas("Sheet1", [(6, 5, parse("=ROWS(1:5)").unwrap())])
            .unwrap();
        engine
            .set_cell_formula("Sheet1", 7, 4, parse("=COLUMNS(A:C)").unwrap())
            .unwrap();
        engine
            .bulk_set_formulas("Sheet1", [(7, 5, parse("=COLUMNS(A:C)").unwrap())])
            .unwrap();
        engine
    };

    for local in [true, false] {
        let mut engines = [build_engine(local, false), build_engine(local, true)];
        for (idx, engine) in engines.iter_mut().enumerate() {
            let family = idx == 1;
            engine.evaluate_all().unwrap();
            for (r, c, builtin_val) in [(6, 4, 5.0), (6, 5, 5.0), (7, 4, 3.0), (7, 5, 3.0)] {
                assert_eq!(
                    engine.get_cell_value("Sheet1", r, c),
                    Some(LiteralValue::Number(if local { 41.0 } else { builtin_val })),
                    "local={local}, family={family}, r{r}c{c}"
                );
            }
        }
        if !local {
            function_registry::register_function(Arc::new(CustomGeometryReader("ROWS")));
            function_registry::register_function(Arc::new(CustomGeometryReader("COLUMNS")));
        }
        for (idx, engine) in engines.iter_mut().enumerate() {
            let family = idx == 1;
            let mode = format!("local={local}, family={family}");
            engine
                .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(50.0))
                .unwrap();
            engine.evaluate_all().unwrap();
            for (r, c) in [(6, 4), (6, 5), (7, 4), (7, 5)] {
                assert_eq!(
                    engine.get_cell_value("Sheet1", r, c),
                    Some(LiteralValue::Number(51.0)),
                    "{mode}: r{r}c{c} after override"
                );
            }
            // Bounded self-covering overrides fail at edit time.
            assert_eq!(
                engine
                    .set_cell_formula("Sheet1", 3, 1, parse("=ROWS(A1:A5)").unwrap())
                    .unwrap_err()
                    .kind,
                ExcelErrorKind::Circ,
                "{mode}: interactive bounded ROWS"
            );
            assert_eq!(
                engine
                    .set_cell_formula("Sheet1", 1, 2, parse("=COLUMNS(A1:C1)").unwrap())
                    .unwrap_err()
                    .kind,
                ExcelErrorKind::Circ,
                "{mode}: interactive bounded COLUMNS"
            );
            // Bulk bounded + whole-row/column self-covering overrides must read
            // their argument and report #CIRC! instead of taking the sealed bypass.
            engine
                .bulk_set_formulas(
                    "Sheet1",
                    [
                        (3, 1, parse("=ROWS(A1:A5)").unwrap()),
                        (1, 2, parse("=COLUMNS(A1:C1)").unwrap()),
                        (5, 1, parse("=ROWS(1:5)").unwrap()),
                        (2, 3, parse("=COLUMNS(A:C)").unwrap()),
                    ],
                )
                .unwrap();
            engine
                .set_cell_formula("Sheet1", 4, 1, parse("=ROWS(1:5)").unwrap())
                .unwrap();
            engine
                .set_cell_formula("Sheet1", 2, 2, parse("=COLUMNS(A:C)").unwrap())
                .unwrap();
            engine.evaluate_all().unwrap();
            for (r, c) in [(3, 1), (1, 2), (4, 1), (5, 1), (2, 2), (2, 3)] {
                assert!(
                    matches!(
                        engine.get_cell_value("Sheet1", r, c),
                        Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Circ
                    ),
                    "{mode}: r{r}c{c} must be #CIRC!, got {:?}",
                    engine.get_cell_value("Sheet1", r, c)
                );
            }
        }
    }
}
