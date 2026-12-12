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
use std::sync::{Arc, LazyLock};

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
