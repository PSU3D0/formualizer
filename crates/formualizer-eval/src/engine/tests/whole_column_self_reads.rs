//! A formula that reads only the cells above it in its own whole column is not circular, as in
//! Excel; a formula that reads a cell which depends on it still is. Every expected value was
//! measured in Excel 16 on 2026-12-21 with H1:H9 = 1..9 and the formula in H10.
//!
//! The whole column `H:H` contains the formula's cell, so the dependency graph holds a
//! self-loop for it and the runtime cycle check evaluates the formula, recording the cells it
//! reads. `TAKE`, `DROP` and `INDEX` read only the cells they keep or select, so no read reaches
//! the formula's own cell and the cycle is phantom.

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

type TestEngine = Engine<TestWorkbook>;

/// How a formula reaches the engine: one interactive edit, or a bulk load.
#[derive(Clone, Copy, Debug)]
enum Api {
    Single,
    Bulk,
}

const APIS: [Api; 2] = [Api::Single, Api::Bulk];

const SHEET: &str = "Sheet1";
const COLUMN_H: u32 = 8;

/// An engine with H1:H9 = 1..9 and `formulas` (row in column H, formula text) set through `api`.
fn engine_with_column_h(api: Api, formulas: &[(u32, &str)]) -> TestEngine {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    for row in 1..=9u32 {
        engine
            .set_cell_value(SHEET, row, COLUMN_H, LiteralValue::Number(f64::from(row)))
            .unwrap();
    }
    match api {
        Api::Single => {
            for (row, formula) in formulas {
                engine
                    .set_cell_formula(SHEET, *row, COLUMN_H, parse(formula).unwrap())
                    .unwrap();
            }
        }
        Api::Bulk => {
            let items = formulas
                .iter()
                .map(|(row, formula)| (*row, COLUMN_H, parse(formula).unwrap()));
            engine.bulk_set_formulas(SHEET, items).unwrap();
        }
    }
    engine.evaluate_all().unwrap();
    engine
}

fn value_in_column_h(engine: &TestEngine, row: u32) -> Option<LiteralValue> {
    engine.get_cell_value(SHEET, row, COLUMN_H)
}

/// Asserts that `formula` in H10 gives `expected` through both APIs, and that the self-loop of
/// the whole column was evaluated as a phantom cycle.
fn assert_not_circular(formula: &str, expected: f64) {
    for api in APIS {
        let engine = engine_with_column_h(api, &[(10, formula)]);
        assert_eq!(
            value_in_column_h(&engine, 10),
            Some(LiteralValue::Number(expected)),
            "{formula} ({api:?})"
        );
        let telemetry = engine.last_cycle_telemetry();
        assert_eq!(
            telemetry.phantom_sccs, 1,
            "{formula} ({api:?}): {telemetry:?}"
        );
        assert_eq!(
            telemetry.circ_cells_stamped, 0,
            "{formula} ({api:?}): {telemetry:?}"
        );
    }
}

#[test]
fn sum_of_take_over_own_column_above_the_formula_is_not_circular() {
    // Measured in Excel 16 on 2026-12-21.
    assert_not_circular("=SUM(TAKE(H:H,9))", 45.0);
}

#[test]
fn index_over_own_column_with_computed_row_is_not_circular() {
    // Measured in Excel 16 on 2026-12-21.
    assert_not_circular("=INDEX(H:H,ROW()-1)", 9.0);
}

#[test]
fn sum_of_take_with_computed_count_over_own_column_is_not_circular() {
    // Measured in Excel 16 on 2026-12-21.
    assert_not_circular("=SUM(TAKE(H:H,ROW()-1))", 45.0);
}

#[test]
fn real_cycle_through_take_over_own_column_stays_circ() {
    // H10 reads H5, and H5 reads H10: a real cycle, circular in Excel.
    for api in APIS {
        let engine = engine_with_column_h(api, &[(10, "=SUM(TAKE(H:H,9))"), (5, "=H10+1")]);
        for row in [5, 10] {
            assert!(
                matches!(
                    value_in_column_h(&engine, row),
                    Some(LiteralValue::Error(ref error)) if error.kind == ExcelErrorKind::Circ
                ),
                "H{row} ({api:?}): {:?}",
                value_in_column_h(&engine, row)
            );
        }
    }
}
