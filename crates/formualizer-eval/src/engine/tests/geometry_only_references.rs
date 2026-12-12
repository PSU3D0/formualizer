//! `ROW`, `COLUMN`, `ROWS` and `COLUMNS` read only the geometry of a written
//! reference, never the values of its cells. A static reference argument that
//! covers the formula's own cell is therefore not a circular reference (Excel
//! evaluates `=COLUMNS($B$5:B5)` in `B5` to 1), while a computed argument or a
//! value read elsewhere in the formula still is.

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

type TestEngine = Engine<TestWorkbook>;

#[derive(Clone, Copy, Debug)]
enum Api {
    Single,
    Bulk,
}

const APIS: [Api; 2] = [Api::Single, Api::Bulk];
/// Grouped (family) evaluation of copied-down formulas, on and off.
const FAMILY_EXECUTION: [bool; 2] = [false, true];

fn engine(family_execution: bool) -> TestEngine {
    Engine::new(
        TestWorkbook::default(),
        EvalConfig {
            family_execution,
            ..EvalConfig::default()
        },
    )
}

fn set_formulas(
    engine: &mut TestEngine,
    api: Api,
    formulas: &[(u32, u32, &str)],
) -> Result<(), ExcelError> {
    match api {
        Api::Single => {
            for &(row, col, src) in formulas {
                engine.set_cell_formula("Sheet1", row, col, parse(src).unwrap())?;
            }
        }
        Api::Bulk => {
            let items = formulas
                .iter()
                .map(|&(row, col, src)| (row, col, parse(src).unwrap()));
            engine.bulk_set_formulas("Sheet1", items)?;
        }
    }
    Ok(())
}

/// Every API and evaluation mode, with `formulas` set and evaluated.
fn engines_with(formulas: &[(u32, u32, &str)]) -> Vec<(String, TestEngine)> {
    let mut engines = Vec::new();
    for api in APIS {
        for family_execution in FAMILY_EXECUTION {
            let mode = format!("{api:?}, family={family_execution}");
            let mut engine = engine(family_execution);
            if let Err(error) = set_formulas(&mut engine, api, formulas) {
                panic!("{mode}: {error:?}");
            }
            engine.evaluate_all().unwrap();
            engines.push((mode, engine));
        }
    }
    engines
}

fn value(engine: &TestEngine, row: u32, col: u32) -> Option<LiteralValue> {
    engine.get_cell_value("Sheet1", row, col)
}

fn number(engine: &TestEngine, row: u32, col: u32) -> Option<f64> {
    match value(engine, row, col) {
        Some(LiteralValue::Number(n)) => Some(n),
        Some(LiteralValue::Int(i)) => Some(i as f64),
        _ => None,
    }
}

fn is_circular(engine: &TestEngine, row: u32, col: u32) -> bool {
    matches!(
        value(engine, row, col),
        Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Circ
    )
}

#[test]
fn columns_of_a_range_ending_at_its_own_cell_is_not_circular() {
    for (mode, engine) in engines_with(&[(5, 2, "=COLUMNS($B$5:B5)"), (5, 3, "=COLUMNS($B$5:C5)")])
    {
        assert_eq!(number(&engine, 5, 2), Some(1.0), "{mode}: B5");
        assert_eq!(number(&engine, 5, 3), Some(2.0), "{mode}: C5");
    }
}

#[test]
fn rows_of_a_running_range_copied_down_is_not_circular() {
    let formulas = [
        (1, 1, "=ROWS($A$1:A1)"),
        (2, 1, "=ROWS($A$1:A2)"),
        (3, 1, "=ROWS($A$1:A3)"),
        (4, 1, "=ROWS($A$1:A4)"),
    ];
    for (mode, engine) in engines_with(&formulas) {
        for row in 1..=4 {
            assert_eq!(
                number(&engine, row, 1),
                Some(f64::from(row)),
                "{mode}: A{row}"
            );
        }
    }
}

#[test]
fn row_and_column_of_their_own_cell_are_not_circular() {
    let formulas = [
        (1, 1, "=ROW(A1)"),
        (2, 2, "=COLUMN(B2)"),
        (8, 5, "=ROW(E8)*100+COLUMN(E8)"),
        (9, 6, "=10+ROWS(F1:F9)"),
        (9, 7, "=ROWS(G1:G9:H2)"),
        (3, 8, "=ROWS(Sheet1!H1:H5)"),
        (4, 9, "=row(i4)+columns(i1:i4)"),
    ];
    for (mode, engine) in engines_with(&formulas) {
        assert_eq!(number(&engine, 1, 1), Some(1.0), "{mode}: A1");
        assert_eq!(number(&engine, 2, 2), Some(2.0), "{mode}: B2");
        assert_eq!(number(&engine, 8, 5), Some(805.0), "{mode}: E8");
        assert_eq!(number(&engine, 9, 6), Some(19.0), "{mode}: F9");
        assert_eq!(number(&engine, 9, 7), Some(9.0), "{mode}: G9");
        assert_eq!(number(&engine, 3, 8), Some(5.0), "{mode}: H3");
        assert_eq!(number(&engine, 4, 9), Some(5.0), "{mode}: I4");
    }
}

/// Whether writing `formula` to `A1` reports a cycle, when the formula is
/// written or when it is evaluated.
fn self_formula_is_circular(api: Api, family_execution: bool, formula: &str) -> bool {
    let mut engine = engine(family_execution);
    match set_formulas(&mut engine, api, &[(1, 1, formula)]) {
        Err(error) => error.kind == ExcelErrorKind::Circ,
        Ok(()) => {
            engine.evaluate_all().unwrap();
            is_circular(&engine, 1, 1)
        }
    }
}

#[test]
fn value_reads_beside_geometry_builtins_stay_circular() {
    for formula in [
        "=ROW(A1)+A1",
        "=ROWS(A1:A2)+A1",
        "=SUM(A1:A2)+COLUMNS(A1:A2)",
        "=ROWS(IF(TRUE,A1:A2))",
        "=COLUMNS(A1:A2,A1)",
    ] {
        for api in APIS {
            for family_execution in FAMILY_EXECUTION {
                assert!(
                    self_formula_is_circular(api, family_execution, formula),
                    "{api:?}, family={family_execution}: {formula}"
                );
            }
        }
    }
}

#[test]
fn computed_geometry_arguments_keep_their_own_references() {
    // `OFFSET`'s base reference is still a dependency of the formula.
    for family_execution in FAMILY_EXECUTION {
        assert!(
            self_formula_is_circular(Api::Single, family_execution, "=ROW(OFFSET(A1,0,0))"),
            "family={family_execution}"
        );
    }
}

#[test]
fn value_reads_beside_geometry_builtins_still_recalculate() {
    for api in APIS {
        for family_execution in FAMILY_EXECUTION {
            let mut engine = engine(family_execution);
            engine
                .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(10.0))
                .unwrap();
            set_formulas(
                &mut engine,
                api,
                &[(1, 2, "=ROW(A1)+A1"), (2, 2, "=ROWS(A1:A3)")],
            )
            .unwrap();
            engine.evaluate_all().unwrap();
            let mode = format!("{api:?}, family={family_execution}");
            assert_eq!(number(&engine, 1, 2), Some(11.0), "{mode}");
            assert_eq!(number(&engine, 2, 2), Some(3.0), "{mode}");

            engine
                .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(20.0))
                .unwrap();
            engine.evaluate_all().unwrap();
            assert_eq!(number(&engine, 1, 2), Some(21.0), "{mode}");
            assert_eq!(number(&engine, 2, 2), Some(3.0), "{mode}");
        }
    }
}

#[test]
fn geometry_builtins_follow_row_insertion() {
    let mut engine = engine(false);
    set_formulas(&mut engine, Api::Single, &[(5, 2, "=ROWS($B$1:B5)")]).unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(number(&engine, 5, 2), Some(5.0));

    engine.insert_rows("Sheet1", 3, 2).unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(number(&engine, 7, 2), Some(7.0));
}

#[test]
fn static_cycle_detection_keeps_rejecting_self_reads() {
    let mut config = EvalConfig::default();
    config.cycle.detection = crate::engine::CycleDetection::Static;
    let mut engine = Engine::new(TestWorkbook::new(), config);
    let error = set_formulas(&mut engine, Api::Single, &[(1, 1, "=ROW(A1)")]).unwrap_err();
    assert_eq!(error.kind, ExcelErrorKind::Circ);
}

#[test]
fn direct_self_reference_follows_row_insertion() {
    let mut engine = engine(false);
    set_formulas(&mut engine, Api::Single, &[(5, 2, "=ROW(B5)")]).unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(number(&engine, 5, 2), Some(5.0));
    engine.insert_rows("Sheet1", 3, 2).unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(number(&engine, 7, 2), Some(7.0));
}
