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

fn formula_at_is_circular(
    api: Api,
    family_execution: bool,
    row: u32,
    col: u32,
    formula: &str,
) -> bool {
    let mut engine = engine(family_execution);
    match set_formulas(&mut engine, api, &[(row, col, formula)]) {
        Err(error) => error.kind == ExcelErrorKind::Circ,
        Ok(()) => {
            engine.evaluate_all().unwrap();
            is_circular(&engine, row, col)
        }
    }
}

/// Isolated `D37 = ROWS(1:37)` regression (a cell inside its own whole-row
/// reference) so an earlier cell failure in a combined test cannot mask this
/// exact shape.
#[test]
fn self_included_whole_row_rows_is_not_circular() {
    for (mode, engine) in engines_with(&[(37, 4, "=ROWS(1:37)")]) {
        assert_eq!(number(&engine, 37, 4), Some(37.0), "{mode}: D37 ROWS(1:37)");
    }
}

#[test]
fn whole_rows_and_whole_columns_are_not_circular() {
    let formulas = [
        (5, 1, "=ROWS(1:5)"),
        (2, 2, "=COLUMNS(A:C)"),
        (10, 1, "=ROWS($1:$10)"),
        (1, 4, "=COLUMNS($A:$D)"),
        (2, 5, "=ROWS(Sheet1!1:5)"),
    ];
    for (mode, engine) in engines_with(&formulas) {
        assert_eq!(number(&engine, 5, 1), Some(5.0), "{mode}: A5 ROWS(1:5)");
        assert_eq!(number(&engine, 2, 2), Some(3.0), "{mode}: B2 COLUMNS(A:C)");
        assert_eq!(
            number(&engine, 10, 1),
            Some(10.0),
            "{mode}: A10 ROWS($1:$10)"
        );
        assert_eq!(
            number(&engine, 1, 4),
            Some(4.0),
            "{mode}: D1 COLUMNS($A:$D)"
        );
        assert_eq!(
            number(&engine, 2, 5),
            Some(5.0),
            "{mode}: E2 ROWS(Sheet1!1:5)"
        );
    }
}

/// Formualizer scalar-mode engine compatibility pin (modern Excel can spill
/// multi-row/multi-column `ROW`/`COLUMN` arrays): whole-row and whole-column
/// geometry references combined with a direct self-cell geometry call exercise
/// edit-time `geometry_expression` directly.
#[test]
fn whole_row_and_column_geometry_expressions_accepted_at_edit_time() {
    let formulas = [
        (4, 4, "=ROW(1:5)+ROW(D4)"),
        (4, 2, "=COLUMN(A:C)+COLUMN(B4)"),
    ];
    for (mode, engine) in engines_with(&formulas) {
        assert_eq!(
            number(&engine, 4, 4),
            Some(5.0),
            "{mode}: D4 ROW(1:5)+ROW(D4)"
        );
        assert_eq!(
            number(&engine, 4, 2),
            Some(3.0),
            "{mode}: B4 COLUMN(A:C)+COLUMN(B4)"
        );
    }
}

/// Formualizer scalar-mode engine compatibility pin (modern Excel can spill
/// multi-row/multi-column `ROW`/`COLUMN` arrays): bare `ROW(1:5)` in `A3` and
/// `COLUMN(A:C)` in `B2` are `by_ref` and already evaluate without reading
/// cell values.
#[test]
fn row_and_column_of_whole_rows_and_columns_evaluate_without_cycle() {
    let formulas = [(3, 1, "=ROW(1:5)"), (2, 2, "=COLUMN(A:C)")];
    for (mode, engine) in engines_with(&formulas) {
        assert_eq!(number(&engine, 3, 1), Some(1.0), "{mode}: A3 ROW(1:5)");
        assert_eq!(number(&engine, 2, 2), Some(1.0), "{mode}: B2 COLUMN(A:C)");
    }
}

#[test]
fn full_sheet_row_and_column_counts_use_fixed_geometry() {
    let formulas = [
        (5, 1, "=ROWS(A:A)"),
        (1, 3, "=COLUMNS(1:1)"),
        (6, 2, "=ROWS(A:C)"),
        (2, 6, "=COLUMNS(1:5)"),
    ];
    for (mode, engine) in engines_with(&formulas) {
        assert_eq!(
            number(&engine, 5, 1),
            Some(1_048_576.0),
            "{mode}: A5 ROWS(A:A)"
        );
        assert_eq!(
            number(&engine, 1, 3),
            Some(16_384.0),
            "{mode}: C1 COLUMNS(1:1)"
        );
        assert_eq!(
            number(&engine, 6, 2),
            Some(1_048_576.0),
            "{mode}: B6 ROWS(A:C)"
        );
        assert_eq!(
            number(&engine, 2, 6),
            Some(16_384.0),
            "{mode}: F2 COLUMNS(1:5)"
        );
    }
}

#[test]
fn whole_row_and_column_value_reads_remain_circular() {
    for api in APIS {
        for family_execution in FAMILY_EXECUTION {
            let mode = format!("{api:?}, family={family_execution}");
            assert!(
                formula_at_is_circular(api, family_execution, 5, 1, "=ROWS(1:5)+A5"),
                "{mode}: A5 =ROWS(1:5)+A5"
            );
            assert!(
                formula_at_is_circular(api, family_execution, 5, 1, "=SUM(1:5)"),
                "{mode}: A5 =SUM(1:5)"
            );
            assert!(
                formula_at_is_circular(api, family_execution, 2, 2, "=COLUMNS(A:C)+B2"),
                "{mode}: B2 =COLUMNS(A:C)+B2"
            );
            assert!(
                formula_at_is_circular(api, family_execution, 2, 2, "=SUM(A:C)"),
                "{mode}: B2 =SUM(A:C)"
            );
            // Non-whole open ranges (half-open syntax) stay conservative.
            assert!(
                formula_at_is_circular(api, family_execution, 5, 1, "=ROWS(A1:A)"),
                "{mode}: A5 =ROWS(A1:A)"
            );
            assert!(
                formula_at_is_circular(api, family_execution, 2, 2, "=COLUMNS(A2:2)"),
                "{mode}: B2 =COLUMNS(A2:2)"
            );
        }
    }

    // Interactive edit time explicitly rejects direct self-cell reads alongside
    // whole-row/column geometry builtins.
    for family_execution in FAMILY_EXECUTION {
        let mut engine = engine(family_execution);
        assert_eq!(
            set_formulas(&mut engine, Api::Single, &[(5, 1, "=ROWS(1:5)+A5")])
                .unwrap_err()
                .kind,
            ExcelErrorKind::Circ,
            "family={family_execution}: =ROWS(1:5)+A5"
        );
        assert_eq!(
            set_formulas(&mut engine, Api::Single, &[(2, 2, "=COLUMNS(A:C)+B2")])
                .unwrap_err()
                .kind,
            ExcelErrorKind::Circ,
            "family={family_execution}: =COLUMNS(A:C)+B2"
        );
    }

    // Static cycle detection still flags self-covering whole-row/column geometry.
    let mut static_cfg = EvalConfig::default();
    static_cfg.cycle.detection = crate::engine::CycleDetection::Static;
    let mut static_engine = Engine::new(TestWorkbook::new(), static_cfg);
    set_formulas(
        &mut static_engine,
        Api::Single,
        &[(5, 1, "=ROWS(1:5)"), (2, 2, "=COLUMNS(A:C)")],
    )
    .unwrap();
    static_engine.evaluate_all().unwrap();
    assert!(is_circular(&static_engine, 5, 1));
    assert!(is_circular(&static_engine, 2, 2));
}

#[test]
fn binary_colon_geometry_requires_finite_endpoints() {
    // Positive controls: finite colon combinations (including parenthesized
    // finite ranges) keep fixed geometry across both APIs and family modes.
    let finite_colon_formulas = [
        (5, 1, "=ROWS(A5:(A1:B2))"),
        (6, 1, "=ROWS((A1:B2):A6)"),
        (2, 2, "=COLUMNS(B2:(A1:C1))"),
        (3, 2, "=COLUMNS((A1:C1):B3)"),
        (9, 7, "=ROWS(G1:G9:H2)"),
    ];
    for (mode, engine) in engines_with(&finite_colon_formulas) {
        assert_eq!(
            number(&engine, 5, 1),
            Some(5.0),
            "{mode}: A5 ROWS(A5:(A1:B2))"
        );
        assert_eq!(
            number(&engine, 6, 1),
            Some(6.0),
            "{mode}: A6 ROWS((A1:B2):A6)"
        );
        assert_eq!(
            number(&engine, 2, 2),
            Some(3.0),
            "{mode}: B2 COLUMNS(B2:(A1:C1))"
        );
        assert_eq!(
            number(&engine, 3, 2),
            Some(3.0),
            "{mode}: B3 COLUMNS((A1:C1):B3)"
        );
        assert_eq!(
            number(&engine, 9, 7),
            Some(9.0),
            "{mode}: G9 ROWS(G1:G9:H2)"
        );
    }

    // Negative regressions: whole-row/whole-column endpoints inside binary `:`
    // are unsupported by `combine_references` and must not pass edit-time
    // `geometry_expression` self-reference admission.
    for family_execution in FAMILY_EXECUTION {
        for (row, col, formula) in [
            (5, 1, "=ROWS(A5:(1:5))"),
            (5, 1, "=ROWS((1:5):A5)"),
            (5, 1, "=ROW(A5:(1:5))"),
            (2, 2, "=COLUMNS(B2:(A:C))"),
            (2, 2, "=COLUMNS((A:C):B2)"),
            (2, 2, "=COLUMN(B2:(A:C))"),
        ] {
            let mut interactive_engine = engine(family_execution);
            assert_eq!(
                set_formulas(&mut interactive_engine, Api::Single, &[(row, col, formula)])
                    .unwrap_err()
                    .kind,
                ExcelErrorKind::Circ,
                "family={family_execution}: interactive {formula} at r{row}c{col}"
            );

            // Bulk ingestion bypasses edit-time self-ref rejection; at runtime
            // `combine_references` fails with `#REF!` without reading cells.
            let mut bulk_engine = engine(family_execution);
            set_formulas(&mut bulk_engine, Api::Bulk, &[(row, col, formula)]).unwrap();
            bulk_engine.evaluate_all().unwrap();
            assert!(
                matches!(
                    value(&bulk_engine, row, col),
                    Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Ref
                ),
                "family={family_execution}: bulk {formula} at r{row}c{col}, got {:?}",
                value(&bulk_engine, row, col)
            );
        }
    }
}
