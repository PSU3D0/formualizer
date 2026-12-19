//! `XMATCH` shares the memoized lookup path of `MATCH`: its family kernel is
//! `Lookup`, and an exact (or wildcard-free) search reads the run's cached lookup
//! index. Every answer is the answer of the walk (no index, no memo).

use chrono::NaiveDate;
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

use crate::engine::{Engine, EvalConfig};
use crate::function::FamilyKernel;
use crate::test_workbook::TestWorkbook;

const TABLE_ROWS: u32 = 200;
const MEMBER_ROWS: u32 = 1_200;
const HORIZONTAL_TABLE_ROW: u32 = 1_500;
const LOOKUP_COLUMN: u32 = 3;
const FIRST_FORMULA_COLUMN: u32 = 4;

fn engine_with_config(config: EvalConfig) -> Engine<TestWorkbook> {
    Engine::new(TestWorkbook::default(), config)
}

fn set_value(engine: &mut Engine<TestWorkbook>, row: u32, col: u32, value: LiteralValue) {
    engine.set_cell_value("Sheet1", row, col, value).unwrap();
}

fn set_formula(engine: &mut Engine<TestWorkbook>, row: u32, col: u32, text: &str) {
    let ast = parse(text).unwrap_or_else(|error| panic!("parse {text}: {error}"));
    engine.set_cell_formula("Sheet1", row, col, ast).unwrap();
}

fn text(value: &str) -> LiteralValue {
    LiteralValue::Text(value.to_string())
}

/// The table's value at a 1-based position; `Empty` is a blank cell.
fn table_value(position: u32) -> LiteralValue {
    match position {
        60 => return text("\u{391}\u{3a3}"),
        77 => return text("~*"),
        88 => return text("*"),
        120 => return text("Stra\u{df}e"),
        150 => return text("a*b"),
        _ => {}
    }
    match (position - 1) % 13 {
        0 => LiteralValue::Number(1.0),
        1 => text("Alpha"),
        2 => LiteralValue::Empty,
        3 => LiteralValue::Boolean(true),
        4 => text("alpha"),
        5 => LiteralValue::Int(2),
        6 => text("1"),
        7 => LiteralValue::Number(0.0),
        8 => text(""),
        9 => LiteralValue::Boolean(false),
        10 => LiteralValue::Number(2.5),
        11 => text("ALPHA"),
        _ => LiteralValue::Date(NaiveDate::from_ymd_opt(2024, 1, 1).unwrap()),
    }
}

/// The lookup values of the filled-down members, cycling. `Empty` is a blank cell.
fn needles() -> Vec<LiteralValue> {
    vec![
        LiteralValue::Number(1.0),
        LiteralValue::Number(0.0),
        LiteralValue::Number(-0.0),
        LiteralValue::Int(2),
        text("Alpha"),
        text("alpha"),
        text("ALPHA"),
        text("1"),
        text(""),
        text("0"),
        LiteralValue::Boolean(true),
        LiteralValue::Boolean(false),
        LiteralValue::Date(NaiveDate::from_ymd_opt(2024, 1, 1).unwrap()),
        text("Strasse"),
        text("STRA\u{df}E"),
        text("\u{3b1}\u{3c2}"),
        text("al*"),
        text("a?pha"),
        text("~*"),
        text("a*b"),
        text("*"),
        LiteralValue::Error(ExcelError::new(ExcelErrorKind::Ref)),
        LiteralValue::Empty,
        LiteralValue::Number(2.5),
        text("missing"),
        LiteralValue::Number(99_999.0),
        LiteralValue::Int(1),
    ]
}

/// (match_mode, search_mode) of the vertical columns, in column order.
const MODES: [(i32, i32); 9] = [
    (0, 1),
    (0, -1),
    (2, 1),
    (2, -1),
    (-1, 1),
    (1, 1),
    (0, 2),
    (0, -2),
    (2, 2),
];

fn populate(engine: &mut Engine<TestWorkbook>, table_error_row: Option<u32>) {
    for position in 1..=TABLE_ROWS {
        let value = if table_error_row == Some(position) {
            LiteralValue::Error(ExcelError::new(ExcelErrorKind::Div))
        } else {
            table_value(position)
        };
        if value != LiteralValue::Empty {
            set_value(engine, position, 1, value.clone());
            set_value(engine, HORIZONTAL_TABLE_ROW, position, value);
        }
    }
    let needles = needles();
    for member in 1..=MEMBER_ROWS {
        let needle = needles[(member as usize - 1) % needles.len()].clone();
        if needle != LiteralValue::Empty {
            set_value(engine, member, LOOKUP_COLUMN, needle);
        }
    }
    let vertical = format!("$A$1:$A${TABLE_ROWS}");
    let horizontal = format!("$A${HORIZONTAL_TABLE_ROW}:$GR${HORIZONTAL_TABLE_ROW}");
    for member in 1..=MEMBER_ROWS {
        let mut column = FIRST_FORMULA_COLUMN;
        for (match_mode, search_mode) in MODES {
            let formula = format!("=XMATCH(C{member},{vertical},{match_mode},{search_mode})");
            set_formula(engine, member, column, &formula);
            column += 1;
        }
        for (match_mode, search_mode) in [(0, 1), (0, -1), (2, 1)] {
            let formula = format!("=XMATCH(C{member},{horizontal},{match_mode},{search_mode})");
            set_formula(engine, member, column, &formula);
            column += 1;
        }
        // Defaults, a blank reference, an omitted lookup value.
        set_formula(
            engine,
            member,
            column,
            &format!("=XMATCH(C{member},{vertical})"),
        );
        set_formula(
            engine,
            member,
            column + 1,
            &format!("=XMATCH($ZZ$1,{vertical},0,1)"),
        );
        set_formula(
            engine,
            member,
            column + 2,
            &format!("=XMATCH($ZZ$1,{vertical},0,-1)"),
        );
        set_formula(engine, member, column + 3, &format!("=XMATCH(,{vertical})"));
        set_formula(
            engine,
            member,
            column + 4,
            &format!("=XMATCH($ZZ$1,{vertical},2,1)"),
        );
    }
    // An array of lookup values lifts the call; a range of lookup values too.
    for (slot, array) in [
        ("{1,\"alpha\",TRUE,\"\",0,\"zzz\"}", "0,1"),
        ("{1,\"alpha\",TRUE,\"\",0,\"zzz\"}", "0,-1"),
        ("{1,\"alpha\",TRUE,\"\",0,\"zzz\"}", "2,1"),
        ("C1:C8", "0,1"),
        ("C1:C8", "0,-1"),
    ]
    .into_iter()
    .enumerate()
    {
        let formula = format!("=XMATCH({},{vertical},{})", array.0, array.1);
        set_formula(engine, 1_300 + 10 * slot as u32, 30, &formula);
    }
}

/// Every formula cell the population holds.
fn formula_cells() -> Vec<(u32, u32)> {
    let mut cells = Vec::new();
    for member in 1..=MEMBER_ROWS {
        for column in FIRST_FORMULA_COLUMN..FIRST_FORMULA_COLUMN + 17 {
            cells.push((member, column));
        }
    }
    for slot in 0..5u32 {
        for row in 0..8u32 {
            for column in 30..36 {
                cells.push((1_300 + 10 * slot + row, column));
            }
        }
    }
    cells
}

fn results(engine: &Engine<TestWorkbook>) -> Vec<Option<LiteralValue>> {
    formula_cells()
        .into_iter()
        .map(|(row, column)| engine.get_cell_value("Sheet1", row, column))
        .collect()
}

fn assert_same_results(
    actual: &[Option<LiteralValue>],
    expected: &[Option<LiteralValue>],
    label: &str,
) {
    let cells = formula_cells();
    assert_eq!(actual.len(), expected.len());
    for (position, (actual, expected)) in actual.iter().zip(expected).enumerate() {
        assert_eq!(
            actual, expected,
            "{label}: row {} column {}",
            cells[position].0, cells[position].1
        );
    }
}

/// The walk: no lookup index (cache of zero bytes) and no memo.
fn walk_config() -> EvalConfig {
    EvalConfig {
        lookup_index_cache_max_bytes: 0,
        family_kernels: false,
        enable_parallel: false,
        ..EvalConfig::default()
    }
}

#[test]
fn xmatch_has_the_lookup_family_kernel() {
    crate::builtins::load_builtins();
    let function = crate::function_registry::get("", "XMATCH").expect("XMATCH is registered");
    assert_eq!(function.family_kernel(), Some(FamilyKernel::Lookup));
}

#[test]
fn xmatch_exact_search_reads_the_lookup_index_and_matches_the_walk() {
    let mut walk = engine_with_config(walk_config());
    populate(&mut walk, None);
    walk.evaluate_all().unwrap();
    let expected = results(&walk);
    let walk_report = walk.last_lookup_index_cache_report();
    assert_eq!(walk_report.builds, 0, "{walk_report:?}");

    // The index alone: every member searches (no memo).
    let mut indexed = engine_with_config(EvalConfig {
        lookup_index_cache_max_bytes: EvalConfig::default().lookup_index_cache_max_bytes,
        ..walk_config()
    });
    populate(&mut indexed, None);
    indexed.evaluate_all().unwrap();
    let report = indexed.last_lookup_index_cache_report();
    // One entry per table axis: the vertical and the horizontal table.
    assert_eq!(report.builds, 2, "{report:?}");
    assert!(report.hits > 1_000, "{report:?}");
    assert_same_results(&results(&indexed), &expected, "index only");

    // The index and the memo, sequential and parallel.
    for enable_parallel in [false, true] {
        let mut memoized = engine_with_config(EvalConfig {
            enable_parallel,
            ..EvalConfig::default()
        });
        populate(&mut memoized, None);
        memoized.evaluate_all().unwrap();
        let report = memoized.last_lookup_index_cache_report();
        assert_eq!(report.builds, 2, "parallel={enable_parallel}: {report:?}");
        assert!(report.hits > 0, "parallel={enable_parallel}: {report:?}");
        if !enable_parallel {
            assert!(memoized.memo_hits_for_test() > 1_000, "no memo hit");
        }
        assert_same_results(
            &results(&memoized),
            &expected,
            &format!("memoized, parallel={enable_parallel}"),
        );
    }
}

#[test]
fn xmatch_over_a_table_with_an_error_cell_matches_the_walk_without_an_index() {
    let mut walk = engine_with_config(walk_config());
    populate(&mut walk, Some(100));
    walk.evaluate_all().unwrap();
    let expected = results(&walk);

    let mut memoized = engine_with_config(EvalConfig::default());
    populate(&mut memoized, Some(100));
    memoized.evaluate_all().unwrap();
    let report = memoized.last_lookup_index_cache_report();
    assert_eq!(report.builds, 0, "{report:?}");
    assert!(report.skipped_error > 0, "{report:?}");
    assert_same_results(&results(&memoized), &expected, "error in the table");
}

#[test]
fn xmatch_results_follow_an_edit_of_the_table_and_of_a_lookup_value() {
    fn probes(engine: &mut Engine<TestWorkbook>) {
        // The first and the last 1 of the table, and a member whose lookup value is edited.
        set_formula(
            engine,
            1_400,
            1,
            &format!("=XMATCH(1,$A$1:$A${TABLE_ROWS},0,1)"),
        );
        set_formula(
            engine,
            1_401,
            1,
            &format!("=XMATCH(1,$A$1:$A${TABLE_ROWS},0,-1)"),
        );
    }
    let edits = |engine: &mut Engine<TestWorkbook>| {
        // Row 1 and row 196 hold the first and the last numeric 1.
        set_value(engine, 1, 1, text("changed"));
        set_value(engine, 196, 1, text("changed"));
        // Member 5 looked up "Alpha"; now it looks up "changed".
        set_value(engine, 5, LOOKUP_COLUMN, text("changed"));
    };

    let mut walk = engine_with_config(walk_config());
    populate(&mut walk, None);
    probes(&mut walk);
    walk.evaluate_all().unwrap();
    edits(&mut walk);
    walk.evaluate_all().unwrap();
    let expected = results(&walk);

    for enable_parallel in [false, true] {
        let mut engine = engine_with_config(EvalConfig {
            enable_parallel,
            ..EvalConfig::default()
        });
        populate(&mut engine, None);
        probes(&mut engine);
        engine.evaluate_all().unwrap();
        assert_eq!(
            engine.get_cell_value("Sheet1", 1_400, 1),
            Some(LiteralValue::Number(1.0))
        );
        assert_eq!(
            engine.get_cell_value("Sheet1", 1_401, 1),
            Some(LiteralValue::Number(196.0))
        );
        let before = engine.last_lookup_index_cache_report();
        assert!(before.builds > 0, "{before:?}");

        edits(&mut engine);
        engine.evaluate_all().unwrap();
        assert_eq!(
            engine.get_cell_value("Sheet1", 1_400, 1),
            Some(LiteralValue::Number(14.0)),
            "parallel={enable_parallel}"
        );
        assert_eq!(
            engine.get_cell_value("Sheet1", 1_401, 1),
            Some(LiteralValue::Number(183.0)),
            "parallel={enable_parallel}"
        );
        // Member 5 finds the edited cell in the table (row 1), as the walk does.
        assert_eq!(
            engine.get_cell_value("Sheet1", 5, FIRST_FORMULA_COLUMN),
            Some(LiteralValue::Number(1.0)),
            "parallel={enable_parallel}"
        );
        assert_same_results(
            &results(&engine),
            &expected,
            &format!("after the edits, parallel={enable_parallel}"),
        );
        let after = engine.last_lookup_index_cache_report();
        assert!(
            after.builds > 0,
            "the index is rebuilt after the edit: {after:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// The `match_mode` and `search_mode` arguments as Excel 16.0.20527 reads them
// (the probes behind `tests/formulas/excel/xmatch.json`). The values below are
// Excel's answers.
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum ExcelAnswer {
    Position(i64),
    Error(ExcelErrorKind),
}

/// A1:A10, B1:B10 and C1:C10 of the Excel fixture; K1 is blank, A6 is blank.
fn excel_fixture_engine() -> Engine<TestWorkbook> {
    let mut engine = engine_with_config(EvalConfig::default());
    let names = [
        "Alpha", "beta", "ALPHA", "Gamma", "alpha", "", "Beta*", "", "gamma", "a?c",
    ];
    for (index, name) in names.iter().enumerate() {
        let row = index as u32 + 1;
        // A6 is blank; A8 is a formula that gives "".
        if row == 8 {
            set_formula(&mut engine, row, 1, "=\"\"");
        } else if !name.is_empty() {
            set_value(&mut engine, row, 1, text(name));
        }
    }
    let numbers = [
        LiteralValue::Number(1.0),
        LiteralValue::Number(2.0),
        LiteralValue::Number(1.0),
        LiteralValue::Number(0.0),
        LiteralValue::Number(2.0),
        text("1"),
        LiteralValue::Boolean(true),
        LiteralValue::Empty,
        LiteralValue::Number(1.0),
        LiteralValue::Number(3.0),
    ];
    for (index, value) in numbers.into_iter().enumerate() {
        if value != LiteralValue::Empty {
            set_value(&mut engine, index as u32 + 1, 2, value);
        }
    }
    for (index, value) in [10.0, 20.0, 20.0, 30.0, 40.0, 50.0, 60.0, 70.0, 80.0, 90.0]
        .into_iter()
        .enumerate()
    {
        set_value(
            &mut engine,
            index as u32 + 1,
            3,
            LiteralValue::Number(value),
        );
    }
    engine
}

fn check_excel_xmatch_answers(cases: &[(&str, ExcelAnswer)]) {
    let mut engine = excel_fixture_engine();
    for (index, (formula, _)) in cases.iter().enumerate() {
        set_formula(&mut engine, index as u32 + 1, 20, formula);
    }
    engine.evaluate_all().unwrap();
    for (index, (formula, expected)) in cases.iter().enumerate() {
        let actual = engine.get_cell_value("Sheet1", index as u32 + 1, 20);
        match (expected, &actual) {
            (ExcelAnswer::Position(want), Some(LiteralValue::Int(got))) => {
                assert_eq!(got, want, "{formula}");
            }
            (ExcelAnswer::Position(want), Some(LiteralValue::Number(got))) => {
                assert_eq!(*got, *want as f64, "{formula}");
            }
            (ExcelAnswer::Error(want), Some(LiteralValue::Error(got))) => {
                assert_eq!(got.kind, *want, "{formula}");
            }
            _ => panic!("{formula}: got {actual:?}, Excel gave {expected:?}"),
        }
    }
}

#[test]
fn xmatch_mode_arguments_follow_excel() {
    use ExcelAnswer::{Error, Position};
    let value = Error(ExcelErrorKind::Value);
    check_excel_xmatch_answers(&[
        // A search_mode of 0, or 3, and any other value outside -2, -1, 1, 2, is #VALUE!.
        ("=XMATCH(1,B1:B10,0,0)", value.clone()),
        ("=XMATCH(1,B1:B10,0,3)", value.clone()),
        ("=XMATCH(1,B1:B10,0,-3)", value.clone()),
        ("=XMATCH(1,B1:B10,0,4)", value.clone()),
        ("=XMATCH(1,B1:B10,0,100)", value.clone()),
        ("=XMATCH(1,B1:B10,0,1E10)", value.clone()),
        ("=XMATCH(1,B1:B10,0,2147483648)", value.clone()),
        ("=XMATCH(1,B1:B10,0,-2^32)", value.clone()),
        ("=XMATCH(25,C1:C10,0,0)", value.clone()),
        ("=XMATCH(25,C1:C10,-1,0)", value.clone()),
        // A match_mode outside -1, 0, 1, 2 (and 3, which is Excel's regular
        // expression mode) is #VALUE!.
        ("=XMATCH(1,B1:B10,-3)", value.clone()),
        ("=XMATCH(1,B1:B10,-2)", value.clone()),
        ("=XMATCH(1,B1:B10,4)", value.clone()),
        ("=XMATCH(1,B1:B10,100)", value.clone()),
        ("=XMATCH(1,B1:B10,1E10)", value.clone()),
        ("=XMATCH(1,B1:B10,2147483648)", value.clone()),
        // A mode rounds down, a negative one away from 0.
        ("=XMATCH(1,B1:B10,0,1.9)", Position(1)),
        ("=XMATCH(1,B1:B10,0,-1.9)", Position(9)),
        ("=XMATCH(1,B1:B10,0,2.9)", Position(1)),
        ("=XMATCH(1,B1:B10,0,-0.5)", Position(9)),
        ("=XMATCH(1,B1:B10,0,-0.9)", Position(9)),
        ("=XMATCH(1,B1:B10,0,0.5)", value.clone()),
        ("=XMATCH(1,B1:B10,0,0.9)", value.clone()),
        ("=XMATCH(1,B1:B10,0.9)", Position(1)),
        ("=XMATCH(1,B1:B10,1.9)", Position(1)),
        ("=XMATCH(1,B1:B10,2.9)", Position(1)),
        ("=XMATCH(1,B1:B10,-0.5)", Position(1)),
        ("=XMATCH(1,B1:B10,-0.9)", Position(1)),
        ("=XMATCH(1,B1:B10,-1.9)", value.clone()),
        ("=XMATCH(1,B1:B10,-1.5)", value.clone()),
        ("=XMATCH(1,B1:B10,-2.5)", value.clone()),
        ("=XMATCH(1,B1:B10,4.5)", value.clone()),
        ("=XMATCH(1,B1:B10,0,3.5)", value.clone()),
        ("=XMATCH(1,B1:B10,0,-2.5)", value.clone()),
        ("=XMATCH(1,B1:B10,0.5,0.5)", value.clone()),
        // Text that is a number, booleans, an omitted mode and a blank cell.
        ("=XMATCH(1,B1:B10,0,\"-2\")", Position(9)),
        ("=XMATCH(1,B1:B10,0,\"-1\")", Position(9)),
        ("=XMATCH(1,B1:B10,\"0\")", Position(1)),
        ("=XMATCH(1,B1:B10,\"2\")", Position(1)),
        ("=XMATCH(1,B1:B10,\"x\")", value.clone()),
        ("=XMATCH(1,B1:B10,0,\"x\")", value.clone()),
        ("=XMATCH(1,B1:B10,\"\")", value.clone()),
        ("=XMATCH(1,B1:B10,0,\"\")", value.clone()),
        ("=XMATCH(1,B1:B10,TRUE)", Position(1)),
        ("=XMATCH(1,B1:B10,FALSE)", Position(1)),
        ("=XMATCH(1,B1:B10,0,TRUE)", Position(1)),
        ("=XMATCH(1,B1:B10,0,FALSE)", value.clone()),
        ("=XMATCH(1,B1:B10,,1)", Position(1)),
        ("=XMATCH(1,B1:B10,0,)", Position(1)),
        ("=XMATCH(1,B1:B10,,)", Position(1)),
        ("=XMATCH(1,B1:B10,,-1)", Position(9)),
        ("=XMATCH(1,B1:B10,K1)", Position(1)),
        ("=XMATCH(1,B1:B10,0,K1)", value.clone()),
        ("=XMATCH(1,B1:B10,A6)", Position(1)),
        ("=XMATCH(1,B1:B10,0,A6)", value.clone()),
        ("=XMATCH(1,B1:B10,0,A1)", value.clone()),
        ("=XMATCH(1,B1:B10,A1)", value.clone()),
        ("=XMATCH(1,B1:B10,B1)", Position(1)),
        ("=XMATCH(1,B1:B10,0,B1)", Position(1)),
        ("=XMATCH(1,B1:B10,B2,B3)", Position(1)),
        // An error in an argument is the result, ahead of an invalid mode.
        ("=XMATCH(1/0,B1:B10,0,0)", Error(ExcelErrorKind::Div)),
        ("=XMATCH(1/0,B1:B10,9)", Error(ExcelErrorKind::Div)),
        ("=XMATCH(1,B1:B10,#N/A,0)", Error(ExcelErrorKind::Na)),
        ("=XMATCH(1,B1:B10,0,#N/A)", Error(ExcelErrorKind::Na)),
        ("=XMATCH(1,B1:B10,9,1/0)", Error(ExcelErrorKind::Div)),
        ("=XMATCH(1,B1:B10,1/0,9)", Error(ExcelErrorKind::Div)),
        // An invalid mode is also an error for a blank lookup value and a
        // lookup array of two columns.
        ("=XMATCH(,B1:B10,0,0)", value.clone()),
        ("=XMATCH(,B1:B10,9)", value.clone()),
        ("=XMATCH(1,A1:B10,0,0)", value.clone()),
        ("=XMATCH(1,A1:B10,9)", value.clone()),
        // A wildcard match does not search in binary; the others do.
        ("=XMATCH(1,B1:B10,2,2)", value.clone()),
        ("=XMATCH(1,B1:B10,2,-2)", value.clone()),
        ("=XMATCH(25,C1:C10,2,3)", value.clone()),
        ("=XMATCH(1,B1:B10,-1,2)", Position(1)),
        ("=XMATCH(1,B1:B10,1,-2)", Position(9)),
        ("=XMATCH(1,B1:B10,0,2)", Position(1)),
        ("=XMATCH(1,B1:B10,0,-2)", Position(9)),
        ("=XMATCH(1,B1:B10,-1,-2)", Position(9)),
        ("=XMATCH(1,B1:B10,1,2)", Position(1)),
        // The valid modes keep their answers.
        ("=XMATCH(1,B1:B10)", Position(1)),
        ("=XMATCH(1,B1:B10,0,-1)", Position(9)),
        ("=XMATCH(\"*ph*\",A1:A10,2,-1)", Position(5)),
        ("=XMATCH(25,C1:C10,-1)", Position(2)),
        ("=XMATCH(25,C1:C10,1)", Position(4)),
        ("=XMATCH(40,C1:C10,0,2)", Position(5)),
    ]);
}

/// Excel gives one result for each mode of an array of modes, in the shape of the array (measured).
#[test]
fn xmatch_an_array_of_modes_spills_one_result_each() {
    let mut engine = excel_fixture_engine();
    set_formula(&mut engine, 1, 20, "=XMATCH(\"Beta*\",A1:A10,{0,2})");
    set_formula(&mut engine, 4, 20, "=XMATCH(\"Beta*\",A1:A10,{0;2})");
    set_formula(
        &mut engine,
        7,
        20,
        "=COLUMNS(XMATCH(\"Beta*\",A1:A10,{0,2}))",
    );
    engine.evaluate_all().unwrap();
    // Exact: A7 is the text "Beta*", wildcard: position 2.
    for (row, col, expected) in [(1, 20, 7), (1, 21, 2), (4, 20, 7), (5, 20, 2)] {
        assert_eq!(
            engine.get_cell_value("Sheet1", row, col),
            Some(LiteralValue::Number(expected as f64)),
            "{row},{col}"
        );
    }
    assert_eq!(
        engine.get_cell_value("Sheet1", 7, 20),
        Some(LiteralValue::Number(2.0))
    );
    // An array of one mode is that mode.
    set_formula(&mut engine, 20, 20, "=XMATCH(\"Beta*\",A1:A10,{2})");
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 20, 20),
        Some(LiteralValue::Number(2.0))
    );
}

/// Excel's match_mode 3 is a regular-expression match, unanchored and case-sensitive; a numeric
/// lookup value matches the text of a number (measured). The fixture has no such cells, so this checks
/// the error and the unsupported combination.
#[test]
fn xmatch_regular_expression_mode_errors() {
    let mut engine = excel_fixture_engine();
    for (index, formula) in [
        "=XMATCH(\"(\",A1:A10,3)",
        "=XMATCH(\"alpha\",A1:A10,3,2)",
        "=XMATCH(\"alpha\",A1:A10,3,-2)",
        "=XMATCH(\"zzzz\",A1:A10,3)",
    ]
    .iter()
    .enumerate()
    {
        set_formula(&mut engine, index as u32 + 1, 20, formula);
    }
    engine.evaluate_all().unwrap();
    let expected = [
        ExcelErrorKind::Value,
        ExcelErrorKind::Value,
        ExcelErrorKind::Value,
        ExcelErrorKind::Na,
    ];
    for (row, kind) in (1u32..).zip(expected) {
        match engine.get_cell_value("Sheet1", row, 20) {
            Some(LiteralValue::Error(error)) => assert_eq!(error.kind, kind, "row {row}"),
            other => panic!("row {row}: {other:?}"),
        }
    }
}
