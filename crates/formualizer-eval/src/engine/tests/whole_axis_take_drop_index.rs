//! `TAKE` and `DROP` on a whole-column reference, `TAKE` with a count past the array, and `INDEX`
//! with an array of positions. Every expected value was measured in Excel 365 over
//! A1:A10 = 1..10, B1:B10 = 10..100 and C1:C3 = 1..3.

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

/// The `height` by `width` block that `formula` spills from E1.
fn block(formula: &str, height: u32, width: u32) -> Vec<Vec<LiteralValue>> {
    let mut engine = Engine::new(TestWorkbook::default(), EvalConfig::default());
    for row in 1..=10u32 {
        engine
            .set_cell_value("Sheet1", row, 1, LiteralValue::Number(f64::from(row)))
            .unwrap();
        engine
            .set_cell_value(
                "Sheet1",
                row,
                2,
                LiteralValue::Number(f64::from(row) * 10.0),
            )
            .unwrap();
    }
    for row in 1..=3u32 {
        engine
            .set_cell_value("Sheet1", row, 3, LiteralValue::Number(f64::from(row)))
            .unwrap();
    }
    engine
        .set_cell_formula("Sheet1", 1, 5, parse(formula).unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    (1..=height)
        .map(|row| {
            (5..5 + width)
                .map(|column| {
                    engine
                        .get_cell_value("Sheet1", row, column)
                        .unwrap_or(LiteralValue::Empty)
                })
                .collect()
        })
        .collect()
}

fn scalar(formula: &str) -> LiteralValue {
    block(formula, 1, 1).remove(0).remove(0)
}

fn number(value: f64) -> LiteralValue {
    LiteralValue::Number(value)
}

fn error(kind: ExcelErrorKind) -> LiteralValue {
    LiteralValue::Error(formualizer_common::ExcelError::new(kind))
}

fn column(values: &[LiteralValue]) -> Vec<Vec<LiteralValue>> {
    values.iter().map(|value| vec![value.clone()]).collect()
}

#[test]
fn take_past_a_whole_column_takes_the_sheet_height() {
    assert_eq!(scalar("=ROWS(TAKE(A:A,20))"), number(20.0));
    assert_eq!(scalar("=SUM(TAKE(A:A,20))"), number(55.0));
}

#[test]
fn take_negative_count_from_a_whole_column_takes_the_empty_end() {
    assert_eq!(scalar("=SUM(TAKE(A:A,-5))"), number(0.0));
    assert_eq!(scalar("=ROWS(TAKE(A:A,-5))"), number(5.0));
}

#[test]
fn take_counts_past_the_array_are_clamped() {
    assert_eq!(scalar("=ROWS(TAKE(A1:A10,20))"), number(10.0));
    assert_eq!(scalar("=SUM(TAKE({1;2;3},5))"), number(6.0));
    assert_eq!(scalar("=ROWS(TAKE(A1:B3,2,5))"), number(2.0));
    assert_eq!(scalar("=COLUMNS(TAKE(A1:B3,2,5))"), number(2.0));
    assert_eq!(scalar("=COLUMNS(TAKE(A1:B3,2,-5))"), number(2.0));
}

#[test]
fn drop_from_a_whole_column_keeps_the_sheet_height() {
    assert_eq!(scalar("=ROWS(DROP(A:A,5))"), number(1_048_571.0));
    assert_eq!(scalar("=SUM(DROP(A:A,5))"), number(40.0));
    assert_eq!(scalar("=ROWS(DROP(A:A,-1048570))"), number(6.0));
}

#[test]
fn drop_past_the_array_is_calc_error() {
    assert_eq!(
        scalar("=ROWS(DROP(A1:A10,20))"),
        error(ExcelErrorKind::Calc)
    );
}

#[test]
fn index_with_a_range_of_positions_gives_an_array() {
    assert_eq!(scalar("=SUM(INDEX(B1:B10,C1:C3))"), number(60.0));
    assert_eq!(scalar("=SUMPRODUCT(INDEX(B1:B10,C1:C3))"), number(60.0));
    assert_eq!(scalar("=ROWS(INDEX(B1:B10,C1:C3))"), number(3.0));
    assert_eq!(scalar("=SUM(INDEX(B1:B10,{1;3}))"), number(40.0));
    assert_eq!(
        block("=INDEX(B1:B10,C1:C3)", 3, 1),
        column(&[number(10.0), number(20.0), number(30.0)])
    );
    assert_eq!(
        block("=INDEX(A1:B10,C1:C3,2)", 3, 1),
        column(&[number(10.0), number(20.0), number(30.0)])
    );
}

#[test]
fn index_array_positions_keep_the_shape_of_the_positions() {
    assert_eq!(
        block("=INDEX(B1:B10,{1,2;3,4})", 2, 2),
        vec![
            vec![number(10.0), number(20.0)],
            vec![number(30.0), number(40.0)]
        ]
    );
    assert_eq!(
        block("=INDEX(A1:B1,{2,1})", 1, 2),
        vec![vec![number(10.0), number(1.0)]]
    );
    assert_eq!(
        block("=INDEX(A1:B1,1,{2,1})", 1, 2),
        vec![vec![number(10.0), number(1.0)]]
    );
}

#[test]
fn index_row_and_column_positions_broadcast() {
    assert_eq!(
        block("=INDEX(A1:B10,{1;2},{1;2})", 2, 1),
        column(&[number(1.0), number(20.0)])
    );
    assert_eq!(
        block("=INDEX(A1:B10,{1;2},{1,2})", 2, 2),
        vec![
            vec![number(1.0), number(10.0)],
            vec![number(2.0), number(20.0)]
        ]
    );
    assert_eq!(
        block("=INDEX(A1:B10,C1:C3,{1,2,1})", 3, 3),
        vec![
            vec![number(1.0), number(10.0), number(1.0)],
            vec![number(2.0), number(20.0), number(2.0)],
            vec![number(3.0), number(30.0), number(3.0)]
        ]
    );
    assert_eq!(
        block("=INDEX(A1:B10,{1;2;3},{1;2})", 3, 1),
        column(&[number(1.0), number(20.0), error(ExcelErrorKind::Na)])
    );
}

#[test]
fn index_array_position_errors_are_per_element() {
    assert_eq!(
        block("=INDEX(B1:B10,{1;11})", 2, 1),
        column(&[number(10.0), error(ExcelErrorKind::Ref)])
    );
    assert_eq!(
        block("=INDEX(B1:B10,{\"a\";1})", 2, 1),
        column(&[error(ExcelErrorKind::Value), number(10.0)])
    );
    assert_eq!(
        block("=INDEX(A1:B10,{-1;2},1)", 2, 1),
        column(&[error(ExcelErrorKind::Value), number(2.0)])
    );
    assert_eq!(
        block("=INDEX(A1:B10,{1;2},3)", 2, 1),
        column(&[error(ExcelErrorKind::Ref), error(ExcelErrorKind::Ref)])
    );
    assert_eq!(
        block("=INDEX(A1:B10,{1;2})", 2, 1),
        column(&[error(ExcelErrorKind::Ref), error(ExcelErrorKind::Ref)])
    );
    assert_eq!(
        block("=INDEX(A1:B10,{1;2},{1,2,3})", 2, 3),
        vec![
            vec![number(1.0), number(10.0), error(ExcelErrorKind::Ref)],
            vec![number(2.0), number(20.0), error(ExcelErrorKind::Ref)]
        ]
    );
}

#[test]
fn index_zero_in_an_array_gives_the_first_cell_of_the_axis() {
    assert_eq!(
        block("=INDEX(B1:B10,{0;1})", 2, 1),
        column(&[number(10.0), number(10.0)])
    );
    assert_eq!(
        block("=INDEX(B1:B10,{2;0})", 2, 1),
        column(&[number(20.0), number(10.0)])
    );
    assert_eq!(
        block("=INDEX(A1:B10,{0;2},1)", 2, 1),
        column(&[number(1.0), number(2.0)])
    );
    assert_eq!(
        block("=INDEX(A1:B10,{1;2},{0;0})", 2, 1),
        column(&[number(1.0), number(2.0)])
    );
}

#[test]
fn drop_negative_count_from_a_whole_column_keeps_the_sheet_height() {
    assert_eq!(scalar("=ROWS(DROP(A:A,-5))"), number(1_048_571.0));
    assert_eq!(scalar("=SUM(DROP(A:A,-5))"), number(55.0));
    assert_eq!(scalar("=SUM(DROP(A1:A10,-5))"), number(15.0));
    assert_eq!(scalar("=ROWS(DROP(A1:A10,-5))"), number(5.0));
}

#[test]
fn nested_take_and_drop_match_excel() {
    let cases: [(&str, f64); 12] = [
        ("=ROWS(DROP(TAKE(A:A,20),5))", 15.0),
        ("=SUM(DROP(TAKE(A:A,20),5))", 40.0),
        ("=SUM(DROP(TAKE(A:A,-5),2))", 0.0),
        ("=ROWS(TAKE(DROP(A:A,5),3))", 3.0),
        ("=SUM(TAKE(DROP(A:A,5),3))", 21.0),
        ("=SUM(TAKE(DROP(A:A,5),-3))", 0.0),
        ("=SUM(TAKE(DROP(A:A,-5),3))", 6.0),
        ("=SUM(DROP(TAKE(A1:B10,5,2),1,1))", 140.0),
        ("=ROWS(DROP(TAKE(A:A,20),-5))", 15.0),
        ("=SUM(DROP(DROP(A:A,2),3))", 40.0),
        ("=ROWS(TAKE(TAKE(A:A,30),20))", 20.0),
        ("=SUM(TAKE(DROP(A:A,2),20))", 52.0),
    ];
    for (formula, expected) in cases {
        assert_eq!(scalar(formula), number(expected), "{formula}");
    }
}

/// An engine whose column A holds 1, 2 and 3 in A1:A3 and nothing else: three used rows in a
/// column of 1,048,576.
fn engine_with_three_used_rows() -> Engine<TestWorkbook> {
    let mut engine = Engine::new(TestWorkbook::default(), EvalConfig::default());
    for row in 1..=3u32 {
        engine
            .set_cell_value("Sheet1", row, 1, LiteralValue::Number(f64::from(row)))
            .unwrap();
    }
    engine
}

/// The value `formula` gives in a cell of an otherwise empty column C of `engine`.
fn evaluated_value(engine: &mut Engine<TestWorkbook>, formula: &str) -> LiteralValue {
    engine
        .set_cell_formula("Sheet1", 1, 3, parse(formula).unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    engine
        .get_cell_value("Sheet1", 1, 3)
        .unwrap_or(LiteralValue::Empty)
}

#[test]
fn nested_take_over_a_whole_column_reads_only_used_rows_and_keeps_excel_values() {
    // Results of the current engine reported with the request, which Excel gives too: the nested
    // TAKE is 5, the TAKE of the sheet height keeps 1,048,576 rows.
    let cases: [(&str, f64); 6] = [
        ("=SUM(TAKE(TAKE(A:A,1048576),-1048575))", 5.0),
        ("=SUM(TAKE(A:A,2))", 3.0),
        ("=ROWS(TAKE(A:A,1048576))", 1_048_576.0),
        ("=ROWS(TAKE(TAKE(A:A,1048576),-1048575))", 1_048_575.0),
        ("=SUM(DROP(A:A,1))", 5.0),
        ("=ROWS(DROP(A:A,1))", 1_048_575.0),
    ];
    let mut failures: Vec<String> = Vec::new();
    for (formula, expected) in cases {
        let mut engine = engine_with_three_used_rows();
        crate::traits::RANGE_MATERIALIZED_CELLS.with(|cells| cells.set(0));
        crate::engine::range_view::range_work::begin();
        let value = evaluated_value(&mut engine, formula);
        let work = crate::engine::range_view::range_work::take();
        let materialized_cells = crate::traits::RANGE_MATERIALIZED_CELLS.with(|cells| cells.get());
        if value != number(expected) {
            failures.push(format!("{formula}: {value:?}, expected {expected}"));
        }
        // No view is copied into a dense array: ROWS of a lazy view reads its dimensions.
        if materialized_cells > 64 {
            failures.push(format!(
                "{formula}: materialized {materialized_cells} cells"
            ));
        }
        // Only the rows the sheet stores are walked (a handful, counted once per walk); the
        // blank rows below them are never visited one by one. A dense copy of the column is
        // walked row by row: 1,048,575 rows or more.
        if work.segment_rows > 64 {
            failures.push(format!("{formula}: walked {} rows", work.segment_rows));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[test]
fn take_and_drop_of_a_reference_return_a_sheet_backed_view() {
    let engine = engine_with_three_used_rows();
    let interpreter = crate::interpreter::Interpreter::new(&engine, "Sheet1");
    let cases: [(&str, (usize, usize)); 7] = [
        ("=TAKE(A:A,1048576)", (1_048_576, 1)),
        ("=TAKE(A:A,2)", (2, 1)),
        ("=TAKE(TAKE(A:A,1048576),-1048575)", (1_048_575, 1)),
        ("=DROP(A:A,1)", (1_048_575, 1)),
        ("=TAKE(A1:B10,-4,1)", (4, 1)),
        ("=TAKE(2:2,,3)", (1, 3)),
        ("=DROP(2:2,,1)", (1, 16_383)),
    ];
    let mut failures: Vec<String> = Vec::new();
    for (formula, expected_dimensions) in cases {
        match interpreter.evaluate_ast(&parse(formula).unwrap()) {
            Ok(crate::traits::CalcValue::Range(view))
                if view.is_sheet_backed() && view.dims() == expected_dimensions => {}
            Ok(crate::traits::CalcValue::Range(view)) => failures.push(format!(
                "{formula}: sheet backed {}, dimensions {:?}",
                view.is_sheet_backed(),
                view.dims()
            )),
            other => failures.push(format!("{formula}: not a range view: {other:?}")),
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}
