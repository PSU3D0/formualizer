//! Scalar-parameter functions lift elementwise over multi-cell arguments.
//!
//! Excel evaluates `ABS(A1:A2)` inside `SUMPRODUCT` as `{ABS(A1);ABS(A2)}`.
//! Before lifting, the scalar parameter took the range's first cell (`LEN`)
//! or failed (`ABS`), so `SUMPRODUCT(--(LEN(A1:A3)<>0))` counted one cell.

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

/// A1:A3 = 1, -2, "x"; B1:B2 = 3, 4; the formula in D1.
fn eval(formula: &str) -> LiteralValue {
    let mut engine = Engine::new(TestWorkbook::default(), EvalConfig::default());
    engine.add_sheet("Sheet1").ok();
    for (row, value) in [
        LiteralValue::Number(1.0),
        LiteralValue::Number(-2.0),
        LiteralValue::Text("x".into()),
    ]
    .into_iter()
    .enumerate()
    {
        engine
            .set_cell_value("Sheet1", row as u32 + 1, 1, value)
            .unwrap();
    }
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(3.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 2, 2, LiteralValue::Number(4.0))
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 4, parse(formula).unwrap())
        .unwrap();
    engine
        .evaluate_cell("Sheet1", 1, 4)
        .unwrap()
        .unwrap_or(LiteralValue::Empty)
}

fn number(formula: &str) -> f64 {
    match eval(formula) {
        LiteralValue::Number(n) => n,
        LiteralValue::Int(i) => i as f64,
        other => panic!("{formula}: expected a number, got {other:?}"),
    }
}

#[test]
fn numeric_function_lifts_over_a_range_inside_sumproduct() {
    assert_eq!(number("=SUMPRODUCT(ABS(A1:A2),B1:B2)"), 11.0);
    assert_eq!(number("=SUM(ABS(A1:A2))"), 3.0);
    assert_eq!(number("=SUMPRODUCT(ROUND(A1:A2*1.25,0))"), -2.0);
}

#[test]
fn text_function_lifts_over_every_cell_not_the_first() {
    assert_eq!(number("=SUMPRODUCT(--(LEN(A1:A3)<>0))"), 3.0);
    assert_eq!(number("=SUMPRODUCT(LEN(A1:A3))"), 4.0);
}

#[test]
fn lifted_result_has_the_shape_of_the_argument() {
    assert_eq!(number("=ROWS(ABS(A1:A2))"), 2.0);
    assert_eq!(number("=COLUMNS(LEN({\"a\",\"bb\",\"ccc\"}))"), 3.0);
    assert_eq!(number("=INDEX(LEN({\"a\",\"bb\",\"ccc\"}),1,3)"), 3.0);
}

#[test]
fn shapes_broadcast_and_a_short_argument_gives_na() {
    // One column against one row: every pairing.
    assert_eq!(number("=SUM(POWER({1;2},{1,2}))"), 8.0);
    // A shorter argument on a multi-cell axis: #N/A at the missing element.
    match eval("=INDEX(POWER({1,2,3},{1,2}),1,3)") {
        LiteralValue::Error(e) => assert_eq!(e.kind, ExcelErrorKind::Na),
        other => panic!("expected #N/A, got {other:?}"),
    }
}

#[test]
fn errors_stay_per_element() {
    // ABS("x") is #VALUE!; the other elements are unaffected.
    assert_eq!(number("=SUMPRODUCT(IFERROR(ABS(A1:A3),0))"), 3.0);
}

#[test]
fn single_cell_arguments_are_not_lifted() {
    assert_eq!(number("=ABS(A2)"), 2.0);
    assert_eq!(number("=LEN(A1:A1)"), 1.0);
}
