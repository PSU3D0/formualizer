//! IFS over arrays, blanks in array results, and INDEX with one position. Expected results are from Excel 16.0.20527.
use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::ExcelErrorKind;
use formualizer_parse::{LiteralValue, parser::parse};

/// A1:A8 holds 1, 3, 5 ... 15. B1:B8 holds ten times that. C1:C3 holds 10, 20.5 and a blank.
fn calculate(formula: &str) -> LiteralValue {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    for row in 1..=8u32 {
        let value = f64::from(row * 2 - 1);
        for (column, factor) in [(1, 1.0), (2, 10.0)] {
            engine
                .set_cell_value("Sheet1", row, column, LiteralValue::Number(value * factor))
                .unwrap();
        }
    }
    for (row, value) in [(1, 10.0), (2, 20.5)] {
        engine
            .set_cell_value("Sheet1", row, 3, LiteralValue::Number(value))
            .unwrap();
    }
    engine
        .set_cell_formula("Sheet1", 20, 5, parse(formula).unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    engine.get_cell_value("Sheet1", 20, 5).unwrap()
}

fn number(formula: &str) -> f64 {
    match calculate(formula) {
        LiteralValue::Number(value) => value,
        LiteralValue::Int(value) => value as f64,
        other => panic!("{formula}: expected a number, got {other:?}"),
    }
}

fn error(formula: &str) -> ExcelErrorKind {
    match calculate(formula) {
        LiteralValue::Error(error) => error.kind,
        other => panic!("{formula}: expected an error, got {other:?}"),
    }
}

#[test]
fn ifs_selects_each_element() {
    for (formula, expected) in [
        ("=SUM(IFS(A1:A8>5,1,TRUE,0))", 5.0),
        ("=SUM(IFS(A1:A8>5,A1:A8,TRUE,0))", 55.0),
        ("=SUM(IFS(A1:A8>10,A1:A8*2,A1:A8>5,A1:A8,TRUE,1))", 97.0),
        (
            "=SUM(IFS(A1:A8>12,1,A1:A8>8,10,A1:A8>4,100,TRUE,1000))",
            2222.0,
        ),
        ("=SUM(IFS(FALSE,9,A1:A8>5,1,TRUE,0))", 5.0),
        ("=SUM(IFS(TRUE,A1:A8,A1:A8>5,1))", 64.0),
        ("=SUM(IFS(A1:A8>0,A1:A8,1/0,5))", 64.0),
        ("=COUNT(IFS(A1:A8>5,1))", 5.0),
        ("=SUM(IFS(A1:A1>0,A1:A8,TRUE,0))", 64.0),
        ("=SUM(IFERROR(IFS(A1:A8>5,1),0))", 5.0),
    ] {
        assert_eq!(number(formula), expected, "{formula}");
    }
}

#[test]
fn ifs_keeps_the_error_of_an_element() {
    assert_eq!(error("=SUM(IFS(A1:A8>5,1))"), ExcelErrorKind::Na);
    assert_eq!(error("=SUM(IFS(A1:A8>5,1,1/0,5))"), ExcelErrorKind::Div);
    assert_eq!(error("=SUM(IFS(A1:A8>5,1/0,TRUE,0))"), ExcelErrorKind::Div);
    assert_eq!(error("=IFS(FALSE,1)"), ExcelErrorKind::Na);
    assert_eq!(error("=IFS(\"x\",1,TRUE,2)"), ExcelErrorKind::Value);
}

#[test]
fn ifs_still_selects_a_reference() {
    assert_eq!(number("=SUM(A1:IFS(FALSE,A2,TRUE,A3))"), 9.0);
    assert_eq!(number("=IFS(FALSE,1/0,TRUE,3)"), 3.0);
}

#[test]
fn index_over_a_table_needs_both_positions() {
    for formula in [
        "=INDEX(A1:B8,3)",
        "=SUM(INDEX(A1:B8,3))",
        "=SUM(INDEX(A1:B8,0))",
        "=INDEX(A:B,3)",
    ] {
        assert_eq!(error(formula), ExcelErrorKind::Ref, "{formula}");
    }
    for (formula, expected) in [
        ("=SUM(INDEX(A1:B8,3,))", 55.0),
        ("=SUM(INDEX(A1:B8,3,0))", 55.0),
        ("=INDEX(A1:A8,3)", 5.0),
        ("=INDEX(A:A,3)", 5.0),
        ("=INDEX(A1:B1,2)", 10.0),
        ("=INDEX({1,2;3,4},2,1)", 3.0),
        ("=SUM(INDEX({1,2;3,4},2))", 7.0),
        ("=SUM(INDEX({1,2;3,4},0))", 10.0),
        ("=INDEX(A1:A8*1,3)", 5.0),
    ] {
        assert_eq!(number(formula), expected, "{formula}");
    }
}

#[test]
fn a_blank_selected_into_an_array_is_zero() {
    let average = 30.5 / 3.0;
    for (formula, expected) in [
        ("=AVERAGE(IF(A1:A3>0,C1:C3,1))", average),
        ("=AVERAGE(IFS(A1:A3>0,C1:C3,TRUE,1))", average),
        ("=AVERAGE(IFERROR(C1:C3,1))", average),
        ("=AVERAGE(IFNA(C1:C3,1))", average),
        ("=MIN(IF(A1:A3>0,C1:C3,1))", 0.0),
        ("=COUNT(IF(A1:A3>99,1,C1:C3))", 3.0),
        ("=COUNT(IF(A1:A3>0,C3))", 3.0),
        ("=SUM((IF(A1:A3>0,C1:C3,1)=\"\")*1)", 0.0),
        ("=SUM((IF(A1:A3>0,C1:C3,1)=0)*1)", 1.0),
        ("=COUNT(IFERROR(C1:C3,1/0))", 3.0),
    ] {
        assert_eq!(number(formula), expected, "{formula}");
    }
}

#[test]
fn a_range_returned_whole_keeps_its_blanks() {
    for formula in [
        "=COUNT(IF(TRUE,C1:C3))",
        "=COUNT(IFS(TRUE,C1:C3))",
        "=COUNT(INDEX(C1:D3,0,1))",
    ] {
        assert_eq!(number(formula), 2.0, "{formula}");
    }
}
