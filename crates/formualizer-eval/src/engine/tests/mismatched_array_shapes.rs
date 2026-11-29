//! Elementwise operators over arrays of different sizes, and SUMPRODUCT's
//! argument sizes. Excel sizes an operator's result to the larger extent on
//! each axis, repeats a single row or column and fills positions an operand
//! does not reach with `#N/A`; SUMPRODUCT requires every argument to be the
//! same size. Expected values were measured in Excel 16 on the same grid.

use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;

/// A1:A3 = 1, 2, 3; B1:B2 = 10, 20; C1:C3 = 5, 6, 7.
fn build() -> Engine<TestWorkbook> {
    let mut e = Engine::new(TestWorkbook::default(), EvalConfig::default());
    for (col, values) in [
        (1, &[1.0, 2.0, 3.0][..]),
        (2, &[10.0, 20.0]),
        (3, &[5.0, 6.0, 7.0]),
    ] {
        for (i, v) in values.iter().enumerate() {
            e.set_cell_value("Sheet1", i as u32 + 1, col, LiteralValue::Number(*v))
                .unwrap();
        }
    }
    e
}

enum Want {
    N(f64),
    E(ExcelErrorKind),
}

#[test]
fn operators_pad_and_sumproduct_requires_equal_sizes() {
    use Want::*;
    let cases = [
        ("=SUMPRODUCT(A1:A3,B1:B2)", E(ExcelErrorKind::Value)),
        ("=SUMPRODUCT(A1:A3*B1:B2)", E(ExcelErrorKind::Na)),
        ("=SUMPRODUCT(A1:A2,B1:C1)", E(ExcelErrorKind::Value)),
        ("=SUMPRODUCT(A1:A3,C1:C3)", N(38.0)),
        ("=SUMPRODUCT(A1:A3)", N(6.0)),
        ("=SUMPRODUCT(A1:A3,2)", E(ExcelErrorKind::Value)),
        ("=SUM(A1:A3*B1:B2)", E(ExcelErrorKind::Na)),
        ("=ROWS(A1:A3+B1:B2)", N(3.0)),
        ("=INDEX(A1:A3+B1:B2,3)", E(ExcelErrorKind::Na)),
        ("=INDEX(A1:A3+B1:B2,2)", N(22.0)),
        ("=SUM(IFERROR(A1:A3+B1:B2,0))", N(33.0)),
        ("=SUM(IFERROR({1;2;3}+{10;20},0))", N(33.0)),
        ("=SUM(A1:A3+B1:C1)", N(57.0)),
        ("=SUM(A1:A2+B1)", N(23.0)),
        // Reversed corners read as the rectangle they span.
        ("=SUM(A3:A1)", N(6.0)),
        ("=SUM($A$3:A1)", N(6.0)),
        ("=ROWS(C3:A1)", N(3.0)),
    ];
    let mut e = build();
    for (i, (formula, _)) in cases.iter().enumerate() {
        e.set_cell_formula("Sheet1", 10 + i as u32, 8, parse(formula).unwrap())
            .unwrap();
    }
    e.evaluate_all().unwrap();
    for (i, (formula, want)) in cases.iter().enumerate() {
        let got = e
            .get_cell_value("Sheet1", 10 + i as u32, 8)
            .unwrap_or(LiteralValue::Empty);
        let ok = match (&got, want) {
            (LiteralValue::Number(a), N(b)) => a == b,
            (LiteralValue::Int(a), N(b)) => *a as f64 == *b,
            (LiteralValue::Error(a), E(k)) => a.kind == *k,
            _ => false,
        };
        assert!(ok, "{formula}: got {got:?}");
    }
}
