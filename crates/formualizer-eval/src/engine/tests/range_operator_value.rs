//! A reference built by the range operator is read like any other reference
//! where a value is wanted: `A1:A1:A1*2` is A1 times 2 and `=A1:B2:A1`
//! spills the box, as in Excel, instead of `#REF!`.

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::LiteralValue;
use formualizer_parse::parser::parse;

#[test]
fn range_operator_result_is_read_as_a_value() {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    for (row, col, v) in [
        (1, 1, 11.0),
        (1, 2, 12.0),
        (2, 1, 21.0),
        (2, 2, 22.0),
        (3, 2, 32.0),
    ] {
        engine
            .set_cell_value("Sheet1", row, col, LiteralValue::Number(v))
            .unwrap();
    }
    let formulas = [
        ("=A1:A1:A1*2", 22.0),
        ("=Sheet1!B3:Sheet1!B3+1", 33.0),
        ("=SUM(A1:B2:A1)", 66.0),
        ("=SUM(A1:B2:A1*2)", 132.0),
    ];
    for (i, (formula, _)) in formulas.iter().enumerate() {
        engine
            .set_cell_formula("Sheet1", 10 + i as u32, 8, parse(formula).unwrap())
            .unwrap();
    }
    engine
        .set_cell_formula("Sheet1", 20, 8, parse("=A1:B2:A1").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    for (i, (formula, expected)) in formulas.iter().enumerate() {
        assert_eq!(
            engine.get_cell_value("Sheet1", 10 + i as u32, 8),
            Some(LiteralValue::Number(*expected)),
            "{formula}"
        );
    }
    assert_eq!(
        engine.get_cell_value("Sheet1", 21, 9),
        Some(LiteralValue::Number(22.0)),
        "=A1:B2:A1 spills the 2x2 box"
    );
}
