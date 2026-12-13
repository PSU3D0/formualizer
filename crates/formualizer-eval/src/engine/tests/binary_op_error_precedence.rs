//! Binary operators apply Excel's left-to-right error precedence even when
//! the right operand fails to evaluate (for example an undefined name).

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

fn error_kind(formula: &str) -> Option<ExcelErrorKind> {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    engine
        .set_cell_formula("Sheet1", 1, 1, parse(formula).unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    match engine.get_cell_value("Sheet1", 1, 1) {
        Some(LiteralValue::Error(e)) => Some(e.kind),
        _ => None,
    }
}

#[test]
fn left_error_precedes_an_undefined_right_name() {
    assert_eq!(error_kind("=#N/A=Undefined"), Some(ExcelErrorKind::Na));
    assert_eq!(error_kind("=#DIV/0!+Undefined"), Some(ExcelErrorKind::Div));
    assert_eq!(error_kind("=(1/0)-Undefined"), Some(ExcelErrorKind::Div));
    assert_eq!(
        error_kind("=#VALUE!&Undefined"),
        Some(ExcelErrorKind::Value)
    );
}

#[test]
fn right_failure_still_surfaces_when_the_left_is_not_an_error() {
    assert_eq!(error_kind("=Undefined=#N/A"), Some(ExcelErrorKind::Name));
    assert_eq!(error_kind("=1+Undefined"), Some(ExcelErrorKind::Name));
    assert_eq!(error_kind("=#N/A=#DIV/0!"), Some(ExcelErrorKind::Na));
    assert_eq!(error_kind("=1+2"), None);
}
