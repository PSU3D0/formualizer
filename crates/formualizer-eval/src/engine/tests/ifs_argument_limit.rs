//! `IFS` takes at most 127 condition/value pairs (254 arguments), Excel's
//! limit. A longer call is `#VALUE!`, as `NPV` over 255 arguments is, so the
//! nested evaluation of the pairs is at most 127 levels deep.

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

fn eval(formula: &str) -> LiteralValue {
    eval_at(formula, 1)
}

/// The value of column A, row `row`, after `formula` is set in A1.
fn eval_at(formula: &str, row: u32) -> LiteralValue {
    let formula = formula.to_owned();
    // A small stack: the pairs are evaluated by nested calls.
    std::thread::Builder::new()
        .stack_size(1 << 20)
        .spawn(move || {
            let mut engine = Engine::new(TestWorkbook::default(), EvalConfig::default());
            engine
                .set_cell_formula("Sheet1", 1, 1, parse(&formula).unwrap())
                .unwrap();
            engine.evaluate_all().unwrap();
            engine
                .get_cell_value("Sheet1", row, 1)
                .unwrap_or(LiteralValue::Empty)
        })
        .unwrap()
        .join()
        .unwrap()
}

/// `IFS(FALSE,1,FALSE,2,...)` with `pairs` pairs; the last condition is
/// `last` and its value 99.
fn ifs(pairs: usize, first: &str, last: &str) -> String {
    let mut arguments = Vec::new();
    for pair in 0..pairs {
        let condition = match pair {
            0 => first,
            p if p + 1 == pairs => last,
            _ => "FALSE",
        };
        arguments.push(format!(
            "{condition},{}",
            if pair + 1 == pairs { 99 } else { pair + 1 }
        ));
    }
    format!("=IFS({})", arguments.join(","))
}

fn is_error(value: &LiteralValue, kind: ExcelErrorKind) -> bool {
    matches!(value, LiteralValue::Error(error) if error.kind == kind)
}

#[test]
fn the_longest_call_evaluates() {
    assert_eq!(eval(&ifs(127, "FALSE", "TRUE")), LiteralValue::Number(99.0));
    assert!(is_error(
        &eval(&ifs(127, "FALSE", "FALSE")),
        ExcelErrorKind::Na
    ));
}

#[test]
fn one_pair_more_is_a_value_error() {
    assert!(is_error(
        &eval(&ifs(128, "FALSE", "TRUE")),
        ExcelErrorKind::Value
    ));
    // The limit is on the call, not on how far the conditions are read.
    assert!(is_error(
        &eval(&ifs(128, "TRUE", "TRUE")),
        ExcelErrorKind::Value
    ));
}

#[test]
fn a_long_call_nested_in_another_is_a_value_error() {
    let long = ifs(200, "FALSE", "FALSE");
    let formula = format!("=SUM({},1)", &long[1..]);
    assert!(is_error(&eval(&formula), ExcelErrorKind::Value));
}

#[test]
fn an_array_condition_in_a_long_call_is_a_value_error() {
    assert!(is_error(
        &eval(&ifs(128, "{TRUE;FALSE}", "TRUE")),
        ExcelErrorKind::Value
    ));
}

#[test]
fn an_array_condition_in_the_longest_call_selects_elementwise() {
    // The first condition is an array, so the 126 pairs after it are the
    // elementwise continuation.
    let formula = ifs(127, "{TRUE;FALSE}", "TRUE");
    assert_eq!(eval_at(&formula, 1), LiteralValue::Number(1.0));
    assert_eq!(eval_at(&formula, 2), LiteralValue::Number(99.0));
}
