//! One environment frame per LAMBDA call and one plan per closure: results
//! are those of the call path that built a frame per parameter and planned the
//! body on every call.

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::LiteralValue;
use formualizer_parse::parser::parse;

fn eval(formula: &str) -> LiteralValue {
    let mut engine = Engine::new(TestWorkbook::default(), EvalConfig::default());
    engine
        .set_cell_formula("Sheet1", 1, 1, parse(formula).unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    engine
        .get_cell_value("Sheet1", 1, 1)
        .unwrap_or(LiteralValue::Empty)
}

fn number(formula: &str) -> f64 {
    match eval(formula) {
        LiteralValue::Number(value) => value,
        LiteralValue::Int(value) => value as f64,
        other => panic!("{formula}: {other:?}"),
    }
}

#[test]
fn parameter_names_match_in_any_case() {
    assert_eq!(number("=REDUCE(0,SEQUENCE(10),LAMBDA(Acc,X,acc+x))"), 55.0);
    assert_eq!(number("=REDUCE(0,SEQUENCE(10),LAMBDA(acc,x,ACC+X))"), 55.0);
}

#[test]
fn a_body_with_a_branch_is_planned_once_and_gives_every_call_its_own_value() {
    // The plan is made on the first call; later calls take other branches.
    assert_eq!(
        number("=SUM(SCAN(0,SEQUENCE(10),LAMBDA(a,x,IF(x>5,a+x*2,a))))"),
        // running totals: 0,0,0,0,0,12,26,42,60,80
        220.0
    );
    assert_eq!(
        number("=REDUCE(0,SEQUENCE(10),LAMBDA(a,x,IF(x>5,a+x*2,a)))"),
        80.0
    );
}

#[test]
fn an_inner_parameter_shadows_an_outer_one() {
    assert_eq!(
        number("=SUM(MAP(SEQUENCE(3),LAMBDA(x,REDUCE(0,SEQUENCE(x),LAMBDA(x,y,x+y)))))"),
        // x is shadowed inside the inner call: 1, 3, 6
        10.0
    );
}

#[test]
fn a_closure_keeps_its_captured_names() {
    assert_eq!(
        number("=LET(k,10,f,LAMBDA(a,x,a+x*k),REDUCE(0,SEQUENCE(4),f))"),
        100.0
    );
    // Two closures from one LAMBDA text capture different values.
    assert_eq!(
        number(
            "=LET(make,LAMBDA(k,LAMBDA(x,x*k)),SUM(MAP(SEQUENCE(3),make(2)))+SUM(MAP(SEQUENCE(3),make(5))))"
        ),
        12.0 + 30.0
    );
}

#[test]
fn a_callable_passed_as_a_parameter_is_still_called() {
    assert_eq!(number("=LAMBDA(f,f(3))(LAMBDA(x,x*2))"), 6.0);
}

#[test]
fn a_missing_or_extra_argument_is_still_an_error() {
    assert!(matches!(
        eval("=LAMBDA(x,y,x+y)(1,2,3)"),
        LiteralValue::Error(_)
    ));
    assert!(matches!(
        eval("=LAMBDA(x,x,x+1)(1,2)"),
        LiteralValue::Error(_)
    ));
}

#[test]
fn an_omitted_argument_is_still_seen_as_omitted() {
    assert_eq!(number("=LAMBDA(x,y,IF(ISOMITTED(y),x,x+y))(5,)"), 5.0);
    assert_eq!(number("=LAMBDA(x,y,IF(ISOMITTED(y),x,x+y))(5,2)"), 7.0);
}
