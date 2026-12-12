//! Excel has no negative zero: neither a formula cell nor a function result
//! used inside a formula may carry one.

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::LiteralValue;
use formualizer_parse::parser::parse;

/// Fills column C, rows 1 to 64, with copies of `formula` (`{r}` is the row)
/// over `A = -0.0`, `B = -0.25`, and returns the evaluated engine.
fn filled(formula: &str, family: bool, parallel: bool) -> Engine<TestWorkbook> {
    let mut engine = Engine::new(
        TestWorkbook::new(),
        EvalConfig {
            family_execution: family,
            family_lift: family,
            enable_parallel: parallel,
            ..EvalConfig::default()
        },
    );
    for row in 1..=64 {
        engine
            .set_cell_value("Sheet1", row, 1, LiteralValue::Number(-0.0))
            .unwrap();
        engine
            .set_cell_value("Sheet1", row, 2, LiteralValue::Number(-0.25))
            .unwrap();
        let formula = formula.replace("{r}", &row.to_string());
        engine
            .set_cell_formula("Sheet1", row, 3, parse(&formula).unwrap())
            .unwrap();
    }
    engine.evaluate_all().unwrap();
    engine
}

fn for_each_mode(formula: &str, check: impl Fn(Option<LiteralValue>, &str)) {
    for (family, parallel) in [(false, false), (true, false), (true, true)] {
        let engine = filled(formula, family, parallel);
        for row in [1, 2, 64] {
            check(
                engine.get_cell_value("Sheet1", row, 3),
                &format!("{formula} row={row} family={family} parallel={parallel}"),
            );
        }
    }
}

fn assert_positive_zero(value: Option<LiteralValue>, context: &str) {
    match value {
        Some(LiteralValue::Number(n)) => {
            assert_eq!(n.to_bits(), 0.0_f64.to_bits(), "{context}: {n:?}")
        }
        other => panic!("{context}: expected 0, got {other:?}"),
    }
}

#[test]
fn formula_cells_never_hold_a_negative_zero() {
    for formula in [
        "=ROUND(B{r},0)",
        "=ROUNDDOWN(B{r},0)",
        "=TRUNC(B{r})",
        "=CEILING(B{r},1)",
        "=CEILING.MATH(B{r})",
        "=QUOTIENT(-1,5)",
        "=PRODUCT(-1,0)",
        "=POWER(-1E-200,3)",
        "=AVERAGE(-5E-324,0)",
        "=MAX(A{r})",
        "=MIN(A{r},A{r})",
        "=MEDIAN(A{r})",
        "=SIN(A{r})",
        // Cells and results that pass a stored `-0.0` through.
        "=A{r}",
        "=IF(TRUE,A{r})",
        "=CHOOSE(1,A{r})",
        "=LET(x,A{r},x)",
        "=LAMBDA(x,x)(A{r})",
        "=VLOOKUP(0,A{r}:A{r},1,FALSE)",
        "=INDEX(A{r}:B{r},1,1)",
    ] {
        for_each_mode(formula, assert_positive_zero);
    }
}

#[test]
fn spilled_cells_never_hold_a_negative_zero() {
    for formula in [
        "=ROUND(B1:B3,0)",
        "=POWER({-1E-200;-1E-200;-1E-200},3)",
        "=SORT(A1:A3)",
        "=A1:A3",
    ] {
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        for row in 1..=3 {
            engine
                .set_cell_value("Sheet1", row, 1, LiteralValue::Number(-0.0))
                .unwrap();
            engine
                .set_cell_value("Sheet1", row, 2, LiteralValue::Number(-0.25))
                .unwrap();
        }
        engine
            .set_cell_formula("Sheet1", 1, 3, parse(formula).unwrap())
            .unwrap();
        engine.evaluate_all().unwrap();
        for row in 1..=3 {
            assert_positive_zero(
                engine.get_cell_value("Sheet1", row, 3),
                &format!("{formula} row={row}"),
            );
        }
    }
}

/// The sign of a zero shows in text, so a function result must lose it
/// before another function reads it: this was `-0`.
#[test]
fn nested_function_results_never_pass_on_a_negative_zero() {
    for inner in [
        "ROUND(B{r},0)",
        "PRODUCT(-1,0)",
        "MAX(A{r})",
        "MIN(A{r},A{r})",
        "SIN(A{r})",
        "IFERROR(A{r},1)",
        "ROUND(B{r}:B{r},0)",
        "INDEX(ROUND({-0.25,-0.25},0),1,2)",
    ] {
        for_each_mode(&format!("=TEXT({inner},\"General\")"), |value, context| {
            assert_eq!(value, Some(LiteralValue::Text("0".into())), "{context}");
        });
    }
}

#[test]
fn stored_negative_zero_and_small_negative_results_are_unchanged() {
    for_each_mode("=ROUND(B{r},1)", |value, context| {
        assert_eq!(value, Some(LiteralValue::Number(-0.3)), "{context}");
    });
    let engine = filled("=A{r}", true, false);
    let Some(LiteralValue::Number(stored)) = engine.get_cell_value("Sheet1", 1, 1) else {
        panic!("expected a number");
    };
    assert_eq!(stored.to_bits(), (-0.0_f64).to_bits());
}

#[test]
fn row_chain_formulas_over_stored_negative_zero_publish_positive_zero() {
    for template in ["=D{prev}", "=+D{prev}"] {
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        engine
            .set_cell_value("Sheet1", 1, 4, LiteralValue::Number(-0.0))
            .expect("seed D1");
        for r in 2..=100u32 {
            let formula = template.replace("{prev}", &(r - 1).to_string());
            engine
                .set_cell_formula("Sheet1", r, 4, parse(&formula).expect("parse"))
                .expect("set chain formula");
        }
        engine.evaluate_all().expect("evaluate");
        for r in 2..=100u32 {
            let Some(LiteralValue::Number(n)) = engine.get_cell_value("Sheet1", r, 4) else {
                panic!("{template} row {r}: expected number");
            };
            assert_eq!(
                n.to_bits(),
                0.0_f64.to_bits(),
                "{template} row {r}: expected +0.0, got {n:?}"
            );
        }
    }
}
