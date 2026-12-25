//! A function result too large for a number, or undefined, is `#NUM!` in Excel.
//! It must never reach a cell or another function as `inf` or `NaN`.

use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

/// Fills column C, rows 1 to 64, with copies of `formula` (`{r}` is the row)
/// over `A = 1E+200`, `B = 1000`, and checks a few of them.
fn for_each_mode(formula: &str, check: impl Fn(Option<LiteralValue>, &str)) {
    for (family, parallel) in [(false, false), (true, false), (true, true)] {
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
                .set_cell_value("Sheet1", row, 1, LiteralValue::Number(1e200))
                .unwrap();
            engine
                .set_cell_value("Sheet1", row, 2, LiteralValue::Number(1000.0))
                .unwrap();
            let formula = formula.replace("{r}", &row.to_string());
            engine
                .set_cell_formula("Sheet1", row, 3, parse(&formula).unwrap())
                .unwrap();
        }
        engine.evaluate_all().unwrap();
        for row in [1, 2, 64] {
            check(
                engine.get_cell_value("Sheet1", row, 3),
                &format!("{formula} row={row} family={family} parallel={parallel}"),
            );
        }
    }
}

fn assert_num_error(value: Option<LiteralValue>, context: &str) {
    match value {
        Some(LiteralValue::Error(error)) => {
            assert_eq!(error.kind, ExcelErrorKind::Num, "{context}")
        }
        other => panic!("{context}: expected #NUM!, got {other:?}"),
    }
}

#[test]
fn non_finite_function_results_are_num_errors() {
    for formula in [
        "=SINH(B{r})",
        "=COSH(-B{r})",
        "=PRODUCT(A{r},A{r})",
        "=SUMSQ(A{r})",
        "=DEVSQ(A{r},B{r})",
        "=STDEV(A{r},B{r})",
        "=SUMXMY2(A{r},B{r})",
        "=SUMX2PY2(A{r},B{r})",
        "=SUMX2MY2(B{r},A{r})",
        "=EFFECT(A{r},3)",
        "=PV(0.1,10000000000,0)",
        "=FV(0.1,10000000000,100)",
        "=NPER(0.5,0,0)",
    ] {
        for_each_mode(formula, assert_num_error);
    }
}

#[test]
fn other_functions_see_the_error() {
    for_each_mode("=IFERROR(SINH(B{r}),-1)", |value, context| {
        assert_eq!(value, Some(LiteralValue::Number(-1.0)), "{context}");
    });
    for_each_mode("=ISERROR(PRODUCT(A{r},A{r}))", |value, context| {
        assert_eq!(value, Some(LiteralValue::Boolean(true)), "{context}");
    });
    for_each_mode("=INDEX(SINH({1000,0}),1,2)", |value, context| {
        assert_eq!(value, Some(LiteralValue::Number(0.0)), "{context}");
    });
    for_each_mode("=INDEX(SINH({1000,0}),1,1)", assert_num_error);
}

#[test]
fn coth_of_a_large_number_is_one() {
    for_each_mode("=COTH(B{r})", |value, context| {
        assert_eq!(value, Some(LiteralValue::Number(1.0)), "{context}");
    });
    for_each_mode("=COTH(-B{r})", |value, context| {
        assert_eq!(value, Some(LiteralValue::Number(-1.0)), "{context}");
    });
}
