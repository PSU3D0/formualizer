#![cfg(feature = "test-support")]

use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_eval::engine::{Engine, EvalConfig, EvaluationBudgets, ScratchResourceBudget};
use formualizer_eval::test_workbook::TestWorkbook;
use formualizer_parse::parse;

const SHEET: &str = "Sheet1";

fn evaluate(engine: &mut Engine<TestWorkbook>, formula: &str) -> LiteralValue {
    engine
        .set_cell_formula(SHEET, 12, 1, parse(formula).unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    engine.get_cell_value(SHEET, 12, 1).unwrap()
}

#[test]
fn omitted_needle_and_blank_select_the_same_reference() {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    for (row, col, value) in [(1, 1, 0.), (1, 2, 11.), (2, 2, 22.)] {
        engine
            .set_cell_value(SHEET, row, col, LiteralValue::Number(value))
            .unwrap();
    }
    for (formula, expected) in [
        ("=XLOOKUP(,A1:A2,B1:B2)", 22.),
        ("=SUM(XLOOKUP(,A1:A2,B1:B2))", 22.),
        ("=SUM(XLOOKUP(,A1:A2,B1:B2,,-1))", 22.),
        ("=ROW(XLOOKUP(,A1:A2,B1:B2,,1))", 2.),
        ("=ROW(XLOOKUP(C1,A1:A2,B1:B2))", 2.),
        ("=SUM(XLOOKUP(0,A1:A2,B1:B2))", 11.),
    ] {
        assert_eq!(
            evaluate(&mut engine, formula),
            LiteralValue::Number(expected),
            "{formula}"
        );
    }
}

#[test]
fn lookup_error_order_agrees_with_error_type() {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    for (formula, expected) in [
        ("=ERROR.TYPE(#GETTING_DATA)", 8.),
        ("=XMATCH(TRUE,{#N/A,#GETTING_DATA},1)", 1.),
        ("=XMATCH(TRUE,{#SPILL!,#GETTING_DATA},1)", 2.),
        ("=XMATCH(TRUE,{#GETTING_DATA,#CALC!},1,-1)", 1.),
        ("=XLOOKUP(TRUE,{#SPILL!,#GETTING_DATA},{9,8},,1)", 8.),
    ] {
        assert_eq!(
            evaluate(&mut engine, formula),
            LiteralValue::Number(expected),
            "{formula}"
        );
    }
}

#[test]
fn xlookup_charges_only_the_projected_output() {
    for (cells, bytes) in [(8, 20), (10, 16), (10, 20)] {
        let budgets = EvaluationBudgets {
            scratch: ScratchResourceBudget {
                materialized_array_cells: Some(cells),
                materialized_array_text_bytes: Some(bytes),
                ..Default::default()
            },
            ..Default::default()
        };
        let mut engine = Engine::new(
            TestWorkbook::new(),
            EvalConfig::default().with_evaluation_budgets(budgets),
        );
        for (row, label) in [(1, "a"), (2, "c")] {
            engine
                .set_cell_value(SHEET, row, 1, LiteralValue::Text(label.into()))
                .unwrap();
        }
        let text = LiteralValue::Text("xx".into());
        for col in 2..=11 {
            engine.set_cell_value(SHEET, 2, col, text.clone()).unwrap();
        }
        let actual = evaluate(&mut engine, r#"=XLOOKUP("b",A1:A2,B1:K2,,1)"#);
        if cells < 10 || bytes < 20 {
            assert!(matches!(actual, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Num));
            assert_eq!(engine.get_cell_value(SHEET, 12, 10), None);
        } else {
            assert_eq!(actual, text);
            assert_eq!(engine.get_cell_value(SHEET, 12, 10), Some(text.clone()));
        }
        let lifted = evaluate(&mut engine, r#"=XLOOKUP({"b";"c"},A1:A2,B1:K2,,1)"#);
        assert_eq!(lifted, text);
        assert_eq!(engine.get_cell_value(SHEET, 13, 1), Some(text));
    }
}
