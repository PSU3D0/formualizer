use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::LiteralValue;
use formualizer_parse::parser::parse;

fn fresh_engine() -> Engine<TestWorkbook> {
    let mut cfg = EvalConfig::default();
    cfg.family_execution = false;
    let mut engine = Engine::new(TestWorkbook::new(), cfg);
    engine.add_sheet("Sheet1").unwrap();
    engine
}

#[test]
fn deleting_a_formula_keeps_the_engine_unevaluated() {
    let mut engine = fresh_engine();
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(10.0))
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=B1+1").unwrap())
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 3, parse("=A1*2").unwrap())
        .unwrap();
    assert!(!engine.graph.dirty_ever_cleared());

    // Replacing a formula with a value tombstones its vertex; no live formula became clean.
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(42.0))
        .unwrap();
    assert!(
        !engine.graph.dirty_ever_cleared(),
        "deleting a formula must not mark the engine as having cleared a dirty flag"
    );
}
