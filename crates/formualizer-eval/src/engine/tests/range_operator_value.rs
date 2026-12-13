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

#[test]
fn range_operator_edits_match_fresh_spills_and_arithmetic() {
    for defer_graph_building in [false, true] {
        for (formula, before, after) in [
            (
                "=Sheet1!A1:Sheet1!B2",
                vec![1., 10., 2., 20.],
                vec![1., 10., 9., 20.],
            ),
            ("=SUM(A1:INDEX(B1:B5,2)*2)", vec![66.], vec![80.]),
        ] {
            let build = |a2| {
                let mut e = Engine::new(
                    TestWorkbook::new(),
                    EvalConfig {
                        defer_graph_building,
                        ..Default::default()
                    },
                );
                for (row, col, value) in [(1, 1, 1.), (1, 2, 10.), (2, 1, a2), (2, 2, 20.)] {
                    e.set_cell_value("Sheet1", row, col, LiteralValue::Number(value))
                        .unwrap();
                }
                e.set_cell_formula("Sheet1", 1, 3, parse(formula).unwrap())
                    .unwrap();
                e.evaluate_all().unwrap();
                e
            };
            let read = |e: &Engine<TestWorkbook>| {
                [(1, 3), (1, 4), (2, 3), (2, 4)]
                    .into_iter()
                    .take(before.len())
                    .map(|(row, col)| match e.get_cell_value("Sheet1", row, col) {
                        Some(LiteralValue::Number(n)) => n,
                        other => panic!("{formula} at ({row},{col}): {other:?}"),
                    })
                    .collect::<Vec<_>>()
            };
            let mut edited = build(2.);
            assert_eq!(read(&edited), before);
            edited
                .set_cell_value("Sheet1", 2, 1, LiteralValue::Number(9.))
                .unwrap();
            edited.evaluate_all().unwrap();
            assert_eq!(
                read(&edited),
                read(&build(9.)),
                "{formula}, deferred={defer_graph_building}"
            );
            assert_eq!(read(&edited), after);
        }
    }
}
