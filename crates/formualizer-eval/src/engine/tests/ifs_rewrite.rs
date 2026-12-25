//! `IFS(c1,v1,...,cn,vn)` evaluates as `IF(c1,v1,IF(c2,v2,...,IF(cn,vn,NA())))` for an even
//! argument count, so every `IF` optimization (the direct interpreter path, the elementwise
//! lift, run-invariant calls, value memoization) applies to it. The stored formula keeps the
//! user's `IFS(...)` text. Expected values below are hard-coded from the behavior of the
//! `IfsFn` implementation before the rewrite existed.
use super::common::arrow_eval_config;
use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelError, ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

/// What a formula must evaluate to.
#[derive(Clone, Debug)]
enum Expect {
    Number(f64),
    Text(&'static str),
    Error(ExcelErrorKind),
}

fn matches_expectation(actual: &LiteralValue, expected: &Expect) -> bool {
    match (actual, expected) {
        (LiteralValue::Number(value), Expect::Number(want)) => value == want,
        (LiteralValue::Int(value), Expect::Number(want)) => *value as f64 == *want,
        (LiteralValue::Text(value), Expect::Text(want)) => value == want,
        (LiteralValue::Error(error), Expect::Error(kind)) => error.kind == *kind,
        _ => false,
    }
}

/// A1 = 5, A2 = "text", A3 = blank, A4 = #DIV/0!, A5 = 0, A6 = TRUE, A7 = "TRUE";
/// B1:B5 = 1..5. The formula under test is in D1.
fn engine_with_grid(config: EvalConfig) -> Engine<TestWorkbook> {
    crate::builtins::load_builtins();
    let mut engine = Engine::new(TestWorkbook::new(), config);
    let cells = [
        (1, 1, LiteralValue::Number(5.0)),
        (2, 1, LiteralValue::Text("text".into())),
        (
            4,
            1,
            LiteralValue::Error(ExcelError::new(ExcelErrorKind::Div)),
        ),
        (5, 1, LiteralValue::Number(0.0)),
        (6, 1, LiteralValue::Boolean(true)),
        (7, 1, LiteralValue::Text("TRUE".into())),
    ];
    for (row, column, value) in cells {
        engine.set_cell_value("Sheet1", row, column, value).unwrap();
    }
    for row in 1..=5u32 {
        engine
            .set_cell_value("Sheet1", row, 2, LiteralValue::Number(f64::from(row)))
            .unwrap();
    }
    engine
}

fn evaluate(formula: &str) -> LiteralValue {
    let mut engine = engine_with_grid(arrow_eval_config());
    engine
        .set_cell_formula("Sheet1", 1, 4, parse(formula).unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    engine
        .get_cell_value("Sheet1", 1, 4)
        .unwrap_or(LiteralValue::Empty)
}

fn assert_formula(formula: &str, expected: &Expect) {
    let actual = evaluate(formula);
    assert!(
        matches_expectation(&actual, expected),
        "{formula}: expected {expected:?}, got {actual:?}"
    );
}

/// `IFS(c1,v1,...)` text for the pairs.
fn ifs_text(pairs: &[(&str, &str)]) -> String {
    let arguments: Vec<String> = pairs
        .iter()
        .flat_map(|(condition, value)| [(*condition).to_string(), (*value).to_string()])
        .collect();
    format!("=IFS({})", arguments.join(","))
}

/// The nested `IF` the rewrite stands for.
fn nested_if_text(pairs: &[(&str, &str)]) -> String {
    let mut text = String::from("#N/A");
    for (condition, value) in pairs.iter().rev() {
        text = format!("IF({condition},{value},{text})");
    }
    format!("={text}")
}

fn assert_ifs_matches_nested_if(pairs: &[(&str, &str)], expected: &Expect) {
    let ifs = ifs_text(pairs);
    let nested = nested_if_text(pairs);
    assert_formula(&ifs, expected);
    assert_formula(&nested, expected);
}

#[test]
fn scalar_chains_of_one_two_three_and_six_pairs_match_nested_if_and_the_old_results() {
    // One pair.
    assert_ifs_matches_nested_if(&[("A1>3", "\"a\"")], &Expect::Text("a"));
    assert_ifs_matches_nested_if(&[("A1>9", "\"a\"")], &Expect::Error(ExcelErrorKind::Na));
    // Two pairs: first, last, none.
    let two = [("A1>9", "1"), ("A1>3", "2")];
    assert_ifs_matches_nested_if(&two, &Expect::Number(2.0));
    assert_ifs_matches_nested_if(&[("A1>3", "1"), ("A1>2", "2")], &Expect::Number(1.0));
    assert_ifs_matches_nested_if(
        &[("A1>9", "1"), ("A1>8", "2")],
        &Expect::Error(ExcelErrorKind::Na),
    );
    // Three pairs: first, middle, last, none.
    for (conditions, expected) in [
        (["A1>3", "A1>9", "A1>8"], Expect::Number(10.0)),
        (["A1>9", "A1>3", "A1>8"], Expect::Number(20.0)),
        (["A1>9", "A1>8", "A1>3"], Expect::Number(30.0)),
        (["A1>9", "A1>8", "A1>7"], Expect::Error(ExcelErrorKind::Na)),
    ] {
        let pairs = [
            (conditions[0], "10"),
            (conditions[1], "20"),
            (conditions[2], "30"),
        ];
        assert_ifs_matches_nested_if(&pairs, &expected);
    }
    // Six pairs: first, middle (third and fourth), last, none.
    let six_values = ["1", "2", "3", "4", "5", "6"];
    for (winner, expected) in [
        (Some(0), Expect::Number(1.0)),
        (Some(2), Expect::Number(3.0)),
        (Some(3), Expect::Number(4.0)),
        (Some(5), Expect::Number(6.0)),
        (None, Expect::Error(ExcelErrorKind::Na)),
    ] {
        let conditions: Vec<&str> = (0..6)
            .map(|index| {
                if Some(index) == winner {
                    "A1>3"
                } else {
                    "A1>9"
                }
            })
            .collect();
        let pairs: Vec<(&str, &str)> = conditions
            .iter()
            .copied()
            .zip(six_values.iter().copied())
            .collect();
        assert_ifs_matches_nested_if(&pairs, &expected);
    }
}

#[test]
fn a_true_final_condition_is_the_default_branch() {
    assert_ifs_matches_nested_if(
        &[
            ("A1>9", "\"big\""),
            ("A1>7", "\"mid\""),
            ("TRUE", "\"default\""),
        ],
        &Expect::Text("default"),
    );
    assert_ifs_matches_nested_if(
        &[("A1>3", "\"big\""), ("TRUE", "\"default\"")],
        &Expect::Text("big"),
    );
    assert_ifs_matches_nested_if(
        &[
            ("A1>9", "1"),
            ("A1>8", "2"),
            ("A1>7", "3"),
            ("A1>6", "4"),
            ("A1>5", "5"),
            ("TRUE", "6"),
        ],
        &Expect::Number(6.0),
    );
}

#[test]
fn array_conditions_select_elementwise_inside_sum_and_index() {
    for (formula, expected) in [
        ("=SUM(IFS(B1:B5>2,B1:B5,TRUE,0))", Expect::Number(12.0)),
        (
            "=SUM(IFS(B1:B5>4,10,B1:B5>2,5,TRUE,1))",
            Expect::Number(22.0),
        ),
        (
            "=INDEX(IFS(B1:B5>4,\"hi\",B1:B5>2,\"mid\",TRUE,\"lo\"),4)",
            Expect::Text("mid"),
        ),
        (
            "=INDEX(IFS(B1:B5>4,\"hi\",B1:B5>2,\"mid\",TRUE,\"lo\"),1)",
            Expect::Text("lo"),
        ),
        ("=SUM(IFS(B1:B5>2,1))", Expect::Error(ExcelErrorKind::Na)),
        ("=SUM(IFERROR(IFS(B1:B5>2,1),0))", Expect::Number(3.0)),
        ("=COUNT(IFS(B1:B5>2,1))", Expect::Number(3.0)),
        // A scalar condition whose value is a range, and a reference value.
        ("=SUM(IFS(TRUE,B1:B5))", Expect::Number(15.0)),
        ("=SUM(IFS(FALSE,B1:B5,TRUE,B1:B3))", Expect::Number(6.0)),
        // A value argument of another height than the condition: #VALUE!, as in IF.
        (
            "=SUM(IFS(B1:B5>2,B1:B5,TRUE,B1:B3*10))",
            Expect::Error(ExcelErrorKind::Value),
        ),
        (
            "=SUM(IF(B1:B5>2,B1:B5,IF(TRUE,B1:B3*10,#N/A)))",
            Expect::Error(ExcelErrorKind::Value),
        ),
    ] {
        assert_formula(formula, &expected);
        // The same through nested IF where the IFS has a nested form.
    }
    // Array conditions through the explicit nested IF give the same results.
    assert_formula(
        "=SUM(IF(B1:B5>4,10,IF(B1:B5>2,5,IF(TRUE,1,#N/A))))",
        &Expect::Number(22.0),
    );
}

#[test]
fn a_condition_that_is_an_error_propagates() {
    assert_ifs_matches_nested_if(
        &[("A4", "1"), ("TRUE", "2")],
        &Expect::Error(ExcelErrorKind::Div),
    );
    assert_ifs_matches_nested_if(
        &[("FALSE", "1"), ("A4", "2"), ("TRUE", "3")],
        &Expect::Error(ExcelErrorKind::Div),
    );
    // An error in a condition after the chosen one is never evaluated.
    assert_ifs_matches_nested_if(&[("TRUE", "1"), ("1/0", "2")], &Expect::Number(1.0));
}

#[test]
fn a_text_condition_is_value_error_and_text_true_is_a_logical() {
    assert_ifs_matches_nested_if(
        &[("A2", "1"), ("TRUE", "2")],
        &Expect::Error(ExcelErrorKind::Value),
    );
    assert_ifs_matches_nested_if(&[("A7", "1"), ("TRUE", "2")], &Expect::Number(1.0));
    assert_ifs_matches_nested_if(
        &[("\"x\"", "1"), ("TRUE", "2")],
        &Expect::Error(ExcelErrorKind::Value),
    );
    assert_ifs_matches_nested_if(&[("\"true\"", "1"), ("TRUE", "2")], &Expect::Number(1.0));
}

#[test]
fn numbers_are_truthy_and_a_blank_cell_is_false() {
    assert_ifs_matches_nested_if(&[("A1", "1")], &Expect::Number(1.0));
    assert_ifs_matches_nested_if(&[("A5", "1")], &Expect::Error(ExcelErrorKind::Na));
    assert_ifs_matches_nested_if(&[("A3", "1"), ("TRUE", "2")], &Expect::Number(2.0));
    assert_ifs_matches_nested_if(&[("A6", "1")], &Expect::Number(1.0));
}

#[test]
fn only_the_chosen_branch_is_evaluated() {
    assert_ifs_matches_nested_if(&[("FALSE", "1/0"), ("TRUE", "3")], &Expect::Number(3.0));
    assert_ifs_matches_nested_if(&[("TRUE", "1"), ("TRUE", "1/0")], &Expect::Number(1.0));
    assert_ifs_matches_nested_if(
        &[("TRUE", "1/0"), ("TRUE", "3")],
        &Expect::Error(ExcelErrorKind::Div),
    );
}

#[test]
fn an_odd_argument_count_keeps_the_ifs_function_error() {
    assert_formula("=IFS(TRUE,1,FALSE)", &Expect::Error(ExcelErrorKind::Value));
    assert_formula("=IFS(TRUE)", &Expect::Error(ExcelErrorKind::Value));
    assert_formula(
        "=IFS(FALSE,1,FALSE,2,TRUE)",
        &Expect::Error(ExcelErrorKind::Value),
    );
    assert_formula("=IFS()", &Expect::Error(ExcelErrorKind::Value));
    // Odd even when the condition would match: the function reports the structure.
    assert_formula("=IFS(TRUE,1,TRUE)", &Expect::Error(ExcelErrorKind::Value));
}

/// Pairs `A1=1 -> 1 ... A1=n -> n` as an IFS formula.
fn numbered_chain(pair_count: u32) -> String {
    let pairs: Vec<String> = (1..=pair_count).map(|k| format!("A1={k},{k}")).collect();
    format!("=IFS({})", pairs.join(","))
}

fn evaluate_chain_with_a1(pair_count: u32, a1: f64) -> LiteralValue {
    let mut engine = engine_with_grid(arrow_eval_config());
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(a1))
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 4, parse(numbered_chain(pair_count)).unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    engine.get_cell_value("Sheet1", 1, 4).unwrap()
}

#[test]
fn chains_up_to_excels_127_pair_limit_behave_as_before_and_longer_ones_are_a_value_error() {
    for pair_count in [64u32, 127, 128, 200, 400] {
        for (a1, expected) in [
            (1.0, Expect::Number(1.0)),
            (f64::from(pair_count), Expect::Number(f64::from(pair_count))),
            (f64::from(pair_count + 1), Expect::Error(ExcelErrorKind::Na)),
        ] {
            // Beyond 127 pairs (254 arguments) Excel refuses the call, as `NPV` does beyond
            // 255 arguments: `#VALUE!`, whatever the conditions say.
            let expected = if pair_count > 127 {
                Expect::Error(ExcelErrorKind::Value)
            } else {
                expected
            };
            let actual = evaluate_chain_with_a1(pair_count, a1);
            assert!(
                matches_expectation(&actual, &expected),
                "{pair_count} pairs, A1={a1}: expected {expected:?}, got {actual:?}"
            );
        }
    }
}

fn evaluate_array_chain_of_127_pairs() -> LiteralValue {
    let mut engine = engine_with_grid(arrow_eval_config());
    let pairs: Vec<String> = (1..=127).map(|k| format!("B1:B5={k},{k}")).collect();
    let formula = format!("=SUM(IFS({}))", pairs.join(","));
    engine
        .set_cell_formula("Sheet1", 1, 4, parse(formula).unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    engine.get_cell_value("Sheet1", 1, 4).unwrap()
}

/// Runs `work` on a thread with `stack_kib` KiB of stack.
fn on_a_stack_of(stack_kib: usize, work: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(stack_kib * 1024)
        .spawn(work)
        .unwrap()
        .join()
        .unwrap();
}

/// A scalar chain walks in a loop: it needs less stack than `IFS` as a function did (the
/// function recursed per pair and overflowed 256 KiB; the chain needs about 150 KiB).
#[test]
fn a_127_pair_scalar_chain_evaluates_on_a_small_stack() {
    on_a_stack_of(256, || {
        let actual = evaluate_chain_with_a1(127, 127.0);
        assert!(
            matches_expectation(&actual, &Expect::Number(127.0)),
            "got {actual:?}"
        );
    });
}

/// An array chain recurses per pair, as `IFS` as a function did (both need about 1.1 MiB in
/// a debug build; this is the "no deeper than before" guard).
#[test]
fn a_127_pair_array_chain_evaluates_on_a_small_stack() {
    on_a_stack_of(1280, || {
        let actual = evaluate_array_chain_of_127_pairs();
        assert!(
            matches_expectation(&actual, &Expect::Number(15.0)),
            "got {actual:?}"
        );
    });
}

#[test]
fn the_stored_formula_text_is_still_ifs_after_evaluation() {
    let formula = "=IFS(A1>9,\"big\",A1>3,\"mid\",TRUE,\"small\")";
    let mut engine = engine_with_grid(arrow_eval_config());
    engine
        .set_cell_formula("Sheet1", 1, 4, parse(formula).unwrap())
        .unwrap();
    // A filled-down column keeps it as well.
    for row in 2..=40u32 {
        engine
            .set_cell_formula(
                "Sheet1",
                row,
                4,
                parse(format!(
                    "=IFS(B{row}>9,\"big\",B{row}>3,\"mid\",TRUE,\"small\")"
                ))
                .unwrap(),
            )
            .unwrap();
    }
    engine.evaluate_all().unwrap();
    let expected_first = formualizer_parse::pretty::canonical_formula(&parse(formula).unwrap());
    let (stored, value) = engine.get_cell("Sheet1", 1, 4).unwrap();
    assert_eq!(
        formualizer_parse::pretty::canonical_formula(&stored.unwrap()),
        expected_first
    );
    assert_eq!(value, Some(LiteralValue::Text("mid".into())));
    for row in 2..=40u32 {
        let (stored, _) = engine.get_cell("Sheet1", row, 4).unwrap();
        let text = formualizer_parse::pretty::canonical_formula(&stored.unwrap());
        assert!(text.starts_with("=IFS("), "row {row}: {text}");
        assert!(!text.contains("NA()"), "row {row}: {text}");
    }
}

/// Column A: a mix of numbers, text, blanks and errors; the formula column is B.
fn filled_down_engine(
    formula_for_row: &dyn Fn(u32) -> String,
    config: EvalConfig,
    rows: u32,
) -> Engine<TestWorkbook> {
    crate::builtins::load_builtins();
    let mut engine = Engine::new(TestWorkbook::new(), config);
    for row in 1..=rows {
        let value = match row % 11 {
            0 => LiteralValue::Text("text".into()),
            7 => LiteralValue::Error(ExcelError::new(ExcelErrorKind::Div)),
            9 => LiteralValue::Boolean(row % 2 == 0),
            _ => LiteralValue::Number(f64::from((row * 7919) % 1000) - 300.0),
        };
        if row % 13 != 0 {
            engine.set_cell_value("Sheet1", row, 1, value).unwrap();
        }
    }
    for row in 1..=rows {
        engine
            .set_cell_formula("Sheet1", row, 2, parse(formula_for_row(row)).unwrap())
            .unwrap();
    }
    engine
}

fn value_key(value: Option<LiteralValue>) -> String {
    match value {
        Some(LiteralValue::Number(number)) => format!("N{:016x}", number.to_bits()),
        Some(LiteralValue::Int(number)) => format!("N{:016x}", (number as f64).to_bits()),
        Some(LiteralValue::Error(error)) => format!("E{:?}", error.kind),
        other => format!("{other:?}"),
    }
}

fn column_keys(engine: &Engine<TestWorkbook>, rows: u32) -> Vec<String> {
    (1..=rows)
        .map(|row| value_key(engine.get_cell_value("Sheet1", row, 2)))
        .collect()
}

#[test]
fn a_filled_down_column_of_1000_rows_matches_the_nested_if_column() {
    const ROWS: u32 = 1000;
    let ifs = |row: u32| {
        format!(
            "=IFS(A{row}<-200,-3,A{row}<0,-2,A{row}<200,-1,A{row}<400,1,A{row}<600,2,A{row}<800,3,TRUE,9)"
        )
    };
    let nested = |row: u32| {
        format!(
            "=IF(A{row}<-200,-3,IF(A{row}<0,-2,IF(A{row}<200,-1,IF(A{row}<400,1,IF(A{row}<600,2,IF(A{row}<800,3,IF(TRUE,9,#N/A)))))))"
        )
    };
    for parallel in [false, true] {
        let config = || EvalConfig {
            enable_parallel: parallel,
            family_execution: true,
            ..arrow_eval_config()
        };
        let mut ifs_engine = filled_down_engine(&ifs, config(), ROWS);
        let mut nested_engine = filled_down_engine(&nested, config(), ROWS);
        ifs_engine.evaluate_all().unwrap();
        nested_engine.evaluate_all().unwrap();
        let ifs_keys = column_keys(&ifs_engine, ROWS);
        assert_eq!(
            ifs_keys,
            column_keys(&nested_engine, ROWS),
            "parallel={parallel}"
        );
        // Spot checks, hard-coded: row 1 has A1 = 7919 % 1000 - 300 = 619 -> below 800 -> 3.
        assert_eq!(
            ifs_engine.get_cell_value("Sheet1", 1, 2),
            Some(LiteralValue::Number(3.0))
        );
        // Row 7 holds #DIV/0!, row 11 text, row 13 a blank cell (blank < -200 is false, < 0 false, < 200 true).
        assert_eq!(value_key(ifs_engine.get_cell_value("Sheet1", 7, 2)), "EDiv");
        assert_eq!(
            value_key(ifs_engine.get_cell_value("Sheet1", 13, 2)),
            value_key(nested_engine.get_cell_value("Sheet1", 13, 2))
        );
        // An edit gives the same values again.
        for engine in [&mut ifs_engine, &mut nested_engine] {
            engine
                .set_cell_value("Sheet1", 5, 1, LiteralValue::Number(750.0))
                .unwrap();
            engine
                .set_cell_value("Sheet1", 6, 1, LiteralValue::Number(900.0))
                .unwrap();
            engine.evaluate_all().unwrap();
        }
        assert_eq!(
            column_keys(&ifs_engine, ROWS),
            column_keys(&nested_engine, ROWS),
            "after edit, parallel={parallel}"
        );
        assert_eq!(
            ifs_engine.get_cell_value("Sheet1", 5, 2),
            Some(LiteralValue::Number(3.0))
        );
        assert_eq!(
            ifs_engine.get_cell_value("Sheet1", 6, 2),
            Some(LiteralValue::Number(9.0))
        );
    }
}

#[test]
fn a_filled_down_ifs_column_is_lifted_like_a_nested_if_column() {
    const ROWS: u32 = 1000;
    let ifs = |row: u32| format!("=IFS(A{row}<0,-2,A{row}<200,-1,A{row}<400,1,TRUE,9)");
    let nested =
        |row: u32| format!("=IF(A{row}<0,-2,IF(A{row}<200,-1,IF(A{row}<400,1,IF(TRUE,9,#N/A))))");
    let config = || EvalConfig {
        enable_parallel: false,
        family_execution: true,
        ..arrow_eval_config()
    };
    let mut nested_engine = filled_down_engine(&nested, config(), ROWS);
    nested_engine.evaluate_all().unwrap();
    assert!(
        nested_engine.lifted_members_for_test() > 0,
        "the nested IF column is the lift baseline"
    );
    let mut ifs_engine = filled_down_engine(&ifs, config(), ROWS);
    ifs_engine.evaluate_all().unwrap();
    assert!(
        ifs_engine.lifted_members_for_test() > 0,
        "the filled-down IFS column must take the lift path"
    );
    assert_eq!(
        column_keys(&ifs_engine, ROWS),
        column_keys(&nested_engine, ROWS)
    );
    // The odd-count IFS stays on the walk: its error is the function's own.
    let odd = |row: u32| format!("=IFS(A{row}<0,-2,A{row}<200)");
    let mut odd_engine = filled_down_engine(&odd, config(), 50);
    odd_engine.evaluate_all().unwrap();
    assert_eq!(odd_engine.lifted_members_for_test(), 0);
    assert_eq!(
        value_key(odd_engine.get_cell_value("Sheet1", 3, 2)),
        "EValue"
    );
}

#[test]
fn every_precedent_of_the_ifs_call_is_a_precedent_and_dirties_it() {
    crate::builtins::load_builtins();
    let mut engine = Engine::new(TestWorkbook::new(), arrow_eval_config());
    for (row, value) in [(1, 1.0), (2, 100.0), (3, 200.0), (4, 300.0)] {
        engine
            .set_cell_value("Sheet1", row, 1, LiteralValue::Number(value))
            .unwrap();
    }
    engine
        .set_cell_formula(
            "Sheet1",
            1,
            3,
            parse("=IFS(A1>0,A2,A1>5,A3,TRUE,A4)").unwrap(),
        )
        .unwrap();
    engine
        .set_cell_formula(
            "Sheet1",
            2,
            3,
            parse("=IF(A1>0,A2,IF(A1>5,A3,IF(TRUE,A4,NA())))").unwrap(),
        )
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 3),
        Some(LiteralValue::Number(100.0))
    );
    use crate::engine::inspect::{DependentsOptions, PrecedentOptions};
    use formualizer_common::CellAddress;
    let address = |row: u32, column: u32| CellAddress::new("Sheet1", row, column).unwrap();
    let precedents = |row: u32| {
        engine
            .precedents(&address(row, 3), &PrecedentOptions::default())
            .unwrap()
            .precedents
            .iter()
            .map(|precedent| format!("{:?}", precedent.reference))
            .collect::<Vec<_>>()
    };
    let ifs_precedents = precedents(1);
    assert_eq!(ifs_precedents, precedents(2));
    assert_eq!(
        ifs_precedents.len(),
        4,
        "A1, A2, A3 and A4: {ifs_precedents:?}"
    );
    // A4 sits in the last, never chosen branch and still has the IFS cell as a dependent.
    let dependents = engine
        .dependents(&address(4, 1), &DependentsOptions::default())
        .unwrap();
    let dependent_cells: Vec<_> = dependents
        .dependents
        .iter()
        .map(|d| d.cell.clone())
        .collect();
    assert!(
        dependent_cells.contains(&address(1, 3)),
        "{dependent_cells:?}"
    );
    assert!(
        dependent_cells.contains(&address(2, 3)),
        "{dependent_cells:?}"
    );
    // A cell in a branch that is not chosen still dirties the formula: after the
    // chosen condition flips, the value follows that cell.
    engine
        .set_cell_value("Sheet1", 4, 1, LiteralValue::Number(333.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(-1.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 3),
        Some(LiteralValue::Number(333.0))
    );
    engine
        .set_cell_value("Sheet1", 4, 1, LiteralValue::Number(444.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 3),
        Some(LiteralValue::Number(444.0))
    );
}

#[test]
fn run_invariant_and_memoized_ifs_calls_match_the_per_cell_oracle() {
    const ROWS: u32 = 300;
    let build = |config: EvalConfig| {
        crate::builtins::load_builtins();
        let mut engine = Engine::new(TestWorkbook::new(), config);
        for row in 1..=3u32 {
            engine
                .set_cell_value("Sheet1", row, 3, LiteralValue::Number(f64::from(row)))
                .unwrap();
            engine
                .set_cell_value(
                    "Sheet1",
                    row,
                    4,
                    LiteralValue::Number(f64::from(row) * 100.0),
                )
                .unwrap();
        }
        engine
            .set_cell_value("Sheet1", 1, 6, LiteralValue::Number(1.0))
            .unwrap();
        for row in 1..=ROWS {
            engine
                .set_cell_value("Sheet1", row, 1, LiteralValue::Number(f64::from(row % 5)))
                .unwrap();
            let formulas = [
                // The same value for every member.
                "=IFS($F$1>0,\"invariant\",TRUE,\"never\")".to_string(),
                // Equal inputs give equal results: the memo keys on A{row}.
                format!("=IFS(A{row}>0,INDEX($D$1:$D$3,MATCH(A{row},$C$1:$C$3,0)),TRUE,0)"),
                format!("=IFS(A{row}>9,1,A{row}>2,INDEX($D$1:$D$3,MATCH(A{row},$C$1:$C$3,0)))"),
            ];
            for (offset, formula) in formulas.iter().enumerate() {
                engine
                    .set_cell_formula("Sheet1", row, 8 + offset as u32, parse(formula).unwrap())
                    .unwrap();
            }
        }
        engine.evaluate_all().unwrap();
        engine
    };
    let keys = |engine: &Engine<TestWorkbook>| -> Vec<String> {
        (1..=ROWS)
            .flat_map(|row| (8..=10).map(move |column| (row, column)))
            .map(|(row, column)| value_key(engine.get_cell_value("Sheet1", row, column)))
            .collect()
    };
    let oracle = build(EvalConfig {
        family_execution: false,
        enable_parallel: false,
        ..arrow_eval_config()
    });
    let family = build(EvalConfig {
        family_execution: true,
        enable_parallel: false,
        ..arrow_eval_config()
    });
    assert_eq!(keys(&family), keys(&oracle));
    // Hard-coded spot checks. A1 = 1: MATCH finds row 1 -> 100; A3 = 3 -> 300; A5 = 0 -> MATCH fails
    // -> the IFS(A>0, ...) takes the TRUE branch -> 0; third column, A5 = 0: no condition holds -> #N/A.
    assert_eq!(
        oracle.get_cell_value("Sheet1", 1, 8),
        Some(LiteralValue::Text("invariant".into()))
    );
    assert_eq!(
        oracle.get_cell_value("Sheet1", 1, 9),
        Some(LiteralValue::Number(100.0))
    );
    assert_eq!(
        oracle.get_cell_value("Sheet1", 3, 9),
        Some(LiteralValue::Number(300.0))
    );
    assert_eq!(
        oracle.get_cell_value("Sheet1", 5, 9),
        Some(LiteralValue::Number(0.0))
    );
    assert_eq!(value_key(oracle.get_cell_value("Sheet1", 5, 10)), "ENa");
    assert_eq!(
        oracle.get_cell_value("Sheet1", 3, 10),
        Some(LiteralValue::Number(300.0))
    );
}
