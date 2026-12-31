//! Dispatch-level regressions for bounded lookup and rounding semantics.
use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

fn evaluate(formula: &str) -> Engine<TestWorkbook> {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    engine
        .set_cell_value("Sheet1", 20, 10, LiteralValue::Number(-1.0))
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 1, parse(formula).unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    engine
}

fn assert_grid(formula: &str, expected: &[&[f64]]) {
    let engine = evaluate(formula);
    for (r, row) in expected.iter().enumerate() {
        for (c, expected) in row.iter().enumerate() {
            let actual = engine.get_cell_value("Sheet1", r as u32 + 1, c as u32 + 1);
            let number = match actual {
                Some(LiteralValue::Number(n)) => n,
                Some(LiteralValue::Int(n)) => n as f64,
                other => panic!("{formula} at ({r},{c}): expected {expected}, got {other:?}"),
            };
            assert_eq!(
                number.to_bits(),
                expected.to_bits(),
                "{formula} at ({r},{c})"
            );
        }
    }
}

fn assert_error(formula: &str, kind: ExcelErrorKind) {
    match evaluate(formula).get_cell_value("Sheet1", 1, 1) {
        Some(LiteralValue::Error(e)) => assert_eq!(e.kind, kind, "{formula}"),
        other => panic!("{formula}: expected {kind:?}, got {other:?}"),
    }
}

#[test]
fn sortby_multiple_criteria_ties_and_last_default() {
    assert_grid(
        "=SORTBY({10;20;30;40},{1;1;2;1},1,{2;1;0;1},-1)",
        &[&[10.], &[20.], &[40.], &[30.]],
    );
    assert_grid(
        "=SORTBY({10;20;30;40},{1;1;2;1},1,{2;1;0;1})",
        &[&[20.], &[40.], &[10.], &[30.]],
    );
    assert_grid(
        "=SORTBY({10;20;30;40},{1;1;2;1},,{2;1;0;1},J20)",
        &[&[10.], &[20.], &[40.], &[30.]],
    );
}

#[test]
fn sortby_horizontal_columns_and_ties() {
    assert_grid(
        "=SORTBY({10,20,30;100,200,300},{3,1,2},1)",
        &[&[20., 30., 10.], &[200., 300., 100.]],
    );
    assert_grid(
        "=SORTBY({10,20,30},{1,1,2},1,{1,2,0},-1)",
        &[&[20., 10., 30.]],
    );
}

#[test]
fn sortby_invalid_order_and_axes() {
    for formula in [
        "=SORTBY({1;2},{2;1},0)",
        "=SORTBY({1;2},{2;1},2)",
        "=SORTBY({1;2},{2;1},1.5)",
        "=SORTBY({1;2},{2;1},1,{1,2},1)",
        "=SORTBY({1,2;3,4},{2;1},1,{1,2},1)",
        "=SORTBY({1;2},{1;2;3},1)",
        "=SORTBY({1,2;3,4},{1,2;3,4},1)",
    ] {
        assert_error(formula, ExcelErrorKind::Value);
    }
}

#[test]
fn sortby_supported_scalar_reference_and_errors() {
    assert_grid("=SORTBY({10;20;30},{3;1;2},J20)", &[&[10.], &[30.], &[20.]]);
    assert_grid("=SORTBY({10,20},1,-1)", &[&[10., 20.]]);
    assert_grid("=SORTBY(7,1)", &[&[7.]]);
    assert_error("=SORTBY({1;2},{1;2},1/0)", ExcelErrorKind::Div);
}

#[test]
fn ceiling_both_negative_rounds_away_from_zero() {
    assert_grid("=CEILING(-2.5,-2)", &[&[-4.]]);
    assert_grid("=CEILING(-0.6,-0.25)", &[&[-0.75]]);
    assert_grid("=CEILING(-4,-2)", &[&[-4.]]);
}

/// Results of desktop Excel 16.105.3 for Mac (en_US). Excel multiplies the
/// rounded quotient back, so `FLOOR(0.7,0.1)` has the bits of `7*0.1`.
fn assert_excel_multiples(cases: &[(&str, f64)]) {
    let mut failures = Vec::new();
    for (formula, expected) in cases {
        let actual = evaluate(formula).get_cell_value("Sheet1", 1, 1).unwrap();
        if !matches!(actual, LiteralValue::Number(n) if n.to_bits() == expected.to_bits()) {
            failures.push(format!("{formula}: expected {expected:?}, got {actual:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn ceiling_and_floor_keep_decimal_exact_multiples() {
    assert_excel_multiples(&[
        ("=FLOOR(0.7,0.1)", 0.7000000000000001),
        ("=FLOOR(0.29,0.01)", 0.29),
        ("=FLOOR(4.35,0.01)", 4.3500000000000005),
        ("=FLOOR(1.4,0.2)", 1.4000000000000001),
        ("=FLOOR(6.6,1.1)", 6.6000000000000005),
        ("=FLOOR(-0.7,0.1)", -0.7000000000000001),
        ("=FLOOR(-0.3,-0.1)", -0.30000000000000004),
        ("=CEILING(0.1+0.2,0.1)", 0.30000000000000004),
        ("=CEILING(-0.3,0.1)", -0.30000000000000004),
        ("=CEILING(-0.7,-0.1)", -0.7000000000000001),
        ("=CEILING(-0.07,-0.01)", -0.07),
        ("=CEILING(-0.14,-0.01)", -0.14),
        ("=CEILING(-0.28,-0.01)", -0.28),
        ("=CEILING(-0.7,-0.01)", -0.7000000000000001),
        ("=CEILING(-0.9,-0.3)", -0.8999999999999999),
        ("=CEILING(-0.21,-0.03)", -0.21),
        ("=CEILING(-7e-20,-1e-20)", -7e-20),
        ("=FLOOR.MATH(0.7,0.1)", 0.7000000000000001),
        ("=FLOOR.MATH(-0.7,0.1,1)", -0.7000000000000001),
        ("=CEILING.MATH(0.1+0.2,0.1)", 0.30000000000000004),
        ("=CEILING.MATH(-0.3,0.1,1)", -0.30000000000000004),
        ("=FLOOR.PRECISE(0.29,0.01)", 0.29),
        ("=CEILING.PRECISE(0.1+0.2,0.1)", 0.30000000000000004),
        ("=ISO.CEILING(0.1+0.2,0.1)", 0.30000000000000004),
    ]);
}

#[test]
fn ceiling_and_floor_read_the_quotient_at_fifteen_digits() {
    assert_excel_multiples(&[
        // These quotients are not whole at 15 significant digits.
        ("=CEILING(-0.0699999999999999,-0.01)", -0.07),
        ("=CEILING(-0.0700000000000001,-0.01)", -0.08),
        ("=CEILING(-0.139999999999999,-0.01)", -0.14),
        ("=CEILING(-0.140000000000001,-0.01)", -0.15),
        ("=CEILING(-0.279999999999999,-0.01)", -0.28),
        ("=CEILING(-0.280000000000001,-0.01)", -0.29),
        ("=FLOOR(0.279999999999999,0.01)", 0.27),
        ("=FLOOR(0.89999999999999,0.3)", 0.6),
        ("=FLOOR(0.2999999,0.1)", 0.2),
        // These are, although the numbers differ from a multiple at 15 digits.
        ("=CEILING(-0.899999999999999,-0.3)", -0.8999999999999999),
        ("=CEILING(-0.900000000000001,-0.3)", -0.8999999999999999),
        ("=CEILING(0.900000000000001,0.3)", 0.8999999999999999),
        ("=FLOOR(0.899999999999999,0.3)", 0.8999999999999999),
    ]);

    // Numbers either side of the cutoff, and past 15 digits.
    for (number, floor, ceiling) in [
        (3.000000000000004, 3.0, 3.0),
        (3.000000000000006, 3.0, 4.0),
        (2.999999999999996, 3.0, 3.0),
        (2.999999999999994, 2.0, 3.0),
        (12345678.00000004, 12345678.0, 12345678.0),
        (12345678.00000006, 12345678.0, 12345679.0),
        (12345677.99999996, 12345678.0, 12345678.0),
        (12345677.99999994, 12345677.0, 12345678.0),
        (123456789012345.5, 123456789012346.0, 123456789012346.0),
        (123456789012345.25, 123456789012345.0, 123456789012345.0),
        (999999999999999.5, 1e15, 1e15),
        (1234567890123456.0, 1234567890123460.0, 1234567890123460.0),
    ] {
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        engine
            .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(number))
            .unwrap();
        for (row, formula) in [(1, "=FLOOR(A1,1)"), (2, "=CEILING(A1,1)")] {
            engine
                .set_cell_formula("Sheet1", row, 2, parse(formula).unwrap())
                .unwrap();
        }
        engine.evaluate_all().unwrap();
        for (row, expected) in [(1, floor), (2, ceiling)] {
            assert_eq!(
                engine.get_cell_value("Sheet1", row, 2),
                Some(LiteralValue::Number(expected)),
                "row {row} of {number:?}"
            );
        }
    }
}

#[test]
fn ceiling_and_floor_overflow_is_a_num_error() {
    // The last two quotients are finite until they are rounded to 15 digits.
    for (number, significance) in [
        (1e300, 1e-20),
        (f64::MAX, 1.0),
        (1.7976931348623157e307, 0.1),
    ] {
        for (function, sign) in [
            ("FLOOR", 1.0),
            ("FLOOR", -1.0),
            ("CEILING", 1.0),
            ("CEILING", -1.0),
            ("FLOOR.MATH", 1.0),
            ("CEILING.MATH", 1.0),
        ] {
            let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
            for (column, value) in [(1, sign * number), (2, significance)] {
                engine
                    .set_cell_value("Sheet1", 1, column, LiteralValue::Number(value))
                    .unwrap();
            }
            engine
                .set_cell_formula(
                    "Sheet1",
                    1,
                    3,
                    parse(format!("={function}(A1,B1)")).unwrap(),
                )
                .unwrap();
            engine.evaluate_all().unwrap();
            let actual = engine.get_cell_value("Sheet1", 1, 3);
            assert!(
                matches!(&actual, Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Num),
                "{function}({:?},{significance:?}): {actual:?}",
                sign * number
            );
        }
    }
}

#[test]
fn ceiling_supported_sign_fraction_zero_and_error_controls() {
    for (formula, expected) in [
        ("=CEILING(-2.5,2)", -2.),
        ("=CEILING(2.5,2)", 4.),
        ("=CEILING(-4,2)", -4.),
        ("=CEILING(0.6,0.25)", 0.75),
        ("=CEILING(-0.6,0.25)", -0.5),
        ("=CEILING(0,-2)", 0.),
        // Excel canonicalizes `-0.0` to `+0.0` (#564).
        ("=CEILING(-0.0,2)", 0.),
        ("=CEILING(-0.0,-2)", 0.),
        // Retain the existing positive-number/negative-significance behavior.
        // ERROR.TYPE encodes Excel's #NUM! as 6.
        ("=ERROR.TYPE(CEILING(2.5,-2))", 6.),
        ("=CEILING(2,0)", 0.),
        ("=CEILING(2,-0.0)", 0.),
    ] {
        assert_grid(formula, &[&[expected]]);
    }
    assert_error("=CEILING(\"bad\",2)", ExcelErrorKind::Value);
    assert_error("=CEILING(2,\"bad\")", ExcelErrorKind::Value);
    assert_error("=CEILING(1/0,-2)", ExcelErrorKind::Div);
    assert_error("=CEILING(-2,1/0)", ExcelErrorKind::Div);
}

#[test]
fn xlookup_descending_approximate_smaller_larger_and_endpoints() {
    assert_grid("=XLOOKUP(2.5,{3;2;1},{30;20;10},,-1,-2)", &[&[20.]]);
    assert_grid("=XLOOKUP(2.5,{3;2;1},{30;20;10},,1,-2)", &[&[30.]]);
    assert_grid("=XLOOKUP(2.5,{3,2,1},{30,20,10},,-1,-2)", &[&[20.]]);
    assert_grid("=XLOOKUP(4,{3;2;1},{30;20;10},,-1,-2)", &[&[30.]]);
    assert_grid("=XLOOKUP(0,{3;2;1},{30;20;10},,1,-2)", &[&[10.]]);
    assert_error("=XLOOKUP(0,{3;2;1},{30;20;10},,-1,-2)", ExcelErrorKind::Na);
    assert_error("=XLOOKUP(4,{3;2;1},{30;20;10},,1,-2)", ExcelErrorKind::Na);
}

#[test]
fn xlookup_scan_direction_and_duplicates() {
    // Search modes 1 and -1 take the first equal cell met in their direction.
    // Search modes 2 and -2 binary-search as Excel does, in all three match
    // modes: on sorted data the equal cell they keep is the first of the run
    // ascending, the last descending.
    for mode in [0, -1, 1] {
        assert_grid(
            &format!("=XLOOKUP(2,{{3;2;2;1}},{{30;21;22;10}},,{mode},-2)"),
            &[&[22.]],
        );
        assert_grid(
            &format!("=XLOOKUP(2,{{1;2;2;3}},{{10;21;22;30}},,{mode},2)"),
            &[&[21.]],
        );
        assert_grid(
            &format!("=XLOOKUP(2,{{1;2;2;3}},{{10;21;22;30}},,{mode},1)"),
            &[&[21.]],
        );
        assert_grid(
            &format!("=XLOOKUP(2,{{1;2;2;3}},{{10;21;22;30}},,{mode},-1)"),
            &[&[22.]],
        );
    }
    // Excel: the binary search's next smaller value is the first 2 (#839).
    assert_grid("=XLOOKUP(2.5,{3;2;2;1},{30;21;22;10},,-1,-2)", &[&[21.]]);
    assert_grid("=XLOOKUP(1.5,{3;2;2;1},{30;21;22;10},,1,-2)", &[&[22.]]);
    assert_grid("=XLOOKUP(2.5,{1;2;2;3},{10;21;22;30},,-1,1)", &[&[21.]]);
    assert_grid("=XLOOKUP(2.5,{1;2;2;3},{10;21;22;30},,-1,-1)", &[&[22.]]);
}

#[test]
fn xlookup_exact_ascending_approximate_and_error_controls() {
    assert_grid("=XLOOKUP(2,{3;2;1},{30;20;10},,0,-2)", &[&[20.]]);
    assert_grid("=XLOOKUP(2.5,{1;2;3},{10;20;30},,-1,2)", &[&[20.]]);
    assert_grid("=XLOOKUP(2.5,{1;2;3},{10;20;30},,1,2)", &[&[30.]]);
    assert_grid("=XLOOKUP(0,{3;2;1},{30;20;10},99,-1,-2)", &[&[99.]]);
    assert_error("=XLOOKUP(2,{3;2;1},{30;20},,-1,-2)", ExcelErrorKind::Value);
    assert_error(
        "=XLOOKUP(2,{3;2;1},{30;20;10},,3,-2)",
        ExcelErrorKind::Value,
    );
    assert_error(
        "=XLOOKUP(2,{3;2;1},{30;20;10},,-1,3)",
        ExcelErrorKind::Value,
    );
    assert_error(
        "=XLOOKUP(1/0,{3;2;1},{30;20;10},,-1,-2)",
        ExcelErrorKind::Div,
    );
}

// The mode cases below were measured in Excel 16 (build 20625).

#[test]
fn xlookup_and_xmatch_read_modes_as_arithmetic_operands() {
    // J20 holds -1; K20 is blank and reads as 0.
    for (formula, expected) in [
        ("=XMATCH(2,{1;2;2},\"0\")", 2.),
        ("=XMATCH(2,{1;2;2},FALSE)", 2.),
        ("=XMATCH(2.5,{1;2;3},TRUE)", 3.),
        ("=XMATCH(2,{1;2;2},0,\"-1\")", 3.),
        ("=XMATCH(2,{1;2;2},0,TRUE)", 2.),
        ("=XMATCH(2.5,{1;2;3},J20)", 2.),
        ("=XMATCH(2,{1;2;2},K20)", 2.),
        ("=XMATCH(2,{1;2;2},,)", 2.),
        ("=XMATCH(2,{1;2;2},0,\"-10%\")", 3.),
        ("=XMATCH(2.5,{1;2;3},\"1/1/1900\")", 3.),
        ("=XLOOKUP(2.5,{1;2;3},{10;20;30},,TRUE,\"2\")", 30.),
        ("=XLOOKUP(2,{1;2;3},{10;20;30},,\"-1\",2.5)", 20.),
    ] {
        assert_grid(formula, &[&[expected]]);
    }
}

#[test]
fn xlookup_and_xmatch_read_fractional_modes_as_their_floor() {
    for (formula, expected) in [
        ("=XMATCH(2.5,{1;2;3},-0.1)", 2.),
        ("=XMATCH(2.5,{1;2;3},-0.9)", 2.),
        ("=XMATCH(2.5,{1;2;3},1.9)", 3.),
        ("=XMATCH(2.5,{1;2;3},1.999999)", 3.),
        ("=XMATCH(2,{1;2;2},0,-0.1)", 3.),
        ("=XMATCH(2,{1;2;2},0,-1.9)", 3.),
        ("=XMATCH(2,{1;2;3},0,2.9)", 2.),
        // Within about 1e-7 of an integer, a mode is that integer.
        ("=XMATCH(2.5,{1;2;3},0.99999999999999)", 3.),
        ("=XMATCH(2.5,{1;2;3},0.9999999)", 3.),
        ("=XMATCH(2.5,{1;2;3},-1.0000001)", 2.),
        ("=XMATCH(2,{1;2;2},0,-1.0000000001)", 3.),
        ("=XMATCH(2,{1;2;2},0,0.99999999999999)", 2.),
        ("=XLOOKUP(2,{1;2;3},{10;20;30},,0.9,-0.1)", 20.),
    ] {
        assert_grid(formula, &[&[expected]]);
    }
    for formula in [
        "=XMATCH(2.5,{1;2;3},0.9)",
        "=XMATCH(2.5,{1;2;3},1.9999999)",
        "=XMATCH(2.5,{1;2;3},-0.0000001)",
        "=XMATCH(2.5,{1;2;3},0.9999997)",
    ] {
        assert_error(formula, ExcelErrorKind::Na);
    }
}

#[test]
fn xlookup_and_xmatch_reject_other_modes() {
    for formula in [
        // Excel's regex mode, which is not supported.
        "=XMATCH(2,{1;2;3},3)",
        "=XMATCH(2,{1;2;3},-2)",
        "=XMATCH(2.5,{1;2;3},-1.1)",
        "=XMATCH(2.5,{1;2;3},-1.000001)",
        "=XMATCH(2.5,{1;2;3},-1.00000015)",
        "=XMATCH(2,{1;2;3},1E+300)",
        "=XMATCH(2,{1;2;3},\"exact\")",
        "=XMATCH(2,{1;2;3},\"\")",
        "=XMATCH(2,{1;2;3},0,\"TRUE\")",
        "=XMATCH(2,{1;2;3},0,0)",
        "=XMATCH(2,{1;2;3},0,0.9)",
        "=XMATCH(2,{1;2;3},0,3)",
        "=XMATCH(2,{1;2;3},0,-2.1)",
        "=XMATCH(2,{1;2;3},0,FALSE)",
        "=XMATCH(2,{1;2;3},0,K20)",
        "=XMATCH(2,{1;2;3},-1,\"x\")",
        "=XMATCH(2,{1,2},5)",
        "=XLOOKUP(2,{1;2;3},{10;20;30},,\"exact\")",
        "=XLOOKUP(2,{1;2;3},{10;20;30},,0,FALSE)",
        "=XLOOKUP(2,{1;2;3},{1;2},,5)",
    ] {
        assert_error(formula, ExcelErrorKind::Value);
    }
}

#[test]
fn xlookup_and_xmatch_read_both_modes_before_checking_them_or_the_arrays() {
    for (formula, kind) in [
        // The lookup value and arrays come first.
        ("=XMATCH(1/0,{1,2;3,4},\"bad\",NA())", ExcelErrorKind::Div),
        ("=XMATCH(NA(),{1;2},1/0)", ExcelErrorKind::Na),
        ("=XLOOKUP(2,{1;2;3},#REF!,,NA())", ExcelErrorKind::Ref),
        // Then match_mode and search_mode are read, in that order.
        ("=XMATCH(2,{1;2;3},1/0,5)", ExcelErrorKind::Div),
        ("=XMATCH(2,{1,2;3,4},\"bad\",1/0)", ExcelErrorKind::Value),
        // An invalid match_mode or lookup array shape does not hide an
        // error in reading search_mode.
        ("=XMATCH(2,{1;2;3},5,NA())", ExcelErrorKind::Na),
        ("=XMATCH(2,{1,2;3,4},5,1/0)", ExcelErrorKind::Div),
        ("=XMATCH(2,{1,2;3,4},0,NA())", ExcelErrorKind::Na),
        ("=XLOOKUP(2,{1,2;3,4},{1;2},,0,NA())", ExcelErrorKind::Na),
        ("=XLOOKUP(2,{1;2;3},{1;2},,NA())", ExcelErrorKind::Na),
        // The modes come before if_not_found.
        (
            "=XLOOKUP(5,{1;2;3},{10;20;30},NA(),1/0)",
            ExcelErrorKind::Div,
        ),
    ] {
        assert_error(formula, kind);
    }
}
