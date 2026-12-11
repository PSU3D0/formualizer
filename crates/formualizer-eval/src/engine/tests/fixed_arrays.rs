use crate::engine::{Engine, EvalConfig};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

#[test]
fn filtered_coordinate_ranks_match_the_array_walk_after_edits() {
    fn make_engine(diagnostics: bool) -> Engine<TestWorkbook> {
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        if diagnostics {
            engine.enable_operation_diagnostics(1);
        }
        for row in 1..=64 {
            engine
                .set_cell_value("Sheet1", row, 1, LiteralValue::Number((row % 3) as f64))
                .unwrap();
            let category = if row % 5 == 1 { "skip" } else { "keep" };
            engine
                .set_cell_value("Sheet1", row, 5, LiteralValue::Text(category.into()))
                .unwrap();
        }
        for (row, formula) in [
            (
                1,
                "=SMALL(IF(A1:A64=2,ROW(C11:C74)-ROW(C11)+1),ROWS(D1:D4))",
            ),
            (2, "=LARGE(IF(A1:A64=1,ROW(C11:C74)),3)"),
            (3, "=SMALL(IF(A1:A64=99,ROW(C11:C74)),1)"),
            (
                4,
                "=SMALL(IF((A1:A64>0)*(E1:E64<>\"skip\"),ROW(C11:C74)-ROW(C11)+1),ROWS(D1:D4))",
            ),
            (
                5,
                "=LARGE(IF((A1:A64>=1)*(E1:E64=\"skip\")*(A1:A64<3),ROW(C11:C74)),3)",
            ),
        ] {
            engine
                .set_cell_formula("Sheet1", row, 2, parse(formula).unwrap())
                .unwrap();
            engine
                .declare_fixed_array_formula("Sheet1", row, 2, 1, 1)
                .unwrap();
        }
        engine
    }
    let mut optimized = make_engine(false);
    let mut walked = make_engine(true);
    let skip = LiteralValue::Text("skip".into());
    let error = LiteralValue::Error(formualizer_common::ExcelError::new_value());
    for (number, category) in [
        (LiteralValue::Int(0), skip.clone()),
        (LiteralValue::Int(2), skip.clone()),
        (error.clone(), skip),
        // A false first term does not suppress an error in the second term.
        (LiteralValue::Int(0), error),
    ] {
        for engine in [&mut optimized, &mut walked] {
            engine
                .set_cell_value("Sheet1", 1, 1, number.clone())
                .unwrap();
            engine
                .set_cell_value("Sheet1", 1, 5, category.clone())
                .unwrap();
            engine.evaluate_all().unwrap();
        }
        for row in 1..=5 {
            assert_eq!(
                optimized.get_cell_value("Sheet1", row, 2),
                walked.get_cell_value("Sheet1", row, 2)
            );
        }
    }
}

#[test]
fn fixed_array_coordinate_vectors_preserve_filtered_positions() {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    engine
        .set_cell_value("Sheet1", 2, 1, LiteralValue::Int(7))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 4, 1, LiteralValue::Int(9))
        .unwrap();
    for (row, formula, expected) in [
        (1, "=SMALL(IF(A2:A4<>\"\",ROW(A2:A4)-ROW(A2)+1),2)", 3),
        (2, "=LARGE(COLUMN(C5:E6),2)", 4),
    ] {
        engine
            .set_cell_formula("Sheet1", row, 2, parse(formula).unwrap())
            .unwrap();
        engine
            .declare_fixed_array_formula("Sheet1", row, 2, 1, 1)
            .unwrap();
        engine.evaluate_all().unwrap();
        let actual = engine.get_cell_value("Sheet1", row, 2).unwrap();
        assert!(
            matches!(actual, LiteralValue::Number(n) if n == expected as f64)
                || actual == LiteralValue::Int(expected),
            "{formula}: {actual:?}"
        );
    }
}

#[test]
fn copied_fixed_arrays_per_cell_sequential_and_parallel() {
    for parallel in [false, true] {
        for width in [1, 3] {
            let mut e = Engine::new(
                TestWorkbook::new(),
                EvalConfig {
                    family_execution: true,
                    enable_parallel: parallel,
                    ..EvalConfig::default()
                },
            );
            for row in 1..=64 {
                e.set_cell_value("Sheet1", row, 1, LiteralValue::Number(2.0))
                    .unwrap();
                e.set_cell_formula(
                    "Sheet1",
                    row,
                    2,
                    parse(format!("=SEQUENCE(1,3,A{row})")).unwrap(),
                )
                .unwrap();
            }
            for row in 1..=64 {
                e.declare_fixed_array_formula("Sheet1", row, 2, 1, width)
                    .unwrap();
            }
            e.set_cell_formula("Sheet1", 1, 6, parse("=SUM(B1:D64)").unwrap())
                .unwrap();
            e.evaluate_all().unwrap();
            assert_eq!(
                e.get_cell_value("Sheet1", 1, 6),
                Some(LiteralValue::Number(if width == 1 { 128.0 } else { 576.0 }))
            );
            assert_eq!(
                e.graph.spill_registry_counts().0,
                if width == 1 { 0 } else { 64 }
            );
            e.set_cell_value("Sheet1", 32, 1, LiteralValue::Number(5.0))
                .unwrap();
            e.evaluate_all().unwrap();
            assert_eq!(
                e.get_cell_value("Sheet1", 1, 6),
                Some(LiteralValue::Number(if width == 1 { 131.0 } else { 585.0 }))
            );
            assert_eq!(e.memo_hits_for_test(), 0);
            assert_eq!(e.chained_members_for_test(), 0);
        }
    }
}

#[test]
fn single_cell_fixed_array_takes_top_left_without_spill() {
    let mut e = Engine::new(
        TestWorkbook::new(),
        EvalConfig {
            family_execution: false,
            ..EvalConfig::default()
        },
    );
    e.set_cell_formula("Sheet1", 1, 1, parse("=SEQUENCE(3)").unwrap())
        .unwrap();
    e.declare_fixed_array_formula("Sheet1", 1, 1, 1, 1).unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(
        e.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(1.0))
    );
    assert_eq!(e.graph.spill_registry_counts(), (0, 0));
    let vertex = e
        .graph
        .get_vertex_id_for_address(&e.graph.make_cell_ref("Sheet1", 1, 1))
        .unwrap();
    assert!(!e.graph.has_spill_anchors());
    assert!(!e.graph.is_spill_anchor(vertex));
    assert!(
        e.inspect_cell_result(&formualizer_common::CellAddress::new("Sheet1", 1, 1).unwrap())
            .unwrap()
            .spill
            .is_none()
    );
}

#[test]
fn fixed_range_results_fit_before_range_admission() {
    for rows in [1, 3] {
        let mut config = EvalConfig {
            family_execution: false,
            ..EvalConfig::default()
        };
        config.spill.max_spill_cells = rows;
        let mut e = Engine::new(TestWorkbook::new(), config);
        e.set_cell_value("Sheet1", 1, 3, LiteralValue::Number(7.0))
            .unwrap();
        e.set_cell_formula("Sheet1", 1, 2, parse("=C1:C100").unwrap())
            .unwrap();
        e.declare_fixed_array_formula("Sheet1", 1, 2, rows, 1)
            .unwrap();
        let vertex = e
            .graph
            .get_vertex_id_for_address(&e.graph.make_cell_ref("Sheet1", 1, 2))
            .unwrap();
        e.evaluate_vertex(vertex).unwrap();
        e.evaluate_all().unwrap();
        assert_eq!(
            e.get_cell_value("Sheet1", 1, 2),
            Some(LiteralValue::Number(7.0))
        );
        if rows > 1 {
            assert_eq!(
                e.get_cell_value("Sheet1", 3, 2),
                Some(LiteralValue::Number(0.0))
            );
        }
    }
}

#[test]
fn fixed_arrays_fit_before_cap_block_dynamic_and_reject_spill_operator() {
    let mut config = EvalConfig {
        family_execution: false,
        ..EvalConfig::default()
    };
    config.spill.max_spill_cells = 3;
    let mut e = Engine::new(TestWorkbook::new(), config);
    e.set_cell_formula("Sheet1", 1, 2, parse("=SEQUENCE(100)").unwrap())
        .unwrap();
    e.declare_fixed_array_formula("Sheet1", 1, 2, 3, 1).unwrap();
    e.set_cell_formula("Sheet1", 1, 1, parse("=SEQUENCE(1,3)").unwrap())
        .unwrap();
    e.set_cell_formula("Sheet1", 1, 5, parse("=SUM(B1#)").unwrap())
        .unwrap();
    e.set_cell_formula(
        "Sheet1",
        2,
        5,
        parse("=SUM(_xlfn.ANCHORARRAY(B1))").unwrap(),
    )
    .unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(
        e.get_cell_value("Sheet1", 3, 2),
        Some(LiteralValue::Number(3.0))
    );
    assert!(
        matches!(e.get_cell_value("Sheet1", 1, 1), Some(LiteralValue::Error(err)) if err.kind == ExcelErrorKind::Spill)
    );
    for row in 1..=2 {
        assert!(
            matches!(e.get_cell_value("Sheet1", row, 5), Some(LiteralValue::Error(err)) if err.kind == ExcelErrorKind::Ref)
        );
    }
}

#[test]
fn fixed_declaration_cancellation_retry_and_move_cleanup() {
    use crate::engine::CancelToken;
    for rows in [1, 3] {
        let mut e = Engine::new(
            TestWorkbook::new(),
            EvalConfig {
                family_execution: false,
                ..EvalConfig::default()
            },
        );
        e.set_cell_formula("Sheet1", 1, 1, parse("=SEQUENCE(3)").unwrap())
            .unwrap();
        e.declare_fixed_array_formula("Sheet1", 1, 1, rows, 1)
            .unwrap();
        let token = CancelToken::new();
        token.cancel();
        assert_eq!(
            e.evaluate_all_cancellable(token).unwrap_err().kind,
            ExcelErrorKind::Cancelled
        );
        e.evaluate_all().unwrap();
        assert_eq!(
            e.get_cell_value("Sheet1", 1, 1),
            Some(LiteralValue::Number(1.0))
        );
        e.insert_rows("Sheet1", 1, 1).unwrap();
        assert!(e.graph.fixed_single_arrays.is_empty());
        assert!(e.graph.fixed_array_shapes.is_empty());
    }
}

#[test]
fn error_fill_and_empty_members_remain_owned() {
    for expression in ["=1/0", "=D1:E1"] {
        let mut e = Engine::new(
            TestWorkbook::new(),
            EvalConfig {
                family_execution: false,
                ..EvalConfig::default()
            },
        );
        e.set_cell_formula("Sheet1", 1, 2, parse(expression).unwrap())
            .unwrap();
        e.declare_fixed_array_formula("Sheet1", 1, 2, 1, 2).unwrap();
        e.set_cell_formula("Sheet1", 1, 1, parse("=SEQUENCE(1,3)").unwrap())
            .unwrap();
        e.evaluate_all().unwrap();
        assert!(
            matches!(e.get_cell_value("Sheet1", 1, 1), Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Spill)
        );
        let child = e.get_cell_value("Sheet1", 1, 3).unwrap();
        if expression == "=1/0" {
            assert!(matches!(child, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Div));
        } else {
            assert_eq!(child, LiteralValue::Number(0.0));
        }
    }
}

#[test]
fn declaration_clears_on_formula_replacement() {
    let mut e = Engine::new(
        TestWorkbook::new(),
        EvalConfig {
            family_execution: false,
            ..EvalConfig::default()
        },
    );
    e.set_cell_formula("Sheet1", 1, 1, parse("=SEQUENCE(3)").unwrap())
        .unwrap();
    e.declare_fixed_array_formula("Sheet1", 1, 1, 1, 1).unwrap();
    e.evaluate_all().unwrap();
    e.set_cell_formula("Sheet1", 1, 1, parse("=SEQUENCE(3)").unwrap())
        .unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(e.graph.spill_registry_counts().0, 1);
}

#[test]
fn fixed_extent_fits_and_readers_refresh() {
    let mut e = Engine::new(
        TestWorkbook::new(),
        EvalConfig {
            family_execution: false,
            ..EvalConfig::default()
        },
    );
    e.set_cell_value("Sheet1", 1, 1, LiteralValue::Number(2.0))
        .unwrap();
    e.set_cell_formula("Sheet1", 1, 2, parse("=SEQUENCE(A1)").unwrap())
        .unwrap();
    e.set_cell_formula("Sheet1", 1, 5, parse("=SUM(B1:B3)").unwrap())
        .unwrap();
    e.declare_fixed_array_formula("Sheet1", 1, 2, 3, 1).unwrap();
    e.evaluate_all().unwrap();
    assert!(
        matches!(e.get_cell_value("Sheet1", 3, 2), Some(LiteralValue::Error(err)) if err.kind == ExcelErrorKind::Na)
    );
    e.set_cell_value("Sheet1", 1, 1, LiteralValue::Number(5.0))
        .unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(
        e.get_cell_value("Sheet1", 1, 5),
        Some(LiteralValue::Number(6.0))
    );
    assert_eq!(e.get_cell_value("Sheet1", 4, 2), None);
}

#[test]
fn horizontal_coordinate_ranks_follow_edited_scalar_criteria() {
    use crate::traits::RANGE_MATERIALIZED_CELLS;

    for diagnostics in [false, true] {
        let mut engine = Engine::new(
            TestWorkbook::new(),
            EvalConfig {
                enable_parallel: false,
                ..EvalConfig::default()
            },
        );
        if diagnostics {
            engine.enable_operation_diagnostics(1);
        }
        for col in 1..=64 {
            engine
                .set_cell_value("Sheet1", 1, col, LiteralValue::Int((col % 4) as i64))
                .unwrap();
        }
        for (row, formula) in [
            (3, "=SMALL(IF(A1:BL1=ABS(B2),COLUMN(C1:BN1)),3)"),
            (4, "=LARGE(IF(A1:BL1=B2,COLUMN(C1:BN1)),2)"),
        ] {
            engine
                .set_cell_formula("Sheet1", row, 1, parse(formula).unwrap())
                .unwrap();
            engine
                .declare_fixed_array_formula("Sheet1", row, 1, 1, 1)
                .unwrap();
        }
        for (criterion, small, large) in [(2, 12.0, 60.0), (1, 11.0, 59.0)] {
            engine
                .set_cell_value("Sheet1", 2, 2, LiteralValue::Int(criterion))
                .unwrap();
            RANGE_MATERIALIZED_CELLS.with(|count| count.set(0));
            engine.evaluate_all().unwrap();
            assert_eq!(
                engine.get_cell_value("Sheet1", 3, 1),
                Some(LiteralValue::Number(small))
            );
            assert_eq!(
                engine.get_cell_value("Sheet1", 4, 1),
                Some(LiteralValue::Number(large))
            );
            if !diagnostics {
                assert!(RANGE_MATERIALIZED_CELLS.with(|count| count.get()) < 64);
            }
        }
        engine
            .set_cell_value(
                "Sheet1",
                2,
                2,
                LiteralValue::Error(ExcelErrorKind::Ref.into()),
            )
            .unwrap();
        engine.evaluate_all().unwrap();
        for row in 3..=4 {
            assert!(
                matches!(engine.get_cell_value("Sheet1", row, 1), Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Ref)
            );
        }
    }
}

#[test]
fn filtered_rank_does_not_trim_a_whole_row_to_the_used_columns() {
    // The full-row condition is wider than COLUMN's 32 positions, even
    // when the used part of row 1 is exactly A1:AF1.
    for diagnostics in [true, false] {
        let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
        if diagnostics {
            engine.enable_operation_diagnostics(1);
        }
        for col in [1, 32] {
            engine
                .set_cell_value("Sheet1", 1, col, LiteralValue::Int(1))
                .unwrap();
        }
        engine
            .set_cell_formula(
                "Sheet1",
                2,
                1,
                parse("=SMALL(IF(1:1>0,COLUMN(A1:AF1)),1)").unwrap(),
            )
            .unwrap();
        engine
            .declare_fixed_array_formula("Sheet1", 2, 1, 1, 1)
            .unwrap();
        engine.evaluate_all().unwrap();
        let value = engine.get_cell_value("Sheet1", 2, 1);
        assert!(
            matches!(&value, Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Value),
            "diagnostics={diagnostics}, got {value:?}"
        );
    }
}
