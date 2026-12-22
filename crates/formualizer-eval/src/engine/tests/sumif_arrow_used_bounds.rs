use super::common::arrow_eval_config;
use crate::engine::Engine;
use crate::test_workbook::TestWorkbook;
use formualizer_common::LiteralValue;
use formualizer_parse::parser::parse;

#[test]
fn projected_cycles_follow_selected_cells_after_criteria_edits() {
    use formualizer_common::ExcelErrorKind;
    crate::builtins::load_builtins();
    for function in ["SUMIF", "AVERAGEIF"] {
        for (keys, target, (first_row, first_col), (row, col), (key_row, key_col)) in [
            ("A1:A4", "B1:B2", (1, 2), (3, 2), (3, 1)),
            ("A1:D1", "A2:B2", (2, 1), (2, 3), (1, 3)),
            ("A1:B3", "D1", (1, 4), (3, 5), (3, 2)),
        ] {
            let mut e = Engine::new(TestWorkbook::new(), arrow_eval_config());
            e.set_cell_value("S", 1, 1, LiteralValue::Number(1.))
                .unwrap();
            e.set_cell_value("S", first_row, first_col, LiteralValue::Number(7.))
                .unwrap();
            let formula = format!("={function}({keys},1,{target})");
            // Use the load path, which admits self-references for runtime
            // cycle detection. Direct formula edits reject them up front.
            use crate::engine::{FormulaIngestBatch, FormulaIngestRecord};
            let ast = e.intern_formula_ast(&parse(&formula).unwrap());
            let record = FormulaIngestRecord::new(row, col, ast, Some(formula.clone().into()));
            e.ingest_formula_batches(vec![FormulaIngestBatch::new("S", vec![record])])
                .unwrap();
            for key in [0., 1., 0.] {
                e.set_cell_value("S", key_row, key_col, LiteralValue::Number(key))
                    .unwrap();
                e.evaluate_all().unwrap();
                let got = e.get_cell_value("S", row, col);
                if key == 1. {
                    assert!(
                        matches!(&got, Some(LiteralValue::Error(err)) if err.kind == ExcelErrorKind::Circ),
                        "{formula}: {got:?}"
                    );
                } else {
                    assert_eq!(got, Some(LiteralValue::Number(7.)), "{formula}");
                }
            }
        }
    }
}

#[test]
fn criteria_reductions_track_the_extent_read_from_a_short_target() {
    crate::builtins::load_builtins();
    for function in ["SUMIF", "AVERAGEIF"] {
        for (condition, target, row, col) in [
            ("A1:C2", "C1:C2", 1, 5),
            ("A1:A38", "B1:B2", 38, 2),
            ("A1:C2", "C1", 1, 5),
            ("A:A", "B1", 38, 2),
            ("A:A", "B1:B2", 38, 2),
            ("A:A", "B3", 40, 2),
            ("A1:A1048576", "B3", 40, 2),
            ("A1:XFD1", "C1", 1, 5),
            ("1:1", "C1", 1, 5),
            ("A:C", "C1", 1, 5),
            ("A:C", "C:C", 1, 5),
            ("1:2", "C1:C2", 1, 5),
        ] {
            let mut engine = Engine::new(TestWorkbook::new(), arrow_eval_config());
            let (cr, cc) = if row == 1 { (1, 3) } else { (38, 1) };
            engine
                .set_cell_value("Keys", cr, cc, LiteralValue::Number(1.))
                .unwrap();
            engine
                .set_cell_value("Data", row, col, LiteralValue::Number(100.))
                .unwrap();
            let text = format!("=1+{function}(Keys!{condition},1,Data!{target})");
            engine
                .set_cell_formula("Result", 1, 1, parse(&text).unwrap())
                .unwrap();
            for n in [100., 200., 0., 300.] {
                engine
                    .set_cell_value("Data", row, col, LiteralValue::Number(n))
                    .unwrap();
                engine.evaluate_all().unwrap();
                assert_eq!(
                    engine.get_cell_value("Result", 1, 1),
                    Some(LiteralValue::Number(1. + n)),
                    "{text} after {n}"
                );
            }
        }
    }
}

#[test]
fn named_target_and_criteria_track_current_rectangle() {
    use crate::engine::named_range::{NameScope, NamedDefinition};
    use crate::reference::{CellRef, Coord, RangeRef};
    crate::builtins::load_builtins();
    for function in ["SUMIF", "AVERAGEIF"] {
        for (criteria, target) in [("Keys", "B1"), ("A1:A3", "Top"), ("Keys", "Top")] {
            let mut e = Engine::new(TestWorkbook::new(), arrow_eval_config());
            e.set_cell_value("S", 3, 1, LiteralValue::Int(1)).unwrap();
            let sheet = e.sheet_id("S").unwrap();
            let cell = |row, col| CellRef::new(sheet, Coord::from_excel(row, col, true, true));
            for (name, first, last) in [
                ("Keys", cell(1, 1), cell(3, 1)),
                ("Top", cell(1, 2), cell(1, 2)),
            ] {
                e.define_name(
                    name,
                    NamedDefinition::Range(RangeRef::new(first, last)),
                    NameScope::Workbook,
                )
                .unwrap();
            }
            let text = format!("={function}({criteria},1,{target})");
            e.set_cell_formula("S", 1, 4, parse(&text).unwrap())
                .unwrap();
            for n in [10., 20., 0., -3.] {
                e.set_cell_value("S", 3, 2, LiteralValue::Number(n))
                    .unwrap();
                e.evaluate_all().unwrap();
                assert_eq!(
                    e.get_cell_value("S", 1, 4),
                    Some(LiteralValue::Number(n)),
                    "{text} at {n}"
                );
            }
        }
    }
}

#[test]
fn open_criteria_recalculate_after_growth_without_replanning() {
    crate::builtins::load_builtins();
    let mut e = Engine::new(TestWorkbook::new(), arrow_eval_config());
    e.set_cell_value("S", 1, 1, LiteralValue::Number(1.))
        .unwrap();
    e.set_cell_value("S", 1, 2, LiteralValue::Number(10.))
        .unwrap();
    e.set_cell_formula("S", 1, 4, parse("=SUMIF(A:A,1,B1)").unwrap())
        .unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(e.get_cell_value("S", 1, 4), Some(LiteralValue::Number(10.)));
    for (col, n, sum) in [(2, 5., 10.), (1, 1., 15.), (2, 90., 100.), (1, 0., 10.)] {
        e.set_cell_value("S", 129, col, LiteralValue::Number(n))
            .unwrap();
        e.evaluate_all().unwrap();
        assert_eq!(
            e.get_cell_value("S", 1, 4),
            Some(LiteralValue::Number(sum)),
            "after {col} changed to {n}"
        );
    }
}

#[test]
fn open_target_projection_respects_the_start_of_each_copy() {
    crate::builtins::load_builtins();
    let mut e = Engine::new(TestWorkbook::new(), arrow_eval_config());
    for row in 1..=5 {
        e.set_cell_value("S", row, 1, LiteralValue::Number(1.))
            .unwrap();
        if row > 1 {
            e.set_cell_value("S", row, 2, LiteralValue::Number(10. * f64::from(row)))
                .unwrap();
        }
    }
    // The first target begins below its own formula cell.
    for (row, col, text) in [
        (1, 2, "=SUMIF(A:A,1,B3)"),
        (1, 4, "=SUMIF(A:A,1,B3)"),
        (2, 4, "=SUMIF(A:A,1,B4)"),
    ] {
        e.set_cell_formula("S", row, col, parse(text).unwrap())
            .unwrap();
    }
    for n in [40., 10., -5.] {
        e.set_cell_value("S", 4, 2, LiteralValue::Number(n))
            .unwrap();
        e.evaluate_all().unwrap();
        for (r, c, expected) in [(1, 2, 80. + n), (1, 4, 80. + n), (2, 4, 50. + n)] {
            assert_eq!(
                e.get_cell_value("S", r, c),
                Some(LiteralValue::Number(expected))
            );
        }
    }
}

#[test]
fn copied_criteria_ranges_can_grow_past_a_fixed_target() {
    use crate::engine::{FormulaIngestBatch, FormulaIngestRecord, FormulaPlaneMode};
    use std::sync::Arc;
    crate::builtins::load_builtins();
    for experimental in [false, true] {
        let mut config = arrow_eval_config();
        if experimental {
            config = config.with_formula_plane_mode(FormulaPlaneMode::AuthoritativeExperimental);
        }
        let mut e = Engine::new(TestWorkbook::new(), config);
        let mut formulas = Vec::new();
        for row in 1..=40 {
            e.set_cell_value("S", row, 1, LiteralValue::Number(1.))
                .unwrap();
            e.set_cell_value("S", row, 2, LiteralValue::Number(2.))
                .unwrap();
            let text = format!("=SUMIF(A$1:A{row},1,B$1:B$4)");
            let id = e.intern_formula_ast(&parse(&text).unwrap());
            formulas.push(FormulaIngestRecord::new(row, 3, id, Some(Arc::from(text))));
        }
        e.ingest_formula_batches(vec![FormulaIngestBatch::new("S", formulas)])
            .unwrap();
        for n in [2., 33., -5., 7.] {
            e.set_cell_value("S", 24, 2, LiteralValue::Number(n))
                .unwrap();
            e.evaluate_all().unwrap();
            for row in 1..=40 {
                let expected = 2. * f64::from(row) + if row >= 24 { n - 2. } else { 0. };
                assert_eq!(
                    e.get_cell_value("S", row, 3),
                    Some(LiteralValue::Number(expected)),
                    "experimental={experimental}, n={n}, row={row}"
                );
            }
        }
    }
}

// Repro: Arrow used-bounds cover only top rows; graph values exist below.
// With the used-bounds fix, SUMIF over whole columns should include edited rows.
#[test]
fn sumif_whole_column_includes_post_edit_rows_when_arrow_reads_disabled() {
    let cfg = arrow_eval_config(); // enable Arrow store and Arrow used-bounds (gated by has_edited)
    let wb = TestWorkbook::new();
    let mut engine = Engine::new(wb, cfg);

    // Install a small Arrow sheet with 2 columns (S and P) covering only first 10 rows
    {
        let mut ab = engine.begin_bulk_ingest_arrow();
        ab.add_sheet("Sheet1", 20, 8); // at least 20 columns so we can use S (19) and P (16)
        // Fill first 10 rows with non-matching values
        for _ in 0..10 {
            // columns are 0-based: col 19 (S=19) and col 16 (P=16) in 1-based Excel
            let mut row = vec![LiteralValue::Empty; 20];
            row[15] = LiteralValue::Number(0.0); // P column (1-based 16)
            row[18] = LiteralValue::Text("noop".into()); // S column (1-based 19)
            ab.append_row("Sheet1", &row).unwrap();
        }
        let _ = ab.finish().unwrap();
    }

    // Now edit graph values outside Arrow's top-10 used region
    // Put S50 = "target", P50 = 123
    engine
        .set_cell_value("Sheet1", 50, 19, LiteralValue::Text("target".into()))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 50, 16, LiteralValue::Int(123))
        .unwrap();
    // Criteria in D3 = "target"
    engine
        .set_cell_value("Sheet1", 3, 4, LiteralValue::Text("target".into()))
        .unwrap();

    // SUMIF(S:S, D3, P:P) in A1
    let ast = parse("=SUMIF(S:S, D3, P:P)").unwrap();
    engine.set_cell_formula("Sheet1", 1, 1, ast).unwrap();

    // Evaluate and assert it finds row 50 despite Arrow used-bounds covering only top rows
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1).unwrap(),
        LiteralValue::Number(123.0)
    );
}
