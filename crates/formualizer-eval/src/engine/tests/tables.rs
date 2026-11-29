use crate::engine::{Engine, EvalConfig};
use crate::reference::{CellRef, Coord, RangeRef};
use formualizer_common::{ExcelErrorKind, LiteralValue};

#[test]
fn structured_ref_table_column_tracks_cell_edits_via_table_vertex() {
    let ctx = crate::test_workbook::TestWorkbook::new();
    let mut engine: Engine<_> = Engine::new(ctx, EvalConfig::default());

    engine.add_sheet("Sheet1").unwrap();

    // Table region A1:B3 (header + 2 data rows)
    // Headers: Region, Amount
    // Make the non-selected column numeric so we catch over-wide selection bugs.
    engine
        .set_cell_value("Sheet1", 2, 1, LiteralValue::Number(5.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 2, 2, LiteralValue::Number(10.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 3, 1, LiteralValue::Number(7.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 3, 2, LiteralValue::Number(20.0))
        .unwrap();

    let sheet_id = engine.sheet_id("Sheet1").unwrap();
    let start = CellRef::new(sheet_id, Coord::from_excel(1, 1, true, true));
    let end = CellRef::new(sheet_id, Coord::from_excel(3, 2, true, true));
    let range = RangeRef::new(start, end);
    engine
        .define_table(
            "Sales",
            range,
            true,
            vec!["Region".into(), "Amount".into()],
            false,
        )
        .unwrap();

    let ast = formualizer_parse::parser::parse("=SUM(Sales[Amount])").unwrap();
    engine.set_cell_formula("Sheet1", 1, 4, ast).unwrap();

    let v = engine
        .evaluate_cell("Sheet1", 1, 4)
        .unwrap()
        .expect("computed value");
    assert_eq!(v, LiteralValue::Number(30.0));

    // Edit a precedent cell inside the table and ensure the table-dependent formula is dirtied.
    engine
        .set_cell_value("Sheet1", 2, 2, LiteralValue::Number(100.0))
        .unwrap();
    let v2 = engine
        .evaluate_cell("Sheet1", 1, 4)
        .unwrap()
        .expect("computed value");
    assert_eq!(v2, LiteralValue::Number(120.0));
}

#[test]
fn table_resize_without_cell_edits_rebuilds_dependencies_and_journal_replay() {
    use crate::engine::ChangeEvent;
    use crate::engine::graph::editor::undo_engine::UndoEngine;
    let mut engine = Engine::new(
        crate::test_workbook::TestWorkbook::new(),
        EvalConfig::default(),
    );
    engine.add_sheet("Sheet1").unwrap();
    for row in 2..=4 {
        engine
            .set_cell_value("Sheet1", row, 1, LiteralValue::Number(row as f64))
            .unwrap();
    }
    let sheet = engine.sheet_id("Sheet1").unwrap();
    engine
        .define_table(
            "Orders",
            RangeRef::new(
                CellRef::new(sheet, Coord::from_excel(1, 1, true, true)),
                CellRef::new(sheet, Coord::from_excel(2, 1, true, true)),
            ),
            true,
            vec!["seats".into()],
            false,
        )
        .unwrap();
    engine
        .set_cell_formula(
            "Sheet1",
            1,
            3,
            formualizer_parse::parser::parse("=SUM(Orders[seats])").unwrap(),
        )
        .unwrap();
    assert_eq!(
        engine.evaluate_cell("Sheet1", 1, 3).unwrap(),
        Some(LiteralValue::Number(2.0))
    );
    engine.resize_table("Orders", 4).unwrap();
    assert_eq!(
        engine.evaluate_cell("Sheet1", 1, 3).unwrap(),
        Some(LiteralValue::Number(9.0))
    );

    let (_, journal) = engine
        .action_atomic_journal("shrink", |tx| {
            tx.resize_table("Orders", 2)?;
            Ok(())
        })
        .unwrap();
    assert!(
        journal
            .graph
            .events
            .iter()
            .any(|event| matches!(event, ChangeEvent::TableResized { .. }))
    );
    assert_eq!(
        engine.evaluate_cell("Sheet1", 1, 3).unwrap(),
        Some(LiteralValue::Number(2.0))
    );
    let mut undo = UndoEngine::new();
    undo.push_action(journal);
    engine.undo_action(&mut undo).unwrap();
    assert_eq!(engine.table_metadata("Orders").unwrap().end_row, 4);
    assert_eq!(
        engine.evaluate_cell("Sheet1", 1, 3).unwrap(),
        Some(LiteralValue::Number(9.0))
    );
    engine.redo_action(&mut undo).unwrap();
    assert_eq!(engine.table_metadata("Orders").unwrap().end_row, 2);
    assert_eq!(
        engine.evaluate_cell("Sheet1", 1, 3).unwrap(),
        Some(LiteralValue::Number(2.0))
    );
    assert!(engine.resize_table("Orders", 0).is_err());
    assert!(engine.resize_table("Orders", 1).is_err());
    assert!(engine.resize_table("Orders", 1_048_577).is_err());
}

#[test]
fn structured_ref_this_row_column_rewrites_to_concrete_cell() {
    let ctx = crate::test_workbook::TestWorkbook::new();
    let mut engine: Engine<_> = Engine::new(ctx, EvalConfig::default());

    engine.add_sheet("Sheet1").unwrap();

    // Table region A1:C3 (header + 2 data rows)
    // Headers: Region, Amount, Double
    engine
        .set_cell_value("Sheet1", 2, 1, LiteralValue::Text("N".into()))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 2, 2, LiteralValue::Number(10.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 3, 1, LiteralValue::Text("S".into()))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 3, 2, LiteralValue::Number(20.0))
        .unwrap();

    let sheet_id = engine.sheet_id("Sheet1").unwrap();
    let start = CellRef::new(sheet_id, Coord::from_excel(1, 1, true, true));
    let end = CellRef::new(sheet_id, Coord::from_excel(3, 3, true, true));
    let range = RangeRef::new(start, end);
    engine
        .define_table(
            "Sales",
            range,
            true,
            vec!["Region".into(), "Amount".into(), "Double".into()],
            false,
        )
        .unwrap();

    // Formula inside the table: Double = [@Amount] * 2
    let f2 = formualizer_parse::parser::parse("=[@Amount]*2").unwrap();
    engine.set_cell_formula("Sheet1", 2, 3, f2).unwrap();
    let f3 = formualizer_parse::parser::parse("=[@[Amount]]*2").unwrap();
    engine.set_cell_formula("Sheet1", 3, 3, f3).unwrap();

    let v2 = engine
        .evaluate_cell("Sheet1", 2, 3)
        .unwrap()
        .expect("computed value");
    assert_eq!(v2, LiteralValue::Number(20.0));
    let v3 = engine
        .evaluate_cell("Sheet1", 3, 3)
        .unwrap()
        .expect("computed value");
    assert_eq!(v3, LiteralValue::Number(40.0));

    // Editing Amount should dirty and recompute the this-row dependents.
    engine
        .set_cell_value("Sheet1", 2, 2, LiteralValue::Number(100.0))
        .unwrap();
    let v2b = engine
        .evaluate_cell("Sheet1", 2, 3)
        .unwrap()
        .expect("computed value");
    assert_eq!(v2b, LiteralValue::Number(200.0));
}

#[test]
fn structured_ref_bracket_table_shorthand_selects_data_body() {
    let ctx = crate::test_workbook::TestWorkbook::new();
    let mut engine: Engine<_> = Engine::new(ctx, EvalConfig::default());

    engine.add_sheet("Sheet1").unwrap();

    // Table region A1:B3 (header + 2 data rows)
    // Headers: Region, Amount
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(100.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 2, 1, LiteralValue::Number(5.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 2, 2, LiteralValue::Number(10.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 3, 1, LiteralValue::Number(7.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 3, 2, LiteralValue::Number(20.0))
        .unwrap();

    let sheet_id = engine.sheet_id("Sheet1").unwrap();
    let start = CellRef::new(sheet_id, Coord::from_excel(1, 1, true, true));
    let end = CellRef::new(sheet_id, Coord::from_excel(3, 2, true, true));
    let range = RangeRef::new(start, end);
    engine
        .define_table(
            "Sales",
            range,
            true,
            vec!["Region".into(), "Amount".into()],
            false,
        )
        .unwrap();

    let ast = formualizer_parse::parser::parse("=SUM([Sales])").unwrap();
    engine.set_cell_formula("Sheet1", 1, 4, ast).unwrap();

    // Header cell (B1=100) should not be included; only data body should contribute.
    let v = engine
        .evaluate_cell("Sheet1", 1, 4)
        .unwrap()
        .expect("computed value");
    assert_eq!(v, LiteralValue::Number(42.0));
}

#[test]
fn structured_ref_table_name_resolution_is_case_insensitive_by_default() {
    let ctx = crate::test_workbook::TestWorkbook::new();
    let mut engine: Engine<_> = Engine::new(ctx, EvalConfig::default());

    engine.add_sheet("Sheet1").unwrap();

    // Table region A1:B3 (header + 2 data rows)
    engine
        .set_cell_value("Sheet1", 2, 2, LiteralValue::Number(10.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 3, 2, LiteralValue::Number(20.0))
        .unwrap();

    let sheet_id = engine.sheet_id("Sheet1").unwrap();
    let start = CellRef::new(sheet_id, Coord::from_excel(1, 1, true, true));
    let end = CellRef::new(sheet_id, Coord::from_excel(3, 2, true, true));
    let range = RangeRef::new(start, end);
    engine
        .define_table(
            "Sales",
            range,
            true,
            vec!["Region".into(), "Amount".into()],
            false,
        )
        .unwrap();

    // Reference the table using different casing.
    let ast = formualizer_parse::parser::parse("=SUM(sales[Amount])").unwrap();
    engine.set_cell_formula("Sheet1", 1, 4, ast).unwrap();
    let v = engine
        .evaluate_cell("Sheet1", 1, 4)
        .unwrap()
        .expect("computed value");
    assert_eq!(v, LiteralValue::Number(30.0));
}

#[test]
fn structured_ref_unicode_table_and_column_resolution_is_case_insensitive_by_default() {
    let ctx = crate::test_workbook::TestWorkbook::new();
    let mut engine: Engine<_> = Engine::new(ctx, EvalConfig::default());

    engine.add_sheet("Sheet1").unwrap();

    engine
        .set_cell_value("Sheet1", 2, 2, LiteralValue::Number(10.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 3, 2, LiteralValue::Number(20.0))
        .unwrap();

    let sheet_id = engine.sheet_id("Sheet1").unwrap();
    let start = CellRef::new(sheet_id, Coord::from_excel(1, 1, true, true));
    let end = CellRef::new(sheet_id, Coord::from_excel(3, 2, true, true));
    let range = RangeRef::new(start, end);
    engine
        .define_table(
            "Продажи",
            range,
            true,
            vec!["Регион".into(), "Сумма".into()],
            false,
        )
        .unwrap();

    let ast = formualizer_parse::parser::parse("=SUM(продажи[сумма])").unwrap();
    engine.set_cell_formula("Sheet1", 1, 4, ast).unwrap();
    let v = engine
        .evaluate_cell("Sheet1", 1, 4)
        .unwrap()
        .expect("computed value");
    assert_eq!(v, LiteralValue::Number(30.0));
}

#[test]
fn table_definition_rejects_case_insensitive_collisions() {
    let ctx = crate::test_workbook::TestWorkbook::new();
    let mut engine: Engine<_> = Engine::new(ctx, EvalConfig::default());
    engine.add_sheet("Sheet1").unwrap();

    let sheet_id = engine.sheet_id("Sheet1").unwrap();
    let start = CellRef::new(sheet_id, Coord::from_excel(1, 1, true, true));
    let end = CellRef::new(sheet_id, Coord::from_excel(1, 1, true, true));
    let range = RangeRef::new(start, end);

    engine
        .define_table("Sales", range, true, vec!["A".into()], false)
        .unwrap();

    let err = engine
        .define_table("sales", range, true, vec!["A".into()], false)
        .expect_err("expected collision error");
    assert_eq!(err.kind, ExcelErrorKind::Name);
}

#[test]
fn empty_table_rectangles_obstruct_spills_before_dependents_are_published() {
    for (header, totals) in [(false, false), (true, false), (false, true)] {
        let mut engine = Engine::new(
            crate::test_workbook::TestWorkbook::new(),
            EvalConfig::default(),
        );
        let id = engine.add_sheet("Sheet1").unwrap();
        engine
            .define_table(
                "Table1",
                RangeRef::new(
                    CellRef::new(id, Coord::from_excel(2, 2, true, true)),
                    CellRef::new(id, Coord::from_excel(4, 2, true, true)),
                ),
                header,
                vec!["Qty".into()],
                totals,
            )
            .unwrap();
        engine
            .set_cell_formula(
                "Sheet1",
                1,
                2,
                formualizer_parse::parser::parse("=SEQUENCE(3)").unwrap(),
            )
            .unwrap();
        engine
            .set_cell_formula(
                "Sheet1",
                1,
                4,
                formualizer_parse::parser::parse("=SUM(B1)").unwrap(),
            )
            .unwrap();
        engine.evaluate_all().unwrap();
        for col in [2, 4] {
            assert!(
                matches!(engine.get_cell_value("Sheet1",1,col),Some(LiteralValue::Error(e)) if e.kind==ExcelErrorKind::Spill)
            );
        }
    }
}

#[test]
fn structured_ref_complete_specifiers_this_row_spans_and_escaped_headers() {
    let mut engine = Engine::new(
        crate::test_workbook::TestWorkbook::new(),
        EvalConfig::default(),
    );
    let sid = engine.add_sheet("SalesSheet").unwrap();
    engine.add_sheet("OtherSheet").unwrap();

    // Table 1: Sales (A1:D5) — Header row 1, Data rows 2..=4, Totals row 5
    for (c, h) in ["Item", "Qty", "Unit Cost", "Amount"].iter().enumerate() {
        engine
            .set_cell_value(
                "SalesSheet",
                1,
                (c + 1) as u32,
                LiteralValue::Text((*h).into()),
            )
            .unwrap();
    }
    let data = [
        ("Widget", 5.0, 20.0),
        ("Gadget", 5.0, 40.0),
        ("Doohickey", 3.0, 60.0),
    ];
    for (i, (item, qty, cost)) in data.iter().enumerate() {
        let r = (i + 2) as u32;
        engine
            .set_cell_value("SalesSheet", r, 1, LiteralValue::Text((*item).into()))
            .unwrap();
        engine
            .set_cell_value("SalesSheet", r, 2, LiteralValue::Number(*qty))
            .unwrap();
        engine
            .set_cell_value("SalesSheet", r, 3, LiteralValue::Number(*cost))
            .unwrap();
        engine
            .set_cell_formula(
                "SalesSheet",
                r,
                4,
                formualizer_parse::parser::parse(
                    "=Sales[[#This Row],[Qty]]*Sales[[#This Row],[Unit Cost]]",
                )
                .unwrap(),
            )
            .unwrap();
    }
    engine
        .set_cell_value("SalesSheet", 5, 1, LiteralValue::Text("Total".into()))
        .unwrap();
    engine
        .set_cell_formula(
            "SalesSheet",
            5,
            2,
            formualizer_parse::parser::parse("=SUBTOTAL(109,Sales[Qty])").unwrap(),
        )
        .unwrap();
    engine
        .set_cell_formula(
            "SalesSheet",
            5,
            3,
            formualizer_parse::parser::parse("=SUBTOTAL(101,Sales[Unit Cost])").unwrap(),
        )
        .unwrap();
    engine
        .set_cell_formula(
            "SalesSheet",
            5,
            4,
            formualizer_parse::parser::parse("=SUBTOTAL(109,Sales[Amount])").unwrap(),
        )
        .unwrap();

    engine
        .define_table(
            "Sales",
            RangeRef::new(
                CellRef::new(sid, Coord::from_excel(1, 1, true, true)),
                CellRef::new(sid, Coord::from_excel(5, 4, true, true)),
            ),
            true,
            vec![
                "Item".into(),
                "Qty".into(),
                "Unit Cost".into(),
                "Amount".into(),
            ],
            true,
        )
        .unwrap();

    // Table 2 on same sheet: Inventory (A15:C18) with bracket-escaped header `SKU [Code]`
    engine
        .set_cell_value("SalesSheet", 15, 1, LiteralValue::Text("SKU [Code]".into()))
        .unwrap();
    engine
        .set_cell_value("SalesSheet", 15, 2, LiteralValue::Text("Stock".into()))
        .unwrap();
    engine
        .set_cell_value("SalesSheet", 15, 3, LiteralValue::Text("Note".into()))
        .unwrap();
    for (idx, (sku, stock)) in [("A-1", 10.0), ("B-2", 25.0), ("C-3", 15.0)]
        .iter()
        .enumerate()
    {
        let r = (16 + idx) as u32;
        engine
            .set_cell_value("SalesSheet", r, 1, LiteralValue::Text((*sku).into()))
            .unwrap();
        engine
            .set_cell_value("SalesSheet", r, 2, LiteralValue::Number(*stock))
            .unwrap();
    }
    engine
        .define_table(
            "Inventory",
            RangeRef::new(
                CellRef::new(sid, Coord::from_excel(15, 1, true, true)),
                CellRef::new(sid, Coord::from_excel(18, 3, true, true)),
            ),
            true,
            vec!["SKU [Code]".into(), "Stock".into(), "Note".into()],
            false,
        )
        .unwrap();

    // Probes on SalesSheet
    let probes: &[(&str, u32, u32, &str, LiteralValue)] = &[
        // Same-sheet #This Row outside table columns (data rows -> valid)
        (
            "SalesSheet",
            2,
            6,
            "=Sales[[#This Row],[Amount]]",
            LiteralValue::Number(100.0),
        ),
        (
            "SalesSheet",
            3,
            6,
            "=Sales[@[Unit Cost]]",
            LiteralValue::Number(40.0),
        ),
        (
            "SalesSheet",
            4,
            6,
            "=Sales[@Qty]",
            LiteralValue::Number(3.0),
        ),
        // #This Row multi-column span & @ shorthand span
        (
            "SalesSheet",
            2,
            8,
            "=SUM(Sales[[#This Row],[Qty]:[Amount]])",
            LiteralValue::Number(125.0),
        ),
        (
            "SalesSheet",
            2,
            9,
            "=SUM(Sales[@[Qty]:[Amount]])",
            LiteralValue::Number(125.0),
        ),
        // #This Row out-of-body (header row 1, totals row 5, below table row 7, other sheet) -> #VALUE!
        (
            "SalesSheet",
            1,
            6,
            "=Sales[[#This Row],[Amount]]",
            LiteralValue::Error(formualizer_common::ExcelError::new(ExcelErrorKind::Value)),
        ),
        (
            "SalesSheet",
            5,
            6,
            "=Sales[[#This Row],[Amount]]",
            LiteralValue::Error(formualizer_common::ExcelError::new(ExcelErrorKind::Value)),
        ),
        (
            "SalesSheet",
            7,
            6,
            "=Sales[[#This Row],[Amount]]",
            LiteralValue::Error(formualizer_common::ExcelError::new(ExcelErrorKind::Value)),
        ),
        (
            "OtherSheet",
            2,
            1,
            "=Sales[[#This Row],[Amount]]",
            LiteralValue::Error(formualizer_common::ExcelError::new(ExcelErrorKind::Value)),
        ),
        // Column spans & reversed column spans
        (
            "SalesSheet",
            3,
            7,
            "=SUM(Sales[[Qty]:[Amount]])",
            LiteralValue::Number(613.0),
        ),
        (
            "SalesSheet",
            4,
            7,
            "=SUM(Sales[[Amount]:[Qty]])",
            LiteralValue::Number(613.0),
        ),
        // Special item combinations: #Totals, #Headers, #All, #Data
        (
            "SalesSheet",
            5,
            7,
            "=Sales[[#Totals],[Amount]]",
            LiteralValue::Number(480.0),
        ),
        (
            "SalesSheet",
            6,
            7,
            "=Sales[[#Headers],[Unit Cost]]",
            LiteralValue::Text("Unit Cost".into()),
        ),
        (
            "SalesSheet",
            7,
            7,
            "=COUNTA(Sales[#All])",
            LiteralValue::Number(20.0),
        ),
        (
            "SalesSheet",
            8,
            7,
            "=COUNT(Sales[#Data])",
            LiteralValue::Number(9.0),
        ),
        (
            "SalesSheet",
            9,
            7,
            "=ROWS(Sales[#Data])",
            LiteralValue::Number(3.0),
        ),
        (
            "SalesSheet",
            10,
            7,
            "=SUM(Sales[#Data])",
            LiteralValue::Number(613.0),
        ),
        (
            "SalesSheet",
            11,
            7,
            "=COUNTA(Sales[#Headers])",
            LiteralValue::Number(4.0),
        ),
        // Second table on same sheet + bracket-escaped header
        (
            "SalesSheet",
            16,
            5,
            "=COUNTA(Inventory[SKU '[Code']])",
            LiteralValue::Number(3.0),
        ),
        (
            "SalesSheet",
            17,
            5,
            "=SUM(Inventory[Stock])",
            LiteralValue::Number(50.0),
        ),
        // Cross-sheet table ref
        (
            "OtherSheet",
            1,
            1,
            "=SUM(Sales[Amount])",
            LiteralValue::Number(480.0),
        ),
    ];

    for &(sheet, r, c, formula, _) in probes {
        engine
            .set_cell_formula(
                sheet,
                r,
                c,
                formualizer_parse::parser::parse(formula).unwrap(),
            )
            .unwrap();
    }
    engine.evaluate_all().unwrap();

    // Calculated column & totals row inside Sales
    assert_eq!(
        engine.get_cell_value("SalesSheet", 2, 4),
        Some(LiteralValue::Number(100.0))
    );
    assert_eq!(
        engine.get_cell_value("SalesSheet", 3, 4),
        Some(LiteralValue::Number(200.0))
    );
    assert_eq!(
        engine.get_cell_value("SalesSheet", 4, 4),
        Some(LiteralValue::Number(180.0))
    );
    assert_eq!(
        engine.get_cell_value("SalesSheet", 5, 2),
        Some(LiteralValue::Number(13.0))
    );
    assert_eq!(
        engine.get_cell_value("SalesSheet", 5, 3),
        Some(LiteralValue::Number(40.0))
    );
    assert_eq!(
        engine.get_cell_value("SalesSheet", 5, 4),
        Some(LiteralValue::Number(480.0))
    );

    for &(sheet, r, c, formula, ref expected) in probes {
        let got = engine.get_cell_value(sheet, r, c);
        match (got, expected) {
            (Some(LiteralValue::Error(ge)), LiteralValue::Error(ee)) => {
                assert_eq!(ge.kind, ee.kind, "{sheet}!R{r}C{c} ({formula})");
            }
            (got, exp) => assert_eq!(got.as_ref(), Some(exp), "{sheet}!R{r}C{c} ({formula})"),
        }
    }
}
