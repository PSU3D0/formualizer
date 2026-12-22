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
        // #This Row out-of-body (header row 1, totals row 5, below table row 7) -> #VALUE!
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
        // On another sheet, #This Row is the formula's row number, as in any
        // implicit intersection: data rows select, others are #VALUE!.
        (
            "OtherSheet",
            2,
            1,
            "=Sales[[#This Row],[Amount]]",
            LiteralValue::Number(100.0),
        ),
        (
            "OtherSheet",
            3,
            1,
            "=Sales[@Qty]+Sales[[#This Row],[Amount]]",
            LiteralValue::Number(205.0),
        ),
        (
            "OtherSheet",
            4,
            1,
            "=SUM(Sales[@[Qty]:[Unit Cost]])",
            LiteralValue::Number(63.0),
        ),
        (
            "OtherSheet",
            5,
            1,
            "=Sales[[#This Row],[Amount]]",
            LiteralValue::Error(formualizer_common::ExcelError::new(ExcelErrorKind::Value)),
        ),
        (
            "OtherSheet",
            1,
            2,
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

fn calculated_table(last_row: u32, totals: bool) -> Engine<crate::test_workbook::TestWorkbook> {
    let mut engine = Engine::new(
        crate::test_workbook::TestWorkbook::new(),
        EvalConfig::default(),
    );
    let sheet = engine.add_sheet("Sheet1").unwrap();
    engine
        .define_table(
            "Data",
            RangeRef::new(
                CellRef::new_absolute(sheet, 0, 0),
                CellRef::new_absolute(sheet, last_row - 1, 2),
            ),
            true,
            vec!["Key".into(), "Cost".into(), "Calc".into()],
            totals,
        )
        .unwrap();
    engine
}

#[test]
fn named_table_demand_matches_the_selected_cells() {
    // Every cell is a dirty formula, so its presence in storage after demand
    // tells us exactly which part of the table the reader scheduled.
    for (spec, rows, cols) in [
        ("Data[[#This Row],[Key]]", 3..=3, 1..=1),
        ("Data[[#This Row],[Key]:[Cost]]", 3..=3, 1..=2),
        ("Data[#This Row]", 3..=3, 1..=3),
        ("Data[Key]", 2..=4, 1..=1),
        ("Data[#Headers]", 1..=1, 1..=3),
        ("Data[#Totals]", 5..=5, 1..=3),
        ("Data[#Data]", 2..=4, 1..=3),
        ("Data[#All]", 1..=5, 1..=3),
        ("Data[[#Headers],[Key]]", 1..=1, 1..=1),
        ("Data[[Cost]:[Calc]]", 2..=4, 2..=3),
    ] {
        let mut engine = calculated_table(5, true);
        let mut expected = 0;
        for row in 1..=5 {
            for col in 1..=3 {
                let n = 10 * row + col;
                engine
                    .set_cell_formula(
                        "Sheet1",
                        row,
                        col,
                        formualizer_parse::parse(format!("={n}")).unwrap(),
                    )
                    .unwrap();
                if rows.contains(&row) && cols.contains(&col) {
                    expected += n;
                }
            }
        }
        engine
            .set_cell_formula(
                "Sheet1",
                3,
                4,
                formualizer_parse::parse(format!("=SUM({spec})")).unwrap(),
            )
            .unwrap();
        assert_eq!(
            engine.evaluate_cell("Sheet1", 3, 4).unwrap(),
            Some(LiteralValue::Number(expected.into())),
            "{spec}"
        );
        for row in 1..=5 {
            for col in 1..=3 {
                assert_eq!(
                    engine.get_cell_value("Sheet1", row, col).is_some(),
                    rows.contains(&row) && cols.contains(&col),
                    "{spec} at {row},{col}"
                );
            }
        }
        engine
            .set_cell_value(
                "Sheet1",
                *rows.start(),
                *cols.start(),
                LiteralValue::Number(0.0),
            )
            .unwrap();
        engine.evaluate_all().unwrap();
        assert_eq!(
            engine.get_cell_value("Sheet1", 3, 4),
            Some(LiteralValue::Number(
                (expected - (10 * rows.start() + cols.start())).into()
            )),
            "{spec} after edit"
        );
    }
}

#[test]
fn current_row_rebinds_at_body_boundaries_and_detects_self_cycles() {
    use formualizer_parse::parse;
    let mut engine = calculated_table(4, true);
    engine.add_sheet("Other").unwrap();
    for row in 1..=5 {
        engine
            .set_cell_value("Sheet1", row, 1, LiteralValue::Number(row.into()))
            .unwrap();
        engine
            .set_cell_formula(
                "Sheet1",
                row,
                4,
                parse("=Data[[#This Row],[Key]]+1").unwrap(),
            )
            .unwrap();
    }
    engine
        .set_cell_formula("Other", 2, 1, parse("=Data[[#This Row],[Key]]+1").unwrap())
        .unwrap();
    engine
        .set_cell_formula(
            "Sheet1",
            2,
            5,
            parse("=Data[[#This Row],[Missing]]+1").unwrap(),
        )
        .unwrap();
    engine
        .set_cell_formula(
            "Sheet1",
            2,
            3,
            parse("=Data[[#This Row],[Calc]]+1").unwrap(),
        )
        .unwrap();
    let expect_error = |actual, kind| {
        assert!(
            matches!(actual, Some(LiteralValue::Error(ref e)) if e.kind == kind),
            "expected {kind:?}, got {actual:?}"
        )
    };
    for row in [1, 4, 5] {
        expect_error(
            engine.evaluate_cell("Sheet1", row, 4).unwrap(),
            ExcelErrorKind::Value,
        );
    }
    // On another sheet the formula's row selects the table row.
    assert_eq!(
        engine.evaluate_cell("Other", 2, 1).unwrap(),
        Some(LiteralValue::Number(3.0))
    );
    engine
        .set_cell_value("Sheet1", 2, 1, LiteralValue::Number(20.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Other", 2, 1),
        Some(LiteralValue::Number(21.0))
    );
    engine
        .set_cell_value("Sheet1", 2, 1, LiteralValue::Number(2.0))
        .unwrap();
    expect_error(
        engine.evaluate_cell("Sheet1", 2, 5).unwrap(),
        ExcelErrorKind::Ref,
    );
    expect_error(
        engine.evaluate_cell("Sheet1", 2, 3).unwrap(),
        ExcelErrorKind::Circ,
    );
    engine.resize_table("Data", 6).unwrap();
    engine.evaluate_all().unwrap();
    for row in 2..=5 {
        assert_eq!(
            engine.get_cell_value("Sheet1", row, 4),
            Some(LiteralValue::Number((row + 1).into()))
        );
    }
    engine.resize_table("Data", 4).unwrap();
    expect_error(
        engine.evaluate_cell("Sheet1", 5, 4).unwrap(),
        ExcelErrorKind::Value,
    );

    // The graph exposes removal and definition as its name-change operations.
    // A new table at the same coordinates cannot satisfy the old name.
    let entry = engine.graph.resolve_table_entry("Data").unwrap().clone();
    engine.graph.delete_table("Data").unwrap();
    engine
        .define_table("Moved", entry.range, true, entry.headers.clone(), true)
        .unwrap();
    expect_error(
        engine.evaluate_cell("Sheet1", 2, 4).unwrap(),
        ExcelErrorKind::Name,
    );
    engine.graph.delete_table("Moved").unwrap();
    engine
        .define_table("Data", entry.range, true, entry.headers, true)
        .unwrap();
    assert_eq!(
        engine.evaluate_cell("Sheet1", 2, 4).unwrap(),
        Some(LiteralValue::Number(3.0))
    );
}

#[test]
fn overlapping_formula_ranges_queue_each_cell_once() {
    use formualizer_parse::parse;
    let mut engine = Engine::new(
        crate::test_workbook::TestWorkbook::new(),
        EvalConfig::default(),
    );
    let rows = 160;
    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=1").unwrap())
        .unwrap();
    // Each row depends on every earlier row. The depth-first walk encounters
    // those same precedents while most are still waiting on the stack.
    let items = (2..=rows).map(|r| (r, 1, parse(format!("=MAX(A$1:A{})+1", r - 1)).unwrap()));
    engine.bulk_set_formulas("Sheet1", items).unwrap();
    assert_eq!(
        engine.evaluate_cell("Sheet1", rows, 1).unwrap(),
        Some(LiteralValue::Number(rows.into()))
    );
    let probe = engine.recalc_reuse_probe();
    assert!(
        probe.demand_stack_peak > 1 && probe.demand_stack_peak <= rows as usize,
        "{probe:?}"
    );
}

#[test]
fn single_cell_demand_in_a_large_staged_calculated_table() {
    // 50,000 independently stored calculated cells, the WASM overflow threshold.
    let mut engine = calculated_table(25_001, false);
    engine.config.defer_graph_building = true;
    engine.stage_formula_text("Sheet1", 2, 1, "=40+2".into());
    for row in 2..=25_001 {
        for col in 2..=3 {
            engine.stage_formula_text("Sheet1", row, col, "=Data[[#This Row],[Key]]+1".into());
        }
    }
    assert_eq!(
        engine.evaluate_cell("Sheet1", 2, 2).unwrap(),
        Some(LiteralValue::Number(43.0))
    );
    assert_eq!(engine.staged_formula_count(), 49_999);
    assert_eq!(engine.get_cell_value("Sheet1", 2, 3), None);
    assert_eq!(engine.get_cell_value("Sheet1", 25_001, 2), None);
}

#[test]
fn named_table_families_bind_each_members_row_literals_and_column() {
    const LAST_ROW: u32 = 121;
    let mut engine = calculated_table(LAST_ROW, false);
    for row in 2..=LAST_ROW {
        engine
            .set_cell_value("Sheet1", row, 1, LiteralValue::Number(row.into()))
            .unwrap();
        engine
            .set_cell_value("Sheet1", row, 2, LiteralValue::Number((100 + row).into()))
            .unwrap();
    }
    for (col, header) in [(4, "Key"), (5, "Cost")] {
        let formulas = (2..=LAST_ROW).map(|row| {
            let formula = format!("=Data[[#This Row],[{header}]]+A{row}*{row}");
            (row, col, formualizer_parse::parse(formula).unwrap())
        });
        engine.bulk_set_formulas("Sheet1", formulas).unwrap();
    }
    engine.evaluate_all().unwrap();
    assert!(
        engine.family_members_for_test() > 0,
        "expected a family evaluation run"
    );
    for row in 2..=LAST_ROW {
        for (col, offset) in [(4, 0), (5, 100)] {
            assert_eq!(
                engine.get_cell_value("Sheet1", row, col),
                Some(LiteralValue::Number((offset + row + row * row).into()))
            );
        }
    }

    // Swap the column identities without editing any cells. Rebinding the
    // table symbol must move both existing families' projected edges.
    let entry = engine.graph.resolve_table_entry("Data").unwrap().clone();
    engine
        .graph
        .update_table(
            "Data",
            entry.range,
            true,
            vec!["Cost".into(), "Key".into(), "Calc".into()],
            false,
        )
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 2, 4),
        Some(LiteralValue::Number(106.0))
    );
    assert_eq!(
        engine.get_cell_value("Sheet1", 2, 5),
        Some(LiteralValue::Number(6.0))
    );
    engine
        .set_cell_value("Sheet1", 2, 2, LiteralValue::Number(500.0))
        .unwrap();
    assert_eq!(
        engine.evaluate_cell("Sheet1", 2, 4).unwrap(),
        Some(LiteralValue::Number(504.0))
    );
}

#[test]
fn formula_names_resolve_this_row_in_their_evaluation_context() {
    use crate::engine::named_range::{NameScope, NamedDefinition};
    use formualizer_parse::parse;
    let mut engine = calculated_table(4, false);
    let entry = engine.graph.resolve_table_entry("Data").unwrap().clone();
    engine
        .graph
        .update_table("Data", entry.range, false, entry.headers, false)
        .unwrap();
    let scope = NameScope::Sheet(entry.range.start.sheet_id);
    let selection = parse("=SUM(Data[[#This Row],[Key]])").unwrap();
    engine
        .define_name(
            "FirstKey",
            NamedDefinition::Formula {
                ast: selection.clone(),
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            },
            scope,
        )
        .unwrap();
    engine
        .define_caller_relative_name("MyKey", selection, scope)
        .unwrap();
    for (row, f) in [(1, "=10+1"), (3, "=20+2")] {
        engine
            .set_cell_formula("Sheet1", row, 1, parse(f).unwrap())
            .unwrap();
    }
    engine
        .set_cell_formula("Sheet1", 3, 4, parse("=FirstKey+MyKey").unwrap())
        .unwrap();
    assert_eq!(
        engine.evaluate_cell("Sheet1", 3, 4).unwrap(),
        Some(LiteralValue::Number(33.0))
    );
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(50.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 3, 4),
        Some(LiteralValue::Number(72.0))
    );
}

#[test]
fn index_and_offset_select_cells_of_a_structured_reference() {
    use formualizer_parse::parse;
    // Data: Sheet1!A1:C5, headers in row 1, data rows 2..=4, totals row 5.
    let mut engine = calculated_table(5, true);
    engine.add_sheet("Out").unwrap();
    for row in 2..=4u32 {
        engine
            .set_cell_value("Sheet1", row, 1, LiteralValue::Number(row.into()))
            .unwrap();
        engine
            .set_cell_value("Sheet1", row, 2, LiteralValue::Number(f64::from(row) * 1.5))
            .unwrap();
    }
    engine
        .set_cell_value("Sheet1", 3, 3, LiteralValue::Text("txt".into()))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Text("Cost".into()))
        .unwrap();
    let formulas = [
        "=INDEX(Data[Cost],2)",
        "=LET(t,Data[Cost],INDEX(t,3))",
        "=SUM(INDEX(Data[#Data],0,2))",
        "=ROW(INDEX(Data[Key],3))",
        "=INDEX(Data[#Headers],1,2)",
        "=SUM(OFFSET(Data[Key],1,0))",
        "=SUM(OFFSET(Data[Key],0,1,2,1))",
        "=SUM(INDEX(Data[Calc],2),1)",
        "=INDEX(Data[Cost],4)",
    ];
    for (i, f) in formulas.iter().enumerate() {
        engine
            .set_cell_formula("Out", i as u32 + 1, 1, parse(f).unwrap())
            .unwrap();
    }
    engine.evaluate_all().unwrap();
    let n = |v: f64| Some(LiteralValue::Number(v));
    let expected = [
        n(4.5),
        n(6.0),
        n(13.5),
        n(4.0),
        Some(LiteralValue::Text("Cost".into())),
        n(7.0),
        n(7.5),
        n(1.0),
    ];
    for (i, want) in expected.iter().enumerate() {
        assert_eq!(
            engine.get_cell_value("Out", i as u32 + 1, 1),
            *want,
            "{}",
            formulas[i]
        );
    }
    assert!(matches!(
        engine.get_cell_value("Out", 9, 1),
        Some(LiteralValue::Error(ref e)) if e.kind == ExcelErrorKind::Ref
    ));
}

#[test]
fn nested_index_and_offset_keep_the_current_row_of_a_this_row_reference() {
    use formualizer_parse::parse;
    // Data: Sheet1!A1:C4, headers in row 1, data rows 2..=4.
    let mut engine = calculated_table(4, false);
    for row in 2..=4u32 {
        engine
            .set_cell_value("Sheet1", row, 2, LiteralValue::Number(f64::from(row) * 1.5))
            .unwrap();
        // Inside the table (Calc) and beside it, on each data row.
        engine
            .set_cell_formula(
                "Sheet1",
                row,
                3,
                parse("=SUM(INDEX(Data[@Cost],1))").unwrap(),
            )
            .unwrap();
        engine
            .set_cell_formula(
                "Sheet1",
                row,
                4,
                parse("=SUM(OFFSET(Data[@Cost],0,0))").unwrap(),
            )
            .unwrap();
        // The nested call in a reference position: by-ref `ROW` and `:`.
        engine
            .set_cell_formula(
                "Sheet1",
                row,
                5,
                parse("=ROW(INDEX(Data[@Cost],1))").unwrap(),
            )
            .unwrap();
        engine
            .set_cell_formula(
                "Sheet1",
                row,
                6,
                parse("=SUM(B2:INDEX(Data[@Cost],1))").unwrap(),
            )
            .unwrap();
    }
    engine.evaluate_all().unwrap();
    for row in 2..=4u32 {
        let want = Some(LiteralValue::Number(f64::from(row) * 1.5));
        assert_eq!(
            engine.get_cell_value("Sheet1", row, 3),
            want,
            "INDEX row {row}"
        );
        assert_eq!(
            engine.get_cell_value("Sheet1", row, 4),
            want,
            "OFFSET row {row}"
        );
        assert_eq!(
            engine.get_cell_value("Sheet1", row, 5),
            Some(LiteralValue::Number(row.into())),
            "ROW row {row}"
        );
        let through: f64 = (2..=row).map(|r| f64::from(r) * 1.5).sum();
        assert_eq!(
            engine.get_cell_value("Sheet1", row, 6),
            Some(LiteralValue::Number(through)),
            "range row {row}"
        );
    }
}

#[test]
fn nested_index_range_tracks_interior_edits_across_sheets() {
    use formualizer_parse::parse;

    let mut engine = calculated_table(5, true);
    engine.add_sheet("Out").unwrap();
    for row in 2..=4 {
        engine
            .set_cell_value("Sheet1", row, 1, LiteralValue::Number(f64::from(row)))
            .unwrap();
        engine
            .set_cell_value("Sheet1", row, 2, LiteralValue::Number(f64::from(row) * 10.))
            .unwrap();
    }
    // Neither endpoint includes B3, so only the combined range reads it.
    let formulas = [
        ("Sheet1", 6, "=SUM(B2:INDEX(Data[@Cost],1))", 0.),
        ("Sheet1", 7, "=SUM(B2:INDEX(B4:B5,1))", 0.),
        // A current-row reference requires the table sheet. Select A4
        // from Key instead, adding A2:A4 to the resolved rectangle.
        ("Out", 6, "=SUM(Sheet1!B2:INDEX(Data[Key],3))", 9.),
        ("Out", 7, "=SUM(Sheet1!B2:INDEX(Sheet1!B4:B5,1))", 0.),
    ];
    for (sheet, col, formula, _) in formulas {
        engine
            .set_cell_formula(sheet, 4, col, parse(formula).unwrap())
            .unwrap();
    }
    for (cost, expected) in [(30., 90.), (77., 137.)] {
        engine
            .set_cell_value("Sheet1", 3, 2, LiteralValue::Number(cost))
            .unwrap();
        engine.evaluate_all().unwrap();
        for (sheet, col, formula, extra) in formulas {
            assert_eq!(
                engine.get_cell_value(sheet, 4, col),
                Some(LiteralValue::Number(expected + extra)),
                "{sheet}: {formula}, B3={cost}"
            );
        }
    }
}
