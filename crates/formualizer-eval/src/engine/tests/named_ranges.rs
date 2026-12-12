use crate::engine::graph::DependencyGraph;
use crate::engine::named_range::{NameScope, NamedDefinition};
use crate::engine::vertex::VertexKind;
use crate::engine::{Engine, EvalConfig, FormulaPlaneMode};
use crate::reference::{CellRef, Coord, RangeRef};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;
use formualizer_parse::pretty::canonical_formula;
use rustc_hash::FxHashSet;

/// Helper to create a literal number value
fn lit_num(value: f64) -> LiteralValue {
    LiteralValue::Number(value)
}

fn canonical_cfg() -> EvalConfig {
    EvalConfig::default()
}

fn define_workbook_range(
    engine: &mut Engine<TestWorkbook>,
    name: &str,
    (sr, sc, er, ec): (u32, u32, u32, u32),
) {
    let sid = engine.sheet_id("Sheet1").unwrap();
    let range = RangeRef::new(
        CellRef::new(sid, Coord::from_excel(sr, sc, true, true)),
        CellRef::new(sid, Coord::from_excel(er, ec, true, true)),
    );
    engine
        .define_name(name, NamedDefinition::Range(range), NameScope::Workbook)
        .unwrap();
}

#[test]
fn index_and_offset_resolve_a_named_range_reference() {
    // Vals = Sheet1!$A$1:$A$5 holding 10..50.
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    for row in 1..=5u32 {
        engine
            .set_cell_value("Sheet1", row, 1, lit_num(10.0 * row as f64))
            .unwrap();
    }
    define_workbook_range(&mut engine, "Vals", (1, 1, 5, 1));
    for (row, formula) in [
        (1, "=INDEX(Vals,3)"),
        (2, "=SUM(INDEX(Vals,0,1))"),
        (3, "=SUM(OFFSET(IF(TRUE,Vals,B1:B5),0,0))"),
        (4, "=OFFSET(Vals,4,0,1,1)"),
        (5, "=SUM(OFFSET(Vals,1,0,2,1))"),
        (6, "=INDEX(A1:A5,3)"),
    ] {
        engine
            .set_cell_formula("Sheet1", row, 4, parse(formula).unwrap())
            .unwrap();
    }

    engine.evaluate_all().unwrap();
    for (row, expected) in [
        (1, 30.0),
        (2, 150.0),
        (3, 150.0),
        (4, 50.0),
        (5, 50.0),
        (6, 30.0),
    ] {
        assert_eq!(
            engine.get_cell_value("Sheet1", row, 4),
            Some(lit_num(expected)),
            "named-range formula in row {row}"
        );
    }
}

#[test]
fn named_ranges_compose_in_reference_taking_arguments() {
    // Grid = A1:B3, Keys = D1:D3, Headers = F1:G1.
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    for (row, col, value) in [
        (1, 1, 1.0),
        (1, 2, 2.0),
        (2, 1, 3.0),
        (2, 2, 4.0),
        (3, 1, 5.0),
        (3, 2, 6.0),
        (1, 4, 100.0),
        (2, 4, 200.0),
        (3, 4, 300.0),
        (1, 6, 7.0),
        (1, 7, 8.0),
    ] {
        engine
            .set_cell_value("Sheet1", row, col, lit_num(value))
            .unwrap();
    }
    define_workbook_range(&mut engine, "Grid", (1, 1, 3, 2));
    define_workbook_range(&mut engine, "Keys", (1, 4, 3, 4));
    define_workbook_range(&mut engine, "Headers", (1, 6, 1, 7));
    for (row, formula) in [
        (1, "=INDEX(Grid,2,2)"),
        (2, "=OFFSET(Grid,1,1,1,1)"),
        (3, "=VLOOKUP(3,Grid,2,FALSE)"),
        (4, "=SUM(Grid)"),
        (5, "=MATCH(250,Keys,1)"),
        (6, "=MATCH(250,D1:D3,1)"),
        (7, "=INDEX(Grid,MATCH(250,Keys,1),MATCH(8,Headers,0))"),
    ] {
        engine
            .set_cell_formula("Sheet1", row, 10, parse(formula).unwrap())
            .unwrap();
    }

    engine.evaluate_all().unwrap();
    for (row, expected) in [
        (1, 4.0),
        (2, 4.0),
        (3, 4.0),
        (4, 21.0),
        (5, 2.0),
        (6, 2.0),
        (7, 4.0),
    ] {
        assert_eq!(
            engine.get_cell_value("Sheet1", row, 10),
            Some(lit_num(expected)),
            "named-range formula in row {row}"
        );
    }
}

fn range_on(
    engine: &mut Engine<TestWorkbook>,
    sheet: &str,
    (sr, sc, er, ec): (u32, u32, u32, u32),
) -> RangeRef {
    let sid = engine.sheet_id(sheet).unwrap();
    RangeRef::new(
        CellRef::new(sid, Coord::from_excel(sr, sc, true, true)),
        CellRef::new(sid, Coord::from_excel(er, ec, true, true)),
    )
}

fn set_formulas(engine: &mut Engine<TestWorkbook>, sheet: &str, col: u32, formulas: &[&str]) {
    for (i, formula) in formulas.iter().enumerate() {
        engine
            .set_cell_formula(sheet, i as u32 + 1, col, parse(formula).unwrap())
            .unwrap();
    }
}

fn assert_column(engine: &Engine<TestWorkbook>, sheet: &str, col: u32, expected: &[LiteralValue]) {
    for (i, expected) in expected.iter().enumerate() {
        let row = i as u32 + 1;
        let actual = engine.get_cell_value(sheet, row, col);
        match expected {
            LiteralValue::Error(error) => assert!(
                matches!(&actual, Some(LiteralValue::Error(e)) if e.kind == error.kind),
                "{sheet} row {row}: expected {:?}, got {actual:?}",
                error.kind
            ),
            _ => assert_eq!(actual.as_ref(), Some(expected), "{sheet} row {row}"),
        }
    }
}

fn err(kind: ExcelErrorKind) -> LiteralValue {
    LiteralValue::Error(formualizer_common::ExcelError::new(kind))
}

#[test]
fn index_and_offset_resolve_cross_sheet_and_single_cell_names() {
    // XS = Sheet2!$A$1:$A$3 holding 1..3; One = Sheet1!$C$1 holding 7, C2 = 8.
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    engine.add_sheet("Sheet2").unwrap();
    for row in 1..=3u32 {
        engine
            .set_cell_value("Sheet2", row, 1, lit_num(row as f64))
            .unwrap();
    }
    engine.set_cell_value("Sheet1", 1, 3, lit_num(7.0)).unwrap();
    engine.set_cell_value("Sheet1", 2, 3, lit_num(8.0)).unwrap();
    let xs = range_on(&mut engine, "Sheet2", (1, 1, 3, 1));
    engine
        .define_name("XS", NamedDefinition::Range(xs), NameScope::Workbook)
        .unwrap();
    let sid = engine.sheet_id("Sheet1").unwrap();
    engine
        .define_name(
            "One",
            NamedDefinition::Cell(CellRef::new(sid, Coord::from_excel(1, 3, true, true))),
            NameScope::Workbook,
        )
        .unwrap();
    set_formulas(
        &mut engine,
        "Sheet1",
        10,
        &[
            "=INDEX(XS,2)",
            "=SUM(OFFSET(XS,1,0,2,1))",
            "=OFFSET(XS,2,0,1,1)",
            "=INDEX(One,1)",
            "=INDEX(One,1,1)",
            "=OFFSET(One,1,0)",
        ],
    );

    engine.evaluate_all().unwrap();
    // Excel for the web: 2, 5, 3, 7, 7, 8.
    assert_column(
        &engine,
        "Sheet1",
        10,
        &[
            lit_num(2.0),
            lit_num(5.0),
            lit_num(3.0),
            lit_num(7.0),
            lit_num(7.0),
            lit_num(8.0),
        ],
    );

    // An edit inside the named region recalculates the INDEX/OFFSET readers.
    engine
        .set_cell_value("Sheet2", 2, 1, lit_num(20.0))
        .unwrap();
    engine
        .set_cell_value("Sheet2", 3, 1, lit_num(30.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 2, 3, lit_num(80.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_column(
        &engine,
        "Sheet1",
        10,
        &[
            lit_num(20.0),
            lit_num(50.0),
            lit_num(30.0),
            lit_num(7.0),
            lit_num(7.0),
            lit_num(80.0),
        ],
    );
}

#[test]
fn index_and_offset_on_names_that_do_not_name_a_sheet_region() {
    // K = 5, F = Sheet1!$A$1*10 with A1 = 1, and Nope undefined.
    // INDEX indexes the name's value; OFFSET has no cells to offset from.
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    engine.set_cell_value("Sheet1", 1, 1, lit_num(1.0)).unwrap();
    engine
        .define_name(
            "K",
            NamedDefinition::Literal(lit_num(5.0)),
            NameScope::Workbook,
        )
        .unwrap();
    engine
        .define_name(
            "F",
            NamedDefinition::Formula {
                ast: parse("=Sheet1!$A$1*10").unwrap(),
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            },
            NameScope::Workbook,
        )
        .unwrap();
    set_formulas(
        &mut engine,
        "Sheet1",
        10,
        &[
            "=INDEX(K,1)",
            "=OFFSET(K,0,0)",
            "=INDEX(F,1)",
            "=OFFSET(F,0,0)",
            "=INDEX(Nope,1)",
            "=OFFSET(Nope,0,0)",
        ],
    );

    engine.evaluate_all().unwrap();
    // Excel for the web: 5, #VALUE!, 10, #VALUE!, #NAME?, #NAME?.
    assert_column(
        &engine,
        "Sheet1",
        10,
        &[
            lit_num(5.0),
            err(ExcelErrorKind::Value),
            lit_num(10.0),
            err(ExcelErrorKind::Value),
            err(ExcelErrorKind::Name),
            err(ExcelErrorKind::Name),
        ],
    );
}

#[test]
fn index_of_a_named_range_spills_and_sheet_scope_shadows_workbook_scope() {
    // Grid = Sheet1!$G$1:$H$3 holding 1..6 row by row. S is Sheet2!$A$1:$A$3
    // (1..3) at workbook scope and Sheet1!$E$1:$E$3 (100..300) on Sheet1.
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    engine.add_sheet("Sheet2").unwrap();
    for (row, col, value) in [
        (1, 7, 1.0),
        (1, 8, 2.0),
        (2, 7, 3.0),
        (2, 8, 4.0),
        (3, 7, 5.0),
        (3, 8, 6.0),
        (1, 5, 100.0),
        (2, 5, 200.0),
        (3, 5, 300.0),
    ] {
        engine
            .set_cell_value("Sheet1", row, col, lit_num(value))
            .unwrap();
    }
    for row in 1..=3u32 {
        engine
            .set_cell_value("Sheet2", row, 1, lit_num(row as f64))
            .unwrap();
    }
    let grid = range_on(&mut engine, "Sheet1", (1, 7, 3, 8));
    engine
        .define_name("Grid", NamedDefinition::Range(grid), NameScope::Workbook)
        .unwrap();
    let workbook_s = range_on(&mut engine, "Sheet2", (1, 1, 3, 1));
    engine
        .define_name("S", NamedDefinition::Range(workbook_s), NameScope::Workbook)
        .unwrap();
    let sheet1 = engine.sheet_id("Sheet1").unwrap();
    let sheet_s = range_on(&mut engine, "Sheet1", (1, 5, 3, 5));
    engine
        .define_name(
            "S",
            NamedDefinition::Range(sheet_s),
            NameScope::Sheet(sheet1),
        )
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 12, parse("=INDEX(Grid,0,2)").unwrap())
        .unwrap();
    set_formulas(
        &mut engine,
        "Sheet1",
        10,
        &["=INDEX(S,2)", "=ROWS(INDEX(Grid,0,2))"],
    );
    set_formulas(&mut engine, "Sheet2", 10, &["=INDEX(S,2)"]);

    engine.evaluate_all().unwrap();
    // Excel for the web: the spill is 2, 4, 6; INDEX(S,2) is 200 on the sheet
    // that scopes S and 2 elsewhere; ROWS(INDEX(Grid,0,2)) is 3.
    assert_column(
        &engine,
        "Sheet1",
        12,
        &[lit_num(2.0), lit_num(4.0), lit_num(6.0)],
    );
    assert_column(&engine, "Sheet1", 10, &[lit_num(200.0), lit_num(3.0)]);
    assert_column(&engine, "Sheet2", 10, &[lit_num(2.0)]);
}

#[test]
fn workbook_named_literal_invalidation_updates_dependents() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());

    engine
        .define_name(
            "X",
            NamedDefinition::Literal(LiteralValue::Number(1.0)),
            NameScope::Workbook,
        )
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=X+1").unwrap())
        .unwrap();

    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(2.0))
    );

    engine
        .update_name(
            "X",
            NamedDefinition::Literal(LiteralValue::Number(2.0)),
            NameScope::Workbook,
        )
        .unwrap();

    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(3.0))
    );

    // Arrow overlay should reflect the updated result (sheet-grid truth).
    let asheet = engine.sheet_store().sheet("Sheet1").expect("arrow sheet");
    let av = asheet.range_view(0, 0, 0, 0);
    match av.get_cell(0, 0) {
        LiteralValue::Number(n) => assert!((n - 3.0).abs() < 1e-9),
        other => panic!("expected Number(3.0) from Arrow overlay, got {other:?}"),
    }
}

#[test]
fn delete_then_redefine_name_heals_all_direct_readers_in_both_modes() {
    for mode in [
        FormulaPlaneMode::Off,
        FormulaPlaneMode::AuthoritativeExperimental,
    ] {
        let mut engine = Engine::new(
            TestWorkbook::new(),
            EvalConfig::default().with_formula_plane_mode(mode),
        );
        engine
            .define_name(
                "X",
                NamedDefinition::Literal(LiteralValue::Number(1.0)),
                NameScope::Workbook,
            )
            .unwrap();
        for col in 1..=3 {
            engine
                .set_cell_formula("Sheet1", 1, col, parse("=X").unwrap())
                .unwrap();
        }

        engine.evaluate_all().unwrap();
        engine.delete_name("X", NameScope::Workbook).unwrap();
        engine.evaluate_all().unwrap();
        for col in 1..=3 {
            match engine.get_cell_value("Sheet1", 1, col) {
                Some(LiteralValue::Error(error)) => {
                    assert_eq!(error.kind, ExcelErrorKind::Name, "mode={mode:?}, col={col}")
                }
                other => panic!("mode={mode:?}, col={col}: expected #NAME?, got {other:?}"),
            }
        }

        engine
            .define_name(
                "X",
                NamedDefinition::Literal(LiteralValue::Number(2.0)),
                NameScope::Workbook,
            )
            .unwrap();
        engine.evaluate_all().unwrap();
        for col in 1..=3 {
            assert_eq!(
                engine.get_cell_value("Sheet1", 1, col),
                Some(LiteralValue::Number(2.0)),
                "mode={mode:?}, col={col}"
            );
        }
    }
}

#[test]
fn sheet_scoped_name_shadows_workbook_name_and_invalidates_locally() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    let sheet1 = engine.sheet_id_mut("Sheet1");
    engine.add_sheet("Sheet2").unwrap();

    engine
        .define_name(
            "X",
            NamedDefinition::Literal(LiteralValue::Number(1.0)),
            NameScope::Workbook,
        )
        .unwrap();
    engine
        .define_name(
            "X",
            NamedDefinition::Literal(LiteralValue::Number(10.0)),
            NameScope::Sheet(sheet1),
        )
        .unwrap();

    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=X").unwrap())
        .unwrap();
    engine
        .set_cell_formula("Sheet2", 1, 1, parse("=X").unwrap())
        .unwrap();

    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(10.0))
    );
    assert_eq!(
        engine.get_cell_value("Sheet2", 1, 1),
        Some(LiteralValue::Number(1.0))
    );

    engine
        .update_name(
            "X",
            NamedDefinition::Literal(LiteralValue::Number(20.0)),
            NameScope::Sheet(sheet1),
        )
        .unwrap();

    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(20.0))
    );
    assert_eq!(
        engine.get_cell_value("Sheet2", 1, 1),
        Some(LiteralValue::Number(1.0))
    );
}

#[test]
fn named_formula_reacts_to_cell_precedent_edits() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());

    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(5.0))
        .unwrap();
    engine
        .define_name(
            "N",
            NamedDefinition::Formula {
                ast: parse("=A1*2").unwrap(),
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            },
            NameScope::Workbook,
        )
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 2, parse("=N+1").unwrap())
        .unwrap();

    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 2),
        Some(LiteralValue::Number(11.0))
    );

    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(7.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 2),
        Some(LiteralValue::Number(15.0))
    );
}

fn named_formula_definition(expression: &str) -> NamedDefinition {
    NamedDefinition::Formula {
        ast: parse(expression).unwrap(),
        dependencies: Vec::new(),
        range_deps: Vec::new(),
    }
}

#[test]
fn dynamic_formula_name_tracks_runtime_target_edits() {
    let mut e = Engine::new(TestWorkbook::new(), canonical_cfg());
    e.set_cell_value("Sheet1", 1, 1, lit_num(1.0)).unwrap();
    e.set_cell_value("Sheet1", 2, 1, lit_num(3.0)).unwrap();
    e.set_cell_value("Sheet1", 1, 3, LiteralValue::Text("A1".into()))
        .unwrap();
    e.define_name(
        "DynamicName",
        named_formula_definition("=INDIRECT(C1)"),
        NameScope::Workbook,
    )
    .unwrap();
    e.set_cell_formula("Sheet1", 1, 2, parse("=DynamicName").unwrap())
        .unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(e.get_cell_value("Sheet1", 1, 2), Some(lit_num(1.0)));
    e.set_cell_value("Sheet1", 1, 1, lit_num(7.0)).unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(e.get_cell_value("Sheet1", 1, 2), Some(lit_num(7.0)));
    e.set_cell_value("Sheet1", 1, 3, LiteralValue::Text("A2".into()))
        .unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(e.get_cell_value("Sheet1", 1, 2), Some(lit_num(3.0)));
    e.set_cell_value("Sheet1", 2, 1, lit_num(9.0)).unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(e.get_cell_value("Sheet1", 1, 2), Some(lit_num(9.0)));
}

fn dynamic_name_rebinding_drops_obsolete_reads(literal: bool, targeted: bool) {
    use crate::engine::EvaluationTarget;

    let mut e = Engine::new(TestWorkbook::new(), canonical_cfg());
    for (row, value) in [(1, 10.0), (2, 20.0), (3, 30.0)] {
        e.set_cell_value("Sheet1", row, 1, lit_num(value)).unwrap();
    }
    for (name, target, col) in [("DynamicName", "A1", 2), ("OtherName", "A3", 4)] {
        e.define_name(
            name,
            named_formula_definition(&format!("=INDIRECT(\"{target}\")")),
            NameScope::Workbook,
        )
        .unwrap();
        e.set_cell_formula("Sheet1", 1, col, parse(format!("={name}")).unwrap())
            .unwrap();
    }
    e.evaluate_all().unwrap();
    assert_eq!(e.get_cell_value("Sheet1", 1, 2), Some(lit_num(10.0)));
    let name_vertex = e
        .graph
        .resolve_name_entry_in_scope("DynamicName", NameScope::Workbook)
        .unwrap()
        .vertex;
    let other_vertex = e
        .graph
        .resolve_name_entry_in_scope("OtherName", NameScope::Workbook)
        .unwrap()
        .vertex;
    assert!(e.graph.authority_host().observed(name_vertex).is_some());
    let other_reads = e
        .graph
        .authority_host()
        .observed(other_vertex)
        .unwrap()
        .to_vec();
    let revision = e.graph.authority_host().rev_dyn();
    e.update_name(
        "DynamicName",
        if literal {
            NamedDefinition::Literal(lit_num(20.0))
        } else {
            named_formula_definition("=INDIRECT(\"A2\")")
        },
        NameScope::Workbook,
    )
    .unwrap();
    let retired_before_plan = e.graph.authority_host().observed(name_vertex).is_none();
    let revision_after_update = e.graph.authority_host().rev_dyn();
    assert_eq!(
        e.graph.authority_host().observed(other_vertex),
        Some(other_reads.as_slice())
    );
    e.set_cell_formula("Sheet1", 1, 1, parse("=DynamicName").unwrap())
        .unwrap();
    for request in 0..3 {
        let result = if targeted {
            e.evaluate_targets(&[EvaluationTarget::Cell {
                sheet: "Sheet1".into(),
                row: 1,
                col: 2,
            }])
        } else {
            e.evaluate_all()
        };
        result.unwrap();
        assert_eq!(
            e.get_cell_value("Sheet1", 1, 2),
            Some(lit_num(20.0)),
            "literal={literal}, targeted={targeted}, request={request}"
        );
        // A targeted B1 request need not evaluate the independent A1 reader.
        e.evaluate_all().unwrap();
        for col in [1, 2] {
            assert_eq!(
                e.get_cell_value("Sheet1", 1, col),
                Some(lit_num(20.0)),
                "literal={literal}, targeted={targeted}, request={request}, col={col}"
            );
        }
    }
    assert!(
        retired_before_plan,
        "changed definition kept obsolete observations"
    );
    assert!(
        revision_after_update > revision,
        "dynamic schedule revision did not change"
    );
    assert_eq!(
        e.graph.authority_host().observed(other_vertex),
        Some(other_reads.as_slice())
    );
}

#[test]
fn dynamic_name_rebinding_dynamic_full() {
    dynamic_name_rebinding_drops_obsolete_reads(false, false);
}

#[test]
fn dynamic_name_rebinding_dynamic_targeted() {
    dynamic_name_rebinding_drops_obsolete_reads(false, true);
}

#[test]
fn dynamic_name_rebinding_literal_full() {
    dynamic_name_rebinding_drops_obsolete_reads(true, false);
}

#[test]
fn dynamic_name_rebinding_literal_targeted() {
    dynamic_name_rebinding_drops_obsolete_reads(true, true);
}

#[test]
fn dynamic_name_binding_change_retires_observations() {
    let mut e = Engine::new(TestWorkbook::new(), canonical_cfg());
    e.set_cell_value("Sheet1", 1, 1, lit_num(10.0)).unwrap();
    e.set_cell_value("Sheet1", 2, 1, lit_num(20.0)).unwrap();
    e.define_name(
        "Target",
        NamedDefinition::Literal(LiteralValue::Text("A1".into())),
        NameScope::Workbook,
    )
    .unwrap();
    e.define_name(
        "DynamicName",
        named_formula_definition("=INDIRECT(Target)"),
        NameScope::Workbook,
    )
    .unwrap();
    e.set_cell_formula("Sheet1", 1, 2, parse("=DynamicName").unwrap())
        .unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(e.get_cell_value("Sheet1", 1, 2), Some(lit_num(10.0)));
    let vertex = e
        .graph
        .resolve_name_entry_in_scope("DynamicName", NameScope::Workbook)
        .unwrap()
        .vertex;
    assert!(e.graph.authority_host().observed(vertex).is_some());
    let revision = e.graph.authority_host().rev_dyn();
    e.update_name(
        "Target",
        NamedDefinition::Literal(LiteralValue::Text("A2".into())),
        NameScope::Workbook,
    )
    .unwrap();
    e.set_cell_formula("Sheet1", 1, 1, parse("=DynamicName").unwrap())
        .unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(e.get_cell_value("Sheet1", 1, 1), Some(lit_num(20.0)));
    assert_eq!(e.get_cell_value("Sheet1", 1, 2), Some(lit_num(20.0)));
    assert!(e.graph.authority_host().rev_dyn() > revision);
}

fn transitive_name_observation_case(
    hops: usize,
    delete_redefine: bool,
    targeted: bool,
    grid_mask: u32,
    missing_window: bool,
) {
    use crate::engine::EvaluationTarget;

    let mut e = Engine::new(TestWorkbook::new(), canonical_cfg());
    for (row, value) in [(1, 10.0), (2, 20.0), (3, 30.0)] {
        e.set_cell_value("Sheet1", row, 1, lit_num(value)).unwrap();
    }
    e.define_name(
        "Target",
        NamedDefinition::Literal(LiteralValue::Text("A1".into())),
        NameScope::Workbook,
    )
    .unwrap();
    let mut previous = "Target".to_owned();
    for i in 0..hops {
        if grid_mask & (1 << i) != 0 {
            let row = i as u32 + 1;
            e.set_cell_formula("Sheet1", row, 3, parse(format!("={previous}")).unwrap())
                .unwrap();
            previous = format!("C{row}");
        } else {
            let alias = format!("AliasTarget{i}");
            e.define_name(
                &alias,
                named_formula_definition(&format!("={previous}")),
                NameScope::Workbook,
            )
            .unwrap();
            previous = alias;
        }
    }
    for (name, formula, col) in [
        ("DynamicName", format!("=INDIRECT({previous})"), 2),
        ("OtherName", "=INDIRECT(\"A3\")".into(), 4),
    ] {
        e.define_name(
            name,
            named_formula_definition(&formula),
            NameScope::Workbook,
        )
        .unwrap();
        e.set_cell_formula("Sheet1", 1, col, parse(format!("={name}")).unwrap())
            .unwrap();
    }
    e.evaluate_all().unwrap();
    assert_eq!(e.get_cell_value("Sheet1", 1, 2), Some(lit_num(10.0)));
    let vertex = e
        .graph
        .resolve_name_entry_in_scope("DynamicName", NameScope::Workbook)
        .unwrap()
        .vertex;
    let other = e
        .graph
        .resolve_name_entry_in_scope("OtherName", NameScope::Workbook)
        .unwrap()
        .vertex;
    assert!(e.graph.authority_host().observed(vertex).is_some());
    let other_reads = e.graph.authority_host().observed(other).unwrap().to_vec();
    let revision = e.graph.authority_host().rev_dyn();
    let replacement = NamedDefinition::Literal(LiteralValue::Text("A2".into()));
    let mut retired_in_missing_window = true;
    let mut revision_advanced_in_missing_window = true;
    if delete_redefine {
        e.delete_name("Target", NameScope::Workbook).unwrap();
        if missing_window {
            retired_in_missing_window = e.graph.authority_host().observed(vertex).is_none();
            revision_advanced_in_missing_window = e.graph.authority_host().rev_dyn() > revision;
            assert_eq!(
                e.graph.authority_host().observed(other),
                Some(other_reads.as_slice())
            );
            let stats = e.evaluate_all().unwrap();
            assert_eq!(stats.cycle_errors, 0);
            let missing_value = e.get_cell_value("Sheet1", 1, 2);
            assert!(
                // INDIRECT propagates the stored #NAME? from the missing binding.
                matches!(&missing_value, Some(LiteralValue::Error(error)) if error.kind == ExcelErrorKind::Name),
                "missing binding value: {missing_value:?}"
            );
        }
        e.define_name("Target", replacement, NameScope::Workbook)
            .unwrap();
    } else {
        e.update_name("Target", replacement, NameScope::Workbook)
            .unwrap();
    }
    let retired_before_plan = e.graph.authority_host().observed(vertex).is_none();
    let revision_after_change = e.graph.authority_host().rev_dyn();
    assert_eq!(
        e.graph.authority_host().observed(other),
        Some(other_reads.as_slice())
    );
    e.set_cell_formula("Sheet1", 1, 1, parse("=DynamicName").unwrap())
        .unwrap();
    let mut failures = Vec::new();
    for request in 0..3 {
        let stats = if targeted {
            e.evaluate_targets(&[EvaluationTarget::Cell {
                sheet: "Sheet1".into(),
                row: 1,
                col: 2,
            }])
        } else {
            e.evaluate_all()
        }
        .unwrap();
        let b1 = e.get_cell_value("Sheet1", 1, 2);
        if b1 != Some(lit_num(20.0)) || stats.cycle_errors != 0 {
            failures.push(format!(
                "request={request}, B1={b1:?}, cycles={}",
                stats.cycle_errors
            ));
        }
        // B1-only demand leaves the independent A1 reader for a full request.
        let stats = e.evaluate_all().unwrap();
        for col in [1, 2] {
            let actual = e.get_cell_value("Sheet1", 1, col);
            if actual != Some(lit_num(20.0)) || stats.cycle_errors != 0 {
                failures.push(format!(
                    "retry={request}, col={col}, actual={actual:?}, cycles={}",
                    stats.cycle_errors
                ));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "hops={hops}, grid_mask={grid_mask}, delete_redefine={delete_redefine}, missing_window={missing_window}, targeted={targeted}; expected 20 without cycles:\n{}",
        failures.join("\n")
    );
    assert!(
        retired_in_missing_window,
        "deleted binding retained old consumer observations before the missing-binding request"
    );
    assert!(
        revision_advanced_in_missing_window,
        "dynamic revision did not advance before the missing-binding request"
    );
    assert!(
        retired_before_plan,
        "transitive binding consumer retained obsolete reads"
    );
    assert!(
        revision_after_change > revision,
        "dynamic schedule revision did not advance"
    );
    assert_eq!(
        e.graph.authority_host().observed(other),
        Some(other_reads.as_slice())
    );
}

macro_rules! transitive_name_observation_tests {
    ($(($name:ident, $hops:expr, $delete:expr, $targeted:expr)),* $(,)?) => {
        $(#[test]
        fn $name() {
            transitive_name_observation_case($hops, $delete, $targeted, 0, false);
        })*
    };
}

transitive_name_observation_tests!(
    (transitive_name_observations_0_update_full, 0, false, false),
    (
        transitive_name_observations_0_update_targeted,
        0,
        false,
        true
    ),
    (transitive_name_observations_0_redefine_full, 0, true, false),
    (
        transitive_name_observations_0_redefine_targeted,
        0,
        true,
        true
    ),
    (transitive_name_observations_1_update_full, 1, false, false),
    (
        transitive_name_observations_1_update_targeted,
        1,
        false,
        true
    ),
    (transitive_name_observations_1_redefine_full, 1, true, false),
    (
        transitive_name_observations_1_redefine_targeted,
        1,
        true,
        true
    ),
    (transitive_name_observations_2_update_full, 2, false, false),
    (
        transitive_name_observations_2_update_targeted,
        2,
        false,
        true
    ),
    (transitive_name_observations_2_redefine_full, 2, true, false),
    (
        transitive_name_observations_2_redefine_targeted,
        2,
        true,
        true
    ),
    (transitive_name_observations_3_update_full, 3, false, false),
    (
        transitive_name_observations_3_update_targeted,
        3,
        false,
        true
    ),
    (transitive_name_observations_3_redefine_full, 3, true, false),
    (
        transitive_name_observations_3_redefine_targeted,
        3,
        true,
        true
    ),
);

macro_rules! mixed_grid_binding_tests {
    ($(($name:ident, $hops:expr, $grid:expr, $delete:expr, $missing:expr, $targeted:expr)),* $(,)?) => {
        $(#[test]
        fn $name() {
            transitive_name_observation_case($hops, $delete, $targeted, $grid, $missing);
        })*
    };
}

mixed_grid_binding_tests!(
    (
        mixed_grid_binding_grid_update_full,
        1,
        1,
        false,
        false,
        false
    ),
    (
        mixed_grid_binding_grid_update_targeted,
        1,
        1,
        false,
        false,
        true
    ),
    (
        mixed_grid_binding_grid_redefine_full,
        1,
        1,
        true,
        false,
        false
    ),
    (
        mixed_grid_binding_grid_redefine_targeted,
        1,
        1,
        true,
        false,
        true
    ),
    (
        mixed_grid_binding_grid_missing_full,
        1,
        1,
        true,
        true,
        false
    ),
    (
        mixed_grid_binding_grid_missing_targeted,
        1,
        1,
        true,
        true,
        true
    ),
    (
        mixed_grid_binding_grid_name_update_full,
        2,
        1,
        false,
        false,
        false
    ),
    (
        mixed_grid_binding_grid_name_update_targeted,
        2,
        1,
        false,
        false,
        true
    ),
    (
        mixed_grid_binding_grid_name_redefine_full,
        2,
        1,
        true,
        false,
        false
    ),
    (
        mixed_grid_binding_grid_name_redefine_targeted,
        2,
        1,
        true,
        false,
        true
    ),
    (
        mixed_grid_binding_grid_name_missing_full,
        2,
        1,
        true,
        true,
        false
    ),
    (
        mixed_grid_binding_grid_name_missing_targeted,
        2,
        1,
        true,
        true,
        true
    ),
    (
        mixed_grid_binding_name_grid_update_full,
        2,
        2,
        false,
        false,
        false
    ),
    (
        mixed_grid_binding_name_grid_update_targeted,
        2,
        2,
        false,
        false,
        true
    ),
    (
        mixed_grid_binding_name_grid_redefine_full,
        2,
        2,
        true,
        false,
        false
    ),
    (
        mixed_grid_binding_name_grid_redefine_targeted,
        2,
        2,
        true,
        false,
        true
    ),
    (
        mixed_grid_binding_name_grid_missing_full,
        2,
        2,
        true,
        true,
        false
    ),
    (
        mixed_grid_binding_name_grid_missing_targeted,
        2,
        2,
        true,
        true,
        true
    ),
    (
        mixed_grid_binding_grid_name_grid_update_full,
        3,
        5,
        false,
        false,
        false
    ),
    (
        mixed_grid_binding_grid_name_grid_update_targeted,
        3,
        5,
        false,
        false,
        true
    ),
    (
        mixed_grid_binding_grid_name_grid_redefine_full,
        3,
        5,
        true,
        false,
        false
    ),
    (
        mixed_grid_binding_grid_name_grid_redefine_targeted,
        3,
        5,
        true,
        false,
        true
    ),
    (
        mixed_grid_binding_grid_name_grid_missing_full,
        3,
        5,
        true,
        true,
        false
    ),
    (
        mixed_grid_binding_grid_name_grid_missing_targeted,
        3,
        5,
        true,
        true,
        true
    ),
);

#[test]
fn dynamic_name_removal_retires_observations() {
    for sheet_scoped in [false, true] {
        let mut e = Engine::new(TestWorkbook::new(), canonical_cfg());
        let scope = if sheet_scoped {
            NameScope::Sheet(e.sheet_id("Sheet1").unwrap())
        } else {
            NameScope::Workbook
        };
        e.set_cell_value("Sheet1", 1, 1, lit_num(10.0)).unwrap();
        e.define_name(
            "DynamicName",
            named_formula_definition("=INDIRECT(\"A1\")"),
            scope,
        )
        .unwrap();
        e.set_cell_formula("Sheet1", 1, 2, parse("=DynamicName").unwrap())
            .unwrap();
        e.evaluate_all().unwrap();
        let vertex = e
            .graph
            .resolve_name_entry_in_scope("DynamicName", scope)
            .unwrap()
            .vertex;
        assert!(e.graph.authority_host().observed(vertex).is_some());
        let revision = e.graph.authority_host().rev_dyn();
        e.delete_name("DynamicName", scope).unwrap();
        assert!(
            e.graph.authority_host().observed(vertex).is_none(),
            "deleted name kept observations"
        );
        assert!(e.graph.authority_host().rev_dyn() > revision);
        e.define_name(
            "DynamicName",
            NamedDefinition::Literal(lit_num(20.0)),
            scope,
        )
        .unwrap();
        e.set_cell_formula("Sheet1", 1, 1, parse("=DynamicName").unwrap())
            .unwrap();
        e.evaluate_all().unwrap();
        assert_eq!(e.get_cell_value("Sheet1", 1, 1), Some(lit_num(20.0)));
        assert_eq!(e.get_cell_value("Sheet1", 1, 2), Some(lit_num(20.0)));
    }
}

#[test]
fn volatile_formula_name_recalculates_and_updates_classification() {
    let mut e = Engine::new(TestWorkbook::new(), canonical_cfg());
    e.define_name(
        "RandomName",
        named_formula_definition("=RAND()"),
        NameScope::Workbook,
    )
    .unwrap();
    e.set_cell_formula("Sheet1", 1, 2, parse("=RandomName").unwrap())
        .unwrap();
    e.set_workbook_seed(10);
    e.evaluate_all().unwrap();
    let first = e.get_cell_value("Sheet1", 1, 2);
    e.set_workbook_seed(11);
    e.evaluate_all().unwrap();
    assert_ne!(e.get_cell_value("Sheet1", 1, 2), first);
    e.update_name(
        "RandomName",
        NamedDefinition::Literal(lit_num(42.0)),
        NameScope::Workbook,
    )
    .unwrap();
    e.evaluate_all().unwrap();
    assert_eq!(e.get_cell_value("Sheet1", 1, 2), Some(lit_num(42.0)));
    let vertex = e
        .graph
        .resolve_name_entry("RandomName", e.sheet_id("Sheet1").unwrap())
        .unwrap()
        .vertex;
    assert!(!e.graph.is_volatile(vertex));
    assert!(!e.graph.is_dynamic(vertex));
    e.update_name(
        "RandomName",
        named_formula_definition("=RAND()"),
        NameScope::Workbook,
    )
    .unwrap();
    e.evaluate_all().unwrap();
    assert!(e.graph.is_volatile(vertex));
}

#[test]
fn named_formula_definition_change_invalidates_dependents() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());

    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(5.0))
        .unwrap();
    engine
        .define_name(
            "N",
            NamedDefinition::Formula {
                ast: parse("=A1*2").unwrap(),
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            },
            NameScope::Workbook,
        )
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 2, parse("=N").unwrap())
        .unwrap();

    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 2),
        Some(LiteralValue::Number(10.0))
    );

    engine
        .update_name(
            "N",
            NamedDefinition::Formula {
                ast: parse("=A1*3").unwrap(),
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            },
            NameScope::Workbook,
        )
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 2),
        Some(LiteralValue::Number(15.0))
    );
}

#[test]
fn named_range_descriptor_uses_arrow_cells_and_updates_on_cell_edits() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());

    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(1.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 2, 1, LiteralValue::Number(2.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 3, 1, LiteralValue::Number(3.0))
        .unwrap();

    let sid = engine.sheet_id("Sheet1").unwrap();
    let start = CellRef::new(sid, Coord::from_excel(1, 1, true, true));
    let end = CellRef::new(sid, Coord::from_excel(3, 1, true, true));
    engine
        .define_name(
            "R",
            NamedDefinition::Range(RangeRef::new(start, end)),
            NameScope::Workbook,
        )
        .unwrap();

    engine
        .set_cell_formula("Sheet1", 1, 2, parse("=SUM(R)").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 2),
        Some(LiteralValue::Number(6.0))
    );

    // In canonical mode, graph is not the value source.
    assert!(engine.graph.get_cell_value("Sheet1", 1, 2).is_none());

    engine
        .set_cell_value("Sheet1", 2, 1, LiteralValue::Number(20.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 2),
        Some(LiteralValue::Number(24.0))
    );
}

#[test]
fn column_named_range_uses_range_anchor_column_and_tracks_updates() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());

    let sid = engine.sheet_id("Sheet1").unwrap();
    let start = CellRef::new(sid, Coord::from_excel(2, 4, true, true)); // D2
    let end = CellRef::new(sid, Coord::from_excel(5, 6, true, true)); // F5
    engine
        .define_name(
            "MyRange",
            NamedDefinition::Range(RangeRef::new(start, end)),
            NameScope::Workbook,
        )
        .unwrap();

    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=COLUMN(MyRange)").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();

    match engine.get_cell_value("Sheet1", 1, 1) {
        Some(LiteralValue::Int(v)) => assert_eq!(v, 4),
        Some(LiteralValue::Number(v)) => assert!((v - 4.0).abs() < 1e-9),
        other => panic!("expected column index 4 from named range anchor, got {other:?}"),
    }

    // Move the named range anchor to column F and ensure dependent formulas update.
    let start2 = CellRef::new(sid, Coord::from_excel(10, 6, true, true)); // F10
    let end2 = CellRef::new(sid, Coord::from_excel(12, 8, true, true)); // H12
    engine
        .update_name(
            "MyRange",
            NamedDefinition::Range(RangeRef::new(start2, end2)),
            NameScope::Workbook,
        )
        .unwrap();

    engine.evaluate_all().unwrap();
    match engine.get_cell_value("Sheet1", 1, 1) {
        Some(LiteralValue::Int(v)) => assert_eq!(v, 6),
        Some(LiteralValue::Number(v)) => assert!((v - 6.0).abs() < 1e-9),
        other => panic!("expected column index 6 after name update, got {other:?}"),
    }
}

#[test]
fn row_and_columns_named_range_track_anchor_and_width_updates() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());

    let sid = engine.sheet_id("Sheet1").unwrap();
    let start = CellRef::new(sid, Coord::from_excel(2, 4, true, true)); // D2
    let end = CellRef::new(sid, Coord::from_excel(5, 6, true, true)); // F5 (3 columns)
    engine
        .define_name(
            "RangeRC",
            NamedDefinition::Range(RangeRef::new(start, end)),
            NameScope::Workbook,
        )
        .unwrap();

    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=ROW(RangeRC)").unwrap())
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 2, parse("=COLUMNS(RangeRC)").unwrap())
        .unwrap();

    engine.evaluate_all().unwrap();
    match engine.get_cell_value("Sheet1", 1, 1) {
        Some(LiteralValue::Int(v)) => assert_eq!(v, 2),
        Some(LiteralValue::Number(v)) => assert!((v - 2.0).abs() < 1e-9),
        other => panic!("expected row index 2 from named range anchor, got {other:?}"),
    }
    match engine.get_cell_value("Sheet1", 1, 2) {
        Some(LiteralValue::Int(v)) => assert_eq!(v, 3),
        Some(LiteralValue::Number(v)) => assert!((v - 3.0).abs() < 1e-9),
        other => panic!("expected width 3 from named range, got {other:?}"),
    }

    // Move anchor row and change width to verify both values update.
    let start2 = CellRef::new(sid, Coord::from_excel(10, 6, true, true)); // F10
    let end2 = CellRef::new(sid, Coord::from_excel(12, 10, true, true)); // J12 (5 columns)
    engine
        .update_name(
            "RangeRC",
            NamedDefinition::Range(RangeRef::new(start2, end2)),
            NameScope::Workbook,
        )
        .unwrap();

    engine.evaluate_all().unwrap();
    match engine.get_cell_value("Sheet1", 1, 1) {
        Some(LiteralValue::Int(v)) => assert_eq!(v, 10),
        Some(LiteralValue::Number(v)) => assert!((v - 10.0).abs() < 1e-9),
        other => panic!("expected row index 10 after name update, got {other:?}"),
    }
    match engine.get_cell_value("Sheet1", 1, 2) {
        Some(LiteralValue::Int(v)) => assert_eq!(v, 5),
        Some(LiteralValue::Number(v)) => assert!((v - 5.0).abs() < 1e-9),
        other => panic!("expected width 5 after name update, got {other:?}"),
    }
}

#[test]
fn rows_full_column_reference_returns_excel_sheet_height() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());

    // Placed in column E (not column A): a whole-column ref self-included in
    // its own column is flagged circular (#120, consistent with bounded
    // self-inclusion which already errors at ingest regardless of the
    // shape-only function).
    engine
        .set_cell_formula("Sheet1", 1, 5, parse("=ROWS(A:A)").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();

    match engine.get_cell_value("Sheet1", 1, 5) {
        Some(LiteralValue::Int(v)) => assert_eq!(v, 1_048_576),
        Some(LiteralValue::Number(v)) => assert!((v - 1_048_576.0).abs() < 1e-9),
        other => panic!("expected 1048576 rows for full-column reference, got {other:?}"),
    }
}

#[test]
fn columns_full_row_reference_returns_excel_sheet_width() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());

    // Placed in row 5 (not row 1): a whole-row ref self-included in its own
    // row is flagged circular (#120, consistent with bounded self-inclusion).
    engine
        .set_cell_formula("Sheet1", 5, 1, parse("=COLUMNS(1:1)").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();

    match engine.get_cell_value("Sheet1", 5, 1) {
        Some(LiteralValue::Int(v)) => assert_eq!(v, 16_384),
        Some(LiteralValue::Number(v)) => assert!((v - 16_384.0).abs() < 1e-9),
        other => panic!("expected 16384 columns for full-row reference, got {other:?}"),
    }
}

#[test]
fn removing_referenced_sheet_yields_ref_for_name_and_dependents() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());

    let data_id = engine.add_sheet("Data").unwrap();
    engine
        .set_cell_value("Data", 1, 1, LiteralValue::Number(42.0))
        .unwrap();

    let target = CellRef::new(data_id, Coord::from_excel(1, 1, true, true));
    engine
        .define_name("X", NamedDefinition::Cell(target), NameScope::Workbook)
        .unwrap();

    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=X").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(42.0))
    );

    engine.remove_sheet(data_id).unwrap();
    engine.evaluate_all().unwrap();

    match engine.get_cell_value("Sheet1", 1, 1) {
        Some(LiteralValue::Error(e)) => assert_eq!(e.kind, ExcelErrorKind::Ref),
        other => panic!("expected #REF! after removing referenced sheet, got {other:?}"),
    }
}

#[test]
fn test_named_range_basic() {
    let mut graph = DependencyGraph::new();

    // Define a named cell "Total" pointing to E10 (row 10, col 5 in 1-based)
    let definition = NamedDefinition::Cell(
        CellRef::new(0, Coord::new(9, 4, true, true)), // 0-based: row 9, col 4
    );

    graph
        .define_name("Total", definition, NameScope::Workbook)
        .unwrap();

    // Set value in the referenced cell
    graph
        .set_cell_value("Sheet1", 9, 4, lit_num(100.0))
        .unwrap();

    // Use in formula
    let ast = parse("=Total*2").unwrap();
    let result = graph.set_cell_formula("Sheet1", 1, 1, ast).unwrap();

    // Verify dependency was created
    assert!(!result.affected_vertices.is_empty());
}

#[test]
fn named_range_vertex_defaults_to_scalar_kind() {
    let mut graph = DependencyGraph::new();
    graph.set_cell_value("Sheet1", 1, 1, lit_num(5.0)).unwrap();

    let definition = NamedDefinition::Cell(CellRef::new(0, Coord::new(0, 0, true, true)));
    graph
        .define_name("ScalarName", definition, NameScope::Workbook)
        .unwrap();

    let (_name, named_range) = graph
        .named_ranges_iter()
        .find(|(n, _)| n.as_str() == "ScalarName")
        .expect("named range should exist");

    assert_eq!(
        graph.get_vertex_kind(named_range.vertex),
        VertexKind::NamedScalar
    );
}

#[test]
fn named_range_range_allocates_array_vertex() {
    let mut graph = DependencyGraph::new();
    let start = CellRef::new(0, Coord::new(0, 0, true, true));
    let end = CellRef::new(0, Coord::new(1, 1, true, true));
    let range_def = NamedDefinition::Range(RangeRef::new(start, end));

    graph
        .define_name("RangeName", range_def, NameScope::Workbook)
        .unwrap();

    let (_name, named_range) = graph
        .named_ranges_iter()
        .find(|(n, _)| n.as_str() == "RangeName")
        .expect("range name should exist");

    assert_eq!(
        graph.get_vertex_kind(named_range.vertex),
        VertexKind::NamedArray
    );
}

#[test]
fn named_range_dirty_propagation_reaches_formula() {
    let mut graph = DependencyGraph::new();
    graph.set_cell_value("Sheet1", 1, 1, lit_num(5.0)).unwrap();

    let base_ref = CellRef::new(0, Coord::new(0, 0, true, true));
    graph
        .define_name(
            "Input",
            NamedDefinition::Cell(base_ref),
            NameScope::Workbook,
        )
        .unwrap();

    let ast = parse("=Input + 1").unwrap();
    let formula_summary = graph.set_cell_formula("Sheet1", 2, 1, ast).unwrap();
    assert!(
        formula_summary.affected_vertices.contains(
            &graph
                .get_vertex_for_cell(&CellRef::new(0, Coord::new(1, 0, true, true)))
                .unwrap()
        )
    );

    let name_vertex = graph
        .named_ranges_iter()
        .find(|(n, _)| n.as_str() == "Input")
        .unwrap()
        .1
        .vertex;
    let formula_vertex = graph
        .get_vertex_for_cell(&CellRef::new(0, Coord::new(1, 0, true, true)))
        .unwrap();

    let summary = graph.set_cell_value("Sheet1", 1, 1, lit_num(7.0)).unwrap();
    let affected: FxHashSet<_> = summary.affected_vertices.into_iter().collect();
    assert!(
        affected.contains(&name_vertex),
        "expected name vertex to be dirtied when base cell edits"
    );
    assert!(
        affected.contains(&formula_vertex),
        "expected formula dependent to be dirtied when name changes"
    );
}

#[test]
fn named_range_eval_mutation_propagates() {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());

    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(10.0))
        .unwrap();

    let sheet_id = engine.sheet_id_mut("Sheet1");
    let input_ref = CellRef::new(sheet_id, Coord::new(0, 0, true, true));
    engine
        .define_name(
            "InputValue",
            NamedDefinition::Cell(input_ref),
            NameScope::Workbook,
        )
        .unwrap();

    let formula_ast = parse("=InputValue*2").unwrap();
    engine
        .set_cell_formula("Sheet1", 2, 1, formula_ast)
        .unwrap();

    engine.evaluate_all().unwrap();
    let initial = engine
        .get_cell_value("Sheet1", 2, 1)
        .expect("initial output");

    assert!(matches!(initial, LiteralValue::Number(n) if (n - 20.0).abs() < 1e-9));

    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(25.0))
        .unwrap();
    engine.evaluate_all().unwrap();

    let updated = engine
        .get_cell_value("Sheet1", 2, 1)
        .expect("updated output");
    assert!(matches!(updated, LiteralValue::Number(n) if (n - 50.0).abs() < 1e-9));
}

#[test]
fn engine_get_cell_value_handles_named_range_formula() {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(10.0))
        .unwrap();

    let sheet_id = engine.graph.sheet_id_mut("Sheet1");
    let input_ref = CellRef::new(sheet_id, Coord::new(0, 0, true, true));
    engine
        .graph
        .define_name(
            "InputValue",
            NamedDefinition::Cell(input_ref),
            NameScope::Workbook,
        )
        .unwrap();

    let formula_ast = parse("=InputValue*2").unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 2, formula_ast)
        .unwrap();

    engine.evaluate_all().unwrap();

    let via_engine = engine
        .get_cell_value("Sheet1", 1, 2)
        .expect("engine should surface formula result");
    assert!(matches!(via_engine, LiteralValue::Number(n) if (n - 20.0).abs() < 1e-9));

    // In Arrow-canonical mode, the dependency graph is not allowed to cache cell/formula values.
    // The engine must surface the value via Arrow storage instead.
    assert!(engine.graph.get_cell_value("Sheet1", 1, 2).is_none());

    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(25.0))
        .unwrap();
    engine.evaluate_all().unwrap();

    let updated_engine = engine
        .get_cell_value("Sheet1", 1, 2)
        .expect("engine should reflect updated named range");
    assert!(matches!(updated_engine, LiteralValue::Number(n) if (n - 50.0).abs() < 1e-9));

    assert!(engine.graph.get_cell_value("Sheet1", 1, 2).is_none());
}

#[test]
fn engine_sheet_scope_precedence_prefers_sheet_over_workbook() {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());

    let sheet1 = engine.sheet_id_mut("Sheet1");
    engine.add_sheet("Sheet2").unwrap();
    let sheet2 = engine.sheet_id_mut("Sheet2");

    engine
        .define_name(
            "X",
            NamedDefinition::Literal(LiteralValue::Number(1.0)),
            NameScope::Workbook,
        )
        .unwrap();
    engine
        .define_name(
            "X",
            NamedDefinition::Literal(LiteralValue::Number(2.0)),
            NameScope::Sheet(sheet1),
        )
        .unwrap();

    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=X").unwrap())
        .unwrap();
    engine
        .set_cell_formula("Sheet2", 1, 1, parse("=X").unwrap())
        .unwrap();

    engine.evaluate_all().unwrap();

    let v1 = engine.get_cell_value("Sheet1", 1, 1).unwrap();
    assert!(matches!(v1, LiteralValue::Number(n) if (n - 2.0).abs() < 1e-9));

    let v2 = engine.get_cell_value("Sheet2", 1, 1).unwrap();
    assert!(matches!(v2, LiteralValue::Number(n) if (n - 1.0).abs() < 1e-9));

    // Ensure lookups are per-sheet.
    assert!(engine.graph.resolve_name_entry("X", sheet1).is_some());
    assert!(engine.graph.resolve_name_entry("X", sheet2).is_some());
}

#[test]
fn engine_named_ranges_snapshot_includes_workbook_and_sheet_scopes() {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    let sheet1 = engine.sheet_id_mut("Sheet1");
    engine.add_sheet("Sheet2").unwrap();

    engine
        .define_name(
            "GlobalX",
            NamedDefinition::Literal(LiteralValue::Number(1.0)),
            NameScope::Workbook,
        )
        .unwrap();
    engine
        .define_name(
            "LocalX",
            NamedDefinition::Literal(LiteralValue::Number(2.0)),
            NameScope::Sheet(sheet1),
        )
        .unwrap();

    let all = engine.named_ranges_snapshot();
    assert_eq!(all.len(), 2);
    assert!(
        all.iter()
            .any(|n| n.name == "GlobalX" && n.scope == NameScope::Workbook)
    );
    assert!(
        all.iter()
            .any(|n| n.name == "LocalX" && n.scope == NameScope::Sheet(sheet1))
    );

    let visible_on_sheet1 = engine.named_ranges_snapshot_for_sheet(sheet1);
    assert_eq!(visible_on_sheet1.len(), 2);

    let sheet2 = engine.sheet_id("Sheet2").unwrap();
    let visible_on_sheet2 = engine.named_ranges_snapshot_for_sheet(sheet2);
    assert_eq!(visible_on_sheet2.len(), 1);
    assert_eq!(visible_on_sheet2[0].name, "GlobalX");
}

#[test]
fn named_range_resolution_is_case_insensitive_by_default() {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(10.0))
        .unwrap();

    let sheet_id = engine.sheet_id_mut("Sheet1");
    let input_ref = CellRef::new(sheet_id, Coord::new(0, 0, true, true));
    engine
        .define_name(
            "InputValue",
            NamedDefinition::Cell(input_ref),
            NameScope::Workbook,
        )
        .unwrap();

    // Reference the name using different casing.
    let ast = parse("=inputvalue*2").unwrap();
    engine.set_cell_formula("Sheet1", 2, 1, ast).unwrap();
    let v = engine
        .evaluate_cell("Sheet1", 2, 1)
        .unwrap()
        .expect("computed value");
    assert_eq!(v, LiteralValue::Number(20.0));
}

#[test]
fn named_range_resolution_is_unicode_case_insensitive_by_default() {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(10.0))
        .unwrap();

    let sheet_id = engine.sheet_id_mut("Sheet1");
    let input_ref = CellRef::new(sheet_id, Coord::new(0, 0, true, true));
    engine
        .define_name(
            "Ввод",
            NamedDefinition::Cell(input_ref),
            NameScope::Workbook,
        )
        .unwrap();

    let ast = parse("=ввод*2").unwrap();
    engine.set_cell_formula("Sheet1", 2, 1, ast).unwrap();
    let v = engine
        .evaluate_cell("Sheet1", 2, 1)
        .unwrap()
        .expect("computed value");
    assert_eq!(v, LiteralValue::Number(20.0));
}

#[test]
fn named_range_definition_rejects_case_insensitive_collisions() {
    let mut graph = DependencyGraph::new();
    graph
        .define_name(
            "Sales",
            NamedDefinition::Literal(LiteralValue::Number(1.0)),
            NameScope::Workbook,
        )
        .unwrap();

    let err = graph
        .define_name(
            "sales",
            NamedDefinition::Literal(LiteralValue::Number(2.0)),
            NameScope::Workbook,
        )
        .expect_err("expected collision error");

    assert_eq!(err.kind, ExcelErrorKind::Name);
}

#[test]
fn named_range_definition_rejects_unicode_case_insensitive_collisions() {
    let mut graph = DependencyGraph::new();
    graph
        .define_name(
            "Ввод",
            NamedDefinition::Literal(LiteralValue::Number(1.0)),
            NameScope::Workbook,
        )
        .unwrap();

    let err = graph
        .define_name(
            "ввод",
            NamedDefinition::Literal(LiteralValue::Number(2.0)),
            NameScope::Workbook,
        )
        .expect_err("expected collision error");

    assert_eq!(err.kind, ExcelErrorKind::Name);
}

#[test]
fn named_range_definition_allows_distinct_cases_when_case_sensitive_enabled() {
    let cfg = EvalConfig {
        case_sensitive_names: true,
        ..EvalConfig::default()
    };
    let mut graph = DependencyGraph::new_with_config(cfg);

    graph
        .define_name(
            "Sales",
            NamedDefinition::Literal(LiteralValue::Number(1.0)),
            NameScope::Workbook,
        )
        .unwrap();
    graph
        .define_name(
            "sales",
            NamedDefinition::Literal(LiteralValue::Number(2.0)),
            NameScope::Workbook,
        )
        .unwrap();
}

#[test]
fn engine_range_named_array_dependency_propagates() {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());

    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(10.0))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 2, 1, LiteralValue::Number(20.0))
        .unwrap();

    let sheet_id = engine.sheet_id_mut("Sheet1");
    let start = CellRef::new(sheet_id, Coord::new(0, 0, true, true));
    let end = CellRef::new(sheet_id, Coord::new(1, 0, true, true));
    engine
        .define_name(
            "InputRange",
            NamedDefinition::Range(RangeRef::new(start, end)),
            NameScope::Workbook,
        )
        .unwrap();

    engine
        .set_cell_formula("Sheet1", 1, 2, parse("=SUM(InputRange)").unwrap())
        .unwrap();

    engine.evaluate_all().unwrap();
    let initial = engine.get_cell_value("Sheet1", 1, 2).unwrap();
    assert!(matches!(initial, LiteralValue::Number(n) if (n - 30.0).abs() < 1e-9));

    let name_vertex = engine
        .graph
        .resolve_name_entry("InputRange", sheet_id)
        .unwrap()
        .vertex;
    assert_eq!(
        engine.graph.get_vertex_kind(name_vertex),
        VertexKind::NamedArray
    );

    engine
        .set_cell_value("Sheet1", 2, 1, LiteralValue::Number(50.0))
        .unwrap();

    let pending = engine.evaluation_vertices();
    assert!(
        pending.contains(&name_vertex),
        "named range vertex should be dirtied after dependency edit"
    );

    engine.evaluate_all().unwrap();
    let updated = engine.get_cell_value("Sheet1", 1, 2).unwrap();
    assert!(matches!(updated, LiteralValue::Number(n) if (n - 60.0).abs() < 1e-9));
}

#[test]
fn named_range_chain_propagates_dirty() {
    let mut graph = DependencyGraph::new();
    graph.set_cell_value("Sheet1", 1, 1, lit_num(2.0)).unwrap();

    let inner_ref = CellRef::new(0, Coord::new(0, 0, true, true));
    graph
        .define_name(
            "Inner",
            NamedDefinition::Cell(inner_ref),
            NameScope::Workbook,
        )
        .unwrap();

    let outer_ast = parse("=Inner * 2").unwrap();
    graph
        .define_name(
            "Outer",
            NamedDefinition::Formula {
                ast: outer_ast,
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            },
            NameScope::Workbook,
        )
        .unwrap();

    let sum_ast = parse("=Outer + 3").unwrap();
    graph.set_cell_formula("Sheet1", 2, 1, sum_ast).unwrap();

    let inner_vertex = graph
        .named_ranges_iter()
        .find(|(n, _)| n.as_str() == "Inner")
        .unwrap()
        .1
        .vertex;
    let outer_vertex = graph
        .named_ranges_iter()
        .find(|(n, _)| n.as_str() == "Outer")
        .unwrap()
        .1
        .vertex;
    let formula_vertex = graph
        .get_vertex_for_cell(&CellRef::new(0, Coord::new(1, 0, true, true)))
        .unwrap();

    let summary = graph.set_cell_value("Sheet1", 1, 1, lit_num(6.0)).unwrap();
    let affected: FxHashSet<_> = summary.affected_vertices.into_iter().collect();

    assert!(affected.contains(&inner_vertex));
    assert!(affected.contains(&outer_vertex));
    assert!(affected.contains(&formula_vertex));
}

#[test]
fn test_named_range_resolution() {
    let mut graph = DependencyGraph::new();

    // Define workbook-scoped name
    let wb_def = NamedDefinition::Cell(CellRef::new(0, Coord::new(0, 0, true, true)));
    graph
        .define_name("GlobalName", wb_def, NameScope::Workbook)
        .unwrap();

    // Define sheet-scoped name with same name
    let sheet_def = NamedDefinition::Cell(CellRef::new(0, Coord::new(1, 1, true, true)));
    graph
        .define_name("GlobalName", sheet_def, NameScope::Sheet(0))
        .unwrap();

    // Sheet scope should take precedence
    let resolved = graph.resolve_name("GlobalName", 0).unwrap();
    match resolved {
        NamedDefinition::Cell(cell_ref) => {
            assert_eq!(cell_ref.coord.row(), 1);
            assert_eq!(cell_ref.coord.col(), 1);
        }
        _ => panic!("Expected Cell definition"),
    }
}

#[test]
fn test_named_range_for_range() {
    let mut graph = DependencyGraph::new();

    // Define a range A1:C3
    let start = CellRef::new(0, Coord::new(0, 0, true, true));
    let end = CellRef::new(0, Coord::from_excel(2, 2, true, true));
    let range_def = NamedDefinition::Range(RangeRef::new(start, end));

    graph
        .define_name("DataRange", range_def, NameScope::Workbook)
        .unwrap();

    // Use in formula - should expand to dependencies
    let ast = parse("=SUM(DataRange)").unwrap();
    let result = graph.set_cell_formula("Sheet1", 5, 5, ast).unwrap();

    // Should have created placeholders for the range
    assert!(!result.created_placeholders.is_empty());
}

#[test]
fn test_invalid_name_rejected() {
    let mut graph = DependencyGraph::new();

    // Try to create a name that looks like a cell reference
    let def = NamedDefinition::Cell(CellRef::new(0, Coord::new(0, 0, true, true)));

    let result = graph.define_name("A1", def.clone(), NameScope::Workbook);
    assert!(result.is_err());
    assert!(matches!(result.unwrap_err().kind, ExcelErrorKind::Name));

    // Try to create a name with invalid characters
    let result = graph.define_name("My Name", def.clone(), NameScope::Workbook);
    assert!(result.is_err());

    // Valid names should work
    assert!(
        graph
            .define_name("MyName", def.clone(), NameScope::Workbook)
            .is_ok()
    );
    assert!(
        graph
            .define_name("_Name", def.clone(), NameScope::Sheet(0))
            .is_ok()
    );
    assert!(
        graph
            .define_name("Name.Value", def, NameScope::Sheet(0))
            .is_ok()
    );
}

#[test]
fn test_duplicate_name_error() {
    let mut graph = DependencyGraph::new();

    let def = NamedDefinition::Cell(CellRef::new(0, Coord::new(0, 0, true, true)));

    // First definition should succeed
    graph
        .define_name("MyName", def.clone(), NameScope::Workbook)
        .unwrap();

    // Duplicate in same scope should fail
    let result = graph.define_name("MyName", def.clone(), NameScope::Workbook);
    assert!(result.is_err());

    // Same name in different scope should succeed
    assert!(
        graph
            .define_name("MyName", def, NameScope::Sheet(0))
            .is_ok()
    );
}

#[test]
fn test_undefined_name_evaluates_to_name_and_heals() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());

    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=UndefinedName*2").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();

    match engine.get_cell_value("Sheet1", 1, 1) {
        Some(LiteralValue::Error(e)) => assert_eq!(e.kind, ExcelErrorKind::Name),
        other => panic!("expected #NAME? for unresolved symbol, got {other:?}"),
    }

    engine
        .define_name(
            "UndefinedName",
            NamedDefinition::Literal(LiteralValue::Number(5.0)),
            NameScope::Workbook,
        )
        .unwrap();
    engine.evaluate_all().unwrap();

    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(10.0))
    );
}

#[test]
fn pending_workbook_name_heal_tracks_future_updates() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());

    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=Foo+1").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    match engine.get_cell_value("Sheet1", 1, 1) {
        Some(LiteralValue::Error(e)) => assert_eq!(e.kind, ExcelErrorKind::Name),
        other => panic!("expected #NAME? before healing, got {other:?}"),
    }

    engine
        .define_name(
            "Foo",
            NamedDefinition::Literal(LiteralValue::Number(10.0)),
            NameScope::Workbook,
        )
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(11.0))
    );

    engine
        .update_name(
            "Foo",
            NamedDefinition::Literal(LiteralValue::Number(20.0)),
            NameScope::Workbook,
        )
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(21.0))
    );
}

#[test]
fn pending_name_heal_is_case_insensitive_by_default() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());

    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=foo+1").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    match engine.get_cell_value("Sheet1", 1, 1) {
        Some(LiteralValue::Error(e)) => assert_eq!(e.kind, ExcelErrorKind::Name),
        other => panic!("expected unresolved lower-case symbol to yield #NAME?, got {other:?}"),
    }

    engine
        .define_name(
            "Foo",
            NamedDefinition::Literal(LiteralValue::Number(3.0)),
            NameScope::Workbook,
        )
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(4.0))
    );
}

#[test]
fn pending_sheet_scoped_name_heals_only_same_sheet() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    let sheet1 = engine.sheet_id_mut("Sheet1");
    engine.add_sheet("Sheet2").unwrap();

    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=LocalX").unwrap())
        .unwrap();
    engine
        .set_cell_formula("Sheet2", 1, 1, parse("=LocalX").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();

    engine
        .define_name(
            "LocalX",
            NamedDefinition::Literal(LiteralValue::Number(7.0)),
            NameScope::Sheet(sheet1),
        )
        .unwrap();
    engine.evaluate_all().unwrap();

    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(7.0))
    );
    match engine.get_cell_value("Sheet2", 1, 1) {
        Some(LiteralValue::Error(e)) => assert_eq!(e.kind, ExcelErrorKind::Name),
        other => panic!("expected Sheet2 formula to remain unresolved, got {other:?}"),
    }
}

#[test]
fn pending_formula_edit_clears_stale_name_intent() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());

    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=Foo").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();

    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=Bar").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();

    engine
        .define_name(
            "Foo",
            NamedDefinition::Literal(LiteralValue::Number(10.0)),
            NameScope::Workbook,
        )
        .unwrap();
    engine.evaluate_all().unwrap();

    match engine.get_cell_value("Sheet1", 1, 1) {
        Some(LiteralValue::Error(e)) => assert_eq!(e.kind, ExcelErrorKind::Name),
        other => panic!("expected formula to keep waiting on Bar, got {other:?}"),
    }

    engine
        .define_name(
            "Bar",
            NamedDefinition::Literal(LiteralValue::Number(20.0)),
            NameScope::Workbook,
        )
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(20.0))
    );
}

#[test]
fn pending_formula_overwrite_with_value_clears_stale_name_intent() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());

    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=Foo").unwrap())
        .unwrap();
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Number(42.0))
        .unwrap();
    engine.evaluate_all().unwrap();

    engine
        .define_name(
            "Foo",
            NamedDefinition::Literal(LiteralValue::Number(10.0)),
            NameScope::Workbook,
        )
        .unwrap();
    engine.evaluate_all().unwrap();

    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(42.0))
    );
}

#[test]
fn pending_mixed_and_multi_name_formulas_heal_incrementally() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());

    engine
        .define_name(
            "Known",
            NamedDefinition::Literal(LiteralValue::Number(2.0)),
            NameScope::Workbook,
        )
        .unwrap();

    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=Known+Missing").unwrap())
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 2, parse("=Foo+Bar").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();

    match engine.get_cell_value("Sheet1", 1, 1) {
        Some(LiteralValue::Error(e)) => assert_eq!(e.kind, ExcelErrorKind::Name),
        other => panic!("expected mixed formula to start unresolved, got {other:?}"),
    }
    match engine.get_cell_value("Sheet1", 1, 2) {
        Some(LiteralValue::Error(e)) => assert_eq!(e.kind, ExcelErrorKind::Name),
        other => panic!("expected double-missing formula to start unresolved, got {other:?}"),
    }

    engine
        .define_name(
            "Missing",
            NamedDefinition::Literal(LiteralValue::Number(5.0)),
            NameScope::Workbook,
        )
        .unwrap();
    engine
        .define_name(
            "Foo",
            NamedDefinition::Literal(LiteralValue::Number(10.0)),
            NameScope::Workbook,
        )
        .unwrap();
    engine.evaluate_all().unwrap();

    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Number(7.0))
    );
    match engine.get_cell_value("Sheet1", 1, 2) {
        Some(LiteralValue::Error(e)) => assert_eq!(e.kind, ExcelErrorKind::Name),
        other => panic!("expected Foo+Bar to remain unresolved until Bar exists, got {other:?}"),
    }

    engine
        .define_name(
            "Bar",
            NamedDefinition::Literal(LiteralValue::Number(3.0)),
            NameScope::Workbook,
        )
        .unwrap();
    engine.evaluate_all().unwrap();

    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 2),
        Some(LiteralValue::Number(13.0))
    );
}

#[test]
fn test_update_named_range() {
    let mut graph = DependencyGraph::new();

    // Define initial name
    let def1 = NamedDefinition::Cell(CellRef::new(0, Coord::new(0, 0, true, true)));
    graph
        .define_name("MyCell", def1, NameScope::Workbook)
        .unwrap();

    // Set value in A1
    graph.set_cell_value("Sheet1", 1, 1, lit_num(10.0)).unwrap();

    // Create formula using the name
    let ast = parse("=MyCell+5").unwrap();
    graph.set_cell_formula("Sheet1", 1, 3, ast).unwrap();

    // Update the name to point to B1
    let def2 = NamedDefinition::Cell(CellRef::new(0, Coord::new(0, 1, true, true)));
    graph
        .update_name("MyCell", def2, NameScope::Workbook)
        .unwrap();

    // The formula should now be marked dirty
    // We'll just verify that the update succeeded for now
    // In a real test, we'd check that evaluation picks up the new reference
}

#[test]
fn test_update_named_range_multiple_times_redirties_dependents() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());

    for (row, value) in [(1, 10.0), (2, 20.0), (3, 30.0), (4, 40.0)] {
        engine
            .set_cell_value("Sheet1", row, 1, LiteralValue::Number(value))
            .unwrap();
    }

    let sid = engine.sheet_id("Sheet1").unwrap();
    let range_def = |start_row, end_row| {
        let start = CellRef::new(sid, Coord::from_excel(start_row, 1, true, true));
        let end = CellRef::new(sid, Coord::from_excel(end_row, 1, true, true));
        NamedDefinition::Range(RangeRef::new(start, end))
    };

    engine
        .define_name("DataRange", range_def(1, 2), NameScope::Workbook)
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 2, parse("=SUM(DataRange)").unwrap())
        .unwrap();

    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 2),
        Some(LiteralValue::Number(30.0))
    );

    engine
        .update_name("DataRange", range_def(2, 3), NameScope::Workbook)
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 2),
        Some(LiteralValue::Number(50.0))
    );

    engine
        .update_name("DataRange", range_def(3, 4), NameScope::Workbook)
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 1, 2),
        Some(LiteralValue::Number(70.0))
    );
}

#[test]
fn test_delete_named_range() {
    let mut graph = DependencyGraph::new();

    // Define a name
    let def = NamedDefinition::Cell(CellRef::new(0, Coord::new(0, 0, true, true)));
    graph
        .define_name("TempName", def, NameScope::Workbook)
        .unwrap();

    // Use in formula
    let ast = parse("=TempName").unwrap();
    let vertex_id = graph
        .set_cell_formula("Sheet1", 1, 2, ast)
        .unwrap()
        .affected_vertices[0];

    // Delete the name
    graph.delete_name("TempName", NameScope::Workbook).unwrap();

    // The formula should be marked dirty (will error on next eval)
    assert!(graph.is_dirty(vertex_id));
}

#[test]
fn test_named_formula() {
    let mut graph = DependencyGraph::new();

    // Set up some values
    graph.set_cell_value("Sheet1", 1, 1, lit_num(10.0)).unwrap();
    graph.set_cell_value("Sheet1", 1, 2, lit_num(20.0)).unwrap();

    // Define a named formula
    let formula_ast = parse("=A1+B1").unwrap();
    let def = NamedDefinition::Formula {
        ast: formula_ast,
        dependencies: Vec::new(), // Will be computed
        range_deps: Vec::new(),
    };

    graph
        .define_name("Total", def, NameScope::Workbook)
        .unwrap();

    // Use the named formula in another formula
    let ast = parse("=Total*2").unwrap();
    let result = graph.set_cell_formula("Sheet1", 2, 2, ast);

    // Should succeed and create dependencies
    assert!(result.is_ok());
}

#[test]
fn test_circular_reference_through_names() {
    let mut graph = DependencyGraph::new();

    // Create a simpler circular reference through named ranges
    // Define NamedRange1 pointing to A1
    graph
        .define_name(
            "NamedRange1",
            NamedDefinition::Cell(CellRef::new(0, Coord::new(0, 0, true, true))),
            NameScope::Workbook,
        )
        .unwrap();

    // A1 = NamedRange1 (self-reference through name)
    let ast1 = parse("=NamedRange1").unwrap();
    let result = graph.set_cell_formula("Sheet1", 1, 1, ast1);

    // Should detect the self-reference cycle
    assert!(result.is_err());
    assert!(matches!(result.unwrap_err().kind, ExcelErrorKind::Circ));
}

#[test]
fn test_name_scope_precedence() {
    let mut graph = DependencyGraph::new();

    // Set values in different cells
    graph
        .set_cell_value("Sheet1", 1, 1, lit_num(100.0))
        .unwrap();
    graph
        .set_cell_value("Sheet1", 2, 2, lit_num(200.0))
        .unwrap();

    // Define workbook-scoped name pointing to A1
    let wb_def = NamedDefinition::Cell(CellRef::new(0, Coord::new(0, 0, true, true)));
    graph
        .define_name("Value", wb_def, NameScope::Workbook)
        .unwrap();

    // Define sheet-scoped name with same name pointing to B2
    let sheet_def = NamedDefinition::Cell(CellRef::new(0, Coord::new(1, 1, true, true)));
    graph
        .define_name("Value", sheet_def, NameScope::Sheet(0))
        .unwrap();

    // Formula in Sheet1 should use sheet-scoped name (B2 = 200)
    let ast = parse("=Value").unwrap();
    let result = graph.set_cell_formula("Sheet1", 2, 3, ast);
    assert!(result.is_ok());

    // The formula should depend on B2, not A1
    // This would be verified during evaluation
}

#[test]
fn test_large_named_range_compression() {
    let mut graph = DependencyGraph::new();

    // Define a large range that should be kept compressed
    let start = CellRef::new(0, Coord::new(0, 0, true, true));
    let end = CellRef::new(0, Coord::new(999, 99, true, true)); // 1000x100 range
    let range_def = NamedDefinition::Range(RangeRef::new(start, end));

    graph
        .define_name("BigData", range_def, NameScope::Workbook)
        .unwrap();

    // Use in formula
    let ast = parse("=SUM(BigData)").unwrap();
    let result = graph.set_cell_formula("Sheet1", 1000, 0, ast).unwrap();

    // Should not create individual placeholders for such a large range
    // (depends on config.range_expansion_limit)
    assert!(result.created_placeholders.len() < 100000);
}

// ============ Phase 2: Structural Operations Tests ============

#[test]
fn test_named_range_insert_rows() {
    use crate::engine::graph::editor::reference_adjuster::ShiftOperation;

    let mut graph = DependencyGraph::new();

    // Define a named cell at B5 (row 4, col 1 in 0-based) with relative references
    let def = NamedDefinition::Cell(CellRef::new(0, Coord::new(4, 1, false, false)));
    graph
        .define_name("Target", def, NameScope::Workbook)
        .unwrap();

    // Insert 2 rows before row 3
    let op = ShiftOperation::InsertRows {
        sheet_id: 0,
        before: 3,
        count: 2,
    };

    graph.adjust_named_ranges(&op).unwrap();

    // Check that Target now points to B7 (row 6, col 1)
    let adjusted = graph.resolve_name("Target", 0).unwrap();
    match adjusted {
        NamedDefinition::Cell(cell_ref) => {
            assert_eq!(cell_ref.coord.row(), 6, "Row should shift from 4 to 6");
            assert_eq!(cell_ref.coord.col(), 1, "Column should remain 1");
        }
        _ => panic!("Expected Cell definition"),
    }
}

#[test]
fn test_named_range_delete_rows() {
    use crate::engine::graph::editor::reference_adjuster::ShiftOperation;

    let mut graph = DependencyGraph::new();

    // Define a named cell at B10 (row 9, col 1 in 0-based) with relative references
    let def = NamedDefinition::Cell(CellRef::new(0, Coord::new(9, 1, false, false)));
    graph
        .define_name("Target", def, NameScope::Workbook)
        .unwrap();

    // Delete 3 rows starting at row 2
    let op = ShiftOperation::DeleteRows {
        sheet_id: 0,
        start: 2,
        count: 3,
    };

    graph.adjust_named_ranges(&op).unwrap();

    // Check that Target now points to B7 (row 6, col 1)
    let adjusted = graph.resolve_name("Target", 0).unwrap();
    match adjusted {
        NamedDefinition::Cell(cell_ref) => {
            assert_eq!(cell_ref.coord.row(), 6, "Row should shift from 9 to 6");
            assert_eq!(cell_ref.coord.col(), 1, "Column should remain 1");
        }
        _ => panic!("Expected Cell definition"),
    }
}

#[test]
fn test_named_range_insert_columns() {
    use crate::engine::graph::editor::reference_adjuster::ShiftOperation;

    let mut graph = DependencyGraph::new();

    // Define a named cell at E3 (row 2, col 4 in 0-based) with relative references
    let def = NamedDefinition::Cell(CellRef::new(0, Coord::new(2, 4, false, false)));
    graph
        .define_name("Target", def, NameScope::Workbook)
        .unwrap();

    // Insert 2 columns before column 2
    let op = ShiftOperation::InsertColumns {
        sheet_id: 0,
        before: 2,
        count: 2,
    };

    graph.adjust_named_ranges(&op).unwrap();

    // Check that Target now points to G3 (row 2, col 6)
    let adjusted = graph.resolve_name("Target", 0).unwrap();
    match adjusted {
        NamedDefinition::Cell(cell_ref) => {
            assert_eq!(cell_ref.coord.row(), 2, "Row should remain 2");
            assert_eq!(cell_ref.coord.col(), 6, "Column should shift from 4 to 6");
        }
        _ => panic!("Expected Cell definition"),
    }
}

#[test]
fn test_named_range_delete_columns() {
    use crate::engine::graph::editor::reference_adjuster::ShiftOperation;

    let mut graph = DependencyGraph::new();

    // Define a named cell at J3 (row 2, col 9 in 0-based) with relative references
    let def = NamedDefinition::Cell(CellRef::new(0, Coord::new(2, 9, false, false)));
    graph
        .define_name("Target", def, NameScope::Workbook)
        .unwrap();

    // Delete 3 columns starting at column 4
    let op = ShiftOperation::DeleteColumns {
        sheet_id: 0,
        start: 4,
        count: 3,
    };

    graph.adjust_named_ranges(&op).unwrap();

    // Check that Target now points to G3 (row 2, col 6)
    let adjusted = graph.resolve_name("Target", 0).unwrap();
    match adjusted {
        NamedDefinition::Cell(cell_ref) => {
            assert_eq!(cell_ref.coord.row(), 2, "Row should remain 2");
            assert_eq!(cell_ref.coord.col(), 6, "Column should shift from 9 to 6");
        }
        _ => panic!("Expected Cell definition"),
    }
}

#[test]
fn test_named_range_adjustment() {
    use crate::engine::graph::editor::reference_adjuster::ShiftOperation;

    let mut graph = DependencyGraph::new();

    // Define a range B2:D4 (0-based: row 1-3, col 1-3) with relative references
    let start = CellRef::new(0, Coord::new(1, 1, false, false));
    let end = CellRef::new(0, Coord::new(3, 3, false, false));
    let range_def = NamedDefinition::Range(RangeRef::new(start, end));

    graph
        .define_name("DataRange", range_def, NameScope::Workbook)
        .unwrap();

    // Insert a row before row 2
    let op = ShiftOperation::InsertRows {
        sheet_id: 0,
        before: 2,
        count: 1,
    };

    graph.adjust_named_ranges(&op).unwrap();

    // Check that range adjusted to B2:D5 (row 1-4, col 1-3)
    let adjusted = graph.resolve_name("DataRange", 0).unwrap();
    match adjusted {
        NamedDefinition::Range(range_ref) => {
            assert_eq!(range_ref.start.coord.row(), 1, "Start row should remain 1");
            assert_eq!(
                range_ref.end.coord.row(),
                4,
                "End row should shift from 3 to 4"
            );
            assert_eq!(range_ref.start.coord.col(), 1, "Start col should remain 1");
            assert_eq!(range_ref.end.coord.col(), 3, "End col should remain 3");
        }
        _ => panic!("Expected Range definition"),
    }
}

#[test]
fn test_named_formula_adjustment() {
    use crate::engine::graph::editor::reference_adjuster::ShiftOperation;

    let mut graph = DependencyGraph::new();

    // Define a named formula that references A1+B1
    let formula_ast = parse("=A1+B1").unwrap();
    let def = NamedDefinition::Formula {
        ast: formula_ast,
        dependencies: Vec::new(),
        range_deps: Vec::new(),
    };

    graph
        .define_name("Total", def, NameScope::Workbook)
        .unwrap();

    // Insert a row at the beginning
    let op = ShiftOperation::InsertRows {
        sheet_id: 0,
        before: 0,
        count: 1,
    };

    graph.adjust_named_ranges(&op).unwrap();

    // Check that formula now references A2+B2
    let adjusted = graph.resolve_name("Total", 0).unwrap();
    match adjusted {
        NamedDefinition::Formula { ast, .. } => {
            // The AST should have been adjusted
            // This would be verified by checking the AST structure
            // For now we just verify it's still a formula
            assert!(matches!(
                ast.node_type,
                formualizer_parse::parser::ASTNodeType::BinaryOp { .. }
            ));
        }
        _ => panic!("Expected Formula definition"),
    }
}

#[test]
fn named_formula_adjustment_is_scope_and_sheet_aware() {
    use crate::engine::graph::editor::reference_adjuster::ShiftOperation;

    let mut graph = DependencyGraph::new();
    let other_id = graph.add_sheet("Other").unwrap();

    graph
        .define_name(
            "WorkbookFormula",
            NamedDefinition::Formula {
                ast: parse("=A1+Other!A1").unwrap(),
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            },
            NameScope::Workbook,
        )
        .unwrap();
    graph
        .define_name(
            "SheetFormula",
            NamedDefinition::Formula {
                ast: parse("=A1+Sheet1!A1").unwrap(),
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            },
            NameScope::Sheet(other_id),
        )
        .unwrap();

    graph
        .adjust_named_ranges(&ShiftOperation::DeleteRows {
            sheet_id: 0,
            start: 0,
            count: 1,
        })
        .unwrap();

    match graph.resolve_name("WorkbookFormula", other_id).unwrap() {
        NamedDefinition::Formula { ast, .. } => {
            assert_eq!(canonical_formula(ast), "=#REF! + Other!A1");
        }
        other => panic!("expected workbook formula, got {other:?}"),
    }
    match graph.resolve_name("SheetFormula", other_id).unwrap() {
        NamedDefinition::Formula { ast, .. } => {
            assert_eq!(canonical_formula(ast), "=A1 + #REF!");
        }
        other => panic!("expected sheet formula, got {other:?}"),
    }
}

#[test]
fn test_named_range_delete_causes_ref_error() {
    use crate::engine::graph::editor::reference_adjuster::ShiftOperation;

    let mut graph = DependencyGraph::new();

    // Define a named cell at B3 (row 2, col 1 in 0-based) with relative references
    let def = NamedDefinition::Cell(CellRef::new(0, Coord::new(2, 1, false, false)));
    graph
        .define_name("Target", def, NameScope::Workbook)
        .unwrap();

    // Delete the row containing the named cell
    let op = ShiftOperation::DeleteRows {
        sheet_id: 0,
        start: 2,
        count: 1,
    };

    graph.adjust_named_ranges(&op).unwrap();
    match graph.resolve_name("Target", 0).unwrap() {
        NamedDefinition::Formula { ast, .. } => assert_eq!(canonical_formula(ast), "=#REF!"),
        other => panic!("expected invalidated formula definition, got {other:?}"),
    }
}

// ============ Tests for Absolute vs Relative References ============

#[test]
fn test_absolute_references_track_row_inserts() {
    use crate::engine::graph::editor::reference_adjuster::ShiftOperation;

    let mut graph = DependencyGraph::new();

    // Define a named cell at $B$5 (absolute reference)
    let def = NamedDefinition::Cell(CellRef::new(0, Coord::new(4, 1, true, true)));
    graph
        .define_name("AbsoluteTarget", def, NameScope::Workbook)
        .unwrap();

    // Insert rows before row 3
    let op = ShiftOperation::InsertRows {
        sheet_id: 0,
        before: 3,
        count: 2,
    };

    graph.adjust_named_ranges(&op).unwrap();

    // AbsoluteTarget tracks the value to B7 (row 6, col 1).
    let adjusted = graph.resolve_name("AbsoluteTarget", 0).unwrap();
    match adjusted {
        NamedDefinition::Cell(cell_ref) => {
            assert_eq!(
                cell_ref.coord.row(),
                6,
                "Absolute row should track the insert"
            );
            assert_eq!(cell_ref.coord.col(), 1, "Absolute column should not change");
            assert!(cell_ref.coord.row_abs(), "Should still be absolute row");
            assert!(cell_ref.coord.col_abs(), "Should still be absolute column");
        }
        _ => panic!("Expected Cell definition"),
    }
}

#[test]
fn test_mixed_references_partial_adjustment() {
    use crate::engine::graph::editor::reference_adjuster::ShiftOperation;

    let mut graph = DependencyGraph::new();

    // Test $B5 (absolute column, relative row)
    let def1 = NamedDefinition::Cell(CellRef::new(0, Coord::new(4, 1, false, true)));
    graph
        .define_name("MixedRef1", def1, NameScope::Workbook)
        .unwrap();

    // Test B$5 (relative column, absolute row)
    let def2 = NamedDefinition::Cell(CellRef::new(0, Coord::new(4, 1, true, false)));
    graph
        .define_name("MixedRef2", def2, NameScope::Workbook)
        .unwrap();

    // Insert 2 rows before row 3
    let op = ShiftOperation::InsertRows {
        sheet_id: 0,
        before: 3,
        count: 2,
    };

    graph.adjust_named_ranges(&op).unwrap();

    // Check $B5 - row should move, column should not
    let mixed1 = graph.resolve_name("MixedRef1", 0).unwrap();
    match mixed1 {
        NamedDefinition::Cell(cell_ref) => {
            assert_eq!(
                cell_ref.coord.row(),
                6,
                "Relative row should shift from 4 to 6"
            );
            assert_eq!(cell_ref.coord.col(), 1, "Absolute column should remain 1");
            assert!(!cell_ref.coord.row_abs(), "Row should be relative");
            assert!(cell_ref.coord.col_abs(), "Column should be absolute");
        }
        _ => panic!("Expected Cell definition"),
    }

    // B$5 also tracks the structural row insert; `$` only affects copy/fill.
    let mixed2 = graph.resolve_name("MixedRef2", 0).unwrap();
    match mixed2 {
        NamedDefinition::Cell(cell_ref) => {
            assert_eq!(
                cell_ref.coord.row(),
                6,
                "Absolute row should track from 4 to 6"
            );
            assert_eq!(cell_ref.coord.col(), 1, "Column should remain 1");
            assert!(cell_ref.coord.row_abs(), "Row should be absolute");
            assert!(!cell_ref.coord.col_abs(), "Column should be relative");
        }
        _ => panic!("Expected Cell definition"),
    }
}

#[test]
fn test_mixed_references_column_operations() {
    use crate::engine::graph::editor::reference_adjuster::ShiftOperation;

    let mut graph = DependencyGraph::new();

    // Test $E3 (absolute column, relative row)
    let def1 = NamedDefinition::Cell(CellRef::new(0, Coord::new(2, 4, false, true)));
    graph
        .define_name("ColMixed1", def1, NameScope::Workbook)
        .unwrap();

    // Test E$3 (relative column, absolute row)
    let def2 = NamedDefinition::Cell(CellRef::new(0, Coord::new(2, 4, true, false)));
    graph
        .define_name("ColMixed2", def2, NameScope::Workbook)
        .unwrap();

    // Insert 2 columns before column 2
    let op = ShiftOperation::InsertColumns {
        sheet_id: 0,
        before: 2,
        count: 2,
    };

    graph.adjust_named_ranges(&op).unwrap();

    // $E3 tracks the structural column insert; `$` only affects copy/fill.
    let mixed1 = graph.resolve_name("ColMixed1", 0).unwrap();
    match mixed1 {
        NamedDefinition::Cell(cell_ref) => {
            assert_eq!(cell_ref.coord.row(), 2, "Row should remain 2");
            assert_eq!(
                cell_ref.coord.col(),
                6,
                "Absolute column should track from 4 to 6"
            );
            assert!(!cell_ref.coord.row_abs(), "Row should be relative");
            assert!(cell_ref.coord.col_abs(), "Column should be absolute");
        }
        _ => panic!("Expected Cell definition"),
    }

    // Check E$3 - column should move, row should not
    let mixed2 = graph.resolve_name("ColMixed2", 0).unwrap();
    match mixed2 {
        NamedDefinition::Cell(cell_ref) => {
            assert_eq!(cell_ref.coord.row(), 2, "Absolute row should remain 2");
            assert_eq!(
                cell_ref.coord.col(),
                6,
                "Relative column should shift from 4 to 6"
            );
            assert!(cell_ref.coord.row_abs(), "Row should be absolute");
            assert!(!cell_ref.coord.col_abs(), "Column should be relative");
        }
        _ => panic!("Expected Cell definition"),
    }
}

#[test]
fn test_range_with_mixed_references() {
    use crate::engine::graph::editor::reference_adjuster::ShiftOperation;

    let mut graph = DependencyGraph::new();

    // Define a range $B$2:D4 (absolute start, relative end)
    let start = CellRef::new(0, Coord::new(1, 1, true, true)); // $B$2
    let end = CellRef::new(0, Coord::new(3, 3, false, false)); // D4
    let range_def = NamedDefinition::Range(RangeRef::new(start, end));

    graph
        .define_name("MixedRange", range_def, NameScope::Workbook)
        .unwrap();

    // Insert a row before row 2
    let op = ShiftOperation::InsertRows {
        sheet_id: 0,
        before: 2,
        count: 1,
    };

    graph.adjust_named_ranges(&op).unwrap();

    // Check that range adjusted correctly
    let adjusted = graph.resolve_name("MixedRange", 0).unwrap();
    match adjusted {
        NamedDefinition::Range(range_ref) => {
            // Start ($B$2) is above the structural insert and remains unchanged.
            assert_eq!(
                range_ref.start.coord.row(),
                1,
                "Start row above the insert should remain 1"
            );
            assert_eq!(
                range_ref.start.coord.col(),
                1,
                "Absolute start col should remain 1"
            );

            // End (D4) should move to D5
            assert_eq!(
                range_ref.end.coord.row(),
                4,
                "Relative end row should shift from 3 to 4"
            );
            assert_eq!(range_ref.end.coord.col(), 3, "End col should remain 3");
        }
        _ => panic!("Expected Range definition"),
    }
}

#[test]
fn test_absolute_ref_deleted_returns_ref_error() {
    use crate::engine::graph::editor::reference_adjuster::ShiftOperation;

    let mut graph = DependencyGraph::new();

    // Define an absolute reference at $B$3
    let def = NamedDefinition::Cell(CellRef::new(0, Coord::new(2, 1, true, true)));
    graph
        .define_name("AbsoluteRef", def, NameScope::Workbook)
        .unwrap();

    // Delete rows that would include row 3 if it were relative
    let op = ShiftOperation::DeleteRows {
        sheet_id: 0,
        start: 2,
        count: 1,
    };

    graph.adjust_named_ranges(&op).unwrap();
    match graph.resolve_name("AbsoluteRef", 0).unwrap() {
        NamedDefinition::Formula { ast, .. } => assert_eq!(canonical_formula(ast), "=#REF!"),
        other => panic!("expected invalidated formula definition, got {other:?}"),
    }
}

// ============ Phase 3: VertexEditor Integration Tests ============

#[test]
fn test_vertex_editor_define_name_for_cell() {
    use crate::engine::graph::editor::VertexEditor;

    let mut graph = DependencyGraph::new();

    // Set a value in the cell we'll name
    graph
        .set_cell_value("Sheet1", 5, 2, lit_num(100.0))
        .unwrap();

    // Use VertexEditor to define a name
    {
        let mut editor = VertexEditor::new(&mut graph);
        editor
            .define_name_for_cell("TotalSales", "Sheet1", 5, 2, NameScope::Workbook)
            .expect("Should define name successfully");
    }

    // Verify the name was defined
    let resolved = graph.resolve_name("TotalSales", 0).unwrap();
    match resolved {
        NamedDefinition::Cell(cell_ref) => {
            assert_eq!(cell_ref.coord.row(), 4);
            assert_eq!(cell_ref.coord.col(), 1);
        }
        _ => panic!("Expected Cell definition"),
    }

    // Use the name in a formula
    let ast = parse("=TotalSales*1.1").unwrap();
    let result = graph.set_cell_formula("Sheet1", 10, 10, ast);
    assert!(result.is_ok());
}

#[test]
fn test_vertex_editor_define_name_for_range() {
    use crate::engine::graph::editor::VertexEditor;

    let mut graph = DependencyGraph::new();

    // Use VertexEditor to define a range name
    {
        let mut editor = VertexEditor::new(&mut graph);
        editor
            .define_name_for_range(
                "SalesData",
                "Sheet1",
                1,
                1, // A1
                10,
                3, // C10
                NameScope::Workbook,
            )
            .expect("Should define range name successfully");
    }

    // Verify the range was defined
    let resolved = graph.resolve_name("SalesData", 0).unwrap();
    match resolved {
        NamedDefinition::Range(range_ref) => {
            assert_eq!(range_ref.start.coord.row(), 0);
            assert_eq!(range_ref.start.coord.col(), 0);
            assert_eq!(range_ref.end.coord.row(), 9);
            assert_eq!(range_ref.end.coord.col(), 2);
        }
        _ => panic!("Expected Range definition"),
    }
}

#[test]
fn test_vertex_editor_sheet_scoped_names() {
    use crate::engine::graph::editor::VertexEditor;

    let mut graph = DependencyGraph::new();

    {
        let mut editor = VertexEditor::new(&mut graph);

        // Define workbook-scoped name
        editor
            .define_name_for_cell("Value", "Sheet1", 1, 1, NameScope::Workbook)
            .expect("Should define workbook name");

        // Define sheet-scoped name with same name
        editor
            .define_name_for_cell("Value", "Sheet1", 2, 2, NameScope::Sheet(0))
            .expect("Should define sheet name");
    }

    // Sheet scope should take precedence
    let resolved = graph.resolve_name("Value", 0).unwrap();
    match resolved {
        NamedDefinition::Cell(cell_ref) => {
            assert_eq!(
                cell_ref.coord.row(),
                1,
                "Sheet-scoped name should take precedence"
            );
            assert_eq!(cell_ref.coord.col(), 1);
        }
        _ => panic!("Expected Cell definition"),
    }
}

#[test]
fn test_vertex_editor_update_name() {
    use crate::engine::graph::editor::VertexEditor;

    let mut graph = DependencyGraph::new();

    // Set values in cells
    graph.set_cell_value("Sheet1", 1, 1, lit_num(10.0)).unwrap();
    graph.set_cell_value("Sheet1", 2, 2, lit_num(20.0)).unwrap();

    // Define initial name
    {
        let mut editor = VertexEditor::new(&mut graph);
        editor
            .define_name_for_cell("Target", "Sheet1", 1, 1, NameScope::Workbook)
            .expect("Should define name");
    }

    // Create formula using the name
    let ast = parse("=Target+5").unwrap();
    let vertex_id = graph
        .set_cell_formula("Sheet1", 3, 3, ast)
        .unwrap()
        .affected_vertices[0];

    // Update the name to point to a different cell
    {
        let mut editor = VertexEditor::new(&mut graph);
        let new_def = NamedDefinition::Cell(CellRef::new(0, Coord::from_excel(2, 2, true, true)));
        editor
            .update_name("Target", new_def, NameScope::Workbook)
            .expect("Should update name");
    }

    // The formula should now be marked dirty
    assert!(graph.is_dirty(vertex_id));
}

#[test]
fn test_vertex_editor_delete_name() {
    use crate::engine::graph::editor::VertexEditor;

    let mut graph = DependencyGraph::new();

    // Define a name
    {
        let mut editor = VertexEditor::new(&mut graph);
        editor
            .define_name_for_cell("TempName", "Sheet1", 1, 1, NameScope::Workbook)
            .expect("Should define name");
    }

    // Use in formula
    let ast = parse("=TempName").unwrap();
    let vertex_id = graph
        .set_cell_formula("Sheet1", 2, 2, ast)
        .unwrap()
        .affected_vertices[0];

    // Delete the name
    {
        let mut editor = VertexEditor::new(&mut graph);
        editor
            .delete_name("TempName", NameScope::Workbook)
            .expect("Should delete name");
    }

    // The formula should be marked dirty (will error on next eval)
    assert!(graph.is_dirty(vertex_id));

    // Verify the name is gone
    assert!(graph.resolve_name("TempName", 0).is_none());
}

#[test]
fn test_vertex_editor_invalid_sheet_name() {
    use crate::engine::graph::editor::VertexEditor;

    let mut graph = DependencyGraph::new();
    let mut editor = VertexEditor::new(&mut graph);

    // Try to define a name for a non-existent sheet
    let result =
        editor.define_name_for_cell("MyName", "NonExistentSheet", 1, 1, NameScope::Workbook);

    assert!(result.is_err());
    if let Err(e) = result {
        match e {
            crate::engine::graph::editor::EditorError::InvalidName { name, reason } => {
                assert_eq!(name, "NonExistentSheet");
                assert!(reason.contains("not found"));
            }
            _ => panic!("Expected InvalidName error"),
        }
    }
}

#[test]
fn test_vertex_editor_structural_operations_with_names() {
    use crate::engine::graph::editor::VertexEditor;

    let mut graph = DependencyGraph::new();

    // Define a named range that will be affected by structural operations
    {
        let mut editor = VertexEditor::new(&mut graph);
        // Manually create range with relative references so it will move
        let start = CellRef::new(0, Coord::new(3, 1, false, false)); // relative refs
        let end = CellRef::new(0, Coord::new(5, 1, false, false)); // relative refs
        let range_def = NamedDefinition::Range(RangeRef::new(start, end));
        editor
            .define_name("MyData", range_def, NameScope::Workbook)
            .expect("Should define range name");

        // Insert rows before the range
        editor.insert_rows(0, 2, 1).expect("Should insert row");
    }

    // Verify the range was adjusted
    let resolved = graph.resolve_name("MyData", 0).unwrap();
    match resolved {
        NamedDefinition::Range(range_ref) => {
            // Range should have shifted down by 1 row
            assert_eq!(
                range_ref.start.coord.row(),
                4,
                "Start should shift from 3 to 4"
            );
            assert_eq!(range_ref.end.coord.row(), 6, "End should shift from 5 to 6");
        }
        _ => panic!("Expected Range definition"),
    }
}

#[test]
fn test_vertex_editor_change_log() {
    let mut graph = DependencyGraph::new();
    let mut log = crate::engine::graph::editor::change_log::ChangeLog::new();

    let expected_deleted_def =
        NamedDefinition::Cell(CellRef::new(0, Coord::from_excel(2, 2, true, true)));

    {
        let mut editor =
            crate::engine::graph::editor::VertexEditor::with_logger(&mut graph, &mut log);

        // Perform operations
        editor
            .define_name_for_cell("Name1", "Sheet1", 1, 1, NameScope::Workbook)
            .expect("Should define name");

        editor
            .update_name("Name1", expected_deleted_def.clone(), NameScope::Workbook)
            .expect("Should update name");

        editor
            .delete_name("Name1", NameScope::Workbook)
            .expect("Should delete name");
    }

    // Check change log
    let changes = log.events();
    assert_eq!(changes.len(), 3, "Should have 3 change events");

    // Verify event types
    use crate::engine::graph::editor::change_log::ChangeEvent;
    assert!(matches!(&changes[0], ChangeEvent::DefineName { .. }));
    assert!(matches!(&changes[1], ChangeEvent::UpdateName { .. }));

    match &changes[2] {
        ChangeEvent::DeleteName {
            name,
            scope,
            old_definition,
        } => {
            assert_eq!(name, "Name1");
            assert_eq!(*scope, NameScope::Workbook);
            // Regression: old_definition must be captured *before* deletion.
            assert_eq!(old_definition.as_ref(), Some(&expected_deleted_def));
        }
        _ => panic!("Expected DeleteName event"),
    }
}

// Issue #170 mutation matrix:
// Cell Pin -> sheet_scoped_absolute_cell_name_tracks_row_insert_and_column_delete.
// Range-start Pin -> absolute_named_range_start_tracks_column_insert_at_its_boundary.
// Range-end Pin -> absolute_named_range_end_tracks_column_insert_inside_the_range.
// Formula Pin -> sheet_scoped_named_formula_delete_of_target_renders_ref_and_evaluates_ref.

#[test]
fn sheet_scoped_absolute_cell_name_tracks_row_insert_and_column_delete() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    let data = engine.sheet_id_mut("Data");
    engine
        .set_cell_value("Data", 5, 5, LiteralValue::Number(55.0))
        .unwrap();
    engine
        .define_name(
            "TrackedCell",
            NamedDefinition::Cell(CellRef::new(data, Coord::new(4, 4, true, true))),
            NameScope::Sheet(data),
        )
        .unwrap();
    engine
        .set_cell_formula("Data", 1, 1, parse("=TrackedCell").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Data", 1, 1), Some(lit_num(55.0)));

    engine.insert_rows("Data", 3, 2).unwrap();
    engine.delete_columns("Data", 2, 1).unwrap();
    engine.evaluate_all().unwrap();

    assert_eq!(engine.get_cell_value("Data", 1, 1), Some(lit_num(55.0)));
    let entry = engine.resolve_name_entry("TrackedCell", data).unwrap();
    match &entry.definition {
        NamedDefinition::Cell(reference) => {
            assert_eq!((reference.coord.row(), reference.coord.col()), (6, 3));
            assert!(reference.coord.row_abs() && reference.coord.col_abs());
        }
        other => panic!("expected tracked cell definition, got {other:?}"),
    }

    engine
        .set_cell_value("Data", 7, 4, LiteralValue::Number(66.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Data", 1, 1), Some(lit_num(66.0)));
}

#[test]
fn absolute_named_range_start_tracks_column_insert_at_its_boundary() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    let data = engine.sheet_id_mut("Data");
    for (col, value) in [(4, 40.0), (5, 50.0), (6, 60.0)] {
        engine
            .set_cell_value("Data", 2, col, lit_num(value))
            .unwrap();
    }
    engine
        .define_name(
            "TrackedRangeStart",
            NamedDefinition::Range(RangeRef::new(
                CellRef::new(data, Coord::new(1, 3, true, true)),
                CellRef::new(data, Coord::new(1, 5, true, true)),
            )),
            NameScope::Workbook,
        )
        .unwrap();
    engine
        .set_cell_formula(
            "Sheet1",
            1,
            1,
            parse("=COLUMNS(TrackedRangeStart)").unwrap(),
        )
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Sheet1", 1, 1), Some(lit_num(3.0)));

    engine.insert_columns("Data", 4, 1).unwrap();
    engine.evaluate_all().unwrap();

    assert_eq!(engine.get_cell_value("Sheet1", 1, 1), Some(lit_num(3.0)));
    let entry = engine
        .resolve_name_entry("TrackedRangeStart", data)
        .unwrap();
    match &entry.definition {
        NamedDefinition::Range(range) => {
            assert_eq!((range.start.coord.col(), range.end.coord.col()), (4, 6))
        }
        other => panic!("expected tracked range definition, got {other:?}"),
    }
}

#[test]
fn absolute_named_range_end_tracks_column_insert_inside_the_range() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    let data = engine.sheet_id_mut("Data");
    for (col, value) in [(4, 40.0), (5, 50.0), (6, 60.0)] {
        engine
            .set_cell_value("Data", 2, col, lit_num(value))
            .unwrap();
    }
    engine
        .define_name(
            "TrackedRangeEnd",
            NamedDefinition::Range(RangeRef::new(
                CellRef::new(data, Coord::new(1, 3, true, true)),
                CellRef::new(data, Coord::new(1, 5, true, true)),
            )),
            NameScope::Workbook,
        )
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=SUM(TrackedRangeEnd)").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Sheet1", 1, 1), Some(lit_num(150.0)));

    engine.insert_columns("Data", 5, 1).unwrap();
    engine.evaluate_all().unwrap();

    assert_eq!(engine.get_cell_value("Sheet1", 1, 1), Some(lit_num(150.0)));
    let entry = engine.resolve_name_entry("TrackedRangeEnd", data).unwrap();
    match &entry.definition {
        NamedDefinition::Range(range) => {
            assert_eq!((range.start.coord.col(), range.end.coord.col()), (3, 6))
        }
        other => panic!("expected tracked range definition, got {other:?}"),
    }

    engine
        .set_cell_value("Data", 2, 4, LiteralValue::Number(400.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Sheet1", 1, 1), Some(lit_num(510.0)));
}

#[test]
fn sheet_scoped_named_formula_delete_of_target_renders_ref_and_evaluates_ref() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    let data = engine.sheet_id_mut("Data");
    engine.set_cell_value("Data", 3, 2, lit_num(30.0)).unwrap();
    engine.set_cell_value("Data", 4, 2, lit_num(40.0)).unwrap();
    engine
        .define_name(
            "TrackedFormula",
            NamedDefinition::Formula {
                ast: parse("=$B$3").unwrap(),
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            },
            NameScope::Sheet(data),
        )
        .unwrap();
    engine
        .set_cell_formula("Data", 1, 1, parse("=TrackedFormula").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Data", 1, 1), Some(lit_num(30.0)));

    engine.delete_rows("Data", 3, 1).unwrap();
    engine.evaluate_all().unwrap();

    let entry = engine.resolve_name_entry("TrackedFormula", data).unwrap();
    match &entry.definition {
        NamedDefinition::Formula { ast, .. } => assert_eq!(canonical_formula(ast), "=#REF!"),
        other => panic!("expected tracked formula definition, got {other:?}"),
    }
    assert!(matches!(
        engine.get_cell_value("Data", 1, 1),
        Some(LiteralValue::Error(error)) if error.kind == ExcelErrorKind::Ref
    ));
}

#[test]
fn workbook_formula_name_reindexes_cell_dependency_after_row_insert() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    let data = engine.sheet_id_mut("Data");
    engine.set_cell_value("Data", 5, 2, lit_num(100.0)).unwrap();
    engine
        .define_name(
            "TF",
            NamedDefinition::Formula {
                ast: parse("=Data!$B$5").unwrap(),
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            },
            NameScope::Workbook,
        )
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=TF").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Sheet1", 1, 1), Some(lit_num(100.0)));

    engine.set_cell_value("Data", 5, 2, lit_num(101.0)).unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Sheet1", 1, 1), Some(lit_num(101.0)));

    engine.insert_rows("Data", 2, 2).unwrap();
    engine.evaluate_all().unwrap();
    match &engine.resolve_name_entry("TF", data).unwrap().definition {
        NamedDefinition::Formula { ast, .. } => {
            assert_eq!(canonical_formula(ast), "=Data!$B$7")
        }
        other => panic!("expected tracked formula definition, got {other:?}"),
    }
    assert_eq!(engine.get_cell_value("Data", 7, 2), Some(lit_num(101.0)));
    assert_eq!(engine.get_cell_value("Sheet1", 1, 1), Some(lit_num(101.0)));

    engine.set_cell_value("Data", 7, 2, lit_num(555.0)).unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Sheet1", 1, 1), Some(lit_num(555.0)));
}

#[test]
fn workbook_formula_name_reindexes_range_dependency_after_row_delete() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    let data = engine.sheet_id_mut("Data");
    for (row, value) in [(2, 1.0), (3, 3.0), (4, 4.0), (5, 5.0)] {
        engine
            .set_cell_value("Data", row, 2, lit_num(value))
            .unwrap();
    }
    engine
        .define_name(
            "TF",
            NamedDefinition::Formula {
                ast: parse("=SUM(Data!$B$2:$B$5)").unwrap(),
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            },
            NameScope::Workbook,
        )
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=TF").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Sheet1", 1, 1), Some(lit_num(13.0)));

    engine.set_cell_value("Data", 2, 2, lit_num(2.0)).unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Sheet1", 1, 1), Some(lit_num(14.0)));

    engine.delete_rows("Data", 3, 2).unwrap();
    engine.evaluate_all().unwrap();
    match &engine.resolve_name_entry("TF", data).unwrap().definition {
        NamedDefinition::Formula { ast, .. } => {
            assert_eq!(canonical_formula(ast), "=SUM(Data!$B$2:$B$3)")
        }
        other => panic!("expected tracked formula definition, got {other:?}"),
    }
    assert_eq!(engine.get_cell_value("Sheet1", 1, 1), Some(lit_num(7.0)));

    engine.set_cell_value("Data", 2, 2, lit_num(200.0)).unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Sheet1", 1, 1), Some(lit_num(205.0)));
}

#[test]
fn sheet_formula_name_reindexes_cell_dependency_after_column_insert() {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    let data = engine.sheet_id_mut("Data");
    engine.set_cell_value("Data", 2, 4, lit_num(40.0)).unwrap();
    engine
        .define_name(
            "TF",
            NamedDefinition::Formula {
                ast: parse("=$D$2").unwrap(),
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            },
            NameScope::Sheet(data),
        )
        .unwrap();
    engine
        .set_cell_formula("Data", 1, 1, parse("=TF").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Data", 1, 1), Some(lit_num(40.0)));

    engine.set_cell_value("Data", 2, 4, lit_num(50.0)).unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Data", 1, 1), Some(lit_num(50.0)));

    engine.insert_columns("Data", 2, 2).unwrap();
    engine.evaluate_all().unwrap();
    match &engine.resolve_name_entry("TF", data).unwrap().definition {
        NamedDefinition::Formula { ast, .. } => assert_eq!(canonical_formula(ast), "=$F$2"),
        other => panic!("expected tracked formula definition, got {other:?}"),
    }
    assert_eq!(engine.get_cell_value("Data", 1, 1), Some(lit_num(50.0)));

    engine.set_cell_value("Data", 2, 6, lit_num(66.0)).unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Data", 1, 1), Some(lit_num(66.0)));
}

fn engine_with_dangling_name_reference() -> Engine<TestWorkbook> {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    let data = engine.sheet_id_mut("Data");
    engine.set_cell_value("Data", 1, 20, lit_num(1.0)).unwrap();
    engine.set_cell_value("Data", 2, 20, lit_num(2.0)).unwrap();
    engine
        .define_name(
            "Data_",
            NamedDefinition::Range(RangeRef::new(
                CellRef::new(data, Coord::new(0, 19, true, true)),
                CellRef::new(data, Coord::new(1, 19, true, true)),
            )),
            NameScope::Workbook,
        )
        .unwrap();
    engine
        .define_name(
            "Total",
            NamedDefinition::Formula {
                ast: parse("=SUM(Data_)").unwrap(),
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            },
            NameScope::Workbook,
        )
        .unwrap();
    engine
        .set_cell_formula("Sheet1", 1, 1, parse("=Total").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    engine.delete_name("Data_", NameScope::Workbook).unwrap();
    engine
}

#[test]
fn dangling_name_reference_allows_all_structural_ops_to_shift_grid() {
    let mut outcomes = Vec::new();

    let mut engine = engine_with_dangling_name_reference();
    for (row, value) in [(1, 11.0), (2, 22.0), (3, 33.0)] {
        engine
            .set_cell_value("Data", row, 1, lit_num(value))
            .unwrap();
    }
    let result = engine.insert_rows("Data", 1, 1);
    outcomes.push(("insert_rows", result.is_ok(), format!("{result:?}")));
    if result.is_ok() {
        assert_eq!(engine.get_cell_value("Data", 1, 1), None);
        assert_eq!(engine.get_cell_value("Data", 2, 1), Some(lit_num(11.0)));
        assert_eq!(engine.get_cell_value("Data", 3, 1), Some(lit_num(22.0)));
        assert_eq!(engine.get_cell_value("Data", 4, 1), Some(lit_num(33.0)));
    }

    let mut engine = engine_with_dangling_name_reference();
    for (row, value) in [(1, 11.0), (2, 22.0), (3, 33.0)] {
        engine
            .set_cell_value("Data", row, 1, lit_num(value))
            .unwrap();
    }
    let result = engine.delete_rows("Data", 1, 1);
    outcomes.push(("delete_rows", result.is_ok(), format!("{result:?}")));
    if result.is_ok() {
        assert_eq!(engine.get_cell_value("Data", 1, 1), Some(lit_num(22.0)));
        assert_eq!(engine.get_cell_value("Data", 2, 1), Some(lit_num(33.0)));
        assert_eq!(engine.get_cell_value("Data", 3, 1), None);
    }

    let mut engine = engine_with_dangling_name_reference();
    for (col, value) in [(1, 11.0), (2, 22.0), (3, 33.0)] {
        engine
            .set_cell_value("Data", 1, col, lit_num(value))
            .unwrap();
    }
    let result = engine.insert_columns("Data", 1, 1);
    outcomes.push(("insert_columns", result.is_ok(), format!("{result:?}")));
    if result.is_ok() {
        assert_eq!(engine.get_cell_value("Data", 1, 1), None);
        assert_eq!(engine.get_cell_value("Data", 1, 2), Some(lit_num(11.0)));
        assert_eq!(engine.get_cell_value("Data", 1, 3), Some(lit_num(22.0)));
        assert_eq!(engine.get_cell_value("Data", 1, 4), Some(lit_num(33.0)));
    }

    let mut engine = engine_with_dangling_name_reference();
    for (col, value) in [(1, 11.0), (2, 22.0), (3, 33.0)] {
        engine
            .set_cell_value("Data", 1, col, lit_num(value))
            .unwrap();
    }
    let result = engine.delete_columns("Data", 1, 1);
    outcomes.push(("delete_columns", result.is_ok(), format!("{result:?}")));
    if result.is_ok() {
        assert_eq!(engine.get_cell_value("Data", 1, 1), Some(lit_num(22.0)));
        assert_eq!(engine.get_cell_value("Data", 1, 2), Some(lit_num(33.0)));
        assert_eq!(engine.get_cell_value("Data", 1, 3), None);
    }

    assert!(
        outcomes.iter().all(|(_, ok, _)| *ok),
        "structural operations failed: {outcomes:#?}"
    );
}

#[test]
fn dangling_name_reference_insert_rows_keeps_grid_and_formula_consistent() {
    let mut engine = engine_with_dangling_name_reference();
    engine.set_cell_value("Data", 1, 1, lit_num(11.0)).unwrap();
    engine.set_cell_value("Data", 2, 1, lit_num(22.0)).unwrap();
    engine
        .set_cell_formula("Data", 3, 1, parse("=A1+A2").unwrap())
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Data", 3, 1), Some(lit_num(33.0)));

    let result = engine.insert_rows("Data", 1, 1);
    assert!(result.is_ok(), "insert_rows failed: {result:?}");
    engine.evaluate_all().unwrap();

    assert_eq!(engine.get_cell_value("Data", 1, 1), None);
    assert_eq!(engine.get_cell_value("Data", 2, 1), Some(lit_num(11.0)));
    assert_eq!(engine.get_cell_value("Data", 3, 1), Some(lit_num(22.0)));
    assert_eq!(engine.get_cell_value("Data", 4, 1), Some(lit_num(33.0)));

    engine.set_cell_value("Data", 2, 1, lit_num(5.0)).unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Data", 4, 1), Some(lit_num(27.0)));
}

#[derive(Clone, Copy)]
enum DeleteTargetKind {
    Cell,
    Range,
    Formula,
}

fn assert_public_delete_of_named_target(axis_is_row: bool, kind: DeleteTargetKind) {
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    let data = engine.sheet_id_mut("Data");
    let delete_count = if matches!(kind, DeleteTargetKind::Range) {
        2
    } else {
        1
    };

    if axis_is_row {
        for (row, value) in [(3, 30.0), (4, 40.0), (5, 50.0)] {
            engine
                .set_cell_value("Data", row, 2, lit_num(value))
                .unwrap();
        }
    } else {
        for (col, value) in [(3, 30.0), (4, 40.0), (5, 50.0)] {
            engine
                .set_cell_value("Data", 2, col, lit_num(value))
                .unwrap();
        }
    }

    let definition = match (axis_is_row, kind) {
        (true, DeleteTargetKind::Cell) => {
            NamedDefinition::Cell(CellRef::new(data, Coord::new(2, 1, true, true)))
        }
        (false, DeleteTargetKind::Cell) => {
            NamedDefinition::Cell(CellRef::new(data, Coord::new(1, 2, true, true)))
        }
        (true, DeleteTargetKind::Range) => NamedDefinition::Range(RangeRef::new(
            CellRef::new(data, Coord::new(2, 1, true, true)),
            CellRef::new(data, Coord::new(3, 1, true, true)),
        )),
        (false, DeleteTargetKind::Range) => NamedDefinition::Range(RangeRef::new(
            CellRef::new(data, Coord::new(1, 2, true, true)),
            CellRef::new(data, Coord::new(1, 3, true, true)),
        )),
        (true, DeleteTargetKind::Formula) => NamedDefinition::Formula {
            ast: parse("=Data!$B$3").unwrap(),
            dependencies: Vec::new(),
            range_deps: Vec::new(),
        },
        (false, DeleteTargetKind::Formula) => NamedDefinition::Formula {
            ast: parse("=Data!$C$2").unwrap(),
            dependencies: Vec::new(),
            range_deps: Vec::new(),
        },
    };
    engine
        .define_name("DeleteTarget", definition, NameScope::Workbook)
        .unwrap();
    let named_reader = if matches!(kind, DeleteTargetKind::Range) {
        "=SUM(DeleteTarget)"
    } else {
        "=DeleteTarget"
    };
    engine
        .set_cell_formula("Sheet1", 1, 1, parse(named_reader).unwrap())
        .unwrap();
    engine
        .set_cell_formula(
            "Sheet1",
            2,
            1,
            parse(if axis_is_row { "=Data!B5" } else { "=Data!E2" }).unwrap(),
        )
        .unwrap();
    engine.evaluate_all().unwrap();

    if axis_is_row {
        engine.delete_rows("Data", 3, delete_count).unwrap();
    } else {
        engine.delete_columns("Data", 3, delete_count).unwrap();
    }
    engine.evaluate_all().unwrap();

    match &engine
        .resolve_name_entry("DeleteTarget", data)
        .unwrap()
        .definition
    {
        NamedDefinition::Formula { ast, .. } => assert_eq!(canonical_formula(ast), "=#REF!"),
        other => panic!("expected invalidated formula definition, got {other:?}"),
    }
    assert!(matches!(
        engine.get_cell_value("Sheet1", 1, 1),
        Some(LiteralValue::Error(error)) if error.kind == ExcelErrorKind::Ref
    ));
    assert_eq!(engine.get_cell_value("Sheet1", 2, 1), Some(lit_num(50.0)));

    let shifted_target = 5 - delete_count;
    if axis_is_row {
        engine
            .set_cell_value("Data", shifted_target, 2, lit_num(777.0))
            .unwrap();
    } else {
        engine
            .set_cell_value("Data", 2, shifted_target, lit_num(777.0))
            .unwrap();
    }
    engine.evaluate_all().unwrap();
    assert_eq!(
        engine.get_cell_value("Sheet1", 2, 1),
        Some(lit_num(777.0)),
        "the shifted formula must remain bound to its textual target"
    );
}

#[test]
fn public_delete_rows_of_named_cell_target_invalidates_to_ref_atomically() {
    assert_public_delete_of_named_target(true, DeleteTargetKind::Cell);
}

#[test]
fn public_delete_columns_of_named_cell_target_invalidates_to_ref_atomically() {
    assert_public_delete_of_named_target(false, DeleteTargetKind::Cell);
}

#[test]
fn public_delete_rows_of_named_range_target_invalidates_to_ref_atomically() {
    assert_public_delete_of_named_target(true, DeleteTargetKind::Range);
}

#[test]
fn public_delete_columns_of_named_range_target_invalidates_to_ref_atomically() {
    assert_public_delete_of_named_target(false, DeleteTargetKind::Range);
}

#[test]
fn public_delete_rows_of_named_formula_target_invalidates_to_ref_atomically() {
    assert_public_delete_of_named_target(true, DeleteTargetKind::Formula);
}

#[test]
fn public_delete_columns_of_named_formula_target_invalidates_to_ref_atomically() {
    assert_public_delete_of_named_target(false, DeleteTargetKind::Formula);
}

#[test]
fn sheet_qualified_name_reaches_another_sheets_scoped_name() {
    // Excel writes a sheet-scoped name used from another sheet as
    // `Sheet2!Total`; it was #NAME? because the qualified text was looked up
    // as one name.
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    engine.add_sheet("Sheet1").unwrap();
    engine.add_sheet("My Sheet").unwrap();
    engine
        .set_cell_value("My Sheet", 1, 1, LiteralValue::Number(42.0))
        .unwrap();
    let my_sheet = engine.sheet_id("My Sheet").unwrap();
    let total = range_on(&mut engine, "My Sheet", (1, 1, 1, 1));
    engine
        .define_name(
            "Total",
            NamedDefinition::Range(total),
            NameScope::Sheet(my_sheet),
        )
        .unwrap();
    set_formulas(
        &mut engine,
        "Sheet1",
        1,
        &[
            "='My Sheet'!Total*2",
            "=Total",
            "=IFERROR('My Sheet'!Total,0)",
        ],
    );
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Sheet1", 1, 1), Some(lit_num(84.0)));
    // Unqualified, the name is not visible from Sheet1.
    assert!(matches!(
        engine.get_cell_value("Sheet1", 2, 1),
        Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Name
    ));
    assert_eq!(engine.get_cell_value("Sheet1", 3, 1), Some(lit_num(42.0)));

    // An edit to the named cell reaches the qualified reference.
    engine
        .set_cell_value("My Sheet", 1, 1, LiteralValue::Number(5.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Sheet1", 1, 1), Some(lit_num(10.0)));
}
#[test]
fn defined_names_bound_a_range_with_the_range_operator() {
    // `First:Last` is the range between the cells two names refer to, as in
    // Excel; it was #N/IMPL. A name may meet a plain cell as well.
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    engine.add_sheet("Sheet1").unwrap();
    engine
        .set_cell_value("Sheet1", 1, 1, LiteralValue::Text("x".into()))
        .unwrap();
    engine
        .set_cell_value("Sheet1", 3, 1, LiteralValue::Number(5.0))
        .unwrap();
    let sheet1 = engine.sheet_id("Sheet1").unwrap();
    for (name, row) in [("First", 1), ("Last", 3)] {
        engine
            .define_name(
                name,
                NamedDefinition::Cell(CellRef::new(sheet1, Coord::from_excel(row, 1, true, true))),
                NameScope::Workbook,
            )
            .unwrap();
    }
    set_formulas(
        &mut engine,
        "Sheet1",
        4,
        &[
            "=COUNTBLANK(First:Last)",
            "=ROWS(First:Last)",
            "=SUM(First:A3)",
            "=COUNTA(A1:Last)",
        ],
    );
    engine.evaluate_all().unwrap();
    assert_column(
        &engine,
        "Sheet1",
        4,
        &[lit_num(1.0), lit_num(3.0), lit_num(5.0), lit_num(2.0)],
    );
}

fn formula_text(engine: &Engine<TestWorkbook>, sheet: &str, row: u32, col: u32) -> String {
    let (ast, _) = engine.get_cell(sheet, row, col).unwrap();
    canonical_formula(&ast.unwrap())
}

/// Defines `Rate` scoped to `sheet` over that sheet's A1, holding `value`.
fn define_sheet_rate(engine: &mut Engine<TestWorkbook>, sheet: &str, value: f64) {
    engine
        .set_cell_value(sheet, 1, 1, LiteralValue::Number(value))
        .unwrap();
    let sheet_id = engine.sheet_id(sheet).unwrap();
    let rate = range_on(engine, sheet, (1, 1, 1, 1));
    engine
        .define_name(
            "Rate",
            NamedDefinition::Range(rate),
            NameScope::Sheet(sheet_id),
        )
        .unwrap();
}

#[test]
fn sheet_rename_respells_sheet_qualified_names() {
    // A rename re-spelled `Sheet2!A1` but left `Sheet2!Rate` naming the old
    // sheet, so the formula turned #NAME?.
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    engine.add_sheet("Sheet1").unwrap();
    engine.add_sheet("Sheet2").unwrap();
    define_sheet_rate(&mut engine, "Sheet2", 3.0);
    set_formulas(
        &mut engine,
        "Sheet1",
        1,
        &["=Sheet2!Rate*2", "='sheet2'!Rate+Sheet2!A1"],
    );
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Sheet1", 1, 1), Some(lit_num(6.0)));

    let sheet2 = engine.sheet_id("Sheet2").unwrap();
    engine.rename_sheet(sheet2, "SHEET2").unwrap();
    assert_eq!(formula_text(&engine, "Sheet1", 1, 1), "=SHEET2!Rate * 2");
    engine.rename_sheet(sheet2, "Q1 Rates").unwrap();
    assert_eq!(
        formula_text(&engine, "Sheet1", 1, 1),
        "='Q1 Rates'!Rate * 2"
    );
    assert_eq!(
        formula_text(&engine, "Sheet1", 2, 1),
        "='Q1 Rates'!Rate + 'Q1 Rates'!A1"
    );
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Sheet1", 1, 1), Some(lit_num(6.0)));
    assert_eq!(engine.get_cell_value("Sheet1", 2, 1), Some(lit_num(6.0)));

    // The re-spelled reference still tracks edits to the named cell.
    engine
        .set_cell_value("Q1 Rates", 1, 1, LiteralValue::Number(5.0))
        .unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Sheet1", 1, 1), Some(lit_num(10.0)));
    assert_eq!(engine.get_cell_value("Sheet1", 2, 1), Some(lit_num(10.0)));
}

#[test]
fn duplicate_sheet_retargets_names_qualified_by_the_source() {
    // The copy of `Src!Rate` reads the copy's own `Rate`, as the copy's
    // `Src!A1` already reads the copy's A1; names qualified by other sheets
    // and bare names are kept.
    let mut engine = Engine::new(TestWorkbook::new(), canonical_cfg());
    engine.add_sheet("Src").unwrap();
    engine.add_sheet("Other").unwrap();
    define_sheet_rate(&mut engine, "Src", 2.0);
    define_sheet_rate(&mut engine, "Other", 100.0);
    set_formulas(
        &mut engine,
        "Src",
        2,
        &["=Src!Rate*10", "=Other!Rate+Rate", "=Src!A1"],
    );
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Src", 1, 2), Some(lit_num(20.0)));

    engine.duplicate_sheet("Src", "Src (2)").unwrap();
    engine
        .set_cell_value("Src (2)", 1, 1, LiteralValue::Number(7.0))
        .unwrap();
    assert_eq!(
        formula_text(&engine, "Src (2)", 1, 2),
        "='Src (2)'!Rate * 10"
    );
    assert_eq!(formula_text(&engine, "Src (2)", 2, 2), "=Other!Rate + Rate");
    engine.evaluate_all().unwrap();
    assert_eq!(engine.get_cell_value("Src (2)", 1, 2), Some(lit_num(70.0)));
    assert_eq!(engine.get_cell_value("Src (2)", 2, 2), Some(lit_num(107.0)));
    assert_eq!(engine.get_cell_value("Src (2)", 3, 2), Some(lit_num(7.0)));
    // The source keeps reading its own name.
    assert_eq!(engine.get_cell_value("Src", 1, 2), Some(lit_num(20.0)));
}
