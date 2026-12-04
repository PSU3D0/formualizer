//! Spills that overlap their own precedents — directly, indirectly, dynamically,
//! or through size oscillation — must resolve locally as `#CIRC!` (spec §7.9)
//! rather than exhausting the dynamic-dependency replan loop for the whole
//! workbook.

use crate::engine::{
    CancelToken, ChangeEvent, ChangeLog, CycleConfig, CycleDetection, CyclePolicy, EvalConfig,
    EvaluationStop, StepPhase,
    eval::Engine,
    named_range::{NameScope, NamedDefinition},
};
use crate::reference::{CellRef, Coord, RangeRef};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;
use std::time::Duration;

fn set_formula(engine: &mut Engine<TestWorkbook>, sheet: &str, row: u32, col: u32, f: &str) {
    engine
        .set_cell_formula(sheet, row, col, parse(f).unwrap())
        .unwrap();
}

fn is_error(
    engine: &Engine<TestWorkbook>,
    sheet: &str,
    row: u32,
    col: u32,
    kind: ExcelErrorKind,
) -> bool {
    matches!(
        engine.get_cell_value(sheet, row, col),
        Some(LiteralValue::Error(ref e)) if e.kind == kind
    )
}

fn is_empty(engine: &Engine<TestWorkbook>, sheet: &str, row: u32, col: u32) -> bool {
    matches!(
        engine.get_cell_value(sheet, row, col),
        None | Some(LiteralValue::Empty)
    )
}

fn num(engine: &Engine<TestWorkbook>, sheet: &str, row: u32, col: u32) -> f64 {
    match engine.get_cell_value(sheet, row, col) {
        Some(LiteralValue::Number(v)) => v,
        Some(LiteralValue::Int(v)) => v as f64,
        other => panic!("expected number at {sheet}!R{row}C{col}, got {other:?}"),
    }
}

#[test]
fn direct_self_precedent_spills_return_circ_without_replan_or_blast_radius() {
    let cases = [
        ("TAKE", 1, 1, "=TAKE(B1:D3,1)"),
        ("TOROW", 1, 1, "=TOROW(B1:D3)"),
        ("CHOOSEROWS", 1, 1, "=CHOOSEROWS(B1:D3,1)"),
        ("TRANSPOSE", 2, 1, "=TRANSPOSE(B2:B4)"),
        (
            "phantom IF branch (Option A / §7.9)",
            1,
            1,
            "=IF(TRUE,SEQUENCE(1,3),B1:D3)",
        ),
    ];

    for parallel in [false, true] {
        for (label, row, col, formula) in cases {
            let mut engine = Engine::new(
                TestWorkbook::new(),
                EvalConfig {
                    enable_parallel: parallel,
                    enable_virtual_dep_telemetry: true,
                    ..Default::default()
                },
            );
            engine.add_sheet("Other").unwrap();
            set_formula(&mut engine, "Sheet1", row, col, formula);
            set_formula(&mut engine, "Sheet1", 10, 1, "=7*6");
            set_formula(&mut engine, "Other", 1, 1, "=100+23");

            let res = engine.evaluate_all().unwrap();
            assert!(
                is_error(&engine, "Sheet1", row, col, ExcelErrorKind::Circ),
                "{label} (parallel={parallel}): expected #CIRC!, got {:?}",
                engine.get_cell_value("Sheet1", row, col)
            );
            assert!(
                is_empty(&engine, "Sheet1", row, col + 1),
                "{label}: adjacent precedent cell must stay empty"
            );
            assert!(
                is_empty(&engine, "Sheet1", row, col + 2),
                "{label}: second precedent cell must stay empty"
            );
            assert_eq!(res.cycle_errors, 1, "{label}: cycle_errors");
            assert_eq!(
                engine.last_virtual_dep_telemetry().replan_iterations,
                0,
                "{label}: direct self-overlap must resolve on Pass 1 with 0 replans"
            );
            assert_eq!(
                num(&engine, "Sheet1", 10, 1),
                42.0,
                "{label}: sibling formula"
            );
            assert_eq!(num(&engine, "Other", 1, 1), 123.0, "{label}: other sheet");
        }
    }
}

#[test]
fn direct_self_precedent_spill_via_named_range_returns_circ() {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    let sheet_id = engine.graph.sheet_id("Sheet1").unwrap();
    let range = RangeRef::new(
        CellRef::new(sheet_id, Coord::new(0, 1, true, true)),
        CellRef::new(sheet_id, Coord::new(2, 3, true, true)),
    );
    engine
        .define_name(
            "MyRange",
            NamedDefinition::Range(range),
            NameScope::Workbook,
        )
        .unwrap();
    set_formula(&mut engine, "Sheet1", 1, 1, "=TAKE(MyRange,1)");
    set_formula(&mut engine, "Sheet1", 5, 1, "=1+2");

    let res = engine.evaluate_all().unwrap();
    assert!(is_error(&engine, "Sheet1", 1, 1, ExcelErrorKind::Circ));
    assert!(is_empty(&engine, "Sheet1", 1, 2));
    assert_eq!(res.cycle_errors, 1);
    assert_eq!(num(&engine, "Sheet1", 5, 1), 3.0);
}

#[test]
fn occupied_blocker_wins_spill_before_direct_self_overlap_then_transitions_to_circ() {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Number(10.0))
        .unwrap();
    set_formula(&mut engine, "Sheet1", 1, 1, "=TAKE(B1:D3,1)");

    engine.evaluate_all().unwrap();
    assert!(
        is_error(&engine, "Sheet1", 1, 1, ExcelErrorKind::Spill),
        "occupied B1 must produce #SPILL! first, got {:?}",
        engine.get_cell_value("Sheet1", 1, 1)
    );
    assert_eq!(num(&engine, "Sheet1", 1, 2), 10.0);

    // Clearing the blocker removes the `#SPILL!` obstruction; the self-overlap
    // now resolves as `#CIRC!` without failing the request.
    engine
        .set_cell_value("Sheet1", 1, 2, LiteralValue::Empty)
        .unwrap();
    engine.evaluate_all().unwrap();
    assert!(
        is_error(&engine, "Sheet1", 1, 1, ExcelErrorKind::Circ),
        "after clearing blocker, expected #CIRC!, got {:?}",
        engine.get_cell_value("Sheet1", 1, 1)
    );
    assert!(is_empty(&engine, "Sheet1", 1, 2));
}

#[test]
fn direct_self_overlap_tears_down_previous_spill_cleanly() {
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    set_formula(&mut engine, "Sheet1", 1, 1, "=SEQUENCE(1,2)");
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 1, 1), 1.0);
    assert_eq!(num(&engine, "Sheet1", 1, 2), 2.0);

    // Replace A1 with a self-overlapping spill: old spill child B1 must clear.
    set_formula(&mut engine, "Sheet1", 1, 1, "=TAKE(B1:D3,1)");
    engine.evaluate_all().unwrap();
    assert!(is_error(&engine, "Sheet1", 1, 1, ExcelErrorKind::Circ));
    assert!(
        is_empty(&engine, "Sheet1", 1, 2),
        "old spill child B1 must be torn down, got {:?}",
        engine.get_cell_value("Sheet1", 1, 2)
    );
}

#[test]
fn direct_self_overlap_emits_no_spurious_spill_delta_or_changelog_churn() {
    // Delta check: only A1 changed, never B1 or C1.
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    set_formula(&mut engine, "Sheet1", 1, 1, "=TAKE(B1:D3,1)");
    let (_res, delta) = engine.evaluate_all_with_delta().unwrap();
    assert!(is_error(&engine, "Sheet1", 1, 1, ExcelErrorKind::Circ));
    assert_eq!(
        delta.changed_cells.len(),
        1,
        "only A1 should be in delta, got {:?}",
        delta.changed_cells
    );
    assert_eq!(delta.changed_cells[0].row0(), 0);
    assert_eq!(delta.changed_cells[0].col0(), 0);

    // ChangeLog check: no transient SpillCommitted event should be logged.
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    set_formula(&mut engine, "Sheet1", 1, 1, "=TAKE(B1:D3,1)");
    let mut log = ChangeLog::new();
    engine.evaluate_all_logged(&mut log).unwrap();
    assert!(is_error(&engine, "Sheet1", 1, 1, ExcelErrorKind::Circ));
    assert!(
        !log.events()
            .iter()
            .any(|e| matches!(e, ChangeEvent::SpillCommitted { .. })),
        "direct self-overlap must not log a transient SpillCommitted: {:?}",
        log.events()
    );
}

#[test]
fn indirect_spill_cycle_converges_across_all_entry_points_and_downstream_readers() {
    for parallel in [false, true] {
        // 1. evaluate_all + downstream reader D1 = B2 + 10 + unrelated Z1
        let mut engine = Engine::new(
            TestWorkbook::new(),
            EvalConfig {
                enable_parallel: parallel,
                ..Default::default()
            },
        );
        set_formula(&mut engine, "Sheet1", 1, 3, "=B2+1");
        set_formula(&mut engine, "Sheet1", 1, 2, "=SEQUENCE(2)+C1");
        set_formula(&mut engine, "Sheet1", 1, 4, "=B2+10");
        set_formula(&mut engine, "Sheet1", 1, 26, "=40+2");

        let res = engine.evaluate_all().unwrap();
        assert!(res.cycle_errors >= 1);
        assert!(is_error(&engine, "Sheet1", 1, 2, ExcelErrorKind::Circ));
        assert!(is_empty(&engine, "Sheet1", 2, 2));
        assert_eq!(num(&engine, "Sheet1", 1, 3), 1.0);
        assert_eq!(num(&engine, "Sheet1", 1, 4), 10.0);
        assert_eq!(num(&engine, "Sheet1", 1, 26), 42.0);

        // 2. Targeted evaluate_cells
        let mut engine = Engine::new(
            TestWorkbook::new(),
            EvalConfig {
                enable_parallel: parallel,
                ..Default::default()
            },
        );
        set_formula(&mut engine, "Sheet1", 1, 3, "=B2+1");
        set_formula(&mut engine, "Sheet1", 1, 2, "=SEQUENCE(2)+C1");
        set_formula(&mut engine, "Sheet1", 1, 4, "=B2+10");
        let out = engine
            .evaluate_cells(&[("Sheet1", 1, 2), ("Sheet1", 1, 3), ("Sheet1", 1, 4)])
            .unwrap();
        assert!(matches!(
            out[0],
            Some(LiteralValue::Error(ref e)) if e.kind == ExcelErrorKind::Circ
        ));
        assert_eq!(out[1], Some(LiteralValue::Number(1.0)));
        assert_eq!(out[2], Some(LiteralValue::Number(10.0)));
        assert!(is_empty(&engine, "Sheet1", 2, 2));

        // 3. Resumable recalc job
        let mut engine = Engine::new(
            TestWorkbook::new(),
            EvalConfig {
                enable_parallel: parallel,
                ..Default::default()
            },
        );
        set_formula(&mut engine, "Sheet1", 1, 3, "=B2+1");
        set_formula(&mut engine, "Sheet1", 1, 2, "=SEQUENCE(2)+C1");
        set_formula(&mut engine, "Sheet1", 1, 4, "=B2+10");
        engine.begin_recalc(Default::default()).unwrap();
        let mut finished = false;
        for _ in 0..32 {
            let step = engine
                .step_recalc(EvaluationStop::after(Duration::ZERO))
                .unwrap();
            if step.phase == StepPhase::Finished {
                finished = true;
                break;
            }
        }
        assert!(
            finished,
            "resumable job must converge (parallel={parallel})"
        );
        assert!(is_error(&engine, "Sheet1", 1, 2, ExcelErrorKind::Circ));
        assert!(is_empty(&engine, "Sheet1", 2, 2));
        assert_eq!(num(&engine, "Sheet1", 1, 3), 1.0);
        assert_eq!(num(&engine, "Sheet1", 1, 4), 10.0);
    }
}

#[test]
fn dynamic_direct_and_indirect_spill_cycles_return_circ() {
    // Direct dynamic self-overlap: A1 = TAKE(INDIRECT("B1:D3"), 1)
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    set_formula(&mut engine, "Sheet1", 1, 1, "=TAKE(INDIRECT(\"B1:D3\"),1)");
    set_formula(&mut engine, "Sheet1", 5, 1, "=9+1");
    let res = engine.evaluate_all().unwrap();
    assert!(is_error(&engine, "Sheet1", 1, 1, ExcelErrorKind::Circ));
    assert!(is_empty(&engine, "Sheet1", 1, 2));
    assert_eq!(res.cycle_errors, 1);
    assert_eq!(num(&engine, "Sheet1", 5, 1), 10.0);

    // Indirect dynamic cycle: C1 = INDIRECT("B2") + 1, B1 = SEQUENCE(2) + C1
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    set_formula(&mut engine, "Sheet1", 1, 3, "=INDIRECT(\"B2\")+1");
    set_formula(&mut engine, "Sheet1", 1, 2, "=SEQUENCE(2)+C1");
    set_formula(&mut engine, "Sheet1", 5, 1, "=9+1");
    let res = engine.evaluate_all().unwrap();
    assert!(res.cycle_errors >= 1);
    assert!(is_error(&engine, "Sheet1", 1, 2, ExcelErrorKind::Circ));
    assert!(is_empty(&engine, "Sheet1", 2, 2));
    assert_eq!(num(&engine, "Sheet1", 1, 3), 1.0);
    assert_eq!(num(&engine, "Sheet1", 5, 1), 10.0);
}

#[test]
fn size_oscillating_spills_terminate_as_circ() {
    // 1-cell oscillating spill: A1 = SEQUENCE(1, IF(B1="", 3, 1))
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    set_formula(&mut engine, "Sheet1", 1, 1, "=SEQUENCE(1,IF(B1=\"\",3,1))");
    engine.evaluate_all().unwrap();
    assert!(is_error(&engine, "Sheet1", 1, 1, ExcelErrorKind::Circ));
    assert!(is_empty(&engine, "Sheet1", 1, 2));
    assert!(is_empty(&engine, "Sheet1", 1, 3));

    // 2-cell oscillating spill: A1 = SEQUENCE(1, Z1), Z1 = IF(B1="", 3, 1)
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    set_formula(&mut engine, "Sheet1", 1, 26, "=IF(B1=\"\",3,1)");
    set_formula(&mut engine, "Sheet1", 1, 1, "=SEQUENCE(1,Z1)");
    engine.evaluate_all().unwrap();
    assert!(is_error(&engine, "Sheet1", 1, 1, ExcelErrorKind::Circ));
    assert!(is_empty(&engine, "Sheet1", 1, 2));
    assert!(is_empty(&engine, "Sheet1", 1, 3));
    assert_eq!(num(&engine, "Sheet1", 1, 26), 3.0);
}

#[test]
fn static_detection_and_iterate_policy_both_honor_section_7_9_and_recover_after_edit() {
    let configs = [
        CycleConfig {
            detection: CycleDetection::Static,
            policy: CyclePolicy::Error,
        },
        CycleConfig::iterate_excel_defaults(),
    ];

    for cycle_cfg in configs {
        let mut engine = Engine::new(
            TestWorkbook::new(),
            EvalConfig {
                cycle: cycle_cfg,
                ..Default::default()
            },
        );
        set_formula(&mut engine, "Sheet1", 1, 3, "=B2+1");
        set_formula(&mut engine, "Sheet1", 1, 2, "=SEQUENCE(2)+C1");
        engine.evaluate_all_cancellable(CancelToken::new()).unwrap();
        assert!(
            is_error(&engine, "Sheet1", 1, 2, ExcelErrorKind::Circ),
            "{cycle_cfg:?}: B1 must be #CIRC!"
        );
        assert!(is_empty(&engine, "Sheet1", 2, 2));

        // Breaking the cycle lets B1 spill cleanly again.
        engine
            .set_cell_value("Sheet1", 1, 3, LiteralValue::Number(5.0))
            .unwrap();
        engine.evaluate_all().unwrap();
        assert_eq!(num(&engine, "Sheet1", 1, 2), 6.0);
        assert_eq!(num(&engine, "Sheet1", 2, 2), 7.0);
    }
}
