//! Freshness of dynamic reads (Program 1 M1c, design §8.2/§8.5).
//!
//! Value-level versions of the §8.5 named cases. They run on the legacy
//! graph (the oracle) and under `unified_authority`: whatever the plan and
//! its hints order first, a dynamic reader of a dirty cell must never leave
//! a stale value behind, and cycles first discovered through a dynamic read
//! must be reported as cycles.
//!
//! A first-request dynamic self read is included: its numeric probe result
//! must not be committed before the existing cycle policy has run.

use crate::engine::{Engine, EvalConfig, EvaluationTarget};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue};
use formualizer_parse::parser::parse;

fn engine() -> Engine<TestWorkbook> {
    Engine::new(TestWorkbook::new(), EvalConfig::default())
}

fn num(engine: &Engine<TestWorkbook>, row: u32, col: u32) -> Option<f64> {
    match engine.get_cell_value("Sheet1", row, col) {
        Some(LiteralValue::Number(n)) => Some(n),
        Some(LiteralValue::Int(n)) => Some(n as f64),
        _ => None,
    }
}

fn set(engine: &mut Engine<TestWorkbook>, row: u32, col: u32, v: f64) {
    engine
        .set_cell_value("Sheet1", row, col, LiteralValue::Number(v))
        .unwrap();
}

fn formula(engine: &mut Engine<TestWorkbook>, row: u32, col: u32, f: &str) {
    engine
        .set_cell_formula("Sheet1", row, col, parse(f).unwrap())
        .unwrap();
}

/// A1 address of a 1-based `(row, col)`.
fn a1(row: u32, col: u32) -> String {
    format!("{}{row}", crate::reference::Coord::col_to_letters(col - 1))
}

fn is_circ(engine: &Engine<TestWorkbook>, row: u32, col: u32) -> bool {
    matches!(
        engine.get_cell_value("Sheet1", row, col),
        Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Circ
    )
}

/// §8.5(1): first evaluation, INDIRECT to a dirty formula ordered later.
#[test]
fn indirect_to_dirty_formula_first_evaluation() {
    let mut e = engine();
    set(&mut e, 1, 1, 3.0);
    formula(&mut e, 1, 2, "=INDIRECT(\"C1\")*2");
    formula(&mut e, 1, 3, "=A1+1");
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 1, 2), Some(8.0));
    set(&mut e, 1, 1, 10.0);
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 1, 3), Some(11.0));
    assert_eq!(num(&e, 1, 2), Some(22.0));
}

/// §8.5(2): the INDIRECT target changes between recalcs.
#[test]
fn indirect_target_changes_between_recalcs() {
    let mut e = engine();
    set(&mut e, 1, 1, 1.0);
    formula(&mut e, 2, 1, "=A1*10");
    formula(&mut e, 3, 1, "=A1*100");
    e.engine_set_text("D1", "A2");
    formula(&mut e, 1, 2, "=INDIRECT(D1)+1");
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 1, 2), Some(11.0));
    e.engine_set_text("D1", "A3");
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 1, 2), Some(101.0));
    set(&mut e, 1, 1, 2.0);
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 1, 2), Some(201.0));
}

/// §8.5(11a): X dynamically reads dirty Y outside the static closure; static
/// Z reads X. Z must end fresh.
#[test]
fn dynamic_to_static_chain_no_stale_clean() {
    let mut e = engine();
    set(&mut e, 1, 1, 1.0);
    formula(&mut e, 5, 1, "=A1+100"); // Y
    formula(&mut e, 1, 2, "=OFFSET(A1,4,0)*2"); // X reads Y dynamically
    formula(&mut e, 1, 3, "=B1+1"); // Z
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 1, 3), Some(203.0));
    set(&mut e, 1, 1, 5.0);
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 5, 1), Some(105.0));
    assert_eq!(num(&e, 1, 2), Some(210.0));
    assert_eq!(num(&e, 1, 3), Some(211.0));
}

#[test]
fn first_discovered_dynamic_self_cycle_is_not_published() {
    use crate::engine::{CycleConfig, CycleDetection, CyclePolicy};
    for detection in [CycleDetection::Static, CycleDetection::Runtime] {
        for targeted in [false, true] {
            let mut e = Engine::new(
                TestWorkbook::new(),
                EvalConfig::default().with_cycle(CycleConfig {
                    detection,
                    policy: CyclePolicy::Error,
                }),
            );
            formula(&mut e, 1, 1, "=INDIRECT(\"A1\")+1");
            if targeted {
                e.evaluate_targets(&[EvaluationTarget::Cell {
                    sheet: "Sheet1".into(),
                    row: 1,
                    col: 1,
                }])
                .unwrap();
            } else {
                e.evaluate_all().unwrap();
            }
            assert!(
                is_circ(&e, 1, 1),
                "first request: {detection:?}, targeted={targeted}"
            );
            e.evaluate_all().unwrap();
            assert!(is_circ(&e, 1, 1));
        }
    }
}

#[test]
fn inactive_dynamic_self_read_is_not_a_cycle() {
    let mut e = engine();
    formula(&mut e, 1, 1, "=IF(TRUE,7,INDIRECT(\"A1\"))");
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 1, 1), Some(7.0));
}

#[test]
fn edit_creating_dynamic_self_cycle_is_detected_in_same_request() {
    let mut e = engine();
    set(&mut e, 2, 1, 4.0);
    e.set_cell_value("Sheet1", 1, 2, LiteralValue::Text("A2".into()))
        .unwrap();
    formula(&mut e, 1, 1, "=INDIRECT(B1)+1");
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 1, 1), Some(5.0));
    e.set_cell_value("Sheet1", 1, 2, LiteralValue::Text("A1".into()))
        .unwrap();
    e.evaluate_all().unwrap();
    assert!(is_circ(&e, 1, 1));
}

/// §8.5(11c): a two-cycle first discovered through a dynamic read, with no
/// external dirty read.
#[test]
fn first_discovered_dynamic_two_cycle_is_a_cycle() {
    let mut e = engine();
    formula(&mut e, 1, 1, "=INDIRECT(\"B1\")+1");
    formula(&mut e, 1, 2, "=A1+1");
    e.evaluate_all().unwrap();
    assert!(is_circ(&e, 1, 1) && is_circ(&e, 1, 2));
}

/// §8.5(6): a targeted evaluation whose dynamic precedent lies outside the
/// initial static closure.
#[test]
fn demand_late_precedent_outside_closure() {
    let mut e = engine();
    set(&mut e, 1, 1, 2.0);
    formula(&mut e, 7, 1, "=A1*3");
    formula(&mut e, 1, 2, "=INDIRECT(\"A7\")+1");
    e.evaluate_all().unwrap();
    set(&mut e, 1, 1, 4.0);
    e.evaluate_targets(&[EvaluationTarget::Cell {
        sheet: "Sheet1".into(),
        row: 1,
        col: 2,
    }])
    .unwrap();
    assert_eq!(num(&e, 7, 1), Some(12.0));
    assert_eq!(num(&e, 1, 2), Some(13.0));
}

trait SetText {
    fn engine_set_text(&mut self, a1: &str, text: &str);
}

impl SetText for Engine<TestWorkbook> {
    fn engine_set_text(&mut self, a1: &str, text: &str) {
        let col = u32::from(a1.as_bytes()[0] - b'A') + 1;
        let row: u32 = a1[1..].parse().unwrap();
        self.set_cell_value("Sheet1", row, col, LiteralValue::Text(text.into()))
            .unwrap();
    }
}

/// Expected Δ, legacy wrong: an open column read over a spill that commits
/// earlier in the same pass. Legacy's range virtual deps resolve the column's
/// used extent at plan time, which fills the per-snapshot used-bounds cache
/// before the spill exists; the reader then sees only the anchor row (legacy
/// gives SUM 1 / COUNT 1, and keeps it on later recalcs). The authority
/// orders the anchor by its static range edge and probes nothing at plan
/// time, so the reader sees the committed spill (Excel: 6 / 3).
#[test]
fn open_column_reader_sees_spill_committed_earlier_in_pass() {
    let mut engine = engine();
    formula(&mut engine, 10, 3, "=SEQUENCE(3)");
    formula(&mut engine, 1, 1, "=SUM(C:C)");
    formula(&mut engine, 2, 1, "=COUNT(C:C)");
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, 1, 1), Some(6.0));
    assert_eq!(num(&engine, 2, 1), Some(3.0));
    set(&mut engine, 1, 5, 1.0);
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, 1, 1), Some(6.0));
}

/// Expected Δ, legacy wrong (design §8.2 case 1, FR3/FR4): the pre-probe
/// cannot see the new target. X = INDIRECT(D1) where D1's address moves to
/// A4 at the end of a dirty chain, so X runs before A4 in the first pass.
/// Legacy publishes the stale X, lets its static readers Z and W clear with
/// it, then re-dirties only X: Z = 5 and W = 10 stay wrong. The recorder
/// sees X read dirty A4, drops X's result, stops the pass after X's layer
/// and replans with the hint A4 → X.
#[test]
fn fr_dynamic_reader_of_moved_dirty_target_never_publishes_stale() {
    for (targeted, parallel) in [(false, false), (true, false), (false, true), (true, true)] {
        // Parallel: X shares its layer with S = LEN(D1)*10; the group is one
        // commit unit, so S is dropped with the stale X and re-runs.
        let mut e = if parallel {
            Engine::new(
                TestWorkbook::new(),
                EvalConfig {
                    enable_parallel: true,
                    max_threads: Some(4),
                    ..EvalConfig::default()
                },
            )
        } else {
            engine()
        };
        formula(&mut e, 1, 6, "=LEN(D1)*10"); // S
        set(&mut e, 1, 1, 1.0);
        // Distinct formulas keep the chain in separate schedule layers.
        // A single affine family may finish before X reaches its new target.
        formula(&mut e, 2, 1, "=SUM(A1,1)");
        formula(&mut e, 3, 1, "=A2+1");
        formula(&mut e, 4, 1, "=1+A3");
        formula(&mut e, 1, 4, "=IF(A1>1,\"A4\",\"A1\")");
        formula(&mut e, 1, 2, "=INDIRECT(D1)"); // X
        formula(&mut e, 1, 3, "=B1+1"); // Z
        formula(&mut e, 1, 5, "=C1*2"); // W
        e.evaluate_all().unwrap();
        assert_eq!(
            (num(&e, 1, 2), num(&e, 1, 3), num(&e, 1, 5)),
            (Some(1.0), Some(2.0), Some(4.0))
        );
        set(&mut e, 1, 1, 5.0);
        if targeted {
            e.evaluate_targets(&[EvaluationTarget::Cell {
                sheet: "Sheet1".into(),
                row: 1,
                col: 5,
            }])
            .unwrap();
        } else {
            e.evaluate_all().unwrap();
        }
        assert_eq!(num(&e, 4, 1), Some(8.0), "targeted={targeted}");
        assert_eq!(num(&e, 1, 2), Some(8.0), "targeted={targeted}");
        assert_eq!(num(&e, 1, 3), Some(9.0), "targeted={targeted}");
        assert_eq!(num(&e, 1, 5), Some(18.0), "targeted={targeted}");
        if !targeted {
            assert_eq!(num(&e, 1, 6), Some(20.0), "parallel={parallel}");
        }
        let (stale, stops) = e.freshness_counters_for_test();
        assert!(stale >= 1 && stops >= 1, "stale={stale} stops={stops}");
    }
}

/// Expected Δ, legacy wrong (design §8.2 FR5 / DirtyExtents): a static
/// reader of a spill child. C5 = B5*2 has an edge to B5 only; the anchor B1
/// sits deeper in a dirty chain, so nothing orders it first. Legacy
/// evaluates C5 before the spill commits and its end-of-pass clear erases
/// the re-dirty from the spill write: C5 = 0 while B5 shows 5, on the first
/// spill and on every later recalc. Under the authority the spill commit's
/// re-dirty survives (commit-time clearing) and the loop replans; once the
/// extent is known it is ordered first by a plan hint.
#[test]
fn fr_static_reader_of_spill_child_follows_the_spill() {
    // Not (first spill, targeted): C5's target closure never reaches the
    // anchor while it has no extent, and C5 is not dirty, so a targeted
    // request cannot know about the first spill (the same in legacy).
    for (grow, targeted) in [(false, false), (true, false), (true, true)] {
        let mut e = engine();
        set(&mut e, 1, 1, if grow { 2.0 } else { 0.0 });
        formula(&mut e, 5, 3, "=B5*2");
        formula(&mut e, 6, 3, "=C5+1");
        formula(&mut e, 1, 4, "=A1+1");
        formula(&mut e, 2, 4, "=D1+1");
        formula(&mut e, 3, 4, "=D2+1");
        formula(&mut e, 1, 2, "=IF(D3>3,SEQUENCE(5),D3)");
        e.evaluate_all().unwrap();
        if grow {
            assert_eq!((num(&e, 5, 2), num(&e, 5, 3)), (Some(5.0), Some(10.0)));
        }
        set(&mut e, 1, 1, 5.0);
        if targeted {
            e.evaluate_targets(&[EvaluationTarget::Cell {
                sheet: "Sheet1".into(),
                row: 6,
                col: 3,
            }])
            .unwrap();
        } else {
            e.evaluate_all().unwrap();
        }
        let got = (num(&e, 5, 2), num(&e, 5, 3), num(&e, 6, 3));
        assert_eq!(
            got,
            (Some(5.0), Some(10.0), Some(11.0)),
            "grow={grow} targeted={targeted}"
        );
    }
}

/// rdi_dyn (design §8.2 OR1, §8.4): a fresh dynamic reader's reads become
/// its observed set; later plans use it instead of a pre-probe, so steady
/// recalcs with a stable target hit the static schedule cache, keyed on
/// rev.dyn. Moving the target changes the observed set and stays correct.
#[test]
fn observed_reads_plan_dynamic_readers_and_key_the_schedule_cache() {
    let mut e = engine();
    set(&mut e, 1, 1, 1.0);
    formula(&mut e, 3, 1, "=A1*10"); // A3
    formula(&mut e, 4, 1, "=A1*100"); // A4
    e.engine_set_text("D1", "A3");
    formula(&mut e, 1, 2, "=INDIRECT(D1)+1"); // X
    formula(&mut e, 1, 3, "=B1*2"); // Z
    e.evaluate_all().unwrap();
    assert_eq!((num(&e, 1, 2), num(&e, 1, 3)), (Some(11.0), Some(22.0)));
    let x = e
        .graph
        .get_vertex_for_cell(&crate::reference::CellRef::new(
            e.sheet_id("Sheet1").unwrap(),
            crate::reference::Coord::new(0, 1, true, true),
        ))
        .unwrap();
    let observed = e.graph.authority_host().observed(x).map(<[_]>::to_vec);
    assert!(
        observed
            .as_ref()
            .is_some_and(|r| r.contains(&(e.sheet_id("Sheet1").unwrap(), 2, 0, 2, 0))),
        "X observed A3: {observed:?}"
    );
    let rev = e.graph.authority_host().rev_dyn();
    // Stable target: the second value-only recalc reuses the schedule.
    set(&mut e, 1, 1, 2.0);
    e.evaluate_all().unwrap();
    set(&mut e, 1, 1, 3.0);
    e.reset_recalc_reuse_probe();
    e.evaluate_all().unwrap();
    assert_eq!((num(&e, 1, 2), num(&e, 1, 3)), (Some(31.0), Some(62.0)));
    assert_eq!(
        e.graph.authority_host().rev_dyn(),
        rev,
        "same reads, same rev.dyn"
    );
    assert!(e.recalc_reuse_probe().schedule_cache_hits >= 1);
    // Moving the target: the observed set (and rev.dyn) changes, values
    // stay right.
    e.engine_set_text("D1", "A4");
    e.evaluate_all().unwrap();
    assert_eq!((num(&e, 1, 2), num(&e, 1, 3)), (Some(301.0), Some(602.0)));
    assert!(e.graph.authority_host().rev_dyn() > rev);
    set(&mut e, 1, 1, 4.0);
    e.evaluate_all().unwrap();
    assert_eq!((num(&e, 1, 2), num(&e, 1, 3)), (Some(401.0), Some(802.0)));
    // Editing the reader drops its observed set.
    formula(&mut e, 1, 2, "=INDIRECT(D1)+2");
    assert!(e.graph.authority().is_ok());
    assert!(e.graph.authority_host().observed(x).is_none());
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 1, 2), Some(402.0));
}

/// Program 3 (plan reuse): recalculations alternating between a few inputs
/// reuse their schedules (a small bounded set of recent ones), and a formula
/// edit invalidates them all.
#[test]
fn alternating_value_edits_reuse_recent_schedules() {
    let mut e = engine();
    for r in 1..=3u32 {
        set(&mut e, r, 1, f64::from(r));
    }
    // Three independent chains.
    for r in 1..=3u32 {
        formula(&mut e, r, 2, &format!("=A{r}*2"));
        formula(&mut e, r, 3, &format!("=B{r}+1"));
    }
    e.evaluate_all().unwrap();
    // Warm one schedule per input.
    for r in 1..=3u32 {
        set(&mut e, r, 1, 10.0 + f64::from(r));
        e.evaluate_all().unwrap();
    }
    e.reset_recalc_reuse_probe();
    for round in 0..2u32 {
        for r in 1..=3u32 {
            let v = 100.0 * f64::from(round + 1) + f64::from(r);
            set(&mut e, r, 1, v);
            e.evaluate_all().unwrap();
            assert_eq!(num(&e, r, 3), Some(v * 2.0 + 1.0));
        }
    }
    let probe = e.recalc_reuse_probe();
    assert_eq!(probe.schedule_cache_hits, 6, "{probe:?}");
    // A formula edit: every retained schedule is stale.
    formula(&mut e, 2, 3, "=B2+5");
    e.evaluate_all().unwrap();
    e.reset_recalc_reuse_probe();
    set(&mut e, 1, 1, 7.0);
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 1, 3), Some(15.0));
    assert_eq!(e.recalc_reuse_probe().schedule_cache_hits, 0);
}

/// Program 3 audit B1: `Out!A10 = SUM(OFFSET(Data!A1,0,0,20,2))` after
/// twelve mutations (column/row inserts and deletes, formulas over values,
/// a value edit and its undo). The last column insert dirties three Data
/// formulas and the readers in one pass. The reader's structural edit
/// cleared its observed reads, and its pre-probe (the sheet index, which
/// structural moves do not update) finds no formula in its target, so it
/// shares a layer with two of them. That layer buffers its writes: a
/// member's dirty flag is cleared at commit and its value written at the
/// flush, so the reader's freshness check saw clean targets holding their
/// pre-formula values (210 instead of 185). Members committed but not yet
/// written now count as dirty for that check: the reader re-plans after
/// them. `extra_reader` adds a static reader that makes main's
/// layer as wide (main fails that variant the same way).
fn offset_after_history(
    parallel: bool,
    deferred: bool,
    fast: bool,
    extra_reader: bool,
) -> (f64, f64) {
    use crate::engine::ChangeLog;
    use crate::engine::graph::editor::undo_engine::UndoEngine;
    let mut e = Engine::new(
        TestWorkbook::new(),
        EvalConfig {
            family_execution: fast,
            family_kernels: fast,
            family_lift: fast,
            formula_compression: fast,
            enable_parallel: parallel,
            defer_graph_building: deferred,
            ..super::common::arrow_eval_config()
        },
    );
    for r in 1..=30u32 {
        e.set_cell_value("Data", r, 1, LiteralValue::Number(f64::from(r)))
            .unwrap();
        e.set_cell_formula("Data", r, 2, parse(format!("=A{r}*2")).unwrap())
            .unwrap();
    }
    let mut readers = vec![
        "=SUM(Data!A1:B4)",
        "=SUM(Data!A:A)",
        "=COUNTBLANK(Data!A:A)",
        "=COUNTIF(Data!C:C,\"\")",
        "=Data!A7+Data!B8",
        "=SUM(Data!A20:B30)",
        "=SUM(Data!A1:A64)",
        "=SUM(Data!A1:A65)",
        "=INDIRECT(\"Data!A7\")",
        "=SUM(OFFSET(Data!A1,0,0,20,2))",
        "=ROWS(Data!C:C*1)",
        "=Data!C30",
    ];
    if extra_reader {
        readers.push("=Data!A2");
    }
    for (i, f) in readers.iter().enumerate() {
        e.set_cell_formula("Out", i as u32 + 1, 1, parse(f).unwrap())
            .unwrap();
    }
    let mut log = ChangeLog::new();
    let mut undo = UndoEngine::new();
    e.evaluate_all().unwrap();
    let formula_at = |e: &mut Engine<TestWorkbook>, log: &mut ChangeLog, row: u32, f: &str| {
        e.action_with_logger(log, "f", |a| {
            a.set_cell_formula("Data", row, 2, parse(f).unwrap())
        })
        .unwrap();
    };
    let insert_col = |e: &mut Engine<TestWorkbook>, log: &mut ChangeLog| {
        e.action_with_logger(log, "ic", |a| a.insert_columns("Data", 1, 1))
            .unwrap();
    };
    // Each mutation is followed by a recalculation.
    insert_col(&mut e, &mut log);
    e.evaluate_all().unwrap();
    for _ in 0..2 {
        e.delete_columns("Data", 3, 1).unwrap();
        (log, undo) = (ChangeLog::new(), UndoEngine::new());
        e.evaluate_all().unwrap();
    }
    formula_at(&mut e, &mut log, 8, "=A9+1");
    e.evaluate_all().unwrap();
    e.action_with_logger(&mut log, "ir", |a| a.insert_rows("Data", 7, 1))
        .unwrap();
    e.evaluate_all().unwrap();
    e.action_with_logger(&mut log, "v", |a| {
        a.set_cell_value("Data", 15, 1, LiteralValue::Number(49.0))
    })
    .unwrap();
    e.evaluate_all().unwrap();
    e.undo_logged(&mut undo, &mut log).unwrap();
    e.evaluate_all().unwrap();
    e.delete_rows("Data", 7, 1).unwrap();
    (log, undo) = (ChangeLog::new(), UndoEngine::new());
    e.evaluate_all().unwrap();
    formula_at(&mut e, &mut log, 19, "=A20+1");
    e.evaluate_all().unwrap();
    insert_col(&mut e, &mut log);
    e.evaluate_all().unwrap();
    formula_at(&mut e, &mut log, 14, "=A15+1");
    e.evaluate_all().unwrap();
    insert_col(&mut e, &mut log);
    e.evaluate_all().unwrap();
    let _ = undo;
    let value = |e: &Engine<TestWorkbook>, col: u32| match e.get_cell_value("Out", 10, col) {
        Some(LiteralValue::Number(n)) => n,
        other => panic!("Out!R10C{col}: {other:?}"),
    };
    let reader = value(&e, 1);
    // A fresh copy of the reader's current (structurally adjusted) formula.
    let Some((Some(ast), _)) = e.get_cell("Out", 10, 1) else {
        panic!("reader lost its formula");
    };
    e.set_cell_formula("Out", 10, 2, ast).unwrap();
    e.evaluate_all().unwrap();
    (reader, value(&e, 2))
}

#[test]
fn offset_reader_after_structural_edits_and_undo_is_fresh() {
    for extra_reader in [false, true] {
        for parallel in [false, true] {
            for deferred in [false, true] {
                for fast in [false, true] {
                    let got = offset_after_history(parallel, deferred, fast, extra_reader);
                    assert_eq!(
                        got,
                        (185.0, 185.0),
                        "(reader, fresh copy): parallel={parallel} deferred={deferred} \
                         fast={fast} extra_reader={extra_reader}"
                    );
                }
            }
        }
    }
}

/// A period chain of dynamic readers (`C1 = OFFSET(C1,0,-1)*2`, …) where
/// every period also has its own dynamic reader in another row
/// (`C2 = OFFSET(C1,0,0)`). Budget models build opening balances and period
/// totals this way. Each link and each reader resolves to a fixed cell, so
/// the dependency order is static once the reads are known; the request
/// must converge regardless of the number of periods.
#[test]
fn dynamic_reader_chain_with_per_period_dynamic_readers_converges() {
    for periods in [4u32, 6, 7, 12, 30] {
        // Self-based OFFSET is accepted at edit time only with Runtime
        // detection and iteration, the configuration Excel models need.
        let mut e = Engine::new(
            TestWorkbook::new(),
            EvalConfig {
                cycle: crate::engine::CycleConfig::iterate_excel_defaults(),
                ..EvalConfig::default()
            },
        );
        set(&mut e, 1, 1, 1.0);
        for c in 2..=periods {
            formula(&mut e, 1, c, &format!("=OFFSET({},0,-1)*2", a1(1, c)));
        }
        for c in 1..=periods {
            formula(&mut e, 2, c, &format!("=SUM(OFFSET({},0,0,1,1))", a1(1, c)));
        }
        e.evaluate_all()
            .unwrap_or_else(|err| panic!("{periods} periods: {err}"));
        // No reader may be taken for stale, at any length: before the fix
        // every per-period reader raised the barrier.
        assert_eq!(e.freshness_counters_for_test(), (0, 0), "{periods} periods");
        let last = 2f64.powi(periods as i32 - 1);
        assert_eq!(num(&e, 1, periods), Some(last), "{periods} periods, chain");
        assert_eq!(num(&e, 2, periods), Some(last), "{periods} periods, reader");
    }
}

#[test]
fn loaded_dynamic_family_retains_template_and_reads_member_relative_targets() {
    use crate::engine::{FormulaIngestBatch, FormulaIngestRecord};

    let mut e = engine();
    for row in 1..=3 {
        set(&mut e, row, 2, 2.0);
        formula(&mut e, row, 3, &format!("={row}*10"));
        formula(&mut e, row, 4, &format!("={row}*100"));
    }
    let template = e.intern_formula_ast(&parse("=OFFSET(A1,0,B1)").unwrap());
    let formulas = vec![
        FormulaIngestRecord::new(1, 5, template, None),
        FormulaIngestRecord::member(2, 5, template, (0, 4)),
        FormulaIngestRecord::member(3, 5, template, (0, 4)),
    ];
    e.ingest_formula_batches(vec![FormulaIngestBatch::new("Sheet1", formulas)])
        .unwrap();
    let member = e
        .graph
        .get_vertex_id_for_address(&e.graph.make_cell_ref("Sheet1", 2, 5))
        .unwrap();
    let view = e.graph.formula_view(member).unwrap();
    assert_eq!(
        (view.template, view.row_delta, view.col_delta),
        (template, 1, 0)
    );
    assert!(e.graph.is_dynamic(member));
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 1, 5), Some(10.0));
    assert_eq!(num(&e, 2, 5), Some(20.0));
    assert_eq!(num(&e, 3, 5), Some(30.0));

    set(&mut e, 2, 2, 3.0);
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 2, 5), Some(200.0));
    assert_eq!(num(&e, 3, 5), Some(30.0));
}

#[test]
fn shared_dynamic_run_publishes_routing_for_nonstatic_targets() {
    use crate::engine::{FormulaIngestBatch, FormulaIngestRecord};

    const ROWS: u32 = 128;
    for parallel in [false, true] {
        let mut e = Engine::new(
            TestWorkbook::new(),
            EvalConfig {
                enable_parallel: parallel,
                max_threads: Some(2),
                ..EvalConfig::default()
            },
        );
        for row in 1..=ROWS {
            set(&mut e, row, 3, f64::from(row));
        }
        let sheet = e.graph.sheet_id("Sheet1").unwrap();
        let template = e.intern_formula_ast(&parse("=OFFSET(A1,0,2)").unwrap());
        let formulas = (1..=ROWS)
            .map(|row| {
                if row == 1 {
                    FormulaIngestRecord::new(row, 5, template, None)
                } else {
                    FormulaIngestRecord::member(row, 5, template, (0, 4))
                }
            })
            .collect();
        e.ingest_formula_batches(vec![FormulaIngestBatch::new("Sheet1", formulas)])
            .unwrap();
        formula(&mut e, 1, 7, "=E2+1");
        e.evaluate_all().unwrap();
        let vertex = |row, col| {
            e.graph
                .get_vertex_id_for_address(&e.graph.make_cell_ref("Sheet1", row, col))
                .unwrap()
        };
        for row in 1..=ROWS {
            let reads = e.graph.authority_host().committed_observed(vertex(row, 5));
            assert!(
                reads.is_some_and(|reads| reads.contains(&(sheet, row - 1, 2, row - 1, 2))),
                "missing installed OFFSET evidence at E{row}, parallel={parallel}: {reads:?}"
            );
        }
        let reader = vertex(2, 5);
        let downstream = vertex(1, 7);
        // OFFSET re-dirties itself for the next request. Clear these flags
        // to prove that C2, outside the static dependency, reaches both.
        e.graph.clear_dirty_flags(&[reader, downstream]);
        set(&mut e, 2, 3, 50.0);
        assert!(e.graph.is_dirty(reader) && e.graph.is_dirty(downstream));
        e.evaluate_all().unwrap();
        assert_eq!((num(&e, 2, 5), num(&e, 1, 7)), (Some(50.0), Some(51.0)));
        let plan = e.cached_static_schedule_for_test().unwrap();
        assert!(plan.layers.iter().any(|layer| {
            layer.runs.iter().any(|run| {
                layer.vertices[run.start as usize..(run.start + run.len) as usize].contains(&reader)
            })
        }));

        // Every member's observed reads now cover the repeated candidate set.
        e.reset_recalc_reuse_probe();
        e.evaluate_all().unwrap();
        assert_eq!(e.recalc_reuse_probe().schedule_builds, 0);
        assert_eq!(e.recalc_reuse_probe().schedule_cache_hits, 1);
    }
}

#[test]
fn loaded_offset_selector_orders_a_cold_target_without_publishing_cache_values() {
    for saved in [Some(3.0), Some(0.0), None] {
        let mut e = engine();
        set(&mut e, 1, 1, 1.0);
        formula(&mut e, 2, 1, "=SUM(A1,1)");
        formula(&mut e, 3, 1, "=A2+1");
        formula(&mut e, 4, 1, "=1+A3");
        formula(&mut e, 1, 4, "=3");
        e.declare_fixed_array_formula("Sheet1", 1, 4, 1, 1).unwrap();
        formula(&mut e, 1, 2, "=@(OFFSET(A1,D1,0))");
        formula(&mut e, 1, 3, "=B1+1");
        let sheet = e.sheet_id("Sheet1").unwrap();
        e.seed_loaded_offset_selectors(saved.map(|n| (sheet, 1, 4, n)));
        assert_eq!(num(&e, 1, 4), None);
        e.evaluate_all().unwrap();
        assert_eq!(num(&e, 1, 4), Some(3.0));
        assert_eq!(num(&e, 1, 2), Some(4.0));
        assert_eq!(num(&e, 1, 3), Some(5.0));
        let (_, barriers) = e.freshness_counters_for_test();
        assert_eq!(barriers == 0, saved == Some(3.0), "saved={saved:?}");
        assert!(e.source_probe_hints.is_empty());
    }
}

#[test]
fn loaded_offset_selector_cannot_introduce_a_static_cycle() {
    use crate::engine::{CycleConfig, CycleDetection, CyclePolicy};
    let mut e = Engine::new(
        TestWorkbook::new(),
        EvalConfig::default().with_cycle(CycleConfig {
            detection: CycleDetection::Static,
            policy: CyclePolicy::Error,
        }),
    );
    set(&mut e, 1, 1, 4.0);
    formula(&mut e, 1, 4, "=0");
    e.declare_fixed_array_formula("Sheet1", 1, 4, 1, 1).unwrap();
    formula(&mut e, 1, 2, "=OFFSET(A1,D1,0)");
    formula(&mut e, 2, 1, "=B1+1");
    let sheet = e.sheet_id("Sheet1").unwrap();
    // A separate cold chain needs a good hint to avoid a freshness stop.
    set(&mut e, 1, 6, 1.0);
    formula(&mut e, 2, 6, "=SUM(F1,1)");
    formula(&mut e, 3, 6, "=F2+1");
    formula(&mut e, 4, 6, "=1+F3");
    formula(&mut e, 1, 7, "=3");
    e.declare_fixed_array_formula("Sheet1", 1, 7, 1, 1).unwrap();
    formula(&mut e, 1, 8, "=OFFSET(F1,G1,0)");
    // A stale offset of 1 would order A2 before B1, closing a false cycle.
    e.seed_loaded_offset_selectors([(sheet, 1, 4, 1.0), (sheet, 1, 7, 3.0)]);
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 1, 2), Some(4.0));
    assert_eq!(num(&e, 2, 1), Some(5.0));
    assert_eq!(num(&e, 1, 8), Some(4.0));
    assert_eq!(e.recalc_reuse_probe().loaded_offset_cycle_fallbacks, 1);
    assert_eq!(e.freshness_counters_for_test().1, 0);
    e.seed_loaded_offset_selectors([(sheet, 1, 4, 1.0)]);
    assert!(!e.source_probe_hints.is_empty());
    set(&mut e, 2, 3, 7.0);
    assert!(e.source_probe_hints.is_empty());
}

#[test]
fn imported_offset_in_inactive_probe_branch_uses_affine_selector() {
    let mut e = engine();
    set(&mut e, 1, 1, 1.0);
    formula(&mut e, 2, 1, "=SUM(A1,1)");
    formula(&mut e, 3, 1, "=A2+1");
    formula(&mut e, 4, 1, "=1+A3");
    formula(&mut e, 1, 4, "=4");
    e.declare_fixed_array_formula("Sheet1", 1, 4, 1, 1).unwrap();
    formula(&mut e, 1, 5, "=TRUE");
    formula(&mut e, 1, 2, "=IF(E1,MAX(OFFSET(A1,D1-1,0),0),0)");
    e.seed_loaded_offset_selectors([(e.sheet_id("Sheet1").unwrap(), 1, 4, 4.0)]);
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 1, 2), Some(4.0));
    assert_eq!(e.freshness_counters_for_test().1, 0);
    assert_eq!(e.recalc_reuse_probe().loaded_offset_edges, 1);
}

#[test]
fn full_replan_reuses_an_unaffected_volatile_but_next_request_refreshes_it() {
    use crate::engine::{CancelToken, graph::editor::change_log::ChangeLog};
    use crate::function::{FnCaps, Function};
    use crate::traits::{ArgumentHandle, CalcValue, FunctionContext, VolatileLevel};
    use formualizer_common::ExcelError;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    struct ReplanCounter(Arc<AtomicUsize>);
    impl Function for ReplanCounter {
        fn name(&self) -> &'static str {
            "REPLAN_COUNTER"
        }
        fn caps(&self) -> FnCaps {
            FnCaps::VOLATILE
        }
        fn eval<'a, 'b, 'c>(
            &self,
            _: &'c [ArgumentHandle<'a, 'b>],
            _: &dyn FunctionContext<'b>,
        ) -> Result<CalcValue<'b>, ExcelError> {
            let calls = self.0.fetch_add(1, Ordering::Relaxed) + 1;
            Ok(CalcValue::Scalar(LiteralValue::Number(calls as f64)))
        }
    }

    for route in 0..4 {
        let calls = Arc::new(AtomicUsize::new(0));
        let provider =
            TestWorkbook::new().with_function(Arc::new(ReplanCounter(Arc::clone(&calls))));
        let mut engine = Engine::new(
            provider,
            EvalConfig {
                enable_parallel: false,
                enable_virtual_dep_telemetry: true,
                volatile_level: VolatileLevel::OnRecalc,
                ..EvalConfig::default()
            },
        );
        formula(&mut engine, 1, 1, "=2+2");
        formula(&mut engine, 1, 2, "=REPLAN_COUNTER()");
        formula(&mut engine, 1, 3, "=B1+1");
        formula(&mut engine, 1, 4, "=RAND()");
        let counter = engine
            .graph
            .cell_vertex(&engine.graph.make_cell_ref("Sheet1", 1, 2))
            .unwrap();
        assert!(engine.graph.is_volatile(counter));

        engine.force_virtual_dep_changes_for_test(1);
        match route {
            0 => {
                engine.evaluate_all().unwrap();
            }
            1 => {
                engine.evaluate_all_with_target_delta().unwrap();
            }
            2 => {
                engine.evaluate_all_cancellable(CancelToken::new()).unwrap();
            }
            3 => {
                engine.evaluate_all_logged(&mut ChangeLog::new()).unwrap();
            }
            _ => unreachable!(),
        }
        assert_eq!(engine.last_virtual_dep_telemetry().replan_iterations, 1);
        assert_eq!(calls.load(Ordering::Relaxed), 1, "route {route}");
        assert_eq!(
            (num(&engine, 1, 2), num(&engine, 1, 3)),
            (Some(1.0), Some(2.0))
        );
        let first_rand = num(&engine, 1, 4).unwrap();

        engine
            .evaluate_targets(&[EvaluationTarget::Cell {
                sheet: "Sheet1".into(),
                row: 1,
                col: 3,
            }])
            .unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert_eq!(
            (num(&engine, 1, 2), num(&engine, 1, 3)),
            (Some(2.0), Some(3.0))
        );
        assert_eq!(num(&engine, 1, 4), Some(first_rand));
        engine.evaluate_all().unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 3);
        assert_eq!(
            (num(&engine, 1, 2), num(&engine, 1, 3)),
            (Some(3.0), Some(4.0))
        );
        assert_ne!(num(&engine, 1, 4), Some(first_rand));
    }
}

#[test]
fn forced_full_replan_reuses_an_unaffected_volatile_scc() {
    use crate::engine::CycleConfig;

    let mut engine = Engine::new(
        TestWorkbook::new(),
        EvalConfig {
            enable_virtual_dep_telemetry: true,
            ..EvalConfig::default().with_cycle(CycleConfig::iterate(1, 0.00001))
        },
    );
    formula(&mut engine, 1, 1, "=2+2");
    formula(&mut engine, 1, 2, "=B1+1+RAND()*0");
    formula(&mut engine, 1, 3, "=B1+1");
    engine.force_virtual_dep_changes_for_test(1);
    engine.evaluate_all().unwrap();
    assert_eq!(engine.last_virtual_dep_telemetry().replan_iterations, 1);
    assert_eq!(
        (num(&engine, 1, 2), num(&engine, 1, 3)),
        (Some(1.0), Some(2.0))
    );
    engine.evaluate_all().unwrap();
    assert_eq!(
        (num(&engine, 1, 2), num(&engine, 1, 3)),
        (Some(2.0), Some(3.0))
    );
}

#[test]
fn full_replan_recomputes_a_volatile_when_a_spill_grows_under_its_new_read() {
    for enable_parallel in [false, true] {
        let mut engine = Engine::new(
            TestWorkbook::new(),
            EvalConfig {
                enable_parallel,
                enable_virtual_dep_telemetry: true,
                ..EvalConfig::default()
            },
        );
        set(&mut engine, 1, 1, 1.0);
        formula(&mut engine, 2, 1, "=SUM(A1,1)");
        formula(&mut engine, 3, 1, "=A2+1");
        formula(&mut engine, 4, 1, "=1+A3");
        formula(&mut engine, 1, 4, "=IF(A1>1,\"G6\",\"A1\")");
        formula(&mut engine, 1, 2, "=INDIRECT(D1)+RAND()*0");
        formula(&mut engine, 1, 3, "=B1+1");
        formula(&mut engine, 2, 7, "=SEQUENCE(IF(A4>4,5,2))");
        engine.evaluate_all().unwrap();
        assert_eq!(
            (num(&engine, 1, 2), num(&engine, 1, 3)),
            (Some(1.0), Some(2.0))
        );

        set(&mut engine, 1, 1, 5.0);
        engine.evaluate_all().unwrap();
        assert_eq!(num(&engine, 6, 7), Some(5.0));
        assert_eq!(
            (num(&engine, 1, 2), num(&engine, 1, 3)),
            (Some(5.0), Some(6.0))
        );
        assert!(engine.last_virtual_dep_telemetry().replan_iterations > 0);
    }
}

#[test]
fn spill_dirties_clean_reader_before_its_dirty_dependent_runs() {
    use crate::engine::inspect::Staleness;
    use formualizer_common::CellAddress;

    for parallel in [false, true] {
        for targeted in [false, true] {
            let mut engine = Engine::new(
                TestWorkbook::new(),
                EvalConfig {
                    enable_parallel: parallel,
                    ..EvalConfig::default()
                },
            );
            set(&mut engine, 1, 1, 1.0);
            formula(&mut engine, 1, 2, "=IF(A1,{0,#N/A},{0,0})");
            formula(&mut engine, 1, 4, "=SUM(C1:C2)");
            formula(&mut engine, 1, 5, "=SUM(C1:C2)+D1+0*A1+F1");
            formula(&mut engine, 1, 6, "=RAND()*0");
            engine.evaluate_all().unwrap();
            let reader = CellAddress::new("Sheet1", 1, 4).unwrap();
            let dependent = CellAddress::new("Sheet1", 1, 5).unwrap();
            assert!(matches!(
                engine.inspect_cell_result(&dependent).unwrap().value,
                Some(LiteralValue::Error(error)) if error.kind == ExcelErrorKind::Na
            ));

            set(&mut engine, 1, 1, 0.0);
            assert_eq!(
                engine.inspect_cell_result(&reader).unwrap().staleness,
                Staleness::Current
            );
            assert_eq!(
                engine.inspect_cell_result(&dependent).unwrap().staleness,
                Staleness::Dirty
            );
            if targeted {
                engine
                    .evaluate_targets(&[EvaluationTarget::Cell {
                        sheet: "Sheet1".into(),
                        row: 1,
                        col: 5,
                    }])
                    .unwrap();
            } else {
                engine.evaluate_all_for_snapshot(None).unwrap();
                assert_eq!(
                    engine.inspect_cell_result(&dependent).unwrap().staleness,
                    Staleness::Current
                );
            }
            assert_eq!(num(&engine, 1, 3), Some(0.0));
            assert_eq!(num(&engine, 1, 4), Some(0.0));
            assert_eq!(
                num(&engine, 1, 5),
                Some(0.0),
                "parallel={parallel}, targeted={targeted}"
            );
        }
    }
}

#[test]
fn parallel_schedule_combines_static_edges_with_dynamic_previews_and_observed_reads() {
    use crate::engine::{FormulaIngestBatch, FormulaIngestRecord};

    const ROWS: u32 = 16 * 1024;
    let mut e = Engine::new(
        TestWorkbook::new(),
        EvalConfig {
            enable_parallel: true,
            max_threads: Some(2),
            enable_virtual_dep_telemetry: true,
            ..EvalConfig::default()
        },
    );
    set(&mut e, 1, 1, 3.0);
    formula(&mut e, 2, 1, "=A1+1");
    formula(&mut e, 1, 3, "=A1*2");
    let template = e.intern_formula_ast(&parse("=OFFSET($A$1,1,0)+$C$1").unwrap());
    let mut formulas = vec![FormulaIngestRecord::new(1, 2, template, None)];
    formulas.extend((2..=ROWS).map(|row| FormulaIngestRecord::member(row, 2, template, (0, 1))));
    e.ingest_formula_batches(vec![FormulaIngestBatch::new("Sheet1", formulas)])
        .unwrap();

    e.evaluate_all().unwrap();
    assert_eq!(num(&e, ROWS, 2), Some(10.0));
    assert_eq!(
        e.last_virtual_dep_telemetry().vdeps_vertices_total,
        ROWS as usize
    );
    assert_eq!(e.last_virtual_dep_telemetry().replan_iterations, 0);

    set(&mut e, 1, 1, 9.0);
    e.evaluate_all().unwrap();
    assert_eq!(num(&e, 1, 2), Some(28.0));
    assert_eq!(num(&e, ROWS, 2), Some(28.0));
    assert_eq!(e.last_virtual_dep_telemetry().vdeps_vertices_total, 0);
    assert_eq!(e.last_virtual_dep_telemetry().replan_iterations, 0);
}
