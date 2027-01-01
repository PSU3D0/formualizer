//! Stage 2 — SCC evaluation under `CycleDetection::Runtime` (RFC #112).
//!
//! Test inventory from `formualizer-stage2-scc-evaluation-design.md` §5 and
//! the spec's §7 Error-policy subset: phantom (guarded) cycles produce
//! values, live cycles produce `#CIRC!` with live-cycle-only blast radius,
//! and `CycleDetection::Static` (the default before #570) stays byte-for-byte
//! its earlier behavior.

use crate::engine::graph::editor::undo_engine::UndoEngine;
use crate::engine::named_range::{NameScope, NamedDefinition};
use crate::engine::{CycleConfig, CycleDetection, CyclePolicy, Engine, EvalConfig};
use crate::reference::{CellRef, Coord, RangeRef};
use crate::test_workbook::TestWorkbook;
use formualizer_common::{ExcelErrorKind, LiteralValue, PackedSheetCell};
use formualizer_parse::parser::parse;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

fn runtime_cycle() -> CycleConfig {
    CycleConfig {
        detection: CycleDetection::Runtime,
        policy: CyclePolicy::Error,
    }
}

fn runtime_cfg() -> EvalConfig {
    EvalConfig::default()
        .with_cycle(runtime_cycle())
        .with_virtual_dep_telemetry(true)
}

fn runtime_engine() -> Engine<TestWorkbook> {
    Engine::new(TestWorkbook::new(), runtime_cfg())
}

fn static_cfg() -> EvalConfig {
    EvalConfig::default().with_cycle(CycleConfig {
        detection: CycleDetection::Static,
        policy: CyclePolicy::Error,
    })
}

fn static_engine() -> Engine<TestWorkbook> {
    Engine::new(TestWorkbook::new(), static_cfg())
}

fn set_formula(engine: &mut Engine<TestWorkbook>, sheet: &str, row: u32, col: u32, f: &str) {
    engine
        .set_cell_formula(sheet, row, col, parse(f).expect("parse"))
        .expect("set formula");
}

fn set_value(engine: &mut Engine<TestWorkbook>, sheet: &str, row: u32, col: u32, v: LiteralValue) {
    engine
        .set_cell_value(sheet, row, col, v)
        .expect("set value");
}

fn num(engine: &Engine<TestWorkbook>, sheet: &str, row: u32, col: u32) -> f64 {
    match engine.get_cell_value(sheet, row, col) {
        Some(LiteralValue::Number(n)) => n,
        Some(LiteralValue::Int(i)) => i as f64,
        other => panic!("expected number at {sheet} r{row}c{col}, got {other:?}"),
    }
}

fn is_circ(engine: &Engine<TestWorkbook>, sheet: &str, row: u32, col: u32) -> bool {
    matches!(
        engine.get_cell_value(sheet, row, col),
        Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Circ
    )
}

/// Build the discussion-#99 guarded pair: A1 guard, A2/A3 the static SCC.
fn build_99_pair(engine: &mut Engine<TestWorkbook>, guard: bool) {
    set_value(engine, "Sheet1", 1, 1, LiteralValue::Boolean(guard));
    set_formula(engine, "Sheet1", 2, 1, "=IF(A1,555,A3)");
    set_formula(engine, "Sheet1", 3, 1, "=IF(A1,A2,999)");
}

/* ───────────────────────── 7.1 self-reference ───────────────────────── */

/// Engine rule that PRE-EMPTS spec §7.1's eval-time `#CIRC!`: a direct
/// self-reference (`=A1+1` in A1, or an expanded range containing the cell)
/// is rejected when the formula is SET ("Self-reference detected"). Runtime
/// mode must not change that edit-time rule. Eval-time self-loop handling is
/// still exercised through dynamic refs (see the INDIRECT tests) and the
/// `live_graph` unit tests.
#[test]
fn direct_self_reference_rejected_at_ingest_in_both_modes() {
    for cfg in [static_cfg(), runtime_cfg()] {
        let mut engine = Engine::new(TestWorkbook::new(), cfg);
        let err = engine
            .set_cell_formula("Sheet1", 1, 1, parse("=A1+1").unwrap())
            .unwrap_err();
        assert_eq!(err.kind, ExcelErrorKind::Circ);
        // Dense range covering the cell expands to direct deps → same rule.
        let err = engine
            .set_cell_formula("Sheet1", 5, 1, parse("=SUM(A1:A10)").unwrap())
            .unwrap_err();
        assert_eq!(err.kind, ExcelErrorKind::Circ);
    }
}

#[test]
fn live_two_cycle_is_circ_via_evaluate_all_and_evaluate_cell() {
    let mut engine = runtime_engine();
    set_formula(&mut engine, "Sheet1", 1, 1, "=B1+1");
    set_formula(&mut engine, "Sheet1", 1, 2, "=A1+1");
    let res = engine.evaluate_all().unwrap();
    assert!(is_circ(&engine, "Sheet1", 1, 1));
    assert!(is_circ(&engine, "Sheet1", 1, 2));
    assert_eq!(res.cycle_errors, 1);
    let t = engine.last_cycle_telemetry();
    assert_eq!(t.static_sccs, 1);
    assert_eq!(t.phantom_sccs, 0);
    assert_eq!(t.live_cycles_witnessed, 1);
    assert_eq!(t.circ_cells_stamped, 2);

    let mut engine = runtime_engine();
    set_formula(&mut engine, "Sheet1", 1, 1, "=B1+1");
    set_formula(&mut engine, "Sheet1", 1, 2, "=A1+1");
    let v = engine.evaluate_cell("Sheet1", 1, 1).unwrap();
    assert!(
        matches!(v, Some(LiteralValue::Error(ref e)) if e.kind == ExcelErrorKind::Circ),
        "got {v:?}"
    );
}

/* ──────────────── 7.2 #99 guarded pair — both polarities ─────────────── */

#[test]
fn guarded_pair_99_evaluates_to_values_under_runtime() {
    let mut engine = runtime_engine();
    build_99_pair(&mut engine, true);
    let res = engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 2, 1), 555.0);
    assert_eq!(num(&engine, "Sheet1", 3, 1), 555.0);
    assert_eq!(res.cycle_errors, 0, "phantom SCC must not count as a cycle");
    let t = engine.last_cycle_telemetry();
    assert_eq!(t.static_sccs, 1);
    assert_eq!(t.phantom_sccs, 1);
    assert_eq!(t.live_cycles_witnessed, 0);
    assert_eq!(t.circ_cells_stamped, 0);
    // A2 is ordered first and A3 reads it fresh: exactly one pass.
    assert_eq!(t.settle_passes_total, 1);
    assert_eq!(t.members_evaluated, 2);
    assert_eq!(t.member_evaluations, 2);
}

#[test]
fn guarded_pair_99_opposite_polarity_settles_to_values() {
    // Same pair but the live edge points at the *later*-ordered member:
    // A2 = IF(A1, A3, 999), A3 = IF(A1, 555, A2). With A1=TRUE the live
    // edge is A2→A3 and A2 runs first: it waits for A3, then retries once.
    let mut engine = runtime_engine();
    set_value(&mut engine, "Sheet1", 1, 1, LiteralValue::Boolean(true));
    set_formula(&mut engine, "Sheet1", 2, 1, "=IF(A1,A3,999)");
    set_formula(&mut engine, "Sheet1", 3, 1, "=IF(A1,555,A2)");
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 2, 1), 555.0);
    assert_eq!(num(&engine, "Sheet1", 3, 1), 555.0);
    let t = engine.last_cycle_telemetry();
    assert_eq!(t.phantom_sccs, 1);
    assert_eq!(t.settle_passes_total, 1);
    assert_eq!(t.member_evaluations, 3, "polarity flip costs one retry");
}

#[test]
fn guarded_pair_99_guard_flip_between_recalcs_reverses_values() {
    let mut engine = runtime_engine();
    build_99_pair(&mut engine, true);
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 2, 1), 555.0);
    assert_eq!(num(&engine, "Sheet1", 3, 1), 555.0);

    // Flip the guard: live edges reverse, values follow.
    set_value(&mut engine, "Sheet1", 1, 1, LiteralValue::Boolean(false));
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 2, 1), 999.0);
    assert_eq!(num(&engine, "Sheet1", 3, 1), 999.0);
    assert_eq!(engine.last_cycle_telemetry().phantom_sccs, 1);

    // And back.
    set_value(&mut engine, "Sheet1", 1, 1, LiteralValue::Boolean(true));
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 2, 1), 555.0);
    assert_eq!(num(&engine, "Sheet1", 3, 1), 555.0);
}

#[test]
fn guarded_pair_99_via_evaluate_cell_both_polarities() {
    // Demand path (evaluate_until under the hood): the demand closure pulls
    // the whole SCC via static deps and evaluates it as one task.
    let mut engine = runtime_engine();
    build_99_pair(&mut engine, true);
    let v = engine.evaluate_cell("Sheet1", 2, 1).unwrap();
    assert_eq!(v, Some(LiteralValue::Number(555.0)));
    assert_eq!(num(&engine, "Sheet1", 3, 1), 555.0);

    let mut engine = runtime_engine();
    build_99_pair(&mut engine, false);
    let v = engine.evaluate_cell("Sheet1", 3, 1).unwrap();
    assert_eq!(v, Some(LiteralValue::Number(999.0)));
    assert_eq!(num(&engine, "Sheet1", 2, 1), 999.0);
}

#[test]
fn guarded_chains_three_and_five_cells_mixed_polarity() {
    // 3-cell guarded ring: every static edge exists, live edges form a chain.
    let mut engine = runtime_engine();
    set_value(&mut engine, "Sheet1", 1, 7, LiteralValue::Boolean(true)); // G1
    set_formula(&mut engine, "Sheet1", 1, 1, "=IF(G1,100,A2)");
    set_formula(&mut engine, "Sheet1", 2, 1, "=IF(G1,A1,A3)");
    set_formula(&mut engine, "Sheet1", 3, 1, "=IF(G1,A2,100)");
    engine.evaluate_all().unwrap();
    for r in 1..=3 {
        assert_eq!(num(&engine, "Sheet1", r, 1), 100.0, "row {r}");
    }
    assert_eq!(engine.last_cycle_telemetry().phantom_sccs, 1);

    // Flip: live edges reverse direction (reads now go down the column,
    // against member order → settling required).
    set_value(&mut engine, "Sheet1", 1, 7, LiteralValue::Boolean(false));
    engine.evaluate_all().unwrap();
    for r in 1..=3 {
        assert_eq!(num(&engine, "Sheet1", r, 1), 100.0, "row {r} after flip");
    }

    // 5-cell ring with mixed polarity guards.
    let mut engine = runtime_engine();
    set_value(&mut engine, "Sheet1", 1, 7, LiteralValue::Boolean(true));
    set_formula(&mut engine, "Sheet1", 1, 1, "=IF(G1,42,B5)");
    set_formula(&mut engine, "Sheet1", 2, 1, "=IF(G1,A1,B1)"); // reads up (fresh)
    set_formula(&mut engine, "Sheet1", 3, 1, "=IF(NOT(G1),B1,A2)"); // reads up (fresh)
    set_formula(&mut engine, "Sheet1", 4, 1, "=IF(G1,A5,A3)"); // reads DOWN (stale)
    set_formula(&mut engine, "Sheet1", 5, 1, "=IF(G1,A3,A4)"); // reads up
    // Static ring closure: B5 referenced by A1's untaken branch.
    set_formula(&mut engine, "Sheet1", 5, 2, "=A1");
    engine.evaluate_all().unwrap();
    for r in 1..=5 {
        assert_eq!(num(&engine, "Sheet1", r, 1), 42.0, "row {r}");
    }
}

/* ─────────────── 7.3 guard inside the cycle (always live) ────────────── */

#[test]
fn guard_reading_cycle_member_is_a_live_cycle() {
    // Spec §7.3's literal example (`=IF(A1, A2+1, 5)` in A2) contains a
    // direct self-reference and is rejected at ingest; the same semantics —
    // a guard read that is itself a live edge into the cycle — is built with
    // two cells: A1's GUARD always reads A2, and A2 always reads A1, so the
    // live subgraph is cyclic in every guard state.
    for guard_seed in [0.0, 9.0] {
        let mut engine = runtime_engine();
        set_value(
            &mut engine,
            "Sheet1",
            1,
            2,
            LiteralValue::Number(guard_seed),
        );
        set_formula(&mut engine, "Sheet1", 1, 1, "=IF(A2>0,A2+1,5)");
        set_formula(&mut engine, "Sheet1", 2, 1, "=A1+B1");
        engine.evaluate_all().unwrap();
        assert!(is_circ(&engine, "Sheet1", 1, 1), "seed {guard_seed}");
        assert!(is_circ(&engine, "Sheet1", 2, 1), "seed {guard_seed}");
        assert_eq!(engine.last_cycle_telemetry().live_cycles_witnessed, 1);
    }
}

/* ─────────────── 7.4 arithmetic routing — always live ────────────────── */

#[test]
fn arithmetic_routing_stays_circ() {
    // Both operands of `+`/`*` always evaluate: the reads genuinely occur,
    // so the cycle is live regardless of the mixing weight g (A1).
    let mut engine = runtime_engine();
    set_value(&mut engine, "Sheet1", 1, 1, LiteralValue::Number(0.0)); // g
    set_formula(&mut engine, "Sheet1", 1, 2, "=A1*99+(1-A1)*C1"); // B1
    set_formula(&mut engine, "Sheet1", 1, 3, "=A1*B1+(1-A1)*7"); // C1
    engine.evaluate_all().unwrap();
    assert!(is_circ(&engine, "Sheet1", 1, 2));
    assert!(is_circ(&engine, "Sheet1", 1, 3));
}

/* ─────────────────────── 7.8 range self-inclusion ────────────────────── */

#[test]
fn range_mediated_live_cycle_is_circ() {
    // A5 ranges over B1:B10 which contains B5 = A5: the rect read records a
    // live edge into B5 and the cycle is witnessed. (Direct self-inclusion —
    // `=SUM(A1:A10)` in A5 — is rejected at ingest; see the §7.1 test.)
    let mut engine = runtime_engine();
    for r in 1..=10u32 {
        if r != 5 {
            set_value(&mut engine, "Sheet1", r, 2, LiteralValue::Number(r as f64));
        }
    }
    set_formula(&mut engine, "Sheet1", 5, 1, "=SUM(B1:B10)");
    set_formula(&mut engine, "Sheet1", 5, 2, "=A5");
    engine.evaluate_all().unwrap();
    assert!(is_circ(&engine, "Sheet1", 5, 1));
    assert!(is_circ(&engine, "Sheet1", 5, 2));
    assert_eq!(engine.last_cycle_telemetry().live_cycles_witnessed, 1);
}

#[test]
fn range_mediated_guarded_cycle_is_phantom_until_guard_flips() {
    // Same shape but the range read sits in a guarded branch: phantom while
    // the guard holds (Static would stamp #CIRC — documented diff), live
    // cycle when it flips.
    let mut engine = runtime_engine();
    set_value(&mut engine, "Sheet1", 1, 7, LiteralValue::Boolean(true)); // G1
    for r in 1..=10u32 {
        if r != 5 {
            set_value(&mut engine, "Sheet1", r, 2, LiteralValue::Number(1.0));
        }
    }
    set_formula(&mut engine, "Sheet1", 5, 1, "=IF(G1,5,SUM(B1:B10))");
    set_formula(&mut engine, "Sheet1", 5, 2, "=A5");
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 5, 1), 5.0);
    assert_eq!(num(&engine, "Sheet1", 5, 2), 5.0);
    assert_eq!(engine.last_cycle_telemetry().phantom_sccs, 1);

    set_value(&mut engine, "Sheet1", 1, 7, LiteralValue::Boolean(false));
    engine.evaluate_all().unwrap();
    assert!(is_circ(&engine, "Sheet1", 5, 1));
    assert!(is_circ(&engine, "Sheet1", 5, 2));
}

#[test]
fn named_range_covering_the_cell_rejected_at_ingest_in_both_modes() {
    // A name whose region covers the formula's own cell is rejected when the
    // formula is set ("Circular reference through named range") — existing
    // engine rule, identical under Runtime.
    for cfg in [static_cfg(), runtime_cfg()] {
        let mut engine = Engine::new(TestWorkbook::new(), cfg);
        let sheet_id = engine.sheet_id("Sheet1").unwrap();
        let nr = RangeRef::new(
            CellRef::new(sheet_id, Coord::from_excel(1, 1, true, true)),
            CellRef::new(sheet_id, Coord::from_excel(10, 1, true, true)),
        );
        engine
            .define_name("COVER", NamedDefinition::Range(nr), NameScope::Workbook)
            .unwrap();
        let err = engine
            .set_cell_formula("Sheet1", 5, 1, parse("=SUM(COVER)").unwrap())
            .unwrap_err();
        assert_eq!(err.kind, ExcelErrorKind::Circ);
    }
}

/// Spec §7.8 stripe-path self-inclusion (#120): whole-column `=SUM(B:B)` in
/// B1 references column B, which contains B1 itself. At ingest the stripe
/// region is detected to cover the formula's own cell, so a SELF-LOOP edge is
/// recorded; Tarjan then sees a single-vertex SCC with a self-loop and
/// `separate_cycles` classifies it as a cycle. Both modes resolve to `#CIRC!`
/// under `CyclePolicy::Error` and Runtime still matches Static exactly.
///
/// This pin previously documented the *incorrect* pre-#120 value (silent
/// `9.0`, 0 cycle errors); it was consciously updated when the detection gap
/// was closed.
#[test]
fn whole_column_self_inclusion_gap_runtime_matches_static() {
    let run = |cfg: EvalConfig| {
        let mut engine = Engine::new(TestWorkbook::new(), cfg);
        for r in 2..=4u32 {
            set_value(&mut engine, "Sheet1", r, 2, LiteralValue::Number(r as f64));
        }
        set_formula(&mut engine, "Sheet1", 1, 2, "=SUM(B:B)");
        let res = engine.evaluate_all().unwrap();
        (engine.get_cell_value("Sheet1", 1, 2), res.cycle_errors)
    };
    let static_out = run(static_cfg());
    let runtime_out = run(runtime_cfg());
    assert_eq!(static_out, runtime_out);
    // Whole-column self-inclusion is now a detected cycle in both modes.
    assert!(
        matches!(
            static_out.0,
            Some(LiteralValue::Error(ref e)) if e.kind == ExcelErrorKind::Circ
        ),
        "expected #CIRC, got {:?}",
        static_out.0
    );
    assert_eq!(static_out.1, 1);
}

/// #120: whole-column self-inclusion `=SUM(B:B)` placed in column B is a
/// circular reference (Excel flags it). The stripe region covers the
/// formula's own cell, so a self-loop is recorded at ingest and the cell
/// resolves to `#CIRC!` under both detection modes.
#[test]
fn whole_column_in_column_self_inclusion_is_circ_both_modes() {
    for cfg in [static_cfg(), runtime_cfg()] {
        let mut engine = Engine::new(TestWorkbook::new(), cfg);
        for r in 2..=4u32 {
            set_value(&mut engine, "Sheet1", r, 2, LiteralValue::Number(r as f64));
        }
        // B1 = SUM(B:B) ⇒ B1 ∈ column B ⇒ self-loop.
        set_formula(&mut engine, "Sheet1", 1, 2, "=SUM(B:B)");
        engine.evaluate_all().unwrap();
        assert!(
            is_circ(&engine, "Sheet1", 1, 2),
            "B1=SUM(B:B) must be #CIRC, got {:?}",
            engine.get_cell_value("Sheet1", 1, 2)
        );
    }
}

/// #120 symmetric whole-row case: `=SUM(2:2)` placed in row 2 is circular.
#[test]
fn whole_row_in_row_self_inclusion_is_circ_both_modes() {
    for cfg in [static_cfg(), runtime_cfg()] {
        let mut engine = Engine::new(TestWorkbook::new(), cfg);
        for c in 3..=5u32 {
            set_value(&mut engine, "Sheet1", 2, c, LiteralValue::Number(c as f64));
        }
        // B2 = SUM(2:2) ⇒ B2 ∈ row 2 ⇒ self-loop.
        set_formula(&mut engine, "Sheet1", 2, 2, "=SUM(2:2)");
        engine.evaluate_all().unwrap();
        assert!(
            is_circ(&engine, "Sheet1", 2, 2),
            "B2=SUM(2:2) must be #CIRC, got {:?}",
            engine.get_cell_value("Sheet1", 2, 2)
        );
    }
}

/// #120 large bounded range over the expansion limit: `=SUM(B1:B100000)` in
/// B5 is stripe-compressed (not expanded to explicit cell edges), so the
/// pre-#120 ingest self-reference check never saw B5. The stripe region now
/// covers B5 ⇒ self-loop ⇒ `#CIRC!`.
#[test]
fn large_bounded_range_self_inclusion_is_circ_both_modes() {
    for cfg in [static_cfg(), runtime_cfg()] {
        let mut engine = Engine::new(TestWorkbook::new(), cfg);
        for r in 1..=4u32 {
            set_value(&mut engine, "Sheet1", r, 2, LiteralValue::Number(r as f64));
        }
        set_formula(&mut engine, "Sheet1", 5, 2, "=SUM(B1:B100000)");
        engine.evaluate_all().unwrap();
        assert!(
            is_circ(&engine, "Sheet1", 5, 2),
            "B5=SUM(B1:B100000) must be #CIRC, got {:?}",
            engine.get_cell_value("Sheet1", 5, 2)
        );
    }
}

/// #120 NEGATIVE control: a whole-column reference consumed from OUTSIDE the
/// column stays acyclic and computes normally.
#[test]
fn whole_column_referenced_from_outside_stays_acyclic() {
    for cfg in [static_cfg(), runtime_cfg()] {
        let mut engine = Engine::new(TestWorkbook::new(), cfg);
        for r in 1..=3u32 {
            set_value(&mut engine, "Sheet1", r, 2, LiteralValue::Number(r as f64));
        }
        // C1 = SUM(B:B): column C is not referenced ⇒ no self-loop.
        set_formula(&mut engine, "Sheet1", 1, 3, "=SUM(B:B)");
        let res = engine.evaluate_all().unwrap();
        assert_eq!(num(&engine, "Sheet1", 1, 3), 6.0);
        assert_eq!(res.cycle_errors, 0);
    }
}

/// #120 NEGATIVE control: a large bounded range NOT intersecting the
/// formula's own cell is unchanged (computes, no cycle).
#[test]
fn large_bounded_range_non_intersecting_stays_acyclic() {
    for cfg in [static_cfg(), runtime_cfg()] {
        let mut engine = Engine::new(TestWorkbook::new(), cfg);
        for r in 1..=4u32 {
            set_value(&mut engine, "Sheet1", r, 1, LiteralValue::Number(r as f64));
        }
        // B5 = SUM(A1:A100000): own cell B5 is in column B, range is column A.
        set_formula(&mut engine, "Sheet1", 5, 2, "=SUM(A1:A100000)");
        let res = engine.evaluate_all().unwrap();
        assert_eq!(num(&engine, "Sheet1", 5, 2), 10.0);
        assert_eq!(res.cycle_errors, 0);
    }
}

/* ──────────────────── 7.9 spill anchor inside an SCC ─────────────────── */

#[test]
fn spill_anchor_in_scc_is_circ_and_region_freed() {
    let mut engine = runtime_engine();
    // Prime: B1 spills SEQUENCE(C1) with C1 = 3 → B1:B3.
    set_value(&mut engine, "Sheet1", 1, 3, LiteralValue::Number(3.0));
    set_formula(&mut engine, "Sheet1", 1, 2, "=SEQUENCE(C1)");
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 2, 2), 2.0);
    assert_eq!(num(&engine, "Sheet1", 3, 2), 3.0);

    // Introduce the cycle: C1 = B1 + 1 ⇒ static SCC {B1, C1}.
    set_formula(&mut engine, "Sheet1", 1, 3, "=B1+1");
    engine.evaluate_all().unwrap();

    // Anchor pre-stamped #CIRC with spill teardown (spec §7.9, #115).
    assert!(is_circ(&engine, "Sheet1", 1, 2));
    for r in 2..=3 {
        assert!(
            matches!(
                engine.get_cell_value("Sheet1", r, 2),
                None | Some(LiteralValue::Empty)
            ),
            "spilled B{r} must be cleared, got {:?}",
            engine.get_cell_value("Sheet1", r, 2)
        );
    }
    // C1 reads the stamped anchor: #CIRC propagates through arithmetic.
    assert!(is_circ(&engine, "Sheet1", 1, 3));

    // Region freed: a new spill into the former region succeeds.
    set_formula(&mut engine, "Sheet1", 2, 2, "=SEQUENCE(2)");
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 2, 2), 1.0);
    assert_eq!(num(&engine, "Sheet1", 3, 2), 2.0);
}

#[test]
fn array_result_first_produced_inside_scc_is_stamped() {
    // A member that would *become* a spill anchor during the SCC task gets
    // the conservative §7.9 verdict instead of spilling.
    let mut engine = runtime_engine();
    set_formula(&mut engine, "Sheet1", 1, 1, "=SEQUENCE(2)+0*A2");
    set_formula(&mut engine, "Sheet1", 2, 1, "=A1");
    engine.evaluate_all().unwrap();
    assert!(is_circ(&engine, "Sheet1", 1, 1));
    assert!(
        is_circ(&engine, "Sheet1", 2, 1),
        "readers see propagated #CIRC"
    );
}

/* ───────────── 7.13 cross-sheet and named-formula members ────────────── */

#[test]
fn cross_sheet_phantom_scc_produces_values() {
    let mut engine = runtime_engine();
    engine.add_sheet("Sheet2").unwrap();
    set_formula(&mut engine, "Sheet1", 1, 1, "=IF(TRUE,5,Sheet2!A1)");
    set_formula(&mut engine, "Sheet2", 1, 1, "=Sheet1!A1+1");
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 1, 1), 5.0);
    assert_eq!(num(&engine, "Sheet2", 1, 1), 6.0);
    assert_eq!(engine.last_cycle_telemetry().phantom_sccs, 1);
}

/// Entering a cell formula that reads a name already depending on that cell
/// is rejected at ingest in both modes (existing rule).
#[test]
fn named_formula_cycle_rejected_at_ingest_in_both_modes() {
    for cfg in [static_cfg(), runtime_cfg()] {
        let mut engine = Engine::new(TestWorkbook::new(), cfg);
        engine
            .define_name(
                "N",
                NamedDefinition::Formula {
                    ast: parse("=A1+1").unwrap(),
                    dependencies: Vec::new(),
                    range_deps: Vec::new(),
                },
                NameScope::Workbook,
            )
            .unwrap();
        let err = engine
            .set_cell_formula("Sheet1", 1, 1, parse("=N").unwrap())
            .unwrap_err();
        assert_eq!(err.kind, ExcelErrorKind::Circ);
    }
}

/// Direct SCC-task test for name-vertex members (spec §7.13): the scheduler
/// cannot currently produce a {cell, name} SCC (no static name-cycle edges),
/// so drive `evaluate_scc_unit` with the membership directly. Pass 1 records
/// the cell's read OF the name (by folded key) and the name's read of the
/// cell — a witnessed live cycle stamping both.
#[test]
fn named_formula_member_live_cycle_is_circ_in_scc_task() {
    let mut engine = runtime_engine();
    engine
        .define_name(
            "N",
            NamedDefinition::Literal(LiteralValue::Number(1.0)),
            NameScope::Workbook,
        )
        .unwrap();
    set_formula(&mut engine, "Sheet1", 1, 1, "=N");
    engine.evaluate_all().unwrap();
    // Re-point the name at a formula reading A1 (allowed via update path).
    engine
        .graph
        .update_name(
            "N",
            NamedDefinition::Formula {
                ast: parse("=A1+1").unwrap(),
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            },
            NameScope::Workbook,
        )
        .unwrap();

    let sheet_id = engine.sheet_id("Sheet1").unwrap();
    let a1 = engine
        .graph
        .get_vertex_id_for_address(&CellRef::new(sheet_id, Coord::from_excel(1, 1, true, true)))
        .unwrap();
    let n = engine
        .graph
        .resolve_name_entry("N", sheet_id)
        .expect("name entry")
        .vertex;

    let stamped = engine.evaluate_scc_unit(&[a1, n], None, None).unwrap();
    assert_eq!(stamped, 2, "both the cell and the name member are stamped");
    assert!(is_circ(&engine, "Sheet1", 1, 1));
    assert!(matches!(
        engine.graph.get_value(n),
        Some(LiteralValue::Error(ref e)) if e.kind == ExcelErrorKind::Circ
    ));
    let t = engine.last_cycle_telemetry();
    assert_eq!(t.live_cycles_witnessed, 1);
    assert_eq!(t.circ_cells_stamped, 2);
}

/// Phantom counterpart: the cell's guarded branch never reads the name, so
/// the SCC task produces values for both members.
#[test]
fn named_formula_member_phantom_produces_values_in_scc_task() {
    let mut engine = runtime_engine();
    engine
        .define_name(
            "N",
            NamedDefinition::Literal(LiteralValue::Number(1.0)),
            NameScope::Workbook,
        )
        .unwrap();
    set_formula(&mut engine, "Sheet1", 1, 1, "=IF(TRUE,2,N)");
    engine.evaluate_all().unwrap();
    engine
        .graph
        .update_name(
            "N",
            NamedDefinition::Formula {
                ast: parse("=A1+1").unwrap(),
                dependencies: Vec::new(),
                range_deps: Vec::new(),
            },
            NameScope::Workbook,
        )
        .unwrap();

    let sheet_id = engine.sheet_id("Sheet1").unwrap();
    let a1 = engine
        .graph
        .get_vertex_id_for_address(&CellRef::new(sheet_id, Coord::from_excel(1, 1, true, true)))
        .unwrap();
    let n = engine
        .graph
        .resolve_name_entry("N", sheet_id)
        .expect("name entry")
        .vertex;

    let stamped = engine.evaluate_scc_unit(&[a1, n], None, None).unwrap();
    assert_eq!(stamped, 0);
    assert_eq!(num(&engine, "Sheet1", 1, 1), 2.0);
    assert_eq!(engine.graph.get_value(n), Some(LiteralValue::Number(3.0)));
    assert_eq!(engine.last_cycle_telemetry().phantom_sccs, 1);
}

/* ───────────── 7.14 user value over a formula member ─────────────────── */

#[test]
fn user_value_over_formula_removes_it_from_the_scc() {
    let mut engine = runtime_engine();
    build_99_pair(&mut engine, true);
    engine.evaluate_all().unwrap();
    assert_eq!(engine.last_cycle_telemetry().static_sccs, 1);

    // Overwrite A3 with a literal: its formula is removed (engine rule), so
    // no static SCC remains.
    set_value(&mut engine, "Sheet1", 3, 1, LiteralValue::Number(777.0));
    let res = engine.evaluate_all().unwrap();
    assert_eq!(res.cycle_errors, 0);
    assert_eq!(engine.last_cycle_telemetry().static_sccs, 0);
    assert_eq!(num(&engine, "Sheet1", 2, 1), 555.0);
    assert_eq!(num(&engine, "Sheet1", 3, 1), 777.0);
}

/* ─────────────────────────── blast radius ────────────────────────────── */

#[test]
fn blast_radius_only_live_cycle_members_are_stamped() {
    // 10-member static ring C1..C10 (each row r references row r+1 in an
    // untaken branch; C10 closes the ring to C1). Only C5↔C6 is live.
    let mut engine = runtime_engine();
    for r in 1..=10u32 {
        let f = match r {
            5 => "=IF(TRUE,C6,C6)".to_string(), // live edge C5→C6 (both arms)
            6 => "=IF(TRUE,C5,C7)".to_string(), // live edge C6→C5
            10 => "=IF(TRUE,100,C1)".to_string(),
            _ => format!("=IF(TRUE,{},C{})", r * 10, r + 1),
        };
        set_formula(&mut engine, "Sheet1", r, 3, &f);
    }
    let res = engine.evaluate_all().unwrap();

    assert!(is_circ(&engine, "Sheet1", 5, 3), "C5 on the live cycle");
    assert!(is_circ(&engine, "Sheet1", 6, 3), "C6 on the live cycle");
    for r in [1u32, 2, 3, 4, 7, 8, 9] {
        assert_eq!(num(&engine, "Sheet1", r, 3), (r * 10) as f64, "C{r}");
    }
    assert_eq!(num(&engine, "Sheet1", 10, 3), 100.0);

    assert_eq!(res.cycle_errors, 1);
    let t = engine.last_cycle_telemetry();
    assert_eq!(t.static_sccs, 1);
    assert_eq!(t.live_cycles_witnessed, 1);
    assert_eq!(t.circ_cells_stamped, 2, "exactly the live-cycle members");
    assert_eq!(t.phantom_sccs, 0);
}

/* ─────────────────────────── settle mechanics ────────────────────────── */

#[test]
fn engineered_stale_reader_settles_to_exact_values() {
    // A1 (ordered first) live-reads A2 (ordered later): A1 waits for A2
    // instead of reading its pre-task value.
    let mut engine = runtime_engine();
    set_formula(&mut engine, "Sheet1", 1, 1, "=IF(TRUE,A2,0)");
    set_formula(&mut engine, "Sheet1", 2, 1, "=IF(TRUE,7,A1)");
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 1, 1), 7.0);
    assert_eq!(num(&engine, "Sheet1", 2, 1), 7.0);
    let t = engine.last_cycle_telemetry();
    assert_eq!(t.phantom_sccs, 1);
    assert_eq!(t.settle_passes_total, 1);
    assert_eq!(t.member_evaluations, 3);
}

#[test]
fn branch_flip_during_settle_creating_live_cycle_is_circ() {
    // Pass 1 is acyclic; C1's settle re-eval flips its branch onto C3,
    // closing a live cycle C1↔C3 that only classification-after-settle sees.
    let mut engine = runtime_engine();
    set_formula(&mut engine, "Sheet1", 1, 1, "=IF(A2=999,A3,7)");
    set_formula(&mut engine, "Sheet1", 2, 1, "=IF(TRUE,999,A1)");
    set_formula(&mut engine, "Sheet1", 3, 1, "=IF(TRUE,A1,8)");
    engine.evaluate_all().unwrap();
    assert!(is_circ(&engine, "Sheet1", 1, 1), "A1 joins the live cycle");
    assert!(is_circ(&engine, "Sheet1", 3, 1), "A3 joins the live cycle");
    assert_eq!(num(&engine, "Sheet1", 2, 1), 999.0, "A2 keeps its value");
    let t = engine.last_cycle_telemetry();
    assert_eq!(t.live_cycles_witnessed, 1);
    assert_eq!(t.circ_cells_stamped, 2);
    assert_eq!(t.capped_sccs, 0);
}

/* ───────────────────────────── side effects ──────────────────────────── */

#[test]
fn one_delta_per_member_per_recalc() {
    let mut engine = runtime_engine();
    build_99_pair(&mut engine, true);
    let (_res, delta) = engine.evaluate_all_with_delta().unwrap();
    let sheet_id = engine.sheet_id("Sheet1").unwrap();
    let mut expected = vec![
        PackedSheetCell::try_new(sheet_id, 1, 0).unwrap(), // A2 (0-based r1c0)
        PackedSheetCell::try_new(sheet_id, 2, 0).unwrap(), // A3
    ];
    expected.sort_unstable();
    assert_eq!(delta.changed_cells, expected);

    // No changes → no deltas (values persist, the SCC isn't re-stamped).
    let (_res, delta) = engine.evaluate_all_with_delta().unwrap();
    assert!(
        delta.changed_cells.is_empty(),
        "got {:?}",
        delta.changed_cells
    );

    // Guard flip: exactly one delta per member again.
    set_value(&mut engine, "Sheet1", 1, 1, LiteralValue::Boolean(false));
    let (_res, delta) = engine.evaluate_all_with_delta().unwrap();
    assert_eq!(delta.changed_cells, expected);
}

#[test]
fn evaluation_writes_do_not_hit_the_changelog() {
    // G11 confirm: `evaluate_all_logged` records only spill events for
    // computed results; Runtime SCC commits must not add anything either.
    use crate::engine::ChangeLog;
    use crate::engine::graph::editor::change_log::ChangeEvent;

    let mut engine = runtime_engine();
    build_99_pair(&mut engine, true);
    let mut log = ChangeLog::new();
    engine.evaluate_all_logged(&mut log).unwrap();
    assert_eq!(num(&engine, "Sheet1", 2, 1), 555.0);
    for ev in log.events() {
        assert!(
            matches!(
                ev,
                ChangeEvent::CompoundStart { .. } | ChangeEvent::CompoundEnd { .. }
            ),
            "unexpected changelog event from SCC evaluation: {ev:?}"
        );
    }
}

#[test]
fn undo_of_the_triggering_edit_restores_pre_recalc_values() {
    let mut engine = runtime_engine();
    let mut undo = UndoEngine::new();

    let (_v, journal) = engine
        .action_atomic_journal("seed".to_string(), |tx| {
            tx.set_cell_value("Sheet1", 1, 1, LiteralValue::Boolean(true))?;
            tx.set_cell_formula("Sheet1", 2, 1, parse("=IF(A1,555,A3)").unwrap())?;
            tx.set_cell_formula("Sheet1", 3, 1, parse("=IF(A1,A2,999)").unwrap())?;
            Ok(())
        })
        .unwrap();
    undo.push_action(journal);
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 2, 1), 555.0);

    let (_v, journal) = engine
        .action_atomic_journal("flip".to_string(), |tx| {
            tx.set_cell_value("Sheet1", 1, 1, LiteralValue::Boolean(false))?;
            Ok(())
        })
        .unwrap();
    undo.push_action(journal);
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 2, 1), 999.0);
    assert_eq!(num(&engine, "Sheet1", 3, 1), 999.0);

    // Undo the flip and recalc: pre-flip values come back.
    engine.undo_action(&mut undo).unwrap();
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 2, 1), 555.0);
    assert_eq!(num(&engine, "Sheet1", 3, 1), 555.0);
}

#[test]
fn cancellation_is_honored_at_settle_pass_boundaries() {
    use crate::args::ArgSchema;
    use crate::function::{FnCaps, Function};
    use crate::traits::{ArgumentHandle, FunctionContext};

    // TRIP() sets the cancel flag as a side effect of pass 1; the SCC task's
    // per-settle-pass check must observe it before re-evaluating.
    #[derive(Debug)]
    struct TripFn(Arc<AtomicBool>);
    impl Function for TripFn {
        fn caps(&self) -> FnCaps {
            FnCaps::empty()
        }
        fn name(&self) -> &'static str {
            "TRIPCANCEL"
        }
        fn arg_schema(&self) -> &'static [ArgSchema] {
            &[]
        }
        fn eval<'a, 'b, 'c>(
            &self,
            _args: &'c [ArgumentHandle<'a, 'b>],
            _ctx: &dyn FunctionContext<'b>,
        ) -> Result<crate::traits::CalcValue<'b>, formualizer_common::ExcelError> {
            self.0.store(true, Ordering::Relaxed);
            Ok(crate::traits::CalcValue::Scalar(LiteralValue::Int(0)))
        }
    }

    let flag = Arc::new(AtomicBool::new(false));
    let wb = TestWorkbook::new().with_function(Arc::new(TripFn(flag.clone())));
    let mut engine = Engine::new(wb, runtime_cfg());
    // Stale-reader shape: A1 needs a settle pass, A2's pass-1 evaluation
    // trips the flag.
    set_formula(&mut engine, "Sheet1", 1, 1, "=IF(TRUE,A2,0)");
    set_formula(&mut engine, "Sheet1", 2, 1, "=IF(TRUE,7+TRIPCANCEL(),A1)");
    let err = engine
        .evaluate_all_cancellable(crate::engine::CancelToken::from_flag(flag))
        .unwrap_err();
    assert_eq!(err.kind, ExcelErrorKind::Cancelled);
    assert!(
        err.message().unwrap_or("").contains("SCC"),
        "cancellation must come from the SCC pass boundary, got {err:?}"
    );
}

/* ───────────────────── G12: INDIRECT inside an SCC ───────────────────── */

#[test]
fn indirect_cycle_through_replan_then_target_change_breaks_it() {
    // A1 = INDIRECT(D1)+1 with D1 → "B1" and B1 = A1+1: the virtual edge
    // closes a 2-vertex SCC (tarjan_scc_with_virtual); both members are
    // live (arithmetic) → #CIRC. (A single-vertex virtual SELF-edge does not
    // form a cycle unit today — pre-existing scheduler behavior, identical
    // under Static — so the pair shape is the canonical G12 case.)
    let mut engine = runtime_engine();
    set_value(
        &mut engine,
        "Sheet1",
        1,
        4,
        LiteralValue::Text("B1".to_string()),
    );
    set_formula(&mut engine, "Sheet1", 1, 1, "=INDIRECT(D1)+1");
    set_formula(&mut engine, "Sheet1", 1, 2, "=A1+1");
    engine.evaluate_all().unwrap();
    assert!(is_circ(&engine, "Sheet1", 1, 1));
    assert!(is_circ(&engine, "Sheet1", 1, 2));

    // Re-point the dynamic ref: the outer replan loop drops the virtual
    // edge and both cells evaluate normally.
    set_value(&mut engine, "Sheet1", 3, 1, LiteralValue::Number(10.0)); // A3
    set_value(
        &mut engine,
        "Sheet1",
        1,
        4,
        LiteralValue::Text("A3".to_string()),
    );
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 1, 1), 11.0);
    assert_eq!(num(&engine, "Sheet1", 1, 2), 12.0);
}

#[test]
fn indirect_in_untaken_branch_is_phantom() {
    // The virtual-dep builder registers INDIRECT targets statically, so the
    // self-edge exists in the schedule; at runtime the branch never executes
    // and the SCC is phantom.
    let mut engine = runtime_engine();
    set_value(
        &mut engine,
        "Sheet1",
        1,
        4,
        LiteralValue::Text("A1".to_string()),
    );
    set_formula(&mut engine, "Sheet1", 1, 1, "=IF(TRUE,1,INDIRECT(D1))");
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 1, 1), 1.0);
}

/* ───────────────── recalc-plan dirty quirk under Runtime ─────────────── */

#[test]
fn recalc_plan_skips_clean_cycles_and_evaluates_dirty_ones_whole() {
    let mut engine = runtime_engine();
    build_99_pair(&mut engine, true);
    set_formula(&mut engine, "Sheet1", 1, 5, "=1+1"); // unrelated formula E1

    let mut plan = engine.build_recalc_plan().unwrap();
    engine.evaluate_recalc_plan(&plan).unwrap();
    assert_eq!(num(&engine, "Sheet1", 2, 1), 555.0);
    assert_eq!(engine.last_cycle_telemetry().static_sccs, 1);

    // Dirty only the unrelated formula: the clean SCC must be skipped
    // entirely (values stand, no task runs).
    set_formula(&mut engine, "Sheet1", 1, 5, "=2+2");
    let stale = engine.evaluate_recalc_plan(&plan).unwrap_err();
    assert!(matches!(
        stale.extra(),
        formualizer_common::ExcelErrorExtra::PlanStale {
            reason: formualizer_common::PlanStaleReason::Graph
        }
    ));
    plan = engine.build_recalc_plan().unwrap();
    engine.evaluate_recalc_plan(&plan).unwrap();
    assert_eq!(engine.last_cycle_telemetry().static_sccs, 0);
    assert_eq!(num(&engine, "Sheet1", 2, 1), 555.0);
    assert_eq!(num(&engine, "Sheet1", 3, 1), 555.0);

    // Dirty a cycle member (via its guard): the whole SCC evaluates.
    set_value(&mut engine, "Sheet1", 1, 1, LiteralValue::Boolean(false));
    engine.evaluate_recalc_plan(&plan).unwrap();
    assert_eq!(engine.last_cycle_telemetry().static_sccs, 1);
    assert_eq!(num(&engine, "Sheet1", 2, 1), 999.0);
    assert_eq!(num(&engine, "Sheet1", 3, 1), 999.0);
}

/* ──────────────────────── compat & determinism ───────────────────────── */

#[test]
fn static_detection_keeps_stamping_the_99_pair() {
    // Golden dual-mode pin: the only documented diff (spec §8) is values vs
    // #CIRC for the guarded phantom pair, which explicit `Static` still stamps.
    let mut engine = static_engine();
    build_99_pair(&mut engine, true);
    let res = engine.evaluate_all().unwrap();
    assert!(is_circ(&engine, "Sheet1", 2, 1));
    assert!(is_circ(&engine, "Sheet1", 3, 1));
    assert_eq!(res.cycle_errors, 1);
    // Telemetry stays default-zero in Static mode.
    assert_eq!(
        engine.last_cycle_telemetry(),
        &crate::engine::CycleTelemetry::default()
    );
}

#[test]
fn default_detection_is_runtime() {
    // #570: a loop whose reads never happen is calculated by default.
    assert_eq!(CycleConfig::default().detection, CycleDetection::Runtime);
    let mut engine = Engine::new(TestWorkbook::new(), EvalConfig::default());
    build_99_pair(&mut engine, true);
    let res = engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 2, 1), 555.0);
    assert_eq!(num(&engine, "Sheet1", 3, 1), 555.0);
    assert_eq!(res.cycle_errors, 0);
}

#[test]
fn dual_mode_corpus_documented_diffs_only() {
    // For each scenario: build identically under both modes; live cycles
    // must be #CIRC in both, phantoms differ exactly as documented.
    type Builder = fn(&mut Engine<TestWorkbook>);
    type Scenario = (Builder, &'static [(u32, u32)], &'static [(u32, u32, f64)]);
    let scenarios: Vec<Scenario> = vec![
        // (build, circ-in-both, runtime-values)
        (
            |e| {
                set_value(e, "Sheet1", 1, 7, LiteralValue::Boolean(true));
                set_value(e, "Sheet1", 1, 2, LiteralValue::Number(1.0));
                set_formula(e, "Sheet1", 5, 1, "=IF(G1,5,SUM(B1:B10))");
                set_formula(e, "Sheet1", 5, 2, "=A5");
            },
            &[][..],
            &[(5, 1, 5.0), (5, 2, 5.0)][..],
        ),
        (
            |e| build_99_pair(e, true),
            &[][..],
            &[(2, 1, 555.0), (3, 1, 555.0)][..],
        ),
        (
            |e| {
                set_formula(e, "Sheet1", 1, 1, "=B1+1");
                set_formula(e, "Sheet1", 1, 2, "=A1+1");
            },
            &[(1, 1), (1, 2)][..],
            &[][..],
        ),
    ];

    for (build, circ_both, runtime_values) in scenarios {
        let mut st = static_engine();
        build(&mut st);
        st.evaluate_all().unwrap();
        let mut rt = runtime_engine();
        build(&mut rt);
        rt.evaluate_all().unwrap();

        for &(r, c) in circ_both {
            assert!(is_circ(&st, "Sheet1", r, c), "static r{r}c{c}");
            assert!(is_circ(&rt, "Sheet1", r, c), "runtime r{r}c{c}");
        }
        for &(r, c, v) in runtime_values {
            assert!(
                is_circ(&st, "Sheet1", r, c),
                "static stamps phantoms r{r}c{c}"
            );
            assert_eq!(num(&rt, "Sheet1", r, c), v, "runtime value r{r}c{c}");
        }
    }
}

#[test]
fn deterministic_across_thread_counts_and_repeats() {
    fn build_and_run(threads: usize) -> (Vec<Option<LiteralValue>>, crate::engine::CycleTelemetry) {
        let cfg = EvalConfig {
            max_threads: Some(threads),
            enable_parallel: threads > 1,
            ..runtime_cfg()
        };
        let mut engine = Engine::new(TestWorkbook::new(), cfg);
        // Mixed workbook: phantom pair + live pair + blast-radius ring +
        // downstream readers.
        build_99_pair(&mut engine, true);
        set_formula(&mut engine, "Sheet1", 1, 2, "=B2+1");
        set_formula(&mut engine, "Sheet1", 2, 2, "=B1+1");
        for r in 1..=10u32 {
            let f = match r {
                5 => "=IF(TRUE,C6,C6)".to_string(),
                6 => "=IF(TRUE,C5,C7)".to_string(),
                10 => "=IF(TRUE,100,C1)".to_string(),
                _ => format!("=IF(TRUE,{},C{})", r * 10, r + 1),
            };
            set_formula(&mut engine, "Sheet1", r, 3, &f);
        }
        set_formula(&mut engine, "Sheet1", 1, 4, "=A2+C1"); // downstream
        engine.evaluate_all().unwrap();

        let mut values = Vec::new();
        for r in 1..=10u32 {
            for c in 1..=4u32 {
                values.push(engine.get_cell_value("Sheet1", r, c));
            }
        }
        let mut telemetry = engine.last_cycle_telemetry().clone();
        telemetry.elapsed_ms = 0; // wall clock is the only nondeterministic field
        (values, telemetry)
    }

    let baseline = build_and_run(1);
    for threads in [1usize, 2, 8] {
        for run in 0..2 {
            let out = build_and_run(threads);
            assert_eq!(out, baseline, "threads={threads} run={run}");
        }
    }
}

/* ──────────────── journaled-effects site under Runtime ───────────────── */

#[test]
fn evaluate_all_logged_handles_runtime_cycles_directly() {
    use crate::engine::ChangeLog;

    // Phantom and live cycles through the ChangeLog-threaded path produce
    // identical results to plain evaluate_all (the journal only ever records
    // spill events, which SCC tasks never produce).
    let mut engine = runtime_engine();
    build_99_pair(&mut engine, true);
    set_formula(&mut engine, "Sheet1", 1, 2, "=B2+1");
    set_formula(&mut engine, "Sheet1", 2, 2, "=B1+1");
    let mut log = ChangeLog::new();
    let res = engine.evaluate_all_logged(&mut log).unwrap();
    assert_eq!(num(&engine, "Sheet1", 2, 1), 555.0);
    assert_eq!(num(&engine, "Sheet1", 3, 1), 555.0);
    assert!(is_circ(&engine, "Sheet1", 1, 2));
    assert!(is_circ(&engine, "Sheet1", 2, 2));
    assert_eq!(res.cycle_errors, 1);
}

/* ──────────────── 1×1 array results inside an SCC are scalars ──────────── */

fn define_single_cell_flag(engine: &mut Engine<TestWorkbook>, sheet: &str) {
    let sheet_id = engine.sheet_id(sheet).unwrap();
    let cell = CellRef::new(sheet_id, Coord::from_excel(1, 1, true, true));
    engine
        .define_name(
            "Flag",
            NamedDefinition::Range(RangeRef::new(cell, cell)),
            NameScope::Workbook,
        )
        .unwrap();
}

#[test]
fn single_cell_name_condition_in_phantom_scc_is_scalar() {
    let mut engine = runtime_engine();
    engine.add_sheet("S").unwrap();
    set_value(&mut engine, "S", 1, 1, LiteralValue::Boolean(false));
    define_single_cell_flag(&mut engine, "S");
    set_formula(&mut engine, "S", 2, 1, "=IF(TRUE,5,B2)");
    set_formula(&mut engine, "S", 2, 2, "=IF(Flag,1,365)+A2*0");
    let res = engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "S", 2, 2), 365.0);
    assert_eq!(num(&engine, "S", 2, 1), 5.0);
    assert_eq!(res.cycle_errors, 0);
    let t = engine.last_cycle_telemetry();
    assert_eq!(t.phantom_sccs, 1);
    assert_eq!(t.circ_cells_stamped, 0);

    // Warm recalcs after editing the name's cell.
    set_value(&mut engine, "S", 1, 1, LiteralValue::Boolean(true));
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "S", 2, 2), 1.0);
    set_value(&mut engine, "S", 1, 1, LiteralValue::Boolean(false));
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "S", 2, 2), 365.0);
    assert_eq!(engine.last_cycle_telemetry().circ_cells_stamped, 0);
}

/// Test-only function returning its argument wrapped in a 1×1 array, so the
/// SCC path sees a genuine `LiteralValue::Array` with a single cell.
#[derive(Debug)]
struct OneByOne;

impl crate::function::Function for OneByOne {
    fn name(&self) -> &'static str {
        "ONEBYONE"
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [crate::traits::ArgumentHandle<'a, 'b>],
        _ctx: &dyn crate::traits::FunctionContext<'b>,
    ) -> Result<crate::traits::CalcValue<'b>, formualizer_common::ExcelError> {
        let value = match args.first() {
            Some(arg) => arg.value()?.into_literal(),
            None => LiteralValue::Empty,
        };
        Ok(crate::traits::CalcValue::Scalar(LiteralValue::Array(vec![
            vec![value],
        ])))
    }
}

fn one_by_one_engine() -> Engine<TestWorkbook> {
    Engine::new(
        TestWorkbook::new().with_function(Arc::new(OneByOne)),
        runtime_cfg(),
    )
}

#[test]
fn single_cell_array_result_in_phantom_scc_unwraps_to_scalar() {
    let mut engine = one_by_one_engine();
    set_formula(&mut engine, "Sheet1", 1, 1, "=IF(TRUE,5,B1)");
    set_formula(&mut engine, "Sheet1", 1, 2, "=ONEBYONE(7+A1*0)");
    let res = engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 1, 2), 7.0);
    assert_eq!(res.cycle_errors, 0);
    assert_eq!(engine.last_cycle_telemetry().phantom_sccs, 1);
    assert_eq!(engine.last_cycle_telemetry().circ_cells_stamped, 0);

    // Warm recalc keeps the scalar.
    set_formula(&mut engine, "Sheet1", 1, 1, "=IF(TRUE,6,B1)");
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 1, 2), 7.0);
    assert_eq!(engine.last_cycle_telemetry().circ_cells_stamped, 0);
}

#[test]
fn existing_single_cell_array_anchor_joining_scc_is_evaluated() {
    let mut engine = one_by_one_engine();
    // Prime outside any cycle: B1 becomes a 1×1 array anchor.
    set_value(&mut engine, "Sheet1", 1, 3, LiteralValue::Number(4.0));
    set_formula(&mut engine, "Sheet1", 1, 2, "=ONEBYONE(C1)");
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 1, 2), 4.0);
    let b1 = engine
        .graph
        .get_vertex_id_for_address(&engine.graph.make_cell_ref("Sheet1", 1, 2))
        .unwrap();
    assert_eq!(
        engine
            .graph
            .spill_cells_for_anchor(b1)
            .map(<[CellRef]>::len),
        Some(1),
        "precondition: B1 is a single-cell array anchor"
    );

    // Guarded phantom SCC {B1, C1}: the 1-cell anchor must not be pre-stamped.
    set_formula(&mut engine, "Sheet1", 1, 3, "=IF(TRUE,9,B1)");
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 1, 2), 9.0);
    assert_eq!(num(&engine, "Sheet1", 1, 3), 9.0);
    assert_eq!(engine.last_cycle_telemetry().circ_cells_stamped, 0);

    // Warm recalc.
    set_formula(&mut engine, "Sheet1", 1, 3, "=IF(TRUE,11,B1)");
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 1, 2), 11.0);
    assert_eq!(engine.last_cycle_telemetry().circ_cells_stamped, 0);
}

#[test]
fn multi_cell_array_result_in_phantom_scc_is_still_circ() {
    let mut engine = runtime_engine();
    set_formula(&mut engine, "Sheet1", 1, 1, "=IF(TRUE,5,B1)");
    set_formula(&mut engine, "Sheet1", 1, 2, "=SEQUENCE(2)+A1*0");
    engine.evaluate_all().unwrap();
    assert!(is_circ(&engine, "Sheet1", 1, 2));
    assert_eq!(num(&engine, "Sheet1", 1, 1), 5.0);
}

#[test]
fn if_with_single_cell_range_condition_is_scalar() {
    let mut engine = runtime_engine();
    set_value(&mut engine, "Sheet1", 1, 3, LiteralValue::Boolean(false));
    set_formula(&mut engine, "Sheet1", 1, 2, "=IF(C1:C1,1,365)");
    set_formula(&mut engine, "Sheet1", 2, 2, "=IF(C1:C2,1,365)");
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 1, 2), 365.0);
    let b1 = engine
        .graph
        .get_vertex_id_for_address(&engine.graph.make_cell_ref("Sheet1", 1, 2))
        .unwrap();
    assert!(
        !engine.graph.is_spill_anchor(b1),
        "a single-cell condition must not produce an array result"
    );
    // A multi-cell condition still selects elementwise and spills.
    assert_eq!(num(&engine, "Sheet1", 2, 2), 365.0);
    assert_eq!(num(&engine, "Sheet1", 3, 2), 365.0);
}

#[test]
fn single_cell_array_in_scc_preserves_spill_identity_cold_warm_and_clears_on_scalar() {
    // Cold: B1 is in a phantom SCC from the start and produces a 1×1 array.
    let mut cold = one_by_one_engine();
    set_value(&mut cold, "Sheet1", 1, 4, LiteralValue::Boolean(true)); // D1 = array mode
    set_formula(&mut cold, "Sheet1", 1, 1, "=IF(TRUE,5,B1)");
    set_formula(
        &mut cold,
        "Sheet1",
        1,
        2,
        "=IF(D1,ONEBYONE(42+A1*0),7+A1*0)",
    );
    set_formula(&mut cold, "Sheet1", 1, 3, "=SUM(B1#)");
    cold.evaluate_all().unwrap();
    assert_eq!(num(&cold, "Sheet1", 1, 2), 42.0);
    assert_eq!(num(&cold, "Sheet1", 1, 3), 42.0);

    // Warm: B1 first evaluates outside any cycle, then joins the identical phantom SCC.
    let mut warm = one_by_one_engine();
    set_value(&mut warm, "Sheet1", 1, 4, LiteralValue::Boolean(true));
    set_value(&mut warm, "Sheet1", 1, 1, LiteralValue::Number(5.0));
    set_formula(
        &mut warm,
        "Sheet1",
        1,
        2,
        "=IF(D1,ONEBYONE(42+A1*0),7+A1*0)",
    );
    set_formula(&mut warm, "Sheet1", 1, 3, "=SUM(B1#)");
    warm.evaluate_all().unwrap();
    assert_eq!(num(&warm, "Sheet1", 1, 3), 42.0);

    set_formula(&mut warm, "Sheet1", 1, 1, "=IF(TRUE,5,B1)");
    warm.evaluate_all().unwrap();
    assert_eq!(num(&warm, "Sheet1", 1, 2), 42.0);
    assert_eq!(num(&warm, "Sheet1", 1, 3), 42.0);

    // Transitioning B1 from a 1×1 array to a scalar clears its spill registration
    // in both cold and warm graphs so downstream `SUM(B1#)` reports `#REF!`.
    for (label, engine) in [("cold", &mut cold), ("warm", &mut warm)] {
        set_value(engine, "Sheet1", 1, 4, LiteralValue::Boolean(false));
        engine.evaluate_all().unwrap();
        assert_eq!(num(engine, "Sheet1", 1, 2), 7.0, "{label} B1 scalar");
        let b1 = engine
            .graph
            .get_vertex_id_for_address(&engine.graph.make_cell_ref("Sheet1", 1, 2))
            .unwrap();
        assert!(
            !engine.graph.is_spill_anchor(b1),
            "{label}: stale 1×1 spill registration should be cleared on scalar transition"
        );
        match engine.get_cell_value("Sheet1", 1, 3) {
            Some(LiteralValue::Error(e)) => {
                assert_eq!(e.kind, ExcelErrorKind::Ref, "{label} SUM(B1#)")
            }
            other => panic!("{label}: expected #REF! for SUM(B1#), got {other:?}"),
        }
    }
}

#[test]
fn same_value_spill_identity_transition_marks_intra_scc_reader_stale() {
    let mut engine = one_by_one_engine();
    set_value(&mut engine, "Sheet1", 1, 4, LiteralValue::Boolean(true)); // D1 = array mode
    // A1 is ordered before B1 in the phantom SCC and reads B1#.
    set_formula(&mut engine, "Sheet1", 1, 1, "=SUM(B1#)");
    set_formula(
        &mut engine,
        "Sheet1",
        1,
        2,
        "=IF(D1,ONEBYONE(42),42)+IF(FALSE,A1,0)",
    );
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 1, 2), 42.0);
    assert_eq!(num(&engine, "Sheet1", 1, 1), 42.0);

    // Transition 1×1 array(42) -> scalar(42): payload is unchanged, but spill
    // identity changed, so A1 must re-evaluate to `#REF!`.
    set_value(&mut engine, "Sheet1", 1, 4, LiteralValue::Boolean(false));
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 1, 2), 42.0);
    match engine.get_cell_value("Sheet1", 1, 1) {
        Some(LiteralValue::Error(e)) => assert_eq!(e.kind, ExcelErrorKind::Ref),
        other => panic!("expected #REF! after array(42)->scalar(42), got {other:?}"),
    }

    // Transition scalar(42) -> 1×1 array(42): A1 must re-evaluate back to 42.
    set_value(&mut engine, "Sheet1", 1, 4, LiteralValue::Boolean(true));
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 1, 2), 42.0);
    assert_eq!(num(&engine, "Sheet1", 1, 1), 42.0);
}

#[test]
fn single_cell_array_in_phantom_scc_obeys_spill_admission() {
    for table in [false, true] {
        let mut engine = one_by_one_engine();
        let id = engine.add_sheet("S").unwrap();
        if table {
            engine
                .define_table(
                    "Table1",
                    RangeRef::new(
                        CellRef::new(id, Coord::from_excel(1, 2, true, true)),
                        CellRef::new(id, Coord::from_excel(3, 2, true, true)),
                    ),
                    false,
                    vec!["Qty".into()],
                    false,
                )
                .unwrap();
        } else {
            engine.config.spill.max_spill_cells = 0;
        }
        set_formula(&mut engine, "S", 1, 1, "=IF(TRUE,5,B1)");
        set_formula(&mut engine, "S", 1, 2, "=ONEBYONE(42+A1*0)");
        set_formula(&mut engine, "S", 1, 3, "=SUM(B1#)");
        engine.evaluate_all().unwrap();
        assert_eq!(num(&engine, "S", 1, 1), 5.0);
        for (col, kind) in [(2, ExcelErrorKind::Spill), (3, ExcelErrorKind::Ref)] {
            assert!(matches!(
                engine.get_cell_value("S", 1, col),
                Some(LiteralValue::Error(e)) if e.kind == kind
            ));
        }
    }
}

#[test]
fn iteration_waits_for_single_cell_spill_identity_to_stabilize() {
    for (formula, ends_as_array) in [
        ("=IF(C1>=2,42,MODE.MULT(42,42))", false),
        ("=IF(C1>=2,MODE.MULT(42,42),42)", true),
    ] {
        for cap in [3, 10] {
            let cfg = runtime_cfg().with_cycle(CycleConfig::iterate(cap, 0.001));
            let mut engine = Engine::new(TestWorkbook::new(), cfg);
            set_formula(&mut engine, "Sheet1", 1, 1, "=SUM(B1#)");
            set_formula(&mut engine, "Sheet1", 1, 2, formula);
            set_formula(
                &mut engine,
                "Sheet1",
                1,
                3,
                "=IF(C1>=2,2,C1+1)+IF(ISERROR(A1),0,0)",
            );
            set_formula(&mut engine, "Sheet1", 1, 4, "=SUM(B1#)");

            // Pass 3 changes B1's spill identity after A1 read it, with all
            // scalar values unchanged. Pass 4 repairs A1 and pass 5 confirms.
            engine.evaluate_all().unwrap();
            let t = engine.last_cycle_telemetry();
            if cap == 3 {
                assert_eq!(t.settle_passes_total, 3);
                assert_eq!(t.capped_sccs, 1);
                assert_eq!(t.converged_sccs, 0);
                engine.evaluate_all().unwrap();
            } else {
                assert_eq!(t.settle_passes_total, 5);
                assert_eq!(t.converged_sccs, 1);
                assert_eq!(t.capped_sccs, 0);
            }
            assert_eq!(num(&engine, "Sheet1", 1, 2), 42.0);
            for col in [1, 4] {
                if ends_as_array {
                    assert_eq!(num(&engine, "Sheet1", 1, col), 42.0);
                } else {
                    assert!(matches!(
                        engine.get_cell_value("Sheet1", 1, col),
                        Some(LiteralValue::Error(e)) if e.kind == ExcelErrorKind::Ref
                    ));
                }
            }
        }
    }
}

#[test]
fn acyclic_sweep_propagates_through_forward_readers_in_one_settle() {
    // All cells are in one static ring. Only the first reads a cell that
    // has yet to run, but its correction must reach every subsequent reader.
    let mut engine = runtime_engine();
    set_formula(&mut engine, "Sheet1", 1, 1, "=A64+1");
    for row in 2..64 {
        set_formula(&mut engine, "Sheet1", row, 1, &format!("=A{}+1", row - 1));
    }
    set_formula(&mut engine, "Sheet1", 64, 1, "=IF(TRUE,1,A63)");
    engine.evaluate_all().unwrap();
    assert_eq!(num(&engine, "Sheet1", 63, 1), 64.0);
    let t = engine.last_cycle_telemetry();
    assert_eq!(t.phantom_sccs, 1);
    // A1 waits for A64 once; every other member runs exactly once.
    assert_eq!(t.max_passes_single_scc, 1);
    assert_eq!(t.member_evaluations, 65);
}

fn check_settle_paths(formulas: &[&str], target: u32, expected: &[Option<f64>]) {
    let order: Vec<usize> = (0..formulas.len()).collect();
    check_settle_paths_in_order(formulas, &order, target, expected);
}

/// Golden check over every install order (the maintainer's permutation run).
fn check_settle_paths_all_orders(formulas: &[&str], target: u32, expected: &[Option<f64>]) {
    fn permute(k: usize, order: &mut Vec<usize>, out: &mut Vec<Vec<usize>>) {
        if k == order.len() {
            out.push(order.clone());
            return;
        }
        for i in k..order.len() {
            order.swap(k, i);
            permute(k + 1, order, out);
            order.swap(k, i);
        }
    }
    let mut orders = Vec::new();
    permute(0, &mut (0..formulas.len()).collect(), &mut orders);
    for order in orders {
        check_settle_paths_in_order(formulas, &order, target, expected);
    }
}

fn check_settle_paths_in_order(
    formulas: &[&str],
    order: &[usize],
    target: u32,
    expected: &[Option<f64>],
) {
    use crate::engine::{EvaluationProgress, EvaluationStop};
    use std::time::Duration;

    #[derive(Debug)]
    struct UnexpectedCall(Arc<AtomicBool>);
    impl crate::function::Function for UnexpectedCall {
        fn name(&self) -> &'static str {
            "UNEXPECTED_CALL"
        }
        fn caps(&self) -> crate::function::FnCaps {
            use crate::function::FnCaps;
            FnCaps::PURE | FnCaps::RETURNS_REFERENCE
        }
        fn eval_reference<'a, 'b, 'c>(
            &self,
            _args: &'c [crate::traits::ArgumentHandle<'a, 'b>],
            _ctx: &dyn crate::traits::FunctionContext<'b>,
        ) -> Option<Result<formualizer_parse::parser::ReferenceType, formualizer_common::ExcelError>>
        {
            self.0.store(true, Ordering::Relaxed);
            None
        }
        fn eval<'a, 'b, 'c>(
            &self,
            _args: &'c [crate::traits::ArgumentHandle<'a, 'b>],
            _ctx: &dyn crate::traits::FunctionContext<'b>,
        ) -> Result<crate::traits::CalcValue<'b>, formualizer_common::ExcelError> {
            self.0.store(true, Ordering::Relaxed);
            Ok(crate::traits::CalcValue::Scalar(LiteralValue::Int(2)))
        }
    }

    let called = Arc::new(AtomicBool::new(false));
    let build = || {
        let workbook = TestWorkbook::new().with_function(Arc::new(UnexpectedCall(called.clone())));
        let mut engine = Engine::new(workbook, runtime_cfg());
        for &row in order {
            set_formula(&mut engine, "Sheet1", row as u32 + 1, 1, formulas[row]);
        }
        engine
    };
    let check = |engine: &Engine<TestWorkbook>, mode: &str| {
        let mode = &format!("{mode} (install order {order:?})");
        assert_eq!(
            engine.last_cycle_telemetry().capped_sccs,
            0,
            "{mode} in {formulas:?}"
        );
        assert!(
            !called.load(Ordering::Relaxed),
            "{mode} called user code in {formulas:?}"
        );
        for (index, &value) in expected.iter().enumerate() {
            let row = index as u32 + 1;
            let actual = if is_circ(engine, "Sheet1", row, 1) {
                None
            } else {
                Some(num(engine, "Sheet1", row, 1))
            };
            assert_eq!(actual, value, "{mode} A{row} in {formulas:?}");
        }
    };
    let mut full = build();
    full.evaluate_all().unwrap();
    check(&full, "full");

    let mut targeted = build();
    targeted.evaluate_cell("Sheet1", target, 1).unwrap();
    check(&targeted, "targeted");

    let mut resumable = build();
    assert!((0..100).any(|_| matches!(
        resumable.evaluate_all_until(EvaluationStop::after(Duration::ZERO)).unwrap(),
        EvaluationProgress::Complete(_)
    )));
    check(&resumable, "resumable");
}

#[test]
fn unsettled_inputs_do_not_commit_spills_or_call_user_functions() {
    let one = Some(1.);
    // A1's correction makes A3 read A2 for the first time. Using A2's
    // provisional zero would either exclude A3 as a spill or call user code.
    for branch in ["SEQUENCE(2)", "UNEXPECTED_CALL()", "SUM(UNEXPECTED_CALL())"] {
        let reader = format!("=IF(A1>0,IF(A2=0,{branch},1),1)");
        for (guard, fallback) in [
            ("=IF(A4>0,1,0)", "=IFERROR(A3+0,99)"),
            (
                "=IF(A4>0,1,0)",
                "=IFERROR(IF(TRUE,A3+0,UNEXPECTED_CALL()),99)",
            ),
            ("=IF(A4>0,1,0)", "=IFERROR(A3+0,UNEXPECTED_CALL())"),
            ("=A4+0", "=IFERROR(A3+A3,99)"),
            ("=A4+0", "=IFERROR(SUM(A3:A3)+0,99)"),
        ] {
            check_settle_paths(
                &[guard, fallback, &reader, "=IF(TRUE,1,A2)"],
                2,
                &[one, None, None, one],
            );
        }
        // Both readers can also be stale at the start of the sweep.
        for first in ["=IFERROR(A2+0,99)", "=IFERROR(A2+0,UNEXPECTED_CALL())"] {
            check_settle_paths(
                &[
                    first,
                    &format!("=IF(A3>0,IF(A1=0,{branch},1),1)"),
                    "=IF(TRUE,1,A1)",
                ],
                1,
                &[None, None, one],
            );
        }
    }
    // A scalar from a new edge can also leak into a callback in A2.
    check_settle_paths(
        &[
            "=IF(A4>0,1,0)",
            "=IF(A3=2,UNEXPECTED_CALL(),A3+0)",
            "=IF(A1>0,IF(A2=0,2,1),1)",
            "=IF(TRUE,1,A2)",
        ],
        2,
        &[one, None, None, one],
    );
    // A4 is itself a transitive reader of A1. Refreshing A1 alone
    // would leave A4 at zero when the branch in A2 opens.
    check_settle_paths(
        &[
            "=IFERROR(A2+0,99)",
            "=IF(A3>0,IF(A4=0,UNEXPECTED_CALL(),1),1)",
            "=IF(A5>0,1,0)",
            r#"=IFERROR(INDIRECT("A1")+0,99)"#,
            "=IF(TRUE,1,A4)",
        ],
        4,
        &[None, None, one, None, one],
    );
}

#[test]
fn provisional_array_keeps_its_inputs_until_they_settle() {
    // A1 already opens the branch in pass one, before A2 is current.
    let one = Some(1.);
    check_settle_paths(
        &[
            "=IF(TRUE,1,A2)",
            "=IFERROR(A3+0,99)",
            "=IF(A1>0,IF(A2=0,SEQUENCE(2),1),1)",
        ],
        2,
        &[one, None, None],
    );
    // A temporary array need not imply a cycle at all.
    check_settle_paths(
        &["=IF(A2=0,SEQUENCE(2),1)", "=IF(TRUE,1,A1)"],
        1,
        &[one, one],
    );
}

#[test]
fn stale_callbacks_finish_within_the_settle_budget() {
    // A formula with a callback in an untaken branch must still
    // refresh before the next wave. Otherwise this chain hits the cap.
    check_settle_paths(
        &[
            "=SUM(A4)+1",
            "=SUM(A1)+1",
            "=SUM(A2)+1",
            "=IF(TRUE,A5+1,UNEXPECTED_CALL())",
            "=IF(TRUE,1,A3)",
        ],
        3,
        &[Some(3.), Some(4.), Some(5.), Some(2.), Some(1.)],
    );
}

#[test]
fn branch_changes_during_settle_reclassify_before_stamping_cycles() {
    let one = Some(1.);
    let two = Some(2.);
    // A2 first reads A4 during the sweep. Only A4's settled value (2)
    // can justify stamping the A2/A3 cycle.
    for (condition, result) in [(1, one), (2, None)] {
        check_settle_paths(
            &[
                "=IF(A5>0,1,0)",
                &format!("=IF(A1>0,IF(A4={condition},A3,1),1)"),
                "=A2",
                "=IF(A5>0,2,1)",
                "=IF(TRUE,1,A3)",
            ],
            3,
            &[one, result, result, two, one],
        );
    }
    // A1 and A4 are both due. A1 first sees A4's old value in this
    // pass, so the apparent cycle with A3 must wait for that read.
    check_settle_paths(
        &[
            "=IF(A2=1,IF(A4=1,A3,1),1)",
            "=IF(A5=1,1,0)",
            "=A1",
            "=IF(A5=1,2,1)",
            "=IF(TRUE,1,A3)",
        ],
        3,
        &[one, one, one, two, one],
    );
    // A new backward edge can also invalidate the reader's predecessor.
    check_settle_paths(
        &[
            "=IF(A5>0,A4,0)",
            "=IF(A1=1,A3,1)",
            "=A2",
            "=IF(A5>0,2,1)",
            "=IF(TRUE,1,A3)",
        ],
        3,
        &[two, one, one, two, one],
    );
    // A second predecessor can schedule A3 while A1 still depends on A5.
    check_settle_paths(
        &[
            "=IF(A6>0,A5,0)",
            "=IF(A6>0,1,0)",
            "=IF(A1+A2=2,A4,1)",
            "=A3",
            "=IF(A6>0,2,1)",
            "=IF(TRUE,1,A4)",
        ],
        4,
        &[two, one, one, one, two, one],
    );
    // The guard can also read a provisional value in the first pass.
    check_settle_paths(
        &["=IF(A3>0,1,A2)", "=A1", "=IF(TRUE,1,A2)"],
        2,
        &[one, one, one],
    );
    // A1 read A2 before it became 1. Once A3 breaks the apparent
    // cycle, A2 still returns 1, so a last-pass change flag loses A1.
    check_settle_paths(
        &["=A2", "=IF(A3=1,1,IF(A1=2,2,1))", "=IF(TRUE,1,A2)"],
        1,
        &[one, one, one],
    );
}

#[test]
fn cancellation_stops_transitive_settle_at_the_signalling_reader() {
    use crate::engine::{CancelToken, EvaluationProgress, EvaluationStop, StopReason};
    use crate::function::{FnCaps, Function};
    use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
    use std::sync::atomic::AtomicUsize;

    #[derive(Debug)]
    struct CancelChangedReader {
        changed_calls: Arc<AtomicUsize>,
        cancel: CancelToken,
        stop_at: usize,
    }
    impl Function for CancelChangedReader {
        fn name(&self) -> &'static str {
            "CANCEL_CHANGED_READER"
        }
        fn caps(&self) -> FnCaps {
            FnCaps::empty()
        }
        fn eval<'a, 'b, 'c>(
            &self,
            args: &'c [ArgumentHandle<'a, 'b>],
            _ctx: &dyn FunctionContext<'b>,
        ) -> Result<CalcValue<'b>, formualizer_common::ExcelError> {
            let value = args[0].value()?.into_literal();
            if crate::coercion::to_number_strict(&value)? > 0.
                && self.changed_calls.fetch_add(1, Ordering::Relaxed) + 1 == self.stop_at
            {
                self.cancel.cancel();
            }
            Ok(CalcValue::Scalar(value))
        }
    }

    let build = |stop_at| {
        let changed_calls = Arc::new(AtomicUsize::new(0));
        let cancel = CancelToken::new();
        let workbook = TestWorkbook::new().with_function(Arc::new(CancelChangedReader {
            changed_calls: changed_calls.clone(),
            cancel: cancel.clone(),
            stop_at,
        }));
        let mut engine = Engine::new(workbook, runtime_cfg());
        // All 127 readers see zero on pass one. A128 then changes to one.
        for row in 1..128 {
            let input = if row == 1 { 128 } else { row - 1 };
            set_formula(
                &mut engine,
                "Sheet1",
                row,
                1,
                &format!("=CANCEL_CHANGED_READER(A{input}+0)"),
            );
        }
        set_formula(&mut engine, "Sheet1", 128, 1, "=IF(TRUE,1,A127)");
        (engine, cancel, changed_calls)
    };
    let check = |engine: &Engine<TestWorkbook>| {
        for row in 1..=128 {
            assert_eq!(num(engine, "Sheet1", row, 1), 1.);
        }
    };

    for stop_at in [1, 64, 127] {
        let (mut full, cancel, calls) = build(stop_at);
        let err = full.evaluate_all_cancellable(cancel).unwrap_err();
        assert_eq!(err.kind, ExcelErrorKind::Cancelled);
        assert_eq!(calls.load(Ordering::Relaxed), stop_at);
        full.evaluate_all().unwrap();
        check(&full);

        let (mut targeted, cancel, calls) = build(stop_at);
        let err = targeted
            .evaluate_until_cancellable(&["A127"], cancel)
            .unwrap_err();
        assert_eq!(err.kind, ExcelErrorKind::Cancelled);
        assert_eq!(calls.load(Ordering::Relaxed), stop_at);
        targeted.evaluate_cell("Sheet1", 127, 1).unwrap();
        check(&targeted);

        let (mut resumable, cancel, calls) = build(stop_at);
        let progress = resumable
            .evaluate_all_until(EvaluationStop::cancel(cancel))
            .unwrap();
        assert!(
            matches!(progress, EvaluationProgress::Incomplete(p) if p.reason == StopReason::Cancelled)
        );
        assert_eq!(calls.load(Ordering::Relaxed), stop_at);
        assert!(matches!(
            resumable
                .evaluate_all_until(EvaluationStop::none())
                .unwrap(),
            EvaluationProgress::Complete(_)
        ));
        check(&resumable);
    }
}

#[test]
fn golden_guards_wait_for_settled_upstream_inputs() {
    // Maintainer case (B1 replaced by a constant): the active chain is
    // A3 -> A1 -> A5 -> A2 -> A4. A5's guard must see the settled A1.
    check_settle_paths_all_orders(
        &[
            "=IF(A3>0,A3+1,A2)",
            "=IF(A3>0,IF(A5>2,A5+1,A4),0)",
            "=IF(TRUE,1,A4)",
            "=A2+1",
            "=IF(A1>1,A1+1,A4)",
        ],
        4,
        &[Some(2.), Some(4.), Some(1.), Some(5.), Some(3.)],
    );
    // Genuine-cycle control: A5 now reads A4, closing A2 -> A5 -> A4 -> A2.
    check_settle_paths_all_orders(
        &[
            "=IF(A3>0,A3+1,A2)",
            "=IF(A3>0,IF(A5>2,A5+1,A4),0)",
            "=IF(TRUE,1,A4)",
            "=A2+1",
            "=IF(A1>5,A1+1,A4)",
        ],
        4,
        &[Some(2.), None, Some(1.), None, None],
    );
}

#[test]
fn golden_overlapping_cycles_stamp_every_participant() {
    // A1 reads both A2 and A3; A2 and A3 both read A1. The verdict must not
    // depend on which operand A1 reads first.
    for first in ["=A2+A3", "=A3+A2"] {
        check_settle_paths_all_orders(&[first, "=A1", "=IFERROR(A1,5)"], 3, &[None, None, None]);
    }
}

#[test]
fn golden_range_reads_over_unsettled_members() {
    // SUM reads two members that settle only after A4.
    check_settle_paths_all_orders(
        &[
            "=SUM(A2:A3)",
            "=IF(A4>0,1,A1)",
            "=IF(A4>0,2,A1)",
            "=IF(TRUE,1,A1)",
        ],
        1,
        &[Some(3.), Some(1.), Some(2.), Some(1.)],
    );
    // Control: A2 really reads A1, so A1 and A2 form a live cycle.
    check_settle_paths_all_orders(
        &[
            "=SUM(A2:A3)",
            "=IF(A4>5,1,A1)",
            "=IF(A4>0,2,A1)",
            "=IF(TRUE,1,A1)",
        ],
        1,
        &[None, None, Some(2.), Some(1.)],
    );
}

#[test]
fn range_reader_batches_unsettled_members_after_input_edit() {
    // Exercise both the inline scan and the rectangle index. Every back
    // edge to A1 is in an untaken branch, so only SUM needs a retry.
    for members in [4u32, 1_000] {
        let mut engine = runtime_engine();
        set_formula(
            &mut engine,
            "Sheet1",
            1,
            1,
            &format!("=SUM(A2:A{})", members + 1),
        );
        for row in 2..=members + 1 {
            set_formula(&mut engine, "Sheet1", row, 1, "=IF(TRUE,E1,A1)");
        }

        for input in [1.0, 3.0] {
            set_value(&mut engine, "Sheet1", 1, 5, LiteralValue::Number(input));
            let result = engine.evaluate_all().unwrap();
            assert_eq!(num(&engine, "Sheet1", 1, 1), input * members as f64);
            assert_eq!(result.cycle_errors, 0);
            let t = engine.last_cycle_telemetry();
            assert_eq!(t.phantom_sccs, 1);
            assert_eq!(t.members_evaluated, members as usize + 1);
            assert_eq!(
                t.member_evaluations,
                members as usize + 2,
                "SUM should run twice for {members} members, E1={input}"
            );
        }
    }
}

#[test]
fn range_reader_batches_only_the_blocking_read() {
    // Visiting A2 settles queued A3. The provisional zero sum would also
    // read A4, but that branch is dead once the range has settled.
    check_settle_paths_all_orders(
        &["=IF(SUM(A2:A3)>0,1,A4)", "=A3+1", "=IF(TRUE,1,A1)", "=A1+1"],
        1,
        &[Some(1.), Some(2.), Some(1.), Some(2.)],
    );
    // A real back edge in the last queued input must not stamp its sibling.
    check_settle_paths_all_orders(
        &["=SUM(A2:A3)", "=IF(TRUE,1,A1)", "=IFERROR(A1,7)"],
        1,
        &[None, Some(1.), None],
    );
}

#[test]
fn golden_reader_of_a_live_cycle_propagates_circ() {
    // A3 is in the static SCC only through an untaken branch of A1; it
    // reads the live A1/A2 cycle and must receive #CIRC! without joining it.
    check_settle_paths_all_orders(
        &["=IF(FALSE,A3,A2)", "=A1", "=A1+1"],
        3,
        &[None, None, None],
    );
}

#[test]
fn golden_lazy_input_discovered_mid_chain() {
    // #820 five-cell case: A2 first reads A4 only once A1 is settled.
    for (condition, result) in [(1, Some(1.)), (2, None)] {
        check_settle_paths_all_orders(
            &[
                "=IF(A5>0,1,0)",
                &format!("=IF(A1>0,IF(A4={condition},A3,1),1)"),
                "=A2",
                "=IF(A5>0,2,1)",
                "=IF(TRUE,1,A3)",
            ],
            3,
            &[Some(1.), result, result, Some(2.), Some(1.)],
        );
    }
}

/// Timing probe for large runtime SCCs. Run in release:
/// `cargo test --release -p formualizer-eval --lib -- --ignored scc_ring_timing --nocapture`
#[test]
#[ignore]
fn scc_ring_timing() {
    use std::time::Instant;
    const N: u32 = 20_000;
    // (name, formula for row r; row N closes the ring through a guard on B1)
    type Shape = (&'static str, fn(u32) -> String);
    let shapes: [Shape; 4] = [
        ("forward_phantom", |r| match r {
            1 => format!("=A{N}+1"),
            N => format!("=IF(B1>0,B1,A{})", N - 1),
            _ => format!("=A{}+1", r - 1),
        }),
        ("reverse_phantom", |r| match r {
            N => "=IF(B1>0,B1,A1)".to_string(),
            _ => format!("=A{}+1", r + 1),
        }),
        ("forward_live", |r| match r {
            1 => format!("=A{N}+1"),
            N => format!("=IF(B1>5,B1,A{})", N - 1),
            _ => format!("=A{}+1", r - 1),
        }),
        ("guarded_fanin", |r| match r {
            // Each member reads a range over its successors once B1 opens it.
            N => "=IF(B1>0,B1,A1)".to_string(),
            _ => format!("=IF(B1>0,A{}+B1,SUM(A1:A{N}))", r + 1),
        }),
    ];
    for (name, formula) in shapes {
        let mut cold = Vec::new();
        let mut warm = Vec::new();
        for _ in 0..5 {
            let mut engine = runtime_engine();
            set_value(&mut engine, "Sheet1", 1, 2, LiteralValue::Number(1.0));
            for r in 1..=N {
                set_formula(&mut engine, "Sheet1", r, 1, &formula(r));
            }
            let t = Instant::now();
            engine.evaluate_all().unwrap();
            cold.push(t.elapsed().as_secs_f64() * 1e3);
            set_value(&mut engine, "Sheet1", 1, 2, LiteralValue::Number(2.0));
            let t = Instant::now();
            engine.evaluate_all().unwrap();
            warm.push(t.elapsed().as_secs_f64() * 1e3);
            let tel = engine.last_cycle_telemetry();
            if warm.len() == 1 {
                println!(
                    "{name}: passes={} member_evals={} circ={}",
                    tel.max_passes_single_scc, tel.member_evaluations, tel.circ_cells_stamped
                );
            }
        }
        cold.sort_by(f64::total_cmp);
        warm.sort_by(f64::total_cmp);
        println!(
            "{name}: cold median {:.1} ms ({:.1}-{:.1}), warm median {:.1} ms ({:.1}-{:.1})",
            cold[2], cold[0], cold[4], warm[2], warm[0], warm[4]
        );
    }
}
