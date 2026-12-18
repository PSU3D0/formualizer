//! Synthetic regression coverage for runtime read narrowing of `HLOOKUP` and
//! `VLOOKUP`, acyclic SCC settle scaling, and lookup-index cache safety inside
//! cycle groups.
//!
//! All tests use `CycleDetection::Runtime` and `CyclePolicy::Error` unless
//! noted, across `family_execution` off and on. Interactive `set_cell_formula`
//! and bulk `bulk_set_formulas` ingestion are tested separately because a
//! formula placed directly inside its expanded range is rejected at interactive
//! edit time.
//!
//! Expectations are explicitly labeled where they pin Formualizer baseline
//! behavior (such as the #283 unsorted approximate `#N/A` guard,
//! `INDIRECT("not_a_ref")` returning `#NAME?` via `eval_reference`, or
//! whole-search-axis live edges) rather than independently verified Excel
//! behavior.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::args::{ArgSchema, CoercionPolicy, ShapeKind};
use crate::engine::authority::geom::Rect;
use crate::engine::inspect::{DependentsOptions, Staleness};
use crate::engine::named_range::{NameScope, NamedDefinition};
use crate::engine::{
    CycleConfig, CycleDetection, CyclePolicy, Engine, EvalConfig, EvaluationBudgets,
    EvaluationTarget, WorkResourceBudget,
};
use crate::function::{FnCaps, Function};
use crate::reference::{CellRef, Coord, RangeRef};
use crate::test_workbook::TestWorkbook;
use crate::traits::{ArgumentHandle, CalcValue, FunctionContext};
use formualizer_common::{
    ArgKind, CellAddress, ExcelError, ExcelErrorExtra, ExcelErrorKind, LiteralValue,
    ResourceExhaustionReason,
};
use formualizer_parse::parser::{ReferenceType, parse};

type TestEngine = Engine<TestWorkbook>;

#[derive(Clone, Copy, Debug)]
enum Api {
    Single,
    Bulk,
}

#[derive(Clone, Copy, Debug)]
enum Orientation {
    Horizontal,
    Vertical,
}

const APIS: [Api; 2] = [Api::Single, Api::Bulk];
const FAMILY_MODES: [bool; 2] = [false, true];
const MATCH_MODES: [bool; 2] = [true, false]; // approximate (TRUE) vs exact (FALSE)
const ORIENTATIONS: [Orientation; 2] = [Orientation::Horizontal, Orientation::Vertical];

fn runtime_cfg(family_execution: bool) -> EvalConfig {
    EvalConfig {
        family_execution,
        ..EvalConfig::default()
            .with_cycle(CycleConfig {
                detection: CycleDetection::Runtime,
                policy: CyclePolicy::Error,
            })
            .with_virtual_dep_telemetry(true)
    }
}

fn iterate_cfg(family_execution: bool, max_iterations: u32, max_change: f64) -> EvalConfig {
    EvalConfig {
        family_execution,
        ..EvalConfig::default()
            .with_cycle(CycleConfig::iterate(max_iterations, max_change))
            .with_virtual_dep_telemetry(true)
    }
}

fn runtime_engine(family_execution: bool) -> TestEngine {
    Engine::new(TestWorkbook::new(), runtime_cfg(family_execution))
}

fn iterate_engine(family_execution: bool, max_iterations: u32, max_change: f64) -> TestEngine {
    Engine::new(
        TestWorkbook::new(),
        iterate_cfg(family_execution, max_iterations, max_change),
    )
}

fn set_formulas(
    engine: &mut TestEngine,
    sheet: &str,
    api: Api,
    formulas: &[(u32, u32, String)],
) -> Result<(), ExcelError> {
    match api {
        Api::Single => {
            for (row, col, src) in formulas {
                engine.set_cell_formula(sheet, *row, *col, parse(src).expect("parse formula"))?;
            }
        }
        Api::Bulk => {
            let items = formulas
                .iter()
                .map(|(row, col, src)| (*row, *col, parse(src).expect("parse formula")));
            engine.bulk_set_formulas(sheet, items)?;
        }
    }
    Ok(())
}

fn set_num(engine: &mut TestEngine, sheet: &str, row: u32, col: u32, value: f64) {
    engine
        .set_cell_value(sheet, row, col, LiteralValue::Number(value))
        .expect("set number");
}

fn num(engine: &TestEngine, sheet: &str, row: u32, col: u32) -> f64 {
    match engine.get_cell_value(sheet, row, col) {
        Some(LiteralValue::Number(n)) => n,
        Some(LiteralValue::Int(i)) => i as f64,
        other => panic!("expected number at {sheet}!r{row}c{col}, got {other:?}"),
    }
}

fn is_error_kind(value: Option<LiteralValue>, kind: ExcelErrorKind) -> bool {
    matches!(value, Some(LiteralValue::Error(e)) if e.kind == kind)
}

fn is_circ(engine: &TestEngine, sheet: &str, row: u32, col: u32) -> bool {
    is_error_kind(engine.get_cell_value(sheet, row, col), ExcelErrorKind::Circ)
}

fn col_letters(col_1based: u32) -> String {
    Coord::col_to_letters(col_1based - 1)
}

fn resource_reason(error: &ExcelError) -> Option<ResourceExhaustionReason> {
    match error.extra() {
        ExcelErrorExtra::Resource { detail } => Some(detail.reason),
        _ => None,
    }
}

fn lookup_suffix(approximate: bool) -> &'static str {
    if approximate { "" } else { ",FALSE" }
}

fn wrap_iferror(expr: &str, wrapped: bool) -> String {
    if wrapped {
        format!("=IFERROR({expr},0)")
    } else {
        format!("={expr}")
    }
}

fn assert_phantom_scc_telemetry(engine: &TestEngine, ctx: &str) {
    let t = engine.last_cycle_telemetry();
    assert_eq!(t.static_sccs, 1, "{ctx}: {t:?}");
    assert_eq!(t.phantom_sccs, 1, "{ctx}: {t:?}");
    assert_eq!(t.live_cycles_witnessed, 0, "{ctx}: {t:?}");
    assert_eq!(t.circ_cells_stamped, 0, "{ctx}: {t:?}");
}

fn assert_prior_period_values(
    engine: &TestEngine,
    lookup_sheet: &str,
    result_sheet: &str,
    lookups: [(u32, u32); 3],
    results: [(u32, u32); 3],
    ctx: &str,
) {
    assert_eq!(
        lookups.map(|(r, c)| num(engine, lookup_sheet, r, c)),
        [10.0, 30.0, 70.0],
        "{ctx}: lookups"
    );
    assert_eq!(
        results.map(|(r, c)| num(engine, result_sheet, r, c)),
        [20.0, 60.0, 140.0],
        "{ctx}: results"
    );
}

/// The `(row, col)` cells of the three periods, in period order `1..=3`.
type PeriodCells = [(u32, u32); 3];

/// Shared outside-table previous-period chain for both orientations.
/// Returns `(lookup_cells, result_cells)` in period order `1..=3`.
fn build_period_chain(
    engine: &mut TestEngine,
    orientation: Orientation,
    api: Api,
    approx: bool,
    table_ref: &str,
    table_sheet: &str,
    offset_expr: &str,
) -> (PeriodCells, PeriodCells) {
    let suffix = lookup_suffix(approx);
    let key_prefix = if table_sheet == "Sheet1" {
        String::new()
    } else {
        format!("{table_sheet}!")
    };
    let body_prefix = if table_sheet == "Sheet1" {
        String::new()
    } else {
        "Sheet1!".to_string()
    };

    let (lookup_formulas, result_formulas, lookups, results) = match orientation {
        Orientation::Horizontal => {
            for c in 2..=4u32 {
                set_num(engine, table_sheet, 10, c, f64::from(c - 1));
            }
            let lf: Vec<(u32, u32, String)> = [(2, "B10"), (3, "C10"), (4, "D10")]
                .into_iter()
                .map(|(col, key)| {
                    (
                        2,
                        col,
                        format!(
                            "=IFERROR(HLOOKUP({key_prefix}{key}-{offset_expr},{table_ref},2{suffix}),0)+10"
                        ),
                    )
                })
                .collect();
            let rf: Vec<(u32, u32, String)> = [(2, "B2"), (3, "C2"), (4, "D2")]
                .into_iter()
                .map(|(col, src)| (11, col, format!("={body_prefix}{src}*2")))
                .collect();
            (
                lf,
                rf,
                [(2, 2), (2, 3), (2, 4)],
                [(11, 2), (11, 3), (11, 4)],
            )
        }
        Orientation::Vertical => {
            for r in 2..=4u32 {
                set_num(engine, table_sheet, r, 10, f64::from(r - 1));
            }
            let lf: Vec<(u32, u32, String)> = [(2, "J2"), (3, "J3"), (4, "J4")]
                .into_iter()
                .map(|(row, key)| {
                    (
                        row,
                        2,
                        format!(
                            "=IFERROR(VLOOKUP({key_prefix}{key}-{offset_expr},{table_ref},2{suffix}),0)+10"
                        ),
                    )
                })
                .collect();
            let rf: Vec<(u32, u32, String)> = [(2, "B2"), (3, "B3"), (4, "B4")]
                .into_iter()
                .map(|(row, src)| (row, 11, format!("={body_prefix}{src}*2")))
                .collect();
            (
                lf,
                rf,
                [(2, 2), (3, 2), (4, 2)],
                [(2, 11), (3, 11), (4, 11)],
            )
        }
    };

    if table_sheet == "Sheet1" {
        let mut all = lookup_formulas;
        all.extend(result_formulas);
        set_formulas(engine, "Sheet1", api, &all).unwrap();
    } else {
        set_formulas(engine, "Sheet1", api, &lookup_formulas).unwrap();
        set_formulas(engine, table_sheet, api, &result_formulas).unwrap();
    }
    (lookups, results)
}

/* ────────────────────── 1. H and V phantom cycles ────────────────────── */

/// Shared runner for the original synthetic in-table HLOOKUP fixture
/// (`B1:D1 = 1,2,3`; `B2:D2 = IFERROR(HLOOKUP(X1-1,$B$1:$D$3,3),0)+10`;
/// `B3:D3 = X2*2`) and its transposed VLOOKUP counterpart (`$A$2:$C$4`).
/// Interactive `set_cell_formula` rejects formulas directly inside their
/// expanded range, while bulk ingest evaluates them as one phantom SCC with
/// exact values `10,30,70` / `20,60,140`.
fn run_in_table_bulk_phantom(orientation: Orientation) {
    for family in FAMILY_MODES {
        for approx in MATCH_MODES {
            let mode = format!("{orientation:?}, family={family}, approx={approx}");
            let suffix = lookup_suffix(approx);
            let mut engine = runtime_engine(family);
            let mut interactive = runtime_engine(family);

            let (formulas, lookups, results) = match orientation {
                Orientation::Horizontal => {
                    for c in 2..=4u32 {
                        set_num(&mut engine, "Sheet1", 1, c, f64::from(c - 1));
                        set_num(&mut interactive, "Sheet1", 1, c, f64::from(c - 1));
                    }
                    let f = vec![
                        (
                            2,
                            2,
                            format!("=IFERROR(HLOOKUP(B1-1,$B$1:$D$3,3{suffix}),0)+10"),
                        ),
                        (
                            2,
                            3,
                            format!("=IFERROR(HLOOKUP(C1-1,$B$1:$D$3,3{suffix}),0)+10"),
                        ),
                        (
                            2,
                            4,
                            format!("=IFERROR(HLOOKUP(D1-1,$B$1:$D$3,3{suffix}),0)+10"),
                        ),
                        (3, 2, "=B2*2".to_string()),
                        (3, 3, "=C2*2".to_string()),
                        (3, 4, "=D2*2".to_string()),
                    ];
                    (f, [(2, 2), (2, 3), (2, 4)], [(3, 2), (3, 3), (3, 4)])
                }
                Orientation::Vertical => {
                    for r in 2..=4u32 {
                        set_num(&mut engine, "Sheet1", r, 1, f64::from(r - 1));
                        set_num(&mut interactive, "Sheet1", r, 1, f64::from(r - 1));
                    }
                    let f = vec![
                        (
                            2,
                            2,
                            format!("=IFERROR(VLOOKUP(A2-1,$A$2:$C$4,3{suffix}),0)+10"),
                        ),
                        (
                            3,
                            2,
                            format!("=IFERROR(VLOOKUP(A3-1,$A$2:$C$4,3{suffix}),0)+10"),
                        ),
                        (
                            4,
                            2,
                            format!("=IFERROR(VLOOKUP(A4-1,$A$2:$C$4,3{suffix}),0)+10"),
                        ),
                        (2, 3, "=B2*2".to_string()),
                        (3, 3, "=B3*2".to_string()),
                        (4, 3, "=B4*2".to_string()),
                    ];
                    (f, [(2, 2), (3, 2), (4, 2)], [(2, 3), (3, 3), (4, 3)])
                }
            };

            // Interactive edit-time pin: direct self-covering expanded range -> #CIRC!.
            let err = interactive
                .set_cell_formula("Sheet1", 2, 2, parse(&formulas[0].2).unwrap())
                .expect_err("in-table lookup must be rejected at interactive edit time");
            assert_eq!(err.kind, ExcelErrorKind::Circ, "{mode}");

            // Bulk ingest resolves as one phantom SCC.
            set_formulas(&mut engine, "Sheet1", Api::Bulk, &formulas).unwrap();
            let res = engine.evaluate_all().unwrap();
            assert_eq!(res.cycle_errors, 0, "{mode}");
            assert_prior_period_values(&engine, "Sheet1", "Sheet1", lookups, results, &mode);
            assert_phantom_scc_telemetry(&engine, &mode);
        }
    }
}

#[test]
fn in_table_hlookup_bulk_is_phantom_and_interactive_rejects() {
    run_in_table_bulk_phantom(Orientation::Horizontal);
}

#[test]
fn in_table_vlookup_bulk_is_phantom_and_interactive_rejects() {
    run_in_table_bulk_phantom(Orientation::Vertical);
}

/// Shared runner for the outside-table previous-period chain:
/// interactive and bulk ingestion, approximate and exact match,
/// normal/reversed corners, and cross-sheet bounded tables.
fn run_outside_table_period_chain_phantom(orientation: Orientation) {
    let variants: &[(&str, &str, &str)] = match orientation {
        Orientation::Horizontal => &[
            ("normal", "Sheet1", "$B$10:$D$11"),
            ("reversed", "Sheet1", "$D$11:$B$10"),
            ("cross_sheet", "Data", "Data!$B$10:$D$11"),
        ],
        Orientation::Vertical => &[
            ("normal", "Sheet1", "$J$2:$K$4"),
            ("reversed", "Sheet1", "$K$4:$J$2"),
            ("cross_sheet", "Data", "Data!$J$2:$K$4"),
        ],
    };
    for &(label, table_sheet, table_ref) in variants {
        for api in APIS {
            for family in FAMILY_MODES {
                for approx in MATCH_MODES {
                    let mode = format!(
                        "{orientation:?}/{label}, {api:?}, family={family}, approx={approx}"
                    );
                    let mut engine = runtime_engine(family);
                    if table_sheet != "Sheet1" {
                        engine.add_sheet(table_sheet).unwrap();
                    }
                    let (lookups, results) = build_period_chain(
                        &mut engine,
                        orientation,
                        api,
                        approx,
                        table_ref,
                        table_sheet,
                        "1",
                    );
                    let res = engine.evaluate_all().unwrap();
                    assert_eq!(res.cycle_errors, 0, "{mode}");
                    assert_prior_period_values(
                        &engine,
                        "Sheet1",
                        table_sheet,
                        lookups,
                        results,
                        &mode,
                    );
                    assert_phantom_scc_telemetry(&engine, &mode);
                }
            }
        }
    }
}

#[test]
fn outside_table_period_chain_hlookup_is_phantom() {
    run_outside_table_period_chain_phantom(Orientation::Horizontal);
}

#[test]
fn outside_table_period_chain_vlookup_is_phantom() {
    run_outside_table_period_chain_phantom(Orientation::Vertical);
}

/* ──────────────────── 2. Real cycles and iteration ───────────────────── */

fn assert_real_cycle_error_and_iterate(
    mode: &str,
    expected_converged: f64,
    family: bool,
    setup: impl Fn(&mut TestEngine) -> ((u32, u32), (u32, u32)),
) {
    // Error policy: both cycle members stamped #CIRC!.
    let mut err_engine = runtime_engine(family);
    let (a, b) = setup(&mut err_engine);
    let res = err_engine.evaluate_all().unwrap();
    assert!(
        is_circ(&err_engine, "Sheet1", a.0, a.1),
        "{mode}: lookup cell"
    );
    assert!(
        is_circ(&err_engine, "Sheet1", b.0, b.1),
        "{mode}: partner cell"
    );
    assert_eq!(res.cycle_errors, 1, "{mode}");
    let t = err_engine.last_cycle_telemetry();
    assert_eq!(t.static_sccs, 1, "{mode}: {t:?}");
    assert_eq!(t.phantom_sccs, 0, "{mode}: {t:?}");
    assert_eq!(t.live_cycles_witnessed, 1, "{mode}: {t:?}");
    assert_eq!(t.circ_cells_stamped, 2, "{mode}: {t:?}");

    // Iterate policy: converges cleanly without hitting the cap.
    let mut it_engine = iterate_engine(family, 100, 1e-6);
    let (a, b) = setup(&mut it_engine);
    let res = it_engine.evaluate_all().unwrap();
    assert_eq!(res.cycle_errors, 0, "{mode}: iterate");
    let va = num(&it_engine, "Sheet1", a.0, a.1);
    let vb = num(&it_engine, "Sheet1", b.0, b.1);
    assert!(
        (va - expected_converged).abs() < 1e-4,
        "{mode}: lookup got {va}, expected {expected_converged}"
    );
    assert!(
        (vb - expected_converged).abs() < 1e-4,
        "{mode}: partner got {vb}, expected {expected_converged}"
    );
    let t = it_engine.last_cycle_telemetry();
    assert_eq!(t.live_cycles_witnessed, 1, "{mode}: {t:?}");
    assert_eq!(t.iterated_sccs, 1, "{mode}: {t:?}");
    assert_eq!(t.converged_sccs, 1, "{mode}: {t:?}");
    assert_eq!(t.capped_sccs, 0, "{mode}: {t:?}");
    assert_eq!(t.circ_cells_stamped, 0, "{mode}: {t:?}");
}

/// Real cycle through the matched result cell, bare and under `IFERROR`, for
/// both orientations and match modes, under `Error` and `Iterate`.
/// Note: exact Excel behavior for these synthetic true-cycle shapes was not
/// independently re-run in Excel (plan U3).
#[test]
fn real_cycle_through_matched_result_error_and_iterate() {
    for orientation in ORIENTATIONS {
        for family in FAMILY_MODES {
            for approx in MATCH_MODES {
                for wrapped in [false, true] {
                    let mode = format!(
                        "{orientation:?}, family={family}, approx={approx}, iferror={wrapped}"
                    );
                    let suffix = lookup_suffix(approx);
                    assert_real_cycle_error_and_iterate(&mode, 10.0, family, |engine| {
                        match orientation {
                            Orientation::Horizontal => {
                                set_num(engine, "Sheet1", 10, 2, 1.0);
                                set_num(engine, "Sheet1", 10, 3, 2.0);
                                set_num(engine, "Sheet1", 10, 4, 3.0);
                                set_num(engine, "Sheet1", 11, 2, 10.0);
                                set_num(engine, "Sheet1", 11, 4, 99.0);
                                let f = wrap_iferror(
                                    &format!("HLOOKUP(2,$B$10:$D$11,2{suffix})"),
                                    wrapped,
                                );
                                engine
                                    .set_cell_formula("Sheet1", 2, 3, parse(&f).unwrap())
                                    .unwrap();
                                engine
                                    .set_cell_formula("Sheet1", 11, 3, parse("=0.5*C2+5").unwrap())
                                    .unwrap();
                                ((2, 3), (11, 3))
                            }
                            Orientation::Vertical => {
                                set_num(engine, "Sheet1", 2, 10, 1.0);
                                set_num(engine, "Sheet1", 3, 10, 2.0);
                                set_num(engine, "Sheet1", 4, 10, 3.0);
                                set_num(engine, "Sheet1", 2, 11, 10.0);
                                set_num(engine, "Sheet1", 4, 11, 99.0);
                                let f = wrap_iferror(
                                    &format!("VLOOKUP(2,$J$2:$K$4,2{suffix})"),
                                    wrapped,
                                );
                                engine
                                    .set_cell_formula("Sheet1", 3, 2, parse(&f).unwrap())
                                    .unwrap();
                                engine
                                    .set_cell_formula("Sheet1", 3, 11, parse("=0.5*B3+5").unwrap())
                                    .unwrap();
                                ((3, 2), (3, 11))
                            }
                        }
                    });
                }
            }
        }
    }
}

/// Real cycle through the search axis (specifically through an unmatched tail
/// cell on the search axis, protecting Formualizer's whole-search-axis read
/// contract rather than independently verified Excel cycle behavior), bare and
/// under `IFERROR`, for both orientations and match modes, under `Error` and
/// `Iterate`.
#[test]
fn real_cycle_through_search_axis_error_and_iterate() {
    for orientation in ORIENTATIONS {
        for family in FAMILY_MODES {
            for approx in MATCH_MODES {
                for wrapped in [false, true] {
                    let mode = format!(
                        "{orientation:?}, family={family}, approx={approx}, iferror={wrapped}"
                    );
                    let suffix = lookup_suffix(approx);
                    assert_real_cycle_error_and_iterate(&mode, 20.0, family, |engine| {
                        match orientation {
                            Orientation::Horizontal => {
                                // Search row B1:D1 = 1, 2, (10 + 0.5*C5); B2:D2 = 10, 20, 30.
                                set_num(engine, "Sheet1", 1, 2, 1.0);
                                set_num(engine, "Sheet1", 1, 3, 2.0);
                                set_num(engine, "Sheet1", 2, 2, 10.0);
                                set_num(engine, "Sheet1", 2, 3, 20.0);
                                set_num(engine, "Sheet1", 2, 4, 30.0);
                                engine
                                    .set_cell_formula("Sheet1", 1, 4, parse("=10+0.5*C5").unwrap())
                                    .unwrap();
                                let f = wrap_iferror(
                                    &format!("HLOOKUP(2,$B$1:$D$2,2{suffix})"),
                                    wrapped,
                                );
                                engine
                                    .set_cell_formula("Sheet1", 5, 3, parse(&f).unwrap())
                                    .unwrap();
                                ((5, 3), (1, 4))
                            }
                            Orientation::Vertical => {
                                // Search col A1:A3 = 1, 2, (10 + 0.5*E5); B1:B3 = 10, 20, 30.
                                set_num(engine, "Sheet1", 1, 1, 1.0);
                                set_num(engine, "Sheet1", 2, 1, 2.0);
                                set_num(engine, "Sheet1", 1, 2, 10.0);
                                set_num(engine, "Sheet1", 2, 2, 20.0);
                                set_num(engine, "Sheet1", 3, 2, 30.0);
                                engine
                                    .set_cell_formula("Sheet1", 3, 1, parse("=10+0.5*E5").unwrap())
                                    .unwrap();
                                let f = wrap_iferror(
                                    &format!("VLOOKUP(2,$A$1:$B$3,2{suffix})"),
                                    wrapped,
                                );
                                engine
                                    .set_cell_formula("Sheet1", 5, 5, parse(&f).unwrap())
                                    .unwrap();
                                ((5, 5), (3, 1))
                            }
                        }
                    });
                }
            }
        }
    }
}

/// Phantom lookup SCCs under `CyclePolicy::Iterate` must settle to exact values
/// without entering iterative cycle handling.
#[test]
fn phantom_lookup_under_iterate_policy_skips_iteration() {
    for orientation in ORIENTATIONS {
        let table_ref = match orientation {
            Orientation::Horizontal => "$B$10:$D$11",
            Orientation::Vertical => "$J$2:$K$4",
        };
        for family in FAMILY_MODES {
            for approx in MATCH_MODES {
                let mode = format!("{orientation:?}, family={family}, approx={approx}");
                let mut engine = iterate_engine(family, 100, 0.001);
                let (lookups, results) = build_period_chain(
                    &mut engine,
                    orientation,
                    Api::Single,
                    approx,
                    table_ref,
                    "Sheet1",
                    "1",
                );
                let res = engine.evaluate_all().unwrap();
                assert_eq!(res.cycle_errors, 0, "{mode}");
                assert_prior_period_values(&engine, "Sheet1", "Sheet1", lookups, results, &mode);
                assert_phantom_scc_telemetry(&engine, &mode);
                let t = engine.last_cycle_telemetry();
                assert_eq!(t.iterated_sccs, 0, "{mode}: {t:?}");
                assert_eq!(t.converged_sccs, 0, "{mode}: {t:?}");
                assert_eq!(t.capped_sccs, 0, "{mode}: {t:?}");
            }
        }
    }
}

/* ──────────────────────── 3. Static invalidation ─────────────────────── */

/// Broad static dependency edges stay installed across the full table: editing
/// an unrelated body cell still dirties and recalculates the lookup, editing a
/// matched result or moving key updates the result, and breaking ascending key
/// order trips Formualizer's #283 sort-guard pin (`#N/A`) until repaired.
#[test]
fn static_broad_dependency_invalidation_and_sort_guard() {
    for family in FAMILY_MODES {
        let mode = format!("family={family}");
        let mut engine = runtime_engine(family);

        for i in 1..=4u32 {
            // VLOOKUP table A1:C4 (keys col A, body col B, results col C).
            set_num(&mut engine, "Sheet1", i, 1, f64::from(i) * 10.0);
            set_num(&mut engine, "Sheet1", i, 2, 900.0 + f64::from(i));
            set_num(&mut engine, "Sheet1", i, 3, f64::from(i) * 100.0);
            // HLOOKUP table A10:D12 (keys row 10, body row 11, results row 12).
            set_num(&mut engine, "Sheet1", 10, i, f64::from(i) * 10.0);
            set_num(&mut engine, "Sheet1", 11, i, 900.0 + f64::from(i));
            set_num(&mut engine, "Sheet1", 12, i, f64::from(i) * 100.0);
        }
        set_num(&mut engine, "Sheet1", 1, 4, 25.0);
        set_num(&mut engine, "Sheet1", 10, 5, 25.0);
        engine
            .set_cell_formula(
                "Sheet1",
                1,
                5,
                parse("=VLOOKUP(D1,$A$1:$C$4,3,TRUE)").unwrap(),
            )
            .unwrap();
        engine
            .set_cell_formula(
                "Sheet1",
                10,
                6,
                parse("=HLOOKUP(E10,$A$10:$D$12,3,TRUE)").unwrap(),
            )
            .unwrap();

        engine.evaluate_all().unwrap();
        assert_eq!(num(&engine, "Sheet1", 1, 5), 200.0, "{mode}");
        assert_eq!(num(&engine, "Sheet1", 10, 6), 200.0, "{mode}");

        // Broad static dependents remain installed on unrelated body cells B2 and B11.
        for ((body_r, body_c), (dep_r, dep_c)) in [((2, 2), (1, 5)), ((11, 2), (10, 6))] {
            let deps = engine
                .dependents(
                    &CellAddress::new("Sheet1", body_r, body_c).unwrap(),
                    &DependentsOptions::default(),
                )
                .unwrap();
            assert!(
                deps.dependents
                    .iter()
                    .any(|d| (d.cell.row, d.cell.column) == (dep_r, dep_c)),
                "{mode}: r{body_r}c{body_c} must retain static dependent r{dep_r}c{dep_c}: {:?}",
                deps.dependents
            );
        }

        // 1. Edit unrelated table body cells -> dirties lookups and preserves values.
        set_num(&mut engine, "Sheet1", 2, 2, 999.0);
        set_num(&mut engine, "Sheet1", 11, 2, 999.0);
        for (r, c) in [(1, 5), (10, 6)] {
            let addr = CellAddress::new("Sheet1", r, c).unwrap();
            assert_eq!(
                engine.inspect_cell_result(&addr).unwrap().staleness,
                Staleness::Dirty,
                "{mode}: r{r}c{c} dirtied by unrelated body cell"
            );
        }
        let res = engine.evaluate_all().unwrap();
        assert!(res.computed_vertices >= 2, "{mode}");
        assert_eq!(num(&engine, "Sheet1", 1, 5), 200.0, "{mode}");
        assert_eq!(num(&engine, "Sheet1", 10, 6), 200.0, "{mode}");

        // 2. Edit matched result cells (C2 and B12).
        set_num(&mut engine, "Sheet1", 2, 3, 250.0);
        set_num(&mut engine, "Sheet1", 12, 2, 260.0);
        engine.evaluate_all().unwrap();
        assert_eq!(num(&engine, "Sheet1", 1, 5), 250.0, "{mode}");
        assert_eq!(num(&engine, "Sheet1", 10, 6), 260.0, "{mode}");

        // 3. Edit keys to move the match (A3: 30 -> 24, C10: 30 -> 24).
        set_num(&mut engine, "Sheet1", 3, 1, 24.0);
        set_num(&mut engine, "Sheet1", 10, 3, 24.0);
        engine.evaluate_all().unwrap();
        assert_eq!(num(&engine, "Sheet1", 1, 5), 300.0, "{mode}");
        assert_eq!(num(&engine, "Sheet1", 10, 6), 300.0, "{mode}");

        // 4. Formualizer baseline pin (#283 sort guard, not an Excel promise):
        // breaking ascending order returns #N/A until repaired.
        set_num(&mut engine, "Sheet1", 4, 1, 5.0);
        set_num(&mut engine, "Sheet1", 10, 4, 5.0);
        engine.evaluate_all().unwrap();
        assert!(is_error_kind(
            engine.get_cell_value("Sheet1", 1, 5),
            ExcelErrorKind::Na
        ));
        assert!(is_error_kind(
            engine.get_cell_value("Sheet1", 10, 6),
            ExcelErrorKind::Na
        ));
        set_num(&mut engine, "Sheet1", 4, 1, 40.0);
        set_num(&mut engine, "Sheet1", 10, 4, 40.0);
        engine.evaluate_all().unwrap();
        assert_eq!(num(&engine, "Sheet1", 1, 5), 300.0, "{mode}");
        assert_eq!(num(&engine, "Sheet1", 10, 6), 300.0, "{mode}");
    }
}

/// Flip a lookup chain from phantom (offset 1) into real cycles (offset 0) and
/// back to phantom; verify full recovery for both orientations.
#[test]
fn flip_lookup_match_into_real_cycle_and_recover() {
    for orientation in ORIENTATIONS {
        let table_ref = match orientation {
            Orientation::Horizontal => "$B$10:$D$11",
            Orientation::Vertical => "$J$2:$K$4",
        };
        for family in FAMILY_MODES {
            let mode = format!("{orientation:?}, family={family}");
            let mut engine = runtime_engine(family);
            set_num(&mut engine, "Sheet1", 1, 1, 1.0); // A1 = offset
            let (lookups, results) = build_period_chain(
                &mut engine,
                orientation,
                Api::Single,
                false,
                table_ref,
                "Sheet1",
                "$A$1",
            );

            // 1. Initial phantom state (offset = 1).
            let res = engine.evaluate_all().unwrap();
            assert_eq!(res.cycle_errors, 0, "{mode}: initial phantom");
            assert_prior_period_values(&engine, "Sheet1", "Sheet1", lookups, results, &mode);
            assert_phantom_scc_telemetry(&engine, &mode);

            // 2. Flip offset to 0 -> self-period match -> real cycles.
            set_num(&mut engine, "Sheet1", 1, 1, 0.0);
            let res = engine.evaluate_all().unwrap();
            assert!(res.cycle_errors >= 1, "{mode}: flipped to live cycle");
            for (r, c) in lookups.into_iter().chain(results) {
                assert!(is_circ(&engine, "Sheet1", r, c), "{mode}: r{r}c{c}");
            }
            let t = engine.last_cycle_telemetry();
            assert_eq!(t.phantom_sccs, 0, "{mode}: {t:?}");
            assert!(t.live_cycles_witnessed >= 1, "{mode}: {t:?}");
            assert_eq!(t.circ_cells_stamped, 6, "{mode}: {t:?}");

            // 3. Flip back to 1 -> full recovery.
            set_num(&mut engine, "Sheet1", 1, 1, 1.0);
            let res = engine.evaluate_all().unwrap();
            assert_eq!(res.cycle_errors, 0, "{mode}: recovered");
            assert_prior_period_values(&engine, "Sheet1", "Sheet1", lookups, results, &mode);
            assert_phantom_scc_telemetry(&engine, &mode);
        }
    }
}

/* ───────── 4. Observed dynamic reads (non-SCC freshness routing) ─────── */

fn observed_covers(rects: &[(u16, u32, u32, u32, u32)], sheet: u16, row0: u32, col0: u32) -> bool {
    rects.iter().any(|&(s, r0, c0, r1, c1)| {
        s == sheet && r0 <= row0 && row0 <= r1 && c0 <= col0 && col0 <= c1
    })
}

fn is_routed_to(
    engine: &TestEngine,
    sheet: u16,
    row0: u32,
    col0: u32,
    reader: crate::engine::VertexId,
) -> bool {
    engine
        .graph
        .authority_closure_of_rects(&[(sheet, Rect::cell(row0, col0))])
        .contains(&reader)
}

/// Shared non-SCC dynamic reader (`HLOOKUP`/`VLOOKUP` over `INDIRECT(F1)`):
/// 1. Evaluates initial match and captures `committed_observed`.
/// 2. Separately pins Formualizer's #283 sort-guard edit on the tail key (which
///    approximate search scans for sortedness, not an "unprobed" cell).
/// 3. Changes the key **and** the new result's root (`H1`) in the **same**
///    request before calling `evaluate_targets` on downstream `E2`, verifying
///    dirty computed-precedent ordering (`H1->H2->H3->C12->E1->E2`) and
///    capturing post-retarget `committed_observed` plus old-route removal.
/// 4. Asserts exact narrowing on both pre- and post-retarget `committed_observed`
///    and `authority_closure_of_rects` so all retargeting steps execute even on
///    baseline before the over-wide rectangle assertions fail.
fn run_observed_dynamic_freshness(orientation: Orientation) {
    for family in FAMILY_MODES {
        let mode = format!("{orientation:?}, family={family}");
        let mut engine = runtime_engine(family);

        let (table_text, formula, key_cells, body_cells, result_cells, tail_key, move_key) =
            match orientation {
                Orientation::Horizontal => {
                    // Table A10:G12: row 10 keys, row 11 body, row 12 results (C12 computed).
                    for c in 1..=7u32 {
                        set_num(&mut engine, "Sheet1", 10, c, f64::from(c) * 10.0);
                        set_num(&mut engine, "Sheet1", 11, c, 900.0 + f64::from(c));
                        if c != 3 {
                            set_num(&mut engine, "Sheet1", 12, c, f64::from(c) * 100.0);
                        }
                    }
                    (
                        "A10:G12",
                        "=HLOOKUP(D1,INDIRECT(F1),3,TRUE)",
                        (0..7u32).map(|c0| (9u32, c0)).collect::<Vec<_>>(),
                        (0..7u32).map(|c0| (10u32, c0)).collect::<Vec<_>>(),
                        (0..7u32).map(|c0| (11u32, c0)).collect::<Vec<_>>(),
                        (10u32, 7u32), // G10
                        (10u32, 3u32), // C10
                    )
                }
                Orientation::Vertical => {
                    // Table A10:C16: col A keys, col B body, col C results (C12 computed).
                    for r in 0..7u32 {
                        let row = 10 + r;
                        set_num(&mut engine, "Sheet1", row, 1, f64::from(r + 1) * 10.0);
                        set_num(&mut engine, "Sheet1", row, 2, 901.0 + f64::from(r));
                        if r != 2 {
                            set_num(&mut engine, "Sheet1", row, 3, f64::from(r + 1) * 100.0);
                        }
                    }
                    (
                        "A10:C16",
                        "=VLOOKUP(D1,INDIRECT(F1),3,TRUE)",
                        (9..16u32).map(|r0| (r0, 0u32)).collect::<Vec<_>>(),
                        (9..16u32).map(|r0| (r0, 1u32)).collect::<Vec<_>>(),
                        (9..16u32).map(|r0| (r0, 2u32)).collect::<Vec<_>>(),
                        (16u32, 1u32), // A16
                        (12u32, 1u32), // A12
                    )
                }
            };

        // Deep computed precedent chain for C12: H1 -> H2 -> H3 -> C12.
        set_num(&mut engine, "Sheet1", 1, 8, 28.0);
        engine
            .set_cell_formula("Sheet1", 2, 8, parse("=H1+1").unwrap())
            .unwrap();
        engine
            .set_cell_formula("Sheet1", 3, 8, parse("=H2+1").unwrap())
            .unwrap();
        engine
            .set_cell_formula("Sheet1", 12, 3, parse("=H3*10").unwrap())
            .unwrap();

        set_num(&mut engine, "Sheet1", 1, 4, 25.0); // D1 (matches index 1 -> 200)
        engine
            .set_cell_value("Sheet1", 1, 6, LiteralValue::Text(table_text.into()))
            .unwrap(); // F1
        engine
            .set_cell_formula("Sheet1", 1, 5, parse(formula).unwrap())
            .unwrap(); // E1
        engine
            .set_cell_formula("Sheet1", 2, 5, parse("=E1+1").unwrap())
            .unwrap(); // E2

        let sheet = engine.sheet_id("Sheet1").unwrap();
        let reader = engine
            .graph
            .get_vertex_id_for_address(&engine.graph.make_cell_ref("Sheet1", 1, 5))
            .unwrap();
        let old_result = result_cells[1]; // B12 (H) or C11 (V)
        let new_result = result_cells[2]; // C12 (both H and V)
        let e2_target = [EvaluationTarget::Cell {
            sheet: "Sheet1".into(),
            row: 2,
            col: 5,
        }];

        // 1. Initial evaluation.
        engine.evaluate_all().unwrap();
        assert_eq!(engine.last_cycle_telemetry().static_sccs, 0, "{mode}");
        assert_eq!(num(&engine, "Sheet1", 1, 5), 200.0, "{mode}");
        assert_eq!(num(&engine, "Sheet1", 2, 5), 201.0, "{mode}");
        let before_obs = engine
            .graph
            .authority_host()
            .committed_observed(reader)
            .expect("dynamic reader must install committed_observed rects")
            .to_vec();
        let before_old_routed = is_routed_to(&engine, sheet, old_result.0, old_result.1, reader);
        let before_tail_routed =
            is_routed_to(&engine, sheet, key_cells[6].0, key_cells[6].1, reader);
        let before_body_routed = body_cells
            .iter()
            .any(|&(r0, c0)| is_routed_to(&engine, sheet, r0, c0, reader));
        let before_new_routed = is_routed_to(&engine, sheet, new_result.0, new_result.1, reader);

        // 2. Formualizer #283 sort-guard pin (approximate search scans the whole
        //    axis to check sorting; breaking order on the tail key yields #N/A).
        set_num(&mut engine, "Sheet1", tail_key.0, tail_key.1, 5.0);
        engine.evaluate_all().unwrap();
        assert!(
            is_error_kind(engine.get_cell_value("Sheet1", 1, 5), ExcelErrorKind::Na),
            "{mode}: #283 sort guard on tail key"
        );
        set_num(&mut engine, "Sheet1", tail_key.0, tail_key.1, 70.0);
        engine.evaluate_all().unwrap();
        assert_eq!(num(&engine, "Sheet1", 1, 5), 200.0, "{mode}");
        assert_eq!(num(&engine, "Sheet1", 2, 5), 201.0, "{mode}");

        // Capture committed_observed and routes after restoring the sort-guard
        // tail key, immediately before same-request retargeting.
        let restored_obs = engine
            .graph
            .authority_host()
            .committed_observed(reader)
            .expect("restored dynamic reader must install committed_observed rects")
            .to_vec();
        let restored_old_routed = is_routed_to(&engine, sheet, old_result.0, old_result.1, reader);
        let restored_tail_routed =
            is_routed_to(&engine, sheet, key_cells[6].0, key_cells[6].1, reader);
        let restored_body_routed = body_cells
            .iter()
            .any(|&(r0, c0)| is_routed_to(&engine, sheet, r0, c0, reader));
        let restored_new_routed = is_routed_to(&engine, sheet, new_result.0, new_result.1, reader);

        // 3. Same-request retargeting onto a newly dirty computed precedent:
        //    change BOTH the key (moving match onto C12) AND H1 (dirtying
        //    H1->H2->H3->C12 to 500) before evaluating downstream target E2.
        set_num(&mut engine, "Sheet1", move_key.0, move_key.1, 24.0);
        set_num(&mut engine, "Sheet1", 1, 8, 48.0); // H2=49, H3=50, C12=500
        engine.evaluate_targets(&e2_target).unwrap();
        assert_eq!(num(&engine, "Sheet1", 12, 3), 500.0, "{mode}: C12 ordered");
        assert_eq!(num(&engine, "Sheet1", 1, 5), 500.0, "{mode}: E1 fresh");
        assert_eq!(
            num(&engine, "Sheet1", 2, 5),
            501.0,
            "{mode}: E2 never stale"
        );

        let after_obs = engine
            .graph
            .authority_host()
            .committed_observed(reader)
            .expect("retargeted dynamic reader must install committed_observed rects")
            .to_vec();
        let after_old_routed = is_routed_to(&engine, sheet, old_result.0, old_result.1, reader);
        let after_new_routed = is_routed_to(&engine, sheet, new_result.0, new_result.1, reader);
        let after_body_routed = body_cells
            .iter()
            .any(|&(r0, c0)| is_routed_to(&engine, sheet, r0, c0, reader));

        // 4. Follow-up targeted recalc when only the new result's root changes.
        set_num(&mut engine, "Sheet1", 1, 8, 58.0); // H2=59, H3=60, C12=600
        engine.evaluate_targets(&e2_target).unwrap();
        assert_eq!(num(&engine, "Sheet1", 12, 3), 600.0, "{mode}: C12 steady");
        assert_eq!(num(&engine, "Sheet1", 1, 5), 600.0, "{mode}: E1 steady");
        assert_eq!(num(&engine, "Sheet1", 2, 5), 601.0, "{mode}: E2 steady");

        // 5. Assert exact committed_observed narrowing and old-route removal
        //    initially, after restoring the sort-guard key immediately before
        //    same-request retargeting, and after retargeting.
        for (phase, obs, selected) in [
            ("before_retarget", &before_obs, old_result),
            ("after_sort_guard_restore", &restored_obs, old_result),
            ("after_retarget", &after_obs, new_result),
        ] {
            assert!(
                observed_covers(obs, sheet, 0, 3) && observed_covers(obs, sheet, 0, 5),
                "{mode} {phase}: D1 and F1 must be in committed_observed: {obs:?}"
            );
            for &(r0, c0) in &key_cells {
                assert!(
                    observed_covers(obs, sheet, r0, c0),
                    "{mode} {phase}: key ({r0},{c0}) missing from {obs:?}"
                );
            }
            assert!(
                observed_covers(obs, sheet, selected.0, selected.1),
                "{mode} {phase}: selected result {selected:?} missing from {obs:?}"
            );
            for &(r0, c0) in &body_cells {
                assert!(
                    !observed_covers(obs, sheet, r0, c0),
                    "{mode} {phase}: unrelated body ({r0},{c0}) must not be in {obs:?}"
                );
            }
            for &cell in &result_cells {
                if cell != selected {
                    assert!(
                        !observed_covers(obs, sheet, cell.0, cell.1),
                        "{mode} {phase}: unselected result {cell:?} must not be in {obs:?}"
                    );
                }
            }
        }
        assert!(before_old_routed, "{mode}: initial result routed");
        assert!(before_tail_routed, "{mode}: tail key routed");
        assert!(!before_body_routed, "{mode}: body must not route before");
        assert!(
            !before_new_routed,
            "{mode}: unselected C12 must not route before"
        );
        assert!(
            restored_old_routed,
            "{mode}: restored pre-retarget result routed"
        );
        assert!(
            restored_tail_routed,
            "{mode}: restored pre-retarget tail key routed"
        );
        assert!(
            !restored_body_routed,
            "{mode}: body must not route after sort-guard restore"
        );
        assert!(
            !restored_new_routed,
            "{mode}: unselected C12 must not route after sort-guard restore"
        );
        assert!(
            !after_old_routed,
            "{mode}: old result route {old_result:?} must disappear after retarget"
        );
        assert!(after_new_routed, "{mode}: new result C12 must route after");
        assert!(!after_body_routed, "{mode}: body must not route after");
    }
}

#[test]
fn observed_dynamic_reads_hlookup_non_scc_freshness_routing() {
    run_observed_dynamic_freshness(Orientation::Horizontal);
}

#[test]
fn observed_dynamic_reads_vlookup_non_scc_freshness_routing() {
    run_observed_dynamic_freshness(Orientation::Vertical);
}

/* ───────────────── 5. Validation and fallback matrix ─────────────────── */

#[derive(Debug)]
struct CountedTableRefFn {
    reference_calls: Arc<AtomicUsize>,
    value_calls: Arc<AtomicUsize>,
}

impl Function for CountedTableRefFn {
    fn caps(&self) -> FnCaps {
        FnCaps::RETURNS_REFERENCE
    }

    fn name(&self) -> &'static str {
        "COUNTED_TABLE_REF"
    }

    fn min_args(&self) -> usize {
        1
    }

    fn arg_schema(&self) -> &'static [ArgSchema] {
        use std::sync::LazyLock;
        static SCHEMA: LazyLock<[ArgSchema; 1]> = LazyLock::new(|| {
            [ArgSchema {
                kinds: smallvec::smallvec![ArgKind::Any],
                required: true,
                by_ref: true,
                shape: ShapeKind::Range,
                coercion: CoercionPolicy::None,
                max: None,
                repeating: None,
                default: None,
            }]
        });
        &*SCHEMA
    }

    fn eval_reference<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Option<Result<ReferenceType, ExcelError>> {
        self.reference_calls.fetch_add(1, Ordering::SeqCst);
        Some(args[0].as_reference_or_eval())
    }

    fn eval<'a, 'b, 'c>(
        &self,
        _args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        self.value_calls.fetch_add(1, Ordering::SeqCst);
        Err(ExcelError::new(ExcelErrorKind::Value)
            .with_message("COUNTED_TABLE_REF must resolve by reference"))
    }
}

/// A computed reference passed as `table_array` must be classified/evaluated
/// exactly once per call (scalar or lifted), with no second uncached
/// `as_reference_or_eval` re-evaluation.
#[test]
fn computed_reference_table_is_evaluated_once() {
    let mut failures = Vec::new();
    for (formula, expected) in [
        ("=VLOOKUP(2,COUNTED_TABLE_REF($A$1:$C$3),3,FALSE)", 200.0),
        ("=VLOOKUP(2.5,COUNTED_TABLE_REF($A$1:$C$3),3,TRUE)", 200.0),
        ("=HLOOKUP(2,COUNTED_TABLE_REF($A$1:$C$3),3,FALSE)", 30.0),
        ("=HLOOKUP(2.5,COUNTED_TABLE_REF($A$1:$C$3),3,TRUE)", 30.0),
        (
            "=SUM(VLOOKUP({1,3},COUNTED_TABLE_REF($A$1:$C$3),3,FALSE))",
            303.0,
        ),
        (
            "=SUM(HLOOKUP({1,3},COUNTED_TABLE_REF($A$1:$C$3),3,FALSE))",
            303.0,
        ),
    ] {
        let ref_calls = Arc::new(AtomicUsize::new(0));
        let val_calls = Arc::new(AtomicUsize::new(0));
        let wb = TestWorkbook::new().with_function(Arc::new(CountedTableRefFn {
            reference_calls: Arc::clone(&ref_calls),
            value_calls: Arc::clone(&val_calls),
        }));
        let mut engine = Engine::new(wb, runtime_cfg(false));
        for (r, row) in [[1.0, 2.0, 3.0], [2.0, 20.0, 200.0], [3.0, 30.0, 300.0]]
            .iter()
            .enumerate()
        {
            for (c, &v) in row.iter().enumerate() {
                set_num(&mut engine, "Sheet1", r as u32 + 1, c as u32 + 1, v);
            }
        }
        engine
            .set_cell_formula("Sheet1", 5, 1, parse(formula).unwrap())
            .unwrap();
        engine.evaluate_all().unwrap();
        let actual = engine.get_cell_value("Sheet1", 5, 1);
        let rc = ref_calls.load(Ordering::SeqCst);
        let vc = val_calls.load(Ordering::SeqCst);
        let value_ok = matches!(
            actual,
            Some(LiteralValue::Number(n)) if n == expected
        ) || matches!(actual, Some(LiteralValue::Int(i)) if i as f64 == expected);
        if !value_ok || rc != 1 || vc != 0 {
            failures.push(format!(
                "{formula}: value={actual:?} (expected {expected}), ref_calls={rc}, val_calls={vc}"
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "computed table ref value/count failures:\n{}",
        failures.join("\n")
    );
}

/// Computed bounded table references (`OFFSET`, `INDIRECT`, `INDEX:INDEX`)
/// must take the narrowed read path without false cycles:
/// - `INDEX:INDEX` has static range dependencies on the whole table, so it
///   forms a static SCC (`static_sccs == 1`, `phantom_sccs == 1`) that settles
///   cleanly via narrowed live reads.
/// - Standalone `OFFSET` and `INDIRECT` are dynamic references whose pre-probe
///   runs the narrowed lookup directly, so no virtual-dep cycle is injected at
///   all (`static_sccs == 0`, `phantom_sccs == 0`).
/// - When `OFFSET` and `INDIRECT` are placed inside an actual static SCC (via
///   an untaken static branch over the result row/column), they must also
///   settle as one phantom SCC (`static_sccs == 1`, `phantom_sccs == 1`).
#[test]
fn computed_builtin_table_references_narrow_reads_in_phantom_scc() {
    let mut failures = Vec::new();
    for orientation in ORIENTATIONS {
        let exprs: &[(&str, &str, bool)] = match orientation {
            Orientation::Horizontal => &[
                ("offset", "OFFSET($B$10,0,0,2,3)", false),
                ("indirect", "INDIRECT(\"B10:D11\")", false),
                (
                    "index_colon",
                    "INDEX($B$10:$D$11,1,1):INDEX($B$10:$D$11,2,3)",
                    true,
                ),
            ],
            Orientation::Vertical => &[
                ("offset", "OFFSET($J$2,0,0,3,2)", false),
                ("indirect", "INDIRECT(\"J2:K4\")", false),
                (
                    "index_colon",
                    "INDEX($J$2:$K$4,1,1):INDEX($J$2:$K$4,3,2)",
                    true,
                ),
            ],
        };
        for &(label, table_expr, forms_static_scc) in exprs {
            for family in FAMILY_MODES {
                let mode = format!("{orientation:?}/{label}, family={family}");
                let mut engine = runtime_engine(family);
                let (lookups, results) = build_period_chain(
                    &mut engine,
                    orientation,
                    Api::Single,
                    true,
                    table_expr,
                    "Sheet1",
                    "1",
                );
                let res = engine.evaluate_all().unwrap();
                let t = engine.last_cycle_telemetry();
                let values_ok = lookups
                    .iter()
                    .zip([10.0, 30.0, 70.0])
                    .all(|(&(r, c), want)| {
                        engine.get_cell_value("Sheet1", r, c) == Some(LiteralValue::Number(want))
                    })
                    && results
                        .iter()
                        .zip([20.0, 60.0, 140.0])
                        .all(|(&(r, c), want)| {
                            engine.get_cell_value("Sheet1", r, c)
                                == Some(LiteralValue::Number(want))
                        });
                let expected_sccs = usize::from(forms_static_scc);
                let telemetry_ok = res.cycle_errors == 0
                    && t.static_sccs == expected_sccs
                    && t.phantom_sccs == expected_sccs
                    && t.live_cycles_witnessed == 0
                    && t.circ_cells_stamped == 0;
                if !(values_ok && telemetry_ok) {
                    failures.push(format!(
                        "{mode}: cycle_errors={}, static_sccs={} (want {expected_sccs}), \
                         phantom_sccs={} (want {expected_sccs}), live_cycles={}, \
                         circ_stamped={}, values_ok={values_ok}",
                        res.cycle_errors,
                        t.static_sccs,
                        t.phantom_sccs,
                        t.live_cycles_witnessed,
                        t.circ_cells_stamped
                    ));
                }
            }
        }

        // Also place `OFFSET` and `INDIRECT` inside one explicit static SCC
        // (via an untaken static branch over the result row/column) so live-edge
        // SCC settling is exercised for dynamic table expressions too.
        for &(label, table_expr, forms_static_scc) in exprs {
            if forms_static_scc {
                continue;
            }
            for family in FAMILY_MODES {
                let mode = format!("{orientation:?}/{label}/static-scc, family={family}");
                let mut engine = runtime_engine(family);
                let (lookups, results) = match orientation {
                    Orientation::Horizontal => {
                        for c in 2..=4u32 {
                            set_num(&mut engine, "Sheet1", 10, c, f64::from(c - 1));
                        }
                        let mut all = Vec::new();
                        for (col, key) in [(2, "B10"), (3, "C10"), (4, "D10")] {
                            all.push((
                                2,
                                col,
                                format!(
                                    "=IF(FALSE,$B$11:$D$11,IFERROR(HLOOKUP({key}-1,{table_expr},2,TRUE),0)+10)"
                                ),
                            ));
                        }
                        for (col, src) in [(2, "B2"), (3, "C2"), (4, "D2")] {
                            all.push((11, col, format!("={src}*2")));
                        }
                        set_formulas(&mut engine, "Sheet1", Api::Bulk, &all).unwrap();
                        ([(2, 2), (2, 3), (2, 4)], [(11, 2), (11, 3), (11, 4)])
                    }
                    Orientation::Vertical => {
                        for r in 2..=4u32 {
                            set_num(&mut engine, "Sheet1", r, 10, f64::from(r - 1));
                        }
                        let mut all = Vec::new();
                        for (row, key) in [(2, "J2"), (3, "J3"), (4, "J4")] {
                            all.push((
                                row,
                                2,
                                format!(
                                    "=IF(FALSE,$K$2:$K$4,IFERROR(VLOOKUP({key}-1,{table_expr},2,TRUE),0)+10)"
                                ),
                            ));
                        }
                        for (row, src) in [(2, "B2"), (3, "B3"), (4, "B4")] {
                            all.push((row, 11, format!("={src}*2")));
                        }
                        set_formulas(&mut engine, "Sheet1", Api::Bulk, &all).unwrap();
                        ([(2, 2), (3, 2), (4, 2)], [(2, 11), (3, 11), (4, 11)])
                    }
                };
                let res = engine.evaluate_all().unwrap();
                let t = engine.last_cycle_telemetry();
                let values_ok = lookups
                    .iter()
                    .zip([10.0, 30.0, 70.0])
                    .all(|(&(r, c), want)| {
                        engine.get_cell_value("Sheet1", r, c) == Some(LiteralValue::Number(want))
                    })
                    && results
                        .iter()
                        .zip([20.0, 60.0, 140.0])
                        .all(|(&(r, c), want)| {
                            engine.get_cell_value("Sheet1", r, c)
                                == Some(LiteralValue::Number(want))
                        });
                let telemetry_ok = res.cycle_errors == 0
                    && t.static_sccs == 1
                    && t.phantom_sccs == 1
                    && t.live_cycles_witnessed == 0
                    && t.circ_cells_stamped == 0;
                if !(values_ok && telemetry_ok) {
                    failures.push(format!(
                        "{mode}: cycle_errors={}, static_sccs={}, phantom_sccs={}, \
                         live_cycles={}, circ_stamped={}, values_ok={values_ok}",
                        res.cycle_errors,
                        t.static_sccs,
                        t.phantom_sccs,
                        t.live_cycles_witnessed,
                        t.circ_cells_stamped
                    ));
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "computed-table phantom SCC failures:\n{}",
        failures.join("\n")
    );
}

/// Fallback tables (arrays, whole-row/whole-column, defined names, single-cell),
/// invalid references, minimal matched-blank pins (full blank-result coverage
/// lives in `lookup_blank_results.rs`), and per-function error precedence pins.
#[test]
fn validation_fallback_blanks_and_error_precedence_matrix() {
    for family in FAMILY_MODES {
        let mode = format!("family={family}");
        let mut engine = runtime_engine(family);

        // VLOOKUP table A1:C3 (B2 blank); HLOOKUP table E1:G3 (F2 blank).
        set_num(&mut engine, "Sheet1", 1, 1, 1.0);
        set_num(&mut engine, "Sheet1", 1, 2, 10.0);
        set_num(&mut engine, "Sheet1", 1, 3, 100.0);
        set_num(&mut engine, "Sheet1", 2, 1, 2.0);
        set_num(&mut engine, "Sheet1", 2, 3, 200.0);
        set_num(&mut engine, "Sheet1", 3, 1, 3.0);
        set_num(&mut engine, "Sheet1", 3, 2, 30.0);

        set_num(&mut engine, "Sheet1", 1, 5, 1.0);
        set_num(&mut engine, "Sheet1", 1, 6, 2.0);
        set_num(&mut engine, "Sheet1", 1, 7, 3.0);
        set_num(&mut engine, "Sheet1", 2, 5, 10.0);
        set_num(&mut engine, "Sheet1", 2, 7, 30.0);
        set_num(&mut engine, "Sheet1", 3, 5, 100.0);
        set_num(&mut engine, "Sheet1", 3, 6, 200.0);

        let sheet_id = engine.sheet_id("Sheet1").unwrap();
        for (name, c1, c2) in [("VTBL", 1, 3), ("HTBL", 5, 7)] {
            let range = RangeRef::new(
                CellRef::new(sheet_id, Coord::from_excel(1, c1, true, true)),
                CellRef::new(sheet_id, Coord::from_excel(3, c2, true, true)),
            );
            engine
                .define_name(name, NamedDefinition::Range(range), NameScope::Workbook)
                .unwrap();
        }

        let cases: &[(&str, LiteralValue)] = &[
            // Array literals.
            (
                "=VLOOKUP(2,{1,10;2,20;3,30},2,FALSE)",
                LiteralValue::Number(20.0),
            ),
            (
                "=VLOOKUP(2.5,{1,10;2,20;3,30},2,TRUE)",
                LiteralValue::Number(20.0),
            ),
            (
                "=HLOOKUP(2,{1,2,3;10,20,30},2,FALSE)",
                LiteralValue::Number(20.0),
            ),
            (
                "=HLOOKUP(2.5,{1,2,3;10,20,30},2,TRUE)",
                LiteralValue::Number(20.0),
            ),
            // Whole-column / whole-row, defined names, single-cell bounded ref.
            ("=VLOOKUP(2,A:C,3,FALSE)", LiteralValue::Number(200.0)),
            ("=HLOOKUP(2,1:3,3,FALSE)", LiteralValue::Number(200.0)),
            ("=VLOOKUP(2,VTBL,3,FALSE)", LiteralValue::Number(200.0)),
            ("=HLOOKUP(2,HTBL,3,FALSE)", LiteralValue::Number(200.0)),
            ("=VLOOKUP(1,$A$1,1,FALSE)", LiteralValue::Number(1.0)),
            ("=HLOOKUP(1,$E$1,1,FALSE)", LiteralValue::Number(1.0)),
            // Invalid references: missing sheet (#REF!) and undefined name (#NAME?).
            (
                "=VLOOKUP(2,MissingSheet!A1:C3,2,FALSE)",
                LiteralValue::Error(ExcelErrorKind::Ref.into()),
            ),
            (
                "=HLOOKUP(2,MissingSheet!A1:C3,2,FALSE)",
                LiteralValue::Error(ExcelErrorKind::Ref.into()),
            ),
            (
                "=VLOOKUP(2,INDIRECT(\"MissingSheet!A1:C3\"),2,FALSE)",
                LiteralValue::Error(ExcelErrorKind::Ref.into()),
            ),
            (
                "=HLOOKUP(2,INDIRECT(\"MissingSheet!A1:C3\"),2,FALSE)",
                LiteralValue::Error(ExcelErrorKind::Ref.into()),
            ),
            (
                "=VLOOKUP(2,NoSuchTableName,2,FALSE)",
                LiteralValue::Error(ExcelErrorKind::Name.into()),
            ),
            (
                "=HLOOKUP(2,NoSuchTableName,2,FALSE)",
                LiteralValue::Error(ExcelErrorKind::Name.into()),
            ),
            // Formualizer baseline pin (not an Excel promise): `IndirectFn::eval_reference`
            // parses identifier text as `NamedRange`, which resolves to #NAME?.
            (
                "=VLOOKUP(2,INDIRECT(\"not_a_ref\"),2,FALSE)",
                LiteralValue::Error(ExcelErrorKind::Name.into()),
            ),
            (
                "=HLOOKUP(2,INDIRECT(\"not_a_ref\"),2,FALSE)",
                LiteralValue::Error(ExcelErrorKind::Name.into()),
            ),
            // Formualizer baseline error-order pins: VLOOKUP checks col_index > width
            // after match and lookup_value errors first; HLOOKUP checks row_index > height
            // before search and validates strict numeric index before lookup_value error.
            (
                "=VLOOKUP(999,$A$1:$C$3,5,FALSE)",
                LiteralValue::Error(ExcelErrorKind::Na.into()),
            ),
            (
                "=VLOOKUP(2,$A$1:$C$3,5,FALSE)",
                LiteralValue::Error(ExcelErrorKind::Ref.into()),
            ),
            (
                "=VLOOKUP(999,$A$1:$C$3,0,FALSE)",
                LiteralValue::Error(ExcelErrorKind::Value.into()),
            ),
            (
                "=HLOOKUP(999,$E$1:$G$3,5,FALSE)",
                LiteralValue::Error(ExcelErrorKind::Ref.into()),
            ),
            (
                "=HLOOKUP(2,$E$1:$G$3,5,FALSE)",
                LiteralValue::Error(ExcelErrorKind::Ref.into()),
            ),
            (
                "=HLOOKUP(999,$E$1:$G$3,0,FALSE)",
                LiteralValue::Error(ExcelErrorKind::Value.into()),
            ),
            (
                "=VLOOKUP(1/0,$A$1:$C$3,\"bad\",FALSE)",
                LiteralValue::Error(ExcelErrorKind::Div.into()),
            ),
            (
                "=HLOOKUP(1/0,$E$1:$G$3,\"bad\",FALSE)",
                LiteralValue::Error(ExcelErrorKind::Value.into()),
            ),
            (
                "=VLOOKUP(2,$A$1:$C$3,2,\"notbool\")",
                LiteralValue::Error(ExcelErrorKind::Value.into()),
            ),
            (
                "=HLOOKUP(2,$E$1:$G$3,2,\"notbool\")",
                LiteralValue::Error(ExcelErrorKind::Value.into()),
            ),
            // Minimal matched-blank pins (comprehensive coverage in lookup_blank_results.rs).
            ("=VLOOKUP(2,$A$1:$C$3,2,FALSE)", LiteralValue::Number(0.0)),
            (
                "=ISBLANK(VLOOKUP(2,$A$1:$C$3,2,FALSE))",
                LiteralValue::Boolean(true),
            ),
            ("=HLOOKUP(2,$E$1:$G$3,2,FALSE)", LiteralValue::Number(0.0)),
            (
                "=ISBLANK(HLOOKUP(2,$E$1:$G$3,2,FALSE))",
                LiteralValue::Boolean(true),
            ),
        ];

        // Place in column J (rows 20+), disjoint from both A:C and 1:3.
        for (i, (formula, _)) in cases.iter().enumerate() {
            engine
                .set_cell_formula("Sheet1", 20 + i as u32, 10, parse(formula).unwrap())
                .unwrap();
        }
        engine.evaluate_all().unwrap();
        for (i, (formula, expected)) in cases.iter().enumerate() {
            let actual = engine
                .get_cell_value("Sheet1", 20 + i as u32, 10)
                .unwrap_or(LiteralValue::Empty);
            match (actual, expected) {
                (LiteralValue::Error(a), LiteralValue::Error(b)) => {
                    assert_eq!(a.kind, b.kind, "{mode}: {formula}");
                }
                (LiteralValue::Int(a), LiteralValue::Number(b)) => {
                    assert_eq!(a as f64, *b, "{mode}: {formula}");
                }
                (a, b) => assert_eq!(&a, b, "{mode}: {formula}"),
            }
        }
    }
}

/// Whole-row tables stay on the conservative whole-table read path (out of
/// scope for narrowing; must never hide a real cycle).
#[test]
fn whole_row_table_keeps_conservative_read_fallback() {
    let mut engine = runtime_engine(false);
    build_period_chain(
        &mut engine,
        Orientation::Horizontal,
        Api::Single,
        false,
        "10:11",
        "Sheet1",
        "1",
    );
    let res = engine.evaluate_all().unwrap();
    assert_eq!(res.cycle_errors, 1);
    assert!(is_circ(&engine, "Sheet1", 2, 2));
}

/// Lifted lookup values over bounded tables must preserve full rectangular
/// (`rows * cols`) work charging, not drop to search-vector-only charging.
#[test]
fn lifted_lookup_preserves_full_table_work_budget() {
    let budgets_tight = EvaluationBudgets {
        work: WorkResourceBudget {
            max_work_units: Some(5_000),
        },
        ..EvaluationBudgets::default()
    };
    let budgets_ample = EvaluationBudgets {
        work: WorkResourceBudget {
            max_work_units: Some(50_000),
        },
        ..EvaluationBudgets::default()
    };

    for orientation in ORIENTATIONS {
        // 100x10 (V) or 10x100 (H) = 1,000 cells/lookup * 20 needles = 20,000 work units,
        // vs ~2,000 if only the 100-cell search axis were charged.
        let build = |budgets: EvaluationBudgets| -> (TestEngine, (u32, u32)) {
            let mut engine = Engine::new(
                TestWorkbook::new(),
                runtime_cfg(false).with_evaluation_budgets(budgets),
            );
            match orientation {
                Orientation::Vertical => {
                    for r in 1..=100u32 {
                        set_num(&mut engine, "Sheet1", r, 1, f64::from(r));
                        set_num(&mut engine, "Sheet1", r, 10, f64::from(r) * 2.0);
                    }
                    engine
                        .set_cell_formula(
                            "Sheet1",
                            1,
                            12,
                            parse("=SUM(VLOOKUP(SEQUENCE(20),$A$1:$J$100,10,FALSE))").unwrap(),
                        )
                        .unwrap();
                    (engine, (1, 12))
                }
                Orientation::Horizontal => {
                    for c in 1..=100u32 {
                        set_num(&mut engine, "Sheet1", 1, c, f64::from(c));
                        set_num(&mut engine, "Sheet1", 10, c, f64::from(c) * 2.0);
                    }
                    engine
                        .set_cell_formula(
                            "Sheet1",
                            12,
                            1,
                            parse("=SUM(HLOOKUP(SEQUENCE(20),$A$1:$CV$10,10,FALSE))").unwrap(),
                        )
                        .unwrap();
                    (engine, (12, 1))
                }
            }
        };

        let (mut tight, _) = build(budgets_tight.clone());
        let err = tight
            .evaluate_all()
            .expect_err("20,000 full-table work units must exhaust 5,000-unit budget");
        assert_eq!(
            resource_reason(&err),
            Some(ResourceExhaustionReason::WorkUnits),
            "{orientation:?}: {err:?}"
        );

        let (mut ample, out) = build(budgets_ample.clone());
        ample.evaluate_all().unwrap();
        assert_eq!(
            num(&ample, "Sheet1", out.0, out.1),
            420.0,
            "{orientation:?}"
        );
    }
}

#[derive(Debug)]
struct FailingTableExprFn;

impl Function for FailingTableExprFn {
    fn caps(&self) -> FnCaps {
        FnCaps::PURE
    }

    fn name(&self) -> &'static str {
        "FAILING_TABLE_EXPR"
    }

    fn min_args(&self) -> usize {
        0
    }

    fn eval<'a, 'b, 'c>(
        &self,
        _args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        Err(ExcelError::new(ExcelErrorKind::Calc)
            .with_message("synthetic table evaluation failure"))
    }
}

#[derive(Debug)]
struct RaggedTableFn;

impl Function for RaggedTableFn {
    fn caps(&self) -> FnCaps {
        FnCaps::PURE
    }

    fn name(&self) -> &'static str {
        "RAGGED_TABLE"
    }

    fn min_args(&self) -> usize {
        0
    }

    fn eval<'a, 'b, 'c>(
        &self,
        _args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let row0 = vec![LiteralValue::Number(1.0)];
        let row1 = (1..=200)
            .map(|i| LiteralValue::Number(f64::from(i) * 10.0))
            .collect();
        Ok(CalcValue::Scalar(LiteralValue::Array(vec![row0, row1])))
    }
}

/// Disjoint intersections and failing table expressions must propagate their
/// evaluation error (at the same point in validation order as before) rather
/// than being searched as a 1-cell error table and turning into `#N/A`, while
/// successful values that contain spreadsheet errors (e.g. `1/0`) stay on the
/// value-table path.
#[test]
fn table_evaluation_errors_propagate_without_becoming_misses() {
    let mut failures = Vec::new();
    for family in FAMILY_MODES {
        let mode = format!("family={family}");
        let wb = TestWorkbook::new().with_function(Arc::new(FailingTableExprFn));
        let mut engine = Engine::new(wb, runtime_cfg(family));
        set_num(&mut engine, "Sheet1", 1, 1, 1.0);
        set_num(&mut engine, "Sheet1", 2, 1, 2.0);
        set_num(&mut engine, "Sheet1", 4, 1, 4.0);
        set_num(&mut engine, "Sheet1", 5, 1, 5.0);

        let cases: &[(&str, ExcelErrorKind)] = &[
            // Disjoint intersections must propagate #NULL!, not become #N/A.
            ("=VLOOKUP(1,A1:A2 A4:A5,1,FALSE)", ExcelErrorKind::Null),
            ("=HLOOKUP(1,A1:A2 A4:A5,1,FALSE)", ExcelErrorKind::Null),
            // Table error must still happen after ordered argument validation
            // and index < 1 checks, and before HLOOKUP's height check.
            (
                "=VLOOKUP(1,A1:A2 A4:A5,\"bad\",FALSE)",
                ExcelErrorKind::Value,
            ),
            (
                "=HLOOKUP(1,A1:A2 A4:A5,\"bad\",FALSE)",
                ExcelErrorKind::Value,
            ),
            ("=VLOOKUP(1,A1:A2 A4:A5,0,FALSE)", ExcelErrorKind::Value),
            ("=HLOOKUP(1,A1:A2 A4:A5,0,FALSE)", ExcelErrorKind::Value),
            ("=VLOOKUP(1/0,A1:A2 A4:A5,1,FALSE)", ExcelErrorKind::Div),
            ("=HLOOKUP(1,A1:A2 A4:A5,5,FALSE)", ExcelErrorKind::Null),
            // Failing table expressions returning Err(...) propagate their error.
            (
                "=VLOOKUP(1,FAILING_TABLE_EXPR(),1,FALSE)",
                ExcelErrorKind::Calc,
            ),
            (
                "=HLOOKUP(1,FAILING_TABLE_EXPR(),2,FALSE)",
                ExcelErrorKind::Calc,
            ),
            (
                "=VLOOKUP(1,FAILING_TABLE_EXPR(),\"bad\",FALSE)",
                ExcelErrorKind::Value,
            ),
            (
                "=HLOOKUP(1,FAILING_TABLE_EXPR(),\"bad\",FALSE)",
                ExcelErrorKind::Value,
            ),
            (
                "=VLOOKUP(1,NO_SUCH_TABLE_FN(),1,FALSE)",
                ExcelErrorKind::Name,
            ),
            (
                "=HLOOKUP(1,NO_SUCH_TABLE_FN(),2,FALSE)",
                ExcelErrorKind::Name,
            ),
            // Formualizer baseline pin (matches HEAD): when OFFSET's
            // `eval_reference` fails, HEAD discards the reference attempt and
            // falls back to `OffsetFn::eval`, which returns `Ok(Scalar(Error))`
            // and is searched as a 1x1 value table (#N/A on index 1; #REF! on
            // HLOOKUP row_index 2).
            ("=VLOOKUP(1,OFFSET(A1,-5,0),1,FALSE)", ExcelErrorKind::Na),
            ("=HLOOKUP(1,OFFSET(A1,-5,0),1,FALSE)", ExcelErrorKind::Na),
            (
                "=HLOOKUP(1,OFFSET(A1,#DIV/0!,0),2,FALSE)",
                ExcelErrorKind::Ref,
            ),
            (
                "=VLOOKUP(1,OFFSET(A1,#DIV/0!,0),2,FALSE)",
                ExcelErrorKind::Na,
            ),
            // Control: successful value evaluation holding a spreadsheet error
            // remains a 1x1 value table, matching HEAD.
            ("=VLOOKUP(1,1/0,1,FALSE)", ExcelErrorKind::Na),
            ("=HLOOKUP(1,1/0,1,FALSE)", ExcelErrorKind::Na),
            ("=HLOOKUP(1,1/0,2,FALSE)", ExcelErrorKind::Ref),
        ];

        for (i, (formula, _)) in cases.iter().enumerate() {
            engine
                .set_cell_formula("Sheet1", 10 + i as u32, 10, parse(formula).unwrap())
                .unwrap();
        }
        engine.evaluate_all().unwrap();
        for (i, (formula, expected_kind)) in cases.iter().enumerate() {
            let actual = engine
                .get_cell_value("Sheet1", 10 + i as u32, 10)
                .unwrap_or(LiteralValue::Empty);
            let matched = matches!(&actual, LiteralValue::Error(e) if e.kind == *expected_kind);
            if !matched {
                failures.push(format!(
                    "{mode}: {formula} => got {actual:?}, expected {expected_kind:?}"
                ));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "table evaluation error propagation failures:\n{}",
        failures.join("\n")
    );
}

/// Excess arguments must not mask validation errors in earlier arguments
/// (return index or `range_lookup`), while too-few and excess-argument cases
/// with valid earlier arguments still return `#VALUE!`.
#[test]
fn excess_arguments_do_not_mask_earlier_validation_errors() {
    let mut failures = Vec::new();
    for family in FAMILY_MODES {
        let mode = format!("family={family}");
        let mut engine = runtime_engine(family);
        set_num(&mut engine, "Sheet1", 1, 1, 1.0);
        set_num(&mut engine, "Sheet1", 1, 2, 10.0);
        set_num(&mut engine, "Sheet1", 2, 1, 2.0);
        set_num(&mut engine, "Sheet1", 2, 2, 20.0);

        let cases: &[(&str, ExcelErrorKind)] = &[
            // Index validation error before 5th argument.
            (
                "=VLOOKUP(1,$A$1:$B$2,#DIV/0!,FALSE,99)",
                ExcelErrorKind::Div,
            ),
            (
                "=HLOOKUP(1,$A$1:$B$2,#DIV/0!,FALSE,99)",
                ExcelErrorKind::Div,
            ),
            // range_lookup validation error before 5th argument.
            ("=VLOOKUP(1,$A$1:$B$2,2,#DIV/0!,99)", ExcelErrorKind::Div),
            ("=HLOOKUP(1,$A$1:$B$2,2,#DIV/0!,99)", ExcelErrorKind::Div),
            // Valid earlier args still reject excess 5th argument with #VALUE!.
            ("=VLOOKUP(1,$A$1:$B$2,2,FALSE,99)", ExcelErrorKind::Value),
            ("=HLOOKUP(1,$A$1:$B$2,2,FALSE,99)", ExcelErrorKind::Value),
            // Matches HEAD `dispatch_lookup`: lookup-value-first short-circuit
            // only applies when arity is within `min_args..=schema.len()`.
            ("=VLOOKUP(1/0,$A$1:$B$2,2,FALSE,99)", ExcelErrorKind::Value),
            // Too-few arguments rejected early with #VALUE!.
            ("=VLOOKUP(1,$A$1:$B$2)", ExcelErrorKind::Value),
            ("=HLOOKUP(1,$A$1:$B$2)", ExcelErrorKind::Value),
        ];

        for (i, (formula, _)) in cases.iter().enumerate() {
            engine
                .set_cell_formula("Sheet1", 10 + i as u32, 10, parse(formula).unwrap())
                .unwrap();
        }
        engine.evaluate_all().unwrap();
        for (i, (formula, expected_kind)) in cases.iter().enumerate() {
            let actual = engine
                .get_cell_value("Sheet1", 10 + i as u32, 10)
                .unwrap_or(LiteralValue::Empty);
            let matched = matches!(&actual, LiteralValue::Error(e) if e.kind == *expected_kind);
            if !matched {
                failures.push(format!(
                    "{mode}: {formula} => got {actual:?}, expected {expected_kind:?}"
                ));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "excess-argument validation order failures:\n{}",
        failures.join("\n")
    );
}

/// Ragged provider-returned value arrays must charge `rows * max_row_width`
/// per lifted lookup needle (matching `RangeView::try_from_owned_rows`), not
/// `rows * first_row_width`.
#[test]
fn lifted_lookup_charges_max_row_width_for_ragged_array() {
    let budgets_tight = EvaluationBudgets {
        work: WorkResourceBudget {
            max_work_units: Some(5_000),
        },
        ..EvaluationBudgets::default()
    };
    let budgets_ample = EvaluationBudgets {
        work: WorkResourceBudget {
            max_work_units: Some(50_000),
        },
        ..EvaluationBudgets::default()
    };

    // Row 0 has width 1, row 1 has width 200 -> 2 * 200 = 400 units/needle *
    // 20 needles = 8,000 work units (> 5,000 tight budget), whereas using only
    // row 0's width would undercharge to 40 units.
    for (label, formula, expected_sum) in [
        (
            "VLOOKUP",
            "=SUM(VLOOKUP(SEQUENCE(20)^0,RAGGED_TABLE(),1,FALSE))",
            20.0,
        ),
        (
            "HLOOKUP",
            "=SUM(HLOOKUP(SEQUENCE(20)^0,RAGGED_TABLE(),2,FALSE))",
            200.0,
        ),
    ] {
        let build = |budgets: EvaluationBudgets| -> TestEngine {
            let wb = TestWorkbook::new().with_function(Arc::new(RaggedTableFn));
            let mut engine = Engine::new(wb, runtime_cfg(false).with_evaluation_budgets(budgets));
            engine
                .set_cell_formula("Sheet1", 1, 1, parse(formula).unwrap())
                .unwrap();
            engine
        };

        let mut tight = build(budgets_tight.clone());
        let err = tight.evaluate_all().expect_err(&format!(
            "{label}: 8,000 ragged-array work units must exhaust 5,000-unit budget"
        ));
        assert_eq!(
            resource_reason(&err),
            Some(ResourceExhaustionReason::WorkUnits),
            "{label}: {err:?}"
        );

        let mut ample = build(budgets_ample.clone());
        ample.evaluate_all().unwrap();
        assert_eq!(num(&ample, "Sheet1", 1, 1), expected_sum, "{label}");
    }
}

/// 1,024 ragged rows whose widest row has 16,385 cells: padded, that is
/// 16,778,240 cells, which `RangeView::try_from_owned_rows` refuses (the
/// backstop allows 16,777,216). Only 17,408 values are actually built.
fn oversized_ragged_rows(include_nimpl: bool) -> Vec<Vec<LiteralValue>> {
    let nimpl = LiteralValue::Error(ExcelError::new(ExcelErrorKind::NImpl));
    let mut rows = if include_nimpl {
        vec![vec![LiteralValue::Number(1.0), nimpl.clone()], vec![nimpl]]
    } else {
        vec![
            vec![LiteralValue::Number(1.0)],
            vec![LiteralValue::Number(2.0)],
        ]
    };
    rows.extend((2..1023).map(|_| vec![LiteralValue::Number(2.0)]));
    rows.push(vec![LiteralValue::Number(3.0); 16_385]);
    rows
}

#[derive(Debug)]
struct OversizedRaggedTableFn;

impl Function for OversizedRaggedTableFn {
    fn caps(&self) -> FnCaps {
        FnCaps::PURE
    }

    fn name(&self) -> &'static str {
        "OVERSIZED_RAGGED_TABLE"
    }

    fn min_args(&self) -> usize {
        0
    }

    fn eval<'a, 'b, 'c>(
        &self,
        _args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        Ok(CalcValue::Scalar(LiteralValue::Array(
            oversized_ragged_rows(false),
        )))
    }
}

/// `RETURNS_REFERENCE` provider that returns an oversized raw `LiteralValue::Array`
/// directly from `resolve_reference_or_value` (bypassing `ArgumentHandle::value`),
/// so legacy `resolve_once` hits `RangeView::try_from_owned_rows`'s backstop
/// error before recording `ambiguous_input`. Pass a truthy argument to place
/// `#NIMPL!` at the matched VLOOKUP/HLOOKUP result cells.
#[derive(Debug)]
struct OversizedRefTableFn;

impl Function for OversizedRefTableFn {
    fn caps(&self) -> FnCaps {
        FnCaps::PURE | FnCaps::RETURNS_REFERENCE
    }

    fn name(&self) -> &'static str {
        "OVERSIZED_REF_TABLE"
    }

    fn min_args(&self) -> usize {
        0
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        let include_nimpl = !args.is_empty();
        Ok(CalcValue::Scalar(LiteralValue::Array(
            oversized_ragged_rows(include_nimpl),
        )))
    }

    fn resolve_reference_or_value<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
        _value_fallback: &dyn Fn() -> Result<CalcValue<'b>, ExcelError>,
    ) -> Result<crate::function::FunctionResolution<'b>, ExcelError> {
        let include_nimpl = !args.is_empty();
        Ok(crate::function::FunctionResolution::Value(
            CalcValue::Scalar(LiteralValue::Array(oversized_ragged_rows(include_nimpl))),
        ))
    }
}

/// A value array that `RangeView::try_from_owned_rows` refuses is charged one
/// work unit per lifted needle, as `lookup_cost` charged it through
/// `ArgumentHandle::range_view`, and is still searched as an array.
#[test]
fn lifted_lookup_charges_one_unit_for_array_refused_by_range_conversion() {
    let budgets = EvaluationBudgets {
        work: WorkResourceBudget {
            max_work_units: Some(5_000),
        },
        ..EvaluationBudgets::default()
    };
    for formula in [
        "=SUM(VLOOKUP(SEQUENCE(20)^0,OVERSIZED_RAGGED_TABLE(),1,FALSE))",
        "=SUM(HLOOKUP(SEQUENCE(20)^0,OVERSIZED_RAGGED_TABLE(),1,FALSE))",
    ] {
        let wb = TestWorkbook::new().with_function(Arc::new(OversizedRaggedTableFn));
        let mut engine = Engine::new(
            wb,
            runtime_cfg(false).with_evaluation_budgets(budgets.clone()),
        );
        engine
            .set_cell_formula("Sheet1", 1, 1, parse(formula).unwrap())
            .unwrap();
        engine
            .evaluate_all()
            .unwrap_or_else(|err| panic!("{formula}: {err:?}"));
        assert_eq!(num(&engine, "Sheet1", 1, 1), 20.0, "{formula}");
    }
}

/// A table on a missing sheet does not resolve, so each lifted needle is
/// charged one work unit, as `lookup_cost` charged it, and the lookup reports
/// `#REF!` instead of exhausting the budget with the written 26,000 cells.
#[test]
fn lifted_lookup_charges_one_unit_for_unresolved_bounded_table() {
    let budgets = EvaluationBudgets {
        work: WorkResourceBudget {
            max_work_units: Some(5_000),
        },
        ..EvaluationBudgets::default()
    };
    for formula in [
        "=SUM(VLOOKUP(SEQUENCE(20)^0,MissingSheet!$A$1:$Z$1000,1,FALSE))",
        "=SUM(HLOOKUP(SEQUENCE(20)^0,MissingSheet!$A$1:$Z$1000,1,FALSE))",
    ] {
        let mut engine = Engine::new(
            TestWorkbook::new(),
            runtime_cfg(false).with_evaluation_budgets(budgets.clone()),
        );
        engine
            .set_cell_formula("Sheet1", 1, 1, parse(formula).unwrap())
            .unwrap();
        engine
            .evaluate_all()
            .unwrap_or_else(|err| panic!("{formula}: {err:?}"));
        match engine.get_cell_value("Sheet1", 1, 1) {
            Some(LiteralValue::Error(e)) => assert_eq!(e.kind, ExcelErrorKind::Ref, "{formula}"),
            other => panic!("{formula}: expected #REF!, got {other:?}"),
        }
    }
}

/// Estimating a lifted lookup's cost reads no cell. These HLOOKUPs ask for a
/// row past their table, so they never search: `D1`, in the table's first
/// row, reads the lookup in `C5` without closing a live cycle. `C5` gives
/// `#REF!` (not `#CIRC!`), and an `IFERROR` around it gives its fallback.
#[test]
fn lifted_lookup_cost_estimate_records_no_read() {
    for family in FAMILY_MODES {
        for (formula, expected) in [
            (
                "=SUM(HLOOKUP(SEQUENCE(2)^0,$B$1:$D$2,3,FALSE))",
                LiteralValue::Error(ExcelErrorKind::Ref.into()),
            ),
            (
                "=IFERROR(SUM(HLOOKUP(SEQUENCE(2)^0,$B$1:$D$2,3,FALSE)),7)",
                LiteralValue::Number(7.0),
            ),
        ] {
            let mut engine = Engine::new(TestWorkbook::new(), runtime_cfg(family));
            engine
                .set_cell_formula("Sheet1", 5, 3, parse(formula).unwrap())
                .unwrap();
            engine
                .set_cell_formula("Sheet1", 1, 4, parse("=C5").unwrap())
                .unwrap();
            engine.evaluate_all().unwrap();
            for (row, col) in [(5, 3), (1, 4)] {
                let actual = engine.get_cell_value("Sheet1", row, col);
                let matches = match (&actual, &expected) {
                    (Some(LiteralValue::Error(a)), LiteralValue::Error(e)) => a.kind == e.kind,
                    (Some(LiteralValue::Number(a)), LiteralValue::Number(e)) => a == e,
                    (Some(LiteralValue::Int(a)), LiteralValue::Number(e)) => *a as f64 == *e,
                    _ => false,
                };
                assert!(
                    matches,
                    "family={family} {formula} r{row}c{col}: expected {expected:?}, got {actual:?}"
                );
            }
        }
    }
}

/// Raises cancellation on the context's token, then reports it.
#[derive(Debug)]
struct CancelNowFn;

impl Function for CancelNowFn {
    fn caps(&self) -> FnCaps {
        FnCaps::PURE
    }

    fn name(&self) -> &'static str {
        "CANCEL_NOW"
    }

    fn min_args(&self) -> usize {
        0
    }

    fn eval<'a, 'b, 'c>(
        &self,
        _args: &'c [ArgumentHandle<'a, 'b>],
        ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        ctx.cancellation_token()
            .expect("test context must provide a cancellation token")
            .cancel();
        Err(ExcelError::new(ExcelErrorKind::Cancelled))
    }
}

/// A cancelled table stops the lookup at once, even when a later argument is
/// invalid: an intentional difference from the dispatch before table
/// narrowing, which reported the invalid argument first. A cancelled lookup
/// value keeps its earlier order: `VLOOKUP` reads it first, while `HLOOKUP`
/// reports an index that fails type validation before it.
#[test]
fn lookup_cancellation_order_against_validation_errors() {
    crate::builtins::load_builtins();
    for (formula, expected) in [
        ("=VLOOKUP(1,CANCEL_NOW(),0,FALSE)", None),
        ("=HLOOKUP(1,CANCEL_NOW(),0,FALSE)", None),
        ("=VLOOKUP(1,CANCEL_NOW(),\"bad\",FALSE)", None),
        ("=HLOOKUP(1,CANCEL_NOW(),\"bad\",FALSE)", None),
        ("=VLOOKUP(CANCEL_NOW(),{1,2},0,FALSE)", None),
        ("=HLOOKUP(CANCEL_NOW(),{1,2},0,FALSE)", None),
        ("=VLOOKUP(CANCEL_NOW(),{1,2},\"bad\",FALSE)", None),
        (
            "=HLOOKUP(CANCEL_NOW(),{1,2},\"bad\",FALSE)",
            Some(ExcelErrorKind::Value),
        ),
    ] {
        let token = crate::engine::CancelToken::new();
        let wb = TestWorkbook::new()
            .with_cancellation_token(token.clone())
            .with_function(Arc::new(CancelNowFn));
        let result = wb.interpreter().evaluate_ast(&parse(formula).unwrap());
        match expected {
            None => {
                let error = result.expect_err(formula);
                assert_eq!(error.kind, ExcelErrorKind::Cancelled, "{formula}");
            }
            Some(kind) => match result.map(CalcValue::into_literal) {
                Ok(LiteralValue::Error(error)) => assert_eq!(error.kind, kind, "{formula}"),
                other => panic!("{formula}: expected {kind:?}, got {other:?}"),
            },
        }
        // The lookup value is evaluated before validation fails, as before,
        // so the request is cancelled and the engine commits nothing.
        assert!(token.is_cancelled(), "{formula}");
    }
}

/// Custom function that evaluates its optional first argument and returns
/// `#NIMPL!` so operation-diagnostics tests can distinguish genuine
/// unimplemented roots from inherited/ambiguous lookup inputs.
#[derive(Debug)]
struct UnimplProbeFn {
    name: &'static str,
}

impl Function for UnimplProbeFn {
    fn caps(&self) -> FnCaps {
        FnCaps::PURE
    }

    fn name(&self) -> &'static str {
        self.name
    }

    fn min_args(&self) -> usize {
        0
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [ArgumentHandle<'a, 'b>],
        _ctx: &dyn FunctionContext<'b>,
    ) -> Result<CalcValue<'b>, ExcelError> {
        if let Some(arg) = args.first() {
            let _ = arg.value()?;
        }
        Err(ExcelError::new(ExcelErrorKind::NImpl))
    }
}

/// A stored `#NIMPL!` (or formula-produced `#NIMPL!`) in the selected result
/// cell of bounded or full-reference `VLOOKUP`/`HLOOKUP` must not be
/// attributed to the lookup builtin by operation diagnostics, while preserving
/// narrowed read sets and pre-validation read timing when diagnostics are on.
#[test]
fn lookup_stored_nimpl_is_not_attributed_to_vlookup_or_hlookup() {
    use crate::engine::live_edges::{ReadLog, RecordingContext};
    use crate::interpreter::Interpreter;
    use crate::operation_diagnostics::UnavailableOperation;

    crate::builtins::load_builtins();
    let nimpl = LiteralValue::Error(ExcelError::new(ExcelErrorKind::NImpl));

    for family in FAMILY_MODES {
        let mode = format!("family={family}");

        // Part A: stored literal #NIMPL! in bounded and unbounded tables.
        let mut engine = runtime_engine(family);
        engine.add_sheet("Sheet2").unwrap();
        engine.enable_operation_diagnostics(16);

        // Vertical table on Sheet1 ($A$1:$C$3): B1 holds stored #NIMPL!.
        for r in 1..=3u32 {
            set_num(&mut engine, "Sheet1", r, 1, f64::from(r));
            set_num(&mut engine, "Sheet1", r, 3, f64::from(r) * 100.0);
        }
        engine
            .set_cell_value("Sheet1", 1, 2, nimpl.clone())
            .unwrap();
        set_num(&mut engine, "Sheet1", 2, 2, 20.0);
        set_num(&mut engine, "Sheet1", 3, 2, 30.0);

        // Horizontal table on Sheet2 ($A$1:$C$3): A2 holds stored #NIMPL!.
        for c in 1..=3u32 {
            set_num(&mut engine, "Sheet2", 1, c, f64::from(c));
            set_num(&mut engine, "Sheet2", 3, c, f64::from(c) * 100.0);
        }
        engine
            .set_cell_value("Sheet2", 2, 1, nimpl.clone())
            .unwrap();
        set_num(&mut engine, "Sheet2", 2, 2, 20.0);
        set_num(&mut engine, "Sheet2", 2, 3, 30.0);

        set_formulas(
            &mut engine,
            "Sheet1",
            Api::Single,
            &[
                (1, 5, "=VLOOKUP(1,$A$1:$C$3,2,FALSE)".to_string()),
                (2, 5, "=VLOOKUP(1,$A$1:$C$3,2,TRUE)".to_string()),
                (3, 5, "=IFERROR(VLOOKUP(1,$A$1:$C$3,2,FALSE),7)".to_string()),
                (4, 5, "=VLOOKUP(1,$A:$C,2,FALSE)".to_string()),
            ],
        )
        .unwrap();
        set_formulas(
            &mut engine,
            "Sheet2",
            Api::Single,
            &[
                (5, 1, "=HLOOKUP(1,$A$1:$C$3,2,FALSE)".to_string()),
                (6, 1, "=HLOOKUP(1,$A$1:$C$3,2,TRUE)".to_string()),
                (7, 1, "=IFERROR(HLOOKUP(1,$A$1:$C$3,2,FALSE),7)".to_string()),
                (8, 1, "=HLOOKUP(1,$1:$3,2,FALSE)".to_string()),
            ],
        )
        .unwrap();

        engine.evaluate_all().unwrap();

        for (sheet, row, col) in [
            ("Sheet1", 1, 5),
            ("Sheet1", 2, 5),
            ("Sheet1", 4, 5),
            ("Sheet2", 5, 1),
            ("Sheet2", 6, 1),
            ("Sheet2", 8, 1),
        ] {
            match engine.get_cell_value(sheet, row, col) {
                Some(LiteralValue::Error(e)) => {
                    assert_eq!(e.kind, ExcelErrorKind::NImpl, "{mode} {sheet}!r{row}c{col}");
                }
                other => panic!("{mode} {sheet}!r{row}c{col}: expected #NIMPL!, got {other:?}"),
            }
        }
        assert_eq!(num(&engine, "Sheet1", 3, 5), 7.0, "{mode}: IFERROR VLOOKUP");
        assert_eq!(num(&engine, "Sheet2", 7, 1), 7.0, "{mode}: IFERROR HLOOKUP");

        let report = engine.operation_diagnostics().unwrap().unwrap();
        assert!(
            report.roots.is_empty(),
            "{mode}: stored #NIMPL! must not be attributed to VLOOKUP/HLOOKUP: {report:?}"
        );
        assert_eq!(report.logical_cell_reason_count, 0, "{mode}: {report:?}");

        // Part B: read narrowing and pre-validation read timing stay intact
        // when operation diagnostics are active (no full-table resolution).
        engine.enable_operation_diagnostics(16);
        let sid1 = engine.sheet_id("Sheet1").unwrap();
        let sid2 = engine.sheet_id("Sheet2").unwrap();

        let v_log = ReadLog::default();
        let v_ctx = RecordingContext::new(&engine, &v_log);
        let v_cell = CellRef::new(sid1, Coord::from_excel(10, 5, true, true));
        let v_val = Interpreter::new_with_cell(&v_ctx, "Sheet1", v_cell)
            .evaluate_ast(&parse("=VLOOKUP(1,$A$1:$C$3,2,FALSE)").unwrap())
            .unwrap()
            .into_literal();
        assert!(matches!(v_val, LiteralValue::Error(e) if e.kind == ExcelErrorKind::NImpl));
        assert_eq!(
            v_log.take(),
            vec![(sid1, 0, 0, 2, 0), (sid1, 0, 1, 0, 1)],
            "{mode}: bounded VLOOKUP with diagnostics on must read only A1:A3 and B1"
        );

        let h_log = ReadLog::default();
        let h_ctx = RecordingContext::new(&engine, &h_log);
        let h_cell = CellRef::new(sid2, Coord::from_excel(10, 1, true, true));
        let h_val = Interpreter::new_with_cell(&h_ctx, "Sheet2", h_cell)
            .evaluate_ast(&parse("=HLOOKUP(1,$A$1:$C$3,2,FALSE)").unwrap())
            .unwrap()
            .into_literal();
        assert!(matches!(h_val, LiteralValue::Error(e) if e.kind == ExcelErrorKind::NImpl));
        assert_eq!(
            h_log.take(),
            vec![(sid2, 0, 0, 0, 2), (sid2, 1, 0, 1, 0)],
            "{mode}: bounded HLOOKUP with diagnostics on must read only A1:C1 and A2"
        );

        // Invalid later argument fails before any search-axis read occurs.
        let invalid_log = ReadLog::default();
        let invalid_ctx = RecordingContext::new(&engine, &invalid_log);
        for (sheet, cell, formula) in [
            ("Sheet1", v_cell, "=VLOOKUP(1,$A$1:$C$3,#DIV/0!,FALSE)"),
            ("Sheet2", h_cell, "=HLOOKUP(1,$A$1:$C$3,#DIV/0!,FALSE)"),
        ] {
            let val = Interpreter::new_with_cell(&invalid_ctx, sheet, cell)
                .evaluate_ast(&parse(formula).unwrap())
                .unwrap()
                .into_literal();
            assert!(
                matches!(&val, LiteralValue::Error(e) if e.kind == ExcelErrorKind::Div),
                "{mode} {formula}: expected #DIV/0!, got {val:?}"
            );
            assert!(
                invalid_log.take().is_empty(),
                "{mode} {formula}: classify_table must not read table before validation fails"
            );
        }

        let direct_report = engine.operation_diagnostics().unwrap().unwrap();
        assert!(
            direct_report.roots.is_empty(),
            "{mode}: direct tree evaluation with stored #NIMPL! must record no lookup root: {direct_report:?}"
        );

        // Part C: formula-produced #NIMPL! in the selected cell attributes only
        // the real leaf (CELL/format), never the downstream VLOOKUP/HLOOKUP.
        let mut leaf_engine = runtime_engine(family);
        leaf_engine.add_sheet("Sheet2").unwrap();
        leaf_engine.enable_operation_diagnostics(16);
        set_num(&mut leaf_engine, "Sheet1", 1, 1, 1.0);
        set_num(&mut leaf_engine, "Sheet1", 2, 1, 2.0);
        set_num(&mut leaf_engine, "Sheet1", 2, 2, 20.0);
        set_num(&mut leaf_engine, "Sheet2", 1, 1, 1.0);
        set_num(&mut leaf_engine, "Sheet2", 1, 2, 2.0);
        set_num(&mut leaf_engine, "Sheet2", 2, 2, 20.0);
        set_formulas(
            &mut leaf_engine,
            "Sheet1",
            Api::Single,
            &[
                (1, 2, "=CELL(\"format\",Z1)".to_string()),
                (1, 5, "=VLOOKUP(1,$A$1:$B$2,2,FALSE)".to_string()),
            ],
        )
        .unwrap();
        set_formulas(
            &mut leaf_engine,
            "Sheet2",
            Api::Single,
            &[
                (2, 1, "=CELL(\"format\",Z1)".to_string()),
                (5, 1, "=HLOOKUP(1,$A$1:$B$2,2,FALSE)".to_string()),
            ],
        )
        .unwrap();
        leaf_engine.evaluate_all().unwrap();
        let leaf_report = leaf_engine.operation_diagnostics().unwrap().unwrap();
        assert_eq!(
            leaf_report.logical_cell_reason_count, 2,
            "{mode}: expected only the two CELL roots: {leaf_report:?}"
        );
        assert!(
            leaf_report.roots.iter().all(|root| matches!(
                root.operation.as_ref(),
                UnavailableOperation::UnimplementedFunctionMode { name, mode }
                    if name == "CELL" && *mode == "format"
            )),
            "{mode}: unexpected lookup attribution alongside CELL roots: {leaf_report:?}"
        );
    }
}

/// Recording diagnostics from the lookup result must leave unrelated scalar
/// and invalid table inputs untainted, preserve sibling, later-argument,
/// inactive, and suppressed scopes, and leave cancellation timing intact.
#[test]
fn lookup_range_diagnostics_preserve_unrelated_args_scopes_and_cancellation() {
    use crate::interpreter::Interpreter;
    use crate::operation_diagnostics::{Mode, UnavailableOperation};
    use crate::traits::EvaluationContext;

    crate::builtins::load_builtins();
    let nimpl = LiteralValue::Error(ExcelError::new(ExcelErrorKind::NImpl));

    let make_wb = |token: Option<crate::engine::CancelToken>| {
        let mut wb = TestWorkbook::new()
            .with_function(Arc::new(UnimplProbeFn {
                name: "UNIMPL_WRAPPER",
            }))
            .with_function(Arc::new(UnimplProbeFn { name: "UNIMPL_IDX" }))
            .with_function(Arc::new(UnimplProbeFn {
                name: "UNIMPL_SIBLING",
            }))
            .with_function(Arc::new(UnimplProbeFn {
                name: "UNIMPL_ACTIVE",
            }))
            .with_function(Arc::new(OversizedRefTableFn))
            .with_function(Arc::new(CancelNowFn));
        if let Some(tok) = token {
            wb = wb.with_cancellation_token(tok);
        }
        wb
    };

    // 1. Unrelated scalar tables, unresolved symbolic references, and an
    //    oversized `RETURNS_REFERENCE` raw array (which legacy `resolve_once`
    //    rejected in `try_from_owned_rows` before marking `ambiguous_input`)
    //    must not hide an enclosing genuine `UNIMPL_WRAPPER` root.
    for family in FAMILY_MODES {
        let mode = format!("family={family}");
        let mut engine = Engine::new(make_wb(None), runtime_cfg(family));
        engine.enable_operation_diagnostics(16);
        let wrapper_cases = [
            "=UNIMPL_WRAPPER(VLOOKUP(1,42,1,FALSE))",
            "=UNIMPL_WRAPPER(HLOOKUP(1,42,1,FALSE))",
            "=UNIMPL_WRAPPER(IFERROR(VLOOKUP(1,NoSuchTableName,\"bad\",FALSE),0))",
            "=UNIMPL_WRAPPER(IFERROR(HLOOKUP(1,NoSuchTableName,\"bad\",FALSE),0))",
            "=UNIMPL_WRAPPER(IFERROR(VLOOKUP(1,NoSuchTableName,2,FALSE),0))",
            "=UNIMPL_WRAPPER(IFERROR(HLOOKUP(1,NoSuchTableName,2,FALSE),0))",
            "=UNIMPL_WRAPPER(IFERROR(VLOOKUP(1,MissingSheet!$A$1:$B$2,\"bad\",FALSE),0))",
            "=UNIMPL_WRAPPER(IFERROR(HLOOKUP(1,MissingSheet!$A$1:$B$2,\"bad\",FALSE),0))",
            "=UNIMPL_WRAPPER(IFERROR(VLOOKUP(1,OVERSIZED_REF_TABLE(),\"bad\",FALSE),0))",
            "=UNIMPL_WRAPPER(IFERROR(HLOOKUP(1,OVERSIZED_REF_TABLE(),\"bad\",FALSE),0))",
        ];
        let wrapper_formulas: Vec<_> = wrapper_cases
            .iter()
            .enumerate()
            .map(|(idx, f)| (idx as u32 + 1, 1, (*f).to_string()))
            .collect();
        set_formulas(&mut engine, "Sheet1", Api::Single, &wrapper_formulas).unwrap();
        engine.evaluate_all().unwrap();
        let report = engine.operation_diagnostics().unwrap().unwrap();
        assert_eq!(
            report.logical_cell_reason_count,
            wrapper_cases.len(),
            "{mode}: invalid/unused lookup tables must not hide enclosing UNIMPL_WRAPPER: {report:?}"
        );
        assert!(
            report.roots.iter().all(|root| matches!(
                root.operation.as_ref(),
                UnavailableOperation::UnimplementedFunction { name } if name == "UNIMPL_WRAPPER"
            )),
            "{mode}: {report:?}"
        );

        // Companion control: when an oversized `RETURNS_REFERENCE` raw array
        // actually yields `#NIMPL!` from the matched cell, neither VLOOKUP nor
        // HLOOKUP is attributed as unimplemented.
        let mut oversized_nimpl = Engine::new(make_wb(None), runtime_cfg(family));
        oversized_nimpl.enable_operation_diagnostics(16);
        set_formulas(
            &mut oversized_nimpl,
            "Sheet1",
            Api::Single,
            &[
                (
                    1,
                    1,
                    "=VLOOKUP(1,OVERSIZED_REF_TABLE(1),2,FALSE)".to_string(),
                ),
                (
                    2,
                    1,
                    "=HLOOKUP(1,OVERSIZED_REF_TABLE(1),2,FALSE)".to_string(),
                ),
            ],
        )
        .unwrap();
        oversized_nimpl.evaluate_all().unwrap();
        for row in [1, 2] {
            match oversized_nimpl.get_cell_value("Sheet1", row, 1) {
                Some(LiteralValue::Error(e)) => {
                    assert_eq!(e.kind, ExcelErrorKind::NImpl, "{mode} r{row}c1");
                }
                other => panic!("{mode} r{row}c1: expected #NIMPL!, got {other:?}"),
            }
        }
        let orep = oversized_nimpl.operation_diagnostics().unwrap().unwrap();
        assert!(
            orep.roots.is_empty(),
            "{mode}: matched #NIMPL! from oversized provider array must not blame lookup: {orep:?}"
        );

        // 2. Later-argument, sibling, and inactive-branch scopes stay intact.
        let mut scoped = Engine::new(make_wb(None), runtime_cfg(family));
        scoped.add_sheet("Sheet2").unwrap();
        scoped.enable_operation_diagnostics(16);
        set_num(&mut scoped, "Sheet1", 1, 1, 1.0);
        set_num(&mut scoped, "Sheet1", 2, 1, 2.0);
        scoped
            .set_cell_value("Sheet1", 1, 2, nimpl.clone())
            .unwrap();
        set_num(&mut scoped, "Sheet1", 2, 2, 20.0);
        set_num(&mut scoped, "Sheet2", 1, 1, 1.0);
        set_num(&mut scoped, "Sheet2", 1, 2, 2.0);
        scoped
            .set_cell_value("Sheet2", 2, 1, nimpl.clone())
            .unwrap();
        set_num(&mut scoped, "Sheet2", 2, 2, 20.0);

        set_formulas(
            &mut scoped,
            "Sheet1",
            Api::Single,
            &[
                (1, 5, "=VLOOKUP(1,$A$1:$B$2,UNIMPL_IDX(),FALSE)".to_string()),
                (
                    2,
                    5,
                    "=IFERROR(VLOOKUP(1,$A$1:$B$2,2,FALSE),0)+IFERROR(UNIMPL_SIBLING(),5)"
                        .to_string(),
                ),
                (
                    3,
                    5,
                    "=IF(FALSE,VLOOKUP(1,$A$1:$B$2,2,FALSE),UNIMPL_ACTIVE())".to_string(),
                ),
            ],
        )
        .unwrap();
        set_formulas(
            &mut scoped,
            "Sheet2",
            Api::Single,
            &[
                (5, 1, "=HLOOKUP(1,$A$1:$B$2,UNIMPL_IDX(),FALSE)".to_string()),
                (
                    6,
                    1,
                    "=IFERROR(HLOOKUP(1,$A$1:$B$2,2,FALSE),0)+IFERROR(UNIMPL_SIBLING(),5)"
                        .to_string(),
                ),
                (
                    7,
                    1,
                    "=IF(FALSE,HLOOKUP(1,$A$1:$B$2,2,FALSE),UNIMPL_ACTIVE())".to_string(),
                ),
            ],
        )
        .unwrap();
        scoped.evaluate_all().unwrap();
        assert_eq!(num(&scoped, "Sheet1", 2, 5), 5.0, "{mode}");
        assert_eq!(num(&scoped, "Sheet2", 6, 1), 5.0, "{mode}");
        let srep = scoped.operation_diagnostics().unwrap().unwrap();
        let mut names: Vec<&str> = srep
            .roots
            .iter()
            .map(|r| match r.operation.as_ref() {
                UnavailableOperation::UnimplementedFunction { name } => name.as_str(),
                other => panic!("{mode}: unexpected operation {other:?}"),
            })
            .collect();
        names.sort_unstable();
        assert_eq!(
            names,
            vec![
                "UNIMPL_ACTIVE",
                "UNIMPL_ACTIVE",
                "UNIMPL_IDX",
                "UNIMPL_IDX",
                "UNIMPL_SIBLING",
                "UNIMPL_SIBLING",
            ],
            "{mode}: lookup range taint must not hide real roots or blame VLOOKUP/HLOOKUP: {srep:?}"
        );

        // 3. Suppressed diagnostic scope must not leak range taint outward.
        scoped.enable_operation_diagnostics(16);
        let sid1 = scoped.sheet_id("Sheet1").unwrap();
        let sid2 = scoped.sheet_id("Sheet2").unwrap();
        let collector = scoped.operation_diagnostic_collector().unwrap();
        let outer = collector.scope(Mode::Inherit);
        {
            let _suppressed = collector.scope(Mode::Suppressed);
            for (sheet, sid, formula) in [
                ("Sheet1", sid1, "=VLOOKUP(1,$A$1:$B$2,2,FALSE)"),
                ("Sheet2", sid2, "=HLOOKUP(1,$A$1:$B$2,2,FALSE)"),
            ] {
                let cell = CellRef::new(sid, Coord::from_excel(10, 10, true, true));
                let val = Interpreter::new_with_cell(&scoped, sheet, cell)
                    .evaluate_ast(&parse(formula).unwrap())
                    .unwrap()
                    .into_literal();
                assert!(matches!(val, LiteralValue::Error(e) if e.kind == ExcelErrorKind::NImpl));
            }
        }
        assert!(
            !outer.tainted(),
            "{mode}: suppressed scope must not leak lookup range taint to outer scope"
        );
        drop(outer);

        // 4. Cancellation during table evaluation with diagnostics active stops
        //    before later-argument validation and records zero roots.
        for formula in [
            "=VLOOKUP(1,CANCEL_NOW(),0,FALSE)",
            "=HLOOKUP(1,CANCEL_NOW(),0,FALSE)",
            "=VLOOKUP(1,CANCEL_NOW(),\"bad\",FALSE)",
            "=HLOOKUP(1,CANCEL_NOW(),\"bad\",FALSE)",
        ] {
            let token = crate::engine::CancelToken::new();
            let mut cancel_engine = Engine::new(make_wb(Some(token.clone())), runtime_cfg(family));
            cancel_engine.enable_operation_diagnostics(16);
            cancel_engine
                .set_cell_formula("Sheet1", 1, 1, parse(formula).unwrap())
                .unwrap();
            let err = cancel_engine
                .evaluate_all_cancellable(token.clone())
                .expect_err(&format!("{mode} {formula}: expected Cancelled"));
            assert_eq!(err.kind, ExcelErrorKind::Cancelled, "{mode} {formula}");
            assert!(token.is_cancelled(), "{mode} {formula}");
            let crep = cancel_engine.operation_diagnostics().unwrap().unwrap();
            assert!(
                crep.roots.is_empty(),
                "{mode} {formula}: cancelled lookup must record no roots: {crep:?}"
            );
        }
    }
}

/* ──────────────────────── 6. Scale (Part C) ──────────────────────────── */

/// INDEX-based static-SCC period chain laid out against row-major cell order
/// across multiple period counts (10, 20, 40). Asserts exact values, one
/// uncapped phantom SCC, and linear topological-sweep settling (`2` passes,
/// `6P - 3` member evaluations) under both `family_execution` modes and both
/// `CyclePolicy::Error` and `Iterate`.
#[test]
fn settle_sweep_on_period_chain() {
    for family in FAMILY_MODES {
        for use_iterate in [false, true] {
            for periods in [10u32, 20u32, 40u32] {
                let mut engine = if use_iterate {
                    iterate_engine(family, 100, 0.001)
                } else {
                    runtime_engine(family)
                };
                let last_col = col_letters(periods + 1);
                let row4_range = format!("$B$4:${last_col}$4");

                let mut formulas = Vec::with_capacity((periods * 3) as usize);
                for p in 1..=periods {
                    let col = p + 1;
                    let col_str = col_letters(col);
                    set_num(&mut engine, "Sheet1", 1, col, f64::from(p));
                    formulas.push((
                        2,
                        col,
                        format!("=IF({col_str}1=1,10,INDEX({row4_range},1,{col_str}1-1)+10)"),
                    ));
                    formulas.push((3, col, format!("={col_str}2+1")));
                    formulas.push((4, col, format!("={col_str}3+2")));
                }
                set_formulas(&mut engine, "Sheet1", Api::Single, &formulas).unwrap();
                let res = engine.evaluate_all().unwrap();
                assert_eq!(
                    res.cycle_errors, 0,
                    "family={family} iterate={use_iterate} periods={periods}"
                );

                for p in 1..=periods {
                    let col = p + 1;
                    let base = 13.0 * f64::from(p - 1);
                    assert_eq!(num(&engine, "Sheet1", 2, col), 10.0 + base);
                    assert_eq!(num(&engine, "Sheet1", 3, col), 11.0 + base);
                    assert_eq!(num(&engine, "Sheet1", 4, col), 13.0 + base);
                }

                let t = engine.last_cycle_telemetry();
                let ctx = format!("family={family} iterate={use_iterate} periods={periods}");
                assert_phantom_scc_telemetry(&engine, &ctx);
                assert_eq!(t.capped_sccs, 0, "{ctx}: {t:?}");
                assert_eq!(t.iterated_sccs, 0, "{ctx}: {t:?}");
                assert_eq!(t.members_evaluated, (periods * 3) as usize, "{ctx}: {t:?}");
                assert_eq!(
                    t.max_passes_single_scc, t.settle_passes_total,
                    "{ctx}: {t:?}"
                );
                assert_eq!(t.settle_passes_total, 2, "{ctx}: {t:?}");
                assert_eq!(
                    t.member_evaluations,
                    (6 * periods - 3) as usize,
                    "{ctx}: {t:?}"
                );
                assert_eq!(t.topo_settled_sccs, 1, "{ctx}: {t:?}");
                assert_eq!(t.settle_fallbacks, 0, "{ctx}: {t:?}");
                if !use_iterate {
                    eprintln!(
                        "[scale/index] family={family} periods={periods} members={} \
                         settle_passes_total={} max_passes_single_scc={} member_evaluations={}",
                        t.members_evaluated,
                        t.settle_passes_total,
                        t.max_passes_single_scc,
                        t.member_evaluations,
                    );
                }
            }
        }
    }
}

/// HLOOKUP repeat of the period-chain scale probe after Part A: Row 2 sits
/// outside the table `$B$4:$<last>$6` and reads previous-period Row 6 via
/// narrowed `HLOOKUP`, forming a single static phantom SCC of `3P` members
/// across `P = 10, 20, 40`.
#[test]
fn settle_sweep_on_hlookup_period_chain() {
    for family in FAMILY_MODES {
        for periods in [10u32, 20u32, 40u32] {
            let mut engine = runtime_engine(family);
            let last_col = col_letters(periods + 1);
            let table_range = format!("$B$4:${last_col}$6");

            let mut formulas = Vec::with_capacity((periods * 3) as usize);
            for p in 1..=periods {
                let col = p + 1;
                let col_str = col_letters(col);
                set_num(&mut engine, "Sheet1", 4, col, f64::from(p));
                formulas.push((
                    2,
                    col,
                    format!("=IFERROR(HLOOKUP({col_str}4-1,{table_range},3,FALSE),0)+10"),
                ));
                formulas.push((5, col, format!("={col_str}2+1")));
                formulas.push((6, col, format!("={col_str}5+2")));
            }
            set_formulas(&mut engine, "Sheet1", Api::Single, &formulas).unwrap();
            let res = engine.evaluate_all().unwrap();
            assert_eq!(res.cycle_errors, 0, "family={family} periods={periods}");

            for p in 1..=periods {
                let col = p + 1;
                let base = 13.0 * f64::from(p - 1);
                assert_eq!(num(&engine, "Sheet1", 2, col), 10.0 + base);
                assert_eq!(num(&engine, "Sheet1", 5, col), 11.0 + base);
                assert_eq!(num(&engine, "Sheet1", 6, col), 13.0 + base);
            }

            let t = engine.last_cycle_telemetry();
            let ctx = format!("hlookup scale family={family} periods={periods}");
            assert_phantom_scc_telemetry(&engine, &ctx);
            assert_eq!(t.capped_sccs, 0, "{ctx}: {t:?}");
            assert_eq!(t.iterated_sccs, 0, "{ctx}: {t:?}");
            assert_eq!(t.members_evaluated, (periods * 3) as usize, "{ctx}: {t:?}");
            assert_eq!(
                t.max_passes_single_scc, t.settle_passes_total,
                "{ctx}: {t:?}"
            );
            assert_eq!(t.settle_passes_total, 2, "{ctx}: {t:?}");
            assert_eq!(
                t.member_evaluations,
                (6 * periods - 3) as usize,
                "{ctx}: {t:?}"
            );
            assert_eq!(t.topo_settled_sccs, 1, "{ctx}: {t:?}");
            assert_eq!(t.settle_fallbacks, 0, "{ctx}: {t:?}");
            eprintln!(
                "[scale/hlookup] family={family} periods={periods} members={} \
                 settle_passes_total={} max_passes_single_scc={} member_evaluations={}",
                t.members_evaluated,
                t.settle_passes_total,
                t.max_passes_single_scc,
                t.member_evaluations,
            );
        }
    }
}

/// Value-dependent branch flips (`A2 = IF(A1=100, A4, A1+1)`) preserve
/// reclassification and exact final values under the frontier settle scheduler
/// (both acyclic flips onto later-ordered dependencies and live-cycle flips
/// under `Error` and `Iterate`).
#[test]
fn settle_sweep_value_dependent_branch_flips_preserve_reclassification() {
    for family in FAMILY_MODES {
        // 1. Acyclic branch flip onto a dependency ordered later in Pass-1
        //    topo (`[A5, A1, A2, A3, A4]`): settles to exact values without
        //    pinning two passes.
        let mut engine = runtime_engine(family);
        set_formulas(
            &mut engine,
            "Sheet1",
            Api::Single,
            &[
                (1, 1, "=IF(TRUE,A5,A2)".to_string()),
                (2, 1, "=IF(A1=100,A4,A1+1)".to_string()),
                (3, 1, "=IF(TRUE,A2+10,A4)".to_string()),
                (4, 1, "=IF(TRUE,A1*5,A3)".to_string()),
                (5, 1, "=IF(TRUE,100,A3)".to_string()),
            ],
        )
        .unwrap();
        let res = engine.evaluate_all().unwrap();
        assert_eq!(res.cycle_errors, 0, "acyclic branch flip family={family}");
        assert_eq!(num(&engine, "Sheet1", 1, 1), 100.0);
        assert_eq!(num(&engine, "Sheet1", 2, 1), 500.0);
        assert_eq!(num(&engine, "Sheet1", 3, 1), 510.0);
        assert_eq!(num(&engine, "Sheet1", 4, 1), 500.0);
        assert_eq!(num(&engine, "Sheet1", 5, 1), 100.0);

        let t = engine.last_cycle_telemetry();
        assert_phantom_scc_telemetry(&engine, &format!("acyclic branch flip family={family}"));
        assert_eq!(t.capped_sccs, 0, "family={family}: {t:?}");
        assert_eq!(t.members_evaluated, 5, "family={family}: {t:?}");
        assert_eq!(
            t.settle_passes_total, 3,
            "expected one reclassification + final sweep, family={family}: {t:?}"
        );
        assert_eq!(t.member_evaluations, 10, "family={family}: {t:?}");
        assert_eq!(t.topo_settled_sccs, 1, "family={family}: {t:?}");
        assert_eq!(t.settle_fallbacks, 0, "family={family}: {t:?}");

        // 2. Live-cycle branch flip closing `A2 -> A4 -> A3 -> A2`.
        let live_cycle_formulas = [
            (1, 1, "=IF(TRUE,A5,A2)".to_string()),
            (2, 1, "=IF(A1=100,A4,A1+1)".to_string()),
            (3, 1, "=IF(TRUE,A2+10,A4)".to_string()),
            (4, 1, "=IF(TRUE,A3*0+50,A5)".to_string()),
            (5, 1, "=IF(TRUE,100,A3)".to_string()),
        ];

        // Under Error: reclassification stamps {A2, A3, A4} #CIRC! and preserves A1/A5.
        let mut err_engine = runtime_engine(family);
        set_formulas(&mut err_engine, "Sheet1", Api::Single, &live_cycle_formulas).unwrap();
        let err_res = err_engine.evaluate_all().unwrap();
        assert_eq!(
            err_res.cycle_errors, 1,
            "live-cycle flip Error family={family}"
        );
        assert_eq!(num(&err_engine, "Sheet1", 1, 1), 100.0);
        assert!(is_circ(&err_engine, "Sheet1", 2, 1));
        assert!(is_circ(&err_engine, "Sheet1", 3, 1));
        assert!(is_circ(&err_engine, "Sheet1", 4, 1));
        assert_eq!(num(&err_engine, "Sheet1", 5, 1), 100.0);
        let et = err_engine.last_cycle_telemetry();
        assert_eq!(et.static_sccs, 1, "family={family}: {et:?}");
        assert_eq!(et.live_cycles_witnessed, 1, "family={family}: {et:?}");
        assert_eq!(et.circ_cells_stamped, 3, "family={family}: {et:?}");
        assert_eq!(et.phantom_sccs, 0, "family={family}: {et:?}");
        assert_eq!(et.capped_sccs, 0, "family={family}: {et:?}");

        // Under Iterate: reclassification switches into iteration and converges.
        let mut iter_engine = iterate_engine(family, 100, 0.001);
        set_formulas(
            &mut iter_engine,
            "Sheet1",
            Api::Single,
            &live_cycle_formulas,
        )
        .unwrap();
        let iter_res = iter_engine.evaluate_all().unwrap();
        assert_eq!(
            iter_res.cycle_errors, 0,
            "live-cycle flip Iterate family={family}"
        );
        assert_eq!(num(&iter_engine, "Sheet1", 1, 1), 100.0);
        assert_eq!(num(&iter_engine, "Sheet1", 2, 1), 50.0);
        assert_eq!(num(&iter_engine, "Sheet1", 3, 1), 60.0);
        assert_eq!(num(&iter_engine, "Sheet1", 4, 1), 50.0);
        assert_eq!(num(&iter_engine, "Sheet1", 5, 1), 100.0);
        let it = iter_engine.last_cycle_telemetry();
        assert_eq!(it.static_sccs, 1, "family={family}: {it:?}");
        assert_eq!(it.live_cycles_witnessed, 1, "family={family}: {it:?}");
        assert_eq!(it.iterated_sccs, 1, "family={family}: {it:?}");
        assert_eq!(it.converged_sccs, 1, "family={family}: {it:?}");
        assert_eq!(it.circ_cells_stamped, 0, "family={family}: {it:?}");
        assert_eq!(it.capped_sccs, 0, "family={family}: {it:?}");
    }
}

/// Frontier-scheduler mid-settle live-cycle boundary regression (`A2 <-> A4`):
/// Pass 2 updates `A1=100`, Pass 3 updates `A2` (flipping onto `A4`) and
/// `A3=500`, and classification stamps `A2`/`A4` `#CIRC!` before `A4` can drop
/// its edge to `A2`.
#[test]
fn settle_sweep_preserves_mid_settle_live_cycle_classification() {
    for family in FAMILY_MODES {
        let mut engine = runtime_engine(family);
        set_formulas(
            &mut engine,
            "Sheet1",
            Api::Single,
            &[
                (1, 1, "=IF(TRUE,A5,A2)".to_string()),
                (2, 1, "=IF(A1=100,A4,A1+1)".to_string()),
                (3, 1, "=IF(TRUE,A1*5,A2)".to_string()),
                (4, 1, "=IF(A3=0,A2,50)".to_string()),
                (5, 1, "=IF(TRUE,100,A3)".to_string()),
            ],
        )
        .unwrap();
        let res = engine.evaluate_all().unwrap();
        let t = engine.last_cycle_telemetry();
        eprintln!(
            "[blocker1] family={family} cycle_errors={} A1={:?} A2={:?} A3={:?} A4={:?} A5={:?} telemetry={t:?}",
            res.cycle_errors,
            engine.get_cell_value("Sheet1", 1, 1),
            engine.get_cell_value("Sheet1", 2, 1),
            engine.get_cell_value("Sheet1", 3, 1),
            engine.get_cell_value("Sheet1", 4, 1),
            engine.get_cell_value("Sheet1", 5, 1),
        );
        assert_eq!(res.cycle_errors, 1, "family={family}: {t:?}");
        assert_eq!(num(&engine, "Sheet1", 1, 1), 100.0);
        assert!(is_circ(&engine, "Sheet1", 2, 1), "A2 must be #CIRC!");
        assert_eq!(num(&engine, "Sheet1", 3, 1), 500.0);
        assert!(is_circ(&engine, "Sheet1", 4, 1), "A4 must be #CIRC!");
        assert_eq!(num(&engine, "Sheet1", 5, 1), 100.0);
        assert_eq!(t.static_sccs, 1, "family={family}: {t:?}");
        assert_eq!(t.live_cycles_witnessed, 1, "family={family}: {t:?}");
        assert_eq!(t.circ_cells_stamped, 2, "family={family}: {t:?}");
        assert_eq!(t.phantom_sccs, 0, "family={family}: {t:?}");
        assert_eq!(t.capped_sccs, 0, "family={family}: {t:?}");
        assert_eq!(t.settle_passes_total, 4, "family={family}: {t:?}");
    }
}

/// Shared 8-cell hop-skew ("glitch") SCC setup where `A2` is 1 hop from `A1`
/// while `A5` is 3 hops from `A1` (`A1 -> A3 -> A4 -> A5`), so Pass 4 observes
/// `A2 = 10` alongside `A5 = 0` in `A6`.
fn build_hop_skew_engine(
    family: bool,
    a6_formula: &str,
    seed_numbers: &[(u32, u32, f64)],
) -> TestEngine {
    let mut engine = runtime_engine(family);
    for &(row, col, val) in seed_numbers {
        set_num(&mut engine, "Sheet1", row, col, val);
    }
    set_formulas(
        &mut engine,
        "Sheet1",
        Api::Single,
        &[
            (1, 1, "=IF(TRUE,A8,A7)".to_string()),
            (2, 1, "=A1".to_string()),
            (3, 1, "=A1".to_string()),
            (4, 1, "=A3".to_string()),
            (5, 1, "=A4".to_string()),
            (6, 1, a6_formula.to_string()),
            (7, 1, "=IF(TRUE,A6,A8)".to_string()),
            (8, 1, "=IF(TRUE,10,A7)".to_string()),
        ],
    )
    .unwrap();
    engine
}

/// Hop-skew ("glitch") D1 regression (`A6 = IF(A2=A5,50,A7)`): the topological
/// sweep settles glitch-free to Excel's consistent values (`A6 = A7 = 50`,
/// phantom, 2 passes) while the forced frontier still observes `A2=10 != A5=0`
/// mid-wave and classifies `A6 <-> A7` as `#CIRC!`.
#[test]
fn settle_sweep_glitch_free_hop_skew_live_cycle() {
    for family in FAMILY_MODES {
        let mut glitch_engine = build_hop_skew_engine(family, "=IF(A2=A5,50,A7)", &[]);
        let gres = glitch_engine.evaluate_all().unwrap();
        let gt = glitch_engine.last_cycle_telemetry();
        assert_eq!(gres.cycle_errors, 0, "glitch_free family={family}: {gt:?}");
        for r in 1..=5 {
            assert_eq!(num(&glitch_engine, "Sheet1", r, 1), 10.0);
        }
        assert_eq!(num(&glitch_engine, "Sheet1", 6, 1), 50.0);
        assert_eq!(num(&glitch_engine, "Sheet1", 7, 1), 50.0);
        assert_eq!(num(&glitch_engine, "Sheet1", 8, 1), 10.0);
        assert_eq!(gt.phantom_sccs, 1, "glitch_free family={family}: {gt:?}");
        assert_eq!(
            gt.live_cycles_witnessed, 0,
            "glitch_free family={family}: {gt:?}"
        );
        assert_eq!(
            gt.circ_cells_stamped, 0,
            "glitch_free family={family}: {gt:?}"
        );
        assert_eq!(
            gt.settle_passes_total, 2,
            "glitch_free family={family}: {gt:?}"
        );
        assert_eq!(
            gt.topo_settled_sccs, 1,
            "glitch_free family={family}: {gt:?}"
        );
        assert_eq!(
            gt.settle_fallbacks, 0,
            "glitch_free family={family}: {gt:?}"
        );

        // Forced frontier keeps the legacy glitch `#CIRC!` classification.
        let mut frontier_engine = build_hop_skew_engine(family, "=IF(A2=A5,50,A7)", &[]);
        frontier_engine.topo_test_hooks.force_frontier = true;
        let fres = frontier_engine.evaluate_all().unwrap();
        let ft = frontier_engine.last_cycle_telemetry();
        assert_eq!(fres.cycle_errors, 1, "frontier family={family}: {ft:?}");
        assert!(
            is_circ(&frontier_engine, "Sheet1", 6, 1),
            "frontier A6 must be #CIRC!"
        );
        assert!(
            is_circ(&frontier_engine, "Sheet1", 7, 1),
            "frontier A7 must be #CIRC!"
        );
        assert_eq!(
            ft.live_cycles_witnessed, 1,
            "frontier family={family}: {ft:?}"
        );
        assert_eq!(ft.circ_cells_stamped, 2, "frontier family={family}: {ft:?}");
        assert_eq!(ft.topo_settled_sccs, 0, "frontier family={family}: {ft:?}");
    }
}

/// Hop-skew conditional `IFERROR` spill D1 regression: the topological sweep
/// evaluates `A6` only after `A2 = A5 = 10` (`1/(1-0) = 1`), settling glitch-free
/// to Excel's values (`A6 = A7 = 1`, phantom, 0 spills, 2 passes) while the
/// forced frontier still hits `#DIV/0!` mid-wave, takes the `2x2` array fallback,
/// and stamps `A6` `#CIRC!`.
#[test]
fn settle_sweep_glitch_free_hop_skew_iferror_spill() {
    let seed = [
        (1, 4, 1.0), // D1
        (1, 5, 2.0), // E1
        (2, 4, 3.0), // D2
        (2, 5, 4.0), // E2
    ];
    for family in FAMILY_MODES {
        let mut spill_engine = build_hop_skew_engine(
            family,
            "=IFERROR(1/(1-(A2-A5)/10),INDEX($D$1:$E$2,0,0))",
            &seed,
        );
        let sres = spill_engine.evaluate_all().unwrap();
        let st = spill_engine.last_cycle_telemetry();
        assert_eq!(
            sres.cycle_errors, 0,
            "glitch_free iferror spill family={family}: {st:?}"
        );
        assert_eq!(num(&spill_engine, "Sheet1", 6, 1), 1.0);
        assert_eq!(num(&spill_engine, "Sheet1", 7, 1), 1.0);
        assert!(
            spill_engine.get_cell_value("Sheet1", 6, 2).is_none(),
            "glitch_free must not spill into B6"
        );
        assert_eq!(
            st.phantom_sccs, 1,
            "glitch_free iferror spill family={family}: {st:?}"
        );
        assert_eq!(
            st.live_cycles_witnessed, 0,
            "glitch_free iferror spill family={family}: {st:?}"
        );
        assert_eq!(
            st.circ_cells_stamped, 0,
            "glitch_free iferror spill family={family}: {st:?}"
        );
        assert_eq!(
            st.settle_passes_total, 2,
            "glitch_free iferror spill family={family}: {st:?}"
        );
        assert_eq!(
            st.topo_settled_sccs, 1,
            "glitch_free iferror spill family={family}: {st:?}"
        );
        assert_eq!(
            st.settle_fallbacks, 0,
            "glitch_free iferror spill family={family}: {st:?}"
        );

        // Forced frontier keeps the legacy glitch `#CIRC!` classification.
        let mut frontier_engine = build_hop_skew_engine(
            family,
            "=IFERROR(1/(1-(A2-A5)/10),INDEX($D$1:$E$2,0,0))",
            &seed,
        );
        frontier_engine.topo_test_hooks.force_frontier = true;
        let fres = frontier_engine.evaluate_all().unwrap();
        let ft = frontier_engine.last_cycle_telemetry();
        assert_eq!(
            fres.cycle_errors, 1,
            "frontier iferror spill family={family}: {ft:?}"
        );
        assert!(
            is_circ(&frontier_engine, "Sheet1", 6, 1),
            "frontier A6 must be #CIRC!"
        );
        assert!(
            is_circ(&frontier_engine, "Sheet1", 7, 1),
            "frontier A7 must be #CIRC!"
        );
        assert_eq!(
            ft.circ_cells_stamped, 1,
            "frontier iferror spill family={family}: {ft:?}"
        );
        assert_eq!(ft.topo_settled_sccs, 0, "frontier family={family}: {ft:?}");
    }
}

/// Blocker 2 regression: non-convergent late live cycle under `Iterate` with a
/// tight `max_iterations = 4` budget. On the frontier settle baseline, the
/// cycle is discovered after Pass 3 (`A1=100` in Pass 2, `A2` flips onto `A4`
/// in Pass 3), leaving one full iteration pass (Pass 4) that caps at
/// `A2:A4 = 12, 22, 23`.
#[test]
fn settle_sweep_preserves_capped_iterate_values_on_late_live_cycle() {
    for family in FAMILY_MODES {
        let mut engine = iterate_engine(family, 4, 0.001);
        set_formulas(
            &mut engine,
            "Sheet1",
            Api::Single,
            &[
                (1, 1, "=IF(TRUE,A5,A2)".to_string()),
                (2, 1, "=IF(A1=100,A4,A1+1)".to_string()),
                (3, 1, "=IF(TRUE,A2+10,A4)".to_string()),
                (4, 1, "=IF(TRUE,A3+1,A5)".to_string()),
                (5, 1, "=IF(TRUE,100,A3)".to_string()),
            ],
        )
        .unwrap();
        let res = engine.evaluate_all().unwrap();
        let t = engine.last_cycle_telemetry();
        eprintln!(
            "[blocker2] family={family} cycle_errors={} A1={:?} A2={:?} A3={:?} A4={:?} A5={:?} telemetry={t:?}",
            res.cycle_errors,
            engine.get_cell_value("Sheet1", 1, 1),
            engine.get_cell_value("Sheet1", 2, 1),
            engine.get_cell_value("Sheet1", 3, 1),
            engine.get_cell_value("Sheet1", 4, 1),
            engine.get_cell_value("Sheet1", 5, 1),
        );
        assert_eq!(res.cycle_errors, 0, "family={family}: {t:?}");
        assert_eq!(num(&engine, "Sheet1", 1, 1), 100.0);
        assert_eq!(num(&engine, "Sheet1", 2, 1), 12.0);
        assert_eq!(num(&engine, "Sheet1", 3, 1), 22.0);
        assert_eq!(num(&engine, "Sheet1", 4, 1), 23.0);
        assert_eq!(num(&engine, "Sheet1", 5, 1), 100.0);
        assert_eq!(t.static_sccs, 1, "family={family}: {t:?}");
        assert_eq!(t.live_cycles_witnessed, 1, "family={family}: {t:?}");
        assert_eq!(t.iterated_sccs, 1, "family={family}: {t:?}");
        assert_eq!(t.converged_sccs, 0, "family={family}: {t:?}");
        assert_eq!(t.capped_sccs, 1, "family={family}: {t:?}");
        assert_eq!(t.circ_cells_stamped, 0, "family={family}: {t:?}");
        assert_eq!(t.settle_passes_total, 4, "family={family}: {t:?}");
    }
}

/* ───────────────────── 7. Lookup cache (Part D) ──────────────────────── */

/// Shared SCC lookup-index cache fixture of `key_count` cells containing a
/// changing SCC member `A10` evaluated after 5 lookup readers in Pass 1.
/// At `key_count == 64` (>= cache length threshold), without the SCC cache
/// guard call 4 would build a stale index over the narrowed search axis while
/// `A10` is still `Empty`; with the guard active, intersecting views skip the
/// cache and Pass 2 settles exact values. At `key_count == 63` (< threshold),
/// the below-threshold control skips the cache as tiny and settles cleanly.
fn run_scc_cache_fixture(orientation: Orientation, family: bool, key_count: u32) {
    assert!(key_count >= 2);
    let mode = format!("{orientation:?}, family={family}, keys={key_count}");
    let mut engine = runtime_engine(family);

    let (readers, expected_val): (Vec<(u32, u32)>, f64) = match orientation {
        Orientation::Vertical => {
            engine
                .set_cell_value("Sheet1", 1, 7, LiteralValue::Boolean(true))
                .unwrap(); // G1 guard
            let end_row = 10 + key_count - 1;
            for r in 11..=end_row {
                set_num(&mut engine, "Sheet1", r, 1, f64::from(r));
                set_num(&mut engine, "Sheet1", r, 2, f64::from(r) * 10.0);
            }
            set_num(&mut engine, "Sheet1", 10, 2, 999.0);
            let f = format!("=VLOOKUP(100,$A$10:$B${end_row},2,FALSE)");
            for r in 1..=5u32 {
                engine
                    .set_cell_formula("Sheet1", r, 3, parse(&f).unwrap())
                    .unwrap();
            }
            engine
                .set_cell_formula(
                    "Sheet1",
                    10,
                    1,
                    parse("=IF($G$1,100,C1+C2+C3+C4+C5)").unwrap(),
                )
                .unwrap();
            ((1..=5).map(|r| (r, 3)).collect(), 999.0)
        }
        Orientation::Horizontal => {
            engine
                .set_cell_value("Sheet1", 5, 1, LiteralValue::Boolean(true))
                .unwrap(); // A5 guard
            let end_col = col_letters(key_count);
            for c in 2..=key_count {
                set_num(&mut engine, "Sheet1", 10, c, f64::from(c) + 10.0);
                set_num(&mut engine, "Sheet1", 11, c, f64::from(c) * 10.0);
            }
            set_num(&mut engine, "Sheet1", 11, 1, 888.0);
            let f = format!("=HLOOKUP(100,$A$10:${end_col}$11,2,FALSE)");
            for c in 1..=5u32 {
                engine
                    .set_cell_formula("Sheet1", 1, c, parse(&f).unwrap())
                    .unwrap();
            }
            engine
                .set_cell_formula(
                    "Sheet1",
                    10,
                    1,
                    parse("=IF($A$5,100,A1+B1+C1+D1+E1)").unwrap(),
                )
                .unwrap();
            ((1..=5).map(|c| (1, c)).collect(), 888.0)
        }
    };

    let res = engine.evaluate_all().unwrap();
    let report = engine.last_lookup_index_cache_report();
    let t = engine.last_cycle_telemetry();
    let values: Vec<_> = readers
        .iter()
        .map(|&(r, c)| engine.get_cell_value("Sheet1", r, c))
        .collect();
    eprintln!(
        "[cache/scc] {mode} telemetry={t:?} cache={report:?} A10={:?} readers={values:?}",
        engine.get_cell_value("Sheet1", 10, 1),
    );

    assert_eq!(res.cycle_errors, 0, "{mode}");
    assert_phantom_scc_telemetry(&engine, &mode);
    assert_eq!(num(&engine, "Sheet1", 10, 1), 100.0, "{mode}: A10");
    assert_eq!(
        report.builds, 0,
        "{mode}: must not build index for SCC view: {report:?}"
    );
    assert_eq!(
        report.hits, 0,
        "{mode}: must not hit index for SCC view: {report:?}"
    );
    assert_eq!(
        report.entries_count, 0,
        "{mode}: must not insert cache entry for SCC view: {report:?}"
    );
    if key_count < 64 {
        assert!(report.skipped_tiny > 0, "{mode}: {report:?}");
    }
    for (idx, actual) in values.into_iter().enumerate() {
        assert_eq!(
            actual,
            Some(LiteralValue::Number(expected_val)),
            "{mode}: reader {} saw stale lookup index across settle passes \
             (cache={report:?}, telemetry={t:?})",
            idx + 1
        );
    }
}

#[test]
fn lookup_index_is_not_reused_across_settle_passes_vlookup_family_off() {
    run_scc_cache_fixture(Orientation::Vertical, false, 64);
}

#[test]
fn lookup_index_is_not_reused_across_settle_passes_vlookup_family_on() {
    run_scc_cache_fixture(Orientation::Vertical, true, 64);
}

#[test]
fn lookup_index_is_not_reused_across_settle_passes_hlookup_family_off() {
    run_scc_cache_fixture(Orientation::Horizontal, false, 64);
}

#[test]
fn lookup_index_is_not_reused_across_settle_passes_hlookup_family_on() {
    run_scc_cache_fixture(Orientation::Horizontal, true, 64);
}

/// Otherwise identical 63-key SCC control: below the 64-cell index-build
/// threshold, no lookup index is built and Pass-2 settling produces exact
/// values across both orientations and family modes.
#[test]
fn lookup_index_63_key_below_threshold_control_settles_exact() {
    for orientation in ORIENTATIONS {
        for family in FAMILY_MODES {
            run_scc_cache_fixture(orientation, family, 63);
        }
    }
}

/// A disjoint static 64-row lookup table read repeatedly from inside an SCC
/// must still build and hit the lookup index cache across both family modes.
#[test]
fn lookup_index_disjoint_static_axis_still_caches_during_scc() {
    for family in FAMILY_MODES {
        let mode = format!("family={family}");
        let mut engine = runtime_engine(family);
        engine
            .set_cell_value("Sheet1", 1, 7, LiteralValue::Boolean(true))
            .unwrap();

        for r in 10..=73u32 {
            set_num(&mut engine, "Sheet1", r, 4, f64::from(r - 9));
            set_num(&mut engine, "Sheet1", r, 5, f64::from(r - 9) * 100.0);
        }
        for r in 1..=5u32 {
            engine
                .set_cell_formula(
                    "Sheet1",
                    r,
                    3,
                    parse("=VLOOKUP(5,$D$10:$E$73,2,FALSE)+A10").unwrap(),
                )
                .unwrap();
        }
        engine
            .set_cell_formula(
                "Sheet1",
                10,
                1,
                parse("=IF($G$1,7,C1+C2+C3+C4+C5)").unwrap(),
            )
            .unwrap();

        let res = engine.evaluate_all().unwrap();
        let report = engine.last_lookup_index_cache_report();
        let t = engine.last_cycle_telemetry();
        eprintln!("[cache/disjoint-static] {mode} telemetry={t:?} cache={report:?}");
        assert_eq!(res.cycle_errors, 0, "{mode}");
        assert_phantom_scc_telemetry(&engine, &mode);
        for r in 1..=5u32 {
            assert_eq!(num(&engine, "Sheet1", r, 3), 507.0, "{mode}: C{r}");
        }
        assert!(
            report.builds >= 1 && report.hits >= 1,
            "{mode}: disjoint static 64-row table must still cache: {report:?}"
        );
    }
}
