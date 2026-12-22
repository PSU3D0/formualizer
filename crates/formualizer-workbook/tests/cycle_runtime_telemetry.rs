//! `CycleTelemetry` must populate on the workbook/arrow-canonical evaluate
//! path (refs #112; found by the phantom-pairs probe, #123).
//!
//! The engine-direct tests (`engine/tests/scc_runtime_cycles.rs`) exercise
//! telemetry with `with_virtual_dep_telemetry(true)`; the workbook path uses
//! the default config, where Runtime SCC evaluation produced correct values
//! but left `last_cycle_telemetry()` at zero. These tests pin the workbook
//! contract: a #99 phantom pair resolves to values AND reports
//! `phantom_sccs == 1` through the engine accessor, for both the incremental
//! (`Workbook::new_with_config` + `set_formula`) and bulk-ingest
//! (`Workbook::from_reader`, EagerAll) constructions.

use formualizer_eval::engine::{CycleConfig, CycleDetection, CyclePolicy};
use formualizer_workbook::{LiteralValue, Workbook, WorkbookConfig};

fn runtime_cycle() -> CycleConfig {
    CycleConfig {
        detection: CycleDetection::Runtime,
        policy: CyclePolicy::Error,
    }
}

fn runtime_config() -> WorkbookConfig {
    let mut config = WorkbookConfig::ephemeral();
    config.eval = config.eval.with_cycle(runtime_cycle());
    config
}

fn num(wb: &Workbook, sheet: &str, row: u32, col: u32) -> f64 {
    match wb.get_value(sheet, row, col) {
        Some(LiteralValue::Number(n)) => n,
        Some(LiteralValue::Int(i)) => i as f64,
        other => panic!("expected number at {sheet} r{row}c{col}, got {other:?}"),
    }
}

fn assert_phantom_pair_telemetry(wb: &mut Workbook, sheet: &str) {
    let res = wb.evaluate_all().expect("evaluate_all");
    assert_eq!(res.cycle_errors, 0, "phantom pair must not stamp #CIRC");

    // Guard TRUE → A keeps 100, B reads A → both 100; consumer 200.
    assert_eq!(num(wb, sheet, 1, 2), 100.0);
    assert_eq!(num(wb, sheet, 1, 3), 100.0);
    assert_eq!(num(wb, sheet, 1, 4), 200.0);

    let t = wb.engine().last_cycle_telemetry();
    assert_eq!(t.static_sccs, 1, "one SCC task must run: {t:?}");
    assert_eq!(t.phantom_sccs, 1, "pair must resolve as phantom: {t:?}");
    assert_eq!(t.live_cycles_witnessed, 0, "{t:?}");
    assert_eq!(t.circ_cells_stamped, 0, "{t:?}");
    assert!(t.settle_passes_total >= 1, "{t:?}");
}

/// Discussion-#99 guarded pair through the plain workbook construction:
/// `set_formula` ingest, default (telemetry-flag-off) config.
#[test]
fn phantom_pair_populates_cycle_telemetry_via_set_formula() {
    let mut wb = Workbook::new_with_config(runtime_config());
    wb.add_sheet("S").unwrap();
    wb.set_value("S", 1, 1, LiteralValue::Boolean(true))
        .unwrap();
    wb.set_formula("S", 1, 2, "=IF(A1,100,C1)").unwrap();
    wb.set_formula("S", 1, 3, "=IF(A1,B1,999)").unwrap();
    wb.set_formula("S", 1, 4, "=B1+C1").unwrap();

    assert_phantom_pair_telemetry(&mut wb, "S");
}

/// Same pair through the bulk-ingest path the phantom-pairs probe (#123)
/// uses: `Workbook::from_reader` with `LoadStrategy::EagerAll`, so the graph
/// (and the SCC) is built in one batched arrow-canonical ingest pass.
#[cfg(feature = "json")]
#[test]
fn phantom_pair_populates_cycle_telemetry_via_bulk_load() {
    use formualizer_workbook::{JsonAdapter, LoadStrategy, SpreadsheetReader};

    let bytes = br#"{
        "version": 1,
        "sheets": {
            "S": {
                "cells": [
                    { "row": 1, "col": 1, "value": { "type": "Boolean", "value": true } },
                    { "row": 1, "col": 2, "formula": "=IF(A1,100,C1)" },
                    { "row": 1, "col": 3, "formula": "=IF(A1,B1,999)" },
                    { "row": 1, "col": 4, "formula": "=B1+C1" }
                ]
            }
        }
    }"#
    .to_vec();

    let adapter = JsonAdapter::open_bytes(bytes).unwrap();
    let mut wb = Workbook::from_reader(adapter, LoadStrategy::EagerAll, runtime_config()).unwrap();

    assert_phantom_pair_telemetry(&mut wb, "S");
}

/// A second `evaluate_all` with no dirty work must reset the counters: the
/// telemetry is per-recalc, not cumulative across requests.
#[test]
fn cycle_telemetry_resets_per_evaluation_request() {
    let mut wb = Workbook::new_with_config(runtime_config());
    wb.add_sheet("S").unwrap();
    wb.set_value("S", 1, 1, LiteralValue::Boolean(true))
        .unwrap();
    wb.set_formula("S", 1, 2, "=IF(A1,100,C1)").unwrap();
    wb.set_formula("S", 1, 3, "=IF(A1,B1,999)").unwrap();

    wb.evaluate_all().unwrap();
    assert_eq!(wb.engine().last_cycle_telemetry().phantom_sccs, 1);

    // Nothing dirty: the SCC task does not re-run, counters return to zero.
    wb.evaluate_all().unwrap();
    assert_eq!(wb.engine().last_cycle_telemetry().static_sccs, 0);
    assert_eq!(wb.engine().last_cycle_telemetry().phantom_sccs, 0);
}

/// Issue #570's workbook under the default config: `=CELL("filename",A1)` in
/// A1 and a loop closed only by an untaken `IF` branch are static SCCs whose
/// reads never form a loop, so both resolve to values as in Excel. The bulk
/// load accepts the self-reference that `set_formula` would refuse.
#[cfg(feature = "json")]
#[test]
fn issue_570_workbook_calculates_under_the_default_config() {
    use formualizer_workbook::{JsonAdapter, LoadStrategy, SpreadsheetReader};

    let bytes = br#"{
        "version": 1,
        "sheets": {
            "Sheet1": {
                "cells": [
                    { "row": 1, "col": 1, "formula": "=CELL(\"filename\",A1)" },
                    { "row": 1, "col": 2, "formula": "=A1" },
                    { "row": 3, "col": 1, "value": { "type": "Number", "value": 0 } },
                    { "row": 4, "col": 1, "formula": "=IF(A3=1,B4,5)" },
                    { "row": 4, "col": 2, "formula": "=A4+1" }
                ]
            }
        }
    }"#
    .to_vec();

    let adapter = JsonAdapter::open_bytes(bytes).unwrap();
    let mut wb =
        Workbook::from_reader(adapter, LoadStrategy::EagerAll, WorkbookConfig::ephemeral())
            .unwrap();
    wb.set_workbook_path(Some(r"C:\dir\book.xlsx".to_owned()));
    let res = wb.evaluate_all().expect("evaluate_all");

    let filename = Some(LiteralValue::Text(r"C:\dir\[book.xlsx]Sheet1".into()));
    assert_eq!(wb.get_value("Sheet1", 1, 1), filename);
    assert_eq!(wb.get_value("Sheet1", 1, 2), filename);
    assert_eq!(num(&wb, "Sheet1", 4, 1), 5.0);
    assert_eq!(num(&wb, "Sheet1", 4, 2), 6.0);
    assert_eq!(res.cycle_errors, 0);
    let t = wb.engine().last_cycle_telemetry();
    assert_eq!(t.static_sccs, 2, "{t:?}");
    assert_eq!(t.phantom_sccs, 2, "{t:?}");
}

#[cfg(feature = "xlsx-recalc")]
mod xlsx_eager_lookup_and_geometry_cycles {
    use super::*;
    use formualizer_common::ExcelErrorKind;
    use formualizer_workbook::{CalamineAdapter, LoadStrategy, SpreadsheetReader};

    fn build_xlsx_bytes(populate: impl FnOnce(&mut umya_spreadsheet::Spreadsheet)) -> Vec<u8> {
        let mut book = umya_spreadsheet::new_file();
        populate(&mut book);
        let mut buf = Vec::new();
        umya_spreadsheet::writer::xlsx::write_writer(&book, &mut buf).expect("write xlsx bytes");
        buf
    }

    fn load_xlsx_eager_runtime(bytes: Vec<u8>) -> Workbook {
        let adapter = CalamineAdapter::open_bytes(bytes).expect("open synthetic xlsx bytes");
        Workbook::from_reader(adapter, LoadStrategy::EagerAll, runtime_config())
            .expect("load synthetic xlsx with EagerAll")
    }

    fn is_circ(wb: &Workbook, sheet: &str, row: u32, col: u32) -> bool {
        matches!(
            wb.get_value(sheet, row, col),
            Some(LiteralValue::Error(err)) if err.kind == ExcelErrorKind::Circ
        )
    }

    /// Original synthetic HLOOKUP phantom-cycle fixture and its transposed
    /// VLOOKUP counterpart loaded from synthetic XLSX bytes via
    /// `CalamineAdapter` + `Workbook::from_reader(..., LoadStrategy::EagerAll, ...)`
    /// (the eager XLSX load path), covering both approximate (omitted
    /// 4th argument) and exact (`FALSE`) match modes.
    #[test]
    fn xlsx_eager_lookup_phantom_cycles_resolve_without_circ() {
        for (mode, suffix) in [("approx", ""), ("exact", ",FALSE")] {
            // HLOOKUP fixture:
            //   B1:D1 = 1, 2, 3
            //   B2:D2 = IFERROR(HLOOKUP(X1-1,$B$1:$D$3,3[suffix]),0)+10
            //   B3:D3 = X2*2
            let h_bytes = build_xlsx_bytes(|book| {
                let sh = book
                    .get_sheet_by_name_mut("Sheet1")
                    .expect("default Sheet1");
                for (col, key) in [(2u32, 1.0), (3, 2.0), (4, 3.0)] {
                    sh.get_cell_mut((col, 1)).set_value_number(key);
                }
                for (col, letter) in [(2u32, "B"), (3, "C"), (4, "D")] {
                    sh.get_cell_mut((col, 2)).set_formula(format!(
                        "IFERROR(HLOOKUP({letter}1-1,$B$1:$D$3,3{suffix}),0)+10"
                    ));
                    sh.get_cell_mut((col, 3))
                        .set_formula(format!("{letter}2*2"));
                }
            });

            let mut h_wb = load_xlsx_eager_runtime(h_bytes);
            let h_res = h_wb.evaluate_all().expect("evaluate HLOOKUP xlsx");
            assert_eq!(h_res.cycle_errors, 0, "HLOOKUP {mode}: unexpected cycle");
            for (col, want_r2, want_r3) in [(2, 10.0, 20.0), (3, 30.0, 60.0), (4, 70.0, 140.0)] {
                assert_eq!(
                    num(&h_wb, "Sheet1", 2, col),
                    want_r2,
                    "HLOOKUP {mode} r2c{col}"
                );
                assert_eq!(
                    num(&h_wb, "Sheet1", 3, col),
                    want_r3,
                    "HLOOKUP {mode} r3c{col}"
                );
            }
            let ht = h_wb.engine().last_cycle_telemetry();
            assert_eq!(ht.static_sccs, 1, "HLOOKUP {mode}: {ht:?}");
            assert_eq!(ht.phantom_sccs, 1, "HLOOKUP {mode}: {ht:?}");
            assert_eq!(ht.live_cycles_witnessed, 0, "HLOOKUP {mode}: {ht:?}");
            assert_eq!(ht.circ_cells_stamped, 0, "HLOOKUP {mode}: {ht:?}");

            // Transposed VLOOKUP counterpart:
            //   A2:A4 = 1, 2, 3
            //   B2:B4 = IFERROR(VLOOKUP(AX-1,$A$2:$C$4,3[suffix]),0)+10
            //   C2:C4 = BX*2
            let v_bytes = build_xlsx_bytes(|book| {
                let sh = book
                    .get_sheet_by_name_mut("Sheet1")
                    .expect("default Sheet1");
                for (row, key) in [(2u32, 1.0), (3, 2.0), (4, 3.0)] {
                    sh.get_cell_mut((1, row)).set_value_number(key);
                    sh.get_cell_mut((2, row)).set_formula(format!(
                        "IFERROR(VLOOKUP(A{row}-1,$A$2:$C$4,3{suffix}),0)+10"
                    ));
                    sh.get_cell_mut((3, row)).set_formula(format!("B{row}*2"));
                }
            });

            let mut v_wb = load_xlsx_eager_runtime(v_bytes);
            let v_res = v_wb.evaluate_all().expect("evaluate VLOOKUP xlsx");
            assert_eq!(v_res.cycle_errors, 0, "VLOOKUP {mode}: unexpected cycle");
            for (row, want_c2, want_c3) in [(2, 10.0, 20.0), (3, 30.0, 60.0), (4, 70.0, 140.0)] {
                assert_eq!(
                    num(&v_wb, "Sheet1", row, 2),
                    want_c2,
                    "VLOOKUP {mode} r{row}c2"
                );
                assert_eq!(
                    num(&v_wb, "Sheet1", row, 3),
                    want_c3,
                    "VLOOKUP {mode} r{row}c3"
                );
            }
            let vt = v_wb.engine().last_cycle_telemetry();
            assert_eq!(vt.static_sccs, 1, "VLOOKUP {mode}: {vt:?}");
            assert_eq!(vt.phantom_sccs, 1, "VLOOKUP {mode}: {vt:?}");
            assert_eq!(vt.live_cycles_witnessed, 0, "VLOOKUP {mode}: {vt:?}");
            assert_eq!(vt.circ_cells_stamped, 0, "VLOOKUP {mode}: {vt:?}");
        }
    }

    /// Whole-row (`D37 = ROWS(1:37)`) and whole-column (`C5 = COLUMNS(A:C)`)
    /// fixed-geometry cells loaded from synthetic XLSX bytes via
    /// `CalamineAdapter` + `EagerAll` must evaluate to their exact dimensions
    /// without `#CIRC!`.
    #[test]
    fn xlsx_eager_whole_row_and_column_geometry_resolve_without_circ() {
        let bytes = build_xlsx_bytes(|book| {
            let s1 = book
                .get_sheet_by_name_mut("Sheet1")
                .expect("default Sheet1");
            s1.get_cell_mut((4, 37)).set_formula("ROWS(1:37)");

            let s2 = book.new_sheet("Sheet2").expect("create Sheet2");
            s2.get_cell_mut((3, 5)).set_formula("COLUMNS(A:C)");
        });

        let mut wb = load_xlsx_eager_runtime(bytes);
        let res = wb.evaluate_all().expect("evaluate geometry xlsx");
        assert_eq!(
            res.cycle_errors, 0,
            "geometry formulas must not stamp #CIRC"
        );
        assert_eq!(num(&wb, "Sheet1", 37, 4), 37.0);
        assert_eq!(num(&wb, "Sheet2", 5, 3), 3.0);

        let t = wb.engine().last_cycle_telemetry();
        assert_eq!(t.static_sccs, 2, "{t:?}");
        assert_eq!(t.phantom_sccs, 2, "{t:?}");
        assert_eq!(t.live_cycles_witnessed, 0, "{t:?}");
        assert_eq!(t.circ_cells_stamped, 0, "{t:?}");
    }

    /// Control: a true cycle through a lookup's matched result cell loaded from
    /// synthetic XLSX bytes via `CalamineAdapter` + `EagerAll` must still stamp
    /// `#CIRC!` under `CyclePolicy::Error` and keep non-cyclic siblings exact.
    #[test]
    fn xlsx_eager_lookup_true_cycle_control_stamps_circ() {
        // HLOOKUP true cycle: B2 matches key 1 -> reads B3 = B2*2 (live cycle
        // B2 <-> B3); E2 matches key 2 -> reads C3 = 100 (stays exact 110).
        // Keep the non-cyclic sibling outside `$B$1:$D$3` so this control is
        // independent of Part A narrowing.
        let h_bytes = build_xlsx_bytes(|book| {
            let sh = book
                .get_sheet_by_name_mut("Sheet1")
                .expect("default Sheet1");
            sh.get_cell_mut((2, 1)).set_value_number(1.0);
            sh.get_cell_mut((3, 1)).set_value_number(2.0);
            sh.get_cell_mut((4, 1)).set_value_number(3.0);
            sh.get_cell_mut((2, 2))
                .set_formula("HLOOKUP(1,$B$1:$D$3,3,FALSE)+10");
            sh.get_cell_mut((2, 3)).set_formula("B2*2");
            sh.get_cell_mut((5, 2))
                .set_formula("HLOOKUP(2,$B$1:$D$3,3,FALSE)+10");
            sh.get_cell_mut((3, 3)).set_value_number(100.0);
            sh.get_cell_mut((4, 3)).set_value_number(200.0);
        });

        let mut h_wb = load_xlsx_eager_runtime(h_bytes);
        let h_res = h_wb.evaluate_all().expect("evaluate HLOOKUP true cycle");
        assert_eq!(
            h_res.cycle_errors, 1,
            "HLOOKUP true cycle must report 1 error"
        );
        assert!(is_circ(&h_wb, "Sheet1", 2, 2), "B2 must be #CIRC!");
        assert!(is_circ(&h_wb, "Sheet1", 3, 2), "B3 must be #CIRC!");
        assert_eq!(
            num(&h_wb, "Sheet1", 2, 5),
            110.0,
            "non-cyclic E2 must stay 110"
        );
        let ht = h_wb.engine().last_cycle_telemetry();
        assert_eq!(ht.static_sccs, 1, "HLOOKUP true cycle: {ht:?}");
        assert_eq!(ht.phantom_sccs, 0, "HLOOKUP true cycle: {ht:?}");
        assert_eq!(ht.live_cycles_witnessed, 1, "HLOOKUP true cycle: {ht:?}");
        assert_eq!(ht.circ_cells_stamped, 2, "HLOOKUP true cycle: {ht:?}");

        // Transposed VLOOKUP true cycle: B2 matches key 1 -> reads C2 = B2*2
        // (live cycle B2 <-> C2); B5 matches key 2 -> reads C3 = 100 (110).
        // Keep the non-cyclic sibling outside `$A$2:$C$4` so this control is
        // independent of Part A narrowing.
        let v_bytes = build_xlsx_bytes(|book| {
            let sh = book
                .get_sheet_by_name_mut("Sheet1")
                .expect("default Sheet1");
            sh.get_cell_mut((1, 2)).set_value_number(1.0);
            sh.get_cell_mut((1, 3)).set_value_number(2.0);
            sh.get_cell_mut((1, 4)).set_value_number(3.0);
            sh.get_cell_mut((2, 2))
                .set_formula("VLOOKUP(1,$A$2:$C$4,3,FALSE)+10");
            sh.get_cell_mut((3, 2)).set_formula("B2*2");
            sh.get_cell_mut((2, 5))
                .set_formula("VLOOKUP(2,$A$2:$C$4,3,FALSE)+10");
            sh.get_cell_mut((3, 3)).set_value_number(100.0);
            sh.get_cell_mut((3, 4)).set_value_number(200.0);
        });

        let mut v_wb = load_xlsx_eager_runtime(v_bytes);
        let v_res = v_wb.evaluate_all().expect("evaluate VLOOKUP true cycle");
        assert_eq!(
            v_res.cycle_errors, 1,
            "VLOOKUP true cycle must report 1 error"
        );
        assert!(is_circ(&v_wb, "Sheet1", 2, 2), "B2 must be #CIRC!");
        assert!(is_circ(&v_wb, "Sheet1", 2, 3), "C2 must be #CIRC!");
        assert_eq!(
            num(&v_wb, "Sheet1", 5, 2),
            110.0,
            "non-cyclic B5 must stay 110"
        );
        let vt = v_wb.engine().last_cycle_telemetry();
        assert_eq!(vt.static_sccs, 1, "VLOOKUP true cycle: {vt:?}");
        assert_eq!(vt.phantom_sccs, 0, "VLOOKUP true cycle: {vt:?}");
        assert_eq!(vt.live_cycles_witnessed, 1, "VLOOKUP true cycle: {vt:?}");
        assert_eq!(vt.circ_cells_stamped, 2, "VLOOKUP true cycle: {vt:?}");
    }
}
