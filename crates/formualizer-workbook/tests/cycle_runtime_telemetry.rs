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

    fn pack_raw_xlsx(parts: &std::collections::BTreeMap<String, String>) -> Vec<u8> {
        use std::io::{Cursor, Write};
        use zip::write::SimpleFileOptions;
        use zip::{CompressionMethod, ZipWriter};

        let mut buf = Cursor::new(Vec::new());
        {
            let mut zw = ZipWriter::new(&mut buf);
            let opts = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
            for (k, v) in parts {
                zw.start_file(k, opts).unwrap();
                zw.write_all(v.as_bytes()).unwrap();
            }
            zw.finish().unwrap();
        }
        buf.into_inner()
    }

    fn xml_escape(s: &str) -> String {
        s.replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
            .replace('"', "&quot;")
    }

    /// Linked-workbook names through `CalamineAdapter` + `LoadStrategy::EagerAll`:
    /// - `[1]!ExtSales`, registered as a source table, must bypass with
    ///   `ast_ref_named_source_backed` and keep exact values;
    /// - `LinkedRng = [1]Data!$A$1:$A$2`, stored as a Formula name, must bypass
    ///   with `ast_ref_named_formula` and keep exact values.
    #[test]
    fn xlsx_eager_linked_workbook_names_bypass_topological_sweep() {
        use std::collections::BTreeMap;

        const MAIN: &str = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
        const OFFICE: &str = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
        const RELS: &str = "http://schemas.openxmlformats.org/package/2006/relationships";
        const LINK: &str = "xl/externalLinks/externalLink1.xml";

        let mut parts = BTreeMap::from([
            (
                "_rels/.rels".to_string(),
                format!(
                    "<Relationships xmlns=\"{RELS}\"><Relationship Id=\"r\" Type=\"{OFFICE}/officeDocument\" Target=\"xl/workbook.xml\"/></Relationships>"
                ),
            ),
            (
                "[Content_Types].xml".to_string(),
                format!(
                    "<Types xmlns=\"http://schemas.openxmlformats.org/package/2006/content-types\">\
                     <Default Extension=\"rels\" ContentType=\"application/vnd.openxmlformats-package.relationships+xml\"/>\
                     <Default Extension=\"xml\" ContentType=\"application/xml\"/>\
                     <Override PartName=\"/{LINK}\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.externalLink+xml\"/>\
                     </Types>"
                ),
            ),
            (
                LINK.to_string(),
                format!(
                    "<externalLink xmlns=\"{MAIN}\" xmlns:r=\"{OFFICE}\">\
                     <externalBook r:id=\"r\">\
                     <sheetNames><sheetName val=\"Data\"/></sheetNames>\
                     <definedNames><definedName name=\"ExtSales\" refersTo=\"Data!$A$1:$A$2\"/></definedNames>\
                     <sheetDataSet><sheetData sheetId=\"0\">\
                     <row r=\"1\"><cell r=\"A1\"><v>7</v></cell></row>\
                     <row r=\"2\"><cell r=\"A2\"><v>11</v></cell></row>\
                     </sheetData></sheetDataSet>\
                     </externalBook></externalLink>"
                ),
            ),
            (
                "xl/workbook.xml".to_string(),
                format!(
                    "<workbook xmlns=\"{MAIN}\" xmlns:r=\"{OFFICE}\">\
                     <sheets><sheet name=\"Sheet1\" sheetId=\"1\" r:id=\"s1\"/></sheets>\
                     <externalReferences><externalReference r:id=\"e\"/></externalReferences>\
                     <definedNames><definedName name=\"LinkedRng\">[1]Data!$A$1:$A$2</definedName></definedNames>\
                     </workbook>"
                ),
            ),
            (
                "xl/_rels/workbook.xml.rels".to_string(),
                format!(
                    "<Relationships xmlns=\"{RELS}\">\
                     <Relationship Id=\"s1\" Type=\"{OFFICE}/worksheet\" Target=\"worksheets/sheet1.xml\"/>\
                     <Relationship Id=\"e\" Type=\"{OFFICE}/externalLink\" Target=\"externalLinks/externalLink1.xml\"/>\
                     </Relationships>"
                ),
            ),
            (
                "xl/worksheets/sheet1.xml".to_string(),
                format!(
                    "<worksheet xmlns=\"{MAIN}\"><sheetData>\
                     <row r=\"1\"><c r=\"A1\"><f>A2+SUM(LinkedRng)</f></c><c r=\"C1\"><v>10</v></c></row>\
                     <row r=\"2\"><c r=\"A2\"><f>IF(TRUE,C1,A1)</f></c></row>\
                     </sheetData></worksheet>"
                ),
            ),
        ]);

        // 1. Workbook Formula name wrapping external reference ([1]Data!$A$1:$A$2)
        let mut wb_formula = load_xlsx_eager_runtime(pack_raw_xlsx(&parts));
        let res_formula = wb_formula.evaluate_all().expect("eval linked formula name");
        assert_eq!(res_formula.cycle_errors, 0);
        assert_eq!(num(&wb_formula, "Sheet1", 1, 1), 28.0);
        assert_eq!(num(&wb_formula, "Sheet1", 2, 1), 10.0);
        let tf = wb_formula.engine().last_cycle_telemetry();
        assert_eq!(tf.static_sccs, 1, "{tf:?}");
        assert_eq!(tf.phantom_sccs, 1, "{tf:?}");
        assert_eq!(tf.topo_settled_sccs, 0, "{tf:?}");
        assert_eq!(tf.settle_fallbacks, 0, "{tf:?}");
        assert_eq!(
            wb_formula.engine().last_topo_bypass_reason_for_test(),
            Some("ast_ref_named_formula")
        );

        // 2. Direct external defined name ([1]!ExtSales) registered as a source table
        parts.insert(
            "xl/worksheets/sheet1.xml".to_string(),
            format!(
                "<worksheet xmlns=\"{MAIN}\"><sheetData>\
                 <row r=\"1\"><c r=\"A1\"><f>A2+SUM([1]!ExtSales)</f></c><c r=\"C1\"><v>10</v></c></row>\
                 <row r=\"2\"><c r=\"A2\"><f>IF(TRUE,C1,A1)</f></c></row>\
                 </sheetData></worksheet>"
            ),
        );
        let mut wb_source = load_xlsx_eager_runtime(pack_raw_xlsx(&parts));
        let res_source = wb_source.evaluate_all().expect("eval direct [1]!ExtSales");
        assert_eq!(res_source.cycle_errors, 0);
        assert_eq!(num(&wb_source, "Sheet1", 1, 1), 28.0);
        assert_eq!(num(&wb_source, "Sheet1", 2, 1), 10.0);
        let ts = wb_source.engine().last_cycle_telemetry();
        assert_eq!(ts.static_sccs, 1, "{ts:?}");
        assert_eq!(ts.phantom_sccs, 1, "{ts:?}");
        assert_eq!(ts.topo_settled_sccs, 0, "{ts:?}");
        assert_eq!(ts.settle_fallbacks, 0, "{ts:?}");
        assert_eq!(
            wb_source.engine().last_topo_bypass_reason_for_test(),
            Some("ast_ref_named_source_backed")
        );
    }

    /// Wide synthetic chain (`P = 24`, 8 rows per period) loaded as synthetic
    /// XLSX through `CalamineAdapter` + `LoadStrategy::EagerAll` with absolute
    /// `definedName` entries outside the group (`Range` and `Cell`). `SUMIF` keeps
    /// direct ranges, because a `SUMIF` whose range argument is a name is dynamic and
    /// bypasses the sweep; `ExtCritVals` is read through `SUM` instead:
    /// - settles via the topological sweep (`topo_settled_sccs == 1`,
    ///   `settle_fallbacks == 0`);
    /// - matches the forced-frontier control (via `TopoSweepDebugSettings`);
    /// - matches a forced mid-sweep hand-back (`force_handback_after: Some(12)`,
    ///   `settle_fallbacks == 1`).
    #[test]
    fn xlsx_eager_wide_chain_with_admitted_defined_names_sweeps_and_honors_debug_switch() {
        use formualizer_common::col_letters_from_1based;
        use formualizer_eval::engine::TopoSweepDebugSettings;
        use std::collections::BTreeMap;

        const MAIN: &str = "http://schemas.openxmlformats.org/spreadsheetml/2006/main";
        const OFFICE: &str = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
        const RELS: &str = "http://schemas.openxmlformats.org/package/2006/relationships";

        let periods = 24u32;
        let col_str = |c: u32| col_letters_from_1based(c).expect("valid col");
        let last_col = col_str(periods);
        let rate_col = periods + 2;
        let rate_col_str = col_str(rate_col);
        let scc_hlookup_tbl = format!("$A$1:${last_col}$9");

        let mut rows_xml = String::new();
        // Row 1: period indices + rate cell
        rows_xml.push_str("<row r=\"1\">");
        for p in 1..=periods {
            let c = col_str(p);
            rows_xml.push_str(&format!("<c r=\"{c}1\"><v>{p}</v></c>"));
        }
        rows_xml.push_str(&format!("<c r=\"{rate_col_str}1\"><v>5</v></c></row>"));

        // Rows 2..=9: 8-row-per-period wide chain using admitted defined names
        for r in 2..=9u32 {
            rows_xml.push_str(&format!("<row r=\"{r}\">"));
            for p in 1..=periods {
                let c = col_str(p);
                let formula = match r {
                    2 if p == periods => {
                        format!("IF(TRUE,SheetRateCell+2,HLOOKUP(1,{scc_hlookup_tbl},9,FALSE))")
                    }
                    2 => format!(
                        "HLOOKUP({c}1+1,{scc_hlookup_tbl},9,FALSE)+HLOOKUP({c}1,ExtParamTbl,2,FALSE)+2"
                    ),
                    3 => format!("{c}2+1"),
                    4 => format!("SUM({c}2:{c}3)"),
                    5 => format!("MIN({c}2,{c}3)+MAX({c}3,{c}4)*0.25"),
                    6 => format!(
                        "{c}5+SUMIF($A$11:${last_col}$11,\"<=\"&{c}1,$A$12:${last_col}$12)*0.1+0*SUM(ExtCritVals)"
                    ),
                    7 => format!("IF(AND({c}2>0,OR({c}4>10,{c}5>5)),{c}6+1,{c}3+2)"),
                    8 => format!("IF({c}7>{c}6,{c}7-{c}5,{c}4)"),
                    9 => format!("IF(OR({c}8<0,{c}7<0),0,{c}2+{c}8*0.01+1)"),
                    _ => unreachable!(),
                };
                rows_xml.push_str(&format!(
                    "<c r=\"{c}{r}\"><f>{}</f></c>",
                    xml_escape(&formula)
                ));
            }
            rows_xml.push_str("</row>");
        }

        // Rows 11..=12: external static input table outside the SCC
        rows_xml.push_str("<row r=\"11\">");
        for p in 1..=periods {
            let c = col_str(p);
            rows_xml.push_str(&format!("<c r=\"{c}11\"><v>{p}</v></c>"));
        }
        rows_xml.push_str("</row><row r=\"12\">");
        for p in 1..=periods {
            let c = col_str(p);
            let v = (p % 7) + 1;
            rows_xml.push_str(&format!("<c r=\"{c}12\"><v>{v}</v></c>"));
        }
        rows_xml.push_str("</row>");

        let parts = BTreeMap::from([
            (
                "_rels/.rels".to_string(),
                format!(
                    "<Relationships xmlns=\"{RELS}\"><Relationship Id=\"r\" Type=\"{OFFICE}/officeDocument\" Target=\"xl/workbook.xml\"/></Relationships>"
                ),
            ),
            (
                "[Content_Types].xml".to_string(),
                "<Types xmlns=\"http://schemas.openxmlformats.org/package/2006/content-types\">\
                 <Default Extension=\"rels\" ContentType=\"application/vnd.openxmlformats-package.relationships+xml\"/>\
                 <Default Extension=\"xml\" ContentType=\"application/xml\"/>\
                 </Types>"
                    .to_string(),
            ),
            (
                "xl/workbook.xml".to_string(),
                format!(
                    "<workbook xmlns=\"{MAIN}\" xmlns:r=\"{OFFICE}\">\
                     <sheets><sheet name=\"Sheet1\" sheetId=\"1\" r:id=\"s1\"/></sheets>\
                     <definedNames>\
                       <definedName name=\"ExtParamTbl\">Sheet1!$A$11:${last_col}$12</definedName>\
                       <definedName name=\"ExtCritVals\">Sheet1!$A$12:${last_col}$12</definedName>\
                       <definedName name=\"SheetRateCell\" localSheetId=\"0\">Sheet1!${rate_col_str}$1</definedName>\
                     </definedNames>\
                     </workbook>"
                ),
            ),
            (
                "xl/_rels/workbook.xml.rels".to_string(),
                format!(
                    "<Relationships xmlns=\"{RELS}\">\
                     <Relationship Id=\"s1\" Type=\"{OFFICE}/worksheet\" Target=\"worksheets/sheet1.xml\"/>\
                     </Relationships>"
                ),
            ),
            (
                "xl/worksheets/sheet1.xml".to_string(),
                format!("<worksheet xmlns=\"{MAIN}\"><sheetData>{rows_xml}</sheetData></worksheet>"),
            ),
        ]);
        let bytes = pack_raw_xlsx(&parts);

        // 1. Default (topological sweep enabled)
        let mut wb_sweep = load_xlsx_eager_runtime(bytes.clone());
        assert_eq!(
            wb_sweep.engine().topo_sweep_debug_settings(),
            TopoSweepDebugSettings::default()
        );
        let res_sweep = wb_sweep.evaluate_all().expect("eval sweep xlsx");
        assert_eq!(res_sweep.cycle_errors, 0);
        let ts = wb_sweep.engine().last_cycle_telemetry().clone();
        assert_eq!(ts.static_sccs, 1, "{ts:?}");
        assert_eq!(ts.phantom_sccs, 1, "{ts:?}");
        assert_eq!(ts.topo_settled_sccs, 1, "{ts:?}");
        assert_eq!(ts.settle_fallbacks, 0, "{ts:?}");
        assert_eq!(ts.settle_passes_total, 2 + (periods / 7) as usize, "{ts:?}");
        assert_eq!(wb_sweep.engine().last_topo_bypass_reason_for_test(), None);

        // 2. Forced frontier via hidden debug switch
        let mut wb_frontier = load_xlsx_eager_runtime(bytes.clone());
        wb_frontier
            .engine_mut()
            .set_topo_sweep_debug_settings(TopoSweepDebugSettings {
                force_frontier: true,
                force_handback_after: None,
            });
        let res_frontier = wb_frontier.evaluate_all().expect("eval frontier xlsx");
        assert_eq!(res_frontier.cycle_errors, 0);
        let tf = wb_frontier.engine().last_cycle_telemetry().clone();
        assert_eq!(tf.static_sccs, 1, "{tf:?}");
        assert_eq!(tf.phantom_sccs, 1, "{tf:?}");
        assert_eq!(tf.topo_settled_sccs, 0, "{tf:?}");
        assert_eq!(tf.settle_fallbacks, 0, "{tf:?}");
        assert!(
            ts.settle_passes_total < tf.settle_passes_total,
            "sweep passes {} must be < frontier passes {}",
            ts.settle_passes_total,
            tf.settle_passes_total
        );
        assert_eq!(
            wb_frontier.engine().last_topo_bypass_reason_for_test(),
            Some("forced_frontier")
        );

        // 3. Forced mid-sweep hand-back via hidden debug switch
        let mut wb_handback = load_xlsx_eager_runtime(bytes);
        wb_handback
            .engine_mut()
            .set_topo_sweep_debug_settings(TopoSweepDebugSettings {
                force_frontier: false,
                force_handback_after: Some(12),
            });
        let res_hb = wb_handback.evaluate_all().expect("eval handback xlsx");
        assert_eq!(res_hb.cycle_errors, 0);
        let th = wb_handback.engine().last_cycle_telemetry().clone();
        assert_eq!(th.static_sccs, 1, "{th:?}");
        assert_eq!(th.phantom_sccs, 1, "{th:?}");
        assert_eq!(th.topo_settled_sccs, 0, "{th:?}");
        assert_eq!(th.settle_fallbacks, 1, "{th:?}");
        assert_eq!(th.settle_passes_total, tf.settle_passes_total, "{th:?}");

        // Exact value equality across all 24 * 8 SCC cells
        for r in 2..=9u32 {
            for p in 1..=periods {
                let vs = wb_sweep.get_value("Sheet1", r, p);
                let vf = wb_frontier.get_value("Sheet1", r, p);
                let vh = wb_handback.get_value("Sheet1", r, p);
                assert_eq!(vs, vf, "sweep vs frontier mismatch at r{r}c{p}");
                assert_eq!(vh, vf, "handback vs frontier mismatch at r{r}c{p}");
            }
        }
    }
}
